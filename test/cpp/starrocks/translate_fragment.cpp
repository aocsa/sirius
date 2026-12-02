// Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0
#include "starrocks/translate_fragment.hpp"

#include <algorithm>
#include <map>
#include <stdexcept>
#include <utility>

namespace sirius::test::starrocks {
namespace {

[[noreturn]] void fail(const std::string& what)
{
  throw std::runtime_error("StarRocks fragment: " + what);
}

template <typename T>
T expect(std::expected<T, sirius::Error> result, const char* what)
{
  if (!result) { fail(std::string(what) + ": " + result.error().message); }
  return std::move(*result);
}

std::vector<int> node_ids(const fe_fragment& fragment)
{
  std::vector<int> ids;
  for (auto const& node : fragment.nodes) {
    ids.push_back(node.id);
  }
  return ids;
}

std::vector<int> exchange_ids(const fe_fragment& fragment)
{
  std::vector<int> ids;
  for (auto const& node : fragment.nodes) {
    if (node.exchange) { ids.push_back(node.id); }
  }
  return ids;
}

/// The slots of @p tuple, in the descriptor table's order.
std::vector<fe_slot> tuple_slots(const fe_fragment& fragment, int tuple)
{
  std::vector<fe_slot> slots;
  for (auto const& slot : fragment.slots) {
    if (slot.tuple == tuple) { slots.push_back(slot); }
  }
  if (slots.empty()) { fail("tuple " + std::to_string(tuple) + " has no slots"); }
  return slots;
}

/// A column name for @p slot. The FE names only the slots of a scan. In the recorded plans a
/// slot id is one column of the query in every tuple that carries it, so an unnamed slot takes
/// the first name its id has elsewhere. A name is a label only: columns are matched by position.
std::string column_name(const fe_fragment& fragment, const fe_slot& slot)
{
  if (!slot.name.empty()) { return slot.name; }
  for (auto const& other : fragment.slots) {
    if (other.id == slot.id && !other.name.empty()) { return other.name; }
  }
  return "slot_" + std::to_string(slot.id);
}

sirius::DataType data_type(const fe_slot& slot)
{
  if (slot.type == "VARCHAR") { return sirius::DataType::string; }
  if (slot.type == "BIGINT") { return sirius::DataType::int64; }
  if (slot.type == "BOOLEAN") { return sirius::DataType::boolean; }
  fail("slot type " + slot.type + " is not supported");
}

sirius::Schema schema_of(const fe_fragment& fragment, const std::vector<fe_slot>& slots)
{
  std::vector<sirius::Field> fields;
  for (auto const& slot : slots) {
    fields.push_back({column_name(fragment, slot), data_type(slot), slot.nullable});
  }
  return expect(sirius::Schema::create(fields), "schema");
}

/// A node being built, with the FE slot each of its output columns carries.
struct built {
  sirius::PlanNode node;
  std::vector<fe_slot_ref> columns;

  [[nodiscard]] std::size_t position(const fe_slot_ref& slot) const
  {
    auto found = std::find(columns.begin(), columns.end(), slot);
    if (found == columns.end()) {
      fail("slot " + std::to_string(slot.slot_id) + " of tuple " + std::to_string(slot.tuple_id) +
           " is not a column of the node below");
    }
    return static_cast<std::size_t>(found - columns.begin());
  }
};

std::vector<fe_slot_ref> slot_refs(const std::vector<fe_slot>& slots)
{
  std::vector<fe_slot_ref> refs;
  for (auto const& slot : slots) {
    refs.push_back({slot.id, slot.tuple});
  }
  return refs;
}

/// `file:/a/b` and `file:///a/b` as `/a/b`.
std::string local_path(const std::string& uri)
{
  static const std::string scheme = "file:";
  if (uri.compare(0, scheme.size(), scheme) != 0) { fail("scan path " + uri + " is not a file"); }
  auto path = uri.substr(scheme.size());
  auto root = path.find_first_not_of('/');
  if (root == std::string::npos || root == 0) { fail("scan path " + uri + " is not absolute"); }
  return path.substr(root - 1);
}

built scan(const fe_fragment& fragment, const fe_plan_node& node)
{
  auto slots = tuple_slots(fragment, node.file_scan->tuple_id);
  std::vector<sirius::ScanSplit> splits;
  for (auto const& range : fragment.scan_ranges) {
    if (range.node_id != node.id) { continue; }
    for (auto const& file : range.files) {
      splits.push_back({local_path(file.path),
                        static_cast<std::uint64_t>(file.offset),
                        static_cast<std::uint64_t>(file.length)});
    }
  }
  return {expect(sirius::PlanNode::scan_parquet_splits("FILES", splits, schema_of(fragment, slots)),
                 "scan"),
          slot_refs(slots)};
}

built aggregate(const fe_fragment& fragment, const fe_plan_node& node, const built& input)
{
  auto const& agg     = *node.aggregation;
  bool const merges   = std::all_of(agg.functions.begin(),
                                  agg.functions.end(),
                                  [](auto const& function) { return function.is_merge; });
  bool const computes = std::none_of(agg.functions.begin(),
                                     agg.functions.end(),
                                     [](auto const& function) { return function.is_merge; });
  sirius::AggregatePhase phase;
  if (!agg.need_finalize && computes) {
    phase = sirius::AggregatePhase::partial;
  } else if (agg.need_finalize && merges) {
    phase = sirius::AggregatePhase::final;
  } else {
    fail("aggregate node " + std::to_string(node.id) + " is neither partial nor final");
  }

  auto output =
    tuple_slots(fragment, agg.need_finalize ? agg.output_tuple_id : agg.intermediate_tuple_id);
  if (output.size() != agg.grouping.size() + agg.functions.size()) {
    fail("aggregate node " + std::to_string(node.id) + " does not fill its output tuple");
  }
  std::vector<std::size_t> keys;
  for (std::size_t i = 0; i < agg.grouping.size(); ++i) {
    // Output columns are the output tuple's slots by position, keys first; a key keeps its
    // slot id across the aggregate.
    if (output[i].id != agg.grouping[i].slot_id) {
      fail("aggregate node " + std::to_string(node.id) + " does not put its keys first");
    }
    keys.push_back(input.position(agg.grouping[i]));
  }
  std::vector<sirius::Measure> measures;
  for (std::size_t i = 0; i < agg.functions.size(); ++i) {
    auto const& function = agg.functions[i];
    // A partial count(*) has no argument; its merge reads the slot that carries the count.
    bool const partial_count = !function.is_merge && function.arguments.empty();
    bool const merged_count  = function.is_merge && function.arguments.size() == 1;
    if (function.name != "count" || !(partial_count || merged_count)) {
      fail("aggregate function " + function.name + " of node " + std::to_string(node.id) +
           " is not supported");
    }
    measures.push_back({sirius::AggregateFunction::count_star,
                        merged_count ? input.position(function.arguments[0]) : 0,
                        column_name(fragment, output[agg.grouping.size() + i])});
  }
  return {expect(input.node.aggregate(phase, keys, measures), "aggregate"), slot_refs(output)};
}

built exchange_source(const fe_fragment& fragment, const fe_plan_node& node, const stage_view& view)
{
  if (node.exchange->input_row_tuples.size() != 1) {
    fail("exchange node " + std::to_string(node.id) + " does not read one tuple");
  }
  auto senders = fragment.per_exch_num_senders.find(node.id);
  if (senders == fragment.per_exch_num_senders.end() || senders->second < 1) {
    fail("exchange node " + std::to_string(node.id) + " has no sender count");
  }
  auto const& from = view.sender_of(node.id);
  auto slots       = tuple_slots(fragment, node.exchange->input_row_tuples[0]);
  auto sender_set =
    expect(sirius::WorkerSet::create(from.worker_set, static_cast<std::size_t>(senders->second)),
           "sender set");
  return {
    expect(
      sirius::PlanNode::exchange_source(
        static_cast<std::uint32_t>(node.id), schema_of(fragment, slots), sender_set, from.label),
      "exchange source"),
    slot_refs(slots)};
}

sirius::PlanNode terminal(const fe_fragment& fragment, const built& root, const stage_view& view)
{
  auto const& sink = fragment.sink;
  if (sink.is_result) {
    // The plan's output node returns its input as it is.
    if (sink.output_exprs != root.columns) {
      fail("a result that is not the columns of its last node, in order");
    }
    return expect(root.node.output("result"), "output");
  }
  auto const& to = view.receiver_of(sink.dest_node_id);
  auto targets =
    expect(sirius::WorkerSet::create(to.worker_set, fragment.destinations.size()), "target set");
  std::optional<sirius::Exchange> exchange;
  if (fragment.destinations.size() == 1) {
    exchange = sirius::Exchange::gather(targets);
  } else if (sink.partition_type == "HASH_PARTITIONED") {
    std::vector<std::size_t> keys;
    for (auto const& key : sink.partition_exprs) {
      keys.push_back(root.position(key));
    }
    exchange = sirius::Exchange::hash(std::move(keys), targets);
  } else {
    fail("sink partition " + sink.partition_type + " to " +
         std::to_string(fragment.destinations.size()) + " destinations is not supported");
  }
  return expect(
    root.node.exchange_sink(static_cast<std::uint32_t>(sink.dest_node_id), *exchange, to.label),
    "exchange sink");
}

std::string address_text(const std::optional<fe_address>& address)
{
  return address ? address->hostname + ":" + std::to_string(address->port) : "?";
}

}  // namespace

stage_view stage_view::join(std::span<const fe_fragment> instances)
{
  // A fragment is the set of instances that share a plan; the plan's node ids identify it.
  std::map<std::vector<int>, std::vector<const fe_fragment*>> fragments;
  for (auto const& instance : instances) {
    fragments[node_ids(instance)].push_back(&instance);
  }
  std::map<int, const std::vector<const fe_fragment*>*> sender_of;
  std::map<int, const std::vector<const fe_fragment*>*> receiver_of;
  for (auto const& [ids, members] : fragments) {
    if (!members.front()->sink.is_result) {
      sender_of[members.front()->sink.dest_node_id] = &members;
    }
    for (int id : exchange_ids(*members.front())) {
      receiver_of[id] = &members;
    }
  }
  for (auto const& [id, members] : sender_of) {
    if (!receiver_of.contains(id)) {
      fail("exchange " + std::to_string(id) + " has a sender stage but no receiver stage");
    }
  }
  for (auto const& [id, members] : receiver_of) {
    if (!sender_of.contains(id)) {
      fail("exchange " + std::to_string(id) + " has a receiver stage but no sender stage");
    }
  }

  // Every exchange, checked from both ends.
  for (auto const& [id, senders] : sender_of) {
    auto const& receivers    = *receiver_of.at(id);
    auto const& destinations = senders->front()->destinations;
    for (auto const* sender : *senders) {
      if (sender->destinations != destinations) {
        fail("exchange " + std::to_string(id) + ": its senders disagree on the destinations");
      }
    }
    if (destinations.size() != receivers.size()) {
      fail("exchange " + std::to_string(id) + ": its senders list " +
           std::to_string(destinations.size()) + " destinations, but " +
           std::to_string(receivers.size()) + " receiver instances are present");
    }
    for (auto const& destination : destinations) {
      if (std::none_of(receivers.begin(), receivers.end(), [&](auto const* receiver) {
            return receiver->fragment_instance_id == destination.fragment_instance_id;
          })) {
        fail("exchange " + std::to_string(id) +
             ": a destination is not an instance of the receiver stage");
      }
    }
    for (auto const* receiver : receivers) {
      auto declared = receiver->per_exch_num_senders.find(id);
      auto count    = declared == receiver->per_exch_num_senders.end() ? 0 : declared->second;
      if (count < 0 || static_cast<std::size_t>(count) != senders->size()) {
        fail("exchange " + std::to_string(id) + ": a receiver expects " + std::to_string(count) +
             " senders, but " + std::to_string(senders->size()) + " sender instances are present");
      }
    }
  }

  // Root first, then the senders of each stage's exchanges: frag0 is the root's worker set.
  std::vector<const std::vector<const fe_fragment*>*> order;
  for (auto const& [ids, members] : fragments) {
    if (members.front()->sink.is_result) { order.push_back(&members); }
  }
  for (std::size_t visited = 0; visited < order.size(); ++visited) {
    for (int id : exchange_ids(*order[visited]->front())) {
      order.push_back(sender_of.at(id));
    }
  }

  stage_view view;
  for (std::size_t position = order.size(); position-- > 0;) {
    auto const& members = *order[position];
    auto const& first   = *members.front();
    stage result;
    result.label           = "S" + std::to_string(order.size() - position);
    result.worker_set      = "frag" + std::to_string(position);
    result.node_ids        = node_ids(first);
    result.input_exchanges = exchange_ids(first);
    if (!first.sink.is_result) { result.output_exchange = first.sink.dest_node_id; }
    if (result.input_exchanges.empty()) {
      // Nothing addresses a leaf's instances: its workers are in sender order, without address.
      auto sorted = members;
      std::sort(sorted.begin(), sorted.end(), [](auto const* left, auto const* right) {
        return left->sender_id < right->sender_id;
      });
      for (auto const* member : sorted) {
        result.instances.push_back(member->fragment_instance_id);
        result.endpoints.emplace_back();
      }
    } else {
      // Worker i is destination i of the stage's senders: part i of a hash exchange goes there.
      for (auto const& destination :
           sender_of.at(result.input_exchanges.front())->front()->destinations) {
        result.instances.push_back(destination.fragment_instance_id);
        result.endpoints.emplace_back(destination.brpc_server);
      }
    }
    view._stages.push_back(std::move(result));
  }
  return view;
}

const stage& stage_view::stage_of(const fe_fragment& fragment) const
{
  auto ids   = node_ids(fragment);
  auto found = std::find_if(_stages.begin(), _stages.end(), [&](auto const& candidate) {
    return candidate.node_ids == ids;
  });
  if (found == _stages.end()) { fail("an instance of a fragment that was not joined"); }
  return *found;
}

const stage& stage_view::sender_of(int exchange_id) const
{
  auto found = std::find_if(_stages.begin(), _stages.end(), [&](auto const& candidate) {
    return candidate.output_exchange == exchange_id;
  });
  if (found == _stages.end()) {
    fail("exchange " + std::to_string(exchange_id) + " has no sender stage");
  }
  return *found;
}

const stage& stage_view::receiver_of(int exchange_id) const
{
  auto found = std::find_if(_stages.begin(), _stages.end(), [&](auto const& candidate) {
    auto const& inputs = candidate.input_exchanges;
    return std::find(inputs.begin(), inputs.end(), exchange_id) != inputs.end();
  });
  if (found == _stages.end()) {
    fail("exchange " + std::to_string(exchange_id) + " has no receiver stage");
  }
  return *found;
}

std::string stage_view::header() const
{
  std::string worker_sets;
  std::string bindings;
  for (auto const& stage : _stages) {
    if (!worker_sets.empty()) {
      worker_sets += ", ";
      bindings += "   ";
    }
    worker_sets += stage.worker_set + "[" + std::to_string(stage.instances.size()) + "]";
    bindings += stage.worker_set + " -> [";
    for (std::size_t i = 0; i < stage.endpoints.size(); ++i) {
      bindings += (i ? ", " : "") + address_text(stage.endpoints[i]);
    }
    bindings += "]";
  }
  return "worker sets: " + worker_sets + "\nbindings:    " + bindings + "\n";
}

sirius::Plan translate_fragment(const fe_fragment& fragment, const stage_view& view)
{
  auto const& own = view.stage_of(fragment);
  auto worker =
    std::find(own.instances.begin(), own.instances.end(), fragment.fragment_instance_id);
  if (worker == own.instances.end()) { fail("an instance that was not joined"); }

  // The FE sends a plan's nodes in pre-order. The recorded plans are chains, so the last node
  // is the leaf and each node before it reads the one after.
  std::optional<built> current;
  for (auto node = fragment.nodes.rbegin(); node != fragment.nodes.rend(); ++node) {
    if (node->num_children != (current ? 1 : 0)) {
      fail("plan node " + std::to_string(node->id) + " is not part of a chain");
    }
    if (node->file_scan) {
      current = scan(fragment, *node);
    } else if (node->exchange) {
      current = exchange_source(fragment, *node, view);
    } else if (current) {
      current = aggregate(fragment, *node, *current);
    } else {
      fail("aggregate node " + std::to_string(node->id) + " has no input");
    }
  }
  if (!current) { fail("a fragment without plan nodes"); }

  auto workers =
    expect(sirius::WorkerSet::create(own.worker_set, own.instances.size()), "worker set");
  return expect(sirius::Plan::create_instance(
                  own.label,
                  workers.at(static_cast<std::size_t>(worker - own.instances.begin())),
                  terminal(fragment, *current, view)),
                "instance");
}

std::string describe_joined(const stage_view& view, std::span<const sirius::Plan> plans)
{
  std::map<std::string, std::size_t> seen;
  for (auto const& plan : plans) {
    ++seen[expect(plan.describe(), "describe")];
  }
  auto text = view.header() + "\n";
  for (auto const& stage : view.stages()) {
    auto const first_line                                  = "Stage " + stage.label + " on ";
    const std::pair<const std::string, std::size_t>* found = nullptr;
    for (auto const& entry : seen) {
      if (entry.first.compare(0, first_line.size(), first_line) != 0) { continue; }
      if (found) { fail("the instances of stage " + stage.label + " disagree"); }
      found = &entry;
    }
    if (!found) { fail("stage " + stage.label + " has no plan"); }
    if (found->second != stage.instances.size()) {
      fail("stage " + stage.label + " has " + std::to_string(stage.instances.size()) +
           " workers but " + std::to_string(found->second) + " plans");
    }
    text += found->first;
  }
  return text;
}

}  // namespace sirius::test::starrocks
