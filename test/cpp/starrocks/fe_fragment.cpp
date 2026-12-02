// Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0
#include "starrocks/fe_fragment.hpp"

#include "yyjson.hpp"

#include <fstream>
#include <memory>
#include <sstream>
#include <stdexcept>

namespace sirius::test::starrocks {
namespace {

using namespace duckdb_yyjson;  // NOLINT

[[noreturn]] void fail(const std::string& what)
{
  throw std::runtime_error("FE fragment: " + what);
}

yyjson_val* member(yyjson_val* object, const char* key)
{
  auto* value = yyjson_obj_get(object, key);
  if (value == nullptr) { fail(std::string("missing field '") + key + "'"); }
  return value;
}

std::int64_t integer(yyjson_val* object, const char* key)
{
  auto* value = member(object, key);
  if (!yyjson_is_int(value)) { fail(std::string("field '") + key + "' is not an integer"); }
  return yyjson_get_sint(value);
}

bool boolean(yyjson_val* object, const char* key)
{
  auto* value = member(object, key);
  if (!yyjson_is_bool(value)) { fail(std::string("field '") + key + "' is not a boolean"); }
  return yyjson_get_bool(value);
}

std::string text(yyjson_val* object, const char* key)
{
  auto* value = member(object, key);
  if (!yyjson_is_str(value)) { fail(std::string("field '") + key + "' is not a string"); }
  return {yyjson_get_str(value), yyjson_get_len(value)};
}

/// Calls @p each on every element of the array at @p key.
template <typename Each>
void for_each(yyjson_val* object, const char* key, Each&& each)
{
  auto* array = member(object, key);
  if (!yyjson_is_arr(array)) { fail(std::string("field '") + key + "' is not a list"); }
  std::size_t index;
  std::size_t count;
  yyjson_val* element;
  yyjson_arr_foreach(array, index, count, element) { each(element); }
}

fe_unique_id unique_id(yyjson_val* object, const char* key)
{
  auto* id = member(object, key);
  return {integer(id, "hi"), integer(id, "lo")};
}

/// The scalar type name of a `TTypeDesc`; nested types are not read.
std::string scalar_type(yyjson_val* type_desc)
{
  std::string name;
  std::size_t count = 0;
  for_each(type_desc, "types", [&](yyjson_val* node) {
    if (++count > 1 || text(node, "type") != "SCALAR") { fail("a type that is not one scalar"); }
    name = text(member(node, "scalar_type"), "type");
  });
  if (count == 0) { fail("an empty type"); }
  return name;
}

fe_slot_ref slot_ref(yyjson_val* expr_node)
{
  auto type = text(expr_node, "node_type");
  if (type != "SLOT_REF") { fail("expression node " + type + " where a slot is expected"); }
  auto* ref = member(expr_node, "slot_ref");
  return {static_cast<int>(integer(ref, "slot_id")), static_cast<int>(integer(ref, "tuple_id"))};
}

/// A `TExpr` that is one slot reference.
fe_slot_ref slot_expr(yyjson_val* expr)
{
  std::vector<fe_slot_ref> slots;
  for_each(expr, "nodes", [&](yyjson_val* node) { slots.push_back(slot_ref(node)); });
  if (slots.size() != 1) { fail("an expression that is not one slot"); }
  return slots.front();
}

/// A `TExpr` that is an aggregate function over slots.
fe_aggregate_function aggregate_function(yyjson_val* expr)
{
  fe_aggregate_function function;
  bool first = true;
  for_each(expr, "nodes", [&](yyjson_val* node) {
    if (!first) {
      function.arguments.push_back(slot_ref(node));
      return;
    }
    first     = false;
    auto type = text(node, "node_type");
    if (type != "AGG_EXPR") { fail("expression node " + type + " where an aggregate is expected"); }
    function.name     = text(member(member(node, "fn"), "name"), "function_name");
    function.is_merge = boolean(member(node, "agg_expr"), "is_merge_agg");
  });
  if (first) { fail("an empty aggregate expression"); }
  return function;
}

fe_plan_node plan_node(yyjson_val* node)
{
  fe_plan_node result;
  result.id           = static_cast<int>(integer(node, "node_id"));
  result.num_children = static_cast<int>(integer(node, "num_children"));
  auto type           = text(node, "node_type");
  // Neither is read, so neither may be there to be dropped.
  if (integer(node, "limit") != -1 || yyjson_obj_get(node, "conjuncts") != nullptr) {
    fail("plan node " + std::to_string(result.id) + " has a limit or a predicate");
  }
  if (type == "AGGREGATION_NODE") {
    auto* agg = member(node, "agg_node");
    fe_aggregation aggregation;
    for_each(agg, "grouping_exprs", [&](yyjson_val* expr) {
      aggregation.grouping.push_back(slot_expr(expr));
    });
    for_each(agg, "aggregate_functions", [&](yyjson_val* expr) {
      aggregation.functions.push_back(aggregate_function(expr));
    });
    aggregation.need_finalize         = boolean(agg, "need_finalize");
    aggregation.intermediate_tuple_id = static_cast<int>(integer(agg, "intermediate_tuple_id"));
    aggregation.output_tuple_id       = static_cast<int>(integer(agg, "output_tuple_id"));
    result.aggregation                = std::move(aggregation);
  } else if (type == "FILE_SCAN_NODE") {
    result.file_scan =
      fe_file_scan{static_cast<int>(integer(member(node, "file_scan_node"), "tuple_id"))};
  } else if (type == "EXCHANGE_NODE") {
    fe_exchange exchange;
    for_each(member(node, "exchange_node"), "input_row_tuples", [&](yyjson_val* tuple) {
      exchange.input_row_tuples.push_back(static_cast<int>(yyjson_get_sint(tuple)));
    });
    result.exchange = std::move(exchange);
  } else {
    fail("plan node type " + type + " (node " + std::to_string(result.id) + ") is not supported");
  }
  return result;
}

fe_output_sink output_sink(yyjson_val* sink)
{
  fe_output_sink result;
  auto type = text(sink, "type");
  if (type == "RESULT_SINK") {
    result.is_result = true;
    return result;
  }
  if (type != "DATA_STREAM_SINK") { fail("sink type " + type + " is not supported"); }
  auto* stream          = member(sink, "stream_sink");
  auto* partition       = member(stream, "output_partition");
  result.dest_node_id   = static_cast<int>(integer(stream, "dest_node_id"));
  result.partition_type = text(partition, "type");
  for_each(partition, "partition_exprs", [&](yyjson_val* expr) {
    result.partition_exprs.push_back(slot_expr(expr));
  });
  return result;
}

/// A list of `[key, value]` pairs, as thrift_to_json.py writes a map.
template <typename Each>
void for_each_entry(yyjson_val* object, const char* key, Each&& each)
{
  for_each(object, key, [&](yyjson_val* pair) {
    if (!yyjson_is_arr(pair) || yyjson_arr_size(pair) != 2) {
      fail(std::string("field '") + key + "' is not a list of pairs");
    }
    each(yyjson_arr_get(pair, 0), yyjson_arr_get(pair, 1));
  });
}

fe_fragment fragment(yyjson_val* root)
{
  fe_fragment result;
  auto* plan_fragment = member(root, "fragment");
  for_each(member(plan_fragment, "plan"), "nodes", [&](yyjson_val* node) {
    result.nodes.push_back(plan_node(node));
  });
  result.sink = output_sink(member(plan_fragment, "output_sink"));
  if (yyjson_obj_get(plan_fragment, "output_exprs") != nullptr) {
    for_each(plan_fragment, "output_exprs", [&](yyjson_val* expr) {
      result.sink.output_exprs.push_back(slot_expr(expr));
    });
  }

  for_each(member(root, "desc_tbl"), "slotDescriptors", [&](yyjson_val* slot) {
    result.slots.push_back({static_cast<int>(integer(slot, "id")),
                            static_cast<int>(integer(slot, "parent")),
                            text(slot, "colName"),
                            scalar_type(member(slot, "slotType")),
                            boolean(slot, "isNullable")});
  });

  auto* params                = member(root, "params");
  result.query_id             = unique_id(params, "query_id");
  result.fragment_instance_id = unique_id(params, "fragment_instance_id");
  result.sender_id            = static_cast<int>(integer(params, "sender_id"));
  for_each(params, "destinations", [&](yyjson_val* destination) {
    auto* server = member(destination, "brpc_server");
    result.destinations.push_back(
      {unique_id(destination, "fragment_instance_id"),
       {text(server, "hostname"), static_cast<int>(integer(server, "port"))}});
  });
  for_each_entry(params, "per_exch_num_senders", [&](yyjson_val* node_id, yyjson_val* senders) {
    result.per_exch_num_senders[static_cast<int>(yyjson_get_sint(node_id))] =
      static_cast<int>(yyjson_get_sint(senders));
  });
  for_each_entry(params, "per_node_scan_ranges", [&](yyjson_val* node_id, yyjson_val* ranges) {
    if (!yyjson_is_arr(ranges)) { fail("scan ranges that are not a list"); }
    std::size_t index;
    std::size_t count;
    yyjson_val* range;
    yyjson_arr_foreach(ranges, index, count, range)
    {
      fe_scan_range scan_range{static_cast<int>(yyjson_get_sint(node_id)), {}};
      auto* broker = member(member(range, "scan_range"), "broker_scan_range");
      for_each(broker, "ranges", [&](yyjson_val* file) {
        scan_range.files.push_back(
          {text(file, "path"), integer(file, "start_offset"), integer(file, "size")});
      });
      result.scan_ranges.push_back(std::move(scan_range));
    }
  });
  return result;
}

}  // namespace

fe_fragment parse_fe_fragment(std::string_view json)
{
  std::unique_ptr<yyjson_doc, decltype(&yyjson_doc_free)> doc(
    yyjson_read(json.data(), json.size(), 0), yyjson_doc_free);
  if (!doc) { fail("not JSON"); }
  return fragment(yyjson_doc_get_root(doc.get()));
}

fe_fragment load_fe_fragment(const std::filesystem::path& path)
{
  std::ifstream file(path);
  if (!file) { fail("cannot read " + path.string()); }
  std::ostringstream content;
  content << file.rdbuf();
  return parse_fe_fragment(content.str());
}

}  // namespace sirius::test::starrocks
