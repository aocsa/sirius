// Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0
#include "plan/prepare.hpp"

#include "c_api/plan_internal.hpp"
#include "cucascade/utils/overloaded.hpp"
#include "cudf/cudf_utils.hpp"
#include "exchange/exchange_service.hpp"
#include "exchange/fragment_edges.hpp"
#include "exchange/transport.hpp"
#include "exec/stream_bind_catalog.hpp"
#include "expression/ast/node.hpp"
#include "helper/type_conversions.hpp"
#include "op/distributed/bloom_all_gather_merge.hpp"
#include "op/dynamic_filter/dynamic_filter_key_domain.hpp"
#include "op/dynamic_filter/sirius_dynamic_filter.hpp"
#include "op/partition/consumer_partition_policy.hpp"
#include "op/scan/dynamic_filter_merge.hpp"
#include "op/scan/parquet_gpu_ingestible.hpp"
#include "op/scan/sirius_gpu_scan_operator.hpp"
#include "op/scan/sirius_physical_dynamic_filter.hpp"
#include "op/sirius_physical_column_data_scan.hpp"
#include "op/sirius_physical_cte.hpp"
#include "op/sirius_physical_filter.hpp"
#include "op/sirius_physical_grouped_aggregate.hpp"
#include "op/sirius_physical_grouped_aggregate_merge.hpp"
#include "op/sirius_physical_hash_join.hpp"
#include "op/sirius_physical_nested_loop_join.hpp"
#include "op/sirius_physical_order.hpp"
#include "op/sirius_physical_partition.hpp"
#include "op/sirius_physical_projection.hpp"
#include "op/sirius_physical_top_n.hpp"
#include "op/sirius_physical_top_n_merge.hpp"
#include "op/sirius_physical_ungrouped_aggregate.hpp"
#include "op/sirius_physical_ungrouped_aggregate_merge.hpp"
#include "plan/waiting_scan.hpp"
#include "planner/distributed_plan.hpp"
#include "planner/dynamic_filter/dynamic_filter_target_discovery.hpp"
#include "planner/sirius_physical_plan_generator.hpp"
#include "planner/sirius_plan_join_utils.hpp"
#include "scan_manager/sirius_scan_manager.hpp"
#include "sirius/exception.hpp"
#include "sirius_context.hpp"
#include "transparent/read_view_registry.hpp"

#include <duckdb/common/serializer/binary_serializer.hpp>
#include <duckdb/common/serializer/memory_stream.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/planner/bound_result_modifier.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/filter/expression_filter.hpp>
#include <duckdb/planner/operator/logical_dummy_scan.hpp>
#include <duckdb/planner/table_filter_set.hpp>

#include <algorithm>
#include <array>
#include <iterator>
#include <map>
#include <numeric>
#include <optional>
#include <set>
#include <span>
#include <string_view>
#include <tuple>
#include <utility>

namespace sirius::plan {
namespace {

namespace ir = sirius::c_api::plan;

using operator_ptr = duckdb::unique_ptr<op::sirius_physical_operator>;

sirius::logical_type logical_type(sirius_data_type type)
{
  switch (type) {
    case SIRIUS_TYPE_BOOLEAN: return sirius::logical_type::make(sirius::type_id::BOOLEAN);
    case SIRIUS_TYPE_INT64: return sirius::logical_type::make(sirius::type_id::BIGINT);
    case SIRIUS_TYPE_FLOAT64: return sirius::logical_type::make(sirius::type_id::DOUBLE);
    case SIRIUS_TYPE_DATE32: return sirius::logical_type::make(sirius::type_id::DATE);
    case SIRIUS_TYPE_INT32: return sirius::logical_type::make(sirius::type_id::INTEGER);
    default: return sirius::logical_type::make(sirius::type_id::VARCHAR);
  }
}

duckdb::vector<sirius::logical_type> logical_types(const sirius_schema& schema)
{
  duckdb::vector<sirius::logical_type> types;
  for (const auto& field : schema.fields) {
    types.push_back(logical_type(field.type));
  }
  return types;
}

std::unique_ptr<ast::node> column(const sirius_schema& schema, std::size_t index)
{
  return std::make_unique<ast::node>(
    ast::reference{static_cast<uint32_t>(index), logical_type(schema.fields[index].type)});
}

/// @p expression as the engine's own expression tree: the operators take no DuckDB expression.
std::unique_ptr<ast::node> to_ast(const sirius_expression& expression)
{
  auto type = logical_type(expression.type);
  if (auto reference = std::get_if<ir::column>(&expression.value)) {
    return std::make_unique<ast::node>(
      ast::reference{static_cast<uint32_t>(reference->index), std::move(type)});
  }
  if (auto compared = std::get_if<ir::comparison>(&expression.value)) {
    ast::comparison comparison;
    // sirius_comparison and comparison_type list the six comparisons in one order.
    comparison.op    = static_cast<sirius::comparison_type>(compared->operation);
    comparison.left  = to_ast(*compared->left);
    comparison.right = to_ast(*compared->right);
    return std::make_unique<ast::node>(std::move(comparison));
  }
  if (auto both = std::get_if<ir::logical>(&expression.value)) {
    ast::conjunction conjunction;
    conjunction.op = both->operation == SIRIUS_LOGICAL_AND ? ast::conjunction::kind::op_and
                                                           : ast::conjunction::kind::op_or;
    conjunction.children.push_back(to_ast(*both->left));
    conjunction.children.push_back(to_ast(*both->right));
    return std::make_unique<ast::node>(std::move(conjunction));
  }
  if (auto operation = std::get_if<ir::arithmetic>(&expression.value)) {
    constexpr std::array functions{sirius::function_id::add,
                                   sirius::function_id::sub,
                                   sirius::function_id::mul,
                                   sirius::function_id::div};
    std::vector<std::unique_ptr<ast::node>> arguments;
    arguments.push_back(to_ast(*operation->left));
    arguments.push_back(to_ast(*operation->right));
    return std::make_unique<ast::node>(
      ast::function_call{functions[operation->operation], std::move(arguments), std::move(type)});
  }
  if (auto chosen = std::get_if<ir::choice>(&expression.value)) {
    std::vector<ast::case_expr::when_then> cases;
    cases.push_back({to_ast(*chosen->condition), to_ast(*chosen->then)});
    return std::make_unique<ast::node>(
      ast::case_expr{std::move(cases), to_ast(*chosen->otherwise), std::move(type)});
  }
  if (auto matched = std::get_if<ir::like>(&expression.value)) {
    // The pattern goes as stated; no optimizer turns 'PROMO%' into a prefix test.
    std::vector<std::unique_ptr<ast::node>> arguments;
    arguments.push_back(to_ast(*matched->input));
    arguments.push_back(std::make_unique<ast::node>(ast::constant{
      sirius::value{matched->pattern}, sirius::logical_type::make(sirius::type_id::VARCHAR)}));
    return std::make_unique<ast::node>(
      ast::function_call{sirius::function_id::like, std::move(arguments), std::move(type)});
  }
  if (auto tested = std::get_if<ir::is_not_null>(&expression.value)) {
    return std::make_unique<ast::node>(
      ast::unary_op{ast::unary_op::kind::op_is_not_null, to_ast(*tested->input)});
  }
  if (auto tested = std::get_if<ir::is_null>(&expression.value)) {
    return std::make_unique<ast::node>(
      ast::unary_op{ast::unary_op::kind::op_is_null, to_ast(*tested->input)});
  }
  if (auto negated = std::get_if<ir::negation>(&expression.value)) {
    return std::make_unique<ast::node>(
      ast::unary_op{ast::unary_op::kind::op_not, to_ast(*negated->input)});
  }
  if (auto extracted = std::get_if<ir::year>(&expression.value)) {
    std::vector<std::unique_ptr<ast::node>> arguments;
    arguments.push_back(to_ast(*extracted->input));
    return std::make_unique<ast::node>(
      ast::function_call{sirius::function_id::year, std::move(arguments), std::move(type)});
  }
  if (auto converted = std::get_if<ir::cast>(&expression.value)) {
    return std::make_unique<ast::node>(ast::cast{to_ast(*converted->input), std::move(type)});
  }
  if (auto sliced = std::get_if<ir::substring>(&expression.value)) {
    // The evaluator reads the two bounds as BIGINT constants, the start 1-based as the plan's.
    auto const bigint = sirius::logical_type::make(sirius::type_id::BIGINT);
    std::vector<std::unique_ptr<ast::node>> arguments;
    arguments.push_back(to_ast(*sliced->input));
    arguments.push_back(
      std::make_unique<ast::node>(ast::constant{sirius::value{int64_t{sliced->start}}, bigint}));
    arguments.push_back(
      std::make_unique<ast::node>(ast::constant{sirius::value{int64_t{sliced->length}}, bigint}));
    return std::make_unique<ast::node>(
      ast::function_call{sirius::function_id::substring, std::move(arguments), std::move(type)});
  }
  // A NULL literal has no value to take: the constant stays the NULL it starts as.
  sirius::value literal;
  if (auto value = std::get_if<int64_t>(&expression.value)) {
    literal = *value;
  } else if (auto value = std::get_if<int32_t>(&expression.value)) {
    literal = *value;
  } else if (auto value = std::get_if<bool>(&expression.value)) {
    literal = *value;
  } else if (auto value = std::get_if<double>(&expression.value)) {
    literal = *value;
  } else if (auto value = std::get_if<ir::date>(&expression.value)) {
    literal = sirius::date_value{value->days};
  } else if (auto value = std::get_if<std::string>(&expression.value)) {
    literal = *value;
  }
  return std::make_unique<ast::node>(ast::constant{std::move(literal), std::move(type)});
}

const char* node_name(const sirius_plan_node& node)
{
  // In the order of sirius_plan_node::value_type, as sirius_plan_describe() names them.
  constexpr std::array names{"ParquetScan",
                             "Filter",
                             "Scan",
                             "Aggregate",
                             "ExchangeSink",
                             "ExchangeSource",
                             "Output",
                             "Project",
                             "Sort",
                             "HashJoin",
                             "TopN",
                             "NestedLoopJoin",
                             "RuntimeFilterSink",
                             "RuntimeFilterSource"};
  return names[node.value.index()];
}

// ---- What prepare() decides before the fragment is built: the inputs, the place of each sink,
// ---- and a refusal of what the operators below cannot run.

using refusal = std::optional<unsupported>;

refusal refuse(const sirius_plan_node& node, std::string reason)
{ return unsupported{node_name(node), std::move(reason)}; }

/// The exchange's number for the execution that @p id names: the FNV-1a 64 hash of its bytes,
/// reduced to the numbers a stream id keeps. std::hash can differ between two builds, and every
/// process of the execution must get this number.
std::uint64_t exchange_query(std::string_view id)
{
  std::uint64_t hash = 0xcbf29ce484222325ULL;
  for (unsigned char const byte : id) {
    hash ^= byte;
    hash *= 0x100000001b3ULL;
  }
  return hash % (exchange::distributed_query_limit - 1) + 1;
}

/// An edge is a stream of the execution, and a stream id numbers streams in its low bits.
refusal check_edge(const sirius_plan_node& node, const ir::port& port)
{
  auto const streams = std::uint64_t{1} << exchange::query_stream_bits;
  if (port.edge_id < streams) { return std::nullopt; }
  return refuse(node,
                "edge id " + std::to_string(port.edge_id) +
                  " does not fit a stream id: the engine numbers the edges of an execution below " +
                  std::to_string(streams));
}

const char* build_side_name(sirius_join_build_side side)
{ return side == SIRIUS_JOIN_BUILD_AUTO ? "AUTO" : "LEFT"; }

/// The engine's type of a plan's hash join.
duckdb::JoinType engine_join_type(sirius_join_type type)
{
  constexpr std::array types{duckdb::JoinType::INNER,
                             duckdb::JoinType::SEMI,
                             duckdb::JoinType::LEFT,
                             duckdb::JoinType::RIGHT_SEMI,
                             duckdb::JoinType::RIGHT_ANTI,
                             duckdb::JoinType::MARK,
                             duckdb::JoinType::RIGHT};
  return types[type - SIRIUS_JOIN_INNER];
}

/// The two ends of the runtime filters of the plans, by filter id.
struct filter_ends {
  /// A sink, and the hash join it is on the right input of, which builds the filter.
  struct sink {
    const sirius_plan_node* node;
    const sirius_plan_node* join;
  };
  /// A source, and the topmost of the sources over its scan: the sources under one top are
  /// the filters of one scan.
  struct source {
    const sirius_plan_node* node;
    const sirius_plan_node* top;
    bool operator==(const source&) const = default;
  };
  std::map<std::uint32_t, sink> sinks;
  std::multimap<std::uint32_t, source> sources;
};

/// The exchange sources of one edge in the plans of this process.
struct edge_reads {
  std::size_t sources = 0;
  /// Those that state the edge shared.
  std::size_t shared            = 0;
  const sirius_plan_node* first = nullptr;
};

/// Refuses the first node at or under @p node that has no operator, declares each exchange
/// source as an input of the fragment in @p inputs and counts it in @p reads, and adds the
/// runtime filter nodes that are where the engine runs them to @p filters.
/// @throws sirius::invalid_input_exception on a second sink of one runtime filter, and on
///         sources that share an edge with other column types or another number of senders.
refusal check_node(const sirius_plan_node& node,
                   std::map<exec::stream_id_t, exec::stream_input_spec>& inputs,
                   filter_ends& filters,
                   std::map<std::uint32_t, edge_reads>& reads)
{
  auto const build_side = [&](const auto& joined) -> refusal {
    if (joined.build_side == SIRIUS_JOIN_BUILD_RIGHT) { return std::nullopt; }
    return refuse(node,
                  std::string("its build side is ") + build_side_name(joined.build_side) +
                    ", and the engine builds a join from its right input");
  };
  auto const input_of = [&](const auto& with_input) {
    return check_node(*with_input.input, inputs, filters, reads);
  };
  return std::visit(
    cucascade::utils::overloaded{
      [&](const ir::parquet_scan& scan) -> refusal {
        if (std::holds_alternative<ir::local_file>(scan.source())) { return std::nullopt; }
        return refuse(node, "it reads an S3 object, and the scan of a plan reads local files");
      },
      [](const ir::parquet_split_scan&) -> refusal { return std::nullopt; },
      [&](const ir::exchange_source& source) -> refusal {
        if (auto refused = check_edge(node, source.port)) { return refused; }
        exec::stream_input_spec input;
        for (const auto& field : node.schema->fields) {
          input.names.push_back(field.name);
        }
        input.types    = logical_types(*node.schema);
        input.exchange = exec::exchange_input{source.port.edge_id, source.port.sender_count};
        auto& of       = reads[source.port.edge_id];
        if (of.sources == 0) {
          of.first = &node;
        } else if (source.shared &&
                   (input.types != logical_types(*of.first->schema) ||
                    source.port.sender_count !=
                      std::get<ir::exchange_source>(of.first->value).port.sender_count)) {
          throw sirius::invalid_input_exception(
            "prepare: the exchange sources of edge {}, which is stated shared, do not have the "
            "same column types and number of senders",
            source.port.edge_id);
        }
        ++of.sources;
        if (source.shared) { ++of.shared; }
        // The fragment has one input for an edge, however many sources share it. Sources of
        // which only some state it are the caller's mistake (check_shared()).
        if (inputs.emplace(source.port.edge_id, std::move(input)).second || of.shared != 0) {
          return std::nullopt;
        }
        // An edge has one stream in a process, and a stream one receiver.
        return refuse(node,
                      "edge " + std::to_string(source.port.edge_id) +
                        " is read by two exchange sources of this process, and the engine reads "
                        "an edge with one source in a process unless each states it shared");
      },
      [&](const ir::aggregate& aggregate) { return input_of(aggregate); },
      [&](const ir::filter& filter) { return input_of(filter); },
      [&](const ir::project& project) { return input_of(project); },
      [&](const ir::sort& sort) { return input_of(sort); },
      [&](const ir::top_n& top_n) { return input_of(top_n); },
      [&](const ir::hash_join& joined) -> refusal {
        if (auto refused = build_side(joined)) { return refused; }
        // The sinks directly on the right input are the filters the join builds from its keys.
        const sirius_plan_node* right = joined.right.get();
        while (auto sink = std::get_if<ir::runtime_filter_sink>(&right->value)) {
          if (joined.count) {
            return refuse(*right,
                          "its join counts the matches of its right keys, and the engine builds "
                          "no runtime filter in a join that counts");
          }
          if (!planner::probe_filter_join_type_admissible(engine_join_type(joined.type))) {
            return refuse(*right,
                          "its join returns left rows that have no match, so the engine builds "
                          "no runtime filter for its left input");
          }
          if (std::ranges::find(joined.right_keys, sink->column) == joined.right_keys.end()) {
            return refuse(*right,
                          "its column '" + right->schema->fields[sink->column].name +
                            "' is not a key of the join it is the right input of");
          }
          if (!filters.sinks.emplace(sink->filter_id, filter_ends::sink{right, &node}).second) {
            throw sirius::invalid_input_exception("prepare: runtime filter {} has two sinks",
                                                  sink->filter_id);
          }
          right = sink->input.get();
        }
        if (auto refused = check_node(*right, inputs, filters, reads)) { return refused; }
        return check_node(*joined.left, inputs, filters, reads);
      },
      [&](const ir::nested_loop_join& joined) -> refusal {
        if (auto refused = build_side(joined)) { return refused; }
        if (auto refused = check_node(*joined.right, inputs, filters, reads)) { return refused; }
        return check_node(*joined.left, inputs, filters, reads);
      },
      [&](const ir::runtime_filter_sink&) {
        return refuse(node,
                      "it is not the right input of a hash join, and the engine builds a runtime "
                      "filter from the right input of a hash join");
      },
      [&](const ir::runtime_filter_source&) -> refusal {
        // The sources directly over a split scan are the filters that scan applies.
        const sirius_plan_node* below = &node;
        while (auto source = std::get_if<ir::runtime_filter_source>(&below->value)) {
          // A node that two nodes of a plan read is met once for each.
          auto const [first, last] = filters.sources.equal_range(source->filter_id);
          auto const met           = filter_ends::source{below, &node};
          if (std::find_if(first, last, [&](const auto& end) { return end.second == met; }) ==
              last) {
            filters.sources.emplace(source->filter_id, met);
          }
          below = source->input.get();
        }
        if (std::holds_alternative<ir::parquet_split_scan>(below->value)) { return std::nullopt; }
        return refuse(node,
                      "it is not over a split scan, and the engine applies a runtime filter "
                      "where a split scan reads");
      },
      // The builder gives a terminal no node above it.
      [&](const ir::exchange_sink&) { return refuse(node, "it is not the root of its plan"); },
      [&](const ir::output&) { return refuse(node, "it is not the root of its plan"); }},
    node.value);
}

/// Refuses a runtime filter whose two ends are not both in the plans, or do not agree on a key
/// type that the engine's dynamic filters take, and a scan with two filters of one join key.
refusal check_filter_ends(const filter_ends& filters)
{
  for (const auto& [id, source] : filters.sources) {
    if (!filters.sinks.contains(id)) {
      return refuse(*source.node,
                    "the sink of runtime filter " + std::to_string(id) +
                      " is not in this fragment: none of its plans builds the filter");
    }
  }
  // By the top source of a scan, the join and the position of its key.
  std::set<std::tuple<const sirius_plan_node*, const sirius_plan_node*, std::ptrdiff_t>> bound;
  for (const auto& [id, sink] : filters.sinks) {
    auto const& built        = std::get<ir::runtime_filter_sink>(sink.node->value);
    auto const& key          = sink.node->schema->fields[built.column];
    auto const [first, last] = filters.sources.equal_range(id);
    auto const& keys         = std::get<ir::hash_join>(sink.join->value).right_keys;
    auto const position      = std::distance(keys.begin(), std::ranges::find(keys, built.column));
    if (first == last) {
      return refuse(*sink.node,
                    "no source of runtime filter " + std::to_string(id) +
                      " is in this fragment: none of its plans applies the filter");
    }
    // Every column type of a plan has a cuDF type.
    if (!op::membership_key_supported(*sirius::get_cudf_type(logical_type(key.type)))) {
      return refuse(*sink.node,
                    "its column '" + key.name +
                      "' has a type that the engine's dynamic filters do not take: they take "
                      "Int64, Int32, Date32 and String keys");
    }
    for (auto source = first; source != last; ++source) {
      auto const& node    = *source->second.node;
      auto const& applied = std::get<ir::runtime_filter_source>(node.value);
      auto const& column  = node.schema->fields[applied.column];
      if (column.type != key.type) {
        return refuse(node,
                      "its column '" + column.name + "' does not have the type of '" + key.name +
                        "', the key that the sink of runtime filter " + std::to_string(id) +
                        " gives");
      }
      // A join publishes one filter of a key to a scan.
      if (!bound.emplace(source->second.top, sink.join, position).second) {
        return refuse(node,
                      "its scan applies two runtime filters that one join builds from one key, "
                      "and the engine gives a scan one filter of a join key");
      }
    }
  }
  return std::nullopt;
}

/// The merge of each hash join whose runtime filter sinks merge, by the join.
/// @throws sirius::invalid_input_exception on sinks of one join that do not state one merge, on
///         a merge whose sender count is not the number of ranks of the exchange, and on an
///         edge number of a merge that does not fit a stream id, that another merge takes or
///         that is in @p used, the edges the plans read and send on.
std::map<const sirius_plan_node*, ir::filter_merge> merges_of(const filter_ends& filters,
                                                              const execution_bindings& bindings,
                                                              std::set<std::uint32_t> used)
{
  struct stated {
    std::optional<ir::filter_merge> merge;
    std::set<std::size_t> columns;
  };
  std::map<const sirius_plan_node*, stated> by_join;
  for (const auto& [id, sink] : filters.sinks) {
    auto const& built      = std::get<ir::runtime_filter_sink>(sink.node->value);
    auto const [of, first] = by_join.try_emplace(sink.join, stated{built.merge, {}});
    if (!first && of->second.merge != built.merge) {
      throw sirius::invalid_input_exception(
        "prepare: runtime filter {} is one of the sinks on the right input of one hash join, "
        "which do not state one merge",
        id);
    }
    of->second.columns.insert(built.column);
  }
  std::map<const sirius_plan_node*, ir::filter_merge> merges;
  for (const auto& [join, of] : by_join) {
    if (!of.merge) { continue; }
    // The merge waits for a part from every rank of the exchange.
    if (bindings.service && of.merge->sender_count != bindings.service->world_size()) {
      throw sirius::invalid_input_exception(
        "prepare: a hash join merges its runtime filters across {} sender(s), and the exchange "
        "has {} rank(s)",
        of.merge->sender_count,
        bindings.service->world_size());
    }
    for (std::uint64_t edge = of.merge->edge_id; edge < of.merge->edge_id + of.columns.size();
         ++edge) {
      // A larger number would be a stream of another execution.
      if (edge >= std::uint64_t{1} << exchange::query_stream_bits ||
          !used.insert(static_cast<std::uint32_t>(edge)).second) {
        throw sirius::invalid_input_exception(
          "prepare: a filter merge takes edge number {}, which a port or another merge of the "
          "plans uses or which is not below 2^{}",
          edge,
          exchange::query_stream_bits);
      }
    }
    merges.emplace(join, *of.merge);
  }
  return merges;
}

/// @throws sirius::invalid_input_exception on an edge that some of its sources state shared and
///         others do not, and on one that its only source states shared.
void check_shared(const std::map<std::uint32_t, edge_reads>& reads)
{
  for (const auto& [edge, of] : reads) {
    if (of.shared != 0 && of.shared != of.sources) {
      throw sirius::invalid_input_exception(
        "prepare: edge {} is read by {} exchange sources of this process, and not every one "
        "states it shared",
        edge,
        of.sources);
    }
    if (of.sources == 1 && of.shared == 1) {
      throw sirius::invalid_input_exception(
        "prepare: edge {} is stated shared, and one exchange source of this process reads it",
        edge);
    }
  }
}

/// The ranks that @p bindings give the partitions of the edge that @p port sends on.
/// @throws sirius::invalid_input_exception unless they are one rank per partition, each a rank
///         of the exchange's world.
const std::vector<exchange::worker_t>& ranks_of(const ir::port& port,
                                                const execution_bindings& bindings)
{
  auto const ranks = bindings.edge_ranks.find(port.edge_id);
  if (ranks == bindings.edge_ranks.end() || ranks->second.size() != port.partition_count) {
    throw sirius::invalid_input_exception(
      "prepare: edge {} has {} partitions, which the bindings do not give a rank each",
      port.edge_id,
      port.partition_count);
  }
  if (bindings.service) {
    for (auto const rank : ranks->second) {
      if (rank >= bindings.service->world_size()) {
        throw sirius::invalid_input_exception(
          "prepare: edge {} sends to rank {}, which is not one of the {} ranks of the exchange",
          port.edge_id,
          rank,
          bindings.service->world_size());
      }
    }
  }
  return ranks->second;
}

/// Where a sink with @p port sends: partition p of its edge to @p ranks[p].
op::exchange_spec routing(const ir::port& port, const std::vector<exchange::worker_t>& ranks)
{
  op::exchange_spec spec;
  if (port.scheme == SIRIUS_PARTITION_SINGLE) {
    spec.routing = op::exchange_spec::mode::gather;
    spec.target  = ranks.front();
  } else if (port.scheme == SIRIUS_PARTITION_BROADCAST) {
    spec.routing = op::exchange_spec::mode::broadcast;
    spec.targets = ranks;
  } else {
    spec.key_columns.assign(port.keys.begin(), port.keys.end());
    spec.targets = ranks;
  }
  return spec;
}

/// A plan of this process whose exchange sink another of its plans reads, or runs under.
struct producer {
  std::shared_ptr<const sirius_plan_node> body;
  exec::exchange_output output;
};

/// By the edge a producer sends on.
using producers = std::map<std::uint32_t, producer>;

/// The edge of the producer whose sink goes under an exchange source, by the edge the source
/// reads.
using placement = std::map<std::uint32_t, std::uint32_t>;

/// Gives each producer the exchange source its sink runs under, as distribute_plan() puts a
/// worker's own sink: where a plan of this process sends on the edge a source reads, under that
/// source, so one fragment runs both plans and the source still reads what other processes send.
///
/// A source that only other processes send to has no such producer. It takes the last of
/// @p unread, the producers that no plan of this process reads: that sink sends to other
/// processes only, so the source gets no row from it and only keeps its pipeline open until the
/// sink has finished. The plans are in dependency order, so what goes under a source is before
/// the source's own plan, as a sink is before its reader.
///
/// Walks the sources at and under @p node in the order node_operator() builds them: the right
/// input of a join before its left input.
void place_producers(const sirius_plan_node& node,
                     const producers& senders,
                     std::vector<std::uint32_t>& unread,
                     placement& under)
{
  if (auto source = std::get_if<ir::exchange_source>(&node.value)) {
    auto sender = senders.find(source->port.edge_id);
    // A shared source feeds every reader of its edge, so it takes no such producer, which
    // would hold them all back.
    if (sender == senders.end() && !unread.empty() && !source->shared) {
      sender = senders.find(unread.back());
      unread.pop_back();
    }
    // The first source of a shared edge places its sender; the others read the same one.
    if (sender != senders.end() && under.emplace(source->port.edge_id, sender->first).second) {
      place_producers(*sender->second.body, senders, unread, under);
    }
    return;
  }
  if (auto* right = sirius_plan_node_right_input(&node)) {
    place_producers(*right, senders, unread, under);
  }
  if (auto* input = sirius_plan_node_input(&node)) {
    place_producers(*input, senders, unread, under);
  }
}

/// Whether a producer that no plan of this process reads runs under an exchange source at or
/// under @p node, or under one of the plans whose sinks run there (place_producers()).
bool takes_unread(const sirius_plan_node& node, const producers& senders, const placement& under)
{
  if (auto source = std::get_if<ir::exchange_source>(&node.value)) {
    auto const placed = under.find(source->port.edge_id);
    if (placed == under.end()) { return false; }
    return placed->second != source->port.edge_id ||
           takes_unread(*senders.at(placed->second).body, senders, under);
  }
  auto* right = sirius_plan_node_right_input(&node);
  auto* input = sirius_plan_node_input(&node);
  return (right && takes_unread(*right, senders, under)) ||
         (input && takes_unread(*input, senders, under));
}

/// Adds to @p sources the runtime filter sources at and under @p node, and those of the plans
/// whose rows reach it in this fragment: a sink that runs under a source of another edge
/// (place_producers()) feeds the node through other processes, if at all. No filter crosses a
/// shared edge: a scan under it would drop the rows that one reader's join cannot match for
/// the other readers too.
void filter_sources_under(const sirius_plan_node& node,
                          const producers& senders,
                          const placement& under,
                          std::set<const sirius_plan_node*>& sources)
{
  if (std::holds_alternative<ir::runtime_filter_source>(node.value)) { sources.insert(&node); }
  if (auto source = std::get_if<ir::exchange_source>(&node.value)) {
    auto const edge   = source->port.edge_id;
    auto const placed = under.find(edge);
    if (placed != under.end() && placed->second == edge && !source->shared) {
      filter_sources_under(*senders.at(edge).body, senders, under, sources);
    }
    return;
  }
  if (auto* right = sirius_plan_node_right_input(&node)) {
    filter_sources_under(*right, senders, under, sources);
  }
  if (auto* input = sirius_plan_node_input(&node)) {
    filter_sources_under(*input, senders, under, sources);
  }
}

/// Refuses a runtime filter source that is not under the left input of the join that builds its
/// filter. The join publishes the filter to the scans it finds there. A scan that waits for
/// the filter under the right input would wait for its own rows, and so could one whose rows
/// reach the join through another process.
refusal check_filter_positions(const filter_ends& filters,
                               const producers& senders,
                               const placement& under)
{
  for (const auto& [id, sink] : filters.sinks) {
    auto const& join = std::get<ir::hash_join>(sink.join->value);
    std::set<const sirius_plan_node*> probing;
    std::set<const sirius_plan_node*> building;
    filter_sources_under(*join.left, senders, under, probing);
    filter_sources_under(*join.right, senders, under, building);
    auto const [first, last] = filters.sources.equal_range(id);
    for (auto source = first; source != last; ++source) {
      if (!probing.contains(source->second.node) || building.contains(source->second.node)) {
        return refuse(*source->second.node,
                      "it is not under the left input of the join that builds runtime filter " +
                        std::to_string(id) +
                        " in this fragment, and the engine applies a filter to the scans whose "
                        "rows its join reads from its left input");
      }
    }
  }
  return std::nullopt;
}

// ---- The operators, built when the fragment is.

/// Where a scan applies a runtime filter: its channel, shared by all filters of the scan, and
/// the column of its output the filter is for.
struct filter_target {
  /// The scan, where the source states SIRIUS_FILTER_WAIT_BUILD; else null.
  waiting_scan* scan;
  std::shared_ptr<op::sirius_dynamic_filter_set> channel;
  std::size_t column;
};

/// An edge that more than one exchange source of the plans reads. Its one EXCHANGE_SOURCE
/// becomes the definition of a CTE, and each read a CTE_SCAN of it.
struct shared_edge {
  operator_ptr definition;
  /// As sirius_physical_cte::cte_scans takes them.
  duckdb::vector<duckdb::const_reference<op::sirius_physical_operator>> scans;
};

struct build_state {
  duckdb::ClientContext& context;
  duckdb::SiriusContext& sirius;
  const producers& senders;
  const placement& under;
  /// By the hash join whose runtime filter sinks merge.
  const std::map<const sirius_plan_node*, ir::filter_merge>& merges;
  exec::exchange_edges edges;
  /// The contracts of the scans.
  std::shared_ptr<transparent::read_view_registry> read_views =
    std::make_shared<transparent::read_view_registry>();
  uint64_t generation     = planner::reserve_standalone_plan_generation();
  uint64_t next_scan_node = 1;
  /// By filter id: the scans built so far that apply a filter which no join built so far
  /// publishes. A join takes those of the filters it builds, which are under its left input.
  std::multimap<std::uint32_t, filter_target> filters;
  /// By edge id.
  std::map<std::uint32_t, shared_edge> shared;
  /// The shared edges in the order their definitions were completed.
  std::vector<std::uint32_t> shared_done;
};

/// The predicate of @p scan as the filters DuckDB's optimizer gives a planned scan: one per
/// column, at the column's position in the scan, which ANDs the column's terms.
duckdb::unique_ptr<duckdb::TableFilterSet> table_filters(const sirius_plan_node& node,
                                                         const ir::parquet_split_scan& scan)
{
  auto value = [](const sirius_expression& literal) {
    if (auto number = std::get_if<int64_t>(&literal.value)) {
      return duckdb::Value::BIGINT(*number);
    }
    if (auto number = std::get_if<int32_t>(&literal.value)) {
      return duckdb::Value::INTEGER(*number);
    }
    if (auto number = std::get_if<double>(&literal.value)) {
      return duckdb::Value::DOUBLE(*number);
    }
    if (auto day = std::get_if<ir::date>(&literal.value)) {
      return duckdb::Value::DATE(duckdb::date_t(day->days));
    }
    return duckdb::Value(std::get<std::string>(literal.value));
  };
  auto filters = duckdb::make_uniq<duckdb::TableFilterSet>();
  for (const auto& term : scan.predicate) {
    duckdb::unique_ptr<duckdb::TableFilter> filter;
    if (term.literals.size() == 1) {
      // In the order of sirius_comparison.
      constexpr std::array comparisons{duckdb::ExpressionType::COMPARE_EQUAL,
                                       duckdb::ExpressionType::COMPARE_NOTEQUAL,
                                       duckdb::ExpressionType::COMPARE_LESSTHAN,
                                       duckdb::ExpressionType::COMPARE_LESSTHANOREQUALTO,
                                       duckdb::ExpressionType::COMPARE_GREATERTHAN,
                                       duckdb::ExpressionType::COMPARE_GREATERTHANOREQUALTO};
      filter = duckdb::ExpressionFilter::CreateComparisonFilter(comparisons[term.operation],
                                                                value(*term.literals[0]));
    } else {
      duckdb::vector<duckdb::Value> values;
      for (const auto& literal : term.literals) {
        values.push_back(value(*literal));
      }
      auto column = duckdb::make_uniq<duckdb::BoundReferenceExpression>(
        sirius::to_duckdb(logical_type(node.schema->fields[term.column].type)), 0);
      filter = duckdb::make_uniq<duckdb::ExpressionFilter>(
        duckdb::ExpressionFilter::CreateInExpression(std::move(column), std::move(values)));
    }
    filters->PushFilter(duckdb::ProjectionIndex(term.column), std::move(filter));
  }
  return filters;
}

/// The scan of @p node under the filters that @p applied, the runtime filter sources directly
/// over it, name.
operator_ptr scan_operator(const sirius_plan_node& node,
                           std::span<const ir::runtime_filter_source* const> applied,
                           build_state& build)
{
  auto info = std::make_unique<op::scan::parquet_ingestible_table_info>();
  if (auto scan = std::get_if<ir::parquet_split_scan>(&node.value)) {
    // One entry per file, holding all the ranges of it that this scan owns.
    std::map<std::string, std::size_t> file_of;
    for (const auto& split : scan->splits) {
      auto [file, first] = file_of.try_emplace(split.path, info->resolved_file_paths.size());
      if (first) {
        info->resolved_file_paths.push_back(split.path);
        info->resolved_file_ranges.emplace_back();
      }
      info->resolved_file_ranges[file->second].emplace_back(split.offset, split.length);
    }
  } else {
    // A file without ranges is read whole.
    auto const& source = std::get<ir::parquet_scan>(node.value).source();
    info->resolved_file_paths.push_back(std::get<ir::local_file>(source).path);
  }
  for (std::size_t i = 0; i < node.schema->fields.size(); ++i) {
    info->names.push_back(node.schema->fields[i].name);
    info->column_ids.emplace_back(i);
    // A scan without a projection reads the file's columns by position. With one it reads
    // these names, wherever the file has them.
    info->projection_ids.push_back(i);
  }
  info->returned_types         = logical_types(*node.schema);
  info->projected_output_count = node.schema->fields.size();
  // The size of a scan batch is the engine's setting, as for a planned scan.
  info->approximate_batch_size =
    build.sirius.get_config().get_operator_params().scan_task_batch_size;

  // The scan validates each split against a contract. A planned scan gets it from DuckDB's bind
  // of the table function; this one states it from the plan's schema, with no bound read view.
  op::scan::column_requirements columns;
  columns.column_ids = info->column_ids;
  // A scan with a predicate prunes its row groups and drops its rows by it, as a planned scan
  // does with the filters the optimizer pushed into it. The contract states them the same way.
  op::scan::predicate_contract predicates;
  if (auto scan = std::get_if<ir::parquet_split_scan>(&node.value);
      scan && !scan->predicate.empty()) {
    info->table_filters = table_filters(node, *scan);
    duckdb::MemoryStream buffer;
    duckdb::BinarySerializer::Serialize(*info->table_filters, buffer);
    predicates.static_filter_fingerprint.assign(reinterpret_cast<char const*>(buffer.GetData()),
                                                buffer.GetPosition());
    predicates.pushdown_mode = std::to_string(
      static_cast<uint8_t>(op::scan::dynamic_filter_apply_mode::MEMBERSHIP_MASKS_ONLY));
  }
  auto const contract =
    op::scan::allocate_scan_contract(*build.read_views,
                                     std::nullopt,
                                     build.generation,
                                     build.next_scan_node++,
                                     nullptr,
                                     std::move(columns),
                                     std::move(predicates),
                                     {op::scan::materializer_kind::parquet, "sirius.plan.v1"},
                                     sirius::to_duckdb_vec(info->returned_types));
  op::scan::certification_result supported;
  supported.verdict      = op::scan::eligibility_verdict::supported;
  supported.later_checks = op::scan::check_bit(op::scan::later_check::footer_per_file);
  build.read_views->record_verdict(contract, supported);
  info->contract_id                = contract;
  info->read_views                 = build.read_views;
  info->profiles                   = build.read_views->profiles;
  info->physical_contract          = build.read_views->entry(contract).contract;
  info->physical_contract.profiles = info->profiles;
  // A fragment publishes cuDF batches directly; it has no DuckDB host exporter.
  info->physical_contract.host_export_available = false;

  auto types = logical_types(*node.schema);
  if (applied.empty()) {
    return duckdb::make_uniq<op::scan::sirius_gpu_scan_operator>(
      std::move(types),
      0,
      op::scan::make_ingestible(std::move(info)),
      contract,
      &build.sirius,
      build.read_views);
  }
  // The planner's scan under a dynamic filter endpoint: the scan prunes and decodes with the
  // filters of its channel, and the endpoint applies them to the rows. The join that publishes
  // on the channel is built after the scan, so it has no producer yet.
  auto channel                 = std::make_shared<op::sirius_dynamic_filter_set>();
  info->sirius_dynamic_filters = channel;
  auto ingestible              = op::scan::make_ingestible(std::move(info));
  auto consumer                = op::scan::make_dynamic_filter_consumer(
    channel,
    op::scan::dynamic_filter_apply_mode::MEMBERSHIP_MASKS_ONLY,
    build.sirius.get_config().get_operator_params().dynamic_filter_keep_threshold,
    op::scan::scan_decode_bindings(*ingestible, types.size()),
    &build.sirius.get_dynamic_filter_stats());
  auto endpoint = duckdb::make_uniq<op::scan::sirius_physical_dynamic_filter>(types, 0, consumer);
  // A scan with a source that states SIRIUS_FILTER_WAIT_BUILD waits for the right input of the
  // join that builds that filter. One whose sources all state SIRIUS_FILTER_WAIT_NEVER is the
  // engine's scan, which starts at once.
  waiting_scan* waiting = nullptr;
  if (std::ranges::any_of(applied, [](const ir::runtime_filter_source* source) {
        return source->wait == SIRIUS_FILTER_WAIT_BUILD;
      })) {
    auto held = duckdb::make_uniq<waiting_scan>(
      types, 0, std::move(ingestible), contract, &build.sirius, build.read_views, consumer);
    waiting = held.get();
    endpoint->children.push_back(std::move(held));
  } else {
    endpoint->children.push_back(duckdb::make_uniq<op::scan::sirius_gpu_scan_operator>(
      types, 0, std::move(ingestible), contract, &build.sirius, build.read_views, consumer));
  }
  for (const auto* source : applied) {
    build.filters.emplace(
      source->filter_id,
      filter_target{
        source->wait == SIRIUS_FILTER_WAIT_BUILD ? waiting : nullptr, channel, source->column});
  }
  return endpoint;
}

/// What @p join publishes for @p sinks, the filters it builds: one admitted key per key
/// position a filter is built from, and one target per scan built so far that applies one of
/// them. Takes those scans out of the build's filters and adds to @p scans those that wait.
op::dynamic_filter_publish_plan publish_plan(const ir::hash_join& join,
                                             std::span<const ir::runtime_filter_sink* const> sinks,
                                             std::vector<waiting_scan*>& scans,
                                             build_state& build)
{
  using plan = op::dynamic_filter_publish_plan;
  if (sinks.empty()) { return {}; }
  std::vector<plan::admitted_key> keys;
  std::vector<plan::probe_target> targets;
  // By key position.
  std::map<std::size_t, std::size_t> key_of;
  for (const auto* sink : sinks) {
    auto const position = static_cast<std::size_t>(
      std::distance(join.right_keys.begin(), std::ranges::find(join.right_keys, sink->column)));
    // Every column type of a plan has a cuDF type.
    auto const type =
      *sirius::get_cudf_type(logical_type(join.right->schema->fields[sink->column].type));
    auto const [key, added] = key_of.try_emplace(position, keys.size());
    if (added) {
      // A direct column on both sides. The zero cardinality leaves the coverage gate off: the
      // host planned the filter, so the join builds it whatever its build input holds.
      keys.push_back({.planner_condition_index = position,
                      .build_key_ordinal       = static_cast<cudf::size_type>(sink->column),
                      .probe_key_ordinal  = static_cast<cudf::size_type>(join.left_keys[position]),
                      .storage_type       = type,
                      .probe_storage_type = type,
                      .key_shape          = {},
                      .build_key_domain   = {.cardinality = 0}});
    }
    auto const [first, last] = build.filters.equal_range(sink->filter_id);
    for (auto scan = first; scan != last; ++scan) {
      auto target = std::find_if(targets.begin(), targets.end(), [&](const auto& candidate) {
        return candidate.filter_set == scan->second.channel;
      });
      if (target == targets.end()) {
        targets.push_back({.filter_set               = scan->second.channel,
                           .route_class              = op::dynamic_filter_route_class::scan,
                           .accepts_zone_map_filters = true,
                           .key_bindings             = {}});
        target = std::prev(targets.end());
      }
      if (auto* waiting = scan->second.scan;
          waiting && std::find(scans.begin(), scans.end(), waiting) == scans.end()) {
        scans.push_back(waiting);
      }
      target->key_bindings.push_back({.admitted_key_index   = key->second,
                                      .channel_push_ordinal = scan->second.column,
                                      .probe_storage_type   = type});
    }
    build.filters.erase(first, last);
  }

  // A replica of each filter on every GPU, staged through that GPU's NUMA-local HOST space or
  // else the first one, as the planner places them.
  auto& memory           = build.sirius.get_memory_manager();
  auto const gpu_spaces  = memory.get_memory_spaces_for_tier(cucascade::memory::Tier::GPU);
  auto const host_spaces = memory.get_memory_spaces_for_tier(cucascade::memory::Tier::HOST);
  if (gpu_spaces.empty() || host_spaces.empty()) {
    throw sirius::invalid_input_exception(
      "prepare: runtime filters need a GPU and a HOST memory space");
  }
  auto const& topology = build.sirius.get_config().get_hw_topology();
  std::vector<op::dynamic_filter_replica_space> replicas;
  for (auto const* gpu_space : gpu_spaces) {
    auto const gpu_id = gpu_space->get_device_id();
    auto const gpu =
      std::find_if(topology.gpus.begin(), topology.gpus.end(), [gpu_id](auto const& info) {
        return static_cast<int>(info.id) == gpu_id;
      });
    auto const numa_node = gpu == topology.gpus.end() ? -1 : gpu->numa_node;
    auto const local_host =
      std::find_if(host_spaces.begin(), host_spaces.end(), [numa_node](auto const* host) {
        return numa_node >= 0 && host->get_device_id() == numa_node;
      });
    replicas.emplace_back(*memory.get_memory_space(cucascade::memory::Tier::GPU, gpu_id),
                          local_host == host_spaces.end() ? *host_spaces.front() : **local_host);
  }
  const auto& params = build.sirius.get_config().get_operator_params();
  return plan{std::move(keys),
              std::move(targets),
              std::move(replicas),
              {.emit_zone_map_filters     = params.enable_dynamic_zone_map_filter,
               .emit_key_ranges           = params.enable_dynamic_filter_row_group_pruning,
               .domain_coverage_threshold = params.dynamic_filter_domain_coverage_threshold,
               .inlist_max_l2_fraction    = params.dynamic_filter_inlist_max_l2_fraction,
               .enable_multi_partition    = params.enable_dynamic_filter_multi_partition,
               .max_bloom_bytes_per_gpu   = params.max_dynamic_filter_bloom_bytes_per_gpu()}};
}

/// Has @p join merge the filters it builds with those of the other processes, as
/// distribute_plan() has a join whose build input a hash exchange brought.
/// @throws sirius::invalid_input_exception without an exchange service, and where the Bloom
///         budget of a GPU does not hold the filters at their smallest size.
void merge_filters(op::sirius_physical_hash_join& join,
                   const ir::filter_merge& merge,
                   build_state& build)
{
  auto const& service = build.edges.service;
  if (!service) {
    throw sirius::invalid_input_exception(
      "prepare: a hash join merges its runtime filters, and the bindings have no exchange "
      "service");
  }
  auto const world    = static_cast<std::size_t>(service->world_size());
  auto const& filters = join.dynamic_filter_plan();
  auto const keys     = filters.admitted_keys().size();
  auto const bloom_keys =
    planner::merged_bloom_keys(merge.build_rows, filters.max_bloom_bytes_per_gpu(), world, keys);
  if (!bloom_keys) {
    throw sirius::invalid_input_exception(
      "prepare: a hash join merges its runtime filters, and the Bloom budget of a GPU, {} "
      "bytes, does not hold them at their smallest size",
      filters.max_bloom_bytes_per_gpu());
  }
  planner::install_filter_merge(
    join,
    std::make_shared<op::bloom_all_gather_merge>(
      service,
      exchange::make_stream_id(build.edges.query, merge.edge_id),
      keys,
      *build.sirius.get_memory_manager().get_memory_space(cucascade::memory::Tier::GPU, 0)),
    *bloom_keys);
}

/// The split scan, and its column, that column @p index of @p node is, through filters, runtime
/// filter sources and the columns that a project node passes on.
std::optional<std::pair<const sirius_plan_node*, std::size_t>> scan_column(
  const sirius_plan_node& node, std::size_t index)
{
  if (std::holds_alternative<ir::parquet_split_scan>(node.value)) {
    return std::pair{&node, index};
  }
  if (auto filter = std::get_if<ir::filter>(&node.value)) {
    return scan_column(*filter->input, index);
  }
  if (auto applied = std::get_if<ir::runtime_filter_source>(&node.value)) {
    return scan_column(*applied->input, index);
  }
  if (auto project = std::get_if<ir::project>(&node.value)) {
    auto reference = std::get_if<ir::column>(&project->columns[index]->value);
    return reference ? scan_column(*project->input, reference->index) : std::nullopt;
  }
  return std::nullopt;
}

/// Gives @p local the HAVING that its node states, as distribute_plan() gives one to the partial
/// aggregate under a HAVING: for the first Int64 or Int32 key it reads from a split scan in whose
/// files the row groups hold key ranges that meet at most at their ends. distribute_plan() also
/// all-gathers the key ranges of every worker's files; this process has its own splits only, so
/// that no group is in two files is the host's statement.
void install_having(op::sirius_physical_grouped_aggregate& local,
                    const ir::aggregate& aggregate,
                    build_state& build)
{
  if (!build.sirius.get_config().get_operator_params().enable_complete_group_having) { return; }
  auto const predicate = to_ast(*aggregate.having);
  for (std::size_t key = 0; key < aggregate.keys.size(); ++key) {
    auto const source = scan_column(*aggregate.input, aggregate.keys[key]);
    if (!source) { continue; }
    auto const& [scan, column] = *source;
    std::set<std::string> files;
    for (const auto& split : std::get<ir::parquet_split_scan>(scan->value).splits) {
      files.insert(split.path);
    }
    if (planner::install_complete_group_having(
          local,
          *predicate,
          key,
          {files.begin(), files.end()},
          scan->schema->fields[column].name,
          [&scans = build.sirius.get_scan_manager()](const std::string& path) {
            return scans.parquet_footer(path);
          })) {
      return;
    }
  }
}

/// The types of @p node's columns as the engine's aggregate gives them. It adds Int64 values
/// up in 128 bits, as DuckDB does, so their sum is a HUGEINT where the plan states an Int64. The
/// columns of a PARTIAL aggregate are states, which stay as the plan states them.
duckdb::vector<sirius::logical_type> aggregated_types(const sirius_plan_node& node,
                                                      const ir::aggregate& aggregate)
{
  auto types = logical_types(*node.schema);
  if (aggregate.phase == SIRIUS_AGGREGATE_PARTIAL) { return types; }
  auto output = aggregate.keys.size();
  for (const auto& measure : aggregate.measures) {
    if (measure.function == SIRIUS_AGGREGATE_SUM &&
        node.schema->fields[output].type == SIRIUS_TYPE_INT64) {
      types[output] = sirius::logical_type::make(sirius::type_id::HUGEINT);
    }
    ++output;
  }
  return types;
}

/// A PARTIAL aggregate is the local half alone, whose output is the states. A FINAL one is the
/// merge half over its PARTITION, as the planner puts above a local half in the same process. A
/// SINGLE one is both halves, as the planner wraps a GROUP BY. With keys and no measure they give
/// the distinct keys, as the planner lowers a DISTINCT. @p types are aggregated_types().
operator_ptr aggregate_halves(const sirius_plan_node& node,
                              const ir::aggregate& aggregate,
                              duckdb::vector<sirius::logical_type> types,
                              operator_ptr input,
                              build_state& build)
{
  const auto& in = *aggregate.input->schema;
  duckdb::vector<std::unique_ptr<ast::node>> groups;
  for (auto key : aggregate.keys) {
    groups.push_back(column(in, key));
  }
  // The states of a PARTIAL aggregate, whose layout says how many columns each takes. A measure
  // of another phase gives one column.
  auto const states = ir::states_of(node);
  duckdb::vector<std::unique_ptr<ast::node>> measures;
  auto output = aggregate.keys.size();
  for (std::size_t i = 0; i < aggregate.measures.size(); ++i) {
    auto const& measure = aggregate.measures[i];
    std::vector<std::unique_ptr<ast::node>> arguments;
    constexpr std::array functions{sirius::aggregate_id::count_star,
                                   sirius::aggregate_id::sum,
                                   sirius::aggregate_id::avg,
                                   sirius::aggregate_id::min,
                                   sirius::aggregate_id::max,
                                   sirius::aggregate_id::count};
    auto function = functions[measure.function - SIRIUS_AGGREGATE_COUNT_STAR];
    if (measure.function != SIRIUS_AGGREGATE_COUNT_STAR) {
      arguments.push_back(column(in, measure.column));
    }
    measures.push_back(std::make_unique<ast::node>(
      ast::aggregate{function, std::move(arguments), types[output], false, {}}));
    output += states ? ir::state_column_types({states->states[i]}).size() : 1;
  }
  const auto& params = build.sirius.get_config().get_operator_params();
  if (aggregate.keys.empty()) {
    // Without keys the two halves are UNGROUPED_AGGREGATE and MERGE_AGGREGATE, with no
    // PARTITION between them.
    constexpr auto nulls = duckdb::TupleDataValidityType::CAN_HAVE_NULL_VALUES;
    if (aggregate.phase != SIRIUS_AGGREGATE_FINAL) {
      auto local = duckdb::make_uniq<op::sirius_physical_ungrouped_aggregate>(
        std::move(types), std::move(measures), 0, nulls);
      local->children.push_back(std::move(input));
      if (aggregate.phase == SIRIUS_AGGREGATE_PARTIAL) {
        local->types = local->get_local_output_types();
        return local;
      }
      // The merge copies the final schema of the local half, so it is built before that half
      // takes the schema of its states.
      auto merge   = duckdb::make_uniq<op::sirius_physical_ungrouped_aggregate_merge>(local.get());
      local->types = local->get_local_output_types();
      merge->children.push_back(std::move(local));
      return merge;
    }
    auto merge = duckdb::make_uniq<op::sirius_physical_ungrouped_aggregate_merge>(
      std::move(types), std::move(measures), 0, nulls);
    // The states are not those of a local half of this merge: one batch can hold several rows.
    merge->set_merges_lone_batch(true);
    merge->children.push_back(std::move(input));
    return merge;
  }
  if (aggregate.phase != SIRIUS_AGGREGATE_FINAL) {
    auto local = duckdb::make_uniq<op::sirius_physical_grouped_aggregate>(
      std::move(types), std::move(measures), std::move(groups), 0);
    local->children.push_back(std::move(input));
    if (aggregate.phase == SIRIUS_AGGREGATE_PARTIAL) {
      if (aggregate.having) { install_having(*local, aggregate, build); }
      return local;
    }
    // The merge copies the final schema of the local half. A wide integer sum's states are
    // INT64 or DECIMAL128, batch by batch, until the merge reconciles them.
    auto merge = duckdb::make_uniq<op::sirius_physical_grouped_aggregate_merge>(
      local.get(), params.hash_partition_bytes);
    auto alternate_types = local->wide_integer_sum_partial_types();
    local->set_alternate_physical_types(alternate_types);
    auto partition = duckdb::make_uniq<op::sirius_physical_partition>(
      local->types,
      0,
      op::partition_spec{local->get_output_grouping_indices(), {}, true},
      op::MemoryBarrierType::FULL,
      &build.sirius,
      params.enable_runtime_size_estimation);
    partition->set_alternate_physical_types(std::move(alternate_types));
    partition->children.push_back(std::move(local));
    op::bind_partition_input(*merge, *partition);
    merge->children.push_back(std::move(partition));
    return merge;
  }
  auto partition = duckdb::make_uniq<op::sirius_physical_partition>(
    input->types,
    0,
    op::partition_spec{std::vector<int>(aggregate.keys.begin(), aggregate.keys.end()), {}, true},
    op::MemoryBarrierType::FULL,
    &build.sirius,
    params.enable_runtime_size_estimation);
  partition->children.push_back(std::move(input));
  auto merge = duckdb::make_uniq<op::sirius_physical_grouped_aggregate_merge>(
    std::move(types), std::move(measures), std::move(groups), 0);
  // The states are not those of a local half of this merge: one batch can hold a group more
  // than once, as the states of several senders do.
  merge->set_merges_lone_batch(true);
  op::bind_partition_input(*merge, *partition);
  merge->children.push_back(std::move(partition));
  return merge;
}

/// The operators of @p aggregate under a PROJECTION that casts each sum the engine widened to
/// the type the plan states, so the node above reads the columns of @p node's schema. Without
/// such a sum there is no PROJECTION.
operator_ptr aggregate_operator(const sirius_plan_node& node,
                                const ir::aggregate& aggregate,
                                operator_ptr input,
                                build_state& build)
{
  auto const types  = aggregated_types(node, aggregate);
  auto const stated = logical_types(*node.schema);
  auto aggregated   = aggregate_halves(node, aggregate, types, std::move(input), build);
  if (types == stated) { return aggregated; }
  duckdb::vector<std::unique_ptr<ast::node>> columns;
  for (std::size_t i = 0; i < types.size(); ++i) {
    auto value = std::make_unique<ast::node>(ast::reference{static_cast<uint32_t>(i), types[i]});
    if (types[i] != stated[i]) {
      value = std::make_unique<ast::node>(ast::cast{std::move(value), stated[i]});
    }
    columns.push_back(std::move(value));
  }
  auto projected = duckdb::make_uniq<op::sirius_physical_projection>(stated, std::move(columns), 0);
  projected->children.push_back(std::move(aggregated));
  return projected;
}

/// The keys of a sort or a top-N over @p schema, as references to its columns.
duckdb::vector<duckdb::BoundOrderByNode> order_keys(const sirius_schema& schema,
                                                    const std::vector<ir::sort_key>& keys)
{
  duckdb::vector<duckdb::BoundOrderByNode> orders;
  for (const auto& key : keys) {
    orders.emplace_back(
      key.descending ? duckdb::OrderType::DESCENDING : duckdb::OrderType::ASCENDING,
      key.nulls_first ? duckdb::OrderByNullType::NULLS_FIRST : duckdb::OrderByNullType::NULLS_LAST,
      duckdb::make_uniq<duckdb::BoundReferenceExpression>(
        sirius::to_duckdb(logical_type(schema.fields[key.column].type)), key.column));
  }
  return orders;
}

operator_ptr node_operator(const sirius_plan_node& node, build_state& build);

/// The source of edge @p id, over the sink that place_producers() put under it.
operator_ptr edge_source(std::uint32_t id, build_state& build)
{
  auto source =
    exchange::make_fragment_source(build.context, *exec::catalog_for(build.context), id, 0);
  if (auto placed = build.under.find(id); placed != build.under.end()) {
    auto const& from = build.senders.at(placed->second);
    exec::fragment_spec sender;
    sender.exchange_output = from.output;
    sender.edges           = build.edges;
    source->children.push_back(
      exchange::make_fragment_sink(sender, node_operator(*from.body, build)));
  }
  return source;
}

/// What reads @p source: its edge's source, or for a shared source a CTE_SCAN of it. The first
/// read of a shared edge lowers the edge's one source, which prepare()'s operator source makes
/// the definition of a CTE.
operator_ptr source_operator(const sirius_plan_node& node,
                             const ir::exchange_source& source,
                             build_state& build)
{
  auto const id = source.port.edge_id;
  if (!source.shared) { return edge_source(id, build); }
  auto const [shared, first] = build.shared.try_emplace(id);
  if (first) {
    shared->second.definition = edge_source(id, build);
    build.shared_done.push_back(id);
  }
  auto scan = duckdb::make_uniq<op::sirius_physical_column_data_scan>(
    logical_types(*node.schema), op::SiriusPhysicalOperatorType::CTE_SCAN, 0, id);
  shared->second.scans.push_back(*scan);
  return scan;
}

operator_ptr node_operator(const sirius_plan_node& node, build_state& build)
{
  if (std::holds_alternative<ir::parquet_split_scan>(node.value) ||
      std::holds_alternative<ir::parquet_scan>(node.value)) {
    return scan_operator(node, {}, build);
  }
  if (std::holds_alternative<ir::runtime_filter_source>(node.value)) {
    // The sources directly over a split scan are the filters that scan applies.
    std::vector<const ir::runtime_filter_source*> applied;
    const sirius_plan_node* below = &node;
    while (auto source = std::get_if<ir::runtime_filter_source>(&below->value)) {
      applied.push_back(source);
      below = source->input.get();
    }
    return scan_operator(*below, applied, build);
  }
  if (auto source = std::get_if<ir::exchange_source>(&node.value)) {
    return source_operator(node, *source, build);
  }
  if (auto filter = std::get_if<ir::filter>(&node.value)) {
    auto kept = duckdb::make_uniq<op::sirius_physical_filter>(
      logical_types(*node.schema), to_ast(*filter->predicate), 0);
    kept->children.push_back(node_operator(*filter->input, build));
    return kept;
  }
  if (auto project = std::get_if<ir::project>(&node.value)) {
    duckdb::vector<std::unique_ptr<ast::node>> columns;
    for (const auto& expression : project->columns) {
      columns.push_back(to_ast(*expression));
    }
    auto projected = duckdb::make_uniq<op::sirius_physical_projection>(
      logical_types(*node.schema), std::move(columns), 0);
    projected->children.push_back(node_operator(*project->input, build));
    return projected;
  }
  if (auto sort = std::get_if<ir::sort>(&node.value)) {
    duckdb::vector<std::size_t> every_column(node.schema->fields.size());
    std::iota(every_column.begin(), every_column.end(), std::size_t{0});
    auto order = duckdb::make_uniq<op::sirius_physical_order>(logical_types(*node.schema),
                                                              order_keys(*node.schema, sort->keys),
                                                              std::move(every_column),
                                                              0);
    order->children.push_back(node_operator(*sort->input, build));
    return planner::make_total_sort(std::move(order),
                                    build.sirius.get_config().get_operator_params());
  }
  if (auto top_n = std::get_if<ir::top_n>(&node.value)) {
    // TOP_N keeps the first rows of each batch and MERGE_TOP_N the first of them all, as the
    // planner wraps a top-N.
    auto first = duckdb::make_uniq<op::sirius_physical_top_n>(logical_types(*node.schema),
                                                              order_keys(*node.schema, top_n->keys),
                                                              top_n->limit,
                                                              0,
                                                              nullptr,
                                                              0);
    first->children.push_back(node_operator(*top_n->input, build));
    auto merge = duckdb::make_uniq<op::sirius_physical_top_n_merge>(first.get());
    merge->children.push_back(std::move(first));
    return merge;
  }
  if (auto join = std::get_if<ir::hash_join>(&node.value)) {
    // The join takes its output types from a logical operator and nothing else from it. A
    // left semi join's are the left input's columns and a right semi and a right anti join's
    // the right input's, which is the node's schema. A null-aware left anti join is the engine's
    // MARK join, whose are the left input's columns and then the mark: true for a left row with
    // a match, false for one without, and NULL for one without where its key or any right key
    // is NULL.
    const bool not_in = join->type == SIRIUS_JOIN_NULL_AWARE_LEFT_ANTI;
    auto joined_types = logical_types(*node.schema);
    if (not_in) { joined_types.push_back(sirius::logical_type::make(sirius::type_id::BOOLEAN)); }
    // A join that counts is made as the RIGHT join it is, with the left input's columns and
    // then the right's, and takes the node's schema when it is switched to counting.
    if (join->count) {
      joined_types = logical_types(*join->left->schema);
      for (auto const& type : logical_types(*join->right->schema)) {
        joined_types.push_back(type);
      }
    }
    duckdb::LogicalDummyScan output(duckdb::TableIndex(0));
    output.types = sirius::to_duckdb_vec(joined_types);
    duckdb::vector<sirius::join_condition> conditions;
    for (std::size_t i = 0; i < join->left_keys.size(); ++i) {
      sirius::join_condition condition;
      condition.left  = column(*join->left->schema, join->left_keys[i]);
      condition.right = column(*join->right->schema, join->right_keys[i]);
      conditions.push_back(std::move(condition));
    }
    const auto& params = build.sirius.get_config().get_operator_params();
    // The sinks directly on the right input are the filters the join builds. Every row passes
    // them, so the join's build input is what is under them.
    std::vector<const ir::runtime_filter_sink*> sinks;
    const sirius_plan_node* right = join->right.get();
    while (auto sink = std::get_if<ir::runtime_filter_sink>(&right->value)) {
      sinks.push_back(sink);
      right = sink->input.get();
    }
    // The right input, which builds, is lowered before the left: place_producers() gives the
    // producers that no plan of this process reads to the sources in this order. The scans
    // that apply a filter of this join are under its left input, so they are built by now.
    auto built = node_operator(*right, build);
    auto probe = node_operator(*join->left, build);
    std::vector<waiting_scan*> scans;
    auto filter_plan = publish_plan(*join, sinks, scans, build);
    // children[0] probes and children[1] builds: the inputs stay as the plan states them.
    auto joined = planner::make_hash_join(
      output,
      std::move(probe),
      std::move(built),
      std::move(conditions),
      engine_join_type(join->type),
      params,
      {.dynamic_filter_plan       = std::move(filter_plan),
       .dynamic_filter_stats_sink = &build.sirius.get_dynamic_filter_stats()});
    auto* publisher = joined.get();
    // A right semi and a right anti join keep their build rows and stream their probe rows
    // through them, whatever the sizes of the two: the planner's wrapping reads this, so it is
    // set first. A RIGHT join streams its probe rows through a build that fits, as the wrapping
    // sets it (operator_params.stream_right_joins), and else has the probe rows of a partition
    // whole.
    if (join->type == SIRIUS_JOIN_RIGHT_SEMI || join->type == SIRIUS_JOIN_RIGHT_ANTI) {
      joined->set_kept_build_streaming(true);
    }
    // As the planner folds a count by the build key into a RIGHT join: the join counts the
    // pairs of each build key, reads no column of a probe row, and counts 0 without a match.
    if (join->count) {
      joined->enable_build_counts({.build_key   = static_cast<cudf::size_type>(join->right_keys[0]),
                                   .probe_value = std::nullopt,
                                   .unmatched_fill = 0},
                                  logical_types(*node.schema));
    }
    auto partitioned = planner::make_partitioned_join(std::move(joined), params, &build.sirius);
    if (auto merge = build.merges.find(&node); merge != build.merges.end()) {
      merge_filters(*publisher, merge->second, build);
    }
    for (auto* scan : scans) {
      scan->wait_for(*publisher);
    }
    if (!not_in) { return partitioned; }
    // NOT IN keeps the left rows whose mark is false, as DuckDB states it: a filter drops a
    // row whose predicate is NULL, and the projection drops the mark.
    const auto mark = static_cast<uint32_t>(node.schema->fields.size());
    auto unmatched  = duckdb::make_uniq<op::sirius_physical_filter>(
      joined_types,
      std::make_unique<ast::node>(
        ast::unary_op{ast::unary_op::kind::op_not,
                      std::make_unique<ast::node>(ast::reference{mark, joined_types.back()})}),
      0);
    unmatched->children.push_back(std::move(partitioned));
    duckdb::vector<std::unique_ptr<ast::node>> columns;
    for (std::size_t i = 0; i < mark; ++i) {
      columns.push_back(column(*node.schema, i));
    }
    auto projected = duckdb::make_uniq<op::sirius_physical_projection>(
      logical_types(*node.schema), std::move(columns), 0);
    projected->children.push_back(std::move(unmatched));
    return projected;
  }
  if (auto join = std::get_if<ir::nested_loop_join>(&node.value)) {
    // The planner's cross product: a nested-loop join without conditions, which takes its
    // output types from a logical operator and nothing else from it.
    duckdb::LogicalDummyScan output(duckdb::TableIndex(0));
    output.types       = sirius::to_duckdb_vec(logical_types(*node.schema));
    const auto& params = build.sirius.get_config().get_operator_params();
    // The right input is lowered before the left, as a hash join's is.
    auto built = node_operator(*join->right, build);
    auto probe = node_operator(*join->left, build);
    // children[0] probes and children[1] builds: the inputs stay as the plan states them.
    auto pairs = duckdb::make_uniq<op::sirius_physical_nested_loop_join>(
      output,
      std::move(probe),
      std::move(built),
      duckdb::vector<sirius::join_condition>{},
      duckdb::JoinType::INNER,
      0);
    // The output of each task aims for cross_join_task_bytes.
    pairs->set_cross_join_task_bytes(params.cross_join_task_bytes);
    return planner::make_partitioned_join(std::move(pairs), params, &build.sirius);
  }
  // prepare() refused every other node.
  const auto& aggregate = std::get<ir::aggregate>(node.value);
  return aggregate_operator(node, aggregate, node_operator(*aggregate.input, build), build);
}

/// The edges that @p node and what is under it read.
void reads_of(const sirius_plan_node& node, std::set<std::uint32_t>& edges)
{
  if (auto source = std::get_if<ir::exchange_source>(&node.value)) {
    edges.insert(source->port.edge_id);
  }
  if (auto* right = sirius_plan_node_right_input(&node)) { reads_of(*right, edges); }
  if (auto* input = sirius_plan_node_input(&node)) { reads_of(*input, edges); }
}

}  // namespace

std::vector<const sirius_plan*> in_dependency_order(std::span<const sirius_plan* const> plans)
{
  struct ends {
    std::optional<std::uint32_t> sends;
    std::set<std::uint32_t> reads;
  };
  std::vector<ends> of(plans.size());
  for (std::size_t i = 0; i < plans.size(); ++i) {
    if (auto sink = std::get_if<ir::exchange_sink>(&plans[i]->root->value)) {
      of[i].sends = sink->port.edge_id;
    }
    reads_of(*plans[i]->root, of[i].reads);
  }
  // A plan that reads the edge it sends on is before itself, so it is never placed.
  auto const before = [&](std::size_t first, std::size_t second) {
    return of[first].sends && of[second].reads.contains(*of[first].sends);
  };
  // The first plan, in the order given, that has every plan before it placed: plans that
  // nothing orders stay as they were given.
  std::vector<const sirius_plan*> ordered;
  std::vector<bool> placed(plans.size(), false);
  while (ordered.size() < plans.size()) {
    std::size_t next = 0;
    for (; next < plans.size(); ++next) {
      if (placed[next]) { continue; }
      bool ready = true;
      for (std::size_t other = 0; other < plans.size() && ready; ++other) {
        ready = placed[other] || !before(other, next);
      }
      if (ready) { break; }
    }
    if (next == plans.size()) {
      throw sirius::invalid_input_exception(
        "in_dependency_order: the plans feed one another in a circle");
    }
    placed[next] = true;
    ordered.push_back(plans[next]);
  }
  return ordered;
}

std::variant<prepared, unsupported> prepare(std::span<const sirius_plan* const> plans,
                                            const execution_bindings& bindings)
{
  if (plans.empty()) { throw sirius::invalid_input_exception("prepare: no plan"); }
  if (bindings.group && bindings.group->options.expected_members != 1 &&
      bindings.group->options.timeout.count() <= 0) {
    auto const members = bindings.group->options.expected_members;
    throw sirius::invalid_input_exception("prepare: query group {} {} and states no timeout",
                                          bindings.group->id,
                                          members == 0
                                            ? "states no number of members"
                                            : "expects " + std::to_string(members) + " members");
  }
  prepared result;
  result.spec.group = bindings.group;
  filter_ends filters;
  auto senders = std::make_shared<producers>();
  // The edges the plans send on, in the order of the plans.
  std::vector<std::uint32_t> sent;
  std::shared_ptr<const sirius_plan_node> root;
  std::map<std::uint32_t, edge_reads> reads;
  for (const auto* plan : in_dependency_order(plans)) {
    const sirius_plan_node* body = plan->root.get();
    std::optional<exec::exchange_output> output;
    if (auto sink = std::get_if<ir::exchange_sink>(&body->value)) {
      if (auto refused = check_edge(*body, sink->port)) { return *refused; }
      auto const& ranks = ranks_of(sink->port, bindings);
      if (std::set<exchange::worker_t>(ranks.begin(), ranks.end()).size() != ranks.size()) {
        return *refuse(*body,
                       "edge " + std::to_string(sink->port.edge_id) +
                         " sends two partitions to one rank, and the engine sends one partition "
                         "of an edge to a rank");
      }
      output = exec::exchange_output{sink->port.edge_id, routing(sink->port, ranks)};
      body   = sink->input.get();
    } else if (auto named = std::get_if<ir::output>(&body->value)) {
      body = named->input.get();
    }
    if (auto refused = check_node(*body, result.spec.inputs, filters, reads)) { return *refused; }
    auto owned = std::shared_ptr<const sirius_plan_node>(ir::acquire(body));
    if (!output) {
      if (root) { throw sirius::invalid_input_exception("prepare: two plans have a result"); }
      root = std::move(owned);
    } else if (!senders->emplace(output->exchange_id, producer{std::move(owned), *output}).second) {
      throw sirius::invalid_input_exception("prepare: two plans send on edge {}",
                                            output->exchange_id);
    } else {
      sent.push_back(output->exchange_id);
    }
  }
  if (auto refused = check_filter_ends(filters)) { return *refused; }
  check_shared(reads);
  std::set<std::uint32_t> ports(sent.begin(), sent.end());
  for (const auto& [edge, input] : result.spec.inputs) {
    ports.insert(static_cast<std::uint32_t>(edge));
  }
  auto merges = std::make_shared<std::map<const sirius_plan_node*, ir::filter_merge>>(
    merges_of(filters, bindings, std::move(ports)));
  // An exchange source counts the ranks that have ended its edge.
  if (bindings.service) {
    for (const auto& [edge, input] : result.spec.inputs) {
      if (input.exchange->sender_count > bindings.service->world_size()) {
        return unsupported{
          "ExchangeSource",
          "edge " + std::to_string(edge) + " has " + std::to_string(input.exchange->sender_count) +
            " senders, and the engine takes one sender of an edge from each of "
            "the " +
            std::to_string(bindings.service->world_size()) + " ranks of the exchange"};
      }
    }
  }
  // The root is the plan with the result; else the last plan that no plan of this process
  // reads, whose sink is the fragment's exchange output. Any other plan that no plan of this
  // process reads goes under an exchange source (place_producers()).
  std::vector<std::uint32_t> unread;
  for (auto id : sent) {
    if (!result.spec.inputs.contains(id)) { unread.push_back(id); }
  }
  if (!root && !unread.empty()) {
    auto last                   = senders->extract(unread.back());
    root                        = last.mapped().body;
    result.spec.exchange_output = last.mapped().output;
    unread.pop_back();
  }
  // The plans feed one another in no circle, so one of them is read by none of them.
  auto under = std::make_shared<placement>();
  place_producers(*root, *senders, unread, *under);
  if (!unread.empty()) {
    return unsupported{
      "ExchangeSink",
      "edge " + std::to_string(unread.back()) +
        " is read by no plan of this process, and no plan after its sender has an exchange "
        "source that only other processes send to, which the sink could run under"};
  }
  // Such a producer keeps the source it is under open until its own sink ends. The right input
  // of a join would end that late, while the other processes wait for this one's part of the
  // merge; and it would hold back every reader of a shared edge.
  for (const auto& [join, merge] : *merges) {
    if (takes_unread(*std::get<ir::hash_join>(join->value).right, *senders, *under)) {
      throw sirius::invalid_input_exception(
        "prepare: a hash join that merges its runtime filters has, under its right input, a "
        "plan that no plan of this process reads");
    }
  }
  for (const auto& [edge, of] : reads) {
    if (of.shared != 0 && takes_unread(*of.first, *senders, *under)) {
      throw sirius::invalid_input_exception(
        "prepare: under edge {}, which more than one exchange source reads, is a plan that no "
        "plan of this process reads",
        edge);
    }
  }
  if (auto refused = check_filter_positions(filters, *senders, *under)) { return *refused; }
  if (result.spec.exchange_output || !result.spec.inputs.empty()) {
    if (bindings.execution_id.empty()) {
      throw sirius::invalid_input_exception(
        "prepare: plans with ports need the id of their execution");
    }
    if (bindings.exchange_number >= exchange::distributed_query_limit) {
      throw sirius::invalid_input_exception("prepare: exchange query number is out of range");
    }
    auto query        = bindings.exchange_number != 0 ? bindings.exchange_number
                                                      : exchange_query(bindings.execution_id);
    result.spec.edges = exec::exchange_edges{bindings.service, query};
  }
  auto edges = result.spec.edges.value_or(exec::exchange_edges{});
  // The spec outlives the caller's plan handles.
  result.spec.operators = [root, senders, under, merges, edges](duckdb::ClientContext& context) {
    auto sirius = context.registered_state->Get<duckdb::SiriusContext>("sirius_state");
    if (!sirius) {
      throw sirius::invalid_input_exception("prepare: Sirius is not registered on this connection");
    }
    build_state build{context, *sirius, *senders, *under, *merges, edges};
    auto tree = node_operator(*root, build);
    // The readers of a shared edge can be in any plan of the process, and the top is above
    // them all. A definition that reads another shared edge was completed after it, so its
    // CTE goes inside that one's, where its scan of that one is registered.
    for (auto id = build.shared_done.rbegin(); id != build.shared_done.rend(); ++id) {
      auto& shared   = build.shared.at(*id);
      auto types     = tree->types;
      auto cte       = duckdb::make_uniq<op::sirius_physical_cte>("edge " + std::to_string(*id),
                                                                  *id,
                                                                  std::move(types),
                                                                  std::move(shared.definition),
                                                                  std::move(tree),
                                                                  0);
      cte->cte_scans = std::move(shared.scans);
      tree           = std::move(cte);
    }
    return tree;
  };
  return result;
}

}  // namespace sirius::plan
