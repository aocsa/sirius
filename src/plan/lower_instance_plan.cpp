// Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0
#include "plan/lower_instance_plan.hpp"

#include "c_api/plan_internal.hpp"
#include "exchange/fragment_edges.hpp"
#include "exec/stream_bind_catalog.hpp"
#include "expression/ast/node.hpp"
#include "helper/type_conversions.hpp"
#include "op/partition/consumer_partition_policy.hpp"
#include "op/scan/parquet_gpu_ingestible.hpp"
#include "op/scan/sirius_gpu_scan_operator.hpp"
#include "op/sirius_physical_filter.hpp"
#include "op/sirius_physical_grouped_aggregate.hpp"
#include "op/sirius_physical_grouped_aggregate_merge.hpp"
#include "op/sirius_physical_hash_join.hpp"
#include "op/sirius_physical_order.hpp"
#include "op/sirius_physical_partition.hpp"
#include "op/sirius_physical_projection.hpp"
#include "op/sirius_physical_top_n.hpp"
#include "op/sirius_physical_top_n_merge.hpp"
#include "op/sirius_physical_ungrouped_aggregate.hpp"
#include "op/sirius_physical_ungrouped_aggregate_merge.hpp"
#include "planner/sirius_physical_plan_generator.hpp"
#include "sirius/exception.hpp"
#include "sirius_context.hpp"
#include "transparent/read_view_registry.hpp"

#include <duckdb/main/client_context.hpp>
#include <duckdb/planner/bound_result_modifier.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/operator/logical_dummy_scan.hpp>

#include <algorithm>
#include <array>
#include <numeric>
#include <optional>
#include <set>
#include <span>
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
    case SIRIUS_TYPE_DATE: return sirius::logical_type::make(sirius::type_id::DATE);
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
  if (auto extracted = std::get_if<ir::year>(&expression.value)) {
    std::vector<std::unique_ptr<ast::node>> arguments;
    arguments.push_back(to_ast(*extracted->input));
    return std::make_unique<ast::node>(
      ast::function_call{sirius::function_id::year, std::move(arguments), std::move(type)});
  }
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
  } else {
    literal = std::get<std::string>(expression.value);
  }
  return std::make_unique<ast::node>(ast::constant{std::move(literal), std::move(type)});
}

const char* node_name(const sirius_plan_node& node)
{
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
                             "TopN"};
  return names[node.value.index()];
}

// ---- What the fragment's spec needs before it is built: the inputs, and a refusal of what the
// ---- operators below cannot run.

void declare_source(const sirius_plan_node& node,
                    const ir::exchange_source& source,
                    const instance_bindings& bindings,
                    std::map<exec::stream_id_t, exec::stream_input_spec>& inputs)
{
  // The exchange source counts the ranks that ended its stream, so two senders on one rank
  // would count as one and the stage would wait for ever.
  if (auto ranks = bindings.worker_ranks.find(source.senders->name);
      ranks != bindings.worker_ranks.end() &&
      std::set<exchange::worker_t>(ranks->second.begin(), ranks->second.end()).size() !=
        source.senders->size) {
    throw sirius::invalid_input_exception(
      "lower_instance_plan: exchange " + std::to_string(source.exchange_id) + " has " +
      std::to_string(source.senders->size) + " senders in '" + source.senders->name +
      "', which the bindings do not give a rank of its own each");
  }
  exec::stream_input_spec input;
  for (const auto& field : node.schema->fields) {
    input.names.push_back(field.name);
  }
  input.types    = logical_types(*node.schema);
  input.exchange = exec::exchange_input{source.exchange_id, source.senders->size};
  inputs.emplace(source.exchange_id, std::move(input));
}

void check_aggregate(const ir::aggregate& aggregate)
{
  if (aggregate.phase != SIRIUS_AGGREGATE_FINAL) { return; }
  // MERGE_GROUP_BY reads its input by position: the keys, then one state per measure.
  for (std::size_t i = 0; i < aggregate.keys.size(); ++i) {
    if (aggregate.keys[i] != i) {
      throw sirius::not_implemented_exception(
        "lower_instance_plan: a final Aggregate whose keys are not its first input columns");
    }
  }
  auto state = aggregate.keys.size();
  for (const auto& measure : aggregate.measures) {
    if (measure.column != state) {
      throw sirius::not_implemented_exception(
        "lower_instance_plan: a final Aggregate whose states do not follow its keys in order");
    }
    // An average's state is two columns: its sum, then its count.
    state += measure.function == SIRIUS_AGGREGATE_AVG ? 2 : 1;
  }
}

void check_node(const sirius_plan_node& node,
                const instance_bindings& bindings,
                std::map<exec::stream_id_t, exec::stream_input_spec>& inputs)
{
  if (std::holds_alternative<ir::parquet_split_scan>(node.value)) { return; }
  if (auto source = std::get_if<ir::exchange_source>(&node.value)) {
    return declare_source(node, *source, bindings, inputs);
  }
  if (auto aggregate = std::get_if<ir::aggregate>(&node.value)) {
    check_aggregate(*aggregate);
    return check_node(*aggregate->input, bindings, inputs);
  }
  if (auto filter = std::get_if<ir::filter>(&node.value)) {
    return check_node(*filter->input, bindings, inputs);
  }
  if (auto project = std::get_if<ir::project>(&node.value)) {
    return check_node(*project->input, bindings, inputs);
  }
  if (auto sort = std::get_if<ir::sort>(&node.value)) {
    return check_node(*sort->input, bindings, inputs);
  }
  if (auto top_n = std::get_if<ir::top_n>(&node.value)) {
    return check_node(*top_n->input, bindings, inputs);
  }
  if (auto join = std::get_if<ir::hash_join>(&node.value)) {
    check_node(*join->probe, bindings, inputs);
    return check_node(*join->build, bindings, inputs);
  }
  throw sirius::not_implemented_exception(std::string("lower_instance_plan: ") + node_name(node) +
                                          " is not supported in a stage body");
}

// ---- The operators, built when the fragment is.

/// A stage of this worker whose exchange sink another of its stages reads.
struct producer {
  std::shared_ptr<const sirius_plan_node> body;
  exec::exchange_output output;
};

struct build_state {
  duckdb::ClientContext& context;
  duckdb::SiriusContext& sirius;
  /// By exchange id. The sink of each goes under the source that reads it.
  const std::map<uint32_t, producer>& producers;
  exec::exchange_edges edges;
  /// The exchanges of producers that no stage of this worker reads and that are not the root,
  /// in the order of their stages. Each still needs a source to go under.
  std::vector<uint32_t> unread;
  /// The contracts of the body's scans.
  std::shared_ptr<transparent::read_view_registry> read_views =
    std::make_shared<transparent::read_view_registry>();
  uint64_t generation     = planner::reserve_standalone_plan_generation();
  uint64_t next_scan_node = 1;
};

operator_ptr scan_operator(const sirius_plan_node& node,
                           const ir::parquet_split_scan& scan,
                           build_state& build)
{
  auto info = std::make_unique<op::scan::parquet_ingestible_table_info>();
  // One entry per file, holding all the ranges of it that this scan owns.
  std::map<std::string, std::size_t> file_of;
  for (const auto& split : scan.splits) {
    auto [file, first] = file_of.try_emplace(split.path, info->resolved_file_paths.size());
    if (first) {
      info->resolved_file_paths.push_back(split.path);
      info->resolved_file_ranges.emplace_back();
    }
    info->resolved_file_ranges[file->second].emplace_back(split.offset, split.length);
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

  // The scan validates each split against a contract. A planned scan gets it from DuckDB's bind
  // of the table function; this one states it from the plan's schema, with no bound read view.
  op::scan::column_requirements columns;
  columns.column_ids = info->column_ids;
  auto const contract =
    op::scan::allocate_scan_contract(*build.read_views,
                                     std::nullopt,
                                     build.generation,
                                     build.next_scan_node++,
                                     nullptr,
                                     std::move(columns),
                                     {},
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
  return duckdb::make_uniq<op::scan::sirius_gpu_scan_operator>(
    logical_types(*node.schema),
    0,
    op::scan::make_ingestible(std::move(info)),
    contract,
    &build.sirius,
    build.read_views);
}

/// A partial aggregate is the local half alone, whose output is the states. A final one is the
/// merge half over its PARTITION, as the planner puts above a local half on the same worker. A
/// single one is both halves, as the planner wraps a GROUP BY. With keys and no measure they give
/// the distinct keys, as the planner lowers a DISTINCT.
operator_ptr aggregate_operator(const sirius_plan_node& node,
                                const ir::aggregate& aggregate,
                                operator_ptr input,
                                build_state& build)
{
  const auto& in = *aggregate.input->schema;
  duckdb::vector<std::unique_ptr<ast::node>> groups;
  for (auto key : aggregate.keys) {
    groups.push_back(column(in, key));
  }
  duckdb::vector<std::unique_ptr<ast::node>> measures;
  // The output column of a measure: a partial average takes two, its sum and its count.
  auto output = aggregate.keys.size();
  for (const auto& measure : aggregate.measures) {
    std::vector<std::unique_ptr<ast::node>> arguments;
    auto function = sirius::aggregate_id::count_star;
    if (measure.function != SIRIUS_AGGREGATE_COUNT_STAR) {
      function = measure.function == SIRIUS_AGGREGATE_SUM ? sirius::aggregate_id::sum
                                                          : sirius::aggregate_id::avg;
      arguments.push_back(column(in, measure.column));
    }
    measures.push_back(std::make_unique<ast::node>(ast::aggregate{
      function, std::move(arguments), logical_type(node.schema->fields[output].type), false, {}}));
    output +=
      measure.function == SIRIUS_AGGREGATE_AVG && aggregate.phase == SIRIUS_AGGREGATE_PARTIAL ? 2
                                                                                              : 1;
  }
  auto types         = logical_types(*node.schema);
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
    merge->children.push_back(std::move(input));
    return merge;
  }
  if (aggregate.phase != SIRIUS_AGGREGATE_FINAL) {
    auto local = duckdb::make_uniq<op::sirius_physical_grouped_aggregate>(
      std::move(types), std::move(measures), std::move(groups), 0);
    local->children.push_back(std::move(input));
    if (aggregate.phase == SIRIUS_AGGREGATE_PARTIAL) { return local; }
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
  op::bind_partition_input(*merge, *partition);
  merge->children.push_back(std::move(partition));
  return merge;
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

/// The source of exchange @p id. Where a stage of this worker sends on that exchange, its sink
/// is the source's child, as distribute_plan() puts a worker's own sink: one plan then runs both
/// stages, and the source still reads what the other workers send.
///
/// A source that only other workers send to has no such child. It then takes the last stage
/// that no stage of this worker reads: that stage's sink sends to other workers only, so the
/// source gets no row from it and only keeps its pipeline open until the sink has finished.
/// The stages are in dependency order, so what goes under a source is before the source's own
/// stage, as a sink is before its reader.
operator_ptr source_operator(uint32_t id, build_state& build)
{
  auto source =
    exchange::make_fragment_source(build.context, *exec::catalog_for(build.context), id, 0);
  auto found = build.producers.find(id);
  if (found == build.producers.end() && !build.unread.empty()) {
    found = build.producers.find(build.unread.back());
    build.unread.pop_back();
  }
  if (found != build.producers.end()) {
    exec::fragment_spec sender;
    sender.exchange_output = found->second.output;
    sender.edges           = build.edges;
    source->children.push_back(
      exchange::make_fragment_sink(sender, node_operator(*found->second.body, build)));
  }
  return source;
}

operator_ptr node_operator(const sirius_plan_node& node, build_state& build)
{
  if (auto scan = std::get_if<ir::parquet_split_scan>(&node.value)) {
    return scan_operator(node, *scan, build);
  }
  if (auto source = std::get_if<ir::exchange_source>(&node.value)) {
    return source_operator(source->exchange_id, build);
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
    // semi join's are the probe's columns, which is the node's schema.
    duckdb::LogicalDummyScan output(duckdb::TableIndex(0));
    output.types = sirius::to_duckdb_vec(logical_types(*node.schema));
    duckdb::vector<sirius::join_condition> conditions;
    for (std::size_t i = 0; i < join->probe_keys.size(); ++i) {
      sirius::join_condition condition;
      condition.left  = column(*join->probe->schema, join->probe_keys[i]);
      condition.right = column(*join->build->schema, join->build_keys[i]);
      conditions.push_back(std::move(condition));
    }
    const auto& params = build.sirius.get_config().get_operator_params();
    // children[0] probes and children[1] builds: the sides stay as the plan states them.
    auto joined = duckdb::make_uniq<op::sirius_physical_hash_join>(
      output,
      node_operator(*join->probe, build),
      node_operator(*join->build, build),
      std::move(conditions),
      join->type == SIRIUS_JOIN_INNER ? duckdb::JoinType::INNER : duckdb::JoinType::SEMI,
      duckdb::vector<std::size_t>{},
      duckdb::vector<std::size_t>{},
      duckdb::vector<sirius::logical_type>{},
      0,
      params.max_build_hash_table_bytes,
      op::dynamic_filter_publish_plan{},
      params.hash_partition_bytes,
      params.max_broadcast_join_size);
    return planner::make_partitioned_join(std::move(joined), params, &build.sirius);
  }
  const auto& aggregate = std::get<ir::aggregate>(node.value);
  return aggregate_operator(node, aggregate, node_operator(*aggregate.input, build), build);
}

op::exchange_spec routing(const ir::exchange_sink& sink, const instance_bindings& bindings)
{
  auto ranks = bindings.worker_ranks.find(sink.targets->name);
  if (ranks == bindings.worker_ranks.end() || ranks->second.size() != sink.targets->size) {
    throw sirius::invalid_input_exception(
      "lower_instance_plan: exchange " + std::to_string(sink.exchange_id) + " sends to the " +
      std::to_string(sink.targets->size) + " workers of '" + sink.targets->name +
      "', which the bindings do not give a rank each");
  }
  op::exchange_spec spec;
  if (sink.mode == SIRIUS_EXCHANGE_GATHER) {
    spec.routing = op::exchange_spec::mode::gather;
    spec.target  = ranks->second.front();
  } else if (sink.mode == SIRIUS_EXCHANGE_BROADCAST) {
    spec.routing = op::exchange_spec::mode::broadcast;
    spec.targets = ranks->second;
  } else {
    spec.key_columns.assign(sink.keys.begin(), sink.keys.end());
    spec.targets = ranks->second;
  }
  return spec;
}

/// The body under @p plan's terminal, and its exchange output if the terminal is a sink.
std::pair<const sirius_plan_node*, std::optional<exec::exchange_output>> stage_of(
  const sirius_plan& plan, const instance_bindings& bindings)
{
  if (!plan.instance) {
    throw sirius::invalid_input_exception("lower_instance_plan: the plan is not an instance plan");
  }
  if (auto sink = std::get_if<ir::exchange_sink>(&plan.root->value)) {
    return {sink->input.get(), exec::exchange_output{sink->exchange_id, routing(*sink, bindings)}};
  }
  return {std::get<ir::output>(plan.root->value).input.get(), std::nullopt};
}

/// The exchange ids that @p node and what is under it read.
void sources_of(const sirius_plan_node& node, std::set<uint32_t>& ids)
{
  if (auto source = std::get_if<ir::exchange_source>(&node.value)) {
    ids.insert(source->exchange_id);
  }
  if (auto join = std::get_if<ir::hash_join>(&node.value)) { sources_of(*join->build, ids); }
  if (auto* input = sirius_plan_node_input(&node)) { sources_of(*input, ids); }
}

lowered_instance lower(std::span<const sirius_plan* const> plans,
                       const instance_bindings& bindings,
                       bool ends_query)
{
  lowered_instance lowered;
  auto producers = std::make_shared<std::map<uint32_t, producer>>();
  // The exchanges the stages send on, in the order of the stages.
  std::vector<uint32_t> sent;
  std::set<uint32_t> read;
  std::shared_ptr<const sirius_plan_node> root;
  for (const auto* plan : plans) {
    auto [body, output] = stage_of(*plan, bindings);
    sources_of(*body, read);
    std::map<exec::stream_id_t, exec::stream_input_spec> inputs;
    check_node(*body, bindings, inputs);
    // merge() leaves behind what the spec already has.
    lowered.spec.inputs.merge(inputs);
    if (!inputs.empty()) {
      throw sirius::invalid_input_exception(
        "lower_worker_plans: two stages of the worker read exchange " +
        std::to_string(inputs.begin()->first));
    }
    auto owned = std::shared_ptr<const sirius_plan_node>(ir::acquire(body));
    if (!output) {
      if (root) {
        throw sirius::invalid_input_exception(
          "lower_worker_plans: two stages of the worker have an output");
      }
      root = std::move(owned);
    } else if (!producers->emplace(output->exchange_id, producer{std::move(owned), *output})
                  .second) {
      throw sirius::invalid_input_exception(
        "lower_worker_plans: two stages of the worker send on "
        "exchange " +
        std::to_string(output->exchange_id));
    } else {
      sent.push_back(output->exchange_id);
    }
  }
  // The root is the stage with the output, which is the query's result; else the last stage
  // that no stage of the worker reads, whose sink is the fragment's exchange output. Any other
  // stage that no stage of the worker reads goes under an exchange source (source_operator()).
  std::vector<uint32_t> unread;
  for (auto id : sent) {
    if (!read.contains(id)) { unread.push_back(id); }
  }
  if (!root && !unread.empty()) {
    auto last                    = producers->extract(unread.back());
    root                         = last.mapped().body;
    lowered.spec.exchange_output = last.mapped().output;
    unread.pop_back();
  }
  if (!root) {
    throw sirius::invalid_input_exception(
      "lower_worker_plans: the stages feed one another in a "
      "circle");
  }
  if (lowered.spec.exchange_output || !lowered.spec.inputs.empty()) {
    lowered.spec.edges = exec::exchange_edges{bindings.service, bindings.query, ends_query};
  }
  auto edges = lowered.spec.edges.value_or(exec::exchange_edges{});
  // The spec outlives the caller's plan handles.
  lowered.spec.operators = [root, producers, edges, unread](duckdb::ClientContext& context) {
    auto sirius = context.registered_state->Get<duckdb::SiriusContext>("sirius_state");
    if (!sirius) {
      throw sirius::invalid_input_exception(
        "lower_instance_plan: Sirius is not registered on this connection");
    }
    build_state build{context, *sirius, *producers, edges, unread};
    auto tree = node_operator(*root, build);
    if (!build.unread.empty()) {
      throw sirius::not_implemented_exception(
        "lower_worker_plans: stages of one worker that do not feed one another, and no "
        "exchange source after them that only other workers send to");
    }
    return tree;
  };
  return lowered;
}

}  // namespace

lowered_instance lower_instance_plan(const sirius_plan& plan, const instance_bindings& bindings)
{
  const sirius_plan* one[] = {&plan};
  return lower(one, bindings, false);
}

lowered_instance lower_worker_plans(std::span<const sirius_plan* const> plans,
                                    const instance_bindings& bindings)
{
  if (plans.empty()) { throw sirius::invalid_input_exception("lower_worker_plans: no stage"); }
  return lower(plans, bindings, true);
}

}  // namespace sirius::plan
