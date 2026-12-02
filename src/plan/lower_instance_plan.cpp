// Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0
#include "plan/lower_instance_plan.hpp"

#include "c_api/plan_internal.hpp"
#include "helper/type_conversions.hpp"
#include "planner/substrait_scan_ranges.hpp"
#include "sirius/exception.hpp"

#include <absl/strings/ascii.h>
#include <duckdb/main/client_context.hpp>

#include <algorithm>
#include <set>
#include <utility>

namespace sirius::plan {
namespace {

namespace ir = sirius::c_api::plan;

using byte_ranges = std::map<std::string, std::vector<planner::scan_byte_range>>;

std::string identifier(const std::string& name)
{
  std::string quoted = "\"";
  for (char c : name) {
    quoted += c;
    if (c == '"') { quoted += c; }
  }
  return quoted + "\"";
}

std::string literal(const std::string& text)
{
  std::string quoted = "'";
  for (char c : text) {
    quoted += c;
    if (c == '\'') { quoted += c; }
  }
  return quoted + "'";
}

/// A plan's names are case-sensitive and SQL's are not: two columns that differ only in case
/// would name one SQL column.
void require_sql_names(const sirius_schema& schema)
{
  std::set<std::string> folded;
  for (const auto& field : schema.fields) {
    if (!folded.insert(absl::AsciiStrToLower(field.name)).second) {
      throw sirius::not_implemented_exception(
        "lower_instance_plan: columns that differ only in case, such as '" + field.name + "'");
    }
  }
}

std::string column_list(const sirius_schema& schema)
{
  require_sql_names(schema);
  std::string columns;
  for (const auto& field : schema.fields) {
    columns += (columns.empty() ? "" : ", ") + identifier(field.name);
  }
  return columns;
}

duckdb::LogicalType logical_type(sirius_data_type type)
{
  switch (type) {
    case SIRIUS_TYPE_BOOLEAN: return duckdb::LogicalType::BOOLEAN;
    case SIRIUS_TYPE_INT64: return duckdb::LogicalType::BIGINT;
    default: return duckdb::LogicalType::VARCHAR;
  }
}

/// The body under an instance's terminal, as it is lowered node by node from the leaf up.
struct body {
  std::string sql;
  byte_ranges ranges;
  std::map<exec::stream_id_t, exec::stream_input_spec> inputs;
};

std::string scan_sql(const sirius_plan_node& node, const ir::parquet_split_scan& scan, body& out)
{
  std::string files;
  for (const auto& split : scan.splits) {
    // A plan's path is literal; read_parquet would expand these.
    if (split.path.find_first_of("*?[") != std::string::npos) {
      throw sirius::not_implemented_exception(
        "lower_instance_plan: a split path with a glob character: " + split.path);
    }
    auto [ranges, first] = out.ranges.try_emplace(split.path);
    if (first) { files += (files.empty() ? "" : ", ") + literal(split.path); }
    ranges->second.emplace_back(split.offset, split.length);
  }
  return "SELECT " + column_list(*node.schema) + " FROM read_parquet([" + files + "])";
}

std::string source_sql(const sirius_plan_node& node,
                       const ir::exchange_source& source,
                       const instance_bindings& bindings,
                       body& out)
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
  duckdb::vector<duckdb::LogicalType> types;
  for (const auto& field : node.schema->fields) {
    input.names.push_back(field.name);
    types.push_back(logical_type(field.type));
  }
  input.types    = sirius::from_duckdb_vec(types);
  input.exchange = exec::exchange_input{source.exchange_id, source.senders->size};
  out.inputs.emplace(source.exchange_id, std::move(input));
  return "SELECT " + column_list(*node.schema) + " FROM sirius_stream_source(" +
         std::to_string(source.exchange_id) + ")";
}

std::string aggregate_sql(const sirius_plan_node& node,
                          const ir::aggregate& aggregate,
                          const std::string& input_sql)
{
  const auto& input = aggregate.input->schema->fields;
  std::string keys;
  for (auto key : aggregate.keys) {
    keys += (keys.empty() ? "" : ", ") + identifier(input[key].name);
  }
  std::string select = keys;
  for (std::size_t i = 0; i < aggregate.measures.size(); ++i) {
    const auto& measure = aggregate.measures[i];
    // A partial count counts rows; every other measure adds up an Int64 column: the input of a
    // partial sum, or the states of a final count or sum. DuckDB's sum of BIGINT is a HUGEINT,
    // and the plan's column is Int64.
    auto value =
      aggregate.phase == SIRIUS_AGGREGATE_PARTIAL && measure.function == SIRIUS_AGGREGATE_COUNT_STAR
        ? std::string("count(*)")
        : "CAST(sum(" + identifier(input[measure.column].name) + ") AS BIGINT)";
    select += (select.empty() ? "" : ", ") + value + " AS " +
              identifier(node.schema->fields[aggregate.keys.size() + i].name);
  }
  return "SELECT " + select + " FROM (" + input_sql + ")" +
         (keys.empty() ? "" : " GROUP BY " + keys);
}

/// The SQL of @p node and everything under it.
std::string node_sql(const sirius_plan_node& node, const instance_bindings& bindings, body& out)
{
  if (auto scan = std::get_if<ir::parquet_split_scan>(&node.value)) {
    return scan_sql(node, *scan, out);
  }
  if (auto source = std::get_if<ir::exchange_source>(&node.value)) {
    return source_sql(node, *source, bindings, out);
  }
  if (auto aggregate = std::get_if<ir::aggregate>(&node.value)) {
    require_sql_names(*node.schema);
    return aggregate_sql(node, *aggregate, node_sql(*aggregate->input, bindings, out));
  }
  const char* name = std::holds_alternative<ir::filter>(node.value)         ? "Filter"
                     : std::holds_alternative<ir::parquet_scan>(node.value) ? "ParquetScan"
                                                                            : "a terminal";
  throw sirius::not_implemented_exception(std::string("lower_instance_plan: ") + name +
                                          " is not supported in a stage body");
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
  } else {
    spec.key_columns.assign(sink.keys.begin(), sink.keys.end());
    spec.targets = ranks->second;
  }
  return spec;
}

}  // namespace

lowered_instance lower_instance_plan(const sirius_plan& plan, const instance_bindings& bindings)
{
  if (!plan.instance) {
    throw sirius::invalid_input_exception("lower_instance_plan: the plan is not an instance plan");
  }
  if (!bindings.plan_sql) {
    throw sirius::invalid_input_exception("lower_instance_plan: the bindings have no SQL planner");
  }
  lowered_instance lowered;
  body stage;
  const auto& terminal = plan.root->value;
  if (auto sink = std::get_if<ir::exchange_sink>(&terminal)) {
    lowered.sql = node_sql(*sink->input, bindings, stage);
    lowered.spec.exchange_output =
      exec::exchange_output{sink->exchange_id, routing(*sink, bindings)};
  } else {
    lowered.sql = node_sql(*std::get<ir::output>(terminal).input, bindings, stage);
  }
  lowered.spec.inputs = std::move(stage.inputs);
  if (lowered.spec.exchange_output || !lowered.spec.inputs.empty()) {
    lowered.spec.edges = exec::exchange_edges{bindings.service, bindings.query};
  }
  lowered.spec.plan_source = [planned = bindings.plan_sql(lowered.sql),
                              ranges  = std::move(stage.ranges)](duckdb::ClientContext& context) {
    // streaming_fragment::build() removes the state once the plan is built, or has failed to
    // build. It is replaced here too, in case something else left one behind.
    auto& state = *context.registered_state;
    state.Remove(planner::scan_byte_ranges_state::kStateKey);
    if (!ranges.empty()) {
      state.Insert(planner::scan_byte_ranges_state::kStateKey,
                   duckdb::make_shared_ptr<planner::scan_byte_ranges_state>(ranges));
    }
    return planned(context);
  };
  return lowered;
}

}  // namespace sirius::plan
