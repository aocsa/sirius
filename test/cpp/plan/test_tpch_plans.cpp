// Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0

// TPC-H queries stated with the public plan API, as a host that plans its own stages states
// them, and run as libsirius stages: on one worker as one stage, and on 4 workers with the
// stages a StarRocks frontend plans for the query, over the loopback exchange. The lowering
// builds each plan node's operator, so what runs is what the plan says; the rows are compared
// with DuckDB's on the CPU.
//
// The data is the repository's TPC-H tables, copied with DOUBLE in place of DECIMAL.

#include "exchange/fragment_edges.hpp"
#include "exchange/loopback_workers.hpp"
#include "exec/streaming_fragment.hpp"
#include "op/sirius_physical_operator.hpp"
#include "plan/lower_instance_plan.hpp"
#include "sirius_context.hpp"

#include <catch.hpp>
#include <catch2/catch_approx.hpp>
#include <duckdb.hpp>
#include <duckdb/main/query_result.hpp>
#include <sirius/plan/plan.hpp>
#include <unistd.h>
#include <utils/sirius_test_env.hpp>

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <future>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <vector>

using sirius::exchange::worker_t;
using sirius::exec::streaming_fragment;
using sirius::plan::instance_bindings;
using sirius::plan::lower_instance_plan;
using sirius::test::exchange_utils::loopback_workers;

namespace {

using T = sirius::op::SiriusPhysicalOperatorType;

duckdb::Connection engine_connection()
{
  REQUIRE(sirius::test::g_integration_env != nullptr);
  if (!sirius::test::g_integration_env->is_active()) { sirius::test::g_integration_env->resume(); }
  return sirius::test::g_integration_env->make_connection();
}

/// DuckDB on the CPU: the reference answers, and the writer of the test's data.
duckdb::Connection cpu_connection()
{
  auto con = engine_connection();
  REQUIRE_FALSE(con.Query("SET gpu_execution = false")->HasError());
  return con;
}

/// The repository's TPC-H tables with DOUBLE in place of DECIMAL, in several row groups, written
/// once per process and removed when it ends.
struct tpch_files {
  std::filesystem::path directory;

  tpch_files()
    : directory(std::filesystem::temp_directory_path() /
                ("sirius_tpch_plans_" + std::to_string(::getpid())))
  {
    std::filesystem::create_directories(directory);
    auto const source =
      (std::filesystem::path(SIRIUS_PROJECT_ROOT) / "test/cpp/integration/data/parquet").string();
    auto con          = cpu_connection();
    auto const copied = con.Query(
      "COPY (SELECT l_orderkey, l_quantity::DOUBLE AS l_quantity, "
      "l_extendedprice::DOUBLE AS l_extendedprice, l_discount::DOUBLE AS l_discount, "
      "l_tax::DOUBLE AS l_tax, l_returnflag, l_linestatus, l_shipdate, l_commitdate, "
      "l_receiptdate, l_shipmode FROM read_parquet('" +
      source + "/lineitem.parquet')) TO '" + lineitem() +
      "' (FORMAT parquet, ROW_GROUP_SIZE 60000)");
    INFO(copied->GetError());
    REQUIRE_FALSE(copied->HasError());
  }
  ~tpch_files()
  {
    std::error_code ignored;
    std::filesystem::remove_all(directory, ignored);
  }
  tpch_files(const tpch_files&)            = delete;
  tpch_files& operator=(const tpch_files&) = delete;

  [[nodiscard]] std::string lineitem() const { return (directory / "lineitem.parquet").string(); }
};

const tpch_files& tpch()
{
  static const tpch_files files;
  return files;
}

/// Split @p share of @p shares of @p path: the row groups that start in that part of its bytes.
/// The shares of a file cover each row group once.
sirius::ScanSplit share_of(const std::string& path, std::uint64_t share, std::uint64_t shares)
{
  auto const size  = static_cast<std::uint64_t>(std::filesystem::file_size(path));
  auto const begin = size * share / shares;
  return {path, begin, size * (share + 1) / shares - begin};
}

std::vector<std::vector<duckdb::Value>> rows_of(duckdb::QueryResult& result)
{
  INFO(result.GetError());
  REQUIRE_FALSE(result.HasError());
  std::vector<std::vector<duckdb::Value>> rows;
  for (auto& chunk : result.Collection().Chunks()) {
    for (duckdb::idx_t row = 0; row < chunk.size(); ++row) {
      rows.emplace_back();
      for (duckdb::idx_t column = 0; column < chunk.ColumnCount(); ++column) {
        rows.back().push_back(chunk.GetValue(column, row));
      }
    }
  }
  return rows;
}

/// One stage of a query as one worker runs it.
struct stage {
  sirius::Plan plan;
  worker_t rank;
  /// Whether it reads from the exchange.
  bool receives;
};

void run_receiver(streaming_fragment& fragment,
                  sirius::exchange::exchange_service& service,
                  std::uint64_t query)
{
  auto run = std::async(std::launch::async, [&] { fragment.run(); });
  if (run.wait_for(std::chrono::minutes{2}) != std::future_status::ready) {
    service.abort(query, "the test's fragment waited two minutes for its senders");
  }
  run.get();
}

/// Runs @p stages, which are in dependency order and end with the stage that has the query's
/// output, on @p world loopback workers, and returns the rows of that output.
std::vector<std::vector<duckdb::Value>> run_stages(
  const std::vector<stage>& stages,
  worker_t world,
  const std::map<std::string, std::vector<worker_t>>& worker_ranks,
  std::uint64_t query)
{
  auto con        = engine_connection();
  auto sirius_ctx = con.context->registered_state->Get<duckdb::SiriusContext>("sirius_state");
  auto& gpu = *sirius_ctx->get_memory_manager().get_memory_space(cucascade::memory::Tier::GPU, 0);
  loopback_workers ranks(world, gpu);

  std::vector<std::vector<duckdb::Value>> rows;
  con.BeginTransaction();
  {
    std::vector<std::unique_ptr<streaming_fragment>> fragments;
    for (const auto& stage : stages) {
      instance_bindings bindings;
      bindings.worker_ranks = worker_ranks;
      bindings.service      = ranks.all[stage.rank].service;
      bindings.query        = query;
      fragments.push_back(std::make_unique<streaming_fragment>(
        *con.context, lower_instance_plan(*stage.plan.c_plan(), bindings).spec));
    }
    // A receiver is built before its senders, so its source is attached before their first
    // batch. They run in dependency order: each stage is admitted on its own.
    for (std::size_t i = fragments.size(); i-- > 0;) {
      fragments[i]->build();
    }
    for (std::size_t i = 0; i < fragments.size(); ++i) {
      if (stages[i].receives) {
        run_receiver(*fragments[i], *ranks.all[stages[i].rank].service, query);
      } else {
        fragments[i]->run();
      }
    }
    rows = rows_of(*fragments.back()->take_result());
    for (worker_t rank = 0; rank < world; ++rank) {
      sirius::exchange::end_query(*ranks.all[rank].service, query);
    }
  }
  con.Rollback();
  return rows;
}

/// The operator types of @p root and of its first inputs, root first.
std::vector<T> operator_types(const sirius::op::sirius_physical_operator& root)
{
  std::vector<T> types;
  for (auto* node = &root; node;
       node       = node->children.empty() ? nullptr : node->children[0].get()) {
    types.push_back(node->type);
  }
  return types;
}

// ---- Query 6: sum(l_extendedprice * l_discount) over a filtered lineitem.

constexpr std::int32_t k1994 = 8766;  // 1994-01-01
constexpr std::int32_t k1995 = 9131;  // 1995-01-01

/// What every scan worker of query 6 computes: the partial sum of its share of lineitem.
sirius::PlanNode q6_partial(std::vector<sirius::ScanSplit> splits)
{
  using namespace sirius;
  Field columns[] = {{"l_extendedprice", DataType::float64, true},
                     {"l_discount", DataType::float64, true},
                     {"l_quantity", DataType::float64, true},
                     {"l_shipdate", DataType::date, true}};
  auto scan =
    PlanNode::scan_parquet_splits("lineitem", splits, Schema::create(columns).value()).value();
  auto date     = [](std::int32_t days) { return Expression::literal_date(days).value(); };
  auto number   = [](double value) { return Expression::literal_float64(value).value(); };
  auto shipdate = scan.column(3).value();
  auto discount = scan.column(1).value();
  auto kept     = shipdate.compare(Comparison::greater_equal, date(k1994))
                .value()
                .and_(shipdate.compare(Comparison::less, date(k1995)).value())
                .value()
                .and_(discount.compare(Comparison::greater_equal, number(0.05)).value())
                .value()
                .and_(discount.compare(Comparison::less_equal, number(0.07)).value())
                .value()
                .and_(scan.column(2).value().compare(Comparison::less, number(24)).value())
                .value();
  auto rows                 = scan.filter(kept).value();
  NamedExpression revenue[] = {
    {"revenue", rows.column(0).value().multiply(rows.column(1).value()).value()}};
  Measure sum[] = {{AggregateFunction::sum, 0, "revenue"}};
  return rows.project(revenue).value().aggregate(AggregatePhase::partial, {}, sum).value();
}

sirius::PlanNode q6_final(const sirius::PlanNode& states)
{
  using namespace sirius;
  Measure sum[] = {{AggregateFunction::sum, 0, "revenue"}};
  return states.aggregate(AggregatePhase::final, {}, sum).value();
}

double q6_expected()
{
  auto con    = cpu_connection();
  auto result = con.Query(
    "SELECT sum(l_extendedprice * l_discount) FROM read_parquet('" + tpch().lineitem() +
    "') WHERE l_shipdate >= DATE '1994-01-01' AND l_shipdate < DATE '1995-01-01' AND "
    "l_discount >= 0.05::DOUBLE AND l_discount <= 0.07::DOUBLE AND l_quantity < 24::DOUBLE");
  return rows_of(*result).at(0).at(0).GetValue<double>();
}

// ---- Query 1: eight aggregates over lineitem by (l_returnflag, l_linestatus), in key order.

constexpr std::int32_t kQ1LastShipdate = 10471;  // 1998-09-02

/// What every scan worker of query 1 computes: the partial aggregates of its share of lineitem.
sirius::PlanNode q1_partial(std::vector<sirius::ScanSplit> splits)
{
  using namespace sirius;
  Field columns[] = {{"l_returnflag", DataType::string, true},
                     {"l_linestatus", DataType::string, true},
                     {"l_quantity", DataType::float64, true},
                     {"l_extendedprice", DataType::float64, true},
                     {"l_discount", DataType::float64, true},
                     {"l_tax", DataType::float64, true},
                     {"l_shipdate", DataType::date, true}};
  auto scan =
    PlanNode::scan_parquet_splits("lineitem", splits, Schema::create(columns).value()).value();
  auto rows =
    scan
      .filter(scan.column(6)
                .value()
                .compare(Comparison::less_equal, Expression::literal_date(kQ1LastShipdate).value())
                .value())
      .value();
  auto column                 = [&](std::size_t index) { return rows.column(index).value(); };
  auto one                    = Expression::literal_float64(1).value();
  auto disc_price             = column(3).multiply(one.subtract(column(4)).value()).value();
  auto charge                 = disc_price.multiply(one.add(column(5)).value()).value();
  NamedExpression projected[] = {{"l_returnflag", column(0)},
                                 {"l_linestatus", column(1)},
                                 {"l_quantity", column(2)},
                                 {"l_extendedprice", column(3)},
                                 {"disc_price", disc_price},
                                 {"charge", charge},
                                 {"l_discount", column(4)}};
  std::size_t keys[]          = {0, 1};
  Measure measures[]          = {{AggregateFunction::sum, 2, "sum_qty"},
                                 {AggregateFunction::sum, 3, "sum_base_price"},
                                 {AggregateFunction::sum, 4, "sum_disc_price"},
                                 {AggregateFunction::sum, 5, "sum_charge"},
                                 {AggregateFunction::avg, 2, "avg_qty"},
                                 {AggregateFunction::avg, 3, "avg_price"},
                                 {AggregateFunction::avg, 6, "avg_disc"},
                                 {AggregateFunction::count_star, 0, "count_order"}};
  return rows.project(projected).value().aggregate(AggregatePhase::partial, keys, measures).value();
}

/// The final aggregates over the partial states: 2 keys, 4 sums, 3 averages of two columns
/// each, and the count.
sirius::PlanNode q1_final(const sirius::PlanNode& states)
{
  using namespace sirius;
  std::size_t keys[] = {0, 1};
  Measure measures[] = {{AggregateFunction::sum, 2, "sum_qty"},
                        {AggregateFunction::sum, 3, "sum_base_price"},
                        {AggregateFunction::sum, 4, "sum_disc_price"},
                        {AggregateFunction::sum, 5, "sum_charge"},
                        {AggregateFunction::avg, 6, "avg_qty"},
                        {AggregateFunction::avg, 8, "avg_price"},
                        {AggregateFunction::avg, 10, "avg_disc"},
                        {AggregateFunction::count_star, 12, "count_order"}};
  return states.aggregate(AggregatePhase::final, keys, measures).value();
}

sirius::PlanNode q1_sorted(const sirius::PlanNode& rows)
{
  sirius::SortKey keys[] = {{0}, {1}};
  return rows.sort(keys).value();
}

std::vector<std::vector<duckdb::Value>> q1_expected()
{
  auto con = cpu_connection();
  return rows_of(
    *con.Query("SELECT l_returnflag, l_linestatus, sum(l_quantity), sum(l_extendedprice), "
               "sum(l_extendedprice * (1 - l_discount)), "
               "sum(l_extendedprice * (1 - l_discount) * (1 + l_tax)), avg(l_quantity), "
               "avg(l_extendedprice), avg(l_discount), count(*) FROM read_parquet('" +
               tpch().lineitem() +
               "') WHERE l_shipdate <= DATE '1998-09-02' GROUP BY l_returnflag, l_linestatus "
               "ORDER BY l_returnflag, l_linestatus"));
}

/// @p actual equals @p expected row by row: strings and integers exactly, doubles closely.
void check_rows(const std::vector<std::vector<duckdb::Value>>& actual,
                const std::vector<std::vector<duckdb::Value>>& expected)
{
  REQUIRE(actual.size() == expected.size());
  for (std::size_t row = 0; row < expected.size(); ++row) {
    REQUIRE(actual[row].size() == expected[row].size());
    for (std::size_t column = 0; column < expected[row].size(); ++column) {
      INFO("row " << row << " column " << column);
      if (expected[row][column].type().id() == duckdb::LogicalTypeId::DOUBLE) {
        CHECK(actual[row][column].GetValue<double>() ==
              Catch::Approx(expected[row][column].GetValue<double>()).epsilon(1e-9));
      } else {
        CHECK(actual[row][column].ToString() == expected[row][column].ToString());
      }
    }
  }
}

}  // namespace

TEST_CASE("TPC-H query 6 as a plan on one worker returns DuckDB's row", "[plan][tpch_plan]")
{
  using namespace sirius;
  auto const one   = WorkerSet::create("all", 1).value();
  auto const whole = q6_final(q6_partial({share_of(tpch().lineitem(), 0, 1)}));
  std::vector<stage> stages;
  stages.push_back(
    {Plan::create_instance("S1", one.at(0), whole.output("result").value()).value(), 0, false});

  auto const rows = run_stages(stages, 1, {}, 61);
  REQUIRE(rows.size() == 1);
  CHECK(rows[0][0].GetValue<double>() == Catch::Approx(q6_expected()).epsilon(1e-9));
}

TEST_CASE("TPC-H query 6 as stages on 4 workers returns DuckDB's row", "[plan][tpch_plan]")
{
  using namespace sirius;
  // The stages a StarRocks frontend plans for it: 4 scans with a partial sum, gathered to one
  // final sum.
  auto const scans = WorkerSet::create("scan", 4).value();
  auto const root  = WorkerSet::create("root", 1).value();
  std::vector<stage> stages;
  std::optional<Schema> states;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const partial = q6_partial({share_of(tpch().lineitem(), worker, 4)});
    states             = partial.schema();
    auto const sink    = partial.exchange_sink(1, Exchange::gather(root), "S2").value();
    stages.push_back({Plan::create_instance("S1", scans.at(worker), sink).value(), worker, false});
  }
  auto const merged =
    q6_final(PlanNode::exchange_source(1, *states, scans, "S1").value()).output("result").value();
  stages.push_back({Plan::create_instance("S2", root.at(0), merged).value(), 2, true});

  auto const text = stages[0].plan.describe().value();
  INFO(text);
  CHECK(
    text.contains("ExchangeSink x1 gather -> S2 [root#0]\n"
                  "└─ Aggregate partial keys=[] measures=[sum(revenue)]\n"
                  "   └─ Project [revenue := "));
  CHECK(
    text.contains("         └─ Scan lineitem [l_extendedprice, l_discount, l_quantity, "
                  "l_shipdate]  shards=explicit_splits\n"));

  auto const rows = run_stages(stages, 4, {{"scan", {0, 1, 2, 3}}, {"root", {2}}}, 62);
  REQUIRE(rows.size() == 1);
  CHECK(rows[0][0].GetValue<double>() == Catch::Approx(q6_expected()).epsilon(1e-9));
}

TEST_CASE("a lowered stage of TPC-H query 6 has the operators its plan names", "[plan][tpch_plan]")
{
  using namespace sirius;
  auto const scans   = WorkerSet::create("scan", 4).value();
  auto const root    = WorkerSet::create("root", 1).value();
  auto const partial = q6_partial({share_of(tpch().lineitem(), 0, 4)});
  auto const leaf =
    Plan::create_instance(
      "S1", scans.at(0), partial.exchange_sink(1, Exchange::gather(root), "S2").value())
      .value();
  auto const merged =
    Plan::create_instance(
      "S2",
      root.at(0),
      q6_final(PlanNode::exchange_source(1, partial.schema(), scans, "S1").value())
        .output("result")
        .value())
      .value();

  auto con = engine_connection();
  loopback_workers ranks(4,
                         *con.context->registered_state->Get<duckdb::SiriusContext>("sirius_state")
                            ->get_memory_manager()
                            .get_memory_space(cucascade::memory::Tier::GPU, 0));
  instance_bindings bindings;
  bindings.worker_ranks = {{"scan", {0, 1, 2, 3}}, {"root", {1}}};
  bindings.service      = ranks.all[0].service;
  bindings.query        = 63;
  con.BeginTransaction();
  {
    // No second aggregate and no reordering: the partial phase alone, over the project, the
    // filter and the scan, in the plan's order.
    auto const body = lower_instance_plan(*leaf.c_plan(), bindings).spec.operators(*con.context);
    CHECK(operator_types(*body) ==
          std::vector{T::UNGROUPED_AGGREGATE, T::PROJECTION, T::FILTER, T::GPU_SCAN});
    CHECK(lower_instance_plan(*merged.c_plan(), bindings).spec.inputs.contains(1));
  }
  con.Rollback();
}

TEST_CASE("TPC-H query 1 as a plan on one worker returns DuckDB's rows", "[plan][tpch_plan]")
{
  using namespace sirius;
  auto const one   = WorkerSet::create("all", 1).value();
  auto const whole = q1_sorted(q1_final(q1_partial({share_of(tpch().lineitem(), 0, 1)})));
  std::vector<stage> stages;
  stages.push_back(
    {Plan::create_instance("S1", one.at(0), whole.output("result").value()).value(), 0, false});

  auto const expected = q1_expected();
  REQUIRE(expected.size() == 4);
  check_rows(run_stages(stages, 1, {}, 11), expected);
}

TEST_CASE("TPC-H query 1 as stages on 4 workers returns DuckDB's rows", "[plan][tpch_plan]")
{
  using namespace sirius;
  // 4 scans with the partial aggregates, hashed on the keys to 4 final aggregates, gathered to
  // one sort. A StarRocks frontend sorts in the final stage and merges the sorted streams at
  // the root; the plan API has no ordered exchange yet, so the root sorts.
  auto const scans  = WorkerSet::create("scan", 4).value();
  auto const finals = WorkerSet::create("final", 4).value();
  auto const root   = WorkerSet::create("root", 1).value();
  std::vector<stage> stages;
  std::optional<Schema> states;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const partial = q1_partial({share_of(tpch().lineitem(), worker, 4)});
    states             = partial.schema();
    auto const sink    = partial.exchange_sink(1, Exchange::hash({0, 1}, finals), "S2").value();
    stages.push_back({Plan::create_instance("S1", scans.at(worker), sink).value(), worker, false});
  }
  REQUIRE(states->size() == 13);
  std::optional<Schema> merged;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const final_rows = q1_final(PlanNode::exchange_source(1, *states, scans, "S1").value());
    merged                = final_rows.schema();
    auto const sink       = final_rows.exchange_sink(2, Exchange::gather(root), "S3").value();
    stages.push_back({Plan::create_instance("S2", finals.at(worker), sink).value(), worker, true});
  }
  auto const sorted = q1_sorted(PlanNode::exchange_source(2, *merged, finals, "S2").value());
  stages.push_back(
    {Plan::create_instance("S3", root.at(0), sorted.output("result").value()).value(), 1, true});

  check_rows(
    run_stages(stages, 4, {{"scan", {0, 1, 2, 3}}, {"final", {0, 1, 2, 3}}, {"root", {1}}}, 12),
    q1_expected());
}
