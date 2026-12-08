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
#include "op/sirius_physical_grouped_aggregate.hpp"
#include "op/sirius_physical_hash_join.hpp"
#include "op/sirius_physical_operator.hpp"
#include "plan/lower_instance_plan.hpp"
#include "sirius/exception.hpp"
#include "sirius_context.hpp"

#include <catch.hpp>
#include <catch2/catch_approx.hpp>
#include <duckdb.hpp>
#include <duckdb/main/query_result.hpp>
#include <sirius/plan/plan.hpp>
#include <unistd.h>
#include <utils/sirius_test_env.hpp>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <future>
#include <map>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <vector>

using sirius::exchange::worker_t;
using sirius::exec::streaming_fragment;
using sirius::plan::instance_bindings;
using sirius::plan::lower_instance_plan;
using sirius::test::exchange_utils::loopback_workers;
using sirius::test::exchange_utils::next_group_id;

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
      "COPY (SELECT l_orderkey, l_partkey, l_suppkey, l_quantity::DOUBLE AS l_quantity, "
      "l_extendedprice::DOUBLE AS l_extendedprice, l_discount::DOUBLE AS l_discount, "
      "l_tax::DOUBLE AS l_tax, l_returnflag, l_linestatus, l_shipdate, l_commitdate, "
      "l_receiptdate, l_shipmode, l_shipinstruct FROM read_parquet('" +
      source + "/lineitem.parquet')) TO '" + lineitem() +
      "' (FORMAT parquet, ROW_GROUP_SIZE 60000)");
    INFO(copied->GetError());
    REQUIRE_FALSE(copied->HasError());
    auto const orders_copied = con.Query(
      "COPY (SELECT o_orderkey, o_orderpriority, o_custkey, o_totalprice::DOUBLE AS o_totalprice, "
      "o_orderdate, o_shippriority::INTEGER AS o_shippriority, o_orderstatus, o_comment "
      "FROM read_parquet('" +
      source + "/orders.parquet')) TO '" + orders() + "' (FORMAT parquet, ROW_GROUP_SIZE 20000)");
    INFO(orders_copied->GetError());
    REQUIRE_FALSE(orders_copied->HasError());
    auto const customer_copied = con.Query(
      "COPY (SELECT c_custkey, c_name, c_address, c_nationkey::INTEGER AS c_nationkey, c_phone, "
      "c_acctbal::DOUBLE AS c_acctbal, c_mktsegment, c_comment FROM read_parquet('" +
      source + "/customer.parquet')) TO '" + customer() +
      "' (FORMAT parquet, ROW_GROUP_SIZE 2000)");
    INFO(customer_copied->GetError());
    REQUIRE_FALSE(customer_copied->HasError());
    auto const nation_copied = con.Query(
      "COPY (SELECT n_nationkey::INTEGER AS n_nationkey, n_name, "
      "n_regionkey::INTEGER AS n_regionkey FROM read_parquet('" +
      source + "/nation.parquet')) TO '" + nation() + "' (FORMAT parquet)");
    INFO(nation_copied->GetError());
    REQUIRE_FALSE(nation_copied->HasError());
    auto const region_copied =
      con.Query("COPY (SELECT r_regionkey::INTEGER AS r_regionkey, r_name FROM read_parquet('" +
                source + "/region.parquet')) TO '" + region() + "' (FORMAT parquet)");
    INFO(region_copied->GetError());
    REQUIRE_FALSE(region_copied->HasError());
    auto const part_copied = con.Query(
      "COPY (SELECT p_partkey, p_name, p_type, p_brand, p_container, p_size::INTEGER AS p_size, "
      "p_mfgr FROM read_parquet('" +
      source + "/part.parquet')) TO '" + part() + "' (FORMAT parquet, ROW_GROUP_SIZE 4000)");
    INFO(part_copied->GetError());
    REQUIRE_FALSE(part_copied->HasError());
    auto const partsupp_copied = con.Query(
      "COPY (SELECT ps_partkey, ps_suppkey, ps_supplycost::DOUBLE AS ps_supplycost, "
      "ps_availqty::INTEGER AS ps_availqty FROM read_parquet('" +
      source + "/partsupp.parquet')) TO '" + partsupp() +
      "' (FORMAT parquet, ROW_GROUP_SIZE 2000)");
    INFO(partsupp_copied->GetError());
    REQUIRE_FALSE(partsupp_copied->HasError());
    // supplier's 1000 rows are one row group whatever ROW_GROUP_SIZE says, so it is 4 files.
    for (int file = 0; file < 4; ++file) {
      auto const supplier_copied = con.Query(
        "COPY (SELECT s_suppkey, s_name, s_address, s_phone, "
        "s_nationkey::INTEGER AS s_nationkey, s_acctbal::DOUBLE AS s_acctbal, s_comment "
        "FROM read_parquet('" +
        source + "/supplier.parquet') WHERE s_suppkey % 4 = " + std::to_string(file) + ") TO '" +
        supplier(file) + "' (FORMAT parquet)");
      INFO(supplier_copied->GetError());
      REQUIRE_FALSE(supplier_copied->HasError());
    }
  }
  ~tpch_files()
  {
    std::error_code ignored;
    std::filesystem::remove_all(directory, ignored);
  }
  tpch_files(const tpch_files&)            = delete;
  tpch_files& operator=(const tpch_files&) = delete;

  [[nodiscard]] std::string lineitem() const { return (directory / "lineitem.parquet").string(); }
  [[nodiscard]] std::string orders() const { return (directory / "orders.parquet").string(); }
  [[nodiscard]] std::string part() const { return (directory / "part.parquet").string(); }
  [[nodiscard]] std::string partsupp() const { return (directory / "partsupp.parquet").string(); }
  [[nodiscard]] std::string customer() const { return (directory / "customer.parquet").string(); }
  [[nodiscard]] std::string nation() const { return (directory / "nation.parquet").string(); }
  [[nodiscard]] std::string region() const { return (directory / "region.parquet").string(); }
  /// File @p file of supplier's 4, or all of them.
  [[nodiscard]] std::string supplier(int file) const
  {
    return (directory / ("supplier_" + std::to_string(file) + ".parquet")).string();
  }
  [[nodiscard]] std::string suppliers() const
  {
    return (directory / "supplier_*.parquet").string();
  }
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
/// output, on @p world loopback workers, and returns the rows of that output. @p built, if
/// given, sees the operators of each stage as the lowering made them.
std::vector<std::vector<duckdb::Value>> run_stages(
  const std::vector<stage>& stages,
  worker_t world,
  const std::map<std::string, std::vector<worker_t>>& worker_ranks,
  std::uint64_t query,
  const std::function<void(sirius::op::sirius_physical_operator&)>& built = {})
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
      auto spec             = lower_instance_plan(*stage.plan.c_plan(), bindings).spec;
      if (built) {
        spec.operators = [operators = std::move(spec.operators),
                          &built](duckdb::ClientContext& context) {
          auto body = operators(context);
          built(*body);
          return body;
        };
      }
      fragments.push_back(std::make_unique<streaming_fragment>(*con.context, std::move(spec)));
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

/// The sum of query 6 over @p splits of lineitem, in @p phase. Its predicate is a filter above
/// the scan, or with @p in_scan the scan's own.
sirius::PlanNode q6_sum(std::vector<sirius::ScanSplit> splits,
                        sirius::AggregatePhase phase,
                        bool in_scan = false)
{
  using namespace sirius;
  Field columns[] = {{"l_extendedprice", DataType::float64, true},
                     {"l_discount", DataType::float64, true},
                     {"l_quantity", DataType::float64, true},
                     {"l_shipdate", DataType::date32, true}};
  auto scan =
    PlanNode::scan_parquet_splits("lineitem", splits, Schema::create(columns).value()).value();
  auto date     = [](std::int32_t days) { return Expression::literal_date32(days).value(); };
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
  auto rows = in_scan ? scan.scan_predicate(kept).value() : scan.filter(kept).value();
  NamedExpression revenue[] = {
    {"revenue", rows.column(0).value().mul(rows.column(1).value()).value()}};
  Measure sum[] = {{AggregateFunction::sum, 0, "revenue"}};
  return rows.project(revenue).value().aggregate(phase, {}, sum).value();
}

/// What every scan worker of query 6 computes: the partial sum of its share of lineitem.
sirius::PlanNode q6_partial(std::vector<sirius::ScanSplit> splits, bool in_scan = false)
{
  return q6_sum(std::move(splits), sirius::AggregatePhase::partial, in_scan);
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

/// The aggregates of query 1 over @p splits of lineitem, in @p phase.
sirius::PlanNode q1_aggregates(std::vector<sirius::ScanSplit> splits, sirius::AggregatePhase phase)
{
  using namespace sirius;
  Field columns[] = {{"l_returnflag", DataType::string, true},
                     {"l_linestatus", DataType::string, true},
                     {"l_quantity", DataType::float64, true},
                     {"l_extendedprice", DataType::float64, true},
                     {"l_discount", DataType::float64, true},
                     {"l_tax", DataType::float64, true},
                     {"l_shipdate", DataType::date32, true}};
  auto scan =
    PlanNode::scan_parquet_splits("lineitem", splits, Schema::create(columns).value()).value();
  auto rows = scan
                .filter(scan.column(6)
                          .value()
                          .compare(Comparison::less_equal,
                                   Expression::literal_date32(kQ1LastShipdate).value())
                          .value())
                .value();
  auto column                 = [&](std::size_t index) { return rows.column(index).value(); };
  auto one                    = Expression::literal_float64(1).value();
  auto disc_price             = column(3).mul(one.sub(column(4)).value()).value();
  auto charge                 = disc_price.mul(one.add(column(5)).value()).value();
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
  return rows.project(projected).value().aggregate(phase, keys, measures).value();
}

/// What every scan worker of query 1 computes: the partial aggregates of its share of lineitem.
sirius::PlanNode q1_partial(std::vector<sirius::ScanSplit> splits)
{
  return q1_aggregates(std::move(splits), sirius::AggregatePhase::partial);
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

// ---- Query 2: the suppliers of a region that have the least cost of a part of one size and
// ---- type, the first 100 by account balance.

/// The parts of the query, as (p_partkey, p_mfgr), or their keys alone: the two scans of the
/// recorded plan.
sirius::PlanNode q2_part(std::vector<sirius::ScanSplit> splits, bool with_mfgr)
{
  using namespace sirius;
  std::vector<Field> columns = {{"p_partkey", DataType::int64, true},
                                {"p_type", DataType::string, true},
                                {"p_size", DataType::int32, true}};
  if (with_mfgr) { columns.push_back({"p_mfgr", DataType::string, true}); }
  auto scan =
    PlanNode::scan_parquet_splits("part", splits, Schema::create(columns).value()).value();
  auto kept = scan.column(2)
                .value()
                .compare(Comparison::equal, Expression::literal_int32(15).value())
                .value()
                .and_(scan.column(1).value().like("%BRASS").value())
                .value()
                .and_(scan.column(0).value().is_not_null().value())
                .value();
  auto rows                                 = scan.filter(kept).value();
  std::vector<NamedExpression> kept_columns = {{"p_partkey", rows.column(0).value()}};
  if (with_mfgr) { kept_columns.push_back({"p_mfgr", rows.column(3).value()}); }
  return rows.project(kept_columns).value();
}

/// The nations, as (n_nationkey, n_regionkey) and, @p with_name, n_name; the keys are Int32s.
sirius::PlanNode q2_nation(std::vector<sirius::ScanSplit> splits, bool with_name)
{
  using namespace sirius;
  std::vector<Field> columns = {{"n_nationkey", DataType::int32, true},
                                {"n_regionkey", DataType::int32, true}};
  if (with_name) { columns.push_back({"n_name", DataType::string, true}); }
  auto scan =
    PlanNode::scan_parquet_splits("nation", splits, Schema::create(columns).value()).value();
  return scan.filter(scan.column(1).value().is_not_null().value()).value();
}

/// The region of the query, as (r_regionkey). The frontend filters the key's NULLs out
/// (@p keys_present) at the scans for the two sets of the region's suppliers, and not at the
/// one for the last join.
sirius::PlanNode q2_region(std::vector<sirius::ScanSplit> splits, bool keys_present)
{
  using namespace sirius;
  Field columns[] = {{"r_regionkey", DataType::int32, true}, {"r_name", DataType::string, true}};
  auto scan =
    PlanNode::scan_parquet_splits("region", splits, Schema::create(columns).value()).value();
  auto kept = scan.column(1)
                .value()
                .compare(Comparison::equal, Expression::literal_string("EUROPE").value())
                .value();
  if (keys_present) { kept = kept.and_(scan.column(0).value().is_not_null().value()).value(); }
  auto rows             = scan.filter(kept).value();
  NamedExpression key[] = {{"r_regionkey", rows.column(0).value()}};
  return rows.project(key).value();
}

/// The keys of the region's suppliers, as (s_suppkey): supplier, scanned by the join's own
/// worker, probes a hash table of @p nations, and its rows one of @p region.
sirius::PlanNode q2_supplier(std::vector<sirius::ScanSplit> splits,
                             const sirius::PlanNode& nations,
                             const sirius::PlanNode& region)
{
  using namespace sirius;
  Field columns[] = {{"s_suppkey", DataType::int64, true}, {"s_nationkey", DataType::int32, true}};
  auto scan =
    PlanNode::scan_parquet_splits("supplier", splits, Schema::create(columns).value()).value();
  auto rows = scan
                .filter(scan.column(0)
                          .value()
                          .is_not_null()
                          .value()
                          .and_(scan.column(1).value().is_not_null().value())
                          .value())
                .value();
  std::size_t supplier_nation[] = {1};
  std::size_t key[]             = {0};
  auto with_nation = rows.hash_join(nations, JoinType::inner, supplier_nation, key).value();
  NamedExpression suppliers[] = {{"s_suppkey", with_nation.column(0).value()},
                                 {"n_regionkey", with_nation.column(3).value()}};
  std::size_t nation_region[] = {1};
  auto joined                 = with_nation.project(suppliers)
                  .value()
                  .hash_join(region, JoinType::inner, nation_region, key)
                  .value();
  NamedExpression kept_columns[] = {{"s_suppkey", joined.column(0).value()}};
  return joined.project(kept_columns).value();
}

/// partsupp, scanned by the join's own worker, probes a hash table of @p parts, and a left semi
/// join keeps the rows whose supplier key is in @p suppliers, as (ps_partkey, ps_suppkey,
/// ps_supplycost) and, where @p parts has it, p_mfgr.
sirius::PlanNode q2_partsupp(std::vector<sirius::ScanSplit> splits,
                             const sirius::PlanNode& parts,
                             const sirius::PlanNode& suppliers)
{
  using namespace sirius;
  Field columns[] = {{"ps_partkey", DataType::int64, true},
                     {"ps_suppkey", DataType::int64, true},
                     {"ps_supplycost", DataType::float64, true}};
  auto scan =
    PlanNode::scan_parquet_splits("partsupp", splits, Schema::create(columns).value()).value();
  auto rows = scan
                .filter(scan.column(1)
                          .value()
                          .is_not_null()
                          .value()
                          .and_(scan.column(0).value().is_not_null().value())
                          .value())
                .value();
  std::size_t key[]                     = {0};
  auto of_parts                         = rows.hash_join(parts, JoinType::inner, key, key).value();
  std::vector<NamedExpression> supplies = {{"ps_partkey", of_parts.column(0).value()},
                                           {"ps_suppkey", of_parts.column(1).value()},
                                           {"ps_supplycost", of_parts.column(2).value()}};
  if (parts.schema().size() == 2) { supplies.push_back({"p_mfgr", of_parts.column(4).value()}); }
  std::size_t supply_supplier[] = {1};
  return of_parts.project(supplies)
    .value()
    .hash_join(suppliers, JoinType::left_semi, supply_supplier, key)
    .value();
}

/// The partial least cost by part of the rows of q2_partsupp().
sirius::PlanNode q2_partial_costs(const sirius::PlanNode& supplies)
{
  using namespace sirius;
  NamedExpression costs[] = {{"ps_partkey", supplies.column(0).value()},
                             {"ps_supplycost", supplies.column(2).value()}};
  std::size_t key[]       = {0};
  Measure least[]         = {{AggregateFunction::min, 1, "min_cost"}};
  return supplies.project(costs).value().aggregate(AggregatePhase::partial, key, least).value();
}

/// The final least costs over the partial states, without the NULL ones: a join key.
sirius::PlanNode q2_costs(const sirius::PlanNode& states)
{
  using namespace sirius;
  std::size_t key[] = {0};
  Measure least[]   = {{AggregateFunction::min, 1, "min_cost"}};
  auto costs        = states.aggregate(AggregatePhase::final, key, least).value();
  return costs.filter(costs.column(1).value().is_not_null().value()).value();
}

/// @p supplies probes a hash table of @p costs on two keys, the part key and the cost, a
/// Float64, as (ps_partkey, ps_suppkey, p_mfgr).
sirius::PlanNode q2_least(const sirius::PlanNode& supplies, const sirius::PlanNode& costs)
{
  using namespace sirius;
  std::size_t supply_keys[] = {0, 2};
  std::size_t cost_keys[]   = {0, 1};
  auto joined = supplies.hash_join(costs, JoinType::inner, supply_keys, cost_keys).value();
  NamedExpression kept_columns[] = {{"ps_partkey", joined.column(0).value()},
                                    {"ps_suppkey", joined.column(1).value()},
                                    {"p_mfgr", joined.column(3).value()}};
  return joined.project(kept_columns).value();
}

/// The first 100 rows of (s_name, s_address, s_phone, s_acctbal, s_comment, ps_partkey, p_mfgr,
/// n_name): by balance, the largest first and NULLs last, then by nation, supplier and part,
/// NULLs first, as the frontend's order is.
sirius::PlanNode q2_first(const sirius::PlanNode& rows)
{
  sirius::SortKey keys[] = {{3, true, false}, {7, false, true}, {0, false, true}, {5, false, true}};
  return rows.top_n(100, keys).value();
}

/// supplier, scanned by the join's own worker, probes a hash table of @p least, its rows one of
/// @p nations, and theirs one of @p region; the first 100 of them.
sirius::PlanNode q2_suppliers(std::vector<sirius::ScanSplit> splits,
                              const sirius::PlanNode& least,
                              const sirius::PlanNode& nations,
                              const sirius::PlanNode& region)
{
  using namespace sirius;
  Field columns[] = {{"s_suppkey", DataType::int64, true},
                     {"s_name", DataType::string, true},
                     {"s_address", DataType::string, true},
                     {"s_nationkey", DataType::int32, true},
                     {"s_phone", DataType::string, true},
                     {"s_acctbal", DataType::float64, true},
                     {"s_comment", DataType::string, true}};
  auto scan =
    PlanNode::scan_parquet_splits("supplier", splits, Schema::create(columns).value()).value();
  auto rows                    = scan.filter(scan.column(3).value().is_not_null().value()).value();
  std::size_t key[]            = {0};
  std::size_t least_supplier[] = {1};
  auto with_part              = rows.hash_join(least, JoinType::inner, key, least_supplier).value();
  NamedExpression suppliers[] = {{"s_name", with_part.column(1).value()},
                                 {"s_address", with_part.column(2).value()},
                                 {"s_nationkey", with_part.column(3).value()},
                                 {"s_phone", with_part.column(4).value()},
                                 {"s_acctbal", with_part.column(5).value()},
                                 {"s_comment", with_part.column(6).value()},
                                 {"ps_partkey", with_part.column(7).value()},
                                 {"p_mfgr", with_part.column(9).value()}};
  std::size_t supplier_nation[] = {2};
  auto with_nation              = with_part.project(suppliers)
                       .value()
                       .hash_join(nations, JoinType::inner, supplier_nation, key)
                       .value();
  NamedExpression named[]     = {{"s_name", with_nation.column(0).value()},
                                 {"s_address", with_nation.column(1).value()},
                                 {"s_phone", with_nation.column(3).value()},
                                 {"s_acctbal", with_nation.column(4).value()},
                                 {"s_comment", with_nation.column(5).value()},
                                 {"ps_partkey", with_nation.column(6).value()},
                                 {"p_mfgr", with_nation.column(7).value()},
                                 {"n_name", with_nation.column(10).value()},
                                 {"n_regionkey", with_nation.column(9).value()}};
  std::size_t nation_region[] = {8};
  auto joined                 = with_nation.project(named)
                  .value()
                  .hash_join(region, JoinType::inner, nation_region, key)
                  .value();
  NamedExpression kept_columns[] = {{"s_name", joined.column(0).value()},
                                    {"s_address", joined.column(1).value()},
                                    {"s_phone", joined.column(2).value()},
                                    {"s_acctbal", joined.column(3).value()},
                                    {"s_comment", joined.column(4).value()},
                                    {"ps_partkey", joined.column(5).value()},
                                    {"p_mfgr", joined.column(6).value()},
                                    {"n_name", joined.column(7).value()}};
  return q2_first(joined.project(kept_columns).value());
}

/// The first 100 of the workers' first rows, with the columns in the query's order.
sirius::PlanNode q2_result(const sirius::PlanNode& firsts)
{
  using namespace sirius;
  auto const first          = q2_first(firsts);
  NamedExpression columns[] = {{"s_acctbal", first.column(3).value()},
                               {"s_name", first.column(0).value()},
                               {"n_name", first.column(7).value()},
                               {"ps_partkey", first.column(5).value()},
                               {"p_mfgr", first.column(6).value()},
                               {"s_address", first.column(1).value()},
                               {"s_phone", first.column(2).value()},
                               {"s_comment", first.column(4).value()}};
  return first.project(columns).value();
}

/// The query as the benchmark states it; the recorded plan is of a form with join hints, and of
/// another size and type. No supplier has a part twice, so the order of the rows is one.
std::vector<std::vector<duckdb::Value>> q2_expected()
{
  auto con            = cpu_connection();
  auto const supplies = "read_parquet('" + tpch().suppliers() + "'), read_parquet('" +
                        tpch().partsupp() + "'), read_parquet('" + tpch().nation() +
                        "'), read_parquet('" + tpch().region() + "')";
  auto rows = rows_of(*con.Query(
    "SELECT s_acctbal, s_name, n_name, p_partkey, p_mfgr, s_address, s_phone, s_comment FROM "
    "read_parquet('" +
    tpch().part() + "'), " + supplies +
    " WHERE p_partkey = ps_partkey AND s_suppkey = ps_suppkey AND p_size = 15 AND "
    "p_type LIKE '%BRASS' AND s_nationkey = n_nationkey AND n_regionkey = r_regionkey AND "
    "r_name = 'EUROPE' AND ps_supplycost = (SELECT min(ps_supplycost) FROM " +
    supplies +
    " WHERE p_partkey = ps_partkey AND s_suppkey = ps_suppkey AND s_nationkey = n_nationkey AND "
    "n_regionkey = r_regionkey AND r_name = 'EUROPE') "
    "ORDER BY s_acctbal DESC, n_name, s_name, p_partkey LIMIT 100"));
  REQUIRE(rows.size() == 44);
  return rows;
}

// ---- Query 3: the 10 orders of a market segment, not shipped by a date, with the largest
// ---- revenue.

constexpr std::int32_t kQ3Date = 9204;  // 1995-03-15

/// The customers of the segment, as (c_custkey).
sirius::PlanNode q3_customer(std::vector<sirius::ScanSplit> splits)
{
  using namespace sirius;
  Field columns[] = {{"c_custkey", DataType::int64, true},
                     {"c_mktsegment", DataType::string, true}};
  auto scan =
    PlanNode::scan_parquet_splits("customer", splits, Schema::create(columns).value()).value();
  auto rows =
    scan
      .filter(scan.column(1)
                .value()
                .compare(Comparison::equal, Expression::literal_string("BUILDING").value())
                .value())
      .value();
  NamedExpression kept_columns[] = {{"c_custkey", rows.column(0).value()}};
  return rows.project(kept_columns).value();
}

/// The orders before the date, as (o_orderkey, o_custkey, o_orderdate, o_shippriority).
sirius::PlanNode q3_orders(std::vector<sirius::ScanSplit> splits)
{
  using namespace sirius;
  Field columns[] = {{"o_orderkey", DataType::int64, true},
                     {"o_custkey", DataType::int64, true},
                     {"o_orderdate", DataType::date32, true},
                     {"o_shippriority", DataType::int32, true}};
  auto scan =
    PlanNode::scan_parquet_splits("orders", splits, Schema::create(columns).value()).value();
  return scan
    .filter(scan.column(2)
              .value()
              .compare(Comparison::less, Expression::literal_date32(kQ3Date).value())
              .value())
    .value();
}

/// The rows of lineitem shipped after the date, as (l_orderkey, l_extendedprice, l_discount).
sirius::PlanNode q3_lineitem(std::vector<sirius::ScanSplit> splits)
{
  using namespace sirius;
  Field columns[] = {{"l_orderkey", DataType::int64, true},
                     {"l_extendedprice", DataType::float64, true},
                     {"l_discount", DataType::float64, true},
                     {"l_shipdate", DataType::date32, true}};
  auto scan =
    PlanNode::scan_parquet_splits("lineitem", splits, Schema::create(columns).value()).value();
  auto rows = scan
                .filter(scan.column(3)
                          .value()
                          .compare(Comparison::greater, Expression::literal_date32(kQ3Date).value())
                          .value())
                .value();
  NamedExpression kept_columns[] = {{"l_orderkey", rows.column(0).value()},
                                    {"l_extendedprice", rows.column(1).value()},
                                    {"l_discount", rows.column(2).value()}};
  return rows.project(kept_columns).value();
}

/// @p orders probes a hash table of @p customers, as (o_orderkey, o_orderdate, o_shippriority).
sirius::PlanNode q3_customer_orders(const sirius::PlanNode& orders,
                                    const sirius::PlanNode& customers)
{
  using namespace sirius;
  std::size_t order_key[]    = {1};
  std::size_t customer_key[] = {0};
  auto joined = orders.hash_join(customers, JoinType::inner, order_key, customer_key).value();
  NamedExpression kept_columns[] = {{"o_orderkey", joined.column(0).value()},
                                    {"o_orderdate", joined.column(2).value()},
                                    {"o_shippriority", joined.column(3).value()}};
  return joined.project(kept_columns).value();
}

/// The first 10 rows by revenue, largest first, then by o_orderdate, of rows that are
/// (l_orderkey, o_orderdate, o_shippriority, revenue).
sirius::PlanNode q3_first(const sirius::PlanNode& rows)
{
  sirius::SortKey keys[] = {{3, true}, {1, false, true}};
  return rows.top_n(10, keys).value();
}

/// @p lines probes a hash table of @p orders; the revenue by order, in one phase, and the first
/// 10 of them.
sirius::PlanNode q3_revenue(const sirius::PlanNode& lines, const sirius::PlanNode& orders)
{
  using namespace sirius;
  std::size_t key[]           = {0};
  auto joined                 = lines.hash_join(orders, JoinType::inner, key, key).value();
  auto one                    = Expression::literal_float64(1).value();
  NamedExpression projected[] = {
    {"o_orderdate", joined.column(4).value()},
    {"o_shippriority", joined.column(5).value()},
    {"l_orderkey", joined.column(0).value()},
    {"revenue", joined.column(1).value().mul(one.sub(joined.column(2).value()).value()).value()}};
  std::size_t keys[] = {2, 0, 1};
  Measure sum[]      = {{AggregateFunction::sum, 3, "revenue"}};
  return q3_first(
    joined.project(projected).value().aggregate(AggregatePhase::single, keys, sum).value());
}

/// The first 10 of the workers' first rows, with the columns in the query's order.
sirius::PlanNode q3_result(const sirius::PlanNode& firsts)
{
  using namespace sirius;
  auto const first          = q3_first(firsts);
  NamedExpression columns[] = {{"l_orderkey", first.column(0).value()},
                               {"revenue", first.column(3).value()},
                               {"o_orderdate", first.column(1).value()},
                               {"o_shippriority", first.column(2).value()}};
  return first.project(columns).value();
}

/// The first 10 rows of the query. The 11th has another revenue, so the 10 are one set.
std::vector<std::vector<duckdb::Value>> q3_expected()
{
  auto con  = cpu_connection();
  auto rows = rows_of(*con.Query(
    "SELECT l_orderkey, sum(l_extendedprice * (1 - l_discount)) AS revenue, o_orderdate, "
    "o_shippriority FROM read_parquet('" +
    tpch().customer() + "'), read_parquet('" + tpch().orders() + "'), read_parquet('" +
    tpch().lineitem() +
    "') WHERE c_mktsegment = 'BUILDING' AND c_custkey = o_custkey AND l_orderkey = o_orderkey "
    "AND o_orderdate < DATE '1995-03-15' AND l_shipdate > DATE '1995-03-15' "
    "GROUP BY l_orderkey, o_orderdate, o_shippriority ORDER BY revenue DESC, o_orderdate "
    "LIMIT 11"));
  REQUIRE(rows.size() == 11);
  REQUIRE(rows[9][1].GetValue<double>() > rows[10][1].GetValue<double>());
  rows.pop_back();
  return rows;
}

// ---- Query 4: the orders of a quarter that have a line received after its commit date, counted
// ---- by priority.

constexpr std::int32_t kQ4FirstOrderdate = 8582;  // 1993-07-01
constexpr std::int32_t kQ4EndOrderdate   = 8674;  // 1993-10-01

/// The orders of the quarter, as (o_orderkey, o_orderpriority); or their keys alone, without
/// the NULL ones, as the frontend states the build side of a join.
sirius::PlanNode q4_orders(std::vector<sirius::ScanSplit> splits, bool keys_only)
{
  using namespace sirius;
  Field columns[] = {{"o_orderkey", DataType::int64, true},
                     {"o_orderdate", DataType::date32, true},
                     {"o_orderpriority", DataType::string, true}};
  auto scan =
    PlanNode::scan_parquet_splits(
      "orders", splits, Schema::create(std::span(columns).first(keys_only ? 2 : 3)).value())
      .value();
  auto date      = [](std::int32_t days) { return Expression::literal_date32(days).value(); };
  auto orderdate = scan.column(1).value();
  auto quarter   = orderdate.compare(Comparison::greater_equal, date(kQ4FirstOrderdate))
                   .value()
                   .and_(orderdate.compare(Comparison::less, date(kQ4EndOrderdate)).value())
                   .value();
  if (keys_only) {
    auto rows =
      scan.filter(scan.column(0).value().is_not_null().value().and_(quarter).value()).value();
    NamedExpression key[] = {{"o_orderkey", rows.column(0).value()}};
    return rows.project(key).value();
  }
  auto rows                      = scan.filter(quarter).value();
  NamedExpression kept_columns[] = {{"o_orderkey", rows.column(0).value()},
                                    {"o_orderpriority", rows.column(2).value()}};
  return rows.project(kept_columns).value();
}

/// The lineitem rows received after their commit date, scanned by the join's own worker, that
/// have an order in @p orders: a left semi join, which gives (l_orderkey). Their distinct keys,
/// as a partial aggregate without measures.
sirius::PlanNode q4_late_keys(std::vector<sirius::ScanSplit> splits, const sirius::PlanNode& orders)
{
  using namespace sirius;
  Field columns[] = {{"l_orderkey", DataType::int64, true},
                     {"l_commitdate", DataType::date32, true},
                     {"l_receiptdate", DataType::date32, true}};
  auto scan =
    PlanNode::scan_parquet_splits("lineitem", splits, Schema::create(columns).value()).value();
  auto kept =
    scan.column(0)
      .value()
      .is_not_null()
      .value()
      .and_(scan.column(1).value().compare(Comparison::less, scan.column(2).value()).value())
      .value();
  auto rows              = scan.filter(kept).value();
  NamedExpression line[] = {{"l_orderkey", rows.column(0).value()}};
  std::size_t key[]      = {0};
  auto const with_an_order =
    rows.project(line).value().hash_join(orders, JoinType::left_semi, key, key).value();
  return with_an_order.aggregate(AggregatePhase::partial, key, {}).value();
}

/// The distinct keys of @p states, as a final aggregate without measures, are the build side
/// of a left semi join that @p orders probes; the partial count of its rows by priority.
sirius::PlanNode q4_partial(const sirius::PlanNode& orders, const sirius::PlanNode& states)
{
  using namespace sirius;
  std::size_t key[]          = {0};
  auto const late            = states.aggregate(AggregatePhase::final, key, {}).value();
  auto const joined          = orders.hash_join(late, JoinType::left_semi, key, key).value();
  NamedExpression priority[] = {{"o_orderpriority", joined.column(1).value()}};
  Measure count[]            = {{AggregateFunction::count_star, 0, "order_count"}};
  return joined.project(priority).value().aggregate(AggregatePhase::partial, key, count).value();
}

sirius::PlanNode q4_sorted(const sirius::PlanNode& rows)
{
  sirius::SortKey keys[] = {{0, false, true}};
  return rows.sort(keys).value();
}

/// The final counts over the partial states, in the order of the priority.
sirius::PlanNode q4_final(const sirius::PlanNode& states)
{
  using namespace sirius;
  std::size_t keys[] = {0};
  Measure count[]    = {{AggregateFunction::count_star, 1, "order_count"}};
  return q4_sorted(states.aggregate(AggregatePhase::final, keys, count).value());
}

std::vector<std::vector<duckdb::Value>> q4_expected()
{
  auto con = cpu_connection();
  return rows_of(*con.Query(
    "SELECT o_orderpriority, count(*) AS order_count FROM read_parquet('" + tpch().orders() +
    "') WHERE o_orderdate >= DATE '1993-07-01' AND o_orderdate < DATE '1993-10-01' AND EXISTS "
    "(SELECT * FROM read_parquet('" +
    tpch().lineitem() +
    "') WHERE l_orderkey = o_orderkey AND l_commitdate < l_receiptdate) "
    "GROUP BY o_orderpriority ORDER BY o_orderpriority"));
}

// ---- Query 5: the revenue of a year's orders whose customer and supplier are of one nation, by
// ---- the nations of a region.

/// The nations, as (n_regionkey, n_nationkey, n_name), or as (n_nationkey, n_regionkey): the two
/// scans of the recorded plan. The keys are Int32s.
sirius::PlanNode q5_nation(std::vector<sirius::ScanSplit> splits, bool with_name)
{
  using namespace sirius;
  Field named[]      = {{"n_regionkey", DataType::int32, true},
                        {"n_nationkey", DataType::int32, true},
                        {"n_name", DataType::string, true}};
  Field unnamed[]    = {{"n_nationkey", DataType::int32, true},
                        {"n_regionkey", DataType::int32, true}};
  auto const columns = with_name ? std::span<const Field>(named) : std::span<const Field>(unnamed);
  auto scan =
    PlanNode::scan_parquet_splits("nation", splits, Schema::create(columns).value()).value();
  auto const nationkey = scan.column(with_name ? 1 : 0).value();
  auto const regionkey = scan.column(with_name ? 0 : 1).value();
  return scan.filter(nationkey.is_not_null().value().and_(regionkey.is_not_null().value()).value())
    .value();
}

/// The region of the query, as (r_regionkey).
sirius::PlanNode q5_region(std::vector<sirius::ScanSplit> splits)
{
  using namespace sirius;
  Field columns[] = {{"r_regionkey", DataType::int32, true}, {"r_name", DataType::string, true}};
  auto scan =
    PlanNode::scan_parquet_splits("region", splits, Schema::create(columns).value()).value();
  auto kept = scan.column(1)
                .value()
                .compare(Comparison::equal, Expression::literal_string("ASIA").value())
                .value()
                .and_(scan.column(0).value().is_not_null().value())
                .value();
  auto rows             = scan.filter(kept).value();
  NamedExpression key[] = {{"r_regionkey", rows.column(0).value()}};
  return rows.project(key).value();
}

/// supplier, scanned by the join's own worker, probes a hash table of @p nations, and its rows
/// one of @p region, which keeps the suppliers of the region, as (s_suppkey, s_nationkey,
/// n_name).
sirius::PlanNode q5_supplier(std::vector<sirius::ScanSplit> splits,
                             const sirius::PlanNode& nations,
                             const sirius::PlanNode& region)
{
  using namespace sirius;
  Field columns[] = {{"s_suppkey", DataType::int64, true}, {"s_nationkey", DataType::int32, true}};
  auto scan =
    PlanNode::scan_parquet_splits("supplier", splits, Schema::create(columns).value()).value();
  auto rows                     = scan.filter(scan.column(1).value().is_not_null().value()).value();
  std::size_t supplier_nation[] = {1};
  std::size_t nation_key[]      = {1};
  auto with_nation = rows.hash_join(nations, JoinType::inner, supplier_nation, nation_key).value();
  NamedExpression suppliers[] = {{"s_suppkey", with_nation.column(0).value()},
                                 {"s_nationkey", with_nation.column(1).value()},
                                 {"n_name", with_nation.column(4).value()},
                                 {"n_regionkey", with_nation.column(2).value()}};
  std::size_t nation_region[] = {3};
  std::size_t region_key[]    = {0};
  auto joined                 = with_nation.project(suppliers)
                  .value()
                  .hash_join(region, JoinType::inner, nation_region, region_key)
                  .value();
  NamedExpression kept_columns[] = {{"s_suppkey", joined.column(0).value()},
                                    {"s_nationkey", joined.column(1).value()},
                                    {"n_name", joined.column(2).value()}};
  return joined.project(kept_columns).value();
}

/// The orders of the year, as (o_orderkey, o_custkey).
sirius::PlanNode q5_orders(std::vector<sirius::ScanSplit> splits)
{
  using namespace sirius;
  Field columns[] = {{"o_orderkey", DataType::int64, true},
                     {"o_custkey", DataType::int64, true},
                     {"o_orderdate", DataType::date32, true}};
  auto scan =
    PlanNode::scan_parquet_splits("orders", splits, Schema::create(columns).value()).value();
  auto date      = [](std::int32_t days) { return Expression::literal_date32(days).value(); };
  auto orderdate = scan.column(2).value();
  auto kept      = scan.column(0)
                .value()
                .is_not_null()
                .value()
                .and_(orderdate.compare(Comparison::greater_equal, date(k1994)).value())
                .value()
                .and_(orderdate.compare(Comparison::less, date(k1995)).value())
                .value()
                .and_(scan.column(1).value().is_not_null().value())
                .value();
  auto rows                      = scan.filter(kept).value();
  NamedExpression kept_columns[] = {{"o_orderkey", rows.column(0).value()},
                                    {"o_custkey", rows.column(1).value()}};
  return rows.project(kept_columns).value();
}

/// The keys of the region's nations: nation, scanned by the join's own worker, probes a hash
/// table of @p region.
sirius::PlanNode q5_region_nations(std::vector<sirius::ScanSplit> splits,
                                   const sirius::PlanNode& region)
{
  using namespace sirius;
  std::size_t nation_region[] = {1};
  std::size_t region_key[]    = {0};
  auto joined                 = q5_nation(std::move(splits), false)
                  .hash_join(region, JoinType::inner, nation_region, region_key)
                  .value();
  NamedExpression key[] = {{"n_nationkey", joined.column(0).value()}};
  return joined.project(key).value();
}

/// The customers, scanned by the join's own worker, that have their nation in @p nations: a
/// left semi join, as (c_custkey, c_nationkey).
sirius::PlanNode q5_customer(std::vector<sirius::ScanSplit> splits, const sirius::PlanNode& nations)
{
  using namespace sirius;
  Field columns[] = {{"c_nationkey", DataType::int32, true}, {"c_custkey", DataType::int64, true}};
  auto scan =
    PlanNode::scan_parquet_splits("customer", splits, Schema::create(columns).value()).value();
  auto rows = scan
                .filter(scan.column(0)
                          .value()
                          .is_not_null()
                          .value()
                          .and_(scan.column(1).value().is_not_null().value())
                          .value())
                .value();
  std::size_t key[]              = {0};
  auto joined                    = rows.hash_join(nations, JoinType::left_semi, key, key).value();
  NamedExpression kept_columns[] = {{"c_custkey", joined.column(1).value()},
                                    {"c_nationkey", joined.column(0).value()}};
  return joined.project(kept_columns).value();
}

/// @p orders probes a hash table of @p customers, as (o_orderkey, c_nationkey).
sirius::PlanNode q5_customer_orders(const sirius::PlanNode& orders,
                                    const sirius::PlanNode& customers)
{
  using namespace sirius;
  std::size_t order_key[]    = {1};
  std::size_t customer_key[] = {0};
  auto joined = orders.hash_join(customers, JoinType::inner, order_key, customer_key).value();
  NamedExpression kept_columns[] = {{"o_orderkey", joined.column(0).value()},
                                    {"c_nationkey", joined.column(3).value()}};
  return joined.project(kept_columns).value();
}

/// lineitem, scanned by the join's own worker, probes a hash table of @p suppliers, and its rows
/// one of @p orders on two keys: the order, and the nation that the supplier and the order's
/// customer share. The partial sum of the revenue by the nation's name.
sirius::PlanNode q5_partial(std::vector<sirius::ScanSplit> splits,
                            const sirius::PlanNode& suppliers,
                            const sirius::PlanNode& orders)
{
  using namespace sirius;
  Field columns[] = {{"l_orderkey", DataType::int64, true},
                     {"l_suppkey", DataType::int64, true},
                     {"l_extendedprice", DataType::float64, true},
                     {"l_discount", DataType::float64, true}};
  auto scan =
    PlanNode::scan_parquet_splits("lineitem", splits, Schema::create(columns).value()).value();
  auto rows                   = scan.filter(scan.column(0).value().is_not_null().value()).value();
  std::size_t line_supplier[] = {1};
  std::size_t supplier_key[]  = {0};
  auto with_supplier =
    rows.hash_join(suppliers, JoinType::inner, line_supplier, supplier_key).value();
  NamedExpression lines[]  = {{"l_orderkey", with_supplier.column(0).value()},
                              {"l_extendedprice", with_supplier.column(2).value()},
                              {"l_discount", with_supplier.column(3).value()},
                              {"s_nationkey", with_supplier.column(5).value()},
                              {"n_name", with_supplier.column(6).value()}};
  std::size_t line_keys[]  = {0, 3};
  std::size_t order_keys[] = {0, 1};
  auto joined              = with_supplier.project(lines)
                  .value()
                  .hash_join(orders, JoinType::inner, line_keys, order_keys)
                  .value();
  auto one                    = Expression::literal_float64(1).value();
  NamedExpression projected[] = {
    {"n_name", joined.column(4).value()},
    {"revenue", joined.column(1).value().mul(one.sub(joined.column(2).value()).value()).value()}};
  std::size_t keys[] = {0};
  Measure sum[]      = {{AggregateFunction::sum, 1, "revenue"}};
  return joined.project(projected).value().aggregate(AggregatePhase::partial, keys, sum).value();
}

sirius::PlanNode q5_sorted(const sirius::PlanNode& rows)
{
  sirius::SortKey keys[] = {{1, true}};
  return rows.sort(keys).value();
}

/// The final sums over the partial states, largest first.
sirius::PlanNode q5_final(const sirius::PlanNode& states)
{
  using namespace sirius;
  std::size_t keys[] = {0};
  Measure sum[]      = {{AggregateFunction::sum, 1, "revenue"}};
  return q5_sorted(states.aggregate(AggregatePhase::final, keys, sum).value());
}

/// No two nations have one revenue, so the order of the rows is one.
std::vector<std::vector<duckdb::Value>> q5_expected()
{
  auto con  = cpu_connection();
  auto rows = rows_of(*con.Query(
    "SELECT n_name, sum(l_extendedprice * (1 - l_discount)) AS revenue FROM read_parquet('" +
    tpch().customer() + "'), read_parquet('" + tpch().orders() + "'), read_parquet('" +
    tpch().lineitem() + "'), read_parquet('" + tpch().suppliers() + "'), read_parquet('" +
    tpch().nation() + "'), read_parquet('" + tpch().region() +
    "') WHERE c_custkey = o_custkey AND l_orderkey = o_orderkey AND l_suppkey = s_suppkey AND "
    "c_nationkey = s_nationkey AND s_nationkey = n_nationkey AND n_regionkey = r_regionkey AND "
    "r_name = 'ASIA' AND o_orderdate >= DATE '1994-01-01' AND o_orderdate < DATE '1995-01-01' "
    "GROUP BY n_name ORDER BY revenue DESC"));
  REQUIRE(rows.size() == 5);
  for (std::size_t row = 1; row < rows.size(); ++row) {
    REQUIRE(rows[row - 1][1].GetValue<double>() > rows[row][1].GetValue<double>());
  }
  return rows;
}

// ---- Query 7: the revenue of what one of two nations shipped to the other in two years, by the
// ---- supplier's nation, the customer's nation and the year.

constexpr std::int32_t kQ7LastShipdate = 9861;  // 1996-12-31

/// The query's two nations, as (n_nationkey, n_name); the key is an Int32. The recorded plan's
/// scan for the customers states the IN list @p twice, the second time the other way round.
sirius::PlanNode q7_nation(std::vector<sirius::ScanSplit> splits, bool twice)
{
  using namespace sirius;
  Field columns[] = {{"n_nationkey", DataType::int32, true}, {"n_name", DataType::string, true}};
  auto scan =
    PlanNode::scan_parquet_splits("nation", splits, Schema::create(columns).value()).value();
  auto named = [&](std::string_view nation) {
    return scan.column(1)
      .value()
      .compare(Comparison::equal, Expression::literal_string(nation).value())
      .value();
  };
  auto either = named("FRANCE").or_(named("GERMANY")).value();
  if (twice) { either = named("GERMANY").or_(named("FRANCE")).value().and_(either).value(); }
  return scan.filter(either.and_(scan.column(0).value().is_not_null().value()).value()).value();
}

/// @p table, scanned by the join's own worker as (@p key, @p nation_key), probes a hash table of
/// @p nations, as (the key, the nation's name as @p name). The query's last join has a nation's
/// name on each side and a join's column names are distinct, so each side names its own here.
sirius::PlanNode q7_with_nation(const std::string& table,
                                const std::string& key,
                                const std::string& nation_key,
                                const std::string& name,
                                std::vector<sirius::ScanSplit> splits,
                                const sirius::PlanNode& nations)
{
  using namespace sirius;
  Field columns[] = {{key, DataType::int64, true}, {nation_key, DataType::int32, true}};
  auto scan = PlanNode::scan_parquet_splits(table, splits, Schema::create(columns).value()).value();
  auto rows = scan
                .filter(scan.column(0)
                          .value()
                          .is_not_null()
                          .value()
                          .and_(scan.column(1).value().is_not_null().value())
                          .value())
                .value();
  std::size_t row_nation[]    = {1};
  std::size_t nation_key_of[] = {0};
  auto joined = rows.hash_join(nations, JoinType::inner, row_nation, nation_key_of).value();
  NamedExpression kept_columns[] = {{key, joined.column(0).value()},
                                    {name, joined.column(3).value()}};
  return joined.project(kept_columns).value();
}

/// lineitem's rows of the two years, scanned by the join's own worker, probe a hash table of
/// @p suppliers, as (l_orderkey, supp_nation, l_year, volume); the year is an Int64.
sirius::PlanNode q7_lineitem(std::vector<sirius::ScanSplit> splits,
                             const sirius::PlanNode& suppliers)
{
  using namespace sirius;
  Field columns[] = {{"l_orderkey", DataType::int64, true},
                     {"l_suppkey", DataType::int64, true},
                     {"l_extendedprice", DataType::float64, true},
                     {"l_discount", DataType::float64, true},
                     {"l_shipdate", DataType::date32, true}};
  auto scan =
    PlanNode::scan_parquet_splits("lineitem", splits, Schema::create(columns).value()).value();
  auto date     = [](std::int32_t days) { return Expression::literal_date32(days).value(); };
  auto shipdate = scan.column(4).value();
  auto rows =
    scan
      .filter(shipdate.compare(Comparison::greater_equal, date(k1995))
                .value()
                .and_(shipdate.compare(Comparison::less_equal, date(kQ7LastShipdate)).value())
                .value())
      .value();
  std::size_t line_supplier[] = {1};
  std::size_t supplier_key[]  = {0};
  auto joined = rows.hash_join(suppliers, JoinType::inner, line_supplier, supplier_key).value();
  auto one    = Expression::literal_float64(1).value();
  NamedExpression kept_columns[] = {
    {"l_orderkey", joined.column(0).value()},
    {"supp_nation", joined.column(6).value()},
    {"l_year", joined.column(4).value().year().value()},
    {"volume", joined.column(2).value().mul(one.sub(joined.column(3).value()).value()).value()}};
  return joined.project(kept_columns).value();
}

/// orders, scanned by the join's own worker, probes a hash table of @p customers, as (o_orderkey,
/// cust_nation).
sirius::PlanNode q7_orders(std::vector<sirius::ScanSplit> splits, const sirius::PlanNode& customers)
{
  using namespace sirius;
  Field columns[] = {{"o_orderkey", DataType::int64, true}, {"o_custkey", DataType::int64, true}};
  auto scan =
    PlanNode::scan_parquet_splits("orders", splits, Schema::create(columns).value()).value();
  auto rows                    = scan.filter(scan.column(1).value().is_not_null().value()).value();
  std::size_t order_customer[] = {1};
  std::size_t customer_key[]   = {0};
  auto joined = rows.hash_join(customers, JoinType::inner, order_customer, customer_key).value();
  NamedExpression kept_columns[] = {{"o_orderkey", joined.column(0).value()},
                                    {"cust_nation", joined.column(3).value()}};
  return joined.project(kept_columns).value();
}

/// @p lines probes a hash table of @p orders on the order key. The rest of the join's condition,
/// that the two nations are the query's two, either way round, is a filter over the joined rows
/// (the lines' 4 columns, then the orders' 2); the partial sum of the volume by the supplier's
/// nation, the customer's nation and the year.
sirius::PlanNode q7_partial(const sirius::PlanNode& lines, const sirius::PlanNode& orders)
{
  using namespace sirius;
  std::size_t key[] = {0};
  auto joined       = lines.hash_join(orders, JoinType::inner, key, key).value();
  auto from_to      = [&](std::string_view supplier, std::string_view customer) {
    auto is = [&](std::size_t column, std::string_view nation) {
      return joined.column(column)
        .value()
        .compare(Comparison::equal, Expression::literal_string(nation).value())
        .value();
    };
    return is(1, supplier).and_(is(5, customer)).value();
  };
  auto rows =
    joined.filter(from_to("FRANCE", "GERMANY").or_(from_to("GERMANY", "FRANCE")).value()).value();
  NamedExpression kept_columns[] = {{"supp_nation", rows.column(1).value()},
                                    {"l_year", rows.column(2).value()},
                                    {"volume", rows.column(3).value()},
                                    {"cust_nation", rows.column(5).value()}};
  std::size_t keys[]             = {0, 3, 1};
  Measure sum[]                  = {{AggregateFunction::sum, 2, "revenue"}};
  return rows.project(kept_columns).value().aggregate(AggregatePhase::partial, keys, sum).value();
}

sirius::PlanNode q7_sorted(const sirius::PlanNode& rows)
{
  sirius::SortKey keys[] = {{0, false, true}, {1, false, true}, {2, false, true}};
  return rows.sort(keys).value();
}

/// The final sums over the partial states, by the two nations and the year.
sirius::PlanNode q7_final(const sirius::PlanNode& states)
{
  using namespace sirius;
  std::size_t keys[] = {0, 1, 2};
  Measure sum[]      = {{AggregateFunction::sum, 3, "revenue"}};
  return q7_sorted(states.aggregate(AggregatePhase::final, keys, sum).value());
}

/// The query as the benchmark states it; the recorded plan is of a form with join hints, and of
/// two other nations.
std::vector<std::vector<duckdb::Value>> q7_expected()
{
  auto con  = cpu_connection();
  auto rows = rows_of(*con.Query(
    "SELECT supp_nation, cust_nation, l_year, sum(volume) AS revenue FROM (SELECT "
    "n1.n_name AS supp_nation, n2.n_name AS cust_nation, extract(year FROM l_shipdate) AS l_year, "
    "l_extendedprice * (1 - l_discount) AS volume FROM read_parquet('" +
    tpch().suppliers() + "'), read_parquet('" + tpch().lineitem() + "'), read_parquet('" +
    tpch().orders() + "'), read_parquet('" + tpch().customer() + "'), read_parquet('" +
    tpch().nation() + "') n1, read_parquet('" + tpch().nation() +
    "') n2 WHERE s_suppkey = l_suppkey AND o_orderkey = l_orderkey AND c_custkey = o_custkey AND "
    "s_nationkey = n1.n_nationkey AND c_nationkey = n2.n_nationkey AND "
    "((n1.n_name = 'FRANCE' AND n2.n_name = 'GERMANY') OR "
    "(n1.n_name = 'GERMANY' AND n2.n_name = 'FRANCE')) AND "
    "l_shipdate BETWEEN DATE '1995-01-01' AND DATE '1996-12-31') AS shipping "
    "GROUP BY supp_nation, cust_nation, l_year ORDER BY supp_nation, cust_nation, l_year"));
  REQUIRE(rows.size() == 4);
  return rows;
}

// ---- Query 8: a nation's share of the revenue of a part type sold in a region, by the year of
// ---- the order.

constexpr std::int32_t kQ8LastOrderdate = 9861;  // 1996-12-31

/// The nations that have a region, as (n_nationkey, n_regionkey); the keys are Int32s.
sirius::PlanNode q8_nation(std::vector<sirius::ScanSplit> splits)
{
  using namespace sirius;
  Field columns[] = {{"n_nationkey", DataType::int32, true},
                     {"n_regionkey", DataType::int32, true}};
  auto scan =
    PlanNode::scan_parquet_splits("nation", splits, Schema::create(columns).value()).value();
  return scan.filter(scan.column(1).value().is_not_null().value()).value();
}

/// The region of the query, as (r_regionkey).
sirius::PlanNode q8_region(std::vector<sirius::ScanSplit> splits)
{
  using namespace sirius;
  Field columns[] = {{"r_regionkey", DataType::int32, true}, {"r_name", DataType::string, true}};
  auto scan =
    PlanNode::scan_parquet_splits("region", splits, Schema::create(columns).value()).value();
  auto kept = scan.column(1)
                .value()
                .compare(Comparison::equal, Expression::literal_string("AMERICA").value())
                .value()
                .and_(scan.column(0).value().is_not_null().value())
                .value();
  auto rows             = scan.filter(kept).value();
  NamedExpression key[] = {{"r_regionkey", rows.column(0).value()}};
  return rows.project(key).value();
}

/// customer, scanned by the join's own worker, probes a hash table of @p nations, and its rows
/// one of @p region, which keeps the customers of the region, as (c_custkey).
sirius::PlanNode q8_customer(std::vector<sirius::ScanSplit> splits,
                             const sirius::PlanNode& nations,
                             const sirius::PlanNode& region)
{
  using namespace sirius;
  Field columns[] = {{"c_custkey", DataType::int64, true}, {"c_nationkey", DataType::int32, true}};
  auto scan =
    PlanNode::scan_parquet_splits("customer", splits, Schema::create(columns).value()).value();
  auto rows = scan
                .filter(scan.column(0)
                          .value()
                          .is_not_null()
                          .value()
                          .and_(scan.column(1).value().is_not_null().value())
                          .value())
                .value();
  std::size_t customer_nation[] = {1};
  std::size_t nation_key[]      = {0};
  auto with_nation = rows.hash_join(nations, JoinType::inner, customer_nation, nation_key).value();
  NamedExpression customers[] = {{"c_custkey", with_nation.column(0).value()},
                                 {"n_regionkey", with_nation.column(3).value()}};
  std::size_t nation_region[] = {1};
  std::size_t region_key[]    = {0};
  auto joined                 = with_nation.project(customers)
                  .value()
                  .hash_join(region, JoinType::inner, nation_region, region_key)
                  .value();
  NamedExpression key[] = {{"c_custkey", joined.column(0).value()}};
  return joined.project(key).value();
}

/// The orders of the two years, as (o_orderkey, o_custkey, o_orderdate).
sirius::PlanNode q8_orders(std::vector<sirius::ScanSplit> splits)
{
  using namespace sirius;
  Field columns[] = {{"o_orderkey", DataType::int64, true},
                     {"o_custkey", DataType::int64, true},
                     {"o_orderdate", DataType::date32, true}};
  auto scan =
    PlanNode::scan_parquet_splits("orders", splits, Schema::create(columns).value()).value();
  auto date      = [](std::int32_t days) { return Expression::literal_date32(days).value(); };
  auto orderdate = scan.column(2).value();
  auto kept      = scan.column(1)
                .value()
                .is_not_null()
                .value()
                .and_(orderdate.compare(Comparison::greater_equal, date(k1995)).value())
                .value()
                .and_(orderdate.compare(Comparison::less_equal, date(kQ8LastOrderdate)).value())
                .value()
                .and_(scan.column(0).value().is_not_null().value())
                .value();
  return scan.filter(kept).value();
}

/// The parts of the query's type, as (p_partkey).
sirius::PlanNode q8_part(std::vector<sirius::ScanSplit> splits)
{
  using namespace sirius;
  Field columns[] = {{"p_type", DataType::string, true}, {"p_partkey", DataType::int64, true}};
  auto scan =
    PlanNode::scan_parquet_splits("part", splits, Schema::create(columns).value()).value();
  auto kept =
    scan.column(0)
      .value()
      .compare(Comparison::equal, Expression::literal_string("ECONOMY ANODIZED STEEL").value())
      .value()
      .and_(scan.column(1).value().is_not_null().value())
      .value();
  auto rows             = scan.filter(kept).value();
  NamedExpression key[] = {{"p_partkey", rows.column(1).value()}};
  return rows.project(key).value();
}

/// supplier, scanned by the join's own worker, probes a hash table of @p nations, as (s_suppkey,
/// n_name).
sirius::PlanNode q8_supplier(std::vector<sirius::ScanSplit> splits, const sirius::PlanNode& nations)
{
  using namespace sirius;
  Field columns[] = {{"s_suppkey", DataType::int64, true}, {"s_nationkey", DataType::int32, true}};
  auto scan =
    PlanNode::scan_parquet_splits("supplier", splits, Schema::create(columns).value()).value();
  auto rows                     = scan.filter(scan.column(0).value().is_not_null().value()).value();
  std::size_t supplier_nation[] = {1};
  std::size_t nation_key[]      = {0};
  auto joined = rows.hash_join(nations, JoinType::inner, supplier_nation, nation_key).value();
  NamedExpression kept_columns[] = {{"s_suppkey", joined.column(0).value()},
                                    {"n_name", joined.column(3).value()}};
  return joined.project(kept_columns).value();
}

/// lineitem, scanned by the join's own worker, probes a hash table of @p parts, and its rows one
/// of @p suppliers, as (l_orderkey, n_name, volume).
sirius::PlanNode q8_lineitem(std::vector<sirius::ScanSplit> splits,
                             const sirius::PlanNode& parts,
                             const sirius::PlanNode& suppliers)
{
  using namespace sirius;
  Field columns[] = {{"l_extendedprice", DataType::float64, true},
                     {"l_discount", DataType::float64, true},
                     {"l_orderkey", DataType::int64, true},
                     {"l_partkey", DataType::int64, true},
                     {"l_suppkey", DataType::int64, true}};
  auto scan =
    PlanNode::scan_parquet_splits("lineitem", splits, Schema::create(columns).value()).value();
  auto rows = scan
                .filter(scan.column(2)
                          .value()
                          .is_not_null()
                          .value()
                          .and_(scan.column(4).value().is_not_null().value())
                          .value())
                .value();
  std::size_t line_part[]     = {3};
  std::size_t part_key[]      = {0};
  auto with_part              = rows.hash_join(parts, JoinType::inner, line_part, part_key).value();
  NamedExpression lines[]     = {{"l_orderkey", with_part.column(2).value()},
                                 {"l_suppkey", with_part.column(4).value()},
                                 {"l_extendedprice", with_part.column(0).value()},
                                 {"l_discount", with_part.column(1).value()}};
  std::size_t line_supplier[] = {1};
  std::size_t supplier_key[]  = {0};
  auto joined                 = with_part.project(lines)
                  .value()
                  .hash_join(suppliers, JoinType::inner, line_supplier, supplier_key)
                  .value();
  auto one                       = Expression::literal_float64(1).value();
  NamedExpression kept_columns[] = {
    {"l_orderkey", joined.column(0).value()},
    {"n_name", joined.column(5).value()},
    {"volume", joined.column(2).value().mul(one.sub(joined.column(3).value()).value()).value()}};
  return joined.project(kept_columns).value();
}

/// @p orders probes a hash table of @p lines, as (o_custkey, o_orderdate, n_name, volume).
sirius::PlanNode q8_order_lines(const sirius::PlanNode& orders, const sirius::PlanNode& lines)
{
  using namespace sirius;
  std::size_t key[]              = {0};
  auto joined                    = orders.hash_join(lines, JoinType::inner, key, key).value();
  NamedExpression kept_columns[] = {{"o_custkey", joined.column(1).value()},
                                    {"o_orderdate", joined.column(2).value()},
                                    {"n_name", joined.column(4).value()},
                                    {"volume", joined.column(5).value()}};
  return joined.project(kept_columns).value();
}

/// @p customers probes a hash table of @p order_lines; the partial sums of the volume and of
/// the query's nation's part of it, by the year of the order: an Int64.
sirius::PlanNode q8_partial(const sirius::PlanNode& customers, const sirius::PlanNode& order_lines)
{
  using namespace sirius;
  std::size_t key[] = {0};
  auto joined       = customers.hash_join(order_lines, JoinType::inner, key, key).value();
  auto volume       = joined.column(4).value();
  auto of_nation    = joined.column(3)
                     .value()
                     .compare(Comparison::equal, Expression::literal_string("BRAZIL").value())
                     .value()
                     .case_(volume, Expression::literal_float64(0).value())
                     .value();
  NamedExpression columns[] = {{"volume", volume},
                               {"o_year", joined.column(2).value().year().value()},
                               {"nation_volume", of_nation}};
  std::size_t keys[]        = {1};
  Measure sums[]            = {{AggregateFunction::sum, 2, "nation_volume"},
                               {AggregateFunction::sum, 0, "volume"}};
  return joined.project(columns).value().aggregate(AggregatePhase::partial, keys, sums).value();
}

sirius::PlanNode q8_sorted(const sirius::PlanNode& rows)
{
  sirius::SortKey keys[] = {{0, false, true}};
  return rows.sort(keys).value();
}

/// The final sums over the partial states and the nation's share of the volume, by year.
sirius::PlanNode q8_final(const sirius::PlanNode& states)
{
  using namespace sirius;
  std::size_t keys[]      = {0};
  Measure sums[]          = {{AggregateFunction::sum, 1, "nation_volume"},
                             {AggregateFunction::sum, 2, "volume"}};
  auto totals             = states.aggregate(AggregatePhase::final, keys, sums).value();
  NamedExpression share[] = {
    {"o_year", totals.column(0).value()},
    {"mkt_share", totals.column(1).value().div(totals.column(2).value()).value()}};
  return q8_sorted(totals.project(share).value());
}

/// The query as the benchmark states it; the recorded plan is of a form with join hints.
std::vector<std::vector<duckdb::Value>> q8_expected()
{
  auto con  = cpu_connection();
  auto rows = rows_of(*con.Query(
    "SELECT o_year, sum(CASE WHEN nation = 'BRAZIL' THEN volume ELSE 0 END) / sum(volume) AS "
    "mkt_share FROM (SELECT extract(year FROM o_orderdate) AS o_year, "
    "l_extendedprice * (1 - l_discount) AS volume, n2.n_name AS nation FROM read_parquet('" +
    tpch().part() + "'), read_parquet('" + tpch().suppliers() + "'), read_parquet('" +
    tpch().lineitem() + "'), read_parquet('" + tpch().orders() + "'), read_parquet('" +
    tpch().customer() + "'), read_parquet('" + tpch().nation() + "') n1, read_parquet('" +
    tpch().nation() + "') n2, read_parquet('" + tpch().region() +
    "') WHERE p_partkey = l_partkey AND s_suppkey = l_suppkey AND l_orderkey = o_orderkey AND "
    "o_custkey = c_custkey AND c_nationkey = n1.n_nationkey AND n1.n_regionkey = r_regionkey AND "
    "r_name = 'AMERICA' AND s_nationkey = n2.n_nationkey AND "
    "o_orderdate BETWEEN DATE '1995-01-01' AND DATE '1996-12-31' AND "
    "p_type = 'ECONOMY ANODIZED STEEL') AS all_nations GROUP BY o_year ORDER BY o_year"));
  REQUIRE(rows.size() == 2);
  return rows;
}

// ---- Query 9: the profit on the parts of a color, by the supplier's nation and the year of the
// ---- order.

/// The orders, as (o_orderkey, o_orderdate).
sirius::PlanNode q9_orders(std::vector<sirius::ScanSplit> splits)
{
  using namespace sirius;
  Field columns[] = {{"o_orderkey", DataType::int64, true},
                     {"o_orderdate", DataType::date32, true}};
  auto scan =
    PlanNode::scan_parquet_splits("orders", splits, Schema::create(columns).value()).value();
  return scan.filter(scan.column(0).value().is_not_null().value()).value();
}

/// The keys of the parts of the query's color, as (p_partkey). The frontend states the two
/// conditions with the name's first at the scan of the inner join's build side, and with the
/// key's first (@p key_first) at the scan of the left semi join's.
sirius::PlanNode q9_part(std::vector<sirius::ScanSplit> splits, bool key_first)
{
  using namespace sirius;
  Field columns[] = {{"p_partkey", DataType::int64, true}, {"p_name", DataType::string, true}};
  auto scan =
    PlanNode::scan_parquet_splits("part", splits, Schema::create(columns).value()).value();
  auto key  = scan.column(0).value().is_not_null().value();
  auto name = scan.column(1).value().like("%green%").value();
  auto rows = scan.filter(key_first ? key.and_(name).value() : name.and_(key).value()).value();
  NamedExpression kept[] = {{"p_partkey", rows.column(0).value()}};
  return rows.project(kept).value();
}

/// lineitem, scanned by the join's own worker, probes a hash table of @p parts, as (l_orderkey,
/// l_partkey, l_suppkey, l_quantity, l_extendedprice, l_discount).
sirius::PlanNode q9_lineitem(std::vector<sirius::ScanSplit> splits, const sirius::PlanNode& parts)
{
  using namespace sirius;
  Field columns[] = {{"l_orderkey", DataType::int64, true},
                     {"l_partkey", DataType::int64, true},
                     {"l_suppkey", DataType::int64, true},
                     {"l_quantity", DataType::float64, true},
                     {"l_extendedprice", DataType::float64, true},
                     {"l_discount", DataType::float64, true}};
  auto scan =
    PlanNode::scan_parquet_splits("lineitem", splits, Schema::create(columns).value()).value();
  auto rows = scan
                .filter(scan.column(2)
                          .value()
                          .is_not_null()
                          .value()
                          .and_(scan.column(1).value().is_not_null().value())
                          .value())
                .value();
  std::size_t line_part[] = {1};
  std::size_t part_key[]  = {0};
  auto joined             = rows.hash_join(parts, JoinType::inner, line_part, part_key).value();
  NamedExpression lines[] = {{"l_orderkey", joined.column(0).value()},
                             {"l_partkey", joined.column(1).value()},
                             {"l_suppkey", joined.column(2).value()},
                             {"l_quantity", joined.column(3).value()},
                             {"l_extendedprice", joined.column(4).value()},
                             {"l_discount", joined.column(5).value()}};
  return joined.project(lines).value();
}

/// The suppliers, as (s_suppkey, s_nationkey).
sirius::PlanNode q9_supplier(std::vector<sirius::ScanSplit> splits)
{
  using namespace sirius;
  Field columns[] = {{"s_suppkey", DataType::int64, true}, {"s_nationkey", DataType::int32, true}};
  auto scan =
    PlanNode::scan_parquet_splits("supplier", splits, Schema::create(columns).value()).value();
  return scan
    .filter(scan.column(1)
              .value()
              .is_not_null()
              .value()
              .and_(scan.column(0).value().is_not_null().value())
              .value())
    .value();
}

/// partsupp, scanned by the join's own worker: a left semi join keeps the rows whose part key is
/// in @p parts, and they probe a hash table of @p suppliers, as (ps_partkey, ps_suppkey,
/// ps_supplycost, s_nationkey).
sirius::PlanNode q9_partsupp(std::vector<sirius::ScanSplit> splits,
                             const sirius::PlanNode& parts,
                             const sirius::PlanNode& suppliers)
{
  using namespace sirius;
  Field columns[] = {{"ps_partkey", DataType::int64, true},
                     {"ps_suppkey", DataType::int64, true},
                     {"ps_supplycost", DataType::float64, true}};
  auto scan =
    PlanNode::scan_parquet_splits("partsupp", splits, Schema::create(columns).value()).value();
  auto rows = scan
                .filter(scan.column(1)
                          .value()
                          .is_not_null()
                          .value()
                          .and_(scan.column(0).value().is_not_null().value())
                          .value())
                .value();
  std::size_t part_key[] = {0};
  auto of_parts          = rows.hash_join(parts, JoinType::left_semi, part_key, part_key).value();
  NamedExpression supplies[]    = {{"ps_partkey", of_parts.column(0).value()},
                                   {"ps_suppkey", of_parts.column(1).value()},
                                   {"ps_supplycost", of_parts.column(2).value()}};
  std::size_t supply_supplier[] = {1};
  std::size_t supplier_key[]    = {0};
  auto joined                   = of_parts.project(supplies)
                  .value()
                  .hash_join(suppliers, JoinType::inner, supply_supplier, supplier_key)
                  .value();
  NamedExpression kept_columns[] = {{"ps_partkey", joined.column(0).value()},
                                    {"ps_suppkey", joined.column(1).value()},
                                    {"ps_supplycost", joined.column(2).value()},
                                    {"s_nationkey", joined.column(4).value()}};
  return joined.project(kept_columns).value();
}

/// @p lines probes a hash table of @p supplies on two keys, the supplier key and the part key,
/// as (l_orderkey, s_nationkey, amount).
sirius::PlanNode q9_amounts(const sirius::PlanNode& lines, const sirius::PlanNode& supplies)
{
  using namespace sirius;
  std::size_t line_keys[]   = {2, 1};
  std::size_t supply_keys[] = {1, 0};
  auto joined = lines.hash_join(supplies, JoinType::inner, line_keys, supply_keys).value();
  auto one    = Expression::literal_float64(1).value();
  auto amount = joined.column(4)
                  .value()
                  .mul(one.sub(joined.column(5).value()).value())
                  .value()
                  .sub(joined.column(8).value().mul(joined.column(3).value()).value())
                  .value();
  NamedExpression kept_columns[] = {{"l_orderkey", joined.column(0).value()},
                                    {"s_nationkey", joined.column(9).value()},
                                    {"amount", amount}};
  return joined.project(kept_columns).value();
}

/// @p orders probes a hash table of @p amounts, and its rows one of @p nations; the partial sums
/// of the amount by the nation's name and the year of the order: an Int64.
sirius::PlanNode q9_partial(const sirius::PlanNode& orders,
                            const sirius::PlanNode& amounts,
                            const sirius::PlanNode& nations)
{
  using namespace sirius;
  std::size_t key[]             = {0};
  auto with_amount              = orders.hash_join(amounts, JoinType::inner, key, key).value();
  NamedExpression order_lines[] = {{"o_orderdate", with_amount.column(1).value()},
                                   {"s_nationkey", with_amount.column(3).value()},
                                   {"amount", with_amount.column(4).value()}};
  std::size_t supplier_nation[] = {1};
  auto joined                   = with_amount.project(order_lines)
                  .value()
                  .hash_join(nations, JoinType::inner, supplier_nation, key)
                  .value();
  NamedExpression columns[] = {{"amount", joined.column(2).value()},
                               {"nation", joined.column(4).value()},
                               {"o_year", joined.column(0).value().year().value()}};
  std::size_t keys[]        = {1, 2};
  Measure sum[]             = {{AggregateFunction::sum, 0, "sum_profit"}};
  return joined.project(columns).value().aggregate(AggregatePhase::partial, keys, sum).value();
}

/// By nation, NULLs first, and in each by year, the latest first and NULLs last, as the
/// frontend's sort is.
sirius::PlanNode q9_sorted(const sirius::PlanNode& rows)
{
  sirius::SortKey keys[] = {{0, false, true}, {1, true, false}};
  return rows.sort(keys).value();
}

/// The final sums over the partial states, by nation and year.
sirius::PlanNode q9_final(const sirius::PlanNode& states)
{
  using namespace sirius;
  std::size_t keys[] = {0, 1};
  Measure sum[]      = {{AggregateFunction::sum, 2, "sum_profit"}};
  return q9_sorted(states.aggregate(AggregatePhase::final, keys, sum).value());
}

/// The query as the benchmark states it; the recorded plan is of a form with join hints, and of
/// another color.
std::vector<std::vector<duckdb::Value>> q9_expected()
{
  auto con  = cpu_connection();
  auto rows = rows_of(*con.Query(
    "SELECT nation, o_year, sum(amount) AS sum_profit FROM (SELECT n_name AS nation, "
    "extract(year FROM o_orderdate) AS o_year, "
    "l_extendedprice * (1 - l_discount) - ps_supplycost * l_quantity AS amount FROM "
    "read_parquet('" +
    tpch().part() + "'), read_parquet('" + tpch().suppliers() + "'), read_parquet('" +
    tpch().lineitem() + "'), read_parquet('" + tpch().partsupp() + "'), read_parquet('" +
    tpch().orders() + "'), read_parquet('" + tpch().nation() +
    "') WHERE s_suppkey = l_suppkey AND ps_suppkey = l_suppkey AND ps_partkey = l_partkey AND "
    "p_partkey = l_partkey AND o_orderkey = l_orderkey AND s_nationkey = n_nationkey AND "
    "p_name LIKE '%green%') AS profit GROUP BY nation, o_year ORDER BY nation, o_year DESC"));
  REQUIRE(rows.size() == 175);
  return rows;
}

// ---- Query 10: the 20 customers with the largest revenue of returned items, of the orders of a
// ---- quarter.

constexpr std::int32_t kQ10FirstOrderdate = 8674;  // 1993-10-01
constexpr std::int32_t kQ10EndOrderdate   = 8766;  // 1994-01-01

/// The orders of the quarter, as (o_orderkey, o_custkey).
sirius::PlanNode q10_orders(std::vector<sirius::ScanSplit> splits)
{
  using namespace sirius;
  Field columns[] = {{"o_orderkey", DataType::int64, true},
                     {"o_custkey", DataType::int64, true},
                     {"o_orderdate", DataType::date32, true}};
  auto scan =
    PlanNode::scan_parquet_splits("orders", splits, Schema::create(columns).value()).value();
  auto date      = [](std::int32_t days) { return Expression::literal_date32(days).value(); };
  auto orderdate = scan.column(2).value();
  auto kept =
    scan.column(1)
      .value()
      .is_not_null()
      .value()
      .and_(orderdate.compare(Comparison::greater_equal, date(kQ10FirstOrderdate)).value())
      .value()
      .and_(orderdate.compare(Comparison::less, date(kQ10EndOrderdate)).value())
      .value()
      .and_(scan.column(0).value().is_not_null().value())
      .value();
  auto rows                      = scan.filter(kept).value();
  NamedExpression kept_columns[] = {{"o_orderkey", rows.column(0).value()},
                                    {"o_custkey", rows.column(1).value()}};
  return rows.project(kept_columns).value();
}

/// The returned rows of lineitem, scanned by the join's own worker, probe a hash table of
/// @p orders; the partial sum of the revenue by customer.
sirius::PlanNode q10_partial_revenue(std::vector<sirius::ScanSplit> splits,
                                     const sirius::PlanNode& orders)
{
  using namespace sirius;
  Field columns[] = {{"l_returnflag", DataType::string, true},
                     {"l_orderkey", DataType::int64, true},
                     {"l_extendedprice", DataType::float64, true},
                     {"l_discount", DataType::float64, true}};
  auto scan =
    PlanNode::scan_parquet_splits("lineitem", splits, Schema::create(columns).value()).value();
  auto kept = scan.column(0)
                .value()
                .compare(Comparison::equal, Expression::literal_string("R").value())
                .value()
                .and_(scan.column(1).value().is_not_null().value())
                .value();
  auto rows                      = scan.filter(kept).value();
  NamedExpression kept_columns[] = {{"l_orderkey", rows.column(1).value()},
                                    {"l_extendedprice", rows.column(2).value()},
                                    {"l_discount", rows.column(3).value()}};
  std::size_t key[]              = {0};
  auto joined =
    rows.project(kept_columns).value().hash_join(orders, JoinType::inner, key, key).value();
  auto one                    = Expression::literal_float64(1).value();
  NamedExpression projected[] = {
    {"o_custkey", joined.column(4).value()},
    {"revenue", joined.column(1).value().mul(one.sub(joined.column(2).value()).value()).value()}};
  Measure sum[] = {{AggregateFunction::sum, 1, "revenue"}};
  return joined.project(projected).value().aggregate(AggregatePhase::partial, key, sum).value();
}

/// The final sums over the partial states, as (o_custkey, revenue).
sirius::PlanNode q10_revenue(const sirius::PlanNode& states)
{
  using namespace sirius;
  std::size_t keys[] = {0};
  Measure sum[]      = {{AggregateFunction::sum, 1, "revenue"}};
  return states.aggregate(AggregatePhase::final, keys, sum).value();
}

/// The nations, as (n_nationkey, n_name); the key is an Int32.
sirius::PlanNode q10_nation(std::vector<sirius::ScanSplit> splits)
{
  using namespace sirius;
  Field columns[] = {{"n_nationkey", DataType::int32, true}, {"n_name", DataType::string, true}};
  auto scan =
    PlanNode::scan_parquet_splits("nation", splits, Schema::create(columns).value()).value();
  return scan.filter(scan.column(0).value().is_not_null().value()).value();
}

/// The first 20 rows by revenue, largest first, of rows that are (c_custkey, c_name, c_acctbal,
/// c_phone, n_name, c_address, c_comment, revenue).
sirius::PlanNode q10_first(const sirius::PlanNode& rows)
{
  sirius::SortKey keys[] = {{7, true}};
  return rows.top_n(20, keys).value();
}

/// customer, scanned by the join's own worker, probes a hash table of @p revenues, and its rows
/// one of @p nations; the partial sums by the query's 7 keys.
sirius::PlanNode q10_partial(std::vector<sirius::ScanSplit> splits,
                             const sirius::PlanNode& revenues,
                             const sirius::PlanNode& nations)
{
  using namespace sirius;
  Field columns[] = {{"c_custkey", DataType::int64, true},
                     {"c_name", DataType::string, true},
                     {"c_address", DataType::string, true},
                     {"c_nationkey", DataType::int32, true},
                     {"c_phone", DataType::string, true},
                     {"c_acctbal", DataType::float64, true},
                     {"c_comment", DataType::string, true}};
  auto scan =
    PlanNode::scan_parquet_splits("customer", splits, Schema::create(columns).value()).value();
  auto rows                  = scan.filter(scan.column(3).value().is_not_null().value()).value();
  std::size_t customer_key[] = {0};
  std::size_t revenue_key[]  = {0};
  auto with_revenue = rows.hash_join(revenues, JoinType::inner, customer_key, revenue_key).value();
  NamedExpression customers[]   = {{"c_custkey", with_revenue.column(0).value()},
                                   {"c_name", with_revenue.column(1).value()},
                                   {"c_address", with_revenue.column(2).value()},
                                   {"c_nationkey", with_revenue.column(3).value()},
                                   {"c_phone", with_revenue.column(4).value()},
                                   {"c_acctbal", with_revenue.column(5).value()},
                                   {"c_comment", with_revenue.column(6).value()},
                                   {"revenue", with_revenue.column(8).value()}};
  std::size_t customer_nation[] = {3};
  std::size_t nation_key[]      = {0};
  auto joined                   = with_revenue.project(customers)
                  .value()
                  .hash_join(nations, JoinType::inner, customer_nation, nation_key)
                  .value();
  NamedExpression kept_columns[] = {{"c_custkey", joined.column(0).value()},
                                    {"c_name", joined.column(1).value()},
                                    {"c_address", joined.column(2).value()},
                                    {"c_phone", joined.column(4).value()},
                                    {"c_acctbal", joined.column(5).value()},
                                    {"c_comment", joined.column(6).value()},
                                    {"revenue", joined.column(7).value()},
                                    {"n_name", joined.column(9).value()}};
  std::size_t keys[]             = {0, 1, 4, 3, 7, 2, 5};
  Measure sum[]                  = {{AggregateFunction::sum, 6, "revenue"}};
  return joined.project(kept_columns).value().aggregate(AggregatePhase::partial, keys, sum).value();
}

/// The final sums over the partial states, and the first 20 of them.
sirius::PlanNode q10_final(const sirius::PlanNode& states)
{
  using namespace sirius;
  std::size_t keys[] = {0, 1, 2, 3, 4, 5, 6};
  Measure sum[]      = {{AggregateFunction::sum, 7, "revenue"}};
  return q10_first(states.aggregate(AggregatePhase::final, keys, sum).value());
}

/// The first 20 of the workers' first rows, with the columns in the query's order.
sirius::PlanNode q10_result(const sirius::PlanNode& firsts)
{
  using namespace sirius;
  auto const first          = q10_first(firsts);
  NamedExpression columns[] = {{"c_custkey", first.column(0).value()},
                               {"c_name", first.column(1).value()},
                               {"revenue", first.column(7).value()},
                               {"c_acctbal", first.column(2).value()},
                               {"n_name", first.column(4).value()},
                               {"c_address", first.column(5).value()},
                               {"c_phone", first.column(3).value()},
                               {"c_comment", first.column(6).value()}};
  return first.project(columns).value();
}

/// The form of the query the recorded plan is of: the revenue by customer key, then joined to
/// customer and nation. The 21st row has another revenue, so the 20 are one set.
std::vector<std::vector<duckdb::Value>> q10_expected()
{
  auto con  = cpu_connection();
  auto rows = rows_of(*con.Query(
    "SELECT c_custkey, c_name, sum(rev) AS revenue, c_acctbal, n_name, c_address, c_phone, "
    "c_comment FROM read_parquet('" +
    tpch().customer() +
    "') JOIN (SELECT o_custkey, sum(l_extendedprice * (1 - l_discount)) AS rev FROM "
    "read_parquet('" +
    tpch().lineitem() + "') JOIN read_parquet('" + tpch().orders() +
    "') ON l_orderkey = o_orderkey WHERE o_orderdate >= DATE '1993-10-01' AND "
    "o_orderdate < DATE '1994-01-01' AND l_returnflag = 'R' GROUP BY o_custkey) "
    "ON c_custkey = o_custkey JOIN read_parquet('" +
    tpch().nation() +
    "') ON c_nationkey = n_nationkey GROUP BY c_custkey, c_name, c_acctbal, c_phone, n_name, "
    "c_address, c_comment ORDER BY revenue DESC LIMIT 21"));
  REQUIRE(rows.size() == 21);
  REQUIRE(rows[19][2].GetValue<double>() > rows[20][2].GetValue<double>());
  rows.pop_back();
  return rows;
}

// ---- Query 11: the parts of a nation's suppliers whose stock is worth more than a fraction of
// ---- all of the nation's stock, by value. The recorded plan's fraction, 0.00000001, is for
// ---- 10000 times the benchmark's data and keeps every part of the test's; this is the
// ---- benchmark's.

constexpr double kQ11Fraction = 0.0001;

/// The query's nation, as (n_nationkey, n_name): the key an Int32.
sirius::PlanNode q11_nation(std::vector<sirius::ScanSplit> splits)
{
  using namespace sirius;
  Field columns[] = {{"n_nationkey", DataType::int32, true}, {"n_name", DataType::string, true}};
  auto scan =
    PlanNode::scan_parquet_splits("nation", splits, Schema::create(columns).value()).value();
  return scan
    .filter(scan.column(1)
              .value()
              .compare(Comparison::equal, Expression::literal_string("GERMANY").value())
              .value())
    .value();
}

/// The keys of the nation's suppliers, as (s_suppkey): supplier, scanned by the join's own
/// worker, probes a hash table of @p nation, whose key the join builds runtime filter @p filter
/// of for the scan.
sirius::PlanNode q11_supplier(std::vector<sirius::ScanSplit> splits,
                              const sirius::PlanNode& nation,
                              std::uint32_t filter)
{
  using namespace sirius;
  Field columns[] = {{"s_suppkey", DataType::int64, true}, {"s_nationkey", DataType::int32, true}};
  RuntimeFilter applied[] = {{filter, 1, FilterWait::build}};
  auto scan =
    PlanNode::scan_parquet_splits("supplier", splits, Schema::create(columns).value(), applied)
      .value();
  auto rows                     = scan.filter(scan.column(0).value().is_not_null().value()).value();
  std::size_t supplier_nation[] = {1};
  std::size_t key[]             = {0};
  RuntimeFilter built[]         = {{filter, 0}};
  auto joined =
    rows.hash_join(nation, JoinType::inner, supplier_nation, key, {.filters = built}).value();
  NamedExpression supplier[] = {{"s_suppkey", joined.column(0).value()}};
  return joined.project(supplier).value();
}

/// The partial sum of the value of the stock of @p suppliers, a cost times an Int32 quantity
/// cast to a Float64: by part, as (ps_partkey, value), or of all of it, as (total). partsupp,
/// scanned by the join's own worker under runtime filter @p filter of the supplier key, probes
/// a hash table of the suppliers.
sirius::PlanNode q11_partial(std::vector<sirius::ScanSplit> splits,
                             const sirius::PlanNode& suppliers,
                             std::uint32_t filter,
                             bool by_part)
{
  using namespace sirius;
  Field columns[]         = {{"ps_suppkey", DataType::int64, true},
                             {"ps_availqty", DataType::int32, true},
                             {"ps_supplycost", DataType::float64, true},
                             {"ps_partkey", DataType::int64, true}};
  RuntimeFilter applied[] = {{filter, 0, FilterWait::build}};
  auto scan =
    PlanNode::scan_parquet_splits("partsupp",
                                  splits,
                                  Schema::create(std::span(columns).first(by_part ? 4 : 3)).value(),
                                  applied)
      .value();
  auto rows             = scan.filter(scan.column(0).value().is_not_null().value()).value();
  std::size_t key[]     = {0};
  RuntimeFilter built[] = {{filter, 0}};
  auto joined = rows.hash_join(suppliers, JoinType::inner, key, key, {.filters = built}).value();
  auto const value =
    joined.column(2).value().mul(joined.column(1).value().cast(DataType::float64).value()).value();
  if (!by_part) {
    NamedExpression stock[] = {{"value", value}};
    Measure sum[]           = {{AggregateFunction::sum, 0, "total"}};
    return joined.project(stock).value().aggregate(AggregatePhase::partial, {}, sum).value();
  }
  NamedExpression stock[] = {{"ps_partkey", joined.column(3).value()}, {"value", value}};
  std::size_t keys[]      = {0};
  Measure sum[]           = {{AggregateFunction::sum, 1, "value"}};
  return joined.project(stock).value().aggregate(AggregatePhase::partial, keys, sum).value();
}

/// The value above which a part counts, as one row of (least): the final sum of @p states,
/// (total), times the query's fraction.
sirius::PlanNode q11_least(const sirius::PlanNode& states)
{
  using namespace sirius;
  Measure sum[]           = {{AggregateFunction::sum, 0, "total"}};
  auto total              = states.aggregate(AggregatePhase::final, {}, sum).value();
  NamedExpression least[] = {
    {"least",
     total.column(0).value().mul(Expression::literal_float64(kQ11Fraction).value()).value()}};
  return total.project(least).value();
}

/// Rows of (ps_partkey, value) by value, the largest first.
sirius::PlanNode q11_sorted(const sirius::PlanNode& rows)
{
  sirius::SortKey keys[] = {{1, true, false}};
  return rows.sort(keys).value();
}

/// The parts whose value is above the least, sorted: the final sums of @p states, (ps_partkey,
/// value), each paired with the one row of @p least by a nested-loop join, whose condition is a
/// filter over the pairs.
sirius::PlanNode q11_valued(const sirius::PlanNode& states, const sirius::PlanNode& least)
{
  using namespace sirius;
  std::size_t keys[] = {0};
  Measure sum[]      = {{AggregateFunction::sum, 1, "value"}};
  auto pairs =
    states.aggregate(AggregatePhase::final, keys, sum).value().nested_loop_join(least).value();
  auto kept =
    pairs
      .filter(pairs.column(1).value().compare(Comparison::greater, pairs.column(2).value()).value())
      .value();
  NamedExpression row[] = {{"ps_partkey", kept.column(0).value()},
                           {"value", kept.column(1).value()}};
  return q11_sorted(kept.project(row).value());
}

/// The query as the benchmark states it. No two parts have one value, so the order of the rows
/// is one.
std::vector<std::vector<duckdb::Value>> q11_expected()
{
  auto con         = cpu_connection();
  auto const stock = " FROM read_parquet('" + tpch().partsupp() + "'), read_parquet('" +
                     tpch().suppliers() + "'), read_parquet('" + tpch().nation() +
                     "') WHERE ps_suppkey = s_suppkey AND s_nationkey = n_nationkey AND "
                     "n_name = 'GERMANY'";
  auto rows =
    rows_of(*con.Query("SELECT ps_partkey, sum(ps_supplycost * ps_availqty) AS value" + stock +
                       " GROUP BY ps_partkey HAVING sum(ps_supplycost * ps_availqty) > "
                       "(SELECT sum(ps_supplycost * ps_availqty) * 0.0001" +
                       stock + ") ORDER BY value DESC"));
  REQUIRE(rows.size() == 2541);
  return rows;
}

// ---- Query 12: lineitem joined to orders, two conditional counts by l_shipmode.

sirius::PlanNode q12_orders(std::vector<sirius::ScanSplit> splits)
{
  using namespace sirius;
  Field columns[] = {{"o_orderkey", DataType::int64, true},
                     {"o_orderpriority", DataType::string, true}};
  return PlanNode::scan_parquet_splits("orders", splits, Schema::create(columns).value()).value();
}

/// The lineitem rows of query 12, as (l_orderkey, l_shipmode).
sirius::PlanNode q12_lineitem(std::vector<sirius::ScanSplit> splits)
{
  using namespace sirius;
  Field columns[] = {{"l_orderkey", DataType::int64, true},
                     {"l_shipmode", DataType::string, true},
                     {"l_shipdate", DataType::date32, true},
                     {"l_commitdate", DataType::date32, true},
                     {"l_receiptdate", DataType::date32, true}};
  auto scan =
    PlanNode::scan_parquet_splits("lineitem", splits, Schema::create(columns).value()).value();
  auto column = [&](std::size_t index) { return scan.column(index).value(); };
  auto text   = [](std::string_view value) { return Expression::literal_string(value).value(); };
  auto date   = [](std::int32_t days) { return Expression::literal_date32(days).value(); };
  auto kept   = column(1)
                .compare(Comparison::equal, text("MAIL"))
                .value()
                .or_(column(1).compare(Comparison::equal, text("SHIP")).value())
                .value()
                .and_(column(3).compare(Comparison::less, column(4)).value())
                .value()
                .and_(column(2).compare(Comparison::less, column(3)).value())
                .value()
                .and_(column(4).compare(Comparison::greater_equal, date(k1994)).value())
                .value()
                .and_(column(4).compare(Comparison::less, date(k1995)).value())
                .value();
  auto rows                      = scan.filter(kept).value();
  NamedExpression kept_columns[] = {{"l_orderkey", rows.column(0).value()},
                                    {"l_shipmode", rows.column(1).value()}};
  return rows.project(kept_columns).value();
}

/// orders probes a hash table of the filtered lineitem, as the frontend planned it, and each
/// joined row adds to one of two counts of its ship mode.
sirius::PlanNode q12_partial(const sirius::PlanNode& orders, const sirius::PlanNode& lineitem)
{
  using namespace sirius;
  std::size_t order_key[] = {0};
  std::size_t line_key[]  = {0};
  auto joined   = orders.hash_join(lineitem, JoinType::inner, order_key, line_key).value();
  auto text     = [](std::string_view value) { return Expression::literal_string(value).value(); };
  auto priority = joined.column(1).value();
  auto high     = priority.compare(Comparison::equal, text("1-URGENT"))
                .value()
                .or_(priority.compare(Comparison::equal, text("2-HIGH")).value())
                .value();
  auto low = priority.compare(Comparison::not_equal, text("1-URGENT"))
               .value()
               .and_(priority.compare(Comparison::not_equal, text("2-HIGH")).value())
               .value();
  auto one                  = Expression::literal_int64(1).value();
  auto zero                 = Expression::literal_int64(0).value();
  NamedExpression columns[] = {{"l_shipmode", joined.column(3).value()},
                               {"high_line", high.case_(one, zero).value()},
                               {"low_line", low.case_(one, zero).value()}};
  std::size_t keys[]        = {0};
  Measure measures[]        = {{AggregateFunction::sum, 1, "high_line_count"},
                               {AggregateFunction::sum, 2, "low_line_count"}};
  return joined.project(columns).value().aggregate(AggregatePhase::partial, keys, measures).value();
}

sirius::PlanNode q12_final(const sirius::PlanNode& states)
{
  using namespace sirius;
  std::size_t keys[] = {0};
  Measure measures[] = {{AggregateFunction::sum, 1, "high_line_count"},
                        {AggregateFunction::sum, 2, "low_line_count"}};
  return states.aggregate(AggregatePhase::final, keys, measures).value();
}

sirius::PlanNode q12_sorted(const sirius::PlanNode& rows)
{
  sirius::SortKey keys[] = {{0}};
  return rows.sort(keys).value();
}

std::vector<std::vector<duckdb::Value>> q12_expected()
{
  auto con = cpu_connection();
  return rows_of(*con.Query(
    "SELECT l_shipmode, "
    "sum(CASE WHEN o_orderpriority = '1-URGENT' OR o_orderpriority = '2-HIGH' THEN 1 ELSE 0 END), "
    "sum(CASE WHEN o_orderpriority <> '1-URGENT' AND o_orderpriority <> '2-HIGH' THEN 1 ELSE 0 "
    "END) FROM read_parquet('" +
    tpch().orders() + "'), read_parquet('" + tpch().lineitem() +
    "') WHERE o_orderkey = l_orderkey AND l_shipmode IN ('MAIL', 'SHIP') AND "
    "l_commitdate < l_receiptdate AND l_shipdate < l_commitdate AND "
    "l_receiptdate >= DATE '1994-01-01' AND l_receiptdate < DATE '1995-01-01' "
    "GROUP BY l_shipmode ORDER BY l_shipmode"));
}

// ---- Query 13: the customers by the number of their orders that no special request is on.

sirius::PlanNode q13_customer(std::vector<sirius::ScanSplit> splits)
{
  using namespace sirius;
  Field columns[] = {{"c_custkey", DataType::int64, true}};
  return PlanNode::scan_parquet_splits("customer", splits, Schema::create(columns).value()).value();
}

/// The partial count of the orders by customer: each worker scans the orders whose comment is
/// not LIKE the pattern, a NOT of a LIKE.
sirius::PlanNode q13_partial_orders(std::vector<sirius::ScanSplit> splits)
{
  using namespace sirius;
  Field columns[] = {{"o_comment", DataType::string, true},
                     {"o_orderkey", DataType::int64, true},
                     {"o_custkey", DataType::int64, true}};
  auto scan =
    PlanNode::scan_parquet_splits("orders", splits, Schema::create(columns).value()).value();
  auto rows =
    scan.filter(scan.column(0).value().like("%special%requests%").value().not_().value()).value();
  NamedExpression order[] = {{"o_orderkey", rows.column(1).value()},
                             {"o_custkey", rows.column(2).value()}};
  std::size_t key[]       = {1};
  Measure count[]         = {{AggregateFunction::count, 0, "orders"}};
  return rows.project(order).value().aggregate(AggregatePhase::partial, key, count).value();
}

/// The customers probe a hash table of the final counts in a left outer join, so a customer
/// without such an order has a NULL count, which a CASE on IS NULL makes 0. Its sum by customer,
/// in one phase, is the customer's count; the partial count of the customers by it.
sirius::PlanNode q13_partial(const sirius::PlanNode& customers, const sirius::PlanNode& states)
{
  using namespace sirius;
  std::size_t key[]         = {0};
  Measure merged[]          = {{AggregateFunction::count_star, 1, "orders"}};
  auto const counts         = states.aggregate(AggregatePhase::final, key, merged).value();
  auto const joined         = customers.hash_join(counts, JoinType::left, key, key).value();
  auto const orders         = joined.column(2).value();
  NamedExpression counted[] = {
    {"c_custkey", joined.column(0).value()},
    {"orders",
     orders.is_null().value().case_(Expression::literal_int64(0).value(), orders).value()}};
  Measure sum[] = {{AggregateFunction::sum, 1, "c_count"}};
  auto const by_customer =
    joined.project(counted).value().aggregate(AggregatePhase::single, key, sum).value();
  NamedExpression c_count[] = {{"c_count", by_customer.column(1).value()}};
  Measure customers_of[]    = {{AggregateFunction::count_star, 0, "custdist"}};
  return by_customer.project(c_count)
    .value()
    .aggregate(AggregatePhase::partial, key, customers_of)
    .value();
}

sirius::PlanNode q13_sorted(const sirius::PlanNode& rows)
{
  sirius::SortKey keys[] = {{1, true}, {0, true}};
  return rows.sort(keys).value();
}

/// The final counts over the partial states, the largest first.
sirius::PlanNode q13_final(const sirius::PlanNode& states)
{
  using namespace sirius;
  std::size_t key[] = {0};
  Measure count[]   = {{AggregateFunction::count_star, 1, "custdist"}};
  return q13_sorted(states.aggregate(AggregatePhase::final, key, count).value());
}

std::vector<std::vector<duckdb::Value>> q13_expected()
{
  auto con = cpu_connection();
  return rows_of(*con.Query(
    "SELECT c_count, count(*) AS custdist FROM (SELECT c_custkey, count(o_orderkey) AS c_count "
    "FROM read_parquet('" +
    tpch().customer() + "') LEFT OUTER JOIN read_parquet('" + tpch().orders() +
    "') ON c_custkey = o_custkey AND o_comment NOT LIKE '%special%requests%' "
    "GROUP BY c_custkey) GROUP BY c_count ORDER BY custdist DESC, c_count DESC"));
}

// ---- Query 14: lineitem joined to part, the share of promotional parts in a month's revenue.

constexpr std::int32_t kQ14FirstShipdate = 9374;  // 1995-09-01
constexpr std::int32_t kQ14EndShipdate   = 9404;  // 1995-10-01

/// The lineitem rows of query 14, as (l_partkey, l_extendedprice, l_discount).
sirius::PlanNode q14_lineitem(std::vector<sirius::ScanSplit> splits)
{
  using namespace sirius;
  Field columns[] = {{"l_partkey", DataType::int64, true},
                     {"l_extendedprice", DataType::float64, true},
                     {"l_discount", DataType::float64, true},
                     {"l_shipdate", DataType::date32, true}};
  auto scan =
    PlanNode::scan_parquet_splits("lineitem", splits, Schema::create(columns).value()).value();
  auto date     = [](std::int32_t days) { return Expression::literal_date32(days).value(); };
  auto shipdate = scan.column(3).value();
  auto kept     = shipdate.compare(Comparison::greater_equal, date(kQ14FirstShipdate))
                .value()
                .and_(shipdate.compare(Comparison::less, date(kQ14EndShipdate)).value())
                .value();
  auto rows                      = scan.filter(kept).value();
  NamedExpression kept_columns[] = {{"l_partkey", rows.column(0).value()},
                                    {"l_extendedprice", rows.column(1).value()},
                                    {"l_discount", rows.column(2).value()}};
  return rows.project(kept_columns).value();
}

/// The part rows of query 14, as (p_partkey, p_type). The frontend filters the join key's NULLs
/// out at the scan.
sirius::PlanNode q14_part(std::vector<sirius::ScanSplit> splits)
{
  using namespace sirius;
  Field columns[] = {{"p_partkey", DataType::int64, true}, {"p_type", DataType::string, true}};
  auto scan =
    PlanNode::scan_parquet_splits("part", splits, Schema::create(columns).value()).value();
  return scan.filter(scan.column(0).value().is_not_null().value()).value();
}

/// lineitem probes a hash table of part, as the frontend planned it, and each joined row adds
/// its revenue to the total and, if its part is promotional, to the promotional sum.
sirius::PlanNode q14_partial(const sirius::PlanNode& lineitem, const sirius::PlanNode& part)
{
  using namespace sirius;
  std::size_t line_key[] = {0};
  std::size_t part_key[] = {0};
  auto joined            = lineitem.hash_join(part, JoinType::inner, line_key, part_key).value();
  auto number            = [](double value) { return Expression::literal_float64(value).value(); };
  auto revenue =
    joined.column(1).value().mul(number(1).sub(joined.column(2).value()).value()).value();
  auto promo = joined.column(4).value().like("PROMO%").value().case_(revenue, number(0)).value();
  NamedExpression columns[] = {{"promo", promo}, {"revenue", revenue}};
  Measure sums[] = {{AggregateFunction::sum, 0, "promo"}, {AggregateFunction::sum, 1, "revenue"}};
  return joined.project(columns).value().aggregate(AggregatePhase::partial, {}, sums).value();
}

/// The final sums over the partial states, and the promotional share of the total in percent.
sirius::PlanNode q14_final(const sirius::PlanNode& states)
{
  using namespace sirius;
  Measure sums[] = {{AggregateFunction::sum, 0, "promo"}, {AggregateFunction::sum, 1, "revenue"}};
  auto totals    = states.aggregate(AggregatePhase::final, {}, sums).value();
  NamedExpression share[] = {{"promo_revenue",
                              Expression::literal_float64(100)
                                .value()
                                .mul(totals.column(0).value())
                                .value()
                                .div(totals.column(1).value())
                                .value()}};
  return totals.project(share).value();
}

double q14_expected()
{
  auto con    = cpu_connection();
  auto result = con.Query(
    "SELECT 100.00 * sum(CASE WHEN p_type LIKE 'PROMO%' THEN l_extendedprice * (1 - l_discount) "
    "ELSE 0 END) / sum(l_extendedprice * (1 - l_discount)) FROM read_parquet('" +
    tpch().lineitem() + "'), read_parquet('" + tpch().part() +
    "') WHERE l_partkey = p_partkey AND l_shipdate >= DATE '1995-09-01' AND "
    "l_shipdate < DATE '1995-10-01'");
  return rows_of(*result).at(0).at(0).GetValue<double>();
}

// ---- Query 15: the supplier with the largest revenue of a quarter.

constexpr std::int32_t kQ15FirstShipdate = 9496;  // 1996-01-01
constexpr std::int32_t kQ15EndShipdate   = 9587;  // 1996-04-01

/// What every scan worker of query 15 computes: the partial sum of the revenue by supplier, of
/// its share of lineitem.
sirius::PlanNode q15_partial(std::vector<sirius::ScanSplit> splits)
{
  using namespace sirius;
  Field columns[] = {{"l_suppkey", DataType::int64, true},
                     {"l_extendedprice", DataType::float64, true},
                     {"l_discount", DataType::float64, true},
                     {"l_shipdate", DataType::date32, true}};
  auto scan =
    PlanNode::scan_parquet_splits("lineitem", splits, Schema::create(columns).value()).value();
  auto date     = [](std::int32_t days) { return Expression::literal_date32(days).value(); };
  auto shipdate = scan.column(3).value();
  auto kept     = shipdate.compare(Comparison::greater_equal, date(kQ15FirstShipdate))
                .value()
                .and_(shipdate.compare(Comparison::less, date(kQ15EndShipdate)).value())
                .value();
  auto rows                 = scan.filter(kept).value();
  auto one                  = Expression::literal_float64(1).value();
  NamedExpression revenue[] = {
    {"l_suppkey", rows.column(0).value()},
    {"revenue", rows.column(1).value().mul(one.sub(rows.column(2).value()).value()).value()}};
  std::size_t keys[] = {0};
  Measure sum[]      = {{AggregateFunction::sum, 1, "total_revenue"}};
  return rows.project(revenue).value().aggregate(AggregatePhase::partial, keys, sum).value();
}

/// The row with the largest revenue of rows that are (l_suppkey, total_revenue).
sirius::PlanNode q15_first(const sirius::PlanNode& rows)
{
  sirius::SortKey keys[] = {{1, true}};
  return rows.top_n(1, keys).value();
}

/// The final sums over the partial states, and the largest of them.
sirius::PlanNode q15_final(const sirius::PlanNode& states)
{
  using namespace sirius;
  std::size_t keys[] = {0};
  Measure sum[]      = {{AggregateFunction::sum, 1, "total_revenue"}};
  return q15_first(states.aggregate(AggregatePhase::final, keys, sum).value());
}

/// The largest of the workers' largest sums. The frontend filters the join key's NULLs out
/// above it.
sirius::PlanNode q15_largest(const sirius::PlanNode& firsts)
{
  auto const first = q15_first(firsts);
  return first.filter(first.column(0).value().is_not_null().value()).value();
}

sirius::PlanNode q15_sorted(const sirius::PlanNode& rows)
{
  sirius::SortKey keys[] = {{0, false, true}};
  return rows.sort(keys).value();
}

/// supplier, scanned by the join's own worker, probes a hash table of the one largest sum, as
/// (s_suppkey, s_name, s_address, s_phone, total_revenue) in key order.
sirius::PlanNode q15_supplier(std::vector<sirius::ScanSplit> splits,
                              const sirius::PlanNode& largest)
{
  using namespace sirius;
  Field columns[] = {{"s_suppkey", DataType::int64, true},
                     {"s_name", DataType::string, true},
                     {"s_address", DataType::string, true},
                     {"s_phone", DataType::string, true}};
  auto scan =
    PlanNode::scan_parquet_splits("supplier", splits, Schema::create(columns).value()).value();
  auto rows         = scan.filter(scan.column(0).value().is_not_null().value()).value();
  std::size_t key[] = {0};
  auto joined       = rows.hash_join(largest, JoinType::inner, key, key).value();
  NamedExpression kept_columns[] = {{"s_suppkey", joined.column(0).value()},
                                    {"s_name", joined.column(1).value()},
                                    {"s_address", joined.column(2).value()},
                                    {"s_phone", joined.column(3).value()},
                                    {"total_revenue", joined.column(5).value()}};
  return q15_sorted(joined.project(kept_columns).value());
}

/// The form of the query the recorded plan is of: the one supplier with the largest revenue.
std::vector<std::vector<duckdb::Value>> q15_expected()
{
  auto con = cpu_connection();
  return rows_of(*con.Query(
    "SELECT s_suppkey, s_name, s_address, s_phone, total_revenue FROM read_parquet('" +
    tpch().suppliers() +
    "') JOIN (SELECT l_suppkey AS supplier_no, sum(l_extendedprice * (1 - l_discount)) AS "
    "total_revenue FROM read_parquet('" +
    tpch().lineitem() +
    "') WHERE l_shipdate >= DATE '1996-01-01' AND l_shipdate < DATE '1996-04-01' "
    "GROUP BY l_suppkey ORDER BY total_revenue DESC LIMIT 1) ON s_suppkey = supplier_no "
    "ORDER BY s_suppkey"));
}

// ---- Query 16: the number of suppliers without a complaint that supply the parts of some
// ---- sizes, by brand, type and size. The constants are those of the recorded plan.

constexpr std::uint32_t kSuppliedPartFilter = 0;

/// The parts of query 16, as (p_partkey, p_brand, p_type, p_size): not of one brand, their type
/// NOT LIKE a pattern, and their size, an Int32, one of 8.
sirius::PlanNode q16_part(std::vector<sirius::ScanSplit> splits)
{
  using namespace sirius;
  Field columns[] = {{"p_partkey", DataType::int64, true},
                     {"p_brand", DataType::string, true},
                     {"p_type", DataType::string, true},
                     {"p_size", DataType::int32, true}};
  auto scan =
    PlanNode::scan_parquet_splits("part", splits, Schema::create(columns).value()).value();
  std::optional<Expression> sizes;
  for (std::int32_t size : {38, 2, 8, 31, 44, 5, 14, 24}) {
    auto const equal = scan.column(3)
                         .value()
                         .compare(Comparison::equal, Expression::literal_int32(size).value())
                         .value();
    sizes = sizes ? sizes->or_(equal).value() : equal;
  }
  return scan
    .filter(scan.column(1)
              .value()
              .compare(Comparison::not_equal, Expression::literal_string("Brand#21").value())
              .value()
              .and_(scan.column(2).value().like("MEDIUM PLATED%").value().not_().value())
              .value()
              .and_(*sizes)
              .value())
    .value();
}

/// The keys of the suppliers with a complaint, as (s_suppkey).
sirius::PlanNode q16_complaints(std::vector<sirius::ScanSplit> splits)
{
  using namespace sirius;
  Field columns[] = {{"s_comment", DataType::string, true}, {"s_suppkey", DataType::int64, true}};
  auto scan =
    PlanNode::scan_parquet_splits("supplier", splits, Schema::create(columns).value()).value();
  auto rows = scan.filter(scan.column(0).value().like("%Customer%Complaints%").value()).value();
  NamedExpression key[] = {{"s_suppkey", rows.column(1).value()}};
  return rows.project(key).value();
}

/// The distinct (ps_suppkey, p_brand, p_type, p_size) of one worker's rows, as a partial
/// aggregate without measures: partsupp, scanned by the join's own worker under a runtime
/// filter of the part key, probes a hash table of @p parts, and its rows are cut to the
/// suppliers that are NOT IN @p complaints by a null-aware left anti join.
sirius::PlanNode q16_partial(std::vector<sirius::ScanSplit> splits,
                             const sirius::PlanNode& parts,
                             const sirius::PlanNode& complaints)
{
  using namespace sirius;
  Field columns[] = {{"ps_partkey", DataType::int64, true}, {"ps_suppkey", DataType::int64, true}};
  RuntimeFilter applied[] = {{kSuppliedPartFilter, 0, FilterWait::build}};
  auto scan =
    PlanNode::scan_parquet_splits("partsupp", splits, Schema::create(columns).value(), applied)
      .value();
  auto rows             = scan.filter(scan.column(0).value().is_not_null().value()).value();
  std::size_t key[]     = {0};
  RuntimeFilter built[] = {{kSuppliedPartFilter, 0}};
  auto joined = rows.hash_join(parts, JoinType::inner, key, key, {.filters = built}).value();
  NamedExpression supply[] = {{"ps_suppkey", joined.column(1).value()},
                              {"p_brand", joined.column(3).value()},
                              {"p_type", joined.column(4).value()},
                              {"p_size", joined.column(5).value()}};
  auto kept                = joined.project(supply)
                .value()
                .hash_join(complaints, JoinType::null_aware_left_anti, key, key)
                .value();
  NamedExpression row[] = {{"ps_suppkey", kept.column(0).value()},
                           {"p_brand", kept.column(1).value()},
                           {"p_type", kept.column(2).value()},
                           {"p_size", kept.column(3).value()}};
  std::size_t keys[]    = {0, 1, 2, 3};
  return kept.project(row).value().aggregate(AggregatePhase::partial, keys, {}).value();
}

/// Rows of (p_brand, p_type, p_size, supplier_cnt) by the count, the largest first, and the
/// three keys, NULLs first, as the frontend's order is.
sirius::PlanNode q16_sorted(const sirius::PlanNode& rows)
{
  sirius::SortKey keys[] = {{3, true, false}, {0, false, true}, {1, false, true}, {2, false, true}};
  return rows.sort(keys).value();
}

/// The number of suppliers by brand, type and size, sorted: the distinct keys of @p states, as
/// a final aggregate without measures, under a one-phase count of the supplier key.
sirius::PlanNode q16_counts(const sirius::PlanNode& states)
{
  using namespace sirius;
  std::size_t all[]  = {0, 1, 2, 3};
  std::size_t keys[] = {1, 2, 3};
  Measure count[]    = {{AggregateFunction::count, 0, "supplier_cnt"}};
  return q16_sorted(states.aggregate(AggregatePhase::final, all, {})
                      .value()
                      .aggregate(AggregatePhase::single, keys, count)
                      .value());
}

/// The query as the benchmark states it, with the constants of the recorded plan. The keys
/// after the count make the order of the rows one.
std::vector<std::vector<duckdb::Value>> q16_expected()
{
  auto con  = cpu_connection();
  auto rows = rows_of(*con.Query(
    "SELECT p_brand, p_type, p_size, count(DISTINCT ps_suppkey) AS supplier_cnt FROM "
    "read_parquet('" +
    tpch().partsupp() + "'), read_parquet('" + tpch().part() +
    "') WHERE p_partkey = ps_partkey AND p_brand <> 'Brand#21' AND "
    "p_type NOT LIKE 'MEDIUM PLATED%' AND p_size IN (38, 2, 8, 31, 44, 5, 14, 24) AND "
    "ps_suppkey NOT IN (SELECT s_suppkey FROM read_parquet('" +
    tpch().suppliers() +
    "') WHERE s_comment LIKE '%Customer%Complaints%') "
    "GROUP BY p_brand, p_type, p_size ORDER BY supplier_cnt DESC, p_brand, p_type, p_size"));
  REQUIRE(rows.size() == 2797);
  return rows;
}

// ---- Query 17: a seventh of the price of the lines of a brand's parts in one container whose
// ---- quantity is less than a fifth of their part's average.

/// The keys of the parts of query 17. The frontend filters the key's NULLs out at the scan of
/// the left semi join's build side (@p keys_present), and not of the inner join's.
sirius::PlanNode q17_part(std::vector<sirius::ScanSplit> splits, bool keys_present)
{
  using namespace sirius;
  Field columns[] = {{"p_partkey", DataType::int64, true},
                     {"p_brand", DataType::string, true},
                     {"p_container", DataType::string, true}};
  auto scan =
    PlanNode::scan_parquet_splits("part", splits, Schema::create(columns).value()).value();
  auto text = [](std::string_view value) { return Expression::literal_string(value).value(); };
  auto kept = scan.column(1)
                .value()
                .compare(Comparison::equal, text("Brand#23"))
                .value()
                .and_(scan.column(2).value().compare(Comparison::equal, text("MED BOX")).value())
                .value();
  if (keys_present) { kept = scan.column(0).value().is_not_null().value().and_(kept).value(); }
  auto rows             = scan.filter(kept).value();
  NamedExpression key[] = {{"p_partkey", rows.column(0).value()}};
  return rows.project(key).value();
}

/// The lines of the parts of query 17, as (l_partkey, l_quantity, l_extendedprice): each worker
/// scans lineitem, which probes a hash table of the part keys, @p parts.
sirius::PlanNode q17_lineitem(std::vector<sirius::ScanSplit> splits, const sirius::PlanNode& parts)
{
  using namespace sirius;
  Field columns[] = {{"l_partkey", DataType::int64, true},
                     {"l_quantity", DataType::float64, true},
                     {"l_extendedprice", DataType::float64, true}};
  auto scan =
    PlanNode::scan_parquet_splits("lineitem", splits, Schema::create(columns).value()).value();
  auto rows              = scan.filter(scan.column(0).value().is_not_null().value()).value();
  std::size_t key[]      = {0};
  auto joined            = rows.hash_join(parts, JoinType::inner, key, key).value();
  NamedExpression line[] = {{"l_partkey", joined.column(0).value()},
                            {"l_quantity", joined.column(1).value()},
                            {"l_extendedprice", joined.column(2).value()}};
  return joined.project(line).value();
}

/// The partial average quantity by part of the lines of the parts of query 17: each worker scans
/// lineitem again, and a left semi join keeps the lines whose part key is in @p parts.
sirius::PlanNode q17_partial_averages(std::vector<sirius::ScanSplit> splits,
                                      const sirius::PlanNode& parts)
{
  using namespace sirius;
  Field columns[] = {{"l_partkey", DataType::int64, true}, {"l_quantity", DataType::float64, true}};
  auto scan =
    PlanNode::scan_parquet_splits("lineitem", splits, Schema::create(columns).value()).value();
  auto rows              = scan.filter(scan.column(0).value().is_not_null().value()).value();
  std::size_t key[]      = {0};
  auto joined            = rows.hash_join(parts, JoinType::left_semi, key, key).value();
  NamedExpression line[] = {{"l_partkey", joined.column(0).value()},
                            {"l_quantity", joined.column(1).value()}};
  Measure average[]      = {{AggregateFunction::avg, 1, "avg_quantity"}};
  return joined.project(line).value().aggregate(AggregatePhase::partial, key, average).value();
}

/// The lines (l_partkey, l_quantity, l_extendedprice) probe a hash table of the final averages,
/// as (partkey, threshold), a fifth of each part's average. The join's condition beyond the part
/// key, the quantity under the threshold, is a filter over the joined rows; each row it keeps
/// adds its price to the sum.
sirius::PlanNode q17_partial(const sirius::PlanNode& lines, const sirius::PlanNode& averages)
{
  using namespace sirius;
  std::size_t key[]            = {0};
  Measure average[]            = {{AggregateFunction::avg, 1, "avg_quantity"}};
  auto final_averages          = averages.aggregate(AggregatePhase::final, key, average).value();
  NamedExpression thresholds[] = {
    {"partkey", final_averages.column(0).value()},
    {"threshold",
     Expression::literal_float64(0.2).value().mul(final_averages.column(1).value()).value()}};
  auto joined =
    lines.hash_join(final_averages.project(thresholds).value(), JoinType::inner, key, key).value();
  auto rows =
    joined
      .filter(joined.column(1).value().compare(Comparison::less, joined.column(4).value()).value())
      .value();
  NamedExpression price[] = {{"l_extendedprice", rows.column(2).value()}};
  Measure sum[]           = {{AggregateFunction::sum, 0, "sum_price"}};
  return rows.project(price).value().aggregate(AggregatePhase::partial, {}, sum).value();
}

/// The final sum over the partial states, divided by the 7 years.
sirius::PlanNode q17_final(const sirius::PlanNode& states)
{
  using namespace sirius;
  Measure sum[]            = {{AggregateFunction::sum, 0, "sum_price"}};
  auto total               = states.aggregate(AggregatePhase::final, {}, sum).value();
  NamedExpression yearly[] = {
    {"avg_yearly", total.column(0).value().div(Expression::literal_float64(7).value()).value()}};
  return total.project(yearly).value();
}

std::vector<std::vector<duckdb::Value>> q17_expected()
{
  auto con = cpu_connection();
  return rows_of(*con.Query(
    "SELECT sum(l_extendedprice) / 7.0 AS avg_yearly FROM read_parquet('" + tpch().lineitem() +
    "'), read_parquet('" + tpch().part() +
    "') WHERE p_partkey = l_partkey AND p_brand = 'Brand#23' AND p_container = 'MED BOX' AND "
    "l_quantity < (SELECT 0.2 * avg(l_quantity) FROM read_parquet('" +
    tpch().lineitem() + "') WHERE l_partkey = p_partkey)"));
}

// ---- Query 18: the orders of a large total quantity with their customers, the first 100 by
// ---- price.

// The query's 300 keeps 5 orders of the repository's data; this keeps 644, more than the 100
// of the top-N on every worker.
constexpr double kQ18Quantity = 250;

/// What every scan worker of query 18 computes: the partial sum of the quantity by order, of
/// its share of lineitem.
sirius::PlanNode q18_partial_quantity(std::vector<sirius::ScanSplit> splits)
{
  using namespace sirius;
  Field columns[] = {{"l_orderkey", DataType::int64, true},
                     {"l_quantity", DataType::float64, true}};
  auto scan =
    PlanNode::scan_parquet_splits("lineitem", splits, Schema::create(columns).value()).value();
  auto rows          = scan.filter(scan.column(0).value().is_not_null().value()).value();
  std::size_t keys[] = {0};
  Measure sum[]      = {{AggregateFunction::sum, 1, "quantity"}};
  return rows.aggregate(AggregatePhase::partial, keys, sum).value();
}

/// The final sums, and of them the large orders: the query's HAVING is a filter above the
/// aggregate.
sirius::PlanNode q18_large_orders(const sirius::PlanNode& states)
{
  using namespace sirius;
  std::size_t keys[] = {0};
  Measure sum[]      = {{AggregateFunction::sum, 1, "quantity"}};
  auto sums          = states.aggregate(AggregatePhase::final, keys, sum).value();
  return sums
    .filter(sums.column(1)
              .value()
              .compare(Comparison::greater, Expression::literal_float64(kQ18Quantity).value())
              .value())
    .value();
}

/// orders, scanned by the join's own worker, probes a hash table of the large orders, as
/// (o_orderkey, o_custkey, o_totalprice, o_orderdate, quantity).
sirius::PlanNode q18_orders(std::vector<sirius::ScanSplit> splits, const sirius::PlanNode& large)
{
  using namespace sirius;
  Field columns[] = {{"o_orderkey", DataType::int64, true},
                     {"o_custkey", DataType::int64, true},
                     {"o_totalprice", DataType::float64, true},
                     {"o_orderdate", DataType::date32, true}};
  auto scan =
    PlanNode::scan_parquet_splits("orders", splits, Schema::create(columns).value()).value();
  auto rows         = scan.filter(scan.column(1).value().is_not_null().value()).value();
  std::size_t key[] = {0};
  auto joined       = rows.hash_join(large, JoinType::inner, key, key).value();
  NamedExpression kept_columns[] = {{"o_orderkey", joined.column(0).value()},
                                    {"o_custkey", joined.column(1).value()},
                                    {"o_totalprice", joined.column(2).value()},
                                    {"o_orderdate", joined.column(3).value()},
                                    {"quantity", joined.column(5).value()}};
  return joined.project(kept_columns).value();
}

/// The first 100 rows by o_totalprice, largest first, then by o_orderdate, of rows that are
/// (c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice, quantity).
sirius::PlanNode q18_first(const sirius::PlanNode& rows)
{
  sirius::SortKey keys[] = {{4, true}, {3, false, true}};
  return rows.top_n(100, keys).value();
}

/// customer, scanned by the join's own worker, probes a hash table of the large orders; the
/// partial sums by the query's 5 keys, and the first 100 of them.
sirius::PlanNode q18_partial(std::vector<sirius::ScanSplit> splits, const sirius::PlanNode& orders)
{
  using namespace sirius;
  Field columns[] = {{"c_custkey", DataType::int64, true}, {"c_name", DataType::string, true}};
  auto scan =
    PlanNode::scan_parquet_splits("customer", splits, Schema::create(columns).value()).value();
  auto rows                  = scan.filter(scan.column(0).value().is_not_null().value()).value();
  std::size_t customer_key[] = {0};
  std::size_t order_key[]    = {1};
  auto joined = rows.hash_join(orders, JoinType::inner, customer_key, order_key).value();
  NamedExpression kept_columns[] = {{"c_custkey", joined.column(0).value()},
                                    {"c_name", joined.column(1).value()},
                                    {"o_orderkey", joined.column(2).value()},
                                    {"o_totalprice", joined.column(4).value()},
                                    {"o_orderdate", joined.column(5).value()},
                                    {"quantity", joined.column(6).value()}};
  std::size_t keys[]             = {1, 0, 2, 4, 3};
  Measure sum[]                  = {{AggregateFunction::sum, 5, "quantity"}};
  return q18_first(
    joined.project(kept_columns).value().aggregate(AggregatePhase::partial, keys, sum).value());
}

/// The final sums over the partial states, and the first 100 of them.
sirius::PlanNode q18_final(const sirius::PlanNode& states)
{
  using namespace sirius;
  std::size_t keys[] = {0, 1, 2, 3, 4};
  Measure sum[]      = {{AggregateFunction::sum, 5, "quantity"}};
  return q18_first(states.aggregate(AggregatePhase::final, keys, sum).value());
}

std::vector<std::vector<duckdb::Value>> q18_expected()
{
  auto con = cpu_connection();
  return rows_of(*con.Query(
    "SELECT c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice, sum(l_quantity) FROM "
    "read_parquet('" +
    tpch().customer() + "'), read_parquet('" + tpch().orders() + "'), read_parquet('" +
    tpch().lineitem() + "') WHERE o_orderkey IN (SELECT l_orderkey FROM read_parquet('" +
    tpch().lineitem() +
    "') GROUP BY l_orderkey HAVING sum(l_quantity) > 250) AND c_custkey = o_custkey AND "
    "o_orderkey = l_orderkey GROUP BY c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice "
    "ORDER BY o_totalprice DESC, o_orderdate LIMIT 100"));
}

// ---- Query 19: lineitem joined to part on the part key and on one of three conditions that
// read both, the revenue. The constants are those of the recorded plan.

/// @p column is one of @p values: the equalities an IN list is, ORed.
sirius::Expression one_of(const sirius::Expression& column,
                          std::initializer_list<std::string_view> values)
{
  using namespace sirius;
  std::optional<Expression> any;
  for (auto const value : values) {
    auto const equal =
      column.compare(Comparison::equal, Expression::literal_string(value).value()).value();
    any = any ? any->or_(equal).value() : equal;
  }
  return *any;
}

/// The lineitem rows of query 19, as (l_partkey, l_quantity, l_extendedprice, l_discount). The
/// frontend states at the scan what the three conditions share, and the range that holds their
/// three ranges of the quantity.
sirius::PlanNode q19_lineitem(std::vector<sirius::ScanSplit> splits)
{
  using namespace sirius;
  Field columns[] = {{"l_partkey", DataType::int64, true},
                     {"l_quantity", DataType::float64, true},
                     {"l_extendedprice", DataType::float64, true},
                     {"l_discount", DataType::float64, true},
                     {"l_shipinstruct", DataType::string, true},
                     {"l_shipmode", DataType::string, true}};
  auto scan =
    PlanNode::scan_parquet_splits("lineitem", splits, Schema::create(columns).value()).value();
  auto number   = [](double value) { return Expression::literal_float64(value).value(); };
  auto quantity = scan.column(1).value();
  auto kept     = quantity.compare(Comparison::greater_equal, number(2))
                .value()
                .and_(quantity.compare(Comparison::less_equal, number(33)).value())
                .value()
                .and_(one_of(scan.column(5).value(), {"AIR", "AIR REG"}))
                .value()
                .and_(one_of(scan.column(4).value(), {"DELIVER IN PERSON"}))
                .value();
  auto rows                      = scan.filter(kept).value();
  NamedExpression kept_columns[] = {{"l_partkey", rows.column(0).value()},
                                    {"l_quantity", rows.column(1).value()},
                                    {"l_extendedprice", rows.column(2).value()},
                                    {"l_discount", rows.column(3).value()}};
  return rows.project(kept_columns).value();
}

/// The part rows of query 19, as (p_partkey, p_brand, p_size, p_container): those of any of the
/// three conditions' brands, containers and sizes. p_size is an Int32.
sirius::PlanNode q19_part(std::vector<sirius::ScanSplit> splits)
{
  using namespace sirius;
  Field columns[] = {{"p_partkey", DataType::int64, true},
                     {"p_brand", DataType::string, true},
                     {"p_size", DataType::int32, true},
                     {"p_container", DataType::string, true}};
  auto scan =
    PlanNode::scan_parquet_splits("part", splits, Schema::create(columns).value()).value();
  auto size = [&](Comparison op, std::int32_t value) {
    return scan.column(2).value().compare(op, Expression::literal_int32(value).value()).value();
  };
  auto kept = one_of(scan.column(1).value(), {"Brand#41", "Brand#13", "Brand#55"})
                .and_(size(Comparison::less_equal, 15))
                .value()
                .and_(one_of(scan.column(3).value(),
                             {"SM CASE",
                              "SM BOX",
                              "SM PACK",
                              "SM PKG",
                              "MED BAG",
                              "MED BOX",
                              "MED PKG",
                              "MED PACK",
                              "LG CASE",
                              "LG BOX",
                              "LG PACK",
                              "LG PKG"}))
                .value()
                .and_(size(Comparison::greater_equal, 1))
                .value();
  return scan.filter(kept).value();
}

/// lineitem probes a hash table of part on the part key. The rest of the join's condition, which
/// reads both sides, is a filter over the joined rows (lineitem's 4 columns, then part's 4);
/// each row it keeps adds its revenue to the sum.
sirius::PlanNode q19_partial(const sirius::PlanNode& lineitem, const sirius::PlanNode& part)
{
  using namespace sirius;
  std::size_t line_key[] = {0};
  std::size_t part_key[] = {0};
  auto joined            = lineitem.hash_join(part, JoinType::inner, line_key, part_key).value();
  auto number            = [](double value) { return Expression::literal_float64(value).value(); };
  auto quantity          = joined.column(1).value();
  auto either            = [&](std::string_view brand,
                    std::initializer_list<std::string_view> containers,
                    double least,
                    double most,
                    std::int32_t largest) {
    return one_of(joined.column(5).value(), {brand})
      .and_(one_of(joined.column(7).value(), containers))
      .value()
      .and_(quantity.compare(Comparison::greater_equal, number(least))
              .value()
              .and_(quantity.compare(Comparison::less_equal, number(most)).value())
              .value())
      .value()
      .and_(joined.column(6)
              .value()
              .compare(Comparison::less_equal, Expression::literal_int32(largest).value())
              .value())
      .value();
  };
  auto kept = either("Brand#41", {"SM CASE", "SM BOX", "SM PACK", "SM PKG"}, 2, 12, 5)
                .or_(either("Brand#13", {"MED BAG", "MED BOX", "MED PKG", "MED PACK"}, 14, 24, 10))
                .value()
                .or_(either("Brand#55", {"LG CASE", "LG BOX", "LG PACK", "LG PKG"}, 23, 33, 15))
                .value();
  auto rows                 = joined.filter(kept).value();
  NamedExpression revenue[] = {
    {"revenue", rows.column(2).value().mul(number(1).sub(rows.column(3).value()).value()).value()}};
  Measure sum[] = {{AggregateFunction::sum, 0, "revenue"}};
  return rows.project(revenue).value().aggregate(AggregatePhase::partial, {}, sum).value();
}

sirius::PlanNode q19_final(const sirius::PlanNode& states)
{
  using namespace sirius;
  Measure sum[] = {{AggregateFunction::sum, 0, "revenue"}};
  return states.aggregate(AggregatePhase::final, {}, sum).value();
}

std::vector<std::vector<duckdb::Value>> q19_expected()
{
  auto con = cpu_connection();
  auto const shipping =
    std::string(" AND l_shipmode IN ('AIR', 'AIR REG') AND l_shipinstruct = 'DELIVER IN PERSON')");
  return rows_of(
    *con.Query("SELECT sum(l_extendedprice * (1 - l_discount)) FROM read_parquet('" +
               tpch().lineitem() + "'), read_parquet('" + tpch().part() +
               "') WHERE (p_partkey = l_partkey AND p_brand = 'Brand#41' AND "
               "p_container IN ('SM CASE', 'SM BOX', 'SM PACK', 'SM PKG') AND "
               "l_quantity >= 2 AND l_quantity <= 2 + 10 AND p_size BETWEEN 1 AND 5" +
               shipping +
               " OR (p_partkey = l_partkey AND p_brand = 'Brand#13' AND "
               "p_container IN ('MED BAG', 'MED BOX', 'MED PKG', 'MED PACK') AND "
               "l_quantity >= 14 AND l_quantity <= 14 + 10 AND p_size BETWEEN 1 AND 10" +
               shipping +
               " OR (p_partkey = l_partkey AND p_brand = 'Brand#55' AND "
               "p_container IN ('LG CASE', 'LG BOX', 'LG PACK', 'LG PKG') AND "
               "l_quantity >= 23 AND l_quantity <= 23 + 10 AND p_size BETWEEN 1 AND 15" +
               shipping));
}

// ---- Query 20: the suppliers of a nation that have more of a part of some name than half of
// ---- what they shipped of it in a year, by name.

constexpr std::int32_t k1993          = 8401;  // 1993-01-01
constexpr std::uint32_t kNationFilter = 0;

/// partsupp as (ps_partkey, ps_suppkey, ps_availqty), the quantity an Int32, where the supplier
/// key is not NULL.
sirius::PlanNode q20_partsupp(std::vector<sirius::ScanSplit> splits)
{
  using namespace sirius;
  Field columns[] = {{"ps_partkey", DataType::int64, true},
                     {"ps_suppkey", DataType::int64, true},
                     {"ps_availqty", DataType::int32, true}};
  auto scan =
    PlanNode::scan_parquet_splits("partsupp", splits, Schema::create(columns).value()).value();
  return scan.filter(scan.column(1).value().is_not_null().value()).value();
}

/// The keys of the parts whose name starts with the query's word, as (p_partkey).
sirius::PlanNode q20_part(std::vector<sirius::ScanSplit> splits)
{
  using namespace sirius;
  Field columns[] = {{"p_partkey", DataType::int64, true}, {"p_name", DataType::string, true}};
  auto scan =
    PlanNode::scan_parquet_splits("part", splits, Schema::create(columns).value()).value();
  auto rows = scan
                .filter(scan.column(0)
                          .value()
                          .is_not_null()
                          .value()
                          .and_(scan.column(1).value().like("antique%").value())
                          .value())
                .value();
  NamedExpression key[] = {{"p_partkey", rows.column(0).value()}};
  return rows.project(key).value();
}

/// The partial sum of the quantity that the year's lines ship, by part and supplier.
sirius::PlanNode q20_partial_quantity(std::vector<sirius::ScanSplit> splits)
{
  using namespace sirius;
  Field columns[] = {{"l_shipdate", DataType::date32, true},
                     {"l_partkey", DataType::int64, true},
                     {"l_suppkey", DataType::int64, true},
                     {"l_quantity", DataType::float64, true}};
  auto scan =
    PlanNode::scan_parquet_splits("lineitem", splits, Schema::create(columns).value()).value();
  auto date     = [](std::int32_t days) { return Expression::literal_date32(days).value(); };
  auto shipdate = scan.column(0).value();
  auto rows     = scan
                .filter(scan.column(2)
                          .value()
                          .is_not_null()
                          .value()
                          .and_(shipdate.compare(Comparison::greater_equal, date(k1993)).value())
                          .value()
                          .and_(shipdate.compare(Comparison::less, date(k1994)).value())
                          .value())
                .value();
  NamedExpression line[] = {{"l_partkey", rows.column(1).value()},
                            {"l_suppkey", rows.column(2).value()},
                            {"l_quantity", rows.column(3).value()}};
  std::size_t keys[]     = {0, 1};
  Measure sum[]          = {{AggregateFunction::sum, 2, "sum_quantity"}};
  return rows.project(line).value().aggregate(AggregatePhase::partial, keys, sum).value();
}

sirius::PlanNode q20_final_quantity(const sirius::PlanNode& states)
{
  using namespace sirius;
  std::size_t keys[] = {0, 1};
  Measure sum[]      = {{AggregateFunction::sum, 2, "sum_quantity"}};
  return states.aggregate(AggregatePhase::final, keys, sum).value();
}

/// The supplier keys of the rows of @p partsupp that count, as (ps_suppkey): a left semi join
/// keeps the rows whose part key is in @p parts, and they probe a hash table of @p quantities,
/// (l_partkey, l_suppkey, sum_quantity), on the two keys. The join's condition beyond the keys,
/// the Int32 quantity as a Float64 above half of the sum, is a filter over the joined rows.
sirius::PlanNode q20_candidates(const sirius::PlanNode& partsupp,
                                const sirius::PlanNode& parts,
                                const sirius::PlanNode& quantities)
{
  using namespace sirius;
  std::size_t key[]     = {0};
  std::size_t keys[]    = {0, 1};
  auto of_parts         = partsupp.hash_join(parts, JoinType::left_semi, key, key).value();
  NamedExpression row[] = {{"ps_partkey", of_parts.column(0).value()},
                           {"ps_suppkey", of_parts.column(1).value()},
                           {"ps_availqty", of_parts.column(2).value()}};
  auto joined =
    of_parts.project(row).value().hash_join(quantities, JoinType::inner, keys, keys).value();
  auto const half      = Expression::literal_float64(0.5).value();
  auto const available = joined.column(2).value().cast(DataType::float64).value();
  auto rows =
    joined
      .filter(
        available.compare(Comparison::greater, half.mul(joined.column(5).value()).value()).value())
      .value();
  NamedExpression supplier[] = {{"ps_suppkey", rows.column(1).value()}};
  return rows.project(supplier).value();
}

/// The key of the query's nation, as (n_nationkey): an Int32.
sirius::PlanNode q20_nation(std::vector<sirius::ScanSplit> splits)
{
  using namespace sirius;
  Field columns[] = {{"n_nationkey", DataType::int32, true}, {"n_name", DataType::string, true}};
  auto scan =
    PlanNode::scan_parquet_splits("nation", splits, Schema::create(columns).value()).value();
  auto rows = scan
                .filter(scan.column(1)
                          .value()
                          .compare(Comparison::equal, Expression::literal_string("KENYA").value())
                          .value())
                .value();
  NamedExpression key[] = {{"n_nationkey", rows.column(0).value()}};
  return rows.project(key).value();
}

/// The nation's suppliers, as (s_suppkey, s_name, s_address): supplier, scanned by the join's
/// own worker, probes a hash table of @p nation, whose key the join builds a filter of for the
/// scan.
sirius::PlanNode q20_supplier(std::vector<sirius::ScanSplit> splits, const sirius::PlanNode& nation)
{
  using namespace sirius;
  Field columns[]         = {{"s_suppkey", DataType::int64, true},
                             {"s_name", DataType::string, true},
                             {"s_address", DataType::string, true},
                             {"s_nationkey", DataType::int32, true}};
  RuntimeFilter applied[] = {{kNationFilter, 3, FilterWait::build}};
  auto scan =
    PlanNode::scan_parquet_splits("supplier", splits, Schema::create(columns).value(), applied)
      .value();
  auto rows                     = scan.filter(scan.column(3).value().is_not_null().value()).value();
  std::size_t supplier_nation[] = {3};
  std::size_t key[]             = {0};
  RuntimeFilter built[]         = {{kNationFilter, 0}};
  auto joined =
    rows.hash_join(nation, JoinType::inner, supplier_nation, key, {.filters = built}).value();
  NamedExpression supplier[] = {{"s_suppkey", joined.column(0).value()},
                                {"s_name", joined.column(1).value()},
                                {"s_address", joined.column(2).value()}};
  return joined.project(supplier).value();
}

/// Rows of (s_name, s_address) by name, NULLs first, as the frontend's order is.
sirius::PlanNode q20_sorted(const sirius::PlanNode& rows)
{
  sirius::SortKey keys[] = {{0, false, true}};
  return rows.sort(keys).value();
}

/// The suppliers of @p suppliers, (s_suppkey, s_name, s_address), that @p candidates names, one
/// time each and sorted: a right semi join that the candidates probe and whose two sides are
/// hashed on the supplier key.
sirius::PlanNode q20_named(const sirius::PlanNode& candidates, const sirius::PlanNode& suppliers)
{
  using namespace sirius;
  std::size_t key[]      = {0};
  auto kept              = candidates.hash_join(suppliers, JoinType::right_semi, key, key).value();
  NamedExpression name[] = {{"s_name", kept.column(1).value()},
                            {"s_address", kept.column(2).value()}};
  return q20_sorted(kept.project(name).value());
}

/// The query as the benchmark states it. A supplier's name is in one row, so the order of the
/// rows is one.
std::vector<std::vector<duckdb::Value>> q20_expected()
{
  auto con  = cpu_connection();
  auto rows = rows_of(*con.Query(
    "SELECT s_name, s_address FROM read_parquet('" + tpch().suppliers() + "'), read_parquet('" +
    tpch().nation() + "') WHERE s_suppkey IN (SELECT ps_suppkey FROM read_parquet('" +
    tpch().partsupp() + "') WHERE ps_partkey IN (SELECT p_partkey FROM read_parquet('" +
    tpch().part() +
    "') WHERE p_name LIKE 'antique%') AND ps_availqty > (SELECT 0.5 * sum(l_quantity) FROM "
    "read_parquet('" +
    tpch().lineitem() +
    "') WHERE l_partkey = ps_partkey AND l_suppkey = ps_suppkey AND "
    "l_shipdate >= DATE '1993-01-01' AND l_shipdate < DATE '1994-01-01')) AND "
    "s_nationkey = n_nationkey AND n_name = 'KENYA' ORDER BY s_name"));
  REQUIRE(rows.size() == 25);
  return rows;
}

// ---- Query 21: the suppliers of a nation who alone were late with an order of several
// ---- suppliers, the first 100 by the number of their late lines.

/// The keys of the orders of status F, as (o_orderkey). The frontend filters the key's NULLs out
/// (@p keys_present) at the scan that probes the left semi join, and not at the last join's.
sirius::PlanNode q21_orders(std::vector<sirius::ScanSplit> splits, bool keys_present)
{
  using namespace sirius;
  Field columns[] = {{"o_orderkey", DataType::int64, true},
                     {"o_orderstatus", DataType::string, true}};
  auto scan =
    PlanNode::scan_parquet_splits("orders", splits, Schema::create(columns).value()).value();
  auto kept = scan.column(1)
                .value()
                .compare(Comparison::equal, Expression::literal_string("F").value())
                .value();
  if (keys_present) { kept = scan.column(0).value().is_not_null().value().and_(kept).value(); }
  auto rows             = scan.filter(kept).value();
  NamedExpression key[] = {{"o_orderkey", rows.column(0).value()}};
  return rows.project(key).value();
}

/// The key of the query's nation, as (n_nationkey): an Int32.
sirius::PlanNode q21_nation(std::vector<sirius::ScanSplit> splits)
{
  using namespace sirius;
  Field columns[] = {{"n_nationkey", DataType::int32, true}, {"n_name", DataType::string, true}};
  auto scan =
    PlanNode::scan_parquet_splits("nation", splits, Schema::create(columns).value()).value();
  auto rows =
    scan
      .filter(scan.column(1)
                .value()
                .compare(Comparison::equal, Expression::literal_string("SAUDI ARABIA").value())
                .value()
                .and_(scan.column(0).value().is_not_null().value())
                .value())
      .value();
  NamedExpression key[] = {{"n_nationkey", rows.column(0).value()}};
  return rows.project(key).value();
}

/// The nation's suppliers, as (s_suppkey) and, @p with_name, s_name: supplier, scanned by the
/// join's own worker, probes a hash table of @p nation.
sirius::PlanNode q21_supplier(std::vector<sirius::ScanSplit> splits,
                              const sirius::PlanNode& nation,
                              bool with_name)
{
  using namespace sirius;
  std::vector<Field> columns = {{"s_suppkey", DataType::int64, true},
                                {"s_nationkey", DataType::int32, true}};
  if (with_name) { columns.push_back({"s_name", DataType::string, true}); }
  auto scan =
    PlanNode::scan_parquet_splits("supplier", splits, Schema::create(columns).value()).value();
  auto rows = scan
                .filter(scan.column(0)
                          .value()
                          .is_not_null()
                          .value()
                          .and_(scan.column(1).value().is_not_null().value())
                          .value())
                .value();
  std::size_t supplier_nation[] = {1};
  std::size_t key[]             = {0};
  auto joined = rows.hash_join(nation, JoinType::inner, supplier_nation, key).value();
  std::vector<NamedExpression> suppliers = {{"s_suppkey", joined.column(0).value()}};
  if (with_name) { suppliers.push_back({"s_name", joined.column(2).value()}); }
  return joined.project(suppliers).value();
}

/// lineitem as the two scans of the recorded plan read it: (l_commitdate, l_receiptdate,
/// l_orderkey, l_suppkey).
sirius::PlanNode q21_lineitem(std::vector<sirius::ScanSplit> splits)
{
  using namespace sirius;
  Field columns[] = {{"l_commitdate", DataType::date32, true},
                     {"l_receiptdate", DataType::date32, true},
                     {"l_orderkey", DataType::int64, true},
                     {"l_suppkey", DataType::int64, true}};
  return PlanNode::scan_parquet_splits("lineitem", splits, Schema::create(columns).value()).value();
}

/// The order keys of the late lines of @p suppliers, as (l_orderkey): each worker scans
/// lineitem, and a left semi join keeps the late lines whose supplier key is in @p suppliers.
sirius::PlanNode q21_late_orders(std::vector<sirius::ScanSplit> splits,
                                 const sirius::PlanNode& suppliers)
{
  using namespace sirius;
  auto scan = q21_lineitem(std::move(splits));
  auto rows =
    scan
      .filter(
        scan.column(2)
          .value()
          .is_not_null()
          .value()
          .and_(scan.column(1).value().compare(Comparison::greater, scan.column(0).value()).value())
          .value())
      .value();
  NamedExpression line[]      = {{"l_orderkey", rows.column(2).value()},
                                 {"l_suppkey", rows.column(3).value()}};
  std::size_t line_supplier[] = {1};
  std::size_t key[]           = {0};
  auto late                   = rows.project(line)
                .value()
                .hash_join(suppliers, JoinType::left_semi, line_supplier, key)
                .value();
  NamedExpression order[] = {{"l_orderkey", late.column(0).value()}};
  return late.project(order).value();
}

/// The orders of @p orders that have a line in @p late: a left semi join whose two sides are
/// hashed on the order key.
sirius::PlanNode q21_candidates(const sirius::PlanNode& orders, const sirius::PlanNode& late)
{
  using namespace sirius;
  std::size_t key[]       = {0};
  auto kept               = orders.hash_join(late, JoinType::left_semi, key, key).value();
  NamedExpression order[] = {{"o_orderkey", kept.column(0).value()}};
  return kept.project(order).value();
}

/// What each worker knows of the suppliers of the orders of @p candidates: it scans lineitem
/// again, a left semi join keeps the lines of those orders, and by order it takes the least and
/// the greatest supplier, and the least, the greatest and the count of the late ones. A line on
/// time has no late supplier: a CASE whose other choice is a NULL, which a count leaves out.
sirius::PlanNode q21_partial_suppliers(std::vector<sirius::ScanSplit> splits,
                                       const sirius::PlanNode& candidates)
{
  using namespace sirius;
  auto scan              = q21_lineitem(std::move(splits));
  auto rows              = scan.filter(scan.column(2).value().is_not_null().value()).value();
  std::size_t line_key[] = {2};
  std::size_t key[]      = {0};
  auto lines             = rows.hash_join(candidates, JoinType::left_semi, line_key, key).value();
  auto late = lines.column(1).value().compare(Comparison::greater, lines.column(0).value()).value();
  NamedExpression suppliers[] = {
    {"l_orderkey", lines.column(2).value()},
    {"l_suppkey", lines.column(3).value()},
    {"late_supplier",
     late.case_(lines.column(3).value(), Expression::literal_null(DataType::int64).value())
       .value()}};
  Measure measures[] = {{AggregateFunction::min, 2, "min_late"},
                        {AggregateFunction::count, 2, "late_lines"},
                        {AggregateFunction::min, 1, "min_supplier"},
                        {AggregateFunction::max, 1, "max_supplier"},
                        {AggregateFunction::max, 2, "max_late"}};
  return lines.project(suppliers).value().aggregate(AggregatePhase::partial, key, measures).value();
}

/// The orders of more than one supplier of which one was late, with the name of that one, as
/// (l_orderkey, late_lines, s_name): the final states, under the HAVING filter, probe a hash
/// table of @p suppliers, (s_suppkey, s_name). The count merges as a count of rows does.
sirius::PlanNode q21_waiting(const sirius::PlanNode& states, const sirius::PlanNode& suppliers)
{
  using namespace sirius;
  std::size_t key[]  = {0};
  Measure measures[] = {{AggregateFunction::min, 1, "min_late"},
                        {AggregateFunction::count_star, 2, "late_lines"},
                        {AggregateFunction::min, 3, "min_supplier"},
                        {AggregateFunction::max, 4, "max_supplier"},
                        {AggregateFunction::max, 5, "max_late"}};
  auto orders        = states.aggregate(AggregatePhase::final, key, measures).value();
  auto kept =
    orders
      .filter(
        orders.column(3)
          .value()
          .compare(Comparison::not_equal, orders.column(4).value())
          .value()
          .and_(
            orders.column(1).value().compare(Comparison::equal, orders.column(5).value()).value())
          .value())
      .value();
  NamedExpression late[]      = {{"l_orderkey", kept.column(0).value()},
                                 {"min_late", kept.column(1).value()},
                                 {"late_lines", kept.column(2).value()}};
  std::size_t late_supplier[] = {1};
  auto joined =
    kept.project(late).value().hash_join(suppliers, JoinType::inner, late_supplier, key).value();
  NamedExpression waiting[] = {{"l_orderkey", joined.column(0).value()},
                               {"late_lines", joined.column(2).value()},
                               {"s_name", joined.column(4).value()}};
  return joined.project(waiting).value();
}

/// The partial sum of the late lines by supplier: @p orders, scanned by the join's own worker,
/// probes a hash table of @p waiting.
sirius::PlanNode q21_partial(const sirius::PlanNode& orders, const sirius::PlanNode& waiting)
{
  using namespace sirius;
  std::size_t key[]       = {0};
  auto joined             = orders.hash_join(waiting, JoinType::inner, key, key).value();
  NamedExpression lines[] = {{"late_lines", joined.column(2).value()},
                             {"s_name", joined.column(3).value()}};
  std::size_t name[]      = {1};
  Measure sum[]           = {{AggregateFunction::sum, 0, "numwait"}};
  return joined.project(lines).value().aggregate(AggregatePhase::partial, name, sum).value();
}

/// The first 100 rows of (s_name, numwait): by the count, the largest first and NULLs last, then
/// by name, NULLs first, as the frontend's order is.
sirius::PlanNode q21_first(const sirius::PlanNode& rows)
{
  sirius::SortKey keys[] = {{1, true, false}, {0, false, true}};
  return rows.top_n(100, keys).value();
}

/// The final sums over the partial states, and their first 100.
sirius::PlanNode q21_final(const sirius::PlanNode& states)
{
  using namespace sirius;
  std::size_t key[] = {0};
  Measure sum[]     = {{AggregateFunction::sum, 1, "numwait"}};
  return q21_first(states.aggregate(AggregatePhase::final, key, sum).value());
}

/// The query as the benchmark states it; the recorded plan is of a form that reads lineitem
/// twice and not three times. A supplier's name is in one row, so the order of the rows is one.
std::vector<std::vector<duckdb::Value>> q21_expected()
{
  auto con            = cpu_connection();
  auto const lineitem = "read_parquet('" + tpch().lineitem() + "')";
  auto rows           = rows_of(*con.Query(
    "SELECT s_name, count(*) AS numwait FROM read_parquet('" + tpch().suppliers() + "'), " +
    lineitem + " l1, read_parquet('" + tpch().orders() + "'), read_parquet('" + tpch().nation() +
    "') WHERE s_suppkey = l1.l_suppkey AND o_orderkey = l1.l_orderkey AND o_orderstatus = 'F' "
              "AND l1.l_receiptdate > l1.l_commitdate AND EXISTS (SELECT * FROM " +
    lineitem +
    " l2 WHERE l2.l_orderkey = l1.l_orderkey AND l2.l_suppkey <> l1.l_suppkey) AND NOT EXISTS "
              "(SELECT * FROM " +
    lineitem +
    " l3 WHERE l3.l_orderkey = l1.l_orderkey AND l3.l_suppkey <> l1.l_suppkey AND "
              "l3.l_receiptdate > l3.l_commitdate) AND s_nationkey = n_nationkey AND "
              "n_name = 'SAUDI ARABIA' GROUP BY s_name ORDER BY numwait DESC, s_name LIMIT 100"));
  REQUIRE(rows.size() == 47);
  return rows;
}

// ---- Query 22: the customers of some country codes that have no order and a balance above the
// ---- average of those codes' positive ones, counted by code. The codes are those of the
// ---- recorded plan.

/// Whether the country code of @p phone, its first two characters, is one of the query's 7: an
/// IN list is the ORs of its equalities.
sirius::Expression q22_in_codes(const sirius::Expression& phone)
{
  using namespace sirius;
  auto const code = phone.substring(1, 2).value();
  std::optional<Expression> codes;
  for (auto const* wanted : {"24", "31", "11", "16", "21", "20", "34"}) {
    auto const equal =
      code.compare(Comparison::equal, Expression::literal_string(wanted).value()).value();
    codes = codes ? codes->or_(equal).value() : equal;
  }
  return *codes;
}

/// The partial average, without keys, of the positive balances of the codes' customers in
/// @p splits of customer.
sirius::PlanNode q22_partial_average(std::vector<sirius::ScanSplit> splits)
{
  using namespace sirius;
  Field columns[] = {{"c_phone", DataType::string, true}, {"c_acctbal", DataType::float64, true}};
  auto scan =
    PlanNode::scan_parquet_splits("customer", splits, Schema::create(columns).value()).value();
  auto rows = scan
                .filter(scan.column(1)
                          .value()
                          .compare(Comparison::greater, Expression::literal_float64(0).value())
                          .value()
                          .and_(q22_in_codes(scan.column(0).value()))
                          .value())
                .value();
  NamedExpression balance[] = {{"c_acctbal", rows.column(1).value()}};
  Measure average[]         = {{AggregateFunction::avg, 0, "average"}};
  return rows.project(balance).value().aggregate(AggregatePhase::partial, {}, average).value();
}

/// The average balance, as one row of (average): the final average of @p states.
sirius::PlanNode q22_average(const sirius::PlanNode& states)
{
  using namespace sirius;
  Measure average[] = {{AggregateFunction::avg, 0, "average"}};
  return states.aggregate(AggregatePhase::final, {}, average).value();
}

/// The codes' customers in @p splits of customer whose balance is above the average, as
/// (c_custkey, c_phone, c_acctbal): each is paired with the one row of @p average by a
/// nested-loop join, whose condition is a filter over the pairs.
sirius::PlanNode q22_customers(std::vector<sirius::ScanSplit> splits,
                               const sirius::PlanNode& average)
{
  using namespace sirius;
  Field columns[] = {{"c_custkey", DataType::int64, true},
                     {"c_phone", DataType::string, true},
                     {"c_acctbal", DataType::float64, true}};
  auto scan =
    PlanNode::scan_parquet_splits("customer", splits, Schema::create(columns).value()).value();
  auto pairs =
    scan.filter(q22_in_codes(scan.column(1).value())).value().nested_loop_join(average).value();
  auto kept =
    pairs
      .filter(pairs.column(2).value().compare(Comparison::greater, pairs.column(3).value()).value())
      .value();
  NamedExpression row[] = {{"c_custkey", kept.column(0).value()},
                           {"c_phone", kept.column(1).value()},
                           {"c_acctbal", kept.column(2).value()}};
  return kept.project(row).value();
}

/// The customer keys of the orders in @p splits of orders, as (o_custkey).
sirius::PlanNode q22_orders(std::vector<sirius::ScanSplit> splits)
{
  using namespace sirius;
  Field columns[] = {{"o_custkey", DataType::int64, true}};
  return PlanNode::scan_parquet_splits("orders", splits, Schema::create(columns).value()).value();
}

/// The partial count and sum of the balance, by country code, of the rows of @p customers that
/// have no order: @p orders probes a hash table of them, and the right anti join returns the
/// customers that no order matched.
sirius::PlanNode q22_partial(const sirius::PlanNode& orders, const sirius::PlanNode& customers)
{
  using namespace sirius;
  std::size_t key[]     = {0};
  auto alone            = orders.hash_join(customers, JoinType::right_anti, key, key).value();
  NamedExpression row[] = {{"c_acctbal", alone.column(2).value()},
                           {"cntrycode", alone.column(1).value().substring(1, 2).value()}};
  std::size_t code[]    = {1};
  Measure measures[]    = {{AggregateFunction::count_star, 0, "numcust"},
                           {AggregateFunction::sum, 0, "totacctbal"}};
  return alone.project(row).value().aggregate(AggregatePhase::partial, code, measures).value();
}

/// Rows of (cntrycode, numcust, totacctbal) by code, NULLs first, as the frontend's order is.
sirius::PlanNode q22_sorted(const sirius::PlanNode& rows)
{
  sirius::SortKey keys[] = {{0, false, true}};
  return rows.sort(keys).value();
}

/// The final count and sum over the partial states, sorted.
sirius::PlanNode q22_final(const sirius::PlanNode& states)
{
  using namespace sirius;
  std::size_t code[] = {0};
  Measure measures[] = {{AggregateFunction::count_star, 1, "numcust"},
                        {AggregateFunction::sum, 2, "totacctbal"}};
  return q22_sorted(states.aggregate(AggregatePhase::final, code, measures).value());
}

/// The query as the benchmark states it, with the codes of the recorded plan.
std::vector<std::vector<duckdb::Value>> q22_expected()
{
  auto con            = cpu_connection();
  auto const customer = "read_parquet('" + tpch().customer() + "')";
  const std::string in_codes =
    "substring(c_phone, 1, 2) IN ('24', '31', '11', '16', '21', '20', '34')";
  auto rows = rows_of(
    *con.Query("SELECT cntrycode, count(*) AS numcust, sum(c_acctbal) AS totacctbal FROM (SELECT "
               "substring(c_phone, 1, 2) AS cntrycode, c_acctbal FROM " +
               customer + " c WHERE " + in_codes + " AND c_acctbal > (SELECT avg(c_acctbal) FROM " +
               customer + " WHERE c_acctbal > 0.00 AND " + in_codes +
               ") AND NOT EXISTS (SELECT * FROM read_parquet('" + tpch().orders() +
               "') o WHERE o.o_custkey = c.c_custkey)) GROUP BY cntrycode ORDER BY cntrycode"));
  REQUIRE(rows.size() == 7);
  return rows;
}

// ---- A runtime filter: lineitem probes a hash table of the few parts of one size, and the
// ---- join builds a filter of their keys for the scan of lineitem.

constexpr std::uint32_t kPartFilter = 1;

/// lineitem as (l_partkey, l_extendedprice): the rows whose part key the filter can match. The
/// scan waits for the build input of the filter's join, or with @p wait never starts at once.
sirius::PlanNode filtered_lineitem(std::vector<sirius::ScanSplit> splits,
                                   sirius::FilterScope scope = sirius::FilterScope::stage,
                                   sirius::FilterWait wait   = sirius::FilterWait::build)
{
  using namespace sirius;
  Field columns[]         = {{"l_partkey", DataType::int64, true},
                             {"l_extendedprice", DataType::float64, true}};
  RuntimeFilter filters[] = {{kPartFilter, 0, wait, scope}};
  return PlanNode::scan_parquet_splits("lineitem", splits, Schema::create(columns).value(), filters)
    .value();
}

/// The keys of the parts of size 1.
sirius::PlanNode small_parts(std::vector<sirius::ScanSplit> splits)
{
  using namespace sirius;
  Field columns[] = {{"p_partkey", DataType::int64, true}, {"p_size", DataType::int32, true}};
  auto scan =
    PlanNode::scan_parquet_splits("part", splits, Schema::create(columns).value()).value();
  auto rows = scan
                .filter(scan.column(1)
                          .value()
                          .compare(Comparison::equal, Expression::literal_int32(1).value())
                          .value())
                .value();
  NamedExpression key[] = {{"p_partkey", rows.column(0).value()}};
  return rows.project(key).value();
}

/// @p lineitem probes @p parts, whose keys the join builds the filter from, and the joined rows
/// are counted and their prices added.
sirius::PlanNode filtered_partial(const sirius::PlanNode& lineitem, const sirius::PlanNode& parts)
{
  using namespace sirius;
  std::size_t key[]     = {0};
  RuntimeFilter built[] = {{kPartFilter, 0}};
  Measure measures[]    = {{AggregateFunction::count_star, 0, "lines"},
                           {AggregateFunction::sum, 1, "price"}};
  return lineitem.hash_join(parts, JoinType::inner, key, key, {.filters = built})
    .value()
    .aggregate(AggregatePhase::partial, {}, measures)
    .value();
}

sirius::PlanNode filtered_final(const sirius::PlanNode& states)
{
  using namespace sirius;
  Measure measures[] = {{AggregateFunction::count_star, 0, "lines"},
                        {AggregateFunction::sum, 1, "price"}};
  return states.aggregate(AggregatePhase::final, {}, measures).value();
}

std::vector<std::vector<duckdb::Value>> filtered_expected()
{
  auto con = cpu_connection();
  return rows_of(*con.Query("SELECT count(*), sum(l_extendedprice) FROM read_parquet('" +
                            tpch().lineitem() + "'), read_parquet('" + tpch().part() +
                            "') WHERE l_partkey = p_partkey AND p_size = 1"));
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
      if (expected[row][column].type().id() == duckdb::LogicalTypeId::DOUBLE &&
          !expected[row][column].IsNull()) {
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
    {Plan::create_instance(one.at(0), whole.output("result").value()).value(), 0, false});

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
    auto const sink    = partial.exchange_sink(1, Exchange::gather(root)).value();
    stages.push_back({Plan::create_instance(scans.at(worker), sink).value(), worker, false});
  }
  auto const merged =
    q6_final(PlanNode::exchange_source(1, *states, Exchange::gather(root), scans).value())
      .output("result")
      .value();
  stages.push_back({Plan::create_instance(root.at(0), merged).value(), 2, true});

  auto const text = stages[0].plan.describe().value();
  INFO(text);
  CHECK(
    text.contains("ExchangeSink x1 gather -> root[1]\n"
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
    Plan::create_instance(scans.at(0), partial.exchange_sink(1, Exchange::gather(root)).value())
      .value();
  auto const merged =
    Plan::create_instance(
      root.at(0),
      q6_final(
        PlanNode::exchange_source(1, partial.schema(), Exchange::gather(root), scans).value())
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

TEST_CASE("TPC-H query 6 with its predicate in the scan returns the row of the filter form",
          "[plan][tpch_plan]")
{
  using namespace sirius;
  auto const scans = WorkerSet::create("scan", 4).value();
  auto const root  = WorkerSet::create("root", 1).value();
  // The stages of query 6 on 4 workers, with the predicate above each scan or in it.
  auto stages_of = [&](bool in_scan) {
    std::vector<stage> stages;
    std::optional<Schema> states;
    for (worker_t worker = 0; worker < 4; ++worker) {
      auto const partial = q6_partial({share_of(tpch().lineitem(), worker, 4)}, in_scan);
      states             = partial.schema();
      auto const sink    = partial.exchange_sink(1, Exchange::gather(root)).value();
      stages.push_back({Plan::create_instance(scans.at(worker), sink).value(), worker, false});
    }
    auto const merged =
      q6_final(PlanNode::exchange_source(1, *states, Exchange::gather(root), scans).value())
        .output("result")
        .value();
    stages.push_back({Plan::create_instance(root.at(0), merged).value(), 2, true});
    return stages;
  };
  auto const filtered = stages_of(false);
  auto const pruned   = stages_of(true);

  auto const text = pruned[0].plan.describe().value();
  INFO(text);
  CHECK(text.contains(
    "      └─ Scan lineitem [l_extendedprice, l_discount, l_quantity, l_shipdate]  "
    "shards=explicit_splits where=[l_shipdate >= date32 '1994-01-01' AND "
    "l_shipdate < date32 '1995-01-01' AND l_discount >= 0.05 AND l_discount <= 0.07 AND "
    "l_quantity < 24]\n"));
  CHECK_FALSE(text.contains("Filter("));

  auto con = engine_connection();
  {
    loopback_workers ranks(
      4,
      *con.context->registered_state->Get<duckdb::SiriusContext>("sirius_state")
         ->get_memory_manager()
         .get_memory_space(cucascade::memory::Tier::GPU, 0));
    instance_bindings bindings;
    bindings.worker_ranks = {{"scan", {0, 1, 2, 3}}, {"root", {1}}};
    bindings.service      = ranks.all[0].service;
    bindings.query        = 65;
    con.BeginTransaction();
    {
      // The scan drops the rows itself: no FILTER is over it.
      auto const body =
        lower_instance_plan(*pruned[0].plan.c_plan(), bindings).spec.operators(*con.context);
      CHECK(operator_types(*body) ==
            std::vector{T::UNGROUPED_AGGREGATE, T::PROJECTION, T::GPU_SCAN});
    }
    con.Rollback();
  }

  const std::map<std::string, std::vector<worker_t>> worker_ranks{{"scan", {0, 1, 2, 3}},
                                                                  {"root", {2}}};
  auto const expected = run_stages(filtered, 4, worker_ranks, 66);
  REQUIRE(expected.size() == 1);
  CHECK(expected[0][0].GetValue<double>() == Catch::Approx(q6_expected()).epsilon(1e-9));
  check_rows(run_stages(pruned, 4, worker_ranks, 67), expected);

  // On one worker, with the whole file in one split.
  auto const whole = q6_final(q6_partial({share_of(tpch().lineitem(), 0, 1)}, true));
  std::vector<stage> one;
  one.push_back({Plan::create_instance(WorkerSet::create("all", 1).value().at(0),
                                       whole.output("result").value())
                   .value(),
                 0,
                 false});
  check_rows(run_stages(one, 1, {}, 68), expected);
}

TEST_CASE("a lowered scan predicate keeps the rows that a filter above the scan keeps",
          "[plan][tpch_plan]")
{
  using namespace sirius;
  // Five row groups. Every column is in the order of the rows, so the statistics of a row group
  // rule it out for most of the predicates below, and each column but id is NULL in one row of
  // seven.
  auto const path    = (tpch().directory / "scan_predicate.parquet").string();
  auto con           = cpu_connection();
  auto const written = con.Query(
    "COPY (SELECT i AS id, CASE WHEN i % 7 = 0 THEN NULL ELSE i * 2 END AS k, "
    "CASE WHEN i % 7 = 1 THEN NULL ELSE (i // 100)::INTEGER END AS n, "
    "CASE WHEN i % 7 = 2 THEN NULL ELSE (i / 4)::DOUBLE END AS x, "
    "CASE WHEN i % 7 = 3 THEN NULL ELSE DATE '1994-01-01' + (i // 30)::INTEGER END AS d, "
    "CASE WHEN i % 7 = 4 THEN NULL ELSE 'v' || lpad((i // 100)::VARCHAR, 3, '0') END AS s "
    "FROM range(10000) t(i)) TO '" +
    path + "' (FORMAT parquet, ROW_GROUP_SIZE 2048)");
  INFO(written->GetError());
  REQUIRE_FALSE(written->HasError());
  REQUIRE(rows_of(*con.Query("SELECT count(DISTINCT row_group_id) FROM parquet_metadata('" + path +
                             "')"))[0][0]
            .GetValue<std::int64_t>() == 5);

  Field columns[] = {{"id", DataType::int64, true},
                     {"k", DataType::int64, true},
                     {"n", DataType::int32, true},
                     {"x", DataType::float64, true},
                     {"d", DataType::date32, true},
                     {"s", DataType::string, true}};
  // Two byte ranges of the one file: each owns the row groups that start in it.
  std::vector<ScanSplit> splits{share_of(path, 0, 2), share_of(path, 1, 2)};
  auto const scan =
    PlanNode::scan_parquet_splits("rows", splits, Schema::create(columns).value()).value();
  auto const all      = WorkerSet::create("all", 1).value();
  std::uint64_t query = 600;
  // The rows of predicate, stated in the scan and as a filter above it, are DuckDB's of where.
  auto check = [&](const Expression& predicate, const std::string& where) {
    INFO(where);
    auto const expected = rows_of(
      *con.Query("SELECT * FROM read_parquet('" + path + "') WHERE " + where + " ORDER BY id"));
    SortKey by_id[] = {{0, false}};
    for (auto const& rows :
         {scan.scan_predicate(predicate).value(), scan.filter(predicate).value()}) {
      std::vector<stage> stages;
      stages.push_back(
        {Plan::create_instance(all.at(0), rows.sort(by_id).value().output("result").value())
           .value(),
         0,
         false});
      check_rows(run_stages(stages, 1, {}, query++), expected);
    }
  };

  struct literal_of {
    std::size_t column;
    Expression literal;
    std::string sql;
  };
  const literal_of literals[] = {
    {1, Expression::literal_int64(10000).value(), "k %s 10000"},
    {2, Expression::literal_int32(50).value(), "n %s 50"},
    {3, Expression::literal_float64(1250.25).value(), "x %s 1250.25::DOUBLE"},
    {4, Expression::literal_date32(k1994 + 166).value(), "d %s DATE '1994-01-01' + 166"},
    {5, Expression::literal_string("v050").value(), "s %s 'v050'"}};
  const std::pair<Comparison, const char*> comparisons[] = {{Comparison::equal, "="},
                                                            {Comparison::not_equal, "!="},
                                                            {Comparison::less, "<"},
                                                            {Comparison::less_equal, "<="},
                                                            {Comparison::greater, ">"},
                                                            {Comparison::greater_equal, ">="}};
  for (const auto& [column, literal, sql] : literals) {
    for (const auto& [comparison, symbol] : comparisons) {
      check(scan.column(column).value().compare(comparison, literal).value(),
            duckdb::StringUtil::Replace(sql, "%s", symbol));
    }
  }

  // An IN list is equalities of one column joined by OR.
  auto in = [&](std::size_t column, const std::vector<Expression>& values) {
    auto const reference = scan.column(column).value();
    auto list            = reference.compare(Comparison::equal, values[0]).value();
    for (std::size_t i = 1; i < values.size(); ++i) {
      list = list.or_(reference.compare(Comparison::equal, values[i]).value()).value();
    }
    return list;
  };
  check(in(1,
           {Expression::literal_int64(2).value(),
            Expression::literal_int64(10000).value(),
            Expression::literal_int64(19998).value()}),
        "k IN (2, 10000, 19998)");
  check(in(2, {Expression::literal_int32(0).value(), Expression::literal_int32(99).value()}),
        "n IN (0, 99)");
  check(
    in(3,
       {Expression::literal_float64(0.25).value(), Expression::literal_float64(1250.25).value()}),
    "x IN (0.25::DOUBLE, 1250.25::DOUBLE)");
  check(in(4,
           {Expression::literal_date32(k1994).value(),
            Expression::literal_date32(k1994 + 166).value()}),
        "d IN (DATE '1994-01-01', DATE '1994-01-01' + 166)");
  check(in(5,
           {Expression::literal_string("v000").value(),
            Expression::literal_string("v050").value(),
            Expression::literal_string("v099").value()}),
        "s IN ('v000', 'v050', 'v099')");

  // Terms joined by AND: two of one column, one with its literal on the left, and an IN list.
  auto const n = scan.column(2).value();
  check(Expression::literal_int32(40)
          .value()
          .compare(Comparison::less_equal, n)
          .value()
          .and_(n.compare(Comparison::less, Expression::literal_int32(60).value()).value())
          .value()
          .and_(scan.column(5)
                  .value()
                  .compare(Comparison::not_equal, Expression::literal_string("v055").value())
                  .value())
          .value()
          .and_(in(4,
                   {Expression::literal_date32(k1994 + 140).value(),
                    Expression::literal_date32(k1994 + 166).value(),
                    Expression::literal_date32(k1994 + 185).value()}))
          .value(),
        "40 <= n AND n < 60 AND s != 'v055' AND "
        "d IN (DATE '1994-01-01' + 140, DATE '1994-01-01' + 166, DATE '1994-01-01' + 185)");
}

TEST_CASE("a scan with a predicate applies the runtime filter that the join above it builds",
          "[plan][tpch_plan]")
{
  using namespace sirius;
  Field columns[]         = {{"l_partkey", DataType::int64, true},
                             {"l_extendedprice", DataType::float64, true},
                             {"l_shipdate", DataType::date32, true}};
  RuntimeFilter filters[] = {{kPartFilter, 0, FilterWait::build}};
  auto const scan =
    PlanNode::scan_parquet_splits(
      "lineitem", {{share_of(tpch().lineitem(), 0, 1)}}, Schema::create(columns).value(), filters)
      .value();
  auto const recent = scan
                        .scan_predicate(scan.column(2)
                                          .value()
                                          .compare(Comparison::greater_equal,
                                                   Expression::literal_date32(k1995).value())
                                          .value())
                        .value();
  auto const whole =
    filtered_final(filtered_partial(recent, small_parts({share_of(tpch().part(), 0, 1)})));
  std::vector<stage> stages;
  stages.push_back({Plan::create_instance(WorkerSet::create("all", 1).value().at(0),
                                          whole.output("result").value())
                      .value(),
                    0,
                    false});

  auto con = engine_connection();
  con.BeginTransaction();
  {
    // The endpoint applies the join's filter to the rows the scan's predicate kept.
    auto const body = lower_instance_plan(*stages[0].plan.c_plan(), instance_bindings{})
                        .spec.operators(*con.context);
    CHECK(operator_types(*body) == std::vector{T::MERGE_AGGREGATE,
                                               T::UNGROUPED_AGGREGATE,
                                               T::HASH_JOIN,
                                               T::CONCAT,
                                               T::PARTITION,
                                               T::DYNAMIC_FILTER,
                                               T::GPU_SCAN});
  }
  con.Rollback();

  auto cpu            = cpu_connection();
  auto const expected = rows_of(*cpu.Query(
    "SELECT count(*), sum(l_extendedprice) FROM read_parquet('" + tpch().lineitem() +
    "'), read_parquet('" + tpch().part() +
    "') WHERE l_partkey = p_partkey AND p_size = 1 AND l_shipdate >= DATE '1995-01-01'"));
  REQUIRE(expected[0][0].GetValue<std::int64_t>() > 0);
  check_rows(run_stages(stages, 1, {}, 69), expected);
}

TEST_CASE("TPC-H query 1 as a plan on one worker returns DuckDB's rows", "[plan][tpch_plan]")
{
  using namespace sirius;
  auto const one   = WorkerSet::create("all", 1).value();
  auto const whole = q1_sorted(q1_final(q1_partial({share_of(tpch().lineitem(), 0, 1)})));
  std::vector<stage> stages;
  stages.push_back(
    {Plan::create_instance(one.at(0), whole.output("result").value()).value(), 0, false});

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
    auto const sink    = partial.exchange_sink(1, Exchange::hash({0, 1}, finals)).value();
    stages.push_back({Plan::create_instance(scans.at(worker), sink).value(), worker, false});
  }
  REQUIRE(states->size() == 13);
  std::optional<Schema> merged;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const final_rows = q1_final(
      PlanNode::exchange_source(1, *states, Exchange::hash({0, 1}, finals), scans).value());
    merged          = final_rows.schema();
    auto const sink = final_rows.exchange_sink(2, Exchange::gather(root)).value();
    stages.push_back({Plan::create_instance(finals.at(worker), sink).value(), worker, true});
  }
  auto const sorted =
    q1_sorted(PlanNode::exchange_source(2, *merged, Exchange::gather(root), finals).value());
  stages.push_back(
    {Plan::create_instance(root.at(0), sorted.output("result").value()).value(), 1, true});

  check_rows(
    run_stages(stages, 4, {{"scan", {0, 1, 2, 3}}, {"final", {0, 1, 2, 3}}, {"root", {1}}}, 12),
    q1_expected());
}

TEST_CASE("TPC-H query 12 as a plan on one worker returns DuckDB's rows", "[plan][tpch_plan]")
{
  using namespace sirius;
  auto const one = WorkerSet::create("all", 1).value();
  auto const whole =
    q12_sorted(q12_final(q12_partial(q12_orders({share_of(tpch().orders(), 0, 1)}),
                                     q12_lineitem({share_of(tpch().lineitem(), 0, 1)}))));
  auto const plan = Plan::create_instance(one.at(0), whole.output("result").value()).value();

  // The sides of the join are the plan's: orders, read as it is, probes; the filtered lineitem
  // builds. The lowering swaps nothing.
  {
    auto con = engine_connection();
    con.BeginTransaction();
    auto const body =
      lower_instance_plan(*plan.c_plan(), instance_bindings{}).spec.operators(*con.context);
    auto const* join = body.get();
    while (join->type != T::HASH_JOIN) {
      REQUIRE(join->children.size() == 1);
      join = join->children[0].get();
    }
    REQUIRE(join->children.size() == 2);
    auto const probe = operator_types(*join->children[0]);
    auto const build = operator_types(*join->children[1]);
    CHECK(probe.back() == T::GPU_SCAN);
    CHECK(std::find(probe.begin(), probe.end(), T::FILTER) == probe.end());
    CHECK(build.back() == T::GPU_SCAN);
    CHECK(std::find(build.begin(), build.end(), T::FILTER) != build.end());
    con.Rollback();
  }

  std::vector<stage> stages;
  stages.push_back({plan, 0, false});
  auto const expected = q12_expected();
  REQUIRE(expected.size() == 2);
  check_rows(run_stages(stages, 1, {}, 121), expected);
}

TEST_CASE("TPC-H query 12 as stages on 4 workers returns DuckDB's rows", "[plan][tpch_plan]")
{
  using namespace sirius;
  // The stages a StarRocks frontend plans for it: 4 scans of orders and 4 of lineitem, each
  // hashed on the order key to 4 joins with the partial counts, hashed on the ship mode to 4
  // final counts, gathered to the root, which sorts (see query 1).
  auto const order_scans = WorkerSet::create("orders", 4).value();
  auto const line_scans  = WorkerSet::create("lineitem", 4).value();
  auto const joins       = WorkerSet::create("join", 4).value();
  auto const finals      = WorkerSet::create("final", 4).value();
  auto const root        = WorkerSet::create("root", 1).value();
  std::vector<stage> stages;
  std::optional<Schema> orders;
  std::optional<Schema> lines;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const scan = q12_orders({share_of(tpch().orders(), worker, 4)});
    orders          = scan.schema();
    stages.push_back(
      {Plan::create_instance(order_scans.at(worker),
                             scan.exchange_sink(1, Exchange::hash({0}, joins)).value())
         .value(),
       worker,
       false});
  }
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q12_lineitem({share_of(tpch().lineitem(), worker, 4)});
    lines           = rows.schema();
    stages.push_back(
      {Plan::create_instance(line_scans.at(worker),
                             rows.exchange_sink(2, Exchange::hash({0}, joins)).value())
         .value(),
       worker,
       false});
  }
  std::optional<Schema> states;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const partial = q12_partial(
      PlanNode::exchange_source(1, *orders, Exchange::hash({0}, joins), order_scans).value(),
      PlanNode::exchange_source(2, *lines, Exchange::hash({0}, joins), line_scans).value());
    states = partial.schema();
    stages.push_back(
      {Plan::create_instance(joins.at(worker),
                             partial.exchange_sink(3, Exchange::hash({0}, finals)).value())
         .value(),
       worker,
       true});
  }
  std::optional<Schema> merged;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const counts =
      q12_final(PlanNode::exchange_source(3, *states, Exchange::hash({0}, finals), joins).value());
    merged = counts.schema();
    stages.push_back({Plan::create_instance(finals.at(worker),
                                            counts.exchange_sink(4, Exchange::gather(root)).value())
                        .value(),
                      worker,
                      true});
  }
  auto const sorted =
    q12_sorted(PlanNode::exchange_source(4, *merged, Exchange::gather(root), finals).value());
  stages.push_back(
    {Plan::create_instance(root.at(0), sorted.output("result").value()).value(), 3, true});

  auto const text = stages[8].plan.describe().value();
  INFO(text);
  CHECK(
    text.contains("      └─ HashJoin inner [o_orderkey] = build [l_orderkey]\n"
                  "         ├─ ExchangeSource x1 hash(o_orderkey) <- S1 senders=orders[4]\n"
                  "         └─ ExchangeSource x2 hash(l_orderkey) <- S2 senders=lineitem[4]\n"));

  check_rows(run_stages(stages,
                        4,
                        {{"orders", {0, 1, 2, 3}},
                         {"lineitem", {0, 1, 2, 3}},
                         {"join", {0, 1, 2, 3}},
                         {"final", {0, 1, 2, 3}},
                         {"root", {3}}},
                        122),
             q12_expected());
}

TEST_CASE("TPC-H query 12 with a broadcast build side on 4 workers returns DuckDB's rows",
          "[plan][tpch_plan]")
{
  using namespace sirius;
  // The stages a StarRocks 4.1.8 frontend plans for it over Iceberg tables: 4 scans of lineitem,
  // each broadcast to 4 joins; each join probes with its own scan of orders.
  auto const line_scans = WorkerSet::create("lineitem", 4).value();
  auto const joins      = WorkerSet::create("join", 4).value();
  auto const finals     = WorkerSet::create("final", 4).value();
  auto const root       = WorkerSet::create("root", 1).value();
  std::vector<stage> stages;
  std::optional<Schema> lines;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q12_lineitem({share_of(tpch().lineitem(), worker, 4)});
    lines           = rows.schema();
    stages.push_back(
      {Plan::create_instance(line_scans.at(worker),
                             rows.exchange_sink(1, Exchange::broadcast(joins)).value())
         .value(),
       worker,
       false});
  }
  CHECK(stages[0].plan.describe().value().contains("ExchangeSink x1 broadcast -> join[4]"));
  std::optional<Schema> states;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const partial = q12_partial(
      q12_orders({share_of(tpch().orders(), worker, 4)}),
      PlanNode::exchange_source(1, *lines, Exchange::broadcast(joins), line_scans).value());
    states = partial.schema();
    stages.push_back(
      {Plan::create_instance(joins.at(worker),
                             partial.exchange_sink(2, Exchange::hash({0}, finals)).value())
         .value(),
       worker,
       true});
  }
  std::optional<Schema> merged;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const counts =
      q12_final(PlanNode::exchange_source(2, *states, Exchange::hash({0}, finals), joins).value());
    merged = counts.schema();
    stages.push_back({Plan::create_instance(finals.at(worker),
                                            counts.exchange_sink(3, Exchange::gather(root)).value())
                        .value(),
                      worker,
                      true});
  }
  auto const sorted =
    q12_sorted(PlanNode::exchange_source(3, *merged, Exchange::gather(root), finals).value());
  stages.push_back(
    {Plan::create_instance(root.at(0), sorted.output("result").value()).value(), 3, true});

  check_rows(
    run_stages(
      stages,
      4,
      {{"lineitem", {0, 1, 2, 3}}, {"join", {0, 1, 2, 3}}, {"final", {0, 1, 2, 3}}, {"root", {3}}},
      123),
    q12_expected());
}

TEST_CASE("TPC-H query 14 as a plan on one worker returns DuckDB's row", "[plan][tpch_plan]")
{
  using namespace sirius;
  auto const one   = WorkerSet::create("all", 1).value();
  auto const whole = q14_final(q14_partial(q14_lineitem({share_of(tpch().lineitem(), 0, 1)}),
                                           q14_part({share_of(tpch().part(), 0, 1)})));
  std::vector<stage> stages;
  stages.push_back(
    {Plan::create_instance(one.at(0), whole.output("result").value()).value(), 0, false});

  auto const rows = run_stages(stages, 1, {}, 141);
  REQUIRE(rows.size() == 1);
  CHECK(rows[0][0].GetValue<double>() == Catch::Approx(q14_expected()).epsilon(1e-9));
}

TEST_CASE("TPC-H query 14 as stages on 4 workers returns DuckDB's row", "[plan][tpch_plan]")
{
  using namespace sirius;
  // The stages a StarRocks frontend plans for it: 4 scans of lineitem and 4 of part, each hashed
  // on the part key to 4 joins with the partial sums, gathered to the root, which has the final
  // sums and divides them.
  auto const line_scans = WorkerSet::create("lineitem", 4).value();
  auto const part_scans = WorkerSet::create("part", 4).value();
  auto const joins      = WorkerSet::create("join", 4).value();
  auto const root       = WorkerSet::create("root", 1).value();
  std::vector<stage> stages;
  std::optional<Schema> lines;
  std::optional<Schema> parts;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q14_lineitem({share_of(tpch().lineitem(), worker, 4)});
    lines           = rows.schema();
    stages.push_back(
      {Plan::create_instance(line_scans.at(worker),
                             rows.exchange_sink(1, Exchange::hash({0}, joins)).value())
         .value(),
       worker,
       false});
  }
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q14_part({share_of(tpch().part(), worker, 4)});
    parts           = rows.schema();
    stages.push_back(
      {Plan::create_instance(part_scans.at(worker),
                             rows.exchange_sink(2, Exchange::hash({0}, joins)).value())
         .value(),
       worker,
       false});
  }
  std::optional<Schema> states;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const partial = q14_partial(
      PlanNode::exchange_source(1, *lines, Exchange::hash({0}, joins), line_scans).value(),
      PlanNode::exchange_source(2, *parts, Exchange::hash({0}, joins), part_scans).value());
    states = partial.schema();
    stages.push_back({Plan::create_instance(
                        joins.at(worker), partial.exchange_sink(3, Exchange::gather(root)).value())
                        .value(),
                      worker,
                      true});
  }
  auto const share =
    q14_final(PlanNode::exchange_source(3, *states, Exchange::gather(root), joins).value());
  stages.push_back(
    {Plan::create_instance(root.at(0), share.output("result").value()).value(), 1, true});

  auto const part_text = stages[4].plan.describe().value();
  INFO(part_text);
  CHECK(part_text.contains("e0 = e1 IS NOT NULL\n"));
  CHECK(
    part_text.contains("ExchangeSink x2 hash(p_partkey) -> join[4]\n"
                       "└─ Filter(e0)\n"));
  auto const join_text = stages[8].plan.describe().value();
  INFO(join_text);
  CHECK(join_text.contains(" LIKE \"PROMO%\"\n"));
  CHECK(
    join_text.contains("      └─ HashJoin inner [l_partkey] = build [p_partkey]\n"
                       "         ├─ ExchangeSource x1 hash(l_partkey) <- S1 senders=lineitem[4]\n"
                       "         └─ ExchangeSource x2 hash(p_partkey) <- S2 senders=part[4]\n"));
  CHECK(stages[12].plan.describe().value().contains(" / "));

  auto const rows = run_stages(
    stages,
    4,
    {{"lineitem", {0, 1, 2, 3}}, {"part", {0, 1, 2, 3}}, {"join", {0, 1, 2, 3}}, {"root", {1}}},
    142);
  REQUIRE(rows.size() == 1);
  CHECK(rows[0][0].GetValue<double>() == Catch::Approx(q14_expected()).epsilon(1e-9));
}

TEST_CASE("TPC-H query 15 as stages on 4 workers returns DuckDB's row", "[plan][tpch_plan]")
{
  using namespace sirius;
  // The stages a StarRocks frontend plans for a hinted form of it that returns one supplier: 4
  // scans of lineitem with the partial sums of the revenue by supplier, hashed on the supplier
  // key to 4 final sums that each keep their largest; gathered to one worker that keeps the
  // largest of them, and broadcast from it to 4 joins that each scan supplier and sort;
  // gathered to the root, which sorts again (the frontend merges ordered streams at both
  // gathers; see query 1).
  auto const line_scans = WorkerSet::create("lineitem", 4).value();
  auto const finals     = WorkerSet::create("final", 4).value();
  auto const top        = WorkerSet::create("top", 1).value();
  auto const joins      = WorkerSet::create("join", 4).value();
  auto const root       = WorkerSet::create("root", 1).value();
  std::vector<stage> stages;
  std::optional<Schema> states;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const partial = q15_partial({share_of(tpch().lineitem(), worker, 4)});
    states             = partial.schema();
    stages.push_back(
      {Plan::create_instance(line_scans.at(worker),
                             partial.exchange_sink(1, Exchange::hash({0}, finals)).value())
         .value(),
       worker,
       false});
  }
  std::optional<Schema> sums;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const first = q15_final(
      PlanNode::exchange_source(1, *states, Exchange::hash({0}, finals), line_scans).value());
    sums = first.schema();
    stages.push_back({Plan::create_instance(finals.at(worker),
                                            first.exchange_sink(2, Exchange::gather(top)).value())
                        .value(),
                      worker,
                      true});
  }
  auto const largest =
    q15_largest(PlanNode::exchange_source(2, *sums, Exchange::gather(top), finals).value());
  stages.push_back(
    {Plan::create_instance(top.at(0), largest.exchange_sink(3, Exchange::broadcast(joins)).value())
       .value(),
     3,
     true});
  std::optional<Schema> suppliers;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q15_supplier(
      {share_of(tpch().supplier(worker), 0, 1)},
      PlanNode::exchange_source(3, largest.schema(), Exchange::broadcast(joins), top).value());
    suppliers = rows.schema();
    stages.push_back({Plan::create_instance(joins.at(worker),
                                            rows.exchange_sink(4, Exchange::gather(root)).value())
                        .value(),
                      worker,
                      true});
  }
  auto const sorted =
    q15_sorted(PlanNode::exchange_source(4, *suppliers, Exchange::gather(root), joins).value());
  stages.push_back(
    {Plan::create_instance(root.at(0), sorted.output("result").value()).value(), 0, true});

  auto const top_text = stages[8].plan.describe().value();
  INFO(top_text);
  CHECK(
    top_text.contains("Stage S3 instance top#0\n"
                      "ExchangeSink x3 broadcast -> join[4]\n"
                      "└─ Filter(e0)\n"
                      "   └─ TopN 1 [total_revenue desc]\n"
                      "      └─ ExchangeSource x2 gather <- S2 senders=final[4]\n"));
  CHECK(stages[9].plan.describe().value().contains(
    "         └─ ExchangeSource x3 broadcast <- S3 senders=top[1]\n"));

  auto const expected = q15_expected();
  REQUIRE(expected.size() == 1);
  check_rows(run_stages(stages,
                        4,
                        {{"lineitem", {0, 1, 2, 3}},
                         {"final", {0, 1, 2, 3}},
                         {"top", {3}},
                         {"join", {0, 1, 2, 3}},
                         {"root", {0}}},
                        152),
             expected);
}

TEST_CASE("TPC-H query 18 as stages on 4 workers returns DuckDB's rows", "[plan][tpch_plan]")
{
  using namespace sirius;
  // The stages a StarRocks frontend plans for a hinted form of it: 4 scans of lineitem with the
  // partial sums of the quantity by order, hashed on the order key to 4 final sums that keep the
  // large orders. Those are broadcast to 4 joins that each scan orders, and their rows to 4
  // joins that each scan customer and keep the first 100 of their partial sums by the query's
  // keys; hashed on the keys to 4 final sums that keep their first 100, gathered to the root,
  // which keeps the first 100 of them all (the frontend merges ordered streams there; see
  // query 1).
  auto const line_scans = WorkerSet::create("lineitem", 4).value();
  auto const large      = WorkerSet::create("large", 4).value();
  auto const order_join = WorkerSet::create("orders", 4).value();
  auto const customers  = WorkerSet::create("customer", 4).value();
  auto const finals     = WorkerSet::create("final", 4).value();
  auto const root       = WorkerSet::create("root", 1).value();
  std::vector<stage> stages;
  std::optional<Schema> quantities;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const partial = q18_partial_quantity({share_of(tpch().lineitem(), worker, 4)});
    quantities         = partial.schema();
    stages.push_back(
      {Plan::create_instance(line_scans.at(worker),
                             partial.exchange_sink(1, Exchange::hash({0}, large)).value())
         .value(),
       worker,
       false});
  }
  std::optional<Schema> large_orders;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const kept = q18_large_orders(
      PlanNode::exchange_source(1, *quantities, Exchange::hash({0}, large), line_scans).value());
    large_orders = kept.schema();
    stages.push_back(
      {Plan::create_instance(large.at(worker),
                             kept.exchange_sink(2, Exchange::broadcast(order_join)).value())
         .value(),
       worker,
       true});
  }
  std::optional<Schema> orders;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q18_orders(
      {share_of(tpch().orders(), worker, 4)},
      PlanNode::exchange_source(2, *large_orders, Exchange::broadcast(order_join), large).value());
    orders = rows.schema();
    stages.push_back(
      {Plan::create_instance(order_join.at(worker),
                             rows.exchange_sink(3, Exchange::broadcast(customers)).value())
         .value(),
       worker,
       true});
  }
  // A top-N above a partial aggregate is right because every group is whole on one worker: the
  // shares of customer are disjoint, and every worker has all of the build side.
  std::optional<Schema> states;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const partial = q18_partial(
      {share_of(tpch().customer(), worker, 4)},
      PlanNode::exchange_source(3, *orders, Exchange::broadcast(customers), order_join).value());
    states = partial.schema();
    stages.push_back({Plan::create_instance(
                        customers.at(worker),
                        partial.exchange_sink(4, Exchange::hash({0, 1, 2, 3, 4}, finals)).value())
                        .value(),
                      worker,
                      true});
  }
  std::optional<Schema> merged;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const sums = q18_final(
      PlanNode::exchange_source(4, *states, Exchange::hash({0, 1, 2, 3, 4}, finals), customers)
        .value());
    merged = sums.schema();
    stages.push_back({Plan::create_instance(finals.at(worker),
                                            sums.exchange_sink(5, Exchange::gather(root)).value())
                        .value(),
                      worker,
                      true});
  }
  auto const first =
    q18_first(PlanNode::exchange_source(5, *merged, Exchange::gather(root), finals).value());
  stages.push_back(
    {Plan::create_instance(root.at(0), first.output("result").value()).value(), 2, true});

  auto const large_text = stages[4].plan.describe().value();
  INFO(large_text);
  CHECK(
    large_text.contains("ExchangeSink x2 broadcast -> orders[4]\n"
                        "└─ Filter(e0)\n"
                        "   └─ Aggregate final keys=[l_orderkey] measures=[sum(quantity)]\n"));
  auto const customer_text = stages[12].plan.describe().value();
  INFO(customer_text);
  CHECK(customer_text.contains(
    "└─ TopN 100 [o_totalprice desc, o_orderdate asc nulls first]\n"
    "   └─ Aggregate partial keys=[c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice] "
    "measures=[sum(quantity)]\n"));
  CHECK(
    customer_text.contains("         └─ HashJoin inner [c_custkey] = build [o_custkey]\n"
                           "            ├─ Filter(e"));

  auto const expected = q18_expected();
  REQUIRE(expected.size() == 100);
  check_rows(run_stages(stages,
                        4,
                        {{"lineitem", {0, 1, 2, 3}},
                         {"large", {0, 1, 2, 3}},
                         {"orders", {0, 1, 2, 3}},
                         {"customer", {0, 1, 2, 3}},
                         {"final", {0, 1, 2, 3}},
                         {"root", {2}}},
                        182),
             expected);
}

TEST_CASE("TPC-H query 3 as stages on 4 workers returns DuckDB's rows", "[plan][tpch_plan]")
{
  using namespace sirius;
  // The stages a StarRocks frontend plans for it: 4 scans each of lineitem, orders and customer.
  // orders and customer are hashed on the customer key to 4 joins, and their rows on the order
  // key, as lineitem is, to 4 joins with the revenue by order in one phase, that keep their
  // first 10; gathered to the root, which keeps the first 10 of them all (the frontend merges
  // ordered streams there; see query 1).
  auto const line_scans     = WorkerSet::create("lineitem", 4).value();
  auto const order_scans    = WorkerSet::create("orders", 4).value();
  auto const customer_scans = WorkerSet::create("customer", 4).value();
  auto const order_joins    = WorkerSet::create("customer_orders", 4).value();
  auto const revenues       = WorkerSet::create("revenue", 4).value();
  auto const root           = WorkerSet::create("root", 1).value();
  std::vector<stage> stages;
  std::optional<Schema> lines;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q3_lineitem({share_of(tpch().lineitem(), worker, 4)});
    lines           = rows.schema();
    stages.push_back(
      {Plan::create_instance(line_scans.at(worker),
                             rows.exchange_sink(2, Exchange::hash({0}, revenues)).value())
         .value(),
       worker,
       false});
  }
  std::optional<Schema> orders;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q3_orders({share_of(tpch().orders(), worker, 4)});
    orders          = rows.schema();
    stages.push_back(
      {Plan::create_instance(order_scans.at(worker),
                             rows.exchange_sink(4, Exchange::hash({1}, order_joins)).value())
         .value(),
       worker,
       false});
  }
  std::optional<Schema> customers;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q3_customer({share_of(tpch().customer(), worker, 4)});
    customers       = rows.schema();
    stages.push_back(
      {Plan::create_instance(customer_scans.at(worker),
                             rows.exchange_sink(7, Exchange::hash({0}, order_joins)).value())
         .value(),
       worker,
       false});
  }
  std::optional<Schema> customer_orders;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q3_customer_orders(
      PlanNode::exchange_source(4, *orders, Exchange::hash({1}, order_joins), order_scans).value(),
      PlanNode::exchange_source(7, *customers, Exchange::hash({0}, order_joins), customer_scans)
        .value());
    customer_orders = rows.schema();
    stages.push_back(
      {Plan::create_instance(order_joins.at(worker),
                             rows.exchange_sink(10, Exchange::hash({0}, revenues)).value())
         .value(),
       worker,
       true});
  }
  // One phase is right because both inputs of the join are hashed on the order key: every row
  // of a group is on one worker.
  std::optional<Schema> firsts;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const first = q3_revenue(
      PlanNode::exchange_source(2, *lines, Exchange::hash({0}, revenues), line_scans).value(),
      PlanNode::exchange_source(10, *customer_orders, Exchange::hash({0}, revenues), order_joins)
        .value());
    firsts = first.schema();
    stages.push_back({Plan::create_instance(revenues.at(worker),
                                            first.exchange_sink(15, Exchange::gather(root)).value())
                        .value(),
                      worker,
                      true});
  }
  REQUIRE(firsts->field(2).value().type == DataType::int32);
  auto const result =
    q3_result(PlanNode::exchange_source(15, *firsts, Exchange::gather(root), revenues).value());
  stages.push_back(
    {Plan::create_instance(root.at(0), result.output("result").value()).value(), 1, true});

  auto const revenue_text = stages[16].plan.describe().value();
  INFO(revenue_text);
  CHECK(
    revenue_text.contains("ExchangeSink x15 gather -> root[1]\n"
                          "└─ TopN 10 [revenue desc, o_orderdate asc nulls first]\n"
                          "   └─ Aggregate single keys=[l_orderkey, o_orderdate, o_shippriority] "
                          "measures=[sum(revenue)]\n"));
  CHECK(revenue_text.contains(
    "         └─ HashJoin inner [l_orderkey] = build [o_orderkey]\n"
    "            ├─ ExchangeSource x2 hash(l_orderkey) <- S2 senders=lineitem[4]\n"
    "            └─ ExchangeSource x10 hash(o_orderkey) <- S10 senders=customer_orders[4]\n"));

  check_rows(run_stages(stages,
                        4,
                        {{"lineitem", {0, 1, 2, 3}},
                         {"orders", {0, 1, 2, 3}},
                         {"customer", {0, 1, 2, 3}},
                         {"customer_orders", {0, 1, 2, 3}},
                         {"revenue", {0, 1, 2, 3}},
                         {"root", {1}}},
                        32),
             q3_expected());
}

TEST_CASE("TPC-H query 10 as stages on 4 workers returns DuckDB's rows", "[plan][tpch_plan]")
{
  using namespace sirius;
  // The stages a StarRocks frontend plans for a hinted form of it: 4 scans of orders, broadcast
  // to 4 joins that each scan lineitem, with the partial sums of the revenue by customer; hashed
  // on the customer key to 4 final sums, broadcast to 4 joins that each scan customer. Their
  // rows probe the nations, which one worker scans and broadcasts, for the partial sums by the
  // query's 7 keys; hashed on the keys to 4 final sums that keep their first 20, gathered to the
  // root, which keeps the first 20 of them all (the frontend merges ordered streams there; see
  // query 1).
  auto const order_scans = WorkerSet::create("orders", 4).value();
  auto const line_joins  = WorkerSet::create("lineitem", 4).value();
  auto const revenues    = WorkerSet::create("revenue", 4).value();
  auto const nation_scan = WorkerSet::create("nation", 1).value();
  auto const customers   = WorkerSet::create("customer", 4).value();
  auto const finals      = WorkerSet::create("final", 4).value();
  auto const root        = WorkerSet::create("root", 1).value();
  std::vector<stage> stages;
  std::optional<Schema> orders;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q10_orders({share_of(tpch().orders(), worker, 4)});
    orders          = rows.schema();
    stages.push_back(
      {Plan::create_instance(order_scans.at(worker),
                             rows.exchange_sink(5, Exchange::broadcast(line_joins)).value())
         .value(),
       worker,
       false});
  }
  std::optional<Schema> revenue_states;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const partial = q10_partial_revenue(
      {share_of(tpch().lineitem(), worker, 4)},
      PlanNode::exchange_source(5, *orders, Exchange::broadcast(line_joins), order_scans).value());
    revenue_states = partial.schema();
    stages.push_back(
      {Plan::create_instance(line_joins.at(worker),
                             partial.exchange_sink(9, Exchange::hash({0}, revenues)).value())
         .value(),
       worker,
       true});
  }
  std::optional<Schema> revenue;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const sums = q10_revenue(
      PlanNode::exchange_source(9, *revenue_states, Exchange::hash({0}, revenues), line_joins)
        .value());
    revenue = sums.schema();
    stages.push_back(
      {Plan::create_instance(revenues.at(worker),
                             sums.exchange_sink(11, Exchange::broadcast(customers)).value())
         .value(),
       worker,
       true});
  }
  auto const nations = q10_nation({share_of(tpch().nation(), 0, 1)});
  stages.push_back(
    {Plan::create_instance(nation_scan.at(0),
                           nations.exchange_sink(15, Exchange::broadcast(customers)).value())
       .value(),
     2,
     false});
  // Every customer is joined once: the shares of customer are disjoint, and every worker has all
  // of both build sides.
  std::optional<Schema> states;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const partial = q10_partial(
      {share_of(tpch().customer(), worker, 4)},
      PlanNode::exchange_source(11, *revenue, Exchange::broadcast(customers), revenues).value(),
      PlanNode::exchange_source(15, nations.schema(), Exchange::broadcast(customers), nation_scan)
        .value());
    states = partial.schema();
    stages.push_back(
      {Plan::create_instance(
         customers.at(worker),
         partial.exchange_sink(19, Exchange::hash({0, 1, 2, 3, 4, 5, 6}, finals)).value())
         .value(),
       worker,
       true});
  }
  REQUIRE(states->field(2).value().type == DataType::float64);
  std::optional<Schema> firsts;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const first =
      q10_final(PlanNode::exchange_source(
                  19, *states, Exchange::hash({0, 1, 2, 3, 4, 5, 6}, finals), customers)
                  .value());
    firsts = first.schema();
    stages.push_back({Plan::create_instance(finals.at(worker),
                                            first.exchange_sink(22, Exchange::gather(root)).value())
                        .value(),
                      worker,
                      true});
  }
  auto const result =
    q10_result(PlanNode::exchange_source(22, *firsts, Exchange::gather(root), finals).value());
  stages.push_back(
    {Plan::create_instance(root.at(0), result.output("result").value()).value(), 1, true});

  auto const nation_text = stages[12].plan.describe().value();
  INFO(nation_text);
  CHECK(
    nation_text.contains("ExchangeSink x15 broadcast -> customer[4]\n"
                         "└─ Filter(e0)\n"));
  auto const customer_text = stages[13].plan.describe().value();
  INFO(customer_text);
  CHECK(customer_text.contains(
    "└─ Aggregate partial keys=[c_custkey, c_name, c_acctbal, c_phone, n_name, c_address, "
    "c_comment] measures=[sum(revenue)]\n"));
  CHECK(customer_text.contains("      └─ HashJoin inner [c_nationkey] = build [n_nationkey]\n"));
  CHECK(customer_text.contains("         │  └─ HashJoin inner [c_custkey] = build [o_custkey]\n"));
  CHECK(
    customer_text.contains("         └─ ExchangeSource x15 broadcast <- S15 senders=nation[1]\n"));

  check_rows(run_stages(stages,
                        4,
                        {{"orders", {0, 1, 2, 3}},
                         {"lineitem", {0, 1, 2, 3}},
                         {"revenue", {0, 1, 2, 3}},
                         {"nation", {2}},
                         {"customer", {0, 1, 2, 3}},
                         {"final", {0, 1, 2, 3}},
                         {"root", {1}}},
                        102),
             q10_expected());
}

TEST_CASE("TPC-H query 19 as stages on 4 workers returns DuckDB's row", "[plan][tpch_plan]")
{
  using namespace sirius;
  // The stages a StarRocks frontend plans for it: 4 scans of lineitem and 4 of part, each hashed
  // on the part key to 4 joins. The join's condition beyond the part key is a filter above it,
  // under the partial sum; gathered to the root, which has the final sum.
  auto const line_scans = WorkerSet::create("lineitem", 4).value();
  auto const part_scans = WorkerSet::create("part", 4).value();
  auto const joins      = WorkerSet::create("join", 4).value();
  auto const root       = WorkerSet::create("root", 1).value();
  std::vector<stage> stages;
  std::optional<Schema> lines;
  std::optional<Schema> parts;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q19_lineitem({share_of(tpch().lineitem(), worker, 4)});
    lines           = rows.schema();
    stages.push_back(
      {Plan::create_instance(line_scans.at(worker),
                             rows.exchange_sink(2, Exchange::hash({0}, joins)).value())
         .value(),
       worker,
       false});
  }
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q19_part({share_of(tpch().part(), worker, 4)});
    parts           = rows.schema();
    stages.push_back(
      {Plan::create_instance(part_scans.at(worker),
                             rows.exchange_sink(4, Exchange::hash({0}, joins)).value())
         .value(),
       worker,
       false});
  }
  REQUIRE(parts->field(2).value().type == DataType::int32);
  std::optional<Schema> states;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const partial = q19_partial(
      PlanNode::exchange_source(2, *lines, Exchange::hash({0}, joins), line_scans).value(),
      PlanNode::exchange_source(4, *parts, Exchange::hash({0}, joins), part_scans).value());
    states = partial.schema();
    stages.push_back({Plan::create_instance(
                        joins.at(worker), partial.exchange_sink(8, Exchange::gather(root)).value())
                        .value(),
                      worker,
                      true});
  }
  auto const sum =
    q19_final(PlanNode::exchange_source(8, *states, Exchange::gather(root), joins).value());
  stages.push_back(
    {Plan::create_instance(root.at(0), sum.output("result").value()).value(), 3, true});

  auto const join_text = stages[8].plan.describe().value();
  INFO(join_text);
  CHECK(join_text.contains(
    "      └─ Filter(e5)\n"
    "         └─ HashJoin inner [l_partkey] = build [p_partkey]\n"
    "            ├─ ExchangeSource x2 hash(l_partkey) <- S2 senders=lineitem[4]\n"
    "            └─ ExchangeSource x4 hash(p_partkey) <- S4 senders=part[4]\n"));

  // The filter is its own operator, directly above the join, which has the CONCAT and PARTITION
  // of each of its sides under it: the join stage's body, lowered over the scans in place of the
  // exchanges, which only a built fragment declares.
  {
    auto const body = q19_partial(q19_lineitem({share_of(tpch().lineitem(), 0, 1)}),
                                  q19_part({share_of(tpch().part(), 0, 1)}));
    auto const plan = Plan::create_instance(root.at(0), body.output("result").value()).value();
    auto con        = engine_connection();
    con.BeginTransaction();
    CHECK(operator_types(*lower_instance_plan(*plan.c_plan(), instance_bindings{})
                            .spec.operators(*con.context)) == std::vector{T::UNGROUPED_AGGREGATE,
                                                                          T::PROJECTION,
                                                                          T::FILTER,
                                                                          T::HASH_JOIN,
                                                                          T::CONCAT,
                                                                          T::PARTITION,
                                                                          T::PROJECTION,
                                                                          T::FILTER,
                                                                          T::GPU_SCAN});
    con.Rollback();
  }

  auto const expected = q19_expected();
  REQUIRE(expected.size() == 1);
  REQUIRE_FALSE(expected[0][0].IsNull());
  check_rows(
    run_stages(
      stages,
      4,
      {{"lineitem", {0, 1, 2, 3}}, {"part", {0, 1, 2, 3}}, {"join", {0, 1, 2, 3}}, {"root", {3}}},
      192),
    expected);
}

TEST_CASE("TPC-H query 4 as stages on 4 workers returns DuckDB's rows", "[plan][tpch_plan]")
{
  using namespace sirius;
  // The stages a StarRocks frontend plans for a hinted form of it: 4 scans of the quarter's order
  // keys, broadcast to 4 left semi joins that each scan lineitem, so only the late lines of the
  // quarter's orders leave the scan; their distinct order keys, partial, hashed on the key to
  // the 4 workers that have the final distinct keys. Those are the build side of a second left
  // semi join, which the quarter's orders, scanned by 4 workers and hashed on the key, probe;
  // the partial counts by priority, hashed on it to 4 final counts that sort; gathered to the
  // root, which sorts again (the frontend merges ordered streams there; see query 1).
  auto const key_scans   = WorkerSet::create("keys", 4).value();
  auto const line_joins  = WorkerSet::create("lineitem", 4).value();
  auto const order_scans = WorkerSet::create("orders", 4).value();
  auto const joins       = WorkerSet::create("join", 4).value();
  auto const finals      = WorkerSet::create("final", 4).value();
  auto const root        = WorkerSet::create("root", 1).value();
  std::vector<stage> stages;
  std::optional<Schema> order_keys;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q4_orders({share_of(tpch().orders(), worker, 4)}, true);
    order_keys      = rows.schema();
    stages.push_back(
      {Plan::create_instance(key_scans.at(worker),
                             rows.exchange_sink(7, Exchange::broadcast(line_joins)).value())
         .value(),
       worker,
       false});
  }
  std::optional<Schema> late_keys;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const partial = q4_late_keys(
      {share_of(tpch().lineitem(), worker, 4)},
      PlanNode::exchange_source(7, *order_keys, Exchange::broadcast(line_joins), key_scans)
        .value());
    late_keys = partial.schema();
    stages.push_back(
      {Plan::create_instance(line_joins.at(worker),
                             partial.exchange_sink(11, Exchange::hash({0}, joins)).value())
         .value(),
       worker,
       true});
  }
  REQUIRE(late_keys->size() == 1);
  std::optional<Schema> orders;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q4_orders({share_of(tpch().orders(), worker, 4)}, false);
    orders          = rows.schema();
    stages.push_back(
      {Plan::create_instance(order_scans.at(worker),
                             rows.exchange_sink(2, Exchange::hash({0}, joins)).value())
         .value(),
       worker,
       false});
  }
  std::optional<Schema> states;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const partial = q4_partial(
      PlanNode::exchange_source(2, *orders, Exchange::hash({0}, joins), order_scans).value(),
      PlanNode::exchange_source(11, *late_keys, Exchange::hash({0}, joins), line_joins).value());
    states = partial.schema();
    stages.push_back(
      {Plan::create_instance(joins.at(worker),
                             partial.exchange_sink(16, Exchange::hash({0}, finals)).value())
         .value(),
       worker,
       true});
  }
  std::optional<Schema> counts;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const sorted =
      q4_final(PlanNode::exchange_source(16, *states, Exchange::hash({0}, finals), joins).value());
    counts = sorted.schema();
    stages.push_back({Plan::create_instance(
                        finals.at(worker), sorted.exchange_sink(19, Exchange::gather(root)).value())
                        .value(),
                      worker,
                      true});
  }
  auto const result =
    q4_sorted(PlanNode::exchange_source(19, *counts, Exchange::gather(root), finals).value());
  stages.push_back(
    {Plan::create_instance(root.at(0), result.output("result").value()).value(), 2, true});

  auto const line_text = stages[4].plan.describe().value();
  INFO(line_text);
  CHECK(
    line_text.contains("└─ Aggregate partial keys=[l_orderkey] measures=[]\n"
                       "   └─ HashJoin left_semi [l_orderkey] = build [o_orderkey]\n"));
  CHECK(line_text.contains("      └─ ExchangeSource x7 broadcast <- S7 senders=keys[4]\n"));
  auto const join_text = stages[12].plan.describe().value();
  INFO(join_text);
  CHECK(join_text.contains(
    "      └─ HashJoin left_semi [o_orderkey] = build [l_orderkey]\n"
    "         ├─ ExchangeSource x2 hash(o_orderkey) <- S2 senders=orders[4]\n"
    "         └─ Aggregate final keys=[l_orderkey] measures=[]\n"
    "            └─ ExchangeSource x11 hash(l_orderkey) <- S11 senders=lineitem[4]\n"));

  // Both joins are SEMI joins that keep the sides the plan states, and the aggregates without
  // measures are the halves of a GROUP BY: the join stage's body, lowered over the scans in
  // place of the exchanges, which only a built fragment declares.
  {
    auto const body = q4_partial(q4_orders({share_of(tpch().orders(), 0, 1)}, false),
                                 q4_late_keys({share_of(tpch().lineitem(), 0, 1)},
                                              q4_orders({share_of(tpch().orders(), 0, 1)}, true)));
    auto const plan = Plan::create_instance(root.at(0), body.output("result").value()).value();
    auto con        = engine_connection();
    con.BeginTransaction();
    {
      auto const lowered =
        lower_instance_plan(*plan.c_plan(), instance_bindings{}).spec.operators(*con.context);
      CHECK(operator_types(*lowered) == std::vector{T::HASH_GROUP_BY,
                                                    T::PROJECTION,
                                                    T::HASH_JOIN,
                                                    T::CONCAT,
                                                    T::PARTITION,
                                                    T::PROJECTION,
                                                    T::FILTER,
                                                    T::GPU_SCAN});
      auto const& join = lowered->children[0]->children[0]->Cast<op::sirius_physical_hash_join>();
      CHECK(join.join_type == duckdb::JoinType::SEMI);
      CHECK(join.types.size() == 2);
      // Its build side: the final distinct keys over the partial ones, over the first join.
      CHECK(operator_types(*join.children[1]) == std::vector{T::CONCAT,
                                                             T::PARTITION,
                                                             T::MERGE_GROUP_BY,
                                                             T::PARTITION,
                                                             T::HASH_GROUP_BY,
                                                             T::HASH_JOIN,
                                                             T::CONCAT,
                                                             T::PARTITION,
                                                             T::PROJECTION,
                                                             T::FILTER,
                                                             T::GPU_SCAN});
    }
    con.Rollback();
  }

  auto const expected = q4_expected();
  REQUIRE(expected.size() == 5);
  check_rows(run_stages(stages,
                        4,
                        {{"keys", {0, 1, 2, 3}},
                         {"lineitem", {0, 1, 2, 3}},
                         {"orders", {0, 1, 2, 3}},
                         {"join", {0, 1, 2, 3}},
                         {"final", {0, 1, 2, 3}},
                         {"root", {2}}},
                        42),
             expected);
}

TEST_CASE("TPC-H query 5 as stages on 4 workers returns DuckDB's rows", "[plan][tpch_plan]")
{
  using namespace sirius;
  // The stages a StarRocks frontend plans for a hinted form of it: one worker scans nation and
  // region, each broadcast to 4 joins that each scan supplier, and their rows, the region's
  // suppliers, are broadcast to the 4 joins that each scan lineitem. One worker scans region
  // again, gathered to one worker that scans nation and joins them, and its rows, the keys of
  // the region's nations, are broadcast to 4 left semi joins that each scan customer. Their rows
  // and the year's orders, scanned by 4 workers, are hashed on the customer key to 4 joins,
  // whose rows are broadcast to the lineitem joins: lineitem probes the suppliers, and its rows
  // the orders on the order key and the nation key. The partial sums by the nation's name are
  // hashed on it to 4 final sums that sort; gathered to the root, which sorts again (the
  // frontend merges ordered streams there; see query 1).
  auto const nation_scan     = WorkerSet::create("nation", 1).value();
  auto const region_scan     = WorkerSet::create("region", 1).value();
  auto const suppliers       = WorkerSet::create("supplier", 4).value();
  auto const order_scans     = WorkerSet::create("orders", 4).value();
  auto const customer_region = WorkerSet::create("customer_region", 1).value();
  auto const region_nations  = WorkerSet::create("region_nations", 1).value();
  auto const customers       = WorkerSet::create("customer", 4).value();
  auto const customer_orders = WorkerSet::create("customer_orders", 4).value();
  auto const line_joins      = WorkerSet::create("lineitem", 4).value();
  auto const finals          = WorkerSet::create("final", 4).value();
  auto const root            = WorkerSet::create("root", 1).value();
  std::vector<stage> stages;
  auto const nations = q5_nation({share_of(tpch().nation(), 0, 1)}, true);
  stages.push_back(
    {Plan::create_instance(nation_scan.at(0),
                           nations.exchange_sink(3, Exchange::broadcast(suppliers)).value())
       .value(),
     3,
     false});
  auto const region = q5_region({share_of(tpch().region(), 0, 1)});
  stages.push_back(
    {Plan::create_instance(region_scan.at(0),
                           region.exchange_sink(8, Exchange::broadcast(suppliers)).value())
       .value(),
     3,
     false});
  // Every supplier is joined once: supplier is 4 files, and every worker has all of both build
  // sides.
  std::optional<Schema> region_suppliers;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q5_supplier(
      {share_of(tpch().supplier(worker), 0, 1)},
      PlanNode::exchange_source(3, nations.schema(), Exchange::broadcast(suppliers), nation_scan)
        .value(),
      PlanNode::exchange_source(8, region.schema(), Exchange::broadcast(suppliers), region_scan)
        .value());
    region_suppliers = rows.schema();
    stages.push_back(
      {Plan::create_instance(suppliers.at(worker),
                             rows.exchange_sink(11, Exchange::broadcast(line_joins)).value())
         .value(),
       worker,
       true});
  }
  std::optional<Schema> orders;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q5_orders({share_of(tpch().orders(), worker, 4)});
    orders          = rows.schema();
    stages.push_back(
      {Plan::create_instance(order_scans.at(worker),
                             rows.exchange_sink(16, Exchange::hash({1}, customer_orders)).value())
         .value(),
       worker,
       false});
  }
  stages.push_back({Plan::create_instance(customer_region.at(0),
                                          q5_region({share_of(tpch().region(), 0, 1)})
                                            .exchange_sink(21, Exchange::gather(region_nations))
                                            .value())
                      .value(),
                    0,
                    false});
  auto const nation_keys =
    q5_region_nations({share_of(tpch().nation(), 0, 1)},
                      PlanNode::exchange_source(
                        21, region.schema(), Exchange::gather(region_nations), customer_region)
                        .value());
  stages.push_back(
    {Plan::create_instance(region_nations.at(0),
                           nation_keys.exchange_sink(24, Exchange::broadcast(customers)).value())
       .value(),
     2,
     true});
  std::optional<Schema> region_customers;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows =
      q5_customer({share_of(tpch().customer(), worker, 4)},
                  PlanNode::exchange_source(
                    24, nation_keys.schema(), Exchange::broadcast(customers), region_nations)
                    .value());
    region_customers = rows.schema();
    stages.push_back(
      {Plan::create_instance(customers.at(worker),
                             rows.exchange_sink(27, Exchange::hash({0}, customer_orders)).value())
         .value(),
       worker,
       true});
  }
  std::optional<Schema> region_orders;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q5_customer_orders(
      PlanNode::exchange_source(16, *orders, Exchange::hash({1}, customer_orders), order_scans)
        .value(),
      PlanNode::exchange_source(
        27, *region_customers, Exchange::hash({0}, customer_orders), customers)
        .value());
    region_orders = rows.schema();
    stages.push_back(
      {Plan::create_instance(customer_orders.at(worker),
                             rows.exchange_sink(30, Exchange::broadcast(line_joins)).value())
         .value(),
       worker,
       true});
  }
  REQUIRE(region_orders->field(1).value().type == DataType::int32);
  std::optional<Schema> states;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const partial = q5_partial(
      {share_of(tpch().lineitem(), worker, 4)},
      PlanNode::exchange_source(11, *region_suppliers, Exchange::broadcast(line_joins), suppliers)
        .value(),
      PlanNode::exchange_source(
        30, *region_orders, Exchange::broadcast(line_joins), customer_orders)
        .value());
    states = partial.schema();
    stages.push_back(
      {Plan::create_instance(line_joins.at(worker),
                             partial.exchange_sink(34, Exchange::hash({0}, finals)).value())
         .value(),
       worker,
       true});
  }
  std::optional<Schema> revenues;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const sorted = q5_final(
      PlanNode::exchange_source(34, *states, Exchange::hash({0}, finals), line_joins).value());
    revenues = sorted.schema();
    stages.push_back({Plan::create_instance(
                        finals.at(worker), sorted.exchange_sink(37, Exchange::gather(root)).value())
                        .value(),
                      worker,
                      true});
  }
  auto const result =
    q5_sorted(PlanNode::exchange_source(37, *revenues, Exchange::gather(root), finals).value());
  stages.push_back(
    {Plan::create_instance(root.at(0), result.output("result").value()).value(), 1, true});

  auto const customer_text = stages[12].plan.describe().value();
  INFO(customer_text);
  CHECK(customer_text.contains("HashJoin left_semi [c_nationkey] = build [n_nationkey]\n"));
  auto const line_text = stages[20].plan.describe().value();
  INFO(line_text);
  CHECK(line_text.contains(
    "HashJoin inner [l_orderkey, s_nationkey] = build [o_orderkey, c_nationkey]\n"));

  check_rows(run_stages(stages,
                        4,
                        {{"nation", {3}},
                         {"region", {3}},
                         {"supplier", {0, 1, 2, 3}},
                         {"orders", {0, 1, 2, 3}},
                         {"customer_region", {0}},
                         {"region_nations", {2}},
                         {"customer", {0, 1, 2, 3}},
                         {"customer_orders", {0, 1, 2, 3}},
                         {"lineitem", {0, 1, 2, 3}},
                         {"final", {0, 1, 2, 3}},
                         {"root", {1}}},
                        52),
             q5_expected());
}

TEST_CASE("TPC-H query 8 as stages on 4 workers returns DuckDB's rows", "[plan][tpch_plan]")
{
  using namespace sirius;
  // The stages a StarRocks frontend plans for a hinted form of it: one worker scans nation and
  // one region, each broadcast to 4 joins that each scan customer, whose rows, the keys of the
  // region's customers, are hashed on the customer key. 4 workers scan part, and one scans
  // nation, broadcast to 4 joins that each scan supplier; the parts and the suppliers are each
  // broadcast, by 4 senders, to the 4 joins that each scan lineitem, which probes the parts, and
  // its rows the suppliers. Their rows and the two years' orders, scanned by 4 workers, are
  // hashed on the order key to 4 joins, whose rows are hashed on the customer key to the 4 joins
  // with the customers. Those take the year of the order date, and their partial sums by it are
  // hashed on the year to 4 final sums that divide and sort; gathered to the root, which sorts
  // again (the frontend merges ordered streams there; see query 1).
  auto const customer_nation = WorkerSet::create("customer_nation", 1).value();
  auto const region_scan     = WorkerSet::create("region", 1).value();
  auto const customers       = WorkerSet::create("customer", 4).value();
  auto const order_scans     = WorkerSet::create("orders", 4).value();
  auto const part_scans      = WorkerSet::create("part", 4).value();
  auto const supplier_nation = WorkerSet::create("supplier_nation", 1).value();
  auto const suppliers       = WorkerSet::create("supplier", 4).value();
  auto const line_joins      = WorkerSet::create("lineitem", 4).value();
  auto const order_joins     = WorkerSet::create("order_lines", 4).value();
  auto const customer_joins  = WorkerSet::create("customer_orders", 4).value();
  auto const finals          = WorkerSet::create("final", 4).value();
  auto const root            = WorkerSet::create("root", 1).value();
  std::vector<stage> stages;
  auto const nations = q8_nation({share_of(tpch().nation(), 0, 1)});
  stages.push_back(
    {Plan::create_instance(customer_nation.at(0),
                           nations.exchange_sink(2, Exchange::broadcast(customers)).value())
       .value(),
     2,
     false});
  auto const region = q8_region({share_of(tpch().region(), 0, 1)});
  stages.push_back(
    {Plan::create_instance(region_scan.at(0),
                           region.exchange_sink(7, Exchange::broadcast(customers)).value())
       .value(),
     0,
     false});
  std::optional<Schema> region_customers;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q8_customer(
      {share_of(tpch().customer(), worker, 4)},
      PlanNode::exchange_source(
        2, nations.schema(), Exchange::broadcast(customers), customer_nation)
        .value(),
      PlanNode::exchange_source(7, region.schema(), Exchange::broadcast(customers), region_scan)
        .value());
    region_customers = rows.schema();
    stages.push_back(
      {Plan::create_instance(customers.at(worker),
                             rows.exchange_sink(10, Exchange::hash({0}, customer_joins)).value())
         .value(),
       worker,
       true});
  }
  std::optional<Schema> orders;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q8_orders({share_of(tpch().orders(), worker, 4)});
    orders          = rows.schema();
    stages.push_back(
      {Plan::create_instance(order_scans.at(worker),
                             rows.exchange_sink(12, Exchange::hash({0}, order_joins)).value())
         .value(),
       worker,
       false});
  }
  std::optional<Schema> parts;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q8_part({share_of(tpch().part(), worker, 4)});
    parts           = rows.schema();
    stages.push_back(
      {Plan::create_instance(part_scans.at(worker),
                             rows.exchange_sink(16, Exchange::broadcast(line_joins)).value())
         .value(),
       worker,
       false});
  }
  auto const named_nations = q10_nation({share_of(tpch().nation(), 0, 1)});
  stages.push_back(
    {Plan::create_instance(supplier_nation.at(0),
                           named_nations.exchange_sink(21, Exchange::broadcast(suppliers)).value())
       .value(),
     0,
     false});
  // Every supplier is joined once: supplier is 4 files, and every worker has all the nations.
  std::optional<Schema> named_suppliers;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows =
      q8_supplier({share_of(tpch().supplier(worker), 0, 1)},
                  PlanNode::exchange_source(
                    21, named_nations.schema(), Exchange::broadcast(suppliers), supplier_nation)
                    .value());
    named_suppliers = rows.schema();
    stages.push_back(
      {Plan::create_instance(suppliers.at(worker),
                             rows.exchange_sink(24, Exchange::broadcast(line_joins)).value())
         .value(),
       worker,
       true});
  }
  std::optional<Schema> lines;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q8_lineitem(
      {share_of(tpch().lineitem(), worker, 4)},
      PlanNode::exchange_source(16, *parts, Exchange::broadcast(line_joins), part_scans).value(),
      PlanNode::exchange_source(24, *named_suppliers, Exchange::broadcast(line_joins), suppliers)
        .value());
    lines = rows.schema();
    stages.push_back(
      {Plan::create_instance(line_joins.at(worker),
                             rows.exchange_sink(27, Exchange::hash({0}, order_joins)).value())
         .value(),
       worker,
       true});
  }
  std::optional<Schema> order_lines;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q8_order_lines(
      PlanNode::exchange_source(12, *orders, Exchange::hash({0}, order_joins), order_scans).value(),
      PlanNode::exchange_source(27, *lines, Exchange::hash({0}, order_joins), line_joins).value());
    order_lines = rows.schema();
    stages.push_back(
      {Plan::create_instance(order_joins.at(worker),
                             rows.exchange_sink(30, Exchange::hash({0}, customer_joins)).value())
         .value(),
       worker,
       true});
  }
  std::optional<Schema> states;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const partial = q8_partial(
      PlanNode::exchange_source(
        10, *region_customers, Exchange::hash({0}, customer_joins), customers)
        .value(),
      PlanNode::exchange_source(30, *order_lines, Exchange::hash({0}, customer_joins), order_joins)
        .value());
    states = partial.schema();
    stages.push_back(
      {Plan::create_instance(customer_joins.at(worker),
                             partial.exchange_sink(34, Exchange::hash({0}, finals)).value())
         .value(),
       worker,
       true});
  }
  // The year is the engine's Int64 as a grouping key, a hash key and a sort key.
  REQUIRE(states->field(0).value().type == DataType::int64);
  std::optional<Schema> shares;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const sorted = q8_final(
      PlanNode::exchange_source(34, *states, Exchange::hash({0}, finals), customer_joins).value());
    shares = sorted.schema();
    stages.push_back({Plan::create_instance(
                        finals.at(worker), sorted.exchange_sink(38, Exchange::gather(root)).value())
                        .value(),
                      worker,
                      true});
  }
  auto const result =
    q8_sorted(PlanNode::exchange_source(38, *shares, Exchange::gather(root), finals).value());
  stages.push_back(
    {Plan::create_instance(root.at(0), result.output("result").value()).value(), 3, true});

  REQUIRE(stages.size() == 36);
  auto const partial_text = stages[27].plan.describe().value();
  INFO(partial_text);
  CHECK(partial_text.contains(" = year(e"));
  CHECK(partial_text.contains(
    "ExchangeSink x34 hash(o_year) -> final[4]\n"
    "└─ Aggregate partial keys=[o_year] measures=[sum(nation_volume), sum(volume)]\n"
    "   └─ Project [volume := "));
  CHECK(partial_text.contains("HashJoin inner [c_custkey] = build [o_custkey]\n"));

  check_rows(run_stages(stages,
                        4,
                        {{"customer_nation", {2}},
                         {"region", {0}},
                         {"customer", {0, 1, 2, 3}},
                         {"orders", {0, 1, 2, 3}},
                         {"part", {0, 1, 2, 3}},
                         {"supplier_nation", {0}},
                         {"supplier", {0, 1, 2, 3}},
                         {"lineitem", {0, 1, 2, 3}},
                         {"order_lines", {0, 1, 2, 3}},
                         {"customer_orders", {0, 1, 2, 3}},
                         {"final", {0, 1, 2, 3}},
                         {"root", {3}}},
                        82),
             q8_expected());
}

TEST_CASE("TPC-H query 7 as stages on 4 workers returns DuckDB's rows", "[plan][tpch_plan]")
{
  using namespace sirius;
  // The stages a StarRocks frontend plans for a hinted form of it: one worker scans the two
  // nations, broadcast to 4 joins that each scan supplier, whose rows are broadcast, by 4
  // senders, to 4 joins that each scan the two years' lineitem and take the year of the ship
  // date. The same worker scans the two nations again, broadcast to 4 joins that each scan
  // customer, broadcast to 4 joins that each scan orders. The lines and the orders are hashed on
  // the order key to 4 joins, whose condition beyond the key, on the two nations' names, is a
  // filter above the join; their partial sums by the two names and the year are hashed on the
  // three to 4 final sums that sort; gathered to the root, which sorts again (the frontend merges
  // ordered streams there; see query 1).
  auto const supplier_nation = WorkerSet::create("supplier_nation", 1).value();
  auto const suppliers       = WorkerSet::create("supplier", 4).value();
  auto const line_joins      = WorkerSet::create("lineitem", 4).value();
  auto const customer_nation = WorkerSet::create("customer_nation", 1).value();
  auto const customers       = WorkerSet::create("customer", 4).value();
  auto const order_joins     = WorkerSet::create("orders", 4).value();
  auto const joins           = WorkerSet::create("join", 4).value();
  auto const finals          = WorkerSet::create("final", 4).value();
  auto const root            = WorkerSet::create("root", 1).value();
  std::vector<stage> stages;
  auto const supplier_nations = q7_nation({share_of(tpch().nation(), 0, 1)}, false);
  stages.push_back({Plan::create_instance(
                      supplier_nation.at(0),
                      supplier_nations.exchange_sink(3, Exchange::broadcast(suppliers)).value())
                      .value(),
                    2,
                    false});
  // Every supplier is joined once: supplier is 4 files, and every worker has the two nations.
  std::optional<Schema> named_suppliers;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q7_with_nation(
      "supplier",
      "s_suppkey",
      "s_nationkey",
      "supp_nation",
      {share_of(tpch().supplier(worker), 0, 1)},
      PlanNode::exchange_source(
        3, supplier_nations.schema(), Exchange::broadcast(suppliers), supplier_nation)
        .value());
    named_suppliers = rows.schema();
    stages.push_back(
      {Plan::create_instance(suppliers.at(worker),
                             rows.exchange_sink(6, Exchange::broadcast(line_joins)).value())
         .value(),
       worker,
       true});
  }
  std::optional<Schema> lines;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q7_lineitem(
      {share_of(tpch().lineitem(), worker, 4)},
      PlanNode::exchange_source(6, *named_suppliers, Exchange::broadcast(line_joins), suppliers)
        .value());
    lines = rows.schema();
    stages.push_back(
      {Plan::create_instance(line_joins.at(worker),
                             rows.exchange_sink(9, Exchange::hash({0}, joins)).value())
         .value(),
       worker,
       true});
  }
  auto const customer_nations = q7_nation({share_of(tpch().nation(), 0, 1)}, true);
  stages.push_back({Plan::create_instance(
                      customer_nation.at(0),
                      customer_nations.exchange_sink(13, Exchange::broadcast(customers)).value())
                      .value(),
                    2,
                    false});
  std::optional<Schema> named_customers;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q7_with_nation(
      "customer",
      "c_custkey",
      "c_nationkey",
      "cust_nation",
      {share_of(tpch().customer(), worker, 4)},
      PlanNode::exchange_source(
        13, customer_nations.schema(), Exchange::broadcast(customers), customer_nation)
        .value());
    named_customers = rows.schema();
    stages.push_back(
      {Plan::create_instance(customers.at(worker),
                             rows.exchange_sink(16, Exchange::broadcast(order_joins)).value())
         .value(),
       worker,
       true});
  }
  std::optional<Schema> orders;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q7_orders(
      {share_of(tpch().orders(), worker, 4)},
      PlanNode::exchange_source(16, *named_customers, Exchange::broadcast(order_joins), customers)
        .value());
    orders = rows.schema();
    stages.push_back(
      {Plan::create_instance(order_joins.at(worker),
                             rows.exchange_sink(19, Exchange::hash({0}, joins)).value())
         .value(),
       worker,
       true});
  }
  std::optional<Schema> states;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const partial = q7_partial(
      PlanNode::exchange_source(9, *lines, Exchange::hash({0}, joins), line_joins).value(),
      PlanNode::exchange_source(19, *orders, Exchange::hash({0}, joins), order_joins).value());
    states = partial.schema();
    stages.push_back(
      {Plan::create_instance(joins.at(worker),
                             partial.exchange_sink(23, Exchange::hash({0, 1, 2}, finals)).value())
         .value(),
       worker,
       true});
  }
  REQUIRE(states->field(2).value().type == DataType::int64);
  std::optional<Schema> sums;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const sorted = q7_final(
      PlanNode::exchange_source(23, *states, Exchange::hash({0, 1, 2}, finals), joins).value());
    sums = sorted.schema();
    stages.push_back({Plan::create_instance(
                        finals.at(worker), sorted.exchange_sink(26, Exchange::gather(root)).value())
                        .value(),
                      worker,
                      true});
  }
  auto const result =
    q7_sorted(PlanNode::exchange_source(26, *sums, Exchange::gather(root), finals).value());
  stages.push_back(
    {Plan::create_instance(root.at(0), result.output("result").value()).value(), 2, true});

  REQUIRE(stages.size() == 27);
  CHECK(stages[5].plan.describe().value().contains(" = year(e"));
  auto const join_text = stages[18].plan.describe().value();
  INFO(join_text);
  CHECK(join_text.contains(
    "ExchangeSink x23 hash(supp_nation, cust_nation, l_year) -> final[4]\n"
    "└─ Aggregate partial keys=[supp_nation, cust_nation, l_year] measures=[sum(volume)]\n"
    "   └─ Project [supp_nation := "));
  CHECK(join_text.contains("      └─ Filter(e"));
  CHECK(join_text.contains(
    "         └─ HashJoin inner [l_orderkey] = build [o_orderkey]\n"
    "            ├─ ExchangeSource x9 hash(l_orderkey) <- S9 senders=lineitem[4]\n"
    "            └─ ExchangeSource x19 hash(o_orderkey) <- S19 senders=orders[4]\n"));

  check_rows(run_stages(stages,
                        4,
                        {{"supplier_nation", {2}},
                         {"supplier", {0, 1, 2, 3}},
                         {"lineitem", {0, 1, 2, 3}},
                         {"customer_nation", {2}},
                         {"customer", {0, 1, 2, 3}},
                         {"orders", {0, 1, 2, 3}},
                         {"join", {0, 1, 2, 3}},
                         {"final", {0, 1, 2, 3}},
                         {"root", {2}}},
                        72),
             q7_expected());
}

TEST_CASE("TPC-H query 17 as stages on 4 workers returns DuckDB's row", "[plan][tpch_plan]")
{
  using namespace sirius;
  // The stages a StarRocks frontend plans for a hinted form of it: 4 scans of the keys of the
  // brand's parts in the container, broadcast to 4 joins that each scan lineitem, whose rows are
  // hashed on the part key. 4 workers scan the same part keys again, broadcast to 4 left semi
  // joins that each scan lineitem again; their partial averages of the quantity by part are
  // hashed on the part key too. 4 joins have the final averages as their build side, and their
  // condition beyond the part key, the quantity under a fifth of the average, is a filter above
  // the join, under the partial sum; gathered to the root, which has the final sum and divides
  // it.
  auto const part_scans    = WorkerSet::create("part", 4).value();
  auto const line_joins    = WorkerSet::create("lineitem", 4).value();
  auto const average_parts = WorkerSet::create("average_part", 4).value();
  auto const averages      = WorkerSet::create("average", 4).value();
  auto const joins         = WorkerSet::create("join", 4).value();
  auto const root          = WorkerSet::create("root", 1).value();
  std::vector<stage> stages;
  std::optional<Schema> parts;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q17_part({share_of(tpch().part(), worker, 4)}, false);
    parts           = rows.schema();
    stages.push_back(
      {Plan::create_instance(part_scans.at(worker),
                             rows.exchange_sink(3, Exchange::broadcast(line_joins)).value())
         .value(),
       worker,
       false});
  }
  std::optional<Schema> lines;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q17_lineitem(
      {share_of(tpch().lineitem(), worker, 4)},
      PlanNode::exchange_source(3, *parts, Exchange::broadcast(line_joins), part_scans).value());
    lines = rows.schema();
    stages.push_back(
      {Plan::create_instance(line_joins.at(worker),
                             rows.exchange_sink(6, Exchange::hash({0}, joins).shared()).value())
         .value(),
       worker,
       true});
  }
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q17_part({share_of(tpch().part(), worker, 4)}, true);
    stages.push_back(
      {Plan::create_instance(average_parts.at(worker),
                             rows.exchange_sink(10, Exchange::broadcast(averages)).value())
         .value(),
       worker,
       false});
  }
  std::optional<Schema> average_states;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const partial = q17_partial_averages(
      {share_of(tpch().lineitem(), worker, 4)},
      PlanNode::exchange_source(10, *parts, Exchange::broadcast(averages), average_parts).value());
    average_states = partial.schema();
    stages.push_back(
      {Plan::create_instance(averages.at(worker),
                             partial.exchange_sink(14, Exchange::hash({0}, joins)).value())
         .value(),
       worker,
       true});
  }
  // The part key, and the two columns a partial average is: its sum and its count.
  REQUIRE(average_states->size() == 3);
  std::optional<Schema> states;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const partial = q17_partial(
      PlanNode::exchange_source(6, *lines, Exchange::hash({0}, joins), line_joins).value(),
      PlanNode::exchange_source(14, *average_states, Exchange::hash({0}, joins), averages).value());
    states = partial.schema();
    stages.push_back({Plan::create_instance(
                        joins.at(worker), partial.exchange_sink(20, Exchange::gather(root)).value())
                        .value(),
                      worker,
                      true});
  }
  auto const result =
    q17_final(PlanNode::exchange_source(20, *states, Exchange::gather(root), joins).value());
  stages.push_back(
    {Plan::create_instance(root.at(0), result.output("result").value()).value(), 1, true});

  REQUIRE(stages.size() == 21);
  CHECK(stages[4].plan.describe().value().contains(
    "   └─ HashJoin inner [l_partkey] = build [p_partkey]\n"));
  auto const average_text = stages[12].plan.describe().value();
  INFO(average_text);
  CHECK(
    average_text.contains("ExchangeSink x14 hash(l_partkey) -> join[4]\n"
                          "└─ Aggregate partial keys=[l_partkey] measures=[avg(l_quantity)]\n"
                          "   └─ Project ["));
  CHECK(average_text.contains("      └─ HashJoin left_semi [l_partkey] = build [p_partkey]\n"));
  auto const join_text = stages[16].plan.describe().value();
  INFO(join_text);
  CHECK(join_text.contains("      └─ Filter(e"));
  CHECK(join_text.contains(
    "         └─ HashJoin inner [l_partkey] = build [partkey]\n"
    "            ├─ ExchangeSource x6 hash(l_partkey) <- S6 senders=lineitem[4]\n"
    "            └─ Project [partkey := "));
  CHECK(join_text.contains(
    "               └─ Aggregate final keys=[l_partkey] measures=[avg(avg_quantity)]\n"
    "                  └─ ExchangeSource x14 hash(l_partkey) <- S14 senders=average[4]\n"));

  auto const expected = q17_expected();
  REQUIRE(expected.size() == 1);
  REQUIRE_FALSE(expected[0][0].IsNull());
  check_rows(run_stages(stages,
                        4,
                        {{"part", {0, 1, 2, 3}},
                         {"lineitem", {0, 1, 2, 3}},
                         {"average_part", {0, 1, 2, 3}},
                         {"average", {0, 1, 2, 3}},
                         {"join", {0, 1, 2, 3}},
                         {"root", {1}}},
                        172),
             expected);
}

TEST_CASE("TPC-H query 17 on 4 workers reads the lines of its parts from one exchange twice",
          "[plan][tpch_plan]")
{
  using namespace sirius;
  // lineitem is scanned and joined with the brand's parts one time, and its lines are hashed on
  // the part key. Each of the 4 joins reads that exchange twice: for the averages by part, which
  // it has whole, and for the lines it joins with them.
  auto const part_scans = WorkerSet::create("part", 4).value();
  auto const line_joins = WorkerSet::create("lineitem", 4).value();
  auto const joins      = WorkerSet::create("join", 4).value();
  auto const root       = WorkerSet::create("root", 1).value();
  std::vector<stage> stages;
  std::optional<Schema> parts;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q17_part({share_of(tpch().part(), worker, 4)}, false);
    parts           = rows.schema();
    stages.push_back(
      {Plan::create_instance(part_scans.at(worker),
                             rows.exchange_sink(3, Exchange::broadcast(line_joins)).value())
         .value(),
       worker,
       false});
  }
  std::optional<Schema> lines;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q17_lineitem(
      {share_of(tpch().lineitem(), worker, 4)},
      PlanNode::exchange_source(3, *parts, Exchange::broadcast(line_joins), part_scans).value());
    lines = rows.schema();
    stages.push_back(
      {Plan::create_instance(line_joins.at(worker),
                             rows.exchange_sink(6, Exchange::hash({0}, joins)).value())
         .value(),
       worker,
       true});
  }
  std::size_t key[] = {0};
  Measure average[] = {{AggregateFunction::avg, 1, "avg_quantity"}};
  std::optional<Schema> states;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const read = [&] {
      return PlanNode::exchange_source(6, *lines, Exchange::hash({0}, joins).shared(), line_joins)
        .value();
    };
    auto const partial =
      q17_partial(read(), read().aggregate(AggregatePhase::partial, key, average).value());
    states = partial.schema();
    stages.push_back({Plan::create_instance(
                        joins.at(worker), partial.exchange_sink(20, Exchange::gather(root)).value())
                        .value(),
                      worker,
                      true});
  }
  auto const result =
    q17_final(PlanNode::exchange_source(20, *states, Exchange::gather(root), joins).value());
  stages.push_back(
    {Plan::create_instance(root.at(0), result.output("result").value()).value(), 1, true});

  REQUIRE(stages.size() == 13);
  auto const join_text = stages[8].plan.describe().value();
  INFO(join_text);
  CHECK(join_text.contains(
    "            ├─ ExchangeSource x6 hash(l_partkey) <- S6 senders=lineitem[4] shared\n"));
  CHECK(join_text.contains(
    "                  └─ Aggregate partial keys=[l_partkey] measures=[avg(l_quantity)]\n"
    "                     └─ ExchangeSource x6 hash(l_partkey) <- S6 senders=lineitem[4] "
    "shared\n"));
  // One scan of lineitem per worker.
  CHECK(std::ranges::count_if(stages, [](const stage& one) {
          return one.plan.describe().value().contains("Scan lineitem");
        }) == 4);

  auto const expected = q17_expected();
  REQUIRE(expected.size() == 1);
  REQUIRE_FALSE(expected[0][0].IsNull());
  check_rows(
    run_stages(
      stages,
      4,
      {{"part", {0, 1, 2, 3}}, {"lineitem", {0, 1, 2, 3}}, {"join", {0, 1, 2, 3}}, {"root", {1}}},
      173),
    expected);
}

TEST_CASE("TPC-H query 9 as stages on 4 workers returns DuckDB's rows", "[plan][tpch_plan]")
{
  using namespace sirius;
  // The stages a StarRocks frontend plans for a hinted form of it: 4 scans of the orders, hashed
  // on the order key. 4 scans of the keys of the color's parts, broadcast to 4 joins that each
  // scan lineitem, whose rows are hashed on the supplier key and the part key. 4 workers scan
  // the same part keys again, and 4 supplier, each broadcast to 4 workers that each scan
  // partsupp: a left semi join keeps the color's parts, and its rows probe the suppliers; hashed
  // on the supplier key and the part key too, to 4 joins on the two keys, whose rows are hashed
  // on the order key. One worker scans nation, broadcast to 4 joins: the orders probe the lines,
  // and their rows the nations. Those take the year of the order date, and their partial sums by
  // the nation's name and the year are hashed on the two to 4 final sums that sort; gathered to
  // the root, which sorts again (the frontend merges ordered streams there; see query 1).
  auto const order_scans    = WorkerSet::create("orders", 4).value();
  auto const part_scans     = WorkerSet::create("part", 4).value();
  auto const line_joins     = WorkerSet::create("lineitem", 4).value();
  auto const supply_parts   = WorkerSet::create("supply_part", 4).value();
  auto const supplier_scans = WorkerSet::create("supplier", 4).value();
  auto const supply_joins   = WorkerSet::create("partsupp", 4).value();
  auto const joins          = WorkerSet::create("join", 4).value();
  auto const nation_scan    = WorkerSet::create("nation", 1).value();
  auto const order_joins    = WorkerSet::create("order_lines", 4).value();
  auto const finals         = WorkerSet::create("final", 4).value();
  auto const root           = WorkerSet::create("root", 1).value();
  std::vector<stage> stages;
  std::optional<Schema> orders;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q9_orders({share_of(tpch().orders(), worker, 4)});
    orders          = rows.schema();
    stages.push_back(
      {Plan::create_instance(order_scans.at(worker),
                             rows.exchange_sink(1, Exchange::hash({0}, order_joins)).value())
         .value(),
       worker,
       false});
  }
  std::optional<Schema> parts;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q9_part({share_of(tpch().part(), worker, 4)}, false);
    parts           = rows.schema();
    stages.push_back(
      {Plan::create_instance(part_scans.at(worker),
                             rows.exchange_sink(5, Exchange::broadcast(line_joins)).value())
         .value(),
       worker,
       false});
  }
  std::optional<Schema> lines;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q9_lineitem(
      {share_of(tpch().lineitem(), worker, 4)},
      PlanNode::exchange_source(5, *parts, Exchange::broadcast(line_joins), part_scans).value());
    lines = rows.schema();
    stages.push_back(
      {Plan::create_instance(line_joins.at(worker),
                             rows.exchange_sink(8, Exchange::hash({2, 1}, joins)).value())
         .value(),
       worker,
       true});
  }
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q9_part({share_of(tpch().part(), worker, 4)}, true);
    stages.push_back(
      {Plan::create_instance(supply_parts.at(worker),
                             rows.exchange_sink(12, Exchange::broadcast(supply_joins)).value())
         .value(),
       worker,
       false});
  }
  // Every supplier is sent once: supplier is 4 files.
  std::optional<Schema> suppliers;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q9_supplier({share_of(tpch().supplier(worker), 0, 1)});
    suppliers       = rows.schema();
    stages.push_back(
      {Plan::create_instance(supplier_scans.at(worker),
                             rows.exchange_sink(16, Exchange::broadcast(supply_joins)).value())
         .value(),
       worker,
       false});
  }
  std::optional<Schema> supplies;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q9_partsupp(
      {share_of(tpch().partsupp(), worker, 4)},
      PlanNode::exchange_source(12, *parts, Exchange::broadcast(supply_joins), supply_parts)
        .value(),
      PlanNode::exchange_source(16, *suppliers, Exchange::broadcast(supply_joins), supplier_scans)
        .value());
    supplies = rows.schema();
    stages.push_back(
      {Plan::create_instance(supply_joins.at(worker),
                             rows.exchange_sink(19, Exchange::hash({1, 0}, joins)).value())
         .value(),
       worker,
       true});
  }
  std::optional<Schema> amounts;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q9_amounts(
      PlanNode::exchange_source(8, *lines, Exchange::hash({2, 1}, joins), line_joins).value(),
      PlanNode::exchange_source(19, *supplies, Exchange::hash({1, 0}, joins), supply_joins)
        .value());
    amounts = rows.schema();
    stages.push_back(
      {Plan::create_instance(joins.at(worker),
                             rows.exchange_sink(22, Exchange::hash({0}, order_joins)).value())
         .value(),
       worker,
       true});
  }
  auto const nations = q10_nation({share_of(tpch().nation(), 0, 1)});
  stages.push_back(
    {Plan::create_instance(nation_scan.at(0),
                           nations.exchange_sink(26, Exchange::broadcast(order_joins)).value())
       .value(),
     1,
     false});
  std::optional<Schema> states;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const partial = q9_partial(
      PlanNode::exchange_source(1, *orders, Exchange::hash({0}, order_joins), order_scans).value(),
      PlanNode::exchange_source(22, *amounts, Exchange::hash({0}, order_joins), joins).value(),
      PlanNode::exchange_source(26, nations.schema(), Exchange::broadcast(order_joins), nation_scan)
        .value());
    states = partial.schema();
    stages.push_back(
      {Plan::create_instance(order_joins.at(worker),
                             partial.exchange_sink(30, Exchange::hash({0, 1}, finals)).value())
         .value(),
       worker,
       true});
  }
  REQUIRE(states->field(0).value().type == DataType::string);
  REQUIRE(states->field(1).value().type == DataType::int64);
  std::optional<Schema> sums;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const sorted = q9_final(
      PlanNode::exchange_source(30, *states, Exchange::hash({0, 1}, finals), order_joins).value());
    sums = sorted.schema();
    stages.push_back({Plan::create_instance(
                        finals.at(worker), sorted.exchange_sink(33, Exchange::gather(root)).value())
                        .value(),
                      worker,
                      true});
  }
  auto const result =
    q9_sorted(PlanNode::exchange_source(33, *sums, Exchange::gather(root), finals).value());
  stages.push_back(
    {Plan::create_instance(root.at(0), result.output("result").value()).value(), 0, true});

  REQUIRE(stages.size() == 38);
  auto const part_text = stages[4].plan.describe().value();
  INFO(part_text);
  CHECK(part_text.contains(" LIKE \"%green%\"\n"));
  auto const supply_text = stages[20].plan.describe().value();
  INFO(supply_text);
  CHECK(supply_text.contains("ExchangeSink x19 hash(ps_suppkey, ps_partkey) -> join[4]\n"));
  CHECK(supply_text.contains("HashJoin inner [ps_suppkey] = build [s_suppkey]\n"));
  CHECK(supply_text.contains("HashJoin left_semi [ps_partkey] = build [p_partkey]\n"));
  auto const join_text = stages[24].plan.describe().value();
  INFO(join_text);
  CHECK(join_text.contains(
    "   └─ HashJoin inner [l_suppkey, l_partkey] = build [ps_suppkey, ps_partkey]\n"
    "      ├─ ExchangeSource x8 hash(l_suppkey, l_partkey) <- S8 senders=lineitem[4]\n"
    "      └─ ExchangeSource x19 hash(ps_suppkey, ps_partkey) <- S19 senders=partsupp[4]\n"));
  auto const partial_text = stages[29].plan.describe().value();
  INFO(partial_text);
  CHECK(partial_text.contains(" = year(e"));
  CHECK(
    partial_text.contains("ExchangeSink x30 hash(nation, o_year) -> final[4]\n"
                          "└─ Aggregate partial keys=[nation, o_year] measures=[sum(amount)]\n"
                          "   └─ Project [amount := "));

  check_rows(run_stages(stages,
                        4,
                        {{"orders", {0, 1, 2, 3}},
                         {"part", {0, 1, 2, 3}},
                         {"lineitem", {0, 1, 2, 3}},
                         {"supply_part", {0, 1, 2, 3}},
                         {"supplier", {0, 1, 2, 3}},
                         {"partsupp", {0, 1, 2, 3}},
                         {"join", {0, 1, 2, 3}},
                         {"nation", {1}},
                         {"order_lines", {0, 1, 2, 3}},
                         {"final", {0, 1, 2, 3}},
                         {"root", {0}}},
                        92),
             q9_expected());
}

TEST_CASE("TPC-H query 2 as stages on 4 workers returns DuckDB's rows", "[plan][tpch_plan]")
{
  using namespace sirius;
  // The stages a StarRocks frontend plans for a hinted form of it: 4 scans of the parts of the
  // size and type, and 4 joins of supplier with a broadcast nation and region, each broadcast to
  // 4 workers that each scan partsupp, whose rows probe the parts, and a left semi join keeps
  // those of the region's suppliers; hashed on the part key and the cost. The same stages
  // again, with their own scans, end in the partial least cost by part, hashed on the part key
  // to 4 final ones, which are hashed on the part key and the least cost: a Float64. 4 joins on
  // the two keys keep the supplies of the least cost, broadcast to 4 joins that each scan
  // supplier, with nation and region broadcast a third time, and keep their first 100; gathered
  // to the root, which keeps the first 100 of them all (the frontend merges ordered streams
  // there; see query 1).
  auto const part_scans     = WorkerSet::create("part", 4).value();
  auto const nation_scan    = WorkerSet::create("nation", 1).value();
  auto const region_scan    = WorkerSet::create("region", 1).value();
  auto const supplier_joins = WorkerSet::create("supplier", 4).value();
  auto const supply_joins   = WorkerSet::create("partsupp", 4).value();
  auto const cost_parts     = WorkerSet::create("cost_part", 4).value();
  auto const cost_nation    = WorkerSet::create("cost_nation", 1).value();
  auto const cost_region    = WorkerSet::create("cost_region", 1).value();
  auto const cost_suppliers = WorkerSet::create("cost_supplier", 4).value();
  auto const cost_joins     = WorkerSet::create("cost_partsupp", 4).value();
  auto const costs          = WorkerSet::create("cost", 4).value();
  auto const joins          = WorkerSet::create("join", 4).value();
  auto const last_nation    = WorkerSet::create("last_nation", 1).value();
  auto const last_region    = WorkerSet::create("last_region", 1).value();
  auto const firsts         = WorkerSet::create("first", 4).value();
  auto const root           = WorkerSet::create("root", 1).value();
  std::vector<stage> stages;
  std::optional<Schema> parts;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q2_part({share_of(tpch().part(), worker, 4)}, true);
    parts           = rows.schema();
    stages.push_back(
      {Plan::create_instance(part_scans.at(worker),
                             rows.exchange_sink(4, Exchange::broadcast(supply_joins)).value())
         .value(),
       worker,
       false});
  }
  auto const nations = q2_nation({share_of(tpch().nation(), 0, 1)}, false);
  stages.push_back(
    {Plan::create_instance(nation_scan.at(0),
                           nations.exchange_sink(9, Exchange::broadcast(supplier_joins)).value())
       .value(),
     1,
     false});
  auto const region = q2_region({share_of(tpch().region(), 0, 1)}, true);
  stages.push_back(
    {Plan::create_instance(region_scan.at(0),
                           region.exchange_sink(14, Exchange::broadcast(supplier_joins)).value())
       .value(),
     2,
     false});
  // Every supplier is read once: supplier is 4 files.
  std::optional<Schema> suppliers;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows =
      q2_supplier({share_of(tpch().supplier(worker), 0, 1)},
                  PlanNode::exchange_source(
                    9, nations.schema(), Exchange::broadcast(supplier_joins), nation_scan)
                    .value(),
                  PlanNode::exchange_source(
                    14, region.schema(), Exchange::broadcast(supplier_joins), region_scan)
                    .value());
    suppliers = rows.schema();
    stages.push_back(
      {Plan::create_instance(supplier_joins.at(worker),
                             rows.exchange_sink(17, Exchange::broadcast(supply_joins)).value())
         .value(),
       worker,
       true});
  }
  std::optional<Schema> supplies;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q2_partsupp(
      {share_of(tpch().partsupp(), worker, 4)},
      PlanNode::exchange_source(4, *parts, Exchange::broadcast(supply_joins), part_scans).value(),
      PlanNode::exchange_source(17, *suppliers, Exchange::broadcast(supply_joins), supplier_joins)
        .value());
    supplies = rows.schema();
    stages.push_back(
      {Plan::create_instance(supply_joins.at(worker),
                             rows.exchange_sink(20, Exchange::hash({0, 2}, joins)).value())
         .value(),
       worker,
       true});
  }
  std::optional<Schema> part_keys;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q2_part({share_of(tpch().part(), worker, 4)}, false);
    part_keys       = rows.schema();
    stages.push_back(
      {Plan::create_instance(cost_parts.at(worker),
                             rows.exchange_sink(24, Exchange::broadcast(cost_joins)).value())
         .value(),
       worker,
       false});
  }
  stages.push_back(
    {Plan::create_instance(cost_nation.at(0),
                           nations.exchange_sink(29, Exchange::broadcast(cost_suppliers)).value())
       .value(),
     3,
     false});
  stages.push_back(
    {Plan::create_instance(cost_region.at(0),
                           region.exchange_sink(34, Exchange::broadcast(cost_suppliers)).value())
       .value(),
     3,
     false});
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows =
      q2_supplier({share_of(tpch().supplier(worker), 0, 1)},
                  PlanNode::exchange_source(
                    29, nations.schema(), Exchange::broadcast(cost_suppliers), cost_nation)
                    .value(),
                  PlanNode::exchange_source(
                    34, region.schema(), Exchange::broadcast(cost_suppliers), cost_region)
                    .value());
    stages.push_back(
      {Plan::create_instance(cost_suppliers.at(worker),
                             rows.exchange_sink(37, Exchange::broadcast(cost_joins)).value())
         .value(),
       worker,
       true});
  }
  std::optional<Schema> states;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const partial = q2_partial_costs(q2_partsupp(
      {share_of(tpch().partsupp(), worker, 4)},
      PlanNode::exchange_source(24, *part_keys, Exchange::broadcast(cost_joins), cost_parts)
        .value(),
      PlanNode::exchange_source(37, *suppliers, Exchange::broadcast(cost_joins), cost_suppliers)
        .value()));
    states             = partial.schema();
    stages.push_back(
      {Plan::create_instance(cost_joins.at(worker),
                             partial.exchange_sink(41, Exchange::hash({0}, costs)).value())
         .value(),
       worker,
       true});
  }
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const least = q2_costs(
      PlanNode::exchange_source(41, *states, Exchange::hash({0}, costs), cost_joins).value());
    stages.push_back(
      {Plan::create_instance(costs.at(worker),
                             least.exchange_sink(43, Exchange::hash({0, 1}, joins)).value())
         .value(),
       worker,
       true});
  }
  // The join's output has the part key twice, so its build side names its own apart.
  Field cost_columns[] = {{"partkey", DataType::int64, true},
                          {"min_cost", DataType::float64, true}};
  std::optional<Schema> least;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q2_least(
      PlanNode::exchange_source(20, *supplies, Exchange::hash({0, 2}, joins), supply_joins).value(),
      PlanNode::exchange_source(
        43, Schema::create(cost_columns).value(), Exchange::hash({0, 1}, joins), costs)
        .value());
    least = rows.schema();
    stages.push_back(
      {Plan::create_instance(joins.at(worker),
                             rows.exchange_sink(46, Exchange::broadcast(firsts)).value())
         .value(),
       worker,
       true});
  }
  auto const named = q2_nation({share_of(tpch().nation(), 0, 1)}, true);
  stages.push_back(
    {Plan::create_instance(last_nation.at(0),
                           named.exchange_sink(50, Exchange::broadcast(firsts)).value())
       .value(),
     3,
     false});
  auto const any_region = q2_region({share_of(tpch().region(), 0, 1)}, false);
  stages.push_back(
    {Plan::create_instance(last_region.at(0),
                           any_region.exchange_sink(55, Exchange::broadcast(firsts)).value())
       .value(),
     3,
     false});
  std::optional<Schema> first_rows;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const first = q2_suppliers(
      {share_of(tpch().supplier(worker), 0, 1)},
      PlanNode::exchange_source(46, *least, Exchange::broadcast(firsts), joins).value(),
      PlanNode::exchange_source(50, named.schema(), Exchange::broadcast(firsts), last_nation)
        .value(),
      PlanNode::exchange_source(55, any_region.schema(), Exchange::broadcast(firsts), last_region)
        .value());
    first_rows = first.schema();
    stages.push_back({Plan::create_instance(firsts.at(worker),
                                            first.exchange_sink(59, Exchange::gather(root)).value())
                        .value(),
                      worker,
                      true});
  }
  auto const result =
    q2_result(PlanNode::exchange_source(59, *first_rows, Exchange::gather(root), firsts).value());
  stages.push_back(
    {Plan::create_instance(root.at(0), result.output("result").value()).value(), 0, true});

  REQUIRE(stages.size() == 43);
  auto const part_text = stages[0].plan.describe().value();
  INFO(part_text);
  CHECK(part_text.contains(" LIKE \"%BRASS\"\n"));
  auto const supply_text = stages[10].plan.describe().value();
  INFO(supply_text);
  CHECK(
    supply_text.contains("ExchangeSink x20 hash(ps_partkey, ps_supplycost) -> join[4]\n"
                         "└─ HashJoin left_semi [ps_suppkey] = build [s_suppkey]\n"));
  auto const partial_text = stages[24].plan.describe().value();
  INFO(partial_text);
  CHECK(
    partial_text.contains("ExchangeSink x41 hash(ps_partkey) -> cost[4]\n"
                          "└─ Aggregate partial keys=[ps_partkey] measures=[min(ps_supplycost)]\n"
                          "   └─ Project ["));
  auto const cost_text = stages[28].plan.describe().value();
  INFO(cost_text);
  CHECK(cost_text.contains(
    "ExchangeSink x43 hash(ps_partkey, min_cost) -> join[4]\n"
    "└─ Filter(e0)\n"
    "   └─ Aggregate final keys=[ps_partkey] measures=[min(min_cost)]\n"
    "      └─ ExchangeSource x41 hash(ps_partkey) <- S41 senders=cost_partsupp[4]\n"));
  auto const join_text = stages[32].plan.describe().value();
  INFO(join_text);
  CHECK(join_text.contains(
    "   └─ HashJoin inner [ps_partkey, ps_supplycost] = build [partkey, min_cost]\n"
    "      ├─ ExchangeSource x20 hash(ps_partkey, ps_supplycost) <- S20 senders=partsupp[4]\n"
    "      └─ ExchangeSource x43 hash(partkey, min_cost) <- S43 senders=cost[4]\n"));
  auto const first_text = stages[38].plan.describe().value();
  INFO(first_text);
  CHECK(
    first_text.contains("ExchangeSink x59 gather -> root[1]\n"
                        "└─ TopN 100 [s_acctbal desc, n_name asc nulls first, "
                        "s_name asc nulls first, ps_partkey asc nulls first]\n"));

  check_rows(run_stages(stages,
                        4,
                        {{"part", {0, 1, 2, 3}},
                         {"nation", {1}},
                         {"region", {2}},
                         {"supplier", {0, 1, 2, 3}},
                         {"partsupp", {0, 1, 2, 3}},
                         {"cost_part", {0, 1, 2, 3}},
                         {"cost_nation", {3}},
                         {"cost_region", {3}},
                         {"cost_supplier", {0, 1, 2, 3}},
                         {"cost_partsupp", {0, 1, 2, 3}},
                         {"cost", {0, 1, 2, 3}},
                         {"join", {0, 1, 2, 3}},
                         {"last_nation", {3}},
                         {"last_region", {3}},
                         {"first", {0, 1, 2, 3}},
                         {"root", {0}}},
                        22),
             q2_expected());
}

TEST_CASE("TPC-H query 21 as stages on 4 workers returns DuckDB's rows", "[plan][tpch_plan]")
{
  using namespace sirius;
  // The stages a StarRocks frontend plans for a hinted form of it: one worker scans the nation,
  // broadcast to 4 joins that each scan supplier, broadcast to 4 left semi joins that each scan
  // the late lines of lineitem; their order keys and those of the F orders, scanned by 4
  // workers, are hashed on the order key to 4 left semi joins, whose orders are broadcast to 4
  // left semi joins that each scan lineitem again, with the partial least and greatest supplier
  // of an order and the least, the greatest and the count of its late ones, hashed on the order
  // key. The nation is scanned and broadcast again to 4 joins that each scan supplier with its
  // name, broadcast to 4 joins whose probe side is the final states under the HAVING filter,
  // broadcast to 4 joins that each scan the F orders, with partial sums of the late lines by
  // supplier, hashed on the name to 4 final sums that keep their first 100; gathered to the
  // root, which keeps the first 100 of them all (the frontend merges ordered streams there; see
  // query 1).
  auto const order_scans    = WorkerSet::create("orders", 4).value();
  auto const nation_scan    = WorkerSet::create("nation", 1).value();
  auto const supplier_joins = WorkerSet::create("supplier", 4).value();
  auto const late_joins     = WorkerSet::create("late", 4).value();
  auto const candidates     = WorkerSet::create("candidate", 4).value();
  auto const line_joins     = WorkerSet::create("lineitem", 4).value();
  auto const name_nation    = WorkerSet::create("name_nation", 1).value();
  auto const name_joins     = WorkerSet::create("name_supplier", 4).value();
  auto const waiting        = WorkerSet::create("waiting", 4).value();
  auto const sums           = WorkerSet::create("sum", 4).value();
  auto const finals         = WorkerSet::create("final", 4).value();
  auto const root           = WorkerSet::create("root", 1).value();
  std::vector<stage> stages;
  std::optional<Schema> orders;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q21_orders({share_of(tpch().orders(), worker, 4)}, true);
    orders          = rows.schema();
    stages.push_back(
      {Plan::create_instance(order_scans.at(worker),
                             rows.exchange_sink(5, Exchange::hash({0}, candidates)).value())
         .value(),
       worker,
       false});
  }
  auto const nation = q21_nation({share_of(tpch().nation(), 0, 1)});
  stages.push_back(
    {Plan::create_instance(nation_scan.at(0),
                           nation.exchange_sink(11, Exchange::broadcast(supplier_joins)).value())
       .value(),
     1,
     false});
  // Every supplier is read once: supplier is 4 files.
  std::optional<Schema> suppliers;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows =
      q21_supplier({share_of(tpch().supplier(worker), 0, 1)},
                   PlanNode::exchange_source(
                     11, nation.schema(), Exchange::broadcast(supplier_joins), nation_scan)
                     .value(),
                   false);
    suppliers = rows.schema();
    stages.push_back(
      {Plan::create_instance(supplier_joins.at(worker),
                             rows.exchange_sink(14, Exchange::broadcast(late_joins)).value())
         .value(),
       worker,
       true});
  }
  std::optional<Schema> late;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q21_late_orders(
      {share_of(tpch().lineitem(), worker, 4)},
      PlanNode::exchange_source(14, *suppliers, Exchange::broadcast(late_joins), supplier_joins)
        .value());
    late = rows.schema();
    stages.push_back(
      {Plan::create_instance(late_joins.at(worker),
                             rows.exchange_sink(17, Exchange::hash({0}, candidates)).value())
         .value(),
       worker,
       true});
  }
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q21_candidates(
      PlanNode::exchange_source(5, *orders, Exchange::hash({0}, candidates), order_scans).value(),
      PlanNode::exchange_source(17, *late, Exchange::hash({0}, candidates), late_joins).value());
    stages.push_back(
      {Plan::create_instance(candidates.at(worker),
                             rows.exchange_sink(20, Exchange::broadcast(line_joins)).value())
         .value(),
       worker,
       true});
  }
  std::optional<Schema> states;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const partial = q21_partial_suppliers(
      {share_of(tpch().lineitem(), worker, 4)},
      PlanNode::exchange_source(20, *orders, Exchange::broadcast(line_joins), candidates).value());
    states = partial.schema();
    stages.push_back(
      {Plan::create_instance(line_joins.at(worker),
                             partial.exchange_sink(24, Exchange::hash({0}, waiting)).value())
         .value(),
       worker,
       true});
  }
  // The order key, and one column per measure: the state of a count is the count.
  REQUIRE(states->size() == 6);
  CHECK(states->field(2).value().type == DataType::int64);
  CHECK_FALSE(states->field(2).value().nullable);
  stages.push_back(
    {Plan::create_instance(name_nation.at(0),
                           nation.exchange_sink(30, Exchange::broadcast(name_joins)).value())
       .value(),
     2,
     false});
  std::optional<Schema> named;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q21_supplier(
      {share_of(tpch().supplier(worker), 0, 1)},
      PlanNode::exchange_source(30, nation.schema(), Exchange::broadcast(name_joins), name_nation)
        .value(),
      true);
    named = rows.schema();
    stages.push_back(
      {Plan::create_instance(name_joins.at(worker),
                             rows.exchange_sink(33, Exchange::broadcast(waiting)).value())
         .value(),
       worker,
       true});
  }
  std::optional<Schema> waits;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q21_waiting(
      PlanNode::exchange_source(24, *states, Exchange::hash({0}, waiting), line_joins).value(),
      PlanNode::exchange_source(33, *named, Exchange::broadcast(waiting), name_joins).value());
    waits = rows.schema();
    stages.push_back(
      {Plan::create_instance(waiting.at(worker),
                             rows.exchange_sink(36, Exchange::broadcast(sums)).value())
         .value(),
       worker,
       true});
  }
  std::optional<Schema> partial_sums;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const partial = q21_partial(
      q21_orders({share_of(tpch().orders(), worker, 4)}, false),
      PlanNode::exchange_source(36, *waits, Exchange::broadcast(sums), waiting).value());
    partial_sums = partial.schema();
    stages.push_back(
      {Plan::create_instance(sums.at(worker),
                             partial.exchange_sink(40, Exchange::hash({0}, finals)).value())
         .value(),
       worker,
       true});
  }
  std::optional<Schema> first_rows;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const first = q21_final(
      PlanNode::exchange_source(40, *partial_sums, Exchange::hash({0}, finals), sums).value());
    first_rows = first.schema();
    stages.push_back({Plan::create_instance(finals.at(worker),
                                            first.exchange_sink(43, Exchange::gather(root)).value())
                        .value(),
                      worker,
                      true});
  }
  auto const result =
    q21_first(PlanNode::exchange_source(43, *first_rows, Exchange::gather(root), finals).value());
  stages.push_back(
    {Plan::create_instance(root.at(0), result.output("result").value()).value(), 3, true});

  REQUIRE(stages.size() == 39);
  auto const candidate_text = stages[13].plan.describe().value();
  INFO(candidate_text);
  CHECK(candidate_text.contains(
    "   └─ HashJoin left_semi [o_orderkey] = build [l_orderkey]\n"
    "      ├─ ExchangeSource x5 hash(o_orderkey) <- S5 senders=orders[4]\n"
    "      └─ ExchangeSource x17 hash(l_orderkey) <- S17 senders=late[4]\n"));
  auto const partial_text = stages[17].plan.describe().value();
  INFO(partial_text);
  CHECK(partial_text.contains(" = NULL\n"));
  CHECK(partial_text.contains(
    "ExchangeSink x24 hash(l_orderkey) -> waiting[4]\n"
    "└─ Aggregate partial keys=[l_orderkey] measures=[min(late_supplier), count(late_supplier), "
    "min(l_suppkey), max(l_suppkey), max(late_supplier)]\n"
    "   └─ Project ["));
  CHECK(partial_text.contains("      └─ HashJoin left_semi [l_orderkey] = build [o_orderkey]\n"));
  auto const waiting_text = stages[26].plan.describe().value();
  INFO(waiting_text);
  CHECK(
    waiting_text.contains("   └─ HashJoin inner [min_late] = build [s_suppkey]\n"
                          "      ├─ Project ["));
  CHECK(waiting_text.contains("      │  └─ Filter(e"));
  CHECK(waiting_text.contains(
    "      │     └─ Aggregate final keys=[l_orderkey] measures=[min(min_late), count(*), "
    "min(min_supplier), max(max_supplier), max(max_late)]\n"
    "      │        └─ ExchangeSource x24 hash(l_orderkey) <- S24 senders=lineitem[4]\n"
    "      └─ ExchangeSource x33 broadcast <- S33 senders=name_supplier[4]\n"));
  auto const first_text = stages[34].plan.describe().value();
  INFO(first_text);
  CHECK(
    first_text.contains("ExchangeSink x43 gather -> root[1]\n"
                        "└─ TopN 100 [numwait desc, s_name asc nulls first]\n"
                        "   └─ Aggregate final keys=[s_name] measures=[sum(numwait)]\n"));

  check_rows(run_stages(stages,
                        4,
                        {{"orders", {0, 1, 2, 3}},
                         {"nation", {1}},
                         {"supplier", {0, 1, 2, 3}},
                         {"late", {0, 1, 2, 3}},
                         {"candidate", {0, 1, 2, 3}},
                         {"lineitem", {0, 1, 2, 3}},
                         {"name_nation", {2}},
                         {"name_supplier", {0, 1, 2, 3}},
                         {"waiting", {0, 1, 2, 3}},
                         {"sum", {0, 1, 2, 3}},
                         {"final", {0, 1, 2, 3}},
                         {"root", {3}}},
                        212),
             q21_expected());
}

TEST_CASE("TPC-H query 13 as stages on 4 workers returns DuckDB's rows", "[plan][tpch_plan]")
{
  using namespace sirius;
  // The stages a StarRocks frontend plans for a hinted form of it: 4 scans of the customer keys,
  // hashed on the key, and 4 scans of the orders whose comment is not LIKE the pattern, with the
  // partial count of the orders by customer, hashed on the customer key. 4 left outer joins,
  // which the customers probe, have the final counts as their build side, under a CASE that
  // makes the NULL count of a customer without an order 0, a one-phase sum of it by customer and
  // the partial count of the customers by that sum, hashed on it to 4 final counts that sort;
  // gathered to the root, which sorts again.
  auto const customer_scans = WorkerSet::create("customer", 4).value();
  auto const order_scans    = WorkerSet::create("orders", 4).value();
  auto const joins          = WorkerSet::create("join", 4).value();
  auto const finals         = WorkerSet::create("final", 4).value();
  auto const root           = WorkerSet::create("root", 1).value();
  std::vector<stage> stages;
  std::optional<Schema> customers;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q13_customer({share_of(tpch().customer(), worker, 4)});
    customers       = rows.schema();
    stages.push_back(
      {Plan::create_instance(customer_scans.at(worker),
                             rows.exchange_sink(1, Exchange::hash({0}, joins)).value())
         .value(),
       worker,
       false});
  }
  std::optional<Schema> order_states;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const partial = q13_partial_orders({share_of(tpch().orders(), worker, 4)});
    order_states       = partial.schema();
    stages.push_back(
      {Plan::create_instance(order_scans.at(worker),
                             partial.exchange_sink(5, Exchange::hash({0}, joins)).value())
         .value(),
       worker,
       false});
  }
  std::optional<Schema> states;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const partial = q13_partial(
      PlanNode::exchange_source(1, *customers, Exchange::hash({0}, joins), customer_scans).value(),
      PlanNode::exchange_source(5, *order_states, Exchange::hash({0}, joins), order_scans).value());
    states = partial.schema();
    stages.push_back(
      {Plan::create_instance(joins.at(worker),
                             partial.exchange_sink(12, Exchange::hash({0}, finals)).value())
         .value(),
       worker,
       true});
  }
  std::optional<Schema> counts;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const sorted =
      q13_final(PlanNode::exchange_source(12, *states, Exchange::hash({0}, finals), joins).value());
    counts = sorted.schema();
    stages.push_back({Plan::create_instance(
                        finals.at(worker), sorted.exchange_sink(15, Exchange::gather(root)).value())
                        .value(),
                      worker,
                      true});
  }
  auto const result =
    q13_sorted(PlanNode::exchange_source(15, *counts, Exchange::gather(root), finals).value());
  stages.push_back(
    {Plan::create_instance(root.at(0), result.output("result").value()).value(), 2, true});

  REQUIRE(stages.size() == 17);
  auto const order_text = stages[4].plan.describe().value();
  INFO(order_text);
  CHECK(order_text.contains(" LIKE \"%special%requests%\"\n"));
  CHECK(order_text.contains(" = NOT e"));
  CHECK(
    order_text.contains("ExchangeSink x5 hash(o_custkey) -> join[4]\n"
                        "└─ Aggregate partial keys=[o_custkey] measures=[count(o_orderkey)]\n"
                        "   └─ Project ["));
  auto const join_text = stages[8].plan.describe().value();
  INFO(join_text);
  CHECK(join_text.contains(" IS NULL\n"));
  CHECK(join_text.contains(
    "            └─ HashJoin left [c_custkey] = build [o_custkey]\n"
    "               ├─ ExchangeSource x1 hash(c_custkey) <- S1 senders=customer[4]\n"
    "               └─ Aggregate final keys=[o_custkey] measures=[count(*)]\n"
    "                  └─ ExchangeSource x5 hash(o_custkey) <- S5 senders=orders[4]\n"));

  // A third of the customers have no order: they are the customers of the count 0.
  auto const expected = q13_expected();
  REQUIRE(expected.size() > 2);
  REQUIRE(std::any_of(expected.begin(), expected.end(), [](auto const& row) {
    return row[0].template GetValue<std::int64_t>() == 0;
  }));
  check_rows(run_stages(stages,
                        4,
                        {{"customer", {0, 1, 2, 3}},
                         {"orders", {0, 1, 2, 3}},
                         {"join", {0, 1, 2, 3}},
                         {"final", {0, 1, 2, 3}},
                         {"root", {2}}},
                        132),
             expected);
}

TEST_CASE("TPC-H query 20 as stages on 4 workers returns DuckDB's rows", "[plan][tpch_plan]")
{
  using namespace sirius;
  // The stages a StarRocks frontend plans for it: 4 scans of partsupp and 4 of the keys of the
  // parts whose name is LIKE the pattern, each hashed on the part key, and 4 scans of the year's
  // lines of lineitem with the partial sum of the quantity by part and supplier, hashed on the
  // two keys to 4 final sums, hashed on the part key. 4 workers cut partsupp to the parts with
  // a left semi join; its rows probe the sums on the two keys, and the join's condition beyond
  // them, on the quantity cast to a Float64, is a filter above it; the supplier keys are hashed.
  // One worker scans the nation, broadcast to 4 joins that each scan supplier, hashed on the
  // supplier key to 4 right semi joins, which the supplier keys probe and whose build side is
  // the suppliers; they sort, gathered to the root, which sorts again.
  auto const partsupp_scans = WorkerSet::create("partsupp", 4).value();
  auto const part_scans     = WorkerSet::create("part", 4).value();
  auto const line_scans     = WorkerSet::create("lineitem", 4).value();
  auto const sums           = WorkerSet::create("sum", 4).value();
  auto const candidates     = WorkerSet::create("candidate", 4).value();
  auto const nation_scan    = WorkerSet::create("nation", 1).value();
  auto const supplier_joins = WorkerSet::create("supplier", 4).value();
  auto const named          = WorkerSet::create("named", 4).value();
  auto const root           = WorkerSet::create("root", 1).value();
  std::vector<stage> stages;
  std::optional<Schema> partsupp;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q20_partsupp({share_of(tpch().partsupp(), worker, 4)});
    partsupp        = rows.schema();
    stages.push_back(
      {Plan::create_instance(partsupp_scans.at(worker),
                             rows.exchange_sink(1, Exchange::hash({0}, candidates)).value())
         .value(),
       worker,
       false});
  }
  std::optional<Schema> parts;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q20_part({share_of(tpch().part(), worker, 4)});
    parts           = rows.schema();
    stages.push_back(
      {Plan::create_instance(part_scans.at(worker),
                             rows.exchange_sink(4, Exchange::hash({0}, candidates)).value())
         .value(),
       worker,
       false});
  }
  std::optional<Schema> states;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const partial = q20_partial_quantity({share_of(tpch().lineitem(), worker, 4)});
    states             = partial.schema();
    stages.push_back(
      {Plan::create_instance(line_scans.at(worker),
                             partial.exchange_sink(10, Exchange::hash({0, 1}, sums)).value())
         .value(),
       worker,
       false});
  }
  std::optional<Schema> quantities;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const final_sums = q20_final_quantity(
      PlanNode::exchange_source(10, *states, Exchange::hash({0, 1}, sums), line_scans).value());
    quantities = final_sums.schema();
    stages.push_back(
      {Plan::create_instance(sums.at(worker),
                             final_sums.exchange_sink(12, Exchange::hash({0}, candidates)).value())
         .value(),
       worker,
       true});
  }
  std::optional<Schema> supplier_keys;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q20_candidates(
      PlanNode::exchange_source(1, *partsupp, Exchange::hash({0}, candidates), partsupp_scans)
        .value(),
      PlanNode::exchange_source(4, *parts, Exchange::hash({0}, candidates), part_scans).value(),
      PlanNode::exchange_source(12, *quantities, Exchange::hash({0}, candidates), sums).value());
    supplier_keys = rows.schema();
    stages.push_back(
      {Plan::create_instance(candidates.at(worker),
                             rows.exchange_sink(15, Exchange::hash({0}, named)).value())
         .value(),
       worker,
       true});
  }
  auto const nation = q20_nation({share_of(tpch().nation(), 0, 1)});
  stages.push_back(
    {Plan::create_instance(nation_scan.at(0),
                           nation.exchange_sink(19, Exchange::broadcast(supplier_joins)).value())
       .value(),
     2,
     false});
  // Every supplier is read once: supplier is 4 files.
  std::optional<Schema> suppliers;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows =
      q20_supplier({share_of(tpch().supplier(worker), 0, 1)},
                   PlanNode::exchange_source(
                     19, nation.schema(), Exchange::broadcast(supplier_joins), nation_scan)
                     .value());
    suppliers = rows.schema();
    stages.push_back(
      {Plan::create_instance(supplier_joins.at(worker),
                             rows.exchange_sink(22, Exchange::hash({0}, named)).value())
         .value(),
       worker,
       true});
  }
  std::optional<Schema> names;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const sorted = q20_named(
      PlanNode::exchange_source(15, *supplier_keys, Exchange::hash({0}, named), candidates).value(),
      PlanNode::exchange_source(22, *suppliers, Exchange::hash({0}, named), supplier_joins)
        .value());
    names = sorted.schema();
    stages.push_back({Plan::create_instance(
                        named.at(worker), sorted.exchange_sink(26, Exchange::gather(root)).value())
                        .value(),
                      worker,
                      true});
  }
  auto const result =
    q20_sorted(PlanNode::exchange_source(26, *names, Exchange::gather(root), named).value());
  stages.push_back(
    {Plan::create_instance(root.at(0), result.output("result").value()).value(), 0, true});

  REQUIRE(stages.size() == 30);
  auto const candidate_text = stages[16].plan.describe().value();
  INFO(candidate_text);
  CHECK(candidate_text.contains(" AS Float64)\n"));
  CHECK(candidate_text.contains(
    "   └─ Filter(e1)\n"
    "      └─ HashJoin inner [ps_partkey, ps_suppkey] = build [l_partkey, l_suppkey]\n"
    "         ├─ Project ["));
  CHECK(candidate_text.contains(
    "         │  └─ HashJoin left_semi [ps_partkey] = build [p_partkey]\n"
    "         │     ├─ ExchangeSource x1 hash(ps_partkey) <- S1 senders=partsupp[4]\n"
    "         │     └─ ExchangeSource x4 hash(p_partkey) <- S4 senders=part[4]\n"
    "         └─ ExchangeSource x12 hash(l_partkey) <- S12 senders=sum[4]\n"));
  auto const named_text = stages[25].plan.describe().value();
  INFO(named_text);
  CHECK(named_text.contains(
    "      └─ HashJoin right_semi [ps_suppkey] = build [s_suppkey]\n"
    "         ├─ ExchangeSource x15 hash(ps_suppkey) <- S15 senders=candidate[4]\n"
    "         └─ ExchangeSource x22 hash(s_suppkey) <- S22 senders=supplier[4]\n"));

  check_rows(run_stages(stages,
                        4,
                        {{"partsupp", {0, 1, 2, 3}},
                         {"part", {0, 1, 2, 3}},
                         {"lineitem", {0, 1, 2, 3}},
                         {"sum", {0, 1, 2, 3}},
                         {"candidate", {0, 1, 2, 3}},
                         {"nation", {2}},
                         {"supplier", {0, 1, 2, 3}},
                         {"named", {0, 1, 2, 3}},
                         {"root", {0}}},
                        201),
             q20_expected());
}

TEST_CASE("TPC-H query 16 as stages on 4 workers returns DuckDB's rows", "[plan][tpch_plan]")
{
  using namespace sirius;
  // The stages a StarRocks frontend plans for it: 4 scans of the parts and 4 of the keys of the
  // suppliers with a complaint, each broadcast to 4 workers that each scan partsupp, whose rows
  // probe the parts and are cut to the suppliers that are NOT IN the complaints by a null-aware
  // left anti join; their distinct supplier, brand, type and size, as a partial aggregate
  // without measures, are hashed on the brand, the type and the size to 4 workers that have the
  // final distinct keys under a one-phase count of the suppliers by the three, and sort,
  // gathered to the root, which sorts again.
  auto const part_scans     = WorkerSet::create("part", 4).value();
  auto const supplier_scans = WorkerSet::create("supplier", 4).value();
  auto const joins          = WorkerSet::create("join", 4).value();
  auto const counts         = WorkerSet::create("count", 4).value();
  auto const root           = WorkerSet::create("root", 1).value();
  std::vector<stage> stages;
  std::optional<Schema> parts;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q16_part({share_of(tpch().part(), worker, 4)});
    parts           = rows.schema();
    stages.push_back(
      {Plan::create_instance(part_scans.at(worker),
                             rows.exchange_sink(2, Exchange::broadcast(joins)).value())
         .value(),
       worker,
       false});
  }
  // Every supplier is read once: supplier is 4 files.
  std::optional<Schema> complaints;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q16_complaints({share_of(tpch().supplier(worker), 0, 1)});
    complaints      = rows.schema();
    stages.push_back(
      {Plan::create_instance(supplier_scans.at(worker),
                             rows.exchange_sink(7, Exchange::broadcast(joins)).value())
         .value(),
       worker,
       false});
  }
  std::optional<Schema> states;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const partial = q16_partial(
      {share_of(tpch().partsupp(), worker, 4)},
      PlanNode::exchange_source(2, *parts, Exchange::broadcast(joins), part_scans).value(),
      PlanNode::exchange_source(7, *complaints, Exchange::broadcast(joins), supplier_scans)
        .value());
    states = partial.schema();
    stages.push_back(
      {Plan::create_instance(joins.at(worker),
                             partial.exchange_sink(11, Exchange::hash({1, 2, 3}, counts)).value())
         .value(),
       worker,
       true});
  }
  std::optional<Schema> counted;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const sorted = q16_counts(
      PlanNode::exchange_source(11, *states, Exchange::hash({1, 2, 3}, counts), joins).value());
    counted = sorted.schema();
    stages.push_back({Plan::create_instance(
                        counts.at(worker), sorted.exchange_sink(15, Exchange::gather(root)).value())
                        .value(),
                      worker,
                      true});
  }
  auto const result =
    q16_sorted(PlanNode::exchange_source(15, *counted, Exchange::gather(root), counts).value());
  stages.push_back(
    {Plan::create_instance(root.at(0), result.output("result").value()).value(), 2, true});

  REQUIRE(stages.size() == 17);
  auto const join_text = stages[8].plan.describe().value();
  INFO(join_text);
  CHECK(
    join_text.contains("      └─ HashJoin null_aware_left_anti [ps_suppkey] = build [s_suppkey]\n"
                       "         ├─ Project ["));
  CHECK(join_text.contains(
    "         │  └─ HashJoin inner [ps_partkey] = build [p_partkey] builds=[rf0:p_partkey]\n"));
  CHECK(join_text.contains("         └─ ExchangeSource x7 broadcast <- S7 senders=supplier[4]\n"));
  auto const count_text = stages[12].plan.describe().value();
  INFO(count_text);
  CHECK(count_text.contains(
    "   └─ Aggregate single keys=[p_brand, p_type, p_size] measures=[count(ps_suppkey)]\n"
    "      └─ Aggregate final keys=[ps_suppkey, p_brand, p_type, p_size] measures=[]\n"
    "         └─ ExchangeSource x11 hash(p_brand, p_type, p_size) <- S11 senders=join[4]\n"));

  check_rows(run_stages(stages,
                        4,
                        {{"part", {0, 1, 2, 3}},
                         {"supplier", {0, 1, 2, 3}},
                         {"join", {0, 1, 2, 3}},
                         {"count", {0, 1, 2, 3}},
                         {"root", {2}}},
                        161),
             q16_expected());
}

TEST_CASE("TPC-H query 11 as stages on 4 workers returns DuckDB's rows", "[plan][tpch_plan]")
{
  using namespace sirius;
  // The stages a StarRocks frontend plans for it: one worker scans the nation, broadcast to 4
  // joins that each scan supplier, broadcast to 4 joins that each scan partsupp with the
  // partial sum of the stock's value by part, hashed on the part key. The same stages again,
  // with scans of their own and another worker's nation, have the partial sum of all of the
  // value, gathered to one worker's final sum, which it broadcasts, times the fraction, to the
  // 4 workers of the final sums by part. Each pairs its sums with that one row by a nested-loop
  // join, whose condition is a filter above it, and sorts, gathered to the root, which sorts
  // again. The frontend's runtime filter of the one row for the sums by part is not stated.
  auto const nation_scan    = WorkerSet::create("nation", 1).value();
  auto const supplier_joins = WorkerSet::create("supplier", 4).value();
  auto const value_joins    = WorkerSet::create("value", 4).value();
  auto const total_nation   = WorkerSet::create("total_nation", 1).value();
  auto const total_supplier = WorkerSet::create("total_supplier", 4).value();
  auto const total_joins    = WorkerSet::create("total", 4).value();
  auto const least_sum      = WorkerSet::create("least", 1).value();
  auto const valued         = WorkerSet::create("valued", 4).value();
  auto const root           = WorkerSet::create("root", 1).value();
  std::vector<stage> stages;
  auto const nation = q11_nation({share_of(tpch().nation(), 0, 1)});
  stages.push_back(
    {Plan::create_instance(nation_scan.at(0),
                           nation.exchange_sink(3, Exchange::broadcast(supplier_joins)).value())
       .value(),
     3,
     false});
  // Every supplier is read once: supplier is 4 files.
  std::optional<Schema> suppliers;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows =
      q11_supplier({share_of(tpch().supplier(worker), 0, 1)},
                   PlanNode::exchange_source(
                     3, nation.schema(), Exchange::broadcast(supplier_joins), nation_scan)
                     .value(),
                   0);
    suppliers = rows.schema();
    stages.push_back(
      {Plan::create_instance(supplier_joins.at(worker),
                             rows.exchange_sink(6, Exchange::broadcast(value_joins)).value())
         .value(),
       worker,
       true});
  }
  std::optional<Schema> values;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const partial = q11_partial(
      {share_of(tpch().partsupp(), worker, 4)},
      PlanNode::exchange_source(6, *suppliers, Exchange::broadcast(value_joins), supplier_joins)
        .value(),
      1,
      true);
    values = partial.schema();
    stages.push_back(
      {Plan::create_instance(value_joins.at(worker),
                             partial.exchange_sink(10, Exchange::hash({0}, valued)).value())
         .value(),
       worker,
       true});
  }
  stages.push_back(
    {Plan::create_instance(total_nation.at(0),
                           nation.exchange_sink(15, Exchange::broadcast(total_supplier)).value())
       .value(),
     0,
     false});
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows =
      q11_supplier({share_of(tpch().supplier(worker), 0, 1)},
                   PlanNode::exchange_source(
                     15, nation.schema(), Exchange::broadcast(total_supplier), total_nation)
                     .value(),
                   2);
    stages.push_back(
      {Plan::create_instance(total_supplier.at(worker),
                             rows.exchange_sink(18, Exchange::broadcast(total_joins)).value())
         .value(),
       worker,
       true});
  }
  std::optional<Schema> totals;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const partial = q11_partial(
      {share_of(tpch().partsupp(), worker, 4)},
      PlanNode::exchange_source(18, *suppliers, Exchange::broadcast(total_joins), total_supplier)
        .value(),
      3,
      false);
    totals = partial.schema();
    stages.push_back(
      {Plan::create_instance(total_joins.at(worker),
                             partial.exchange_sink(22, Exchange::gather(least_sum)).value())
         .value(),
       worker,
       true});
  }
  auto const least = q11_least(
    PlanNode::exchange_source(22, *totals, Exchange::gather(least_sum), total_joins).value());
  stages.push_back({Plan::create_instance(
                      least_sum.at(0), least.exchange_sink(25, Exchange::broadcast(valued)).value())
                      .value(),
                    1,
                    true});
  std::optional<Schema> sorted;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q11_valued(
      PlanNode::exchange_source(10, *values, Exchange::hash({0}, valued), value_joins).value(),
      PlanNode::exchange_source(25, least.schema(), Exchange::broadcast(valued), least_sum)
        .value());
    sorted = rows.schema();
    stages.push_back({Plan::create_instance(valued.at(worker),
                                            rows.exchange_sink(29, Exchange::gather(root)).value())
                        .value(),
                      worker,
                      true});
  }
  auto const result =
    q11_sorted(PlanNode::exchange_source(29, *sorted, Exchange::gather(root), valued).value());
  stages.push_back(
    {Plan::create_instance(root.at(0), result.output("result").value()).value(), 2, true});

  REQUIRE(stages.size() == 24);
  auto const pair_text = stages[19].plan.describe().value();
  INFO(pair_text);
  CHECK(
    pair_text.contains("ExchangeSink x29 gather -> root[1]\n"
                       "└─ Sort [value desc]\n"
                       "   └─ Project [ps_partkey := "));
  CHECK(pair_text.contains(
    "         └─ NestedLoopJoin inner\n"
    "            ├─ Aggregate final keys=[ps_partkey] measures=[sum(value)]\n"
    "            │  └─ ExchangeSource x10 hash(ps_partkey) <- S10 senders=value[4]\n"
    "            └─ ExchangeSource x25 broadcast <- S25 senders=least[1]\n"));

  check_rows(run_stages(stages,
                        4,
                        {{"nation", {3}},
                         {"supplier", {0, 1, 2, 3}},
                         {"value", {0, 1, 2, 3}},
                         {"total_nation", {0}},
                         {"total_supplier", {0, 1, 2, 3}},
                         {"total", {0, 1, 2, 3}},
                         {"least", {1}},
                         {"valued", {0, 1, 2, 3}},
                         {"root", {2}}},
                        111),
             q11_expected());
}

TEST_CASE("TPC-H query 22 as stages on 4 workers returns DuckDB's rows", "[plan][tpch_plan]")
{
  using namespace sirius;
  // The stages a StarRocks frontend plans for it: 4 scans of the customer keys of orders, hashed
  // on the key; 4 scans of the codes' customers with the partial average of their positive
  // balances, gathered to one worker's final average, which it broadcasts to 4 workers that each
  // scan the codes' customers again and pair them with that one row by a nested-loop join,
  // whose condition is a filter above it, hashed on the customer key to 4 right anti joins that
  // the orders probe and whose build side is the customers, with the partial count and sum of
  // the customers without an order by code, hashed on the code to 4 final ones that sort,
  // gathered to the root, which sorts again. The frontend's runtime filter of the one row for
  // the scan of customer is not stated.
  auto const order_scans = WorkerSet::create("orders", 4).value();
  auto const averages    = WorkerSet::create("average", 4).value();
  auto const average_sum = WorkerSet::create("average_sum", 1).value();
  auto const customers   = WorkerSet::create("customer", 4).value();
  auto const joins       = WorkerSet::create("join", 4).value();
  auto const finals      = WorkerSet::create("final", 4).value();
  auto const root        = WorkerSet::create("root", 1).value();
  std::vector<stage> stages;
  std::optional<Schema> order_keys;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q22_orders({share_of(tpch().orders(), worker, 4)});
    order_keys      = rows.schema();
    stages.push_back(
      {Plan::create_instance(order_scans.at(worker),
                             rows.exchange_sink(1, Exchange::hash({0}, joins)).value())
         .value(),
       worker,
       false});
  }
  std::optional<Schema> states;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const partial = q22_partial_average({share_of(tpch().customer(), worker, 4)});
    states             = partial.schema();
    stages.push_back(
      {Plan::create_instance(averages.at(worker),
                             partial.exchange_sink(6, Exchange::gather(average_sum)).value())
         .value(),
       worker,
       false});
  }
  auto const average = q22_average(
    PlanNode::exchange_source(6, *states, Exchange::gather(average_sum), averages).value());
  stages.push_back(
    {Plan::create_instance(average_sum.at(0),
                           average.exchange_sink(8, Exchange::broadcast(customers)).value())
       .value(),
     2,
     true});
  std::optional<Schema> above;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = q22_customers(
      {share_of(tpch().customer(), worker, 4)},
      PlanNode::exchange_source(8, average.schema(), Exchange::broadcast(customers), average_sum)
        .value());
    above = rows.schema();
    stages.push_back(
      {Plan::create_instance(customers.at(worker),
                             rows.exchange_sink(11, Exchange::hash({0}, joins)).value())
         .value(),
       worker,
       true});
  }
  std::optional<Schema> counts;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const partial = q22_partial(
      PlanNode::exchange_source(1, *order_keys, Exchange::hash({0}, joins), order_scans).value(),
      PlanNode::exchange_source(11, *above, Exchange::hash({0}, joins), customers).value());
    counts = partial.schema();
    stages.push_back(
      {Plan::create_instance(joins.at(worker),
                             partial.exchange_sink(15, Exchange::hash({0}, finals)).value())
         .value(),
       worker,
       true});
  }
  std::optional<Schema> sorted;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows =
      q22_final(PlanNode::exchange_source(15, *counts, Exchange::hash({0}, finals), joins).value());
    sorted = rows.schema();
    stages.push_back({Plan::create_instance(finals.at(worker),
                                            rows.exchange_sink(18, Exchange::gather(root)).value())
                        .value(),
                      worker,
                      true});
  }
  auto const result =
    q22_sorted(PlanNode::exchange_source(18, *sorted, Exchange::gather(root), finals).value());
  stages.push_back(
    {Plan::create_instance(root.at(0), result.output("result").value()).value(), 3, true});

  REQUIRE(stages.size() == 22);
  auto const join_text = stages[13].plan.describe().value();
  INFO(join_text);
  CHECK(join_text.contains(" = substring(e"));
  CHECK(join_text.contains(
    "      └─ HashJoin right_anti [o_custkey] = build [c_custkey]\n"
    "         ├─ ExchangeSource x1 hash(o_custkey) <- S1 senders=orders[4]\n"
    "         └─ ExchangeSource x11 hash(c_custkey) <- S11 senders=customer[4]\n"));

  check_rows(run_stages(stages,
                        4,
                        {{"orders", {0, 1, 2, 3}},
                         {"average", {0, 1, 2, 3}},
                         {"average_sum", {2}},
                         {"customer", {0, 1, 2, 3}},
                         {"join", {0, 1, 2, 3}},
                         {"final", {0, 1, 2, 3}},
                         {"root", {3}}},
                        221),
             q22_expected());
}

TEST_CASE("a lowered year of a date is an Int64 that is grouped by and sorted by",
          "[plan][tpch_plan]")
{
  using namespace sirius;
  Field columns[] = {{"l_shipdate", DataType::date32, true}};
  auto const scan =
    PlanNode::scan_parquet_splits(
      "lineitem", {{share_of(tpch().lineitem(), 0, 1)}}, Schema::create(columns).value())
      .value();
  NamedExpression years[] = {{"l_year", scan.column(0).value().year().value()}};
  std::size_t keys[]      = {0};
  Measure count[]         = {{AggregateFunction::count_star, 0, "lines"}};
  SortKey order[]         = {{0}};
  auto const sorted       = scan.project(years)
                        .value()
                        .aggregate(AggregatePhase::single, keys, count)
                        .value()
                        .sort(order)
                        .value();
  std::vector<stage> stages;
  stages.push_back({Plan::create_instance(WorkerSet::create("all", 1).value().at(0),
                                          sorted.output("result").value())
                      .value(),
                    0,
                    false});

  auto con            = cpu_connection();
  auto const expected = rows_of(*con.Query("SELECT year(l_shipdate), count(*) FROM read_parquet('" +
                                           tpch().lineitem() + "') GROUP BY 1 ORDER BY 1"));
  REQUIRE(expected.size() == 7);
  auto const rows = run_stages(stages, 1, {}, 81);
  check_rows(rows, expected);
  CHECK(rows[0][0].type().id() == duckdb::LogicalTypeId::BIGINT);
}

TEST_CASE("a lowered substring is a String that is filtered on, projected and grouped by",
          "[plan][tpch_plan]")
{
  using namespace sirius;
  // A phone number is 15 characters: its characters 14 to 18 are its last two, and it has none
  // from its character 20 on.
  Field columns[] = {{"c_phone", DataType::string, true}};
  auto const scan =
    PlanNode::scan_parquet_splits(
      "customer", {{share_of(tpch().customer(), 0, 1)}}, Schema::create(columns).value())
      .value();
  auto const rows =
    scan
      .filter(scan.column(0)
                .value()
                .substring(4, 3)
                .value()
                .compare(Comparison::greater_equal, Expression::literal_string("900").value())
                .value())
      .value();
  auto const phone        = rows.column(0).value();
  NamedExpression parts[] = {{"code", phone.substring(1, 2).value()},
                             {"tail", phone.substring(14, 5).value()},
                             {"past", phone.substring(20, 2).value()}};
  std::size_t keys[]      = {0, 1, 2};
  Measure count[]         = {{AggregateFunction::count_star, 0, "customers"}};
  SortKey order[]         = {{0}, {1}};
  auto const sorted       = rows.project(parts)
                        .value()
                        .aggregate(AggregatePhase::single, keys, count)
                        .value()
                        .sort(order)
                        .value();
  std::vector<stage> stages;
  stages.push_back({Plan::create_instance(WorkerSet::create("all", 1).value().at(0),
                                          sorted.output("result").value())
                      .value(),
                    0,
                    false});

  auto con            = cpu_connection();
  auto const expected = rows_of(
    *con.Query("SELECT substring(c_phone, 1, 2), substring(c_phone, 14, 5), "
               "substring(c_phone, 20, 2), count(*) FROM read_parquet('" +
               tpch().customer() +
               "') WHERE substring(c_phone, 4, 3) >= '900' GROUP BY 1, 2, 3 ORDER BY 1, 2"));
  REQUIRE(expected.size() > 25);
  CHECK(expected[0][1].ToString().size() == 2);
  CHECK(expected[0][2].ToString().empty());
  auto const actual = run_stages(stages, 1, {}, 225);
  check_rows(actual, expected);
  CHECK(actual[0][0].type().id() == duckdb::LogicalTypeId::VARCHAR);
}

TEST_CASE("a lowered aggregate with keys and no measure returns DuckDB's distinct rows",
          "[plan][tpch_plan]")
{
  using namespace sirius;
  Field columns[] = {{"l_returnflag", DataType::string, true},
                     {"l_linestatus", DataType::string, true}};
  auto const scan =
    PlanNode::scan_parquet_splits(
      "lineitem", {{share_of(tpch().lineitem(), 0, 1)}}, Schema::create(columns).value())
      .value();
  std::size_t keys[] = {0, 1};
  SortKey order[]    = {{0}, {1}};
  auto const single  = scan.aggregate(AggregatePhase::single, keys, {}).value();
  // The partial keys are the state the final phase reads.
  auto const merged = scan.aggregate(AggregatePhase::partial, keys, {})
                        .value()
                        .aggregate(AggregatePhase::final, keys, {})
                        .value();
  auto const one      = WorkerSet::create("all", 1).value();
  auto const instance = [&](const PlanNode& body) {
    return Plan::create_instance(one.at(0), body.output("result").value()).value();
  };

  // The planner's shape of a DISTINCT: a GROUP BY with no aggregate.
  auto con = engine_connection();
  con.BeginTransaction();
  for (auto const* body : {&single, &merged}) {
    CHECK(operator_types(*lower_instance_plan(*instance(*body).c_plan(), instance_bindings{})
                            .spec.operators(*con.context)) ==
          std::vector{T::MERGE_GROUP_BY, T::PARTITION, T::HASH_GROUP_BY, T::GPU_SCAN});
  }
  con.Rollback();

  auto cpu = cpu_connection();
  auto const expected =
    rows_of(*cpu.Query("SELECT DISTINCT l_returnflag, l_linestatus FROM read_parquet('" +
                       tpch().lineitem() + "') ORDER BY l_returnflag, l_linestatus"));
  REQUIRE(expected.size() == 4);
  std::uint64_t query = 43;
  for (auto const* body : {&single, &merged}) {
    std::vector<stage> stages;
    stages.push_back({instance(body->sort(order).value()), 0, false});
    check_rows(run_stages(stages, 1, {}, query++), expected);
  }
}

TEST_CASE("a lowered one-phase aggregate is both halves, and returns DuckDB's rows",
          "[plan][tpch_plan]")
{
  using namespace sirius;
  // Queries 1 and 6 on one worker, which has all rows of every group.
  auto const one   = WorkerSet::create("all", 1).value();
  auto const split = share_of(tpch().lineitem(), 0, 1);
  auto const rows  = q1_aggregates({split}, AggregatePhase::single);
  auto const sum   = q6_sum({split}, AggregatePhase::single);
  // An average is one column, not a sum and a count.
  REQUIRE(rows.schema().size() == 10);
  auto const instance = [&](const PlanNode& body) {
    return Plan::create_instance(one.at(0), body.output("result").value()).value();
  };

  auto con = engine_connection();
  con.BeginTransaction();
  {
    auto const lowered = [&](const PlanNode& body) {
      return lower_instance_plan(*instance(body).c_plan(), instance_bindings{})
        .spec.operators(*con.context);
    };
    // As the planner wraps a GROUP BY, and an aggregate without keys.
    CHECK(
      operator_types(*lowered(rows)) ==
      std::vector{
        T::MERGE_GROUP_BY, T::PARTITION, T::HASH_GROUP_BY, T::PROJECTION, T::FILTER, T::GPU_SCAN});
    CHECK(operator_types(*lowered(sum)) ==
          std::vector{
            T::MERGE_AGGREGATE, T::UNGROUPED_AGGREGATE, T::PROJECTION, T::FILTER, T::GPU_SCAN});
  }
  con.Rollback();

  std::vector<stage> grouped;
  grouped.push_back({instance(q1_sorted(rows)), 0, false});
  check_rows(run_stages(grouped, 1, {}, 14), q1_expected());
  std::vector<stage> ungrouped;
  ungrouped.push_back({instance(sum), 0, false});
  auto const total = run_stages(ungrouped, 1, {}, 64);
  REQUIRE(total.size() == 1);
  CHECK(total[0][0].GetValue<double>() == Catch::Approx(q6_expected()).epsilon(1e-9));
}

TEST_CASE("a lowered min and max return DuckDB's rows, in two phases and in one",
          "[plan][tpch_plan]")
{
  using namespace sirius;
  Field columns[] = {{"l_returnflag", DataType::string, true},
                     {"l_extendedprice", DataType::float64, true},
                     {"l_orderkey", DataType::int64, true}};
  auto const scan =
    PlanNode::scan_parquet_splits(
      "lineitem", {{share_of(tpch().lineitem(), 0, 1)}}, Schema::create(columns).value())
      .value();
  std::size_t keys[] = {0};
  Measure measures[] = {{AggregateFunction::min, 1, "least_price"},
                        {AggregateFunction::max, 1, "most_price"},
                        {AggregateFunction::min, 2, "first_order"},
                        {AggregateFunction::max, 2, "last_order"}};
  // The state of a min is a min and that of a max a max: one column each, after the key.
  Measure merged[]   = {{AggregateFunction::min, 1, "least_price"},
                        {AggregateFunction::max, 2, "most_price"},
                        {AggregateFunction::min, 3, "first_order"},
                        {AggregateFunction::max, 4, "last_order"}};
  SortKey order[]    = {{0}};
  auto const partial = scan.aggregate(AggregatePhase::partial, keys, measures).value();
  REQUIRE(partial.schema().size() == 5);
  auto const two_phases   = partial.aggregate(AggregatePhase::final, keys, merged).value();
  auto const one_phase    = scan.aggregate(AggregatePhase::single, keys, measures).value();
  auto const ungrouped    = scan.aggregate(AggregatePhase::single, {}, measures).value();
  auto const one          = WorkerSet::create("all", 1).value();
  auto const rows_of_plan = [&](const PlanNode& body, std::uint64_t query) {
    std::vector<stage> stages;
    stages.push_back(
      {Plan::create_instance(one.at(0), body.output("result").value()).value(), 0, false});
    return run_stages(stages, 1, {}, query);
  };

  auto con            = cpu_connection();
  auto const extremes = std::string(
                          "min(l_extendedprice), max(l_extendedprice), "
                          "min(l_orderkey), max(l_orderkey) FROM read_parquet('") +
                        tpch().lineitem() + "')";
  auto const expected = rows_of(*con.Query("SELECT l_returnflag, " + extremes +
                                           " GROUP BY l_returnflag ORDER BY l_returnflag"));
  REQUIRE(expected.size() == 3);
  check_rows(rows_of_plan(two_phases.sort(order).value(), 24), expected);
  check_rows(rows_of_plan(one_phase.sort(order).value(), 25), expected);
  check_rows(rows_of_plan(ungrouped, 26), rows_of(*con.Query("SELECT " + extremes)));
}

TEST_CASE("a lowered count of a column leaves out its NULLs, in two phases and in one",
          "[plan][tpch_plan]")
{
  using namespace sirius;
  Field columns[] = {{"l_returnflag", DataType::string, true},
                     {"l_receiptdate", DataType::date32, true},
                     {"l_commitdate", DataType::date32, true},
                     {"l_suppkey", DataType::int64, true}};
  auto const scan =
    PlanNode::scan_parquet_splits(
      "lineitem", {{share_of(tpch().lineitem(), 0, 1)}}, Schema::create(columns).value())
      .value();
  // The supplier of a late line, and a NULL for a line on time.
  auto const late =
    scan.column(1).value().compare(Comparison::greater, scan.column(2).value()).value();
  NamedExpression suppliers[] = {
    {"l_returnflag", scan.column(0).value()},
    {"late_supplier",
     late.case_(scan.column(3).value(), Expression::literal_null(DataType::int64).value())
       .value()}};
  auto const rows    = scan.project(suppliers).value();
  std::size_t keys[] = {0};
  Measure measures[] = {{AggregateFunction::count, 1, "late_lines"},
                        {AggregateFunction::count_star, 0, "lines"}};
  // The state of a count is a count, which the final phase adds up.
  Measure merged[]   = {{AggregateFunction::count, 1, "late_lines"},
                        {AggregateFunction::count_star, 2, "lines"}};
  SortKey order[]    = {{0}};
  auto const partial = rows.aggregate(AggregatePhase::partial, keys, measures).value();
  REQUIRE(partial.schema().size() == 3);
  auto const two_phases   = partial.aggregate(AggregatePhase::final, keys, merged).value();
  auto const one_phase    = rows.aggregate(AggregatePhase::single, keys, measures).value();
  auto const ungrouped    = rows.aggregate(AggregatePhase::single, {}, measures).value();
  auto const one          = WorkerSet::create("all", 1).value();
  auto const rows_of_plan = [&](const PlanNode& body, std::uint64_t query) {
    std::vector<stage> stages;
    stages.push_back(
      {Plan::create_instance(one.at(0), body.output("result").value()).value(), 0, false});
    return run_stages(stages, 1, {}, query);
  };

  auto con          = cpu_connection();
  auto const counts = std::string(
                        "count(CASE WHEN l_receiptdate > l_commitdate THEN l_suppkey END), "
                        "count(*) FROM read_parquet('") +
                      tpch().lineitem() + "')";
  auto const expected = rows_of(
    *con.Query("SELECT l_returnflag, " + counts + " GROUP BY l_returnflag ORDER BY l_returnflag"));
  REQUIRE(expected.size() == 3);
  REQUIRE(expected[0][1].GetValue<std::int64_t>() < expected[0][2].GetValue<std::int64_t>());
  check_rows(rows_of_plan(two_phases.sort(order).value(), 27), expected);
  check_rows(rows_of_plan(one_phase.sort(order).value(), 28), expected);
  check_rows(rows_of_plan(ungrouped, 29), rows_of(*con.Query("SELECT " + counts)));
}

TEST_CASE(
  "a lowered left outer join returns DuckDB's rows, with the probe rows that have no "
  "match",
  "[plan][tpch_plan]")
{
  using namespace sirius;
  // The first 300 customers with their orders. A third of them have no order: each is one row,
  // with NULLs for the order's columns.
  Field customer_columns[] = {{"c_custkey", DataType::int64, true},
                              {"c_name", DataType::string, true}};
  Field order_columns[]    = {{"o_custkey", DataType::int64, true},
                              {"o_orderkey", DataType::int64, true}};
  auto const customers     = [&](std::vector<ScanSplit> splits) {
    auto const scan =
      PlanNode::scan_parquet_splits("customer", splits, Schema::create(customer_columns).value())
        .value();
    return scan
      .filter(scan.column(0)
                .value()
                .compare(Comparison::less_equal, Expression::literal_int64(300).value())
                .value())
      .value();
  };
  auto const orders = [&](std::vector<ScanSplit> splits) {
    return PlanNode::scan_parquet_splits("orders", splits, Schema::create(order_columns).value())
      .value();
  };
  std::size_t key[] = {0};
  SortKey order[]   = {{0}, {3}};
  auto const joined = [&](const PlanNode& probe, const PlanNode& build) {
    return probe.hash_join(build, JoinType::left, key, key).value().sort(order).value();
  };

  auto con            = cpu_connection();
  auto const expected = rows_of(*con.Query(
    "SELECT c_custkey, c_name, o_custkey, o_orderkey FROM read_parquet('" + tpch().customer() +
    "') LEFT JOIN read_parquet('" + tpch().orders() +
    "') ON c_custkey = o_custkey WHERE c_custkey <= 300 ORDER BY c_custkey, o_orderkey"));
  REQUIRE(std::count_if(expected.begin(), expected.end(), [](auto const& row) {
            return row[2].IsNull() && row[3].IsNull();
          }) == 100);
  REQUIRE(expected.size() > 1000);

  // On one worker, whose join builds from a scan.
  auto const one = WorkerSet::create("all", 1).value();
  std::vector<stage> single;
  single.push_back({Plan::create_instance(one.at(0),
                                          joined(customers({share_of(tpch().customer(), 0, 1)}),
                                                 orders({share_of(tpch().orders(), 0, 1)}))
                                            .output("result")
                                            .value())
                      .value(),
                    0,
                    false});
  check_rows(run_stages(single, 1, {}, 133), expected);

  // On 4 workers, as a shuffle join: both inputs are hashed on the customer key to 4 joins that
  // sort, gathered to the root, which sorts again.
  auto const customer_scans = WorkerSet::create("customer", 4).value();
  auto const order_scans    = WorkerSet::create("orders", 4).value();
  auto const joins          = WorkerSet::create("join", 4).value();
  auto const root           = WorkerSet::create("root", 1).value();
  std::vector<stage> stages;
  std::optional<Schema> probe;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = customers({share_of(tpch().customer(), worker, 4)});
    probe           = rows.schema();
    stages.push_back(
      {Plan::create_instance(customer_scans.at(worker),
                             rows.exchange_sink(1, Exchange::hash({0}, joins)).value())
         .value(),
       worker,
       false});
  }
  std::optional<Schema> build;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = orders({share_of(tpch().orders(), worker, 4)});
    build           = rows.schema();
    stages.push_back(
      {Plan::create_instance(order_scans.at(worker),
                             rows.exchange_sink(2, Exchange::hash({0}, joins)).value())
         .value(),
       worker,
       false});
  }
  std::optional<Schema> sorted;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = joined(
      PlanNode::exchange_source(1, *probe, Exchange::hash({0}, joins), customer_scans).value(),
      PlanNode::exchange_source(2, *build, Exchange::hash({0}, joins), order_scans).value());
    sorted = rows.schema();
    stages.push_back({Plan::create_instance(joins.at(worker),
                                            rows.exchange_sink(3, Exchange::gather(root)).value())
                        .value(),
                      worker,
                      true});
  }
  auto const result = PlanNode::exchange_source(3, *sorted, Exchange::gather(root), joins)
                        .value()
                        .sort(order)
                        .value();
  stages.push_back(
    {Plan::create_instance(root.at(0), result.output("result").value()).value(), 0, true});
  check_rows(
    run_stages(
      stages,
      4,
      {{"customer", {0, 1, 2, 3}}, {"orders", {0, 1, 2, 3}}, {"join", {0, 1, 2, 3}}, {"root", {0}}},
      134),
    expected);
}

TEST_CASE(
  "a lowered right semi join returns DuckDB's rows: each build row that has a match, one "
  "time",
  "[plan][tpch_plan]")
{
  using namespace sirius;
  // The first 300 customers that have an order. A third of them have none, and the others
  // have several: each of those is one row, of the customer's columns.
  Field order_columns[]    = {{"o_custkey", DataType::int64, true}};
  Field customer_columns[] = {{"c_custkey", DataType::int64, true},
                              {"c_name", DataType::string, true}};
  auto const orders        = [&](std::vector<ScanSplit> splits) {
    return PlanNode::scan_parquet_splits("orders", splits, Schema::create(order_columns).value())
      .value();
  };
  auto const customers = [&](std::vector<ScanSplit> splits) {
    auto const scan =
      PlanNode::scan_parquet_splits("customer", splits, Schema::create(customer_columns).value())
        .value();
    return scan
      .filter(scan.column(0)
                .value()
                .compare(Comparison::less_equal, Expression::literal_int64(300).value())
                .value())
      .value();
  };
  std::size_t key[] = {0};
  SortKey order[]   = {{0}};
  auto const joined = [&](const PlanNode& probe, const PlanNode& build) {
    return probe.hash_join(build, JoinType::right_semi, key, key).value().sort(order).value();
  };

  auto con            = cpu_connection();
  auto const expected = rows_of(
    *con.Query("SELECT c_custkey, c_name FROM read_parquet('" + tpch().customer() +
               "') WHERE c_custkey <= 300 AND c_custkey IN (SELECT o_custkey FROM read_parquet('" +
               tpch().orders() + "')) ORDER BY c_custkey"));
  REQUIRE(expected.size() == 200);
  auto const matches = rows_of(*con.Query("SELECT count(*) FROM read_parquet('" + tpch().orders() +
                                          "') WHERE o_custkey <= 300"));
  REQUIRE(matches[0][0].GetValue<std::int64_t>() > 1000);

  // On one worker, whose join builds from a scan.
  auto const one = WorkerSet::create("all", 1).value();
  std::vector<stage> single;
  single.push_back({Plan::create_instance(one.at(0),
                                          joined(orders({share_of(tpch().orders(), 0, 1)}),
                                                 customers({share_of(tpch().customer(), 0, 1)}))
                                            .output("result")
                                            .value())
                      .value(),
                    0,
                    false});
  check_rows(run_stages(single, 1, {}, 202), expected);

  // On 4 workers, as a shuffle join: both inputs are hashed on the customer key to 4 joins that
  // sort, gathered to the root, which sorts again.
  auto const order_scans    = WorkerSet::create("orders", 4).value();
  auto const customer_scans = WorkerSet::create("customer", 4).value();
  auto const joins          = WorkerSet::create("join", 4).value();
  auto const root           = WorkerSet::create("root", 1).value();
  std::vector<stage> stages;
  std::optional<Schema> probe;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = orders({share_of(tpch().orders(), worker, 4)});
    probe           = rows.schema();
    stages.push_back(
      {Plan::create_instance(order_scans.at(worker),
                             rows.exchange_sink(1, Exchange::hash({0}, joins)).value())
         .value(),
       worker,
       false});
  }
  std::optional<Schema> build;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = customers({share_of(tpch().customer(), worker, 4)});
    build           = rows.schema();
    stages.push_back(
      {Plan::create_instance(customer_scans.at(worker),
                             rows.exchange_sink(2, Exchange::hash({0}, joins)).value())
         .value(),
       worker,
       false});
  }
  std::optional<Schema> sorted;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = joined(
      PlanNode::exchange_source(1, *probe, Exchange::hash({0}, joins), order_scans).value(),
      PlanNode::exchange_source(2, *build, Exchange::hash({0}, joins), customer_scans).value());
    sorted = rows.schema();
    stages.push_back({Plan::create_instance(joins.at(worker),
                                            rows.exchange_sink(3, Exchange::gather(root)).value())
                        .value(),
                      worker,
                      true});
  }
  auto const result = PlanNode::exchange_source(3, *sorted, Exchange::gather(root), joins)
                        .value()
                        .sort(order)
                        .value();
  stages.push_back(
    {Plan::create_instance(root.at(0), result.output("result").value()).value(), 0, true});
  check_rows(
    run_stages(
      stages,
      4,
      {{"orders", {0, 1, 2, 3}}, {"customer", {0, 1, 2, 3}}, {"join", {0, 1, 2, 3}}, {"root", {0}}},
      203),
    expected);
}

TEST_CASE("a lowered right anti join returns DuckDB's rows: each build row that has no match",
          "[plan][tpch_plan]")
{
  using namespace sirius;
  // The first 300 customers that have no order. A third of them have none; the others have
  // several, and none of those is a row. With the orders of one customer only, every other
  // customer is a row, and the joins that this customer's key is not hashed to read no order.
  Field order_columns[]    = {{"o_custkey", DataType::int64, true}};
  Field customer_columns[] = {{"c_custkey", DataType::int64, true},
                              {"c_name", DataType::string, true}};
  auto const orders        = [&](std::vector<ScanSplit> splits, std::optional<std::int64_t> of) {
    auto const scan =
      PlanNode::scan_parquet_splits("orders", splits, Schema::create(order_columns).value())
        .value();
    if (!of) { return scan; }
    return scan
      .filter(scan.column(0)
                .value()
                .compare(Comparison::equal, Expression::literal_int64(*of).value())
                .value())
      .value();
  };
  auto const customers = [&](std::vector<ScanSplit> splits) {
    auto const scan =
      PlanNode::scan_parquet_splits("customer", splits, Schema::create(customer_columns).value())
        .value();
    return scan
      .filter(scan.column(0)
                .value()
                .compare(Comparison::less_equal, Expression::literal_int64(300).value())
                .value())
      .value();
  };
  std::size_t key[] = {0};
  SortKey order[]   = {{0}};
  auto const joined = [&](const PlanNode& probe, const PlanNode& build) {
    return probe.hash_join(build, JoinType::right_anti, key, key).value().sort(order).value();
  };

  auto con                  = cpu_connection();
  auto const without_orders = [&](const std::string& of) {
    return rows_of(*con.Query("SELECT c_custkey, c_name FROM read_parquet('" + tpch().customer() +
                              "') WHERE c_custkey <= 300 AND NOT EXISTS (SELECT * FROM "
                              "read_parquet('" +
                              tpch().orders() + "') WHERE o_custkey = c_custkey" + of +
                              ") ORDER BY c_custkey"));
  };
  auto const expected = without_orders("");
  REQUIRE(expected.size() == 100);
  auto const matches = rows_of(*con.Query("SELECT count(*) FROM read_parquet('" + tpch().orders() +
                                          "') WHERE o_custkey <= 300"));
  REQUIRE(matches[0][0].GetValue<std::int64_t>() > 1000);
  auto const all_but_one = without_orders(" AND o_custkey = 1");
  REQUIRE(all_but_one.size() == 299);

  // On one worker, whose join builds from a scan.
  auto const one = WorkerSet::create("all", 1).value();
  std::vector<stage> single;
  single.push_back({Plan::create_instance(one.at(0),
                                          joined(orders({share_of(tpch().orders(), 0, 1)}, {}),
                                                 customers({share_of(tpch().customer(), 0, 1)}))
                                            .output("result")
                                            .value())
                      .value(),
                    0,
                    false});
  check_rows(run_stages(single, 1, {}, 222), expected);

  // On 4 workers, as a shuffle join: both inputs are hashed on the customer key to 4 joins that
  // sort, gathered to the root, which sorts again.
  auto const order_scans    = WorkerSet::create("orders", 4).value();
  auto const customer_scans = WorkerSet::create("customer", 4).value();
  auto const joins          = WorkerSet::create("join", 4).value();
  auto const root           = WorkerSet::create("root", 1).value();
  auto const on_4_workers   = [&](std::optional<std::int64_t> of, std::uint64_t query) {
    std::vector<stage> stages;
    std::optional<Schema> probe;
    for (worker_t worker = 0; worker < 4; ++worker) {
      auto const rows = orders({share_of(tpch().orders(), worker, 4)}, of);
      probe           = rows.schema();
      stages.push_back(
        {Plan::create_instance(order_scans.at(worker),
                               rows.exchange_sink(1, Exchange::hash({0}, joins)).value())
           .value(),
         worker,
         false});
    }
    std::optional<Schema> build;
    for (worker_t worker = 0; worker < 4; ++worker) {
      auto const rows = customers({share_of(tpch().customer(), worker, 4)});
      build           = rows.schema();
      stages.push_back(
        {Plan::create_instance(customer_scans.at(worker),
                               rows.exchange_sink(2, Exchange::hash({0}, joins)).value())
           .value(),
         worker,
         false});
    }
    std::optional<Schema> sorted;
    for (worker_t worker = 0; worker < 4; ++worker) {
      auto const rows = joined(
        PlanNode::exchange_source(1, *probe, Exchange::hash({0}, joins), order_scans).value(),
        PlanNode::exchange_source(2, *build, Exchange::hash({0}, joins), customer_scans).value());
      sorted = rows.schema();
      stages.push_back({Plan::create_instance(joins.at(worker),
                                              rows.exchange_sink(3, Exchange::gather(root)).value())
                          .value(),
                        worker,
                        true});
    }
    auto const result = PlanNode::exchange_source(3, *sorted, Exchange::gather(root), joins)
                          .value()
                          .sort(order)
                          .value();
    stages.push_back(
      {Plan::create_instance(root.at(0), result.output("result").value()).value(), 0, true});
    return run_stages(
      stages,
      4,
      {{"orders", {0, 1, 2, 3}}, {"customer", {0, 1, 2, 3}}, {"join", {0, 1, 2, 3}}, {"root", {0}}},
      query);
  };
  check_rows(on_4_workers({}, 223), expected);
  // Three of the 4 joins read no order: each returns every customer it reads.
  check_rows(on_4_workers(1, 224), all_but_one);
}

TEST_CASE(
  "a lowered right outer join returns DuckDB's rows, with the build rows that have no match "
  "and those of a NULL key",
  "[plan][tpch_plan]")
{
  using namespace sirius;
  // The first 300 customers, each with each of its orders. A third of them have no order: each
  // is one row, with NULLs for the order's columns. No key of the test's data is NULL, so a
  // CASE makes the key of the first 30 customers a NULL, and the customer of the orders of the
  // first 60. With the orders of one customer only, every other customer is such a row, and
  // the joins that this customer's key is not hashed to read no order.
  Field order_columns[]    = {{"o_custkey", DataType::int64, true},
                              {"o_orderkey", DataType::int64, true}};
  Field customer_columns[] = {{"c_custkey", DataType::int64, true},
                              {"c_name", DataType::string, true}};
  auto const int64  = [](std::int64_t value) { return Expression::literal_int64(value).value(); };
  auto const none   = Expression::literal_null(DataType::int64).value();
  auto const orders = [&](std::vector<ScanSplit> splits,
                          bool null_keys,
                          std::optional<std::int64_t> of) {
    auto const scan =
      PlanNode::scan_parquet_splits("orders", splits, Schema::create(order_columns).value())
        .value();
    auto const rows =
      of
        ? scan.filter(scan.column(0).value().compare(Comparison::equal, int64(*of)).value()).value()
        : scan;
    auto const key        = rows.column(0).value();
    NamedExpression row[] = {
      {"o_custkey",
       null_keys ? key.compare(Comparison::less_equal, int64(60)).value().case_(none, key).value()
                 : key},
      {"o_orderkey", rows.column(1).value()}};
    return rows.project(row).value();
  };
  auto const customers = [&](std::vector<ScanSplit> splits, bool null_keys) {
    auto const scan =
      PlanNode::scan_parquet_splits("customer", splits, Schema::create(customer_columns).value())
        .value();
    auto const rows =
      scan.filter(scan.column(0).value().compare(Comparison::less_equal, int64(300)).value())
        .value();
    auto const key        = rows.column(0).value();
    NamedExpression row[] = {
      {"c_custkey",
       null_keys ? key.compare(Comparison::less_equal, int64(30)).value().case_(none, key).value()
                 : key},
      {"c_name", rows.column(1).value()}};
    return rows.project(row).value();
  };
  std::size_t key[] = {0};
  SortKey order[]   = {{3}, {1}};
  auto const joined = [&](const PlanNode& probe, const PlanNode& build) {
    return probe.hash_join(build, JoinType::right, key, key).value().sort(order).value();
  };

  struct rule {
    bool null_keys;
    std::optional<std::int64_t> of;
    std::size_t unmatched;
    std::size_t null_build_keys;
    std::uint64_t query;
  };
  // No NULL: the 100 customers without an order are a row each. NULL keys: a customer whose
  // key is NULL matches no order, and an order whose customer is NULL is not a row, so the 30
  // customers after the first 30 have no match either, 20 of them customers with an order. The
  // orders of one customer: the other 299 have no match.
  for (auto const& [null_keys, of, unmatched, null_build_keys, query] :
       {rule{false, {}, 100, 0, 135}, rule{true, {}, 140, 30, 137}, rule{false, 1, 299, 0, 139}}) {
    INFO("NULL keys " << null_keys << ", orders of one customer " << of.has_value());
    auto con            = cpu_connection();
    auto const expected = rows_of(*con.Query(
      std::string("SELECT o, o_orderkey, k, c_name FROM (SELECT ") +
      (null_keys ? "CASE WHEN o_custkey <= 60 THEN NULL ELSE o_custkey END" : "o_custkey") +
      " AS o, o_orderkey FROM read_parquet('" + tpch().orders() + "')" +
      (of ? " WHERE o_custkey = " + std::to_string(*of) : "") + ") RIGHT JOIN (SELECT " +
      (null_keys ? "CASE WHEN c_custkey <= 30 THEN NULL ELSE c_custkey END" : "c_custkey") +
      " AS k, c_name FROM read_parquet('" + tpch().customer() +
      "') WHERE c_custkey <= 300) ON o = k ORDER BY c_name, o_orderkey"));
    REQUIRE(
      static_cast<std::size_t>(std::count_if(expected.begin(), expected.end(), [](auto const& row) {
        return row[0].IsNull() && row[1].IsNull();
      })) == unmatched);
    REQUIRE(static_cast<std::size_t>(std::count_if(
              expected.begin(), expected.end(), [](auto const& row) { return row[2].IsNull(); })) ==
            null_build_keys);
    REQUIRE(expected.size() > unmatched);

    // On one worker, whose join builds from a scan.
    auto const one = WorkerSet::create("all", 1).value();
    std::vector<stage> single;
    single.push_back(
      {Plan::create_instance(one.at(0),
                             joined(orders({share_of(tpch().orders(), 0, 1)}, null_keys, of),
                                    customers({share_of(tpch().customer(), 0, 1)}, null_keys))
                               .output("result")
                               .value())
         .value(),
       0,
       false});
    check_rows(run_stages(single, 1, {}, query), expected);

    // On 4 workers, as a shuffle join: both inputs are hashed on the customer key to 4 joins
    // that sort, gathered to the root, which sorts again.
    auto const order_scans    = WorkerSet::create("orders", 4).value();
    auto const customer_scans = WorkerSet::create("customer", 4).value();
    auto const joins          = WorkerSet::create("join", 4).value();
    auto const root           = WorkerSet::create("root", 1).value();
    std::vector<stage> stages;
    std::optional<Schema> probe;
    for (worker_t worker = 0; worker < 4; ++worker) {
      auto const rows = orders({share_of(tpch().orders(), worker, 4)}, null_keys, of);
      probe           = rows.schema();
      stages.push_back(
        {Plan::create_instance(order_scans.at(worker),
                               rows.exchange_sink(1, Exchange::hash({0}, joins)).value())
           .value(),
         worker,
         false});
    }
    std::optional<Schema> build;
    for (worker_t worker = 0; worker < 4; ++worker) {
      auto const rows = customers({share_of(tpch().customer(), worker, 4)}, null_keys);
      build           = rows.schema();
      stages.push_back(
        {Plan::create_instance(customer_scans.at(worker),
                               rows.exchange_sink(2, Exchange::hash({0}, joins)).value())
           .value(),
         worker,
         false});
    }
    std::optional<Schema> sorted;
    for (worker_t worker = 0; worker < 4; ++worker) {
      auto const rows = joined(
        PlanNode::exchange_source(1, *probe, Exchange::hash({0}, joins), order_scans).value(),
        PlanNode::exchange_source(2, *build, Exchange::hash({0}, joins), customer_scans).value());
      sorted = rows.schema();
      stages.push_back({Plan::create_instance(joins.at(worker),
                                              rows.exchange_sink(3, Exchange::gather(root)).value())
                          .value(),
                        worker,
                        true});
    }
    auto const result = PlanNode::exchange_source(3, *sorted, Exchange::gather(root), joins)
                          .value()
                          .sort(order)
                          .value();
    stages.push_back(
      {Plan::create_instance(root.at(0), result.output("result").value()).value(), 0, true});
    check_rows(run_stages(stages,
                          4,
                          {{"orders", {0, 1, 2, 3}},
                           {"customer", {0, 1, 2, 3}},
                           {"join", {0, 1, 2, 3}},
                           {"root", {0}}},
                          query + 1),
               expected);
  }
}

TEST_CASE(
  "a lowered count join returns DuckDB's count by build key over a left join, with a 0 for the "
  "keys without a match and for the NULL key",
  "[plan][tpch_plan]")
{
  using namespace sirius;
  // The first 300 customers, each key with the number of its orders. A third of them have no
  // order: their count is 0. No key of the test's data is NULL, so a CASE makes the key of the
  // first 30 customers a NULL, and the customer of the orders of the first 60: the NULL keys
  // are one row, whose count is 0. With the orders of one customer only, the joins that this
  // customer's key is not hashed to read no order, and with those of customer 0, which no
  // order has, no join reads one.
  Field order_columns[]    = {{"o_custkey", DataType::int64, true}};
  Field customer_columns[] = {{"c_name", DataType::string, true},
                              {"c_custkey", DataType::int64, true}};
  auto const int64  = [](std::int64_t value) { return Expression::literal_int64(value).value(); };
  auto const none   = Expression::literal_null(DataType::int64).value();
  auto const orders = [&](std::vector<ScanSplit> splits,
                          bool null_keys,
                          std::optional<std::int64_t> of) {
    auto const scan =
      PlanNode::scan_parquet_splits("orders", splits, Schema::create(order_columns).value())
        .value();
    auto const rows =
      of
        ? scan.filter(scan.column(0).value().compare(Comparison::equal, int64(*of)).value()).value()
        : scan;
    auto const key        = rows.column(0).value();
    NamedExpression row[] = {
      {"o_custkey",
       null_keys ? key.compare(Comparison::less_equal, int64(60)).value().case_(none, key).value()
                 : key}};
    return rows.project(row).value();
  };
  auto const customers = [&](std::vector<ScanSplit> splits, bool null_keys) {
    auto const scan =
      PlanNode::scan_parquet_splits("customer", splits, Schema::create(customer_columns).value())
        .value();
    auto const rows =
      scan.filter(scan.column(1).value().compare(Comparison::less_equal, int64(300)).value())
        .value();
    auto const key        = rows.column(1).value();
    NamedExpression row[] = {
      {"c_name", rows.column(0).value()},
      {"c_custkey",
       null_keys ? key.compare(Comparison::less_equal, int64(30)).value().case_(none, key).value()
                 : key}};
    return rows.project(row).value();
  };
  std::size_t order_key[] = {0}, customer_key[] = {1};
  SortKey order[]    = {{0}};
  auto const counted = [&](const PlanNode& probe, const PlanNode& build) {
    return probe.hash_join_count(build, order_key, customer_key, "c_count")
      .value()
      .sort(order)
      .value();
  };

  struct rule {
    bool null_keys;
    std::optional<std::int64_t> of;
    std::size_t keys;
    std::size_t without_match;
    std::uint64_t query;
  };
  // No NULL: the 100 customers without an order count 0. NULL keys: the 30 customers of a NULL
  // key are one row, and the 30 after them count 0 as well, since the customer of their orders
  // is NULL. The orders of one customer: the other 299 count 0. No order: all 300 do.
  for (auto const& [null_keys, of, keys, without_match, query] : {rule{false, {}, 300, 100, 240},
                                                                  rule{true, {}, 271, 111, 242},
                                                                  rule{false, 1, 300, 299, 244},
                                                                  rule{false, 0, 300, 300, 246}}) {
    INFO("NULL keys " << null_keys << ", orders of customer " << (of ? *of : -1));
    auto con            = cpu_connection();
    auto const expected = rows_of(*con.Query(
      std::string("SELECT k, count(o) FROM (SELECT ") +
      (null_keys ? "CASE WHEN c_custkey <= 30 THEN NULL ELSE c_custkey END" : "c_custkey") +
      " AS k FROM read_parquet('" + tpch().customer() +
      "') WHERE c_custkey <= 300) LEFT JOIN (SELECT " +
      (null_keys ? "CASE WHEN o_custkey <= 60 THEN NULL ELSE o_custkey END" : "o_custkey") +
      " AS o FROM read_parquet('" + tpch().orders() + "')" +
      (of ? " WHERE o_custkey = " + std::to_string(*of) : "") +
      ") ON o = k GROUP BY k ORDER BY k"));
    REQUIRE(expected.size() == keys);
    REQUIRE(
      static_cast<std::size_t>(std::count_if(expected.begin(), expected.end(), [](auto const& row) {
        return row[1].template GetValue<std::int64_t>() == 0;
      })) == without_match);
    REQUIRE(static_cast<std::size_t>(std::count_if(
              expected.begin(), expected.end(), [](auto const& row) { return row[0].IsNull(); })) ==
            (null_keys ? 1 : 0));

    // On one worker, whose join builds from a scan.
    auto const one = WorkerSet::create("all", 1).value();
    std::vector<stage> single;
    single.push_back(
      {Plan::create_instance(one.at(0),
                             counted(orders({share_of(tpch().orders(), 0, 1)}, null_keys, of),
                                     customers({share_of(tpch().customer(), 0, 1)}, null_keys))
                               .output("result")
                               .value())
         .value(),
       0,
       false});
    check_rows(run_stages(single, 1, {}, query), expected);

    // On 4 workers, as a shuffle join: both inputs are hashed on the customer key to 4 joins
    // that sort, gathered to the root, which sorts again.
    auto const order_scans    = WorkerSet::create("orders", 4).value();
    auto const customer_scans = WorkerSet::create("customer", 4).value();
    auto const joins          = WorkerSet::create("join", 4).value();
    auto const root           = WorkerSet::create("root", 1).value();
    std::vector<stage> stages;
    std::optional<Schema> probe;
    for (worker_t worker = 0; worker < 4; ++worker) {
      auto const rows = orders({share_of(tpch().orders(), worker, 4)}, null_keys, of);
      probe           = rows.schema();
      stages.push_back(
        {Plan::create_instance(order_scans.at(worker),
                               rows.exchange_sink(1, Exchange::hash({0}, joins)).value())
           .value(),
         worker,
         false});
    }
    std::optional<Schema> build;
    for (worker_t worker = 0; worker < 4; ++worker) {
      auto const rows = customers({share_of(tpch().customer(), worker, 4)}, null_keys);
      build           = rows.schema();
      stages.push_back(
        {Plan::create_instance(customer_scans.at(worker),
                               rows.exchange_sink(2, Exchange::hash({1}, joins)).value())
           .value(),
         worker,
         false});
    }
    std::optional<Schema> sorted;
    for (worker_t worker = 0; worker < 4; ++worker) {
      auto const rows = counted(
        PlanNode::exchange_source(1, *probe, Exchange::hash({0}, joins), order_scans).value(),
        PlanNode::exchange_source(2, *build, Exchange::hash({1}, joins), customer_scans).value());
      sorted = rows.schema();
      stages.push_back({Plan::create_instance(joins.at(worker),
                                              rows.exchange_sink(3, Exchange::gather(root)).value())
                          .value(),
                        worker,
                        true});
    }
    auto const result = PlanNode::exchange_source(3, *sorted, Exchange::gather(root), joins)
                          .value()
                          .sort(order)
                          .value();
    stages.push_back(
      {Plan::create_instance(root.at(0), result.output("result").value()).value(), 0, true});
    check_rows(run_stages(stages,
                          4,
                          {{"orders", {0, 1, 2, 3}},
                           {"customer", {0, 1, 2, 3}},
                           {"join", {0, 1, 2, 3}},
                           {"root", {0}}},
                          query + 1),
               expected);
  }
}

TEST_CASE(
  "a lowered partial aggregate that states the HAVING drops the groups it has whole, and the "
  "final aggregate and the filter return DuckDB's rows",
  "[plan][tpch_plan]")
{
  using namespace sirius;
  // The orders of more than 250 items, as query 18 finds its large orders. lineitem is in 4
  // files of a quarter of the order keys each, in several row groups: no order is in two files.
  // `sorted` has the lines in key order, so an order inside the key range of a row group is
  // whole there, and an order at the end of one goes on in the next, which is another scan
  // batch, and on 4 workers that each read a share of every file, another worker. In `mixed`
  // the lines are in the order of their parts: every row group has keys of the whole file.
  auto con = cpu_connection();
  struct layout {
    std::string name;
    std::string order;
    bool whole_groups;
    std::uint64_t query;
  };
  auto const expected = rows_of(
    *con.Query("SELECT l_orderkey, sum(l_quantity) FROM read_parquet('" + tpch().lineitem() +
               "') GROUP BY l_orderkey HAVING sum(l_quantity) > 250 ORDER BY l_orderkey"));
  REQUIRE(expected.size() > 100);

  Field columns[]   = {{"l_orderkey", DataType::int64, true},
                       {"l_quantity", DataType::float64, true}};
  std::size_t key[] = {0};
  Measure sum[]     = {{AggregateFunction::sum, 1, "sum_qty"}};
  SortKey order[]   = {{0}};
  auto const large  = [](const PlanNode& rows) {
    return rows.column(1)
      .value()
      .compare(Comparison::greater, Expression::literal_float64(250).value())
      .value();
  };
  auto const partial = [&](std::vector<ScanSplit> splits) {
    auto const states =
      PlanNode::scan_parquet_splits("lineitem", splits, Schema::create(columns).value())
        .value()
        .aggregate(AggregatePhase::partial, key, sum)
        .value();
    return states.having(large(states)).value();
  };
  auto const merged = [&](const PlanNode& states) {
    auto const sums = states.aggregate(AggregatePhase::final, key, sum).value();
    return sums.filter(large(sums)).value().sort(order).value();
  };

  for (auto const& [name, order_by, whole_groups, query] :
       {layout{"sorted", "l_orderkey", true, 241},
        layout{"mixed", "l_partkey, l_orderkey", false, 243}}) {
    INFO("lineitem " << name);
    std::vector<std::string> files;
    std::string list;
    for (int file = 0; file < 4; ++file) {
      files.push_back(
        (tpch().directory / ("having_" + name + "_" + std::to_string(file) + ".parquet")).string());
      list += (file ? ", '" : "'") + files.back() + "'";
      auto const copied =
        con.Query("COPY (SELECT l_orderkey, l_quantity FROM read_parquet('" + tpch().lineitem() +
                  "') WHERE l_orderkey > " + std::to_string(file * 150000) +
                  " AND l_orderkey <= " + std::to_string((file + 1) * 150000) + " ORDER BY " +
                  order_by + ") TO '" + files.back() + "' (FORMAT parquet, ROW_GROUP_SIZE 20000)");
      INFO(copied->GetError());
      REQUIRE_FALSE(copied->HasError());
    }
    // Row groups of a file whose key ranges meet at their ends: an order in two of them.
    if (whole_groups) {
      auto const shared_ends = rows_of(*con.Query(
        "SELECT count(*) FROM (SELECT stats_max_value AS last, lead(stats_min_value) OVER "
        "(PARTITION BY file_name ORDER BY row_group_id) AS next FROM parquet_metadata([" +
        list + "]) WHERE path_in_schema = 'l_orderkey') WHERE last = next"));
      REQUIRE(shared_ends.at(0).at(0).GetValue<std::int64_t>() > 0);
    }

    // The HAVING of each partial aggregate that the lowering gave one.
    std::vector<std::shared_ptr<const sirius::op::complete_group_having>> stated;
    std::function<void(sirius::op::sirius_physical_operator&)> const collect =
      [&](sirius::op::sirius_physical_operator& node) {
        if (node.type == T::HASH_GROUP_BY) {
          auto const& having =
            node.Cast<sirius::op::sirius_physical_grouped_aggregate>().complete_groups;
          if (having) { stated.push_back(having); }
        }
        for (auto& child : node.children) {
          collect(*child);
        }
      };
    auto const check_dropped = [&](std::size_t partials) {
      if (!whole_groups) {
        CHECK(stated.empty());
        return;
      }
      REQUIRE(stated.size() == partials);
      std::uint64_t seen = 0;
      std::uint64_t kept = 0;
      for (auto const& having : stated) {
        CHECK(having->key == 0);
        seen += having->groups_seen.load();
        kept += having->groups_kept.load();
      }
      CHECK(kept >= expected.size());
      CHECK(kept < seen / 10);
      stated.clear();
    };

    // On one worker: the partial aggregate over every file, hashed to the final aggregate.
    {
      auto const scans  = WorkerSet::create("scan", 1).value();
      auto const finals = WorkerSet::create("final", 1).value();
      std::vector<ScanSplit> splits;
      for (auto const& file : files) {
        splits.push_back(share_of(file, 0, 1));
      }
      auto const states = partial(splits);
      std::vector<stage> stages;
      stages.push_back({Plan::create_instance(
                          scans.at(0), states.exchange_sink(1, Exchange::hash({0}, finals)).value())
                          .value(),
                        0,
                        false});
      stages.push_back(
        {Plan::create_instance(
           finals.at(0),
           merged(PlanNode::exchange_source(1, states.schema(), Exchange::hash({0}, finals), scans)
                    .value())
             .output("result")
             .value())
           .value(),
         0,
         true});
      check_rows(run_stages(stages, 1, {{"scan", {0}}, {"final", {0}}}, query, collect), expected);
      check_dropped(1);
    }

    // On 4 workers, each with a share of every file: hashed on the key to 4 final aggregates
    // that filter and sort, gathered to the root, which sorts again.
    auto const scans  = WorkerSet::create("scan", 4).value();
    auto const finals = WorkerSet::create("final", 4).value();
    auto const root   = WorkerSet::create("root", 1).value();
    std::vector<stage> stages;
    std::optional<Schema> states;
    for (worker_t worker = 0; worker < 4; ++worker) {
      std::vector<ScanSplit> splits;
      for (auto const& file : files) {
        splits.push_back(share_of(file, worker, 4));
      }
      auto const rows = partial(splits);
      states          = rows.schema();
      stages.push_back(
        {Plan::create_instance(scans.at(worker),
                               rows.exchange_sink(1, Exchange::hash({0}, finals)).value())
           .value(),
         worker,
         false});
    }
    std::optional<Schema> sums;
    for (worker_t worker = 0; worker < 4; ++worker) {
      auto const rows =
        merged(PlanNode::exchange_source(1, *states, Exchange::hash({0}, finals), scans).value());
      sums = rows.schema();
      stages.push_back({Plan::create_instance(finals.at(worker),
                                              rows.exchange_sink(2, Exchange::gather(root)).value())
                          .value(),
                        worker,
                        true});
    }
    stages.push_back(
      {Plan::create_instance(root.at(0),
                             PlanNode::exchange_source(2, *sums, Exchange::gather(root), finals)
                               .value()
                               .sort(order)
                               .value()
                               .output("result")
                               .value())
         .value(),
       0,
       true});
    check_rows(run_stages(stages,
                          4,
                          {{"scan", {0, 1, 2, 3}}, {"final", {0, 1, 2, 3}}, {"root", {0}}},
                          query + 1,
                          collect),
               expected);
    check_dropped(4);
  }
}

TEST_CASE(
  "a lowered null-aware left anti join returns DuckDB's NOT IN rows, and none of a NULL key",
  "[plan][tpch_plan]")
{
  using namespace sirius;
  // The first 300 customers that have no order: a third of them. No key of the test's data is
  // NULL, so a CASE makes the key of the first 30 customers a NULL, or the customer of one
  // order.
  Field customer_columns[] = {{"c_custkey", DataType::int64, true},
                              {"c_name", DataType::string, true}};
  Field order_columns[]    = {{"o_custkey", DataType::int64, true},
                              {"o_orderkey", DataType::int64, true}};
  auto const int64 = [](std::int64_t value) { return Expression::literal_int64(value).value(); };
  auto const none  = Expression::literal_null(DataType::int64).value();
  auto const customers = [&](std::vector<ScanSplit> splits, bool null_keys) {
    auto const scan =
      PlanNode::scan_parquet_splits("customer", splits, Schema::create(customer_columns).value())
        .value();
    auto const rows =
      scan.filter(scan.column(0).value().compare(Comparison::less_equal, int64(300)).value())
        .value();
    auto const key        = rows.column(0).value();
    NamedExpression row[] = {
      {"c_custkey",
       null_keys ? key.compare(Comparison::less_equal, int64(30)).value().case_(none, key).value()
                 : key},
      {"c_name", rows.column(1).value()}};
    return rows.project(row).value();
  };
  enum class build { whole, with_null, empty };
  auto const orders = [&](std::vector<ScanSplit> splits, build kind) {
    auto const scan =
      PlanNode::scan_parquet_splits("orders", splits, Schema::create(order_columns).value())
        .value();
    auto const rows =
      kind == build::empty
        ? scan.filter(scan.column(0).value().compare(Comparison::less, int64(0)).value()).value()
        : scan;
    auto const key        = rows.column(0).value();
    auto const first      = rows.column(1).value().compare(Comparison::equal, int64(1)).value();
    NamedExpression row[] = {
      {"o_custkey", kind == build::with_null ? first.case_(none, key).value() : key}};
    return rows.project(row).value();
  };
  std::size_t key[] = {0};
  SortKey order[]   = {{1}};
  auto const joined = [&](const PlanNode& probe, const PlanNode& build) {
    return probe.hash_join(build, JoinType::null_aware_left_anti, key, key)
      .value()
      .sort(order)
      .value();
  };

  struct rule {
    bool null_probe_keys;
    build kind;
    std::size_t rows;
    std::size_t null_keys;
    std::uint64_t query;
  };
  // No NULL: the customers without an order. A probe key that is NULL: its row is not
  // returned, 10 of them a customer without an order. A build key that is NULL: no row is
  // returned. No build row: every probe row is, also those whose key is NULL.
  for (auto const& [null_probe_keys, kind, count, null_keys, query] :
       {rule{false, build::whole, 100, 0, 162},
        rule{true, build::whole, 90, 0, 164},
        rule{false, build::with_null, 0, 0, 166},
        rule{true, build::empty, 300, 30, 168}}) {
    INFO("NULL probe keys " << null_probe_keys << ", build " << static_cast<int>(kind));
    auto con            = cpu_connection();
    auto const expected = rows_of(*con.Query(
      std::string("SELECT k, c_name FROM (SELECT ") +
      (null_probe_keys ? "CASE WHEN c_custkey <= 30 THEN NULL ELSE c_custkey END" : "c_custkey") +
      " AS k, c_name FROM read_parquet('" + tpch().customer() +
      "') WHERE c_custkey <= 300) WHERE k NOT IN (SELECT " +
      (kind == build::with_null ? "CASE WHEN o_orderkey = 1 THEN NULL ELSE o_custkey END"
                                : "o_custkey") +
      " FROM read_parquet('" + tpch().orders() + "')" +
      (kind == build::empty ? " WHERE o_custkey < 0" : "") + ") ORDER BY c_name"));
    REQUIRE(expected.size() == count);
    REQUIRE(static_cast<std::size_t>(std::count_if(
              expected.begin(), expected.end(), [](auto const& row) { return row[0].IsNull(); })) ==
            null_keys);

    // On one worker, whose join builds from a scan.
    auto const one = WorkerSet::create("all", 1).value();
    std::vector<stage> single;
    single.push_back(
      {Plan::create_instance(one.at(0),
                             joined(customers({share_of(tpch().customer(), 0, 1)}, null_probe_keys),
                                    orders({share_of(tpch().orders(), 0, 1)}, kind))
                               .output("result")
                               .value())
         .value(),
       0,
       false});
    check_rows(run_stages(single, 1, {}, query), expected);

    // On 4 workers, as a broadcast join: 4 scans of orders, each broadcast to 4 joins that each
    // scan customer and sort, gathered to the root, which sorts again. Each join has every
    // build row, so each knows of the one NULL key.
    auto const order_scans = WorkerSet::create("orders", 4).value();
    auto const joins       = WorkerSet::create("join", 4).value();
    auto const root        = WorkerSet::create("root", 1).value();
    std::vector<stage> stages;
    std::optional<Schema> built;
    for (worker_t worker = 0; worker < 4; ++worker) {
      auto const rows = orders({share_of(tpch().orders(), worker, 4)}, kind);
      built           = rows.schema();
      stages.push_back(
        {Plan::create_instance(order_scans.at(worker),
                               rows.exchange_sink(1, Exchange::broadcast(joins)).value())
           .value(),
         worker,
         false});
    }
    std::optional<Schema> sorted;
    for (worker_t worker = 0; worker < 4; ++worker) {
      auto const rows = joined(
        customers({share_of(tpch().customer(), worker, 4)}, null_probe_keys),
        PlanNode::exchange_source(1, *built, Exchange::broadcast(joins), order_scans).value());
      sorted = rows.schema();
      stages.push_back({Plan::create_instance(joins.at(worker),
                                              rows.exchange_sink(2, Exchange::gather(root)).value())
                          .value(),
                        worker,
                        true});
    }
    auto const result = PlanNode::exchange_source(2, *sorted, Exchange::gather(root), joins)
                          .value()
                          .sort(order)
                          .value();
    stages.push_back(
      {Plan::create_instance(root.at(0), result.output("result").value()).value(), 0, true});
    check_rows(
      run_stages(
        stages, 4, {{"orders", {0, 1, 2, 3}}, {"join", {0, 1, 2, 3}}, {"root", {0}}}, query + 1),
      expected);
  }
}

TEST_CASE("a lowered nested-loop join whose build input is one row returns DuckDB's rows",
          "[plan][tpch_plan]")
{
  using namespace sirius;
  // The customers whose balance is above a part of the sum of all balances: each customer is
  // paired with the one row of the sum, an aggregate without keys, and the join's condition is
  // a filter over the pairs.
  Field columns[] = {{"c_custkey", DataType::int64, true}, {"c_acctbal", DataType::float64, true}};
  Field balance[] = {{"c_acctbal", DataType::float64, true}};
  auto const customers = [&](std::vector<ScanSplit> splits) {
    return PlanNode::scan_parquet_splits("customer", splits, Schema::create(columns).value())
      .value();
  };
  Measure sum[]         = {{AggregateFunction::sum, 0, "total"}};
  auto const total_from = [&](std::vector<ScanSplit> splits, AggregatePhase phase) {
    return PlanNode::scan_parquet_splits("customer", splits, Schema::create(balance).value())
      .value()
      .aggregate(phase, {}, sum)
      .value();
  };
  SortKey order[]  = {{0}};
  auto const above = [&](const PlanNode& probe, const PlanNode& total) {
    auto const pairs = probe.nested_loop_join(total).value();
    auto const least =
      pairs.column(2).value().mul(Expression::literal_float64(0.000145).value()).value();
    auto const kept =
      pairs.filter(pairs.column(1).value().compare(Comparison::greater, least).value()).value();
    NamedExpression row[] = {{"c_custkey", kept.column(0).value()},
                             {"c_acctbal", kept.column(1).value()}};
    return kept.project(row).value().sort(order).value();
  };
  auto con            = cpu_connection();
  auto const expected = rows_of(
    *con.Query("SELECT c_custkey, c_acctbal FROM read_parquet('" + tpch().customer() +
               "') WHERE c_acctbal > (SELECT sum(c_acctbal) * 0.000145 FROM read_parquet('" +
               tpch().customer() + "')) ORDER BY c_custkey"));
  REQUIRE(expected.size() == 358);

  // On one worker, whose join builds from the sum of a scan of its own.
  auto const one = WorkerSet::create("all", 1).value();
  std::vector<stage> single;
  single.push_back({Plan::create_instance(
                      one.at(0),
                      above(customers({share_of(tpch().customer(), 0, 1)}),
                            total_from({share_of(tpch().customer(), 0, 1)}, AggregatePhase::single))
                        .output("result")
                        .value())
                      .value(),
                    0,
                    false});
  check_rows(run_stages(single, 1, {}, 112), expected);

  // On 4 workers, as the frontend brings the one row of query 11 to its join: 4 scans with a
  // partial sum, gathered to one worker's final sum, which it broadcasts to 4 joins that each
  // scan customer and sort, gathered to the root, which sorts again.
  auto const scans  = WorkerSet::create("scan", 4).value();
  auto const merger = WorkerSet::create("sum", 1).value();
  auto const joins  = WorkerSet::create("join", 4).value();
  auto const root   = WorkerSet::create("root", 1).value();
  std::vector<stage> stages;
  std::optional<Schema> states;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const partial =
      total_from({share_of(tpch().customer(), worker, 4)}, AggregatePhase::partial);
    states = partial.schema();
    stages.push_back(
      {Plan::create_instance(scans.at(worker),
                             partial.exchange_sink(1, Exchange::gather(merger)).value())
         .value(),
       worker,
       false});
  }
  auto const total = PlanNode::exchange_source(1, *states, Exchange::gather(merger), scans)
                       .value()
                       .aggregate(AggregatePhase::final, {}, sum)
                       .value();
  stages.push_back(
    {Plan::create_instance(merger.at(0), total.exchange_sink(2, Exchange::broadcast(joins)).value())
       .value(),
     1,
     true});
  std::optional<Schema> sorted;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = above(
      customers({share_of(tpch().customer(), worker, 4)}),
      PlanNode::exchange_source(2, total.schema(), Exchange::broadcast(joins), merger).value());
    sorted = rows.schema();
    stages.push_back({Plan::create_instance(joins.at(worker),
                                            rows.exchange_sink(3, Exchange::gather(root)).value())
                        .value(),
                      worker,
                      true});
  }
  auto const result = PlanNode::exchange_source(3, *sorted, Exchange::gather(root), joins)
                        .value()
                        .sort(order)
                        .value();
  stages.push_back(
    {Plan::create_instance(root.at(0), result.output("result").value()).value(), 0, true});
  check_rows(
    run_stages(stages,
               4,
               {{"scan", {0, 1, 2, 3}}, {"sum", {1}}, {"join", {0, 1, 2, 3}}, {"root", {0}}},
               113),
    expected);
}

TEST_CASE("a lowered nested-loop join without a condition returns every pair", "[plan][tpch_plan]")
{
  using namespace sirius;
  // The first 100 customers, each with each of the 5 regions.
  Field customer_columns[] = {{"c_custkey", DataType::int64, true}};
  Field region_columns[]   = {{"r_name", DataType::string, true}};
  auto const customers     = [&](std::vector<ScanSplit> splits) {
    auto const scan =
      PlanNode::scan_parquet_splits("customer", splits, Schema::create(customer_columns).value())
        .value();
    return scan
      .filter(scan.column(0)
                .value()
                .compare(Comparison::less_equal, Expression::literal_int64(100).value())
                .value())
      .value();
  };
  auto const regions =
    PlanNode::scan_parquet_splits(
      "region", {{share_of(tpch().region(), 0, 1)}}, Schema::create(region_columns).value())
      .value();
  SortKey order[]     = {{0}, {1}};
  auto con            = cpu_connection();
  auto const expected = rows_of(*con.Query(
    "SELECT c_custkey, r_name FROM read_parquet('" + tpch().customer() + "'), read_parquet('" +
    tpch().region() + "') WHERE c_custkey <= 100 ORDER BY c_custkey, r_name"));
  REQUIRE(expected.size() == 500);

  // On one worker, whose join builds from a scan.
  auto const one = WorkerSet::create("all", 1).value();
  std::vector<stage> single;
  single.push_back({Plan::create_instance(one.at(0),
                                          customers({share_of(tpch().customer(), 0, 1)})
                                            .nested_loop_join(regions)
                                            .value()
                                            .sort(order)
                                            .value()
                                            .output("result")
                                            .value())
                      .value(),
                    0,
                    false});
  check_rows(run_stages(single, 1, {}, 114), expected);

  // On 4 workers: one worker scans region, broadcast to 4 joins that each scan a share of
  // customer and sort, gathered to the root, which sorts again. The first 100 customers are in
  // one share, so three of the joins have build rows and no probe row.
  auto const region_scan = WorkerSet::create("region", 1).value();
  auto const joins       = WorkerSet::create("join", 4).value();
  auto const root        = WorkerSet::create("root", 1).value();
  std::vector<stage> stages;
  stages.push_back(
    {Plan::create_instance(region_scan.at(0),
                           regions.exchange_sink(1, Exchange::broadcast(joins)).value())
       .value(),
     2,
     false});
  std::optional<Schema> sorted;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows =
      customers({share_of(tpch().customer(), worker, 4)})
        .nested_loop_join(
          PlanNode::exchange_source(1, regions.schema(), Exchange::broadcast(joins), region_scan)
            .value())
        .value()
        .sort(order)
        .value();
    sorted = rows.schema();
    stages.push_back({Plan::create_instance(joins.at(worker),
                                            rows.exchange_sink(2, Exchange::gather(root)).value())
                        .value(),
                      worker,
                      true});
  }
  auto const result = PlanNode::exchange_source(2, *sorted, Exchange::gather(root), joins)
                        .value()
                        .sort(order)
                        .value();
  stages.push_back(
    {Plan::create_instance(root.at(0), result.output("result").value()).value(), 0, true});
  check_rows(run_stages(stages, 4, {{"region", {2}}, {"join", {0, 1, 2, 3}}, {"root", {0}}}, 115),
             expected);
}

TEST_CASE("a lowered Int32 column is compared with a literal, grouped by and sorted by",
          "[plan][tpch_plan]")
{
  using namespace sirius;
  Field columns[] = {{"c_nationkey", DataType::int32, true}};
  auto const scan =
    PlanNode::scan_parquet_splits(
      "customer", {{share_of(tpch().customer(), 0, 1)}}, Schema::create(columns).value())
      .value();
  auto const rows = scan
                      .filter(scan.column(0)
                                .value()
                                .compare(Comparison::less, Expression::literal_int32(5).value())
                                .value())
                      .value();
  std::size_t keys[] = {0};
  Measure count[]    = {{AggregateFunction::count_star, 0, "customers"}};
  SortKey order[]    = {{0, true}};
  auto const sorted =
    rows.aggregate(AggregatePhase::single, keys, count).value().sort(order).value();
  std::vector<stage> stages;
  stages.push_back({Plan::create_instance(WorkerSet::create("all", 1).value().at(0),
                                          sorted.output("result").value())
                      .value(),
                    0,
                    false});

  auto con = cpu_connection();
  auto const expected =
    rows_of(*con.Query("SELECT c_nationkey, count(*) FROM read_parquet('" + tpch().customer() +
                       "') WHERE c_nationkey < 5 GROUP BY c_nationkey ORDER BY c_nationkey DESC"));
  REQUIRE(expected.size() == 5);
  check_rows(run_stages(stages, 1, {}, 33), expected);
}

TEST_CASE("a lowered top-N keeps the first rows of each batch, then of them all",
          "[plan][tpch_plan]")
{
  using namespace sirius;
  auto const one        = WorkerSet::create("all", 1).value();
  SortKey by_quantity[] = {{1, true}};
  auto const first =
    q18_partial_quantity({share_of(tpch().lineitem(), 0, 1)}).top_n(10, by_quantity).value();
  auto const plan = Plan::create_instance(one.at(0), first.output("result").value()).value();

  auto con = engine_connection();
  con.BeginTransaction();
  {
    auto const body =
      lower_instance_plan(*plan.c_plan(), instance_bindings{}).spec.operators(*con.context);
    CHECK(operator_types(*body) ==
          std::vector{T::MERGE_TOP_N, T::TOP_N, T::HASH_GROUP_BY, T::FILTER, T::GPU_SCAN});
  }
  con.Rollback();
}

TEST_CASE("the stages of one worker run as one fragment that ends the query", "[plan][tpch_plan]")
{
  using namespace sirius;
  // Query 1 as three stages, all on the one worker of a world of one: the partial aggregates,
  // hashed to the final aggregates, gathered to the sort.
  auto const scans   = WorkerSet::create("scan", 1).value();
  auto const finals  = WorkerSet::create("final", 1).value();
  auto const root    = WorkerSet::create("root", 1).value();
  auto const partial = q1_partial({share_of(tpch().lineitem(), 0, 1)});
  auto const s1      = Plan::create_instance(
                    scans.at(0), partial.exchange_sink(1, Exchange::hash({0, 1}, finals)).value())
                    .value();
  auto const final_rows = q1_final(
    PlanNode::exchange_source(1, partial.schema(), Exchange::hash({0, 1}, finals), scans).value());
  auto const s2 =
    Plan::create_instance(finals.at(0), final_rows.exchange_sink(2, Exchange::gather(root)).value())
      .value();
  auto const s3 =
    Plan::create_instance(
      root.at(0),
      q1_sorted(
        PlanNode::exchange_source(2, final_rows.schema(), Exchange::gather(root), finals).value())
        .output("result")
        .value())
      .value();

  auto con        = engine_connection();
  auto sirius_ctx = con.context->registered_state->Get<duckdb::SiriusContext>("sirius_state");
  loopback_workers ranks(
    1, *sirius_ctx->get_memory_manager().get_memory_space(cucascade::memory::Tier::GPU, 0));
  instance_bindings bindings;
  bindings.worker_ranks = {{"scan", {0}}, {"final", {0}}, {"root", {0}}};
  bindings.service      = ranks.all[0].service;
  bindings.query        = 13;
  bindings.group        = sirius::exec::group_membership{next_group_id(), {}};

  // In any order: the stage no other reads is the root.
  const sirius_plan* stages[] = {s2.c_plan(), s3.c_plan(), s1.c_plan()};
  auto lowered                = sirius::plan::lower_worker_plans(stages, bindings);
  REQUIRE(lowered.spec.edges.has_value());
  CHECK_FALSE(lowered.spec.exchange_output.has_value());
  CHECK(lowered.spec.inputs.size() == 2);

  std::vector<std::vector<duckdb::Value>> rows;
  con.BeginTransaction();
  {
    // One fragment, so one execution window. Its rows can only be right if the sinks of S1 and
    // S2 ran under the sources that read them.
    streaming_fragment fragment(*con.context, std::move(lowered.spec));
    fragment.build();
    run_receiver(fragment, *ranks.all[0].service, bindings.query);
    rows = rows_of(*fragment.take_result());
    // The fragment's group ended the query on this rank.
    CHECK(ranks.all[0].service->has_retired(bindings.query));
  }
  con.Rollback();
  check_rows(rows, q1_expected());

  // Two stages that do not feed each other need an exchange source for the first to go under.
  // These two have none.
  auto const other = Plan::create_instance(scans.at(0),
                                           q6_partial({share_of(tpch().lineitem(), 0, 1)})
                                             .exchange_sink(7, Exchange::gather(root))
                                             .value())
                       .value();
  const sirius_plan* apart[] = {s1.c_plan(), other.c_plan()};
  auto unrooted              = sirius::plan::lower_worker_plans(apart, bindings);
  con.BeginTransaction();
  CHECK_THROWS_AS(unrooted.spec.operators(*con.context), sirius::not_implemented_exception);
  con.Rollback();
}

TEST_CASE("a worker's stages that are two chains run as one fragment", "[plan][tpch_plan]")
{
  using namespace sirius;
  // Query 6 two times over two workers. Worker 0 has two stages that do not feed each other:
  // A, a partial sum that it gathers to worker 1, and B, the final sum of what worker 1 sends
  // it. Worker 1 has the mirror of them, C and D.
  auto const left  = WorkerSet::create("left", 1).value();
  auto const right = WorkerSet::create("right", 1).value();
  auto const sums  = q6_partial({share_of(tpch().lineitem(), 0, 1)});
  auto const a =
    Plan::create_instance(left.at(0), sums.exchange_sink(1, Exchange::gather(right)).value())
      .value();
  auto const b =
    Plan::create_instance(
      left.at(0),
      q6_final(PlanNode::exchange_source(2, sums.schema(), Exchange::gather(left), right).value())
        .output("result")
        .value())
      .value();
  auto const c = Plan::create_instance(right.at(0),
                                       q6_partial({share_of(tpch().lineitem(), 0, 1)})
                                         .exchange_sink(2, Exchange::gather(left))
                                         .value())
                   .value();
  auto const d =
    Plan::create_instance(
      right.at(0),
      q6_final(PlanNode::exchange_source(1, sums.schema(), Exchange::gather(right), left).value())
        .output("result")
        .value())
      .value();

  auto con        = engine_connection();
  auto sirius_ctx = con.context->registered_state->Get<duckdb::SiriusContext>("sirius_state");
  loopback_workers ranks(
    2, *sirius_ctx->get_memory_manager().get_memory_space(cucascade::memory::Tier::GPU, 0));
  auto const on = [&](worker_t rank) {
    instance_bindings bindings;
    bindings.worker_ranks = {{"left", {0}}, {"right", {1}}};
    bindings.service      = ranks.all[rank].service;
    bindings.query        = 14;
    return bindings;
  };

  std::vector<std::vector<duckdb::Value>> on_left;
  std::vector<std::vector<duckdb::Value>> on_right;
  con.BeginTransaction();
  {
    // Worker 1 runs C and D as a fragment each, C before worker 0 and D after it.
    streaming_fragment sender(*con.context,
                              sirius::plan::lower_instance_plan(*c.c_plan(), on(1)).spec);
    streaming_fragment receiver(*con.context,
                                sirius::plan::lower_instance_plan(*d.c_plan(), on(1)).spec);
    // Worker 0 runs A and B as one fragment: A's sink goes under B's source, which only worker 1
    // sends to.
    const sirius_plan* both[] = {a.c_plan(), b.c_plan()};
    auto fused                = on(0);
    fused.group               = sirius::exec::group_membership{next_group_id(), {}};
    auto lowered              = sirius::plan::lower_worker_plans(both, fused);
    CHECK_FALSE(lowered.spec.exchange_output.has_value());
    streaming_fragment one(*con.context, std::move(lowered.spec));
    sender.build();
    receiver.build();
    one.build();
    sender.run();
    run_receiver(one, *ranks.all[0].service, 14);
    on_left = rows_of(*one.take_result());
    // The fragment's group ended the query on worker 0. Worker 1's fragments have none.
    CHECK(ranks.all[0].service->has_retired(14));
    CHECK_FALSE(ranks.all[1].service->has_retired(14));
    run_receiver(receiver, *ranks.all[1].service, 14);
    on_right = rows_of(*receiver.take_result());
  }
  con.Rollback();
  // B's sum shows that the fragment read what C sent. D's shows that A's sink ran in it.
  REQUIRE(on_left.size() == 1);
  CHECK(on_left[0][0].GetValue<double>() == Catch::Approx(q6_expected()).epsilon(1e-9));
  REQUIRE(on_right.size() == 1);
  CHECK(on_right[0][0].GetValue<double>() == Catch::Approx(q6_expected()).epsilon(1e-9));
}

TEST_CASE("a scan applies the runtime filter that the join above it builds", "[plan][tpch_plan]")
{
  using namespace sirius;
  auto const one = WorkerSet::create("all", 1).value();
  auto const whole =
    filtered_final(filtered_partial(filtered_lineitem({share_of(tpch().lineitem(), 0, 1)}),
                                    small_parts({share_of(tpch().part(), 0, 1)})));
  std::vector<stage> stages;
  stages.push_back(
    {Plan::create_instance(one.at(0), whole.output("result").value()).value(), 0, false});

  auto const text = stages[0].plan.describe().value();
  INFO(text);
  CHECK(
    text.contains("      └─ HashJoin inner [l_partkey] = build [p_partkey] builds=[rf1:p_partkey]\n"
                  "         ├─ Scan lineitem [l_partkey, l_extendedprice]  shards=explicit_splits "
                  "filters=[rf1:l_partkey]\n"));

  auto con        = engine_connection();
  auto sirius_ctx = con.context->registered_state->Get<duckdb::SiriusContext>("sirius_state");
  con.BeginTransaction();
  {
    // The scan is under the endpoint that applies the filter, and the join publishes it.
    auto const body = lower_instance_plan(*stages[0].plan.c_plan(), instance_bindings{})
                        .spec.operators(*con.context);
    CHECK(operator_types(*body) == std::vector{T::MERGE_AGGREGATE,
                                               T::UNGROUPED_AGGREGATE,
                                               T::HASH_JOIN,
                                               T::CONCAT,
                                               T::PARTITION,
                                               T::DYNAMIC_FILTER,
                                               T::GPU_SCAN});
    CHECK(body->children[0]
            ->children[0]
            ->Cast<sirius::op::sirius_physical_hash_join>()
            .publishes_dynamic_filters());
  }
  con.Rollback();

  // While the stage ran, the join published a filter of its build keys to the scan's channel.
  auto const before = sirius_ctx->get_dynamic_filter_stats_snapshot();
  check_rows(run_stages(stages, 1, {}, 231), filtered_expected());
  auto const after = sirius_ctx->get_dynamic_filter_stats_snapshot();
  CHECK(after.publications_finished - before.publications_finished == 1);
  CHECK(after.filters_pushed - before.filters_pushed >= 1);
}

TEST_CASE("a join whose build side is a broadcast builds a runtime filter on 4 workers",
          "[plan][tpch_plan]")
{
  using namespace sirius;
  // The shape of the lineitem stage a StarRocks frontend plans for queries 5 and 17: 4 scans of
  // part, each broadcast to 4 joins; each join probes with its own scan of lineitem, which
  // applies the filter the join builds from the parts it received.
  auto const part_scans = WorkerSet::create("part", 4).value();
  auto const joins      = WorkerSet::create("join", 4).value();
  auto const root       = WorkerSet::create("root", 1).value();
  std::vector<stage> stages;
  std::optional<Schema> parts;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = small_parts({share_of(tpch().part(), worker, 4)});
    parts           = rows.schema();
    stages.push_back(
      {Plan::create_instance(part_scans.at(worker),
                             rows.exchange_sink(1, Exchange::broadcast(joins)).value())
         .value(),
       worker,
       false});
  }
  std::optional<Schema> states;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const partial = filtered_partial(
      filtered_lineitem({share_of(tpch().lineitem(), worker, 4)}),
      PlanNode::exchange_source(1, *parts, Exchange::broadcast(joins), part_scans).value());
    states = partial.schema();
    stages.push_back({Plan::create_instance(
                        joins.at(worker), partial.exchange_sink(2, Exchange::gather(root)).value())
                        .value(),
                      worker,
                      true});
  }
  auto const totals =
    filtered_final(PlanNode::exchange_source(2, *states, Exchange::gather(root), joins).value());
  stages.push_back(
    {Plan::create_instance(root.at(0), totals.output("result").value()).value(), 3, true});

  auto const text = stages[4].plan.describe().value();
  INFO(text);
  CHECK(
    text.contains("   └─ HashJoin inner [l_partkey] = build [p_partkey] builds=[rf1:p_partkey]\n"
                  "      ├─ Scan lineitem [l_partkey, l_extendedprice]  shards=explicit_splits "
                  "filters=[rf1:l_partkey]\n"
                  "      └─ ExchangeSource x1 broadcast <- S1 senders=part[4]\n"));

  // Each of the 4 joins published the filter it built from what the exchange brought it.
  auto con          = engine_connection();
  auto sirius_ctx   = con.context->registered_state->Get<duckdb::SiriusContext>("sirius_state");
  auto const before = sirius_ctx->get_dynamic_filter_stats_snapshot();
  check_rows(
    run_stages(stages, 4, {{"part", {0, 1, 2, 3}}, {"join", {0, 1, 2, 3}}, {"root", {3}}}, 232),
    filtered_expected());
  auto const after = sirius_ctx->get_dynamic_filter_stats_snapshot();
  CHECK(after.publications_finished - before.publications_finished == 4);
}

TEST_CASE("a scan that never waits for its runtime filter returns DuckDB's rows on 4 workers",
          "[plan][tpch_plan]")
{
  using namespace sirius;
  // The stages of the test above, with scans of lineitem that state FilterWait::never: each
  // starts at once and applies the filter to what it reads after the filter arrives. The filter
  // drops no row that the join matches, so the rows are the same however early the scan reads.
  auto const part_scans = WorkerSet::create("part", 4).value();
  auto const joins      = WorkerSet::create("join", 4).value();
  auto const root       = WorkerSet::create("root", 1).value();
  std::vector<stage> stages;
  std::optional<Schema> parts;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const rows = small_parts({share_of(tpch().part(), worker, 4)});
    parts           = rows.schema();
    stages.push_back(
      {Plan::create_instance(part_scans.at(worker),
                             rows.exchange_sink(1, Exchange::broadcast(joins)).value())
         .value(),
       worker,
       false});
  }
  std::optional<Schema> states;
  for (worker_t worker = 0; worker < 4; ++worker) {
    auto const partial = filtered_partial(
      filtered_lineitem(
        {share_of(tpch().lineitem(), worker, 4)}, FilterScope::stage, FilterWait::never),
      PlanNode::exchange_source(1, *parts, Exchange::broadcast(joins), part_scans).value());
    states = partial.schema();
    stages.push_back({Plan::create_instance(
                        joins.at(worker), partial.exchange_sink(2, Exchange::gather(root)).value())
                        .value(),
                      worker,
                      true});
  }
  auto const totals =
    filtered_final(PlanNode::exchange_source(2, *states, Exchange::gather(root), joins).value());
  stages.push_back(
    {Plan::create_instance(root.at(0), totals.output("result").value()).value(), 3, true});

  // The scan is the engine's own under the filter's endpoint: it asks for no build input.
  std::size_t scans = 0;
  auto const rows =
    run_stages(stages,
               4,
               {{"part", {0, 1, 2, 3}}, {"join", {0, 1, 2, 3}}, {"root", {3}}},
               236,
               [&](sirius::op::sirius_physical_operator& body) {
                 auto types = operator_types(body);
                 if (types.empty() || types.back() != T::GPU_SCAN || types.size() < 2 ||
                     types[types.size() - 2] != T::DYNAMIC_FILTER) {
                   return;
                 }
                 auto* scan = &body;
                 while (!scan->children.empty()) {
                   scan = scan->children[0].get();
                 }
                 auto const hint = scan->get_next_task_hint();
                 REQUIRE(hint.has_value());
                 CHECK(hint->hint != sirius::op::TaskCreationHint::WAITING_FOR_INPUT_DATA);
                 ++scans;
               });
  CHECK(scans == 4);
  check_rows(rows, filtered_expected());
}

TEST_CASE("two stages of one worker each build a runtime filter of the same id",
          "[plan][tpch_plan]")
{
  using namespace sirius;
  // S1 is the join of the test above, which sends the lines of the small parts. S2 scans part
  // again and keeps the parts that have such a line: its left semi join builds a filter, of the
  // same id, from what S1 sends.
  auto const lines        = WorkerSet::create("lines", 1).value();
  auto const root         = WorkerSet::create("root", 1).value();
  std::size_t key[]       = {0};
  RuntimeFilter on_key[]  = {{kPartFilter, 0}};
  RuntimeFilter applied[] = {{kPartFilter, 0, FilterWait::build}};
  auto const joined       = filtered_lineitem({share_of(tpch().lineitem(), 0, 1)})
                        .hash_join(small_parts({share_of(tpch().part(), 0, 1)}),
                                   JoinType::inner,
                                   key,
                                   key,
                                   {.filters = on_key})
                        .value();
  auto const s1 =
    Plan::create_instance(lines.at(0), joined.exchange_sink(1, Exchange::gather(root)).value())
      .value();
  Field part_key[] = {{"p_partkey", DataType::int64, true}};
  ScanSplit all[]  = {share_of(tpch().part(), 0, 1)};
  Measure count[]  = {{AggregateFunction::count_star, 0, "parts"}};
  auto const s2 =
    Plan::create_instance(
      root.at(0),
      PlanNode::scan_parquet_splits("part", all, Schema::create(part_key).value(), applied)
        .value()
        .hash_join(
          PlanNode::exchange_source(1, joined.schema(), Exchange::gather(root), lines).value(),
          JoinType::left_semi,
          key,
          key,
          {.filters = on_key})
        .value()
        .aggregate(AggregatePhase::single, {}, count)
        .value()
        .output("result")
        .value())
      .value();

  auto con        = engine_connection();
  auto sirius_ctx = con.context->registered_state->Get<duckdb::SiriusContext>("sirius_state");
  loopback_workers ranks(
    1, *sirius_ctx->get_memory_manager().get_memory_space(cucascade::memory::Tier::GPU, 0));
  instance_bindings bindings;
  bindings.worker_ranks = {{"lines", {0}}, {"root", {0}}};
  bindings.service      = ranks.all[0].service;
  bindings.query        = 233;
  bindings.group        = sirius::exec::group_membership{next_group_id(), {}};

  const sirius_plan* stages[] = {s1.c_plan(), s2.c_plan()};
  auto const before           = sirius_ctx->get_dynamic_filter_stats_snapshot();
  std::vector<std::vector<duckdb::Value>> rows;
  con.BeginTransaction();
  {
    streaming_fragment fragment(*con.context,
                                sirius::plan::lower_worker_plans(stages, bindings).spec);
    fragment.build();
    run_receiver(fragment, *ranks.all[0].service, bindings.query);
    rows = rows_of(*fragment.take_result());
    // The fragment's group ended the query on this rank.
    CHECK(ranks.all[0].service->has_retired(bindings.query));
  }
  con.Rollback();
  // Each join published its own filter: the build side of S2's is the exchange source that
  // S1's sink is under.
  auto const after = sirius_ctx->get_dynamic_filter_stats_snapshot();
  CHECK(after.publications_finished - before.publications_finished == 2);
  auto cpu      = cpu_connection();
  auto expected = cpu.Query("SELECT count(*) FROM read_parquet('" + tpch().part() +
                            "') WHERE p_partkey IN (SELECT l_partkey FROM read_parquet('" +
                            tpch().lineitem() + "'), read_parquet('" + tpch().part() +
                            "') WHERE l_partkey = p_partkey AND p_size = 1)");
  check_rows(rows, rows_of(*expected));
}

TEST_CASE("a scan applies the runtime filter that a join of the stage it sends to builds",
          "[plan][tpch_plan]")
{
  using namespace sirius;
  // S1 scans lineitem under a filter of the query and sends the rows. They probe the join of
  // S2, which builds the filter from the small parts it scans itself.
  auto const lines         = WorkerSet::create("lines", 1).value();
  auto const root          = WorkerSet::create("root", 1).value();
  std::size_t key[]        = {0};
  RuntimeFilter of_query[] = {{kPartFilter, 0, FilterWait::never, FilterScope::query}};
  Measure measures[]       = {{AggregateFunction::count_star, 0, "lines"},
                              {AggregateFunction::sum, 1, "price"}};
  auto const scan = filtered_lineitem({share_of(tpch().lineitem(), 0, 1)}, FilterScope::query);
  auto const s1 =
    Plan::create_instance(lines.at(0), scan.exchange_sink(1, Exchange::gather(root)).value())
      .value();
  auto const s2 =
    Plan::create_instance(root.at(0),
                          PlanNode::exchange_source(1, scan.schema(), Exchange::gather(root), lines)
                            .value()
                            .hash_join(small_parts({share_of(tpch().part(), 0, 1)}),
                                       JoinType::inner,
                                       key,
                                       key,
                                       {.filters = of_query})
                            .value()
                            .aggregate(AggregatePhase::single, {}, measures)
                            .value()
                            .output("result")
                            .value())
      .value();
  auto const text = s2.describe().value();
  INFO(text);
  CHECK(
    text.contains("HashJoin inner [l_partkey] = build [p_partkey] builds=[rf1@query:p_partkey]"));

  auto con        = engine_connection();
  auto sirius_ctx = con.context->registered_state->Get<duckdb::SiriusContext>("sirius_state");
  loopback_workers ranks(
    1, *sirius_ctx->get_memory_manager().get_memory_space(cucascade::memory::Tier::GPU, 0));
  instance_bindings bindings;
  bindings.worker_ranks = {{"lines", {0}}, {"root", {0}}};
  bindings.service      = ranks.all[0].service;
  bindings.query        = 234;
  bindings.group        = sirius::exec::group_membership{next_group_id(), {}};

  const sirius_plan* stages[] = {s1.c_plan(), s2.c_plan()};
  auto const before           = sirius_ctx->get_dynamic_filter_stats_snapshot();
  std::vector<std::vector<duckdb::Value>> rows;
  con.BeginTransaction();
  {
    streaming_fragment fragment(*con.context,
                                sirius::plan::lower_worker_plans(stages, bindings).spec);
    fragment.build();
    run_receiver(fragment, *ranks.all[0].service, bindings.query);
    rows = rows_of(*fragment.take_result());
    // The fragment's group ended the query on this rank.
    CHECK(ranks.all[0].service->has_retired(bindings.query));
  }
  con.Rollback();
  auto const after = sirius_ctx->get_dynamic_filter_stats_snapshot();
  CHECK(after.publications_finished - before.publications_finished == 1);
  CHECK(after.filters_pushed - before.filters_pushed >= 1);
  check_rows(rows, filtered_expected());
}

TEST_CASE("a join merges the runtime filter it builds from a hashed build input",
          "[plan][tpch_plan]")
{
  using namespace sirius;
  // S1 scans lineitem under a filter of the query and S2 the small parts, each hashed on the
  // part key to S3. Its join builds the filter from what the exchange brings and merges it
  // across the workers of its stage, which here is the one.
  auto const scans         = WorkerSet::create("scans", 1).value();
  auto const joins         = WorkerSet::create("joins", 1).value();
  std::size_t key[]        = {0};
  RuntimeFilter of_query[] = {{kPartFilter, 0, FilterWait::never, FilterScope::query}};
  Measure measures[]       = {{AggregateFunction::count_star, 0, "lines"},
                              {AggregateFunction::sum, 1, "price"}};
  auto const lines = filtered_lineitem({share_of(tpch().lineitem(), 0, 1)}, FilterScope::query);
  auto const parts = small_parts({share_of(tpch().part(), 0, 1)});
  auto const s1 =
    Plan::create_instance(scans.at(0), lines.exchange_sink(1, Exchange::hash({0}, joins)).value())
      .value();
  auto const s2 =
    Plan::create_instance(scans.at(0), parts.exchange_sink(2, Exchange::hash({0}, joins)).value())
      .value();
  auto const s3 =
    Plan::create_instance(
      joins.at(0),
      PlanNode::exchange_source(1, lines.schema(), Exchange::hash({0}, joins), scans)
        .value()
        .hash_join(
          PlanNode::exchange_source(2, parts.schema(), Exchange::hash({0}, joins), scans).value(),
          JoinType::inner,
          key,
          key,
          {.filters = of_query, .merge = FilterMerge{40, 1000}})
        .value()
        .aggregate(AggregatePhase::single, {}, measures)
        .value()
        .output("result")
        .value())
      .value();
  auto const text = s3.describe().value();
  INFO(text);
  CHECK(text.contains("builds=[rf1@query:p_partkey] merge=x40 rows=1000\n"));

  auto con        = engine_connection();
  auto sirius_ctx = con.context->registered_state->Get<duckdb::SiriusContext>("sirius_state");
  loopback_workers ranks(
    1, *sirius_ctx->get_memory_manager().get_memory_space(cucascade::memory::Tier::GPU, 0));
  instance_bindings bindings;
  bindings.worker_ranks = {{"scans", {0}}, {"joins", {0}}};
  bindings.service      = ranks.all[0].service;
  bindings.query        = 235;
  bindings.group        = sirius::exec::group_membership{next_group_id(), {}};

  const sirius_plan* stages[] = {s1.c_plan(), s2.c_plan(), s3.c_plan()};
  auto const before           = sirius_ctx->get_dynamic_filter_stats_snapshot();
  std::vector<std::vector<duckdb::Value>> rows;
  con.BeginTransaction();
  {
    streaming_fragment fragment(*con.context,
                                sirius::plan::lower_worker_plans(stages, bindings).spec);
    fragment.build();
    run_receiver(fragment, *ranks.all[0].service, bindings.query);
    rows = rows_of(*fragment.take_result());
    // The fragment's group ended the query on this rank.
    CHECK(ranks.all[0].service->has_retired(bindings.query));
  }
  con.Rollback();
  auto const after = sirius_ctx->get_dynamic_filter_stats_snapshot();
  CHECK(after.publications_finished - before.publications_finished == 1);
  CHECK(after.filters_pushed - before.filters_pushed >= 1);
  check_rows(rows, filtered_expected());
}

TEST_CASE("two exchange sources that share an exchange each read its rows", "[plan][tpch_plan]")
{
  using namespace sirius;
  // Query 17 on one worker. S1 joins lineitem with the brand's parts and hashes the lines on the
  // part key. S2 reads them for the partial averages by part, and S3 reads them again and joins
  // them with the final averages. The lines are stated one time and shared, or two times.
  auto const scans    = WorkerSet::create("scans", 1).value();
  auto const joins    = WorkerSet::create("joins", 1).value();
  std::size_t key[]   = {0};
  Measure average[]   = {{AggregateFunction::avg, 1, "avg_quantity"}};
  auto const lines    = q17_lineitem({share_of(tpch().lineitem(), 0, 1)},
                                  q17_part({share_of(tpch().part(), 0, 1)}, false));
  auto const line_set = [&](std::uint32_t exchange) {
    return Plan::create_instance(scans.at(0),
                                 lines.exchange_sink(exchange, Exchange::hash({0}, joins)).value())
      .value();
  };
  auto const read = [&](std::uint32_t exchange, bool shared) {
    return PlanNode::exchange_source(
             exchange,
             lines.schema(),
             (shared ? Exchange::hash({0}, joins).shared() : Exchange::hash({0}, joins)),
             scans)
      .value();
  };
  auto const averages = [&](const PlanNode& rows) {
    return Plan::create_instance(joins.at(0),
                                 rows.aggregate(AggregatePhase::partial, key, average)
                                   .value()
                                   .exchange_sink(14, Exchange::hash({0}, joins))
                                   .value())
      .value();
  };
  auto const result = [&](const PlanNode& rows, const Schema& states) {
    return Plan::create_instance(
             joins.at(0),
             q17_final(
               q17_partial(
                 rows,
                 PlanNode::exchange_source(14, states, Exchange::hash({0}, joins), joins).value()))
               .output("result")
               .value())
      .value();
  };
  auto const s1     = line_set(6);
  auto const again  = line_set(7);
  auto const s2     = averages(read(6, true));
  auto const states = s2.root().input().value().schema();
  auto const s3     = result(read(6, true), states);
  auto const text   = s3.describe().value();
  INFO(text);
  CHECK(text.contains("ExchangeSource x6 hash(l_partkey) <- S6 senders=scans[1] shared\n"));
  auto const twice_s2 = averages(read(7, false));
  auto const twice_s3 = result(read(6, false), states);

  auto con        = engine_connection();
  auto sirius_ctx = con.context->registered_state->Get<duckdb::SiriusContext>("sirius_state");
  loopback_workers ranks(
    1, *sirius_ctx->get_memory_manager().get_memory_space(cucascade::memory::Tier::GPU, 0));
  instance_bindings bindings;
  bindings.worker_ranks = {{"scans", {0}}, {"joins", {0}}};
  bindings.service      = ranks.all[0].service;
  bindings.query        = 236;
  /// Runs @p stages as the one fragment of the worker, whose operators have @p scans of
  /// lineitem and of part together.
  auto const run = [&](std::vector<const sirius_plan*> stages, std::size_t scans) {
    ++bindings.query;
    bindings.group = sirius::exec::group_membership{next_group_id(), {}};
    auto spec      = sirius::plan::lower_worker_plans(stages, bindings).spec;
    spec.operators = [operators = std::move(spec.operators),
                      scans](duckdb::ClientContext& context) {
      auto body         = operators(context);
      std::size_t found = 0;
      std::vector<const sirius::op::sirius_physical_operator*> left{body.get()};
      while (!left.empty()) {
        auto const* node = left.back();
        left.pop_back();
        if (node->type == T::GPU_SCAN) { ++found; }
        for (auto const& child : node->children) {
          left.push_back(child.get());
        }
      }
      CHECK(found == scans);
      return body;
    };
    std::vector<std::vector<duckdb::Value>> rows;
    con.BeginTransaction();
    {
      streaming_fragment fragment(*con.context, std::move(spec));
      fragment.build();
      run_receiver(fragment, *ranks.all[0].service, bindings.query);
      rows = rows_of(*fragment.take_result());
      CHECK(ranks.all[0].service->has_retired(bindings.query));
    }
    con.Rollback();
    return rows;
  };
  auto const expected = q17_expected();
  REQUIRE(expected.size() == 1);
  REQUIRE_FALSE(expected[0][0].IsNull());
  check_rows(run({s1.c_plan(), s2.c_plan(), s3.c_plan()}, 2), expected);
  check_rows(run({s1.c_plan(), again.c_plan(), twice_s2.c_plan(), twice_s3.c_plan()}, 4), expected);
}
