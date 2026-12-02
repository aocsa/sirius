// Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0

// An instance plan built with the C++ plan wrapper, lowered to a streaming fragment and run on
// the ranks of one process over the loopback fabric.

#include "exchange/loopback_workers.hpp"
#include "exec/streaming_fragment.hpp"
#include "helper/type_conversions.hpp"
#include "plan/lower_instance_plan.hpp"
#include "planner/substrait_scan_ranges.hpp"
#include "sirius/exception.hpp"
#include "sirius_context.hpp"

#include <catch.hpp>
#include <duckdb.hpp>
#include <duckdb/main/query_result.hpp>
#include <sirius/plan/plan.hpp>
#include <utils/pipeline_conversion_test_utils.hpp>
#include <utils/sirius_test_env.hpp>

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <future>
#include <map>
#include <memory>
#include <string>
#include <vector>

using Catch::Matchers::ContainsSubstring;
using sirius::plan::instance_bindings;
using sirius::plan::lower_instance_plan;
using sirius::test::exchange_utils::loopback_workers;

namespace {

/// The bindings of a plan that runs on no exchange: enough to lower its body.
instance_bindings sql_bindings()
{
  instance_bindings bindings;
  bindings.plan_sql = sirius::test::sql_plan_source;
  return bindings;
}

/// Key to count, as a `(VARCHAR, BIGINT)` result holds them. A key in two rows fails the test.
std::map<std::string, std::int64_t> counts(duckdb::QueryResult& result)
{
  std::map<std::string, std::int64_t> rows;
  for (auto& chunk : result.Collection().Chunks()) {
    for (duckdb::idx_t row = 0; row < chunk.size(); ++row) {
      auto const key = chunk.GetValue(0, row).ToString();
      INFO("key " << key);
      REQUIRE(rows.emplace(key, std::stoll(chunk.GetValue(1, row).ToString())).second);
    }
  }
  return rows;
}

std::int64_t total(const std::map<std::string, std::int64_t>& rows)
{
  std::int64_t sum = 0;
  for (auto const& [key, count] : rows) {
    sum += count;
  }
  return sum;
}

/// S1 of a two-phase count by `l_returnflag` over @p splits of lineitem: worker 0 of `leaves`,
/// hashed through exchange 3 to the one worker of `merges`.
sirius::Plan leaf_stage(std::vector<sirius::ScanSplit> splits)
{
  using namespace sirius;
  Field fields[] = {{"l_returnflag", DataType::string, true}};
  auto scan =
    PlanNode::scan_parquet_splits("lineitem", splits, Schema::create(fields).value()).value();
  std::size_t keys[] = {0};
  Measure count[]    = {{AggregateFunction::count_star, 0, "cnt"}};
  auto partial       = scan.aggregate(AggregatePhase::partial, keys, count).value();
  auto merges        = WorkerSet::create("merges", 1).value();
  auto sink          = partial.exchange_sink(3, Exchange::hash({0}, merges), "S2").value();
  return Plan::create_instance("S1", WorkerSet::create("leaves", 1).value().at(0), sink).value();
}

}  // namespace

TEST_CASE("an instance plan lowers to SQL, exchange edges and byte ranges", "[plan][lower_plan]")
{
  using namespace sirius;
  auto const s1 = leaf_stage(
    {{"/data/a.parquet", 0, 100}, {"/data/b.parquet", 50, 10}, {"/data/a.parquet", 100, 8}});
  auto bindings                   = sql_bindings();
  bindings.worker_ranks["merges"] = {2};
  bindings.query                  = 9;
  auto const leaf                 = lower_instance_plan(*s1.c_plan(), bindings);
  CHECK(leaf.sql ==
        "SELECT \"l_returnflag\", count(*) AS \"cnt\" FROM (SELECT \"l_returnflag\" FROM "
        "read_parquet(['/data/a.parquet', '/data/b.parquet'])) GROUP BY \"l_returnflag\"");
  REQUIRE(leaf.spec.exchange_output.has_value());
  CHECK(leaf.spec.exchange_output->exchange_id == 3);
  CHECK(leaf.spec.exchange_output->routing.routing == op::exchange_spec::mode::hash);
  CHECK(leaf.spec.exchange_output->routing.key_columns == std::vector<int>{0});
  CHECK(leaf.spec.exchange_output->routing.targets == std::vector<exchange::worker_t>{2});
  CHECK(leaf.spec.inputs.empty());
  REQUIRE(leaf.spec.edges.has_value());
  CHECK(leaf.spec.edges->query == 9);

  // S2: the states of 4 leaves, merged, gathered to the root.
  Field state[]      = {{"l_returnflag", DataType::string, true}, {"cnt", DataType::int64, false}};
  auto leaves        = WorkerSet::create("leaves", 4).value();
  auto root          = WorkerSet::create("root", 1).value();
  std::size_t keys[] = {0};
  Measure merged[]   = {{AggregateFunction::count_star, 1, "cnt"}};
  auto final_sink    = PlanNode::exchange_source(3, Schema::create(state).value(), leaves, "S1")
                      .value()
                      .aggregate(AggregatePhase::final, keys, merged)
                      .value()
                      .exchange_sink(5, Exchange::gather(root), "S3")
                      .value();
  auto const s2 =
    Plan::create_instance("S2", WorkerSet::create("merges", 1).value().at(0), final_sink).value();
  bindings.worker_ranks["root"] = {1};
  auto const merge              = lower_instance_plan(*s2.c_plan(), bindings);
  CHECK(merge.sql ==
        "SELECT \"l_returnflag\", CAST(sum(\"cnt\") AS BIGINT) AS \"cnt\" FROM (SELECT "
        "\"l_returnflag\", \"cnt\" FROM sirius_stream_source(3)) GROUP BY \"l_returnflag\"");
  REQUIRE(merge.spec.inputs.contains(3));
  auto const& input = merge.spec.inputs.at(3);
  CHECK(input.names == std::vector<std::string>{"l_returnflag", "cnt"});
  REQUIRE(input.exchange.has_value());
  CHECK(input.exchange->exchange_id == 3);
  CHECK(input.exchange->sender_count == 4);
  REQUIRE(merge.spec.exchange_output.has_value());
  CHECK(merge.spec.exchange_output->routing.routing == op::exchange_spec::mode::gather);
  CHECK(merge.spec.exchange_output->routing.target == 1);

  // Refusals: a target set without a rank per worker, a plan that is not an instance, and a
  // node the lowering does not know, by name.
  bindings.worker_ranks["root"] = {1, 2};
  CHECK_THROWS_WITH(lower_instance_plan(*s2.c_plan(), bindings), ContainsSubstring("'root'"));
  bindings.worker_ranks.erase("root");
  CHECK_THROWS_AS(lower_instance_plan(*s2.c_plan(), bindings), sirius::invalid_input_exception);
  CHECK_THROWS_WITH(lower_instance_plan(*Plan::from_root(final_sink).value().c_plan(), bindings),
                    ContainsSubstring("not an instance plan"));
  auto source   = PlanNode::exchange_source(3, Schema::create(state).value(), leaves, "S1").value();
  auto filtered = source
                    .filter(source.column(1)
                              .value()
                              .compare(Comparison::greater, Expression::literal_int64(10).value())
                              .value())
                    .value();
  auto const with_filter =
    Plan::create_instance("S3", root.at(0), filtered.output("result").value()).value();
  CHECK_THROWS_AS(lower_instance_plan(*with_filter.c_plan(), bindings),
                  sirius::not_implemented_exception);
  CHECK_THROWS_WITH(lower_instance_plan(*with_filter.c_plan(), bindings),
                    ContainsSubstring("Filter"));

  // What SQL text cannot say is refused too: a split path that read_parquet would expand, and
  // columns that differ only in case.
  bindings.worker_ranks["merges"] = {2};
  CHECK_THROWS_WITH(
    lower_instance_plan(*leaf_stage({{"/data/part-[0].parquet", 0, 100}}).c_plan(), bindings),
    ContainsSubstring("glob"));
  Field cased[] = {{"k", DataType::int64, false}, {"K", DataType::int64, false}};
  auto const twin =
    Plan::create_instance("S3",
                          root.at(0),
                          PlanNode::exchange_source(3, Schema::create(cased).value(), leaves, "S1")
                            .value()
                            .output("result")
                            .value())
      .value();
  CHECK_THROWS_WITH(lower_instance_plan(*twin.c_plan(), bindings),
                    ContainsSubstring("differ only in case"));

  // An exchange source counts the ranks that ended its stream, so the 4 senders of S2 need 4
  // ranks. Bindings without the sender set are not checked.
  bindings.worker_ranks["root"]   = {1};
  bindings.worker_ranks["leaves"] = {0, 1, 2, 2};
  CHECK_THROWS_WITH(lower_instance_plan(*s2.c_plan(), bindings), ContainsSubstring("'leaves'"));
  bindings.worker_ranks["leaves"] = {0, 1, 2, 3};
  CHECK_NOTHROW(lower_instance_plan(*s2.c_plan(), bindings));
}

TEST_CASE("a lowered leaf stage sends the partial counts of its splits through its exchange",
          "[plan][lower_plan]")
{
  REQUIRE(sirius::test::g_integration_env != nullptr);
  if (!sirius::test::g_integration_env->is_active()) { sirius::test::g_integration_env->resume(); }
  duckdb::Connection con(sirius::test::g_integration_env->make_connection());
  // 5 row groups.
  auto const path = (std::filesystem::path(SIRIUS_PROJECT_ROOT) /
                     "test/cpp/integration/data/parquet/lineitem.parquet")
                      .string();
  auto const size = static_cast<std::uint64_t>(std::filesystem::file_size(path));
  auto const half = size / 2;

  // DuckDB's own answer, on the CPU.
  duckdb::Connection reference(sirius::test::g_integration_env->make_connection());
  REQUIRE_FALSE(reference.Query("SET gpu_execution = false")->HasError());
  auto expected = reference.Query("SELECT l_returnflag, count(*) FROM read_parquet('" + path +
                                  "') GROUP BY l_returnflag");
  REQUIRE_FALSE(expected->HasError());
  auto const whole = counts(*expected);
  REQUIRE(whole.size() > 1);

  auto sirius_ctx = con.context->registered_state->Get<duckdb::SiriusContext>("sirius_state");
  auto& gpu = *sirius_ctx->get_memory_manager().get_memory_space(cucascade::memory::Tier::GPU, 0);

  /// Runs S1 over @p splits on rank 0 and returns what reaches rank 1 through exchange 3.
  auto const run = [&](std::vector<sirius::ScanSplit> splits, std::uint64_t query) {
    loopback_workers ranks(2, gpu);
    std::map<std::string, std::int64_t> rows;
    con.BeginTransaction();
    {
      sirius::exec::fragment_spec receive;
      receive.plan_source = sirius::test::sql_plan_source("SELECT * FROM sirius_stream_source(0)");
      receive.inputs[0].names    = {"l_returnflag", "cnt"};
      receive.inputs[0].types    = sirius::from_duckdb_vec(duckdb::vector<duckdb::LogicalType>{
        duckdb::LogicalType::VARCHAR, duckdb::LogicalType::BIGINT});
      receive.inputs[0].exchange = sirius::exec::exchange_input{3, 1};
      receive.edges              = sirius::exec::exchange_edges{ranks.all[1].service, query};
      sirius::exec::streaming_fragment receiver(*con.context, std::move(receive));

      auto bindings                   = sql_bindings();
      bindings.worker_ranks["merges"] = {1};
      bindings.service                = ranks.all[0].service;
      bindings.query                  = query;
      auto const s1                   = leaf_stage(std::move(splits));
      sirius::exec::streaming_fragment sender(*con.context,
                                              lower_instance_plan(*s1.c_plan(), bindings).spec);

      // The receiver is built first, so its source is attached before the first batch arrives.
      receiver.build();
      sender.build();
      // The splits were registered for that build only.
      CHECK_FALSE(con.context->registered_state->Get<sirius::planner::scan_byte_ranges_state>(
        sirius::planner::scan_byte_ranges_state::kStateKey));
      sender.run();
      auto received = std::async(std::launch::async, [&] { receiver.run(); });
      if (received.wait_for(std::chrono::minutes{1}) != std::future_status::ready) {
        ranks.all[1].service->abort(query, "the test's receiver waited a minute for the leaf");
      }
      received.get();
      auto result = receiver.take_result();
      REQUIRE_FALSE(result->HasError());
      rows = counts(*result);
    }
    con.Rollback();
    return rows;
  };

  // Two splits that cover the file: every row is counted once.
  CHECK(run({{path, 0, half}, {path, half, size - half}}, 11) == whole);
  // One split: only the row groups that start in it.
  auto const first = run({{path, 0, half}}, 12);
  CHECK(total(first) > 0);
  CHECK(total(first) < total(whole));
  auto const second = run({{path, half, size - half}}, 13);
  CHECK(total(first) + total(second) == total(whole));

  // A build that fails leaves no byte ranges for the connection's next plan to claim.
  con.BeginTransaction();
  {
    loopback_workers ranks(2, gpu);
    auto bindings                   = sql_bindings();
    bindings.worker_ranks["merges"] = {1};
    bindings.service                = ranks.all[0].service;
    bindings.query                  = 14;
    auto const absent               = leaf_stage({{path + ".absent", 0, 100}});
    sirius::exec::streaming_fragment sender(*con.context,
                                            lower_instance_plan(*absent.c_plan(), bindings).spec);
    CHECK_THROWS(sender.build());
    CHECK_FALSE(con.context->registered_state->Get<sirius::planner::scan_byte_ranges_state>(
      sirius::planner::scan_byte_ranges_state::kStateKey));
  }
  con.Rollback();
}
