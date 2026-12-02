// Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0

// The fragments a StarRocks frontend sent for
//   SELECT RainToday, count(*) FROM FILES(...) GROUP BY RainToday
// on 4 compute nodes, run as libsirius stages: each recorded instance is translated to an
// instance plan, lowered to a streaming fragment, and run on the rank of the compute node that
// received it, with the d-sirius exchange between the stages. The 4 ranks are in one process,
// over the loopback fabric, on one engine.

#include "exchange/fragment_edges.hpp"
#include "exchange/loopback_workers.hpp"
#include "exchange/transport.hpp"
#include "exec/streaming_fragment.hpp"
#include "helper/type_conversions.hpp"
#include "op/sirius_physical_exchange_source.hpp"
#include "plan/lower_instance_plan.hpp"
#include "sirius_context.hpp"
#include "starrocks/translate_fragment.hpp"

#include <catch.hpp>
#include <duckdb.hpp>
#include <duckdb/main/query_result.hpp>
#include <utils/pipeline_conversion_test_utils.hpp>
#include <utils/sirius_test_env.hpp>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <future>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <vector>

using namespace sirius::test::starrocks;
using sirius::exchange::worker_t;
using sirius::exec::streaming_fragment;
using sirius::test::exchange_utils::loopback_workers;

namespace {

/// A recorded instance and the brpc port of the compute node that received it, from the table
/// in the fixtures' README. The FE's thrift does not carry an instance's own address.
struct recorded {
  const char* fixture;
  int brpc_port;
};
constexpr recorded kInstances[] = {{"leaf-0", 8360},
                                   {"leaf-1", 8160},
                                   {"leaf-2", 8060},
                                   {"leaf-3", 8260},
                                   {"merge-0", 8260},
                                   {"merge-1", 8160},
                                   {"gather", 8160}};
/// The world: the brpc ports of cn0 to cn3, a compute node's rank being its place in this list.
constexpr int kPeers[] = {8060, 8160, 8260, 8360};

worker_t rank_of(int brpc_port)
{
  auto found = std::find(std::begin(kPeers), std::end(kPeers), brpc_port);
  REQUIRE(found != std::end(kPeers));
  return static_cast<worker_t>(found - std::begin(kPeers));
}

/// Key to count. A key in two rows fails the test: a GROUP BY returns each key once, and a
/// stage that did not merge would return it once per sender.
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

/// Runs @p fragment, which reads from the exchange. Should it still wait for its senders after
/// two minutes, aborts the query, so a lost row or end fails the test instead of hanging it.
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

}  // namespace

TEST_CASE("the 7 recorded weather fragments run as stages on 4 ranks and return DuckDB's rows",
          "[starrocks][weather_stages]")
{
  std::vector<fe_fragment> fragments;
  for (auto const& instance : kInstances) {
    fragments.push_back(load_fe_fragment(std::filesystem::path(SIRIUS_PROJECT_ROOT) /
                                         "test/cpp/starrocks/fixtures/weather-4cn" /
                                         (std::string(instance.fixture) + ".json")));
  }
  auto const view = stage_view::join(fragments);
  std::vector<sirius::Plan> plans;
  for (auto const& fragment : fragments) {
    plans.push_back(translate_fragment(fragment, view));
  }

  // The fragments name the files the FE planned over; they exist only where it was recorded.
  for (auto const& fragment : fragments) {
    for (auto const& range : fragment.scan_ranges) {
      for (auto const& file : range.files) {
        auto const path = file.path.substr(std::string("file:").size());
        if (!std::filesystem::exists(path)) {
          SKIP("the recorded query's data is absent: " + path);
        }
      }
    }
  }

  // Each instance runs on the rank of the compute node that received it, and each worker set is
  // bound to the ranks of its instances, in worker order.
  std::map<fe_unique_id, worker_t> rank_of_instance;
  for (std::size_t i = 0; i < fragments.size(); ++i) {
    rank_of_instance[fragments[i].fragment_instance_id] = rank_of(kInstances[i].brpc_port);
  }
  std::map<std::string, std::vector<worker_t>> worker_ranks;
  for (auto const& stage : view.stages()) {
    for (std::size_t worker = 0; worker < stage.instances.size(); ++worker) {
      auto const rank = rank_of_instance.at(stage.instances[worker]);
      worker_ranks[stage.worker_set].push_back(rank);
      // Where the FE names a worker's address, as a destination, it is that rank's.
      if (stage.endpoints[worker]) { CHECK(rank_of(stage.endpoints[worker]->port) == rank); }
    }
  }
  CHECK(worker_ranks.at("frag2") == std::vector<worker_t>{3, 1, 0, 2});
  CHECK(worker_ranks.at("frag1") == std::vector<worker_t>{2, 1});
  CHECK(worker_ranks.at("frag0") == std::vector<worker_t>{1});

  // The host's number for the query: the low 44 bits of the FE's query id.
  auto const query =
    static_cast<std::uint64_t>(fragments[0].query_id.lo) & ((std::uint64_t{1} << 44) - 1);
  REQUIRE(query != 0);

  REQUIRE(sirius::test::g_integration_env != nullptr);
  if (!sirius::test::g_integration_env->is_active()) { sirius::test::g_integration_env->resume(); }
  duckdb::Connection con(sirius::test::g_integration_env->make_connection());

  // DuckDB's own answer, on the CPU, over the files the FE planned over.
  duckdb::Connection reference(sirius::test::g_integration_env->make_connection());
  REQUIRE_FALSE(reference.Query("SET gpu_execution = false")->HasError());
  auto expected = reference.Query(
    "SELECT RainToday, count(*) FROM read_parquet('/tmp/aocsa-plans/big/part-*.parquet') "
    "GROUP BY RainToday");
  REQUIRE_FALSE(expected->HasError());
  auto const duckdb_rows = counts(*expected);
  REQUIRE(duckdb_rows.size() > 1);

  auto sirius_ctx = con.context->registered_state->Get<duckdb::SiriusContext>("sirius_state");
  auto& gpu = *sirius_ctx->get_memory_manager().get_memory_space(cucascade::memory::Tier::GPU, 0);
  loopback_workers ranks(4, gpu);

  // Exchange 2 carries the leaves' partial counts to the two merge instances. On the two ranks
  // that run no merge, a source that would end on a single sender's end watches its stream.
  auto const merge_ranks = worker_ranks.at("frag1");
  std::vector<std::unique_ptr<sirius::op::sirius_physical_exchange_source>> bystanders;
  for (worker_t rank = 0; rank < 4; ++rank) {
    if (std::find(merge_ranks.begin(), merge_ranks.end(), rank) != merge_ranks.end()) { continue; }
    bystanders.push_back(sirius::op::sirius_physical_exchange_source::with_sender_count(
      sirius::from_duckdb_vec(duckdb::vector<duckdb::LogicalType>{duckdb::LogicalType::VARCHAR,
                                                                  duckdb::LogicalType::BIGINT}),
      0,
      ranks.all[rank].service,
      sirius::exchange::make_stream_id(query, 2),
      1,
      false));
  }
  REQUIRE(bystanders.size() == 2);

  std::map<std::string, std::int64_t> rows;
  con.BeginTransaction();
  {
    std::vector<std::unique_ptr<streaming_fragment>> stages;
    for (std::size_t i = 0; i < plans.size(); ++i) {
      sirius::plan::instance_bindings bindings;
      bindings.worker_ranks = worker_ranks;
      bindings.service      = ranks.all[rank_of(kInstances[i].brpc_port)].service;
      bindings.query        = query;
      bindings.plan_sql     = sirius::test::sql_plan_source;
      stages.push_back(std::make_unique<streaming_fragment>(
        *con.context, sirius::plan::lower_instance_plan(*plans[i].c_plan(), bindings).spec));
    }
    auto const service_of = [&](std::size_t i) -> sirius::exchange::exchange_service& {
      return *ranks.all[rank_of(kInstances[i].brpc_port)].service;
    };

    // Receivers are built first, so their sources are attached before a sender's first batch:
    // the gather, the 2 merges, then the 4 leaves. They run in dependency order.
    for (std::size_t i : {6, 4, 5, 0, 1, 2, 3}) {
      stages[i]->build();
    }
    for (std::size_t i : {0, 1, 2, 3}) {
      stages[i]->run();
    }
    for (std::size_t i : {4, 5, 6}) {
      run_receiver(*stages[i], service_of(i), query);
    }
    auto result = stages[6]->take_result();
    REQUIRE_FALSE(result->HasError());
    rows = counts(*result);

    // Stream 2 reached only the two merge ranks: the other two got neither a row nor an end.
    for (auto& bystander : bystanders) {
      CHECK(bystander->get_next_task_input_data() == nullptr);
      CHECK_FALSE(bystander->all_ports_empty());
    }
    bystanders.clear();
    for (worker_t rank = 0; rank < 4; ++rank) {
      sirius::exchange::end_query(*ranks.all[rank].service, query);
    }
  }
  con.Rollback();

  CHECK(rows == duckdb_rows);
}
