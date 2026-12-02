// Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0

// The fragments a StarRocks frontend sent for
//   SELECT RainToday, count(*) FROM FILES(...) GROUP BY RainToday
// on 4 compute nodes, run as libsirius stages: each recorded instance is translated to an
// instance plan, lowered to a streaming fragment, and run on the rank of the compute node that
// received it, with the d-sirius exchange between the stages.
//
// Two tests: the 4 ranks in one process, over the loopback fabric, on one engine; and, hidden,
// one rank per process and GPU over NIXL:
//   TEST='[weather_stages_nixl]' scripts/distributed_test_nixl.sh 4

#include "exchange/exchange_runtime.hpp"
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
#include <condition_variable>
#include <cstdint>
#include <cstdlib>
#include <exception>
#include <filesystem>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <sstream>
#include <string>
#include <string_view>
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

/// The recorded query, translated: an instance plan per fixture, in kInstances' order (the 4
/// leaves, the 2 merges, the gather), and where each runs.
struct weather_query {
  std::vector<sirius::Plan> plans;
  /// The rank of each instance: that of the compute node that received it.
  std::vector<worker_t> ranks;
  /// Each worker set bound to the ranks of its instances, in worker order.
  std::map<std::string, std::vector<worker_t>> worker_ranks;
  /// The host's number for the query: the low 44 bits of the FE's query id.
  std::uint64_t number{};
  /// A file the FE planned over that is not on this host, if any. The fragments name the files;
  /// they exist only where the query was recorded.
  std::optional<std::string> absent_file;

  /// What the instance at @p i lowers to on the rank whose exchange is @p service.
  [[nodiscard]] sirius::exec::fragment_spec lower(
    std::size_t i, std::shared_ptr<sirius::exchange::exchange_service> service) const
  {
    sirius::plan::instance_bindings bindings;
    bindings.worker_ranks = worker_ranks;
    bindings.service      = std::move(service);
    bindings.query        = number;
    bindings.plan_sql     = sirius::test::sql_plan_source;
    return sirius::plan::lower_instance_plan(*plans[i].c_plan(), bindings).spec;
  }
};

weather_query load_weather_query()
{
  std::vector<fe_fragment> fragments;
  for (auto const& instance : kInstances) {
    fragments.push_back(load_fe_fragment(std::filesystem::path(SIRIUS_PROJECT_ROOT) /
                                         "test/cpp/starrocks/fixtures/weather-4cn" /
                                         (std::string(instance.fixture) + ".json")));
  }
  auto const view = stage_view::join(fragments);
  weather_query query;
  std::map<fe_unique_id, worker_t> rank_of_instance;
  for (std::size_t i = 0; i < fragments.size(); ++i) {
    query.plans.push_back(translate_fragment(fragments[i], view));
    query.ranks.push_back(rank_of(kInstances[i].brpc_port));
    rank_of_instance[fragments[i].fragment_instance_id] = query.ranks.back();
    for (auto const& range : fragments[i].scan_ranges) {
      for (auto const& file : range.files) {
        auto const path = file.path.substr(std::string("file:").size());
        if (!std::filesystem::exists(path)) { query.absent_file = path; }
      }
    }
  }
  for (auto const& stage : view.stages()) {
    for (std::size_t worker = 0; worker < stage.instances.size(); ++worker) {
      auto const rank = rank_of_instance.at(stage.instances[worker]);
      query.worker_ranks[stage.worker_set].push_back(rank);
      // Where the FE names a worker's address, as a destination, it is that rank's.
      if (stage.endpoints[worker]) { CHECK(rank_of(stage.endpoints[worker]->port) == rank); }
    }
  }
  CHECK(query.worker_ranks.at("frag2") == std::vector<worker_t>{3, 1, 0, 2});
  CHECK(query.worker_ranks.at("frag1") == std::vector<worker_t>{2, 1});
  CHECK(query.worker_ranks.at("frag0") == std::vector<worker_t>{1});

  query.number =
    static_cast<std::uint64_t>(fragments[0].query_id.lo) & ((std::uint64_t{1} << 44) - 1);
  REQUIRE(query.number != 0);
  return query;
}

duckdb::Connection engine_connection()
{
  REQUIRE(sirius::test::g_integration_env != nullptr);
  if (!sirius::test::g_integration_env->is_active()) { sirius::test::g_integration_env->resume(); }
  return sirius::test::g_integration_env->make_connection();
}

/// DuckDB's own answer, on the CPU, over the files the FE planned over.
std::map<std::string, std::int64_t> duckdb_answer()
{
  auto reference = engine_connection();
  REQUIRE_FALSE(reference.Query("SET gpu_execution = false")->HasError());
  auto expected = reference.Query(
    "SELECT RainToday, count(*) FROM read_parquet('/tmp/aocsa-plans/big/part-*.parquet') "
    "GROUP BY RainToday");
  REQUIRE_FALSE(expected->HasError());
  auto rows = counts(*expected);
  REQUIRE(rows.size() > 1);
  return rows;
}

cucascade::memory::memory_space& gpu_space(duckdb::Connection& con)
{
  auto sirius_ctx = con.context->registered_state->Get<duckdb::SiriusContext>("sirius_state");
  return *sirius_ctx->get_memory_manager().get_memory_space(cucascade::memory::Tier::GPU, 0);
}

/// Counts the ranks that ended a stream no fragment uses: how the ranks of the NIXL test tell
/// each other that their fragments have returned, before any of them leaves the exchange.
struct finished_ranks final : sirius::exchange::inbound {
  std::mutex mutex;
  std::condition_variable changed;
  std::set<worker_t> ended;
  std::exception_ptr error;

  void on_batch(worker_t, std::uint64_t, std::shared_ptr<cucascade::data_batch>) override {}
  void on_end(worker_t from) override
  {
    std::lock_guard lock{mutex};
    ended.insert(from);
    changed.notify_all();
  }
  void on_error(std::exception_ptr failure) override
  {
    std::lock_guard lock{mutex};
    error = failure;
    changed.notify_all();
  }
};

}  // namespace

TEST_CASE("the 7 recorded weather fragments run as stages on 4 ranks and return DuckDB's rows",
          "[starrocks][weather_stages]")
{
  auto const weather = load_weather_query();
  if (weather.absent_file) { SKIP("the recorded query's data is absent: " + *weather.absent_file); }
  auto const& worker_ranks = weather.worker_ranks;
  auto const query         = weather.number;

  auto con               = engine_connection();
  auto const duckdb_rows = duckdb_answer();
  loopback_workers ranks(4, gpu_space(con));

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
    for (std::size_t i = 0; i < weather.plans.size(); ++i) {
      stages.push_back(std::make_unique<streaming_fragment>(
        *con.context, weather.lower(i, ranks.all[weather.ranks[i]].service)));
    }
    auto const service_of = [&](std::size_t i) -> sirius::exchange::exchange_service& {
      return *ranks.all[weather.ranks[i]].service;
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

// One rank per process and GPU, over NIXL. Each process runs the fragments of its own rank, as a
// compute node runs the instances the FE sent it. The rank that runs the gather compares the
// result with DuckDB.
TEST_CASE("one rank per process runs its recorded weather fragments over NIXL",
          "[.][weather_stages_nixl]")
{
  auto const* rank_text  = std::getenv("SIRIUS_EXCHANGE_WORKER");
  auto const* peers_text = std::getenv("SIRIUS_EXCHANGE_PEERS");
  REQUIRE(rank_text != nullptr);
  REQUIRE(peers_text != nullptr);
  auto const rank = static_cast<worker_t>(std::stoul(rank_text));
  std::vector<std::string> peers;
  std::stringstream list{peers_text};
  for (std::string peer; std::getline(list, peer, ',');) {
    peers.push_back(peer);
  }
  REQUIRE(peers.size() == std::size(kPeers));

  auto const weather = load_weather_query();
  if (weather.absent_file) { SKIP("the recorded query's data is absent: " + *weather.absent_file); }
  auto const query = weather.number;

  auto con = engine_connection();
  // Blocks until every rank is reached.
  auto service = sirius::exchange::make_nixl_exchange(rank, peers, gpu_space(con), nullptr);

  // The stream of the "my fragments have returned" ends: above every exchange id of the query.
  auto const finished_stream = sirius::exchange::make_stream_id(query, 1000);
  auto finished              = std::make_shared<finished_ranks>();
  service->attach(finished_stream, finished);

  con.BeginTransaction();
  {
    // This rank's instances, in kInstances' order: a leaf before a merge before the gather.
    std::vector<std::size_t> mine;
    std::vector<std::unique_ptr<streaming_fragment>> stages;
    for (std::size_t i = 0; i < weather.plans.size(); ++i) {
      if (weather.ranks[i] != rank) { continue; }
      mine.push_back(i);
      stages.push_back(
        std::make_unique<streaming_fragment>(*con.context, weather.lower(i, service)));
    }
    REQUIRE_FALSE(mine.empty());

    // Receivers are built first, then the fragments run in dependency order. A merge waits for
    // the leaves of the other processes; what they sent before it was built was held for it.
    for (std::size_t at = stages.size(); at-- > 0;) {
      stages[at]->build();
    }
    for (std::size_t at = 0; at < stages.size(); ++at) {
      if (std::string_view(kInstances[mine[at]].fixture).starts_with("leaf")) {
        stages[at]->run();
      } else {
        run_receiver(*stages[at], *service, query);
      }
    }
    if (std::string_view(kInstances[mine.back()].fixture) == "gather") {
      auto result = stages.back()->take_result();
      REQUIRE_FALSE(result->HasError());
      CHECK(counts(*result) == duckdb_answer());
    }
  }
  con.Rollback();

  // No rank leaves the exchange while another still runs: each tells every other that its
  // fragments have returned, and waits to hear the same from all of them.
  for (worker_t to = 0; to < peers.size(); ++to) {
    if (to != rank) { service->close(finished_stream, to); }
  }
  {
    std::unique_lock lock{finished->mutex};
    REQUIRE(finished->changed.wait_for(lock, std::chrono::minutes{3}, [&] {
      return finished->error != nullptr || finished->ended.size() == peers.size() - 1;
    }));
    REQUIRE_FALSE(finished->error);
  }
  service->detach(finished_stream);
  sirius::exchange::end_query(*service, query);
}
