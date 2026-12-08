// Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0

// An instance plan built with the C++ plan wrapper, lowered to a streaming fragment and run on
// the ranks of one process over the loopback fabric.

#include "exchange/loopback_workers.hpp"
#include "exchange/transport.hpp"
#include "exec/query_group.hpp"
#include "exec/streaming_fragment.hpp"
#include "expression/ast/node.hpp"
#include "helper/type_conversions.hpp"
#include "op/sirius_physical_cte.hpp"
#include "op/sirius_physical_filter.hpp"
#include "op/sirius_physical_grouped_aggregate.hpp"
#include "op/sirius_physical_hash_join.hpp"
#include "op/sirius_physical_nested_loop_join.hpp"
#include "op/sirius_physical_operator.hpp"
#include "plan/lower_instance_plan.hpp"
#include "planner/distributed_plan.hpp"
#include "sirius/exception.hpp"
#include "sirius_context.hpp"

#include <catch.hpp>
#include <duckdb.hpp>
#include <duckdb/main/query_result.hpp>
#include <sirius/plan/plan.hpp>
#include <utils/pipeline_conversion_test_utils.hpp>
#include <utils/sirius_test_env.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <exception>
#include <filesystem>
#include <functional>
#include <future>
#include <map>
#include <memory>
#include <span>
#include <string>
#include <thread>
#include <utility>
#include <variant>
#include <vector>

using Catch::Matchers::ContainsSubstring;
using sirius::exec::fragment_outcome;
using sirius::exec::group_membership;
using sirius::plan::instance_bindings;
using sirius::plan::lower_instance_plan;
using sirius::test::exchange_utils::loopback_workers;
using sirius::test::exchange_utils::next_group_id;
using namespace std::chrono_literals;

namespace {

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
  auto sink          = partial.exchange_sink(3, Exchange::hash({0}, merges)).value();
  return Plan::create_instance(WorkerSet::create("leaves", 1).value().at(0), sink).value();
}

/// Builds @p stages, in dependency order, as one fragment of the rank of @p bindings under a
/// query number and a group of its own, and gives @p check the operators as the lowering made them.
/// An exchange source is built by its fragment, which declares it.
void build_stages(duckdb::Connection& con,
                  instance_bindings& bindings,
                  std::span<const sirius_plan* const> stages,
                  const std::function<void(sirius::op::sirius_physical_operator&)>& check = {})
{
  ++bindings.query;
  bindings.group = sirius::exec::group_membership{next_group_id(), {}};
  auto spec      = sirius::plan::lower_worker_plans(stages, bindings).spec;
  spec.operators = [operators = std::move(spec.operators), &check](duckdb::ClientContext& context) {
    auto body = operators(context);
    if (check) { check(*body); }
    return body;
  };
  sirius::exec::streaming_fragment fragment(*con.context, std::move(spec));
  con.BeginTransaction();
  struct rollback {
    duckdb::Connection& con;
    ~rollback() { con.Rollback(); }
  } const at_end{con};
  fragment.build();
}

duckdb::Connection engine_connection()
{
  REQUIRE(sirius::test::g_integration_env != nullptr);
  if (!sirius::test::g_integration_env->is_active()) { sirius::test::g_integration_env->resume(); }
  return sirius::test::g_integration_env->make_connection();
}

/// The repository's lineitem, in 5 row groups.
const std::string& lineitem()
{
  static const std::string path = (std::filesystem::path(SIRIUS_PROJECT_ROOT) /
                                   "test/cpp/integration/data/parquet/lineitem.parquet")
                                    .string();
  return path;
}

/// S2 of the count that leaf_stage() starts: the one worker of `merges` merges the states that
/// the worker of `leaves` sends through exchange @p exchange, and has the query's output.
sirius::Plan merge_stage(std::uint32_t exchange = 3)
{
  using namespace sirius;
  Field state[]      = {{"l_returnflag", DataType::string, true}, {"cnt", DataType::int64, false}};
  std::size_t keys[] = {0};
  Measure merged[]   = {{AggregateFunction::count_star, 1, "cnt"}};
  auto merges        = WorkerSet::create("merges", 1).value();
  auto output        = PlanNode::exchange_source(exchange,
                                          Schema::create(state).value(),
                                          Exchange::hash({0}, merges),
                                          WorkerSet::create("leaves", 1).value())
                  .value()
                  .aggregate(AggregatePhase::final, keys, merged)
                  .value()
                  .output("result")
                  .value();
  return Plan::create_instance(merges.at(0), output).value();
}

template <class Predicate>
bool await(Predicate done)
{
  auto const end = std::chrono::steady_clock::now() + 10s;
  while (!done() && std::chrono::steady_clock::now() < end) {
    std::this_thread::sleep_for(1ms);
  }
  return done();
}

/// A fragment on a connection of its own, built. Its transaction lasts until the member goes.
struct member {
  explicit member(sirius::exec::fragment_spec spec) : con(engine_connection())
  {
    con.BeginTransaction();
    fragment = std::make_unique<sirius::exec::streaming_fragment>(*con.context, std::move(spec));
    fragment->build();
  }
  ~member()
  {
    fragment.reset();
    try {
      con.Rollback();
    } catch (...) {  // NOLINT(bugprone-empty-catch)
    }
  }

  duckdb::Connection con;
  std::unique_ptr<sirius::exec::streaming_fragment> fragment;
};

/// Hears whether a query failed on a rank: the receiver of a stream of it that no fragment uses.
struct failure_listener final : sirius::exchange::inbound {
  std::atomic<bool> heard{false};

  void on_batch(sirius::exchange::worker_t,
                std::uint64_t,
                std::shared_ptr<cucascade::data_batch>) override
  {
  }
  void on_end(sirius::exchange::worker_t) override {}
  void on_error(std::exception_ptr) override { heard = true; }
  [[nodiscard]] bool failed() const { return heard; }
};

/// The ranks of one world in the test engine, for the two stages of the count by l_returnflag,
/// and DuckDB's own answer on the CPU. Declared before the members that use its services.
struct group_world {
  explicit group_world(sirius::exchange::worker_t world)
    : runtime(
        engine_connection().context->registered_state->Get<duckdb::SiriusContext>("sirius_state")),
      ranks(world, *runtime->get_memory_manager().get_memory_space(cucascade::memory::Tier::GPU, 0))
  {
    auto reference = engine_connection();
    REQUIRE_FALSE(reference.Query("SET gpu_execution = false")->HasError());
    auto rows = reference.Query("SELECT l_returnflag, count(*) FROM read_parquet('" + lineitem() +
                                "') GROUP BY l_returnflag");
    REQUIRE_FALSE(rows->HasError());
    expected = counts(*rows);
    REQUIRE(expected.size() > 1);
  }

  /// For a fragment of @p query on @p rank, which has the one worker of both stages.
  [[nodiscard]] instance_bindings bindings(sirius::exchange::worker_t rank,
                                           std::uint64_t query) const
  {
    instance_bindings bindings;
    bindings.worker_ranks = {{"leaves", {rank}}, {"merges", {rank}}};
    bindings.service      = ranks.all[rank].service;
    bindings.query        = query;
    return bindings;
  }

  [[nodiscard]] sirius::exchange::exchange_service& service(sirius::exchange::worker_t rank)
  {
    return *ranks.all[rank].service;
  }

  /// How the run of @p of ended. One that is not over in a minute fails @p query on @p rank.
  sirius::exec::fragment_outcome outcome(member& of,
                                         sirius::exchange::worker_t rank,
                                         std::uint64_t query)
  {
    auto waited = std::async(std::launch::async, [&] { return of.fragment->wait(); });
    if (waited.wait_for(std::chrono::minutes{1}) != std::future_status::ready) {
      service(rank).abort(query, "the test's fragment did not end in a minute");
    }
    return waited.get();
  }

  [[nodiscard]] std::shared_ptr<failure_listener> listen(sirius::exchange::worker_t rank,
                                                         std::uint64_t query)
  {
    auto listener = std::make_shared<failure_listener>();
    service(rank).attach(sirius::exchange::make_stream_id(query, 99), listener);
    return listener;
  }

  duckdb::shared_ptr<duckdb::SiriusContext> runtime;
  loopback_workers ranks;
  std::map<std::string, std::int64_t> expected;
};

}  // namespace

TEST_CASE("an instance plan lowers to exchange edges and refuses what it cannot run",
          "[plan][lower_plan]")
{
  using namespace sirius;
  auto const s1 = leaf_stage(
    {{"/data/a.parquet", 0, 100}, {"/data/b.parquet", 50, 10}, {"/data/a.parquet", 100, 8}});
  instance_bindings bindings;
  bindings.worker_ranks["merges"] = {2};
  bindings.query                  = 9;
  auto const leaf                 = lower_instance_plan(*s1.c_plan(), bindings);
  CHECK(leaf.spec.operators);
  CHECK_FALSE(leaf.spec.plan_source);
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
  auto merges        = WorkerSet::create("merges", 1).value();
  auto root          = WorkerSet::create("root", 1).value();
  std::size_t keys[] = {0};
  Measure merged[]   = {{AggregateFunction::count_star, 1, "cnt"}};
  auto final_sink =
    PlanNode::exchange_source(3, Schema::create(state).value(), Exchange::hash({0}, merges), leaves)
      .value()
      .aggregate(AggregatePhase::final, keys, merged)
      .value()
      .exchange_sink(5, Exchange::gather(root))
      .value();
  auto const s2                 = Plan::create_instance(merges.at(0), final_sink).value();
  bindings.worker_ranks["root"] = {1};
  auto const merge              = lower_instance_plan(*s2.c_plan(), bindings);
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
  auto const whole_file =
    Plan::create_instance(root.at(0),
                          PlanNode::scan_parquet("/data/a.parquet", Schema::create(state).value())
                            .value()
                            .output("result")
                            .value())
      .value();
  CHECK_THROWS_AS(lower_instance_plan(*whole_file.c_plan(), bindings),
                  sirius::not_implemented_exception);
  CHECK_THROWS_WITH(lower_instance_plan(*whole_file.c_plan(), bindings),
                    ContainsSubstring("ParquetScan"));

  // A final aggregate reads its input by position: the keys, then one state per measure.
  Field reversed[] = {{"cnt", DataType::int64, false}, {"l_returnflag", DataType::string, true}};
  std::size_t late_key[] = {1};
  Measure first_state[]  = {{AggregateFunction::count_star, 0, "cnt"}};
  auto const unordered =
    Plan::create_instance(
      merges.at(0),
      PlanNode::exchange_source(
        3, Schema::create(reversed).value(), Exchange::hash({1}, merges), leaves)
        .value()
        .aggregate(AggregatePhase::final, late_key, first_state)
        .value()
        .exchange_sink(5, Exchange::gather(root))
        .value())
      .value();
  bindings.worker_ranks["root"] = {1};
  CHECK_THROWS_WITH(lower_instance_plan(*unordered.c_plan(), bindings),
                    ContainsSubstring("keys are not its first input columns"));

  // A min, a max and a count of a column are one state each, as a count of rows is: theirs
  // follow the keys in measure order.
  Field extremes[]           = {{"l_returnflag", DataType::string, true},
                                {"least", DataType::float64, true},
                                {"most", DataType::float64, true},
                                {"late", DataType::int64, false}};
  Measure in_order[]         = {{AggregateFunction::min, 1, "least"},
                                {AggregateFunction::max, 2, "most"},
                                {AggregateFunction::count, 3, "late"}};
  Measure swapped[]          = {{AggregateFunction::max, 2, "most"},
                                {AggregateFunction::min, 1, "least"},
                                {AggregateFunction::count, 3, "late"}};
  auto const merged_extremes = [&](std::span<const Measure> measures) {
    return Plan::create_instance(
             merges.at(0),
             PlanNode::exchange_source(
               3, Schema::create(extremes).value(), Exchange::hash({0}, merges), leaves)
               .value()
               .aggregate(AggregatePhase::final, keys, measures)
               .value()
               .exchange_sink(5, Exchange::gather(root))
               .value())
      .value();
  };
  CHECK_NOTHROW(lower_instance_plan(*merged_extremes(in_order).c_plan(), bindings));
  CHECK_THROWS_WITH(lower_instance_plan(*merged_extremes(swapped).c_plan(), bindings),
                    ContainsSubstring("states do not follow its keys in order"));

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

      instance_bindings bindings;
      bindings.worker_ranks["merges"] = {1};
      bindings.service                = ranks.all[0].service;
      bindings.query                  = query;
      auto const s1                   = leaf_stage(std::move(splits));
      sirius::exec::streaming_fragment sender(*con.context,
                                              lower_instance_plan(*s1.c_plan(), bindings).spec);

      // The receiver is built first, so its source is attached before the first batch arrives.
      receiver.build();
      sender.build();
      // The stage runs the operators its plan names: no merge half on the sender.
      auto const body = lower_instance_plan(*leaf_stage({{path, 0, half}}).c_plan(), bindings)
                          .spec.operators(*con.context);
      using T = sirius::op::SiriusPhysicalOperatorType;
      CHECK(body->type == T::HASH_GROUP_BY);
      REQUIRE(body->children.size() == 1);
      CHECK(body->children[0]->type == T::GPU_SCAN);
      CHECK(body->children[0]->children.empty());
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
}

TEST_CASE(
  "a lowered partial aggregate that states a HAVING drops whole groups where the footers of "
  "its scan show them",
  "[plan][lower_plan]")
{
  using namespace sirius;
  using T = sirius::op::SiriusPhysicalOperatorType;
  REQUIRE(sirius::test::g_integration_env != nullptr);
  if (!sirius::test::g_integration_env->is_active()) { sirius::test::g_integration_env->resume(); }
  duckdb::Connection con(sirius::test::g_integration_env->make_connection());
  // 5 row groups in the order of l_orderkey: the key ranges of two of them meet at an end, so
  // their mins and maxes are 8 values. Every row group has every l_partkey.
  auto const path = (std::filesystem::path(SIRIUS_PROJECT_ROOT) /
                     "test/cpp/integration/data/parquet/lineitem.parquet")
                      .string();
  ScanSplit splits[] = {{path, 0, std::filesystem::file_size(path)}};
  Field fields[] = {{"l_partkey", DataType::int64, true}, {"l_orderkey", DataType::int64, true}};
  auto const scan =
    PlanNode::scan_parquet_splits("lineitem", splits, Schema::create(fields).value()).value();
  auto const one = WorkerSet::create("all", 1).value();

  /// The HAVING that the lowering gives a partial aggregate of @p rows by @p keys with
  /// @p measure, which states that its second output column is more than 1.
  auto const lowered = [&](const PlanNode& rows, std::vector<std::size_t> keys, Measure measure) {
    Measure measures[] = {measure};
    auto const partial = rows.aggregate(AggregatePhase::partial, keys, measures).value();
    auto const stated =
      partial
        .having(partial.column(keys.size())
                  .value()
                  .compare(Comparison::greater, Expression::literal_int64(1).value())
                  .value())
        .value();
    auto const plan = Plan::create_instance(one.at(0), stated.output("result").value()).value();
    auto const body =
      lower_instance_plan(*plan.c_plan(), instance_bindings{}).spec.operators(*con.context);
    REQUIRE(body->type == T::HASH_GROUP_BY);
    return body->Cast<sirius::op::sirius_physical_grouped_aggregate>().complete_groups;
  };
  const Measure count{AggregateFunction::count_star, 0, "lines"};

  con.BeginTransaction();
  {
    // The order key is the second key: the first one that the footers show in row groups
    // whose ranges meet at most at their ends.
    auto const by_order = lowered(scan, {0, 1}, count);
    REQUIRE(by_order);
    CHECK(by_order->key == 1);
    CHECK(by_order->row_group_bounds->size() == 8);
    // Through a filter and a column that a project node passes on.
    auto const kept = scan
                        .filter(scan.column(0)
                                  .value()
                                  .compare(Comparison::less, Expression::literal_int64(9).value())
                                  .value())
                        .value();
    NamedExpression key_only[] = {{"k", kept.column(1).value()}};
    auto const passed          = lowered(kept.project(key_only).value(), {0}, count);
    REQUIRE(passed);
    CHECK(passed->key == 0);
    // No key that is whole in a row group, a key that the project computes, and a sum of
    // Int64, whose state is not its value: nothing is dropped.
    CHECK_FALSE(lowered(scan, {0}, count));
    NamedExpression computed[] = {
      {"k", kept.column(1).value().add(Expression::literal_int64(0).value()).value()}};
    CHECK_FALSE(lowered(kept.project(computed).value(), {0}, count));
    CHECK_FALSE(lowered(scan, {1}, {AggregateFunction::sum, 0, "parts"}));
    // The engine's setting turns it off.
    auto sirius_ctx = con.context->registered_state->Get<duckdb::SiriusContext>("sirius_state");
    auto& enabled   = sirius_ctx->get_config().get_operator_params().enable_complete_group_having;
    enabled         = false;
    CHECK_FALSE(lowered(scan, {1}, count));
    enabled = true;
  }
  con.Rollback();
}

TEST_CASE("a lowered left outer join is a LEFT join whose first input probes", "[plan][lower_plan]")
{
  using namespace sirius;
  using T = sirius::op::SiriusPhysicalOperatorType;
  REQUIRE(sirius::test::g_integration_env != nullptr);
  if (!sirius::test::g_integration_env->is_active()) { sirius::test::g_integration_env->resume(); }
  duckdb::Connection con(sirius::test::g_integration_env->make_connection());
  auto const data =
    (std::filesystem::path(SIRIUS_PROJECT_ROOT) / "test/cpp/integration/data/parquet").string();
  ScanSplit customer_splits[] = {{data + "/customer.parquet", 0, 100}};
  ScanSplit order_splits[]    = {{data + "/orders.parquet", 0, 100}};
  Field customer_fields[]     = {{"c_custkey", DataType::int64, true}};
  Field order_fields[]        = {{"o_custkey", DataType::int64, true},
                                 {"o_orderkey", DataType::int64, true}};
  auto const customer         = PlanNode::scan_parquet_splits(
                          "customer", customer_splits, Schema::create(customer_fields).value())
                          .value();
  auto const orders =
    PlanNode::scan_parquet_splits("orders", order_splits, Schema::create(order_fields).value())
      .value();
  std::size_t key[] = {0};
  auto const plan =
    Plan::create_instance(
      WorkerSet::create("all", 1).value().at(0),
      customer.hash_join(orders, JoinType::left, key, key).value().output("result").value())
      .value();

  con.BeginTransaction();
  {
    auto const body =
      lower_instance_plan(*plan.c_plan(), instance_bindings{}).spec.operators(*con.context);
    REQUIRE(body->type == T::HASH_JOIN);
    auto const& join = body->Cast<sirius::op::sirius_physical_hash_join>();
    CHECK(join.join_type == duckdb::JoinType::LEFT);
    // The probe's column, then the build's two.
    CHECK(join.types.size() == 3);
    CHECK_FALSE(join.publishes_dynamic_filters());
    // Under the planner's CONCAT and PARTITION: customer probes and orders builds.
    REQUIRE(join.children.size() == 2);
    for (auto const& side : join.children) {
      REQUIRE(side->type == T::CONCAT);
      REQUIRE(side->children[0]->type == T::PARTITION);
      REQUIRE(side->children[0]->children[0]->type == T::GPU_SCAN);
    }
    CHECK(join.children[0]->children[0]->children[0]->types.size() == 1);
    CHECK(join.children[1]->children[0]->children[0]->types.size() == 2);
  }
  con.Rollback();
}

TEST_CASE("a lowered right semi join is a RIGHT_SEMI join that keeps its build rows",
          "[plan][lower_plan]")
{
  using namespace sirius;
  using T = sirius::op::SiriusPhysicalOperatorType;
  REQUIRE(sirius::test::g_integration_env != nullptr);
  if (!sirius::test::g_integration_env->is_active()) { sirius::test::g_integration_env->resume(); }
  duckdb::Connection con(sirius::test::g_integration_env->make_connection());
  auto const data =
    (std::filesystem::path(SIRIUS_PROJECT_ROOT) / "test/cpp/integration/data/parquet").string();
  ScanSplit order_splits[]    = {{data + "/orders.parquet", 0, 100}};
  ScanSplit customer_splits[] = {{data + "/customer.parquet", 0, 100}};
  Field order_fields[]        = {{"o_custkey", DataType::int64, true}};
  Field customer_fields[]     = {{"c_custkey", DataType::int64, true},
                                 {"c_name", DataType::string, true}};
  auto const orders =
    PlanNode::scan_parquet_splits("orders", order_splits, Schema::create(order_fields).value())
      .value();
  auto const customer = PlanNode::scan_parquet_splits(
                          "customer", customer_splits, Schema::create(customer_fields).value())
                          .value();
  std::size_t key[] = {0};
  auto const plan =
    Plan::create_instance(
      WorkerSet::create("all", 1).value().at(0),
      orders.hash_join(customer, JoinType::right_semi, key, key).value().output("result").value())
      .value();

  con.BeginTransaction();
  {
    auto const body =
      lower_instance_plan(*plan.c_plan(), instance_bindings{}).spec.operators(*con.context);
    REQUIRE(body->type == T::HASH_JOIN);
    auto const& join = body->Cast<sirius::op::sirius_physical_hash_join>();
    CHECK(join.join_type == duckdb::JoinType::RIGHT_SEMI);
    // Its build rows stay and its probe rows stream through them.
    CHECK(join.kept_build_streaming());
    // The build's two columns.
    CHECK(join.types.size() == 2);
    CHECK_FALSE(join.publishes_dynamic_filters());
    // Under the planner's CONCAT and PARTITION: orders probes and customer builds.
    REQUIRE(join.children.size() == 2);
    for (auto const& side : join.children) {
      REQUIRE(side->type == T::CONCAT);
      REQUIRE(side->children[0]->type == T::PARTITION);
      REQUIRE(side->children[0]->children[0]->type == T::GPU_SCAN);
    }
    CHECK(join.children[0]->children[0]->children[0]->types.size() == 1);
    CHECK(join.children[1]->children[0]->children[0]->types.size() == 2);
  }
  con.Rollback();
}

TEST_CASE("a lowered right anti join is a RIGHT_ANTI join that keeps its build rows",
          "[plan][lower_plan]")
{
  using namespace sirius;
  using T = sirius::op::SiriusPhysicalOperatorType;
  REQUIRE(sirius::test::g_integration_env != nullptr);
  if (!sirius::test::g_integration_env->is_active()) { sirius::test::g_integration_env->resume(); }
  duckdb::Connection con(sirius::test::g_integration_env->make_connection());
  auto const data =
    (std::filesystem::path(SIRIUS_PROJECT_ROOT) / "test/cpp/integration/data/parquet").string();
  ScanSplit order_splits[]    = {{data + "/orders.parquet", 0, 100}};
  ScanSplit customer_splits[] = {{data + "/customer.parquet", 0, 100}};
  Field order_fields[]        = {{"o_custkey", DataType::int64, true}};
  Field customer_fields[]     = {{"c_custkey", DataType::int64, true},
                                 {"c_phone", DataType::string, true}};
  auto const orders =
    PlanNode::scan_parquet_splits("orders", order_splits, Schema::create(order_fields).value())
      .value();
  auto const customer = PlanNode::scan_parquet_splits(
                          "customer", customer_splits, Schema::create(customer_fields).value())
                          .value();
  std::size_t key[] = {0};
  auto const plan =
    Plan::create_instance(
      WorkerSet::create("all", 1).value().at(0),
      orders.hash_join(customer, JoinType::right_anti, key, key).value().output("result").value())
      .value();

  con.BeginTransaction();
  {
    auto const body =
      lower_instance_plan(*plan.c_plan(), instance_bindings{}).spec.operators(*con.context);
    REQUIRE(body->type == T::HASH_JOIN);
    auto const& join = body->Cast<sirius::op::sirius_physical_hash_join>();
    CHECK(join.join_type == duckdb::JoinType::RIGHT_ANTI);
    // Its build rows stay and its probe rows stream through them.
    CHECK(join.kept_build_streaming());
    // The build's two columns.
    CHECK(join.types.size() == 2);
    CHECK_FALSE(join.publishes_dynamic_filters());
    // Under the planner's CONCAT and PARTITION: orders probes and customer builds.
    REQUIRE(join.children.size() == 2);
    for (auto const& side : join.children) {
      REQUIRE(side->type == T::CONCAT);
      REQUIRE(side->children[0]->type == T::PARTITION);
      REQUIRE(side->children[0]->children[0]->type == T::GPU_SCAN);
    }
    CHECK(join.children[0]->children[0]->children[0]->types.size() == 1);
    CHECK(join.children[1]->children[0]->children[0]->types.size() == 2);
  }
  con.Rollback();
}

TEST_CASE("a lowered right outer join is a RIGHT join whose first input probes",
          "[plan][lower_plan]")
{
  using namespace sirius;
  using T = sirius::op::SiriusPhysicalOperatorType;
  REQUIRE(sirius::test::g_integration_env != nullptr);
  if (!sirius::test::g_integration_env->is_active()) { sirius::test::g_integration_env->resume(); }
  duckdb::Connection con(sirius::test::g_integration_env->make_connection());
  auto const data =
    (std::filesystem::path(SIRIUS_PROJECT_ROOT) / "test/cpp/integration/data/parquet").string();
  ScanSplit order_splits[]    = {{data + "/orders.parquet", 0, 100}};
  ScanSplit customer_splits[] = {{data + "/customer.parquet", 0, 100}};
  Field order_fields[]        = {{"o_custkey", DataType::int64, true},
                                 {"o_orderkey", DataType::int64, true}};
  Field customer_fields[]     = {{"c_custkey", DataType::int64, true}};
  auto const orders =
    PlanNode::scan_parquet_splits("orders", order_splits, Schema::create(order_fields).value())
      .value();
  auto const customer = PlanNode::scan_parquet_splits(
                          "customer", customer_splits, Schema::create(customer_fields).value())
                          .value();
  std::size_t key[] = {0};
  auto const plan =
    Plan::create_instance(
      WorkerSet::create("all", 1).value().at(0),
      orders.hash_join(customer, JoinType::right, key, key).value().output("result").value())
      .value();

  con.BeginTransaction();
  {
    auto const body =
      lower_instance_plan(*plan.c_plan(), instance_bindings{}).spec.operators(*con.context);
    REQUIRE(body->type == T::HASH_JOIN);
    auto const& join = body->Cast<sirius::op::sirius_physical_hash_join>();
    CHECK(join.join_type == duckdb::JoinType::RIGHT);
    // Only a join that returns the build's columns alone keeps its build rows. A RIGHT join may
    // stream its probe rows through a build that fits, as the planner's wrapping sets it.
    CHECK_FALSE(join.kept_build_streaming());
    CHECK(join.right_may_stream());
    CHECK_FALSE(join.build_counts().has_value());
    // The probe's two columns, then the build's.
    CHECK(join.types.size() == 3);
    CHECK_FALSE(join.publishes_dynamic_filters());
    // Under the planner's CONCAT and PARTITION: orders probes and customer builds.
    REQUIRE(join.children.size() == 2);
    for (auto const& side : join.children) {
      REQUIRE(side->type == T::CONCAT);
      REQUIRE(side->children[0]->type == T::PARTITION);
      REQUIRE(side->children[0]->children[0]->type == T::GPU_SCAN);
    }
    CHECK(join.children[0]->children[0]->children[0]->types.size() == 2);
    CHECK(join.children[1]->children[0]->children[0]->types.size() == 1);
  }
  con.Rollback();
}

TEST_CASE("a lowered count join is a RIGHT join that counts its build matches",
          "[plan][lower_plan]")
{
  using namespace sirius;
  using T = sirius::op::SiriusPhysicalOperatorType;
  REQUIRE(sirius::test::g_integration_env != nullptr);
  if (!sirius::test::g_integration_env->is_active()) { sirius::test::g_integration_env->resume(); }
  duckdb::Connection con(sirius::test::g_integration_env->make_connection());
  auto const data =
    (std::filesystem::path(SIRIUS_PROJECT_ROOT) / "test/cpp/integration/data/parquet").string();
  ScanSplit order_splits[]    = {{data + "/orders.parquet", 0, 100}};
  ScanSplit customer_splits[] = {{data + "/customer.parquet", 0, 100}};
  Field order_fields[]        = {{"o_custkey", DataType::int64, true}};
  Field customer_fields[]     = {{"c_name", DataType::string, true},
                                 {"c_custkey", DataType::int64, true}};
  auto const orders =
    PlanNode::scan_parquet_splits("orders", order_splits, Schema::create(order_fields).value())
      .value();
  auto const customer = PlanNode::scan_parquet_splits(
                          "customer", customer_splits, Schema::create(customer_fields).value())
                          .value();
  std::size_t order_key[] = {0}, customer_key[] = {1};
  auto const plan =
    Plan::create_instance(WorkerSet::create("all", 1).value().at(0),
                          orders.hash_join_count(customer, order_key, customer_key, "c_count")
                            .value()
                            .output("result")
                            .value())
      .value();

  con.BeginTransaction();
  {
    auto const body =
      lower_instance_plan(*plan.c_plan(), instance_bindings{}).spec.operators(*con.context);
    REQUIRE(body->type == T::HASH_JOIN);
    auto const& join = body->Cast<sirius::op::sirius_physical_hash_join>();
    CHECK(join.join_type == duckdb::JoinType::RIGHT);
    // It counts the pairs of the build's second column, reads no column of a probe row, and
    // counts 0 for a key without a match. It streams its probe rows, as a counting join must.
    REQUIRE(join.build_counts().has_value());
    CHECK(join.build_counts()->build_key == 1);
    CHECK_FALSE(join.build_counts()->probe_value.has_value());
    CHECK(join.build_counts()->unmatched_fill == 0);
    CHECK(join.right_may_stream());
    CHECK_FALSE(join.kept_build_streaming());
    // The build key, then the count.
    REQUIRE(join.types.size() == 2);
    CHECK(join.types[1].id() == sirius::type_id::BIGINT);
    CHECK_FALSE(join.publishes_dynamic_filters());
    // Under the planner's CONCAT and PARTITION: orders probes and customer builds.
    REQUIRE(join.children.size() == 2);
    for (auto const& side : join.children) {
      REQUIRE(side->type == T::CONCAT);
      REQUIRE(side->children[0]->type == T::PARTITION);
      REQUIRE(side->children[0]->children[0]->type == T::GPU_SCAN);
    }
    CHECK(join.children[0]->children[0]->children[0]->types.size() == 1);
    CHECK(join.children[1]->children[0]->children[0]->types.size() == 2);
  }
  con.Rollback();
}

TEST_CASE("a lowered null-aware left anti join is a MARK join under a FILTER and a PROJECTION",
          "[plan][lower_plan]")
{
  using namespace sirius;
  using T = sirius::op::SiriusPhysicalOperatorType;
  REQUIRE(sirius::test::g_integration_env != nullptr);
  if (!sirius::test::g_integration_env->is_active()) { sirius::test::g_integration_env->resume(); }
  duckdb::Connection con(sirius::test::g_integration_env->make_connection());
  auto const data =
    (std::filesystem::path(SIRIUS_PROJECT_ROOT) / "test/cpp/integration/data/parquet").string();
  ScanSplit customer_splits[] = {{data + "/customer.parquet", 0, 100}};
  ScanSplit order_splits[]    = {{data + "/orders.parquet", 0, 100}};
  Field customer_fields[]     = {{"c_custkey", DataType::int64, true},
                                 {"c_name", DataType::string, true}};
  Field order_fields[]        = {{"o_custkey", DataType::int64, true}};
  auto const customer         = PlanNode::scan_parquet_splits(
                          "customer", customer_splits, Schema::create(customer_fields).value())
                          .value();
  auto const orders =
    PlanNode::scan_parquet_splits("orders", order_splits, Schema::create(order_fields).value())
      .value();
  std::size_t key[] = {0};
  auto const plan =
    Plan::create_instance(WorkerSet::create("all", 1).value().at(0),
                          customer.hash_join(orders, JoinType::null_aware_left_anti, key, key)
                            .value()
                            .output("result")
                            .value())
      .value();

  con.BeginTransaction();
  {
    auto const body =
      lower_instance_plan(*plan.c_plan(), instance_bindings{}).spec.operators(*con.context);
    // The probe's two columns, without the mark.
    REQUIRE(body->type == T::PROJECTION);
    CHECK(body->types.size() == 2);
    // The rows whose mark is false: a NOT of the join's last column.
    REQUIRE(body->children[0]->type == T::FILTER);
    auto const& filter  = body->children[0]->Cast<sirius::op::sirius_physical_filter>();
    auto const* negated = std::get_if<sirius::ast::unary_op>(&filter.expression->v);
    REQUIRE(negated != nullptr);
    CHECK(negated->op == sirius::ast::unary_op::kind::op_not);
    auto const* mark = std::get_if<sirius::ast::reference>(&negated->child->v);
    REQUIRE(mark != nullptr);
    CHECK(mark->column_index == 2);
    REQUIRE(filter.children[0]->type == T::HASH_JOIN);
    auto const& join = filter.children[0]->Cast<sirius::op::sirius_physical_hash_join>();
    CHECK(join.join_type == duckdb::JoinType::MARK);
    // Not a correlated MARK: its NULL rule is the join's, not a group's.
    CHECK(join.delim_types.empty());
    REQUIRE(join.types.size() == 3);
    CHECK(join.types[2].id() == sirius::type_id::BOOLEAN);
    CHECK_FALSE(join.publishes_dynamic_filters());
    // Under the planner's CONCAT and PARTITION: customer probes and orders builds.
    REQUIRE(join.children.size() == 2);
    for (auto const& side : join.children) {
      REQUIRE(side->type == T::CONCAT);
      REQUIRE(side->children[0]->type == T::PARTITION);
      REQUIRE(side->children[0]->children[0]->type == T::GPU_SCAN);
    }
    CHECK(join.children[0]->children[0]->children[0]->types.size() == 2);
    CHECK(join.children[1]->children[0]->children[0]->types.size() == 1);
  }
  con.Rollback();
}

TEST_CASE("a lowered nested-loop join is a cross product, under a FILTER where it has a condition",
          "[plan][lower_plan]")
{
  using namespace sirius;
  using T = sirius::op::SiriusPhysicalOperatorType;
  REQUIRE(sirius::test::g_integration_env != nullptr);
  if (!sirius::test::g_integration_env->is_active()) { sirius::test::g_integration_env->resume(); }
  duckdb::Connection con(sirius::test::g_integration_env->make_connection());
  auto const data =
    (std::filesystem::path(SIRIUS_PROJECT_ROOT) / "test/cpp/integration/data/parquet").string();
  ScanSplit customer_splits[] = {{data + "/customer.parquet", 0, 100}};
  ScanSplit order_splits[]    = {{data + "/orders.parquet", 0, 100}};
  Field customer_fields[]     = {{"c_custkey", DataType::int64, true},
                                 {"c_name", DataType::string, true}};
  Field order_fields[]        = {{"o_custkey", DataType::int64, true}};
  auto const customer         = PlanNode::scan_parquet_splits(
                          "customer", customer_splits, Schema::create(customer_fields).value())
                          .value();
  auto const orders =
    PlanNode::scan_parquet_splits("orders", order_splits, Schema::create(order_fields).value())
      .value();
  auto const one   = WorkerSet::create("all", 1).value();
  auto const pairs = customer.nested_loop_join(orders).value();
  auto const all   = Plan::create_instance(one.at(0), pairs.output("result").value()).value();
  auto const above =
    Plan::create_instance(
      one.at(0),
      pairs
        .filter(
          pairs.column(0).value().compare(Comparison::greater, pairs.column(2).value()).value())
        .value()
        .output("result")
        .value())
      .value();

  con.BeginTransaction();
  {
    // Without a condition there is no FILTER: the join is the planner's cross product.
    auto const body =
      lower_instance_plan(*all.c_plan(), instance_bindings{}).spec.operators(*con.context);
    REQUIRE(body->type == T::NESTED_LOOP_JOIN);
    auto const& join = body->Cast<sirius::op::sirius_physical_nested_loop_join>();
    CHECK(join.join_type == duckdb::JoinType::INNER);
    CHECK(join.conditions.empty());
    // The probe's two columns, then the build's one.
    CHECK(join.types.size() == 3);
    // Under the planner's CONCAT and PARTITION: customer probes and orders builds.
    REQUIRE(join.children.size() == 2);
    for (auto const& side : join.children) {
      REQUIRE(side->type == T::CONCAT);
      REQUIRE(side->children[0]->type == T::PARTITION);
      REQUIRE(side->children[0]->children[0]->type == T::GPU_SCAN);
    }
    CHECK(join.children[0]->children[0]->children[0]->types.size() == 2);
    CHECK(join.children[1]->children[0]->children[0]->types.size() == 1);

    // The condition is the filter node above the join: a FILTER over the pairs' columns.
    auto const kept =
      lower_instance_plan(*above.c_plan(), instance_bindings{}).spec.operators(*con.context);
    REQUIRE(kept->type == T::FILTER);
    auto const& filter   = kept->Cast<sirius::op::sirius_physical_filter>();
    auto const* compared = std::get_if<sirius::ast::comparison>(&filter.expression->v);
    REQUIRE(compared != nullptr);
    CHECK(compared->op == sirius::comparison_type::gt);
    auto const* left  = std::get_if<sirius::ast::reference>(&compared->left->v);
    auto const* right = std::get_if<sirius::ast::reference>(&compared->right->v);
    REQUIRE(left != nullptr);
    REQUIRE(right != nullptr);
    CHECK(left->column_index == 0);
    CHECK(right->column_index == 2);
    REQUIRE(filter.children[0]->type == T::NESTED_LOOP_JOIN);
    CHECK(
      filter.children[0]->Cast<sirius::op::sirius_physical_nested_loop_join>().conditions.empty());
  }
  con.Rollback();
}

TEST_CASE("a lowered runtime filter needs its scan under the probe input of its join",
          "[plan][lower_plan]")
{
  using namespace sirius;
  using T = sirius::op::SiriusPhysicalOperatorType;
  REQUIRE(sirius::test::g_integration_env != nullptr);
  if (!sirius::test::g_integration_env->is_active()) { sirius::test::g_integration_env->resume(); }
  duckdb::Connection con(sirius::test::g_integration_env->make_connection());
  auto const data =
    (std::filesystem::path(SIRIUS_PROJECT_ROOT) / "test/cpp/integration/data/parquet").string();
  ScanSplit line_splits[]  = {{data + "/lineitem.parquet", 0, 100}};
  ScanSplit order_splits[] = {{data + "/orders.parquet", 0, 100}};
  Field line_fields[]      = {{"l_orderkey", DataType::int64, true},
                              {"l_shipmode", DataType::string, true},
                              {"l_discount", DataType::float64, true}};
  Field order_fields[]     = {{"o_orderkey", DataType::int64, true},
                              {"o_clerk", DataType::string, true},
                              {"o_totalprice", DataType::float64, true}};
  auto const lines         = [&](std::span<const RuntimeFilter> filters) {
    return PlanNode::scan_parquet_splits(
             "lineitem", line_splits, Schema::create(line_fields).value(), filters)
      .value();
  };
  auto const orders = [&](std::span<const RuntimeFilter> filters) {
    return PlanNode::scan_parquet_splits(
             "orders", order_splits, Schema::create(order_fields).value(), filters)
      .value();
  };
  auto const one   = WorkerSet::create("all", 1).value();
  auto const root  = WorkerSet::create("root", 1).value();
  auto const whole = [&](const PlanNode& body) {
    return Plan::create_instance(one.at(0), body.output("result").value()).value();
  };
  instance_bindings bindings;
  bindings.worker_ranks = {{"all", {0}}, {"root", {0}}};
  // The operators are built, and a filter refused, when the fragment is.
  auto const build = [&](const sirius::plan::lowered_instance& lowered) {
    return lowered.spec.operators(*con.context);
  };
  auto const refused = [&](const Plan& plan, const std::string& message) {
    auto const lowered = lower_instance_plan(*plan.c_plan(), bindings);
    CHECK_THROWS_AS(build(lowered), sirius::invalid_input_exception);
    CHECK_THROWS_WITH(build(lowered), ContainsSubstring(message));
  };
  std::size_t key[]        = {0};
  std::size_t text_key[]   = {1};
  std::size_t number_key[] = {2};
  // The scan end of a filter states that it waits for the build input; the join end states none.
  RuntimeFilter on_key[]    = {{7, 0, FilterWait::build}};
  RuntimeFilter on_text[]   = {{7, 1, FilterWait::build}};
  RuntimeFilter on_number[] = {{7, 2, FilterWait::build}};
  RuntimeFilter never[]     = {{7, 0, FilterWait::never}};
  RuntimeFilter built[]     = {{7, 0}};

  con.BeginTransaction();
  // The scan under the join's probe input applies the filter the join builds.
  auto const body = build(lower_instance_plan(
    *whole(lines(on_key)
             .hash_join(orders({}), JoinType::left_semi, key, key, {.filters = built})
             .value())
       .c_plan(),
    bindings));
  REQUIRE(body->type == T::HASH_JOIN);
  CHECK(body->Cast<sirius::op::sirius_physical_hash_join>().publishes_dynamic_filters());
  CHECK(body->children[0]->children[0]->children[0]->type == T::DYNAMIC_FILTER);
  // The scan makes no task before the join's build input is complete, and sends the task
  // creator on to that input meanwhile.
  auto& scan = *body->children[0]->children[0]->children[0]->children[0];
  REQUIRE(scan.type == T::GPU_SCAN);
  auto const waiting = scan.get_next_task_hint();
  REQUIRE(waiting.has_value());
  CHECK(waiting->hint == sirius::op::TaskCreationHint::WAITING_FOR_INPUT_DATA);
  CHECK(waiting->producer == body->children[1].get());
  CHECK(scan.get_next_task_input_data() == nullptr);
  body->children[1]->finalize_operator();
  auto const ready = scan.get_next_task_hint();
  REQUIRE(ready.has_value());
  CHECK(ready->hint == sirius::op::TaskCreationHint::READY);
  // A scan that states FilterWait::never is under the endpoint as well and waits for nothing:
  // it is the engine's scan, ready before the join's build input is complete.
  auto const eager = build(lower_instance_plan(
    *whole(lines(never)
             .hash_join(orders({}), JoinType::left_semi, key, key, {.filters = built})
             .value())
       .c_plan(),
    bindings));
  REQUIRE(eager->type == T::HASH_JOIN);
  CHECK(eager->Cast<sirius::op::sirius_physical_hash_join>().publishes_dynamic_filters());
  REQUIRE(eager->children[0]->children[0]->children[0]->type == T::DYNAMIC_FILTER);
  auto& eager_scan = *eager->children[0]->children[0]->children[0]->children[0];
  REQUIRE(eager_scan.type == T::GPU_SCAN);
  auto const at_once = eager_scan.get_next_task_hint();
  REQUIRE(at_once.has_value());
  CHECK(at_once->hint == sirius::op::TaskCreationHint::READY);
  // A join without a filter publishes none, and its scan has no endpoint.
  auto const plain = build(lower_instance_plan(
    *whole(lines({}).hash_join(orders({}), JoinType::inner, key, key).value()).c_plan(), bindings));
  CHECK_FALSE(plain->Cast<sirius::op::sirius_physical_hash_join>().publishes_dynamic_filters());
  CHECK(plain->children[0]->children[0]->children[0]->type == T::GPU_SCAN);

  // No join builds the filter the scan applies.
  refused(whole(lines(on_key)), "a scan applies runtime filter 7");
  refused(whole(lines(on_key).hash_join(orders({}), JoinType::inner, key, key).value()),
          "a scan applies runtime filter 7");
  // The join builds a filter that no scan applies, or one under its build input.
  refused(
    whole(lines({}).hash_join(orders({}), JoinType::inner, key, key, {.filters = built}).value()),
    "a hash join builds runtime filter 7");
  refused(
    whole(
      lines({}).hash_join(orders(on_key), JoinType::inner, key, key, {.filters = built}).value()),
    "a hash join builds runtime filter 7");
  // A Float64 key has no filter, and a filter is applied to a column of its key's type.
  refused(
    whole(lines(on_number)
            .hash_join(orders({}), JoinType::inner, number_key, number_key, {.filters = built})
            .value()),
    "Int64, Int32, Date32 and String keys");
  refused(
    whole(
      lines(on_text).hash_join(orders({}), JoinType::inner, key, key, {.filters = built}).value()),
    "a scan column whose type is not that of key 'o_orderkey'");
  CHECK_NOTHROW(build(lower_instance_plan(
    *whole(lines(on_text)
             .hash_join(orders({}), JoinType::inner, text_key, text_key, {.filters = built})
             .value())
       .c_plan(),
    bindings)));

  con.Rollback();

  // S1 sends the lines its scan filters to S2, whose join probes with them. An exchange source
  // is built by its fragment, which declares it.
  auto const sender = [&](std::span<const RuntimeFilter> filters, const WorkerSet& to) {
    return Plan::create_instance(one.at(0),
                                 lines(filters).exchange_sink(1, Exchange::gather(to)).value())
      .value();
  };
  auto const receiver = [&](std::span<const RuntimeFilter> filters, std::uint32_t exchange) {
    return Plan::create_instance(
             root.at(0),
             PlanNode::exchange_source(exchange, lines({}).schema(), Exchange::gather(root), one)
               .value()
               .hash_join(orders({}), JoinType::left_semi, key, key, {.filters = filters})
               .value()
               .output("result")
               .value())
      .value();
  };
  auto sirius_ctx = con.context->registered_state->Get<duckdb::SiriusContext>("sirius_state");
  loopback_workers ranks(
    2, *sirius_ctx->get_memory_manager().get_memory_space(cucascade::memory::Tier::GPU, 0));
  bindings.worker_ranks["away"] = {1};
  bindings.service              = ranks.all[0].service;
  bindings.query                = 21;
  /// Builds the two stages as one fragment of rank 0, whose operators @p check sees.
  auto const build_both =
    [&](const Plan& s1,
        const Plan& s2,
        const std::function<void(sirius::op::sirius_physical_operator&)>& check = {}) {
      const sirius_plan* stages[] = {s1.c_plan(), s2.c_plan()};
      build_stages(con, bindings, stages, check);
    };
  // An id names a filter of one stage: the join of S2 builds no filter for the scan of S1.
  CHECK_THROWS_WITH(build_both(sender(on_key, root), receiver(built, 1)),
                    ContainsSubstring("a scan applies runtime filter 7"));

  // With FilterScope::query at both ends the id names a filter of the query, and the
  // join of S2 builds it for the scan of S1.
  RuntimeFilter of_query[]       = {{7, 0, FilterWait::build, FilterScope::query}};
  RuntimeFilter built_of_query[] = {{7, 0, FilterWait::never, FilterScope::query}};
  build_both(sender(of_query, root), receiver(built_of_query, 1), [](auto& body) {
    REQUIRE(body.type == T::HASH_JOIN);
    CHECK(body.template Cast<sirius::op::sirius_physical_hash_join>().publishes_dynamic_filters());
    // Under the join's probe CONCAT and PARTITION: the source of exchange 1, S1's sink under
    // it, and the endpoint over S1's scan.
    auto& source = *body.children[0]->children[0]->children[0];
    REQUIRE(source.type == T::EXCHANGE_SOURCE);
    REQUIRE(source.children[0]->type == T::EXCHANGE_SINK);
    auto& endpoint = *source.children[0]->children[0];
    REQUIRE(endpoint.type == T::DYNAMIC_FILTER);
    auto& scan = *endpoint.children[0];
    REQUIRE(scan.type == T::GPU_SCAN);
    // S1's scan sends nothing before the build input of S2's join is complete.
    auto const waiting = scan.get_next_task_hint();
    REQUIRE(waiting.has_value());
    CHECK(waiting->hint == sirius::op::TaskCreationHint::WAITING_FOR_INPUT_DATA);
    CHECK(waiting->producer == body.children[1].get());
    body.children[1]->finalize_operator();
    auto const ready = scan.get_next_task_hint();
    REQUIRE(ready.has_value());
    CHECK(ready->hint == sirius::op::TaskCreationHint::READY);
  });
  // The two ends name the same filter only if both say that it is one of the query.
  CHECK_THROWS_WITH(build_both(sender(of_query, root), receiver(built, 1)),
                    ContainsSubstring("a hash join builds runtime filter 7"));
  CHECK_THROWS_WITH(build_both(sender(on_key, root), receiver(built_of_query, 1)),
                    ContainsSubstring("a scan applies runtime filter 7"));
  CHECK_THROWS_WITH(build_both(sender(of_query, root), receiver({}, 1)),
                    ContainsSubstring("a scan applies runtime filter 7 of the query"));
  // S1 sends to another rank, and S2 reads exchange 2, which only other ranks send on: S1's sink
  // is under that source only to run, and its filter is not one of S2's probe input.
  auto const away = WorkerSet::create("away", 1).value();
  CHECK_THROWS_WITH(
    build_both(sender(of_query, away), receiver(built_of_query, 2)),
    ContainsSubstring("runtime filter 7 crosses exchange 1, which no stage of this worker reads"));
  // The bindings were declared before the ranks: their service must not outlive its fabric.
  bindings.service.reset();
}

TEST_CASE("a lowered join that states a merge merges its runtime filters across its stage",
          "[plan][lower_plan]")
{
  using namespace sirius;
  using T = sirius::op::SiriusPhysicalOperatorType;
  REQUIRE(sirius::test::g_integration_env != nullptr);
  if (!sirius::test::g_integration_env->is_active()) { sirius::test::g_integration_env->resume(); }
  duckdb::Connection con(sirius::test::g_integration_env->make_connection());
  auto const data =
    (std::filesystem::path(SIRIUS_PROJECT_ROOT) / "test/cpp/integration/data/parquet").string();
  ScanSplit line_splits[]  = {{data + "/lineitem.parquet", 0, 100}};
  ScanSplit order_splits[] = {{data + "/orders.parquet", 0, 100}};
  Field line_fields[]      = {{"l_orderkey", DataType::int64, true}};
  Field order_fields[]     = {{"o_orderkey", DataType::int64, true}};
  auto const line_columns  = Schema::create(line_fields).value();
  auto const order_columns = Schema::create(order_fields).value();
  auto const scans         = WorkerSet::create("scans", 2).value();
  auto const joins         = WorkerSet::create("joins", 2).value();
  auto const one           = WorkerSet::create("one", 1).value();
  auto const away          = WorkerSet::create("away", 1).value();
  auto const root          = WorkerSet::create("root", 1).value();
  std::size_t key[]        = {0};
  // The scans wait for the build inputs; the joins state the filters they build.
  RuntimeFilter of_query[]           = {{7, 0, FilterWait::build, FilterScope::query}};
  RuntimeFilter both[]               = {{7, 0, FilterWait::build, FilterScope::query},
                                        {8, 0, FilterWait::build, FilterScope::query}};
  RuntimeFilter built_of_query[]     = {{7, 0, FilterWait::never, FilterScope::query}};
  RuntimeFilter second[]             = {{8, 0, FilterWait::never, FilterScope::query}};
  constexpr std::uint64_t build_rows = 1'000'000;

  // The stages of rank 0 of two. S1 scans lineitem under the filter and S2 scans orders, each
  // hashed on the order key to the two joins. S3 joins what the two exchanges bring: orders
  // builds, so a worker's filter holds its share of the order keys only.
  auto const lines_under = [&](std::span<const RuntimeFilter> filters) {
    return Plan::create_instance(
             scans.at(0),
             PlanNode::scan_parquet_splits("lineitem", line_splits, line_columns, filters)
               .value()
               .exchange_sink(1, Exchange::hash({0}, joins))
               .value())
      .value();
  };
  auto const orders_to = [&](const WorkerSet& to) {
    return Plan::create_instance(
             scans.at(0),
             PlanNode::scan_parquet_splits("orders", order_splits, order_columns)
               .value()
               .exchange_sink(2, Exchange::hash({0}, to))
               .value())
      .value();
  };
  auto const merged_join = [&](std::uint32_t build_exchange, FilterMerge merge) {
    return PlanNode::exchange_source(1, line_columns, Exchange::hash({0}, joins), scans)
      .value()
      .hash_join(
        PlanNode::exchange_source(build_exchange, order_columns, Exchange::hash({0}, joins), scans)
          .value(),
        JoinType::left_semi,
        key,
        key,
        {.filters = built_of_query, .merge = merge})
      .value();
  };
  auto const join_stage = [&](const WorkerSet& workers, const PlanNode& body) {
    return Plan::create_instance(workers.at(0),
                                 body.exchange_sink(3, Exchange::gather(root)).value())
      .value();
  };
  auto const s1 = lines_under(of_query);
  auto const s2 = orders_to(joins);
  auto const s3 = join_stage(joins, merged_join(2, {40, build_rows}));

  auto sirius_ctx = con.context->registered_state->Get<duckdb::SiriusContext>("sirius_state");
  loopback_workers ranks(
    2, *sirius_ctx->get_memory_manager().get_memory_space(cucascade::memory::Tier::GPU, 0));
  instance_bindings bindings;
  bindings.worker_ranks = {{"scans", {0, 1}}, {"joins", {0, 1}}, {"away", {1}}, {"root", {0}}};
  bindings.service      = ranks.all[0].service;
  bindings.query        = 40;
  auto const build =
    [&](const Plan& lines,
        const Plan& orders,
        const Plan& join,
        const std::function<void(sirius::op::sirius_physical_operator&)>& check = {}) {
      const sirius_plan* stages[] = {lines.c_plan(), orders.c_plan(), join.c_plan()};
      build_stages(con, bindings, stages, check);
    };

  build(s1, s2, s3, [&](auto& body) {
    REQUIRE(body.type == T::HASH_JOIN);
    auto& join          = body.template Cast<sirius::op::sirius_physical_hash_join>();
    auto const& filters = join.dynamic_filter_plan();
    REQUIRE(filters.cross_worker_merge());
    // Blooms of one size on every worker: for the stated build rows, within the budget.
    CHECK(filters.policy().fixed_bloom_keys ==
          sirius::planner::merged_bloom_keys(
            build_rows, filters.max_bloom_bytes_per_gpu(), 2, filters.admitted_keys().size()));
    // The publication closes when the build input is complete, not when the join is: the other
    // worker's merge waits for this worker's part.
    auto const& targets = filters.probe_targets();
    REQUIRE_FALSE(targets.empty());
    for (auto const& target : targets) {
      target.filter_set->freeze_registration();
      REQUIRE_FALSE(target.filter_set->snapshot().terminal());
    }
    join.children.at(1)->finalize_operator();
    CHECK(std::ranges::all_of(
      targets, [](auto const& target) { return target.filter_set->snapshot().terminal(); }));
  });

  // The merge's numbers are streams of the query: no exchange's, no other merge's, below 2^20.
  auto const refused = [&](const Plan& lines, const Plan& join, const std::string& message) {
    const sirius_plan* stages[] = {lines.c_plan(), s2.c_plan(), join.c_plan()};
    CHECK_THROWS_WITH(sirius::plan::lower_worker_plans(stages, bindings),
                      ContainsSubstring(message));
  };
  refused(s1,
          join_stage(joins, merged_join(2, {1, build_rows})),
          "exchange number 1, which a stage of the worker reads or sends on");
  refused(s1,
          join_stage(joins, merged_join(2, {3, build_rows})),
          "exchange number 3, which a stage of the worker reads or sends on");
  refused(s1, join_stage(joins, merged_join(2, {1U << 20, build_rows})), "exchange number 1048576");
  refused(
    lines_under(both),
    join_stage(
      joins,
      merged_join(2, {40, build_rows})
        .hash_join(PlanNode::scan_parquet_splits("orders", order_splits, order_columns).value(),
                   JoinType::left_semi,
                   key,
                   key,
                   {.filters = second, .merge = FilterMerge{40, build_rows}})
        .value()),
    "exchange number 40, which another merge takes");

  // The merge waits for every rank of the exchange, so the join's stage has a worker on each.
  CHECK_THROWS_WITH(
    build(s1, s2, join_stage(one, merged_join(2, {40, build_rows}))),
    ContainsSubstring("across the 1 worker(s) of its stage, and the exchange has 2 rank(s)"));
  // S2 sends to another rank only and the join's build input reads exchange 5, which only other
  // ranks send on: S2's sink is under that source to run, and would keep the build input open.
  CHECK_THROWS_WITH(
    build(s1, orders_to(away), join_stage(joins, merged_join(5, {40, build_rows}))),
    ContainsSubstring("under its build input, a stage that no stage of this worker reads"));
  // A Bloom budget of 256 KiB holds 3 Blooms of under 2^16 keys, the smallest.
  auto& params      = sirius_ctx->get_config().get_operator_params();
  auto const before = std::exchange(params.scan_task_batch_size, 65536);
  CHECK_THROWS_WITH(build(s1, s2, s3), ContainsSubstring("the Bloom budget of a GPU"));
  params.scan_task_batch_size = before;

  bindings.service.reset();
}

TEST_CASE("exchange sources that share an exchange lower to one source under a CTE and its scans",
          "[plan][lower_plan]")
{
  using namespace sirius;
  using T = sirius::op::SiriusPhysicalOperatorType;
  REQUIRE(sirius::test::g_integration_env != nullptr);
  if (!sirius::test::g_integration_env->is_active()) { sirius::test::g_integration_env->resume(); }
  duckdb::Connection con(sirius::test::g_integration_env->make_connection());
  auto const data =
    (std::filesystem::path(SIRIUS_PROJECT_ROOT) / "test/cpp/integration/data/parquet").string();
  ScanSplit line_splits[]        = {{data + "/lineitem.parquet", 0, 100}};
  ScanSplit order_splits[]       = {{data + "/orders.parquet", 0, 100}};
  Field line_fields[]            = {{"l_orderkey", DataType::int64, true}};
  Field order_fields[]           = {{"o_orderkey", DataType::int64, true}};
  Field date_fields[]            = {{"l_shipdate", DataType::date32, true}};
  auto const line_columns        = Schema::create(line_fields).value();
  auto const order_columns       = Schema::create(order_fields).value();
  auto const all                 = WorkerSet::create("all", 1).value();
  auto const away                = WorkerSet::create("away", 1).value();
  std::size_t key[]              = {0};
  RuntimeFilter of_query[]       = {{7, 0, FilterWait::build, FilterScope::query}};
  RuntimeFilter built_of_query[] = {{7, 0, FilterWait::never, FilterScope::query}};

  // The stages of the one rank. S1 scans lineitem and hashes it on the order key through
  // exchange 1. S2 reads exchange 1 for its distinct keys, which it sends on exchange 2. S3
  // reads exchange 1 again and keeps the rows with a key of exchange 2.
  auto const lines = [&](std::span<const RuntimeFilter> filters) {
    return PlanNode::scan_parquet_splits("lineitem", line_splits, line_columns, filters).value();
  };
  auto const sender = [&](const PlanNode& body) {
    return Plan::create_instance(all.at(0), body.exchange_sink(1, Exchange::hash({0}, all)).value())
      .value();
  };
  auto const read = [&](bool shared, const Schema& columns) {
    return PlanNode::exchange_source(
             1,
             columns,
             (shared ? Exchange::hash({0}, all).shared() : Exchange::hash({0}, all)),
             all)
      .value();
  };
  auto const distinct = [&](const PlanNode& rows) {
    return Plan::create_instance(all.at(0),
                                 rows.aggregate(AggregatePhase::single, key, {})
                                   .value()
                                   .exchange_sink(2, Exchange::hash({0}, all))
                                   .value())
      .value();
  };
  auto const kept = [&](const PlanNode& rows, std::span<const RuntimeFilter> filters) {
    return Plan::create_instance(
             all.at(0),
             rows
               .hash_join(
                 PlanNode::exchange_source(2, line_columns, Exchange::hash({0}, all), all).value(),
                 JoinType::left_semi,
                 key,
                 key,
                 {.filters = filters})
               .value()
               .output("result")
               .value())
      .value();
  };
  auto const s1 = sender(lines({}));
  auto const s2 = distinct(read(true, line_columns));
  auto const s3 = kept(read(true, line_columns), {});

  auto sirius_ctx = con.context->registered_state->Get<duckdb::SiriusContext>("sirius_state");
  loopback_workers ranks(
    2, *sirius_ctx->get_memory_manager().get_memory_space(cucascade::memory::Tier::GPU, 0));
  instance_bindings bindings;
  bindings.worker_ranks = {{"all", {0}}, {"away", {1}}};
  bindings.service      = ranks.all[0].service;
  bindings.query        = 50;
  auto const build =
    [&](std::vector<const sirius_plan*> stages,
        const std::function<void(sirius::op::sirius_physical_operator&)>& check = {}) {
      build_stages(con, bindings, stages, check);
    };
  /// The operators of @p type in @p root and under it.
  std::function<std::size_t(const sirius::op::sirius_physical_operator&, T)> count_of =
    [&](const sirius::op::sirius_physical_operator& root, T type) {
      std::size_t count = root.type == type ? 1 : 0;
      for (auto const& child : root.children) {
        count += count_of(*child, type);
      }
      return count;
    };

  build({s1.c_plan(), s2.c_plan(), s3.c_plan()}, [&](auto& body) {
    // The CTE is the top of the worker's tree. Its definition is the one source of exchange 1,
    // with S1's sink under it, and its consumer is S3's join.
    REQUIRE(body.type == T::CTE);
    auto& cte = body.template Cast<sirius::op::sirius_physical_cte>();
    CHECK(cte.table_index == 1);
    REQUIRE(cte.children.size() == 2);
    REQUIRE(cte.children[0]->type == T::EXCHANGE_SOURCE);
    REQUIRE(cte.children[0]->children.size() == 1);
    CHECK(cte.children[0]->children[0]->type == T::EXCHANGE_SINK);
    CHECK(cte.children[0]->children[0]->children[0]->type == T::GPU_SCAN);
    auto& join = *cte.children[1];
    REQUIRE(join.type == T::HASH_JOIN);
    CHECK(cte.types == join.types);
    // S3's read is under the join's probe CONCAT and PARTITION. S2's is under the HASH_GROUP_BY
    // of its distinct keys, behind the source of exchange 2 on the build side.
    auto& probe = *join.children[0]->children[0]->children[0];
    CHECK(probe.type == T::CTE_SCAN);
    auto& source = *join.children[1]->children[0]->children[0];
    REQUIRE(source.type == T::EXCHANGE_SOURCE);
    REQUIRE(source.children[0]->type == T::EXCHANGE_SINK);
    auto& merge = *source.children[0]->children[0];
    REQUIRE(merge.type == T::MERGE_GROUP_BY);
    REQUIRE(merge.children[0]->type == T::PARTITION);
    auto& group = *merge.children[0]->children[0];
    REQUIRE(group.type == T::HASH_GROUP_BY);
    auto& keys = *group.children[0];
    CHECK(keys.type == T::CTE_SCAN);
    // The build input is lowered first, so its scan is the first the CTE feeds.
    REQUIRE(cte.cte_scans.size() == 2);
    CHECK(&cte.cte_scans[0].get() == &keys);
    CHECK(&cte.cte_scans[1].get() == &probe);
    // The rows are scanned and received one time.
    CHECK(count_of(body, T::GPU_SCAN) == 1);
    CHECK(count_of(body, T::CTE_SCAN) == 2);
    CHECK(count_of(body, T::EXCHANGE_SOURCE) == 2);
  });

  // Every source of an exchange that more than one reads says so, with the same columns, and a
  // source that says so is not the only one.
  auto const refused = [&](std::vector<const sirius_plan*> stages, const std::string& message) {
    CHECK_THROWS_AS(sirius::plan::lower_worker_plans(stages, bindings),
                    sirius::invalid_input_exception);
    CHECK_THROWS_WITH(sirius::plan::lower_worker_plans(stages, bindings),
                      ContainsSubstring(message));
  };
  auto const unmarked = distinct(read(false, line_columns));
  refused({s1.c_plan(), unmarked.c_plan(), s3.c_plan()},
          "exchange 1 is read by 2 exchange sources of the worker, and not every one states it "
          "shared");
  refused({s1.c_plan(), unmarked.c_plan(), kept(read(false, line_columns), {}).c_plan()},
          "two stages of the worker read exchange 1");
  refused({s1.c_plan(), s3.c_plan()},
          "exchange 1 is stated shared, and one exchange source of the worker's stages reads it");
  CHECK_THROWS_WITH(
    lower_instance_plan(*s3.c_plan(), bindings),
    ContainsSubstring("exchange 1 is stated shared, and one exchange source of the worker's "
                      "stages reads it"));
  auto const dates = Plan::create_instance(all.at(0),
                                           read(true, Schema::create(date_fields).value())
                                             .exchange_sink(2, Exchange::hash({0}, all))
                                             .value())
                       .value();
  refused({s1.c_plan(), dates.c_plan(), s3.c_plan()},
          "the exchange sources of exchange 1, which is stated shared, do not have the same "
          "column types and number of senders");

  // When the fragment is built: a runtime filter of the query does not cross a shared
  // exchange, since the scan would drop the rows for S2 as well.
  CHECK_THROWS_WITH(
    build({sender(lines(of_query)).c_plan(),
           s2.c_plan(),
           kept(read(true, line_columns), built_of_query).c_plan()}),
    ContainsSubstring(
      "runtime filter 7 of the query crosses exchange 1, which more than one exchange source "
      "reads"));
  // The stage that sends on the exchange is not one of its readers.
  CHECK_THROWS_WITH(build({sender(read(true, line_columns)).c_plan(), s3.c_plan()}),
                    ContainsSubstring("the stage that sends on exchange 1 reads it"));
  // S0 sends to another rank only, and S1 reads exchange 5, which only other ranks send on:
  // S0's sink would go under that source, and so under the shared one.
  auto const s0 =
    Plan::create_instance(all.at(0),
                          PlanNode::scan_parquet_splits("orders", order_splits, order_columns)
                            .value()
                            .exchange_sink(9, Exchange::gather(away))
                            .value())
      .value();
  auto const fed = sender(
    lines({})
      .hash_join(PlanNode::exchange_source(5, order_columns, Exchange::gather(all), away).value(),
                 JoinType::left_semi,
                 key,
                 key)
      .value());
  CHECK_THROWS_WITH(
    build({s0.c_plan(), fed.c_plan(), s2.c_plan(), s3.c_plan()}),
    ContainsSubstring("under exchange 1, which more than one exchange source reads, is a stage "
                      "that no stage of this worker reads"));

  bindings.service.reset();
}

// One connection per member, as the fragments of one query on a worker have: a connection runs
// one execution window at a time.

TEST_CASE("a worker's fragment is a query group of one, which ends the query on its exchange",
          "[plan][lower_plan][query_group]")
{
  group_world world(1);
  instance_bindings bindings = world.bindings(0, 31);
  bindings.group             = group_membership{next_group_id(), {}};
  auto const s1 = leaf_stage({{lineitem(), 0, std::filesystem::file_size(lineitem())}});
  auto const s2 = merge_stage();
  const sirius_plan* stages[] = {s1.c_plan(), s2.c_plan()};

  // Whatever number of members the host states, the worker's one fragment is the group.
  bindings.group->options.expected_members = 4;
  auto lowered                             = sirius::plan::lower_worker_plans(stages, bindings);
  REQUIRE(lowered.spec.group.has_value());
  CHECK(lowered.spec.group->id == bindings.group->id);
  CHECK(lowered.spec.group->options.expected_members == 1);
  auto alone = bindings;
  alone.group.reset();
  CHECK_THROWS_WITH(sirius::plan::lower_worker_plans(stages, alone),
                    ContainsSubstring("need a query group"));

  member one(std::move(lowered.spec));
  CHECK_FALSE(world.service(0).has_retired(bindings.query));
  one.fragment->start();
  REQUIRE(world.outcome(one, 0, bindings.query) == fragment_outcome::completed);
  // The group ended with its one member, and ended the query on the exchange the fragment used.
  CHECK(world.runtime->query_groups().live_groups() == 0);
  CHECK(world.runtime->admission_counts().active_queries == 0);
  CHECK(world.service(0).has_retired(bindings.query));
  auto result = one.fragment->take_result();
  REQUIRE_FALSE(result->HasError());
  CHECK(counts(*result) == world.expected);

  // Its id has ended: a second fragment of the worker is refused.
  bindings.query = 32;
  member late(sirius::plan::lower_worker_plans(stages, bindings).spec);
  CHECK_THROWS_WITH(late.fragment->start(), ContainsSubstring("has ended"));
}

TEST_CASE("two stages of a query group run under one permit, the reader started first",
          "[plan][lower_plan][query_group]")
{
  group_world world(1);
  // One permit: admitted on its own, the reader would keep the sender out for ever.
  REQUIRE(world.runtime->get_config().max_concurrent_queries() == 1);
  instance_bindings bindings = world.bindings(0, 33);
  bindings.group             = group_membership{next_group_id(), {2, 0ms}};
  auto const s1 = leaf_stage({{lineitem(), 0, std::filesystem::file_size(lineitem())}});
  auto const s2 = merge_stage();
  CHECK_THROWS_WITH(lower_instance_plan(*s2.c_plan(), bindings),
                    ContainsSubstring("expects 2 members and states no timeout"));
  bindings.group->options.timeout = 60s;

  // The reader is built first, so its source is attached before the first batch arrives.
  member reader(lower_instance_plan(*s2.c_plan(), bindings).spec);
  member sender(lower_instance_plan(*s1.c_plan(), bindings).spec);
  reader.fragment->start();
  REQUIRE(await([&] { return world.runtime->admission_counts().active_queries == 1; }));
  sender.fragment->start();
  CHECK(world.outcome(sender, 0, bindings.query) == fragment_outcome::completed);
  REQUIRE(world.outcome(reader, 0, bindings.query) == fragment_outcome::completed);
  CHECK(world.runtime->query_groups().live_groups() == 0);
  CHECK(world.runtime->admission_counts().active_queries == 0);
  // Both members named the query; the group ended it once, after the last of them.
  CHECK(world.service(0).has_retired(bindings.query));
  auto result = reader.fragment->take_result();
  REQUIRE_FALSE(result->HasError());
  CHECK(counts(*result) == world.expected);
}

TEST_CASE("a fragment of a logical plan and one of operators run in one query group",
          "[plan][lower_plan][query_group]")
{
  group_world world(1);
  instance_bindings bindings = world.bindings(0, 34);
  bindings.group             = group_membership{next_group_id(), {2, 60s}};

  sirius::exec::fragment_spec receive;
  receive.plan_source     = sirius::test::sql_plan_source("SELECT * FROM sirius_stream_source(0)");
  receive.inputs[0].names = {"l_returnflag", "cnt"};
  receive.inputs[0].types = sirius::from_duckdb_vec(
    duckdb::vector<duckdb::LogicalType>{duckdb::LogicalType::VARCHAR, duckdb::LogicalType::BIGINT});
  receive.inputs[0].exchange = sirius::exec::exchange_input{3, 1};
  receive.edges              = sirius::exec::exchange_edges{bindings.service, bindings.query};
  receive.group              = bindings.group;
  auto const s1 = leaf_stage({{lineitem(), 0, std::filesystem::file_size(lineitem())}});

  member reader(std::move(receive));
  member sender(lower_instance_plan(*s1.c_plan(), bindings).spec);
  reader.fragment->start();
  sender.fragment->start();
  CHECK(world.outcome(sender, 0, bindings.query) == fragment_outcome::completed);
  REQUIRE(world.outcome(reader, 0, bindings.query) == fragment_outcome::completed);
  CHECK(world.runtime->query_groups().live_groups() == 0);
  CHECK(world.service(0).has_retired(bindings.query));
  auto result = reader.fragment->take_result();
  REQUIRE_FALSE(result->HasError());
  // The sender's states, one row per key: the leaf scanned the file as one split.
  CHECK(counts(*result) == world.expected);
}

TEST_CASE("a cancel at a normal end stops the members of a group that wait for their input",
          "[plan][lower_plan][query_group]")
{
  group_world world(2);
  instance_bindings bindings = world.bindings(0, 35);
  bindings.group             = group_membership{next_group_id(), {2, 60s}};
  auto const peer            = world.listen(1, bindings.query);

  // Two readers, and no sender: each waits on its exchange.
  member first(lower_instance_plan(*merge_stage(3).c_plan(), bindings).spec);
  member second(lower_instance_plan(*merge_stage(4).c_plan(), bindings).spec);
  first.fragment->start();
  second.fragment->start();
  REQUIRE(await([&] { return world.runtime->admission_counts().active_queries == 1; }));
  std::this_thread::sleep_for(200ms);

  world.runtime->query_groups().cancel(
    bindings.group->id,
    std::make_exception_ptr(sirius::invalid_input_exception("QUERY_FINISHED")),
    true);
  CHECK(world.outcome(first, 0, bindings.query) == fragment_outcome::cancelled);
  CHECK(world.outcome(second, 0, bindings.query) == fragment_outcome::cancelled);
  CHECK(world.runtime->query_groups().live_groups() == 0);
  CHECK(world.runtime->admission_counts().active_queries == 0);
  CHECK(world.service(0).has_retired(bindings.query));
  // The query had what it needed: the other worker hears no failure.
  std::this_thread::sleep_for(200ms);
  CHECK_FALSE(peer->failed());
}

TEST_CASE("the deadline of a group fails a member that never gets its input",
          "[plan][lower_plan][query_group]")
{
  group_world world(2);
  instance_bindings bindings = world.bindings(0, 36);
  bindings.group             = group_membership{next_group_id(), {2, 300ms}};
  auto const peer            = world.listen(1, bindings.query);

  member reader(lower_instance_plan(*merge_stage().c_plan(), bindings).spec);
  reader.fragment->start();
  CHECK_THROWS_WITH(world.outcome(reader, 0, bindings.query),
                    ContainsSubstring("reached its deadline of 300 ms"));
  // Stopped, so the group does not wait for its second member.
  CHECK(world.runtime->query_groups().live_groups() == 0);
  CHECK(world.runtime->admission_counts().active_queries == 0);
  CHECK(world.service(0).has_retired(bindings.query));
  // A failure, which the other worker hears.
  CHECK(await([&] { return peer->failed(); }));
}

TEST_CASE("a member that joins after a normal end of its query is cancelled on this worker only",
          "[plan][lower_plan][query_group]")
{
  group_world world(2);
  instance_bindings bindings = world.bindings(0, 37);
  bindings.group             = group_membership{next_group_id(), {2, 60s}};
  auto const peer            = world.listen(1, bindings.query);

  // The host ended the query before this worker's first fragment of it started.
  world.runtime->query_groups().cancel(
    bindings.group->id,
    std::make_exception_ptr(sirius::invalid_input_exception("QUERY_FINISHED")),
    true);
  member late(lower_instance_plan(*merge_stage().c_plan(), bindings).spec);
  CHECK_THROWS_WITH(late.fragment->start(), ContainsSubstring("has ended"));
  CHECK(late.fragment->wait() == fragment_outcome::cancelled);
  CHECK(world.runtime->admission_counts().active_queries == 0);
  std::this_thread::sleep_for(200ms);
  CHECK_FALSE(peer->failed());

  // After a cancel that was a failure, the refused member fails its query on every worker.
  bindings.query  = 38;
  bindings.group  = group_membership{next_group_id(), {2, 60s}};
  auto const told = world.listen(1, bindings.query);
  world.runtime->query_groups().cancel(
    bindings.group->id,
    std::make_exception_ptr(sirius::invalid_input_exception("the host gave up")),
    false);
  member refused(lower_instance_plan(*merge_stage().c_plan(), bindings).spec);
  CHECK_THROWS_WITH(refused.fragment->start(), ContainsSubstring("has ended"));
  CHECK_THROWS_WITH(refused.fragment->wait(), ContainsSubstring("has ended"));
  CHECK(await([&] { return told->failed(); }));
}
