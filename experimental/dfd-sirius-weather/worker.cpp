// In-tree test host for the internal execution API. No SQL parser or stage files.
#include "exchange/exchange_service.hpp"
#include "metrics.hpp"
#include "plan/execution.hpp"
#include "plan/port_contract.hpp"
#include "sirius_context.hpp"
#ifdef BRIDGE_PHASE2_HOOKS
#include "phase2_io.hpp"
#include "phase2_ledger.hpp"
#include "phase2_nixl.hpp"
#include "phase2_ops.hpp"

#include <cuda_profiler_api.h>
#endif

#include <catch.hpp>
#include <duckdb.hpp>
#include <sirius/plan/plan.hpp>
#include <sys/resource.h>
#include <utils/sirius_test_env.hpp>

#include <bit>
#include <chrono>
#include <cstring>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <sstream>
#include <stdexcept>

namespace {
using namespace sirius;

void check(bool valid, const char* message)
{
  if (!valid) throw std::runtime_error(message);
}

template <class Result>
auto checked(Result result)
{
  if (!result) throw std::runtime_error(result.error().message);
  return std::move(*result);
}

// One bounded frame from the coordinator, followed by rendezvous bytes.
class Frame {
  std::string bytes;
  std::size_t pos = 0;

 public:
  Frame()
  {
    static_assert(std::endian::native == std::endian::little);
    uint32_t length{};
    std::cin.read(reinterpret_cast<char*>(&length), sizeof length);
    check(length >= 4 && length <= (1U << 20), "invalid frame length");
    bytes.resize(length);
    std::cin.read(bytes.data(), length);
    check(std::cin.good() && (bytes.starts_with("WCT1") || bytes.starts_with("TPA1") || joins()),
          "bad worker frame");
    pos = 4;
  }
  template <class T = uint32_t>
  T read()
  {
    check(sizeof(T) <= bytes.size() - pos, "truncated frame");
    T x;
    std::memcpy(&x, bytes.data() + pos, sizeof x);
    pos += sizeof x;
    return x;
  }
  std::string text()
  {
    auto n = read();
    check(n && n <= bytes.size() - pos, "bad string length");
    auto s = bytes.substr(pos, n);
    check(s.find('\0') == std::string::npos, "embedded NUL");
    pos += n;
    return s;
  }
  bool done() const { return pos == bytes.size(); }
  bool tpch() const { return bytes.starts_with("TPA1"); }
  bool joins() const { return bytes.starts_with("TPA2"); }
};

struct Edge {
  Port port;
  std::vector<exchange::worker_t> ranks;
  explicit Edge(Frame& in)
  {
    port.edge_id         = in.read();
    port.sender_count    = in.read();
    port.partition_count = in.read();
    check(port.partition_count > 0 && port.partition_count <= 4 && port.edge_id < (1U << 20),
          "invalid edge");
    for (uint32_t p = 0; p < port.partition_count; ++p) {
      auto rank = in.read();
      check(rank == p, "expected first available ranks");
      ranks.push_back(rank);
    }
  }
};

// Validate local source/sink pairs using the same ABI contracts as the runtime.
void validate_pair(const Plan& sender, const Plan& receiver)
{
  auto* source = sirius_plan_root(receiver.c_plan());
  while (source && sirius_plan_node_get_kind(source) != SIRIUS_NODE_EXCHANGE_SOURCE)
    source = sirius_plan_node_input(source);
  check(source != nullptr, "missing exchange source");
  if (auto diff = plan::port_difference(*sirius_plan_root(sender.c_plan()), *source))
    throw std::runtime_error(*diff);
}

struct Work {
  plan::execution_bindings bindings;
  std::vector<Plan> plans;
  bool output = false;
  std::string key_name, count_name;
  Work(Frame& in, uint32_t rank)
  {
    if (in.joins())
      build_joins(in, rank);
    else if (in.tpch())
      build_tpch(in, rank);
    else
      build_weather(in, rank);
    check(in.done(), "unexpected trailing instructions");
    for (const auto& p : plans)
      std::cout << checked(p.describe());
    if (output && !in.tpch() && !in.joins())
      std::cout << "Output schema: " << key_name << " String?, " << count_name << " Int64\n";
    std::cout << "query=" << bindings.execution_id << " rank=" << rank << " stages=" << plans.size()
              << '\n';
  }
  void build_tpch(Frame& in, uint32_t rank);
  void build_joins(Frame& in, uint32_t rank);
  void build_weather(Frame& in, uint32_t rank)
  {
    bindings.execution_id = in.text();
    check(in.read() == rank && rank < 4, "rank mismatch");
    key_name   = in.text();
    count_name = in.text();
    Edge hash(in), gather(in);
    check(hash.port.sender_count == 4 && hash.port.edge_id != gather.port.edge_id &&
            gather.port.sender_count == hash.port.partition_count &&
            gather.port.partition_count == 1,
          "invalid exchange contract");
    hash.port.scheme    = PartitionScheme::hash;
    hash.port.hash      = HashFunction::murmur3;
    hash.port.keys      = {0};
    hash.port.states    = {{AggregateFunction::count_star}};
    bindings.edge_ranks = {{hash.port.edge_id, hash.ranks}, {gather.port.edge_id, gather.ranks}};
    check(in.read<char>() == 'S', "missing scan");
    std::vector<ScanSplit> splits;
    auto n = in.read();
    check(n > 0, "empty scan");
    for (uint32_t i = 0; i < n; ++i) {
      splits.push_back({in.text(), in.read<uint64_t>(), in.read<uint64_t>()});
      const auto& s = splits.back();
      std::cout << "split " << s.path << " " << s.offset << "+" << s.length << '\n';
    }
    Field fields[] = {{"RainToday", DataType::string, true}};
    auto scan =
      checked(PlanNode::scan_parquet_splits("weather", splits, checked(Schema::create(fields))));
    std::size_t keys[]      = {0};
    Measure partial_count[] = {{AggregateFunction::count_star, 0, "cnt"}};
    auto partial            = checked(scan.aggregate(AggregatePhase::partial, keys, partial_count));
    plans.push_back(checked(Plan::from_root(checked(partial.exchange_sink(hash.port)))));
    if (rank < hash.ranks.size()) {
      check(in.read<char>() == 'M' && in.read() == rank, "invalid merge partition");
      auto input            = checked(PlanNode::exchange_source(partial.schema(), hash.port, rank));
      Measure merge_count[] = {{AggregateFunction::count_star, 1, count_name}};
      auto rows             = checked(input.aggregate(AggregatePhase::final, keys, merge_count));
      if (key_name != "RainToday") {
        NamedExpression cols[] = {{key_name, checked(rows.column(0))},
                                  {count_name, checked(rows.column(1))}};
        rows                   = checked(rows.project(cols));
      }
      auto schema = rows.schema();
      auto key = checked(schema.field(0)), count = checked(schema.field(1));
      check(schema.size() == 2 && key.name == key_name && key.type == DataType::string &&
              key.nullable && count.name == count_name && count.type == DataType::int64 &&
              !count.nullable,
            "output schema mismatch");
      plans.push_back(checked(Plan::from_root(checked(rows.exchange_sink(gather.port)))));
      validate_pair(plans[0], plans[1]);
      if (rank == gather.ranks.front()) {
        check(in.read<char>() == 'O' && in.read() == 0, "invalid result partition");
        auto result = checked(PlanNode::exchange_source(schema, gather.port, 0));
        plans.push_back(checked(Plan::from_root(checked(result.output("result")))));
        validate_pair(plans[1], plans[2]);
        output = true;
      }
    }
  }
};

#include "tpch_worker.inc"

// The graph decoder reuses ExprProgram from the single-table decoder.
#include "join_worker.inc"

void barrier(const char* event, char release)
{
  if (std::getenv("BRIDGE_PHASE2"))
    std::cout << "BARRIER " << event << " ready_ns="
              << std::chrono::duration_cast<std::chrono::nanoseconds>(
                   std::chrono::steady_clock::now().time_since_epoch())
                   .count()
              << '\n';
  std::cout << event << std::endl;
  check(std::cin.get() == release, "coordinator aborted");
}
}  // namespace

TEST_CASE("Execute DataFusion stages", "[.][weather_bridge]")
{
  REQUIRE(std::getenv("SIRIUS_EXCHANGE_WORKER") != nullptr);
  REQUIRE(std::getenv("SIRIUS_EXCHANGE_PEERS") != nullptr);
  REQUIRE(std::getenv("BRIDGE_RESULT") != nullptr);
  auto rank = static_cast<uint32_t>(std::stoul(std::getenv("SIRIUS_EXCHANGE_WORKER")));
  std::stringstream addresses(std::getenv("SIRIUS_EXCHANGE_PEERS"));
  std::vector<std::string> peers;
  for (std::string addr; std::getline(addresses, addr, ',');)
    peers.push_back(addr);
  REQUIRE(peers.size() == 4);
  Frame frame;
  Work work(frame, rank);
  barrier("BRIDGE_READY", 'G');
  auto* env = sirius::test::g_integration_env;
  REQUIRE(env != nullptr);
  if (!env->is_active()) env->resume();
  auto con              = env->make_connection();
  auto ctx              = con.context->registered_state->Get<duckdb::SiriusContext>("sirius_state");
  auto params           = ctx->get_config().get_operator_params();
  params.exchange_peers = peers;
  params.exchange_worker       = rank;
  params.exchange_host_staging = sirius::exchange::host_staging::always;
  work.bindings.service        = ctx->get_exchange_service(params);
  work.bindings.group          = sirius::exec::group_membership{1, {1, std::chrono::minutes{5}}};
  BridgeMetrics metrics(*ctx);
  con.BeginTransaction();
  const auto mode = std::getenv("BRIDGE_PER_PLAN") ? sirius::plan::run_unit::per_plan
                                                   : sirius::plan::run_unit::fused;
  barrier("ENGINE_READY", 'R');
  {
    using Clock = std::chrono::steady_clock;
    auto start  = Clock::now();
    sirius::plan::execution run(*con.context, work.bindings, mode);
    for (auto const& p : work.plans)
      REQUIRE_FALSE(run.add(*p.c_plan()).has_value());
    auto added = Clock::now();
    if (auto why = run.complete()) FAIL(why->node << ": " << why->reason);
    auto built = Clock::now();
    run.wait();
    auto waited = Clock::now();
    if (work.output) {
      auto result = run.take_result();
      REQUIRE(result != nullptr);
      INFO(result->GetError());
      REQUIRE_FALSE(result->HasError());
      REQUIRE(result->ColumnCount() == work.plans.back().root().schema().size());
      std::ofstream out;
      out.exceptions(std::ios::failbit | std::ios::badbit);
      out.open(std::getenv("BRIDGE_RESULT"));
      out << std::setprecision(17);
      for (auto& chunk : result->Collection().Chunks()) {
        for (duckdb::idx_t i = 0; i < chunk.size(); ++i) {
          for (duckdb::idx_t j = 0; j < chunk.ColumnCount(); ++j) {
            auto value = chunk.GetValue(j, i);
            if (j) out << '\t';
            if (value.IsNull())
              out << "NULL";
            else if (value.type().id() == duckdb::LogicalTypeId::DOUBLE)
              out << value.GetValue<double>();
            else
              out << value.ToString();
          }
          out << '\n';
        }
      }
      out.close();
    }
    auto done = Clock::now();
    if (std::getenv("BRIDGE_PHASE2")) {
      auto ns = [](auto t) {
        return std::chrono::duration_cast<std::chrono::nanoseconds>(t.time_since_epoch()).count();
      };
      std::cout << "WINDOW start_ns=" << ns(start) << " added_ns=" << ns(added)
                << " complete_ns=" << ns(built) << " waited_ns=" << ns(waited)
                << " output_ns=" << ns(done) << '\n';
    }
    metrics.finish();
    rusage usage{};
    getrusage(RUSAGE_SELF, &usage);
    auto us = [](auto dt) {
      return std::chrono::duration_cast<std::chrono::microseconds>(dt).count();
    };
    std::cout << "PHASE rank=" << rank << " add_us=" << us(added - start)
              << " complete_us=" << us(built - added) << " wait_us=" << us(waited - built)
              << " result_us=" << us(done - waited) << " total_us=" << us(done - start)
              << " rss_kib=" << usage.ru_maxrss << '\n';
  }
  con.Rollback();
  // Do not tear down this process's exchange while another process is still reading.
  barrier("BRIDGE_DONE", 'X');
  ctx->shutdown_exchange();
#ifdef BRIDGE_PHASE2_HOOKS
  // The test host uses quick_exit. Flush CUPTI after the measurement barrier.
  if (std::getenv("BRIDGE_NSYS_OUTPUT")) { REQUIRE(cudaProfilerStop() == cudaSuccess); }
  // Flush buffered diagnostics only after all ranks have finished the timed window.
  phase2_io::finish();
  phase2_ops::finish();
  phase2_ledger::finish();
  phase2_nixl::finish();
#endif
}
