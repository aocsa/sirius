#pragma once

#include "exchange/transport.hpp"

#include <cstdint>
#include <map>
#include <mutex>

// One worker process runs one execution, possibly with several Sirius query windows.
// Count arrivals before attach() and retain them after Sirius erases a query's traffic.
namespace bridge_metrics {
struct Traffic {
  std::uint64_t sent_bytes{}, sent_batches{}, received_bytes{}, received_batches{};
};
struct Counters {
  std::map<std::uint64_t, Traffic> edges;
  std::uint64_t host{}, disk{};
};
inline Counters counters;
inline std::mutex mutex;

// Match exchange_service's peer counters (no self, control frames or wire overhead;
// sends > 0). Attach/close also register idle edges. Typed edge IDs occupy the low
// stream bits; the remaining bits identify the query window.
enum class Event { idle, send, receive };
inline void exchange(std::uint64_t stream, Event event = Event::idle, std::uint64_t bytes = 0)
{
  constexpr auto mask = (std::uint64_t{1} << sirius::exchange::query_stream_bits) - 1;
  std::lock_guard lock(mutex);
  auto& t = counters.edges[stream & mask];
  if (event == Event::send) {
    t.sent_bytes += bytes;
    ++t.sent_batches;
  } else if (event == Event::receive) {
    t.received_bytes += bytes;
    ++t.received_batches;
  }
}

inline void spill(bool host, std::uint64_t bytes)
{
  std::lock_guard lock(mutex);
  (host ? counters.host : counters.disk) += bytes;
}

inline Counters snapshot()
{
  std::lock_guard lock(mutex);
  return counters;
}
}  // namespace bridge_metrics

#ifndef BRIDGE_METRIC_HOOKS_ONLY
#include "sirius_context.hpp"

#include <cucascade/memory/fixed_size_host_memory_resource.hpp>
#include <cucascade/memory/reservation_aware_resource_adaptor.hpp>

#include <algorithm>
#include <cstdlib>
#include <iostream>
#include <sstream>
#include <string>

class BridgeMetrics {
  using Tier = cucascade::memory::Tier;
  duckdb::SiriusContext& ctx;
  const unsigned long rank = std::stoul(std::getenv("SIRIUS_EXCHANGE_WORKER"));
  const sirius::op::dynamic_filter_stats_snapshot before = ctx.get_dynamic_filter_stats_snapshot();
  const bridge_metrics::Counters initial = bridge_metrics::snapshot();

  // cuCascade high-water marks cover the pool lifetime, including setup, not
  // reservations, total GPU usage or RSS. Never sum asynchronous NUMA peaks
  // into a simultaneous peak: report the largest pool and each pool separately.
  template <class Resource>
  std::string pool_stats(Tier tier, const char* name, bool baseline) const
  {
    std::ostringstream out;
    std::size_t peak = 0, allocated = 0;
    const auto spaces = ctx.get_memory_manager().get_memory_spaces_for_tier(tier);
    const auto prefix = std::string(" ") + name + (baseline ? "_initial_" : "_");
    if (!baseline) out << ' ' << name << "_pools=" << spaces.size();
    // -1 means this build does not expose every resource of the requested tier.
    if (spaces.empty()) return out.str() + prefix + "peak_bytes=-1";
    for (std::size_t i = 0; i < spaces.size(); ++i) {
      auto* resource = spaces[i]->get_memory_resource_as<Resource>();
      if (!resource) return out.str() + prefix + "peak_bytes=-1";
      const auto high = resource->get_peak_total_allocated_bytes();
      peak = std::max(peak, high);
      allocated += resource->get_total_allocated_bytes();
      if (!baseline) out << ' ' << name << "_pool_" << i << "_peak_bytes=" << high;
    }
    out << prefix << "peak_bytes=" << peak << prefix << "allocated_bytes=" << allocated;
    return out.str();
  }
  std::string pools(bool baseline) const
  {
    using namespace cucascade::memory;
    return pool_stats<reservation_aware_resource_adaptor>(Tier::GPU, "gpu", baseline) +
           pool_stats<fixed_size_host_memory_resource>(Tier::HOST, "host", baseline);
  }
  const std::string baseline_pools = pools(true);

 public:
  explicit BridgeMetrics(duckdb::SiriusContext& ctx) : ctx(ctx) {}

  void finish() const
  {
    const auto now = bridge_metrics::snapshot();
    const auto df = ctx.get_dynamic_filter_stats_snapshot();
    // Successful repository/task downgrades: source representation bytes by
    // destination. GPU->HOST->DISK counts both hops. No cache eviction, exchange
    // staging or physical I/O bytes. The latter aren't exposed by this API.
    const auto host = now.host - initial.host, disk = now.disk - initial.disk;
    std::ostringstream out;
    out << "METRIC rank=" << rank << baseline_pools << pools(false) << " spill_host_bytes=" << host
        << " spill_disk_bytes=" << disk << " spill_bytes=" << (host + disk)
        << " spill_physical_bytes=-1";
    // Context counter deltas, including plan preparation (producers_enabled).
#define BRIDGE_DF(field) out << " df_" #field "=" << (df.field - before.field)
    BRIDGE_DF(producers_enabled);
    BRIDGE_DF(keys_considered);
    BRIDGE_DF(membership_filters_built);
    BRIDGE_DF(zone_map_filters_built);
    BRIDGE_DF(publication_attempts);
    BRIDGE_DF(publications_finished);
    BRIDGE_DF(publications_failed);
    BRIDGE_DF(publications_skipped_source_not_resident);
    BRIDGE_DF(publications_skipped_build_not_whole);
    BRIDGE_DF(publications_skipped_targets_drained);
    BRIDGE_DF(filters_pushed);
    BRIDGE_DF(applications_skipped_other_device);
    BRIDGE_DF(accumulations_started);
    BRIDGE_DF(accumulation_publications_finished);
    BRIDGE_DF(cached_placements);
    BRIDGE_DF(cached_payload_bytes);
#undef BRIDGE_DF
    out << '\n';

    for (const auto& [edge, t] : now.edges)
      out << "METRIC edge=" << edge << " rank=" << rank << " sent_bytes=" << t.sent_bytes
          << " sent_batches=" << t.sent_batches << " received_bytes=" << t.received_bytes
          << " received_batches=" << t.received_batches << '\n';
    std::cout << out.str() << std::flush;
  }
};
#endif
