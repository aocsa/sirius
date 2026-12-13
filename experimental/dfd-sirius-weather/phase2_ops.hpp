#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <fstream>
#include <stdexcept>
#include <string>
#include <string_view>

namespace phase2_ops {
using tick                = std::int64_t;
inline const bool enabled = std::getenv("BRIDGE_PHASE2") != nullptr;
inline tick now() noexcept
{
  if (!enabled) return 0;
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
           std::chrono::steady_clock::now().time_since_epoch())
    .count();
}

// These hooks also run under engine locks and in noexcept callbacks. No allocations,
// logging, GPU calls or additional locks there. Untouched slots stay on zero pages.
struct event {
  tick begin, end, input, output;
  std::uint64_t id, task;
  char name[48];
  std::atomic<bool> ready;
};
inline constexpr std::size_t capacity = 524288;
inline event events[capacity]{};
inline std::atomic<std::size_t> used{};

inline void record(std::string_view name,
                   tick begin,
                   tick end,
                   tick input         = -1,
                   tick output        = -1,
                   std::uint64_t id   = 0,
                   std::uint64_t task = 0) noexcept
{
  if (!begin) return;
  auto i = used.fetch_add(1, std::memory_order_relaxed);
  if (i >= capacity) return;
  auto& e  = events[i];
  e.begin  = begin;
  e.end    = end;
  e.input  = input;
  e.output = output;
  e.id     = id;
  e.task   = task;
  name.copy(e.name, sizeof(e.name) - 1);
  e.ready.store(true, std::memory_order_release);
}

inline void point(std::string_view name,
                  std::uint64_t id,
                  tick input  = -1,
                  tick output = -1) noexcept
{
  auto t = now();
  record(name, t, t, input, output, id);
}

// A BUILD_PROBE task can both build and probe. The pipeline's existing stream
// synchronization completes the probe, including the output gather.
inline thread_local tick probe_begin{};
inline thread_local tick probe_rows{};

inline void blocked(const void* scan) noexcept
{
  // The same scan may be polled repeatedly or by more than one creator.
  static thread_local const void* last{};
  if (enabled && scan != last) {
    last = scan;
    point("filter_blocked", reinterpret_cast<std::uintptr_t>(scan));
  }
}

inline void finish()
{
  if (!enabled) return;
  auto rank = std::getenv("SIRIUS_EXCHANGE_WORKER");
  if (!rank) throw std::runtime_error("missing SIRIUS_EXCHANGE_WORKER");
  auto n = used.load();
  if (n > capacity) throw std::runtime_error("phase2 operator trace overflow");
  std::ofstream file;
  file.exceptions(std::ios::badbit | std::ios::failbit);
  file.open(std::string("rank-") + rank + ".ops.tsv");
  file << "name\tstart_ns\tend_ns\trows_in\trows_out\tid\ttask\n";
  for (std::size_t i = 0; i < n; ++i) {
    auto& e = events[i];
    if (!e.ready.load(std::memory_order_acquire))
      throw std::runtime_error("phase2 operator trace still active");
    file << e.name << '\t' << e.begin << '\t' << e.end << '\t' << e.input << '\t' << e.output
         << '\t' << e.id << '\t' << e.task << '\n';
  }
  file.close();
}
}  // namespace phase2_ops
