#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <deque>
#include <fstream>
#include <future>
#include <mutex>
#include <stdexcept>
#include <string>
#include <unordered_map>

namespace phase2_io {
using ns = std::int64_t;
inline bool enabled() noexcept
{
  static const bool on = std::getenv("BRIDGE_PHASE2") != nullptr;
  return on;
}
inline ns now() noexcept
{
  using namespace std::chrono;
  return duration_cast<nanoseconds>(steady_clock::now().time_since_epoch()).count();
}
inline ns start() noexcept { return enabled() ? now() : 0; }

// Record host elapsed time. No CUDA synchronization or per-event file writes.
struct event {
  ns begin, end;
  const char *kind, *detail;
  std::size_t offset, bytes;
  std::int64_t result;
  std::string path;
};
struct buffer {
  std::mutex mutex;
  std::deque<event> events;
};
struct trace {
  std::mutex mutex;
  std::deque<buffer> threads;
  std::atomic<bool> closed{false}, dropped{false};

  buffer& attach()
  {
    std::lock_guard guard(mutex);
    return threads.emplace_back();
  }
};
inline trace& data()
{
  static trace state;
  return state;
}

inline void record(const std::string& path,
                   const char* kind,
                   const char* detail,
                   std::size_t offset  = 0,
                   std::size_t bytes   = 0,
                   std::int64_t result = 0,
                   ns begin            = 0,
                   ns end              = 0) noexcept
{
  if (!enabled() || !path.ends_with(".parquet")) return;
  if (!end) end = now();
  try {
    thread_local auto& local = data().attach();
    std::lock_guard guard(local.mutex);
    if (!data().closed.load(std::memory_order_relaxed))
      local.events.push_back({begin ? begin : end, end, kind, detail, offset, bytes, result, path});
  } catch (...) {
    data().dropped = true;
  }
}

// Carry the calling context across reactor threads via the coordinator shared
// by all slices in a group. Each enqueue sets its tag before publication,
// including when a later group reuses the same address.
inline thread_local bool footer = false;
struct footer_scope {
  bool previous = footer;
  footer_scope() { footer = true; }
  ~footer_scope() { footer = previous; }
};
inline const char* purpose() noexcept { return footer ? "metadata" : "demand"; }
inline const char* group(const void* key, const char* set = nullptr) noexcept
{
  static std::mutex mutex;
  static std::unordered_map<const void*, const char*> tags;
  try {
    std::lock_guard guard(mutex);
    if (set) return tags[key] = set;
    if (auto it = tags.find(key); it != tags.end()) return it->second;
  } catch (...) {
    data().dropped = true;
  }
  return "unknown";
}

// Measure the consumer's join, not the whole lifetime of an async request.
// This wraps the inner promise future, never the deferred outer wrapper.
struct join {
  std::string path;
  const char* tag;
  template <class T>
  explicit join(const T& obj) : path(enabled() ? obj.object_path() : std::string{}), tag(purpose())
  {
  }

  template <class T>
  T get(std::future<T>& f) const
  {
    if (!enabled() || f.wait_for(std::chrono::seconds(0)) == std::future_status::ready)
      return f.get();
    auto begin = now();
    auto n     = f.get();
    record(path, "wait", tag, 0, 0, 0, begin);
    return n;
  }
};

inline void finish()
{
  if (!enabled()) return;
  auto rank = std::getenv("SIRIUS_EXCHANGE_WORKER");
  if (!rank) throw std::runtime_error("missing SIRIUS_EXCHANGE_WORKER");
  auto& state = data();
  std::lock_guard guard(state.mutex);
  state.closed = true;
  std::ofstream out;
  out.exceptions(std::ios::failbit | std::ios::badbit);
  out.open(std::string("rank-") + rank + ".io.tsv");
  out << "thread\tstart_ns\tend_ns\tkind\tdetail\toffset\tbytes\tresult\tpath\n";
  std::size_t thread = 0;
  for (auto& local : state.threads) {
    std::lock_guard lock(local.mutex);
    for (const auto& e : local.events) {
      out << thread << '\t' << e.begin << '\t' << e.end << '\t' << e.kind << '\t' << e.detail
          << '\t' << e.offset << '\t' << e.bytes << '\t' << e.result << '\t' << e.path << '\n';
    }
    ++thread;
  }
  out.close();
  if (state.dropped) throw std::runtime_error("incomplete Phase 2 I/O trace");
}
}  // namespace phase2_io
