#pragma once

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <exception>
#include <memory>
#include <new>

namespace phase2_nixl {
using ns = std::chrono::nanoseconds;

inline bool enabled() noexcept
{
  static const bool active = std::getenv("BRIDGE_PHASE2") != nullptr;
  return active;
}

inline long long now() noexcept
{
  return std::chrono::duration_cast<ns>(std::chrono::steady_clock::now().time_since_epoch())
    .count();
}

// Keep rare records in the worker's own log, including on startup failure.
// No std::cout flushes or coordinator barrier messages on the progress thread.
inline void event(const char* kind,
                  int peer           = -1,
                  long long value    = 0,
                  const char* detail = "-",
                  long long duration = 0) noexcept
{
  if (!enabled()) return;
  static const char* rank = std::getenv("SIRIUS_EXCHANGE_WORKER");
  const auto mono         = now();
  const long long wall =
    std::chrono::duration_cast<ns>(std::chrono::system_clock::now().time_since_epoch()).count();
  std::fprintf(stderr,
               "P2NIXL %s %lld %lld %s %d %lld %lld %.180s\n",
               rank ? rank : "-1",
               mono,
               wall,
               kind,
               peer,
               value,
               duration,
               detail);
}

// A slow call is an observed interval, not necessarily an exposed query wait.
struct span {
  const char* op;
  int peer;
  long long start;
  int depth;
  bool lifecycle;
  explicit span(const char* name, int remote = -1, bool setup_or_release = false) noexcept
    : op(name),
      peer(remote),
      start(enabled() ? now() : 0),
      depth(start ? std::uncaught_exceptions() : 0),
      lifecycle(setup_or_release)
  {
  }

  ~span() noexcept
  {
    if (!start) return;
    const auto elapsed = now() - start;
    if (std::uncaught_exceptions() > depth)
      event("error", peer, 0, op, elapsed);
    else if (lifecycle)
      event("lifecycle", peer, 0, op, elapsed);
    else if (elapsed >= 10'000'000)
      event("slow_call", peer, 0, op, elapsed);
  }
};

// Long intervals between poll entries include scheduling and other engine
// work. They do not, by themselves, show a blocked or failed peer.
inline void poll_interval(long long start) noexcept
{
  if (!start) return;
  static thread_local long long last = 0;
  if (last && start - last >= 10'000'000) event("poll_gap", -1, 0, "poll", start - last);
  last = start;
}

// write/status run on the same transport engine thread. Bound diagnostic
// memory, report slot reuse, and never associate a completion with a stale id.
struct pending {
  unsigned long long id;
  long long started;
  int peer;
};
inline pending* writes() noexcept
{
  static thread_local std::unique_ptr<pending[]> slots{new (std::nothrow) pending[4096]{}};
  return slots.get();
}

inline void posted(unsigned long long id, int peer) noexcept
{
  if (!enabled()) return;
  auto* slots = writes();
  if (!slots) return;
  auto& slot = slots[id % 4096];
  if (slot.started) event("tracking_loss", slot.peer, slot.id);
  slot = {id, now(), peer};
}

inline void completed(unsigned long long id, bool failed) noexcept
{
  if (!enabled()) return;
  auto* slots = writes();
  if (!slots || !slots[id % 4096].started || slots[id % 4096].id != id) {
    if (failed) event("error", -1, id, "write_status");
    return;
  }
  auto& slot         = slots[id % 4096];
  const auto elapsed = now() - slot.started;
  if (failed || elapsed >= 10'000'000)
    event(failed ? "error" : "slow_completion", slot.peer, id, "write_status", elapsed);
  slot.started = 0;
}

inline void finish() noexcept { event("shutdown_complete"); }
}  // namespace phase2_nixl
