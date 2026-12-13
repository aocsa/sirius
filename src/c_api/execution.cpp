// Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0
#include "plan/execution.hpp"

#include "c_api/config_internal.hpp"
#include "c_api/error_internal.hpp"
#include "c_api/plan_internal.hpp"
#include "exchange/distributed_session.hpp"
#include "exchange/exchange_service.hpp"
#include "exec/arrow_result_stream.hpp"
#include "registered_engine.hpp"
#include "sirius/exception.hpp"

#include <cucascade/memory/reservation_aware_resource_adaptor.hpp>
#include <sirius-c/execution.h>

#include <algorithm>
#include <atomic>
#include <charconv>
#include <chrono>
#include <limits>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <utility>
#include <variant>
#include <vector>

namespace {
using sirius::invalid_input_exception;
using sirius::c_api::fail;
using sirius::c_api::invoke;
namespace exchange            = sirius::exchange;
constexpr uint64_t edge_limit = uint64_t{1} << exchange::query_stream_bits;

// Issue opaque process-local serials, bound to the actual resource. A replacement
// at the same address in another session gets a new serial, too.
struct resource_identity {
  uint64_t observe(const void* current)
  {
    static std::atomic<uint64_t> next{1};
    if (current != resource) {
      resource = current;
      serial   = current ? next.fetch_add(1, std::memory_order_relaxed) : 0;
    }
    return serial;
  }
  const void* resource = nullptr;
  uint64_t serial      = 0;
};

struct session_state : sirius::ffi::registered_engine {
  std::shared_ptr<exchange::exchange_service> service;
  resource_identity engine_id, pool_id, exchange_id;
  uint64_t last_query = 0;
  bool busy           = false;

  auto gpu_pool() const
  {
    auto spaces =
      context->get_memory_manager().get_memory_spaces_for_tier(cucascade::memory::Tier::GPU);
    if (spaces.size() != 1) {
      throw invalid_input_exception(
        "A session needs one GPU; set CUDA_VISIBLE_DEVICES before startup");
    }
    auto* pool =
      spaces.front()
        ->get_memory_resource_as<cucascade::memory::reservation_aware_resource_adaptor>();
    if (!pool) { throw std::runtime_error("Sirius GPU pool is unavailable"); }
    return pool;
  }
};

bool valid_peer(const std::string& peer)
{
  auto colon = peer.rfind(':');
  if (colon == 0 || colon == std::string::npos ||
      peer.find_first_of(" \t\r\n") != std::string::npos) {
    return false;
  }
  uint16_t port{};
  auto* end   = peer.data() + peer.size();
  auto parsed = std::from_chars(peer.data() + colon + 1, end, port);
  return parsed.ec == std::errc{} && parsed.ptr == end && port != 0;
}

// Native lowering routes sinks by rank, but a source reads the whole local
// stream. Check that its declared partition really belongs to this worker
// when the host also supplies that edge's partition map.
void check_sources(const sirius_plan_node* node, const sirius::plan::execution_bindings& bindings)
{
  if (!node) { return; }
  if (auto* source = std::get_if<sirius::c_api::plan::exchange_source>(&node->value)) {
    const auto& port = source->port;
    if (!bindings.service || port.partition_count > bindings.service->world_size()) {
      throw invalid_input_exception("Exchange source {} needs a matching peer group", port.edge_id);
    }
    auto owners = bindings.edge_ranks.find(port.edge_id);
    if (owners != bindings.edge_ranks.end() &&
        (owners->second.size() != port.partition_count ||
         owners->second.at(source->partition) != bindings.service->worker())) {
      throw invalid_input_exception("Exchange source {} partition {} does not match its binding",
                                    port.edge_id,
                                    source->partition);
    }
  }
  check_sources(sirius_plan_node_input(node), bindings);
  check_sources(sirius_plan_node_right_input(node), bindings);
}

// No owning engine reference crosses to the cancelling thread. The owner
// disconnects the registry under this same lock before releasing the run.
struct cancel_state {
  cancel_state(sirius::exec::query_group_registry& registry, uint64_t id)
    : groups(&registry), query(id)
  {
  }

  void cancel()
  {
    std::lock_guard lock(mutex);
    if (!groups || requested) { return; }
    // Registry cancellation also records an id that has not joined yet,
    // closing the race with the first instruction of execution::wait().
    groups->cancel(
      query, std::make_exception_ptr(invalid_input_exception("Execution cancelled")), false);
    requested = true;
  }

  bool detach()
  {
    std::lock_guard lock(mutex);
    groups = nullptr;
    return requested;
  }

  std::mutex mutex;
  sirius::exec::query_group_registry* groups;
  const uint64_t query;
  bool requested = false;
};
}  // namespace

struct sirius_session {
  std::shared_ptr<session_state> state;
};

struct sirius_cancellation {
  std::shared_ptr<cancel_state> state;
};

struct sirius_result {
  ArrowArrayStream stream{};
  ~sirius_result()
  {
    if (stream.release) { stream.release(&stream); }
  }
};

struct sirius_execution {
  explicit sirius_execution(std::shared_ptr<session_state> owner, uint64_t query)
    : session(std::move(owner)),
      cancellation(std::make_shared<cancel_state>(session->context->query_groups(), query))
  { session->busy = true; }

  ~sirius_execution()
  {
    if (!finished) { rollback(); }
    session->busy = false;
  }

  // The group (or plan::execution on early drop) retires open ports. A
  // rejected build or a rank with no ports still consumes its number.
  void retire()
  {
    run.reset();
    auto& service = session->service;
    if (service && !service->has_retired(cancellation->query)) {
      service->forget(cancellation->query);
    }
  }

  bool rollback() noexcept
  {
    bool const cancelled = cancellation->detach();
    try {
      if (session->service) {
        session->service->abort(cancellation->query, "Execution failed or was abandoned");
      }
    } catch (...) {  // Best effort: peers have their own deadlines.
    }
    try {
      retire();
    } catch (...) {  // Preserve the original failure.
    }
    try {
      if (session->conn->HasActiveTransaction()) { session->conn->Rollback(); }
    } catch (...) {  // Preserve the original failure.
    }
    finished = true;
    return cancelled;
  }

  std::unique_ptr<sirius_result> wait()
  {
    try {
      run->wait();
      if (cancellation->detach()) { throw invalid_input_exception("Execution cancelled"); }
      std::unique_ptr<sirius_result> result;
      if (has_result) {
        result = std::make_unique<sirius_result>();
        // Capture DuckDB's client while the connection is live. Neither the
        // result handle nor the stream borrows this execution or session.
        sirius::exec::export_arrow_result(run->take_result(), result->stream, 1u << 20);
      }
      retire();
      session->conn->Commit();
      finished = true;
      return result;
    } catch (...) {
      if (rollback()) { throw invalid_input_exception("Execution cancelled"); }
      throw;
    }
  }

  std::shared_ptr<session_state> session;
  std::shared_ptr<cancel_state> cancellation;
  std::unique_ptr<sirius::plan::execution> run;
  bool has_result = false;
  bool finished   = false;
};

sirius_status sirius_session_open(const sirius_context_config* config,
                                  uint32_t rank,
                                  const char* const* peers,
                                  size_t peer_count,
                                  sirius_session** out,
                                  sirius_error** error) noexcept
{
  if (out) { *out = nullptr; }
  return invoke(
    error,
    [&]() -> sirius_status {
      if (!config || !out || peer_count > std::numeric_limits<uint32_t>::max() ||
          (peer_count ? !peers || rank >= peer_count : rank != 0)) {
        return fail(SIRIUS_INVALID_ARGUMENT, "Invalid session configuration, rank or peers", error);
      }
      std::vector<std::string> addresses;
      std::set<std::string> seen;
      for (size_t i = 0; i < peer_count; ++i) {
        if (!peers[i] || !valid_peer(peers[i]) || !seen.emplace(peers[i]).second) {
          return fail(
            SIRIUS_INVALID_ARGUMENT, "Expected distinct host:port peers in rank order", error);
        }
        addresses.emplace_back(peers[i]);
      }
      auto state = std::make_shared<session_state>();
      state->bring_up(config->config);
      state->gpu_pool();
      if (peer_count) {
        auto params                  = state->context->get_config().get_operator_params();
        params.exchange_peers        = std::move(addresses);
        params.exchange_worker       = rank;
        params.exchange_host_staging = exchange::host_staging::always;
        params.exchange_mnnvl        = exchange::mnnvl_mode::off;
        state->service               = state->context->get_exchange_service(params);
      }
      *out = new sirius_session{std::move(state)};
      return SIRIUS_SUCCESS;
    },
    SIRIUS_CONTEXT_INITIALIZATION);
}

void sirius_session_destroy(sirius_session* session) noexcept { delete session; }

sirius_status sirius_session_prepare(sirius_session* session,
                                     uint64_t query,
                                     uint64_t timeout_ms,
                                     const sirius_plan* const* plans,
                                     size_t plan_count,
                                     const sirius_edge_binding* edges,
                                     size_t edge_count,
                                     sirius_execution** out,
                                     sirius_error** error) noexcept
{
  if (out) { *out = nullptr; }
  return invoke(
    error,
    [&]() -> sirius_status {
      if (!session || !out || !plans || !plan_count || plan_count > edge_limit + 1 ||
          edge_count > edge_limit || (edge_count && !edges)) {
        return fail(
          SIRIUS_INVALID_ARGUMENT, "Expected a session, plans, bindings and output", error);
      }
      auto& state = *session->state;
      if (state.busy) {
        return fail(
          SIRIUS_INVALID_ARGUMENT, "Release the previous execution before preparing", error);
      }
      if (query <= state.last_query || query >= exchange::distributed_query_limit) {
        return fail(SIRIUS_INVALID_ARGUMENT, "Query number must increase within 1..2^44-1", error);
      }
      // The group adds the timeout to steady_clock::now() at wait, not prepare.
      using namespace std::chrono;
      constexpr auto max_ms =
        duration_cast<milliseconds>(steady_clock::duration::max() / 2).count();
      if (!timeout_ms || timeout_ms > static_cast<uint64_t>(max_ms)) {
        return fail(SIRIUS_INVALID_ARGUMENT, "Expected a finite, positive timeout in ms", error);
      }
      sirius::plan::execution_bindings bindings;
      bindings.execution_id    = std::to_string(query);
      bindings.exchange_number = query;
      bindings.group   = sirius::exec::group_membership{query, {1, milliseconds(timeout_ms)}};
      bindings.service = state.service;
      for (size_t i = 0; i < edge_count; ++i) {
        const auto& edge = edges[i];
        if (!state.service || !edge.ranks || !edge.count ||
            edge.count > state.service->world_size() || edge.edge >= edge_limit) {
          return fail(SIRIUS_INVALID_ARGUMENT, "Invalid exchange edge or rank count", error);
        }
        auto [it, added] = bindings.edge_ranks.try_emplace(edge.edge);
        if (!added) { return fail(SIRIUS_INVALID_ARGUMENT, "Duplicate edge binding", error); }
        std::set<uint32_t> seen;
        for (size_t p = 0; p < edge.count; ++p) {
          auto rank = edge.ranks[p];
          if (rank >= state.service->world_size() || !seen.insert(rank).second) {
            return fail(SIRIUS_INVALID_ARGUMENT, "Invalid or duplicate partition owner", error);
          }
          it->second.push_back(rank);
        }
      }
      for (size_t i = 0; i < plan_count; ++i) {
        if (!plans[i]) { return fail(SIRIUS_INVALID_ARGUMENT, "Null plan", error); }
        check_sources(sirius_plan_root(plans[i]), bindings);
      }
      auto execution    = std::make_unique<sirius_execution>(session->state, query);
      auto first_unused = std::exchange(state.last_query, query) + 1;
      if (state.service && query > first_unused) {
        state.service->forget_range(first_unused, query - 1);
      }
      state.conn->BeginTransaction();
      execution->run =
        std::make_unique<sirius::plan::execution>(*state.conn->context, std::move(bindings));
      for (size_t i = 0; i < plan_count; ++i) {
        execution->has_result |=
          sirius_plan_node_get_kind(sirius_plan_root(plans[i])) != SIRIUS_NODE_EXCHANGE_SINK;
        execution->run->add(*plans[i]);
      }
      if (auto refused = execution->run->complete()) {
        return fail(SIRIUS_INVALID_ARGUMENT, refused->node + ": " + refused->reason, error);
      }
      *out = execution.release();
      return SIRIUS_SUCCESS;
    },
    SIRIUS_INVALID_ARGUMENT);
}

sirius_status sirius_execution_cancellation(sirius_execution* execution,
                                            sirius_cancellation** out,
                                            sirius_error** error) noexcept
{
  if (out) { *out = nullptr; }
  return invoke(error, [&]() -> sirius_status {
    if (!execution || !out) {
      return fail(SIRIUS_INVALID_ARGUMENT, "Expected an execution and cancellation output", error);
    }
    *out = new sirius_cancellation{execution->cancellation};
    return SIRIUS_SUCCESS;
  });
}

sirius_status sirius_cancellation_cancel(sirius_cancellation* cancel, sirius_error** error) noexcept
{
  return invoke(error, [&]() -> sirius_status {
    if (!cancel) { return fail(SIRIUS_INVALID_ARGUMENT, "Null cancellation handle", error); }
    cancel->state->cancel();
    return SIRIUS_SUCCESS;
  });
}

void sirius_cancellation_destroy(sirius_cancellation* cancel) noexcept { delete cancel; }

sirius_status sirius_execution_wait(sirius_execution* execution,
                                    sirius_result** out,
                                    sirius_error** error) noexcept
{
  if (out) { *out = nullptr; }
  return invoke(error, [&]() -> sirius_status {
    if (!execution || !out || execution->finished) {
      return fail(
        SIRIUS_INVALID_ARGUMENT, "Expected an unconsumed execution and result output", error);
    }
    *out = execution->wait().release();
    return SIRIUS_SUCCESS;
  });
}

void sirius_execution_destroy(sirius_execution* execution) noexcept { delete execution; }

sirius_status sirius_result_export_arrow(sirius_result* result,
                                         ArrowArrayStream* out,
                                         sirius_error** error) noexcept
{
  return invoke(error, [&]() -> sirius_status {
    if (!result || !result->stream.release || !out || out->release) {
      return fail(
        SIRIUS_INVALID_ARGUMENT, "Expected an unconsumed result and empty Arrow stream", error);
    }
    *out = std::exchange(result->stream, ArrowArrayStream{});
    return SIRIUS_SUCCESS;
  });
}

void sirius_result_destroy(sirius_result* result) noexcept { delete result; }

sirius_status sirius_session_metrics(sirius_session* session,
                                     uint64_t* engine_id,
                                     uint64_t* pool_id,
                                     uint64_t* exchange_id,
                                     uint64_t* allocated_bytes,
                                     uint64_t* active_queries,
                                     uint64_t* peer_bytes,
                                     sirius_error** error) noexcept
{
  return invoke(error, [&]() -> sirius_status {
    if (!session || !engine_id || !pool_id || !exchange_id || !allocated_bytes || !active_queries ||
        !peer_bytes) {
      return fail(SIRIUS_INVALID_ARGUMENT, "Expected a session and all metrics outputs", error);
    }
    auto& state       = *session->state;
    auto* pool        = state.gpu_pool();
    auto* distributed = state.context->distributed();
    *engine_id        = state.engine_id.observe(state.context.get());
    *pool_id          = state.pool_id.observe(pool);
    *exchange_id = state.exchange_id.observe(distributed ? distributed->service().get() : nullptr);
    *allocated_bytes = pool->get_total_allocated_bytes();
    *peer_bytes      = state.service ? state.service->retired_sent_bytes() : 0;
    *active_queries  = std::max(state.context->get_query_lifecycle_registry().size(),
                                state.context->query_groups().live_groups());
    return SIRIUS_SUCCESS;
  });
}
