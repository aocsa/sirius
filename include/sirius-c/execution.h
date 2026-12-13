// Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0
/** @file Typed, fused execution. All borrowed arrays and strings are copied
 * during the call. All output handles have unique ownership. On failure,
 * handle outputs are cleared and the optional diagnostic belongs to the caller.
 * Destroy functions accept NULL. No C++ exceptions cross this interface.
 */
#pragma once
#include <sirius-c/context/config.h>
#include <sirius-c/plan/plan.h>
#ifdef __cplusplus
extern "C" {
#endif
typedef struct sirius_session sirius_session;
typedef struct sirius_execution sirius_execution;
typedef struct sirius_cancellation sirius_cancellation;
typedef struct sirius_result sirius_result;
struct ArrowArrayStream;

/** Partition i of this edge is owned by ranks[i]. */
typedef struct sirius_edge_binding {
  uint32_t edge;
  const uint32_t* ranks;
  size_t count;
} sirius_edge_binding;

/** Initialize one engine, connection and optional fixed exchange. As for
 * sirius_context_create, a process may have only one live engine. For local
 * execution use rank 0 and zero peers. Otherwise supply all peer host:port
 * strings in rank order and initialize every rank concurrently. Use the
 * session, executions and results on one owner thread; only cancellation is
 * independently callable. Never fork a live engine.
 */
SIRIUS_EXPORT sirius_status sirius_session_open(const sirius_context_config* config,
                                                uint32_t rank,
                                                const char* const* peers,
                                                size_t peer_count,
                                                sirius_session** out,
                                                sirius_error** error) SIRIUS_C_NOEXCEPT;
SIRIUS_EXPORT void sirius_session_destroy(sirius_session* session) SIRIUS_C_NOEXCEPT;

/** Prepare one set of local plans without starting it. Use a strictly increasing
 * query number (1..2^44-1) shared by all ranks, and a nonzero timeout in ms.
 * A failed preparation may consume its number. The execution retains the
 * session and plans. Release it before preparing another query. */
SIRIUS_EXPORT sirius_status sirius_session_prepare(sirius_session* session,
                                                   uint64_t query,
                                                   uint64_t timeout_ms,
                                                   const sirius_plan* const* plans,
                                                   size_t plan_count,
                                                   const sirius_edge_binding* edges,
                                                   size_t edge_count,
                                                   sirius_execution** out,
                                                   sirius_error** error) SIRIUS_C_NOEXCEPT;
/** A cancellation handle can outlive the execution, never cancels a later
 * query and can be called concurrently with wait. Do not destroy during a call. */
SIRIUS_EXPORT sirius_status sirius_execution_cancellation(sirius_execution* execution,
                                                          sirius_cancellation** out,
                                                          sirius_error** error) SIRIUS_C_NOEXCEPT;
SIRIUS_EXPORT sirius_status sirius_cancellation_cancel(sirius_cancellation* cancel,
                                                       sirius_error** error) SIRIUS_C_NOEXCEPT;
SIRIUS_EXPORT void sirius_cancellation_destroy(sirius_cancellation* cancel) SIRIUS_C_NOEXCEPT;
/** Start and wait once. Success with a NULL result means a non-output rank. */
SIRIUS_EXPORT sirius_status sirius_execution_wait(sirius_execution* execution,
                                                  sirius_result** out,
                                                  sirius_error** error) SIRIUS_C_NOEXCEPT;
SIRIUS_EXPORT void sirius_execution_destroy(sirius_execution* execution) SIRIUS_C_NOEXCEPT;
/** Transfer a materialized result once to an empty Arrow C stream.
 * Release the stream and its exported arrays using their Arrow callbacks. */
SIRIUS_EXPORT sirius_status sirius_result_export_arrow(sirius_result* result,
                                                       struct ArrowArrayStream* out,
                                                       sirius_error** error) SIRIUS_C_NOEXCEPT;
SIRIUS_EXPORT void sirius_result_destroy(sirius_result* result) SIRIUS_C_NOEXCEPT;

/** Process-local resource identities for verifying reuse (not addresses).
 * peer_bytes counts cumulative payload sent to peers by retired queries.
 * All output pointers are required. */
SIRIUS_EXPORT sirius_status sirius_session_metrics(sirius_session* session,
                                                   uint64_t* engine_id,
                                                   uint64_t* pool_id,
                                                   uint64_t* exchange_id,
                                                   uint64_t* allocated_bytes,
                                                   uint64_t* active_queries,
                                                   uint64_t* peer_bytes,
                                                   sirius_error** error) SIRIUS_C_NOEXCEPT;
#ifdef __cplusplus
}
#endif
