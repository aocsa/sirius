// Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0
/** @file
 * @brief Lowers an instance plan of the public plan API to a streaming fragment's spec.
 *
 * An instance plan (sirius_plan_create_instance) is one stage of a query that a host plans
 * itself, as one worker runs it. Its exchange source and sink become the fragment's exchange
 * edges, and the nodes between them become the fragment's body.
 *
 * The body is lowered to SQL text and planned by the existing planner. That shows a built plan
 * carries enough to run; it is a stand-in for a lowering to operators. A scan's splits do not
 * fit in SQL, so they are registered in `planner::scan_byte_ranges_state` when the body is
 * planned, where the scan claims them as it does for a Substrait plan.
 */
#pragma once

#include "exchange/fabric.hpp"
#include "exec/streaming_fragment.hpp"

#include <sirius-c/plan/plan.h>

#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <string>
#include <vector>

namespace sirius::plan {

/// What an instance plan leaves open, supplied by the host that runs it.
struct instance_bindings {
  /// The rank of each worker of a worker set, by the set's name: worker `i` of set `frag1` runs
  /// on rank `worker_ranks["frag1"][i]`. Needed for the set an exchange sink sends to. A rank is
  /// the exchange's number for a process (exchange::worker_t, which the exchange calls a worker);
  /// this file says rank to keep it apart from the workers of a worker set.
  std::map<std::string, std::vector<exchange::worker_t>> worker_ranks;
  /// This rank's end of the exchange; may be null for a plan without exchange nodes.
  std::shared_ptr<exchange::exchange_service> service;
  /// The host's number for the query, the same on every rank (see exec::exchange_edges).
  std::uint64_t query = 0;
  /// Plans a stage body's SQL text into a bound logical plan.
  std::function<exec::logical_plan_source(const std::string& sql)> plan_sql;
};

struct lowered_instance {
  /// Ready for an exec::streaming_fragment on the rank the bindings describe. Its plan source
  /// registers this plan's splits in the connection's scan_byte_ranges_state, and the
  /// fragment's build() removes them again, whether it succeeds or fails.
  exec::fragment_spec spec;
  /// The body's SQL text, for logs and tests.
  std::string sql;
};

/// Lowers @p plan.
///
/// - A split scan becomes `read_parquet([...])` over its files with its columns, and its splits
///   become the byte ranges of those files.
/// - A partial aggregate becomes a `GROUP BY` with `count(*)` and `sum`; a final one sums the
///   states it reads.
/// - An exchange source becomes an input of the fragment (stream id = exchange id) that ends
///   after as many ranks as its sender set has workers.
/// - An exchange sink becomes the fragment's exchange output: a hash on its keys to the ranks of
///   its target set, or a gather to the rank of its one target. An output makes a result
///   fragment.
///
/// @throws sirius::invalid_input_exception if @p plan is not an instance plan, a target set has
///         no ranks in @p bindings or a different number of them, a sender set that has ranks
///         in @p bindings puts two workers on one rank, or `plan_sql` is unset.
/// @throws sirius::not_implemented_exception naming a node the lowering does not know (a
///         filter, a single-file scan), and on what SQL text cannot say: a split path with a
///         glob character, or two columns of a node that differ only in case.
[[nodiscard]] lowered_instance lower_instance_plan(const sirius_plan& plan,
                                                   const instance_bindings& bindings);

}  // namespace sirius::plan
