// Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0
/** @file
 * @brief Lowers an instance plan of the public plan API to a streaming fragment's spec.
 *
 * An instance plan (sirius_plan_create_instance) is one stage of a query that a host plans
 * itself, as one worker runs it. Its exchange source and sink become the fragment's exchange
 * edges, and the nodes between them become the fragment's body.
 *
 * The body is lowered node by node to the physical operator the node names. Nothing binds,
 * optimizes or plans it again, so the stage runs the operators, the aggregate phases and the
 * order that the host stated.
 */
#pragma once

#include "exchange/fabric.hpp"
#include "exec/streaming_fragment.hpp"

#include <sirius-c/plan/plan.h>

#include <cstdint>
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
};

struct lowered_instance {
  /// Ready for an exec::streaming_fragment on the rank the bindings describe. Its operator
  /// source builds the body's operators when the fragment is built.
  exec::fragment_spec spec;
};

/// Lowers @p plan.
///
/// - A split scan becomes a GPU_SCAN of its files, columns and byte ranges.
/// - A filter becomes a FILTER and a project node a PROJECTION, each over the engine's own
///   expression tree.
/// - A partial aggregate becomes a HASH_GROUP_BY, whose output is the states. A final aggregate
///   becomes a PARTITION on its keys under a MERGE_GROUP_BY of the states it reads. Without keys
///   the two are an UNGROUPED_AGGREGATE and a MERGE_AGGREGATE.
/// - A sort becomes an ORDER_BY under the operators that make one total order of it.
/// - A hash join becomes a HASH_JOIN whose first input probes and whose second builds, with
///   the planner's PARTITION and CONCAT under each side.
/// - An exchange source becomes an input of the fragment (stream id = exchange id) that ends
///   after as many ranks as its sender set has workers.
/// - An exchange sink becomes the fragment's exchange output: a hash on its keys to the ranks of
///   its target set, or a gather to the rank of its one target. An output makes a result
///   fragment.
///
/// @throws sirius::invalid_input_exception if @p plan is not an instance plan, a target set has
///         no ranks in @p bindings or a different number of them, or a sender set that has ranks
///         in @p bindings puts two workers on one rank.
/// @throws sirius::not_implemented_exception naming a node the lowering has no operator for (a
///         single-file scan), and on a final aggregate whose input is not its keys followed by
///         one state per measure.
[[nodiscard]] lowered_instance lower_instance_plan(const sirius_plan& plan,
                                                   const instance_bindings& bindings);

}  // namespace sirius::plan
