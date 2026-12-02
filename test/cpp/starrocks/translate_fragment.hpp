// Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0
/** @file
 * @brief StarRocks fragment instances as libsirius instance plans.
 *
 * `stage_view` joins all the fragment instances of one query into its stages, as
 * `stage_plan.rs` of the StarRocks plan translator does: a stage per fragment, a worker set per
 * stage, an exchange per fragment boundary. `translate_fragment` turns one instance into one
 * `sirius::Plan` in instance form, taking from the view only the names an instance cannot know
 * by itself: its stage's label and worker set, and those of the stages across its exchanges.
 */
#pragma once

#include "starrocks/fe_fragment.hpp"

#include <sirius/plan/plan.hpp>

#include <cstddef>
#include <optional>
#include <span>
#include <string>
#include <vector>

namespace sirius::test::starrocks {

/// One stage of the query: the instances of one FE fragment.
struct stage {
  std::string label;                                 ///< `S1` for the stage printed first.
  std::string worker_set;                            ///< `frag0` for the root stage.
  std::vector<int> node_ids;                         ///< The fragment's plan node ids.
  std::vector<fe_unique_id> instances;               ///< In worker order.
  std::vector<std::optional<fe_address>> endpoints;  ///< Each worker's address, where the FE
                                                     ///< names it: only a destination has one.
  std::optional<int> output_exchange;                ///< The exchange node its sink feeds.
  std::vector<int> input_exchanges;                  ///< Its exchange nodes.
};

class stage_view {
 public:
  /// Joins @p instances into stages and checks every exchange from both ends.
  /// @throws std::runtime_error if an exchange lacks a sending or a receiving stage, its
  ///         senders disagree on the destinations, a destination is not an instance of the
  ///         receiving stage, or a receiver's `per_exch_num_senders` is not the number of
  ///         sender instances present.
  [[nodiscard]] static stage_view join(std::span<const fe_fragment> instances);

  /// The stages in print order, `S1` first.
  [[nodiscard]] const std::vector<stage>& stages() const noexcept { return _stages; }

  /// @throws std::runtime_error if @p fragment is not one of the joined instances' fragments.
  [[nodiscard]] const stage& stage_of(const fe_fragment& fragment) const;
  [[nodiscard]] const stage& sender_of(int exchange_id) const;
  [[nodiscard]] const stage& receiver_of(int exchange_id) const;

  /// The `worker sets:` and `bindings:` lines.
  [[nodiscard]] std::string header() const;

 private:
  std::vector<stage> _stages;
};

/// @p fragment as the instance plan of its worker. Sink mode as the compute node's `sink_mode`:
/// one destination is a gather, `HASH_PARTITIONED` is a hash. An aggregate is partial or final
/// by the FE's `need_finalize` and merge flags, and its output columns are the slots of its
/// output tuple by position, keys first.
/// @throws std::runtime_error on anything outside the recorded query's shapes, naming it.
[[nodiscard]] sirius::Plan translate_fragment(const fe_fragment& fragment, const stage_view& view);

/// The joined text: the view's header, then each stage's `describe()` once.
/// @p plans are the translations of the instances the view was joined from, in any order.
/// @throws std::runtime_error if two instances of a stage describe themselves differently, or
///         the number of a stage's plans is not its width.
[[nodiscard]] std::string describe_joined(const stage_view& view,
                                          std::span<const sirius::Plan> plans);

}  // namespace sirius::test::starrocks
