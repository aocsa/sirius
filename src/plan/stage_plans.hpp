// Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0
/** @file
 * @brief The plans of the stages that a stage folder states for one rank.
 *
 * The stage reader (plan/stage_files.hpp) builds its plans with the C++ plan wrapper, which is
 * C++23. This header keeps to the C plan API, so the engine's C++20 sources can run a stage
 * folder.
 */
#pragma once

#include "exchange/fabric.hpp"

#include <sirius-c/plan/plan.h>

#include <cstdint>
#include <filesystem>
#include <map>
#include <memory>
#include <vector>

namespace sirius::plan {

struct stage_plans {
  struct release {
    void operator()(const sirius_plan* plan) const noexcept
    {
      sirius_plan_release(const_cast<sirius_plan*>(plan));
    }
  };
  /// In the order of the folder's stage list, which has senders before receivers: the order to
  /// hand them to a plan::execution in.
  std::vector<std::unique_ptr<const sirius_plan, release>> plans;
  /// plan::execution_bindings::edge_ranks for the edges these plans send on.
  std::map<std::uint32_t, std::vector<exchange::worker_t>> edge_ranks;
};

/// Reads `query.json` of @p dir and builds the plan of each stage that it states for @p rank.
/// @throws std::runtime_error on a file that cannot be read or does not state a stage, and when
///         the folder has no stage for @p rank.
[[nodiscard]] stage_plans read_stage_plans(const std::filesystem::path& dir,
                                           exchange::worker_t rank);

}  // namespace sirius::plan
