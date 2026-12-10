// Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0
#include "plan/stage_plans.hpp"

#include "plan/stage_files.hpp"

namespace sirius::plan {

stage_plans read_stage_plans(const std::filesystem::path& dir, exchange::worker_t rank)
{
  stage_files::query_stages stages(dir);
  stage_files::document query_file(dir / "query.json");
  stage_plans mine;
  for (auto* stage : stage_files::list(query_file.root(), "stages")) {
    if (stage_files::number(stage, "cn") != rank) { continue; }
    auto const plan = stage_files::stage_plan(stage_files::text(stage, "file"), stages);
    sirius_plan_retain(const_cast<sirius_plan*>(plan.c_plan()));
    mine.plans.emplace_back(plan.c_plan());
  }
  if (mine.plans.empty()) {
    stage_files::fail(dir.string() + " has no stage for rank " + std::to_string(rank));
  }
  // The reader states the ranks of an edge when it reads the edge's sink.
  mine.edge_ranks = std::move(stages.edge_ranks);
  return mine;
}

}  // namespace sirius::plan
