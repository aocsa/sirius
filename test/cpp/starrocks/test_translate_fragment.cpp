// Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0
#include "starrocks/translate_fragment.hpp"

#include <catch.hpp>

#include <filesystem>
#include <optional>
#include <string>
#include <utility>
#include <vector>

using Catch::Matchers::ContainsSubstring;
using namespace sirius::test::starrocks;

namespace {

/// The 7 recorded instances: 4 leaves, 2 merges, the gather.
std::vector<fe_fragment> weather_fragments()
{
  std::vector<fe_fragment> fragments;
  for (const auto* name :
       {"leaf-0", "leaf-1", "leaf-2", "leaf-3", "merge-0", "merge-1", "gather"}) {
    fragments.push_back(load_fe_fragment(std::filesystem::path(SIRIUS_PROJECT_ROOT) /
                                         "test/cpp/starrocks/fixtures/weather-4cn" /
                                         (std::string(name) + ".json")));
  }
  return fragments;
}

std::vector<sirius::Plan> translate_all(const std::vector<fe_fragment>& fragments,
                                        const stage_view& view)
{
  std::vector<sirius::Plan> plans;
  for (auto const& fragment : fragments) {
    plans.push_back(translate_fragment(fragment, view));
  }
  return plans;
}

}  // namespace

TEST_CASE("the 7 weather fragments translate to the stages stage_plan.rs prints",
          "[starrocks][translate_fragment]")
{
  auto const fragments = weather_fragments();
  auto const view      = stage_view::join(fragments);
  auto const plans     = translate_all(fragments, view);

  // What `describes_the_weather_query_on_four_cns` in the StarRocks plan translator's
  // tests/stage_plan.rs expects for the same fixtures.
  CHECK(describe_joined(view, plans) ==
        "worker sets: frag2[4], frag1[2], frag0[1]\n"
        "bindings:    frag2 -> [?, ?, ?, ?]   frag1 -> [127.0.0.1:8260, 127.0.0.1:8160]   "
        "frag0 -> [127.0.0.1:8160]\n"
        "\n"
        "Stage S1 on frag2[4]\n"
        "ExchangeSink x2 hash(RainToday) -> S2 [frag1#0..1]\n"
        "└─ Aggregate partial keys=[RainToday] measures=[count(*)]\n"
        "   └─ Scan FILES [RainToday]  shards=explicit_splits\n"
        "Stage S2 on frag1[2]\n"
        "ExchangeSink x4 gather -> S3 [frag0#0]\n"
        "└─ Aggregate final keys=[RainToday] measures=[count(*)]\n"
        "   └─ ExchangeSource x2 <- S1 senders=[frag2#0..3]\n"
        "Stage S3 on frag0[1]\n"
        "Output \"result\"\n"
        "└─ ExchangeSource x4 <- S2 senders=[frag1#0..1]\n");

  // Each instance is its own worker of its stage: leaves by sender id, a receiver by its place
  // among its senders' destinations.
  std::vector<std::size_t> workers;
  for (auto const& plan : plans) {
    workers.push_back(plan.worker().value());
  }
  CHECK(workers == std::vector<std::size_t>{0, 1, 2, 3, 0, 1, 0});

  // A leaf's scan carries the byte ranges the FE gave that instance, and reads one column.
  auto const scan = plans[3].root().input().value().input().value();
  CHECK(scan.kind() == sirius::PlanNodeKind::parquet_split_scan);
  CHECK(scan.schema().size() == 1);
  CHECK(scan.schema().field(0).value().type == sirius::DataType::string);
  // What crosses exchange 2: the key and the partial count.
  auto const state = plans[4].root().input().value().input().value().schema();
  REQUIRE(state.size() == 2);
  CHECK(state.field(0).value().name == "RainToday");
  CHECK(state.field(1).value().type == sirius::DataType::int64);
}

TEST_CASE("a receiver whose sender count disagrees with the senders present is refused",
          "[starrocks][translate_fragment]")
{
  auto fragments  = weather_fragments();
  auto const view = stage_view::join(fragments);

  // merge-0 told that 3 instances send to exchange 2, where 4 leaves do.
  fragments[4].per_exch_num_senders[2] = 3;
  CHECK_THROWS_WITH(stage_view::join(fragments),
                    ContainsSubstring("exchange 2") && ContainsSubstring("expects 3 senders") &&
                      ContainsSubstring("4 sender instances"));
  // Translated against the view of the unbroken fixtures, its plan says 3 senders, so the two
  // instances of S2 no longer describe the same stage.
  auto const broken = translate_all(fragments, view);
  CHECK_THAT(broken[4].describe().value(), ContainsSubstring("senders=[frag2#0..2]"));
  CHECK_THROWS_WITH(describe_joined(view, broken), ContainsSubstring("stage S2 disagree"));

  // A leaf that lost a destination disagrees with the other senders of exchange 2.
  fragments = weather_fragments();
  fragments[0].destinations.pop_back();
  CHECK_THROWS_WITH(stage_view::join(fragments), ContainsSubstring("disagree on the destinations"));
}

TEST_CASE("a fragment outside the recorded shapes is refused, not translated in part",
          "[starrocks][translate_fragment]")
{
  auto const good = weather_fragments();
  auto const view = stage_view::join(good);

  // An aggregate where the scan is: it has no node under it.
  auto leaf                 = good[0];
  leaf.nodes[1].file_scan   = std::nullopt;
  leaf.nodes[1].aggregation = leaf.nodes[0].aggregation;
  CHECK_THROWS_WITH(translate_fragment(leaf, view), ContainsSubstring("has no input"));

  // A result that returns its columns in another order: the output node cannot say that.
  auto gather = good[6];
  REQUIRE(gather.sink.output_exprs.size() == 2);
  std::swap(gather.sink.output_exprs[0], gather.sink.output_exprs[1]);
  CHECK_THROWS_WITH(translate_fragment(gather, view), ContainsSubstring("in order"));

  // An aggregate function other than count.
  auto summed                                    = good[0];
  summed.nodes[0].aggregation->functions[0].name = "max";
  CHECK_THROWS_WITH(translate_fragment(summed, view), ContainsSubstring("max"));
}
