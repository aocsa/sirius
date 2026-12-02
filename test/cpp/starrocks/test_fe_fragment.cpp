// Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0
#include "starrocks/fe_fragment.hpp"

#include <catch.hpp>

#include <algorithm>
#include <filesystem>
#include <fstream>
#include <map>
#include <set>
#include <sstream>
#include <string>
#include <vector>

using Catch::Matchers::ContainsSubstring;
using namespace sirius::test::starrocks;

namespace {

std::filesystem::path fixture(const std::string& name)
{
  return std::filesystem::path(SIRIUS_PROJECT_ROOT) / "test/cpp/starrocks/fixtures/weather-4cn" /
         (name + ".json");
}

std::string read(const std::filesystem::path& path)
{
  std::ifstream file(path);
  REQUIRE(file);
  std::ostringstream content;
  content << file.rdbuf();
  return content.str();
}

}  // namespace

TEST_CASE("the 7 recorded weather fragments load as 4 leaves, 2 merges and 1 gather",
          "[starrocks][fe_fragment]")
{
  std::vector<fe_fragment> leaves;
  for (const auto* name : {"leaf-0", "leaf-1", "leaf-2", "leaf-3"}) {
    leaves.push_back(load_fe_fragment(fixture(name)));
  }
  std::vector<fe_fragment> merges;
  for (const auto* name : {"merge-0", "merge-1"}) {
    merges.push_back(load_fe_fragment(fixture(name)));
  }
  auto const gather = load_fe_fragment(fixture("gather"));

  std::set<fe_unique_id> instances{gather.fragment_instance_id};
  std::size_t scan_ranges = 0;
  std::map<std::string, std::vector<std::pair<std::int64_t, std::int64_t>>> spans;
  for (auto const& leaf : leaves) {
    // Aggregate over a file scan, hashed to the two merge instances through exchange 2.
    REQUIRE(leaf.nodes.size() == 2);
    REQUIRE(leaf.nodes[0].aggregation.has_value());
    CHECK(leaf.nodes[0].num_children == 1);
    CHECK_FALSE(leaf.nodes[0].aggregation->need_finalize);
    REQUIRE(leaf.nodes[0].aggregation->functions.size() == 1);
    CHECK(leaf.nodes[0].aggregation->functions[0].name == "count");
    CHECK_FALSE(leaf.nodes[0].aggregation->functions[0].is_merge);
    CHECK(leaf.nodes[0].aggregation->functions[0].arguments.empty());
    CHECK(leaf.nodes[0].aggregation->grouping == std::vector<fe_slot_ref>{{1, 0}});
    REQUIRE(leaf.nodes[1].file_scan.has_value());
    CHECK(leaf.nodes[1].file_scan->tuple_id == 0);
    CHECK_FALSE(leaf.sink.is_result);
    CHECK(leaf.sink.dest_node_id == 2);
    CHECK(leaf.sink.partition_type == "HASH_PARTITIONED");
    CHECK(leaf.sink.partition_exprs == std::vector<fe_slot_ref>{{1, 2}});
    CHECK(leaf.destinations.size() == 2);
    CHECK(leaf.destinations == leaves[0].destinations);
    CHECK(leaf.per_exch_num_senders.empty());
    CHECK(leaf.query_id == gather.query_id);
    instances.insert(leaf.fragment_instance_id);
    scan_ranges += leaf.scan_ranges.size();
    for (auto const& range : leaf.scan_ranges) {
      CHECK(range.node_id == 0);
      for (auto const& file : range.files) {
        spans[file.path].emplace_back(file.offset, file.length);
      }
    }
  }
  CHECK(leaves[0].sender_id == 0);
  CHECK(leaves[3].sender_id == 3);

  // 31 scan ranges; three of them hold two byte ranges, and the 34 byte ranges cover each of
  // the 4 files once, end to end.
  CHECK(scan_ranges == 31);
  REQUIRE(spans.size() == 4);
  std::size_t byte_ranges = 0;
  for (auto& [path, ranges] : spans) {
    CHECK_THAT(path, ContainsSubstring("file:/tmp/aocsa-plans/big/part-"));
    std::sort(ranges.begin(), ranges.end());
    std::int64_t end = 0;
    for (auto const& [offset, length] : ranges) {
      CHECK(offset == end);
      end = offset + length;
    }
    byte_ranges += ranges.size();
  }
  CHECK(byte_ranges == 34);

  for (auto const& merge : merges) {
    // Aggregate over exchange 2 with 4 senders, sent to the gather instance through exchange 4.
    REQUIRE(merge.nodes.size() == 2);
    REQUIRE(merge.nodes[0].aggregation.has_value());
    CHECK(merge.nodes[0].aggregation->need_finalize);
    REQUIRE(merge.nodes[0].aggregation->functions.size() == 1);
    CHECK(merge.nodes[0].aggregation->functions[0].is_merge);
    CHECK(merge.nodes[0].aggregation->functions[0].arguments == std::vector<fe_slot_ref>{{10, 2}});
    REQUIRE(merge.nodes[1].exchange.has_value());
    CHECK(merge.nodes[1].id == 2);
    CHECK(merge.nodes[1].exchange->input_row_tuples == std::vector<int>{2});
    CHECK(merge.per_exch_num_senders == std::map<int, int>{{2, 4}});
    CHECK(merge.sink.dest_node_id == 4);
    CHECK(merge.sink.partition_type == "UNPARTITIONED");
    REQUIRE(merge.destinations.size() == 1);
    CHECK(merge.destinations[0].fragment_instance_id == gather.fragment_instance_id);
    CHECK(merge.scan_ranges.empty());
    instances.insert(merge.fragment_instance_id);
  }
  // The leaves' destinations are the two merge instances, in the FE's order.
  CHECK(leaves[0].destinations[0].fragment_instance_id == merges[0].fragment_instance_id);
  CHECK(leaves[0].destinations[1].fragment_instance_id == merges[1].fragment_instance_id);
  CHECK(leaves[0].destinations[0].brpc_server == fe_address{"127.0.0.1", 8260});
  CHECK(leaves[0].destinations[1].brpc_server == fe_address{"127.0.0.1", 8160});

  REQUIRE(gather.nodes.size() == 1);
  REQUIRE(gather.nodes[0].exchange.has_value());
  CHECK(gather.nodes[0].id == 4);
  CHECK(gather.per_exch_num_senders == std::map<int, int>{{4, 2}});
  CHECK(gather.sink.is_result);
  CHECK(gather.sink.output_exprs == std::vector<fe_slot_ref>{{1, 3}, {10, 3}});
  CHECK(gather.destinations.empty());

  CHECK(instances.size() == 7);

  // Slot 1 of the scan's tuple is the column the query groups by; the aggregate's tuples carry
  // the same slot id without a name, and the count in slot 10.
  auto const& slots = gather.slots;
  auto const slot   = [&](int tuple, int id) {
    auto found = std::find_if(slots.begin(), slots.end(), [&](auto const& candidate) {
      return candidate.tuple == tuple && candidate.id == id;
    });
    REQUIRE(found != slots.end());
    return *found;
  };
  CHECK(slot(0, 1).name == "RainToday");
  CHECK(slot(0, 1).type == "VARCHAR");
  CHECK(slot(0, 1).nullable);
  CHECK(slot(2, 1).name.empty());
  CHECK(slot(2, 10).type == "BIGINT");
  CHECK_FALSE(slot(3, 10).nullable);
}

TEST_CASE("a plan node type the reader does not know is an error", "[starrocks][fe_fragment]")
{
  auto json           = read(fixture("leaf-0"));
  const std::string a = "\"node_type\": \"FILE_SCAN_NODE\"";
  auto const at       = json.find(a);
  REQUIRE(at != std::string::npos);
  json.replace(at, a.size(), "\"node_type\": \"OLAP_SCAN_NODE\"");
  CHECK_THROWS_WITH(parse_fe_fragment(json), ContainsSubstring("OLAP_SCAN_NODE"));
  // A limit is not read, so a plan node that has one is refused.
  json                    = read(fixture("leaf-0"));
  const std::string limit = "\"limit\": -1";
  auto const limit_at     = json.find(limit);
  REQUIRE(limit_at != std::string::npos);
  json.replace(limit_at, limit.size(), "\"limit\": 10");
  CHECK_THROWS_WITH(parse_fe_fragment(json), ContainsSubstring("limit"));
  CHECK_THROWS_WITH(parse_fe_fragment("{}"), ContainsSubstring("fragment"));
  CHECK_THROWS_WITH(parse_fe_fragment("not json"), ContainsSubstring("not JSON"));
}
