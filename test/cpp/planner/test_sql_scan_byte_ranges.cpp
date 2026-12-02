// Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0

// scan_byte_ranges_state is filled by the Substrait path today. A host that plans a stage's body
// as SQL (a StarRocks fragment lowered to SQL text) registers its splits the same way, so the
// scan of a SQL-planned fragment must honour them too.

#include "exec/streaming_fragment.hpp"
#include "planner/substrait_scan_ranges.hpp"

#include <catch.hpp>
#include <duckdb.hpp>
#include <duckdb/main/query_result.hpp>
#include <utils/pipeline_conversion_test_utils.hpp>
#include <utils/sirius_test_env.hpp>

#include <cstdint>
#include <filesystem>
#include <map>
#include <string>
#include <vector>

using sirius::planner::scan_byte_range;
using sirius::planner::scan_byte_ranges_state;

TEST_CASE("a SQL-planned Parquet scan reads only the byte ranges registered for its file",
          "[planner][scan_byte_ranges]")
{
  REQUIRE(sirius::test::g_integration_env != nullptr);
  if (!sirius::test::g_integration_env->is_active()) { sirius::test::g_integration_env->resume(); }
  duckdb::Connection con(sirius::test::g_integration_env->make_connection());
  // 5 row groups.
  auto const path = (std::filesystem::path(SIRIUS_PROJECT_ROOT) /
                     "test/cpp/integration/data/parquet/lineitem.parquet")
                      .string();
  auto const size = static_cast<std::uint64_t>(std::filesystem::file_size(path));
  auto const sql  = "SELECT l_returnflag, count(*) AS cnt FROM read_parquet(['" + path +
                   "']) GROUP BY l_returnflag";

  /// Rows per l_returnflag when the scan is given @p ranges; every row of the file without any.
  auto const counts = [&](std::vector<scan_byte_range> ranges) {
    std::map<std::string, std::int64_t> result;
    auto& state = *con.context->registered_state;
    state.Remove(scan_byte_ranges_state::kStateKey);
    if (!ranges.empty()) {
      state.Insert(scan_byte_ranges_state::kStateKey,
                   duckdb::make_shared_ptr<scan_byte_ranges_state>(
                     std::map<std::string, std::vector<scan_byte_range>>{{path, ranges}}));
    }
    con.BeginTransaction();
    {
      sirius::exec::fragment_spec spec;
      spec.plan_source = sirius::test::sql_plan_source(sql);
      sirius::exec::streaming_fragment fragment(*con.context, std::move(spec));
      fragment.build();
      fragment.run();
      auto rows = fragment.take_result();
      REQUIRE_FALSE(rows->HasError());
      for (auto& chunk : rows->Collection().Chunks()) {
        for (duckdb::idx_t row = 0; row < chunk.size(); ++row) {
          REQUIRE(result
                    .emplace(chunk.GetValue(0, row).ToString(),
                             std::stoll(chunk.GetValue(1, row).ToString()))
                    .second);
        }
      }
    }
    con.Rollback();
    state.Remove(scan_byte_ranges_state::kStateKey);
    return result;
  };
  auto const total = [](std::map<std::string, std::int64_t> const& rows) {
    std::int64_t sum = 0;
    for (auto const& [key, count] : rows) {
      sum += count;
    }
    return sum;
  };
  auto const plus = [](std::map<std::string, std::int64_t> left,
                       std::map<std::string, std::int64_t> const& right) {
    for (auto const& [key, count] : right) {
      left[key] += count;
    }
    return left;
  };

  auto const whole  = counts({});
  auto const first  = counts({{0, size / 2}});
  auto const second = counts({{size / 2, size - size / 2}});
  // Two ranges of one file in one scan, as a leaf gets when the frontend gives it several splits
  // of a file, and the range between them.
  auto const third  = size / 3;
  auto const outer  = counts({{0, third}, {2 * third, size - 2 * third}});
  auto const middle = counts({{third, third}});

  CHECK(total(first) > 0);
  CHECK(total(second) > 0);
  CHECK(total(first) < total(whole));
  CHECK(plus(first, second) == whole);
  CHECK(total(middle) > 0);
  CHECK(plus(outer, middle) == whole);
}
