// Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0
/** @file
 * @brief One fragment instance as a StarRocks frontend (FE) sends it, read from the JSON that
 * `fixtures/weather-4cn/thrift_to_json.py` writes for a recorded `TExecPlanFragmentParams`.
 *
 * Only the fields the recorded GROUP BY query uses are read. A plan node type, sink type or
 * expression this reader does not know is an error, not a skip, and so is a plan node with a
 * limit or a predicate.
 */
#pragma once

#include <compare>
#include <cstdint>
#include <filesystem>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace sirius::test::starrocks {

struct fe_unique_id {
  std::int64_t hi{};
  std::int64_t lo{};
  auto operator<=>(const fe_unique_id&) const = default;
};

struct fe_address {
  std::string hostname;
  int port{};
  auto operator<=>(const fe_address&) const = default;
};

/// A slot of the descriptor table: one column of one tuple.
struct fe_slot {
  int id{};
  int tuple{};
  std::string name;  ///< `colName`; empty for a slot the FE did not name.
  std::string type;  ///< The FE's scalar type name: `VARCHAR`, `BIGINT`, ...
  bool nullable{};
};

struct fe_slot_ref {
  int slot_id{};
  int tuple_id{};
  auto operator<=>(const fe_slot_ref&) const = default;
};

struct fe_aggregate_function {
  std::string name;                    ///< `count`, `sum`, ...
  bool is_merge{};                     ///< `agg_expr.is_merge_agg`: merges a partial state.
  std::vector<fe_slot_ref> arguments;  ///< Empty for `count(*)`.
};

struct fe_aggregation {
  std::vector<fe_slot_ref> grouping;
  std::vector<fe_aggregate_function> functions;
  bool need_finalize{};
  int intermediate_tuple_id{};
  int output_tuple_id{};
};

struct fe_file_scan {
  int tuple_id{};
};

struct fe_exchange {
  std::vector<int> input_row_tuples;
};

/// A plan node. Exactly one of the three payloads is set.
struct fe_plan_node {
  int id{};
  int num_children{};
  std::optional<fe_aggregation> aggregation;
  std::optional<fe_file_scan> file_scan;
  std::optional<fe_exchange> exchange;
};

/// The fragment's sink: a data stream sink to exchange node `dest_node_id`, or the result sink.
struct fe_output_sink {
  bool is_result{};
  std::vector<fe_slot_ref> output_exprs;  ///< Result sink: the slots returned, in order.
  int dest_node_id{};
  std::string partition_type;  ///< `HASH_PARTITIONED`, `UNPARTITIONED`, ...
  std::vector<fe_slot_ref> partition_exprs;
};

struct fe_destination {
  fe_unique_id fragment_instance_id;
  fe_address brpc_server;
  auto operator<=>(const fe_destination&) const = default;
};

struct fe_file_range {
  std::string path;  ///< As the FE wrote it, with its `file:` prefix.
  std::int64_t offset{};
  std::int64_t length{};
};

/// One scan range of a scan node. The FE can put several byte ranges in one.
struct fe_scan_range {
  int node_id{};
  std::vector<fe_file_range> files;
};

struct fe_fragment {
  fe_unique_id query_id;
  fe_unique_id fragment_instance_id;
  int sender_id{};
  std::vector<fe_plan_node> nodes;  ///< Pre-order, as the FE sends them.
  std::vector<fe_slot> slots;
  fe_output_sink sink;
  std::vector<fe_destination> destinations;
  std::map<int, int> per_exch_num_senders;  ///< Exchange node id to its number of senders.
  std::vector<fe_scan_range> scan_ranges;
};

/// @throws std::runtime_error naming what is missing, malformed or not known to this reader.
[[nodiscard]] fe_fragment parse_fe_fragment(std::string_view json);

/// @throws std::runtime_error if @p path cannot be read, and as parse_fe_fragment() does.
[[nodiscard]] fe_fragment load_fe_fragment(const std::filesystem::path& path);

}  // namespace sirius::test::starrocks
