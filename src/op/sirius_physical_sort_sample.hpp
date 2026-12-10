/*
 * Copyright 2025, Sirius Contributors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#pragma once

#include "op/cross_worker_sort_boundaries.hpp"
#include "op/sirius_physical_operator.hpp"
#include "op/sirius_physical_order.hpp"
#include "op/sort_key_sample.hpp"
#include "sirius_config.hpp"

#include <cudf/column/column.hpp>
#include <cudf/table/table.hpp>
#include <cudf/table/table_view.hpp>
#include <cudf/types.hpp>

#include <rmm/device_buffer.hpp>
#include <rmm/resource_ref.hpp>

#include <cucascade/memory/memory_space.hpp>

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string_view>
#include <vector>

namespace sirius {
namespace exec {
class query_lifecycle_registry;
}  // namespace exec

namespace op {

/**
 * @brief What SORT_SAMPLE derives the number of range partitions from, besides the data size
 *
 * Set by the plan generator; the defaults describe an operator built without an engine context.
 */
struct sort_partition_policy {
  //! false: the previous rule, data bytes over max_sort_partition_memory_fraction of the GPU
  //! memory free when the boundaries are computed (SET sort_partition_auto_sizing = false)
  bool auto_sizing = true;
  //! Merge tasks one GPU runs at once: the executor threads per GPU (0 = unknown)
  std::size_t merge_concurrency = 0;
  //! GPUs the query runs on
  std::size_t num_gpus = 1;
  //! Every partition takes the one-shot merge (sort_merge_mode = 'one_shot'), which holds a whole
  //! partition, its merge temporaries and its output on one GPU
  bool one_shot_only = false;
  //! Every partition takes the windowed merge (sort_merge_mode = 'windowed')
  bool windowed_only = false;
  //! In 'auto' mode, the largest partition (bytes) that takes the one-shot merge; larger ones are
  //! merged in windows (0 = unknown). Set when neither flag above is.
  std::size_t auto_one_shot_partition_bytes = 0;
};

//! Inputs of compute_sort_partition_sizing()
struct sort_partition_sizing_input {
  std::size_t data_bytes          = 0;  ///< estimated bytes of the whole sort input
  std::size_t data_rows           = 0;  ///< estimated rows of the whole sort input (0 = unknown)
  std::size_t avg_batch_bytes     = 0;  ///< average bytes of one sorted input batch (0 = unknown)
  std::size_t gpu_capacity_bytes  = 0;  ///< memory limit of one GPU
  std::size_t gpu_available_bytes = 0;  ///< GPU memory free right now (previous rule only)
  std::size_t max_partition_bytes_override = 0;  ///< max_sort_partition_bytes (0 = automatic)
  double memory_fraction                   = config::DEFAULT_MAX_SORT_PARTITION_MEMORY_FRACTION;
  sort_partition_policy policy;
};

//! Result of compute_sort_partition_sizing()
struct sort_partition_sizing {
  std::size_t num_partitions      = 1;
  std::size_t max_partition_bytes = 0;         ///< the byte bound applied (0 = none)
  const char* rule                = "single";  ///< the term that decided the count, for the log
};

//! Share of a GPU's memory limit per partition when the sort does not fit the GPUs (the data and
//! its sorted copy exceed their limits, so runs are spilled while the sort is still producing
//! them). Smaller partitions then keep more of each merge on the GPU: with the limit at half the
//! data, a tenth of the limit per partition merged faster than a third or a fifth.
inline constexpr double kSortPartitionSpillFraction = 0.10;

//! How far above the one-shot threshold of 'auto' mode partitions are kept when they are meant to
//! be merged in windows: range partitions are not equal in size and the data size is an estimate,
//! so partitions sized just above the threshold would partly fall under it.
inline constexpr double kSortPartitionWindowedRouteMargin = 1.2;

//! Smallest partition the concurrency term creates: it never cuts the data into partitions
//! smaller than this just to give every merge thread one.
inline constexpr std::size_t kSortPartitionMinConcurrencyBytes = std::size_t{2} << 30;

//! Smallest piece (input batch bytes / partitions) the concurrency term accepts: below it every
//! batch is cut into pieces whose per-piece handling costs more than the merge gains.
inline constexpr std::size_t kSortPartitionMinPieceBytes = std::size_t{4} << 20;

//! Most partitions the concurrency term asks for: more than one per executor thread of a GPU
//! (4 by default) did not merge faster on 2 or 4 GPUs.
inline constexpr std::size_t kSortPartitionMaxConcurrency = 4;

//! Rows per partition the automatic sizing aims below: three quarters of the cuDF column limit
//! (2^31 - 1 rows), leaving room for partitions that come out larger than the sample predicts.
inline constexpr std::size_t kSortPartitionMaxRows = (std::size_t{1} << 31) / 4 * 3;

//! One-shot merges the automatic sizing leaves room for on one GPU at the same time
inline constexpr std::size_t kSortPartitionOneShotConcurrentMerges = 2;

/**
 * @brief Number of range partitions for a sort of the given size
 *
 * max_sort_partition_bytes, when set, decides alone: ceil(data / override). Otherwise, with
 * policy.auto_sizing off, the previous rule applies: ceil(data / (fraction x free GPU memory)).
 * With auto sizing the count is the largest of
 *  - memory: ceil(data / (fraction x GPU memory limit)) while the data and its sorted copy fit the
 *    GPUs (2 x data <= limit x policy.num_gpus); beyond that, ceil(data /
 *    (kSortPartitionSpillFraction x limit)). Both use the limit, not the free memory of one
 *    moment, so the count does not change from run to run;
 *  - one-shot (policy.one_shot_only): a one-shot merge needs 3 x partition bytes + 8 bytes per row
 *    on the GPU, so partitions are at most limit / ((3 + 8 / row width) x 2 concurrent merges);
 *  - rows, where partitions take the one-shot merge (policy.one_shot_only, or 'auto' mode with
 *    partitions at or below policy.auto_one_shot_partition_bytes): ceil(rows /
 *    kSortPartitionMaxRows), because a one-shot merge makes one cuDF table of the partition;
 *  - concurrency (policy.windowed_only on more than one GPU): one partition per merge task a GPU
 *    runs at once (min(policy.merge_concurrency, kSortPartitionMaxConcurrency)), but no partition
 *    smaller than kSortPartitionMinConcurrencyBytes and no piece of an input batch smaller than
 *    kSortPartitionMinPieceBytes. On one GPU more partitions than the memory term gives do not
 *    merge faster.
 *
 * In 'auto' mode the count is then lowered, if needed, so that the partitions do not all fall
 * under the one-shot threshold when their one-shot merges cannot run at once: several partitions
 * at or below policy.auto_one_shot_partition_bytes are only kept when
 * min(partitions, policy.merge_concurrency) one-shot merges fit the GPU limit together; otherwise
 * the count becomes the largest one whose partitions are at least
 * kSortPartitionWindowedRouteMargin times the threshold, and so are merged in windows.
 */
[[nodiscard]] sort_partition_sizing compute_sort_partition_sizing(
  const sort_partition_sizing_input& input);

//! Whether SORT_PARTITION may split rows that equal a range boundary across ranges.
//!
//! A plain ORDER BY passes `yes`: a run of equal keys larger than a range is then spread over
//! several ranges, and any split of rows equal on the full sort key is still sorted. A sort that
//! assembles window partitions passes `no`: every row of a partition must reach one range.
enum class split_equal_keys : uint8_t { no, yes };

class sirius_physical_sort_sample : public sirius_physical_operator {
 public:
  struct range_sample_stats {
    bool complete_input               = false;
    std::size_t sample_batches        = 0;
    std::size_t sample_rows           = 0;
    std::size_t sample_key_rows       = 0;
    std::size_t sample_stride         = 1;
    std::size_t sample_bytes          = 0;
    std::size_t estimated_total_bytes = 0;
    std::string_view est_source       = "planner";
    std::size_t target_range_bytes    = 0;
    std::size_t num_ranges            = 1;
    // Unset if counting failed with an error the task would retry on.
    std::optional<std::size_t> repeated_boundaries = 0;
    bool split_equal_keys                          = false;
    std::size_t split_boundaries                   = 0;
  };

  [[nodiscard]] range_sample_stats const& get_range_sample_stats() const noexcept
  {
    return _range_stats;
  }
  [[nodiscard]] std::uint64_t get_input_batch_count() const noexcept
  {
    return _input_batches.load(std::memory_order_relaxed);
  }
  [[nodiscard]] sirius::OrderPreservationType output_order_preservation() const override
  {
    return sirius::OrderPreservationType::NO_ORDER;
  }

  //! Where the boundary work stands. With a cross-worker hook it takes two tasks, SHARING then
  //! SCHEDULED, with no task while the other processes' samples are awaited (SHARED). Without
  //! one it takes one task: NOT_DONE, SCHEDULED, DONE.
  enum class BoundaryState : uint8_t {
    NOT_DONE,
    SHARING,    //!< The task that gives this process's sample is claimed.
    SHARED,     //!< This process's sample is given.
    SCHEDULED,  //!< The task that makes the boundaries is claimed.
    DONE
  };

  static constexpr const SiriusPhysicalOperatorType TYPE = SiriusPhysicalOperatorType::SORT_SAMPLE;

  //! @p split has no default: every caller chooses whether equal keys may be split.
  sirius_physical_sort_sample(
    sirius_physical_order* order_by,
    op::split_equal_keys split,
    uint64_t sort_sample_bytes           = config::DEFAULT_SORT_SAMPLE_BYTES,
    uint64_t max_partition_bytes         = 0,
    double max_partition_memory_fraction = config::DEFAULT_MAX_SORT_PARTITION_MEMORY_FRACTION);

  sirius_physical_sort_sample(
    duckdb::vector<sirius::logical_type> types,
    duckdb::vector<duckdb::BoundOrderByNode> orders,
    std::size_t estimated_cardinality,
    op::split_equal_keys split,
    uint64_t sort_sample_bytes           = config::DEFAULT_SORT_SAMPLE_BYTES,
    uint64_t max_partition_bytes         = 0,
    double max_partition_memory_fraction = config::DEFAULT_MAX_SORT_PARTITION_MEMORY_FRACTION);

  ~sirius_physical_sort_sample() override;

  //! Order specification (copied from ORDER_BY) — determines which columns to sample
  duckdb::vector<duckdb::BoundOrderByNode> orders;

  //! How the partition count is chosen; set by the plan generator before execution
  void set_partition_policy(const sort_partition_policy& policy) { _partition_policy = policy; }
  [[nodiscard]] const sort_partition_policy& partition_policy() const { return _partition_policy; }

  //! Input bytes to see before the boundaries are chosen; 0 waits for all the input. Input that
  //! ends first is used whole.
  [[nodiscard]] uint64_t sort_sample_bytes() const noexcept { return _sort_sample_bytes; }
  //! Max partition bytes, or 0 to size partitions from the GPU memory fraction.
  [[nodiscard]] size_t max_partition_bytes_override() const noexcept
  {
    return _max_partition_bytes_override;
  }
  //! Fraction of a GPU's memory limit per partition.
  [[nodiscard]] double max_partition_memory_fraction() const noexcept
  {
    return _max_partition_memory_fraction;
  }

  /// Set the number of leading sort keys that range boundaries are sampled and compared on.
  ///
  /// By default all keys are used. A boundary row holds only these keys, and SORT_PARTITION
  /// compares only these keys when it cuts a batch. The count does not change how ties are
  /// treated: see get_partition_boundaries().
  ///
  /// Splitting equal keys needs boundaries on every sort key, so a shorter prefix is only valid
  /// with split_equal_keys::no.
  ///
  /// @throws std::invalid_argument if @p count is zero or larger than the number of sort keys, or
  /// smaller than it while equal keys are split.
  void set_boundary_key_count(std::size_t count);

  /// Number of leading sort keys the range boundaries are computed and compared on.
  [[nodiscard]] std::size_t boundary_key_count() const
  {
    return _boundary_key_count.value_or(orders.size());
  }

 public:
  bool is_source() const override { return true; }
  // SORT_SAMPLE is not a pipeline sink — it runs as an intermediate operator in the
  // SORT_PARTITION pipeline, so the tree-based build matches the legacy 3-pipeline shape.
  bool is_sink() const override { return false; }

  std::unique_ptr<operator_data> execute(const operator_data& input_data,
                                         ::cuda::stream_ref stream) override;

  /**
   * @brief The key rows the boundaries are picked from.
   *
   * The SORT_KEY_SAMPLE that ends the producing pipeline adds the key rows of every sorted batch
   * before the batch reaches this operator's input port. Nothing is kept once the boundaries are
   * chosen.
   */
  [[nodiscard]] std::shared_ptr<sort_key_sample> const& key_sample() const noexcept
  {
    return _key_sample;
  }

  //! The input whose key rows have been added so far.
  [[nodiscard]] sort_key_sample::totals sampled_input() const { return _key_sample->seen(); }

  //! Cap on the key rows kept for the boundaries. Set while planning, before key_sample() is
  //! given to the SORT_KEY_SAMPLE.
  //! @throws std::logic_error once key_sample() is shared, a batch was added or the boundary task
  //! was claimed.
  void set_max_sample_key_rows(std::size_t rows)
  {
    if (boundary_state() != BoundaryState::NOT_DONE || _key_sample.use_count() != 1 ||
        _key_sample->seen().batches != 0) {
      throw std::logic_error(
        "[sirius_physical_sort_sample::set_max_sample_key_rows] the plan cannot change during "
        "execution");
    }
    _key_sample = std::make_shared<sort_key_sample>(rows);
  }

  //! READY for the boundary task once the input has ended, or once key rows of sort_sample_bytes()
  //! of it were added when that is not 0; afterwards as the base class. With a cross-worker hook,
  //! READY again for the task that makes the boundaries once every process has shared its sample.
  std::optional<task_creation_hint> get_next_task_hint() override;

  //! One batch for the boundary task, which reads its sample from key_sample(), then one batch at
  //! a time. With a cross-worker hook the two boundary tasks take no batch
  //! (input_free_operator_data), so the batches stay in the port until the boundaries are made.
  //! A boundary task stays out of the pipeline's memory history: see
  //! no_history_peak_memory_estimate().
  //! @throws what made the hook's sharing fail, in place of the task that makes the boundaries.
  std::unique_ptr<operator_data> get_next_task_input_data() override;

  /**
   * @brief The partition boundaries (P-1 rows, each holding the first boundary_key_count() sort
   * key columns) as a table on the caller's GPU
   *
   * The boundaries are computed once, on the GPU that ran the boundary task (from this operator's
   * sample, or by the cross-worker hook from every process's sample), and kept in host memory.
   * Each GPU that partitions batches gets its own device copy, uploaded on first use and complete
   * (its stream synchronised) before any caller sees it, so the returned view can be read by
   * kernels on @p space 's device from any stream. The view stays valid until
   * clear_partition_boundaries().
   *
   * Without equal-key splitting, SORT_PARTITION cuts a batch before the first row not less than
   * each boundary, so rows that are equal on the boundary keys always land in the same range. A
   * repeated boundary could then only yield an empty range, so repeats are removed and P counts
   * distinct boundaries (unless removing them hits an error the task would retry on: then the
   * repeats stay). The first range can still be empty, when the first boundary is the smallest
   * key in the input.
   *
   * When splitting equal keys, get_equal_key_fractions() gives the fraction of matching rows
   * preceding each boundary. Repeated boundaries are then different cuts and all of them stay.
   *
   * Must be called with @p space 's device current, after boundaries_computed() returned true and
   * only when get_num_partitions() > 1.
   *
   * @param space  GPU memory space of the batch being partitioned; the copy is allocated from it
   * @param stream Stream used for the one-time upload
   */
  cudf::table_view get_partition_boundaries(cucascade::memory::memory_space& space,
                                            ::cuda::stream_ref stream);

  //! Number of boundary rows (get_num_partitions() - 1, or 0 for a single partition)
  size_t num_boundary_rows() const { return _host_boundaries ? _host_boundaries->num_rows : 0; }
  //! Fraction of the rows equal to each boundary that precede it; empty when the boundaries
  //! carry none.
  [[nodiscard]] std::vector<double> const& get_equal_key_fractions() const noexcept
  {
    return _equal_key_fractions;
  }

  //! Get the computed number of partitions
  size_t get_num_partitions() const { return _num_partitions; }

  //! Whether boundaries have been computed
  bool boundaries_computed() const
  {
    return _boundary_state.load(std::memory_order_acquire) == BoundaryState::DONE;
  }

  //! Release the host copy of the partition boundaries and every per-GPU copy
  void clear_partition_boundaries();

  //! Boundaries come from @p hook instead of this operator's sample alone. Set while planning.
  //! The processes weight their samples by sort_sample_bytes(), so a sort left at 0 takes
  //! @p sample_bytes of input instead, unless that is 0 too.
  //! @throws std::logic_error once the boundary task has been claimed.
  void set_cross_worker_boundaries(std::shared_ptr<cross_worker_sort_boundaries> hook,
                                   uint64_t sample_bytes = 0);
  //! Whether rows equal to a boundary may be split across ranges. Fixed at construction. A
  //! cross-worker hook is asked for the same split inside this process's range.
  [[nodiscard]] op::split_equal_keys split_equal_keys() const noexcept { return _split_equal_keys; }
  //! The hook set by set_cross_worker_boundaries(), or null when this operator's sample stands
  //! alone.
  [[nodiscard]] cross_worker_sort_boundaries* cross_worker_boundaries() const noexcept
  {
    return _cross_worker_boundaries.get();
  }

  //! The hook's wake-up schedules this operator's pipeline under a work lease of @p lifecycle:
  //! it comes from a thread that does not hold the plan.
  void set_query_lifecycle(exec::query_lifecycle_registry& lifecycle);

  //! The pipeline the hook's wake-up schedules.
  void set_pipeline(std::shared_ptr<pipeline::sirius_pipeline> pipeline) override;

  //! With a hook the boundary tasks are owed, input or not, until the boundaries are made.
  [[nodiscard]] bool all_ports_empty() override;

  //! Bytes of sorted runs waiting to be partitioned at which the local sort producing them is
  //! given no further task (`input_backlogged()`); the range partitioning is then also scheduled
  //! ahead of that sort, so a run is cut as soon as it exists instead of waiting behind the sorts
  //! still queued. 0 (the default): plan order, and the producer is never held back.
  void set_input_backlog_bytes(std::size_t bytes) noexcept { _input_backlog_bytes = bytes; }
  [[nodiscard]] std::size_t input_backlog_bytes() const noexcept { return _input_backlog_bytes; }
  [[nodiscard]] bool runs_ahead_of_producer() const noexcept override
  {
    // Not where the boundaries come from every worker: there the runs wait for the other workers.
    return _input_backlog_bytes != 0 && !_cross_worker_boundaries;
  }

  //! Whether `input_backlog_bytes()` of runs are waiting while the producer is still running:
  //! the parked runs plus, at their average size, the producer's unfinished tasks. Never before
  //! the boundaries exist, when the runs wait for the sample and not for a task, and never with
  //! cross-worker boundaries.
  [[nodiscard]] bool input_backlogged(std::string_view port_id) override;

  //! A boundary task is sized from the key rows it copies to the GPU and merges, and from its
  //! batch if it takes one. With a cross-worker hook, the task that makes the boundaries is sized
  //! from what the hook's make() holds (make_peak_bytes()). A boundary task leaves no record in the
  //! pipeline's memory history, which sizes the tasks that pass batches through: one without a
  //! batch has no input bytes, and the input of one with a batch excludes it.
  [[nodiscard]] std::size_t no_history_peak_memory_estimate(
    const input_stats& stats) const override;

  //! A device INT32 column holding @p indices.
  static std::unique_ptr<cudf::column> index_column(std::vector<int32_t> const& indices,
                                                    ::cuda::stream_ref stream,
                                                    rmm::device_async_resource_ref mr);

  //! The row boundary @p i of @p parts is picked from, among @p rows rows that start at
  //! @p first: first + i * rows / parts.
  [[nodiscard]] static constexpr std::size_t evenly_spaced_row(std::size_t first,
                                                               std::size_t rows,
                                                               std::size_t i,
                                                               std::size_t parts) noexcept
  {
    return first + std::min(rows * i / parts, rows - 1);
  }

  //! Rows i * rows / parts of @p sorted for i in [1, parts), offset by @p first: parts - 1
  //! evenly spaced boundaries.
  static std::unique_ptr<cudf::table> evenly_spaced(cudf::table_view sorted,
                                                    cudf::size_type first,
                                                    cudf::size_type rows,
                                                    std::size_t parts,
                                                    ::cuda::stream_ref stream,
                                                    rmm::device_async_resource_ref mr);

  //! The rows of a sorted table equal to one key: [first, past).
  struct equal_key_run {
    cudf::size_type first = 0;
    cudf::size_type past  = 0;
  };

  //! For each row of @p keys, the rows of @p sorted equal to it.
  static std::vector<equal_key_run> equal_key_runs(
    cudf::table_view sorted,
    cudf::table_view keys,
    std::vector<cudf::order> const& column_order,
    std::vector<cudf::null_order> const& null_precedence,
    ::cuda::stream_ref stream,
    rmm::device_async_resource_ref mr);

  //! For each of the @p boundaries evenly_spaced() picks with the same @p first, @p rows and
  //! @p parts: how far through the rows equal to it the picked row sits, 0 for the first of them.
  //! Only the rows of @p sorted in [first, first + rows) count.
  static std::vector<double> equal_key_fractions(
    cudf::table_view sorted,
    cudf::size_type first,
    cudf::size_type rows,
    std::size_t parts,
    cudf::table_view boundaries,
    std::vector<cudf::order> const& column_order,
    std::vector<cudf::null_order> const& null_precedence,
    ::cuda::stream_ref stream,
    rmm::device_async_resource_ref mr);

 private:
  //! Evenly spaced boundaries for @p num_parts partitions from this operator's own sorted
  //! @p sample_keys, as a table on @p space 's GPU, with at most one partition per key row.
  sort_boundaries local_boundaries(cudf::table_view sample_keys,
                                   std::size_t num_parts,
                                   cucascade::memory::memory_space* space,
                                   ::cuda::stream_ref stream);

  /**
   * @brief Keep @p made as this operator's boundaries: a host copy, uploaded per GPU on demand
   *
   * @p made 's table (from local_boundaries() or the cross-worker hook) lives on the GPU of the
   * boundary task. It is copied to host memory; the copy is complete when this returns, so the
   * caller may release the table and publish DONE. Must be called with that GPU current.
   *
   * @param mr Device memory for the packed copy the download goes through
   */
  void store_boundaries(const sort_boundaries& made,
                        ::cuda::stream_ref stream,
                        rmm::device_async_resource_ref mr);

  //! Positions and order of the sort key columns, from @ref orders.
  struct key_order {
    std::vector<int> columns;
    std::vector<cudf::order> column_order;
    std::vector<cudf::null_order> null_precedence;
  };
  //! @throws not_implemented_exception for a key that is not a column reference.
  [[nodiscard]] key_order sort_key_order() const;

  //! The input the ranges are sized from.
  struct sample_summary {
    std::size_t batches    = 0;  //!< Batches the key rows come from.
    std::size_t rows       = 0;  //!< Rows of those batches.
    std::size_t bytes      = 0;  //!< Bytes of those batches.
    bool upstream_finished = false;
    bool complete_input    = false;
    //! Projected bytes of the whole input, while upstream is still running.
    std::optional<std::size_t> projected_bytes;
  };
  //! Whether the boundary task may start on @p input: the input has ended, or a batch waits and
  //! key rows of sort_sample_bytes() of input were added. At 0 it waits for the end of the input.
  [[nodiscard]] bool boundary_input_ready(port const& input) const;

  struct range_sizing {
    std::size_t num_parts             = 1;
    std::size_t target_range_bytes    = 0;
    std::size_t estimated_total_bytes = 0;
    std::string_view est_source       = "observed";
  };
  //! The number of ranges for the input @p summary describes.
  [[nodiscard]] range_sizing size_ranges(sample_summary const& summary,
                                         cucascade::memory::memory_space& space,
                                         ::cuda::stream_ref stream) const;

  //! Ends the boundary task with one range. @p stats holds what is known of the input; the range
  //! fields are set here.
  void set_boundaries_without_sample(range_sample_stats stats);
  //! Sets the boundaries from @p key_tables, each sorted and taken at @p stride.
  void set_boundaries(sample_summary const& summary,
                      range_sizing const& sizing,
                      key_order const& keys,
                      std::vector<cudf::table_view> const& key_tables,
                      std::size_t stride,
                      cucascade::memory::memory_space& space,
                      ::cuda::stream_ref stream);
  //! The first task with a cross-worker hook: gives the hook the sample in @p key_tables, each
  //! sorted and taken at @p stride. Ends in SHARED.
  void share_sample(sample_summary const& summary,
                    range_sizing const& sizing,
                    key_order const& keys,
                    std::vector<cudf::table_view> const& key_tables,
                    std::size_t stride,
                    cucascade::memory::memory_space& space,
                    ::cuda::stream_ref stream);
  //! The second task with a cross-worker hook: takes the boundaries the hook makes from every
  //! process's sample.
  void set_shared_boundaries(cucascade::memory::memory_space& space, ::cuda::stream_ref stream);

  //! Whether this operator's boundaries may carry equal-key fractions, its own or a cross-worker
  //! hook's.
  [[nodiscard]] bool equal_key_fractions_enabled() const noexcept
  {
    return _split_equal_keys == op::split_equal_keys::yes;
  }

  [[nodiscard]] BoundaryState boundary_state() const noexcept
  {
    return _boundary_state.load(std::memory_order_acquire);
  }

  //! Nominates this operator's pipeline for a task from a thread that does not hold the plan.
  struct pipeline_wake;

  //! See key_sample().
  std::shared_ptr<sort_key_sample> _key_sample = std::make_shared<sort_key_sample>();

  std::vector<double> _equal_key_fractions;
  op::split_equal_keys _split_equal_keys;

  //! Host copy of the boundary rows in cudf::pack layout, written once before DONE is published
  struct host_boundaries {
    std::vector<uint8_t> metadata;
    std::vector<uint8_t> data;
    size_t num_rows = 0;
  };

  //! One GPU's copy of the boundary rows; `view` points into `data`
  struct device_boundaries {
    rmm::device_buffer data;
    cudf::table_view view;
  };

  //! Partition boundary rows (P-1 rows containing sort key column values), immutable once
  //! _boundary_state is DONE and until clear_partition_boundaries()
  std::unique_ptr<host_boundaries> _host_boundaries;

  //! Per-GPU copies keyed by device id, created lazily under _device_boundaries_mutex
  std::mutex _device_boundaries_mutex;
  std::map<int, std::unique_ptr<device_boundaries>> _device_boundaries;

  //! Number of partitions computed from the sample
  size_t _num_partitions = 1;
  range_sample_stats _range_stats;
  std::atomic<std::uint64_t> _input_batches{0};

  //! Number of leading sort keys used for range boundaries; unset means all keys.
  std::optional<std::size_t> _boundary_key_count;

  //! See BoundaryState. get_next_task_input_data() claims a boundary task (SHARING, SCHEDULED)
  //! under the task-creation lock; execute() ends it (SHARED, DONE). On OOM the state stays
  //! claimed, so the rescheduled task retries while task_creator spawns no duplicate.
  std::atomic<BoundaryState> _boundary_state{BoundaryState::NOT_DONE};

  //! See sort_sample_bytes() (from sirius_config operator_params)
  uint64_t _sort_sample_bytes = config::DEFAULT_SORT_SAMPLE_BYTES;

  //! Override for max partition bytes (0 = use GPU memory fraction)
  size_t _max_partition_bytes_override = 0;

  //! Fraction of a GPU's memory limit per partition (from sirius_config operator_params)
  double _max_partition_memory_fraction = config::DEFAULT_MAX_SORT_PARTITION_MEMORY_FRACTION;

  //! Concurrency, merge route and rule selection for the partition count
  sort_partition_policy _partition_policy;

  //! See set_cross_worker_boundaries().
  std::shared_ptr<cross_worker_sort_boundaries> _cross_worker_boundaries;
  //! What the hook calls when every process's sample is in.
  std::shared_ptr<pipeline_wake> _wake;
  std::size_t _input_backlog_bytes = 0;

  //! With a backlog limit, asks the task creator for this operator's next task: the request
  //! that restarts a producer held back by `input_backlogged()`.
  void schedule_next_task();

  //! What the hook made, until the host copy is made: the hook makes its boundaries only once, so
  //! a boundary task retried after that (an OOM while copying) must not ask it again. Only one
  //! boundary task runs at a time.
  std::optional<sort_boundaries> _pending_cross_worker_boundaries;
};

}  // namespace op
}  // namespace sirius
