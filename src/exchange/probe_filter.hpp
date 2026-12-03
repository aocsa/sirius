/*
 * Copyright 2026, Sirius Contributors.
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

#include "exchange/exchange_service.hpp"
#include "op/dynamic_filter/cross_worker_filter_merge.hpp"

#include <cudf/types.hpp>

#include <cuda/stream>

#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <vector>

/// A join's Bloom filters on their way to the fragments that send its probe side. The join
/// builds them from its build side for the DYNAMIC_FILTER above its probe input's
/// EXCHANGE_SOURCE; applied there, every probe row has already crossed the exchange. Each
/// receiving worker sends its filters with its start signal (input_gate.hpp), and a sender drops
/// from the rows it routes to a worker those that worker's filters reject.
namespace sirius::op {
class sirius_dynamic_bloom_filter;
}  // namespace sirius::op

namespace sirius::exchange {

/// The filters a sending fragment received, by receiving worker.
class probe_filters {
 public:
  /// @p packed is one filter as probe_filter_export sent it from worker @p from.
  void add(worker_t from, std::shared_ptr<cucascade::data_batch> packed);

  /// The rows of @p slice, which goes to worker @p to, that the worker's filters keep: @p slice
  /// itself when no filter of that worker reads its columns.
  [[nodiscard]] std::shared_ptr<cucascade::data_batch> keep(
    std::shared_ptr<cucascade::data_batch> slice,
    worker_t to,
    cucascade::memory::memory_space& space,
    ::cuda::stream_ref stream);

 private:
  struct filter {
    cudf::size_type column;
    std::shared_ptr<op::sirius_dynamic_bloom_filter> bloom;
  };

  std::mutex _mutex;
  /// What add() got, until the first keep() for the worker rebuilds the filters from it.
  std::map<worker_t, std::vector<std::shared_ptr<cucascade::data_batch>>> _packed;
  std::map<worker_t, std::vector<filter>> _filters;
};

/// Sends one join's Bloom filters to every worker on @p signal_stream, where the senders of its
/// probe input wait for them. The join keeps its own filters.
class probe_filter_export final : public op::cross_worker_filter_merge {
 public:
  /// @param columns For each admitted key of the join, the column of the probe input it filters;
  ///        nullopt for a key that is not a column of that input.
  probe_filter_export(std::shared_ptr<exchange_service> service,
                      stream_id signal_stream,
                      std::vector<std::optional<cudf::size_type>> columns,
                      cucascade::memory::memory_space& gpu);

  void merge(std::span<std::shared_ptr<op::sirius_dynamic_filter>> membership,
             ::cuda::stream_ref stream) override;
  void leave() noexcept override;

  /// Runs @p done once the filters are sent or the join has published none, at once when that
  /// has happened. It may run on a thread that must not send on the exchange.
  void on_done(std::function<void()> done);

 private:
  void finish() noexcept;

  std::shared_ptr<exchange_service> _service;
  stream_id _stream;
  std::vector<std::optional<cudf::size_type>> _columns;
  cucascade::memory::memory_space* _gpu;
  std::mutex _mutex;
  bool _done{false};
  std::function<void()> _on_done;
};

}  // namespace sirius::exchange
