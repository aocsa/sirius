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

#include "exchange/probe_filter.hpp"

#include "cudf/cudf_utils.hpp"
#include "data/data_batch_utils.hpp"
#include "log/logging.hpp"
#include "op/dynamic_filter/bloom_sizing.hpp"
#include "op/dynamic_filter/sirius_dynamic_filter.hpp"

#include <cudf/column/column_factories.hpp>
#include <cudf/stream_compaction.hpp>
#include <cudf/table/table.hpp>

#include <rmm/detail/error.hpp>

#include <array>
#include <cstdint>
#include <exception>
#include <limits>
#include <utility>

namespace sirius::exchange {
namespace {

/// A packed filter is one UINT32 column: these words, then the Bloom's storage.
constexpr std::size_t header_words = 8;
constexpr std::uint32_t packed_tag = 0x50464c31;  // "PFL1"
enum : std::size_t { tag, column, rep, family, scale, native_type, native_scale, blocks };

constexpr std::size_t words_per_block = op::bloom_bytes_per_block / sizeof(std::uint32_t);
constexpr std::size_t keys_per_block  = op::bloom_bits_per_block / op::bloom_target_bits_per_key;

}  // namespace

void probe_filters::add(worker_t from, std::shared_ptr<cucascade::data_batch> packed)
{
  std::lock_guard lock{_mutex};
  _packed[from].push_back(std::move(packed));
}

std::shared_ptr<cucascade::data_batch> probe_filters::keep(
  std::shared_ptr<cucascade::data_batch> slice,
  worker_t to,
  cucascade::memory::memory_space& space,
  ::cuda::stream_ref stream)
{
  auto const mr = space.get_default_allocator();
  std::vector<filter> filters;
  {
    std::lock_guard lock{_mutex};
    if (auto packed = _packed.extract(to); !packed.empty()) {
      for (auto const& batch : packed.mapped())
        try {
          auto const words = sirius::get_cudf_table_view(*batch).column(0);
          std::array<std::uint32_t, header_words> head{};
          if (words.type().id() != cudf::type_id::UINT32 ||
              static_cast<std::size_t>(words.size()) < header_words) {
            continue;
          }
          RMM_CUDA_TRY(cudaMemcpyAsync(head.data(),
                                       words.data<std::uint32_t>(),
                                       sizeof(head),
                                       cudaMemcpyDeviceToHost,
                                       stream.get()));
          stream.sync();
          auto const bytes = std::size_t{head[blocks]} * op::bloom_bytes_per_block;
          if (head[tag] != packed_tag || static_cast<std::size_t>(words.size()) !=
                                           header_words + head[blocks] * words_per_block) {
            SIRIUS_LOG_WARN("Exchange probe filter from worker {}: not a packed filter; ignored", to);
            continue;
          }
          cudf::data_type const native{static_cast<cudf::type_id>(head[native_type]),
                                       static_cast<std::int32_t>(head[native_scale])};
          auto const no_keys = cudf::make_empty_column(native);
          auto bloom         = std::make_shared<op::sirius_dynamic_bloom_filter>(
            no_keys->view(), std::size_t{head[blocks]} * keys_per_block, stream, mr);
          auto const& domain = bloom->domain();
          if (bloom->storage_bytes() != bytes ||
              static_cast<std::uint32_t>(domain.rep) != head[rep] ||
              static_cast<std::uint32_t>(domain.family) != head[family] ||
              static_cast<std::uint32_t>(domain.scale) != head[scale]) {
            SIRIUS_LOG_WARN("Exchange probe filter from worker {}: another layout here; ignored", to);
            continue;
          }
          bloom->merge_from(words.data<std::uint32_t>() + header_words, bytes, stream);
          // The packed words must outlive the OR queued on the stream.
          stream.sync();
          _filters[to].push_back({static_cast<cudf::size_type>(head[column]), std::move(bloom)});
        } catch (std::exception const& e) {
          // Optional: the receiving join filters the rows itself.
          SIRIUS_LOG_WARN("Exchange probe filter from worker {}: not rebuilt here: {}", to, e.what());
        }
    }
    if (auto found = _filters.find(to); found != _filters.end()) { filters = found->second; }
  }
  if (filters.empty()) { return slice; }

  std::unique_ptr<cudf::table> kept;
  auto view = sirius::get_cudf_table_view(*slice);
  for (auto const& [index, bloom] : filters) {
    if (index >= view.num_columns() || view.num_rows() == 0) { continue; }
    auto const mask = bloom->compute_mask(view.column(index), nullptr, -1, stream, mr);
    if (!mask) { continue; }  // a column type the filter does not read
    kept = cudf::apply_boolean_mask(view, mask->view(), stream, mr);
    view = kept->view();
  }
  if (!kept) { return slice; }
  return sirius::make_data_batch(std::move(kept), space, stream, {});
}

probe_filter_export::probe_filter_export(std::shared_ptr<exchange_service> service,
                                         stream_id signal_stream,
                                         std::vector<std::optional<cudf::size_type>> columns,
                                         cucascade::memory::memory_space& gpu)
  : _service(std::move(service)), _stream(signal_stream), _columns(std::move(columns)), _gpu(&gpu)
{
}

void probe_filter_export::merge(std::span<std::shared_ptr<op::sirius_dynamic_filter>> membership,
                                ::cuda::stream_ref stream)
{
  try {
    auto const mr = _gpu->get_default_allocator();
    for (std::size_t k = 0; k < membership.size() && k < _columns.size(); ++k) {
      auto const* bloom = dynamic_cast<op::sirius_dynamic_bloom_filter const*>(membership[k].get());
      if (bloom == nullptr || !_columns[k]) { continue; }
      auto const bytes       = bloom->storage_bytes();
      auto const block_count = bytes / op::bloom_bytes_per_block;
      auto const rows        = header_words + bytes / sizeof(std::uint32_t);
      if (bytes % op::bloom_bytes_per_block != 0 ||
          rows > static_cast<std::size_t>(std::numeric_limits<cudf::size_type>::max())) {
        continue;  // larger than one column carries: the senders go without it
      }
      auto const& domain = bloom->domain();
      std::array<std::uint32_t, header_words> head{};
      head[tag]          = packed_tag;
      head[column]       = static_cast<std::uint32_t>(*_columns[k]);
      head[rep]          = static_cast<std::uint32_t>(domain.rep);
      head[family]       = static_cast<std::uint32_t>(domain.family);
      head[scale]        = static_cast<std::uint32_t>(domain.scale);
      head[native_type]  = static_cast<std::uint32_t>(domain.native.id());
      head[native_scale] = static_cast<std::uint32_t>(domain.native.scale());
      head[blocks]       = static_cast<std::uint32_t>(block_count);
      auto packed        = cudf::make_numeric_column(cudf::data_type{cudf::type_id::UINT32},
                                              static_cast<cudf::size_type>(rows),
                                              cudf::mask_state::UNALLOCATED,
                                              stream,
                                              mr);
      auto* words        = packed->mutable_view().data<std::uint32_t>();
      RMM_CUDA_TRY(
        cudaMemcpyAsync(words, head.data(), sizeof(head), cudaMemcpyHostToDevice, stream.get()));
      RMM_CUDA_TRY(cudaMemcpyAsync(
        words + header_words, bloom->storage(), bytes, cudaMemcpyDeviceToDevice, stream.get()));
      stream.sync();
      std::vector<std::unique_ptr<cudf::column>> columns;
      columns.push_back(std::move(packed));
      auto const batch = sirius::make_data_batch(
        std::make_unique<cudf::table>(std::move(columns)), *_gpu, stream, {});
      for (worker_t to = 0; to < _service->world_size(); ++to) {
        _service->send(_stream, to, batch);
      }
      SIRIUS_LOG_INFO(
        "[publish_dynamic_filters] sent a {} byte Bloom on column {} to the probe's "
        "senders",
        bytes,
        *_columns[k]);
    }
  } catch (std::exception const& e) {
    // Optional: the join filters the rows itself once they arrive.
    SIRIUS_LOG_WARN("[publish_dynamic_filters] filters not sent to the probe's senders: {}",
                    e.what());
  }
  finish();
}

void probe_filter_export::leave() noexcept { finish(); }

void probe_filter_export::on_done(std::function<void()> done)
{
  {
    std::lock_guard lock{_mutex};
    if (!_done) {
      _on_done = std::move(done);
      return;
    }
  }
  done();
}

void probe_filter_export::finish() noexcept
{
  std::function<void()> done;
  {
    std::lock_guard lock{_mutex};
    _done = true;
    done  = std::exchange(_on_done, nullptr);
  }
  try {
    if (done) { done(); }
  } catch (...) {  // NOLINT(bugprone-empty-catch)
  }
}

}  // namespace sirius::exchange
