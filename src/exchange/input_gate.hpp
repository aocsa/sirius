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

#include "exchange/probe_filter.hpp"
#include "exec/streaming_fragment.hpp"

#include <cstdint>
#include <map>
#include <memory>

/// The start signal between the two ends of a fragment's exchange edge. A fragment that reads an
/// exchange tells the workers that send on it when to start: at its own start, or, for the probe
/// input of a join, once the inputs the build reads have ended here. A sender started earlier
/// fills the receivers' memory with rows the join cannot take yet, which then go to host and to
/// disk. The signal is the end of a stream of its own, sent from each receiving worker to every
/// worker, so no worker needs to know where the senders run.
namespace sirius::op {
class sirius_physical_exchange_source;
class sirius_physical_operator;
}  // namespace sirius::op

namespace sirius::exchange {

/// @throws sirius::invalid_input_exception on an `opens_after` id that is not another exchange
///         input of @p spec's fragment, or on a gated exchange id too wide for its signal stream.
void validate_input_gates(exec::fragment_spec const& spec);

/// A fragment whose exchange output has `waits_for_receivers`: returns once every worker the output
/// sends to has opened the exchange, with the filters those workers sent before they did; null when
/// none sent any, and for another fragment.
/// @throws the query's failure when it is aborted first, or the exchange's.
[[nodiscard]] std::shared_ptr<probe_filters> wait_for_receivers(exec::fragment_spec const& spec);

/// The inner joins under @p plan_root whose filters reach the DYNAMIC_FILTER right above an
/// exchange input that opens after others: each now also sends its Bloom filters to that input's
/// senders.
/// @return Each such input's exchange id with the exports that open_inputs() waits for.
[[nodiscard]] std::multimap<std::uint32_t, std::shared_ptr<probe_filter_export>>
export_probe_filters(op::sirius_physical_operator& plan_root,
                     exec::fragment_spec const& spec,
                     std::map<std::uint32_t, op::sirius_physical_exchange_source*> const& sources,
                     cucascade::memory::memory_space& gpu);

/// Opens the exchange inputs of @p spec's fragment that have `opens_after`: those with no ids now,
/// the others when the inputs they name have ended on this worker and the joins in @p exports have
/// sent their filters, or two minutes after the inputs ended. @p sources holds the fragment's
/// EXCHANGE_SOURCE for each exchange id, which must outlive the result. Destroying the result
/// opens what is still closed, so a sender never waits for a fragment that has ended. Null when
/// the fragment opens nothing.
[[nodiscard]] std::shared_ptr<void> open_inputs(
  exec::fragment_spec const& spec,
  std::map<std::uint32_t, op::sirius_physical_exchange_source*> const& sources,
  std::multimap<std::uint32_t, std::shared_ptr<probe_filter_export>> const& exports);

}  // namespace sirius::exchange
