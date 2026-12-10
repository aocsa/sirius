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

#include "sirius/exception.hpp"

#include <cstdint>

namespace sirius::exchange {

/// What a ghost segment's batch number says: which partition of the receiving worker needs the
/// rows, and on which side of its own. 64 bits: target (32), following (1), source (31).
///
/// One sender partition gives at most one slice to one target partition on one side, so a sender
/// never gives one worker the same number twice, as transport::send() requires.
struct ghost_tag {
  /// The receiver's partition that needs the rows: its MERGE_SORT position on that worker.
  std::uint32_t target;
  /// false: the rows come before the partition's keys. true: they come after.
  bool following;
  /// The sender's partition the rows come from: its MERGE_SORT position, below 2^31.
  std::uint32_t source;

  /// @throws sirius::invalid_input_exception on a source that does not fit its 31 bits.
  [[nodiscard]] constexpr std::uint64_t encode() const
  {
    if (source > source_mask) {
      throw invalid_input_exception("ghost tag: source partition {} is not below 2^31", source);
    }
    return (std::uint64_t{target} << 32) | (std::uint64_t{following} << 31) | source;
  }

  [[nodiscard]] static constexpr ghost_tag decode(std::uint64_t number) noexcept
  {
    return {.target    = static_cast<std::uint32_t>(number >> 32),
            .following = ((number >> 31) & 1) != 0,
            .source    = static_cast<std::uint32_t>(number & source_mask)};
  }

 private:
  static constexpr std::uint32_t source_mask = 0x7fff'ffffu;
};

}  // namespace sirius::exchange
