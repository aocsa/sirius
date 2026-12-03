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

#include <cucascade/memory/memory_reservation.hpp>
#include <cucascade/memory/memory_space.hpp>

#include <algorithm>
#include <cstddef>
#include <memory>
#include <mutex>
#include <utility>

namespace sirius::pipeline {

/**
 * @brief A reservation that takes what its memory space has free, call by call, until it is
 * whole.
 *
 * For a task that waits while batches are evicted for it. A whole reservation tried after each
 * eviction loses the freed memory to whoever needs less: an arriving exchange batch of a few
 * hundred MB always fits what one eviction freed, and a reservation of tens of GB never does,
 * so the task waited for as long as batches kept arriving. What grow() has taken stays taken.
 */
class growing_reservation {
 public:
  growing_reservation(cucascade::memory::memory_space& space, std::size_t bytes)
    : _space(space), _bytes(bytes)
  {
  }

  /// Takes what the space has free now, up to the bytes still missing. Safe to call from
  /// several threads.
  /// @return Whether the reservation is whole.
  bool grow()
  {
    std::lock_guard lock(_mutex);
    if (!_reservation) {
      _reservation = _space.make_reservation_upto(_bytes);
    } else if (auto const have = _reservation->size(); have < _bytes) {
      // Growing is all or nothing for the bytes asked, and the space can take fewer than it
      // reports free (a reservation limit below its capacity, a race for them): halve the step
      // until one fits. What stays out of reach is tried again at the next call.
      for (auto step = std::min(_bytes - have, _space.get_available_memory());
           step >= min_step_bytes && !_reservation->grow_by(step);
           step /= 2) {}
    }
    return _reservation != nullptr && _reservation->size() >= _bytes;
  }

  /// What has been taken, whole or not; nullptr before the first grow(). Nothing is held
  /// afterwards.
  [[nodiscard]] std::unique_ptr<cucascade::memory::reservation> take()
  {
    std::lock_guard lock(_mutex);
    return std::move(_reservation);
  }

 private:
  /// Below this a step is not worth another try.
  static constexpr std::size_t min_step_bytes = std::size_t{1} << 20;

  cucascade::memory::memory_space& _space;
  std::size_t _bytes;
  std::mutex _mutex;
  std::unique_ptr<cucascade::memory::reservation> _reservation;
};

}  // namespace sirius::pipeline
