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

#include "catch.hpp"
#include "memory/sirius_memory_reservation_manager.hpp"
#include "pipeline/growing_reservation.hpp"

#include <cucascade/memory/memory_reservation.hpp>
#include <cucascade/memory/reservation_manager_configurator.hpp>

#include <cstddef>
#include <memory>
#include <vector>

namespace {

constexpr std::size_t mib      = 1024ULL * 1024;
constexpr std::size_t capacity = 800 * mib;
constexpr std::size_t piece    = 100 * mib;

/// One GPU space of `capacity` bytes that reserves up to @p reservable of it.
std::unique_ptr<sirius::memory::sirius_memory_reservation_manager> one_gpu(double reservable)
{
  cucascade::memory::reservation_manager_configurator builder;
  builder.set_number_of_gpus(1)
    .set_gpu_usage_limit(capacity)
    .set_reservation_fraction_per_gpu(reservable)
    .set_per_numa_region_capacity(256 * mib)
    .use_gpu_id_as_host_id()
    .track_reservation_per_stream(false)
    .set_reservation_fraction_per_numa_region(0.75);
  return std::make_unique<sirius::memory::sirius_memory_reservation_manager>(builder.build());
}

}  // namespace

TEST_CASE("A growing reservation keeps the memory that is freed for it piece by piece",
          "[growing_reservation][gpu_pipeline_executor]")
{
  // With a reservation limit below the capacity the space reports more free bytes than it
  // lets anyone reserve.
  auto const reservable = GENERATE(1.0, 0.5);
  auto manager          = one_gpu(reservable);
  auto* gpu             = manager->get_memory_space(cucascade::memory::Tier::GPU, 0);
  REQUIRE(gpu != nullptr);

  // The space is full of pieces, as a GPU full of batches that can be evicted one at a time.
  std::vector<std::unique_ptr<cucascade::memory::reservation>> held;
  while (auto r = gpu->make_reservation_or_null(piece)) {
    held.push_back(std::move(r));
  }
  REQUIRE(held.size() >= 4);

  auto const wanted = 3 * piece;
  sirius::pipeline::growing_reservation growing{*gpu, wanted};
  CHECK_FALSE(growing.grow());

  for (int freed = 1; freed <= 3; ++freed) {
    held.pop_back();
    bool const whole = growing.grow();
    CHECK(whole == (freed == 3));
    // Someone who needs one piece finds none: a reservation of all three tried whole here
    // would have lost each piece to it, and never fitted.
    CHECK(gpu->make_reservation_or_null(piece) == nullptr);
  }

  auto reservation = growing.take();
  REQUIRE(reservation != nullptr);
  CHECK(reservation->size() >= wanted);
  CHECK(growing.take() == nullptr);

  // What a growing reservation took and did not hand over is free again once it is released.
  sirius::pipeline::growing_reservation partial{*gpu, wanted};
  held.pop_back();
  CHECK_FALSE(partial.grow());
  CHECK(gpu->make_reservation_or_null(piece) == nullptr);
  partial.take().reset();
  CHECK(gpu->make_reservation_or_null(piece) != nullptr);
}
