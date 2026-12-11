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

#include <cudf/utilities/error.hpp>

#include <cuda_runtime_api.h>

#include <exception>

namespace sirius {

/**
 * @brief Whether a kernel launch that failed with @p error may succeed when retried.
 *
 * The launch either lacked resources (`cudaErrorLaunchOutOfResources`) or was rejected with
 * `cudaErrorInvalidValue`. `gpu_pipeline_task` reschedules a task whose kernel launch failed this
 * way; accumulated Bloom work ends its optional attempt as transient.
 */
[[nodiscard]] constexpr bool is_retryable_launch_error(cudaError_t error) noexcept
{
  return error == cudaErrorLaunchOutOfResources || error == cudaErrorInvalidValue;
}

/**
 * @brief Whether @p ex is libcudf's report of a device allocation that failed inside a CUDA
 * library call.
 *
 * Such an allocation does not go through the task's memory resource, so it surfaces as
 * `cudf::cuda_error` with `cudaErrorMemoryAllocation`, not as `rmm::out_of_memory`. Since libcudf
 * 26.12 the strings gather copies its characters with `cub::DeviceMemcpy::Batched` and fails this
 * way when the device is full. The device stays usable (libcudf throws `cudf::fatal_cuda_error`
 * when it does not), so `gpu_pipeline_task` treats it as an out-of-memory failure of the task.
 */
[[nodiscard]] inline bool is_cuda_allocation_failure(std::exception const& ex) noexcept
{
  auto const* error = dynamic_cast<cudf::cuda_error const*>(&ex);
  return error != nullptr && error->error_code() == cudaErrorMemoryAllocation &&
         dynamic_cast<cudf::fatal_cuda_error const*>(&ex) == nullptr;
}

}  // namespace sirius
