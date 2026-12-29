/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

#include "iceberg/data/theta_sketch.h"

#include <theta_sketch.hpp>

#include <cstdint>
#include <cstring>
#include <exception>
#include <utility>
#include <vector>

namespace iceberg {

struct ThetaSketch::Impl {
  datasketches::compact_theta_sketch sketch;
};

ThetaSketch::ThetaSketch(std::unique_ptr<Impl> impl) : impl_(std::move(impl)) {}

ThetaSketch::~ThetaSketch() = default;

ThetaSketch::ThetaSketch(ThetaSketch&&) noexcept = default;

ThetaSketch& ThetaSketch::operator=(ThetaSketch&&) noexcept = default;

Result<ThetaSketch> ThetaSketch::Deserialize(std::span<const std::byte> bytes) {
  const void* data = bytes.data();

  // datasketches reads the data as uint64_t without checking its alignment.
  std::vector<uint64_t> aligned;
  if (reinterpret_cast<uintptr_t>(data) % alignof(uint64_t) != 0) {
    aligned.resize(bytes.size() / sizeof(uint64_t) + 1);
    std::memcpy(aligned.data(), data, bytes.size());
    data = aligned.data();
  }

  try {
    return ThetaSketch(std::make_unique<Impl>(
        datasketches::compact_theta_sketch::deserialize(data, bytes.size())));
  } catch (const std::exception& e) {
    return InvalidArgument("Failed to deserialize theta sketch: {}", e.what());
  }
}

double ThetaSketch::Estimate() const { return impl_->sketch.get_estimate(); }

bool ThetaSketch::IsEmpty() const { return impl_->sketch.is_empty(); }

bool ThetaSketch::IsEstimationMode() const { return impl_->sketch.is_estimation_mode(); }

}  // namespace iceberg
