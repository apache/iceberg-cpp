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

#pragma once

/// \file iceberg/data/theta_sketch.h
/// Theta sketch for distinct value estimates.

#include <cstddef>
#include <memory>
#include <span>

#include "iceberg/iceberg_data_export.h"
#include "iceberg/result.h"

namespace iceberg {

/// \brief A compact Theta sketch stored in an `apache-datasketches-theta-v1`
/// Puffin blob.
class ICEBERG_DATA_EXPORT ThetaSketch {
 public:
  ~ThetaSketch();

  ThetaSketch(ThetaSketch&& other) noexcept;
  ThetaSketch& operator=(ThetaSketch&& other) noexcept;

  /// \brief Deserializes a sketch from uncompressed blob data.
  static Result<ThetaSketch> Deserialize(std::span<const std::byte> bytes);

  /// \brief Returns the estimated number of distinct values.
  double Estimate() const;

  /// \brief Returns true if no values were added to the sketch.
  bool IsEmpty() const;

  /// \brief Returns true if the estimate is approximate, false if it is exact.
  bool IsEstimationMode() const;

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;

  explicit ThetaSketch(std::unique_ptr<Impl> impl);
};

}  // namespace iceberg
