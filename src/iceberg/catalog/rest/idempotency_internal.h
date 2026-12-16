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

#include <chrono>
#include <optional>
#include <string>

#include "iceberg/catalog/rest/iceberg_rest_export.h"

namespace iceberg::rest::detail {

inline constexpr auto kKeyLifetime = "rest.client.idempotency-key-lifetime";
inline constexpr auto kIdempotencyKey = "Idempotency-Key";

ICEBERG_REST_EXPORT std::optional<std::chrono::milliseconds> ParseKeyLifetime(
    const std::string& value);

ICEBERG_REST_EXPORT bool IsValidIdempotencyKey(const std::string& key);

/// Measure elapsed time instead of adding a potentially huge lifetime to a
/// steady_clock time point, which could overflow its native duration.
struct KeyWindow {
  std::chrono::steady_clock::time_point start;
  std::chrono::milliseconds lifetime;

  bool AllowsRetry(std::chrono::milliseconds delay = {},
                   std::chrono::steady_clock::time_point now =
                       std::chrono::steady_clock::now()) const {
    const auto elapsed =
        std::chrono::duration_cast<std::chrono::milliseconds>(now - start);
    return elapsed >= std::chrono::milliseconds::zero() && elapsed < lifetime &&
           delay < lifetime - elapsed;
  }
};

}  // namespace iceberg::rest::detail
