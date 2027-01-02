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
#include <cstdint>

#include <cpr/response.h>

#include "iceberg/catalog/rest/http_request.h"
#include "iceberg/catalog/rest/iceberg_rest_export.h"

namespace cpr {
class Session;
}

namespace iceberg::rest::detail {

struct KeyWindow;

/// One guard per transfer. Both the guard and its optional retry window must
/// outlive the session that invokes the callback.
struct ICEBERG_REST_EXPORT MutationGuard {
  const KeyWindow* retry_window = nullptr;
  int send_count = 0;

  bool Install(cpr::Session& session);
};

ICEBERG_REST_EXPORT bool ShouldRetry(const cpr::Response& response, HttpMethod method,
                                     int64_t exec_count, int max_retries,
                                     bool final_headers_complete = true,
                                     bool keyed = false);

ICEBERG_REST_EXPORT std::chrono::milliseconds RetryInterval(
    const cpr::Response& response, int64_t exec_count,
    std::chrono::system_clock::time_point now = std::chrono::system_clock::now());

}  // namespace iceberg::rest::detail
