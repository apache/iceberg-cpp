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

#include <array>
#include <charconv>
#include <cstdint>
#include <regex>
#include <string_view>

#include "iceberg/catalog/rest/idempotency_internal.h"
#include "iceberg/util/int128.h"
#include "iceberg/util/uuid.h"

namespace iceberg::rest::detail {

bool IsValidIdempotencyKey(const std::string& key) {
  if (key.size() != 36) return false;
  const auto uuid = Uuid::FromString(key);
  return uuid && ((*uuid)[6] >> 4) == 7 && ((*uuid)[8] & 0xc0) == 0x80;
}

std::optional<std::chrono::milliseconds> ParseKeyLifetime(const std::string& value) {
  // Java Duration accepts signed day/time components and up to nine fractional
  // digits. Bound each component before matching server-provided input.
  static const std::regex pattern(
      R"(([+-]?)P(?:([+-]?[0-9]{1,19})D)?(?:T(?:([+-]?[0-9]{1,19})H)?)"
      R"((?:([+-]?[0-9]{1,19})M)?(?:([+-]?[0-9]{1,19})(?:[.,]([0-9]{0,9}))?S)?)?)",
      std::regex::icase);
  std::smatch match;
  if (!std::regex_match(value, match, pattern)) return std::nullopt;
  const bool has_time = match[3].matched || match[4].matched || match[5].matched;
  if (!has_time &&
      (!match[2].matched || value.find_first_of("Tt") != std::string::npos)) {
    return std::nullopt;
  }

  // Accumulate at full precision before truncating to milliseconds. Even the
  // largest int64 day component fits in a signed 128-bit nanosecond count.
  constexpr std::array<int64_t, 4> seconds_per_unit = {86400, 3600, 60, 1};
  int128_t seconds = 0;
  for (size_t i = 0; i < seconds_per_unit.size(); ++i) {
    if (!match[i + 2].matched) continue;
    const auto text = match[i + 2].str();
    auto view = std::string_view(text);
    if (view.starts_with('+')) view.remove_prefix(1);
    int64_t component{};
    auto [end, ec] = std::from_chars(view.data(), view.data() + view.size(), component);
    if (ec != std::errc{} || end != view.data() + view.size()) return std::nullopt;
    seconds += static_cast<int128_t>(component) * seconds_per_unit[i];
  }
  const auto fraction = match[6].str();
  int64_t nanos = 0;
  for (char digit : fraction) nanos = nanos * 10 + (digit - '0');
  for (size_t i = fraction.size(); i < 9; ++i) nanos *= 10;
  if (match[5].str().starts_with('-')) nanos = -nanos;
  int128_t total = seconds * 1'000'000'000 + nanos;
  if (match[1].str() == "-") total = -total;
  if (total <= 0) return std::chrono::milliseconds::zero();
  if (total > static_cast<int128_t>(INT64_MAX) * 1'000'000) return std::nullopt;
  return std::chrono::milliseconds(static_cast<int64_t>(total / 1'000'000));
}

}  // namespace iceberg::rest::detail
