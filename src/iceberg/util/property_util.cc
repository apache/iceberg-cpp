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

#include "iceberg/util/property_util.h"

#include <algorithm>
#include <cstdint>
#include <format>
#include <string>
#include <utility>

#include "iceberg/schema.h"
#include "iceberg/schema_field.h"
#include "iceberg/table_properties.h"
#include "iceberg/util/macros.h"
#include "iceberg/util/string_util.h"

namespace iceberg {

namespace {

template <typename Int>
Result<Int> PropertyAsInteger(
    const std::unordered_map<std::string, std::string>& properties, std::string_view key,
    Int default_value) {
  auto it = properties.find(std::string(key));
  if (it == properties.end()) {
    return default_value;
  }

  std::string_view value = it->second;
  // Java accepts a leading '+'. Only strip it before a digit so "+-1" stays invalid.
  if (value.size() > 1 && value[0] == '+' && value[1] >= '0' && value[1] <= '9') {
    value.remove_prefix(1);
  }
  auto result = StringUtils::ParseNumber<Int>(value);
  // The parser's error includes the raw property value.
  ICEBERG_PRECHECK(result.has_value(), "Invalid integer value for property '{}'", key);
  return result;
}

}  // namespace

Status PropertyUtil::ValidateCommitProperties(
    const std::unordered_map<std::string, std::string>& properties) {
  for (const auto& property : TableProperties::commit_properties()) {
    if (auto it = properties.find(property); it != properties.end()) {
      auto parsed = StringUtils::ParseNumber<int32_t>(it->second);
      if (!parsed || *parsed < 0) {
        return ValidationFailed("Table property '{}' must be a non-negative integer",
                                property);
      }
    }
  }
  return {};
}

Result<int32_t> PropertyUtil::PropertyAsInt32(
    const std::unordered_map<std::string, std::string>& properties, std::string_view key,
    int32_t default_value) {
  return PropertyAsInteger(properties, key, default_value);
}

Result<int64_t> PropertyUtil::PropertyAsInt64(
    const std::unordered_map<std::string, std::string>& properties, std::string_view key,
    int64_t default_value) {
  return PropertyAsInteger(properties, key, default_value);
}

bool PropertyUtil::PropertyAsBoolean(
    const std::unordered_map<std::string, std::string>& properties, std::string_view key,
    bool default_value) {
  return PropertyAsOptionalBoolean(properties, key).value_or(default_value);
}

std::optional<bool> PropertyUtil::PropertyAsOptionalBoolean(
    const std::unordered_map<std::string, std::string>& properties,
    std::string_view key) {
  auto it = properties.find(std::string(key));
  if (it == properties.end()) {
    return std::nullopt;
  }
  return StringUtils::ParseBoolean(it->second);
}

Result<std::unordered_map<std::string, std::string>> PropertyUtil::ApplySchemaChanges(
    const std::unordered_map<std::string, std::string>& properties,
    const Schema& old_schema, const Schema& new_schema) {
  const auto& prefixes = TableProperties::column_property_prefixes();
  auto updated = properties;
  std::unordered_map<std::string, std::string> renamed;

  for (const auto& [key, value] : properties) {
    auto prefix = std::ranges::find_if(
        prefixes, [&key](std::string_view prefix) { return key.starts_with(prefix); });
    if (prefix == prefixes.end()) {
      continue;
    }

    auto column = std::string_view(key).substr(prefix->size());
    ICEBERG_ASSIGN_OR_RAISE(auto field, old_schema.FindFieldByName(column));
    if (!field.has_value()) {
      continue;
    }

    int32_t field_id = field->get().field_id();
    ICEBERG_ASSIGN_OR_RAISE(auto old_name, old_schema.FindColumnNameById(field_id));
    ICEBERG_ASSIGN_OR_RAISE(auto new_name, new_schema.FindColumnNameById(field_id));
    if (old_name == new_name) {
      continue;
    }

    updated.erase(key);
    if (new_name.has_value()) {
      // A full name (items.element.x) takes precedence over a short name (items.x).
      auto new_key = std::format("{}{}", *prefix, *new_name);
      if (column == old_name) {
        renamed.insert_or_assign(std::move(new_key), value);
      } else {
        renamed.try_emplace(std::move(new_key), value);
      }
    }
  }

  // Add renamed keys last so that a chained rename (a -> b, b -> c) keeps the new "b". A
  // renamed key also takes precedence over an unresolved key with the same name.
  for (auto& [key, value] : renamed) {
    updated.insert_or_assign(key, std::move(value));
  }
  return updated;
}

}  // namespace iceberg
