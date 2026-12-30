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

#include <map>
#include <span>
#include <utility>
#include <variant>
#include <vector>

#include <nanoarrow/nanoarrow.h>

#include "iceberg/arrow_c_data_guard_internal.h"
#include "iceberg/arrow_row_builder_internal.h"
#include "iceberg/expression/literal.h"
#include "iceberg/nanoarrow_status_internal.h"
#include "iceberg/row/partition_values.h"
#include "iceberg/schema.h"
#include "iceberg/schema_internal.h"
#include "iceberg/type.h"
#include "iceberg/util/decimal.h"
#include "iceberg/util/macros.h"
#include "iceberg/util/uuid.h"

namespace iceberg {

Result<ArrowRowBuilder> ArrowRowBuilder::Make(const Schema& schema) {
  ArrowSchema arrow_schema;
  ICEBERG_RETURN_UNEXPECTED(ToArrowSchema(schema, &arrow_schema));
  internal::ArrowSchemaGuard schema_guard(&arrow_schema);
  return Make(&arrow_schema);
}

Result<ArrowRowBuilder> ArrowRowBuilder::Make(const ArrowSchema* schema) {
  ArrowRowBuilder builder;
  ArrowError error;
  ICEBERG_NANOARROW_RETURN_UNEXPECTED_WITH_ERROR(
      ArrowArrayInitFromSchema(&builder.array_, schema, &error), error);
  // Guard the array in case StartAppending fails.
  internal::ArrowArrayGuard guard(&builder.array_);
  ICEBERG_NANOARROW_RETURN_UNEXPECTED(ArrowArrayStartAppending(&builder.array_));
  // Ownership stays with the builder — disarm the guard.
  guard.Release();
  return builder;
}

ArrowRowBuilder::ArrowRowBuilder(ArrowRowBuilder&& other) noexcept
    : array_(other.array_) {
  other.array_.release = nullptr;
}

ArrowRowBuilder& ArrowRowBuilder::operator=(ArrowRowBuilder&& other) noexcept {
  if (this != &other) {
    if (array_.release != nullptr) {
      ArrowArrayRelease(&array_);
    }
    array_ = other.array_;
    other.array_.release = nullptr;
  }
  return *this;
}

ArrowRowBuilder::~ArrowRowBuilder() {
  if (array_.release != nullptr) {
    ArrowArrayRelease(&array_);
  }
}

int64_t ArrowRowBuilder::num_columns() const { return array_.n_children; }

int64_t ArrowRowBuilder::num_rows() const { return array_.length; }

ArrowArray* ArrowRowBuilder::column(int64_t index) {
  if (index < 0 || index >= array_.n_children) {
    return nullptr;
  }
  return array_.children[index];
}

Status ArrowRowBuilder::FinishRow() {
  ICEBERG_NANOARROW_RETURN_UNEXPECTED(ArrowArrayFinishElement(&array_));
  return {};
}

Result<ArrowArray> ArrowRowBuilder::Finish() && {
  ArrowError error;
  ICEBERG_NANOARROW_RETURN_UNEXPECTED_WITH_ERROR(
      ArrowArrayFinishBuildingDefault(&array_, &error), error);
  ArrowArray result = array_;
  array_.release = nullptr;
  return result;
}

Status AppendNull(ArrowArray* array) {
  ICEBERG_NANOARROW_RETURN_UNEXPECTED(ArrowArrayAppendNull(array, 1));
  return {};
}

Status AppendBoolean(ArrowArray* array, bool value) {
  ICEBERG_NANOARROW_RETURN_UNEXPECTED(ArrowArrayAppendInt(array, value ? 1 : 0));
  return {};
}

Status AppendInt(ArrowArray* array, int64_t value) {
  ICEBERG_NANOARROW_RETURN_UNEXPECTED(ArrowArrayAppendInt(array, value));
  return {};
}

Status AppendUInt(ArrowArray* array, uint64_t value) {
  ICEBERG_NANOARROW_RETURN_UNEXPECTED(ArrowArrayAppendUInt(array, value));
  return {};
}

Status AppendDouble(ArrowArray* array, double value) {
  ICEBERG_NANOARROW_RETURN_UNEXPECTED(ArrowArrayAppendDouble(array, value));
  return {};
}

Status AppendDecimal(ArrowArray* array, const Decimal& value) {
  // Append the unscaled integer; the array schema supplies precision and scale.
  ArrowDecimal decimal;
  ArrowDecimalInit(&decimal, Decimal::kBitWidth, Decimal::kMaxPrecision, 0);
  ArrowDecimalSetBytes(&decimal, value.native_endian_bytes());
  ICEBERG_NANOARROW_RETURN_UNEXPECTED(ArrowArrayAppendDecimal(array, &decimal));
  return {};
}

Status AppendString(ArrowArray* array, std::string_view value) {
  ArrowStringView view(value.data(), static_cast<int64_t>(value.size()));
  ICEBERG_NANOARROW_RETURN_UNEXPECTED(ArrowArrayAppendString(array, view));
  return {};
}

Status AppendBytes(ArrowArray* array, std::span<const uint8_t> value) {
  ArrowBufferViewData data;
  data.as_char = reinterpret_cast<const char*>(value.data());
  ArrowBufferView view(data, static_cast<int64_t>(value.size()));
  ICEBERG_NANOARROW_RETURN_UNEXPECTED(ArrowArrayAppendBytes(array, view));
  return {};
}

Status AppendLiteral(ArrowArray* array, const Literal& literal) {
  if (literal.IsNull()) {
    return AppendNull(array);
  }
  ICEBERG_PRECHECK(!literal.IsAboveMax() && !literal.IsBelowMin(),
                   "Cannot append non-value partition literal {}", literal.ToString());

  switch (literal.type()->type_id()) {
    case TypeId::kBoolean:
      return AppendBoolean(array, std::get<bool>(literal.value()));
    case TypeId::kInt:
    case TypeId::kDate:
      return AppendInt(array, std::get<int32_t>(literal.value()));
    case TypeId::kLong:
    case TypeId::kTime:
    case TypeId::kTimestamp:
    case TypeId::kTimestampTz:
    case TypeId::kTimestampNs:
    case TypeId::kTimestampTzNs:
      return AppendInt(array, std::get<int64_t>(literal.value()));
    case TypeId::kFloat:
      return AppendDouble(array, std::get<float>(literal.value()));
    case TypeId::kDouble:
      return AppendDouble(array, std::get<double>(literal.value()));
    case TypeId::kString:
      return AppendString(array, std::get<std::string>(literal.value()));
    case TypeId::kBinary:
    case TypeId::kFixed:
      return AppendBytes(array, std::get<std::vector<uint8_t>>(literal.value()));
    case TypeId::kDecimal:
      return AppendDecimal(array, std::get<Decimal>(literal.value()));
    case TypeId::kUuid:
      return AppendBytes(array, std::get<Uuid>(literal.value()).bytes());
    case TypeId::kUnknown:
    case TypeId::kStruct:
    case TypeId::kList:
    case TypeId::kMap:
    case TypeId::kVariant:
    case TypeId::kGeometry:
    case TypeId::kGeography:
      return NotSupported("Cannot append partition literal of type {}",
                          literal.type()->ToString());
  }
  std::unreachable();
}

Status AppendPartitionValues(ArrowArray* array, const StructType& partition_type,
                             const PartitionValues& values,
                             std::optional<std::span<const size_t>> value_positions) {
  ICEBERG_PRECHECK(array != nullptr, "Partition Arrow array cannot be null");
  if (std::cmp_not_equal(array->n_children, partition_type.fields().size())) {
    return InvalidArrowData("Partition Arrow array has {} fields but schema has {}",
                            array->n_children, partition_type.fields().size());
  }
  const size_t value_count =
      value_positions ? value_positions->size() : values.num_fields();
  if (value_count != partition_type.fields().size()) {
    return InvalidArrowData("Partition has {} values but schema has {} fields",
                            value_count, partition_type.fields().size());
  }

  for (size_t index = 0; index < value_count; ++index) {
    const size_t value_index = value_positions ? (*value_positions)[index] : index;
    ICEBERG_ASSIGN_OR_RAISE(auto value, values.ValueAt(value_index));
    if (!value.get().IsNull()) {
      const auto& field = partition_type.fields()[index];
      const auto actual = value.get().type()->type_id();
      const auto expected = field.type()->type_id();
      // DayTransform returns the day count as an int for a date partition field.
      if (actual != expected && !(actual == TypeId::kInt && expected == TypeId::kDate)) {
        return InvalidArrowData("Partition value has type {} but schema expects {}",
                                value.get().type()->ToString(), field.type()->ToString());
      }
    }
    ICEBERG_RETURN_UNEXPECTED(AppendLiteral(array->children[index], value.get()));
  }
  ICEBERG_NANOARROW_RETURN_UNEXPECTED(ArrowArrayFinishElement(array));
  return {};
}

Status AppendIntList(ArrowArray* array, const std::vector<int32_t>& values) {
  if (values.empty()) {
    return AppendNull(array);
  }
  auto list_array = array->children[0];
  for (const auto& value : values) {
    ICEBERG_NANOARROW_RETURN_UNEXPECTED(
        ArrowArrayAppendInt(list_array, static_cast<int64_t>(value)));
  }
  ICEBERG_NANOARROW_RETURN_UNEXPECTED(ArrowArrayFinishElement(array));
  return {};
}

Status AppendIntList(ArrowArray* array, const std::vector<int64_t>& values) {
  if (values.empty()) {
    return AppendNull(array);
  }
  auto list_array = array->children[0];
  for (const auto& value : values) {
    ICEBERG_NANOARROW_RETURN_UNEXPECTED(ArrowArrayAppendInt(list_array, value));
  }
  ICEBERG_NANOARROW_RETURN_UNEXPECTED(ArrowArrayFinishElement(array));
  return {};
}

Status AppendStringMap(ArrowArray* array,
                       const std::unordered_map<std::string, std::string>& entries) {
  // A nanoarrow map array is a list of struct<key, value>. children[0] is the
  // entries struct, whose children[0]/children[1] are the key/value builders.
  ArrowArray* struct_array = array->children[0];
  ArrowArray* key_array = struct_array->children[0];
  ArrowArray* value_array = struct_array->children[1];

  for (const auto& [key, value] : entries) {
    ICEBERG_RETURN_UNEXPECTED(AppendString(key_array, key));
    ICEBERG_RETURN_UNEXPECTED(AppendString(value_array, value));
    ICEBERG_NANOARROW_RETURN_UNEXPECTED(ArrowArrayFinishElement(struct_array));
  }

  // Finish the (possibly empty) map element on the outer list.
  ICEBERG_NANOARROW_RETURN_UNEXPECTED(ArrowArrayFinishElement(array));
  return {};
}

Status AppendIntMap(ArrowArray* array, const std::map<int32_t, int64_t>& entries) {
  if (entries.empty()) {
    return AppendNull(array);
  }
  auto map_array = array->children[0];
  if (map_array->n_children != 2) {
    return InvalidArrowData("Map array must have exactly 2 children.");
  }
  for (const auto& [key, value] : entries) {
    auto key_array = map_array->children[0];
    auto value_array = map_array->children[1];
    ICEBERG_RETURN_UNEXPECTED(AppendInt(key_array, static_cast<int64_t>(key)));
    ICEBERG_RETURN_UNEXPECTED(AppendInt(value_array, value));
    ICEBERG_NANOARROW_RETURN_UNEXPECTED(ArrowArrayFinishElement(map_array));
  }
  ICEBERG_NANOARROW_RETURN_UNEXPECTED(ArrowArrayFinishElement(array));
  return {};
}

Status AppendBinaryMap(ArrowArray* array,
                       const std::map<int32_t, std::vector<uint8_t>>& entries) {
  if (entries.empty()) {
    return AppendNull(array);
  }
  auto map_array = array->children[0];
  if (map_array->n_children != 2) {
    return InvalidArrowData("Map array must have exactly 2 children.");
  }
  for (const auto& [key, value] : entries) {
    auto key_array = map_array->children[0];
    auto value_array = map_array->children[1];
    ICEBERG_RETURN_UNEXPECTED(AppendInt(key_array, static_cast<int64_t>(key)));
    ICEBERG_RETURN_UNEXPECTED(AppendBytes(value_array, value));
    ICEBERG_NANOARROW_RETURN_UNEXPECTED(ArrowArrayFinishElement(map_array));
  }
  ICEBERG_NANOARROW_RETURN_UNEXPECTED(ArrowArrayFinishElement(array));
  return {};
}

}  // namespace iceberg
