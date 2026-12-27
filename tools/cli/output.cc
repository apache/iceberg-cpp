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

#include "tools/cli/output.h"

#include <algorithm>
#include <iostream>
#include <utility>

#include <arrow/array/array_base.h>
#include <arrow/record_batch.h>
#include <arrow/scalar.h>
#include <arrow/util/base64.h>

#include "iceberg/arrow/arrow_status_internal.h"

namespace iceberg::cli {
namespace {

std::string ScalarText(const ::arrow::Scalar& value) {
  if (!value.is_valid) {
    return "null";
  }
  if (value.type->id() == ::arrow::Type::BINARY ||
      value.type->id() == ::arrow::Type::FIXED_SIZE_BINARY ||
      value.type->id() == ::arrow::Type::LARGE_BINARY ||
      value.type->id() == ::arrow::Type::BINARY_VIEW) {
    return ::arrow::util::base64_encode(
        static_cast<const ::arrow::BaseBinaryScalar&>(value).view());
  }
  // TODO(cli): Encode binary values nested in structs, lists and maps.
  return value.ToString();
}

}  // namespace

void PrintRow(std::vector<std::string> values) {
  for (size_t i = 0; i < values.size(); ++i) {
    if (i > 0) {
      std::cout << " | ";
    }
    // Keep embedded newlines and terminal control sequences out of the output.
    std::ranges::replace_if(
        values[i], [](unsigned char c) { return c < 0x20 || c == 0x7f; }, ' ');
    std::cout << values[i];
  }
  std::cout << '\n';
}

// TODO(cli): Add structured output for data and metadata table rows.
Status PrintBatch(const ::arrow::RecordBatch& batch, int64_t num_rows) {
  for (int64_t i = 0; i < num_rows; ++i) {
    std::vector<std::string> row;
    row.reserve(batch.num_columns());
    for (const auto& column : batch.columns()) {
      ICEBERG_ARROW_ASSIGN_OR_RETURN(auto value, column->GetScalar(i));
      row.push_back(ScalarText(*value));
    }
    PrintRow(std::move(row));
  }
  if (!std::cout) {
    return IOError("Failed to write output");
  }
  return {};
}

}  // namespace iceberg::cli
