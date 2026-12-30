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

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <vector>

#include "iceberg/iceberg_export.h"
#include "iceberg/result.h"
#include "iceberg/row/partition_values.h"
#include "iceberg/type_fwd.h"

namespace iceberg::internal {

/// \brief Build the union of active partition fields across all specs,
/// ordered by partition field ID.
///
/// A field is active if its source column is present in the current schema.
ICEBERG_EXPORT Result<std::shared_ptr<StructType>> UnifiedPartitionType(
    const TableMetadata& metadata);

/// \brief Project values from one spec into the table-wide partition type.
/// The partition type and spec must outlive the projection.
class ICEBERG_EXPORT PartitionProjection {
 public:
  PartitionProjection(const StructType& partition_type, const PartitionSpec& spec);

  Result<PartitionValues> Project(const PartitionValues& values) const;

  /// \brief IDs present in both the spec and the table-wide type, in output order.
  std::span<const int32_t> field_ids() const { return field_ids_; }

 private:
  const StructType& partition_type_;
  const PartitionSpec& spec_;
  std::vector<std::optional<size_t>> positions_;
  std::vector<int32_t> field_ids_;
};

/// \brief Project a single tuple. Reuse a PartitionProjection for repeated projections.
ICEBERG_EXPORT Result<PartitionValues> ProjectPartitionValues(
    const StructType& partition_type, const PartitionSpec& spec,
    const PartitionValues& values);

}  // namespace iceberg::internal
