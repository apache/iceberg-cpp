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

/// \file iceberg/inspect/partitions_table.h
/// \brief Define the partitions metadata table.

#include <memory>
#include <mutex>

#include "iceberg/arrow_c_data.h"
#include "iceberg/iceberg_export.h"
#include "iceberg/inspect/metadata_table.h"
#include "iceberg/result.h"
#include "iceberg/type_fwd.h"

namespace iceberg {

/// \brief Metadata table containing aggregate file statistics by partition.
class ICEBERG_EXPORT PartitionsTable : public MetadataTable {
 public:
  static Result<std::unique_ptr<PartitionsTable>> Make(
      std::shared_ptr<const Table> table);

  ~PartitionsTable() override;

  Kind kind() const noexcept override { return Kind::kPartitions; }

  /// \brief Schema from construction or the most recent scan builder.
  /// Existing scans and tasks retain their captured schema.
  std::shared_ptr<Schema> schema() const override;

 protected:
  Result<std::shared_ptr<Schema>> SchemaForScan(
      const TableMetadata& metadata) const override;

  Result<std::unique_ptr<MetadataScan>> MakeScan(
      internal::MetadataScanContext context, std::shared_ptr<FileIO> io) const override;

 private:
  static Result<ArrowArrayStream> ReadRows(const internal::MetadataScanContext& context,
                                           const std::shared_ptr<FileIO>& io,
                                           int64_t batch_size);

  explicit PartitionsTable(std::shared_ptr<const Table> table);

  mutable std::mutex schema_mutex_;
  mutable std::shared_ptr<Schema> schema_;
};

}  // namespace iceberg
