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

#include <cstdint>
#include <memory>
#include <optional>

#include "iceberg/iceberg_export.h"
#include "iceberg/inspect/metadata_scan.h"
#include "iceberg/inspect/metadata_scan_task.h"
#include "iceberg/result.h"

namespace iceberg::internal {

ICEBERG_EXPORT Result<std::unique_ptr<MetadataScan>> MakeSnapshotMetadataScan(
    MetadataScanContext context, std::shared_ptr<FileIO> io,
    SnapshotMetadataTask::ReadRowsFunction read_rows,
    std::optional<int32_t> projectable_struct_field_id = std::nullopt);

/// \brief Resolve a time-travel selection to a snapshot.
ICEBERG_EXPORT Result<std::shared_ptr<Snapshot>> ResolveMetadataTableSnapshot(
    const TableMetadata& metadata, const MetadataScanContext& selection);

}  // namespace iceberg::internal
