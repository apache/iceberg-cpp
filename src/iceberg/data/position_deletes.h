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
#include <vector>

#include "iceberg/deletes/dv_writer.h"
#include "iceberg/iceberg_data_export.h"
#include "iceberg/type_fwd.h"

namespace iceberg {

/// \brief Absolute row positions to delete in one data file.
struct ICEBERG_DATA_EXPORT FilePositionDeletes {
  std::shared_ptr<FileScanTask> task;
  std::vector<int64_t> positions;
};

/// \brief Write sorted Parquet position deletes for v2 or deletion vectors for v3.
///
/// Group positions by data file and assign each file to a single writer. For v3,
/// each task must include all applicable position deletes, since the new vector
/// supersedes them. Prior deletes are read with the scan's FileIO.
///
/// The caller owns the output files on success and decides how to validate and
/// commit the returned entries. This function does not modify the table.
ICEBERG_DATA_EXPORT Result<DeleteWriteResult> WritePositionDeletes(
    const Table& table, const std::shared_ptr<FileIO>& scan_io,
    std::vector<FilePositionDeletes> files);

}  // namespace iceberg
