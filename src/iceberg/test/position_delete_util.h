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

#include <set>
#include <string>
#include <utility>

#include "iceberg/data/output_file_cleanup_internal.h"
#include "iceberg/data/position_deletes.h"
#include "iceberg/manifest/manifest_entry.h"
#include "iceberg/table.h"
#include "iceberg/update/row_delta.h"

namespace iceberg::test {

inline Status CommitPositionDeletes(Table& table, int64_t scan_snapshot_id,
                                    const DeleteWriteResult& written) {
  if (written.data_files.empty()) return {};
  ICEBERG_ASSIGN_OR_RAISE(auto delta, table.NewRowDelta());
  delta->ValidateFromSnapshot(scan_snapshot_id)
      .ValidateDataFilesExist(written.referenced_data_files)
      .ValidateDeletedFiles();
  for (const auto& file : written.data_files) delta->AddDeletes(file);
  for (const auto& file : written.rewritten_delete_files) delta->RemoveDeletes(file);

  auto status = delta->Commit();
  if (!status && status.error().kind != ErrorKind::kCommitStateUnknown) {
    std::set<std::string> outputs;
    for (const auto& file : written.data_files) outputs.insert(file->file_path);
    return internal::FailWithOutputCleanup(std::move(status.error()), *table.io(),
                                           outputs);
  }
  return status;
}

}  // namespace iceberg::test
