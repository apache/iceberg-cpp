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

#include "iceberg/data/position_deletes_internal.h"

namespace iceberg::internal {

// Write positions from the original scan and commit them through a fresh RowDelta.
// The caller may configure conflict detection on the delta before invoking the action.
ICEBERG_DATA_EXPORT Status CommitPositionDeletes(const Table& table, RowDelta& delta,
                                                 int64_t scan_snapshot_id,
                                                 const std::shared_ptr<FileIO>& scan_io,
                                                 std::vector<FilePositionDeletes> files);

}  // namespace iceberg::internal
