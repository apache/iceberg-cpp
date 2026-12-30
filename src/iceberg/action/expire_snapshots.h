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

/// \file iceberg/action/expire_snapshots.h
/// \brief Expire table snapshots and report successful file deletions.

#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "iceberg/action/action.h"
#include "iceberg/iceberg_export.h"
#include "iceberg/result.h"
#include "iceberg/type_fwd.h"

namespace iceberg::action {

/// \brief Counts of successful deletions by file type, deduplicated by path.
struct ExpireSnapshotsResult {
  int64_t deleted_data_files_count = 0;
  int64_t deleted_equality_delete_files_count = 0;
  int64_t deleted_position_delete_files_count = 0;
  int64_t deleted_manifests_count = 0;
  int64_t deleted_manifest_lists_count = 0;
  /// \brief Count of both table statistics and partition statistics files deleted.
  int64_t deleted_statistics_files_count = 0;
};

/// \brief Expire snapshots and clean up files they referenced.
///
/// Execute() rejects root manifests, commits snapshot expiration, then identifies files
/// referenced by expired snapshots. References from retained snapshots protect those
/// paths from deletion.
///
/// File deletion starts after a confirmed commit and successful file discovery.
/// Errors during the post-commit refresh or cleanup planning are reported with a
/// message indicating that expiration committed. Individual deletion failures are
/// logged, and the result counts successful deletions.
///
/// \code{.cpp}
/// ICEBERG_ASSIGN_OR_RAISE(auto action, iceberg::action::ExpireSnapshots::Make(table));
/// return action->ExpireOlderThan(cutoff_ms).RetainLast(2).Execute();
/// \endcode
class ICEBERG_EXPORT ExpireSnapshots : public Action<ExpireSnapshotsResult> {
 public:
  /// \brief Create a snapshot expiration action.
  /// \param table The table whose snapshots will be expired.
  /// \return The action, or InvalidArgument if the table is null.
  static Result<std::unique_ptr<ExpireSnapshots>> Make(std::shared_ptr<Table> table);

  /// \brief Add a snapshot to the expiration request.
  ///
  /// Call once per snapshot ID to request expiration of multiple snapshots.
  ///
  /// \param snapshot_id The ID of the snapshot to expire.
  /// \return Reference to this action for method chaining.
  ExpireSnapshots& ExpireSnapshotId(int64_t snapshot_id);

  /// \brief Request expiration of snapshots older than the given timestamp.
  /// \param timestamp_millis The cutoff in milliseconds since the Unix epoch.
  /// \return Reference to this action for method chaining.
  ExpireSnapshots& ExpireOlderThan(int64_t timestamp_millis);

  /// \brief Set the default minimum number of recent ancestors to retain.
  ///
  /// Explicit snapshot IDs can override this minimum, subject to branch and tag
  /// protection.
  ///
  /// \param num_snapshots The minimum number to retain. A value below one records a
  /// ValidationFailed error for Execute().
  /// \return Reference to this action for method chaining.
  ExpireSnapshots& RetainLast(int num_snapshots);

  /// \brief Set a callback for deleting individual files.
  ///
  /// The callback throws to report failure and may be retried up to three times for
  /// the same path.
  ///
  /// \param delete_func The callback to invoke with each path. An empty callback
  /// selects the table's FileIO.
  /// \return Reference to this action for method chaining.
  ExpireSnapshots& DeleteWith(std::function<void(const std::string&)> delete_func);

 private:
  explicit ExpireSnapshots(std::shared_ptr<Table> table);

  Result<ExpireSnapshotsResult> DoExecute() override;

  ActionContext context_;
  std::vector<int64_t> snapshot_ids_;
  std::optional<int64_t> expire_older_than_ms_;
  std::optional<int> retain_last_;
  std::function<void(const std::string&)> delete_func_;
};

}  // namespace iceberg::action
