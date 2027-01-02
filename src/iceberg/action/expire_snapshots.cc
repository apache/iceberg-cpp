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

#include "iceberg/action/expire_snapshots.h"

#include <algorithm>
#include <exception>
#include <format>
#include <unordered_map>
#include <unordered_set>
#include <utility>

#include "iceberg/file_io.h"
#include "iceberg/logging/log_macros.h"
#include "iceberg/manifest/manifest_entry.h"
#include "iceberg/manifest/manifest_reader.h"
#include "iceberg/snapshot.h"
#include "iceberg/table.h"
#include "iceberg/table_metadata.h"
#include "iceberg/update/expire_snapshots.h"
#include "iceberg/util/macros.h"
#include "iceberg/util/reachable_file_util.h"
#include "iceberg/util/retry_util.h"

namespace iceberg::action {
namespace {

using CountField = int64_t ExpireSnapshotsResult::*;
using DeletionPlan = std::unordered_map<std::string, CountField>;

std::unordered_set<int64_t> ExpiredSnapshotIds(const TableMetadata& before,
                                               const TableMetadata& after) {
  std::unordered_set<int64_t> remaining;
  for (const auto& snapshot : after.snapshots) {
    if (snapshot) {
      remaining.insert(snapshot->snapshot_id);
    }
  }

  std::unordered_set<int64_t> expired;
  for (const auto& snapshot : before.snapshots) {
    if (snapshot && !remaining.contains(snapshot->snapshot_id)) {
      expired.insert(snapshot->snapshot_id);
    }
  }
  return expired;
}

Status AddContentFiles(const ManifestFile& manifest, const TableMetadata& metadata,
                       const std::shared_ptr<FileIO>& io, DeletionPlan& candidates) {
  ICEBERG_ASSIGN_OR_RAISE(auto schema, metadata.Schema());
  ICEBERG_ASSIGN_OR_RAISE(auto spec,
                          metadata.PartitionSpecById(manifest.partition_spec_id));
  ICEBERG_ASSIGN_OR_RAISE(
      auto reader,
      ManifestReader::Make(manifest, io, std::move(schema), std::move(spec)));
  reader->Select({"file_path", "content"});
  ICEBERG_ASSIGN_OR_RAISE(auto entries, reader->LiveEntriesStream());
  while (true) {
    ICEBERG_ASSIGN_OR_RAISE(auto entry, entries->Next());
    if (!entry) {
      return {};
    }
    if (!entry->data_file) {
      continue;
    }
    auto& file = *entry->data_file;
    switch (file.content) {
      case DataFile::Content::kData:
        candidates.try_emplace(std::move(file.file_path),
                               &ExpireSnapshotsResult::deleted_data_files_count);
        break;
      case DataFile::Content::kPositionDeletes:
        candidates.try_emplace(
            std::move(file.file_path),
            &ExpireSnapshotsResult::deleted_position_delete_files_count);
        break;
      case DataFile::Content::kEqualityDeletes:
        candidates.try_emplace(
            std::move(file.file_path),
            &ExpireSnapshotsResult::deleted_equality_delete_files_count);
        break;
    }
  }
}

Result<DeletionPlan> PlanDeletion(const TableMetadata& before, const TableMetadata& after,
                                  const std::shared_ptr<FileIO>& io,
                                  const std::unordered_set<int64_t>& expired) {
  ICEBERG_ASSIGN_OR_RAISE(auto retained_manifests,
                          ReachableFileUtil::ReachableManifests(after, io));
  ICEBERG_ASSIGN_OR_RAISE(auto expired_manifests,
                          ReachableFileUtil::ManifestsForSnapshots(before, expired, io));

  DeletionPlan candidates;
  // Scan shared manifests on the retained side to protect their live files.
  for (const auto& manifest : expired_manifests) {
    if (!retained_manifests.contains(manifest)) {
      candidates.try_emplace(manifest.manifest_path,
                             &ExpireSnapshotsResult::deleted_manifests_count);
      ICEBERG_RETURN_UNEXPECTED(AddContentFiles(manifest, before, io, candidates));
    }
  }
  for (auto& path : ReachableFileUtil::ManifestListLocations(before, expired)) {
    candidates.try_emplace(std::move(path),
                           &ExpireSnapshotsResult::deleted_manifest_lists_count);
  }
  for (auto& path :
       ReachableFileUtil::StatisticsFilesLocationsForSnapshots(before, expired)) {
    candidates.try_emplace(std::move(path),
                           &ExpireSnapshotsResult::deleted_statistics_files_count);
  }

  ICEBERG_ASSIGN_OR_RAISE(
      auto live_paths,
      ReachableFileUtil::LiveFileLocationsForManifests(retained_manifests, after, io));
  for (const auto& path : live_paths) {
    candidates.erase(path);
  }
  for (const auto& manifest : retained_manifests) {
    candidates.erase(manifest.manifest_path);
  }
  for (const auto& path : ReachableFileUtil::ManifestListLocations(after)) {
    candidates.erase(path);
  }
  for (const auto& path : ReachableFileUtil::StatisticsFilesLocations(after)) {
    candidates.erase(path);
  }
  return candidates;
}

Status DeleteFile(FileIO& io, const std::function<void(const std::string&)>& delete_func,
                  const std::string& path) {
  try {
    if (delete_func) {
      delete_func(path);
      return {};
    }
    return io.DeleteFile(path);
  } catch (const std::exception& e) {
    return IOError("Deletion of {} threw: {}", path, e.what());
  } catch (...) {
    return IOError("Deletion of {} threw an unknown exception", path);
  }
}

unexpected<Error> CleanupFailed(Error error) {
  error.message =
      std::format("Snapshot expiration committed but file cleanup could not start: {}",
                  error.message);
  return unexpected(std::move(error));
}

}  // namespace

Result<std::unique_ptr<ExpireSnapshots>> ExpireSnapshots::Make(
    std::shared_ptr<Table> table) {
  if (!table) {
    return InvalidArgument("Cannot create ExpireSnapshots without a table");
  }
  return std::unique_ptr<ExpireSnapshots>(new ExpireSnapshots(std::move(table)));
}

ExpireSnapshots::ExpireSnapshots(std::shared_ptr<Table> table)
    : context_{.table = std::move(table)} {}

ExpireSnapshots& ExpireSnapshots::ExpireSnapshotId(int64_t snapshot_id) {
  snapshot_ids_.push_back(snapshot_id);
  return *this;
}

ExpireSnapshots& ExpireSnapshots::ExpireOlderThan(int64_t timestamp_millis) {
  expire_older_than_ms_ = timestamp_millis;
  return *this;
}

ExpireSnapshots& ExpireSnapshots::RetainLast(int num_snapshots) {
  if (num_snapshots <= 0) {
    AddError(ValidationFailed("Number of snapshots to retain must be positive: {}",
                              num_snapshots));
  } else {
    retain_last_ = num_snapshots;
  }
  return *this;
}

ExpireSnapshots& ExpireSnapshots::DeleteWith(
    std::function<void(const std::string&)> delete_func) {
  delete_func_ = std::move(delete_func);
  return *this;
}

Result<ExpireSnapshotsResult> ExpireSnapshots::DoExecute() {
  auto& table = *context_.table;
  ICEBERG_RETURN_UNEXPECTED(table.Refresh());
  const std::shared_ptr<const TableMetadata> before = table.metadata();
  ICEBERG_CHECK(!std::ranges::any_of(before->snapshots,
                                     [](const auto& snapshot) {
                                       return snapshot &&
                                              snapshot->root_manifest.has_value();
                                     }),
                "Cannot run the snapshot expiration action with a root manifest");

  ICEBERG_ASSIGN_OR_RAISE(auto update, table.NewExpireSnapshots());
  for (auto snapshot_id : snapshot_ids_) {
    update->ExpireSnapshotId(snapshot_id);
  }
  if (expire_older_than_ms_) {
    update->ExpireOlderThan(*expire_older_than_ms_);
  }
  if (retain_last_) {
    update->RetainLast(*retain_last_);
  }
  // The action handles physical deletion so it can count successes by file type.
  ICEBERG_RETURN_UNEXPECTED(update->CleanupLevel(CleanupLevel::kNone).Commit());

  if (auto refreshed = table.Refresh(); !refreshed) {
    return CleanupFailed(std::move(refreshed.error()));
  }
  const std::shared_ptr<const TableMetadata> after = table.metadata();
  const auto expired = ExpiredSnapshotIds(*before, *after);
  if (expired.empty()) {
    return ExpireSnapshotsResult{};
  }
  if (!after->properties.Get(TableProperties::kGcEnabled)) {
    return CleanupFailed(
        ValidationFailed("Garbage collection is disabled in the refreshed metadata")
            .error());
  }
  const auto& io = table.io();
  auto plan = PlanDeletion(*before, *after, io, expired);
  if (!plan) {
    return CleanupFailed(std::move(plan.error()));
  }

  RetryRunner<retry::StopRetryOn<ErrorKind::kNotFound>> retry(
      RetryConfig{.num_retries = 3, .min_wait_ms = 100, .max_wait_ms = 1000});
  ExpireSnapshotsResult result;
  for (const auto& [path, count] : *plan) {
    auto deleted = retry.Run([&] { return DeleteFile(*io, delete_func_, path); });
    if (deleted) {
      ++(result.*count);
    } else {
      ICEBERG_LOG_WARN("Failed to delete {} during snapshot expiration: {}", path,
                       deleted.error().message);
    }
  }
  return result;
}

}  // namespace iceberg::action
