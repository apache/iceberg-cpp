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

#include "iceberg/update/expire_snapshots.h"

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <exception>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <ranges>
#include <string>
#include <tuple>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "iceberg/file_io.h"
#include "iceberg/logging/log_macros.h"
#include "iceberg/manifest/manifest_entry.h"
#include "iceberg/manifest/manifest_reader.h"
#include "iceberg/result.h"
#include "iceberg/schema.h"
#include "iceberg/snapshot.h"
#include "iceberg/statistics_file.h"
#include "iceberg/table.h"
#include "iceberg/table_metadata.h"
#include "iceberg/transaction.h"
#include "iceberg/util/error_collector.h"
#include "iceberg/util/executor_util_internal.h"
#include "iceberg/util/macros.h"
#include "iceberg/util/reachable_file_util.h"
#include "iceberg/util/retry_util.h"
#include "iceberg/util/snapshot_util.h"
#include "iceberg/util/string_util.h"
#include "iceberg/util/task_group.h"

namespace iceberg {

namespace {

Result<std::unique_ptr<ManifestReader>> MakeManifestReader(
    const ManifestFile& manifest, const std::shared_ptr<FileIO>& file_io,
    const TableMetadata& metadata) {
  ICEBERG_ASSIGN_OR_RAISE(auto schema, metadata.Schema());
  TableMetadataCache metadata_cache(&metadata);
  ICEBERG_ASSIGN_OR_RAISE(auto specs_by_id, metadata_cache.GetPartitionSpecsById());
  return ManifestReader::Make(manifest, file_io, std::move(schema), specs_by_id.get());
}

/// \brief True if a manifest could not be read because its file is missing.
///
/// FileIO implementations report a missing file as kNotFound, or as kIOError when it
/// is opened. kIOError also reports a failed read of a file that exists, which leaves
/// its entries unknown, so the file is skipped only if checking its size reports it
/// as missing.
bool IsMissingFile(const Error& error, const std::shared_ptr<FileIO>& io,
                   const std::string& location) {
  if (error.kind == ErrorKind::kNotFound) {
    return true;
  }
  if (error.kind != ErrorKind::kIOError) {
    return false;
  }
  auto file = io->NewInputFile(location);
  if (!file.has_value()) {
    return file.error().kind == ErrorKind::kNotFound;
  }
  auto size = file.value()->Size();
  return !size.has_value() && size.error().kind == ErrorKind::kNotFound;
}

/// \brief Abstract strategy for cleaning up files after snapshot expiration.
class FileCleanupStrategy {
 public:
  FileCleanupStrategy(std::shared_ptr<FileIO> file_io,
                      std::function<void(const std::string&)> delete_func,
                      OptionalExecutor delete_executor, OptionalExecutor plan_executor)
      : file_io_(std::move(file_io)),
        delete_func_(std::move(delete_func)),
        delete_executor_(std::move(delete_executor)),
        plan_executor_(std::move(plan_executor)) {}

  virtual ~FileCleanupStrategy() = default;

  /// \brief Clean up files that are only reachable by expired snapshots.
  ///
  /// \param metadata_before_expiration Table metadata before expiration.
  /// \param metadata_after_expiration Table metadata after expiration.
  /// \param level Controls which types of files are eligible for deletion.
  virtual Status CleanFiles(const TableMetadata& metadata_before_expiration,
                            const TableMetadata& metadata_after_expiration,
                            CleanupLevel level) = 0;

 protected:
  /// \brief Snapshot IDs present in `before` but not in `after`.
  static std::unordered_set<int64_t> ExpiredSnapshotIds(const TableMetadata& before,
                                                        const TableMetadata& after) {
    auto after_ids =
        after.snapshots |
        std::views::filter([](const auto& snapshot) { return snapshot != nullptr; }) |
        std::views::transform(&iceberg::Snapshot::snapshot_id) |
        std::ranges::to<std::unordered_set<int64_t>>();

    auto expired =
        before.snapshots | std::views::filter([&](const auto& snapshot) {
          return snapshot != nullptr && !after_ids.contains(snapshot->snapshot_id);
        }) |
        std::views::transform(&iceberg::Snapshot::snapshot_id) |
        std::ranges::to<std::unordered_set<int64_t>>();
    return expired;
  }

  /// \brief Best-effort delete with bounded retry.
  void DeleteFiles(const std::unordered_set<std::string>& paths) {
    if (paths.empty()) {
      return;
    }

    if (!delete_func_) {
      std::vector<std::string> path_list(paths.begin(), paths.end());

      TaskGroup<retry::StopRetryOn<ErrorKind::kNotFound>> group(kDeleteRetryConfig);
      group.Submit([this, paths = std::move(path_list)]() -> Status {
        return file_io_->DeleteFiles(paths);
      });
      if (auto status = std::move(group).Run(); !status) {
        ICEBERG_LOG_WARN("Expiration deletion failed: {}", status.error().message);
      }
      return;
    }

    TaskGroup<retry::StopRetryOn<ErrorKind::kNotFound>> group(kDeleteRetryConfig);
    group.SetExecutor(delete_executor_);
    for (const auto& path : paths) {
      group.Submit([this, path]() -> Status {
        try {
          delete_func_(path);
          return {};
        } catch (const std::exception& e) {
          return IOError("Delete callback failed for {}: {}", path, e.what());
        } catch (...) {
          return IOError("Delete callback failed for {}", path);
        }
      });
    }
    if (auto status = std::move(group).Run(); !status) {
      ICEBERG_LOG_WARN("Expiration deletion failed: {}", status.error().message);
    }
  }

  bool HasAnyStatisticsFiles(const TableMetadata& metadata) const {
    return !metadata.statistics.empty() || !metadata.partition_statistics.empty();
  }

  std::unordered_set<std::string> StatisticsFilesToDelete(
      const TableMetadata& metadata_before_expiration,
      const TableMetadata& metadata_after_expiration) const {
    std::unordered_set<std::string> stats_files_to_delete;
    std::unordered_set<std::string> live_stats_paths;

    for (const auto& stats_file : metadata_after_expiration.statistics) {
      if (stats_file) {
        live_stats_paths.insert(stats_file->path);
      }
    }

    for (const auto& part_stats_file : metadata_after_expiration.partition_statistics) {
      if (part_stats_file) {
        live_stats_paths.insert(part_stats_file->path);
      }
    }

    for (const auto& stats_file : metadata_before_expiration.statistics) {
      if (stats_file && !live_stats_paths.contains(stats_file->path)) {
        stats_files_to_delete.insert(stats_file->path);
      }
    }

    for (const auto& part_stats_file : metadata_before_expiration.partition_statistics) {
      if (part_stats_file && !live_stats_paths.contains(part_stats_file->path)) {
        stats_files_to_delete.insert(part_stats_file->path);
      }
    }

    return stats_files_to_delete;
  }

  std::shared_ptr<FileIO> file_io_;
  std::function<void(const std::string&)> delete_func_;
  OptionalExecutor delete_executor_;
  OptionalExecutor plan_executor_;

 private:
  /// Retry budget for the FileIO bulk `DeleteFiles` path. Tight on purpose: file
  /// cleanup is best-effort and runs after a successful commit, so we'd rather give
  /// up than block the caller for minutes on a flaky storage layer.
  static constexpr RetryConfig kDeleteRetryConfig{
      .num_retries = 2,
      .min_wait_ms = 100,
      .max_wait_ms = 1000,
      .total_timeout_ms = 5000,
  };
};

/// \brief File cleanup strategy that determines safe deletions via full reachability.
///
/// Collects manifests from all expired and retained snapshots, prunes candidates
/// still referenced by retained snapshots, then deletes orphaned manifests, data
/// files, and manifest lists.
///
/// TODO(shangxinli): Add multi-threaded manifest reading support.
class ReachableFileCleanup : public FileCleanupStrategy {
 public:
  using FileCleanupStrategy::FileCleanupStrategy;

  Status CleanFiles(const TableMetadata& metadata_before_expiration,
                    const TableMetadata& metadata_after_expiration,
                    CleanupLevel level) override {
    const auto expired_snapshot_ids =
        ExpiredSnapshotIds(metadata_before_expiration, metadata_after_expiration);

    std::unordered_set<int64_t> retained_snapshot_ids;
    for (const auto& snapshot : metadata_after_expiration.snapshots) {
      if (snapshot) {
        retained_snapshot_ids.insert(snapshot->snapshot_id);
      }
    }

    std::unordered_set<std::string> manifest_lists_to_delete;
    for (int64_t snapshot_id : expired_snapshot_ids) {
      ICEBERG_ASSIGN_OR_RAISE(auto snapshot,
                              metadata_before_expiration.SnapshotById(snapshot_id));
      if (snapshot && !snapshot->manifest_list.empty()) {
        manifest_lists_to_delete.insert(snapshot->manifest_list);
      }
    }

    ICEBERG_ASSIGN_OR_RAISE(
        auto deletion_candidates,
        ReadManifests(metadata_before_expiration, expired_snapshot_ids));

    if (!deletion_candidates.empty()) {
      std::unordered_set<ManifestFile> current_manifests;
      ICEBERG_ASSIGN_OR_RAISE(
          auto manifests_to_delete,
          PruneReferencedManifests(metadata_after_expiration, retained_snapshot_ids,
                                   std::move(deletion_candidates), current_manifests));

      if (!manifests_to_delete.empty()) {
        if (level == CleanupLevel::kAll) {
          // Deleting data and delete files. Stop before deleting any file if the files
          // to delete cannot be determined. They stay in storage for orphan file
          // cleanup, and the manifests that list them stay for inspection.
          ICEBERG_ASSIGN_OR_RAISE(
              auto files_to_delete,
              FindFilesToDelete(metadata_before_expiration, metadata_after_expiration,
                                manifests_to_delete, current_manifests));
          DeleteFiles(files_to_delete);
        }

        // Deleting manifest files
        DeleteFiles(ManifestPaths(manifests_to_delete));
      }
    }

    // Deleting manifest-list files
    DeleteFiles(manifest_lists_to_delete);

    // Deleting statistics files
    if (HasAnyStatisticsFiles(metadata_before_expiration)) {
      DeleteFiles(
          StatisticsFilesToDelete(metadata_before_expiration, metadata_after_expiration));
    }

    return {};
  }

 private:
  /// \brief Collect manifests for a set of snapshots.
  Result<std::unordered_set<ManifestFile>> ReadManifests(
      const TableMetadata& metadata, const std::unordered_set<int64_t>& snapshot_ids) {
    return ReachableFileUtil::ManifestsForSnapshots(metadata, snapshot_ids, file_io_,
                                                    plan_executor_);
  }

  /// \brief Remove manifests still referenced by retained snapshots.
  Result<std::unordered_set<ManifestFile>> PruneReferencedManifests(
      const TableMetadata& metadata,
      const std::unordered_set<int64_t>& retained_snapshot_ids,
      std::unordered_set<ManifestFile> manifests_to_delete,
      std::unordered_set<ManifestFile>& current_manifests) {
    ICEBERG_ASSIGN_OR_RAISE(auto retained_manifests,
                            ReadManifests(metadata, retained_snapshot_ids));
    for (auto it = retained_manifests.begin(); it != retained_manifests.end();) {
      auto current = it++;
      manifests_to_delete.erase(*current);
      if (manifests_to_delete.empty()) {
        return manifests_to_delete;
      }
      current_manifests.insert(retained_manifests.extract(current));
    }
    return manifests_to_delete;
  }

  /// \brief Project manifests to manifest paths for deletion.
  std::unordered_set<std::string> ManifestPaths(
      const std::unordered_set<ManifestFile>& manifests) const {
    std::unordered_set<std::string> manifest_paths;
    manifest_paths.reserve(manifests.size());
    for (const auto& manifest : manifests) {
      manifest_paths.insert(manifest.manifest_path);
    }
    return manifest_paths;
  }

  /// \brief Find files to delete from manifests being removed.
  ///
  /// Expired manifests are resolved against the pre-expiration metadata, which may
  /// still hold their partition specs, and retained manifests against the committed
  /// metadata, which holds the specs that a transaction may have added.
  Result<std::unordered_set<std::string>> FindFilesToDelete(
      const TableMetadata& expired_metadata, const TableMetadata& retained_metadata,
      const std::unordered_set<ManifestFile>& manifests_to_delete,
      const std::unordered_set<ManifestFile>& current_manifests) {
    // Resolve the schema up front, so that a missing schema is not mistaken for a
    // missing manifest below.
    ICEBERG_RETURN_UNEXPECTED(expired_metadata.Schema());

    // Collect live file paths from manifests being deleted.
    auto live_file_results = ParallelCollect(
        plan_executor_, manifests_to_delete,
        [this, &expired_metadata](
            const ManifestFile& manifest) -> Result<std::unordered_set<std::string>> {
          ICEBERG_RETURN_UNEXPECTED(
              expired_metadata.PartitionSpecById(manifest.partition_spec_id));
          auto result =
              ReachableFileUtil::LiveFileLocations(manifest, expired_metadata, file_io_);
          // Skip expired manifests that are missing and keep scanning candidates, so
          // that the remaining expired files are still deleted. The missing manifest's
          // data files stay in storage and can be found later by orphan file cleanup.
          // This is what IgnoresExpiredDeleteManifestReadFailures asserts. Other
          // failures, such as a manifest that fails to decode, stop the cleanup.
          if (!result.has_value() &&
              IsMissingFile(result.error(), file_io_, manifest.manifest_path)) {
            return std::unordered_set<std::string>{};
          }
          return result;
        });
    ICEBERG_RETURN_UNEXPECTED(live_file_results);
    auto files_to_delete = std::move(live_file_results).value();
    if (files_to_delete.empty()) {
      return files_to_delete;
    }

    // Remove files still referenced by current manifests.
    auto current_live_results = ReachableFileUtil::LiveFileLocationsForManifests(
        current_manifests, retained_metadata, file_io_, plan_executor_);
    // Fail closed if any retained manifest cannot be read safely.
    ICEBERG_RETURN_UNEXPECTED(current_live_results);
    for (const auto& file_path : current_live_results.value()) {
      files_to_delete.erase(file_path);
    }

    return files_to_delete;
  }
};

/// \brief Incremental file cleanup strategy for simple linear-ancestry expirations.
///
/// Only safe when:
///   * No snapshot IDs were explicitly listed for expiration.
///   * No removed snapshots lived outside the current main ancestry.
///   * No retained snapshots live outside the current main ancestry.
///
/// Each manifest is attributed to its writer snapshot via added_snapshot_id, so
/// two snapshot passes are enough -- one over retained snapshots to learn which
/// manifests are still live, one over expired snapshots to learn which manifests,
/// manifest lists, and data files to drop. Cherry-pick protection via
/// SnapshotSummaryFields::kSourceSnapshotId prevents removing data that was
/// logically introduced by a snapshot whose changes are still present in the
/// current state under a different id.
///
/// TODO(shangxinli): Add multi-threaded manifest reading support.
class IncrementalFileCleanup : public FileCleanupStrategy {
 public:
  using FileCleanupStrategy::FileCleanupStrategy;

  Status CleanFiles(const TableMetadata& metadata_before_expiration,
                    const TableMetadata& metadata_after_expiration,
                    CleanupLevel level) override {
    const auto expired_snapshot_ids =
        ExpiredSnapshotIds(metadata_before_expiration, metadata_after_expiration);
    if (expired_snapshot_ids.empty()) {
      return {};
    }

    std::unordered_set<int64_t> valid_ids;
    valid_ids.reserve(metadata_after_expiration.snapshots.size());
    for (const auto& snapshot : metadata_after_expiration.snapshots) {
      if (snapshot) {
        valid_ids.insert(snapshot->snapshot_id);
      }
    }

    auto current_result = metadata_before_expiration.SnapshotById(
        metadata_before_expiration.current_snapshot_id);
    if (!current_result.has_value() || current_result.value() == nullptr) {
      return {};
    }

    // Only delete files removed by ancestors of the current table state.
    auto ancestors_result = SnapshotUtil::AncestorsOf(
        current_result.value()->snapshot_id, [&metadata_before_expiration](int64_t id) {
          return metadata_before_expiration.SnapshotById(id);
        });
    if (!ancestors_result.has_value()) {
      return {};
    }
    std::unordered_set<int64_t> ancestor_ids;
    ancestor_ids.reserve(ancestors_result.value().size());
    for (const auto& ancestor : ancestors_result.value()) {
      if (ancestor) {
        ancestor_ids.insert(ancestor->snapshot_id);
      }
    }

    // Protect snapshots whose changes were picked into the current ancestry.
    std::unordered_set<int64_t> picked_ancestor_snapshot_ids;
    picked_ancestor_snapshot_ids.reserve(ancestor_ids.size());
    for (const auto& ancestor : ancestors_result.value()) {
      if (!ancestor) {
        continue;
      }
      const auto& summary = ancestor->summary;
      auto it = summary.find(SnapshotSummaryFields::kSourceSnapshotId);
      if (it == summary.end()) {
        continue;
      }
      ICEBERG_ASSIGN_OR_RAISE(auto source_id,
                              StringUtils::ParseNumber<int64_t>(it->second));
      picked_ancestor_snapshot_ids.insert(source_id);
    }

    // Find manifests still referenced by a valid snapshot but written by an
    // expired snapshot. Their deleted entries point at data files now safe to
    // remove and become candidates for manifests_to_scan below. Full cleanup also
    // keeps one descriptor per retained manifest, to keep paths that are live again.
    std::mutex retained_mutex;
    std::map<std::string, ManifestFile> retained_by_path;
    ICEBERG_ASSIGN_OR_RAISE(
        auto valid_manifest_results,
        ParallelCollect(
            plan_executor_, metadata_after_expiration.snapshots,
            [&](const std::shared_ptr<Snapshot>& snapshot)
                -> Result<std::pair<std::unordered_set<std::string>,
                                    std::unordered_set<ManifestFile>>> {
              if (!snapshot) {
                return {};
              }
              // A retained manifest list that cannot be read would hide manifests
              // still in use, so stop instead of deleting them.
              SnapshotReader snapshot_reader(snapshot.get());
              ICEBERG_ASSIGN_OR_RAISE(auto manifests,
                                      snapshot_reader.Manifests(file_io_));
              std::unordered_set<std::string> valid_manifest_result;
              std::unordered_set<ManifestFile> scan_manifest_result;
              if (level == CleanupLevel::kAll) {
                std::lock_guard lock(retained_mutex);
                for (const auto& manifest : manifests) {
                  retained_by_path.try_emplace(manifest.manifest_path, manifest);
                }
              }
              for (auto& manifest : manifests) {
                valid_manifest_result.insert(manifest.manifest_path);

                ICEBERG_CHECK(manifest.added_snapshot_id.has_value(),
                              "Manifest {} has no snapshot ID", manifest.manifest_path);
                int64_t writer_id = manifest.added_snapshot_id.value();
                bool from_valid_snapshots = valid_ids.contains(writer_id);
                bool is_from_ancestor = ancestor_ids.contains(writer_id);
                bool is_picked = picked_ancestor_snapshot_ids.contains(writer_id);
                if (!from_valid_snapshots && (is_from_ancestor || is_picked) &&
                    manifest.has_deleted_files()) {
                  scan_manifest_result.insert(std::move(manifest));
                }
              }
              return std::pair(std::move(valid_manifest_result),
                               std::move(scan_manifest_result));
            }));
    auto [valid_manifests, manifests_to_scan] = std::move(valid_manifest_results);

    // Find manifests that were only referenced by snapshots that have expired,
    // and split them by what kind of cleanup they need:
    //   - manifests_to_delete: not referenced by any retained snapshot;
    //   - manifests_to_scan: from a current-state ancestor and has deleted
    //     entries (data files now safe to drop);
    //   - manifests_to_revert: written by an expiring non-ancestor snapshot
    //     and contains added entries -- those data files were never adopted.
    ICEBERG_ASSIGN_OR_RAISE(
        auto expired_manifest_results,
        ParallelCollect(
            plan_executor_, metadata_before_expiration.snapshots,
            [&](const std::shared_ptr<Snapshot>& snapshot)
                -> Result<std::tuple<
                    std::unordered_set<std::string>, std::unordered_set<std::string>,
                    std::unordered_set<ManifestFile>, std::unordered_set<ManifestFile>>> {
              if (!snapshot) {
                return {};
              }
              int64_t snapshot_id = snapshot->snapshot_id;
              if (valid_ids.contains(snapshot_id)) {
                return {};
              }

              // Skip cherry-picked snapshots; the picked snapshot owns its cleanup.
              if (picked_ancestor_snapshot_ids.contains(snapshot_id)) {
                return {};
              }

              int64_t source_snapshot_id = -1;
              auto src_it =
                  snapshot->summary.find(SnapshotSummaryFields::kSourceSnapshotId);
              if (src_it != snapshot->summary.end()) {
                auto source_snapshot_id_result =
                    StringUtils::ParseNumber<int64_t>(src_it->second);
                if (!source_snapshot_id_result.has_value()) {
                  return {};
                }
                source_snapshot_id = source_snapshot_id_result.value();
              }
              // If this commit was cherry-picked from a still-live snapshot, skip it.
              if (ancestor_ids.contains(source_snapshot_id) ||
                  picked_ancestor_snapshot_ids.contains(source_snapshot_id)) {
                return {};
              }

              // Skip a missing manifest list, but stop if one that exists cannot be
              // read, since the files it lists are then unknown.
              SnapshotReader snapshot_reader(snapshot.get());
              auto manifests_result = snapshot_reader.Manifests(file_io_);
              if (!manifests_result.has_value()) {
                if (IsMissingFile(manifests_result.error(), file_io_,
                                  snapshot->manifest_list)) {
                  return {};
                }
                return unexpected<Error>(std::move(manifests_result).error());
              }

              auto manifests = std::move(manifests_result).value();
              std::unordered_set<std::string> manifest_lists_to_delete;
              std::unordered_set<std::string> manifests_to_delete;
              std::unordered_set<ManifestFile> manifests_to_scan;
              std::unordered_set<ManifestFile> manifests_to_revert;
              for (auto& manifest : manifests) {
                if (valid_manifests.contains(manifest.manifest_path)) {
                  continue;
                }
                manifests_to_delete.insert(manifest.manifest_path);

                ICEBERG_CHECK(manifest.added_snapshot_id.has_value(),
                              "Manifest {} has no snapshot ID", manifest.manifest_path);
                int64_t writer_id = manifest.added_snapshot_id.value();
                bool is_from_ancestor = ancestor_ids.contains(writer_id);
                bool is_from_expiring_snapshot = expired_snapshot_ids.contains(writer_id);

                if (is_from_ancestor && manifest.has_deleted_files()) {
                  manifests_to_scan.insert(std::move(manifest));
                } else if (!is_from_ancestor && is_from_expiring_snapshot &&
                           manifest.has_added_files()) {
                  // The writer must be known-expired so missing history cannot make
                  // an ancestor look like a reverted snapshot.
                  manifests_to_revert.insert(std::move(manifest));
                }
              }
              if (!snapshot->manifest_list.empty()) {
                manifest_lists_to_delete.insert(snapshot->manifest_list);
              }
              return std::tuple(
                  std::move(manifest_lists_to_delete), std::move(manifests_to_delete),
                  std::move(manifests_to_scan), std::move(manifests_to_revert));
            }));
    auto [manifest_lists_to_delete, manifests_to_delete, expired_manifests_to_scan,
          manifests_to_revert] = std::move(expired_manifest_results);
    manifests_to_scan.merge(expired_manifests_to_scan);

    // Deleting data files
    if (level == CleanupLevel::kAll) {
      // Manifests may reference partition specs that were pruned during expiration
      // when CleanExpiredMetadata is enabled, so resolve schemas/specs against the
      // pre-expiration metadata.
      // Stop before deleting any file if planning fails. The expired files stay in
      // storage for orphan file cleanup, and the manifests that list them stay for
      // inspection.
      ICEBERG_ASSIGN_OR_RAISE(
          auto files_to_delete,
          FindFilesToDelete(metadata_before_expiration, metadata_after_expiration,
                            manifests_to_scan, manifests_to_revert, valid_ids,
                            valid_manifests, retained_by_path));
      DeleteFiles(files_to_delete);
    }

    // Deleting manifest files
    DeleteFiles(manifests_to_delete);

    // Deleting manifest-list files
    DeleteFiles(manifest_lists_to_delete);

    // Deleting statistics files
    if (HasAnyStatisticsFiles(metadata_before_expiration)) {
      DeleteFiles(
          StatisticsFilesToDelete(metadata_before_expiration, metadata_after_expiration));
    }

    return {};
  }

 private:
  /// \brief Read the entries of a manifest, or no entries if the manifest is missing
  /// and no retained snapshot references it.
  ///
  /// Other failures are returned, so that cleanup stops before deleting metadata
  /// whose data files could not be determined.
  Result<std::vector<ManifestEntry>> ReadEntries(
      const ManifestFile& manifest, const TableMetadata& metadata,
      const std::unordered_set<std::string>& retained_manifests) {
    auto entries = [&]() -> Result<std::vector<ManifestEntry>> {
      ICEBERG_ASSIGN_OR_RAISE(auto reader,
                              MakeManifestReader(manifest, file_io_, metadata));
      // Only the entry status, snapshot ID and file path are used, so partition
      // values and metrics are not decoded.
      reader->Select({"file_path"});
      return reader->Entries();
    }();
    if (!entries.has_value() && !retained_manifests.contains(manifest.manifest_path) &&
        IsMissingFile(entries.error(), file_io_, manifest.manifest_path)) {
      return std::vector<ManifestEntry>{};
    }
    return entries;
  }

  /// \brief Resolve the data files that the incremental pass identified for deletion.
  ///
  /// For manifests_to_scan, read DELETED entries whose snapshot id is no longer valid.
  /// For manifests_to_revert, read every ADDED entry.
  Result<std::unordered_set<std::string>> FindFilesToDelete(
      const TableMetadata& metadata, const TableMetadata& retained_metadata,
      const std::unordered_set<ManifestFile>& manifests_to_scan,
      const std::unordered_set<ManifestFile>& manifests_to_revert,
      const std::unordered_set<int64_t>& valid_ids,
      const std::unordered_set<std::string>& retained_manifests,
      const std::map<std::string, ManifestFile>& retained_manifest_files) {
    // Resolve the schema up front, so that a missing schema is not mistaken for a
    // missing manifest below.
    ICEBERG_RETURN_UNEXPECTED(metadata.Schema());
    auto files_to_delete = ParallelCollect(
        plan_executor_, manifests_to_scan,
        [this, &metadata, &valid_ids, &retained_manifests](
            const ManifestFile& manifest) -> Result<std::unordered_set<std::string>> {
          ICEBERG_ASSIGN_OR_RAISE(auto entries,
                                  ReadEntries(manifest, metadata, retained_manifests));
          std::unordered_set<std::string> result;
          for (const auto& entry : entries) {
            if (entry.status == ManifestStatus::kDeleted &&
                entry.snapshot_id.has_value() &&
                !valid_ids.contains(entry.snapshot_id.value()) && entry.data_file) {
              result.insert(entry.data_file->file_path);
            }
          }
          return result;
        },
        manifests_to_revert,
        [this, &metadata, &retained_manifests](
            const ManifestFile& manifest) -> Result<std::unordered_set<std::string>> {
          ICEBERG_ASSIGN_OR_RAISE(auto entries,
                                  ReadEntries(manifest, metadata, retained_manifests));
          std::unordered_set<std::string> result;
          for (const auto& entry : entries) {
            if (entry.status == ManifestStatus::kAdded && entry.data_file) {
              result.insert(entry.data_file->file_path);
            }
          }
          return result;
        });
    ICEBERG_RETURN_UNEXPECTED(files_to_delete);
    auto [scan_results, revert_results] = std::move(files_to_delete).value();
    scan_results.merge(revert_results);
    if (scan_results.empty()) {
      return scan_results;
    }

    // A path can be live again in a retained snapshot, for example a file that was
    // re-added, or a Puffin file that also holds live deletion vectors. Keep those.
    // Entries are streamed and only matching candidates are kept, so memory stays
    // proportional to the candidates.
    // Manifests are skipped once every candidate is known to be live. A manifest
    // that cannot be read only matters if some candidate is not, so read errors are
    // reported after all manifests were read, independent of the order.
    std::mutex live_mutex;
    std::optional<Error> read_error;
    std::unordered_set<std::string> live_candidates;
    std::atomic<bool> all_live = false;
    TaskGroup group;
    group.SetExecutor(plan_executor_);
    for (const auto& manifest : retained_manifest_files | std::views::values) {
      // A manifest without added or existing entries has no live entries.
      if (!manifest.has_added_files() && !manifest.has_existing_files()) {
        continue;
      }
      group.Submit([this, &manifest, &retained_metadata, &scan_results, &live_mutex,
                    &live_candidates, &all_live, &read_error]() -> Status {
        if (all_live.load(std::memory_order_relaxed)) {
          return {};
        }
        auto read = [&]() -> Status {
          ICEBERG_ASSIGN_OR_RAISE(auto schema, retained_metadata.Schema());
          ICEBERG_ASSIGN_OR_RAISE(
              auto spec, retained_metadata.PartitionSpecById(manifest.partition_spec_id));
          ICEBERG_ASSIGN_OR_RAISE(
              auto reader, ManifestReader::Make(manifest, file_io_, std::move(schema),
                                                std::move(spec)));
          reader->Select({"file_path"});
          ICEBERG_ASSIGN_OR_RAISE(auto entries, reader->LiveEntriesStream());
          while (true) {
            ICEBERG_ASSIGN_OR_RAISE(auto entry, entries->Next());
            if (!entry.has_value() || all_live.load(std::memory_order_relaxed)) {
              return {};
            }
            if (entry->data_file && scan_results.contains(entry->data_file->file_path)) {
              std::lock_guard lock(live_mutex);
              live_candidates.insert(std::move(entry->data_file->file_path));
              if (live_candidates.size() == scan_results.size()) {
                all_live.store(true, std::memory_order_relaxed);
              }
            }
          }
        };
        // Readers of malformed files may throw, which is a read error as well.
        Status status;
        try {
          status = read();
        } catch (const std::exception& e) {
          status =
              InvalidManifest("Failed to read {}: {}", manifest.manifest_path, e.what());
        } catch (...) {
          status = InvalidManifest("Failed to read {}", manifest.manifest_path);
        }
        if (!status.has_value()) {
          std::lock_guard lock(live_mutex);
          if (!read_error.has_value()) {
            read_error = std::move(status).error();
          }
        }
        return {};
      });
    }
    ICEBERG_RETURN_UNEXPECTED(std::move(group).Run());
    if (read_error.has_value() && !all_live.load(std::memory_order_relaxed)) {
      return unexpected<Error>(std::move(read_error).value());
    }
    for (const auto& path : live_candidates) {
      scan_results.erase(path);
    }
    return scan_results;
  }
};

/// \brief True if any retained snapshot sits outside the current main ancestry.
bool HasNonMainSnapshots(const TableMetadata& metadata) {
  auto current_result = metadata.SnapshotById(metadata.current_snapshot_id);
  if (!current_result.has_value() || current_result.value() == nullptr) {
    return !metadata.snapshots.empty();
  }
  auto ancestors_result = SnapshotUtil::AncestorsOf(
      current_result.value()->snapshot_id,
      [&metadata](int64_t id) { return metadata.SnapshotById(id); });
  if (!ancestors_result.has_value()) {
    return true;
  }
  std::unordered_set<int64_t> main_ancestors;
  for (const auto& a : ancestors_result.value()) {
    if (a) {
      main_ancestors.insert(a->snapshot_id);
    }
  }
  for (const auto& snapshot : metadata.snapshots) {
    if (snapshot && !main_ancestors.contains(snapshot->snapshot_id)) {
      return true;
    }
  }
  return false;
}

/// \brief True if any expired snapshot lived outside the current main ancestry.
///
/// When `before` has no current snapshot, the main-ancestor set is empty; any
/// removed snapshot then counts as "non-main" and returns true. This guards the
/// dispatch in Finalize() against picking incremental cleanup when the before-state
/// has snapshots but no current pointer.
bool HasRemovedNonMainAncestors(const TableMetadata& before, const TableMetadata& after) {
  std::unordered_set<int64_t> main_ancestors;
  auto current_result = before.SnapshotById(before.current_snapshot_id);
  if (current_result.has_value() && current_result.value() != nullptr) {
    auto ancestors_result = SnapshotUtil::AncestorsOf(
        current_result.value()->snapshot_id,
        [&before](int64_t id) { return before.SnapshotById(id); });
    if (!ancestors_result.has_value()) {
      return true;
    }
    for (const auto& a : ancestors_result.value()) {
      if (a) {
        main_ancestors.insert(a->snapshot_id);
      }
    }
  }
  std::unordered_set<int64_t> after_ids;
  after_ids.reserve(after.snapshots.size());
  for (const auto& s : after.snapshots) {
    if (s) {
      after_ids.insert(s->snapshot_id);
    }
  }
  for (const auto& snapshot : before.snapshots) {
    if (!snapshot) {
      continue;
    }
    bool removed = !after_ids.contains(snapshot->snapshot_id);
    bool in_main = main_ancestors.contains(snapshot->snapshot_id);
    if (removed && !in_main) {
      return true;
    }
  }
  return false;
}

}  // namespace

Result<std::shared_ptr<ExpireSnapshots>> ExpireSnapshots::Make(
    std::shared_ptr<TransactionContext> ctx) {
  ICEBERG_PRECHECK(ctx != nullptr, "Cannot create ExpireSnapshots without a context");
  return std::shared_ptr<ExpireSnapshots>(new ExpireSnapshots(std::move(ctx)));
}

ExpireSnapshots::ExpireSnapshots(std::shared_ptr<TransactionContext> ctx)
    : PendingUpdate(std::move(ctx)),
      current_time_ms_(CurrentTimePointMs()),
      default_max_ref_age_ms_(base().properties.Get(TableProperties::kMaxRefAgeMs)),
      default_min_num_snapshots_(
          base().properties.Get(TableProperties::kMinSnapshotsToKeep)),
      default_expire_older_than_(current_time_ms_ -
                                 std::chrono::milliseconds(base().properties.Get(
                                     TableProperties::kMaxSnapshotAgeMs))) {
  if (!base().properties.Get(TableProperties::kGcEnabled)) {
    AddError(
        ValidationFailed("Cannot expire snapshots: GC is disabled (deleting files may "
                         "corrupt other tables)"));
    return;
  }
}

ExpireSnapshots::~ExpireSnapshots() = default;

ExpireSnapshots& ExpireSnapshots::ExpireSnapshotId(int64_t snapshot_id) {
  snapshot_ids_to_expire_.push_back(snapshot_id);
  specified_snapshot_id_ = true;
  return *this;
}

ExpireSnapshots& ExpireSnapshots::ExpireOlderThan(int64_t timestamp_millis) {
  default_expire_older_than_ = TimePointMsFromUnixMs(timestamp_millis);
  return *this;
}

ExpireSnapshots& ExpireSnapshots::RetainLast(int num_snapshots) {
  ICEBERG_BUILDER_CHECK(num_snapshots > 0,
                        "Number of snapshots to retain must be positive: {}",
                        num_snapshots);
  default_min_num_snapshots_ = num_snapshots;
  return *this;
}

ExpireSnapshots& ExpireSnapshots::DeleteWith(
    std::function<void(const std::string&)> delete_func) {
  delete_func_ = std::move(delete_func);
  return *this;
}

ExpireSnapshots& ExpireSnapshots::PlanWith(Executor& executor) {
  plan_executor_ = std::ref(executor);
  return *this;
}

ExpireSnapshots& ExpireSnapshots::CleanupLevel(enum CleanupLevel level) {
  cleanup_level_ = level;
  return *this;
}

ExpireSnapshots& ExpireSnapshots::CleanExpiredMetadata(bool clean) {
  clean_expired_metadata_ = clean;
  return *this;
}

ExpireSnapshots& ExpireSnapshots::ExecuteDeleteWith(Executor& executor) {
  delete_executor_ = std::ref(executor);
  return *this;
}

Result<std::unordered_set<int64_t>> ExpireSnapshots::ComputeBranchSnapshotsToRetain(
    int64_t snapshot_id, TimePointMs expire_snapshot_older_than,
    int32_t min_snapshots_to_keep) const {
  ICEBERG_ASSIGN_OR_RAISE(auto snapshots,
                          SnapshotUtil::AncestorsOf(snapshot_id, [this](int64_t id) {
                            return base().SnapshotById(id);
                          }));

  std::unordered_set<int64_t> ids_to_retain;
  ids_to_retain.reserve(snapshots.size());

  for (const auto& ancestor : snapshots) {
    ICEBERG_DCHECK(ancestor != nullptr, "Ancestor snapshot is null");
    if (ids_to_retain.size() < static_cast<size_t>(min_snapshots_to_keep) ||
        ancestor->timestamp_ms >= expire_snapshot_older_than) {
      ids_to_retain.insert(ancestor->snapshot_id);
    } else {
      break;
    }
  }

  return ids_to_retain;
}

Result<std::unordered_set<int64_t>> ExpireSnapshots::ComputeAllBranchSnapshotIdsToRetain(
    const SnapshotToRef& refs) const {
  std::unordered_set<int64_t> snapshot_ids_to_retain;
  for (const auto& [key, ref] : refs) {
    if (ref->type() != SnapshotRefType::kBranch) {
      continue;
    }
    const auto& branch = std::get<SnapshotRef::Branch>(ref->retention);
    TimePointMs expire_snapshot_older_than =
        branch.max_snapshot_age_ms.has_value()
            ? current_time_ms_ -
                  std::chrono::milliseconds(branch.max_snapshot_age_ms.value())
            : default_expire_older_than_;
    int32_t min_snapshots_to_keep =
        branch.min_snapshots_to_keep.value_or(default_min_num_snapshots_);
    ICEBERG_ASSIGN_OR_RAISE(
        auto to_retain,
        ComputeBranchSnapshotsToRetain(ref->snapshot_id, expire_snapshot_older_than,
                                       min_snapshots_to_keep));
    snapshot_ids_to_retain.merge(to_retain);
  }
  return snapshot_ids_to_retain;
}

Result<std::unordered_set<int64_t>> ExpireSnapshots::UnreferencedSnapshotIdsToRetain(
    const SnapshotToRef& refs) const {
  std::unordered_set<int64_t> referenced_ids;
  for (const auto& [key, ref] : refs) {
    if (ref->type() == SnapshotRefType::kBranch) {
      ICEBERG_ASSIGN_OR_RAISE(
          auto snapshots, SnapshotUtil::AncestorsOf(ref->snapshot_id, [this](int64_t id) {
            return base().SnapshotById(id);
          }));
      for (const auto& snapshot : snapshots) {
        ICEBERG_DCHECK(snapshot != nullptr, "Ancestor snapshot is null");
        referenced_ids.insert(snapshot->snapshot_id);
      }
    } else {
      referenced_ids.insert(ref->snapshot_id);
    }
  }

  std::unordered_set<int64_t> ids_to_retain;
  for (const auto& snapshot : base().snapshots) {
    ICEBERG_DCHECK(snapshot != nullptr, "Snapshot is null");
    if (!referenced_ids.contains(snapshot->snapshot_id) &&
        snapshot->timestamp_ms >= default_expire_older_than_) {
      // unreferenced and not old enough to be expired
      ids_to_retain.insert(snapshot->snapshot_id);
    }
  }
  return ids_to_retain;
}

Result<ExpireSnapshots::SnapshotToRef> ExpireSnapshots::ComputeRetainedRefs(
    const SnapshotToRef& refs) const {
  const TableMetadata& base = this->base();
  SnapshotToRef retained_refs;

  for (const auto& [key, ref] : refs) {
    if (key == SnapshotRef::kMainBranch) {
      retained_refs[key] = ref;
      continue;
    }

    std::shared_ptr<Snapshot> snapshot;
    if (auto result = base.SnapshotById(ref->snapshot_id); result.has_value()) {
      snapshot = std::move(result.value());
    } else if (result.error().kind != ErrorKind::kNotFound) {
      ICEBERG_RETURN_UNEXPECTED(result);
    }

    auto max_ref_ags_ms = ref->max_ref_age_ms().value_or(default_max_ref_age_ms_);
    if (snapshot != nullptr) {
      if (current_time_ms_ - snapshot->timestamp_ms <=
          std::chrono::milliseconds(max_ref_ags_ms)) {
        retained_refs[key] = ref;
      }
    } else {
      // Removing invalid refs that point to non-existing snapshot
    }
  }

  return retained_refs;
}

Result<ExpireSnapshots::ApplyResult> ExpireSnapshots::Apply() {
  ICEBERG_RETURN_UNEXPECTED(CheckErrors());

  const TableMetadata& base = this->base();
  // Attempt to clean expired metadata even if there are no snapshots to expire.
  // Table metadata builder takes care of the case when this should actually be a no-op
  if (base.snapshots.empty() && !clean_expired_metadata_) {
    return {};
  }

  std::unordered_set<int64_t> ids_to_retain;
  ICEBERG_ASSIGN_OR_RAISE(auto retained_refs, ComputeRetainedRefs(base.refs));
  std::unordered_map<int64_t, std::vector<std::string>> retained_id_to_refs;
  for (const auto& [key, ref] : retained_refs) {
    int64_t snapshot_id = ref->snapshot_id;
    retained_id_to_refs.try_emplace(snapshot_id, std::vector<std::string>{});
    retained_id_to_refs[snapshot_id].push_back(key);
    ids_to_retain.insert(snapshot_id);
  }

  for (int64_t id : snapshot_ids_to_expire_) {
    ICEBERG_PRECHECK(!retained_id_to_refs.contains(id),
                     "Cannot expire {}. Still referenced by refs", id);
  }
  std::unordered_set<int64_t> explicit_snapshot_ids(snapshot_ids_to_expire_.begin(),
                                                    snapshot_ids_to_expire_.end());
  ICEBERG_ASSIGN_OR_RAISE(auto all_branch_snapshot_ids,
                          ComputeAllBranchSnapshotIdsToRetain(retained_refs));
  ICEBERG_ASSIGN_OR_RAISE(auto unreferenced_snapshot_ids,
                          UnreferencedSnapshotIdsToRetain(retained_refs));
  ids_to_retain.merge(all_branch_snapshot_ids);
  ids_to_retain.merge(unreferenced_snapshot_ids);

  ApplyResult result;
  result.metadata_before_expiration = std::make_shared<TableMetadata>(base);

  std::ranges::for_each(base.refs, [&retained_refs, &result](const auto& key_to_ref) {
    if (!retained_refs.contains(key_to_ref.first)) {
      result.refs_to_remove.push_back(key_to_ref.first);
    }
  });
  std::ranges::for_each(base.snapshots, [&explicit_snapshot_ids, &ids_to_retain,
                                         &result](const auto& snapshot) {
    if (snapshot && (explicit_snapshot_ids.contains(snapshot->snapshot_id) ||
                     !ids_to_retain.contains(snapshot->snapshot_id))) {
      result.snapshot_ids_to_remove.push_back(snapshot->snapshot_id);
    }
  });

  if (clean_expired_metadata_) {
    ICEBERG_ASSIGN_OR_RAISE(
        auto reachable_ids,
        ParallelCollect(
            plan_executor_, ids_to_retain,
            [this, &base](int64_t snapshot_id)
                -> Result<
                    std::pair<std::unordered_set<int32_t>, std::unordered_set<int32_t>>> {
              std::unordered_set<int32_t> spec_ids;
              std::unordered_set<int32_t> schema_ids;
              ICEBERG_ASSIGN_OR_RAISE(auto snapshot, base.SnapshotById(snapshot_id));
              SnapshotReader snapshot_reader(snapshot.get());
              ICEBERG_ASSIGN_OR_RAISE(auto manifests,
                                      snapshot_reader.Manifests(ctx_->table->io()));
              for (const auto& manifest : manifests) {
                spec_ids.insert(manifest.partition_spec_id);
              }
              if (snapshot->schema_id.has_value()) {
                schema_ids.insert(snapshot->schema_id.value());
              }
              return std::pair(std::move(spec_ids), std::move(schema_ids));
            }));

    std::unordered_set<int32_t> reachable_specs = {base.default_spec_id};
    std::unordered_set<int32_t> reachable_schemas = {base.current_schema_id};
    reachable_specs.merge(reachable_ids.first);
    reachable_schemas.merge(reachable_ids.second);

    result.partition_spec_ids_to_remove =
        base.partition_specs | std::views::filter([&reachable_specs](const auto& spec) {
          return !reachable_specs.contains(spec->spec_id());
        }) |
        std::views::transform(&PartitionSpec::spec_id) |
        std::ranges::to<std::vector<int32_t>>();
    result.schema_ids_to_remove =
        base.schemas | std::views::filter([&reachable_schemas](const auto& schema) {
          return !reachable_schemas.contains(schema->schema_id());
        }) |
        std::views::transform(&Schema::schema_id) |
        std::ranges::to<std::unordered_set<int32_t>>();
  }

  apply_result_ = result;
  return result;
}

Status ExpireSnapshots::Finalize(const TableMetadata& metadata_after_expiration) {
  // The cached Apply result belongs to this generation only; consume it regardless
  // of whether any physical cleanup happens.
  auto apply_result = std::exchange(apply_result_, std::nullopt);
  if (cleanup_level_ == CleanupLevel::kNone || !apply_result.has_value() ||
      apply_result->snapshot_ids_to_remove.empty()) {
    return {};
  }

  ICEBERG_PRECHECK(apply_result->metadata_before_expiration != nullptr,
                   "Missing pre-expiration table metadata for cleanup");
  const TableMetadata& metadata_before_expiration =
      *apply_result->metadata_before_expiration;

  // Pick incremental cleanup when the expiration is a simple linear-ancestry walk:
  // no explicit snapshot IDs, no removed snapshots outside main ancestry, and no
  // retained snapshots outside main ancestry.
  // An explicit transaction may apply later updates that add file references.
  // Reachable cleanup evaluates the final committed metadata and preserves those files.
  const bool can_use_incremental =
      !ctx_->transaction.has_value() && !specified_snapshot_id_ &&
      !HasRemovedNonMainAncestors(metadata_before_expiration,
                                  metadata_after_expiration) &&
      !HasNonMainSnapshots(metadata_after_expiration);

  if (can_use_incremental) {
    return IncrementalFileCleanup(ctx_->table->io(), delete_func_, delete_executor_,
                                  plan_executor_)
        .CleanFiles(metadata_before_expiration, metadata_after_expiration,
                    cleanup_level_);
  }
  return ReachableFileCleanup(ctx_->table->io(), delete_func_, delete_executor_,
                              plan_executor_)
      .CleanFiles(metadata_before_expiration, metadata_after_expiration, cleanup_level_);
}

}  // namespace iceberg
