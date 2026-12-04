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

#include "iceberg/util/reachable_file_util.h"

#include <concepts>
#include <ranges>
#include <utility>
#include <vector>

#include "iceberg/file_io.h"
#include "iceberg/manifest/manifest_entry.h"
#include "iceberg/manifest/manifest_reader.h"
#include "iceberg/snapshot.h"
#include "iceberg/statistics_file.h"
#include "iceberg/table_metadata.h"
#include "iceberg/util/executor_util_internal.h"
#include "iceberg/util/macros.h"

namespace iceberg {

namespace {

/// \brief Return the snapshots with the given IDs, failing if any is missing.
Result<std::vector<std::shared_ptr<Snapshot>>> SnapshotsByIds(
    const TableMetadata& metadata, const std::unordered_set<int64_t>& snapshot_ids) {
  std::vector<std::shared_ptr<Snapshot>> snapshots;
  if (snapshot_ids.empty()) {
    return snapshots;
  }
  snapshots.reserve(snapshot_ids.size());
  std::unordered_set<int64_t> found;
  found.reserve(snapshot_ids.size());
  for (const auto& snapshot : metadata.snapshots) {
    if (snapshot && snapshot_ids.contains(snapshot->snapshot_id) &&
        found.insert(snapshot->snapshot_id).second) {
      snapshots.push_back(snapshot);
    }
  }
  if (found.size() != snapshot_ids.size()) {
    for (int64_t snapshot_id : snapshot_ids) {
      if (!found.contains(snapshot_id)) {
        return NotFound("Snapshot with ID {} is not found", snapshot_id);
      }
    }
  }
  return snapshots;
}

template <typename Predicate>
  requires std::predicate<Predicate, int64_t>
std::vector<std::string> StatisticsFilesLocationsIf(const TableMetadata& metadata,
                                                    Predicate&& predicate) {
  std::vector<std::string> locations;
  for (const auto& stats_file : metadata.statistics) {
    if (stats_file && predicate(stats_file->snapshot_id)) {
      locations.push_back(stats_file->path);
    }
  }
  for (const auto& stats_file : metadata.partition_statistics) {
    if (stats_file && predicate(stats_file->snapshot_id)) {
      locations.push_back(stats_file->path);
    }
  }
  return locations;
}

template <typename Predicate>
  requires std::predicate<Predicate, int64_t>
std::vector<std::string> ManifestListLocationsIf(const TableMetadata& metadata,
                                                 Predicate&& predicate) {
  std::vector<std::string> locations;
  for (const auto& snapshot : metadata.snapshots) {
    if (snapshot && !snapshot->manifest_list.empty() &&
        predicate(snapshot->snapshot_id)) {
      locations.push_back(snapshot->manifest_list);
    }
  }
  return locations;
}

Result<std::unordered_set<ManifestFile>> ReadManifests(
    const Snapshot& snapshot, const std::shared_ptr<FileIO>& io) {
  SnapshotReader snapshot_reader(&snapshot);
  ICEBERG_ASSIGN_OR_RAISE(auto snapshot_manifests, snapshot_reader.Manifests(io));
  return snapshot_manifests | std::views::as_rvalue |
         std::ranges::to<std::unordered_set<ManifestFile>>();
}

Result<std::unordered_set<ManifestFile>> ReadManifests(
    const std::vector<std::shared_ptr<Snapshot>>& snapshots,
    const std::shared_ptr<FileIO>& io, OptionalExecutor executor) {
  return ParallelCollect(executor, snapshots,
                         [&io](const std::shared_ptr<Snapshot>& snapshot) {
                           return ReadManifests(*snapshot, io);
                         });
}

}  // namespace

Result<std::unordered_set<std::string>> ReachableFileUtil::MetadataFileLocations(
    const TableMetadata& metadata, std::string_view metadata_file_location,
    bool recursive, const std::shared_ptr<FileIO>& io) {
  std::unordered_set<std::string> locations;
  if (!metadata_file_location.empty()) {
    locations.emplace(metadata_file_location);
  }

  const TableMetadata* current = &metadata;
  std::unique_ptr<TableMetadata> previous;
  while (true) {
    for (const auto& entry : current->metadata_log) {
      locations.insert(entry.metadata_file);
    }
    if (!recursive || current->metadata_log.empty()) {
      return locations;
    }
    // TODO(any): stop the walk when the previous metadata file is not found, since the
    // history then ends normally, and fail only on other read errors, whose reachable
    // files are unknown. Both are reported as an IOError today, so the walk fails on
    // either.
    ICEBERG_ASSIGN_OR_RAISE(
        previous,
        TableMetadataUtil::Read(*io, current->metadata_log.back().metadata_file));
    current = previous.get();
  }
}

std::vector<std::string> ReachableFileUtil::ManifestListLocations(
    const TableMetadata& metadata) {
  return ManifestListLocationsIf(metadata, [](int64_t) { return true; });
}

std::vector<std::string> ReachableFileUtil::ManifestListLocations(
    const TableMetadata& metadata, const std::unordered_set<int64_t>& snapshot_ids) {
  return ManifestListLocationsIf(
      metadata, [&](int64_t snapshot_id) { return snapshot_ids.contains(snapshot_id); });
}

std::vector<std::string> ReachableFileUtil::StatisticsFilesLocations(
    const TableMetadata& metadata) {
  return StatisticsFilesLocationsIf(metadata, [](int64_t) { return true; });
}

std::vector<std::string> ReachableFileUtil::StatisticsFilesLocationsForSnapshots(
    const TableMetadata& metadata, const std::unordered_set<int64_t>& snapshot_ids) {
  return StatisticsFilesLocationsIf(
      metadata, [&](int64_t snapshot_id) { return snapshot_ids.contains(snapshot_id); });
}

Result<std::unordered_set<ManifestFile>> ReachableFileUtil::ReachableManifests(
    const TableMetadata& metadata, const std::shared_ptr<FileIO>& io,
    OptionalExecutor executor) {
  auto snapshots =
      metadata.snapshots |
      std::views::filter([](const auto& snapshot) { return snapshot != nullptr; }) |
      std::ranges::to<std::vector<std::shared_ptr<Snapshot>>>();
  return ReadManifests(snapshots, io, executor);
}

Result<std::unordered_set<ManifestFile>> ReachableFileUtil::ManifestsForSnapshots(
    const TableMetadata& metadata, const std::unordered_set<int64_t>& snapshot_ids,
    const std::shared_ptr<FileIO>& io, OptionalExecutor executor) {
  ICEBERG_ASSIGN_OR_RAISE(auto snapshots, SnapshotsByIds(metadata, snapshot_ids));
  return ReadManifests(snapshots, io, executor);
}

Result<std::unordered_set<std::string>> ReachableFileUtil::LiveFileLocations(
    const ManifestFile& manifest, const TableMetadata& metadata,
    const std::shared_ptr<FileIO>& io) {
  ICEBERG_ASSIGN_OR_RAISE(auto schema, metadata.Schema());
  ICEBERG_ASSIGN_OR_RAISE(auto spec,
                          metadata.PartitionSpecById(manifest.partition_spec_id));
  ICEBERG_ASSIGN_OR_RAISE(
      auto reader,
      ManifestReader::Make(manifest, io, std::move(schema), std::move(spec)));
  // Only the file paths are needed, so partition values and metrics are not decoded.
  reader->Select({"file_path"});
  ICEBERG_ASSIGN_OR_RAISE(auto entries, reader->LiveEntries());

  std::unordered_set<std::string> file_paths;
  for (const auto& entry : entries) {
    if (entry.data_file) {
      file_paths.insert(entry.data_file->file_path);
    }
  }
  return file_paths;
}

Result<std::unordered_set<std::string>> ReachableFileUtil::LiveFileLocationsForManifests(
    const std::unordered_set<ManifestFile>& manifests, const TableMetadata& metadata,
    const std::shared_ptr<FileIO>& io, OptionalExecutor executor) {
  return ParallelCollect(executor, manifests,
                         [&metadata, &io](const ManifestFile& manifest) {
                           return LiveFileLocations(manifest, metadata, io);
                         });
}

}  // namespace iceberg
