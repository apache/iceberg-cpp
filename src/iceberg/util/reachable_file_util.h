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

/// \file iceberg/util/reachable_file_util.h
/// \brief Utility functions for locating files reachable from table metadata.

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <unordered_set>
#include <vector>

#include "iceberg/iceberg_export.h"
#include "iceberg/manifest/manifest_list.h"
#include "iceberg/result.h"
#include "iceberg/type_fwd.h"
#include "iceberg/util/executor.h"

namespace iceberg {

/// \brief Utility functions for locating files reachable from table metadata.
///
/// The location functions collect the metadata, manifest list and statistics files
/// that a table references. The manifest functions read manifest lists and manifests
/// to find the manifests and content files that snapshots reference.
class ICEBERG_EXPORT ReachableFileUtil {
 public:
  /// \brief Returns the locations of the JSON metadata files of a table.
  ///
  /// These are the given metadata file and the files listed in its metadata log.
  ///
  /// \param metadata The table metadata
  /// \param metadata_file_location The location of the metadata file; skipped if empty
  /// \param recursive When true, read the most recent readable previous metadata file
  /// and continue through its metadata log, so that files pruned from the current log
  /// are also returned. When false, only files listed in the given metadata are
  /// returned.
  /// \param io The FileIO used to read previous metadata files; only used when
  /// recursive is true
  static Result<std::unordered_set<std::string>> MetadataFileLocations(
      const TableMetadata& metadata, std::string_view metadata_file_location,
      bool recursive, const std::shared_ptr<FileIO>& io);

  /// \brief Returns the manifest list locations of all snapshots.
  static std::vector<std::string> ManifestListLocations(const TableMetadata& metadata);

  /// \brief Returns the manifest list locations of the given snapshots.
  ///
  /// \param metadata The table metadata
  /// \param snapshot_ids IDs of the snapshots whose manifest lists are returned
  static std::vector<std::string> ManifestListLocations(
      const TableMetadata& metadata, const std::unordered_set<int64_t>& snapshot_ids);

  /// \brief Returns the locations of all statistics and partition statistics files.
  static std::vector<std::string> StatisticsFilesLocations(const TableMetadata& metadata);

  /// \brief Returns the locations of statistics and partition statistics files for the
  /// given snapshots.
  ///
  /// \param metadata The table metadata
  /// \param snapshot_ids IDs of the snapshots whose statistics files are returned
  static std::vector<std::string> StatisticsFilesLocationsForSnapshots(
      const TableMetadata& metadata, const std::unordered_set<int64_t>& snapshot_ids);

  /// \brief Returns the manifests referenced by any snapshot.
  ///
  /// Manifests are deduplicated by path. When manifest lists describe the same
  /// manifest differently, for example with different first row IDs after a v3
  /// upgrade, which descriptor is returned is unspecified; use the result for the
  /// manifest's path and contents, and read per-snapshot descriptors from the snapshot.
  ///
  /// \param metadata The table metadata
  /// \param io The FileIO used to read manifest lists
  /// \param executor Executor to read manifest lists with, or std::nullopt to read them
  /// serially
  static Result<std::unordered_set<ManifestFile>> ReachableManifests(
      const TableMetadata& metadata, const std::shared_ptr<FileIO>& io,
      OptionalExecutor executor = std::nullopt);

  /// \brief Returns the manifests referenced by the given snapshots.
  ///
  /// Manifests are deduplicated by path, as in ReachableManifests.
  ///
  /// \param metadata The table metadata
  /// \param snapshot_ids IDs of the snapshots to read; each must exist in metadata
  /// \param io The FileIO used to read manifest lists
  /// \param executor Executor to read manifest lists with, or std::nullopt to read them
  /// serially
  static Result<std::unordered_set<ManifestFile>> ManifestsForSnapshots(
      const TableMetadata& metadata, const std::unordered_set<int64_t>& snapshot_ids,
      const std::shared_ptr<FileIO>& io, OptionalExecutor executor = std::nullopt);

  /// \brief Returns the paths of data and delete files in live entries of a manifest.
  ///
  /// \param manifest The manifest to read
  /// \param metadata Table metadata used for the current schema and the manifest's
  /// partition spec
  /// \param io The FileIO used to read the manifest
  static Result<std::unordered_set<std::string>> LiveFileLocations(
      const ManifestFile& manifest, const TableMetadata& metadata,
      const std::shared_ptr<FileIO>& io);

  /// \brief Returns the paths of data and delete files in live entries of manifests.
  ///
  /// Fails if any manifest cannot be read.
  ///
  /// \param manifests The manifests to read
  /// \param metadata Table metadata used for the current schema and the manifests'
  /// partition specs
  /// \param io The FileIO used to read the manifests
  /// \param executor Executor to read manifests with, or std::nullopt to read them
  /// serially
  static Result<std::unordered_set<std::string>> LiveFileLocationsForManifests(
      const std::unordered_set<ManifestFile>& manifests, const TableMetadata& metadata,
      const std::shared_ptr<FileIO>& io, OptionalExecutor executor = std::nullopt);
};

}  // namespace iceberg
