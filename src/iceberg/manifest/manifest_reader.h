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

/// \file iceberg/manifest/manifest_reader.h
/// Data reader interface for manifest files.

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

#include "iceberg/iceberg_export.h"
#include "iceberg/manifest/manifest_entry.h"
#include "iceberg/metrics/counter.h"
#include "iceberg/result.h"
#include "iceberg/type_fwd.h"
#include "iceberg/util/stream.h"

namespace iceberg {

/// \brief Stream of manifest entries.
using ManifestEntryStream = Stream<ManifestEntry>;

/// \brief Owning pointer to a manifest entry stream.
using ManifestEntryStreamPtr = std::unique_ptr<ManifestEntryStream>;

/// \brief Read manifest entries from a manifest file.
///
/// Implementations must override EntriesStream() and LiveEntriesStream(), returning
/// self-contained streams that may outlive the reader. Entries() and LiveEntries()
/// collect these streams into vectors.
class ICEBERG_EXPORT ManifestReader {
 public:
  virtual ~ManifestReader() = default;

  /// \brief Read all manifest entries in the manifest file.
  ///
  /// Collects EntriesStream() into a vector.
  Result<std::vector<ManifestEntry>> Entries();

  /// \brief Read only live (non-deleted) manifest entries.
  ///
  /// Collects LiveEntriesStream() into a vector.
  Result<std::vector<ManifestEntry>> LiveEntries();

  /// \brief Lazily read manifest entries.
  ///
  /// The returned stream is fallible and single-pass. It must own all resources
  /// required for consumption and must not depend on this reader remaining alive.
  virtual Result<ManifestEntryStreamPtr> EntriesStream() = 0;

  /// \brief Lazily read only live (non-deleted) manifest entries.
  ///
  /// The returned stream is fallible and single-pass. It must own all resources
  /// required for consumption and must not depend on this reader remaining alive.
  virtual Result<ManifestEntryStreamPtr> LiveEntriesStream() = 0;

  /// \brief Select specific columns of data file to read from the manifest entries.
  ///
  /// \note Column names should match the names in `DataFile` schema. Unmatched names
  /// will be ignored.
  /// \note An empty list selects no user columns. A list containing `*` selects all
  /// columns. If this method is not called, all columns are selected.
  virtual ManifestReader& Select(const std::vector<std::string>& columns) = 0;

  /// \brief Filter manifest entries by partition filter.
  ///
  /// \note Unlike the Java implementation, this method does not combine new expressions
  /// with existing ones. Each call replaces the previous partition filter.
  virtual ManifestReader& FilterPartitions(std::shared_ptr<Expression> expr) = 0;

  /// \brief Filter manifest entries to a specific set of partitions.
  virtual ManifestReader& FilterPartitions(
      std::shared_ptr<class PartitionSet> partition_set) = 0;

  /// \brief Filter manifest entries by row-level filter.
  ///
  /// \note Unlike the Java implementation, this method does not combine new expressions
  /// with existing ones. Each call replaces the previous row filter.
  virtual ManifestReader& FilterRows(std::shared_ptr<Expression> expr) = 0;

  /// \brief Set case sensitivity for column name matching.
  virtual ManifestReader& CaseSensitive(bool case_sensitive) = 0;

  /// \brief Try to drop stats from returned DataFile objects.
  virtual ManifestReader& TryDropStats() = 0;

  /// \brief Set a counter to increment for each entry skipped by per-entry filters.
  virtual ManifestReader& SkipCounter(std::shared_ptr<Counter> counter) = 0;

  /// \brief Determine whether stats should be dropped based on selected columns.
  ///
  /// Returns true if the selected columns do not include any stats columns, or only
  /// include record_count (which is a primitive, not a large map).
  static bool ShouldDropStats(const std::vector<std::string>& columns);

  /// \brief Creates a reader for a manifest file.
  /// \param manifest A ManifestFile object containing metadata about the manifest.
  /// \param file_io File IO implementation to use.
  /// \param schema Schema used to bind the partition type.
  /// \param spec Partition spec used for this manifest file.
  /// \param is_committed Whether the manifest was committed by an older snapshot.
  /// \return A Result containing the reader or an error.
  static Result<std::unique_ptr<ManifestReader>> Make(const ManifestFile& manifest,
                                                      std::shared_ptr<FileIO> file_io,
                                                      std::shared_ptr<Schema> schema,
                                                      std::shared_ptr<PartitionSpec> spec,
                                                      bool is_committed = true);

  /// \brief Creates a reader for a manifest file using specs keyed by ID.
  /// \param manifest A ManifestFile object containing metadata about the manifest.
  /// \param file_io File IO implementation to use.
  /// \param schema Schema used to bind the partition type.
  /// \param specs_by_id Mapping of partition spec ID to PartitionSpec.
  /// \param is_committed Whether the manifest was committed by an older snapshot.
  /// \return A Result containing the reader or an error.
  static Result<std::unique_ptr<ManifestReader>> Make(
      const ManifestFile& manifest, std::shared_ptr<FileIO> file_io,
      std::shared_ptr<Schema> schema,
      const std::unordered_map<int32_t, std::shared_ptr<PartitionSpec>>& specs_by_id,
      bool is_committed = true);

  /// \brief Creates a reader for a manifest file.
  /// \param manifest_location Path to the manifest file.
  /// \param manifest_length Length of the manifest file.
  /// \param file_io File IO implementation to use.
  /// \param schema Schema used to bind the partition type.
  /// \param spec Partition spec used for this manifest file.
  /// \param inheritable_metadata Inheritable metadata.
  /// \param first_row_id First row ID to use for the manifest entries.
  /// \param is_committed Whether the manifest was committed by an older snapshot.
  /// \return A Result containing the reader or an error.
  static Result<std::unique_ptr<ManifestReader>> Make(
      std::string_view manifest_location, std::optional<int64_t> manifest_length,
      std::shared_ptr<FileIO> file_io, std::shared_ptr<Schema> schema,
      std::shared_ptr<PartitionSpec> spec,
      std::unique_ptr<InheritableMetadata> inheritable_metadata,
      std::optional<int64_t> first_row_id = std::nullopt, bool is_committed = true);

  /// \brief Add stats columns to the column list if needed.
  static std::vector<std::string> WithStatsColumns(
      const std::vector<std::string>& columns);
};

/// \brief Read manifest files from a manifest list file.
class ICEBERG_EXPORT ManifestListReader {
 public:
  virtual ~ManifestListReader() = default;

  /// \brief Read all manifest files in the manifest list file.
  virtual Result<std::vector<ManifestFile>> Files() const = 0;

  /// \brief Get the metadata of the manifest list file.
  virtual Result<std::unordered_map<std::string, std::string>> Metadata() const = 0;

  /// \brief Creates a reader for the manifest list.
  ///
  /// This overload does not resolve a snapshot's encryption key ID. Use the
  /// snapshot overload to read an encrypted manifest list.
  /// \param manifest_list_location Path to the manifest list file.
  /// \param file_io File IO implementation to use.
  /// \return A Result containing the reader or an error.
  static Result<std::unique_ptr<ManifestListReader>> Make(
      std::string_view manifest_list_location, std::shared_ptr<FileIO> file_io);

  /// \brief Creates a reader for the manifest list of a snapshot.
  ///
  /// If the snapshot has an encryption `key-id`, `file_io` must be the table's
  /// EncryptingFileIO, which decrypts the manifest list.
  /// \param snapshot The snapshot.
  /// \param file_io File IO implementation to use.
  /// \return A Result containing the reader or an error.
  static Result<std::unique_ptr<ManifestListReader>> Make(
      const Snapshot& snapshot, std::shared_ptr<FileIO> file_io);
};

}  // namespace iceberg
