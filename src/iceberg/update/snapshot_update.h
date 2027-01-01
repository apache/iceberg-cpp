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

/// \file iceberg/update/snapshot_update.h
/// \brief Define base APIs for snapshot updates.

#include <atomic>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "iceberg/compat/compiler.h"
#include "iceberg/encryption/encrypted_key.h"
#include "iceberg/iceberg_export.h"
#include "iceberg/result.h"
#include "iceberg/snapshot.h"
#include "iceberg/type_fwd.h"
#include "iceberg/update/pending_update.h"
#include "iceberg/util/executor.h"

namespace iceberg {

/// \brief API for table changes that produce snapshots.
///
/// This class contains common methods for all updates that create a new table
/// Snapshot. It also provides the shared implementation for snapshot ID
/// assignment, manifest list writing, retry-safe apply, and cleanup.
///
/// In the default C++23 package, setters return a reference to the concrete
/// derived update, so derived operations can be chained after base setters:
/// \code
///   append.ToBranch("branch").AppendFile(file);
/// \endcode
///
/// \note Packages built with ICEBERG_CXX20_COMPAT=ON return SnapshotUpdate& from
/// these setters, including for C++23 consumers. Call derived-specific operations
/// separately; chaining base setters and Commit() remains supported.
class ICEBERG_EXPORT SnapshotUpdate : public PendingUpdate {
 public:
  /// \brief Result of applying a snapshot update
  struct ApplyResult {
    // Null when applying an unconfigured update to an empty table.
    std::shared_ptr<Snapshot> snapshot;
    std::string target_branch;
    bool stage_only = false;
    /// Encryption keys the snapshot needs (the key encryption key and the manifest list
    /// key); committed together with it.
    std::vector<EncryptedKey> encryption_keys;
  };

  ~SnapshotUpdate() override;

  Kind kind() const override { return Kind::kUpdateSnapshot; }
  bool IsRetryable() const override { return true; }
  Status Commit() override;

  /// \brief Set the metrics reporter for this snapshot update.
  ///
  /// \param reporter The metrics reporter to use.
  /// \return Reference to this for method chaining.
#if ICEBERG_CXX20_COMPAT
  SnapshotUpdate& ReportWith(std::shared_ptr<MetricsReporter> reporter) {
    SetReporter(std::move(reporter));
    return *this;
  }
#else
  auto& ReportWith(this auto& self, std::shared_ptr<MetricsReporter> reporter) {
    static_cast<SnapshotUpdate&>(self).SetReporter(std::move(reporter));
    return self;
  }
#endif

  /// \brief Set a callback to delete files instead of the table's default.
  ///
  /// \param delete_func A function used to delete file locations.
  /// \return This update for method chaining.
  /// \note Cannot be called more than once.
#if ICEBERG_CXX20_COMPAT
  SnapshotUpdate& DeleteWith(std::function<Status(const std::string&)> delete_func) {
    SetDeleteFunction(std::move(delete_func));
    return *this;
  }
#else
  auto& DeleteWith(this auto& self,
                   std::function<Status(const std::string&)> delete_func) {
    static_cast<SnapshotUpdate&>(self).SetDeleteFunction(std::move(delete_func));
    return self;
  }
#endif

  /// \brief Stage a snapshot in table metadata, but do not make it current.
  ///
  /// The snapshot is assigned an ID and added to table metadata. The table's
  /// current snapshot ID is not updated.
  ///
  /// \return This update for method chaining.
#if ICEBERG_CXX20_COMPAT
  SnapshotUpdate& StageOnly() {
    SetStageOnly();
    return *this;
  }
#else
  auto& StageOnly(this auto& self) {
    static_cast<SnapshotUpdate&>(self).SetStageOnly();
    return self;
  }
#endif

  /// \brief Configure an executor for manifest planning work.
  ///
  /// \param executor Executor to use while planning manifests.
  /// \return Reference to this for method chaining.
#if ICEBERG_CXX20_COMPAT
  SnapshotUpdate& ScanManifestsWith(Executor& executor) {
    SetPlanExecutor(executor);
    return *this;
  }
#else
  auto& ScanManifestsWith(this auto& self, Executor& executor) {
    static_cast<SnapshotUpdate&>(self).SetPlanExecutor(executor);
    return self;
  }
#endif

  /// \brief Perform operations on a particular branch.
  ///
  /// \param branch The name of a SnapshotRef of type branch.
  /// \return This update for method chaining.
#if ICEBERG_CXX20_COMPAT
  SnapshotUpdate& ToBranch(const std::string& branch) {
    SetTargetBranch(branch);
    return *this;
  }
#else
  auto& ToBranch(this auto& self, const std::string& branch) {
    static_cast<SnapshotUpdate&>(self).SetTargetBranch(branch);
    return self;
  }
#endif

  /// \brief Set a summary property in the snapshot produced by this update.
  ///
  /// \param property A String property name.
  /// \param value A String property value.
  /// \return This update for method chaining.
#if ICEBERG_CXX20_COMPAT
  SnapshotUpdate& Set(const std::string& property, const std::string& value) {
    SetSummaryProperty(property, value);
    return *this;
  }
#else
  auto& Set(this auto& self, const std::string& property, const std::string& value) {
    static_cast<SnapshotUpdate&>(self).SetSummaryProperty(property, value);
    return self;
  }
#endif

  /// \brief Configure an executor and max writer count for writing new manifests.
  ///
  /// If this method is not called, manifest writes remain serial. When configured,
  /// files may be split into independent rolling-writer groups.
  ///
  /// \param executor Executor to use while writing manifests.
  /// \param parallelism Maximum number of concurrent manifest writers.
  /// \return This update for method chaining.
  /// \note Custom FileIO implementations and registered writer factories used for
  /// manifest writes must support concurrent calls when an executor is configured.
#if ICEBERG_CXX20_COMPAT
  SnapshotUpdate& WriteManifestsWith(Executor& executor, int32_t parallelism) {
    SetManifestWriter(executor, parallelism);
    return *this;
  }
#else
  auto& WriteManifestsWith(this auto& self, Executor& executor, int32_t parallelism) {
    static_cast<SnapshotUpdate&>(self).SetManifestWriter(executor, parallelism);
    return self;
  }
#endif

 protected:
  friend class Transaction;

  /// Build snapshot state for the transaction's current metadata.
  virtual Result<ApplyResult> Apply();
  Status Finalize(const TableMetadata& committed) override;
  Status PrepareForReplay() override;
  Status CleanStaged() override;

  struct ContentFileWithSequenceNumber {
    std::shared_ptr<DataFile> file;
    std::optional<int64_t> data_sequence_number;
  };

  explicit SnapshotUpdate(std::shared_ptr<TransactionContext> ctx);

  /// \brief Write data manifests for the given data files
  ///
  /// \param files Data files to write
  /// \param spec The partition spec to use
  /// \param data_sequence_number Optional data sequence number for the files
  /// \return A vector of manifest files
  Result<std::vector<ManifestFile>> WriteDataManifests(
      std::span<const std::shared_ptr<DataFile>> files,
      const std::shared_ptr<PartitionSpec>& spec,
      std::optional<int64_t> data_sequence_number = std::nullopt);

  Result<std::vector<ManifestFile>> WriteDeleteManifests(
      std::span<const ContentFileWithSequenceNumber> files,
      const std::shared_ptr<PartitionSpec>& spec);

  const std::string& target_branch() const { return target_branch_; }
  bool can_inherit_snapshot_id() const { return can_inherit_snapshot_id_; }
  const std::string& commit_uuid() const { return commit_uuid_; }
  int32_t manifest_count() const {
    return manifest_count_.load(std::memory_order_relaxed);
  }
  int32_t attempt() const { return attempt_.load(std::memory_order_relaxed); }
  int64_t target_manifest_size_bytes() const { return target_manifest_size_bytes_; }

  /// \brief Clear operation caches and register any remaining owned files.
  ///
  /// Do not delete files here. SnapshotUpdate deletes uncommitted paths through
  /// its staging registry. Generated paths must be registered before writing.
  /// External inputs become table-owned only after a successful commit.
  ///
  /// \param committed File paths protected by retained transaction snapshots.
  /// Empty when discarding all staged files.
  virtual Status CleanUncommitted(const std::unordered_set<std::string>& committed) = 0;

  /// \brief A string that describes the action that produced the new snapshot.
  ///
  /// \return A string operation name
  virtual std::string operation() = 0;

  /// \brief Validate the current metadata.
  ///
  /// Child operations can override this to add custom validation.
  ///
  /// \param current_metadata Current table metadata to validate
  /// \param snapshot Ending snapshot on the lineage which is being validated
  virtual Status Validate(const TableMetadata& current_metadata,
                          const std::shared_ptr<Snapshot>& snapshot) {
    return {};
  };

  /// \brief Apply the update's changes to the given metadata and snapshot.
  ///
  /// \param metadata_to_update The base table metadata to apply changes to
  /// \param snapshot Snapshot to apply the changes to
  /// \return A vector of manifest files for the new snapshot
  virtual Result<std::vector<ManifestFile>> Apply(
      const TableMetadata& metadata_to_update,
      const std::shared_ptr<Snapshot>& snapshot) = 0;

  /// \brief Get the summary map for this operation.
  ///
  /// \return A map of summary properties
  virtual std::unordered_map<std::string, std::string> Summary() = 0;

  /// \brief Set a summary property.
  ///
  /// Implementations may override this to retain custom properties across
  /// retry-safe summary rebuilds.
  virtual void SetSummaryProperty(const std::string& property, const std::string& value);

  /// \brief Get or generate the snapshot ID for the new snapshot.
  int64_t SnapshotId();

  /// Track a cleanup path and mark content files for later live-reference checks.
  void RegisterStagedFile(const std::string& path, bool is_content = false);

  Result<std::string> ManifestPath();
  Result<std::string> ManifestListPath();
  OptionalExecutor plan_executor() const { return plan_executor_; }
  SnapshotSummaryBuilder& summary_builder() { return summary_; }
  SnapshotSummaryBuilder BuildManifestCountSummary(
      std::span<const ManifestFile> manifests, int32_t replaced_manifests_count);

 private:
  /// \brief Returns the snapshot summary from the implementation and updates totals.
  Result<std::unordered_map<std::string, std::string>> ComputeSummary(
      const TableMetadata& previous);

  Status ReportCommit() const;
  Status CleanUncommittedFiles(const std::unordered_set<std::string>& committed);
  Status DeleteStagedFile(const std::string& path) noexcept;

 protected:
  SnapshotSummaryBuilder summary_;

 private:
  void SetReporter(std::shared_ptr<MetricsReporter> reporter) {
    reporter_ = std::move(reporter);
  }

  void SetDeleteFunction(std::function<Status(const std::string&)> delete_func) {
    if (delete_func_) {
      AddError(ErrorKind::kInvalidArgument, "Cannot set delete callback more than once");
      return;
    }
    delete_func_ = std::move(delete_func);
  }

  void SetStageOnly() { stage_only_ = true; }

  void SetPlanExecutor(Executor& executor) { plan_executor_ = std::ref(executor); }

  void SetTargetBranch(const std::string& branch) {
    if (branch.empty()) [[unlikely]] {
      AddError(ErrorKind::kInvalidArgument, "Branch name cannot be empty");
      return;
    }

    if (auto ref_it = base().refs.find(branch); ref_it != base().refs.end()) {
      if (ref_it->second->type() != SnapshotRefType::kBranch) {
        AddError(ErrorKind::kInvalidArgument,
                 "{} is a tag, not a branch. Tags cannot be targets for "
                 "producing snapshots",
                 branch);
        return;
      }
    }

    target_branch_ = branch;
  }

  void SetManifestWriter(Executor& executor, int32_t parallelism) {
    if (parallelism <= 0) [[unlikely]] {
      AddError(ErrorKind::kInvalidArgument,
               "Manifest write parallelism must be greater than 0, but was: {}",
               parallelism);
      return;
    }

    write_manifest_executor_ = std::ref(executor);
    write_manifest_parallelism_ = parallelism;
  }

  const bool can_inherit_snapshot_id_{true};
  const std::string commit_uuid_;
  OptionalExecutor write_manifest_executor_;
  int32_t write_manifest_parallelism_{1};
  std::atomic<int32_t> manifest_count_{0};
  std::atomic<int32_t> attempt_{0};
  // Protect both staging sets. All paths are registered before writes, including
  // partial and failed writes.
  std::mutex staging_mutex_;
  // Every file path created or owned by this update: manifests, manifest lists,
  // and content files. Terminal cleanup may delete paths from this set.
  std::unordered_set<std::string> staged_files_;
  // A subset of staged_files_ containing owned content files, such as merged
  // deletion vectors. Successful cleanup keeps these only when a retained
  // manifest still references them.
  std::unordered_set<std::string> staged_content_files_;
  const int64_t target_manifest_size_bytes_;
  std::optional<int64_t> snapshot_id_;
  OptionalExecutor plan_executor_;
  bool stage_only_{false};
  std::function<Status(const std::string&)> delete_func_;
  std::string target_branch_{SnapshotRef::kMainBranch};
  std::shared_ptr<Snapshot> staged_snapshot_;
  std::unique_ptr<CommitMetrics> commit_metrics_;
  std::shared_ptr<MetricsReporter> reporter_;
};

}  // namespace iceberg
