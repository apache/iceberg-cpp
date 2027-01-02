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

#include "iceberg/update/merging_snapshot_update.h"

#include <initializer_list>
#include <limits>
#include <memory>
#include <optional>
#include <ranges>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <variant>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "iceberg/avro/avro_register.h"
#include "iceberg/constants.h"
#include "iceberg/deletes/dv_util_internal.h"
#include "iceberg/deletes/dv_writer.h"
#include "iceberg/expression/expressions.h"
#include "iceberg/manifest/manifest_entry.h"
#include "iceberg/manifest/manifest_reader.h"
#include "iceberg/manifest/manifest_writer.h"
#include "iceberg/metrics/commit_report.h"
#include "iceberg/metrics/metrics_reporter.h"
#include "iceberg/partition_spec.h"
#include "iceberg/row/partition_values.h"
#include "iceberg/schema.h"
#include "iceberg/snapshot.h"
#include "iceberg/table.h"
#include "iceberg/table_metadata.h"
#include "iceberg/table_properties.h"
#include "iceberg/test/executor.h"
#include "iceberg/test/matchers.h"
#include "iceberg/test/retry.h"
#include "iceberg/test/update_test_base.h"
#include "iceberg/transaction.h"
#include "iceberg/update/delete_files.h"
#include "iceberg/update/expire_snapshots.h"
#include "iceberg/update/fast_append.h"
#include "iceberg/update/merge_append.h"
#include "iceberg/update/row_delta.h"
#include "iceberg/update/snapshot_manager.h"
#include "iceberg/update/update_partition_spec.h"
#include "iceberg/update/update_properties.h"
#include "iceberg/util/macros.h"

namespace iceberg {

namespace {

class MergingSnapshotCapturingReporter final : public MetricsReporter {
 public:
  Status Report(const MetricsReport& report) override {
    reports.push_back(report);
    return {};
  }

  std::vector<MetricsReport> reports;
};

}  // namespace

/// \brief Concrete subclass of MergingSnapshotUpdate for testing.
class TestMergeAppend : public MergingSnapshotUpdate {
 public:
  static Result<std::shared_ptr<TestMergeAppend>> Make(std::string table_name,
                                                       std::shared_ptr<Table> table) {
    ICEBERG_ASSIGN_OR_RAISE(
        auto ctx, TransactionContext::Make(std::move(table), TransactionKind::kUpdate));
    return std::shared_ptr<TestMergeAppend>(
        new TestMergeAppend(std::move(table_name), std::move(ctx)));
  }

  std::string operation() override { return "append"; }

  // Expose protected API for test access
  Result<std::shared_ptr<Snapshot>> StagedSnapshot() const {
    return ctx_->current().Snapshot();
  }

  Result<std::vector<ManifestFile>> ApplyForTest(
      const TableMetadata& metadata, const std::shared_ptr<Snapshot>& snapshot) {
    return MergingSnapshotUpdate::Apply(metadata, snapshot);
  }

  Result<std::vector<ManifestFile>> CommitManifests() {
    ICEBERG_RETURN_UNEXPECTED(Commit());
    ICEBERG_ASSIGN_OR_RAISE(auto snapshot, ctx_->table->current_snapshot());
    SnapshotReader snapshot_reader(snapshot.get());
    ICEBERG_ASSIGN_OR_RAISE(auto manifests, snapshot_reader.Manifests(ctx_->table->io()));
    return std::vector<ManifestFile>(manifests.begin(), manifests.end());
  }

  Status AddFile(std::shared_ptr<DataFile> file) { return AddDataFile(std::move(file)); }
  Status AddDelete(std::shared_ptr<DataFile> file) {
    return AddDeleteFile(std::move(file));
  }
  Status AddDelete(std::shared_ptr<DataFile> file, int64_t data_sequence_number) {
    return AddDeleteFile(std::move(file), data_sequence_number);
  }
  Status ValidateNoNewDeletesForDataFiles(const TableMetadata& metadata,
                                          int64_t starting_snapshot_id,
                                          std::shared_ptr<Expression> data_filter,
                                          const DataFileSet& replaced_files,
                                          const std::shared_ptr<Snapshot>& parent,
                                          std::shared_ptr<FileIO> io) const {
    return MergingSnapshotUpdate::ValidateNoNewDeletesForDataFiles(
        metadata, starting_snapshot_id, std::move(data_filter), replaced_files, parent,
        std::move(io), IsCaseSensitive());
  }
  Status RemoveDataFile(std::shared_ptr<DataFile> file) {
    return DeleteDataFile(std::move(file));
  }
  Status RemoveDeleteFile(std::shared_ptr<DataFile> file) {
    return DeleteDeleteFile(std::move(file));
  }
  Status AppendManifest(ManifestFile manifest) {
    return AddManifest(std::move(manifest));
  }
  Result<std::shared_ptr<PartitionSpec>> DataSpec() const {
    return MergingSnapshotUpdate::DataSpec();
  }
  Result<std::vector<ManifestFile>> WriteDeletesForTest(
      std::span<const std::shared_ptr<DataFile>> files,
      const std::shared_ptr<PartitionSpec>& spec) {
    auto entries = files | std::views::transform([](const auto& file) {
                     return ContentFileWithSequenceNumber{
                         .file = file, .data_sequence_number = std::nullopt};
                   }) |
                   std::ranges::to<std::vector>();
    return WriteDeleteManifests(entries, spec);
  }
  int64_t GeneratedSnapshotId() { return SnapshotId(); }
  void SetDataSeqNumber(int64_t seq) { SetNewDataFilesDataSequenceNumber(seq); }
  void SetCaseSensitive(bool case_sensitive) { CaseSensitive(case_sensitive); }
  static Status ValidateAddedDataFilesForTest(const TableMetadata& metadata,
                                              std::optional<int64_t> starting_snapshot_id,
                                              const std::shared_ptr<Snapshot>& parent,
                                              std::shared_ptr<FileIO> io) {
    return MergingSnapshotUpdate::ValidateAddedDataFiles(metadata, starting_snapshot_id,
                                                         nullptr, parent, std::move(io));
  }
  static Status ValidateAddedDataFilesForTest(const TableMetadata& metadata,
                                              int64_t starting_snapshot_id,
                                              const PartitionSet& partition_set,
                                              const std::shared_ptr<Snapshot>& parent,
                                              std::shared_ptr<FileIO> io) {
    return MergingSnapshotUpdate::ValidateAddedDataFiles(
        metadata, starting_snapshot_id, partition_set, parent, std::move(io));
  }
  static Status ValidateDataFilesExistForTest(
      const TableMetadata& metadata, int64_t starting_snapshot_id,
      const std::unordered_set<std::string>& file_paths, bool skip_deletes,
      std::shared_ptr<Expression> filter, const std::shared_ptr<Snapshot>& parent,
      std::shared_ptr<FileIO> io, bool case_sensitive = true) {
    return MergingSnapshotUpdate::ValidateDataFilesExist(
        metadata, starting_snapshot_id, file_paths, skip_deletes, std::move(filter),
        parent, std::move(io), case_sensitive);
  }
  static Status ValidateNoNewDeletesForDataFilesForTest(
      const TableMetadata& metadata, int64_t starting_snapshot_id,
      const DataFileSet& replaced_files, const std::shared_ptr<Snapshot>& parent,
      std::shared_ptr<FileIO> io, bool ignore_equality_deletes = false) {
    return MergingSnapshotUpdate::ValidateNoNewDeletesForDataFiles(
        metadata, starting_snapshot_id, replaced_files, parent, std::move(io),
        ignore_equality_deletes);
  }
  static Status ValidateNoNewDeletesForDataFilesForTest(
      const TableMetadata& metadata, int64_t starting_snapshot_id,
      std::shared_ptr<Expression> data_filter, const DataFileSet& replaced_files,
      const std::shared_ptr<Snapshot>& parent, std::shared_ptr<FileIO> io) {
    return MergingSnapshotUpdate::ValidateNoNewDeletesForDataFiles(
        metadata, starting_snapshot_id, std::move(data_filter), replaced_files, parent,
        std::move(io));
  }
  static Status ValidateNoNewDeleteFilesForTest(const TableMetadata& metadata,
                                                int64_t starting_snapshot_id,
                                                std::shared_ptr<Expression> data_filter,
                                                const std::shared_ptr<Snapshot>& parent,
                                                std::shared_ptr<FileIO> io) {
    return MergingSnapshotUpdate::ValidateNoNewDeleteFiles(
        metadata, starting_snapshot_id, std::move(data_filter), parent, std::move(io));
  }
  static Status ValidateNoNewDeleteFilesForTest(const TableMetadata& metadata,
                                                int64_t starting_snapshot_id,
                                                const PartitionSet& partition_set,
                                                const std::shared_ptr<Snapshot>& parent,
                                                std::shared_ptr<FileIO> io) {
    return MergingSnapshotUpdate::ValidateNoNewDeleteFiles(
        metadata, starting_snapshot_id, partition_set, parent, std::move(io));
  }
  static Status ValidateDeletedDataFilesForTest(const TableMetadata& metadata,
                                                int64_t starting_snapshot_id,
                                                std::shared_ptr<Expression> data_filter,
                                                const std::shared_ptr<Snapshot>& parent,
                                                std::shared_ptr<FileIO> io) {
    return MergingSnapshotUpdate::ValidateDeletedDataFiles(
        metadata, starting_snapshot_id, std::move(data_filter), parent, std::move(io));
  }
  static Status ValidateDeletedDataFilesForTest(const TableMetadata& metadata,
                                                int64_t starting_snapshot_id,
                                                const PartitionSet& partition_set,
                                                const std::shared_ptr<Snapshot>& parent,
                                                std::shared_ptr<FileIO> io) {
    return MergingSnapshotUpdate::ValidateDeletedDataFiles(
        metadata, starting_snapshot_id, partition_set, parent, std::move(io));
  }
  static Status ValidateAddedDVsForTest(
      const TableMetadata& metadata, int64_t starting_snapshot_id,
      std::shared_ptr<Expression> conflict_filter,
      const std::unordered_map<std::string, const DataFile*>& referenced_data_files,
      const std::shared_ptr<Snapshot>& parent, std::shared_ptr<FileIO> io) {
    return MergingSnapshotUpdate::ValidateAddedDVs(
        metadata, starting_snapshot_id, std::move(conflict_filter), referenced_data_files,
        parent, std::move(io));
  }

  bool HasDataFiles() const { return AddsDataFiles(); }
  bool HasDeleteFiles() const { return AddsDeleteFiles(); }
  bool HasDataDeletes() const { return DeletesDataFiles(); }

 private:
  TestMergeAppend(std::string table_name, std::shared_ptr<TransactionContext> ctx)
      : MergingSnapshotUpdate(std::move(table_name), std::move(ctx)) {}
};

class TestOverwriteUpdate : public MergingSnapshotUpdate {
 public:
  static Result<std::shared_ptr<TestOverwriteUpdate>> Make(std::string table_name,
                                                           std::shared_ptr<Table> table) {
    ICEBERG_ASSIGN_OR_RAISE(
        auto ctx, TransactionContext::Make(std::move(table), TransactionKind::kUpdate));
    return std::shared_ptr<TestOverwriteUpdate>(
        new TestOverwriteUpdate(std::move(table_name), std::move(ctx)));
  }

  std::string operation() override { return DataOperation::kOverwrite; }
  int64_t GeneratedSnapshotId() { return SnapshotId(); }

  Result<std::vector<ManifestFile>> ApplyForTest(
      const TableMetadata& metadata, const std::shared_ptr<Snapshot>& snapshot) {
    return MergingSnapshotUpdate::Apply(metadata, snapshot);
  }

  Status AddDelete(std::shared_ptr<DataFile> file) {
    return AddDeleteFile(std::move(file));
  }
  Status AddDelete(std::shared_ptr<DataFile> file, int64_t data_sequence_number) {
    return AddDeleteFile(std::move(file), data_sequence_number);
  }
  Status AddFile(std::shared_ptr<DataFile> file) { return AddDataFile(std::move(file)); }
  Status RemoveDataFile(std::shared_ptr<DataFile> file) {
    return DeleteDataFile(std::move(file));
  }
  Status RemoveDeleteFile(std::shared_ptr<DataFile> file) {
    return DeleteDeleteFile(std::move(file));
  }
  void SetFailAnyDelete() { FailAnyDelete(); }

 private:
  TestOverwriteUpdate(std::string table_name, std::shared_ptr<TransactionContext> ctx)
      : MergingSnapshotUpdate(std::move(table_name), std::move(ctx)) {}
};

class MergingSnapshotUpdateTest : public MinimalUpdateTestBase {
 protected:
  using DVMap = std::unordered_map<std::string, const DataFile*>;
  static void SetUpTestSuite() { avro::RegisterAll(); }

  void SetUp() override {
    MinimalUpdateTestBase::SetUp();

    ICEBERG_UNWRAP_OR_FAIL(spec_, table_->spec());
    ICEBERG_UNWRAP_OR_FAIL(schema_, table_->schema());

    file_a_ = MakeDataFile("/data/file_a.parquet", /*partition_x=*/1L);
    file_b_ = MakeDataFile("/data/file_b.parquet", /*partition_x=*/2L);
    file_c_ = MakeDataFile("/data/file_c.parquet", /*partition_x=*/3L);
  }

  std::shared_ptr<DataFile> MakeDataFile(const std::string& path, int64_t partition_x) {
    auto f = std::make_shared<DataFile>();
    f->content = DataFile::Content::kData;
    f->file_path = table_location_ + path;
    f->file_format = FileFormatType::kParquet;
    f->partition = PartitionValues(std::vector<Literal>{Literal::Long(partition_x)});
    f->file_size_in_bytes = 1024;
    f->record_count = 100;
    f->partition_spec_id = spec_->spec_id();
    return f;
  }

  std::shared_ptr<DataFile> MakeDeleteFile(const std::string& path, int64_t partition_x) {
    auto f = MakeDataFile(path, partition_x);
    f->content = DataFile::Content::kPositionDeletes;
    return f;
  }

  std::shared_ptr<DataFile> MakeDeletionVector(const std::string& path,
                                               const std::shared_ptr<DataFile>& data_file,
                                               int64_t record_count) {
    auto f = MakeDeleteFile(path, 0);
    f->file_format = FileFormatType::kPuffin;
    f->partition = data_file->partition;
    f->partition_spec_id = data_file->partition_spec_id;
    f->referenced_data_file = data_file->file_path;
    f->record_count = record_count;
    f->content_offset = 0;
    f->content_size_in_bytes = 100;
    return f;
  }

  Result<std::shared_ptr<DataFile>> WriteDeletionVector(
      const std::string& path, const std::shared_ptr<DataFile>& data_file,
      std::initializer_list<int64_t> positions) {
    ICEBERG_ASSIGN_OR_RAISE(
        auto writer,
        DVWriter::Make(DVWriterOptions{
            .path = path,
            .io = file_io_,
            .load_previous_deletes = [](std::string_view)
                -> Result<std::optional<PositionDeleteIndex>> { return std::nullopt; }}));
    for (const auto position : positions) {
      ICEBERG_RETURN_UNEXPECTED(
          writer->Delete(data_file->file_path, position, spec_, data_file->partition));
    }
    ICEBERG_RETURN_UNEXPECTED(writer->Close());
    ICEBERG_ASSIGN_OR_RAISE(auto result, writer->Metadata());
    ICEBERG_PRECHECK(result.data_files.size() == 1, "Expected one deletion vector");
    return result.data_files.front();
  }

  std::shared_ptr<DataFile> MakeEqualityDeleteFile(const std::string& path,
                                                   int64_t partition_x) {
    auto f = MakeDeleteFile(path, partition_x);
    f->content = DataFile::Content::kEqualityDeletes;
    f->equality_ids = {1};
    return f;
  }

  Result<std::shared_ptr<TestMergeAppend>> NewMergeAppend() {
    return TestMergeAppend::Make(TableName(), table_);
  }

  Result<std::shared_ptr<TestOverwriteUpdate>> NewOverwriteUpdate() {
    return TestOverwriteUpdate::Make(TableName(), table_);
  }

  void UpgradeTableToV3() {
    ICEBERG_UNWRAP_OR_FAIL(auto props, table_->NewUpdateProperties());
    props->Set(TableProperties::kFormatVersion.key(), "3");
    EXPECT_THAT(props->Commit(), IsOk());
    EXPECT_THAT(table_->Refresh(), IsOk());
  }

  void SetTableFormatVersion(int8_t format_version) {
    table_->metadata()->format_version = format_version;
  }

  void SetManifestTargetSizeBytes(int64_t size_bytes) {
    ICEBERG_UNWRAP_OR_FAIL(auto props, table_->NewUpdateProperties());
    props->Set(std::string(TableProperties::kManifestTargetSizeBytes.key()),
               std::to_string(size_bytes));
    EXPECT_THAT(props->Commit(), IsOk());
    EXPECT_THAT(table_->Refresh(), IsOk());
  }

  // Commit file_a_ with FastAppend and refresh the table.
  void CommitFileA() {
    ICEBERG_UNWRAP_OR_FAIL(auto fa, table_->NewFastAppend());
    fa->AppendFile(file_a_);
    EXPECT_THAT(fa->Commit(), IsOk());
    EXPECT_THAT(table_->Refresh(), IsOk());
  }

  void CommitV2FilesBeforeUpgrade() {
    ASSERT_EQ(table_->metadata()->format_version, 2);

    ICEBERG_UNWRAP_OR_FAIL(auto append, table_->NewFastAppend());
    append->AppendFile(file_a_).AppendFile(file_b_);
    ASSERT_THAT(append->Commit(), IsOk());
    ASSERT_THAT(table_->Refresh(), IsOk());

    auto equality_delete =
        MakeEqualityDeleteFile("/delete/upgrade_eq_delete.parquet", 1L);
    ICEBERG_UNWRAP_OR_FAIL(auto delta, table_->NewRowDelta());
    delta->AddDeletes(equality_delete);
    ASSERT_THAT(delta->Commit(), IsOk());
    ASSERT_THAT(table_->Refresh(), IsOk());

    ICEBERG_UNWRAP_OR_FAIL(auto overwrite, NewOverwriteUpdate());
    ASSERT_THAT(overwrite->RemoveDataFile(file_b_), IsOk());
    ASSERT_THAT(overwrite->AddFile(file_c_), IsOk());
    ASSERT_THAT(overwrite->Commit(), IsOk());
    ASSERT_THAT(table_->Refresh(), IsOk());
  }

  // Read all entries from a list of ManifestFiles.
  Result<std::vector<ManifestEntry>> ReadAllEntries(
      const std::vector<ManifestFile>& manifests, const TableMetadata& metadata) {
    std::vector<ManifestEntry> result;
    for (const auto& m : manifests) {
      ICEBERG_ASSIGN_OR_RAISE(auto spec, metadata.PartitionSpecById(m.partition_spec_id));
      ICEBERG_ASSIGN_OR_RAISE(auto schema, metadata.Schema());
      ICEBERG_ASSIGN_OR_RAISE(auto reader,
                              ManifestReader::Make(m, file_io_, schema, spec));
      ICEBERG_ASSIGN_OR_RAISE(auto entries, reader->Entries());
      result.insert(result.end(), entries.begin(), entries.end());
    }
    return result;
  }

  Result<std::unordered_map<std::string, std::optional<int64_t>>> DataFileFirstRowIds(
      const std::shared_ptr<Snapshot>& snapshot, const TableMetadata& metadata) {
    SnapshotReader snapshot_reader(snapshot.get());
    ICEBERG_ASSIGN_OR_RAISE(auto manifest_range, snapshot_reader.DataManifests(file_io_));
    std::vector<ManifestFile> manifests(manifest_range.begin(), manifest_range.end());
    ICEBERG_ASSIGN_OR_RAISE(auto entries, ReadAllEntries(manifests, metadata));

    std::unordered_map<std::string, std::optional<int64_t>> first_row_ids;
    for (const auto& entry : entries) {
      if (entry.data_file != nullptr) {
        first_row_ids.emplace(entry.data_file->file_path, entry.data_file->first_row_id);
      }
    }
    return first_row_ids;
  }

  // Write a manifest file containing the given data files.
  // Returns a manifest whose entries can inherit the snapshot ID assigned at commit.
  Result<ManifestFile> WriteManifest(
      const std::string& path, const std::vector<std::shared_ptr<DataFile>>& files) {
    ICEBERG_ASSIGN_OR_RAISE(
        auto writer,
        ManifestWriter::MakeWriter(/*format_version=*/2, std::nullopt, path, file_io_,
                                   spec_, schema_, ManifestContent::kData));
    for (const auto& f : files) {
      ManifestEntry entry;
      entry.status = ManifestStatus::kAdded;
      entry.snapshot_id = std::nullopt;
      entry.data_file = f;
      ICEBERG_RETURN_UNEXPECTED(writer->WriteAddedEntry(entry));
    }
    ICEBERG_RETURN_UNEXPECTED(writer->Close());
    return writer->ToManifestFile();
  }

  Result<ManifestFile> WriteDataManifest(
      const TableMetadata& metadata, const std::string& path,
      const std::vector<std::shared_ptr<DataFile>>& files, int64_t snapshot_id,
      int64_t sequence_number) {
    ICEBERG_ASSIGN_OR_RAISE(auto schema, metadata.Schema());
    ICEBERG_ASSIGN_OR_RAISE(auto spec, metadata.PartitionSpecById(spec_->spec_id()));
    ICEBERG_ASSIGN_OR_RAISE(
        auto writer,
        ManifestWriter::MakeWriter(metadata.format_version, snapshot_id, path, file_io_,
                                   spec, schema, ManifestContent::kData));
    for (const auto& f : files) {
      ICEBERG_RETURN_UNEXPECTED(writer->WriteAddedEntry(f, sequence_number));
    }
    ICEBERG_RETURN_UNEXPECTED(writer->Close());
    return writer->ToManifestFile();
  }

  Result<ManifestFile> WriteDeleteManifest(
      const TableMetadata& metadata, const std::string& path,
      const std::vector<std::shared_ptr<DataFile>>& files, int64_t snapshot_id,
      int64_t sequence_number) {
    ICEBERG_ASSIGN_OR_RAISE(auto schema, metadata.Schema());
    ICEBERG_ASSIGN_OR_RAISE(auto spec, metadata.PartitionSpecById(spec_->spec_id()));
    ICEBERG_ASSIGN_OR_RAISE(
        auto writer,
        ManifestWriter::MakeWriter(metadata.format_version, snapshot_id, path, file_io_,
                                   spec, schema, ManifestContent::kDeletes));
    for (const auto& f : files) {
      ManifestEntry entry;
      entry.status = ManifestStatus::kAdded;
      entry.snapshot_id = snapshot_id;
      entry.sequence_number = sequence_number;
      entry.data_file = f;
      ICEBERG_RETURN_UNEXPECTED(writer->WriteAddedEntry(entry));
    }
    ICEBERG_RETURN_UNEXPECTED(writer->Close());
    return writer->ToManifestFile();
  }

  Result<std::shared_ptr<Snapshot>> MakeSyntheticSnapshot(
      std::string operation, int64_t snapshot_id,
      std::optional<int64_t> parent_snapshot_id, int64_t sequence_number,
      const std::vector<ManifestFile>& manifests) {
    auto manifest_list_path = table_location_ + "/metadata/manifest-list-" +
                              std::to_string(snapshot_id) + ".avro";
    ICEBERG_ASSIGN_OR_RAISE(
        auto writer,
        ManifestListWriter::MakeWriter(table_->metadata()->format_version, snapshot_id,
                                       parent_snapshot_id, manifest_list_path, file_io_,
                                       sequence_number));
    ICEBERG_RETURN_UNEXPECTED(writer->AddAll(manifests));
    ICEBERG_RETURN_UNEXPECTED(writer->Close());

    ICEBERG_ASSIGN_OR_RAISE(
        auto snapshot,
        Snapshot::Make(sequence_number, snapshot_id, parent_snapshot_id, TimePointMs{},
                       std::move(operation), {}, table_->metadata()->current_schema_id,
                       manifest_list_path));
    return std::shared_ptr<Snapshot>(std::move(snapshot));
  }

  struct HistoryWithTwoDVs {
    std::shared_ptr<TableMetadata> metadata;
    std::shared_ptr<Snapshot> first_snapshot;
    std::shared_ptr<Snapshot> third_snapshot;
  };

  // Build first -> second -> third snapshot history where both the second and third
  // snapshots add a deletion vector for file_a_.
  Result<HistoryWithTwoDVs> MakeHistoryWithTwoDVs() {
    CommitFileA();
    ICEBERG_ASSIGN_OR_RAISE(auto first_snapshot, table_->current_snapshot());

    auto metadata = std::make_shared<TableMetadata>(*table_->metadata());
    metadata->format_version = 3;
    constexpr int64_t kSecondSnapshotId = 123456;
    constexpr int64_t kThirdSnapshotId = 123457;

    auto dv2 =
        MakeDeletionVector("/delete/dv-second.puffin", file_a_, /*record_count=*/1);
    ICEBERG_ASSIGN_OR_RAISE(
        auto second_manifest,
        WriteDeleteManifest(*metadata, table_location_ + "/metadata/dv-second.avro",
                            {dv2}, kSecondSnapshotId,
                            first_snapshot->sequence_number + 1));
    second_manifest.added_snapshot_id = kSecondSnapshotId;
    second_manifest.sequence_number = first_snapshot->sequence_number + 1;
    second_manifest.min_sequence_number = first_snapshot->sequence_number + 1;
    ICEBERG_ASSIGN_OR_RAISE(
        auto second_snapshot,
        MakeSyntheticSnapshot(DataOperation::kOverwrite, kSecondSnapshotId,
                              first_snapshot->snapshot_id,
                              first_snapshot->sequence_number + 1, {second_manifest}));

    auto dv3 = MakeDeletionVector("/delete/dv-third.puffin", file_a_, /*record_count=*/1);
    ICEBERG_ASSIGN_OR_RAISE(
        auto third_manifest,
        WriteDeleteManifest(*metadata, table_location_ + "/metadata/dv-third.avro", {dv3},
                            kThirdSnapshotId, first_snapshot->sequence_number + 2));
    third_manifest.added_snapshot_id = kThirdSnapshotId;
    third_manifest.sequence_number = first_snapshot->sequence_number + 2;
    third_manifest.min_sequence_number = first_snapshot->sequence_number + 2;
    ICEBERG_ASSIGN_OR_RAISE(
        auto third_snapshot,
        MakeSyntheticSnapshot(DataOperation::kOverwrite, kThirdSnapshotId,
                              kSecondSnapshotId, first_snapshot->sequence_number + 2,
                              {second_manifest, third_manifest}));

    metadata->snapshots.push_back(second_snapshot);
    metadata->snapshots.push_back(third_snapshot);
    metadata->current_snapshot_id = third_snapshot->snapshot_id;
    metadata->last_sequence_number = third_snapshot->sequence_number;

    return HistoryWithTwoDVs{.metadata = std::move(metadata),
                             .first_snapshot = std::move(first_snapshot),
                             .third_snapshot = std::move(third_snapshot)};
  }

  std::shared_ptr<PartitionSpec> spec_;
  std::shared_ptr<Schema> schema_;
  std::shared_ptr<DataFile> file_a_;
  std::shared_ptr<DataFile> file_b_;
  std::shared_ptr<DataFile> file_c_;
};

// -------------------------------------------------------------------------
// State query tests
// -------------------------------------------------------------------------

TEST_F(MergingSnapshotUpdateTest, AddsDataFilesInitiallyFalse) {
  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
  EXPECT_FALSE(op->HasDataFiles());
  EXPECT_FALSE(op->HasDeleteFiles());
  EXPECT_FALSE(op->HasDataDeletes());
}

TEST_F(MergingSnapshotUpdateTest, AddsDataFilesTrueAfterAdd) {
  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
  EXPECT_THAT(op->AddFile(file_a_), IsOk());
  EXPECT_TRUE(op->HasDataFiles());
  EXPECT_FALSE(op->HasDeleteFiles());
}

TEST_F(MergingSnapshotUpdateTest, AddsDeleteFilesTrueAfterAdd) {
  auto del_file = MakeEqualityDeleteFile("/delete/del_a.parquet", 1L);
  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
  EXPECT_THAT(op->AddDelete(del_file), IsOk());
  EXPECT_FALSE(op->HasDataFiles());
  EXPECT_TRUE(op->HasDeleteFiles());
}

TEST_F(MergingSnapshotUpdateTest, DeletesDataFilesTrueAfterRegisterDelete) {
  CommitFileA();

  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
  EXPECT_THAT(op->RemoveDataFile(file_a_), IsOk());
  EXPECT_TRUE(op->HasDataDeletes());
}

// -------------------------------------------------------------------------
// Apply / Commit tests
// -------------------------------------------------------------------------

TEST_F(MergingSnapshotUpdateTest, CommitNewDataFile) {
  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
  EXPECT_THAT(op->AddFile(file_a_), IsOk());
  EXPECT_THAT(op->Commit(), IsOk());

  EXPECT_THAT(table_->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, table_->current_snapshot());
  EXPECT_EQ(snapshot->summary.at(SnapshotSummaryFields::kAddedDataFiles), "1");
  EXPECT_EQ(snapshot->summary.at(SnapshotSummaryFields::kAddedRecords), "100");
}

TEST_F(MergingSnapshotUpdateTest, FailAnyDeleteRechecksCachedFilterResults) {
  CommitFileA();
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, table_->current_snapshot());

  ICEBERG_UNWRAP_OR_FAIL(auto op, NewOverwriteUpdate());
  EXPECT_THAT(op->RemoveDataFile(file_a_), IsOk());
  EXPECT_THAT(op->ApplyForTest(*table_->metadata(), snapshot), IsOk());

  op->SetFailAnyDelete();
  auto result = op->ApplyForTest(*table_->metadata(), snapshot);
  EXPECT_THAT(result, IsError(ErrorKind::kValidationFailed));
  EXPECT_THAT(result, HasErrorMessage("Operation would delete existing data: [" +
                                      file_a_->file_path + "]"));
}

TEST_F(MergingSnapshotUpdateTest, FailAnyDeleteRejectsDeleteFileRemoval) {
  CommitFileA();
  auto del_file = MakeEqualityDeleteFile("/delete/del_a.parquet", 1L);
  ICEBERG_UNWRAP_OR_FAIL(auto add, NewOverwriteUpdate());
  EXPECT_THAT(add->AddDelete(del_file), IsOk());
  ASSERT_THAT(add->Commit(), IsOk());
  ASSERT_THAT(table_->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, table_->current_snapshot());

  ICEBERG_UNWRAP_OR_FAIL(auto op, NewOverwriteUpdate());
  EXPECT_THAT(op->RemoveDeleteFile(del_file), IsOk());
  op->SetFailAnyDelete();
  auto result = op->ApplyForTest(*table_->metadata(), snapshot);
  EXPECT_THAT(result, IsError(ErrorKind::kValidationFailed));
  EXPECT_THAT(result, HasErrorMessage("Operation would delete existing delete files: [" +
                                      del_file->file_path + "]"));
}

TEST_F(MergingSnapshotUpdateTest, CommitReportsCreatedSnapshot) {
  auto reporter = std::make_shared<MergingSnapshotCapturingReporter>();
  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
  op->ReportWith(reporter);
  EXPECT_THAT(op->AddFile(file_a_), IsOk());
  EXPECT_THAT(op->Commit(), IsOk());

  ASSERT_EQ(reporter->reports.size(), 1U);
  ASSERT_TRUE(std::holds_alternative<CommitReport>(reporter->reports.front()));
  const auto& report = std::get<CommitReport>(reporter->reports.front());

  EXPECT_THAT(table_->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, table_->current_snapshot());
  EXPECT_EQ(report.table_name, table_->full_name());
  EXPECT_EQ(report.operation, DataOperation::kAppend);
  EXPECT_EQ(report.snapshot_id, snapshot->snapshot_id);
  EXPECT_EQ(report.sequence_number, snapshot->sequence_number);
  ASSERT_TRUE(report.commit_metrics.added_data_files.has_value());
  EXPECT_EQ(report.commit_metrics.added_data_files->value, 1);
  ASSERT_TRUE(report.commit_metrics.added_records.has_value());
  EXPECT_EQ(report.commit_metrics.added_records->value, 100);
}

TEST_F(MergingSnapshotUpdateTest, CommitV3NewDataFileAssignsRowLineage) {
  UpgradeTableToV3();

  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
  EXPECT_THAT(op->AddFile(file_a_), IsOk());
  EXPECT_THAT(op->Commit(), IsOk());

  EXPECT_THAT(table_->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, table_->current_snapshot());
  ICEBERG_UNWRAP_OR_FAIL(auto first_row_id, snapshot->FirstRowId());
  ICEBERG_UNWRAP_OR_FAIL(auto added_rows, snapshot->AddedRows());
  EXPECT_EQ(first_row_id, std::make_optional<int64_t>(0));
  EXPECT_EQ(added_rows, std::make_optional<int64_t>(100));
  EXPECT_EQ(table_->metadata()->next_row_id, 100);
}

TEST_F(MergingSnapshotUpdateTest, V3MultiFileRowIds) {
  UpgradeTableToV3();

  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
  EXPECT_THAT(op->AddFile(file_a_), IsOk());
  EXPECT_THAT(op->AddFile(file_b_), IsOk());
  EXPECT_THAT(op->Commit(), IsOk());

  EXPECT_THAT(table_->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, table_->current_snapshot());
  ICEBERG_UNWRAP_OR_FAIL(auto first_row_id, snapshot->FirstRowId());
  ICEBERG_UNWRAP_OR_FAIL(auto added_rows, snapshot->AddedRows());
  EXPECT_EQ(first_row_id, std::make_optional<int64_t>(0));
  EXPECT_EQ(added_rows, std::make_optional<int64_t>(200));
  EXPECT_EQ(table_->metadata()->next_row_id, 200);

  ICEBERG_UNWRAP_OR_FAIL(auto first_row_ids,
                         DataFileFirstRowIds(snapshot, *table_->metadata()));
  EXPECT_EQ(first_row_ids.at(file_a_->file_path), std::make_optional<int64_t>(0));
  EXPECT_EQ(first_row_ids.at(file_b_->file_path), std::make_optional<int64_t>(100));
}

TEST_F(MergingSnapshotUpdateTest, V3BranchRowIds) {
  UpgradeTableToV3();
  CommitFileA();

  ICEBERG_UNWRAP_OR_FAIL(auto starting_snapshot, table_->current_snapshot());
  const auto starting_snapshot_id = starting_snapshot->snapshot_id;
  const auto starting_next_row_id = table_->metadata()->next_row_id;

  ICEBERG_UNWRAP_OR_FAIL(auto manager, table_->NewSnapshotManager());
  manager->CreateBranch("audit", starting_snapshot_id);
  EXPECT_THAT(manager->Commit(), IsOk());
  EXPECT_THAT(table_->Refresh(), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
  op->ToBranch("audit");
  EXPECT_THAT(op->AddFile(file_b_), IsOk());
  EXPECT_THAT(op->Commit(), IsOk());

  EXPECT_THAT(table_->Refresh(), IsOk());
  EXPECT_EQ(table_->metadata()->next_row_id,
            starting_next_row_id + file_b_->record_count);
  ICEBERG_UNWRAP_OR_FAIL(auto current_snapshot, table_->current_snapshot());
  EXPECT_EQ(current_snapshot->snapshot_id, starting_snapshot_id);

  auto ref_it = table_->metadata()->refs.find("audit");
  ASSERT_NE(ref_it, table_->metadata()->refs.end());
  ICEBERG_UNWRAP_OR_FAIL(auto branch_snapshot,
                         table_->metadata()->SnapshotById(ref_it->second->snapshot_id));
  ICEBERG_UNWRAP_OR_FAIL(auto first_row_id, branch_snapshot->FirstRowId());
  ICEBERG_UNWRAP_OR_FAIL(auto added_rows, branch_snapshot->AddedRows());
  EXPECT_EQ(first_row_id, std::make_optional(starting_next_row_id));
  EXPECT_EQ(added_rows, std::make_optional(file_b_->record_count));

  ICEBERG_UNWRAP_OR_FAIL(auto first_row_ids,
                         DataFileFirstRowIds(branch_snapshot, *table_->metadata()));
  EXPECT_EQ(first_row_ids.at(file_a_->file_path), std::make_optional<int64_t>(0));
  EXPECT_EQ(first_row_ids.at(file_b_->file_path),
            std::make_optional(starting_next_row_id));
}

// A staged v3 append must reassign row IDs when a concurrent commit advances next_row_id.
TEST_F(MergingSnapshotUpdateTest, V3RetryRowIds) {
  UpgradeTableToV3();
  test::FakeRetryEnvironment fake_retry;
  ScopedRetryTestHooks retry_hooks(fake_retry.hooks());

  // Stage file_a_ with first_row_id = 0, but do not commit the transaction yet.
  ICEBERG_UNWRAP_OR_FAIL(auto txn, table_->NewTransaction());
  ICEBERG_UNWRAP_OR_FAIL(auto append, txn->NewMergeAppend());
  append->AppendFile(file_a_);
  EXPECT_THAT(append->Commit(), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto staged_snapshot, txn->current().Snapshot());
  ICEBERG_UNWRAP_OR_FAIL(auto staged_first_row_id, staged_snapshot->FirstRowId());
  EXPECT_EQ(staged_first_row_id, std::make_optional<int64_t>(0));

  // Commit file_b_ first, advancing table next_row_id and making file_a_'s row IDs stale.
  ICEBERG_UNWRAP_OR_FAIL(auto concurrent, table_->NewMergeAppend());
  concurrent->AppendFile(file_b_);
  EXPECT_THAT(concurrent->Commit(), IsOk());
  auto after_concurrent = ReloadMetadata();
  EXPECT_EQ(after_concurrent->next_row_id, file_b_->record_count);

  // The original transaction must retry and reassign file_a_ after file_b_'s row IDs.
  ICEBERG_UNWRAP_OR_FAIL(auto committed_table, txn->Commit());
  EXPECT_FALSE(fake_retry.sleep_durations().empty());
  EXPECT_EQ(committed_table->metadata()->next_row_id,
            file_b_->record_count + file_a_->record_count);

  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, committed_table->current_snapshot());
  ICEBERG_UNWRAP_OR_FAIL(auto first_row_id, snapshot->FirstRowId());
  ICEBERG_UNWRAP_OR_FAIL(auto added_rows, snapshot->AddedRows());
  EXPECT_EQ(first_row_id, std::make_optional(file_b_->record_count));
  EXPECT_EQ(added_rows, std::make_optional(file_a_->record_count));

  ICEBERG_UNWRAP_OR_FAIL(auto first_row_ids,
                         DataFileFirstRowIds(snapshot, *committed_table->metadata()));
  EXPECT_EQ(first_row_ids.at(file_b_->file_path), std::make_optional<int64_t>(0));
  EXPECT_EQ(first_row_ids.at(file_a_->file_path),
            std::make_optional(file_b_->record_count));
}

TEST_F(MergingSnapshotUpdateTest, RetryAfterConcurrentStageOnly) {
  ASSERT_EQ(table_->metadata()->format_version, 2);
  ASSERT_TRUE(table_->metadata()->snapshots.empty());
  ASSERT_TRUE(table_->metadata()->refs.empty());
  const int64_t initial_seq = table_->metadata()->last_sequence_number;

  test::FakeRetryEnvironment fake_retry;
  ScopedRetryTestHooks retry_hooks(fake_retry.hooks());

  ICEBERG_UNWRAP_OR_FAIL(auto txn, table_->NewTransaction());
  ICEBERG_UNWRAP_OR_FAIL(auto append, txn->NewMergeAppend());
  append->AppendFile(file_a_);
  EXPECT_THAT(append->Commit(), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto concurrent, table_->NewMergeAppend());
  concurrent->StageOnly();
  concurrent->AppendFile(file_b_);
  EXPECT_THAT(concurrent->Commit(), IsOk());
  auto after_concurrent = ReloadMetadata();
  EXPECT_EQ(after_concurrent->last_sequence_number, initial_seq + 1);
  EXPECT_TRUE(after_concurrent->refs.empty());

  ICEBERG_UNWRAP_OR_FAIL(auto committed_table, txn->Commit());
  EXPECT_FALSE(fake_retry.sleep_durations().empty());
  EXPECT_EQ(committed_table->metadata()->last_sequence_number, initial_seq + 2);
  EXPECT_EQ(committed_table->metadata()->snapshots.size(), 2);

  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, committed_table->current_snapshot());
  EXPECT_EQ(snapshot->sequence_number, initial_seq + 2);
  EXPECT_EQ(snapshot->parent_snapshot_id, std::nullopt);
}

TEST_F(MergingSnapshotUpdateTest, V3UpgradeLeavesExistingRowsUnassigned) {
  CommitV2FilesBeforeUpgrade();

  const auto v2_snapshot_id = table_->metadata()->current_snapshot_id;
  UpgradeTableToV3();

  EXPECT_EQ(table_->metadata()->next_row_id, 0);
  for (const auto& snapshot : table_->metadata()->snapshots) {
    EXPECT_EQ(snapshot->first_row_id, std::nullopt);
    EXPECT_EQ(snapshot->added_rows, std::nullopt);
  }
  ICEBERG_UNWRAP_OR_FAIL(auto current, table_->current_snapshot());
  EXPECT_EQ(current->snapshot_id, v2_snapshot_id);
  EXPECT_EQ(current->first_row_id, std::nullopt);
  EXPECT_EQ(current->added_rows, std::nullopt);

  SnapshotReader snapshot_reader(current.get());
  ICEBERG_UNWRAP_OR_FAIL(auto data_manifest_range,
                         snapshot_reader.DataManifests(file_io_));
  std::vector<ManifestFile> data_manifests(data_manifest_range.begin(),
                                           data_manifest_range.end());
  ASSERT_FALSE(data_manifests.empty());
  for (const auto& manifest : data_manifests) {
    EXPECT_EQ(manifest.first_row_id, std::nullopt);
  }

  ICEBERG_UNWRAP_OR_FAIL(auto first_row_ids,
                         DataFileFirstRowIds(current, *table_->metadata()));
  EXPECT_EQ(first_row_ids.at(file_a_->file_path), std::nullopt);
  EXPECT_EQ(first_row_ids.at(file_b_->file_path), std::nullopt);
  EXPECT_EQ(first_row_ids.at(file_c_->file_path), std::nullopt);

  ICEBERG_UNWRAP_OR_FAIL(auto delete_manifest_range,
                         snapshot_reader.DeleteManifests(file_io_));
  ASSERT_FALSE(delete_manifest_range.empty());
  for (const auto& manifest : delete_manifest_range) {
    EXPECT_EQ(manifest.first_row_id, std::nullopt);
  }
}

TEST_F(MergingSnapshotUpdateTest, V3FirstCommitAssignsExistingRowsAfterUpgrade) {
  CommitV2FilesBeforeUpgrade();

  UpgradeTableToV3();

  ICEBERG_UNWRAP_OR_FAIL(auto append, table_->NewFastAppend());
  ASSERT_THAT(append->Commit(), IsOk());
  ASSERT_THAT(table_->Refresh(), IsOk());

  const auto expected_rows = file_a_->record_count + file_c_->record_count;
  ICEBERG_UNWRAP_OR_FAIL(auto assigned, table_->current_snapshot());
  EXPECT_EQ(assigned->first_row_id, 0);
  EXPECT_EQ(assigned->added_rows, expected_rows);
  EXPECT_EQ(table_->metadata()->next_row_id, expected_rows);

  ICEBERG_UNWRAP_OR_FAIL(auto first_row_ids,
                         DataFileFirstRowIds(assigned, *table_->metadata()));
  ASSERT_TRUE(first_row_ids.at(file_a_->file_path).has_value());
  ASSERT_TRUE(first_row_ids.at(file_c_->file_path).has_value());
  EXPECT_EQ(first_row_ids.at(file_b_->file_path), std::nullopt);
  EXPECT_NE(first_row_ids.at(file_a_->file_path), first_row_ids.at(file_c_->file_path));
  EXPECT_THAT((std::vector<int64_t>{*first_row_ids.at(file_a_->file_path),
                                    *first_row_ids.at(file_c_->file_path)}),
              ::testing::UnorderedElementsAre(0, file_a_->record_count));

  SnapshotReader snapshot_reader(assigned.get());
  ICEBERG_UNWRAP_OR_FAIL(auto delete_manifests,
                         snapshot_reader.DeleteManifests(file_io_));
  ASSERT_FALSE(delete_manifests.empty());
  for (const auto& manifest : delete_manifests) {
    EXPECT_EQ(manifest.first_row_id, std::nullopt);
  }
}

TEST_F(MergingSnapshotUpdateTest, CommitMultipleDataFiles) {
  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
  EXPECT_THAT(op->AddFile(file_a_), IsOk());
  EXPECT_THAT(op->AddFile(file_b_), IsOk());
  EXPECT_THAT(op->Commit(), IsOk());

  EXPECT_THAT(table_->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, table_->current_snapshot());
  EXPECT_EQ(snapshot->summary.at(SnapshotSummaryFields::kAddedDataFiles), "2");
  EXPECT_EQ(snapshot->summary.at(SnapshotSummaryFields::kAddedRecords), "200");
}

TEST_F(MergingSnapshotUpdateTest, CommitDataFileAndDeleteFile) {
  auto del_file = MakeEqualityDeleteFile("/delete/del_a.parquet", 1L);

  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
  EXPECT_THAT(op->AddFile(file_a_), IsOk());
  EXPECT_THAT(op->AddDelete(del_file), IsOk());
  EXPECT_THAT(op->Commit(), IsOk());

  EXPECT_THAT(table_->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, table_->current_snapshot());
  // Data file summary
  EXPECT_EQ(snapshot->summary.at(SnapshotSummaryFields::kAddedDataFiles), "1");
}

TEST_F(MergingSnapshotUpdateTest, CommitPreservesExistingManifests) {
  // First append: file_a
  CommitFileA();

  // Second merge append: file_b
  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
  EXPECT_THAT(op->AddFile(file_b_), IsOk());
  EXPECT_THAT(op->Commit(), IsOk());

  EXPECT_THAT(table_->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, table_->current_snapshot());
  EXPECT_EQ(snapshot->summary.at(SnapshotSummaryFields::kTotalDataFiles), "2");
}

TEST_F(MergingSnapshotUpdateTest, CommitDeletesDataFile) {
  CommitFileA();

  // Remove file_a via merging snapshot update
  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
  EXPECT_THAT(op->RemoveDataFile(file_a_), IsOk());
  EXPECT_THAT(op->Commit(), IsOk());

  EXPECT_THAT(table_->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, table_->current_snapshot());
  EXPECT_EQ(snapshot->summary.at(SnapshotSummaryFields::kTotalDataFiles), "0");
  EXPECT_EQ(snapshot->summary.at(SnapshotSummaryFields::kDeletedDataFiles), "1");
}

TEST_F(MergingSnapshotUpdateTest, SetNewDataFilesDataSequenceNumber) {
  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
  op->SetDataSeqNumber(42);
  EXPECT_THAT(op->AddFile(file_a_), IsOk());
  EXPECT_THAT(op->Commit(), IsOk());

  EXPECT_THAT(table_->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, table_->current_snapshot());
  EXPECT_EQ(snapshot->summary.at(SnapshotSummaryFields::kAddedDataFiles), "1");

  auto snapshot_reader = SnapshotReader(snapshot.get());
  ICEBERG_UNWRAP_OR_FAIL(auto data_manifests,
                         snapshot_reader.DataManifests(table_->io()));
  std::vector<ManifestFile> manifests(data_manifests.begin(), data_manifests.end());
  ICEBERG_UNWRAP_OR_FAIL(auto entries, ReadAllEntries(manifests, *table_->metadata()));
  ASSERT_EQ(entries.size(), 1U);
  EXPECT_EQ(entries[0].sequence_number, 42);
}

TEST_F(MergingSnapshotUpdateTest, AddDataFileDoesNotMutateCallerFile) {
  auto file = MakeDataFile("/data/with-row-id.parquet", 1L);
  file->first_row_id = 42;

  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
  EXPECT_THAT(op->AddFile(file), IsOk());

  EXPECT_EQ(file->first_row_id, 42);
}

TEST_F(MergingSnapshotUpdateTest, CustomSummaryPropertySurvivesApplyRebuild) {
  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
  op->Set("custom-prop", "custom-value");
  EXPECT_THAT(op->AddFile(file_a_), IsOk());
  EXPECT_THAT(op->Commit(), IsOk());

  EXPECT_THAT(table_->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, table_->current_snapshot());
  EXPECT_EQ(snapshot->summary.at("custom-prop"), "custom-value");
  EXPECT_EQ(snapshot->summary.at(SnapshotSummaryFields::kAddedDataFiles), "1");
}

TEST_F(MergingSnapshotUpdateTest, BaseSetCustomSummaryPropertySurvivesApplyRebuild) {
  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
  SnapshotUpdate& base_update = *op;
  base_update.Set("custom-prop", "custom-value");
  EXPECT_THAT(op->AddFile(file_a_), IsOk());
  EXPECT_THAT(op->Commit(), IsOk());

  EXPECT_THAT(table_->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, table_->current_snapshot());
  EXPECT_EQ(snapshot->summary.at("custom-prop"), "custom-value");
  EXPECT_EQ(snapshot->summary.at(SnapshotSummaryFields::kAddedDataFiles), "1");
}

// -------------------------------------------------------------------------
// CleanUncommitted test
// -------------------------------------------------------------------------

TEST_F(MergingSnapshotUpdateTest, CommittedFilesSurviveRejectedCommitAndAbort) {
  ICEBERG_UNWRAP_OR_FAIL(auto txn, table_->NewTransaction());
  ICEBERG_UNWRAP_OR_FAIL(auto op, txn->NewMergeAppend());
  std::vector<std::string> deleted_paths;
  op->AppendFile(file_a_).DeleteWith([&](const std::string& path) {
    deleted_paths.push_back(path);
    return file_io_->DeleteFile(path);
  });
  ASSERT_THAT(op->Commit(), IsOk());
  ASSERT_THAT(txn->Commit(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, txn->table()->current_snapshot());
  SnapshotReader snapshot_reader(snapshot.get());
  ICEBERG_UNWRAP_OR_FAIL(auto manifests, snapshot_reader.Manifests(file_io_));
  ASSERT_THAT(manifests, ::testing::SizeIs(1));

  EXPECT_TRUE(deleted_paths.empty());
  EXPECT_THAT(op->Commit(), IsError(ErrorKind::kValidationFailed));
  EXPECT_THAT(txn->Commit(), IsError(ErrorKind::kValidationFailed));
  EXPECT_THAT(txn->Abort(), IsError(ErrorKind::kValidationFailed));
  EXPECT_TRUE(deleted_paths.empty());
  EXPECT_THAT(file_io_->ReadFile(manifests[0].manifest_path, std::nullopt), IsOk());
  EXPECT_THAT(file_io_->ReadFile(snapshot->manifest_list, std::nullopt), IsOk());
}

TEST_F(MergingSnapshotUpdateTest,
       CleanUncommittedDeletesManagerOutputsWithDeleteCallback) {
  ICEBERG_UNWRAP_OR_FAIL(auto initial, NewMergeAppend());
  EXPECT_THAT(initial->AddFile(file_a_), IsOk());
  EXPECT_THAT(initial->AddFile(file_b_), IsOk());
  ASSERT_THAT(initial->Commit(), IsOk());
  ASSERT_THAT(table_->Refresh(), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto initial_snapshot, table_->current_snapshot());
  SnapshotReader initial_reader(initial_snapshot.get());
  ICEBERG_UNWRAP_OR_FAIL(auto initial_manifests, initial_reader.Manifests(file_io_));
  ASSERT_THAT(initial_manifests, ::testing::SizeIs(1));

  std::vector<std::string> deleted_paths;
  ICEBERG_UNWRAP_OR_FAIL(auto txn, table_->NewTransaction());
  ICEBERG_UNWRAP_OR_FAIL(auto op, txn->NewDeleteFiles());
  op->DeleteWith([&deleted_paths](const std::string& path) {
    deleted_paths.push_back(path);
    return Status{};
  });
  op->DeleteFile(file_a_->file_path);
  ASSERT_THAT(op->Commit(), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto staged_snapshot, txn->current().Snapshot());
  SnapshotReader staged_reader(staged_snapshot.get());
  ICEBERG_UNWRAP_OR_FAIL(auto staged_manifests, staged_reader.Manifests(file_io_));
  ASSERT_THAT(staged_manifests, ::testing::SizeIs(1));
  ASSERT_NE(staged_manifests[0].manifest_path, initial_manifests[0].manifest_path);
  EXPECT_TRUE(deleted_paths.empty());

  EXPECT_THAT(txn->Abort(), IsOk());
  EXPECT_THAT(deleted_paths,
              ::testing::UnorderedElementsAre(staged_manifests[0].manifest_path,
                                              staged_snapshot->manifest_list));
  EXPECT_THAT(deleted_paths,
              ::testing::Not(::testing::Contains(initial_manifests[0].manifest_path)));
  EXPECT_THAT(deleted_paths,
              ::testing::Not(::testing::Contains(initial_snapshot->manifest_list)));
}

// -------------------------------------------------------------------------
// Delete file summary tests
// -------------------------------------------------------------------------

TEST_F(MergingSnapshotUpdateTest, CommitDeleteFileSummaryHasAddedDeleteFiles) {
  auto del_file = MakeDeleteFile("/delete/del_a.parquet", 1L);

  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
  EXPECT_THAT(op->AddDelete(del_file), IsOk());
  EXPECT_THAT(op->Commit(), IsOk());

  EXPECT_THAT(table_->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, table_->current_snapshot());
  EXPECT_EQ(snapshot->summary.at(SnapshotSummaryFields::kAddedDeleteFiles), "1");
  EXPECT_EQ(snapshot->summary.at(SnapshotSummaryFields::kAddedPosDeleteFiles), "1");
  EXPECT_EQ(snapshot->summary.count(SnapshotSummaryFields::kRemovedDeleteFiles), 0);
}

TEST_F(MergingSnapshotUpdateTest, CommitDeduplicatesStagedDeleteFiles) {
  auto del_file = MakeDeleteFile("/delete/del_a.parquet", 1L);

  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
  EXPECT_THAT(op->AddDelete(del_file), IsOk());
  EXPECT_THAT(op->AddDelete(del_file), IsOk());
  EXPECT_THAT(op->Commit(), IsOk());

  EXPECT_THAT(table_->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, table_->current_snapshot());
  EXPECT_EQ(snapshot->summary.at(SnapshotSummaryFields::kAddedDeleteFiles), "1");
  EXPECT_EQ(snapshot->summary.at(SnapshotSummaryFields::kAddedPosDeleteFiles), "1");
}

TEST_F(MergingSnapshotUpdateTest, AddDeleteFileWithExplicitSequenceWritesSequenceNumber) {
  auto del_file = MakeEqualityDeleteFile("/delete/del_a.parquet", 1L);

  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
  EXPECT_THAT(op->AddDelete(del_file, 17), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto manifests, op->ApplyForTest(*table_->metadata(), nullptr));
  auto delete_manifest_it =
      std::ranges::find_if(manifests, [](const ManifestFile& manifest) {
        return manifest.content == ManifestContent::kDeletes;
      });
  ASSERT_NE(delete_manifest_it, manifests.end());
  ICEBERG_UNWRAP_OR_FAIL(auto entries,
                         ReadAllEntries(std::vector<ManifestFile>{*delete_manifest_it},
                                        *table_->metadata()));
  ASSERT_EQ(entries.size(), 1U);
  ASSERT_TRUE(entries[0].sequence_number.has_value());
  EXPECT_EQ(entries[0].sequence_number.value(), 17);
}

TEST_F(MergingSnapshotUpdateTest, WriteDeleteGroups) {
  SetManifestTargetSizeBytes(std::numeric_limits<int64_t>::max());

  test::ThreadExecutor executor;
  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
  op->WriteManifestsWith(executor, 3);

  constexpr size_t kFileCount = 15'000;
  auto files = std::views::iota(0UZ, kFileCount) |
               std::views::transform([this](size_t index) {
                 return MakeDeleteFile(std::format("/delete/group_{}.parquet", index),
                                       static_cast<int64_t>(index % 2));
               }) |
               std::ranges::to<std::vector>();
  ICEBERG_UNWRAP_OR_FAIL(auto manifests, op->WriteDeletesForTest(files, spec_));

  EXPECT_EQ(executor.submit_count(), 2);
  ASSERT_EQ(manifests.size(), 2U);
  for (const auto& manifest : manifests) {
    EXPECT_EQ(manifest.content, ManifestContent::kDeletes);
  }
}

TEST_F(MergingSnapshotUpdateTest, RetryRebuildsDeleteSummary) {
  auto del_file = MakeDeleteFile("/delete/del_a.parquet", 1L);
  std::shared_ptr<TestMergeAppend> op;
  FailCommits(2, [&](int attempt) {
    SCOPED_TRACE(attempt);
    ICEBERG_UNWRAP_OR_FAIL(auto snapshot, op->StagedSnapshot());
    EXPECT_EQ(snapshot->summary.at(SnapshotSummaryFields::kAddedDeleteFiles), "1");
    EXPECT_EQ(snapshot->summary.at(SnapshotSummaryFields::kAddedPosDeleteFiles), "1");
    SnapshotReader snapshot_reader(snapshot.get());
    ICEBERG_UNWRAP_OR_FAIL(auto manifests, snapshot_reader.DeleteManifests(file_io_));
    ASSERT_THAT(manifests, ::testing::SizeIs(1));
    ICEBERG_UNWRAP_OR_FAIL(
        auto entries,
        ReadAllEntries(std::vector<ManifestFile>(manifests.begin(), manifests.end()),
                       *table_->metadata()));
    ASSERT_THAT(entries, ::testing::SizeIs(1));
    ASSERT_NE(entries[0].data_file, nullptr);
    EXPECT_EQ(entries[0].status, ManifestStatus::kAdded);
    EXPECT_EQ(entries[0].snapshot_id, snapshot->snapshot_id);
    auto expected_file = *del_file;
    expected_file.data_sequence_number = snapshot->sequence_number;
    expected_file.file_sequence_number = snapshot->sequence_number;
    EXPECT_EQ(*entries[0].data_file, expected_file);
  });
  ICEBERG_UNWRAP_OR_FAIL(op, NewMergeAppend());
  EXPECT_THAT(op->AddDelete(del_file), IsOk());
  EXPECT_THAT(op->AddDelete(del_file), IsOk());
  EXPECT_THAT(op->Commit(), IsOk());
  EXPECT_THAT(table_->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, table_->current_snapshot());
  EXPECT_EQ(snapshot->summary.at(SnapshotSummaryFields::kAddedDeleteFiles), "1");
  EXPECT_EQ(snapshot->summary.at(SnapshotSummaryFields::kAddedPosDeleteFiles), "1");
}

// Covers the bug where deleted delete files were not tracked in the snapshot summary.
TEST_F(MergingSnapshotUpdateTest, CommitDeletesDeleteFileSummaryHasRemovedDeleteFiles) {
  // Step 1: commit a delete file.
  auto del_file = MakeDeleteFile("/delete/del_a.parquet", 1L);
  {
    ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
    EXPECT_THAT(op->AddDelete(del_file), IsOk());
    EXPECT_THAT(op->Commit(), IsOk());
    EXPECT_THAT(table_->Refresh(), IsOk());
  }

  // Step 2: commit a new snapshot that removes the delete file.
  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
  EXPECT_THAT(op->RemoveDeleteFile(del_file), IsOk());
  EXPECT_THAT(op->Commit(), IsOk());

  EXPECT_THAT(table_->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, table_->current_snapshot());
  EXPECT_EQ(snapshot->summary.at(SnapshotSummaryFields::kRemovedDeleteFiles), "1");
  EXPECT_EQ(snapshot->summary.at(SnapshotSummaryFields::kRemovedPosDeleteFiles), "1");
  EXPECT_EQ(snapshot->summary.count(SnapshotSummaryFields::kAddedDeleteFiles), 0);
}

// -------------------------------------------------------------------------
// Deduplication test
// -------------------------------------------------------------------------

TEST_F(MergingSnapshotUpdateTest, DuplicateDataFileOnlyCountedOnce) {
  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
  EXPECT_THAT(op->AddFile(file_a_), IsOk());
  EXPECT_THAT(op->AddFile(file_a_), IsOk());
  EXPECT_THAT(op->Commit(), IsOk());

  EXPECT_THAT(table_->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, table_->current_snapshot());
  EXPECT_EQ(snapshot->summary.at(SnapshotSummaryFields::kAddedDataFiles), "1");
  EXPECT_EQ(snapshot->summary.at(SnapshotSummaryFields::kTotalDataFiles), "1");
}

TEST_F(MergingSnapshotUpdateTest, CommitSkipsMalformedPreviousSummaryTotal) {
  {
    ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
    EXPECT_THAT(op->AddFile(file_a_), IsOk());
    EXPECT_THAT(op->Commit(), IsOk());
    EXPECT_THAT(table_->Refresh(), IsOk());
  }

  ICEBERG_UNWRAP_OR_FAIL(auto previous_snapshot, table_->current_snapshot());
  previous_snapshot->summary[SnapshotSummaryFields::kTotalRecords] = "not-a-number";

  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
  EXPECT_THAT(op->AddFile(file_b_), IsOk());
  EXPECT_THAT(op->Commit(), IsOk());

  EXPECT_THAT(table_->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, table_->current_snapshot());
  EXPECT_EQ(snapshot->summary.count(SnapshotSummaryFields::kTotalRecords), 0U);
  EXPECT_EQ(snapshot->summary.at(SnapshotSummaryFields::kAddedRecords), "100");
}

// -------------------------------------------------------------------------
// ValidateNewDeleteFile format version tests
// -------------------------------------------------------------------------

/// \brief V1-table test fixture.
class MergingSnapshotUpdateV1Test : public UpdateTestBase {
 protected:
  std::string MetadataResource() const override { return "TableMetadataV1Valid.json"; }
  std::string TableName() const override { return "v1_test_table"; }

  void SetUp() override {
    UpdateTestBase::SetUp();
    ICEBERG_UNWRAP_OR_FAIL(spec_, table_->spec());
  }

  std::shared_ptr<DataFile> MakeDeleteFile(const std::string& path) {
    auto f = std::make_shared<DataFile>();
    f->content = DataFile::Content::kPositionDeletes;
    f->file_path = table_location_ + path;
    f->file_format = FileFormatType::kParquet;
    f->partition = PartitionValues(std::vector<Literal>{Literal::Long(1L)});
    f->file_size_in_bytes = 512;
    f->record_count = 10;
    f->partition_spec_id = spec_->spec_id();
    return f;
  }

  Result<std::shared_ptr<TestMergeAppend>> NewMergeAppend() {
    return TestMergeAppend::Make(TableName(), table_);
  }

  std::shared_ptr<PartitionSpec> spec_;
};

TEST_F(MergingSnapshotUpdateV1Test, ValidateNewDeleteFileV1Rejected) {
  auto del_file = MakeDeleteFile("/delete/del_a.parquet");
  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
  EXPECT_THAT(op->AddDelete(del_file), IsError(ErrorKind::kInvalidArgument));
}

TEST_F(MergingSnapshotUpdateTest, ValidateNewDeleteFileV2AllowsReferencedPositionDelete) {
  auto del_file = MakeDeleteFile("/delete/del_a.parquet", 1L);
  del_file->referenced_data_file = table_location_ + "/data/file_a.parquet";

  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
  EXPECT_THAT(op->AddDelete(del_file), IsOk());
}

TEST_F(MergingSnapshotUpdateTest, ValidateNewDeleteFileV2RejectsDeletionVector) {
  auto del_file = MakeDeleteFile("/delete/dv_a.puffin", 1L);
  del_file->file_format = FileFormatType::kPuffin;

  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
  EXPECT_THAT(op->AddDelete(del_file), IsError(ErrorKind::kInvalidArgument));
}

TEST_F(MergingSnapshotUpdateTest, ValidateNewDeleteFileV2AllowsEqualityDelete) {
  auto eq_del = MakeDeleteFile("/delete/eq_del.parquet", 1L);
  eq_del->content = DataFile::Content::kEqualityDeletes;

  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
  EXPECT_THAT(op->AddDelete(eq_del), IsOk());
}

TEST_F(MergingSnapshotUpdateTest, ValidateNewDeleteFileV3RejectsNonDVPositionDelete) {
  SetTableFormatVersion(3);

  auto del_file = MakeDeleteFile("/delete/del_a.parquet", 1L);

  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
  EXPECT_THAT(op->AddDelete(del_file), IsError(ErrorKind::kInvalidArgument));
}

TEST_F(MergingSnapshotUpdateTest, ValidateNewDeleteFileV3AllowsDeletionVector) {
  SetTableFormatVersion(3);

  auto del_file = MakeDeleteFile("/delete/dv_a.puffin", 1L);
  del_file->file_format = FileFormatType::kPuffin;
  del_file->referenced_data_file = file_a_->file_path;
  del_file->content_offset = 0;
  del_file->content_size_in_bytes = 10;

  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
  EXPECT_THAT(op->AddDelete(del_file), IsOk());
}

TEST_F(MergingSnapshotUpdateTest, ApplyMergesDuplicateDeletionVectors) {
  SetTableFormatVersion(3);

  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());

  ICEBERG_UNWRAP_OR_FAIL(
      auto dv_a1,
      WriteDeletionVector(table_location_ + "/data/dv_a1.puffin", file_a_, {1}));
  ICEBERG_UNWRAP_OR_FAIL(
      auto dv_a2,
      WriteDeletionVector(table_location_ + "/data/dv_a2.puffin", file_a_, {2, 3}));
  ICEBERG_UNWRAP_OR_FAIL(
      auto dv_b,
      WriteDeletionVector(table_location_ + "/data/dv_b.puffin", file_b_, {4, 5, 6}));

  EXPECT_THAT(op->AddDelete(dv_a1, 7), IsOk());
  EXPECT_THAT(op->AddDelete(dv_a2, 7), IsOk());
  EXPECT_THAT(op->AddDelete(dv_b, 8), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto manifests, op->ApplyForTest(*table_->metadata(), nullptr));
  auto delete_manifest_it =
      std::ranges::find_if(manifests, [](const ManifestFile& manifest) {
        return manifest.content == ManifestContent::kDeletes;
      });
  ASSERT_NE(delete_manifest_it, manifests.end());
  ICEBERG_UNWRAP_OR_FAIL(auto entries,
                         ReadAllEntries(std::vector<ManifestFile>{*delete_manifest_it},
                                        *table_->metadata()));

  ASSERT_EQ(entries.size(), 2U);
  auto merged_it = std::ranges::find_if(entries, [&](const ManifestEntry& entry) {
    return entry.data_file->referenced_data_file == file_a_->file_path;
  });
  ASSERT_NE(merged_it, entries.end());
  EXPECT_THAT(merged_it->data_file->file_path, ::testing::HasSubstr("/data/merged-dvs-"));
  EXPECT_EQ(merged_it->data_file->record_count, 3);
  ICEBERG_UNWRAP_OR_FAIL(auto merged_positions,
                         DVUtil::ReadDV(merged_it->data_file, file_io_));
  EXPECT_TRUE(merged_positions.IsDeleted(1));
  EXPECT_TRUE(merged_positions.IsDeleted(2));
  EXPECT_TRUE(merged_positions.IsDeleted(3));
  EXPECT_FALSE(merged_positions.IsDeleted(0));
  ASSERT_TRUE(merged_it->sequence_number.has_value());
  EXPECT_EQ(*merged_it->sequence_number, 7);

  auto single_it = std::ranges::find_if(entries, [&](const ManifestEntry& entry) {
    return entry.data_file->referenced_data_file == file_b_->file_path;
  });
  ASSERT_NE(single_it, entries.end());
  EXPECT_EQ(single_it->data_file->file_path, dv_b->file_path);
  ASSERT_TRUE(single_it->sequence_number.has_value());
  EXPECT_EQ(*single_it->sequence_number, 8);
}

TEST_F(MergingSnapshotUpdateTest, ApplyMergesDuplicateDeletionVectorsWithNullPartition) {
  SetTableFormatVersion(3);

  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());

  file_a_->partition = PartitionValues({Literal::Null(int64())});
  ICEBERG_UNWRAP_OR_FAIL(
      auto dv_a1,
      WriteDeletionVector(table_location_ + "/data/dv_a1.puffin", file_a_, {1}));
  ICEBERG_UNWRAP_OR_FAIL(
      auto dv_a2,
      WriteDeletionVector(table_location_ + "/data/dv_a2.puffin", file_a_, {2, 3}));

  EXPECT_THAT(op->AddDelete(dv_a1, 7), IsOk());
  EXPECT_THAT(op->AddDelete(dv_a2, 7), IsOk());

  EXPECT_THAT(op->ApplyForTest(*table_->metadata(), nullptr), IsOk());
}

TEST_F(MergingSnapshotUpdateTest, ValidateNewDeleteFileRejectsUnsupportedVersion) {
  SetTableFormatVersion(TableMetadata::kSupportedTableFormatVersion + 1);

  auto del_file = MakeDeleteFile("/delete/dv_a.puffin", 1L);
  del_file->file_format = FileFormatType::kPuffin;
  del_file->referenced_data_file = file_a_->file_path;
  del_file->content_offset = 0;
  del_file->content_size_in_bytes = 10;

  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
  EXPECT_THAT(op->AddDelete(del_file), IsError(ErrorKind::kInvalidArgument));
}

TEST_F(MergingSnapshotUpdateTest,
       CommitRejectsV2StagedPositionDeleteAfterV3UpgradeOnReplay) {
  auto del_file = MakeDeleteFile("/delete/del_a.parquet", 1L);

  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
  EXPECT_THAT(op->AddDelete(del_file), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto properties, table_->NewUpdateProperties());
  properties->Set("format-version", "3");
  ASSERT_THAT(properties->Commit(), IsOk());
  ASSERT_THAT(table_->Refresh(), IsOk());
  EXPECT_THAT(op->Commit(),
              ::testing::AllOf(
                  IsError(ErrorKind::kValidationFailed),
                  HasErrorMessage("Transaction replay failed: Must use DVs for position "
                                  "deletes in V3:"),
                  HasErrorMessage("/delete/del_a.parquet")));
}

// -------------------------------------------------------------------------
// AddManifest protected primitive behavior
// -------------------------------------------------------------------------

TEST_F(MergingSnapshotUpdateTest, AddManifestRejectsDeleteManifest) {
  ManifestFile del_manifest;
  del_manifest.manifest_path = table_location_ + "/metadata/del.avro";
  del_manifest.content = ManifestContent::kDeletes;
  del_manifest.added_snapshot_id = kInvalidSnapshotId;

  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
  EXPECT_THAT(op->AppendManifest(del_manifest), IsError(ErrorKind::kInvalidArgument));
}

TEST_F(MergingSnapshotUpdateTest, AddManifestPrimitiveAllowsExistingFilesCount) {
  ManifestFile manifest;
  manifest.manifest_path = table_location_ + "/metadata/existing.avro";
  manifest.content = ManifestContent::kData;
  manifest.added_snapshot_id = kInvalidSnapshotId;
  manifest.existing_files_count = 1;

  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
  EXPECT_THAT(op->AppendManifest(manifest), IsOk());
}

TEST_F(MergingSnapshotUpdateTest, AddManifestPrimitiveAllowsDeletedFilesCount) {
  ManifestFile manifest;
  manifest.manifest_path = table_location_ + "/metadata/deleted.avro";
  manifest.content = ManifestContent::kData;
  manifest.added_snapshot_id = kInvalidSnapshotId;
  manifest.deleted_files_count = 1;

  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
  EXPECT_THAT(op->AppendManifest(manifest), IsOk());
}

TEST_F(MergingSnapshotUpdateTest, AddManifestCopiesManifestWithAssignedSnapshotId) {
  auto path = table_location_ + "/metadata/snap.avro";
  ICEBERG_UNWRAP_OR_FAIL(auto manifest, WriteManifest(path, {file_a_}));
  manifest.added_snapshot_id = 12345;

  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
  EXPECT_THAT(op->AppendManifest(manifest), IsOk());
  EXPECT_THAT(op->Commit(), IsOk());

  EXPECT_THAT(table_->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, table_->current_snapshot());
  SnapshotReader snapshot_reader(snapshot.get());
  ICEBERG_UNWRAP_OR_FAIL(auto data_manifests, snapshot_reader.DataManifests(file_io_));
  ASSERT_EQ(data_manifests.size(), 1U);
  EXPECT_NE(data_manifests[0].manifest_path, path);
}

TEST_F(MergingSnapshotUpdateTest, ReplayRejectsRemovedPartitionSpec) {
  for (bool fast_append : {true, false}) {
    SCOPED_TRACE(fast_append);
    RegisterTableFromResource(MetadataResource());
    const auto original_metadata = table_->metadata();
    ICEBERG_UNWRAP_OR_FAIL(auto txn, table_->NewTransaction());
    if (fast_append) {
      ICEBERG_UNWRAP_OR_FAIL(auto append, txn->NewFastAppend());
      append->AppendFile(file_a_);
      ASSERT_THAT(append->Commit(), IsOk());
    } else {
      ICEBERG_UNWRAP_OR_FAIL(auto append, txn->NewMergeAppend());
      append->AppendFile(file_a_);
      ASSERT_THAT(append->Commit(), IsOk());
    }

    ICEBERG_UNWRAP_OR_FAIL(auto update_spec, table_->NewUpdatePartitionSpec());
    update_spec->AddField("y");
    ASSERT_THAT(update_spec->Commit(), IsOk());
    ASSERT_THAT(table_->Refresh(), IsOk());
    ICEBERG_UNWRAP_OR_FAIL(auto expire, table_->NewExpireSnapshots());
    expire->CleanExpiredMetadata(true);
    ASSERT_THAT(expire->Commit(), IsOk());
    ASSERT_THAT(table_->Refresh(), IsOk());
    ASSERT_THAT(table_->metadata()->PartitionSpecById(spec_->spec_id()),
                IsError(ErrorKind::kNotFound));
    ASSERT_NE(original_metadata, table_->metadata());

    EXPECT_THAT(txn->Commit(), ::testing::AllOf(IsError(ErrorKind::kValidationFailed),
                                                HasErrorMessage("Partition spec")));
    EXPECT_EQ(txn->state(), TransactionState::kFailed);
    EXPECT_TRUE(ReloadMetadata()->snapshots.empty());
  }
}

TEST_F(MergingSnapshotUpdateTest, ReplayKeepsMergedDVReferencedOnlyByStagedSnapshot) {
  UpgradeTableToV3();
  CommitFileA();
  const auto main_snapshot_id = table_->metadata()->current_snapshot_id;
  ICEBERG_UNWRAP_OR_FAIL(
      auto first,
      WriteDeletionVector(table_location_ + "/data/first.puffin", file_a_, {1}));
  ICEBERG_UNWRAP_OR_FAIL(
      auto second,
      WriteDeletionVector(table_location_ + "/data/second.puffin", file_a_, {2, 3}));
  FailCommits(1, [&](int attempt) {
    if (attempt != 0) return;
    ICEBERG_UNWRAP_OR_FAIL(auto concurrent, catalog_->LoadTable(table_ident_));
    ICEBERG_UNWRAP_OR_FAIL(auto properties, concurrent->NewUpdateProperties());
    properties->Set("replay-conflict", "true");
    ASSERT_THAT(properties->Commit(), IsOk());
  });

  ICEBERG_UNWRAP_OR_FAIL(auto txn, table_->NewTransaction());
  ICEBERG_UNWRAP_OR_FAIL(auto delta, txn->NewRowDelta());
  delta->AddDeletes(first).AddDeletes(second).StageOnly();
  ASSERT_THAT(delta->Commit(), IsOk());
  auto staged = txn->current().snapshots.back();
  ICEBERG_UNWRAP_OR_FAIL(auto committed, txn->Commit());
  ICEBERG_UNWRAP_OR_FAIL(auto retained,
                         committed->metadata()->SnapshotById(staged->snapshot_id));
  SnapshotReader reader(retained.get());
  ICEBERG_UNWRAP_OR_FAIL(auto manifests, reader.DeleteManifests(file_io_));
  ICEBERG_UNWRAP_OR_FAIL(
      auto entries,
      ReadAllEntries({manifests.begin(), manifests.end()}, *committed->metadata()));
  ASSERT_THAT(entries, ::testing::SizeIs(1));
  EXPECT_THAT(entries[0].data_file->file_path, ::testing::HasSubstr("merged-dvs-"));
  ICEBERG_UNWRAP_OR_FAIL(auto positions, DVUtil::ReadDV(entries[0].data_file, file_io_));
  EXPECT_EQ(positions.Cardinality(), 3);
  EXPECT_EQ(committed->metadata()->current_snapshot_id, main_snapshot_id);
  EXPECT_NE(retained->manifest_list, staged->manifest_list);
  EXPECT_FALSE(file_io_->ReadFile(staged->manifest_list, std::nullopt).has_value());
}

TEST_F(MergingSnapshotUpdateTest, ReplayRefreshesInheritedManifestMetadata) {
  UpgradeTableToV3();
  ICEBERG_UNWRAP_OR_FAIL(auto properties, table_->NewUpdateProperties());
  properties->Set(TableProperties::kManifestMinMergeCount.key(), "1");
  ASSERT_THAT(properties->Commit(), IsOk());
  ASSERT_THAT(table_->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto initial, table_->NewFastAppend());
  initial->AppendFile(file_c_);
  ASSERT_THAT(initial->Commit(), IsOk());
  ASSERT_THAT(table_->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto base_snapshot, table_->current_snapshot());
  ICEBERG_UNWRAP_OR_FAIL(auto manager, table_->NewSnapshotManager());
  manager->CreateBranch("audit", base_snapshot->snapshot_id);
  ASSERT_THAT(manager->Commit(), IsOk());
  ASSERT_THAT(table_->Refresh(), IsOk());

  FailCommits(2, [&](int attempt) {
    if (attempt == 2) return;
    ICEBERG_UNWRAP_OR_FAIL(auto concurrent, catalog_->LoadTable(table_ident_));
    ICEBERG_UNWRAP_OR_FAIL(auto append, concurrent->NewFastAppend());
    // First change the merge bin. Then change only its inherited metadata.
    append->ToBranch(attempt == 0 ? "main" : "audit");
    append->AppendFile(
        MakeDataFile(std::format("/data/concurrent-{}.parquet", attempt), 4));
    ASSERT_THAT(append->Commit(), IsOk());
  });
  ICEBERG_UNWRAP_OR_FAIL(auto txn, table_->NewTransaction());
  ICEBERG_UNWRAP_OR_FAIL(auto first, txn->NewFastAppend());
  first->AppendFile(file_a_);
  ASSERT_THAT(first->Commit(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto staged, txn->current().Snapshot());
  ICEBERG_UNWRAP_OR_FAIL(auto merge, txn->NewMergeAppend());
  merge->AppendFile(file_b_);
  ASSERT_THAT(merge->Commit(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto committed, txn->Commit());

  ICEBERG_UNWRAP_OR_FAIL(auto replayed_append,
                         committed->metadata()->SnapshotById(staged->snapshot_id));
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, committed->current_snapshot());
  SnapshotReader reader(snapshot.get());
  ICEBERG_UNWRAP_OR_FAIL(auto manifests, reader.DataManifests(file_io_));
  ICEBERG_UNWRAP_OR_FAIL(
      auto entries,
      ReadAllEntries({manifests.begin(), manifests.end()}, *committed->metadata()));
  auto entry = std::ranges::find_if(entries, [&](const ManifestEntry& entry) {
    return entry.data_file->file_path == file_a_->file_path;
  });
  ASSERT_NE(entry, entries.end());
  EXPECT_EQ(entry->snapshot_id, replayed_append->snapshot_id);
  EXPECT_EQ(entry->sequence_number, replayed_append->sequence_number);
  EXPECT_EQ(entry->file_sequence_number, replayed_append->sequence_number);
  EXPECT_EQ(entry->data_file->first_row_id, replayed_append->first_row_id);
  EXPECT_EQ(snapshot->summary.at(SnapshotSummaryFields::kManifestsReplaced), "3");
}

TEST_F(MergingSnapshotUpdateTest, AddManifestRetryReusesCopiedManifest) {
  auto path = table_location_ + "/metadata/retry-input.avro";
  ICEBERG_UNWRAP_OR_FAIL(auto manifest, WriteManifest(path, {file_a_}));
  manifest.added_snapshot_id = 12345;
  std::shared_ptr<TestMergeAppend> op;
  std::vector<std::string> attempt_manifests;
  std::vector<std::string> attempt_lists;
  FailCommits(2, [&](int attempt) {
    SCOPED_TRACE(attempt);
    ICEBERG_UNWRAP_OR_FAIL(auto snapshot, op->StagedSnapshot());
    EXPECT_THAT(snapshot->summary,
                ::testing::Contains(::testing::Pair(
                    std::string(SnapshotSummaryFields::kAddedRecords), "100")));
    SnapshotReader snapshot_reader(snapshot.get());
    ICEBERG_UNWRAP_OR_FAIL(auto manifests, snapshot_reader.DataManifests(file_io_));
    ASSERT_THAT(manifests, ::testing::SizeIs(1));
    const auto& manifest_path = manifests[0].manifest_path;
    EXPECT_NE(manifest_path, path);
    if (!attempt_manifests.empty()) {
      EXPECT_EQ(manifest_path, attempt_manifests.front());
    }
    // The copy is immutable, but each attempt needs a new manifest list.
    EXPECT_THAT(attempt_lists,
                ::testing::Not(::testing::Contains(snapshot->manifest_list)));
    attempt_manifests.push_back(manifest_path);
    attempt_lists.push_back(snapshot->manifest_list);
  });
  ICEBERG_UNWRAP_OR_FAIL(op, NewMergeAppend());
  std::vector<std::string> deleted;
  op->DeleteWith([&](const std::string& path) {
    deleted.push_back(path);
    return file_io_->DeleteFile(path);
  });
  EXPECT_THAT(op->AppendManifest(manifest), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto manifests, op->CommitManifests());
  ASSERT_EQ(manifests.size(), 1U);
  ASSERT_THAT(attempt_manifests, ::testing::SizeIs(3));
  ASSERT_THAT(attempt_lists, ::testing::SizeIs(3));
  EXPECT_EQ(manifests[0].manifest_path, attempt_manifests[2]);
  EXPECT_THAT(deleted,
              ::testing::UnorderedElementsAre(attempt_lists[0], attempt_lists[1]));
  EXPECT_THAT(deleted, ::testing::Not(::testing::Contains(path)));
  EXPECT_THAT(deleted, ::testing::Not(::testing::Contains(manifests[0].manifest_path)));
  EXPECT_THAT(file_io_->ReadFile(path, std::nullopt), IsOk());
  EXPECT_THAT(file_io_->ReadFile(attempt_lists[2], std::nullopt), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto entries, ReadAllEntries(manifests, *table_->metadata()));
  ASSERT_EQ(entries.size(), 1U);
  ASSERT_NE(entries[0].data_file, nullptr);
  EXPECT_EQ(entries[0].data_file->file_path, file_a_->file_path);
}

TEST_F(MergingSnapshotUpdateTest, ResumesManifestCopiesAfterApplyFailure) {
  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
  auto first_path = table_location_ + "/metadata/copy-first.avro";
  auto second_path = table_location_ + "/metadata/copy-second.avro";
  ICEBERG_UNWRAP_OR_FAIL(auto first, WriteManifest(first_path, {file_a_}));
  ICEBERG_UNWRAP_OR_FAIL(auto second, WriteManifest(second_path, {file_b_}));
  first.added_snapshot_id = second.added_snapshot_id = 12345;
  ASSERT_THAT(op->AppendManifest(first), IsOk());
  ASSERT_THAT(op->AppendManifest(second), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto contents, file_io_->ReadFile(second_path, std::nullopt));
  ASSERT_THAT(file_io_->DeleteFile(second_path), IsOk());
  EXPECT_FALSE(op->ApplyForTest(*table_->metadata(), nullptr).has_value());
  ASSERT_THAT(file_io_->WriteFile(second_path, contents), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto manifests, op->CommitManifests());
  ASSERT_THAT(manifests, ::testing::SizeIs(2));
  ASSERT_THAT(table_->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, table_->current_snapshot());
  EXPECT_EQ(snapshot->summary.at(SnapshotSummaryFields::kAddedRecords), "200");
  ICEBERG_UNWRAP_OR_FAIL(auto entries, ReadAllEntries(manifests, *table_->metadata()));
  ASSERT_THAT(entries, ::testing::SizeIs(2));
  EXPECT_THAT(
      (std::vector{entries[0].data_file->file_path, entries[1].data_file->file_path}),
      ::testing::UnorderedElementsAre(file_a_->file_path, file_b_->file_path));
}

TEST_F(MergingSnapshotUpdateTest, AddManifestRejectsManifestWithFirstRowId) {
  auto path = table_location_ + "/metadata/rowid.avro";
  ICEBERG_UNWRAP_OR_FAIL(auto manifest, WriteManifest(path, {file_a_}));
  manifest.first_row_id = 0;

  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
  EXPECT_THAT(op->AppendManifest(manifest), IsError(ErrorKind::kInvalidArgument));
}

// -------------------------------------------------------------------------
// AddManifest basic commit behavior
// -------------------------------------------------------------------------

TEST_F(MergingSnapshotUpdateTest, AppendManifestEmptyTable) {
  auto path = table_location_ + "/metadata/input.avro";
  ICEBERG_UNWRAP_OR_FAIL(auto manifest, WriteManifest(path, {file_a_, file_b_}));

  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
  EXPECT_THAT(op->AppendManifest(manifest), IsOk());
  EXPECT_THAT(op->Commit(), IsOk());

  EXPECT_THAT(table_->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, table_->current_snapshot());
  SnapshotReader snapshot_reader(snapshot.get());

  // In v2 with snapshot ID inheritance, the manifest path is reused directly.
  ICEBERG_UNWRAP_OR_FAIL(auto data_manifests, snapshot_reader.DataManifests(file_io_));
  ASSERT_EQ(data_manifests.size(), 1);

  EXPECT_EQ(snapshot->summary.at(SnapshotSummaryFields::kAddedDataFiles), "2");
  EXPECT_EQ(snapshot->summary.at(SnapshotSummaryFields::kTotalDataFiles), "2");
}

TEST_F(MergingSnapshotUpdateTest, AppendManifestWithDataFiles) {
  auto path = table_location_ + "/metadata/input.avro";
  ICEBERG_UNWRAP_OR_FAIL(auto manifest, WriteManifest(path, {file_a_, file_b_}));

  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
  EXPECT_THAT(op->AddFile(file_b_), IsOk());  // file_b_ staged directly
  EXPECT_THAT(op->AppendManifest(manifest), IsOk());
  EXPECT_THAT(op->Commit(), IsOk());

  EXPECT_THAT(table_->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, table_->current_snapshot());
  SnapshotReader snapshot_reader(snapshot.get());
  ICEBERG_UNWRAP_OR_FAIL(auto data_manifests, snapshot_reader.DataManifests(file_io_));
  // Written manifest (file_b_) + appended manifest (file_a_, file_b_)
  EXPECT_EQ(data_manifests.size(), 2);
  EXPECT_EQ(snapshot->summary.at(SnapshotSummaryFields::kAddedDataFiles), "3");
}

// -------------------------------------------------------------------------
// AddManifest merge behavior
// -------------------------------------------------------------------------

TEST_F(MergingSnapshotUpdateTest, AppendManifestMergeWithMinCountOne) {
  // Set min-count-to-merge = 1 so all manifests are merged.
  ICEBERG_UNWRAP_OR_FAIL(auto props, table_->NewUpdateProperties());
  props->Set(std::string(TableProperties::kManifestMinMergeCount.key()), "1");
  EXPECT_THAT(props->Commit(), IsOk());
  EXPECT_THAT(table_->Refresh(), IsOk());

  auto path = table_location_ + "/metadata/input.avro";
  ICEBERG_UNWRAP_OR_FAIL(auto manifest, WriteManifest(path, {file_a_, file_b_}));

  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
  EXPECT_THAT(op->AddFile(file_b_), IsOk());
  EXPECT_THAT(op->AppendManifest(manifest), IsOk());
  EXPECT_THAT(op->Commit(), IsOk());

  EXPECT_THAT(table_->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, table_->current_snapshot());
  SnapshotReader snapshot_reader(snapshot.get());
  ICEBERG_UNWRAP_OR_FAIL(auto data_manifests, snapshot_reader.DataManifests(file_io_));
  // Both manifests merged into one.
  EXPECT_EQ(data_manifests.size(), 1);
  EXPECT_EQ(snapshot->summary.at(SnapshotSummaryFields::kAddedDataFiles), "3");
}

TEST_F(MergingSnapshotUpdateTest, AppendManifestDoNotMergeMinCount) {
  // Set min-count-to-merge = 4 so 3 manifests are not merged.
  ICEBERG_UNWRAP_OR_FAIL(auto props, table_->NewUpdateProperties());
  props->Set(std::string(TableProperties::kManifestMinMergeCount.key()), "4");
  EXPECT_THAT(props->Commit(), IsOk());
  EXPECT_THAT(table_->Refresh(), IsOk());

  auto path1 = table_location_ + "/metadata/m1.avro";
  auto path2 = table_location_ + "/metadata/m2.avro";
  auto path3 = table_location_ + "/metadata/m3.avro";
  ICEBERG_UNWRAP_OR_FAIL(auto m1, WriteManifest(path1, {file_a_}));
  ICEBERG_UNWRAP_OR_FAIL(auto m2, WriteManifest(path2, {file_b_}));
  ICEBERG_UNWRAP_OR_FAIL(
      auto m3, WriteManifest(path3, {MakeDataFile("/data/file_c.parquet", 3L)}));

  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
  EXPECT_THAT(op->AppendManifest(m1), IsOk());
  EXPECT_THAT(op->AppendManifest(m2), IsOk());
  EXPECT_THAT(op->AppendManifest(m3), IsOk());
  EXPECT_THAT(op->Commit(), IsOk());

  EXPECT_THAT(table_->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, table_->current_snapshot());
  SnapshotReader snapshot_reader(snapshot.get());
  ICEBERG_UNWRAP_OR_FAIL(auto data_manifests, snapshot_reader.DataManifests(file_io_));
  EXPECT_EQ(data_manifests.size(), 3);
  EXPECT_EQ(snapshot->summary.at(SnapshotSummaryFields::kAddedDataFiles), "3");
}

// -------------------------------------------------------------------------
// Manifest merge data files only
// -------------------------------------------------------------------------

TEST_F(MergingSnapshotUpdateTest, ManifestMergeMergesIntoOne) {
  // Set min-count-to-merge = 1 so every append triggers a merge.
  ICEBERG_UNWRAP_OR_FAIL(auto props, table_->NewUpdateProperties());
  props->Set(std::string(TableProperties::kManifestMinMergeCount.key()), "1");
  EXPECT_THAT(props->Commit(), IsOk());
  EXPECT_THAT(table_->Refresh(), IsOk());

  // Snapshot 1: file_a_
  CommitFileA();

  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
  EXPECT_THAT(op->AddFile(file_b_), IsOk());
  EXPECT_THAT(op->Commit(), IsOk());

  EXPECT_THAT(table_->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, table_->current_snapshot());
  SnapshotReader snapshot_reader(snapshot.get());
  ICEBERG_UNWRAP_OR_FAIL(auto data_manifests, snapshot_reader.DataManifests(file_io_));
  EXPECT_EQ(data_manifests.size(), 1);
  EXPECT_EQ(snapshot->summary.at(SnapshotSummaryFields::kTotalDataFiles), "2");
  EXPECT_EQ(snapshot->summary.at(SnapshotSummaryFields::kManifestsReplaced), "1");
}

TEST_F(MergingSnapshotUpdateTest, ManifestMergeDoesNotMergeWhenBelowMinCount) {
  // Default min-count-to-merge = 100, so manifests are not merged.
  CommitFileA();

  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
  EXPECT_THAT(op->AddFile(file_b_), IsOk());
  EXPECT_THAT(op->Commit(), IsOk());

  EXPECT_THAT(table_->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, table_->current_snapshot());
  SnapshotReader snapshot_reader(snapshot.get());
  ICEBERG_UNWRAP_OR_FAIL(auto data_manifests, snapshot_reader.DataManifests(file_io_));
  EXPECT_EQ(data_manifests.size(), 2);
  EXPECT_EQ(snapshot->summary.at(SnapshotSummaryFields::kTotalDataFiles), "2");
}

TEST_F(MergingSnapshotUpdateTest, ManifestMergeDoesNotMergeWhenSizeTargetTooSmall) {
  // Set a tiny size target so manifests never merge.
  ICEBERG_UNWRAP_OR_FAIL(auto props, table_->NewUpdateProperties());
  props->Set(std::string(TableProperties::kManifestTargetSizeBytes.key()), "10");
  EXPECT_THAT(props->Commit(), IsOk());
  EXPECT_THAT(table_->Refresh(), IsOk());

  CommitFileA();

  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
  EXPECT_THAT(op->AddFile(file_b_), IsOk());
  EXPECT_THAT(op->Commit(), IsOk());

  EXPECT_THAT(table_->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, table_->current_snapshot());
  SnapshotReader snapshot_reader(snapshot.get());
  ICEBERG_UNWRAP_OR_FAIL(auto data_manifests, snapshot_reader.DataManifests(file_io_));
  EXPECT_EQ(data_manifests.size(), 2);
}

// -------------------------------------------------------------------------
// Manifest count summary
// -------------------------------------------------------------------------

TEST_F(MergingSnapshotUpdateTest, SummaryManifestCountsOnFirstCommit) {
  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
  EXPECT_THAT(op->AddFile(file_a_), IsOk());
  EXPECT_THAT(op->Commit(), IsOk());

  EXPECT_THAT(table_->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, table_->current_snapshot());
  EXPECT_EQ(snapshot->summary.at(SnapshotSummaryFields::kManifestsCreated), "1");
  EXPECT_EQ(snapshot->summary.at(SnapshotSummaryFields::kManifestsReplaced), "0");
  EXPECT_EQ(snapshot->summary.at(SnapshotSummaryFields::kManifestsKept), "0");
}

TEST_F(MergingSnapshotUpdateTest, SummaryManifestCountsOnSecondCommitNoMerge) {
  CommitFileA();

  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
  EXPECT_THAT(op->AddFile(file_b_), IsOk());
  EXPECT_THAT(op->Commit(), IsOk());

  EXPECT_THAT(table_->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, table_->current_snapshot());
  // 1 new manifest created, 1 existing manifest kept, 0 replaced.
  EXPECT_EQ(snapshot->summary.at(SnapshotSummaryFields::kManifestsCreated), "1");
  EXPECT_EQ(snapshot->summary.at(SnapshotSummaryFields::kManifestsReplaced), "0");
  EXPECT_EQ(snapshot->summary.at(SnapshotSummaryFields::kManifestsKept), "1");
}

TEST_F(MergingSnapshotUpdateTest, SummaryManifestCountsAfterMerge) {
  ICEBERG_UNWRAP_OR_FAIL(auto props, table_->NewUpdateProperties());
  props->Set(std::string(TableProperties::kManifestMinMergeCount.key()), "1");
  EXPECT_THAT(props->Commit(), IsOk());
  EXPECT_THAT(table_->Refresh(), IsOk());

  CommitFileA();

  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
  EXPECT_THAT(op->AddFile(file_b_), IsOk());
  EXPECT_THAT(op->Commit(), IsOk());

  EXPECT_THAT(table_->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, table_->current_snapshot());
  // 1 merged output created, 1 existing manifest replaced, 0 kept.
  EXPECT_EQ(snapshot->summary.at(SnapshotSummaryFields::kManifestsCreated), "1");
  EXPECT_EQ(snapshot->summary.at(SnapshotSummaryFields::kManifestsReplaced), "1");
  EXPECT_EQ(snapshot->summary.at(SnapshotSummaryFields::kManifestsKept), "0");
}

TEST_F(MergingSnapshotUpdateTest, SummaryManifestCountsAfterDelete) {
  ICEBERG_UNWRAP_OR_FAIL(auto props, table_->NewUpdateProperties());
  props->Set(std::string(TableProperties::kManifestMinMergeCount.key()), "1");
  EXPECT_THAT(props->Commit(), IsOk());
  EXPECT_THAT(table_->Refresh(), IsOk());

  CommitFileA();

  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
  EXPECT_THAT(op->RemoveDataFile(file_a_), IsOk());
  EXPECT_THAT(op->Commit(), IsOk());

  EXPECT_THAT(table_->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, table_->current_snapshot());
  // Filter rewrites 1 manifest (replaced), merge produces 1 output (created).
  EXPECT_EQ(snapshot->summary.at(SnapshotSummaryFields::kManifestsReplaced), "1");
  EXPECT_EQ(snapshot->summary.at(SnapshotSummaryFields::kManifestsCreated), "1");
  EXPECT_EQ(snapshot->summary.at(SnapshotSummaryFields::kManifestsKept), "0");
}

TEST_F(MergingSnapshotUpdateTest, MissingRequestedDeleteDoesNotAffectSummary) {
  CommitFileA();

  auto missing = MakeDataFile("/data/missing.parquet", 3L);

  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
  EXPECT_THAT(op->RemoveDataFile(missing), IsOk());
  EXPECT_THAT(op->AddFile(file_b_), IsOk());
  EXPECT_THAT(op->Commit(), IsOk());

  EXPECT_THAT(table_->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, table_->current_snapshot());
  EXPECT_EQ(snapshot->summary.count(SnapshotSummaryFields::kDeletedDataFiles), 0U);
  EXPECT_EQ(snapshot->summary.at(SnapshotSummaryFields::kAddedDataFiles), "1");
  EXPECT_EQ(snapshot->summary.at(SnapshotSummaryFields::kTotalDataFiles), "2");
}

TEST_F(MergingSnapshotUpdateTest, ValidateAddedDataFilesFailsForTruncatedHistory) {
  auto metadata = std::make_shared<TableMetadata>();
  metadata->format_version = 2;
  metadata->location = table_location_;
  metadata->current_schema_id = 0;
  metadata->schemas.push_back(schema_);

  auto make_snapshot = [](int64_t snapshot_id,
                          std::optional<int64_t> parent_snapshot_id) {
    return std::make_shared<Snapshot>(Snapshot{
        .snapshot_id = snapshot_id,
        .parent_snapshot_id = parent_snapshot_id,
        .sequence_number = snapshot_id,
        .timestamp_ms = TimePointMs{},
        .manifest_list = "",
        .summary = {},
        .schema_id = 0,
    });
  };

  auto base_snapshot = make_snapshot(1, std::nullopt);
  auto main_snapshot = make_snapshot(2, 1);
  auto branch_snapshot = make_snapshot(3, 1);
  metadata->snapshots = {base_snapshot, main_snapshot, branch_snapshot};

  EXPECT_THAT(TestMergeAppend::ValidateAddedDataFilesForTest(*metadata, /*starting=*/2,
                                                             branch_snapshot, file_io_),
              IsError(ErrorKind::kValidationFailed));
}

TEST_F(MergingSnapshotUpdateTest,
       ValidateAddedDataFilesWithNoStartingSnapshotFailsForTruncatedHistory) {
  auto metadata = std::make_shared<TableMetadata>();
  metadata->format_version = 2;
  metadata->location = table_location_;
  metadata->current_schema_id = 0;
  metadata->schemas.push_back(schema_);

  auto snapshot = std::make_shared<Snapshot>(Snapshot{
      .snapshot_id = 2,
      .parent_snapshot_id = 1,
      .sequence_number = 2,
      .timestamp_ms = TimePointMs{},
      .manifest_list = "",
      .summary = {},
      .schema_id = 0,
  });
  metadata->snapshots = {snapshot};

  EXPECT_THAT(TestMergeAppend::ValidateAddedDataFilesForTest(*metadata, std::nullopt,
                                                             snapshot, file_io_),
              IsError(ErrorKind::kValidationFailed));
}

TEST_F(MergingSnapshotUpdateTest, ValidateAddedDataFilesWithNoStartingSnapshotChecksAll) {
  CommitFileA();
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, table_->current_snapshot());

  EXPECT_THAT(TestMergeAppend::ValidateAddedDataFilesForTest(
                  *table_->metadata(), std::nullopt, snapshot, file_io_),
              IsError(ErrorKind::kValidationFailed));
  EXPECT_THAT(TestMergeAppend::ValidateAddedDataFilesForTest(
                  *table_->metadata(), snapshot->snapshot_id, snapshot, file_io_),
              IsOk());
}

TEST_F(MergingSnapshotUpdateTest, ValidateAddedDataFilesWithPartitionSetDetectsConflict) {
  CommitFileA();
  ICEBERG_UNWRAP_OR_FAIL(auto first_snapshot, table_->current_snapshot());

  ICEBERG_UNWRAP_OR_FAIL(auto fast_append, table_->NewFastAppend());
  fast_append->AppendFile(file_b_);
  EXPECT_THAT(fast_append->Commit(), IsOk());
  EXPECT_THAT(table_->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto second_snapshot, table_->current_snapshot());

  PartitionSet partition_set;
  ASSERT_TRUE(partition_set.add(spec_->spec_id(), file_b_->partition));
  EXPECT_THAT(TestMergeAppend::ValidateAddedDataFilesForTest(
                  *table_->metadata(), first_snapshot->snapshot_id, partition_set,
                  second_snapshot, file_io_),
              IsError(ErrorKind::kValidationFailed));
}

TEST_F(MergingSnapshotUpdateTest, ValidateAddedDataFilesIgnoresOldEntrySnapshotId) {
  CommitFileA();
  ICEBERG_UNWRAP_OR_FAIL(auto first_snapshot, table_->current_snapshot());

  auto metadata = std::make_shared<TableMetadata>(*table_->metadata());

  constexpr int64_t kSecondSnapshotId = 123456;
  auto manifest_path = table_location_ + "/metadata/old-entry-data.avro";
  ICEBERG_UNWRAP_OR_FAIL(
      auto manifest,
      WriteDataManifest(*metadata, manifest_path, {file_b_}, first_snapshot->snapshot_id,
                        first_snapshot->sequence_number));
  manifest.added_snapshot_id = kSecondSnapshotId;
  manifest.sequence_number = first_snapshot->sequence_number + 1;
  manifest.min_sequence_number = first_snapshot->sequence_number;
  ICEBERG_UNWRAP_OR_FAIL(
      auto second_snapshot,
      MakeSyntheticSnapshot(DataOperation::kAppend, kSecondSnapshotId,
                            first_snapshot->snapshot_id,
                            first_snapshot->sequence_number + 1, {manifest}));

  metadata->snapshots.push_back(second_snapshot);
  metadata->current_snapshot_id = second_snapshot->snapshot_id;
  metadata->last_sequence_number = second_snapshot->sequence_number;

  EXPECT_THAT(TestMergeAppend::ValidateAddedDataFilesForTest(
                  *metadata, first_snapshot->snapshot_id, second_snapshot, file_io_),
              IsOk());
}

TEST_F(MergingSnapshotUpdateTest, ValidateDataFilesExistUsesRowFilter) {
  CommitFileA();
  ICEBERG_UNWRAP_OR_FAIL(auto first_snapshot, table_->current_snapshot());

  ICEBERG_UNWRAP_OR_FAIL(auto op, NewOverwriteUpdate());
  EXPECT_THAT(op->RemoveDataFile(file_a_), IsOk());
  const int64_t second_snapshot_id = op->GeneratedSnapshotId();
  ICEBERG_UNWRAP_OR_FAIL(auto manifests,
                         op->ApplyForTest(*table_->metadata(), first_snapshot));
  ICEBERG_UNWRAP_OR_FAIL(
      auto second_snapshot,
      MakeSyntheticSnapshot(DataOperation::kOverwrite, second_snapshot_id,
                            first_snapshot->snapshot_id,
                            first_snapshot->sequence_number + 1, manifests));

  auto metadata = std::make_shared<TableMetadata>(*table_->metadata());
  metadata->snapshots.push_back(second_snapshot);
  metadata->current_snapshot_id = second_snapshot->snapshot_id;
  metadata->last_sequence_number = second_snapshot->sequence_number;

  std::unordered_set<std::string> required_files{file_a_->file_path};
  EXPECT_THAT(TestMergeAppend::ValidateDataFilesExistForTest(
                  *metadata, first_snapshot->snapshot_id, required_files,
                  /*skip_deletes=*/false, Expressions::Equal("x", Literal::Long(1L)),
                  second_snapshot, file_io_),
              IsError(ErrorKind::kValidationFailed));
  EXPECT_THAT(TestMergeAppend::ValidateDataFilesExistForTest(
                  *metadata, first_snapshot->snapshot_id, required_files,
                  /*skip_deletes=*/false, Expressions::Equal("x", Literal::Long(2L)),
                  second_snapshot, file_io_),
              IsOk());
}

TEST_F(MergingSnapshotUpdateTest,
       ValidateNoNewDeletesForDataFilesWithFilterDetectsConflict) {
  CommitFileA();
  ICEBERG_UNWRAP_OR_FAIL(auto first_snapshot, table_->current_snapshot());

  auto del_file = MakeEqualityDeleteFile("/delete/del_a.parquet", 1L);
  ICEBERG_UNWRAP_OR_FAIL(auto op, NewOverwriteUpdate());
  EXPECT_THAT(op->AddDelete(del_file), IsOk());
  const int64_t second_snapshot_id = op->GeneratedSnapshotId();
  ICEBERG_UNWRAP_OR_FAIL(auto manifests,
                         op->ApplyForTest(*table_->metadata(), first_snapshot));
  ICEBERG_UNWRAP_OR_FAIL(
      auto second_snapshot,
      MakeSyntheticSnapshot(DataOperation::kOverwrite, second_snapshot_id,
                            first_snapshot->snapshot_id,
                            first_snapshot->sequence_number + 1, manifests));

  auto metadata = std::make_shared<TableMetadata>(*table_->metadata());
  metadata->snapshots.push_back(second_snapshot);
  metadata->current_snapshot_id = second_snapshot->snapshot_id;
  metadata->last_sequence_number = second_snapshot->sequence_number;

  DataFileSet replaced_files;
  replaced_files.insert(file_a_);
  EXPECT_THAT(TestMergeAppend::ValidateNoNewDeletesForDataFilesForTest(
                  *metadata, first_snapshot->snapshot_id, Expressions::AlwaysTrue(),
                  replaced_files, second_snapshot, file_io_),
              IsError(ErrorKind::kValidationFailed));
}

TEST_F(MergingSnapshotUpdateTest, ValidateNoNewDeletesForDataFilesDetectsConflict) {
  CommitFileA();
  ICEBERG_UNWRAP_OR_FAIL(auto first_snapshot, table_->current_snapshot());

  auto del_file = MakeEqualityDeleteFile("/delete/del_a.parquet", 1L);
  ICEBERG_UNWRAP_OR_FAIL(auto op, NewOverwriteUpdate());
  EXPECT_THAT(op->AddDelete(del_file), IsOk());
  const int64_t second_snapshot_id = op->GeneratedSnapshotId();
  ICEBERG_UNWRAP_OR_FAIL(auto manifests,
                         op->ApplyForTest(*table_->metadata(), first_snapshot));
  ICEBERG_UNWRAP_OR_FAIL(
      auto second_snapshot,
      MakeSyntheticSnapshot(DataOperation::kOverwrite, second_snapshot_id,
                            first_snapshot->snapshot_id,
                            first_snapshot->sequence_number + 1, manifests));

  auto metadata = std::make_shared<TableMetadata>(*table_->metadata());
  metadata->snapshots.push_back(second_snapshot);
  metadata->current_snapshot_id = second_snapshot->snapshot_id;
  metadata->last_sequence_number = second_snapshot->sequence_number;

  DataFileSet replaced_files;
  replaced_files.insert(file_a_);
  EXPECT_THAT(TestMergeAppend::ValidateNoNewDeletesForDataFilesForTest(
                  *metadata, first_snapshot->snapshot_id, replaced_files, second_snapshot,
                  file_io_),
              IsError(ErrorKind::kValidationFailed));
}

TEST_F(MergingSnapshotUpdateTest,
       ValidateNoNewDeletesForDataFilesFailsOnPositionDeleteWhenIgnoringEqualityDeletes) {
  CommitFileA();
  ICEBERG_UNWRAP_OR_FAIL(auto first_snapshot, table_->current_snapshot());

  auto del_file = MakeDeleteFile("/delete/pos_del_a.parquet", 1L);
  ICEBERG_UNWRAP_OR_FAIL(auto op, NewOverwriteUpdate());
  EXPECT_THAT(op->AddDelete(del_file), IsOk());
  const int64_t second_snapshot_id = op->GeneratedSnapshotId();
  ICEBERG_UNWRAP_OR_FAIL(auto manifests,
                         op->ApplyForTest(*table_->metadata(), first_snapshot));
  ICEBERG_UNWRAP_OR_FAIL(
      auto second_snapshot,
      MakeSyntheticSnapshot(DataOperation::kOverwrite, second_snapshot_id,
                            first_snapshot->snapshot_id,
                            first_snapshot->sequence_number + 1, manifests));

  auto metadata = std::make_shared<TableMetadata>(*table_->metadata());
  metadata->snapshots.push_back(second_snapshot);
  metadata->current_snapshot_id = second_snapshot->snapshot_id;
  metadata->last_sequence_number = second_snapshot->sequence_number;

  DataFileSet replaced_files;
  replaced_files.insert(file_a_);
  EXPECT_THAT(TestMergeAppend::ValidateNoNewDeletesForDataFilesForTest(
                  *metadata, first_snapshot->snapshot_id, replaced_files, second_snapshot,
                  file_io_, /*ignore_equality_deletes=*/true),
              IsError(ErrorKind::kValidationFailed));
}

TEST_F(MergingSnapshotUpdateTest,
       ValidateNoNewDeletesForDataFilesIgnoresEqualityDeletesWhenFlagIsTrue) {
  // This tests the behavior that RewriteFiles::SetDataSequenceNumber() and
  // RewriteFiles::RewriteDataFiles() enable: when a data sequence number is
  // set for rewritten data files, concurrent equality deletes at higher
  // sequence numbers still apply to the new files and are NOT a conflict.
  // Only position deletes should still fail (tested separately by
  // ValidateNoNewDeletesForDataFilesFailsOnPositionDeleteWhenIgnoringEqualityDeletes).
  CommitFileA();
  ICEBERG_UNWRAP_OR_FAIL(auto first_snapshot, table_->current_snapshot());

  auto del_file = MakeEqualityDeleteFile("/delete/del_a.parquet", 1L);
  ICEBERG_UNWRAP_OR_FAIL(auto op, NewOverwriteUpdate());
  EXPECT_THAT(op->AddDelete(del_file), IsOk());
  const int64_t second_snapshot_id = op->GeneratedSnapshotId();
  ICEBERG_UNWRAP_OR_FAIL(auto manifests,
                         op->ApplyForTest(*table_->metadata(), first_snapshot));
  ICEBERG_UNWRAP_OR_FAIL(
      auto second_snapshot,
      MakeSyntheticSnapshot(DataOperation::kOverwrite, second_snapshot_id,
                            first_snapshot->snapshot_id,
                            first_snapshot->sequence_number + 1, manifests));

  auto metadata = std::make_shared<TableMetadata>(*table_->metadata());
  metadata->snapshots.push_back(second_snapshot);
  metadata->current_snapshot_id = second_snapshot->snapshot_id;
  metadata->last_sequence_number = second_snapshot->sequence_number;

  DataFileSet replaced_files;
  replaced_files.insert(file_a_);
  // With ignore_equality_deletes=true, concurrently-added equality deletes
  // should NOT cause a conflict.
  EXPECT_THAT(TestMergeAppend::ValidateNoNewDeletesForDataFilesForTest(
                  *metadata, first_snapshot->snapshot_id, replaced_files, second_snapshot,
                  file_io_, /*ignore_equality_deletes=*/true),
              IsOk());
}

TEST_F(MergingSnapshotUpdateTest,
       ValidateNoNewDeletesForDataFilesIgnoresUnrelatedFilesAcrossSnapshots) {
  ICEBERG_UNWRAP_OR_FAIL(auto history, MakeHistoryWithTwoDVs());

  DataFileSet replaced_files;
  replaced_files.insert(file_b_);
  EXPECT_THAT(TestMergeAppend::ValidateNoNewDeletesForDataFilesForTest(
                  *history.metadata, history.first_snapshot->snapshot_id, replaced_files,
                  history.third_snapshot, file_io_),
              IsOk());
}

TEST_F(MergingSnapshotUpdateTest,
       ValidateNoNewDeletesForDataFilesReportsConflictAcrossSnapshots) {
  ICEBERG_UNWRAP_OR_FAIL(auto history, MakeHistoryWithTwoDVs());

  DataFileSet replaced_files;
  replaced_files.insert(file_a_);
  auto result = TestMergeAppend::ValidateNoNewDeletesForDataFilesForTest(
      *history.metadata, history.first_snapshot->snapshot_id, replaced_files,
      history.third_snapshot, file_io_);
  EXPECT_THAT(result, IsError(ErrorKind::kValidationFailed));
  EXPECT_THAT(result,
              HasErrorMessage("Cannot commit, found new delete for replaced data file:"));
}

TEST_F(MergingSnapshotUpdateTest,
       ValidateNoNewDeleteFilesAggregatesDeletesAcrossSnapshots) {
  ICEBERG_UNWRAP_OR_FAIL(auto history, MakeHistoryWithTwoDVs());

  auto result = TestMergeAppend::ValidateNoNewDeleteFilesForTest(
      *history.metadata, history.first_snapshot->snapshot_id, Expressions::AlwaysTrue(),
      history.third_snapshot, file_io_);
  EXPECT_THAT(result, IsError(ErrorKind::kValidationFailed));
  EXPECT_THAT(result, HasErrorMessage("/delete/dv-second.puffin"));
  EXPECT_THAT(result, HasErrorMessage("/delete/dv-third.puffin"));
}

TEST_F(MergingSnapshotUpdateTest,
       ValidateNoNewDeletesForDataFilesUsesConfiguredCaseSensitivity) {
  CommitFileA();
  ICEBERG_UNWRAP_OR_FAIL(auto first_snapshot, table_->current_snapshot());

  auto del_file = MakeEqualityDeleteFile("/delete/del_a.parquet", 1L);
  ICEBERG_UNWRAP_OR_FAIL(auto overwrite, NewOverwriteUpdate());
  EXPECT_THAT(overwrite->AddDelete(del_file), IsOk());
  const int64_t second_snapshot_id = overwrite->GeneratedSnapshotId();
  ICEBERG_UNWRAP_OR_FAIL(auto manifests,
                         overwrite->ApplyForTest(*table_->metadata(), first_snapshot));
  ICEBERG_UNWRAP_OR_FAIL(
      auto second_snapshot,
      MakeSyntheticSnapshot(DataOperation::kOverwrite, second_snapshot_id,
                            first_snapshot->snapshot_id,
                            first_snapshot->sequence_number + 1, manifests));

  auto metadata = std::make_shared<TableMetadata>(*table_->metadata());
  metadata->snapshots.push_back(second_snapshot);
  metadata->current_snapshot_id = second_snapshot->snapshot_id;
  metadata->last_sequence_number = second_snapshot->sequence_number;

  DataFileSet replaced_files;
  replaced_files.insert(file_a_);
  ICEBERG_UNWRAP_OR_FAIL(auto validate, NewMergeAppend());
  validate->SetCaseSensitive(false);
  EXPECT_THAT(validate->ValidateNoNewDeletesForDataFiles(
                  *metadata, first_snapshot->snapshot_id,
                  Expressions::Equal("X", Literal::Long(1L)), replaced_files,
                  second_snapshot, file_io_),
              IsError(ErrorKind::kValidationFailed));
}

TEST_F(MergingSnapshotUpdateTest,
       ValidateNoNewDeletesForDataFilesWithFilterSkipsNonMatchingDeletes) {
  CommitFileA();
  ICEBERG_UNWRAP_OR_FAIL(auto first_snapshot, table_->current_snapshot());

  auto del_file = MakeEqualityDeleteFile("/delete/del_a.parquet", 1L);
  ICEBERG_UNWRAP_OR_FAIL(auto op, NewOverwriteUpdate());
  EXPECT_THAT(op->AddDelete(del_file), IsOk());
  const int64_t second_snapshot_id = op->GeneratedSnapshotId();
  ICEBERG_UNWRAP_OR_FAIL(auto manifests,
                         op->ApplyForTest(*table_->metadata(), first_snapshot));
  ICEBERG_UNWRAP_OR_FAIL(
      auto second_snapshot,
      MakeSyntheticSnapshot(DataOperation::kOverwrite, second_snapshot_id,
                            first_snapshot->snapshot_id,
                            first_snapshot->sequence_number + 1, manifests));

  auto metadata = std::make_shared<TableMetadata>(*table_->metadata());
  metadata->snapshots.push_back(second_snapshot);
  metadata->current_snapshot_id = second_snapshot->snapshot_id;
  metadata->last_sequence_number = second_snapshot->sequence_number;

  DataFileSet replaced_files;
  replaced_files.insert(file_a_);
  EXPECT_THAT(TestMergeAppend::ValidateNoNewDeletesForDataFilesForTest(
                  *metadata, first_snapshot->snapshot_id, Expressions::AlwaysFalse(),
                  replaced_files, second_snapshot, file_io_),
              IsOk());
}

TEST_F(MergingSnapshotUpdateTest, ValidateNoNewDeleteFilesWithExpressionDetectsConflict) {
  CommitFileA();
  ICEBERG_UNWRAP_OR_FAIL(auto first_snapshot, table_->current_snapshot());

  auto del_file = MakeEqualityDeleteFile("/delete/del_a.parquet", 1L);
  ICEBERG_UNWRAP_OR_FAIL(auto op, NewOverwriteUpdate());
  EXPECT_THAT(op->AddDelete(del_file), IsOk());
  const int64_t second_snapshot_id = op->GeneratedSnapshotId();
  ICEBERG_UNWRAP_OR_FAIL(auto manifests,
                         op->ApplyForTest(*table_->metadata(), first_snapshot));
  ICEBERG_UNWRAP_OR_FAIL(
      auto second_snapshot,
      MakeSyntheticSnapshot(DataOperation::kOverwrite, second_snapshot_id,
                            first_snapshot->snapshot_id,
                            first_snapshot->sequence_number + 1, manifests));

  auto metadata = std::make_shared<TableMetadata>(*table_->metadata());
  metadata->snapshots.push_back(second_snapshot);
  metadata->current_snapshot_id = second_snapshot->snapshot_id;
  metadata->last_sequence_number = second_snapshot->sequence_number;

  EXPECT_THAT(TestMergeAppend::ValidateNoNewDeleteFilesForTest(
                  *metadata, first_snapshot->snapshot_id, Expressions::AlwaysTrue(),
                  second_snapshot, file_io_),
              IsError(ErrorKind::kValidationFailed));
}

TEST_F(MergingSnapshotUpdateTest,
       ValidateNoNewDeleteFilesWithExpressionSkipsNonMatchingDeletes) {
  CommitFileA();
  ICEBERG_UNWRAP_OR_FAIL(auto first_snapshot, table_->current_snapshot());

  auto del_file = MakeEqualityDeleteFile("/delete/del_a.parquet", 1L);
  ICEBERG_UNWRAP_OR_FAIL(auto op, NewOverwriteUpdate());
  EXPECT_THAT(op->AddDelete(del_file), IsOk());
  const int64_t second_snapshot_id = op->GeneratedSnapshotId();
  ICEBERG_UNWRAP_OR_FAIL(auto manifests,
                         op->ApplyForTest(*table_->metadata(), first_snapshot));
  ICEBERG_UNWRAP_OR_FAIL(
      auto second_snapshot,
      MakeSyntheticSnapshot(DataOperation::kOverwrite, second_snapshot_id,
                            first_snapshot->snapshot_id,
                            first_snapshot->sequence_number + 1, manifests));

  auto metadata = std::make_shared<TableMetadata>(*table_->metadata());
  metadata->snapshots.push_back(second_snapshot);
  metadata->current_snapshot_id = second_snapshot->snapshot_id;
  metadata->last_sequence_number = second_snapshot->sequence_number;

  EXPECT_THAT(TestMergeAppend::ValidateNoNewDeleteFilesForTest(
                  *metadata, first_snapshot->snapshot_id, Expressions::AlwaysFalse(),
                  second_snapshot, file_io_),
              IsOk());
}

TEST_F(MergingSnapshotUpdateTest,
       ValidateNoNewDeleteFilesWithPartitionSetDetectsConflict) {
  CommitFileA();
  ICEBERG_UNWRAP_OR_FAIL(auto first_snapshot, table_->current_snapshot());

  auto del_file = MakeEqualityDeleteFile("/delete/del_a.parquet", 1L);
  ICEBERG_UNWRAP_OR_FAIL(auto op, NewOverwriteUpdate());
  EXPECT_THAT(op->AddDelete(del_file), IsOk());
  const int64_t second_snapshot_id = op->GeneratedSnapshotId();
  ICEBERG_UNWRAP_OR_FAIL(auto manifests,
                         op->ApplyForTest(*table_->metadata(), first_snapshot));
  ICEBERG_UNWRAP_OR_FAIL(
      auto second_snapshot,
      MakeSyntheticSnapshot(DataOperation::kOverwrite, second_snapshot_id,
                            first_snapshot->snapshot_id,
                            first_snapshot->sequence_number + 1, manifests));

  auto metadata = std::make_shared<TableMetadata>(*table_->metadata());
  metadata->snapshots.push_back(second_snapshot);
  metadata->current_snapshot_id = second_snapshot->snapshot_id;
  metadata->last_sequence_number = second_snapshot->sequence_number;

  PartitionSet partition_set;
  ASSERT_TRUE(partition_set.add(spec_->spec_id(), del_file->partition));
  EXPECT_THAT(TestMergeAppend::ValidateNoNewDeleteFilesForTest(
                  *metadata, first_snapshot->snapshot_id, partition_set, second_snapshot,
                  file_io_),
              IsError(ErrorKind::kValidationFailed));
}

TEST_F(MergingSnapshotUpdateTest, ValidateAddedDVsDetectsConflict) {
  CommitFileA();
  ICEBERG_UNWRAP_OR_FAIL(auto first_snapshot, table_->current_snapshot());

  auto metadata = std::make_shared<TableMetadata>(*table_->metadata());
  metadata->format_version = 3;

  auto dv_file = MakeDeleteFile("/delete/dv_a.puffin", 1L);
  dv_file->file_format = FileFormatType::kPuffin;
  dv_file->referenced_data_file = file_a_->file_path;
  dv_file->content_offset = 0;
  dv_file->content_size_in_bytes = 10;

  constexpr int64_t kSecondSnapshotId = 123456;
  auto manifest_path = table_location_ + "/metadata/dv-conflict.avro";
  ICEBERG_UNWRAP_OR_FAIL(
      auto manifest,
      WriteDeleteManifest(*metadata, manifest_path, {dv_file}, kSecondSnapshotId,
                          first_snapshot->sequence_number + 1));
  manifest.added_snapshot_id = kSecondSnapshotId;
  manifest.sequence_number = first_snapshot->sequence_number + 1;
  manifest.min_sequence_number = first_snapshot->sequence_number + 1;
  ICEBERG_UNWRAP_OR_FAIL(
      auto second_snapshot,
      MakeSyntheticSnapshot(DataOperation::kOverwrite, kSecondSnapshotId,
                            first_snapshot->snapshot_id,
                            first_snapshot->sequence_number + 1, {manifest}));

  metadata->snapshots.push_back(second_snapshot);
  metadata->current_snapshot_id = second_snapshot->snapshot_id;
  metadata->last_sequence_number = second_snapshot->sequence_number;

  const DVMap referenced_data_files{{file_a_->file_path, file_a_.get()}};
  EXPECT_THAT(TestMergeAppend::ValidateAddedDVsForTest(
                  *metadata, first_snapshot->snapshot_id, Expressions::AlwaysTrue(),
                  referenced_data_files, second_snapshot, file_io_),
              IsError(ErrorKind::kValidationFailed));
}

TEST_F(MergingSnapshotUpdateTest, ValidateAddedDVsIgnoresUnrelatedDVs) {
  CommitFileA();
  ICEBERG_UNWRAP_OR_FAIL(auto first_snapshot, table_->current_snapshot());

  auto metadata = std::make_shared<TableMetadata>(*table_->metadata());
  metadata->format_version = 3;

  auto dv_file = MakeDeleteFile("/delete/dv_a.puffin", 1L);
  dv_file->file_format = FileFormatType::kPuffin;
  dv_file->referenced_data_file = file_a_->file_path;
  dv_file->content_offset = 0;
  dv_file->content_size_in_bytes = 10;

  constexpr int64_t kSecondSnapshotId = 123456;
  auto manifest_path = table_location_ + "/metadata/dv-unrelated.avro";
  ICEBERG_UNWRAP_OR_FAIL(
      auto manifest,
      WriteDeleteManifest(*metadata, manifest_path, {dv_file}, kSecondSnapshotId,
                          first_snapshot->sequence_number + 1));
  manifest.added_snapshot_id = kSecondSnapshotId;
  manifest.sequence_number = first_snapshot->sequence_number + 1;
  manifest.min_sequence_number = first_snapshot->sequence_number + 1;
  ICEBERG_UNWRAP_OR_FAIL(
      auto second_snapshot,
      MakeSyntheticSnapshot(DataOperation::kOverwrite, kSecondSnapshotId,
                            first_snapshot->snapshot_id,
                            first_snapshot->sequence_number + 1, {manifest}));

  metadata->snapshots.push_back(second_snapshot);
  metadata->current_snapshot_id = second_snapshot->snapshot_id;
  metadata->last_sequence_number = second_snapshot->sequence_number;

  const DVMap referenced_data_files{{file_b_->file_path, file_b_.get()}};
  EXPECT_THAT(TestMergeAppend::ValidateAddedDVsForTest(
                  *metadata, first_snapshot->snapshot_id, Expressions::AlwaysTrue(),
                  referenced_data_files, second_snapshot, file_io_),
              IsOk());
}

TEST_F(MergingSnapshotUpdateTest, ValidateAddedDVsMatchesSharedDeletesByPartition) {
  file_b_->partition = PartitionValues({Literal::Null(int64())});
  auto shared = MakeDeleteFile("/delete/shared.parquet", 2L);
  shared->partition = file_b_->partition;
  auto eq = MakeEqualityDeleteFile("/delete/eq.parquet", 1L);
  ICEBERG_UNWRAP_OR_FAIL(auto delta, table_->NewRowDelta());
  delta->AddRows(file_a_).AddRows(file_b_);
  ASSERT_THAT(delta->AddDeletes(shared).AddDeletes(eq).Commit(), IsOk());
  ASSERT_THAT(table_->Refresh(), IsOk());
  UpgradeTableToV3();

  // C is new, so only the existing target can conflict with the shared delete.
  file_c_->partition = file_b_->partition;
  auto commit_dvs = [&](const auto& existing) -> Status {
    ICEBERG_ASSIGN_OR_RAISE(auto update, table_->NewRowDelta());
    update->AddRows(file_c_).AddDeletes(MakeDeletionVector("/c.puffin", file_c_, 1));
    return update->AddDeletes(MakeDeletionVector("/dv.puffin", existing, 1)).Commit();
  };
  ExpectCommitError(commit_dvs(file_b_), ErrorKind::kValidationFailed,
                    file_b_->file_path);
  EXPECT_THAT(commit_dvs(file_a_), IsOk());
  ASSERT_THAT(table_->Refresh(), IsOk());

  auto file_d = MakeDataFile("/data/d.parquet", 2L);
  file_d->partition = file_b_->partition;
  ICEBERG_UNWRAP_OR_FAIL(auto add, table_->NewRowDelta());
  add->AddRows(file_d).AddDeletes(MakeDeletionVector("/d.puffin", file_d, 1));
  EXPECT_THAT(add->Commit(), IsOk());
}

TEST_F(MergingSnapshotUpdateTest, ValidateAddedDVsIgnoresOldEntrySnapshotId) {
  CommitFileA();
  ICEBERG_UNWRAP_OR_FAIL(auto first_snapshot, table_->current_snapshot());

  auto metadata = std::make_shared<TableMetadata>(*table_->metadata());
  metadata->format_version = 3;

  auto dv_file = MakeDeleteFile("/delete/dv_a.puffin", 1L);
  dv_file->file_format = FileFormatType::kPuffin;
  dv_file->referenced_data_file = file_a_->file_path;
  dv_file->content_offset = 0;
  dv_file->content_size_in_bytes = 10;

  constexpr int64_t kSecondSnapshotId = 123456;
  auto manifest_path = table_location_ + "/metadata/old-entry-dv.avro";
  ICEBERG_UNWRAP_OR_FAIL(
      auto manifest,
      WriteDeleteManifest(*metadata, manifest_path, {dv_file},
                          first_snapshot->snapshot_id, first_snapshot->sequence_number));
  manifest.added_snapshot_id = kSecondSnapshotId;
  manifest.sequence_number = first_snapshot->sequence_number + 1;
  manifest.min_sequence_number = first_snapshot->sequence_number;
  ICEBERG_UNWRAP_OR_FAIL(
      auto second_snapshot,
      MakeSyntheticSnapshot(DataOperation::kOverwrite, kSecondSnapshotId,
                            first_snapshot->snapshot_id,
                            first_snapshot->sequence_number + 1, {manifest}));

  metadata->snapshots.push_back(second_snapshot);
  metadata->current_snapshot_id = second_snapshot->snapshot_id;
  metadata->last_sequence_number = second_snapshot->sequence_number;

  const DVMap referenced_data_files{{file_a_->file_path, file_a_.get()}};
  EXPECT_THAT(TestMergeAppend::ValidateAddedDVsForTest(
                  *metadata, first_snapshot->snapshot_id, Expressions::AlwaysTrue(),
                  referenced_data_files, second_snapshot, file_io_),
              IsOk());
}

TEST_F(MergingSnapshotUpdateTest, ValidateDeletedDataFilesWithExpressionDetectsConflict) {
  CommitFileA();
  ICEBERG_UNWRAP_OR_FAIL(auto first_snapshot, table_->current_snapshot());

  ICEBERG_UNWRAP_OR_FAIL(auto op, NewOverwriteUpdate());
  EXPECT_THAT(op->RemoveDataFile(file_a_), IsOk());
  const int64_t second_snapshot_id = op->GeneratedSnapshotId();
  ICEBERG_UNWRAP_OR_FAIL(auto manifests,
                         op->ApplyForTest(*table_->metadata(), first_snapshot));
  ICEBERG_UNWRAP_OR_FAIL(
      auto second_snapshot,
      MakeSyntheticSnapshot(DataOperation::kOverwrite, second_snapshot_id,
                            first_snapshot->snapshot_id,
                            first_snapshot->sequence_number + 1, manifests));

  auto metadata = std::make_shared<TableMetadata>(*table_->metadata());
  metadata->snapshots.push_back(second_snapshot);
  metadata->current_snapshot_id = second_snapshot->snapshot_id;
  metadata->last_sequence_number = second_snapshot->sequence_number;

  EXPECT_THAT(TestMergeAppend::ValidateDeletedDataFilesForTest(
                  *metadata, first_snapshot->snapshot_id, Expressions::AlwaysTrue(),
                  second_snapshot, file_io_),
              IsError(ErrorKind::kValidationFailed));
}

TEST_F(MergingSnapshotUpdateTest,
       ValidateDeletedDataFilesWithPartitionSetDetectsConflict) {
  CommitFileA();
  ICEBERG_UNWRAP_OR_FAIL(auto first_snapshot, table_->current_snapshot());

  ICEBERG_UNWRAP_OR_FAIL(auto op, NewOverwriteUpdate());
  EXPECT_THAT(op->RemoveDataFile(file_a_), IsOk());
  const int64_t second_snapshot_id = op->GeneratedSnapshotId();
  ICEBERG_UNWRAP_OR_FAIL(auto manifests,
                         op->ApplyForTest(*table_->metadata(), first_snapshot));
  ICEBERG_UNWRAP_OR_FAIL(
      auto second_snapshot,
      MakeSyntheticSnapshot(DataOperation::kOverwrite, second_snapshot_id,
                            first_snapshot->snapshot_id,
                            first_snapshot->sequence_number + 1, manifests));

  auto metadata = std::make_shared<TableMetadata>(*table_->metadata());
  metadata->snapshots.push_back(second_snapshot);
  metadata->current_snapshot_id = second_snapshot->snapshot_id;
  metadata->last_sequence_number = second_snapshot->sequence_number;

  PartitionSet partition_set;
  ASSERT_TRUE(partition_set.add(spec_->spec_id(), file_a_->partition));
  EXPECT_THAT(TestMergeAppend::ValidateDeletedDataFilesForTest(
                  *metadata, first_snapshot->snapshot_id, partition_set, second_snapshot,
                  file_io_),
              IsError(ErrorKind::kValidationFailed));
}

// -------------------------------------------------------------------------
// DataSpec multiple partition specs
// -------------------------------------------------------------------------

TEST_F(MergingSnapshotUpdateTest, DataSpecThrowsWithMultipleSpecs) {
  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
  EXPECT_THAT(op->AddFile(file_a_), IsOk());
  EXPECT_THAT(op->AddFile(file_b_), IsOk());
  EXPECT_THAT(op->DataSpec(), IsOk());
}

TEST_F(MergingSnapshotUpdateTest, DataSpecThrowsWhenEmpty) {
  ICEBERG_UNWRAP_OR_FAIL(auto op, NewMergeAppend());
  EXPECT_THAT(op->DataSpec(), IsError(ErrorKind::kInvalidArgument));
}

}  // namespace iceberg
