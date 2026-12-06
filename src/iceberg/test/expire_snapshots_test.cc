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

#include <format>
#include <functional>
#include <mutex>
#include <optional>
#include <ranges>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include <gmock/gmock.h>

#include "iceberg/avro/avro_register.h"
#include "iceberg/manifest/manifest_entry.h"
#include "iceberg/manifest/manifest_writer.h"
#include "iceberg/partition_field.h"
#include "iceberg/partition_spec.h"
#include "iceberg/schema.h"
#include "iceberg/snapshot.h"
#include "iceberg/statistics_file.h"
#include "iceberg/table_metadata.h"
#include "iceberg/table_properties.h"
#include "iceberg/test/executor.h"
#include "iceberg/test/matchers.h"
#include "iceberg/test/mock_catalog.h"
#include "iceberg/test/update_test_base.h"
#include "iceberg/transaction.h"
#include "iceberg/transform.h"
#include "iceberg/type.h"
#include "iceberg/update/fast_append.h"
#include "iceberg/update/set_snapshot.h"
#include "iceberg/update/update_partition_spec.h"

namespace iceberg {

class ExpireSnapshotsTest : public UpdateTestBase {};

/// Reports the given files as kNotFound, as some FileIO implementations do, and
/// fails to read the unreadable files with kIOError, as a storage outage would.
class NotFoundFileIO final : public FileIO {
 public:
  NotFoundFileIO(std::shared_ptr<FileIO> io, std::unordered_set<std::string> missing,
                 std::unordered_set<std::string> unreadable = {})
      : io_(std::move(io)),
        missing_(std::move(missing)),
        unreadable_(std::move(unreadable)) {}

  Result<std::unique_ptr<InputFile>> NewInputFile(std::string location) override {
    if (missing_.contains(location)) {
      return NotFound("File does not exist: {}", location);
    }
    return Wrap(io_->NewInputFile(std::move(location)));
  }
  Result<std::unique_ptr<InputFile>> NewInputFile(std::string location,
                                                  size_t length) override {
    if (missing_.contains(location)) {
      return NotFound("File does not exist: {}", location);
    }
    return Wrap(io_->NewInputFile(std::move(location), length));
  }
  Result<std::unique_ptr<OutputFile>> NewOutputFile(std::string location) override {
    return io_->NewOutputFile(std::move(location));
  }
  Result<std::string> ReadFile(const std::string& location,
                               std::optional<size_t> length) override {
    return io_->ReadFile(location, length);
  }
  Status WriteFile(const std::string& location, std::string_view content) override {
    return io_->WriteFile(location, content);
  }
  Status DeleteFile(const std::string& location) override {
    return io_->DeleteFile(location);
  }

 private:
  class UnreadableFile final : public InputFile {
   public:
    explicit UnreadableFile(std::unique_ptr<InputFile> file) : file_(std::move(file)) {}
    std::string_view location() const override { return file_->location(); }
    // Checking the size fails too, as in a storage outage, which does not show that
    // the file is missing.
    Result<int64_t> Size() const override {
      return IOError("Injected size failure: {}", file_->location());
    }
    Result<std::unique_ptr<SeekableInputStream>> Open() override {
      return IOError("Injected read failure: {}", file_->location());
    }

   private:
    std::unique_ptr<InputFile> file_;
  };

  Result<std::unique_ptr<InputFile>> Wrap(Result<std::unique_ptr<InputFile>> file) {
    if (!file.has_value() ||
        !unreadable_.contains(std::string(file.value()->location()))) {
      return file;
    }
    return std::make_unique<UnreadableFile>(std::move(file).value());
  }

  std::shared_ptr<FileIO> io_;
  std::unordered_set<std::string> missing_;
  std::unordered_set<std::string> unreadable_;
};

class ExpireSnapshotsCleanupTest : public UpdateTestBase {
 protected:
  static constexpr int64_t kExpiredSnapshotId = 3051729675574597004;
  static constexpr int64_t kCurrentSnapshotId = 3055729675574597004;
  static constexpr int64_t kExpiredSequenceNumber = 0;
  static constexpr int64_t kCurrentSequenceNumber = 1;

  void SetUp() override {
    UpdateTestBase::SetUp();
    avro::RegisterAll();
  }

  ManifestEntry MakeEntry(ManifestStatus status, int64_t snapshot_id,
                          int64_t sequence_number, std::shared_ptr<DataFile> file) const {
    return ManifestEntry{
        .status = status,
        .snapshot_id = snapshot_id,
        .sequence_number = sequence_number,
        .file_sequence_number = sequence_number,
        .data_file = std::move(file),
    };
  }

  std::shared_ptr<DataFile> MakeDataFile(const std::string& path) const {
    return std::make_shared<DataFile>(DataFile{
        .file_path = path,
        .file_format = FileFormatType::kParquet,
        .partition = PartitionValues({Literal::Long(1)}),
        .record_count = 1,
        .file_size_in_bytes = 10,
        .sort_order_id = 0,
    });
  }

  std::shared_ptr<DataFile> MakePositionDeleteFile(const std::string& path) const {
    return std::make_shared<DataFile>(DataFile{
        .content = DataFile::Content::kPositionDeletes,
        .file_path = path,
        .file_format = FileFormatType::kParquet,
        .partition = PartitionValues({Literal::Long(1)}),
        .record_count = 1,
        .file_size_in_bytes = 10,
    });
  }

  std::shared_ptr<StatisticsFile> MakeStatisticsFile(int64_t snapshot_id,
                                                     const std::string& path) const {
    auto statistics_file = std::make_shared<StatisticsFile>();
    statistics_file->snapshot_id = snapshot_id;
    statistics_file->path = path;
    statistics_file->file_size_in_bytes = 10;
    statistics_file->file_footer_size_in_bytes = 2;
    return statistics_file;
  }

  std::shared_ptr<PartitionStatisticsFile> MakePartitionStatisticsFile(
      int64_t snapshot_id, const std::string& path) const {
    auto statistics_file = std::make_shared<PartitionStatisticsFile>();
    statistics_file->snapshot_id = snapshot_id;
    statistics_file->path = path;
    statistics_file->file_size_in_bytes = 10;
    return statistics_file;
  }

  std::shared_ptr<Schema> CurrentSchema() {
    auto metadata = ReloadMetadata();
    auto schema_result = metadata->Schema();
    EXPECT_THAT(schema_result, IsOk());
    return schema_result.value();
  }

  std::shared_ptr<PartitionSpec> DefaultSpec() {
    auto metadata = ReloadMetadata();
    auto spec_result = metadata->PartitionSpecById(metadata->default_spec_id);
    EXPECT_THAT(spec_result, IsOk());
    return spec_result.value();
  }

  int8_t FormatVersion() { return ReloadMetadata()->format_version; }

  ManifestFile WriteDataManifest(const std::string& path, int64_t snapshot_id,
                                 std::vector<ManifestEntry> entries) {
    auto writer_result = ManifestWriter::MakeWriter(
        FormatVersion(), snapshot_id, path, file_io_, DefaultSpec(), CurrentSchema(),
        ManifestContent::kData, /*first_row_id=*/std::nullopt);
    EXPECT_THAT(writer_result, IsOk());
    auto writer = std::move(writer_result.value());

    for (const auto& entry : entries) {
      EXPECT_THAT(writer->WriteEntry(entry), IsOk());
    }

    EXPECT_THAT(writer->Close(), IsOk());
    auto manifest_result = writer->ToManifestFile();
    EXPECT_THAT(manifest_result, IsOk());
    return manifest_result.value();
  }

  ManifestFile AssignManifestSequenceNumber(ManifestFile manifest,
                                            int64_t sequence_number) const {
    manifest.sequence_number = sequence_number;
    manifest.min_sequence_number = sequence_number;
    return manifest;
  }

  ManifestFile WriteDeleteManifest(const std::string& path, int64_t snapshot_id,
                                   std::vector<ManifestEntry> entries) {
    auto writer_result = ManifestWriter::MakeWriter(
        FormatVersion(), snapshot_id, path, file_io_, DefaultSpec(), CurrentSchema(),
        ManifestContent::kDeletes, /*first_row_id=*/std::nullopt);
    EXPECT_THAT(writer_result, IsOk());
    auto writer = std::move(writer_result.value());

    for (const auto& entry : entries) {
      EXPECT_THAT(writer->WriteEntry(entry), IsOk());
    }

    EXPECT_THAT(writer->Close(), IsOk());
    auto manifest_result = writer->ToManifestFile();
    EXPECT_THAT(manifest_result, IsOk());
    return manifest_result.value();
  }

  std::string WriteManifestList(const std::string& path, int64_t snapshot_id,
                                int64_t parent_snapshot_id, int64_t sequence_number,
                                const std::vector<ManifestFile>& manifests) {
    auto writer_result = ManifestListWriter::MakeWriter(
        FormatVersion(), snapshot_id, parent_snapshot_id, path, file_io_,
        /*sequence_number=*/std::optional<int64_t>(sequence_number),
        /*first_row_id=*/std::nullopt);
    EXPECT_THAT(writer_result, IsOk());
    auto writer = std::move(writer_result.value());
    EXPECT_THAT(writer->AddAll(manifests), IsOk());
    EXPECT_THAT(writer->Close(), IsOk());
    return path;
  }

  void RewriteTableWithManifestLists(const std::string& expired_manifest_list,
                                     const std::string& current_manifest_list) {
    auto metadata = ReloadMetadata();
    ASSERT_EQ(metadata->snapshots.size(), 2);
    metadata->snapshots.at(0)->manifest_list = expired_manifest_list;
    metadata->snapshots.at(1)->manifest_list = current_manifest_list;

    RewriteTable(std::move(metadata));
  }

  void RewriteTable(std::shared_ptr<TableMetadata> metadata) {
    ASSERT_NE(metadata, nullptr);

    const auto metadata_location =
        table_location_ + "/metadata/00002-custom.metadata.json";
    ASSERT_THAT(catalog_->DropTable(table_ident_, /*purge=*/false), IsOk());
    ASSERT_THAT(TableMetadataUtil::Write(*file_io_, metadata_location, *metadata),
                IsOk());
    ICEBERG_UNWRAP_OR_FAIL(table_,
                           catalog_->RegisterTable(table_ident_, metadata_location));
  }

  void RewriteTableWithManifestListsAndStatistics(
      const std::string& expired_manifest_list, const std::string& current_manifest_list,
      std::vector<std::shared_ptr<StatisticsFile>> statistics,
      std::vector<std::shared_ptr<PartitionStatisticsFile>> partition_statistics) {
    auto metadata = ReloadMetadata();
    ASSERT_EQ(metadata->snapshots.size(), 2);
    metadata->snapshots.at(0)->manifest_list = expired_manifest_list;
    metadata->snapshots.at(1)->manifest_list = current_manifest_list;
    metadata->statistics = std::move(statistics);
    metadata->partition_statistics = std::move(partition_statistics);

    RewriteTable(std::move(metadata));
  }
};

TEST_F(ExpireSnapshotsTest, DefaultExpireByAge) {
  ICEBERG_UNWRAP_OR_FAIL(auto update, table_->NewExpireSnapshots());
  ICEBERG_UNWRAP_OR_FAIL(auto result, update->Apply());
  EXPECT_EQ(result.snapshot_ids_to_remove.size(), 1);
  EXPECT_EQ(result.snapshot_ids_to_remove.at(0), 3051729675574597004);
}

TEST_F(ExpireSnapshotsTest, KeepAll) {
  ICEBERG_UNWRAP_OR_FAIL(auto update, table_->NewExpireSnapshots());
  update->RetainLast(2);
  ICEBERG_UNWRAP_OR_FAIL(auto result, update->Apply());
  EXPECT_TRUE(result.snapshot_ids_to_remove.empty());
  EXPECT_TRUE(result.refs_to_remove.empty());
}

TEST_F(ExpireSnapshotsTest, ExpireById) {
  ICEBERG_UNWRAP_OR_FAIL(auto update, table_->NewExpireSnapshots());
  update->ExpireSnapshotId(3051729675574597004);
  ICEBERG_UNWRAP_OR_FAIL(auto result, update->Apply());
  EXPECT_EQ(result.snapshot_ids_to_remove.size(), 1);
  EXPECT_EQ(result.snapshot_ids_to_remove.at(0), 3051729675574597004);
}

TEST_F(ExpireSnapshotsTest, ExpireByIdOverridesRetainLast) {
  ICEBERG_UNWRAP_OR_FAIL(auto update, table_->NewExpireSnapshots());
  update->RetainLast(2);
  update->ExpireSnapshotId(3051729675574597004);

  ICEBERG_UNWRAP_OR_FAIL(auto result, update->Apply());
  EXPECT_THAT(result.snapshot_ids_to_remove, testing::ElementsAre(3051729675574597004));
}

TEST_F(ExpireSnapshotsTest, ExpireOlderThan) {
  struct TestCase {
    int64_t expire_older_than;
    size_t expected_num_expired;
  };
  const std::vector<TestCase> test_cases = {
      {.expire_older_than = 1515100955770 - 1, .expected_num_expired = 0},
      {.expire_older_than = 1515100955770 + 1, .expected_num_expired = 1}};
  for (const auto& test_case : test_cases) {
    ICEBERG_UNWRAP_OR_FAIL(auto update, table_->NewExpireSnapshots());
    update->ExpireOlderThan(test_case.expire_older_than);
    ICEBERG_UNWRAP_OR_FAIL(auto result, update->Apply());
    EXPECT_EQ(result.snapshot_ids_to_remove.size(), test_case.expected_num_expired);
  }
}

TEST_F(ExpireSnapshotsCleanupTest, RetainsUnreferencedSnapshotAtExpireThreshold) {
  const int64_t unreferenced_snapshot_id = 4055729675574597004;
  const int64_t expire_at_ms = 1515100955770;

  auto metadata = ReloadMetadata();
  metadata->snapshots.push_back(std::make_shared<Snapshot>(Snapshot{
      .snapshot_id = unreferenced_snapshot_id,
      .parent_snapshot_id = std::nullopt,
      .sequence_number = 2,
      .timestamp_ms = TimePointMsFromUnixMs(expire_at_ms),
      .manifest_list = table_location_ + "/metadata/unreferenced.avro",
      .summary = {{SnapshotSummaryFields::kOperation, "append"}},
      .schema_id = metadata->current_schema_id,
  }));
  RewriteTable(std::move(metadata));

  ICEBERG_UNWRAP_OR_FAIL(auto update, table_->NewExpireSnapshots());
  update->ExpireOlderThan(expire_at_ms);

  ICEBERG_UNWRAP_OR_FAIL(auto result, update->Apply());
  EXPECT_THAT(result.snapshot_ids_to_remove,
              testing::Not(testing::Contains(unreferenced_snapshot_id)));
}

TEST_F(ExpireSnapshotsTest, ApplyDoesNotDeleteBeforeCommit) {
  std::vector<std::string> deleted_files;
  ICEBERG_UNWRAP_OR_FAIL(auto txn, table_->NewTransaction());
  ICEBERG_UNWRAP_OR_FAIL(auto update, txn->NewExpireSnapshots());
  update->DeleteWith(
      [&deleted_files](const std::string& path) { deleted_files.push_back(path); });
  ICEBERG_UNWRAP_OR_FAIL(auto result, update->Apply());
  EXPECT_EQ(result.snapshot_ids_to_remove.size(), 1);
  EXPECT_THAT(txn->Abort(), IsOk());
  EXPECT_TRUE(deleted_files.empty());
}

TEST_F(ExpireSnapshotsTest, CleanupNoneSkipsDeletion) {
  std::vector<std::string> deleted_files;
  ICEBERG_UNWRAP_OR_FAIL(auto update, table_->NewExpireSnapshots());
  update->CleanupLevel(CleanupLevel::kNone);
  update->DeleteWith(
      [&deleted_files](const std::string& path) { deleted_files.push_back(path); });

  ICEBERG_UNWRAP_OR_FAIL(auto result, update->Apply());
  EXPECT_EQ(result.snapshot_ids_to_remove.size(), 1);

  // With kNone cleanup level, Commit should skip all file deletion
  auto commit_status = update->Commit();
  EXPECT_THAT(commit_status, IsOk());
  EXPECT_TRUE(deleted_files.empty());
}

TEST_F(ExpireSnapshotsTest, AbortSkipsExpirationDeletion) {
  std::vector<std::string> deleted_files;
  ICEBERG_UNWRAP_OR_FAIL(auto txn, table_->NewTransaction());
  ICEBERG_UNWRAP_OR_FAIL(auto update, txn->NewExpireSnapshots());
  update->DeleteWith(
      [&deleted_files](const std::string& path) { deleted_files.push_back(path); });
  EXPECT_THAT(update->Commit(), IsOk());
  EXPECT_THAT(txn->Abort(), IsOk());
  EXPECT_THAT(txn->Abort(), IsOk());
  EXPECT_TRUE(deleted_files.empty());
}

TEST_F(ExpireSnapshotsCleanupTest, CommitFailureSkipsExpirationDeletion) {
  const auto expired_list = table_location_ + "/metadata/expired-list.avro";
  const auto current_list = table_location_ + "/metadata/current-list.avro";
  WriteManifestList(expired_list, kExpiredSnapshotId, 0, kExpiredSequenceNumber, {});
  WriteManifestList(current_list, kCurrentSnapshotId, kExpiredSnapshotId,
                    kCurrentSequenceNumber, {});
  RewriteTableWithManifestLists(expired_list, current_list);

  auto mock = std::make_shared<::testing::NiceMock<MockCatalog>>();
  EXPECT_CALL(*mock, UpdateTable(::testing::_, ::testing::_, ::testing::_))
      .Times(1)
      .WillOnce(::testing::Return(CommitFailed("injected commit failure")));
  auto metadata = std::make_shared<TableMetadata>(*table_->metadata());
  metadata->properties.Set(TableProperties::kCommitNumRetries, 0);
  ICEBERG_UNWRAP_OR_FAIL(
      auto table,
      Table::Make(table_->name(), metadata, std::string(table_->metadata_file_location()),
                  file_io_, mock));
  ICEBERG_UNWRAP_OR_FAIL(auto txn, table->NewTransaction());
  ICEBERG_UNWRAP_OR_FAIL(auto update, txn->NewExpireSnapshots());
  std::vector<std::string> deleted_files;
  update->ExpireSnapshotId(kExpiredSnapshotId).DeleteWith([&](const std::string& path) {
    deleted_files.push_back(path);
  });
  ASSERT_THAT(update->Commit(), IsOk());
  EXPECT_FALSE(txn->current().SnapshotById(kExpiredSnapshotId).has_value());
  EXPECT_TRUE(deleted_files.empty());

  EXPECT_THAT(txn->Commit(),
              ::testing::AllOf(IsError(ErrorKind::kCommitFailed),
                               HasErrorMessage("injected commit failure")));
  EXPECT_EQ(txn->state(), TransactionState::kFailed);
  EXPECT_THAT(txn->Abort(), IsOk());
  EXPECT_TRUE(deleted_files.empty());
  EXPECT_TRUE(ReloadMetadata()->SnapshotById(kExpiredSnapshotId).has_value());
  EXPECT_THAT(file_io_->ReadFile(expired_list, std::nullopt), IsOk());
  EXPECT_THAT(file_io_->ReadFile(current_list, std::nullopt), IsOk());
}

TEST_F(ExpireSnapshotsCleanupTest, CommitStateUnknownPreservesExpiredFiles) {
  const auto data_path = table_location_ + "/data/unknown-expired.parquet";
  const auto manifest_path = table_location_ + "/metadata/unknown-expired.avro";
  const auto expired_list = table_location_ + "/metadata/unknown-expired-list.avro";
  const auto current_list = table_location_ + "/metadata/unknown-current-list.avro";
  ASSERT_THAT(file_io_->WriteFile(data_path, "data"), IsOk());
  auto data_file = MakeDataFile(data_path);
  data_file->partition_spec_id = DefaultSpec()->spec_id();
  auto manifest = WriteDataManifest(manifest_path, kExpiredSnapshotId,
                                    {MakeEntry(ManifestStatus::kAdded, kExpiredSnapshotId,
                                               kExpiredSequenceNumber, data_file)});
  WriteManifestList(expired_list, kExpiredSnapshotId, 0, kExpiredSequenceNumber,
                    {manifest});
  WriteManifestList(current_list, kCurrentSnapshotId, kExpiredSnapshotId,
                    kCurrentSequenceNumber, {});
  RewriteTableWithManifestLists(expired_list, current_list);

  auto mock = std::make_shared<::testing::NiceMock<MockCatalog>>();
  EXPECT_CALL(*mock, UpdateTable(::testing::_, ::testing::_, ::testing::_))
      .WillOnce(::testing::Return(CommitStateUnknown("unknown commit state")));
  ICEBERG_UNWRAP_OR_FAIL(
      auto table,
      Table::Make(table_->name(), table_->metadata(),
                  std::string(table_->metadata_file_location()), file_io_, mock));
  ICEBERG_UNWRAP_OR_FAIL(auto update, table->NewExpireSnapshots());
  std::vector<std::string> deleted_files;
  update->ExpireSnapshotId(kExpiredSnapshotId).DeleteWith([&](const std::string& path) {
    deleted_files.push_back(path);
    return file_io_->DeleteFile(path);
  });

  EXPECT_THAT(update->Commit(), IsError(ErrorKind::kCommitStateUnknown));
  EXPECT_TRUE(deleted_files.empty());
  EXPECT_TRUE(ReloadMetadata()->SnapshotById(kExpiredSnapshotId).has_value());
  for (const auto& path : {data_path, manifest_path, expired_list}) {
    EXPECT_THAT(file_io_->ReadFile(path, std::nullopt), IsOk());
  }
}

TEST_F(ExpireSnapshotsTest, CommitSkipsWhenNothingExpired) {
  std::vector<std::string> deleted_files;
  ICEBERG_UNWRAP_OR_FAIL(auto update, table_->NewExpireSnapshots());
  update->RetainLast(2);
  update->DeleteWith(
      [&deleted_files](const std::string& path) { deleted_files.push_back(path); });

  ICEBERG_UNWRAP_OR_FAIL(auto result, update->Apply());
  EXPECT_TRUE(result.snapshot_ids_to_remove.empty());

  // No snapshots expired, so Commit should not delete any files
  auto commit_status = update->Commit();
  EXPECT_THAT(commit_status, IsOk());
  EXPECT_TRUE(deleted_files.empty());
}

TEST_F(ExpireSnapshotsTest, CommitWithCleanupNone) {
  ICEBERG_UNWRAP_OR_FAIL(auto update, table_->NewExpireSnapshots());
  update->CleanupLevel(CleanupLevel::kNone);

  // Commit should succeed and skip cleanup
  EXPECT_THAT(update->Commit(), IsOk());

  // Verify snapshot was removed from metadata
  auto metadata = ReloadMetadata();
  EXPECT_EQ(metadata->snapshots.size(), 1);
  EXPECT_EQ(metadata->snapshots.at(0)->snapshot_id, 3055729675574597004);
}

class IgnoresExpiredManifestReadFailuresTest
    : public ExpireSnapshotsCleanupTest,
      public ::testing::WithParamInterface<bool> {};

// A missing expired manifest is skipped whether FileIO reports it as kIOError or
// kNotFound.
TEST_P(IgnoresExpiredManifestReadFailuresTest, IgnoresExpiredDeleteManifestReadFailures) {
  const bool not_found = GetParam();
  const auto expired_data_file_path = table_location_ + "/data/expired-data.parquet";
  const auto expired_delete_file_path = table_location_ + "/data/expired-delete.parquet";
  const auto expired_data_manifest_path = table_location_ + "/metadata/expired-data.avro";
  const auto expired_delete_manifest_path =
      table_location_ + "/metadata/expired-delete.avro";
  const auto missing_delete_manifest_path =
      table_location_ + "/metadata/missing-delete.avro";
  const auto expired_manifest_list_path =
      table_location_ + "/metadata/expired-manifest-list.avro";
  const auto current_manifest_list_path =
      table_location_ + "/metadata/current-manifest-list.avro";

  auto expired_data_manifest = WriteDataManifest(
      expired_data_manifest_path, kExpiredSnapshotId,
      {MakeEntry(ManifestStatus::kAdded, kExpiredSnapshotId, kExpiredSequenceNumber,
                 MakeDataFile(expired_data_file_path))});
  auto expired_delete_manifest = WriteDeleteManifest(
      expired_delete_manifest_path, kExpiredSnapshotId,
      {MakeEntry(ManifestStatus::kAdded, kExpiredSnapshotId, kExpiredSequenceNumber,
                 MakePositionDeleteFile(expired_delete_file_path))});
  expired_delete_manifest.manifest_path = missing_delete_manifest_path;
  WriteManifestList(expired_manifest_list_path, kExpiredSnapshotId,
                    /*parent_snapshot_id=*/0, kExpiredSequenceNumber,
                    {expired_data_manifest, expired_delete_manifest});
  WriteManifestList(current_manifest_list_path, kCurrentSnapshotId, kExpiredSnapshotId,
                    kCurrentSequenceNumber, {});
  RewriteTableWithManifestLists(expired_manifest_list_path, current_manifest_list_path);
  if (not_found) {
    auto io = std::make_shared<NotFoundFileIO>(
        file_io_, std::unordered_set<std::string>{missing_delete_manifest_path});
    ICEBERG_UNWRAP_OR_FAIL(catalog_,
                           InMemoryCatalog::Make("not_found", io, "/warehouse/", {}));
    ICEBERG_UNWRAP_OR_FAIL(
        table_, catalog_->RegisterTable(table_ident_,
                                        std::string(table_->metadata_file_location())));
  }

  std::vector<std::string> deleted_files;
  ICEBERG_UNWRAP_OR_FAIL(auto update, table_->NewExpireSnapshots());
  // Force the reachable path.
  update->ExpireSnapshotId(kExpiredSnapshotId);
  update->DeleteWith(
      [&deleted_files](const std::string& path) { deleted_files.push_back(path); });

  EXPECT_THAT(update->Commit(), IsOk());
  EXPECT_THAT(deleted_files, testing::UnorderedElementsAre(expired_data_file_path,
                                                           expired_data_manifest_path,
                                                           missing_delete_manifest_path,
                                                           expired_manifest_list_path));
}

INSTANTIATE_TEST_SUITE_P(MissingFileErrors, IgnoresExpiredManifestReadFailuresTest,
                         ::testing::Bool());

TEST_F(ExpireSnapshotsCleanupTest, PlanningFailuresPreserveExpiredFiles) {
  // An expired manifest that fails to decode, has an unknown partition spec or
  // exists but cannot be read, or a retained manifest that cannot be read, leaves
  // the files to delete unknown, so cleanup deletes nothing.
  for (std::string_view failure : {"corrupt", "no-spec", "unreadable", "missing"}) {
    const auto prefix = std::format("{}/{}-", table_location_, failure);
    const auto expired_manifest_path = prefix + "expired.avro";
    const auto expired_manifest_list_path = prefix + "expired-list.avro";
    const auto current_manifest_list_path = prefix + "current-list.avro";
    auto expired_manifest = WriteDataManifest(
        expired_manifest_path, kExpiredSnapshotId,
        {MakeEntry(ManifestStatus::kAdded, kExpiredSnapshotId, kExpiredSequenceNumber,
                   MakeDataFile(prefix + "expired.parquet"))});
    auto retained_manifest = WriteDataManifest(
        prefix + "retained.avro", kCurrentSnapshotId,
        {MakeEntry(ManifestStatus::kAdded, kCurrentSnapshotId, kCurrentSequenceNumber,
                   MakeDataFile(prefix + "retained.parquet"))});
    if (failure == "corrupt") {
      ASSERT_THAT(file_io_->WriteFile(expired_manifest_path, "Obj\x01 not avro"), IsOk());
    } else if (failure == "no-spec") {
      expired_manifest.partition_spec_id = 99;
    } else if (failure == "missing") {
      retained_manifest.manifest_path = prefix + "absent.avro";
    }
    WriteManifestList(expired_manifest_list_path, kExpiredSnapshotId,
                      /*parent_snapshot_id=*/0, kExpiredSequenceNumber,
                      {expired_manifest});
    WriteManifestList(current_manifest_list_path, kCurrentSnapshotId, kExpiredSnapshotId,
                      kCurrentSequenceNumber, {retained_manifest});
    RewriteTableWithManifestLists(expired_manifest_list_path, current_manifest_list_path);
    if (failure == "unreadable") {
      auto io = std::make_shared<NotFoundFileIO>(
          file_io_, std::unordered_set<std::string>{},
          std::unordered_set<std::string>{expired_manifest_path});
      ICEBERG_UNWRAP_OR_FAIL(catalog_,
                             InMemoryCatalog::Make("unreadable", io, "/warehouse/", {}));
      ICEBERG_UNWRAP_OR_FAIL(
          table_, catalog_->RegisterTable(table_ident_,
                                          std::string(table_->metadata_file_location())));
    }

    std::vector<std::string> deleted_files;
    ICEBERG_UNWRAP_OR_FAIL(auto update, table_->NewExpireSnapshots());
    update->ExpireSnapshotId(kExpiredSnapshotId);
    update->DeleteWith(
        [&deleted_files](const std::string& path) { deleted_files.push_back(path); });
    EXPECT_THAT(update->Commit(), IsOk());
    EXPECT_THAT(deleted_files, testing::IsEmpty()) << failure;
    RegisterTableFromResource(MetadataResource());
  }

  // The same holds for incremental cleanup when reading a manifest to scan throws
  // on a planning thread or returns an error, when a retained manifest list or a
  // retained manifest to scan is missing, or when an expired manifest list exists
  // but cannot be read.
  for (std::string_view failure :
       {"corrupt", "no-spec", "missing-list", "missing-scan", "unreadable-list"}) {
    const auto prefix = std::format("{}/{}-", table_location_, failure);
    const auto scan_manifest_path = prefix + "scan.avro";
    const auto expired_manifest_list_path = prefix + "scan-ml-1.avro";
    const auto current_manifest_list_path = prefix + "scan-ml-2.avro";
    auto scan_manifest = AssignManifestSequenceNumber(
        WriteDataManifest(
            scan_manifest_path, kExpiredSnapshotId,
            {MakeEntry(ManifestStatus::kDeleted, kExpiredSnapshotId,
                       kExpiredSequenceNumber, MakeDataFile(prefix + "scan.parquet"))}),
        kExpiredSequenceNumber);
    if (failure == "corrupt") {
      ASSERT_THAT(file_io_->WriteFile(scan_manifest_path, "Obj\x01 not avro"), IsOk());
    } else if (failure == "no-spec") {
      scan_manifest.partition_spec_id = 99;
    } else if (failure == "missing-scan") {
      scan_manifest.manifest_path = prefix + "absent-scan.avro";
    }
    WriteManifestList(expired_manifest_list_path, kExpiredSnapshotId,
                      /*parent_snapshot_id=*/0, kExpiredSequenceNumber, {scan_manifest});
    WriteManifestList(current_manifest_list_path, kCurrentSnapshotId, kExpiredSnapshotId,
                      kCurrentSequenceNumber, {scan_manifest});
    RewriteTableWithManifestLists(
        expired_manifest_list_path,
        failure == "missing-list" ? prefix + "absent.avro" : current_manifest_list_path);
    if (failure == "unreadable-list") {
      auto io = std::make_shared<NotFoundFileIO>(
          file_io_, std::unordered_set<std::string>{},
          std::unordered_set<std::string>{expired_manifest_list_path});
      ICEBERG_UNWRAP_OR_FAIL(catalog_,
                             InMemoryCatalog::Make("unreadable", io, "/warehouse/", {}));
      ICEBERG_UNWRAP_OR_FAIL(
          table_, catalog_->RegisterTable(table_ident_,
                                          std::string(table_->metadata_file_location())));
    }

    std::vector<std::string> deleted_files;
    test::ThreadExecutor plan_executor;
    ICEBERG_UNWRAP_OR_FAIL(auto update, table_->NewExpireSnapshots());
    update->PlanWith(plan_executor);
    update->DeleteWith(
        [&deleted_files](const std::string& path) { deleted_files.push_back(path); });
    EXPECT_THAT(update->Commit(), IsOk());
    EXPECT_FALSE(ReloadMetadata()->SnapshotById(kExpiredSnapshotId).has_value());
    EXPECT_THAT(deleted_files, testing::IsEmpty()) << failure;
    RegisterTableFromResource(MetadataResource());
  }
}

TEST_F(ExpireSnapshotsCleanupTest, IncrementalCleanupKeepsLiveFiles) {
  // Incremental cleanup reads only the file paths of manifests to scan, so partition
  // values that the reader cannot decode, such as fixed values, do not stop it. A
  // path that was deleted by an expired snapshot but is live again in a retained one
  // is kept.
  auto metadata = ReloadMetadata();
  ICEBERG_UNWRAP_OR_FAIL(auto current_schema, metadata->Schema());
  auto fields = current_schema->fields() | std::ranges::to<std::vector<SchemaField>>();
  fields.push_back(SchemaField::MakeOptional(4, "f", fixed(4)));
  auto schema = std::make_shared<Schema>(std::move(fields), /*schema_id=*/2);
  ICEBERG_UNWRAP_OR_FAIL(
      auto spec,
      PartitionSpec::Make(*schema, /*spec_id=*/1,
                          {PartitionField(4, 1001, "f", Transform::Identity())},
                          /*allow_missing_fields=*/false));
  metadata->schemas.push_back(schema);
  metadata->current_schema_id = schema->schema_id();
  metadata->last_column_id = 4;
  metadata->partition_specs.push_back(std::move(spec));
  metadata->default_spec_id = 1;
  metadata->last_partition_id = 1001;
  RewriteTable(metadata);

  const auto gone_path = table_location_ + "/data/gone.parquet";
  const auto readded_path = table_location_ + "/data/readded.parquet";
  const auto expired_list = table_location_ + "/metadata/live-ml-1.avro";
  const auto current_list = table_location_ + "/metadata/live-ml-2.avro";
  auto make_file = [&](const std::string& path) {
    auto file = MakeDataFile(path);
    file->partition = PartitionValues({Literal::Fixed({1, 2, 3, 4})});
    return file;
  };
  auto deleted_manifest = AssignManifestSequenceNumber(
      WriteDataManifest(table_location_ + "/metadata/deleted.avro", kExpiredSnapshotId,
                        {MakeEntry(ManifestStatus::kDeleted, kExpiredSnapshotId,
                                   kExpiredSequenceNumber, make_file(gone_path)),
                         MakeEntry(ManifestStatus::kDeleted, kExpiredSnapshotId,
                                   kExpiredSequenceNumber, make_file(readded_path))}),
      kExpiredSequenceNumber);
  auto readded_manifest = AssignManifestSequenceNumber(
      WriteDataManifest(table_location_ + "/metadata/readded.avro", kCurrentSnapshotId,
                        {MakeEntry(ManifestStatus::kAdded, kCurrentSnapshotId,
                                   kCurrentSequenceNumber, make_file(readded_path))}),
      kCurrentSequenceNumber);
  WriteManifestList(expired_list, kExpiredSnapshotId, 0, kExpiredSequenceNumber,
                    {deleted_manifest});
  // A retained manifest without added or existing entries is not read, even if it
  // could not be.
  ManifestFile no_live = deleted_manifest;
  no_live.manifest_path = table_location_ + "/metadata/no-live.avro";
  no_live.added_snapshot_id = kCurrentSnapshotId;
  no_live.added_files_count = 0;
  no_live.existing_files_count = 0;
  WriteManifestList(current_list, kCurrentSnapshotId, kExpiredSnapshotId,
                    kCurrentSequenceNumber,
                    {deleted_manifest, readded_manifest, no_live});
  RewriteTableWithManifestLists(expired_list, current_list);

  std::vector<std::string> deleted_files;
  ICEBERG_UNWRAP_OR_FAIL(auto update, table_->NewExpireSnapshots());
  update->DeleteWith(
      [&deleted_files](const std::string& path) { deleted_files.push_back(path); });
  EXPECT_THAT(update->Commit(), IsOk());
  EXPECT_THAT(deleted_files, testing::UnorderedElementsAre(gone_path, expired_list));
}

TEST_F(ExpireSnapshotsCleanupTest, IncrementalCleanupStopsWhenAllCandidatesLive) {
  // Once every candidate is live in a retained manifest, a retained manifest that
  // cannot be read does not matter, whichever is read first, and the expired
  // manifest list is deleted.
  const auto readded_path = table_location_ + "/data/readded.parquet";
  const auto expired_list = table_location_ + "/metadata/stop-ml-1.avro";
  const auto current_list = table_location_ + "/metadata/stop-ml-2.avro";
  auto deleted_manifest = AssignManifestSequenceNumber(
      WriteDataManifest(table_location_ + "/metadata/stop-deleted.avro",
                        kExpiredSnapshotId,
                        {MakeEntry(ManifestStatus::kDeleted, kExpiredSnapshotId,
                                   kExpiredSequenceNumber, MakeDataFile(readded_path))}),
      kExpiredSequenceNumber);
  auto readded_manifest = AssignManifestSequenceNumber(
      WriteDataManifest(table_location_ + "/metadata/stop-readded.avro",
                        kCurrentSnapshotId,
                        {MakeEntry(ManifestStatus::kAdded, kCurrentSnapshotId,
                                   kCurrentSequenceNumber, MakeDataFile(readded_path))}),
      kCurrentSequenceNumber);
  // Without an executor, manifests are read in path order, so these are first: one
  // that is missing, and one that fails to decode.
  ManifestFile absent = readded_manifest;
  absent.manifest_path = table_location_ + "/metadata/stop-a-absent.avro";
  ManifestFile corrupt = readded_manifest;
  corrupt.manifest_path = table_location_ + "/metadata/stop-b-corrupt.avro";
  ASSERT_THAT(file_io_->WriteFile(corrupt.manifest_path, "Obj\x01 not avro"), IsOk());
  WriteManifestList(expired_list, kExpiredSnapshotId, 0, kExpiredSequenceNumber,
                    {deleted_manifest});
  WriteManifestList(current_list, kCurrentSnapshotId, kExpiredSnapshotId,
                    kCurrentSequenceNumber,
                    {deleted_manifest, readded_manifest, absent, corrupt});
  RewriteTableWithManifestLists(expired_list, current_list);

  std::vector<std::string> deleted_files;
  ICEBERG_UNWRAP_OR_FAIL(auto update, table_->NewExpireSnapshots());
  update->DeleteWith(
      [&deleted_files](const std::string& path) { deleted_files.push_back(path); });
  EXPECT_THAT(update->Commit(), IsOk());
  EXPECT_THAT(deleted_files, testing::UnorderedElementsAre(expired_list));
}

TEST_F(ExpireSnapshotsCleanupTest, RetainedManifestsUseCommittedSpecs) {
  // A transaction adds a partition spec after expiring, and a retained manifest
  // uses it. Reading the retained manifest needs the committed metadata.
  const auto expired_data_path = table_location_ + "/data/expired.parquet";
  const auto expired_manifest_path = table_location_ + "/metadata/expired.avro";
  const auto expired_list = table_location_ + "/metadata/expired-list.avro";
  const auto current_list = table_location_ + "/metadata/current-list.avro";
  auto expired_manifest = WriteDataManifest(
      expired_manifest_path, kExpiredSnapshotId,
      {MakeEntry(ManifestStatus::kAdded, kExpiredSnapshotId, kExpiredSequenceNumber,
                 MakeDataFile(expired_data_path))});
  WriteManifestList(expired_list, kExpiredSnapshotId, 0, kExpiredSequenceNumber,
                    {expired_manifest});
  WriteManifestList(current_list, kCurrentSnapshotId, kExpiredSnapshotId,
                    kCurrentSequenceNumber, {});
  RewriteTableWithManifestLists(expired_list, current_list);

  ICEBERG_UNWRAP_OR_FAIL(auto txn, table_->NewTransaction());
  ICEBERG_UNWRAP_OR_FAIL(auto expire, txn->NewExpireSnapshots());
  expire->ExpireSnapshotId(kExpiredSnapshotId);
  std::vector<std::string> deleted_files;
  expire->DeleteWith(
      [&deleted_files](const std::string& path) { deleted_files.push_back(path); });
  ASSERT_THAT(expire->Commit(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto update_spec, txn->NewUpdatePartitionSpec());
  update_spec->AddField("y");
  ASSERT_THAT(update_spec->Commit(), IsOk());
  auto new_spec_file = MakeDataFile(table_location_ + "/data/new-spec.parquet");
  new_spec_file->partition = PartitionValues({Literal::Long(1), Literal::Long(2)});
  new_spec_file->partition_spec_id = 1;
  ICEBERG_UNWRAP_OR_FAIL(auto append, txn->NewFastAppend());
  append->AppendFile(new_spec_file);
  ASSERT_THAT(append->Commit(), IsOk());
  ASSERT_THAT(txn->Commit(), IsOk());
  ASSERT_EQ(ReloadMetadata()->default_spec_id, 1);

  EXPECT_THAT(deleted_files, testing::UnorderedElementsAre(
                                 expired_data_path, expired_manifest_path, expired_list));
}

TEST_F(ExpireSnapshotsCleanupTest, DeletesExpiredFiles) {
  const auto expired_data_file_path = table_location_ + "/data/expired-data.parquet";
  const auto expired_delete_file_path = table_location_ + "/data/expired-delete.parquet";
  const auto expired_data_manifest_path = table_location_ + "/metadata/expired-data.avro";
  const auto expired_delete_manifest_path =
      table_location_ + "/metadata/expired-delete.avro";
  const auto expired_manifest_list_path =
      table_location_ + "/metadata/expired-manifest-list.avro";
  const auto current_manifest_list_path =
      table_location_ + "/metadata/current-manifest-list.avro";

  auto expired_data_manifest = WriteDataManifest(
      expired_data_manifest_path, kExpiredSnapshotId,
      {MakeEntry(ManifestStatus::kAdded, kExpiredSnapshotId, kExpiredSequenceNumber,
                 MakeDataFile(expired_data_file_path))});
  auto expired_delete_manifest = WriteDeleteManifest(
      expired_delete_manifest_path, kExpiredSnapshotId,
      {MakeEntry(ManifestStatus::kAdded, kExpiredSnapshotId, kExpiredSequenceNumber,
                 MakePositionDeleteFile(expired_delete_file_path))});
  WriteManifestList(expired_manifest_list_path, kExpiredSnapshotId,
                    /*parent_snapshot_id=*/0, kExpiredSequenceNumber,
                    {expired_data_manifest, expired_delete_manifest});
  WriteManifestList(current_manifest_list_path, kCurrentSnapshotId, kExpiredSnapshotId,
                    kCurrentSequenceNumber, {});
  RewriteTableWithManifestLists(expired_manifest_list_path, current_manifest_list_path);

  std::vector<std::string> deleted_files;
  ICEBERG_UNWRAP_OR_FAIL(auto update, table_->NewExpireSnapshots());
  update->ExpireSnapshotId(kExpiredSnapshotId);
  update->DeleteWith(
      [&deleted_files](const std::string& path) { deleted_files.push_back(path); });

  EXPECT_THAT(update->Commit(), IsOk());
  EXPECT_THAT(deleted_files, testing::UnorderedElementsAre(
                                 expired_data_file_path, expired_delete_file_path,
                                 expired_data_manifest_path, expired_delete_manifest_path,
                                 expired_manifest_list_path));
}

TEST_F(ExpireSnapshotsCleanupTest, ExecutorDispatchesDeletesConcurrently) {
  const auto expired_data_file_path = table_location_ + "/data/expired-data.parquet";
  const auto expired_data_manifest_path = table_location_ + "/metadata/expired-data.avro";
  const auto expired_manifest_list_path =
      table_location_ + "/metadata/expired-manifest-list.avro";
  const auto current_manifest_list_path =
      table_location_ + "/metadata/current-manifest-list.avro";

  auto expired_data_manifest = WriteDataManifest(
      expired_data_manifest_path, kExpiredSnapshotId,
      {MakeEntry(ManifestStatus::kAdded, kExpiredSnapshotId, kExpiredSequenceNumber,
                 MakeDataFile(expired_data_file_path))});
  WriteManifestList(expired_manifest_list_path, kExpiredSnapshotId,
                    /*parent_snapshot_id=*/0, kExpiredSequenceNumber,
                    {expired_data_manifest});
  WriteManifestList(current_manifest_list_path, kCurrentSnapshotId, kExpiredSnapshotId,
                    kCurrentSequenceNumber, {});
  RewriteTableWithManifestLists(expired_manifest_list_path, current_manifest_list_path);

  test::ThreadExecutor executor;
  std::mutex deleted_files_mu;
  std::vector<std::string> deleted_files;

  ICEBERG_UNWRAP_OR_FAIL(auto update, table_->NewExpireSnapshots());
  update->ExpireSnapshotId(kExpiredSnapshotId);
  update->ExecuteDeleteWith(executor);
  update->DeleteWith([&deleted_files, &deleted_files_mu](const std::string& path) {
    std::lock_guard<std::mutex> lock(deleted_files_mu);
    deleted_files.push_back(path);
  });

  EXPECT_THAT(update->Commit(), IsOk());
  EXPECT_THAT(deleted_files, testing::UnorderedElementsAre(expired_data_file_path,
                                                           expired_data_manifest_path,
                                                           expired_manifest_list_path));
  EXPECT_EQ(executor.submit_count(), 3);
}

TEST_F(ExpireSnapshotsCleanupTest, ExecuteDeleteWithWithoutDeleteWithDoesNotUseExecutor) {
  const auto expired_data_file_path = table_location_ + "/data/expired-data.parquet";
  const auto expired_data_manifest_path = table_location_ + "/metadata/expired-data.avro";
  const auto expired_manifest_list_path =
      table_location_ + "/metadata/expired-manifest-list.avro";
  const auto current_manifest_list_path =
      table_location_ + "/metadata/current-manifest-list.avro";

  auto expired_data_manifest = WriteDataManifest(
      expired_data_manifest_path, kExpiredSnapshotId,
      {MakeEntry(ManifestStatus::kAdded, kExpiredSnapshotId, kExpiredSequenceNumber,
                 MakeDataFile(expired_data_file_path))});
  WriteManifestList(expired_manifest_list_path, kExpiredSnapshotId,
                    /*parent_snapshot_id=*/0, kExpiredSequenceNumber,
                    {expired_data_manifest});
  WriteManifestList(current_manifest_list_path, kCurrentSnapshotId, kExpiredSnapshotId,
                    kCurrentSequenceNumber, {});
  RewriteTableWithManifestLists(expired_manifest_list_path, current_manifest_list_path);

  test::ThreadExecutor executor(ServiceUnavailable("executor should be unused"));

  ICEBERG_UNWRAP_OR_FAIL(auto update, table_->NewExpireSnapshots());
  update->ExpireSnapshotId(kExpiredSnapshotId);
  update->ExecuteDeleteWith(executor);

  EXPECT_THAT(update->Commit(), IsOk());
  EXPECT_EQ(executor.submit_count(), 0);
}

TEST_F(ExpireSnapshotsCleanupTest, PlanWithUsesIncrementalCleanup) {
  const auto deleted_data_file_path =
      table_location_ + "/data/deleted-by-expired.parquet";
  const auto delete_manifest_path =
      table_location_ + "/metadata/expired-delete-entry.avro";
  const auto expired_manifest_list_path =
      table_location_ + "/metadata/expired-deleted-entry-ml.avro";
  const auto current_manifest_list_path =
      table_location_ + "/metadata/current-deleted-entry-ml.avro";

  auto delete_manifest = WriteDataManifest(
      delete_manifest_path, kExpiredSnapshotId,
      {MakeEntry(ManifestStatus::kDeleted, kExpiredSnapshotId, kExpiredSequenceNumber,
                 MakeDataFile(deleted_data_file_path))});
  delete_manifest =
      AssignManifestSequenceNumber(std::move(delete_manifest), kExpiredSequenceNumber);
  WriteManifestList(expired_manifest_list_path, kExpiredSnapshotId,
                    /*parent_snapshot_id=*/0, kExpiredSequenceNumber, {delete_manifest});
  WriteManifestList(current_manifest_list_path, kCurrentSnapshotId, kExpiredSnapshotId,
                    kCurrentSequenceNumber, {delete_manifest});
  RewriteTableWithManifestLists(expired_manifest_list_path, current_manifest_list_path);

  test::ThreadExecutor plan_executor;
  test::ThreadExecutor delete_executor(
      ServiceUnavailable("delete executor should be unused"));

  ICEBERG_UNWRAP_OR_FAIL(auto update, table_->NewExpireSnapshots());
  update->PlanWith(plan_executor);
  update->ExecuteDeleteWith(delete_executor);

  EXPECT_THAT(update->Commit(), IsOk());
  EXPECT_GT(plan_executor.submit_count(), 0);
  EXPECT_EQ(delete_executor.submit_count(), 0);
}

TEST_F(ExpireSnapshotsCleanupTest, PlanWithUsesReachableCleanup) {
  const auto expired_data_file_path = table_location_ + "/data/expired-data.parquet";
  const auto expired_data_manifest_path = table_location_ + "/metadata/expired-data.avro";
  const auto expired_manifest_list_path =
      table_location_ + "/metadata/expired-manifest-list.avro";
  const auto current_manifest_list_path =
      table_location_ + "/metadata/current-manifest-list.avro";

  auto expired_data_manifest = WriteDataManifest(
      expired_data_manifest_path, kExpiredSnapshotId,
      {MakeEntry(ManifestStatus::kAdded, kExpiredSnapshotId, kExpiredSequenceNumber,
                 MakeDataFile(expired_data_file_path))});
  WriteManifestList(expired_manifest_list_path, kExpiredSnapshotId,
                    /*parent_snapshot_id=*/0, kExpiredSequenceNumber,
                    {expired_data_manifest});
  WriteManifestList(current_manifest_list_path, kCurrentSnapshotId, kExpiredSnapshotId,
                    kCurrentSequenceNumber, {});
  RewriteTableWithManifestLists(expired_manifest_list_path, current_manifest_list_path);

  test::ThreadExecutor plan_executor;
  test::ThreadExecutor delete_executor(
      ServiceUnavailable("delete executor should be unused"));

  ICEBERG_UNWRAP_OR_FAIL(auto update, table_->NewExpireSnapshots());
  update->ExpireSnapshotId(kExpiredSnapshotId);
  update->PlanWith(plan_executor);
  update->ExecuteDeleteWith(delete_executor);

  EXPECT_THAT(update->Commit(), IsOk());
  EXPECT_GT(plan_executor.submit_count(), 0);
  EXPECT_EQ(delete_executor.submit_count(), 0);
}

TEST_F(ExpireSnapshotsCleanupTest, DeleteWithRetriesTransientFailures) {
  const auto expired_data_file_path = table_location_ + "/data/expired-data.parquet";
  const auto expired_data_manifest_path = table_location_ + "/metadata/expired-data.avro";
  const auto expired_manifest_list_path =
      table_location_ + "/metadata/expired-manifest-list.avro";
  const auto current_manifest_list_path =
      table_location_ + "/metadata/current-manifest-list.avro";

  auto expired_data_manifest = WriteDataManifest(
      expired_data_manifest_path, kExpiredSnapshotId,
      {MakeEntry(ManifestStatus::kAdded, kExpiredSnapshotId, kExpiredSequenceNumber,
                 MakeDataFile(expired_data_file_path))});
  WriteManifestList(expired_manifest_list_path, kExpiredSnapshotId,
                    /*parent_snapshot_id=*/0, kExpiredSequenceNumber,
                    {expired_data_manifest});
  WriteManifestList(current_manifest_list_path, kCurrentSnapshotId, kExpiredSnapshotId,
                    kCurrentSequenceNumber, {});
  RewriteTableWithManifestLists(expired_manifest_list_path, current_manifest_list_path);

  std::unordered_map<std::string, int> attempts_by_path;
  std::vector<std::string> deleted_files;

  ICEBERG_UNWRAP_OR_FAIL(auto update, table_->NewExpireSnapshots());
  update->ExpireSnapshotId(kExpiredSnapshotId);
  update->DeleteWith([&attempts_by_path, &deleted_files](const std::string& path) {
    auto& attempts = attempts_by_path[path];
    ++attempts;
    if (attempts == 1) {
      throw std::runtime_error("transient delete failure");
    }
    deleted_files.push_back(path);
  });

  EXPECT_THAT(update->Commit(), IsOk());
  EXPECT_THAT(deleted_files, testing::UnorderedElementsAre(expired_data_file_path,
                                                           expired_data_manifest_path,
                                                           expired_manifest_list_path));
  EXPECT_EQ(attempts_by_path[expired_data_file_path], 2);
  EXPECT_EQ(attempts_by_path[expired_data_manifest_path], 2);
  EXPECT_EQ(attempts_by_path[expired_manifest_list_path], 2);
}

TEST_F(ExpireSnapshotsCleanupTest, MetadataOnlySkipsDataDeletion) {
  const auto expired_data_file_path = table_location_ + "/data/expired-data.parquet";
  const auto expired_delete_manifest_path =
      table_location_ + "/metadata/expired-delete.avro";
  const auto expired_data_manifest_path = table_location_ + "/metadata/expired-data.avro";
  const auto expired_manifest_list_path =
      table_location_ + "/metadata/expired-manifest-list.avro";
  const auto current_manifest_list_path =
      table_location_ + "/metadata/current-manifest-list.avro";

  auto expired_data_manifest = WriteDataManifest(
      expired_data_manifest_path, kExpiredSnapshotId,
      {MakeEntry(ManifestStatus::kAdded, kExpiredSnapshotId, kExpiredSequenceNumber,
                 MakeDataFile(expired_data_file_path))});
  auto expired_delete_manifest = WriteDeleteManifest(
      expired_delete_manifest_path, kExpiredSnapshotId,
      {MakeEntry(
          ManifestStatus::kAdded, kExpiredSnapshotId, kExpiredSequenceNumber,
          MakePositionDeleteFile(table_location_ + "/data/expired-delete.parquet"))});
  WriteManifestList(expired_manifest_list_path, kExpiredSnapshotId,
                    /*parent_snapshot_id=*/0, kExpiredSequenceNumber,
                    {expired_data_manifest, expired_delete_manifest});
  WriteManifestList(current_manifest_list_path, kCurrentSnapshotId, kExpiredSnapshotId,
                    kCurrentSequenceNumber, {});
  RewriteTableWithManifestLists(expired_manifest_list_path, current_manifest_list_path);

  std::vector<std::string> deleted_files;
  ICEBERG_UNWRAP_OR_FAIL(auto update, table_->NewExpireSnapshots());
  update->CleanupLevel(CleanupLevel::kMetadataOnly);
  update->DeleteWith(
      [&deleted_files](const std::string& path) { deleted_files.push_back(path); });

  EXPECT_THAT(update->Commit(), IsOk());
  EXPECT_THAT(deleted_files, testing::UnorderedElementsAre(expired_data_manifest_path,
                                                           expired_delete_manifest_path,
                                                           expired_manifest_list_path));
}

TEST_F(ExpireSnapshotsCleanupTest, RetainedDeleteManifestSkipsDataDeletion) {
  const auto expired_data_file_path = table_location_ + "/data/expired-data.parquet";
  const auto current_delete_file_path = table_location_ + "/data/current-delete.parquet";
  const auto expired_data_manifest_path = table_location_ + "/metadata/expired-data.avro";
  const auto current_delete_manifest_path =
      table_location_ + "/metadata/current-delete.avro";
  const auto expired_manifest_list_path =
      table_location_ + "/metadata/expired-manifest-list.avro";
  const auto current_manifest_list_path =
      table_location_ + "/metadata/current-manifest-list.avro";

  auto expired_data_manifest = WriteDataManifest(
      expired_data_manifest_path, kExpiredSnapshotId,
      {MakeEntry(ManifestStatus::kAdded, kExpiredSnapshotId, kExpiredSequenceNumber,
                 MakeDataFile(expired_data_file_path))});
  auto current_delete_manifest = WriteDeleteManifest(
      current_delete_manifest_path, kCurrentSnapshotId,
      {MakeEntry(ManifestStatus::kAdded, kCurrentSnapshotId, kCurrentSequenceNumber,
                 MakePositionDeleteFile(current_delete_file_path))});
  WriteManifestList(expired_manifest_list_path, kExpiredSnapshotId,
                    /*parent_snapshot_id=*/0, kExpiredSequenceNumber,
                    {expired_data_manifest});
  WriteManifestList(current_manifest_list_path, kCurrentSnapshotId, kExpiredSnapshotId,
                    kCurrentSequenceNumber, {current_delete_manifest});
  RewriteTableWithManifestLists(expired_manifest_list_path, current_manifest_list_path);

  std::vector<std::string> deleted_files;
  ICEBERG_UNWRAP_OR_FAIL(auto update, table_->NewExpireSnapshots());
  update->DeleteWith(
      [&deleted_files](const std::string& path) { deleted_files.push_back(path); });

  EXPECT_THAT(update->Commit(), IsOk());
  EXPECT_THAT(deleted_files, testing::UnorderedElementsAre(expired_data_manifest_path,
                                                           expired_manifest_list_path));
}

TEST_F(ExpireSnapshotsCleanupTest, DeletesExpiredStats) {
  const auto expired_manifest_list_path =
      table_location_ + "/metadata/expired-manifest-list.avro";
  const auto current_manifest_list_path =
      table_location_ + "/metadata/current-manifest-list.avro";
  const auto expired_statistics_path = table_location_ + "/metadata/stats-expired.puffin";

  WriteManifestList(expired_manifest_list_path, kExpiredSnapshotId,
                    /*parent_snapshot_id=*/0, kExpiredSequenceNumber, {});
  WriteManifestList(current_manifest_list_path, kCurrentSnapshotId, kExpiredSnapshotId,
                    kCurrentSequenceNumber, {});
  RewriteTableWithManifestListsAndStatistics(
      expired_manifest_list_path, current_manifest_list_path,
      {MakeStatisticsFile(kExpiredSnapshotId, expired_statistics_path)}, {});

  std::vector<std::string> deleted_files;
  ICEBERG_UNWRAP_OR_FAIL(auto update, table_->NewExpireSnapshots());
  update->DeleteWith(
      [&deleted_files](const std::string& path) { deleted_files.push_back(path); });

  EXPECT_THAT(update->Commit(), IsOk());
  EXPECT_THAT(deleted_files, testing::Contains(expired_statistics_path));
}

TEST_F(ExpireSnapshotsCleanupTest, KeepsReusedStats) {
  const auto expired_manifest_list_path =
      table_location_ + "/metadata/expired-manifest-list.avro";
  const auto current_manifest_list_path =
      table_location_ + "/metadata/current-manifest-list.avro";
  const auto reused_statistics_path = table_location_ + "/metadata/stats-reused.puffin";

  WriteManifestList(expired_manifest_list_path, kExpiredSnapshotId,
                    /*parent_snapshot_id=*/0, kExpiredSequenceNumber, {});
  WriteManifestList(current_manifest_list_path, kCurrentSnapshotId, kExpiredSnapshotId,
                    kCurrentSequenceNumber, {});
  RewriteTableWithManifestListsAndStatistics(
      expired_manifest_list_path, current_manifest_list_path,
      {MakeStatisticsFile(kExpiredSnapshotId, reused_statistics_path),
       MakeStatisticsFile(kCurrentSnapshotId, reused_statistics_path)},
      {});

  std::vector<std::string> deleted_files;
  ICEBERG_UNWRAP_OR_FAIL(auto update, table_->NewExpireSnapshots());
  update->DeleteWith(
      [&deleted_files](const std::string& path) { deleted_files.push_back(path); });

  EXPECT_THAT(update->Commit(), IsOk());
  EXPECT_THAT(deleted_files, testing::Not(testing::Contains(reused_statistics_path)));
}

TEST_F(ExpireSnapshotsCleanupTest, DeletesExpiredPartitionStats) {
  const auto expired_manifest_list_path =
      table_location_ + "/metadata/expired-manifest-list.avro";
  const auto current_manifest_list_path =
      table_location_ + "/metadata/current-manifest-list.avro";
  const auto expired_statistics_path =
      table_location_ + "/metadata/partition-stats-expired.parquet";

  WriteManifestList(expired_manifest_list_path, kExpiredSnapshotId,
                    /*parent_snapshot_id=*/0, kExpiredSequenceNumber, {});
  WriteManifestList(current_manifest_list_path, kCurrentSnapshotId, kExpiredSnapshotId,
                    kCurrentSequenceNumber, {});
  RewriteTableWithManifestListsAndStatistics(
      expired_manifest_list_path, current_manifest_list_path, {},
      {MakePartitionStatisticsFile(kExpiredSnapshotId, expired_statistics_path)});

  std::vector<std::string> deleted_files;
  ICEBERG_UNWRAP_OR_FAIL(auto update, table_->NewExpireSnapshots());
  update->DeleteWith(
      [&deleted_files](const std::string& path) { deleted_files.push_back(path); });

  EXPECT_THAT(update->Commit(), IsOk());
  EXPECT_THAT(deleted_files, testing::Contains(expired_statistics_path));
}

TEST_F(ExpireSnapshotsCleanupTest, KeepsReusedPartitionStats) {
  const auto expired_manifest_list_path =
      table_location_ + "/metadata/expired-manifest-list.avro";
  const auto current_manifest_list_path =
      table_location_ + "/metadata/current-manifest-list.avro";
  const auto reused_statistics_path =
      table_location_ + "/metadata/partition-stats-reused.parquet";

  WriteManifestList(expired_manifest_list_path, kExpiredSnapshotId,
                    /*parent_snapshot_id=*/0, kExpiredSequenceNumber, {});
  WriteManifestList(current_manifest_list_path, kCurrentSnapshotId, kExpiredSnapshotId,
                    kCurrentSequenceNumber, {});
  RewriteTableWithManifestListsAndStatistics(
      expired_manifest_list_path, current_manifest_list_path, {},
      {MakePartitionStatisticsFile(kExpiredSnapshotId, reused_statistics_path),
       MakePartitionStatisticsFile(kCurrentSnapshotId, reused_statistics_path)});

  std::vector<std::string> deleted_files;
  ICEBERG_UNWRAP_OR_FAIL(auto update, table_->NewExpireSnapshots());
  update->DeleteWith(
      [&deleted_files](const std::string& path) { deleted_files.push_back(path); });

  EXPECT_THAT(update->Commit(), IsOk());
  EXPECT_THAT(deleted_files, testing::Not(testing::Contains(reused_statistics_path)));
}

TEST_F(ExpireSnapshotsCleanupTest, IncrementalDispatchPreservesAncestorAddedFiles) {
  const auto expired_data_file_path = table_location_ + "/data/expired-data.parquet";
  const auto expired_data_manifest_path = table_location_ + "/metadata/expired-data.avro";
  const auto expired_manifest_list_path =
      table_location_ + "/metadata/expired-manifest-list.avro";
  const auto current_manifest_list_path =
      table_location_ + "/metadata/current-manifest-list.avro";

  auto expired_data_manifest = WriteDataManifest(
      expired_data_manifest_path, kExpiredSnapshotId,
      {MakeEntry(ManifestStatus::kAdded, kExpiredSnapshotId, kExpiredSequenceNumber,
                 MakeDataFile(expired_data_file_path))});
  WriteManifestList(expired_manifest_list_path, kExpiredSnapshotId,
                    /*parent_snapshot_id=*/0, kExpiredSequenceNumber,
                    {expired_data_manifest});
  WriteManifestList(current_manifest_list_path, kCurrentSnapshotId, kExpiredSnapshotId,
                    kCurrentSequenceNumber, {});
  RewriteTableWithManifestLists(expired_manifest_list_path, current_manifest_list_path);

  std::vector<std::string> deleted_files;
  ICEBERG_UNWRAP_OR_FAIL(auto update, table_->NewExpireSnapshots());
  update->DeleteWith(
      [&deleted_files](const std::string& path) { deleted_files.push_back(path); });

  EXPECT_THAT(update->Commit(), IsOk());
  EXPECT_THAT(deleted_files, testing::Contains(expired_data_manifest_path));
  EXPECT_THAT(deleted_files, testing::Contains(expired_manifest_list_path));
  EXPECT_THAT(deleted_files, testing::Not(testing::Contains(expired_data_file_path)));
}

TEST_F(ExpireSnapshotsCleanupTest, IncrementalDeletesExpiredDeletedEntries) {
  const auto deleted_data_file_path =
      table_location_ + "/data/deleted-by-expired.parquet";
  const auto delete_manifest_path =
      table_location_ + "/metadata/expired-delete-entry.avro";
  const auto expired_manifest_list_path =
      table_location_ + "/metadata/expired-deleted-entry-ml.avro";
  const auto current_manifest_list_path =
      table_location_ + "/metadata/current-deleted-entry-ml.avro";

  auto delete_manifest = WriteDataManifest(
      delete_manifest_path, kExpiredSnapshotId,
      {MakeEntry(ManifestStatus::kDeleted, kExpiredSnapshotId, kExpiredSequenceNumber,
                 MakeDataFile(deleted_data_file_path))});
  delete_manifest =
      AssignManifestSequenceNumber(std::move(delete_manifest), kExpiredSequenceNumber);
  WriteManifestList(expired_manifest_list_path, kExpiredSnapshotId,
                    /*parent_snapshot_id=*/0, kExpiredSequenceNumber, {delete_manifest});
  WriteManifestList(current_manifest_list_path, kCurrentSnapshotId, kExpiredSnapshotId,
                    kCurrentSequenceNumber, {delete_manifest});
  RewriteTableWithManifestLists(expired_manifest_list_path, current_manifest_list_path);

  std::vector<std::string> deleted_files;
  ICEBERG_UNWRAP_OR_FAIL(auto update, table_->NewExpireSnapshots());
  update->DeleteWith(
      [&deleted_files](const std::string& path) { deleted_files.push_back(path); });

  EXPECT_THAT(update->Commit(), IsOk());
  EXPECT_THAT(deleted_files, testing::Contains(deleted_data_file_path));
  EXPECT_THAT(deleted_files, testing::Contains(expired_manifest_list_path));
  EXPECT_THAT(deleted_files, testing::Not(testing::Contains(delete_manifest_path)));
}

TEST_F(ExpireSnapshotsCleanupTest, ReachableDispatchDeletesUnreachableData) {
  const auto expired_data_file_path = table_location_ + "/data/expired-data.parquet";
  const auto expired_data_manifest_path = table_location_ + "/metadata/expired-data.avro";
  const auto expired_manifest_list_path =
      table_location_ + "/metadata/expired-manifest-list.avro";
  const auto current_manifest_list_path =
      table_location_ + "/metadata/current-manifest-list.avro";

  auto expired_data_manifest = WriteDataManifest(
      expired_data_manifest_path, kExpiredSnapshotId,
      {MakeEntry(ManifestStatus::kAdded, kExpiredSnapshotId, kExpiredSequenceNumber,
                 MakeDataFile(expired_data_file_path))});
  WriteManifestList(expired_manifest_list_path, kExpiredSnapshotId,
                    /*parent_snapshot_id=*/0, kExpiredSequenceNumber,
                    {expired_data_manifest});
  WriteManifestList(current_manifest_list_path, kCurrentSnapshotId, kExpiredSnapshotId,
                    kCurrentSequenceNumber, {});
  RewriteTableWithManifestLists(expired_manifest_list_path, current_manifest_list_path);

  std::vector<std::string> deleted_files;
  ICEBERG_UNWRAP_OR_FAIL(auto update, table_->NewExpireSnapshots());
  update->ExpireSnapshotId(kExpiredSnapshotId);
  update->DeleteWith(
      [&deleted_files](const std::string& path) { deleted_files.push_back(path); });

  EXPECT_THAT(update->Commit(), IsOk());
  EXPECT_THAT(deleted_files, testing::UnorderedElementsAre(expired_data_file_path,
                                                           expired_data_manifest_path,
                                                           expired_manifest_list_path));
}

TEST_F(ExpireSnapshotsCleanupTest, IncrementalSkipsCherryPickedSnapshotCleanup) {
  const auto picked_data_file_path = table_location_ + "/data/picked-data.parquet";
  const auto picked_manifest_path = table_location_ + "/metadata/picked-data.avro";
  const auto expired_manifest_list_path =
      table_location_ + "/metadata/expired-picked-ml.avro";
  const auto current_manifest_list_path =
      table_location_ + "/metadata/current-picked-ml.avro";

  auto picked_manifest = WriteDataManifest(
      picked_manifest_path, kExpiredSnapshotId,
      {MakeEntry(ManifestStatus::kAdded, kExpiredSnapshotId, kExpiredSequenceNumber,
                 MakeDataFile(picked_data_file_path))});
  picked_manifest =
      AssignManifestSequenceNumber(std::move(picked_manifest), kExpiredSequenceNumber);
  WriteManifestList(expired_manifest_list_path, kExpiredSnapshotId,
                    /*parent_snapshot_id=*/0, kExpiredSequenceNumber, {picked_manifest});
  WriteManifestList(current_manifest_list_path, kCurrentSnapshotId, kExpiredSnapshotId,
                    kCurrentSequenceNumber, {picked_manifest});

  auto metadata = ReloadMetadata();
  ASSERT_EQ(metadata->snapshots.size(), 2);
  metadata->snapshots.at(0)->manifest_list = expired_manifest_list_path;
  metadata->snapshots.at(1)->manifest_list = current_manifest_list_path;
  metadata->snapshots.at(1)->summary[SnapshotSummaryFields::kSourceSnapshotId] =
      std::to_string(kExpiredSnapshotId);
  RewriteTable(std::move(metadata));

  std::vector<std::string> deleted_files;
  ICEBERG_UNWRAP_OR_FAIL(auto update, table_->NewExpireSnapshots());
  update->DeleteWith(
      [&deleted_files](const std::string& path) { deleted_files.push_back(path); });

  EXPECT_THAT(update->Commit(), IsOk());
  EXPECT_TRUE(deleted_files.empty());
  auto committed_metadata = ReloadMetadata();
  EXPECT_EQ(committed_metadata->snapshots.size(), 1);
  EXPECT_EQ(committed_metadata->snapshots.at(0)->snapshot_id, kCurrentSnapshotId);
}

TEST_F(ExpireSnapshotsCleanupTest, ReachableCleanupReadsExpiredSpecWithMissingSource) {
  const auto expired_data_file_path = table_location_ + "/data/expired-data.parquet";
  const auto expired_data_manifest_path = table_location_ + "/metadata/expired-data.avro";
  const auto expired_manifest_list_path =
      table_location_ + "/metadata/expired-manifest-list.avro";
  const auto current_manifest_list_path =
      table_location_ + "/metadata/current-manifest-list.avro";

  auto expired_data_manifest = WriteDataManifest(
      expired_data_manifest_path, kExpiredSnapshotId,
      {MakeEntry(ManifestStatus::kAdded, kExpiredSnapshotId, kExpiredSequenceNumber,
                 MakeDataFile(expired_data_file_path))});
  WriteManifestList(expired_manifest_list_path, kExpiredSnapshotId,
                    /*parent_snapshot_id=*/0, kExpiredSequenceNumber,
                    {expired_data_manifest});
  WriteManifestList(current_manifest_list_path, kCurrentSnapshotId, kExpiredSnapshotId,
                    kCurrentSequenceNumber, {});

  auto metadata = ReloadMetadata();
  ASSERT_EQ(metadata->snapshots.size(), 2);
  metadata->snapshots.at(0)->manifest_list = expired_manifest_list_path;
  metadata->snapshots.at(1)->manifest_list = current_manifest_list_path;
  ICEBERG_UNWRAP_OR_FAIL(auto retained_spec, PartitionSpec::Make(/*spec_id=*/1, {}));
  metadata->partition_specs.push_back(
      std::shared_ptr<PartitionSpec>(std::move(retained_spec)));
  metadata->default_spec_id = 1;
  ICEBERG_UNWRAP_OR_FAIL(
      auto retained_schema,
      Schema::Make(std::vector<SchemaField>{SchemaField::MakeRequired(2, "y", int64()),
                                            SchemaField::MakeRequired(3, "z", int64())},
                   /*schema_id=*/2, std::vector<int32_t>{}));
  metadata->schemas.push_back(std::shared_ptr<Schema>(std::move(retained_schema)));
  metadata->current_schema_id = 2;
  metadata->snapshots.at(1)->schema_id = 2;
  RewriteTable(std::move(metadata));

  std::vector<std::string> deleted_files;
  ICEBERG_UNWRAP_OR_FAIL(auto update, table_->NewExpireSnapshots());
  update->ExpireSnapshotId(kExpiredSnapshotId);
  update->CleanExpiredMetadata(true);
  update->DeleteWith(
      [&deleted_files](const std::string& path) { deleted_files.push_back(path); });

  EXPECT_THAT(update->Commit(), IsOk());
  EXPECT_THAT(deleted_files, testing::UnorderedElementsAre(expired_data_file_path,
                                                           expired_data_manifest_path,
                                                           expired_manifest_list_path));
}

TEST_F(ExpireSnapshotsCleanupTest, CommitIgnoresMalformedSourceSnapshotIdCleanup) {
  const auto expired_manifest_list_path =
      table_location_ + "/metadata/expired-malformed-ml.avro";
  const auto current_manifest_list_path =
      table_location_ + "/metadata/current-malformed-ml.avro";
  WriteManifestList(expired_manifest_list_path, kExpiredSnapshotId,
                    /*parent_snapshot_id=*/0, kExpiredSequenceNumber, {});
  WriteManifestList(current_manifest_list_path, kCurrentSnapshotId, kExpiredSnapshotId,
                    kCurrentSequenceNumber, {});

  auto metadata = ReloadMetadata();
  ASSERT_EQ(metadata->snapshots.size(), 2);
  metadata->snapshots.at(0)->manifest_list = expired_manifest_list_path;
  metadata->snapshots.at(1)->manifest_list = current_manifest_list_path;
  metadata->snapshots.at(1)->summary[SnapshotSummaryFields::kSourceSnapshotId] =
      "not-a-number";
  RewriteTable(std::move(metadata));

  std::vector<std::string> deleted_files;
  ICEBERG_UNWRAP_OR_FAIL(auto update, table_->NewExpireSnapshots());
  update->DeleteWith(
      [&deleted_files](const std::string& path) { deleted_files.push_back(path); });

  EXPECT_THAT(update->Commit(), IsOk());
  EXPECT_TRUE(deleted_files.empty());
  auto committed_metadata = ReloadMetadata();
  EXPECT_EQ(committed_metadata->snapshots.size(), 1);
  EXPECT_EQ(committed_metadata->snapshots.at(0)->snapshot_id, kCurrentSnapshotId);
}

class ExpirationLifecycleTest
    : public ExpireSnapshotsCleanupTest,
      public ::testing::WithParamInterface<std::tuple<CleanupLevel, bool, bool, bool>> {};

TEST_P(ExpirationLifecycleTest, LaterReferencesSuppressPhysicalDeletion) {
  auto [cleanup_level, custom_delete, reattach, retry] = GetParam();
  const auto data_path = table_location_ + "/data/reattached.parquet";
  const auto manifest_path = table_location_ + "/metadata/expired.avro";
  const auto expired_list = table_location_ + "/metadata/expired-list.avro";
  const auto current_list = table_location_ + "/metadata/current-list.avro";
  auto data_file = MakeDataFile(data_path);
  data_file->partition_spec_id = DefaultSpec()->spec_id();
  ASSERT_THAT(file_io_->WriteFile(data_path, "data"), IsOk());
  auto manifest = WriteDataManifest(manifest_path, kExpiredSnapshotId,
                                    {MakeEntry(ManifestStatus::kAdded, kExpiredSnapshotId,
                                               kExpiredSequenceNumber, data_file)});
  WriteManifestList(expired_list, kExpiredSnapshotId, 0, kExpiredSequenceNumber,
                    {manifest});
  WriteManifestList(current_list, kCurrentSnapshotId, kExpiredSnapshotId,
                    kCurrentSequenceNumber, {});
  RewriteTableWithManifestLists(expired_list, current_list);
  if (retry) {
    FailCommits(1);
  }
  ICEBERG_UNWRAP_OR_FAIL(auto txn, table_->NewTransaction());
  ICEBERG_UNWRAP_OR_FAIL(auto expire, txn->NewExpireSnapshots());
  expire->ExpireSnapshotId(kExpiredSnapshotId).CleanupLevel(cleanup_level);
  int deletes = 0;
  if (custom_delete) {
    expire->DeleteWith([&](const std::string& path) {
      ++deletes;
      std::ignore = file_io_->DeleteFile(path);
    });
  }
  ASSERT_THAT(expire->Commit(), IsOk());
  if (reattach) {
    // A later update reuses the expired data file, so final cleanup must preserve it.
    ICEBERG_UNWRAP_OR_FAIL(auto append, txn->NewFastAppend());
    append->AppendFile(data_file);
    ASSERT_THAT(append->Commit(), IsOk());
  } else {
    ICEBERG_UNWRAP_OR_FAIL(auto noop, txn->NewSetSnapshot());
    noop->SetCurrentSnapshot(kCurrentSnapshotId);
    ASSERT_THAT(noop->Commit(), IsOk());
  }
  ASSERT_THAT(txn->Commit(), IsOk());
  EXPECT_FALSE(ReloadMetadata()->SnapshotById(kExpiredSnapshotId).has_value());
  EXPECT_EQ(file_io_->ReadFile(data_path, std::nullopt).has_value(),
            reattach || cleanup_level == CleanupLevel::kMetadataOnly);
  EXPECT_FALSE(file_io_->ReadFile(manifest_path, std::nullopt).has_value());
  EXPECT_FALSE(file_io_->ReadFile(expired_list, std::nullopt).has_value());
  if (custom_delete) {
    EXPECT_GT(deletes, 0);
  }
  EXPECT_THAT(txn->Commit(), IsError(ErrorKind::kValidationFailed));
  EXPECT_THAT(txn->Abort(), IsError(ErrorKind::kValidationFailed));
}

INSTANTIATE_TEST_SUITE_P(
    CleanupPolicies, ExpirationLifecycleTest,
    ::testing::Combine(::testing::Values(CleanupLevel::kAll, CleanupLevel::kMetadataOnly),
                       ::testing::Bool(), ::testing::Bool(), ::testing::Bool()));

TEST_F(ExpireSnapshotsCleanupTest, RetryRecomputesExpirationAgainstRefreshedMetadata) {
  const auto expired_list = table_location_ + "/metadata/expire-before-retry.avro";
  const auto current_list = table_location_ + "/metadata/current-before-retry.avro";
  WriteManifestList(expired_list, kExpiredSnapshotId, 0, kExpiredSequenceNumber, {});
  WriteManifestList(current_list, kCurrentSnapshotId, kExpiredSnapshotId,
                    kCurrentSequenceNumber, {});
  RewriteTableWithManifestLists(expired_list, current_list);
  auto data_file = MakeDataFile(table_location_ + "/data/concurrent.parquet");
  data_file->partition_spec_id = DefaultSpec()->spec_id();
  FailCommits(1, [&](int attempt) {
    if (attempt == 0) {
      ICEBERG_UNWRAP_OR_FAIL(auto latest, catalog_->LoadTable(table_ident_));
      ICEBERG_UNWRAP_OR_FAIL(auto append, latest->NewFastAppend());
      append->AppendFile(data_file);
      ASSERT_THAT(append->Commit(), IsOk());
    }
  });
  ICEBERG_UNWRAP_OR_FAIL(auto expire, table_->NewExpireSnapshots());
  expire
      ->ExpireOlderThan(
          (CurrentTimePointMs() + std::chrono::hours(1)).time_since_epoch().count())
      .RetainLast(1);
  std::vector<std::string> deleted;
  expire->DeleteWith([&](const std::string& path) { deleted.push_back(path); });
  ICEBERG_UNWRAP_OR_FAIL(auto preview, expire->Apply());
  EXPECT_THAT(preview.snapshot_ids_to_remove, ::testing::ElementsAre(kExpiredSnapshotId));
  ASSERT_THAT(expire->Commit(), IsOk());
  auto metadata = ReloadMetadata();
  EXPECT_FALSE(metadata->SnapshotById(kExpiredSnapshotId).has_value());
  EXPECT_FALSE(metadata->SnapshotById(kCurrentSnapshotId).has_value());
  EXPECT_EQ(metadata->snapshots.size(), 1U);
  EXPECT_THAT(deleted, ::testing::Contains(expired_list));
  EXPECT_THAT(deleted, ::testing::Contains(current_list));
}

}  // namespace iceberg
