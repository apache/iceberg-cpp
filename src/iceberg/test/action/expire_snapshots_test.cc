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

#include <array>
#include <format>
#include <stdexcept>
#include <unordered_map>
#include <utility>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "iceberg/avro/avro_register.h"
#include "iceberg/constants.h"
#include "iceberg/manifest/manifest_entry.h"
#include "iceberg/manifest/manifest_writer.h"
#include "iceberg/partition_spec.h"
#include "iceberg/snapshot.h"
#include "iceberg/statistics_file.h"
#include "iceberg/test/matchers.h"
#include "iceberg/test/mock_catalog.h"
#include "iceberg/test/mock_io.h"
#include "iceberg/test/update_test_base.h"

namespace iceberg::action {
namespace {

using ::testing::_;
using ::testing::AllOf;
using ::testing::IsEmpty;
using ::testing::Return;
using ::testing::UnorderedElementsAre;

using Counts = std::array<int64_t, 6>;

Counts DeletedCounts(const ExpireSnapshotsResult& result) {
  return {result.deleted_data_files_count,
          result.deleted_equality_delete_files_count,
          result.deleted_position_delete_files_count,
          result.deleted_manifests_count,
          result.deleted_manifest_lists_count,
          result.deleted_statistics_files_count};
}

class TableExpireSnapshotsTest : public UpdateTestBase {
 protected:
  void SetUp() override {
    UpdateTestBase::SetUp();
    avro::RegisterAll();
  }

  std::string ListPath(int64_t snapshot_id) const {
    return std::format("{}/metadata/list-{}.avro", table_location_, snapshot_id);
  }

  std::string DataPath(std::string_view file_name) const {
    return std::format("{}/data/{}", table_location_, file_name);
  }

  void WriteTable(const TableMetadata& metadata) {
    const auto location =
        table_location_ + "/metadata/00002-expiration-test.metadata.json";
    ASSERT_THAT(catalog_->DropTable(table_ident_, /*purge=*/false), IsOk());
    ASSERT_THAT(TableMetadataUtil::Write(*file_io_, location, metadata), IsOk());
    ICEBERG_UNWRAP_OR_FAIL(table_, catalog_->RegisterTable(table_ident_, location));
  }

  void SetSnapshots(
      const std::vector<std::vector<ManifestFile>>& manifests_by_snapshot,
      std::optional<int64_t> branch_tip = std::nullopt,
      std::vector<std::shared_ptr<StatisticsFile>> statistics = {},
      std::vector<std::shared_ptr<PartitionStatisticsFile>> partition_stats = {},
      std::shared_ptr<PartitionSpec> extra_spec = nullptr) {
    auto metadata = ReloadMetadata();
    metadata->snapshots.clear();
    metadata->snapshot_log.clear();
    metadata->refs.clear();
    metadata->statistics = std::move(statistics);
    metadata->partition_statistics = std::move(partition_stats);
    metadata->properties.Set(TableProperties::kCommitNumRetries, 0);
    if (extra_spec) {
      metadata->partition_specs.push_back(std::move(extra_spec));
    }
    metadata->current_snapshot_id = kInvalidSnapshotId;

    for (const auto& manifests : manifests_by_snapshot) {
      const int64_t id = static_cast<int64_t>(metadata->snapshots.size()) + 1;
      const auto parent = id == 1 ? std::nullopt : std::optional<int64_t>(id - 1);
      const auto timestamp = TimePointMsFromUnixMs(id * 100);
      ICEBERG_UNWRAP_OR_FAIL(auto writer,
                             ManifestListWriter::MakeWriter(2, id, parent, ListPath(id),
                                                            file_io_, id, std::nullopt));
      ASSERT_THAT(writer->AddAll(manifests), IsOk());
      ASSERT_THAT(writer->Close(), IsOk());
      ICEBERG_UNWRAP_OR_FAIL(auto snapshot,
                             Snapshot::Make(id, id, parent, timestamp, "append", {},
                                            metadata->current_schema_id, ListPath(id)));
      metadata->snapshots.emplace_back(std::move(snapshot));
      metadata->snapshot_log.emplace_back(timestamp, id);
      metadata->current_snapshot_id = id;
    }
    if (!metadata->snapshots.empty()) {
      metadata->last_sequence_number = metadata->current_snapshot_id;
      ICEBERG_UNWRAP_OR_FAIL(auto main,
                             SnapshotRef::MakeBranch(metadata->current_snapshot_id));
      metadata->refs.emplace(SnapshotRef::kMainBranch, std::move(main));
    }
    if (branch_tip) {
      ICEBERG_UNWRAP_OR_FAIL(auto branch, SnapshotRef::MakeBranch(*branch_tip));
      metadata->refs.emplace("retained", std::move(branch));
    }
    WriteTable(*metadata);
  }

  ManifestEntry Entry(const std::string& path, ManifestStatus status, int64_t snapshot_id,
                      DataFile::Content content = DataFile::Content::kData,
                      bool partitioned = true) const {
    auto file = std::make_shared<DataFile>();
    file->file_path = path;
    file->content = content;
    file->file_size_in_bytes = 10;
    file->record_count = 1;
    if (partitioned) {
      file->partition = PartitionValues({Literal::Long(1)});
    }
    if (content == DataFile::Content::kEqualityDeletes) {
      file->equality_ids = {1};
    }
    return ManifestEntry{.status = status,
                         .snapshot_id = snapshot_id,
                         .sequence_number = snapshot_id,
                         .file_sequence_number = snapshot_id,
                         .data_file = std::move(file)};
  }

  Result<ManifestFile> WriteManifest(std::string_view name, int64_t snapshot_id,
                                     const std::vector<ManifestEntry>& entries,
                                     ManifestContent content = ManifestContent::kData,
                                     std::shared_ptr<PartitionSpec> spec = nullptr) {
    ICEBERG_ASSIGN_OR_RAISE(auto schema, table_->schema());
    if (!spec) {
      ICEBERG_ASSIGN_OR_RAISE(spec, table_->spec());
    }
    const auto path = std::format("{}/metadata/{}.avro", table_location_, name);
    ICEBERG_ASSIGN_OR_RAISE(
        auto writer, ManifestWriter::MakeWriter(2, snapshot_id, path, file_io_, spec,
                                                schema, content, std::nullopt));
    for (const auto& entry : entries) {
      ICEBERG_RETURN_UNEXPECTED(writer->WriteEntry(entry));
    }
    ICEBERG_RETURN_UNEXPECTED(writer->Close());
    ICEBERG_ASSIGN_OR_RAISE(auto manifest, writer->ToManifestFile());
    manifest.sequence_number = snapshot_id;
    manifest.min_sequence_number = snapshot_id;
    return manifest;
  }

  Result<std::shared_ptr<Table>> WithCatalog(std::shared_ptr<Catalog> catalog) {
    return Table::Make(table_ident_, table_->metadata(),
                       std::string(table_->metadata_file_location()), file_io_,
                       std::move(catalog));
  }
};

TEST_F(TableExpireSnapshotsTest, RejectsNullTable) {
  EXPECT_THAT(ExpireSnapshots::Make(nullptr), IsError(ErrorKind::kInvalidArgument));
}

TEST_F(TableExpireSnapshotsTest, EmptyTableAndRepeatedExecution) {
  SetSnapshots({});
  ICEBERG_UNWRAP_OR_FAIL(auto action, ExpireSnapshots::Make(table_));
  action->DeleteWith([](const std::string& path) { ADD_FAILURE() << path; });

  ICEBERG_UNWRAP_OR_FAIL(auto first, action->Execute());
  ICEBERG_UNWRAP_OR_FAIL(auto second, action->Execute());
  EXPECT_EQ(DeletedCounts(first), Counts{});
  EXPECT_EQ(DeletedCounts(second), Counts{});
}

TEST_F(TableExpireSnapshotsTest, ExpiresMultipleExplicitSnapshotIds) {
  SetSnapshots({{}, {}, {}});
  ICEBERG_UNWRAP_OR_FAIL(auto action, ExpireSnapshots::Make(table_));
  ICEBERG_UNWRAP_OR_FAIL(
      auto result,
      action->RetainLast(3).ExpireSnapshotId(1).ExpireSnapshotId(2).Execute());
  EXPECT_EQ(DeletedCounts(result), (Counts{0, 0, 0, 0, 2, 0}));
  EXPECT_EQ(table_->snapshots().size(), 1);
  EXPECT_EQ(table_->metadata()->current_snapshot_id, 3);
}

TEST_F(TableExpireSnapshotsTest, AppliesAgeAndMinimumRetention) {
  SetSnapshots({{}, {}, {}});
  ICEBERG_UNWRAP_OR_FAIL(auto action, ExpireSnapshots::Make(table_));
  ICEBERG_UNWRAP_OR_FAIL(auto result,
                         action->ExpireOlderThan(250).RetainLast(2).Execute());
  EXPECT_EQ(DeletedCounts(result), (Counts{0, 0, 0, 0, 1, 0}));
  EXPECT_THAT(table_->SnapshotById(1), IsError(ErrorKind::kNotFound));
  EXPECT_THAT(table_->SnapshotById(2), IsOk());
  EXPECT_THAT(table_->SnapshotById(3), IsOk());
}

TEST_F(TableExpireSnapshotsTest, RejectsRootManifestBeforeCommit) {
  SetSnapshots({{}, {}});
  auto metadata = ReloadMetadata();
  metadata->format_version = kMinFormatVersionRootManifest;
  auto& snapshot = *metadata->snapshots.front();
  snapshot.manifest_list.clear();
  snapshot.root_manifest = table_location_ + "/metadata/root.avro";
  snapshot.root_size_in_bytes = 1;
  snapshot.first_row_id = 0;
  snapshot.added_rows = 1;
  auto mock = std::make_shared<::testing::StrictMock<MockCatalog>>();
  ICEBERG_UNWRAP_OR_FAIL(
      auto table,
      Table::Make(table_ident_, std::move(metadata),
                  std::string(table_->metadata_file_location()), file_io_, mock));
  EXPECT_CALL(*mock, LoadTable(table_ident_)).WillOnce(Return(table));

  ICEBERG_UNWRAP_OR_FAIL(auto action, ExpireSnapshots::Make(table));
  action->DeleteWith([](const std::string& path) { ADD_FAILURE() << path; });
  EXPECT_THAT(
      action->ExpireSnapshotId(1).Execute(),
      AllOf(IsError(ErrorKind::kValidationFailed), HasErrorMessage("root manifest")));
  EXPECT_THAT(ReloadMetadata()->SnapshotById(1), IsOk());
}

TEST_F(TableExpireSnapshotsTest, InvalidRetentionReturnsValidationFailedWithoutRefresh) {
  auto catalog = std::make_shared<::testing::StrictMock<MockCatalog>>();
  ICEBERG_UNWRAP_OR_FAIL(auto table, WithCatalog(catalog));
  ICEBERG_UNWRAP_OR_FAIL(auto action, ExpireSnapshots::Make(table));
  EXPECT_THAT(
      action->RetainLast(0).Execute(),
      AllOf(IsError(ErrorKind::kValidationFailed), HasErrorMessage("must be positive")));
}

TEST_F(TableExpireSnapshotsTest, CommitErrorsLeaveFilesInPlace) {
  SetSnapshots({{}, {}});
  for (const auto kind : {ErrorKind::kCommitFailed, ErrorKind::kCommitStateUnknown}) {
    auto catalog = std::make_shared<::testing::StrictMock<MockCatalog>>();
    EXPECT_CALL(*catalog, LoadTable(table_ident_)).WillOnce(Return(table_));
    EXPECT_CALL(*catalog, UpdateTable(table_ident_, _, _))
        .WillOnce(
            Return(unexpected(Error{.kind = kind, .message = "injected commit error"})));
    ICEBERG_UNWRAP_OR_FAIL(auto table, WithCatalog(catalog));
    ICEBERG_UNWRAP_OR_FAIL(auto action, ExpireSnapshots::Make(table));
    action->DeleteWith([](const std::string& path) { ADD_FAILURE() << path; });

    EXPECT_THAT(action->ExpireSnapshotId(1).Execute(),
                AllOf(IsError(kind), HasErrorMessage("injected commit error")));
    EXPECT_THAT(file_io_->ReadFile(ListPath(1), std::nullopt), IsOk());
  }
}

TEST_F(TableExpireSnapshotsTest, PostCommitRefreshErrorLeavesFilesInPlace) {
  SetSnapshots({{}, {}});
  auto catalog = std::make_shared<::testing::StrictMock<MockCatalog>>();
  EXPECT_CALL(*catalog, LoadTable(table_ident_))
      .WillOnce(Return(table_))
      .WillOnce(Return(IOError("injected refresh error")));
  EXPECT_CALL(*catalog, UpdateTable(table_ident_, _, _))
      .WillOnce([&](const auto& name, const auto& requirements, const auto& updates) {
        return catalog_->UpdateTable(name, requirements, updates);
      });
  ICEBERG_UNWRAP_OR_FAIL(auto table, WithCatalog(catalog));
  ICEBERG_UNWRAP_OR_FAIL(auto action, ExpireSnapshots::Make(table));
  action->DeleteWith([](const std::string& path) { ADD_FAILURE() << path; });

  EXPECT_THAT(action->ExpireSnapshotId(1).Execute(),
              AllOf(IsError(ErrorKind::kIOError),
                    HasErrorMessage("Snapshot expiration committed"),
                    HasErrorMessage("injected refresh error")));
  EXPECT_THAT(ReloadMetadata()->SnapshotById(1), IsError(ErrorKind::kNotFound));
  EXPECT_THAT(file_io_->ReadFile(ListPath(1), std::nullopt), IsOk());
}

TEST_F(TableExpireSnapshotsTest, UsesLiveEntriesAndEachManifestPartitionSpec) {
  const auto added = DataPath("added.parquet");
  const auto existing = DataPath("existing.parquet");
  const auto expired_tombstone = DataPath("expired-tombstone.parquet");

  ICEBERG_UNWRAP_OR_FAIL(
      auto expired,
      WriteManifest("expired", 1,
                    {Entry(added, ManifestStatus::kAdded, 1),
                     Entry(existing, ManifestStatus::kExisting, 1),
                     Entry(expired_tombstone, ManifestStatus::kDeleted, 1)}));
  ICEBERG_UNWRAP_OR_FAIL(auto unpartitioned, PartitionSpec::Make(1, {}));
  std::shared_ptr<PartitionSpec> spec = std::move(unpartitioned);
  ICEBERG_UNWRAP_OR_FAIL(
      auto retained,
      WriteManifest("retained", 2,
                    {Entry(added, ManifestStatus::kDeleted, 2, DataFile::Content::kData,
                           /*partitioned=*/false)},
                    ManifestContent::kData, spec));
  SetSnapshots({{expired}, {retained}}, std::nullopt, {}, {}, spec);
  ICEBERG_UNWRAP_OR_FAIL(auto action, ExpireSnapshots::Make(table_));
  std::vector<std::string> deleted;
  action->DeleteWith([&](const std::string& path) { deleted.push_back(path); });

  ICEBERG_UNWRAP_OR_FAIL(auto result, action->ExpireSnapshotId(1).Execute());
  EXPECT_EQ(DeletedCounts(result), (Counts{2, 0, 0, 1, 1, 0}));
  EXPECT_THAT(deleted,
              UnorderedElementsAre(added, existing, expired.manifest_path, ListPath(1)));
}

TEST_F(TableExpireSnapshotsTest, CountsUniquePathsAndProtectsSharedReferences) {
  const auto data = DataPath("data.parquet");
  const auto shared_data = DataPath("shared.parquet");
  const auto eq = DataPath("equality.parquet");
  const auto pos = DataPath("position.parquet");
  const auto stats = table_location_ + "/metadata/snapshot.stats";
  const auto partition_stats = table_location_ + "/metadata/partition.stats";
  const auto shared_stats = table_location_ + "/metadata/shared.stats";

  ICEBERG_UNWRAP_OR_FAIL(
      auto expired, WriteManifest("expired", 1,
                                  {Entry(data, ManifestStatus::kAdded, 1),
                                   Entry(shared_data, ManifestStatus::kExisting, 1)}));
  ICEBERG_UNWRAP_OR_FAIL(
      auto duplicate,
      WriteManifest("duplicate", 1, {Entry(data, ManifestStatus::kExisting, 1)}));
  ICEBERG_UNWRAP_OR_FAIL(
      auto deletes,
      WriteManifest(
          "deletes", 1,
          {Entry(eq, ManifestStatus::kAdded, 1, DataFile::Content::kEqualityDeletes),
           Entry(pos, ManifestStatus::kAdded, 1, DataFile::Content::kPositionDeletes)},
          ManifestContent::kDeletes));
  ICEBERG_UNWRAP_OR_FAIL(
      auto shared,
      WriteManifest("shared", 1, {Entry(shared_data, ManifestStatus::kExisting, 1)}));

  SetSnapshots(
      {{expired, duplicate, deletes, shared}, {shared}, {}}, /*branch_tip=*/2,
      {std::make_shared<StatisticsFile>(StatisticsFile{.snapshot_id = 1,
                                                       .path = stats,
                                                       .file_size_in_bytes = 10,
                                                       .file_footer_size_in_bytes = 2}),
       std::make_shared<StatisticsFile>(StatisticsFile{.snapshot_id = 1,
                                                       .path = shared_stats,
                                                       .file_size_in_bytes = 10,
                                                       .file_footer_size_in_bytes = 2}),
       std::make_shared<StatisticsFile>(StatisticsFile{.snapshot_id = 2,
                                                       .path = shared_stats,
                                                       .file_size_in_bytes = 10,
                                                       .file_footer_size_in_bytes = 2})},
      {std::make_shared<PartitionStatisticsFile>(PartitionStatisticsFile{
          .snapshot_id = 1, .path = partition_stats, .file_size_in_bytes = 10})});

  ICEBERG_UNWRAP_OR_FAIL(auto action, ExpireSnapshots::Make(table_));
  std::vector<std::string> deleted;
  action->DeleteWith([&](const std::string& path) { deleted.push_back(path); });

  ICEBERG_UNWRAP_OR_FAIL(auto result, action->ExpireSnapshotId(1).Execute());
  EXPECT_EQ(DeletedCounts(result), (Counts{1, 1, 1, 3, 1, 2}));
  EXPECT_THAT(deleted, UnorderedElementsAre(
                           data, eq, pos, expired.manifest_path, duplicate.manifest_path,
                           deletes.manifest_path, ListPath(1), stats, partition_stats));
}

TEST_F(TableExpireSnapshotsTest, UnreadableRetainedManifestPreventsAllDeletes) {
  SetSnapshots({{}, {}});
  ASSERT_THAT(file_io_->DeleteFile(ListPath(2)), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto action, ExpireSnapshots::Make(table_));
  std::vector<std::string> deleted;
  action->DeleteWith([&](const std::string& path) { deleted.push_back(path); });

  const auto result = action->ExpireSnapshotId(1).Execute();
  EXPECT_THAT(result, HasErrorMessage("Snapshot expiration committed"));
  EXPECT_THAT(deleted, IsEmpty());
  EXPECT_THAT(ReloadMetadata()->SnapshotById(1), IsError(ErrorKind::kNotFound));
  EXPECT_THAT(file_io_->ReadFile(ListPath(1), std::nullopt), IsOk());
}

TEST_F(TableExpireSnapshotsTest, DoesNotRetryNotFoundFromFileIO) {
  SetSnapshots({{}, {}});
  auto io = std::make_shared<::testing::NiceMock<MockFileIO>>();
  ON_CALL(*io, ReadFile(_, _))
      .WillByDefault([&](const std::string& path, std::optional<size_t> length) {
        return file_io_->ReadFile(path, length);
      });
  for (const auto& path : {ListPath(1), ListPath(2)}) {
    ICEBERG_UNWRAP_OR_FAIL(auto contents, file_io_->ReadFile(path, std::nullopt));
    io->AddFile(path, contents);
  }
  EXPECT_CALL(*io, DeleteFile(ListPath(1)))
      .WillOnce(Return(NotFound("injected missing file")));

  auto catalog = std::make_shared<::testing::StrictMock<MockCatalog>>();
  EXPECT_CALL(*catalog, LoadTable(table_ident_))
      .WillOnce(Return(table_))
      .WillOnce([&](const TableIdentifier& name) -> Result<std::shared_ptr<Table>> {
        ICEBERG_ASSIGN_OR_RAISE(auto loaded, catalog_->LoadTable(name));
        return Table::Make(name, loaded->metadata(),
                           std::string(loaded->metadata_file_location()), io, catalog_);
      });
  EXPECT_CALL(*catalog, UpdateTable(table_ident_, _, _))
      .WillOnce([&](const auto& name, const auto& requirements, const auto& updates) {
        return catalog_->UpdateTable(name, requirements, updates);
      });

  ICEBERG_UNWRAP_OR_FAIL(auto table, WithCatalog(catalog));
  ICEBERG_UNWRAP_OR_FAIL(auto action, ExpireSnapshots::Make(table));
  ICEBERG_UNWRAP_OR_FAIL(auto result, action->ExpireSnapshotId(1).Execute());
  EXPECT_EQ(DeletedCounts(result), Counts{});
}

TEST_F(TableExpireSnapshotsTest, RetriesCallbacksAndContinuesAfterExceptions) {
  const auto transient = DataPath("transient.parquet");
  const auto permanent = DataPath("permanent.parquet");
  ICEBERG_UNWRAP_OR_FAIL(auto expired,
                         WriteManifest("expired", 1,
                                       {Entry(transient, ManifestStatus::kAdded, 1),
                                        Entry(permanent, ManifestStatus::kAdded, 1)}));
  SetSnapshots({{expired}, {}});
  ICEBERG_UNWRAP_OR_FAIL(auto action, ExpireSnapshots::Make(table_));
  std::unordered_map<std::string, int> attempts;
  action->DeleteWith([&](const std::string& path) {
    const int attempt = ++attempts[path];
    if (path == permanent || (path == transient && attempt < 3)) {
      throw std::runtime_error("injected delete failure");
    }
  });

  ICEBERG_UNWRAP_OR_FAIL(auto result, action->ExpireSnapshotId(1).Execute());
  EXPECT_EQ(DeletedCounts(result), (Counts{1, 0, 0, 1, 1, 0}));
  EXPECT_EQ(attempts[permanent], 4);
  EXPECT_EQ(attempts[transient], 3);
  EXPECT_EQ(attempts[expired.manifest_path], 1);
  EXPECT_EQ(attempts[ListPath(1)], 1);
}

}  // namespace
}  // namespace iceberg::action
