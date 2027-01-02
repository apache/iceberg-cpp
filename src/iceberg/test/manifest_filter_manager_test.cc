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

#include "iceberg/manifest/manifest_filter_manager.h"

#include <array>
#include <limits>
#include <memory>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "iceberg/avro/avro_register.h"
#include "iceberg/expression/expression.h"
#include "iceberg/expression/expressions.h"
#include "iceberg/file_io.h"
#include "iceberg/manifest/manifest_entry.h"
#include "iceberg/manifest/manifest_reader.h"
#include "iceberg/manifest/manifest_writer.h"
#include "iceberg/partition_spec.h"
#include "iceberg/result.h"
#include "iceberg/row/partition_values.h"
#include "iceberg/schema.h"
#include "iceberg/sort_order.h"
#include "iceberg/table.h"
#include "iceberg/table_metadata.h"
#include "iceberg/test/matchers.h"
#include "iceberg/test/update_test_base.h"
#include "iceberg/transform.h"
#include "iceberg/update/delete_files.h"
#include "iceberg/update/fast_append.h"
#include "iceberg/update/update_schema.h"
#include "iceberg/util/data_file_set.h"
#include "iceberg/util/macros.h"
#include "iceberg/util/uuid.h"

namespace iceberg {

class ManifestFilterManagerTest : public MinimalUpdateTestBase {
 protected:
  static void SetUpTestSuite() { avro::RegisterAll(); }

  void SetUp() override {
    MinimalUpdateTestBase::SetUp();

    ICEBERG_UNWRAP_OR_FAIL(spec_, table_->spec());
    ICEBERG_UNWRAP_OR_FAIL(schema_, table_->schema());

    // Two files in different partitions (identity(x))
    file_a_ = MakeDataFile("/data/file_a.parquet", /*partition_x=*/1L);
    file_b_ = MakeDataFile("/data/file_b.parquet", /*partition_x=*/2L);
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

  // Append files, commit, refresh, and return the current snapshot.
  Result<std::shared_ptr<Snapshot>> CommitFiles(
      std::vector<std::shared_ptr<DataFile>> files) {
    ICEBERG_ASSIGN_OR_RAISE(auto fa, table_->NewFastAppend());
    for (const auto& f : files) fa->AppendFile(f);
    ICEBERG_RETURN_UNEXPECTED(fa->Commit());
    ICEBERG_RETURN_UNEXPECTED(table_->Refresh());
    return table_->current_snapshot();
  }

  Result<std::vector<ManifestFile>> ReadManifests(const Snapshot& snapshot) {
    ICEBERG_ASSIGN_OR_RAISE(auto reader,
                            ManifestListReader::Make(snapshot.manifest_list, file_io_));
    return reader->Files();
  }

  ManifestWriterFactory MakeWriterFactory(const TableMetadata& metadata) {
    auto fv = metadata.format_version;
    return [this, fv, &metadata](int32_t spec_id, ManifestContent content) mutable
               -> Result<std::unique_ptr<ManifestWriter>> {
      ICEBERG_ASSIGN_OR_RAISE(auto spec, metadata.PartitionSpecById(spec_id));
      ICEBERG_ASSIGN_OR_RAISE(auto schema, metadata.Schema());
      auto path =
          std::format("{}/metadata/flt-{}.avro", table_location_, manifest_counter_++);
      return ManifestWriter::MakeWriter(fv, kTestSnapshotId, path, file_io_, spec, schema,
                                        content);
    };
  }

  ManifestFilterManager::PartitionSpecsById SpecsById(const TableMetadata& metadata) {
    ManifestFilterManager::PartitionSpecsById specs_by_id;
    for (const auto& spec : metadata.partition_specs) {
      specs_by_id.emplace(spec->spec_id(), spec);
    }
    return specs_by_id;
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

  static constexpr int64_t kTestSnapshotId = 55555L;
  int manifest_counter_ = 0;
  std::shared_ptr<PartitionSpec> spec_;
  std::shared_ptr<Schema> schema_;
  std::shared_ptr<DataFile> file_a_;
  std::shared_ptr<DataFile> file_b_;
};

TEST_F(ManifestFilterManagerTest, NullSnapshotReturnsEmpty) {
  ICEBERG_UNWRAP_OR_FAIL(auto mgr,
                         ManifestFilterManager::Make(ManifestContent::kData, file_io_));
  auto* metadata = table_->metadata().get();
  auto factory = MakeWriterFactory(*metadata);
  ICEBERG_UNWRAP_OR_FAIL(auto result, mgr->FilterManifests(*metadata, nullptr, factory));
  EXPECT_TRUE(result.empty());
}

TEST_F(ManifestFilterManagerTest, MakeRejectsNullFileIO) {
  EXPECT_THAT(ManifestFilterManager::Make(ManifestContent::kData, nullptr),
              IsError(ErrorKind::kInvalidArgument));
}

TEST_F(ManifestFilterManagerTest, ContainsDeletesReturnsCorrectState) {
  ICEBERG_UNWRAP_OR_FAIL(auto mgr,
                         ManifestFilterManager::Make(ManifestContent::kData, file_io_));
  EXPECT_FALSE(mgr->ContainsDeletes());
  ASSERT_THAT(mgr->DeleteFile("/some/path.parquet"), IsOk());
  EXPECT_TRUE(mgr->ContainsDeletes());
}

TEST_F(ManifestFilterManagerTest, ContainsDeletesTrueAfterRowFilter) {
  ICEBERG_UNWRAP_OR_FAIL(auto mgr,
                         ManifestFilterManager::Make(ManifestContent::kData, file_io_));
  EXPECT_FALSE(mgr->ContainsDeletes());
  ASSERT_THAT(mgr->DeleteByRowFilter(Expressions::Equal("x", Literal::Long(1L))), IsOk());
  EXPECT_TRUE(mgr->ContainsDeletes());
}

TEST_F(ManifestFilterManagerTest, ContainsDeletesFalseForAlwaysFalseRowFilter) {
  // An always-false row filter does not count as a delete condition.
  ICEBERG_UNWRAP_OR_FAIL(auto mgr,
                         ManifestFilterManager::Make(ManifestContent::kData, file_io_));
  ASSERT_THAT(mgr->DeleteByRowFilter(Expressions::AlwaysFalse()), IsOk());
  EXPECT_FALSE(mgr->ContainsDeletes());
}

TEST_F(ManifestFilterManagerTest, ContainsDeletesTrueAfterDropPartition) {
  ICEBERG_UNWRAP_OR_FAIL(auto mgr,
                         ManifestFilterManager::Make(ManifestContent::kData, file_io_));
  EXPECT_FALSE(mgr->ContainsDeletes());
  ASSERT_THAT(
      mgr->DropPartition(spec_->spec_id(),
                         PartitionValues(std::vector<Literal>{Literal::Long(1L)})),
      IsOk());
  EXPECT_TRUE(mgr->ContainsDeletes());
}

TEST_F(ManifestFilterManagerTest, ContainsDeletesTrueAfterDeleteFileObject) {
  ICEBERG_UNWRAP_OR_FAIL(auto mgr,
                         ManifestFilterManager::Make(ManifestContent::kData, file_io_));
  EXPECT_FALSE(mgr->ContainsDeletes());
  EXPECT_THAT(mgr->DeleteFile(file_a_), IsOk());
  EXPECT_TRUE(mgr->ContainsDeletes());
}

TEST_F(ManifestFilterManagerTest, FilesToBeDeletedIncludesRegisteredFileObject) {
  ICEBERG_UNWRAP_OR_FAIL(auto mgr,
                         ManifestFilterManager::Make(ManifestContent::kData, file_io_));

  EXPECT_THAT(mgr->DeleteFile(file_a_), IsOk());

  ASSERT_EQ(mgr->FilesToBeDeleted().size(), 1U);
  EXPECT_EQ(mgr->FilesToBeDeleted().begin()->get()->file_path, file_a_->file_path);
}

TEST_F(ManifestFilterManagerTest, FilesToBeDeletedKeepsRegisteredFileObjectAfterFilter) {
  ICEBERG_UNWRAP_OR_FAIL(auto snap, CommitFiles({file_b_}));
  auto factory = MakeWriterFactory(*table_->metadata());

  ICEBERG_UNWRAP_OR_FAIL(auto mgr,
                         ManifestFilterManager::Make(ManifestContent::kData, file_io_));
  EXPECT_THAT(mgr->DeleteFile(file_a_), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto result,
                         mgr->FilterManifests(*table_->metadata(), snap, factory));
  EXPECT_THAT(result, ::testing::Not(::testing::IsEmpty()));

  ASSERT_EQ(mgr->FilesToBeDeleted().size(), 1U);
  EXPECT_EQ(mgr->FilesToBeDeleted().begin()->get()->file_path, file_a_->file_path);
}

TEST_F(ManifestFilterManagerTest, DeleteByRowFilterRejectsNull) {
  ICEBERG_UNWRAP_OR_FAIL(auto mgr,
                         ManifestFilterManager::Make(ManifestContent::kData, file_io_));
  EXPECT_THAT(mgr->DeleteByRowFilter(nullptr), IsError(ErrorKind::kInvalidArgument));
}

TEST_F(ManifestFilterManagerTest, DeleteFileObjectRejectsNull) {
  ICEBERG_UNWRAP_OR_FAIL(auto mgr,
                         ManifestFilterManager::Make(ManifestContent::kData, file_io_));
  std::shared_ptr<DataFile> null_file;
  EXPECT_THAT(mgr->DeleteFile(null_file), IsError(ErrorKind::kInvalidArgument));
}

TEST_F(ManifestFilterManagerTest, NoConditionsReturnsManifestsUnchanged) {
  ICEBERG_UNWRAP_OR_FAIL(auto snap, CommitFiles({file_a_, file_b_}));
  auto* metadata = table_->metadata().get();
  auto factory = MakeWriterFactory(*metadata);

  // Load original manifests so we can compare paths
  ICEBERG_UNWRAP_OR_FAIL(auto list_reader,
                         ManifestListReader::Make(snap->manifest_list, file_io_));
  ICEBERG_UNWRAP_OR_FAIL(auto orig_manifests, list_reader->Files());

  ICEBERG_UNWRAP_OR_FAIL(auto mgr,
                         ManifestFilterManager::Make(ManifestContent::kData, file_io_));
  ICEBERG_UNWRAP_OR_FAIL(auto result, mgr->FilterManifests(*metadata, snap, factory));

  ASSERT_EQ(result.size(), orig_manifests.size());
  for (size_t i = 0; i < result.size(); ++i) {
    EXPECT_EQ(result[i].manifest_path, orig_manifests[i].manifest_path);
  }
}

TEST_F(ManifestFilterManagerTest, DeleteByPathMatchesObject) {
  auto neighbor = MakeDataFile("/data/neighbor.parquet", 1L);
  ASSERT_THAT(CommitFiles({file_a_, neighbor}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, CommitFiles({file_b_}));
  ICEBERG_UNWRAP_OR_FAIL(auto manifests, ReadManifests(*snapshot));
  ASSERT_EQ(manifests.size(), 2);

  const auto& metadata = *table_->metadata();
  auto specs = SpecsById(metadata);
  auto factory = MakeWriterFactory(metadata);
  ICEBERG_UNWRAP_OR_FAIL(auto by_path,
                         ManifestFilterManager::Make(ManifestContent::kData, file_io_));
  ICEBERG_UNWRAP_OR_FAIL(auto by_object,
                         ManifestFilterManager::Make(ManifestContent::kData, file_io_));
  ASSERT_THAT(by_path->DeleteFile(file_a_->file_path), IsOk());
  ASSERT_THAT(by_object->DeleteFile(file_a_), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto exhaustive,
                         by_path->FilterManifests(metadata, snapshot, factory));
  ICEBERG_UNWRAP_OR_FAIL(auto pruned,
                         by_object->FilterManifests(schema_, specs, manifests, factory));
  ASSERT_EQ(exhaustive.size(), manifests.size());
  ASSERT_EQ(pruned.size(), manifests.size());
  for (size_t i = 0; i < manifests.size(); ++i) {
    EXPECT_EQ(pruned[i] == manifests[i], exhaustive[i] == manifests[i]);
  }

  ICEBERG_UNWRAP_OR_FAIL(auto exhaustive_entries, ReadAllEntries(exhaustive, metadata));
  ICEBERG_UNWRAP_OR_FAIL(auto pruned_entries, ReadAllEntries(pruned, metadata));
  EXPECT_EQ(pruned_entries, exhaustive_entries);
  std::vector<std::pair<std::string, ManifestStatus>> file_statuses;
  for (const auto& entry : exhaustive_entries) {
    ASSERT_NE(entry.data_file, nullptr);
    file_statuses.emplace_back(entry.data_file->file_path, entry.status);
  }
  EXPECT_THAT(file_statuses,
              ::testing::UnorderedElementsAre(
                  std::pair{file_a_->file_path, ManifestStatus::kDeleted},
                  std::pair{neighbor->file_path, ManifestStatus::kExisting},
                  std::pair{file_b_->file_path, ManifestStatus::kAdded}));
  EXPECT_EQ(by_object->DuplicateDeletesCount(), by_path->DuplicateDeletesCount());
  EXPECT_EQ(by_object->ReplacedManifestsCount(), 1);
  EXPECT_EQ(by_path->ReplacedManifestsCount(), 1);
  ICEBERG_UNWRAP_OR_FAIL(auto exhaustive_summary,
                         by_path->BuildSummary(exhaustive, specs));
  ICEBERG_UNWRAP_OR_FAIL(auto pruned_summary, by_object->BuildSummary(pruned, specs));
  EXPECT_EQ(pruned_summary.Build(), exhaustive_summary.Build());
}

TEST_F(ManifestFilterManagerTest, DeleteObjectAfterPromotion) {
  ASSERT_THAT(catalog_->DropTable(table_ident_, /*purge=*/false), IsOk());
  auto int_schema = std::make_shared<Schema>(std::vector<SchemaField>{
      SchemaField::MakeOptional(spec_->fields()[0].source_id(), "x", int32())});
  ICEBERG_UNWRAP_OR_FAIL(
      table_, catalog_->CreateTable(table_ident_, int_schema, spec_,
                                    SortOrder::Unsorted(), table_location_, {}));
  ICEBERG_UNWRAP_OR_FAIL(spec_, table_->spec());
  auto file = MakeDataFile("/data/before-promotion.parquet", 42);
  file->partition = PartitionValues(Literal::Int(42));
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, CommitFiles({file}));
  ICEBERG_UNWRAP_OR_FAIL(auto manifests, ReadManifests(*snapshot));
  ICEBERG_UNWRAP_OR_FAIL(auto entries, ReadAllEntries(manifests, *table_->metadata()));
  ASSERT_EQ(entries.size(), 1);
  auto original_file = entries[0].data_file;
  ASSERT_NE(original_file, nullptr);
  ASSERT_EQ(original_file->partition.num_fields(), 1);
  ASSERT_EQ(original_file->partition.values()[0].type()->type_id(), TypeId::kInt);

  ICEBERG_UNWRAP_OR_FAIL(auto update, table_->NewUpdateSchema());
  ASSERT_THAT(update->UpdateColumn("x", int64()).Commit(), IsOk());
  ASSERT_THAT(table_->Refresh(), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto deletes, table_->NewDeleteFiles());
  ASSERT_THAT(deletes->DeleteFile(original_file).ValidateFilesExist().Commit(), IsOk());
  ASSERT_THAT(table_->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto deleted, table_->current_snapshot());
  EXPECT_EQ(deleted->summary.at(SnapshotSummaryFields::kDeletedDataFiles), "1");
}

TEST_F(ManifestFilterManagerTest, DeleteObjectWithoutPartition) {
  ASSERT_THAT(CommitFiles({file_a_}), IsOk());
  auto file_identity = std::make_shared<DataFile>();
  file_identity->file_path = file_a_->file_path;
  file_identity->partition_spec_id = file_a_->partition_spec_id;

  ICEBERG_UNWRAP_OR_FAIL(auto deletes, table_->NewDeleteFiles());
  ASSERT_THAT(deletes->DeleteFile(file_identity).ValidateFilesExist().Commit(), IsOk());
  ASSERT_THAT(table_->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto deleted, table_->current_snapshot());
  EXPECT_EQ(deleted->summary.at(SnapshotSummaryFields::kDeletedDataFiles), "1");
}

TEST_F(ManifestFilterManagerTest, FilterManifestsCachesFilteredManifestAcrossRetries) {
  ICEBERG_UNWRAP_OR_FAIL(auto snap, CommitFiles({file_a_, file_b_}));
  auto* metadata = table_->metadata().get();
  auto factory = MakeWriterFactory(*metadata);

  ICEBERG_UNWRAP_OR_FAIL(auto list_reader,
                         ManifestListReader::Make(snap->manifest_list, file_io_));
  ICEBERG_UNWRAP_OR_FAIL(auto manifests, list_reader->Files());

  ICEBERG_UNWRAP_OR_FAIL(auto mgr,
                         ManifestFilterManager::Make(ManifestContent::kData, file_io_));
  ASSERT_THAT(mgr->DeleteFile(file_a_->file_path), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto schema, metadata->Schema());
  auto specs = SpecsById(*metadata);

  ICEBERG_UNWRAP_OR_FAIL(auto first,
                         mgr->FilterManifests(schema, specs, manifests, factory));
  ASSERT_EQ(first.size(), 1U);
  EXPECT_NE(first[0].manifest_path, manifests[0].manifest_path);
  EXPECT_EQ(mgr->ReplacedManifestsCount(), 1);
  int after_first = manifest_counter_;

  ICEBERG_UNWRAP_OR_FAIL(auto second,
                         mgr->FilterManifests(schema, specs, manifests, factory));
  ASSERT_EQ(second.size(), 1U);
  EXPECT_EQ(second[0].manifest_path, first[0].manifest_path);
  EXPECT_EQ(mgr->ReplacedManifestsCount(), 1);
  EXPECT_EQ(manifest_counter_, after_first);
}

TEST_F(ManifestFilterManagerTest, DeleteFileInvalidatesFilteredCache) {
  ICEBERG_UNWRAP_OR_FAIL(auto snap, CommitFiles({file_a_, file_b_}));
  auto* metadata = table_->metadata().get();
  auto factory = MakeWriterFactory(*metadata);

  ICEBERG_UNWRAP_OR_FAIL(auto list_reader,
                         ManifestListReader::Make(snap->manifest_list, file_io_));
  ICEBERG_UNWRAP_OR_FAIL(auto manifests, list_reader->Files());

  ICEBERG_UNWRAP_OR_FAIL(auto mgr,
                         ManifestFilterManager::Make(ManifestContent::kData, file_io_));
  ASSERT_THAT(mgr->DeleteFile(file_a_->file_path), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto schema, metadata->Schema());
  auto specs = SpecsById(*metadata);

  ICEBERG_UNWRAP_OR_FAIL(auto first,
                         mgr->FilterManifests(schema, specs, manifests, factory));
  ASSERT_EQ(first.size(), 1U);

  ASSERT_THAT(mgr->DeleteFile(file_b_->file_path), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto second,
                         mgr->FilterManifests(schema, specs, manifests, factory));
  EXPECT_NE(second[0].manifest_path, first[0].manifest_path);

  ICEBERG_UNWRAP_OR_FAIL(auto entries, ReadAllEntries(second, *metadata));
  auto deleted_count =
      std::count_if(entries.begin(), entries.end(), [](const ManifestEntry& entry) {
        return entry.status == ManifestStatus::kDeleted;
      });
  EXPECT_EQ(deleted_count, 2);
}

TEST_F(ManifestFilterManagerTest, CleanUncommittedDropsFilteredCacheAndRollsBackCount) {
  ICEBERG_UNWRAP_OR_FAIL(auto snap, CommitFiles({file_a_, file_b_}));
  auto* metadata = table_->metadata().get();
  auto factory = MakeWriterFactory(*metadata);

  ICEBERG_UNWRAP_OR_FAIL(auto list_reader,
                         ManifestListReader::Make(snap->manifest_list, file_io_));
  ICEBERG_UNWRAP_OR_FAIL(auto manifests, list_reader->Files());

  ICEBERG_UNWRAP_OR_FAIL(auto mgr,
                         ManifestFilterManager::Make(ManifestContent::kData, file_io_));
  ASSERT_THAT(mgr->DeleteFile(file_a_->file_path), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto schema, metadata->Schema());
  auto specs = SpecsById(*metadata);

  ICEBERG_UNWRAP_OR_FAIL(auto first,
                         mgr->FilterManifests(schema, specs, manifests, factory));
  ASSERT_EQ(first.size(), 1U);
  EXPECT_EQ(mgr->ReplacedManifestsCount(), 1);
  EXPECT_THAT(mgr->CleanUncommitted({}), IsOk());
  EXPECT_EQ(mgr->ReplacedManifestsCount(), 0);

  int after_cleanup = manifest_counter_;
  ICEBERG_UNWRAP_OR_FAIL(auto second,
                         mgr->FilterManifests(schema, specs, manifests, factory));
  ASSERT_EQ(second.size(), 1U);
  EXPECT_NE(second[0].manifest_path, first[0].manifest_path);
  EXPECT_EQ(mgr->ReplacedManifestsCount(), 1);
  EXPECT_GT(manifest_counter_, after_cleanup);
}

TEST_F(ManifestFilterManagerTest, CleanUncommittedIgnoresDeleteCallbackError) {
  ICEBERG_UNWRAP_OR_FAIL(auto snap, CommitFiles({file_a_, file_b_}));
  auto* metadata = table_->metadata().get();
  auto factory = MakeWriterFactory(*metadata);

  ICEBERG_UNWRAP_OR_FAIL(auto list_reader,
                         ManifestListReader::Make(snap->manifest_list, file_io_));
  ICEBERG_UNWRAP_OR_FAIL(auto manifests, list_reader->Files());

  ICEBERG_UNWRAP_OR_FAIL(
      auto mgr, ManifestFilterManager::Make(
                    ManifestContent::kData, file_io_,
                    [](const std::string&) { return IOError("delete failed"); }));
  ASSERT_THAT(mgr->DeleteFile(file_a_->file_path), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto schema, metadata->Schema());
  auto specs = SpecsById(*metadata);

  ICEBERG_UNWRAP_OR_FAIL(auto first,
                         mgr->FilterManifests(schema, specs, manifests, factory));
  ASSERT_EQ(first.size(), 1U);
  EXPECT_EQ(mgr->ReplacedManifestsCount(), 1);

  EXPECT_THAT(mgr->CleanUncommitted({}), IsOk());
  EXPECT_EQ(mgr->ReplacedManifestsCount(), 0);
}

TEST_F(ManifestFilterManagerTest, ExplicitContextFilterManifestsDeletesByPath) {
  ICEBERG_UNWRAP_OR_FAIL(auto snap, CommitFiles({file_a_, file_b_}));
  auto* metadata = table_->metadata().get();
  auto factory = MakeWriterFactory(*metadata);

  ICEBERG_UNWRAP_OR_FAIL(auto list_reader,
                         ManifestListReader::Make(snap->manifest_list, file_io_));
  ICEBERG_UNWRAP_OR_FAIL(auto manifests, list_reader->Files());
  const auto data_manifest_count = manifests.size();
  // A data filter must ignore this descriptor without attempting to open it.
  manifests.push_back(ManifestFile{.manifest_path = "unused-delete-manifest.avro",
                                   .content = ManifestContent::kDeletes});

  ICEBERG_UNWRAP_OR_FAIL(auto mgr,
                         ManifestFilterManager::Make(ManifestContent::kData, file_io_));
  ASSERT_THAT(mgr->DeleteFile(file_a_->file_path), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto result, mgr->FilterManifests(schema_, SpecsById(*metadata),
                                                           manifests, factory));
  ASSERT_EQ(result.size(), data_manifest_count);

  ICEBERG_UNWRAP_OR_FAIL(auto entries, ReadAllEntries(result, *metadata));
  int deleted_count = 0;
  for (const auto& entry : entries) {
    if (entry.status == ManifestStatus::kDeleted) {
      ++deleted_count;
      ASSERT_NE(entry.data_file, nullptr);
      EXPECT_EQ(entry.data_file->file_path, file_a_->file_path);
    }
  }
  EXPECT_EQ(deleted_count, 1);
}

TEST_F(ManifestFilterManagerTest, RowFilterAlwaysTrueDeletesAll) {
  ICEBERG_UNWRAP_OR_FAIL(auto snap, CommitFiles({file_a_, file_b_}));
  auto* metadata = table_->metadata().get();
  auto factory = MakeWriterFactory(*metadata);

  ICEBERG_UNWRAP_OR_FAIL(auto mgr,
                         ManifestFilterManager::Make(ManifestContent::kData, file_io_));
  ASSERT_THAT(mgr->DeleteByRowFilter(Expressions::AlwaysTrue()), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto result, mgr->FilterManifests(*metadata, snap, factory));

  ICEBERG_UNWRAP_OR_FAIL(auto entries, ReadAllEntries(result, *metadata));
  for (const auto& e : entries) {
    EXPECT_EQ(e.status, ManifestStatus::kDeleted) << "Expected all entries to be DELETED";
  }
}

TEST_F(ManifestFilterManagerTest, RowFilterAlwaysFalseDeletesNone) {
  ICEBERG_UNWRAP_OR_FAIL(auto snap, CommitFiles({file_a_, file_b_}));
  auto* metadata = table_->metadata().get();
  auto factory = MakeWriterFactory(*metadata);

  ICEBERG_UNWRAP_OR_FAIL(auto mgr,
                         ManifestFilterManager::Make(ManifestContent::kData, file_io_));
  ASSERT_THAT(mgr->DeleteByRowFilter(Expressions::AlwaysFalse()), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto result, mgr->FilterManifests(*metadata, snap, factory));

  ICEBERG_UNWRAP_OR_FAIL(auto entries, ReadAllEntries(result, *metadata));
  for (const auto& e : entries) {
    EXPECT_NE(e.status, ManifestStatus::kDeleted) << "Expected no entries to be DELETED";
  }
}

TEST_F(ManifestFilterManagerTest, RowFilterUsesPartitionResiduals) {
  ICEBERG_UNWRAP_OR_FAIL(auto snap, CommitFiles({file_a_, file_b_}));
  auto* metadata = table_->metadata().get();
  auto factory = MakeWriterFactory(*metadata);

  ICEBERG_UNWRAP_OR_FAIL(auto mgr,
                         ManifestFilterManager::Make(ManifestContent::kData, file_io_));
  mgr->CaseSensitive(false);
  ASSERT_THAT(mgr->DeleteByRowFilter(Expressions::Equal("X", Literal::Long(1L))), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto result, mgr->FilterManifests(*metadata, snap, factory));

  ICEBERG_UNWRAP_OR_FAIL(auto entries, ReadAllEntries(result, *metadata));
  int deleted_count = 0;
  int live_count = 0;
  for (const auto& e : entries) {
    ASSERT_NE(e.data_file, nullptr);
    if (e.status == ManifestStatus::kDeleted) {
      ++deleted_count;
      EXPECT_EQ(e.data_file->file_path, file_a_->file_path);
    } else {
      ++live_count;
      EXPECT_EQ(e.data_file->file_path, file_b_->file_path);
    }
  }

  EXPECT_EQ(deleted_count, 1);
  EXPECT_EQ(live_count, 1);
  ASSERT_EQ(mgr->FilesToBeDeleted().size(), 1U);
  EXPECT_EQ(mgr->FilesToBeDeleted().begin()->get()->file_path, file_a_->file_path);
}

TEST_F(ManifestFilterManagerTest, DropPartition) {
  auto file_c = MakeDataFile("/data/file_c.parquet", 3L);
  ASSERT_THAT(CommitFiles({file_a_, file_b_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, CommitFiles({file_c}));
  const auto& metadata = *table_->metadata();

  ICEBERG_UNWRAP_OR_FAIL(auto mgr,
                         ManifestFilterManager::Make(ManifestContent::kData, file_io_));
  ASSERT_THAT(mgr->DropPartition(spec_->spec_id(), file_a_->partition), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(
      auto filtered,
      mgr->FilterManifests(metadata, snapshot, MakeWriterFactory(metadata)));
  ASSERT_EQ(filtered.size(), 2);

  ICEBERG_UNWRAP_OR_FAIL(auto entries, ReadAllEntries(filtered, metadata));
  std::vector<std::pair<std::string, ManifestStatus>> file_statuses;
  for (const auto& entry : entries) {
    ASSERT_NE(entry.data_file, nullptr);
    file_statuses.emplace_back(entry.data_file->file_path, entry.status);
  }
  EXPECT_THAT(file_statuses, ::testing::UnorderedElementsAre(
                                 std::pair{file_a_->file_path, ManifestStatus::kDeleted},
                                 std::pair{file_b_->file_path, ManifestStatus::kExisting},
                                 std::pair{file_c->file_path, ManifestStatus::kAdded}));
}

TEST_F(ManifestFilterManagerTest, PartitionSummaryPruning) {
  int32_t spec_id = spec_->spec_id();
  auto specs = SpecsById(*table_->metadata());
  auto double_schema = std::make_shared<Schema>(std::vector<SchemaField>{
      SchemaField::MakeOptional(spec_->fields()[0].source_id(), "x", float64())});
  auto int_schema = std::make_shared<Schema>(std::vector<SchemaField>{
      SchemaField::MakeOptional(spec_->fields()[0].source_id(), "x", int32())});
  ICEBERG_UNWRAP_OR_FAIL(auto lower, Literal::Long(1).Serialize());
  ICEBERG_UNWRAP_OR_FAIL(auto upper, Literal::Long(3).Serialize());
  ICEBERG_UNWRAP_OR_FAIL(auto int_bound, Literal::Int(1).Serialize());
  ICEBERG_UNWRAP_OR_FAIL(
      auto unordered, Literal::Long(std::numeric_limits<int64_t>::max()).CastTo(int32()));
  PartitionFieldSummary bounds{
      .contains_null = false, .lower_bound = lower, .upper_bound = upper};
  PartitionFieldSummary no_upper{.lower_bound = lower};
  PartitionFieldSummary malformed{.lower_bound = std::vector<uint8_t>{0},
                                  .upper_bound = upper};
  PartitionFieldSummary int_bounds{.lower_bound = int_bound, .upper_bound = int_bound};
  const auto null_value = Literal::Null(int64());
  const auto nan = Literal::Double(std::numeric_limits<double>::quiet_NaN());

  auto check_scan = [&](std::string_view name,
                        std::vector<PartitionFieldSummary> summaries,
                        std::vector<Literal> values,
                        const std::shared_ptr<Schema>& schema, bool expect_scan) {
    SCOPED_TRACE(name);
    // Reader construction rejects a descriptor without a snapshot ID.
    ManifestFile manifest{.manifest_path = table_location_ + "/absent.avro",
                          .partition_spec_id = spec_id,
                          .partitions = std::move(summaries)};
    ICEBERG_UNWRAP_OR_FAIL(auto mgr,
                           ManifestFilterManager::Make(ManifestContent::kData, file_io_));
    ASSERT_THAT(mgr->DropPartition(spec_id, PartitionValues(std::move(values))), IsOk());
    auto filtered = mgr->FilterManifests(schema, specs, std::span{&manifest, 1}, {});
    if (expect_scan) {
      EXPECT_THAT(filtered, IsError(ErrorKind::kInvalidManifest));
      EXPECT_THAT(filtered, HasErrorMessage("has no snapshot ID"));
    } else {
      ASSERT_THAT(filtered, IsOk());
      EXPECT_THAT(*filtered, ::testing::ElementsAre(manifest));
    }
  };

  check_scan("below", {bounds}, {Literal::Long(0)}, schema_, false);
  check_scan("lower endpoint", {bounds}, {Literal::Long(1)}, schema_, true);
  check_scan("upper endpoint", {bounds}, {Literal::Long(3)}, schema_, true);
  check_scan("above", {bounds}, {Literal::Long(4)}, schema_, false);
  check_scan("null absent", {bounds}, {null_value}, schema_, false);
  check_scan("null present", {{.contains_null = true}}, {null_value}, schema_, true);
  check_scan("NaN absent", {{.contains_nan = false}}, {nan}, double_schema, false);
  check_scan("NaN present", {{.contains_nan = true}}, {nan}, double_schema, true);
  check_scan("NaN unknown", {{}}, {nan}, double_schema, true);
  check_scan("missing summaries", {}, {Literal::Long(4)}, schema_, true);
  check_scan("summary count mismatch", {bounds, bounds}, {Literal::Long(4)}, schema_,
             true);
  check_scan("target field count mismatch", {bounds}, {}, schema_, false);
  check_scan("missing lower bound", {{}}, {Literal::Long(1)}, schema_, false);
  check_scan("missing upper bound", {no_upper}, {Literal::Long(0)}, schema_, true);
  check_scan("malformed bound", {malformed}, {Literal::Long(4)}, schema_, true);
  check_scan("type mismatch", {bounds}, {Literal::String("1")}, schema_, false);
  check_scan("unknown type", {{}}, {Literal::Long(1)}, Schema::EmptySchema(), true);
  check_scan("unordered", {int_bounds}, {unordered}, int_schema, true);

  auto uuid_schema = std::make_shared<Schema>(std::vector<SchemaField>{
      SchemaField::MakeOptional(spec_->fields()[0].source_id(), "x", uuid())});
  auto uuid_lower =
      Literal::UUID(Uuid::FromString("11111111-1111-4111-8000-000000000001").value());
  auto uuid_target =
      Literal::UUID(Uuid::FromString("11111111-1111-4111-0000-000000000001").value());
  auto uuid_upper =
      Literal::UUID(Uuid::FromString("22222222-2222-4222-8000-000000000001").value());
  ICEBERG_UNWRAP_OR_FAIL(auto uuid_lower_bound, uuid_lower.Serialize());
  ICEBERG_UNWRAP_OR_FAIL(auto uuid_upper_bound, uuid_upper.Serialize());
  ManifestFile uuid_manifest{
      .manifest_path = table_location_ + "/uuid-absent.avro",
      .partition_spec_id = spec_id,
      .partitions = {{.lower_bound = uuid_lower_bound, .upper_bound = uuid_upper_bound}}};
  auto uuid_file = std::make_shared<DataFile>(*file_a_);
  uuid_file->partition = PartitionValues(std::vector<Literal>{uuid_target});
  ICEBERG_UNWRAP_OR_FAIL(auto mgr,
                         ManifestFilterManager::Make(ManifestContent::kData, file_io_));
  ASSERT_THAT(mgr->DeleteFile(uuid_file), IsOk());
  auto filtered =
      mgr->FilterManifests(uuid_schema, specs, std::span{&uuid_manifest, 1}, {});
  EXPECT_THAT(filtered, IsError(ErrorKind::kInvalidManifest));
  EXPECT_THAT(filtered, HasErrorMessage("has no snapshot ID"));
}

TEST_F(ManifestFilterManagerTest, PruneByManifestSpec) {
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, CommitFiles({file_a_}));
  ICEBERG_UNWRAP_OR_FAIL(auto old_manifests, ReadManifests(*snapshot));
  ASSERT_EQ(old_manifests.size(), 1);

  const auto& metadata = *table_->metadata();
  auto specs = SpecsById(metadata);
  const auto target_spec_id = spec_->spec_id();
  const auto bucket_spec_id = target_spec_id + 1;
  const auto unpartitioned_spec_id = target_spec_id + 2;
  const auto& field = spec_->fields()[0];
  ICEBERG_UNWRAP_OR_FAIL(
      auto bucket_spec,
      PartitionSpec::Make(bucket_spec_id,
                          {PartitionField(field.source_id(), field.field_id() + 1,
                                          "bucket_x", Transform::Bucket(8))}));
  specs.emplace(bucket_spec_id, std::move(bucket_spec));
  ICEBERG_UNWRAP_OR_FAIL(auto unpartitioned_spec,
                         PartitionSpec::Make(unpartitioned_spec_id, {}));
  specs.emplace(unpartitioned_spec_id, std::move(unpartitioned_spec));

  // Both other specs have descriptors without snapshot IDs and must be skipped.
  ICEBERG_UNWRAP_OR_FAIL(auto int_bound, Literal::Int(1).Serialize());
  const ManifestFile bucket_manifest{
      .manifest_path = table_location_ + "/bucket.avro",
      .partition_spec_id = bucket_spec_id,
      .partitions = {{.lower_bound = int_bound, .upper_bound = int_bound}}};
  const ManifestFile unpartitioned_manifest{
      .manifest_path = table_location_ + "/unpartitioned.avro",
      .partition_spec_id = unpartitioned_spec_id};
  const auto& target_manifest = old_manifests.front();
  const std::array manifests{bucket_manifest, unpartitioned_manifest, target_manifest};
  ICEBERG_UNWRAP_OR_FAIL(auto mgr,
                         ManifestFilterManager::Make(ManifestContent::kData, file_io_));
  ASSERT_THAT(mgr->DropPartition(target_spec_id, file_a_->partition), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(
      auto filtered,
      mgr->FilterManifests(schema_, specs, manifests, MakeWriterFactory(metadata)));
  ASSERT_EQ(filtered.size(), 3);
  EXPECT_EQ(filtered[0], bucket_manifest);
  EXPECT_EQ(filtered[1], unpartitioned_manifest);
  EXPECT_NE(filtered[2], target_manifest);
  EXPECT_EQ(filtered[2].deleted_files_count, 1);
}

TEST_F(ManifestFilterManagerTest, FailMissingDeletePathsReturnsError) {
  ICEBERG_UNWRAP_OR_FAIL(auto snap, CommitFiles({file_a_, file_b_}));
  auto* metadata = table_->metadata().get();
  auto factory = MakeWriterFactory(*metadata);

  ICEBERG_UNWRAP_OR_FAIL(auto mgr,
                         ManifestFilterManager::Make(ManifestContent::kData, file_io_));
  ASSERT_THAT(mgr->DeleteFile("/does/not/exist.parquet"), IsOk());
  mgr->FailMissingDeletePaths();

  auto result = mgr->FilterManifests(*metadata, snap, factory);
  EXPECT_THAT(result, IsError(ErrorKind::kValidationFailed));
  EXPECT_THAT(result, HasErrorMessage("Missing required files to delete"));
}

TEST_F(ManifestFilterManagerTest, EmptyManifestSpanStillValidatesRequiredDeletes) {
  auto* metadata = table_->metadata().get();
  auto factory = MakeWriterFactory(*metadata);
  ICEBERG_UNWRAP_OR_FAIL(auto mgr,
                         ManifestFilterManager::Make(ManifestContent::kData, file_io_));
  ASSERT_THAT(mgr->DeleteFile(file_a_->file_path), IsOk());
  mgr->FailMissingDeletePaths();

  auto result = mgr->FilterManifests(schema_, SpecsById(*metadata), {}, factory);
  EXPECT_THAT(result, IsError(ErrorKind::kValidationFailed));
  EXPECT_THAT(result, HasErrorMessage("Missing required files to delete"));
}

TEST_F(ManifestFilterManagerTest, FailAnyDeleteReportsPartitionPath) {
  ICEBERG_UNWRAP_OR_FAIL(auto snap, CommitFiles({file_a_, file_b_}));
  auto* metadata = table_->metadata().get();
  auto factory = MakeWriterFactory(*metadata);

  ICEBERG_UNWRAP_OR_FAIL(auto mgr,
                         ManifestFilterManager::Make(ManifestContent::kData, file_io_));
  ASSERT_THAT(mgr->DeleteFile(file_a_->file_path), IsOk());
  mgr->FailAnyDelete();

  auto result = mgr->FilterManifests(*metadata, snap, factory);
  EXPECT_THAT(result, IsError(ErrorKind::kValidationFailed));
  EXPECT_THAT(result, HasErrorMessage("x=1"));
}

TEST_F(ManifestFilterManagerTest, MultipleConditionsOrCombined) {
  ASSERT_THAT(CommitFiles({file_a_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, CommitFiles({file_b_}));
  const auto& metadata = *table_->metadata();
  auto factory = MakeWriterFactory(metadata);

  auto file_without_spec = std::make_shared<DataFile>(*file_b_);
  file_without_spec->partition_spec_id.reset();
  file_without_spec->partition = PartitionValues{};

  enum class DeleteMode { kPath, kRowFilter, kObjectWithoutSpec };
  constexpr std::array cases{
      std::pair{true, DeleteMode::kRowFilter},
      std::pair{false, DeleteMode::kPath},
      std::pair{false, DeleteMode::kRowFilter},
      std::pair{false, DeleteMode::kObjectWithoutSpec},
  };
  for (const auto& [first_by_path, second_mode] : cases) {
    SCOPED_TRACE(first_by_path);
    SCOPED_TRACE(static_cast<int>(second_mode));
    ICEBERG_UNWRAP_OR_FAIL(auto mgr,
                           ManifestFilterManager::Make(ManifestContent::kData, file_io_));
    if (first_by_path) {
      ASSERT_THAT(mgr->DeleteFile(file_a_->file_path), IsOk());
    } else {
      ASSERT_THAT(mgr->DeleteFile(file_a_), IsOk());
    }
    switch (second_mode) {
      case DeleteMode::kPath:
        ASSERT_THAT(mgr->DeleteFile(file_b_->file_path), IsOk());
        break;
      case DeleteMode::kRowFilter:
        ASSERT_THAT(mgr->DeleteByRowFilter(Expressions::Equal("x", Literal::Long(2L))),
                    IsOk());
        break;
      case DeleteMode::kObjectWithoutSpec:
        ASSERT_THAT(mgr->DeleteFile(file_without_spec), IsOk());
        break;
    }

    ICEBERG_UNWRAP_OR_FAIL(auto filtered,
                           mgr->FilterManifests(metadata, snapshot, factory));
    ICEBERG_UNWRAP_OR_FAIL(auto entries, ReadAllEntries(filtered, metadata));
    ASSERT_EQ(entries.size(), 2);
    for (const auto& entry : entries) {
      EXPECT_EQ(entry.status, ManifestStatus::kDeleted);
    }
  }
}

TEST_F(ManifestFilterManagerTest, MultipleRowFiltersUseCombinedExpression) {
  ICEBERG_UNWRAP_OR_FAIL(auto snap, CommitFiles({file_a_}));
  auto* metadata = table_->metadata().get();
  auto factory = MakeWriterFactory(*metadata);

  ICEBERG_UNWRAP_OR_FAIL(auto mgr,
                         ManifestFilterManager::Make(ManifestContent::kData, file_io_));
  ASSERT_THAT(mgr->DeleteByRowFilter(Expressions::Equal("y", Literal::Long(7L))), IsOk());
  ASSERT_THAT(mgr->DeleteByRowFilter(Expressions::Equal("x", Literal::Long(1L))), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto result, mgr->FilterManifests(*metadata, snap, factory));
  ICEBERG_UNWRAP_OR_FAIL(auto entries, ReadAllEntries(result, *metadata));

  ASSERT_EQ(entries.size(), 1U);
  EXPECT_EQ(entries[0].status, ManifestStatus::kDeleted);
}

// Helper: write one or more delete-file entries to a new manifest.
// Each entry is (DataFile, data_sequence_number).
using DeleteFileWithSequenceNumber = std::pair<std::shared_ptr<DataFile>, int64_t>;
static Result<ManifestFile> WriteDeleteManifest(
    const std::vector<DeleteFileWithSequenceNumber>& files,
    std::shared_ptr<FileIO> file_io, const TableMetadata& metadata,
    const std::string& path) {
  if (files.empty()) {
    return InvalidArgument("WriteDeleteManifest requires at least one entry");
  }
  ICEBERG_ASSIGN_OR_RAISE(auto schema, metadata.Schema());
  int32_t spec_id = files[0].first->partition_spec_id.value_or(0);
  ICEBERG_ASSIGN_OR_RAISE(auto spec, metadata.PartitionSpecById(spec_id));
  ICEBERG_ASSIGN_OR_RAISE(
      auto writer,
      ManifestWriter::MakeWriter(metadata.format_version, /*snapshot_id=*/1L, path,
                                 file_io, spec, schema, ManifestContent::kDeletes));
  for (auto& [file, seq] : files) {
    ManifestEntry entry;
    entry.status = ManifestStatus::kAdded;
    entry.snapshot_id = 1L;
    entry.sequence_number = seq;
    entry.data_file = file;
    ICEBERG_RETURN_UNEXPECTED(writer->WriteAddedEntry(entry));
  }
  ICEBERG_RETURN_UNEXPECTED(writer->Close());
  return writer->ToManifestFile();
}

// Convenience overload for a single entry.
static Result<ManifestFile> WriteDeleteManifest(std::shared_ptr<DataFile> delete_file,
                                                int64_t data_sequence_number,
                                                std::shared_ptr<FileIO> file_io,
                                                const TableMetadata& metadata,
                                                const std::string& path) {
  return WriteDeleteManifest({{delete_file, data_sequence_number}}, file_io, metadata,
                             path);
}

TEST_F(ManifestFilterManagerTest, DropDeleteFilesOlderThanDoesNotRewriteOnItsOwn) {
  auto* metadata = table_->metadata().get();
  auto factory = MakeWriterFactory(*metadata);

  // Create a position-delete file with data_sequence_number = 2 (below threshold 5).
  auto del_file = std::make_shared<DataFile>();
  del_file->content = DataFile::Content::kPositionDeletes;
  del_file->file_path = table_location_ + "/delete/del_old.parquet";
  del_file->file_format = FileFormatType::kParquet;
  del_file->partition = PartitionValues(std::vector<Literal>{Literal::Long(1L)});
  del_file->file_size_in_bytes = 512;
  del_file->record_count = 10;
  del_file->partition_spec_id = spec_->spec_id();

  auto manifest_path = std::format("{}/metadata/del-manifest-{}.avro", table_location_,
                                   manifest_counter_++);
  ICEBERG_UNWRAP_OR_FAIL(
      auto del_manifest,
      WriteDeleteManifest(del_file, /*data_seq=*/2L, file_io_, *metadata, manifest_path));

  ICEBERG_UNWRAP_OR_FAIL(
      auto mgr, ManifestFilterManager::Make(ManifestContent::kDeletes, file_io_));
  EXPECT_THAT(mgr->DropDeleteFilesOlderThan(5), IsOk());

  auto manifests = std::span{&del_manifest, 1};
  auto specs = SpecsById(*metadata);
  ICEBERG_UNWRAP_OR_FAIL(auto schema, metadata->Schema());

  ICEBERG_UNWRAP_OR_FAIL(auto result,
                         mgr->FilterManifests(schema, specs, manifests, factory));

  ASSERT_EQ(result.size(), 1U);
  EXPECT_EQ(result[0].manifest_path, del_manifest.manifest_path);
}

TEST_F(ManifestFilterManagerTest, DropDeleteFilesOlderThanRejectsNegativeSequenceNumber) {
  ICEBERG_UNWRAP_OR_FAIL(
      auto mgr, ManifestFilterManager::Make(ManifestContent::kDeletes, file_io_));
  EXPECT_THAT(mgr->DropDeleteFilesOlderThan(-1), IsError(ErrorKind::kInvalidArgument));
}

TEST_F(ManifestFilterManagerTest, DropDeleteFilesOlderThanDuringDeleteManifestRewrite) {
  auto* metadata = table_->metadata().get();
  auto factory = MakeWriterFactory(*metadata);

  auto make_del_file = [&](const std::string& path) {
    auto f = std::make_shared<DataFile>();
    f->content = DataFile::Content::kPositionDeletes;
    f->file_path = path;
    f->file_format = FileFormatType::kParquet;
    f->partition = PartitionValues(std::vector<Literal>{Literal::Long(1L)});
    f->file_size_in_bytes = 512;
    f->record_count = 10;
    f->partition_spec_id = spec_->spec_id();
    return f;
  };
  auto old_file = make_del_file(table_location_ + "/delete/del_old.parquet");
  auto targeted_file = make_del_file(table_location_ + "/delete/del_targeted.parquet");
  auto keep_file = make_del_file(table_location_ + "/delete/del_keep.parquet");

  auto manifest_path = std::format("{}/metadata/del-manifest-{}.avro", table_location_,
                                   manifest_counter_++);
  ICEBERG_UNWRAP_OR_FAIL(
      auto del_manifest,
      WriteDeleteManifest({{old_file, 2L}, {targeted_file, 10L}, {keep_file, 10L}},
                          file_io_, *metadata, manifest_path));

  ICEBERG_UNWRAP_OR_FAIL(
      auto mgr, ManifestFilterManager::Make(ManifestContent::kDeletes, file_io_));
  ASSERT_THAT(mgr->DeleteFile(targeted_file->file_path), IsOk());
  EXPECT_THAT(mgr->DropDeleteFilesOlderThan(5), IsOk());

  auto manifests = std::span{&del_manifest, 1};
  auto specs = SpecsById(*metadata);
  ICEBERG_UNWRAP_OR_FAIL(auto schema, metadata->Schema());

  ICEBERG_UNWRAP_OR_FAIL(auto result,
                         mgr->FilterManifests(schema, specs, manifests, factory));

  ICEBERG_UNWRAP_OR_FAIL(auto entries, ReadAllEntries(result, *metadata));
  ASSERT_EQ(entries.size(), 3U);
  auto deleted = std::count_if(
      entries.begin(), entries.end(),
      [](const ManifestEntry& e) { return e.status == ManifestStatus::kDeleted; });
  auto existing = std::count_if(
      entries.begin(), entries.end(),
      [](const ManifestEntry& e) { return e.status == ManifestStatus::kExisting; });
  EXPECT_EQ(deleted, 2);
  EXPECT_EQ(existing, 1);
  for (const auto& e : entries) {
    if (e.status == ManifestStatus::kExisting) {
      EXPECT_EQ(e.data_file->file_path, keep_file->file_path);
    } else {
      EXPECT_THAT(e.data_file->file_path,
                  ::testing::AnyOf(old_file->file_path, targeted_file->file_path));
      EXPECT_EQ(e.status, ManifestStatus::kDeleted);
    }
  }
}

TEST_F(ManifestFilterManagerTest, FailAnyDeleteFailsOnSequenceNumberPruning) {
  // An unrelated object delete opens the manifest; sequence-number pruning is the
  // branch that marks this entry.
  auto* metadata = table_->metadata().get();
  auto factory = MakeWriterFactory(*metadata);

  auto old_file = std::make_shared<DataFile>();
  old_file->content = DataFile::Content::kPositionDeletes;
  old_file->file_path = table_location_ + "/delete/del_old.parquet";
  old_file->file_format = FileFormatType::kParquet;
  old_file->partition = PartitionValues(std::vector<Literal>{Literal::Long(1L)});
  old_file->file_size_in_bytes = 512;
  old_file->record_count = 10;
  old_file->partition_spec_id = spec_->spec_id();

  auto manifest_path = std::format("{}/metadata/del-manifest-{}.avro", table_location_,
                                   manifest_counter_++);
  ICEBERG_UNWRAP_OR_FAIL(
      auto del_manifest,
      WriteDeleteManifest(old_file, /*data_seq=*/2L, file_io_, *metadata, manifest_path));

  // Unrelated registered delete file: opens the manifest without matching its entry.
  auto unrelated = std::make_shared<DataFile>();
  unrelated->content = DataFile::Content::kPositionDeletes;
  unrelated->file_path = table_location_ + "/delete/unrelated.parquet";
  unrelated->file_format = FileFormatType::kParquet;
  unrelated->partition = PartitionValues(std::vector<Literal>{Literal::Long(9L)});
  unrelated->file_size_in_bytes = 512;
  unrelated->record_count = 10;
  unrelated->partition_spec_id = spec_->spec_id();

  ICEBERG_UNWRAP_OR_FAIL(
      auto mgr, ManifestFilterManager::Make(ManifestContent::kDeletes, file_io_));
  EXPECT_THAT(mgr->DeleteFile(unrelated), IsOk());
  EXPECT_THAT(mgr->DropDeleteFilesOlderThan(5), IsOk());
  mgr->FailAnyDelete();

  auto manifests = std::span{&del_manifest, 1};
  auto specs = SpecsById(*metadata);
  ICEBERG_UNWRAP_OR_FAIL(auto schema, metadata->Schema());

  auto result = mgr->FilterManifests(schema, specs, manifests, factory);
  EXPECT_THAT(result, IsError(ErrorKind::kValidationFailed));
  EXPECT_THAT(result, HasErrorMessage("Operation would delete existing data"));
}

TEST_F(ManifestFilterManagerTest, FailAnyDeleteFailsOnDanglingDeletionVector) {
  // Dangling DVs honor fail-any-delete just like other delete branches.
  auto* metadata = table_->metadata().get();
  auto factory = MakeWriterFactory(*metadata);

  const std::string data_file_path = table_location_ + "/data/referenced.parquet";

  auto dv_file = std::make_shared<DataFile>();
  dv_file->content = DataFile::Content::kPositionDeletes;
  dv_file->file_path = table_location_ + "/delete/dv.puffin";
  dv_file->file_format = FileFormatType::kPuffin;
  dv_file->referenced_data_file = data_file_path;
  dv_file->partition = PartitionValues(std::vector<Literal>{Literal::Long(1L)});
  dv_file->file_size_in_bytes = 256;
  dv_file->record_count = 5;
  dv_file->partition_spec_id = spec_->spec_id();

  auto manifest_path = std::format("{}/metadata/dv-manifest-{}.avro", table_location_,
                                   manifest_counter_++);
  ICEBERG_UNWRAP_OR_FAIL(
      auto dv_manifest,
      WriteDeleteManifest(dv_file, /*data_seq=*/3L, file_io_, *metadata, manifest_path));

  auto deleted_data_file = std::make_shared<DataFile>();
  deleted_data_file->content = DataFile::Content::kData;
  deleted_data_file->file_path = data_file_path;
  deleted_data_file->partition = PartitionValues(std::vector<Literal>{Literal::Long(1L)});
  deleted_data_file->file_size_in_bytes = 1024;
  deleted_data_file->record_count = 50;
  deleted_data_file->partition_spec_id = spec_->spec_id();

  DataFileSet deleted_files;
  deleted_files.insert(deleted_data_file);

  ICEBERG_UNWRAP_OR_FAIL(
      auto mgr, ManifestFilterManager::Make(ManifestContent::kDeletes, file_io_));
  mgr->RemoveDanglingDeletesFor(deleted_files);
  mgr->FailAnyDelete();

  auto manifests = std::span{&dv_manifest, 1};
  auto specs = SpecsById(*metadata);
  ICEBERG_UNWRAP_OR_FAIL(auto schema, metadata->Schema());

  auto result = mgr->FilterManifests(schema, specs, manifests, factory);
  EXPECT_THAT(result, IsError(ErrorKind::kValidationFailed));
  EXPECT_THAT(result, HasErrorMessage("Operation would delete existing data"));
}

TEST_F(ManifestFilterManagerTest, RemoveDanglingDeletesForFiltersDanglingDV) {
  auto make_dv = [&](const char* name, const DataFile& referenced_file) {
    auto dv = std::make_shared<DataFile>(referenced_file);
    dv->content = DataFile::Content::kPositionDeletes;
    dv->file_path = std::format("{}/delete/{}.puffin", table_location_, name);
    dv->file_format = FileFormatType::kPuffin;
    dv->referenced_data_file = referenced_file.file_path;
    dv->content_offset = 0;
    dv->content_size_in_bytes = 10;
    return dv;
  };
  auto explicit_dv = make_dv("explicit", *file_a_);
  auto dangling_dv = make_dv("dangling", *file_b_);
  DataFileSet removed;
  removed.insert(file_b_);

  constexpr std::array cases{
      std::pair{2, false},
      std::pair{3, false},
      std::pair{3, true},
  };
  for (const auto& [format_version, delete_by_object] : cases) {
    SCOPED_TRACE(format_version);
    SCOPED_TRACE(delete_by_object);
    auto metadata = *table_->metadata();
    metadata.format_version = static_cast<int8_t>(format_version);
    auto factory = MakeWriterFactory(metadata);
    auto specs = SpecsById(metadata);
    auto manifest_path = [&](const char* name) {
      return std::format("{}/metadata/{}-{}.avro", table_location_, name,
                         manifest_counter_++);
    };
    ICEBERG_UNWRAP_OR_FAIL(
        auto manifest_a,
        WriteDeleteManifest(explicit_dv, 3L, file_io_, metadata, manifest_path("dv-a")));
    ICEBERG_UNWRAP_OR_FAIL(
        auto manifest_b,
        WriteDeleteManifest(dangling_dv, 3L, file_io_, metadata, manifest_path("dv-b")));
    const std::array manifests{manifest_a, manifest_b};

    ICEBERG_UNWRAP_OR_FAIL(
        auto mgr, ManifestFilterManager::Make(ManifestContent::kDeletes, file_io_));
    if (delete_by_object) {
      ASSERT_THAT(mgr->DeleteFile(explicit_dv), IsOk());
    }
    mgr->RemoveDanglingDeletesFor(removed);
    ICEBERG_UNWRAP_OR_FAIL(auto filtered,
                           mgr->FilterManifests(schema_, specs, manifests, factory));
    ICEBERG_UNWRAP_OR_FAIL(auto entries, ReadAllEntries(filtered, metadata));
    ASSERT_EQ(entries.size(), 2);
    EXPECT_EQ(entries[0].status,
              delete_by_object ? ManifestStatus::kDeleted : ManifestStatus::kAdded);
    EXPECT_EQ(entries[1].status,
              delete_by_object ? ManifestStatus::kAdded : ManifestStatus::kDeleted);
  }
}

TEST_F(ManifestFilterManagerTest, RemoveDanglingDeletesForKeepsNonDanglingDeletes) {
  auto* metadata = table_->metadata().get();
  auto factory = MakeWriterFactory(*metadata);

  const std::string deleted_data_file_path = table_location_ + "/data/deleted.parquet";

  auto make_delete = [&](std::string path, FileFormatType format,
                         std::optional<std::string> referenced_data_file) {
    auto f = std::make_shared<DataFile>();
    f->content = DataFile::Content::kPositionDeletes;
    f->file_path = std::move(path);
    f->file_format = format;
    f->referenced_data_file = std::move(referenced_data_file);
    f->partition = PartitionValues(std::vector<Literal>{Literal::Long(1L)});
    f->file_size_in_bytes = 256;
    f->record_count = 5;
    f->partition_spec_id = spec_->spec_id();
    return f;
  };

  auto ordinary_position_delete =
      make_delete(table_location_ + "/delete/ordinary.parquet", FileFormatType::kParquet,
                  deleted_data_file_path);
  auto dv_without_reference = make_delete(table_location_ + "/delete/no-ref.puffin",
                                          FileFormatType::kPuffin, std::nullopt);
  auto unrelated_dv =
      make_delete(table_location_ + "/delete/unrelated.puffin", FileFormatType::kPuffin,
                  table_location_ + "/data/other.parquet");

  auto manifest_path = std::format("{}/metadata/dv-keep-manifest-{}.avro",
                                   table_location_, manifest_counter_++);
  ICEBERG_UNWRAP_OR_FAIL(auto manifest,
                         WriteDeleteManifest({{ordinary_position_delete, 3L},
                                              {dv_without_reference, 3L},
                                              {unrelated_dv, 3L}},
                                             file_io_, *metadata, manifest_path));

  auto deleted_data_file = std::make_shared<DataFile>();
  deleted_data_file->content = DataFile::Content::kData;
  deleted_data_file->file_path = deleted_data_file_path;
  deleted_data_file->partition = PartitionValues(std::vector<Literal>{Literal::Long(1L)});
  deleted_data_file->file_size_in_bytes = 1024;
  deleted_data_file->record_count = 50;
  deleted_data_file->partition_spec_id = spec_->spec_id();

  DataFileSet deleted_files;
  deleted_files.insert(deleted_data_file);

  ICEBERG_UNWRAP_OR_FAIL(
      auto mgr, ManifestFilterManager::Make(ManifestContent::kDeletes, file_io_));
  mgr->RemoveDanglingDeletesFor(deleted_files);

  auto manifests = std::span{&manifest, 1};
  ICEBERG_UNWRAP_OR_FAIL(auto schema, metadata->Schema());
  ICEBERG_UNWRAP_OR_FAIL(auto result, mgr->FilterManifests(schema, SpecsById(*metadata),
                                                           manifests, factory));

  ASSERT_EQ(result.size(), 1U);
  EXPECT_EQ(result[0].manifest_path, manifest.manifest_path);
}

TEST_F(ManifestFilterManagerTest, RemoveDanglingDeletesForReplacesRemovedFileSet) {
  auto* metadata = table_->metadata().get();
  auto factory = MakeWriterFactory(*metadata);

  auto make_dv = [&](std::string path, std::string referenced_data_file) {
    auto f = std::make_shared<DataFile>();
    f->content = DataFile::Content::kPositionDeletes;
    f->file_path = std::move(path);
    f->file_format = FileFormatType::kPuffin;
    f->referenced_data_file = std::move(referenced_data_file);
    f->partition = PartitionValues(std::vector<Literal>{Literal::Long(1L)});
    f->file_size_in_bytes = 256;
    f->record_count = 5;
    f->partition_spec_id = spec_->spec_id();
    return f;
  };

  const std::string first_data = table_location_ + "/data/first.parquet";
  const std::string second_data = table_location_ + "/data/second.parquet";
  auto first_dv = make_dv(table_location_ + "/delete/first.puffin", first_data);
  auto second_dv = make_dv(table_location_ + "/delete/second.puffin", second_data);

  auto first_manifest_path =
      std::format("{}/metadata/dv-first-{}.avro", table_location_, manifest_counter_++);
  ICEBERG_UNWRAP_OR_FAIL(
      auto first_manifest,
      WriteDeleteManifest(first_dv, 3L, file_io_, *metadata, first_manifest_path));
  auto second_manifest_path =
      std::format("{}/metadata/dv-second-{}.avro", table_location_, manifest_counter_++);
  ICEBERG_UNWRAP_OR_FAIL(
      auto second_manifest,
      WriteDeleteManifest(second_dv, 3L, file_io_, *metadata, second_manifest_path));

  auto make_deleted_data = [&](std::string path) {
    auto file = std::make_shared<DataFile>();
    file->content = DataFile::Content::kData;
    file->file_path = std::move(path);
    file->partition = PartitionValues(std::vector<Literal>{Literal::Long(1L)});
    file->file_size_in_bytes = 1024;
    file->record_count = 50;
    file->partition_spec_id = spec_->spec_id();
    return file;
  };

  ICEBERG_UNWRAP_OR_FAIL(
      auto mgr, ManifestFilterManager::Make(ManifestContent::kDeletes, file_io_));
  DataFileSet first_deleted;
  first_deleted.insert(make_deleted_data(first_data));
  mgr->RemoveDanglingDeletesFor(first_deleted);

  DataFileSet second_deleted;
  second_deleted.insert(make_deleted_data(second_data));
  mgr->RemoveDanglingDeletesFor(second_deleted);

  const std::array manifests{first_manifest, second_manifest};
  ICEBERG_UNWRAP_OR_FAIL(auto schema, metadata->Schema());
  ICEBERG_UNWRAP_OR_FAIL(
      auto second_result,
      mgr->FilterManifests(schema, SpecsById(*metadata), manifests, factory));
  ASSERT_EQ(second_result.size(), 2U);
  EXPECT_EQ(second_result[0].manifest_path, first_manifest.manifest_path);
  EXPECT_NE(second_result[1].manifest_path, second_manifest.manifest_path);
  ICEBERG_UNWRAP_OR_FAIL(auto second_entries, ReadAllEntries(second_result, *metadata));

  bool saw_first_live = false;
  bool saw_second_deleted = false;
  for (const auto& entry : second_entries) {
    ASSERT_NE(entry.data_file, nullptr);
    if (entry.data_file->file_path == first_dv->file_path) {
      saw_first_live = true;
      EXPECT_NE(entry.status, ManifestStatus::kDeleted);
    } else if (entry.data_file->file_path == second_dv->file_path) {
      saw_second_deleted = true;
      EXPECT_EQ(entry.status, ManifestStatus::kDeleted);
    }
  }
  EXPECT_TRUE(saw_first_live);
  EXPECT_TRUE(saw_second_deleted);
}

TEST_F(ManifestFilterManagerTest, DeleteFileObjectMatchesDeletionVectorByContent) {
  auto metadata = *table_->metadata();
  metadata.format_version = 3;
  auto factory = MakeWriterFactory(metadata);

  auto make_dv = [&](int64_t offset) {
    auto f = std::make_shared<DataFile>();
    f->content = DataFile::Content::kPositionDeletes;
    f->file_path = table_location_ + "/delete/dv.puffin";
    f->file_format = FileFormatType::kPuffin;
    f->referenced_data_file =
        std::format("{}/data/referenced-{}.parquet", table_location_, offset);
    f->content_offset = offset;
    f->content_size_in_bytes = 10;
    f->partition = PartitionValues(std::vector<Literal>{Literal::Long(1L)});
    f->file_size_in_bytes = 256;
    f->record_count = 5;
    f->partition_spec_id = spec_->spec_id();
    return f;
  };
  auto dv0 = make_dv(0);
  auto dv1 = make_dv(10);

  auto manifest_path = std::format("{}/metadata/dv-manifest-{}.avro", table_location_,
                                   manifest_counter_++);
  ICEBERG_UNWRAP_OR_FAIL(
      auto manifest,
      WriteDeleteManifest({{dv0, 3L}, {dv1, 3L}}, file_io_, metadata, manifest_path));

  ICEBERG_UNWRAP_OR_FAIL(
      auto mgr, ManifestFilterManager::Make(ManifestContent::kDeletes, file_io_));
  EXPECT_THAT(mgr->DeleteFile(dv0), IsOk());

  auto manifests = std::span{&manifest, 1};
  ICEBERG_UNWRAP_OR_FAIL(auto schema, metadata.Schema());
  ICEBERG_UNWRAP_OR_FAIL(
      auto result, mgr->FilterManifests(schema, SpecsById(metadata), manifests, factory));

  ICEBERG_UNWRAP_OR_FAIL(auto entries, ReadAllEntries(result, metadata));
  ASSERT_EQ(entries.size(), 2U);
  for (const auto& entry : entries) {
    ASSERT_NE(entry.data_file, nullptr);
    if (entry.data_file->content_offset == 0) {
      EXPECT_EQ(entry.status, ManifestStatus::kDeleted);
    } else {
      EXPECT_EQ(entry.status, ManifestStatus::kExisting);
    }
  }
}

TEST_F(ManifestFilterManagerTest, FailMissingDeleteFileObjectUsesDeleteFileIdentity) {
  auto metadata = *table_->metadata();
  metadata.format_version = 3;
  auto factory = MakeWriterFactory(metadata);

  auto make_dv = [&](int64_t offset) {
    auto f = std::make_shared<DataFile>();
    f->content = DataFile::Content::kPositionDeletes;
    f->file_path = table_location_ + "/delete/dv.puffin";
    f->file_format = FileFormatType::kPuffin;
    f->referenced_data_file =
        std::format("{}/data/referenced-{}.parquet", table_location_, offset);
    f->content_offset = offset;
    f->content_size_in_bytes = 10;
    f->partition = PartitionValues(std::vector<Literal>{Literal::Long(1L)});
    f->file_size_in_bytes = 256;
    f->record_count = 5;
    f->partition_spec_id = spec_->spec_id();
    return f;
  };
  auto present_dv = make_dv(0);
  auto missing_dv = make_dv(10);

  auto manifest_path = std::format("{}/metadata/dv-manifest-{}.avro", table_location_,
                                   manifest_counter_++);
  ICEBERG_UNWRAP_OR_FAIL(auto manifest, WriteDeleteManifest(present_dv, 3L, file_io_,
                                                            metadata, manifest_path));

  ICEBERG_UNWRAP_OR_FAIL(
      auto mgr, ManifestFilterManager::Make(ManifestContent::kDeletes, file_io_));
  EXPECT_THAT(mgr->DeleteFile(missing_dv), IsOk());
  mgr->FailMissingDeletePaths();

  auto manifests = std::span{&manifest, 1};
  ICEBERG_UNWRAP_OR_FAIL(auto schema, metadata.Schema());
  EXPECT_THAT(mgr->FilterManifests(schema, SpecsById(metadata), manifests, factory),
              IsError(ErrorKind::kValidationFailed));
}

TEST_F(ManifestFilterManagerTest, DuplicateDeletesCountRepeatedDeletedFiles) {
  auto* metadata = table_->metadata().get();
  auto factory = MakeWriterFactory(*metadata);

  auto del_file = std::make_shared<DataFile>();
  del_file->content = DataFile::Content::kPositionDeletes;
  del_file->file_path = table_location_ + "/delete/duplicate.parquet";
  del_file->file_format = FileFormatType::kParquet;
  del_file->partition = PartitionValues(std::vector<Literal>{Literal::Long(1L)});
  del_file->file_size_in_bytes = 512;
  del_file->record_count = 10;
  del_file->partition_spec_id = spec_->spec_id();

  auto manifest_path = std::format("{}/metadata/dup-manifest-{}.avro", table_location_,
                                   manifest_counter_++);
  ICEBERG_UNWRAP_OR_FAIL(auto manifest,
                         WriteDeleteManifest({{del_file, 3L}, {del_file, 3L}}, file_io_,
                                             *metadata, manifest_path));

  ICEBERG_UNWRAP_OR_FAIL(
      auto mgr, ManifestFilterManager::Make(ManifestContent::kDeletes, file_io_));
  EXPECT_THAT(mgr->DeleteFile(del_file), IsOk());

  auto manifests = std::span{&manifest, 1};
  ICEBERG_UNWRAP_OR_FAIL(auto schema, metadata->Schema());
  ICEBERG_UNWRAP_OR_FAIL(auto result, mgr->FilterManifests(schema, SpecsById(*metadata),
                                                           manifests, factory));

  EXPECT_EQ(mgr->DeletedFiles().size(), 1U);
  EXPECT_EQ(mgr->DuplicateDeletesCount(), 1);
}

TEST_F(ManifestFilterManagerTest, DuplicateDeletesCountDoesNotCrossManifestBoundary) {
  auto* metadata = table_->metadata().get();
  auto factory = MakeWriterFactory(*metadata);

  auto del_file = std::make_shared<DataFile>();
  del_file->content = DataFile::Content::kPositionDeletes;
  del_file->file_path = table_location_ + "/delete/reused.parquet";
  del_file->file_format = FileFormatType::kParquet;
  del_file->partition = PartitionValues(std::vector<Literal>{Literal::Long(1L)});
  del_file->file_size_in_bytes = 512;
  del_file->record_count = 10;
  del_file->partition_spec_id = spec_->spec_id();

  auto first_manifest_path =
      std::format("{}/metadata/reused-a-{}.avro", table_location_, manifest_counter_++);
  ICEBERG_UNWRAP_OR_FAIL(
      auto first_manifest,
      WriteDeleteManifest(del_file, 3L, file_io_, *metadata, first_manifest_path));
  auto second_manifest_path =
      std::format("{}/metadata/reused-b-{}.avro", table_location_, manifest_counter_++);
  ICEBERG_UNWRAP_OR_FAIL(
      auto second_manifest,
      WriteDeleteManifest(del_file, 3L, file_io_, *metadata, second_manifest_path));

  ICEBERG_UNWRAP_OR_FAIL(
      auto mgr, ManifestFilterManager::Make(ManifestContent::kDeletes, file_io_));
  EXPECT_THAT(mgr->DeleteFile(del_file), IsOk());

  const std::array manifests{first_manifest, second_manifest};
  ICEBERG_UNWRAP_OR_FAIL(auto schema, metadata->Schema());
  auto specs = SpecsById(*metadata);
  ICEBERG_UNWRAP_OR_FAIL(auto result,
                         mgr->FilterManifests(schema, specs, manifests, factory));
  ICEBERG_UNWRAP_OR_FAIL(auto summary, mgr->BuildSummary(result, specs));

  EXPECT_EQ(mgr->DeletedFiles().size(), 1U);
  EXPECT_EQ(mgr->DuplicateDeletesCount(), 0);
  auto summary_map = summary.Build();
  EXPECT_EQ(summary_map.at(SnapshotSummaryFields::kRemovedDeleteFiles), "2");
  EXPECT_EQ(summary_map.count(SnapshotSummaryFields::kDeletedDuplicatedFiles), 0U);
}

}  // namespace iceberg
