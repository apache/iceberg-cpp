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

#include "iceberg/update/rewrite_manifests.h"

#include <algorithm>
#include <format>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "iceberg/avro/avro_register.h"
#include "iceberg/constants.h"
#include "iceberg/expression/expressions.h"
#include "iceberg/file_io.h"
#include "iceberg/file_reader.h"
#include "iceberg/file_writer.h"
#include "iceberg/manifest/v1_metadata_internal.h"
#include "iceberg/partition_spec.h"
#include "iceberg/schema.h"
#include "iceberg/table_metadata.h"
#include "iceberg/table_properties.h"
#include "iceberg/test/executor.h"
#include "iceberg/test/mock_catalog.h"
#include "iceberg/test/update_test_base.h"
#include "iceberg/transaction.h"
#include "iceberg/transform.h"
#include "iceberg/update/delete_files.h"
#include "iceberg/update/fast_append.h"
#include "iceberg/update/row_delta.h"
#include "iceberg/update/snapshot_manager.h"
#include "iceberg/update/update_partition_spec.h"
#include "iceberg/update/update_properties.h"
#include "iceberg/update/update_schema.h"
#include "iceberg/util/macros.h"

namespace iceberg {

namespace {

class TestRewriteManifests : public RewriteManifests {
 public:
  static Result<std::shared_ptr<TestRewriteManifests>> Make(
      const std::shared_ptr<Table>& table) {
    ICEBERG_ASSIGN_OR_RAISE(auto ctx,
                            TransactionContext::Make(table, TransactionKind::kUpdate));
    return std::shared_ptr<TestRewriteManifests>(
        new TestRewriteManifests(table->full_name(), std::move(ctx)));
  }

  Result<std::vector<ManifestFile>> ApplyForTest(
      const TableMetadata& metadata, const std::shared_ptr<Snapshot>& snapshot) {
    return RewriteManifests::Apply(metadata, snapshot);
  }

 private:
  TestRewriteManifests(std::string table_name, std::shared_ptr<TransactionContext> ctx)
      : RewriteManifests(std::move(table_name), std::move(ctx)) {}
};

struct ManifestReadState {
  std::unordered_set<std::string> source_paths;
  std::mutex mutex;
  int open_readers = 0;
  int max_open_readers = 0;
  int opened_readers = 0;
  int64_t unread_entries = 0;
  int64_t max_unread_entries = 0;
  int64_t processed_entries = 0;
  bool fail_after_first_batch = false;
};

class TrackingManifestReader : public Reader {
 public:
  TrackingManifestReader(std::unique_ptr<Reader> delegate,
                         std::shared_ptr<ManifestReadState> state)
      : delegate_(std::move(delegate)), state_(std::move(state)) {}

  ~TrackingManifestReader() override { Release(); }

  Status Open(const ReaderOptions& options) override {
    auto read_options = options;
    const bool track = state_->source_paths.contains(options.path);
    if (track) {
      read_options.properties.Set(ReaderProperties::kBatchSize, int64_t{2});
    }
    ICEBERG_RETURN_UNEXPECTED(delegate_->Open(read_options));
    if (track) {
      std::lock_guard lock(state_->mutex);
      tracked_ = true;
      ++state_->opened_readers;
      state_->max_open_readers =
          std::max(state_->max_open_readers, ++state_->open_readers);
    }
    return {};
  }

  Status Close() override {
    Release();
    return delegate_->Close();
  }

  Result<std::optional<ArrowArray>> Next() override {
    if (tracked_ && state_->fail_after_first_batch && read_batch_) {
      return IOError("Injected streaming manifest read failure");
    }
    ICEBERG_ASSIGN_OR_RAISE(auto batch, delegate_->Next());
    if (tracked_ && batch.has_value()) {
      read_batch_ = true;
      std::lock_guard lock(state_->mutex);
      state_->unread_entries += batch->length;
      state_->max_unread_entries =
          std::max(state_->max_unread_entries, state_->unread_entries);
    }
    return batch;
  }

  Result<ArrowSchema> Schema() override { return delegate_->Schema(); }

  Result<std::unordered_map<std::string, std::string>> Metadata() override {
    return delegate_->Metadata();
  }

 private:
  void Release() {
    if (tracked_) {
      std::lock_guard lock(state_->mutex);
      --state_->open_readers;
      tracked_ = false;
    }
  }

  std::unique_ptr<Reader> delegate_;
  std::shared_ptr<ManifestReadState> state_;
  bool tracked_ = false;
  bool read_batch_ = false;
};

class ScopedManifestReadTracking {
 public:
  explicit ScopedManifestReadTracking(std::shared_ptr<ManifestReadState> state)
      : previous_(ReaderFactoryRegistry::GetFactory(FileFormatType::kAvro)) {
    ReaderFactoryRegistry::GetFactory(FileFormatType::kAvro) =
        [factory = previous_,
         state = std::move(state)]() -> Result<std::unique_ptr<Reader>> {
      ICEBERG_ASSIGN_OR_RAISE(auto reader, factory());
      return std::make_unique<TrackingManifestReader>(std::move(reader), state);
    };
  }

  ~ScopedManifestReadTracking() {
    ReaderFactoryRegistry::GetFactory(FileFormatType::kAvro) = std::move(previous_);
  }

 private:
  ReaderFactory previous_;
};

class FailingManifestFlushWriter : public Writer {
 public:
  explicit FailingManifestFlushWriter(std::unique_ptr<Writer> delegate)
      : delegate_(std::move(delegate)) {}

  Status Open(const WriterOptions& options) override { return delegate_->Open(options); }

  Status Close() override { return delegate_->Close(); }

  Status Write(ArrowArray* data) override {
    if (data->release != nullptr) {
      data->release(data);
    }
    return IOError("Injected rewrite manifest flush failure");
  }

  Result<Metrics> metrics() override { return delegate_->metrics(); }

  Result<int64_t> length() override { return delegate_->length(); }

  std::vector<int64_t> split_offsets() override { return delegate_->split_offsets(); }

 private:
  std::unique_ptr<Writer> delegate_;
};

class ScopedManifestFlushFailure {
 public:
  ScopedManifestFlushFailure()
      : previous_(WriterFactoryRegistry::GetFactory(FileFormatType::kAvro)) {
    WriterFactoryRegistry::GetFactory(FileFormatType::kAvro) =
        [factory = previous_]() -> Result<std::unique_ptr<Writer>> {
      ICEBERG_ASSIGN_OR_RAISE(auto writer, factory());
      return std::make_unique<FailingManifestFlushWriter>(std::move(writer));
    };
  }

  ~ScopedManifestFlushFailure() {
    WriterFactoryRegistry::GetFactory(FileFormatType::kAvro) = std::move(previous_);
  }

 private:
  WriterFactory previous_;
};

struct ManifestWriteFailureState {
  int manifest_output_count = 0;
  int fail_on_manifest_output = 0;
  int manifest_close_count = 0;
  int fail_on_manifest_close = 0;
  int throw_on_manifest_close = 0;
  std::vector<std::string> manifest_outputs;
  std::vector<std::string> manifest_close_attempts;
  std::vector<std::string> deleted_files;
  std::unordered_set<std::string> open_manifest_paths;
  std::vector<std::string> deleted_open_files;
};

class ManifestWriteFailureOutputStream : public PositionOutputStream {
 public:
  ManifestWriteFailureOutputStream(std::unique_ptr<PositionOutputStream> delegate,
                                   std::string location,
                                   std::shared_ptr<ManifestWriteFailureState> state)
      : delegate_(std::move(delegate)),
        location_(std::move(location)),
        state_(std::move(state)) {
    state_->open_manifest_paths.insert(location_);
  }

  Result<int64_t> Position() const override { return delegate_->Position(); }

  Result<int64_t> StoredLength() const override { return delegate_->StoredLength(); }

  Status Write(std::span<const std::byte> data) override {
    return delegate_->Write(data);
  }

  Status Flush() override { return delegate_->Flush(); }

  Status Close() override {
    if (closed_) {
      return {};
    }
    closed_ = true;
    state_->manifest_close_attempts.push_back(location_);
    ++state_->manifest_close_count;
    ICEBERG_RETURN_UNEXPECTED(delegate_->Close());
    state_->open_manifest_paths.erase(location_);
    if (state_->manifest_close_count == state_->throw_on_manifest_close) {
      throw std::runtime_error("Injected rewrite manifest close exception");
    }
    if (state_->manifest_close_count == state_->fail_on_manifest_close) {
      return IOError("Injected rewrite manifest close failure");
    }
    return {};
  }

 private:
  std::unique_ptr<PositionOutputStream> delegate_;
  std::string location_;
  std::shared_ptr<ManifestWriteFailureState> state_;
  bool closed_{false};
};

class ManifestWriteFailureOutputFile : public OutputFile {
 public:
  ManifestWriteFailureOutputFile(std::unique_ptr<OutputFile> delegate,
                                 std::string location,
                                 std::shared_ptr<ManifestWriteFailureState> state)
      : delegate_(std::move(delegate)),
        location_(std::move(location)),
        state_(std::move(state)) {}

  std::string_view location() const override { return location_; }

  Result<std::unique_ptr<PositionOutputStream>> Create() override {
    ICEBERG_ASSIGN_OR_RAISE(auto stream, delegate_->Create());
    return std::make_unique<ManifestWriteFailureOutputStream>(std::move(stream),
                                                              location_, state_);
  }

  Result<std::unique_ptr<PositionOutputStream>> CreateOrOverwrite() override {
    ICEBERG_ASSIGN_OR_RAISE(auto stream, delegate_->CreateOrOverwrite());
    return std::make_unique<ManifestWriteFailureOutputStream>(std::move(stream),
                                                              location_, state_);
  }

 private:
  std::unique_ptr<OutputFile> delegate_;
  std::string location_;
  std::shared_ptr<ManifestWriteFailureState> state_;
};

class ManifestWriteFailureFileIO : public FileIO {
 public:
  ManifestWriteFailureFileIO(std::shared_ptr<FileIO> delegate,
                             std::string metadata_location,
                             std::shared_ptr<ManifestWriteFailureState> state)
      : delegate_(std::move(delegate)),
        metadata_location_(std::move(metadata_location)),
        state_(std::move(state)) {}

  Result<std::unique_ptr<InputFile>> NewInputFile(std::string file_location) override {
    return delegate_->NewInputFile(std::move(file_location));
  }

  Result<std::unique_ptr<InputFile>> NewInputFile(std::string file_location,
                                                  size_t length) override {
    return delegate_->NewInputFile(std::move(file_location), length);
  }

  Result<std::unique_ptr<OutputFile>> NewOutputFile(std::string file_location) override {
    const bool is_manifest_output = IsManifestOutput(file_location);
    if (is_manifest_output) {
      state_->manifest_outputs.push_back(file_location);
      ++state_->manifest_output_count;
      if (state_->manifest_output_count == state_->fail_on_manifest_output) {
        return IOError("Injected rewrite manifest writer failure");
      }
    }
    ICEBERG_ASSIGN_OR_RAISE(auto output_file, delegate_->NewOutputFile(file_location));
    if (is_manifest_output) {
      return std::make_unique<ManifestWriteFailureOutputFile>(
          std::move(output_file), std::move(file_location), state_);
    }
    return output_file;
  }

  Status DeleteFile(const std::string& file_location) override {
    if (state_->open_manifest_paths.contains(file_location)) {
      state_->deleted_open_files.push_back(file_location);
    }
    state_->deleted_files.push_back(file_location);
    return delegate_->DeleteFile(file_location);
  }

  Status DeleteFiles(const std::vector<std::string>& file_locations) override {
    state_->deleted_files.insert(state_->deleted_files.end(), file_locations.begin(),
                                 file_locations.end());
    return delegate_->DeleteFiles(file_locations);
  }

 private:
  bool IsManifestOutput(const std::string& file_location) const {
    return file_location.starts_with(metadata_location_) &&
           file_location.ends_with(".avro");
  }

  std::shared_ptr<FileIO> delegate_;
  std::string metadata_location_;
  std::shared_ptr<ManifestWriteFailureState> state_;
};

}  // namespace

class RewriteManifestsTest : public MinimalUpdateTestBase,
                             public ::testing::WithParamInterface<int8_t> {
 protected:
  static void SetUpTestSuite() { avro::RegisterAll(); }

  void SetUp() override {
    MinimalUpdateTestBase::SetUp();

    ICEBERG_UNWRAP_OR_FAIL(spec_, table_->spec());
    ICEBERG_UNWRAP_OR_FAIL(schema_, table_->schema());
    file_a_ = MakeDataFile("a", 10, 100, 1);
    file_b_ = MakeDataFile("b", 20, 200, 2);
    file_c_ = MakeDataFile("c", 30, 300, 3);
    file_d_ = MakeDataFile("d", 40, 400, 4);
  }

  int8_t format_version() const override { return GetParam(); }

  std::shared_ptr<DataFile> MakeDataFile(const std::string& name, int64_t record_count,
                                         int64_t size, int64_t partition_value) {
    return MakeDataFile(name, spec_, record_count, size,
                        {Literal::Long(partition_value)});
  }

  std::shared_ptr<DataFile> MakeDataFile(const std::string& name,
                                         std::shared_ptr<PartitionSpec> spec,
                                         int64_t record_count, int64_t size,
                                         std::vector<Literal> partition_values) {
    auto file = std::make_shared<DataFile>();
    file->content = DataFile::Content::kData;
    file->file_path = std::format("{}/data/{}.parquet", table_location_, name);
    file->file_format = FileFormatType::kParquet;
    file->partition = PartitionValues(std::move(partition_values));
    file->record_count = record_count;
    file->file_size_in_bytes = size;
    file->partition_spec_id = spec->spec_id();
    return file;
  }

  std::shared_ptr<DataFile> MakeDeleteFile(
      const std::string& name, int64_t partition_value,
      std::optional<std::string> referenced_data_file = std::nullopt) {
    auto file = MakeDataFile(name, 7, 50, partition_value);
    file->content = DataFile::Content::kPositionDeletes;
    file->file_path = std::format("{}/delete/{}.parquet", table_location_, name);
    if (table_->metadata()->format_version >= 3) {
      file->file_format = FileFormatType::kPuffin;
      file->referenced_data_file = referenced_data_file.value_or(file_a_->file_path);
      file->content_offset = 0;
      file->content_size_in_bytes = 10;
    }
    return file;
  }

  std::shared_ptr<DataFile> MakeEqualityDeleteFile(const std::string& name,
                                                   int64_t partition_value) {
    auto file = MakeDataFile(name, /*record_count=*/1, /*size=*/10, partition_value);
    file->content = DataFile::Content::kEqualityDeletes;
    file->file_path = std::format("{}/delete/{}.parquet", table_location_, name);
    file->equality_ids = {1};
    return file;
  }

  Status AppendFiles(std::vector<std::shared_ptr<DataFile>> files) {
    ICEBERG_ASSIGN_OR_RAISE(auto append, table_->NewFastAppend());
    for (const auto& file : files) {
      append->AppendFile(file);
    }
    ICEBERG_RETURN_UNEXPECTED(append->Commit());
    return table_->Refresh();
  }

  Status AppendDeleteFiles(std::vector<std::shared_ptr<DataFile>> files) {
    ICEBERG_ASSIGN_OR_RAISE(auto row_delta, table_->NewRowDelta());
    for (const auto& file : files) {
      row_delta->AddDeletes(file);
    }
    ICEBERG_RETURN_UNEXPECTED(row_delta->Commit());
    return table_->Refresh();
  }

  Status RemoveDeleteFiles(std::vector<std::shared_ptr<DataFile>> files) {
    ICEBERG_ASSIGN_OR_RAISE(auto row_delta, table_->NewRowDelta());
    for (const auto& file : files) {
      row_delta->RemoveDeletes(file);
    }
    ICEBERG_RETURN_UNEXPECTED(row_delta->Commit());
    return table_->Refresh();
  }

  void SetSnapshotIdInheritanceEnabled() {
    ICEBERG_UNWRAP_OR_FAIL(auto props, table_->NewUpdateProperties());
    props->Set(std::string(TableProperties::kSnapshotIdInheritanceEnabled.key()), "true");
    EXPECT_THAT(props->Commit(), IsOk());
    EXPECT_THAT(table_->Refresh(), IsOk());
  }

  void ReplayV1ReplacementAfterUpgrade(bool inherit_snapshot_id) {
    if (format_version() != 1) {
      GTEST_SKIP() << "This regression starts from a v1 table";
    }

    ASSERT_THAT(AppendFiles({file_a_, file_b_}), IsOk());
    if (inherit_snapshot_id) {
      SetSnapshotIdInheritanceEnabled();
    }
    ICEBERG_UNWRAP_OR_FAIL(auto snapshot, table_->current_snapshot());
    ICEBERG_UNWRAP_OR_FAIL(auto before, CurrentManifests());
    ASSERT_EQ(before.size(), 1U);
    ICEBERG_UNWRAP_OR_FAIL(auto replacement, WriteExistingManifest("legacy-replacement",
                                                                   snapshot->snapshot_id,
                                                                   {file_a_, file_b_}));
    if (inherit_snapshot_id) {
      replacement.added_snapshot_id.reset();
    }

    ICEBERG_UNWRAP_OR_FAIL(auto txn, table_->NewTransaction());
    ICEBERG_UNWRAP_OR_FAIL(auto rewrite, txn->NewRewriteManifests());
    rewrite->DeleteManifest(before[0]).AddManifest(replacement);
    ASSERT_THAT(rewrite->Commit(), IsOk());

    ICEBERG_UNWRAP_OR_FAIL(auto props, table_->NewUpdateProperties());
    props->Set(std::string(TableProperties::kFormatVersion.key()), "2");
    ASSERT_THAT(props->Commit(), IsOk());
    ASSERT_THAT(table_->Refresh(), IsOk());
    ASSERT_THAT(txn->Commit(), IsOk());

    ICEBERG_UNWRAP_OR_FAIL(auto after, CurrentManifests());
    ASSERT_EQ(after.size(), 1U);
    EXPECT_NE(after[0].manifest_path, replacement.manifest_path);
    EXPECT_TRUE(FileExists(replacement.manifest_path));
    ICEBERG_UNWRAP_OR_FAIL(auto entries, ReadManifestEntries(after[0]));
    ASSERT_EQ(entries.size(), 2U);
    for (const auto& entry : entries) {
      EXPECT_EQ(entry.status, ManifestStatus::kExisting);
      EXPECT_EQ(entry.snapshot_id, snapshot->snapshot_id);
      EXPECT_EQ(entry.sequence_number, std::make_optional<int64_t>(0));
      EXPECT_EQ(entry.file_sequence_number, std::make_optional<int64_t>(0));
    }
    ICEBERG_UNWRAP_OR_FAIL(auto rewritten_snapshot, table_->current_snapshot());
    ValidateSummary(rewritten_snapshot, /*replaced=*/1, /*kept=*/0, /*created=*/1,
                    /*entry_count=*/0);

    ICEBERG_UNWRAP_OR_FAIL(auto remove, table_->NewDeleteFiles());
    remove->DeleteFile(file_a_);
    ASSERT_THAT(remove->Commit(), IsOk());
  }

  void SetManifestMergeEnabled(bool enabled) {
    ICEBERG_UNWRAP_OR_FAIL(auto props, table_->NewUpdateProperties());
    props->Set(std::string(TableProperties::kManifestMergeEnabled.key()),
               enabled ? "true" : "false");
    EXPECT_THAT(props->Commit(), IsOk());
    EXPECT_THAT(table_->Refresh(), IsOk());
  }

  void SetCommitRetryProperties(int32_t retries) {
    ICEBERG_UNWRAP_OR_FAIL(auto props, table_->NewUpdateProperties());
    props->Set(std::string(TableProperties::kCommitNumRetries.key()),
               std::to_string(retries));
    props->Set(std::string(TableProperties::kCommitMinRetryWaitMs.key()), "1");
    props->Set(std::string(TableProperties::kCommitMaxRetryWaitMs.key()), "1");
    props->Set(std::string(TableProperties::kCommitTotalRetryTimeMs.key()), "1000");
    EXPECT_THAT(props->Commit(), IsOk());
    EXPECT_THAT(table_->Refresh(), IsOk());
  }

  void BindTableWithFailingCommits(int failures) {
    auto mock_catalog = std::make_shared<::testing::NiceMock<MockCatalog>>();
    std::weak_ptr<::testing::NiceMock<MockCatalog>> weak_catalog = mock_catalog;

    ON_CALL(*mock_catalog, LoadTable(::testing::_))
        .WillByDefault([this, weak_catalog](const TableIdentifier& identifier)
                           -> Result<std::shared_ptr<Table>> {
          ICEBERG_ASSIGN_OR_RAISE(auto loaded, catalog_->LoadTable(identifier));
          auto catalog = weak_catalog.lock();
          ICEBERG_PRECHECK(catalog != nullptr, "Mock catalog expired");
          return Table::Make(loaded->name(), loaded->metadata(),
                             std::string(loaded->metadata_file_location()), loaded->io(),
                             catalog);
        });

    ON_CALL(*mock_catalog, UpdateTable(::testing::_, ::testing::_, ::testing::_))
        .WillByDefault(
            [this, weak_catalog, failures](
                const TableIdentifier& identifier,
                const std::vector<std::unique_ptr<TableRequirement>>& requirements,
                const std::vector<std::unique_ptr<TableUpdate>>& updates) mutable
                -> Result<std::shared_ptr<Table>> {
              if (failures-- > 0) {
                return CommitFailed("Injected failure");
              }
              ICEBERG_ASSIGN_OR_RAISE(
                  auto updated, catalog_->UpdateTable(identifier, requirements, updates));
              auto catalog = weak_catalog.lock();
              ICEBERG_PRECHECK(catalog != nullptr, "Mock catalog expired");
              return Table::Make(updated->name(), updated->metadata(),
                                 std::string(updated->metadata_file_location()),
                                 updated->io(), catalog);
            });

    ICEBERG_UNWRAP_OR_FAIL(auto bound_table,
                           Table::Make(table_->name(), table_->metadata(),
                                       std::string(table_->metadata_file_location()),
                                       table_->io(), mock_catalog));
    table_ = std::move(bound_table);
    mock_catalog_ = std::move(mock_catalog);
  }

  void BindTableWithFileIO(std::shared_ptr<FileIO> file_io) {
    ICEBERG_UNWRAP_OR_FAIL(auto bound_table,
                           Table::Make(table_->name(), table_->metadata(),
                                       std::string(table_->metadata_file_location()),
                                       std::move(file_io), catalog_));
    table_ = std::move(bound_table);
  }

  void ValidateSummary(const std::shared_ptr<Snapshot>& snapshot, int replaced, int kept,
                       int created, int entry_count) {
    ASSERT_NE(snapshot, nullptr);
    const auto& summary = snapshot->summary;
    EXPECT_THAT(summary, ::testing::Contains(::testing::Pair(
                             std::string(SnapshotSummaryFields::kManifestsReplaced),
                             std::to_string(replaced))));
    EXPECT_THAT(summary, ::testing::Contains(::testing::Pair(
                             std::string(SnapshotSummaryFields::kManifestsKept),
                             std::to_string(kept))));
    EXPECT_THAT(summary, ::testing::Contains(::testing::Pair(
                             std::string(SnapshotSummaryFields::kManifestsCreated),
                             std::to_string(created))));
    EXPECT_THAT(summary, ::testing::Contains(::testing::Pair(
                             std::string(SnapshotSummaryFields::kEntriesProcessed),
                             std::to_string(entry_count))));
  }

  void MatchNumberOfManifestFileWithSpecId(std::span<const ManifestFile> manifests,
                                           int32_t partition_spec_id,
                                           int expected_manifest_count) {
    const auto matched_manifest_count = std::ranges::count_if(
        manifests, [partition_spec_id](const ManifestFile& manifest) {
          return manifest.partition_spec_id == partition_spec_id;
        });
    EXPECT_EQ(matched_manifest_count, expected_manifest_count);
  }

  bool FileExists(const std::string& path) {
    auto input_file = file_io_->NewInputFile(path);
    if (!input_file.has_value()) {
      return false;
    }
    return input_file.value()->Size().has_value();
  }

  Result<const ManifestFile*> ManifestContainingPath(
      std::span<const ManifestFile> manifests, const std::string& path) {
    for (const auto& manifest : manifests) {
      ICEBERG_ASSIGN_OR_RAISE(auto entries, ReadManifestEntries(manifest));
      for (const auto& entry : entries) {
        if (entry.data_file != nullptr && entry.data_file->file_path == path) {
          return &manifest;
        }
      }
    }
    return NotFound("Manifest containing path {} is not found", path);
  }

  void ExpectManifestEntryContents(const ManifestFile& manifest,
                                   std::vector<std::string> expected_paths,
                                   std::vector<DataFile::Content> expected_contents) {
    ASSERT_EQ(expected_contents.size(), expected_paths.size());

    ICEBERG_UNWRAP_OR_FAIL(auto entries, ReadManifestEntries(manifest));
    ASSERT_EQ(entries.size(), expected_paths.size());

    std::vector<std::pair<std::string, DataFile::Content>> actual;
    actual.reserve(entries.size());
    for (const auto& entry : entries) {
      ASSERT_NE(entry.data_file, nullptr);
      actual.emplace_back(entry.data_file->file_path, entry.data_file->content);
    }

    std::vector<std::pair<std::string, DataFile::Content>> expected;
    expected.reserve(expected_paths.size());
    for (size_t i = 0; i < expected_paths.size(); ++i) {
      expected.emplace_back(std::move(expected_paths[i]), expected_contents[i]);
    }
    EXPECT_THAT(actual, ::testing::UnorderedElementsAreArray(expected));
  }

  Result<std::vector<ManifestFile>> CurrentManifests() {
    ICEBERG_RETURN_UNEXPECTED(table_->Refresh());
    ICEBERG_ASSIGN_OR_RAISE(auto snapshot, table_->current_snapshot());
    SnapshotReader reader(snapshot.get());
    ICEBERG_ASSIGN_OR_RAISE(auto manifests, reader.DataManifests(file_io_));
    return std::vector<ManifestFile>(manifests.begin(), manifests.end());
  }

  Result<std::vector<ManifestFile>> CurrentDeleteManifests() {
    ICEBERG_RETURN_UNEXPECTED(table_->Refresh());
    ICEBERG_ASSIGN_OR_RAISE(auto snapshot, table_->current_snapshot());
    SnapshotReader reader(snapshot.get());
    ICEBERG_ASSIGN_OR_RAISE(auto manifests, reader.DeleteManifests(file_io_));
    return std::vector<ManifestFile>(manifests.begin(), manifests.end());
  }

  Result<ManifestFile> WriteExistingManifest(
      const std::string& name, const std::vector<ManifestEntry>& entries,
      ManifestContent content = ManifestContent::kData,
      std::shared_ptr<PartitionSpec> manifest_spec = nullptr) {
    auto path = std::format("{}/metadata/{}.avro", table_location_, name);
    auto spec = manifest_spec != nullptr ? std::move(manifest_spec) : spec_;
    ICEBERG_ASSIGN_OR_RAISE(
        auto writer,
        ManifestWriter::MakeWriter(table_->metadata()->format_version, kInvalidSnapshotId,
                                   path, file_io_, spec, schema_, content));
    for (const auto& entry : entries) {
      ICEBERG_RETURN_UNEXPECTED(writer->WriteExistingEntry(entry));
    }
    ICEBERG_RETURN_UNEXPECTED(writer->Close());
    return writer->ToManifestFile();
  }

  Result<ManifestFile> WriteExistingManifest(
      const std::string& name,
      const std::vector<std::pair<std::shared_ptr<DataFile>, int64_t>>& files,
      ManifestContent content = ManifestContent::kData,
      std::shared_ptr<PartitionSpec> manifest_spec = nullptr) {
    ICEBERG_ASSIGN_OR_RAISE(auto manifests, content == ManifestContent::kData
                                                ? CurrentManifests()
                                                : CurrentDeleteManifests());
    ICEBERG_ASSIGN_OR_RAISE(auto original_entries, ReadManifestEntries(manifests));
    std::vector<ManifestEntry> entries;
    for (const auto& [file, snapshot_id] : files) {
      auto original = std::ranges::find_if(original_entries, [&](const auto& entry) {
        return entry.IsAlive() && entry.snapshot_id == snapshot_id &&
               entry.data_file != nullptr &&
               entry.data_file->file_path == file->file_path;
      });
      ICEBERG_CHECK(original != original_entries.end(),
                    "Cannot find original entry for {} in snapshot {}", file->file_path,
                    snapshot_id);
      entries.push_back(*original);
    }
    return WriteExistingManifest(name, entries, content, std::move(manifest_spec));
  }

  Result<ManifestFile> WriteExistingManifest(
      const std::string& name, int64_t snapshot_id,
      const std::vector<std::shared_ptr<DataFile>>& files,
      ManifestContent content = ManifestContent::kData,
      std::shared_ptr<PartitionSpec> manifest_spec = nullptr) {
    std::vector<std::pair<std::shared_ptr<DataFile>, int64_t>> files_with_snapshots;
    for (const auto& file : files) {
      files_with_snapshots.emplace_back(file, snapshot_id);
    }
    return WriteExistingManifest(name, files_with_snapshots, content,
                                 std::move(manifest_spec));
  }

  struct ExistingManifestEntry {
    std::shared_ptr<DataFile> file;
    int64_t snapshot_id;
    int64_t data_sequence_number;
    int64_t file_sequence_number;
  };

  Result<ManifestFile> WriteExistingDeleteManifest(
      const std::string& name, const std::vector<ExistingManifestEntry>& entries) {
    auto path = std::format("{}/metadata/{}.avro", table_location_, name);
    ICEBERG_ASSIGN_OR_RAISE(
        auto writer, ManifestWriter::MakeWriter(table_->metadata()->format_version,
                                                kInvalidSnapshotId, path, file_io_, spec_,
                                                schema_, ManifestContent::kDeletes));
    for (const auto& entry : entries) {
      ICEBERG_RETURN_UNEXPECTED(writer->WriteExistingEntry(entry.file, entry.snapshot_id,
                                                           entry.data_sequence_number,
                                                           entry.file_sequence_number));
    }
    ICEBERG_RETURN_UNEXPECTED(writer->Close());
    return writer->ToManifestFile();
  }

  Result<ManifestFile> WriteAddedManifest(
      const std::string& name, const std::vector<std::shared_ptr<DataFile>>& files,
      std::optional<int64_t> entry_snapshot_id = std::nullopt,
      std::optional<int64_t> data_sequence_number = std::nullopt) {
    auto path = std::format("{}/metadata/{}.avro", table_location_, name);
    ICEBERG_ASSIGN_OR_RAISE(
        auto writer, ManifestWriter::MakeWriter(table_->metadata()->format_version,
                                                entry_snapshot_id, path, file_io_, spec_,
                                                schema_, ManifestContent::kData));
    for (const auto& file : files) {
      ICEBERG_RETURN_UNEXPECTED(writer->WriteAddedEntry(file, data_sequence_number));
    }
    ICEBERG_RETURN_UNEXPECTED(writer->Close());
    ICEBERG_ASSIGN_OR_RAISE(auto manifest, writer->ToManifestFile());
    manifest.added_snapshot_id = kInvalidSnapshotId;
    return manifest;
  }

  Result<ManifestFile> WriteDeletedManifest(
      const std::string& name, const std::vector<std::shared_ptr<DataFile>>& files,
      std::optional<int64_t> entry_snapshot_id = std::nullopt,
      int64_t data_sequence_number = TableMetadata::kInitialSequenceNumber) {
    auto path = std::format("{}/metadata/{}.avro", table_location_, name);
    ICEBERG_ASSIGN_OR_RAISE(
        auto writer, ManifestWriter::MakeWriter(table_->metadata()->format_version,
                                                entry_snapshot_id, path, file_io_, spec_,
                                                schema_, ManifestContent::kData));
    for (const auto& file : files) {
      ICEBERG_RETURN_UNEXPECTED(writer->WriteDeletedEntry(file, data_sequence_number));
    }
    ICEBERG_RETURN_UNEXPECTED(writer->Close());
    return writer->ToManifestFile();
  }

  std::shared_ptr<PartitionSpec> spec_;
  std::shared_ptr<Schema> schema_;
  std::shared_ptr<DataFile> file_a_;
  std::shared_ptr<DataFile> file_b_;
  std::shared_ptr<DataFile> file_c_;
  std::shared_ptr<DataFile> file_d_;
  std::shared_ptr<::testing::NiceMock<MockCatalog>> mock_catalog_;
};

TEST_P(RewriteManifestsTest, RewritesCachedManifestListAndEntries) {
  auto& io = static_cast<FileIOWithProperties<arrow::ArrowFileSystemFileIO>&>(*file_io_);
  io.config["io.manifest.cache-enabled"] = "true";
  ASSERT_THAT(AppendFiles({file_a_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, table_->current_snapshot());
  SnapshotReader reader(snapshot.get());
  const auto& manifest_io = internal::ManifestIO(*table_);
  ICEBERG_UNWRAP_OR_FAIL(auto manifests, reader.Manifests(manifest_io));
  ASSERT_EQ(manifests.size(), 1);
  const auto& path = manifests.front().manifest_path;
  ASSERT_THAT(manifest_io->ReadFile(path, std::nullopt), IsOk());
  ASSERT_THAT(file_io_->DeleteFile(snapshot->manifest_list), IsOk());
  ASSERT_THAT(file_io_->DeleteFile(path), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto txn, table_->NewTransaction());
  ICEBERG_UNWRAP_OR_FAIL(auto rewrite, txn->NewRewriteManifests());
  rewrite->ClusterBy([](const DataFile&) { return ""; });
  ASSERT_THAT(rewrite->Commit(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto rewritten, txn->current().Snapshot());
  SnapshotReader rewritten_reader(rewritten.get());
  ICEBERG_UNWRAP_OR_FAIL(auto result, rewritten_reader.Manifests(file_io_));
  ASSERT_EQ(result.size(), 1);
  EXPECT_NE(result.front().manifest_path, path);
  ExpectManifestEntriesWithSnapshotIds(result.front(), {file_a_->file_path},
                                       {ManifestStatus::kExisting},
                                       {snapshot->snapshot_id});
  EXPECT_THAT(txn->Abort(), IsOk());
}

TEST_P(RewriteManifestsTest, RewriteManifestsAppendedDirectly) {
  SetSnapshotIdInheritanceEnabled();
  ICEBERG_UNWRAP_OR_FAIL(auto new_manifest,
                         WriteAddedManifest("manifest-file-1", {file_a_}));

  ICEBERG_UNWRAP_OR_FAIL(auto append, table_->NewFastAppend());
  append->AppendManifest(new_manifest);
  EXPECT_THAT(append->Commit(), IsOk());
  EXPECT_THAT(table_->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto append_snapshot, table_->current_snapshot());
  const int64_t append_snapshot_id = append_snapshot->snapshot_id;

  ICEBERG_UNWRAP_OR_FAIL(auto before, CurrentManifests());
  ASSERT_EQ(before.size(), 1U);

  ICEBERG_UNWRAP_OR_FAIL(auto rewrite, table_->NewRewriteManifests());
  rewrite->ClusterBy([](const DataFile&) { return ""; });
  EXPECT_THAT(rewrite->Commit(), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto manifests, CurrentManifests());
  ASSERT_EQ(manifests.size(), 1U);
  ExpectManifestEntriesWithSnapshotIds(manifests[0], {file_a_->file_path},
                                       {ManifestStatus::kExisting}, {append_snapshot_id});
}

TEST_P(RewriteManifestsTest, FactoryResultCanCommitDirectly) {
  ASSERT_THAT(AppendFiles({file_a_, file_b_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto original, table_->current_snapshot());
  ICEBERG_UNWRAP_OR_FAIL(auto ctx,
                         TransactionContext::Make(table_, TransactionKind::kUpdate));
  ICEBERG_UNWRAP_OR_FAIL(auto rewrite,
                         RewriteManifests::Make(table_->name().name, std::move(ctx)));
  rewrite->ClusterBy([](const DataFile&) { return ""; });
  ASSERT_THAT(rewrite->Commit(), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto manifests, CurrentManifests());
  ASSERT_EQ(manifests.size(), 1U);
  ExpectManifestEntriesWithSnapshotIds(
      manifests[0], {file_a_->file_path, file_b_->file_path},
      {ManifestStatus::kExisting, ManifestStatus::kExisting},
      {original->snapshot_id, original->snapshot_id});
}

TEST_P(RewriteManifestsTest, StreamsEntriesWithBoundedReaders) {
  ICEBERG_UNWRAP_OR_FAIL(auto append, table_->NewFastAppend());
  std::vector<std::string> expected_paths;
  for (int i = 0; i < 40; ++i) {
    std::vector<std::shared_ptr<DataFile>> files;
    for (int j = 0; j < 3; ++j) {
      auto file = MakeDataFile(std::format("stream-{}-{}", i, j), 1, 10, i);
      files.push_back(file);
      expected_paths.push_back(file->file_path);
    }
    ICEBERG_UNWRAP_OR_FAIL(auto manifest,
                           WriteAddedManifest(std::format("stream-{}", i), files));
    append->AppendManifest(manifest);
  }
  ASSERT_THAT(append->Commit(), IsOk());

  for (bool use_executor : {false, true}) {
    SCOPED_TRACE(use_executor);
    ICEBERG_UNWRAP_OR_FAIL(auto before, CurrentManifests());
    auto state = std::make_shared<ManifestReadState>();
    for (const auto& manifest : before) {
      state->source_paths.insert(manifest.manifest_path);
    }
    {
      test::ThreadExecutor executor;
      ScopedManifestReadTracking tracking(state);
      ICEBERG_UNWRAP_OR_FAIL(auto rewrite, table_->NewRewriteManifests());
      rewrite->ClusterBy([state](const DataFile& file) {
        std::lock_guard lock(state->mutex);
        --state->unread_entries;
        ++state->processed_entries;
        return file.file_path.substr(0, file.file_path.find_last_of('-'));
      });
      if (use_executor) {
        rewrite->ScanManifestsWith(executor);
      }
      ASSERT_THAT(rewrite->Commit(), IsOk());
      if (use_executor) {
        EXPECT_GT(executor.submit_count(), 0);
      }
    }
    EXPECT_EQ(state->processed_entries, expected_paths.size());
    EXPECT_EQ(state->unread_entries, 0);
    EXPECT_LE(state->max_unread_entries, 2);
    EXPECT_EQ(state->opened_readers, before.size());
    EXPECT_EQ(state->open_readers, 0);
    EXPECT_LT(state->max_open_readers, before.size());
    if (!use_executor) {
      EXPECT_EQ(state->max_open_readers, 1);
    }

    ICEBERG_UNWRAP_OR_FAIL(auto manifests, CurrentManifests());
    std::vector<std::string> actual_paths;
    for (const auto& manifest : manifests) {
      ICEBERG_UNWRAP_OR_FAIL(auto entries, ReadManifestEntries(manifest));
      for (const auto& entry : entries) {
        EXPECT_EQ(entry.status, ManifestStatus::kExisting);
        actual_paths.push_back(entry.data_file->file_path);
      }
    }
    EXPECT_THAT(actual_paths, ::testing::UnorderedElementsAreArray(expected_paths));
  }
}

TEST_P(RewriteManifestsTest, CleansWritersAfterStreamingReadFailure) {
  ASSERT_THAT(AppendFiles({file_a_, file_b_, file_c_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto before, CurrentManifests());
  for (bool use_executor : {false, true}) {
    SCOPED_TRACE(use_executor);
    auto reads = std::make_shared<ManifestReadState>();
    reads->source_paths.insert(before[0].manifest_path);
    reads->fail_after_first_batch = true;
    auto writes = std::make_shared<ManifestWriteFailureState>();
    BindTableWithFileIO(std::make_shared<ManifestWriteFailureFileIO>(
        file_io_, table_location_ + "/metadata/", writes));
    {
      test::ThreadExecutor executor;
      ScopedManifestReadTracking tracking(reads);
      ICEBERG_UNWRAP_OR_FAIL(auto rewrite, table_->NewRewriteManifests());
      rewrite->ClusterBy([](const DataFile&) { return ""; });
      if (use_executor) {
        rewrite->ScanManifestsWith(executor);
      }
      auto result = rewrite->Commit();
      EXPECT_THAT(result, IsError(ErrorKind::kIOError));
      EXPECT_THAT(result, HasErrorMessage("Injected streaming manifest read failure"));
    }
    EXPECT_EQ(reads->open_readers, 0);
    ASSERT_EQ(writes->manifest_outputs.size(), 1U);
    EXPECT_TRUE(writes->open_manifest_paths.empty());
    EXPECT_TRUE(writes->deleted_open_files.empty());
    EXPECT_THAT(writes->deleted_files,
                ::testing::Contains(writes->manifest_outputs.front()));
    EXPECT_FALSE(FileExists(writes->manifest_outputs.front()));
    ICEBERG_UNWRAP_OR_FAIL(auto after, CurrentManifests());
    EXPECT_EQ(after, before);
  }
}

TEST_P(RewriteManifestsTest, RewriteManifestsWithScanExecutor) {
  SetSnapshotIdInheritanceEnabled();
  ICEBERG_UNWRAP_OR_FAIL(auto new_manifest,
                         WriteAddedManifest("manifest-file-1", {file_a_}));

  ICEBERG_UNWRAP_OR_FAIL(auto append, table_->NewFastAppend());
  append->AppendManifest(new_manifest);
  EXPECT_THAT(append->Commit(), IsOk());
  EXPECT_THAT(table_->Refresh(), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto before, CurrentManifests());
  ASSERT_EQ(before.size(), 1U);

  test::ThreadExecutor executor;
  ICEBERG_UNWRAP_OR_FAIL(auto rewrite, table_->NewRewriteManifests());
  rewrite->ClusterBy([](const DataFile&) { return ""; }).ScanManifestsWith(executor);
  EXPECT_THAT(rewrite->Commit(), IsOk());

  EXPECT_GT(executor.submit_count(), 0);
  ICEBERG_UNWRAP_OR_FAIL(auto manifests, CurrentManifests());
  ASSERT_EQ(manifests.size(), 1U);
  ExpectManifestEntries(manifests[0], {file_a_->file_path}, {ManifestStatus::kExisting});
}

TEST_P(RewriteManifestsTest, RewriteManifestsGeneratedAndAppendedDirectly) {
  SetSnapshotIdInheritanceEnabled();
  ICEBERG_UNWRAP_OR_FAIL(auto new_manifest,
                         WriteAddedManifest("manifest-file-1", {file_a_}));

  ICEBERG_UNWRAP_OR_FAIL(auto append_manifest, table_->NewFastAppend());
  append_manifest->AppendManifest(new_manifest);
  EXPECT_THAT(append_manifest->Commit(), IsOk());
  EXPECT_THAT(table_->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto manifest_append_snapshot, table_->current_snapshot());
  const int64_t manifest_append_id = manifest_append_snapshot->snapshot_id;

  ASSERT_THAT(AppendFiles({file_b_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto file_append_snapshot, table_->current_snapshot());
  const int64_t file_append_id = file_append_snapshot->snapshot_id;

  ICEBERG_UNWRAP_OR_FAIL(auto before, CurrentManifests());
  ASSERT_EQ(before.size(), 2U);

  ICEBERG_UNWRAP_OR_FAIL(auto rewrite, table_->NewRewriteManifests());
  rewrite->ClusterBy([](const DataFile&) { return ""; });
  EXPECT_THAT(rewrite->Commit(), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto manifests, CurrentManifests());
  ASSERT_EQ(manifests.size(), 1U);
  ExpectManifestEntriesWithSnapshotIds(
      manifests[0], {file_a_->file_path, file_b_->file_path},
      {ManifestStatus::kExisting, ManifestStatus::kExisting},
      {manifest_append_id, file_append_id});
}

TEST_P(RewriteManifestsTest, RewriteManifestsWithoutClusterBy) {
  ASSERT_THAT(AppendFiles({file_a_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto append_snapshot, table_->current_snapshot());
  const int64_t append_id = append_snapshot->snapshot_id;
  ICEBERG_UNWRAP_OR_FAIL(auto before, CurrentManifests());
  ASSERT_EQ(before.size(), 1U);

  ICEBERG_UNWRAP_OR_FAIL(auto rewrite, table_->NewRewriteManifests());
  EXPECT_THAT(rewrite->Commit(), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto manifests, CurrentManifests());
  ASSERT_EQ(manifests.size(), 1U);
  EXPECT_EQ(manifests[0].manifest_path, before[0].manifest_path);
  ExpectManifestEntriesWithSnapshotIds(manifests[0], {file_a_->file_path},
                                       {ManifestStatus::kAdded}, {append_id});
}

TEST_P(RewriteManifestsTest, RewriteAfterV2ToV3UpgradeAssignsRowIds) {
  if (format_version() != 2) {
    GTEST_SKIP() << "This regression starts from a v2 table";
  }

  ASSERT_THAT(AppendFiles({file_a_}), IsOk());
  ASSERT_THAT(AppendFiles({file_b_}), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto original_manifests, CurrentManifests());
  ASSERT_EQ(original_manifests.size(), 2U);
  for (const auto& manifest : original_manifests) {
    EXPECT_FALSE(manifest.first_row_id.has_value());
  }

  ICEBERG_UNWRAP_OR_FAIL(auto props, table_->NewUpdateProperties());
  props->Set(std::string(TableProperties::kFormatVersion.key()), "3");
  EXPECT_THAT(props->Commit(), IsOk());
  EXPECT_THAT(table_->Refresh(), IsOk());
  EXPECT_EQ(table_->metadata()->format_version, 3);
  EXPECT_EQ(table_->metadata()->next_row_id, TableMetadata::kInitialRowId);

  ICEBERG_UNWRAP_OR_FAIL(auto rewrite, table_->NewRewriteManifests());
  rewrite->ClusterBy([](const DataFile&) { return ""; });
  EXPECT_THAT(rewrite->Commit(), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto manifests, CurrentManifests());
  ASSERT_EQ(manifests.size(), 1U);
  EXPECT_EQ(manifests[0].first_row_id,
            std::make_optional<int64_t>(TableMetadata::kInitialRowId));

  ICEBERG_UNWRAP_OR_FAIL(auto entries, ReadManifestEntries(manifests[0]));
  ASSERT_EQ(entries.size(), 2U);

  int64_t next_row_id = TableMetadata::kInitialRowId;
  int64_t assigned_rows = 0;
  for (const auto& entry : entries) {
    ASSERT_NE(entry.data_file, nullptr);
    ASSERT_TRUE(entry.data_file->first_row_id.has_value());
    EXPECT_EQ(entry.data_file->first_row_id.value(), next_row_id);
    next_row_id += entry.data_file->record_count;
    assigned_rows += entry.data_file->record_count;
  }
  EXPECT_EQ(table_->metadata()->next_row_id,
            TableMetadata::kInitialRowId + assigned_rows);
}

TEST_P(RewriteManifestsTest, RewritesWhenClusterByChangesAfterApply) {
  ASSERT_THAT(AppendFiles({file_a_, file_b_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, table_->current_snapshot());
  ICEBERG_UNWRAP_OR_FAIL(auto rewrite, TestRewriteManifests::Make(table_));
  rewrite->ClusterBy([](const DataFile&) { return "all"; });
  ICEBERG_UNWRAP_OR_FAIL(auto prepared,
                         rewrite->ApplyForTest(*table_->metadata(), snapshot));
  ASSERT_EQ(prepared.size(), 1U);
  EXPECT_TRUE(FileExists(prepared[0].manifest_path));

  rewrite->ClusterBy([](const DataFile& file) { return file.file_path; });
  ASSERT_THAT(rewrite->Commit(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto after, CurrentManifests());
  ASSERT_EQ(after.size(), 2U);
  for (const auto& manifest : after) {
    ICEBERG_UNWRAP_OR_FAIL(auto entries, ReadManifestEntries(manifest));
    EXPECT_EQ(entries.size(), 1U);
  }
  EXPECT_FALSE(FileExists(prepared[0].manifest_path));
  ICEBERG_UNWRAP_OR_FAIL(auto rewritten_snapshot, table_->current_snapshot());
  ValidateSummary(rewritten_snapshot, /*replaced=*/1, /*kept=*/0, /*created=*/2,
                  /*entry_count=*/2);
}

TEST_P(RewriteManifestsTest, RewritesWhenPredicateChangesAfterApply) {
  ASSERT_THAT(AppendFiles({file_a_}), IsOk());
  ASSERT_THAT(AppendFiles({file_b_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto before, CurrentManifests());
  ASSERT_EQ(before.size(), 2U);
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, table_->current_snapshot());
  ICEBERG_UNWRAP_OR_FAIL(auto rewrite, TestRewriteManifests::Make(table_));
  rewrite->ClusterBy([](const DataFile&) { return "all"; });
  rewrite->RewriteIf([path = before[0].manifest_path](const ManifestFile& manifest) {
    return manifest.manifest_path == path;
  });
  ICEBERG_UNWRAP_OR_FAIL(auto prepared,
                         rewrite->ApplyForTest(*table_->metadata(), snapshot));

  rewrite->RewriteIf([](const ManifestFile&) { return false; });
  ASSERT_THAT(rewrite->Commit(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto after, CurrentManifests());
  EXPECT_THAT(after, ::testing::UnorderedElementsAreArray(before));
  for (const auto& manifest : prepared) {
    if (!std::ranges::contains(before, manifest)) {
      EXPECT_FALSE(FileExists(manifest.manifest_path));
    }
  }
  ICEBERG_UNWRAP_OR_FAIL(auto rewritten_snapshot, table_->current_snapshot());
  ValidateSummary(rewritten_snapshot, /*replaced=*/0, /*kept=*/2, /*created=*/0,
                  /*entry_count=*/0);
}

TEST_P(RewriteManifestsTest, ReplaysV1ReplacementAfterUpgradeWithSnapshotIdInheritance) {
  ReplayV1ReplacementAfterUpgrade(/*inherit_snapshot_id=*/true);
}

TEST_P(RewriteManifestsTest,
       ReplaysV1ReplacementAfterUpgradeWithoutSnapshotIdInheritance) {
  ReplayV1ReplacementAfterUpgrade(/*inherit_snapshot_id=*/false);
}

TEST_P(RewriteManifestsTest, CopiesV1ReplacementAddedAfterFormatUpgrade) {
  if (format_version() != 1) {
    GTEST_SKIP() << "This regression starts from a v1 manifest";
  }
  ASSERT_THAT(AppendFiles({file_a_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, table_->current_snapshot());
  ICEBERG_UNWRAP_OR_FAIL(auto before, CurrentManifests());
  ICEBERG_UNWRAP_OR_FAIL(
      auto replacement,
      WriteExistingManifest("legacy-replacement", snapshot->snapshot_id, {file_a_}));
  replacement.added_snapshot_id.reset();

  ICEBERG_UNWRAP_OR_FAIL(auto props, table_->NewUpdateProperties());
  props->Set(std::string(TableProperties::kFormatVersion.key()), "2");
  ASSERT_THAT(props->Commit(), IsOk());
  ASSERT_THAT(table_->Refresh(), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto rewrite, table_->NewRewriteManifests());
  rewrite->DeleteManifest(before[0]).AddManifest(replacement);
  ASSERT_THAT(rewrite->Commit(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto after, CurrentManifests());
  ASSERT_EQ(after.size(), 1U);
  EXPECT_NE(after[0].manifest_path, replacement.manifest_path);
  EXPECT_TRUE(FileExists(replacement.manifest_path));
  ICEBERG_UNWRAP_OR_FAIL(auto entries, ReadManifestEntries(after[0]));
  ASSERT_EQ(entries.size(), 1U);
  EXPECT_EQ(entries[0].snapshot_id, snapshot->snapshot_id);
  EXPECT_EQ(entries[0].sequence_number, std::make_optional<int64_t>(0));
  EXPECT_EQ(entries[0].file_sequence_number, std::make_optional<int64_t>(0));
}

TEST_P(RewriteManifestsTest, ReplaceManifestsSeparate) {
  ASSERT_THAT(AppendFiles({file_a_, file_b_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto append_snapshot, table_->current_snapshot());
  const int64_t append_id = append_snapshot->snapshot_id;
  ICEBERG_UNWRAP_OR_FAIL(auto before, CurrentManifests());
  ASSERT_EQ(before.size(), 1U);

  ICEBERG_UNWRAP_OR_FAIL(auto rewrite, table_->NewRewriteManifests());
  rewrite->ClusterBy([](const DataFile& file) { return file.file_path; });
  EXPECT_THAT(rewrite->Commit(), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto manifests, CurrentManifests());
  ASSERT_EQ(manifests.size(), 2U);
  ICEBERG_UNWRAP_OR_FAIL(auto manifest_a,
                         ManifestContainingPath(manifests, file_a_->file_path));
  ICEBERG_UNWRAP_OR_FAIL(auto manifest_b,
                         ManifestContainingPath(manifests, file_b_->file_path));
  ExpectManifestEntriesWithSnapshotIds(*manifest_a, {file_a_->file_path},
                                       {ManifestStatus::kExisting}, {append_id});
  ExpectManifestEntriesWithSnapshotIds(*manifest_b, {file_b_->file_path},
                                       {ManifestStatus::kExisting}, {append_id});
}

TEST_P(RewriteManifestsTest, ReplaceManifestsConsolidate) {
  ASSERT_THAT(AppendFiles({file_a_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto append_snapshot_a, table_->current_snapshot());
  const int64_t append_id_a = append_snapshot_a->snapshot_id;
  ASSERT_THAT(AppendFiles({file_b_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto append_snapshot_b, table_->current_snapshot());
  const int64_t append_id_b = append_snapshot_b->snapshot_id;
  ICEBERG_UNWRAP_OR_FAIL(auto before, CurrentManifests());
  ASSERT_EQ(before.size(), 2U);

  ICEBERG_UNWRAP_OR_FAIL(auto rewrite, table_->NewRewriteManifests());
  rewrite->ClusterBy([](const DataFile&) { return "file"; });
  EXPECT_THAT(rewrite->Commit(), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto manifests, CurrentManifests());
  ASSERT_EQ(manifests.size(), 1U);
  ExpectManifestEntriesWithSnapshotIds(
      manifests[0], {file_a_->file_path, file_b_->file_path},
      {ManifestStatus::kExisting, ManifestStatus::kExisting}, {append_id_a, append_id_b});
}

TEST_P(RewriteManifestsTest, ReplaceManifestsWithFilter) {
  ASSERT_THAT(AppendFiles({file_a_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto append_snapshot_a, table_->current_snapshot());
  const int64_t append_id_a = append_snapshot_a->snapshot_id;
  ASSERT_THAT(AppendFiles({file_b_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto append_snapshot_b, table_->current_snapshot());
  const int64_t append_id_b = append_snapshot_b->snapshot_id;
  ASSERT_THAT(AppendFiles({file_c_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto append_snapshot_c, table_->current_snapshot());
  const int64_t append_id_c = append_snapshot_c->snapshot_id;
  ICEBERG_UNWRAP_OR_FAIL(auto before, CurrentManifests());
  ASSERT_EQ(before.size(), 3U);

  ICEBERG_UNWRAP_OR_FAIL(auto rewrite, table_->NewRewriteManifests());
  rewrite->ClusterBy([](const DataFile&) { return "file"; });
  rewrite->RewriteIf([&](const ManifestFile& manifest) {
    auto entries_result = ReadManifestEntries(manifest);
    if (!entries_result.has_value() || entries_result.value().empty()) {
      return false;
    }
    return entries_result.value()[0].data_file->file_path != file_a_->file_path;
  });
  EXPECT_THAT(rewrite->Commit(), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto manifests, CurrentManifests());
  ASSERT_EQ(manifests.size(), 2U);

  const ManifestFile* kept_manifest = nullptr;
  const ManifestFile* rewritten_manifest = nullptr;
  for (const auto& manifest : manifests) {
    ICEBERG_UNWRAP_OR_FAIL(auto entries, ReadManifestEntries(manifest));
    ASSERT_FALSE(entries.empty());
    ASSERT_NE(entries[0].data_file, nullptr);
    if (entries[0].data_file->file_path == file_a_->file_path) {
      kept_manifest = &manifest;
    } else {
      rewritten_manifest = &manifest;
    }
  }

  ASSERT_NE(rewritten_manifest, nullptr);
  ExpectManifestEntriesWithSnapshotIds(
      *rewritten_manifest, {file_b_->file_path, file_c_->file_path},
      {ManifestStatus::kExisting, ManifestStatus::kExisting}, {append_id_b, append_id_c});

  ASSERT_NE(kept_manifest, nullptr);
  ExpectManifestEntriesWithSnapshotIds(*kept_manifest, {file_a_->file_path},
                                       {ManifestStatus::kAdded}, {append_id_a});
}

TEST_P(RewriteManifestsTest, ReplaceManifestsMaxSize) {
  ASSERT_THAT(AppendFiles({file_a_, file_b_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto append_snapshot, table_->current_snapshot());
  const int64_t append_snapshot_id = append_snapshot->snapshot_id;

  ICEBERG_UNWRAP_OR_FAIL(auto before, CurrentManifests());
  ASSERT_EQ(before.size(), 1U);

  ICEBERG_UNWRAP_OR_FAIL(auto props, table_->NewUpdateProperties());
  props->Set(std::string(TableProperties::kManifestTargetSizeBytes.key()), "1");
  EXPECT_THAT(props->Commit(), IsOk());
  EXPECT_THAT(table_->Refresh(), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto rewrite, table_->NewRewriteManifests());
  rewrite->ClusterBy([](const DataFile&) { return "file"; });
  EXPECT_THAT(rewrite->Commit(), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto manifests, CurrentManifests());
  ASSERT_EQ(manifests.size(), 2U);
  std::ranges::sort(manifests, {}, &ManifestFile::manifest_path);
  ExpectManifestEntriesWithSnapshotIds(manifests[0], {file_a_->file_path},
                                       {ManifestStatus::kExisting}, {append_snapshot_id});
  ExpectManifestEntriesWithSnapshotIds(manifests[1], {file_b_->file_path},
                                       {ManifestStatus::kExisting}, {append_snapshot_id});
}

TEST_P(RewriteManifestsTest, CleansRolledRewriteManifestsAfterApplyFailure) {
  ASSERT_THAT(AppendFiles({file_a_, file_b_, file_c_}), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto before, CurrentManifests());
  ASSERT_EQ(before.size(), 1U);

  ICEBERG_UNWRAP_OR_FAIL(auto props, table_->NewUpdateProperties());
  props->Set(std::string(TableProperties::kManifestTargetSizeBytes.key()), "1");
  EXPECT_THAT(props->Commit(), IsOk());
  EXPECT_THAT(table_->Refresh(), IsOk());

  auto failure_state = std::make_shared<ManifestWriteFailureState>();
  failure_state->fail_on_manifest_output = 2;
  BindTableWithFileIO(std::make_shared<ManifestWriteFailureFileIO>(
      file_io_, table_location_ + "/metadata/", failure_state));

  ICEBERG_UNWRAP_OR_FAIL(auto rewrite, table_->NewRewriteManifests());
  rewrite->ClusterBy([](const DataFile&) { return "file"; });

  auto result = rewrite->Commit();
  EXPECT_THAT(result, IsError(ErrorKind::kIOError));
  EXPECT_THAT(result, HasErrorMessage("Injected rewrite manifest writer failure"));

  ASSERT_GE(failure_state->manifest_outputs.size(), 2U);
  const auto& closed_manifest_path = failure_state->manifest_outputs[0];
  EXPECT_THAT(failure_state->deleted_files, ::testing::Contains(closed_manifest_path));
  EXPECT_FALSE(FileExists(closed_manifest_path));
}

TEST_P(RewriteManifestsTest, ClosesOpenRewriteWritersAfterApplyFailure) {
  ASSERT_THAT(AppendFiles({file_a_, file_b_, file_c_}), IsOk());

  auto failure_state = std::make_shared<ManifestWriteFailureState>();
  failure_state->fail_on_manifest_output = 3;
  BindTableWithFileIO(std::make_shared<ManifestWriteFailureFileIO>(
      file_io_, table_location_ + "/metadata/", failure_state));

  ICEBERG_UNWRAP_OR_FAIL(auto rewrite, table_->NewRewriteManifests());
  rewrite->ClusterBy([](const DataFile& file) { return file.file_path; });

  auto result = rewrite->Commit();
  EXPECT_THAT(result, IsError(ErrorKind::kIOError));
  EXPECT_THAT(result, HasErrorMessage("Injected rewrite manifest writer failure"));

  ASSERT_EQ(failure_state->manifest_outputs.size(), 3U);
  EXPECT_THAT(failure_state->manifest_close_attempts,
              ::testing::UnorderedElementsAre(failure_state->manifest_outputs[0],
                                              failure_state->manifest_outputs[1]));
  for (size_t i = 0; i < 2; ++i) {
    EXPECT_THAT(failure_state->deleted_files,
                ::testing::Contains(failure_state->manifest_outputs[i]));
    EXPECT_FALSE(FileExists(failure_state->manifest_outputs[i]));
  }
}

TEST_P(RewriteManifestsTest, ClosesAllRewriteWritersAfterCloseFailure) {
  ASSERT_THAT(AppendFiles({file_a_, file_b_, file_c_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto before, CurrentManifests());

  enum class Failure { kFlush, kClose, kException };
  for (auto failure : {Failure::kFlush, Failure::kClose, Failure::kException}) {
    SCOPED_TRACE(static_cast<int>(failure));
    auto state = std::make_shared<ManifestWriteFailureState>();
    state->fail_on_manifest_close = failure == Failure::kClose ? 1 : 0;
    state->throw_on_manifest_close = failure == Failure::kException ? 1 : 0;
    BindTableWithFileIO(std::make_shared<ManifestWriteFailureFileIO>(
        file_io_, table_location_ + "/metadata/", state));
    std::unique_ptr<ScopedManifestFlushFailure> flush_failure;
    if (failure == Failure::kFlush) {
      flush_failure = std::make_unique<ScopedManifestFlushFailure>();
    }

    ICEBERG_UNWRAP_OR_FAIL(auto rewrite, table_->NewRewriteManifests());
    rewrite->ClusterBy([](const DataFile& file) { return file.file_path; });

    auto result = rewrite->Commit();
    EXPECT_THAT(result,
                IsError(failure == Failure::kException ? ErrorKind::kValidationFailed
                                                       : ErrorKind::kIOError));
    EXPECT_THAT(result,
                HasErrorMessage(failure == Failure::kFlush
                                    ? "Injected rewrite manifest flush failure"
                                : failure == Failure::kClose
                                    ? "Injected rewrite manifest close failure"
                                    : "Injected rewrite manifest close exception"));

    ASSERT_EQ(state->manifest_outputs.size(), 3U);
    EXPECT_THAT(state->manifest_close_attempts,
                ::testing::UnorderedElementsAreArray(state->manifest_outputs));
    // The update is still alive: cleanup must not rely on its destructor.
    EXPECT_TRUE(state->open_manifest_paths.empty());
    EXPECT_TRUE(state->deleted_open_files.empty());
    for (const auto& path : state->manifest_outputs) {
      EXPECT_THAT(state->deleted_files, ::testing::Contains(path));
      EXPECT_FALSE(FileExists(path));
    }
    ICEBERG_UNWRAP_OR_FAIL(auto after, CurrentManifests());
    EXPECT_EQ(after, before);
  }
}

TEST_P(RewriteManifestsTest, PreservesRewriteFailureWhenClosingWritersFails) {
  ASSERT_THAT(AppendFiles({file_a_, file_b_, file_c_}), IsOk());

  auto failure_state = std::make_shared<ManifestWriteFailureState>();
  failure_state->fail_on_manifest_output = 3;
  failure_state->fail_on_manifest_close = 1;
  BindTableWithFileIO(std::make_shared<ManifestWriteFailureFileIO>(
      file_io_, table_location_ + "/metadata/", failure_state));

  ICEBERG_UNWRAP_OR_FAIL(auto rewrite, table_->NewRewriteManifests());
  rewrite->ClusterBy([](const DataFile& file) { return file.file_path; });

  auto result = rewrite->Commit();
  EXPECT_THAT(result, IsError(ErrorKind::kIOError));
  EXPECT_THAT(result, HasErrorMessage("Injected rewrite manifest writer failure"));
  EXPECT_THAT(result, HasErrorMessage("additionally failed to close manifest writer"));
  EXPECT_THAT(result, HasErrorMessage("Injected rewrite manifest close failure"));

  ASSERT_EQ(failure_state->manifest_outputs.size(), 3U);
  ASSERT_EQ(failure_state->manifest_close_attempts.size(), 2U);
  for (const auto& manifest_path : failure_state->manifest_outputs) {
    EXPECT_THAT(failure_state->deleted_files, ::testing::Contains(manifest_path));
    EXPECT_FALSE(FileExists(manifest_path));
  }
}

TEST_P(RewriteManifestsTest, ClosesWritersWhenClusterByThrows) {
  ASSERT_THAT(AppendFiles({file_a_, file_b_, file_c_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto before, CurrentManifests());

  for (bool explicit_transaction : {false, true}) {
    for (int close_failure : {0, 1, 2}) {
      SCOPED_TRACE(std::format("explicit_transaction={}, close_failure={}",
                               explicit_transaction, close_failure));
      auto state = std::make_shared<ManifestWriteFailureState>();
      state->fail_on_manifest_close = close_failure == 1 ? 1 : 0;
      state->throw_on_manifest_close = close_failure == 2 ? 1 : 0;
      BindTableWithFileIO(std::make_shared<ManifestWriteFailureFileIO>(
          file_io_, table_location_ + "/metadata/", state));

      std::shared_ptr<Transaction> txn;
      std::shared_ptr<RewriteManifests> rewrite;
      if (explicit_transaction) {
        ICEBERG_UNWRAP_OR_FAIL(txn, table_->NewTransaction());
        ICEBERG_UNWRAP_OR_FAIL(rewrite, txn->NewRewriteManifests());
      } else {
        ICEBERG_UNWRAP_OR_FAIL(rewrite, table_->NewRewriteManifests());
      }
      rewrite->ClusterBy([calls = 0](const DataFile& file) mutable -> std::string {
        if (++calls == 3) {
          throw std::runtime_error("Injected cluster failure");
        }
        return file.file_path;
      });
      auto result = rewrite->Commit();
      EXPECT_THAT(result, IsError(ErrorKind::kValidationFailed));
      EXPECT_THAT(result, HasErrorMessage("Injected cluster failure"));
      if (txn) {
        EXPECT_EQ(txn->state(), TransactionState::kFailed);
      }
      ASSERT_EQ(state->manifest_outputs.size(), 2U);
      EXPECT_THAT(state->manifest_close_attempts,
                  ::testing::UnorderedElementsAreArray(state->manifest_outputs));
      EXPECT_TRUE(state->open_manifest_paths.empty());
      EXPECT_TRUE(state->deleted_open_files.empty());
      for (const auto& path : state->manifest_outputs) {
        EXPECT_THAT(state->deleted_files, ::testing::Contains(path));
        EXPECT_FALSE(FileExists(path));
      }
      ICEBERG_UNWRAP_OR_FAIL(auto after, CurrentManifests());
      EXPECT_EQ(after, before);
    }
  }
}

TEST_P(RewriteManifestsTest, CleansWritersAfterTransactionApplyFailure) {
  ASSERT_THAT(AppendFiles({file_a_, file_b_, file_c_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto before, CurrentManifests());
  auto state = std::make_shared<ManifestWriteFailureState>();
  state->fail_on_manifest_output = 3;
  BindTableWithFileIO(std::make_shared<ManifestWriteFailureFileIO>(
      file_io_, table_location_ + "/metadata/", state));

  ICEBERG_UNWRAP_OR_FAIL(auto txn, table_->NewTransaction());
  ICEBERG_UNWRAP_OR_FAIL(auto rewrite, txn->NewRewriteManifests());
  rewrite->ClusterBy([](const DataFile& file) { return file.file_path; });
  EXPECT_THAT(rewrite->Commit(), IsError(ErrorKind::kIOError));
  EXPECT_EQ(txn->state(), TransactionState::kFailed);
  ASSERT_EQ(state->manifest_outputs.size(), 3U);
  EXPECT_THAT(state->manifest_close_attempts,
              ::testing::UnorderedElementsAre(state->manifest_outputs[0],
                                              state->manifest_outputs[1]));
  EXPECT_TRUE(state->open_manifest_paths.empty());
  EXPECT_TRUE(state->deleted_open_files.empty());
  for (const auto& path : state->manifest_outputs) {
    EXPECT_THAT(state->deleted_files, ::testing::Contains(path));
    EXPECT_FALSE(FileExists(path));
  }
  EXPECT_THAT(txn->Commit(), IsError(ErrorKind::kValidationFailed));
  ASSERT_THAT(txn->Abort(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto after, CurrentManifests());
  EXPECT_EQ(after, before);
}

TEST_P(RewriteManifestsTest, ClosesAndCleansCopiedManifestOnFailure) {
  ASSERT_THAT(AppendFiles({file_a_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, table_->current_snapshot());
  ICEBERG_UNWRAP_OR_FAIL(auto before, CurrentManifests());
  ASSERT_EQ(before.size(), 1U);
  ICEBERG_UNWRAP_OR_FAIL(
      auto added_manifest,
      WriteAddedManifest("copy-added-entry", {file_a_}, snapshot->snapshot_id));
  ICEBERG_UNWRAP_OR_FAIL(
      auto deleted_manifest,
      WriteDeletedManifest("copy-deleted-entry", {file_a_}, snapshot->snapshot_id));
  // Counts pass AddManifest validation; reading the entries must still reject it.
  added_manifest.added_files_count = 0;
  added_manifest.existing_files_count = 1;
  deleted_manifest.deleted_files_count = 0;
  deleted_manifest.existing_files_count = 1;
  deleted_manifest.added_snapshot_id = kInvalidSnapshotId;
  ICEBERG_UNWRAP_OR_FAIL(
      auto valid_manifest,
      WriteExistingManifest("copy-close-failure", snapshot->snapshot_id, {file_a_}));

  // Bypass ManifestWriter's status handling to persist an unknown integer status.
  ManifestEntryAdapterV1 adapter(snapshot->snapshot_id, spec_, schema_);
  ASSERT_THAT(adapter.Init(), IsOk());
  ASSERT_THAT(adapter.StartAppending(), IsOk());
  ManifestEntry invalid_entry;
  // Intentionally use an unknown status to exercise reader rejection and cleanup.
  // NOLINTNEXTLINE(clang-analyzer-optin.core.EnumCastOutOfRange)
  invalid_entry.status = static_cast<ManifestStatus>(99);
  invalid_entry.snapshot_id = snapshot->snapshot_id;
  invalid_entry.data_file = file_a_;
  ASSERT_THAT(adapter.Append(invalid_entry), IsOk());
  auto unknown_manifest = valid_manifest;
  unknown_manifest.manifest_path = table_location_ + "/metadata/copy-unknown-entry.avro";
  ICEBERG_UNWRAP_OR_FAIL(
      auto writer, WriterFactoryRegistry::Open(FileFormatType::kAvro,
                                               {.path = unknown_manifest.manifest_path,
                                                .schema = adapter.schema(),
                                                .io = file_io_,
                                                .metadata = adapter.metadata()}));
  ICEBERG_UNWRAP_OR_FAIL(auto batch, adapter.FinishAppending());
  ASSERT_THAT(writer->Write(batch), IsOk());
  ASSERT_THAT(writer->Close(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(unknown_manifest.manifest_length, writer->length());

  struct FailureCase {
    const ManifestFile* source;
    ErrorKind error_kind;
    const char* error_message;
    bool creates_output;
  };
  for (bool explicit_transaction : {false, true}) {
    for (const auto& [source, error_kind, error_message, creates_output] :
         {FailureCase{.source = &valid_manifest,
                      .error_kind = ErrorKind::kIOError,
                      .error_message = "Injected rewrite manifest close failure",
                      .creates_output = true},
          FailureCase{
              .source = &added_manifest,
              .error_kind = ErrorKind::kValidationFailed,
              .error_message =
                  "Invalid manifest entry status: ADDED (allowed status: EXISTING)",
              .creates_output = true},
          FailureCase{
              .source = &deleted_manifest,
              .error_kind = ErrorKind::kValidationFailed,
              .error_message =
                  "Invalid manifest entry status: DELETED (allowed status: EXISTING)",
              .creates_output = true},
          // Unknown statuses are rejected by the reader before an output is opened.
          FailureCase{.source = &unknown_manifest,
                      .error_kind = ErrorKind::kInvalidArgument,
                      .error_message = "Invalid manifest status: 99",
                      .creates_output = false}}) {
      SCOPED_TRACE(std::format("explicit_transaction={}, error={}", explicit_transaction,
                               error_message));
      auto state = std::make_shared<ManifestWriteFailureState>();
      state->fail_on_manifest_close = error_kind == ErrorKind::kIOError ? 1 : 0;
      BindTableWithFileIO(std::make_shared<ManifestWriteFailureFileIO>(
          file_io_, table_location_ + "/metadata/", state));
      std::shared_ptr<Transaction> txn;
      std::shared_ptr<RewriteManifests> rewrite;
      if (explicit_transaction) {
        ICEBERG_UNWRAP_OR_FAIL(txn, table_->NewTransaction());
        ICEBERG_UNWRAP_OR_FAIL(rewrite, txn->NewRewriteManifests());
      } else {
        ICEBERG_UNWRAP_OR_FAIL(rewrite, table_->NewRewriteManifests());
      }
      rewrite->DeleteManifest(before[0]).AddManifest(*source);
      auto result = rewrite->Commit();
      EXPECT_THAT(result, IsError(error_kind));
      EXPECT_THAT(result, HasErrorMessage(error_message));
      if (txn) {
        EXPECT_EQ(txn->state(), TransactionState::kFailed);
      }
      if (creates_output) {
        ASSERT_EQ(state->manifest_outputs.size(), 1U);
        EXPECT_THAT(state->manifest_close_attempts,
                    ::testing::ElementsAre(state->manifest_outputs[0]));
        EXPECT_THAT(state->deleted_files,
                    ::testing::Contains(state->manifest_outputs[0]));
        EXPECT_FALSE(FileExists(state->manifest_outputs[0]));
      } else {
        EXPECT_TRUE(state->manifest_outputs.empty());
        EXPECT_TRUE(state->manifest_close_attempts.empty());
      }
      EXPECT_TRUE(state->open_manifest_paths.empty());
      EXPECT_TRUE(state->deleted_open_files.empty());
      EXPECT_TRUE(FileExists(source->manifest_path));
      ICEBERG_UNWRAP_OR_FAIL(auto after, CurrentManifests());
      EXPECT_EQ(after, before);
    }
  }
}

TEST_P(RewriteManifestsTest, ConcurrentRewriteManifest) {
  ASSERT_THAT(AppendFiles({file_a_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto append_snapshot_a, table_->current_snapshot());
  const int64_t append_id_a = append_snapshot_a->snapshot_id;
  ASSERT_THAT(AppendFiles({file_b_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto append_snapshot_b, table_->current_snapshot());
  const int64_t append_id_b = append_snapshot_b->snapshot_id;
  ICEBERG_UNWRAP_OR_FAIL(auto before, CurrentManifests());
  ASSERT_EQ(before.size(), 2U);

  ICEBERG_UNWRAP_OR_FAIL(auto txn, table_->NewTransaction());
  ICEBERG_UNWRAP_OR_FAIL(auto rewrite, txn->NewRewriteManifests());
  rewrite->ClusterBy([](const DataFile&) { return "file"; });
  ASSERT_THAT(rewrite->Commit(), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto concurrent, table_->NewRewriteManifests());
  concurrent->ClusterBy([](const DataFile&) { return "file"; });
  concurrent->RewriteIf([&](const ManifestFile& manifest) {
    auto entries_result = ReadManifestEntries(manifest);
    if (!entries_result.has_value() || entries_result.value().empty()) {
      return false;
    }
    return entries_result.value()[0].data_file->file_path != file_a_->file_path;
  });
  EXPECT_THAT(concurrent->Commit(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto after_concurrent, CurrentManifests());
  ASSERT_EQ(after_concurrent.size(), 2U);

  ASSERT_THAT(txn->Commit(), IsOk());
  ASSERT_THAT(table_->Refresh(), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto manifests, CurrentManifests());
  ASSERT_EQ(manifests.size(), 1U);
  ExpectManifestEntriesWithSnapshotIds(
      manifests[0], {file_a_->file_path, file_b_->file_path},
      {ManifestStatus::kExisting, ManifestStatus::kExisting}, {append_id_a, append_id_b});
}

TEST_P(RewriteManifestsTest, AppendDuringRewriteManifest) {
  ASSERT_THAT(AppendFiles({file_a_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto append_snapshot_a, table_->current_snapshot());
  const int64_t append_id_a = append_snapshot_a->snapshot_id;

  ICEBERG_UNWRAP_OR_FAIL(auto txn, table_->NewTransaction());
  ICEBERG_UNWRAP_OR_FAIL(auto rewrite, txn->NewRewriteManifests());
  rewrite->ClusterBy([](const DataFile&) { return "file"; });
  ASSERT_THAT(rewrite->Commit(), IsOk());

  ASSERT_THAT(AppendFiles({file_b_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto append_snapshot_b, table_->current_snapshot());
  const int64_t append_id_b = append_snapshot_b->snapshot_id;
  ICEBERG_UNWRAP_OR_FAIL(auto after_append, CurrentManifests());
  ASSERT_EQ(after_append.size(), 2U);

  // commit the rewrite manifests in progress
  ASSERT_THAT(txn->Commit(), IsOk());
  ASSERT_THAT(table_->Refresh(), IsOk());

  // Retry cleanup discards the staged rewrite and reclusters the latest manifests.
  ICEBERG_UNWRAP_OR_FAIL(auto manifests, CurrentManifests());
  ASSERT_EQ(manifests.size(), 1U);
  ExpectManifestEntriesWithSnapshotIds(
      manifests[0], {file_a_->file_path, file_b_->file_path},
      {ManifestStatus::kExisting, ManifestStatus::kExisting}, {append_id_a, append_id_b});
}

TEST_P(RewriteManifestsTest, RewriteManifestDuringAppend) {
  ASSERT_THAT(AppendFiles({file_a_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto append_snapshot, table_->current_snapshot());
  const int64_t append_snapshot_id = append_snapshot->snapshot_id;

  ICEBERG_UNWRAP_OR_FAIL(auto txn, table_->NewTransaction());
  ICEBERG_UNWRAP_OR_FAIL(auto append, txn->NewFastAppend());
  append->AppendFile(file_b_);
  ASSERT_THAT(append->Commit(), IsOk());

  // rewrite the manifests - only affects the first
  ICEBERG_UNWRAP_OR_FAIL(auto rewrite, table_->NewRewriteManifests());
  rewrite->ClusterBy([](const DataFile&) { return "file"; });
  EXPECT_THAT(rewrite->Commit(), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto rewritten_manifests, CurrentManifests());
  ASSERT_EQ(rewritten_manifests.size(), 1U);

  // commit the append in progress
  ASSERT_THAT(txn->Commit(), IsOk());
  ASSERT_THAT(table_->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto file_append_snapshot, table_->current_snapshot());
  const int64_t file_append_id = file_append_snapshot->snapshot_id;

  ICEBERG_UNWRAP_OR_FAIL(auto manifests, CurrentManifests());
  ASSERT_EQ(manifests.size(), 2U);
  ExpectManifestEntriesWithSnapshotIds(manifests[0], {file_b_->file_path},
                                       {ManifestStatus::kAdded}, {file_append_id});
  ExpectManifestEntriesWithSnapshotIds(manifests[1], {file_a_->file_path},
                                       {ManifestStatus::kExisting}, {append_snapshot_id});
}

TEST_P(RewriteManifestsTest, ManifestReplacementPreservesSequenceNumbers) {
  // Give the first file different data and file sequence numbers in v2/v3.
  ICEBERG_UNWRAP_OR_FAIL(
      auto added_manifest,
      WriteAddedManifest("older-data-sequence", {file_a_}, std::nullopt, 0));
  ICEBERG_UNWRAP_OR_FAIL(auto append, table_->NewFastAppend());
  append->AppendManifest(added_manifest);
  ASSERT_THAT(append->Commit(), IsOk());
  ASSERT_THAT(table_->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto first_snapshot, table_->current_snapshot());
  ASSERT_THAT(AppendFiles({file_b_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto second_snapshot, table_->current_snapshot());
  ICEBERG_UNWRAP_OR_FAIL(auto original_manifests, CurrentManifests());
  ICEBERG_UNWRAP_OR_FAIL(auto original_entries, ReadManifestEntries(original_manifests));
  ASSERT_EQ(original_entries.size(), 2U);
  SetSnapshotIdInheritanceEnabled();

  for (bool inherit_snapshot_id : {false, true}) {
    SCOPED_TRACE(inherit_snapshot_id);
    ICEBERG_UNWRAP_OR_FAIL(
        auto replacement,
        WriteExistingManifest(std::format("preserve-sequences-{}", inherit_snapshot_id),
                              {{file_a_, first_snapshot->snapshot_id},
                               {file_b_, second_snapshot->snapshot_id}}));
    if (inherit_snapshot_id) {
      replacement.added_snapshot_id.reset();
    }
    ICEBERG_UNWRAP_OR_FAIL(auto before, CurrentManifests());
    ICEBERG_UNWRAP_OR_FAIL(auto rewrite, table_->NewRewriteManifests());
    for (const auto& manifest : before) {
      rewrite->DeleteManifest(manifest);
    }
    rewrite->AddManifest(replacement);
    ASSERT_THAT(rewrite->Commit(), IsOk());
    ICEBERG_UNWRAP_OR_FAIL(auto after, CurrentManifests());
    ASSERT_EQ(after.size(), 1U);
    EXPECT_EQ(after[0].manifest_path == replacement.manifest_path, inherit_snapshot_id);
    ICEBERG_UNWRAP_OR_FAIL(auto entries, ReadManifestEntries(after[0]));
    ASSERT_EQ(entries.size(), original_entries.size());
    for (const auto& original : original_entries) {
      auto entry = std::ranges::find_if(entries, [&](const ManifestEntry& entry) {
        return entry.data_file->file_path == original.data_file->file_path;
      });
      ASSERT_NE(entry, entries.end());
      EXPECT_EQ(entry->status, ManifestStatus::kExisting);
      EXPECT_EQ(entry->snapshot_id, original.snapshot_id);
      EXPECT_EQ(entry->sequence_number, original.sequence_number);
      EXPECT_EQ(entry->file_sequence_number, original.file_sequence_number);
      EXPECT_EQ(entry->data_file->first_row_id, original.data_file->first_row_id);
    }
  }
}

TEST_P(RewriteManifestsTest, BasicManifestReplacement) {
  ASSERT_THAT(AppendFiles({file_a_, file_b_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto first_snapshot, table_->current_snapshot());
  const int64_t first_snapshot_id = first_snapshot->snapshot_id;
  ICEBERG_UNWRAP_OR_FAIL(auto first_snapshot_manifests, CurrentManifests());
  ASSERT_EQ(first_snapshot_manifests.size(), 1U);

  ASSERT_THAT(AppendFiles({file_c_, file_d_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto second_snapshot, table_->current_snapshot());
  const int64_t second_snapshot_id = second_snapshot->snapshot_id;

  ICEBERG_UNWRAP_OR_FAIL(
      auto manifest_a, WriteExistingManifest("rewrite-a", first_snapshot_id, {file_a_}));
  ICEBERG_UNWRAP_OR_FAIL(
      auto manifest_b, WriteExistingManifest("rewrite-b", first_snapshot_id, {file_b_}));

  ICEBERG_UNWRAP_OR_FAIL(auto rewrite, table_->NewRewriteManifests());
  rewrite->DeleteManifest(first_snapshot_manifests[0])
      .AddManifest(manifest_a)
      .AddManifest(manifest_b);
  EXPECT_THAT(rewrite->Commit(), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto manifests, CurrentManifests());
  ASSERT_EQ(manifests.size(), 3U);
  EXPECT_NE(manifests[0].manifest_path, manifest_a.manifest_path);
  EXPECT_NE(manifests[1].manifest_path, manifest_b.manifest_path);
  ExpectManifestEntriesWithSnapshotIds(manifests[0], {file_a_->file_path},
                                       {ManifestStatus::kExisting}, {first_snapshot_id});
  ExpectManifestEntriesWithSnapshotIds(manifests[1], {file_b_->file_path},
                                       {ManifestStatus::kExisting}, {first_snapshot_id});
  ExpectManifestEntriesWithSnapshotIds(manifests[2],
                                       {file_c_->file_path, file_d_->file_path},
                                       {ManifestStatus::kAdded, ManifestStatus::kAdded},
                                       {second_snapshot_id, second_snapshot_id});

  ICEBERG_UNWRAP_OR_FAIL(auto after, table_->current_snapshot());
  ValidateSummary(after, /*replaced=*/1, /*kept=*/1, /*created=*/2,
                  /*entry_count=*/0);
}

TEST_P(RewriteManifestsTest, ManifestReplacementWithUnassignedSnapshotId) {
  ASSERT_THAT(AppendFiles({file_a_, file_b_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto original_snapshot, table_->current_snapshot());

  for (bool inherit_snapshot_id : {false, true}) {
    SCOPED_TRACE(inherit_snapshot_id);
    if (inherit_snapshot_id) {
      SetSnapshotIdInheritanceEnabled();
    }

    ICEBERG_UNWRAP_OR_FAIL(auto before, CurrentManifests());
    ASSERT_EQ(before.size(), 1U);
    ICEBERG_UNWRAP_OR_FAIL(auto entries, ReadManifestEntries(before[0]));
    auto path = std::format("{}/metadata/unassigned-{}.avro", table_location_,
                            inherit_snapshot_id);
    ICEBERG_UNWRAP_OR_FAIL(
        auto writer, ManifestWriter::MakeWriter(
                         format_version(), std::nullopt, path, file_io_, spec_, schema_,
                         ManifestContent::kData, before[0].first_row_id));
    for (const auto& entry : entries) {
      ASSERT_THAT(writer->WriteExistingEntry(entry), IsOk());
    }
    ASSERT_THAT(writer->Close(), IsOk());
    ICEBERG_UNWRAP_OR_FAIL(auto replacement, writer->ToManifestFile());
    ASSERT_FALSE(replacement.added_snapshot_id.has_value());

    auto assigned_manifest = replacement;
    assigned_manifest.added_snapshot_id = original_snapshot->snapshot_id;
    ICEBERG_UNWRAP_OR_FAIL(auto invalid_rewrite, table_->NewRewriteManifests());
    invalid_rewrite->DeleteManifest(before[0]).AddManifest(assigned_manifest);
    EXPECT_THAT(invalid_rewrite->Commit(),
                HasErrorMessage("Snapshot id must be assigned during commit"));

    ICEBERG_UNWRAP_OR_FAIL(auto rewrite, table_->NewRewriteManifests());
    rewrite->DeleteManifest(before[0]).AddManifest(replacement);
    ASSERT_THAT(rewrite->Commit(), IsOk());

    ICEBERG_UNWRAP_OR_FAIL(auto manifests, CurrentManifests());
    ASSERT_EQ(manifests.size(), 1U);
    ICEBERG_UNWRAP_OR_FAIL(auto snapshot, table_->current_snapshot());
    EXPECT_NE(snapshot->snapshot_id, original_snapshot->snapshot_id);
    EXPECT_EQ(manifests[0].added_snapshot_id, snapshot->snapshot_id);
    if (inherit_snapshot_id || format_version() > 1) {
      EXPECT_EQ(manifests[0].manifest_path, replacement.manifest_path);
    } else {
      EXPECT_NE(manifests[0].manifest_path, replacement.manifest_path);
    }
    ExpectManifestEntriesWithSnapshotIds(
        manifests[0], {file_a_->file_path, file_b_->file_path},
        {ManifestStatus::kExisting, ManifestStatus::kExisting},
        {original_snapshot->snapshot_id, original_snapshot->snapshot_id});
  }
}

TEST_P(RewriteManifestsTest, BasicManifestReplacementWithSnapshotIdInheritance) {
  SetSnapshotIdInheritanceEnabled();

  ASSERT_THAT(AppendFiles({file_a_, file_b_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto first_snapshot, table_->current_snapshot());
  const int64_t first_snapshot_id = first_snapshot->snapshot_id;
  ICEBERG_UNWRAP_OR_FAIL(auto first_snapshot_manifests, CurrentManifests());
  ASSERT_EQ(first_snapshot_manifests.size(), 1U);

  ASSERT_THAT(AppendFiles({file_c_, file_d_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto second_snapshot, table_->current_snapshot());
  const int64_t second_snapshot_id = second_snapshot->snapshot_id;

  ICEBERG_UNWRAP_OR_FAIL(
      auto manifest_a,
      WriteExistingManifest("rewrite-inherit-a", first_snapshot_id, {file_a_}));
  ICEBERG_UNWRAP_OR_FAIL(
      auto manifest_b,
      WriteExistingManifest("rewrite-inherit-b", first_snapshot_id, {file_b_}));
  manifest_a.added_snapshot_id.reset();
  manifest_b.added_snapshot_id.reset();

  ICEBERG_UNWRAP_OR_FAIL(auto rewrite, table_->NewRewriteManifests());
  rewrite->DeleteManifest(first_snapshot_manifests[0])
      .AddManifest(manifest_a)
      .AddManifest(manifest_b);
  EXPECT_THAT(rewrite->Commit(), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto manifests, CurrentManifests());
  ASSERT_EQ(manifests.size(), 3U);
  EXPECT_EQ(manifests[0].manifest_path, manifest_a.manifest_path);
  EXPECT_EQ(manifests[1].manifest_path, manifest_b.manifest_path);
  ExpectManifestEntriesWithSnapshotIds(manifests[0], {file_a_->file_path},
                                       {ManifestStatus::kExisting}, {first_snapshot_id});
  ExpectManifestEntriesWithSnapshotIds(manifests[1], {file_b_->file_path},
                                       {ManifestStatus::kExisting}, {first_snapshot_id});
  ExpectManifestEntriesWithSnapshotIds(manifests[2],
                                       {file_c_->file_path, file_d_->file_path},
                                       {ManifestStatus::kAdded, ManifestStatus::kAdded},
                                       {second_snapshot_id, second_snapshot_id});

  ICEBERG_UNWRAP_OR_FAIL(auto after, table_->current_snapshot());
  ValidateSummary(after, /*replaced=*/1, /*kept=*/1, /*created=*/2,
                  /*entry_count=*/0);

  // validate that any subsequent operation does not fail
  ICEBERG_UNWRAP_OR_FAIL(auto delete_files, table_->NewDeleteFiles());
  delete_files->DeleteFromRowFilter(Expressions::AlwaysTrue());
  EXPECT_THAT(delete_files->Commit(), IsOk());
}

TEST_P(RewriteManifestsTest, ManifestReplacementWithExplicitInvalidSnapshotIdIsCopied) {
  SetSnapshotIdInheritanceEnabled();
  ASSERT_THAT(AppendFiles({file_a_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto original_snapshot, table_->current_snapshot());
  ICEBERG_UNWRAP_OR_FAIL(auto before, CurrentManifests());
  ASSERT_EQ(before.size(), 1U);
  ICEBERG_UNWRAP_OR_FAIL(
      auto replacement,
      WriteExistingManifest("explicit-invalid-id", original_snapshot->snapshot_id,
                            {file_a_}, ManifestContent::kData));
  ASSERT_EQ(replacement.added_snapshot_id, kInvalidSnapshotId);

  ICEBERG_UNWRAP_OR_FAIL(auto rewrite, table_->NewRewriteManifests());
  rewrite->DeleteManifest(before[0]).AddManifest(replacement);
  ASSERT_THAT(rewrite->Commit(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto manifests, CurrentManifests());
  ASSERT_EQ(manifests.size(), 1U);
  EXPECT_NE(manifests[0].manifest_path, replacement.manifest_path);
  EXPECT_TRUE(FileExists(replacement.manifest_path));
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, table_->current_snapshot());
  EXPECT_EQ(manifests[0].added_snapshot_id, snapshot->snapshot_id);
  ICEBERG_UNWRAP_OR_FAIL(auto entries, ReadManifestEntries(manifests[0]));
  ASSERT_EQ(entries.size(), 1U);
  EXPECT_EQ(entries[0].status, ManifestStatus::kExisting);
  EXPECT_EQ(entries[0].snapshot_id, original_snapshot->snapshot_id);
  EXPECT_EQ(entries[0].sequence_number, original_snapshot->sequence_number);
  EXPECT_EQ(entries[0].file_sequence_number, original_snapshot->sequence_number);
}

TEST_P(RewriteManifestsTest, PreservesBucketPartitionsAfterDroppingSourceColumn) {
  ICEBERG_UNWRAP_OR_FAIL(auto add_column, table_->NewUpdateSchema());
  add_column->AddColumn("bucket_source", int64());
  ASSERT_THAT(add_column->Commit(), IsOk());
  ASSERT_THAT(table_->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto add_partition, table_->NewUpdatePartitionSpec());
  add_partition->AddField(Expressions::Bucket("bucket_source", 4));
  ASSERT_THAT(add_partition->Commit(), IsOk());
  ASSERT_THAT(table_->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto bucket_spec, table_->spec());

  auto file_y =
      MakeDataFile("bucket-y", bucket_spec, 1, 10, {Literal::Long(5), Literal::Int(2)});
  auto file_z =
      MakeDataFile("bucket-z", bucket_spec, 1, 10, {Literal::Long(7), Literal::Int(3)});
  ASSERT_THAT(AppendFiles({file_y}), IsOk());
  ASSERT_THAT(AppendFiles({file_z}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto before, CurrentManifests());
  ASSERT_EQ(before.size(), 2U);

  ICEBERG_UNWRAP_OR_FAIL(auto remove_partition, table_->NewUpdatePartitionSpec());
  remove_partition->RemoveField("bucket_source_bucket_4");
  ASSERT_THAT(remove_partition->Commit(), IsOk());
  ASSERT_THAT(table_->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto remove_column, table_->NewUpdateSchema());
  remove_column->DeleteColumn("bucket_source");
  ASSERT_THAT(remove_column->Commit(), IsOk());
  ASSERT_THAT(table_->Refresh(), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto rewrite, table_->NewRewriteManifests());
  rewrite->ClusterBy([](const DataFile&) { return "all"; });
  ASSERT_THAT(rewrite->Commit(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto after, CurrentManifests());
  ASSERT_EQ(after.size(), 1U);
  EXPECT_EQ(after[0].partition_spec_id, bucket_spec->spec_id());
  EXPECT_NE(after[0].manifest_path, before[0].manifest_path);
  EXPECT_NE(after[0].manifest_path, before[1].manifest_path);
  ICEBERG_UNWRAP_OR_FAIL(auto entries, ReadManifestEntries(after[0]));
  ASSERT_EQ(entries.size(), 2U);
  for (const auto& file : {file_y, file_z}) {
    auto entry = std::ranges::find_if(entries, [&](const ManifestEntry& entry) {
      return entry.data_file != nullptr && entry.data_file->file_path == file->file_path;
    });
    ASSERT_NE(entry, entries.end());
    EXPECT_EQ(entry->status, ManifestStatus::kExisting);
    // Use the originally written values, not values read with the evolved schema.
    EXPECT_EQ(entry->data_file->partition, file->partition);
  }
}

TEST_P(RewriteManifestsTest, WithMultiplePartitionSpec) {
  ASSERT_THAT(AppendFiles({file_a_, file_b_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto initial_manifests, CurrentManifests());
  ASSERT_EQ(initial_manifests.size(), 1U);
  const int32_t initial_spec_id = initial_manifests[0].partition_spec_id;
  ICEBERG_UNWRAP_OR_FAIL(auto initial_spec,
                         table_->metadata()->PartitionSpecById(initial_spec_id));
  ASSERT_EQ(initial_spec->fields().size(), 1U);
  const int32_t initial_partition_field_id = initial_spec->fields()[0].field_id();

  // Build the new spec using the table's schema, which uses fresh partition IDs.
  ICEBERG_UNWRAP_OR_FAIL(auto update_spec, table_->NewUpdatePartitionSpec());
  update_spec->AddField(Expressions::Bucket("y", 16))
      .AddField(Expressions::Bucket("z", 4));
  EXPECT_THAT(update_spec->Commit(), IsOk());
  EXPECT_THAT(table_->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto new_spec, table_->spec());
  ASSERT_EQ(new_spec->fields().size(), 3U);
  EXPECT_EQ(new_spec->fields()[1].name(), "y_bucket_16");
  EXPECT_EQ(new_spec->fields()[1].transform()->ToString(), "bucket[16]");
  EXPECT_GT(new_spec->fields()[1].field_id(), initial_partition_field_id);
  EXPECT_EQ(new_spec->fields()[2].name(), "z_bucket_4");
  EXPECT_EQ(new_spec->fields()[2].transform()->ToString(), "bucket[4]");
  EXPECT_GT(new_spec->fields()[2].field_id(), new_spec->fields()[1].field_id());

  std::vector<Literal> partition_y{Literal::Long(/*x=*/5L),
                                   Literal::Int(/*y_bucket_16=*/2),
                                   Literal::Int(/*z_bucket_4=*/3)};
  auto file_y = MakeDataFile("y", new_spec, /*record_count=*/1, /*size=*/10,
                             std::move(partition_y));
  std::vector<Literal> partition_z{Literal::Long(/*x=*/7L),
                                   Literal::Int(/*y_bucket_16=*/2),
                                   Literal::Int(/*z_bucket_4=*/1)};
  auto file_z = MakeDataFile("z", new_spec, /*record_count=*/1, /*size=*/10,
                             std::move(partition_z));
  ASSERT_THAT(AppendFiles({file_y}), IsOk());
  ASSERT_THAT(AppendFiles({file_z}), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto before, CurrentManifests());
  ASSERT_EQ(before.size(), 3U);

  ICEBERG_UNWRAP_OR_FAIL(auto rewrite, table_->NewRewriteManifests());
  // try to cluster in 1 manifest file, but because of 2 partition specs
  // we should still have 2 manifest files.
  rewrite->ClusterBy([](const DataFile&) { return "file"; });
  EXPECT_THAT(rewrite->Commit(), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto manifests, CurrentManifests());
  ASSERT_EQ(manifests.size(), 2U);
  EXPECT_NE(manifests[1].partition_spec_id, manifests[0].partition_spec_id);
  MatchNumberOfManifestFileWithSpecId(manifests, initial_spec_id,
                                      /*expected_manifest_count=*/1);
  MatchNumberOfManifestFileWithSpecId(manifests, new_spec->spec_id(),
                                      /*expected_manifest_count=*/1);

  EXPECT_EQ(manifests[0].existing_files_count.value_or(-1), 2);
  EXPECT_EQ(manifests[1].existing_files_count.value_or(-1), 2);
}

TEST_P(RewriteManifestsTest, ManifestSizeWithMultiplePartitionSpec) {
  ASSERT_THAT(AppendFiles({file_a_, file_b_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto initial_manifests, CurrentManifests());
  ASSERT_EQ(initial_manifests.size(), 1U);
  const int32_t initial_spec_id = initial_manifests[0].partition_spec_id;

  // Build the new spec using the table's schema, which uses fresh partition IDs.
  ICEBERG_UNWRAP_OR_FAIL(auto update_spec, table_->NewUpdatePartitionSpec());
  update_spec->AddField(Expressions::Bucket("y", 16))
      .AddField(Expressions::Bucket("z", 4));
  EXPECT_THAT(update_spec->Commit(), IsOk());
  EXPECT_THAT(table_->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto new_spec, table_->spec());

  std::vector<Literal> partition_y{Literal::Long(/*x=*/5L),
                                   Literal::Int(/*y_bucket_16=*/2),
                                   Literal::Int(/*z_bucket_4=*/3)};
  auto file_y = MakeDataFile("y", new_spec, /*record_count=*/1, /*size=*/10,
                             std::move(partition_y));
  ASSERT_THAT(AppendFiles({file_y}), IsOk());

  std::vector<Literal> partition_z{Literal::Long(/*x=*/7L),
                                   Literal::Int(/*y_bucket_16=*/2),
                                   Literal::Int(/*z_bucket_4=*/1)};
  auto file_z = MakeDataFile("z", new_spec, /*record_count=*/1, /*size=*/10,
                             std::move(partition_z));
  ASSERT_THAT(AppendFiles({file_z}), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto before, CurrentManifests());
  ASSERT_EQ(before.size(), 3U);

  ICEBERG_UNWRAP_OR_FAIL(auto props, table_->NewUpdateProperties());
  props->Set(std::string(TableProperties::kManifestTargetSizeBytes.key()), "1");
  EXPECT_THAT(props->Commit(), IsOk());
  EXPECT_THAT(table_->Refresh(), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto rewrite, table_->NewRewriteManifests());
  rewrite->ClusterBy([](const DataFile&) { return "file"; });
  EXPECT_THAT(rewrite->Commit(), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto manifests, CurrentManifests());
  ASSERT_EQ(manifests.size(), 4U);

  MatchNumberOfManifestFileWithSpecId(manifests, initial_spec_id,
                                      /*expected_manifest_count=*/2);
  MatchNumberOfManifestFileWithSpecId(manifests, new_spec->spec_id(),
                                      /*expected_manifest_count=*/2);

  EXPECT_EQ(manifests[0].existing_files_count.value_or(-1), 1);
  EXPECT_EQ(manifests[1].existing_files_count.value_or(-1), 1);
  EXPECT_EQ(manifests[2].existing_files_count.value_or(-1), 1);
  EXPECT_EQ(manifests[3].existing_files_count.value_or(-1), 1);
}

TEST_P(RewriteManifestsTest, ManifestReplacementConcurrentAppend) {
  ASSERT_THAT(AppendFiles({file_a_, file_b_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto first_snapshot, table_->current_snapshot());
  const int64_t first_snapshot_id = first_snapshot->snapshot_id;
  ICEBERG_UNWRAP_OR_FAIL(auto first_snapshot_manifests, CurrentManifests());
  ASSERT_EQ(first_snapshot_manifests.size(), 1U);

  ICEBERG_UNWRAP_OR_FAIL(
      auto manifest_a,
      WriteExistingManifest("concurrent-append-a", first_snapshot_id, {file_a_}));
  ICEBERG_UNWRAP_OR_FAIL(
      auto manifest_b,
      WriteExistingManifest("concurrent-append-b", first_snapshot_id, {file_b_}));

  ICEBERG_UNWRAP_OR_FAIL(auto rewrite, table_->NewRewriteManifests());
  rewrite->DeleteManifest(first_snapshot_manifests[0])
      .AddManifest(manifest_a)
      .AddManifest(manifest_b);

  ASSERT_THAT(AppendFiles({file_c_, file_d_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto second_snapshot, table_->current_snapshot());
  const int64_t second_snapshot_id = second_snapshot->snapshot_id;
  ICEBERG_UNWRAP_OR_FAIL(auto after_append, CurrentManifests());
  ASSERT_EQ(after_append.size(), 2U);

  EXPECT_THAT(rewrite->Commit(), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto manifests, CurrentManifests());
  ASSERT_EQ(manifests.size(), 3U);
  ExpectManifestEntriesWithSnapshotIds(manifests[0], {file_a_->file_path},
                                       {ManifestStatus::kExisting}, {first_snapshot_id});
  ExpectManifestEntriesWithSnapshotIds(manifests[1], {file_b_->file_path},
                                       {ManifestStatus::kExisting}, {first_snapshot_id});
  ExpectManifestEntriesWithSnapshotIds(manifests[2],
                                       {file_c_->file_path, file_d_->file_path},
                                       {ManifestStatus::kAdded, ManifestStatus::kAdded},
                                       {second_snapshot_id, second_snapshot_id});

  ICEBERG_UNWRAP_OR_FAIL(auto after, table_->current_snapshot());
  ValidateSummary(after, /*replaced=*/1, /*kept=*/1, /*created=*/2,
                  /*entry_count=*/0);
}

TEST_P(RewriteManifestsTest, ManifestReplacementConcurrentDelete) {
  ASSERT_THAT(AppendFiles({file_a_, file_b_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto first_snapshot, table_->current_snapshot());
  const int64_t first_snapshot_id = first_snapshot->snapshot_id;
  ICEBERG_UNWRAP_OR_FAIL(auto first_snapshot_manifests, CurrentManifests());
  ASSERT_EQ(first_snapshot_manifests.size(), 1U);

  ASSERT_THAT(AppendFiles({file_c_, file_d_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto second_snapshot, table_->current_snapshot());
  const int64_t second_snapshot_id = second_snapshot->snapshot_id;

  ICEBERG_UNWRAP_OR_FAIL(
      auto manifest_a,
      WriteExistingManifest("concurrent-delete-a", first_snapshot_id, {file_a_}));
  ICEBERG_UNWRAP_OR_FAIL(
      auto manifest_b,
      WriteExistingManifest("concurrent-delete-b", first_snapshot_id, {file_b_}));

  ICEBERG_UNWRAP_OR_FAIL(auto rewrite, table_->NewRewriteManifests());
  rewrite->DeleteManifest(first_snapshot_manifests[0])
      .AddManifest(manifest_a)
      .AddManifest(manifest_b);

  ICEBERG_UNWRAP_OR_FAIL(auto delete_files, table_->NewDeleteFiles());
  delete_files->DeleteFile(file_c_);
  EXPECT_THAT(delete_files->Commit(), IsOk());
  EXPECT_THAT(table_->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto third_snapshot, table_->current_snapshot());
  const int64_t third_snapshot_id = third_snapshot->snapshot_id;

  EXPECT_THAT(rewrite->Commit(), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto manifests, CurrentManifests());
  ASSERT_EQ(manifests.size(), 3U);
  ExpectManifestEntriesWithSnapshotIds(manifests[0], {file_a_->file_path},
                                       {ManifestStatus::kExisting}, {first_snapshot_id});
  ExpectManifestEntriesWithSnapshotIds(manifests[1], {file_b_->file_path},
                                       {ManifestStatus::kExisting}, {first_snapshot_id});
  ExpectManifestEntriesWithSnapshotIds(
      manifests[2], {file_c_->file_path, file_d_->file_path},
      {ManifestStatus::kDeleted, ManifestStatus::kExisting},
      {third_snapshot_id, second_snapshot_id});

  ICEBERG_UNWRAP_OR_FAIL(auto after, table_->current_snapshot());
  ValidateSummary(after, /*replaced=*/1, /*kept=*/1, /*created=*/2,
                  /*entry_count=*/0);
}

TEST_P(RewriteManifestsTest, ManifestReplacementConcurrentConflictingDelete) {
  ASSERT_THAT(AppendFiles({file_a_, file_b_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto first_snapshot, table_->current_snapshot());
  const int64_t first_snapshot_id = first_snapshot->snapshot_id;
  ICEBERG_UNWRAP_OR_FAIL(auto first_snapshot_manifests, CurrentManifests());
  ASSERT_EQ(first_snapshot_manifests.size(), 1U);

  ICEBERG_UNWRAP_OR_FAIL(
      auto manifest_a,
      WriteExistingManifest("conflicting-delete-a", first_snapshot_id, {file_a_}));
  ICEBERG_UNWRAP_OR_FAIL(
      auto manifest_b,
      WriteExistingManifest("conflicting-delete-b", first_snapshot_id, {file_b_}));

  ICEBERG_UNWRAP_OR_FAIL(auto rewrite, table_->NewRewriteManifests());
  rewrite->DeleteManifest(first_snapshot_manifests[0])
      .AddManifest(manifest_a)
      .AddManifest(manifest_b);

  ICEBERG_UNWRAP_OR_FAIL(auto delete_files, table_->NewDeleteFiles());
  delete_files->DeleteFile(file_a_);
  EXPECT_THAT(delete_files->Commit(), IsOk());
  EXPECT_THAT(table_->Refresh(), IsOk());

  auto result = rewrite->Commit();
  EXPECT_THAT(result, IsError(ErrorKind::kValidationFailed));
  EXPECT_THAT(result, HasErrorMessage("could not be found in the latest snapshot"));
}

TEST_P(RewriteManifestsTest, ManifestReplacementCombinedWithRewrite) {
  ASSERT_THAT(AppendFiles({file_a_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto first_snapshot, table_->current_snapshot());
  const int64_t first_snapshot_id = first_snapshot->snapshot_id;
  ICEBERG_UNWRAP_OR_FAIL(auto first_manifests, CurrentManifests());
  ASSERT_EQ(first_manifests.size(), 1U);

  ASSERT_THAT(AppendFiles({file_b_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto second_snapshot, table_->current_snapshot());
  const int64_t second_snapshot_id = second_snapshot->snapshot_id;
  ASSERT_THAT(AppendFiles({file_c_}), IsOk());
  ASSERT_THAT(AppendFiles({file_d_}), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(
      auto new_manifest,
      WriteExistingManifest("combined-a", first_snapshot_id, {file_a_}));

  ICEBERG_UNWRAP_OR_FAIL(auto rewrite, table_->NewRewriteManifests());
  rewrite->DeleteManifest(first_manifests[0])
      .AddManifest(new_manifest)
      .ClusterBy([](const DataFile&) { return "const-value"; })
      .RewriteIf([&](const ManifestFile& manifest) {
        auto entries_result = ReadManifestEntries(manifest);
        if (!entries_result.has_value() || entries_result.value().empty()) {
          return false;
        }
        return entries_result.value()[0].data_file->file_path != file_b_->file_path;
      });
  EXPECT_THAT(rewrite->Commit(), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto manifests, CurrentManifests());
  ASSERT_EQ(manifests.size(), 3U);

  ExpectManifestEntriesWithSnapshotIds(manifests[1], {file_a_->file_path},
                                       {ManifestStatus::kExisting}, {first_snapshot_id});

  ExpectManifestEntriesWithSnapshotIds(manifests[2], {file_b_->file_path},
                                       {ManifestStatus::kAdded}, {second_snapshot_id});

  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, table_->current_snapshot());
  ValidateSummary(snapshot, /*replaced=*/3, /*kept=*/1, /*created=*/2,
                  /*entry_count=*/2);
}

TEST_P(RewriteManifestsTest, ManifestReplacementCombinedWithRewriteConcurrentDelete) {
  SetManifestMergeEnabled(false);

  ASSERT_THAT(AppendFiles({file_a_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto first_snapshot, table_->current_snapshot());
  const int64_t first_snapshot_id = first_snapshot->snapshot_id;
  ICEBERG_UNWRAP_OR_FAIL(auto first_snapshot_manifests, CurrentManifests());
  ASSERT_EQ(first_snapshot_manifests.size(), 1U);

  ASSERT_THAT(AppendFiles({file_b_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto second_snapshot, table_->current_snapshot());
  const int64_t second_snapshot_id = second_snapshot->snapshot_id;

  ASSERT_THAT(AppendFiles({file_c_}), IsOk());
  ASSERT_EQ(table_->snapshots().size(), 3U);

  ICEBERG_UNWRAP_OR_FAIL(
      auto new_manifest,
      WriteExistingManifest("combined-concurrent-delete-a", first_snapshot_id, {file_a_},
                            ManifestContent::kData));

  ICEBERG_UNWRAP_OR_FAIL(auto txn, table_->NewTransaction());
  ICEBERG_UNWRAP_OR_FAIL(auto rewrite, txn->NewRewriteManifests());
  rewrite->DeleteManifest(first_snapshot_manifests[0])
      .AddManifest(new_manifest)
      .ClusterBy([](const DataFile&) { return "const-value"; });

  ASSERT_THAT(rewrite->Commit(), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto delete_files, table_->NewDeleteFiles());
  delete_files->DeleteFile(file_c_);
  EXPECT_THAT(delete_files->Commit(), IsOk());
  EXPECT_THAT(table_->Refresh(), IsOk());

  ASSERT_THAT(txn->Commit(), IsOk());
  ASSERT_THAT(table_->Refresh(), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto manifests, CurrentManifests());
  ASSERT_EQ(manifests.size(), 2U);

  ExpectManifestEntriesWithSnapshotIds(manifests[0], {file_b_->file_path},
                                       {ManifestStatus::kExisting}, {second_snapshot_id});

  ExpectManifestEntriesWithSnapshotIds(manifests[1], {file_a_->file_path},
                                       {ManifestStatus::kExisting}, {first_snapshot_id});

  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, table_->current_snapshot());
  ValidateSummary(snapshot, /*replaced=*/3, /*kept=*/0, /*created=*/2,
                  /*entry_count=*/1);
}

TEST_P(RewriteManifestsTest, InvalidUsage) {
  ASSERT_THAT(AppendFiles({file_a_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, table_->current_snapshot());
  ICEBERG_UNWRAP_OR_FAIL(auto manifests, CurrentManifests());
  ASSERT_EQ(manifests.size(), 1U);
  const auto manifest = manifests[0];

  ICEBERG_UNWRAP_OR_FAIL(
      auto invalid_added_manifest,
      WriteAddedManifest("manifest-file-2", {file_a_}, snapshot->snapshot_id,
                         snapshot->sequence_number));

  ICEBERG_UNWRAP_OR_FAIL(auto rewrite_added, table_->NewRewriteManifests());
  rewrite_added->DeleteManifest(manifest).AddManifest(invalid_added_manifest);
  auto added_result = rewrite_added->Commit();
  EXPECT_THAT(added_result, IsError(ErrorKind::kValidationFailed));
  EXPECT_THAT(added_result, HasErrorMessage("Cannot add manifest with added files"));

  ICEBERG_UNWRAP_OR_FAIL(
      auto invalid_deleted_manifest,
      WriteDeletedManifest("manifest-file-3", {file_a_}, snapshot->snapshot_id,
                           snapshot->sequence_number));

  ICEBERG_UNWRAP_OR_FAIL(auto rewrite_deleted, table_->NewRewriteManifests());
  rewrite_deleted->DeleteManifest(manifest).AddManifest(invalid_deleted_manifest);
  auto deleted_result = rewrite_deleted->Commit();
  EXPECT_THAT(deleted_result, IsError(ErrorKind::kValidationFailed));
  EXPECT_THAT(deleted_result, HasErrorMessage("Cannot add manifest with deleted files"));

  ICEBERG_UNWRAP_OR_FAIL(auto rewrite_missing, table_->NewRewriteManifests());
  rewrite_missing->DeleteManifest(manifest);
  auto missing_result = rewrite_missing->Commit();
  EXPECT_THAT(missing_result, IsError(ErrorKind::kValidationFailed));
  EXPECT_THAT(missing_result,
              HasErrorMessage("Replaced and created manifests must have the same"));
}

TEST_P(RewriteManifestsTest, RebuildsRewriteAndReplacementAfterCommitConflict) {
  ASSERT_THAT(AppendFiles({file_a_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto first_snapshot, table_->current_snapshot());
  ICEBERG_UNWRAP_OR_FAIL(auto first_manifests, CurrentManifests());
  ASSERT_EQ(first_manifests.size(), 1U);
  ASSERT_THAT(AppendFiles({file_b_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto second_snapshot, table_->current_snapshot());
  ICEBERG_UNWRAP_OR_FAIL(
      auto replacement,
      WriteExistingManifest("retry-replacement", first_snapshot->snapshot_id, {file_a_}));

  SetCommitRetryProperties(1);
  BindTableWithFailingCommits(/*failures=*/1);

  std::unordered_set<std::string> deleted_paths;
  ICEBERG_UNWRAP_OR_FAIL(auto rewrite, table_->NewRewriteManifests());
  rewrite->DeleteManifest(first_manifests[0])
      .AddManifest(replacement)
      .ClusterBy([](const DataFile&) { return "file"; })
      .Set("retry-property", "retained")
      .DeleteWith([&](const std::string& path) {
        deleted_paths.insert(path);
        return file_io_->DeleteFile(path);
      });
  ASSERT_THAT(rewrite->Commit(), IsOk());

  EXPECT_FALSE(deleted_paths.empty());
  EXPECT_FALSE(deleted_paths.contains(replacement.manifest_path));
  EXPECT_TRUE(FileExists(replacement.manifest_path));
  for (const auto& path : deleted_paths) {
    EXPECT_FALSE(FileExists(path));
  }
  ICEBERG_UNWRAP_OR_FAIL(auto manifests, CurrentManifests());
  ASSERT_EQ(manifests.size(), 2U);
  for (const auto& manifest : manifests) {
    EXPECT_FALSE(deleted_paths.contains(manifest.manifest_path));
    EXPECT_TRUE(FileExists(manifest.manifest_path));
  }
  ExpectManifestEntriesWithSnapshotIds(manifests[0], {file_b_->file_path},
                                       {ManifestStatus::kExisting},
                                       {second_snapshot->snapshot_id});
  ExpectManifestEntriesWithSnapshotIds(manifests[1], {file_a_->file_path},
                                       {ManifestStatus::kExisting},
                                       {first_snapshot->snapshot_id});
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, table_->current_snapshot());
  ValidateSummary(snapshot, /*replaced=*/2, /*kept=*/0, /*created=*/2,
                  /*entry_count=*/1);
  EXPECT_THAT(snapshot->summary,
              ::testing::Contains(::testing::Pair("retry-property", "retained")));
}

TEST_P(RewriteManifestsTest, ManifestReplacementFailure) {
  ASSERT_THAT(AppendFiles({file_a_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto first_snapshot, table_->current_snapshot());
  const int64_t first_snapshot_id = first_snapshot->snapshot_id;
  ICEBERG_UNWRAP_OR_FAIL(auto first_snapshot_manifests, CurrentManifests());
  ASSERT_EQ(first_snapshot_manifests.size(), 1U);
  const auto first_snapshot_manifest = first_snapshot_manifests[0];

  ASSERT_THAT(AppendFiles({file_b_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto second_snapshot, table_->current_snapshot());
  const int64_t second_snapshot_id = second_snapshot->snapshot_id;
  ICEBERG_UNWRAP_OR_FAIL(auto second_snapshot_manifests, CurrentManifests());
  ASSERT_EQ(second_snapshot_manifests.size(), 2U);
  const auto second_snapshot_manifest = second_snapshot_manifests[0];

  ICEBERG_UNWRAP_OR_FAIL(
      auto new_manifest,
      WriteExistingManifest("manifest-file", {{file_a_, first_snapshot_id},
                                              {file_b_, second_snapshot_id}}));
  EXPECT_TRUE(FileExists(new_manifest.manifest_path));

  SetCommitRetryProperties(1);
  BindTableWithFailingCommits(/*failures=*/5);

  ICEBERG_UNWRAP_OR_FAIL(auto rewrite, table_->NewRewriteManifests());
  rewrite->DeleteManifest(first_snapshot_manifest)
      .DeleteManifest(second_snapshot_manifest)
      .AddManifest(new_manifest);

  auto result = rewrite->Commit();
  EXPECT_THAT(result, IsError(ErrorKind::kCommitFailed));
  EXPECT_THAT(result, HasErrorMessage("Injected failure"));
  EXPECT_TRUE(FileExists(new_manifest.manifest_path));
}

TEST_P(RewriteManifestsTest, ManifestReplacementFailureWithSnapshotIdInheritance) {
  SetSnapshotIdInheritanceEnabled();

  ASSERT_THAT(AppendFiles({file_a_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto first_snapshot, table_->current_snapshot());
  const int64_t first_snapshot_id = first_snapshot->snapshot_id;
  ICEBERG_UNWRAP_OR_FAIL(auto first_snapshot_manifests, CurrentManifests());
  ASSERT_EQ(first_snapshot_manifests.size(), 1U);
  const auto first_snapshot_manifest = first_snapshot_manifests[0];

  ASSERT_THAT(AppendFiles({file_b_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto second_snapshot, table_->current_snapshot());
  const int64_t second_snapshot_id = second_snapshot->snapshot_id;
  ICEBERG_UNWRAP_OR_FAIL(auto second_snapshot_manifests, CurrentManifests());
  ASSERT_EQ(second_snapshot_manifests.size(), 2U);
  const auto second_snapshot_manifest = second_snapshot_manifests[0];

  ICEBERG_UNWRAP_OR_FAIL(
      auto new_manifest,
      WriteExistingManifest("manifest-file", {{file_a_, first_snapshot_id},
                                              {file_b_, second_snapshot_id}}));
  new_manifest.added_snapshot_id.reset();
  EXPECT_TRUE(FileExists(new_manifest.manifest_path));

  SetCommitRetryProperties(1);
  BindTableWithFailingCommits(/*failures=*/5);

  ICEBERG_UNWRAP_OR_FAIL(auto rewrite, table_->NewRewriteManifests());
  rewrite->DeleteManifest(first_snapshot_manifest)
      .DeleteManifest(second_snapshot_manifest)
      .AddManifest(new_manifest);

  auto result = rewrite->Commit();
  EXPECT_THAT(result, IsError(ErrorKind::kCommitFailed));
  EXPECT_THAT(result, HasErrorMessage("Injected failure"));
  EXPECT_TRUE(FileExists(new_manifest.manifest_path));
}

TEST_P(RewriteManifestsTest, RewriteManifestsOnBranch) {
  ASSERT_THAT(AppendFiles({file_a_, file_b_}), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto manifests, CurrentManifests());
  ASSERT_EQ(manifests.size(), 1U);
  ICEBERG_UNWRAP_OR_FAIL(auto main_snapshot, table_->current_snapshot());
  const auto main_snapshot_id = main_snapshot->snapshot_id;

  ICEBERG_UNWRAP_OR_FAIL(auto manager, table_->NewSnapshotManager());
  manager->CreateBranch("audit", main_snapshot_id);
  ASSERT_THAT(manager->Commit(), IsOk());
  ASSERT_THAT(table_->Refresh(), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto rewrite, table_->NewRewriteManifests());
  rewrite->ToBranch("audit");
  rewrite->ClusterBy([](const DataFile&) { return "all"; });
  ASSERT_THAT(rewrite->Commit(), IsOk());

  ASSERT_THAT(table_->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto current_main, table_->current_snapshot());
  EXPECT_EQ(current_main->snapshot_id, main_snapshot_id);
  auto audit_it = table_->metadata()->refs.find("audit");
  ASSERT_NE(audit_it, table_->metadata()->refs.end());
  ASSERT_NE(audit_it->second->snapshot_id, main_snapshot_id);
  ICEBERG_UNWRAP_OR_FAIL(auto audit_snapshot,
                         table_->metadata()->SnapshotById(audit_it->second->snapshot_id));
  SnapshotReader audit_reader(audit_snapshot.get());
  ICEBERG_UNWRAP_OR_FAIL(auto audit_manifests, audit_reader.DataManifests(file_io_));
  EXPECT_EQ(std::ranges::distance(audit_manifests), 1);
}

TEST_P(RewriteManifestsTest, ReplaysReplacementAfterEarlierStagedAppend) {
  SetCommitRetryProperties(2);
  FailCommits(2, [&](int attempt) {
    if (attempt < 2) {
      ICEBERG_UNWRAP_OR_FAIL(auto concurrent, catalog_->LoadTable(table_ident_));
      ICEBERG_UNWRAP_OR_FAIL(auto properties, concurrent->NewUpdateProperties());
      properties->Set(std::format("replay-conflict-{}", attempt), "true");
      ASSERT_THAT(properties->Commit(), IsOk());
    }
  });

  ICEBERG_UNWRAP_OR_FAIL(auto txn, table_->NewTransaction());
  ICEBERG_UNWRAP_OR_FAIL(auto append, txn->NewFastAppend());
  append->AppendFile(file_a_);
  ASSERT_THAT(append->Commit(), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto staged_snapshot, txn->current().Snapshot());
  SnapshotReader staged_reader(staged_snapshot.get());
  ICEBERG_UNWRAP_OR_FAIL(auto staged_manifests, staged_reader.DataManifests(file_io_));
  ASSERT_THAT(staged_manifests, ::testing::SizeIs(1));
  ICEBERG_UNWRAP_OR_FAIL(auto entries, ReadManifestEntries(staged_manifests[0]));
  ASSERT_THAT(entries, ::testing::SizeIs(1));
  ICEBERG_UNWRAP_OR_FAIL(auto replacement,
                         WriteExistingManifest("txn-replay-replacement", entries));

  ICEBERG_UNWRAP_OR_FAIL(auto rewrite, txn->NewRewriteManifests());
  rewrite->DeleteManifest(staged_manifests[0]).AddManifest(replacement);
  ASSERT_THAT(rewrite->Commit(), IsOk());

  ASSERT_THAT(txn->Commit(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto manifests, CurrentManifests());
  ASSERT_THAT(manifests, ::testing::SizeIs(1));
  ICEBERG_UNWRAP_OR_FAIL(auto final_entries, ReadManifestEntries(manifests[0]));
  ASSERT_THAT(final_entries, ::testing::SizeIs(1));
  EXPECT_EQ(final_entries[0].data_file->file_path, file_a_->file_path);

  // The append snapshot still needs the manifest replaced by the rewrite.
  ICEBERG_UNWRAP_OR_FAIL(auto committed_append,
                         table_->metadata()->SnapshotById(staged_snapshot->snapshot_id));
  SnapshotReader committed_reader(committed_append.get());
  EXPECT_THAT(committed_reader.DataManifests(file_io_), IsOk());
  EXPECT_TRUE(FileExists(staged_manifests[0].manifest_path));
}

TEST_P(RewriteManifestsTest, RejectsReplacementAfterStagedManifestMetadataChanges) {
  if (GetParam() == 1) {
    GTEST_SKIP() << "Sequence and row-ID inheritance require format v2 or higher";
  }
  ASSERT_THAT(AppendFiles({file_c_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto base_snapshot, table_->current_snapshot());
  ICEBERG_UNWRAP_OR_FAIL(auto manager, table_->NewSnapshotManager());
  manager->CreateBranch("audit", base_snapshot->snapshot_id);
  ASSERT_THAT(manager->Commit(), IsOk());
  ASSERT_THAT(table_->Refresh(), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto txn, table_->NewTransaction());
  ICEBERG_UNWRAP_OR_FAIL(auto append, txn->NewFastAppend());
  append->AppendFile(file_a_);
  ASSERT_THAT(append->Commit(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto staged, txn->current().Snapshot());
  SnapshotReader reader(staged.get());
  ICEBERG_UNWRAP_OR_FAIL(auto manifests, reader.DataManifests(file_io_));
  ICEBERG_UNWRAP_OR_FAIL(auto entries, ReadManifestEntries(manifests.front()));
  ICEBERG_UNWRAP_OR_FAIL(auto replacement,
                         WriteExistingManifest("stale-inheritance", entries));
  ICEBERG_UNWRAP_OR_FAIL(auto rewrite, txn->NewRewriteManifests());
  rewrite->DeleteManifest(manifests.front()).AddManifest(replacement);
  ASSERT_THAT(rewrite->Commit(), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto concurrent, table_->NewFastAppend());
  concurrent->ToBranch("audit");
  concurrent->AppendFile(file_d_);
  ASSERT_THAT(concurrent->Commit(), IsOk());
  ASSERT_THAT(table_->Refresh(), IsOk());
  auto result = txn->Commit();
  EXPECT_THAT(result, IsError(ErrorKind::kValidationFailed));
  EXPECT_THAT(result, HasErrorMessage("Deleted manifest metadata changed"));
  EXPECT_EQ(txn->state(), TransactionState::kFailed);
  EXPECT_TRUE(FileExists(replacement.manifest_path));
}

TEST_P(RewriteManifestsTest, RejectsReplacementAfterV3AssignsFirstRowId) {
  if (format_version() != 2) {
    GTEST_SKIP() << "This regression starts from a v2 table";
  }
  ASSERT_THAT(AppendFiles({file_a_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto before, CurrentManifests());
  ASSERT_THAT(before, ::testing::SizeIs(1));
  ASSERT_FALSE(before[0].first_row_id.has_value());
  ICEBERG_UNWRAP_OR_FAIL(auto entries, ReadManifestEntries(before[0]));
  ICEBERG_UNWRAP_OR_FAIL(auto replacement,
                         WriteExistingManifest("before-row-id-assignment", entries));

  ICEBERG_UNWRAP_OR_FAIL(auto txn, table_->NewTransaction());
  ICEBERG_UNWRAP_OR_FAIL(auto rewrite, txn->NewRewriteManifests());
  rewrite->DeleteManifest(before[0]).AddManifest(replacement);
  ASSERT_THAT(rewrite->Commit(), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto concurrent, catalog_->LoadTable(table_ident_));
  ICEBERG_UNWRAP_OR_FAIL(auto props, concurrent->NewUpdateProperties());
  props->Set(std::string(TableProperties::kFormatVersion.key()), "3");
  ASSERT_THAT(props->Commit(), IsOk());
  ASSERT_THAT(table_->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto upgraded, CurrentManifests());
  ASSERT_THAT(upgraded, ::testing::SizeIs(1));
  EXPECT_EQ(upgraded[0].manifest_path, before[0].manifest_path);
  EXPECT_FALSE(upgraded[0].first_row_id.has_value());

  ASSERT_THAT(concurrent->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto append, concurrent->NewFastAppend());
  append->AppendFile(file_b_);
  ASSERT_THAT(append->Commit(), IsOk());
  ASSERT_THAT(table_->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto after, CurrentManifests());
  auto source =
      std::ranges::find(after, before[0].manifest_path, &ManifestFile::manifest_path);
  ASSERT_NE(source, after.end());
  EXPECT_EQ(source->sequence_number, before[0].sequence_number);
  EXPECT_EQ(source->min_sequence_number, before[0].min_sequence_number);
  EXPECT_TRUE(source->first_row_id.has_value());

  EXPECT_THAT(txn->Commit(), HasErrorMessage("Deleted manifest metadata changed"));
  EXPECT_EQ(txn->state(), TransactionState::kFailed);
  EXPECT_TRUE(FileExists(replacement.manifest_path));
  EXPECT_TRUE(FileExists(source->manifest_path));
}

TEST_P(RewriteManifestsTest, RewriteDataManifestsPreservesDeletes) {
  if (GetParam() == 1) {
    GTEST_SKIP() << "Delete manifests require format version 2 or higher";
  }

  ASSERT_THAT(AppendFiles({file_a_, file_b_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto append_snapshot, table_->current_snapshot());
  const int64_t append_snapshot_id = append_snapshot->snapshot_id;
  const int64_t append_snapshot_sequence_number = append_snapshot->sequence_number;

  auto delete_a = MakeDeleteFile("a-pos-deletes", 1, file_a_->file_path);
  auto delete_a2 = MakeEqualityDeleteFile("a2-deletes", 1);
  ASSERT_THAT(AppendDeleteFiles({delete_a, delete_a2}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto delete_snapshot, table_->current_snapshot());
  const int64_t delete_snapshot_id = delete_snapshot->snapshot_id;
  const int64_t delete_snapshot_sequence_number = delete_snapshot->sequence_number;

  ICEBERG_UNWRAP_OR_FAIL(auto data_before, CurrentManifests());
  ICEBERG_UNWRAP_OR_FAIL(auto deletes_before, CurrentDeleteManifests());
  ASSERT_EQ(data_before.size(), 1U);
  ASSERT_EQ(deletes_before.size(), 1U);
  const std::string delete_manifest_path = deletes_before[0].manifest_path;

  ICEBERG_UNWRAP_OR_FAIL(auto rewrite, table_->NewRewriteManifests());
  rewrite->ClusterBy([](const DataFile& file) { return file.file_path; });
  EXPECT_THAT(rewrite->Commit(), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto data_manifests, CurrentManifests());
  ASSERT_EQ(data_manifests.size(), 2U);
  ICEBERG_UNWRAP_OR_FAIL(auto data_manifest_a,
                         ManifestContainingPath(data_manifests, file_a_->file_path));
  ICEBERG_UNWRAP_OR_FAIL(auto data_manifest_b,
                         ManifestContainingPath(data_manifests, file_b_->file_path));
  ExpectManifestEntriesWithSequenceNumbers(
      *data_manifest_a, {file_a_->file_path}, {ManifestStatus::kExisting},
      {append_snapshot_id}, {append_snapshot_sequence_number},
      {append_snapshot_sequence_number});
  ExpectManifestEntriesWithSequenceNumbers(
      *data_manifest_b, {file_b_->file_path}, {ManifestStatus::kExisting},
      {append_snapshot_id}, {append_snapshot_sequence_number},
      {append_snapshot_sequence_number});

  ICEBERG_UNWRAP_OR_FAIL(auto delete_manifests, CurrentDeleteManifests());
  ASSERT_EQ(delete_manifests.size(), 1U);
  EXPECT_EQ(delete_manifests[0].manifest_path, delete_manifest_path);
  ExpectManifestEntriesWithSequenceNumbers(
      delete_manifests[0], {delete_a->file_path, delete_a2->file_path},
      {ManifestStatus::kAdded, ManifestStatus::kAdded},
      {delete_snapshot_id, delete_snapshot_id},
      {delete_snapshot_sequence_number, delete_snapshot_sequence_number},
      {delete_snapshot_sequence_number, delete_snapshot_sequence_number});
  ICEBERG_UNWRAP_OR_FAIL(auto delete_entries, ReadManifestEntries(delete_manifests[0]));
  std::unordered_map<std::string, DataFile::Content> delete_content_by_path;
  for (const auto& entry : delete_entries) {
    ASSERT_NE(entry.data_file, nullptr);
    delete_content_by_path.emplace(entry.data_file->file_path, entry.data_file->content);
  }
  EXPECT_EQ(delete_content_by_path.at(delete_a->file_path),
            DataFile::Content::kPositionDeletes);
  EXPECT_EQ(delete_content_by_path.at(delete_a2->file_path),
            DataFile::Content::kEqualityDeletes);
}

TEST_P(RewriteManifestsTest, ReplaceDeleteManifestsOnly) {
  if (GetParam() == 1) {
    GTEST_SKIP() << "Delete manifests require format version 2 or higher";
  }

  ASSERT_THAT(AppendFiles({file_a_, file_b_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto append_snapshot, table_->current_snapshot());
  const int64_t append_snapshot_id = append_snapshot->snapshot_id;
  const int64_t append_snapshot_sequence_number = append_snapshot->sequence_number;

  auto delete_a = MakeDeleteFile("replace-delete-a", 1, file_a_->file_path);
  auto delete_a2 = MakeEqualityDeleteFile("replace-delete-a2", 1);
  ASSERT_THAT(AppendDeleteFiles({delete_a, delete_a2}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto delete_snapshot, table_->current_snapshot());
  const int64_t delete_snapshot_id = delete_snapshot->snapshot_id;
  const int64_t delete_snapshot_sequence_number = delete_snapshot->sequence_number;
  ICEBERG_UNWRAP_OR_FAIL(auto original_delete_manifests, CurrentDeleteManifests());
  ASSERT_EQ(original_delete_manifests.size(), 1U);

  ICEBERG_UNWRAP_OR_FAIL(
      auto new_delete_manifest_a,
      WriteExistingManifest("delete-manifest-file-1", delete_snapshot_id, {delete_a},
                            ManifestContent::kDeletes));
  ICEBERG_UNWRAP_OR_FAIL(
      auto new_delete_manifest_a2,
      WriteExistingManifest("delete-manifest-file-2", delete_snapshot_id, {delete_a2},
                            ManifestContent::kDeletes));

  ICEBERG_UNWRAP_OR_FAIL(auto rewrite, table_->NewRewriteManifests());
  rewrite->DeleteManifest(original_delete_manifests[0])
      .AddManifest(new_delete_manifest_a)
      .AddManifest(new_delete_manifest_a2);
  EXPECT_THAT(rewrite->Commit(), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto data_manifests, CurrentManifests());
  ASSERT_EQ(data_manifests.size(), 1U);
  ExpectManifestEntriesWithSequenceNumbers(
      data_manifests[0], {file_a_->file_path, file_b_->file_path},
      {ManifestStatus::kAdded, ManifestStatus::kAdded},
      {append_snapshot_id, append_snapshot_id},
      {append_snapshot_sequence_number, append_snapshot_sequence_number},
      {append_snapshot_sequence_number, append_snapshot_sequence_number});

  ICEBERG_UNWRAP_OR_FAIL(auto delete_manifests, CurrentDeleteManifests());
  ASSERT_EQ(delete_manifests.size(), 2U);
  ExpectManifestEntriesWithSequenceNumbers(
      delete_manifests[0], {delete_a->file_path}, {ManifestStatus::kExisting},
      {delete_snapshot_id}, {delete_snapshot_sequence_number},
      {delete_snapshot_sequence_number});
  ExpectManifestEntriesWithSequenceNumbers(
      delete_manifests[1], {delete_a2->file_path}, {ManifestStatus::kExisting},
      {delete_snapshot_id}, {delete_snapshot_sequence_number},
      {delete_snapshot_sequence_number});
  ICEBERG_UNWRAP_OR_FAIL(auto delete_entries_a, ReadManifestEntries(delete_manifests[0]));
  ASSERT_EQ(delete_entries_a.size(), 1U);
  ASSERT_NE(delete_entries_a[0].data_file, nullptr);
  EXPECT_EQ(delete_entries_a[0].data_file->content, DataFile::Content::kPositionDeletes);
  ICEBERG_UNWRAP_OR_FAIL(auto delete_entries_a2,
                         ReadManifestEntries(delete_manifests[1]));
  ASSERT_EQ(delete_entries_a2.size(), 1U);
  ASSERT_NE(delete_entries_a2[0].data_file, nullptr);
  EXPECT_EQ(delete_entries_a2[0].data_file->content, DataFile::Content::kEqualityDeletes);
}

TEST_P(RewriteManifestsTest, ReplaceDataAndDeleteManifests) {
  if (GetParam() == 1) {
    GTEST_SKIP() << "Delete manifests require format version 2 or higher";
  }

  ASSERT_THAT(AppendFiles({file_a_, file_b_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto append_snapshot, table_->current_snapshot());
  const int64_t append_snapshot_id = append_snapshot->snapshot_id;
  const int64_t append_snapshot_sequence_number = append_snapshot->sequence_number;

  auto delete_a = MakeDeleteFile("replace-data-delete-a", 1, file_a_->file_path);
  auto delete_a2 = MakeEqualityDeleteFile("replace-data-delete-a2", 1);
  ASSERT_THAT(AppendDeleteFiles({delete_a, delete_a2}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto delete_snapshot, table_->current_snapshot());
  const int64_t delete_snapshot_id = delete_snapshot->snapshot_id;
  const int64_t delete_snapshot_sequence_number = delete_snapshot->sequence_number;
  ICEBERG_UNWRAP_OR_FAIL(auto original_data_manifests, CurrentManifests());
  ICEBERG_UNWRAP_OR_FAIL(auto original_delete_manifests, CurrentDeleteManifests());
  ASSERT_EQ(original_data_manifests.size(), 1U);
  ASSERT_EQ(original_delete_manifests.size(), 1U);

  ICEBERG_UNWRAP_OR_FAIL(auto new_data_manifest_a,
                         WriteExistingManifest("manifest-file-1", append_snapshot_id,
                                               {file_a_}, ManifestContent::kData));
  ICEBERG_UNWRAP_OR_FAIL(auto new_data_manifest_b,
                         WriteExistingManifest("manifest-file-2", append_snapshot_id,
                                               {file_b_}, ManifestContent::kData));
  ICEBERG_UNWRAP_OR_FAIL(
      auto new_delete_manifest_a,
      WriteExistingManifest("delete-manifest-file-1", delete_snapshot_id, {delete_a},
                            ManifestContent::kDeletes));
  ICEBERG_UNWRAP_OR_FAIL(
      auto new_delete_manifest_a2,
      WriteExistingManifest("delete-manifest-file-2", delete_snapshot_id, {delete_a2},
                            ManifestContent::kDeletes));

  ICEBERG_UNWRAP_OR_FAIL(auto rewrite, table_->NewRewriteManifests());
  rewrite->DeleteManifest(original_data_manifests[0])
      .AddManifest(new_data_manifest_a)
      .AddManifest(new_data_manifest_b)
      .DeleteManifest(original_delete_manifests[0])
      .AddManifest(new_delete_manifest_a)
      .AddManifest(new_delete_manifest_a2);
  EXPECT_THAT(rewrite->Commit(), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto data_manifests, CurrentManifests());
  ASSERT_EQ(data_manifests.size(), 2U);
  ICEBERG_UNWRAP_OR_FAIL(auto data_manifest_a,
                         ManifestContainingPath(data_manifests, file_a_->file_path));
  ICEBERG_UNWRAP_OR_FAIL(auto data_manifest_b,
                         ManifestContainingPath(data_manifests, file_b_->file_path));
  ExpectManifestEntriesWithSequenceNumbers(
      *data_manifest_a, {file_a_->file_path}, {ManifestStatus::kExisting},
      {append_snapshot_id}, {append_snapshot_sequence_number},
      {append_snapshot_sequence_number});
  ExpectManifestEntriesWithSequenceNumbers(
      *data_manifest_b, {file_b_->file_path}, {ManifestStatus::kExisting},
      {append_snapshot_id}, {append_snapshot_sequence_number},
      {append_snapshot_sequence_number});

  ICEBERG_UNWRAP_OR_FAIL(auto delete_manifests, CurrentDeleteManifests());
  ASSERT_EQ(delete_manifests.size(), 2U);
  ExpectManifestEntriesWithSequenceNumbers(
      delete_manifests[0], {delete_a->file_path}, {ManifestStatus::kExisting},
      {delete_snapshot_id}, {delete_snapshot_sequence_number},
      {delete_snapshot_sequence_number});
  ExpectManifestEntryContents(delete_manifests[0], {delete_a->file_path},
                              {DataFile::Content::kPositionDeletes});
  ExpectManifestEntriesWithSequenceNumbers(
      delete_manifests[1], {delete_a2->file_path}, {ManifestStatus::kExisting},
      {delete_snapshot_id}, {delete_snapshot_sequence_number},
      {delete_snapshot_sequence_number});
  ExpectManifestEntryContents(delete_manifests[1], {delete_a2->file_path},
                              {DataFile::Content::kEqualityDeletes});
}

TEST_P(RewriteManifestsTest, DeleteManifestReplacementConcurrentAppend) {
  if (GetParam() == 1) {
    GTEST_SKIP() << "Delete manifests require format version 2 or higher";
  }

  ASSERT_THAT(AppendFiles({file_a_, file_b_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto append_snapshot, table_->current_snapshot());
  const int64_t append_snapshot_id = append_snapshot->snapshot_id;
  const int64_t append_snapshot_sequence_number = append_snapshot->sequence_number;

  auto delete_a = MakeDeleteFile("concurrent-append-delete-a", 1, file_a_->file_path);
  auto delete_a2 = MakeEqualityDeleteFile("concurrent-append-delete-a2", 1);
  ASSERT_THAT(AppendDeleteFiles({delete_a, delete_a2}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto delete_snapshot, table_->current_snapshot());
  const int64_t delete_snapshot_id = delete_snapshot->snapshot_id;
  const int64_t delete_snapshot_sequence_number = delete_snapshot->sequence_number;
  ICEBERG_UNWRAP_OR_FAIL(auto original_delete_manifests, CurrentDeleteManifests());
  ASSERT_EQ(original_delete_manifests.size(), 1U);

  ICEBERG_UNWRAP_OR_FAIL(
      auto new_delete_manifest_a,
      WriteExistingManifest("delete-manifest-file-1", delete_snapshot_id, {delete_a},
                            ManifestContent::kDeletes));
  ICEBERG_UNWRAP_OR_FAIL(
      auto new_delete_manifest_a2,
      WriteExistingManifest("delete-manifest-file-2", delete_snapshot_id, {delete_a2},
                            ManifestContent::kDeletes));

  ICEBERG_UNWRAP_OR_FAIL(auto rewrite, table_->NewRewriteManifests());
  rewrite->DeleteManifest(original_delete_manifests[0])
      .AddManifest(new_delete_manifest_a)
      .AddManifest(new_delete_manifest_a2);

  ASSERT_THAT(AppendFiles({file_c_, file_d_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto concurrent_snapshot, table_->current_snapshot());
  const int64_t concurrent_snapshot_id = concurrent_snapshot->snapshot_id;
  const int64_t concurrent_snapshot_sequence_number =
      concurrent_snapshot->sequence_number;
  ICEBERG_UNWRAP_OR_FAIL(auto data_before_rewrite, CurrentManifests());
  ICEBERG_UNWRAP_OR_FAIL(auto deletes_before_rewrite, CurrentDeleteManifests());
  ASSERT_EQ(data_before_rewrite.size(), 2U);
  ASSERT_EQ(deletes_before_rewrite.size(), 1U);

  EXPECT_THAT(rewrite->Commit(), IsOk());
  EXPECT_THAT(table_->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto rewrite_snapshot, table_->current_snapshot());
  ValidateSummary(rewrite_snapshot, /*replaced=*/1, /*kept=*/2, /*created=*/2,
                  /*entry_count=*/0);

  ICEBERG_UNWRAP_OR_FAIL(auto data_manifests, CurrentManifests());
  ASSERT_EQ(data_manifests.size(), 2U);
  ICEBERG_UNWRAP_OR_FAIL(auto original_data_manifest,
                         ManifestContainingPath(data_manifests, file_a_->file_path));
  ICEBERG_UNWRAP_OR_FAIL(auto concurrent_data_manifest,
                         ManifestContainingPath(data_manifests, file_c_->file_path));
  ExpectManifestEntriesWithSequenceNumbers(
      *original_data_manifest, {file_a_->file_path, file_b_->file_path},
      {ManifestStatus::kAdded, ManifestStatus::kAdded},
      {append_snapshot_id, append_snapshot_id},
      {append_snapshot_sequence_number, append_snapshot_sequence_number},
      {append_snapshot_sequence_number, append_snapshot_sequence_number});
  ExpectManifestEntriesWithSequenceNumbers(
      *concurrent_data_manifest, {file_c_->file_path, file_d_->file_path},
      {ManifestStatus::kAdded, ManifestStatus::kAdded},
      {concurrent_snapshot_id, concurrent_snapshot_id},
      {concurrent_snapshot_sequence_number, concurrent_snapshot_sequence_number},
      {concurrent_snapshot_sequence_number, concurrent_snapshot_sequence_number});

  ICEBERG_UNWRAP_OR_FAIL(auto delete_manifests, CurrentDeleteManifests());
  ASSERT_EQ(delete_manifests.size(), 2U);
  ExpectManifestEntriesWithSequenceNumbers(
      delete_manifests[0], {delete_a->file_path}, {ManifestStatus::kExisting},
      {delete_snapshot_id}, {delete_snapshot_sequence_number},
      {delete_snapshot_sequence_number});
  ExpectManifestEntryContents(delete_manifests[0], {delete_a->file_path},
                              {DataFile::Content::kPositionDeletes});
  ExpectManifestEntriesWithSequenceNumbers(
      delete_manifests[1], {delete_a2->file_path}, {ManifestStatus::kExisting},
      {delete_snapshot_id}, {delete_snapshot_sequence_number},
      {delete_snapshot_sequence_number});
  ExpectManifestEntryContents(delete_manifests[1], {delete_a2->file_path},
                              {DataFile::Content::kEqualityDeletes});
}

TEST_P(RewriteManifestsTest, DeleteManifestReplacementConcurrentDeleteFileRemoval) {
  if (GetParam() == 1) {
    GTEST_SKIP() << "Delete manifests require format version 2 or higher";
  }

  ASSERT_THAT(AppendFiles({file_a_, file_b_}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto append_snapshot, table_->current_snapshot());
  const int64_t append_snapshot_id = append_snapshot->snapshot_id;
  const int64_t append_snapshot_sequence_number = append_snapshot->sequence_number;

  auto delete_a = MakeDeleteFile("concurrent-removal-delete-a", 1, file_a_->file_path);
  auto delete_a2 = MakeEqualityDeleteFile("concurrent-removal-delete-a2", 1);
  ASSERT_THAT(AppendDeleteFiles({delete_a, delete_a2}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto first_delete_snapshot, table_->current_snapshot());
  const int64_t first_delete_snapshot_id = first_delete_snapshot->snapshot_id;
  const int64_t first_delete_snapshot_sequence_number =
      first_delete_snapshot->sequence_number;
  ICEBERG_UNWRAP_OR_FAIL(auto first_delete_manifests, CurrentDeleteManifests());
  ASSERT_EQ(first_delete_manifests.size(), 1U);
  const auto original_delete_manifest = first_delete_manifests[0];

  auto delete_b = MakeDeleteFile("concurrent-removal-delete-b", 2, file_b_->file_path);
  auto delete_c2 = MakeEqualityDeleteFile("concurrent-removal-delete-c2", 3);
  ASSERT_THAT(AppendDeleteFiles({delete_b, delete_c2}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto second_delete_snapshot, table_->current_snapshot());
  const int64_t second_delete_snapshot_id = second_delete_snapshot->snapshot_id;
  const int64_t second_delete_snapshot_sequence_number =
      second_delete_snapshot->sequence_number;

  ICEBERG_UNWRAP_OR_FAIL(
      auto new_delete_manifest_a,
      WriteExistingManifest("delete-concurrent-removal-a", first_delete_snapshot_id,
                            {delete_a}, ManifestContent::kDeletes));
  ICEBERG_UNWRAP_OR_FAIL(
      auto new_delete_manifest_a2,
      WriteExistingManifest("delete-concurrent-removal-a2", first_delete_snapshot_id,
                            {delete_a2}, ManifestContent::kDeletes));

  ICEBERG_UNWRAP_OR_FAIL(auto rewrite, table_->NewRewriteManifests());
  rewrite->DeleteManifest(original_delete_manifest)
      .AddManifest(new_delete_manifest_a)
      .AddManifest(new_delete_manifest_a2);

  ASSERT_THAT(RemoveDeleteFiles({delete_b}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto concurrent_snapshot, table_->current_snapshot());
  const int64_t concurrent_snapshot_id = concurrent_snapshot->snapshot_id;
  ICEBERG_UNWRAP_OR_FAIL(auto data_before_rewrite, CurrentManifests());
  ICEBERG_UNWRAP_OR_FAIL(auto deletes_before_rewrite, CurrentDeleteManifests());
  ASSERT_EQ(data_before_rewrite.size(), 1U);
  ASSERT_EQ(deletes_before_rewrite.size(), 2U);

  EXPECT_THAT(rewrite->Commit(), IsOk());
  EXPECT_THAT(table_->Refresh(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto rewrite_snapshot, table_->current_snapshot());
  ValidateSummary(rewrite_snapshot, /*replaced=*/1, /*kept=*/2, /*created=*/2,
                  /*entry_count=*/0);

  ICEBERG_UNWRAP_OR_FAIL(auto data_manifests, CurrentManifests());
  ASSERT_EQ(data_manifests.size(), 1U);
  ExpectManifestEntriesWithSequenceNumbers(
      data_manifests[0], {file_a_->file_path, file_b_->file_path},
      {ManifestStatus::kAdded, ManifestStatus::kAdded},
      {append_snapshot_id, append_snapshot_id},
      {append_snapshot_sequence_number, append_snapshot_sequence_number},
      {append_snapshot_sequence_number, append_snapshot_sequence_number});

  ICEBERG_UNWRAP_OR_FAIL(auto delete_manifests, CurrentDeleteManifests());
  ASSERT_EQ(delete_manifests.size(), 3U);
  ICEBERG_UNWRAP_OR_FAIL(auto delete_manifest_a,
                         ManifestContainingPath(delete_manifests, delete_a->file_path));
  ICEBERG_UNWRAP_OR_FAIL(auto delete_manifest_a2,
                         ManifestContainingPath(delete_manifests, delete_a2->file_path));
  ICEBERG_UNWRAP_OR_FAIL(auto delete_manifest_b,
                         ManifestContainingPath(delete_manifests, delete_b->file_path));
  ExpectManifestEntriesWithSequenceNumbers(
      *delete_manifest_a, {delete_a->file_path}, {ManifestStatus::kExisting},
      {first_delete_snapshot_id}, {first_delete_snapshot_sequence_number},
      {first_delete_snapshot_sequence_number});
  ExpectManifestEntryContents(*delete_manifest_a, {delete_a->file_path},
                              {DataFile::Content::kPositionDeletes});
  ExpectManifestEntriesWithSequenceNumbers(
      *delete_manifest_a2, {delete_a2->file_path}, {ManifestStatus::kExisting},
      {first_delete_snapshot_id}, {first_delete_snapshot_sequence_number},
      {first_delete_snapshot_sequence_number});
  ExpectManifestEntryContents(*delete_manifest_a2, {delete_a2->file_path},
                              {DataFile::Content::kEqualityDeletes});
  ExpectManifestEntriesWithSequenceNumbers(
      *delete_manifest_b, {delete_b->file_path, delete_c2->file_path},
      {ManifestStatus::kDeleted, ManifestStatus::kExisting},
      {concurrent_snapshot_id, second_delete_snapshot_id},
      {second_delete_snapshot_sequence_number, second_delete_snapshot_sequence_number},
      {second_delete_snapshot_sequence_number, second_delete_snapshot_sequence_number});
  ExpectManifestEntryContents(
      *delete_manifest_b, {delete_b->file_path, delete_c2->file_path},
      {DataFile::Content::kPositionDeletes, DataFile::Content::kEqualityDeletes});
}

TEST_P(RewriteManifestsTest, DeleteManifestReplacementConflictingDeleteFileRemoval) {
  if (GetParam() == 1) {
    GTEST_SKIP() << "Delete manifests require format version 2 or higher";
  }

  ASSERT_THAT(AppendFiles({file_a_, file_b_, file_c_}), IsOk());

  auto delete_a = MakeDeleteFile("conflicting-removal-delete-a", 1, file_a_->file_path);
  auto delete_a2 = MakeEqualityDeleteFile("conflicting-removal-delete-a2", 1);
  ASSERT_THAT(AppendDeleteFiles({delete_a, delete_a2}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto delete_snapshot, table_->current_snapshot());
  const int64_t delete_snapshot_id = delete_snapshot->snapshot_id;
  ICEBERG_UNWRAP_OR_FAIL(auto original_delete_manifests, CurrentDeleteManifests());
  ASSERT_EQ(original_delete_manifests.size(), 1U);
  const auto original_delete_manifest = original_delete_manifests[0];

  ICEBERG_UNWRAP_OR_FAIL(
      auto new_delete_manifest_a,
      WriteExistingManifest("delete-conflicting-removal-a", delete_snapshot_id,
                            {delete_a}, ManifestContent::kDeletes));
  ICEBERG_UNWRAP_OR_FAIL(
      auto new_delete_manifest_a2,
      WriteExistingManifest("delete-conflicting-removal-a2", delete_snapshot_id,
                            {delete_a2}, ManifestContent::kDeletes));

  ICEBERG_UNWRAP_OR_FAIL(auto rewrite, table_->NewRewriteManifests());
  rewrite->DeleteManifest(original_delete_manifest)
      .AddManifest(new_delete_manifest_a)
      .AddManifest(new_delete_manifest_a2);

  ASSERT_THAT(RemoveDeleteFiles({delete_a}), IsOk());

  auto result = rewrite->Commit();
  EXPECT_THAT(result, IsError(ErrorKind::kValidationFailed));
  EXPECT_THAT(result, HasErrorMessage(std::format(
                          "Deleted manifest {} could not be found in the latest snapshot",
                          original_delete_manifest.manifest_path)));
}

TEST_P(RewriteManifestsTest, DeleteManifestReplacementFailure) {
  if (GetParam() == 1) {
    GTEST_SKIP() << "Delete manifests require format version 2 or higher";
  }

  ASSERT_THAT(AppendFiles({file_a_}), IsOk());

  auto delete_a = MakeDeleteFile("failure-delete-a", 1, file_a_->file_path);
  ASSERT_THAT(AppendDeleteFiles({delete_a}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto first_delete_snapshot, table_->current_snapshot());
  const int64_t first_delete_snapshot_id = first_delete_snapshot->snapshot_id;
  const int64_t first_delete_snapshot_sequence_number =
      first_delete_snapshot->sequence_number;

  auto delete_a2 = MakeEqualityDeleteFile("failure-delete-a2", 1);
  ASSERT_THAT(AppendDeleteFiles({delete_a2}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto second_delete_snapshot, table_->current_snapshot());
  const int64_t second_delete_snapshot_id = second_delete_snapshot->snapshot_id;
  const int64_t second_delete_snapshot_sequence_number =
      second_delete_snapshot->sequence_number;
  ICEBERG_UNWRAP_OR_FAIL(auto original_delete_manifests, CurrentDeleteManifests());
  ASSERT_EQ(original_delete_manifests.size(), 2U);

  ICEBERG_UNWRAP_OR_FAIL(
      auto new_delete_manifest,
      WriteExistingDeleteManifest(
          "delete-manifest-file",
          {{delete_a, first_delete_snapshot_id, first_delete_snapshot_sequence_number,
            first_delete_snapshot_sequence_number},
           {delete_a2, second_delete_snapshot_id, second_delete_snapshot_sequence_number,
            second_delete_snapshot_sequence_number}}));
  EXPECT_TRUE(FileExists(new_delete_manifest.manifest_path));

  SetCommitRetryProperties(1);
  BindTableWithFailingCommits(/*failures=*/5);

  ICEBERG_UNWRAP_OR_FAIL(auto rewrite, table_->NewRewriteManifests());
  for (const auto& original_delete_manifest : original_delete_manifests) {
    rewrite->DeleteManifest(original_delete_manifest);
  }
  rewrite->AddManifest(new_delete_manifest);

  auto result = rewrite->Commit();
  EXPECT_THAT(result, IsError(ErrorKind::kCommitFailed));
  EXPECT_THAT(result, HasErrorMessage("Injected failure"));
  EXPECT_TRUE(FileExists(new_delete_manifest.manifest_path));
}

INSTANTIATE_TEST_SUITE_P(RewriteManifestVersions, RewriteManifestsTest,
                         ::testing::Values<int8_t>(1, 2, 3),
                         [](const ::testing::TestParamInfo<int8_t>& info) {
                           return "V" + std::to_string(info.param);
                         });

}  // namespace iceberg
