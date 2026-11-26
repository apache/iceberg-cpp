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

#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <arrow/c/bridge.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "iceberg/arrow/arrow_io_internal.h"
#include "iceberg/avro/avro_register.h"
#include "iceberg/data/data_writer.h"
#include "iceberg/data/file_scan_task_reader.h"
#include "iceberg/data/position_deletes.h"
#include "iceberg/data_table_scan.h"
#include "iceberg/metadata_columns.h"
#include "iceberg/parquet/parquet_register.h"
#include "iceberg/partition_spec.h"
#include "iceberg/schema.h"
#include "iceberg/table.h"
#include "iceberg/table_metadata.h"
#include "iceberg/table_properties.h"
#include "iceberg/test/arrow_test_util.h"
#include "iceberg/test/matchers.h"
#include "iceberg/test/mock_catalog.h"
#include "iceberg/test/position_delete_util.h"
#include "iceberg/test/update_test_base.h"
#include "iceberg/update/delete_files.h"
#include "iceberg/update/fast_append.h"
#include "iceberg/update/update_partition_spec.h"
#include "iceberg/update/update_properties.h"
#include "iceberg/update/update_schema.h"

namespace iceberg {
namespace {

class ScanFileIO : public FileIO {
 public:
  MOCK_METHOD(Result<std::unique_ptr<InputFile>>, NewInputFile, (std::string),
              (override));
};

class PositionDeleteV3Test : public MinimalUpdateTestBase {
 protected:
  static void SetUpTestSuite() {
    avro::RegisterAll();
    parquet::RegisterAll();
  }

  int8_t format_version() const override { return 3; }

  void SetUp() override {
    MinimalUpdateTestBase::SetUp();
    ICEBERG_UNWRAP_OR_FAIL(schema_, table_->schema());
    ICEBERG_UNWRAP_OR_FAIL(auto spec, table_->spec());
    ICEBERG_UNWRAP_OR_FAIL(
        auto writer,
        DataWriter::Make({
            .path = table_location_ + "/data/file.parquet",
            .schema = schema_,
            .spec = spec,
            .partition = PartitionValues(Literal::Long(10)),
            .io = file_io_,
            .properties = {{"write.parquet.compression-codec", "uncompressed"}},
        }));
    ICEBERG_UNWRAP_OR_FAIL(
        auto rows,
        TableFromJson(*schema_, "[[10,0,0],[10,1,10],[10,2,20],[10,3,30],[10,4,40]]"));
    ArrowArray array{};
    auto batch = rows->CombineChunksToBatch().ValueOrDie();
    ASSERT_TRUE(::arrow::ExportRecordBatch(*batch, &array).ok());
    ASSERT_THAT(writer->Write(&array), IsOk());
    ASSERT_THAT(writer->Close(), IsOk());
    ICEBERG_UNWRAP_OR_FAIL(auto result, writer->Metadata());
    ICEBERG_UNWRAP_OR_FAIL(auto append, table_->NewFastAppend());
    ASSERT_THAT(append->AppendFile(result.data_files.front()).Commit(), IsOk());
    ASSERT_THAT(table_->Refresh(), IsOk());
  }

  std::shared_ptr<FileScanTask> Task() {
    ICEBERG_ASSIGN_OR_THROW(auto builder, table_->NewScan());
    ICEBERG_ASSIGN_OR_THROW(auto scan, builder->Build());
    ICEBERG_ASSIGN_OR_THROW(auto tasks, scan->PlanFiles());
    return tasks.at(0);
  }

  Status DeletePositions(std::vector<int64_t> positions) {
    const auto snapshot_id = table_->metadata()->current_snapshot_id;
    ICEBERG_ASSIGN_OR_RAISE(
        auto written,
        WritePositionDeletes(*table_, file_io_,
                             {{.task = Task(), .positions = std::move(positions)}}));
    ICEBERG_RETURN_UNEXPECTED(test::CommitPositionDeletes(*table_, snapshot_id, written));
    return table_->Refresh();
  }

  void ExpectRows(const FileScanTask& task, const std::shared_ptr<Schema>& schema,
                  std::string_view json) {
    ICEBERG_UNWRAP_OR_FAIL(
        auto reader,
        FileScanTaskReader::Make(
            {.io = file_io_, .table_schema = schema, .projected_schema = schema}));
    ICEBERG_UNWRAP_OR_FAIL(auto stream, reader->Open(task));
    ICEBERG_UNWRAP_OR_FAIL(auto actual, ReadArrowTable(std::move(stream)));
    ICEBERG_UNWRAP_OR_FAIL(auto expected, TableFromJson(*schema, json));
    EXPECT_TRUE(TablesEqual(*expected, *actual));
  }

  std::shared_ptr<Schema> schema_;
};

class PositionDeleteUpdateTest : public PositionDeleteV3Test {
 protected:
  int8_t format_version() const override { return 2; }

  void SetProperty(const std::string& key, const std::string& value) {
    ICEBERG_UNWRAP_OR_FAIL(auto update, table_->NewUpdateProperties());
    ASSERT_THAT(update->Set(key, value).Commit(), IsOk());
    ASSERT_THAT(table_->Refresh(), IsOk());
  }
};

TEST_F(PositionDeleteUpdateTest, MergesSortedParquetDeletesOnUpgrade) {
  SetProperty(TableProperties::kDeleteParquetCompression.key(), "uncompressed");
  ASSERT_THAT(DeletePositions({3, 1}), IsOk());
  auto positions =
      std::make_shared<Schema>(std::vector<SchemaField>{MetadataColumns::kDeleteFilePos});
  auto v2 = Task();
  const auto& deletion = v2->delete_files().at(0);
  EXPECT_THAT(deletion->file_path,
              ::testing::StartsWith(table_location_ + "/data/x=10/"));
  ExpectRows(FileScanTask(deletion), positions, "[[1],[3]]");
  ExpectRows(*v2, schema_, "[[10,0,0],[10,2,20],[10,4,40]]");

  SetProperty(TableProperties::kFormatVersion.key(), "3");
  ASSERT_THAT(DeletePositions({2}), IsOk());
  auto task = Task();
  ASSERT_EQ(task->delete_files().size(), 1);
  EXPECT_TRUE(task->delete_files().front()->IsDeletionVector());
  ExpectRows(*task, schema_, "[[10,0,0],[10,4,40]]");
}

TEST_F(PositionDeleteV3Test, MergesPreviousVectorAfterPartitionEvolution) {
  ASSERT_THAT(DeletePositions({3, 1}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto evolution, table_->NewUpdatePartitionSpec());
  ASSERT_THAT(evolution->RemoveField("x").Commit(), IsOk());
  ASSERT_THAT(table_->Refresh(), IsOk());

  const auto snapshot_id = table_->metadata()->current_snapshot_id;
  auto input = Task();
  const auto& previous = input->delete_files().at(0);
  auto scan_io = std::make_shared<ScanFileIO>();
  EXPECT_CALL(*scan_io, NewInputFile(previous->file_path))
      .WillOnce(
          [this](std::string path) { return file_io_->NewInputFile(std::move(path)); });
  ICEBERG_UNWRAP_OR_FAIL(
      auto written,
      WritePositionDeletes(*table_, scan_io, {{.task = input, .positions = {2}}}));
  ExpectCurrentSnapshot(snapshot_id);
  EXPECT_THAT(written.referenced_data_files,
              ::testing::ElementsAre(input->data_file()->file_path));
  ASSERT_EQ(written.rewritten_delete_files.size(), 1);
  EXPECT_EQ(written.rewritten_delete_files.front()->file_path, previous->file_path);

  ASSERT_THAT(test::CommitPositionDeletes(*table_, snapshot_id, written), IsOk());
  ASSERT_THAT(table_->Refresh(), IsOk());
  auto task = Task();
  ASSERT_EQ(task->delete_files().size(), 1);
  EXPECT_EQ(task->delete_files().front()->partition_spec_id, previous->partition_spec_id);
  ExpectRows(*task, schema_, "[[10,0,0],[10,4,40]]");
}

TEST_F(PositionDeleteV3Test, LostCommitResponsePreservesPublishedVector) {
  const auto snapshot_id = table_->metadata()->current_snapshot_id;
  ICEBERG_UNWRAP_OR_FAIL(
      auto written,
      WritePositionDeletes(*table_, file_io_, {{.task = Task(), .positions = {2}}}));
  auto mock = std::make_shared<::testing::NiceMock<MockCatalog>>();
  EXPECT_CALL(*mock, UpdateTable(::testing::_, ::testing::_, ::testing::_))
      .WillOnce([this](const auto& name, const auto& requirements,
                       const auto& updates) -> Result<std::shared_ptr<Table>> {
        ICEBERG_RETURN_UNEXPECTED(catalog_->UpdateTable(name, requirements, updates));
        return CommitStateUnknown("lost commit response");
      });
  ICEBERG_UNWRAP_OR_FAIL(
      auto uncertain,
      Table::Make(table_->name(), table_->metadata(),
                  std::string(table_->metadata_file_location()), file_io_, mock));
  EXPECT_THAT(test::CommitPositionDeletes(*uncertain, snapshot_id, written),
              IsError(ErrorKind::kCommitStateUnknown));
  ICEBERG_UNWRAP_OR_FAIL(table_, catalog_->LoadTable(table_ident_));
  ExpectRows(*Task(), schema_, "[[10,0,0],[10,1,10],[10,3,30],[10,4,40]]");
}

TEST_F(PositionDeleteV3Test, RejectsConcurrentVectorAfterColumnRename) {
  const auto snapshot_id = table_->metadata()->current_snapshot_id;
  ICEBERG_UNWRAP_OR_FAIL(
      auto written,
      WritePositionDeletes(*table_, file_io_, {{.task = Task(), .positions = {1}}}));
  ASSERT_THAT(DeletePositions({2}), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto rename, table_->NewUpdateSchema());
  rename->RenameColumn("y", "old_y").RenameColumn("x", "y");
  ASSERT_THAT(rename->Commit(), IsOk());
  ASSERT_THAT(table_->Refresh(), IsOk());

  EXPECT_THAT(test::CommitPositionDeletes(*table_, snapshot_id, written),
              HasErrorMessage("Found concurrently added DV"));
}

TEST_F(PositionDeleteV3Test, ConcurrentRemovalRejectsPreparedDeletes) {
  const auto snapshot_id = table_->metadata()->current_snapshot_id;
  auto task = Task();
  ICEBERG_UNWRAP_OR_FAIL(
      auto written,
      WritePositionDeletes(*table_, file_io_, {{.task = task, .positions = {1}}}));

  ICEBERG_UNWRAP_OR_FAIL(auto removal, table_->NewDeleteFiles());
  ASSERT_THAT(removal->DeleteFile(task->data_file()).Commit(), IsOk());
  ASSERT_THAT(table_->Refresh(), IsOk());

  EXPECT_THAT(test::CommitPositionDeletes(*table_, snapshot_id, written),
              IsError(ErrorKind::kValidationFailed));
  auto io = std::static_pointer_cast<arrow::ArrowFileSystemFileIO>(file_io_);
  ::arrow::fs::FileSelector selector;
  selector.base_dir = table_location_ + "/data";
  const auto files = io->fs()->GetFileInfo(selector).ValueOrDie();
  ASSERT_EQ(files.size(), 1);
  EXPECT_EQ(files.front().path(), task->data_file()->file_path);
}

}  // namespace
}  // namespace iceberg
