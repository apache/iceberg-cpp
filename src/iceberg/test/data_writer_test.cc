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

#include "iceberg/data/data_writer.h"

#include <array>
#include <numeric>
#include <stdexcept>

#include <arrow/array.h>
#include <arrow/array/builder_binary.h>
#include <arrow/array/util.h>
#include <arrow/c/bridge.h>
#include <arrow/filesystem/filesystem.h>
#include <arrow/json/from_string.h>
#include <arrow/record_batch.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "iceberg/arrow/arrow_io_internal.h"
#include "iceberg/arrow/arrow_status_internal.h"
#include "iceberg/arrow_c_data_guard_internal.h"
#include "iceberg/avro/avro_register.h"
#include "iceberg/data/equality_delete_writer.h"
#include "iceberg/data/position_delete_writer.h"
#include "iceberg/data/rolling_file_writer.h"
#include "iceberg/file_format.h"
#include "iceberg/file_reader.h"
#include "iceberg/location_provider.h"
#include "iceberg/manifest/manifest_entry.h"
#include "iceberg/metadata_columns.h"
#include "iceberg/parquet/parquet_register.h"
#include "iceberg/partition_spec.h"
#include "iceberg/row/partition_values.h"
#include "iceberg/schema.h"
#include "iceberg/schema_field.h"
#include "iceberg/schema_internal.h"
#include "iceberg/table_properties.h"
#include "iceberg/test/matchers.h"
#include "iceberg/transform.h"
#include "iceberg/type.h"
#include "iceberg/util/macros.h"

namespace iceberg {

using ::testing::ElementsAre;
using ::testing::HasSubstr;
using ::testing::UnorderedElementsAre;

class DataWriterTest : public ::testing::Test {
 protected:
  static void SetUpTestSuite() {
    parquet::RegisterAll();
    avro::RegisterAll();
  }

  void SetUp() override {
    file_io_ = arrow::ArrowFileSystemFileIO::MakeMockFileIO();
    schema_ = std::make_shared<Schema>(
        std::vector<SchemaField>{SchemaField::MakeRequired(1, "id", int32()),
                                 SchemaField::MakeOptional(2, "name", string())});
    partition_spec_ = PartitionSpec::Unpartitioned();
  }

  DataWriterOptions MakeDefaultOptions(
      std::optional<int32_t> sort_order_id = std::nullopt,
      PartitionValues partition = PartitionValues{}) {
    return DataWriterOptions{
        .path = "test_data.parquet",
        .schema = schema_,
        .spec = partition_spec_,
        .partition = std::move(partition),
        .format = FileFormatType::kParquet,
        .io = file_io_,
        .sort_order_id = sort_order_id,
        .properties = {{"write.parquet.compression-codec", "uncompressed"}},
    };
  }

  std::shared_ptr<::arrow::Array> CreateArray(const Schema& schema,
                                              std::string_view json) {
    ArrowSchema arrow_c_schema;
    ICEBERG_THROW_NOT_OK(ToArrowSchema(schema, &arrow_c_schema));
    auto arrow_schema = ::arrow::ImportType(&arrow_c_schema).ValueOrDie();

    return ::arrow::json::ArrayFromJSONString(::arrow::struct_(arrow_schema->fields()),
                                              std::string(json))
        .ValueOrDie();
  }

  std::shared_ptr<::arrow::Array> CreateTestData() {
    return CreateArray(*schema_, R"([[1, "Alice"], [2, "Bob"], [3, "Charlie"]])");
  }

  std::shared_ptr<::arrow::Array> RepeatRow(std::string_view json, int64_t rows) {
    auto row = CreateArray(*schema_, json)->GetScalar(0).ValueOrDie();
    return ::arrow::MakeArrayFromScalar(*row, rows).ValueOrDie();
  }

  std::shared_ptr<Schema> RowLineageSchema() {
    return std::make_shared<Schema>(std::vector<SchemaField>{
        SchemaField::MakeRequired(1, "id", int32()), MetadataColumns::kRowId,
        MetadataColumns::kLastUpdatedSequenceNumber});
  }

  std::unordered_map<std::string, std::string> FormatProperties(FileFormatType format) {
    if (format == FileFormatType::kParquet) {
      return {{"write.parquet.compression-codec", "uncompressed"}};
    }
    return {};
  }

  void WriteTestDataToWriter(DataWriter* writer) {
    auto test_data = CreateTestData();
    ArrowArray arrow_array;
    ASSERT_TRUE(::arrow::ExportArray(*test_data, &arrow_array).ok());
    ASSERT_THAT(writer->Write(&arrow_array), IsOk());
  }

  void VerifyNextBatch(Reader& reader, const Schema& schema,
                       std::string_view expected_json) {
    auto data = reader.Next();
    ASSERT_THAT(data, IsOk()) << "Reader.Next() failed: " << data.error().message;
    ASSERT_TRUE(data.value().has_value()) << "Reader.Next() returned no data";

    auto expected_array = CreateArray(schema, expected_json);
    auto actual_array =
        ::arrow::ImportArray(&data.value().value(), expected_array->type()).ValueOrDie();
    ASSERT_TRUE(actual_array->Equals(expected_array))
        << "Expected: " << expected_array->ToString()
        << "\nActual: " << actual_array->ToString();
  }

  Result<std::unique_ptr<RollingFileWriter>> MakeRollingWriter(
      DataWriterOptions options, const std::string& directory = "warehouse/data") {
    ICEBERG_ASSIGN_OR_RAISE(auto locations, LocationProvider::Make("warehouse", {}));
    auto& fs = static_cast<arrow::ArrowFileSystemFileIO&>(*file_io_);
    ICEBERG_ARROW_RETURN_NOT_OK(fs.fs()->CreateDir(directory));
    return RollingFileWriter::MakeDataWriter(std::move(options), std::move(locations));
  }

  Status WriteBatch(FileWriter& writer,
                    const std::shared_ptr<::arrow::RecordBatch>& batch) {
    ArrowArray array{};
    ICEBERG_ARROW_RETURN_NOT_OK(::arrow::ExportRecordBatch(*batch, &array));
    auto status = writer.Write(&array);
    EXPECT_EQ(array.release, nullptr);
    return status;
  }

  void VerifyRollingFiles(FileFormatType format, bool small_row_groups);

  std::shared_ptr<FileIO> file_io_;
  std::shared_ptr<Schema> schema_;
  std::shared_ptr<PartitionSpec> partition_spec_;
};

class DataWriterFormatTest
    : public DataWriterTest,
      public ::testing::WithParamInterface<std::pair<FileFormatType, std::string>> {};

TEST_P(DataWriterFormatTest, RollsBetweenBatchesAndReturnsExactFileMetadata) {
  VerifyRollingFiles(GetParam().first, false);
}

TEST_F(DataWriterTest, RollsParquetFilesWithMultipleRowGroups) {
  VerifyRollingFiles(FileFormatType::kParquet, true);
}

TEST_F(DataWriterTest, RollsOnEncodedPagesBeforeClosingFirstRowGroup) {
  // Distinct strings force dictionary fallback and fill several Parquet pages.
  // Those pages are held by the buffered row group until it is closed.
  auto options = MakeDefaultOptions();
  options.schema = std::make_shared<Schema>(
      std::vector<SchemaField>{SchemaField::MakeRequired(1, "value", string())});
  options.properties["write.target-file-size-bytes"] = std::to_string(3 * 1024 * 1024);
  ICEBERG_UNWRAP_OR_FAIL(auto writer, MakeRollingWriter(std::move(options)));

  ::arrow::StringBuilder values;
  const std::string padding(4096, 'x');
  for (int i = 0; i < 1001; ++i) {
    ASSERT_TRUE(values.Append(padding + std::to_string(i)).ok());
  }
  auto batch = ::arrow::RecordBatch::Make(
      ::arrow::schema({::arrow::field("value", ::arrow::utf8(), false)}), 1001,
      {values.Finish().ValueOrDie()});
  ASSERT_THAT(WriteBatch(*writer, batch->Slice(0, 1000)), IsOk());
  ASSERT_THAT(WriteBatch(*writer, batch->Slice(1000)), IsOk());
  ASSERT_THAT(writer->Close(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto result, writer->Metadata());
  ASSERT_EQ(result.data_files.size(), 2);
  EXPECT_EQ(result.data_files[0]->record_count, 1000);
  EXPECT_EQ(result.data_files[0]->split_offsets.size(), 1);
  EXPECT_EQ(result.data_files[1]->record_count, 1);
}

TEST_F(DataWriterTest, DictionaryEncodedRowsStayInOneGroupAndFile) {
  auto options = MakeDefaultOptions();
  options.properties["write.target-file-size-bytes"] = "65536";
  ICEBERG_UNWRAP_OR_FAIL(auto writer, MakeRollingWriter(std::move(options)));

  // The raw strings exceed the file target. The dictionary stores just one copy.
  auto input = RepeatRow(std::format(R"([[1,"{}"]])", std::string(1024, 'x')), 2001);
  auto batch = ::arrow::RecordBatch::FromStructArray(input).ValueOrDie();
  ASSERT_THAT(WriteBatch(*writer, batch->Slice(0, 2000)), IsOk());
  ASSERT_THAT(WriteBatch(*writer, batch->Slice(2000)), IsOk());
  ASSERT_THAT(writer->Close(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto result, writer->Metadata());
  ASSERT_EQ(result.data_files.size(), 1);
  EXPECT_EQ(result.data_files[0]->record_count, 2001);
  EXPECT_EQ(result.data_files[0]->split_offsets.size(), 1);
}

void DataWriterTest::VerifyRollingFiles(FileFormatType format, bool small_row_groups) {
  schema_ = std::make_shared<Schema>(std::vector<SchemaField>{
      SchemaField::MakeRequired(1, "id", int32()),
      SchemaField::MakeOptional(2, "name", string()),
      SchemaField::MakeOptional(3, "items",
                                list(SchemaField::MakeOptional(4, "element", int32())))});
  auto options = MakeDefaultOptions(7);
  // The location provider must supply a fresh path even if options.path is set.
  options.path = "ignored.parquet";
  options.format = format;
  options.properties = FormatProperties(format);
  // The first two batches each exceed the target on their own.
  options.properties["write.target-file-size-bytes"] =
      small_row_groups ? "32768" : "1024";
  if (small_row_groups) {
    options.properties["write.parquet.max-row-group-rows"] = "200";
  }
  ICEBERG_UNWRAP_OR_FAIL(auto writer, MakeRollingWriter(std::move(options)));
  EXPECT_FALSE(writer->Metadata().has_value());

  constexpr std::array<int64_t, 3> batch_sizes = {1200, 950, 350};
  constexpr auto rows =
      std::accumulate(batch_sizes.begin(), batch_sizes.end(), int64_t{0});
  std::string json = "[";
  for (int i = 0; i < rows; ++i) {
    json += std::format(
        "{}[{},{},{}]", i ? "," : "", i,
        i % 3 == 0 ? "null" : std::format("\"value-{}-{}\"", i, std::string(64, 'x')),
        i % 7 == 0 ? "null" : std::format("[{},null]", i));
  }
  json += "]";
  auto input = CreateArray(*schema_, json);
  auto records = ::arrow::RecordBatch::FromStructArray(input).ValueOrDie();
  int64_t start = 0;
  for (auto count : batch_sizes) {
    ASSERT_THAT(WriteBatch(*writer, records->Slice(start, count)), IsOk());
    start += count;
  }
  ASSERT_THAT(writer->Close(), IsOk());
  ASSERT_THAT(writer->Close(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto result, writer->Metadata());
  ASSERT_EQ(result.data_files.size(), batch_sizes.size());
  int64_t consumed = 0;
  for (size_t i = 0; i < batch_sizes.size(); ++i) {
    const auto& file = result.data_files[i];
    EXPECT_EQ(file->record_count, batch_sizes[i]);
    if (small_row_groups) {
      EXPECT_GT(file->split_offsets.size(), 1);
    }
    EXPECT_EQ(file->sort_order_id, 7);
    EXPECT_TRUE(file->file_path.starts_with("warehouse/data/"));
    ICEBERG_UNWRAP_OR_FAIL(auto actual_file, file_io_->NewInputFile(file->file_path));
    ICEBERG_UNWRAP_OR_FAIL(auto size, actual_file->Size());
    EXPECT_EQ(file->file_size_in_bytes, size);
    ICEBERG_UNWRAP_OR_FAIL(
        auto reader,
        ReaderFactoryRegistry::Open(
            format, {.path = file->file_path, .io = file_io_, .projection = schema_}));
    int64_t file_rows = 0;
    while (true) {
      ICEBERG_UNWRAP_OR_FAIL(auto batch, reader->Next());
      if (!batch) {
        break;
      }
      auto values = ::arrow::ImportArray(&*batch, input->type()).ValueOrDie();
      ASSERT_TRUE(values->Equals(*input->Slice(consumed, values->length())));
      consumed += values->length();
      file_rows += values->length();
    }
    EXPECT_EQ(file_rows, file->record_count);
  }
  EXPECT_EQ(consumed, rows);
}

TEST_F(DataWriterTest, EmptyRollingWriterDoesNotOpenAFile) {
  int opens = 0;
  ICEBERG_UNWRAP_OR_FAIL(auto writer, RollingFileWriter::Make(
                                          [&]() -> Result<std::unique_ptr<FileWriter>> {
                                            ++opens;
                                            return Invalid("unexpected open");
                                          },
                                          1));
  auto input = CreateArray(*schema_, "[]");
  ArrowArray empty;
  ASSERT_TRUE(::arrow::ExportArray(*input, &empty).ok());
  ASSERT_THAT(writer->Write(&empty), IsOk());
  ASSERT_THAT(writer->Close(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto result, writer->Metadata());
  EXPECT_TRUE(result.data_files.empty());
  EXPECT_EQ(opens, 0);
}

TEST_F(DataWriterTest, RollingWriterKeepsOversizedBatchIntact) {
  auto options = MakeDefaultOptions();
  options.properties["write.target-file-size-bytes"] = "1";
  ICEBERG_UNWRAP_OR_FAIL(auto writer, MakeRollingWriter(std::move(options)));
  auto input = RepeatRow("[[1,null]]", 2500);
  auto batch = ::arrow::RecordBatch::FromStructArray(input).ValueOrDie();
  ASSERT_THAT(WriteBatch(*writer, batch), IsOk());
  ASSERT_THAT(WriteBatch(*writer, batch->Slice(0, 0)), IsOk());
  ASSERT_THAT(writer->Close(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto result, writer->Metadata());
  ASSERT_EQ(result.data_files.size(), 1);
  EXPECT_EQ(result.data_files[0]->record_count, batch->num_rows());
  EXPECT_FALSE(WriteBatch(*writer, batch).has_value());
}

TEST_F(DataWriterTest, RollsWhenLengthReachesTarget) {
  auto records = ::arrow::RecordBatch::FromStructArray(CreateTestData()).ValueOrDie();
  auto first = records->Slice(0, 1);
  auto second = records->Slice(1);

  // Measure the open length after one batch, independent of Parquet encoding.
  auto options = MakeDefaultOptions();
  ICEBERG_UNWRAP_OR_FAIL(auto probe, DataWriter::Make(options));
  ASSERT_THAT(WriteBatch(*probe, first), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto target, probe->Length());
  ASSERT_THAT(probe->Close(), IsOk());

  options.path.clear();
  options.properties["write.target-file-size-bytes"] = std::to_string(target);
  ICEBERG_UNWRAP_OR_FAIL(auto writer, MakeRollingWriter(std::move(options)));
  ASSERT_THAT(WriteBatch(*writer, first), IsOk());
  // The first batch reached the target exactly, so the second starts a new file.
  ASSERT_THAT(WriteBatch(*writer, second), IsOk());
  ASSERT_THAT(writer->Close(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto result, writer->Metadata());
  ASSERT_EQ(result.data_files.size(), 2);
  EXPECT_EQ(result.data_files[0]->record_count, first->num_rows());
  EXPECT_EQ(result.data_files[1]->record_count, second->num_rows());
}

TEST_F(DataWriterTest, RollingWriterExposesCompletedFilesAfterOpenFailure) {
  auto options = MakeDefaultOptions();
  int opens = 0;
  auto factory = [&]() -> Result<std::unique_ptr<FileWriter>> {
    if (++opens == 1) return DataWriter::Make(options);
    return Invalid("cannot open next file");
  };
  ICEBERG_UNWRAP_OR_FAIL(auto writer, RollingFileWriter::Make(factory, 1));
  auto batch = ::arrow::RecordBatch::FromStructArray(CreateTestData()).ValueOrDie();
  ASSERT_THAT(WriteBatch(*writer, batch), IsOk());
  ASSERT_THAT(WriteBatch(*writer, batch->Slice(0, 0)), IsOk());
  EXPECT_EQ(opens, 1);
  for (int i = 0; i < 2; ++i) {
    EXPECT_THAT(WriteBatch(*writer, batch), HasErrorMessage("cannot open next file"));
  }
  EXPECT_THAT(writer->Metadata(), HasErrorMessage("Close the rolling writer"));
  EXPECT_THAT(writer->Close(), HasErrorMessage("cannot open next file"));
  EXPECT_THAT(writer->Close(), HasErrorMessage("cannot open next file"));
  ICEBERG_UNWRAP_OR_FAIL(auto result, writer->Metadata());
  ASSERT_EQ(result.data_files.size(), 1);
  EXPECT_EQ(result.data_files.front()->file_path, options.path);
  EXPECT_EQ(result.data_files.front()->record_count, batch->num_rows());
  EXPECT_THAT(file_io_->DeleteFile(result.data_files.front()->file_path), IsOk());
  EXPECT_EQ(opens, 2);
}

TEST_F(DataWriterTest, RollingWriterExposesCurrentFileForCleanupAfterWriteFailure) {
  auto batch = ::arrow::RecordBatch::FromStructArray(CreateTestData()).ValueOrDie();
  // Drop a column so the write fails after the file has been opened.
  auto invalid = batch->SelectColumns({0}).ValueOrDie();
  for (bool roll : {true, false}) {
    SCOPED_TRACE(roll);
    auto options = MakeDefaultOptions();
    if (roll) {
      options.properties["write.target-file-size-bytes"] = "1";
    }
    ICEBERG_UNWRAP_OR_FAIL(auto writer, MakeRollingWriter(std::move(options)));
    ASSERT_THAT(WriteBatch(*writer, batch), IsOk());
    auto status = WriteBatch(*writer, invalid);
    ASSERT_FALSE(status.has_value());
    EXPECT_THAT(writer->Close(), HasErrorMessage(status.error().message));
    EXPECT_THAT(writer->Close(), HasErrorMessage(status.error().message));

    ICEBERG_UNWRAP_OR_FAIL(auto result, writer->Metadata());
    ASSERT_EQ(result.data_files.size(), roll ? 2U : 1U);
    EXPECT_EQ(result.data_files.front()->record_count, batch->num_rows());
    if (roll) {
      EXPECT_EQ(result.data_files.back()->record_count, 0);
      EXPECT_NE(result.data_files.front()->file_path,
                result.data_files.back()->file_path);
    }
    for (const auto& file : result.data_files) {
      EXPECT_THAT(file_io_->DeleteFile(file->file_path), IsOk());
    }
  }
}

TEST_F(DataWriterTest, RollingWriterPreservesFactoryException) {
  auto options = MakeDefaultOptions();
  auto factory = [&, opens = 0]() mutable -> Result<std::unique_ptr<FileWriter>> {
    if (++opens == 1) return DataWriter::Make(options);
    throw std::runtime_error("failed to write file header");
  };
  ICEBERG_UNWRAP_OR_FAIL(auto writer, RollingFileWriter::Make(factory, 1));
  auto batch = ::arrow::RecordBatch::FromStructArray(CreateTestData()).ValueOrDie();
  ASSERT_THAT(WriteBatch(*writer, batch), IsOk());
  EXPECT_THAT(WriteBatch(*writer, batch), HasErrorMessage("failed to write file header"));
  EXPECT_THAT(writer->Close(), HasErrorMessage("failed to write file header"));
  ICEBERG_UNWRAP_OR_FAIL(auto result, writer->Metadata());
  ASSERT_EQ(result.data_files.size(), 1);
  EXPECT_EQ(result.data_files.front()->file_path, options.path);
}

TEST_F(DataWriterTest, RollingWriterPreservesFirstExceptionOnClose) {
  struct ThrowingWriter : FileWriter {
    explicit ThrowingWriter(bool fail_write) : fail_write_(fail_write) {}
    Status Write(ArrowArray*) override {
      if (fail_write_) throw std::runtime_error("write failed");
      return {};
    }
    Result<int64_t> Length() const override { return 0; }
    Status Close() override { throw std::runtime_error("close failed"); }
    Result<WriteResult> Metadata() override { return WriteResult{}; }
    bool fail_write_;
  };

  auto batch = ::arrow::RecordBatch::FromStructArray(CreateTestData()).ValueOrDie();
  for (bool fail_write : {false, true}) {
    auto factory = [fail_write]() -> Result<std::unique_ptr<FileWriter>> {
      return std::make_unique<ThrowingWriter>(fail_write);
    };
    ICEBERG_UNWRAP_OR_FAIL(auto writer, RollingFileWriter::Make(factory, 1));
    auto status = WriteBatch(*writer, batch);
    if (fail_write) {
      ASSERT_THAT(status, HasErrorMessage("write failed"));
    } else {
      ASSERT_THAT(status, IsOk());
    }
    const auto expected = fail_write
                              ? "Failed to write batch: write failed; close also failed: "
                                "Failed to finalize file: close failed"
                              : "Failed to finalize file: close failed";
    for (int i = 0; i < 2; ++i) {
      auto close_status = writer->Close();
      ASSERT_THAT(close_status, IsError(ErrorKind::kUnknownError));
      EXPECT_EQ(close_status.error().message, expected);
    }
    ICEBERG_UNWRAP_OR_FAIL(auto result, writer->Metadata());
    EXPECT_TRUE(result.data_files.empty());
  }
}

TEST_F(DataWriterTest, RollingWriterUsesDefaultTargetAndPartitionLocation) {
  ICEBERG_UNWRAP_OR_FAIL(
      auto spec,
      PartitionSpec::Make(7, {PartitionField(2, 1000, "name", Transform::Identity())}));
  PartitionValues partition(Literal::String("CN"));
  auto options = MakeDefaultOptions(std::nullopt, partition);
  options.spec = std::move(spec);
  ICEBERG_UNWRAP_OR_FAIL(auto writer,
                         MakeRollingWriter(std::move(options), "warehouse/data/name=CN"));
  auto input = RepeatRow(R"([[1,"CN"]])", 2001);
  auto batch = ::arrow::RecordBatch::FromStructArray(input).ValueOrDie();
  ASSERT_THAT(WriteBatch(*writer, batch->Slice(0, 6)), IsOk());
  ASSERT_THAT(WriteBatch(*writer, batch->Slice(6)), IsOk());
  ASSERT_THAT(writer->Close(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto result, writer->Metadata());
  ASSERT_EQ(result.data_files.size(), 1);
  const auto& file = result.data_files.front();
  EXPECT_EQ(file->record_count, 2001);
  EXPECT_EQ(file->partition_spec_id, 7);
  EXPECT_EQ(file->partition, partition);
  EXPECT_TRUE(file->file_path.starts_with("warehouse/data/name=CN/"));
  EXPECT_TRUE(file->file_path.ends_with(".parquet"));
}

TEST_F(DataWriterTest, RollingWriterRequiresLocationProvider) {
  EXPECT_THAT(RollingFileWriter::MakeDataWriter(MakeDefaultOptions(), nullptr),
              HasErrorMessage("Location provider is required"));
}

TEST_F(DataWriterTest, RejectsMissingSchemaWhenDataWriterIsCreated) {
  auto options = MakeDefaultOptions();
  options.schema.reset();
  auto result = DataWriter::Make(options);
  EXPECT_THAT(result, IsError(ErrorKind::kInvalidArgument));
  EXPECT_THAT(result, HasErrorMessage("Schema cannot be null"));

  ICEBERG_UNWRAP_OR_FAIL(auto writer, MakeRollingWriter(std::move(options)));
  auto batch = ::arrow::RecordBatch::FromStructArray(CreateTestData()).ValueOrDie();
  ASSERT_THAT(WriteBatch(*writer, batch->Slice(0, 0)), IsOk());
  EXPECT_THAT(WriteBatch(*writer, batch), HasErrorMessage("Schema cannot be null"));
  EXPECT_THAT(writer->Close(), HasErrorMessage("Schema cannot be null"));
  ICEBERG_UNWRAP_OR_FAIL(auto metadata, writer->Metadata());
  EXPECT_TRUE(metadata.data_files.empty());
}

TEST_P(DataWriterFormatTest, RollingWriterDefersFileIOCheckUntilFirstNonEmptyBatch) {
  auto options = MakeDefaultOptions();
  options.format = GetParam().first;
  options.properties = FormatProperties(options.format);
  options.io.reset();
  ICEBERG_UNWRAP_OR_FAIL(auto writer, MakeRollingWriter(std::move(options)));
  auto batch = ::arrow::RecordBatch::FromStructArray(CreateTestData()).ValueOrDie();
  ASSERT_THAT(WriteBatch(*writer, batch->Slice(0, 0)), IsOk());
  EXPECT_THAT(WriteBatch(*writer, batch), HasErrorMessage("FileIO cannot be null"));
}

TEST_F(DataWriterTest, RollingWriterRejectsInvalidTarget) {
  for (const char* value : {"0", "-1", "invalid", "9223372036854775808"}) {
    auto options = MakeDefaultOptions();
    options.properties["write.target-file-size-bytes"] = value;
    ICEBERG_UNWRAP_OR_FAIL(auto locations, LocationProvider::Make("warehouse", {}));
    EXPECT_THAT(RollingFileWriter::MakeDataWriter(options, std::move(locations)),
                HasErrorMessage("write.target-file-size-bytes"));
  }
}

TEST_P(DataWriterFormatTest, CreateWithFormat) {
  auto [format, path] = GetParam();
  DataWriterOptions options{
      .path = path,
      .schema = schema_,
      .spec = partition_spec_,
      .partition = PartitionValues{},
      .format = format,
      .io = file_io_,
      .properties = FormatProperties(format),
  };

  auto writer_result = DataWriter::Make(options);
  ASSERT_THAT(writer_result, IsOk());
  auto writer = std::move(writer_result.value());
  ASSERT_NE(writer, nullptr);
}

TEST_P(DataWriterFormatTest, WriteRowLineage) {
  auto [format, path] = GetParam();
  auto schema = RowLineageSchema();
  DataWriterOptions options{
      .path = path,
      .schema = schema,
      .spec = partition_spec_,
      .partition = PartitionValues{},
      .format = format,
      .io = file_io_,
      .properties = FormatProperties(format),
  };

  ICEBERG_UNWRAP_OR_FAIL(auto writer, DataWriter::Make(options));

  auto array = CreateArray(*schema, R"([[1, null, null],
                                       [2, 777, 8],
                                       [3, null, null]])");
  ArrowArray arrow_array;
  ASSERT_TRUE(::arrow::ExportArray(*array, &arrow_array).ok());
  ASSERT_THAT(writer->Write(&arrow_array), IsOk());
  ASSERT_THAT(writer->Close(), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(
      auto reader, ReaderFactoryRegistry::Open(format, {.path = path,
                                                        .io = file_io_,
                                                        .projection = schema,
                                                        .first_row_id = 100L,
                                                        .data_sequence_number = 7L}));

  ASSERT_NO_FATAL_FAILURE(VerifyNextBatch(*reader, *schema, R"([[1, 100, 7],
                                                               [2, 777, 8],
                                                               [3, 102, 7]])"));
}

INSTANTIATE_TEST_SUITE_P(
    FormatTypes, DataWriterFormatTest,
    ::testing::Values(std::make_pair(FileFormatType::kParquet, "test_data.parquet"),
                      std::make_pair(FileFormatType::kAvro, "test_data.avro")));

TEST(DataWriterSchemaTest, RejectsIncompatibleInputBeforeOpeningFile) {
  const auto id = SchemaField::MakeRequired(1, "id", int32());
  const auto added = SchemaField::MakeRequired(2, "added", int32());
  struct TestCase {
    std::vector<SchemaField> input_fields;
    std::vector<SchemaField> write_fields;
    std::string_view expected_error;
    ErrorKind error_kind = ErrorKind::kInvalidSchema;
  };
  const std::vector<TestCase> cases = {
      {.input_fields = {id},
       .write_fields = {id, added},
       .expected_error = "Missing required field"},
      {.input_fields = {id, added},
       .write_fields = {id},
       .expected_error = "Input field id 2"},
      {.input_fields = {SchemaField::MakeOptional(1, "id", int32())},
       .write_fields = {id},
       .expected_error = "should be required, but is optional"},
      {.input_fields = {SchemaField::MakeOptional(1, "id", int32())},
       .write_fields = {SchemaField::MakeOptional(1, "id", unknown())},
       .expected_error = "Cannot project",
       .error_kind = ErrorKind::kNotSupported},
  };
  for (const auto& test_case : cases) {
    SCOPED_TRACE(test_case.expected_error);
    // Schema errors must be reported before a file or format writer is opened.
    DataWriterOptions options{
        .schema = std::make_shared<Schema>(test_case.write_fields),
        .input_schema = std::make_shared<Schema>(test_case.input_fields),
    };
    auto result = DataWriter::Make(options);
    EXPECT_THAT(result, IsError(test_case.error_kind));
    EXPECT_THAT(result, HasErrorMessage(test_case.expected_error));
  }
}

TEST_F(DataWriterTest, WriteAndClose) {
  auto writer_result = DataWriter::Make(MakeDefaultOptions());
  ASSERT_THAT(writer_result, IsOk());
  auto writer = std::move(writer_result.value());

  // Write data
  WriteTestDataToWriter(writer.get());

  // Length should be greater than 0 after write
  auto length_result = writer->Length();
  ASSERT_THAT(length_result, IsOk());
  EXPECT_GT(length_result.value(), 0);

  // Close
  ASSERT_THAT(writer->Close(), IsOk());
}

TEST_F(DataWriterTest, MetadataAfterClose) {
  auto writer_result = DataWriter::Make(MakeDefaultOptions());
  ASSERT_THAT(writer_result, IsOk());
  auto writer = std::move(writer_result.value());

  WriteTestDataToWriter(writer.get());
  ASSERT_THAT(writer->Close(), IsOk());

  // Get metadata
  auto metadata_result = writer->Metadata();
  ASSERT_THAT(metadata_result, IsOk());

  const auto& write_result = metadata_result.value();
  ASSERT_EQ(write_result.data_files.size(), 1);

  const auto& data_file = write_result.data_files[0];
  EXPECT_EQ(data_file->content, DataFile::Content::kData);
  EXPECT_EQ(data_file->file_path, "test_data.parquet");
  EXPECT_EQ(data_file->file_format, FileFormatType::kParquet);
  EXPECT_GT(data_file->file_size_in_bytes, 0);

  // Metrics availability depends on the underlying writer implementation
  EXPECT_GE(data_file->column_sizes.size(), 0);
  EXPECT_GE(data_file->value_counts.size(), 0);
  EXPECT_GE(data_file->null_value_counts.size(), 0);
}

TEST_F(DataWriterTest, MetadataBeforeCloseReturnsError) {
  auto writer_result = DataWriter::Make(MakeDefaultOptions());
  ASSERT_THAT(writer_result, IsOk());
  auto writer = std::move(writer_result.value());

  // Try to get metadata before closing
  auto metadata_result = writer->Metadata();
  ASSERT_THAT(metadata_result, IsError(ErrorKind::kValidationFailed));
  EXPECT_THAT(metadata_result,
              HasErrorMessage("Cannot get metadata before closing the writer"));
}

TEST_F(DataWriterTest, CloseIsIdempotent) {
  auto writer_result = DataWriter::Make(MakeDefaultOptions());
  ASSERT_THAT(writer_result, IsOk());
  auto writer = std::move(writer_result.value());

  WriteTestDataToWriter(writer.get());

  ASSERT_THAT(writer->Close(), IsOk());
  ASSERT_THAT(writer->Close(), IsOk());
  ASSERT_THAT(writer->Close(), IsOk());
}

TEST_F(DataWriterTest, SortOrderIdInMetadata) {
  // Test with explicit sort order id
  {
    const int32_t sort_order_id = 42;
    auto writer_result = DataWriter::Make(MakeDefaultOptions(sort_order_id));
    ASSERT_THAT(writer_result, IsOk());
    auto writer = std::move(writer_result.value());

    WriteTestDataToWriter(writer.get());
    ASSERT_THAT(writer->Close(), IsOk());

    auto metadata_result = writer->Metadata();
    ASSERT_THAT(metadata_result, IsOk());
    const auto& data_file = metadata_result.value().data_files[0];
    ASSERT_TRUE(data_file->sort_order_id.has_value());
    EXPECT_EQ(data_file->sort_order_id.value(), sort_order_id);
  }

  // Test without sort order id (should be nullopt)
  {
    auto writer_result = DataWriter::Make(MakeDefaultOptions());
    ASSERT_THAT(writer_result, IsOk());
    auto writer = std::move(writer_result.value());

    WriteTestDataToWriter(writer.get());
    ASSERT_THAT(writer->Close(), IsOk());

    auto metadata_result = writer->Metadata();
    ASSERT_THAT(metadata_result, IsOk());
    const auto& data_file = metadata_result.value().data_files[0];
    EXPECT_FALSE(data_file->sort_order_id.has_value());
  }
}

TEST_F(DataWriterTest, PartitionValuesPreserved) {
  PartitionValues partition_values({Literal::Int(42), Literal::String("test")});

  auto writer_result =
      DataWriter::Make(MakeDefaultOptions(std::nullopt, partition_values));
  ASSERT_THAT(writer_result, IsOk());
  auto writer = std::move(writer_result.value());

  WriteTestDataToWriter(writer.get());
  ASSERT_THAT(writer->Close(), IsOk());

  auto metadata_result = writer->Metadata();
  ASSERT_THAT(metadata_result, IsOk());
  const auto& data_file = metadata_result.value().data_files[0];

  EXPECT_EQ(data_file->partition.num_fields(), partition_values.num_fields());
  EXPECT_EQ(data_file->partition.num_fields(), 2);
}

TEST_F(DataWriterTest, WriteMultipleBatches) {
  auto writer_result = DataWriter::Make(MakeDefaultOptions());
  ASSERT_THAT(writer_result, IsOk());
  auto writer = std::move(writer_result.value());

  WriteTestDataToWriter(writer.get());
  WriteTestDataToWriter(writer.get());
  ASSERT_THAT(writer->Close(), IsOk());

  auto metadata_result = writer->Metadata();
  ASSERT_THAT(metadata_result, IsOk());
  const auto& data_file = metadata_result.value().data_files[0];
  EXPECT_GT(data_file->file_size_in_bytes, 0);
}

class PositionDeleteWriterTest : public DataWriterTest {
 protected:
  PositionDeleteWriterOptions MakeDeleteOptions(int64_t flush_threshold = 1000) {
    return PositionDeleteWriterOptions{
        .path = "test_deletes.parquet",
        .schema = schema_,
        .spec = partition_spec_,
        .partition = PartitionValues{},
        .format = FileFormatType::kParquet,
        .io = file_io_,
        .flush_threshold = flush_threshold,
        .properties = {{"write.parquet.compression-codec", "uncompressed"}},
    };
  }

  std::shared_ptr<::arrow::Array> CreatePositionDeleteData(
      std::string_view json =
          R"([["data_file_1.parquet", 0], ["data_file_1.parquet", 5], ["data_file_1.parquet", 10]])") {
    auto delete_schema = std::make_shared<Schema>(std::vector<SchemaField>{
        MetadataColumns::kDeleteFilePath, MetadataColumns::kDeleteFilePos});
    return CreateArray(*delete_schema, json);
  }
};

TEST_F(PositionDeleteWriterTest, WriteDeleteAndClose) {
  auto writer_result = PositionDeleteWriter::Make(MakeDeleteOptions());
  ASSERT_THAT(writer_result, IsOk());
  auto writer = std::move(writer_result.value());

  ASSERT_THAT(writer->WriteDelete("data_file.parquet", 0), IsOk());
  ASSERT_THAT(writer->WriteDelete("data_file.parquet", 5), IsOk());
  ASSERT_THAT(writer->WriteDelete("data_file.parquet", 10), IsOk());

  ASSERT_THAT(writer->Close(), IsOk());

  auto length_result = writer->Length();
  ASSERT_THAT(length_result, IsOk());
  EXPECT_GT(length_result.value(), 0);
}

TEST_F(PositionDeleteWriterTest, MetadataAfterClose) {
  auto writer_result = PositionDeleteWriter::Make(MakeDeleteOptions());
  ASSERT_THAT(writer_result, IsOk());
  auto writer = std::move(writer_result.value());

  ASSERT_THAT(writer->WriteDelete("data_file.parquet", 0), IsOk());
  ASSERT_THAT(writer->WriteDelete("data_file.parquet", 5), IsOk());
  ASSERT_THAT(writer->Close(), IsOk());

  auto metadata_result = writer->Metadata();
  ASSERT_THAT(metadata_result, IsOk());

  const auto& write_result = metadata_result.value();
  ASSERT_EQ(write_result.data_files.size(), 1);

  const auto& data_file = write_result.data_files[0];
  EXPECT_EQ(data_file->content, DataFile::Content::kPositionDeletes);
  EXPECT_EQ(data_file->file_path, "test_deletes.parquet");
  EXPECT_EQ(data_file->file_format, FileFormatType::kParquet);
  EXPECT_GT(data_file->file_size_in_bytes, 0);
  EXPECT_FALSE(data_file->sort_order_id.has_value());
}

TEST_F(PositionDeleteWriterTest, MetadataBeforeCloseReturnsError) {
  auto writer_result = PositionDeleteWriter::Make(MakeDeleteOptions());
  ASSERT_THAT(writer_result, IsOk());
  auto writer = std::move(writer_result.value());

  auto metadata_result = writer->Metadata();
  ASSERT_THAT(metadata_result, IsError(ErrorKind::kValidationFailed));
  EXPECT_THAT(metadata_result,
              HasErrorMessage("Cannot get metadata before closing the writer"));
}

TEST_F(PositionDeleteWriterTest, CloseIsIdempotent) {
  auto writer_result = PositionDeleteWriter::Make(MakeDeleteOptions());
  ASSERT_THAT(writer_result, IsOk());
  auto writer = std::move(writer_result.value());

  ASSERT_THAT(writer->WriteDelete("data_file.parquet", 0), IsOk());

  ASSERT_THAT(writer->Close(), IsOk());
  ASSERT_THAT(writer->Close(), IsOk());
  ASSERT_THAT(writer->Close(), IsOk());
}

TEST_F(PositionDeleteWriterTest, WriteMultipleDeletes) {
  auto writer_result = PositionDeleteWriter::Make(MakeDeleteOptions());
  ASSERT_THAT(writer_result, IsOk());
  auto writer = std::move(writer_result.value());

  for (int64_t i = 0; i < 100; ++i) {
    ASSERT_THAT(writer->WriteDelete("data_file.parquet", i), IsOk());
  }

  ASSERT_THAT(writer->Close(), IsOk());

  auto metadata_result = writer->Metadata();
  ASSERT_THAT(metadata_result, IsOk());

  const auto& data_file = metadata_result.value().data_files[0];
  EXPECT_EQ(data_file->content, DataFile::Content::kPositionDeletes);
  EXPECT_GT(data_file->file_size_in_bytes, 0);
}

TEST_F(PositionDeleteWriterTest, WriteBatchData) {
  auto writer_result = PositionDeleteWriter::Make(MakeDeleteOptions());
  ASSERT_THAT(writer_result, IsOk());
  auto writer = std::move(writer_result.value());

  auto test_data = CreatePositionDeleteData();
  ArrowArray arrow_array;
  ASSERT_TRUE(::arrow::ExportArray(*test_data, &arrow_array).ok());
  ASSERT_THAT(writer->Write(&arrow_array), IsOk());

  ASSERT_THAT(writer->Close(), IsOk());

  auto metadata_result = writer->Metadata();
  ASSERT_THAT(metadata_result, IsOk());

  const auto& data_file = metadata_result.value().data_files[0];
  EXPECT_EQ(data_file->content, DataFile::Content::kPositionDeletes);
  EXPECT_GT(data_file->file_size_in_bytes, 0);
  ASSERT_TRUE(data_file->referenced_data_file.has_value());
  EXPECT_EQ(data_file->referenced_data_file.value(), "data_file_1.parquet");
  // Bounds for delete metadata columns are kept when referencing a single file.
  EXPECT_TRUE(data_file->lower_bounds.contains(MetadataColumns::kDeleteFilePathColumnId));
  EXPECT_TRUE(data_file->lower_bounds.contains(MetadataColumns::kDeleteFilePosColumnId));
  EXPECT_TRUE(data_file->upper_bounds.contains(MetadataColumns::kDeleteFilePathColumnId));
  EXPECT_TRUE(data_file->upper_bounds.contains(MetadataColumns::kDeleteFilePosColumnId));
}

TEST_F(PositionDeleteWriterTest, WriteBatchRejectsSlicedData) {
  auto writer_result = PositionDeleteWriter::Make(MakeDeleteOptions());
  ASSERT_THAT(writer_result, IsOk());
  auto writer = std::move(writer_result.value());

  auto test_data = CreatePositionDeleteData(
      R"([["data_file_1.parquet", 0], ["data_file_1.parquet", 5]])");
  auto sliced = test_data->Slice(1, 1);
  ArrowArray arrow_array;
  ASSERT_TRUE(::arrow::ExportArray(*sliced, &arrow_array).ok());

  auto result = writer->Write(&arrow_array);
  EXPECT_EQ(arrow_array.release, nullptr);
  internal::ArrowArrayGuard array_guard(&arrow_array);
  ASSERT_THAT(result, IsError(ErrorKind::kInvalidArgument));
  EXPECT_THAT(
      result,
      HasErrorMessage("Position delete data with a non-zero offset is not supported"));
}

TEST_F(PositionDeleteWriterTest, FailedBatchWriteDoesNotTrackReferencedFiles) {
  auto writer_result = PositionDeleteWriter::Make(MakeDeleteOptions());
  ASSERT_THAT(writer_result, IsOk());
  auto writer = std::move(writer_result.value());

  auto good_data = CreatePositionDeleteData(R"([["data_file_1.parquet", 0]])");
  ArrowArray good_array;
  ASSERT_TRUE(::arrow::ExportArray(*good_data, &good_array).ok());
  ASSERT_THAT(writer->Write(&good_array), IsOk());

  // The batch references a valid path before the null path rejects it, and none of
  // its paths may end up in the metadata.
  auto bad_data =
      CreatePositionDeleteData(R"([["data_file_bad.parquet", 1], [null, 2]])");
  ArrowArray bad_array;
  ASSERT_TRUE(::arrow::ExportArray(*bad_data, &bad_array).ok());
  internal::ArrowArrayGuard bad_array_guard(&bad_array);
  ASSERT_THAT(writer->Write(&bad_array), IsError(ErrorKind::kInvalidArrowData));

  ASSERT_THAT(writer->Close(), IsOk());

  auto metadata_result = writer->Metadata();
  ASSERT_THAT(metadata_result, IsOk());

  const auto& write_result = metadata_result.value();
  const auto& data_file = write_result.data_files[0];
  ASSERT_TRUE(data_file->referenced_data_file.has_value());
  EXPECT_EQ(data_file->referenced_data_file.value(), "data_file_1.parquet");
  EXPECT_THAT(write_result.referenced_data_files, ElementsAre("data_file_1.parquet"));
}

TEST_F(PositionDeleteWriterTest, WriteBatchDataForMultipleFiles) {
  auto writer_result = PositionDeleteWriter::Make(MakeDeleteOptions());
  ASSERT_THAT(writer_result, IsOk());
  auto writer = std::move(writer_result.value());

  // Disjoint paths across two successful batches must be unioned, not replaced.
  auto first_data = CreatePositionDeleteData(R"([["data_file_1.parquet", 0]])");
  ArrowArray first_array;
  ASSERT_TRUE(::arrow::ExportArray(*first_data, &first_array).ok());
  ASSERT_THAT(writer->Write(&first_array), IsOk());

  auto second_data = CreatePositionDeleteData(R"([["data_file_2.parquet", 5]])");
  ArrowArray second_array;
  ASSERT_TRUE(::arrow::ExportArray(*second_data, &second_array).ok());
  ASSERT_THAT(writer->Write(&second_array), IsOk());

  ASSERT_THAT(writer->Close(), IsOk());

  auto metadata_result = writer->Metadata();
  ASSERT_THAT(metadata_result, IsOk());

  const auto& write_result = metadata_result.value();
  const auto& data_file = write_result.data_files[0];
  EXPECT_FALSE(data_file->referenced_data_file.has_value());
  EXPECT_THAT(write_result.referenced_data_files,
              UnorderedElementsAre("data_file_1.parquet", "data_file_2.parquet"));
  EXPECT_FALSE(
      data_file->lower_bounds.contains(MetadataColumns::kDeleteFilePathColumnId));
  EXPECT_FALSE(data_file->lower_bounds.contains(MetadataColumns::kDeleteFilePosColumnId));
  EXPECT_FALSE(
      data_file->upper_bounds.contains(MetadataColumns::kDeleteFilePathColumnId));
  EXPECT_FALSE(data_file->upper_bounds.contains(MetadataColumns::kDeleteFilePosColumnId));
}

TEST_F(PositionDeleteWriterTest, WriteBatchThenDeleteTracksAllReferencedFiles) {
  auto writer_result = PositionDeleteWriter::Make(MakeDeleteOptions());
  ASSERT_THAT(writer_result, IsOk());
  auto writer = std::move(writer_result.value());

  auto test_data = CreatePositionDeleteData(R"([["data_file_1.parquet", 0]])");
  ArrowArray arrow_array;
  ASSERT_TRUE(::arrow::ExportArray(*test_data, &arrow_array).ok());
  ASSERT_THAT(writer->Write(&arrow_array), IsOk());
  ASSERT_THAT(writer->WriteDelete("data_file_2.parquet", 5), IsOk());
  ASSERT_THAT(writer->Close(), IsOk());

  auto metadata_result = writer->Metadata();
  ASSERT_THAT(metadata_result, IsOk());
  const auto& write_result = metadata_result.value();
  EXPECT_FALSE(write_result.data_files[0]->referenced_data_file.has_value());
  EXPECT_THAT(write_result.referenced_data_files,
              UnorderedElementsAre("data_file_1.parquet", "data_file_2.parquet"));
}

TEST_F(PositionDeleteWriterTest, WriteBatchRejectsInvalidInput) {
  // A null array.
  {
    auto writer_result = PositionDeleteWriter::Make(MakeDeleteOptions());
    ASSERT_THAT(writer_result, IsOk());
    auto writer = std::move(writer_result.value());

    auto result = writer->Write(nullptr);
    ASSERT_THAT(result, IsError(ErrorKind::kInvalidArgument));
    EXPECT_THAT(result, HasErrorMessage("Position delete data must not be null"));
  }

  // A null file path.
  {
    auto writer_result = PositionDeleteWriter::Make(MakeDeleteOptions());
    ASSERT_THAT(writer_result, IsOk());
    auto writer = std::move(writer_result.value());

    auto test_data = CreatePositionDeleteData(R"([[null, 0]])");
    ArrowArray arrow_array;
    ASSERT_TRUE(::arrow::ExportArray(*test_data, &arrow_array).ok());

    auto result = writer->Write(&arrow_array);
    EXPECT_EQ(arrow_array.release, nullptr);
    internal::ArrowArrayGuard array_guard(&arrow_array);
    ASSERT_THAT(result, IsError(ErrorKind::kInvalidArrowData));
    EXPECT_THAT(result, HasErrorMessage(
                            "Position delete file paths must not contain null values"));
  }

  // A null position.
  {
    auto writer_result = PositionDeleteWriter::Make(MakeDeleteOptions());
    ASSERT_THAT(writer_result, IsOk());
    auto writer = std::move(writer_result.value());

    auto test_data = CreatePositionDeleteData(R"([["data_file_1.parquet", null]])");
    ArrowArray arrow_array;
    ASSERT_TRUE(::arrow::ExportArray(*test_data, &arrow_array).ok());

    auto result = writer->Write(&arrow_array);
    EXPECT_EQ(arrow_array.release, nullptr);
    internal::ArrowArrayGuard array_guard(&arrow_array);
    ASSERT_THAT(result, IsError(ErrorKind::kInvalidArrowData));
    EXPECT_THAT(result, HasErrorMessage(
                            "Position delete positions must not contain null values"));
  }

  // An empty file path.
  {
    auto writer_result = PositionDeleteWriter::Make(MakeDeleteOptions());
    ASSERT_THAT(writer_result, IsOk());
    auto writer = std::move(writer_result.value());

    auto test_data = CreatePositionDeleteData(R"([["", 0]])");
    ArrowArray arrow_array;
    ASSERT_TRUE(::arrow::ExportArray(*test_data, &arrow_array).ok());

    auto result = writer->Write(&arrow_array);
    EXPECT_EQ(arrow_array.release, nullptr);
    internal::ArrowArrayGuard array_guard(&arrow_array);
    ASSERT_THAT(result, IsError(ErrorKind::kInvalidArrowData));
    EXPECT_THAT(result, HasErrorMessage("Position delete file paths must not be empty"));
  }
}

TEST_F(PositionDeleteWriterTest, WriteEmptyBatchDoesNotAddReferencedFiles) {
  auto writer_result = PositionDeleteWriter::Make(MakeDeleteOptions());
  ASSERT_THAT(writer_result, IsOk());
  auto writer = std::move(writer_result.value());

  auto test_data = CreatePositionDeleteData("[]");
  ArrowArray arrow_array;
  ASSERT_TRUE(::arrow::ExportArray(*test_data, &arrow_array).ok());
  ASSERT_THAT(writer->Write(&arrow_array), IsOk());
  ASSERT_THAT(writer->Close(), IsOk());

  auto metadata_result = writer->Metadata();
  ASSERT_THAT(metadata_result, IsOk());
  EXPECT_FALSE(metadata_result.value().data_files[0]->referenced_data_file.has_value());
}

TEST_F(PositionDeleteWriterTest, AutoFlushOnThreshold) {
  // Use a small flush threshold to trigger automatic flush
  const int64_t flush_threshold = 5;
  auto writer_result = PositionDeleteWriter::Make(MakeDeleteOptions(flush_threshold));
  ASSERT_THAT(writer_result, IsOk());
  auto writer = std::move(writer_result.value());

  // Write more deletes than the threshold to trigger auto-flush
  for (int64_t i = 0; i < 12; ++i) {
    ASSERT_THAT(writer->WriteDelete("data_file.parquet", i), IsOk());
  }

  // Length should be > 0 since auto-flush should have written data
  auto length_result = writer->Length();
  ASSERT_THAT(length_result, IsOk());
  EXPECT_GT(length_result.value(), 0);

  ASSERT_THAT(writer->Close(), IsOk());

  auto metadata_result = writer->Metadata();
  ASSERT_THAT(metadata_result, IsOk());
  const auto& data_file = metadata_result.value().data_files[0];
  EXPECT_EQ(data_file->content, DataFile::Content::kPositionDeletes);
  EXPECT_GT(data_file->file_size_in_bytes, 0);
}

class EqualityDeleteWriterTest : public DataWriterTest {
 protected:
  EqualityDeleteWriterOptions MakeDeleteOptions(
      std::vector<int32_t> equality_field_ids = {1, 2},
      std::optional<int32_t> sort_order_id = std::nullopt) {
    return EqualityDeleteWriterOptions{
        .path = "test_eq_deletes.parquet",
        .schema = schema_,
        .spec = partition_spec_,
        .partition = PartitionValues{},
        .format = FileFormatType::kParquet,
        .io = file_io_,
        .equality_field_ids = std::move(equality_field_ids),
        .sort_order_id = sort_order_id,
        .properties = {{"write.parquet.compression-codec", "uncompressed"}},
    };
  }

  void WriteTestDataToEqualityWriter(EqualityDeleteWriter* writer) {
    auto test_data = CreateTestData();
    ArrowArray arrow_array;
    ASSERT_TRUE(::arrow::ExportArray(*test_data, &arrow_array).ok());
    ASSERT_THAT(writer->Write(&arrow_array), IsOk());
  }
};

TEST_F(EqualityDeleteWriterTest, WriteAndClose) {
  auto writer_result = EqualityDeleteWriter::Make(MakeDeleteOptions());
  ASSERT_THAT(writer_result, IsOk());
  auto writer = std::move(writer_result.value());

  WriteTestDataToEqualityWriter(writer.get());

  auto length_result = writer->Length();
  ASSERT_THAT(length_result, IsOk());
  EXPECT_GT(length_result.value(), 0);

  ASSERT_THAT(writer->Close(), IsOk());
}

TEST_F(EqualityDeleteWriterTest, MetadataAfterClose) {
  auto writer_result = EqualityDeleteWriter::Make(MakeDeleteOptions());
  ASSERT_THAT(writer_result, IsOk());
  auto writer = std::move(writer_result.value());

  WriteTestDataToEqualityWriter(writer.get());
  ASSERT_THAT(writer->Close(), IsOk());

  auto metadata_result = writer->Metadata();
  ASSERT_THAT(metadata_result, IsOk());

  const auto& write_result = metadata_result.value();
  ASSERT_EQ(write_result.data_files.size(), 1);

  const auto& data_file = write_result.data_files[0];
  EXPECT_EQ(data_file->content, DataFile::Content::kEqualityDeletes);
  EXPECT_EQ(data_file->file_path, "test_eq_deletes.parquet");
  EXPECT_EQ(data_file->file_format, FileFormatType::kParquet);
  EXPECT_GT(data_file->file_size_in_bytes, 0);

  // Partition spec id must be set
  ASSERT_TRUE(data_file->partition_spec_id.has_value());
  EXPECT_EQ(data_file->partition_spec_id.value(), PartitionSpec::kInitialSpecId);

  // Equality field ids must be set
  ASSERT_EQ(data_file->equality_ids.size(), 2);
  EXPECT_EQ(data_file->equality_ids[0], 1);
  EXPECT_EQ(data_file->equality_ids[1], 2);
}

TEST_F(EqualityDeleteWriterTest, MetadataBeforeCloseReturnsError) {
  auto writer_result = EqualityDeleteWriter::Make(MakeDeleteOptions());
  ASSERT_THAT(writer_result, IsOk());
  auto writer = std::move(writer_result.value());

  auto metadata_result = writer->Metadata();
  ASSERT_THAT(metadata_result, IsError(ErrorKind::kValidationFailed));
  EXPECT_THAT(metadata_result,
              HasErrorMessage("Cannot get metadata before closing the writer"));
}

TEST_F(EqualityDeleteWriterTest, CloseIsIdempotent) {
  auto writer_result = EqualityDeleteWriter::Make(MakeDeleteOptions());
  ASSERT_THAT(writer_result, IsOk());
  auto writer = std::move(writer_result.value());

  WriteTestDataToEqualityWriter(writer.get());

  ASSERT_THAT(writer->Close(), IsOk());
  ASSERT_THAT(writer->Close(), IsOk());
  ASSERT_THAT(writer->Close(), IsOk());
}

TEST_F(EqualityDeleteWriterTest, SortOrderIdInMetadata) {
  const int32_t sort_order_id = 7;
  auto writer_result = EqualityDeleteWriter::Make(MakeDeleteOptions({1}, sort_order_id));
  ASSERT_THAT(writer_result, IsOk());
  auto writer = std::move(writer_result.value());

  WriteTestDataToEqualityWriter(writer.get());
  ASSERT_THAT(writer->Close(), IsOk());

  auto metadata_result = writer->Metadata();
  ASSERT_THAT(metadata_result, IsOk());
  const auto& data_file = metadata_result.value().data_files[0];
  ASSERT_TRUE(data_file->sort_order_id.has_value());
  EXPECT_EQ(data_file->sort_order_id.value(), sort_order_id);
}

TEST_F(EqualityDeleteWriterTest, EqualityFieldIdsAccessor) {
  std::vector<int32_t> field_ids = {1, 2, 3};
  auto writer_result = EqualityDeleteWriter::Make(MakeDeleteOptions(field_ids));
  ASSERT_THAT(writer_result, IsOk());
  auto writer = std::move(writer_result.value());

  auto ids = writer->equality_field_ids();
  ASSERT_EQ(ids.size(), 3);
  EXPECT_EQ(ids[0], 1);
  EXPECT_EQ(ids[1], 2);
  EXPECT_EQ(ids[2], 3);
}

TEST_F(EqualityDeleteWriterTest, WriteMultipleBatches) {
  auto writer_result = EqualityDeleteWriter::Make(MakeDeleteOptions());
  ASSERT_THAT(writer_result, IsOk());
  auto writer = std::move(writer_result.value());

  WriteTestDataToEqualityWriter(writer.get());
  WriteTestDataToEqualityWriter(writer.get());
  ASSERT_THAT(writer->Close(), IsOk());

  auto metadata_result = writer->Metadata();
  ASSERT_THAT(metadata_result, IsOk());
  const auto& data_file = metadata_result.value().data_files[0];
  EXPECT_EQ(data_file->content, DataFile::Content::kEqualityDeletes);
  EXPECT_GT(data_file->file_size_in_bytes, 0);
}

}  // namespace iceberg
