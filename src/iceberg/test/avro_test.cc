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

#include <algorithm>
#include <array>
#include <format>
#include <initializer_list>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include <arrow/array.h>
#include <arrow/array/array_base.h>
#include <arrow/array/builder_binary.h>
#include <arrow/array/builder_primitive.h>
#include <arrow/c/bridge.h>
#include <arrow/extension/uuid.h>
#include <arrow/filesystem/filesystem.h>
#include <arrow/json/from_string.h>
#include <arrow/record_batch.h>
#include <avro/Compiler.hh>
#include <avro/DataFile.hh>
#include <avro/Generic.hh>
#include <gtest/gtest.h>

#include "iceberg/arrow/arrow_io_internal.h"
#include "iceberg/avro/avro_constants.h"
#include "iceberg/avro/avro_register.h"
#include "iceberg/avro/avro_stream_internal.h"
#include "iceberg/avro/avro_writer.h"
#include "iceberg/expression/literal.h"
#include "iceberg/file_reader.h"
#include "iceberg/metadata_columns.h"
#include "iceberg/name_mapping.h"
#include "iceberg/schema.h"
#include "iceberg/schema_internal.h"
#include "iceberg/test/matchers.h"
#include "iceberg/test/std_io.h"
#include "iceberg/test/temp_file_test_base.h"
#include "iceberg/test/test_resource.h"
#include "iceberg/type.h"
#include "iceberg/util/checked_cast.h"
#include "iceberg/util/uuid.h"

namespace iceberg::avro {

namespace {

::avro::NodePtr UnwrapOptional(const ::avro::NodePtr& node) {
  if (node->type() != ::avro::AVRO_UNION) {
    return node;
  }

  for (size_t i = 0; i < node->leaves(); ++i) {
    if (node->leafAt(i)->type() != ::avro::AVRO_NULL) {
      return node->leafAt(i);
    }
  }
  return node;
}

std::optional<int32_t> FieldIdAt(const ::avro::NodePtr& node, size_t index) {
  if (index >= node->customAttributes()) {
    return std::nullopt;
  }

  auto field_id = node->customAttributesAt(index).getAttribute(std::string(kFieldIdProp));
  if (!field_id.has_value()) {
    return std::nullopt;
  }
  return std::stoi(field_id.value());
}

constexpr std::array<uint8_t, Uuid::kLength> kUuidBytes1 = {
    0x12, 0x3e, 0x45, 0x67, 0xe8, 0x9b, 0x12, 0xd3,
    0xa4, 0x56, 0x42, 0x66, 0x14, 0x17, 0x40, 0x00};
constexpr std::array<uint8_t, Uuid::kLength> kUuidBytes2 = {
    0xf7, 0x9c, 0x3e, 0x09, 0x67, 0x7c, 0x4b, 0xbd,
    0xa4, 0x79, 0x3f, 0x34, 0x9c, 0xb7, 0x85, 0xe7};

std::shared_ptr<::arrow::Array> MakeUuidArray(
    std::initializer_list<const std::array<uint8_t, Uuid::kLength>*> values) {
  ::arrow::FixedSizeBinaryBuilder uuid_storage_builder(
      ::arrow::fixed_size_binary(Uuid::kLength));
  for (const auto* value : values) {
    EXPECT_TRUE(uuid_storage_builder.Append(value->data()).ok());
  }
  auto uuid_storage = uuid_storage_builder.Finish().ValueOrDie();
  return ::arrow::ExtensionType::WrapArray(::arrow::extension::uuid(), uuid_storage);
}

std::shared_ptr<::arrow::Array> MakeInt32Array(std::initializer_list<int32_t> values) {
  ::arrow::Int32Builder builder;
  for (auto value : values) {
    EXPECT_TRUE(builder.Append(value).ok());
  }
  return builder.Finish().ValueOrDie();
}

std::shared_ptr<::arrow::Array> MakeStringArray(
    std::initializer_list<std::string_view> values) {
  ::arrow::StringBuilder builder;
  for (auto value : values) {
    EXPECT_TRUE(builder.Append(value).ok());
  }
  return builder.Finish().ValueOrDie();
}

}  // namespace

class AvroReaderTest : public TempFileTestBase {
 protected:
  static void SetUpTestSuite() { RegisterAll(); }

  void SetUp() override {
    TempFileTestBase::SetUp();
    file_io_ = arrow::ArrowFileSystemFileIO::MakeMockFileIO();
    temp_avro_file_ = "avro_reader_test.avro";
  }

  bool skip_datum_{true};

  void CreateSimpleAvroFile(
      std::string_view rows = R"([[1, "Alice"], [2, "Bob"], [3, "Charlie"]])") {
    // Create simple avro file using the writer API instead of direct Avro library
    auto schema = std::make_shared<Schema>(std::vector<SchemaField>{
        SchemaField::MakeRequired(1, "id", std::make_shared<IntType>()),
        SchemaField::MakeOptional(2, "name", std::make_shared<StringType>())});

    ArrowSchema arrow_c_schema;
    ASSERT_THAT(ToArrowSchema(*schema, &arrow_c_schema), IsOk());
    auto arrow_schema = ::arrow::ImportType(&arrow_c_schema).ValueOrDie();

    auto array =
        ::arrow::json::ArrayFromJSONString(::arrow::struct_(arrow_schema->fields()), rows)
            .ValueOrDie();

    struct ArrowArray arrow_array;
    auto export_result = ::arrow::ExportArray(*array, &arrow_array);
    ASSERT_TRUE(export_result.ok());

    auto writer_result =
        WriterFactoryRegistry::Open(FileFormatType::kAvro, {
                                                               .path = temp_avro_file_,
                                                               .schema = schema,
                                                               .io = file_io_,
                                                           });
    ASSERT_TRUE(writer_result.has_value());
    auto writer = std::move(writer_result.value());
    ASSERT_THAT(writer->Write(&arrow_array), IsOk());
    ASSERT_THAT(writer->Close(), IsOk());
  }

  void CreateRowLineageAvroFile() {
    auto schema = RowLineageSchema();

    ArrowSchema arrow_c_schema;
    ASSERT_THAT(ToArrowSchema(*schema, &arrow_c_schema), IsOk());
    auto arrow_schema = ::arrow::ImportType(&arrow_c_schema).ValueOrDie();

    auto array =
        ::arrow::json::ArrayFromJSONString(::arrow::struct_(arrow_schema->fields()),
                                           R"([[1, null, null],
                                              [2, 777, 8],
                                              [3, 778, null]])")
            .ValueOrDie();

    struct ArrowArray arrow_array;
    auto export_result = ::arrow::ExportArray(*array, &arrow_array);
    ASSERT_TRUE(export_result.ok());

    auto writer_result =
        WriterFactoryRegistry::Open(FileFormatType::kAvro, {
                                                               .path = temp_avro_file_,
                                                               .schema = schema,
                                                               .io = file_io_,
                                                           });
    ASSERT_TRUE(writer_result.has_value());
    auto writer = std::move(writer_result.value());
    ASSERT_THAT(writer->Write(&arrow_array), IsOk());
    ASSERT_THAT(writer->Close(), IsOk());
  }

  std::shared_ptr<Schema> RowLineageSchema() {
    return std::make_shared<Schema>(std::vector<SchemaField>{
        SchemaField::MakeRequired(1, "id", int32()),
        MetadataColumns::kRowId,
        MetadataColumns::kLastUpdatedSequenceNumber,
    });
  }

  Result<std::unique_ptr<Reader>> OpenRowLineageReader(
      const std::shared_ptr<Schema>& schema,
      std::optional<int64_t> first_row_id = std::nullopt,
      std::optional<int64_t> data_sequence_number = std::nullopt) {
    ReaderProperties properties;
    properties.Set(ReaderProperties::kAvroSkipDatum, skip_datum_);
    return ReaderFactoryRegistry::Open(FileFormatType::kAvro,
                                       {.path = temp_avro_file_,
                                        .io = file_io_,
                                        .projection = schema,
                                        .first_row_id = first_row_id,
                                        .data_sequence_number = data_sequence_number,
                                        .properties = std::move(properties)});
  }

  void VerifyNextBatch(Reader& reader, std::string_view expected_json) {
    // Boilerplate to get Arrow schema
    auto schema_result = reader.Schema();
    ASSERT_THAT(schema_result, IsOk());
    auto arrow_c_schema = std::move(schema_result.value());
    auto import_schema_result = ::arrow::ImportType(&arrow_c_schema);
    auto arrow_schema = import_schema_result.ValueOrDie();

    // Boilerplate to get Arrow array
    auto data = reader.Next();
    ASSERT_THAT(data, IsOk());
    ASSERT_TRUE(data.value().has_value());
    auto arrow_c_array = data.value().value();
    auto data_result = ::arrow::ImportArray(&arrow_c_array, arrow_schema);
    auto arrow_array = data_result.ValueOrDie();

    // Verify data
    auto expected_array =
        ::arrow::json::ArrayFromJSONString(arrow_schema, expected_json).ValueOrDie();
    ASSERT_TRUE(arrow_array->Equals(*expected_array));
  }

  void VerifyExhausted(Reader& reader) {
    auto data = reader.Next();
    ASSERT_THAT(data, IsOk());
    ASSERT_FALSE(data.value().has_value());
  }

  void WriteAndVerify(std::shared_ptr<Schema> schema,
                      const std::string& expected_string) {
    ArrowSchema arrow_c_schema;
    ASSERT_THAT(ToArrowSchema(*schema, &arrow_c_schema), IsOk());

    auto arrow_schema_result = ::arrow::ImportType(&arrow_c_schema);
    ASSERT_TRUE(arrow_schema_result.ok());
    auto arrow_schema = arrow_schema_result.ValueOrDie();

    auto array_result = ::arrow::json::ArrayFromJSONString(arrow_schema, expected_string);
    ASSERT_TRUE(array_result.ok());
    auto array = array_result.ValueOrDie();

    struct ArrowArray arrow_array;
    auto export_result = ::arrow::ExportArray(*array, &arrow_array);
    ASSERT_TRUE(export_result.ok());

    std::unordered_map<std::string, std::string> metadata = {{"k1", "v1"}, {"k2", "v2"}};

    auto writer_result =
        WriterFactoryRegistry::Open(FileFormatType::kAvro, {.path = temp_avro_file_,
                                                            .schema = schema,
                                                            .io = file_io_,
                                                            .metadata = metadata});
    ASSERT_TRUE(writer_result.has_value());
    auto writer = std::move(writer_result.value());
    ASSERT_THAT(writer->Write(&arrow_array), IsOk());
    ASSERT_THAT(writer->Close(), IsOk());
    ICEBERG_UNWRAP_OR_FAIL(auto written_length, writer->length());

    ReaderProperties reader_properties;
    reader_properties.Set(ReaderProperties::kAvroSkipDatum, skip_datum_);

    auto reader_result = ReaderFactoryRegistry::Open(
        FileFormatType::kAvro, {.path = temp_avro_file_,
                                .length = written_length,
                                .io = file_io_,
                                .projection = schema,
                                .properties = std::move(reader_properties)});
    ASSERT_THAT(reader_result, IsOk());
    auto reader = std::move(reader_result.value());
    ASSERT_NO_FATAL_FAILURE(VerifyNextBatch(*reader, expected_string));
    ASSERT_NO_FATAL_FAILURE(VerifyExhausted(*reader));

    auto metadata_result = reader->Metadata();
    ASSERT_THAT(metadata_result, IsOk());
    auto read_metadata = std::move(metadata_result.value());
    for (const auto& [key, value] : metadata) {
      auto it = read_metadata.find(key);
      ASSERT_NE(it, read_metadata.end());
      ASSERT_EQ(it->second, value);
    }
  }

  std::shared_ptr<FileIO> file_io_;
  std::string temp_avro_file_;
};

TEST_F(AvroReaderTest, LargeListSettingRejectsMissingNestedLists) {
  ASSERT_NO_FATAL_FAILURE(CreateSimpleAvroFile());
  auto id = SchemaField::MakeRequired(1, "id", int32());
  auto nested_list = SchemaField::MakeOptional(
      3, "missing",
      std::make_shared<StructType>(std::vector<SchemaField>{SchemaField::MakeOptional(
          4, "values",
          map(SchemaField::MakeRequired(5, "key", string()),
              SchemaField::MakeOptional(
                  6, "value",
                  list(SchemaField::MakeOptional(7, "element", int32())))))}));
  for (bool skip_datum : {false, true}) {
    SCOPED_TRACE(skip_datum);
    for (bool project_lists : {false, true}) {
      SCOPED_TRACE(project_lists);
      auto fields = project_lists ? std::vector<SchemaField>{id, nested_list}
                                  : std::vector<SchemaField>{id};
      auto schema = std::make_shared<Schema>(std::move(fields));
      for (bool use_large_list : {false, true}) {
        SCOPED_TRACE(use_large_list);
        ReaderProperties properties;
        properties.Set(ReaderProperties::kAvroSkipDatum, skip_datum);
        properties.Set(ReaderProperties::kArrowUseLargeList, use_large_list);
        auto result = ReaderFactoryRegistry::Open(FileFormatType::kAvro,
                                                  {.path = temp_avro_file_,
                                                   .io = file_io_,
                                                   .projection = schema,
                                                   .properties = properties});
        if (project_lists && use_large_list) {
          EXPECT_THAT(result, IsError(ErrorKind::kNotSupported));
          EXPECT_THAT(result, HasErrorMessage("read.arrow.use-large-list=true"));
          continue;
        }
        ASSERT_THAT(result, IsOk());
        auto reader = std::move(result.value());
        ICEBERG_UNWRAP_OR_FAIL(auto c_schema, reader->Schema());
        auto arrow_schema = ::arrow::ImportSchema(&c_schema).ValueOrDie();
        ICEBERG_UNWRAP_OR_FAIL(auto batch, reader->Next());
        ASSERT_TRUE(batch.has_value());
        auto imported =
            ::arrow::ImportRecordBatch(&batch.value(), arrow_schema).ValueOrDie();
        ASSERT_TRUE(imported->ValidateFull().ok());
        EXPECT_EQ(imported->num_rows(), 3);
      }
    }
  }
}

TEST_F(AvroReaderTest, LargeListSettingRejectsOnlyProjectedLists) {
  auto schema = std::make_shared<Schema>(std::vector<SchemaField>{
      SchemaField::MakeRequired(1, "id", int32()),
      SchemaField::MakeOptional(2, "numbers",
                                list(SchemaField::MakeOptional(3, "element", int32())))});
  const std::string json = R"([[1, [10, null]], [2, []], [3, null]])";
  ASSERT_NO_FATAL_FAILURE(WriteAndVerify(schema, json));
  auto id_only = std::make_shared<Schema>(std::vector<SchemaField>{schema->fields()[0]});
  for (bool skip_datum : {false, true}) {
    SCOPED_TRACE(skip_datum);
    for (bool project_lists : {false, true}) {
      SCOPED_TRACE(project_lists);
      for (bool use_large_list : {false, true}) {
        SCOPED_TRACE(use_large_list);
        ReaderProperties properties;
        properties.Set(ReaderProperties::kAvroSkipDatum, skip_datum);
        properties.Set(ReaderProperties::kArrowUseLargeList, use_large_list);
        auto result = ReaderFactoryRegistry::Open(
            FileFormatType::kAvro, {.path = temp_avro_file_,
                                    .io = file_io_,
                                    .projection = project_lists ? schema : id_only,
                                    .properties = properties});
        if (project_lists && use_large_list) {
          EXPECT_THAT(result, IsError(ErrorKind::kNotSupported));
          EXPECT_THAT(result, HasErrorMessage("read.arrow.use-large-list=true"));
          continue;
        }
        ASSERT_THAT(result, IsOk());
        auto reader = std::move(result.value());
        ASSERT_NO_FATAL_FAILURE(
            VerifyNextBatch(*reader, project_lists ? json : "[[1], [2], [3]]"));
        ASSERT_NO_FATAL_FAILURE(VerifyExhausted(*reader));
      }
    }
  }
}

TEST_F(AvroReaderTest, ReadTwoFields) {
  CreateSimpleAvroFile();
  auto schema = std::make_shared<Schema>(std::vector<SchemaField>{
      SchemaField::MakeRequired(1, "id", std::make_shared<IntType>()),
      SchemaField::MakeOptional(2, "name", std::make_shared<StringType>())});

  auto reader_result = ReaderFactoryRegistry::Open(
      FileFormatType::kAvro,
      {.path = temp_avro_file_, .io = file_io_, .projection = schema});
  ASSERT_THAT(reader_result, IsOk());
  auto reader = std::move(reader_result.value());

  ASSERT_NO_FATAL_FAILURE(
      VerifyNextBatch(*reader, R"([[1, "Alice"], [2, "Bob"], [3, "Charlie"]])"));
  ASSERT_NO_FATAL_FAILURE(VerifyExhausted(*reader));
}

TEST_F(AvroReaderTest, ReadMissingFieldsWithDefaults) {
  // The file contains only fields 1 and 2; the projected schema adds fields 3 and 4
  // with initial-defaults, which are filled for all rows written before the columns
  // existed.
  CreateSimpleAvroFile();

  auto schema = std::make_shared<Schema>(std::vector<SchemaField>{
      SchemaField::MakeRequired(1, "id", std::make_shared<IntType>()),
      SchemaField::MakeOptional(2, "name", std::make_shared<StringType>()),
      SchemaField(3, "score", std::make_shared<LongType>(), /*optional=*/false,
                  /*doc=*/{}, std::make_shared<const Literal>(Literal::Long(100))),
      SchemaField(4, "status", std::make_shared<StringType>(), /*optional=*/true,
                  /*doc=*/{}, std::make_shared<const Literal>(Literal::String("active"))),
  });

  auto reader_result = ReaderFactoryRegistry::Open(
      FileFormatType::kAvro,
      {.path = temp_avro_file_, .io = file_io_, .projection = schema});
  ASSERT_THAT(reader_result, IsOk());
  auto reader = std::move(reader_result.value());

  ASSERT_NO_FATAL_FAILURE(VerifyNextBatch(*reader,
                                          R"([[1, "Alice", 100, "active"],
                                              [2, "Bob", 100, "active"],
                                              [3, "Charlie", 100, "active"]])"));
  ASSERT_NO_FATAL_FAILURE(VerifyExhausted(*reader));
}

TEST_F(AvroReaderTest, RoundTripWithGenericFileIO) {
  file_io_ = std::make_shared<iceberg::test::StdFileIO>();
  temp_avro_file_ = CreateNewTempFilePathWithSuffix(".avro");
  // The size of a missing file is reported as kNotFound, as InputFile requires.
  ICEBERG_UNWRAP_OR_FAIL(auto missing, file_io_->NewInputFile(temp_avro_file_));
  EXPECT_THAT(missing->Size(), IsError(ErrorKind::kNotFound));
  auto schema = std::make_shared<Schema>(std::vector<SchemaField>{
      SchemaField::MakeRequired(1, "id", std::make_shared<IntType>()),
      SchemaField::MakeOptional(2, "name", std::make_shared<StringType>())});

  ASSERT_NO_FATAL_FAILURE(WriteAndVerify(schema, R"([[1, "Foo"], [2, "Bar"]])"));
}

TEST_F(AvroReaderTest, ReadErrorIsNotEndOfFile) {
  // Input streams that fail at a given position, as a storage error would.
  class FailingStream final : public SeekableInputStream {
   public:
    FailingStream(std::unique_ptr<SeekableInputStream> stream, int64_t fail_from,
                  int64_t fail_to)
        : stream_(std::move(stream)), fail_from_(fail_from), fail_to_(fail_to) {}
    Result<int64_t> Position() const override { return stream_->Position(); }
    Status Seek(int64_t position) override { return stream_->Seek(position); }
    Result<int64_t> Read(std::span<std::byte> out) override {
      ICEBERG_ASSIGN_OR_RAISE(auto position, stream_->Position());
      if (position >= fail_from_ && position < fail_to_) {
        return IOError("injected read failure");
      }
      if (position < fail_from_) {
        out = out.first(std::min(out.size(), static_cast<size_t>(fail_from_ - position)));
      }
      return stream_->Read(out);
    }
    Status ReadFully(int64_t position, std::span<std::byte> out) override {
      return stream_->ReadFully(position, out);
    }
    Status Close() override { return stream_->Close(); }

   private:
    std::unique_ptr<SeekableInputStream> stream_;
    int64_t fail_from_;
    int64_t fail_to_;
  };
  class FailingFile final : public InputFile {
   public:
    FailingFile(std::unique_ptr<InputFile> file, int64_t fail_from, int64_t fail_to)
        : file_(std::move(file)), fail_from_(fail_from), fail_to_(fail_to) {}
    std::string_view location() const override { return file_->location(); }
    Result<int64_t> Size() const override { return file_->Size(); }
    Result<std::unique_ptr<SeekableInputStream>> Open() override {
      ICEBERG_ASSIGN_OR_RAISE(auto stream, file_->Open());
      return std::make_unique<FailingStream>(std::move(stream), fail_from_, fail_to_);
    }

   private:
    std::unique_ptr<InputFile> file_;
    int64_t fail_from_;
    int64_t fail_to_;
  };
  class FailingFileIO final : public test::StdFileIO {
   public:
    FailingFileIO(int64_t fail_from, int64_t fail_to)
        : fail_from_(fail_from), fail_to_(fail_to) {}
    Result<std::unique_ptr<InputFile>> NewInputFile(std::string location) override {
      ICEBERG_ASSIGN_OR_RAISE(auto file, StdFileIO::NewInputFile(std::move(location)));
      return std::make_unique<FailingFile>(std::move(file), fail_from_, fail_to_);
    }

   private:
    int64_t fail_from_;
    int64_t fail_to_;
  };

  // Write one block per record, then find where the blocks start: after each sync
  // marker, which also ends the file.
  file_io_ = std::make_shared<test::StdFileIO>();
  temp_avro_file_ = CreateNewTempFilePathWithSuffix(".avro");
  auto schema = std::make_shared<Schema>(std::vector<SchemaField>{
      SchemaField::MakeRequired(1, "id", std::make_shared<IntType>()),
      SchemaField::MakeRequired(2, "pad", std::make_shared<StringType>())});
  ArrowSchema arrow_c_schema;
  ASSERT_THAT(ToArrowSchema(*schema, &arrow_c_schema), IsOk());
  auto arrow_schema = ::arrow::ImportType(&arrow_c_schema).ValueOrDie();
  const std::string pad(64, 'x');
  auto array =
      ::arrow::json::ArrayFromJSONString(::arrow::struct_(arrow_schema->fields()),
                                         std::format(R"([[1, "{0}"], [2, "{0}"]])", pad))
          .ValueOrDie();
  ArrowArray arrow_array;
  ASSERT_TRUE(::arrow::ExportArray(*array, &arrow_array).ok());
  WriterOptions writer_options{.path = temp_avro_file_, .schema = schema, .io = file_io_};
  writer_options.properties.Set(WriterProperties::kAvroSyncInterval, int64_t{32});
  // Uncompressed, so that a failure lands at a known place in a block.
  writer_options.properties.Set(WriterProperties::kAvroCompression,
                                std::string("uncompressed"));
  ICEBERG_UNWRAP_OR_FAIL(
      auto writer, WriterFactoryRegistry::Open(FileFormatType::kAvro, writer_options));
  ASSERT_THAT(writer->Write(&arrow_array), IsOk());
  ASSERT_THAT(writer->Close(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto content, file_io_->ReadFile(temp_avro_file_, std::nullopt));
  const auto sync = content.substr(content.size() - ::avro::SyncSize);
  std::vector<int64_t> block_starts;
  for (auto pos = content.find(sync); pos + ::avro::SyncSize < content.size();
       pos = content.find(sync, pos + 1)) {
    block_starts.push_back(static_cast<int64_t>(pos + ::avro::SyncSize));
  }
  ASSERT_EQ(block_starts.size(), 2U);

  for (bool skip_datum : {true, false}) {
    auto open = [&](int64_t fail_from, int64_t fail_to, std::optional<Split> split) {
      ReaderOptions options{
          .path = temp_avro_file_,
          .split = split,
          .io = std::make_shared<FailingFileIO>(fail_from, fail_to),
          .projection = std::make_shared<Schema>(std::vector<SchemaField>{
              SchemaField::MakeRequired(1, "id", std::make_shared<IntType>())})};
      options.properties.Set(ReaderProperties::kAvroSkipDatum, skip_datum);
      return ReaderFactoryRegistry::Open(FileFormatType::kAvro, options);
    };

    const auto end = static_cast<int64_t>(content.size());
    const auto second_sync = block_starts[1] - ::avro::SyncSize;

    // A failure while reading the header is a read error, not a malformed file.
    EXPECT_THAT(open(0, end, std::nullopt), IsError(ErrorKind::kIOError)) << skip_datum;

    // So is a failure while reading the count of the first block.
    EXPECT_THAT(open(block_starts[0] + 1, end, std::nullopt),
                IsError(ErrorKind::kIOError))
        << skip_datum;

    // And a failure inside the second block, where Avro throws.
    ICEBERG_UNWRAP_OR_FAIL(auto mid_block, open(block_starts[1] + 8, end, std::nullopt));
    EXPECT_THAT(mid_block->Next(), IsError(ErrorKind::kIOError)) << skip_datum;

    // A failure before the second block is an error, not the end of the file.
    ICEBERG_UNWRAP_OR_FAIL(auto reader, open(block_starts[1], end, std::nullopt));
    EXPECT_THAT(reader->Next(), IsError(ErrorKind::kIOError)) << skip_datum;

    // A split that ends before the second block does not need to read it.
    ICEBERG_UNWRAP_OR_FAIL(
        auto first_split,
        open(block_starts[1], end,
             Split{.offset = 0, .length = static_cast<size_t>(block_starts[0])}));
    ASSERT_NO_FATAL_FAILURE(VerifyNextBatch(*first_split, "[[1]]"));
    VerifyExhausted(*first_split);

    // It still needs the sync marker that ends its block, which extends past the
    // point where a block would belong to the next split.
    ICEBERG_UNWRAP_OR_FAIL(
        auto first_split_sync,
        open(block_starts[1] - 1, end,
             Split{.offset = 0, .length = static_cast<size_t>(block_starts[0])}));
    EXPECT_THAT(first_split_sync->Next(), IsError(ErrorKind::kIOError)) << skip_datum;

    // A failure inside a block of the split is an error, even past the point where a
    // block would belong to the next split.
    const auto payload_failure = block_starts[0] + ::avro::SyncSize + 4;
    ASSERT_LT(payload_failure, second_sync);
    ICEBERG_UNWRAP_OR_FAIL(
        auto first_split_payload,
        open(payload_failure, end,
             Split{.offset = 0, .length = static_cast<size_t>(block_starts[0])}));
    EXPECT_THAT(first_split_payload->Next(), IsError(ErrorKind::kIOError)) << skip_datum;

    // Nor the start of the next block, which Avro reads to find the end of the split.
    ICEBERG_UNWRAP_OR_FAIL(
        auto first_split_lookahead,
        open(block_starts[1] + 1, end,
             Split{.offset = 0, .length = static_cast<size_t>(block_starts[0])}));
    ASSERT_NO_FATAL_FAILURE(VerifyNextBatch(*first_split_lookahead, "[[1]]"));
    VerifyExhausted(*first_split_lookahead);

    // A split that holds no block start can fail while Avro searches for one, inside
    // the next sync marker and past the bytes that could complete a marker in the
    // split.
    for (int64_t fail_at :
         {block_starts[0] + 1 + 4 + ::avro::SyncSize - 1, block_starts[1] - 3}) {
      ICEBERG_UNWRAP_OR_FAIL(
          auto empty_split,
          open(fail_at, end,
               Split{.offset = static_cast<size_t>(block_starts[0] + 1), .length = 4}));
      VerifyExhausted(*empty_split);
    }

    // A split of no bytes needs none of them, even where Avro reads the first block
    // when opening the file.
    for (int64_t fail_at : {block_starts[0], block_starts[1]}) {
      ICEBERG_UNWRAP_OR_FAIL(
          auto zero_split,
          open(fail_at, end,
               Split{.offset = static_cast<size_t>(block_starts[1]), .length = 0}));
      VerifyExhausted(*zero_split);
    }

    // The same holds for a split that starts inside the sync marker ending the
    // header, which Avro then misses while searching.
    ICEBERG_UNWRAP_OR_FAIL(
        auto header_split,
        open(block_starts[1] - 3, end,
             Split{.offset = static_cast<size_t>(block_starts[0] - 4), .length = 8}));
    VerifyExhausted(*header_split);

    // Nor the first block, which Avro reads before seeking to a later split.
    ICEBERG_UNWRAP_OR_FAIL(auto second_split_only,
                           open(block_starts[0] + 1, block_starts[0] + 2,
                                Split{.offset = static_cast<size_t>(second_sync),
                                      .length = static_cast<size_t>(end - second_sync)}));
    ASSERT_NO_FATAL_FAILURE(VerifyNextBatch(*second_split_only, "[[2]]"));
    VerifyExhausted(*second_split_only);

    // Nor a block that the search for the split's first block finds past its end.
    ICEBERG_UNWRAP_OR_FAIL(
        auto split_before_block,
        open(block_starts[1] + 1, end,
             Split{.offset = static_cast<size_t>(block_starts[0] + 1), .length = 4}));
    VerifyExhausted(*split_before_block);

    // Neither does a split that starts after the first block, which Avro reads
    // before seeking to the split.
    ICEBERG_UNWRAP_OR_FAIL(auto second_split,
                           open(block_starts[0], second_sync,
                                Split{.offset = static_cast<size_t>(second_sync),
                                      .length = static_cast<size_t>(end - second_sync)}));
    ASSERT_NO_FATAL_FAILURE(VerifyNextBatch(*second_split, "[[2]]"));
    VerifyExhausted(*second_split);
  }

  // A compressed block of the split that extends past the point where a block would
  // belong to the next split: inflating stops at the failed read without an error,
  // and Avro decodes the records it got. The read error is still reported.
  temp_avro_file_ = CreateNewTempFilePathWithSuffix(".avro");
  std::string rows = "[";
  for (int i = 0; i < 64; ++i) {
    rows += std::format(R"({}[{}, "{}"])", i == 0 ? "" : ",", i,
                        std::string(64, 'a' + i % 26));
  }
  rows += "]";
  auto big =
      ::arrow::json::ArrayFromJSONString(::arrow::struct_(arrow_schema->fields()), rows)
          .ValueOrDie();
  ASSERT_TRUE(::arrow::ExportArray(*big, &arrow_array).ok());
  WriterOptions deflate_options{
      .path = temp_avro_file_, .schema = schema, .io = file_io_};
  deflate_options.properties.Set(WriterProperties::kAvroCompression, std::string("gzip"));
  ICEBERG_UNWRAP_OR_FAIL(
      auto deflate_writer,
      WriterFactoryRegistry::Open(FileFormatType::kAvro, deflate_options));
  ASSERT_THAT(deflate_writer->Write(&arrow_array), IsOk());
  ASSERT_THAT(deflate_writer->Close(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto deflated,
                         file_io_->ReadFile(temp_avro_file_, std::nullopt));
  const auto deflate_sync = deflated.substr(deflated.size() - ::avro::SyncSize);
  const auto data_start =
      static_cast<int64_t>(deflated.find(deflate_sync) + ::avro::SyncSize);
  const auto data_end = static_cast<int64_t>(deflated.size()) - ::avro::SyncSize;
  ASSERT_GT(data_end - data_start, 4 * ::avro::SyncSize);
  for (bool skip_datum : {true, false}) {
    ReaderOptions options{
        .path = temp_avro_file_,
        .split = Split{.offset = 0, .length = static_cast<size_t>(data_start)},
        .io = std::make_shared<FailingFileIO>((data_start + data_end) / 2, data_end),
        .projection = std::make_shared<Schema>(std::vector<SchemaField>{
            SchemaField::MakeRequired(1, "id", std::make_shared<IntType>())})};
    options.properties.Set(ReaderProperties::kAvroSkipDatum, skip_datum);
    // A batch that fills before the failed read is not returned as complete.
    options.properties.Set(ReaderProperties::kBatchSize, int64_t{1});
    ICEBERG_UNWRAP_OR_FAIL(auto reader,
                           ReaderFactoryRegistry::Open(FileFormatType::kAvro, options));
    EXPECT_THAT(reader->Next(), IsError(ErrorKind::kIOError)) << skip_datum;
  }
}

TEST_F(AvroReaderTest, ReadReorderedFieldsWithNulls) {
  CreateSimpleAvroFile();
  auto schema = std::make_shared<Schema>(std::vector<SchemaField>{
      SchemaField::MakeOptional(2, "name", std::make_shared<StringType>()),
      SchemaField::MakeRequired(1, "id", std::make_shared<IntType>()),
      SchemaField::MakeOptional(3, "score", std::make_shared<DoubleType>())});

  auto reader_result = ReaderFactoryRegistry::Open(
      FileFormatType::kAvro,
      {.path = temp_avro_file_, .io = file_io_, .projection = schema});
  ASSERT_THAT(reader_result, IsOk());
  auto reader = std::move(reader_result.value());

  ASSERT_NO_FATAL_FAILURE(VerifyNextBatch(
      *reader, R"([["Alice", 1, null], ["Bob", 2, null], ["Charlie", 3, null]])"));
  ASSERT_NO_FATAL_FAILURE(VerifyExhausted(*reader));
}

TEST_F(AvroReaderTest, ReadWithBatchSize) {
  CreateSimpleAvroFile();
  auto schema = std::make_shared<Schema>(std::vector<SchemaField>{
      SchemaField::MakeRequired(1, "id", std::make_shared<IntType>())});

  ReaderProperties reader_properties;
  reader_properties.Set(ReaderProperties::kBatchSize, int64_t{2});

  auto reader_result = ReaderFactoryRegistry::Open(
      FileFormatType::kAvro, {.path = temp_avro_file_,
                              .io = file_io_,
                              .projection = schema,
                              .properties = std::move(reader_properties)});
  ASSERT_THAT(reader_result, IsOk());
  auto reader = std::move(reader_result.value());

  ASSERT_NO_FATAL_FAILURE(VerifyNextBatch(*reader, R"([[1], [2]])"));
  ASSERT_NO_FATAL_FAILURE(VerifyNextBatch(*reader, R"([[3]])"));
  ASSERT_NO_FATAL_FAILURE(VerifyExhausted(*reader));
}

TEST_F(AvroReaderTest, ProjectEmptyStructsOfDifferentWidths) {
  auto make_struct = [](int32_t first_id, int count) {
    std::vector<SchemaField> fields;
    for (int i = 0; i < count; ++i) {
      fields.push_back(SchemaField::MakeRequired(first_id + i, std::format("f{}", i),
                                                 std::make_shared<IntType>()));
    }
    return std::make_shared<StructType>(std::move(fields));
  };
  auto write_schema = std::make_shared<Schema>(
      std::vector<SchemaField>{SchemaField::MakeRequired(1, "narrow", make_struct(10, 1)),
                               SchemaField::MakeRequired(2, "wide", make_struct(20, 6))});

  ArrowSchema arrow_c_schema;
  ASSERT_THAT(ToArrowSchema(*write_schema, &arrow_c_schema), IsOk());
  auto arrow_schema = ::arrow::ImportType(&arrow_c_schema).ValueOrDie();
  auto array =
      ::arrow::json::ArrayFromJSONString(
          arrow_schema, R"([[[1], [1, 2, 3, 4, 5, 6]], [[7], [7, 8, 9, 10, 11, 12]]])")
          .ValueOrDie();
  struct ArrowArray arrow_array;
  ASSERT_TRUE(::arrow::ExportArray(*array, &arrow_array).ok());

  auto writer_result = WriterFactoryRegistry::Open(
      FileFormatType::kAvro,
      {.path = temp_avro_file_, .schema = write_schema, .io = file_io_});
  ASSERT_THAT(writer_result, IsOk());
  auto writer = std::move(writer_result.value());
  ASSERT_THAT(writer->Write(&arrow_array), IsOk());
  ASSERT_THAT(writer->Close(), IsOk());

  auto read_schema = std::make_shared<Schema>(
      std::vector<SchemaField>{SchemaField::MakeRequired(1, "narrow", make_struct(10, 0)),
                               SchemaField::MakeRequired(2, "wide", make_struct(20, 0))});
  ReaderProperties reader_properties;
  reader_properties.Set(ReaderProperties::kAvroSkipDatum, true);
  auto reader_result = ReaderFactoryRegistry::Open(
      FileFormatType::kAvro, {.path = temp_avro_file_,
                              .io = file_io_,
                              .projection = read_schema,
                              .properties = std::move(reader_properties)});
  ASSERT_THAT(reader_result, IsOk());
  auto reader = std::move(reader_result.value());

  ASSERT_NO_FATAL_FAILURE(VerifyNextBatch(*reader, R"([[[], []], [[], []]])"));
  ASSERT_NO_FATAL_FAILURE(VerifyExhausted(*reader));
}

TEST_F(AvroReaderTest, BufferSizeConfiguration) {
  // Test default buffer size
  ReaderProperties properties1;
  ASSERT_EQ(properties1.Get(ReaderProperties::kAvroBufferSize), 1024 * 1024);

  // Test setting custom buffer size
  ReaderProperties properties2;
  constexpr int64_t kCustomBufferSize = 2 * 1024 * 1024;  // 2MB
  properties2.Set(ReaderProperties::kAvroBufferSize, kCustomBufferSize);
  ASSERT_EQ(properties2.Get(ReaderProperties::kAvroBufferSize), kCustomBufferSize);

  // Test setting via FromMap
  std::unordered_map<std::string, std::string> config_map = {
      {"read.avro.buffer-size", "4194304"}  // 4MB
  };
  auto properties3 = ReaderProperties::FromMap(config_map);
  ASSERT_EQ(properties3.Get(ReaderProperties::kAvroBufferSize), 4194304);

  // Test that unset returns to default
  properties2.Unset(ReaderProperties::kAvroBufferSize);
  ASSERT_EQ(properties2.Get(ReaderProperties::kAvroBufferSize), 1024 * 1024);
}

// Parameterized test fixture for testing both DirectDecoder and GenericDatum modes
class AvroReaderParameterizedTest : public AvroReaderTest,
                                    public ::testing::WithParamInterface<bool> {
 protected:
  void SetUp() override {
    AvroReaderTest::SetUp();
    skip_datum_ = GetParam();
  }

  Result<std::unique_ptr<Reader>> OpenWithPartitionValues(
      std::vector<SchemaField> fields, std::unordered_map<int32_t, Literal> values) {
    ReaderOptions options{.path = temp_avro_file_,
                          .io = file_io_,
                          .projection = std::make_shared<Schema>(std::move(fields)),
                          .id_to_constant = std::move(values)};
    options.properties.Set(ReaderProperties::kAvroSkipDatum, skip_datum_);
    return ReaderFactoryRegistry::Open(FileFormatType::kAvro, options);
  }
};

TEST_P(AvroReaderParameterizedTest, ReadsPartitionValuesOnlyForMissingFieldIds) {
  ASSERT_NO_FATAL_FAILURE(CreateSimpleAvroFile(R"([[1, "Alice"], [2, null]])"));
  ICEBERG_UNWRAP_OR_FAIL(
      auto reader,
      OpenWithPartitionValues(
          {SchemaField::MakeOptional(2, "name", string()),
           SchemaField(3, "region", string(), /*optional=*/true, /*doc=*/{},
                       std::make_shared<const Literal>(Literal::String("default")))},
          {{2, Literal::String("partition-name")}, {3, Literal::Null(unknown())}}));
  ASSERT_NO_FATAL_FAILURE(VerifyNextBatch(*reader, R"([["Alice",null], [null,null]])"));
  VerifyExhausted(*reader);
}

TEST_P(AvroReaderParameterizedTest, PromotesDecimalPartitionConstant) {
  ASSERT_NO_FATAL_FAILURE(CreateSimpleAvroFile("[[1, null]]"));
  ICEBERG_UNWRAP_OR_FAIL(
      auto reader,
      OpenWithPartitionValues({SchemaField::MakeRequired(3, "amount", decimal(18, 2))},
                              {{3, Literal::Decimal(12345, 9, 2)}}));
  ASSERT_NO_FATAL_FAILURE(VerifyNextBatch(*reader, R"([["123.45"]])"));
  VerifyExhausted(*reader);
}

TEST_P(AvroReaderParameterizedTest, ReadsMappedFieldAndPartitionConstantWithoutFileIds) {
  const auto path = CreateNewTempFilePathWithSuffix(".avro");
  const auto file_schema = ::avro::compileJsonSchemaFromString(R"({
    "type": "record", "name": "row",
    "fields": [{"name":"old_id","type":"int"}, {"name":"region","type":"string"}]
  })");
  ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), file_schema);
  ::avro::GenericDatum row(file_schema);
  row.value<::avro::GenericRecord>().fieldAt(0).value<int32_t>() = 42;
  row.value<::avro::GenericRecord>().fieldAt(1).value<std::string>() = "US";
  writer.write(row);
  writer.close();

  auto schema = std::make_shared<Schema>(
      std::vector<SchemaField>{SchemaField::MakeRequired(1, "id", int32()),
                               SchemaField::MakeRequired(2, "region", string())});
  ReaderOptions options{.path = path,
                        .io = arrow::ArrowFileSystemFileIO::MakeLocalFileIO(),
                        .projection = schema,
                        .name_mapping = NameMapping::Make(
                            {MappedField{.names = {"old_id"}, .field_id = 1},
                             MappedField{.names = {"region"}, .field_id = 2}}),
                        .id_to_constant = {{2, Literal::String("CN")}}};
  options.properties.Set(ReaderProperties::kAvroSkipDatum, skip_datum_);
  ICEBERG_UNWRAP_OR_FAIL(auto reader,
                         ReaderFactoryRegistry::Open(FileFormatType::kAvro, options));
  ASSERT_NO_FATAL_FAILURE(VerifyNextBatch(*reader, R"([[42,"CN"]])"));
  VerifyExhausted(*reader);
}

TEST_P(AvroReaderParameterizedTest, RepeatedReadsReportInvalidConstant) {
  ASSERT_NO_FATAL_FAILURE(CreateSimpleAvroFile());
  ICEBERG_UNWRAP_OR_FAIL(
      auto reader,
      OpenWithPartitionValues({SchemaField::MakeRequired(3, "missing", int32())},
                              {{3, Literal::String("not an integer")}}));
  auto first = reader->Schema();
  ASSERT_FALSE(first.has_value());
  ASSERT_THAT(reader->Schema(), HasErrorMessage(first.error().message));
  EXPECT_THAT(reader->Next(), HasErrorMessage(first.error().message));
}

TEST_P(AvroReaderParameterizedTest, AvroWriterBasicType) {
  auto schema = std::make_shared<iceberg::Schema>(std::vector<SchemaField>{
      SchemaField::MakeRequired(1, "name", std::make_shared<StringType>())});

  std::string expected_string = R"([["Hello"], ["世界"], ["nanoarrow"]])";

  WriteAndVerify(schema, expected_string);
}

TEST_P(AvroReaderParameterizedTest, AvroWriterNestedType) {
  auto schema = std::make_shared<iceberg::Schema>(std::vector<SchemaField>{
      SchemaField::MakeRequired(1, "id", std::make_shared<IntType>()),
      SchemaField::MakeRequired(
          2, "info",
          std::make_shared<iceberg::StructType>(std::vector<SchemaField>{
              SchemaField::MakeRequired(3, "name", std::make_shared<StringType>()),
              SchemaField::MakeRequired(4, "age", std::make_shared<IntType>())}))});

  std::string expected_string =
      R"([[1, ["Alice", 25]], [2, ["Bob", 30]], [3, ["Ivy", 35]]])";

  WriteAndVerify(schema, expected_string);
}

TEST_P(AvroReaderParameterizedTest, AllPrimitiveTypes) {
  auto schema = std::make_shared<iceberg::Schema>(std::vector<SchemaField>{
      SchemaField::MakeRequired(1, "bool_col", std::make_shared<BooleanType>()),
      SchemaField::MakeRequired(2, "int_col", std::make_shared<IntType>()),
      SchemaField::MakeRequired(3, "long_col", std::make_shared<LongType>()),
      SchemaField::MakeRequired(4, "float_col", std::make_shared<FloatType>()),
      SchemaField::MakeRequired(5, "double_col", std::make_shared<DoubleType>()),
      SchemaField::MakeRequired(6, "string_col", std::make_shared<StringType>()),
      SchemaField::MakeRequired(7, "binary_col", std::make_shared<BinaryType>())});

  std::string expected_string = R"([
    [true, 42, 1234567890, 3.14, 2.71828, "test", "AQID"],
    [false, -100, -9876543210, -1.5, 0.0, "hello", "BAUG"]
  ])";

  WriteAndVerify(schema, expected_string);
}

// Skipping DecimalType test - requires specific decimal encoding in JSON

TEST_P(AvroReaderParameterizedTest, DateTimeTypes) {
  auto schema = std::make_shared<iceberg::Schema>(std::vector<SchemaField>{
      SchemaField::MakeRequired(1, "date_col", std::make_shared<DateType>()),
      SchemaField::MakeRequired(2, "time_col", std::make_shared<TimeType>()),
      SchemaField::MakeRequired(3, "timestamp_col", std::make_shared<TimestampType>())});

  // Dates as days since epoch, time/timestamps as microseconds
  std::string expected_string = R"([
    [18628, 43200000000, 1640995200000000],
    [18629, 86399000000, 1641081599000000]
  ])";

  WriteAndVerify(schema, expected_string);
}

TEST_P(AvroReaderParameterizedTest, TimestampTzTypes) {
  auto schema = std::make_shared<iceberg::Schema>(std::vector<SchemaField>{
      SchemaField::MakeRequired(1, "timestamptz_col", iceberg::timestamp_tz()),
      SchemaField::MakeRequired(2, "timestamptz_ns_col", iceberg::timestamptz_ns())});

  std::string expected_string = R"([
    [1640995200000000, 1640995200000000001],
    [1641081599000000, 1641081599000000002]
  ])";

  WriteAndVerify(schema, expected_string);
}

TEST_P(AvroReaderParameterizedTest, NestedStruct) {
  auto schema = std::make_shared<iceberg::Schema>(std::vector<SchemaField>{
      SchemaField::MakeRequired(1, "id", std::make_shared<IntType>()),
      SchemaField::MakeRequired(
          2, "person",
          std::make_shared<iceberg::StructType>(std::vector<SchemaField>{
              SchemaField::MakeRequired(3, "name", std::make_shared<StringType>()),
              SchemaField::MakeRequired(4, "age", std::make_shared<IntType>()),
              SchemaField::MakeOptional(
                  5, "address",
                  std::make_shared<iceberg::StructType>(std::vector<SchemaField>{
                      SchemaField::MakeRequired(6, "street",
                                                std::make_shared<StringType>()),
                      SchemaField::MakeRequired(7, "city",
                                                std::make_shared<StringType>())}))}))});

  std::string expected_string = R"([
    [1, ["Alice", 30, ["123 Main St", "NYC"]]],
    [2, ["Bob", 25, ["456 Oak Ave", "LA"]]]
  ])";

  WriteAndVerify(schema, expected_string);
}

TEST_P(AvroReaderParameterizedTest, ListType) {
  auto schema = std::make_shared<iceberg::Schema>(std::vector<SchemaField>{
      SchemaField::MakeRequired(1, "id", std::make_shared<IntType>()),
      SchemaField::MakeRequired(2, "tags",
                                std::make_shared<ListType>(SchemaField::MakeRequired(
                                    3, "element", std::make_shared<StringType>())))});

  std::string expected_string = R"([
    [1, ["tag1", "tag2", "tag3"]],
    [2, ["foo", "bar"]],
    [3, []]
  ])";

  WriteAndVerify(schema, expected_string);
}

TEST_P(AvroReaderParameterizedTest, MapType) {
  auto schema = std::make_shared<iceberg::Schema>(
      std::vector<SchemaField>{SchemaField::MakeRequired(
          1, "properties",
          std::make_shared<MapType>(
              SchemaField::MakeRequired(2, "key", std::make_shared<StringType>()),
              SchemaField::MakeRequired(3, "value", std::make_shared<IntType>())))});

  std::string expected_string = R"([
    [[["key1", 100], ["key2", 200]]],
    [[["a", 1], ["b", 2], ["c", 3]]]
  ])";

  WriteAndVerify(schema, expected_string);
}

TEST_P(AvroReaderParameterizedTest, MapTypeWithNonStringKey) {
  auto schema = std::make_shared<iceberg::Schema>(
      std::vector<SchemaField>{SchemaField::MakeRequired(
          1, "int_map",
          std::make_shared<MapType>(
              SchemaField::MakeRequired(2, "key", std::make_shared<IntType>()),
              SchemaField::MakeRequired(3, "value", std::make_shared<StringType>())))});

  std::string expected_string = R"([
    [[[1, "one"], [2, "two"], [3, "three"]]],
    [[[10, "ten"], [20, "twenty"]]]
  ])";

  WriteAndVerify(schema, expected_string);
}

TEST_F(AvroReaderTest, ProjectionSubsetAndReorder) {
  // Write file with full schema
  auto write_schema = std::make_shared<iceberg::Schema>(std::vector<SchemaField>{
      SchemaField::MakeRequired(1, "id", std::make_shared<IntType>()),
      SchemaField::MakeRequired(2, "name", std::make_shared<StringType>()),
      SchemaField::MakeRequired(3, "age", std::make_shared<IntType>()),
      SchemaField::MakeRequired(4, "city", std::make_shared<StringType>())});

  std::string write_data = R"([
    [1, "Alice", 25, "NYC"],
    [2, "Bob", 30, "SF"],
    [3, "Charlie", 35, "LA"]
  ])";

  // Write with full schema
  ArrowSchema arrow_c_schema;
  ASSERT_THAT(ToArrowSchema(*write_schema, &arrow_c_schema), IsOk());
  auto arrow_schema_result = ::arrow::ImportType(&arrow_c_schema);
  ASSERT_TRUE(arrow_schema_result.ok());
  auto arrow_schema = arrow_schema_result.ValueOrDie();

  auto array_result = ::arrow::json::ArrayFromJSONString(arrow_schema, write_data);
  ASSERT_TRUE(array_result.ok());
  auto array = array_result.ValueOrDie();

  struct ArrowArray arrow_array;
  auto export_result = ::arrow::ExportArray(*array, &arrow_array);
  ASSERT_TRUE(export_result.ok());

  std::unordered_map<std::string, std::string> metadata = {{"k1", "v1"}};
  auto writer_result =
      WriterFactoryRegistry::Open(FileFormatType::kAvro, {.path = temp_avro_file_,
                                                          .schema = write_schema,
                                                          .io = file_io_,
                                                          .metadata = metadata});
  ASSERT_TRUE(writer_result.has_value());
  auto writer = std::move(writer_result.value());
  ASSERT_THAT(writer->Write(&arrow_array), IsOk());
  ASSERT_THAT(writer->Close(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto written_length, writer->length());

  // Read with projected schema: subset of columns (city, id) in different order
  auto read_schema = std::make_shared<iceberg::Schema>(std::vector<SchemaField>{
      SchemaField::MakeRequired(4, "city", std::make_shared<StringType>()),
      SchemaField::MakeRequired(1, "id", std::make_shared<IntType>())});

  auto reader_result =
      ReaderFactoryRegistry::Open(FileFormatType::kAvro, {.path = temp_avro_file_,
                                                          .length = written_length,
                                                          .io = file_io_,
                                                          .projection = read_schema});
  ASSERT_THAT(reader_result, IsOk());
  auto reader = std::move(reader_result.value());

  // Verify reordered subset
  ASSERT_NO_FATAL_FAILURE(
      VerifyNextBatch(*reader, R"([["NYC", 1], ["SF", 2], ["LA", 3]])"));
  ASSERT_NO_FATAL_FAILURE(VerifyExhausted(*reader));
}

TEST_P(AvroReaderParameterizedTest, ComplexNestedTypes) {
  auto schema = std::make_shared<iceberg::Schema>(std::vector<SchemaField>{
      SchemaField::MakeRequired(1, "id", std::make_shared<IntType>()),
      SchemaField::MakeRequired(2, "nested_list",
                                std::make_shared<ListType>(SchemaField::MakeRequired(
                                    3, "element",
                                    std::make_shared<ListType>(SchemaField::MakeRequired(
                                        4, "element", std::make_shared<IntType>())))))});

  std::string expected_string = R"([
    [1, [[1, 2], [3, 4]]],
    [2, [[5], [6, 7, 8]]]
  ])";

  WriteAndVerify(schema, expected_string);
}

TEST_P(AvroReaderParameterizedTest, OptionalFieldsWithNulls) {
  auto schema = std::make_shared<iceberg::Schema>(std::vector<SchemaField>{
      SchemaField::MakeRequired(1, "id", std::make_shared<IntType>()),
      SchemaField::MakeOptional(2, "name", std::make_shared<StringType>()),
      SchemaField::MakeOptional(3, "age", std::make_shared<IntType>())});

  std::string expected_string = R"([
    [1, "Alice", 30],
    [2, null, 25],
    [3, "Charlie", null],
    [4, null, null]
  ])";

  WriteAndVerify(schema, expected_string);
}

TEST_P(AvroReaderParameterizedTest, LargeDataset) {
  auto schema = std::make_shared<iceberg::Schema>(std::vector<SchemaField>{
      SchemaField::MakeRequired(1, "id", std::make_shared<LongType>()),
      SchemaField::MakeRequired(2, "value", std::make_shared<DoubleType>())});

  // Generate large dataset JSON
  std::ostringstream json;
  json << "[";
  for (int i = 0; i < 1000; ++i) {
    if (i > 0) json << ", ";
    json << "[" << i << ", " << (i * 1.5) << "]";
  }
  json << "]";

  WriteAndVerify(schema, json.str());
}

TEST_P(AvroReaderParameterizedTest, EmptyCollections) {
  auto schema = std::make_shared<iceberg::Schema>(std::vector<SchemaField>{
      SchemaField::MakeRequired(1, "id", std::make_shared<IntType>()),
      SchemaField::MakeRequired(2, "list_col",
                                std::make_shared<ListType>(SchemaField::MakeRequired(
                                    3, "element", std::make_shared<IntType>())))});

  std::string expected_string = R"([
    [1, []],
    [2, [10, 20, 30]]
  ])";

  WriteAndVerify(schema, expected_string);
}

TEST_P(AvroReaderParameterizedTest, ReadFilePathColumn) {
  temp_avro_file_ = "avro_metadata_path.avro";
  CreateSimpleAvroFile();

  // Create schema with _path metadata column
  auto schema = std::make_shared<Schema>(std::vector<SchemaField>{
      SchemaField::MakeRequired(1, "id", int32()),
      MetadataColumns::kFilePath,
  });

  const std::string expected_string = R"([
    [1, "avro_metadata_path.avro"],
    [2, "avro_metadata_path.avro"],
    [3, "avro_metadata_path.avro"]
  ])";

  ICEBERG_UNWRAP_OR_FAIL(
      auto reader, ReaderFactoryRegistry::Open(
                       FileFormatType::kAvro,
                       {.path = temp_avro_file_, .io = file_io_, .projection = schema}));

  VerifyNextBatch(*reader, expected_string);
}

TEST_P(AvroReaderParameterizedTest, ReadRowPositionColumn) {
  temp_avro_file_ = "avro_metadata_pos.avro";
  CreateSimpleAvroFile();

  // Create schema with _pos metadata column
  auto schema = std::make_shared<Schema>(std::vector<SchemaField>{
      SchemaField::MakeRequired(1, "id", int32()),
      MetadataColumns::kRowPosition,
  });

  const std::string expected_string = R"([[1, 0], [2, 1], [3, 2]])";

  ICEBERG_UNWRAP_OR_FAIL(
      auto reader, ReaderFactoryRegistry::Open(
                       FileFormatType::kAvro,
                       {.path = temp_avro_file_, .io = file_io_, .projection = schema}));
}

TEST_P(AvroReaderParameterizedTest, ReadBothMetadataColumns) {
  temp_avro_file_ = "avro_metadata_path_pos.avro";
  CreateSimpleAvroFile();

  // Create schema with both _file and _pos metadata columns
  auto schema = std::make_shared<Schema>(std::vector<SchemaField>{
      SchemaField::MakeRequired(1, "id", int32()),
      MetadataColumns::kFilePath,
      MetadataColumns::kRowPosition,
  });

  const std::string expected_string = R"([
    [1, "avro_metadata_path_pos.avro", 0],
    [2, "avro_metadata_path_pos.avro", 1],
    [3, "avro_metadata_path_pos.avro", 2]
  ])";

  ICEBERG_UNWRAP_OR_FAIL(
      auto reader, ReaderFactoryRegistry::Open(
                       FileFormatType::kAvro,
                       {.path = temp_avro_file_, .io = file_io_, .projection = schema}));

  VerifyNextBatch(*reader, expected_string);
}

TEST_P(AvroReaderParameterizedTest, ReadMetadataOnlyProjection) {
  temp_avro_file_ = "avro_metadata_only.avro";
  CreateSimpleAvroFile();

  // Create schema with only metadata columns (no data columns)
  auto schema = std::make_shared<Schema>(std::vector<SchemaField>{
      MetadataColumns::kFilePath,
      MetadataColumns::kRowPosition,
  });

  const std::string expected_string = R"([
    ["avro_metadata_only.avro", 0],
    ["avro_metadata_only.avro", 1],
    ["avro_metadata_only.avro", 2]
  ])";

  ICEBERG_UNWRAP_OR_FAIL(
      auto reader, ReaderFactoryRegistry::Open(
                       FileFormatType::kAvro,
                       {.path = temp_avro_file_, .io = file_io_, .projection = schema}));

  VerifyNextBatch(*reader, expected_string);
}

TEST_P(AvroReaderParameterizedTest, ReadRowLineage) {
  temp_avro_file_ = "avro_row_lineage.avro";
  CreateSimpleAvroFile();

  ICEBERG_UNWRAP_OR_FAIL(auto reader, OpenRowLineageReader(RowLineageSchema(), 100L, 7L));

  VerifyNextBatch(*reader, R"([[1, 100, 7], [2, 101, 7], [3, 102, 7]])");
}

TEST_P(AvroReaderParameterizedTest, ReadPartialLineage) {
  temp_avro_file_ = "avro_partial_lineage.avro";
  CreateSimpleAvroFile();

  auto schema = RowLineageSchema();
  ICEBERG_UNWRAP_OR_FAIL(auto reader, OpenRowLineageReader(schema));

  VerifyNextBatch(*reader, R"([[1, null, null], [2, null, null], [3, null, null]])");

  ICEBERG_UNWRAP_OR_FAIL(auto reader_with_row_id, OpenRowLineageReader(schema, 100L));

  VerifyNextBatch(*reader_with_row_id,
                  R"([[1, 100, null], [2, 101, null], [3, 102, null]])");

  ICEBERG_UNWRAP_OR_FAIL(auto reader_with_sequence,
                         OpenRowLineageReader(schema, std::nullopt, 7L));

  VerifyNextBatch(*reader_with_sequence,
                  R"([[1, null, null], [2, null, null], [3, null, null]])");
}

TEST_P(AvroReaderParameterizedTest, ReadPhysicalLineage) {
  temp_avro_file_ = "avro_physical_lineage.avro";
  CreateRowLineageAvroFile();

  auto schema = RowLineageSchema();
  ICEBERG_UNWRAP_OR_FAIL(auto reader, OpenRowLineageReader(schema, 100L));

  VerifyNextBatch(*reader, R"([[1, 100, null], [2, 777, 8], [3, 778, null]])");

  ICEBERG_UNWRAP_OR_FAIL(auto reader_with_sequence,
                         OpenRowLineageReader(schema, 100L, 7L));
  VerifyNextBatch(*reader_with_sequence, R"([[1, 100, 7], [2, 777, 8], [3, 778, 7]])");

  ICEBERG_UNWRAP_OR_FAIL(auto reader_without_row_id,
                         OpenRowLineageReader(schema, std::nullopt, 7L));
  VerifyNextBatch(*reader_without_row_id,
                  R"([[1, null, null], [2, null, null], [3, null, null]])");
}

TEST_P(AvroReaderParameterizedTest, SplitWithRowPositionNotSupported) {
  CreateSimpleAvroFile();

  // Create schema with _pos metadata column
  auto schema = std::make_shared<Schema>(std::vector<SchemaField>{
      SchemaField::MakeRequired(1, "id", int32()),
      MetadataColumns::kRowPosition,
  });

  auto reader_result = ReaderFactoryRegistry::Open(
      FileFormatType::kAvro, {.path = temp_avro_file_,
                              .split = Split{.offset = 100, .length = 200},
                              .io = file_io_,
                              .projection = schema});

  ASSERT_THAT(reader_result, IsError(ErrorKind::kNotSupported));
  EXPECT_THAT(reader_result,
              HasErrorMessage("'_pos' metadata column with split is not supported"));
}

TEST_P(AvroReaderParameterizedTest, SplitWithRowIdNotSupported) {
  CreateSimpleAvroFile();

  auto schema = std::make_shared<Schema>(std::vector<SchemaField>{
      SchemaField::MakeRequired(1, "id", int32()),
      MetadataColumns::kRowId,
  });

  ReaderProperties properties;
  properties.Set(ReaderProperties::kAvroSkipDatum, skip_datum_);
  auto reader_result = ReaderFactoryRegistry::Open(
      FileFormatType::kAvro, {.path = temp_avro_file_,
                              .split = Split{.offset = 100, .length = 200},
                              .io = file_io_,
                              .projection = schema,
                              .first_row_id = 100L,
                              .properties = std::move(properties)});

  ASSERT_THAT(reader_result, IsError(ErrorKind::kNotSupported));
  EXPECT_THAT(reader_result,
              HasErrorMessage("'_row_id' metadata column with split is not supported"));
}

INSTANTIATE_TEST_SUITE_P(DirectDecoderModes, AvroReaderParameterizedTest,
                         ::testing::Bool(),
                         [](const ::testing::TestParamInfo<bool>& info) {
                           return info.param ? "DirectDecoder" : "GenericDatum";
                         });

// Parameterized test fixture for testing both direct encoder and GenericDatum modes
class AvroWriterTest : public ::testing::Test,
                       public ::testing::WithParamInterface<bool> {
 protected:
  static void SetUpTestSuite() { RegisterAll(); }

  void SetUp() override {
    file_io_ = arrow::ArrowFileSystemFileIO::MakeMockFileIO();
    temp_avro_file_ = "avro_writer_test.avro";
    skip_datum_ = GetParam();
  }

  void WriteAvroFile(
      std::shared_ptr<Schema> schema, const std::string& json_data,
      const std::unordered_map<std::string, std::string>& extra_properties = {}) {
    ArrowSchema arrow_c_schema;
    ASSERT_THAT(ToArrowSchema(*schema, &arrow_c_schema), IsOk());

    auto arrow_schema_result = ::arrow::ImportType(&arrow_c_schema);
    ASSERT_TRUE(arrow_schema_result.ok());
    auto arrow_schema = arrow_schema_result.ValueOrDie();

    auto array_result = ::arrow::json::ArrayFromJSONString(arrow_schema, json_data);
    ASSERT_TRUE(array_result.ok());
    auto array = array_result.ValueOrDie();

    struct ArrowArray arrow_array;
    auto export_result = ::arrow::ExportArray(*array, &arrow_array);
    ASSERT_TRUE(export_result.ok());

    std::unordered_map<std::string, std::string> metadata = {
        {"writer_test", "direct_encoder"}};

    WriterProperties writer_properties;
    writer_properties.Set(WriterProperties::kAvroSkipDatum, skip_datum_);
    for (const auto& [key, value] : extra_properties) {
      writer_properties.mutable_configs().emplace(key, value);
    }

    auto writer_result = WriterFactoryRegistry::Open(
        FileFormatType::kAvro, {.path = temp_avro_file_,
                                .schema = schema,
                                .io = file_io_,
                                .metadata = metadata,
                                .properties = std::move(writer_properties)});
    ASSERT_TRUE(writer_result.has_value());
    writer_ = std::move(writer_result.value());
    ASSERT_THAT(writer_->Write(&arrow_array), IsOk());
    ASSERT_THAT(writer_->Close(), IsOk());
    write_schema_ = schema;
  }

  void VerifyNextBatch(Reader& reader, std::string_view expected_json) {
    // Boilerplate to get Arrow schema
    auto schema_result = reader.Schema();
    ASSERT_THAT(schema_result, IsOk());
    auto arrow_c_schema = std::move(schema_result.value());
    auto import_schema_result = ::arrow::ImportType(&arrow_c_schema);
    auto arrow_schema = import_schema_result.ValueOrDie();

    // Boilerplate to get Arrow array
    auto data = reader.Next();
    ASSERT_THAT(data, IsOk());
    ASSERT_TRUE(data.value().has_value());
    auto arrow_c_array = data.value().value();
    auto data_result = ::arrow::ImportArray(&arrow_c_array, arrow_schema);
    auto arrow_array = data_result.ValueOrDie();

    // Verify data
    auto expected_array =
        ::arrow::json::ArrayFromJSONString(arrow_schema, expected_json).ValueOrDie();
    ASSERT_TRUE(arrow_array->Equals(*expected_array));
  }

  void VerifyExhausted(Reader& reader) {
    auto data = reader.Next();
    ASSERT_THAT(data, IsOk());
    ASSERT_FALSE(data.value().has_value());
  }

  void VerifyWrittenData(const std::string& expected_json) {
    ICEBERG_UNWRAP_OR_FAIL(auto written_length, writer_->length());

    auto reader_result =
        ReaderFactoryRegistry::Open(FileFormatType::kAvro, {.path = temp_avro_file_,
                                                            .length = written_length,
                                                            .io = file_io_,
                                                            .projection = write_schema_});
    ASSERT_THAT(reader_result, IsOk());
    auto reader = std::move(reader_result.value());
    ASSERT_NO_FATAL_FAILURE(VerifyNextBatch(*reader, expected_json));
    ASSERT_NO_FATAL_FAILURE(VerifyExhausted(*reader));
  }

  ::avro::ValidSchema PhysicalAvroSchema() {
    auto& mock_io = internal::checked_cast<arrow::ArrowFileSystemFileIO&>(*file_io_);
    auto input = mock_io.fs()->OpenInputFile(temp_avro_file_).ValueOrDie();
    auto input_stream = std::make_unique<AvroInputStream>(std::move(input), 1024 * 1024);
    ::avro::DataFileReader<::avro::GenericDatum> avro_reader(std::move(input_stream));
    return avro_reader.dataSchema();
  }

  void WriteArrowArrayAndVerify(std::shared_ptr<Schema> schema,
                                const std::shared_ptr<::arrow::Array>& array) {
    ArrowArray arrow_array;
    ASSERT_TRUE(::arrow::ExportArray(*array, &arrow_array).ok());

    WriterProperties writer_properties;
    writer_properties.Set(WriterProperties::kAvroSkipDatum, skip_datum_);

    ICEBERG_UNWRAP_OR_FAIL(writer_, WriterFactoryRegistry::Open(
                                        FileFormatType::kAvro,
                                        {.path = temp_avro_file_,
                                         .schema = schema,
                                         .io = file_io_,
                                         .properties = std::move(writer_properties)}));
    ASSERT_THAT(writer_->Write(&arrow_array), IsOk());
    ASSERT_THAT(writer_->Close(), IsOk());

    ICEBERG_UNWRAP_OR_FAIL(auto written_length, writer_->length());
    ICEBERG_UNWRAP_OR_FAIL(
        auto reader,
        ReaderFactoryRegistry::Open(FileFormatType::kAvro, {.path = temp_avro_file_,
                                                            .length = written_length,
                                                            .io = file_io_,
                                                            .projection = schema}));
    ICEBERG_UNWRAP_OR_FAIL(auto data, reader->Next());
    ASSERT_TRUE(data.has_value());

    ICEBERG_UNWRAP_OR_FAIL(auto arrow_c_schema, reader->Schema());
    auto read_array = ::arrow::ImportArray(&data.value(), &arrow_c_schema).ValueOrDie();
    ASSERT_TRUE(read_array->Equals(*array)) << "actual:\n"
                                            << read_array->ToString() << "\nexpected:\n"
                                            << array->ToString();
    ASSERT_NO_FATAL_FAILURE(VerifyExhausted(*reader));
  }

  std::shared_ptr<FileIO> file_io_;
  std::string temp_avro_file_;
  bool skip_datum_{true};
  std::shared_ptr<Schema> write_schema_;
  std::unique_ptr<Writer> writer_;
};

TEST_P(AvroWriterTest, WritePrimitiveTypes) {
  auto schema = std::make_shared<iceberg::Schema>(std::vector<SchemaField>{
      SchemaField::MakeRequired(1, "bool_col", std::make_shared<BooleanType>()),
      SchemaField::MakeRequired(2, "int_col", std::make_shared<IntType>()),
      SchemaField::MakeRequired(3, "long_col", std::make_shared<LongType>()),
      SchemaField::MakeRequired(4, "float_col", std::make_shared<FloatType>()),
      SchemaField::MakeRequired(5, "double_col", std::make_shared<DoubleType>()),
      SchemaField::MakeRequired(6, "string_col", std::make_shared<StringType>())});

  std::string test_data = R"([
    [true, 42, 1234567890, 3.14, 2.71828, "hello"],
    [false, -100, -9876543210, -1.5, 0.0, "world"]
  ])";

  WriteAvroFile(schema, test_data);
  VerifyWrittenData(test_data);
}

TEST_P(AvroWriterTest, WriteDecimalFixedWidths) {
  auto schema = std::make_shared<Schema>(
      std::vector<SchemaField>{SchemaField::MakeRequired(1, "tiny", decimal(1, 0)),
                               SchemaField::MakeRequired(2, "narrow", decimal(3, 0)),
                               SchemaField::MakeRequired(3, "wide", decimal(38, 0)),
                               SchemaField::MakeRequired(4, "sentinel", int32()),
                               SchemaField::MakeOptional(5, "optional", decimal(10, 2))});
  const std::string data = R"([
    ["0", "127", "99999999999999999999999999999999999999", 7, "10.01"],
    ["1", "128", "0", 8, null],
    ["-1", "-128", "-99999999999999999999999999999999999999", 9, "-20.02"],
    ["0", "-129", "1", 10, "0.00"]
  ])";
  ASSERT_NO_FATAL_FAILURE(WriteAvroFile(schema, data));
  ASSERT_NO_FATAL_FAILURE(VerifyWrittenData(data));
}

TEST_P(AvroWriterTest, WriteUuidType) {
  auto schema = std::make_shared<iceberg::Schema>(std::vector<SchemaField>{
      SchemaField::MakeRequired(1, "uuid_col", iceberg::uuid())});

  auto uuid_array = MakeUuidArray({&kUuidBytes1, &kUuidBytes2});
  auto array =
      ::arrow::StructArray::Make(
          {uuid_array},
          {::arrow::field("uuid_col", ::arrow::extension::uuid(), /*nullable=*/false)})
          .ValueOrDie();

  ArrowArray arrow_array;
  ASSERT_TRUE(::arrow::ExportArray(*array, &arrow_array).ok());

  WriterProperties writer_properties;
  writer_properties.Set(WriterProperties::kAvroSkipDatum, skip_datum_);

  ICEBERG_UNWRAP_OR_FAIL(
      writer_, WriterFactoryRegistry::Open(FileFormatType::kAvro,
                                           {.path = temp_avro_file_,
                                            .schema = schema,
                                            .io = file_io_,
                                            .properties = std::move(writer_properties)}));
  ASSERT_THAT(writer_->Write(&arrow_array), IsOk());
  ASSERT_THAT(writer_->Close(), IsOk());

  auto avro_schema = PhysicalAvroSchema();
  auto root = avro_schema.root();
  ASSERT_EQ(root->type(), ::avro::AVRO_RECORD);
  ASSERT_EQ(root->leaves(), 1);
  auto uuid_node = root->leafAt(0);
  EXPECT_EQ(uuid_node->type(), ::avro::AVRO_FIXED);
  EXPECT_EQ(uuid_node->logicalType().type(), ::avro::LogicalType::UUID);
  EXPECT_EQ(uuid_node->fixedSize(), Uuid::kLength);

  ICEBERG_UNWRAP_OR_FAIL(auto written_length, writer_->length());
  ICEBERG_UNWRAP_OR_FAIL(
      auto reader,
      ReaderFactoryRegistry::Open(FileFormatType::kAvro, {.path = temp_avro_file_,
                                                          .length = written_length,
                                                          .io = file_io_,
                                                          .projection = schema}));
  ICEBERG_UNWRAP_OR_FAIL(auto data, reader->Next());
  ASSERT_TRUE(data.has_value());

  ICEBERG_UNWRAP_OR_FAIL(auto arrow_c_schema, reader->Schema());
  auto read_array = ::arrow::ImportArray(&data.value(), &arrow_c_schema).ValueOrDie();
  ASSERT_TRUE(read_array->Equals(*array)) << "actual:\n"
                                          << read_array->ToString() << "\nexpected:\n"
                                          << array->ToString();
  ASSERT_NO_FATAL_FAILURE(VerifyExhausted(*reader));
}

TEST_P(AvroWriterTest, WriteGeospatialTypesAsOpaqueBytes) {
  auto schema = std::make_shared<iceberg::Schema>(std::vector<SchemaField>{
      SchemaField::MakeOptional(1, "geom", iceberg::geometry()),
      SchemaField::MakeRequired(
          2, "nested",
          iceberg::struct_({SchemaField::MakeOptional(
              3, "geog", iceberg::geography("EPSG:4326", EdgeAlgorithm::kVincenty))})),
  });

  ::arrow::BinaryBuilder geometry_builder;
  const std::array<uint8_t, 3> geometry_bytes = {0xff, 0x00, 0x42};
  ASSERT_TRUE(geometry_builder.Append(geometry_bytes.data(), geometry_bytes.size()).ok());
  ASSERT_TRUE(geometry_builder.AppendNull().ok());

  ::arrow::BinaryBuilder geography_builder;
  const std::array<uint8_t, 4> geography_bytes = {0x01, 0x02, 0x03, 0x04};
  ASSERT_TRUE(geography_builder.AppendNull().ok());
  ASSERT_TRUE(
      geography_builder.Append(geography_bytes.data(), geography_bytes.size()).ok());
  auto nested = ::arrow::StructArray::Make({geography_builder.Finish().ValueOrDie()},
                                           {::arrow::field("geog", ::arrow::binary())})
                    .ValueOrDie();

  auto array = ::arrow::StructArray::Make(
                   {geometry_builder.Finish().ValueOrDie(), nested},
                   {::arrow::field("geom", ::arrow::binary()),
                    ::arrow::field("nested", nested->type(), /*nullable=*/false)})
                   .ValueOrDie();
  ASSERT_NO_FATAL_FAILURE(WriteArrowArrayAndVerify(schema, array));
}

TEST_P(AvroWriterTest, WriteUuidListType) {
  auto schema = std::make_shared<iceberg::Schema>(std::vector<SchemaField>{
      SchemaField::MakeRequired(1, "uuid_list",
                                std::make_shared<ListType>(SchemaField::MakeRequired(
                                    2, ListType::kElementName, iceberg::uuid())))});

  auto list_values = MakeUuidArray({&kUuidBytes1, &kUuidBytes2, &kUuidBytes1});
  auto list_offsets = MakeInt32Array({0, 2, 3});
  auto list_type = ::arrow::list(::arrow::field(std::string(ListType::kElementName),
                                                ::arrow::extension::uuid(),
                                                /*nullable=*/false));
  auto list_array =
      ::arrow::ListArray::FromArrays(list_type, *list_offsets, *list_values).ValueOrDie();

  auto array =
      ::arrow::StructArray::Make(
          {list_array}, {::arrow::field("uuid_list", list_type, /*nullable=*/false)})
          .ValueOrDie();

  ASSERT_NO_FATAL_FAILURE(WriteArrowArrayAndVerify(schema, array));
}

TEST_P(AvroWriterTest, WriteUuidMapType) {
  auto schema = std::make_shared<iceberg::Schema>(
      std::vector<SchemaField>{SchemaField::MakeRequired(
          1, "uuid_map",
          std::make_shared<MapType>(
              SchemaField::MakeRequired(2, MapType::kKeyName, iceberg::string()),
              SchemaField::MakeRequired(3, MapType::kValueName, iceberg::uuid())))});

  auto map_offsets = MakeInt32Array({0, 2, 3});
  auto map_keys = MakeStringArray({"first", "second", "only"});
  auto map_items = MakeUuidArray({&kUuidBytes1, &kUuidBytes2, &kUuidBytes1});
  auto map_type =
      ::arrow::map(::arrow::utf8(), ::arrow::field(std::string(MapType::kValueName),
                                                   ::arrow::extension::uuid(),
                                                   /*nullable=*/false));
  auto map_array =
      ::arrow::MapArray::FromArrays(map_type, map_offsets, map_keys, map_items)
          .ValueOrDie();

  auto array =
      ::arrow::StructArray::Make(
          {map_array}, {::arrow::field("uuid_map", map_type, /*nullable=*/false)})
          .ValueOrDie();

  ASSERT_NO_FATAL_FAILURE(WriteArrowArrayAndVerify(schema, array));
}

TEST_P(AvroWriterTest, WriteUuidMapKeyType) {
  auto schema = std::make_shared<iceberg::Schema>(
      std::vector<SchemaField>{SchemaField::MakeRequired(
          1, "uuid_key_map",
          std::make_shared<MapType>(
              SchemaField::MakeRequired(2, MapType::kKeyName, iceberg::uuid()),
              SchemaField::MakeRequired(3, MapType::kValueName, iceberg::string())))});

  auto map_offsets = MakeInt32Array({0, 2, 3});
  auto map_keys = MakeUuidArray({&kUuidBytes1, &kUuidBytes2, &kUuidBytes1});
  auto map_items = MakeStringArray({"first", "second", "only"});
  auto map_type =
      ::arrow::map(::arrow::extension::uuid(),
                   ::arrow::field(std::string(MapType::kValueName), ::arrow::utf8(),
                                  /*nullable=*/false));
  auto map_array =
      ::arrow::MapArray::FromArrays(map_type, map_offsets, map_keys, map_items)
          .ValueOrDie();

  auto array =
      ::arrow::StructArray::Make(
          {map_array}, {::arrow::field("uuid_key_map", map_type, /*nullable=*/false)})
          .ValueOrDie();

  ASSERT_NO_FATAL_FAILURE(WriteArrowArrayAndVerify(schema, array));
}

TEST_P(AvroWriterTest, WriteTemporalTypes) {
  auto schema = std::make_shared<iceberg::Schema>(std::vector<SchemaField>{
      SchemaField::MakeRequired(1, "date_col", std::make_shared<DateType>()),
      SchemaField::MakeRequired(2, "time_col", std::make_shared<TimeType>()),
      SchemaField::MakeRequired(3, "timestamp_col", std::make_shared<TimestampType>())});

  std::string test_data = R"([
    [18628, 43200000000, 1640995200000000],
    [18629, 86399000000, 1641081599000000]
  ])";

  WriteAvroFile(schema, test_data);
  VerifyWrittenData(test_data);
}

TEST_P(AvroWriterTest, WriteTimestampTzTypes) {
  auto schema = std::make_shared<iceberg::Schema>(std::vector<SchemaField>{
      SchemaField::MakeRequired(1, "timestamp_col", iceberg::timestamp()),
      SchemaField::MakeRequired(2, "timestamptz_col", iceberg::timestamp_tz()),
      SchemaField::MakeRequired(3, "timestamp_ns_col", iceberg::timestamp_ns()),
      SchemaField::MakeRequired(4, "timestamptz_ns_col", iceberg::timestamptz_ns())});

  std::string test_data = R"([
    [1640995200000000, 1640995200000000, 1640995200000000001, 1640995200000000001],
    [1641081599000000, 1641081599000000, 1641081599000000002, 1641081599000000002]
  ])";

  WriteAvroFile(schema, test_data);

  auto root = PhysicalAvroSchema().root();
  ASSERT_EQ(root->type(), ::avro::AVRO_RECORD);
  ASSERT_EQ(root->leaves(), 4);
  const std::vector<std::pair<::avro::LogicalType::Type, std::string>> expected = {
      {::avro::LogicalType::TIMESTAMP_MICROS, "false"},
      {::avro::LogicalType::TIMESTAMP_MICROS, "true"},
      {::avro::LogicalType::TIMESTAMP_NANOS, "false"},
      {::avro::LogicalType::TIMESTAMP_NANOS, "true"},
  };
  for (size_t i = 0; i < expected.size(); ++i) {
    auto node = root->leafAt(i);
    EXPECT_EQ(node->type(), ::avro::AVRO_LONG);
    EXPECT_EQ(node->logicalType().type(), expected[i].first);
    ASSERT_EQ(node->customAttributes(), 1);
    EXPECT_EQ(node->customAttributesAt(0).getAttribute(std::string(kAdjustToUtcProp)),
              expected[i].second);
  }

  VerifyWrittenData(test_data);
}

TEST_P(AvroWriterTest, WriteNestedStruct) {
  auto schema = std::make_shared<iceberg::Schema>(std::vector<SchemaField>{
      SchemaField::MakeRequired(1, "id", std::make_shared<IntType>()),
      SchemaField::MakeRequired(
          2, "person",
          std::make_shared<iceberg::StructType>(std::vector<SchemaField>{
              SchemaField::MakeRequired(3, "name", std::make_shared<StringType>()),
              SchemaField::MakeRequired(4, "age", std::make_shared<IntType>())}))});

  std::string test_data = R"([
    [1, ["Alice", 30]],
    [2, ["Bob", 25]]
  ])";

  WriteAvroFile(schema, test_data);
  VerifyWrittenData(test_data);
}

TEST_P(AvroWriterTest, WriteListType) {
  auto schema = std::make_shared<iceberg::Schema>(std::vector<SchemaField>{
      SchemaField::MakeRequired(1, "id", std::make_shared<IntType>()),
      SchemaField::MakeRequired(2, "tags",
                                std::make_shared<ListType>(SchemaField::MakeRequired(
                                    3, "element", std::make_shared<StringType>())))});

  std::string test_data = R"([
    [1, ["tag1", "tag2", "tag3"]],
    [2, ["foo", "bar"]],
    [3, []]
  ])";

  WriteAvroFile(schema, test_data);
  VerifyWrittenData(test_data);
}

TEST_P(AvroWriterTest, WriteMapTypeWithStringKey) {
  auto schema = std::make_shared<iceberg::Schema>(
      std::vector<SchemaField>{SchemaField::MakeRequired(
          1, "properties",
          std::make_shared<MapType>(
              SchemaField::MakeRequired(2, "key", std::make_shared<StringType>()),
              SchemaField::MakeRequired(3, "value", std::make_shared<IntType>())))});

  std::string test_data = R"([
    [[["key1", 100], ["key2", 200]]],
    [[["a", 1], ["b", 2], ["c", 3]]]
  ])";

  WriteAvroFile(schema, test_data);
  VerifyWrittenData(test_data);
}

TEST_P(AvroWriterTest, WriteMapTypeWithNonStringKey) {
  auto schema = std::make_shared<iceberg::Schema>(
      std::vector<SchemaField>{SchemaField::MakeRequired(
          1, "int_map",
          std::make_shared<MapType>(
              SchemaField::MakeRequired(2, "key", std::make_shared<IntType>()),
              SchemaField::MakeRequired(3, "value", std::make_shared<StringType>())))});

  std::string test_data = R"([
    [[[1, "one"], [2, "two"], [3, "three"]]],
    [[[10, "ten"], [20, "twenty"]]]
  ])";

  WriteAvroFile(schema, test_data);
  VerifyWrittenData(test_data);
}

TEST_P(AvroWriterTest, WriteEmptyMaps) {
  auto schema = std::make_shared<iceberg::Schema>(std::vector<SchemaField>{
      SchemaField::MakeRequired(
          1, "string_map",
          std::make_shared<MapType>(
              SchemaField::MakeRequired(2, "key", std::make_shared<StringType>()),
              SchemaField::MakeRequired(3, "value", std::make_shared<IntType>()))),
      SchemaField::MakeRequired(
          4, "int_map",
          std::make_shared<MapType>(
              SchemaField::MakeRequired(5, "key", std::make_shared<IntType>()),
              SchemaField::MakeRequired(6, "value", std::make_shared<StringType>())))});

  // Test empty maps for both string and non-string keys
  std::string test_data = R"([
    [[], []],
    [[["a", 1]], []]
  ])";

  // Just verify writing succeeds (empty maps are handled correctly by the encoder)
  WriteAvroFile(schema, test_data);
  VerifyWrittenData(test_data);
}

TEST_P(AvroWriterTest, WriteOptionalFields) {
  auto schema = std::make_shared<iceberg::Schema>(std::vector<SchemaField>{
      SchemaField::MakeRequired(1, "id", std::make_shared<IntType>()),
      SchemaField::MakeOptional(2, "name", std::make_shared<StringType>()),
      SchemaField::MakeOptional(3, "age", std::make_shared<IntType>())});

  std::string test_data = R"([
    [1, "Alice", 30],
    [2, null, 25],
    [3, "Charlie", null],
    [4, null, null]
  ])";

  WriteAvroFile(schema, test_data);
  VerifyWrittenData(test_data);
}

TEST_P(AvroWriterTest, WritesUnknownFieldsAsAvroNull) {
  auto schema = std::make_shared<iceberg::Schema>(std::vector<SchemaField>{
      SchemaField::MakeOptional(1, "id", int32()),
      SchemaField::MakeOptional(2, "mystery", unknown()),
      SchemaField::MakeOptional(3, "profile",
                                std::make_shared<StructType>(std::vector<SchemaField>{
                                    SchemaField::MakeOptional(4, "name", string()),
                                    SchemaField::MakeOptional(5, "secret", unknown()),
                                })),
  });

  std::string test_data = R"([
    [1, null, {"name": "Person0", "secret": null}],
    [2, null, {"name": "Person1", "secret": null}]
  ])";

  WriteAvroFile(schema, test_data);

  auto avro_schema = PhysicalAvroSchema();
  auto root = avro_schema.root();
  ASSERT_EQ(root->type(), ::avro::AVRO_RECORD);
  // Unknown fields are written as AVRO_NULL, not pruned.
  ASSERT_EQ(root->leaves(), 3);
  EXPECT_EQ(root->nameAt(0), "id");
  EXPECT_EQ(FieldIdAt(root, 0), std::make_optional(1));
  EXPECT_EQ(root->nameAt(1), "mystery");
  EXPECT_EQ(root->leafAt(1)->type(), ::avro::AVRO_NULL);
  EXPECT_EQ(FieldIdAt(root, 1), std::make_optional(2));
  EXPECT_EQ(root->nameAt(2), "profile");
  EXPECT_EQ(FieldIdAt(root, 2), std::make_optional(3));

  auto profile = UnwrapOptional(root->leafAt(2));
  ASSERT_EQ(profile->type(), ::avro::AVRO_RECORD);
  ASSERT_EQ(profile->leaves(), 2);
  EXPECT_EQ(profile->nameAt(0), "name");
  EXPECT_EQ(FieldIdAt(profile, 0), std::make_optional(4));
  EXPECT_EQ(profile->nameAt(1), "secret");
  EXPECT_EQ(profile->leafAt(1)->type(), ::avro::AVRO_NULL);
  EXPECT_EQ(FieldIdAt(profile, 1), std::make_optional(5));

  VerifyWrittenData(test_data);
}

TEST_P(AvroWriterTest, WritesUnknownListElementsAndMapValues) {
  auto schema = std::make_shared<iceberg::Schema>(std::vector<SchemaField>{
      SchemaField::MakeRequired(1, "id", int32()),
      SchemaField::MakeRequired(2, "mysteries",
                                std::make_shared<ListType>(SchemaField::MakeOptional(
                                    3, ListType::kElementName, unknown()))),
      SchemaField::MakeRequired(
          4, "properties",
          std::make_shared<MapType>(
              SchemaField::MakeRequired(5, MapType::kKeyName, string()),
              SchemaField::MakeOptional(6, MapType::kValueName, unknown()))),
  });

  std::string test_data = R"([
    [1, [null, null], [["a", null], ["b", null]]],
    [2, [], []],
    [3, [null], [["c", null]]]
  ])";

  WriteAvroFile(schema, test_data);

  auto avro_schema = PhysicalAvroSchema();
  auto root = avro_schema.root();
  ASSERT_EQ(root->type(), ::avro::AVRO_RECORD);
  ASSERT_EQ(root->leaves(), 3);

  auto mysteries = root->leafAt(1);
  ASSERT_EQ(mysteries->type(), ::avro::AVRO_ARRAY);
  ASSERT_EQ(mysteries->leaves(), 1);
  EXPECT_EQ(mysteries->leafAt(0)->type(), ::avro::AVRO_NULL);

  auto properties = root->leafAt(2);
  ASSERT_EQ(properties->type(), ::avro::AVRO_MAP);
  ASSERT_EQ(properties->leaves(), 2);
  EXPECT_EQ(properties->leafAt(1)->type(), ::avro::AVRO_NULL);

  VerifyWrittenData(test_data);
}

TEST_P(AvroWriterTest, WritesUnknownFieldsNestedInsideListOrMapStructs) {
  auto schema = std::make_shared<iceberg::Schema>(std::vector<SchemaField>{
      SchemaField::MakeOptional(1, "id", int32()),
      SchemaField::MakeOptional(2, "events",
                                std::make_shared<ListType>(SchemaField::MakeOptional(
                                    3, ListType::kElementName,
                                    std::make_shared<StructType>(std::vector<SchemaField>{
                                        SchemaField::MakeOptional(4, "name", string()),
                                        SchemaField::MakeOptional(5, "secret", unknown()),
                                    })))),
      SchemaField::MakeOptional(
          6, "properties",
          std::make_shared<MapType>(
              SchemaField::MakeRequired(7, MapType::kKeyName, iceberg::string()),
              SchemaField::MakeOptional(
                  8, MapType::kValueName,
                  std::make_shared<StructType>(std::vector<SchemaField>{
                      SchemaField::MakeOptional(9, "label", string()),
                      SchemaField::MakeOptional(10, "secret", unknown()),
                  })))),
  });

  std::string test_data = R"([
    [1, [{"name": "open", "secret": null}, {"name": "close", "secret": null}], [["a", {"label": "A", "secret": null}]]],
    [2, [], []]
  ])";

  WriteAvroFile(schema, test_data);

  auto avro_schema = PhysicalAvroSchema();
  auto root = avro_schema.root();
  ASSERT_EQ(root->type(), ::avro::AVRO_RECORD);
  ASSERT_EQ(root->leaves(), 3);

  auto events = UnwrapOptional(root->leafAt(1));
  ASSERT_EQ(events->type(), ::avro::AVRO_ARRAY);
  auto event = UnwrapOptional(events->leafAt(0));
  ASSERT_EQ(event->type(), ::avro::AVRO_RECORD);
  ASSERT_EQ(event->leaves(), 2);
  EXPECT_EQ(event->nameAt(0), "name");
  EXPECT_EQ(FieldIdAt(event, 0), std::make_optional(4));
  EXPECT_EQ(event->nameAt(1), "secret");
  EXPECT_EQ(event->leafAt(1)->type(), ::avro::AVRO_NULL);
  EXPECT_EQ(FieldIdAt(event, 1), std::make_optional(5));

  auto properties = UnwrapOptional(root->leafAt(2));
  ASSERT_EQ(properties->type(), ::avro::AVRO_MAP);
  ASSERT_EQ(properties->leaves(), 2);
  auto value = UnwrapOptional(properties->leafAt(1));
  ASSERT_EQ(value->type(), ::avro::AVRO_RECORD);
  ASSERT_EQ(value->leaves(), 2);
  EXPECT_EQ(value->nameAt(0), "label");
  EXPECT_EQ(FieldIdAt(value, 0), std::make_optional(9));
  EXPECT_EQ(value->nameAt(1), "secret");
  EXPECT_EQ(value->leafAt(1)->type(), ::avro::AVRO_NULL);
  EXPECT_EQ(FieldIdAt(value, 1), std::make_optional(10));

  VerifyWrittenData(test_data);
}

TEST_P(AvroWriterTest, WriteLargeDataset) {
  auto schema = std::make_shared<iceberg::Schema>(std::vector<SchemaField>{
      SchemaField::MakeRequired(1, "id", std::make_shared<LongType>()),
      SchemaField::MakeRequired(2, "value", std::make_shared<DoubleType>())});

  // Generate large dataset JSON
  std::ostringstream json;
  json << "[";
  for (int i = 0; i < 1000; ++i) {
    if (i > 0) json << ", ";
    json << "[" << i << ", " << (i * 1.5) << "]";
  }
  json << "]";

  WriteAvroFile(schema, json.str());
  VerifyWrittenData(json.str());
}

TEST_P(AvroWriterTest, MultipleAvroBlocks) {
  auto schema = std::make_shared<Schema>(
      std::vector<SchemaField>{SchemaField::MakeRequired(1, "id", int32()),
                               SchemaField::MakeRequired(2, "name", string())});

  const std::string json_data = R"([
    [1, "Alice_with_a_very_long_name_to_exceed_sync_interval"],
    [2, "Bob_with_another_very_long_name_to_exceed_sync_interval"],
    [3, "Charlie_with_yet_another_very_long_name_to_exceed_sync"],
    [4, "David_with_a_super_long_name_that_will_exceed_interval"],
    [5, "Eve_with_an_extremely_long_name_to_force_new_block_here"]
  ])";

  const std::vector<std::pair</*sync_interval*/ std::string, /*num_blocks*/ size_t>>
      test_cases = {{"32", 5}, {"65536", 1}};

  for (const auto& [interval, num_blocks] : test_cases) {
    WriteAvroFile(schema, json_data,
                  {{WriterProperties::kAvroSyncInterval.key(), interval}});
    VerifyWrittenData(json_data);

    // Use raw avro-cpp reader to count blocks by tracking previousSync() changes
    auto mock_io = internal::checked_pointer_cast<arrow::ArrowFileSystemFileIO>(file_io_);
    auto input = mock_io->fs()->OpenInputFile(temp_avro_file_).ValueOrDie();
    auto input_stream = std::make_unique<AvroInputStream>(std::move(input), 1024 * 1024);
    ::avro::DataFileReader<::avro::GenericDatum> avro_reader(std::move(input_stream));
    ::avro::GenericDatum datum(avro_reader.dataSchema());

    size_t block_count = 0;
    int64_t last_sync = -1;

    while (avro_reader.read(datum)) {
      if (int64_t current_sync = avro_reader.previousSync(); current_sync != last_sync) {
        block_count++;
        last_sync = current_sync;
      }
    }

    ASSERT_EQ(block_count, num_blocks);
  }
}

TEST_P(AvroWriterTest, Metrics) {
  auto schema = std::make_shared<iceberg::Schema>(std::vector<SchemaField>{
      SchemaField::MakeRequired(1, "id", std::make_shared<IntType>()),
      SchemaField::MakeOptional(2, "name", std::make_shared<StringType>())});

  std::string test_data = R"([[1, "Alice"], [2, "Bob"], [3, "Charlie"]])";

  // Write data but don't close yet
  ArrowSchema arrow_c_schema;
  ASSERT_THAT(ToArrowSchema(*schema, &arrow_c_schema), IsOk());
  auto arrow_schema = ::arrow::ImportType(&arrow_c_schema).ValueOrDie();
  auto array = ::arrow::json::ArrayFromJSONString(arrow_schema, test_data).ValueOrDie();
  struct ArrowArray arrow_array;
  ASSERT_TRUE(::arrow::ExportArray(*array, &arrow_array).ok());

  ICEBERG_UNWRAP_OR_FAIL(
      writer_,
      WriterFactoryRegistry::Open(
          FileFormatType::kAvro,
          {.path = temp_avro_file_, .schema = schema, .io = file_io_, .properties = {}}));
  ASSERT_THAT(writer_->Write(&arrow_array), IsOk());

  // Metrics should fail before close
  ASSERT_THAT(writer_->metrics(), IsError(ErrorKind::kInvalid));

  // After close, metrics should succeed
  ASSERT_THAT(writer_->Close(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto metrics, writer_->metrics());
  ASSERT_TRUE(metrics.row_count.has_value());
  EXPECT_EQ(metrics.row_count.value(), 3);
  EXPECT_TRUE(metrics.column_sizes.empty());
  EXPECT_TRUE(metrics.value_counts.empty());
  EXPECT_TRUE(metrics.null_value_counts.empty());
  EXPECT_TRUE(metrics.nan_value_counts.empty());
  EXPECT_TRUE(metrics.lower_bounds.empty());
  EXPECT_TRUE(metrics.upper_bounds.empty());
}

// Instantiate parameterized tests for both direct encoder and GenericDatum paths
INSTANTIATE_TEST_SUITE_P(DirectEncoderModes, AvroWriterTest,
                         ::testing::Values(true, false),
                         [](const ::testing::TestParamInfo<bool>& info) {
                           return info.param ? "DirectEncoder" : "GenericDatum";
                         });

}  // namespace iceberg::avro
