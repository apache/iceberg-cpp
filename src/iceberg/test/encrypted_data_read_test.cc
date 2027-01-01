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

/// Reading encrypted data and delete files.

#include <filesystem>
#include <memory>
#include <string>
#include <vector>

#include <arrow/array.h>
#include <arrow/c/bridge.h>
#include <arrow/json/from_string.h>
#include <arrow/record_batch.h>
#include <arrow/table.h>
#include <arrow/util/secure_string.h>
#include <gtest/gtest.h>
#include <parquet/arrow/writer.h>
#include <parquet/encryption/encryption.h>
#include <parquet/properties.h>

#include "iceberg/arrow/arrow_io_internal.h"
#include "iceberg/arrow/arrow_register.h"
#include "iceberg/avro/avro_register.h"
#include "iceberg/data/data_writer.h"
#include "iceberg/data/file_scan_task_reader.h"
#include "iceberg/data/position_delete_writer.h"
#include "iceberg/deletes/dv_writer.h"
#include "iceberg/encryption/encrypted_file.h"
#include "iceberg/encryption/encrypting_file_io.h"
#include "iceberg/encryption/in_memory_kms.h"
#include "iceberg/encryption/standard_encryption_manager.h"
#include "iceberg/encryption/standard_key_metadata.h"
#include "iceberg/manifest/manifest_entry.h"
#include "iceberg/parquet/parquet_register.h"
#include "iceberg/partition_spec.h"
#include "iceberg/schema.h"
#include "iceberg/schema_internal.h"
#include "iceberg/table_scan.h"
#include "iceberg/test/matchers.h"
#include "iceberg/test/temp_file_test_base.h"
#include "iceberg/type.h"

namespace iceberg {

namespace {

const std::vector<uint8_t> kDataKey(16, 'd');
const std::vector<uint8_t> kAadPrefix(16, 'a');

}  // namespace

class EncryptedDataReadTest : public TempFileTestBase {
 protected:
  static void SetUpTestSuite() {
    arrow::RegisterAll();
    avro::RegisterAll();
    parquet::RegisterAll();
  }

  void SetUp() override {
    TempFileTestBase::SetUp();
    plain_io_ = arrow::ArrowFileSystemFileIO::MakeLocalFileIO();
    ICEBERG_UNWRAP_OR_FAIL(auto kms,
                           InMemoryKms::Make({{"keyA", std::vector<uint8_t>(16, 'k')}}));
    ICEBERG_UNWRAP_OR_FAIL(
        auto manager, StandardEncryptionManager::Make({}, "keyA", 16, std::move(kms)));
    ICEBERG_UNWRAP_OR_FAIL(io_, EncryptingFileIO::Combine(plain_io_, std::move(manager)));
    schema_ = std::make_shared<Schema>(
        std::vector<SchemaField>{SchemaField::MakeRequired(1, "id", int32())});
  }

  std::shared_ptr<::arrow::Schema> ArrowSchema() const {
    ::ArrowSchema c_schema;
    EXPECT_THAT(ToArrowSchema(*schema_, &c_schema), IsOk());
    return ::arrow::ImportSchema(&c_schema).ValueOrDie();
  }

  std::shared_ptr<::arrow::Array> Ids(const std::string& json) const {
    return ::arrow::json::ArrayFromJSONString(::arrow::struct_(ArrowSchema()->fields()),
                                              json)
        .ValueOrDie();
  }

  // Writes a Parquet file with modular encryption as Java does: the data key is the
  // footer key and the AAD prefix is not stored in the file.
  std::shared_ptr<DataFile> WriteEncryptedParquet(const std::string& json) {
    auto path = CreateNewTempFilePathWithSuffix(".parquet");
    auto batch = ::arrow::RecordBatch::FromStructArray(Ids(json)).ValueOrDie();
    auto table = ::arrow::Table::FromRecordBatches(ArrowSchema(), {batch}).ValueOrDie();
    ::parquet::FileEncryptionProperties::Builder encryption(
        ::arrow::util::SecureString(std::string(kDataKey.begin(), kDataKey.end())));
    encryption.aad_prefix(std::string(kAadPrefix.begin(), kAadPrefix.end()));
    encryption.disable_aad_prefix_storage();
    auto properties =
        ::parquet::WriterProperties::Builder().encryption(encryption.build())->build();
    auto out = arrow::OpenArrowOutputStream(plain_io_, path);
    EXPECT_THAT(out, IsOk());
    EXPECT_TRUE(::parquet::arrow::WriteTable(*table, ::arrow::default_memory_pool(),
                                             out.value(), 1024, properties)
                    .ok());
    EXPECT_TRUE(out.value()->Close().ok());

    auto key_metadata = StandardKeyMetadata::Make(kDataKey, kAadPrefix);
    EXPECT_THAT(key_metadata, IsOk());
    return std::make_shared<DataFile>(DataFile{
        .content = DataFile::Content::kData,
        .file_path = path,
        .file_format = FileFormatType::kParquet,
        .record_count = table->num_rows(),
        .file_size_in_bytes = static_cast<int64_t>(std::filesystem::file_size(path)),
        .key_metadata = key_metadata.value().Serialize(),
    });
  }

  // Re-encrypts a plaintext file as an AES GCM stream and records its key metadata,
  // with the stored length, in `file`.
  void EncryptAsStream(DataFile& file) {
    auto content = plain_io_->ReadFile(file.file_path, std::nullopt);
    EXPECT_THAT(content, IsOk());
    file.file_path = CreateNewTempFilePath();
    auto encrypted = io_->NewEncryptingOutputFile(file.file_path);
    EXPECT_THAT(encrypted, IsOk());
    auto stream = encrypted.value()->encrypting_output_file().Create();
    EXPECT_THAT(stream, IsOk());
    EXPECT_THAT(stream.value()->Write(std::as_bytes(std::span(content.value()))), IsOk());
    EXPECT_THAT(stream.value()->Close(), IsOk());
    auto stored = stream.value()->StoredLength();
    EXPECT_THAT(stored, IsOk());
    auto* native = dynamic_cast<const NativeEncryptionKeyMetadata*>(
        &encrypted.value()->key_metadata());
    EXPECT_NE(native, nullptr);
    auto with_length = native->CopyWithLength(stored.value());
    EXPECT_THAT(with_length, IsOk());
    file.file_size_in_bytes = stored.value();
    file.key_metadata = with_length.value()->buffer();
  }

  std::shared_ptr<DataFile> WriteEncryptedAvro(const std::string& json) {
    auto writer = DataWriter::Make({.path = CreateNewTempFilePathWithSuffix(".avro"),
                                    .schema = schema_,
                                    .spec = PartitionSpec::Unpartitioned(),
                                    .format = FileFormatType::kAvro,
                                    .io = plain_io_});
    EXPECT_THAT(writer, IsOk());
    ::ArrowArray array;
    EXPECT_TRUE(::arrow::ExportArray(*Ids(json), &array).ok());
    EXPECT_THAT(writer.value()->Write(&array), IsOk());
    EXPECT_THAT(writer.value()->Close(), IsOk());
    auto result = writer.value()->Metadata();
    EXPECT_THAT(result, IsOk());
    auto file = result.value().data_files.front();
    EncryptAsStream(*file);
    return file;
  }

  std::shared_ptr<DataFile> WriteEncryptedAvroPositionDeletes(
      const std::string& data_path, const std::vector<int64_t>& positions) {
    auto writer =
        PositionDeleteWriter::Make({.path = CreateNewTempFilePathWithSuffix(".avro"),
                                    .schema = schema_,
                                    .spec = PartitionSpec::Unpartitioned(),
                                    .format = FileFormatType::kAvro,
                                    .io = plain_io_});
    EXPECT_THAT(writer, IsOk());
    for (auto position : positions) {
      EXPECT_THAT(writer.value()->WriteDelete(data_path, position), IsOk());
    }
    EXPECT_THAT(writer.value()->Close(), IsOk());
    auto result = writer.value()->Metadata();
    EXPECT_THAT(result, IsOk());
    auto file = result.value().data_files.front();
    EncryptAsStream(*file);
    return file;
  }

  std::shared_ptr<DataFile> WriteEncryptedDV(const std::string& data_path,
                                             const std::vector<int64_t>& positions) {
    auto writer =
        DVWriter::Make({.path = CreateNewTempFilePathWithSuffix(".puffin"),
                        .io = plain_io_,
                        .load_previous_deletes = [](std::string_view) {
                          return Result<std::optional<PositionDeleteIndex>>(std::nullopt);
                        }});
    EXPECT_THAT(writer, IsOk());
    auto spec = PartitionSpec::Unpartitioned();
    for (auto position : positions) {
      EXPECT_THAT(writer.value()->Delete(data_path, position, spec, PartitionValues{}),
                  IsOk());
    }
    EXPECT_THAT(writer.value()->Close(), IsOk());
    auto result = writer.value()->Metadata();
    EXPECT_THAT(result, IsOk());
    auto file = result.value().data_files.front();
    // An AES GCM stream keeps plaintext offsets, so the blob offset stays valid.
    EncryptAsStream(*file);
    return file;
  }

  Result<std::vector<int32_t>> ReadIds(
      std::shared_ptr<DataFile> file,
      std::vector<std::shared_ptr<DataFile>> delete_files = {}) {
    ICEBERG_ASSIGN_OR_RAISE(auto reader, FileScanTaskReader::Make({
                                             .io = io_,
                                             .table_schema = schema_,
                                             .schemas = {schema_},
                                             .projected_schema = schema_,
                                         }));
    ICEBERG_ASSIGN_OR_RAISE(auto stream, reader->Open(FileScanTask(
                                             std::move(file), std::move(delete_files))));
    auto batches = ::arrow::ImportRecordBatchReader(&stream).ValueOrDie();
    auto table = batches->ToTable();
    if (!table.ok()) {
      return Invalid("{}", table.status().ToString());
    }
    std::vector<int32_t> ids;
    for (const auto& chunk : table.ValueOrDie()->column(0)->chunks()) {
      const auto& array = static_cast<const ::arrow::Int32Array&>(*chunk);
      for (int64_t i = 0; i < array.length(); ++i) {
        ids.push_back(array.Value(i));
      }
    }
    return ids;
  }

  std::shared_ptr<FileIO> plain_io_;
  std::shared_ptr<EncryptingFileIO> io_;
  std::shared_ptr<Schema> schema_;
};

TEST_F(EncryptedDataReadTest, ReadsParquetWithModularEncryption) {
  auto file = WriteEncryptedParquet(R"([[1], [2], [3]])");
  EXPECT_THAT(ReadIds(file), HasValue(::testing::Eq(std::vector<int32_t>{1, 2, 3})));
}

TEST_F(EncryptedDataReadTest, RejectsParquetWithWrongAadPrefix) {
  auto file = WriteEncryptedParquet(R"([[1], [2], [3]])");
  ICEBERG_UNWRAP_OR_FAIL(
      auto wrong, StandardKeyMetadata::Make(kDataKey, std::vector<uint8_t>(16, 'x')));
  file->key_metadata = wrong.Serialize();
  EXPECT_THAT(ReadIds(file), IsError(ErrorKind::kInvalid));
}

TEST_F(EncryptedDataReadTest, ReadsAvroAesGcmStream) {
  auto file = WriteEncryptedAvro(R"([[4], [5]])");
  EXPECT_THAT(ReadIds(file), HasValue(::testing::Eq(std::vector<int32_t>{4, 5})));
}

TEST_F(EncryptedDataReadTest, AppliesEncryptedPositionDeletes) {
  auto file = WriteEncryptedParquet(R"([[1], [2], [3]])");
  auto deletes = WriteEncryptedAvroPositionDeletes(file->file_path, {1});
  EXPECT_THAT(ReadIds(file, {deletes}),
              HasValue(::testing::Eq(std::vector<int32_t>{1, 3})));
}

TEST_F(EncryptedDataReadTest, AppliesEncryptedDeletionVector) {
  auto file = WriteEncryptedParquet(R"([[1], [2], [3]])");
  auto dv = WriteEncryptedDV(file->file_path, {0, 2});
  EXPECT_THAT(ReadIds(file, {dv}), HasValue(::testing::Eq(std::vector<int32_t>{2})));
}

}  // namespace iceberg
