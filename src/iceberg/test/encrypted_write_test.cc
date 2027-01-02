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

/// Writing encrypted tables.

#include <filesystem>
#include <fstream>
#include <iterator>
#include <memory>
#include <string>
#include <vector>

#include <arrow/array.h>
#include <arrow/c/bridge.h>
#include <arrow/json/from_string.h>
#include <arrow/table.h>
#include <arrow/util/secure_string.h>
#include <gtest/gtest.h>
#include <parquet/arrow/reader.h>
#include <parquet/encryption/encryption.h>
#include <parquet/file_reader.h>
#include <parquet/properties.h>

#include "iceberg/arrow/arrow_io_internal.h"
#include "iceberg/arrow/arrow_register.h"
#include "iceberg/avro/avro_register.h"
#include "iceberg/catalog/memory/in_memory_catalog.h"
#include "iceberg/data/data_writer.h"
#include "iceberg/data/position_delete_writer.h"
#include "iceberg/deletes/dv_writer.h"
#include "iceberg/encryption/encrypting_file_io.h"
#include "iceberg/encryption/encrypting_file_io_internal.h"
#include "iceberg/encryption/encryption_manager.h"
#include "iceberg/encryption/in_memory_kms.h"
#include "iceberg/encryption/standard_encryption_manager.h"
#include "iceberg/encryption/standard_key_metadata.h"
#include "iceberg/inheritable_metadata.h"
#include "iceberg/manifest/manifest_entry.h"
#include "iceberg/manifest/manifest_list.h"
#include "iceberg/manifest/manifest_reader.h"
#include "iceberg/parquet/parquet_register.h"
#include "iceberg/partition_spec.h"
#include "iceberg/schema.h"
#include "iceberg/schema_internal.h"
#include "iceberg/snapshot.h"
#include "iceberg/sort_order.h"
#include "iceberg/table.h"
#include "iceberg/table_properties.h"
#include "iceberg/test/matchers.h"
#include "iceberg/test/temp_file_test_base.h"
#include "iceberg/type.h"
#include "iceberg/update/fast_append.h"

namespace iceberg {

namespace {

std::string ReadBytes(const std::string& path) {
  std::ifstream in(path, std::ios::binary);
  return {std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>()};
}

}  // namespace

class EncryptedWriteTest : public TempFileTestBase {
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

  std::shared_ptr<DataFile> WriteData(FileFormatType format, const std::string& json) {
    auto suffix = format == FileFormatType::kParquet ? ".parquet" : ".avro";
    auto writer = DataWriter::Make({.path = CreateNewTempFilePathWithSuffix(suffix),
                                    .schema = schema_,
                                    .spec = PartitionSpec::Unpartitioned(),
                                    .format = format,
                                    .io = io_});
    EXPECT_THAT(writer, IsOk());
    auto array = ::arrow::json::ArrayFromJSONString(
                     ::arrow::struct_(ArrowSchema()->fields()), json)
                     .ValueOrDie();
    ::ArrowArray c_array;
    EXPECT_TRUE(::arrow::ExportArray(*array, &c_array).ok());
    EXPECT_THAT(writer.value()->Write(&c_array), IsOk());
    EXPECT_THAT(writer.value()->Close(), IsOk());
    auto result = writer.value()->Metadata();
    EXPECT_THAT(result, IsOk());
    return result.value().data_files.front();
  }

  // Decrypts an AES GCM stream file through the FileIO that readers use.
  Result<std::string> Decrypt(const DataFile& file) {
    ICEBERG_ASSIGN_OR_RAISE(
        auto file_io,
        internal::FileIOForFile(io_, file.file_path,
                                std::span<const uint8_t>(file.key_metadata)));
    return file_io->ReadFile(file.file_path, std::nullopt);
  }

  // Checks that the key metadata of a written file records its stored length.
  void ExpectStoredLength(const DataFile& file) {
    ICEBERG_UNWRAP_OR_FAIL(auto key_metadata,
                           StandardKeyMetadata::Parse(file.key_metadata));
    auto stored = static_cast<int64_t>(std::filesystem::file_size(file.file_path));
    EXPECT_EQ(file.file_size_in_bytes, stored);
    ICEBERG_UNWRAP_OR_FAIL(auto file_length, key_metadata.file_length());
    EXPECT_EQ(file_length, stored);
  }

  std::shared_ptr<FileIO> plain_io_;
  std::shared_ptr<EncryptingFileIO> io_;
  std::shared_ptr<Schema> schema_;
};

TEST_F(EncryptedWriteTest, WritesParquetWithModularEncryption) {
  auto file = WriteData(FileFormatType::kParquet, R"([[1], [2], [3]])");
  ASSERT_FALSE(file->key_metadata.empty());
  ExpectStoredLength(*file);

  // An encrypted footer, and the AAD prefix is not stored in the file.
  auto bytes = ReadBytes(file->file_path);
  EXPECT_EQ(bytes.substr(bytes.size() - 4), "PARE");

  ICEBERG_UNWRAP_OR_FAIL(auto key_metadata,
                         StandardKeyMetadata::Parse(file->key_metadata));
  auto key = key_metadata.encryption_key();
  auto aad_prefix = key_metadata.aad_prefix();
  ASSERT_TRUE(aad_prefix.has_value());
  ::parquet::FileDecryptionProperties::Builder decryption;
  decryption.footer_key(::arrow::util::SecureString(std::string(key.begin(), key.end())));
  decryption.aad_prefix(std::string(aad_prefix->begin(), aad_prefix->end()));
  auto reader_properties = ::parquet::default_reader_properties();
  reader_properties.file_decryption_properties(decryption.build());
  auto parquet_reader =
      ::parquet::ParquetFileReader::OpenFile(file->file_path, false, reader_properties);
  auto reader = ::parquet::arrow::FileReader::Make(::arrow::default_memory_pool(),
                                                   std::move(parquet_reader));
  ASSERT_TRUE(reader.ok());
  auto table = reader.ValueOrDie()->ReadTable();
  ASSERT_TRUE(table.ok());
  EXPECT_EQ(table.ValueOrDie()->num_rows(), 3);
}

TEST_F(EncryptedWriteTest, WritesAvroAsAesGcmStream) {
  auto file = WriteData(FileFormatType::kAvro, R"([[4], [5]])");
  ASSERT_FALSE(file->key_metadata.empty());
  ExpectStoredLength(*file);
  EXPECT_EQ(ReadBytes(file->file_path).substr(0, 4), "AGS1");
  ICEBERG_UNWRAP_OR_FAIL(auto plaintext, Decrypt(*file));
  EXPECT_EQ(plaintext.substr(0, 4), std::string("Obj\x01", 4));
}

TEST_F(EncryptedWriteTest, WritesEncryptedPositionDeletes) {
  auto writer =
      PositionDeleteWriter::Make({.path = CreateNewTempFilePathWithSuffix(".avro"),
                                  .schema = schema_,
                                  .spec = PartitionSpec::Unpartitioned(),
                                  .format = FileFormatType::kAvro,
                                  .io = io_});
  ASSERT_THAT(writer, IsOk());
  ASSERT_THAT(writer.value()->WriteDelete("data.parquet", 0), IsOk());
  ASSERT_THAT(writer.value()->Close(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto result, writer.value()->Metadata());
  const auto& file = *result.data_files.front();
  ASSERT_FALSE(file.key_metadata.empty());
  ExpectStoredLength(file);
  ICEBERG_UNWRAP_OR_FAIL(auto plaintext, Decrypt(file));
  EXPECT_EQ(plaintext.substr(0, 4), std::string("Obj\x01", 4));
}

TEST_F(EncryptedWriteTest, WritesEncryptedDeletionVectors) {
  ICEBERG_UNWRAP_OR_FAIL(
      auto writer,
      DVWriter::Make({.path = CreateNewTempFilePathWithSuffix(".puffin"),
                      .io = io_,
                      .load_previous_deletes = [](std::string_view) {
                        return Result<std::optional<PositionDeleteIndex>>(std::nullopt);
                      }}));
  ASSERT_THAT(writer->Delete("data.parquet", 1, PartitionSpec::Unpartitioned(),
                             PartitionValues{}),
              IsOk());
  ASSERT_THAT(writer->Close(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto result, writer->Metadata());
  const auto& dv = *result.data_files.front();
  ASSERT_FALSE(dv.key_metadata.empty());
  ExpectStoredLength(dv);
  ICEBERG_UNWRAP_OR_FAIL(auto plaintext, Decrypt(dv));
  EXPECT_EQ(plaintext.substr(0, 4), "PFA1");
  // The blob offset refers to the plaintext, which AES GCM streams keep.
  ASSERT_TRUE(dv.content_offset.has_value());
  EXPECT_LT(*dv.content_offset, static_cast<int64_t>(plaintext.size()));
}

TEST_F(EncryptedWriteTest, RejectsEncryptedOrcFiles) {
  auto writer = DataWriter::Make({.path = CreateNewTempFilePathWithSuffix(".orc"),
                                  .schema = schema_,
                                  .spec = PartitionSpec::Unpartitioned(),
                                  .format = FileFormatType::kOrc,
                                  .io = io_});
  EXPECT_THAT(writer, IsError(ErrorKind::kNotSupported));
}

TEST_F(EncryptedWriteTest, PlaintextTablesWriteWithoutKeyMetadata) {
  io_ = nullptr;
  auto writer = DataWriter::Make({.path = CreateNewTempFilePathWithSuffix(".parquet"),
                                  .schema = schema_,
                                  .spec = PartitionSpec::Unpartitioned(),
                                  .io = plain_io_});
  ASSERT_THAT(writer, IsOk());
  ASSERT_THAT(writer.value()->Close(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto result, writer.value()->Metadata());
  EXPECT_TRUE(result.data_files.front()->key_metadata.empty());
}

class EncryptedCommitTest : public EncryptedWriteTest {
 protected:
  void SetUp() override {
    EncryptedWriteTest::SetUp();
    warehouse_ = GenerateUniqueTempFilePath();
    std::filesystem::create_directories(warehouse_ + "/t/metadata");
    ICEBERG_UNWRAP_OR_FAIL(catalog_, InMemoryCatalog::Make("test", plain_io_, warehouse_,
                                                           /*properties=*/{}));
    ICEBERG_UNWRAP_OR_FAIL(
        plain_table_,
        catalog_->CreateTable(
            ident_, schema_, PartitionSpec::Unpartitioned(), SortOrder::Unsorted(),
            warehouse_ + "/t",
            {{"format-version", "3"},
             {std::string(TableProperties::kEncryptionTableKey.key()), "keyA"}}));
  }

  void TearDown() override {
    std::filesystem::remove_all(warehouse_);
    EncryptedWriteTest::TearDown();
  }

  // The table as a catalog with a KMS client gives it: with an EncryptingFileIO.
  Result<std::shared_ptr<Table>> EncryptedTable() {
    ICEBERG_ASSIGN_OR_RAISE(auto table, catalog_->LoadTable(ident_));
    return Table::Make(ident_, table->metadata(),
                       std::string(table->metadata_file_location()), io_, catalog_);
  }

  Status Append(const std::shared_ptr<Table>& table, const std::string& path) {
    auto file = std::make_shared<DataFile>(DataFile{
        .content = DataFile::Content::kData,
        .file_path = path,
        .file_format = FileFormatType::kParquet,
        .record_count = 1,
        .file_size_in_bytes = 10,
        .partition_spec_id = PartitionSpec::kInitialSpecId,
    });
    ICEBERG_ASSIGN_OR_RAISE(auto append, table->NewFastAppend());
    append->AppendFile(file);
    return append->Commit();
  }

  Result<std::vector<ManifestFile>> Manifests(const Snapshot& snapshot) {
    ICEBERG_ASSIGN_OR_RAISE(auto reader, ManifestListReader::Make(snapshot, io_));
    return reader->Files();
  }

  Result<std::vector<ManifestEntry>> Entries(const ManifestFile& manifest) {
    ICEBERG_ASSIGN_OR_RAISE(
        auto manifest_io,
        internal::FileIOForFile(io_, manifest.manifest_path,
                                std::span<const uint8_t>(manifest.key_metadata)));
    ICEBERG_ASSIGN_OR_RAISE(auto inheritable, InheritableMetadataFactory::Empty());
    ICEBERG_ASSIGN_OR_RAISE(
        auto reader,
        ManifestReader::Make(manifest.manifest_path, manifest.manifest_length,
                             std::move(manifest_io), schema_,
                             PartitionSpec::Unpartitioned(), std::move(inheritable)));
    return reader->Entries();
  }

  TableIdentifier ident_{.ns = Namespace{}, .name = "t"};
  std::string warehouse_;
  std::shared_ptr<InMemoryCatalog> catalog_;
  std::shared_ptr<Table> plain_table_;
};

TEST_F(EncryptedCommitTest, RejectsWritesWithoutEncryptingFileIO) {
  EXPECT_THAT(Append(plain_table_, warehouse_ + "/t/data/a.parquet"),
              IsError(ErrorKind::kNotSupported));
}

TEST_F(EncryptedCommitTest, RejectsWritesWhenFileIODoesNotEncrypt) {
  ICEBERG_UNWRAP_OR_FAIL(auto plaintext_io,
                         EncryptingFileIO::Combine(
                             plain_io_, std::make_shared<PlaintextEncryptionManager>()));
  auto table = Table::Make(ident_, plain_table_->metadata(),
                           std::string(plain_table_->metadata_file_location()),
                           std::move(plaintext_io), catalog_);
  ASSERT_THAT(table, IsOk());
  EXPECT_THAT(Append(table.value(), warehouse_ + "/t/data/a.parquet"),
              IsError(ErrorKind::kNotSupported));
  ICEBERG_UNWRAP_OR_FAIL(auto reloaded, catalog_->LoadTable(ident_));
  EXPECT_EQ(reloaded->metadata()->current_snapshot_id, kInvalidSnapshotId);
}

TEST_F(EncryptedCommitTest, CommitsEncryptedManifestsAndManifestList) {
  ICEBERG_UNWRAP_OR_FAIL(auto table, EncryptedTable());
  ASSERT_THAT(Append(table, warehouse_ + "/t/data/a.parquet"), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto committed, catalog_->LoadTable(ident_));
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, committed->current_snapshot());
  // The snapshot names the manifest list key, which the key encryption key encrypts.
  ASSERT_TRUE(snapshot->key_id.has_value());
  const auto& keys = committed->metadata()->encryption_keys;
  auto key = std::ranges::find(keys, *snapshot->key_id, &EncryptedKey::key_id);
  ASSERT_NE(key, keys.end());
  ASSERT_TRUE(key->encrypted_by_id.has_value());
  EXPECT_NE(std::ranges::find(keys, *key->encrypted_by_id, &EncryptedKey::key_id),
            keys.end());

  EXPECT_EQ(ReadBytes(snapshot->manifest_list).substr(0, 4), "AGS1");
  ICEBERG_UNWRAP_OR_FAIL(auto manifests, Manifests(*snapshot));
  ASSERT_EQ(manifests.size(), 1);
  const auto& manifest = manifests.front();
  EXPECT_EQ(ReadBytes(manifest.manifest_path).substr(0, 4), "AGS1");
  ICEBERG_UNWRAP_OR_FAIL(auto key_metadata,
                         StandardKeyMetadata::Parse(manifest.key_metadata));
  auto stored = static_cast<int64_t>(std::filesystem::file_size(manifest.manifest_path));
  EXPECT_EQ(manifest.manifest_length, stored);
  ICEBERG_UNWRAP_OR_FAIL(auto file_length, key_metadata.file_length());
  EXPECT_EQ(file_length, stored);

  ICEBERG_UNWRAP_OR_FAIL(auto entries, Entries(manifest));
  ASSERT_EQ(entries.size(), 1);
  EXPECT_EQ(entries.front().data_file->file_path, warehouse_ + "/t/data/a.parquet");
}

TEST_F(EncryptedCommitTest, AppendsToEncryptedSnapshot) {
  ICEBERG_UNWRAP_OR_FAIL(auto table, EncryptedTable());
  ASSERT_THAT(Append(table, warehouse_ + "/t/data/a.parquet"), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(table, EncryptedTable());
  ASSERT_THAT(Append(table, warehouse_ + "/t/data/b.parquet"), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto committed, catalog_->LoadTable(ident_));
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, committed->current_snapshot());
  ICEBERG_UNWRAP_OR_FAIL(auto manifests, Manifests(*snapshot));
  ASSERT_EQ(manifests.size(), 2);
  for (const auto& manifest : manifests) {
    EXPECT_FALSE(manifest.key_metadata.empty());
    ICEBERG_UNWRAP_OR_FAIL(auto entries, Entries(manifest));
    EXPECT_EQ(entries.size(), 1);
  }
  // Both snapshots share one key encryption key, wrapped by the table master key.
  const auto& keys = committed->metadata()->encryption_keys;
  EXPECT_EQ(std::ranges::count(keys, std::optional<std::string>("keyA"),
                               &EncryptedKey::encrypted_by_id),
            1);
  EXPECT_EQ(keys.size(), 3);
}

}  // namespace iceberg
