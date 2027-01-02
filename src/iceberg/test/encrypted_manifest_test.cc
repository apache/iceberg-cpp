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

/// Reading manifests that are written as AES GCM streams.

#include <memory>
#include <string>
#include <vector>

#include <gtest/gtest.h>

#include "iceberg/avro/avro_register.h"
#include "iceberg/encryption/encrypted_file.h"
#include "iceberg/encryption/encrypting_file_io.h"
#include "iceberg/encryption/in_memory_kms.h"
#include "iceberg/encryption/standard_encryption_manager.h"
#include "iceberg/manifest/manifest_entry.h"
#include "iceberg/manifest/manifest_list.h"
#include "iceberg/manifest/manifest_reader.h"
#include "iceberg/manifest/manifest_util_internal.h"
#include "iceberg/manifest/manifest_writer.h"
#include "iceberg/partition_spec.h"
#include "iceberg/schema.h"
#include "iceberg/test/matchers.h"
#include "iceberg/test/std_io.h"
#include "iceberg/test/temp_file_test_base.h"
#include "iceberg/type.h"

namespace iceberg {

class EncryptedManifestTest : public TempFileTestBase {
 protected:
  static void SetUpTestSuite() { avro::RegisterAll(); }

  void SetUp() override {
    TempFileTestBase::SetUp();
    plain_io_ = std::make_shared<test::StdFileIO>();
    ICEBERG_UNWRAP_OR_FAIL(auto kms,
                           InMemoryKms::Make({{"keyA", std::vector<uint8_t>(16, 'k')}}));
    ICEBERG_UNWRAP_OR_FAIL(
        auto manager, StandardEncryptionManager::Make({}, "keyA", 16, std::move(kms)));
    ICEBERG_UNWRAP_OR_FAIL(io_, EncryptingFileIO::Combine(plain_io_, std::move(manager)));
    schema_ = std::make_shared<Schema>(std::vector<SchemaField>{
        SchemaField::MakeRequired(/*field_id=*/1, "id", int32())});
    spec_ = PartitionSpec::Unpartitioned();
  }

  // Writes a plaintext manifest with two data files, then returns it re-encrypted as
  // an AES GCM stream, as the manifest list of an encrypted table records it.
  ManifestFile WriteEncryptedManifest() {
    auto plain_path = CreateNewTempFilePath();
    auto writer_result = ManifestWriter::MakeWriter(
        /*format_version=*/2, /*snapshot_id=*/1, plain_path, plain_io_, spec_, schema_,
        ManifestContent::kData);
    EXPECT_THAT(writer_result, IsOk());
    auto writer = std::move(writer_result.value());
    for (const auto* path : {"/data/a.parquet", "/data/b.parquet"}) {
      EXPECT_THAT(writer->WriteAddedEntry(std::make_unique<DataFile>(
                      DataFile{.file_path = path,
                               .file_format = FileFormatType::kParquet,
                               .record_count = 1,
                               .file_size_in_bytes = 10})),
                  IsOk());
    }
    EXPECT_THAT(writer->Close(), IsOk());
    auto manifest_result = writer->ToManifestFile();
    EXPECT_THAT(manifest_result, IsOk());
    ManifestFile manifest = std::move(manifest_result.value());

    auto content = plain_io_->ReadFile(plain_path, std::nullopt);
    EXPECT_THAT(content, IsOk());
    manifest.manifest_path = CreateNewTempFilePath();
    auto encrypted = io_->NewEncryptingOutputFile(manifest.manifest_path);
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
    manifest.manifest_length = stored.value();
    manifest.key_metadata = with_length.value()->buffer();
    return manifest;
  }

  static std::vector<std::string> FilePaths(const std::vector<ManifestEntry>& entries) {
    std::vector<std::string> paths;
    for (const auto& entry : entries) {
      paths.push_back(entry.data_file->file_path);
    }
    return paths;
  }

  std::shared_ptr<FileIO> plain_io_;
  std::shared_ptr<EncryptingFileIO> io_;
  std::shared_ptr<Schema> schema_;
  std::shared_ptr<PartitionSpec> spec_;
};

TEST_F(EncryptedManifestTest, ReadsEntries) {
  auto manifest = WriteEncryptedManifest();
  ICEBERG_UNWRAP_OR_FAIL(auto reader,
                         ManifestReader::Make(manifest, io_, schema_, spec_));
  ICEBERG_UNWRAP_OR_FAIL(auto entries, reader->Entries());
  EXPECT_EQ(FilePaths(entries),
            (std::vector<std::string>{"/data/a.parquet", "/data/b.parquet"}));
}

TEST_F(EncryptedManifestTest, ReadsFormatVersion) {
  auto manifest = WriteEncryptedManifest();
  EXPECT_THAT(ReadManifestFormatVersion(manifest, io_), HasValue(::testing::Eq(2)));
}

TEST_F(EncryptedManifestTest, CopiesAppendManifest) {
  auto manifest = WriteEncryptedManifest();
  // The copy is written through the plain FileIO until encrypted writes are supported.
  ICEBERG_UNWRAP_OR_FAIL(auto copy,
                         CopyAppendManifest(manifest, io_, schema_, spec_,
                                            /*snapshot_id=*/2, CreateNewTempFilePath(),
                                            /*format_version=*/2));
  ICEBERG_UNWRAP_OR_FAIL(auto reader, ManifestReader::Make(copy, io_, schema_, spec_));
  ICEBERG_UNWRAP_OR_FAIL(auto entries, reader->Entries());
  EXPECT_EQ(FilePaths(entries),
            (std::vector<std::string>{"/data/a.parquet", "/data/b.parquet"}));
}

TEST_F(EncryptedManifestTest, RequiresEncryptingFileIO) {
  auto manifest = WriteEncryptedManifest();
  EXPECT_THAT(ManifestReader::Make(manifest, plain_io_, schema_, spec_),
              IsError(ErrorKind::kNotSupported));
}

}  // namespace iceberg
