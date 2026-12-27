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

#include "iceberg/encryption/standard_encryption_manager.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <functional>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>

#include <arrow/buffer.h>
#include <arrow/io/file.h>
#include <arrow/io/interfaces.h>
#include <gtest/gtest.h>

#include "iceberg/arrow/arrow_io_internal.h"
#include "iceberg/arrow/arrow_io_util.h"
#include "iceberg/encryption/aes_gcm_stream.h"
#include "iceberg/encryption/encrypted_file.h"
#include "iceberg/encryption/encrypted_files.h"
#include "iceberg/encryption/encrypting_file_io.h"
#include "iceberg/encryption/encrypting_file_io_internal.h"
#include "iceberg/encryption/encryption_register.h"
#include "iceberg/encryption/encryption_util.h"
#include "iceberg/encryption/in_memory_kms.h"
#include "iceberg/encryption/standard_key_metadata.h"
#include "iceberg/snapshot.h"
#include "iceberg/table_metadata.h"
#include "iceberg/test/matchers.h"
#include "iceberg/test/std_io.h"
#include "iceberg/test/temp_file_test_base.h"
#include "iceberg/test/test_resource.h"

namespace iceberg {

namespace {

// The master key for "keyA" used by the Java fixture under
// test/resources/encryption/table.
const std::vector<uint8_t> kMasterKeyA = {'0', '1', '2', '3', '4', '5', '6', '7',
                                          '8', '9', '0', '1', '2', '3', '4', '5'};

/// Counts calls to the KMS.
class CountingKms : public KeyManagementClient {
 public:
  explicit CountingKms(std::unique_ptr<InMemoryKms> kms) : kms_(std::move(kms)) {}

  Result<std::vector<uint8_t>> WrapKey(std::span<const uint8_t> key,
                                       std::string_view id) override {
    ++wraps;
    ICEBERG_ASSIGN_OR_RAISE(auto wrapped, kms_->WrapKey(key, id));
    if (after_wrap) {
      after_wrap();
    }
    return wrapped;
  }
  Result<std::vector<uint8_t>> UnwrapKey(std::span<const uint8_t> wrapped,
                                         std::string_view id) override {
    ++unwraps;
    return kms_->UnwrapKey(wrapped, id);
  }
  int wraps = 0;
  int unwraps = 0;
  std::function<void()> after_wrap;

 private:
  std::unique_ptr<InMemoryKms> kms_;
};

std::shared_ptr<CountingKms> MakeKms() {
  auto kms = InMemoryKms::Make({{"keyA", kMasterKeyA}});
  EXPECT_THAT(kms, IsOk());
  return std::make_shared<CountingKms>(std::move(kms.value()));
}

}  // namespace

TEST(StandardEncryptionManagerTest, DecryptsJavaManifestListKeys) {
  ICEBERG_UNWRAP_OR_FAIL(
      auto metadata,
      ReadTableMetadataFromResource("encryption/table/metadata/v5.metadata.json"));
  ASSERT_EQ(metadata->snapshots.size(), 4);
  ASSERT_EQ(metadata->encryption_keys.size(), 5);

  auto kms = MakeKms();
  auto table_properties = TableProperties::FromMap({{"encryption.key-id", "keyA"}});
  ICEBERG_UNWRAP_OR_FAIL(auto manager,
                         EncryptionUtil::MakeEncryptionManager(metadata->encryption_keys,
                                                               table_properties, kms));

  auto io = arrow::MakeLocalFileIO();
  constexpr std::string_view kAvroMagic = "Obj\x01";
  for (const auto& snapshot : metadata->snapshots) {
    SCOPED_TRACE(snapshot->manifest_list);
    ASSERT_TRUE(snapshot->key_id.has_value());
    ICEBERG_UNWRAP_OR_FAIL(auto decrypted, EncryptionUtil::DecryptManifestListKeyMetadata(
                                               manager, *snapshot->key_id));
    ICEBERG_UNWRAP_OR_FAIL(auto key_metadata, StandardKeyMetadata::Parse(decrypted));
    EXPECT_EQ(key_metadata.encryption_key().size(), 16);
    const auto aad_prefix = key_metadata.aad_prefix();
    ASSERT_TRUE(aad_prefix.has_value());
    EXPECT_EQ(aad_prefix->size(), 16);
    // The trusted length is the stored (encrypted) size of the manifest list file
    auto name = std::filesystem::path(snapshot->manifest_list).filename().string();
    auto path = GetResourcePath("encryption/table/metadata/" + name);
    ICEBERG_UNWRAP_OR_FAIL(auto raw, io->NewInputFile(path));
    ICEBERG_UNWRAP_OR_FAIL(auto stored_length, raw->Size());
    ICEBERG_UNWRAP_OR_FAIL(auto file_length, key_metadata.file_length());
    EXPECT_EQ(file_length, stored_length);

    ICEBERG_UNWRAP_OR_FAIL(
        auto encrypted, EncryptedFiles::EncryptedInput(
                            std::move(raw), std::make_shared<BaseEncryptionKeyMetadata>(
                                                std::move(decrypted))));
    ICEBERG_UNWRAP_OR_FAIL(auto manifest_list, manager->Decrypt(std::move(encrypted)));
    ICEBERG_UNWRAP_OR_FAIL(auto stream, manifest_list->Open());
    std::string magic(kAvroMagic.size(), '\0');
    ASSERT_THAT(stream->ReadFully(0, std::as_writable_bytes(std::span(magic))), IsOk());
    EXPECT_EQ(magic, kAvroMagic);
  }
  // One key encryption key for all snapshots, unwrapped once
  EXPECT_EQ(kms->unwraps, 1);
}

struct StandardEncryptionManagerTestAccess {
  static void SetTimeShift(StandardEncryptionManager& manager,
                           std::chrono::milliseconds shift) {
    std::lock_guard lock(manager.mutex_);
    manager.test_time_shift_ = shift;
  }

  static void AdvanceCacheAge(StandardEncryptionManager& manager,
                              std::chrono::milliseconds elapsed) {
    std::lock_guard lock(manager.mutex_);
    for (auto& [id, entry] : manager.unwrapped_key_cache_) {
      entry.cached_at -= elapsed;
    }
  }

  static int64_t AdvanceTimeDuringWrap(StandardEncryptionManager& manager,
                                       std::chrono::milliseconds elapsed) {
    // RegisterKeyMetadata holds the mutex while calling WrapKey.
    manager.test_time_shift_ += elapsed;
    return manager.CurrentTimeMillis();
  }
};

TEST(StandardEncryptionManagerTest, RotatesKeyEncryptionKeys) {
  auto kms = MakeKms();
  ICEBERG_UNWRAP_OR_FAIL(auto manager,
                         StandardEncryptionManager::Make({}, "keyA", 16, kms));
  ICEBERG_UNWRAP_OR_FAIL(
      auto key_metadata,
      StandardKeyMetadata::Make(std::vector<uint8_t>(16, 1), std::nullopt, 100));

  ICEBERG_UNWRAP_OR_FAIL(auto first, manager->RegisterKeyMetadata(key_metadata));
  ICEBERG_UNWRAP_OR_FAIL(auto second, manager->RegisterKeyMetadata(key_metadata));
  EXPECT_EQ(second.key_encryption_key.key_id, first.key_encryption_key.key_id);
  EXPECT_NE(second.file_key.key_id, first.file_key.key_id);

  StandardEncryptionManagerTestAccess::SetTimeShift(
      *manager, StandardEncryptionManager::kKekLifespan);
  ICEBERG_UNWRAP_OR_FAIL(auto third, manager->RegisterKeyMetadata(key_metadata));
  EXPECT_NE(third.key_encryption_key.key_id, first.key_encryption_key.key_id);
  EXPECT_EQ(kms->wraps, 2);

  // Manifest lists encrypted with the old key encryption key stay readable
  ICEBERG_UNWRAP_OR_FAIL(auto decrypted,
                         manager->DecryptManifestListKeyMetadata(first.file_key.key_id));
  EXPECT_EQ(decrypted, key_metadata.Serialize());
}

TEST(StandardEncryptionManagerTest, RejectsInvalidKeyTimestamp) {
  auto kms = MakeKms();
  ICEBERG_UNWRAP_OR_FAIL(
      auto key_metadata,
      StandardKeyMetadata::Make(std::vector<uint8_t>(16, 1), std::nullopt, 100));

  const std::vector<std::optional<std::string>> invalid_timestamps = {
      std::nullopt, "", "123x", "9223372036854775808", "-1", "-9223372036854775808"};
  for (const auto& timestamp : invalid_timestamps) {
    SCOPED_TRACE(timestamp.value_or("<missing>"));
    EncryptedKey kek{.key_id = "invalid-kek", .encrypted_by_id = "keyA"};
    if (timestamp.has_value()) {
      kek.properties.emplace(StandardEncryptionManager::kKeyTimestamp, *timestamp);
    }
    ICEBERG_UNWRAP_OR_FAIL(auto manager,
                           StandardEncryptionManager::Make({kek}, "keyA", 16, kms));
    EXPECT_THAT(manager->RegisterKeyMetadata(key_metadata), IsError(ErrorKind::kInvalid));
    EXPECT_EQ(kms->wraps, 0);
    EXPECT_EQ(kms->unwraps, 0);
  }
}

TEST(StandardEncryptionManagerTest, TimestampsKeyAfterWrap) {
  auto kms = MakeKms();
  ICEBERG_UNWRAP_OR_FAIL(auto manager,
                         StandardEncryptionManager::Make({}, "keyA", 16, kms));
  ICEBERG_UNWRAP_OR_FAIL(auto key_metadata,
                         StandardKeyMetadata::Make(std::vector<uint8_t>(16, 1)));
  std::optional<int64_t> wrap_time;
  kms->after_wrap = [&] {
    wrap_time = StandardEncryptionManagerTestAccess::AdvanceTimeDuringWrap(
        *manager, std::chrono::hours{1});
  };

  ICEBERG_UNWRAP_OR_FAIL(auto keys, manager->RegisterKeyMetadata(key_metadata));
  ASSERT_TRUE(wrap_time.has_value());
  const auto& properties = keys.key_encryption_key.properties;
  auto timestamp = properties.find(std::string(StandardEncryptionManager::kKeyTimestamp));
  ASSERT_NE(timestamp, properties.end());
  EXPECT_GE(std::stoll(timestamp->second), *wrap_time);
}

TEST(StandardEncryptionManagerTest, UnwrappedKeyCacheExpires) {
  ICEBERG_UNWRAP_OR_FAIL(
      auto metadata,
      ReadTableMetadataFromResource("encryption/table/metadata/v5.metadata.json"));
  auto kms = MakeKms();
  ICEBERG_UNWRAP_OR_FAIL(auto manager, StandardEncryptionManager::Make(
                                           metadata->encryption_keys, "keyA", 16, kms));
  const auto& key_id = *metadata->snapshots.front()->key_id;
  ASSERT_THAT(manager->DecryptManifestListKeyMetadata(key_id), IsOk());
  EXPECT_EQ(kms->unwraps, 1);

  StandardEncryptionManagerTestAccess::AdvanceCacheAge(*manager,
                                                       std::chrono::minutes{59});
  StandardEncryptionManagerTestAccess::SetTimeShift(*manager, std::chrono::hours{2});
  ASSERT_THAT(manager->DecryptManifestListKeyMetadata(key_id), IsOk());
  EXPECT_EQ(kms->unwraps, 1);

  // The hit at 59 minutes does not extend the original entry's lifetime.
  StandardEncryptionManagerTestAccess::AdvanceCacheAge(*manager, std::chrono::minutes{2});
  StandardEncryptionManagerTestAccess::SetTimeShift(*manager, -std::chrono::hours{2});
  ASSERT_THAT(manager->DecryptManifestListKeyMetadata(key_id), IsOk());
  EXPECT_EQ(kms->unwraps, 2);
}

namespace {

Result<std::string> ReadAll(InputFile& file) {
  ICEBERG_ASSIGN_OR_RAISE(auto size, file.Size());
  ICEBERG_ASSIGN_OR_RAISE(auto stream, file.Open());
  std::string out(size, '\0');
  ICEBERG_RETURN_UNEXPECTED(stream->ReadFully(0, std::as_writable_bytes(std::span(out))));
  return out;
}

/// A NativeEncryptionKeyMetadata that implements nothing beyond the required members.
class MinimalNativeKeyMetadata : public NativeEncryptionKeyMetadata {
 public:
  std::vector<uint8_t> buffer() const override { return {0xf0, 0x01, 0x23}; }
  std::shared_ptr<EncryptionKeyMetadata> Copy() const override {
    return std::make_shared<MinimalNativeKeyMetadata>(*this);
  }
  std::span<const uint8_t> encryption_key() const override { return key_; }
  std::optional<std::span<const uint8_t>> aad_prefix() const override {
    return std::nullopt;
  }

 private:
  std::vector<uint8_t> key_ = std::vector<uint8_t>(16, 1);
};

class StandardEncryptionManagerFileTest : public TempFileTestBase {
 protected:
  void SetUp() override {
    TempFileTestBase::SetUp();
    ICEBERG_UNWRAP_OR_FAIL(manager_,
                           StandardEncryptionManager::Make({}, "keyA", 16, kms_));
  }

  template <typename Manager>
  void CheckBatch(Manager* manager, bool expect_key_metadata) {
    EncryptionManager* base = manager;
    ICEBERG_UNWRAP_OR_FAIL(auto empty_outputs,
                           base->Encrypt(std::vector<std::unique_ptr<OutputFile>>{}));
    EXPECT_TRUE(empty_outputs.empty());
    ICEBERG_UNWRAP_OR_FAIL(
        auto empty_inputs,
        manager->Decrypt(std::vector<std::unique_ptr<EncryptedInputFile>>{}));
    EXPECT_TRUE(empty_inputs.empty());

    std::vector<std::string> paths{CreateNewTempFilePath(), CreateNewTempFilePath()};
    std::vector<std::unique_ptr<OutputFile>> outputs;
    for (const auto& path : paths) {
      ICEBERG_UNWRAP_OR_FAIL(auto output, io_->NewOutputFile(path));
      outputs.push_back(std::move(output));
    }
    ICEBERG_UNWRAP_OR_FAIL(auto encrypted, manager->Encrypt(std::move(outputs)));
    ASSERT_EQ(encrypted.size(), paths.size());

    std::vector<std::unique_ptr<EncryptedInputFile>> inputs;
    for (size_t i = 0; i < paths.size(); ++i) {
      auto& output = encrypted[i]->encrypting_output_file();
      EXPECT_EQ(output.location(), paths[i]);
      ICEBERG_UNWRAP_OR_FAIL(auto stream, output.Create());
      ASSERT_THAT(stream->Write(std::as_bytes(std::span(paths[i]))), IsOk());
      ASSERT_THAT(stream->Close(), IsOk());
      const auto& metadata = encrypted[i]->key_metadata();
      EXPECT_EQ(metadata.has_value(), expect_key_metadata);
      std::shared_ptr<EncryptionKeyMetadata> key;
      if (expect_key_metadata) {
        auto* native = dynamic_cast<const NativeEncryptionKeyMetadata*>(&metadata);
        ASSERT_NE(native, nullptr);
        ICEBERG_UNWRAP_OR_FAIL(auto stored, stream->StoredLength());
        ICEBERG_UNWRAP_OR_FAIL(key, native->CopyWithLength(stored));
      } else {
        key = metadata.Copy();
      }
      ICEBERG_UNWRAP_OR_FAIL(auto input, io_->NewInputFile(paths[i]));
      ICEBERG_UNWRAP_OR_FAIL(auto encrypted_input, EncryptedFiles::EncryptedInput(
                                                       std::move(input), std::move(key)));
      inputs.push_back(std::move(encrypted_input));
    }
    ICEBERG_UNWRAP_OR_FAIL(auto decrypted, base->Decrypt(std::move(inputs)));
    ASSERT_EQ(decrypted.size(), paths.size());
    for (size_t i = 0; i < paths.size(); ++i) {
      EXPECT_THAT(ReadAll(*decrypted[i]), HasValue(::testing::Eq(paths[i])));
    }
  }

  std::unique_ptr<FileIO> io_ = arrow::MakeLocalFileIO();
  std::shared_ptr<CountingKms> kms_ = MakeKms();
  std::shared_ptr<StandardEncryptionManager> manager_;
};

}  // namespace

TEST_F(StandardEncryptionManagerFileTest, BatchOverloadsReachableFromConcreteAndBase) {
  PlaintextEncryptionManager plaintext;
  CheckBatch(&plaintext, false);
  CheckBatch(manager_.get(), true);
}

TEST_F(StandardEncryptionManagerFileTest, ReadsStreamWithRegisteredManifestListKeys) {
  auto path = CreateNewTempFilePath();
  const std::string plain = "manifest list";
  ICEBERG_UNWRAP_OR_FAIL(auto output, io_->NewOutputFile(path));
  ICEBERG_UNWRAP_OR_FAIL(auto encrypted, manager_->Encrypt(std::move(output)));
  auto* native = dynamic_cast<NativeEncryptionOutputFile*>(encrypted.get());
  ASSERT_NE(native, nullptr);

  const auto& key_metadata = native->key_metadata();
  const auto aad_prefix = key_metadata.aad_prefix();
  ASSERT_TRUE(aad_prefix.has_value());
  EXPECT_EQ(aad_prefix->size(), 16u);
  ICEBERG_UNWRAP_OR_FAIL(auto initial_length, key_metadata.file_length());
  EXPECT_FALSE(initial_length.has_value());

  EXPECT_EQ(native->location(), path);
  ICEBERG_UNWRAP_OR_FAIL(auto stream, native->CreateOrOverwrite());
  ASSERT_THAT(stream->Write(std::as_bytes(std::span(plain))), IsOk());
  ASSERT_THAT(stream->Close(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto stored, stream->StoredLength());
  EXPECT_GT(stored, static_cast<int64_t>(plain.size()));
  EXPECT_EQ(stored, static_cast<int64_t>(std::filesystem::file_size(path)));

  // Reading a valid AGS1 file still requires its length in trusted key metadata.
  ICEBERG_UNWRAP_OR_FAIL(auto raw_without_length, io_->NewInputFile(path));
  ICEBERG_UNWRAP_OR_FAIL(
      auto input_without_length,
      EncryptedFiles::EncryptedInput(std::move(raw_without_length), key_metadata.Copy()));
  ICEBERG_UNWRAP_OR_FAIL(auto without_length,
                         manager_->Decrypt(std::move(input_without_length)));
  EXPECT_THAT(without_length->Size(), IsError(ErrorKind::kInvalid));
  EXPECT_THAT(without_length->Open(), IsError(ErrorKind::kInvalid));

  ICEBERG_UNWRAP_OR_FAIL(auto with_length, key_metadata.CopyWithLength(stored));
  EXPECT_TRUE(
      std::ranges::equal(with_length->encryption_key(), key_metadata.encryption_key()));
  const auto copied_aad_prefix = with_length->aad_prefix();
  ASSERT_TRUE(copied_aad_prefix.has_value());
  EXPECT_TRUE(std::ranges::equal(*copied_aad_prefix, *aad_prefix));
  ICEBERG_UNWRAP_OR_FAIL(auto copied_length, with_length->file_length());
  EXPECT_EQ(copied_length, stored);
  ICEBERG_UNWRAP_OR_FAIL(auto original_length, key_metadata.file_length());
  EXPECT_FALSE(original_length.has_value());

  ICEBERG_UNWRAP_OR_FAIL(auto keys, manager_->RegisterKeyMetadata(*with_length));
  EXPECT_EQ(keys.key_encryption_key.encrypted_by_id, "keyA");
  EXPECT_TRUE(keys.key_encryption_key.properties.contains("KEY_TIMESTAMP"));
  EXPECT_EQ(keys.file_key.encrypted_by_id, keys.key_encryption_key.key_id);
  EXPECT_EQ(kms_->wraps, 1);
  EXPECT_EQ(manager_->encryption_keys().size(), 2u);
  ICEBERG_UNWRAP_OR_FAIL(
      auto reader, StandardEncryptionManager::Make(
                       {keys.key_encryption_key, keys.file_key}, "keyA", 16, MakeKms()));
  EXPECT_THAT(reader->DecryptManifestListKeyMetadata(keys.key_encryption_key.key_id),
              IsError(ErrorKind::kInvalid));
  EXPECT_THAT(reader->DecryptManifestListKeyMetadata("missing"),
              IsError(ErrorKind::kInvalid));
  ICEBERG_UNWRAP_OR_FAIL(auto serialized, EncryptionUtil::DecryptManifestListKeyMetadata(
                                              reader, keys.file_key.key_id));
  EXPECT_EQ(serialized, with_length->buffer());
  ICEBERG_UNWRAP_OR_FAIL(auto raw, io_->NewInputFile(path));
  ICEBERG_UNWRAP_OR_FAIL(auto input,
                         EncryptedFiles::EncryptedInput(
                             std::move(raw), std::make_shared<BaseEncryptionKeyMetadata>(
                                                 std::move(serialized))));
  ICEBERG_UNWRAP_OR_FAIL(auto decrypted, reader->Decrypt(std::move(input)));
  ICEBERG_UNWRAP_OR_FAIL(auto size, decrypted->Size());
  ASSERT_EQ(size, static_cast<int64_t>(plain.size()));
  ICEBERG_UNWRAP_OR_FAIL(auto read_stream, decrypted->Open());
  auto* native_input = dynamic_cast<NativeEncryptionInputFile*>(decrypted.get());
  ASSERT_NE(native_input, nullptr);
  auto detached = std::move(*native_input).DetachInputFile();
  ASSERT_NE(detached, nullptr);
  decrypted.reset();
  detached.reset();

  std::string bytes(plain.size(), '\0');
  ASSERT_THAT(read_stream->ReadFully(0, std::as_writable_bytes(std::span(bytes))),
              IsOk());
  EXPECT_EQ(bytes, plain);
}

TEST_F(StandardEncryptionManagerFileTest, NativeFilesExposeRawBytesWithoutFileLength) {
  const std::string raw = "native format bytes";
  auto path = CreateNewTempFilePath();
  ICEBERG_UNWRAP_OR_FAIL(auto output, io_->NewOutputFile(path));
  ICEBERG_UNWRAP_OR_FAIL(auto encrypted, manager_->Encrypt(std::move(output)));
  auto* native_output = dynamic_cast<NativeEncryptionOutputFile*>(encrypted.get());
  ASSERT_NE(native_output, nullptr);
  ICEBERG_UNWRAP_OR_FAIL(auto stream, native_output->plain_output_file().Create());
  ASSERT_THAT(stream->Write(std::as_bytes(std::span(raw))), IsOk());
  ASSERT_THAT(stream->Close(), IsOk());

  const auto& metadata = native_output->key_metadata();
  const auto aad_prefix = metadata.aad_prefix();
  ASSERT_TRUE(aad_prefix.has_value());
  std::vector<std::shared_ptr<EncryptionKeyMetadata>> variants = {
      metadata.Copy(), std::make_shared<BaseEncryptionKeyMetadata>(metadata.buffer())};
  for (const auto& key_metadata : variants) {
    ICEBERG_UNWRAP_OR_FAIL(auto input, io_->NewInputFile(path));
    auto* raw_handle = input.get();
    ICEBERG_UNWRAP_OR_FAIL(auto encrypted_input, EncryptedFiles::EncryptedInput(
                                                     std::move(input), key_metadata));
    auto* wrapper = encrypted_input.get();
    EXPECT_EQ(EncryptedInputFile::AsNative(encrypted_input), nullptr);
    ASSERT_EQ(encrypted_input.get(), wrapper);
    ICEBERG_UNWRAP_OR_FAIL(auto decrypted, manager_->Decrypt(std::move(encrypted_input)));
    auto* native = dynamic_cast<NativeEncryptionInputFile*>(decrypted.get());
    ASSERT_NE(native, nullptr);
    EXPECT_TRUE(std::ranges::equal(native->key_metadata().encryption_key(),
                                   metadata.encryption_key()));
    const auto actual_aad_prefix = native->key_metadata().aad_prefix();
    ASSERT_TRUE(actual_aad_prefix.has_value());
    EXPECT_TRUE(std::ranges::equal(*actual_aad_prefix, *aad_prefix));
    decrypted.release();
    ICEBERG_UNWRAP_OR_FAIL(
        auto second, manager_->Decrypt(std::unique_ptr<EncryptedInputFile>(native)));
    ASSERT_EQ(dynamic_cast<NativeEncryptionInputFile*>(second.get()), native);

    auto detached = std::move(*native).DetachInputFile();
    ASSERT_EQ(detached.get(), raw_handle);
    EXPECT_EQ(std::move(*native).DetachInputFile(), nullptr);
    second.reset();
    EXPECT_THAT(ReadAll(*detached), HasValue(::testing::Eq(raw)));
  }
}

TEST(StandardEncryptionManagerTest, RegistersOpaqueNativeMetadataWithoutFileLength) {
  MinimalNativeKeyMetadata metadata;
  EXPECT_THAT(metadata.file_length(), IsError(ErrorKind::kNotSupported));
  EXPECT_THAT(metadata.CopyWithLength(1), IsError(ErrorKind::kNotSupported));
  ICEBERG_UNWRAP_OR_FAIL(auto manager,
                         StandardEncryptionManager::Make({}, "keyA", 16, MakeKms()));
  ICEBERG_UNWRAP_OR_FAIL(auto keys, manager->RegisterKeyMetadata(metadata));
  EXPECT_THAT(manager->DecryptManifestListKeyMetadata(keys.file_key.key_id),
              HasValue(::testing::Eq(metadata.buffer())));
}

TEST_F(StandardEncryptionManagerFileTest, EncryptingFileIOWritesAndReadsAesGcmStreams) {
  ICEBERG_UNWRAP_OR_FAIL(auto io, EncryptingFileIO::Combine(std::move(io_), manager_));

  auto path = CreateNewTempFilePath();
  constexpr size_t kBlock = AesGcmStream::kPlainBlockSize;
  std::string content(kBlock + 2, 'x');
  content.replace(kBlock - 2, 4, "abcd");
  ICEBERG_UNWRAP_OR_FAIL(auto encrypted, io->NewEncryptingOutputFile(path));
  ICEBERG_UNWRAP_OR_FAIL(auto stream, encrypted->encrypting_output_file().Create());
  ASSERT_THAT(stream->Write(std::as_bytes(std::span(content))), IsOk());
  ASSERT_THAT(stream->Close(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto stored, stream->StoredLength());
  EXPECT_EQ(stored, static_cast<int64_t>(std::filesystem::file_size(path)));

  // Reading needs the stored length in the key metadata
  auto* native =
      dynamic_cast<const NativeEncryptionKeyMetadata*>(&encrypted->key_metadata());
  ASSERT_NE(native, nullptr);
  ICEBERG_UNWRAP_OR_FAIL(auto with_length, native->CopyWithLength(stored));
  ICEBERG_UNWRAP_OR_FAIL(auto read_view,
                         internal::FileIOForFile(io, path, with_length->buffer()));
  ICEBERG_UNWRAP_OR_FAIL(auto read, read_view->ReadFile(path, std::nullopt));
  EXPECT_EQ(read, content);

  // Through the Arrow adapter used by the Avro and Parquet readers
  ICEBERG_UNWRAP_OR_FAIL(auto arrow_file,
                         arrow::OpenArrowInputStream(read_view, path, stored));
  EXPECT_EQ(arrow_file->GetSize().ValueOrDie(), static_cast<int64_t>(content.size()));
  auto buffer = arrow_file->ReadAt(kBlock - 2, 4).ValueOrDie();
  EXPECT_EQ(buffer->ToString(), "abcd");

  // Plain files of an encrypted table go straight to the Arrow file system
  auto plain_path = CreateNewTempFilePath();
  ICEBERG_UNWRAP_OR_FAIL(auto output, arrow::OpenArrowOutputStream(io, plain_path));
  EXPECT_NE(std::dynamic_pointer_cast<::arrow::io::FileOutputStream>(output), nullptr);
  ASSERT_TRUE(output->Write("plain", 5).ok());
  ASSERT_TRUE(output->Close().ok());
  ICEBERG_UNWRAP_OR_FAIL(auto plain_file,
                         arrow::OpenArrowInputStream(io, plain_path, std::nullopt));
  EXPECT_NE(std::dynamic_pointer_cast<::arrow::io::ReadableFile>(plain_file), nullptr);
  EXPECT_EQ(plain_file->GetSize().ValueOrDie(), 5);
}

/// Reads only the first `length` bytes when given a length, as a ranged S3 GetObject
/// does.
class SizeHintFileIO : public test::StdFileIO {
 public:
  using test::StdFileIO::NewInputFile;
  std::optional<size_t> hint;

  Result<std::unique_ptr<InputFile>> NewInputFile(std::string file_location,
                                                  size_t length) override {
    hint = length;
    ICEBERG_ASSIGN_OR_RAISE(auto content, ReadFile(file_location, std::nullopt));
    content.resize(std::min(content.size(), length));
    return std::make_unique<BytesInputFile>(std::move(file_location), std::move(content));
  }

 private:
  class BytesStream : public SeekableInputStream {
   public:
    explicit BytesStream(std::string content) : content_(std::move(content)) {}
    Result<int64_t> Position() const override { return position_; }
    Status Seek(int64_t position) override {
      position_ = position;
      return {};
    }
    Result<int64_t> Read(std::span<std::byte> out) override {
      auto n = std::min<int64_t>(static_cast<int64_t>(out.size()),
                                 static_cast<int64_t>(content_.size()) - position_);
      n = std::max<int64_t>(n, 0);
      std::memcpy(out.data(), content_.data() + position_, static_cast<size_t>(n));
      position_ += n;
      return n;
    }
    Status ReadFully(int64_t position, std::span<std::byte> out) override {
      if (position < 0 || std::cmp_greater(position + static_cast<int64_t>(out.size()),
                                           content_.size())) {
        return IOError("Read past end of {}-byte object", content_.size());
      }
      std::memcpy(out.data(), content_.data() + position, out.size());
      return {};
    }
    Status Close() override { return {}; }

   private:
    std::string content_;
    int64_t position_ = 0;
  };

  class BytesInputFile : public InputFile {
   public:
    BytesInputFile(std::string location, std::string content)
        : location_(std::move(location)), content_(std::move(content)) {}
    std::string_view location() const override { return location_; }
    Result<int64_t> Size() const override {
      return static_cast<int64_t>(content_.size());
    }
    Result<std::unique_ptr<SeekableInputStream>> Open() override {
      return std::make_unique<BytesStream>(content_);
    }

   private:
    std::string location_;
    std::string content_;
  };
};

TEST_F(StandardEncryptionManagerFileTest, EncryptingFileIOReadsPrefixWithSizeHintIO) {
  auto raw = std::make_shared<SizeHintFileIO>();
  ICEBERG_UNWRAP_OR_FAIL(auto io, EncryptingFileIO::Combine(raw, manager_));
  auto path = CreateNewTempFilePath();
  ICEBERG_UNWRAP_OR_FAIL(auto encrypted, io->NewEncryptingOutputFile(path));
  ICEBERG_UNWRAP_OR_FAIL(auto stream, encrypted->encrypting_output_file().Create());
  ASSERT_THAT(stream->Write(std::as_bytes(std::span(std::string_view("hello")))), IsOk());
  ASSERT_THAT(stream->Close(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto stored, stream->StoredLength());
  auto* native =
      dynamic_cast<const NativeEncryptionKeyMetadata*>(&encrypted->key_metadata());
  ASSERT_NE(native, nullptr);
  ICEBERG_UNWRAP_OR_FAIL(auto with_length, native->CopyWithLength(stored));

  ICEBERG_UNWRAP_OR_FAIL(auto view,
                         internal::FileIOForFile(io, path, with_length->buffer()));
  EXPECT_THAT(view->ReadFile(path, 1), HasValue(::testing::Eq("h")));
  EXPECT_THAT(view->ReadFile(path, 5), HasValue(::testing::Eq("hello")));
  EXPECT_THAT(view->ReadFile(path, 6), IsError(ErrorKind::kInvalidArgument));
  EXPECT_FALSE(raw->hint.has_value());

  ASSERT_THAT(arrow::OpenArrowInputStream(view, path, stored), IsOk());
  EXPECT_EQ(raw->hint, static_cast<size_t>(stored));
}

class EncryptionUtilTest : public ::testing::Test {
 protected:
  void TearDown() override {
    EncryptionManagerRegistry::Register({});
    encryption::RegisterAll();
  }
};

TEST_F(EncryptionUtilTest, SelectsManagerByTableKeyId) {
  auto kms = MakeKms();
  auto custom = std::make_shared<PlaintextEncryptionManager>();
  int factory_calls = 0;
  encryption::RegisterAll();
  EncryptionManagerRegistry::Register([&](const std::vector<EncryptedKey>&,
                                          const TableProperties&,
                                          std::shared_ptr<KeyManagementClient> kms_client)
                                          -> Result<std::shared_ptr<EncryptionManager>> {
    ++factory_calls;
    EXPECT_EQ(kms_client, kms);
    return custom;
  });
  encryption::RegisterAll();
  auto properties = TableProperties::FromMap({{"encryption.data-key-length", "unused"}});
  EXPECT_THAT(EncryptionUtil::MakeEncryptionManager({}, properties, nullptr),
              IsError(ErrorKind::kInvalidArgument));
  ICEBERG_UNWRAP_OR_FAIL(auto plaintext,
                         EncryptionUtil::MakeEncryptionManager({}, properties, kms));
  EXPECT_NE(dynamic_cast<PlaintextEncryptionManager*>(plaintext.get()), nullptr);
  EXPECT_NE(plaintext, custom);

  properties.mutable_configs()["encryption.key-id"] = "";
  EXPECT_THAT(EncryptionUtil::MakeEncryptionManager({}, properties, kms),
              IsError(ErrorKind::kInvalidArgument));
  properties.mutable_configs()["encryption.key-id"] = "custom-key";
  EXPECT_THAT(EncryptionUtil::MakeEncryptionManager({}, properties, nullptr),
              IsError(ErrorKind::kInvalidArgument));
  EXPECT_EQ(factory_calls, 0);
  ICEBERG_UNWRAP_OR_FAIL(auto selected,
                         EncryptionUtil::MakeEncryptionManager({}, properties, kms));
  EXPECT_EQ(selected, custom);
  EXPECT_EQ(factory_calls, 1);
}

TEST(StandardEncryptionManagerTest, FactoryUsesTableProperties) {
  EncryptionManagerRegistry::Register({});
  encryption::RegisterAll();
  EXPECT_TRUE(encryption::IsEncryptionAvailable());
  auto io = arrow::MakeLocalFileIO();
  auto properties = TableProperties::FromMap({{"encryption.key-id", "keyA"}});
  const auto& dek_length = TableProperties::kEncryptionDekLength.key();
  constexpr std::array<std::pair<const char*, size_t>, 4> lengths = {
      {{nullptr, 16}, {"16", 16}, {"24", 24}, {"32", 32}}};
  for (const auto& [configured, expected] : lengths) {
    if (configured) {
      properties.mutable_configs()[dek_length] = configured;
    }
    ICEBERG_UNWRAP_OR_FAIL(
        auto manager, EncryptionUtil::MakeEncryptionManager({}, properties, MakeKms()));
    ICEBERG_UNWRAP_OR_FAIL(auto output, io->NewOutputFile("data-file.parquet"));
    ICEBERG_UNWRAP_OR_FAIL(auto encrypted, manager->Encrypt(std::move(output)));
    auto* metadata =
        dynamic_cast<const NativeEncryptionKeyMetadata*>(&encrypted->key_metadata());
    ASSERT_NE(metadata, nullptr);
    EXPECT_EQ(metadata->encryption_key().size(), expected);
  }

  for (const auto* invalid : {"20", "invalid", "16x"}) {
    properties.mutable_configs()[dek_length] = invalid;
    EXPECT_THAT(EncryptionUtil::MakeEncryptionManager({}, properties, MakeKms()),
                IsError(ErrorKind::kInvalidArgument));
  }
}

}  // namespace iceberg
