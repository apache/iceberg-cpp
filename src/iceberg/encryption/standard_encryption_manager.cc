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

#include <array>
#include <charconv>
#include <utility>

#include "iceberg/encryption/aes_gcm_internal.h"
#include "iceberg/encryption/aes_gcm_stream.h"
#include "iceberg/encryption/encrypted_file.h"
#include "iceberg/encryption/encryption_manager_internal.h"
#include "iceberg/encryption/key_management_client.h"
#include "iceberg/encryption/standard_key_metadata.h"
#include "iceberg/table_properties.h"
#include "iceberg/util/base64.h"
#include "iceberg/util/macros.h"
#include "iceberg/util/string_util.h"

namespace iceberg {

namespace {

using encryption::AesGcmCipher;
using encryption::SecureRandomBytes;

std::span<const uint8_t> AsBytes(std::string_view s) {
  return {reinterpret_cast<const uint8_t*>(s.data()), s.size()};
}

std::string ToString(std::span<const uint8_t> bytes) {
  return {reinterpret_cast<const char*>(bytes.data()), bytes.size()};
}

Result<std::string> GenerateKeyId() {
  std::array<uint8_t, 16> id{};
  ICEBERG_RETURN_UNEXPECTED(SecureRandomBytes(id));
  return Base64::Encode(ToString(id));
}

Result<int64_t> ParseTimestamp(const EncryptedKey& key) {
  auto it = key.properties.find(std::string(StandardEncryptionManager::kKeyTimestamp));
  if (it == key.properties.end()) {
    return Invalid("Key encryption key {} must be timestamped", key.key_id);
  }
  int64_t value = 0;
  const auto& str = it->second;
  auto [ptr, ec] = std::from_chars(str.data(), str.data() + str.size(), value);
  if (ec != std::errc{} || ptr != str.data() + str.size() || value < 0) {
    return Invalid("Invalid KEY_TIMESTAMP for key encryption key {}", key.key_id);
  }
  return value;
}

class StandardDecryptedInputFile : public NativeEncryptionInputFile {
 public:
  StandardDecryptedInputFile(std::unique_ptr<InputFile> encrypted_input_file,
                             StandardKeyMetadata key_metadata)
      : encrypted_input_file_(std::move(encrypted_input_file)),
        key_metadata_(std::move(key_metadata)) {}

  std::unique_ptr<InputFile> DetachInputFile() && override {
    return std::move(encrypted_input_file_);
  }

  const NativeEncryptionKeyMetadata& key_metadata() const override {
    return key_metadata_;
  }

  std::string_view location() const override {
    return encrypted_input_file_ ? encrypted_input_file_->location() : std::string_view{};
  }

  Result<int64_t> Size() const override {
    ICEBERG_ASSIGN_OR_RAISE(auto encrypted_length, EncryptedLength());
    return encryption::AesGcmPlaintextLength(key_metadata_.encryption_key(),
                                             encrypted_length);
  }

  Result<std::unique_ptr<SeekableInputStream>> Open() override {
    ICEBERG_ASSIGN_OR_RAISE(auto encrypted_length, EncryptedLength());
    return encryption::OpenAesGcmInputStream(
        *encrypted_input_file_, key_metadata_.encryption_key(),
        key_metadata_.aad_prefix().value_or(std::span<const uint8_t>{}),
        encrypted_length);
  }

 private:
  Result<int64_t> EncryptedLength() const {
    ICEBERG_PRECHECK(encrypted_input_file_ != nullptr,
                     "Encrypted input file was detached");
    ICEBERG_ASSIGN_OR_RAISE(auto file_length, key_metadata_.file_length());
    // The length must come from trusted key metadata to detect truncation.
    if (!file_length.has_value()) {
      return Invalid("Cannot read AES GCM stream {}: key metadata has no file length",
                     encrypted_input_file_->location());
    }
    return *file_length;
  }

  std::unique_ptr<InputFile> encrypted_input_file_;
  StandardKeyMetadata key_metadata_;
};

class StandardEncryptedOutputFile : public NativeEncryptionOutputFile {
 public:
  StandardEncryptedOutputFile(std::unique_ptr<AesGcmOutputFile> encrypting_output_file,
                              OutputFile& plain_output_file,
                              StandardKeyMetadata key_metadata)
      : encrypting_output_file_(std::move(encrypting_output_file)),
        plain_output_file_(plain_output_file),
        key_metadata_(std::move(key_metadata)) {}

  OutputFile& plain_output_file() const override { return plain_output_file_; }

  OutputFile& encrypting_output_file() const override { return *encrypting_output_file_; }

  const NativeEncryptionKeyMetadata& key_metadata() const override {
    return key_metadata_;
  }

 private:
  std::unique_ptr<AesGcmOutputFile> encrypting_output_file_;
  OutputFile& plain_output_file_;  // Owned by encrypting_output_file_.
  StandardKeyMetadata key_metadata_;
};

Result<StandardKeyMetadata> CastOrParse(const EncryptionKeyMetadata& key_metadata) {
  if (const auto* standard = dynamic_cast<const StandardKeyMetadata*>(&key_metadata)) {
    return *standard;
  }
  auto buffer = key_metadata.buffer();
  return StandardKeyMetadata::Parse(buffer);
}

Result<std::shared_ptr<EncryptionManager>> MakeStandardEncryptionManager(
    const std::vector<EncryptedKey>& keys, const TableProperties& table_properties,
    std::shared_ptr<KeyManagementClient> kms_client) {
  const auto& dek = TableProperties::kEncryptionDekLength;
  auto data_key_length = dek.value();
  const auto& properties = table_properties.configs();
  if (auto it = properties.find(dek.key()); it != properties.end()) {
    ICEBERG_ASSIGN_OR_RAISE(data_key_length,
                            StringUtils::ParseNumber<int32_t>(it->second));
  }
  return StandardEncryptionManager::Make(
      keys, table_properties.Get(TableProperties::kEncryptionTableKey), data_key_length,
      std::move(kms_client));
}

}  // namespace

Result<std::shared_ptr<StandardEncryptionManager>> StandardEncryptionManager::Make(
    std::vector<EncryptedKey> keys, std::string table_key_id, int32_t data_key_length,
    std::shared_ptr<KeyManagementClient> kms_client) {
  ICEBERG_PRECHECK(!table_key_id.empty(), "Invalid encryption key ID: empty");
  ICEBERG_PRECHECK(encryption::IsValidAesKeyLength(data_key_length),
                   "Invalid data key length: {} (must be 16, 24, or 32)",
                   data_key_length);
  ICEBERG_PRECHECK(kms_client != nullptr, "Invalid KMS client: null");
  return std::shared_ptr<StandardEncryptionManager>(new StandardEncryptionManager(
      std::move(keys), std::move(table_key_id), data_key_length, std::move(kms_client)));
}

StandardEncryptionManager::StandardEncryptionManager(
    std::vector<EncryptedKey> keys, std::string table_key_id, int32_t data_key_length,
    std::shared_ptr<KeyManagementClient> kms_client)
    : table_key_id_(std::move(table_key_id)),
      data_key_length_(data_key_length),
      kms_client_(std::move(kms_client)) {
  for (auto& key : keys) {
    AddKey(std::move(key));
  }
}

void StandardEncryptionManager::AddKey(EncryptedKey key) {
  auto key_id = key.key_id;
  if (encryption_keys_.insert_or_assign(key_id, std::move(key)).second) {
    encryption_key_order_.push_back(std::move(key_id));
  }
}

int64_t StandardEncryptionManager::CurrentTimeMillis() const {
  auto now = std::chrono::system_clock::now().time_since_epoch();
  return (std::chrono::duration_cast<std::chrono::milliseconds>(now) + test_time_shift_)
      .count();
}

Result<StandardKeyMetadata> StandardEncryptionManager::NewKeyMetadata() {
  std::vector<uint8_t> encryption_key(data_key_length_);
  ICEBERG_RETURN_UNEXPECTED(SecureRandomBytes(encryption_key));
  std::vector<uint8_t> aad_prefix(kAadPrefixLength);
  ICEBERG_RETURN_UNEXPECTED(SecureRandomBytes(aad_prefix));
  return StandardKeyMetadata::Make(std::move(encryption_key), std::move(aad_prefix));
}

Result<std::vector<uint8_t>> StandardEncryptionManager::UnwrapKek(
    const std::string& kek_id) {
  if (auto it = unwrapped_key_cache_.find(kek_id); it != unwrapped_key_cache_.end()) {
    const auto age = std::chrono::steady_clock::now() - it->second.cached_at;
    if (age < kUnwrappedKekCacheExpiry) {
      return it->second.key;
    }
    unwrapped_key_cache_.erase(it);
  }
  auto it = encryption_keys_.find(kek_id);
  if (it == encryption_keys_.end()) {
    return Invalid("Cannot find key encryption key with id {}", kek_id);
  }
  ICEBERG_ASSIGN_OR_RAISE(
      auto kek,
      kms_client_->UnwrapKey(AsBytes(it->second.encrypted_key_metadata), table_key_id_));
  unwrapped_key_cache_.insert_or_assign(kek_id, CachedKek{.key = kek});
  return kek;
}

Result<std::vector<uint8_t>> StandardEncryptionManager::DecryptManifestListKeyMetadata(
    std::string_view manifest_list_key_id) {
  std::lock_guard lock(mutex_);
  auto it = encryption_keys_.find(std::string(manifest_list_key_id));
  if (it == encryption_keys_.end()) {
    return Invalid("Cannot find manifest list key metadata with id {}",
                   manifest_list_key_id);
  }
  const EncryptedKey& manifest_list_key = it->second;
  if (!manifest_list_key.encrypted_by_id.has_value() ||
      *manifest_list_key.encrypted_by_id == table_key_id_) {
    return Invalid("{} is not manifest list key metadata", manifest_list_key_id);
  }

  const std::string& kek_id = *manifest_list_key.encrypted_by_id;
  ICEBERG_ASSIGN_OR_RAISE(auto kek, UnwrapKek(kek_id));
  auto timestamp =
      encryption_keys_.at(kek_id).properties.find(std::string(kKeyTimestamp));
  if (timestamp == encryption_keys_.at(kek_id).properties.end()) {
    return Invalid("Key encryption key {} must be timestamped", kek_id);
  }

  // The KEK timestamp is the AAD, to prevent timestamp tampering attacks.
  ICEBERG_ASSIGN_OR_RAISE(auto cipher, AesGcmCipher::Make(kek));
  return cipher->Decrypt(AsBytes(manifest_list_key.encrypted_key_metadata),
                         AsBytes(timestamp->second));
}

Result<std::string> StandardEncryptionManager::KeyEncryptionKeyId() {
  const int64_t now = CurrentTimeMillis();
  for (const auto& key_id : encryption_key_order_) {
    const EncryptedKey& key = encryption_keys_.at(key_id);
    if (key.encrypted_by_id != table_key_id_) {
      continue;
    }
    ICEBERG_ASSIGN_OR_RAISE(auto timestamp, ParseTimestamp(key));
    if (timestamp > now || now - timestamp < kKekLifespan.count()) {
      return key_id;
    }
  }

  // No unexpired key encryption key: create one, wrapped by the table master key.
  std::vector<uint8_t> kek(data_key_length_);
  ICEBERG_RETURN_UNEXPECTED(SecureRandomBytes(kek));
  ICEBERG_ASSIGN_OR_RAISE(auto wrapped, kms_client_->WrapKey(kek, table_key_id_));
  const int64_t timestamp = CurrentTimeMillis();
  ICEBERG_ASSIGN_OR_RAISE(auto kek_id, GenerateKeyId());
  AddKey(EncryptedKey{
      .key_id = kek_id,
      .encrypted_key_metadata = ToString(wrapped),
      .encrypted_by_id = table_key_id_,
      .properties = {{std::string(kKeyTimestamp), std::to_string(timestamp)}}});
  unwrapped_key_cache_.insert_or_assign(kek_id, CachedKek{.key = std::move(kek)});
  return kek_id;
}

Result<FileEncryptionKeys> StandardEncryptionManager::RegisterKeyMetadata(
    const NativeEncryptionKeyMetadata& key_metadata) {
  auto serialized = key_metadata.buffer();
  std::lock_guard lock(mutex_);
  ICEBERG_ASSIGN_OR_RAISE(auto kek_id, KeyEncryptionKeyId());
  ICEBERG_ASSIGN_OR_RAISE(auto kek, UnwrapKek(kek_id));
  const EncryptedKey& kek_entry = encryption_keys_.at(kek_id);
  const std::string& timestamp = kek_entry.properties.at(std::string(kKeyTimestamp));

  ICEBERG_ASSIGN_OR_RAISE(auto cipher, AesGcmCipher::Make(kek));
  ICEBERG_ASSIGN_OR_RAISE(auto encrypted,
                          cipher->Encrypt(serialized, AsBytes(timestamp)));
  ICEBERG_ASSIGN_OR_RAISE(auto file_key_id, GenerateKeyId());
  EncryptedKey file_key{.key_id = file_key_id,
                        .encrypted_key_metadata = ToString(encrypted),
                        .encrypted_by_id = kek_id};
  AddKey(file_key);
  return FileEncryptionKeys{.key_encryption_key = encryption_keys_.at(kek_id),
                            .file_key = std::move(file_key)};
}

Result<FileEncryptionKeys> StandardEncryptionManager::RegisterManifestListKeyMetadata(
    const NativeEncryptionKeyMetadata& key_metadata) {
  return RegisterKeyMetadata(key_metadata);
}

Result<std::unique_ptr<InputFile>> StandardEncryptionManager::Decrypt(
    std::unique_ptr<EncryptedInputFile> encrypted) {
  ICEBERG_PRECHECK(encrypted != nullptr, "Encrypted input file cannot be null");
  if (auto native = EncryptedInputFile::AsNative(encrypted)) {
    return native;
  }
  ICEBERG_ASSIGN_OR_RAISE(auto metadata, CastOrParse(encrypted->key_metadata()));
  auto raw = std::move(*encrypted).DetachInputFile();
  ICEBERG_PRECHECK(raw != nullptr, "Encrypted input file has no underlying file");
  return std::make_unique<StandardDecryptedInputFile>(std::move(raw),
                                                      std::move(metadata));
}

Result<std::unique_ptr<EncryptedOutputFile>> StandardEncryptionManager::Encrypt(
    std::unique_ptr<OutputFile> plain) {
  ICEBERG_PRECHECK(plain != nullptr, "Output file cannot be null");
  ICEBERG_ASSIGN_OR_RAISE(auto key_metadata, NewKeyMetadata());
  const auto aad_prefix = key_metadata.aad_prefix();
  ICEBERG_CHECK(aad_prefix.has_value() && aad_prefix->size() == kAadPrefixLength,
                "Standard encryption requires a {}-byte AAD prefix", kAadPrefixLength);
  auto* plain_output_file = plain.get();
  ICEBERG_ASSIGN_OR_RAISE(
      auto encrypting_output_file,
      AesGcmOutputFile::Make(std::move(plain), key_metadata.encryption_key(),
                             *aad_prefix));
  return std::make_unique<StandardEncryptedOutputFile>(
      std::move(encrypting_output_file), *plain_output_file, std::move(key_metadata));
}

std::vector<EncryptedKey> StandardEncryptionManager::encryption_keys() const {
  std::lock_guard lock(mutex_);
  std::vector<EncryptedKey> result;
  result.reserve(encryption_key_order_.size());
  for (const auto& key_id : encryption_key_order_) {
    result.push_back(encryption_keys_.at(key_id));
  }
  return result;
}

namespace encryption {

void RegisterStandardEncryptionManager() {
  ::iceberg::internal::RegisterDefaultEncryptionManagerFactory(
      MakeStandardEncryptionManager);
}

namespace {

[[maybe_unused]] const bool kStandardEncryptionManagerRegistered = []() {
  RegisterStandardEncryptionManager();
  return true;
}();

}  // namespace

}  // namespace encryption

}  // namespace iceberg
