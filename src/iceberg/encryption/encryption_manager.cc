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

#include "iceberg/encryption/encryption_manager.h"

#include <mutex>
#include <utility>

#include "iceberg/encryption/encrypted_file.h"
#include "iceberg/encryption/encrypted_files.h"
#include "iceberg/encryption/encryption_manager_internal.h"
#include "iceberg/logging/log_macros.h"
#include "iceberg/util/macros.h"

namespace iceberg {

Result<std::vector<std::unique_ptr<InputFile>>> EncryptionManager::Decrypt(
    std::vector<std::unique_ptr<EncryptedInputFile>> encrypted) {
  std::vector<std::unique_ptr<InputFile>> decrypted;
  decrypted.reserve(encrypted.size());
  for (auto& file : encrypted) {
    ICEBERG_ASSIGN_OR_RAISE(auto input_file, Decrypt(std::move(file)));
    decrypted.push_back(std::move(input_file));
  }
  return decrypted;
}

Result<std::vector<std::unique_ptr<EncryptedOutputFile>>> EncryptionManager::Encrypt(
    std::vector<std::unique_ptr<OutputFile>> plain) {
  std::vector<std::unique_ptr<EncryptedOutputFile>> encrypted;
  encrypted.reserve(plain.size());
  for (auto& file : plain) {
    ICEBERG_ASSIGN_OR_RAISE(auto encrypted_file, Encrypt(std::move(file)));
    encrypted.push_back(std::move(encrypted_file));
  }
  return encrypted;
}

Result<std::vector<uint8_t>> EncryptionManager::DecryptManifestListKeyMetadata(
    std::string_view manifest_list_key_id) {
  return NotSupported(
      "Cannot decrypt manifest list key metadata (key-id {}): not supported by this "
      "encryption manager",
      manifest_list_key_id);
}

Result<FileEncryptionKeys> EncryptionManager::RegisterManifestListKeyMetadata(
    const NativeEncryptionKeyMetadata& /*key_metadata*/) {
  return NotSupported(
      "Cannot encrypt manifest list key metadata: not supported by this encryption "
      "manager");
}

Result<std::unique_ptr<InputFile>> PlaintextEncryptionManager::Decrypt(
    std::unique_ptr<EncryptedInputFile> encrypted) {
  ICEBERG_PRECHECK(encrypted != nullptr, "Encrypted input file cannot be null");
  if (encrypted->key_metadata().has_value()) {
    ICEBERG_LOG_WARN(
        "File encryption key metadata is present, but no encryption has been "
        "configured.");
  }
  auto input = std::move(*encrypted).DetachInputFile();
  ICEBERG_PRECHECK(input != nullptr, "Encrypted input file has no underlying file");
  return input;
}

Result<std::unique_ptr<EncryptedOutputFile>> PlaintextEncryptionManager::Encrypt(
    std::unique_ptr<OutputFile> plain) {
  return EncryptedFiles::EncryptedOutput(std::move(plain),
                                         BaseEncryptionKeyMetadata::Empty());
}

namespace {

struct RegistryState {
  std::mutex mutex;
  EncryptionManagerRegistry::Factory factory;
};

RegistryState& State() {
  static RegistryState state;
  return state;
}

}  // namespace

void EncryptionManagerRegistry::Register(Factory factory) {
  auto& state = State();
  std::lock_guard lock(state.mutex);
  state.factory.swap(factory);
}

void internal::RegisterDefaultEncryptionManagerFactory(
    EncryptionManagerRegistry::Factory factory) {
  auto& state = State();
  std::lock_guard lock(state.mutex);
  if (!state.factory) {
    state.factory.swap(factory);
  }
}

Result<std::shared_ptr<EncryptionManager>> EncryptionManagerRegistry::Make(
    const std::vector<EncryptedKey>& keys, const TableProperties& table_properties,
    std::shared_ptr<KeyManagementClient> kms_client) {
  Factory factory;
  {
    auto& state = State();
    std::lock_guard lock(state.mutex);
    factory = state.factory;
  }
  if (!factory) {
    return NotSupported(
        "No encryption manager factory registered. For standard encryption, link "
        "iceberg_bundle built with ICEBERG_ENCRYPTION=ON and call "
        "iceberg::encryption::RegisterAll()");
  }
  ICEBERG_ASSIGN_OR_RAISE(auto manager,
                          factory(keys, table_properties, std::move(kms_client)));
  ICEBERG_PRECHECK(manager != nullptr, "Encryption manager factory returned null");
  return manager;
}

}  // namespace iceberg
