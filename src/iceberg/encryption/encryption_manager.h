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

#pragma once

/// \file iceberg/encryption/encryption_manager.h
/// Table encryption manager interface and the registry that creates one.

#include <cstdint>
#include <functional>
#include <memory>
#include <string_view>
#include <vector>

#include "iceberg/encryption/encrypted_key.h"
#include "iceberg/encryption/type_fwd.h"
#include "iceberg/iceberg_export.h"
#include "iceberg/result.h"
#include "iceberg/type_fwd.h"

namespace iceberg {

/// \brief The two keys produced by registering a manifest list's key metadata.
struct ICEBERG_EXPORT FileEncryptionKeys {
  /// The key encryption key, wrapped by the table master key in the KMS.
  EncryptedKey key_encryption_key;
  /// The manifest list key metadata, encrypted by the key encryption key.
  EncryptedKey file_key;
};

/// \brief Encrypts and decrypts the files of one table.
///
/// This interface does not require a particular key metadata encoding or encryption
/// algorithm; those are the business of the specific implementation (such as
/// StandardEncryptionManager, which needs a crypto provider and lives in the bundle
/// library). EncryptedFiles builds the EncryptedInputFile / EncryptedOutputFile
/// wrappers. The core library reaches the standard implementation through
/// EncryptionManagerRegistry.
class ICEBERG_EXPORT EncryptionManager {
 public:
  virtual ~EncryptionManager() = default;

  /// \brief Decrypt a file, given its raw bytes and key metadata.
  virtual Result<std::unique_ptr<InputFile>> Decrypt(
      std::unique_ptr<EncryptedInputFile> encrypted) = 0;

  /// \brief Wrap a plaintext output file so that it, and its key metadata, can be
  /// produced once writing is complete.
  virtual Result<std::unique_ptr<EncryptedOutputFile>> Encrypt(
      std::unique_ptr<OutputFile> plain) = 0;

  /// \brief Batch variant of Decrypt(std::unique_ptr<EncryptedInputFile>).
  ///
  /// The default implementation decrypts each file in order; implementations may
  /// override it to decrypt more efficiently, for example by batching KMS calls.
  /// TODO(encryption): Support lazy batches with Stream so callers can consume files on
  /// demand.
  virtual Result<std::vector<std::unique_ptr<InputFile>>> Decrypt(
      std::vector<std::unique_ptr<EncryptedInputFile>> encrypted);

  /// \brief Batch variant of Encrypt(std::unique_ptr<OutputFile>).
  virtual Result<std::vector<std::unique_ptr<EncryptedOutputFile>>> Encrypt(
      std::vector<std::unique_ptr<OutputFile>> plain);

  /// \brief Decrypt the key metadata of a snapshot's manifest list.
  ///
  /// `manifest_list_key_id` is the snapshot's `key-id`, which names an entry in the
  /// table's `encryption-keys`. The default implementation returns NotSupported.
  virtual Result<std::vector<uint8_t>> DecryptManifestListKeyMetadata(
      std::string_view manifest_list_key_id);

  /// \brief Encrypt the key metadata of a new manifest list for table metadata.
  ///
  /// Returns the key that holds the encrypted key metadata, which the snapshot's
  /// `key-id` names, and the key encryption key that encrypts it. Both are added to the
  /// table's `encryption-keys` with the snapshot. The default implementation returns
  /// NotSupported.
  virtual Result<FileEncryptionKeys> RegisterManifestListKeyMetadata(
      const NativeEncryptionKeyMetadata& key_metadata);
};

/// \brief An EncryptionManager for unencrypted tables; wraps files without encrypting
/// them.
class ICEBERG_EXPORT PlaintextEncryptionManager : public EncryptionManager {
 public:
  // Keep the batch overloads visible: overriding the single-file ones would hide them.
  using EncryptionManager::Decrypt;
  using EncryptionManager::Encrypt;

  Result<std::unique_ptr<InputFile>> Decrypt(
      std::unique_ptr<EncryptedInputFile> encrypted) override;

  Result<std::unique_ptr<EncryptedOutputFile>> Encrypt(
      std::unique_ptr<OutputFile> plain) override;
};

/// \brief Creates the encryption manager of encrypted tables.
///
/// The bundle library supplies the standard implementation as a default (see
/// iceberg::encryption::RegisterAll()). An explicitly registered factory takes
/// precedence. Each factory validates its own properties.
class ICEBERG_EXPORT EncryptionManagerRegistry {
 public:
  using Factory = std::function<Result<std::shared_ptr<EncryptionManager>>(
      const std::vector<EncryptedKey>& keys, const TableProperties& table_properties,
      std::shared_ptr<KeyManagementClient> kms_client)>;

  /// \brief Replace the current factory, or clear it by passing an empty factory.
  static void Register(Factory factory);

  /// \brief Create an encryption manager.
  static Result<std::shared_ptr<EncryptionManager>> Make(
      const std::vector<EncryptedKey>& keys, const TableProperties& table_properties,
      std::shared_ptr<KeyManagementClient> kms_client);
};

}  // namespace iceberg
