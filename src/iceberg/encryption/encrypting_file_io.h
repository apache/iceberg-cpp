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

/// \file iceberg/encryption/encrypting_file_io.h
/// FileIO that pairs a plain FileIO with a table's EncryptionManager.

#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "iceberg/encryption/encrypted_file.h"
#include "iceberg/encryption/encryption_manager.h"
#include "iceberg/file_io.h"
#include "iceberg/iceberg_export.h"
#include "iceberg/result.h"

namespace iceberg {

/// \brief The FileIO of an encrypted table: a plain FileIO paired with the table's
/// EncryptionManager.
///
/// FileIO calls pass through to the plain FileIO unchanged, for files that are not
/// encrypted or that are encrypted natively by their format (Parquet). AES GCM Stream
/// files (manifests, Avro data files, Puffin files) are read with
/// NewDecryptingInputFile() and written with NewEncryptingOutputFile(), which returns the
/// key metadata to record for the file.
///
/// Mirrors Java's org.apache.iceberg.encryption.EncryptingFileIO.
class ICEBERG_EXPORT EncryptingFileIO final : public FileIO {
 public:
  /// \brief Pair `io` with `em`. If `io` is itself an EncryptingFileIO, its plain FileIO
  /// is wrapped instead, so that EncryptingFileIOs never nest.
  EncryptingFileIO(std::shared_ptr<FileIO> io, std::shared_ptr<EncryptionManager> em);

  /// \brief Pair `io` with `em`, reusing `io` when it is already an EncryptingFileIO
  /// for the same EncryptionManager. Mirrors Java's EncryptingFileIO.combine.
  static std::shared_ptr<EncryptingFileIO> Combine(std::shared_ptr<FileIO> io,
                                                   std::shared_ptr<EncryptionManager> em);

  /// \brief Return `io` itself when it is an EncryptingFileIO, or nullptr.
  static EncryptingFileIO* From(const std::shared_ptr<FileIO>& io);

  const std::shared_ptr<FileIO>& io() const { return io_; }
  const std::shared_ptr<EncryptionManager>& encryption() const { return em_; }

  /// \brief Open an AES GCM Stream file for reading, decrypting it with the given
  /// serialized key metadata.
  Result<std::unique_ptr<InputFile>> NewDecryptingInputFile(
      std::string file_location, std::span<const uint8_t> key_metadata);

  /// \brief Like NewDecryptingInputFile(file_location, key_metadata), passing the stored
  /// (encrypted) file length to the plain FileIO as a hint.
  Result<std::unique_ptr<InputFile>> NewDecryptingInputFile(
      std::string file_location, size_t length, std::span<const uint8_t> key_metadata);

  /// \brief Wrap a new output file for encrypted writing.
  ///
  /// The returned EncryptedOutputFile carries the key metadata generated for the file.
  /// For AES GCM Stream files that key metadata does not yet record the file length:
  /// writers must close the stream, then persist the key metadata returned by
  /// NativeEncryptionKeyMetadata::CopyWithLength(stored length). Closing the stream does
  /// not update the original key metadata. Mirrors Java's
  /// EncryptingFileIO.newEncryptingOutputFile.
  Result<std::unique_ptr<EncryptedOutputFile>> NewEncryptingOutputFile(
      std::string file_location);

  Result<std::unique_ptr<InputFile>> NewInputFile(std::string file_location) override;
  Result<std::unique_ptr<InputFile>> NewInputFile(std::string file_location,
                                                  size_t length) override;
  Result<std::unique_ptr<OutputFile>> NewOutputFile(std::string file_location) override;
  Result<std::string> ReadFile(const std::string& file_location,
                               std::optional<size_t> length) override;
  Status WriteFile(const std::string& file_location, std::string_view content) override;
  Status DeleteFile(const std::string& file_location) override;
  Status DeleteFiles(const std::vector<std::string>& file_locations) override;
  SupportsStorageCredentials* AsSupportsStorageCredentials() override;
  const std::unordered_map<std::string, std::string>& properties() const override;

 private:
  std::shared_ptr<FileIO> io_;
  std::shared_ptr<EncryptionManager> em_;
};

}  // namespace iceberg
