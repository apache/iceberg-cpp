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

#include "iceberg/encryption/encrypting_file_io.h"

#include <span>
#include <utility>

#include "iceberg/encryption/encrypted_files.h"
#include "iceberg/encryption/encrypting_file_io_internal.h"
#include "iceberg/encryption/encryption_key_metadata.h"
#include "iceberg/encryption/encryption_manager.h"
#include "iceberg/table_metadata.h"
#include "iceberg/table_properties.h"
#include "iceberg/util/error_util_internal.h"
#include "iceberg/util/macros.h"

namespace iceberg {

namespace {

/// \brief Read-only FileIO for one encrypted file: opening it decrypts with fixed key
/// metadata; opening any other location fails.
class SingleFileDecryptingIO : public FileIO {
 public:
  SingleFileDecryptingIO(std::shared_ptr<EncryptingFileIO> io, std::string file_location,
                         std::vector<uint8_t> key_metadata)
      : io_(std::move(io)),
        file_location_(std::move(file_location)),
        key_metadata_(std::move(key_metadata)) {}

  Result<std::unique_ptr<InputFile>> NewInputFile(std::string file_location) override {
    ICEBERG_RETURN_UNEXPECTED(CheckLocation(file_location));
    return io_->NewDecryptingInputFile(std::move(file_location), key_metadata_);
  }

  // The length recorded in manifests is the stored (encrypted) length, so it is passed
  // to the plain FileIO as a hint for the raw file.
  Result<std::unique_ptr<InputFile>> NewInputFile(std::string file_location,
                                                  size_t length) override {
    ICEBERG_RETURN_UNEXPECTED(CheckLocation(file_location));
    return io_->NewDecryptingInputFile(std::move(file_location), length, key_metadata_);
  }

  // `length` here is a plaintext prefix, not the stored length, so it must not reach
  // the raw open: FileIO::ReadFile would pass it to NewInputFile as a size hint.
  Result<std::string> ReadFile(const std::string& file_location,
                               std::optional<size_t> length) override {
    if (!length.has_value()) {
      return FileIO::ReadFile(file_location, std::nullopt);
    }
    ICEBERG_ASSIGN_OR_RAISE(auto input_file, NewInputFile(file_location));
    ICEBERG_ASSIGN_OR_RAISE(auto size, input_file->Size());
    ICEBERG_PRECHECK(std::cmp_less_equal(*length, size),
                     "Cannot read {} bytes from {}: file has {} bytes", *length,
                     file_location, size);
    std::string content(*length, '\0');
    ICEBERG_ASSIGN_OR_RAISE(auto stream, input_file->Open());
    Status read_status = {};
    if (!content.empty()) {
      read_status = stream->ReadFully(
          /*position=*/0,
          std::as_writable_bytes(std::span(content.data(), content.size())));
    }
    ICEBERG_RETURN_UNEXPECTED(
        internal::FinishWithCloseStatus(std::move(read_status), stream->Close()));
    return content;
  }

  Result<std::unique_ptr<OutputFile>> NewOutputFile(std::string file_location) override {
    return NotSupported("Cannot write {}: this FileIO only decrypts", file_location);
  }

  const std::unordered_map<std::string, std::string>& properties() const override {
    return io_->properties();
  }

 private:
  Status CheckLocation(const std::string& file_location) const {
    ICEBERG_PRECHECK(file_location == file_location_,
                     "Cannot open {}: this FileIO only reads {}", file_location,
                     file_location_);
    return {};
  }

  std::shared_ptr<EncryptingFileIO> io_;
  std::string file_location_;
  std::vector<uint8_t> key_metadata_;
};

Result<std::unique_ptr<InputFile>> Decrypt(EncryptionManager& em,
                                           std::unique_ptr<InputFile> raw,
                                           std::span<const uint8_t> key_metadata) {
  ICEBERG_ASSIGN_OR_RAISE(
      auto encrypted, EncryptedFiles::EncryptedInput(
                          std::move(raw), std::make_shared<BaseEncryptionKeyMetadata>(
                                              std::vector<uint8_t>(key_metadata.begin(),
                                                                   key_metadata.end()))));
  return em.Decrypt(std::move(encrypted));
}

}  // namespace

EncryptingFileIO::EncryptingFileIO(std::shared_ptr<FileIO> io,
                                   std::shared_ptr<EncryptionManager> em)
    : io_(std::move(io)), em_(std::move(em)) {}

Result<std::shared_ptr<EncryptingFileIO>> EncryptingFileIO::Combine(
    std::shared_ptr<FileIO> io, std::shared_ptr<EncryptionManager> em) {
  ICEBERG_PRECHECK(io != nullptr, "FileIO cannot be null");
  ICEBERG_PRECHECK(em != nullptr, "Encryption manager cannot be null");
  if (auto wrapped = std::dynamic_pointer_cast<EncryptingFileIO>(io)) {
    if (wrapped->em_ == em) {
      return wrapped;
    }
    io = wrapped->io_;
  }
  return std::shared_ptr<EncryptingFileIO>(
      new EncryptingFileIO(std::move(io), std::move(em)));
}

Result<std::unique_ptr<InputFile>> EncryptingFileIO::NewDecryptingInputFile(
    std::string file_location, std::span<const uint8_t> key_metadata) {
  ICEBERG_ASSIGN_OR_RAISE(auto raw, io_->NewInputFile(std::move(file_location)));
  return Decrypt(*em_, std::move(raw), key_metadata);
}

Result<std::unique_ptr<InputFile>> EncryptingFileIO::NewDecryptingInputFile(
    std::string file_location, size_t stored_length,
    std::span<const uint8_t> key_metadata) {
  ICEBERG_ASSIGN_OR_RAISE(auto raw,
                          io_->NewInputFile(std::move(file_location), stored_length));
  return Decrypt(*em_, std::move(raw), key_metadata);
}

Result<std::unique_ptr<EncryptedOutputFile>> EncryptingFileIO::NewEncryptingOutputFile(
    std::string file_location) {
  ICEBERG_ASSIGN_OR_RAISE(auto plain, io_->NewOutputFile(std::move(file_location)));
  return em_->Encrypt(std::move(plain));
}

Result<std::unique_ptr<InputFile>> EncryptingFileIO::NewInputFile(
    std::string file_location) {
  return io_->NewInputFile(std::move(file_location));
}

Result<std::unique_ptr<InputFile>> EncryptingFileIO::NewInputFile(
    std::string file_location, size_t length) {
  return io_->NewInputFile(std::move(file_location), length);
}

Result<std::unique_ptr<OutputFile>> EncryptingFileIO::NewOutputFile(
    std::string file_location) {
  return io_->NewOutputFile(std::move(file_location));
}

Result<std::string> EncryptingFileIO::ReadFile(const std::string& file_location,
                                               std::optional<size_t> length) {
  return io_->ReadFile(file_location, length);
}

Status EncryptingFileIO::WriteFile(const std::string& file_location,
                                   std::string_view content) {
  return io_->WriteFile(file_location, content);
}

Status EncryptingFileIO::DeleteFile(const std::string& file_location) {
  return io_->DeleteFile(file_location);
}

Status EncryptingFileIO::DeleteFiles(const std::vector<std::string>& file_locations) {
  return io_->DeleteFiles(file_locations);
}

SupportsStorageCredentials* EncryptingFileIO::AsSupportsStorageCredentials() {
  return io_->AsSupportsStorageCredentials();
}

const std::unordered_map<std::string, std::string>& EncryptingFileIO::properties() const {
  return io_->properties();
}

namespace internal {

Result<std::shared_ptr<FileIO>> TableFileIO(
    std::shared_ptr<FileIO> io, const TableMetadata& metadata,
    const std::shared_ptr<KeyManagementClient>& kms) {
  ICEBERG_PRECHECK(io != nullptr, "Cannot create table FileIO: FileIO is null");
  if (kms == nullptr ||
      metadata.properties.Get(TableProperties::kEncryptionTableKey).empty()) {
    return io;
  }
  ICEBERG_ASSIGN_OR_RAISE(auto manager,
                          EncryptionManagerRegistry::Make(metadata.encryption_keys,
                                                          metadata.properties, kms));
  ICEBERG_ASSIGN_OR_RAISE(auto table_io,
                          EncryptingFileIO::Combine(std::move(io), std::move(manager)));
  return table_io;
}

Result<std::shared_ptr<FileIO>> FileIOForFile(
    const std::shared_ptr<FileIO>& io, std::string file_location,
    std::optional<std::span<const uint8_t>> key_metadata) {
  if (!key_metadata.has_value()) {
    return io;
  }
  auto encrypting_io = std::dynamic_pointer_cast<EncryptingFileIO>(io);
  if (encrypting_io == nullptr) {
    return NotSupported("Cannot read encrypted file {}: FileIO has no encryption manager",
                        file_location);
  }
  return std::make_shared<SingleFileDecryptingIO>(
      std::move(encrypting_io), std::move(file_location),
      std::vector<uint8_t>(key_metadata->begin(), key_metadata->end()));
}

Result<std::shared_ptr<FileIO>> FileIOForManifestList(
    const std::shared_ptr<FileIO>& io, const std::string& manifest_list_location,
    const std::optional<std::string>& key_id) {
  if (!key_id.has_value()) {
    return io;
  }
  auto encrypting_io = std::dynamic_pointer_cast<EncryptingFileIO>(io);
  if (encrypting_io == nullptr) {
    return NotSupported(
        "Cannot read encrypted manifest list {} (key-id {}): FileIO has no encryption "
        "manager",
        manifest_list_location, *key_id);
  }
  ICEBERG_ASSIGN_OR_RAISE(
      auto key_metadata,
      encrypting_io->encryption_manager()->DecryptManifestListKeyMetadata(*key_id));
  return std::make_shared<SingleFileDecryptingIO>(
      std::move(encrypting_io), manifest_list_location, std::move(key_metadata));
}

}  // namespace internal

}  // namespace iceberg
