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

#include "iceberg/encryption/encrypted_files.h"
#include "iceberg/encryption/encryption_key_metadata.h"
#include "iceberg/util/macros.h"

namespace iceberg {

namespace {

/// \brief Read-only per-file view: reads decrypt with fixed key metadata.
class DecryptingFileIO : public FileIO {
 public:
  DecryptingFileIO(std::shared_ptr<FileIO> io, std::shared_ptr<EncryptionManager> em,
                   std::vector<uint8_t> key_metadata)
      : io_(std::move(io)), em_(std::move(em)), key_metadata_(std::move(key_metadata)) {}

  Result<std::unique_ptr<InputFile>> NewInputFile(std::string file_location) override {
    ICEBERG_ASSIGN_OR_RAISE(auto raw, io_->NewInputFile(std::move(file_location)));
    return Decrypt(std::move(raw));
  }

  // The length recorded in manifests is the stored length; the trusted length used for
  // truncation checks comes from the key metadata, so the passed length is only a hint
  // for the underlying file.
  Result<std::unique_ptr<InputFile>> NewInputFile(std::string file_location,
                                                  size_t length) override {
    ICEBERG_ASSIGN_OR_RAISE(auto raw,
                            io_->NewInputFile(std::move(file_location), length));
    return Decrypt(std::move(raw));
  }

  Result<std::unique_ptr<OutputFile>> NewOutputFile(std::string file_location) override {
    return NotSupported("Cannot write {}: this FileIO only decrypts", file_location);
  }

  Status DeleteFile(const std::string& file_location) override {
    return io_->DeleteFile(file_location);
  }

 private:
  Result<std::unique_ptr<InputFile>> Decrypt(std::unique_ptr<InputFile> raw) {
    ICEBERG_ASSIGN_OR_RAISE(
        auto encrypted,
        EncryptedFiles::EncryptedInput(
            std::move(raw), std::make_shared<BaseEncryptionKeyMetadata>(key_metadata_)));
    return em_->Decrypt(std::move(encrypted));
  }

  std::shared_ptr<FileIO> io_;
  std::shared_ptr<EncryptionManager> em_;
  std::vector<uint8_t> key_metadata_;
};

}  // namespace

EncryptingFileIO::EncryptingFileIO(std::shared_ptr<FileIO> io,
                                   std::shared_ptr<EncryptionManager> em)
    : io_(std::move(io)), em_(std::move(em)) {
  // Never nest: wrap the innermost plain FileIO.
  if (auto* inner = From(io_)) {
    io_ = inner->io_;
  }
}

EncryptingFileIO* EncryptingFileIO::From(const std::shared_ptr<FileIO>& io) {
  return dynamic_cast<EncryptingFileIO*>(io.get());
}

Result<std::shared_ptr<FileIO>> EncryptingFileIO::ForFile(
    const std::shared_ptr<FileIO>& io, std::span<const uint8_t> key_metadata) {
  if (key_metadata.empty()) {
    return io;
  }
  auto* encrypting_io = From(io);
  if (encrypting_io == nullptr) {
    return NotSupported("Cannot read encrypted file: FileIO has no encryption manager");
  }
  return encrypting_io->ForKeyMetadata(key_metadata);
}

Result<std::shared_ptr<FileIO>> EncryptingFileIO::ForKeyMetadata(
    std::span<const uint8_t> key_metadata) const {
  ICEBERG_PRECHECK(!key_metadata.empty(), "Key metadata cannot be empty");
  return std::make_shared<DecryptingFileIO>(
      io_, em_, std::vector<uint8_t>(key_metadata.begin(), key_metadata.end()));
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

}  // namespace iceberg
