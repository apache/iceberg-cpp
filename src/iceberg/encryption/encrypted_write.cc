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

#include <utility>

#include "iceberg/encryption/encrypted_file.h"
#include "iceberg/encryption/encrypted_write_internal.h"
#include "iceberg/encryption/encrypting_file_io.h"
#include "iceberg/encryption/encryption_key_metadata.h"
#include "iceberg/file_writer.h"
#include "iceberg/util/macros.h"

namespace iceberg::internal {

namespace {

/// \brief An OutputFile that keeps the EncryptedOutputFile it borrows from alive.
class SharedOutputFile : public OutputFile {
 public:
  SharedOutputFile(std::shared_ptr<EncryptedOutputFile> owner, OutputFile* file)
      : owner_(std::move(owner)), file_(file) {}

  std::string_view location() const override { return file_->location(); }

  Result<std::unique_ptr<PositionOutputStream>> Create() override {
    return file_->Create();
  }

  Result<std::unique_ptr<PositionOutputStream>> CreateOrOverwrite() override {
    return file_->CreateOrOverwrite();
  }

 private:
  std::shared_ptr<EncryptedOutputFile> owner_;
  OutputFile* file_;
};

/// \brief Write-only FileIO for one new encrypted file: creating it returns the
/// prepared output file; creating any other location fails.
class SingleFileEncryptingIO : public FileIO {
 public:
  SingleFileEncryptingIO(std::shared_ptr<EncryptingFileIO> io,
                         std::shared_ptr<EncryptedOutputFile> encrypted,
                         OutputFile* output_file)
      : io_(std::move(io)), encrypted_(std::move(encrypted)), output_file_(output_file) {}

  Result<std::unique_ptr<OutputFile>> NewOutputFile(std::string file_location) override {
    ICEBERG_PRECHECK(file_location == output_file_->location(),
                     "Cannot create {}: this FileIO only writes {}", file_location,
                     output_file_->location());
    return std::make_unique<SharedOutputFile>(encrypted_, output_file_);
  }

  Result<std::unique_ptr<InputFile>> NewInputFile(std::string file_location) override {
    return NotSupported("Cannot read {}: this FileIO only writes", file_location);
  }

  Result<std::unique_ptr<InputFile>> NewInputFile(std::string file_location,
                                                  size_t /*length*/) override {
    return NotSupported("Cannot read {}: this FileIO only writes", file_location);
  }

  Status DeleteFile(const std::string& file_location) override {
    return io_->DeleteFile(file_location);
  }

  const std::unordered_map<std::string, std::string>& properties() const override {
    return io_->properties();
  }

 private:
  std::shared_ptr<EncryptingFileIO> io_;
  std::shared_ptr<EncryptedOutputFile> encrypted_;
  OutputFile* output_file_;
};

}  // namespace

Result<FileIOForWriteResult> FileIOForWrite(const std::shared_ptr<FileIO>& io,
                                            std::string file_location,
                                            FileEncryptionMode mode) {
  auto encrypting_io = std::dynamic_pointer_cast<EncryptingFileIO>(io);
  if (encrypting_io == nullptr) {
    return FileIOForWriteResult{.io = io};
  }
  ICEBERG_ASSIGN_OR_RAISE(std::shared_ptr<EncryptedOutputFile> encrypted,
                          encrypting_io->NewEncryptingOutputFile(file_location));
  const auto* key_metadata =
      dynamic_cast<const NativeEncryptionKeyMetadata*>(&encrypted->key_metadata());
  if (key_metadata == nullptr) {
    // The encryption manager does not encrypt, e.g. PlaintextEncryptionManager.
    return FileIOForWriteResult{.io = io};
  }
  auto key_metadata_copy =
      std::dynamic_pointer_cast<NativeEncryptionKeyMetadata>(key_metadata->Copy());
  ICEBERG_CHECK(key_metadata_copy != nullptr, "Cannot copy key metadata of {}",
                file_location);

  OutputFile* output_file = &encrypted->encrypting_output_file();
  if (mode == FileEncryptionMode::kNative) {
    auto* native = dynamic_cast<NativeEncryptionOutputFile*>(encrypted.get());
    if (native == nullptr) {
      return NotSupported("Cannot write {} with native encryption", file_location);
    }
    output_file = &native->plain_output_file();
  }
  auto write_io = std::make_shared<SingleFileEncryptingIO>(
      std::move(encrypting_io), std::move(encrypted), output_file);
  return FileIOForWriteResult{.io = std::move(write_io),
                              .key_metadata = std::move(key_metadata_copy)};
}

Result<std::shared_ptr<NativeEncryptionKeyMetadata>> PrepareEncryptedWrite(
    FileFormatType format, WriterOptions& options) {
  // Parquet uses its modular encryption and other formats AES GCM streams.
  auto mode = format == FileFormatType::kParquet ? FileEncryptionMode::kNative
                                                 : FileEncryptionMode::kStream;
  ICEBERG_ASSIGN_OR_RAISE(auto write_io, FileIOForWrite(options.io, options.path, mode));
  if (write_io.key_metadata != nullptr && format == FileFormatType::kOrc) {
    return NotSupported("Cannot write {}: ORC encryption is not supported", options.path);
  }
  options.io = std::move(write_io.io);
  if (mode == FileEncryptionMode::kNative && write_io.key_metadata != nullptr) {
    options.key_metadata = write_io.key_metadata->buffer();
  }
  return std::move(write_io.key_metadata);
}

Result<std::vector<uint8_t>> KeyMetadataWithLength(
    const std::shared_ptr<NativeEncryptionKeyMetadata>& key_metadata,
    int64_t stored_length) {
  if (key_metadata == nullptr) {
    return std::vector<uint8_t>{};
  }
  ICEBERG_ASSIGN_OR_RAISE(auto with_length, key_metadata->CopyWithLength(stored_length));
  return with_length->buffer();
}

}  // namespace iceberg::internal
