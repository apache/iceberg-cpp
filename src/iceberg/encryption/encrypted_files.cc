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

#include "iceberg/encryption/encrypted_files.h"

#include <utility>

#include "iceberg/encryption/encrypted_file.h"
#include "iceberg/util/macros.h"

namespace iceberg {

namespace {

class BaseEncryptedInputFile final : public EncryptedInputFile {
 public:
  static Result<std::unique_ptr<EncryptedInputFile>> Make(
      std::unique_ptr<InputFile> encrypted_input_file,
      std::shared_ptr<EncryptionKeyMetadata> key_metadata) {
    ICEBERG_PRECHECK(encrypted_input_file != nullptr,
                     "Encrypted input file cannot be null");
    ICEBERG_PRECHECK(key_metadata != nullptr, "Key metadata cannot be null");
    return std::unique_ptr<EncryptedInputFile>(new BaseEncryptedInputFile(
        std::move(encrypted_input_file), std::move(key_metadata)));
  }

  std::unique_ptr<InputFile> DetachInputFile() && override {
    return std::move(encrypted_input_file_);
  }

  const EncryptionKeyMetadata& key_metadata() const override { return *key_metadata_; }

 private:
  BaseEncryptedInputFile(std::unique_ptr<InputFile> encrypted_input_file,
                         std::shared_ptr<EncryptionKeyMetadata> key_metadata)
      : encrypted_input_file_(std::move(encrypted_input_file)),
        key_metadata_(std::move(key_metadata)) {}

  std::unique_ptr<InputFile> encrypted_input_file_;
  std::shared_ptr<EncryptionKeyMetadata> key_metadata_;
};

class BaseEncryptedOutputFile final : public EncryptedOutputFile {
 public:
  static Result<std::unique_ptr<EncryptedOutputFile>> Make(
      std::unique_ptr<OutputFile> encrypting_output_file,
      std::shared_ptr<EncryptionKeyMetadata> key_metadata) {
    ICEBERG_PRECHECK(encrypting_output_file != nullptr, "Output file cannot be null");
    ICEBERG_PRECHECK(key_metadata != nullptr, "Key metadata cannot be null");
    return std::unique_ptr<EncryptedOutputFile>(new BaseEncryptedOutputFile(
        std::move(encrypting_output_file), std::move(key_metadata)));
  }

  OutputFile& encrypting_output_file() const override { return *encrypting_output_file_; }
  const EncryptionKeyMetadata& key_metadata() const override { return *key_metadata_; }

 private:
  BaseEncryptedOutputFile(std::unique_ptr<OutputFile> encrypting_output_file,
                          std::shared_ptr<EncryptionKeyMetadata> key_metadata)
      : encrypting_output_file_(std::move(encrypting_output_file)),
        key_metadata_(std::move(key_metadata)) {}

  std::unique_ptr<OutputFile> encrypting_output_file_;
  std::shared_ptr<EncryptionKeyMetadata> key_metadata_;
};

}  // namespace

std::unique_ptr<NativeEncryptionInputFile> EncryptedInputFile::AsNative(
    std::unique_ptr<EncryptedInputFile>& encrypted) {
  auto* native = encrypted ? encrypted->native_input_file() : nullptr;
  if (native != nullptr) {
    encrypted.release();
  }
  return std::unique_ptr<NativeEncryptionInputFile>(native);
}

Result<std::unique_ptr<EncryptedInputFile>> EncryptedFiles::EncryptedInput(
    std::unique_ptr<InputFile> encrypted_input_file,
    std::shared_ptr<EncryptionKeyMetadata> key_metadata) {
  return BaseEncryptedInputFile::Make(std::move(encrypted_input_file),
                                      std::move(key_metadata));
}

Result<std::unique_ptr<EncryptedOutputFile>> EncryptedFiles::EncryptedOutput(
    std::unique_ptr<OutputFile> encrypting_output_file,
    std::shared_ptr<EncryptionKeyMetadata> key_metadata) {
  return BaseEncryptedOutputFile::Make(std::move(encrypting_output_file),
                                       std::move(key_metadata));
}

}  // namespace iceberg
