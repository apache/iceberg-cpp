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

#include <gtest/gtest.h>

#include "iceberg/encryption/encrypted_files.h"
#include "iceberg/encryption/encrypting_file_io_internal.h"
#include "iceberg/test/matchers.h"
#include "iceberg/test/std_io.h"
#include "iceberg/test/temp_file_test_base.h"

namespace iceberg {

namespace {

/// Records how files are opened; "encrypts" by passing data through unchanged.
class RecordingEncryptionManager : public EncryptionManager {
 public:
  using EncryptionManager::Decrypt;
  using EncryptionManager::Encrypt;

  Result<std::unique_ptr<InputFile>> Decrypt(
      std::unique_ptr<EncryptedInputFile> encrypted) override {
    decrypted_with = encrypted->key_metadata().buffer();
    return std::move(*encrypted).DetachInputFile();
  }

  Result<std::unique_ptr<EncryptedOutputFile>> Encrypt(
      std::unique_ptr<OutputFile> plain) override {
    ++encrypt_calls;
    return EncryptedFiles::EncryptedOutput(
        std::move(plain),
        std::make_shared<BaseEncryptionKeyMetadata>(std::vector<uint8_t>{9, 9}));
  }

  std::optional<std::vector<uint8_t>> decrypted_with;
  int encrypt_calls = 0;
};

class StdFileIOWithProperties : public test::StdFileIO {
 public:
  const std::unordered_map<std::string, std::string>& properties() const override {
    return properties_;
  }

 private:
  std::unordered_map<std::string, std::string> properties_{{"k", "v"}};
};

}  // namespace

class EncryptingFileIOTest : public TempFileTestBase {
 protected:
  void SetUp() override {
    TempFileTestBase::SetUp();
    plain_io_ = std::make_shared<test::StdFileIO>();
    em_ = std::make_shared<RecordingEncryptionManager>();
    io_ = std::make_shared<EncryptingFileIO>(plain_io_, em_);
  }

  std::shared_ptr<FileIO> plain_io_;
  std::shared_ptr<RecordingEncryptionManager> em_;
  std::shared_ptr<FileIO> io_;
};

TEST_F(EncryptingFileIOTest, PassesPlainCallsThrough) {
  auto path = CreateNewTempFilePath();
  ASSERT_THAT(io_->WriteFile(path, "hello"), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto content, io_->ReadFile(path, std::nullopt));
  EXPECT_EQ(content, "hello");
  EXPECT_FALSE(em_->decrypted_with.has_value());
  EXPECT_EQ(em_->encrypt_calls, 0);
  ASSERT_THAT(io_->DeleteFile(path), IsOk());
}

TEST_F(EncryptingFileIOTest, NewDecryptingInputFile) {
  auto* encrypting_io = EncryptingFileIO::From(io_);
  ASSERT_NE(encrypting_io, nullptr);
  EXPECT_EQ(EncryptingFileIO::From(plain_io_), nullptr);

  auto path = CreateNewTempFilePath();
  ASSERT_THAT(io_->WriteFile(path, "data"), IsOk());
  std::vector<uint8_t> key_metadata{1, 2, 3};
  ICEBERG_UNWRAP_OR_FAIL(auto input,
                         encrypting_io->NewDecryptingInputFile(path, key_metadata));
  EXPECT_EQ(input->location(), path);
  EXPECT_EQ(em_->decrypted_with, key_metadata);

  ICEBERG_UNWRAP_OR_FAIL(input, encrypting_io->NewDecryptingInputFile(path, 4, {}));
  EXPECT_EQ(em_->decrypted_with, std::vector<uint8_t>{});
}

TEST_F(EncryptingFileIOTest, FileIOForFile) {
  auto path = CreateNewTempFilePath();
  ASSERT_THAT(io_->WriteFile(path, "data"), IsOk());

  // Files without key metadata use the FileIO as is
  ICEBERG_UNWRAP_OR_FAIL(auto same, internal::FileIOForFile(io_, path, std::nullopt));
  EXPECT_EQ(same, io_);

  std::vector<uint8_t> key_metadata{1, 2, 3};
  ICEBERG_UNWRAP_OR_FAIL(auto view, internal::FileIOForFile(io_, path, key_metadata));
  ICEBERG_UNWRAP_OR_FAIL(auto content, view->ReadFile(path, std::nullopt));
  EXPECT_EQ(content, "data");
  EXPECT_EQ(em_->decrypted_with, key_metadata);
  ICEBERG_UNWRAP_OR_FAIL(content, view->ReadFile(path, 2));
  EXPECT_EQ(content, "da");

  // The view opens only its own file, and cannot write
  auto other = CreateNewTempFilePath();
  ASSERT_THAT(io_->WriteFile(other, "other"), IsOk());
  EXPECT_THAT(view->NewInputFile(other), IsError(ErrorKind::kInvalidArgument));
  EXPECT_THAT(view->NewInputFile(other, 5), IsError(ErrorKind::kInvalidArgument));
  EXPECT_THAT(view->NewOutputFile(path), IsError(ErrorKind::kNotSupported));

  // Empty key metadata is still key metadata: the file is decrypted
  em_->decrypted_with.reset();
  ICEBERG_UNWRAP_OR_FAIL(view,
                         internal::FileIOForFile(io_, path, std::span<const uint8_t>{}));
  EXPECT_NE(view, io_);
  ICEBERG_UNWRAP_OR_FAIL(content, view->ReadFile(path, std::nullopt));
  EXPECT_EQ(em_->decrypted_with, std::vector<uint8_t>{});

  // An encrypted file cannot be read without an encryption manager
  EXPECT_THAT(internal::FileIOForFile(plain_io_, path, key_metadata),
              IsError(ErrorKind::kNotSupported));
}

TEST_F(EncryptingFileIOTest, ForwardsProperties) {
  auto plain = std::make_shared<StdFileIOWithProperties>();
  auto io = std::make_shared<EncryptingFileIO>(plain, em_);
  EXPECT_EQ(io->properties(), plain->properties());

  auto path = CreateNewTempFilePath();
  std::vector<uint8_t> key_metadata{1};
  ICEBERG_UNWRAP_OR_FAIL(auto view, internal::FileIOForFile(io, path, key_metadata));
  EXPECT_EQ(view->properties(), plain->properties());
}

TEST_F(EncryptingFileIOTest, NewEncryptingOutputFile) {
  auto* encrypting_io = EncryptingFileIO::From(io_);
  ASSERT_NE(encrypting_io, nullptr);

  auto path = CreateNewTempFilePath();
  ICEBERG_UNWRAP_OR_FAIL(auto encrypted, encrypting_io->NewEncryptingOutputFile(path));
  EXPECT_EQ(em_->encrypt_calls, 1);
  EXPECT_EQ(encrypted->encrypting_output_file().location(), path);
  EXPECT_EQ(encrypted->key_metadata().buffer(), (std::vector<uint8_t>{9, 9}));
}

TEST_F(EncryptingFileIOTest, DoesNotNest) {
  auto nested = std::make_shared<EncryptingFileIO>(io_, em_);
  EXPECT_EQ(nested->io(), plain_io_);
}

TEST_F(EncryptingFileIOTest, CombineReusesSameManager) {
  auto same = EncryptingFileIO::Combine(io_, em_);
  EXPECT_EQ(same, io_);

  auto other_em = std::make_shared<RecordingEncryptionManager>();
  auto other = EncryptingFileIO::Combine(io_, other_em);
  EXPECT_NE(other, io_);
  EXPECT_EQ(other->io(), plain_io_);
  EXPECT_EQ(other->encryption(), other_em);

  auto from_plain = EncryptingFileIO::Combine(plain_io_, em_);
  EXPECT_EQ(from_plain->io(), plain_io_);
}

}  // namespace iceberg
