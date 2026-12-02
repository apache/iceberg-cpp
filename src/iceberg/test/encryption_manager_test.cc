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

#include <gtest/gtest.h>

#include "iceberg/encryption/encrypted_file.h"
#include "iceberg/encryption/encrypted_files.h"
#include "iceberg/encryption/encrypted_key.h"
#include "iceberg/table_properties.h"
#include "iceberg/test/logging_test_helpers.h"
#include "iceberg/test/matchers.h"
#include "iceberg/test/std_io.h"

namespace iceberg {
namespace {

class EncryptionManagerRegistryTest : public ::testing::Test {
 protected:
  void TearDown() override { EncryptionManagerRegistry::Register({}); }
};

TEST_F(EncryptionManagerRegistryTest, RegistersCustomFactoryWithoutKms) {
  std::vector<EncryptedKey> keys{
      {.key_id = "custom-key", .encrypted_key_metadata = "wrapped"}};
  auto properties = TableProperties::FromMap(
      {{"custom.property", "value"}, {"encryption.data-key-length", "custom"}});
  EXPECT_THAT(EncryptionManagerRegistry::Make(keys, properties, nullptr),
              IsError(ErrorKind::kNotSupported));

  auto custom = std::make_shared<PlaintextEncryptionManager>();
  EncryptionManagerRegistry::Register([&](const std::vector<EncryptedKey>& received_keys,
                                          const TableProperties& received_properties,
                                          std::shared_ptr<KeyManagementClient> kms_client)
                                          -> Result<std::shared_ptr<EncryptionManager>> {
    EXPECT_EQ(received_keys, keys);
    EXPECT_EQ(received_properties.configs(), properties.configs());
    EXPECT_EQ(kms_client, nullptr);
    return custom;
  });
  ICEBERG_UNWRAP_OR_FAIL(auto direct,
                         EncryptionManagerRegistry::Make(keys, properties, nullptr));
  EXPECT_EQ(direct, custom);

  custom.reset();
  EXPECT_THAT(EncryptionManagerRegistry::Make(keys, properties, nullptr),
              IsError(ErrorKind::kInvalidArgument));
}

TEST(PlaintextEncryptionManagerTest, RejectsNullFileHandles) {
  PlaintextEncryptionManager manager;
  std::vector<std::unique_ptr<EncryptedInputFile>> inputs(1);
  EXPECT_THAT(manager.Decrypt(std::move(inputs)), IsError(ErrorKind::kInvalidArgument));
  std::vector<std::unique_ptr<OutputFile>> outputs(1);
  EXPECT_THAT(manager.Encrypt(std::move(outputs)), IsError(ErrorKind::kInvalidArgument));
}

TEST(EncryptedFilesTest, RejectsNullArguments) {
  auto metadata = BaseEncryptionKeyMetadata::Empty();
  EXPECT_THAT(EncryptedFiles::EncryptedInput(nullptr, metadata),
              IsError(ErrorKind::kInvalidArgument));
  EXPECT_THAT(EncryptedFiles::EncryptedOutput(nullptr, metadata),
              IsError(ErrorKind::kInvalidArgument));
  EXPECT_THAT(
      EncryptedFiles::EncryptedInput(std::make_unique<test::StdInputFile>("in"), nullptr),
      IsError(ErrorKind::kInvalidArgument));
  EXPECT_THAT(EncryptedFiles::EncryptedOutput(
                  std::make_unique<test::StdOutputFile>("out"), nullptr),
              IsError(ErrorKind::kInvalidArgument));
}

TEST(PlaintextEncryptionManagerTest, WarnsWhenKeyMetadataIsPresent) {
  PlaintextEncryptionManager manager;
  auto logger = std::make_shared<CapturingLogger>();
  ScopedLogger bind(logger);
  auto present_empty =
      std::make_shared<BaseEncryptionKeyMetadata>(std::vector<uint8_t>{});
  for (const auto& metadata : {BaseEncryptionKeyMetadata::Empty(), present_empty}) {
    auto input = std::make_unique<test::StdInputFile>("in");
    auto* raw = input.get();
    ICEBERG_UNWRAP_OR_FAIL(auto encrypted,
                           EncryptedFiles::EncryptedInput(std::move(input), metadata));
    ICEBERG_UNWRAP_OR_FAIL(auto decrypted, manager.Decrypt(std::move(encrypted)));
    EXPECT_EQ(decrypted.get(), raw);
    EXPECT_EQ(logger->count(), metadata->has_value() ? 1u : 0u);
  }
  EXPECT_THAT(logger->records(), ::testing::ElementsAre(::testing::Field(
                                     &LogMessage::level, LogLevel::kWarn)));
}

TEST(BaseEncryptionKeyMetadataTest, DistinguishesAbsentFromEmpty) {
  auto absent = BaseEncryptionKeyMetadata::Empty();
  BaseEncryptionKeyMetadata empty(std::vector<uint8_t>{});
  EXPECT_FALSE(absent->has_value());
  EXPECT_TRUE(empty.has_value());
  EXPECT_TRUE(absent->buffer().empty());
  EXPECT_EQ(absent->buffer(), empty.buffer());
  EXPECT_FALSE(absent->Copy()->has_value());
  EXPECT_TRUE(empty.Copy()->has_value());

  BaseEncryptionKeyMetadata bytes(std::vector<uint8_t>{1, 2});
  EXPECT_EQ(bytes.Copy()->buffer(), bytes.buffer());
}

}  // namespace
}  // namespace iceberg
