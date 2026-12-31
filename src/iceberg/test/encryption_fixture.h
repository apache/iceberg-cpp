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

/// \file iceberg/test/encryption_fixture.h
/// Access to the encrypted table written by Java (test/resources/encryption/table).
///
/// The fixture was written by Java's EncryptedTableFixtureGenerator at
/// /tmp/iceberg-cpp-encryption-fixture/encrypted_table, with master key "keyA" of
/// Java's UnitestKMS. The Iceberg format v3 table contains four snapshots:
/// - Appended Parquet rows with IDs 0-4 (data-0.parquet).
/// - Appended Parquet rows with IDs 100-104.
/// - Appended Avro rows with IDs 200-202.
/// - Deleted ID 1 (position 1 in data-0.parquet) using a deletion vector.

#include <memory>
#include <string>

#include "iceberg/arrow/arrow_io_util.h"
#include "iceberg/encryption/encrypting_file_io.h"
#include "iceberg/encryption/encryption_util.h"
#include "iceberg/encryption/in_memory_kms.h"
#include "iceberg/file_io.h"
#include "iceberg/table_metadata.h"
#include "iceberg/table_properties.h"
#include "iceberg/test/test_resource.h"
#include "iceberg/util/macros.h"

namespace iceberg {

/// \brief A FileIO that maps a location prefix to another one.
class PrefixMappingFileIO : public FileIO {
 public:
  PrefixMappingFileIO(std::shared_ptr<FileIO> io, std::string from, std::string to)
      : io_(std::move(io)), from_(std::move(from)), to_(std::move(to)) {}

  Result<std::unique_ptr<InputFile>> NewInputFile(std::string location) override {
    return io_->NewInputFile(Map(location));
  }
  Result<std::unique_ptr<InputFile>> NewInputFile(std::string location,
                                                  size_t length) override {
    return io_->NewInputFile(Map(location), length);
  }
  Result<std::unique_ptr<OutputFile>> NewOutputFile(std::string location) override {
    return io_->NewOutputFile(Map(location));
  }
  Status DeleteFile(const std::string& location) override {
    return io_->DeleteFile(Map(location));
  }

 private:
  std::string Map(const std::string& location) const {
    return location.starts_with(from_) ? to_ + location.substr(from_.size()) : location;
  }

  std::shared_ptr<FileIO> io_;
  std::string from_;
  std::string to_;
};

/// \brief The Java fixture table and its plain and decrypting FileIOs.
struct JavaEncryptedTableFixture {
  std::shared_ptr<TableMetadata> metadata;
  /// Maps fixture paths to the test resources; no encryption.
  std::shared_ptr<FileIO> plain_io;
  /// plain_io with the table's encryption manager.
  std::shared_ptr<FileIO> io;

  static Result<JavaEncryptedTableFixture> Load() {
    JavaEncryptedTableFixture fixture;
    ICEBERG_ASSIGN_OR_RAISE(
        fixture.metadata,
        ReadTableMetadataFromResource("encryption/table/metadata/v5.metadata.json"));
    // The master key for "keyA" used by the Java fixture
    const std::vector<uint8_t> master_key_a = {'0', '1', '2', '3', '4', '5', '6', '7',
                                               '8', '9', '0', '1', '2', '3', '4', '5'};
    ICEBERG_ASSIGN_OR_RAISE(auto kms, InMemoryKms::Make({{"keyA", master_key_a}}));
    fixture.plain_io = std::make_shared<PrefixMappingFileIO>(
        arrow::MakeLocalFileIO(), fixture.metadata->location,
        GetResourcePath("encryption/table"));
    ICEBERG_ASSIGN_OR_RAISE(
        auto manager, EncryptionUtil::MakeEncryptionManager(
                          fixture.metadata->encryption_keys, fixture.metadata->properties,
                          std::move(kms)));
    ICEBERG_ASSIGN_OR_RAISE(
        fixture.io, EncryptingFileIO::Combine(fixture.plain_io, std::move(manager)));
    return fixture;
  }
};

}  // namespace iceberg
