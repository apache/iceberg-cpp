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

/// \file iceberg/encryption/standard_key_metadata.h
/// Key metadata of the standard Iceberg encryption scheme.

#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <vector>

#include "iceberg/encryption/encryption_key_metadata.h"
#include "iceberg/iceberg_export.h"
#include "iceberg/result.h"

namespace iceberg {

/// \brief Per-file key metadata of the standard encryption scheme.
///
/// Stored in the `key_metadata` field of data files, delete files and manifest files,
/// and (encrypted by a key encryption key) in the table metadata `encryption-keys` for
/// manifest lists.
///
/// The Iceberg table spec leaves the key metadata representation to the encryption
/// scheme; it mandates neither this encoding nor AES-GCM. The schema below follows
/// Java's standard scheme.
///
/// The serialized form is compatible with Java's StandardKeyMetadata: a one-byte schema
/// version (1) followed by an Avro binary encoded record with the fields
/// `encryption_key: bytes`, `aad_prefix: union{null, bytes}` and
/// `file_length: union{null, long}`.
class ICEBERG_EXPORT StandardKeyMetadata : public NativeEncryptionKeyMetadata {
 public:
  static constexpr uint8_t kV1 = 1;

  static Result<StandardKeyMetadata> Make(
      std::vector<uint8_t> encryption_key,
      std::optional<std::vector<uint8_t>> aad_prefix = std::nullopt,
      std::optional<int64_t> file_length = std::nullopt);

  /// \brief Parse serialized key metadata.
  static Result<StandardKeyMetadata> Parse(std::span<const uint8_t> buffer);

  /// \brief Serialize to the version-prefixed Avro binary form.
  std::vector<uint8_t> Serialize() const;

  /// \brief Return a copy with the given encrypted file length.
  Result<StandardKeyMetadata> WithFileLength(int64_t length) const;

  std::vector<uint8_t> buffer() const override { return Serialize(); }

  std::shared_ptr<EncryptionKeyMetadata> Copy() const override {
    return std::make_shared<StandardKeyMetadata>(*this);
  }

  std::span<const uint8_t> encryption_key() const override { return encryption_key_; }

  std::optional<std::span<const uint8_t>> aad_prefix() const override {
    if (!aad_prefix_.has_value()) {
      return std::nullopt;
    }
    return std::span<const uint8_t>(*aad_prefix_);
  }

  Result<std::optional<int64_t>> file_length() const override { return file_length_; }

  Result<std::shared_ptr<NativeEncryptionKeyMetadata>> CopyWithLength(
      int64_t length) const override;

  friend bool operator==(const StandardKeyMetadata& lhs, const StandardKeyMetadata& rhs) {
    return lhs.encryption_key_ == rhs.encryption_key_ &&
           lhs.aad_prefix_ == rhs.aad_prefix_ && lhs.file_length_ == rhs.file_length_;
  }

 private:
  StandardKeyMetadata(std::vector<uint8_t> encryption_key,
                      std::optional<std::vector<uint8_t>> aad_prefix,
                      std::optional<int64_t> file_length);

  std::vector<uint8_t> encryption_key_;
  std::optional<std::vector<uint8_t>> aad_prefix_;
  std::optional<int64_t> file_length_;
};

}  // namespace iceberg
