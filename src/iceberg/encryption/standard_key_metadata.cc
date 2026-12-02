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

#include "iceberg/encryption/standard_key_metadata.h"

#include <utility>

#include "iceberg/encryption/aes_gcm_internal.h"
#include "iceberg/util/macros.h"

namespace iceberg {

namespace {

void WriteLong(int64_t value, std::vector<uint8_t>& out) {
  // Avro zig-zag varint encoding
  auto n = (static_cast<uint64_t>(value) << 1) ^ static_cast<uint64_t>(value >> 63);
  while (n & ~0x7FULL) {
    out.push_back(static_cast<uint8_t>((n & 0x7F) | 0x80));
    n >>= 7;
  }
  out.push_back(static_cast<uint8_t>(n));
}

void WriteBytes(std::span<const uint8_t> bytes, std::vector<uint8_t>& out) {
  WriteLong(static_cast<int64_t>(bytes.size()), out);
  out.insert(out.end(), bytes.begin(), bytes.end());
}

class Decoder {
 public:
  explicit Decoder(std::span<const uint8_t> buffer) : buffer_(buffer) {}

  Result<int64_t> ReadLong() {
    uint64_t n = 0;
    int shift = 0;
    while (true) {
      if (pos_ >= buffer_.size()) {
        return Invalid("Truncated key metadata");
      }
      if (shift > 63) {
        return Invalid("Invalid varint in key metadata");
      }
      uint8_t b = buffer_[pos_++];
      n |= static_cast<uint64_t>(b & 0x7F) << shift;
      if ((b & 0x80) == 0) {
        break;
      }
      shift += 7;
    }
    return static_cast<int64_t>((n >> 1) ^ -(n & 1));
  }

  /// \brief Read a zig-zag varint, limited to the five bytes of an Avro int.
  Result<int32_t> ReadInt() {
    uint32_t n = 0;
    int shift = 0;
    while (true) {
      if (pos_ >= buffer_.size()) {
        return Invalid("Truncated key metadata");
      }
      if (shift > 28) {
        return Invalid("Invalid int varint in key metadata");
      }
      uint8_t b = buffer_[pos_++];
      n |= static_cast<uint32_t>(b & 0x7F) << shift;
      if ((b & 0x80) == 0) {
        break;
      }
      shift += 7;
    }
    return static_cast<int32_t>((n >> 1) ^ -(n & 1));
  }

  Result<std::vector<uint8_t>> ReadBytes() {
    ICEBERG_ASSIGN_OR_RAISE(auto length, ReadLong());
    if (length < 0 || std::cmp_greater(length, buffer_.size() - pos_)) {
      return Invalid("Invalid bytes length in key metadata: {}", length);
    }
    std::vector<uint8_t> bytes(buffer_.begin() + pos_, buffer_.begin() + pos_ + length);
    pos_ += length;
    return bytes;
  }

  /// \brief Read the branch index of a ["null", T] union; true if T is present.
  ///
  /// Avro encodes the branch index as an int, so this rejects the longer
  /// encodings that ReadLong accepts, as Java's readIndex does.
  Result<bool> ReadOptionalBranch() {
    ICEBERG_ASSIGN_OR_RAISE(auto branch, ReadInt());
    if (branch != 0 && branch != 1) {
      return Invalid("Invalid union branch in key metadata: {}", branch);
    }
    return branch == 1;
  }

 private:
  std::span<const uint8_t> buffer_;
  size_t pos_ = 0;
};

}  // namespace

StandardKeyMetadata::StandardKeyMetadata(std::vector<uint8_t> encryption_key,
                                         std::optional<std::vector<uint8_t>> aad_prefix,
                                         std::optional<int64_t> file_length)
    : encryption_key_(std::move(encryption_key)),
      aad_prefix_(std::move(aad_prefix)),
      file_length_(file_length) {}

Result<StandardKeyMetadata> StandardKeyMetadata::Make(
    std::vector<uint8_t> encryption_key, std::optional<std::vector<uint8_t>> aad_prefix,
    std::optional<int64_t> file_length) {
  ICEBERG_PRECHECK(encryption::IsValidAesKeyLength(encryption_key.size()),
                   "Invalid encryption key length: {} (must be 16, 24 or 32 bytes)",
                   encryption_key.size());
  ICEBERG_PRECHECK(!file_length.has_value() || *file_length >= 0,
                   "Encrypted file length must be nonnegative");
  return StandardKeyMetadata(std::move(encryption_key), std::move(aad_prefix),
                             file_length);
}

Result<StandardKeyMetadata> StandardKeyMetadata::Parse(std::span<const uint8_t> buffer) {
  if (buffer.empty()) {
    return Invalid("Empty key metadata");
  }
  if (buffer[0] != kV1) {
    return NotSupported("Unsupported key metadata schema version: {}",
                        static_cast<int>(buffer[0]));
  }

  Decoder decoder(buffer.subspan(1));
  ICEBERG_ASSIGN_OR_RAISE(auto encryption_key, decoder.ReadBytes());
  std::optional<std::vector<uint8_t>> aad_prefix;
  ICEBERG_ASSIGN_OR_RAISE(auto has_aad_prefix, decoder.ReadOptionalBranch());
  if (has_aad_prefix) {
    ICEBERG_ASSIGN_OR_RAISE(aad_prefix, decoder.ReadBytes());
  }
  std::optional<int64_t> file_length;
  ICEBERG_ASSIGN_OR_RAISE(auto has_file_length, decoder.ReadOptionalBranch());
  if (has_file_length) {
    ICEBERG_ASSIGN_OR_RAISE(file_length, decoder.ReadLong());
  }
  // Trailing bytes are ignored, matching Java, which decodes a single record.
  return StandardKeyMetadata(std::move(encryption_key), std::move(aad_prefix),
                             file_length);
}

std::vector<uint8_t> StandardKeyMetadata::Serialize() const {
  std::vector<uint8_t> out;
  out.push_back(kV1);
  WriteBytes(encryption_key_, out);
  if (aad_prefix_.has_value()) {
    WriteLong(1, out);
    WriteBytes(*aad_prefix_, out);
  } else {
    WriteLong(0, out);
  }
  if (file_length_.has_value()) {
    WriteLong(1, out);
    WriteLong(*file_length_, out);
  } else {
    WriteLong(0, out);
  }
  return out;
}

Result<StandardKeyMetadata> StandardKeyMetadata::WithFileLength(int64_t length) const {
  return Make(encryption_key_, aad_prefix_, length);
}

Result<std::shared_ptr<NativeEncryptionKeyMetadata>> StandardKeyMetadata::CopyWithLength(
    int64_t length) const {
  ICEBERG_ASSIGN_OR_RAISE(auto copy, WithFileLength(length));
  return std::make_shared<StandardKeyMetadata>(std::move(copy));
}

}  // namespace iceberg
