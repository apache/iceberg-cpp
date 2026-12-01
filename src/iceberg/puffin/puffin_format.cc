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

#include "iceberg/puffin/puffin_format.h"

#include <zstd.h>

#include <cstddef>
#include <limits>
#include <utility>
#include <vector>

#include "iceberg/util/endian.h"

namespace iceberg::puffin {

namespace {

// Returns (byte_index, bit_index) for a given flag within the 4-byte flags field.
constexpr std::pair<int, int> GetFlagPosition(PuffinFlag flag) {
  switch (flag) {
    case PuffinFlag::kFooterPayloadCompressed:
      return {0, 0};
  }
  std::unreachable();
}

}  // namespace

bool IsFlagSet(std::span<const uint8_t, 4> flags, PuffinFlag flag) {
  auto [byte_num, bit_num] = GetFlagPosition(flag);
  return (flags[byte_num] & (1 << bit_num)) != 0;
}

void SetFlag(std::span<uint8_t, 4> flags, PuffinFlag flag) {
  auto [byte_num, bit_num] = GetFlagPosition(flag);
  flags[byte_num] |= (1 << bit_num);
}

// TODO(zhaoxuan1994): Move compression logic to a unified codec interface.
Result<std::vector<std::byte>> Compress(PuffinCompressionCodec codec,
                                        std::span<const std::byte> input) {
  switch (codec) {
    case PuffinCompressionCodec::kNone:
      return std::vector<std::byte>(input.begin(), input.end());
    case PuffinCompressionCodec::kLz4:
      return NotSupported("LZ4 compression is not yet supported");
    case PuffinCompressionCodec::kZstd: {
      const size_t input_size = input.size();
      if (input_size > std::numeric_limits<int32_t>::max()) {
        // Matches Java, which rejects content sizes beyond the int range.
        return CompressError("Input size {} is too large to compress", input_size);
      }

      const size_t max_compressed_size = ZSTD_compressBound(input_size);
      std::vector<std::byte> output(max_compressed_size);
      // Match Java's default compression level, which is 3.
      const size_t compressed_size = ZSTD_compress(
          output.data(), output.size(), input.data(), input.size(), ZSTD_CLEVEL_DEFAULT);
      if (ZSTD_isError(compressed_size)) {
        return CompressError("Failed to compress data: {}",
                             ZSTD_getErrorName(compressed_size));
      }
      output.resize(compressed_size);
      return output;
    }
  }
  std::unreachable();
}

Result<std::vector<std::byte>> Decompress(PuffinCompressionCodec codec,
                                          std::span<const std::byte> input) {
  switch (codec) {
    case PuffinCompressionCodec::kNone:
      return std::vector<std::byte>(input.begin(), input.end());
    case PuffinCompressionCodec::kLz4:
      return NotSupported("LZ4 decompression is not yet supported");
    case PuffinCompressionCodec::kZstd: {
      if (input.size() < sizeof(uint32_t) ||
          ReadLittleEndian<uint32_t>(input.data()) != ZSTD_MAGICNUMBER) {
        return DecompressError("Compressed data is not a Zstandard frame");
      }
      const size_t compressed_frame_size =
          ZSTD_findFrameCompressedSize(input.data(), input.size());
      if (ZSTD_isError(compressed_frame_size)) {
        return DecompressError("Invalid Zstandard frame: {}",
                               ZSTD_getErrorName(compressed_frame_size));
      }
      if (compressed_frame_size != input.size()) {
        return DecompressError("Found {} bytes after the Zstandard frame",
                               input.size() - compressed_frame_size);
      }

      const uint64_t frame_size = ZSTD_getFrameContentSize(input.data(), input.size());
      if (frame_size == ZSTD_CONTENTSIZE_ERROR) {
        return DecompressError("Content size of the compressed data is invalid");
      }
      if (frame_size == ZSTD_CONTENTSIZE_UNKNOWN) {
        return DecompressError("Content size of the compressed data is unknown");
      }
      if (frame_size > std::numeric_limits<int32_t>::max()) {
        // Matches Java, which rejects content sizes beyond the int range.
        return DecompressError("Content size of the compressed data is too large");
      }

      std::vector<std::byte> output(frame_size);
      const size_t decompressed_size =
          ZSTD_decompress(output.data(), output.size(), input.data(), input.size());
      if (ZSTD_isError(decompressed_size)) {
        return DecompressError("Failed to decompress data: {}",
                               ZSTD_getErrorName(decompressed_size));
      }
      if (decompressed_size != frame_size) {
        return DecompressError("Decompressed size {} does not match the expected size {}",
                               decompressed_size, frame_size);
      }
      return output;
    }
  }
  std::unreachable();
}

}  // namespace iceberg::puffin
