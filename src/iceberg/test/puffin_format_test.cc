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

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <ostream>
#include <span>
#include <string_view>
#include <vector>

#include <gtest/gtest.h>

#include "iceberg/test/matchers.h"

namespace iceberg::puffin {

namespace {

std::vector<std::byte> ToBytes(std::span<const uint8_t> values) {
  std::vector<std::byte> bytes(values.size());
  std::ranges::transform(values, bytes.begin(),
                         [](uint8_t value) { return std::byte{value}; });
  return bytes;
}

std::vector<std::byte> ToBytes(std::string_view str) {
  return {reinterpret_cast<const std::byte*>(str.data()),
          reinterpret_cast<const std::byte*>(str.data() + str.size())};
}

// Every zstd frame starts with the magic number 0xFD2FB528 (little-endian).
constexpr std::array<uint8_t, 4> kZstdMagic = {0x28, 0xb5, 0x2f, 0xfd};

// "abcdefghi" compressed by Iceberg Java: the first blob of
// resources/puffin/v1/sample-metric-data-compressed-zstd.bin.
constexpr std::array<uint8_t, 22> kJavaZstdFrame = {
    0x28, 0xb5, 0x2f, 0xfd,  // magic number
    0x24,                    // descriptor: single segment, checksum
    0x09,                    // content size: 9
    0x49, 0x00, 0x00,        // block header: last, raw, 9 bytes
    'a',  'b',  'c',  'd',  'e', 'f', 'g', 'h', 'i',  // block content
    0x13, 0x5e, 0xb9, 0xdb,                           // content checksum
};

constexpr std::array<uint8_t, 18> kZstdFrameWithoutContentSize = {
    0x28, 0xb5, 0x2f, 0xfd,                           // magic number
    0x00,                                             // descriptor: no content size
    0x58,                                             // window descriptor: 2 MiB
    0x49, 0x00, 0x00,                                 // block header: last, raw, 9 bytes
    'a',  'b',  'c',  'd',  'e', 'f', 'g', 'h', 'i',  // block content
};

constexpr std::array<uint8_t, 9> kZstdHeaderClaiming2GiB = {
    0x28, 0xb5, 0x2f, 0xfd,  // magic number
    0xa0,                    // descriptor: single segment, 4-byte content size
    0x00, 0x00, 0x00, 0x80,  // content size: 0x80000000
};

constexpr std::array<uint8_t, 9> kEmptyZstdFrame = {
    0x28, 0xb5, 0x2f, 0xfd,  // magic number
    0x20,                    // descriptor: single segment
    0x00,                    // content size: 0
    0x01, 0x00, 0x00,        // block header: last, raw, 0 bytes
};

constexpr std::array<uint8_t, 11> kSkippableFrame = {
    0x50, 0x2a, 0x4d, 0x18,  // magic number of a skippable frame
    0x03, 0x00, 0x00, 0x00,  // frame size: 3
    'x',  'y',  'z',         // user data
};

std::vector<std::byte> Concat(std::vector<std::byte> head,
                              std::span<const std::byte> tail) {
  head.insert(head.end(), tail.begin(), tail.end());
  return head;
}

std::vector<std::byte> AllByteValues() {
  std::vector<std::byte> bytes(256);
  for (size_t i = 0; i < bytes.size(); ++i) {
    bytes[i] = static_cast<std::byte>(i);
  }
  return bytes;
}

std::vector<std::byte> RepetitiveBytes(size_t size) {
  std::vector<std::byte> bytes(size);
  for (size_t i = 0; i < size; ++i) {
    bytes[i] = static_cast<std::byte>(i % 7);
  }
  return bytes;
}

}  // namespace

TEST(PuffinFormatTest, FlagSetAndCheck) {
  std::array<uint8_t, 4> flags{};
  EXPECT_FALSE(IsFlagSet(flags, PuffinFlag::kFooterPayloadCompressed));

  SetFlag(flags, PuffinFlag::kFooterPayloadCompressed);
  EXPECT_TRUE(IsFlagSet(flags, PuffinFlag::kFooterPayloadCompressed));
}

struct MalformedZstdParam {
  const char* name;
  std::vector<std::byte> input;

  friend void PrintTo(const MalformedZstdParam& param, std::ostream* os) {
    *os << param.name << " (" << param.input.size() << " bytes)";
  }
};

std::vector<MalformedZstdParam> MalformedZstdInputs() {
  constexpr size_t kContentSizeIndex = 5;
  const auto frame = ToBytes(kJavaZstdFrame);
  auto truncated = frame;
  truncated.resize(12);
  auto smaller_content_size = frame;
  smaller_content_size[kContentSizeIndex] = std::byte{8};
  auto larger_content_size = frame;
  larger_content_size[kContentSizeIndex] = std::byte{10};
  auto bad_checksum = frame;
  bad_checksum.back() ^= std::byte{0xff};

  return {
      {.name = "empty_input", .input = {}},
      {.name = "not_a_frame", .input = ToBytes("not a zstd frame")},
      {.name = "no_content_size", .input = ToBytes(kZstdFrameWithoutContentSize)},
      {.name = "content_size_too_large", .input = ToBytes(kZstdHeaderClaiming2GiB)},
      {.name = "skippable_frame", .input = ToBytes(kSkippableFrame)},
      {.name = "skippable_frame_then_frame",
       .input = Concat(ToBytes(kSkippableFrame), frame)},
      {.name = "frame_then_skippable_frame",
       .input = Concat(frame, ToBytes(kSkippableFrame))},
      {.name = "frame_then_empty_frame",
       .input = Concat(frame, ToBytes(kEmptyZstdFrame))},
      {.name = "frame_then_3_garbage_bytes", .input = Concat(frame, ToBytes("xyz"))},
      {.name = "frame_then_8_garbage_bytes", .input = Concat(frame, ToBytes("garbage!"))},
      {.name = "truncated_frame", .input = truncated},
      {.name = "content_size_smaller_than_payload", .input = smaller_content_size},
      {.name = "content_size_larger_than_payload", .input = larger_content_size},
      {.name = "checksum_mismatch", .input = bad_checksum},
  };
}

class PuffinZstdMalformedInputTest : public ::testing::TestWithParam<MalformedZstdParam> {
};

TEST_P(PuffinZstdMalformedInputTest, DecompressReturnsError) {
  EXPECT_THAT(Decompress(PuffinCompressionCodec::kZstd, GetParam().input),
              IsError(ErrorKind::kDecompressError));
}

INSTANTIATE_TEST_SUITE_P(MalformedInputs, PuffinZstdMalformedInputTest,
                         ::testing::ValuesIn(MalformedZstdInputs()),
                         [](const ::testing::TestParamInfo<MalformedZstdParam>& info) {
                           return info.param.name;
                         });

struct ZstdRoundTripParam {
  const char* name;
  std::vector<std::byte> data;

  friend void PrintTo(const ZstdRoundTripParam& param, std::ostream* os) {
    *os << param.name << " (" << param.data.size() << " bytes)";
  }
};

class PuffinZstdRoundTripTest : public ::testing::TestWithParam<ZstdRoundTripParam> {};

TEST_P(PuffinZstdRoundTripTest, CompressThenDecompress) {
  const auto& data = GetParam().data;
  ICEBERG_UNWRAP_OR_FAIL(auto compressed, Compress(PuffinCompressionCodec::kZstd, data));
  ASSERT_GE(compressed.size(), kZstdMagic.size());
  EXPECT_TRUE(std::ranges::equal(std::span(compressed).first(kZstdMagic.size()),
                                 ToBytes(kZstdMagic)));

  ICEBERG_UNWRAP_OR_FAIL(auto decompressed,
                         Decompress(PuffinCompressionCodec::kZstd, compressed));
  EXPECT_EQ(decompressed, data);
}

INSTANTIATE_TEST_SUITE_P(
    ZstdInputs, PuffinZstdRoundTripTest,
    ::testing::Values(
        ZstdRoundTripParam{.name = "empty", .data = {}},
        ZstdRoundTripParam{.name = "short_text", .data = ToBytes("abcdefghi")},
        ZstdRoundTripParam{.name = "all_byte_values", .data = AllByteValues()},
        ZstdRoundTripParam{.name = "repetitive_1mib", .data = RepetitiveBytes(1 << 20)}),
    [](const ::testing::TestParamInfo<ZstdRoundTripParam>& info) {
      return info.param.name;
    });

}  // namespace iceberg::puffin
