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

/// \file iceberg/util/mumbling_bitmap_internal.h
/// Reader and writer for the Mumbling bitmap, the compressed bitmap format
/// used by v4 manifest deletion vectors.
///
/// Spec: https://github.com/apache/iceberg/blob/main/format/mumbling-spec.md
/// The spec is still a draft, so this header is internal and not installed:
/// it is not public API. The declarations are ICEBERG_EXPORT only so that the
/// tests and benchmarks can link against the shared library.

#include <array>
#include <cstddef>
#include <cstdint>
#include <span>
#include <vector>

#include "iceberg/iceberg_export.h"
#include "iceberg/result.h"

namespace iceberg {

/// \brief Decodes a PFOR-encoded array of unsigned bytes.
///
/// Implements "Appendix A: PFOR encoding for unsigned bytes" of the Mumbling
/// bitmap spec
/// (https://github.com/apache/iceberg/blob/main/format/mumbling-spec.md#appendix-a-pfor-encoding-for-unsigned-bytes),
/// which encodes the descriptor array. Values are encoded in
/// chunks of 256 values (the last chunk holds the remainder), each with a
/// 3-byte header, a bit-packed primary array, exception offsets and
/// bit-packed exception values.
///
/// \param data the encoded bytes; may extend past the encoded values.
/// \param out receives the decoded values; its size is the number of values.
///   `data` and `out` must not overlap.
/// \return the number of bytes read from `data`, or an `InvalidArgument`
/// error for:
///   - structural errors: a chunk header or chunk body that is truncated, a
///     primary bit width `b1` above 8, an exception bit width `b2` above
///     `8 - b1`, exceptions when `b1` is 8, or more exceptions than values
///     in the chunk;
///   - range errors: an exception offset outside the chunk, or a decoded
///     value (after adding the chunk's base `m`) above 255.
/// The padding bits that end each bit-packed array are ignored, not checked.
/// On error, the contents of `out` are unspecified.
ICEBERG_EXPORT Result<size_t> DecodePforBytes(std::span<const uint8_t> data,
                                              std::span<uint8_t> out);

/// \brief Encodes an array of unsigned bytes with PFOR (Appendix A).
///
/// Each chunk uses the primary bit width that minimizes its encoded size, as
/// the spec recommends; ties go to the larger width. Chunks whose best width
/// is 8 store the original values (`m` = 0). This matches the Java encoder
/// byte for byte.
ICEBERG_EXPORT std::vector<uint8_t> EncodePforBytes(std::span<const uint8_t> values);

class MutableMumblingBitmap;

/// \brief A read-only view of a serialized Mumbling bitmap (format version 1).
///
/// Positions are split into a container index (the most significant bits) and
/// an 8-bit position within a 256-bit container. Each container is either
/// sparse (0-31 sorted one-byte positions) or dense (a 32-byte bit set).
///
/// The view does not copy the bitmap: the serialized bytes must outlive it,
/// like the characters of a `std::string_view`. In v4 scan planning these are
/// the bytes of `manifest_info.dv` owned by the root manifest entry.
///
/// Make() checks everything that memory safety depends on (header limits,
/// the PFOR descriptor array, descriptor types and the container sizes against
/// the buffer), so the accessors cannot fail and never read out of bounds.
/// Like the Java reader, it does not check container contents: for input that
/// breaks the spec's content rules (unsorted sparse positions, dense
/// containers with fewer than 32 positions, a wrong header cardinality),
/// Contains() still reports whether the position is stored, and Cardinality()
/// returns the header value.
class ICEBERG_EXPORT MumblingBitmapView {
 public:
  /// \brief The only supported format version.
  static constexpr uint8_t kVersion = 1;
  /// \brief Maximum number of containers in a bitmap.
  static constexpr int32_t kMaxContainerCount = 8192;
  /// \brief Number of positions covered by one container.
  static constexpr int32_t kContainerSize = 256;
  /// \brief Maximum number of set positions (8192 containers of 256 bits).
  static constexpr int32_t kMaxCardinality = kMaxContainerCount * kContainerSize;

  /// \brief Creates a view of a serialized bitmap. `bytes` must outlive the
  /// view and must hold exactly one bitmap.
  static Result<MumblingBitmapView> Make(std::span<const uint8_t> bytes);

  /// \brief Returns true if `pos` is set. Positions that are negative or past
  /// the last container are never set.
  ///
  /// Inline so the common cases (out of range, empty or dense container) cost
  /// a few instructions in the caller's loop; only sparse containers are
  /// searched out of line.
  bool Contains(int64_t pos) const {
    if (pos < 0 || pos >= static_cast<int64_t>(containers_.size()) * kContainerSize) {
      return false;
    }
    const uint32_t ref = containers_[static_cast<size_t>(pos / kContainerSize)];
    const auto length = static_cast<uint8_t>(ref & kLengthMask);
    if (length == 0) {
      return false;
    }
    const auto pos_in_container = static_cast<uint8_t>(pos % kContainerSize);
    if (length == kDenseLength) {
      const uint8_t byte = containers_data_[(ref >> kOffsetShift) + pos_in_container / 8];
      return ((byte >> (7 - pos_in_container % 8)) & 1) != 0;
    }
    return SparseContains(ref, pos_in_container);
  }

  /// \brief Returns the number of set positions, as stored in the header.
  int64_t Cardinality() const { return cardinality_; }

 private:
  // Each entry of `containers_` packs a container's byte offset in
  // `containers_data_` (upper bits) with its length in bytes (low 8 bits):
  // 0-31 for a sparse container, or kDenseLength for a dense one.
  static constexpr uint32_t kOffsetShift = 8;
  static constexpr uint32_t kLengthMask = 0xFF;
  static constexpr uint8_t kDenseLength = 32;

  friend class MutableMumblingBitmap;

  MumblingBitmapView() = default;

  // Searches the sparse container described by `ref`.
  bool SparseContains(uint32_t ref, uint8_t pos_in_container) const;

  std::vector<uint32_t> containers_;
  // The container section of the caller's buffer (not owned).
  std::span<const uint8_t> containers_data_;
  int64_t cardinality_ = 0;
};

/// \brief A mutable Mumbling bitmap that serializes to format version 1.
///
/// Matches Java's `MutableBitmap`: positions can be set but not cleared, and
/// Serialize() writes the same bytes as the Java writer. A container with
/// fewer than 32 positions is written sparse, otherwise dense. The bitmap has
/// as many containers as the highest set position needs.
class ICEBERG_EXPORT MutableMumblingBitmap {
 public:
  /// \brief Sets `pos`. Returns true if it was not already set, or an
  /// `InvalidArgument` error if `pos` is outside [0, kMaxCardinality).
  Result<bool> Set(int64_t pos);

  /// \brief Sets every position stored in `bitmap` (a union).
  ///
  /// The two bitmaps don't need the same number of containers. Positions
  /// beyond this bitmap's last container extend it, and the result has as
  /// many containers as the highest set position in either needs. Empty
  /// containers at the end of `bitmap` add nothing.
  void Merge(const MumblingBitmapView& bitmap);

  /// \brief Returns the serialized bitmap.
  std::vector<uint8_t> Serialize() const;

 private:
  // A 256-bit container, stored in the dense layout of the spec (the most
  // significant bit of byte 0 is position 0).
  struct Container {
    std::array<uint8_t, 32> bits{};
    int32_t cardinality = 0;
  };

  // Sets `pos_in_container` in `container`; returns true if it was not set.
  bool SetInContainer(Container& container, uint8_t pos_in_container);

  // Returns the container at `index`, adding an empty one if needed.
  Container& GetOrAddContainer(int32_t index);

  // Adds an empty container at `index`, which must not have one yet. Leaves
  // the bitmap unchanged if an allocation throws.
  Container& AddContainer(int32_t index);

  // For each container index up to the highest one in use, the position of
  // its container in `containers_`, or -1 if it's empty.
  std::vector<int32_t> slots_;
  // Non-empty containers, in the order they were added.
  std::vector<Container> containers_;
  int64_t cardinality_ = 0;
};

}  // namespace iceberg
