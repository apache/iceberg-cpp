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

#include <cstdint>
#include <memory>
#include <vector>

#include <avro/Stream.hh>

#include "iceberg/file_io.h"

namespace iceberg::avro {

/// \brief Adapts a FileIO input stream to the Avro input stream interface.
class AvroInputStream : public ::avro::SeekableInputStream {
 public:
  explicit AvroInputStream(std::unique_ptr<::iceberg::SeekableInputStream> input_stream,
                           int64_t buffer_size);

  ~AvroInputStream() override;

  /// \brief Returns some of available data.
  /// \return true if some data is available, false if no more data is available or an
  /// error has occurred.
  bool next(const uint8_t** data, size_t* len) override;

  /// \brief "Returns" back some of the data to the stream. The returned data must be less
  /// than what was obtained in the last call to next().
  void backup(size_t len) override;

  /// \brief Skips number of bytes specified by len.
  void skip(size_t len) override;

  /// \brief Returns the number of bytes read from this stream so far.
  /// All the bytes made available through next are considered to be used unless,
  /// returned back using backup.
  size_t byteCount() const override;

  /// \brief Seek to a specific position in the stream. This may invalidate pointers
  /// returned from next(). This will also reset byteCount() to the given
  /// position.
  void seek(int64_t position) override;

 private:
  std::unique_ptr<::iceberg::SeekableInputStream> input_stream_;
  const int64_t buffer_size_;
  std::vector<uint8_t> buffer_;
  size_t byte_count_ = 0;       // bytes read from the input stream
  size_t buffer_pos_ = 0;       // next position to read in the buffer
  size_t available_bytes_ = 0;  // bytes available in the buffer
};

}  // namespace iceberg::avro
