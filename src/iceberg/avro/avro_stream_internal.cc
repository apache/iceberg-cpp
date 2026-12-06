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

#include "avro_stream_internal.h"

#include <format>

#include <arrow/result.h>

#include "iceberg/exception.h"

namespace iceberg::avro {

AvroInputStream::AvroInputStream(
    std::shared_ptr<arrow::io::RandomAccessFile> input_stream, int64_t buffer_size)
    : input_stream_(std::move(input_stream)), buffer_(buffer_size) {}

AvroInputStream::~AvroInputStream() = default;

bool AvroInputStream::next(const uint8_t** data, size_t* len) {
  if (read_error_->skip_reads) {
    return false;
  }
  // Return all unconsumed data in the buffer
  if (buffer_pos_ < available_bytes_) {
    *data = buffer_.data() + buffer_pos_;
    *len = available_bytes_ - buffer_pos_;
    byte_count_ += available_bytes_ - buffer_pos_;
    buffer_pos_ = available_bytes_;
    return true;
  }

  // Read from the input stream when the buffer is empty
  auto result = input_stream_->Read(buffer_.size(), buffer_.data());
  // Avro requires returning false on both an error and the end of the stream, so the
  // error is kept for the reader to report.
  if (!result.ok()) {
    if (read_error_->status.ok()) {
      read_error_->status = result.status();
      read_error_->position = byte_count_;
    }
    return false;
  }
  if (result.ValueUnsafe() <= 0) {
    return false;
  }
  available_bytes_ = result.ValueUnsafe();
  buffer_pos_ = 0;

  // Return the whole buffer
  *data = buffer_.data();
  *len = available_bytes_;
  byte_count_ += available_bytes_;
  buffer_pos_ = available_bytes_;

  return true;
}

void AvroInputStream::backup(size_t len) {
  ICEBERG_CHECK_OR_DIE(len <= buffer_pos_,
                       "Cannot backup {} bytes, only {} bytes available", len,
                       buffer_pos_);

  buffer_pos_ -= len;
  byte_count_ -= len;
}

void AvroInputStream::skip(size_t len) {
  // The range to skip is within the buffer
  if (buffer_pos_ + len <= available_bytes_) {
    buffer_pos_ += len;
    byte_count_ += len;
    return;
  }

  SeekTo(byte_count_ + len);
}

size_t AvroInputStream::byteCount() const { return byte_count_; }

void AvroInputStream::seek(int64_t position) {
  // Avro seeks to start reading elsewhere, for example to the start of a split after
  // reading the first block, so a failure of the reads before it does not matter,
  // and reads resume.
  *read_error_ = {};
  SeekTo(position);
}

void AvroInputStream::SeekTo(int64_t position) {
  auto status = input_stream_->Seek(position);
  ICEBERG_CHECK_OR_DIE(status.ok(), "Failed to seek to {}, got {}", position,
                       status.ToString());

  buffer_pos_ = 0;
  available_bytes_ = 0;
  byte_count_ = position;
}

AvroOutputStream::AvroOutputStream(std::shared_ptr<arrow::io::OutputStream> output_stream,
                                   int64_t buffer_size)
    : output_stream_(std::move(output_stream)), buffer_(buffer_size) {}

AvroOutputStream::~AvroOutputStream() = default;

bool AvroOutputStream::next(uint8_t** data, size_t* len) {
  if (buffer_pos_ > 0) {
    flush();
  }

  *data = buffer_.data();
  *len = buffer_.size();
  buffer_pos_ = buffer_.size();  // Assume all will be used until backup is called

  return true;
}

void AvroOutputStream::backup(size_t len) {
  ICEBERG_CHECK_OR_DIE(len <= buffer_pos_,
                       "Cannot backup {} bytes, only {} bytes available", len,
                       buffer_pos_);
  buffer_pos_ -= len;
}

uint64_t AvroOutputStream::byteCount() const { return flushed_bytes_ + buffer_pos_; }

void AvroOutputStream::flush() {
  if (buffer_pos_ > 0) {
    auto status = output_stream_->Write(buffer_.data(), buffer_pos_);
    ICEBERG_CHECK_OR_DIE(status.ok(), "Write failed {}", status.ToString());
    flushed_bytes_ += buffer_pos_;
    buffer_pos_ = 0;
  }
  auto status = output_stream_->Flush();
  ICEBERG_CHECK_OR_DIE(status.ok(), "Flush failed {}", status.ToString());
}

const std::shared_ptr<::arrow::io::OutputStream>& AvroOutputStream::arrow_output_stream()
    const {
  return output_stream_;
}

}  // namespace iceberg::avro
