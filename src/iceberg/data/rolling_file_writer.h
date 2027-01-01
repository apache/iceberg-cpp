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

#include <functional>
#include <memory>

#include "iceberg/data/data_writer.h"
#include "iceberg/data/writer.h"

namespace iceberg {

/// Rolls a single partition's output between non-empty record batches.
/// The next batch starts a new file when the current length reaches or exceeds the
/// target. Empty input produces no files.
class ICEBERG_DATA_EXPORT RollingFileWriter final : public FileWriter {
 public:
  using WriterFactory = std::function<Result<std::unique_ptr<FileWriter>>()>;

  /// The factory must open a writer at a fresh location on every invocation.
  static Result<std::unique_ptr<RollingFileWriter>> Make(WriterFactory factory,
                                                         int64_t target_file_size_bytes);

  /// Make data writers using the options' writing spec and partition, and the
  /// write.target-file-size-bytes property (default 512 MiB). The writer ignores
  /// options.path and uses the location provider to generate a path for each file.
  static Result<std::unique_ptr<RollingFileWriter>> MakeDataWriter(
      DataWriterOptions options, std::shared_ptr<LocationProvider> locations);

  ~RollingFileWriter() override;
  /// Forwards each non-empty Arrow record batch to one file without splitting it.
  /// For sliced batches, keep the root offset at zero and use column offsets.
  Status Write(ArrowArray* data) override;
  Result<int64_t> Length() const override;
  Status Close() override;

  /// After Close() returns, lists files finalized successfully in write order.
  /// If Write() or Close() failed, use these files only for cleanup. Never commit
  /// a partial result.
  Result<WriteResult> Metadata() override;

 private:
  class Impl;
  explicit RollingFileWriter(std::unique_ptr<Impl> impl);
  std::unique_ptr<Impl> impl_;
};

}  // namespace iceberg
