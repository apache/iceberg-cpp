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

#include "iceberg/data/rolling_file_writer.h"

#include <algorithm>
#include <format>
#include <iterator>
#include <ranges>
#include <utility>

#include "iceberg/arrow_c_data_guard_internal.h"
#include "iceberg/location_provider.h"
#include "iceberg/partition_spec.h"
#include "iceberg/table_properties.h"
#include "iceberg/util/error_util_internal.h"
#include "iceberg/util/macros.h"
#include "iceberg/util/property_util.h"
#include "iceberg/util/uuid.h"

namespace iceberg {

class RollingFileWriter::Impl {
 public:
  Impl(WriterFactory factory, int64_t target)
      : factory_(std::move(factory)), target_(target) {}

  Status Write(ArrowArray* data) {
    ICEBERG_PRECHECK(data && data->release, "Expected a live Arrow record batch");
    internal::ArrowArrayGuard guard(data);
    ICEBERG_RETURN_UNEXPECTED(status_);
    ICEBERG_PRECHECK(!closed_, "Cannot write to a closed rolling writer");
    status_ = internal::CatchExceptions("Failed to write batch",
                                        [&] { return WriteBatch(data); });
    return status_;
  }

  Status Close() {
    if (!closed_) {
      closed_ = true;
      if (status_) {
        status_ = internal::CatchExceptions("Failed to finalize file",
                                            [this] { return FinishFile(); });
      } else if (writer_) {
        internal::LogAndIgnoreFailure("Rolling writer cleanup",
                                      [this] { return writer_->Close(); });
        writer_.reset();
      }
    }
    return status_;
  }

  Result<WriteResult> Metadata() const {
    ICEBERG_PRECHECK(closed_, "Close the rolling writer before requesting metadata");
    return result_;
  }

 private:
  Status WriteBatch(ArrowArray* data) {
    ICEBERG_PRECHECK(data->length >= 0, "Invalid Arrow batch length");
    if (data->length == 0) {
      return {};
    }

    if (writer_) {
      ICEBERG_ASSIGN_OR_RAISE(auto length, writer_->Length());
      if (length >= target_) {
        ICEBERG_RETURN_UNEXPECTED(FinishFile());
      }
    }
    if (!writer_) {
      ICEBERG_ASSIGN_OR_RAISE(writer_, factory_());
      ICEBERG_PRECHECK(writer_ != nullptr, "Writer factory returned a null writer");
    }
    return writer_->Write(data);
  }

  Status FinishFile() {
    if (!writer_) {
      return {};
    }
    // Release this writer even if collecting its final metrics fails.
    auto writer = std::move(writer_);
    ICEBERG_RETURN_UNEXPECTED(writer->Close());
    ICEBERG_ASSIGN_OR_RAISE(auto file, writer->Metadata());
    std::ranges::move(file.data_files, std::back_inserter(result_.data_files));
    std::ranges::move(file.referenced_data_files,
                      std::back_inserter(result_.referenced_data_files));
    std::ranges::move(file.rewritten_delete_files,
                      std::back_inserter(result_.rewritten_delete_files));
    return {};
  }

  WriterFactory factory_;
  int64_t target_;
  std::unique_ptr<FileWriter> writer_;
  WriteResult result_;
  Status status_;
  bool closed_ = false;
};

RollingFileWriter::RollingFileWriter(std::unique_ptr<Impl> impl)
    : impl_(std::move(impl)) {}
RollingFileWriter::~RollingFileWriter() = default;

Result<std::unique_ptr<RollingFileWriter>> RollingFileWriter::Make(
    WriterFactory factory, int64_t target_file_size_bytes) {
  ICEBERG_PRECHECK(factory, "A writer factory is required");
  ICEBERG_PRECHECK(target_file_size_bytes > 0, "{} must be positive, got {}",
                   TableProperties::kWriteTargetFileSizeBytes.key(),
                   target_file_size_bytes);
  return std::unique_ptr<RollingFileWriter>(new RollingFileWriter(
      std::make_unique<Impl>(std::move(factory), target_file_size_bytes)));
}

Result<std::unique_ptr<RollingFileWriter>> RollingFileWriter::MakeDataWriter(
    DataWriterOptions options, std::shared_ptr<LocationProvider> locations) {
  ICEBERG_PRECHECK(locations != nullptr, "Location provider is required");
  const auto& property = TableProperties::kWriteTargetFileSizeBytes;
  ICEBERG_ASSIGN_OR_RAISE(
      auto target, PropertyUtil::PropertyAsInt64(options.properties, property.key(),
                                                 property.value()));
  return Make(
      [options = std::move(options), locations = std::move(locations)]() mutable
          -> Result<std::unique_ptr<FileWriter>> {
        auto name =
            std::format("{}.{}", Uuid::GenerateV4().ToString(), ToString(options.format));
        if (options.spec && !options.spec->IsUnpartitioned()) {
          ICEBERG_ASSIGN_OR_RAISE(
              options.path,
              locations->NewDataLocation(*options.spec, options.partition, name));
        } else {
          options.path = locations->NewDataLocation(name);
        }
        return DataWriter::Make(options);
      },
      target);
}

Status RollingFileWriter::Write(ArrowArray* data) { return impl_->Write(data); }
Result<int64_t> RollingFileWriter::Length() const {
  return NotSupported("Rolling writers have no single file length");
}
Status RollingFileWriter::Close() { return impl_->Close(); }
Result<WriteResult> RollingFileWriter::Metadata() { return impl_->Metadata(); }

}  // namespace iceberg
