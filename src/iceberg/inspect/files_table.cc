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

#include "iceberg/inspect/files_table.h"

#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <utility>

#include "iceberg/arrow_c_data_util_internal.h"
#include "iceberg/arrow_row_builder_internal.h"
#include "iceberg/inspect/files_table_util_internal.h"
#include "iceberg/inspect/metadata_partition_util_internal.h"
#include "iceberg/inspect/metadata_scan.h"
#include "iceberg/inspect/metadata_table_util_internal.h"
#include "iceberg/manifest/manifest_entry.h"
#include "iceberg/manifest/manifest_list.h"
#include "iceberg/manifest/manifest_reader.h"
#include "iceberg/schema.h"
#include "iceberg/schema_internal.h"
#include "iceberg/snapshot.h"
#include "iceberg/table.h"
#include "iceberg/table_metadata.h"
#include "iceberg/type.h"
#include "iceberg/util/macros.h"
#include "iceberg/util/stream.h"

namespace iceberg {
namespace {

// Each open task has its own cursor. Only open the next manifest when a batch
// needs more rows, including when the previous manifest ended on a batch boundary.
class FilesBatchSource final : public Stream<ArrowArray> {
 public:
  FilesBatchSource(internal::MetadataScanContext context, std::shared_ptr<FileIO> io,
                   int64_t batch_size)
      : context_(std::move(context)), io_(std::move(io)), batch_size_(batch_size) {}

  Status Init() {
    ICEBERG_PRECHECK(batch_size_ > 0, "Batch size must be positive");
    const auto& metadata = *context_.table_metadata;
    ICEBERG_ASSIGN_OR_RAISE(table_schema_, metadata.Schema());
    ICEBERG_ASSIGN_OR_RAISE(partition_type_, internal::UnifiedPartitionType(metadata));
    ICEBERG_ASSIGN_OR_RAISE(auto snapshot,
                            internal::ResolveMetadataTableSnapshot(metadata, context_));
    if (snapshot != nullptr) {
      snapshot_reader_.emplace(snapshot.get());
      ICEBERG_ASSIGN_OR_RAISE(manifests_, snapshot_reader_->Manifests(io_));
    }
    return {};
  }

  Status Close() {
    entries_.reset();
    return {};
  }

  Result<ArrowSchema> Schema() {
    ArrowSchema schema{};
    ICEBERG_RETURN_UNEXPECTED(ToArrowSchema(*context_.projected_schema, &schema));
    return schema;
  }

 protected:
  Result<std::optional<ArrowArray>> NextImpl() override {
    const auto& schema = *context_.projected_schema;
    const int32_t readable_metrics_id = context_.schema->fields().back().field_id();
    ICEBERG_ASSIGN_OR_RAISE(auto builder, ArrowRowBuilder::Make(schema));
    while (builder.num_rows() < batch_size_) {
      if (entries_ == nullptr) {
        if (manifests_.empty()) {
          break;
        }
        const auto& manifest = manifests_.front();
        ICEBERG_ASSIGN_OR_RAISE(spec_, context_.table_metadata->PartitionSpecById(
                                           manifest.partition_spec_id));
        ICEBERG_ASSIGN_OR_RAISE(
            auto reader, ManifestReader::Make(manifest, io_, table_schema_, spec_));
        ICEBERG_ASSIGN_OR_RAISE(entries_, reader->LiveEntriesStream());
        manifests_ = manifests_.subspan(1);
      }
      ICEBERG_ASSIGN_OR_RAISE(auto entry, entries_->Next());
      if (entry.has_value()) {
        ICEBERG_PRECHECK(entry->data_file != nullptr,
                         "Manifest contains an entry with no data file");
        ICEBERG_RETURN_UNEXPECTED(
            internal::AppendDataFile(builder, schema, *table_schema_, *partition_type_,
                                     readable_metrics_id, *spec_, *entry->data_file));
      } else {
        entries_.reset();
      }
    }
    if (builder.num_rows() == 0) {
      return std::nullopt;
    } else {
      ICEBERG_ASSIGN_OR_RAISE(auto batch, std::move(builder).Finish());
      return batch;
    }
  }

 private:
  const internal::MetadataScanContext context_;
  const std::shared_ptr<FileIO> io_;
  const int64_t batch_size_;
  std::shared_ptr<iceberg::Schema> table_schema_;
  std::shared_ptr<StructType> partition_type_;
  // The captured metadata owns the snapshot, and the reader owns the manifest list.
  std::optional<SnapshotReader> snapshot_reader_;
  std::span<const ManifestFile> manifests_;
  std::shared_ptr<PartitionSpec> spec_;
  ManifestEntryStreamPtr entries_;
};

}  // namespace

FilesTable::FilesTable(std::shared_ptr<const Table> table)
    : MetadataTable(std::move(table)) {}

FilesTable::~FilesTable() = default;

std::shared_ptr<Schema> FilesTable::schema() const {
  std::lock_guard lock(schema_mutex_);
  return schema_;
}

Result<std::unique_ptr<FilesTable>> FilesTable::Make(std::shared_ptr<const Table> table) {
  ICEBERG_PRECHECK(table != nullptr, "Table cannot be null");
  auto files = std::unique_ptr<FilesTable>(new FilesTable(std::move(table)));
  ICEBERG_RETURN_UNEXPECTED(files->SchemaForScan(*files->source_table()->metadata()));
  return files;
}

Result<std::shared_ptr<Schema>> FilesTable::SchemaForScan(
    const TableMetadata& metadata) const {
  ICEBERG_ASSIGN_OR_RAISE(auto table_schema, metadata.Schema());
  ICEBERG_ASSIGN_OR_RAISE(auto partition_type, internal::UnifiedPartitionType(metadata));
  ICEBERG_ASSIGN_OR_RAISE(auto schema,
                          internal::FilesTableSchema(*table_schema, partition_type));
  {
    std::lock_guard lock(schema_mutex_);
    schema_ = schema;
  }
  return schema;
}

Result<std::unique_ptr<MetadataScan>> FilesTable::MakeScan(
    internal::MetadataScanContext context, std::shared_ptr<FileIO> io) const {
  return internal::MakeSnapshotMetadataScan(std::move(context), std::move(io), ReadRows);
}

Result<ArrowArrayStream> FilesTable::ReadRows(
    const internal::MetadataScanContext& context, const std::shared_ptr<FileIO>& io,
    int64_t batch_size) {
  auto source = std::make_unique<FilesBatchSource>(context, io, batch_size);
  ICEBERG_RETURN_UNEXPECTED(source->Init());
  return MakeArrowArrayStream(std::move(source));
}

}  // namespace iceberg
