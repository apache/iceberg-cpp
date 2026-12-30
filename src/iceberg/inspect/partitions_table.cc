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

#include "iceberg/inspect/partitions_table.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <ranges>
#include <span>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "iceberg/arrow_row_builder_internal.h"
#include "iceberg/expression/literal.h"
#include "iceberg/inspect/metadata_partition_util_internal.h"
#include "iceberg/inspect/metadata_scan_util_internal.h"
#include "iceberg/inspect/metadata_table_util_internal.h"
#include "iceberg/manifest/manifest_entry.h"
#include "iceberg/manifest/manifest_list.h"
#include "iceberg/manifest/manifest_reader.h"
#include "iceberg/partition_spec.h"
#include "iceberg/row/partition_values.h"
#include "iceberg/schema.h"
#include "iceberg/schema_field.h"
#include "iceberg/snapshot.h"
#include "iceberg/table.h"
#include "iceberg/table_metadata.h"
#include "iceberg/type.h"
#include "iceberg/util/macros.h"

namespace iceberg {
namespace {

constexpr int32_t kPartitionFieldId = 1;
constexpr int32_t kRecordCountFieldId = 2;
constexpr int32_t kFileCountFieldId = 3;
constexpr int32_t kSpecIdFieldId = 4;
constexpr int32_t kPositionDeleteRecordCountFieldId = 5;
constexpr int32_t kPositionDeleteFileCountFieldId = 6;
constexpr int32_t kEqualityDeleteRecordCountFieldId = 7;
constexpr int32_t kEqualityDeleteFileCountFieldId = 8;
constexpr int32_t kLastUpdatedAtFieldId = 9;
constexpr int32_t kLastUpdatedSnapshotIdFieldId = 10;
constexpr int32_t kTotalDataFileSizeFieldId = 11;

struct PartitionKey {
  PartitionValues values;
  // A missing partition field and a present NULL have identical projected values.
  std::vector<int32_t> projected_field_ids;

  bool operator==(const PartitionKey& other) const {
    if (projected_field_ids != other.projected_field_ids ||
        values.num_fields() != other.values.num_fields()) {
      return false;
    }
    for (size_t index = 0; index < values.num_fields(); ++index) {
      const auto& lhs = values.values()[index];
      const auto& rhs = other.values.values()[index];
      if (lhs.IsNull() || rhs.IsNull()) {
        if (lhs.IsNull() != rhs.IsNull()) {
          return false;
        }
      } else if (!(lhs.IsNaN() && rhs.IsNaN()) && lhs != rhs) {
        return false;
      }
    }
    return true;
  }
};

struct PartitionKeyHash {
  size_t operator()(const PartitionKey& key) const noexcept {
    size_t result = 17;
    for (const auto& value : key.values.values()) {
      const size_t value_hash =
          value.IsNaN() ? 0x7ff8000000000000ULL : LiteralHash{}(value);
      result = result * 37 + value_hash;
    }
    for (const auto field_id : key.projected_field_ids) {
      result = result * 37 + static_cast<size_t>(field_id);
    }
    return result;
  }
};

std::vector<int32_t> ProjectedFieldIds(const StructType& partition_type,
                                       const PartitionSpec& spec) {
  std::vector<int32_t> field_ids;
  for (const auto& field : partition_type.fields()) {
    if (std::ranges::any_of(spec.fields(), [field_id = field.field_id()](
                                               const PartitionField& spec_field) {
          return spec_field.field_id() == field_id;
        })) {
      field_ids.push_back(field.field_id());
    }
  }
  return field_ids;
}

struct PartitionStats {
  PartitionStats(PartitionValues values, int32_t spec_id)
      : partition(std::move(values)), spec_id(spec_id) {}

  PartitionValues partition;
  int32_t spec_id;
  int64_t data_record_count = 0;
  int32_t data_file_count = 0;
  int64_t data_file_size = 0;
  int64_t position_delete_record_count = 0;
  int32_t position_delete_file_count = 0;
  int64_t equality_delete_record_count = 0;
  int32_t equality_delete_file_count = 0;
  std::optional<TimePointMs> last_updated_at;
  std::optional<int64_t> last_updated_snapshot_id;
};

struct PartitionRow {
  const PartitionStats& stats;
  const StructType& partition_type;
  std::span<const size_t> projected_partition_positions;
};

template <auto Field>
Status AppendStat(ArrowArray* array, const PartitionRow& row) {
  return AppendInt(array, row.stats.*Field);
}

constexpr std::array<internal::MetadataTableColumn<PartitionRow>, 11> kPartitionColumns =
    {{
        {.field_id = kPartitionFieldId,
         .append =
             [](ArrowArray* array, const PartitionRow& row) {
               return AppendPartitionValues(array, row.partition_type,
                                            row.stats.partition,
                                            row.projected_partition_positions);
             }},
        {.field_id = kSpecIdFieldId, .append = AppendStat<&PartitionStats::spec_id>},
        {.field_id = kRecordCountFieldId,
         .append = AppendStat<&PartitionStats::data_record_count>},
        {.field_id = kFileCountFieldId,
         .append = AppendStat<&PartitionStats::data_file_count>},
        {.field_id = kTotalDataFileSizeFieldId,
         .append = AppendStat<&PartitionStats::data_file_size>},
        {.field_id = kPositionDeleteRecordCountFieldId,
         .append = AppendStat<&PartitionStats::position_delete_record_count>},
        {.field_id = kPositionDeleteFileCountFieldId,
         .append = AppendStat<&PartitionStats::position_delete_file_count>},
        {.field_id = kEqualityDeleteRecordCountFieldId,
         .append = AppendStat<&PartitionStats::equality_delete_record_count>},
        {.field_id = kEqualityDeleteFileCountFieldId,
         .append = AppendStat<&PartitionStats::equality_delete_file_count>},
        {.field_id = kLastUpdatedAtFieldId,
         .append =
             [](ArrowArray* array, const PartitionRow& row) {
               const auto& timestamp = row.stats.last_updated_at;
               if (!timestamp.has_value()) {
                 return AppendNull(array);
               }
               return AppendInt(array,
                                std::chrono::duration_cast<std::chrono::microseconds>(
                                    timestamp->time_since_epoch())
                                    .count());
             }},
        {.field_id = kLastUpdatedSnapshotIdFieldId,
         .append =
             [](ArrowArray* array, const PartitionRow& row) {
               const auto& id = row.stats.last_updated_snapshot_id;
               return id.has_value() ? AppendInt(array, *id) : AppendNull(array);
             }},
    }};

void UpdateCounts(PartitionStats& partition, const DataFile& file) {
  switch (file.content) {
    case DataFile::Content::kData:
      partition.data_record_count += file.record_count;
      ++partition.data_file_count;
      partition.data_file_size += file.file_size_in_bytes;
      break;
    case DataFile::Content::kPositionDeletes:
      partition.position_delete_record_count += file.record_count;
      ++partition.position_delete_file_count;
      break;
    case DataFile::Content::kEqualityDeletes:
      partition.equality_delete_record_count += file.record_count;
      ++partition.equality_delete_file_count;
      break;
  }
}

}  // namespace

PartitionsTable::PartitionsTable(std::shared_ptr<const Table> table)
    : MetadataTable(std::move(table)) {}

PartitionsTable::~PartitionsTable() = default;

std::shared_ptr<Schema> PartitionsTable::schema() const {
  std::lock_guard lock(schema_mutex_);
  return schema_;
}

Result<std::unique_ptr<PartitionsTable>> PartitionsTable::Make(
    std::shared_ptr<const Table> table) {
  ICEBERG_PRECHECK(table != nullptr, "Table cannot be null");
  auto partitions =
      std::unique_ptr<PartitionsTable>(new PartitionsTable(std::move(table)));
  ICEBERG_RETURN_UNEXPECTED(
      partitions->SchemaForScan(*partitions->source_table()->metadata()));
  return partitions;
}

Result<std::shared_ptr<Schema>> PartitionsTable::SchemaForScan(
    const TableMetadata& metadata) const {
  ICEBERG_ASSIGN_OR_RAISE(auto partition_type, internal::UnifiedPartitionType(metadata));

  std::vector<SchemaField> fields;
  if (!partition_type->fields().empty()) {
    fields.push_back(
        SchemaField::MakeRequired(kPartitionFieldId, "partition", partition_type));
    fields.push_back(SchemaField::MakeRequired(kSpecIdFieldId, "spec_id", int32()));
  }
  fields.push_back(
      SchemaField::MakeRequired(kRecordCountFieldId, "record_count", int64()));
  fields.push_back(SchemaField::MakeRequired(kFileCountFieldId, "file_count", int32()));
  fields.push_back(SchemaField::MakeRequired(kTotalDataFileSizeFieldId,
                                             "total_data_file_size_in_bytes", int64()));
  fields.push_back(SchemaField::MakeRequired(kPositionDeleteRecordCountFieldId,
                                             "position_delete_record_count", int64()));
  fields.push_back(SchemaField::MakeRequired(kPositionDeleteFileCountFieldId,
                                             "position_delete_file_count", int32()));
  fields.push_back(SchemaField::MakeRequired(kEqualityDeleteRecordCountFieldId,
                                             "equality_delete_record_count", int64()));
  fields.push_back(SchemaField::MakeRequired(kEqualityDeleteFileCountFieldId,
                                             "equality_delete_file_count", int32()));
  fields.push_back(SchemaField::MakeOptional(kLastUpdatedAtFieldId, "last_updated_at",
                                             timestamp_tz()));
  fields.push_back(SchemaField::MakeOptional(kLastUpdatedSnapshotIdFieldId,
                                             "last_updated_snapshot_id", int64()));

  auto schema = std::make_shared<Schema>(std::move(fields));
  {
    std::lock_guard lock(schema_mutex_);
    schema_ = schema;
  }
  return schema;
}

Result<std::unique_ptr<MetadataScan>> PartitionsTable::MakeScan(
    internal::MetadataScanContext context, std::shared_ptr<FileIO> io) const {
  return internal::MakeSnapshotMetadataScan(std::move(context), std::move(io), ReadRows,
                                            kPartitionFieldId);
}

Result<ArrowArrayStream> PartitionsTable::ReadRows(
    const internal::MetadataScanContext& context, const std::shared_ptr<FileIO>& io,
    int64_t batch_size) {
  ICEBERG_ASSIGN_OR_RAISE(auto partition_type,
                          internal::UnifiedPartitionType(*context.table_metadata));
  ICEBERG_ASSIGN_OR_RAISE(auto snapshot, internal::ResolveMetadataTableSnapshot(
                                             *context.table_metadata, context));
  std::vector<PartitionStats> partitions;
  std::unordered_map<PartitionKey, size_t, PartitionKeyHash> positions;
  TableMetadataCache metadata_cache(context.table_metadata.get());
  ICEBERG_ASSIGN_OR_RAISE(auto snapshots, metadata_cache.GetSnapshotsById());
  const auto& snapshots_by_id = snapshots.get();
  auto add_entry = [&](const ManifestEntry& entry, const PartitionSpec& spec,
                       const std::vector<int32_t>& projected_field_ids) -> Status {
    ICEBERG_PRECHECK(entry.data_file != nullptr,
                     "Manifest contains an entry with no data file");
    ICEBERG_ASSIGN_OR_RAISE(auto partition_values,
                            internal::ProjectPartitionValues(*partition_type, spec,
                                                             entry.data_file->partition));
    PartitionKey key{.values = std::move(partition_values),
                     .projected_field_ids = projected_field_ids};
    auto [position, inserted] = positions.try_emplace(key, partitions.size());
    if (inserted) {
      partitions.emplace_back(std::move(key.values), spec.spec_id());
    }
    auto& partition = partitions[position->second];
    UpdateCounts(partition, *entry.data_file);

    if (entry.snapshot_id.has_value()) {
      auto snapshot_iter = snapshots_by_id.find(*entry.snapshot_id);
      if (snapshot_iter == snapshots_by_id.end()) {
        return {};
      }
      const auto& file_snapshot = snapshot_iter->second;
      if (file_snapshot != nullptr &&
          (!partition.last_updated_at.has_value() ||
           file_snapshot->timestamp_ms > *partition.last_updated_at)) {
        partition.spec_id = spec.spec_id();
        partition.last_updated_at = file_snapshot->timestamp_ms;
        partition.last_updated_snapshot_id = file_snapshot->snapshot_id;
      }
    }
    return {};
  };

  if (snapshot != nullptr) {
    ICEBERG_ASSIGN_OR_RAISE(auto schema, context.table_metadata->Schema());
    SnapshotReader snapshot_reader(snapshot.get());
    ICEBERG_ASSIGN_OR_RAISE(auto manifests, snapshot_reader.Manifests(io));
    const std::vector<std::string> columns{"content", "partition", "record_count",
                                           "file_size_in_bytes"};
    for (const auto& manifest : manifests) {
      ICEBERG_ASSIGN_OR_RAISE(auto spec, context.table_metadata->PartitionSpecById(
                                             manifest.partition_spec_id));
      const auto projected_field_ids = ProjectedFieldIds(*partition_type, *spec);
      ICEBERG_ASSIGN_OR_RAISE(auto reader,
                              ManifestReader::Make(manifest, io, schema, spec));
      ICEBERG_ASSIGN_OR_RAISE(auto entries, reader->Select(columns).LiveEntriesStream());
      ICEBERG_RETURN_UNEXPECTED(entries->ForEach([&](const ManifestEntry& entry) {
        return add_entry(entry, *spec, projected_field_ids);
      }));
    }
  }

  // Preserve the complete normalized key for grouping. The output schema may
  // prune or reorder partition children; map it to the stored values only when
  // materializing the result.
  std::shared_ptr<const StructType> output_partition_type = partition_type;
  std::vector<size_t> projected_partition_positions;
  ICEBERG_ASSIGN_OR_RAISE(auto projected_partition,
                          context.projected_schema->GetFieldById(kPartitionFieldId));
  if (projected_partition.has_value()) {
    const auto& type = projected_partition->get().type();
    ICEBERG_PRECHECK(type->type_id() == TypeId::kStruct,
                     "Projected partition must be a struct");
    output_partition_type = std::static_pointer_cast<const StructType>(type);
    ICEBERG_ASSIGN_OR_RAISE(
        projected_partition_positions,
        internal::ProjectedStructFieldPositions(*partition_type, *output_partition_type));
  }
  const size_t num_rows = partitions.size();
  return internal::MakeMetadataBatchStream<PartitionRow>(
      context.schema, context.projected_schema, kPartitionColumns, num_rows, batch_size,
      [partitions = std::move(partitions),
       output_partition_type = std::move(output_partition_type),
       projected_partition_positions =
           std::move(projected_partition_positions)](size_t index) -> PartitionRow {
        return {.stats = partitions[index],
                .partition_type = *output_partition_type,
                .projected_partition_positions = projected_partition_positions};
      },
      kPartitionFieldId);
}

}  // namespace iceberg
