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

#include "iceberg/inspect/position_deletes_table.h"

#include <algorithm>
#include <array>
#include <cstdint>
#include <format>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include <nanoarrow/nanoarrow.h>
#include <nanoarrow/nanoarrow.hpp>

#include "iceberg/arrow_c_data_guard_internal.h"
#include "iceberg/arrow_c_data_util_internal.h"
#include "iceberg/arrow_row_builder_internal.h"
#include "iceberg/deletes/dv_util_internal.h"
#include "iceberg/deletes/position_delete_index.h"
#include "iceberg/expression/literal.h"
#include "iceberg/file_reader.h"
#include "iceberg/inspect/metadata_scan_util_internal.h"
#include "iceberg/inspect/metadata_table_util_internal.h"
#include "iceberg/manifest/manifest_entry.h"
#include "iceberg/manifest/manifest_reader.h"
#include "iceberg/metadata_columns.h"
#include "iceberg/nanoarrow_status_internal.h"
#include "iceberg/partition_spec.h"
#include "iceberg/row/partition_values.h"
#include "iceberg/schema.h"
#include "iceberg/schema_field.h"
#include "iceberg/schema_internal.h"
#include "iceberg/snapshot.h"
#include "iceberg/table.h"
#include "iceberg/table_metadata.h"
#include "iceberg/transform.h"
#include "iceberg/type.h"
#include "iceberg/util/macros.h"
#include "iceberg/util/type_util.h"

namespace iceberg {
namespace {

using PartitionMapping = std::vector<std::optional<size_t>>;

struct PositionDeletesSchema {
  std::shared_ptr<Schema> schema;
  std::shared_ptr<StructType> partition_type;
  std::unordered_map<int32_t, PartitionMapping> partition_mappings;
};

struct UnifiedPartitionField {
  size_t output_index = 0;
  int32_t source_id;
  std::shared_ptr<Transform> transform;
  SchemaField field;
};

std::shared_ptr<Type> PositionDeleteRowType(const Schema& table_schema);

Result<int32_t> TakeFreshFieldId(int64_t& candidate,
                                 std::unordered_set<int32_t>& used_ids) {
  constexpr int64_t kMaxFieldId = std::numeric_limits<int32_t>::max();
  while (candidate <= kMaxFieldId) {
    const auto field_id = static_cast<int32_t>(candidate++);
    if (used_ids.insert(field_id).second) {
      return field_id;
    }
  }
  return InvalidSchema("No field ID is available for position_deletes partition fields");
}

Result<std::optional<SchemaField>> ResolvePartitionField(
    const PartitionField& partition_field, const Schema& current_schema) {
  ICEBERG_ASSIGN_OR_RAISE(auto source_field,
                          current_schema.FindFieldById(partition_field.source_id()));
  if (!source_field.has_value()) {
    return std::nullopt;
  }
  return SchemaField::MakeOptional(
      partition_field.field_id(), std::string(partition_field.name()),
      partition_field.transform()->ResultType(source_field->get().type()));
}

Result<PositionDeletesSchema> MakePositionDeletesSchema(const TableMetadata& metadata) {
  ICEBERG_ASSIGN_OR_RAISE(auto table_schema, metadata.Schema());

  std::vector<std::shared_ptr<PartitionSpec>> specs = metadata.partition_specs;
  std::ranges::sort(specs, std::greater{}, &PartitionSpec::spec_id);

  std::map<int32_t, UnifiedPartitionField> fields_by_partition_id;
  for (const auto& spec : specs) {
    for (const auto& partition_field : spec->fields()) {
      ICEBERG_PRECHECK(
          partition_field.transform()->transform_type() != TransformType::kUnknown,
          "Cannot build position_deletes partition type for unknown "
          "transform on field {}",
          partition_field.field_id());
      ICEBERG_ASSIGN_OR_RAISE(auto field,
                              ResolvePartitionField(partition_field, *table_schema));
      if (!field.has_value()) {
        continue;
      }
      auto state = UnifiedPartitionField{
          .source_id = partition_field.source_id(),
          .transform = partition_field.transform(),
          .field = std::move(*field),
      };
      auto [existing_it, inserted] =
          fields_by_partition_id.try_emplace(partition_field.field_id(), state);
      if (inserted) {
        continue;
      }

      auto& existing = existing_it->second;
      if (existing.source_id != partition_field.source_id()) {
        return InvalidSchema("Partition field ID {} has conflicting source IDs {} and {}",
                             partition_field.field_id(), existing.source_id,
                             partition_field.source_id());
      }
      const bool existing_void =
          existing.transform->transform_type() == TransformType::kVoid;
      const bool current_void =
          partition_field.transform()->transform_type() == TransformType::kVoid;
      if (!existing_void && !current_void &&
          *existing.transform != *partition_field.transform()) {
        return InvalidSchema(
            "Partition field ID {} has incompatible transforms {} and {}",
            partition_field.field_id(), existing.transform->ToString(),
            partition_field.transform()->ToString());
      }
      if (!existing_void && !current_void &&
          *existing.field.type() != *state.field.type()) {
        return InvalidSchema("Partition field ID {} has incompatible types {} and {}",
                             partition_field.field_id(),
                             existing.field.type()->ToString(),
                             state.field.type()->ToString());
      }
      if (existing_void && !current_void) {
        existing.transform = std::move(state.transform);
        existing.field = existing.field.WithType(state.field.type());
      }
    }
  }

  constexpr std::array<int32_t, 8> kMetadataFieldIds{
      MetadataColumns::kDeleteFilePathColumnId,
      MetadataColumns::kDeleteFilePosColumnId,
      MetadataColumns::kDeleteFileRowColumnId,
      MetadataColumns::kPartitionColumnId,
      MetadataColumns::kSpecIdColumnId,
      MetadataColumns::kFilePathColumnId,
      MetadataColumns::kContentOffsetColumnId,
      MetadataColumns::kContentSizeInBytesColumnId,
  };
  std::unordered_set<int32_t> used_ids(kMetadataFieldIds.begin(),
                                       kMetadataFieldIds.end());
  // last_column_id includes historical and nested fields; only metadata IDs remain
  // to be skipped when assigning partition fields.
  int64_t next_field_id = static_cast<int64_t>(metadata.last_column_id) + 1;
  std::vector<SchemaField> partition_fields;
  partition_fields.reserve(fields_by_partition_id.size());
  for (auto& [_, field] : fields_by_partition_id) {
    field.output_index = partition_fields.size();
    ICEBERG_ASSIGN_OR_RAISE(auto field_id, TakeFreshFieldId(next_field_id, used_ids));
    partition_fields.push_back(SchemaField::MakeOptional(
        field_id, field.field.name(), field.field.type(), field.field.doc()));
  }

  auto partition_type = std::make_shared<StructType>(partition_fields);
  std::unordered_map<int32_t, PartitionMapping> partition_mappings;
  for (const auto& spec : specs) {
    PartitionMapping mapping(partition_fields.size());
    for (size_t i = 0; i < spec->fields().size(); ++i) {
      const auto& input = spec->fields()[i];
      auto field = fields_by_partition_id.find(input.field_id());
      if (field != fields_by_partition_id.end() &&
          field->second.source_id == input.source_id()) {
        mapping[field->second.output_index] = i;
      }
    }
    partition_mappings.emplace(spec->spec_id(), std::move(mapping));
  }

  std::vector<SchemaField> fields{
      MetadataColumns::kDeleteFilePath,
      MetadataColumns::kDeleteFilePos,
      SchemaField::MakeOptional(MetadataColumns::kDeleteFileRowColumnId,
                                MetadataColumns::kDeleteFileRowFieldName,
                                PositionDeleteRowType(*table_schema),
                                MetadataColumns::kDeleteFileRowDoc),
  };
  if (!partition_fields.empty()) {
    fields.push_back(SchemaField::MakeRequired(
        MetadataColumns::kPartitionColumnId, "partition", partition_type,
        "Partition that position delete row belongs to"));
  }
  fields.push_back(
      SchemaField::MakeRequired(MetadataColumns::kSpecIdColumnId, "spec_id", int32(),
                                "Spec ID used to track the file containing a row"));
  fields.push_back(
      SchemaField::MakeRequired(MetadataColumns::kFilePathColumnId, "delete_file_path",
                                string(), "Path of the file in which a row is stored"));

  if (metadata.format_version >= 3) {
    fields.push_back(SchemaField::MakeOptional(
        MetadataColumns::kContentOffsetColumnId, "content_offset", int64(),
        "The offset in the DV where the content starts"));
    fields.push_back(SchemaField::MakeOptional(
        MetadataColumns::kContentSizeInBytesColumnId, "content_size_in_bytes", int64(),
        "The length in bytes of the DV blob"));
  }

  auto schema = std::make_shared<Schema>(std::move(fields));
  ICEBERG_RETURN_UNEXPECTED(schema->HighestFieldId());
  return PositionDeletesSchema{
      .schema = std::move(schema),
      .partition_type = std::move(partition_type),
      .partition_mappings = std::move(partition_mappings),
  };
}

template <typename T>
Result<const T*> GetLiteralValue(const Literal& literal, const Type& expected_type) {
  if (const auto* value = std::get_if<T>(&literal.value())) {
    return value;
  }
  return InvalidArrowData("Partition value has type {} but metadata schema expects {}",
                          literal.type()->ToString(), expected_type.ToString());
}

Status AppendLiteralValue(ArrowArray* array, const Literal& literal,
                          const std::shared_ptr<Type>& type) {
  if (literal.IsNull()) {
    return AppendNull(array);
  }

  const Literal* value = &literal;
  std::optional<Literal> promoted;
  // Manifest readers may use a storage literal for a logical type (e.g. int for date).
  // Apply schema promotions when needed; the typed extraction below checks storage.
  if (*literal.type() != *type && IsPromotionAllowed(literal.type(), type)) {
    ICEBERG_ASSIGN_OR_RAISE(
        auto casted, literal.CastTo(std::static_pointer_cast<PrimitiveType>(type)));
    promoted.emplace(std::move(casted));
    value = &*promoted;
  }

  switch (type->type_id()) {
    case TypeId::kBoolean: {
      ICEBERG_ASSIGN_OR_RAISE(auto bool_value, GetLiteralValue<bool>(*value, *type));
      return AppendBoolean(array, *bool_value);
    }
    case TypeId::kInt:
    case TypeId::kDate: {
      ICEBERG_ASSIGN_OR_RAISE(auto int_value, GetLiteralValue<int32_t>(*value, *type));
      return AppendInt(array, *int_value);
    }
    case TypeId::kLong:
    case TypeId::kTime:
    case TypeId::kTimestamp:
    case TypeId::kTimestampTz:
    case TypeId::kTimestampNs:
    case TypeId::kTimestampTzNs: {
      ICEBERG_ASSIGN_OR_RAISE(auto long_value, GetLiteralValue<int64_t>(*value, *type));
      return AppendInt(array, *long_value);
    }
    case TypeId::kFloat: {
      ICEBERG_ASSIGN_OR_RAISE(auto float_value, GetLiteralValue<float>(*value, *type));
      return AppendDouble(array, *float_value);
    }
    case TypeId::kDouble: {
      ICEBERG_ASSIGN_OR_RAISE(auto double_value, GetLiteralValue<double>(*value, *type));
      return AppendDouble(array, *double_value);
    }
    case TypeId::kString: {
      ICEBERG_ASSIGN_OR_RAISE(auto string_value,
                              GetLiteralValue<std::string>(*value, *type));
      return AppendString(array, *string_value);
    }
    case TypeId::kFixed:
    case TypeId::kBinary: {
      ICEBERG_ASSIGN_OR_RAISE(auto bytes_value,
                              GetLiteralValue<std::vector<uint8_t>>(*value, *type));
      return AppendBytes(array, *bytes_value);
    }
    case TypeId::kDecimal: {
      ICEBERG_ASSIGN_OR_RAISE(auto decimal_value,
                              GetLiteralValue<Decimal>(*value, *type));
      return AppendDecimal(array, *decimal_value);
    }
    case TypeId::kUuid: {
      ICEBERG_ASSIGN_OR_RAISE(auto uuid_value, GetLiteralValue<Uuid>(*value, *type));
      return AppendBytes(array, uuid_value->bytes());
    }
    default:
      return InvalidArrowData("Unsupported partition type: {}", type->ToString());
  }
}

Status AppendPartition(ArrowArray* array, const StructType& partition_type,
                       const PartitionValues& partition,
                       const PartitionMapping& mapping) {
  for (size_t output_idx = 0; output_idx < mapping.size(); ++output_idx) {
    if (!mapping[output_idx].has_value()) {
      ICEBERG_RETURN_UNEXPECTED(AppendNull(array->children[output_idx]));
      continue;
    }
    const size_t input_idx = *mapping[output_idx];
    ICEBERG_ASSIGN_OR_RAISE(auto literal, partition.ValueAt(input_idx));
    ICEBERG_RETURN_UNEXPECTED(
        AppendLiteralValue(array->children[output_idx], literal.get(),
                           partition_type.fields()[output_idx].type()));
  }
  ICEBERG_NANOARROW_RETURN_UNEXPECTED(ArrowArrayFinishElement(array));
  return {};
}

Status AppendOptionalInt(ArrowArray* array, const std::optional<int64_t>& value) {
  return value.has_value() ? AppendInt(array, *value) : AppendNull(array);
}

struct DeletedRowValue {
  const ArrowSchema* schema;
  const ArrowArray* array;
  const ArrowArrayView* view;
  int64_t row_index;
};

struct DeleteEntry {
  const std::shared_ptr<DataFile>& file;
  int32_t spec_id;
  const StructType& partition_type;
  const PartitionMapping& mapping;
};

struct DeleteRow {
  const DeleteEntry& entry;
  std::string_view path;
  int64_t position;
  const DeletedRowValue* stored_row = nullptr;
};

constexpr std::array<internal::MetadataTableColumn<DeleteRow>, 8> kColumns = {{
    {.field_id = MetadataColumns::kDeleteFilePathColumnId,
     .append = [](ArrowArray* col,
                  const DeleteRow& row) { return AppendString(col, row.path); }},
    {.field_id = MetadataColumns::kDeleteFilePosColumnId,
     .append = [](ArrowArray* col,
                  const DeleteRow& row) { return AppendInt(col, row.position); }},
    {.field_id = MetadataColumns::kDeleteFileRowColumnId,
     .append =
         [](ArrowArray* col, const DeleteRow& row) {
           if (!row.stored_row) return AppendNull(col);
           const auto& value = *row.stored_row;
           return AppendArrayValue(*value.schema, *value.array, *value.view,
                                   value.row_index, col);
         }},
    {.field_id = MetadataColumns::kPartitionColumnId,
     .append =
         [](ArrowArray* col, const DeleteRow& row) {
           const auto& entry = row.entry;
           return AppendPartition(col, entry.partition_type, entry.file->partition,
                                  entry.mapping);
         }},
    {.field_id = MetadataColumns::kSpecIdColumnId,
     .append = [](ArrowArray* col,
                  const DeleteRow& row) { return AppendInt(col, row.entry.spec_id); }},
    {.field_id = MetadataColumns::kFilePathColumnId,
     .append =
         [](ArrowArray* col, const DeleteRow& row) {
           return AppendString(col, row.entry.file->file_path);
         }},
    {.field_id = MetadataColumns::kContentOffsetColumnId,
     .append =
         [](ArrowArray* col, const DeleteRow& row) {
           return AppendOptionalInt(col, row.entry.file->content_offset);
         }},
    {.field_id = MetadataColumns::kContentSizeInBytesColumnId,
     .append =
         [](ArrowArray* col, const DeleteRow& row) {
           return AppendOptionalInt(col, row.entry.file->content_size_in_bytes);
         }},
}};

// Copy projected values while the input batch is alive.
class PositionDeleteBatchBuilder {
 public:
  PositionDeleteBatchBuilder(const Schema& schema, ArrowRowBuilder builder,
                             int64_t batch_size,
                             std::vector<internal::AppendColumnFn<DeleteRow>> append)
      : schema_(schema),
        builder_(std::move(builder)),
        batch_size_(batch_size),
        append_(std::move(append)) {}

  Status Append(const DeleteRow& row) {
    if (builder_.num_rows() == batch_size_) {
      ICEBERG_RETURN_UNEXPECTED(Flush());
      ICEBERG_ASSIGN_OR_RAISE(builder_, ArrowRowBuilder::Make(schema_));
    }
    return internal::AppendRow<DeleteRow>(builder_, append_, row);
  }

  Result<ArrowArrayStream> Finish() {
    ICEBERG_RETURN_UNEXPECTED(Flush());
    nanoarrow::UniqueSchema schema;
    ICEBERG_RETURN_UNEXPECTED(ToArrowSchema(schema_, schema.get()));
    ArrowArrayStream stream{};
    ICEBERG_NANOARROW_RETURN_UNEXPECTED(
        ArrowBasicArrayStreamInit(&stream, schema.get(), batches_.size()));
    for (size_t i = 0; i < batches_.size(); ++i) {
      ArrowBasicArrayStreamSetArray(&stream, i, batches_[i].get());
    }
    return stream;
  }

 private:
  Status Flush() {
    ICEBERG_ASSIGN_OR_RAISE(auto batch, std::move(builder_).Finish());
    batches_.emplace_back(&batch);
    return {};
  }

  const Schema& schema_;
  ArrowRowBuilder builder_;
  int64_t batch_size_;
  std::vector<internal::AppendColumnFn<DeleteRow>> append_;
  std::vector<nanoarrow::UniqueArray> batches_;
};

SchemaField ClearPositionDeleteReadDefaults(SchemaField field) {
  return field.WithInitialDefault(nullptr).WithWriteDefault(nullptr);
}

std::shared_ptr<Type> MakePositionDeleteReadType(const std::shared_ptr<Type>& type) {
  switch (type->type_id()) {
    case TypeId::kStruct: {
      const auto& struct_type = static_cast<const StructType&>(*type);
      std::vector<SchemaField> fields;
      fields.reserve(struct_type.fields().size());
      for (const auto& field : struct_type.fields()) {
        fields.push_back(ClearPositionDeleteReadDefaults(
                             field.WithType(MakePositionDeleteReadType(field.type())))
                             .AsOptional());
      }
      return std::make_shared<StructType>(std::move(fields));
    }
    case TypeId::kList: {
      const auto& list_type = static_cast<const ListType&>(*type);
      return std::make_shared<ListType>(
          ClearPositionDeleteReadDefaults(list_type.element().WithType(
              MakePositionDeleteReadType(list_type.element().type()))));
    }
    case TypeId::kMap: {
      const auto& map_type = static_cast<const MapType&>(*type);
      return std::make_shared<MapType>(
          ClearPositionDeleteReadDefaults(map_type.key()),
          ClearPositionDeleteReadDefaults(map_type.value().WithType(
              MakePositionDeleteReadType(map_type.value().type()))));
    }
    default:
      return type;
  }
}

std::shared_ptr<Type> PositionDeleteRowType(const Schema& table_schema) {
  // Stored rows may contain only a subset of table fields. Missing values stay null,
  // even when the corresponding table field is required or has a default.
  return MakePositionDeleteReadType(std::make_shared<StructType>(std::vector<SchemaField>(
      table_schema.fields().begin(), table_schema.fields().end())));
}

struct PositionDeleteReader {
  std::unique_ptr<Reader> reader;
  bool has_row;
};

Result<PositionDeleteReader> OpenPositionDeleteFile(
    const DataFile& file, const std::shared_ptr<Schema>& projection,
    const std::shared_ptr<FileIO>& io) {
  ICEBERG_PRECHECK(file.file_format == FileFormatType::kParquet,
                   "Unsupported position delete format: {}", ToString(file.file_format));
  ReaderOptions options{.path = file.file_path,
                        .length = static_cast<size_t>(file.file_size_in_bytes),
                        .io = io,
                        .projection = projection};
  ICEBERG_ASSIGN_OR_RAISE(auto reader,
                          ReaderFactoryRegistry::Open(file.file_format, options));
  bool has_row = false;
  if (projection->fields().back().field_id() == MetadataColumns::kDeleteFileRowColumnId) {
    ICEBERG_ASSIGN_OR_RAISE(
        has_row, reader->HasTopLevelField(MetadataColumns::kDeleteFileRowColumnId));
  }
  return PositionDeleteReader{.reader = std::move(reader), .has_row = has_row};
}

Status AppendParquetDeletes(PositionDeleteBatchBuilder& builder, const DeleteEntry& entry,
                            const std::shared_ptr<Schema>& projection,
                            const std::shared_ptr<FileIO>& io) {
  ICEBERG_ASSIGN_OR_RAISE(auto delete_reader,
                          OpenPositionDeleteFile(*entry.file, projection, io));
  auto& reader = delete_reader.reader;
  ICEBERG_ASSIGN_OR_RAISE(auto arrow_schema, reader->Schema());
  internal::ArrowSchemaGuard schema_guard(&arrow_schema);

  ArrowArrayView array_view;
  internal::ArrowArrayViewGuard view_guard(&array_view);
  ArrowError error;
  ICEBERG_NANOARROW_RETURN_UNEXPECTED_WITH_ERROR(
      ArrowArrayViewInitFromSchema(&array_view, &arrow_schema, &error), error);

  while (true) {
    ICEBERG_ASSIGN_OR_RAISE(auto batch_opt, reader->Next());
    if (!batch_opt.has_value()) {
      break;
    }

    auto& batch = *batch_opt;
    internal::ArrowArrayGuard batch_guard(&batch);
    ICEBERG_NANOARROW_RETURN_UNEXPECTED_WITH_ERROR(
        ArrowArrayViewSetArray(&array_view, &batch, &error), error);

    const auto* path_view = array_view.children[0];
    const auto* pos_view = array_view.children[1];
    if (ArrowArrayViewComputeNullCount(path_view) != 0 ||
        ArrowArrayViewComputeNullCount(pos_view) != 0) {
      return InvalidArrowData(
          "position delete file has null values in required pos/file_path columns");
    }
    if (delete_reader.has_row &&
        ArrowArrayViewComputeNullCount(array_view.children[2]) != 0) {
      return InvalidArrowData("position delete file has null row values");
    }

    const int64_t* positions = pos_view->buffer_views[1].data.as_int64 + pos_view->offset;
    for (int64_t row = 0; row < batch.length; ++row) {
      ICEBERG_PRECHECK(positions[row] >= 0, "Invalid negative delete position: {}",
                       positions[row]);
      const ArrowStringView path = ArrowArrayViewGetStringUnsafe(path_view, row);
      std::optional<DeletedRowValue> deleted_row;
      if (delete_reader.has_row) {
        deleted_row.emplace(DeletedRowValue{
            .schema = arrow_schema.children[2],
            .array = batch.children[2],
            .view = array_view.children[2],
            .row_index = row,
        });
      }
      ICEBERG_RETURN_UNEXPECTED(builder.Append(
          {.entry = entry,
           .path = std::string_view(path.data, static_cast<size_t>(path.size_bytes)),
           .position = positions[row],
           .stored_row = deleted_row ? &*deleted_row : nullptr}));
    }
  }

  return reader->Close();
}

Status AppendDeletionVector(PositionDeleteBatchBuilder& builder, const DeleteEntry& entry,
                            const std::shared_ptr<FileIO>& io) {
  const auto& delete_file = entry.file;
  ICEBERG_PRECHECK(delete_file->referenced_data_file.has_value(),
                   "Deletion vector requires a referenced data file");
  ICEBERG_ASSIGN_OR_RAISE(auto positions, DVUtil::ReadDV(delete_file, io));

  Status status = {};
  positions.ForEach([&](int64_t pos) {
    if (status.has_value()) {
      status = builder.Append(
          {.entry = entry, .path = *delete_file->referenced_data_file, .position = pos});
    }
  });
  return status;
}

Result<ArrowArrayStream> ReadRows(const internal::MetadataScanContext& context,
                                  const std::shared_ptr<FileIO>& io, int64_t batch_size) {
  const auto& metadata = *context.table_metadata;
  const auto& projected_schema = *context.projected_schema;
  ICEBERG_ASSIGN_OR_RAISE(auto layout_schema, MakePositionDeletesSchema(metadata));
  ICEBERG_ASSIGN_OR_RAISE(auto append, internal::SelectAppendFns<DeleteRow>(
                                           *context.schema, projected_schema, kColumns));
  ICEBERG_ASSIGN_OR_RAISE(auto row_builder, ArrowRowBuilder::Make(projected_schema));
  PositionDeleteBatchBuilder builder(projected_schema, std::move(row_builder), batch_size,
                                     std::move(append));

  if (metadata.current_snapshot_id != kInvalidSnapshotId) {
    ICEBERG_ASSIGN_OR_RAISE(auto current_snapshot, metadata.Snapshot());
    SnapshotReader cache(current_snapshot.get());
    ICEBERG_ASSIGN_OR_RAISE(auto manifests, cache.DeleteManifests(io));
    ICEBERG_ASSIGN_OR_RAISE(auto table_schema, metadata.Schema());
    ICEBERG_ASSIGN_OR_RAISE(auto row_field, projected_schema.GetFieldById(
                                                MetadataColumns::kDeleteFileRowColumnId));
    std::vector<SchemaField> fields{MetadataColumns::kDeleteFilePath,
                                    MetadataColumns::kDeleteFilePos};
    if (row_field) fields.push_back(row_field->get());
    auto delete_projection = std::make_shared<Schema>(std::move(fields));

    for (const auto& manifest : manifests) {
      ICEBERG_ASSIGN_OR_RAISE(auto spec,
                              metadata.PartitionSpecById(manifest.partition_spec_id));
      ICEBERG_ASSIGN_OR_RAISE(auto reader,
                              ManifestReader::Make(manifest, io, table_schema, spec));
      ICEBERG_ASSIGN_OR_RAISE(auto entries, reader->LiveEntries());
      for (const auto& entry : entries) {
        const auto& file = entry.data_file;
        if (file->content != DataFile::Content::kPositionDeletes) {
          continue;
        }
        const int32_t spec_id =
            file->partition_spec_id.value_or(manifest.partition_spec_id);
        const DeleteEntry source{.file = file,
                                 .spec_id = spec_id,
                                 .partition_type = *layout_schema.partition_type,
                                 .mapping = layout_schema.partition_mappings.at(spec_id)};
        if (file->IsDeletionVector()) {
          ICEBERG_RETURN_UNEXPECTED(AppendDeletionVector(builder, source, io));
        } else {
          ICEBERG_RETURN_UNEXPECTED(
              AppendParquetDeletes(builder, source, delete_projection, io));
        }
      }
    }
  }

  return builder.Finish();
}

}  // namespace

PositionDeletesTable::PositionDeletesTable(std::shared_ptr<const Table> table,
                                           std::shared_ptr<Schema> schema)
    : MetadataTable(std::move(table)),
      schema_(std::move(schema)),
      source_metadata_(source_table()->metadata()) {}

PositionDeletesTable::~PositionDeletesTable() = default;

Result<std::unique_ptr<PositionDeletesTable>> PositionDeletesTable::Make(
    std::shared_ptr<const Table> table) {
  ICEBERG_PRECHECK(table != nullptr, "Table cannot be null");
  ICEBERG_ASSIGN_OR_RAISE(auto layout, MakePositionDeletesSchema(*table->metadata()));
  return std::unique_ptr<PositionDeletesTable>(
      new PositionDeletesTable(std::move(table), std::move(layout.schema)));
}

Result<std::shared_ptr<Schema>> PositionDeletesTable::SchemaForScan(
    const TableMetadata& current) const {
  ICEBERG_PRECHECK(
      current.format_version == source_metadata_->format_version &&
          current.current_schema_id == source_metadata_->current_schema_id &&
          current.default_spec_id == source_metadata_->default_spec_id &&
          std::ranges::equal(
              current.partition_specs, source_metadata_->partition_specs,
              [](const auto& lhs, const auto& rhs) { return *lhs == *rhs; }),
      "Source schema or partitioning changed; recreate the position_deletes table");
  return schema_;
}

Result<std::unique_ptr<MetadataScan>> PositionDeletesTable::MakeScan(
    internal::MetadataScanContext context, std::shared_ptr<FileIO> io) const {
  if (context.snapshot_id || !context.ref_name.empty() || context.as_of_time_in_millis) {
    return NotSupported("Position deletes time travel is not supported");
  }
  return internal::MakeSnapshotMetadataScan(std::move(context), std::move(io), ReadRows);
}

}  // namespace iceberg
