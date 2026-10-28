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

#include <algorithm>

#include <arrow/array.h>
#include <arrow/array/builder_primitive.h>
#include <arrow/compute/api.h>
#include <arrow/record_batch.h>
#include <arrow/type.h>
#include <parquet/metadata.h>

#include "iceberg/arrow/arrow_status_internal.h"
#include "iceberg/arrow/literal_util_internal.h"
#include "iceberg/metadata_columns.h"
#include "iceberg/parquet/parquet_data_util_internal.h"
#include "iceberg/schema.h"
#include "iceberg/schema_util.h"
#include "iceberg/type.h"
#include "iceberg/util/checked_cast.h"
#include "iceberg/util/macros.h"

namespace iceberg::parquet {

Result<int64_t> RowGroupStart(const ::parquet::RowGroupMetaData& row_group,
                              int64_t file_size) {
  if (row_group.num_columns() == 0) {
    return Invalid("Cannot split a Parquet row group without columns");
  }
  auto column = row_group.ColumnChunk(0);
  int64_t start = column->data_page_offset();
  // A dictionary page comes before the data pages. Like parquet-java, ignore it
  // unless its offset is positive and earlier.
  if (column->has_dictionary_page()) {
    const int64_t dictionary_start = column->dictionary_page_offset();
    if (dictionary_start > 0 && dictionary_start < start) {
      start = dictionary_start;
    }
  }
  // Byte 0 is the "PAR1" magic, so no page can start there.
  if (start <= 0 || start >= file_size) {
    return Invalid(
        "Cannot split a Parquet row group with missing or out-of-file "
        "starting page {} (file size {})",
        start, file_size);
  }
  return start;
}

Result<int64_t> RowGroupMidpoint(const ::parquet::RowGroupMetaData& row_group,
                                 int64_t file_size) {
  ICEBERG_ASSIGN_OR_RAISE(auto start, RowGroupStart(row_group, file_size));
  // The row group's pages are contiguous from its start, so its size is bounded by the
  // rest of the file. This bound also keeps the sum below from overflowing.
  const int64_t max_size = file_size - start;
  // Arrow reports an omitted row-group size as 0. Like parquet-java, fall back to the
  // sum of the column chunk sizes.
  int64_t size = row_group.total_compressed_size();
  if (size == 0) {
    for (int i = 0; i < row_group.num_columns(); ++i) {
      const int64_t column_size = row_group.ColumnChunk(i)->total_compressed_size();
      if (column_size < 0 || column_size > max_size - size) {
        return Invalid(
            "Cannot split a Parquet row group with invalid column {} compressed size {} "
            "(start {}, file size {})",
            i, column_size, start, file_size);
      }
      size += column_size;
    }
  }
  if (size < 0 || size > max_size) {
    return Invalid(
        "Cannot split a Parquet row group with invalid compressed size {} "
        "(start {}, file size {})",
        size, start, file_size);
  }
  return start + size / 2;
}

namespace {

// Forward declaration
Result<std::shared_ptr<::arrow::Array>> ProjectNestedArray(
    const std::shared_ptr<::arrow::Array>& array,
    const std::shared_ptr<::arrow::DataType>& output_arrow_type,
    const NestedType& nested_type, std::span<const FieldProjection> projections,
    const arrow::MetadataColumnContext& metadata_context,
    const std::shared_ptr<::arrow::Int64Array>& row_positions, ::arrow::MemoryPool* pool);

// The reader currently supplies row positions only for top-level projection.
Result<std::shared_ptr<::arrow::Array>> ProjectNestedArray(
    const std::shared_ptr<::arrow::Array>& array,
    const std::shared_ptr<::arrow::DataType>& output_arrow_type,
    const NestedType& nested_type, std::span<const FieldProjection> projections,
    const arrow::MetadataColumnContext& metadata_context, ::arrow::MemoryPool* pool) {
  return ProjectNestedArray(array, output_arrow_type, nested_type, projections,
                            metadata_context, /*row_positions=*/nullptr, pool);
}

/// \brief Create a null array of the given type and length.
Result<std::shared_ptr<::arrow::Array>> MakeNullArray(
    const std::shared_ptr<::arrow::DataType>& type, int64_t length,
    ::arrow::MemoryPool* pool) {
  ICEBERG_ARROW_ASSIGN_OR_RETURN(auto builder, ::arrow::MakeBuilder(type, pool));
  ICEBERG_ARROW_RETURN_NOT_OK(builder->AppendNulls(length));
  ICEBERG_ARROW_ASSIGN_OR_RETURN(auto array, builder->Finish());
  return array;
}

Result<std::shared_ptr<::arrow::Array>> ProjectPrimitiveArray(
    const std::shared_ptr<::arrow::Array>& array,
    const std::shared_ptr<::arrow::DataType>& output_arrow_type,
    ::arrow::MemoryPool* pool) {
  if (array->type()->Equals(output_arrow_type)) {
    return array;
  }

  // Use Arrow compute cast function for type conversions.
  // Note: We don't check the schema evolution rule again because projecting schemas
  // has checked this.
  ICEBERG_ARROW_ASSIGN_OR_RETURN(auto cast_result,
                                 ::arrow::compute::Cast(array, output_arrow_type));
  return cast_result.make_array();
}

Result<std::shared_ptr<::arrow::Array>> MakeInheritedRowLineageArray(
    int32_t field_id, int64_t num_rows,
    const arrow::MetadataColumnContext& metadata_context,
    const std::shared_ptr<::arrow::Int64Array>& row_positions,
    ::arrow::MemoryPool* pool) {
  if (field_id == MetadataColumns::kRowIdColumnId) {
    return arrow::MakeRowIdArray(metadata_context.first_row_id, row_positions, num_rows,
                                 pool);
  }
  if (field_id == MetadataColumns::kLastUpdatedSequenceNumberColumnId) {
    return arrow::MakeLastUpdatedSequenceNumberArray(
        metadata_context.data_sequence_number, num_rows, pool);
  }
  return NotSupported("Unsupported row lineage field id: {}", field_id);
}

// Replace nulls in a physical row lineage column with inherited values:
// `first_row_id + _pos` for _row_id and the data sequence number for
// _last_updated_sequence_number.
Result<std::shared_ptr<::arrow::Array>> ProjectRowLineageArray(
    const std::shared_ptr<::arrow::Array>& physical_array, int32_t field_id,
    const arrow::MetadataColumnContext& metadata_context,
    const std::shared_ptr<::arrow::Int64Array>& row_positions,
    ::arrow::MemoryPool* pool) {
  if (physical_array->null_count() == 0) {
    return physical_array;
  }

  auto values = internal::checked_pointer_cast<::arrow::Int64Array>(physical_array);
  auto row_metadata_context = metadata_context;
  ::arrow::Int64Builder builder(pool);
  ICEBERG_ARROW_RETURN_NOT_OK(builder.Reserve(values->length()));
  for (int64_t row_index = 0; row_index < values->length(); ++row_index) {
    if (!values->IsNull(row_index)) {
      ICEBERG_ARROW_RETURN_NOT_OK(builder.Append(values->Value(row_index)));
    } else {
      // Only _row_id with a known first_row_id needs a file position. Use the
      // original position because selected row groups may leave gaps.
      if (field_id == MetadataColumns::kRowIdColumnId &&
          metadata_context.first_row_id.has_value()) {
        row_metadata_context.next_file_pos = row_positions->Value(row_index);
      }
      ICEBERG_RETURN_UNEXPECTED(arrow::AppendInheritedRowLineageValue(
          field_id, row_metadata_context, &builder));
    }
  }

  std::shared_ptr<::arrow::Array> output;
  ICEBERG_ARROW_RETURN_NOT_OK(builder.Finish(&output));
  return output;
}

Result<std::shared_ptr<::arrow::Array>> ProjectStructArray(
    const std::shared_ptr<::arrow::StructArray>& struct_array,
    const std::shared_ptr<::arrow::StructType>& output_struct_type,
    const StructType& struct_type, std::span<const FieldProjection> projections,
    const arrow::MetadataColumnContext& metadata_context,
    const std::shared_ptr<::arrow::Int64Array>& row_positions,
    ::arrow::MemoryPool* pool) {
  if (struct_type.fields().size() != projections.size()) {
    return InvalidSchema(
        "Inconsistent number of fields ({}) and number of projections ({})",
        struct_type.fields().size(), projections.size());
  }
  if (struct_type.fields().size() != output_struct_type->num_fields()) {
    return InvalidSchema(
        "Inconsistent number of fields ({}) and number of output fields ({})",
        struct_type.fields().size(), output_struct_type->num_fields());
  }
  ICEBERG_PRECHECK(
      row_positions != nullptr || !NeedsRowPositions(struct_type, metadata_context),
      "Row positions are required to project _pos or inherit _row_id");

  std::vector<std::shared_ptr<::arrow::Array>> projected_arrays;
  projected_arrays.reserve(projections.size());

  for (size_t i = 0; i < projections.size(); ++i) {
    const auto& projected_field = struct_type.fields()[i];
    const auto& field_projection = projections[i];
    const auto& output_arrow_type = output_struct_type->fields()[i]->type();

    std::shared_ptr<::arrow::Array> projected_array;

    if (field_projection.kind == FieldProjection::Kind::kNull ||
        arrow::ShouldReadRowLineageAsNull(projected_field.field_id(), metadata_context)) {
      ICEBERG_ASSIGN_OR_RAISE(
          projected_array,
          MakeNullArray(output_arrow_type, struct_array->length(), pool));
    } else if (field_projection.kind == FieldProjection::Kind::kProjected) {
      auto parquet_field_index =
          static_cast<int>(std::get<size_t>(field_projection.from));
      if (parquet_field_index >= struct_array->num_fields()) {
        return InvalidArgument("Parquet field index {} out of bound {}",
                               parquet_field_index, struct_array->num_fields());
      }
      const auto& parquet_array = struct_array->field(parquet_field_index);
      if (projected_field.type()->is_nested()) {
        const auto& nested_type =
            internal::checked_cast<const NestedType&>(*projected_field.type());
        ICEBERG_ASSIGN_OR_RAISE(
            projected_array,
            ProjectNestedArray(parquet_array, output_arrow_type, nested_type,
                               field_projection.children, metadata_context, pool));
      } else if (MetadataColumns::IsRowLineageColumn(projected_field.field_id())) {
        ICEBERG_ASSIGN_OR_RAISE(
            projected_array,
            ProjectRowLineageArray(parquet_array, projected_field.field_id(),
                                   metadata_context, row_positions, pool));
      } else {
        ICEBERG_ASSIGN_OR_RAISE(
            projected_array,
            ProjectPrimitiveArray(parquet_array, output_arrow_type, pool));
      }
    } else if (field_projection.kind == FieldProjection::Kind::kConstant &&
               projected_field.type()->type_id() == TypeId::kStruct) {
      // An empty source struct supplies the batch length; children come entirely
      // from the constant projection and retain the requested field IDs/order.
      auto source = std::make_shared<::arrow::StructArray>(
          ::arrow::struct_({}), struct_array->length(), ::arrow::ArrayVector{});
      ICEBERG_ASSIGN_OR_RAISE(
          projected_array,
          ProjectNestedArray(
              source, output_arrow_type,
              internal::checked_cast<const StructType&>(*projected_field.type()),
              field_projection.children, metadata_context, row_positions, pool));
    } else if (field_projection.kind == FieldProjection::Kind::kDefault ||
               field_projection.kind == FieldProjection::Kind::kConstant) {
      ICEBERG_ASSIGN_OR_RAISE(
          projected_array,
          arrow::MakeDefaultArray(std::get<Literal>(field_projection.from),
                                  output_arrow_type, struct_array->length(), pool));
    } else if (field_projection.kind == FieldProjection::Kind::kMetadata) {
      int32_t field_id = projected_field.field_id();
      if (field_id == MetadataColumns::kFilePathColumnId) {
        ICEBERG_ASSIGN_OR_RAISE(projected_array,
                                arrow::MakeFilePathArray(metadata_context.file_path,
                                                         struct_array->length(), pool));
      } else if (field_id == MetadataColumns::kFilePositionColumnId) {
        projected_array = row_positions;
      } else if (MetadataColumns::IsRowLineageColumn(field_id)) {
        ICEBERG_ASSIGN_OR_RAISE(
            projected_array,
            MakeInheritedRowLineageArray(field_id, struct_array->length(),
                                         metadata_context, row_positions, pool));
      } else {
        return NotSupported("Unsupported metadata field id: {}", field_id);
      }
    } else {
      return NotImplemented("Unsupported field projection kind: {}",
                            ToString(field_projection.kind));
    }

    projected_arrays.emplace_back(std::move(projected_array));
  }

  if (projected_arrays.empty()) {
    return std::make_shared<::arrow::StructArray>(
        output_struct_type, struct_array->length(), projected_arrays,
        struct_array->null_bitmap(), struct_array->null_count(), struct_array->offset());
  }

  ICEBERG_ARROW_ASSIGN_OR_RETURN(
      auto output_array,
      ::arrow::StructArray::Make(projected_arrays, output_struct_type->fields(),
                                 struct_array->null_bitmap(), struct_array->null_count(),
                                 struct_array->offset()));
  return output_array;
}

/// \brief Templated implementation for projecting list arrays.
/// Works with both ListArray/ListType (32-bit offsets) and
/// LargeListArray/LargeListType (64-bit offsets).
template <typename ArrowListArrayType, typename ArrowListType>
Result<std::shared_ptr<::arrow::Array>> ProjectListArrayImpl(
    const std::shared_ptr<ArrowListArrayType>& list_array,
    const std::shared_ptr<ArrowListType>& output_list_type, const ListType& list_type,
    std::span<const FieldProjection> projections,
    const arrow::MetadataColumnContext& metadata_context, ::arrow::MemoryPool* pool) {
  if (projections.size() != 1) {
    return InvalidArgument("Expected 1 projection for list, got: {}", projections.size());
  }

  const auto& element_field = list_type.fields().back();
  const auto& element_projection = projections[0];
  const auto& output_element_type = output_list_type->value_type();

  std::shared_ptr<::arrow::Array> projected_values;
  if (element_projection.kind == FieldProjection::Kind::kNull) {
    ICEBERG_ASSIGN_OR_RAISE(
        projected_values,
        MakeNullArray(output_element_type, list_array->values()->length(), pool));
  } else if (element_projection.kind != FieldProjection::Kind::kProjected) {
    return NotImplemented("Unsupported list element projection kind: {}",
                          ToString(element_projection.kind));
  } else if (element_field.type()->is_nested()) {
    const auto& nested_type =
        internal::checked_cast<const NestedType&>(*element_field.type());
    ICEBERG_ASSIGN_OR_RAISE(
        projected_values,
        ProjectNestedArray(list_array->values(), output_element_type, nested_type,
                           element_projection.children, metadata_context, pool));
  } else {
    ICEBERG_ASSIGN_OR_RAISE(
        projected_values,
        ProjectPrimitiveArray(list_array->values(), output_element_type, pool));
  }

  return std::make_shared<ArrowListArrayType>(
      output_list_type, list_array->length(), list_array->value_offsets(),
      std::move(projected_values), list_array->null_bitmap(), list_array->null_count(),
      list_array->offset());
}

Result<std::shared_ptr<::arrow::Array>> ProjectListArray(
    const std::shared_ptr<::arrow::ListArray>& list_array,
    const std::shared_ptr<::arrow::ListType>& output_list_type, const ListType& list_type,
    std::span<const FieldProjection> projections,
    const arrow::MetadataColumnContext& metadata_context, ::arrow::MemoryPool* pool) {
  return ProjectListArrayImpl(list_array, output_list_type, list_type, projections,
                              metadata_context, pool);
}

Result<std::shared_ptr<::arrow::Array>> ProjectLargeListArray(
    const std::shared_ptr<::arrow::LargeListArray>& list_array,
    const std::shared_ptr<::arrow::LargeListType>& output_list_type,
    const ListType& list_type, std::span<const FieldProjection> projections,
    const arrow::MetadataColumnContext& metadata_context, ::arrow::MemoryPool* pool) {
  return ProjectListArrayImpl(list_array, output_list_type, list_type, projections,
                              metadata_context, pool);
}

Result<std::shared_ptr<::arrow::Array>> ProjectMapArray(
    const std::shared_ptr<::arrow::MapArray>& map_array,
    const std::shared_ptr<::arrow::MapType>& output_map_type, const MapType& map_type,
    std::span<const FieldProjection> projections,
    const arrow::MetadataColumnContext& metadata_context, ::arrow::MemoryPool* pool) {
  if (projections.size() != 2) {
    return InvalidArgument("Expected 2 projections for map, got: {}", projections.size());
  }

  const auto& key_projection = projections[0];
  const auto& value_projection = projections[1];
  const auto& key_type = map_type.key().type();
  const auto& value_type = map_type.value().type();

  // Project keys
  std::shared_ptr<::arrow::Array> projected_keys;
  if (key_projection.kind == FieldProjection::Kind::kNull) {
    ICEBERG_ASSIGN_OR_RAISE(
        projected_keys,
        MakeNullArray(output_map_type->key_type(), map_array->keys()->length(), pool));
  } else if (key_projection.kind != FieldProjection::Kind::kProjected) {
    return NotImplemented("Unsupported map key projection kind: {}",
                          ToString(key_projection.kind));
  } else if (key_type->is_nested()) {
    const auto& nested_type = internal::checked_cast<const NestedType&>(*key_type);
    ICEBERG_ASSIGN_OR_RAISE(
        projected_keys,
        ProjectNestedArray(map_array->keys(), output_map_type->key_type(), nested_type,
                           key_projection.children, metadata_context, pool));
  } else {
    ICEBERG_ASSIGN_OR_RAISE(
        projected_keys,
        ProjectPrimitiveArray(map_array->keys(), output_map_type->key_type(), pool));
  }

  // Project values
  std::shared_ptr<::arrow::Array> projected_items;
  if (value_projection.kind == FieldProjection::Kind::kNull) {
    ICEBERG_ASSIGN_OR_RAISE(
        projected_items,
        MakeNullArray(output_map_type->item_type(), map_array->items()->length(), pool));
  } else if (value_projection.kind != FieldProjection::Kind::kProjected) {
    return NotImplemented("Unsupported map value projection kind: {}",
                          ToString(value_projection.kind));
  } else if (value_type->is_nested()) {
    const auto& nested_type = internal::checked_cast<const NestedType&>(*value_type);
    ICEBERG_ASSIGN_OR_RAISE(
        projected_items,
        ProjectNestedArray(map_array->items(), output_map_type->item_type(), nested_type,
                           value_projection.children, metadata_context, pool));
  } else {
    ICEBERG_ASSIGN_OR_RAISE(
        projected_items,
        ProjectPrimitiveArray(map_array->items(), output_map_type->item_type(), pool));
  }

  return std::make_shared<::arrow::MapArray>(
      output_map_type, map_array->length(), map_array->value_offsets(),
      std::move(projected_keys), std::move(projected_items), map_array->null_bitmap(),
      map_array->null_count(), map_array->offset());
}

Result<std::shared_ptr<::arrow::Array>> ProjectNestedArray(
    const std::shared_ptr<::arrow::Array>& array,
    const std::shared_ptr<::arrow::DataType>& output_arrow_type,
    const NestedType& nested_type, std::span<const FieldProjection> projections,
    const arrow::MetadataColumnContext& metadata_context,
    const std::shared_ptr<::arrow::Int64Array>& row_positions,
    ::arrow::MemoryPool* pool) {
  switch (nested_type.type_id()) {
    case TypeId::kStruct: {
      if (output_arrow_type->id() != ::arrow::Type::STRUCT) {
        return InvalidSchema("Expected struct type, got: {}",
                             output_arrow_type->ToString());
      }
      auto struct_array = internal::checked_pointer_cast<::arrow::StructArray>(array);
      auto output_struct_type =
          internal::checked_pointer_cast<::arrow::StructType>(output_arrow_type);
      const auto& struct_type = internal::checked_cast<const StructType&>(nested_type);
      return ProjectStructArray(struct_array, output_struct_type, struct_type,
                                projections, metadata_context, row_positions, pool);
    }
    case TypeId::kList: {
      const auto& list_type = internal::checked_cast<const ListType&>(nested_type);

      if (output_arrow_type->id() == ::arrow::Type::LIST) {
        auto list_array = internal::checked_pointer_cast<::arrow::ListArray>(array);
        auto output_list_type =
            internal::checked_pointer_cast<::arrow::ListType>(output_arrow_type);
        return ProjectListArray(list_array, output_list_type, list_type, projections,
                                metadata_context, pool);
      }

      if (output_arrow_type->id() == ::arrow::Type::LARGE_LIST) {
        auto list_array = internal::checked_pointer_cast<::arrow::LargeListArray>(array);
        auto output_list_type =
            internal::checked_pointer_cast<::arrow::LargeListType>(output_arrow_type);
        return ProjectLargeListArray(list_array, output_list_type, list_type, projections,
                                     metadata_context, pool);
      }

      return InvalidSchema("Expected list or large_list type, got: {}",
                           output_arrow_type->ToString());
    }
    case TypeId::kMap: {
      if (output_arrow_type->id() != ::arrow::Type::MAP) {
        return InvalidSchema("Expected map type, got: {}", output_arrow_type->ToString());
      }

      auto map_array = internal::checked_pointer_cast<::arrow::MapArray>(array);
      auto output_map_type =
          internal::checked_pointer_cast<::arrow::MapType>(output_arrow_type);
      const auto& map_type = internal::checked_cast<const MapType&>(nested_type);
      return ProjectMapArray(map_array, output_map_type, map_type, projections,
                             metadata_context, pool);
    }
    default:
      return InvalidSchema("Cannot project array of unsupported nested type: {}",
                           nested_type.ToString());
  }
}

}  // namespace

bool NeedsRowPositions(const StructType& struct_type,
                       const arrow::MetadataColumnContext& metadata_context) {
  return std::ranges::any_of(struct_type.fields(), [&](const SchemaField& field) {
    return field.field_id() == MetadataColumns::kFilePositionColumnId ||
           (field.field_id() == MetadataColumns::kRowIdColumnId &&
            metadata_context.first_row_id.has_value());
  });
}

Result<std::shared_ptr<::arrow::RecordBatch>> ProjectRecordBatch(
    std::shared_ptr<::arrow::RecordBatch> record_batch,
    const std::shared_ptr<::arrow::Schema>& output_arrow_schema,
    const Schema& projected_schema, const SchemaProjection& projection,
    const arrow::MetadataColumnContext& metadata_context,
    const std::shared_ptr<::arrow::Int64Array>& row_positions,
    ::arrow::MemoryPool* pool) {
  ICEBERG_PRECHECK(
      row_positions != nullptr || !NeedsRowPositions(projected_schema, metadata_context),
      "Row positions are required to project _pos or inherit _row_id");
  ICEBERG_PRECHECK(
      row_positions == nullptr || (row_positions->length() == record_batch->num_rows() &&
                                   row_positions->null_count() == 0),
      "Expected {} non-null row positions", record_batch->num_rows());
  auto array = std::make_shared<::arrow::StructArray>(
      ::arrow::struct_(record_batch->schema()->fields()), record_batch->num_rows(),
      record_batch->columns());
  ICEBERG_ASSIGN_OR_RAISE(
      auto output_array,
      ProjectNestedArray(array, ::arrow::struct_(output_arrow_schema->fields()),
                         projected_schema, projection.fields, metadata_context,
                         row_positions, pool));
  auto* struct_array = internal::checked_cast<::arrow::StructArray*>(output_array.get());
  return ::arrow::RecordBatch::Make(output_arrow_schema, record_batch->num_rows(),
                                    struct_array->fields());
}

}  // namespace iceberg::parquet
