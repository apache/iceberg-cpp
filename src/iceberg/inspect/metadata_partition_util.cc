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
#include <cstdint>
#include <functional>
#include <map>
#include <ranges>
#include <string>
#include <tuple>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "iceberg/inspect/metadata_partition_util_internal.h"
#include "iceberg/partition_spec.h"
#include "iceberg/schema.h"
#include "iceberg/schema_field.h"
#include "iceberg/table_metadata.h"
#include "iceberg/transform.h"
#include "iceberg/type.h"
#include "iceberg/util/checked_cast.h"
#include "iceberg/util/macros.h"

namespace iceberg::internal {

Result<std::shared_ptr<StructType>> UnifiedPartitionType(const TableMetadata& metadata) {
  ICEBERG_ASSIGN_OR_RAISE(auto schema, metadata.Schema());
  auto specs = metadata.partition_specs;
  for (const auto& spec : specs) {
    ICEBERG_PRECHECK(spec != nullptr, "Partition spec cannot be null");
  }
  std::ranges::sort(specs, std::greater{}, &PartitionSpec::spec_id);

  std::unordered_set<int32_t> active_field_ids;
  for (const auto& spec : specs) {
    for (const auto& field : spec->fields()) {
      ICEBERG_PRECHECK(field.transform() != nullptr,
                       "Partition field {} has a null transform", field.field_id());
      ICEBERG_CHECK(field.transform()->transform_type() != TransformType::kUnknown,
                    "Cannot build table partition type with unknown transform '{}'",
                    field.transform()->ToString());
      ICEBERG_ASSIGN_OR_RAISE(auto source_field,
                              schema->FindFieldById(field.source_id()));
      if (source_field.has_value()) {
        active_field_ids.insert(field.field_id());
      }
    }
  }

  struct ProjectedField {
    const PartitionField* definition;
    std::string name;
    std::shared_ptr<Type> type;
  };
  std::map<int32_t, ProjectedField> fields_by_id;
  for (const auto& spec : specs) {
    ICEBERG_ASSIGN_OR_RAISE(auto spec_type, spec->PartitionType(*schema));
    ICEBERG_PRECHECK(spec_type->fields().size() == spec->fields().size(),
                     "Partition spec {} has mismatched field and type counts",
                     spec->spec_id());
    auto active_fields =
        std::views::zip(spec->fields(), spec_type->fields()) |
        std::views::filter([&active_field_ids](const auto& fields) {
          return active_field_ids.contains(std::get<0>(fields).field_id());
        });
    for (const auto& [partition_field, spec_field] : active_fields) {
      ICEBERG_PRECHECK(spec_field.type()->is_primitive(),
                       "Partition field '{}' must have a primitive type, got {}",
                       spec_field.name(), spec_field.type()->ToString());
      auto [iter, inserted] =
          fields_by_id.try_emplace(partition_field.field_id(),
                                   ProjectedField{.definition = &partition_field,
                                                  .name = std::string(spec_field.name()),
                                                  .type = spec_field.type()});
      if (!inserted) {
        const auto& existing = *iter->second.definition;
        const auto current_transform = partition_field.transform()->transform_type();
        const auto existing_transform = existing.transform()->transform_type();
        const bool compatible_transform =
            *partition_field.transform() == *existing.transform() ||
            current_transform == TransformType::kVoid ||
            existing_transform == TransformType::kVoid;
        ICEBERG_CHECK(
            partition_field.source_id() == existing.source_id() && compatible_transform,
            "Conflicting partition fields with ID {}: '{}' and '{}'",
            partition_field.field_id(), partition_field.ToString(), existing.ToString());

        if (existing_transform == TransformType::kVoid &&
            current_transform != TransformType::kVoid) {
          iter->second.definition = &partition_field;
          iter->second.type = spec_field.type();
        }
      }
    }
  }

  std::unordered_map<std::string, size_t> name_counts;
  std::unordered_set<std::string> used_names;
  for (const auto& [_, field] : fields_by_id) {
    ++name_counts[field.name];
    used_names.insert(field.name);
  }

  std::vector<SchemaField> fields;
  fields.reserve(fields_by_id.size());
  for (auto& [field_id, field] : fields_by_id) {
    // Preserve unambiguous names. Suffix every member of a collision so a bare name
    // never silently resolves to one of several partition fields.
    if (name_counts.at(field.name) > 1) {
      field.name += "_" + std::to_string(field_id);
      while (!used_names.insert(field.name).second) {
        field.name += '_';
      }
    }
    fields.emplace_back(field_id, std::move(field.name), std::move(field.type),
                        /*optional=*/true);
  }
  return std::make_shared<StructType>(std::move(fields));
}

PartitionProjection::PartitionProjection(const StructType& partition_type,
                                         const PartitionSpec& spec)
    : partition_type_(partition_type),
      spec_(spec),
      positions_(partition_type.fields().size()) {
  std::unordered_map<int32_t, size_t> source_positions;
  source_positions.reserve(spec.fields().size());
  for (size_t index = 0; index < spec.fields().size(); ++index) {
    source_positions.emplace(spec.fields()[index].field_id(), index);
  }

  field_ids_.reserve(spec.fields().size());
  for (auto&& [field, position] : std::views::zip(partition_type.fields(), positions_)) {
    if (auto it = source_positions.find(field.field_id()); it != source_positions.end()) {
      position = it->second;
      field_ids_.push_back(field.field_id());
    }
  }
}

Result<PartitionValues> PartitionProjection::Project(
    const PartitionValues& values) const {
  ICEBERG_PRECHECK(values.num_fields() == spec_.fields().size(),
                   "Partition has {} values but spec {} has {} fields",
                   values.num_fields(), spec_.spec_id(), spec_.fields().size());

  std::vector<Literal> projected;
  projected.reserve(positions_.size());
  for (const auto& [field, position] :
       std::views::zip(partition_type_.fields(), positions_)) {
    ICEBERG_PRECHECK(field.type()->is_primitive(),
                     "Cannot project partition field '{}' of non-primitive type {}",
                     field.name(), field.type()->ToString());
    auto target_type = checked_pointer_cast<PrimitiveType>(field.type());
    if (!position.has_value()) {
      projected.push_back(Literal::Null(std::move(target_type)));
    } else {
      ICEBERG_ASSIGN_OR_RAISE(auto value, values.ValueAt(*position));
      if (value.get().IsNull()) {
        projected.push_back(Literal::Null(std::move(target_type)));
      } else if (value.get().type()->type_id() == target_type->type_id()) {
        projected.push_back(value.get());
      } else {
        ICEBERG_ASSIGN_OR_RAISE(auto coerced, value.get().CastTo(target_type));
        projected.push_back(std::move(coerced));
      }
    }
  }
  return PartitionValues(std::move(projected));
}

Result<PartitionValues> ProjectPartitionValues(const StructType& partition_type,
                                               const PartitionSpec& spec,
                                               const PartitionValues& values) {
  return PartitionProjection(partition_type, spec).Project(values);
}

}  // namespace iceberg::internal
