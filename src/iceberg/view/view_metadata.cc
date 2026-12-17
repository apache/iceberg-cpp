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

#include "iceberg/view/view_metadata.h"

#include <algorithm>
#include <functional>
#include <unordered_map>
#include <unordered_set>

#include "iceberg/schema.h"
#include "iceberg/type.h"
#include "iceberg/util/macros.h"
#include "iceberg/util/string_util.h"
#include "iceberg/util/type_util.h"
#include "iceberg/util/visit_type.h"

namespace iceberg {

namespace {

Status ValidateViewSchema(const Schema& schema) {
  std::unordered_map<int32_t, std::reference_wrapper<const SchemaField>> fields;
  IdToFieldVisitor id_visitor(fields);
  ICEBERG_RETURN_UNEXPECTED(VisitTypeInline(schema, &id_visitor));

  for (const auto& [id, field_ref] : fields) {
    const auto& field = field_ref.get();
    if (!field.optional() && field.type()->type_id() == TypeId::kUnknown) {
      return InvalidSchema("Unknown type field '{}' must be optional", field.name());
    }
  }

  std::unordered_map<std::string, int32_t, StringHash, std::equal_to<>> name_to_id;
  NameToIdVisitor name_visitor(name_to_id, /*id_to_name=*/nullptr);
  return VisitTypeInline(schema, &name_visitor, /*path=*/"", /*short_path=*/"");
}

}  // namespace

Status ViewMetadata::Validate() const {
  if (format_version != ViewMetadata::kSupportedViewFormatVersion) {
    return ValidationFailed("Unsupported view format version: {}",
                            static_cast<int>(format_version));
  }
  std::unordered_set<int32_t> schema_ids;
  for (const auto& schema : schemas) {
    if (schema == nullptr) {
      return ValidationFailed("View schemas must not be null");
    }
    if (!schema_ids.insert(schema->schema_id()).second) {
      return ValidationFailed("Duplicate view schema ID: {}", schema->schema_id());
    }
    if (auto status = ValidateViewSchema(*schema); !status.has_value()) {
      return ValidationFailed("Invalid view schema {}: {}", schema->schema_id(),
                              status.error().message);
    }
  }
  std::unordered_set<int32_t> version_ids;
  for (const auto& version : versions) {
    if (version == nullptr) {
      return ValidationFailed("View versions must not be null");
    }
    if (!version_ids.insert(version->version_id).second) {
      return ValidationFailed("Duplicate view version ID: {}", version->version_id);
    }
  }
  return {};
}

Result<std::shared_ptr<ViewVersion>> ViewMetadata::CurrentVersion() const {
  return VersionById(current_version_id);
}

Result<std::shared_ptr<ViewVersion>> ViewMetadata::VersionById(int32_t version_id) const {
  auto iter = std::ranges::find_if(versions, [version_id](const auto& version) {
    return version != nullptr && version->version_id == version_id;
  });
  if (iter == versions.end()) {
    return NotFound("View version with ID {} is not found", version_id);
  }
  return *iter;
}

Result<std::shared_ptr<Schema>> ViewMetadata::CurrentSchema() const {
  ICEBERG_ASSIGN_OR_RAISE(auto version, CurrentVersion());
  return SchemaById(version->schema_id);
}

Result<std::shared_ptr<Schema>> ViewMetadata::SchemaById(int32_t schema_id) const {
  auto iter = std::ranges::find_if(schemas, [schema_id](const auto& schema) {
    return schema != nullptr && schema->schema_id() == schema_id;
  });
  if (iter == schemas.end()) {
    return NotFound("View schema with ID {} is not found", schema_id);
  }
  return *iter;
}

bool ViewMetadata::Equals(const ViewMetadata& other) const {
  auto shared_ptr_equals = [](const auto& lhs, const auto& rhs) {
    if (lhs == nullptr || rhs == nullptr) {
      return lhs == rhs;
    }
    return *lhs == *rhs;
  };
  return format_version == other.format_version && view_uuid == other.view_uuid &&
         location == other.location && schemas.size() == other.schemas.size() &&
         std::equal(schemas.begin(), schemas.end(), other.schemas.begin(),
                    shared_ptr_equals) &&
         current_version_id == other.current_version_id &&
         versions.size() == other.versions.size() &&
         std::equal(versions.begin(), versions.end(), other.versions.begin(),
                    shared_ptr_equals) &&
         version_log == other.version_log &&
         properties.configs() == other.properties.configs();
}

}  // namespace iceberg
