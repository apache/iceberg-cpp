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

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <utility>

#include <nlohmann/json.hpp>

#include "iceberg/json_serde_internal.h"
#include "iceberg/partition_spec.h"
#include "iceberg/schema.h"
#include "iceberg/util/json_util_internal.h"
#include "iceberg/util/macros.h"
#include "iceberg/util/string_util.h"
#include "iceberg/util/timepoint.h"
#include "iceberg/view/json_serde_internal.h"

namespace iceberg {
namespace {

constexpr std::string_view kType = "type";
constexpr std::string_view kSql = "sql";
constexpr std::string_view kDialect = "dialect";
constexpr std::string_view kVersionId = "version-id";
constexpr std::string_view kSchemaId = "schema-id";
constexpr std::string_view kTimestampMs = "timestamp-ms";
constexpr std::string_view kSummary = "summary";
constexpr std::string_view kRepresentations = "representations";
constexpr std::string_view kDefaultCatalog = "default-catalog";
constexpr std::string_view kDefaultNamespace = "default-namespace";
constexpr std::string_view kViewUuid = "view-uuid";
constexpr std::string_view kFormatVersion = "format-version";
constexpr std::string_view kLocation = "location";
constexpr std::string_view kCurrentVersionId = "current-version-id";
constexpr std::string_view kVersions = "versions";
constexpr std::string_view kSchemas = "schemas";
constexpr std::string_view kVersionLog = "version-log";
constexpr std::string_view kProperties = "properties";

// The DOM parser converts overflowing integer literals to doubles. SAX still
// provides the original token, so distinguish them from floating-point literals.
class JsonIntegerValidator final : public nlohmann::json_sax<nlohmann::json> {
 public:
  bool null() override { return true; }
  bool boolean(bool) override { return true; }
  bool number_integer(number_integer_t) override { return true; }
  bool number_unsigned(number_unsigned_t) override { return true; }
  bool number_float(number_float_t, const string_t& token) override {
    return token.find_first_of(".eE") != std::string::npos;
  }
  bool string(string_t&) override { return true; }
  bool binary(binary_t&) override { return true; }
  bool start_object(std::size_t) override { return true; }
  bool key(string_t&) override { return true; }
  bool end_object() override { return true; }
  bool start_array(std::size_t) override { return true; }
  bool end_array() override { return true; }
  bool parse_error(std::size_t, const std::string&,
                   const nlohmann::detail::exception&) override {
    return false;
  }
};

Status RequireObject(const nlohmann::json& json, std::string_view description) {
  if (!json.is_object()) {
    return JsonParseError("{} must be an object, but is {}", description,
                          json.type_name());
  }
  return {};
}

Result<nlohmann::json> RequiredArray(const nlohmann::json& json, std::string_view key) {
  ICEBERG_ASSIGN_OR_RAISE(auto array, GetJsonValue<nlohmann::json>(json, key));
  if (!array.is_array()) {
    return JsonParseError("'{}' must be an array, but is {}", key, array.type_name());
  }
  return array;
}

bool IsSqlType(std::string_view type) {
  return StringUtils::EqualsIgnoreCase(type, kSqlRepresentationType) ||
         StringUtils::EqualsIgnoreCase(type, "ſql");
}

Status ValidateRepresentation(const ViewRepresentation& representation) {
  if (const auto* sql = GetSql(representation)) {
    if (sql->sql.empty() || sql->dialect.empty()) {
      return Invalid("SQL view representations require non-empty SQL and dialect");
    }
  } else {
    const auto& unknown = std::get<UnknownViewRepresentation>(representation);
    if (unknown.type.empty() || IsSqlType(unknown.type)) {
      return Invalid("Unknown view representation must have a non-SQL type");
    }
    if (unknown.extra_fields.contains("type")) {
      return Invalid("Unknown view representation fields must not contain 'type'");
    }
  }
  return {};
}

}  // namespace

Result<nlohmann::json> ToJson(const ViewRepresentation& representation) {
  ICEBERG_RETURN_UNEXPECTED(ValidateRepresentation(representation));
  if (const auto* sql = GetSql(representation)) {
    return nlohmann::json{
        {kType, kSqlRepresentationType}, {kSql, sql->sql}, {kDialect, sql->dialect}};
  }
  const auto& unknown = std::get<UnknownViewRepresentation>(representation);
  nlohmann::json json = unknown.extra_fields;
  json[kType] = unknown.type;
  return json;
}

Result<ViewRepresentation> ViewRepresentationFromJson(const nlohmann::json& json) {
  ICEBERG_RETURN_UNEXPECTED(RequireObject(json, "View representation"));
  ICEBERG_ASSIGN_OR_RAISE(auto type, GetJsonValue<std::string>(json, kType));
  ViewRepresentation representation;
  if (IsSqlType(type)) {
    ICEBERG_ASSIGN_OR_RAISE(auto sql, GetJsonValue<std::string>(json, kSql));
    ICEBERG_ASSIGN_OR_RAISE(auto dialect, GetJsonValue<std::string>(json, kDialect));
    representation =
        SqlViewRepresentation{.sql = std::move(sql), .dialect = std::move(dialect)};
  } else {
    auto fields = json.get<nlohmann::json::object_t>();
    fields.erase(std::string(kType));
    representation = UnknownViewRepresentation{.type = std::move(type),
                                               .extra_fields = std::move(fields)};
  }
  ICEBERG_RETURN_UNEXPECTED(ValidateRepresentation(representation));
  return representation;
}

Result<nlohmann::json> ToJson(const ViewVersion& version) {
  nlohmann::json representations = nlohmann::json::array();
  for (const auto& representation : version.representations) {
    ICEBERG_ASSIGN_OR_RAISE(auto value, ToJson(representation));
    representations.push_back(std::move(value));
  }
  nlohmann::json json{{kVersionId, version.version_id},
                      {kSchemaId, version.schema_id},
                      {kTimestampMs, version.timestamp_ms.time_since_epoch().count()},
                      {kSummary, version.summary},
                      {kRepresentations, std::move(representations)},
                      {kDefaultNamespace, ToJson(version.default_namespace)}};
  SetOptionalField(json, kDefaultCatalog, version.default_catalog);
  return json;
}

Result<ViewVersion> ViewVersionFromJson(const nlohmann::json& json) {
  ICEBERG_RETURN_UNEXPECTED(RequireObject(json, "View version"));
  ViewVersion version;
  ICEBERG_ASSIGN_OR_RAISE(version.version_id, GetJsonInteger<int32_t>(json, kVersionId));
  ICEBERG_ASSIGN_OR_RAISE(version.schema_id, GetJsonInteger<int32_t>(json, kSchemaId));
  ICEBERG_ASSIGN_OR_RAISE(auto timestamp, GetJsonInteger<int64_t>(json, kTimestampMs));
  version.timestamp_ms = TimePointMsFromUnixMs(timestamp);
  if (!json.contains(kSummary)) {
    return JsonParseError("Missing 'summary' in view version");
  }
  ICEBERG_ASSIGN_OR_RAISE(version.summary, FromJsonMap(json, kSummary));
  ICEBERG_ASSIGN_OR_RAISE(auto representations, RequiredArray(json, kRepresentations));
  for (const auto& representation : representations) {
    ICEBERG_ASSIGN_OR_RAISE(auto value, ViewRepresentationFromJson(representation));
    version.representations.push_back(std::move(value));
  }
  ICEBERG_ASSIGN_OR_RAISE(version.default_catalog,
                          GetJsonValueOptional<std::string>(json, kDefaultCatalog));
  ICEBERG_ASSIGN_OR_RAISE(auto ns, GetJsonValue<nlohmann::json>(json, kDefaultNamespace));
  ICEBERG_ASSIGN_OR_RAISE(version.default_namespace, NamespaceFromJson(ns));
  return version;
}

nlohmann::json ToJson(const ViewHistoryEntry& entry) {
  return {{kTimestampMs, entry.timestamp_ms.time_since_epoch().count()},
          {kVersionId, entry.version_id}};
}

Result<ViewHistoryEntry> ViewHistoryEntryFromJson(const nlohmann::json& json) {
  ICEBERG_RETURN_UNEXPECTED(RequireObject(json, "View history entry"));
  ICEBERG_ASSIGN_OR_RAISE(auto timestamp, GetJsonInteger<int64_t>(json, kTimestampMs));
  ICEBERG_ASSIGN_OR_RAISE(auto version, GetJsonInteger<int32_t>(json, kVersionId));
  return ViewHistoryEntry{.timestamp_ms = TimePointMsFromUnixMs(timestamp),
                          .version_id = version};
}

Result<nlohmann::json> ToJson(const ViewMetadata& metadata) {
  ICEBERG_RETURN_UNEXPECTED(metadata.Validate());
  nlohmann::json schemas = nlohmann::json::array();
  for (const auto& schema : metadata.schemas) {
    ICEBERG_ASSIGN_OR_RAISE(auto value, ToJson(*schema));
    schemas.push_back(std::move(value));
  }
  nlohmann::json versions = nlohmann::json::array();
  for (const auto& version : metadata.versions) {
    ICEBERG_ASSIGN_OR_RAISE(auto value, ToJson(*version));
    versions.push_back(std::move(value));
  }
  nlohmann::json history = nlohmann::json::array();
  for (const auto& entry : metadata.version_log) {
    history.push_back(ToJson(entry));
  }
  nlohmann::json json{
      {kViewUuid, metadata.view_uuid},  {kFormatVersion, metadata.format_version},
      {kLocation, metadata.location},   {kCurrentVersionId, metadata.current_version_id},
      {kSchemas, std::move(schemas)},   {kVersions, std::move(versions)},
      {kVersionLog, std::move(history)}};
  SetContainerField(json, kProperties, metadata.properties);
  return json;
}

Result<std::string> ToJsonString(const ViewMetadata& metadata) {
  ICEBERG_ASSIGN_OR_RAISE(auto json, ToJson(metadata));
  return ToJsonString(json);
}

Result<std::unique_ptr<ViewMetadata>> ViewMetadataFromJson(const nlohmann::json& json) {
  ICEBERG_RETURN_UNEXPECTED(RequireObject(json, "View metadata"));
  auto metadata = std::make_unique<ViewMetadata>();
  ICEBERG_ASSIGN_OR_RAISE(metadata->format_version,
                          GetJsonInteger<int8_t>(json, kFormatVersion));
  if (metadata->format_version != ViewMetadata::kSupportedViewFormatVersion) {
    return JsonParseError("Unsupported view format version: {}",
                          static_cast<int>(metadata->format_version));
  }
  ICEBERG_ASSIGN_OR_RAISE(metadata->view_uuid,
                          GetJsonValue<std::string>(json, kViewUuid));
  ICEBERG_ASSIGN_OR_RAISE(metadata->location, GetJsonValue<std::string>(json, kLocation));
  ICEBERG_ASSIGN_OR_RAISE(metadata->current_version_id,
                          GetJsonInteger<int32_t>(json, kCurrentVersionId));
  ICEBERG_ASSIGN_OR_RAISE(auto schemas, RequiredArray(json, kSchemas));
  for (const auto& schema : schemas) {
    ICEBERG_RETURN_UNEXPECTED(GetJsonInteger<int32_t>(schema, kSchemaId));
    ICEBERG_ASSIGN_OR_RAISE(auto value, SchemaFromJson(schema));
    metadata->schemas.push_back(std::move(value));
  }
  ICEBERG_ASSIGN_OR_RAISE(auto versions, RequiredArray(json, kVersions));
  for (const auto& version : versions) {
    ICEBERG_ASSIGN_OR_RAISE(auto value, ViewVersionFromJson(version));
    metadata->versions.push_back(std::make_shared<ViewVersion>(std::move(value)));
  }
  ICEBERG_ASSIGN_OR_RAISE(auto history, RequiredArray(json, kVersionLog));
  for (const auto& entry : history) {
    ICEBERG_ASSIGN_OR_RAISE(auto value, ViewHistoryEntryFromJson(entry));
    metadata->version_log.push_back(value);
  }
  ICEBERG_ASSIGN_OR_RAISE(metadata->properties, FromJsonMap(json, kProperties));
  ICEBERG_RETURN_UNEXPECTED(metadata->Validate());
  return metadata;
}

Result<std::unique_ptr<ViewMetadata>> ViewMetadataFromJsonString(
    std::string_view json_string) {
  ICEBERG_ASSIGN_OR_RAISE(auto json, ParseJsonString(json_string));
  // Syntax and nesting limits have already been checked. Validate the original
  // number tokens before accepting payloads that the DOM cannot preserve.
  JsonIntegerValidator validator;
  if (!nlohmann::json::sax_parse(json_string, &validator)) {
    return JsonParseError("JSON integer literal is outside the supported 64-bit range");
  }
  return ViewMetadataFromJson(json);
}

}  // namespace iceberg
