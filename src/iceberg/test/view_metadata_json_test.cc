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

#include <cstdint>
#include <limits>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <gtest/gtest.h>
#include <nlohmann/json.hpp>

#include "iceberg/schema.h"
#include "iceberg/test/matchers.h"
#include "iceberg/test/view_metadata_json_fixtures.h"
#include "iceberg/util/json_util_internal.h"
#include "iceberg/util/timepoint.h"
#include "iceberg/view/json_serde_internal.h"
#include "iceberg/view/view_properties.h"

namespace iceberg {
namespace {

using nlohmann::json;

json ValidMetadataJson() { return json::parse(test::kRustViewMetadataV1Valid); }

constexpr std::string_view kRawValuePlaceholder = "raw-json-placeholder";

std::string DumpWithRawJson(const json& value, std::string_view raw_json) {
  auto source = value.dump();
  const auto placeholder = json(kRawValuePlaceholder).dump();
  source.replace(source.find(placeholder), placeholder.size(), raw_json);
  return source;
}

struct ReferenceFixture {
  std::string name;
  std::string_view source;
  std::optional<ErrorKind> error;
};

class ViewMetadataReferenceJsonTest : public ::testing::TestWithParam<ReferenceFixture> {
};

TEST_P(ViewMetadataReferenceJsonTest, ParseAndRoundTrip) {
  const auto& fixture = GetParam();
  auto parsed = ViewMetadataFromJsonString(fixture.source);
  if (fixture.error.has_value()) {
    EXPECT_THAT(parsed, IsError(*fixture.error));
    return;
  }
  ASSERT_THAT(parsed, IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto serialized, ToJson(**parsed));
  auto expected = json::parse(fixture.source);
  // Java's fixture carries a legacy field outside the view format. The current
  // schema is derived from the current version instead of serializing that field.
  expected.erase("current-schema-id");
  EXPECT_EQ(serialized, expected);
  ICEBERG_UNWRAP_OR_FAIL(auto first, ToJsonString(**parsed));
  ICEBERG_UNWRAP_OR_FAIL(auto restored, ViewMetadataFromJsonString(first));
  EXPECT_EQ(**parsed, *restored);
  ICEBERG_UNWRAP_OR_FAIL(auto second, ToJsonString(*restored));
  EXPECT_EQ(first, second);
}

INSTANTIATE_TEST_SUITE_P(
    JavaAndRust, ViewMetadataReferenceJsonTest,
    ::testing::Values(
        ReferenceFixture{"JavaValid", test::kJavaValidViewMetadata, std::nullopt},
        ReferenceFixture{"JavaInvalidSchema", test::kJavaViewMetadataInvalidCurrentSchema,
                         std::nullopt},
        ReferenceFixture{"JavaInvalidVersion",
                         test::kJavaViewMetadataInvalidCurrentVersion, std::nullopt},
        ReferenceFixture{"JavaMissingVersion",
                         test::kJavaViewMetadataMissingCurrentVersion,
                         ErrorKind::kJsonParseError},
        ReferenceFixture{"JavaMissingLocation", test::kJavaViewMetadataMissingLocation,
                         ErrorKind::kJsonParseError},
        ReferenceFixture{"JavaDuplicateDialects",
                         test::kJavaViewMetadataMultipleSQLsForDialect, std::nullopt},
        ReferenceFixture{"RustValid", test::kRustViewMetadataV1Valid, std::nullopt},
        ReferenceFixture{"RustUnsupportedVersion",
                         test::kRustViewMetadataUnsupportedVersion,
                         ErrorKind::kJsonParseError},
        ReferenceFixture{"RustVersionNotFound",
                         test::kRustViewMetadataV1CurrentVersionNotFound, std::nullopt},
        ReferenceFixture{"RustMissingVersion",
                         test::kRustViewMetadataV1MissingCurrentVersion,
                         ErrorKind::kJsonParseError},
        ReferenceFixture{"RustMissingSchema", test::kRustViewMetadataV1MissingSchema,
                         ErrorKind::kJsonParseError},
        ReferenceFixture{"RustSchemaNotFound", test::kRustViewMetadataV1SchemaNotFound,
                         std::nullopt}),
    [](const ::testing::TestParamInfo<ReferenceFixture>& info) {
      return info.param.name;
    });

TEST(ViewMetadataJsonTest, RequiresTopLevelFields) {
  for (const auto* key : {"view-uuid", "format-version", "location", "schemas",
                          "current-version-id", "versions", "version-log"}) {
    SCOPED_TRACE(key);
    auto value = ValidMetadataJson();
    value.erase(key);
    EXPECT_THAT(ViewMetadataFromJson(value), IsError(ErrorKind::kJsonParseError));
    value[key] = nullptr;
    EXPECT_THAT(ViewMetadataFromJson(value), IsError(ErrorKind::kJsonParseError));
  }
}

TEST(ViewMetadataJsonTest, RequiresVersionFields) {
  for (const auto* key : {"version-id", "schema-id", "timestamp-ms", "summary",
                          "representations", "default-namespace"}) {
    SCOPED_TRACE(key);
    auto value = ValidMetadataJson();
    value["versions"][0].erase(key);
    EXPECT_THAT(ViewMetadataFromJson(value), IsError(ErrorKind::kJsonParseError));
    value["versions"][0][key] = nullptr;
    EXPECT_THAT(ViewMetadataFromJson(value), IsError(ErrorKind::kJsonParseError));
  }
}

TEST(ViewMetadataJsonTest, RequiresHistoryFields) {
  for (const auto* key : {"version-id", "timestamp-ms"}) {
    auto value = ValidMetadataJson();
    value["version-log"][0].erase(key);
    EXPECT_THAT(ViewMetadataFromJson(value), IsError(ErrorKind::kJsonParseError));
  }
}

TEST(ViewMetadataJsonTest, DefaultsMissingOrNullSchemaId) {
  auto value = ValidMetadataJson();
  value["versions"][0]["schema-id"] = Schema::kInitialSchemaId;
  value["schemas"][0].erase("schema-id");
  auto with_null = value;
  with_null["schemas"][0]["schema-id"] = nullptr;
  for (const auto* input : {&value, &with_null}) {
    ICEBERG_UNWRAP_OR_FAIL(auto metadata, ViewMetadataFromJsonString(input->dump()));
    ICEBERG_UNWRAP_OR_FAIL(auto schema, metadata->CurrentSchema());
    EXPECT_EQ(schema->schema_id(), Schema::kInitialSchemaId);
    ICEBERG_UNWRAP_OR_FAIL(auto serialized, ToJson(*metadata));
    EXPECT_EQ(serialized["schemas"][0]["schema-id"], Schema::kInitialSchemaId);
  }
  auto duplicate = value["schemas"][0];
  duplicate["schema-id"] = Schema::kInitialSchemaId;
  value["schemas"].push_back(std::move(duplicate));
  EXPECT_THAT(ViewMetadataFromJson(value), IsError(ErrorKind::kValidationFailed));
}

TEST(ViewMetadataJsonTest, RequiresSqlRepresentationFields) {
  for (const auto* key : {"type", "sql", "dialect"}) {
    SCOPED_TRACE(key);
    auto value = ValidMetadataJson();
    value["versions"][0]["representations"][0].erase(key);
    EXPECT_THAT(ViewMetadataFromJson(value), IsError(ErrorKind::kJsonParseError));
    value["versions"][0]["representations"][0][key] = nullptr;
    EXPECT_THAT(ViewMetadataFromJson(value), IsError(ErrorKind::kJsonParseError));
  }
}

TEST(ViewMetadataJsonTest, RejectsWrongJsonShapes) {
  for (const auto& value :
       {json(nullptr), json(true), json(1), json("metadata"), json::array()}) {
    EXPECT_THAT(ViewMetadataFromJson(value), IsError(ErrorKind::kJsonParseError));
  }
  for (const auto* path :
       {"/schemas", "/versions", "/version-log", "/versions/0/representations",
        "/versions/0/default-namespace"}) {
    SCOPED_TRACE(path);
    auto value = ValidMetadataJson();
    value[json::json_pointer(path)] = json::object();
    EXPECT_THAT(ViewMetadataFromJson(value), IsError(ErrorKind::kJsonParseError));
  }
  for (const auto* path :
       {"/schemas/0", "/versions/0", "/version-log/0", "/versions/0/representations/0",
        "/properties", "/versions/0/summary"}) {
    SCOPED_TRACE(path);
    auto value = ValidMetadataJson();
    value[json::json_pointer(path)] = json::array();
    EXPECT_THAT(ViewMetadataFromJson(value), IsError(ErrorKind::kJsonParseError));
  }
}

TEST(ViewMetadataJsonTest, RejectsNonArraySchemaFields) {
  auto value = ValidMetadataJson();
  const json field_map{{"field", value["schemas"][0]["fields"][0]}};
  for (const auto& fields :
       {json::object(), field_map, json(nullptr), json(false), json(1), json("fields")}) {
    SCOPED_TRACE(fields.dump());
    value["schemas"][0]["fields"] = fields;
    EXPECT_THAT(ViewMetadataFromJson(value), IsError(ErrorKind::kJsonParseError));
    EXPECT_THAT(ViewMetadataFromJsonString(value.dump()),
                IsError(ErrorKind::kJsonParseError));
  }
  value["schemas"][0]["fields"] = json::array();
  EXPECT_THAT(ViewMetadataFromJson(value), IsOk());
}

TEST(ViewMetadataJsonTest, RejectsNonArrayNestedStructFields) {
  const json structure{{"type", "struct"}, {"fields", json::array()}};
  const std::vector<std::pair<json, std::string>> types{{structure, "/fields"},
                                                        {{{"type", "list"},
                                                          {"element-id", 3},
                                                          {"element-required", false},
                                                          {"element", structure}},
                                                         "/element/fields"},
                                                        {{{"type", "map"},
                                                          {"key-id", 3},
                                                          {"key", structure},
                                                          {"value-id", 4},
                                                          {"value", "int"},
                                                          {"value-required", false}},
                                                         "/key/fields"},
                                                        {{{"type", "map"},
                                                          {"key-id", 3},
                                                          {"key", "int"},
                                                          {"value-id", 4},
                                                          {"value", structure},
                                                          {"value-required", false}},
                                                         "/value/fields"}};
  for (const auto& [type, path] : types) {
    SCOPED_TRACE(type.dump());
    auto value = ValidMetadataJson();
    value["schemas"][0]["fields"][0]["type"] = type;
    ASSERT_THAT(ViewMetadataFromJson(value), IsOk());
    value["schemas"][0]["fields"][0]["type"][json::json_pointer(path)] = json::object();
    EXPECT_THAT(ViewMetadataFromJson(value), IsError(ErrorKind::kJsonParseError));
  }
}

TEST(ViewMetadataJsonTest, RejectsNonStringValues) {
  for (const auto* path :
       {"/view-uuid", "/location", "/properties/comment", "/versions/0/default-catalog",
        "/versions/0/default-namespace/0", "/versions/0/summary/engine-name",
        "/versions/0/representations/0/type", "/versions/0/representations/0/sql",
        "/versions/0/representations/0/dialect"}) {
    SCOPED_TRACE(path);
    auto value = ValidMetadataJson();
    value[json::json_pointer(path)] = 1;
    EXPECT_THAT(ViewMetadataFromJson(value), IsError(ErrorKind::kJsonParseError));
  }
}

TEST(ViewMetadataJsonTest, RejectsLossyIntegerConversions) {
  for (const auto* path :
       {"/format-version", "/current-version-id", "/schemas/0/schema-id",
        "/schemas/0/fields/0/id", "/versions/0/version-id", "/versions/0/schema-id",
        "/versions/0/timestamp-ms", "/version-log/0/version-id",
        "/version-log/0/timestamp-ms"}) {
    SCOPED_TRACE(path);
    for (const auto& invalid : {json(true), json("1"), json(1.0), json(1.5),
                                json(std::numeric_limits<uint64_t>::max())}) {
      auto value = ValidMetadataJson();
      value[json::json_pointer(path)] = invalid;
      EXPECT_THAT(ViewMetadataFromJson(value), IsError(ErrorKind::kJsonParseError));
    }
  }
  auto value = ValidMetadataJson();
  value["format-version"] = 257;
  EXPECT_THAT(ViewMetadataFromJson(value), IsError(ErrorKind::kJsonParseError));
  value = ValidMetadataJson();
  value["current-version-id"] = int64_t{1} << 32;
  EXPECT_THAT(ViewMetadataFromJson(value), IsError(ErrorKind::kJsonParseError));
}

TEST(ViewMetadataJsonTest, PreservesTimestampLimits) {
  for (const auto timestamp :
       {std::numeric_limits<int64_t>::min(), std::numeric_limits<int64_t>::max()}) {
    auto value = ValidMetadataJson();
    value["versions"][0]["timestamp-ms"] = timestamp;
    value["version-log"][0]["timestamp-ms"] = timestamp;
    ICEBERG_UNWRAP_OR_FAIL(auto parsed, ViewMetadataFromJson(value));
    EXPECT_EQ(UnixMsFromTimePointMs(parsed->versions[0]->timestamp_ms), timestamp);
    ICEBERG_UNWRAP_OR_FAIL(auto serialized, ToJson(*parsed));
    EXPECT_EQ(serialized, value);
  }
}

TEST(ViewMetadataJsonTest, AcceptsOptionalFieldsAndEmptyNamespace) {
  auto value = ValidMetadataJson();
  value.erase("properties");
  value["versions"][0].erase("default-catalog");
  value["versions"][0]["default-namespace"] = json::array();
  ICEBERG_UNWRAP_OR_FAIL(auto parsed, ViewMetadataFromJson(value));
  EXPECT_TRUE(parsed->properties.configs().empty());
  EXPECT_FALSE(parsed->versions[0]->default_catalog.has_value());
  EXPECT_TRUE(parsed->versions[0]->default_namespace.levels.empty());
  ICEBERG_UNWRAP_OR_FAIL(auto serialized, ToJson(*parsed));
  EXPECT_EQ(serialized, value);
  value["versions"][0]["default-catalog"] = nullptr;
  EXPECT_THAT(ViewMetadataFromJson(value), IsOk());
  value["properties"] = nullptr;
  EXPECT_THAT(ViewMetadataFromJson(value), IsError(ErrorKind::kJsonParseError));
}

TEST(ViewMetadataJsonTest, RejectsNulInDefaultNamespace) {
  const std::string invalid_level("a\0b", 3);
  auto value = ValidMetadataJson();
  value["versions"][0]["default-namespace"] = json::array({invalid_level});
  EXPECT_THAT(ViewMetadataFromJsonString(value.dump()),
              IsError(ErrorKind::kJsonParseError));
}

TEST(ViewMetadataJsonTest, RoundTripsLegacyMetadata) {
  const std::vector<std::pair<std::string, json>> invalid_values{
      {"/view-uuid", "x"},
      {"/location", ""},
      {"/schemas", json::array()},
      {"/versions", json::array()},
      {"/current-version-id", 99},
      {"/versions/0/schema-id", 99},
      {"/version-log/0/version-id", 99},
      {"/versions/0/representations/0/sql", ""},
      {"/versions/0/representations/0/dialect", ""}};
  for (const auto& [path, invalid] : invalid_values) {
    SCOPED_TRACE(path);
    auto value = ValidMetadataJson();
    value[json::json_pointer(path)] = invalid;
    ICEBERG_UNWRAP_OR_FAIL(auto metadata, ViewMetadataFromJson(value));
    EXPECT_THAT(metadata->Validate(), IsOk());
    metadata->properties.mutable_configs()["comment"] = "updated property";
    value["properties"]["comment"] = "updated property";
    ICEBERG_UNWRAP_OR_FAIL(auto serialized, ToJson(*metadata));
    EXPECT_EQ(serialized, value);
    ICEBERG_UNWRAP_OR_FAIL(auto text, ToJsonString(*metadata));
    ICEBERG_UNWRAP_OR_FAIL(auto restored, ViewMetadataFromJsonString(text));
    EXPECT_EQ(*metadata, *restored);
  }
}

TEST(ViewMetadataJsonTest, RejectsAmbiguousIdsAndMalformedSchemaStructure) {
  for (const auto* key : {"schemas", "versions"}) {
    auto value = ValidMetadataJson();
    value[key].push_back(value[key][0]);
    EXPECT_THAT(ViewMetadataFromJson(value), IsError(ErrorKind::kValidationFailed));
  }
  auto value = ValidMetadataJson();
  value["schemas"][0]["fields"][1]["id"] = 1;
  EXPECT_THAT(ViewMetadataFromJson(value), IsError(ErrorKind::kValidationFailed));
}

TEST(ViewMetadataJsonTest, RoundTripsUnicodeDuplicateDialects) {
  auto value = ValidMetadataJson();
  auto& representations = value["versions"][0]["representations"];
  representations[0]["dialect"] = "Éngine";
  auto duplicate = representations[0];
  duplicate["dialect"] = "éngine";
  representations.push_back(std::move(duplicate));
  ICEBERG_UNWRAP_OR_FAIL(auto metadata, ViewMetadataFromJson(value));
  EXPECT_THAT(metadata->Validate(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto serialized, ToJson(*metadata));
  EXPECT_EQ(serialized, value);
}

TEST(ViewMetadataJsonTest, KeepsOnlyTheNormalizedUnknownType) {
  for (const auto& [input, expected] :
       std::vector<std::pair<std::string_view, std::string_view>>{{"CyPhEr", "cypher"},
                                                                  {"", ""}}) {
    SCOPED_TRACE(input);
    const json value{{"type", input}, {"payload", {{"answer", 42}}}};
    ICEBERG_UNWRAP_OR_FAIL(auto representation, ViewRepresentationFromJson(value));
    const ViewRepresentation expected_repr =
        UnknownViewRepresentation{.type = std::string(expected)};
    EXPECT_EQ(representation, expected_repr);
    EXPECT_THAT(ToJson(representation), IsError(ErrorKind::kNotSupported));
  }
}

TEST(ViewMetadataJsonTest, RejectsWritesWithAnUnknownHistoricalRepresentation) {
  auto value = json::parse(test::kJavaValidViewMetadata);
  value["versions"][0]["representations"].push_back(
      {{"type", "FuTuRe"}, {"payload", kRawValuePlaceholder}});
  const auto text = DumpWithRawJson(value, "[9007199254740993.0,18446744073709551616]");
  ICEBERG_UNWRAP_OR_FAIL(auto metadata, ViewMetadataFromJsonString(text));
  EXPECT_THAT(metadata->Validate(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto current, metadata->CurrentVersion());
  ASSERT_NE(GetSql(current->representations.front()), nullptr);
  EXPECT_EQ(RepresentationType(metadata->versions[0]->representations.back()), "future");

  metadata->properties.mutable_configs()["comment"] = "updated property";
  auto serialized = ToJsonString(*metadata);
  EXPECT_THAT(serialized, IsError(ErrorKind::kNotSupported));
  EXPECT_THAT(
      serialized,
      HasErrorMessage("Cannot serialize unsupported view representation: future"));
}

TEST(ViewMetadataJsonTest, ChecksIntegerRangeOnlyForKnownFields) {
  constexpr std::string_view kLargeInteger = "18446744073709551616";
  auto value = ValidMetadataJson();
  value["vendor-counter"] = kRawValuePlaceholder;
  ICEBERG_UNWRAP_OR_FAIL(
      auto metadata, ViewMetadataFromJsonString(DumpWithRawJson(value, kLargeInteger)));
  ICEBERG_UNWRAP_OR_FAIL(auto serialized, ToJson(*metadata));
  EXPECT_EQ(serialized, ValidMetadataJson());

  value.erase("vendor-counter");
  value["current-version-id"] = kRawValuePlaceholder;
  EXPECT_THAT(ViewMetadataFromJsonString(DumpWithRawJson(value, kLargeInteger)),
              IsError(ErrorKind::kJsonParseError));
}

TEST(ViewMetadataJsonTest, ReservesTheSqlDiscriminator) {
  for (const auto* type : {"sql", "SQL", "SqL"}) {
    SCOPED_TRACE(type);
    const json value{{"type", type}, {"sql", "SELECT 1"}, {"dialect", "spark"}};
    ICEBERG_UNWRAP_OR_FAIL(auto representation, ViewRepresentationFromJson(value));
    ASSERT_NE(GetSql(representation), nullptr);
    ICEBERG_UNWRAP_OR_FAIL(auto serialized, ToJson(representation));
    EXPECT_EQ(serialized["type"], "sql");
    EXPECT_THAT(ViewRepresentationFromJson(json{{"type", type}}),
                IsError(ErrorKind::kJsonParseError));
    ViewRepresentation invalid = UnknownViewRepresentation{.type = type};
    EXPECT_THAT(ToJson(invalid), IsError(ErrorKind::kNotSupported));
  }
}

TEST(ViewMetadataJsonTest, LongSTypeIsAnOpaqueRepresentation) {
  // "ſql" (U+017F LATIN SMALL LETTER LONG S) does not case-fold to "sql" under
  // the shared discriminator policy, so it is an unknown type.
  const json value{{"type", "ſql"}, {"payload", {{"answer", 42}}}};
  ICEBERG_UNWRAP_OR_FAIL(auto representation, ViewRepresentationFromJson(value));
  const auto* unknown = std::get_if<UnknownViewRepresentation>(&representation);
  ASSERT_NE(unknown, nullptr);
  EXPECT_EQ(unknown->type, "ſql");
  EXPECT_THAT(ToJson(representation), IsError(ErrorKind::kNotSupported));
}

TEST(ViewMetadataJsonTest, PreservesLegacyEmptySchemaFieldName) {
  auto value = ValidMetadataJson();
  value["schemas"][0]["fields"][0]["name"] = "";
  value["schemas"][0]["fields"][0]["write-default"] = 7;
  ICEBERG_UNWRAP_OR_FAIL(auto metadata, ViewMetadataFromJson(value));
  EXPECT_THAT(metadata->Validate(), IsOk());

  metadata->properties.mutable_configs()["comment"] = "updated property";
  value["properties"]["comment"] = "updated property";
  ICEBERG_UNWRAP_OR_FAIL(auto serialized, ToJsonString(*metadata));
  EXPECT_EQ(json::parse(serialized), value);
}

TEST(ViewMetadataJsonTest, RejectsNullEntriesWhenSerializing) {
  ICEBERG_UNWRAP_OR_FAIL(auto metadata, ViewMetadataFromJson(ValidMetadataJson()));
  ICEBERG_UNWRAP_OR_FAIL(auto before, ViewMetadataFromJson(ValidMetadataJson()));
  EXPECT_THAT(ToJson(*metadata), IsOk());
  EXPECT_EQ(*metadata, *before);
  metadata->schemas.push_back(nullptr);
  EXPECT_THAT(ToJson(*metadata), IsError(ErrorKind::kValidationFailed));
  EXPECT_THAT(ToJsonString(*metadata), IsError(ErrorKind::kValidationFailed));
  metadata->schemas.pop_back();
  metadata->versions.push_back(nullptr);
  EXPECT_THAT(ToJson(*metadata), IsError(ErrorKind::kValidationFailed));
}

TEST(ViewMetadataJsonTest, ReusesViewSchemaRules) {
  auto value = ValidMetadataJson();
  value["schemas"][0]["fields"] = json::array(
      {{{"id", 1}, {"name", "unknown"}, {"required", false}, {"type", "unknown"}},
       {{"id", 2}, {"name", "ts"}, {"required", false}, {"type", "timestamp_ns"}}});
  ICEBERG_UNWRAP_OR_FAIL(auto metadata, ViewMetadataFromJson(value));
  ICEBERG_UNWRAP_OR_FAIL(auto serialized, ToJson(*metadata));
  EXPECT_EQ(serialized, value);
}

TEST(ViewMetadataJsonTest, DefersMissingReferencesUntilAccess) {
  auto value = ValidMetadataJson();
  value["versions"][0]["schema-id"] = 99;
  ICEBERG_UNWRAP_OR_FAIL(auto metadata, ViewMetadataFromJson(value));
  EXPECT_THAT(metadata->CurrentVersion(), IsOk());
  EXPECT_THAT(metadata->CurrentSchema(), IsError(ErrorKind::kNotFound));
  EXPECT_THAT(metadata->SchemaById(99), IsError(ErrorKind::kNotFound));
  value["current-version-id"] = 99;
  ICEBERG_UNWRAP_OR_FAIL(auto missing_version, ViewMetadataFromJson(value));
  EXPECT_THAT(missing_version->CurrentVersion(), IsError(ErrorKind::kNotFound));
  EXPECT_THAT(missing_version->CurrentSchema(), IsError(ErrorKind::kNotFound));
  EXPECT_THAT(missing_version->VersionById(99), IsError(ErrorKind::kNotFound));
}

TEST(ViewMetadataJsonTest, PreservesLegacySqlRepresentationInStandaloneSerde) {
  const json value{{"type", "sql"}, {"sql", ""}, {"dialect", ""}};
  ICEBERG_UNWRAP_OR_FAIL(auto representation, ViewRepresentationFromJson(value));
  ICEBERG_UNWRAP_OR_FAIL(auto serialized, ToJson(representation));
  EXPECT_EQ(serialized, value);
}

TEST(ViewMetadataJsonTest, RejectsRequiredUnknownFieldsAndDuplicateNames) {
  auto value = ValidMetadataJson();
  value["schemas"][0]["fields"][0]["required"] = true;
  value["schemas"][0]["fields"][0]["type"] = "unknown";
  EXPECT_THAT(ViewMetadataFromJson(value), IsError(ErrorKind::kValidationFailed));
  value = ValidMetadataJson();
  value["schemas"][0]["fields"][1]["name"] = value["schemas"][0]["fields"][0]["name"];
  EXPECT_THAT(ViewMetadataFromJson(value), IsError(ErrorKind::kValidationFailed));
}

TEST(ViewMetadataJsonTest, UsesTypedPropertiesWithoutChangingStringMapRepresentation) {
  ICEBERG_UNWRAP_OR_FAIL(auto metadata, ViewMetadataFromJson(ValidMetadataJson()));
  auto& properties = metadata->properties;
  EXPECT_EQ(properties.Get(ViewProperties::kVersionHistorySize), 10);
  EXPECT_EQ(properties.Get(ViewProperties::kMetadataCompression), "gzip");
  properties.Set(ViewProperties::kVersionHistorySize, 25);
  properties.Set(ViewProperties::kReplaceDropDialectAllowed, true);
  properties.mutable_configs()["custom.property"] = "preserved";
  ICEBERG_UNWRAP_OR_FAIL(auto serialized, ToJson(*metadata));
  EXPECT_EQ(serialized["properties"]["version.history.num-entries"], "25");
  EXPECT_EQ(serialized["properties"]["replace.drop-dialect.allowed"], "true");
  EXPECT_FALSE(serialized["properties"].contains("write.metadata.compression-codec"));
  ICEBERG_UNWRAP_OR_FAIL(auto restored, ViewMetadataFromJson(serialized));
  const auto& restored_properties = restored->properties;
  EXPECT_EQ(restored_properties.Get(ViewProperties::kVersionHistorySize), 25);
  EXPECT_TRUE(restored_properties.Get(ViewProperties::kReplaceDropDialectAllowed));
  EXPECT_EQ(restored_properties.configs(), properties.configs());
}

TEST(ViewMetadataJsonTest, RejectsMalformedStringsAndExcessiveNesting) {
  for (const auto* text : {"", "{", "null", "[]", "{} trailing"}) {
    EXPECT_THAT(ViewMetadataFromJsonString(text), IsError(ErrorKind::kJsonParseError));
  }
  std::string nested(kMaxJsonNestingDepth + 1, '[');
  nested += "0";
  nested.append(kMaxJsonNestingDepth + 1, ']');
  EXPECT_THAT(ViewMetadataFromJsonString(nested), IsError(ErrorKind::kJsonParseError));
}

}  // namespace
}  // namespace iceberg
