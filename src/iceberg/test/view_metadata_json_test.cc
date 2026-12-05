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

#include "iceberg/expression/literal.h"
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

std::string MetadataWithUnknownPayload(std::string_view payload) {
  auto value = ValidMetadataJson();
  value["versions"][0]["representations"].push_back(
      {{"type", "future"}, {"payload", "raw-payload-placeholder"}});
  auto source = value.dump();
  constexpr std::string_view kPlaceholder = "\"raw-payload-placeholder\"";
  source.replace(source.find(kPlaceholder), kPlaceholder.size(), payload);
  return source;
}

struct ReferenceFixture {
  std::string name;
  std::string_view source;
  std::optional<ErrorKind> error;
  bool valid_for_creation = true;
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
  if (fixture.valid_for_creation) {
    EXPECT_THAT((*parsed)->Validate(), IsOk());
  } else {
    EXPECT_THAT((*parsed)->Validate(), IsError(ErrorKind::kValidationFailed));
  }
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
                         std::nullopt, false},
        ReferenceFixture{"JavaInvalidVersion",
                         test::kJavaViewMetadataInvalidCurrentVersion, std::nullopt,
                         false},
        ReferenceFixture{"JavaMissingVersion",
                         test::kJavaViewMetadataMissingCurrentVersion,
                         ErrorKind::kJsonParseError},
        ReferenceFixture{"JavaMissingLocation", test::kJavaViewMetadataMissingLocation,
                         ErrorKind::kJsonParseError},
        ReferenceFixture{"JavaDuplicateDialects",
                         test::kJavaViewMetadataMultipleSQLsForDialect, std::nullopt,
                         false},
        ReferenceFixture{"RustValid", test::kRustViewMetadataV1Valid, std::nullopt},
        ReferenceFixture{"RustUnsupportedVersion",
                         test::kRustViewMetadataUnsupportedVersion,
                         ErrorKind::kJsonParseError},
        ReferenceFixture{"RustVersionNotFound",
                         test::kRustViewMetadataV1CurrentVersionNotFound, std::nullopt,
                         false},
        ReferenceFixture{"RustMissingVersion",
                         test::kRustViewMetadataV1MissingCurrentVersion,
                         ErrorKind::kJsonParseError},
        ReferenceFixture{"RustMissingSchema", test::kRustViewMetadataV1MissingSchema,
                         ErrorKind::kJsonParseError},
        ReferenceFixture{"RustSchemaNotFound", test::kRustViewMetadataV1SchemaNotFound,
                         std::nullopt, false}),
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

TEST(ViewMetadataJsonTest, RequiresHistoryAndSchemaIds) {
  for (const auto* key : {"version-id", "timestamp-ms"}) {
    auto value = ValidMetadataJson();
    value["version-log"][0].erase(key);
    EXPECT_THAT(ViewMetadataFromJson(value), IsError(ErrorKind::kJsonParseError));
  }
  auto value = ValidMetadataJson();
  value["schemas"][0].erase("schema-id");
  EXPECT_THAT(ViewMetadataFromJson(value), IsError(ErrorKind::kJsonParseError));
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
  EXPECT_TRUE(parsed->properties.empty());
  EXPECT_FALSE(parsed->versions[0]->default_catalog.has_value());
  EXPECT_TRUE(parsed->versions[0]->default_namespace.levels.empty());
  ICEBERG_UNWRAP_OR_FAIL(auto serialized, ToJson(*parsed));
  EXPECT_EQ(serialized, value);
  value["versions"][0]["default-catalog"] = nullptr;
  EXPECT_THAT(ViewMetadataFromJson(value), IsOk());
  value["properties"] = nullptr;
  EXPECT_THAT(ViewMetadataFromJson(value), IsError(ErrorKind::kJsonParseError));
}

TEST(ViewMetadataJsonTest, PreservesValuesRejectedByCreationValidation) {
  const std::vector<std::pair<std::string, json>> invalid_values{
      {"/view-uuid", "x"},
      {"/location", ""},
      {"/schemas", json::array()},
      {"/versions", json::array()},
      {"/current-version-id", 99},
      {"/versions/0/schema-id", 99},
      {"/version-log/0/version-id", 99},
      {"/versions/0/representations/0/sql", ""},
      {"/versions/0/representations/0/dialect", ""},
      {"/versions/0/representations/0/type", ""}};
  for (const auto& [path, invalid] : invalid_values) {
    SCOPED_TRACE(path);
    auto value = ValidMetadataJson();
    value[json::json_pointer(path)] = invalid;
    ICEBERG_UNWRAP_OR_FAIL(auto metadata, ViewMetadataFromJson(value));
    EXPECT_THAT(metadata->Validate(), IsError(ErrorKind::kValidationFailed));
    metadata->properties["comment"] = "updated property";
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

TEST(ViewMetadataJsonTest, ReadsUnicodeDuplicateDialectsButCreationRejectsThem) {
  auto value = ValidMetadataJson();
  auto& representations = value["versions"][0]["representations"];
  representations[0]["dialect"] = "Éngine";
  auto duplicate = representations[0];
  duplicate["dialect"] = "éngine";
  representations.push_back(std::move(duplicate));
  ICEBERG_UNWRAP_OR_FAIL(auto metadata, ViewMetadataFromJson(value));
  EXPECT_THAT(metadata->Validate(), IsError(ErrorKind::kValidationFailed));
  ICEBERG_UNWRAP_OR_FAIL(auto serialized, ToJson(*metadata));
  EXPECT_EQ(serialized, value);
}

TEST(ViewMetadataJsonTest, PreservesUnknownRepresentationFieldsAndValueEquality) {
  auto value = ValidMetadataJson();
  json unknown{{"type", "Cypher"},
               {"query", "MATCH (n) RETURN n"},
               {"settings",
                {{"enabled", false},
                 {"values", {1, nullptr, "x"}},
                 {"large", std::numeric_limits<uint64_t>::max()}}},
               {"empty", json::object()}};
  value["versions"][0]["representations"].push_back(unknown);
  ICEBERG_UNWRAP_OR_FAIL(auto parsed, ViewMetadataFromJson(value));
  const auto& opaque =
      std::get<UnknownViewRepresentation>(parsed->versions[0]->representations[1]);
  EXPECT_EQ(opaque.type, "Cypher");
  auto expected_fields = unknown;
  expected_fields.erase("type");
  EXPECT_EQ(json(opaque.extra_fields), expected_fields);
  auto changed = opaque;
  changed.extra_fields["settings"]["enabled"] = true;
  EXPECT_NE(opaque, changed);
  parsed->properties["comment"] = "updated property";
  ICEBERG_UNWRAP_OR_FAIL(auto serialized, ToJson(*parsed));
  EXPECT_EQ(serialized["versions"][0]["representations"][1], unknown);
  ICEBERG_UNWRAP_OR_FAIL(auto text, ToJsonString(*parsed));
  ICEBERG_UNWRAP_OR_FAIL(auto restored, ViewMetadataFromJsonString(text));
  EXPECT_EQ(*parsed, *restored);
  ICEBERG_UNWRAP_OR_FAIL(auto again, ToJsonString(*restored));
  EXPECT_EQ(text, again);
}

TEST(ViewMetadataJsonTest, RejectsOutOfRangeIntegerLiteralsInUnknownPayloads) {
  for (const auto* number :
       {"18446744073709551616", "18446744073709551617", "-9223372036854775809",
        "340282366920938463463374607431768211455"}) {
    SCOPED_TRACE(number);
    EXPECT_THAT(ViewMetadataFromJsonString(MetadataWithUnknownPayload(number)),
                IsError(ErrorKind::kJsonParseError));
    const auto nested = std::string("{\"nested\":[") + number + "]}";
    EXPECT_THAT(ViewMetadataFromJsonString(MetadataWithUnknownPayload(nested)),
                IsError(ErrorKind::kJsonParseError));
  }
}

TEST(ViewMetadataJsonTest, PreservesSupportedNumbersInUnknownPayloadsFromStrings) {
  constexpr std::string_view kPayload = R"json({
    "limits": [-9223372036854775808, 9223372036854775807, 18446744073709551615],
    "fraction": 1.25,
    "exponent": -1.25e3,
    "text": "18446744073709551617",
    "escaped": "\"18446744073709551617\""
  })json";
  ICEBERG_UNWRAP_OR_FAIL(
      auto metadata, ViewMetadataFromJsonString(MetadataWithUnknownPayload(kPayload)));
  metadata->properties["comment"] = "updated property";
  ICEBERG_UNWRAP_OR_FAIL(auto serialized, ToJsonString(*metadata));
  EXPECT_EQ(json::parse(serialized)["versions"][0]["representations"][1]["payload"],
            json::parse(kPayload));
  ICEBERG_UNWRAP_OR_FAIL(auto restored, ViewMetadataFromJsonString(serialized));
  EXPECT_EQ(*metadata, *restored);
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
    EXPECT_THAT(ToJson(invalid), IsError(ErrorKind::kValidationFailed));
  }
}

TEST(ViewMetadataJsonTest, LongSTypeIsAnOpaqueRepresentation) {
  // "ſql" (U+017F LATIN SMALL LETTER LONG S) does not case-fold to "sql" under
  // the shared discriminator policy, so it is an opaque type: parse, validate,
  // and serialize it unchanged instead of canonicalizing it to SQL.
  const json value{{"type", "ſql"}, {"payload", {{"answer", 42}}}};
  ICEBERG_UNWRAP_OR_FAIL(auto representation, ViewRepresentationFromJson(value));
  const auto* unknown = std::get_if<UnknownViewRepresentation>(&representation);
  ASSERT_NE(unknown, nullptr);
  EXPECT_EQ(unknown->type, "ſql");
  ICEBERG_UNWRAP_OR_FAIL(auto serialized, ToJson(representation));
  EXPECT_EQ(serialized, value);
  ICEBERG_UNWRAP_OR_FAIL(auto restored, ViewRepresentationFromJson(serialized));
  EXPECT_EQ(restored, representation);
}

TEST(ViewMetadataJsonTest, DiscriminatorPolicyAgreesAcrossValidationAndSerde) {
  // One discriminator policy: a tag is either reserved for SQL representations
  // in metadata validation, update validation, and serde, or it is an opaque
  // type everywhere.
  for (const auto* reserved : {"sql", "SQL", "SqL"}) {
    SCOPED_TRACE(reserved);
    ICEBERG_UNWRAP_OR_FAIL(auto metadata, ViewMetadataFromJson(ValidMetadataJson()));
    metadata->versions[0]->representations.push_back(
        UnknownViewRepresentation{.type = reserved});
    EXPECT_THAT(metadata->Validate(), IsError(ErrorKind::kValidationFailed));
    EXPECT_THAT(ToJson(*metadata), IsError(ErrorKind::kValidationFailed));
  }
  for (const auto* opaque : {"future", "ſql"}) {
    SCOPED_TRACE(opaque);
    ICEBERG_UNWRAP_OR_FAIL(auto metadata, ViewMetadataFromJson(ValidMetadataJson()));
    metadata->versions[0]->representations.push_back(
        UnknownViewRepresentation{.type = opaque});
    EXPECT_THAT(metadata->Validate(), IsOk());
    ICEBERG_UNWRAP_OR_FAIL(auto serialized, ToJsonString(*metadata));
    ICEBERG_UNWRAP_OR_FAIL(auto restored, ViewMetadataFromJsonString(serialized));
    EXPECT_EQ(*metadata, *restored);
  }
}

TEST(ViewMetadataJsonTest, RejectsSchemaDefaultsThatCannotRoundTrip) {
  // Serialization must fail on a default that would be lost or unloadable on
  // reload instead of writing metadata that cannot be read back.
  ICEBERG_UNWRAP_OR_FAIL(auto metadata, ViewMetadataFromJson(ValidMetadataJson()));
  metadata->schemas.push_back(std::make_shared<Schema>(
      std::vector<SchemaField>{
          SchemaField(1, "score", float64(), /*optional=*/true, /*doc=*/"",
                      /*initial_default=*/nullptr,
                      std::make_shared<const Literal>(
                          Literal::Double(std::numeric_limits<double>::quiet_NaN())))},
      2));
  auto result = ToJson(*metadata);
  EXPECT_THAT(result, IsError(ErrorKind::kValidationFailed));
  EXPECT_THAT(result, HasErrorMessage("must be finite"));

  metadata->schemas.back() = std::make_shared<Schema>(
      std::vector<SchemaField>{
          SchemaField(1, "count", int32(), /*optional=*/true, /*doc=*/"",
                      /*initial_default=*/nullptr,
                      std::make_shared<const Literal>(Literal::String("oops")))},
      2);
  auto mismatched = ToJson(*metadata);
  EXPECT_THAT(mismatched, IsError(ErrorKind::kValidationFailed));
  EXPECT_THAT(mismatched, HasErrorMessage("but expected"));
}

TEST(ViewMetadataJsonTest, RejectsAnUnknownPayloadThatOverridesType) {
  ViewRepresentation invalid = UnknownViewRepresentation{
      .type = "cypher", .extra_fields = {{"type", "sql"}, {"sql", "SELECT 1"}}};
  EXPECT_THAT(ToJson(invalid), IsError(ErrorKind::kValidationFailed));
  ICEBERG_UNWRAP_OR_FAIL(auto metadata, ViewMetadataFromJson(ValidMetadataJson()));
  metadata->versions[0]->representations.push_back(std::move(invalid));
  EXPECT_THAT(metadata->Validate(), IsError(ErrorKind::kValidationFailed));
  EXPECT_THAT(ToJson(*metadata), IsError(ErrorKind::kValidationFailed));
}

TEST(ViewMetadataJsonTest, ValidatesBeforeSerializationAndDoesNotMutateMetadata) {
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

TEST(ViewMetadataJsonTest, PreservesLegacyRepresentationsInStandaloneSerde) {
  for (const auto& value : {json{{"type", "sql"}, {"sql", ""}, {"dialect", ""}},
                            json{{"type", ""}, {"payload", "future"}}}) {
    ICEBERG_UNWRAP_OR_FAIL(auto representation, ViewRepresentationFromJson(value));
    ICEBERG_UNWRAP_OR_FAIL(auto serialized, ToJson(representation));
    EXPECT_EQ(serialized, value);
  }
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
  auto properties = ViewProperties::FromMap(metadata->properties);
  EXPECT_EQ(properties.Get(ViewProperties::kVersionHistorySize), 10);
  EXPECT_EQ(properties.Get(ViewProperties::kMetadataCompression), "gzip");
  properties.Set(ViewProperties::kVersionHistorySize, 25);
  properties.Set(ViewProperties::kReplaceDropDialectAllowed, true);
  properties.mutable_configs()["custom.property"] = "preserved";
  metadata->properties = properties.configs();
  ICEBERG_UNWRAP_OR_FAIL(auto serialized, ToJson(*metadata));
  EXPECT_EQ(serialized["properties"]["version.history.num-entries"], "25");
  EXPECT_EQ(serialized["properties"]["replace.drop-dialect.allowed"], "true");
  EXPECT_FALSE(serialized["properties"].contains("write.metadata.compression-codec"));
  ICEBERG_UNWRAP_OR_FAIL(auto restored, ViewMetadataFromJson(serialized));
  const auto restored_properties = ViewProperties::FromMap(restored->properties);
  EXPECT_EQ(restored_properties.Get(ViewProperties::kVersionHistorySize), 25);
  EXPECT_TRUE(restored_properties.Get(ViewProperties::kReplaceDropDialectAllowed));
  EXPECT_EQ(restored_properties.configs().at("custom.property"), "preserved");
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
