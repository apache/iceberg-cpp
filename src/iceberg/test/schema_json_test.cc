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

#include <array>
#include <memory>
#include <string>

#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include <nlohmann/json.hpp>

#include "iceberg/expression/literal.h"
#include "iceberg/json_serde_internal.h"
#include "iceberg/schema.h"
#include "iceberg/schema_field.h"
#include "iceberg/test/matchers.h"
#include "iceberg/type.h"
#include "iceberg/util/json_util_internal.h"

namespace iceberg {

struct SchemaJsonParam {
  std::string json;
  std::shared_ptr<Type> type;
};

class TypeJsonTest : public ::testing::TestWithParam<SchemaJsonParam> {};

TEST_P(TypeJsonTest, SingleTypeRoundTrip) {
  // To Json
  const auto& param = GetParam();
  ICEBERG_UNWRAP_OR_FAIL(auto json, ToJson(*param.type));
  ASSERT_EQ(param.json, json.dump());

  // From Json
  auto type_result = TypeFromJson(nlohmann::json::parse(param.json));
  ASSERT_TRUE(type_result.has_value()) << "Failed to deserialize " << param.json
                                       << " with error " << type_result.error().message;
  auto type = std::move(type_result.value());
  ASSERT_EQ(*param.type, *type);
}

INSTANTIATE_TEST_SUITE_P(
    JsonSerailization, TypeJsonTest,
    ::testing::Values(
        SchemaJsonParam{.json = "\"boolean\"", .type = iceberg::boolean()},
        SchemaJsonParam{.json = "\"int\"", .type = iceberg::int32()},
        SchemaJsonParam{.json = "\"long\"", .type = iceberg::int64()},
        SchemaJsonParam{.json = "\"float\"", .type = iceberg::float32()},
        SchemaJsonParam{.json = "\"double\"", .type = iceberg::float64()},
        SchemaJsonParam{.json = "\"string\"", .type = iceberg::string()},
        SchemaJsonParam{.json = "\"binary\"", .type = iceberg::binary()},
        SchemaJsonParam{.json = "\"uuid\"", .type = iceberg::uuid()},
        SchemaJsonParam{.json = "\"unknown\"", .type = iceberg::unknown()},
        SchemaJsonParam{.json = "\"variant\"", .type = iceberg::variant()},
        SchemaJsonParam{.json = "\"geometry(OGC:CRS84)\"", .type = iceberg::geometry()},
        SchemaJsonParam{.json = "\"geometry(srid:4326)\"",
                        .type = iceberg::geometry("srid:4326")},
        SchemaJsonParam{.json = "\"geography(OGC:CRS84, spherical)\"",
                        .type = iceberg::geography()},
        SchemaJsonParam{.json = "\"geography(srid:4326, spherical)\"",
                        .type = iceberg::geography("srid:4326")},
        SchemaJsonParam{.json = "\"geography(srid:4326, karney)\"",
                        .type = iceberg::geography("srid:4326", EdgeAlgorithm::kKarney)},
        SchemaJsonParam{.json = "\"vector(int8, 1)\"",
                        .type = iceberg::vector(VectorElementType::kInt8, 1)},
        SchemaJsonParam{.json = "\"vector(int16, 2)\"",
                        .type = iceberg::vector(VectorElementType::kInt16, 2)},
        SchemaJsonParam{.json = "\"vector(int32, 3)\"",
                        .type = iceberg::vector(VectorElementType::kInt32, 3)},
        SchemaJsonParam{.json = "\"vector(int64, 4)\"",
                        .type = iceberg::vector(VectorElementType::kInt64, 4)},
        SchemaJsonParam{.json = "\"vector(float16, 128)\"",
                        .type = iceberg::vector(VectorElementType::kFloat16, 128)},
        SchemaJsonParam{.json = "\"vector(float32, 768)\"",
                        .type = iceberg::vector(VectorElementType::kFloat32, 768)},
        SchemaJsonParam{.json = "\"vector(float64, 1024)\"",
                        .type = iceberg::vector(VectorElementType::kFloat64, 1024)},
        SchemaJsonParam{.json = "\"fixed[8]\"", .type = iceberg::fixed(8)},
        SchemaJsonParam{.json = "\"decimal(10, 2)\"", .type = iceberg::decimal(10, 2)},
        SchemaJsonParam{.json = "\"date\"", .type = iceberg::date()},
        SchemaJsonParam{.json = "\"time\"", .type = iceberg::time()},
        SchemaJsonParam{.json = "\"timestamp\"", .type = iceberg::timestamp()},
        SchemaJsonParam{.json = "\"timestamptz\"",
                        .type = std::make_shared<TimestampTzType>()},
        SchemaJsonParam{.json = "\"timestamp_ns\"", .type = iceberg::timestamp_ns()},
        SchemaJsonParam{.json = "\"timestamptz_ns\"", .type = iceberg::timestamptz_ns()},
        SchemaJsonParam{
            .json =
                R"({"element":"string","element-id":3,"element-required":true,"type":"list"})",
            .type = std::make_shared<ListType>(
                SchemaField::MakeRequired(3, "element", iceberg::string()))},
        SchemaJsonParam{
            .json =
                R"({"key":"string","key-id":4,"type":"map","value":"double","value-id":5,"value-required":false})",
            .type = std::make_shared<MapType>(
                SchemaField::MakeRequired(4, "key", iceberg::string()),
                SchemaField::MakeOptional(5, "value", iceberg::float64()))},
        SchemaJsonParam{
            .json =
                R"({"fields":[{"id":1,"name":"id","required":true,"type":"int"},{"id":2,"name":"name","required":false,"type":"string"}],"type":"struct"})",
            .type = std::make_shared<StructType>(std::vector<SchemaField>{
                SchemaField::MakeRequired(1, "id", iceberg::int32()),
                SchemaField::MakeOptional(2, "name", iceberg::string())})}));

TEST(TypeJsonTest, FromJsonWithSpaces) {
  auto fixed_json = R"("fixed[ 8 ]")";
  auto fixed_result = TypeFromJson(nlohmann::json::parse(fixed_json));
  ASSERT_TRUE(fixed_result.has_value());
  ASSERT_EQ(fixed_result.value()->type_id(), TypeId::kFixed);
  auto fixed = dynamic_cast<FixedType*>(fixed_result.value().get());
  ASSERT_NE(fixed, nullptr);
  ASSERT_EQ(fixed->length(), 8);

  auto decimal_json = "\"decimal( 10, 2 )\"";
  auto decimal_result = TypeFromJson(nlohmann::json::parse(decimal_json));
  ASSERT_TRUE(decimal_result.has_value());
  ASSERT_EQ(decimal_result.value()->type_id(), TypeId::kDecimal);
  auto decimal = dynamic_cast<DecimalType*>(decimal_result.value().get());
  ASSERT_NE(decimal, nullptr);
  ASSERT_EQ(decimal->precision(), 10);
  ASSERT_EQ(decimal->scale(), 2);
  ICEBERG_UNWRAP_OR_FAIL(auto decimal_written, ToJson(*decimal));
  ASSERT_EQ(decimal_written, "decimal(10, 2)");

  ICEBERG_UNWRAP_OR_FAIL(auto no_space,
                         TypeFromJson(nlohmann::json::parse("\"decimal(10,2)\"")));
  ASSERT_EQ(*no_space, *iceberg::decimal(10, 2));
  ICEBERG_UNWRAP_OR_FAIL(auto no_space_written, ToJson(*no_space));
  ASSERT_EQ(no_space_written, "decimal(10, 2)");
}

TEST(TypeJsonTest, FromJsonV3TypesWithSpacesAndCase) {
  auto variant_result = TypeFromJson(nlohmann::json::parse("\"Variant\""));
  ASSERT_TRUE(variant_result.has_value());
  ASSERT_EQ(*variant_result.value(), *iceberg::variant());

  auto geometry_result =
      TypeFromJson(nlohmann::json::parse("\"GEOMETRY( srid: 3857 )\""));
  ASSERT_TRUE(geometry_result.has_value());
  ASSERT_EQ(*geometry_result.value(), *iceberg::geometry("srid: 3857"));

  auto geography_result =
      TypeFromJson(nlohmann::json::parse("\"geography(srid:4269,karney)\""));
  ASSERT_TRUE(geography_result.has_value());
  ASSERT_EQ(*geography_result.value(),
            *iceberg::geography("srid:4269", EdgeAlgorithm::kKarney));
}

TEST(TypeJsonTest, FromJsonAcceptsBareGeospatialTypes) {
  ICEBERG_UNWRAP_OR_FAIL(auto geometry_type,
                         TypeFromJson(nlohmann::json::parse("\"geometry\"")));
  ASSERT_EQ(*geometry_type, *iceberg::geometry());

  ICEBERG_UNWRAP_OR_FAIL(auto geography_type,
                         TypeFromJson(nlohmann::json::parse("\"geography\"")));
  ASSERT_EQ(*geography_type, *iceberg::geography());
}

// v1 and v2 share the same set of types.
TEST(TypeJsonTest, InvalidV2Types) {
  struct Case {
    std::string_view json;
    std::string_view error;
  };
  constexpr auto kCases = std::to_array<Case>({
      {.json = R"json("decimal(39, 0)")json", .error = "precision must be at most 38"},
      {.json = R"json("decimal(10)")json", .error = "Invalid decimal type"},
      {.json = R"json("decimal(a, b)")json", .error = "Invalid decimal type"},
      {.json = R"json("fixed[]")json", .error = "Invalid fixed type"},
      {.json = R"json("fixed[-1]")json", .error = "Invalid fixed type"},
      {.json = R"json("fixed(16)")json", .error = "Invalid fixed type"},
      {.json = R"json("integer")json", .error = "Cannot parse type string"},
      {.json = R"json({"type":"struct"})json", .error = "Missing 'fields'"},
      {.json = R"json({"type":"list","element":"int","element-required":true})json",
       .error = "Missing 'element-id'"},
      {.json =
           R"json({"type":"map","key":"string","value":"int","value-id":2,"value-required":true})json",
       .error = "Missing 'key-id'"},
      {.json = R"json({"type":"set"})json", .error = "Unknown complex type"},
  });
  for (const auto& c : kCases) {
    SCOPED_TRACE(c.json);
    auto result = TypeFromJson(nlohmann::json::parse(c.json));
    EXPECT_THAT(result, IsError(ErrorKind::kJsonParseError));
    EXPECT_THAT(result, HasErrorMessage(std::string(c.error)));
  }
}

TEST(TypeJsonTest, InvalidV3Types) {
  auto invalid_geometry = TypeFromJson(nlohmann::json::parse("\"geometry()\""));
  ASSERT_THAT(invalid_geometry, HasErrorMessage("Invalid geometry type"));

  auto invalid_geography = TypeFromJson(nlohmann::json::parse("\"geography()\""));
  ASSERT_THAT(invalid_geography, HasErrorMessage("Invalid geography type"));

  auto invalid_geography_with_algorithm =
      TypeFromJson(nlohmann::json::parse("\"geography( , spherical)\""));
  ASSERT_THAT(invalid_geography_with_algorithm,
              HasErrorMessage("Invalid geography type"));

  auto invalid_geography_algorithm =
      TypeFromJson(nlohmann::json::parse("\"geography(srid:4269, BadAlgorithm)\""));
  ASSERT_THAT(invalid_geography_algorithm,
              HasErrorMessage("Invalid edge interpolation algorithm"));

  auto unknown_type = TypeFromJson(nlohmann::json::parse("\"nonsense\""));
  ASSERT_THAT(unknown_type, HasErrorMessage("Cannot parse type string"));
}

TEST(TypeJsonTest, InvalidVectorTypes) {
  for (const auto* invalid : {"vector", "vector(float32)", "vector(int8, -1)",
                              "vector(float32, 1.5)", "vector(int8, 1)extra"}) {
    EXPECT_THAT(TypeFromJson(invalid), HasErrorMessage("Invalid vector type")) << invalid;
  }
  EXPECT_THAT(TypeFromJson("vector(float, 3)"),
              HasErrorMessage("Invalid vector element type"));
  EXPECT_THAT(TypeFromJson("vector(int32, 0)"),
              HasErrorMessage("Vector dimension must be positive"));
  EXPECT_THAT(TypeFromJson("vector(int32, 2147483648)"), HasErrorMessage("out of range"));
  EXPECT_THAT(TypeFromJson("float16"), HasErrorMessage("Cannot parse type string"));
}

TEST(SchemaJsonTest, VectorField) {
  auto field = nlohmann::json{{"id", 1},
                              {"name", "embedding"},
                              {"required", false},
                              {"type", "VECTOR( Float32 ,768 )"},
                              {"initial-default", nullptr},
                              {"write-default", nullptr}};
  ICEBERG_UNWRAP_OR_FAIL(auto parsed, FieldFromJson(field));
  EXPECT_EQ(*parsed->type(), *iceberg::vector(VectorElementType::kFloat32, 768));
  ICEBERG_UNWRAP_OR_FAIL(auto json, ToJson(*parsed));
  EXPECT_EQ(json["type"], "vector(float32, 768)");
  EXPECT_FALSE(json.contains("initial-default"));
  EXPECT_FALSE(json.contains("write-default"));
  for (const auto* key : {"initial-default", "write-default"}) {
    field[key] = nlohmann::json::array({1.0});
    EXPECT_FALSE(FieldFromJson(field).has_value()) << key;
    field[key] = nullptr;
  }
}

TEST(SchemaJsonTest, RoundTrip) {
  constexpr std::string_view json =
      R"({"fields":[{"id":1,"name":"id","required":true,"type":"int"},{"id":2,"name":"name","required":false,"type":"string"}],"schema-id":1,"type":"struct"})";

  auto from_json_result = SchemaFromJson(nlohmann::json::parse(json));
  ASSERT_TRUE(from_json_result.has_value());
  auto schema = std::move(from_json_result.value());
  ASSERT_EQ(schema->fields().size(), 2);
  ASSERT_EQ(schema->schema_id(), 1);

  auto field1 = schema->fields()[0];
  ASSERT_EQ(field1.field_id(), 1);
  ASSERT_EQ(field1.name(), "id");
  ASSERT_EQ(field1.type()->type_id(), TypeId::kInt);
  ASSERT_FALSE(field1.optional());

  auto field2 = schema->fields()[1];
  ASSERT_EQ(field2.field_id(), 2);
  ASSERT_EQ(field2.name(), "name");
  ASSERT_EQ(field2.type()->type_id(), TypeId::kString);
  ASSERT_TRUE(field2.optional());

  ICEBERG_UNWRAP_OR_FAIL(auto schema_json, ToJson(*schema));
  ASSERT_EQ(schema_json.dump(), json);
}

TEST(SchemaJsonTest, FieldWithDefaultValuesRoundTrip) {
  constexpr std::string_view json =
      R"({"fields":[{"id":1,"initial-default":42,"name":"id","required":true,"type":"int","write-default":7},{"id":2,"initial-default":"n/a","name":"name","required":false,"type":"string"}],"schema-id":1,"type":"struct"})";

  ICEBERG_UNWRAP_OR_FAIL(auto schema, SchemaFromJson(nlohmann::json::parse(json)));
  ASSERT_EQ(schema->fields().size(), 2);

  const auto& field1 = schema->fields()[0];
  ASSERT_NE(field1.initial_default(), nullptr);
  ASSERT_EQ(*field1.initial_default(), Literal::Int(42));
  ASSERT_NE(field1.write_default(), nullptr);
  ASSERT_EQ(*field1.write_default(), Literal::Int(7));

  const auto& field2 = schema->fields()[1];
  ASSERT_NE(field2.initial_default(), nullptr);
  ASSERT_EQ(*field2.initial_default(), Literal::String("n/a"));
  ASSERT_EQ(field2.write_default(), nullptr);

  ICEBERG_UNWRAP_OR_FAIL(auto schema_json, ToJson(*schema));
  ASSERT_EQ(schema_json.dump(), json);
}

TEST(SchemaJsonTest, FieldWithMismatchedDefaultValueFails) {
  constexpr std::string_view json =
      R"({"fields":[{"id":1,"initial-default":"oops","name":"id","required":true,"type":"int"}],"schema-id":1,"type":"struct"})";

  auto result = SchemaFromJson(nlohmann::json::parse(json));
  ASSERT_FALSE(result.has_value());
}

TEST(SchemaJsonTest, NestedFieldWithDefaultValuesRoundTrip) {
  constexpr std::string_view json =
      R"({"fields":[{"id":1,"name":"person","required":true,"type":{"fields":[{"id":2,"initial-default":18,"name":"age","required":true,"type":"int","write-default":21}],"type":"struct"}}],"schema-id":1,"type":"struct"})";

  ICEBERG_UNWRAP_OR_FAIL(auto schema, SchemaFromJson(nlohmann::json::parse(json)));
  const auto& person = schema->fields()[0];
  const auto& nested = dynamic_cast<const StructType&>(*person.type()).fields()[0];
  ASSERT_NE(nested.initial_default(), nullptr);
  ASSERT_EQ(*nested.initial_default(), Literal::Int(18));
  ASSERT_NE(nested.write_default(), nullptr);
  ASSERT_EQ(*nested.write_default(), Literal::Int(21));

  ICEBERG_UNWRAP_OR_FAIL(auto schema_json, ToJson(*schema));
  ASSERT_EQ(schema_json.dump(), json);
}

TEST(SchemaJsonTest, UnknownFieldRoundTrip) {
  constexpr std::string_view json =
      R"({"fields":[{"id":1,"name":"mystery","required":false,"type":"unknown"}],"schema-id":1,"type":"struct"})";

  ICEBERG_UNWRAP_OR_FAIL(auto schema, SchemaFromJson(nlohmann::json::parse(json)));
  ASSERT_EQ(schema->fields().size(), 1);

  const auto& field = schema->fields()[0];
  ASSERT_EQ(field.field_id(), 1);
  ASSERT_EQ(field.name(), "mystery");
  ASSERT_EQ(field.type()->type_id(), TypeId::kUnknown);
  ASSERT_TRUE(field.optional());
  ICEBERG_UNWRAP_OR_FAIL(auto schema_json, ToJson(*schema));
  ASSERT_EQ(schema_json.dump(), json);
}

TEST(SchemaJsonTest, NestedUnknownFieldsRoundTrip) {
  constexpr std::string_view json =
      R"({
        "fields": [
          {
            "id": 1,
            "name": "profile",
            "required": false,
            "type": {
              "fields": [
                {"id": 2, "name": "mystery", "required": false, "type": "unknown"}
              ],
              "type": "struct"
            }
          },
          {
            "id": 3,
            "name": "mysteries",
            "required": false,
            "type": {
              "element": "unknown",
              "element-id": 4,
              "element-required": false,
              "type": "list"
            }
          },
          {
            "id": 5,
            "name": "properties",
            "required": false,
            "type": {
              "key": "string",
              "key-id": 6,
              "type": "map",
              "value": "unknown",
              "value-id": 7,
              "value-required": false
            }
          }
        ],
        "schema-id": 1,
        "type": "struct"
      })";
  const auto parsed_json = nlohmann::json::parse(json);

  ICEBERG_UNWRAP_OR_FAIL(auto schema, SchemaFromJson(parsed_json));
  ASSERT_EQ(schema->fields().size(), 3);

  const auto* profile = dynamic_cast<const StructType*>(schema->fields()[0].type().get());
  ASSERT_NE(profile, nullptr);
  ASSERT_EQ(profile->fields().size(), 1);
  ASSERT_EQ(profile->fields()[0].type()->type_id(), TypeId::kUnknown);
  ASSERT_TRUE(profile->fields()[0].optional());

  const auto* mysteries = dynamic_cast<const ListType*>(schema->fields()[1].type().get());
  ASSERT_NE(mysteries, nullptr);
  ASSERT_EQ(mysteries->fields()[0].type()->type_id(), TypeId::kUnknown);
  ASSERT_TRUE(mysteries->fields()[0].optional());

  const auto* properties = dynamic_cast<const MapType*>(schema->fields()[2].type().get());
  ASSERT_NE(properties, nullptr);
  ASSERT_EQ(properties->value().type()->type_id(), TypeId::kUnknown);
  ASSERT_TRUE(properties->value().optional());

  ICEBERG_UNWRAP_OR_FAIL(auto schema_json, ToJson(*schema));
  ASSERT_EQ(schema_json, parsed_json);
}

TEST(SchemaJsonTest, RejectsRequiredUnknownFields) {
  constexpr std::string_view required_field =
      R"({"fields":[{"id":1,"name":"mystery","required":true,"type":"unknown"}],"type":"struct"})";
  auto result = SchemaFromJson(nlohmann::json::parse(required_field));
  EXPECT_THAT(result, IsError(ErrorKind::kInvalidArgument));
  EXPECT_THAT(result, HasErrorMessage("Unknown type field 'mystery' must be optional"));

  constexpr std::string_view required_nested_field =
      R"({"fields":[{"id":1,"name":"profile","required":false,"type":{"type":"struct","fields":[
          {"id":2,"name":"mystery","required":true,"type":"unknown"}]}}],"type":"struct"})";
  result = SchemaFromJson(nlohmann::json::parse(required_nested_field));
  EXPECT_THAT(result, IsError(ErrorKind::kInvalidArgument));
  EXPECT_THAT(result, HasErrorMessage("Unknown type field 'mystery' must be optional"));

  constexpr std::string_view required_element =
      R"({"fields":[{"id":1,"name":"mysteries","required":false,"type":{"type":"list",
          "element-id":2,"element-required":true,"element":"unknown"}}],"type":"struct"})";
  result = SchemaFromJson(nlohmann::json::parse(required_element));
  EXPECT_THAT(result, IsError(ErrorKind::kInvalidArgument));
  EXPECT_THAT(result, HasErrorMessage("Unknown type field 'element' must be optional"));

  constexpr std::string_view unknown_key =
      R"({"fields":[{"id":1,"name":"properties","required":false,"type":{"type":"map",
          "key-id":2,"key":"unknown","value-id":3,"value-required":false,"value":"string"}}],
          "type":"struct"})";
  result = SchemaFromJson(nlohmann::json::parse(unknown_key));
  EXPECT_THAT(result, IsError(ErrorKind::kInvalidArgument));
  EXPECT_THAT(result, HasErrorMessage("Map 'key' cannot be unknown type"));
}

TEST(SchemaJsonTest, IdentifierFieldIds) {
  // Test schema with identifier-field-ids
  constexpr std::string_view json_with_identifier_str =
      R"({"fields":[{"id":1,"name":"id","required":true,"type":"long"},
                    {"id":2,"name":"data","required":false,"type":"string"}],
          "identifier-field-ids":[1],
          "schema-id":1,
          "type":"struct"})";

  auto json_with_identifiers = nlohmann::json::parse(json_with_identifier_str);
  ICEBERG_UNWRAP_OR_FAIL(auto schema_with_identifers,
                         SchemaFromJson(json_with_identifiers));
  ASSERT_EQ(schema_with_identifers->fields().size(), 2);
  ASSERT_EQ(schema_with_identifers->schema_id(), 1);
  ASSERT_EQ(schema_with_identifers->IdentifierFieldIds().size(), 1);
  ASSERT_EQ(schema_with_identifers->IdentifierFieldIds()[0], 1);
  ICEBERG_UNWRAP_OR_FAIL(auto json_with_identifiers_out, ToJson(*schema_with_identifers));
  ASSERT_EQ(json_with_identifiers_out, json_with_identifiers);

  // Test schema without identifier-field-ids
  constexpr std::string_view json_without_identifiers_str =
      R"({"fields":[{"id":1,"name":"id","required":true,"type":"int"},
                    {"id":2,"name":"name","required":false,"type":"string"}],
          "schema-id":1,
          "type":"struct"})";

  auto json_without_identifiers = nlohmann::json::parse(json_without_identifiers_str);
  ICEBERG_UNWRAP_OR_FAIL(auto schema_without_identifiers,
                         SchemaFromJson(json_without_identifiers));
  ASSERT_TRUE(schema_without_identifiers->IdentifierFieldIds().empty());
  ICEBERG_UNWRAP_OR_FAIL(auto json_without_identifiers_out,
                         ToJson(*schema_without_identifiers));
  ASSERT_EQ(json_without_identifiers_out, json_without_identifiers);

  // Test schema with multiple identifier fields
  constexpr std::string_view json_multi_identifiers_str =
      R"({"fields":[{"id":1,"name":"user_id","required":true,"type":"long"},
                    {"id":2,"name":"org_id","required":true,"type":"long"},
                    {"id":3,"name":"data","required":false,"type":"string"}],
          "identifier-field-ids":[1,2],
          "schema-id":2,
          "type":"struct"})";
  auto json_multi_identifiers = nlohmann::json::parse(json_multi_identifiers_str);
  ICEBERG_UNWRAP_OR_FAIL(auto schema_multi_identifiers,
                         SchemaFromJson(json_multi_identifiers));
  ASSERT_EQ(schema_multi_identifiers->IdentifierFieldIds().size(), 2);
  ASSERT_EQ(schema_multi_identifiers->IdentifierFieldIds()[0], 1);
  ASSERT_EQ(schema_multi_identifiers->IdentifierFieldIds()[1], 2);
  ICEBERG_UNWRAP_OR_FAIL(auto json_multi_identifiers_out,
                         ToJson(*schema_multi_identifiers));
  ASSERT_EQ(json_multi_identifiers_out, json_multi_identifiers);
}

TEST(JsonNestingDepthTest, EnforcesConfiguredLimit) {
  EXPECT_THAT(ParseJsonString("[[[]]]", /*max_depth=*/3), IsOk());
  EXPECT_THAT(ParseJsonString(R"({"a":[{"value":"[{}]"}]})", /*max_depth=*/3), IsOk());
  // Reject excessive nesting before reading the invalid trailing input.
  for (const auto* json : {"[[[[invalid", R"({"a":{"b":{"c":{invalid)"}) {
    SCOPED_TRACE(json);
    auto result = ParseJsonString(json, /*max_depth=*/3);
    EXPECT_THAT(result, IsError(ErrorKind::kJsonParseError));
    EXPECT_THAT(result, HasErrorMessage("nesting depth exceeds the maximum of 3"));
  }
}

TEST(JsonNestingDepthTest, StringEntryPointEnforcesDefaultLimit) {
  const std::string at_limit =
      std::string(kMaxJsonNestingDepth, '[') + std::string(kMaxJsonNestingDepth, ']');
  EXPECT_THAT(FromJsonString(at_limit), IsOk());
  auto result = FromJsonString("[" + at_limit + "]");
  EXPECT_THAT(result, IsError(ErrorKind::kJsonParseError));
  EXPECT_THAT(result, HasErrorMessage("nesting depth"));
}

}  // namespace iceberg
