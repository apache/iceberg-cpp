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

#include "iceberg/type.h"

#include <cstdint>
#include <format>
#include <limits>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "iceberg/exception.h"
#include "iceberg/geospatial.h"
#include "iceberg/test/matchers.h"
#include "iceberg/util/formatter.h"  // IWYU pragma: keep
#include "iceberg/util/type_util.h"

struct TypeTestCase {
  /// Test case name, must be safe for Googletest (alphanumeric + underscore)
  std::string name;
  std::shared_ptr<iceberg::Type> type;
  iceberg::TypeId type_id;
  bool primitive;
  bool nested = false;
  std::string repr;
};

std::string TypeTestCaseToString(const ::testing::TestParamInfo<TypeTestCase>& info) {
  return info.param.name;
}

class TypeTest : public ::testing::TestWithParam<TypeTestCase> {};

TEST_P(TypeTest, TypeId) {
  const auto& test_case = GetParam();
  ASSERT_EQ(test_case.type_id, test_case.type->type_id());
}

TEST_P(TypeTest, IsPrimitive) {
  const auto& test_case = GetParam();
  if (test_case.primitive) {
    ASSERT_TRUE(test_case.type->is_primitive());
    ASSERT_FALSE(test_case.type->is_nested());

    const auto* primitive =
        dynamic_cast<const iceberg::PrimitiveType*>(test_case.type.get());
    ASSERT_NE(nullptr, primitive);
  } else {
    ASSERT_FALSE(test_case.type->is_primitive());
  }
}

TEST_P(TypeTest, IsNested) {
  const auto& test_case = GetParam();
  if (test_case.nested) {
    ASSERT_TRUE(test_case.type->is_nested());

    const auto* nested = dynamic_cast<const iceberg::NestedType*>(test_case.type.get());
    ASSERT_NE(nullptr, nested);
  } else {
    ASSERT_FALSE(test_case.type->is_nested());
  }
}

TEST_P(TypeTest, TypeKindPredicates) {
  const auto& test_case = GetParam();
  ASSERT_EQ(test_case.type_id == iceberg::TypeId::kFile, test_case.type->is_file());
  ASSERT_EQ(test_case.type_id == iceberg::TypeId::kStruct, test_case.type->is_struct());
  ASSERT_EQ(test_case.type_id == iceberg::TypeId::kList, test_case.type->is_list());
  ASSERT_EQ(test_case.type_id == iceberg::TypeId::kMap, test_case.type->is_map());
  ASSERT_EQ(test_case.type_id == iceberg::TypeId::kVariant, test_case.type->is_variant());
}

TEST_P(TypeTest, ReflexiveEquality) {
  const auto& test_case = GetParam();
  ASSERT_EQ(*test_case.type, *test_case.type);
}

TEST_P(TypeTest, ToString) {
  const auto& test_case = GetParam();
  ASSERT_EQ(test_case.repr, test_case.type->ToString());
}

TEST_P(TypeTest, StdFormat) {
  const auto& test_case = GetParam();
  ASSERT_EQ(test_case.repr, std::format("{}", *test_case.type));
}

const static std::array<TypeTestCase, 21> kPrimitiveTypes = {{
    {
        .name = "boolean",
        .type = iceberg::boolean(),
        .type_id = iceberg::TypeId::kBoolean,
        .primitive = true,
        .repr = "boolean",
    },
    {
        .name = "int",
        .type = iceberg::int32(),
        .type_id = iceberg::TypeId::kInt,
        .primitive = true,
        .repr = "int",
    },
    {
        .name = "long",
        .type = iceberg::int64(),
        .type_id = iceberg::TypeId::kLong,
        .primitive = true,
        .repr = "long",
    },
    {
        .name = "float",
        .type = iceberg::float32(),
        .type_id = iceberg::TypeId::kFloat,
        .primitive = true,
        .repr = "float",
    },
    {
        .name = "double",
        .type = iceberg::float64(),
        .type_id = iceberg::TypeId::kDouble,
        .primitive = true,
        .repr = "double",
    },
    {
        .name = "decimal9_2",
        .type = iceberg::decimal(9, 2),
        .type_id = iceberg::TypeId::kDecimal,
        .primitive = true,
        .repr = "decimal(9, 2)",
    },
    {
        .name = "decimal38_10",
        .type = iceberg::decimal(38, 10),
        .type_id = iceberg::TypeId::kDecimal,
        .primitive = true,
        .repr = "decimal(38, 10)",
    },
    {
        .name = "date",
        .type = iceberg::date(),
        .type_id = iceberg::TypeId::kDate,
        .primitive = true,
        .repr = "date",
    },
    {
        .name = "time",
        .type = iceberg::time(),
        .type_id = iceberg::TypeId::kTime,
        .primitive = true,
        .repr = "time",
    },
    {
        .name = "timestamp",
        .type = iceberg::timestamp(),
        .type_id = iceberg::TypeId::kTimestamp,
        .primitive = true,
        .repr = "timestamp",
    },
    {
        .name = "timestamptz",
        .type = iceberg::timestamp_tz(),
        .type_id = iceberg::TypeId::kTimestampTz,
        .primitive = true,
        .repr = "timestamptz",
    },
    {
        .name = "timestamp_ns",
        .type = iceberg::timestamp_ns(),
        .type_id = iceberg::TypeId::kTimestampNs,
        .primitive = true,
        .repr = "timestamp_ns",
    },
    {
        .name = "timestamptz_ns",
        .type = iceberg::timestamptz_ns(),
        .type_id = iceberg::TypeId::kTimestampTzNs,
        .primitive = true,
        .repr = "timestamptz_ns",
    },
    {
        .name = "binary",
        .type = iceberg::binary(),
        .type_id = iceberg::TypeId::kBinary,
        .primitive = true,
        .repr = "binary",
    },
    {
        .name = "string",
        .type = iceberg::string(),
        .type_id = iceberg::TypeId::kString,
        .primitive = true,
        .repr = "string",
    },
    {
        .name = "fixed10",
        .type = iceberg::fixed(10),
        .type_id = iceberg::TypeId::kFixed,
        .primitive = true,
        .repr = "fixed(10)",
    },
    {
        .name = "fixed255",
        .type = iceberg::fixed(255),
        .type_id = iceberg::TypeId::kFixed,
        .primitive = true,
        .repr = "fixed(255)",
    },
    {
        .name = "uuid",
        .type = iceberg::uuid(),
        .type_id = iceberg::TypeId::kUuid,
        .primitive = true,
        .repr = "uuid",
    },
    {
        .name = "unknown",
        .type = iceberg::unknown(),
        .type_id = iceberg::TypeId::kUnknown,
        .primitive = true,
        .repr = "unknown",
    },
    {
        .name = "geometry",
        .type = iceberg::geometry(),
        .type_id = iceberg::TypeId::kGeometry,
        .primitive = true,
        .repr = "geometry(OGC:CRS84)",
    },
    {
        .name = "geography",
        .type = iceberg::geography(),
        .type_id = iceberg::TypeId::kGeography,
        .primitive = true,
        .repr = "geography(OGC:CRS84, spherical)",
    },
}};

const static TypeTestCase kVariantType = {
    .name = "variant",
    .type = iceberg::variant(),
    .type_id = iceberg::TypeId::kVariant,
    .primitive = false,
    .repr = "variant",
};

const static std::array<TypeTestCase, 5> kNestedTypes = {{
    {
        .name = "file",
        .type = iceberg::file(10),
        .type_id = iceberg::TypeId::kFile,
        .primitive = false,
        .nested = true,
        .repr = "file",
    },
    {
        .name = "list_int",
        .type = std::make_shared<iceberg::ListType>(1, iceberg::int32(), true),
        .type_id = iceberg::TypeId::kList,
        .primitive = false,
        .nested = true,
        .repr = "list<element (1): int (optional)>",
    },
    {
        .name = "list_list_int",
        .type = std::make_shared<iceberg::ListType>(
            1, std::make_shared<iceberg::ListType>(2, iceberg::int32(), true), false),
        .type_id = iceberg::TypeId::kList,
        .primitive = false,
        .nested = true,
        .repr = "list<element (1): list<element (2): int (optional)> (required)>",
    },
    {
        .name = "map_int_string",
        .type = std::make_shared<iceberg::MapType>(
            iceberg::SchemaField::MakeRequired(1, "key", iceberg::int64()),
            iceberg::SchemaField::MakeRequired(2, "value", iceberg::string())),
        .type_id = iceberg::TypeId::kMap,
        .primitive = false,
        .nested = true,
        .repr = "map<key (1): long (required): value (2): string (required)>",
    },
    {
        .name = "struct",
        .type = std::make_shared<iceberg::StructType>(std::vector<iceberg::SchemaField>{
            iceberg::SchemaField::MakeRequired(1, "foo", iceberg::int64()),
            iceberg::SchemaField::MakeOptional(2, "bar", iceberg::string()),
        }),
        .type_id = iceberg::TypeId::kStruct,
        .primitive = false,
        .nested = true,
        .repr = R"(struct<
  foo (1): long (required)
  bar (2): string (optional)
>)",
    },
}};

INSTANTIATE_TEST_SUITE_P(Primitive, TypeTest, ::testing::ValuesIn(kPrimitiveTypes),
                         TypeTestCaseToString);

INSTANTIATE_TEST_SUITE_P(Variant, TypeTest, ::testing::Values(kVariantType),
                         TypeTestCaseToString);

INSTANTIATE_TEST_SUITE_P(Nested, TypeTest, ::testing::ValuesIn(kNestedTypes),
                         TypeTestCaseToString);

TEST(TypeTest, Equality) {
  std::vector<std::shared_ptr<iceberg::Type>> alltypes;
  for (const auto& test_case : kPrimitiveTypes) {
    alltypes.push_back(test_case.type);
  }
  alltypes.push_back(kVariantType.type);
  for (const auto& test_case : kNestedTypes) {
    alltypes.push_back(test_case.type);
  }

  for (size_t i = 0; i < alltypes.size(); i++) {
    for (size_t j = 0; j < alltypes.size(); j++) {
      SCOPED_TRACE(std::format("{} == {}", *alltypes[i], *alltypes[j]));

      if (i == j) {
        ASSERT_EQ(*alltypes[i], *alltypes[j]);
      } else {
        ASSERT_NE(*alltypes[i], *alltypes[j]);
      }
    }
  }
}

TEST(TypeTest, FileFields) {
  using iceberg::SchemaField;
  auto type = iceberg::file(10);
  EXPECT_EQ(10, type->base_id());
  EXPECT_EQ(*type, *iceberg::file(10));
  EXPECT_NE(*type, *iceberg::file(11));
  EXPECT_NE(*type, type->as_struct());
  EXPECT_EQ("file", iceberg::ToString(type->type_id()));
  EXPECT_THAT(type->fields(),
              ::testing::ElementsAre(
                  SchemaField::MakeOptional(11, "uri", iceberg::string()),
                  SchemaField::MakeOptional(12, "offset", iceberg::int64()),
                  SchemaField::MakeOptional(13, "size", iceberg::int64()),
                  SchemaField::MakeOptional(14, "content_type", iceberg::string()),
                  SchemaField::MakeOptional(15, "checksum", iceberg::string()),
                  SchemaField::MakeOptional(16, "inline", iceberg::binary())));
  EXPECT_THAT(type->GetFieldById(11), ::testing::Optional(type->fields().front()));
  EXPECT_THAT(type->GetFieldByIndex(5), ::testing::Optional(type->fields().back()));
  EXPECT_THAT(type->GetFieldByName("URI", false),
              ::testing::Optional(type->fields().front()));
  EXPECT_EQ(std::nullopt, type->GetFieldById(10));
  EXPECT_EQ(std::nullopt, type->GetFieldById(17));
  EXPECT_EQ(std::nullopt, type->GetFieldByName("URI"));
  EXPECT_THAT(iceberg::FileType::Make(std::numeric_limits<int32_t>::max()),
              iceberg::IsError(iceberg::ErrorKind::kInvalidArgument));
}

TEST(TypeTest, GeospatialTypes) {
  ASSERT_EQ(*iceberg::geometry(), *iceberg::geometry("ogc:crs84"));
  ASSERT_EQ(*iceberg::geometry("EPSG:4326"), *iceberg::geometry("epsg:4326"));
  ASSERT_EQ("geometry(epsg:4326)", iceberg::geometry("epsg:4326")->ToString());

  ASSERT_EQ(*iceberg::geography(),
            *iceberg::geography("OGC:CRS84", iceberg::EdgeAlgorithm::kSpherical));
  ASSERT_EQ(*iceberg::geography("srid:4326"),
            *iceberg::geography("SRID:4326", iceberg::EdgeAlgorithm::kSpherical));
  ASSERT_EQ("geography(srid:4326, spherical)",
            iceberg::geography("srid:4326")->ToString());
  ASSERT_NE(*iceberg::geography("srid:4326"),
            *iceberg::geography("srid:4326", iceberg::EdgeAlgorithm::kKarney));

  auto geometry_result = iceberg::GeometryType::Make("");
  ASSERT_THAT(geometry_result, IsError(iceberg::ErrorKind::kInvalidArgument));
  ASSERT_THAT(geometry_result,
              iceberg::HasErrorMessage("GeometryType: CRS cannot be empty"));

  auto geography_result = iceberg::GeographyType::Make("");
  ASSERT_THAT(geography_result, IsError(iceberg::ErrorKind::kInvalidArgument));
  ASSERT_THAT(geography_result,
              iceberg::HasErrorMessage("GeographyType: CRS cannot be empty"));
}

TEST(GeospatialBoundTest, Encoding) {
  const auto xy = iceberg::GeospatialBound::XY(1.0, -2.0);
  const std::vector<uint8_t> xy_bytes = {
      0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xf0, 0x3f,
      0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xc0,
  };
  ASSERT_EQ(xy.Serialize(), xy_bytes);
  ICEBERG_UNWRAP_OR_FAIL(auto deserialized_xy,
                         iceberg::GeospatialBound::Deserialize(xy_bytes));
  ASSERT_EQ(deserialized_xy, xy);

  for (const auto& expected : {iceberg::GeospatialBound::XYZ(1.0, 2.0, 3.0),
                               iceberg::GeospatialBound::XYM(1.0, 2.0, 4.0),
                               iceberg::GeospatialBound::XYZM(1.0, 2.0, 3.0, 4.0)}) {
    ICEBERG_UNWRAP_OR_FAIL(auto actual,
                           iceberg::GeospatialBound::Deserialize(expected.Serialize()));
    ASSERT_EQ(actual, expected);
  }

  ASSERT_THAT(iceberg::GeospatialBound::Deserialize(std::vector<uint8_t>(15)),
              IsError(iceberg::ErrorKind::kInvalidArgument));
}

TEST(BoundingBoxTest, Encoding) {
  iceberg::BoundingBox expected(iceberg::GeospatialBound::XY(0.0, 1.0),
                                iceberg::GeospatialBound::XYZ(2.0, 3.0, 4.0));
  ICEBERG_UNWRAP_OR_FAIL(auto from_separate,
                         iceberg::BoundingBox::Deserialize(expected.lower().Serialize(),
                                                           expected.upper().Serialize()));
  ASSERT_EQ(from_separate, expected);

  auto combined = expected.Serialize();
  ASSERT_EQ(combined.size(), 48);
  ASSERT_EQ(std::vector<uint8_t>(combined.begin(), combined.begin() + 4),
            (std::vector<uint8_t>{0x10, 0x00, 0x00, 0x00}));
  ASSERT_EQ(std::vector<uint8_t>(combined.begin() + 20, combined.begin() + 24),
            (std::vector<uint8_t>{0x18, 0x00, 0x00, 0x00}));
  ICEBERG_UNWRAP_OR_FAIL(auto from_combined, iceberg::BoundingBox::Deserialize(combined));
  ASSERT_EQ(from_combined, expected);

  ASSERT_THAT(
      iceberg::BoundingBox::Deserialize(std::vector<uint8_t>{0x10, 0x00, 0x00, 0x00}),
      IsError(iceberg::ErrorKind::kInvalidArgument));
  combined.pop_back();
  ASSERT_THAT(iceberg::BoundingBox::Deserialize(combined),
              IsError(iceberg::ErrorKind::kInvalidArgument));
}

iceberg::BoundingBox MakeXYBoundingBox(double xmin, double ymin, double xmax,
                                       double ymax) {
  return {iceberg::GeospatialBound::XY(xmin, ymin),
          iceberg::GeospatialBound::XY(xmax, ymax)};
}

void AssertIntersects(const iceberg::Type& type, const iceberg::BoundingBox& first,
                      const iceberg::BoundingBox& second, bool expected) {
  ASSERT_EQ(iceberg::GeospatialBoundsIntersect(type, first, second), expected);
}

TEST(GeospatialBoundsIntersectTest, TwoDimensions) {
  const auto geometry = iceberg::geometry();
  const auto first = MakeXYBoundingBox(0.0, 0.0, 10.0, 10.0);
  AssertIntersects(*geometry, first, MakeXYBoundingBox(10.0, 2.0, 12.0, 4.0), true);
  AssertIntersects(*geometry, first, MakeXYBoundingBox(11.0, 2.0, 12.0, 4.0), false);

  const auto geography = iceberg::geography();
  const auto wrapped = MakeXYBoundingBox(170.0, -10.0, -170.0, 10.0);
  const std::array wrapped_cases = {
      std::pair{MakeXYBoundingBox(175.0, -5.0, 178.0, 5.0), true},
      std::pair{MakeXYBoundingBox(-10.0, -5.0, 10.0, 5.0), false},
      std::pair{MakeXYBoundingBox(160.0, -5.0, -175.0, 5.0), true},
  };
  for (const auto& [candidate, expected] : wrapped_cases) {
    AssertIntersects(*geography, wrapped, candidate, expected);
  }

  const auto full_wrap = MakeXYBoundingBox(180.0, -5.0, -180.0, 5.0);
  AssertIntersects(*geography, full_wrap, MakeXYBoundingBox(-180.0, -5.0, -180.0, 5.0),
                   true);
  AssertIntersects(*geography, full_wrap, MakeXYBoundingBox(180.0, -5.0, 180.0, 5.0),
                   true);
}

TEST(GeospatialBoundsIntersectTest, OptionalDimensions) {
  iceberg::BoundingBox xyz1(iceberg::GeospatialBound::XYZ(0.0, 0.0, 0.0),
                            iceberg::GeospatialBound::XYZ(10.0, 10.0, 1.0));
  iceberg::BoundingBox xyz2(iceberg::GeospatialBound::XYZ(0.0, 0.0, 2.0),
                            iceberg::GeospatialBound::XYZ(10.0, 10.0, 3.0));
  iceberg::BoundingBox xy(iceberg::GeospatialBound::XY(0.0, 0.0),
                          iceberg::GeospatialBound::XY(10.0, 10.0));
  const auto geometry = iceberg::geometry();
  AssertIntersects(*geometry, xyz1, xyz2, false);
  AssertIntersects(*geometry, xyz1, xy, true);

  iceberg::BoundingBox xym1(iceberg::GeospatialBound::XYM(0.0, 0.0, 0.0),
                            iceberg::GeospatialBound::XYM(10.0, 10.0, 1.0));
  iceberg::BoundingBox xym2(iceberg::GeospatialBound::XYM(0.0, 0.0, 2.0),
                            iceberg::GeospatialBound::XYM(10.0, 10.0, 3.0));
  AssertIntersects(*geometry, xym1, xym2, false);

  iceberg::BoundingBox xyzm1(iceberg::GeospatialBound::XYZM(0.0, 0.0, 0.0, 0.0),
                             iceberg::GeospatialBound::XYZM(10.0, 10.0, 2.0, 2.0));
  iceberg::BoundingBox xyzm2(iceberg::GeospatialBound::XYZM(1.0, 1.0, 1.0, 1.0),
                             iceberg::GeospatialBound::XYZM(11.0, 11.0, 3.0, 3.0));
  iceberg::BoundingBox xyzm_disjoint_m(
      iceberg::GeospatialBound::XYZM(1.0, 1.0, 1.0, 3.0),
      iceberg::GeospatialBound::XYZM(11.0, 11.0, 3.0, 4.0));
  AssertIntersects(*geometry, xyzm1, xyzm2, true);
  AssertIntersects(*geometry, xyzm1, xyzm_disjoint_m, false);
}

TEST(GeospatialBoundsIntersectTest, RejectsInvalidArguments) {
  iceberg::BoundingBox valid(iceberg::GeospatialBound::XYZM(0.0, 0.0, 0.0, 0.0),
                             iceberg::GeospatialBound::XYZM(10.0, 10.0, 1.0, 1.0));
  auto invalid_x = MakeXYBoundingBox(2.0, 0.0, 1.0, 1.0);
  ASSERT_THAT(iceberg::GeospatialBoundsIntersect(*iceberg::geometry(), invalid_x, valid),
              IsError(iceberg::ErrorKind::kInvalidArgument));

  const std::array invalid_geography_bounds = {
      MakeXYBoundingBox(-181.0, -10.0, 0.0, 10.0),
      MakeXYBoundingBox(0.0, -91.0, 10.0, 10.0),
  };
  for (const auto& invalid : invalid_geography_bounds) {
    ASSERT_THAT(iceberg::GeospatialBoundsIntersect(*iceberg::geography(), invalid, valid),
                IsError(iceberg::ErrorKind::kInvalidArgument));
  }

  iceberg::BoundingBox invalid_z(iceberg::GeospatialBound::XYZ(0.0, 0.0, 2.0),
                                 iceberg::GeospatialBound::XYZ(10.0, 10.0, 1.0));
  iceberg::BoundingBox invalid_m(iceberg::GeospatialBound::XYM(0.0, 0.0, 2.0),
                                 iceberg::GeospatialBound::XYM(10.0, 10.0, 1.0));
  const std::array<std::shared_ptr<iceberg::Type>, 2> geospatial_types = {
      iceberg::geometry(), iceberg::geography()};
  for (const auto& type : geospatial_types) {
    for (const auto& invalid : {invalid_z, invalid_m}) {
      ASSERT_THAT(iceberg::GeospatialBoundsIntersect(*type, invalid, valid),
                  IsError(iceberg::ErrorKind::kInvalidArgument));
    }
  }

  ASSERT_THAT(iceberg::GeospatialBoundsIntersect(*iceberg::string(), valid, valid),
              IsError(iceberg::ErrorKind::kNotSupported));
}

TEST(TypeTest, Decimal) {
  {
    iceberg::DecimalType decimal(38, 2);
    ASSERT_EQ(38, decimal.precision());
    ASSERT_EQ(2, decimal.scale());
  }
  {
    iceberg::DecimalType decimal(10, -10);
    ASSERT_EQ(10, decimal.precision());
    ASSERT_EQ(-10, decimal.scale());
  }
  ASSERT_THAT([]() { iceberg::DecimalType decimal(-1, 10); },
              ::testing::ThrowsMessage<iceberg::IcebergError>(
                  ::testing::HasSubstr("precision must be in [0, 38], was -1")));

  ASSERT_THAT([]() { iceberg::DecimalType decimal(39, 10); },
              ::testing::ThrowsMessage<iceberg::IcebergError>(
                  ::testing::HasSubstr("precision must be in [0, 38], was 39")));
}

TEST(TypeTest, Fixed) {
  {
    iceberg::FixedType fixed(0);
    ASSERT_EQ(0, fixed.length());
  }
  {
    iceberg::FixedType fixed(1);
    ASSERT_EQ(1, fixed.length());
  }
  {
    iceberg::FixedType fixed(127);
    ASSERT_EQ(127, fixed.length());
  }
  ASSERT_THAT([]() { iceberg::FixedType decimal(-1); },
              ::testing::ThrowsMessage<iceberg::IcebergError>(
                  ::testing::HasSubstr("length must be >= 0, was -1")));
}

TEST(TypeTest, List) {
  {
    iceberg::SchemaField field(5, "element", iceberg::int32(), true);
    iceberg::ListType list(field);
    std::span<const iceberg::SchemaField> fields = list.fields();
    ASSERT_EQ(1, fields.size());
    ASSERT_EQ(field, fields[0]);
    auto result = list.GetFieldByIndex(5);
    ASSERT_THAT(result, IsError(iceberg::ErrorKind::kInvalidArgument));
    ASSERT_THAT(result,
                iceberg::HasErrorMessage("Invalid index 5 to get field from list"));
    ASSERT_THAT(list.GetFieldByIndex(0), ::testing::Optional(field));
    ASSERT_THAT(list.GetFieldByName("element"), ::testing::Optional(field));

    ASSERT_EQ(std::nullopt, list.GetFieldById(0));
    result = list.GetFieldByIndex(1);
    ASSERT_THAT(result, IsError(iceberg::ErrorKind::kInvalidArgument));
    ASSERT_THAT(result,
                iceberg::HasErrorMessage("Invalid index 1 to get field from list"));
    result = list.GetFieldByIndex(-1);
    ASSERT_THAT(result, IsError(iceberg::ErrorKind::kInvalidArgument));
    ASSERT_THAT(result,
                iceberg::HasErrorMessage("Invalid index -1 to get field from list"));
    ASSERT_EQ(std::nullopt, list.GetFieldByName("foo"));
  }
  ASSERT_THAT(
      []() {
        iceberg::list(iceberg::SchemaField(1, "wrongname", iceberg::boolean(), true));
      },
      ::testing::ThrowsMessage<iceberg::IcebergError>(
          ::testing::HasSubstr("child field name should be 'element', was 'wrongname'")));

  auto make_result = iceberg::ListType::Make(
      iceberg::SchemaField(1, "wrongname", iceberg::boolean(), true));
  ASSERT_THAT(make_result, IsError(iceberg::ErrorKind::kInvalidArgument));
  ASSERT_THAT(make_result,
              iceberg::HasErrorMessage(
                  "ListType: child field name should be 'element', was 'wrongname'"));
}

TEST(TypeTest, Map) {
  {
    iceberg::SchemaField key(5, "key", iceberg::int32(), true);
    iceberg::SchemaField value(7, "value", iceberg::string(), true);
    iceberg::MapType map(key, value);
    std::span<const iceberg::SchemaField> fields = map.fields();
    ASSERT_EQ(2, fields.size());
    ASSERT_EQ(key, fields[0]);
    ASSERT_EQ(value, fields[1]);
    ASSERT_THAT(map.GetFieldById(5), ::testing::Optional(key));
    ASSERT_THAT(map.GetFieldById(7), ::testing::Optional(value));
    ASSERT_THAT(map.GetFieldByIndex(0), ::testing::Optional(key));
    ASSERT_THAT(map.GetFieldByIndex(1), ::testing::Optional(value));
    ASSERT_THAT(map.GetFieldByName("key"), ::testing::Optional(key));
    ASSERT_THAT(map.GetFieldByName("value"), ::testing::Optional(value));

    ASSERT_EQ(std::nullopt, map.GetFieldById(0));
    auto result = map.GetFieldByIndex(2);
    ASSERT_THAT(result, IsError(iceberg::ErrorKind::kInvalidArgument));
    ASSERT_THAT(result,
                iceberg::HasErrorMessage("Invalid index 2 to get field from map"));
    result = map.GetFieldByIndex(-1);
    ASSERT_THAT(result, IsError(iceberg::ErrorKind::kInvalidArgument));
    ASSERT_THAT(result,
                iceberg::HasErrorMessage("Invalid index -1 to get field from map"));
    ASSERT_EQ(std::nullopt, map.GetFieldByName("element"));
  }
  ASSERT_THAT(
      []() {
        iceberg::SchemaField key(5, "notkey", iceberg::int32(), true);
        iceberg::SchemaField value(7, "value", iceberg::string(), true);
        iceberg::map(key, value);
      },
      ::testing::ThrowsMessage<iceberg::IcebergError>(
          ::testing::HasSubstr("key field name should be 'key', was 'notkey'")));
  ASSERT_THAT(
      []() {
        iceberg::SchemaField key(5, "key", iceberg::int32(), true);
        iceberg::SchemaField value(7, "notvalue", iceberg::string(), true);
        iceberg::map(key, value);
      },
      ::testing::ThrowsMessage<iceberg::IcebergError>(
          ::testing::HasSubstr("value field name should be 'value', was 'notvalue'")));

  auto invalid_key_result =
      iceberg::MapType::Make(iceberg::SchemaField(5, "notkey", iceberg::int32(), true),
                             iceberg::SchemaField(7, "value", iceberg::string(), true));
  ASSERT_THAT(invalid_key_result, IsError(iceberg::ErrorKind::kInvalidArgument));
  ASSERT_THAT(
      invalid_key_result,
      iceberg::HasErrorMessage("MapType: key field name should be 'key', was 'notkey'"));

  auto invalid_value_result = iceberg::MapType::Make(
      iceberg::SchemaField(5, "key", iceberg::int32(), true),
      iceberg::SchemaField(7, "notvalue", iceberg::string(), true));
  ASSERT_THAT(invalid_value_result, IsError(iceberg::ErrorKind::kInvalidArgument));
  ASSERT_THAT(invalid_value_result,
              iceberg::HasErrorMessage(
                  "MapType: value field name should be 'value', was 'notvalue'"));
}

TEST(TypeTest, Struct) {
  {
    iceberg::SchemaField field1(5, "foo", iceberg::int32(), true);
    iceberg::SchemaField field2(7, "bar", iceberg::string(), true);
    iceberg::StructType struct_({field1, field2});
    std::span<const iceberg::SchemaField> fields = struct_.fields();
    ASSERT_EQ(2, fields.size());
    ASSERT_EQ(field1, fields[0]);
    ASSERT_EQ(field2, fields[1]);
    ASSERT_THAT(struct_.GetFieldById(5), ::testing::Optional(field1));
    ASSERT_THAT(struct_.GetFieldById(7), ::testing::Optional(field2));
    ASSERT_THAT(struct_.GetFieldByIndex(0), ::testing::Optional(field1));
    ASSERT_THAT(struct_.GetFieldByIndex(1), ::testing::Optional(field2));
    ASSERT_THAT(struct_.GetFieldByName("foo"), ::testing::Optional(field1));
    ASSERT_THAT(struct_.GetFieldByName("bar"), ::testing::Optional(field2));

    ASSERT_EQ(std::nullopt, struct_.GetFieldById(0));
    auto result = struct_.GetFieldByIndex(2);
    ASSERT_THAT(result, IsError(iceberg::ErrorKind::kInvalidArgument));
    ASSERT_THAT(result,
                iceberg::HasErrorMessage("Invalid index 2 to get field from struct"));
    result = struct_.GetFieldByIndex(-1);
    ASSERT_THAT(result, IsError(iceberg::ErrorKind::kInvalidArgument));
    ASSERT_THAT(result,
                iceberg::HasErrorMessage("Invalid index -1 to get field from struct"));
    ASSERT_EQ(std::nullopt, struct_.GetFieldByName("element"));
  }
}

TEST(TypeTest, StructTypeGetFieldByName) {
  iceberg::SchemaField field1(1, "Foo", iceberg::int32(), true);
  iceberg::SchemaField field2(2, "Bar", iceberg::string(), false);
  iceberg::StructType struct_({field1, field2});

  // Case-sensitive: exact match
  ASSERT_THAT(struct_.GetFieldByName("Foo"), ::testing::Optional(field1));
  ASSERT_THAT(struct_.GetFieldByName("foo"), ::testing::Eq(std::nullopt));

  // Case-insensitive
  ASSERT_THAT(struct_.GetFieldByName("foo", false), ::testing::Optional(field1));
  ASSERT_THAT(struct_.GetFieldByName("fOO", false), ::testing::Optional(field1));
  ASSERT_THAT(struct_.GetFieldByName("FOO", false), ::testing::Optional(field1));
  ASSERT_THAT(struct_.GetFieldByName("bar", false), ::testing::Optional(field2));
  ASSERT_THAT(struct_.GetFieldByName("BaR", false), ::testing::Optional(field2));
  ASSERT_THAT(struct_.GetFieldByName("BAR", false), ::testing::Optional(field2));
  ASSERT_THAT(struct_.GetFieldByName("baz", false), ::testing::Eq(std::nullopt));
}

TEST(TypeTest, ListTypeGetFieldByName) {
  iceberg::SchemaField element(1, "element", iceberg::int32(), true);
  iceberg::ListType list(element);

  // Case-sensitive: exact match
  ASSERT_THAT(list.GetFieldByName("element"), ::testing::Optional(element));
  ASSERT_THAT(list.GetFieldByName("Element"), ::testing::Eq(std::nullopt));

  // Case-insensitive
  ASSERT_THAT(list.GetFieldByName("element", false), ::testing::Optional(element));
  ASSERT_THAT(list.GetFieldByName("Element", false), ::testing::Optional(element));
  ASSERT_THAT(list.GetFieldByName("ELEMENT", false), ::testing::Optional(element));
  ASSERT_THAT(list.GetFieldByName("eLeMeNt", false), ::testing::Optional(element));
  ASSERT_THAT(list.GetFieldByName("foo", false), ::testing::Eq(std::nullopt));
}

TEST(TypeTest, MapTypeGetFieldByName) {
  iceberg::SchemaField key(1, "key", iceberg::int32(), true);
  iceberg::SchemaField value(2, "value", iceberg::string(), false);
  iceberg::MapType map(key, value);

  // Case-sensitive: exact match
  ASSERT_THAT(map.GetFieldByName("key"), ::testing::Optional(key));
  ASSERT_THAT(map.GetFieldByName("Key"), ::testing::Eq(std::nullopt));
  ASSERT_THAT(map.GetFieldByName("value"), ::testing::Optional(value));
  ASSERT_THAT(map.GetFieldByName("Value"), ::testing::Eq(std::nullopt));

  // Case-insensitive
  ASSERT_THAT(map.GetFieldByName("Key", false), ::testing::Optional(key));
  ASSERT_THAT(map.GetFieldByName("KEY", false), ::testing::Optional(key));
  ASSERT_THAT(map.GetFieldByName("kEy", false), ::testing::Optional(key));
  ASSERT_THAT(map.GetFieldByName("value", false), ::testing::Optional(value));
  ASSERT_THAT(map.GetFieldByName("Value", false), ::testing::Optional(value));
  ASSERT_THAT(map.GetFieldByName("VALUE", false), ::testing::Optional(value));
  ASSERT_THAT(map.GetFieldByName("vAlUe", false), ::testing::Optional(value));
  ASSERT_THAT(map.GetFieldByName("foo", false), ::testing::Eq(std::nullopt));
}

TEST(TypeTest, StructDuplicateId) {
  iceberg::SchemaField field1(5, "foo", iceberg::int32(), true);
  iceberg::SchemaField field2(5, "bar", iceberg::string(), true);
  iceberg::StructType struct_({field1, field2});

  auto result = struct_.GetFieldById(5);
  ASSERT_FALSE(result.has_value());
  ASSERT_THAT(result, IsError(iceberg::ErrorKind::kInvalidSchema));
  ASSERT_THAT(result,
              iceberg::HasErrorMessage(
                  "Duplicate field id found: 5 (prev name: foo, curr name: bar)"));
}

TEST(TypeTest, StructDuplicateName) {
  iceberg::SchemaField field1(1, "foo", iceberg::int32(), true);
  iceberg::SchemaField field2(2, "foo", iceberg::string(), true);
  iceberg::StructType struct_({field1, field2});

  auto result = struct_.GetFieldByName("foo", true);
  ASSERT_FALSE(result.has_value());
  ASSERT_THAT(result, IsError(iceberg::ErrorKind::kInvalidSchema));
  ASSERT_THAT(result, iceberg::HasErrorMessage(
                          "Duplicate field name found: foo (prev id: 1, curr id: 2)"));
}

TEST(TypeTest, StructDuplicateLowerCaseName) {
  iceberg::SchemaField field1(1, "Foo", iceberg::int32(), true);
  iceberg::SchemaField field2(2, "foo", iceberg::string(), true);
  iceberg::StructType struct_({field1, field2});

  auto result = struct_.GetFieldByName("foo", false);
  ASSERT_FALSE(result.has_value());
  ASSERT_THAT(result, IsError(iceberg::ErrorKind::kInvalidSchema));
  ASSERT_THAT(result,
              iceberg::HasErrorMessage(
                  "Duplicate lowercase field name found: foo (prev id: 1, curr id: 2)"));
}

// Thread safety tests for StructType Lazy Init
class StructTypeThreadSafetyTest : public ::testing::Test {
 protected:
  void SetUp() override {
    field1_ = std::make_unique<iceberg::SchemaField>(1, "id", iceberg::int32(), true);
    field2_ = std::make_unique<iceberg::SchemaField>(2, "name", iceberg::string(), true);
    field3_ = std::make_unique<iceberg::SchemaField>(3, "age", iceberg::int32(), true);

    struct_type_ = std::make_unique<iceberg::StructType>(
        std::vector<iceberg::SchemaField>{*field1_, *field2_, *field3_});
  }

  std::unique_ptr<iceberg::StructType> struct_type_;
  std::unique_ptr<iceberg::SchemaField> field1_;
  std::unique_ptr<iceberg::SchemaField> field2_;
  std::unique_ptr<iceberg::SchemaField> field3_;
};

TEST_F(StructTypeThreadSafetyTest, ConcurrentGetFieldById) {
  const int num_threads = 10;
  const int iterations_per_thread = 100;
  std::vector<std::thread> threads;

  for (int i = 0; i < num_threads; ++i) {
    threads.emplace_back([this, iterations_per_thread]() {
      for (int j = 0; j < iterations_per_thread; ++j) {
        ASSERT_THAT(struct_type_->GetFieldById(1), ::testing::Optional(*field1_));
        ASSERT_THAT(struct_type_->GetFieldById(999), ::testing::Optional(std::nullopt));
      }
    });
  }

  for (auto& thread : threads) {
    thread.join();
  }
}

TEST_F(StructTypeThreadSafetyTest, ConcurrentGetFieldByName) {
  const int num_threads = 10;
  const int iterations_per_thread = 100;
  std::vector<std::thread> threads;

  for (int i = 0; i < num_threads; ++i) {
    threads.emplace_back([this, iterations_per_thread]() {
      for (int j = 0; j < iterations_per_thread; ++j) {
        ASSERT_THAT(struct_type_->GetFieldByName("id", true),
                    ::testing::Optional(*field1_));
        ASSERT_THAT(struct_type_->GetFieldByName("NAME", false),
                    ::testing::Optional(*field2_));
        ASSERT_THAT(struct_type_->GetFieldByName("noexist", false),
                    ::testing::Optional(std::nullopt));
      }
    });
  }

  for (auto& thread : threads) {
    thread.join();
  }
}

TEST_F(StructTypeThreadSafetyTest, MixedConcurrentOperations) {
  const int num_threads = 8;
  const int iterations_per_thread = 50;
  std::vector<std::thread> threads;

  for (int i = 0; i < num_threads; ++i) {
    threads.emplace_back([this, iterations_per_thread, i]() {
      for (int j = 0; j < iterations_per_thread; ++j) {
        if (i % 4 == 0) {
          ASSERT_THAT(struct_type_->GetFieldById(1), ::testing::Optional(*field1_));
        } else if (i % 4 == 1) {
          ASSERT_THAT(struct_type_->GetFieldByName("name", true),
                      ::testing::Optional(*field2_));
        } else if (i % 4 == 2) {
          ASSERT_THAT(struct_type_->GetFieldByName("AGE", false),
                      ::testing::Optional(*field3_));
        } else {
          ASSERT_THAT(struct_type_->GetFieldById(2), ::testing::Optional(*field2_));
          ASSERT_THAT(struct_type_->GetFieldByName("id", true),
                      ::testing::Optional(*field1_));
          ASSERT_THAT(struct_type_->GetFieldByName("age", false),
                      ::testing::Optional(*field3_));
        }
      }
    });
  }

  for (auto& thread : threads) {
    thread.join();
  }
}

TEST(TypeTest, IndexParents) {
  auto inner_preferences =
      std::make_shared<iceberg::StructType>(std::vector<iceberg::SchemaField>{
          iceberg::SchemaField::MakeRequired(12, "feature3", iceberg::boolean()),
          iceberg::SchemaField::MakeOptional(13, "feature4", iceberg::boolean()),
      });

  auto preferences =
      std::make_shared<iceberg::StructType>(std::vector<iceberg::SchemaField>{
          iceberg::SchemaField::MakeRequired(6, "feature1", iceberg::boolean()),
          iceberg::SchemaField::MakeOptional(7, "feature2", iceberg::boolean()),
          iceberg::SchemaField::MakeOptional(8, "inner_preferences", inner_preferences),
      });

  auto locations_key_struct =
      std::make_shared<iceberg::StructType>(std::vector<iceberg::SchemaField>{
          iceberg::SchemaField::MakeRequired(20, "address", iceberg::string()),
          iceberg::SchemaField::MakeRequired(21, "city", iceberg::string()),
          iceberg::SchemaField::MakeRequired(22, "state", iceberg::string()),
          iceberg::SchemaField::MakeRequired(23, "zip", iceberg::int32()),
      });

  auto locations_value_struct =
      std::make_shared<iceberg::StructType>(std::vector<iceberg::SchemaField>{
          iceberg::SchemaField::MakeRequired(14, "lat", iceberg::float32()),
          iceberg::SchemaField::MakeRequired(15, "long", iceberg::float32()),
      });

  auto locations = iceberg::SchemaField::MakeRequired(
      4, "locations",
      std::make_shared<iceberg::MapType>(
          iceberg::SchemaField::MakeRequired(9, "key", locations_key_struct),
          iceberg::SchemaField::MakeRequired(10, "value", locations_value_struct)));

  auto points_struct =
      std::make_shared<iceberg::StructType>(std::vector<iceberg::SchemaField>{
          iceberg::SchemaField::MakeRequired(16, "x", iceberg::int64()),
          iceberg::SchemaField::MakeRequired(17, "y", iceberg::int64()),
      });

  auto points = iceberg::SchemaField::MakeOptional(
      5, "points",
      std::make_shared<iceberg::ListType>(
          iceberg::SchemaField::MakeOptional(11, "element", points_struct)));

  auto root_struct = iceberg::StructType(std::vector<iceberg::SchemaField>{
      iceberg::SchemaField::MakeRequired(1, "id", iceberg::int32()),
      iceberg::SchemaField::MakeOptional(2, "data", iceberg::string()),
      iceberg::SchemaField::MakeOptional(3, "preferences", preferences),
      locations,
      points,
  });

  std::unordered_map<int32_t, int32_t> parent_index = iceberg::IndexParents(root_struct);

  // Verify top-level fields have no parent
  ASSERT_EQ(parent_index.find(1), parent_index.end());
  ASSERT_EQ(parent_index.find(2), parent_index.end());
  ASSERT_EQ(parent_index.find(3), parent_index.end());
  ASSERT_EQ(parent_index.find(4), parent_index.end());
  ASSERT_EQ(parent_index.find(5), parent_index.end());

  // Verify struct field parents
  ASSERT_EQ(parent_index[6], 3);
  ASSERT_EQ(parent_index[7], 3);
  ASSERT_EQ(parent_index[8], 3);
  ASSERT_EQ(parent_index[12], 8);
  ASSERT_EQ(parent_index[13], 8);

  // Verify map field parents
  ASSERT_EQ(parent_index[9], 4);
  ASSERT_EQ(parent_index[10], 4);
  ASSERT_EQ(parent_index[20], 9);
  ASSERT_EQ(parent_index[21], 9);
  ASSERT_EQ(parent_index[22], 9);
  ASSERT_EQ(parent_index[23], 9);
  ASSERT_EQ(parent_index[14], 10);
  ASSERT_EQ(parent_index[15], 10);

  // Verify list field parents
  ASSERT_EQ(parent_index[11], 5);
  ASSERT_EQ(parent_index[16], 11);
  ASSERT_EQ(parent_index[17], 11);

  ASSERT_EQ(parent_index.size(), 16);
}
