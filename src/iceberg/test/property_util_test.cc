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

#include "iceberg/util/property_util.h"

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>

#include <gtest/gtest.h>

#include "iceberg/schema.h"
#include "iceberg/schema_field.h"
#include "iceberg/table_properties.h"
#include "iceberg/test/matchers.h"
#include "iceberg/type.h"

namespace iceberg {

namespace {

constexpr std::string_view kKey = "test.enabled";

std::unordered_map<std::string, std::string> Properties(std::string_view value) {
  return {{std::string(kKey), std::string(value)}};
}

// A list of structs whose field can be referred to as "name.element.x" or "name.x".
SchemaField ListOfStruct(int32_t id, std::string_view name) {
  auto element = struct_({SchemaField::MakeOptional(id + 2, "x", int64())});
  return SchemaField::MakeOptional(
      id, name, list(SchemaField::MakeOptional(id + 1, "element", element)));
}

// A map to structs whose field can be referred to as "name.value.x" or "name.x".
SchemaField MapToStruct(int32_t id, std::string_view name) {
  auto value = struct_({SchemaField::MakeOptional(id + 3, "x", int64())});
  return SchemaField::MakeOptional(
      id, name,
      map(SchemaField::MakeRequired(id + 1, "key", string()),
          SchemaField::MakeOptional(id + 2, "value", value)));
}

}  // namespace

TEST(PropertyUtilTest, ReadsSignedIntegers) {
  using ::testing::Eq;
  EXPECT_THAT(PropertyUtil::PropertyAsInt32({}, kKey, 7), HasValue(Eq(7)));
  EXPECT_THAT(PropertyUtil::PropertyAsInt64({}, kKey, 8), HasValue(Eq(8)));
  EXPECT_THAT(PropertyUtil::PropertyAsInt64(Properties("0"), kKey, 8), HasValue(Eq(0)));
  EXPECT_THAT(PropertyUtil::PropertyAsInt64(Properties("-1"), kKey, 8), HasValue(Eq(-1)));
  EXPECT_THAT(PropertyUtil::PropertyAsInt64(Properties("4294967296"), kKey, 8),
              HasValue(Eq(4294967296LL)));
  EXPECT_THAT(PropertyUtil::PropertyAsInt32(Properties("+2147483647"), kKey, 0),
              HasValue(Eq(INT32_MAX)));
  EXPECT_THAT(PropertyUtil::PropertyAsInt32(Properties("-2147483648"), kKey, 0),
              HasValue(Eq(INT32_MIN)));
  const auto large = Properties("+2147483648");
  EXPECT_THAT(PropertyUtil::PropertyAsInt32(large, kKey, 0),
              IsError(ErrorKind::kInvalidArgument));
  EXPECT_THAT(PropertyUtil::PropertyAsInt64(large, kKey, 0), HasValue(Eq(2147483648LL)));
}

TEST(PropertyUtilTest, InvalidIntegersReportOnlyThePropertyName) {
  const auto check = [](auto read) {
    for (const char* value :
         {"", "+", "+-0", "++1", "1.5", "1secret", " 1", "12MB", "9223372036854775808",
          "+9223372036854775808", "-9223372036854775809"}) {
      SCOPED_TRACE(value);
      auto result = read(Properties(value), kKey, 0);
      ASSERT_THAT(result, IsError(ErrorKind::kInvalidArgument));
      EXPECT_EQ(result.error().message,
                "Invalid integer value for property 'test.enabled'");
    }
  };
  check(PropertyUtil::PropertyAsInt32);
  check(PropertyUtil::PropertyAsInt64);
}

TEST(PropertyUtilTest, BooleanDefaultsWhenPropertyIsAbsent) {
  const std::unordered_map<std::string, std::string> empty;
  EXPECT_TRUE(PropertyUtil::PropertyAsBoolean(empty, kKey, true));
  EXPECT_FALSE(PropertyUtil::PropertyAsBoolean(empty, kKey, false));
  EXPECT_EQ(PropertyUtil::PropertyAsOptionalBoolean(empty, kKey), std::nullopt);
}

TEST(PropertyUtilTest, BooleanIgnoresCase) {
  for (const auto* value : {"true", "TRUE", "TrUe"}) {
    EXPECT_TRUE(PropertyUtil::PropertyAsBoolean(Properties(value), kKey, false)) << value;
    EXPECT_EQ(PropertyUtil::PropertyAsOptionalBoolean(Properties(value), kKey), true)
        << value;
  }
  for (const auto* value : {"false", "FALSE", "FaLsE"}) {
    EXPECT_FALSE(PropertyUtil::PropertyAsBoolean(Properties(value), kKey, true)) << value;
    EXPECT_EQ(PropertyUtil::PropertyAsOptionalBoolean(Properties(value), kKey), false)
        << value;
  }
}

TEST(PropertyUtilTest, NonBooleanValueReadsAsFalse) {
  for (const auto* value : {"", " true", "yes", "1", "ture"}) {
    EXPECT_FALSE(PropertyUtil::PropertyAsBoolean(Properties(value), kKey, true)) << value;
    EXPECT_EQ(PropertyUtil::PropertyAsOptionalBoolean(Properties(value), kKey), false)
        << value;
  }
}

TEST(PropertyUtilTest, ApplySchemaChangesHandlesAllColumnPrefixes) {
  const Schema old_schema({SchemaField::MakeOptional(1, "a", int64()),
                           SchemaField::MakeOptional(2, "b", int64()),
                           SchemaField::MakeOptional(3, "c", int64())});
  const Schema new_schema({SchemaField::MakeOptional(1, "a2", int64()),  // renamed
                                                                         // deleted b
                           SchemaField::MakeOptional(3, "c", int64())});

  ASSERT_EQ(TableProperties::column_property_prefixes().size(), 8);
  for (auto prefix_view : TableProperties::column_property_prefixes()) {
    std::string prefix(prefix_view);
    ICEBERG_UNWRAP_OR_FAIL(
        auto updated,
        PropertyUtil::ApplySchemaChanges(
            {{prefix + "a", "1"}, {prefix + "b", "2"}, {prefix + "c", "3"}, {"a", "4"}},
            old_schema, new_schema));
    const std::unordered_map<std::string, std::string> expected = {
        {prefix + "a2", "1"}, {prefix + "c", "3"}, {"a", "4"}};
    EXPECT_EQ(updated, expected);
  }
}

TEST(PropertyUtilTest, ApplySchemaChangesWithUnresolvedColumn) {
  const std::string prefix(TableProperties::kMetricModeColumnConfPrefix);
  const Schema old_schema({SchemaField::MakeOptional(1, "a", int64())});
  const Schema new_schema({SchemaField::MakeOptional(1, "b", int64())});

  ICEBERG_UNWRAP_OR_FAIL(
      auto updated,
      PropertyUtil::ApplySchemaChanges(
          {{prefix + "a", "full"}, {prefix + "b", "none"}, {prefix + "other", "counts"}},
          old_schema, new_schema));
  const std::unordered_map<std::string, std::string> expected = {
      {prefix + "b", "full"}, {prefix + "other", "counts"}};
  EXPECT_EQ(updated, expected);
}

TEST(PropertyUtilTest, ApplySchemaChangesPrefersFullNameOverShortName) {
  using PropertyMap = std::unordered_map<std::string, std::string>;
  const std::string prefix(TableProperties::kMetricModeColumnConfPrefix);
  const Schema old_schema(
      {ListOfStruct(1, "a"), ListOfStruct(4, "b"), MapToStruct(7, "m")});
  const Schema new_schema(
      {ListOfStruct(1, "b"), ListOfStruct(4, "c"), MapToStruct(7, "m2")});

  auto expect_updated = [&](const PropertyMap::value_type& first,
                            const PropertyMap::value_type& second,
                            const PropertyMap& expected) {
    for (const auto& properties :
         {PropertyMap{first, second}, PropertyMap{second, first}}) {
      ICEBERG_UNWRAP_OR_FAIL(auto updated, PropertyUtil::ApplySchemaChanges(
                                               properties, old_schema, new_schema));
      EXPECT_EQ(updated, expected);
    }
  };

  expect_updated({prefix + "a.element.x", "full"}, {prefix + "a.x", "none"},
                 {{prefix + "b.element.x", "full"}});
  expect_updated({prefix + "m.value.x", "full"}, {prefix + "m.x", "none"},
                 {{prefix + "m2.value.x", "full"}});
  expect_updated({prefix + "a.x", "none"}, {prefix + "b.element.x", "full"},
                 {{prefix + "b.element.x", "none"}, {prefix + "c.element.x", "full"}});
}
}  // namespace iceberg
