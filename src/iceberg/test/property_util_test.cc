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

}  // namespace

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
    const std::string prefix(prefix_view);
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

}  // namespace iceberg
