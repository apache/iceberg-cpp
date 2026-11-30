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

#include "iceberg/view/view_properties.h"

#include <string>
#include <unordered_map>

#include <gtest/gtest.h>

#include "iceberg/exception.h"

namespace iceberg {
namespace {

TEST(ViewPropertiesTest, DefaultsDoNotPopulateThePropertyMap) {
  const auto properties = ViewProperties::FromMap({});
  EXPECT_EQ(properties.Get(ViewProperties::kVersionHistorySize), 10);
  EXPECT_FALSE(properties.Get(ViewProperties::kReplaceDropDialectAllowed));
  EXPECT_EQ(properties.Get(ViewProperties::kMetadataCompression), "gzip");
  EXPECT_EQ(properties.Get(ViewProperties::kWriteMetadataLocation), "");
  EXPECT_EQ(properties.Get(ViewProperties::kComment), "");
  EXPECT_TRUE(properties.configs().empty());
}

TEST(ViewPropertiesTest, ReadsTypedOverridesAndPreservesUnknownProperties) {
  const std::unordered_map<std::string, std::string> values{
      {"version.history.num-entries", "25"},
      {"replace.drop-dialect.allowed", "true"},
      {"write.metadata.compression-codec", "none"},
      {"write.metadata.path", "s3://bucket/view-metadata"},
      {"comment", "View description"},
      {"custom.property", "custom value"}};
  const auto properties = ViewProperties::FromMap(values);
  EXPECT_EQ(properties.Get(ViewProperties::kVersionHistorySize), 25);
  EXPECT_TRUE(properties.Get(ViewProperties::kReplaceDropDialectAllowed));
  EXPECT_EQ(properties.Get(ViewProperties::kMetadataCompression), "none");
  EXPECT_EQ(properties.Get(ViewProperties::kWriteMetadataLocation),
            "s3://bucket/view-metadata");
  EXPECT_EQ(properties.Get(ViewProperties::kComment), "View description");
  EXPECT_EQ(properties.configs(), values);
}

TEST(ViewPropertiesTest, TypedUpdatesUseStringValuesAndUnsetRestoresDefaults) {
  auto properties = ViewProperties::FromMap({{"custom.property", "preserved"}});
  properties.Set(ViewProperties::kVersionHistorySize, 30);
  properties.Set(ViewProperties::kReplaceDropDialectAllowed, true);
  properties.Set(ViewProperties::kMetadataCompression, std::string("none"));
  EXPECT_EQ(properties.configs().at("version.history.num-entries"), "30");
  EXPECT_EQ(properties.configs().at("replace.drop-dialect.allowed"), "true");
  EXPECT_EQ(properties.Get(ViewProperties::kMetadataCompression), "none");
  properties.Unset(ViewProperties::kVersionHistorySize);
  EXPECT_EQ(properties.Get(ViewProperties::kVersionHistorySize), 10);
  EXPECT_FALSE(properties.configs().contains("version.history.num-entries"));
  EXPECT_EQ(properties.configs().at("custom.property"), "preserved");
  properties.Reset();
  EXPECT_TRUE(properties.configs().empty());
  EXPECT_FALSE(properties.Get(ViewProperties::kReplaceDropDialectAllowed));
}

TEST(ViewPropertiesTest, ReportsMalformedNumericValuesWhenConsumed) {
  for (const auto* value : {"many", "2147483648"}) {
    SCOPED_TRACE(value);
    const auto properties =
        ViewProperties::FromMap({{"version.history.num-entries", value}});
    EXPECT_THROW(properties.Get(ViewProperties::kVersionHistorySize), IcebergError);
  }
}

}  // namespace
}  // namespace iceberg
