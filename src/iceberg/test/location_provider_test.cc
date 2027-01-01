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

#include "iceberg/location_provider.h"

#include <gtest/gtest.h>

#include "iceberg/location_provider.h"
#include "iceberg/partition_spec.h"
#include "iceberg/row/partition_values.h"
#include "iceberg/table_metadata.h"
#include "iceberg/table_properties.h"
#include "iceberg/test/matchers.h"
#include "iceberg/transform.h"

namespace iceberg {

namespace {

// Helper function to split a string by delimiter
std::vector<std::string> SplitString(const std::string& str, char delimiter) {
  std::vector<std::string> result;
  std::stringstream ss(str);
  std::string item;

  while (std::getline(ss, item, delimiter)) {
    result.push_back(item);
  }

  return result;
}

}  // namespace

class LocationProviderTest : public ::testing::Test {
 protected:
  void SetUp() override { table_location_ = "/test/table/location"; }

  std::string table_location_;
  TableProperties properties_;
};

TEST_F(LocationProviderTest, DefaultLocationProvider) {
  properties_ = {};  // Empty properties to use defaults
  ICEBERG_UNWRAP_OR_FAIL(auto provider,
                         LocationProvider::Make(table_location_, properties_));

  auto location = provider->NewDataLocation("my_file");
  EXPECT_EQ(std::format("{}/data/my_file", table_location_), location);
}

TEST_F(LocationProviderTest, DefaultLocationProviderWithCustomDataLocation) {
  std::ignore =
      properties_.Set(TableProperties::kWriteDataLocation, std::string("new_location"));
  ICEBERG_UNWRAP_OR_FAIL(auto provider,
                         LocationProvider::Make(table_location_, properties_));

  auto location = provider->NewDataLocation("my_file");
  EXPECT_EQ("new_location/my_file", location);
}

TEST_F(LocationProviderTest, MissingTableLocationRequiresAnExplicitDataLocation) {
  TableMetadata metadata{.format_version = 4};
  auto missing = LocationProvider::MakeForTable(metadata);
  EXPECT_THAT(missing, IsError(ErrorKind::kInvalidArgument));
  EXPECT_THAT(missing, HasErrorMessage("absolute URI in 'write.data.path'"));
  for (const auto* data_location : {"data", "/data"}) {
    metadata.properties.Set(TableProperties::kWriteDataLocation,
                            std::string(data_location));
    EXPECT_THAT(LocationProvider::MakeForTable(metadata),
                IsError(ErrorKind::kInvalidArgument));
  }
  metadata.properties.Set(TableProperties::kWriteDataLocation,
                          std::string("s3://data/table"));
  ICEBERG_UNWRAP_OR_FAIL(auto provider, LocationProvider::MakeForTable(metadata));
  EXPECT_EQ(provider->NewDataLocation("f.parquet"), "s3://data/table/f.parquet");
}

TEST_F(LocationProviderTest, ObjectStoreRequiresTableLocationForPathContext) {
  TableMetadata metadata{.format_version = 4};
  metadata.properties.Set(TableProperties::kObjectStoreEnabled, true);
  auto missing = LocationProvider::MakeForTable(metadata);
  EXPECT_THAT(missing, IsError(ErrorKind::kInvalidArgument));
  EXPECT_THAT(missing, HasErrorMessage(
                           "Object-store location provider requires a table location"));
  metadata.properties.Set(TableProperties::kWriteDataLocation,
                          std::string("s3://shared-data"));
  EXPECT_THAT(LocationProvider::MakeForTable(metadata),
              IsError(ErrorKind::kInvalidArgument));
  metadata.location = "s3://bucket/db/table";
  ICEBERG_UNWRAP_OR_FAIL(auto provider, LocationProvider::MakeForTable(metadata));
  EXPECT_THAT(provider->NewDataLocation("f.parquet"),
              testing::EndsWith("/db/table/f.parquet"));
}

TEST_F(LocationProviderTest, DataLocationWithTableLocation) {
  struct PathCase {
    std::string path;
    std::string legacy_base;
    std::string v4_base;
  };
  const std::vector<PathCase> cases = {
      {.path = "",
       .legacy_base = "s3://bucket/db/table/data",
       .v4_base = "s3://bucket/db/table/data"},
      {.path = "custom-data",
       .legacy_base = "custom-data",
       .v4_base = "s3://bucket/db/table/custom-data"},
      {.path = "/custom-data",
       .legacy_base = "/custom-data",
       .v4_base = "s3://bucket/db/table//custom-data"},
      {.path = "s3://other/data",
       .legacy_base = "s3://other/data",
       .v4_base = "s3://other/data"},
      {.path = "file:///custom/data",
       .legacy_base = "file:///custom/data",
       .v4_base = "file:///custom/data"},
  };
  ICEBERG_UNWRAP_OR_FAIL(
      auto spec, PartitionSpec::Make(PartitionSpec::kInitialSpecId,
                                     {PartitionField(1, 1, "p", Transform::Identity())},
                                     PartitionSpec::kInvalidPartitionFieldId + 1));
  PartitionValues partition({Literal::String("value")});
  TableMetadata metadata{.location = "s3://bucket/db/table"};

  for (int version : {1, 2, 3, 4}) {
    SCOPED_TRACE(version);
    metadata.format_version = version;
    for (bool object_store : {false, true}) {
      SCOPED_TRACE(object_store);
      metadata.properties.Set(TableProperties::kObjectStoreEnabled, object_store);
      for (const auto& test_case : cases) {
        SCOPED_TRACE(test_case.path);
        metadata.properties.Set(TableProperties::kWriteDataLocation, test_case.path);
        const auto& expected_base =
            version == 4 ? test_case.v4_base : test_case.legacy_base;
        // Compare with the provider explicitly configured with the expected base,
        // including its hash and context for object-store paths.
        auto expected_properties = metadata.properties;
        expected_properties.Set(TableProperties::kWriteDataLocation, expected_base);
        ICEBERG_UNWRAP_OR_FAIL(
            auto expected,
            LocationProvider::Make(metadata.location, expected_properties));
        ICEBERG_UNWRAP_OR_FAIL(auto actual, LocationProvider::MakeForTable(metadata));

        EXPECT_THAT(actual->NewDataLocation("f.parquet"),
                    testing::StartsWith(expected_base + "/"));
        EXPECT_EQ(actual->NewDataLocation("f.parquet"),
                  expected->NewDataLocation("f.parquet"));
        ICEBERG_UNWRAP_OR_FAIL(auto expected_partitioned,
                               expected->NewDataLocation(*spec, partition, "f.parquet"));
        EXPECT_THAT(actual->NewDataLocation(*spec, partition, "f.parquet"),
                    HasValue(testing::Eq(expected_partitioned)));
        EXPECT_EQ(metadata.properties.Get(TableProperties::kWriteDataLocation),
                  test_case.path);
      }
    }
  }
}

TEST_F(LocationProviderTest, ObjectStorageLocationProvider) {
  std::ignore = properties_.Set(TableProperties::kObjectStoreEnabled, true);
  ICEBERG_UNWRAP_OR_FAIL(auto provider,
                         LocationProvider::Make(table_location_, properties_));

  auto location = provider->NewDataLocation("test.parquet");
  std::string relative_location = location;
  if (relative_location.starts_with(table_location_)) {
    relative_location = relative_location.substr(table_location_.size());
  }

  std::vector<std::string> parts = SplitString(relative_location, '/');
  ASSERT_EQ(7, parts.size());
  EXPECT_EQ("", parts[0]);
  EXPECT_EQ("data", parts[1]);
  for (int i = 2; i <= 5; i++) {
    EXPECT_FALSE(parts[i].empty());
  }
  EXPECT_EQ("test.parquet", parts[6]);
}

TEST_F(LocationProviderTest, ObjectStorageDataLocationContext) {
  std::ignore = properties_.Set(TableProperties::kObjectStoreEnabled, true);
  constexpr std::string_view table = "s3://bucket/db/table";
  constexpr std::string_view hash = "0110/1010/0011/11101000";
  const std::vector<std::pair<std::string, std::string>> cases = {
      {std::string(table), ""},
      {std::format("{}/data", table), ""},
      {std::format("{}-other", table), "/db/table"},
      {"s3://bucket/shared", "/db/table"},
      {"s3://other-bucket/db/table", "/db/table"},
  };
  for (const auto& [data_location, context] : cases) {
    for (std::string_view table_suffix : {"", "/"}) {
      for (std::string_view data_suffix : {"", "/"}) {
        const auto table_path = std::format("{}{}", table, table_suffix);
        const auto data_path = std::format("{}{}", data_location, data_suffix);
        SCOPED_TRACE(std::format("table={}, data={}", table_path, data_path));
        std::ignore = properties_.Set(TableProperties::kWriteDataLocation, data_path);
        ICEBERG_UNWRAP_OR_FAIL(auto provider,
                               LocationProvider::Make(table_path, properties_));
        EXPECT_EQ(std::format("{}/{}{}/test.parquet", data_location, hash, context),
                  provider->NewDataLocation("test.parquet"));
      }
    }
  }
}

TEST_F(LocationProviderTest, ObjectStorageSiblingDataLocationWithPartition) {
  const std::string table = "s3://bucket/db/table";
  const std::string data_location = "s3://bucket/db/table-other";
  std::ignore = properties_.Set(TableProperties::kObjectStoreEnabled, true)
                    .Set(TableProperties::kWriteDataLocation, data_location);
  ICEBERG_UNWRAP_OR_FAIL(
      auto spec, PartitionSpec::Make(PartitionSpec::kInitialSpecId,
                                     {PartitionField(1, 1, "p", Transform::Identity())},
                                     PartitionSpec::kInvalidPartitionFieldId + 1));
  PartitionValues partition({Literal::String("v")});

  ICEBERG_UNWRAP_OR_FAIL(auto provider, LocationProvider::Make(table, properties_));
  ICEBERG_UNWRAP_OR_FAIL(auto location,
                         provider->NewDataLocation(*spec, partition, "test.parquet"));
  EXPECT_THAT(location, testing::StartsWith(data_location + "/"));
  EXPECT_THAT(location, testing::EndsWith("/db/table/p=v/test.parquet"));

  std::ignore =
      properties_.Set(TableProperties::kWriteObjectStorePartitionedPaths, false);
  ICEBERG_UNWRAP_OR_FAIL(auto unpartitioned, LocationProvider::Make(table, properties_));
  ICEBERG_UNWRAP_OR_FAIL(
      auto no_partition_location,
      unpartitioned->NewDataLocation(*spec, partition, "test.parquet"));
  EXPECT_EQ(data_location + "/0110/1010/0011/11101000/db/table/test.parquet",
            no_partition_location);
}

TEST_F(LocationProviderTest, ObjectStorageWithPartition) {
  std::ignore = properties_.Set(TableProperties::kObjectStoreEnabled, true);
  ICEBERG_UNWRAP_OR_FAIL(auto provider,
                         LocationProvider::Make(table_location_, properties_));

  ICEBERG_UNWRAP_OR_FAIL(
      auto mock_spec,
      PartitionSpec::Make(PartitionSpec::kInitialSpecId,
                          {PartitionField(1, 1, "data#1", Transform::Identity())},
                          PartitionSpec::kInvalidPartitionFieldId + 1));
  PartitionValues mock_partition_data({Literal::String("val#1")});
  ICEBERG_UNWRAP_OR_FAIL(
      auto location,
      provider->NewDataLocation(*mock_spec, mock_partition_data, "test.parquet"));

  std::vector<std::string> parts = SplitString(location, '/');
  ASSERT_GT(parts.size(), 2);
  EXPECT_EQ("data%231=val%231", parts[parts.size() - 2]);
}

TEST_F(LocationProviderTest, ObjectStorageExcludePartitionInPath) {
  std::ignore = properties_.Set(TableProperties::kObjectStoreEnabled, true)
                    .Set(TableProperties::kWriteObjectStorePartitionedPaths, false);
  ICEBERG_UNWRAP_OR_FAIL(auto provider,
                         LocationProvider::Make(table_location_, properties_));

  auto location = provider->NewDataLocation("test.parquet");

  EXPECT_THAT(location, testing::HasSubstr(table_location_));
  EXPECT_THAT(location, testing::HasSubstr("/data/"));
  EXPECT_THAT(location, testing::HasSubstr("-test.parquet"));
}

TEST_F(LocationProviderTest, HashInjection) {
  std::ignore = properties_.Set(TableProperties::kObjectStoreEnabled, true);
  ICEBERG_UNWRAP_OR_FAIL(auto provider,
                         LocationProvider::Make(table_location_, properties_));

  auto location_a = provider->NewDataLocation("a");
  EXPECT_THAT(location_a, testing::EndsWith("/data/0101/0110/1001/10110010/a"));

  auto location_b = provider->NewDataLocation("b");
  EXPECT_THAT(location_b, testing::EndsWith("/data/1110/0111/1110/00000011/b"));

  auto location_c = provider->NewDataLocation("c");
  EXPECT_THAT(location_c, testing::EndsWith("/data/0010/1101/0110/01011111/c"));

  auto location_d = provider->NewDataLocation("d");
  EXPECT_THAT(location_d, testing::EndsWith("/data/1001/0001/0100/01110011/d"));

  auto location_file = provider->NewDataLocation("test.parquet");
  EXPECT_THAT(location_file,
              testing::EndsWith("/data/0110/1010/0011/11101000/test.parquet"));
}

}  // namespace iceberg
