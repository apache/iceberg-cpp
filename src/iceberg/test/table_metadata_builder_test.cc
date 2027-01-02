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

#include <algorithm>
#include <array>
#include <limits>
#include <memory>
#include <optional>
#include <ranges>
#include <string>
#include <utility>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include <nlohmann/json.hpp>

#include "iceberg/json_serde_internal.h"
#include "iceberg/partition_spec.h"
#include "iceberg/result.h"
#include "iceberg/schema.h"
#include "iceberg/snapshot.h"
#include "iceberg/sort_field.h"
#include "iceberg/sort_order.h"
#include "iceberg/table_metadata.h"
#include "iceberg/table_properties.h"
#include "iceberg/table_update.h"
#include "iceberg/test/matchers.h"
#include "iceberg/test/mock_io.h"
#include "iceberg/transform.h"
#include "iceberg/type.h"
#include "iceberg/util/timepoint.h"
#include "iceberg/util/uuid.h"

namespace iceberg {

namespace {

// Helper function to create a simple schema for testing
std::shared_ptr<Schema> CreateTestSchema() {
  auto field1 = SchemaField::MakeRequired(1, "id", int32());
  auto field2 = SchemaField::MakeRequired(2, "data", string());
  auto field3 = SchemaField::MakeRequired(3, "ts", timestamp());
  return std::make_shared<Schema>(std::vector<SchemaField>{field1, field2, field3}, 0);
}

// Helper function to create a simple schema with disordered field_ids
Result<std::unique_ptr<Schema>> CreateDisorderedSchema() {
  auto field1 = SchemaField::MakeRequired(2, "id", int32());
  auto field2 = SchemaField::MakeRequired(5, "part_col", string());
  auto field3 = SchemaField::MakeRequired(8, "sort_col", timestamp());

  return Schema::Make(std::vector<SchemaField>{field1, field2, field3},
                      /*schema_id=*/1,
                      /*identifier_field_ids=*/std::vector<int32_t>{2});
}

// Helper function to create base metadata for tests
std::unique_ptr<TableMetadata> CreateBaseMetadata(
    std::shared_ptr<PartitionSpec> spec = nullptr) {
  auto metadata = std::make_unique<TableMetadata>();
  metadata->format_version = 2;
  metadata->table_uuid = "test-uuid-1234";
  metadata->location = "s3://bucket/test";
  metadata->last_sequence_number = 0;
  metadata->last_updated_ms = TimePointMs{std::chrono::milliseconds(1000)};
  metadata->last_column_id = 3;
  metadata->current_schema_id = 0;
  metadata->schemas.push_back(CreateTestSchema());
  if (spec == nullptr) {
    metadata->partition_specs.push_back(PartitionSpec::Unpartitioned());
    metadata->default_spec_id = PartitionSpec::kInitialSpecId;
  } else {
    metadata->default_spec_id = spec->spec_id();
    metadata->partition_specs.push_back(std::move(spec));
  }
  metadata->last_partition_id = 0;
  metadata->current_snapshot_id = kInvalidSnapshotId;
  metadata->default_sort_order_id = SortOrder::kUnsortedOrderId;
  metadata->sort_orders.push_back(SortOrder::Unsorted());
  metadata->next_row_id = TableMetadata::kInitialRowId;
  return metadata;
}

std::shared_ptr<Snapshot> CreateRootManifestSnapshot() {
  return std::make_shared<Snapshot>(Snapshot{
      .snapshot_id = 1,
      .sequence_number = 1,
      .timestamp_ms = TimePointMsFromUnixMs(1000),
      .summary = {{"operation", "append"}},
      .schema_id = 0,
      .first_row_id = 0,
      .added_rows = 10,
      .root_manifest = "metadata/root.avro",
      .root_size_in_bytes = 4096,
  });
}

}  // namespace

TEST(TableMetadataTest, MetadataWritePathWithEmptyTableLocation) {
  auto metadata = CreateBaseMetadata();
  metadata->location.clear();
  testing::StrictMock<MockFileIO> io;

  EXPECT_CALL(io, WriteFile(testing::StartsWith("/metadata/"), testing::_))
      .Times(3)
      .WillRepeatedly(testing::Return(Status{}));
  for (int version : {1, 2, 3}) {
    SCOPED_TRACE(version);
    metadata->format_version = version;
    EXPECT_THAT(TableMetadataUtil::Write(io, nullptr, "", *metadata), IsOk());
  }

  // Preserve scheme-less metadata paths in earlier format versions.
  metadata->properties.Set(TableProperties::kWriteMetadataLocation,
                           std::string("/custom/metadata"));
  EXPECT_CALL(io, WriteFile(testing::StartsWith("/custom/metadata/"), testing::_))
      .Times(3)
      .WillRepeatedly(testing::Return(Status{}));
  for (int version : {1, 2, 3}) {
    SCOPED_TRACE(version);
    metadata->format_version = version;
    EXPECT_THAT(TableMetadataUtil::Write(io, nullptr, "", *metadata), IsOk());
  }

  metadata->format_version = 4;
  for (const auto* metadata_path : {"", "metadata", "/custom/metadata"}) {
    SCOPED_TRACE(metadata_path);
    metadata->properties.Set(TableProperties::kWriteMetadataLocation,
                             std::string(metadata_path));
    auto result = TableMetadataUtil::Write(io, nullptr, "", *metadata);
    EXPECT_THAT(result, IsError(ErrorKind::kInvalidArgument));
    EXPECT_THAT(result, HasErrorMessage("absolute URI in 'write.metadata.path'"));
  }

  for (const std::string metadata_path :
       {"file:///custom/metadata", "s3://bucket/metadata"}) {
    SCOPED_TRACE(metadata_path);
    metadata->properties.Set(TableProperties::kWriteMetadataLocation, metadata_path);
    EXPECT_CALL(io, WriteFile(testing::StartsWith(metadata_path + "/"), testing::_))
        .WillOnce(testing::Return(Status{}));
    ICEBERG_UNWRAP_OR_FAIL(auto path,
                           TableMetadataUtil::Write(io, nullptr, "", *metadata));
    EXPECT_THAT(path, testing::StartsWith(metadata_path + "/"));
  }
}

TEST(TableMetadataTest, MetadataWritePathWithTableLocation) {
  auto metadata = CreateBaseMetadata();
  metadata->location = "s3://bucket/db/table";
  testing::StrictMock<MockFileIO> io;

  struct PathCase {
    std::string path;
    std::string legacy_base;
    std::string v4_base;
  };
  const std::vector<PathCase> cases = {
      {.path = "",
       .legacy_base = "s3://bucket/db/table/metadata",
       .v4_base = "s3://bucket/db/table/metadata"},
      {.path = "custom/metadata",
       .legacy_base = "custom/metadata",
       .v4_base = "s3://bucket/db/table/custom/metadata"},
      {.path = "/custom/metadata",
       .legacy_base = "/custom/metadata",
       .v4_base = "s3://bucket/db/table//custom/metadata"},
      {.path = "s3://other/metadata",
       .legacy_base = "s3://other/metadata",
       .v4_base = "s3://other/metadata"},
      {.path = "file:///custom/metadata",
       .legacy_base = "file:///custom/metadata",
       .v4_base = "file:///custom/metadata"},
  };
  for (int version : {1, 2, 3, 4}) {
    SCOPED_TRACE(version);
    metadata->format_version = version;
    for (const auto& test_case : cases) {
      SCOPED_TRACE(test_case.path);
      metadata->properties.Set(TableProperties::kWriteMetadataLocation, test_case.path);
      const auto& expected_base =
          version == 4 ? test_case.v4_base : test_case.legacy_base;
      EXPECT_CALL(io, WriteFile(testing::StartsWith(expected_base + "/"), testing::_))
          .WillOnce(testing::Return(Status{}));
      ICEBERG_UNWRAP_OR_FAIL(auto path,
                             TableMetadataUtil::Write(io, nullptr, "", *metadata));
      EXPECT_THAT(path, testing::StartsWith(expected_base + "/"));
      EXPECT_EQ(metadata->properties.Get(TableProperties::kWriteMetadataLocation),
                test_case.path);
    }
  }
}

// test for TableMetadata
TEST(TableMetadataTest, Make) {
  ICEBERG_UNWRAP_OR_FAIL(auto Schema, CreateDisorderedSchema());
  ICEBERG_UNWRAP_OR_FAIL(
      auto spec, PartitionSpec::Make(1, std::vector<PartitionField>{PartitionField(
                                            5, 1, "part_name", Transform::Identity())}));
  ICEBERG_UNWRAP_OR_FAIL(
      auto order, SortOrder::Make(1, std::vector<SortField>{SortField(
                                         8, Transform::Identity(),
                                         SortDirection::kAscending, NullOrder::kLast)}));

  ICEBERG_UNWRAP_OR_FAIL(
      auto metadata, TableMetadata::Make(*Schema, *spec, *order, "s3://bucket/test", {}));
  EXPECT_EQ(metadata->format_version, TableMetadata::kDefaultTableFormatVersion);
  ICEBERG_UNWRAP_OR_FAIL(auto uuid, Uuid::FromString(metadata->table_uuid));
  EXPECT_EQ(uuid[6] >> 4, 7);
  // Check schema fields
  ASSERT_EQ(1, metadata->schemas.size());
  auto fields = metadata->schemas[0]->fields() | std::ranges::to<std::vector>();
  ASSERT_EQ(3, fields.size());
  EXPECT_EQ(1, fields[0].field_id());
  EXPECT_EQ("id", fields[0].name());
  EXPECT_EQ(2, fields[1].field_id());
  EXPECT_EQ("part_col", fields[1].name());
  EXPECT_EQ(3, fields[2].field_id());
  EXPECT_EQ("sort_col", fields[2].name());
  const auto& identifier_field_ids = metadata->schemas[0]->IdentifierFieldIds();
  ASSERT_EQ(1, identifier_field_ids.size());
  EXPECT_EQ(1, identifier_field_ids[0]);

  // Check partition spec
  ASSERT_EQ(1, metadata->partition_specs.size());
  EXPECT_EQ(PartitionSpec::kInitialSpecId, metadata->partition_specs[0]->spec_id());
  auto spec_fields =
      metadata->partition_specs[0]->fields() | std::ranges::to<std::vector>();
  ASSERT_EQ(1, spec_fields.size());
  EXPECT_EQ(PartitionSpec::kLegacyPartitionDataIdStart, spec_fields[0].field_id());
  EXPECT_EQ(2, spec_fields[0].source_id());
  EXPECT_EQ("part_name", spec_fields[0].name());

  // Check sort order
  ASSERT_EQ(1, metadata->sort_orders.size());
  EXPECT_EQ(SortOrder::kInitialSortOrderId, metadata->sort_orders[0]->order_id());
  auto order_fields = metadata->sort_orders[0]->fields() | std::ranges::to<std::vector>();
  ASSERT_EQ(1, order_fields.size());
  EXPECT_EQ(3, order_fields[0].source_id());
  EXPECT_EQ(SortDirection::kAscending, order_fields[0].direction());
  EXPECT_EQ(NullOrder::kLast, order_fields[0].null_order());
}

class TableMetadataFormatVersionTest : public ::testing::TestWithParam<int> {};

TEST_P(TableMetadataFormatVersionTest, MakeWithProperty) {
  auto schema = CreateTestSchema();
  auto spec = PartitionSpec::Unpartitioned();
  auto order = SortOrder::Unsorted();
  const int version = GetParam();
  const std::unordered_map<std::string, std::string> properties = {
      {"format-version", std::to_string(version)}, {"owner", "alice"}};
  ICEBERG_UNWRAP_OR_FAIL(
      auto metadata,
      TableMetadata::Make(*schema, *spec, *order, "s3://bucket/test", properties));
  EXPECT_EQ(metadata->format_version, version);
  EXPECT_THAT(metadata->properties.configs(),
              ::testing::UnorderedElementsAre(::testing::Pair("owner", "alice")));
  EXPECT_EQ(properties.at("format-version"), std::to_string(version));
  EXPECT_EQ(metadata->next_row_id, TableMetadata::kInitialRowId);
  EXPECT_TRUE(metadata->snapshots.empty());
  EXPECT_FALSE(metadata->table_uuid.empty());
}

INSTANTIATE_TEST_SUITE_P(SupportedVersions, TableMetadataFormatVersionTest,
                         ::testing::Values(1, 2, 3),
                         [](const ::testing::TestParamInfo<int>& info) {
                           return "V" + std::to_string(info.param);
                         });

class TableMetadataInvalidFormatVersionTest : public ::testing::TestWithParam<int> {};

TEST_P(TableMetadataInvalidFormatVersionTest, MakeRejectsProperty) {
  auto schema = CreateTestSchema();
  auto spec = PartitionSpec::Unpartitioned();
  auto order = SortOrder::Unsorted();
  EXPECT_THAT(TableMetadata::Make(*schema, *spec, *order, "s3://bucket/test",
                                  {{"format-version", std::to_string(GetParam())}}),
              IsError(ErrorKind::kInvalidArgument));
}

INSTANTIATE_TEST_SUITE_P(UnsupportedVersions, TableMetadataInvalidFormatVersionTest,
                         ::testing::Values(0, -1, 4, 257));

struct InvalidFormatVersionString {
  std::string name;
  std::string value;
};

class TableMetadataInvalidFormatVersionStringTest
    : public ::testing::TestWithParam<InvalidFormatVersionString> {};

TEST_P(TableMetadataInvalidFormatVersionStringTest, MakeRejectsProperty) {
  auto schema = CreateTestSchema();
  auto spec = PartitionSpec::Unpartitioned();
  auto order = SortOrder::Unsorted();
  auto result = TableMetadata::Make(*schema, *spec, *order, "s3://bucket/test",
                                    {{"format-version", GetParam().value}});
  EXPECT_THAT(result, IsError(ErrorKind::kInvalidArgument));
  EXPECT_THAT(result, HasErrorMessage("Invalid format-version property"));
}

INSTANTIATE_TEST_SUITE_P(
    InvalidStrings, TableMetadataInvalidFormatVersionStringTest,
    ::testing::Values(InvalidFormatVersionString{"Empty", ""},
                      InvalidFormatVersionString{"NonNumeric", "abc"},
                      InvalidFormatVersionString{"TrailingCharacters", "2x"},
                      InvalidFormatVersionString{"Fractional", "1.5"},
                      InvalidFormatVersionString{"Overflow", "2147483648"},
                      InvalidFormatVersionString{"LeadingPlus", "+2"},
                      InvalidFormatVersionString{"LeadingWhitespace", " 2"},
                      InvalidFormatVersionString{"TrailingWhitespace", "2 "}),
    [](const ::testing::TestParamInfo<InvalidFormatVersionString>& info) {
      return info.param.name;
    });

class TableMetadataReservedPropertyTest : public ::testing::TestWithParam<std::string> {};

TEST_P(TableMetadataReservedPropertyTest, MakeWithProperty) {
  auto schema = CreateTestSchema();
  auto spec = PartitionSpec::Unpartitioned();
  auto order = SortOrder::Unsorted();
  auto result = TableMetadata::Make(*schema, *spec, *order, "s3://bucket/test",
                                    {{GetParam(), "1"}});
  if (GetParam() == TableProperties::kFormatVersion.key()) {
    ASSERT_THAT(result, IsOk());
    EXPECT_EQ(result.value()->format_version, 1);
    EXPECT_TRUE(result.value()->properties.configs().empty());
  } else {
    EXPECT_THAT(result, IsError(ErrorKind::kInvalidArgument));
  }
}

INSTANTIATE_TEST_SUITE_P(ReservedProperties, TableMetadataReservedPropertyTest,
                         ::testing::ValuesIn(TableProperties::reserved_properties()),
                         [](const ::testing::TestParamInfo<std::string>& info) {
                           auto name = info.param;
                           std::ranges::replace(name, '-', '_');
                           return name;
                         });

TEST(TableMetadataTest, MakeValidatesSchemaUsingRequestedFormatVersion) {
  Schema schema({SchemaField::MakeRequired(1, "ts", timestamp_ns())});
  auto spec = PartitionSpec::Unpartitioned();
  auto order = SortOrder::Unsorted();
  auto result = TableMetadata::Make(schema, *spec, *order, "s3://bucket/test",
                                    {{"format-version", "2"}});
  EXPECT_THAT(result, IsError(ErrorKind::kValidationFailed));
  EXPECT_THAT(result, HasErrorMessage("timestamp_ns is not supported until v3"));
  EXPECT_THAT(TableMetadata::Make(schema, *spec, *order, "s3://bucket/test",
                                  {{"format-version", "3"}}),
              IsOk());
}

TEST(TableMetadataTest, MakeWithInvalidPartitionSpec) {
  ICEBERG_UNWRAP_OR_FAIL(auto schema, CreateDisorderedSchema());
  ICEBERG_UNWRAP_OR_FAIL(
      auto spec, PartitionSpec::Make(1, std::vector<PartitionField>{PartitionField(
                                            6, 1, "part_name", Transform::Identity())}));
  ICEBERG_UNWRAP_OR_FAIL(
      auto order, SortOrder::Make(1, std::vector<SortField>{SortField(
                                         8, Transform::Identity(),
                                         SortDirection::kAscending, NullOrder::kLast)}));

  auto res = TableMetadata::Make(*schema, *spec, *order, "s3://bucket/test", {});
  EXPECT_THAT(res, IsError(ErrorKind::kInvalidSchema));
  EXPECT_THAT(res, HasErrorMessage("Cannot find source partition field"));
}

TEST(TableMetadataTest, MakeWithInvalidSortOrder) {
  ICEBERG_UNWRAP_OR_FAIL(auto schema, CreateDisorderedSchema());
  ICEBERG_UNWRAP_OR_FAIL(
      auto spec, PartitionSpec::Make(1, std::vector<PartitionField>{PartitionField(
                                            5, 1, "part_name", Transform::Identity())}));
  ICEBERG_UNWRAP_OR_FAIL(
      auto order, SortOrder::Make(1, std::vector<SortField>{SortField(
                                         9, Transform::Identity(),
                                         SortDirection::kAscending, NullOrder::kLast)}));

  auto res = TableMetadata::Make(*schema, *spec, *order, "s3://bucket/test", {});
  EXPECT_THAT(res, IsError(ErrorKind::kInvalidSchema));
  EXPECT_THAT(res, HasErrorMessage("Cannot find source sort field"));
}

TEST(TableMetadataTest, InvalidProperties) {
  auto spec = PartitionSpec::Unpartitioned();
  auto order = SortOrder::Unsorted();

  {
    // Invalid metrics config
    ICEBERG_UNWRAP_OR_FAIL(auto schema, CreateDisorderedSchema());
    std::unordered_map<std::string, std::string> invlaid_metric_config = {
        {std::string(TableProperties::kMetricModeColumnConfPrefix) + "unknown_col",
         "value"}};

    auto res = TableMetadata::Make(*schema, *spec, *order, "s3://bucket/test",
                                   invlaid_metric_config);
    EXPECT_THAT(res, IsError(ErrorKind::kValidationFailed));
    EXPECT_THAT(res, HasErrorMessage("Invalid metrics config"));
  }

  {
    // Commit properties must contain a complete, non-negative integer.
    ICEBERG_UNWRAP_OR_FAIL(auto schema, CreateDisorderedSchema());
    const auto& key = TableProperties::kCommitNumRetries.key();
    for (const auto* value : {"-1", "4x", "1.5"}) {
      SCOPED_TRACE(value);
      auto res =
          TableMetadata::Make(*schema, *spec, *order, "s3://bucket/test", {{key, value}});
      EXPECT_THAT(res, IsError(ErrorKind::kValidationFailed));
      EXPECT_THAT(res, HasErrorMessage(key));
      EXPECT_THAT(res, ::testing::Not(HasErrorMessage(value)));
    }
  }
}

// test construction of TableMetadataBuilder
TEST(TableMetadataBuilderTest, BuildFromEmpty) {
  auto builder = TableMetadataBuilder::BuildFromEmpty(2);
  ASSERT_NE(builder, nullptr);

  auto schema = CreateTestSchema();
  builder->SetCurrentSchema(schema, schema->HighestFieldId().value());
  builder->SetDefaultSortOrder(SortOrder::Unsorted());
  builder->SetDefaultPartitionSpec(PartitionSpec::Unpartitioned());
  builder->AssignUUID("new-uuid-5678");

  ICEBERG_UNWRAP_OR_FAIL(auto metadata, builder->Build());
  ASSERT_NE(metadata, nullptr);

  EXPECT_EQ(metadata->format_version, 2);
  EXPECT_EQ(metadata->last_sequence_number, TableMetadata::kInitialSequenceNumber);
  EXPECT_EQ(metadata->default_spec_id, PartitionSpec::kInitialSpecId);
  EXPECT_EQ(metadata->default_sort_order_id, SortOrder::kUnsortedOrderId);
  EXPECT_EQ(metadata->current_snapshot_id, kInvalidSnapshotId);
  EXPECT_TRUE(metadata->metadata_log.empty());
}

TEST(TableMetadataBuilderTest, BuildFromExisting) {
  auto base = CreateBaseMetadata();
  std::string base_metadata_location = "s3://bucket/test/00010-xxx.metadata.json";
  auto builder = TableMetadataBuilder::BuildFrom(base.get());
  builder->SetPreviousMetadataLocation(base_metadata_location);
  ASSERT_NE(builder, nullptr);

  ICEBERG_UNWRAP_OR_FAIL(auto metadata, builder->Build());
  ASSERT_NE(metadata, nullptr);

  EXPECT_EQ(metadata->format_version, 2);
  EXPECT_EQ(metadata->table_uuid, "test-uuid-1234");
  EXPECT_EQ(metadata->location, "s3://bucket/test");
  ASSERT_EQ(1, metadata->metadata_log.size());
  EXPECT_EQ(base_metadata_location, metadata->metadata_log[0].metadata_file);
  EXPECT_EQ(base->last_updated_ms, metadata->metadata_log[0].timestamp_ms);
}

TEST(TableMetadataBuilderTest, BuildupMetadataLog) {
  auto base = CreateBaseMetadata();
  std::string base_metadata_location = "s3://bucket/test/00010-xxx.metadata.json";
  base->metadata_log = {
      {.timestamp_ms = TimePointMs{std::chrono::milliseconds(100)},
       .metadata_file = "s3://bucket/test/00000-aaa.metadata.json"},
      {.timestamp_ms = TimePointMs{std::chrono::milliseconds(200)},
       .metadata_file = "s3://bucket/test/00001-bbb.metadata.json"},
  };

  {
    // Base metadata_log size less than max size
    base->properties.Set(TableProperties::kMetadataPreviousVersionsMax, 3);
    auto builder = TableMetadataBuilder::BuildFrom(base.get());
    builder->SetPreviousMetadataLocation(base_metadata_location);
    ASSERT_NE(builder, nullptr);
    ICEBERG_UNWRAP_OR_FAIL(auto metadata, builder->Build());
    EXPECT_EQ(3, metadata->metadata_log.size());
    EXPECT_EQ(base->metadata_log[0].metadata_file,
              metadata->metadata_log[0].metadata_file);
    EXPECT_EQ(base->metadata_log[1].metadata_file,
              metadata->metadata_log[1].metadata_file);
    EXPECT_EQ(base->last_updated_ms, metadata->metadata_log[2].timestamp_ms);
    EXPECT_EQ(base_metadata_location, metadata->metadata_log[2].metadata_file);
  }

  {
    // Base metadata_log size greater than max size
    base->properties.Set(TableProperties::kMetadataPreviousVersionsMax, 2);
    auto builder = TableMetadataBuilder::BuildFrom(base.get());
    builder->SetPreviousMetadataLocation(base_metadata_location);
    ASSERT_NE(builder, nullptr);
    ICEBERG_UNWRAP_OR_FAIL(auto metadata, builder->Build());
    EXPECT_EQ(2, metadata->metadata_log.size());
    EXPECT_EQ(base->metadata_log[1].metadata_file,
              metadata->metadata_log[0].metadata_file);
    EXPECT_EQ(base->last_updated_ms, metadata->metadata_log[1].timestamp_ms);
    EXPECT_EQ(base_metadata_location, metadata->metadata_log[1].metadata_file);
  }
}

// Test AssignUUID
TEST(TableMetadataBuilderTest, AssignUUID) {
  // Assign UUID for new table
  auto builder = TableMetadataBuilder::BuildFromEmpty(2);
  auto schema = CreateTestSchema();
  builder->SetCurrentSchema(schema, schema->HighestFieldId().value());
  builder->SetDefaultSortOrder(SortOrder::Unsorted());
  builder->SetDefaultPartitionSpec(PartitionSpec::Unpartitioned());
  builder->AssignUUID("new-uuid-5678");
  ICEBERG_UNWRAP_OR_FAIL(auto metadata, builder->Build());
  EXPECT_EQ(metadata->table_uuid, "new-uuid-5678");

  // Update existing table's UUID
  auto base = CreateBaseMetadata();
  builder = TableMetadataBuilder::BuildFrom(base.get());
  builder->AssignUUID("updated-uuid-9999");
  ICEBERG_UNWRAP_OR_FAIL(metadata, builder->Build());
  EXPECT_EQ(metadata->table_uuid, "updated-uuid-9999");

  // Empty UUID should fail
  builder = TableMetadataBuilder::BuildFromEmpty(2);
  builder->AssignUUID("");
  ASSERT_THAT(builder->Build(), HasErrorMessage("Cannot assign empty UUID"));

  // Assign same UUID (no-op)
  base = CreateBaseMetadata();
  builder = TableMetadataBuilder::BuildFrom(base.get());
  builder->AssignUUID("test-uuid-1234");
  ICEBERG_UNWRAP_OR_FAIL(metadata, builder->Build());
  EXPECT_EQ(metadata->table_uuid, "test-uuid-1234");

  // Auto-generate UUID
  builder = TableMetadataBuilder::BuildFromEmpty(2);
  builder->SetCurrentSchema(schema, schema->HighestFieldId().value());
  builder->SetDefaultSortOrder(SortOrder::Unsorted());
  builder->SetDefaultPartitionSpec(PartitionSpec::Unpartitioned());
  builder->AssignUUID();
  ICEBERG_UNWRAP_OR_FAIL(metadata, builder->Build());
  EXPECT_FALSE(metadata->table_uuid.empty());

  // Case insensitive comparison
  base = CreateBaseMetadata();
  base->table_uuid = "TEST-UUID-ABCD";
  builder = TableMetadataBuilder::BuildFrom(base.get());
  builder->AssignUUID("test-uuid-abcd");  // Different case - should be no-op
  ICEBERG_UNWRAP_OR_FAIL(metadata, builder->Build());
  EXPECT_EQ(metadata->table_uuid, "TEST-UUID-ABCD");  // Original case preserved
}

TEST(TableMetadataBuilderTest, SetProperties) {
  auto base = CreateBaseMetadata();
  auto builder = TableMetadataBuilder::BuildFrom(base.get());
  builder->SetProperties({{"key1", "value1"}, {"key2", "value2"}});

  ICEBERG_UNWRAP_OR_FAIL(auto metadata, builder->Build());
  EXPECT_EQ(metadata->properties.configs().size(), 2);
  EXPECT_EQ(metadata->properties.configs().at("key1"), "value1");
  EXPECT_EQ(metadata->properties.configs().at("key2"), "value2");

  // Update existing property and add new one
  builder = TableMetadataBuilder::BuildFrom(base.get());
  builder->SetProperties({{"key1", "value1"}});
  builder->SetProperties({{"key1", "new_value1"}, {"key3", "value3"}});

  ICEBERG_UNWRAP_OR_FAIL(metadata, builder->Build());
  EXPECT_EQ(metadata->properties.configs().size(), 2);
  EXPECT_EQ(metadata->properties.configs().at("key1"), "new_value1");
  EXPECT_EQ(metadata->properties.configs().at("key3"), "value3");
}

TEST(TableMetadataBuilderTest, RemoveProperties) {
  auto base = CreateBaseMetadata();
  auto builder = TableMetadataBuilder::BuildFrom(base.get());
  builder->SetProperties({{"key1", "value1"}, {"key2", "value2"}, {"key3", "value3"}});
  builder->RemoveProperties({"key2", "key4"});  // key4 does not exist

  ICEBERG_UNWRAP_OR_FAIL(auto metadata, builder->Build());
  EXPECT_EQ(metadata->properties.configs().size(), 2);
  EXPECT_EQ(metadata->properties.configs().at("key1"), "value1");
  EXPECT_EQ(metadata->properties.configs().at("key3"), "value3");
}

TEST(TableMetadataBuilderTest, NewTableEncryptionPropertiesRequireV3) {
  auto schema = CreateTestSchema();
  auto make_builder = [&](int8_t format_version) {
    auto builder = TableMetadataBuilder::BuildFromEmpty(format_version);
    builder->SetCurrentSchema(schema, schema->HighestFieldId().value());
    builder->SetDefaultSortOrder(SortOrder::Unsorted());
    builder->SetDefaultPartitionSpec(PartitionSpec::Unpartitioned());
    builder->AssignUUID("new-uuid-5678");
    return builder;
  };

  auto builder = make_builder(2);
  builder->SetProperties({{"encryption.key-id", "keyA"}});
  EXPECT_THAT(builder->Build(), IsError(ErrorKind::kValidationFailed));
  EXPECT_THAT(builder->Build(),
              HasErrorMessage("Invalid properties for v2: [\"encryption.key-id\"]"));

  builder = make_builder(2);
  builder->SetProperties({{"encryption.data-key-length", "16"}});
  EXPECT_THAT(builder->Build(), HasErrorMessage("Invalid properties for v2: "
                                                "[\"encryption.data-key-length\"]"));

  builder = make_builder(3);
  builder->SetProperties(
      {{"encryption.key-id", "keyA"}, {"encryption.data-key-length", "16"}});
  EXPECT_THAT(builder->Build(), IsOk());
}

TEST(TableMetadataBuilderTest, ExistingTableCanSetEncryptionProperties) {
  // Only new tables are checked, so commits to existing tables with these properties
  // keep working.
  auto base = CreateBaseMetadata();
  auto builder = TableMetadataBuilder::BuildFrom(base.get());
  builder->SetProperties({{"encryption.key-id", "keyA"}});
  EXPECT_THAT(builder->Build(), IsOk());
}

TEST(TableMetadataBuilderTest, EncryptionKeyIdCannotChange) {
  auto base = CreateBaseMetadata();
  base->format_version = 3;
  base->properties = TableProperties::FromMap({{"encryption.key-id", "keyA"}});

  auto builder = TableMetadataBuilder::BuildFrom(base.get());
  builder->SetProperties({{"encryption.key-id", "keyB"}});
  EXPECT_THAT(builder->Build(), IsError(ErrorKind::kValidationFailed));
  EXPECT_THAT(builder->Build(),
              HasErrorMessage("Cannot modify key ID of an encrypted table"));

  builder = TableMetadataBuilder::BuildFrom(base.get());
  builder->RemoveProperties({"encryption.key-id"});
  EXPECT_THAT(builder->Build(),
              HasErrorMessage("Cannot remove key ID from an encrypted table"));

  builder = TableMetadataBuilder::BuildFrom(base.get());
  builder->SetProperties({{"encryption.key-id", "keyA"}, {"other", "value"}});
  EXPECT_THAT(builder->Build(), IsOk());
}

TEST(TableMetadataBuilderTest, AddAndRemoveEncryptionKey) {
  auto base = CreateBaseMetadata();
  EncryptedKey key{
      .key_id = "key-1",
      .encrypted_key_metadata = "secret-key-metadata",
      .encrypted_by_id = "kek-1",
      .properties = {{"scope", "table"}},
  };

  auto builder = TableMetadataBuilder::BuildFrom(base.get());
  builder->AddEncryptionKey(key);
  builder->AddEncryptionKey(key);

  ICEBERG_UNWRAP_OR_FAIL(auto metadata, builder->Build());
  ASSERT_EQ(metadata->encryption_keys.size(), 1);
  EXPECT_EQ(metadata->encryption_keys[0], key);
  ASSERT_EQ(builder->changes().size(), 1);
  EXPECT_EQ(builder->changes()[0]->kind(), TableUpdate::Kind::kAddEncryptionKey);

  builder = TableMetadataBuilder::BuildFrom(metadata.get());
  builder->RemoveEncryptionKey("missing-key");
  ICEBERG_UNWRAP_OR_FAIL(auto unchanged, builder->Build());
  ASSERT_EQ(unchanged->encryption_keys.size(), 1);
  EXPECT_EQ(unchanged->encryption_keys[0], key);
  EXPECT_TRUE(builder->changes().empty());

  builder = TableMetadataBuilder::BuildFrom(metadata.get());
  builder->RemoveEncryptionKey("key-1");
  ICEBERG_UNWRAP_OR_FAIL(auto removed, builder->Build());
  EXPECT_TRUE(removed->encryption_keys.empty());
  ASSERT_EQ(builder->changes().size(), 1);
  EXPECT_EQ(builder->changes()[0]->kind(), TableUpdate::Kind::kRemoveEncryptionKey);
}

TEST(TableMetadataBuilderTest, UpgradeFormatVersion) {
  auto builder = TableMetadataBuilder::BuildFromEmpty(1);
  auto schema = CreateTestSchema();
  builder->SetCurrentSchema(schema, schema->HighestFieldId().value());
  builder->SetDefaultSortOrder(SortOrder::Unsorted());
  builder->SetDefaultPartitionSpec(PartitionSpec::Unpartitioned());
  ICEBERG_UNWRAP_OR_FAIL(auto original, builder->Build());
  ASSERT_TRUE(original->table_uuid.empty());

  builder = TableMetadataBuilder::BuildFrom(original.get());
  builder->UpgradeFormatVersion(2);

  const auto uuid = builder->current().table_uuid;
  ICEBERG_UNWRAP_OR_FAIL(auto parsed_uuid, Uuid::FromString(uuid));
  EXPECT_EQ(parsed_uuid[6] >> 4, 7);
  ASSERT_EQ(builder->changes().size(), 2);
  EXPECT_EQ(*builder->changes()[0], table::AssignUUID(uuid));
  EXPECT_EQ(*builder->changes()[1], table::UpgradeFormatVersion(2));

  ICEBERG_UNWRAP_OR_FAIL(auto metadata, builder->Build());
  EXPECT_EQ(metadata->format_version, 2);
  EXPECT_EQ(metadata->table_uuid, uuid);

  original->table_uuid = Uuid::GenerateV4().ToString();
  builder = TableMetadataBuilder::BuildFrom(original.get());
  builder->UpgradeFormatVersion(2);
  EXPECT_EQ(builder->current().table_uuid, original->table_uuid);
  ASSERT_EQ(builder->changes().size(), 1);
  EXPECT_EQ(*builder->changes()[0], table::UpgradeFormatVersion(2));

  // Unsupported format version should fail
  builder = TableMetadataBuilder::BuildFromEmpty(3);
  builder->UpgradeFormatVersion(4);
  EXPECT_THAT(builder->Build(),
              HasErrorMessage("Cannot upgrade table to unsupported format version"));

  // Downgrade should fail
  builder = TableMetadataBuilder::BuildFromEmpty(2);
  builder->UpgradeFormatVersion(1);
  EXPECT_THAT(builder->Build(), HasErrorMessage("Cannot downgrade"));
}

TEST(TableMetadataBuilderTest, UpgradeFormatVersionRejectsUnsupportedVersions) {
  auto base = CreateBaseMetadata();
  for (int8_t version : std::vector<int8_t>{
           0, -1, std::numeric_limits<int8_t>::min(), std::numeric_limits<int8_t>::max(),
           static_cast<int8_t>(TableMetadata::kSupportedTableFormatVersion + 1)}) {
    SCOPED_TRACE(version);
    auto empty_builder = TableMetadataBuilder::BuildFromEmpty(version);
    auto empty_result = empty_builder->Build();
    EXPECT_THAT(empty_result, IsError(ErrorKind::kInvalidArgument));
    EXPECT_THAT(empty_result, HasErrorMessage("Unsupported table format version: " +
                                              std::to_string(version)));

    auto builder = TableMetadataBuilder::BuildFrom(base.get());
    builder->UpgradeFormatVersion(version);
    auto result = builder->Build();
    EXPECT_THAT(result, IsError(ErrorKind::kValidationFailed));
    EXPECT_THAT(result,
                HasErrorMessage("Cannot upgrade table to unsupported format version: v" +
                                std::to_string(version)));
    EXPECT_TRUE(builder->changes().empty());

    table::UpgradeFormatVersion update(version);
    auto cloned = update.Clone();
    EXPECT_EQ(*cloned, update);
    const std::array<const TableUpdate*, 2> updates{&update, cloned.get()};
    for (const auto* candidate : updates) {
      auto update_builder = TableMetadataBuilder::BuildFrom(base.get());
      candidate->ApplyTo(*update_builder);
      auto update_result = update_builder->Build();
      EXPECT_THAT(update_result, IsError(ErrorKind::kValidationFailed));
      EXPECT_THAT(
          update_result,
          HasErrorMessage("Cannot upgrade table to unsupported format version: v" +
                          std::to_string(version)));
      EXPECT_TRUE(update_builder->changes().empty());
    }
  }
}

TEST(TableMetadataBuilderTest, AddLegacySnapshotsBeforeV4) {
  for (int8_t version : {1, 2, 3}) {
    SCOPED_TRACE(version);
    auto metadata = CreateBaseMetadata();
    metadata->format_version = version;
    auto snapshot = CreateRootManifestSnapshot();
    if (version == 1) {
      snapshot->sequence_number = TableMetadata::kInitialSequenceNumber;
    }
    snapshot->root_manifest.reset();
    snapshot->root_size_in_bytes.reset();
    snapshot->manifest_list.clear();
    auto builder = TableMetadataBuilder::BuildFrom(metadata.get());
    builder->AddSnapshot(snapshot);
    ICEBERG_UNWRAP_OR_FAIL(auto updated, builder->Build());
    EXPECT_THAT(ToJson(*updated), IsOk());
  }
}

TEST(TableMetadataBuilderTest, V4SnapshotsRequireRootManifests) {
  auto base = CreateBaseMetadata();
  base->format_version = 4;
  base->snapshots.push_back(CreateRootManifestSnapshot());
  base->last_sequence_number = 1;
  base->next_row_id = 10;
  auto child = CreateRootManifestSnapshot();
  child->snapshot_id = 2;
  child->parent_snapshot_id = 1;
  child->sequence_number = 2;
  child->first_row_id = 10;
  child->timestamp_ms = TimePointMsFromUnixMs(1001);
  child->root_manifest.reset();
  child->root_size_in_bytes.reset();
  child->manifest_list = "legacy.avro";
  auto builder = TableMetadataBuilder::BuildFrom(base.get());
  builder->AddSnapshot(std::move(child));
  EXPECT_THAT(builder->CheckErrors(),
              HasErrorMessage("New v" + std::to_string(base->format_version) +
                              " snapshots require root-manifest"));
}

TEST(TableMetadataBuilderTest,
     V4StaleSequenceIsRetryableBeforeParentTimestampValidation) {
  auto base = CreateBaseMetadata();
  base->format_version = 4;
  base->snapshots.push_back(CreateRootManifestSnapshot());
  base->last_sequence_number = 1;
  base->next_row_id = 10;
  // A stale sequence must take retry precedence over an invalid parent timestamp.
  for (int64_t timestamp : {999, 1000, 1001}) {
    for (int64_t sequence : {1, 2}) {
      SCOPED_TRACE(timestamp);
      SCOPED_TRACE(sequence);
      auto child = CreateRootManifestSnapshot();
      child->snapshot_id = 2;
      child->parent_snapshot_id = 1;
      child->first_row_id = 10;
      child->sequence_number = sequence;
      child->timestamp_ms = TimePointMsFromUnixMs(timestamp);
      auto builder = TableMetadataBuilder::BuildFrom(base.get());
      builder->AddSnapshot(std::move(child));
      auto result = builder->CheckErrors();
      if (sequence == 2 && timestamp > 1000) {
        ASSERT_THAT(result, IsOk());
        EXPECT_EQ(builder->current().next_row_id, 20);
      } else {
        EXPECT_THAT(result, IsError(sequence == 1 ? ErrorKind::kRetryableValidationFailed
                                                  : ErrorKind::kValidationFailed));
        EXPECT_THAT(result,
                    HasErrorMessage(sequence == 1 ? "sequence number" : "timestamp"));
        EXPECT_TRUE(builder->changes().empty());
      }
    }
  }
}

struct RootSnapshotCase {
  const char* name;
  int64_t next_row_id;
  int64_t last_sequence_number;
  int64_t first_row_id;
  int64_t added_rows;
  int64_t sequence_number;
  std::optional<ErrorKind> expected_error;
};

class RootSnapshotBuilderTest : public ::testing::TestWithParam<RootSnapshotCase> {};

TEST_P(RootSnapshotBuilderTest, ValidatesBeforeMutatingMetadata) {
  const auto& param = GetParam();
  auto base = CreateBaseMetadata();
  base->format_version = 4;
  base->next_row_id = param.next_row_id;
  base->last_sequence_number = param.last_sequence_number;
  auto snapshot = CreateRootManifestSnapshot();
  snapshot->first_row_id = param.first_row_id;
  snapshot->added_rows = param.added_rows;
  snapshot->sequence_number = param.sequence_number;
  auto builder = TableMetadataBuilder::BuildFrom(base.get());
  const auto metadata_before = builder->current();
  builder->AddSnapshot(std::move(snapshot));
  auto status = builder->CheckErrors();
  if (param.expected_error.has_value()) {
    EXPECT_THAT(status, IsError(*param.expected_error));
    EXPECT_EQ(builder->current(), metadata_before);
    EXPECT_TRUE(builder->changes().empty());
  } else {
    ASSERT_THAT(status, IsOk());
    EXPECT_EQ(builder->current().next_row_id, param.next_row_id + param.added_rows);
    EXPECT_EQ(builder->current().last_sequence_number, param.sequence_number);
  }
}

constexpr auto kMaxRowId = std::numeric_limits<int64_t>::max();

INSTANTIATE_TEST_SUITE_P(
    V4, RootSnapshotBuilderTest,
    ::testing::Values(RootSnapshotCase{"BehindNextRowId", 100, 0, 99, 10, 1,
                                       ErrorKind::kRetryableValidationFailed},
                      RootSnapshotCase{"AtNextRowId", 100, 0, 100, 10, 1, std::nullopt},
                      RootSnapshotCase{"AheadOfNextRowId", 100, 0, 200, 10, 1,
                                       ErrorKind::kRetryableValidationFailed},
                      RootSnapshotCase{"AtMaxRowId", kMaxRowId - 5, 0, kMaxRowId - 5, 5,
                                       1, std::nullopt},
                      RootSnapshotCase{"RowIdOverflow", kMaxRowId - 5, 0, kMaxRowId - 5,
                                       6, 1, ErrorKind::kValidationFailed},
                      RootSnapshotCase{"OlderSequence", 0, 5, 0, 10, 4,
                                       ErrorKind::kRetryableValidationFailed},
                      RootSnapshotCase{"SameSequence", 0, 5, 0, 10, 5,
                                       ErrorKind::kRetryableValidationFailed},
                      RootSnapshotCase{"NewerSequence", 0, 5, 0, 10, 6, std::nullopt}),
    [](const ::testing::TestParamInfo<RootSnapshotCase>& info) {
      return info.param.name;
    });

TEST(TableMetadataBuilderTest, V4RejectsIdentifierFieldsWithoutMigration) {
  for (bool historical_schema : {false, true}) {
    SCOPED_TRACE(historical_schema);
    auto metadata = CreateBaseMetadata();
    metadata->format_version = 4;
    ICEBERG_UNWRAP_OR_FAIL(
        auto schema, Schema::Make({SchemaField::MakeRequired(1, "id", int64())},
                                  historical_schema ? 1 : 0, std::vector<int32_t>{1}));
    if (historical_schema) {
      metadata->schemas.push_back(std::move(schema));
    } else {
      metadata->schemas[0] = std::move(schema);
    }
    EXPECT_THAT(metadata->Validate(), IsError(ErrorKind::kNotSupported));
    EXPECT_EQ(metadata->schemas.back()->IdentifierFieldIds(), std::vector<int32_t>{1});
  }
}

TEST(TableMetadataBuilderTest, V4RejectsRelativeLocation) {
  auto metadata = CreateBaseMetadata();
  metadata->format_version = 4;
  auto builder = TableMetadataBuilder::BuildFrom(metadata.get());
  builder->SetLocation("relative/table");
  EXPECT_THAT(builder->current().Validate(),
              HasErrorMessage("location must be absolute"));
}

TEST(TableMetadataBuilderTest, V4OptionalLocation) {
  auto metadata = CreateBaseMetadata();
  metadata->format_version = 4;
  metadata->location.clear();
  auto builder = TableMetadataBuilder::BuildFrom(metadata.get());
  EXPECT_TRUE(builder->current().location.empty());
  EXPECT_THAT(builder->current().Validate(), IsOk());
  builder->SetLocation("s3://catalog/table");
  EXPECT_EQ(builder->current().location, "s3://catalog/table");
  EXPECT_THAT(builder->current().Validate(), IsOk());
}

// Test AddSortOrder
TEST(TableMetadataBuilderTest, AddSortOrderBasic) {
  auto base = CreateBaseMetadata();
  auto builder = TableMetadataBuilder::BuildFrom(base.get());
  auto schema = CreateTestSchema();

  // 1. Add unsorted - should reuse existing unsorted order
  builder->AddSortOrder(SortOrder::Unsorted());
  ICEBERG_UNWRAP_OR_FAIL(auto metadata, builder->Build());
  ASSERT_EQ(metadata->sort_orders.size(), 1);
  EXPECT_TRUE(metadata->sort_orders[0]->is_unsorted());

  // 2. Add basic sort order
  builder = TableMetadataBuilder::BuildFrom(base.get());
  SortField field1(1, Transform::Identity(), SortDirection::kAscending,
                   NullOrder::kFirst);
  ICEBERG_UNWRAP_OR_FAIL(auto order1,
                         SortOrder::Make(*schema, 1, std::vector<SortField>{field1}));
  builder->AddSortOrder(std::move(order1));
  ICEBERG_UNWRAP_OR_FAIL(metadata, builder->Build());
  ASSERT_EQ(metadata->sort_orders.size(), 2);
  EXPECT_EQ(metadata->sort_orders[1]->order_id(), 1);

  // 3. Add duplicate - should be idempotent
  builder = TableMetadataBuilder::BuildFrom(base.get());
  ICEBERG_UNWRAP_OR_FAIL(auto order2,
                         SortOrder::Make(*schema, 1, std::vector<SortField>{field1}));
  ICEBERG_UNWRAP_OR_FAIL(auto order3,
                         SortOrder::Make(*schema, 1, std::vector<SortField>{field1}));
  builder->AddSortOrder(std::move(order2));
  builder->AddSortOrder(std::move(order3));  // Duplicate
  ICEBERG_UNWRAP_OR_FAIL(metadata, builder->Build());
  ASSERT_EQ(metadata->sort_orders.size(), 2);  // Only one added

  // 4. Add multiple different orders + verify ID reassignment
  builder = TableMetadataBuilder::BuildFrom(base.get());
  SortField field2(2, Transform::Identity(), SortDirection::kDescending,
                   NullOrder::kLast);
  // User provides ID=99, Builder should reassign to ID=1
  ICEBERG_UNWRAP_OR_FAIL(auto order4,
                         SortOrder::Make(*schema, 99, std::vector<SortField>{field1}));
  ICEBERG_UNWRAP_OR_FAIL(
      auto order5, SortOrder::Make(*schema, 2, std::vector<SortField>{field1, field2}));
  builder->AddSortOrder(std::move(order4));
  builder->AddSortOrder(std::move(order5));
  ICEBERG_UNWRAP_OR_FAIL(metadata, builder->Build());
  ASSERT_EQ(metadata->sort_orders.size(), 3);
  EXPECT_EQ(metadata->sort_orders[1]->order_id(), 1);  // Reassigned from 99
  EXPECT_EQ(metadata->sort_orders[2]->order_id(), 2);
}

TEST(TableMetadataBuilderTest, AddSortOrderInvalid) {
  auto base = CreateBaseMetadata();
  auto schema = CreateTestSchema();

  // 1. Invalid field ID
  auto builder = TableMetadataBuilder::BuildFrom(base.get());
  SortField invalid_field(999, Transform::Identity(), SortDirection::kAscending,
                          NullOrder::kFirst);
  ICEBERG_UNWRAP_OR_FAIL(auto order1,
                         SortOrder::Make(1, std::vector<SortField>{invalid_field}));
  builder->AddSortOrder(std::move(order1));
  ASSERT_THAT(builder->Build(), IsError(ErrorKind::kValidationFailed));
  ASSERT_THAT(builder->Build(), HasErrorMessage("Cannot find source column"));

  // 2. Invalid transform (Day transform on string type)
  builder = TableMetadataBuilder::BuildFrom(base.get());
  SortField invalid_transform(2, Transform::Day(), SortDirection::kAscending,
                              NullOrder::kFirst);
  ICEBERG_UNWRAP_OR_FAIL(auto order2,
                         SortOrder::Make(1, std::vector<SortField>{invalid_transform}));
  builder->AddSortOrder(std::move(order2));
  ASSERT_THAT(builder->Build(), IsError(ErrorKind::kValidationFailed));
  ASSERT_THAT(builder->Build(), HasErrorMessage("Invalid source type"));

  // 3. Without schema
  builder = TableMetadataBuilder::BuildFromEmpty(2);
  builder->AssignUUID("test-uuid");
  SortField field(1, Transform::Identity(), SortDirection::kAscending, NullOrder::kFirst);
  ICEBERG_UNWRAP_OR_FAIL(auto order3,
                         SortOrder::Make(*schema, 1, std::vector<SortField>{field}));
  builder->AddSortOrder(std::move(order3));
  ASSERT_THAT(builder->Build(), IsError(ErrorKind::kValidationFailed));
  ASSERT_THAT(builder->Build(), HasErrorMessage("Schema with ID"));
}

// Test SetDefaultSortOrder
TEST(TableMetadataBuilderTest, SetDefaultSortOrderBasic) {
  auto base = CreateBaseMetadata();
  auto schema = CreateTestSchema();

  // 1. Set default sort order by SortOrder object
  auto builder = TableMetadataBuilder::BuildFrom(base.get());
  SortField field1(1, Transform::Identity(), SortDirection::kAscending,
                   NullOrder::kFirst);
  ICEBERG_UNWRAP_OR_FAIL(auto order1_unique,
                         SortOrder::Make(*schema, 1, std::vector<SortField>{field1}));
  auto order1 = std::shared_ptr<SortOrder>(std::move(order1_unique));
  builder->SetDefaultSortOrder(order1);
  ICEBERG_UNWRAP_OR_FAIL(auto metadata, builder->Build());
  ASSERT_EQ(metadata->sort_orders.size(), 2);
  EXPECT_EQ(metadata->default_sort_order_id, 1);
  EXPECT_EQ(metadata->sort_orders[1]->order_id(), 1);

  // 2. Set default sort order by order ID
  builder = TableMetadataBuilder::BuildFrom(base.get());
  SortField field2(1, Transform::Identity(), SortDirection::kAscending,
                   NullOrder::kFirst);
  ICEBERG_UNWRAP_OR_FAIL(auto order2_unique,
                         SortOrder::Make(*schema, 1, std::vector<SortField>{field2}));
  auto order2 = std::shared_ptr<SortOrder>(std::move(order2_unique));
  builder->AddSortOrder(order2);
  builder->SetDefaultSortOrder(1);
  ICEBERG_UNWRAP_OR_FAIL(metadata, builder->Build());
  EXPECT_EQ(metadata->default_sort_order_id, 1);

  // 3. Set default sort order using -1 (last added)
  builder = TableMetadataBuilder::BuildFrom(base.get());
  SortField field3(2, Transform::Identity(), SortDirection::kDescending,
                   NullOrder::kLast);
  ICEBERG_UNWRAP_OR_FAIL(auto order3_unique,
                         SortOrder::Make(*schema, 1, std::vector<SortField>{field3}));
  auto order3 = std::shared_ptr<SortOrder>(std::move(order3_unique));
  builder->AddSortOrder(order3);
  builder->SetDefaultSortOrder(-1);  // Use last added
  ICEBERG_UNWRAP_OR_FAIL(metadata, builder->Build());
  EXPECT_EQ(metadata->default_sort_order_id, 1);

  // 4. Setting same order is no-op
  builder = TableMetadataBuilder::BuildFrom(base.get());
  builder->SetDefaultSortOrder(0);
  ICEBERG_UNWRAP_OR_FAIL(metadata, builder->Build());
  EXPECT_EQ(metadata->default_sort_order_id, 0);
}

TEST(TableMetadataBuilderTest, SetDefaultSortOrderInvalid) {
  auto base = CreateBaseMetadata();

  // Try to use -1 (last added) when no order has been added
  auto builder = TableMetadataBuilder::BuildFrom(base.get());
  builder->SetDefaultSortOrder(-1);
  ASSERT_THAT(builder->Build(), IsError(ErrorKind::kValidationFailed));
  ASSERT_THAT(builder->Build(), HasErrorMessage("no sort order has been added"));
}

TEST(TableMetadataBuilderTest, RemoveSchemasDropsIndexEntry) {
  auto base = CreateBaseMetadata();
  auto builder = TableMetadataBuilder::BuildFrom(base.get());

  auto field1 = SchemaField::MakeRequired(4, "field1", int64());
  auto schema1 = std::make_shared<Schema>(std::vector<SchemaField>{field1}, 1);
  builder->AddSchema(schema1);

  ICEBERG_UNWRAP_OR_FAIL(auto metadata, builder->Build());
  ASSERT_EQ(metadata->schemas.size(), 2);

  builder = TableMetadataBuilder::BuildFrom(metadata.get());
  builder->RemoveSchemas({1});

  // The removed id is gone: setting it as current must fail at Build(),
  // otherwise Build() would emit a current-schema-id dangling outside
  // metadata.schemas.
  builder->SetCurrentSchema(1);
  auto result = builder->Build();
  EXPECT_THAT(result, IsError(ErrorKind::kValidationFailed));
  EXPECT_THAT(result, HasErrorMessage("Cannot set current schema to unknown schema: 1"));
}

TEST(TableMetadataBuilderTest, AddSchemaAfterRemoveNotConfusedByStaleIndex) {
  auto base = CreateBaseMetadata();
  auto builder = TableMetadataBuilder::BuildFrom(base.get());

  auto field1 = SchemaField::MakeRequired(4, "field1", int64());
  auto schema1 = std::make_shared<Schema>(std::vector<SchemaField>{field1}, 1);
  builder->AddSchema(schema1);
  ICEBERG_UNWRAP_OR_FAIL(auto metadata, builder->Build());
  ASSERT_EQ(metadata->schemas.size(), 2);

  builder = TableMetadataBuilder::BuildFrom(metadata.get());
  builder->RemoveSchemas({1});

  // Re-adding the same schema shape must not be treated as a no-op reuse
  // via a stale index entry: it has to land in metadata.schemas again.
  auto schema_again = std::make_shared<Schema>(std::vector<SchemaField>{field1}, 1);
  builder->AddSchema(schema_again);
  ICEBERG_UNWRAP_OR_FAIL(auto rebuilt, builder->Build());
  ASSERT_EQ(rebuilt->schemas.size(), 2);
  EXPECT_EQ(rebuilt->schemas[1]->schema_id(), 1);
}

// Test AddSchema
TEST(TableMetadataBuilderTest, AddSchemaBasic) {
  auto base = CreateBaseMetadata();
  auto builder = TableMetadataBuilder::BuildFrom(base.get());

  // 1. Add a new schema
  auto field1 = SchemaField::MakeRequired(4, "new_field1", int64());
  auto field2 = SchemaField::MakeRequired(5, "new_field2", float64());
  auto new_schema = std::make_shared<Schema>(std::vector<SchemaField>{field1, field2}, 1);
  builder->AddSchema(new_schema);
  ICEBERG_UNWRAP_OR_FAIL(auto metadata, builder->Build());
  ASSERT_EQ(metadata->schemas.size(), 2);
  EXPECT_EQ(metadata->schemas[1]->schema_id(), 1);
  EXPECT_EQ(metadata->last_column_id, 5);

  // 2. Add duplicate schema - should be idempotent
  builder = TableMetadataBuilder::BuildFrom(base.get());
  auto schema1 = std::make_shared<Schema>(std::vector<SchemaField>{field1, field2}, 1);
  auto schema2 = std::make_shared<Schema>(std::vector<SchemaField>{field1, field2}, 2);
  builder->AddSchema(schema1);
  builder->AddSchema(schema2);  // Same fields, should reuse ID
  ICEBERG_UNWRAP_OR_FAIL(metadata, builder->Build());
  ASSERT_EQ(metadata->schemas.size(), 2);  // Only one new schema added

  // 3. Add multiple different schemas
  builder = TableMetadataBuilder::BuildFrom(base.get());
  auto field3 = SchemaField::MakeRequired(6, "field3", string());
  auto schema3 = std::make_shared<Schema>(std::vector<SchemaField>{field1, field2}, 1);
  auto schema4 = std::make_shared<Schema>(std::vector<SchemaField>{field1, field3}, 2);
  builder->AddSchema(schema3);
  builder->AddSchema(schema4);
  ICEBERG_UNWRAP_OR_FAIL(metadata, builder->Build());
  ASSERT_EQ(metadata->schemas.size(), 3);
  EXPECT_EQ(metadata->schemas[1]->schema_id(), 1);
  EXPECT_EQ(metadata->schemas[2]->schema_id(), 2);
  EXPECT_EQ(metadata->last_column_id, 6);
}

TEST(TableMetadataBuilderTest, AddSchemaWithDuplicateColumnIds) {
  auto base = CreateBaseMetadata();
  auto builder = TableMetadataBuilder::BuildFrom(base.get());

  // Add schema with column ID that already exists - should still work
  auto field1 =
      SchemaField::MakeRequired(2, "duplicate_id", int64());  // ID 2 already exists
  auto schema_with_duplicate =
      std::make_shared<Schema>(std::vector<SchemaField>{field1}, 1);
  builder->AddSchema(schema_with_duplicate);
  ICEBERG_UNWRAP_OR_FAIL(auto metadata, builder->Build());
  // Should work - AddSchema automatically uses max(existing, highest_in_schema)
  ASSERT_EQ(metadata->schemas.size(), 2);
  EXPECT_EQ(metadata->last_column_id, 3);  // Should remain 3 (from base metadata)
}

TEST(TableMetadataBuilderTest, AddSchemaWithHigherColumnIds) {
  auto base = CreateBaseMetadata();
  auto builder = TableMetadataBuilder::BuildFrom(base.get());

  // Add schema with higher column IDs
  auto field1 = SchemaField::MakeRequired(10, "high_id1", int64());
  auto field2 = SchemaField::MakeRequired(15, "high_id2", string());
  auto new_schema = std::make_shared<Schema>(std::vector<SchemaField>{field1, field2}, 1);
  builder->AddSchema(new_schema);
  ICEBERG_UNWRAP_OR_FAIL(auto metadata, builder->Build());
  ASSERT_EQ(metadata->schemas.size(), 2);
  EXPECT_EQ(metadata->last_column_id, 15);  // Should be updated to highest field ID
}

TEST(TableMetadataBuilderTest, AddSchemaEmptyFields) {
  auto base = CreateBaseMetadata();
  auto builder = TableMetadataBuilder::BuildFrom(base.get());

  // Add schema with no fields
  auto empty_schema = std::make_shared<Schema>(std::vector<SchemaField>{}, 1);
  builder->AddSchema(empty_schema);
  ICEBERG_UNWRAP_OR_FAIL(auto metadata, builder->Build());
  ASSERT_EQ(metadata->schemas.size(), 2);
  EXPECT_EQ(metadata->last_column_id, 3);  // Should remain unchanged
}

TEST(TableMetadataBuilderTest, AddSchemaIdempotent) {
  auto base = CreateBaseMetadata();
  auto builder = TableMetadataBuilder::BuildFrom(base.get());

  // Add the same schema twice
  auto field1 = SchemaField::MakeRequired(4, "field1", int64());
  auto field2 = SchemaField::MakeRequired(5, "field2", string());
  auto schema1 = std::make_shared<Schema>(std::vector<SchemaField>{field1, field2}, 1);
  auto schema2 = std::make_shared<Schema>(std::vector<SchemaField>{field1, field2},
                                          2);  // Different ID but same fields

  builder->AddSchema(schema1);
  builder->AddSchema(schema2);  // Should reuse existing schema

  ICEBERG_UNWRAP_OR_FAIL(auto metadata, builder->Build());
  ASSERT_EQ(metadata->schemas.size(), 2);  // Only one new schema should be added
  EXPECT_EQ(metadata->schemas[1]->schema_id(), 1);
}

TEST(TableMetadataBuilderTest, AddSchemaMultipleDifferent) {
  auto base = CreateBaseMetadata();
  auto builder = TableMetadataBuilder::BuildFrom(base.get());

  // Add multiple different schemas
  auto field1 = SchemaField::MakeRequired(4, "field1", int64());
  auto field2 = SchemaField::MakeRequired(5, "field2", string());
  auto field3 = SchemaField::MakeRequired(6, "field3", float64());

  auto schema1 = std::make_shared<Schema>(std::vector<SchemaField>{field1}, 1);
  auto schema2 = std::make_shared<Schema>(std::vector<SchemaField>{field2}, 2);
  auto schema3 = std::make_shared<Schema>(std::vector<SchemaField>{field3}, 3);

  builder->AddSchema(schema1);
  builder->AddSchema(schema2);
  builder->AddSchema(schema3);

  ICEBERG_UNWRAP_OR_FAIL(auto metadata, builder->Build());
  ASSERT_EQ(metadata->schemas.size(), 4);  // Original + 3 new
  EXPECT_EQ(metadata->schemas[1]->schema_id(), 1);
  EXPECT_EQ(metadata->schemas[2]->schema_id(), 2);
  EXPECT_EQ(metadata->schemas[3]->schema_id(), 3);
  EXPECT_EQ(metadata->last_column_id, 6);
}

// Test SetCurrentSchema
TEST(TableMetadataBuilderTest, SetCurrentSchemaBasic) {
  auto base = CreateBaseMetadata();
  auto builder = TableMetadataBuilder::BuildFrom(base.get());

  // 1. Set current schema by Schema object with explicit last_column_id
  auto field1 = SchemaField::MakeRequired(4, "new_field", int64());
  auto new_schema = std::make_shared<Schema>(std::vector<SchemaField>{field1}, 1);
  builder->SetCurrentSchema(new_schema, 4);
  ICEBERG_UNWRAP_OR_FAIL(auto metadata, builder->Build());
  ASSERT_EQ(metadata->schemas.size(), 2);
  EXPECT_EQ(metadata->current_schema_id, 1);
  EXPECT_EQ(metadata->schemas[1]->schema_id(), 1);
  EXPECT_EQ(metadata->last_column_id, 4);

  // 2. Set current schema by schema ID
  builder = TableMetadataBuilder::BuildFrom(base.get());
  auto schema1 = std::make_shared<Schema>(std::vector<SchemaField>{field1}, 1);
  builder->AddSchema(schema1);
  builder->SetCurrentSchema(1);
  ICEBERG_UNWRAP_OR_FAIL(metadata, builder->Build());
  EXPECT_EQ(metadata->current_schema_id, 1);

  // 3. Set current schema using -1 (last added)
  builder = TableMetadataBuilder::BuildFrom(base.get());
  auto field2 = SchemaField::MakeRequired(5, "another_field", float64());
  auto schema2 = std::make_shared<Schema>(std::vector<SchemaField>{field2}, 2);
  builder->AddSchema(schema2);
  builder->SetCurrentSchema(-1);  // Use last added
  ICEBERG_UNWRAP_OR_FAIL(metadata, builder->Build());
  EXPECT_EQ(metadata->current_schema_id, 1);

  // 4. Setting same schema is no-op
  builder = TableMetadataBuilder::BuildFrom(base.get());
  builder->SetCurrentSchema(0);
  ICEBERG_UNWRAP_OR_FAIL(metadata, builder->Build());
  EXPECT_EQ(metadata->current_schema_id, 0);
}

TEST(TableMetadataBuilderTest, SetCurrentSchemaDocOnlyChange) {
  auto make_schema = [](const std::string& doc) {
    return std::make_shared<Schema>(
        std::vector<SchemaField>{SchemaField::MakeRequired(1, "c", int64(), doc)}, 0);
  };
  const std::vector<std::pair<std::string, std::string>> doc_changes{
      {"old", "new"}, {"", "new"}, {"old", ""}};
  for (const auto& [old_doc, new_doc] : doc_changes) {
    SCOPED_TRACE(old_doc + " -> " + new_doc);
    auto base = CreateBaseMetadata();
    base->schemas = {make_schema(old_doc)};
    base->last_column_id = 1;
    auto new_schema = make_schema(new_doc);
    auto builder = TableMetadataBuilder::BuildFrom(base.get());
    builder->SetCurrentSchema(new_schema, base->last_column_id);

    ICEBERG_UNWRAP_OR_FAIL(auto metadata, builder->Build());
    ICEBERG_UNWRAP_OR_FAIL(auto current_schema, metadata->Schema());
    EXPECT_EQ(current_schema->fields()[0].doc(), new_doc);
    EXPECT_NE(metadata->current_schema_id, base->current_schema_id);
    EXPECT_EQ(metadata->last_column_id, base->last_column_id);
    ASSERT_EQ(metadata->schemas.size(), 2);
    EXPECT_EQ(metadata->schemas[0]->fields()[0].doc(), old_doc);
    EXPECT_EQ(metadata->schemas[1]->schema_id(), metadata->current_schema_id);
    EXPECT_EQ(metadata->schemas[1]->fields()[0].doc(), new_doc);

    ICEBERG_UNWRAP_OR_FAIL(auto json, ToJson(*metadata));
    ICEBERG_UNWRAP_OR_FAIL(auto restored, TableMetadataFromJson(json));
    ICEBERG_UNWRAP_OR_FAIL(auto restored_schema, restored->Schema());
    EXPECT_EQ(restored_schema->fields()[0].doc(), new_doc);
    EXPECT_EQ(restored->current_schema_id, metadata->current_schema_id);
    ASSERT_EQ(restored->schemas.size(), 2);
    EXPECT_EQ(restored->schemas[0]->fields()[0].doc(), old_doc);

    // Repeating the new doc must reuse its schema ID.
    builder = TableMetadataBuilder::BuildFrom(metadata.get());
    builder->SetCurrentSchema(make_schema(new_doc), metadata->last_column_id);
    ICEBERG_UNWRAP_OR_FAIL(auto unchanged, builder->Build());
    EXPECT_EQ(unchanged->schemas.size(), 2);
    EXPECT_EQ(unchanged->current_schema_id, metadata->current_schema_id);
    EXPECT_TRUE(builder->changes().empty());

    // Restoring the old doc must reuse the historical schema, without adding a third.
    builder = TableMetadataBuilder::BuildFrom(metadata.get());
    builder->SetCurrentSchema(make_schema(old_doc), metadata->last_column_id);
    ICEBERG_UNWRAP_OR_FAIL(auto reverted, builder->Build());
    EXPECT_EQ(reverted->schemas.size(), 2);
    EXPECT_EQ(reverted->current_schema_id, base->current_schema_id);
    ICEBERG_UNWRAP_OR_FAIL(auto reverted_schema, reverted->Schema());
    EXPECT_EQ(reverted_schema->fields()[0].doc(), old_doc);
  }
}

TEST(TableMetadataBuilderTest, SetCurrentSchemaWithInvalidLastColumnId) {
  auto base = CreateBaseMetadata();
  auto builder = TableMetadataBuilder::BuildFrom(base.get());

  // Try to set current schema with last_column_id lower than existing
  auto field1 = SchemaField::MakeRequired(4, "new_field", int64());
  auto new_schema = std::make_shared<Schema>(std::vector<SchemaField>{field1}, 1);
  builder->SetCurrentSchema(new_schema, 2);  // 2 < 3 (existing last_column_id)
  ASSERT_THAT(builder->Build(), IsError(ErrorKind::kValidationFailed));
  ASSERT_THAT(builder->Build(), HasErrorMessage("Invalid last column ID"));
}

TEST(TableMetadataBuilderTest, SetCurrentSchemaUpdatesLastColumnId) {
  auto base = CreateBaseMetadata();
  auto builder = TableMetadataBuilder::BuildFrom(base.get());

  // Set current schema with higher last_column_id
  auto field1 = SchemaField::MakeRequired(4, "new_field1", int64());
  auto field2 = SchemaField::MakeRequired(8, "new_field2", string());
  auto new_schema = std::make_shared<Schema>(std::vector<SchemaField>{field1, field2}, 1);
  builder->SetCurrentSchema(new_schema, 10);  // Higher than field IDs
  ICEBERG_UNWRAP_OR_FAIL(auto metadata, builder->Build());
  EXPECT_EQ(metadata->current_schema_id, 1);
  EXPECT_EQ(metadata->last_column_id, 10);
}

// Additional comprehensive tests for AddSchema
TEST(TableMetadataBuilderTest, AddSchemaWithNestedTypes) {
  auto base = CreateBaseMetadata();
  auto builder = TableMetadataBuilder::BuildFrom(base.get());

  // Add schema with nested struct type
  auto inner_field1 = SchemaField::MakeRequired(10, "inner_id", int64());
  auto inner_field2 = SchemaField::MakeRequired(11, "inner_name", string());
  auto struct_type =
      std::make_shared<StructType>(std::vector<SchemaField>{inner_field1, inner_field2});
  auto struct_field = SchemaField::MakeRequired(4, "nested_struct", struct_type);

  auto new_schema = std::make_shared<Schema>(std::vector<SchemaField>{struct_field}, 1);
  builder->AddSchema(new_schema);
  ICEBERG_UNWRAP_OR_FAIL(auto metadata, builder->Build());

  ASSERT_EQ(metadata->schemas.size(), 2);
  EXPECT_EQ(metadata->schemas[1]->schema_id(), 1);
  EXPECT_EQ(metadata->last_column_id, 11);  // Should be highest nested field ID
}

TEST(TableMetadataBuilderTest, AddSchemaWithListAndMapTypes) {
  auto base = CreateBaseMetadata();
  auto builder = TableMetadataBuilder::BuildFrom(base.get());

  // Add schema with list type
  auto list_type = std::make_shared<ListType>(10, int32(), true);
  auto list_field = SchemaField::MakeRequired(4, "int_list", list_type);

  // Add schema with map type
  auto key_field = SchemaField::MakeRequired(11, "key", string());
  auto value_field = SchemaField::MakeRequired(12, "value", int64());
  auto map_type = std::make_shared<MapType>(key_field, value_field);
  auto map_field = SchemaField::MakeRequired(5, "string_int_map", map_type);

  auto new_schema =
      std::make_shared<Schema>(std::vector<SchemaField>{list_field, map_field}, 1);
  builder->AddSchema(new_schema);
  ICEBERG_UNWRAP_OR_FAIL(auto metadata, builder->Build());

  ASSERT_EQ(metadata->schemas.size(), 2);
  EXPECT_EQ(metadata->schemas[1]->schema_id(), 1);
  EXPECT_EQ(metadata->last_column_id, 12);  // Should be highest field ID including nested
}

TEST(TableMetadataBuilderTest, AddSchemaSequentialIds) {
  auto base = CreateBaseMetadata();
  auto builder = TableMetadataBuilder::BuildFrom(base.get());

  // Add multiple schemas and verify ID assignment
  auto field1 = SchemaField::MakeRequired(4, "field1", int64());
  auto schema1 = std::make_shared<Schema>(std::vector<SchemaField>{field1}, 1);

  auto field2 = SchemaField::MakeRequired(5, "field2", string());
  auto schema2 = std::make_shared<Schema>(std::vector<SchemaField>{field2}, 2);

  auto field3 = SchemaField::MakeRequired(6, "field3", float64());
  auto schema3 = std::make_shared<Schema>(std::vector<SchemaField>{field3}, 3);

  builder->AddSchema(schema1);
  builder->AddSchema(schema2);
  builder->AddSchema(schema3);

  ICEBERG_UNWRAP_OR_FAIL(auto metadata, builder->Build());
  ASSERT_EQ(metadata->schemas.size(), 4);  // Original + 3 new

  // Verify sequential schema IDs
  EXPECT_EQ(metadata->schemas[0]->schema_id(), 0);  // Original
  EXPECT_EQ(metadata->schemas[1]->schema_id(), 1);
  EXPECT_EQ(metadata->schemas[2]->schema_id(), 2);
  EXPECT_EQ(metadata->schemas[3]->schema_id(), 3);
}

TEST(TableMetadataBuilderTest, AddSchemaWithOptionalFields) {
  auto base = CreateBaseMetadata();
  auto builder = TableMetadataBuilder::BuildFrom(base.get());

  // Add schema with mix of required and optional fields
  auto required_field = SchemaField::MakeRequired(4, "required_field", int64());
  auto optional_field = SchemaField::MakeOptional(5, "optional_field", string());

  auto new_schema = std::make_shared<Schema>(
      std::vector<SchemaField>{required_field, optional_field}, 1);
  builder->AddSchema(new_schema);
  ICEBERG_UNWRAP_OR_FAIL(auto metadata, builder->Build());

  ASSERT_EQ(metadata->schemas.size(), 2);
  EXPECT_EQ(metadata->schemas[1]->schema_id(), 1);

  // Verify field properties
  const auto& fields = metadata->schemas[1]->fields();
  ASSERT_EQ(fields.size(), 2);
  EXPECT_FALSE(fields[0].optional());  // required_field
  EXPECT_TRUE(fields[1].optional());   // optional_field
}

// Additional comprehensive tests for SetCurrentSchema
TEST(TableMetadataBuilderTest, SetCurrentSchemaInvalidId) {
  auto base = CreateBaseMetadata();

  // 1. Try to use -1 (last added) when no schema has been added
  auto builder = TableMetadataBuilder::BuildFrom(base.get());
  builder->SetCurrentSchema(-1);
  ASSERT_THAT(builder->Build(), IsError(ErrorKind::kValidationFailed));
  ASSERT_THAT(builder->Build(), HasErrorMessage("no schema has been added"));

  // 2. Try to set non-existent schema ID
  builder = TableMetadataBuilder::BuildFrom(base.get());
  builder->SetCurrentSchema(999);
  ASSERT_THAT(builder->Build(), IsError(ErrorKind::kValidationFailed));
  ASSERT_THAT(builder->Build(), HasErrorMessage("unknown schema: 999"));
}

TEST(TableMetadataBuilderTest, SetCurrentSchemaWithPartitionSpecRebuild) {
  auto base = CreateBaseMetadata();

  // Add a partition spec to the base metadata
  auto schema = CreateTestSchema();
  ICEBERG_UNWRAP_OR_FAIL(
      auto spec,
      PartitionSpec::Make(PartitionSpec::kInitialSpecId,
                          {PartitionField(1, 1000, "id_bucket", Transform::Bucket(16))},
                          1000));
  base->partition_specs.push_back(std::move(spec));

  auto builder = TableMetadataBuilder::BuildFrom(base.get());

  // Add and set a new schema - should rebuild partition specs
  auto field1 = SchemaField::MakeRequired(4, "new_id", int64());
  auto field2 = SchemaField::MakeRequired(5, "new_data", string());
  auto new_schema = std::make_shared<Schema>(std::vector<SchemaField>{field1, field2}, 1);
  builder->SetCurrentSchema(new_schema, 5);

  ICEBERG_UNWRAP_OR_FAIL(auto metadata, builder->Build());

  // Verify schema was set
  EXPECT_EQ(metadata->current_schema_id, 1);
  EXPECT_EQ(metadata->last_column_id, 5);

  // Verify partition specs were rebuilt (they should still exist)
  ASSERT_EQ(metadata->partition_specs.size(), 2);
}

TEST(TableMetadataBuilderTest, SetCurrentSchemaMultipleOperations) {
  auto base = CreateBaseMetadata();
  auto builder = TableMetadataBuilder::BuildFrom(base.get());

  // Add multiple schemas
  auto field1 = SchemaField::MakeRequired(4, "field1", int64());
  auto schema1 = std::make_shared<Schema>(std::vector<SchemaField>{field1}, 1);

  auto field2 = SchemaField::MakeRequired(5, "field2", string());
  auto schema2 = std::make_shared<Schema>(std::vector<SchemaField>{field2}, 2);

  builder->AddSchema(schema1);
  builder->AddSchema(schema2);

  // Set current to first added schema
  builder->SetCurrentSchema(1);
  ICEBERG_UNWRAP_OR_FAIL(auto metadata, builder->Build());
  EXPECT_EQ(metadata->current_schema_id, 1);

  // Change current to second schema
  builder = TableMetadataBuilder::BuildFrom(metadata.get());
  builder->SetCurrentSchema(2);
  ICEBERG_UNWRAP_OR_FAIL(metadata, builder->Build());
  EXPECT_EQ(metadata->current_schema_id, 2);

  // Change back to original schema
  builder = TableMetadataBuilder::BuildFrom(metadata.get());
  builder->SetCurrentSchema(0);
  ICEBERG_UNWRAP_OR_FAIL(metadata, builder->Build());
  EXPECT_EQ(metadata->current_schema_id, 0);
}

TEST(TableMetadataBuilderTest, SetCurrentSchemaLastAddedTracking) {
  auto base = CreateBaseMetadata();
  auto builder = TableMetadataBuilder::BuildFrom(base.get());

  // Add multiple schemas
  auto field1 = SchemaField::MakeRequired(4, "field1", int64());
  auto schema1 = std::make_shared<Schema>(std::vector<SchemaField>{field1}, 1);

  auto field2 = SchemaField::MakeRequired(5, "field2", string());
  auto schema2 = std::make_shared<Schema>(std::vector<SchemaField>{field2}, 2);

  builder->AddSchema(schema1);
  builder->AddSchema(schema2);  // This becomes the "last added"

  // Use -1 to set current to last added schema
  builder->SetCurrentSchema(-1);
  ICEBERG_UNWRAP_OR_FAIL(auto metadata, builder->Build());
  EXPECT_EQ(metadata->current_schema_id, 2);  // Should be schema2
}

TEST(TableMetadataBuilderTest, AddSchemaAndSetCurrentCombined) {
  auto base = CreateBaseMetadata();
  auto builder = TableMetadataBuilder::BuildFrom(base.get());

  // Add a schema and immediately set it as current
  auto field1 = SchemaField::MakeRequired(4, "new_field", int64());
  auto new_schema = std::make_shared<Schema>(std::vector<SchemaField>{field1}, 1);

  builder->AddSchema(new_schema);
  builder->SetCurrentSchema(-1);  // Set to last added

  ICEBERG_UNWRAP_OR_FAIL(auto metadata, builder->Build());
  ASSERT_EQ(metadata->schemas.size(), 2);
  EXPECT_EQ(metadata->current_schema_id, 1);
  EXPECT_EQ(metadata->schemas[1]->schema_id(), 1);
  EXPECT_EQ(metadata->last_column_id, 4);
}

TEST(TableMetadataBuilderTest, SetCurrentSchemaInvalid) {
  auto base = CreateBaseMetadata();

  // 1. Try to use -1 (last added) when no schema has been added
  auto builder = TableMetadataBuilder::BuildFrom(base.get());
  builder->SetCurrentSchema(-1);
  ASSERT_THAT(builder->Build(), IsError(ErrorKind::kValidationFailed));
  ASSERT_THAT(builder->Build(), HasErrorMessage("no schema has been added"));

  // 2. Try to set non-existent schema ID
  builder = TableMetadataBuilder::BuildFrom(base.get());
  builder->SetCurrentSchema(999);
  ASSERT_THAT(builder->Build(), IsError(ErrorKind::kValidationFailed));
  ASSERT_THAT(builder->Build(), HasErrorMessage("unknown schema: 999"));
}

// Test schema evolution: SetCurrentSchema should rebuild partition specs and sort orders
TEST(TableMetadataBuilderTest, SetCurrentSchemaRebuildsSpecsAndOrders) {
  auto base = CreateBaseMetadata();

  // Add a partition spec to the base metadata
  auto schema = CreateTestSchema();
  ICEBERG_UNWRAP_OR_FAIL(
      auto spec,
      PartitionSpec::Make(PartitionSpec::kInitialSpecId,
                          {PartitionField(1, 1000, "id_bucket", Transform::Bucket(16))},
                          1000));
  base->partition_specs.push_back(std::move(spec));

  // Add a sort order to the base metadata
  SortField sort_field(1, Transform::Identity(), SortDirection::kAscending,
                       NullOrder::kFirst);
  ICEBERG_UNWRAP_OR_FAIL(auto order,
                         SortOrder::Make(*schema, 1, std::vector<SortField>{sort_field}));
  base->sort_orders.push_back(std::move(order));
  base->default_sort_order_id = 1;

  auto builder = TableMetadataBuilder::BuildFrom(base.get());

  // Add and set a new schema
  std::vector<SchemaField> new_fields{schema->fields().begin(), schema->fields().end()};
  new_fields.push_back(SchemaField::MakeRequired(4, "new_id", int64()));
  new_fields.push_back(SchemaField::MakeRequired(5, "new_data", string()));
  auto new_schema = std::make_shared<Schema>(std::move(new_fields), 1);
  builder->SetCurrentSchema(new_schema, 5);

  ICEBERG_UNWRAP_OR_FAIL(auto metadata, builder->Build());

  // Verify schema was set
  EXPECT_EQ(metadata->current_schema_id, 1);

  // Verify partition specs were rebuilt (they should still exist)
  ASSERT_EQ(metadata->partition_specs.size(), 2);

  // Verify sort orders were rebuilt (they should still exist)
  ASSERT_EQ(metadata->sort_orders.size(), 2);
}

// Test RemoveSchemas
TEST(TableMetadataBuilderTest, RemoveSchemasBasic) {
  auto base = CreateBaseMetadata();
  auto builder = TableMetadataBuilder::BuildFrom(base.get());

  // Add multiple schemas
  auto field1 = SchemaField::MakeRequired(4, "field1", int64());
  auto schema1 = std::make_shared<Schema>(std::vector<SchemaField>{field1}, 1);
  auto field2 = SchemaField::MakeRequired(5, "field2", float64());
  auto schema2 = std::make_shared<Schema>(std::vector<SchemaField>{field2}, 2);
  auto field3 = SchemaField::MakeRequired(6, "field3", string());
  auto schema3 = std::make_shared<Schema>(std::vector<SchemaField>{field3}, 3);

  builder->AddSchema(schema1);
  builder->AddSchema(schema2);
  builder->AddSchema(schema3);

  ICEBERG_UNWRAP_OR_FAIL(auto metadata, builder->Build());
  ASSERT_EQ(metadata->schemas.size(), 4);  // Original + 3 new

  // Remove one schema
  builder = TableMetadataBuilder::BuildFrom(metadata.get());
  builder->RemoveSchemas({1});
  ICEBERG_UNWRAP_OR_FAIL(metadata, builder->Build());
  ASSERT_EQ(metadata->schemas.size(), 3);
  EXPECT_EQ(metadata->schemas[0]->schema_id(), 0);
  EXPECT_EQ(metadata->schemas[1]->schema_id(), 2);
  EXPECT_EQ(metadata->schemas[2]->schema_id(), 3);

  // Remove multiple schemas
  builder = TableMetadataBuilder::BuildFrom(metadata.get());
  builder->RemoveSchemas({2, 3});
  ICEBERG_UNWRAP_OR_FAIL(metadata, builder->Build());
  ASSERT_EQ(metadata->schemas.size(), 1);
  EXPECT_EQ(metadata->schemas[0]->schema_id(), Schema::kInitialSchemaId);
}

TEST(TableMetadataBuilderTest, RemoveSchemasCannotRemoveCurrent) {
  auto base = CreateBaseMetadata();
  auto builder = TableMetadataBuilder::BuildFrom(base.get());

  // Add a new schema
  auto field1 = SchemaField::MakeRequired(4, "field1", int64());
  auto schema1 = std::make_shared<Schema>(std::vector<SchemaField>{field1}, 1);
  builder->AddSchema(schema1);

  ICEBERG_UNWRAP_OR_FAIL(auto metadata, builder->Build());
  ASSERT_EQ(metadata->schemas.size(), 2);
  EXPECT_EQ(metadata->current_schema_id, 0);

  // Try to remove current schema (ID 0)
  builder = TableMetadataBuilder::BuildFrom(metadata.get());
  builder->RemoveSchemas({0});
  ASSERT_THAT(builder->Build(), IsError(ErrorKind::kValidationFailed));
  ASSERT_THAT(builder->Build(), HasErrorMessage("Cannot remove current schema: 0"));

  // Try to remove current schema along with others
  builder = TableMetadataBuilder::BuildFrom(metadata.get());
  builder->RemoveSchemas({0, 1});
  ASSERT_THAT(builder->Build(), IsError(ErrorKind::kValidationFailed));
  ASSERT_THAT(builder->Build(), HasErrorMessage("Cannot remove current schema: 0"));
}

TEST(TableMetadataBuilderTest, RemoveSchemasNonExistent) {
  auto base = CreateBaseMetadata();
  auto builder = TableMetadataBuilder::BuildFrom(base.get());

  // Add one schema
  auto field1 = SchemaField::MakeRequired(4, "field1", int64());
  auto schema1 = std::make_shared<Schema>(std::vector<SchemaField>{field1}, 1);
  builder->AddSchema(schema1);

  ICEBERG_UNWRAP_OR_FAIL(auto metadata, builder->Build());
  ASSERT_EQ(metadata->schemas.size(), 2);

  // Try to remove non-existent schema - should be no-op
  builder = TableMetadataBuilder::BuildFrom(metadata.get());
  builder->RemoveSchemas({999});
  ICEBERG_UNWRAP_OR_FAIL(metadata, builder->Build());
  ASSERT_EQ(metadata->schemas.size(), 2);

  // Remove mix of existent and non-existent
  builder = TableMetadataBuilder::BuildFrom(metadata.get());
  builder->RemoveSchemas({1, 999, 888});
  ICEBERG_UNWRAP_OR_FAIL(metadata, builder->Build());
  ASSERT_EQ(metadata->schemas.size(), 1);
  EXPECT_EQ(metadata->schemas[0]->schema_id(), Schema::kInitialSchemaId);
}

TEST(TableMetadataBuilderTest, RemoveSchemasEmptySet) {
  auto base = CreateBaseMetadata();
  auto builder = TableMetadataBuilder::BuildFrom(base.get());

  // Add a schema
  auto field1 = SchemaField::MakeRequired(4, "field1", int64());
  auto schema1 = std::make_shared<Schema>(std::vector<SchemaField>{field1}, 1);
  builder->AddSchema(schema1);

  ICEBERG_UNWRAP_OR_FAIL(auto metadata, builder->Build());
  ASSERT_EQ(metadata->schemas.size(), 2);

  // Remove empty set - should be no-op
  builder = TableMetadataBuilder::BuildFrom(metadata.get());
  builder->RemoveSchemas({});
  ICEBERG_UNWRAP_OR_FAIL(metadata, builder->Build());
  ASSERT_EQ(metadata->schemas.size(), 2);
}

TEST(TableMetadataBuilderTest, RemoveSchemasAfterSchemaChange) {
  auto base = CreateBaseMetadata();
  auto builder = TableMetadataBuilder::BuildFrom(base.get());

  // Add multiple schemas
  auto field1 = SchemaField::MakeRequired(4, "field1", int64());
  auto schema1 = std::make_shared<Schema>(std::vector<SchemaField>{field1}, 1);
  auto field2 = SchemaField::MakeRequired(5, "field2", float64());
  auto schema2 = std::make_shared<Schema>(std::vector<SchemaField>{field2}, 2);

  builder->AddSchema(schema1);
  builder->AddSchema(schema2);
  builder->SetCurrentSchema(1);  // Set schema1 as current

  ICEBERG_UNWRAP_OR_FAIL(auto metadata, builder->Build());
  ASSERT_EQ(metadata->schemas.size(), 3);
  EXPECT_EQ(metadata->current_schema_id, 1);

  // Now remove the old current schema (ID 0)
  builder = TableMetadataBuilder::BuildFrom(metadata.get());
  builder->RemoveSchemas({0});
  ICEBERG_UNWRAP_OR_FAIL(metadata, builder->Build());
  ASSERT_EQ(metadata->schemas.size(), 2);
  EXPECT_EQ(metadata->current_schema_id, 1);
  EXPECT_EQ(metadata->schemas[0]->schema_id(), 1);
  EXPECT_EQ(metadata->schemas[1]->schema_id(), 2);

  // Cannot remove the new current schema
  builder = TableMetadataBuilder::BuildFrom(metadata.get());
  builder->RemoveSchemas({1});
  ASSERT_THAT(builder->Build(), IsError(ErrorKind::kValidationFailed));
  ASSERT_THAT(builder->Build(), HasErrorMessage("Cannot remove current schema: 1"));
}

TEST(TableMetadataBuilderTest, RemoveSnapshotRef) {
  auto base = CreateBaseMetadata();
  auto builder = TableMetadataBuilder::BuildFrom(base.get());

  // Add multiple snapshots
  builder->AddSnapshot(
      std::make_shared<Snapshot>(Snapshot{.snapshot_id = 1, .sequence_number = 1}));
  builder->AddSnapshot(
      std::make_shared<Snapshot>(Snapshot{.snapshot_id = 2, .sequence_number = 2}));

  // Add multiple refs
  ICEBERG_UNWRAP_OR_FAIL(auto ref1, SnapshotRef::MakeBranch(1));
  ICEBERG_UNWRAP_OR_FAIL(auto ref2, SnapshotRef::MakeBranch(2));
  builder->SetRef("ref1", std::move(ref1));
  builder->SetRef("ref2", std::move(ref2));

  ICEBERG_UNWRAP_OR_FAIL(auto metadata, builder->Build());
  ASSERT_EQ(metadata->refs.size(), 2);

  // Remove one ref
  builder = TableMetadataBuilder::BuildFrom(metadata.get());
  builder->RemoveRef("ref2");
  ICEBERG_UNWRAP_OR_FAIL(metadata, builder->Build());
  ASSERT_EQ(metadata->refs.size(), 1);
  EXPECT_TRUE(metadata->refs.contains("ref1"));
}

TEST(TableMetadataBuilderTest, ValidatesSnapshotSequencesAtAddAndBuild) {
  auto base = CreateBaseMetadata();
  base->last_sequence_number = 3;
  base->snapshots.push_back(
      std::make_shared<Snapshot>(Snapshot{.snapshot_id = 1, .sequence_number = 3}));

  for (int64_t stale_sequence : {2, 3}) {
    SCOPED_TRACE(stale_sequence);
    auto builder = TableMetadataBuilder::BuildFrom(base.get());
    builder->AddSnapshot(std::make_shared<Snapshot>(
        Snapshot{.snapshot_id = 2, .sequence_number = stale_sequence}));
    EXPECT_EQ(builder->current().last_sequence_number, 3);
    EXPECT_EQ(builder->current().snapshots.size(), 1);
    EXPECT_TRUE(builder->changes().empty());
    auto result = builder->Build();
    EXPECT_THAT(result, IsError(ErrorKind::kRetryableValidationFailed));
    EXPECT_THAT(result, HasErrorMessage(
                            std::format("Cannot add snapshot with sequence number {}: "
                                        "must be greater than last sequence number 3",
                                        stale_sequence)));
  }

  auto newer_parentless = TableMetadataBuilder::BuildFrom(base.get());
  newer_parentless->AddSnapshot(
      std::make_shared<Snapshot>(Snapshot{.snapshot_id = 2, .sequence_number = 4}));
  ICEBERG_UNWRAP_OR_FAIL(auto updated, newer_parentless->Build());
  EXPECT_EQ(updated->last_sequence_number, 4);
  EXPECT_EQ(updated->snapshots.size(), 2);

  auto stale_child = TableMetadataBuilder::BuildFrom(base.get());
  stale_child->AddSnapshot(std::make_shared<Snapshot>(
      Snapshot{.snapshot_id = 2, .parent_snapshot_id = 1, .sequence_number = 3}));
  EXPECT_EQ(stale_child->current().last_sequence_number, 3);
  EXPECT_TRUE(stale_child->changes().empty());
  EXPECT_THAT(stale_child->Build(), IsError(ErrorKind::kRetryableValidationFailed));
}

TEST(TableMetadataBuilderTest, RejectsSequenceZeroSnapshotOnV2AndV3) {
  for (int8_t version : {2, 3}) {
    SCOPED_TRACE(static_cast<int>(version));
    auto base = CreateBaseMetadata();
    base->format_version = version;

    auto snapshot = std::make_shared<Snapshot>(Snapshot{
        .snapshot_id = 1,
        .sequence_number = TableMetadata::kInitialSequenceNumber,
    });
    if (version == 3) {
      snapshot->first_row_id = 0;
      snapshot->added_rows = 0;
    }

    auto builder = TableMetadataBuilder::BuildFrom(base.get());
    builder->AddSnapshot(std::move(snapshot));
    EXPECT_EQ(builder->current().last_sequence_number,
              TableMetadata::kInitialSequenceNumber);
    EXPECT_TRUE(builder->current().snapshots.empty());
    EXPECT_TRUE(builder->changes().empty());
    auto result = builder->Build();
    EXPECT_THAT(result, IsError(ErrorKind::kRetryableValidationFailed));
    EXPECT_THAT(result, HasErrorMessage("Cannot add snapshot with sequence number 0: "
                                        "must be greater than last sequence number 0"));
  }
}

TEST(TableMetadataBuilderTest, ValidatesFinalRetainedSnapshotSequence) {
  auto base = CreateBaseMetadata();
  base->snapshots.push_back(
      std::make_shared<Snapshot>(Snapshot{.snapshot_id = 1, .sequence_number = 1}));
  EXPECT_THAT(TableMetadataBuilder::BuildFrom(base.get())->Build(),
              HasErrorMessage("is below retained snapshot 1 sequence-number"));
  base->last_sequence_number = 1;
  EXPECT_THAT(TableMetadataBuilder::BuildFrom(base.get())->Build(), IsOk());
}

TEST(TableMetadataBuilderTest, DoesNotCompareRetainedRowIdToNextRowId) {
  auto base = CreateBaseMetadata();
  base->format_version = 3;
  base->last_sequence_number = 1;
  base->next_row_id = 10;
  base->snapshots.push_back(std::make_shared<Snapshot>(Snapshot{
      .snapshot_id = 1, .sequence_number = 1, .first_row_id = 15, .added_rows = 100}));
  EXPECT_THAT(TableMetadataBuilder::BuildFrom(base.get())->Build(), IsOk());
}

TEST(TableMetadataTest, ValidateCurrentSnapshotAndMainBranch) {
  auto metadata = CreateBaseMetadata();
  // Empty table without a current snapshot is valid.
  EXPECT_THAT(metadata->Validate(), IsOk());

  // Dangling current-snapshot-id is rejected when snapshots is empty.
  metadata->current_snapshot_id = 99;
  EXPECT_THAT(metadata->Validate(),
              ::testing::AllOf(IsError(ErrorKind::kValidationFailed),
                               HasErrorMessage("does not exist in snapshots")));

  metadata->last_sequence_number = 2;
  metadata->snapshots.push_back(
      std::make_shared<Snapshot>(Snapshot{.snapshot_id = 1, .sequence_number = 1}));
  metadata->snapshots.push_back(
      std::make_shared<Snapshot>(Snapshot{.snapshot_id = 2, .sequence_number = 2}));

  // Unset current-snapshot-id with a non-main ref is valid.
  metadata->current_snapshot_id = kInvalidSnapshotId;
  ICEBERG_UNWRAP_OR_FAIL(metadata->refs["dev"], SnapshotRef::MakeBranch(1));
  EXPECT_THAT(metadata->Validate(), IsOk());

  // Existing current-snapshot-id with omitted refs.main is valid.
  metadata->current_snapshot_id = 1;
  EXPECT_THAT(metadata->Validate(), IsOk());

  // Negative IDs other than kInvalidSnapshotId (-1) are not treated as unset.
  metadata->current_snapshot_id = -2;
  EXPECT_THAT(metadata->Validate(),
              ::testing::AllOf(IsError(ErrorKind::kValidationFailed),
                               HasErrorMessage("does not exist in snapshots")));

  // Existing current-snapshot-id with matching refs.main branch is valid.
  const std::string main_branch(SnapshotRef::kMainBranch);
  metadata->current_snapshot_id = 1;
  ICEBERG_UNWRAP_OR_FAIL(metadata->refs[main_branch], SnapshotRef::MakeBranch(1));
  EXPECT_THAT(metadata->Validate(), IsOk());

  // Disagreement between two existing snapshots in current-snapshot-id and refs.main.
  metadata->current_snapshot_id = 2;
  EXPECT_THAT(metadata->Validate(),
              ::testing::AllOf(IsError(ErrorKind::kValidationFailed),
                               HasErrorMessage("does not match main branch")));

  // Unset current-snapshot-id cannot coexist with refs.main.
  metadata->current_snapshot_id = kInvalidSnapshotId;
  EXPECT_THAT(
      metadata->Validate(),
      ::testing::AllOf(IsError(ErrorKind::kValidationFailed),
                       HasErrorMessage("Current snapshot is not set, but main branch")));

  // refs.main must be a non-null branch.
  metadata->current_snapshot_id = 1;
  ICEBERG_UNWRAP_OR_FAIL(metadata->refs[main_branch], SnapshotRef::MakeTag(1));
  EXPECT_THAT(metadata->Validate(),
              ::testing::AllOf(IsError(ErrorKind::kValidationFailed),
                               HasErrorMessage("must be a branch")));

  metadata->refs[main_branch] = nullptr;
  EXPECT_THAT(metadata->Validate(),
              ::testing::AllOf(IsError(ErrorKind::kValidationFailed),
                               HasErrorMessage("null main branch")));
}

TEST(TableMetadataBuilderTest, SetRefRejectsTagForMainBranch) {
  auto base = CreateBaseMetadata();
  auto builder = TableMetadataBuilder::BuildFrom(base.get());

  builder->AddSnapshot(
      std::make_shared<Snapshot>(Snapshot{.snapshot_id = 1, .sequence_number = 1}));
  ICEBERG_UNWRAP_OR_FAIL(auto main_tag, SnapshotRef::MakeTag(1));

  builder->SetRef(std::string(SnapshotRef::kMainBranch), std::move(main_tag));

  auto result = builder->Build();
  ASSERT_THAT(result, IsError(ErrorKind::kValidationFailed));
  EXPECT_THAT(result, HasErrorMessage("Cannot set main to a tag, it must be a branch"));
}

TEST(TableMetadataBuilderTest, SetMainRefToAddedSnapshotUsesSnapshotTimestampForLog) {
  auto base = CreateBaseMetadata();
  auto builder = TableMetadataBuilder::BuildFrom(base.get());

  auto snapshot_time = TimePointMsFromUnixMs(123456789);
  builder->AddSnapshot(std::make_shared<Snapshot>(
      Snapshot{.snapshot_id = 1, .sequence_number = 1, .timestamp_ms = snapshot_time}));
  ICEBERG_UNWRAP_OR_FAIL(auto main_branch, SnapshotRef::MakeBranch(1));

  builder->SetRef(std::string(SnapshotRef::kMainBranch), std::move(main_branch));

  ICEBERG_UNWRAP_OR_FAIL(auto metadata, builder->Build());
  EXPECT_EQ(metadata->current_snapshot_id, 1);
  EXPECT_NE(metadata->last_updated_ms, snapshot_time);
  ASSERT_FALSE(metadata->snapshot_log.empty());
  EXPECT_EQ(metadata->snapshot_log.back().snapshot_id, 1);
  EXPECT_EQ(metadata->snapshot_log.back().timestamp_ms, snapshot_time);
}

TEST(TableMetadataBuilderTest, RemoveSnapshot) {
  auto base = CreateBaseMetadata();
  auto builder = TableMetadataBuilder::BuildFrom(base.get());

  // Add multiple snapshots
  builder->AddSnapshot(
      std::make_shared<Snapshot>(Snapshot{.snapshot_id = 1, .sequence_number = 1}));
  builder->AddSnapshot(
      std::make_shared<Snapshot>(Snapshot{.snapshot_id = 2, .sequence_number = 2}));

  ICEBERG_UNWRAP_OR_FAIL(auto metadata, builder->Build());
  ASSERT_EQ(metadata->snapshots.size(), 2);

  // Remove one snapshot
  builder = TableMetadataBuilder::BuildFrom(metadata.get());
  std::vector<int64_t> to_remove{2};
  builder->RemoveSnapshots(to_remove);
  ICEBERG_UNWRAP_OR_FAIL(metadata, builder->Build());
  ASSERT_EQ(metadata->snapshots.size(), 1);
  ASSERT_THAT(metadata->SnapshotById(2), IsError(ErrorKind::kNotFound));
}

TEST(TableMetadataBuilderTest, RemoveSnapshotNotExist) {
  auto base = CreateBaseMetadata();
  auto builder = TableMetadataBuilder::BuildFrom(base.get());

  // Add multiple snapshots
  builder->AddSnapshot(
      std::make_shared<Snapshot>(Snapshot{.snapshot_id = 1, .sequence_number = 1}));
  builder->AddSnapshot(
      std::make_shared<Snapshot>(Snapshot{.snapshot_id = 2, .sequence_number = 2}));

  ICEBERG_UNWRAP_OR_FAIL(auto metadata, builder->Build());
  ASSERT_EQ(metadata->snapshots.size(), 2);

  // Remove one snapshot
  builder = TableMetadataBuilder::BuildFrom(metadata.get());
  builder->RemoveSnapshots(std::vector<int64_t>{3});
  ICEBERG_UNWRAP_OR_FAIL(metadata, builder->Build());
  ASSERT_EQ(metadata->snapshots.size(), 2);

  builder = TableMetadataBuilder::BuildFrom(metadata.get());
  builder->RemoveSnapshots(std::vector<int64_t>{1, 2});
  ICEBERG_UNWRAP_OR_FAIL(metadata, builder->Build());
  ASSERT_EQ(metadata->snapshots.size(), 0);
}

TEST(TableMetadataBuilderTest, RemoveSnapshotsWithMoreIdsThanSnapshots) {
  auto base = CreateBaseMetadata();
  auto builder = TableMetadataBuilder::BuildFrom(base.get());
  builder->AddSnapshot(
      std::make_shared<Snapshot>(Snapshot{.snapshot_id = 1, .sequence_number = 1}));
  ICEBERG_UNWRAP_OR_FAIL(auto metadata, builder->Build());
  ASSERT_EQ(metadata->snapshots.size(), 1);

  // Unknown IDs outnumber the snapshots: nothing is removed.
  builder = TableMetadataBuilder::BuildFrom(metadata.get());
  builder->RemoveSnapshots(std::vector<int64_t>{2, 3});
  ICEBERG_UNWRAP_OR_FAIL(auto unchanged, builder->Build());
  ASSERT_EQ(unchanged->snapshots.size(), 1);
  EXPECT_EQ(unchanged->snapshots[0]->snapshot_id, 1);

  // Duplicate IDs outnumber the snapshots: the snapshot is removed once.
  builder = TableMetadataBuilder::BuildFrom(metadata.get());
  builder->RemoveSnapshots(std::vector<int64_t>{1, 1});
  ICEBERG_UNWRAP_OR_FAIL(auto removed, builder->Build());
  EXPECT_EQ(removed->snapshots.size(), 0);
}

TEST(TableMetadataBuilderTest, RemovePartitionSpec) {
  // Add multiple specs
  PartitionField field1(2, 4, "field1", Transform::Identity());
  PartitionField field2(3, 5, "field2", Transform::Identity());
  ICEBERG_UNWRAP_OR_FAIL(auto spec1, PartitionSpec::Make(1, {field1}));

  auto base = CreateBaseMetadata(std::move(spec1));
  auto builder = TableMetadataBuilder::BuildFrom(base.get());

  ICEBERG_UNWRAP_OR_FAIL(auto spec2, PartitionSpec::Make(2, {field1, field2}));
  builder->AddPartitionSpec(std::move(spec2));

  ICEBERG_UNWRAP_OR_FAIL(auto metadata, builder->Build());
  ASSERT_EQ(metadata->partition_specs.size(), 2);

  // Remove one spec
  builder = TableMetadataBuilder::BuildFrom(metadata.get());
  builder->RemovePartitionSpecs({2});
  ICEBERG_UNWRAP_OR_FAIL(metadata, builder->Build());
  ASSERT_EQ(metadata->partition_specs.size(), 1);
  ASSERT_THAT(metadata->PartitionSpecById(2), IsError(ErrorKind::kNotFound));
}

TEST(TableMetadataBuilderTest, RemovePartitionSpecNotExist) {
  // Add multiple specs
  PartitionField field1(2, 4, "field1", Transform::Identity());
  PartitionField field2(3, 5, "field2", Transform::Identity());
  ICEBERG_UNWRAP_OR_FAIL(auto spec1, PartitionSpec::Make(1, {field1}));

  auto base = CreateBaseMetadata(std::move(spec1));
  auto builder = TableMetadataBuilder::BuildFrom(base.get());

  ICEBERG_UNWRAP_OR_FAIL(auto spec2, PartitionSpec::Make(2, {field1, field2}));
  builder->AddPartitionSpec(std::move(spec2));

  ICEBERG_UNWRAP_OR_FAIL(auto metadata, builder->Build());
  ASSERT_EQ(metadata->partition_specs.size(), 2);

  // Remove one non-existing spec
  builder = TableMetadataBuilder::BuildFrom(metadata.get());
  builder->RemovePartitionSpecs({3});
  ICEBERG_UNWRAP_OR_FAIL(metadata, builder->Build());
  ASSERT_EQ(metadata->partition_specs.size(), 2);

  // Remove all
  builder = TableMetadataBuilder::BuildFrom(metadata.get());
  builder->RemovePartitionSpecs({2, 3});
  ICEBERG_UNWRAP_OR_FAIL(metadata, builder->Build());
  ASSERT_EQ(metadata->partition_specs.size(), 1);
}

TEST(TableMetadataBuilderTest,
     SetDefaultPartitionSpecAfterRemoveNotConfusedByStaleIndex) {
  auto base = CreateBaseMetadata();
  auto builder = TableMetadataBuilder::BuildFrom(base.get());

  PartitionField data_field(2, 1000, "data", Transform::Identity());
  ICEBERG_UNWRAP_OR_FAIL(auto data_spec, PartitionSpec::Make(1, {data_field}));
  builder->AddPartitionSpec(std::move(data_spec));
  ICEBERG_UNWRAP_OR_FAIL(auto metadata, builder->Build());
  ASSERT_EQ(metadata->partition_specs.size(), 2);
  ASSERT_EQ(metadata->default_spec_id, 0);

  builder = TableMetadataBuilder::BuildFrom(metadata.get());
  builder->RemovePartitionSpecs({1});
  PartitionField ts_field(3, 1001, "ts", Transform::Identity());
  ICEBERG_UNWRAP_OR_FAIL(auto ts_spec, PartitionSpec::Make(1, {ts_field}));
  builder->SetDefaultPartitionSpec(std::move(ts_spec));

  ICEBERG_UNWRAP_OR_FAIL(auto rebuilt, builder->Build());
  ASSERT_EQ(rebuilt->partition_specs.size(), 2);
  EXPECT_EQ(rebuilt->default_spec_id, 1);
  ICEBERG_UNWRAP_OR_FAIL(auto default_spec, rebuilt->PartitionSpec());
  ASSERT_EQ(default_spec->fields().size(), 1);
  EXPECT_EQ(default_spec->fields()[0].source_id(), 3);
}

}  // namespace iceberg
