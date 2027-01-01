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
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include <gtest/gtest.h>
#include <nlohmann/json.hpp>

#include "iceberg/constants.h"
#include "iceberg/expression/literal.h"
#include "iceberg/json_serde_internal.h"
#include "iceberg/partition_field.h"
#include "iceberg/partition_spec.h"
#include "iceberg/schema.h"
#include "iceberg/schema_field.h"
#include "iceberg/snapshot.h"
#include "iceberg/sort_field.h"
#include "iceberg/sort_order.h"
#include "iceberg/statistics_file.h"
#include "iceberg/table_metadata.h"
#include "iceberg/test/matchers.h"
#include "iceberg/test/test_resource.h"
#include "iceberg/transform.h"
#include "iceberg/type.h"

namespace iceberg {

namespace {

void ReadTableMetadataExpectError(const std::string& file_name,
                                  const std::string& expected_error_substr) {
  auto result = ReadTableMetadataFromResource(file_name);
  ASSERT_FALSE(result.has_value()) << "Expected parsing to fail for " << file_name;
  EXPECT_THAT(result, HasErrorMessage(expected_error_substr));
}

void AssertSchema(const TableMetadata& metadata, const Schema& expected_schema) {
  auto schema = metadata.Schema();
  ASSERT_TRUE(schema.has_value());
  EXPECT_EQ(*(schema.value().get()), expected_schema);
}

void AssertSchemaById(const TableMetadata& metadata, int32_t schema_id,
                      const Schema& expected_schema) {
  auto schema = metadata.SchemaById(schema_id);
  ASSERT_TRUE(schema.has_value());
  EXPECT_EQ(*(schema.value().get()), expected_schema);
}

void AssertPartitionSpec(const TableMetadata& metadata,
                         const PartitionSpec& expected_spec) {
  auto partition_spec = metadata.PartitionSpec();
  ASSERT_TRUE(partition_spec.has_value());
  EXPECT_EQ(*(partition_spec.value().get()), expected_spec);
}

void AssertSortOrder(const TableMetadata& metadata,
                     const SortOrder& expected_sort_order) {
  auto sort_order = metadata.SortOrder();
  ASSERT_TRUE(sort_order.has_value());
  EXPECT_EQ(*(sort_order.value().get()), expected_sort_order);
}

void AssertSnapshot(const TableMetadata& metadata, const Snapshot& expected_snapshot) {
  auto snapshot = metadata.Snapshot();
  ASSERT_TRUE(snapshot.has_value());
  EXPECT_EQ(*snapshot.value(), expected_snapshot);
}

void AssertSnapshotById(const TableMetadata& metadata, int64_t snapshot_id,
                        const Snapshot& expected_snapshot) {
  auto snapshot = metadata.SnapshotById(snapshot_id);
  ASSERT_TRUE(snapshot.has_value());
  EXPECT_EQ(*snapshot.value(), expected_snapshot);
}

nlohmann::json HistoricalSortOrderWithDroppedFieldMetadataJson(
    int32_t default_sort_order_id) {
  nlohmann::json metadata_json = R"({
    "format-version": 2,
    "table-uuid": "test-uuid-1234",
    "location": "s3://bucket/test",
    "last-sequence-number": 0,
    "last-updated-ms": 0,
    "last-column-id": 2,
    "schemas": [
      {
        "type": "struct",
        "schema-id": 1,
        "fields": [
          {"id": 1, "name": "id", "type": "int", "required": true}
        ]
      }
    ],
    "current-schema-id": 1,
    "partition-specs": [{"spec-id": 0, "fields": []}],
    "default-spec-id": 0,
    "last-partition-id": 999,
    "sort-orders": [
      {"order-id": 1, "fields": [
        {"transform": "identity", "source-id": 1, "direction": "asc", "null-order": "nulls-first"},
        {"transform": "identity", "source-id": 2, "direction": "asc", "null-order": "nulls-first"}
      ]},
      {"order-id": 2, "fields": [
        {"transform": "identity", "source-id": 1, "direction": "asc", "null-order": "nulls-first"}
      ]}
    ],
    "properties": {},
    "current-snapshot-id": null,
    "refs": {},
    "snapshots": [],
    "statistics": [],
    "partition-statistics": [],
    "snapshot-log": [],
    "metadata-log": []
  })"_json;
  metadata_json["default-sort-order-id"] = default_sort_order_id;
  return metadata_json;
}

nlohmann::json RootManifestSnapshotJson() {
  return nlohmann::json::parse(R"({
    "snapshot-id": 1,
    "sequence-number": 1,
    "timestamp-ms": 1000,
    "root-manifest": "metadata/root.avro",
    "root-size-in-bytes": 4096,
    "summary": {"operation": "append"},
    "schema-id": 0,
    "first-row-id": 0,
    "added-rows": 10
  })");
}

void AssertTableCounterJsonIntegers(const TableMetadata& metadata, const char* field,
                                    int64_t TableMetadata::* member) {
  SCOPED_TRACE(field);
  ASSERT_TRUE(metadata.snapshots.empty());
  ICEBERG_UNWRAP_OR_FAIL(auto json, ToJson(metadata));
  for (const auto& invalid : std::vector<nlohmann::json>{
           10.5, 10.0, -0.5, true, "10", std::numeric_limits<uint64_t>::max(),
           nlohmann::json::parse("-9223372036854775809")}) {
    SCOPED_TRACE(invalid.dump());
    json[field] = invalid;
    auto result = TableMetadataFromJson(json);
    EXPECT_THAT(result, IsError(ErrorKind::kJsonParseError));
    EXPECT_THAT(result, HasErrorMessage(field));
  }
  for (int64_t value : {int64_t{-1}, int64_t{0}, std::numeric_limits<int64_t>::max()}) {
    json[field] = value;
    ICEBERG_UNWRAP_OR_FAIL(auto parsed, TableMetadataFromJson(json));
    EXPECT_EQ((*parsed).*member, value);
  }
}

nlohmann::json V1MetadataWithoutPartitionFieldIdsJson() {
  return R"({
    "format-version": 1,
    "table-uuid": "d20125c8-7284-442c-9aea-15fee620737c",
    "location": "s3://bucket/test/location",
    "last-updated-ms": 1602638573874,
    "last-column-id": 2,
    "schema": {
      "type": "struct",
      "schema-id": 0,
      "fields": [
        {"id": 1, "name": "x", "type": "long", "required": true},
        {"id": 2, "name": "y", "type": "long", "required": true}
      ]
    },
    "partition-spec": [
      {"name": "x", "transform": "identity", "source-id": 1},
      {"name": "y_bucket", "transform": "bucket[16]", "source-id": 2}
    ],
    "partition-specs": [
      {"spec-id": 0, "fields": [
        {"name": "x", "transform": "identity", "source-id": 1}
      ]},
      {"spec-id": 1, "fields": [
        {"name": "x", "transform": "identity", "source-id": 1},
        {"name": "y_bucket", "transform": "bucket[16]", "source-id": 2}
      ]}
    ],
    "default-spec-id": 1
  })"_json;
}

}  // namespace

TEST(MetadataSerdeTest, DeserializeV1Valid) {
  ICEBERG_UNWRAP_OR_FAIL(auto metadata,
                         ReadTableMetadataFromResource("TableMetadataV1Valid.json"));

  auto expected_schema = std::make_shared<Schema>(
      std::vector<SchemaField>{SchemaField::MakeRequired(1, "x", int64()),
                               SchemaField::MakeRequired(2, "y", int64(), "comment"),
                               SchemaField::MakeRequired(3, "z", int64())});

  auto expected_spec_result = PartitionSpec::Make(
      /*spec_id=*/0,
      std::vector<PartitionField>{PartitionField(/*source_id=*/1, /*field_id=*/1000, "x",
                                                 Transform::Identity())});
  ASSERT_TRUE(expected_spec_result.has_value());
  auto expected_spec =
      std::shared_ptr<PartitionSpec>(std::move(expected_spec_result.value()));

  TableMetadata expected{
      .format_version = 1,
      .table_uuid = "d20125c8-7284-442c-9aea-15fee620737c",
      .location = "s3://bucket/test/location",
      .last_sequence_number = 0,
      .last_updated_ms = TimePointMsFromUnixMs(1602638573874),
      .last_column_id = 3,
      .schemas = {expected_schema},
      .current_schema_id = Schema::kInitialSchemaId,
      .partition_specs = {expected_spec},
      .default_spec_id = 0,
      .last_partition_id = 1000,
      .current_snapshot_id = -1,
      .sort_orders = {SortOrder::Unsorted()},
      .default_sort_order_id = 0,
      .next_row_id = 0,
  };

  ASSERT_EQ(*metadata, expected);
  AssertSchema(*metadata, *expected_schema);
  AssertPartitionSpec(*metadata, *expected_spec);
  ASSERT_FALSE(metadata->Snapshot().has_value());
}

TEST(MetadataSerdeTest, SerializeV1LegacyPartitionSpecAsFields) {
  ICEBERG_UNWRAP_OR_FAIL(auto metadata,
                         ReadTableMetadataFromResource("TableMetadataV1Valid.json"));
  ICEBERG_UNWRAP_OR_FAIL(auto expected_spec, metadata->PartitionSpec());
  ICEBERG_UNWRAP_OR_FAIL(auto json, ToJson(*metadata));

  ASSERT_TRUE(json.contains("partition-spec"));
  EXPECT_TRUE(json.at("partition-spec").is_array());

  json.erase("partition-specs");
  ICEBERG_UNWRAP_OR_FAIL(auto reparsed, TableMetadataFromJson(json));
  AssertPartitionSpec(*reparsed, *expected_spec);
}

TEST(MetadataSerdeTest, DeserializeV1PartitionSpecsWithoutFieldIds) {
  ICEBERG_UNWRAP_OR_FAIL(auto metadata,
                         TableMetadataFromJson(V1MetadataWithoutPartitionFieldIdsJson()));

  // IDs restart at 1000 in each spec.
  ICEBERG_UNWRAP_OR_FAIL(
      auto expected_historical_spec,
      PartitionSpec::Make(/*spec_id=*/0, {PartitionField(/*source_id=*/1,
                                                         /*field_id=*/1000, "x",
                                                         Transform::Identity())}));
  ICEBERG_UNWRAP_OR_FAIL(
      auto expected_default_spec,
      PartitionSpec::Make(
          /*spec_id=*/1,
          {PartitionField(/*source_id=*/1, /*field_id=*/1000, "x", Transform::Identity()),
           PartitionField(/*source_id=*/2, /*field_id=*/1001, "y_bucket",
                          Transform::Bucket(16))}));

  ICEBERG_UNWRAP_OR_FAIL(auto historical_spec, metadata->PartitionSpecById(0));
  EXPECT_EQ(*historical_spec, *expected_historical_spec);
  AssertPartitionSpec(*metadata, *expected_default_spec);
  EXPECT_EQ(metadata->last_partition_id, 1001);

  // The restored IDs are persisted when the metadata is written back.
  ICEBERG_UNWRAP_OR_FAIL(auto json, ToJson(*metadata));
  EXPECT_EQ(json["partition-specs"][0]["fields"][0]["field-id"], 1000);
  EXPECT_EQ(json["partition-specs"][1]["fields"][0]["field-id"], 1000);
  EXPECT_EQ(json["partition-specs"][1]["fields"][1]["field-id"], 1001);
}

TEST(MetadataSerdeTest, DeserializeV1LegacyPartitionSpecWithoutFieldIds) {
  auto json = V1MetadataWithoutPartitionFieldIdsJson();
  json.erase("partition-specs");
  ICEBERG_UNWRAP_OR_FAIL(auto metadata, TableMetadataFromJson(json));

  ICEBERG_UNWRAP_OR_FAIL(
      auto expected_spec,
      PartitionSpec::Make(
          PartitionSpec::kInitialSpecId,
          {PartitionField(/*source_id=*/1, /*field_id=*/1000, "x", Transform::Identity()),
           PartitionField(/*source_id=*/2, /*field_id=*/1001, "y_bucket",
                          Transform::Bucket(16))}));
  AssertPartitionSpec(*metadata, *expected_spec);
  EXPECT_EQ(metadata->last_partition_id, 1001);
}

TEST(MetadataSerdeTest, DeserializeV1RejectsPartiallyMissingPartitionFieldIds) {
  struct TestCase {
    size_t position;
    int32_t field_id;
  };
  // Only one of the two fields has an ID. The spec is rejected even if that ID would not
  // collide with the ID restored for the other field.
  const std::vector<TestCase> test_cases = {
      {.position = 1, .field_id = 1000},
      {.position = 1, .field_id = 1001},
      {.position = 0, .field_id = 1001},
      // An explicit -1 is not a missing ID.
      {.position = 0, .field_id = -1},
  };
  constexpr std::string_view kExpectedError = "missing field IDs: 1 missing of 2 fields";

  for (const auto& [position, field_id] : test_cases) {
    SCOPED_TRACE("position=" + std::to_string(position) +
                 ", field-id=" + std::to_string(field_id));
    auto json = V1MetadataWithoutPartitionFieldIdsJson();
    json["partition-specs"][1]["fields"][position]["field-id"] = field_id;
    auto result = TableMetadataFromJson(json);
    EXPECT_THAT(result, IsError(ErrorKind::kJsonParseError));
    EXPECT_THAT(result, HasErrorMessage(kExpectedError));

    auto legacy_json = V1MetadataWithoutPartitionFieldIdsJson();
    legacy_json.erase("partition-specs");
    legacy_json["partition-spec"][position]["field-id"] = field_id;
    auto legacy_result = TableMetadataFromJson(legacy_json);
    EXPECT_THAT(legacy_result, IsError(ErrorKind::kJsonParseError));
    EXPECT_THAT(legacy_result, HasErrorMessage(kExpectedError));
  }
}

TEST(MetadataSerdeTest, DeserializeV1RejectsNonArrayPartitionFields) {
  constexpr std::string_view kExpectedError =
      "Cannot parse partition fields from non-array (JSON value of type object)";

  auto json = V1MetadataWithoutPartitionFieldIdsJson();
  const nlohmann::json object_fields = {{"b", json["partition-spec"][0]},
                                        {"a", json["partition-spec"][1]}};
  json["partition-specs"][1]["fields"] = object_fields;
  auto result = TableMetadataFromJson(json);
  EXPECT_THAT(result, IsError(ErrorKind::kJsonParseError));
  EXPECT_THAT(result, HasErrorMessage(kExpectedError));

  auto legacy_json = V1MetadataWithoutPartitionFieldIdsJson();
  legacy_json.erase("partition-specs");
  legacy_json["partition-spec"] = object_fields;
  auto legacy_result = TableMetadataFromJson(legacy_json);
  EXPECT_THAT(legacy_result, IsError(ErrorKind::kJsonParseError));
  EXPECT_THAT(legacy_result, HasErrorMessage(kExpectedError));
}

TEST(MetadataSerdeTest, DeserializeV2RejectsPartitionSpecsWithoutFieldIds) {
  auto json = V1MetadataWithoutPartitionFieldIdsJson();
  json["format-version"] = 2;
  json["last-sequence-number"] = 0;
  json["schemas"] = nlohmann::json::array({json["schema"]});
  json["current-schema-id"] = 0;
  json["last-partition-id"] = 1001;
  json["sort-orders"] = R"([{"order-id": 0, "fields": []}])"_json;
  json["default-sort-order-id"] = 0;

  auto& specs = json["partition-specs"];
  // The default spec has IDs, so only the historical spec is invalid.
  specs[1]["fields"][0]["field-id"] = 1000;
  specs[1]["fields"][1]["field-id"] = 1001;
  auto result = TableMetadataFromJson(json);
  EXPECT_THAT(result, IsError(ErrorKind::kJsonParseError));
  EXPECT_THAT(result, HasErrorMessage("Missing 'field-id'"));

  specs[0]["fields"][0]["field-id"] = 1000;
  EXPECT_THAT(TableMetadataFromJson(json), IsOk());
}

TEST(MetadataSerdeTest, DeserializeV2Valid) {
  ICEBERG_UNWRAP_OR_FAIL(auto metadata,
                         ReadTableMetadataFromResource("TableMetadataV2Valid.json"));

  auto expected_schema_1 = std::make_shared<Schema>(
      std::vector<SchemaField>{SchemaField(/*field_id=*/1, "x", int64(),
                                           /*optional=*/false)},
      /*schema_id=*/0);

  ICEBERG_UNWRAP_OR_FAIL(
      std::shared_ptr<Schema> expected_schema_2,
      Schema::Make(
          std::vector<SchemaField>{SchemaField::MakeRequired(1, "x", int64()),
                                   SchemaField::MakeRequired(2, "y", int64(), "comment"),
                                   SchemaField::MakeRequired(3, "z", int64())},
          /*schema_id=*/1,
          /*identifier_field_ids=*/std::vector<int32_t>{1, 2}));

  auto expected_spec_result = PartitionSpec::Make(
      /*spec_id=*/0,
      std::vector<PartitionField>{PartitionField(/*source_id=*/1, /*field_id=*/1000, "x",
                                                 Transform::Identity())});
  ASSERT_TRUE(expected_spec_result.has_value());
  auto expected_spec =
      std::shared_ptr<PartitionSpec>(std::move(expected_spec_result.value()));

  ICEBERG_UNWRAP_OR_FAIL(
      auto sort_order,
      SortOrder::Make(*expected_schema_2,
                      /*order_id=*/3,
                      std::vector<SortField>{
                          SortField(/*source_id=*/2, Transform::Identity(),
                                    SortDirection::kAscending, NullOrder::kFirst),
                          SortField(/*source_id=*/3, Transform::Bucket(4),
                                    SortDirection::kDescending, NullOrder::kLast)}));

  auto expected_sort_order = std::shared_ptr<SortOrder>(std::move(sort_order));

  auto expected_snapshot_1 = std::make_shared<Snapshot>(Snapshot{
      .snapshot_id = 3051729675574597004,
      .sequence_number = 0,
      .timestamp_ms = TimePointMsFromUnixMs(1515100955770),
      .manifest_list = "s3://a/b/1.avro",
      .summary = {{"operation", "append"}},
  });

  auto expected_snapshot_2 = std::make_shared<Snapshot>(Snapshot{
      .snapshot_id = 3055729675574597004,
      .parent_snapshot_id = 3051729675574597004,
      .sequence_number = 1,
      .timestamp_ms = TimePointMsFromUnixMs(1555100955770),
      .manifest_list = "s3://a/b/2.avro",
      .summary = {{"operation", "append"}},
      .schema_id = 1,
  });

  TableMetadata expected{
      .format_version = 2,
      .table_uuid = "9c12d441-03fe-4693-9a96-a0705ddf69c1",
      .location = "s3://bucket/test/location",
      .last_sequence_number = 34,
      .last_updated_ms = TimePointMsFromUnixMs(1602638573590),
      .last_column_id = 3,
      .schemas = {expected_schema_1, expected_schema_2},
      .current_schema_id = 1,
      .partition_specs = {expected_spec},
      .default_spec_id = 0,
      .last_partition_id = 1000,
      .current_snapshot_id = 3055729675574597004,
      .snapshots = {expected_snapshot_1, expected_snapshot_2},
      .snapshot_log = {SnapshotLogEntry{
                           .timestamp_ms = TimePointMsFromUnixMs(1515100955770),
                           .snapshot_id = 3051729675574597004},
                       SnapshotLogEntry{
                           .timestamp_ms = TimePointMsFromUnixMs(1555100955770),
                           .snapshot_id = 3055729675574597004}},
      .sort_orders = {expected_sort_order},
      .default_sort_order_id = 3,
      .refs = {{"main", std::make_shared<SnapshotRef>(
                            SnapshotRef{.snapshot_id = 3055729675574597004,
                                        .retention = SnapshotRef::Branch{}})}},
      .next_row_id = 0,
  };

  ASSERT_EQ(*metadata, expected);
  AssertSchema(*metadata, *expected_schema_2);
  AssertSchemaById(*metadata, 0, *expected_schema_1);
  AssertSchemaById(*metadata, 1, *expected_schema_2);
  AssertPartitionSpec(*metadata, *expected_spec);
  AssertSortOrder(*metadata, *expected_sort_order);
  AssertSnapshot(*metadata, *expected_snapshot_2);
  AssertSnapshotById(*metadata, 3051729675574597004, *expected_snapshot_1);
  AssertSnapshotById(*metadata, 3055729675574597004, *expected_snapshot_2);
}

TEST(MetadataSerdeTest, DeserializeV2ValidMinimal) {
  ICEBERG_UNWRAP_OR_FAIL(
      auto metadata, ReadTableMetadataFromResource("TableMetadataV2ValidMinimal.json"));

  auto expected_schema = std::make_shared<Schema>(
      std::vector<SchemaField>{SchemaField::MakeRequired(1, "x", int64()),
                               SchemaField::MakeRequired(2, "y", int64(), "comment"),
                               SchemaField::MakeRequired(3, "z", int64())},
      /*schema_id=*/0);

  auto expected_spec_result = PartitionSpec::Make(
      /*spec_id=*/0,
      std::vector<PartitionField>{PartitionField(/*source_id=*/1, /*field_id=*/1000, "x",
                                                 Transform::Identity())});
  ASSERT_TRUE(expected_spec_result.has_value());
  auto expected_spec =
      std::shared_ptr<PartitionSpec>(std::move(expected_spec_result.value()));

  ICEBERG_UNWRAP_OR_FAIL(
      auto sort_order,
      SortOrder::Make(*expected_schema,
                      /*order_id=*/3,
                      std::vector<SortField>{
                          SortField(/*source_id=*/2, Transform::Identity(),
                                    SortDirection::kAscending, NullOrder::kFirst),
                          SortField(/*source_id=*/3, Transform::Bucket(4),
                                    SortDirection::kDescending, NullOrder::kLast),
                      }));

  auto expected_sort_order = std::shared_ptr<SortOrder>(std::move(sort_order));

  TableMetadata expected{
      .format_version = 2,
      .table_uuid = "9c12d441-03fe-4693-9a96-a0705ddf69c1",
      .location = "s3://bucket/test/location",
      .last_sequence_number = 34,
      .last_updated_ms = TimePointMsFromUnixMs(1602638573590),
      .last_column_id = 3,
      .schemas = {expected_schema},
      .current_schema_id = 0,
      .partition_specs = {expected_spec},
      .default_spec_id = 0,
      .last_partition_id = 1000,
      .current_snapshot_id = -1,
      .sort_orders = {expected_sort_order},
      .default_sort_order_id = 3,
      .next_row_id = 0,
  };

  ASSERT_EQ(*metadata, expected);
  AssertSchema(*metadata, *expected_schema);
  AssertPartitionSpec(*metadata, *expected_spec);
  AssertSortOrder(*metadata, *expected_sort_order);
  ASSERT_FALSE(metadata->Snapshot().has_value());
}

TEST(MetadataSerdeTest, RejectsFractionalSchemaAndDefaultSpecIds) {
  ICEBERG_UNWRAP_OR_FAIL(
      auto metadata, ReadTableMetadataFromResource("TableMetadataV2ValidMinimal.json"));
  ICEBERG_UNWRAP_OR_FAIL(auto valid_json, ToJson(*metadata));
  ASSERT_THAT(TableMetadataFromJson(valid_json), IsOk());

  for (const auto* key : {"current-schema-id", "default-spec-id"}) {
    SCOPED_TRACE(key);
    auto invalid_json = valid_json;
    invalid_json[key] = 0.5;

    auto result = TableMetadataFromJson(invalid_json);
    EXPECT_THAT(result, IsError(ErrorKind::kJsonParseError));
    EXPECT_THAT(result, HasErrorMessage(key));
    EXPECT_THAT(result, HasErrorMessage("must be an integer"));
  }
}

TEST(MetadataSerdeTest, DeserializeStatisticsFiles) {
  ICEBERG_UNWRAP_OR_FAIL(
      auto metadata, ReadTableMetadataFromResource("TableMetadataStatisticsFiles.json"));

  auto expected_schema = std::make_shared<Schema>(
      std::vector<SchemaField>{SchemaField(/*field_id=*/1, "x", int64(),
                                           /*optional=*/false)},
      /*schema_id=*/0);

  auto expected_spec_result =
      PartitionSpec::Make(/*spec_id=*/0, std::vector<PartitionField>{});
  ASSERT_TRUE(expected_spec_result.has_value());
  auto expected_spec =
      std::shared_ptr<PartitionSpec>(std::move(expected_spec_result.value()));

  auto expected_snapshot = std::make_shared<Snapshot>(Snapshot{
      .snapshot_id = 3055729675574597004,
      .sequence_number = 1,
      .timestamp_ms = TimePointMsFromUnixMs(1555100955770),
      .manifest_list = "s3://a/b/2.avro",
      .summary = {{"operation", "append"}},
      .schema_id = 0,
  });

  auto expected_stats_file = std::make_shared<StatisticsFile>(StatisticsFile{
      .snapshot_id = 3055729675574597004,
      .path = "s3://a/b/stats.puffin",
      .file_size_in_bytes = 413,
      .file_footer_size_in_bytes = 42,
      .blob_metadata =
          {
              BlobMetadata{
                  .type = "ndv",
                  .source_snapshot_id = 3055729675574597004,
                  .source_snapshot_sequence_number = 1,
                  .fields = {1},
                  .properties = {},
              },
          },
  });

  TableMetadata expected{
      .format_version = 2,
      .table_uuid = "9c12d441-03fe-4693-9a96-a0705ddf69c1",
      .location = "s3://bucket/test/location",
      .last_sequence_number = 34,
      .last_updated_ms = TimePointMsFromUnixMs(1602638573590),
      .last_column_id = 3,
      .schemas = {expected_schema},
      .current_schema_id = 0,
      .partition_specs = {expected_spec},
      .default_spec_id = 0,
      .last_partition_id = 1000,
      .properties = {},
      .current_snapshot_id = 3055729675574597004,
      .snapshots = {expected_snapshot},
      .snapshot_log = {},
      .metadata_log = {},
      .sort_orders = {SortOrder::Unsorted()},
      .default_sort_order_id = 0,
      .refs = {{"main", std::make_shared<SnapshotRef>(
                            SnapshotRef{.snapshot_id = 3055729675574597004,
                                        .retention = SnapshotRef::Branch{}})}},
      .statistics = {expected_stats_file},
      .partition_statistics = {},
      .next_row_id = 0,
  };

  ASSERT_EQ(*metadata, expected);
}

TEST(MetadataSerdeTest, DeserializePartitionStatisticsFiles) {
  ICEBERG_UNWRAP_OR_FAIL(
      auto metadata,
      ReadTableMetadataFromResource("TableMetadataPartitionStatisticsFiles.json"));

  TableMetadata expected{
      .format_version = 2,
      .table_uuid = "9c12d441-03fe-4693-9a96-a0705ddf69c1",
      .location = "s3://bucket/test/location",
      .last_sequence_number = 34,
      .last_updated_ms = TimePointMsFromUnixMs(1602638573590),
      .last_column_id = 3,
      .schemas = {std::make_shared<Schema>(
          std::vector<SchemaField>{SchemaField(/*field_id=*/1, "x", int64(),
                                               /*optional=*/false)},
          /*schema_id=*/0)},
      .current_schema_id = 0,
      .partition_specs = {PartitionSpec::Unpartitioned()},
      .default_spec_id = 0,
      .last_partition_id = 1000,
      .properties = {},
      .current_snapshot_id = 3055729675574597004,
      .snapshots = {std::make_shared<Snapshot>(Snapshot{
          .snapshot_id = 3055729675574597004,
          .sequence_number = 1,
          .timestamp_ms = TimePointMsFromUnixMs(1555100955770),
          .manifest_list = "s3://a/b/2.avro",
          .summary = {{"operation", "append"}},
          .schema_id = 0,
      })},
      .snapshot_log = {},
      .metadata_log = {},
      .sort_orders = {SortOrder::Unsorted()},
      .default_sort_order_id = 0,
      .refs = {{"main", std::make_shared<SnapshotRef>(
                            SnapshotRef{.snapshot_id = 3055729675574597004,
                                        .retention = SnapshotRef::Branch{}})}},
      .statistics = {},
      .partition_statistics = {std::make_shared<PartitionStatisticsFile>(
          PartitionStatisticsFile{.snapshot_id = 3055729675574597004,
                                  .path = "s3://a/b/partition-stats.parquet",
                                  .file_size_in_bytes = 43})},
      .next_row_id = 0,
  };

  ASSERT_EQ(*metadata, expected);
}

TEST(MetadataSerdeTest, V3DefaultValuesRoundTrip) {
  // Full TableMetadata path: a v3 schema field's initial/write defaults parse correctly
  // (the v3 gate in Schema::Validate is satisfied) and survive a ToJson/FromJson round
  // trip. The fixture's field is `x: long` with initial-default 1 and write-default 1.
  ICEBERG_UNWRAP_OR_FAIL(
      auto metadata, ReadTableMetadataFromResource("TableMetadataV3ValidMinimal.json"));
  auto schema_result = metadata->Schema();
  ASSERT_TRUE(schema_result.has_value());
  const auto& field = schema_result.value()->fields()[0];
  ASSERT_NE(field.initial_default(), nullptr);
  EXPECT_EQ(*field.initial_default(), Literal::Long(1));
  ASSERT_NE(field.write_default(), nullptr);
  EXPECT_EQ(*field.write_default(), Literal::Long(1));

  ICEBERG_UNWRAP_OR_FAIL(auto json, ToJson(*metadata));
  ICEBERG_UNWRAP_OR_FAIL(auto reparsed, TableMetadataFromJson(json));
  EXPECT_EQ(*reparsed, *metadata);
}

TEST(MetadataSerdeTest, V2SequenceBoundRejectsInvalidJsonIntegers) {
  ICEBERG_UNWRAP_OR_FAIL(
      auto metadata, ReadTableMetadataFromResource("TableMetadataV2ValidMinimal.json"));
  AssertTableCounterJsonIntegers(*metadata, "last-sequence-number",
                                 &TableMetadata::last_sequence_number);
}

TEST(MetadataSerdeTest, V3SequenceAndRowIdBoundsRejectInvalidJsonIntegers) {
  ICEBERG_UNWRAP_OR_FAIL(
      auto metadata, ReadTableMetadataFromResource("TableMetadataV3ValidMinimal.json"));
  AssertTableCounterJsonIntegers(*metadata, "last-sequence-number",
                                 &TableMetadata::last_sequence_number);
  AssertTableCounterJsonIntegers(*metadata, "next-row-id", &TableMetadata::next_row_id);
}

TEST(MetadataSerdeTest, RejectsInvalidTableMetadataIntegers) {
  ICEBERG_UNWRAP_OR_FAIL(
      auto metadata, ReadTableMetadataFromResource("TableMetadataV2ValidMinimal.json"));
  ICEBERG_UNWRAP_OR_FAIL(auto json, ToJson(*metadata));
  auto check_field = [&](const char* field, uint64_t overflow) {
    SCOPED_TRACE(field);
    for (const auto& value : std::vector<nlohmann::json>{0.5, true, overflow}) {
      SCOPED_TRACE(value.dump());
      auto invalid = json;
      invalid[field] = value;
      auto result = TableMetadataFromJson(invalid);
      EXPECT_THAT(result, IsError(ErrorKind::kJsonParseError));
      EXPECT_THAT(result, HasErrorMessage(field));
    }
  };
  for (const auto* field :
       {"last-column-id", "last-partition-id", "default-sort-order-id"}) {
    check_field(field, uint64_t{1} << 31);
  }
  for (const auto* field : {"current-snapshot-id", "last-updated-ms"}) {
    check_field(field, uint64_t{1} << 63);
  }
}

TEST(MetadataSerdeTest, RejectsV4BeforeEnablement) {
  ReadTableMetadataExpectError("TableMetadataV4ValidMinimal.json",
                               "Cannot read unsupported version: 4");
}

TEST(MetadataSerdeTest, V4OptionalLocation) {
  ICEBERG_UNWRAP_OR_FAIL(
      auto metadata, ReadTableMetadataFromResource("TableMetadataV3ValidMinimal.json"));
  metadata->format_version = 4;
  ICEBERG_UNWRAP_OR_FAIL(auto located, ToJson(*metadata));
  EXPECT_EQ(located.at("location"), metadata->location);
  EXPECT_THAT(TableLocationFromJson(located, 4),
              HasValue(testing::Eq(metadata->location)));

  metadata->location.clear();
  ICEBERG_UNWRAP_OR_FAIL(auto unlocated, ToJson(*metadata));
  EXPECT_FALSE(unlocated.contains("location"));
  EXPECT_THAT(TableLocationFromJson(unlocated, 4), HasValue(testing::Eq("")));
  unlocated["location"] = nullptr;
  EXPECT_THAT(TableLocationFromJson(unlocated, 4), HasValue(testing::Eq("")));
  unlocated["location"] = "";
  EXPECT_THAT(TableLocationFromJson(unlocated, 4), IsError(ErrorKind::kJsonParseError));
}

TEST(MetadataSerdeTest, EarlierVersionsRequireLocation) {
  ICEBERG_UNWRAP_OR_FAIL(
      auto metadata, ReadTableMetadataFromResource("TableMetadataV2ValidMinimal.json"));
  metadata->location.clear();
  for (int version : {1, 2, 3}) {
    SCOPED_TRACE(version);
    metadata->format_version = version;
    ICEBERG_UNWRAP_OR_FAIL(auto json, ToJson(*metadata));
    EXPECT_EQ(json.at("location"), "");
    ICEBERG_UNWRAP_OR_FAIL(auto parsed, TableMetadataFromJson(json));
    EXPECT_TRUE(parsed->location.empty());
    json.erase("location");
    EXPECT_THAT(TableMetadataFromJson(json), HasErrorMessage("Missing 'location'"));
    json["location"] = nullptr;
    EXPECT_THAT(TableMetadataFromJson(json), HasErrorMessage("Missing 'location'"));
  }
}

TEST(MetadataSerdeTest, SerializationRejectsNullSnapshots) {
  auto snapshot_json = RootManifestSnapshotJson();
  snapshot_json.erase("root-manifest");
  snapshot_json.erase("root-size-in-bytes");
  snapshot_json["manifest-list"] = "s3://bucket/metadata/legacy.avro";
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, SnapshotFromJson(snapshot_json));
  auto valid = std::shared_ptr<Snapshot>(std::move(snapshot));
  for (int version : {1, 2, 3, 4}) {
    SCOPED_TRACE(version);
    ICEBERG_UNWRAP_OR_FAIL(
        auto metadata, ReadTableMetadataFromResource("TableMetadataV2ValidMinimal.json"));
    metadata->format_version = version;
    for (bool null_first : {false, true}) {
      metadata->snapshots = null_first
                                ? std::vector<std::shared_ptr<Snapshot>>{nullptr, valid}
                                : std::vector<std::shared_ptr<Snapshot>>{valid, nullptr};
      auto result = ToJson(*metadata);
      EXPECT_THAT(result, IsError(ErrorKind::kInvalidArgument));
      EXPECT_THAT(result, HasErrorMessage("Cannot write null snapshot"));
    }
  }
}

TEST(MetadataSerdeTest, ValidatesV4SnapshotCounters) {
  auto json = RootManifestSnapshotJson();
  json["first-row-id"] = 100;
  ICEBERG_UNWRAP_OR_FAIL(auto snapshot, SnapshotFromJson(json));
  TableMetadata metadata;
  metadata.format_version = 4;
  metadata.table_uuid = "9c12d441-03fe-4693-9a96-a0705ddf69c1";
  metadata.location = "s3://bucket/table";
  metadata.current_snapshot_id = kInvalidSnapshotId;
  metadata.snapshots.emplace_back(std::move(snapshot));

  metadata.last_sequence_number = 0;
  metadata.next_row_id = 110;
  EXPECT_THAT(metadata.Validate(), HasErrorMessage("last-sequence-number"));
  metadata.last_sequence_number = 1;
  metadata.next_row_id = 99;
  EXPECT_THAT(metadata.Validate(), HasErrorMessage("next-row-id"));

  // Added rows may overestimate assignments, and expired snapshots may have
  // advanced the counters.
  for (int64_t sequence : {1, 2}) {
    for (int64_t next_row_id : {100, 105, 120}) {
      SCOPED_TRACE(sequence);
      SCOPED_TRACE(next_row_id);
      metadata.last_sequence_number = sequence;
      metadata.next_row_id = next_row_id;
      EXPECT_THAT(metadata.Validate(), IsOk());
    }
  }
}

TEST(MetadataSerdeTest, V4RejectsInvalidSnapshotRoots) {
  for (const auto* field :
       {"root-size-in-bytes", "sequence-number", "first-row-id", "added-rows"}) {
    for (bool missing : {false, true}) {
      SCOPED_TRACE(field);
      SCOPED_TRACE(missing);
      auto json = RootManifestSnapshotJson();
      if (missing) {
        json.erase(field);
      } else {
        json[field] = -1;
      }
      ICEBERG_UNWRAP_OR_FAIL(auto snapshot, SnapshotFromJson(json));
      EXPECT_THAT(snapshot->Validate(), HasErrorMessage(field));
    }
  }
}

TEST(MetadataSerdeTest, SnapshotValidationUsesTableFormatVersion) {
  ICEBERG_UNWRAP_OR_FAIL(std::shared_ptr<Snapshot> root,
                         SnapshotFromJson(RootManifestSnapshotJson()));
  EXPECT_THAT(root->Validate(), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(std::shared_ptr<Snapshot> legacy, SnapshotFromJson(R"({
    "snapshot-id": 2, "timestamp-ms": 1000,
    "manifest-list": "s3://bucket/metadata/legacy.avro"
  })"_json));
  TableMetadata metadata{};
  metadata.table_uuid = "9c12d441-03fe-4693-9a96-a0705ddf69c1";
  metadata.location = "s3://bucket/table";
  metadata.current_snapshot_id = kInvalidSnapshotId;
  metadata.next_row_id = 10;
  for (int8_t version : {1, 2, 3, 4}) {
    SCOPED_TRACE(version);
    metadata.format_version = version;
    metadata.last_sequence_number = version == 1 ? 0 : 1;
    metadata.snapshots = {legacy};
    EXPECT_THAT(metadata.Validate(), IsOk());
    metadata.snapshots.push_back(root);
    auto status = metadata.Validate();
    if (version < kMinFormatVersionRootManifest) {
      EXPECT_THAT(status, IsError(ErrorKind::kValidationFailed));
      EXPECT_THAT(status, HasErrorMessage("root-manifest requires format version"));
    } else {
      EXPECT_THAT(status, IsOk());
    }
  }
}

TEST(MetadataSerdeTest, DeserializeUnsupportedVersion) {
  ReadTableMetadataExpectError("TableMetadataUnsupportedVersion.json",
                               "Cannot read unsupported version");
}

TEST(MetadataSerdeTest, StatsFieldsPreventMetadataWrites) {
  ICEBERG_UNWRAP_OR_FAIL(
      auto metadata, ReadTableMetadataFromResource("TableMetadataV3ValidMinimal.json"));
  ICEBERG_UNWRAP_OR_FAIL(auto json, ToJson(*metadata));
  json["last-column-id"] = 4;
  for (const auto* type : {"partition-value", "future-value"}) {
    SCOPED_TRACE(type);
    json["stats-fields"] = nlohmann::json::array(
        {{{"field-id", 4}, {"type", type}, {"partition-field-id", 1000}}});
    ICEBERG_UNWRAP_OR_FAIL(auto parsed, TableMetadataFromJson(json));
    EXPECT_THAT(ToJson(*parsed), IsError(ErrorKind::kNotSupported));
    EXPECT_THAT(ToJson(*parsed), HasErrorMessage("stats-fields"));
    auto builder = TableMetadataBuilder::BuildFrom(parsed.get());
    EXPECT_THAT(builder->Build(), IsError(ErrorKind::kNotSupported));
  }
}

TEST(MetadataSerdeTest, EmptyStatsFieldsAllowMetadataWrites) {
  ICEBERG_UNWRAP_OR_FAIL(
      auto metadata, ReadTableMetadataFromResource("TableMetadataV3ValidMinimal.json"));
  ICEBERG_UNWRAP_OR_FAIL(auto json, ToJson(*metadata));
  for (const auto& value : {nlohmann::json(nullptr), nlohmann::json::array()}) {
    SCOPED_TRACE(value.dump());
    json["stats-fields"] = value;
    ICEBERG_UNWRAP_OR_FAIL(auto parsed, TableMetadataFromJson(json));
    EXPECT_THAT(ToJson(*parsed), IsOk());
    EXPECT_THAT(TableMetadataBuilder::BuildFrom(parsed.get())->Build(), IsOk());
  }
}

TEST(MetadataSerdeTest, StatsFieldsRequireAnArray) {
  ICEBERG_UNWRAP_OR_FAIL(
      auto metadata, ReadTableMetadataFromResource("TableMetadataV3ValidMinimal.json"));
  ICEBERG_UNWRAP_OR_FAIL(auto json, ToJson(*metadata));
  for (const auto& value : {nlohmann::json::object(), nlohmann::json("fields"),
                            nlohmann::json(true), nlohmann::json(1)}) {
    SCOPED_TRACE(value.dump());
    json["stats-fields"] = value;
    EXPECT_THAT(TableMetadataFromJson(json), IsError(ErrorKind::kJsonParseError));
  }
}

TEST(MetadataSerdeTest, RejectsNarrowedFormatVersions) {
  for (const auto* resource : {"TableMetadataV1Valid.json", "TableMetadataV2Valid.json",
                               "TableMetadataV3ValidMinimal.json"}) {
    SCOPED_TRACE(resource);
    ICEBERG_UNWRAP_OR_FAIL(auto metadata, ReadTableMetadataFromResource(resource));
    ICEBERG_UNWRAP_OR_FAIL(auto valid_json, ToJson(*metadata));
    ASSERT_THAT(TableMetadataFromJson(valid_json), IsOk());
    const int64_t version = metadata->format_version;
    for (int64_t invalid_version :
         {version + 256, version - 256, version + int64_t{4294967296LL}}) {
      SCOPED_TRACE(invalid_version);
      auto invalid_json = valid_json;
      invalid_json["format-version"] = invalid_version;
      auto result = TableMetadataFromJson(invalid_json);
      EXPECT_THAT(result, IsError(ErrorKind::kJsonParseError));
      EXPECT_THAT(result, HasErrorMessage("'format-version' integer is out of range"));
    }
  }
}

TEST(MetadataSerdeTest, RejectsNonIntegerFormatVersions) {
  ICEBERG_UNWRAP_OR_FAIL(
      auto metadata, ReadTableMetadataFromResource("TableMetadataV2ValidMinimal.json"));
  ICEBERG_UNWRAP_OR_FAIL(auto valid_json, ToJson(*metadata));
  for (const auto& value : {nlohmann::json(2.0), nlohmann::json(2.5), nlohmann::json("2"),
                            nlohmann::json(true), nlohmann::json(nullptr),
                            nlohmann::json(std::numeric_limits<uint64_t>::max())}) {
    SCOPED_TRACE(value.dump());
    auto invalid_json = valid_json;
    invalid_json["format-version"] = value;
    auto result = TableMetadataFromJson(invalid_json);
    EXPECT_THAT(result, IsError(ErrorKind::kJsonParseError));
    EXPECT_THAT(result, HasErrorMessage("format-version"));
  }
}

TEST(MetadataSerdeTest, DeserializeRejectsUnknownSchemaBeforeFormatV3) {
  auto v1_metadata_json = nlohmann::json::parse(R"({
    "format-version": 1,
    "location": "s3://bucket/test/location",
    "last-column-id": 1,
    "last-updated-ms": 1602638573874,
    "schema": {
      "type": "struct",
      "schema-id": 0,
      "fields": [
        {"id": 1, "name": "mystery", "type": "unknown", "required": false}
      ]
    },
    "partition-spec": []
  })");

  auto result = TableMetadataFromJson(v1_metadata_json);
  ASSERT_THAT(result, IsError(ErrorKind::kInvalidSchema));
  EXPECT_THAT(result, HasErrorMessage(
                          "Invalid type for mystery: unknown is not supported until v3"));

  auto v2_metadata_json = nlohmann::json::parse(R"({
    "format-version": 2,
    "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
    "location": "s3://bucket/test/location",
    "last-sequence-number": 0,
    "last-column-id": 1,
    "last-updated-ms": 1602638573874,
    "schemas": [
      {
        "type": "struct",
        "schema-id": 0,
        "fields": [
          {"id": 1, "name": "mystery", "type": "unknown", "required": false}
        ]
      }
    ],
    "current-schema-id": 0,
    "partition-specs": [{"spec-id": 0, "fields": []}],
    "default-spec-id": 0,
    "last-partition-id": 999,
    "sort-orders": [{"order-id": 0, "fields": []}],
    "default-sort-order-id": 0
  })");

  result = TableMetadataFromJson(v2_metadata_json);
  ASSERT_THAT(result, IsError(ErrorKind::kInvalidSchema));
  EXPECT_THAT(result, HasErrorMessage(
                          "Invalid type for mystery: unknown is not supported until v3"));
}

TEST(MetadataSerdeTest, DeserializeV1MissingSchemaType) {
  ReadTableMetadataExpectError("TableMetadataV1MissingSchemaType.json", "Missing 'type'");
}

TEST(MetadataSerdeTest, DeserializeV2CurrentSchemaNotFound) {
  ReadTableMetadataExpectError("TableMetadataV2CurrentSchemaNotFound.json",
                               "Cannot find schema with current-schema-id");
}

TEST(MetadataSerdeTest, DeserializeV2MissingLastPartitionId) {
  ReadTableMetadataExpectError("TableMetadataV2MissingLastPartitionId.json",
                               "last-partition-id must exist");
}

TEST(MetadataSerdeTest, DeserializeV2MissingPartitionSpecs) {
  ReadTableMetadataExpectError("TableMetadataV2MissingPartitionSpecs.json",
                               "partition-specs must exist");
}

TEST(MetadataSerdeTest, DeserializeV2MissingSchemas) {
  ReadTableMetadataExpectError("TableMetadataV2MissingSchemas.json",
                               "schemas must exist");
}

TEST(MetadataSerdeTest, DeserializeV2MissingSortOrder) {
  ReadTableMetadataExpectError("TableMetadataV2MissingSortOrder.json",
                               "sort-orders must exist");
}

TEST(MetadataSerdeTest, DeserializeHistoricalSortOrderWithDroppedField) {
  auto metadata =
      TableMetadataFromJson(HistoricalSortOrderWithDroppedFieldMetadataJson(2));
  ASSERT_THAT(metadata, IsOk());
  ASSERT_EQ(metadata.value()->sort_orders.size(), 2);
  EXPECT_EQ(metadata.value()->sort_orders[0]->order_id(), 1);
  ASSERT_EQ(metadata.value()->sort_orders[0]->fields().size(), 2);
  EXPECT_EQ(metadata.value()->sort_orders[0]->fields()[0].source_id(), 1);
  EXPECT_EQ(metadata.value()->sort_orders[0]->fields()[1].source_id(), 2);
  EXPECT_EQ(metadata.value()->sort_orders[1]->order_id(), 2);
}

TEST(MetadataSerdeTest, DeserializeDefaultSortOrderWithDroppedFieldFails) {
  auto metadata =
      TableMetadataFromJson(HistoricalSortOrderWithDroppedFieldMetadataJson(1));
  ASSERT_THAT(metadata, IsError(ErrorKind::kInvalidArgument));
  EXPECT_THAT(metadata, HasErrorMessage("Cannot find source column for sort field"));
}

TEST(MetadataSerdeTest, EncryptionKeysRoundTrip) {
  nlohmann::json metadata_json = R"({
    "format-version": 2,
    "table-uuid": "test-uuid-1234",
    "location": "s3://bucket/test",
    "last-sequence-number": 0,
    "last-updated-ms": 0,
    "last-column-id": 1,
    "schemas": [
      {
        "type": "struct",
        "schema-id": 0,
        "fields": [
          {"id": 1, "name": "id", "type": "int", "required": true}
        ]
      }
    ],
    "current-schema-id": 0,
    "partition-specs": [{"spec-id": 0, "fields": []}],
    "default-spec-id": 0,
    "last-partition-id": 999,
    "sort-orders": [{"order-id": 0, "fields": []}],
    "default-sort-order-id": 0,
    "properties": {},
    "current-snapshot-id": null,
    "refs": {},
    "snapshots": [],
    "statistics": [],
    "partition-statistics": [],
    "snapshot-log": [],
    "metadata-log": [],
    "encryption-keys": [
      {
        "key-id": "key-1",
        "encrypted-key-metadata": "c2VjcmV0LWtleS1tZXRhZGF0YQ==",
        "encrypted-by-id": "kek-1",
        "properties": {"scope": "table"}
      }
    ]
  })"_json;

  auto metadata = TableMetadataFromJson(metadata_json);
  ASSERT_THAT(metadata, IsOk());
  ASSERT_EQ(metadata.value()->encryption_keys.size(), 1);
  EXPECT_EQ(metadata.value()->encryption_keys[0].key_id, "key-1");
  EXPECT_EQ(metadata.value()->encryption_keys[0].encrypted_key_metadata,
            "secret-key-metadata");

  ICEBERG_UNWRAP_OR_FAIL(auto serialized, ToJson(*metadata.value()));
  ASSERT_TRUE(serialized.contains("encryption-keys"));
  EXPECT_EQ(serialized["encryption-keys"], metadata_json["encryption-keys"]);
}

}  // namespace iceberg
