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

#include "iceberg/inspect/partitions_table.h"

#include <bit>
#include <cstdint>
#include <limits>
#include <memory>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include <arrow/array.h>
#include <arrow/c/bridge.h>
#include <arrow/json/from_string.h>
#include <arrow/record_batch.h>
#include <gtest/gtest.h>

#include "iceberg/constants.h"
#include "iceberg/inspect/metadata_table.h"
#include "iceberg/manifest/manifest_entry.h"
#include "iceberg/manifest/manifest_list.h"
#include "iceberg/partition_spec.h"
#include "iceberg/row/partition_values.h"
#include "iceberg/schema_internal.h"
#include "iceberg/snapshot.h"
#include "iceberg/table.h"
#include "iceberg/test/inspect/metadata_table_scan_test_base.h"
#include "iceberg/test/matchers.h"
#include "iceberg/transform.h"
#include "iceberg/util/timepoint.h"

namespace iceberg {
namespace {

class PartitionsTableTest : public MetadataTableScanTestBase {
 protected:
  std::shared_ptr<Snapshot> SnapshotWith(const std::vector<ManifestFile>& manifests) {
    return std::make_shared<Snapshot>(Snapshot{
        .snapshot_id = 10,
        .sequence_number = 1,
        .timestamp_ms = TimePointMsFromUnixMs(1000),
        .manifest_list = WriteManifestList(GetParam(), 10, 0, 1, manifests),
    });
  }
};

TEST_P(PartitionsTableTest, Scan) {
  auto snapshot = MakeAppendSnapshotWithPartitionValues(
      GetParam(), 10, std::nullopt, 1,
      {{"s3://bucket/data.parquet", PartitionValues(Literal::Int(7))}},
      partitioned_spec_);
  ICEBERG_UNWRAP_OR_FAIL(auto table, MakeTable({snapshot}, 10, {}, partitioned_spec_));

  ICEBERG_UNWRAP_OR_FAIL(auto partitions, MetadataTable::Make<PartitionsTable>(table));
  ICEBERG_UNWRAP_OR_FAIL(auto partitions_stream, Scan(partitions));
  ICEBERG_UNWRAP_OR_FAIL(auto partition_batches,
                         ReadAllBatches(std::move(partitions_stream)));
  ASSERT_EQ(partition_batches.size(), 1);
  ASSERT_EQ(partition_batches[0]->num_rows(), 1);
  auto records = std::static_pointer_cast<::arrow::Int64Array>(
      partition_batches[0]->GetColumnByName("record_count"));
  auto file_counts = std::static_pointer_cast<::arrow::Int32Array>(
      partition_batches[0]->GetColumnByName("file_count"));
  auto updated_snapshot_ids = std::static_pointer_cast<::arrow::Int64Array>(
      partition_batches[0]->GetColumnByName("last_updated_snapshot_id"));
  EXPECT_EQ(records->Value(0), 1);
  EXPECT_EQ(file_counts->Value(0), 1);
  EXPECT_EQ(updated_snapshot_ids->Value(0), 10);
}

TEST_P(PartitionsTableTest, RejectsCombiningNamedRefsWithTimeTravel) {
  auto first = MakeAppendSnapshot(GetParam(), 1, std::nullopt, 1, {"first.parquet"});
  auto second = MakeAppendSnapshot(GetParam(), 2, 1, 2, {"second.parquet"});
  ICEBERG_UNWRAP_OR_FAIL(auto branch, SnapshotRef::MakeBranch(1));
  ICEBERG_UNWRAP_OR_FAIL(auto tag, SnapshotRef::MakeTag(1));
  std::unordered_map<std::string, std::shared_ptr<SnapshotRef>> refs;
  refs.emplace("dev", std::move(branch));
  refs.emplace("release", std::move(tag));
  ICEBERG_UNWRAP_OR_FAIL(auto table, MakeTable({first, second}, 2, std::move(refs)));
  ICEBERG_UNWRAP_OR_FAIL(auto metadata_table,
                         MetadataTable::Make<PartitionsTable>(table));
  for (const std::string ref_name : {"dev", "release"}) {
    for (const SnapshotSelection selection :
         {SnapshotSelection{.snapshot = int64_t{1}, .ref_name = ref_name},
          SnapshotSelection{.snapshot = first->timestamp_ms, .ref_name = ref_name}}) {
      auto result = Scan(metadata_table, selection);
      ASSERT_FALSE(result.has_value());
      EXPECT_EQ(result.error().kind, ErrorKind::kInvalidArgument);
    }
  }
}

TEST_P(PartitionsTableTest, RejectsUnknownReference) {
  ICEBERG_UNWRAP_OR_FAIL(auto table, MakeTable({}, kInvalidSnapshotId));
  ICEBERG_UNWRAP_OR_FAIL(auto metadata_table,
                         MetadataTable::Make<PartitionsTable>(table));
  EXPECT_THAT(Scan(metadata_table, SnapshotSelection{.ref_name = "missing"}),
              IsError(ErrorKind::kInvalidArgument));
}

TEST_P(PartitionsTableTest, ScansRefreshedSchemaAndPartitionSpec) {
  auto first = MakeAppendSnapshotWithPartitionValues(
      GetParam(), 10, std::nullopt, 1,
      {{"old.parquet", PartitionValues(Literal::Int(7))}}, partitioned_spec_);
  ICEBERG_UNWRAP_OR_FAIL(auto table, MakeTable({first}, 10, {}, partitioned_spec_));
  ICEBERG_UNWRAP_OR_FAIL(auto partitions, MetadataTable::Make<PartitionsTable>(table));
  auto old_partitions_schema = partitions->schema();
  ICEBERG_UNWRAP_OR_FAIL(auto old_stream, Scan(partitions));
  auto old_reader = ::arrow::ImportRecordBatchReader(&old_stream);
  ASSERT_TRUE(old_reader.ok()) << old_reader.status().ToString();

  ASSERT_THAT(RefreshTableSchemaAndPartitionSpec(table, first), IsOk());

  // The public builder factory must refresh the schema just like NewScan().
  ICEBERG_UNWRAP_OR_FAIL(auto builder, MetadataScanBuilder::Make(*partitions));
  ICEBERG_UNWRAP_OR_FAIL(auto scan, builder->Build());
  ICEBERG_UNWRAP_OR_FAIL(auto partitions_stream, scan->ToArrowArrayStream());
  ICEBERG_UNWRAP_OR_FAIL(auto partition_batches,
                         ReadAllBatches(std::move(partitions_stream)));
  ASSERT_EQ(partition_batches.size(), 1);
  // Files that only differ in the newly added partition field must not merge.
  ASSERT_EQ(partition_batches[0]->num_rows(), 2);
  auto partition = std::static_pointer_cast<::arrow::StructArray>(
      partition_batches[0]->GetColumnByName("partition"));
  ASSERT_EQ(partition->num_fields(), 2);
  auto partition_ids = std::static_pointer_cast<::arrow::Int32Array>(partition->field(1));
  EXPECT_EQ(partition_ids->Value(0), 1);
  EXPECT_EQ(partition_ids->Value(1), 2);
  auto counts = std::static_pointer_cast<::arrow::Int32Array>(
      partition_batches[0]->GetColumnByName("file_count"));
  EXPECT_EQ(counts->Value(0), 1);
  EXPECT_EQ(counts->Value(1), 1);
  EXPECT_NE(partitions->schema(), old_partitions_schema);

  // Streams created before refresh retain their original metadata and schema.
  auto batches = (*old_reader)->ToRecordBatches();
  ASSERT_TRUE(batches.ok()) << batches.status().ToString();
  ASSERT_EQ(batches->size(), 1);
  EXPECT_EQ((*batches)[0]->num_rows(), 1);
  auto old_partition = std::static_pointer_cast<::arrow::StructArray>(
      (*batches)[0]->GetColumnByName("partition"));
  EXPECT_EQ(old_partition->num_fields(), 1);
}

TEST_P(PartitionsTableTest, AggregatesLiveDataAndDeleteFiles) {
  auto data_file = MakeDataFile("data.parquet", PartitionValues(Literal::Int(7)),
                                partitioned_spec_, 3);
  auto removed = MakeDataFile("removed.parquet", PartitionValues(Literal::Int(7)),
                              partitioned_spec_, 5);
  auto data = WriteDataManifest(GetParam(), 10,
                                {MakeEntry(ManifestStatus::kAdded, 10, 1, data_file),
                                 MakeEntry(ManifestStatus::kDeleted, 10, 1, removed)},
                                partitioned_spec_);
  auto delete_file = MakeDataFile("delete.parquet", PartitionValues(Literal::Int(7)),
                                  partitioned_spec_, 2);
  delete_file->content = DataFile::Content::kPositionDeletes;
  auto equality_delete = MakeDataFile(
      "equality.parquet", PartitionValues(Literal::Int(7)), partitioned_spec_, 4);
  equality_delete->content = DataFile::Content::kEqualityDeletes;
  equality_delete->equality_ids = {1};
  auto deletes =
      WriteDeleteManifest(GetParam(), 10,
                          {MakeEntry(ManifestStatus::kAdded, 10, 1, delete_file),
                           MakeEntry(ManifestStatus::kAdded, 10, 1, equality_delete)},
                          partitioned_spec_);
  auto snapshot = SnapshotWith({data, deletes});
  ICEBERG_UNWRAP_OR_FAIL(auto table, MakeTable({snapshot}, 10, {}, partitioned_spec_));

  ICEBERG_UNWRAP_OR_FAIL(auto partitions, MetadataTable::Make<PartitionsTable>(table));
  ICEBERG_UNWRAP_OR_FAIL(auto stream, Scan(partitions));
  ICEBERG_UNWRAP_OR_FAIL(auto batches, ReadAllBatches(std::move(stream)));
  ASSERT_EQ(batches.size(), 1);
  ASSERT_EQ(batches[0]->num_rows(), 1);
  for (const auto& [name, expected] :
       std::vector<std::pair<std::string, int64_t>>{{"record_count", 3},
                                                    {"total_data_file_size_in_bytes", 10},
                                                    {"position_delete_record_count", 2},
                                                    {"equality_delete_record_count", 4},
                                                    {"last_updated_snapshot_id", 10}}) {
    auto values =
        std::static_pointer_cast<::arrow::Int64Array>(batches[0]->GetColumnByName(name));
    EXPECT_EQ(values->Value(0), expected) << name;
  }
  for (const auto* name :
       {"file_count", "position_delete_file_count", "equality_delete_file_count"}) {
    auto counts =
        std::static_pointer_cast<::arrow::Int32Array>(batches[0]->GetColumnByName(name));
    EXPECT_EQ(counts->Value(0), 1) << name;
  }
  auto updated_at = std::static_pointer_cast<::arrow::TimestampArray>(
      batches[0]->GetColumnByName("last_updated_at"));
  EXPECT_EQ(updated_at->Value(0), 1'000'000);  // 1000 ms in microseconds.
}

TEST_P(PartitionsTableTest, UsesManifestSpecWhenAddingSnapshotExpired) {
  ICEBERG_UNWRAP_OR_FAIL(partitioned_spec_,
                         PartitionSpec::Make(7, {PartitionField(2, 1000, "old_bucket",
                                                                Transform::Bucket(16))}));
  std::shared_ptr<PartitionSpec> new_spec;
  ICEBERG_UNWRAP_OR_FAIL(
      new_spec, PartitionSpec::Make(
                    8, {PartitionField(2, 1000, "new_bucket", Transform::Bucket(16))}));

  auto old_file = MakeDataFile("expired-only.parquet", PartitionValues(Literal::Int(7)),
                               partitioned_spec_);
  auto shared_file = MakeDataFile("expired-shared.parquet",
                                  PartitionValues(Literal::Int(8)), partitioned_spec_);
  if (GetParam() >= 3) {
    old_file->first_row_id = 0;
    shared_file->first_row_id = 1;
  }
  auto old_manifest =
      WriteDataManifest(GetParam(), 10,
                        {MakeEntry(ManifestStatus::kExisting, 5, 1, old_file),
                         MakeEntry(ManifestStatus::kExisting, 5, 1, shared_file)},
                        partitioned_spec_, /*first_row_id=*/2);
  auto new_manifest = WriteDataManifest(
      GetParam(), 10,
      {MakeEntry(
          ManifestStatus::kAdded, 10, 2,
          MakeDataFile("retained.parquet", PartitionValues(Literal::Int(8)), new_spec))},
      new_spec, /*first_row_id=*/4);
  auto snapshot = std::make_shared<Snapshot>(
      Snapshot{.snapshot_id = 10,
               .parent_snapshot_id = 5,
               .sequence_number = 2,
               .timestamp_ms = TimePointMsFromUnixMs(1000),
               .manifest_list =
                   WriteManifestList(GetParam(), 10, 5, 2, {old_manifest, new_manifest},
                                     /*first_row_id=*/2)});
  // Snapshot 5 has expired, but its live data files remain in the current manifests.
  auto metadata = MakeTableMetadata({snapshot}, 10, {}, new_spec);
  metadata->partition_specs.push_back(new_spec);
  if (GetParam() >= 3) {
    snapshot->first_row_id = 2;
    snapshot->added_rows = 3;
    metadata->next_row_id = 5;
  }
  ICEBERG_UNWRAP_OR_FAIL(
      auto table, Table::Make(TableIdentifier{.name = "table"}, std::move(metadata),
                              "s3://bucket/metadata.json", file_io_, catalog_));
  ICEBERG_UNWRAP_OR_FAIL(auto partitions, MetadataTable::Make<PartitionsTable>(table));
  ICEBERG_UNWRAP_OR_FAIL(auto stream, Scan(partitions));
  ICEBERG_UNWRAP_OR_FAIL(auto batches, ReadAllBatches(std::move(stream)));
  ASSERT_EQ(batches.size(), 1);
  ASSERT_EQ(batches[0]->num_rows(), 2);

  auto partition = std::static_pointer_cast<::arrow::StructArray>(
      batches[0]->GetColumnByName("partition"));
  auto buckets = std::static_pointer_cast<::arrow::Int32Array>(partition->field(0));
  auto spec_ids = std::static_pointer_cast<::arrow::Int32Array>(
      batches[0]->GetColumnByName("spec_id"));
  auto counts = std::static_pointer_cast<::arrow::Int32Array>(
      batches[0]->GetColumnByName("file_count"));
  auto updated_at = std::static_pointer_cast<::arrow::TimestampArray>(
      batches[0]->GetColumnByName("last_updated_at"));
  auto updated_snapshot = std::static_pointer_cast<::arrow::Int64Array>(
      batches[0]->GetColumnByName("last_updated_snapshot_id"));

  EXPECT_THAT((std::vector<int32_t>{buckets->Value(0), buckets->Value(1)}),
              ::testing::UnorderedElementsAre(7, 8));
  for (int64_t row = 0; row < 2; ++row) {
    if (buckets->Value(row) == 7) {
      EXPECT_EQ(spec_ids->Value(row), 7);
      EXPECT_EQ(counts->Value(row), 1);
      EXPECT_TRUE(updated_at->IsNull(row));
      EXPECT_TRUE(updated_snapshot->IsNull(row));
    } else {
      EXPECT_EQ(spec_ids->Value(row), 8);
      EXPECT_EQ(counts->Value(row), 2);
      ASSERT_FALSE(updated_at->IsNull(row));
      ASSERT_FALSE(updated_snapshot->IsNull(row));
      EXPECT_EQ(updated_at->Value(row), 1'000'000);
      EXPECT_EQ(updated_snapshot->Value(row), 10);
    }
  }
}

TEST_P(PartitionsTableTest, DistinguishesMissingAndNullFieldsAcrossManifests) {
  auto unpartitioned = WriteDataManifest(
      GetParam(), 10,
      {MakeEntry(ManifestStatus::kAdded, 10, 1, MakeDataFile("old.parquet"))});
  auto file = MakeDataFile("new.parquet", PartitionValues(Literal::Null(int32())),
                           partitioned_spec_);
  auto partitioned =
      WriteDataManifest(GetParam(), 10, {MakeEntry(ManifestStatus::kAdded, 10, 1, file)},
                        partitioned_spec_);
  auto snapshot = SnapshotWith({unpartitioned, partitioned});
  ICEBERG_UNWRAP_OR_FAIL(auto table, MakeTable({snapshot}, 10, {}, partitioned_spec_));
  ICEBERG_UNWRAP_OR_FAIL(auto partitions, MetadataTable::Make<PartitionsTable>(table));
  ICEBERG_UNWRAP_OR_FAIL(auto stream, Scan(partitions));
  ICEBERG_UNWRAP_OR_FAIL(auto batches, ReadAllBatches(std::move(stream)));
  ASSERT_EQ(batches.size(), 1);
  ASSERT_EQ(batches[0]->num_rows(), 2);
  auto spec_ids = std::static_pointer_cast<::arrow::Int32Array>(
      batches[0]->GetColumnByName("spec_id"));
  EXPECT_THAT((std::vector<int32_t>{spec_ids->Value(0), spec_ids->Value(1)}),
              ::testing::UnorderedElementsAre(unpartitioned_spec_->spec_id(),
                                              partitioned_spec_->spec_id()));
}

TEST_P(PartitionsTableTest, DistinguishesNullPartitionsWithDifferentFieldIds) {
  schema_ = std::make_shared<Schema>(
      std::vector<SchemaField>{SchemaField::MakeOptional(1, "id", int32()),
                               SchemaField::MakeOptional(2, "data", string())});
  ICEBERG_UNWRAP_OR_FAIL(
      partitioned_spec_,
      PartitionSpec::Make(7, {PartitionField(1, 1000, "id", Transform::Identity())}));
  std::shared_ptr<PartitionSpec> data_spec;
  ICEBERG_UNWRAP_OR_FAIL(
      data_spec,
      PartitionSpec::Make(8, {PartitionField(2, 1001, "data", Transform::Identity())}));
  std::shared_ptr<PartitionSpec> renamed_spec;
  ICEBERG_UNWRAP_OR_FAIL(renamed_spec,
                         PartitionSpec::Make(9, {PartitionField(1, 1000, "renamed_id",
                                                                Transform::Identity())}));

  auto id_manifest = WriteDataManifest(
      GetParam(), 10,
      {MakeEntry(ManifestStatus::kAdded, 10, 1,
                 MakeDataFile("id.parquet", PartitionValues(Literal::Null(int32())),
                              partitioned_spec_, 3))},
      partitioned_spec_);
  auto first = SnapshotWith({id_manifest});
  id_manifest.sequence_number = 1;
  id_manifest.min_sequence_number = 1;
  auto data_manifest = WriteDataManifest(
      GetParam(), 20,
      {MakeEntry(ManifestStatus::kAdded, 20, 2,
                 MakeDataFile("data.parquet", PartitionValues(Literal::Null(string())),
                              data_spec, 5))},
      data_spec, /*first_row_id=*/3);
  auto second = std::make_shared<Snapshot>(Snapshot{
      .snapshot_id = 20,
      .parent_snapshot_id = 10,
      .sequence_number = 2,
      .timestamp_ms = TimePointMsFromUnixMs(2000),
      .manifest_list =
          WriteManifestList(GetParam(), 20, 10, 2, {id_manifest, data_manifest},
                            /*first_row_id=*/3),
  });
  data_manifest.sequence_number = 2;
  data_manifest.min_sequence_number = 2;
  auto renamed_manifest = WriteDataManifest(
      GetParam(), 30,
      {MakeEntry(ManifestStatus::kAdded, 30, 3,
                 MakeDataFile("renamed.parquet", PartitionValues(Literal::Null(int32())),
                              renamed_spec, 7))},
      renamed_spec, /*first_row_id=*/8);
  auto third = std::make_shared<Snapshot>(Snapshot{
      .snapshot_id = 30,
      .parent_snapshot_id = 20,
      .sequence_number = 3,
      .timestamp_ms = TimePointMsFromUnixMs(3000),
      .manifest_list = WriteManifestList(GetParam(), 30, 20, 3,
                                         {id_manifest, data_manifest, renamed_manifest},
                                         /*first_row_id=*/8),
  });
  auto metadata = MakeTableMetadata({first, second, third}, 30, {}, renamed_spec);
  metadata->partition_specs.push_back(data_spec);
  metadata->partition_specs.push_back(renamed_spec);
  metadata->last_partition_id = 1001;
  if (GetParam() >= 3) {
    first->first_row_id = 0;
    first->added_rows = 3;
    second->first_row_id = 3;
    second->added_rows = 5;
    third->first_row_id = 8;
    third->added_rows = 7;
    metadata->next_row_id = 15;
  }
  ICEBERG_UNWRAP_OR_FAIL(
      auto table, Table::Make(TableIdentifier{.name = "table"}, std::move(metadata),
                              "s3://bucket/metadata.json", file_io_, catalog_));
  ICEBERG_UNWRAP_OR_FAIL(auto partitions, MetadataTable::Make<PartitionsTable>(table));
  ICEBERG_UNWRAP_OR_FAIL(auto stream, Scan(partitions));
  ICEBERG_UNWRAP_OR_FAIL(auto batches, ReadAllBatches(std::move(stream)));
  ASSERT_EQ(batches.size(), 1);
  ASSERT_EQ(batches[0]->num_rows(), 2);

  auto partition = std::static_pointer_cast<::arrow::StructArray>(
      batches[0]->GetColumnByName("partition"));
  ASSERT_EQ(partition->num_fields(), 2);
  EXPECT_EQ(partition->field(0)->null_count(), 2);
  EXPECT_EQ(partition->field(1)->null_count(), 2);
  auto spec_ids = std::static_pointer_cast<::arrow::Int32Array>(
      batches[0]->GetColumnByName("spec_id"));
  auto records = std::static_pointer_cast<::arrow::Int64Array>(
      batches[0]->GetColumnByName("record_count"));
  auto counts = std::static_pointer_cast<::arrow::Int32Array>(
      batches[0]->GetColumnByName("file_count"));
  auto updated = std::static_pointer_cast<::arrow::Int64Array>(
      batches[0]->GetColumnByName("last_updated_snapshot_id"));
  EXPECT_THAT((std::vector<int32_t>{spec_ids->Value(0), spec_ids->Value(1)}),
              ::testing::UnorderedElementsAre(8, 9));
  for (int64_t row = 0; row < 2; ++row) {
    // Renaming the same field must not split its NULL partition.
    const bool renamed = spec_ids->Value(row) == 9;
    EXPECT_EQ(records->Value(row), renamed ? 10 : 5);
    EXPECT_EQ(counts->Value(row), renamed ? 2 : 1);
    EXPECT_EQ(updated->Value(row), renamed ? 30 : 20);
  }
}

TEST_P(PartitionsTableTest, PropagatesManifestReadFailures) {
  auto first = WriteDataManifest(
      GetParam(), 10,
      {MakeEntry(ManifestStatus::kAdded, 10, 1, MakeDataFile("first.parquet"))});
  auto missing = first;
  missing.manifest_path = "missing-manifest.avro";
  auto snapshot = SnapshotWith({first, missing});
  ICEBERG_UNWRAP_OR_FAIL(auto table, MakeTable({snapshot}, 10));
  ICEBERG_UNWRAP_OR_FAIL(auto partitions, MetadataTable::Make<PartitionsTable>(table));
  ICEBERG_UNWRAP_OR_FAIL(auto stream, Scan(partitions));
  auto reader = ::arrow::ImportRecordBatchReader(&stream);
  ASSERT_TRUE(reader.ok()) << reader.status().ToString();
  for (int attempt = 0; attempt < 2; ++attempt) {
    auto batch = (*reader)->Next();
    ASSERT_FALSE(batch.ok());
    EXPECT_THAT(batch.status().ToString(), ::testing::HasSubstr(missing.manifest_path));
  }
}

TEST_P(PartitionsTableTest, GroupsNullPartitionValues) {
  auto snapshot = MakeAppendSnapshotWithPartitionValues(
      GetParam(), 10, std::nullopt, 1,
      {{"s3://bucket/first.parquet", PartitionValues(Literal::Null(int32()))},
       {"s3://bucket/second.parquet", PartitionValues(Literal::Null(int32()))}},
      partitioned_spec_);
  ICEBERG_UNWRAP_OR_FAIL(auto table, MakeTable({snapshot}, 10, {}, partitioned_spec_));
  ICEBERG_UNWRAP_OR_FAIL(auto partitions, MetadataTable::Make<PartitionsTable>(table));

  ICEBERG_UNWRAP_OR_FAIL(auto stream, Scan(partitions));
  ICEBERG_UNWRAP_OR_FAIL(auto batches, ReadAllBatches(std::move(stream)));
  ASSERT_EQ(batches.size(), 1);
  ASSERT_EQ(batches[0]->num_rows(), 1);
  auto file_counts = std::static_pointer_cast<::arrow::Int32Array>(
      batches[0]->GetColumnByName("file_count"));
  EXPECT_EQ(file_counts->Value(0), 2);
}

TEST_P(PartitionsTableTest, GroupsAllNaNsButDistinguishesSignedZeros) {
  // Exercise both floating-point types, including NaNs with different payloads.
  for (const bool use_float : {false, true}) {
    schema_ = std::make_shared<Schema>(std::vector<SchemaField>{
        SchemaField::MakeRequired(1, "id", int32()),
        SchemaField::MakeRequired(
            2, "data", use_float ? std::shared_ptr<Type>(float32()) : float64())});
    ICEBERG_UNWRAP_OR_FAIL(
        partitioned_spec_,
        PartitionSpec::Make(1, {PartitionField(2, 1000, "data", Transform::Identity())}));
    const double nan = std::numeric_limits<double>::quiet_NaN();
    auto literal = [use_float](double value) {
      return use_float ? Literal::Float(static_cast<float>(value))
                       : Literal::Double(value);
    };
    auto payload_nan =
        use_float ? Literal::Float(std::bit_cast<float>(uint32_t{0x7fc00001}))
                  : Literal::Double(std::bit_cast<double>(uint64_t{0x7ff8000000000001}));
    auto snapshot = MakeAppendSnapshotWithPartitionValues(
        GetParam(), 10, std::nullopt, 1,
        {{"positive_nan.parquet", PartitionValues(literal(nan))},
         {"negative_nan.parquet", PartitionValues(literal(-nan))},
         {"payload_nan.parquet", PartitionValues(payload_nan)},
         {"positive_zero.parquet", PartitionValues(literal(0.0))},
         {"negative_zero.parquet", PartitionValues(literal(-0.0))}},
        partitioned_spec_);
    ICEBERG_UNWRAP_OR_FAIL(auto table, MakeTable({snapshot}, 10, {}, partitioned_spec_));
    ICEBERG_UNWRAP_OR_FAIL(auto partitions, MetadataTable::Make<PartitionsTable>(table));
    ICEBERG_UNWRAP_OR_FAIL(auto stream, Scan(partitions));
    ICEBERG_UNWRAP_OR_FAIL(auto batches, ReadAllBatches(std::move(stream)));
    ASSERT_EQ(batches.size(), 1);
    ASSERT_EQ(batches[0]->num_rows(), 3);
    auto counts = std::static_pointer_cast<::arrow::Int32Array>(
        batches[0]->GetColumnByName("file_count"));
    EXPECT_THAT(
        (std::vector<int32_t>{counts->Value(0), counts->Value(1), counts->Value(2)}),
        ::testing::UnorderedElementsAre(3, 1, 1));
  }
}

TEST_P(PartitionsTableTest, ScansDecimalPartitions) {
  const int128_t large = (static_cast<int128_t>(1) << 80) + 123;
  const std::vector<int128_t> values{123, -456, large, -large, 0};
  ICEBERG_UNWRAP_OR_FAIL(auto table, MakeDecimalPartitionTable(values));
  ICEBERG_UNWRAP_OR_FAIL(auto partitions, MetadataTable::Make<PartitionsTable>(table));
  ICEBERG_UNWRAP_OR_FAIL(auto partition_stream, Scan(partitions));
  ICEBERG_UNWRAP_OR_FAIL(auto partition_batches,
                         ReadAllBatches(std::move(partition_stream)));
  ASSERT_EQ(partition_batches.size(), 1);
  ASSERT_EQ(partition_batches[0]->num_rows(), values.size());
  auto partition_values = std::static_pointer_cast<::arrow::StructArray>(
      partition_batches[0]->GetColumnByName("partition"));
  auto partition_amounts =
      std::static_pointer_cast<::arrow::Decimal128Array>(partition_values->field(0));
  for (size_t index = 0; index < values.size(); ++index) {
    ICEBERG_UNWRAP_OR_FAIL(auto expected, Decimal(values[index]).ToString(2));
    EXPECT_EQ(partition_amounts->FormatValue(index), expected);
  }
}

TEST_P(PartitionsTableTest, ProjectsPartitionChildrenWithoutChangingGroups) {
  ICEBERG_UNWRAP_OR_FAIL(
      partitioned_spec_,
      PartitionSpec::Make(1, {PartitionField(1, 1000, "id", Transform::Identity()),
                              PartitionField(2, 1001, "region", Transform::Identity())}));
  auto make_file = [&](const std::string& path, int32_t id, int64_t record_count,
                       int64_t first_row_id) {
    auto file =
        MakeDataFile(path, PartitionValues({Literal::Int(id), Literal::String("east")}),
                     partitioned_spec_, record_count);
    if (GetParam() >= 3) {
      file->first_row_id = first_row_id;
    }
    return file;
  };
  auto manifest = WriteDataManifest(
      GetParam(), 10,
      {MakeEntry(ManifestStatus::kAdded, 10, 1, make_file("a.parquet", 1, 3, 0)),
       MakeEntry(ManifestStatus::kAdded, 10, 1, make_file("b.parquet", 1, 4, 3)),
       MakeEntry(ManifestStatus::kAdded, 10, 1, make_file("c.parquet", 2, 5, 7))},
      partitioned_spec_);
  auto snapshot = SnapshotWith({manifest});
  auto metadata = MakeTableMetadata({snapshot}, 10, {}, partitioned_spec_);
  metadata->last_partition_id = 1001;
  if (GetParam() >= 3) {
    snapshot->first_row_id = 0;
    snapshot->added_rows = 12;
    metadata->next_row_id = 12;
  }
  ICEBERG_UNWRAP_OR_FAIL(
      auto table, Table::Make(TableIdentifier{.name = "table"}, std::move(metadata),
                              "s3://bucket/metadata.json", file_io_, catalog_));
  ICEBERG_UNWRAP_OR_FAIL(auto partitions, MetadataTable::Make<PartitionsTable>(table));

  auto check = [&](MetadataScanBuilder& builder, std::vector<SchemaField> fields,
                   const char* expected_rows) {
    ICEBERG_UNWRAP_OR_FAIL(auto scan, builder.Build());
    ICEBERG_UNWRAP_OR_FAIL(auto stream, scan->ToArrowArrayStream());
    ICEBERG_UNWRAP_OR_FAIL(auto batches, ReadAllBatches(std::move(stream)));
    ASSERT_EQ(batches.size(), 1);
    ASSERT_EQ(batches[0]->num_rows(), 2);

    // Compare Arrow schemas with metadata, including the nested field IDs.
    ArrowSchema schema{};
    ASSERT_THAT(ToArrowSchema(Schema(std::move(fields)), &schema), IsOk());
    auto expected_schema = ::arrow::ImportSchema(&schema).ValueOrDie();
    ASSERT_TRUE(batches[0]->schema()->Equals(*expected_schema, /*check_metadata=*/true))
        << batches[0]->schema()->ToString();
    auto actual = batches[0]->ToStructArray().ValueOrDie();
    auto expected = ::arrow::json::ArrayFromJSONString(
                        ::arrow::struct_(expected_schema->fields()), expected_rows)
                        .ValueOrDie();
    ASSERT_EQ(expected->length(), 2);
    // The metadata table does not guarantee row order.
    EXPECT_TRUE(actual->Equals(expected) || (actual->RangeEquals(0, 1, 1, *expected) &&
                                             actual->RangeEquals(1, 2, 0, *expected)))
        << actual->ToString();
  };

  const auto id = SchemaField::MakeOptional(1000, "id", int32());
  const auto region = SchemaField::MakeOptional(1001, "region", string());
  auto partition_field = [](std::vector<SchemaField> fields) {
    return SchemaField::MakeRequired(1, "partition",
                                     std::make_shared<StructType>(std::move(fields)));
  };
  const auto region_projection = partition_field({region});
  const auto full_partition = partition_field({id, region});
  const auto reversed_partition = partition_field({region, id});
  const auto record_count = SchemaField::MakeRequired(2, "record_count", int64());
  const auto file_count = SchemaField::MakeRequired(3, "file_count", int32());

  // Selecting a single nested field keeps one row per complete partition,
  // even when the output struct values are identical.
  ICEBERG_UNWRAP_OR_FAIL(auto builder, partitions->NewScan());
  check(builder->Select({"partition.region"}), {region_projection},
        R"([{"partition":{"region":"east"}},{"partition":{"region":"east"}}])");

  ICEBERG_UNWRAP_OR_FAIL(auto count_builder, partitions->NewScan());
  check(count_builder->Select({"partition.region", "file_count", "record_count"}),
        {region_projection, record_count, file_count},
        R"([{"partition":{"region":"east"},"record_count":7,"file_count":2},
             {"partition":{"region":"east"},"record_count":5,"file_count":1}])");

  ICEBERG_UNWRAP_OR_FAIL(auto whole_builder, partitions->NewScan());
  check(whole_builder->Select({"partition", "file_count"}), {full_partition, file_count},
        R"([{"partition":{"id":1,"region":"east"},"file_count":2},
             {"partition":{"id":2,"region":"east"},"file_count":1}])");

  // Project() also supports reordering the children and top-level columns by ID.
  auto reversed_schema =
      std::make_shared<Schema>(std::vector<SchemaField>{file_count, reversed_partition});
  ICEBERG_UNWRAP_OR_FAIL(auto reordered_builder, partitions->NewScan());
  check(reordered_builder->Project(reversed_schema), {file_count, reversed_partition},
        R"([{"file_count":2,"partition":{"region":"east","id":1}},
             {"file_count":1,"partition":{"region":"east","id":2}}])");

  ICEBERG_UNWRAP_OR_FAIL(auto counts_only_builder, partitions->NewScan());
  check(counts_only_builder->Select({"file_count"}), {file_count},
        R"([{"file_count":2},{"file_count":1}])");
}

TEST_P(PartitionsTableTest, RejectsInvalidPartitionChildProjection) {
  ICEBERG_UNWRAP_OR_FAIL(
      partitioned_spec_,
      PartitionSpec::Make(1, {PartitionField(1, 1000, "id", Transform::Identity()),
                              PartitionField(2, 1001, "region", Transform::Identity())}));
  auto metadata = MakeTableMetadata({}, kInvalidSnapshotId, {}, partitioned_spec_);
  metadata->last_partition_id = 1001;
  ICEBERG_UNWRAP_OR_FAIL(
      auto table, Table::Make(TableIdentifier{.name = "table"}, std::move(metadata),
                              "s3://bucket/metadata.json", file_io_, catalog_));
  ICEBERG_UNWRAP_OR_FAIL(auto partitions, MetadataTable::Make<PartitionsTable>(table));
  const auto partition = partitions->schema()->fields()[0];
  struct InvalidProjection {
    SchemaField field;
    ErrorKind error_kind;
  };
  for (const auto& test : std::vector<InvalidProjection>{
           {.field = SchemaField::MakeOptional(999, "missing", string()),
            .error_kind = ErrorKind::kInvalidArgument},
           {.field = SchemaField::MakeOptional(1001, "region", int32()),
            .error_kind = ErrorKind::kNotSupported},
           {.field = SchemaField::MakeRequired(1001, "region", string()),
            .error_kind = ErrorKind::kInvalidArgument}}) {
    SCOPED_TRACE(test.field.ToString());
    auto projected_type =
        std::make_shared<StructType>(std::vector<SchemaField>{test.field});
    auto projection = std::make_shared<Schema>(
        std::vector<SchemaField>{partition.WithType(projected_type)});
    ICEBERG_UNWRAP_OR_FAIL(auto builder, partitions->NewScan());
    EXPECT_THAT(builder->Project(projection).Build(), IsError(test.error_kind));
  }
}

TEST_P(PartitionsTableTest, ScanEmpty) {
  ICEBERG_UNWRAP_OR_FAIL(auto table, MakeTable({}, kInvalidSnapshotId));
  ICEBERG_UNWRAP_OR_FAIL(auto metadata_table,
                         MetadataTable::Make<PartitionsTable>(table));
  ICEBERG_UNWRAP_OR_FAIL(auto stream, Scan(metadata_table));
  ICEBERG_UNWRAP_OR_FAIL(auto batches, ReadAllBatches(std::move(stream)));
  EXPECT_TRUE(batches.empty());
}

TEST_P(PartitionsTableTest, TasksRetainProjectionAndMetadataWithCustomBatchSize) {
  CheckTaskProjectionAndLifetime(MetadataTableKind::kPartitions);
}

TEST_P(PartitionsTableTest, ConcurrentBuildersRetainTheirOwnSchemas) {
  CheckConcurrentBuilders(MetadataTableKind::kPartitions);
}

INSTANTIATE_TEST_SUITE_P(FormatVersions, PartitionsTableTest, ::testing::Values(2, 3));

}  // namespace
}  // namespace iceberg
