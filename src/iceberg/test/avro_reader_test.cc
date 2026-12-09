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
#include <filesystem>
#include <memory>
#include <string>
#include <vector>

#include <avro/Compiler.hh>
#include <avro/DataFile.hh>
#include <avro/Generic.hh>
#include <gtest/gtest.h>

#include "iceberg/avro/avro_register.h"
#include "iceberg/data_table_scan.h"
#include "iceberg/manifest/manifest_entry.h"
#include "iceberg/partition_spec.h"
#include "iceberg/schema.h"
#include "iceberg/snapshot.h"
#include "iceberg/table.h"
#include "iceberg/table_metadata.h"
#include "iceberg/test/matchers.h"
#include "iceberg/test/std_io.h"
#include "iceberg/test/temp_file_test_base.h"

namespace iceberg::avro {

class StandaloneAvroReaderTest : public TempFileTestBase {};

TEST_F(StandaloneAvroReaderTest, PlansDataFiles) {
  RegisterReader();

  constexpr int64_t kSnapshotId = 42;
  const std::string data_path = "data.parquet";
  const auto manifest_path = CreateNewTempFilePath();
  const auto manifest_list_path = CreateNewTempFilePath();

  // Use avro-cpp to create the fixtures independently of the Iceberg writer.
  const auto entry_schema = ::avro::compileJsonSchemaFromString(R"({
    "type": "record",
    "name": "manifest_entry",
    "fields": [
      {"name": "status", "type": "int", "field-id": 0},
      {"name": "snapshot_id", "type": "long", "field-id": 1},
      {"name": "data_file", "field-id": 2, "type": {
        "type": "record",
        "name": "data_file",
        "fields": [
          {"name": "file_path", "type": "string", "field-id": 100},
          {"name": "file_format", "type": "string", "field-id": 101},
          {"name": "partition", "type": {
            "type": "record", "name": "partition", "fields": []
          }, "field-id": 102},
          {"name": "record_count", "type": "long", "field-id": 103},
          {"name": "file_size_in_bytes", "type": "long", "field-id": 104}
        ]
      }}
    ]
  })");
  ::avro::DataFileWriter<::avro::GenericDatum> manifest_writer(manifest_path.c_str(),
                                                               entry_schema);
  ::avro::GenericDatum entry(entry_schema);
  auto& entry_record = entry.value<::avro::GenericRecord>();
  entry_record.fieldAt(0).value<int32_t>() = static_cast<int32_t>(ManifestStatus::kAdded);
  entry_record.fieldAt(1).value<int64_t>() = kSnapshotId;
  auto& data_file = entry_record.fieldAt(2).value<::avro::GenericRecord>();
  data_file.fieldAt(0).value<std::string>() = data_path;
  data_file.fieldAt(1).value<std::string>() = "PARQUET";
  data_file.fieldAt(3).value<int64_t>() = 10;
  data_file.fieldAt(4).value<int64_t>() = 128;
  manifest_writer.write(entry);
  manifest_writer.close();

  const auto list_schema = ::avro::compileJsonSchemaFromString(R"({
    "type": "record",
    "name": "manifest_file",
    "fields": [
      {"name": "manifest_path", "type": "string", "field-id": 500},
      {"name": "manifest_length", "type": "long", "field-id": 501},
      {"name": "partition_spec_id", "type": "int", "field-id": 502},
      {"name": "added_snapshot_id", "type": "long", "field-id": 503}
    ]
  })");
  ::avro::DataFileWriter<::avro::GenericDatum> list_writer(manifest_list_path.c_str(),
                                                           list_schema);
  ::avro::GenericDatum datum(list_schema);
  auto& record = datum.value<::avro::GenericRecord>();
  record.fieldAt(0).value<std::string>() = manifest_path;
  record.fieldAt(1).value<int64_t>() =
      static_cast<int64_t>(std::filesystem::file_size(manifest_path));
  record.fieldAt(2).value<int32_t>() = 0;
  record.fieldAt(3).value<int64_t>() = kSnapshotId;
  list_writer.write(datum);
  list_writer.close();

  auto schema = std::make_shared<Schema>(
      std::vector<SchemaField>{SchemaField::MakeRequired(1, "id", int32())});
  auto spec = PartitionSpec::Unpartitioned();
  auto snapshot = std::make_shared<Snapshot>(Snapshot{.snapshot_id = kSnapshotId,
                                                      .sequence_number = 0,
                                                      .manifest_list = manifest_list_path,
                                                      .schema_id = schema->schema_id()});
  auto metadata = std::make_shared<TableMetadata>(
      TableMetadata{.format_version = 1,
                    .last_column_id = 1,
                    .schemas = {schema},
                    .current_schema_id = schema->schema_id(),
                    .partition_specs = {spec},
                    .default_spec_id = spec->spec_id(),
                    .current_snapshot_id = kSnapshotId,
                    .snapshots = {snapshot}});
  ICEBERG_UNWRAP_OR_FAIL(auto table,
                         StaticTable::Make({.name = "events"}, metadata, "",
                                           std::make_shared<test::StdFileIO>()));
  ICEBERG_UNWRAP_OR_FAIL(auto builder, table->NewScan());
  ICEBERG_UNWRAP_OR_FAIL(auto scan, builder->Build());
  ICEBERG_UNWRAP_OR_FAIL(auto tasks, scan->PlanFiles());
  ASSERT_EQ(tasks.size(), 1);
  EXPECT_EQ(tasks[0]->data_file()->file_path, data_path);
  EXPECT_EQ(tasks[0]->data_file()->record_count, 10);
}

}  // namespace iceberg::avro
