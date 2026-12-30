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

// Compare steady-state tuple projection with a full partitions scan. The scan
// reads Avro manifests from memory and drains every Arrow batch. Fixture creation
// is outside the timed loop, but building the per-scan projections is included.

#include <cstdint>
#include <format>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include <arrow/array.h>
#include <arrow/c/bridge.h>
#include <arrow/record_batch.h>
#include <benchmark/benchmark.h>

#include "iceberg/arrow/arrow_io_util.h"
#include "iceberg/arrow/arrow_status_internal.h"
#include "iceberg/avro/avro_register.h"
#include "iceberg/expression/literal.h"
#include "iceberg/inspect/metadata_partition_util_internal.h"
#include "iceberg/inspect/metadata_scan.h"
#include "iceberg/inspect/metadata_table.h"
#include "iceberg/manifest/manifest_entry.h"
#include "iceberg/manifest/manifest_list.h"
#include "iceberg/manifest/manifest_writer.h"
#include "iceberg/partition_spec.h"
#include "iceberg/row/partition_values.h"
#include "iceberg/schema.h"
#include "iceberg/schema_field.h"
#include "iceberg/snapshot.h"
#include "iceberg/table.h"
#include "iceberg/table_identifier.h"
#include "iceberg/table_metadata.h"
#include "iceberg/transform.h"
#include "iceberg/type.h"
#include "iceberg/util/macros.h"

namespace iceberg {
namespace {

constexpr int kManifests = 16;
constexpr int kFilesPerManifest = 4096;
constexpr int kFiles = kManifests * kFilesPerManifest;

// Each successive spec adds one identity field, up to the requested width.
std::shared_ptr<TableMetadata> MakeMetadata(int width, int specs) {
  std::vector<SchemaField> columns{SchemaField::MakeRequired(1, "id", int64())};
  std::vector<PartitionField> fields;
  auto metadata = std::make_shared<TableMetadata>();
  metadata->format_version = 2;
  metadata->last_column_id = 1;
  metadata->last_partition_id = PartitionSpec::kLegacyPartitionDataIdStart - 1;
  const int first_width = width - specs + 1;
  for (int i = 0; i <= width; ++i) {
    if (i > 0) {
      auto name = std::format("p{}", i);
      columns.push_back(
          SchemaField::MakeRequired(++metadata->last_column_id, name, int32()));
      fields.emplace_back(metadata->last_column_id, ++metadata->last_partition_id, name,
                          Transform::Identity());
    }
    if (i >= first_width) {
      metadata->partition_specs.push_back(
          PartitionSpec::Make(i - first_width, fields).value());
    }
  }
  metadata->schemas.push_back(std::make_shared<Schema>(std::move(columns)));
  metadata->default_spec_id = specs - 1;
  return metadata;
}

PartitionValues MakeValues(const PartitionSpec& spec, int key) {
  std::vector<Literal> values;
  for (const auto& field : spec.fields()) {
    values.push_back(Literal::Int(key + field.field_id()));
  }
  return PartitionValues(std::move(values));
}

void BM_PartitionProjection(benchmark::State& state) {
  const auto metadata = MakeMetadata(state.range(0), state.range(1));
  const auto type = internal::UnifiedPartitionType(*metadata).value();
  // Project the oldest spec so evolution also exercises missing fields.
  const auto& spec = *metadata->partition_specs.front();
  const auto values = MakeValues(spec, 42);
  internal::PartitionProjection projection(*type, spec);
  while (state.KeepRunning()) {
    auto result = projection.Project(values);
    if (!result) {
      state.SkipWithError(result.error().message.c_str());
      break;
    }
    benchmark::DoNotOptimize(*result);
  }
  state.SetItemsProcessed(state.iterations());
}

Result<std::unique_ptr<MetadataTable>> MakeTable(int width, int specs, int groups) {
  auto metadata = MakeMetadata(width, specs);
  std::shared_ptr<FileIO> io = arrow::MakeMockFileIO();
  const std::string list_path = "manifest-list.avro";
  ICEBERG_ASSIGN_OR_RAISE(
      auto list, ManifestListWriter::MakeWriter(2, 1, std::nullopt, list_path, io,
                                                /*sequence_number=*/1));
  for (int m = 0; m < kManifests; ++m) {
    const auto& spec = metadata->partition_specs[m % specs];
    ICEBERG_ASSIGN_OR_RAISE(
        auto writer, ManifestWriter::MakeWriter(2, 1, std::format("manifest-{}.avro", m),
                                                io, spec, metadata->schemas.front()));
    for (int i = 0; i < kFilesPerManifest; ++i) {
      // Cycle independently within each spec to control output cardinality.
      const int key = ((m / specs) * kFilesPerManifest + i) % groups;
      auto file = std::make_shared<DataFile>();
      file->file_path = std::format("data-{}-{}.parquet", m, i);
      file->partition = MakeValues(*spec, key);
      file->record_count = 1;
      file->file_size_in_bytes = 1024;
      ICEBERG_RETURN_UNEXPECTED(writer->WriteAddedEntry(std::move(file)));
    }
    ICEBERG_RETURN_UNEXPECTED(writer->Close());
    ICEBERG_ASSIGN_OR_RAISE(auto manifest, writer->ToManifestFile());
    ICEBERG_RETURN_UNEXPECTED(list->Add(manifest));
  }
  ICEBERG_RETURN_UNEXPECTED(list->Close());
  metadata->last_sequence_number = 1;
  metadata->current_snapshot_id = 1;
  metadata->snapshots.push_back(std::make_shared<Snapshot>(
      Snapshot{.snapshot_id = 1, .sequence_number = 1, .manifest_list = list_path}));
  ICEBERG_ASSIGN_OR_RAISE(
      auto table, StaticTable::Make(TableIdentifier{.name = "bench"}, std::move(metadata),
                                    "metadata.json", io));
  return table->Inspect(MetadataTableKind::kPartitions);
}

Status Scan(const MetadataTable& table, int expected_rows) {
  ICEBERG_ASSIGN_OR_RAISE(auto builder, table.NewScan());
  ICEBERG_ASSIGN_OR_RAISE(auto scan, builder->Build());
  ICEBERG_ASSIGN_OR_RAISE(auto stream, scan->ToArrowArrayStream());
  ICEBERG_ARROW_ASSIGN_OR_RETURN(auto reader, ::arrow::ImportRecordBatchReader(&stream));
  int64_t rows = 0;
  int64_t files = 0;
  while (true) {
    ICEBERG_ARROW_ASSIGN_OR_RETURN(auto batch, reader->Next());
    if (!batch) {
      break;
    }
    const auto counts = std::static_pointer_cast<::arrow::Int32Array>(
        batch->GetColumnByName("file_count"));
    ICEBERG_CHECK(counts != nullptr, "Missing file_count column");
    rows += batch->num_rows();
    for (int64_t i = 0; i < batch->num_rows(); ++i) {
      files += counts->Value(i);
    }
  }
  ICEBERG_CHECK(rows == expected_rows && files == kFiles,
                "Unexpected scan result: {} partitions, {} files", rows, files);
  return {};
}

void BM_PartitionsTableScan(benchmark::State& state) {
  const int specs = state.range(1);
  const int groups = state.range(2);
  auto table = MakeTable(state.range(0), specs, groups);
  if (!table) {
    state.SkipWithError(table.error().message.c_str());
    return;
  }

  while (state.KeepRunning()) {
    if (auto status = Scan(**table, specs * groups); !status) {
      state.SkipWithError(status.error().message.c_str());
      break;
    }
  }
  state.SetItemsProcessed(state.iterations() * kFiles);
}

BENCHMARK(BM_PartitionProjection)
    ->ArgNames({"fields", "specs"})
    ->Args({0, 1})
    ->Args({1, 1})
    ->Args({4, 1})
    ->Args({8, 1})
    ->Args({4, 4});

BENCHMARK(BM_PartitionsTableScan)
    ->ArgNames({"fields", "specs", "groups_per_spec"})
    ->Args({0, 1, 1})
    ->Args({1, 1, 256})
    ->Args({4, 1, 256})
    ->Args({8, 1, 256})
    ->Args({4, 4, 256})
    ->Args({4, 1, kFiles})
    ->UseRealTime()
    ->Unit(benchmark::kMillisecond);

}  // namespace
}  // namespace iceberg

int main(int argc, char** argv) {
  iceberg::avro::RegisterAll();
  benchmark::Initialize(&argc, argv);
  if (benchmark::ReportUnrecognizedArguments(argc, argv)) {
    return 1;
  }
  benchmark::RunSpecifiedBenchmarks();
  benchmark::Shutdown();
  return 0;
}
