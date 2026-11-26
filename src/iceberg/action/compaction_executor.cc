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

#include "iceberg/action/compaction_executor.h"

#include <format>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include <nanoarrow/nanoarrow.hpp>
#include <nlohmann/json.hpp>

#include "iceberg/compaction_planner.h"
#include "iceberg/data/data_writer.h"
#include "iceberg/data/file_scan_task_reader.h"
#include "iceberg/data/output_file_cleanup_internal.h"
#include "iceberg/data_table_scan.h"
#include "iceberg/file_format.h"
#include "iceberg/file_io.h"
#include "iceberg/json_serde_internal.h"
#include "iceberg/location_provider.h"
#include "iceberg/manifest/manifest_entry.h"
#include "iceberg/metadata_columns.h"
#include "iceberg/name_mapping.h"
#include "iceberg/partition_spec.h"
#include "iceberg/schema.h"
#include "iceberg/snapshot.h"
#include "iceberg/table.h"
#include "iceberg/table_metadata.h"
#include "iceberg/table_properties.h"
#include "iceberg/update/rewrite_files.h"
#include "iceberg/util/content_file_util.h"
#include "iceberg/util/data_file_set.h"
#include "iceberg/util/macros.h"
#include "iceberg/util/struct_like_set.h"
#include "iceberg/util/uuid.h"

namespace iceberg {
namespace {

Result<std::shared_ptr<NameMapping>> DefaultNameMapping(
    const TableProperties& properties) {
  const auto& configs = properties.configs();
  auto it = configs.find(std::string(TableProperties::kDefaultNameMapping));
  if (it == configs.end()) return nullptr;
  ICEBERG_ASSIGN_OR_RAISE(auto json, FromJsonString(it->second));
  ICEBERG_ASSIGN_OR_RAISE(auto mapping, NameMappingFromJson(json));
  return std::shared_ptr<NameMapping>(std::move(mapping));
}

Result<std::shared_ptr<Schema>> RewriteSchema(const Table& table) {
  ICEBERG_ASSIGN_OR_RAISE(auto table_schema, table.schema());
  if (table.metadata()->format_version < 3) {
    return table_schema;
  }

  std::vector<SchemaField> fields(table_schema->fields().begin(),
                                  table_schema->fields().end());
  fields.push_back(MetadataColumns::kRowId);
  fields.push_back(MetadataColumns::kLastUpdatedSequenceNumber);
  ICEBERG_ASSIGN_OR_RAISE(auto schema,
                          Schema::Make(std::move(fields), table_schema->schema_id(),
                                       table_schema->IdentifierFieldIds()));
  return std::shared_ptr<Schema>(std::move(schema));
}

}  // namespace

class CompactionExecutor::Impl {
 public:
  explicit Impl(std::shared_ptr<Table> table) : table_(std::move(table)) {}

  Status Execute(const CompactionPlan& plan) {
    ICEBERG_PRECHECK(!terminal_, "Compaction executor is no longer usable");
    ICEBERG_RETURN_UNEXPECTED(Cleanup());
    if (plan.groups.empty()) return {};
    auto status = ExecutePlan(plan);
    if (!status.has_value()) {
      if (status.error().kind != ErrorKind::kCommitStateUnknown) {
        return internal::FailWithOutputCleanup(std::move(status.error()), *table_->io(),
                                               output_paths_);
      }
      terminal_ = true;
    }
    output_paths_.clear();
    return status;
  }

  Status Cleanup() { return internal::CleanupOutputFiles(*table_->io(), output_paths_); }

 private:
  Status ExecutePlan(const CompactionPlan& plan) {
    ICEBERG_RETURN_UNEXPECTED(table_->Refresh());
    ICEBERG_ASSIGN_OR_RAISE(auto snapshot, table_->current_snapshot());
    if (snapshot->snapshot_id != plan.source_snapshot_id) {
      return ValidationFailed(
          "Compaction plan snapshot {} is stale; current snapshot is {}",
          plan.source_snapshot_id, snapshot->snapshot_id);
    }
    ICEBERG_ASSIGN_OR_RAISE(auto table_schema, table_->schema());
    ICEBERG_ASSIGN_OR_RAISE(auto rewrite_schema, RewriteSchema(*table_));
    ICEBERG_ASSIGN_OR_RAISE(
        auto format, FileFormatTypeFromString(
                         table_->properties().Get(TableProperties::kDefaultFileFormat)));
    ICEBERG_PRECHECK(format != FileFormatType::kPuffin,
                     "Puffin is not a data file format");
    ICEBERG_ASSIGN_OR_RAISE(auto location_provider, table_->location_provider());

    ICEBERG_ASSIGN_OR_RAISE(auto inputs, ResolveInputs(plan));
    ICEBERG_ASSIGN_OR_RAISE(auto mapping, DefaultNameMapping(table_->properties()));
    ICEBERG_ASSIGN_OR_RAISE(auto reader, FileScanTaskReader::Make({
                                             .io = inputs.scan_io,
                                             .table_schema = std::move(table_schema),
                                             .schemas = table_->metadata()->schemas,
                                             .projected_schema = rewrite_schema,
                                             .name_mapping = std::move(mapping),
                                             .properties = table_->properties().configs(),
                                         }));

    std::vector<std::shared_ptr<DataFile>> added_files;
    for (size_t group_index = 0; group_index < plan.groups.size(); ++group_index) {
      ICEBERG_ASSIGN_OR_RAISE(
          auto file, RewriteGroup(plan.groups[group_index], group_index, format,
                                  rewrite_schema, inputs, *reader, *location_provider));
      if (file != nullptr) added_files.push_back(std::move(file));
    }

    ICEBERG_ASSIGN_OR_RAISE(auto rewrite, table_->NewRewriteFiles());
    rewrite->ValidateFromSnapshot(plan.source_snapshot_id)
        .SetDataSequenceNumber(snapshot->sequence_number)
        .Rewrite(inputs.data_files, inputs.delete_files, added_files, {});

    return rewrite->Commit();
  }

  struct PlanInputs {
    std::shared_ptr<FileIO> scan_io;
    std::unordered_map<std::string, std::shared_ptr<FileScanTask>> tasks;
    std::vector<std::shared_ptr<DataFile>> data_files;
    std::vector<std::shared_ptr<DataFile>> delete_files;
  };

  Result<PlanInputs> ResolveInputs(const CompactionPlan& plan) {
    // Treat the plan as a selection of paths. A filtered scan can omit deletes
    // that still apply to other rows of a file being rewritten in full.
    std::unordered_map<std::string, const CompactionGroup*> pending;
    for (const auto& group : plan.groups) {
      ICEBERG_PRECHECK(!group.files.empty(), "Compaction group must contain a file");
      for (const auto& file : group.files) {
        ICEBERG_PRECHECK(file.scan_task && file.scan_task->data_file(),
                         "Missing compaction input file");
        const auto& path = file.scan_task->data_file()->file_path;
        ICEBERG_PRECHECK(pending.emplace(path, &group).second,
                         "Duplicate compaction input data file: {}", path);
      }
    }

    ICEBERG_ASSIGN_OR_RAISE(auto builder, table_->NewScan());
    builder->UseSnapshot(plan.source_snapshot_id);
    ICEBERG_ASSIGN_OR_RAISE(auto scan, builder->Build());
    ICEBERG_ASSIGN_OR_RAISE(auto stream, scan->PlanFilesStream());
    PlanInputs inputs{.scan_io = scan->io()};
    DeleteFileSet deletes;
    while (!pending.empty()) {
      ICEBERG_ASSIGN_OR_RAISE(auto task, stream->Next());
      if (!task) {
        return ValidationFailed("Compaction inputs missing from the planned snapshot");
      }
      const auto& data = (*task)->data_file();
      auto it = pending.find(data->file_path);
      if (it == pending.end()) continue;
      const auto& group = *it->second;
      ICEBERG_ASSIGN_OR_RAISE(auto matches,
                              StructLikeEqual(data->partition, group.partition));
      ICEBERG_PRECHECK(data->partition_spec_id == group.partition_spec_id && matches,
                       "Compaction input does not match its group: {}", data->file_path);
      for (const auto& deletion : (*task)->delete_files()) {
        if (deletion->content != DataFile::Content::kPositionDeletes) continue;
        ICEBERG_ASSIGN_OR_RAISE(auto ref, ContentFileUtil::ReferencedDataFile(*deletion));
        if (ref == data->file_path && deletes.insert(deletion).second) {
          inputs.delete_files.push_back(deletion);
        }
      }
      inputs.data_files.push_back(data);
      inputs.tasks.emplace(data->file_path, std::move(*task));
      pending.erase(it);
    }
    return inputs;
  }

  Result<std::shared_ptr<DataFile>> RewriteGroup(
      const CompactionGroup& group, size_t group_index, FileFormatType format,
      const std::shared_ptr<Schema>& rewrite_schema, const PlanInputs& inputs,
      FileScanTaskReader& reader, LocationProvider& location_provider) {
    ICEBERG_ASSIGN_OR_RAISE(
        auto spec, table_->metadata()->PartitionSpecById(group.partition_spec_id));

    std::unique_ptr<DataWriter> writer;
    for (const auto& compaction_file : group.files) {
      const auto& path = compaction_file.scan_task->data_file()->file_path;
      const auto& input = *inputs.tasks.at(path);
      // REST may split one file into several tasks. Rewrite the whole file once.
      FileScanTask task(input.data_file(), input.delete_files(), /*filter=*/nullptr,
                        spec);
      ICEBERG_ASSIGN_OR_RAISE(auto opened, reader.Open(task));
      nanoarrow::UniqueArrayStream stream(&opened);
      while (true) {
        nanoarrow::UniqueArray batch;
        ArrowError error{};
        if (ArrowArrayStreamGetNext(stream.get(), batch.get(), &error) != NANOARROW_OK) {
          return IOError("Failed to read compaction input: {}", error.message);
        }
        if (!batch->release) break;
        if (batch->length == 0) {
          continue;
        }
        if (writer == nullptr) {
          const auto filename =
              std::format("compacted-{}-{}.{}", Uuid::GenerateV7().ToString(),
                          group_index, ToString(format));
          ICEBERG_ASSIGN_OR_RAISE(
              auto output_path,
              location_provider.NewDataLocation(*spec, group.partition, filename));
          output_paths_.insert(output_path);
          ICEBERG_ASSIGN_OR_RAISE(writer,
                                  DataWriter::Make({
                                      .path = output_path,
                                      .schema = rewrite_schema,
                                      .spec = spec,
                                      .partition = group.partition,
                                      .format = format,
                                      .io = table_->io(),
                                      .properties = table_->properties().configs(),
                                  }));
        }
        ICEBERG_RETURN_UNEXPECTED(writer->Write(batch.get()));
      }
    }

    if (writer != nullptr) {
      ICEBERG_RETURN_UNEXPECTED(writer->Close());
      ICEBERG_ASSIGN_OR_RAISE(auto metadata, writer->Metadata());
      ICEBERG_PRECHECK(metadata.data_files.size() == 1,
                       "Compaction writer produced {} data files",
                       metadata.data_files.size());
      return std::move(metadata.data_files.front());
    }
    return nullptr;
  }

  std::shared_ptr<Table> table_;
  std::set<std::string> output_paths_;
  bool terminal_ = false;
};

CompactionExecutor::CompactionExecutor(std::unique_ptr<Impl> impl)
    : impl_(std::move(impl)) {}

CompactionExecutor::~CompactionExecutor() = default;

Result<std::unique_ptr<CompactionExecutor>> CompactionExecutor::Make(
    std::shared_ptr<Table> table) {
  ICEBERG_PRECHECK(table != nullptr, "Cannot create compaction executor without table");
  return std::unique_ptr<CompactionExecutor>(
      new CompactionExecutor(std::make_unique<Impl>(std::move(table))));
}

Status CompactionExecutor::Execute(const CompactionPlan& plan) {
  return impl_->Execute(plan);
}

Status CompactionExecutor::Cleanup() { return impl_->Cleanup(); }

}  // namespace iceberg
