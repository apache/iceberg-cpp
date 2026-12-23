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

#include "tools/cli/scan.h"

#include <algorithm>
#include <cstdint>
#include <limits>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include <arrow/c/bridge.h>
#include <arrow/record_batch.h>
#include <nlohmann/json.hpp>

#include "iceberg/arrow/arrow_status_internal.h"
#include "iceberg/data/file_scan_task_reader.h"
#include "iceberg/data_table_scan.h"
#include "iceberg/inspect/metadata_scan.h"
#include "iceberg/inspect/metadata_table.h"
#include "iceberg/json_serde_internal.h"
#include "iceberg/name_mapping.h"
#include "iceberg/scan_task_planning_internal.h"
#include "iceberg/schema.h"
#include "iceberg/schema_field.h"
#include "iceberg/table.h"
#include "iceberg/table_properties.h"
#include "iceberg/table_scan.h"
#include "iceberg/util/content_file_util.h"
#include "iceberg/util/macros.h"
#include "tools/cli/options.h"
#include "tools/cli/output.h"

namespace iceberg::cli {
namespace {

constexpr int64_t kDefaultLimit = 20;
constexpr int64_t kDefaultMaxBytes = 512LL * 1024 * 1024;

// Schema::Select ignores unknown names and does not preserve the requested order.
Result<std::shared_ptr<Schema>> Project(const std::shared_ptr<Schema>& schema,
                                        const std::vector<std::string>& columns) {
  if (columns.empty() ||
      (columns.size() == 1 && columns.front() == Schema::kAllColumns)) {
    return schema;
  }
  std::vector<SchemaField> fields;
  for (const auto& name : columns) {
    ICEBERG_ASSIGN_OR_RAISE(auto field, schema->GetFieldByName(name));
    ICEBERG_PRECHECK(field, "Unknown top-level column '{}'", name);
    ICEBERG_PRECHECK(!std::ranges::contains(fields, name, &SchemaField::name),
                     "Duplicate column '{}'", name);
    fields.push_back(field->get());
  }
  return std::make_shared<Schema>(std::move(fields), schema->schema_id());
}

void PrintHeader(const Schema& schema) {
  std::vector<std::string> names;
  for (const auto& field : schema.fields()) {
    names.emplace_back(field.name());
  }
  PrintRow(std::move(names));
}

Status ReadRows(ArrowArrayStream& stream, int64_t& remaining) {
  ICEBERG_ARROW_ASSIGN_OR_RETURN(auto reader, ::arrow::ImportRecordBatchReader(&stream));
  while (remaining > 0) {
    ICEBERG_ARROW_ASSIGN_OR_RETURN(auto batch, reader->Next());
    if (!batch) {
      break;
    }
    const auto count = std::min(remaining, batch->num_rows());
    ICEBERG_RETURN_UNEXPECTED(PrintBatch(*batch, count));
    remaining -= count;
  }
  return {};
}

// TODO(cli): Support selecting the latest snapshots by commit time.
Status Inspect(const Table& table, const Options& options) {
  // TODO(cli): Warn when REFS omits snapshots needed to determine ancestry.
  ICEBERG_ASSIGN_OR_RAISE(auto metadata, table.Inspect(*options.metadata_table));
  ICEBERG_ASSIGN_OR_RAISE(auto projected, Project(metadata->schema(), options.columns));
  ICEBERG_ASSIGN_OR_RAISE(auto builder, metadata->NewScan());
  ICEBERG_ASSIGN_OR_RAISE(auto scan, builder->Project(projected).Build());
  ICEBERG_ASSIGN_OR_RAISE(auto stream, scan->ToArrowArrayStream());
  PrintHeader(*projected);
  auto remaining = options.limit.value_or(std::numeric_limits<int64_t>::max());
  return ReadRows(stream, remaining);
}

}  // namespace

Status Scan(const Table& table, const Options& options) {
  if (options.metadata_table) {
    return Inspect(table, options);
  }

  // TODO(cli): Bind filters against the selected snapshot's schema
  ICEBERG_ASSIGN_OR_RAISE(auto schema, table.schema());
  ICEBERG_ASSIGN_OR_RAISE(auto projected, Project(schema, options.columns));
  ICEBERG_ASSIGN_OR_RAISE(auto builder, table.NewScan());
  ICEBERG_ASSIGN_OR_RAISE(auto scan, builder->Project(projected).Build());

  // A REST plan may vend credentials scoped to this scan.
  ICEBERG_ASSIGN_OR_RAISE(auto tasks, scan->PlanFilesStream());
  FileScanTaskReader::Options reader_options{.io = scan->io(),
                                             .table_schema = schema,
                                             .schemas = scan->metadata()->schemas,
                                             .projected_schema = projected,
                                             .case_sensitive = scan->is_case_sensitive(),
                                             .apply_residuals = true};
  const auto& properties = scan->metadata()->properties.configs();
  auto mapping = properties.find(std::string(TableProperties::kDefaultNameMapping));
  if (mapping != properties.end()) {
    ICEBERG_ASSIGN_OR_RAISE(auto json, FromJsonString(mapping->second));
    ICEBERG_ASSIGN_OR_RAISE(reader_options.name_mapping, NameMappingFromJson(json));
  }
  ICEBERG_ASSIGN_OR_RAISE(auto reader,
                          FileScanTaskReader::Make(std::move(reader_options)));

  PrintHeader(*projected);
  auto remaining_rows = options.limit.value_or(kDefaultLimit);
  const auto max_bytes = options.max_bytes.value_or(kDefaultMaxBytes);
  auto remaining_bytes = max_bytes;
  while (remaining_rows > 0) {
    ICEBERG_ASSIGN_OR_RAISE(auto next, tasks->Next());
    if (!next) {
      break;
    }
    const auto& task = **next;
    ICEBERG_PRECHECK(
        task.length() >= 0 &&
            std::ranges::none_of(task.delete_files(),
                                 [](const auto& file) {
                                   return ContentFileUtil::ContentSizeInBytes(*file) < 0;
                                 }),
        "Negative file size in scan task");
    ICEBERG_ASSIGN_OR_RAISE(auto bytes,
                            internal::TaskGroupWeight(task, /*open_file_cost=*/0));
    ICEBERG_PRECHECK(bytes <= remaining_bytes,
                     "Scan exceeds --max-bytes {} (data and delete files)", max_bytes);
    remaining_bytes -= bytes;
    ICEBERG_ASSIGN_OR_RAISE(auto stream, reader->Open(task));
    ICEBERG_RETURN_UNEXPECTED(ReadRows(stream, remaining_rows));
  }
  return {};
}

}  // namespace iceberg::cli
