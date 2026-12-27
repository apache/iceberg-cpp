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

#include <exception>
#include <iostream>
#include <map>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <arrow/io/interfaces.h>
#include <arrow/util/thread_pool.h>

#include "iceberg/arrow/arrow_io_util.h"
#include "iceberg/arrow/arrow_register.h"
#include "iceberg/arrow/arrow_status_internal.h"
#include "iceberg/avro/avro_register.h"
#include "iceberg/catalog.h"
#include "iceberg/catalog/rest/rest_catalog.h"
#include "iceberg/constants.h"
#include "iceberg/json_serde_internal.h"
#include "iceberg/parquet/parquet_register.h"
#include "iceberg/partition_spec.h"
#include "iceberg/schema.h"
#include "iceberg/sort_order.h"
#include "iceberg/table.h"
#include "iceberg/table_identifier.h"
#include "iceberg/table_metadata.h"
#include "iceberg/table_properties.h"
#include "iceberg/util/executor.h"
#include "iceberg/util/macros.h"
#include "iceberg/util/timepoint.h"
#include "tools/cli/config.h"
#include "tools/cli/options.h"
#include "tools/cli/output.h"
#include "tools/cli/scan.h"

namespace iceberg::cli {
namespace {

// The Arrow I/O pool outlives both the catalog and its OAuth2 refresh tasks.
class AuthExecutor final : public Executor {
 public:
  Status Submit(ExecutorTask task) override {
    ICEBERG_ARROW_RETURN_NOT_OK(
        ::arrow::io::default_io_context().executor()->Spawn(std::move(task)));
    return {};
  }
};

Status List(Catalog& catalog, const Options& options) {
  const auto& ns = options.identifier.ns;
  if (ns.levels.empty() || options.namespaces) {
    ICEBERG_ASSIGN_OR_RAISE(auto namespaces, catalog.ListNamespaces(ns));
    for (const auto& entry : namespaces) {
      PrintRow({entry.ToString()});
    }
  } else {
    ICEBERG_ASSIGN_OR_RAISE(auto tables, catalog.ListTables(ns));
    for (const auto& entry : tables) {
      PrintRow({entry.ToString()});
    }
  }
  return {};
}

Status Describe(const Table& table) {
  const auto& metadata = *table.metadata();
  ICEBERG_ASSIGN_OR_RAISE(auto spec, table.spec());
  ICEBERG_ASSIGN_OR_RAISE(auto order, table.sort_order());
  PrintRow({"table", table.name().ToString()});
  PrintRow({"table-uuid", table.uuid()});
  PrintRow({"format-version", std::to_string(metadata.format_version)});
  PrintRow({"location", std::string(table.location())});
  PrintRow({"metadata-location", std::string(table.metadata_file_location())});
  PrintRow({"current-schema-id", std::to_string(metadata.current_schema_id)});
  PrintRow({"partition-spec", spec->ToString()});
  PrintRow({"sort-order", order->ToString()});
  PrintRow({"current-snapshot-id", metadata.current_snapshot_id == kInvalidSnapshotId
                                       ? "null"
                                       : std::to_string(metadata.current_snapshot_id)});
  PrintRow({"last-updated-ms",
            std::to_string(UnixMsFromTimePointMs(metadata.last_updated_ms))});
  return {};
}

Status ShowSchema(const Table& table) {
  ICEBERG_ASSIGN_OR_RAISE(auto schema, table.schema());
  PrintRow({"id", "name", "type", "required", "doc"});
  for (const auto& field : schema->fields()) {
    PrintRow({std::to_string(field.field_id()), std::string(field.name()),
              field.type()->ToString(), field.optional() ? "false" : "true",
              std::string(field.doc())});
  }
  return {};
}

Status Run(std::span<const std::string_view> args) {
  ICEBERG_ASSIGN_OR_RAISE(auto options, ParseArgs(args));
  if (options.command == Command::kHelp) {
    PrintHelp();
    return {};
  }
  if (options.command == Command::kCatalog) {
    return ShowCatalogs(options);
  }

  ICEBERG_ASSIGN_OR_RAISE(auto config, LoadConfig(options));
  arrow::RegisterAll();
  avro::RegisterAll();
  parquet::RegisterAll();
  AuthExecutor executor;
  ICEBERG_ASSIGN_OR_RAISE(auto rest_catalog,
                          rest::RestCatalog::Make(config, /*client_factory=*/{},
                                                  /*auth_executor=*/&executor));
  ICEBERG_ASSIGN_OR_RAISE(auto catalog, rest_catalog->AsCatalog());
  if (options.command == Command::kList) {
    return List(*catalog, options);
  }

  ICEBERG_ASSIGN_OR_RAISE(auto table, catalog->LoadTable(options.identifier));
  switch (options.command) {
    case Command::kDescribe:
      return Describe(*table);
    case Command::kSchema:
      return ShowSchema(*table);
    case Command::kMetadata: {
      ICEBERG_ASSIGN_OR_RAISE(auto json, ToJsonString(*table->metadata()));
      std::cout << json << '\n';
      return {};
    }
    case Command::kProperties: {
      const auto& props = table->properties().configs();
      for (const auto& [key, value] :
           std::map<std::string, std::string>(props.begin(), props.end())) {
        PrintRow({key, value});
      }
      return {};
    }
    case Command::kInspect:
    case Command::kScan:
      return Scan(*table, options);
    default:
      return InvalidArgument("Expected a table command");
  }
}

}  // namespace
}  // namespace iceberg::cli

int main(int argc, char** argv) {
  std::vector<std::string_view> args(argv + 1, argv + argc);
  if (args.empty()) {
    iceberg::cli::PrintHelp();
    return 1;
  }
  int result = 0;
  try {
    auto status = iceberg::cli::Run(args);
    if (!status) {
      std::cerr << "iceberg-cli: " << status.error().message << '\n';
      result = 1;
    }
  } catch (const std::exception& error) {
    std::cerr << "iceberg-cli: " << error.what() << '\n';
    result = 1;
  }
#if ICEBERG_S3_ENABLED
  if (auto status = iceberg::arrow::FinalizeS3(); !status) {
    std::cerr << "iceberg-cli: " << status.error().message << '\n';
    result = 1;
  }
#endif
  return std::cout.flush() ? result : 1;
}
