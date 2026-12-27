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

#pragma once

/// \file tools/cli/options.h
/// \brief Command-line options for iceberg-cli.

#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iceberg/result.h"
#include "iceberg/table_identifier.h"
#include "iceberg/type_fwd.h"

namespace iceberg::cli {

enum class Command {
  kHelp,
  kCatalog,
  kList,
  kDescribe,
  kSchema,
  kProperties,
  kMetadata,
  kInspect,
  kScan
};

/// \brief Options for a single command.
struct Options {
  Command command = Command::kHelp;
  bool namespaces = false;
  bool list_catalogs = false;
  std::string config;
  std::string catalog;
  TableIdentifier identifier;
  std::optional<MetadataTableKind> metadata_table;
  std::vector<std::string> columns;
  std::optional<int64_t> limit;
  std::optional<int64_t> max_bytes;
};

/// \brief Parse arguments excluding the executable name.
Result<Options> ParseArgs(std::span<const std::string_view> args);

/// \brief Print the available commands and options.
void PrintHelp();

}  // namespace iceberg::cli
