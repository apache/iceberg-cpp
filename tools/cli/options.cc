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

#include "tools/cli/options.h"

#include <algorithm>
#include <array>
#include <iostream>
#include <ranges>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iceberg/inspect/metadata_table.h"
#include "iceberg/util/macros.h"
#include "iceberg/util/string_util.h"

namespace iceberg::cli {
namespace {

using enum Command;

struct CommandInfo {
  Command command;
  std::string_view name;
  std::string_view usage;
};

constexpr std::array<CommandInfo, 8> kCommands = {{
    {.command = kCatalog, .name = "catalog", .usage = "list | show [name]"},
    {.command = kList, .name = "ls", .usage = "[namespace] [--namespaces]"},
    {.command = kDescribe, .name = "describe", .usage = "<table>"},
    {.command = kSchema, .name = "schema", .usage = "<table>"},
    {.command = kProperties, .name = "properties", .usage = "<table>"},
    {.command = kMetadata, .name = "metadata", .usage = "<table>"},
    {.command = kInspect,
     .name = "inspect",
     .usage = "<table> <kind> [--select columns] [--limit n]"},
    {.command = kScan,
     .name = "scan",
     .usage = "<table> [--select columns] [--limit n] [--max-bytes n]"},
}};

constexpr std::array<std::pair<std::string_view, MetadataTableKind>, 4> kTables = {{
    {"snapshots", MetadataTableKind::kSnapshots},
    {"history", MetadataTableKind::kHistory},
    {"refs", MetadataTableKind::kRefs},
    {"manifests", MetadataTableKind::kManifests},
}};

Result<std::vector<std::string>> Split(std::string_view input, char delimiter) {
  ICEBERG_PRECHECK(!input.empty(), "Empty component in identifier or column list");
  std::vector<std::string> parts;
  for (auto token : std::views::split(input, delimiter)) {
    std::string_view part(token.begin(), token.end());
    const auto start = delimiter == ',' ? part.find_first_not_of(' ') : 0;
    ICEBERG_PRECHECK(start < part.size(), "Empty component in identifier or column list");
    if (delimiter == ',') {
      part = part.substr(start, part.find_last_not_of(' ') - start + 1);
    }
    parts.emplace_back(part);
  }
  return parts;
}

Status ParseCommand(std::span<const std::string_view> args, Options& options) {
  ICEBERG_PRECHECK(!args.empty(), "Missing command. See --help");
  const auto cmd = std::ranges::find(kCommands, args.front(), &CommandInfo::name);
  ICEBERG_PRECHECK(cmd != kCommands.end(), "Unknown command '{}'. See --help",
                   args.front());
  options.command = cmd->command;
  args = args.subspan(1);

  if (options.command == kCatalog) {
    if (args.size() == 1 && args.front() == "list") {
      options.list_catalogs = true;
    } else if (!args.empty() && args.front() == "show" && args.size() <= 2) {
      if (args.size() == 2) {
        ICEBERG_PRECHECK(!args.back().empty(), "Catalog name cannot be empty");
        options.catalog = args.back();
      }
    } else {
      return InvalidArgument("Expected catalog list or catalog show [name]");
    }
    return {};
  }
  if (options.command == kList && args.empty()) {
    return {};
  }
  ICEBERG_PRECHECK(args.size() == (options.command == kInspect ? 2 : 1), "Expected {} {}",
                   cmd->name, cmd->usage);
  auto& levels = options.identifier.ns.levels;
  ICEBERG_ASSIGN_OR_RAISE(levels, Split(args.front(), /*delimiter=*/'.'));
  if (options.command != kList) {
    options.identifier.name = std::move(levels.back());
    levels.pop_back();
  }
  if (options.command == kInspect) {
    for (auto [name, kind] : kTables) {
      if (name == args.back()) {
        options.metadata_table = kind;
        return {};
      }
    }
    return InvalidArgument("Unknown metadata table '{}'. See --help", args.back());
  }
  return {};
}

}  // namespace

void PrintHelp() {
  std::cout
      << "Usage: iceberg-cli [--config file] [--catalog name] <command> [arguments]\n\n";
  for (const auto& cmd : kCommands) {
    std::cout << "  " << cmd.name << ' ' << cmd.usage << '\n';
  }
  std::cout << "\nMetadata tables:";
  for (const auto& table : kTables) {
    std::cout << ' ' << table.first;
  }
  std::cout << "\nScan defaults: 20 rows, 512 MiB\n";
}

Result<Options> ParseArgs(std::span<const std::string_view> args) {
  Options options;
  std::vector<std::string_view> positional;
  for (size_t i = 0; i < args.size(); ++i) {
    auto arg = args[i];
    if (arg == "-h" || arg == "--help") {
      return Options{};
    }
    if (!arg.starts_with('-')) {
      positional.push_back(arg);
      continue;
    }
    if (arg == "--namespaces") {
      options.namespaces = true;
      continue;
    }

    const auto pos = arg.find('=');
    const auto key = arg.substr(0, pos);
    std::string_view value;
    if (pos != std::string_view::npos) {
      value = arg.substr(pos + 1);
    } else if (i + 1 < args.size() && !args[i + 1].starts_with("--")) {
      value = args[++i];
    }
    if (key == "--config" || key == "--catalog") {
      ICEBERG_PRECHECK(!value.empty(), "Missing value for {}", key);
      auto& target = key == "--config" ? options.config : options.catalog;
      target = value;
    } else if (key == "--select") {
      ICEBERG_ASSIGN_OR_RAISE(options.columns, Split(value, /*delimiter=*/','));
    } else if (key == "--limit" || key == "--max-bytes") {
      auto n = StringUtils::ParseNumber<int64_t>(value);
      ICEBERG_PRECHECK(n && *n > 0, "{} requires a positive integer", key);
      auto& target = key == "--limit" ? options.limit : options.max_bytes;
      ICEBERG_PRECHECK(!target, "Duplicate option '{}'", key);
      target = *n;
    } else {
      return InvalidArgument("Unknown option '{}'", key);
    }
  }
  ICEBERG_RETURN_UNEXPECTED(ParseCommand(positional, options));
  ICEBERG_PRECHECK(!options.namespaces || options.command == kList,
                   "--namespaces requires ls");
  ICEBERG_PRECHECK(!options.max_bytes || options.command == kScan,
                   "--max-bytes requires scan");
  ICEBERG_PRECHECK((options.columns.empty() && !options.limit) ||
                       options.command == kScan || options.command == kInspect,
                   "--select and --limit require scan or inspect");
  return options;
}

}  // namespace iceberg::cli
