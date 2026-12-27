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

#include "tools/cli/config.h"

#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>

#include <nlohmann/json.hpp>

#include "iceberg/catalog/rest/catalog_properties.h"
#include "iceberg/util/macros.h"
#include "tools/cli/options.h"
#include "tools/cli/output.h"

namespace iceberg::cli {
namespace {

using Json = nlohmann::ordered_json;

constexpr std::string_view kCatalogs = "catalogs";
constexpr std::string_view kDefaultCatalog = "default-catalog";

Result<std::string> ExpandEnv(std::string_view value) {
  std::string result;
  while (true) {
    const auto start = value.find("${");
    if (start == std::string_view::npos) {
      result.append(value);
      return result;
    }
    result.append(value.substr(0, start));
    value.remove_prefix(start + 2);
    const auto end = value.find('}');
    ICEBERG_PRECHECK(end != std::string_view::npos && end != 0,
                     "Invalid environment variable reference in catalog configuration");
    std::string key(value.substr(0, end));
    const char* replacement = std::getenv(key.c_str());
    ICEBERG_PRECHECK(replacement != nullptr, "Environment variable {} is not set", key);
    result.append(replacement);
    value.remove_prefix(end + 1);
  }
}

Result<Json> ReadConfig(const Options& options) {
  std::filesystem::path path(options.config);
  if (path.empty()) {
    auto* home = std::getenv("HOME");
#ifdef _WIN32
    if (!home || !*home) {
      home = std::getenv("USERPROFILE");
    }
#endif
    ICEBERG_PRECHECK(home && *home, "Set --config or HOME");
    path = std::filesystem::path(home) / ".config" / "iceberg" / "config.json";
  }
  std::ifstream input(path);
  ICEBERG_PRECHECK(input.is_open(), "Cannot open config file {}", path.string());
  auto config = Json::parse(input, /*cb=*/nullptr, /*allow_exceptions=*/false);
  ICEBERG_PRECHECK(config.contains(kCatalogs) && config.at(kCatalogs).is_object(),
                   "Expected a JSON configuration with a catalogs object in {}",
                   path.string());
  ICEBERG_PRECHECK(
      !config.contains(kDefaultCatalog) || config.at(kDefaultCatalog).is_string(),
      "Expected a string for default-catalog");
  return config;
}

std::string DefaultCatalog(const Json& config) {
  const auto& catalogs = config.at(kCatalogs);
  auto name = config.value(kDefaultCatalog, /*default_value=*/"");
  return name.empty() && catalogs.size() == 1 ? catalogs.begin().key() : name;
}

Result<std::string> CatalogName(const Options& options, const Json& config) {
  const auto& catalogs = config.at(kCatalogs);
  const auto name = options.catalog.empty() ? DefaultCatalog(config) : options.catalog;
  ICEBERG_PRECHECK(!name.empty(), "Set --catalog or default-catalog");
  ICEBERG_PRECHECK(catalogs.contains(name) && catalogs.at(name).is_object(),
                   "Catalog '{}' not found", name);
  return name;
}

}  // namespace

Status ShowCatalogs(const Options& options) {
  ICEBERG_ASSIGN_OR_RAISE(auto config, ReadConfig(options));
  const auto& catalogs = config.at(kCatalogs);
  if (options.list_catalogs) {
    const auto default_name = DefaultCatalog(config);
    PrintRow({"catalog", "default"});
    for (const auto& [name, entry] : catalogs.items()) {
      PrintRow({name, name == default_name ? "true" : "false"});
    }
    return {};
  }
  ICEBERG_ASSIGN_OR_RAISE(auto name, CatalogName(options, config));
  PrintRow({"catalog", name});
  for (const auto& [key, value] : catalogs.at(name).items()) {
    PrintRow({key, value.is_string() ? value.get<std::string>() : value.dump()});
  }
  return {};
}

Result<rest::RestCatalogProperties> LoadConfig(const Options& options) {
  ICEBERG_ASSIGN_OR_RAISE(auto config, ReadConfig(options));
  ICEBERG_ASSIGN_OR_RAISE(auto name, CatalogName(options, config));
  const auto& catalogs = config.at(kCatalogs);
  std::unordered_map<std::string, std::string> properties;
  for (const auto& [key, value] : catalogs.at(name).items()) {
    if (key == "type") {
      ICEBERG_PRECHECK(value == "rest", "Only REST catalogs are supported");
      continue;
    }
    ICEBERG_PRECHECK(value.is_string() || value.is_boolean() || value.is_number(),
                     "Expected a scalar value for property '{}'", key);
    if (value.is_string()) {
      ICEBERG_ASSIGN_OR_RAISE(properties[key],
                              ExpandEnv(value.get_ref<const std::string&>()));
    } else {
      properties[key] = value.dump();
    }
  }
  properties[rest::RestCatalogProperties::kName.key()] = name;
  properties.try_emplace(rest::RestCatalogProperties::kMetricsReportingEnabled.key(),
                         "false");
  return rest::RestCatalogProperties::FromMap(std::move(properties));
}

}  // namespace iceberg::cli
