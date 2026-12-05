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

#include <memory>
#include <string>
#include <string_view>

#include <nlohmann/json_fwd.hpp>

#include "iceberg/iceberg_export.h"
#include "iceberg/result.h"
#include "iceberg/view/view_metadata.h"

namespace iceberg {

/// \brief Serialize a representation, preserving unknown representation fields.
ICEBERG_EXPORT Result<nlohmann::json> ToJson(const ViewRepresentation& representation);
ICEBERG_EXPORT Result<ViewRepresentation> ViewRepresentationFromJson(
    const nlohmann::json& json);

/// \brief Serialize the fields of a view version.
/// Metadata validation checks schema references and per-version dialect uniqueness.
ICEBERG_EXPORT Result<nlohmann::json> ToJson(const ViewVersion& version);
ICEBERG_EXPORT Result<ViewVersion> ViewVersionFromJson(const nlohmann::json& json);

ICEBERG_EXPORT nlohmann::json ToJson(const ViewHistoryEntry& entry);
ICEBERG_EXPORT Result<ViewHistoryEntry> ViewHistoryEntryFromJson(
    const nlohmann::json& json);

/// \brief Serialize view metadata using the same structural checks as parsing.
/// Does not enforce the stricter ViewMetadata::Validate() creation checks.
ICEBERG_EXPORT Result<nlohmann::json> ToJson(const ViewMetadata& metadata);
ICEBERG_EXPORT Result<std::string> ToJsonString(const ViewMetadata& metadata);

/// \brief Parse view metadata, checking supported format, schema structure and IDs.
/// Missing references and duplicate dialects are accepted for compatibility with
/// existing metadata. Use ViewMetadata::Validate() for strict creation checks.
/// Structural JSON errors return kJsonParseError; invalid schema structure and
/// duplicate IDs return kValidationFailed.
ICEBERG_EXPORT Result<std::unique_ptr<ViewMetadata>> ViewMetadataFromJson(
    const nlohmann::json& json);

/// \brief Parse view metadata, rejecting integer literals outside the signed or
/// unsigned 64-bit ranges rather than silently rounding unknown payload values.
ICEBERG_EXPORT Result<std::unique_ptr<ViewMetadata>> ViewMetadataFromJsonString(
    std::string_view json_string);

}  // namespace iceberg
