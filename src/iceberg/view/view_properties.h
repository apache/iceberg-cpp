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

/// \file iceberg/view/view_properties.h
/// \brief Define typed view property helpers.

#include <cstdint>
#include <string>
#include <unordered_map>

#include "iceberg/iceberg_export.h"
#include "iceberg/util/config.h"

namespace iceberg {

/// \brief Properties for creating, replacing and updating Iceberg views.
/// Values remain strings in metadata; typed access uses the Iceberg defaults.
class ICEBERG_EXPORT ViewProperties : public ConfigBase<ViewProperties> {
 public:
  template <typename T>
  using Entry = const ConfigBase<ViewProperties>::Entry<T>;

  /// Number of view versions to retain when expiring version history.
  inline static Entry<int32_t> kVersionHistorySize{"version.history.num-entries", 10};
  /// Whether replacing a view may remove an existing SQL dialect.
  inline static Entry<bool> kReplaceDropDialectAllowed{"replace.drop-dialect.allowed",
                                                       false};
  /// Compression codec for newly written view metadata files.
  inline static Entry<std::string> kMetadataCompression{
      "write.metadata.compression-codec", "gzip"};
  /// Override for metadata file locations; empty uses the view's metadata directory.
  inline static Entry<std::string> kWriteMetadataLocation{"write.metadata.path", ""};
  /// User-supplied view description.
  inline static Entry<std::string> kComment{"comment", ""};

  /// \brief Create typed properties from a string map, retaining unknown keys.
  static ViewProperties FromMap(std::unordered_map<std::string, std::string> properties);
};

}  // namespace iceberg
