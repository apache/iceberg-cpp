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

/// \file iceberg/encryption/encrypting_file_io_internal.h
/// FileIO adapter for readers that open a file through (FileIO, path).

#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>

#include "iceberg/file_io.h"
#include "iceberg/iceberg_export.h"
#include "iceberg/result.h"

namespace iceberg::internal {

/// \brief The FileIO a reader uses to open the single file at `file_location`.
///
/// Without key metadata, returns `io` itself. With key metadata, even when it is empty,
/// returns a read-only FileIO that opens only `file_location` and decrypts it through
/// the EncryptingFileIO `io`; opening any other location fails. Fails if `io` is not an
/// EncryptingFileIO.
ICEBERG_EXPORT Result<std::shared_ptr<FileIO>> FileIOForFile(
    const std::shared_ptr<FileIO>& io, std::string file_location,
    std::optional<std::span<const uint8_t>> key_metadata);

/// \brief The FileIO a reader uses to open a snapshot's manifest list.
///
/// Without `key_id`, returns `io` itself. With `key_id`, resolves the manifest list's
/// key metadata through the encryption manager of the EncryptingFileIO `io`, then
/// returns FileIOForFile(io, manifest_list_location, key metadata). Fails if `io` is
/// not an EncryptingFileIO.
ICEBERG_EXPORT Result<std::shared_ptr<FileIO>> FileIOForManifestList(
    const std::shared_ptr<FileIO>& io, std::string manifest_list_location,
    const std::optional<std::string>& key_id);

}  // namespace iceberg::internal
