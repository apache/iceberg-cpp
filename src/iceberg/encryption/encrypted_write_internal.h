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

/// \file iceberg/encryption/encrypted_write_internal.h
/// Helpers for writers that create the files of encrypted tables.

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "iceberg/encryption/type_fwd.h"
#include "iceberg/file_format.h"
#include "iceberg/file_io.h"
#include "iceberg/iceberg_export.h"
#include "iceberg/result.h"

namespace iceberg {
struct WriterOptions;
}  // namespace iceberg

namespace iceberg::internal {

/// \brief How a writer encrypts a new file of an encrypted table.
enum class FileEncryptionMode {
  /// The writer writes an AES GCM stream (Avro, Puffin).
  kStream,
  /// The writer encrypts natively (Parquet modular encryption) and writes to the plain
  /// file.
  kNative,
};

/// \brief The FileIO a writer uses to create a new file, with the file's key metadata.
struct FileIOForWriteResult {
  std::shared_ptr<FileIO> io;
  /// The key metadata of the new file, or null if the file is not encrypted.
  std::shared_ptr<NativeEncryptionKeyMetadata> key_metadata;
};

/// \brief The FileIO a writer uses to create the single file at `file_location`.
///
/// If `io` is not an EncryptingFileIO, or its encryption manager does not encrypt,
/// returns `io` and no key metadata. Otherwise generates the key metadata of the new
/// file and returns a write-only FileIO that creates only `file_location`: as an AES
/// GCM stream in kStream mode, or as the plain file for a native writer in kNative mode.
ICEBERG_EXPORT Result<FileIOForWriteResult> FileIOForWrite(
    const std::shared_ptr<FileIO>& io, std::string file_location,
    FileEncryptionMode mode);

/// \brief Set up `options` to write a new data or delete file of `format`.
///
/// With the EncryptingFileIO of an encrypted table, Parquet files are encrypted
/// natively (options.key_metadata) and other formats are written as AES GCM streams
/// (options.io); ORC files are rejected. Returns the key metadata of the file, or null
/// if it is not encrypted.
ICEBERG_EXPORT Result<std::shared_ptr<NativeEncryptionKeyMetadata>> PrepareEncryptedWrite(
    FileFormatType format, WriterOptions& options);

/// \brief The key metadata to record for a written file: `key_metadata` with the
/// stored (encrypted) file length, or empty if the file is not encrypted.
ICEBERG_EXPORT Result<std::vector<uint8_t>> KeyMetadataWithLength(
    const std::shared_ptr<NativeEncryptionKeyMetadata>& key_metadata,
    int64_t stored_length);

}  // namespace iceberg::internal
