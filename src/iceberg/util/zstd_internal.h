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

#include <cstddef>
#include <span>
#include <vector>

#include "iceberg/result.h"

namespace iceberg {

/// \brief Compresses data into a single Zstandard frame that records the content size.
Result<std::vector<std::byte>> ZstdCompress(std::span<const std::byte> input);

/// \brief Decompresses a single Zstandard frame that records the content size.
///
/// Rejects skippable frames, data after the frame, and content sizes beyond the int32
/// range.
Result<std::vector<std::byte>> ZstdDecompress(std::span<const std::byte> input);

}  // namespace iceberg
