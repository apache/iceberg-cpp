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

/// \file iceberg/util/content_cache.h
/// \brief Process-wide manifest content cache configuration.

#include <cstdint>

#include "iceberg/iceberg_export.h"
#include "iceberg/result.h"

namespace iceberg {

/// \brief Set the process-wide maximum number of retained manifest caches.
/// The limit defaults to 8 and must be positive. Lowering it immediately evicts
/// the least recently used caches. Active readers may retain bytes after eviction.
ICEBERG_EXPORT Status SetManifestCacheLimit(int32_t max_caches);

}  // namespace iceberg
