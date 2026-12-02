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

#include "iceberg/result.h"
#include "iceberg/view/type_fwd.h"

namespace iceberg::internal {

// Shared by parsing and by write-path validation so existing metadata can round
// trip even when strict creation checks fail. Require supported format, valid
// schema structure, unique IDs and non-null entries. References, UUID/location
// values, non-empty lists and SQL dialect constraints belong to
// ViewMetadata::Validate().
Status ValidateViewMetadataForRead(const ViewMetadata& metadata);

// Field-level checks on top of the read checks: every schema field, including
// nested fields, must pass SchemaField::Validate so names, types, and defaults
// survive a JSON round trip. Used by ViewMetadata::Validate() and by
// serialization to fail fast instead of emitting metadata that cannot be read
// back. Parsing stays lenient so existing metadata with legacy quirks can round
// trip.
Status ValidateViewMetadataForWrite(const ViewMetadata& metadata);

}  // namespace iceberg::internal
