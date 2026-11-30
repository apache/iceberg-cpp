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

#include <cstdint>
#include <functional>
#include <memory>
#include <unordered_map>

#include <parquet/type_fwd.h>

#include "iceberg/iceberg_bundle_export.h"
#include "iceberg/result.h"
#include "iceberg/type_fwd.h"

namespace parquet {

class RowGroupBloomFilterReader;

namespace arrow {
struct SchemaManifest;
}  // namespace arrow

}  // namespace parquet

namespace iceberg::parquet {

// Inclusive Bloom filtering, following Java's ParquetBloomRowGroupFilter.
// False proves that no row can match; true still requires residual evaluation.
class ICEBERG_BUNDLE_EXPORT ParquetBloomRowGroupFilter {
 public:
  using BloomReaderFactory =
      std::function<std::shared_ptr<::parquet::RowGroupBloomFilterReader>()>;

  static Result<std::unique_ptr<ParquetBloomRowGroupFilter>> Make(
      const std::shared_ptr<Expression>& filter,
      const ::parquet::SchemaDescriptor& file_schema);

  Result<bool> ShouldRead(const ::parquet::arrow::SchemaManifest& manifest,
                          const ::parquet::RowGroupMetaData& row_group,
                          const BloomReaderFactory& make_bloom_reader) const;

 private:
  ParquetBloomRowGroupFilter() = default;
  std::shared_ptr<Expression> bound_;
  std::unordered_map<int32_t, int> field_id_to_column_idx_;
};

}  // namespace iceberg::parquet
