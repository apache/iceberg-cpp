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
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "iceberg/file_io.h"
#include "iceberg/util/config.h"

namespace iceberg::internal {

class ICEBERG_EXPORT ContentCacheProperties : public ConfigBase<ContentCacheProperties> {
 public:
  template <typename T>
  using Entry = const ConfigBase<ContentCacheProperties>::Entry<T>;

  inline static Entry<bool> kEnabled{"io.manifest.cache-enabled", false};
  inline static Entry<int64_t> kMaxTotalBytes{"io.manifest.cache.max-total-bytes",
                                              100 * 1024 * 1024};
  inline static Entry<int64_t> kMaxContentLength{"io.manifest.cache.max-content-length",
                                                 8 * 1024 * 1024};

  static ContentCacheProperties FromMap(
      std::unordered_map<std::string, std::string> properties);
};

using MetadataContent = std::shared_ptr<const std::vector<std::byte>>;

// The per-table handle owns its cached files. The process-wide registry tracks
// active caches through weak references and can evict their contents at capacity.
class ICEBERG_EXPORT ContentCache : public std::enable_shared_from_this<ContentCache> {
 public:
  // A cache and all its adapters use this FileIO for their entire lifetime.
  // Read manifests only after publication. Each path is written once and never
  // reused, even after deletion. Cached bytes remain readable until eviction or
  // an explicit clear. Bind a fresh cache when the FileIO or its namespace changes.
  // Returns nullptr when manifest caching is disabled.
  static Result<std::shared_ptr<ContentCache>> Make(
      std::shared_ptr<FileIO> io, const ContentCacheProperties& properties);
  ~ContentCache();
  // Return the previous process-wide capacity. The new capacity must be positive.
  static Result<int32_t> SetGlobalCapacity(int32_t max_caches);
  bool HasSameLimits(const ContentCache& other) const {
    return max_total_bytes_ == other.max_total_bytes_ &&
           max_content_length_ == other.max_content_length_;
  }
  // Keep the storage binding and validated limits, but give the caller its own LRU.
  std::shared_ptr<ContentCache> NewEmpty() const;
  // Writes go to the bound FileIO. Cleanup must delete directly through that FileIO.
  // ReadFile with an explicit byte count also goes directly to storage.
  std::shared_ptr<FileIO> Wrap();
  // If supplied, length must be the full manifest file length in bytes. The cache
  // trusts this value. Cache behavior is undefined if the length is incorrect.
  Result<std::unique_ptr<InputFile>> NewInputFile(
      std::string location, std::optional<size_t> length = std::nullopt);
  MetadataContent Find(std::string_view location);
  // Drop this table's entries and prevent its in-flight loads from refilling them.
  void Clear();

 private:
  struct Registration;
  class Registry;
  class ManifestFileIO;
  class CachedInputFile;
  friend struct ContentCacheTestAccess;
  ContentCache(std::shared_ptr<FileIO> io, size_t max_total_bytes,
               size_t max_content_length);

  struct Lookup {
    MetadataContent content;
    uint64_t generation;
  };
  // Capture the generation with the lookup. An older fill can serve its reader
  // but cannot repopulate this table after Clear().
  Lookup FindForLoad(std::string_view location);
  Result<MetadataContent> Insert(std::string_view location, MetadataContent content,
                                 uint64_t generation);
  bool CanCache(uint64_t size) const;
  MetadataContent FindLocked(std::string_view location);
  const std::shared_ptr<FileIO> io_;
  const size_t max_total_bytes_;
  const size_t max_content_length_;
  const std::shared_ptr<Registry> registry_;
  const std::shared_ptr<Registration> registration_;
  uint64_t generation_ = 0;
  std::mutex mutex_;
};

}  // namespace iceberg::internal
