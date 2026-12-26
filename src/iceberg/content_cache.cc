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

#include "iceberg/util/content_cache.h"

#include <algorithm>
#include <cstring>
#include <list>
#include <mutex>
#include <utility>

#include "iceberg/content_cache_internal.h"
#include "iceberg/util/cache_internal.h"
#include "iceberg/util/error_util_internal.h"
#include "iceberg/util/macros.h"
#include "iceberg/util/property_util.h"
#include "iceberg/util/string_util.h"

namespace iceberg::internal {

// Set io.manifest.cache-enabled=true to enable caching (off by default).
// Each table owns a Registration with its cached files. The process-wide Registry
// tracks these registrations. Both lists below show the most recently used item first.
//
//   Registry
//     |-- table A's Registration --> CachedFiles [m3: 6 MiB, m1: 4 MiB]
//     `-- table B's Registration --> CachedFiles [m2: 2 MiB]
//
// A read of A/m3 uses the cached bytes. On a miss, A reads from storage. It caches
// only whole, non-empty files that fit both limits:
//   - io.manifest.cache.max-content-length limits one file (default 8 MiB).
//     At the default, a 9 MiB file is read from storage and skipped by the cache.
//   - io.manifest.cache.max-total-bytes limits all files in one table (default 100 MiB).
//     If set to 10 MiB, adding a 3 MiB file to A evicts m1, leaving 9 MiB in A.
//
// SetGlobalCapacity limits the number of table caches in the process (default 8).
// With a limit of 2, caching the first file for table C drops B's entire cache.
// Clear() drops one table's files and advances its generation so older reads cannot
// add those files back.

using CachedFiles = LruCache<std::string, MetadataContent, StringHash, StringEqual>;

// Holds one table's cached files and its place in the registry's eviction order.
struct ContentCache::Registration {
  using Entries = std::list<std::weak_ptr<Registration>>;
  // Points to this table in the registry's list while files is set.
  Entries::iterator position;
  // Owns this table's file cache while the table is active in the registry.
  std::shared_ptr<CachedFiles> files;
  // Lets readers check for a miss using only the table mutex.
  std::weak_ptr<CachedFiles> last_files;
};

// A process-wide registry of table caches, which evicts the least recently used
// table cache when the process exceeds its cache limit.
class ContentCache::Registry {
 public:
  explicit Registry(int32_t capacity) : capacity_(capacity) {}

  static std::shared_ptr<Registry> Global() {
    // Match Iceberg Java's default for iceberg.io.manifest.cache.fileio-max.
    constexpr int32_t kDefaultMaxTableCaches = 8;
    // Handles keep the registry alive even when destroyed during static teardown.
    static auto registry = std::make_shared<Registry>(kDefaultMaxTableCaches);
    return registry;
  }

  std::shared_ptr<CachedFiles> Remove(Registration& entry) {
    std::lock_guard lock(mutex_);
    if (entry.files) {
      entries_.erase(entry.position);
    }
    return std::move(entry.files);
  }

  bool PromoteIfActive(const Registration& entry,
                       const std::shared_ptr<CachedFiles>& files) {
    std::lock_guard lock(mutex_);
    if (entry.files != files) {
      return false;
    }
    entries_.splice(entries_.begin(), entries_, entry.position);
    return true;
  }

  Result<std::shared_ptr<CachedFiles>> GetOrCreate(
      const std::shared_ptr<Registration>& entry, size_t max_total_bytes,
      std::shared_ptr<CachedFiles>& evicted) {
    std::lock_guard lock(mutex_);
    if (entry->files) {
      entries_.splice(entries_.begin(), entries_, entry->position);
    } else {
      ICEBERG_ASSIGN_OR_RAISE(auto cache,
                              CachedFiles::Make(static_cast<int64_t>(max_total_bytes)));
      auto files = std::make_shared<CachedFiles>(std::move(cache));
      entry->position = entries_.emplace(entries_.begin(), entry);
      entry->files = std::move(files);
      if (std::cmp_greater(entries_.size(), capacity_)) {
        evicted = PopLeastRecentlyUsed();
      }
    }
    return entry->files;
  }

  Result<int32_t> SetCapacity(int32_t capacity) {
    ICEBERG_PRECHECK(capacity > 0, "Global manifest cache limit must be positive, got {}",
                     capacity);
    std::vector<std::shared_ptr<CachedFiles>> evicted;
    std::lock_guard lock(mutex_);
    if (std::cmp_greater(entries_.size(), capacity)) {
      evicted.reserve(entries_.size() - static_cast<size_t>(capacity));
      while (std::cmp_greater(entries_.size(), capacity)) {
        evicted.push_back(PopLeastRecentlyUsed());
      }
    }
    return std::exchange(capacity_, capacity);
  }

 private:
  std::shared_ptr<CachedFiles> PopLeastRecentlyUsed() {
    auto entry = entries_.back().lock();
    entries_.pop_back();
    return entry ? std::move(entry->files) : nullptr;
  }

  std::mutex mutex_;
  // Maximum number of active table caches across the process, guarded by mutex_.
  int32_t capacity_;
  // Active registrations ordered from most to least recently used, guarded by mutex_.
  Registration::Entries entries_;
};

namespace {

class CachedInputStream final : public SeekableInputStream {
 public:
  explicit CachedInputStream(MetadataContent content) : content_(std::move(content)) {}

  Result<int64_t> Position() const override { return position_; }

  Status Seek(int64_t position) override {
    ICEBERG_PRECHECK(content_ != nullptr, "Input stream is closed");
    ICEBERG_PRECHECK(position >= 0, "Position must not be negative: {}", position);
    ICEBERG_PRECHECK(std::cmp_less_equal(position, content_->size()),
                     "Position {} exceeds file size {}", position, content_->size());
    position_ = position;
    return {};
  }

  Result<int64_t> Read(std::span<std::byte> out) override {
    ICEBERG_PRECHECK(content_ != nullptr, "Input stream is closed");
    auto position = static_cast<size_t>(position_);
    auto bytes_to_read = std::min(out.size(), content_->size() - position);
    if (bytes_to_read > 0) {
      std::memcpy(out.data(), content_->data() + position, bytes_to_read);
      position_ += static_cast<int64_t>(bytes_to_read);
    }
    return static_cast<int64_t>(bytes_to_read);
  }

  Status ReadFully(int64_t position, std::span<std::byte> out) override {
    ICEBERG_PRECHECK(content_ != nullptr, "Input stream is closed");
    ICEBERG_PRECHECK(position >= 0, "Position must not be negative: {}", position);
    ICEBERG_PRECHECK(std::cmp_less_equal(position, content_->size()),
                     "Position {} exceeds file size {}", position, content_->size());
    ICEBERG_PRECHECK(out.size() <= content_->size() - static_cast<size_t>(position),
                     "Read out of bounds: offset {} + length {} exceeds file size {}",
                     position, out.size(), content_->size());
    if (!out.empty()) {
      std::memcpy(out.data(), content_->data() + position, out.size());
    }
    return {};
  }

  Status Close() override {
    // A closed stream can stay alive. Drop its reference so evicted bytes can be freed.
    content_.reset();
    return {};
  }

 private:
  MetadataContent content_;
  int64_t position_ = 0;
};

}  // namespace

class ContentCache::CachedInputFile : public InputFile {
 public:
  CachedInputFile(std::unique_ptr<InputFile> input, std::shared_ptr<ContentCache> cache,
                  int64_t size, uint64_t generation)
      : input_(std::move(input)),
        cache_(std::move(cache)),
        location_(input_->location()),
        size_(size),
        generation_(generation) {}
  CachedInputFile(std::string location, MetadataContent content)
      : location_(std::move(location)),
        size_(static_cast<int64_t>(content->size())),
        content_(std::move(content)) {}
  std::string_view location() const override { return location_; }
  Result<int64_t> Size() const override { return size_; }
  Result<std::unique_ptr<SeekableInputStream>> Open() override {
    auto content = TryReadContent();
    if (content && *content) {
      return std::make_unique<CachedInputStream>(std::move(*content));
    }
    if (!content && content.error().kind != ErrorKind::kIOError) {
      return unexpected<Error>(std::move(content).error());
    }

    auto stream = input_->Open();
    if (!stream && !content) {
      auto error = std::move(content).error();
      error.message += "; fallback open failed: " + stream.error().message;
      return unexpected<Error>(std::move(error));
    }
    return stream;
  }

 private:
  // A null result tells Open() to use the underlying stream.
  Result<MetadataContent> TryReadContent() {
    if (content_ || !cache_) {
      return content_;
    }
    auto lookup = cache_->FindForLoad(location_);
    if (lookup.content) {
      return std::move(lookup.content);
    }

    if (lookup.generation != generation_) {
      return nullptr;
    }
    std::vector<std::byte> bytes(static_cast<size_t>(size_));
    ICEBERG_ASSIGN_OR_RAISE(auto stream, input_->Open());
    auto status = stream->ReadFully(/*position=*/0, bytes);
    ICEBERG_RETURN_UNEXPECTED(FinishWithCloseStatus(std::move(status), stream->Close()));
    return cache_->Insert(
        location_, std::make_shared<const std::vector<std::byte>>(std::move(bytes)),
        generation_);
  }

  std::unique_ptr<InputFile> input_;
  std::shared_ptr<ContentCache> cache_;
  std::string location_;
  int64_t size_;
  uint64_t generation_ = 0;
  MetadataContent content_;
};

class ContentCache::ManifestFileIO final : public FileIO {
 public:
  explicit ManifestFileIO(std::shared_ptr<ContentCache> cache)
      : cache_(std::move(cache)) {}
  Result<std::unique_ptr<InputFile>> NewInputFile(std::string location) override {
    return cache_->NewInputFile(std::move(location));
  }
  Result<std::unique_ptr<InputFile>> NewInputFile(std::string location,
                                                  size_t length) override {
    return cache_->NewInputFile(std::move(location), length);
  }
  Result<std::string> ReadFile(const std::string& location,
                               std::optional<size_t> length) override {
    // A requested byte count can cover only a prefix of an immutable file.
    if (length) {
      return cache_->io_->ReadFile(location, length);
    }
    auto [cached, generation] = cache_->FindForLoad(location);
    if (cached) {
      return std::string(reinterpret_cast<const char*>(cached->data()), cached->size());
    }
    ICEBERG_ASSIGN_OR_RAISE(auto content,
                            cache_->io_->ReadFile(location, /*length=*/std::nullopt));
    if (cache_->CanCache(content.size())) {
      auto bytes = std::as_bytes(std::span(content));
      ICEBERG_RETURN_UNEXPECTED(cache_->Insert(
          location,
          std::make_shared<const std::vector<std::byte>>(bytes.begin(), bytes.end()),
          generation));
    }
    return content;
  }
  Result<std::unique_ptr<OutputFile>> NewOutputFile(std::string location) override {
    return cache_->io_->NewOutputFile(std::move(location));
  }
  Status WriteFile(const std::string& location, std::string_view content) override {
    return cache_->io_->WriteFile(location, content);
  }
  Status DeleteFile(const std::string& /*location*/) override {
    return NotSupported("Delete manifests through the storage FileIO");
  }
  Status DeleteFiles(const std::vector<std::string>& /*locations*/) override {
    return NotSupported("Delete manifests through the storage FileIO");
  }
  const std::unordered_map<std::string, std::string>& properties() const override {
    return cache_->io_->properties();
  }

 private:
  std::shared_ptr<ContentCache> cache_;
};

ContentCacheProperties ContentCacheProperties::FromMap(
    std::unordered_map<std::string, std::string> properties) {
  ContentCacheProperties result;
  result.configs_ = std::move(properties);
  return result;
}

Result<std::shared_ptr<ContentCache>> ContentCache::Make(
    std::shared_ptr<FileIO> io, const ContentCacheProperties& properties) {
  ICEBERG_PRECHECK(io != nullptr, "Content cache requires a storage FileIO");
  if (!properties.Get(ContentCacheProperties::kEnabled)) {
    return nullptr;
  }
  const auto read_limit = [&properties](const auto& entry) -> Result<size_t> {
    ICEBERG_ASSIGN_OR_RAISE(
        auto limit,
        PropertyUtil::PropertyAsInt64(properties.configs(), entry.key(), entry.value()));
    ICEBERG_PRECHECK(limit > 0 && std::in_range<size_t>(limit),
                     "Property '{}' must be positive and fit in size_t: {}", entry.key(),
                     limit);
    return static_cast<size_t>(limit);
  };
  ICEBERG_ASSIGN_OR_RAISE(auto max_total_bytes,
                          read_limit(ContentCacheProperties::kMaxTotalBytes));
  ICEBERG_ASSIGN_OR_RAISE(auto max_content_length,
                          read_limit(ContentCacheProperties::kMaxContentLength));
  return std::shared_ptr<ContentCache>(
      new ContentCache(std::move(io), max_total_bytes, max_content_length));
}

ContentCache::ContentCache(std::shared_ptr<FileIO> io, size_t max_total_bytes,
                           size_t max_content_length)
    : io_(std::move(io)),
      max_total_bytes_(max_total_bytes),
      max_content_length_(max_content_length),
      registry_(Registry::Global()),
      registration_(std::make_shared<Registration>()) {}

ContentCache::~ContentCache() { registry_->Remove(*registration_); }

Result<int32_t> ContentCache::SetGlobalCapacity(int32_t max_caches) {
  return Registry::Global()->SetCapacity(max_caches);
}

std::shared_ptr<ContentCache> ContentCache::NewEmpty() const {
  return std::shared_ptr<ContentCache>(
      new ContentCache(io_, max_total_bytes_, max_content_length_));
}

std::shared_ptr<FileIO> ContentCache::Wrap() {
  return std::make_shared<ManifestFileIO>(shared_from_this());
}

bool ContentCache::CanCache(uint64_t size) const {
  return size > 0 && size <= max_content_length_ && size <= max_total_bytes_;
}

MetadataContent ContentCache::Find(std::string_view location) {
  std::lock_guard lock(mutex_);
  return FindLocked(location);
}

ContentCache::Lookup ContentCache::FindForLoad(std::string_view location) {
  std::lock_guard lock(mutex_);
  return {.content = FindLocked(location), .generation = generation_};
}

MetadataContent ContentCache::FindLocked(std::string_view location) {
  if (auto files = registration_->last_files.lock()) {
    if (const auto* file = files->Find(location);
        file && registry_->PromoteIfActive(*registration_, files)) {
      return *file;
    }
  }
  return nullptr;
}

Result<MetadataContent> ContentCache::Insert(std::string_view location,
                                             MetadataContent content,
                                             uint64_t generation) {
  // Empty/corrupt metadata must not accumulate unbounded zero-weight entries.
  if (!CanCache(content->size())) {
    return content;
  }
  // Release a globally evicted table after unlocking this table.
  std::shared_ptr<CachedFiles> evicted;
  std::lock_guard lock(mutex_);
  if (generation != generation_) {
    return content;
  }
  ICEBERG_ASSIGN_OR_RAISE(
      auto files, registry_->GetOrCreate(registration_, max_total_bytes_, evicted));
  registration_->last_files = files;
  if (const auto* winner = files->Find(location)) {
    return *winner;
  }
  auto weight = static_cast<int64_t>(content->size());
  ICEBERG_ASSIGN_OR_RAISE(
      auto entry, files->Replace(std::string(location), std::move(content), weight));
  ICEBERG_CHECK(entry.value != nullptr,
                "Manifest cache failed to retain an admitted file");
  return *entry.value;
}

void ContentCache::Clear() {
  std::shared_ptr<CachedFiles> evicted;
  std::lock_guard lock(mutex_);
  ++generation_;
  registration_->last_files.reset();
  evicted = registry_->Remove(*registration_);
}

Result<std::unique_ptr<InputFile>> ContentCache::NewInputFile(
    std::string location, std::optional<size_t> length) {
  ICEBERG_PRECHECK(!length || std::in_range<int64_t>(*length),
                   "File length {} exceeds int64_t max", *length);
  // A hit needs neither storage resolution nor working remote credentials.
  auto [content, generation] = FindForLoad(location);
  if (content) {
    return std::make_unique<CachedInputFile>(std::move(location), std::move(content));
  }

  std::unique_ptr<InputFile> input;
  if (length) {
    ICEBERG_ASSIGN_OR_RAISE(input, io_->NewInputFile(location, *length));
  } else {
    ICEBERG_ASSIGN_OR_RAISE(input, io_->NewInputFile(location));
  }
  if (input->location() != location) {
    if (auto content = Find(input->location())) {
      return std::make_unique<CachedInputFile>(std::string(input->location()),
                                               std::move(content));
    }
  }
  auto size = length ? Result<int64_t>(static_cast<int64_t>(*length)) : input->Size();
  if (!size) {
    return input;
  }
  if (*size < 0) {
    return Invalid("File size {} for {} does not fit in size_t", *size,
                   input->location());
  }
  auto cache = CanCache(*size) ? shared_from_this() : nullptr;
  return std::make_unique<CachedInputFile>(std::move(input), std::move(cache), *size,
                                           generation);
}

}  // namespace iceberg::internal

namespace iceberg {

Status SetManifestCacheLimit(int32_t max_caches) {
  ICEBERG_RETURN_UNEXPECTED(internal::ContentCache::SetGlobalCapacity(max_caches));
  return {};
}

}  // namespace iceberg
