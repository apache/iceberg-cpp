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

#include <algorithm>
#include <atomic>
#include <cstring>
#include <list>
#include <mutex>
#include <utility>

#include "iceberg/content_cache_internal.h"
#include "iceberg/exception.h"
#include "iceberg/util/cache_internal.h"
#include "iceberg/util/error_util_internal.h"
#include "iceberg/util/macros.h"
#include "iceberg/util/property_util.h"
#include "iceberg/util/string_util.h"

namespace iceberg::internal {

using CachedFiles = LruCache<std::string, MetadataContent, StringHash, StringEqual>;

// Owned by the table. The registry guards files and position under its mutex.
// A position is valid while files is non-null.
struct ContentCacheRegistration {
  using Entries = std::list<std::weak_ptr<ContentCacheRegistration>>;
  Entries::iterator position;
  std::shared_ptr<CachedFiles> files;
  // Accessed under the per-table mutex. A miss needs no registry lock.
  std::weak_ptr<CachedFiles> last_files;
};

class ContentCacheRegistry {
 public:
  explicit ContentCacheRegistry(int32_t capacity) : capacity_(capacity) {}

  std::shared_ptr<CachedFiles> Remove(ContentCacheRegistration& entry) {
    std::lock_guard lock(mutex_);
    if (entry.files) {
      entries_.erase(entry.position);
    }
    return std::move(entry.files);
  }

  bool PromoteIfActive(const ContentCacheRegistration& entry,
                       const std::shared_ptr<CachedFiles>& files) {
    std::lock_guard lock(mutex_);
    if (entry.files != files) {
      return false;
    }
    entries_.splice(entries_.begin(), entries_, entry.position);
    return true;
  }

  Result<std::shared_ptr<CachedFiles>> GetOrCreate(
      const std::shared_ptr<ContentCacheRegistration>& entry, size_t max_total_bytes,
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
  int32_t capacity_;
  ContentCacheRegistration::Entries entries_;
};

namespace {

// Match Iceberg Java's default for iceberg.io.manifest.cache.fileio-max.
constexpr int32_t kDefaultMaxTableCaches = 8;

std::shared_ptr<ContentCacheRegistry> GlobalContentCacheRegistry() {
  // Handles keep the registry alive even when destroyed during static teardown.
  static auto registry = std::make_shared<ContentCacheRegistry>(kDefaultMaxTableCaches);
  return registry;
}

class SizedInputStream : public SeekableInputStream {
 public:
  SizedInputStream(MetadataContent content, int64_t size)
      : size_(std::min(size, static_cast<int64_t>(content->size()))),
        content_(std::move(content)) {}
  SizedInputStream(std::unique_ptr<SeekableInputStream> input, int64_t size)
      : size_(size), input_(std::move(input)) {}

  Result<int64_t> Position() const override {
    return input_ ? input_->Position() : Result<int64_t>(position_);
  }

  Status Seek(int64_t position) override {
    ICEBERG_PRECHECK(!closed_, "Input stream is closed");
    ICEBERG_PRECHECK(position >= 0, "Position must not be negative: {}", position);
    ICEBERG_PRECHECK(position <= size_, "Position {} exceeds file size {}", position,
                     size_);
    if (input_) {
      return input_->Seek(position);
    }
    position_ = position;
    return {};
  }

  Result<int64_t> Read(std::span<std::byte> out) override {
    ICEBERG_PRECHECK(!closed_, "Input stream is closed");
    if (input_) {
      ICEBERG_ASSIGN_OR_RAISE(auto current, input_->Position());
      ICEBERG_PRECHECK(current >= 0 && current <= size_, "Invalid stream position {}",
                       current);
      const auto remaining = size_ - current;
      if (std::cmp_greater(out.size(), remaining)) {
        out = out.first(static_cast<size_t>(remaining));
      }
      return input_->Read(out);
    }
    auto position = static_cast<size_t>(position_);
    auto bytes_to_read = std::min(out.size(), static_cast<size_t>(size_) - position);
    if (bytes_to_read > 0) {
      std::memcpy(out.data(), content_->data() + position, bytes_to_read);
      position_ += static_cast<int64_t>(bytes_to_read);
    }
    return static_cast<int64_t>(bytes_to_read);
  }

  Status ReadFully(int64_t position, std::span<std::byte> out) override {
    ICEBERG_PRECHECK(!closed_, "Input stream is closed");
    ICEBERG_PRECHECK(position >= 0, "Position must not be negative: {}", position);
    ICEBERG_PRECHECK(position <= size_, "Position {} exceeds file size {}", position,
                     size_);
    ICEBERG_PRECHECK(std::cmp_less_equal(out.size(), size_ - position),
                     "Read out of bounds: offset {} + length {} exceeds file size {}",
                     position, out.size(), size_);
    if (input_) {
      return input_->ReadFully(position, out);
    }
    if (!out.empty()) {
      std::memcpy(out.data(), content_->data() + position, out.size());
    }
    return {};
  }

  Status Close() override {
    closed_ = true;
    return input_ ? input_->Close() : Status{};
  }

 private:
  int64_t size_;
  std::unique_ptr<SeekableInputStream> input_;
  MetadataContent content_;
  int64_t position_ = 0;
  bool closed_ = false;
};

// Nested cache adapters for one hinted input share the same storage verification.
class FileLengthHint {
 public:
  FileLengthHint(std::shared_ptr<FileIO> io, std::string location)
      : io_(std::move(io)), location_(std::move(location)) {}

  void RecordMatch(bool matches) {
    state_.store(matches ? State::kMatch : State::kMismatch);
  }

  bool Matches(int64_t size) {
    if (auto known = state_.load(); known != State::kUnknown) {
      return known == State::kMatch;
    }
    std::call_once(verify_once_, [&] {
      auto input = io_->NewInputFile(location_);
      const bool matches = input && (*input)->Size().value_or(-1) == size;
      // A cache hit can establish the length while storage I/O is in flight.
      auto unknown = State::kUnknown;
      state_.compare_exchange_strong(unknown, matches ? State::kMatch : State::kMismatch);
    });
    return state_.load() == State::kMatch;
  }

 private:
  enum class State { kUnknown, kMatch, kMismatch };
  std::shared_ptr<FileIO> io_;
  std::string location_;
  std::atomic<State> state_{State::kUnknown};
  std::once_flag verify_once_;
};

}  // namespace

class ContentCache::CachedInputFile : public InputFile {
 public:
  CachedInputFile(std::unique_ptr<InputFile> input, std::shared_ptr<ContentCache> cache,
                  int64_t size, uint64_t generation,
                  std::shared_ptr<FileLengthHint> length_hint)
      : input_(std::move(input)),
        cache_(std::move(cache)),
        location_(input_->location()),
        size_(size),
        generation_(generation),
        length_hint_(std::move(length_hint)) {}
  CachedInputFile(std::string location, MetadataContent content)
      : location_(std::move(location)),
        size_(static_cast<int64_t>(content->size())),
        content_(std::move(content)) {}
  const std::shared_ptr<FileLengthHint>& length_hint() const { return length_hint_; }
  std::string_view location() const override { return location_; }
  Result<int64_t> Size() const override { return size_; }
  Result<std::unique_ptr<SeekableInputStream>> Open() override {
    InputFile* storage = nullptr;
    auto content = TryReadContent(storage);
    if (content && *content) {
      return std::make_unique<SizedInputStream>(std::move(*content), size_);
    }
    if (!content && content.error().kind != ErrorKind::kIOError) {
      return unexpected<Error>(std::move(content).error());
    }

    auto stream = storage->Open();
    if (stream) {
      return std::make_unique<SizedInputStream>(std::move(*stream), size_);
    }
    if (!content) {
      auto error = std::move(content).error();
      error.message += "; fallback open failed: " + stream.error().message;
      return unexpected<Error>(std::move(error));
    }
    return stream;
  }

 private:
  // Return complete bytes when available. On a storage read or miss, also supply
  // the underlying input so a fallback can stream without going through the caches again.
  Result<MetadataContent> TryReadContent(InputFile*& storage) {
    if (content_) {
      return content_;
    }
    auto lookup = cache_ ? cache_->FindForLoad(location_) : Lookup{};
    if (lookup.content) {
      if (length_hint_) {
        length_hint_->RecordMatch(std::cmp_equal(lookup.content->size(), size_));
      }
      return std::move(lookup.content);
    }

    MetadataContent content;
    if (auto* inner = dynamic_cast<CachedInputFile*>(input_.get())) {
      ICEBERG_ASSIGN_OR_RAISE(content, inner->TryReadContent(storage));
    } else {
      storage = input_.get();
    }
    if (!cache_ || lookup.generation != generation_) {
      return content;
    }
    if (!content) {
      if (!cache_->CanCache(size_) || (length_hint_ && !length_hint_->Matches(size_))) {
        return nullptr;
      }
      std::vector<std::byte> bytes(static_cast<size_t>(size_));
      ICEBERG_ASSIGN_OR_RAISE(auto stream, storage->Open());
      auto status = stream->ReadFully(/*position=*/0, bytes);
      ICEBERG_RETURN_UNEXPECTED(
          FinishWithCloseStatus(std::move(status), stream->Close()));
      content = std::make_shared<const std::vector<std::byte>>(std::move(bytes));
    }
    return cache_->Insert(location_, std::move(content), generation_);
  }

  std::unique_ptr<InputFile> input_;
  std::shared_ptr<ContentCache> cache_;
  std::string location_;
  int64_t size_;
  uint64_t generation_ = 0;
  std::shared_ptr<FileLengthHint> length_hint_;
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
    auto input = cache_->NewInputFileOnMiss(location, std::nullopt, generation);
    if (input) {
      ICEBERG_ASSIGN_OR_RAISE(auto size, (*input)->Size());
      if (!std::in_range<size_t>(size)) {
        return Invalid("File size {} for {} does not fit in size_t", size, location);
      }
      std::string content(static_cast<size_t>(size), '\0');
      ICEBERG_ASSIGN_OR_RAISE(auto stream, (*input)->Open());
      Status read_status = {};
      if (!content.empty()) {
        read_status =
            stream->ReadFully(/*position=*/0, std::as_writable_bytes(std::span(content)));
      }
      ICEBERG_RETURN_UNEXPECTED(
          FinishWithCloseStatus(std::move(read_status), stream->Close()));
      return content;
    }
    if (input.error().kind != ErrorKind::kNotImplemented) {
      return unexpected<Error>(std::move(input).error());
    }

    // Some backends implement only the whole-file operations.
    ICEBERG_ASSIGN_OR_RAISE(auto content, cache_->io_->ReadFile(location, std::nullopt));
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

Result<std::optional<ContentCacheOptions>> ContentCacheOptions::FromProperties(
    const std::unordered_map<std::string, std::string>& properties) {
  const auto& enabled = ContentCacheProperties::kEnabled;
  if (!PropertyUtil::PropertyAsBoolean(properties, enabled.key(), enabled.value())) {
    return std::nullopt;
  }
  const auto read_limit = [&properties](const auto& entry) -> Result<size_t> {
    ICEBERG_ASSIGN_OR_RAISE(auto limit, PropertyUtil::PropertyAsInt64(
                                            properties, entry.key(), entry.value()));
    ICEBERG_PRECHECK(limit > 0 && std::in_range<size_t>(limit),
                     "Property '{}' must be positive and fit in size_t: {}", entry.key(),
                     limit);
    return static_cast<size_t>(limit);
  };
  ContentCacheOptions options;
  ICEBERG_ASSIGN_OR_RAISE(options.max_total_bytes,
                          read_limit(ContentCacheProperties::kMaxTotalBytes));
  ICEBERG_ASSIGN_OR_RAISE(options.max_content_length,
                          read_limit(ContentCacheProperties::kMaxContentLength));
  return options;
}

Result<std::shared_ptr<ContentCache>> ContentCache::Make(std::shared_ptr<FileIO> io,
                                                         ContentCacheOptions options) {
  ICEBERG_PRECHECK(io != nullptr, "Content cache requires a storage FileIO");
  ICEBERG_PRECHECK(
      options.max_total_bytes > 0 && std::in_range<int64_t>(options.max_total_bytes),
      "Content cache byte budget must be positive and fit in int64_t, got {}",
      options.max_total_bytes);
  ICEBERG_PRECHECK(options.max_content_length > 0,
                   "Maximum content length must be positive");
  return std::shared_ptr<ContentCache>(new ContentCache(std::move(io), options));
}

ContentCache::ContentCache(std::shared_ptr<FileIO> io, ContentCacheOptions options)
    : io_(std::move(io)),
      options_(options),
      registry_(GlobalContentCacheRegistry()),
      registration_(std::make_shared<ContentCacheRegistration>()) {}

ContentCache::~ContentCache() { registry_->Remove(*registration_); }

Result<int32_t> ContentCache::SetGlobalCapacity(int32_t max_caches) {
  return GlobalContentCacheRegistry()->SetCapacity(max_caches);
}

std::shared_ptr<FileIO> ContentCache::Wrap() {
  return std::make_shared<ManifestFileIO>(shared_from_this());
}

bool ContentCache::CanCache(uint64_t size) const {
  return size > 0 && size <= options_.max_content_length &&
         size <= options_.max_total_bytes;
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
      auto files,
      registry_->GetOrCreate(registration_, options_.max_total_bytes, evicted));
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
  return NewInputFileOnMiss(std::move(location), length, generation);
}

Result<std::unique_ptr<InputFile>> ContentCache::NewInputFileOnMiss(
    std::string location, std::optional<size_t> length, uint64_t generation) {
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
  ICEBERG_ASSIGN_OR_RAISE(auto size, input->Size());
  if (size < 0) {
    return Invalid("File size {} for {} does not fit in size_t", size, input->location());
  }
  std::shared_ptr<FileLengthHint> length_hint;
  if (length && std::cmp_equal(size, *length)) {
    if (const auto* inner = dynamic_cast<const CachedInputFile*>(input.get())) {
      length_hint = inner->length_hint();
    } else {
      length_hint = std::make_shared<FileLengthHint>(io_, std::move(location));
    }
  }
  // Keep lookup available when storage may have echoed an oversized hint.
  auto cache = (CanCache(size) || length_hint) ? shared_from_this() : nullptr;
  return std::make_unique<CachedInputFile>(std::move(input), std::move(cache), size,
                                           generation, std::move(length_hint));
}

}  // namespace iceberg::internal
