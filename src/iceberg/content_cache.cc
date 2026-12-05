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
#include <array>
#include <atomic>
#include <cstring>
#include <list>
#include <mutex>
#include <shared_mutex>
#include <utility>

#include "iceberg/content_cache_internal.h"
#include "iceberg/exception.h"
#include "iceberg/file_io_internal.h"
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
  ContentCacheRegistration(FileIO* io, const ContentCacheRegistration* inner)
      : storage_io(inner ? inner->storage_io : io), inner(inner) {}

  bool IsLayeredOn(const ContentCacheRegistration& table) const {
    for (auto* ancestor = this; ancestor; ancestor = ancestor->inner) {
      if (ancestor == &table) {
        return true;
      }
    }
    return false;
  }

  FileIO* const storage_io;
  // The wrapped FileIO keeps the inner registration alive.
  const ContentCacheRegistration* const inner;
  // Protected by the shared storage mutex, including for inactive registrations.
  uint64_t invalidations = 0;
  Entries::iterator position;
  std::shared_ptr<CachedFiles> files;
  // Accessed under the per-table mutex. A miss needs no registry lock.
  std::weak_ptr<CachedFiles> last_files;
};

// Adapters over one storage FileIO share mutation state. Each table still owns
// its own cached bytes. The registry mutex protects the list of bound caches.
struct ContentCacheStorage {
  explicit ContentCacheStorage(FileIO* file_io) : io(file_io) {}

  void FinishMutation() {
    std::lock_guard lock(mutex);
    --active_mutations;
    // Handles opened during the mutation cannot populate the cache after it ends.
    ++finished_mutations;
  }

  FileIO* const io;
  std::vector<ContentCacheRegistration*> registrations;
  std::shared_mutex mutex;
  size_t active_mutations = 0;
  uint64_t finished_mutations = 0;
};

class ContentCacheRegistry {
 public:
  explicit ContentCacheRegistry(int32_t capacity) : capacity_(capacity) {}

  ContentCacheStorage& Bind(ContentCacheRegistration& entry) {
    auto* io = entry.storage_io;
    ICEBERG_CHECK_OR_DIE(io != nullptr, "Content cache requires a storage FileIO");
    std::lock_guard lock(mutex_);
    auto& storage = storage_.try_emplace(io, io).first->second;
    storage.registrations.push_back(&entry);
    return storage;
  }

  void Unbind(ContentCacheStorage& storage, ContentCacheRegistration& entry) {
    std::shared_ptr<CachedFiles> evicted;
    std::lock_guard lock(mutex_);
    evicted = Erase(entry);
    std::erase(storage.registrations, &entry);
    if (storage.registrations.empty()) {
      storage_.erase(storage.io);
    }
  }

  bool IsActive(const ContentCacheRegistration& entry,
                const std::shared_ptr<CachedFiles>& files, bool promote) {
    std::lock_guard lock(mutex_);
    if (entry.files != files) {
      return false;
    }
    if (promote) {
      entries_.splice(entries_.begin(), entries_, entry.position);
    }
    return true;
  }

  std::shared_ptr<CachedFiles> GetOrCreate(
      const std::shared_ptr<ContentCacheRegistration>& entry, size_t max_total_bytes) {
    std::shared_ptr<CachedFiles> evicted;
    std::lock_guard lock(mutex_);
    if (entry->files) {
      entries_.splice(entries_.begin(), entries_, entry->position);
    } else {
      auto files = std::make_shared<CachedFiles>(static_cast<int64_t>(max_total_bytes));
      entry->position = entries_.emplace(entries_.begin(), entry);
      entry->files = std::move(files);
      if (std::cmp_greater(entries_.size(), capacity_)) {
        evicted = PopLeastRecentlyUsed();
      }
    }
    return entry->files;
  }

  // The caller holds the exclusive storage lock. A table clear also affects
  // adapters layered on that table. A storage mutation affects every adapter.
  void Invalidate(ContentCacheStorage& storage,
                  const ContentCacheRegistration* table = nullptr) {
    std::vector<std::shared_ptr<CachedFiles>> evicted;
    std::lock_guard lock(mutex_);
    evicted.reserve(std::min(storage.registrations.size(), entries_.size()));
    for (auto* entry : storage.registrations) {
      if (!table || entry->IsLayeredOn(*table)) {
        ++entry->invalidations;
        if (auto files = Erase(*entry)) {
          evicted.push_back(std::move(files));
        }
      }
    }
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
  // Transfer ownership to the caller so destruction happens after unlocking.
  std::shared_ptr<CachedFiles> Erase(ContentCacheRegistration& entry) {
    if (entry.files) {
      entries_.erase(entry.position);
    }
    return std::move(entry.files);
  }

  std::shared_ptr<CachedFiles> PopLeastRecentlyUsed() {
    auto entry = entries_.back().lock();
    entries_.pop_back();
    return entry ? std::move(entry->files) : nullptr;
  }

  std::mutex mutex_;
  int32_t capacity_;
  ContentCacheRegistration::Entries entries_;
  std::unordered_map<const FileIO*, ContentCacheStorage> storage_;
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
  explicit SizedInputStream(MetadataContent content)
      : size_(static_cast<int64_t>(content->size())), content_(std::move(content)) {}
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
    auto bytes_to_read = std::min(out.size(), content_->size() - position);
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

class CachedInputFile : public InputFile {
 public:
  CachedInputFile(std::unique_ptr<InputFile> input, std::shared_ptr<ContentCache> cache,
                  int64_t size, uint64_t generation,
                  std::optional<std::string> verify_location)
      : input_(std::move(input)),
        cache_(std::move(cache)),
        location_(input_->location()),
        size_(size),
        generation_(generation),
        verify_location_(std::move(verify_location)) {}
  CachedInputFile(std::string location, MetadataContent content)
      : location_(std::move(location)),
        size_(static_cast<int64_t>(content->size())),
        content_(std::move(content)) {}
  std::string_view location() const override { return location_; }
  Result<int64_t> Size() const override { return size_; }
  Result<std::unique_ptr<SeekableInputStream>> Open() override {
    auto content = TryReadContent();
    if (content && *content) {
      return std::make_unique<SizedInputStream>(std::move(*content));
    }
    if (!content && content.error().kind != ErrorKind::kIOError) {
      return unexpected<Error>(std::move(content).error());
    }

    auto stream = OpenStorageStream();
    if (!stream && !content) {
      auto error = std::move(content).error();
      error.message += "; fallback open failed: " + stream.error().message;
      return unexpected<Error>(std::move(error));
    }
    return stream;
  }

 private:
  Result<std::unique_ptr<SeekableInputStream>> OpenStorageStream() {
    ICEBERG_ASSIGN_OR_RAISE(auto stream, input_->Open());
    if (auto status = ValidateStreamSize(*stream); !status) {
      ICEBERG_RETURN_UNEXPECTED(
          FinishWithCloseStatus(std::move(status), stream->Close()));
    }
    return std::make_unique<SizedInputStream>(std::move(stream), size_);
  }

  // A storage handle can resolve its path again at Open(). After a mutation, check
  // the opened stream itself before applying the size captured by this handle.
  Status ValidateStreamSize(SeekableInputStream& stream) const {
    bool writing;
    const auto generation = cache_->Generation(&writing);
    if (!writing && generation == generation_) {
      return {};
    }
    const auto whole_size = whole_size_at_first_open_.load();
    const bool prefix = whole_size > size_;
    std::array<std::byte, 1> byte;
    if (size_ > 0) {
      ICEBERG_RETURN_UNEXPECTED(stream.ReadFully(size_ - 1, byte));
    }
    if (!prefix) {
      ICEBERG_RETURN_UNEXPECTED(stream.Seek(size_));
      ICEBERG_ASSIGN_OR_RAISE(auto count, stream.Read(byte));
      if (count != 0) {
        return Invalid("File changed since opening input file {}", location_);
      }
    }
    // Some backends report EOF at the hint. Check the actual length separately.
    // For a known prefix, compare with the original whole-file length, not the hint.
    const auto expected_whole_size = prefix ? whole_size : size_;
    if (verify_location_ &&
        cache_->StorageSize(*verify_location_).value_or(-1) != expected_whole_size) {
      return Invalid("Cannot verify size {} for invalidated input file {}",
                     expected_whole_size, location_);
    }
    // Mutations on unrelated paths can advance the generation during validation.
    // Insert() already uses that generation to prevent stale cache fills.
    return stream.Seek(0);
  }

  // A null value means this handle should stream from storage.
  Result<MetadataContent> TryReadContent() {
    if (!cache_) {
      return content_;
    }
    bool can_load;
    if (auto cached = cache_->FindForHandle(location_, generation_, size_, &can_load)) {
      return cached;
    }
    if (verify_location_) {
      const auto is_current = [&] {
        bool writing;
        return cache_->Generation(&writing) == generation_ && !writing;
      };
      if (can_load || is_current()) {
        // A backend may echo the hint and report EOF there. Remember the original
        // whole-file size even for a cache bypass so the same prefix can reopen.
        std::call_once(verify_once_, [&] {
          const auto size = cache_->StorageSize(*verify_location_);
          if (size && is_current()) {
            whole_size_at_first_open_.store(*size);
          }
        });
      }
      can_load = can_load && whole_size_at_first_open_.load() == size_;
    }
    if (!can_load) {
      return nullptr;
    }
    std::vector<std::byte> bytes(static_cast<size_t>(size_));
    ICEBERG_ASSIGN_OR_RAISE(auto stream, input_->Open());
    auto status = stream->ReadFully(/*position=*/0, bytes);
    if (status) {
      status = ValidateStreamSize(*stream);
    }
    ICEBERG_RETURN_UNEXPECTED(FinishWithCloseStatus(std::move(status), stream->Close()));
    auto content = std::make_shared<const std::vector<std::byte>>(std::move(bytes));
    return cache_->Insert(location_, std::move(content), generation_);
  }

  std::unique_ptr<InputFile> input_;
  std::shared_ptr<ContentCache> cache_;
  std::string location_;
  int64_t size_;
  uint64_t generation_ = 0;
  std::optional<std::string> verify_location_;
  std::once_flag verify_once_;
  std::atomic<int64_t> whole_size_at_first_open_{-1};
  MetadataContent content_;
};

}  // namespace

class ContentCache::ManifestFileIO final : public FileIO {
 public:
  explicit ManifestFileIO(std::shared_ptr<ContentCache> cache)
      : cache_(std::move(cache)) {}
  static const ContentCacheRegistration* GetRegistration(FileIO* io) {
    const auto* adapter = dynamic_cast<const ManifestFileIO*>(io);
    return adapter ? adapter->cache_->registration_.get() : nullptr;
  }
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
    uint64_t generation;
    if (auto cached = cache_->Find(location, &generation)) {
      return std::string(reinterpret_cast<const char*>(cached->data()), cached->size());
    }
    auto input = cache_->NewInputFileOnMiss(location, std::nullopt, generation);
    if (input) {
      ICEBERG_ASSIGN_OR_RAISE(auto size, (*input)->Size());
      return internal::ReadFile(**input, location, size);
    }
    if (input.error().kind != ErrorKind::kNotImplemented) {
      return unexpected<Error>(std::move(input).error());
    }

    // Some backends implement only the whole-file operations.
    ICEBERG_ASSIGN_OR_RAISE(auto content, cache_->io_->ReadFile(location, std::nullopt));
    if (cache_->CanCache(content.size())) {
      auto bytes = std::as_bytes(std::span(content));
      cache_->Insert(
          location,
          std::make_shared<const std::vector<std::byte>>(bytes.begin(), bytes.end()),
          generation);
    }
    return content;
  }
  Result<std::unique_ptr<OutputFile>> NewOutputFile(std::string location) override {
    // Record each mutation once, even when the read adapters are nested.
    ICEBERG_ASSIGN_OR_RAISE(auto output,
                            cache_->storage_.io->NewOutputFile(std::move(location)));
    return std::make_unique<CachedOutputFile>(std::move(output), cache_);
  }
  Status WriteFile(const std::string& location, std::string_view content) override {
    MutationGuard guard(cache_);
    return cache_->storage_.io->WriteFile(location, content);
  }
  Status DeleteFile(const std::string& location) override {
    MutationGuard guard(cache_);
    return cache_->storage_.io->DeleteFile(location);
  }
  Status DeleteFiles(const std::vector<std::string>& locations) override {
    if (locations.empty()) {
      return cache_->storage_.io->DeleteFiles(locations);
    }
    MutationGuard guard(cache_);
    return cache_->storage_.io->DeleteFiles(locations);
  }
  const std::unordered_map<std::string, std::string>& properties() const override {
    return cache_->io_->properties();
  }

 private:
  // A create may reuse a path removed outside this adapter, including a cached alias.
  class MutationGuard {
   public:
    explicit MutationGuard(std::shared_ptr<ContentCache> cache)
        : cache_(std::move(cache)) {
      std::lock_guard lock(cache_->storage_.mutex);
      cache_->registry_->Invalidate(cache_->storage_);
      ++cache_->storage_.active_mutations;
    }
    MutationGuard(const MutationGuard&) = delete;
    MutationGuard& operator=(const MutationGuard&) = delete;
    ~MutationGuard() { Finish(); }

    void Finish() {
      if (auto cache = std::move(cache_)) {
        cache->storage_.FinishMutation();
      }
    }

   private:
    std::shared_ptr<ContentCache> cache_;
  };

  class WritingStream : public PositionOutputStream {
   public:
    explicit WritingStream(std::shared_ptr<ContentCache> cache)
        : mutation_(std::move(cache)) {}

    Status Open(OutputFile& output, bool overwrite) {
      ICEBERG_ASSIGN_OR_RAISE(stream_,
                              overwrite ? output.CreateOrOverwrite() : output.Create());
      return {};
    }

    Result<int64_t> Position() const override { return stream_->Position(); }
    Result<int64_t> StoredLength() const override { return stream_->StoredLength(); }
    Status Write(std::span<const std::byte> data) override {
      return stream_->Write(data);
    }
    Status Flush() override { return stream_->Flush(); }
    Status Close() override {
      auto status = stream_->Close();
      if (status) {
        mutation_.Finish();
      }
      return status;
    }

   private:
    // Destroy the storage stream before allowing cache fills again.
    MutationGuard mutation_;
    std::unique_ptr<PositionOutputStream> stream_;
  };

  class CachedOutputFile : public OutputFile {
   public:
    CachedOutputFile(std::unique_ptr<OutputFile> output,
                     std::shared_ptr<ContentCache> cache)
        : output_(std::move(output)), cache_(std::move(cache)) {}
    std::string_view location() const override { return output_->location(); }
    Result<std::unique_ptr<PositionOutputStream>> Create() override {
      return Open(false);
    }
    Result<std::unique_ptr<PositionOutputStream>> CreateOrOverwrite() override {
      return Open(true);
    }

   private:
    Result<std::unique_ptr<PositionOutputStream>> Open(bool overwrite) {
      auto stream = std::make_unique<WritingStream>(cache_);
      ICEBERG_RETURN_UNEXPECTED(stream->Open(*output_, overwrite));
      return stream;
    }
    std::unique_ptr<OutputFile> output_;
    std::shared_ptr<ContentCache> cache_;
  };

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

ContentCache::ContentCache(std::shared_ptr<FileIO> io, ContentCacheOptions options)
    : io_(std::move(io)),
      options_([&] {
        ICEBERG_CHECK_OR_DIE(std::in_range<int64_t>(options.max_total_bytes),
                             "Content cache byte budget {} exceeds int64_t max",
                             options.max_total_bytes);
        return options;
      }()),
      registry_(GlobalContentCacheRegistry()),
      registration_(std::make_shared<ContentCacheRegistration>(
          io_.get(), ManifestFileIO::GetRegistration(io_.get()))),
      storage_(registry_->Bind(*registration_)) {}

ContentCache::~ContentCache() { registry_->Unbind(storage_, *registration_); }

Result<int32_t> ContentCache::SetGlobalCapacity(int32_t max_caches) {
  return GlobalContentCacheRegistry()->SetCapacity(max_caches);
}

std::shared_ptr<FileIO> ContentCache::Wrap() {
  return std::make_shared<ManifestFileIO>(shared_from_this());
}

uint64_t ContentCache::Generation(bool* writing) const {
  std::shared_lock lock(storage_.mutex);
  if (writing) {
    *writing = storage_.active_mutations != 0;
  }
  return GenerationLocked();
}

uint64_t ContentCache::GenerationLocked() const {
  return registration_->invalidations + storage_.finished_mutations;
}

bool ContentCache::CanCache(uint64_t size) const {
  return size > 0 && size <= options_.max_content_length &&
         size <= options_.max_total_bytes;
}

MetadataContent ContentCache::Find(std::string_view location, uint64_t* generation) {
  std::shared_lock storage_lock(storage_.mutex);
  std::lock_guard lock(mutex_);
  if (generation) {
    *generation = GenerationLocked();
  }
  return FindLocked(location, std::nullopt);
}

MetadataContent ContentCache::FindForHandle(std::string_view location,
                                            uint64_t generation,
                                            std::optional<int64_t> size, bool* can_load) {
  std::shared_lock storage_lock(storage_.mutex);
  std::lock_guard lock(mutex_);
  const bool current = generation == GenerationLocked();
  if (can_load) {
    *can_load = current && storage_.active_mutations == 0 && (!size || CanCache(*size));
  }
  if (!current) {
    return nullptr;
  }
  return FindLocked(location, size);
}

MetadataContent ContentCache::FindLocked(std::string_view location,
                                         std::optional<int64_t> size) {
  auto files = registration_->last_files.lock();
  if (!files) {
    return nullptr;
  }
  auto fits = [size](const MetadataContent& value) {
    return !size || std::cmp_equal(value->size(), *size);
  };
  const auto* file = files->FindAndPromoteIf(location, fits);
  if (!file || !fits(*file)) {
    return nullptr;
  }
  return registry_->IsActive(*registration_, files, /*promote=*/true) ? *file : nullptr;
}

MetadataContent ContentCache::Insert(std::string_view location, MetadataContent content,
                                     uint64_t generation) {
  // Empty/corrupt metadata must not accumulate unbounded zero-weight entries.
  if (!CanCache(content->size())) {
    return content;
  }
  std::shared_lock storage_lock(storage_.mutex);
  std::lock_guard lock(mutex_);
  if (generation != GenerationLocked() || storage_.active_mutations != 0) {
    return content;
  }
  if (auto retained = registration_->last_files.lock()) {
    auto fits = [&](const MetadataContent& value) {
      return value->size() == content->size();
    };
    if (auto* winner = retained->FindAndPromoteIf(location, fits)) {
      const bool same_size = fits(*winner);
      if (registry_->IsActive(*registration_, retained, /*promote=*/same_size)) {
        return same_size ? *winner : content;
      }
    }
  }
  auto files = registry_->GetOrCreate(registration_, options_.max_total_bytes);
  registration_->last_files = files;
  ICEBERG_THROW_NOT_OK(files->Replace(std::string(location), content,
                                      static_cast<int64_t>(content->size())));
  return content;
}

void ContentCache::Clear() {
  std::lock_guard lock(storage_.mutex);
  registry_->Invalidate(storage_, registration_.get());
}

Result<std::unique_ptr<InputFile>> ContentCache::NewInputFile(
    std::string location, std::optional<size_t> length) {
  ICEBERG_PRECHECK(!length || std::in_range<int64_t>(*length),
                   "File length {} exceeds int64_t max", *length);
  // A hit needs neither storage resolution nor working remote credentials.
  uint64_t generation;
  if (auto content = Find(location, &generation)) {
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
    if (auto content = FindForHandle(input->location(), generation)) {
      return std::make_unique<CachedInputFile>(std::string(input->location()),
                                               std::move(content));
    }
  }
  ICEBERG_ASSIGN_OR_RAISE(auto size, input->Size());
  if (size < 0) {
    return Invalid("File size {} for {} does not fit in size_t", size, input->location());
  }
  std::optional<std::string> verify_location;
  if (length && std::cmp_equal(size, *length)) {
    verify_location = std::move(location);
  }
  return std::make_unique<CachedInputFile>(std::move(input), shared_from_this(), size,
                                           generation, std::move(verify_location));
}

Result<int64_t> ContentCache::StorageSize(const std::string& location) const {
  ICEBERG_ASSIGN_OR_RAISE(auto whole, storage_.io->NewInputFile(location));
  return whole->Size();
}

}  // namespace iceberg::internal
