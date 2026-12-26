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

#include <array>
#include <atomic>
#include <barrier>
#include <chrono>
#include <cstdint>
#include <future>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include <gtest/gtest.h>

#include "iceberg/content_cache_internal.h"
#include "iceberg/exception.h"
#include "iceberg/file_io.h"
#include "iceberg/file_reader.h"
#include "iceberg/schema.h"
#include "iceberg/table.h"
#include "iceberg/table_metadata.h"
#include "iceberg/test/matchers.h"
#include "iceberg/test/mock_catalog.h"
#include "iceberg/test/mock_io.h"
#include "iceberg/util/content_cache.h"
#include "iceberg/util/macros.h"

namespace iceberg::internal {

// Inject controlled buffers to exercise ownership and competing fills.
struct ContentCacheTestAccess {
  static MetadataContent Insert(const std::shared_ptr<ContentCache>& cache,
                                std::string_view location, MetadataContent bytes,
                                uint64_t generation = 0) {
    return cache->Insert(location, std::move(bytes), generation).value();
  }
};

}  // namespace iceberg::internal

namespace iceberg {
namespace {
using internal::ContentCacheProperties;
using internal::ContentCacheTestAccess;

class InMemoryFileIO : public MockFileIO {
 public:
  Result<std::string> ReadFile(const std::string& location,
                               std::optional<size_t> length) override {
    return FileIO::ReadFile(location, length);
  }
};

std::shared_ptr<internal::ContentCache> MakeCache(
    std::shared_ptr<FileIO> storage = std::make_shared<MockFileIO>(),
    ContentCacheProperties properties = {}) {
  properties.Set(ContentCacheProperties::kEnabled, true);
  return internal::ContentCache::Make(std::move(storage), properties).value();
}

ContentCacheProperties WithLimit(const ContentCacheProperties::Entry<int64_t>& entry,
                                 int64_t value) {
  ContentCacheProperties properties;
  properties.Set(entry, value);
  return properties;
}

class ScopedGlobalCacheLimit {
 public:
  explicit ScopedGlobalCacheLimit(int32_t limit) {
    ICEBERG_ASSIGN_OR_THROW(previous_, internal::ContentCache::SetGlobalCapacity(limit));
  }
  ~ScopedGlobalCacheLimit() {
    EXPECT_THAT(internal::ContentCache::SetGlobalCapacity(previous_), IsOk());
  }

 private:
  int32_t previous_;
};

struct FailingOpenState {
  int open_count = 0;
  int size_count = 0;
  Result<int64_t> size = 8;
  Status first_open_status;
  Result<std::unique_ptr<InputFile>> fallback_file = IOError("unexpected fallback open");
};

class FailingOpenInputFile : public InputFile {
 public:
  explicit FailingOpenInputFile(std::shared_ptr<FailingOpenState> state)
      : state_(std::move(state)) {}

  std::string_view location() const override { return "manifest.avro"; }
  Result<int64_t> Size() const override {
    ++state_->size_count;
    return state_->size;
  }

  Result<std::unique_ptr<SeekableInputStream>> Open() override {
    ++state_->open_count;
    if (state_->open_count == 1) {
      ICEBERG_RETURN_UNEXPECTED(state_->first_open_status);
    }
    ICEBERG_RETURN_UNEXPECTED(state_->fallback_file);
    return (*state_->fallback_file)->Open();
  }

 private:
  std::shared_ptr<FailingOpenState> state_;
};

class FailingOpenFileIO : public FileIO {
 public:
  explicit FailingOpenFileIO(std::shared_ptr<FailingOpenState> state)
      : state_(std::move(state)) {}

  Result<std::unique_ptr<InputFile>> NewInputFile(
      std::string /*file_location*/) override {
    return std::make_unique<FailingOpenInputFile>(state_);
  }

 private:
  std::shared_ptr<FailingOpenState> state_;
};

TEST(MetadataCacheTest, RejectsNullStorage) {
  EXPECT_THAT(internal::ContentCache::Make(nullptr, {}),
              IsError(ErrorKind::kInvalidArgument));
}

TEST(MetadataCacheTest, RejectsZeroLimits) {
  auto storage = std::make_shared<MockFileIO>();
  for (const auto* entry : {&ContentCacheProperties::kMaxTotalBytes,
                            &ContentCacheProperties::kMaxContentLength}) {
    ContentCacheProperties properties;
    properties.Set(ContentCacheProperties::kEnabled, true).Set(*entry, int64_t{0});
    EXPECT_THAT(internal::ContentCache::Make(storage, properties),
                IsError(ErrorKind::kInvalidArgument));
  }
}

TEST(MetadataCacheTest, RejectsUnrepresentableByteBudgetAtConstruction) {
  constexpr auto kSizeMax = std::numeric_limits<size_t>::max();
  if (!std::in_range<int64_t>(kSizeMax)) {
    EXPECT_THAT(
        internal::ContentCache::Make(
            std::make_shared<InMemoryFileIO>(),
            ContentCacheProperties::FromMap(
                {{"io.manifest.cache-enabled", "true"},
                 {"io.manifest.cache.max-total-bytes", std::to_string(kSizeMax)}})),
        IsError(ErrorKind::kInvalidArgument));
  }
  const size_t max_budget =
      std::in_range<int64_t>(kSizeMax)
          ? kSizeMax
          : static_cast<size_t>(std::numeric_limits<int64_t>::max());
  auto storage = std::make_shared<InMemoryFileIO>();
  storage->AddFile("manifest", "x");
  auto cache = MakeCache(storage, WithLimit(ContentCacheProperties::kMaxTotalBytes,
                                            static_cast<int64_t>(max_budget)));
  EXPECT_THAT(cache->Wrap()->ReadFile("manifest", std::nullopt),
              HasValue(::testing::Eq("x")));
  EXPECT_TRUE(cache->Find("manifest"));
}

TEST(MetadataCacheTest, WholeFileOnlyBackendSupportsCachedReadsAndWrites) {
  class WholeFileIO : public FileIO {
   public:
    MOCK_METHOD((Result<std::string>), ReadFile,
                (const std::string&, std::optional<size_t>), (override));
    MOCK_METHOD(Status, WriteFile, (const std::string&, std::string_view), (override));
  };
  auto storage = std::make_shared<::testing::StrictMock<WholeFileIO>>();
  auto cache = MakeCache(storage);
  auto reader = cache->Wrap();
  auto writer = MakeCache(storage)->Wrap();
  EXPECT_CALL(*storage, ReadFile("manifest", ::testing::Eq(std::nullopt)))
      .WillOnce(::testing::Return(std::string("old")));
  ASSERT_THAT(reader->ReadFile("manifest", std::nullopt), HasValue(::testing::Eq("old")));
  ASSERT_THAT(reader->ReadFile("manifest", std::nullopt), HasValue(::testing::Eq("old")));
  EXPECT_CALL(*storage, ReadFile("manifest", std::optional<size_t>{1}))
      .WillOnce(::testing::Return(std::string("o")));
  EXPECT_THAT(reader->ReadFile("manifest", 1), HasValue(::testing::Eq("o")));

  EXPECT_CALL(*storage, WriteFile("new-manifest", "new"))
      .WillOnce(::testing::Return(Status{}));
  ASSERT_THAT(writer->WriteFile("new-manifest", "new"), IsOk());
  EXPECT_CALL(*storage, WriteFile("failed-manifest", "new"))
      .WillOnce([](const auto&, auto) { return IOError("write failed"); });
  EXPECT_THAT(writer->WriteFile("failed-manifest", "new"),
              HasErrorMessage("write failed"));
  EXPECT_THAT(reader->ReadFile("manifest", std::nullopt), HasValue(::testing::Eq("old")));
}

TEST(MetadataCacheTest, ClearDuringWholeFileReadPreventsRefill) {
  auto storage = std::make_shared<MockFileIO>();
  auto cache = MakeCache(storage);
  EXPECT_CALL(*storage, ReadFile("manifest", ::testing::Eq(std::nullopt)))
      .WillOnce([&](const auto&, auto) {
        cache->Clear();
        return std::string("abc");
      });
  EXPECT_THAT(cache->Wrap()->ReadFile("manifest", std::nullopt),
              HasValue(::testing::Eq("abc")));
  EXPECT_FALSE(cache->Find("manifest"));
}

TEST(MetadataCacheTest, IdenticalLocationsOnDifferentBackendsHaveIndependentContents) {
  auto first = std::make_shared<InMemoryFileIO>();
  auto second = std::make_shared<InMemoryFileIO>();
  first->AddFile("manifest.avro", "first");
  second->AddFile("manifest.avro", "second");

  auto cache = MakeCache(first);
  ASSERT_THAT(cache->Wrap()->ReadFile("manifest.avro", std::nullopt),
              HasValue(::testing::Eq("first")));
  first->RemoveFile("manifest.avro");

  auto replacement = MakeCache(second);
  EXPECT_THAT(replacement->Wrap()->ReadFile("manifest.avro", std::nullopt),
              HasValue(::testing::Eq("second")));
  EXPECT_THAT(cache->Wrap()->ReadFile("manifest.avro", std::nullopt),
              HasValue(::testing::Eq("first")));
}

TEST(MetadataCacheTest, NewInputFileRejectsNegativeStorageSize) {
  auto state = std::make_shared<FailingOpenState>();
  state->size = -1;
  auto cache = MakeCache(std::make_shared<FailingOpenFileIO>(state));
  EXPECT_THAT(cache->NewInputFile("manifest.avro"), IsError(ErrorKind::kInvalid));
  EXPECT_EQ(state->open_count, 0);
}

TEST(MetadataCacheTest, UnhintedStreamCanReadWhenSizeFails) {
  MockFileIO storage;
  storage.AddFile("manifest.avro", "abc");
  auto state = std::make_shared<FailingOpenState>(FailingOpenState{
      .size = IOError("size unavailable"),
      .fallback_file = storage.NewInputFile("manifest.avro"),
  });
  auto cache = MakeCache(std::make_shared<FailingOpenFileIO>(state));
  auto io = cache->Wrap();
  ICEBERG_UNWRAP_OR_FAIL(auto file, io->NewInputFile("manifest.avro"));
  EXPECT_THAT(file->Size(), HasErrorMessage("size unavailable"));
  ICEBERG_UNWRAP_OR_FAIL(auto stream, file->Open());
  std::string bytes(3, '_');
  EXPECT_THAT(stream->Read(std::as_writable_bytes(std::span(bytes))),
              HasValue(::testing::Eq(3)));
  EXPECT_EQ(bytes, "abc");
  EXPECT_THAT(io->ReadFile("manifest.avro", std::nullopt),
              HasErrorMessage("size unavailable"));
  EXPECT_FALSE(cache->Find("manifest.avro"));
}

TEST(MetadataCacheTest, SuppliedLengthSkipsStorageSizeLookup) {
  MockFileIO storage;
  storage.AddFile("manifest.avro", "abc");
  auto state = std::make_shared<FailingOpenState>(FailingOpenState{
      .size = IOError("size unavailable"),
      .fallback_file = storage.NewInputFile("manifest.avro"),
  });
  auto cache = MakeCache(std::make_shared<FailingOpenFileIO>(state));
  ICEBERG_UNWRAP_OR_FAIL(auto file, cache->NewInputFile("manifest.avro", 3));
  EXPECT_THAT(file->Size(), HasValue(::testing::Eq(3)));
  ASSERT_THAT(file->Open(), IsOk());
  EXPECT_TRUE(cache->Find("manifest.avro"));
  EXPECT_EQ(state->size_count, 0);
}

TEST(MetadataCacheTest, CachedInputFileDoesNotRetryNonIOErrors) {
  auto state = std::make_shared<FailingOpenState>(FailingOpenState{
      .first_open_status = NotFound("missing"),
  });
  auto cache = MakeCache(std::make_shared<FailingOpenFileIO>(state));
  auto adapter = cache->Wrap();
  ICEBERG_UNWRAP_OR_FAIL(auto input_file, adapter->NewInputFile("manifest.avro"));

  EXPECT_THAT(input_file->Open(), IsError(ErrorKind::kNotFound));
  EXPECT_EQ(state->open_count, 1);
}

TEST(MetadataCacheTest, CachedInputFilePreservesReadAheadAndFallbackErrors) {
  auto state = std::make_shared<FailingOpenState>(FailingOpenState{
      .first_open_status = IOError("read-ahead failed"),
      .fallback_file = IOError("open failed"),
  });
  auto cache = MakeCache(std::make_shared<FailingOpenFileIO>(state));
  auto adapter = cache->Wrap();
  ICEBERG_UNWRAP_OR_FAIL(auto input_file, adapter->NewInputFile("manifest.avro"));

  auto result = input_file->Open();
  EXPECT_THAT(result, IsError(ErrorKind::kIOError));
  EXPECT_THAT(result, HasErrorMessage("read-ahead failed"));
  EXPECT_THAT(result, HasErrorMessage("fallback open failed: open failed"));
  EXPECT_EQ(state->open_count, 2);
}

TEST(MetadataCacheTest, SuccessfulFallbackReadsFromStorageAndSkipsCache) {
  MockFileIO storage;
  storage.AddFile("manifest.avro", "manifest");
  auto state = std::make_shared<FailingOpenState>(FailingOpenState{
      .size = 8,
      .first_open_status = IOError("read-ahead failed"),
      .fallback_file = storage.NewInputFile("manifest.avro"),
  });
  auto cache = MakeCache(std::make_shared<FailingOpenFileIO>(state));
  ICEBERG_UNWRAP_OR_FAIL(auto file, cache->Wrap()->NewInputFile("manifest.avro"));
  ICEBERG_UNWRAP_OR_FAIL(auto stream, file->Open());
  EXPECT_EQ(state->open_count, 2);

  std::string bytes(8, '_');
  auto buffer = std::as_writable_bytes(std::span(bytes));
  EXPECT_THAT(stream->Read(buffer), HasValue(::testing::Eq(8)));
  EXPECT_EQ(bytes, "manifest");
  EXPECT_THAT(stream->Read(buffer), HasValue(::testing::Eq(0)));
  ASSERT_THAT(stream->Close(), IsOk());
  EXPECT_FALSE(cache->Find("manifest.avro"));
}

TEST(MetadataCacheTest, ReadAndSeekOnWarmCachedStream) {
  auto storage = std::make_shared<InMemoryFileIO>();
  storage->AddFile("manifest", "abcdef");
  auto cache = MakeCache(storage);
  auto adapter = cache->Wrap();
  ASSERT_THAT(adapter->ReadFile("manifest", std::nullopt),
              HasValue(::testing::Eq("abcdef")));
  ASSERT_TRUE(cache->Find("manifest"));
  storage->RemoveFile("manifest");
  ICEBERG_UNWRAP_OR_FAIL(auto file, adapter->NewInputFile("manifest"));
  ICEBERG_UNWRAP_OR_FAIL(auto stream, file->Open());

  std::string bytes(2, '_');
  auto buffer = std::as_writable_bytes(std::span(bytes));
  ASSERT_THAT(stream->Read(buffer), HasValue(::testing::Eq(2)));
  EXPECT_EQ(bytes, "ab");
  ASSERT_THAT(stream->Read(buffer), HasValue(::testing::Eq(2)));
  EXPECT_EQ(bytes, "cd");
  EXPECT_THAT(stream->Position(), HasValue(::testing::Eq(4)));
  ASSERT_THAT(stream->Seek(1), IsOk());
  ASSERT_THAT(stream->Read(buffer), HasValue(::testing::Eq(2)));
  EXPECT_EQ(bytes, "bc");
  ASSERT_THAT(stream->Seek(5), IsOk());
  bytes[1] = '_';
  ASSERT_THAT(stream->Read(buffer), HasValue(::testing::Eq(1)));
  EXPECT_EQ(bytes, "f_");

  ASSERT_THAT(stream->ReadFully(4, buffer), IsOk());
  EXPECT_EQ(bytes, "ef");
  EXPECT_THAT(stream->ReadFully(-1, buffer), IsError(ErrorKind::kInvalidArgument));
  EXPECT_THAT(stream->ReadFully(5, buffer), IsError(ErrorKind::kInvalidArgument));
  EXPECT_THAT(stream->ReadFully(6, {}), IsOk());
  ASSERT_THAT(stream->Seek(6), IsOk());
  EXPECT_THAT(stream->Seek(-1), IsError(ErrorKind::kInvalidArgument));
  EXPECT_THAT(stream->Seek(7), IsError(ErrorKind::kInvalidArgument));
  EXPECT_THAT(stream->Position(), HasValue(::testing::Eq(6)));
  EXPECT_THAT(stream->Read(buffer), HasValue(::testing::Eq(0)));

  ASSERT_THAT(stream->Close(), IsOk());
  EXPECT_THAT(stream->Read(buffer), IsError(ErrorKind::kInvalidArgument));
  EXPECT_THAT(stream->ReadFully(0, buffer), IsError(ErrorKind::kInvalidArgument));
  EXPECT_THAT(stream->Seek(0), IsError(ErrorKind::kInvalidArgument));
}

TEST(MetadataCacheTest, ParsesJavaCompatibleProperties) {
  auto properties =
      ContentCacheProperties::FromMap({{"io.manifest.cache-enabled", "TrUe"},
                                       {"io.manifest.cache.max-total-bytes", "200"},
                                       {"io.manifest.cache.max-content-length", "50"}});
  auto storage = std::make_shared<MockFileIO>();
  ICEBERG_UNWRAP_OR_FAIL(auto cache, internal::ContentCache::Make(storage, properties));
  ASSERT_TRUE(cache);
  ContentCacheProperties expected;
  expected.Set(ContentCacheProperties::kMaxTotalBytes, int64_t{200})
      .Set(ContentCacheProperties::kMaxContentLength, int64_t{50});
  EXPECT_TRUE(cache->HasSameLimits(*MakeCache(storage, expected)));
}

TEST(MetadataCacheTest, UsesJavaCompatibleDefaults) {
  auto storage = std::make_shared<MockFileIO>();
  ICEBERG_UNWRAP_OR_FAIL(auto disabled, internal::ContentCache::Make(storage, {}));
  EXPECT_FALSE(disabled);
  auto defaults = MakeCache(storage);
  ContentCacheProperties properties;
  properties.Set(ContentCacheProperties::kMaxTotalBytes, int64_t{100 * 1024 * 1024})
      .Set(ContentCacheProperties::kMaxContentLength, int64_t{8 * 1024 * 1024});
  properties.mutable_configs()["unrelated"] = "ignored";
  EXPECT_TRUE(defaults->HasSameLimits(*MakeCache(storage, properties)));
  for (const auto* entry : {&ContentCacheProperties::kMaxTotalBytes,
                            &ContentCacheProperties::kMaxContentLength}) {
    auto changed = properties;
    changed.Set(*entry, int64_t{1});
    EXPECT_FALSE(defaults->HasSameLimits(*MakeCache(storage, changed)));
  }
}

TEST(MetadataCacheTest, InvalidNumericPropertyErrorIncludesPropertyName) {
  auto properties =
      ContentCacheProperties::FromMap({{"io.manifest.cache-enabled", "true"},
                                       {"io.manifest.cache.max-total-bytes", "invalid"}});
  auto cache = internal::ContentCache::Make(std::make_shared<MockFileIO>(), properties);
  EXPECT_THAT(cache, IsError(ErrorKind::kInvalidArgument));
  EXPECT_THAT(cache, HasErrorMessage("io.manifest.cache.max-total-bytes"));
}

TEST(MetadataCacheTest, IgnoresInvalidTuningPropertiesWhenDisabled) {
  auto properties =
      ContentCacheProperties::FromMap({{"io.manifest.cache-enabled", "false"},
                                       {"io.manifest.cache.max-total-bytes", "invalid"}});
  ICEBERG_UNWRAP_OR_FAIL(auto cache, internal::ContentCache::Make(
                                         std::make_shared<MockFileIO>(), properties));
  EXPECT_FALSE(cache);
}

TEST(MetadataCacheTest, AdapterRejectsDeletesWithoutCallingStorage) {
  class Storage : public MockFileIO {
   public:
    MOCK_METHOD(Status, DeleteFiles, (const std::vector<std::string>&), (override));
  };
  auto storage = std::make_shared<Storage>();
  auto adapter = MakeCache(storage)->Wrap();
  EXPECT_CALL(*storage, DeleteFile(::testing::_)).Times(0);
  EXPECT_CALL(*storage, DeleteFiles(::testing::_)).Times(0);
  EXPECT_THAT(adapter->DeleteFile("manifest"), IsError(ErrorKind::kNotSupported));
  EXPECT_THAT(adapter->DeleteFiles({"manifest", "missing"}),
              IsError(ErrorKind::kNotSupported));
  EXPECT_THAT(adapter->DeleteFiles({}), IsError(ErrorKind::kNotSupported));
}

TEST(MetadataCacheTest, ClearBlocksAnInFlightFillButItsHandleCanUseARefilledEntry) {
  class Storage : public InMemoryFileIO {
   public:
    MOCK_METHOD((Result<std::unique_ptr<InputFile>>), NewInputFile, (std::string),
                (override));
  };
  class DelayedInput : public InputFile {
   public:
    std::string_view location() const override { return "manifest"; }
    Result<int64_t> Size() const override { return 3; }
    MOCK_METHOD((Result<std::unique_ptr<SeekableInputStream>>), Open, (), (override));
  };
  auto storage = std::make_shared<Storage>();
  storage->AddFile("manifest", "old");
  auto cache = MakeCache(storage);
  auto reader = cache->Wrap();
  ICEBERG_UNWRAP_OR_FAIL(auto old, storage->MockFileIO::NewInputFile("manifest"));
  auto delayed = std::make_unique<DelayedInput>();
  EXPECT_CALL(*delayed, Open())
      .WillOnce([&]() -> Result<std::unique_ptr<SeekableInputStream>> {
        cache->Clear();
        return old->Open();
      });
  EXPECT_CALL(*storage, NewInputFile("manifest"))
      .WillOnce(::testing::Return(::testing::ByMove(std::move(delayed))))
      .WillOnce([&](std::string path) {
        return storage->MockFileIO::NewInputFile(std::move(path));
      });

  ICEBERG_UNWRAP_OR_FAIL(auto handle, reader->NewInputFile("manifest"));
  ASSERT_THAT(handle->Open(), IsOk());
  EXPECT_FALSE(cache->Find("manifest"));
  ASSERT_THAT(reader->ReadFile("manifest", std::nullopt), HasValue(::testing::Eq("old")));
  ASSERT_TRUE(cache->Find("manifest"));
  // The original storage handle was configured for a single Open().
  ICEBERG_UNWRAP_OR_FAIL(auto stream, handle->Open());
  std::string bytes(3, ' ');
  ASSERT_THAT(stream->ReadFully(0, std::as_writable_bytes(std::span(bytes))), IsOk());
  EXPECT_EQ(bytes, "old");
}

TEST(MetadataCacheTest, OpeningAfterClearDoesNotProbeTheStream) {
  class Storage : public MockFileIO {
   public:
    MOCK_METHOD((Result<std::unique_ptr<InputFile>>), NewInputFile, (std::string),
                (override));
  };
  class Input : public InputFile {
   public:
    std::string_view location() const override { return "manifest"; }
    Result<int64_t> Size() const override { return 3; }
    MOCK_METHOD((Result<std::unique_ptr<SeekableInputStream>>), Open, (), (override));
  };
  class Stream : public SeekableInputStream {
   public:
    Result<int64_t> Position() const override { return 0; }
    MOCK_METHOD(Status, Seek, (int64_t), (override));
    MOCK_METHOD((Result<int64_t>), Read, (std::span<std::byte>), (override));
    MOCK_METHOD(Status, ReadFully, (int64_t, std::span<std::byte>), (override));
    Status Close() override { return {}; }
  };

  auto storage = std::make_shared<Storage>();
  auto cache = MakeCache(storage);
  auto adapter = cache->Wrap();
  auto input = std::make_unique<Input>();
  auto stream = std::make_unique<::testing::StrictMock<Stream>>();
  EXPECT_CALL(*input, Open())
      .WillOnce(::testing::Return(::testing::ByMove(std::move(stream))));
  EXPECT_CALL(*storage, NewInputFile("manifest"))
      .WillOnce(::testing::Return(::testing::ByMove(std::move(input))));

  ICEBERG_UNWRAP_OR_FAIL(auto file, adapter->NewInputFile("manifest"));
  cache->Clear();
  EXPECT_THAT(file->Open(), IsOk());
  EXPECT_FALSE(cache->Find("manifest"));
}

TEST(MetadataCacheTest, OuterCacheReadsFromWarmInnerCache) {
  auto storage = std::make_shared<InMemoryFileIO>();
  storage->AddFile("manifest", "manifest");
  auto inner = MakeCache(storage);
  ASSERT_THAT(inner->Wrap()->ReadFile("manifest", std::nullopt),
              HasValue(::testing::Eq("manifest")));
  storage->RemoveFile("manifest");

  auto outer = MakeCache(inner->Wrap());
  ICEBERG_UNWRAP_OR_FAIL(auto file, outer->NewInputFile("manifest", 8));
  ICEBERG_UNWRAP_OR_FAIL(auto stream, file->Open());
  std::string bytes(8, '_');
  ASSERT_THAT(stream->ReadFully(0, std::as_writable_bytes(std::span(bytes))), IsOk());
  EXPECT_EQ(bytes, "manifest");
}

TEST(MetadataCacheTest, ConfirmedOversizedHandleDoesNotRetainTable) {
  for (auto hint : {std::optional<size_t>{}, std::optional<size_t>{12}}) {
    SCOPED_TRACE(hint ? "known length" : "no hint");
    auto storage = std::make_shared<InMemoryFileIO>();
    storage->AddFile("warm", "abcdefgh");
    storage->AddFile("large", "abcdefghijkl");
    auto cache = MakeCache(storage, WithLimit(ContentCacheProperties::kMaxTotalBytes, 8));
    ASSERT_THAT(cache->Wrap()->ReadFile("warm", std::nullopt),
                HasValue(::testing::Eq("abcdefgh")));
    std::weak_ptr<const std::vector<std::byte>> warm = cache->Find("warm");
    ASSERT_FALSE(warm.expired());

    ICEBERG_UNWRAP_OR_FAIL(auto file, cache->NewInputFile("large", hint));
    std::weak_ptr<internal::ContentCache> table = cache;
    cache.reset();
    EXPECT_TRUE(table.expired());
    EXPECT_TRUE(warm.expired());
    EXPECT_THAT(file->Size(), HasValue(::testing::Eq(12)));
    ICEBERG_UNWRAP_OR_FAIL(auto stream, file->Open());
    std::string bytes(12, '_');
    ASSERT_THAT(stream->ReadFully(0, std::as_writable_bytes(std::span(bytes))), IsOk());
    EXPECT_EQ(bytes, "abcdefghijkl");
  }
}

TEST(MetadataCacheTest, BypassedHandlesReuseTheirStorageSize) {
  for (int64_t size : {0, 9}) {
    auto state = std::make_shared<FailingOpenState>();
    state->size = size;
    auto cache = MakeCache(std::make_shared<FailingOpenFileIO>(state),
                           WithLimit(ContentCacheProperties::kMaxContentLength, 8));
    ICEBERG_UNWRAP_OR_FAIL(auto input, cache->NewInputFile("manifest.avro"));
    EXPECT_THAT(input->Size(), HasValue(::testing::Eq(size)));
    EXPECT_THAT(input->Size(), HasValue(::testing::Eq(size)));
    EXPECT_EQ(state->size_count, 1);
    EXPECT_EQ(state->open_count, 0);
  }
}

TEST(MetadataCacheTest, StreamingWritesPreserveCacheHitsAndAllowOtherManifestsToFill) {
  auto storage = std::make_shared<InMemoryFileIO>();
  storage->AddFile("warm", "one");
  storage->AddFile("cold", "two");
  auto cache = MakeCache(storage);
  auto io = cache->Wrap();
  ASSERT_THAT(io->ReadFile("warm", std::nullopt), HasValue(::testing::Eq("one")));
  ICEBERG_UNWRAP_OR_FAIL(auto cold, io->NewInputFile("cold"));

  ICEBERG_UNWRAP_OR_FAIL(auto output, io->NewOutputFile("fresh"));
  ICEBERG_UNWRAP_OR_FAIL(auto stream, output->Create());
  ASSERT_THAT(stream->Write(std::as_bytes(std::span("new", 3))), IsOk());
  ASSERT_THAT(cold->Open(), IsOk());
  ASSERT_THAT(stream->Close(), IsOk());
  EXPECT_TRUE(cache->Find("warm"));
  EXPECT_TRUE(cache->Find("cold"));
  EXPECT_THAT(io->ReadFile("fresh", std::nullopt), HasValue(::testing::Eq("new")));
}

TEST(MetadataCacheTest, ExplicitClearOnlyAffectsTheSelectedTable) {
  auto storage = std::make_shared<InMemoryFileIO>();
  storage->AddFile("manifest", "content");
  auto table = MakeCache(storage);
  auto sibling = MakeCache(storage);
  for (const auto& cache : {table, sibling}) {
    ASSERT_THAT(cache->Wrap()->ReadFile("manifest", std::nullopt),
                HasValue(::testing::Eq("content")));
  }
  ASSERT_TRUE(table->Find("manifest"));
  table->Clear();
  EXPECT_FALSE(table->Find("manifest"));
  EXPECT_TRUE(sibling->Find("manifest"));
}

TEST(MetadataCacheTest, ConcurrentInsertionsReuseTheCachedWinner) {
  auto cache = MakeCache();
  auto insert = [&](uint64_t generation) {
    return ContentCacheTestAccess::Insert(
        cache, "manifest", std::make_shared<const std::vector<std::byte>>(8), generation);
  };
  std::barrier start(2);
  internal::MetadataContent first;
  std::jthread loader([&] {
    start.arrive_and_wait();
    first = insert(0);
  });
  start.arrive_and_wait();
  auto second = insert(0);
  loader.join();
  ASSERT_TRUE(first);
  ASSERT_EQ(first, second);
  EXPECT_EQ(cache->Find("manifest"), first);
  cache->Clear();
  auto replacement = insert(1);
  EXPECT_NE(insert(0), replacement);
  EXPECT_EQ(cache->Find("manifest"), replacement);
}

TEST(MetadataCacheTest, HintedCacheHitPromotesFile) {
  auto storage = std::make_shared<InMemoryFileIO>();
  for (auto path : {"a", "b", "c"}) {
    storage->AddFile(path, "xy");
  }
  auto cache = MakeCache(storage, WithLimit(ContentCacheProperties::kMaxTotalBytes, 4));
  auto io = cache->Wrap();
  ASSERT_THAT(io->ReadFile("a", std::nullopt), HasValue(::testing::Eq("xy")));
  ASSERT_THAT(io->ReadFile("b", std::nullopt), HasValue(::testing::Eq("xy")));
  ICEBERG_UNWRAP_OR_FAIL(auto input, io->NewInputFile("a", 2));
  EXPECT_THAT(input->Size(), HasValue(::testing::Eq(2)));
  ASSERT_THAT(io->ReadFile("c", std::nullopt), HasValue(::testing::Eq("xy")));
  EXPECT_TRUE(cache->Find("a"));
  EXPECT_FALSE(cache->Find("b"));
}

TEST(MetadataCacheTest, MissInAnActiveTableDoesNotRefreshItsGlobalSlot) {
  ScopedGlobalCacheLimit limit(2);
  auto first = MakeCache();
  auto second = MakeCache();
  auto third = MakeCache();
  auto bytes = std::make_shared<const std::vector<std::byte>>(1);
  ContentCacheTestAccess::Insert(first, "a", bytes);
  ContentCacheTestAccess::Insert(second, "b", bytes);
  EXPECT_FALSE(first->Find("missing"));
  ContentCacheTestAccess::Insert(third, "c", bytes);
  EXPECT_FALSE(first->Find("a"));
  EXPECT_TRUE(second->Find("b"));
}

TEST(MetadataCacheTest, FailedCreateAllowsSubsequentCacheFills) {
  auto storage = std::make_shared<InMemoryFileIO>();
  storage->AddFile("manifest", "original");
  auto cache = MakeCache(storage);
  auto adapter = cache->Wrap();
  ICEBERG_UNWRAP_OR_FAIL(auto output, adapter->NewOutputFile("manifest"));
  ASSERT_THAT(output->Create(), IsError(ErrorKind::kAlreadyExists));
  ASSERT_THAT(adapter->ReadFile("manifest", std::nullopt),
              HasValue(::testing::Eq("original")));
  EXPECT_TRUE(cache->Find("manifest"));
}

TEST(MetadataCacheTest, PrefixReadDoesNotPopulateWholeFileCache) {
  auto storage = std::make_shared<MockFileIO>();
  storage->AddFile("manifest.avro", "manifest");
  auto cache = MakeCache(storage);
  auto adapter = cache->Wrap();

  EXPECT_CALL(*storage, ReadFile("manifest.avro", ::testing::Eq(std::nullopt)))
      .WillOnce(::testing::Return(std::string("manifest")));
  EXPECT_CALL(*storage, ReadFile("manifest.avro", std::optional<size_t>{4}))
      .WillOnce(::testing::Return(std::string("mani")));
  EXPECT_THAT(adapter->ReadFile("manifest.avro", 4), HasValue(::testing::Eq("mani")));
  EXPECT_FALSE(cache->Find("manifest.avro"));
  EXPECT_THAT(adapter->ReadFile("manifest.avro", std::nullopt),
              HasValue(::testing::Eq("manifest")));
}

TEST(MetadataCacheTest, OversizedReadDoesNotDisplaceAWarmCache) {
  ScopedGlobalCacheLimit limit(1);
  auto warm = MakeCache();
  ContentCacheTestAccess::Insert(warm, "warm.avro",
                                 std::make_shared<const std::vector<std::byte>>(1));

  auto storage = std::make_shared<InMemoryFileIO>();
  storage->AddFile("large.avro", "large");
  auto cold = MakeCache(storage, WithLimit(ContentCacheProperties::kMaxContentLength, 4));
  EXPECT_THAT(cold->Wrap()->ReadFile("large.avro", std::nullopt),
              HasValue(::testing::Eq("large")));
  EXPECT_FALSE(cold->Find("large.avro"));
  EXPECT_TRUE(warm->Find("warm.avro"));
}

TEST(MetadataCacheTest, GlobalEvictionReleasesBytesAndReadersKeepTheirContent) {
  ScopedGlobalCacheLimit limit(1);
  auto first = MakeCache();
  auto content = std::make_shared<const std::vector<std::byte>>(8);
  std::weak_ptr<const std::vector<std::byte>> weak_content = content;
  ContentCacheTestAccess::Insert(first, "manifest.avro", std::move(content));
  auto adapter = first->Wrap();
  ICEBERG_UNWRAP_OR_FAIL(auto file, adapter->NewInputFile("manifest.avro"));
  ICEBERG_UNWRAP_OR_FAIL(auto reader, file->Open());
  file.reset();
  auto second = MakeCache();
  ContentCacheTestAccess::Insert(second, "other.avro",
                                 std::make_shared<const std::vector<std::byte>>(8));
  EXPECT_FALSE(first->Find("manifest.avro"));
  // Only the active reader still owns these bytes after global eviction.
  EXPECT_FALSE(weak_content.expired());
  std::array<std::byte, 8> out;
  ASSERT_THAT(reader->ReadFully(0, out), IsOk());
  EXPECT_EQ(out, (std::array<std::byte, 8>{}));
  ASSERT_THAT(reader->Close(), IsOk());
  EXPECT_TRUE(weak_content.expired());
}

TEST(MetadataCacheTest, LookupCanRunWhileClearOrEvictionReleasesBytes) {
  using namespace std::chrono_literals;
  for (bool evict : {false, true}) {
    SCOPED_TRACE(evict ? "global eviction" : "explicit clear");
    ScopedGlobalCacheLimit limit(evict ? 1 : 2);
    std::promise<void> releasing;
    std::promise<void> resume;
    auto storage = std::make_shared<MockFileIO>();
    auto table = MakeCache(storage);
    auto sibling = MakeCache(storage);
    ContentCacheTestAccess::Insert(
        table, "old",
        internal::MetadataContent(new std::vector<std::byte>(1), [&](const auto* bytes) {
          releasing.set_value();
          resume.get_future().wait();
          delete bytes;
        }));
    auto warm = std::make_shared<const std::vector<std::byte>>(1);
    if (!evict) {
      ContentCacheTestAccess::Insert(sibling, "warm", warm);
    }
    auto release = std::async(std::launch::async, [&] {
      if (evict) {
        ContentCacheTestAccess::Insert(sibling, "warm", warm);
      } else {
        table->Clear();
      }
    });
    if (releasing.get_future().wait_for(5s) != std::future_status::ready) {
      resume.set_value();
      FAIL() << "The old table's buffer was not released";
    }
    auto read = std::async(std::launch::async, [&] { return sibling->Find("warm"); });
    EXPECT_EQ(read.wait_for(5s), std::future_status::ready);
    resume.set_value();
    release.get();
    EXPECT_EQ(read.get(), warm);
  }
}

TEST(MetadataCacheTest, DestroyingCacheReleasesItsBytesAndFreesItsSlot) {
  ScopedGlobalCacheLimit limit(2);
  auto first = MakeCache();
  ContentCacheTestAccess::Insert(first, "first",
                                 std::make_shared<const std::vector<std::byte>>(1));
  std::weak_ptr<const std::vector<std::byte>> second_bytes;
  {
    auto second = MakeCache();
    second_bytes = ContentCacheTestAccess::Insert(
        second, "second", std::make_shared<const std::vector<std::byte>>(1));
    ASSERT_FALSE(second_bytes.expired());
  }
  EXPECT_TRUE(second_bytes.expired());
  auto third = MakeCache();
  ContentCacheTestAccess::Insert(third, "third",
                                 std::make_shared<const std::vector<std::byte>>(1));
  EXPECT_TRUE(first->Find("first"));
  EXPECT_TRUE(third->Find("third"));
}

TEST(MetadataCacheTest, LoweringGlobalCapacityEvictsLeastRecentlyUsedTables) {
  ScopedGlobalCacheLimit limit(3);
  auto first = MakeCache();
  auto second = MakeCache();
  auto third = MakeCache();
  const auto bytes = std::make_shared<const std::vector<std::byte>>(1);
  ContentCacheTestAccess::Insert(first, "first", bytes);
  ContentCacheTestAccess::Insert(second, "second", bytes);
  ContentCacheTestAccess::Insert(third, "third", bytes);
  EXPECT_THAT(internal::ContentCache::SetGlobalCapacity(0),
              IsError(ErrorKind::kInvalidArgument));
  auto negative = internal::ContentCache::SetGlobalCapacity(-3);
  EXPECT_THAT(negative, IsError(ErrorKind::kInvalidArgument));
  EXPECT_THAT(negative,
              HasErrorMessage("Global manifest cache limit must be positive, got -3"));
  ASSERT_TRUE(second->Find("second"));
  ASSERT_TRUE(third->Find("third"));
  ASSERT_TRUE(first->Find("first"));
  ASSERT_THAT(internal::ContentCache::SetGlobalCapacity(1), HasValue(::testing::Eq(3)));
  EXPECT_TRUE(first->Find("first"));
  EXPECT_FALSE(second->Find("second"));
  EXPECT_FALSE(third->Find("third"));
}

TEST(MetadataCacheTest, ClearingCacheFreesItsGlobalSlot) {
  ScopedGlobalCacheLimit limit(2);
  auto first = MakeCache();
  auto second = MakeCache();
  auto third = MakeCache();
  const auto bytes = std::make_shared<const std::vector<std::byte>>(1);
  ContentCacheTestAccess::Insert(first, "first", bytes);
  ContentCacheTestAccess::Insert(second, "second", bytes);
  second->Clear();
  ContentCacheTestAccess::Insert(third, "third", bytes);
  EXPECT_TRUE(first->Find("first"));
  EXPECT_FALSE(second->Find("second"));
  EXPECT_TRUE(third->Find("third"));
}

TEST(MetadataCacheTest, DeletedManifestRemainsReadableUntilLruEviction) {
  auto storage = std::make_shared<InMemoryFileIO>();
  storage->AddFile("manifest", "old");
  storage->AddFile("next", "new");
  auto cache = MakeCache(storage, WithLimit(ContentCacheProperties::kMaxTotalBytes, 3));
  auto reader = cache->Wrap();
  ASSERT_THAT(reader->ReadFile("manifest", std::nullopt), HasValue(::testing::Eq("old")));
  EXPECT_CALL(*storage, DeleteFile("manifest")).WillOnce([&] {
    storage->RemoveFile("manifest");
    return Status{};
  });
  ASSERT_THAT(storage->DeleteFile("manifest"), IsOk());
  ASSERT_THAT(reader->ReadFile("manifest", std::nullopt), HasValue(::testing::Eq("old")));
  ASSERT_THAT(reader->ReadFile("next", std::nullopt), HasValue(::testing::Eq("new")));
  EXPECT_THAT(reader->ReadFile("manifest", std::nullopt), IsError(ErrorKind::kNotFound));
}

TEST(MetadataCacheTest, InvalidatedLoadCannotPopulateRecreatedCacheState) {
  ScopedGlobalCacheLimit limit(1);
  auto storage = std::make_shared<MockFileIO>();
  storage->AddFile("manifest.avro", "manifest");
  auto cache = MakeCache(storage);
  ICEBERG_UNWRAP_OR_FAIL(auto input, cache->NewInputFile("manifest.avro"));
  auto other = MakeCache();
  ContentCacheTestAccess::Insert(other, "other.avro",
                                 std::make_shared<const std::vector<std::byte>>(8));
  cache->Clear();
  ASSERT_THAT(input->Open(), IsOk());
  EXPECT_FALSE(cache->Find("manifest.avro"));
}

class CountingInputStream : public SeekableInputStream {
 public:
  CountingInputStream(std::unique_ptr<SeekableInputStream> stream, int* read_count)
      : stream_(std::move(stream)), read_count_(read_count) {}

  Result<int64_t> Position() const override { return stream_->Position(); }
  Status Seek(int64_t position) override { return stream_->Seek(position); }

  Result<int64_t> Read(std::span<std::byte> out) override {
    ++*read_count_;
    return stream_->Read(out);
  }

  Status ReadFully(int64_t position, std::span<std::byte> out) override {
    ++*read_count_;
    return stream_->ReadFully(position, out);
  }

  Status Close() override { return stream_->Close(); }

 private:
  std::unique_ptr<SeekableInputStream> stream_;
  int* read_count_;
};

class CountingInputFile : public InputFile {
 public:
  CountingInputFile(std::unique_ptr<InputFile> input_file, int* open_count,
                    int* size_count, int* read_count, int* failing_opens)
      : input_file_(std::move(input_file)),
        open_count_(open_count),
        size_count_(size_count),
        read_count_(read_count),
        failing_opens_(failing_opens) {}

  std::string_view location() const override { return input_file_->location(); }

  Result<int64_t> Size() const override {
    ++*size_count_;
    return input_file_->Size();
  }

  Result<std::unique_ptr<SeekableInputStream>> Open() override {
    ++*open_count_;
    if (*failing_opens_ > 0) {
      --*failing_opens_;
      return NotFound("Simulated open failure");
    }
    ICEBERG_ASSIGN_OR_RAISE(auto stream, input_file_->Open());
    return std::make_unique<CountingInputStream>(std::move(stream), read_count_);
  }

 private:
  std::unique_ptr<InputFile> input_file_;
  int* open_count_;
  int* size_count_;
  int* read_count_;
  int* failing_opens_;
};

class CountingMockFileIO : public FileIOWithProperties<MockFileIO> {
 public:
  Result<std::unique_ptr<InputFile>> NewInputFile(std::string file_location) override {
    ICEBERG_ASSIGN_OR_RAISE(auto input_file,
                            MockFileIO::NewInputFile(std::move(file_location)));
    return std::make_unique<CountingInputFile>(std::move(input_file), &open_count,
                                               &size_count, &read_count, &failing_opens);
  }

  int open_count = 0;
  int size_count = 0;
  int read_count = 0;
  // Number of upcoming Open calls that fail with kNotFound.
  int failing_opens = 0;
};

// Configure storage before creating an independently cached table.
template <typename IO>
Result<std::shared_ptr<Table>> MakeCachedTable(
    IO& io, const std::unordered_map<std::string, std::string>& properties = {},
    std::string metadata_location = "metadata.json",
    const std::unordered_map<std::string, std::string>& table_properties = {}) {
  io.config = properties;
  auto metadata = std::make_shared<TableMetadata>();
  metadata->table_uuid = "cache-test-table";
  metadata->properties = TableProperties::FromMap(table_properties);
  auto storage = std::shared_ptr<FileIO>(&io, [](FileIO*) {});
  return Table::Make({.ns = {}, .name = "test"}, std::move(metadata),
                     std::move(metadata_location), std::move(storage),
                     std::make_shared<MockCatalog>());
}

// Read a whole immutable file through a table's manifest I/O context.
Result<std::string> ReadCached(FileIO& file_io, const std::string& location) {
  ICEBERG_ASSIGN_OR_RAISE(auto input_file, file_io.NewInputFile(location));
  ICEBERG_ASSIGN_OR_RAISE(auto size, input_file->Size());
  ICEBERG_ASSIGN_OR_RAISE(auto stream, input_file->Open());
  std::string content(static_cast<size_t>(size), '\0');
  ICEBERG_RETURN_UNEXPECTED(
      stream->ReadFully(/*position=*/0, std::as_writable_bytes(std::span(content))));
  ICEBERG_RETURN_UNEXPECTED(stream->Close());
  return content;
}

class NormalizingMockFileIO : public CountingMockFileIO {
 public:
  Result<std::unique_ptr<InputFile>> NewInputFile(std::string file_location) override {
    constexpr std::string_view kAliasPrefix = "alias://";
    if (file_location.starts_with(kAliasPrefix)) {
      file_location.erase(0, kAliasPrefix.size());
    }
    return CountingMockFileIO::NewInputFile(std::move(file_location));
  }
};

TEST(MetadataCacheTest, TableReusesCachedContentAcrossInputFiles) {
  CountingMockFileIO file_io;
  file_io.AddFile("manifest.avro", "manifest");
  ICEBERG_UNWRAP_OR_FAIL(
      auto table,
      MakeCachedTable(file_io, {{ContentCacheProperties::kEnabled.key(), "true"}}));

  auto first_file = internal::ManifestIO(*table)->NewInputFile("manifest.avro");
  ASSERT_THAT(first_file, IsOk());
  auto first_stream = first_file.value()->Open();
  ASSERT_THAT(first_stream, IsOk());
  ASSERT_THAT(first_stream.value()->Close(), IsOk());

  auto second_file = internal::ManifestIO(*table)->NewInputFile("manifest.avro");
  ASSERT_THAT(second_file, IsOk());
  auto second_stream = second_file.value()->Open();
  ASSERT_THAT(second_stream, IsOk());
  ASSERT_THAT(second_stream.value()->Close(), IsOk());

  EXPECT_EQ(file_io.open_count, 1);
}

TEST(MetadataCacheTest, TableUsesNormalizedLocationForCacheHits) {
  NormalizingMockFileIO file_io;
  file_io.AddFile("manifest.avro", "manifest");
  ICEBERG_UNWRAP_OR_FAIL(
      auto table,
      MakeCachedTable(file_io, {{ContentCacheProperties::kEnabled.key(), "true"}}));

  for (const auto* location :
       {"alias://manifest.avro", "alias://manifest.avro", "manifest.avro"}) {
    ICEBERG_UNWRAP_OR_FAIL(auto input_file,
                           internal::ManifestIO(*table)->NewInputFile(location));
    EXPECT_EQ(input_file->location(), "manifest.avro");
    ICEBERG_UNWRAP_OR_FAIL(auto stream, input_file->Open());
    ASSERT_THAT(stream->Close(), IsOk());
  }

  EXPECT_EQ(file_io.size_count, 1);
  EXPECT_EQ(file_io.open_count, 1);
}

TEST(MetadataCacheTest, TableDoesNotCacheLoadFailures) {
  CountingMockFileIO file_io;
  file_io.AddFile("manifest.avro", "manifest");
  ICEBERG_UNWRAP_OR_FAIL(
      auto table,
      MakeCachedTable(file_io, {{ContentCacheProperties::kEnabled.key(), "true"}}));
  file_io.failing_opens = 1;

  EXPECT_THAT(ReadCached(*internal::ManifestIO(*table), "manifest.avro"),
              IsError(ErrorKind::kNotFound));
  EXPECT_THAT(ReadCached(*internal::ManifestIO(*table), "manifest.avro"),
              HasValue(::testing::Eq("manifest")));
  EXPECT_THAT(ReadCached(*internal::ManifestIO(*table), "manifest.avro"),
              HasValue(::testing::Eq("manifest")));
  // The failed open, then the successful load. The last read comes from the cache.
  EXPECT_EQ(file_io.open_count, 2);
}

TEST(MetadataCacheTest, TableReadsUncacheableFilesDirectly) {
  for (const auto& limit : {ContentCacheProperties::kMaxTotalBytes.key(),
                            ContentCacheProperties::kMaxContentLength.key()}) {
    SCOPED_TRACE(limit);
    CountingMockFileIO file_io;
    file_io.AddFile("manifest.avro", "manifest");
    ICEBERG_UNWRAP_OR_FAIL(
        auto table,
        MakeCachedTable(
            file_io, {{ContentCacheProperties::kEnabled.key(), "true"}, {limit, "4"}}));

    // The 8-byte file can never be cached, so opening it must not load the whole file
    // into memory first.
    ICEBERG_UNWRAP_OR_FAIL(auto input_file,
                           internal::ManifestIO(*table)->NewInputFile("manifest.avro"));
    ICEBERG_UNWRAP_OR_FAIL(auto stream, input_file->Open());
    EXPECT_EQ(file_io.read_count, 0);
    ASSERT_THAT(stream->Close(), IsOk());

    EXPECT_THAT(ReadCached(*internal::ManifestIO(*table), "manifest.avro"),
                HasValue(::testing::Eq("manifest")));
    EXPECT_THAT(ReadCached(*internal::ManifestIO(*table), "manifest.avro"),
                HasValue(::testing::Eq("manifest")));
    EXPECT_EQ(file_io.open_count, 3);
  }
}

TEST(MetadataCacheTest, TableEvictsLeastRecentlyUsedContentByBytes) {
  CountingMockFileIO file_io;
  file_io.AddFile("a", "aa");
  file_io.AddFile("b", "bbb");
  file_io.AddFile("c", "cccc");
  ICEBERG_UNWRAP_OR_FAIL(
      auto table,
      MakeCachedTable(file_io, {{ContentCacheProperties::kEnabled.key(), "true"},
                                {ContentCacheProperties::kMaxTotalBytes.key(), "6"}}));

  // Return the number of underlying opens after reading `location`.
  auto read = [&file_io, &table](const std::string& location) {
    EXPECT_THAT(ReadCached(*internal::ManifestIO(*table), location), IsOk());
    return file_io.open_count;
  };
  EXPECT_EQ(read("a"), 1);
  EXPECT_EQ(read("b"), 2);
  EXPECT_EQ(read("a"), 2);  // Cached, and now the most recently used.
  EXPECT_EQ(read("c"), 3);  // 2 + 3 + 4 bytes exceed 6, so "b" is evicted.
  EXPECT_EQ(read("a"), 3);
  EXPECT_EQ(read("c"), 3);
  EXPECT_EQ(read("b"), 4);
}

TEST(MetadataCacheTest, TableClearsCachedContent) {
  CountingMockFileIO file_io;
  file_io.AddFile("snap.avro", "manifest-list");
  ICEBERG_UNWRAP_OR_FAIL(
      auto table,
      MakeCachedTable(file_io, {{ContentCacheProperties::kEnabled.key(), "true"}}));
  ASSERT_THAT(ReadCached(*internal::ManifestIO(*table), "snap.avro"), IsOk());

  internal::ClearManifestCache(*table);

  ASSERT_THAT(ReadCached(*internal::ManifestIO(*table), "snap.avro"), IsOk());
  ASSERT_THAT(ReadCached(*internal::ManifestIO(*table), "snap.avro"), IsOk());
  EXPECT_EQ(file_io.open_count, 2);
}

TEST(MetadataCacheTest, TableConcurrentReadsReturnFileContent) {
  // CountingMockFileIO's counters are not thread-safe, so use the plain mock.
  FileIOWithProperties<MockFileIO> file_io;
  constexpr int kLocations = 8;
  std::vector<std::string> contents;
  for (int id = 0; id < kLocations; ++id) {
    contents.emplace_back(static_cast<size_t>(id % 4 + 1), static_cast<char>('a' + id));
    file_io.AddFile(std::to_string(id), contents.back());
  }
  // The files add up to 20 bytes, so reads keep evicting from the 16-byte cache.
  ICEBERG_UNWRAP_OR_FAIL(
      auto table,
      MakeCachedTable(file_io, {{ContentCacheProperties::kEnabled.key(), "true"},
                                {ContentCacheProperties::kMaxTotalBytes.key(), "16"}}));

  constexpr int kThreads = 4;
  constexpr int kIterations = 1000;
  std::atomic<bool> mismatch = false;
  std::vector<std::future<void>> workers;
  for (int thread = 0; thread < kThreads; ++thread) {
    workers.push_back(std::async(std::launch::async, [&, thread] {
      for (int i = 0; i < kIterations; ++i) {
        const int id = (thread + i) % kLocations;
        auto content = ReadCached(*internal::ManifestIO(*table), std::to_string(id));
        if (!content.has_value() || content.value() != contents[id]) {
          mismatch.store(true, std::memory_order_relaxed);
        }
      }
    }));
  }
  for (auto& worker : workers) {
    worker.get();
  }

  EXPECT_FALSE(mismatch.load(std::memory_order_relaxed));
}

TEST(MetadataCacheTest, ReaderOptionsKeepsPositionalAggregateInitialization) {
  auto io = std::make_shared<MockFileIO>();
  auto schema = std::make_shared<Schema>(std::vector<SchemaField>{});
  // Verify positional initialization remains compatible with the existing API.
  // NOLINTNEXTLINE(modernize-use-designated-initializers)
  ReaderOptions options{"manifest.avro", {}, {}, io, schema};
  EXPECT_EQ(options.path, "manifest.avro");
  EXPECT_EQ(options.io, io);
  EXPECT_EQ(options.projection, schema);
}

class LengthTrackingFileIO : public FileIOWithProperties<MockFileIO> {
 public:
  using MockFileIO::NewInputFile;
  int length_calls = 0;
  Result<std::unique_ptr<InputFile>> NewInputFile(std::string location,
                                                  size_t length) override {
    ++length_calls;
    return MockFileIO::NewInputFile(std::move(location), length);
  }
};

TEST(MetadataCacheTest, RejectsOversizedLengthBeforeCallingStorage) {
  if constexpr (sizeof(size_t) <= sizeof(int32_t)) return;
  LengthTrackingFileIO io;
  ICEBERG_UNWRAP_OR_FAIL(
      auto table,
      MakeCachedTable(io, {{ContentCacheProperties::kEnabled.key(), "true"}}));
  EXPECT_THAT(internal::ManifestIO(*table)->NewInputFile(
                  "manifest.avro", std::numeric_limits<size_t>::max()),
              IsError(ErrorKind::kInvalidArgument));
  EXPECT_EQ(io.length_calls, 0);
}

TEST(MetadataCacheTest, DisabledTableUsesStorageDirectly) {
  CountingMockFileIO io;
  io.AddFile("manifest.avro", "manifest");
  ICEBERG_UNWRAP_OR_FAIL(auto table, MakeCachedTable(io));
  EXPECT_EQ(internal::ManifestIO(*table), table->io());
  EXPECT_EQ(internal::ManifestIO(*table), table->io());
  ASSERT_THAT(ReadCached(*internal::ManifestIO(*table), "manifest.avro"), IsOk());
  ASSERT_THAT(ReadCached(*internal::ManifestIO(*table), "manifest.avro"), IsOk());
  EXPECT_EQ(io.open_count, 2);
}

TEST(MetadataCacheTest, TablePropertiesDoNotEnableManifestCache) {
  CountingMockFileIO io;
  ICEBERG_UNWRAP_OR_FAIL(
      auto table, MakeCachedTable(io, {}, "metadata.json",
                                  {{ContentCacheProperties::kEnabled.key(), "true"}}));
  EXPECT_EQ(internal::ManifestIO(*table), table->io());
  EXPECT_EQ(internal::ManifestIO(*table), table->io());
}

TEST(MetadataCacheTest, TablePropertiesDoNotOverrideFileIOCacheSettings) {
  CountingMockFileIO io;
  io.AddFile("manifest.avro", "manifest");
  ICEBERG_UNWRAP_OR_FAIL(
      auto table,
      MakeCachedTable(io,
                      {{ContentCacheProperties::kEnabled.key(), "true"},
                       {ContentCacheProperties::kMaxTotalBytes.key(), "16"},
                       {ContentCacheProperties::kMaxContentLength.key(), "16"}},
                      "metadata.json",
                      {{ContentCacheProperties::kEnabled.key(), "false"},
                       {ContentCacheProperties::kMaxTotalBytes.key(), "invalid"},
                       {ContentCacheProperties::kMaxContentLength.key(), "1"}}));
  EXPECT_NE(internal::ManifestIO(*table), table->io());
  ASSERT_THAT(ReadCached(*internal::ManifestIO(*table), "manifest.avro"), IsOk());
  ASSERT_THAT(ReadCached(*internal::ManifestIO(*table), "manifest.avro"), IsOk());
  EXPECT_EQ(io.open_count, 1);
}

TEST(MetadataCacheTest, TablesSharingStorageHaveIndependentCachesAndLimits) {
  CountingMockFileIO io;
  io.AddFile("manifest.avro", "manifest");
  ICEBERG_UNWRAP_OR_FAIL(
      auto first,
      MakeCachedTable(io, {{ContentCacheProperties::kEnabled.key(), "true"},
                           {ContentCacheProperties::kMaxTotalBytes.key(), "16"}}));
  ICEBERG_UNWRAP_OR_FAIL(
      auto second,
      MakeCachedTable(io, {{ContentCacheProperties::kEnabled.key(), "true"},
                           {ContentCacheProperties::kMaxTotalBytes.key(), "4"}}));
  ASSERT_THAT(ReadCached(*internal::ManifestIO(*first), "manifest.avro"), IsOk());
  ASSERT_THAT(ReadCached(*internal::ManifestIO(*second), "manifest.avro"), IsOk());
  ASSERT_THAT(ReadCached(*internal::ManifestIO(*first), "manifest.avro"), IsOk());
  ASSERT_THAT(ReadCached(*internal::ManifestIO(*second), "manifest.avro"), IsOk());
  EXPECT_EQ(io.open_count, 3);
  // Ordinary FileIO input remains independent of either table's cache.
  ASSERT_THAT(ReadCached(io, "manifest.avro"), IsOk());
  EXPECT_EQ(io.open_count, 4);
}

TEST(MetadataCacheTest, GlobalLimitEvictsLeastRecentlyUsedCacheWithLiveTableHandles) {
  ScopedGlobalCacheLimit limit(2);
  CountingMockFileIO io;
  io.AddFile("manifest.avro", "manifest");
  std::unordered_map<std::string, std::string> props = {
      {ContentCacheProperties::kEnabled.key(), "true"}};
  ICEBERG_UNWRAP_OR_FAIL(auto first, MakeCachedTable(io, props));
  ICEBERG_UNWRAP_OR_FAIL(auto second, MakeCachedTable(io, props));
  ICEBERG_UNWRAP_OR_FAIL(auto third, MakeCachedTable(io, props));
  ASSERT_THAT(ReadCached(*internal::ManifestIO(*first), "manifest.avro"), IsOk());
  ASSERT_THAT(ReadCached(*internal::ManifestIO(*second), "manifest.avro"), IsOk());
  ASSERT_THAT(ReadCached(*internal::ManifestIO(*first), "manifest.avro"), IsOk());
  EXPECT_EQ(io.open_count, 2);
  // Touching the first cache makes the second the next victim, even while its
  // table and adapter are both alive.
  auto second_adapter = internal::ManifestIO(*second);
  ASSERT_THAT(ReadCached(*internal::ManifestIO(*third), "manifest.avro"), IsOk());
  ASSERT_THAT(ReadCached(*internal::ManifestIO(*first), "manifest.avro"), IsOk());
  EXPECT_EQ(io.open_count, 3);
  ASSERT_THAT(ReadCached(*second_adapter, "manifest.avro"), IsOk());
  EXPECT_EQ(io.open_count, 4);
}

TEST(MetadataCacheTest, LoweringGlobalLimitImmediatelyReleasesOldCacheContent) {
  ScopedGlobalCacheLimit limit(2);
  auto first = MakeCache();
  auto second = MakeCache();
  auto content = std::make_shared<const std::vector<std::byte>>(8);
  std::weak_ptr<const std::vector<std::byte>> weak_content = content;
  ContentCacheTestAccess::Insert(first, "first.avro", std::move(content));
  ContentCacheTestAccess::Insert(second, "second.avro",
                                 std::make_shared<const std::vector<std::byte>>(8));
  ASSERT_THAT(SetManifestCacheLimit(1), IsOk());
  EXPECT_TRUE(weak_content.expired());
  EXPECT_TRUE(second->Find("second.avro"));
}

TEST(MetadataCacheTest, RejectsNonPositiveGlobalLimits) {
  EXPECT_THAT(SetManifestCacheLimit(0), IsError(ErrorKind::kInvalidArgument));
  EXPECT_THAT(SetManifestCacheLimit(-1), IsError(ErrorKind::kInvalidArgument));
}

TEST(MetadataCacheTest, ConcurrentReadsSurviveGlobalEviction) {
  ScopedGlobalCacheLimit limit(2);
  FileIOWithProperties<MockFileIO> io;
  io.AddFile("manifest.avro", "manifest");
  std::vector<std::shared_ptr<Table>> tables;
  for (int i = 0; i < 4; ++i) {
    ICEBERG_UNWRAP_OR_FAIL(
        auto table,
        MakeCachedTable(io, {{ContentCacheProperties::kEnabled.key(), "true"}}));
    tables.push_back(std::move(table));
  }
  std::barrier start(4);
  std::vector<std::future<bool>> readers;
  for (const auto& table : tables) {
    readers.push_back(std::async(std::launch::async, [&start, table] {
      start.arrive_and_wait();
      for (int i = 0; i < 1000; ++i) {
        auto content = ReadCached(*internal::ManifestIO(*table), "manifest.avro");
        if (!content || *content != "manifest") return false;
      }
      return true;
    }));
  }
  for (auto& reader : readers) {
    EXPECT_TRUE(reader.get());
  }
}

TEST(MetadataCacheTest, CompatibleRefreshPreservesCachedContent) {
  CountingMockFileIO io;
  io.AddFile("manifest.avro", "manifest");
  std::unordered_map<std::string, std::string> props = {
      {ContentCacheProperties::kEnabled.key(), "true"}};
  ICEBERG_UNWRAP_OR_FAIL(auto table, MakeCachedTable(io, props));
  ASSERT_THAT(ReadCached(*internal::ManifestIO(*table), "manifest.avro"), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto refreshed, MakeCachedTable(io, props, "metadata-2.json"));
  auto catalog = std::dynamic_pointer_cast<MockCatalog>(table->catalog());
  EXPECT_CALL(*catalog, LoadTable(::testing::_)).WillOnce(::testing::Return(refreshed));
  ASSERT_THAT(table->Refresh(), IsOk());
  ASSERT_THAT(ReadCached(*internal::ManifestIO(*table), "manifest.avro"), IsOk());
  EXPECT_EQ(io.open_count, 1);
  internal::ClearManifestCache(*table);
  ASSERT_THAT(ReadCached(*internal::ManifestIO(*table), "manifest.avro"), IsOk());
  EXPECT_EQ(io.open_count, 2);
}

TEST(MetadataCacheTest, RepeatedRefreshPreservesCatalogOwnedTable) {
  CountingMockFileIO io;
  const std::unordered_map<std::string, std::string> props = {
      {ContentCacheProperties::kEnabled.key(), "true"}};
  ICEBERG_UNWRAP_OR_FAIL(auto table, MakeCachedTable(io, props));
  ICEBERG_UNWRAP_OR_FAIL(auto loaded, MakeCachedTable(io, props, "metadata-2.json"));
  const auto loaded_metadata = loaded->metadata();
  const auto loaded_io = loaded->io();
  io.AddFile("manifest.avro", "manifest");
  ASSERT_THAT(ReadCached(*internal::ManifestIO(*loaded), "manifest.avro"), IsOk());
  io.RemoveFile("manifest.avro");

  auto catalog = std::dynamic_pointer_cast<MockCatalog>(table->catalog());
  EXPECT_CALL(*catalog, LoadTable(::testing::_))
      .Times(2)
      .WillRepeatedly(::testing::Return(loaded));
  ASSERT_THAT(table->Refresh(), IsOk());
  ASSERT_EQ(loaded->metadata(), loaded_metadata);
  ASSERT_EQ(loaded->io(), loaded_io);
  ASSERT_THAT(table->Refresh(), IsOk());
  EXPECT_EQ(table->metadata(), loaded_metadata);
  internal::ClearManifestCache(*table);
  ASSERT_NE(internal::ManifestIO(*loaded), nullptr);
  EXPECT_THAT(ReadCached(*internal::ManifestIO(*loaded), "manifest.avro"),
              HasValue(::testing::Eq("manifest")));
}

TEST(MetadataCacheTest, RefreshWithNewStorageKeepsCatalogCacheIndependent) {
  CountingMockFileIO first_io;
  CountingMockFileIO second_io;
  const std::unordered_map<std::string, std::string> props = {
      {ContentCacheProperties::kEnabled.key(), "true"},
      {ContentCacheProperties::kMaxTotalBytes.key(), "8"}};
  ICEBERG_UNWRAP_OR_FAIL(auto table, MakeCachedTable(first_io, props));
  ICEBERG_UNWRAP_OR_FAIL(auto loaded, MakeCachedTable(second_io, props));
  second_io.AddFile("manifest.avro", "manifest");
  ASSERT_THAT(ReadCached(*internal::ManifestIO(*loaded), "manifest.avro"), IsOk());
  second_io.RemoveFile("manifest.avro");

  auto catalog = std::dynamic_pointer_cast<MockCatalog>(table->catalog());
  EXPECT_CALL(*catalog, LoadTable(::testing::_)).WillOnce(::testing::Return(loaded));
  ASSERT_THAT(table->Refresh(), IsOk());
  EXPECT_EQ(table->io().get(), &second_io);
  EXPECT_FALSE(ReadCached(*internal::ManifestIO(*table), "manifest.avro").has_value());

  // Filling the refreshed table's budget must not evict the catalog's entry.
  second_io.AddFile("another.avro", "another");
  ASSERT_THAT(ReadCached(*internal::ManifestIO(*table), "another.avro"), IsOk());
  EXPECT_THAT(ReadCached(*internal::ManifestIO(*loaded), "manifest.avro"),
              HasValue(::testing::Eq("manifest")));
}

TEST(MetadataCacheTest, RefreshFromStaticTableKeepsOriginalCatalog) {
  CountingMockFileIO io;
  ICEBERG_UNWRAP_OR_FAIL(auto table, MakeCachedTable(io));
  auto storage = std::make_shared<CountingMockFileIO>();
  ICEBERG_UNWRAP_OR_FAIL(auto loaded, StaticTable::Make(table->name(), table->metadata(),
                                                        "metadata-2.json", storage));
  auto catalog = std::dynamic_pointer_cast<MockCatalog>(table->catalog());
  EXPECT_CALL(*catalog, LoadTable(::testing::_)).WillOnce(::testing::Return(loaded));
  ASSERT_THAT(table->Refresh(), IsOk());
  EXPECT_EQ(table->io(), storage);
  EXPECT_EQ(table->catalog(), catalog);
  EXPECT_THAT(table->NewTransaction(), IsOk());
}

TEST(MetadataCacheTest, RefreshWithChangedLimitsReplacesCache) {
  CountingMockFileIO io;
  io.AddFile("manifest.avro", "manifest");
  std::unordered_map<std::string, std::string> props = {
      {ContentCacheProperties::kEnabled.key(), "true"}};
  ICEBERG_UNWRAP_OR_FAIL(auto table, MakeCachedTable(io, props));
  ASSERT_THAT(ReadCached(*internal::ManifestIO(*table), "manifest.avro"), IsOk());
  props[ContentCacheProperties::kMaxTotalBytes.key()] = "4";
  ICEBERG_UNWRAP_OR_FAIL(auto refreshed, MakeCachedTable(io, props, "metadata-2.json"));
  auto catalog = std::dynamic_pointer_cast<MockCatalog>(table->catalog());
  EXPECT_CALL(*catalog, LoadTable(::testing::_)).WillOnce(::testing::Return(refreshed));
  ASSERT_THAT(table->Refresh(), IsOk());
  ASSERT_THAT(ReadCached(*internal::ManifestIO(*table), "manifest.avro"), IsOk());
  ASSERT_THAT(ReadCached(*internal::ManifestIO(*table), "manifest.avro"), IsOk());
  EXPECT_EQ(io.open_count, 3);
}

TEST(MetadataCacheTest, RefreshWithDifferentStorageDiscardsCachedBytes) {
  CountingMockFileIO first_io;
  CountingMockFileIO second_io;
  first_io.AddFile("manifest.avro", "first");
  second_io.AddFile("manifest.avro", "second");
  std::unordered_map<std::string, std::string> props = {
      {ContentCacheProperties::kEnabled.key(), "true"}};
  ICEBERG_UNWRAP_OR_FAIL(auto table, MakeCachedTable(first_io, props));
  ASSERT_THAT(ReadCached(*internal::ManifestIO(*table), "manifest.avro"),
              HasValue(::testing::Eq("first")));
  ICEBERG_UNWRAP_OR_FAIL(auto refreshed,
                         MakeCachedTable(second_io, props, "metadata-2.json"));
  auto catalog = std::dynamic_pointer_cast<MockCatalog>(table->catalog());
  EXPECT_CALL(*catalog, LoadTable(::testing::_)).WillOnce(::testing::Return(refreshed));
  ASSERT_THAT(table->Refresh(), IsOk());
  EXPECT_THAT(ReadCached(*internal::ManifestIO(*table), "manifest.avro"),
              HasValue(::testing::Eq("second")));
}

TEST(MetadataCacheTest, RefreshWithReplacementCredentialedFileIOStartsFresh) {
  for (const auto* metadata_location : {"metadata.json", "metadata-2.json"}) {
    SCOPED_TRACE(metadata_location);
    for (bool explicit_endpoint : {false, true}) {
      SCOPED_TRACE(explicit_endpoint);
      CountingMockFileIO first_io;
      CountingMockFileIO second_io;
      first_io.AddFile("manifest.avro", "cached");
      second_io.AddFile("manifest.avro", "cached");
      std::unordered_map<std::string, std::string> props = {
          {ContentCacheProperties::kEnabled.key(), "true"},
          {"s3.access-key-id", "old-key"},
          {"s3.secret-access-key", "old-secret"},
          {"s3.session-token", "old-token"},
          {"s3.session-token-expires-at-ms", "1000"}};
      if (explicit_endpoint) {
        props["s3.endpoint"] = "https://storage.example";
      }
      ICEBERG_UNWRAP_OR_FAIL(auto table, MakeCachedTable(first_io, props));
      ASSERT_THAT(ReadCached(*internal::ManifestIO(*table), "manifest.avro"), IsOk());

      props["s3.access-key-id"] = "new-key";
      props["s3.secret-access-key"] = "new-secret";
      props["s3.session-token"] = "new-token";
      props["s3.session-token-expires-at-ms"] = "2000";
      ICEBERG_UNWRAP_OR_FAIL(auto refreshed,
                             MakeCachedTable(second_io, props, metadata_location));
      auto catalog = std::dynamic_pointer_cast<MockCatalog>(table->catalog());
      EXPECT_CALL(*catalog, LoadTable(::testing::_))
          .WillOnce(::testing::Return(refreshed));
      ASSERT_THAT(table->Refresh(), IsOk());
      EXPECT_EQ(table->io().get(), &second_io);
      EXPECT_THAT(ReadCached(*internal::ManifestIO(*table), "manifest.avro"),
                  HasValue(::testing::Eq("cached")));
      EXPECT_EQ(first_io.open_count, 1);
      EXPECT_EQ(second_io.open_count, 1);
      EXPECT_THAT(ReadCached(*internal::ManifestIO(*table), "manifest.avro"),
                  HasValue(::testing::Eq("cached")));
      EXPECT_EQ(second_io.open_count, 1);
    }
  }
}

TEST(MetadataCacheTest, RefreshWithChangedStoragePropertiesDiscardsCachedBytes) {
  for (const auto* key : {"s3.endpoint", "client.region", "io-impl"}) {
    SCOPED_TRACE(key);
    CountingMockFileIO first_io;
    CountingMockFileIO second_io;
    first_io.AddFile("manifest.avro", "first");
    second_io.AddFile("manifest.avro", "second");
    std::unordered_map<std::string, std::string> props = {
        {ContentCacheProperties::kEnabled.key(), "true"}, {key, "old"}};
    ICEBERG_UNWRAP_OR_FAIL(auto table, MakeCachedTable(first_io, props));
    ASSERT_THAT(ReadCached(*internal::ManifestIO(*table), "manifest.avro"), IsOk());
    props[key] = "new";
    ICEBERG_UNWRAP_OR_FAIL(auto refreshed,
                           MakeCachedTable(second_io, props, "metadata-2.json"));
    auto catalog = std::dynamic_pointer_cast<MockCatalog>(table->catalog());
    EXPECT_CALL(*catalog, LoadTable(::testing::_)).WillOnce(::testing::Return(refreshed));
    ASSERT_THAT(table->Refresh(), IsOk());
    EXPECT_THAT(ReadCached(*internal::ManifestIO(*table), "manifest.avro"),
                HasValue(::testing::Eq("second")));
    EXPECT_EQ(second_io.open_count, 1);
  }
}

TEST(MetadataCacheTest, InvalidCacheLimitsFallBackToStorage) {
  for (const auto& key : {ContentCacheProperties::kMaxTotalBytes.key(),
                          ContentCacheProperties::kMaxContentLength.key()}) {
    for (const auto value : {"0", "-1", "9223372036854775808", "invalid"}) {
      CountingMockFileIO io;
      ICEBERG_UNWRAP_OR_FAIL(
          auto table,
          MakeCachedTable(
              io, {{ContentCacheProperties::kEnabled.key(), "true"}, {key, value}}));
      EXPECT_EQ(internal::ManifestIO(*table), table->io());
      EXPECT_EQ(internal::ManifestIO(*table), table->io());
    }
  }
}

TEST(MetadataCacheTest, EmptyFilesAreNotRetained) {
  CountingMockFileIO io;
  ICEBERG_UNWRAP_OR_FAIL(
      auto table,
      MakeCachedTable(io, {{ContentCacheProperties::kEnabled.key(), "true"},
                           {ContentCacheProperties::kMaxTotalBytes.key(), "1"}}));
  for (int i = 0; i < 100; ++i) {
    io.AddFile(std::to_string(i), "");
    ASSERT_THAT(ReadCached(*internal::ManifestIO(*table), std::to_string(i)), IsOk());
  }
  ASSERT_THAT(ReadCached(*internal::ManifestIO(*table), "0"), IsOk());
  EXPECT_EQ(io.open_count, 101);
}

class UnavailableFileIO : public CountingMockFileIO {
 public:
  bool unavailable = false;
  Result<std::unique_ptr<InputFile>> NewInputFile(std::string location) override {
    if (unavailable) return IOError("storage resolution unavailable");
    return CountingMockFileIO::NewInputFile(std::move(location));
  }
};

class UnavailableNormalizingFileIO : public NormalizingMockFileIO {
 public:
  bool unavailable = false;
  Result<std::unique_ptr<InputFile>> NewInputFile(std::string location) override {
    if (unavailable) return IOError("storage resolution unavailable");
    return NormalizingMockFileIO::NewInputFile(std::move(location));
  }
};

TEST(MetadataCacheTest, CanonicalLocationHitDoesNotResolveStorage) {
  UnavailableNormalizingFileIO io;
  io.AddFile("manifest.avro", "manifest");
  ICEBERG_UNWRAP_OR_FAIL(
      auto table,
      MakeCachedTable(io, {{ContentCacheProperties::kEnabled.key(), "true"}}));
  ASSERT_THAT(ReadCached(*internal::ManifestIO(*table), "alias://manifest.avro"), IsOk());
  io.unavailable = true;
  EXPECT_THAT(ReadCached(*internal::ManifestIO(*table), "manifest.avro"),
              HasValue(::testing::Eq("manifest")));
  EXPECT_EQ(io.open_count, 1);
}

TEST(MetadataCacheTest, HitDoesNotResolveStorage) {
  UnavailableFileIO io;
  io.AddFile("manifest.avro", "manifest");
  ICEBERG_UNWRAP_OR_FAIL(
      auto table,
      MakeCachedTable(io, {{ContentCacheProperties::kEnabled.key(), "true"}}));
  ASSERT_THAT(ReadCached(*internal::ManifestIO(*table), "manifest.avro"), IsOk());
  io.unavailable = true;
  EXPECT_THAT(ReadCached(*internal::ManifestIO(*table), "manifest.avro"),
              HasValue(::testing::Eq("manifest")));
}

}  // namespace
}  // namespace iceberg
