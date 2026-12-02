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
#include <barrier>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include <gtest/gtest.h>

#include "iceberg/content_cache_internal.h"
#include "iceberg/exception.h"
#include "iceberg/file_io.h"
#include "iceberg/test/matchers.h"
#include "iceberg/test/mock_io.h"
#include "iceberg/util/macros.h"

namespace iceberg {
namespace {
using internal::ContentCacheOptions;
using internal::ContentCacheProperties;

std::shared_ptr<internal::ContentCache> MakeCache(
    std::shared_ptr<FileIO> storage = std::make_shared<MockFileIO>(),
    ContentCacheOptions options = {}) {
  return std::make_shared<internal::ContentCache>(std::move(storage), options);
}

void ExpectWriteFile(MockFileIO& storage, const std::string& path,
                     std::string_view content) {
  EXPECT_CALL(storage, WriteFile(path, content))
      .WillOnce([&storage](const auto& location, auto bytes) {
        storage.AddFile(location, bytes);
        return Status{};
      });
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
  int64_t size = 8;
  Error first_error;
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
      return unexpected<Error>(state_->first_error);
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
  EXPECT_THROW(MakeCache(nullptr), IcebergError);
}

TEST(MetadataCacheTest, RejectsUnrepresentableByteBudgetAtConstruction) {
  constexpr auto kSizeMax = std::numeric_limits<size_t>::max();
  if (!std::in_range<int64_t>(kSizeMax)) {
    EXPECT_THROW(MakeCache(std::make_shared<MockFileIO>(),
                           ContentCacheOptions{.max_total_bytes = kSizeMax}),
                 IcebergError);
  }
  const size_t max_budget =
      std::in_range<int64_t>(kSizeMax)
          ? kSizeMax
          : static_cast<size_t>(std::numeric_limits<int64_t>::max());
  auto storage = std::make_shared<MockFileIO>();
  storage->AddFile("manifest", "x");
  auto cache = MakeCache(storage, ContentCacheOptions{.max_total_bytes = max_budget});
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

  for (bool fail_write : {true, false}) {
    SCOPED_TRACE(fail_write);
    EXPECT_CALL(*storage, WriteFile("manifest", "new"))
        .WillOnce([&](const auto&, auto) -> Status {
          EXPECT_FALSE(cache->Find("manifest"));
          EXPECT_THAT(reader->ReadFile("manifest", std::nullopt),
                      HasValue(::testing::Eq("n")));
          EXPECT_FALSE(cache->Find("manifest"));
          return fail_write ? IOError("write failed") : Status{};
        });
    EXPECT_CALL(*storage, ReadFile("manifest", ::testing::Eq(std::nullopt)))
        .WillOnce(::testing::Return(std::string("n")))
        .WillOnce(::testing::Return(std::string("new")));
    auto status = writer->WriteFile("manifest", "new");
    if (fail_write) {
      ASSERT_THAT(status, HasErrorMessage("write failed"));
    } else {
      ASSERT_THAT(status, IsOk());
    }
    ASSERT_THAT(reader->ReadFile("manifest", std::nullopt),
                HasValue(::testing::Eq("new")));
    ASSERT_TRUE(cache->Find("manifest"));
  }
}

TEST(MetadataCacheTest, IdenticalLocationsOnDifferentBackendsHaveIndependentContents) {
  auto first = std::make_shared<MockFileIO>();
  auto second = std::make_shared<MockFileIO>();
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

TEST(MetadataCacheTest, NegativeStorageSizeIsInvalidWithOrWithoutCaching) {
  auto state = std::make_shared<FailingOpenState>();
  state->size = -1;
  std::shared_ptr<FileIO> storage = std::make_shared<FailingOpenFileIO>(state);
  auto cache = MakeCache(storage);
  for (const auto& io : {storage, cache->Wrap()}) {
    auto result = io->ReadFile("manifest.avro", std::nullopt);
    EXPECT_THAT(result, IsError(ErrorKind::kInvalid));
    EXPECT_THAT(result, HasErrorMessage("File size -1 for manifest.avro"));
  }
  EXPECT_EQ(state->open_count, 0);
}

TEST(MetadataCacheTest, CachedInputFileDoesNotRetryNonIOErrors) {
  auto state = std::make_shared<FailingOpenState>(FailingOpenState{
      .first_error = {.kind = ErrorKind::kNotFound, .message = "missing"},
  });
  auto cache = MakeCache(std::make_shared<FailingOpenFileIO>(state));
  auto adapter = cache->Wrap();
  ICEBERG_UNWRAP_OR_FAIL(auto input_file, adapter->NewInputFile("manifest.avro"));

  EXPECT_THAT(input_file->Open(), IsError(ErrorKind::kNotFound));
  EXPECT_EQ(state->open_count, 1);
}

TEST(MetadataCacheTest, CachedInputFilePreservesReadAheadAndFallbackErrors) {
  auto state = std::make_shared<FailingOpenState>(FailingOpenState{
      .first_error = {.kind = ErrorKind::kIOError, .message = "read-ahead failed"},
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

TEST(MetadataCacheTest, SuccessfulFallbackRespectsHandleSizeAndSkipsCache) {
  MockFileIO storage;
  storage.AddFile("manifest.avro", "manifest");
  auto state = std::make_shared<FailingOpenState>(FailingOpenState{
      .size = 4,
      .first_error = {.kind = ErrorKind::kIOError, .message = "read-ahead failed"},
      .fallback_file = storage.NewInputFile("manifest.avro"),
  });
  auto cache = MakeCache(std::make_shared<FailingOpenFileIO>(state));
  ICEBERG_UNWRAP_OR_FAIL(auto file, cache->Wrap()->NewInputFile("manifest.avro"));
  ICEBERG_UNWRAP_OR_FAIL(auto stream, file->Open());
  EXPECT_EQ(state->open_count, 2);

  std::string bytes(8, '_');
  auto buffer = std::as_writable_bytes(std::span(bytes));
  EXPECT_THAT(stream->Read(buffer), HasValue(::testing::Eq(4)));
  EXPECT_EQ(bytes, "mani____");
  EXPECT_THAT(stream->Read(buffer), HasValue(::testing::Eq(0)));
  EXPECT_THAT(stream->Seek(5), IsError(ErrorKind::kInvalidArgument));
  EXPECT_THAT(stream->ReadFully(0, buffer), IsError(ErrorKind::kInvalidArgument));
  ASSERT_THAT(stream->Close(), IsOk());
  EXPECT_THAT(stream->Read(buffer), IsError(ErrorKind::kInvalidArgument));
  EXPECT_FALSE(cache->Find("manifest.avro"));
}

TEST(MetadataCacheTest, ReadAndSeekOnWarmCachedStream) {
  auto storage = std::make_shared<MockFileIO>();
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
  ContentCacheProperties properties;
  properties.Set(ContentCacheProperties::kEnabled, true)
      .Set(ContentCacheProperties::kMaxTotalBytes, int64_t{200})
      .Set(ContentCacheProperties::kMaxContentLength, int64_t{50});

  ICEBERG_UNWRAP_OR_FAIL(auto options,
                         ContentCacheOptions::FromProperties(properties.configs()));
  ASSERT_TRUE(options.has_value());
  EXPECT_EQ(options->max_total_bytes, 200);
  EXPECT_EQ(options->max_content_length, 50);
}

TEST(MetadataCacheTest, ParsesEnabledPropertyIgnoringCase) {
  for (const auto* value : {"true", "TRUE", "True", "tRuE"}) {
    SCOPED_TRACE(value);
    ICEBERG_UNWRAP_OR_FAIL(auto options,
                           ContentCacheOptions::FromProperties(
                               {{ContentCacheProperties::kEnabled.key(), value}}));
    EXPECT_TRUE(options.has_value());
  }
}

TEST(MetadataCacheTest, TreatsOtherEnabledPropertyValuesAsFalseLikeJava) {
  for (const auto* value :
       {"false", "FALSE", "False", "fAlSe", "", "yes", "1", "ture", " true "}) {
    SCOPED_TRACE(value);
    ICEBERG_UNWRAP_OR_FAIL(auto options,
                           ContentCacheOptions::FromProperties(
                               {{ContentCacheProperties::kEnabled.key(), value}}));
    EXPECT_FALSE(options.has_value());
  }
}

TEST(MetadataCacheTest, UsesJavaCompatibleDefaults) {
  ICEBERG_UNWRAP_OR_FAIL(auto defaults, ContentCacheOptions::FromProperties({}));
  EXPECT_FALSE(defaults.has_value());

  ICEBERG_UNWRAP_OR_FAIL(auto options,
                         ContentCacheOptions::FromProperties(
                             {{ContentCacheProperties::kEnabled.key(), "true"}}));
  ASSERT_TRUE(options.has_value());
  EXPECT_EQ(options->max_total_bytes, 100 * 1024 * 1024);
  EXPECT_EQ(options->max_content_length, 8 * 1024 * 1024);
}

TEST(MetadataCacheTest, InvalidNumericPropertyErrorIncludesPropertyName) {
  auto options = ContentCacheOptions::FromProperties(
      {{ContentCacheProperties::kEnabled.key(), "true"},
       {ContentCacheProperties::kMaxTotalBytes.key(), "invalid"}});

  EXPECT_THAT(options, IsError(ErrorKind::kInvalidArgument));
  EXPECT_THAT(options, HasErrorMessage(ContentCacheProperties::kMaxTotalBytes.key()));
}

TEST(MetadataCacheTest, IgnoresInvalidTuningPropertiesWhenDisabled) {
  ICEBERG_UNWRAP_OR_FAIL(
      auto options, ContentCacheOptions::FromProperties(
                        {{ContentCacheProperties::kEnabled.key(), "false"},
                         {ContentCacheProperties::kMaxTotalBytes.key(), "invalid"}}));
  EXPECT_FALSE(options.has_value());
}

TEST(MetadataCacheTest, PartialBatchDeleteClearsCacheAndPreservesStorageError) {
  auto storage = std::make_shared<MockFileIO>();
  storage->AddFile("alias", "contents");
  auto cache = MakeCache(storage);
  auto adapter = cache->Wrap();
  ASSERT_THAT(adapter->ReadFile("alias", std::nullopt),
              HasValue(::testing::Eq("contents")));

  ASSERT_THAT(adapter->DeleteFiles({}), IsOk());
  ASSERT_TRUE(cache->Find("alias"));
  ::testing::InSequence sequence;
  EXPECT_CALL(*storage, DeleteFile("canonical")).WillOnce(::testing::Return(Status{}));
  EXPECT_CALL(*storage, DeleteFile("missing")).WillOnce([] {
    return NotFound("missing");
  });
  EXPECT_THAT(adapter->DeleteFiles({"canonical", "missing"}),
              IsError(ErrorKind::kNotFound));
  EXPECT_FALSE(cache->Find("alias"));
  ASSERT_THAT(adapter->ReadFile("alias", std::nullopt),
              HasValue(::testing::Eq("contents")));
  EXPECT_TRUE(cache->Find("alias"));
}

TEST(MetadataCacheTest, RecreatingAFileDuringDeleteReadsNewBytesWithoutCaching) {
  for (bool batch : {false, true}) {
    SCOPED_TRACE(batch);
    auto storage = std::make_shared<MockFileIO>();
    storage->AddFile("manifest", "old");
    auto cleaner = MakeCache(storage)->Wrap();
    auto writer = MakeCache(storage)->Wrap();
    auto cache = MakeCache(storage);
    auto reader = cache->Wrap();
    ASSERT_THAT(reader->ReadFile("manifest", std::nullopt),
                HasValue(::testing::Eq("old")));
    ASSERT_TRUE(cache->Find("manifest"));

    ExpectWriteFile(*storage, "manifest", "new");
    std::unique_ptr<InputFile> handle_during_delete;
    EXPECT_CALL(*storage, DeleteFile("manifest")).WillOnce([&]() -> Status {
      storage->RemoveFile("manifest");
      EXPECT_THAT(reader->ReadFile("manifest", std::nullopt),
                  IsError(ErrorKind::kNotFound));
      ICEBERG_RETURN_UNEXPECTED(writer->WriteFile("manifest", "new"));
      EXPECT_THAT(reader->ReadFile("manifest", std::nullopt),
                  HasValue(::testing::Eq("new")));
      EXPECT_FALSE(cache->Find("manifest"));
      ICEBERG_ASSIGN_OR_RAISE(handle_during_delete, reader->NewInputFile("manifest"));
      return {};
    });
    ASSERT_THAT(
        batch ? cleaner->DeleteFiles({"manifest"}) : cleaner->DeleteFile("manifest"),
        IsOk());

    ASSERT_NE(handle_during_delete, nullptr);
    ASSERT_THAT(handle_during_delete->Open(), IsOk());
    EXPECT_FALSE(cache->Find("manifest"));
    ASSERT_THAT(reader->ReadFile("manifest", std::nullopt),
                HasValue(::testing::Eq("new")));
    EXPECT_TRUE(cache->Find("manifest"));
  }
}

TEST(MetadataCacheTest, InFlightReadAheadCannotCacheBytesAfterSiblingOverwrite) {
  class Storage : public MockFileIO {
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
  for (bool pins_original_file : {true, false}) {
    SCOPED_TRACE(pins_original_file);
    auto storage = std::make_shared<Storage>();
    storage->AddFile("manifest", "old");
    auto cache = MakeCache(storage);
    auto reader = cache->Wrap();
    auto writer = MakeCache(storage)->Wrap();
    ICEBERG_UNWRAP_OR_FAIL(auto old, storage->MockFileIO::NewInputFile("manifest"));
    ExpectWriteFile(*storage, "manifest", "longer");
    auto delayed = std::make_unique<DelayedInput>();
    EXPECT_CALL(*delayed, Open())
        .WillOnce([&]() -> Result<std::unique_ptr<SeekableInputStream>> {
          ICEBERG_RETURN_UNEXPECTED(writer->WriteFile("manifest", "longer"));
          if (pins_original_file) {
            return old->Open();
          }
          ICEBERG_ASSIGN_OR_RAISE(auto current,
                                  storage->MockFileIO::NewInputFile("manifest"));
          return current->Open();
        });
    EXPECT_CALL(*storage, NewInputFile("manifest"))
        .WillOnce(::testing::Return(::testing::ByMove(std::move(delayed))))
        .WillOnce([&](std::string path) {
          return storage->MockFileIO::NewInputFile(std::move(path));
        });

    auto result = reader->ReadFile("manifest", std::nullopt);
    if (pins_original_file) {
      ASSERT_THAT(result, HasValue(::testing::Eq("old")));
    } else {
      ASSERT_THAT(result, IsError(ErrorKind::kInvalid));
    }
    EXPECT_FALSE(cache->Find("manifest"));
    EXPECT_THAT(reader->ReadFile("manifest", std::nullopt),
                HasValue(::testing::Eq("longer")));
  }
}

TEST(MetadataCacheTest, UnrelatedWriteFinishingDuringEofValidationDoesNotFailRead) {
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
  auto stream = std::make_unique<Stream>();
  ICEBERG_UNWRAP_OR_FAIL(auto output, adapter->NewOutputFile("unrelated"));
  ICEBERG_UNWRAP_OR_FAIL(auto writer, output->CreateOrOverwrite());

  {
    ::testing::InSequence sequence;
    EXPECT_CALL(*stream, ReadFully(2, ::testing::_))
        .WillOnce(::testing::Return(Status{}));
    EXPECT_CALL(*stream, Seek(3)).WillOnce(::testing::Return(Status{}));
    EXPECT_CALL(*stream, Read(::testing::_)).WillOnce([&](auto) -> Result<int64_t> {
      ICEBERG_RETURN_UNEXPECTED(writer->Close());
      return 0;
    });
    EXPECT_CALL(*stream, Seek(0)).WillOnce(::testing::Return(Status{}));
  }
  EXPECT_CALL(*input, Open())
      .WillOnce(::testing::Return(::testing::ByMove(std::move(stream))));
  EXPECT_CALL(*storage, NewInputFile("manifest"))
      .WillOnce(::testing::Return(::testing::ByMove(std::move(input))));

  ICEBERG_UNWRAP_OR_FAIL(auto file, adapter->NewInputFile("manifest"));
  EXPECT_THAT(file->Open(), IsOk());
  EXPECT_FALSE(cache->Find("manifest"));
}

TEST(MetadataCacheTest, FailedOverwriteInvalidatesSiblingBeforeStorageChanges) {
  class Storage : public MockFileIO {
   public:
    MOCK_METHOD((Result<std::unique_ptr<OutputFile>>), NewOutputFile, (std::string),
                (override));
  };
  class FailingOutput : public OutputFile {
   public:
    std::string_view location() const override { return "manifest"; }
    Result<std::unique_ptr<PositionOutputStream>> Create() override {
      return AlreadyExists("manifest exists");
    }
    MOCK_METHOD((Result<std::unique_ptr<PositionOutputStream>>), CreateOrOverwrite, (),
                (override));
  };
  auto storage = std::make_shared<Storage>();
  storage->AddFile("manifest", "old");
  auto cache = MakeCache(storage);
  auto reader = cache->Wrap();
  auto writer = MakeCache(storage)->Wrap();
  ASSERT_THAT(reader->ReadFile("manifest", std::nullopt), HasValue(::testing::Eq("old")));
  auto output = std::make_unique<FailingOutput>();
  EXPECT_CALL(*output, CreateOrOverwrite())
      .WillOnce([&]() -> Result<std::unique_ptr<PositionOutputStream>> {
        EXPECT_FALSE(cache->Find("manifest"));
        storage->AddFile("manifest", "partial");
        return NotImplemented("overwrite failed after changing storage");
      });
  EXPECT_CALL(*storage, NewOutputFile("manifest"))
      .WillOnce(::testing::Return(::testing::ByMove(std::move(output))));

  ICEBERG_UNWRAP_OR_FAIL(auto file, writer->NewOutputFile("manifest"));
  EXPECT_THAT(file->CreateOrOverwrite(),
              HasErrorMessage("overwrite failed after changing storage"));
  EXPECT_THAT(reader->ReadFile("manifest", std::nullopt),
              HasValue(::testing::Eq("partial")));
  EXPECT_TRUE(cache->Find("manifest"));
}

TEST(MetadataCacheTest, OldInputHandleOpensAfterReplacementIsCached) {
  for (const auto* replacement : {"new", "longer"}) {
    SCOPED_TRACE(replacement);
    auto storage = std::make_shared<MockFileIO>();
    storage->AddFile("manifest.avro", "old");
    auto cache = MakeCache(storage);
    auto adapter = cache->Wrap();
    ICEBERG_UNWRAP_OR_FAIL(auto old_file, adapter->NewInputFile("manifest.avro"));
    EXPECT_CALL(*storage, DeleteFile("manifest.avro")).WillOnce([&] {
      storage->RemoveFile("manifest.avro");
      return Status{};
    });
    ASSERT_THAT(adapter->DeleteFile("manifest.avro"), IsOk());
    storage->AddFile("manifest.avro", replacement);
    ASSERT_THAT(adapter->ReadFile("manifest.avro", std::nullopt),
                HasValue(::testing::Eq(replacement)));

    EXPECT_THAT(old_file->Size(), HasValue(::testing::Eq(3)));
    ICEBERG_UNWRAP_OR_FAIL(auto old_stream, old_file->Open());
    std::string bytes(8, ' ');
    EXPECT_THAT(old_stream->Read(std::as_writable_bytes(std::span(bytes))),
                HasValue(::testing::Eq(3)));
    EXPECT_EQ(bytes.substr(0, 3), "old");
    EXPECT_THAT(adapter->ReadFile("manifest.avro", std::nullopt),
                HasValue(::testing::Eq(replacement)));
  }
}

TEST(MetadataCacheTest, OpenRespectsHandleSizeWhenALongerEntryIsAlreadyCached) {
  auto storage = std::make_shared<MockFileIO>();
  storage->AddFile("manifest.avro", "manifest");
  auto cache = MakeCache(storage);
  auto adapter = cache->Wrap();
  ICEBERG_UNWRAP_OR_FAIL(auto short_file, adapter->NewInputFile("manifest.avro", 4));
  ASSERT_THAT(short_file->Size(), HasValue(::testing::Eq(4)));
  ASSERT_THAT(adapter->ReadFile("manifest.avro", std::nullopt),
              HasValue(::testing::Eq("manifest")));

  ICEBERG_UNWRAP_OR_FAIL(auto stream, short_file->Open());
  std::array<std::byte, 8> bytes;
  EXPECT_THAT(stream->Read(bytes), HasValue(::testing::Eq(4)));
  EXPECT_THAT(adapter->ReadFile("manifest.avro", std::nullopt),
              HasValue(::testing::Eq("manifest")));
}

class IgnoredHintFileIO : public MockFileIO {
 public:
  Result<std::unique_ptr<InputFile>> NewInputFile(std::string location,
                                                  size_t length) override {
    ++hinted_calls;
    EXPECT_EQ(length, 4);
    return MockFileIO::NewInputFile(std::move(location));
  }

  int hinted_calls = 0;
};

TEST(MetadataCacheTest, HintedInputUsesSizeReportedByStorage) {
  auto storage = std::make_shared<IgnoredHintFileIO>();
  storage->AddFile("manifest.avro", "manifest");
  for (size_t limit : {4, 8}) {
    SCOPED_TRACE(limit);
    auto cache = MakeCache(storage, ContentCacheOptions{.max_content_length = limit});
    auto adapter = cache->Wrap();
    ICEBERG_UNWRAP_OR_FAIL(auto file, adapter->NewInputFile("manifest.avro", 4));
    EXPECT_THAT(file->Size(), HasValue(::testing::Eq(8)));
    ICEBERG_UNWRAP_OR_FAIL(auto stream, file->Open());
    EXPECT_THAT(stream->Close(), IsOk());
    EXPECT_EQ(static_cast<bool>(cache->Find("manifest.avro")), limit == 8);
    EXPECT_THAT(adapter->ReadFile("manifest.avro", std::nullopt),
                HasValue(::testing::Eq("manifest")));
  }
  EXPECT_EQ(storage->hinted_calls, 2);
}

class CountingFileIO : public MockFileIO {
 public:
  using MockFileIO::NewInputFile;
  Result<std::unique_ptr<InputFile>> NewInputFile(std::string location) override {
    ++unhinted_calls;
    return MockFileIO::NewInputFile(std::move(location));
  }
  int unhinted_calls = 0;
};

TEST(MetadataCacheTest, ShortHintOnFirstOpenDoesNotPublishAPrefix) {
  auto storage = std::make_shared<CountingFileIO>();
  storage->AddFile("manifest.avro", "manifest");
  auto cache = MakeCache(storage);
  auto adapter = cache->Wrap();
  ICEBERG_UNWRAP_OR_FAIL(auto file, adapter->NewInputFile("manifest.avro", 4));
  EXPECT_EQ(storage->unhinted_calls, 0);
  ICEBERG_UNWRAP_OR_FAIL(auto stream, file->Open());
  ASSERT_THAT(file->Open(), IsOk());
  EXPECT_EQ(storage->unhinted_calls, 1);
  std::array<std::byte, 8> buffer;
  EXPECT_THAT(stream->Read(buffer), HasValue(::testing::Eq(4)));
  EXPECT_FALSE(cache->Find("manifest.avro"));
  EXPECT_THAT(adapter->ReadFile("manifest.avro", std::nullopt),
              HasValue(::testing::Eq("manifest")));
}

TEST(MetadataCacheTest, BypassedHandlesReuseTheirStorageSize) {
  for (int64_t size : {0, 9}) {
    auto state = std::make_shared<FailingOpenState>();
    state->size = size;
    auto cache = MakeCache(std::make_shared<FailingOpenFileIO>(state),
                           ContentCacheOptions{.max_content_length = 8});
    ICEBERG_UNWRAP_OR_FAIL(auto input, cache->NewInputFile("manifest.avro"));
    EXPECT_THAT(input->Size(), HasValue(::testing::Eq(size)));
    EXPECT_THAT(input->Size(), HasValue(::testing::Eq(size)));
    EXPECT_EQ(state->size_count, 1);
    EXPECT_EQ(state->open_count, 0);
  }
}

TEST(MetadataCacheTest, CredentialedFileIOCanCacheInAStableNamespace) {
  class CredentialedFileIO : public MockFileIO, public SupportsStorageCredentials {
   public:
    SupportsStorageCredentials* AsSupportsStorageCredentials() override { return this; }
    Status SetStorageCredentials(
        const std::vector<StorageCredential>& credentials) override {
      credentials_ = credentials;
      return {};
    }
    std::vector<StorageCredential> credentials() const override { return credentials_; }

   private:
    std::vector<StorageCredential> credentials_;
  };
  auto storage = std::make_shared<CredentialedFileIO>();
  storage->AddFile("manifest.avro", "manifest");
  auto adapter = MakeCache(storage)->Wrap();
  ASSERT_THAT(adapter->ReadFile("manifest.avro", std::nullopt),
              HasValue(::testing::Eq("manifest")));
  ASSERT_THAT(storage->SetStorageCredentials({{"manifest.avro", {{"token", "rotated"}}}}),
              IsOk());
  storage->RemoveFile("manifest.avro");
  EXPECT_THAT(adapter->ReadFile("manifest.avro", std::nullopt),
              HasValue(::testing::Eq("manifest")));
}

TEST(MetadataCacheTest, NestedCacheFollowsInnerOverwrites) {
  auto storage = std::make_shared<MockFileIO>();
  storage->AddFile("manifest", "old");
  // Only the outer adapter retains this file.
  auto inner = MakeCache(storage, ContentCacheOptions{.max_content_length = 1})->Wrap();
  auto outer = MakeCache(inner)->Wrap();
  ASSERT_THAT(outer->ReadFile("manifest", std::nullopt), HasValue(::testing::Eq("old")));
  ExpectWriteFile(*storage, "manifest", "new");
  ASSERT_THAT(inner->WriteFile("manifest", "new"), IsOk());
  EXPECT_THAT(outer->ReadFile("manifest", std::nullopt), HasValue(::testing::Eq("new")));
}

TEST(MetadataCacheTest, NestedCacheInvalidatesRecreatedFileBeforeStreamingWrite) {
  auto storage = std::make_shared<MockFileIO>();
  storage->AddFile("manifest", "old");
  auto inner = MakeCache(storage, ContentCacheOptions{.max_content_length = 1})->Wrap();
  auto cache = MakeCache(inner);
  auto outer = cache->Wrap();
  ASSERT_THAT(outer->ReadFile("manifest", std::nullopt), HasValue(::testing::Eq("old")));
  ASSERT_TRUE(cache->Find("manifest"));
  storage->RemoveFile("manifest");

  ICEBERG_UNWRAP_OR_FAIL(auto file, inner->NewOutputFile("manifest"));
  ICEBERG_UNWRAP_OR_FAIL(auto writer, file->CreateOrOverwrite());
  EXPECT_FALSE(cache->Find("manifest"));
  auto bytes = std::as_bytes(std::span("ab", 2));
  ASSERT_THAT(writer->Write(bytes), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto partial, outer->NewInputFile("manifest"));
  ASSERT_THAT(outer->ReadFile("manifest", std::nullopt), HasValue(::testing::Eq("ab")));
  EXPECT_FALSE(cache->Find("manifest"));
  ASSERT_THAT(writer->Write(bytes), IsOk());
  ASSERT_THAT(writer->Close(), IsOk());

  ASSERT_THAT(partial->Open(), IsError(ErrorKind::kInvalid));
  EXPECT_FALSE(cache->Find("manifest"));
  EXPECT_THAT(outer->ReadFile("manifest", std::nullopt), HasValue(::testing::Eq("abab")));
}

TEST(MetadataCacheTest, ExplicitClearOnlyAffectsTheTableAndItsOuterAdapters) {
  auto storage = std::make_shared<MockFileIO>();
  storage->AddFile("manifest", "content");
  auto table = MakeCache(storage);
  auto outer = MakeCache(table->Wrap());
  auto sibling = MakeCache(storage);
  for (const auto& cache : {outer, sibling}) {
    ASSERT_THAT(cache->Wrap()->ReadFile("manifest", std::nullopt),
                HasValue(::testing::Eq("content")));
  }
  std::weak_ptr<const std::vector<std::byte>> outer_bytes = outer->Find("manifest");
  ASSERT_FALSE(outer_bytes.expired());
  table->Clear();
  EXPECT_TRUE(outer_bytes.expired());
  EXPECT_FALSE(table->Find("manifest"));
  EXPECT_FALSE(outer->Find("manifest"));
  EXPECT_TRUE(sibling->Find("manifest"));
}

TEST(MetadataCacheTest, ConcurrentInsertionsShareTheWinnerForTheSameSizeAndGeneration) {
  auto cache = MakeCache();
  auto insert = [&](size_t size, uint64_t generation) {
    return cache->Insert("manifest", std::make_shared<const std::vector<std::byte>>(size),
                         generation);
  };
  std::barrier start(2);
  internal::MetadataContent first;
  std::jthread loader([&] {
    start.arrive_and_wait();
    first = insert(8, 0);
  });
  start.arrive_and_wait();
  auto second = insert(8, 0);
  loader.join();
  ASSERT_EQ(first, second);
  EXPECT_NE(insert(4, 0), first);
  EXPECT_EQ(cache->Find("manifest"), first);
  cache->Clear();
  auto replacement = insert(8, 1);
  EXPECT_NE(insert(8, 0), replacement);
  EXPECT_EQ(cache->Find("manifest"), replacement);
}

TEST(MetadataCacheTest, SizeMismatchDoesNotPromoteAFileWithinItsTable) {
  auto cache = MakeCache(std::make_shared<MockFileIO>(),
                         ContentCacheOptions{.max_total_bytes = 4});
  auto bytes = std::make_shared<const std::vector<std::byte>>(2);
  cache->Insert("a", bytes, 0);
  cache->Insert("b", bytes, 0);
  EXPECT_FALSE(cache->FindForHandle("a", 0, 1));
  cache->Insert("a", std::make_shared<const std::vector<std::byte>>(1), 0);
  cache->Insert("c", bytes, 0);
  EXPECT_FALSE(cache->Find("a"));
  EXPECT_EQ(cache->Find("b"), bytes);
}

TEST(MetadataCacheTest, MissInAnActiveTableDoesNotRefreshItsGlobalSlot) {
  ScopedGlobalCacheLimit limit(2);
  auto first = MakeCache();
  auto second = MakeCache();
  auto third = MakeCache();
  auto bytes = std::make_shared<const std::vector<std::byte>>(1);
  first->Insert("a", bytes, 0);
  second->Insert("b", bytes, 0);
  EXPECT_FALSE(first->Find("missing"));
  third->Insert("c", bytes, 0);
  EXPECT_FALSE(first->Find("a"));
  EXPECT_TRUE(second->Find("b"));
}

TEST(MetadataCacheTest, ReadersOverlappingFreshWritesCannotPublishPartialBytes) {
  auto storage = std::make_shared<CountingFileIO>();
  auto cache = MakeCache(storage);
  auto adapter = cache->Wrap();
  ICEBERG_UNWRAP_OR_FAIL(auto output, adapter->NewOutputFile("fresh"));
  ICEBERG_UNWRAP_OR_FAIL(auto writer, output->CreateOrOverwrite());
  auto bytes = std::as_bytes(std::span("ab", 2));
  ASSERT_THAT(writer->Write(bytes), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto partial, adapter->NewInputFile("fresh"));
  EXPECT_THAT(adapter->ReadFile("fresh", std::nullopt), HasValue(::testing::Eq("ab")));
  ASSERT_FALSE(cache->Find("fresh"));
  ASSERT_THAT(writer->Write(bytes), IsOk());
  EXPECT_THAT(partial->Open(), IsError(ErrorKind::kInvalid));
  ASSERT_THAT(writer->Close(), IsOk());
  ASSERT_THAT(partial->Open(), IsError(ErrorKind::kInvalid));
  EXPECT_FALSE(cache->Find("fresh"));
  ASSERT_THAT(adapter->ReadFile("fresh", std::nullopt), HasValue(::testing::Eq("abab")));
  ASSERT_TRUE(cache->Find("fresh"));
  const int calls_after_fill = storage->unhinted_calls;
  EXPECT_THAT(adapter->ReadFile("fresh", std::nullopt), HasValue(::testing::Eq("abab")));
  EXPECT_EQ(storage->unhinted_calls, calls_after_fill);
}

TEST(MetadataCacheTest, FailedCreateAllowsSubsequentCacheFills) {
  auto storage = std::make_shared<MockFileIO>();
  storage->AddFile("manifest", "original");
  auto cache = MakeCache(storage);
  auto adapter = cache->Wrap();
  ICEBERG_UNWRAP_OR_FAIL(auto output, adapter->NewOutputFile("manifest"));
  ASSERT_THAT(output->Create(), IsError(ErrorKind::kAlreadyExists));
  ASSERT_THAT(adapter->ReadFile("manifest", std::nullopt),
              HasValue(::testing::Eq("original")));
  EXPECT_TRUE(cache->Find("manifest"));
}

TEST(MetadataCacheTest, DestroyingAnUnclosedWriterAllowsNewReadersToFillCache) {
  auto storage = std::make_shared<MockFileIO>();
  storage->AddFile("manifest", "contents");
  auto cache = MakeCache(storage);
  auto adapter = cache->Wrap();
  ICEBERG_UNWRAP_OR_FAIL(auto output, adapter->NewOutputFile("fresh"));
  ICEBERG_UNWRAP_OR_FAIL(auto writer, output->Create());
  ASSERT_THAT(writer->Write(std::as_bytes(std::span("ab", 2))), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto overlapping, adapter->NewInputFile("manifest"));
  ASSERT_THAT(adapter->ReadFile("manifest", std::nullopt),
              HasValue(::testing::Eq("contents")));
  ASSERT_FALSE(cache->Find("manifest"));

  writer.reset();
  ASSERT_THAT(overlapping->Open(), IsOk());
  EXPECT_FALSE(cache->Find("manifest"));
  ASSERT_THAT(adapter->ReadFile("manifest", std::nullopt),
              HasValue(::testing::Eq("contents")));
  EXPECT_TRUE(cache->Find("manifest"));
}

TEST(MetadataCacheTest, PrefixReadDoesNotPopulateWholeFileCache) {
  auto storage = std::make_shared<MockFileIO>();
  storage->AddFile("manifest.avro", "manifest");
  auto cache = MakeCache(storage);
  auto adapter = cache->Wrap();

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
  warm->Insert("warm.avro", std::make_shared<const std::vector<std::byte>>(1), 0);

  auto storage = std::make_shared<MockFileIO>();
  storage->AddFile("large.avro", "large");
  auto cold = MakeCache(storage, ContentCacheOptions{.max_content_length = 4});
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
  first->Insert("manifest.avro", std::move(content), 0);
  auto adapter = first->Wrap();
  ICEBERG_UNWRAP_OR_FAIL(auto file, adapter->NewInputFile("manifest.avro"));
  ICEBERG_UNWRAP_OR_FAIL(auto reader, file->Open());
  file.reset();
  auto second = MakeCache();
  second->Insert("other.avro", std::make_shared<const std::vector<std::byte>>(8), 0);
  EXPECT_FALSE(first->Find("manifest.avro"));
  // Only the active reader still owns these bytes after global eviction.
  EXPECT_FALSE(weak_content.expired());
  std::array<std::byte, 8> out;
  ASSERT_THAT(reader->ReadFully(0, out), IsOk());
  EXPECT_EQ(out, (std::array<std::byte, 8>{}));
  reader.reset();
  EXPECT_TRUE(weak_content.expired());
}

TEST(MetadataCacheTest, DestroyingLastCacheHandleReleasesRetainedBytes) {
  auto cache = MakeCache();
  auto content = std::make_shared<const std::vector<std::byte>>(8);
  std::weak_ptr<const std::vector<std::byte>> weak_content = content;
  cache->Insert("manifest.avro", std::move(content), 0);
  ASSERT_FALSE(weak_content.expired());
  cache.reset();
  EXPECT_TRUE(weak_content.expired());
}

TEST(MetadataCacheTest, DestroyedCacheFreesItsSlotWithoutEvictingALiveCache) {
  ScopedGlobalCacheLimit limit(2);
  auto first = MakeCache();
  first->Insert("first", std::make_shared<const std::vector<std::byte>>(1), 0);
  std::weak_ptr<internal::ContentCache> weak_cache;
  {
    auto second = MakeCache();
    weak_cache = second;
    second->Insert("second", std::make_shared<const std::vector<std::byte>>(1), 0);
  }
  ASSERT_TRUE(weak_cache.expired());
  auto third = MakeCache();
  third->Insert("third", std::make_shared<const std::vector<std::byte>>(1), 0);
  EXPECT_TRUE(first->Find("first"));
  EXPECT_TRUE(third->Find("third"));
}

TEST(MetadataCacheTest, LoweringGlobalCapacityEvictsLeastRecentlyUsedTables) {
  ScopedGlobalCacheLimit limit(3);
  auto first = MakeCache();
  auto second = MakeCache();
  auto third = MakeCache();
  const auto bytes = std::make_shared<const std::vector<std::byte>>(1);
  first->Insert("first", bytes, 0);
  second->Insert("second", bytes, 0);
  third->Insert("third", bytes, 0);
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
  first->Insert("first", bytes, 0);
  second->Insert("second", bytes, 0);
  second->Clear();
  third->Insert("third", bytes, 0);
  EXPECT_TRUE(first->Find("first"));
  EXPECT_FALSE(second->Find("second"));
  EXPECT_TRUE(third->Find("third"));
}

TEST(MetadataCacheTest, DeletingThroughSiblingReleasesBytesAndGlobalSlotImmediately) {
  ScopedGlobalCacheLimit limit(2);
  auto storage = std::make_shared<MockFileIO>();
  auto reader_cache = MakeCache(storage);
  auto deleter = MakeCache(storage)->Wrap();
  auto healthy = MakeCache();
  auto newcomer = MakeCache();
  auto bytes = std::make_shared<const std::vector<std::byte>>(1);
  healthy->Insert("healthy", bytes, 0);
  storage->AddFile("manifest", "old");
  ASSERT_THAT(reader_cache->Wrap()->ReadFile("manifest", std::nullopt), IsOk());
  std::weak_ptr<const std::vector<std::byte>> retained = reader_cache->Find("manifest");
  ASSERT_FALSE(retained.expired());

  EXPECT_CALL(*storage, DeleteFile("manifest")).WillOnce([&] {
    EXPECT_TRUE(retained.expired());
    newcomer->Insert("new", bytes, 0);
    EXPECT_EQ(healthy->Find("healthy"), bytes);
    storage->RemoveFile("manifest");
    return Status{};
  });
  EXPECT_THAT(deleter->DeleteFile("manifest"), IsOk());
}

TEST(MetadataCacheTest, InvalidatedLoadCannotPopulateRecreatedCacheState) {
  ScopedGlobalCacheLimit limit(1);
  auto cache = MakeCache();
  uint64_t generation;
  ASSERT_FALSE(cache->Find("manifest.avro", &generation));
  auto other = MakeCache();
  other->Insert("other.avro", std::make_shared<const std::vector<std::byte>>(8), 0);
  cache->Clear();
  cache->Insert("manifest.avro", std::make_shared<const std::vector<std::byte>>(8),
                generation);
  EXPECT_FALSE(cache->Find("manifest.avro"));
}

}  // namespace
}  // namespace iceberg
