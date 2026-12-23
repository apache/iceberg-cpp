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
#include <filesystem>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <arrow/buffer.h>
#include <arrow/filesystem/localfs.h>
#include <arrow/io/interfaces.h>
#include <arrow/result.h>
#include <arrow/status.h>
#include <gtest/gtest.h>

#include "iceberg/arrow/arrow_io_internal.h"
#include "iceberg/arrow/arrow_register.h"
#include "iceberg/content_cache_internal.h"
#include "iceberg/file_io.h"
#include "iceberg/file_io_registry.h"
#include "iceberg/resolving_file_io.h"
#include "iceberg/table.h"
#include "iceberg/table_metadata.h"
#include "iceberg/test/matchers.h"
#include "iceberg/test/mock_catalog.h"
#include "iceberg/test/mock_io.h"
#include "iceberg/test/std_io.h"
#include "iceberg/test/temp_file_test_base.h"

namespace iceberg {

namespace {

Result<std::shared_ptr<internal::ContentCache>> MakeManifestCache(
    std::shared_ptr<FileIO> io,
    std::optional<int64_t> max_content_length = std::nullopt) {
  internal::ContentCacheProperties properties;
  properties.Set(internal::ContentCacheProperties::kEnabled, true);
  if (max_content_length) {
    properties.Set(internal::ContentCacheProperties::kMaxContentLength,
                   *max_content_length);
  }
  return internal::ContentCache::Make(std::move(io), properties);
}

std::string ForeignSchemeUri(std::string local_path) {
  std::ranges::replace(local_path, '\\', '/');
  return "x-store://" + local_path;
}

struct CloseState {
  bool closed = false;
};

class TrackingLocalFileSystem : public ::arrow::fs::LocalFileSystem {
 public:
  using ::arrow::fs::LocalFileSystem::OpenInputFile;

  ::arrow::Result<std::shared_ptr<::arrow::io::RandomAccessFile>> OpenInputFile(
      const ::arrow::fs::FileInfo& info) override {
    ARROW_ASSIGN_OR_RAISE(auto input,
                          ::arrow::fs::LocalFileSystem::OpenInputFile(info.path()));
    opened_inputs.emplace_back(input);
    return input;
  }

  // Strong references keep every opened file alive, so tests can tell an explicit
  // Close() apart from the file simply going out of scope.
  std::vector<std::shared_ptr<::arrow::io::RandomAccessFile>> opened_inputs;
};

class StatFailureFileSystem : public TrackingLocalFileSystem {
 public:
  explicit StatFailureFileSystem(bool fail_stat) : fail_stat_(fail_stat) {}
  using TrackingLocalFileSystem::GetFileInfo;
  ::arrow::Result<::arrow::fs::FileInfo> GetFileInfo(const std::string& path) override {
    if (fail_stat_) {
      return ::arrow::Status::IOError("stat failed");
    }
    return ::arrow::fs::FileInfo(path, ::arrow::fs::FileType::Unknown);
  }

 private:
  bool fail_stat_;
};

class SizeFailureArrowFile : public ::arrow::io::RandomAccessFile {
 public:
  explicit SizeFailureArrowFile(bool fail_close) : fail_close_(fail_close) {}
  ::arrow::Result<int64_t> GetSize() override {
    return ::arrow::Status::IOError("size failed");
  }
  ::arrow::Status Close() override {
    ++close_calls;
    closed_ = true;
    return fail_close_ ? ::arrow::Status::IOError("close failed") : ::arrow::Status::OK();
  }
  bool closed() const override { return closed_; }
  ::arrow::Result<int64_t> Tell() const override { return 0; }
  ::arrow::Status Seek(int64_t) override { return ::arrow::Status::OK(); }
  ::arrow::Result<int64_t> Read(int64_t, void*) override { return 0; }
  ::arrow::Result<std::shared_ptr<::arrow::Buffer>> Read(int64_t) override {
    return ::arrow::Buffer::FromString("");
  }
  int close_calls = 0;

 private:
  bool fail_close_;
  bool closed_ = false;
};

class SizeFailureFileSystem : public ::arrow::fs::LocalFileSystem {
 public:
  using ::arrow::fs::LocalFileSystem::OpenInputFile;
  explicit SizeFailureFileSystem(bool fail_close)
      : input(std::make_shared<SizeFailureArrowFile>(fail_close)) {}
  using ::arrow::fs::LocalFileSystem::GetFileInfo;
  ::arrow::Result<::arrow::fs::FileInfo> GetFileInfo(const std::string& path) override {
    return ::arrow::fs::FileInfo(path, ::arrow::fs::FileType::File);
  }
  ::arrow::Result<std::shared_ptr<::arrow::io::RandomAccessFile>> OpenInputFile(
      const ::arrow::fs::FileInfo&) override {
    return input;
  }
  std::shared_ptr<SizeFailureArrowFile> input;
};

TEST(ArrowFileIOTest, SizeClosesTemporaryInputOnFailure) {
  for (bool fail_close : {false, true}) {
    SCOPED_TRACE(fail_close);
    auto fs = std::make_shared<SizeFailureFileSystem>(fail_close);
    auto io = std::make_shared<arrow::ArrowFileSystemFileIO>(fs);
    ICEBERG_UNWRAP_OR_FAIL(auto input, io->NewInputFile("manifest.avro"));
    auto result = input->Size();
    EXPECT_THAT(result, HasErrorMessage("size failed"));
    if (fail_close) EXPECT_THAT(result, HasErrorMessage("close failed"));
    EXPECT_TRUE(fs->input->closed());
    EXPECT_EQ(fs->input->close_calls, 1);
  }
}

class ReadFailureInputStream : public SeekableInputStream {
 public:
  explicit ReadFailureInputStream(std::shared_ptr<CloseState> state)
      : state_(std::move(state)) {}

  Result<int64_t> Position() const override { return 0; }

  Status Seek(int64_t /*position*/) override { return {}; }

  Result<int64_t> Read(std::span<std::byte> /*out*/) override { return 0; }

  Status ReadFully(int64_t /*position*/, std::span<std::byte> /*out*/) override {
    return IOError("read failed");
  }

  Status Close() override {
    state_->closed = true;
    return IOError("close failed");
  }

 private:
  std::shared_ptr<CloseState> state_;
};

class ReadFailureInputFile : public InputFile {
 public:
  explicit ReadFailureInputFile(std::shared_ptr<CloseState> state)
      : state_(std::move(state)) {}

  std::string_view location() const override { return "read-failure"; }

  Result<int64_t> Size() const override { return 4; }

  Result<std::unique_ptr<SeekableInputStream>> Open() override {
    return std::make_unique<ReadFailureInputStream>(state_);
  }

 private:
  std::shared_ptr<CloseState> state_;
};

class ReadFailureFileIO : public FileIO {
 public:
  explicit ReadFailureFileIO(std::shared_ptr<CloseState> state)
      : state_(std::move(state)) {}

  Result<std::unique_ptr<InputFile>> NewInputFile(
      std::string /*file_location*/) override {
    return std::make_unique<ReadFailureInputFile>(state_);
  }

 private:
  std::shared_ptr<CloseState> state_;
};

class WriteFailureOutputStream : public PositionOutputStream {
 public:
  explicit WriteFailureOutputStream(std::shared_ptr<CloseState> state)
      : state_(std::move(state)) {}

  Result<int64_t> Position() const override { return 0; }

  Status Write(std::span<const std::byte> /*data*/) override {
    return IOError("write failed");
  }

  Status Flush() override { return {}; }

  Status Close() override {
    state_->closed = true;
    return IOError("close failed");
  }

 private:
  std::shared_ptr<CloseState> state_;
};

class WriteFailureOutputFile : public OutputFile {
 public:
  explicit WriteFailureOutputFile(std::shared_ptr<CloseState> state)
      : state_(std::move(state)) {}

  std::string_view location() const override { return "write-failure"; }

  Result<std::unique_ptr<PositionOutputStream>> Create() override {
    return std::make_unique<WriteFailureOutputStream>(state_);
  }

  Result<std::unique_ptr<PositionOutputStream>> CreateOrOverwrite() override {
    return std::make_unique<WriteFailureOutputStream>(state_);
  }

 private:
  std::shared_ptr<CloseState> state_;
};

class WriteFailureFileIO : public test::StdFileIO {
 public:
  explicit WriteFailureFileIO(std::shared_ptr<CloseState> state)
      : state_(std::move(state)) {}

  Result<std::unique_ptr<OutputFile>> NewOutputFile(
      std::string /*file_location*/) override {
    return std::make_unique<WriteFailureOutputFile>(state_);
  }

 private:
  std::shared_ptr<CloseState> state_;
};

struct PermissiveReadState {
  std::string data;
  bool closed = false;
  int64_t position = 0;
};

class PermissiveInputStream : public SeekableInputStream {
 public:
  explicit PermissiveInputStream(std::shared_ptr<PermissiveReadState> state)
      : state_(std::move(state)) {}

  Result<int64_t> Position() const override { return state_->position; }

  Status Seek(int64_t position) override {
    if (position < 0) {
      return InvalidArgument("Cannot seek to negative position {}", position);
    }
    state_->position = position;
    return {};
  }

  Result<int64_t> Read(std::span<std::byte> out) override {
    auto position = static_cast<size_t>(state_->position);
    if (position >= state_->data.size()) {
      return 0;
    }
    auto bytes_to_read = std::min(out.size(), state_->data.size() - position);
    std::copy_n(reinterpret_cast<const std::byte*>(state_->data.data() + position),
                bytes_to_read, out.data());
    state_->position += static_cast<int64_t>(bytes_to_read);
    return static_cast<int64_t>(bytes_to_read);
  }

  Status ReadFully(int64_t position, std::span<std::byte> out) override {
    if (position < 0) {
      return InvalidArgument("Cannot read from negative position {}", position);
    }
    auto offset = static_cast<size_t>(position);
    if (offset > state_->data.size() || out.size() > state_->data.size() - offset) {
      return IOError("Unexpected EOF");
    }
    std::copy_n(reinterpret_cast<const std::byte*>(state_->data.data() + offset),
                out.size(), out.data());
    return {};
  }

  Status Close() override {
    state_->closed = true;
    return {};
  }

 private:
  std::shared_ptr<PermissiveReadState> state_;
};

class PermissiveInputFile : public InputFile {
 public:
  explicit PermissiveInputFile(std::shared_ptr<PermissiveReadState> state)
      : state_(std::move(state)) {}

  std::string_view location() const override { return "permissive-input"; }

  Result<int64_t> Size() const override {
    return static_cast<int64_t>(state_->data.size());
  }

  Result<std::unique_ptr<SeekableInputStream>> Open() override {
    return std::make_unique<PermissiveInputStream>(state_);
  }

 private:
  std::shared_ptr<PermissiveReadState> state_;
};

class PermissiveInputFileIO : public FileIO {
 public:
  explicit PermissiveInputFileIO(std::shared_ptr<PermissiveReadState> state)
      : state_(std::move(state)) {}

  Result<std::unique_ptr<InputFile>> NewInputFile(
      std::string /*file_location*/) override {
    return std::make_unique<PermissiveInputFile>(state_);
  }

 private:
  std::shared_ptr<PermissiveReadState> state_;
};

struct PermissiveWriteState {
  std::string data;
  bool closed = false;
};

class PermissiveOutputStream : public PositionOutputStream {
 public:
  explicit PermissiveOutputStream(std::shared_ptr<PermissiveWriteState> state)
      : state_(std::move(state)) {}

  Result<int64_t> Position() const override {
    return static_cast<int64_t>(state_->data.size());
  }

  Status Write(std::span<const std::byte> data) override {
    state_->data.append(reinterpret_cast<const char*>(data.data()), data.size());
    return {};
  }

  Status Flush() override { return {}; }

  Status Close() override {
    state_->closed = true;
    return {};
  }

 private:
  std::shared_ptr<PermissiveWriteState> state_;
};

class PermissiveOutputFile : public OutputFile {
 public:
  explicit PermissiveOutputFile(std::shared_ptr<PermissiveWriteState> state)
      : state_(std::move(state)) {}

  std::string_view location() const override { return "permissive-output"; }

  Result<std::unique_ptr<PositionOutputStream>> Create() override {
    return std::make_unique<PermissiveOutputStream>(state_);
  }

  Result<std::unique_ptr<PositionOutputStream>> CreateOrOverwrite() override {
    return std::make_unique<PermissiveOutputStream>(state_);
  }

 private:
  std::shared_ptr<PermissiveWriteState> state_;
};

class PermissiveOutputFileIO : public FileIO {
 public:
  explicit PermissiveOutputFileIO(std::shared_ptr<PermissiveWriteState> state)
      : state_(std::move(state)) {}

  Result<std::unique_ptr<OutputFile>> NewOutputFile(
      std::string /*file_location*/) override {
    return std::make_unique<PermissiveOutputFile>(state_);
  }

 private:
  std::shared_ptr<PermissiveWriteState> state_;
};

}  // namespace

TEST(ArrowRegisterTest, RegistersBuiltInFileIOs) {
  arrow::RegisterAll();

  ResolvingFileIO io({});
  EXPECT_THAT(io.NewInputFile("/tmp/file"), IsOk());
  EXPECT_THAT(io.NewInputFile("file:///tmp/file"), IsOk());

#if ICEBERG_S3_ENABLED
  for (std::string_view scheme : {"s3", "s3a", "s3n", "oss"}) {
    EXPECT_THAT(FileIORegistry::Resolve(scheme),
                HasValue(::testing::Eq(FileIORegistry::kArrowS3FileIO)));
  }
#else
  EXPECT_THAT(FileIORegistry::Resolve("s3"), IsError(ErrorKind::kNotSupported));
#endif
}

class LocalFileIOTest : public TempFileTestBase {
 protected:
  void SetUp() override {
    TempFileTestBase::SetUp();
    file_io_ = std::make_shared<iceberg::arrow::ArrowFileSystemFileIO>(
        std::make_shared<::arrow::fs::LocalFileSystem>());
    temp_filepath_ = CreateNewTempFilePath();
  }

  std::shared_ptr<iceberg::FileIO> file_io_;
  std::string temp_filepath_;
};

TEST_F(LocalFileIOTest, ReadWriteFile) {
  auto read_res = file_io_->ReadFile(temp_filepath_, std::nullopt);
  EXPECT_THAT(read_res, IsError(ErrorKind::kIOError));
  EXPECT_THAT(read_res, HasErrorMessage("File does not exist"));

  auto write_res = file_io_->WriteFile(temp_filepath_, "hello world");
  EXPECT_THAT(write_res, IsOk());

  read_res = file_io_->ReadFile(temp_filepath_, std::nullopt);
  EXPECT_THAT(read_res, IsOk());
  EXPECT_THAT(read_res, HasValue(::testing::Eq("hello world")));
}

TEST_F(LocalFileIOTest, SizeUsesFileInfoWithoutOpeningStream) {
  auto fs = std::make_shared<TrackingLocalFileSystem>();
  auto file_io = std::make_shared<arrow::ArrowFileSystemFileIO>(fs);
  ASSERT_THAT(file_io->WriteFile(temp_filepath_, "hello"), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto input_file, file_io->NewInputFile(temp_filepath_));

  EXPECT_THAT(input_file->Size(), HasValue(::testing::Eq(5)));
  EXPECT_TRUE(fs->opened_inputs.empty());
  EXPECT_THAT(input_file->Size(), HasValue(::testing::Eq(5)));
  EXPECT_TRUE(fs->opened_inputs.empty());
  ICEBERG_UNWRAP_OR_FAIL(auto stream, input_file->Open());
  ASSERT_EQ(fs->opened_inputs.size(), 1);
  EXPECT_FALSE(fs->opened_inputs.back()->closed());
  std::array<std::byte, 5> data;
  ASSERT_THAT(stream->ReadFully(0, data), IsOk());
  EXPECT_EQ(std::string(reinterpret_cast<const char*>(data.data()), data.size()),
            "hello");
  ASSERT_THAT(stream->Close(), IsOk());
  EXPECT_TRUE(fs->opened_inputs.back()->closed());
}

TEST_F(LocalFileIOTest, UnhintedHandleObservesAnOverwrite) {
  ASSERT_THAT(file_io_->WriteFile(temp_filepath_, "9"), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(auto input, file_io_->NewInputFile(temp_filepath_));
  ASSERT_THAT(input->Size(), HasValue(::testing::Eq(1)));

  ASSERT_THAT(file_io_->WriteFile(temp_filepath_, "10"), IsOk());
  EXPECT_THAT(input->Size(), HasValue(::testing::Eq(2)));
  ICEBERG_UNWRAP_OR_FAIL(auto stream, input->Open());
  std::string data(2, ' ');
  ASSERT_THAT(stream->ReadFully(0, std::as_writable_bytes(std::span(data))), IsOk());
  EXPECT_EQ(data, "10");
  EXPECT_THAT(stream->Close(), IsOk());
}

TEST_F(LocalFileIOTest, SizeFallsBackWhenStatFailsOrTypeIsUnknown) {
  ASSERT_THAT(file_io_->WriteFile(temp_filepath_, "hello"), IsOk());
  for (bool fail_stat : {false, true}) {
    SCOPED_TRACE(fail_stat);
    auto fs = std::make_shared<StatFailureFileSystem>(fail_stat);
    auto io = std::make_shared<arrow::ArrowFileSystemFileIO>(fs);
    ICEBERG_UNWRAP_OR_FAIL(auto input, io->NewInputFile(temp_filepath_));
    EXPECT_THAT(input->Size(), HasValue(::testing::Eq(5)));
    ASSERT_EQ(fs->opened_inputs.size(), 1);
    EXPECT_TRUE(fs->opened_inputs.back()->closed());
    ICEBERG_UNWRAP_OR_FAIL(auto stream, input->Open());
    std::array<std::byte, 5> data;
    ASSERT_THAT(stream->ReadFully(0, data), IsOk());
    EXPECT_EQ(std::string(reinterpret_cast<const char*>(data.data()), data.size()),
              "hello");
    EXPECT_THAT(stream->Close(), IsOk());
  }
}

TEST_F(LocalFileIOTest, RegistryLocalFileIOPreservesCacheProperties) {
  arrow::RegisterAll();
  FileIORegistry::Properties properties{
      {internal::ContentCacheProperties::kEnabled.key(), "true"},
      {internal::ContentCacheProperties::kMaxTotalBytes.key(), "32"}};
  ICEBERG_UNWRAP_OR_FAIL(
      auto loaded, FileIORegistry::Load(FileIORegistry::kArrowLocalFileIO, properties));
  auto io = std::shared_ptr<FileIO>(std::move(loaded));
  EXPECT_EQ(io->properties(), properties);
  ASSERT_THAT(io->WriteFile(temp_filepath_, "manifest"), IsOk());
  ICEBERG_UNWRAP_OR_FAIL(
      auto table,
      Table::Make({.ns = {}, .name = "test"}, std::make_shared<TableMetadata>(),
                  "metadata.json", io, std::make_shared<MockCatalog>()));
  auto manifest_io = internal::ManifestIO(*table);
  ASSERT_NE(manifest_io, io);
  ASSERT_THAT(manifest_io->ReadFile(temp_filepath_, std::nullopt),
              HasValue(::testing::Eq("manifest")));
  ASSERT_THAT(io->DeleteFile(temp_filepath_), IsOk());
  EXPECT_THAT(manifest_io->ReadFile(temp_filepath_, std::nullopt),
              HasValue(::testing::Eq("manifest")));
}

TEST_F(LocalFileIOTest, CachedInputCreationUsesFileInfoWithoutOpeningStream) {
  auto fs = std::make_shared<TrackingLocalFileSystem>();
  auto file_io = std::make_shared<FileIOWithProperties<arrow::ArrowFileSystemFileIO>>(fs);
  file_io->config = {{internal::ContentCacheProperties::kEnabled.key(), "true"}};
  ASSERT_THAT(file_io->WriteFile(temp_filepath_, "hello"), IsOk());
  auto metadata = std::make_shared<TableMetadata>();
  ICEBERG_UNWRAP_OR_FAIL(
      auto table, Table::Make({.ns = {}, .name = "test"}, std::move(metadata),
                              "metadata.json", file_io, std::make_shared<MockCatalog>()));

  ICEBERG_UNWRAP_OR_FAIL(auto input_file,
                         internal::ManifestIO(*table)->NewInputFile(temp_filepath_));
  EXPECT_TRUE(fs->opened_inputs.empty());
  // Opening loads the content into the cache and closes the underlying file.
  ICEBERG_UNWRAP_OR_FAIL(auto stream, input_file->Open());
  ASSERT_EQ(fs->opened_inputs.size(), 1);
  EXPECT_TRUE(fs->opened_inputs.back()->closed());
  ASSERT_THAT(stream->Close(), IsOk());
}

TEST_F(LocalFileIOTest, DeleteFile) {
  auto write_res = file_io_->WriteFile(temp_filepath_, "hello world");
  EXPECT_THAT(write_res, IsOk());

  auto del_res = file_io_->DeleteFile(temp_filepath_);
  EXPECT_THAT(del_res, IsOk());

  del_res = file_io_->DeleteFile(temp_filepath_);
  EXPECT_THAT(del_res, IsError(ErrorKind::kIOError));
  EXPECT_THAT(del_res, HasErrorMessage("Cannot delete file"));
}

TEST(ArrowFileIOTest, BatchDeleteThroughAliasPreservesCachedReadsUntilClear) {
  const std::string canonical = "s3://manifest.avro";
  const std::string alias = "s3a://manifest.avro";
  const std::string other = "s3://other.avro";
  std::shared_ptr<FileIO> storage = arrow::ArrowFileSystemFileIO::MakeMockFileIO();
  ICEBERG_UNWRAP_OR_FAIL(auto cache, MakeManifestCache(storage));
  auto adapter = cache->Wrap();
  ASSERT_THAT(storage->WriteFile(canonical, "old"), IsOk());
  ASSERT_THAT(storage->WriteFile(other, "keep"), IsOk());
  ASSERT_THAT(adapter->ReadFile(other, std::nullopt), HasValue(::testing::Eq("keep")));
  ASSERT_THAT(adapter->ReadFile(canonical, std::nullopt), HasValue(::testing::Eq("old")));
  ASSERT_THAT(adapter->ReadFile(alias, std::nullopt), HasValue(::testing::Eq("old")));
  ASSERT_THAT(storage->DeleteFiles({alias, other}), IsOk());
  EXPECT_THAT(adapter->ReadFile(canonical, std::nullopt), HasValue(::testing::Eq("old")));
  EXPECT_THAT(adapter->ReadFile(alias, std::nullopt), HasValue(::testing::Eq("old")));
  EXPECT_THAT(adapter->ReadFile(other, std::nullopt), HasValue(::testing::Eq("keep")));
  cache->Clear();
  EXPECT_THAT(adapter->ReadFile(canonical, std::nullopt), IsError(ErrorKind::kIOError));
  EXPECT_THAT(adapter->ReadFile(alias, std::nullopt), IsError(ErrorKind::kIOError));
  EXPECT_THAT(adapter->ReadFile(other, std::nullopt), IsError(ErrorKind::kIOError));
}

TEST_F(LocalFileIOTest, HintedStreamEndsAtReportedSizeAcrossCacheLimits) {
  ASSERT_THAT(file_io_->WriteFile(temp_filepath_, "1234"), IsOk());
  for (size_t limit : {8, 2}) {
    SCOPED_TRACE(limit);
    ICEBERG_UNWRAP_OR_FAIL(auto cache, MakeManifestCache(file_io_, limit));
    ICEBERG_UNWRAP_OR_FAIL(auto file, cache->Wrap()->NewInputFile(temp_filepath_, 4));
    ASSERT_THAT(file->Size(), HasValue(::testing::Eq(4)));
    ICEBERG_UNWRAP_OR_FAIL(auto stream, file->Open());
    std::string bytes(8, '_');
    auto buffer = std::as_writable_bytes(std::span(bytes));
    EXPECT_THAT(stream->Read(buffer), HasValue(::testing::Eq(4)));
    EXPECT_EQ(bytes, "1234____");
    EXPECT_THAT(stream->Read(buffer), HasValue(::testing::Eq(0)));
    EXPECT_THAT(stream->Close(), IsOk());
    EXPECT_EQ(static_cast<bool>(cache->Find(temp_filepath_)), limit >= 4);
  }
}

TEST_F(LocalFileIOTest, HintedFileCanReopenAfterAnUnrelatedWrite) {
  ASSERT_THAT(file_io_->WriteFile(temp_filepath_, "1234"), IsOk());
  for (size_t limit : {8, 2}) {
    SCOPED_TRACE(limit);
    const auto other_path = CreateNewTempFilePath();
    ICEBERG_UNWRAP_OR_FAIL(auto cache, MakeManifestCache(file_io_, limit));
    auto adapter = cache->Wrap();
    ICEBERG_UNWRAP_OR_FAIL(auto file, adapter->NewInputFile(temp_filepath_, 4));
    ICEBERG_UNWRAP_OR_FAIL(auto first, file->Open());
    std::string bytes(8, '_');
    auto buffer = std::as_writable_bytes(std::span(bytes));
    ASSERT_THAT(first->Read(buffer), HasValue(::testing::Eq(4)));
    ASSERT_EQ(bytes, "1234____");
    ASSERT_THAT(first->Close(), IsOk());

    ASSERT_THAT(adapter->WriteFile(other_path, "unrelated"), IsOk());
    ICEBERG_UNWRAP_OR_FAIL(auto second, file->Open());
    bytes.assign(8, '_');
    EXPECT_THAT(second->Read(std::as_writable_bytes(std::span(bytes))),
                HasValue(::testing::Eq(4)));
    EXPECT_EQ(bytes, "1234____");
    EXPECT_THAT(second->Close(), IsOk());
    EXPECT_EQ(static_cast<bool>(cache->Find(temp_filepath_)), limit >= 4);
  }
}

TEST_F(LocalFileIOTest, DeletingThroughStorageAliasPreservesCache) {
  ICEBERG_UNWRAP_OR_FAIL(auto cache, MakeManifestCache(file_io_));
  auto reader = cache->Wrap();
  const std::filesystem::path path(temp_filepath_);
  const auto alias = (path.parent_path() / "." / path.filename()).string();
  ASSERT_THAT(file_io_->WriteFile(temp_filepath_, "manifest"), IsOk());
  ASSERT_THAT(reader->ReadFile(temp_filepath_, std::nullopt),
              HasValue(::testing::Eq("manifest")));
  ASSERT_THAT(file_io_->DeleteFile(alias), IsOk());
  EXPECT_THAT(file_io_->ReadFile(temp_filepath_, std::nullopt),
              IsError(ErrorKind::kIOError));
  EXPECT_THAT(reader->ReadFile(temp_filepath_, std::nullopt),
              HasValue(::testing::Eq("manifest")));
}

TEST_F(LocalFileIOTest, DeleteFiles) {
  auto first_path = CreateNewTempFilePath();
  auto second_path = CreateNewTempFilePath();
  ASSERT_THAT(file_io_->WriteFile(first_path, "hello"), IsOk());
  ASSERT_THAT(file_io_->WriteFile(second_path, "world"), IsOk());

  std::vector<std::string> paths = {first_path, second_path};
  EXPECT_THAT(file_io_->DeleteFiles(paths), IsOk());

  EXPECT_THAT(file_io_->ReadFile(first_path, std::nullopt), IsError(ErrorKind::kIOError));
  EXPECT_THAT(file_io_->ReadFile(second_path, std::nullopt),
              IsError(ErrorKind::kIOError));
}

void VerifyReadFullyReadsFromAbsolutePosition(const std::shared_ptr<FileIO>& file_io,
                                              const std::string& path) {
  ASSERT_THAT(file_io->WriteFile(path, "abcdef"), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto input_file, file_io->NewInputFile(path));
  ICEBERG_UNWRAP_OR_FAIL(auto stream, input_file->Open());
  ASSERT_THAT(stream->Seek(5), IsOk());

  std::array<std::byte, 2> buffer;
  ASSERT_THAT(stream->ReadFully(1, buffer), IsOk());

  std::string data(reinterpret_cast<const char*>(buffer.data()), buffer.size());
  EXPECT_EQ(data, "bc");

  ASSERT_THAT(stream->Seek(5), IsOk());
  std::array<std::byte, 1> next;
  ICEBERG_UNWRAP_OR_FAIL(auto bytes_read, stream->Read(next));
  ASSERT_EQ(bytes_read, 1);
  EXPECT_EQ(next[0], std::byte{'f'});
}

TEST_F(LocalFileIOTest, ReadFullyReadsFromAbsolutePosition) {
  ASSERT_NO_FATAL_FAILURE(
      VerifyReadFullyReadsFromAbsolutePosition(file_io_, temp_filepath_));
}

TEST_F(LocalFileIOTest, StdReadFullyReadsFromAbsolutePosition) {
  auto file_io = std::make_shared<test::StdFileIO>();
  ASSERT_NO_FATAL_FAILURE(
      VerifyReadFullyReadsFromAbsolutePosition(file_io, temp_filepath_));
}

TEST_F(LocalFileIOTest, StdReadKeepsPositionAvailableAtEof) {
  auto file_io = std::make_shared<test::StdFileIO>();
  ASSERT_THAT(file_io->WriteFile(temp_filepath_, "abc"), IsOk());

  ICEBERG_UNWRAP_OR_FAIL(auto input_file, file_io->NewInputFile(temp_filepath_));
  ICEBERG_UNWRAP_OR_FAIL(auto stream, input_file->Open());

  std::array<std::byte, 8> buffer;
  ICEBERG_UNWRAP_OR_FAIL(auto bytes_read, stream->Read(buffer));
  EXPECT_EQ(bytes_read, 3);
  EXPECT_THAT(stream->Position(), HasValue(::testing::Eq(3)));

  ICEBERG_UNWRAP_OR_FAIL(bytes_read, stream->Read(buffer));
  EXPECT_EQ(bytes_read, 0);
  EXPECT_THAT(stream->Position(), HasValue(::testing::Eq(3)));
}

TEST(ArrowFileIOTest, OutputStoredLengthAfterClose) {
  auto file_io = arrow::ArrowFileSystemFileIO::MakeMockFileIO();
  ICEBERG_UNWRAP_OR_FAIL(auto output_file, file_io->NewOutputFile("output"));
  ICEBERG_UNWRAP_OR_FAIL(auto output, output_file->Create());

  std::array<std::byte, 3> data = {std::byte{'a'}, std::byte{'b'}, std::byte{'c'}};
  ASSERT_THAT(output->Write(data), IsOk());
  ASSERT_THAT(output->Close(), IsOk());

  auto position = output->Position();
  ASSERT_FALSE(position.has_value());
  EXPECT_THAT(position.error().message, ::testing::HasSubstr("closed"));
  EXPECT_THAT(output->StoredLength(), HasValue(::testing::Eq(3)));
}

TEST_F(LocalFileIOTest, ResolvesForeignSchemeToUnderlyingPath) {
  ASSERT_THAT(file_io_->WriteFile(temp_filepath_, "hello world"), IsOk());

  auto read_res = file_io_->ReadFile(ForeignSchemeUri(temp_filepath_), std::nullopt);
  EXPECT_THAT(read_res, IsOk());
  EXPECT_THAT(read_res, HasValue(::testing::Eq("hello world")));

  auto with_query = file_io_->ReadFile(ForeignSchemeUri(temp_filepath_) + "?versionId=42",
                                       std::nullopt);
  EXPECT_THAT(with_query, IsOk());
  EXPECT_THAT(with_query, HasValue(::testing::Eq("hello world")));
}

TEST_F(LocalFileIOTest, PropagatesNonSchemeMismatchUriError) {
  auto read_res = file_io_->ReadFile("file:///tmp/%ZZ", std::nullopt);
  EXPECT_THAT(read_res, IsError(ErrorKind::kUnknownError));
  EXPECT_THAT(read_res, HasErrorMessage("Cannot parse URI"));
}

TEST_F(LocalFileIOTest, FallbackDecodesPercentEncodingInKey) {
  std::string decoded_path = temp_filepath_ + " x";
  ASSERT_THAT(file_io_->WriteFile(decoded_path, "raw"), IsOk());

  auto read_res =
      file_io_->ReadFile(ForeignSchemeUri(temp_filepath_ + "%20x"), std::nullopt);
  EXPECT_THAT(read_res, IsOk());
  EXPECT_THAT(read_res, HasValue(::testing::Eq("raw")));
}

TEST(FileIOAdapterTest, InputAdapterRejectsReadsAfterClose) {
  auto state = std::make_shared<PermissiveReadState>();
  state->data = "abc";
  auto file_io = std::make_shared<PermissiveInputFileIO>(state);

  ICEBERG_UNWRAP_OR_FAIL(auto input, arrow::OpenArrowInputStream(file_io, "input"));
  ASSERT_TRUE(input->Close().ok());
  ASSERT_TRUE(input->Close().ok());
  ASSERT_TRUE(state->closed);

  std::array<std::byte, 1> out;
  auto result = input->Read(static_cast<int64_t>(out.size()), out.data());
  auto read_at_result = input->ReadAt(0, static_cast<int64_t>(out.size()), out.data());

  EXPECT_FALSE(result.ok());
  EXPECT_THAT(result.status().ToString(), ::testing::HasSubstr("closed"));
  EXPECT_FALSE(read_at_result.ok());
  EXPECT_THAT(read_at_result.status().ToString(), ::testing::HasSubstr("closed"));
  EXPECT_EQ(state->position, 0);
}

TEST(FileIOAdapterTest, InputAdapterRejectsReadAtBeyondKnownSize) {
  auto state = std::make_shared<PermissiveReadState>();
  state->data = "abc";
  auto file_io = std::make_shared<PermissiveInputFileIO>(state);

  ICEBERG_UNWRAP_OR_FAIL(auto input, arrow::OpenArrowInputStream(file_io, "input"));

  std::array<std::byte, 1> out;
  auto read_at_end = input->ReadAt(3, static_cast<int64_t>(out.size()), out.data());
  auto read_past_end = input->ReadAt(4, static_cast<int64_t>(out.size()), out.data());

  ASSERT_TRUE(read_at_end.ok());
  EXPECT_EQ(read_at_end.ValueOrDie(), 0);
  EXPECT_FALSE(read_past_end.ok());
  EXPECT_THAT(read_past_end.status().ToString(), ::testing::HasSubstr("out of bounds"));
}

TEST(FileIOAdapterTest, InputAdapterUsesInputFileSizeWithLengthHint) {
  auto state = std::make_shared<PermissiveReadState>();
  state->data = "abc";
  auto file_io = std::make_shared<PermissiveInputFileIO>(state);

  ICEBERG_UNWRAP_OR_FAIL(auto input, arrow::OpenArrowInputStream(file_io, "input", 99));
  auto size = input->GetSize();

  ASSERT_TRUE(size.ok()) << size.status().ToString();
  EXPECT_EQ(size.ValueOrDie(), 3);
}

TEST(FileIOAdapterTest, OutputAdapterRejectsWritesAfterClose) {
  auto state = std::make_shared<PermissiveWriteState>();
  auto file_io = std::make_shared<PermissiveOutputFileIO>(state);

  ICEBERG_UNWRAP_OR_FAIL(auto output, arrow::OpenArrowOutputStream(file_io, "output"));
  ASSERT_TRUE(output->Close().ok());
  ASSERT_TRUE(output->Close().ok());
  ASSERT_TRUE(state->closed);

  auto status = output->Write("x", 1);
  auto flush_status = output->Flush();

  EXPECT_FALSE(status.ok());
  EXPECT_THAT(status.ToString(), ::testing::HasSubstr("closed"));
  EXPECT_FALSE(flush_status.ok());
  EXPECT_THAT(flush_status.ToString(), ::testing::HasSubstr("closed"));
  EXPECT_TRUE(state->data.empty());
}

TEST(FileIOTest, ReadFileReturnsReadErrorWithCloseContext) {
  for (bool wrap : {false, true}) {
    SCOPED_TRACE(wrap);
    auto state = std::make_shared<CloseState>();
    std::shared_ptr<FileIO> file_io = std::make_shared<ReadFailureFileIO>(state);
    if (wrap) {
      ICEBERG_UNWRAP_OR_FAIL(auto cache, MakeManifestCache(file_io));
      file_io = cache->Wrap();
    }

    auto result = file_io->ReadFile("read-failure", std::nullopt);

    EXPECT_TRUE(state->closed);
    EXPECT_THAT(result, IsError(ErrorKind::kIOError));
    EXPECT_THAT(result, HasErrorMessage("read failed; close also failed: close failed"));
  }
}

TEST(FileIOTest, WriteFileReturnsWriteErrorWithCloseContext) {
  auto state = std::make_shared<CloseState>();
  WriteFailureFileIO file_io(state);

  auto result = file_io.WriteFile("write-failure", "data");

  EXPECT_TRUE(state->closed);
  EXPECT_THAT(result, IsError(ErrorKind::kIOError));
  EXPECT_THAT(result, HasErrorMessage("write failed"));
  EXPECT_THAT(result, HasErrorMessage("close failed"));
}

TEST_F(LocalFileIOTest, FailedWriterAllowsUnrelatedCacheFills) {
  ASSERT_THAT(file_io_->WriteFile(temp_filepath_, "manifest"), IsOk());
  for (bool fail_close : {false, true}) {
    SCOPED_TRACE(fail_close ? "close failure" : "write failure");
    auto state = std::make_shared<CloseState>();
    auto storage = std::make_shared<WriteFailureFileIO>(state);
    ICEBERG_UNWRAP_OR_FAIL(auto cache, MakeManifestCache(storage));
    auto adapter = cache->Wrap();
    ICEBERG_UNWRAP_OR_FAIL(auto output, adapter->NewOutputFile("write-failure"));
    ICEBERG_UNWRAP_OR_FAIL(auto writer, output->Create());
    if (fail_close) {
      ASSERT_THAT(writer->Close(), IsError(ErrorKind::kIOError));
      EXPECT_TRUE(state->closed);
    } else {
      ASSERT_THAT(writer->Write(std::as_bytes(std::span("data", 4))),
                  IsError(ErrorKind::kIOError));
    }
    ASSERT_THAT(adapter->ReadFile(temp_filepath_, std::nullopt),
                HasValue(::testing::Eq("manifest")));
    EXPECT_TRUE(cache->Find(temp_filepath_));
  }
}

}  // namespace iceberg
