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

#include "iceberg/util/stream.h"

#include <memory>
#include <optional>
#include <type_traits>
#include <utility>
#include <vector>

#include <gtest/gtest.h>

#include "iceberg/test/matchers.h"

namespace iceberg {
namespace {

class CopyOnly {
 public:
  explicit CopyOnly(int value) : value_(value) {}

  CopyOnly(const CopyOnly&) = default;
  CopyOnly& operator=(const CopyOnly&) = default;
  CopyOnly(CopyOnly&&) = delete;
  CopyOnly& operator=(CopyOnly&&) = delete;

  int value() const { return value_; }

 private:
  int value_;
};

static_assert(std::is_copy_constructible_v<CopyOnly>);
static_assert(!std::is_move_constructible_v<CopyOnly>);

// Exercises ToVector() with values that can be copied but not moved.
class CopyOnlyStream final : public Stream<CopyOnly> {
 private:
  Result<std::optional<CopyOnly>> NextImpl() override {
    if (next_ == 3) {
      return Result<std::optional<CopyOnly>>(std::in_place, std::nullopt);
    }
    return Result<std::optional<CopyOnly>>(std::in_place, std::in_place, next_++);
  }

  int next_ = 0;
};

// Produces values that can be moved but not copied.
class MoveOnlyStream final : public Stream<std::unique_ptr<int>> {
 public:
  int calls() const { return calls_; }

 private:
  Result<std::optional<std::unique_ptr<int>>> NextImpl() override {
    ++calls_;
    if (next_ == 3) {
      return Result<std::optional<std::unique_ptr<int>>>(std::in_place, std::nullopt);
    }
    return Result<std::optional<std::unique_ptr<int>>>(std::in_place, std::in_place,
                                                       std::make_unique<int>(next_++));
  }

  int next_ = 0;
  int calls_ = 0;
};

// Fails after producing two values.
class FailingStream final : public Stream<int> {
 public:
  int calls() const { return calls_; }

 private:
  Result<std::optional<int>> NextImpl() override {
    ++calls_;
    if (next_ < 2) {
      return Result<std::optional<int>>(std::in_place, std::in_place, next_++);
    }
    return Invalid("stream failed");
  }

  int next_ = 0;
  int calls_ = 0;
};

static_assert(std::is_move_constructible_v<CopyOnlyStream>);
static_assert(std::is_move_assignable_v<CopyOnlyStream>);
static_assert(std::is_move_constructible_v<MoveOnlyStream>);
static_assert(std::is_move_assignable_v<MoveOnlyStream>);

TEST(StreamTest, FromVectorPreservesOrderAndEndOfStream) {
  auto stream = Stream<int>::FromVector({3, 1, 2});
  ICEBERG_UNWRAP_OR_FAIL(auto first, stream->Next());
  ASSERT_TRUE(first.has_value());
  EXPECT_EQ(*first, 3);
  ICEBERG_UNWRAP_OR_FAIL(auto remaining, stream->ToVector());
  EXPECT_EQ(remaining, (std::vector<int>{1, 2}));
  for (int i = 0; i < 2; ++i) {
    ICEBERG_UNWRAP_OR_FAIL(auto end, stream->Next());
    EXPECT_FALSE(end.has_value());
  }
  auto empty = Stream<int>::FromVector({});
  ICEBERG_UNWRAP_OR_FAIL(auto end, empty->Next());
  EXPECT_FALSE(end.has_value());
}

TEST(StreamTest, FromVectorSupportsBooleans) {
  auto stream = Stream<bool>::FromVector({true, false, true});
  ICEBERG_UNWRAP_OR_FAIL(auto values, stream->ToVector());
  EXPECT_EQ(values, (std::vector<bool>{true, false, true}));
}

TEST(StreamTest, FromVectorSupportsMoveAndCopyOnlyValues) {
  std::vector<std::unique_ptr<int>> values;
  values.push_back(std::make_unique<int>(42));
  auto stream = Stream<std::unique_ptr<int>>::FromVector(std::move(values));
  ICEBERG_UNWRAP_OR_FAIL(auto result, stream->ToVector());
  ASSERT_EQ(result.size(), 1);
  EXPECT_EQ(*result.front(), 42);

  std::vector<CopyOnly> copy_values(1, CopyOnly(42));
  auto copy_stream = Stream<CopyOnly>::FromVector(std::move(copy_values));
  ICEBERG_UNWRAP_OR_FAIL(auto copied, copy_stream->ToVector());
  ASSERT_EQ(copied.size(), 1);
  EXPECT_EQ(copied.front().value(), 42);
}

TEST(StreamTest, SupportsIncompleteSharedPointerValue) {
  class IncompleteType;
  std::unique_ptr<Stream<std::shared_ptr<IncompleteType>>> stream;
  EXPECT_EQ(stream, nullptr);
}

TEST(StreamTest, ForEachVisitsRemainingValuesInOrder) {
  MoveOnlyStream stream;
  ICEBERG_UNWRAP_OR_FAIL(auto first, stream.Next());
  ASSERT_TRUE(first.has_value());
  EXPECT_EQ(**first, 0);

  std::vector<std::unique_ptr<int>> values;
  auto collect = [&](std::unique_ptr<int>& value) { values.push_back(std::move(value)); };
  ASSERT_THAT(stream.ForEach(collect), IsOk());
  ASSERT_THAT(stream.ForEach(collect), IsOk());
  ASSERT_EQ(values.size(), 2);
  EXPECT_EQ(*values[0], 1);
  EXPECT_EQ(*values[1], 2);
  EXPECT_EQ(stream.calls(), 4);
}

TEST(StreamTest, ForEachStopsOnCallbackErrorWithoutReadingAhead) {
  auto stream = Stream<int>::FromVector({1, 2, 3});
  std::vector<int> visited;
  auto status = stream->ForEach([&](int value) -> Status {
    visited.push_back(value);
    if (value == 2) {
      return InvalidArgument("callback failed");
    }
    return {};
  });
  EXPECT_THAT(status, IsError(ErrorKind::kInvalidArgument));
  EXPECT_THAT(status, HasErrorMessage("callback failed"));
  EXPECT_EQ(visited, (std::vector<int>{1, 2}));
  ICEBERG_UNWRAP_OR_FAIL(auto remaining, stream->ToVector());
  EXPECT_EQ(remaining, (std::vector<int>{3}));
}

TEST(StreamTest, ForEachPropagatesTerminalReadError) {
  FailingStream stream;
  std::vector<int> visited;
  auto visit = [&](int value) { visited.push_back(value); };
  for (int attempt = 0; attempt < 2; ++attempt) {
    auto status = stream.ForEach(visit);
    EXPECT_THAT(status, IsError(ErrorKind::kInvalid));
    EXPECT_THAT(status, HasErrorMessage("stream failed"));
  }
  EXPECT_EQ(visited, (std::vector<int>{0, 1}));
  EXPECT_EQ(stream.calls(), 3);
}

TEST(StreamTest, ToVectorSupportsCopyOnlyValues) {
  CopyOnlyStream stream;

  ICEBERG_UNWRAP_OR_FAIL(auto values, stream.ToVector());

  ASSERT_EQ(values.size(), 3);
  EXPECT_EQ(values[0].value(), 0);
  EXPECT_EQ(values[1].value(), 1);
  EXPECT_EQ(values[2].value(), 2);
}

TEST(StreamTest, ToVectorSupportsMoveOnlyValues) {
  MoveOnlyStream stream;

  ICEBERG_UNWRAP_OR_FAIL(auto values, stream.ToVector());

  ASSERT_EQ(values.size(), 3);
  EXPECT_EQ(*values[0], 0);
  EXPECT_EQ(*values[1], 1);
  EXPECT_EQ(*values[2], 2);
}

TEST(StreamTest, NextRemainsAtEndAfterExhaustion) {
  MoveOnlyStream stream;
  ICEBERG_UNWRAP_OR_FAIL(auto values, stream.ToVector());
  ASSERT_EQ(values.size(), 3);
  EXPECT_EQ(stream.calls(), 4);

  for (int i = 0; i < 2; ++i) {
    auto result = stream.Next();
    ASSERT_TRUE(result.has_value());
    EXPECT_FALSE(result->has_value());
  }
  EXPECT_EQ(stream.calls(), 4);
}

TEST(StreamTest, ToVectorPropagatesErrorsAfterPartialConsumption) {
  FailingStream stream;

  ICEBERG_UNWRAP_OR_FAIL(auto first, stream.Next());
  ASSERT_TRUE(first.has_value());
  EXPECT_EQ(first.value(), 0);

  auto result = stream.ToVector();

  EXPECT_THAT(result, IsError(ErrorKind::kInvalid));
  EXPECT_THAT(result, HasErrorMessage("stream failed"));
}

TEST(StreamTest, NextRepeatsErrorWithoutAdvancing) {
  FailingStream stream;
  auto first_error = stream.ToVector();
  EXPECT_THAT(first_error, IsError(ErrorKind::kInvalid));
  EXPECT_THAT(first_error, HasErrorMessage("stream failed"));
  EXPECT_EQ(stream.calls(), 3);

  for (int i = 0; i < 2; ++i) {
    auto result = stream.Next();
    EXPECT_THAT(result, IsError(ErrorKind::kInvalid));
    EXPECT_THAT(result, HasErrorMessage("stream failed"));
  }
  EXPECT_EQ(stream.calls(), 3);
}

}  // namespace
}  // namespace iceberg
