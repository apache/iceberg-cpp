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

#include <atomic>
#include <concepts>
#include <functional>
#include <limits>
#include <memory>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <utility>

#include <gtest/gtest.h>

#include "iceberg/exception.h"
#include "iceberg/test/executor.h"
#include "iceberg/test/matchers.h"
#include "iceberg/util/cache_internal.h"
#include "iceberg/util/task_group.h"

namespace {
struct MemoizerKey {
  int value;
  bool operator==(const MemoizerKey&) const = default;
};
}  // namespace

template <>
struct std::hash<MemoizerKey> {
  hash() = default;
  hash(const hash&) = default;
  hash& operator=(const hash&) = default;
  hash& operator=(hash&&) { throw std::runtime_error("hasher move assignment"); }

  size_t salt = 3;
  size_t operator()(MemoizerKey key) const noexcept {
    return std::hash<int>{}(key.value) ^ salt;
  }
};

namespace iceberg::internal {

using StringCache = LruCache<int32_t, std::string>;

TEST(LruCacheTest, Eviction) {
  ICEBERG_UNWRAP_OR_FAIL(auto cache, StringCache::Make(2));

  EXPECT_TRUE(cache.Replace(1, "one").value().inserted);
  EXPECT_TRUE(cache.Replace(2, "two").value().inserted);
  ASSERT_NE(cache.Find(1), nullptr);

  EXPECT_TRUE(cache.Replace(3, "three").value().inserted);
  EXPECT_EQ(cache.Find(2), nullptr);
  ASSERT_NE(cache.Find(1), nullptr);
  EXPECT_EQ(*cache.Find(1), "one");
  ASSERT_NE(cache.Find(3), nullptr);
  EXPECT_EQ(*cache.Find(3), "three");
  EXPECT_EQ(cache.size(), 2);
  EXPECT_EQ(cache.total_weight(), 2);
}

TEST(LruCacheTest, LargeLimitDoesNotReserveStorage) {
  constexpr auto kLargeLimit = std::numeric_limits<int64_t>::max();
  ICEBERG_UNWRAP_OR_FAIL(auto cache, StringCache::Make(kLargeLimit));
  ASSERT_NE(cache.Replace(1, "one").value().value, nullptr);

  ASSERT_THAT(cache.Resize(1), IsOk());
  ASSERT_THAT(cache.Resize(kLargeLimit), IsOk());
  EXPECT_EQ(cache.max_weight(), kLargeLimit);
  EXPECT_EQ(cache.size(), 1);
  cache.Clear();
  ASSERT_NE(cache.Replace(2, "two").value().value, nullptr);
  EXPECT_EQ(cache.size(), 1);
}

TEST(LruCacheTest, WeightedEviction) {
  ICEBERG_UNWRAP_OR_FAIL(auto cache, StringCache::Make(10));

  EXPECT_TRUE(cache.Replace(1, "aaaa", 4).value().inserted);
  EXPECT_TRUE(cache.Replace(2, "bbb", 3).value().inserted);
  ASSERT_NE(cache.Find(1), nullptr);
  EXPECT_EQ(cache.total_weight(), 7);

  // 7 + 6 exceeds 10, so the least recently used entry 2 is evicted.
  auto [inserted, value] = cache.Replace(3, "cccccc", 6).value();
  static_assert(std::same_as<decltype(value), const std::string*>);
  static_assert(std::same_as<decltype(cache.Find(3)), const std::string*>);
  EXPECT_TRUE(inserted);
  ASSERT_NE(value, nullptr);
  EXPECT_EQ(*value, "cccccc");
  EXPECT_EQ(cache.Find(2), nullptr);
  ASSERT_NE(cache.Find(1), nullptr);
  EXPECT_EQ(*cache.Find(1), "aaaa");
  EXPECT_EQ(cache.size(), 2);
  EXPECT_EQ(cache.total_weight(), 10);
}

TEST(LruCacheTest, WeightedEvictionRemovesMultipleEntries) {
  ICEBERG_UNWRAP_OR_FAIL(auto cache, StringCache::Make(10));
  ASSERT_THAT(cache.Replace(1, "aaa", 3), IsOk());
  ASSERT_THAT(cache.Replace(2, "bbb", 3), IsOk());
  ASSERT_THAT(cache.Replace(3, "ccc", 3), IsOk());

  // Making room for 7 requires evicting the two least recently used entries.
  ASSERT_NE(cache.Replace(4, "ddddddd", 7).value().value, nullptr);
  EXPECT_EQ(cache.Find(1), nullptr);
  EXPECT_EQ(cache.Find(2), nullptr);
  EXPECT_NE(cache.Find(3), nullptr);
  EXPECT_NE(cache.Find(4), nullptr);
  EXPECT_EQ(cache.size(), 2);
  EXPECT_EQ(cache.total_weight(), 10);
}

TEST(LruCacheTest, OversizedValueIsNotCached) {
  ICEBERG_UNWRAP_OR_FAIL(auto cache, StringCache::Make(5));
  ASSERT_THAT(cache.Replace(1, "aa", 2), IsOk());

  auto [inserted, value] = cache.Replace(2, "bbbbbb", 6).value();
  EXPECT_FALSE(inserted);
  EXPECT_EQ(value, nullptr);
  EXPECT_EQ(cache.Find(2), nullptr);
  // Rejecting the oversized value must not evict anything.
  ASSERT_NE(cache.Find(1), nullptr);
  EXPECT_EQ(cache.size(), 1);
  EXPECT_EQ(cache.total_weight(), 2);

  // A value exactly at the maximum weight fits.
  ASSERT_NE(cache.Replace(3, "ccccc", 5).value().value, nullptr);
  EXPECT_EQ(cache.Find(1), nullptr);
  EXPECT_EQ(cache.total_weight(), 5);
}

TEST(LruCacheTest, ReplaceAcceptsConvertibleMoveOnlyKeys) {
  struct Base {
    virtual ~Base() = default;
  };
  struct Derived : Base {};
  using Cache = LruCache<std::unique_ptr<Base>, int>;
  ICEBERG_UNWRAP_OR_FAIL(auto cache, Cache::Make(1));
  ICEBERG_UNWRAP_OR_FAIL(auto entry, cache.Replace(std::make_unique<Derived>(), 5));
  ASSERT_NE(entry.value, nullptr);
  EXPECT_EQ(*entry.value, 5);
  ICEBERG_UNWRAP_OR_FAIL(auto oversized,
                         cache.Replace(std::make_unique<Derived>(), 7, 2));
  EXPECT_EQ(oversized.value, nullptr);
  EXPECT_EQ(cache.size(), 1);
}

TEST(LruCacheTest, RejectsOversizedValueBeforeMovingIt) {
  using Cache = LruCache<int, std::unique_ptr<int>>;
  ICEBERG_UNWRAP_OR_FAIL(auto cache, Cache::Make(1));
  ASSERT_THAT(cache.Replace(1, std::make_unique<int>(1)), IsOk());
  auto value = std::make_unique<int>(2);
  ASSERT_THAT(cache.Replace(1, std::move(value), 2), IsOk());
  EXPECT_NE(value, nullptr);
  EXPECT_EQ(cache.Find(1), nullptr);
  EXPECT_EQ(cache.total_weight(), 0);
}

TEST(LruCacheTest, ReplaceReweighsEntry) {
  ICEBERG_UNWRAP_OR_FAIL(auto cache, StringCache::Make(10));
  ASSERT_THAT(cache.Replace(1, "aaa", 3), IsOk());
  ASSERT_THAT(cache.Replace(2, "bbb", 3), IsOk());

  // Growing entry 2 from 3 to 7 still fits next to entry 1.
  EXPECT_FALSE(cache.Replace(2, "bbbbbbb", 7).value().inserted);
  EXPECT_EQ(cache.size(), 2);
  EXPECT_EQ(cache.total_weight(), 10);

  // Growing entry 1 to 8 makes it most recently used and evicts entry 2.
  auto [inserted, value] = cache.Replace(1, "aaaaaaaa", 8).value();
  EXPECT_FALSE(inserted);
  ASSERT_NE(value, nullptr);
  EXPECT_EQ(*value, "aaaaaaaa");
  EXPECT_EQ(cache.Find(2), nullptr);
  EXPECT_EQ(cache.size(), 1);
  EXPECT_EQ(cache.total_weight(), 8);

  // Shrinking releases weight.
  ASSERT_THAT(cache.Replace(1, "a", 1), IsOk());
  EXPECT_EQ(cache.total_weight(), 1);

  // Replacing with an oversized value removes the existing entry.
  auto oversized = cache.Replace(1, std::string(11, 'a'), 11).value();
  EXPECT_FALSE(oversized.inserted);
  EXPECT_EQ(oversized.value, nullptr);
  EXPECT_EQ(cache.Find(1), nullptr);
  EXPECT_EQ(cache.size(), 0);
  EXPECT_EQ(cache.total_weight(), 0);
}

TEST(LruCacheTest, InvalidWeightsLeaveCacheUnchanged) {
  EXPECT_THAT(StringCache::Make(-1), IsError(ErrorKind::kInvalidArgument));
  ICEBERG_UNWRAP_OR_FAIL(auto empty, StringCache::Make(0));
  EXPECT_EQ(empty.Replace(1, "x")->value, nullptr);
  ICEBERG_UNWRAP_OR_FAIL(auto cache, StringCache::Make(4));
  ASSERT_THAT(cache.Replace(1, "old", 3), IsOk());
  EXPECT_THAT(cache.Resize(-1), IsError(ErrorKind::kInvalidArgument));
  EXPECT_THAT(cache.Replace(1, "new", -1), IsError(ErrorKind::kInvalidArgument));
  EXPECT_EQ(cache.max_weight(), 4);
  EXPECT_EQ(cache.total_weight(), 3);
  ASSERT_NE(cache.Find(1), nullptr);
  EXPECT_EQ(*cache.Find(1), "old");
}

TEST(LruCacheTest, MovesTransferEntriesAndWeightTogether) {
  ICEBERG_UNWRAP_OR_FAIL(auto source, StringCache::Make(5));
  ASSERT_THAT(source.Replace(1, "first", 2), IsOk());
  ASSERT_THAT(source.Replace(2, "second", 3), IsOk());

  auto moved = std::move(source);
  // Both move operations leave the source cache empty and reusable.
  // NOLINTNEXTLINE(clang-analyzer-cplusplus.Move)
  EXPECT_EQ(source.size(), 0);
  ASSERT_EQ(source.total_weight(), 0);
  ASSERT_THAT(source.Resize(1), IsOk());
  EXPECT_TRUE(source.Replace(3, "reused").value().inserted);

  // Moving into a populated cache must also discard its previous entries.
  source = std::move(moved);
  // NOLINTNEXTLINE(clang-analyzer-cplusplus.Move)
  EXPECT_EQ(moved.size(), 0);
  ASSERT_EQ(moved.total_weight(), 0);
  ASSERT_THAT(moved.Resize(1), IsOk());
  EXPECT_TRUE(moved.Replace(4, "reused").value().inserted);

  EXPECT_EQ(source.Find(3), nullptr);
  EXPECT_EQ(source.size(), 2);
  EXPECT_EQ(source.total_weight(), 5);
  EXPECT_EQ(source.max_weight(), 5);
  ASSERT_THAT(source.Resize(3), IsOk());
  EXPECT_EQ(source.Find(1), nullptr);
  ASSERT_NE(source.Find(2), nullptr);
  EXPECT_EQ(*source.Find(2), "second");
}

namespace {
struct ThrowingSwapHash {
  static inline bool fail_swap = false;
  size_t salt = 0;
  ThrowingSwapHash() = default;
  ThrowingSwapHash(const ThrowingSwapHash&) = default;
  ThrowingSwapHash& operator=(const ThrowingSwapHash&) = default;
  ThrowingSwapHash(ThrowingSwapHash&&) = default;
  ThrowingSwapHash& operator=(ThrowingSwapHash&& other) {
    salt = other.salt;
    if (std::exchange(fail_swap, false)) {
      throw std::runtime_error("hash swap failed");
    }
    return *this;
  }
  size_t operator()(int key) const noexcept { return std::hash<int>{}(key) ^ salt; }
};
}  // namespace

TEST(LruCacheTest, MakeDoesNotRequireSwappableHash) {
  struct SaltedHash {
    const size_t salt = 3;
    size_t operator()(int key) const noexcept { return std::hash<int>{}(key) ^ salt; }
  };
  static_assert(!std::is_swappable_v<SaltedHash>);
  auto cache = LruCache<int, int, SaltedHash>::Make(2);
  ASSERT_THAT(cache, IsOk());
  ASSERT_THAT(cache->Replace(1, 7), IsOk());
  const auto* value = cache->Find(1);
  ASSERT_NE(value, nullptr);
  EXPECT_EQ(*value, 7);
}

TEST(LruCacheTest, ThrowingIndexSwapLeavesBothCachesReusable) {
  using Cache = LruCache<int, int, ThrowingSwapHash>;
  static_assert(!std::is_nothrow_move_assignable_v<Cache>);
  static_assert(!std::is_nothrow_move_constructible_v<Cache>);
  ICEBERG_UNWRAP_OR_FAIL(auto source, Cache::Make(2));
  ICEBERG_UNWRAP_OR_FAIL(auto target, Cache::Make(2));
  ASSERT_THAT(source.Replace(1, 1), IsOk());
  ASSERT_THAT(target.Replace(2, 2), IsOk());
  ThrowingSwapHash::fail_swap = true;
  EXPECT_THROW(target = std::move(source), std::runtime_error);
  for (auto* cache : {&source, &target}) {
    EXPECT_EQ(cache->size(), 0);
    EXPECT_EQ(cache->total_weight(), 0);
    ASSERT_THAT(cache->Replace(3, 3), IsOk());
    ASSERT_NE(cache->Find(3), nullptr);
  }
}

TEST(LruCacheTest, ClearResetsWeight) {
  ICEBERG_UNWRAP_OR_FAIL(auto cache, StringCache::Make(10));
  ASSERT_THAT(cache.Replace(1, "aaaa", 4), IsOk());
  ASSERT_THAT(cache.Replace(2, "bbbb", 4), IsOk());

  cache.Clear();
  EXPECT_EQ(cache.size(), 0);
  EXPECT_EQ(cache.total_weight(), 0);

  ASSERT_NE(cache.Replace(3, std::string(10, 'c'), 10).value().value, nullptr);
  EXPECT_EQ(cache.total_weight(), 10);
}

TEST(LruCacheTest, ShrinkingLimitEvictsByWeightInLruOrder) {
  ICEBERG_UNWRAP_OR_FAIL(auto cache, StringCache::Make(10));
  ASSERT_THAT(cache.Replace(1, "aaa", 3), IsOk());
  ASSERT_THAT(cache.Replace(2, "bbbb", 4), IsOk());
  ASSERT_THAT(cache.Replace(3, "ccc", 3), IsOk());
  ASSERT_NE(cache.Find(1), nullptr);

  ASSERT_THAT(cache.Resize(3), IsOk());
  EXPECT_EQ(cache.max_weight(), 3);
  EXPECT_EQ(cache.total_weight(), 3);
  EXPECT_EQ(cache.Find(2), nullptr);
  EXPECT_EQ(cache.Find(3), nullptr);
  EXPECT_NE(cache.Find(1), nullptr);
}

TEST(MemoizeLruTest, Caches) {
  std::atomic<int> calls{0};
  auto memoized = MemoizeLru(
      [&calls](int32_t key) {
        ++calls;
        return std::to_string(key);
      },
      2);
  ASSERT_TRUE(memoized.has_value());

  EXPECT_EQ((*memoized)(1), "1");
  EXPECT_EQ((*memoized)(2), "2");
  EXPECT_EQ((*memoized)(1), "1");
  EXPECT_EQ(calls, 2);

  EXPECT_EQ((*memoized)(3), "3");
  EXPECT_EQ((*memoized)(2), "2");
  EXPECT_EQ(calls, 4);
}

TEST(MemoizeLruTest, FactoriesConstructCacheWithoutMovingHasher) {
  auto identity = [](const MemoizerKey& key) { return key.value; };
  auto safe = MemoizeLru(identity, 2);
  ASSERT_THAT(safe, IsOk());
  EXPECT_EQ((*safe)(MemoizerKey{7}), 7);

  auto unsafe = MemoizeLruThreadUnsafe(identity, 2);
  ASSERT_THAT(unsafe, IsOk());
  EXPECT_EQ((*unsafe)(MemoizerKey{7}), 7);
}

TEST(MemoizeLruTest, RejectsNonpositiveCapacityBeforeCallingFunction) {
  int calls = 0;
  auto identity = [&](int32_t key) {
    ++calls;
    return key;
  };
  for (int32_t capacity : {-1, 0}) {
    EXPECT_THAT(MemoizeLru(identity, capacity), IsError(ErrorKind::kInvalidArgument));
    EXPECT_THAT(MemoizeLruThreadUnsafe(identity, capacity),
                IsError(ErrorKind::kInvalidArgument));
  }
  EXPECT_EQ(calls, 0);
}

TEST(MemoizeLruTest, MovesKey) {
  auto memoized = MemoizeLru([](const std::unique_ptr<int32_t>& key) { return *key; }, 2);
  ASSERT_TRUE(memoized.has_value());
  EXPECT_EQ((*memoized)(std::make_unique<int32_t>(1)), 1);

  auto memoized_thread_unsafe =
      MemoizeLruThreadUnsafe([](const std::unique_ptr<int32_t>& key) { return *key; }, 2);
  ASSERT_TRUE(memoized_thread_unsafe.has_value());
  EXPECT_EQ((*memoized_thread_unsafe)(std::make_unique<int32_t>(2)), 2);
}

TEST(MemoizeLruTest, ThreadUnsafe) {
  int32_t calls = 0;
  auto memoized = MemoizeLruThreadUnsafe(
      [&calls](int32_t key) {
        ++calls;
        return std::to_string(key);
      },
      2);
  ASSERT_TRUE(memoized.has_value());

  EXPECT_EQ((*memoized)(1), "1");
  EXPECT_EQ((*memoized)(1), "1");
  EXPECT_EQ(calls, 1);
}

TEST(MemoizeLruTest, Threads) {
  auto memoized = MemoizeLru([](int32_t key) { return key * 2; }, 4);
  ASSERT_TRUE(memoized.has_value());
  std::atomic<bool> mismatch{false};
  test::ThreadExecutor executor;
  TaskGroup group;
  group.SetExecutor(std::ref(executor));

  for (int32_t thread_id = 0; thread_id < 4; ++thread_id) {
    group.Submit([&] -> Status {
      for (int32_t i = 0; i < 100; ++i) {
        const int32_t key = i % 8;
        if ((*memoized)(key) != key * 2) {
          mismatch.store(true, std::memory_order_relaxed);
        }
      }
      return {};
    });
  }

  ASSERT_TRUE(std::move(group).Run().has_value());
  EXPECT_FALSE(mismatch.load(std::memory_order_relaxed));
}

}  // namespace iceberg::internal
