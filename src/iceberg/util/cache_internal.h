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

// Borrowed the file from Apache Arrow:
// https://github.com/apache/arrow/blob/main/cpp/src/arrow/util/cache_internal.h

#pragma once

/// \file iceberg/util/cache_internal.h
/// \brief Provide internal LRU cache and memoization helpers.

#include <cstdint>
#include <functional>
#include <list>
#include <mutex>
#include <type_traits>
#include <unordered_map>
#include <utility>

#include "iceberg/exception.h"
#include "iceberg/util/macros.h"

namespace iceberg::internal {

// A least recently used cache. Replace accepts an entry weight (one by default).
// Storage grows as entries are inserted, up to the maximum combined weight.
// Synchronize both reads and writes when sharing a cache: every hit changes the LRU
// order. Hash and KeyEqual must not throw for stored keys during eviction.
template <typename Key, typename Value, typename Hash = std::hash<Key>,
          typename KeyEqual = std::equal_to<Key>>
class LruCache {
 private:
  struct Item {
    // Pointer to the key inside the unordered_map
    const Key* key;
    Value value;
    int64_t weight;
  };
  using List = std::list<Item>;
  using ListIt = typename List::iterator;

  using Index = std::unordered_map<Key, ListIt, Hash, KeyEqual>;

 public:
  // Only the checked LRU and memoizer factories can construct a capacity.
  class ValidatedCapacity {
    friend class LruCache;
    template <template <typename...> class MemoizerType, typename Func>
    friend auto Memoize(Func&& func, int32_t cache_capacity);

    explicit ValidatedCapacity(int64_t value) : value_(value) {}
    int64_t value_;
  };

  static Result<LruCache> Make(int64_t max_weight) {
    ICEBERG_PRECHECK(max_weight >= 0, "Cache maximum weight must be non-negative");
    return Result<LruCache>(std::in_place, ValidatedCapacity(max_weight));
  }

  explicit LruCache(ValidatedCapacity capacity) : max_weight_(capacity.value_) {}
  LruCache(const LruCache&) = delete;
  LruCache& operator=(const LruCache&) = delete;
  LruCache(LruCache&& other) noexcept(std::is_nothrow_default_constructible_v<List> &&
                                      std::is_nothrow_default_constructible_v<Index> &&
                                      std::is_nothrow_swappable_v<Index>)
      : max_weight_(other.max_weight_) {
    *this = std::move(other);
  }

  LruCache& operator=(LruCache&& other) noexcept(std::is_nothrow_swappable_v<Index>) {
    if (this != &other) {
      Clear();
      if constexpr (std::is_nothrow_swappable_v<Index>) {
        map_.swap(other.map_);
      } else {
        try {
          map_.swap(other.map_);
        } catch (...) {
          Clear();
          other.Clear();
          throw;
        }
      }
      items_.splice(items_.begin(), other.items_);
      max_weight_ = other.max_weight_;
      total_weight_ = std::exchange(other.total_weight_, 0);
    }
    return *this;
  }

  void Clear() {
    items_.clear();
    map_.clear();
    total_weight_ = 0;
  }

  // Number of retained entries.
  int32_t size() const {
    ICEBERG_DCHECK(items_.size() == map_.size(), "Cache item and map sizes differ");
    return static_cast<int32_t>(items_.size());
  }

  // Combined weight of retained entries.
  int64_t total_weight() const { return total_weight_; }

  // Maximum combined weight allowed in this cache.
  int64_t max_weight() const { return max_weight_; }

  // Apply a new limit immediately, evicting least recently used entries as needed.
  Status Resize(int64_t max_weight) {
    ICEBERG_PRECHECK(max_weight >= 0, "Cache maximum weight must be non-negative");
    max_weight_ = max_weight;
    while (total_weight_ > max_weight_) {
      EvictLeastRecentlyUsed();
    }
    return {};
  }

  template <typename K>
  const Value* Find(K&& key) {
    const auto it = map_.find(key);
    if (it == map_.end()) {
      return nullptr;
    }

    auto list_it = it->second;
    items_.splice(items_.begin(), items_, list_it);
    return &list_it->value;
  }

  struct EntryResult {
    bool inserted;
    const Value* value;
  };

  // Insert or update the value for `key`, mark it as most recently used, and evict least
  // recently used entries until the cache is within its maximum weight again.
  //
  // Returns whether a new entry was added, and a pointer to the cached value.  A value
  // heavier than the maximum weight is not cached: any existing entry for `key` is
  // removed, other entries are kept, and {false, nullptr} is returned. A negative
  // weight returns InvalidArgument before modifying the cache.
  // Use Replace to change a cached value. A successful replacement invalidates the
  // previous value pointer.
  template <typename K, typename V>
  Result<EntryResult> Replace(K&& key, V&& value, int64_t weight = 1) {
    ICEBERG_PRECHECK(weight >= 0, "Cache entry weight must be non-negative");
    if (weight > max_weight_) {
      if (auto it = map_.find(std::forward<K>(key)); it != map_.end()) {
        auto item = it->second;
        map_.erase(it);
        total_weight_ -= item->weight;
        items_.erase(item);
      }
      return EntryResult{false, nullptr};
    }
    List candidate;
    auto& item = candidate.emplace_front(nullptr, std::forward<V>(value), weight);
    auto [it, inserted] = map_.try_emplace(std::forward<K>(key));
    item.key = &it->first;
    if (!inserted) {
      total_weight_ -= it->second->weight;
      items_.erase(it->second);
    }

    items_.splice(items_.begin(), candidate);
    it->second = items_.begin();
    // Subtract from the limit before adding the new weight to avoid overflow.
    while (total_weight_ > max_weight_ - item.weight) {
      EvictLeastRecentlyUsed();
    }
    total_weight_ += item.weight;
    return EntryResult{inserted, &item.value};
  }

 private:
  void EvictLeastRecentlyUsed() {
    ICEBERG_DCHECK(!items_.empty(), "Cannot evict from an empty cache");
    const Item& item = items_.back();
    [[maybe_unused]] const bool erased = map_.erase(*item.key);
    ICEBERG_DCHECK(erased, "Failed to erase least recently used cache item");
    total_weight_ -= item.weight;
    items_.pop_back();
  }

  int64_t max_weight_;
  int64_t total_weight_ = 0;
  // In most to least recently used order
  List items_;
  Index map_;
};

template <typename Key, typename Value, typename Cache, typename Func>
struct ThreadSafeMemoizer {
  using RetType = Value;

  template <typename F>
  ThreadSafeMemoizer(F&& func, typename Cache::ValidatedCapacity capacity)
      : func_(std::forward<F>(func)), cache_(capacity) {}

  // The memoizer can't return a pointer to the cached value, because
  // the cache entry may be evicted by another thread.
  template <typename K>
  RetType operator()(K&& key) {
    std::unique_lock<std::mutex> lock(mutex_);
    if (const Value* value_ptr = cache_.Find(key); value_ptr != nullptr) {
      return *value_ptr;
    }
    lock.unlock();
    Value value = func_(key);
    lock.lock();
    ICEBERG_ASSIGN_OR_THROW(auto entry,
                            cache_.Replace(std::forward<K>(key), std::move(value)));
    ICEBERG_CHECK_OR_DIE(entry.value != nullptr,
                         "Memoization cache failed to retain a unit-weight entry");
    return *entry.value;
  }

 private:
  std::mutex mutex_;
  Func func_;
  Cache cache_;
};

template <typename Key, typename Value, typename Cache, typename Func>
struct ThreadUnsafeMemoizer {
  using RetType = const Value&;

  template <typename F>
  ThreadUnsafeMemoizer(F&& func, typename Cache::ValidatedCapacity capacity)
      : func_(std::forward<F>(func)), cache_(capacity) {}

  template <typename K>
  RetType operator()(K&& key) {
    if (const Value* value_ptr = cache_.Find(key); value_ptr != nullptr) {
      return *value_ptr;
    }
    Value value = func_(key);
    ICEBERG_ASSIGN_OR_THROW(auto entry,
                            cache_.Replace(std::forward<K>(key), std::move(value)));
    ICEBERG_CHECK_OR_DIE(entry.value != nullptr,
                         "Memoization cache failed to retain a unit-weight entry");
    return *entry.value;
  }

 private:
  Func func_;
  Cache cache_;
};

template <typename T>
struct unary_traits;

template <typename R, typename Arg>
struct unary_traits<std::function<R(Arg)>> {
  using arg = Arg;
  using return_type = R;
};

template <template <typename...> class MemoizerType, typename Func>
auto Memoize(Func&& func, int32_t cache_capacity) {
  using Function = decltype(std::function{std::forward<Func>(func)});
  using Key = std::decay_t<typename unary_traits<Function>::arg>;
  using Value = std::decay_t<std::invoke_result_t<Func, const Key&>>;
  using Cache = LruCache<Key, Value>;
  using Memoizer = MemoizerType<Key, Value, Cache, Func>;
  if (cache_capacity <= 0) {
    return Result<Memoizer>(InvalidArgument(
        "Memoization cache capacity must be positive, got {}", cache_capacity));
  }
  return Result<Memoizer>(std::in_place, std::forward<Func>(func),
                          typename Cache::ValidatedCapacity(cache_capacity));
}

// Apply a LRU memoization cache to a callable. Calls require positive capacity.
template <typename Func>
auto MemoizeLru(Func&& func, int32_t cache_capacity) {
  return Memoize<ThreadSafeMemoizer>(std::forward<Func>(func), cache_capacity);
}

// Like MemoizeLru, but not thread-safe.  This version allows for much faster
// lookups (more than 2x faster), but you'll have to manage thread safety yourself.
// A recommended usage is to declare per-thread caches using `thread_local`.
template <typename Func>
auto MemoizeLruThreadUnsafe(Func&& func, int32_t cache_capacity) {
  return Memoize<ThreadUnsafeMemoizer>(std::forward<Func>(func), cache_capacity);
}

}  // namespace iceberg::internal
