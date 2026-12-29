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

/// \file iceberg/util/stream.h
/// \brief Pull-based stream interface for fallible, lazily produced values.

#include <cstddef>
#include <deque>
#include <functional>
#include <memory>
#include <optional>
#include <type_traits>
#include <utility>
#include <vector>

#include "iceberg/result.h"
#include "iceberg/util/macros.h"

namespace iceberg {

/// \brief A pull-based stream whose reads may fail.
///
/// Stream implementations own any resources needed to produce values. Destroying a
/// stream releases those resources, including when consumption stops before reaching the
/// end. Streams are not thread-safe unless an implementation explicitly says otherwise.
/// Once Next() returns an error or std::nullopt, the stream is terminal. Subsequent
/// calls return the same terminal result without invoking the implementation again.
///
/// \tparam T Value returned by the stream.
template <typename T>
class Stream {
 public:
  /// \brief Destroy this stream and release its producer resources.
  virtual ~Stream() = default;

  /// \brief Construct a stream in its initial state.
  Stream() = default;

  /// \brief Streams cannot be copied.
  Stream(const Stream&) = delete;

  /// \brief Streams cannot be copy-assigned.
  Stream& operator=(const Stream&) = delete;

  /// \brief Move a stream and its terminal state.
  Stream(Stream&&) noexcept = default;

  /// \brief Move-assign a stream and its terminal state.
  Stream& operator=(Stream&&) noexcept = default;

  /// \brief Create a stream that owns and consumes the given values in order.
  static std::unique_ptr<Stream<T>> FromVector(std::vector<T> values);

  /// \brief Return the next value, or std::nullopt when the stream is exhausted.
  ///
  /// After this method returns an error or std::nullopt, subsequent calls return the same
  /// terminal result without invoking NextImpl().
  Result<std::optional<T>> Next() {
    if (error_.has_value()) {
      return unexpected(*error_);
    }
    if (finished_) {
      return std::nullopt;
    }

    auto result = NextImpl();
    if (!result.has_value()) {
      error_ = result.error();
    } else if (!result.value().has_value()) {
      finished_ = true;
    }
    return result;
  }

  /// \brief Visit the remaining values in order, stopping at the first error.
  ///
  /// The callback receives a T& valid for the duration of the call and may move
  /// from it. It returns void or Status. A read error is terminal. A callback
  /// error consumes the current value and leaves subsequent values available.
  template <typename Func>
    requires(std::is_void_v<std::invoke_result_t<Func&, T&>> ||
             std::is_invocable_r_v<Status, Func&, T&>)
  Status ForEach(Func&& func) {
    while (!finished_) {
      auto result = Next();
      ICEBERG_RETURN_UNEXPECTED(result);
      if (auto& value = *result; value.has_value()) {
        if constexpr (std::is_void_v<std::invoke_result_t<Func&, T&>>) {
          std::invoke(func, *value);
        } else {
          Status status = std::invoke(func, *value);
          ICEBERG_RETURN_UNEXPECTED(status);
        }
      }
    }
    return {};
  }

  /// \brief Consume the remaining values into a vector.
  Result<std::vector<T>> ToVector() {
    if constexpr (!std::is_move_constructible_v<T>) {
      static_assert(std::is_copy_constructible_v<T>,
                    "Stream::ToVector requires T to be move- or copy-constructible");

      // For strictly copy-only T, collecting directly into a vector can repeatedly copy
      // previously collected elements during vector growth. Stage values in a deque,
      // then copy once into an exactly sized vector.
      std::deque<T> values;
      ICEBERG_RETURN_UNEXPECTED(
          ForEach([&](const T& value) { values.push_back(value); }));
      return std::vector<T>(values.cbegin(), values.cend());
    } else {
      std::vector<T> values;
      ICEBERG_RETURN_UNEXPECTED(
          ForEach([&](T& value) { values.push_back(std::move_if_noexcept(value)); }));
      return values;
    }
  }

 protected:
  /// \brief Produce the next value for Next().
  ///
  /// Implementations must return std::nullopt when exhausted. Next() makes the
  /// terminal state sticky, so implementations are not called after exhaustion or error.
  virtual Result<std::optional<T>> NextImpl() = 0;

 private:
  bool finished_ = false;
  std::optional<Error> error_;
};

template <typename T>
std::unique_ptr<Stream<T>> Stream<T>::FromVector(std::vector<T> values) {
  class VectorStream final : public Stream<T> {
   public:
    explicit VectorStream(std::vector<T> values) : values_(std::move(values)) {}

   protected:
    Result<std::optional<T>> NextImpl() override {
      if (index_ == values_.size()) {
        return std::nullopt;
      }
      auto&& value = values_[index_++];
      return Result<std::optional<T>>(std::in_place, std::in_place,
                                      std::move_if_noexcept(value));
    }

   private:
    std::vector<T> values_;
    size_t index_ = 0;
  };
  return std::make_unique<VectorStream>(std::move(values));
}

}  // namespace iceberg
