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

#include <cstdint>
#include <limits>
#include <optional>
#include <utility>
#include <variant>

#include "iceberg/expression/literal.h"
#include "iceberg/expression/term.h"
#include "iceberg/manifest/manifest_entry.h"
#include "iceberg/result.h"
#include "iceberg/transform.h"
#include "iceberg/type.h"
#include "iceberg/util/checked_cast.h"
#include "iceberg/util/macros.h"
#include "iceberg/util/math_util_internal.h"
#include "iceberg/util/temporal_util.h"

namespace iceberg::internal {

inline Result<std::optional<Literal>> ReadColumnBound(const DataFile& file,
                                                      const BoundReference& ref,
                                                      bool lower) {
  const auto type = ref.type();
  if (!type->is_primitive()) {
    return NotSupported("{} bound of non-primitive type is not supported.",
                        lower ? "Lower" : "Upper");
  }
  const auto& bounds = lower ? file.lower_bounds : file.upper_bounds;
  auto it = bounds.find(ref.field_id());
  if (it == bounds.end()) {
    return std::nullopt;
  }
  return Literal::Deserialize(it->second, checked_pointer_cast<PrimitiveType>(type));
}

inline bool HourFitsInInt32(const Literal& timestamp) {
  constexpr auto kMicrosPerHour = kMicrosPerSecond * kSecondsPerHour;
  return std::in_range<int32_t>(
      FloorDiv(std::get<int64_t>(timestamp.value()), kMicrosPerHour));
}

template <typename T>
Result<std::optional<Literal>> TruncateIntegerBound(const BoundTransform& term,
                                                    const DataFile& file,
                                                    const Literal& bound, bool lower) {
  // (value % width) + width can overflow even between safe endpoints.
  const auto width = term.truncate_width().value_or(0);
  if (width <= 0 || !std::in_range<T>(2LL * width - 1)) {
    return std::nullopt;
  }

  // Rounding down below the first representable multiple breaks ordering.
  constexpr T kMin = std::numeric_limits<T>::min();
  const T first = kMin - (kMin % width);
  if (std::get<T>(bound.value()) < first) {
    return std::nullopt;
  }
  if (!lower && first != kMin) {
    // A wrapped minimum also invalidates the upper bound.
    ICEBERG_ASSIGN_OR_RAISE(auto minimum,
                            ReadColumnBound(file, *term.reference(), /*lower=*/true));
    if (!minimum || std::get<T>(minimum->value()) < first) {
      return std::nullopt;
    }
  }
  return term.Apply(bound);
}

// File bounds encode the referenced column, even when the transform produces
// a different type. A source endpoint is usable only if the order is preserved.
inline Result<std::optional<Literal>> EvaluateFileBound(const DataFile& file,
                                                        const Bound& term, bool lower) {
  if (auto* ref = dynamic_cast<const BoundReference*>(&term)) {
    return ReadColumnBound(file, *ref, lower);
  }
  // TODO(xiao.dong) handle extract lower and upper bounds
  const auto* transformed = dynamic_cast<const BoundTransform*>(&term);
  if (!transformed || !transformed->transform()->PreservesOrder()) {
    return std::nullopt;
  }

  const auto ref = transformed->reference();
  ICEBERG_ASSIGN_OR_RAISE(auto bound, ReadColumnBound(file, *ref, lower));
  if (!bound) {
    return std::nullopt;
  }

  const auto& transform = transformed->transform();
  const auto type_id = ref->type()->type_id();
  if (transform->transform_type() == TransformType::kHour &&
      (type_id == TypeId::kTimestamp || type_id == TypeId::kTimestampTz)) {
    // Microsecond timestamps can span more hours than fit in int32. Either end
    // of the file's range could wrap, invalidating both transformed bounds.
    ICEBERG_ASSIGN_OR_RAISE(auto other, ReadColumnBound(file, *ref, !lower));
    if (!other || !HourFitsInInt32(*bound) || !HourFitsInInt32(*other)) {
      return std::nullopt;
    }
  } else if (transform->transform_type() == TransformType::kTruncate &&
             (type_id == TypeId::kInt || type_id == TypeId::kLong)) {
    return type_id == TypeId::kInt
               ? TruncateIntegerBound<int32_t>(*transformed, file, *bound, lower)
               : TruncateIntegerBound<int64_t>(*transformed, file, *bound, lower);
  }

  return transformed->Apply(*bound);
}

}  // namespace iceberg::internal
