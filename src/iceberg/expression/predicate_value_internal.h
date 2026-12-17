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

#include <cmath>
#include <concepts>
#include <limits>

#include "iceberg/expression/predicate.h"
#include "iceberg/type.h"

namespace iceberg::internal {

inline bool IsFloatingType(TypeId type) {
  return type == TypeId::kFloat || type == TypeId::kDouble;
}

// Java and iceberg-rust's PrimitiveLiteral compare all NaNs equal and above
// +infinity. Use one positive NaN as the comparison and hash key in predicates
// only. Literal ordering still distinguishes NaN signs and payloads.
template <std::floating_point T>
inline const T kPredicateNaN = std::copysign(std::numeric_limits<T>::quiet_NaN(), T{1});

template <std::floating_point T>
T PredicateFloat(T value) {
  return std::isnan(value) ? kPredicateNaN<T> : value;
}

inline const Literal& PredicateNaN(TypeId type) {
  static const auto float_nan = Literal::Float(kPredicateNaN<float>);
  static const auto double_nan = Literal::Double(kPredicateNaN<double>);
  return type == TypeId::kFloat ? float_nan : double_nan;
}

inline const Literal& PredicateValue(const Literal& value) {
  return value.IsNaN() ? PredicateNaN(value.type()->type_id()) : value;
}

inline bool ContainsNaN(const BoundSetPredicate::LiteralSet& values, TypeId type) {
  return IsFloatingType(type) && values.contains(PredicateNaN(type));
}

}  // namespace iceberg::internal
