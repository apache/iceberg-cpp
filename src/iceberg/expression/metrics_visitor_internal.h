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

#include "iceberg/expression/expression_visitor.h"
#include "iceberg/expression/predicate_value_internal.h"

namespace iceberg::internal {

// Bounds exclude NaNs. Before ruling out every row (inclusive) or accepting
// every row (strict), check whether a NaN would change that conclusion.
template <bool Strict>
class MetricsVisitor : public BoundVisitor<bool> {
 public:
  using BoundVisitor<bool>::Predicate;

  Result<bool> Predicate(const std::shared_ptr<BoundPredicate>& pred) override {
    ICEBERG_ASSIGN_OR_RAISE(auto matches, BoundVisitor<bool>::Predicate(pred));
    const bool conclusive = Strict ? matches : !matches;
    if (!conclusive || pred->kind() == BoundPredicate::Kind::kUnary) {
      return matches;
    }
    const auto type = pred->term()->type()->type_id();
    if (type != TypeId::kFloat && type != TypeId::kDouble) {
      return matches;
    }

    ICEBERG_ASSIGN_OR_RAISE(auto nan_matches, pred->Test(PredicateNaN(type)));
    if (nan_matches == matches) {
      return matches;
    }
    if constexpr (Strict) {
      return NotNaN(pred->term());
    } else {
      return IsNaN(pred->term());
    }
  }
};

}  // namespace iceberg::internal
