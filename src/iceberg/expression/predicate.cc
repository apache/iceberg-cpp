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

#include "iceberg/expression/predicate.h"

#include <algorithm>
#include <format>

#include "iceberg/expression/expressions.h"
#include "iceberg/expression/literal.h"
#include "iceberg/expression/predicate_value_internal.h"
#include "iceberg/result.h"
#include "iceberg/schema.h"
#include "iceberg/transform.h"
#include "iceberg/type.h"
#include "iceberg/util/checked_cast.h"
#include "iceberg/util/formatter_internal.h"
#include "iceberg/util/macros.h"
#include "iceberg/util/type_util.h"

namespace iceberg {

namespace {

bool IsRangeComparison(Expression::Operation op) {
  return op == Expression::Operation::kLt || op == Expression::Operation::kLtEq ||
         op == Expression::Operation::kGt || op == Expression::Operation::kGtEq;
}

}  // namespace

// Predicate template implementations
template <TermType T>
Predicate<T>::Predicate(Expression::Operation op, std::shared_ptr<T> term)
    : operation_(op), term_(std::move(term)) {
  ICEBERG_DCHECK(term_ != nullptr, "Predicate cannot have null term");
}

template <TermType T>
Predicate<T>::~Predicate() = default;

// UnboundPredicate template implementations
template <typename B>
Result<std::unique_ptr<UnboundPredicateImpl<B>>> UnboundPredicateImpl<B>::Make(
    Expression::Operation op, std::shared_ptr<UnboundTerm<B>> term) {
  if (!term) [[unlikely]] {
    return InvalidExpression("UnboundPredicate cannot have null term");
  }
  if (op != Expression::Operation::kIsNull && op != Expression::Operation::kNotNull &&
      op != Expression::Operation::kIsNan && op != Expression::Operation::kNotNan)
      [[unlikely]] {
    return InvalidExpression("Cannot create {} predicate without a value",
                             ::iceberg::ToString(op));
  }
  return std::unique_ptr<UnboundPredicateImpl<B>>(
      new UnboundPredicateImpl<B>(op, std::move(term)));
}

template <typename B>
Result<std::unique_ptr<UnboundPredicateImpl<B>>> UnboundPredicateImpl<B>::Make(
    Expression::Operation op, std::shared_ptr<UnboundTerm<B>> term, Literal value) {
  if (!term) [[unlikely]] {
    return InvalidExpression("UnboundPredicate cannot have null term");
  }
  if (op == Expression::Operation::kIsNull || op == Expression::Operation::kNotNull ||
      op == Expression::Operation::kIsNan || op == Expression::Operation::kNotNan)
      [[unlikely]] {
    return InvalidExpression("Cannot create {} predicate inclusive a value",
                             ::iceberg::ToString(op));
  }
  if (value.IsNaN()) [[unlikely]] {
    return InvalidExpression(
        "Invalid expression literal: NaN, use isNaN or notNaN instead");
  }
  return std::unique_ptr<UnboundPredicateImpl<B>>(
      new UnboundPredicateImpl<B>(op, std::move(term), std::move(value)));
}

template <typename B>
Result<std::unique_ptr<UnboundPredicateImpl<B>>> UnboundPredicateImpl<B>::Make(
    Expression::Operation op, std::shared_ptr<UnboundTerm<B>> term,
    std::vector<Literal> values) {
  if (!term) [[unlikely]] {
    return InvalidExpression("UnboundPredicate cannot have null term");
  }
  if (values.empty() &&
      (op == Expression::Operation::kIn || op == Expression::Operation::kNotIn)) {
    return InvalidExpression("Cannot create {} predicate without a value",
                             ::iceberg::ToString(op));
  }
  return std::unique_ptr<UnboundPredicateImpl<B>>(
      new UnboundPredicateImpl<B>(op, std::move(term), std::move(values)));
}

template <typename B>
UnboundPredicateImpl<B>::UnboundPredicateImpl(Expression::Operation op,
                                              std::shared_ptr<UnboundTerm<B>> term)
    : BASE(op, std::move(term)) {
  ICEBERG_DCHECK(BASE::term() != nullptr, "UnboundPredicate cannot have null term");
}

template <typename B>
UnboundPredicateImpl<B>::UnboundPredicateImpl(Expression::Operation op,
                                              std::shared_ptr<UnboundTerm<B>> term,
                                              Literal value)
    : BASE(op, std::move(term)), values_{std::move(value)} {
  ICEBERG_DCHECK(BASE::term() != nullptr, "UnboundPredicate cannot have null term");
}

template <typename B>
UnboundPredicateImpl<B>::UnboundPredicateImpl(Expression::Operation op,
                                              std::shared_ptr<UnboundTerm<B>> term,
                                              std::vector<Literal> values)
    : BASE(op, std::move(term)), values_(std::move(values)) {
  ICEBERG_DCHECK(BASE::term() != nullptr, "UnboundPredicate cannot have null term");
}

template <typename B>
UnboundPredicateImpl<B>::~UnboundPredicateImpl() = default;

namespace {

bool UnboundTermEqual(const Term& lhs, const Term& rhs) {
  if (!lhs.is_unbound() || !rhs.is_unbound() || lhs.kind() != rhs.kind()) {
    return false;
  }

  switch (lhs.kind()) {
    case Term::Kind::kReference: {
      const auto& lhs_ref = internal::checked_cast<const NamedReference&>(lhs);
      const auto& rhs_ref = internal::checked_cast<const NamedReference&>(rhs);
      return lhs_ref.name() == rhs_ref.name();
    }
    case Term::Kind::kTransform: {
      const auto& lhs_transform = internal::checked_cast<const UnboundTransform&>(lhs);
      const auto& rhs_transform = internal::checked_cast<const UnboundTransform&>(rhs);
      return lhs_transform.reference()->name() == rhs_transform.reference()->name() &&
             *lhs_transform.transform() == *rhs_transform.transform();
    }
    case Term::Kind::kExtract:
      return false;
  }
  std::unreachable();
}

}  // namespace

template <typename B>
std::string UnboundPredicateImpl<B>::ToString() const {
  auto invalid_predicate_string = [](Expression::Operation op) {
    return std::format("Invalid predicate: operation = {}", ::iceberg::ToString(op));
  };

  const auto& term = *BASE::term();
  const auto op = BASE::op();

  switch (op) {
    case Expression::Operation::kIsNull:
      return std::format("is_null({})", term);
    case Expression::Operation::kNotNull:
      return std::format("not_null({})", term);
    case Expression::Operation::kIsNan:
      return std::format("is_nan({})", term);
    case Expression::Operation::kNotNan:
      return std::format("not_nan({})", term);
    case Expression::Operation::kLt:
      return values_.size() == 1 ? std::format("{} < {}", term, values_[0])
                                 : invalid_predicate_string(op);
    case Expression::Operation::kLtEq:
      return values_.size() == 1 ? std::format("{} <= {}", term, values_[0])
                                 : invalid_predicate_string(op);
    case Expression::Operation::kGt:
      return values_.size() == 1 ? std::format("{} > {}", term, values_[0])
                                 : invalid_predicate_string(op);
    case Expression::Operation::kGtEq:
      return values_.size() == 1 ? std::format("{} >= {}", term, values_[0])
                                 : invalid_predicate_string(op);
    case Expression::Operation::kEq:
      return values_.size() == 1 ? std::format("{} == {}", term, values_[0])
                                 : invalid_predicate_string(op);
    case Expression::Operation::kNotEq:
      return values_.size() == 1 ? std::format("{} != {}", term, values_[0])
                                 : invalid_predicate_string(op);
    case Expression::Operation::kStartsWith:
      return values_.size() == 1 ? std::format("{} startsWith {}", term, values_[0])
                                 : invalid_predicate_string(op);
    case Expression::Operation::kNotStartsWith:
      return values_.size() == 1 ? std::format("{} notStartsWith {}", term, values_[0])
                                 : invalid_predicate_string(op);
    case Expression::Operation::kIn:
      return std::format("{} in {}", term, values_);
    case Expression::Operation::kNotIn:
      return std::format("{} not in {}", term, values_);
    default:
      return invalid_predicate_string(op);
  }
}

template <typename B>
bool UnboundPredicateImpl<B>::Equals(const Expression& other) const {
  if (!other.is_unbound_predicate()) {
    return false;
  }

  if (BASE::op() != other.op()) {
    return false;
  }

  const auto* other_pred = dynamic_cast<const UnboundPredicate*>(&other);
  if (other_pred == nullptr) {
    return false;
  }
  return UnboundTermEqual(unbound_term(), other_pred->unbound_term()) &&
         std::ranges::equal(literals(), other_pred->literals());
}

template <typename B>
Result<std::shared_ptr<Expression>> UnboundPredicateImpl<B>::Negate() const {
  ICEBERG_ASSIGN_OR_RAISE(auto negated_op, ::iceberg::Negate(BASE::op()));
  ICEBERG_ASSIGN_OR_RAISE(auto inverse,
                          UnboundPredicateImpl::Make(negated_op, BASE::term(), values_));
  if (!IsRangeComparison(BASE::op())) {
    return inverse;
  }
  // Range comparisons reject null, but their boolean negation accepts it.
  ICEBERG_ASSIGN_OR_RAISE(
      auto is_null,
      UnboundPredicateImpl::Make(Expression::Operation::kIsNull, BASE::term()));
  return Or::MakeFolded(std::move(is_null), std::move(inverse));
}

template <typename B>
Result<std::shared_ptr<Expression>> UnboundPredicateImpl<B>::Bind(
    const Schema& schema, bool case_sensitive) const {
  ICEBERG_ASSIGN_OR_RAISE(auto bound_term, BASE::term()->Bind(schema, case_sensitive));

  if (values_.empty()) {
    return BindUnaryOperation(schema, std::move(bound_term));
  }

  if (!bound_term->type()->is_primitive()) {
    return InvalidExpression("Cannot bind {} predicate to non-primitive type {}",
                             BASE::op(), *bound_term->type());
  }

  if (BASE::op() == Expression::Operation::kIn ||
      BASE::op() == Expression::Operation::kNotIn) {
    return BindInOperation(std::move(bound_term));
  }

  return BindLiteralOperation(schema, std::move(bound_term));
}

namespace {

bool IsFloatingType(TypeId type) {
  return type == TypeId::kFloat || type == TypeId::kDouble;
}

bool StartsWith(const Literal& lhs, const Literal& rhs) {
  const auto& lhs_value = lhs.value();
  const auto& rhs_value = rhs.value();
  if (std::holds_alternative<std::string>(lhs_value) &&
      std::holds_alternative<std::string>(rhs_value)) {
    return std::get<std::string>(lhs_value).starts_with(std::get<std::string>(rhs_value));
  }
  return false;
}

/// \brief Returns true if all ancestors of the field with the given ID are required.
///
/// A required field can still produce null values if it is nested in an optional struct,
/// list, or map.
Result<bool> AllAncestorsAreRequired(const Schema& schema, int32_t field_id) {
  auto id_to_parent = IndexParents(schema);
  auto parent_it = id_to_parent.find(field_id);
  while (parent_it != id_to_parent.end()) {
    ICEBERG_ASSIGN_OR_RAISE(auto parent, schema.FindFieldById(parent_it->second));
    if (!parent.has_value()) {
      return InvalidSchema("Cannot find parent field {} of field {}", parent_it->second,
                           field_id);
    }
    if (parent.value().get().optional()) {
      return false;
    }
    parent_it = id_to_parent.find(parent_it->second);
  }
  return true;
}

Result<std::shared_ptr<Expression>> BindNotNull(const Schema& schema,
                                                std::shared_ptr<BoundTerm> term) {
  // A required field can still be null if a parent is optional.
  if (!term->MayProduceNull()) {
    ICEBERG_ASSIGN_OR_RAISE(
        bool all_ancestors_required,
        AllAncestorsAreRequired(schema, term->reference()->field_id()));
    if (all_ancestors_required) {
      return Expressions::AlwaysTrue();
    }
  }
  if (term->type()->type_id() == TypeId::kUnknown) {
    return Expressions::AlwaysFalse();
  }
  return BoundUnaryPredicate::Make(Expression::Operation::kNotNull, std::move(term));
}

template <typename Range>
BoundSetPredicate::LiteralSet PredicateSet(const Range& values) {
  BoundSetPredicate::LiteralSet result;
  result.reserve(values.size());
  for (const auto& value : values) {
    result.insert(internal::PredicateValue(value));
  }
  return result;
}

}  // namespace

template <typename B>
Result<std::shared_ptr<Expression>> UnboundPredicateImpl<B>::BindUnaryOperation(
    const Schema& schema, std::shared_ptr<B> bound_term) const {
  switch (BASE::op()) {
    case Expression::Operation::kIsNull: {
      if (!bound_term->MayProduceNull()) {
        ICEBERG_ASSIGN_OR_RAISE(
            bool all_ancestors_required,
            AllAncestorsAreRequired(schema, bound_term->reference()->field_id()));
        if (all_ancestors_required) {
          return Expressions::AlwaysFalse();
        }
      }
      if (bound_term->type()->type_id() == TypeId::kUnknown) {
        return Expressions::AlwaysTrue();
      }
      return BoundUnaryPredicate::Make(Expression::Operation::kIsNull,
                                       std::move(bound_term));
    }
    case Expression::Operation::kNotNull:
      return BindNotNull(schema, std::move(bound_term));
    case Expression::Operation::kIsNan:
    case Expression::Operation::kNotNan:
      if (!IsFloatingType(bound_term->type()->type_id())) {
        return InvalidExpression("{} cannot be used with a non-floating-point column",
                                 BASE::op());
      }
      return BoundUnaryPredicate::Make(BASE::op(), std::move(bound_term));

    default:
      return InvalidExpression("Operation must be IS_NULL, NOT_NULL, IS_NAN, or NOT_NAN");
  }
}

template <typename B>
Result<std::shared_ptr<Expression>> UnboundPredicateImpl<B>::BindLiteralOperation(
    const Schema& schema, std::shared_ptr<B> bound_term) const {
  if (BASE::op() == Expression::Operation::kStartsWith ||
      BASE::op() == Expression::Operation::kNotStartsWith) {
    if (bound_term->type()->type_id() != TypeId::kString) {
      return InvalidExpression(
          "Term for STARTS_WITH or NOT_STARTS_WITH must produce a string: {}: {}",
          *bound_term, *bound_term->type());
    }
  }

  if (values_.size() != 1) {
    return InvalidExpression("Literal operation requires a single value but got {}",
                             values_.size());
  }

  ICEBERG_ASSIGN_OR_RAISE(auto literal,
                          values_[0].CastTo(internal::checked_pointer_cast<PrimitiveType>(
                              bound_term->type())));

  if (literal.IsNull()) {
    return InvalidExpression("Invalid value for conversion to type {}: {} ({})",
                             *bound_term->type(), literal.ToString(), *literal.type());
  } else if (literal.IsAboveMax()) {
    switch (BASE::op()) {
      case Expression::Operation::kLt:
      case Expression::Operation::kLtEq:
        // All non-null values match, but null still fails the comparison.
        return BindNotNull(schema, std::move(bound_term));
      case Expression::Operation::kNotEq:
        return Expressions::AlwaysTrue();
      case Expression::Operation::kGt:
      case Expression::Operation::kGtEq:
      case Expression::Operation::kEq:
        return Expressions::AlwaysFalse();
      default:
        break;
    }
  } else if (literal.IsBelowMin()) {
    switch (BASE::op()) {
      case Expression::Operation::kGt:
      case Expression::Operation::kGtEq:
        // All non-null values match, but null still fails the comparison.
        return BindNotNull(schema, std::move(bound_term));
      case Expression::Operation::kNotEq:
        return Expressions::AlwaysTrue();
      case Expression::Operation::kLt:
      case Expression::Operation::kLtEq:
      case Expression::Operation::kEq:
        return Expressions::AlwaysFalse();
      default:
        break;
    }
  }

  // TODO(gangwu): translate truncate(col) == value to startsWith(value)
  return BoundLiteralPredicate::Make(BASE::op(), std::move(bound_term),
                                     std::move(literal));
}

template <typename B>
Result<std::shared_ptr<Expression>> UnboundPredicateImpl<B>::BindInOperation(
    std::shared_ptr<B> bound_term) const {
  std::vector<Literal> converted_literals;
  for (const auto& literal : values_) {
    auto primitive_type =
        internal::checked_pointer_cast<PrimitiveType>(bound_term->type());
    ICEBERG_ASSIGN_OR_RAISE(auto converted, literal.CastTo(primitive_type));
    if (converted.IsNull()) {
      return InvalidExpression("Invalid value for conversion to type {}: {} ({})",
                               *bound_term->type(), literal.ToString(), *literal.type());
    }
    // Filter out literals that are out of range after conversion.
    if (!converted.IsBelowMin() && !converted.IsAboveMax()) {
      converted_literals.push_back(std::move(converted));
    }
  }

  // If no valid literals remain after conversion and filtering
  if (converted_literals.empty()) {
    switch (BASE::op()) {
      case Expression::Operation::kIn:
        return Expressions::AlwaysFalse();
      case Expression::Operation::kNotIn:
        return Expressions::AlwaysTrue();
      default:
        return InvalidExpression("Operation must be IN or NOT_IN");
    }
  }

  // If only one unique literal remains, convert to equality/inequality
  if (converted_literals.size() == 1) {
    const auto& single_literal = converted_literals[0];
    switch (BASE::op()) {
      case Expression::Operation::kIn:
        return BoundLiteralPredicate::Make(Expression::Operation::kEq,
                                           std::move(bound_term), single_literal);

      case Expression::Operation::kNotIn:
        return BoundLiteralPredicate::Make(Expression::Operation::kNotEq,
                                           std::move(bound_term), single_literal);

      default:
        return InvalidExpression("Operation must be IN or NOT_IN");
    }
  }

  // Multiple literals - create a set predicate
  return BoundSetPredicate::Make(BASE::op(), std::move(bound_term),
                                 std::span<const Literal>(converted_literals));
}

// BoundPredicate implementation
BoundPredicate::BoundPredicate(Expression::Operation op, std::shared_ptr<BoundTerm> term)
    : Predicate<BoundTerm>(op, std::move(term)) {
  ICEBERG_DCHECK(term_ != nullptr, "BoundPredicate cannot have null term");
}

BoundPredicate::~BoundPredicate() = default;

Result<Literal> BoundPredicate::Evaluate(const StructLike& data) const {
  ICEBERG_ASSIGN_OR_RAISE(auto eval_result, term_->Evaluate(data));
  ICEBERG_ASSIGN_OR_RAISE(auto test_result, Test(eval_result));
  return Literal::Boolean(test_result);
}

// BoundUnaryPredicate implementation
Result<std::unique_ptr<BoundUnaryPredicate>> BoundUnaryPredicate::Make(
    Expression::Operation op, std::shared_ptr<BoundTerm> term) {
  if (!term) [[unlikely]] {
    return InvalidExpression("BoundUnaryPredicate cannot have null term");
  }
  return std::unique_ptr<BoundUnaryPredicate>(
      new BoundUnaryPredicate(op, std::move(term)));
}

BoundUnaryPredicate::BoundUnaryPredicate(Expression::Operation op,
                                         std::shared_ptr<BoundTerm> term)
    : BoundPredicate(op, std::move(term)) {
  ICEBERG_DCHECK(term_ != nullptr, "BoundUnaryPredicate cannot have null term");
}

BoundUnaryPredicate::~BoundUnaryPredicate() = default;

Result<bool> BoundUnaryPredicate::Test(const Literal& literal) const {
  switch (op()) {
    case Expression::Operation::kIsNull:
      return literal.IsNull();
    case Expression::Operation::kNotNull:
      return !literal.IsNull();
    case Expression::Operation::kIsNan:
      return literal.IsNaN();
    case Expression::Operation::kNotNan:
      return !literal.IsNaN();
    default:
      return InvalidExpression("Invalid operation for BoundUnaryPredicate: {}", op());
  }
}

Result<std::shared_ptr<Expression>> BoundUnaryPredicate::Negate() const {
  ICEBERG_ASSIGN_OR_RAISE(auto negated_op, ::iceberg::Negate(op()));
  return BoundUnaryPredicate::Make(negated_op, term_);
}

bool BoundUnaryPredicate::Equals(const Expression& other) const {
  if (op() != other.op()) {
    return false;
  }

  if (const auto* other_pred = dynamic_cast<const BoundUnaryPredicate*>(&other);
      other_pred) {
    return term_->Equals(*other_pred->term());
  }

  return false;
}

std::string BoundUnaryPredicate::ToString() const {
  switch (op()) {
    case Expression::Operation::kIsNull:
      return std::format("is_null({})", *term());
    case Expression::Operation::kNotNull:
      return std::format("not_null({})", *term());
    case Expression::Operation::kIsNan:
      return std::format("is_nan({})", *term());
    case Expression::Operation::kNotNan:
      return std::format("not_nan({})", *term());
    default:
      return std::format("Invalid unary predicate: operation = {}", op());
  }
}

// BoundLiteralPredicate implementation
Result<std::unique_ptr<BoundLiteralPredicate>> BoundLiteralPredicate::Make(
    Expression::Operation op, std::shared_ptr<BoundTerm> term, Literal literal) {
  if (!term) [[unlikely]] {
    return InvalidExpression("BoundLiteralPredicate cannot have null term");
  }
  return std::unique_ptr<BoundLiteralPredicate>(
      new BoundLiteralPredicate(op, std::move(term), std::move(literal)));
}

BoundLiteralPredicate::BoundLiteralPredicate(Expression::Operation op,
                                             std::shared_ptr<BoundTerm> term,
                                             Literal literal)
    : BoundPredicate(op, std::move(term)), literal_(std::move(literal)) {
  ICEBERG_DCHECK(term_ != nullptr, "BoundLiteralPredicate cannot have null term");
  if (literal_.IsNaN()) {
    literal_ = internal::PredicateValue(literal_);
  }
}

BoundLiteralPredicate::~BoundLiteralPredicate() = default;

Result<bool> BoundLiteralPredicate::Test(const Literal& input) const {
  const auto& value = internal::PredicateValue(input);
  switch (op()) {
    case Expression::Operation::kLt:
      return value < literal_;
    case Expression::Operation::kLtEq:
      return value <= literal_;
    case Expression::Operation::kGt:
      return value > literal_;
    case Expression::Operation::kGtEq:
      return value >= literal_;
    case Expression::Operation::kEq:
      return value == literal_;
    case Expression::Operation::kNotEq:
      return value != literal_;
    case Expression::Operation::kStartsWith:
      return StartsWith(value, literal_);
    case Expression::Operation::kNotStartsWith:
      return !StartsWith(value, literal_);
    default:
      return InvalidExpression("Invalid operation for BoundLiteralPredicate: {}", op());
  }
}

Result<std::shared_ptr<Expression>> BoundLiteralPredicate::Negate() const {
  ICEBERG_ASSIGN_OR_RAISE(auto negated_op, ::iceberg::Negate(op()));
  ICEBERG_ASSIGN_OR_RAISE(auto inverse,
                          BoundLiteralPredicate::Make(negated_op, term_, literal_));
  if (!IsRangeComparison(op())) {
    return inverse;
  }
  // A required leaf can still produce null through an optional ancestor.
  ICEBERG_ASSIGN_OR_RAISE(
      auto is_null, BoundUnaryPredicate::Make(Expression::Operation::kIsNull, term_));
  return Or::MakeFolded(std::move(is_null), std::move(inverse));
}

bool BoundLiteralPredicate::Equals(const Expression& other) const {
  const auto* other_pred = dynamic_cast<const BoundLiteralPredicate*>(&other);
  if (!other_pred) {
    return false;
  }

  if (op() == other.op()) {
    if (term_->Equals(*other_pred->term())) {
      // because the term is equivalent, the literal must have the same type
      return literal_ == other_pred->literal();
    }
  }

  static const std::unordered_set<TypeId> kIntegralTypes = {
      TypeId::kInt,         TypeId::kLong,         TypeId::kDate,
      TypeId::kTime,        TypeId::kTimestamp,    TypeId::kTimestampTz,
      TypeId::kTimestampNs, TypeId::kTimestampTzNs};

  if (kIntegralTypes.contains(term_->type()->type_id()) &&
      term_->Equals(*other_pred->term())) {
    auto get_long = [](const Literal& lit) -> std::optional<int64_t> {
      const auto& val = lit.value();
      if (std::holds_alternative<int32_t>(val)) {
        return std::get<int32_t>(val);
      } else if (std::holds_alternative<int64_t>(val)) {
        return std::get<int64_t>(val);
      }
      return std::nullopt;
    };

    auto this_val = get_long(literal_);
    auto other_val = get_long(other_pred->literal());
    if (this_val && other_val) {
      switch (op()) {
        case Expression::Operation::kLt:
          // < 6 is equivalent to <= 5
          return other_pred->op() == Expression::Operation::kLtEq &&
                 *this_val == *other_val + 1;
        case Expression::Operation::kLtEq:
          // <= 5 is equivalent to < 6
          return other_pred->op() == Expression::Operation::kLt &&
                 *this_val == *other_val - 1;
        case Expression::Operation::kGt:
          // > 5 is equivalent to >= 6
          return other_pred->op() == Expression::Operation::kGtEq &&
                 *this_val == *other_val - 1;
        case Expression::Operation::kGtEq:
          // >= 6 is equivalent to > 5
          return other_pred->op() == Expression::Operation::kGt &&
                 *this_val == *other_val + 1;
        default:
          return false;
      }
    }
  }

  return false;
}

std::string BoundLiteralPredicate::ToString() const {
  switch (op()) {
    case Expression::Operation::kLt:
      return std::format("{} < {}", *term(), literal());
    case Expression::Operation::kLtEq:
      return std::format("{} <= {}", *term(), literal());
    case Expression::Operation::kGt:
      return std::format("{} > {}", *term(), literal());
    case Expression::Operation::kGtEq:
      return std::format("{} >= {}", *term(), literal());
    case Expression::Operation::kEq:
      return std::format("{} == {}", *term(), literal());
    case Expression::Operation::kNotEq:
      return std::format("{} != {}", *term(), literal());
    case Expression::Operation::kStartsWith:
      return std::format("{} startsWith \"{}\"", *term(), literal());
    case Expression::Operation::kNotStartsWith:
      return std::format("{} notStartsWith \"{}\"", *term(), literal());
    case Expression::Operation::kIn:
      return std::format("{} in ({})", *term(), literal());
    case Expression::Operation::kNotIn:
      return std::format("{} not in ({})", *term(), literal());
    default:
      return std::format("Invalid literal predicate: operation = {}", op());
  }
}

// BoundSetPredicate implementation
Result<std::unique_ptr<BoundSetPredicate>> BoundSetPredicate::Make(
    Expression::Operation op, std::shared_ptr<BoundTerm> term,
    std::span<const Literal> literals) {
  if (!term) [[unlikely]] {
    return InvalidExpression("BoundSetPredicate cannot have null term");
  }
  return std::unique_ptr<BoundSetPredicate>(
      new BoundSetPredicate(op, std::move(term), literals));
}

Result<std::unique_ptr<BoundSetPredicate>> BoundSetPredicate::Make(
    Expression::Operation op, std::shared_ptr<BoundTerm> term, LiteralSet value_set) {
  if (!term) [[unlikely]] {
    return InvalidExpression("BoundSetPredicate cannot have null term");
  }
  return std::unique_ptr<BoundSetPredicate>(
      new BoundSetPredicate(op, std::move(term), std::move(value_set)));
}

BoundSetPredicate::BoundSetPredicate(Expression::Operation op,
                                     std::shared_ptr<BoundTerm> term,
                                     std::span<const Literal> literals)
    : BoundPredicate(op, std::move(term)), value_set_(PredicateSet(literals)) {
  ICEBERG_DCHECK(term_ != nullptr, "BoundSetPredicate cannot have null term");
}

BoundSetPredicate::BoundSetPredicate(Expression::Operation op,
                                     std::shared_ptr<BoundTerm> term,
                                     LiteralSet value_set)
    : BoundPredicate(op, std::move(term)), value_set_(std::move(value_set)) {
  ICEBERG_DCHECK(term_ != nullptr, "BoundSetPredicate cannot have null term");
  if (IsFloatingType(term_->type()->type_id()) &&
      std::ranges::any_of(value_set_, &Literal::IsNaN)) {
    value_set_ = PredicateSet(value_set_);
  }
}

BoundSetPredicate::~BoundSetPredicate() = default;

Result<bool> BoundSetPredicate::Test(const Literal& value) const {
  switch (op()) {
    case Expression::Operation::kIn:
      return value_set_.contains(internal::PredicateValue(value));
    case Expression::Operation::kNotIn:
      return !value_set_.contains(internal::PredicateValue(value));
    default:
      return InvalidExpression("Invalid operation for BoundSetPredicate: {}", op());
  }
}

Result<std::shared_ptr<Expression>> BoundSetPredicate::Negate() const {
  ICEBERG_ASSIGN_OR_RAISE(auto negated_op, ::iceberg::Negate(op()));
  return BoundSetPredicate::Make(negated_op, term_, value_set_);
}

bool BoundSetPredicate::Equals(const Expression& other) const {
  if (op() != other.op()) {
    return false;
  }

  if (const auto* other_pred = dynamic_cast<const BoundSetPredicate*>(&other);
      other_pred) {
    return term_->Equals(*other_pred->term()) && value_set_ == other_pred->value_set_;
  }

  return false;
}

std::string BoundSetPredicate::ToString() const {
  switch (op()) {
    case Expression::Operation::kIn:
      return std::format("{} in {}", *term(), FormatRange(value_set_, ", ", "(", ")"));
    case Expression::Operation::kNotIn:
      return std::format("{} not in {}", *term(),
                         FormatRange(value_set_, ", ", "(", ")"));
    default:
      return std::format("Invalid set predicate: operation = {}", op());
  }
}

// Explicit template instantiations
template class Predicate<UnboundTerm<BoundReference>>;
template class Predicate<UnboundTerm<BoundTransform>>;
template class Predicate<BoundTerm>;

template class UnboundPredicateImpl<BoundReference>;
template class UnboundPredicateImpl<BoundTransform>;

}  // namespace iceberg
