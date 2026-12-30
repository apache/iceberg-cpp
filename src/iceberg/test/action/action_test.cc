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

#include "iceberg/action/action.h"

#include <type_traits>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "iceberg/test/matchers.h"

namespace iceberg::action {
namespace {

class CountingAction final : public Action<int> {
 public:
  explicit CountingAction(int& executions) : executions_(executions) {}

 private:
  Result<int> DoExecute() override { return ++executions_; }

  int& executions_;
};

static_assert(!std::is_copy_constructible_v<CountingAction>);
static_assert(!std::is_copy_assignable_v<CountingAction>);
static_assert(!std::is_move_constructible_v<CountingAction>);
static_assert(!std::is_move_assignable_v<CountingAction>);

TEST(ActionTest, ReturnsTheResultOfEachExecution) {
  int executions = 0;
  CountingAction action(executions);
  ICEBERG_UNWRAP_OR_FAIL(auto first, action.Execute());
  ICEBERG_UNWRAP_OR_FAIL(auto second, action.Execute());
  EXPECT_EQ(first, 1);
  EXPECT_EQ(second, 2);
  EXPECT_EQ(executions, 2);
}

TEST(ActionTest, PreservesConfigurationErrorAndSkipsExecution) {
  int executions = 0;
  CountingAction action(executions);
  action.AddError(InvalidArgument("invalid setting"));
  auto result = action.Execute();
  ASSERT_THAT(result, IsError(ErrorKind::kInvalidArgument));
  EXPECT_EQ(result.error().message, "invalid setting");
  EXPECT_EQ(executions, 0);
}

TEST(ActionTest, AbandoningAnActionDoesNotExecute) {
  int executions = 0;
  {
    CountingAction action(executions);
  }
  EXPECT_EQ(executions, 0);
}

}  // namespace
}  // namespace iceberg::action
