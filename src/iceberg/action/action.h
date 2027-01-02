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

/// \file iceberg/action/action.h
/// \brief Base interface for explicitly executed maintenance actions.

#include <memory>

#include "iceberg/result.h"
#include "iceberg/type_fwd.h"
#include "iceberg/util/error_collector.h"

namespace iceberg::action {

/// \brief Execution context for a table action.
struct ActionContext {
  std::shared_ptr<Table> table;
};

/// \brief Base class for maintenance actions.
///
/// Derived classes implement their operation in DoExecute(). Each call to Execute()
/// uses the current configuration.
///
/// \tparam ResultT The value returned by a successful execution.
template <typename ResultT>
class Action : public ErrorCollector {
 public:
  /// \brief Release resources held by the action.
  ~Action() override = default;

  Action(const Action&) = delete;
  Action& operator=(const Action&) = delete;
  Action(Action&&) = delete;
  Action& operator=(Action&&) = delete;

  /// \brief Execute the configured operation.
  /// \return The operation result or the first recorded configuration error.
  [[nodiscard]] Result<ResultT> Execute() {
    if (has_errors()) {
      return unexpected<Error>(errors().front());
    }
    return DoExecute();
  }

 protected:
  Action() = default;

 private:
  virtual Result<ResultT> DoExecute() = 0;
};

}  // namespace iceberg::action
