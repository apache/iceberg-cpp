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

#include "iceberg/util/task_group.h"

#include <exception>
#include <format>
#include <future>
#include <string>
#include <utility>

#include "iceberg/util/macros.h"

namespace iceberg::internal {

namespace {

Status AggregateTaskErrors(std::vector<Error> errors) {
  if (errors.empty()) {
    return {};
  }
  if (errors.size() == 1) {
    return ::iceberg::unexpected(std::move(errors.front()));
  }

  ErrorKind kind = errors.front().kind;
  std::string message = std::format("Task group failed with {} errors:", errors.size());
  for (const auto& error : errors) {
    message += std::format("\n  - {}", error.message);
  }
  return ::iceberg::unexpected(Error{.kind = kind, .message = std::move(message)});
}

Result<std::future<Status>> SubmitTask(Executor& executor, FnOnce<Status()> task) {
  // Submitting may throw, for example when allocating the promise or inside
  // Executor::Submit. Report it as an error so that the caller still waits for tasks
  // that were accepted earlier, which may reference its state.
  try {
    std::promise<Status> promise;
    auto future = promise.get_future();

    ExecutorTask executor_task(
        [promise = std::move(promise), task = std::move(task)]() mutable {
          // An executor may run the task inline, so an exception from the task itself
          // must not escape either. It is converted to an error on the waiting thread,
          // where reporting it may allocate.
          try {
            promise.set_value(std::move(task)());
          } catch (...) {
            promise.set_exception(std::current_exception());
          }
        });

    ICEBERG_RETURN_UNEXPECTED(executor.Submit(std::move(executor_task)));
    return future;
  } catch (const std::exception& e) {
    return UnknownError("Failed to submit task: {}", e.what());
  } catch (...) {
    return UnknownError("Failed to submit task: unknown exception");
  }
}

}  // namespace

Status RunTasksSingleThreaded(std::vector<FnOnce<Status()>> tasks) {
  std::vector<Error> errors;
  for (auto& task : tasks) {
    auto status = std::move(task)();
    if (!status.has_value()) {
      errors.push_back(std::move(status.error()));
    }
  }
  return AggregateTaskErrors(std::move(errors));
}

Status RunTasksParallel(Executor& executor, std::vector<FnOnce<Status()>> tasks) {
  std::vector<std::future<Status>> futures;
  futures.reserve(tasks.size());

  // Accepted tasks may reference the caller's state, so wait for all of them before
  // returning, also when collecting errors below throws.
  struct WaitForAll {
    std::vector<std::future<Status>>& futures;
    ~WaitForAll() {
      for (auto& future : futures) {
        if (future.valid()) {
          future.wait();
        }
      }
    }
  } wait_for_all{futures};

  std::vector<Error> errors;
  for (auto& task : tasks) {
    auto future = SubmitTask(executor, std::move(task));
    if (!future.has_value()) {
      errors.push_back(std::move(future.error()));
      continue;
    }
    futures.push_back(std::move(future.value()));
  }

  for (auto& future : futures) {
    // An executor may drop an accepted task, for example on shutdown, which breaks
    // its promise. Report that as an error and keep waiting for the other tasks.
    Status status;
    try {
      status = future.get();
    } catch (const std::future_error& e) {
      // A task dropped by its executor breaks its promise. A task can also rethrow a
      // broken promise of another future, so the failure is not attributed to the
      // executor.
      if (e.code() == std::make_error_code(std::future_errc::broken_promise)) {
        status = UnknownError("Task did not complete: {}", e.what());
      } else {
        status = UnknownError("Task threw: {}", e.what());
      }
    } catch (const std::exception& e) {
      status = UnknownError("Task threw: {}", e.what());
    } catch (...) {
      status = UnknownError("Task threw an unknown exception");
    }
    if (!status.has_value()) {
      errors.push_back(std::move(status.error()));
    }
  }

  return AggregateTaskErrors(std::move(errors));
}

}  // namespace iceberg::internal
