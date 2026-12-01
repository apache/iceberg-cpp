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

#include <cstddef>
#include <limits>

namespace iceberg::test {

// Fails one ordinary C++ allocation on the calling thread. Link
// allocation_failure.cc only into the test executable that needs it.
class ScopedAllocationFailure {
 public:
  ScopedAllocationFailure() = default;
  ~ScopedAllocationFailure();
  ScopedAllocationFailure(const ScopedAllocationFailure&) = delete;
  ScopedAllocationFailure& operator=(const ScopedAllocationFailure&) = delete;

  // Fail the next allocation within the inclusive byte-size range. Failure
  // disarms the allocator so error reporting can still allocate.
  void Arm(size_t minimum_size = 0,
           size_t maximum_size = std::numeric_limits<size_t>::max());
  void Disarm();
  size_t failed_allocation_size() const { return failed_allocation_size_; }

 private:
  friend bool FailAllocation(size_t size) noexcept;
  size_t minimum_size_ = 0;
  size_t maximum_size_ = std::numeric_limits<size_t>::max();
  size_t failed_allocation_size_ = 0;
};

}  // namespace iceberg::test
