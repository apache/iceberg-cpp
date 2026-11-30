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

#include "iceberg/test/allocation_failure.h"

#include <cstdlib>
#include <new>

namespace iceberg::test {
namespace {

thread_local ScopedAllocationFailure* active_failure = nullptr;

}  // namespace

ScopedAllocationFailure::~ScopedAllocationFailure() { Disarm(); }

void ScopedAllocationFailure::Arm(size_t minimum_size, size_t maximum_size) {
  minimum_size_ = minimum_size;
  maximum_size_ = maximum_size;
  failed_allocation_size_ = 0;
  active_failure = this;
}

void ScopedAllocationFailure::Disarm() {
  if (active_failure == this) {
    active_failure = nullptr;
  }
}

bool FailAllocation(size_t size) noexcept {
  if (active_failure == nullptr) {
    return false;
  }
  if (size < active_failure->minimum_size_ || size > active_failure->maximum_size_) {
    return false;
  }
  active_failure->failed_allocation_size_ = size;
  active_failure = nullptr;
  return true;
}

}  // namespace iceberg::test

void* operator new(std::size_t size) {
  if (iceberg::test::FailAllocation(size)) {
    throw std::bad_alloc();
  }
  if (void* memory = std::malloc(size == 0 ? 1 : size)) {
    return memory;
  }
  throw std::bad_alloc();
}

void* operator new[](std::size_t size) { return ::operator new(size); }

void* operator new(std::size_t size, const std::nothrow_t&) noexcept {
  try {
    return ::operator new(size);
  } catch (...) {
    return nullptr;
  }
}

void* operator new[](std::size_t size, const std::nothrow_t&) noexcept {
  return ::operator new(size, std::nothrow);
}

void operator delete(void* memory) noexcept { std::free(memory); }
void operator delete[](void* memory) noexcept { ::operator delete(memory); }
void operator delete(void* memory, std::size_t) noexcept { ::operator delete(memory); }
void operator delete[](void* memory, std::size_t) noexcept { ::operator delete(memory); }
void operator delete(void* memory, const std::nothrow_t&) noexcept {
  ::operator delete(memory);
}
void operator delete[](void* memory, const std::nothrow_t&) noexcept {
  ::operator delete(memory);
}
