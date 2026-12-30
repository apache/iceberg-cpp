# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

# Google Benchmark is resolved in cmake_modules/IcebergThirdpartyToolchain.cmake.

function(add_iceberg_benchmark name)
  add_executable(${name} ${name}.cc)
  target_link_libraries(${name}
                        PRIVATE "$<IF:$<TARGET_EXISTS:iceberg_static>,iceberg_static,iceberg_shared>"
                                "$<IF:$<TARGET_EXISTS:benchmark::benchmark>,benchmark::benchmark,benchmark>"
  )
endfunction()

add_iceberg_benchmark(benchmark_smoke)
add_iceberg_benchmark(metrics_evaluator_benchmark)
add_iceberg_benchmark(mumbling_bitmap_benchmark)

if(ICEBERG_BUILD_BUNDLE)
  add_executable(partitions_table_benchmark partitions_table_benchmark.cc)
  target_link_libraries(partitions_table_benchmark
                        PRIVATE "$<IF:$<TARGET_EXISTS:iceberg_bundle_static>,iceberg_bundle_static,iceberg_bundle_shared>"
                                "$<IF:$<TARGET_EXISTS:benchmark::benchmark>,benchmark::benchmark,benchmark>"
  )
endif()

# Reads real Parquet tables, so it needs the bundle.
if(ICEBERG_BUILD_BUNDLE AND UNIX)
  add_executable(parallel_scan_benchmark parallel_scan_benchmark.cc)
  target_link_libraries(parallel_scan_benchmark
                        PRIVATE "$<IF:$<TARGET_EXISTS:iceberg_bundle_static>,iceberg_bundle_static,iceberg_bundle_shared>"
  )
endif()
