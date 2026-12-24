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

if(NOT ICEBERG_BUILD_BUNDLE OR NOT ICEBERG_BUILD_REST)
  message(FATAL_ERROR "iceberg-cli requires ICEBERG_BUILD_BUNDLE and ICEBERG_BUILD_REST")
endif()

add_executable(iceberg-cli
               config.cc
               iceberg_cli.cc
               options.cc
               output.cc
               scan.cc)
target_include_directories(iceberg-cli PRIVATE "${PROJECT_SOURCE_DIR}")
target_link_libraries(iceberg-cli
                      PRIVATE "$<IF:$<TARGET_EXISTS:iceberg_bundle_static>,iceberg_bundle_static,iceberg_bundle_shared>"
                              "$<IF:$<TARGET_EXISTS:iceberg_rest_static>,iceberg_rest_static,iceberg_rest_shared>"
                              nlohmann_json::nlohmann_json)
install(TARGETS iceberg-cli RUNTIME DESTINATION ${ICEBERG_INSTALL_BINDIR})
