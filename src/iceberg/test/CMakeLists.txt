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

# GoogleTest is resolved in cmake_modules/IcebergThirdpartyToolchain.cmake.

set(ICEBERG_TEST_RESOURCES "${CMAKE_SOURCE_DIR}/src/iceberg/test/resources")

# Conformance fixtures from apache/iceberg-verification, pinned as a git submodule.
if(ICEBERG_BUILD_VERIFICATION_TESTS)
  set(ICEBERG_VERIFICATION_DIR
      "${PROJECT_SOURCE_DIR}/testing/iceberg-verification"
      CACHE PATH "Path to an apache/iceberg-verification checkout")
  # The path is pasted into a C string literal, so turn Windows backslashes into
  # forward slashes, which would otherwise read as escape sequences.
  cmake_path(SET ICEBERG_VERIFICATION_DIR "${ICEBERG_VERIFICATION_DIR}")
  if(NOT IS_DIRECTORY "${ICEBERG_VERIFICATION_DIR}/table-spec")
    message(FATAL_ERROR "ICEBERG_BUILD_VERIFICATION_TESTS is ON but no "
                        "iceberg-verification fixtures were found at "
                        "${ICEBERG_VERIFICATION_DIR}. Run `git submodule update --init "
                        "testing/iceberg-verification` or set ICEBERG_VERIFICATION_DIR.")
  endif()
endif()

configure_file("test_config.h.in" "test_config.h")

# vcpkg's z-applocal POST_BUILD copies dependency DLLs into this shared test
# directory. Ninja appends that command to the link recipe, so a link pool of
# depth 1 also serializes the copies. Parallel copies fail with a file lock
# (https://github.com/apache/iceberg-cpp/issues/944).
if(WIN32 AND CMAKE_GENERATOR MATCHES "Ninja")
  set_property(GLOBAL APPEND PROPERTY JOB_POOLS test_link_job_pool=1)
  set(CMAKE_JOB_POOL_LINK test_link_job_pool)
endif()

function(add_iceberg_test test_name)
  set(options USE_BUNDLE USE_DATA)
  set(oneValueArgs)
  set(multiValueArgs SOURCES)
  cmake_parse_arguments(ARG
                        "${options}"
                        "${oneValueArgs}"
                        "${multiValueArgs}"
                        ${ARGN})

  add_executable(${test_name})
  target_include_directories(${test_name} PRIVATE "${CMAKE_BINARY_DIR}/iceberg/test/")

  target_sources(${test_name} PRIVATE ${ARG_SOURCES})

  if(ARG_USE_BUNDLE)
    target_link_libraries(${test_name}
                          PRIVATE "$<IF:$<TARGET_EXISTS:iceberg_bundle_static>,iceberg_bundle_static,iceberg_bundle_shared>"
                                  GTest::gmock_main)
  elseif(ARG_USE_DATA)
    target_link_libraries(${test_name}
                          PRIVATE "$<IF:$<TARGET_EXISTS:iceberg_data_static>,iceberg_data_static,iceberg_data_shared>"
                                  GTest::gmock_main)
  else()
    target_link_libraries(${test_name}
                          PRIVATE "$<IF:$<TARGET_EXISTS:iceberg_static>,iceberg_static,iceberg_shared>"
                                  GTest::gmock_main)
  endif()

  if(MSVC_TOOLCHAIN)
    # /Zc:preprocessor: conforming preprocessor for the __VA_OPT__ in the logging
    # macros (MSVC's traditional preprocessor rejects it).
    target_compile_options(${test_name} PRIVATE /bigobj /Zc:preprocessor)
  endif()

  add_test(NAME ${test_name} COMMAND ${test_name})
endfunction()

add_iceberg_test(schema_test
                 SOURCES
                 assign_id_visitor_test.cc
                 content_stats_util_test.cc
                 name_mapping_test.cc
                 partition_field_test.cc
                 partition_spec_test.cc
                 partition_value_test.cc
                 schema_field_test.cc
                 schema_test.cc
                 schema_util_test.cc
                 sort_field_test.cc
                 sort_order_test.cc
                 transform_human_string_test.cc
                 transform_test.cc
                 type_test.cc)

add_iceberg_test(table_test
                 SOURCES
                 catalog_util_test.cc
                 location_provider_test.cc
                 metrics_config_test.cc
                 metrics_reporter_test.cc
                 metrics_test.cc
                 scan_task_planning_test.cc
                 snapshot_summary_builder_test.cc
                 snapshot_test.cc
                 snapshot_util_test.cc
                 table_metadata_builder_test.cc
                 table_requirement_test.cc
                 table_requirements_test.cc
                 table_test.cc
                 table_update_test.cc)

add_iceberg_test(logging_test
                 SOURCES
                 cerr_logger_test.cc
                 log_level_test.cc
                 logger_test.cc
                 loggers_test.cc
                 macros_active_level_test.cc
                 macros_test.cc
                 spdlog_logger_test.cc)

add_iceberg_test(expression_test
                 SOURCES
                 aggregate_test.cc
                 expression_json_test.cc
                 expression_test.cc
                 expression_visitor_test.cc
                 inclusive_metrics_evaluator_test.cc
                 inclusive_metrics_evaluator_with_transform_test.cc
                 literal_test.cc
                 manifest_evaluator_test.cc
                 predicate_test.cc
                 projections_test.cc
                 residual_evaluator_test.cc
                 strict_metrics_evaluator_test.cc)

add_iceberg_test(encryption_test
                 SOURCES
                 encryption_manager_test.cc
                 encrypting_file_io_test.cc
                 kms_test.cc
                 standard_key_metadata_test.cc)

add_iceberg_test(json_serde_test
                 SOURCES
                 json_serde_test.cc
                 metadata_serde_test.cc
                 schema_json_test.cc)

if(ICEBERG_BUILD_VERIFICATION_TESTS)
  add_iceberg_test(verification_test
                   SOURCES
                   verification/partition_transforms_verification_test.cc
                   verification/schema_verification_test.cc
                   verification/types_verification_test.cc
                   verification/verification_util.cc)
endif()

add_iceberg_test(scheduled_executor_test SOURCES scheduled_executor_test.cc)
set_tests_properties(scheduled_executor_test PROPERTIES TIMEOUT 60)

add_iceberg_test(view_metadata_test
                 SOURCES
                 view_metadata_test.cc
                 view_metadata_json_test.cc
                 view_properties_test.cc)

add_iceberg_test(util_test
                 USE_DATA
                 SOURCES
                 base64_test.cc
                 bin_packing_test.cc
                 bucket_util_test.cc
                 cache_test.cc
                 config_test.cc
                 content_file_util_test.cc
                 data_file_set_test.cc
                 decimal_test.cc
                 endian_test.cc
                 error_macros_test.cc
                 expected_test.cc
                 file_io_test.cc
                 formatter_test.cc
                 stream_test.cc
                 lazy_test.cc
                 location_util_test.cc
                 math_util_internal_test.cc
                 metadata_cache_test.cc
                 mumbling_bitmap_test.cc
                 executor_util_test.cc
                 roaring_position_bitmap_test.cc
                 position_delete_index_test.cc
                 position_delete_range_consumer_test.cc
                 property_util_test.cc
                 resolving_file_io_test.cc
                 retry_util_test.cc
                 string_util_test.cc
                 struct_like_set_test.cc
                 task_group_test.cc
                 temporal_util_test.cc
                 transform_util_test.cc
                 truncate_util_test.cc
                 url_encoder_test.cc
                 uuid_test.cc
                 visit_type_test.cc)

add_iceberg_test(puffin_test
                 USE_DATA
                 SOURCES
                 puffin_format_test.cc
                 puffin_json_test.cc
                 puffin_reader_writer_test.cc
                 theta_sketch_test.cc)

if(ICEBERG_BUILD_BUNDLE)
  add_iceberg_test(avro_test
                   USE_BUNDLE
                   SOURCES
                   avro_data_test.cc
                   avro_test.cc
                   avro_schema_test.cc
                   avro_stream_test.cc)

  add_iceberg_test(arrow_test
                   USE_BUNDLE
                   SOURCES
                   arrow_io_test.cc
                   arrow_test.cc
                   gzip_decompress_test.cc
                   metadata_io_test.cc
                   struct_like_test.cc)

  if(ICEBERG_S3)
    add_iceberg_test(file_io_test USE_BUNDLE SOURCES arrow_s3_file_io_test.cc)
  endif()

  add_iceberg_test(catalog_test USE_BUNDLE SOURCES in_memory_catalog_test.cc)

  add_iceberg_test(metadata_table_test
                   USE_BUNDLE
                   SOURCES
                   inspect/files_table_test.cc
                   inspect/history_table_test.cc
                   inspect/manifests_table_test.cc
                   inspect/metadata_partition_util_test.cc
                   inspect/metadata_snapshot_scan_test.cc
                   inspect/metadata_table_test.cc
                   inspect/partitions_table_test.cc
                   inspect/refs_table_test.cc
                   inspect/snapshots_table_test.cc)

  add_iceberg_test(eval_expr_test
                   USE_BUNDLE
                   SOURCES
                   eval_expr_test.cc
                   evaluator_test.cc)

  add_iceberg_test(manifest_test
                   USE_BUNDLE
                   SOURCES
                   delete_file_index_test.cc
                   manifest_group_test.cc
                   manifest_list_versions_test.cc
                   manifest_merge_manager_test.cc
                   manifest_reader_stats_test.cc
                   manifest_reader_test.cc
                   manifest_writer_versions_test.cc
                   rolling_manifest_writer_test.cc)

  add_iceberg_test(parquet_test
                   USE_BUNDLE
                   SOURCES
                   metrics_test_base.cc
                   parquet_bloom_row_group_filter_test.cc
                   parquet_data_test.cc
                   parquet_row_group_filter_test.cc
                   parquet_metrics_test.cc
                   parquet_schema_test.cc
                   parquet_test.cc
                   row_number_reader_test.cc)
  if(ICEBERG_ENCRYPTION)
    target_sources(parquet_test PRIVATE parquet_encryption_test.cc)
  endif()

  if(ICEBERG_ENCRYPTION)
    add_iceberg_test(crypto_test
                     USE_BUNDLE
                     SOURCES
                     aes_gcm_test.cc
                     encryption_read_test.cc
                     standard_encryption_manager_test.cc)
  endif()

  add_iceberg_test(scan_test
                   USE_BUNDLE
                   SOURCES
                   arrow_batch_sizer_test.cc
                   file_scan_task_test.cc
                   incremental_append_scan_test.cc
                   incremental_changelog_scan_test.cc
                   parallel_scan_reader_test.cc
                   parallel_table_scan_test.cc
                   scan_planning_metrics_test.cc
                   table_scan_test.cc)
  # Bound regressions where planning and reading share a bounded executor.
  set_tests_properties(scan_test PROPERTIES TIMEOUT 180)

  # Allocation replacement must reach the reader's allocations. With a static
  # library they are resolved by the test executable on every platform.
  if(TARGET iceberg_data_static)
    target_sources(scan_test PRIVATE allocation_failure.cc)
    target_compile_definitions(scan_test PRIVATE ICEBERG_TEST_ALLOCATION_FAILURE)
  endif()

  add_iceberg_test(table_update_test
                   USE_BUNDLE
                   SOURCES
                   cherry_pick_operation_test.cc
                   delete_files_test.cc
                   expire_snapshots_test.cc
                   fast_append_test.cc
                   manifest_filter_manager_test.cc
                   merge_append_test.cc
                   merging_snapshot_update_test.cc
                   name_mapping_update_test.cc
                   rewrite_files_test.cc
                   rewrite_manifests_test.cc
                   row_delta_test.cc
                   snapshot_manager_test.cc
                   transaction_test.cc
                   update_location_test.cc
                   update_partition_spec_test.cc
                   update_partition_statistics_test.cc
                   update_properties_test.cc
                   update_schema_test.cc
                   update_sort_order_test.cc
                   update_statistics_test.cc
                   overwrite_files_test.cc
                   reachable_file_util_test.cc
                   replace_partitions_test.cc)

  add_iceberg_test(data_test
                   USE_BUNDLE
                   SOURCES
                   arrow_c_data_util_test.cc
                   arrow_row_builder_test.cc
                   data_writer_test.cc
                   default_value_test.cc
                   delete_filter_test.cc
                   delete_loader_test.cc
                   dv_writer_test.cc
                   file_scan_task_reader_test.cc
                   literal_util_test.cc)

endif()

if(ICEBERG_BUILD_SQL_CATALOG
   AND ICEBERG_SQL_SQLITE
   AND ICEBERG_BUILD_BUNDLE)
  add_executable(sql_catalog_test)
  target_include_directories(sql_catalog_test PRIVATE "${CMAKE_BINARY_DIR}/iceberg/test/")
  target_sources(sql_catalog_test PRIVATE sql_catalog_test.cc)
  target_link_libraries(sql_catalog_test
                        PRIVATE iceberg_sql_catalog_static
                                "$<IF:$<TARGET_EXISTS:iceberg_bundle_static>,iceberg_bundle_static,iceberg_bundle_shared>"
                                GTest::gmock_main)
  if(MSVC_TOOLCHAIN)
    target_compile_options(sql_catalog_test PRIVATE /bigobj)
  endif()
  add_test(NAME sql_catalog_test COMMAND sql_catalog_test)
endif()

if(ICEBERG_BUILD_KMS)
  add_iceberg_test(aws_key_management_client_test SOURCES
                   aws_key_management_client_test.cc)
  if(TARGET iceberg_kms_static)
    target_link_libraries(aws_key_management_client_test PRIVATE iceberg_kms_static
                                                                 aws-cpp-sdk-core)
  else()
    # The HTTP mock and KMS client must share the same AWS SDK instance.
    target_sources(aws_key_management_client_test
                   PRIVATE ../kms/aws_key_management_client.cc)
    target_compile_definitions(aws_key_management_client_test PRIVATE ICEBERG_KMS_STATIC)
    target_link_libraries(aws_key_management_client_test PRIVATE aws-cpp-sdk-kms
                                                                 aws-cpp-sdk-core)
  endif()
endif()

if(ICEBERG_BUILD_REST)
  function(add_rest_iceberg_test test_name)
    set(options USE_BUNDLE)
    set(oneValueArgs)
    set(multiValueArgs SOURCES)
    cmake_parse_arguments(ARG
                          "${options}"
                          "${oneValueArgs}"
                          "${multiValueArgs}"
                          ${ARGN})

    add_executable(${test_name})
    target_include_directories(${test_name} PRIVATE "${CMAKE_BINARY_DIR}/iceberg/test/")
    target_sources(${test_name} PRIVATE ${ARG_SOURCES})
    target_link_libraries(${test_name} PRIVATE GTest::gmock_main iceberg_rest_static)
    if(ARG_USE_BUNDLE)
      target_link_libraries(${test_name}
                            PRIVATE "$<IF:$<TARGET_EXISTS:iceberg_bundle_static>,iceberg_bundle_static,iceberg_bundle_shared>"
      )
    endif()
    if(MSVC_TOOLCHAIN)
      target_compile_options(${test_name} PRIVATE /bigobj)
    endif()
    add_test(NAME ${test_name} COMMAND ${test_name})
  endfunction()

  if(ICEBERG_BUILD_BUNDLE)
    add_rest_iceberg_test(rest_arrow_file_io_test USE_BUNDLE SOURCES
                          rest_arrow_file_io_test.cc)
  endif()

  add_rest_iceberg_test(rest_catalog_test
                        SOURCES
                        auth_manager_test.cc
                        auth_session_cache_test.cc
                        catalog_properties_test.cc
                        error_handlers_test.cc
                        endpoint_test.cc
                        http_client_test.cc
                        rest_catalog_unit_test.cc
                        rest_file_io_test.cc
                        rest_json_serde_test.cc
                        rest_metrics_reporter_test.cc
                        rest_table_scan_test.cc
                        rest_util_test.cc)
  set_tests_properties(rest_catalog_test PROPERTIES TIMEOUT 120)

  if(ICEBERG_SIGV4)
    add_rest_iceberg_test(sigv4_auth_test SOURCES sigv4_auth_test.cc)
    target_link_libraries(sigv4_auth_test PRIVATE aws-cpp-sdk-core)
  endif()

  if(ICEBERG_BUILD_REST_INTEGRATION_TESTS)
    add_rest_iceberg_test(rest_catalog_integration_test
                          SOURCES
                          rest_catalog_integration_test.cc
                          util/cmd_util.cc
                          util/docker_compose_util.cc)
  endif()
endif()

if(ICEBERG_BUILD_HIVE)
  function(add_hive_iceberg_test test_name)
    set(options)
    set(oneValueArgs)
    set(multiValueArgs SOURCES)
    cmake_parse_arguments(ARG
                          "${options}"
                          "${oneValueArgs}"
                          "${multiValueArgs}"
                          ${ARGN})

    add_executable(${test_name})
    target_include_directories(${test_name} PRIVATE "${CMAKE_BINARY_DIR}/iceberg/test/")
    target_sources(${test_name} PRIVATE ${ARG_SOURCES})
    target_link_libraries(${test_name} PRIVATE GTest::gmock_main iceberg_hive_static)
    if(MSVC_TOOLCHAIN)
      target_compile_options(${test_name} PRIVATE /bigobj)
    endif()
    add_test(NAME ${test_name} COMMAND ${test_name})
  endfunction()

  add_hive_iceberg_test(hive_catalog_test
                        SOURCES
                        hive_schema_test.cc
                        hive_utils_test.cc
                        hms_client_test.cc)
endif()

if(ICEBERG_CXX20_COMPAT)
  # De-duplicate libraries only when the linker supports it, without changing
  # policies for other targets or requiring a newer CMake version.
  cmake_policy(PUSH)
  if(POLICY CMP0156)
    cmake_policy(SET CMP0156 NEW)
  endif()
  if(POLICY CMP0179)
    cmake_policy(SET CMP0179 NEW)
  endif()

  # Compile the public headers as a C++20 consumer. The list lives in
  # iceberg/cpp20_compatibility_internal.h, generated by
  # ci/scripts/generate_public_headers.py; headers of optional components are enabled
  # with the matching ICEBERG_PUBLIC_HEADERS_* macro.
  add_executable(cpp20_compatibility_test cpp20_compatibility_test.cc)
  set_target_properties(cpp20_compatibility_test
                        PROPERTIES CXX_STANDARD 20 CXX_STANDARD_REQUIRED ON CXX_EXTENSIONS
                                                                            OFF)
  target_link_libraries(cpp20_compatibility_test
                        PRIVATE "$<IF:$<TARGET_EXISTS:iceberg_static>,iceberg_static,iceberg_shared>"
                                "$<IF:$<TARGET_EXISTS:iceberg_data_static>,iceberg_data_static,iceberg_data_shared>"
  )
  if(ICEBERG_BUILD_BUNDLE)
    target_link_libraries(cpp20_compatibility_test
                          PRIVATE "$<IF:$<TARGET_EXISTS:iceberg_bundle_static>,iceberg_bundle_static,iceberg_bundle_shared>"
    )
    target_compile_definitions(cpp20_compatibility_test
                               PRIVATE ICEBERG_PUBLIC_HEADERS_BUNDLE)
    if(ICEBERG_ENCRYPTION)
      target_compile_definitions(cpp20_compatibility_test
                                 PRIVATE ICEBERG_PUBLIC_HEADERS_ENCRYPTION)
    endif()
  endif()
  if(ICEBERG_BUILD_REST)
    target_link_libraries(cpp20_compatibility_test
                          PRIVATE "$<IF:$<TARGET_EXISTS:iceberg_rest_static>,iceberg_rest_static,iceberg_rest_shared>"
    )
    target_compile_definitions(cpp20_compatibility_test
                               PRIVATE ICEBERG_PUBLIC_HEADERS_REST)
  endif()
  # The Hive and SQL catalog libraries are not linked: their build-time dependencies
  # (e.g. sqlpp23) require C++23 and would propagate cxx_std_23 to this target. Their
  # public headers only need the libraries' include directories and compile
  # definitions, so take just those.
  foreach(ICEBERG_HEADER_ONLY_COMPONENT IN ITEMS hive sql_catalog)
    string(TOUPPER "${ICEBERG_HEADER_ONLY_COMPONENT}" ICEBERG_HEADER_ONLY_COMPONENT_UPPER)
    if(NOT ICEBERG_BUILD_${ICEBERG_HEADER_ONLY_COMPONENT_UPPER})
      continue()
    endif()
    set(ICEBERG_HEADER_ONLY_TARGET
        "$<IF:$<TARGET_EXISTS:iceberg_${ICEBERG_HEADER_ONLY_COMPONENT}_static>,iceberg_${ICEBERG_HEADER_ONLY_COMPONENT}_static,iceberg_${ICEBERG_HEADER_ONLY_COMPONENT}_shared>"
    )
    target_include_directories(cpp20_compatibility_test
                               PRIVATE "$<TARGET_PROPERTY:${ICEBERG_HEADER_ONLY_TARGET},INTERFACE_INCLUDE_DIRECTORIES>"
    )
    target_compile_definitions(cpp20_compatibility_test
                               PRIVATE "$<TARGET_PROPERTY:${ICEBERG_HEADER_ONLY_TARGET},INTERFACE_COMPILE_DEFINITIONS>"
                                       ICEBERG_PUBLIC_HEADERS_${ICEBERG_HEADER_ONLY_COMPONENT_UPPER}
    )
  endforeach()
  if(MSVC_TOOLCHAIN)
    # /Zc:preprocessor: conforming preprocessor for the __VA_OPT__ in the logging macros.
    target_compile_options(cpp20_compatibility_test PRIVATE /bigobj /Zc:preprocessor)
  endif()
  add_test(NAME cpp20_compatibility_test COMMAND cpp20_compatibility_test)
  cmake_policy(POP)
endif()
