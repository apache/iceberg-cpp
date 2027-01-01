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

# The AWS KMS client links the system AWS SDK's kms component. The AWS SDK that
# Arrow bundles for S3 does not include it.
set(ICEBERG_KMS_AWS_LIBS aws-cpp-sdk-kms aws-cpp-sdk-core)

add_iceberg_lib(iceberg_kms
                SOURCES
                aws_key_management_client.cc
                SHARED_LINK_LIBS
                iceberg_shared
                SHARED_PRIVATE_LINK_LIBS
                ${ICEBERG_KMS_AWS_LIBS}
                STATIC_LINK_LIBS
                iceberg_static
                STATIC_INSTALL_INTERFACE_LIBS
                iceberg::iceberg_static
                SHARED_INSTALL_INTERFACE_LIBS
                iceberg::iceberg_shared)

if(TARGET iceberg_kms_static)
  target_link_libraries(iceberg_kms_static PRIVATE ${ICEBERG_KMS_AWS_LIBS})
endif()

iceberg_install_all_headers(iceberg/kms)
