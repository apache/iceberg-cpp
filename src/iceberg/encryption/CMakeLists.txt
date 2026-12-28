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

iceberg_install_all_headers(iceberg/encryption
                            PATTERN
                            encrypted_file.h
                            encrypted_files.h
                            encrypted_key.h
                            encrypting_file_io.h
                            encryption_key_metadata.h
                            encryption_manager.h
                            key_management_client.h
                            standard_key_metadata.h
                            type_fwd.h)
if(ICEBERG_BUILD_BUNDLE)
  iceberg_install_all_headers(iceberg/encryption
                              PATTERN
                              encryption_register.h
                              HEADER_GROUP
                              ICEBERG_PUBLIC_HEADERS_BUNDLE)
  if(ICEBERG_ENCRYPTION)
    iceberg_install_all_headers(iceberg/encryption
                                PATTERN
                                aes_gcm_stream.h
                                encryption_util.h
                                in_memory_kms.h
                                standard_encryption_manager.h
                                HEADER_GROUP
                                ICEBERG_PUBLIC_HEADERS_ENCRYPTION)
  endif()
endif()
