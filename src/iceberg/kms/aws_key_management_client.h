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

/// \file iceberg/kms/aws_key_management_client.h
/// AWS KMS client registration and SDK lifecycle.

#include "iceberg/encryption/key_management_client.h"
#include "iceberg/kms/iceberg_kms_export.h"

namespace iceberg::kms {

/// \brief Initialize the AWS SDK for KMS with RFC 3986 compliant URI encoding.
///
/// The first AWS KMS client does this automatically. Fails if the SDK was already
/// initialized for KMS or after FinalizeAwsSdk. The SDK uses only the first
/// caller's options. To use Arrow's options, create the Iceberg S3 FileIO first
/// and finalize S3 last.
ICEBERG_KMS_EXPORT Status InitializeAwsSdk();

/// \brief Release the AWS SDK reference taken for KMS.
///
/// Destroy all AWS KMS clients first. Call this on the initializing thread before
/// process exit, even after automatic initialization. Does nothing if KMS never
/// initialized the SDK. After shutdown, KMS cannot be initialized again.
ICEBERG_KMS_EXPORT Status FinalizeAwsSdk();

/// \brief Register the AWS KMS client as `aws` in KmsRegistry.
///
/// Registration also runs when this library is loaded. Call explicitly before
/// KmsRegistry::Load if the linker might discard the unreferenced library.
/// The client uses the AWS SDK default credential provider chain. A wrapping
/// key may be specified by key ID, key ARN, alias name or alias ARN.
/// Supported catalog properties include
/// - `client.region`: the AWS region, resolved by the SDK if omitted
/// - `kms.endpoint`: endpoint override for KMS-compatible services
/// - `kms.encryption-algorithm-spec`: default SYMMETRIC_DEFAULT
/// - `kms.data-key-spec`: key spec for GenerateKey, default AES_256
ICEBERG_KMS_EXPORT void RegisterAwsKeyManagementClient();

}  // namespace iceberg::kms
