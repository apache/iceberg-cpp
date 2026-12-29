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
/// AWS KMS client, built on the AWS SDK for C++.
///
/// This is the only built-in KMS client. Java also ships Google Cloud KMS and Azure
/// Key Vault clients, built on those clouds' SDKs; here they would need
/// google-cloud-cpp and azure-sdk-for-cpp, which iceberg-cpp does not depend on.
/// Register a client backed by those SDKs with KmsRegistry::Register instead.

#include <memory>
#include <string>
#include <string_view>
#include <unordered_map>

#include "iceberg/encryption/key_management_client.h"
#include "iceberg/kms/iceberg_kms_export.h"

namespace Aws {
struct SDKOptions;
}  // namespace Aws

namespace Aws::Auth {
class AWSCredentialsProvider;
}  // namespace Aws::Auth

namespace iceberg::kms {

/// \brief AWS KMS client (Java: org.apache.iceberg.aws.AwsKeyManagementClient).
///
/// WrapKey, UnwrapKey and GenerateKey call the KMS Encrypt, Decrypt and
/// GenerateDataKey APIs. The wrapping key ID is a KMS key ID, key ARN, alias name or
/// alias ARN. Properties, as in Java:
/// - `client.region`: the AWS region; default: the AWS SDK's region resolution;
/// - `kms.endpoint`: endpoint override, for KMS-compatible services;
/// - `kms.encryption-algorithm-spec`: default SYMMETRIC_DEFAULT;
/// - `kms.data-key-spec`: key spec of GenerateKey, default AES_256.
///
/// Credentials come from the AWS SDK default credential provider chain, which
/// refreshes them, unless a provider is passed to the constructor. Java selects a
/// custom provider by class name (`client.credentials-provider`); pass an
/// Aws::Auth::AWSCredentialsProvider instead.
///
/// The AWS SDK must be initialized while clients exist. Call InitializeAwsSdk to choose
/// its options and FinalizeAwsSdk to shut it down; otherwise the first client
/// initializes it with DefaultAwsSdkOptions and it stays initialized until the process
/// exits.
class ICEBERG_KMS_EXPORT AwsKeyManagementClient : public KeyManagementClient {
 public:
  static constexpr std::string_view kClientRegion = "client.region";
  static constexpr std::string_view kKmsEndpoint = "kms.endpoint";
  static constexpr std::string_view kKmsEncryptionAlgorithmSpec =
      "kms.encryption-algorithm-spec";
  static constexpr std::string_view kKmsEncryptionAlgorithmSpecDefault =
      "SYMMETRIC_DEFAULT";
  static constexpr std::string_view kKmsDataKeySpec = "kms.data-key-spec";
  static constexpr std::string_view kKmsDataKeySpecDefault = "AES_256";

  /// \brief Create a client that uses the AWS SDK default credential provider chain.
  AwsKeyManagementClient();

  /// \brief Create a client that signs requests with `credentials_provider`.
  explicit AwsKeyManagementClient(
      std::shared_ptr<Aws::Auth::AWSCredentialsProvider> credentials_provider);

  ~AwsKeyManagementClient() override;

  Status Initialize(
      const std::unordered_map<std::string, std::string>& properties) override;
  Result<std::vector<uint8_t>> WrapKey(std::span<const uint8_t> key,
                                       std::string_view wrapping_key_id) override;
  Result<std::vector<uint8_t>> UnwrapKey(std::span<const uint8_t> wrapped_key,
                                         std::string_view wrapping_key_id) override;
  bool SupportsKeyGeneration() const override { return true; }
  Result<GeneratedKey> GenerateKey(std::string_view wrapping_key_id) override;

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

/// \brief The AWS SDK options a client uses when it initializes the AWS SDK itself.
///
/// These enable RFC 3986 compliant URI encoding, as Arrow's S3 filesystem does.
ICEBERG_KMS_EXPORT Aws::SDKOptions DefaultAwsSdkOptions();

/// \brief Initialize the AWS SDK for AWS KMS clients with `options`.
///
/// The AWS SDK applies the options of only the first Aws::InitAPI call in a process
/// (later calls only count references), so call this before anything else uses the
/// SDK. An application that also uses Arrow's S3 filesystem and wants Arrow's SDK
/// options should call arrow::fs::InitializeS3 first. Fails if the SDK was already
/// initialized here, by this call or by a client, or after FinalizeAwsSdk.
ICEBERG_KMS_EXPORT Status InitializeAwsSdk(const Aws::SDKOptions& options);

/// \brief Release the AWS SDK reference taken for AWS KMS clients (Aws::ShutdownAPI).
///
/// Fails while any AwsKeyManagementClient exists. Afterwards no client can be
/// initialized again. Does nothing if the SDK was not initialized for KMS clients.
ICEBERG_KMS_EXPORT Status FinalizeAwsSdk();

/// \brief Register AwsKeyManagementClient in KmsRegistry as `aws`.
///
/// Also done at static initialization when this library is linked. A static archive
/// link may drop that initializer when nothing else references this library, so call
/// this explicitly when `encryption.kms-type=aws` is not found.
ICEBERG_KMS_EXPORT void RegisterAwsKeyManagementClient();

}  // namespace iceberg::kms
