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

#include "iceberg/kms/aws_key_management_client.h"

#include <mutex>
#include <utility>

#include <aws/core/Aws.h>
#include <aws/core/Globals.h>
#include <aws/core/auth/AWSCredentialsProviderChain.h>
#include <aws/core/utils/EnumParseOverflowContainer.h>
#include <aws/core/utils/memory/stl/AWSString.h>
#include <aws/kms/KMSClient.h>
#include <aws/kms/model/DataKeySpec.h>
#include <aws/kms/model/DecryptRequest.h>
#include <aws/kms/model/EncryptRequest.h>
#include <aws/kms/model/EncryptionAlgorithmSpec.h>
#include <aws/kms/model/GenerateDataKeyRequest.h>

#include "iceberg/util/macros.h"

namespace iceberg::kms {

namespace {

void EnsureAwsSdkInitialized() {
  // Aws::InitAPI is reference counted, so this coexists with other users of the SDK
  // (the REST catalog's SigV4 signer, Arrow's S3 filesystem). It is never shut down:
  // clients may live until static destruction.
  static std::once_flag once;
  std::call_once(once, [] {
    static Aws::SDKOptions options;
    Aws::InitAPI(options);
  });
}

std::string_view PropertyOr(
    const std::unordered_map<std::string, std::string>& properties, std::string_view name,
    std::string_view default_value) {
  auto it = properties.find(std::string(name));
  return it == properties.end() ? default_value : std::string_view(it->second);
}

Aws::Utils::ByteBuffer ToByteBuffer(std::span<const uint8_t> bytes) {
  return {bytes.data(), bytes.size()};
}

std::vector<uint8_t> ToBytes(const Aws::Utils::ByteBuffer& buffer) {
  return {buffer.GetUnderlyingData(), buffer.GetUnderlyingData() + buffer.GetLength()};
}

// The SDK's enum mappers return a hashed overflow value, not NOT_SET, for names they
// do not know.
template <typename Enum>
bool IsKnownEnumValue(Enum value) {
  return value != Enum::NOT_SET && Aws::GetEnumOverflowContainer()
                                       ->RetrieveOverflow(static_cast<int>(value))
                                       .empty();
}

template <typename Outcome>
auto ToError(const Outcome& outcome, std::string_view operation,
             std::string_view wrapping_key_id) {
  const auto& error = outcome.GetError();
  return IOError("AWS KMS {} with key {} failed: {}: {}", operation, wrapping_key_id,
                 error.GetExceptionName().c_str(), error.GetMessage().c_str());
}

}  // namespace

struct AwsKeyManagementClient::Impl {
  std::shared_ptr<Aws::Auth::AWSCredentialsProvider> credentials_provider;
  std::unique_ptr<Aws::KMS::KMSClient> client;
  Aws::KMS::Model::EncryptionAlgorithmSpec encryption_algorithm_spec;
  Aws::KMS::Model::DataKeySpec data_key_spec;

  Status CheckInitialized() const {
    if (client == nullptr) {
      return Invalid("AwsKeyManagementClient is not initialized");
    }
    return {};
  }
};

AwsKeyManagementClient::AwsKeyManagementClient() : AwsKeyManagementClient(nullptr) {}

AwsKeyManagementClient::AwsKeyManagementClient(
    std::shared_ptr<Aws::Auth::AWSCredentialsProvider> credentials_provider)
    : impl_(std::make_unique<Impl>()) {
  EnsureAwsSdkInitialized();
  impl_->credentials_provider = std::move(credentials_provider);
}

AwsKeyManagementClient::~AwsKeyManagementClient() = default;

Status AwsKeyManagementClient::Initialize(
    const std::unordered_map<std::string, std::string>& properties) {
  auto algorithm_name = PropertyOr(properties, kKmsEncryptionAlgorithmSpec,
                                   kKmsEncryptionAlgorithmSpecDefault);
  auto algorithm =
      Aws::KMS::Model::EncryptionAlgorithmSpecMapper::GetEncryptionAlgorithmSpecForName(
          Aws::String(algorithm_name));
  if (!IsKnownEnumValue(algorithm)) {
    return InvalidArgument("Invalid {}: {}", kKmsEncryptionAlgorithmSpec, algorithm_name);
  }
  auto key_spec_name = PropertyOr(properties, kKmsDataKeySpec, kKmsDataKeySpecDefault);
  auto key_spec = Aws::KMS::Model::DataKeySpecMapper::GetDataKeySpecForName(
      Aws::String(key_spec_name));
  if (!IsKnownEnumValue(key_spec)) {
    return InvalidArgument("Invalid {}: {}", kKmsDataKeySpec, key_spec_name);
  }

  Aws::KMS::KMSClientConfiguration config;
  if (auto region = PropertyOr(properties, kClientRegion, ""); !region.empty()) {
    config.region = Aws::String(region);
  }
  if (auto endpoint = PropertyOr(properties, kKmsEndpoint, ""); !endpoint.empty()) {
    config.endpointOverride = Aws::String(endpoint);
  }

  auto credentials_provider = impl_->credentials_provider;
  if (credentials_provider == nullptr) {
    credentials_provider =
        std::make_shared<Aws::Auth::DefaultAWSCredentialsProviderChain>();
  }
  impl_->client =
      std::make_unique<Aws::KMS::KMSClient>(credentials_provider,
                                            /*endpointProvider=*/nullptr, config);
  impl_->encryption_algorithm_spec = algorithm;
  impl_->data_key_spec = key_spec;
  return {};
}

Result<std::vector<uint8_t>> AwsKeyManagementClient::WrapKey(
    std::span<const uint8_t> key, std::string_view wrapping_key_id) {
  ICEBERG_RETURN_UNEXPECTED(impl_->CheckInitialized());
  Aws::KMS::Model::EncryptRequest request;
  request.SetKeyId(Aws::String(wrapping_key_id));
  request.SetEncryptionAlgorithm(impl_->encryption_algorithm_spec);
  request.SetPlaintext(ToByteBuffer(key));
  auto outcome = impl_->client->Encrypt(request);
  if (!outcome.IsSuccess()) {
    return ToError(outcome, "Encrypt", wrapping_key_id);
  }
  return ToBytes(outcome.GetResult().GetCiphertextBlob());
}

Result<std::vector<uint8_t>> AwsKeyManagementClient::UnwrapKey(
    std::span<const uint8_t> wrapped_key, std::string_view wrapping_key_id) {
  ICEBERG_RETURN_UNEXPECTED(impl_->CheckInitialized());
  Aws::KMS::Model::DecryptRequest request;
  request.SetKeyId(Aws::String(wrapping_key_id));
  request.SetEncryptionAlgorithm(impl_->encryption_algorithm_spec);
  request.SetCiphertextBlob(ToByteBuffer(wrapped_key));
  auto outcome = impl_->client->Decrypt(request);
  if (!outcome.IsSuccess()) {
    return ToError(outcome, "Decrypt", wrapping_key_id);
  }
  return ToBytes(outcome.GetResult().GetPlaintext());
}

Result<KeyManagementClient::GeneratedKey> AwsKeyManagementClient::GenerateKey(
    std::string_view wrapping_key_id) {
  ICEBERG_RETURN_UNEXPECTED(impl_->CheckInitialized());
  Aws::KMS::Model::GenerateDataKeyRequest request;
  request.SetKeyId(Aws::String(wrapping_key_id));
  request.SetKeySpec(impl_->data_key_spec);
  auto outcome = impl_->client->GenerateDataKey(request);
  if (!outcome.IsSuccess()) {
    return ToError(outcome, "GenerateDataKey", wrapping_key_id);
  }
  const auto& result = outcome.GetResult();
  return GeneratedKey{.key = ToBytes(result.GetPlaintext()),
                      .wrapped_key = ToBytes(result.GetCiphertextBlob())};
}

void RegisterAwsKeyManagementClient() {
  KmsRegistry::Register(std::string(KmsRegistry::kKmsTypeAws),
                        []() -> Result<std::unique_ptr<KeyManagementClient>> {
                          return std::make_unique<AwsKeyManagementClient>();
                        });
}

namespace {

[[maybe_unused]] const bool kAwsKeyManagementClientRegistered = []() {
  RegisterAwsKeyManagementClient();
  return true;
}();

}  // namespace

}  // namespace iceberg::kms
