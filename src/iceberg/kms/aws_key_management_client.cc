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

#include <cstddef>
#include <mutex>
#include <utility>

#include <aws/core/Aws.h>
#include <aws/core/Globals.h>
#include <aws/core/auth/AWSCredentialsProviderChain.h>
#include <aws/core/utils/EnumParseOverflowContainer.h>
#include <aws/core/utils/memory/stl/AWSString.h>
#include <aws/kms/KMSClient.h>
#include <aws/kms/KMSEndpointProvider.h>
#include <aws/kms/model/DataKeySpec.h>
#include <aws/kms/model/DecryptRequest.h>
#include <aws/kms/model/EncryptRequest.h>
#include <aws/kms/model/EncryptionAlgorithmSpec.h>
#include <aws/kms/model/GenerateDataKeyRequest.h>

#include "iceberg/util/macros.h"

namespace iceberg::kms {

namespace {

// Tracks the AWS SDK reference that AWS KMS clients hold, so that FinalizeAwsSdk can
// release it once no client is left.
class AwsSdkLifecycle {
 public:
  static AwsSdkLifecycle& Instance() {
    // Never destroyed: clients may outlive function-local statics.
    static auto* instance = new AwsSdkLifecycle();
    return *instance;
  }

  Status Initialize(const Aws::SDKOptions& options) {
    std::lock_guard lock(mutex_);
    ICEBERG_RETURN_UNEXPECTED(CheckNotFinalized());
    if (initialized_) {
      return Invalid("AWS SDK is already initialized for AWS KMS clients");
    }
    InitApi(options);
    return {};
  }

  Status Finalize() {
    std::lock_guard lock(mutex_);
    if (!initialized_) {
      return {};
    }
    if (client_count_ != 0) {
      return Invalid("Cannot finalize the AWS SDK while {} AWS KMS client(s) exist",
                     client_count_);
    }
    Aws::ShutdownAPI(options_);
    initialized_ = false;
    finalized_ = true;
    return {};
  }

  // Called by each client; initializes the SDK with default options if needed.
  Status AcquireClient() {
    std::lock_guard lock(mutex_);
    ICEBERG_RETURN_UNEXPECTED(CheckNotFinalized());
    if (!initialized_) {
      InitApi(DefaultAwsSdkOptions());
    }
    ++client_count_;
    return {};
  }

  void ReleaseClient() {
    std::lock_guard lock(mutex_);
    --client_count_;
  }

 private:
  AwsSdkLifecycle() = default;

  Status CheckNotFinalized() const {
    if (finalized_) {
      return Invalid("AWS SDK has been finalized for AWS KMS clients");
    }
    return {};
  }

  void InitApi(const Aws::SDKOptions& options) {
    options_ = options;
    Aws::InitAPI(options_);
    initialized_ = true;
  }

  std::mutex mutex_;
  Aws::SDKOptions options_;   // guarded by mutex_
  bool initialized_ = false;  // guarded by mutex_
  bool finalized_ = false;    // guarded by mutex_
  size_t client_count_ = 0;   // guarded by mutex_
};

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

// A response can succeed without the fields we need, e.g. an empty JSON object from a
// KMS-compatible endpoint.
Result<std::vector<uint8_t>> RequireBytes(const Aws::Utils::ByteBuffer& buffer,
                                          std::string_view field,
                                          std::string_view operation,
                                          std::string_view wrapping_key_id) {
  if (buffer.GetLength() == 0) {
    return IOError("AWS KMS {} with key {} returned no {}", operation, wrapping_key_id,
                   field);
  }
  return ToBytes(buffer);
}

size_t DataKeyLength(Aws::KMS::Model::DataKeySpec spec) {
  return spec == Aws::KMS::Model::DataKeySpec::AES_128 ? 16 : 32;
}

}  // namespace

struct AwsKeyManagementClient::Impl {
  Status sdk_status;
  std::shared_ptr<Aws::Auth::AWSCredentialsProvider> credentials_provider;
  std::unique_ptr<Aws::KMS::KMSClient> client;
  Aws::KMS::Model::EncryptionAlgorithmSpec encryption_algorithm_spec;
  Aws::KMS::Model::DataKeySpec data_key_spec;

  ~Impl() {
    // Destroy the SDK client before the SDK can be shut down.
    client.reset();
    credentials_provider.reset();
    if (sdk_status.has_value()) {
      AwsSdkLifecycle::Instance().ReleaseClient();
    }
  }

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
  impl_->sdk_status = AwsSdkLifecycle::Instance().AcquireClient();
  impl_->credentials_provider = std::move(credentials_provider);
}

AwsKeyManagementClient::~AwsKeyManagementClient() = default;

Status AwsKeyManagementClient::Initialize(
    const std::unordered_map<std::string, std::string>& properties) {
  ICEBERG_RETURN_UNEXPECTED(impl_->sdk_status);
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
  // AWS SDK releases before 1.11.262 do not substitute a default for a null endpoint
  // provider, and every request then fails.
  impl_->client = std::make_unique<Aws::KMS::KMSClient>(
      credentials_provider, std::make_shared<Aws::KMS::Endpoint::KMSEndpointProvider>(),
      config);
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
  return RequireBytes(outcome.GetResult().GetCiphertextBlob(), "CiphertextBlob",
                      "Encrypt", wrapping_key_id);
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
  return RequireBytes(outcome.GetResult().GetPlaintext(), "Plaintext", "Decrypt",
                      wrapping_key_id);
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
  ICEBERG_ASSIGN_OR_RAISE(auto key, RequireBytes(result.GetPlaintext(), "Plaintext",
                                                 "GenerateDataKey", wrapping_key_id));
  if (key.size() != DataKeyLength(impl_->data_key_spec)) {
    return IOError(
        "AWS KMS GenerateDataKey with key {} returned a {}-byte key for {}",
        wrapping_key_id, key.size(),
        Aws::KMS::Model::DataKeySpecMapper::GetNameForDataKeySpec(impl_->data_key_spec)
            .c_str());
  }
  ICEBERG_ASSIGN_OR_RAISE(auto wrapped_key,
                          RequireBytes(result.GetCiphertextBlob(), "CiphertextBlob",
                                       "GenerateDataKey", wrapping_key_id));
  return GeneratedKey{.key = std::move(key), .wrapped_key = std::move(wrapped_key)};
}

Aws::SDKOptions DefaultAwsSdkOptions() {
  Aws::SDKOptions options;
  options.httpOptions.compliantRfc3986Encoding = true;
  return options;
}

Status InitializeAwsSdk(const Aws::SDKOptions& options) {
  return AwsSdkLifecycle::Instance().Initialize(options);
}

Status FinalizeAwsSdk() { return AwsSdkLifecycle::Instance().Finalize(); }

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
