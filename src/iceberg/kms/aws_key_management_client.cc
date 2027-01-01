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
#include <initializer_list>
#include <memory>
#include <mutex>
#include <utility>

#include <aws/core/Aws.h>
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

Aws::SDKOptions DefaultAwsSdkOptions() {
  Aws::SDKOptions options;
  // Match Arrow S3's URI escaping when KMS initializes the shared SDK first.
  options.httpOptions.compliantRfc3986Encoding = true;
  return options;
}

// Tracks the AWS SDK reference that AWS KMS clients hold, so that FinalizeAwsSdk can
// release it once no client is left.
class AwsSdkLifecycle {
 public:
  static AwsSdkLifecycle& Instance() {
    // Never destroyed: clients may outlive function-local statics.
    static auto* instance = new AwsSdkLifecycle();
    return *instance;
  }

  Status Initialize() {
    std::lock_guard lock(mutex_);
    ICEBERG_RETURN_UNEXPECTED(CheckNotFinalized());
    if (options_) {
      return Invalid("AWS SDK is already initialized for AWS KMS clients");
    }
    InitApi();
    return {};
  }

  Status Finalize() {
    std::lock_guard lock(mutex_);
    if (!options_) {
      return {};
    }
    if (client_count_ != 0) {
      return Invalid("Cannot finalize the AWS SDK while {} AWS KMS client(s) exist",
                     client_count_);
    }
    Aws::ShutdownAPI(*options_);
    options_.reset();
    finalized_ = true;
    return {};
  }

  // Called by each client; initializes the SDK with default options if needed.
  Status AcquireClient() {
    std::lock_guard lock(mutex_);
    ICEBERG_RETURN_UNEXPECTED(CheckNotFinalized());
    if (!options_) {
      InitApi();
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

  void InitApi() {
    auto options = std::make_unique<Aws::SDKOptions>(DefaultAwsSdkOptions());
    Aws::InitAPI(*options);
    options_ = std::move(options);
  }

  std::mutex mutex_;
  std::unique_ptr<Aws::SDKOptions> options_;  // guarded by mutex_
  bool finalized_ = false;                    // guarded by mutex_
  size_t client_count_ = 0;                   // guarded by mutex_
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

// The SDK's name parsers accept unknown values via a global overflow map.
// Compare the full property with the SDK names of the supported values instead.
template <typename Enum>
Enum ParseSpec(std::string_view name, std::initializer_list<Enum> values, auto get_name) {
  for (auto value : values) {
    if (name == get_name(value)) {
      return value;
    }
  }
  return Enum::NOT_SET;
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
  const auto* data = buffer.GetUnderlyingData();
  return std::vector<uint8_t>(data, data + buffer.GetLength());
}

size_t DataKeyLength(Aws::KMS::Model::DataKeySpec spec) {
  return spec == Aws::KMS::Model::DataKeySpec::AES_128 ? 16 : 32;
}

class AwsKeyManagementClient final : public KeyManagementClient {
 public:
  ~AwsKeyManagementClient() override {
    // Destroy the SDK client before the SDK can be shut down.
    client_.reset();
    if (sdk_status_.has_value()) {
      AwsSdkLifecycle::Instance().ReleaseClient();
    }
  }

  Status Initialize(const KmsRegistry::Properties& properties) override;
  Result<std::vector<uint8_t>> WrapKey(std::span<const uint8_t> key,
                                       std::string_view wrapping_key_id) override;
  Result<std::vector<uint8_t>> UnwrapKey(std::span<const uint8_t> wrapped_key,
                                         std::string_view wrapping_key_id) override;
  bool SupportsKeyGeneration() const override { return true; }
  Result<GeneratedKey> GenerateKey(std::string_view wrapping_key_id) override;

 private:
  static constexpr std::string_view kClientRegion = "client.region";
  static constexpr std::string_view kKmsEndpoint = "kms.endpoint";
  static constexpr std::string_view kKmsEncryptionAlgorithmSpec =
      "kms.encryption-algorithm-spec";
  static constexpr std::string_view kKmsEncryptionAlgorithmSpecDefault =
      "SYMMETRIC_DEFAULT";
  static constexpr std::string_view kKmsDataKeySpec = "kms.data-key-spec";
  static constexpr std::string_view kKmsDataKeySpecDefault = "AES_256";

  Status CheckInitialized() const {
    if (client_ == nullptr) {
      return Invalid("AwsKeyManagementClient is not initialized");
    }
    return {};
  }

  const Status sdk_status_ = AwsSdkLifecycle::Instance().AcquireClient();
  std::unique_ptr<Aws::KMS::KMSClient> client_;
  Aws::KMS::Model::EncryptionAlgorithmSpec encryption_algorithm_spec_;
  Aws::KMS::Model::DataKeySpec data_key_spec_;
};

Status AwsKeyManagementClient::Initialize(const KmsRegistry::Properties& properties) {
  ICEBERG_RETURN_UNEXPECTED(sdk_status_);
  auto algorithm_name = PropertyOr(properties, kKmsEncryptionAlgorithmSpec,
                                   kKmsEncryptionAlgorithmSpecDefault);
  using Aws::KMS::Model::EncryptionAlgorithmSpec;
  auto algorithm = ParseSpec(
      algorithm_name,
      {EncryptionAlgorithmSpec::SYMMETRIC_DEFAULT,
       EncryptionAlgorithmSpec::RSAES_OAEP_SHA_1,
       EncryptionAlgorithmSpec::RSAES_OAEP_SHA_256, EncryptionAlgorithmSpec::SM2PKE},
      Aws::KMS::Model::EncryptionAlgorithmSpecMapper::GetNameForEncryptionAlgorithmSpec);
  if (algorithm == EncryptionAlgorithmSpec::NOT_SET) {
    return InvalidArgument("Invalid {}: {}", kKmsEncryptionAlgorithmSpec, algorithm_name);
  }
  auto key_spec_name = PropertyOr(properties, kKmsDataKeySpec, kKmsDataKeySpecDefault);
  using Aws::KMS::Model::DataKeySpec;
  auto key_spec = ParseSpec(key_spec_name, {DataKeySpec::AES_256, DataKeySpec::AES_128},
                            Aws::KMS::Model::DataKeySpecMapper::GetNameForDataKeySpec);
  if (key_spec == DataKeySpec::NOT_SET) {
    return InvalidArgument("Invalid {}: {}", kKmsDataKeySpec, key_spec_name);
  }

  // Constructing the SDK configuration can trigger an EC2 metadata lookup.
  auto region = properties.find(std::string(kClientRegion));
  auto endpoint = properties.find(std::string(kKmsEndpoint));
  const bool blank_region =
      region != properties.end() &&
      region->second.find_first_not_of(" \t\n\r\f\v") == std::string::npos;
  ICEBERG_PRECHECK(!blank_region, "{} cannot be blank", kClientRegion);
  ICEBERG_PRECHECK(endpoint == properties.end() || !endpoint->second.empty(),
                   "{} cannot be empty", kKmsEndpoint);

  Aws::KMS::KMSClientConfiguration config;
  if (region != properties.end()) {
    config.region = Aws::String(region->second);
  }
  if (endpoint != properties.end()) {
    config.endpointOverride = Aws::String(endpoint->second);
  }

  // Keep the multi-cloud iceberg_kms API independent of the AWS SDK. If engines
  // need custom credentials, adapt a small Iceberg provider interface here.
  // An API exposing AWS SDK types could live in a separate iceberg_aws module.
  client_ = std::make_unique<Aws::KMS::KMSClient>(config);
  encryption_algorithm_spec_ = algorithm;
  data_key_spec_ = key_spec;
  return {};
}

Result<std::vector<uint8_t>> AwsKeyManagementClient::WrapKey(
    std::span<const uint8_t> key, std::string_view wrapping_key_id) {
  ICEBERG_RETURN_UNEXPECTED(CheckInitialized());
  Aws::KMS::Model::EncryptRequest request;
  request.SetKeyId(Aws::String(wrapping_key_id));
  request.SetEncryptionAlgorithm(encryption_algorithm_spec_);
  request.SetPlaintext(Aws::Utils::CryptoBuffer(key.data(), key.size()));
  auto outcome = client_->Encrypt(request);
  if (!outcome.IsSuccess()) {
    return ToError(outcome, "Encrypt", wrapping_key_id);
  }
  return RequireBytes(outcome.GetResult().GetCiphertextBlob(), "CiphertextBlob",
                      "Encrypt", wrapping_key_id);
}

Result<std::vector<uint8_t>> AwsKeyManagementClient::UnwrapKey(
    std::span<const uint8_t> wrapped_key, std::string_view wrapping_key_id) {
  ICEBERG_RETURN_UNEXPECTED(CheckInitialized());
  Aws::KMS::Model::DecryptRequest request;
  request.SetKeyId(Aws::String(wrapping_key_id));
  request.SetEncryptionAlgorithm(encryption_algorithm_spec_);
  request.SetCiphertextBlob(ToByteBuffer(wrapped_key));
  auto outcome = client_->Decrypt(request);
  if (!outcome.IsSuccess()) {
    return ToError(outcome, "Decrypt", wrapping_key_id);
  }
  return RequireBytes(outcome.GetResult().GetPlaintext(), "Plaintext", "Decrypt",
                      wrapping_key_id);
}

Result<KeyManagementClient::GeneratedKey> AwsKeyManagementClient::GenerateKey(
    std::string_view wrapping_key_id) {
  ICEBERG_RETURN_UNEXPECTED(CheckInitialized());
  Aws::KMS::Model::GenerateDataKeyRequest request;
  request.SetKeyId(Aws::String(wrapping_key_id));
  request.SetKeySpec(data_key_spec_);
  auto outcome = client_->GenerateDataKey(request);
  if (!outcome.IsSuccess()) {
    return ToError(outcome, "GenerateDataKey", wrapping_key_id);
  }
  const auto& result = outcome.GetResult();
  ICEBERG_ASSIGN_OR_RAISE(auto key, RequireBytes(result.GetPlaintext(), "Plaintext",
                                                 "GenerateDataKey", wrapping_key_id));
  if (key.size() != DataKeyLength(data_key_spec_)) {
    return IOError(
        "AWS KMS GenerateDataKey with key {} returned a {}-byte key for {}",
        wrapping_key_id, key.size(),
        Aws::KMS::Model::DataKeySpecMapper::GetNameForDataKeySpec(data_key_spec_)
            .c_str());
  }
  ICEBERG_ASSIGN_OR_RAISE(auto wrapped_key,
                          RequireBytes(result.GetCiphertextBlob(), "CiphertextBlob",
                                       "GenerateDataKey", wrapping_key_id));
  return GeneratedKey{.key = std::move(key), .wrapped_key = std::move(wrapped_key)};
}

}  // namespace

Status InitializeAwsSdk() { return AwsSdkLifecycle::Instance().Initialize(); }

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
