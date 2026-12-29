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

#include <memory>
#include <mutex>
#include <sstream>
#include <string>
#include <vector>

#include <aws/core/Aws.h>
#include <aws/core/auth/AWSCredentialsProvider.h>
#include <aws/core/http/HttpClient.h>
#include <aws/core/http/HttpClientFactory.h>
#include <aws/core/http/standard/StandardHttpRequest.h>
#include <aws/core/http/standard/StandardHttpResponse.h>
#include <aws/core/utils/HashingUtils.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include <nlohmann/json.hpp>

#include "iceberg/test/matchers.h"

namespace iceberg::kms {

namespace {

using ::testing::HasSubstr;

struct RecordedRequest {
  std::string uri;
  std::string target;
  std::string authorization;
  std::string security_token;
  nlohmann::json body;
};

/// Records requests and answers each with a fixed status and JSON body.
class FakeHttpClient : public Aws::Http::HttpClient {
 public:
  std::shared_ptr<Aws::Http::HttpResponse> MakeRequest(
      const std::shared_ptr<Aws::Http::HttpRequest>& request,
      Aws::Utils::RateLimits::RateLimiterInterface* /*readLimiter*/,
      Aws::Utils::RateLimits::RateLimiterInterface* /*writeLimiter*/) const override {
    RecordedRequest recorded;
    recorded.uri = request->GetURIString().c_str();
    auto header = [&](const char* name) -> std::string {
      return request->HasHeader(name) ? request->GetHeaderValue(name).c_str() : "";
    };
    recorded.target = header("x-amz-target");
    recorded.authorization = header("authorization");
    recorded.security_token = header("x-amz-security-token");
    if (auto body = request->GetContentBody()) {
      std::stringstream content;
      content << body->rdbuf();
      recorded.body = nlohmann::json::parse(content.str());
    }

    std::lock_guard lock(mutex_);
    requests_.push_back(std::move(recorded));
    auto response = std::make_shared<Aws::Http::Standard::StandardHttpResponse>(request);
    response->SetResponseCode(status_);
    response->AddHeader("content-type", "application/x-amz-json-1.1");
    response->GetResponseBody() << body_;
    return response;
  }

  void Respond(Aws::Http::HttpResponseCode status, std::string body) {
    std::lock_guard lock(mutex_);
    status_ = status;
    body_ = std::move(body);
  }

  RecordedRequest LastRequest() const {
    std::lock_guard lock(mutex_);
    return requests_.back();
  }

  size_t RequestCount() const {
    std::lock_guard lock(mutex_);
    return requests_.size();
  }

 private:
  mutable std::mutex mutex_;
  mutable std::vector<RecordedRequest> requests_;
  Aws::Http::HttpResponseCode status_ = Aws::Http::HttpResponseCode::OK;
  std::string body_ = "{}";
};

class FakeHttpClientFactory : public Aws::Http::HttpClientFactory {
 public:
  explicit FakeHttpClientFactory(std::shared_ptr<FakeHttpClient> client)
      : client_(std::move(client)) {}

  std::shared_ptr<Aws::Http::HttpClient> CreateHttpClient(
      const Aws::Client::ClientConfiguration& /*config*/) const override {
    return client_;
  }

  std::shared_ptr<Aws::Http::HttpRequest> CreateHttpRequest(
      const Aws::String& uri, Aws::Http::HttpMethod method,
      const Aws::IOStreamFactory& stream_factory) const override {
    return CreateHttpRequest(Aws::Http::URI(uri), method, stream_factory);
  }

  std::shared_ptr<Aws::Http::HttpRequest> CreateHttpRequest(
      const Aws::Http::URI& uri, Aws::Http::HttpMethod method,
      const Aws::IOStreamFactory& stream_factory) const override {
    auto request =
        std::make_shared<Aws::Http::Standard::StandardHttpRequest>(uri, method);
    request->SetResponseStreamFactory(stream_factory);
    return request;
  }

 private:
  std::shared_ptr<FakeHttpClient> client_;
};

std::string Base64(const std::vector<uint8_t>& bytes) {
  return Aws::Utils::HashingUtils::Base64Encode(
             Aws::Utils::ByteBuffer(bytes.data(), bytes.size()))
      .c_str();
}

const std::vector<uint8_t> kKey{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 0xFB};
const std::vector<uint8_t> kKey256(32, 0xA5);
const std::vector<uint8_t> kWrapped{0xFF, 0xFE, 0x3E, 0x3F, 42};
constexpr std::string_view kKeyId = "arn:aws:kms:eu-west-1:111122223333:key/k1";

class AwsKeyManagementClientTest : public ::testing::Test {
 protected:
  void SetUp() override {
    client_ = std::make_unique<AwsKeyManagementClient>(
        std::make_shared<Aws::Auth::SimpleAWSCredentialsProvider>("AKIDTEST", "SECRET",
                                                                  "SESSIONTOKEN"));
    // The client constructor initializes the AWS SDK; route its HTTP to the fake.
    http_ = std::make_shared<FakeHttpClient>();
    Aws::Http::SetHttpClientFactory(std::make_shared<FakeHttpClientFactory>(http_));
  }

  Status Initialize(std::unordered_map<std::string, std::string> properties = {}) {
    properties.emplace(AwsKeyManagementClient::kClientRegion, "eu-west-1");
    return client_->Initialize(properties);
  }

  std::unique_ptr<AwsKeyManagementClient> client_;
  std::shared_ptr<FakeHttpClient> http_;
};

}  // namespace

TEST_F(AwsKeyManagementClientTest, WrapKeyCallsEncrypt) {
  ASSERT_THAT(Initialize(), IsOk());
  http_->Respond(
      Aws::Http::HttpResponseCode::OK,
      nlohmann::json{{"CiphertextBlob", Base64(kWrapped)}, {"KeyId", kKeyId}}.dump());

  auto wrapped = client_->WrapKey(kKey, kKeyId);
  ASSERT_THAT(wrapped, IsOk());
  EXPECT_EQ(*wrapped, kWrapped);

  auto request = http_->LastRequest();
  EXPECT_EQ(request.target, "TrentService.Encrypt");
  EXPECT_EQ(request.uri, "https://kms.eu-west-1.amazonaws.com");
  EXPECT_EQ(request.body["KeyId"], kKeyId);
  EXPECT_EQ(request.body["Plaintext"], Base64(kKey));
  EXPECT_EQ(request.body["EncryptionAlgorithm"], "SYMMETRIC_DEFAULT");
  EXPECT_THAT(request.authorization, HasSubstr("Credential=AKIDTEST/"));
  EXPECT_THAT(request.authorization, HasSubstr("/eu-west-1/kms/aws4_request"));
  EXPECT_EQ(request.security_token, "SESSIONTOKEN");
}

TEST_F(AwsKeyManagementClientTest, UnwrapKeyCallsDecrypt) {
  ASSERT_THAT(
      Initialize({{std::string(AwsKeyManagementClient::kKmsEncryptionAlgorithmSpec),
                   "RSAES_OAEP_SHA_256"}}),
      IsOk());
  http_->Respond(Aws::Http::HttpResponseCode::OK,
                 nlohmann::json{{"Plaintext", Base64(kKey)}, {"KeyId", kKeyId}}.dump());

  auto key = client_->UnwrapKey(kWrapped, kKeyId);
  ASSERT_THAT(key, IsOk());
  EXPECT_EQ(*key, kKey);

  auto request = http_->LastRequest();
  EXPECT_EQ(request.target, "TrentService.Decrypt");
  EXPECT_EQ(request.body["KeyId"], kKeyId);
  EXPECT_EQ(request.body["CiphertextBlob"], Base64(kWrapped));
  EXPECT_EQ(request.body["EncryptionAlgorithm"], "RSAES_OAEP_SHA_256");
}

TEST_F(AwsKeyManagementClientTest, GenerateKeyCallsGenerateDataKey) {
  ASSERT_THAT(Initialize(), IsOk());
  EXPECT_TRUE(client_->SupportsKeyGeneration());
  http_->Respond(Aws::Http::HttpResponseCode::OK,
                 nlohmann::json{{"Plaintext", Base64(kKey256)},
                                {"CiphertextBlob", Base64(kWrapped)},
                                {"KeyId", kKeyId}}
                     .dump());

  auto generated = client_->GenerateKey(kKeyId);
  ASSERT_THAT(generated, IsOk());
  EXPECT_EQ(generated->key, kKey256);
  EXPECT_EQ(generated->wrapped_key, kWrapped);

  auto request = http_->LastRequest();
  EXPECT_EQ(request.target, "TrentService.GenerateDataKey");
  EXPECT_EQ(request.body["KeyId"], kKeyId);
  EXPECT_EQ(request.body["KeySpec"], "AES_256");
}

TEST_F(AwsKeyManagementClientTest, DataKeySpecProperty) {
  ASSERT_THAT(
      Initialize({{std::string(AwsKeyManagementClient::kKmsDataKeySpec), "AES_128"}}),
      IsOk());
  http_->Respond(
      Aws::Http::HttpResponseCode::OK,
      nlohmann::json{{"Plaintext", Base64(kKey)}, {"CiphertextBlob", Base64(kWrapped)}}
          .dump());
  ASSERT_THAT(client_->GenerateKey(kKeyId), IsOk());
  EXPECT_EQ(http_->LastRequest().body["KeySpec"], "AES_128");
}

TEST_F(AwsKeyManagementClientTest, EndpointOverride) {
  ASSERT_THAT(Initialize({{std::string(AwsKeyManagementClient::kKmsEndpoint),
                           "http://localhost:4566"}}),
              IsOk());
  http_->Respond(Aws::Http::HttpResponseCode::OK,
                 nlohmann::json{{"CiphertextBlob", Base64(kWrapped)}}.dump());
  ASSERT_THAT(client_->WrapKey(kKey, kKeyId), IsOk());
  EXPECT_EQ(http_->LastRequest().uri, "http://localhost:4566");
}

TEST_F(AwsKeyManagementClientTest, ChinaRegionEndpoint) {
  ASSERT_THAT(client_->Initialize(
                  {{std::string(AwsKeyManagementClient::kClientRegion), "cn-north-1"}}),
              IsOk());
  http_->Respond(Aws::Http::HttpResponseCode::OK,
                 nlohmann::json{{"CiphertextBlob", Base64(kWrapped)}}.dump());
  ASSERT_THAT(client_->WrapKey(kKey, kKeyId), IsOk());
  EXPECT_EQ(http_->LastRequest().uri, "https://kms.cn-north-1.amazonaws.com.cn");
}

TEST_F(AwsKeyManagementClientTest, ServiceError) {
  ASSERT_THAT(Initialize(), IsOk());
  http_->Respond(Aws::Http::HttpResponseCode::BAD_REQUEST,
                 R"({"__type":"NotFoundException","message":"key does not exist"})");

  auto result = client_->UnwrapKey(kWrapped, kKeyId);
  EXPECT_THAT(result, IsError(ErrorKind::kIOError));
  EXPECT_THAT(result, HasErrorMessage("NotFoundException"));
  EXPECT_THAT(result, HasErrorMessage("key does not exist"));
}

TEST_F(AwsKeyManagementClientTest, EmptyResponse) {
  ASSERT_THAT(Initialize(), IsOk());
  http_->Respond(Aws::Http::HttpResponseCode::OK, "{}");

  auto wrapped = client_->WrapKey(kKey, kKeyId);
  EXPECT_THAT(wrapped, IsError(ErrorKind::kIOError));
  EXPECT_THAT(wrapped, HasErrorMessage("returned no CiphertextBlob"));
  auto key = client_->UnwrapKey(kWrapped, kKeyId);
  EXPECT_THAT(key, IsError(ErrorKind::kIOError));
  EXPECT_THAT(key, HasErrorMessage("returned no Plaintext"));
  auto generated = client_->GenerateKey(kKeyId);
  EXPECT_THAT(generated, IsError(ErrorKind::kIOError));
  EXPECT_THAT(generated, HasErrorMessage("returned no Plaintext"));

  http_->Respond(Aws::Http::HttpResponseCode::OK,
                 nlohmann::json{{"Plaintext", Base64(kKey256)}}.dump());
  generated = client_->GenerateKey(kKeyId);
  EXPECT_THAT(generated, IsError(ErrorKind::kIOError));
  EXPECT_THAT(generated, HasErrorMessage("returned no CiphertextBlob"));
}

TEST_F(AwsKeyManagementClientTest, GeneratedKeyLengthMustMatchKeySpec) {
  ASSERT_THAT(Initialize(), IsOk());
  http_->Respond(
      Aws::Http::HttpResponseCode::OK,
      nlohmann::json{{"Plaintext", Base64(kKey)}, {"CiphertextBlob", Base64(kWrapped)}}
          .dump());
  auto generated = client_->GenerateKey(kKeyId);
  EXPECT_THAT(generated, IsError(ErrorKind::kIOError));
  EXPECT_THAT(generated, HasErrorMessage("16-byte key for AES_256"));
}

TEST_F(AwsKeyManagementClientTest, SdkLifecycle) {
  // The client already initialized the SDK, so explicit options would be ignored.
  EXPECT_THAT(InitializeAwsSdk(DefaultAwsSdkOptions()), IsError(ErrorKind::kInvalid));
  // The SDK cannot be shut down under a live client.
  EXPECT_THAT(FinalizeAwsSdk(), IsError(ErrorKind::kInvalid));
  EXPECT_TRUE(DefaultAwsSdkOptions().httpOptions.compliantRfc3986Encoding);
}

TEST_F(AwsKeyManagementClientTest, InvalidProperties) {
  EXPECT_THAT(
      Initialize({{std::string(AwsKeyManagementClient::kKmsEncryptionAlgorithmSpec),
                   "AES_GCM"}}),
      IsError(ErrorKind::kInvalidArgument));
  EXPECT_THAT(
      Initialize({{std::string(AwsKeyManagementClient::kKmsDataKeySpec), "AES_512"}}),
      IsError(ErrorKind::kInvalidArgument));
}

TEST_F(AwsKeyManagementClientTest, NotInitialized) {
  EXPECT_THAT(client_->WrapKey(kKey, kKeyId), IsError(ErrorKind::kInvalid));
  EXPECT_EQ(http_->RequestCount(), 0);
}

TEST_F(AwsKeyManagementClientTest, RegisteredAsAws) {
  RegisterAwsKeyManagementClient();
  auto client = KmsRegistry::Load(
      KmsRegistry::kKmsTypeAws,
      {{std::string(AwsKeyManagementClient::kClientRegion), "us-east-1"}});
  ASSERT_THAT(client, IsOk());
  EXPECT_NE(dynamic_cast<AwsKeyManagementClient*>(client->get()), nullptr);
}

}  // namespace iceberg::kms
