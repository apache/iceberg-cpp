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

#include <cstdlib>
#include <memory>
#include <mutex>
#include <optional>
#include <sstream>
#include <string>
#include <vector>

#include <aws/core/http/HttpClient.h>
#include <aws/core/http/HttpClientFactory.h>
#include <aws/core/http/URI.h>
#include <aws/core/http/standard/StandardHttpRequest.h>
#include <aws/core/http/standard/StandardHttpResponse.h>
#include <aws/core/utils/HashingUtils.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include <nlohmann/json.hpp>

#include "iceberg/test/matchers.h"
#include "iceberg/util/macros.h"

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
    last_request_ = std::move(recorded);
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
    EXPECT_TRUE(last_request_.has_value());
    return last_request_.value_or(RecordedRequest{});
  }

  bool HasRequest() const {
    std::lock_guard lock(mutex_);
    return last_request_.has_value();
  }

 private:
  mutable std::mutex mutex_;
  mutable std::optional<RecordedRequest> last_request_;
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

class AwsTestEnvironment : public ::testing::Environment {
 public:
  void SetUp() override {
    // Isolate the SDK's default chain and endpoint resolution from the host.
    auto set_env = [](const char* name, const char* value) {
#ifdef _WIN32
      return _putenv_s(name, value);
#else
      return ::setenv(name, value, 1);
#endif
    };
    ASSERT_EQ(set_env("AWS_IGNORE_CONFIGURED_ENDPOINT_URLS", "true"), 0);
    ASSERT_EQ(set_env("AWS_EC2_METADATA_DISABLED", "true"), 0);
    ASSERT_EQ(set_env("AWS_ACCESS_KEY_ID", "AKIDENV"), 0);
    ASSERT_EQ(set_env("AWS_SECRET_ACCESS_KEY", "TESTSECRET"), 0);
    ASSERT_EQ(set_env("AWS_SESSION_TOKEN", "ENVTOKEN"), 0);
  }

  void TearDown() override { EXPECT_THAT(FinalizeAwsSdk(), IsOk()); }
};

// Finalization is terminal, so do it once after all test repetitions.
[[maybe_unused]] auto* const kAwsEnvironment =
    ::testing::AddGlobalTestEnvironment(new AwsTestEnvironment);

class AwsKeyManagementClientTest : public ::testing::Test {
 protected:
  static void SetUpTestSuite() {
    // Verify automatic registration and SDK initialization before any explicit calls.
    ASSERT_THAT(KmsRegistry::Load("aws", {{"client.region", "eu-west-1"}}), IsOk());
    ASSERT_THAT(InitializeAwsSdk(), IsError(ErrorKind::kInvalid));
  }

  void SetUp() override {
    http_ = std::make_shared<FakeHttpClient>();
    Aws::Http::SetHttpClientFactory(std::make_shared<FakeHttpClientFactory>(http_));
  }

  Status Initialize(KmsRegistry::Properties properties = {}) {
    properties.emplace("client.region", "eu-west-1");
    ICEBERG_ASSIGN_OR_RAISE(client_, KmsRegistry::Load("aws", properties));
    return {};
  }

  std::shared_ptr<KeyManagementClient> client_;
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
  EXPECT_THAT(request.authorization, HasSubstr("Credential=AKIDENV/"));
  EXPECT_THAT(request.authorization, HasSubstr("/eu-west-1/kms/aws4_request"));
  EXPECT_EQ(request.security_token, "ENVTOKEN");
}

TEST_F(AwsKeyManagementClientTest, UnwrapKeyCallsDecrypt) {
  ASSERT_THAT(Initialize({{"kms.encryption-algorithm-spec", "RSAES_OAEP_SHA_256"}}),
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
  ASSERT_THAT(Initialize({{"kms.data-key-spec", "AES_128"}}), IsOk());
  http_->Respond(
      Aws::Http::HttpResponseCode::OK,
      nlohmann::json{{"Plaintext", Base64(kKey)}, {"CiphertextBlob", Base64(kWrapped)}}
          .dump());
  ASSERT_THAT(client_->GenerateKey(kKeyId), IsOk());
  EXPECT_EQ(http_->LastRequest().body["KeySpec"], "AES_128");
}

TEST_F(AwsKeyManagementClientTest, EndpointAndAlgorithmOverrides) {
  ASSERT_THAT(Initialize({{"kms.endpoint", "http://localhost:4566"},
                          {"kms.encryption-algorithm-spec", "RSAES_OAEP_SHA_256"}}),
              IsOk());
  http_->Respond(Aws::Http::HttpResponseCode::OK,
                 nlohmann::json{{"CiphertextBlob", Base64(kWrapped)}}.dump());
  ASSERT_THAT(client_->WrapKey(kKey, kKeyId), IsOk());
  auto request = http_->LastRequest();
  EXPECT_EQ(request.uri, "http://localhost:4566");
  EXPECT_EQ(request.body["EncryptionAlgorithm"], "RSAES_OAEP_SHA_256");
}

TEST_F(AwsKeyManagementClientTest, ChinaRegionEndpoint) {
  ASSERT_THAT(Initialize({{"client.region", "cn-north-1"}}), IsOk());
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

  auto wrapped = client_->WrapKey(kKey, kKeyId);
  EXPECT_THAT(wrapped, IsError(ErrorKind::kIOError));
  EXPECT_THAT(wrapped, HasErrorMessage("returned no CiphertextBlob"));
  auto key = client_->UnwrapKey(kWrapped, kKeyId);
  EXPECT_THAT(key, IsError(ErrorKind::kIOError));
  EXPECT_THAT(key, HasErrorMessage("returned no Plaintext"));

  http_->Respond(Aws::Http::HttpResponseCode::OK,
                 nlohmann::json{{"CiphertextBlob", Base64(kWrapped)}}.dump());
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
  // Releasing one of two clients must not allow shutdown.
  ASSERT_THAT(Initialize(), IsOk());
  auto second = KmsRegistry::Load("aws", {{"client.region", "eu-west-1"}});
  ASSERT_THAT(second, IsOk());
  client_.reset();
  EXPECT_THAT(FinalizeAwsSdk(), IsError(ErrorKind::kInvalid));
  EXPECT_EQ(Aws::Http::URI::URLEncodePathRFC3986("/key=value"), "/key%3Dvalue");
}

#if GTEST_HAS_DEATH_TEST
TEST(AwsSdkLifecycleDeathTest, ExplicitInitializationAndShutdown) {
  // Finalization is terminal. Re-exec so this test can also run after other clients.
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  ASSERT_EXIT(
      {
        EXPECT_THAT(InitializeAwsSdk(), IsOk());
        {
          auto client = KmsRegistry::Load("aws", {{"client.region", "eu-west-1"}});
          EXPECT_THAT(client, IsOk());
          EXPECT_THAT(FinalizeAwsSdk(), IsError(ErrorKind::kInvalid));
        }
        EXPECT_THAT(FinalizeAwsSdk(), IsOk());
        EXPECT_THAT(FinalizeAwsSdk(), IsOk());
        EXPECT_THAT(InitializeAwsSdk(), IsError(ErrorKind::kInvalid));
        EXPECT_THAT(KmsRegistry::Load("aws", {}), IsError(ErrorKind::kInvalid));
        std::_Exit(::testing::Test::HasFailure() ? 1 : 0);
      },
      ::testing::ExitedWithCode(0), "");
}
#endif

TEST_F(AwsKeyManagementClientTest, InvalidProperties) {
  EXPECT_THAT(Initialize({{"client.region", ""}}), IsError(ErrorKind::kInvalidArgument));
  EXPECT_THAT(Initialize({{"client.region", " \t "}}),
              IsError(ErrorKind::kInvalidArgument));
  EXPECT_THAT(Initialize({{"kms.endpoint", ""}}), IsError(ErrorKind::kInvalidArgument));
  EXPECT_THAT(Initialize({{"kms.encryption-algorithm-spec", "AES_GCM"}}),
              IsError(ErrorKind::kInvalidArgument));
  EXPECT_THAT(Initialize({{"kms.data-key-spec", "AES_512"}}),
              IsError(ErrorKind::kInvalidArgument));
  EXPECT_THAT(Initialize({{"kms.data-key-spec", std::string("AES_128\0extra", 13)}}),
              IsError(ErrorKind::kInvalidArgument));
  EXPECT_FALSE(http_->HasRequest());
}

TEST_F(AwsKeyManagementClientTest, RegisteredAsAws) {
  auto client = KmsRegistry::FromCatalogProperties(
      {{"encryption.kms-type", "aws"}, {"client.region", "us-east-1"}});
  ASSERT_THAT(client, IsOk());
  ASSERT_NE(*client, nullptr);
  http_->Respond(Aws::Http::HttpResponseCode::OK,
                 nlohmann::json{{"CiphertextBlob", Base64(kWrapped)}}.dump());
  ASSERT_THAT((*client)->WrapKey(kKey, kKeyId), IsOk());
  EXPECT_EQ(http_->LastRequest().uri, "https://kms.us-east-1.amazonaws.com");
}

TEST_F(AwsKeyManagementClientTest, ExplicitRegistration) {
  // Replace the automatic registration so an explicit no-op would fail.
  KmsRegistry::Register("aws", {});
  RegisterAwsKeyManagementClient();
  ASSERT_THAT(Initialize(), IsOk());
}

}  // namespace iceberg::kms
