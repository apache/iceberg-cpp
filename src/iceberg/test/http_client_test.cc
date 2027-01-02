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

#include "iceberg/catalog/rest/http_client.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <format>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include <cpr/error.h>
#include <cpr/response.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include <nlohmann/json.hpp>

#ifndef _WIN32
#  include <poll.h>
#  include <unistd.h>

#  include <arpa/inet.h>
#  include <netinet/in.h>
#  include <sys/socket.h>
#  include <sys/time.h>

#  include "iceberg/catalog/rest/auth/auth_session_internal.h"
#  include "iceberg/test/executor.h"
#endif

#include "iceberg/catalog/rest/auth/auth_session.h"
#include "iceberg/catalog/rest/catalog_properties.h"
#include "iceberg/catalog/rest/error_handlers.h"
#include "iceberg/catalog/rest/http_client_internal.h"
#include "iceberg/test/matchers.h"
#include "iceberg/util/url_encoder.h"

namespace iceberg::rest {

#ifndef _WIN32

namespace {

HttpHeaders RequestHeaders(const std::string& request) {
  HttpHeaders headers;
  const auto header_end = request.find("\r\n\r\n");
  if (header_end == std::string::npos) return headers;
  auto start = request.find("\r\n") + 2;
  while (start < header_end) {
    auto end = request.find("\r\n", start);
    auto separator = request.find(':', start);
    if (separator < end) {
      auto value_start = request.find_first_not_of(" \t", separator + 1);
      headers.emplace(request.substr(start, separator - start),
                      request.substr(value_start, end - value_start));
    }
    start = end + 2;
  }
  return headers;
}

enum class ConnectionMode { kClose, kKeepAlive, kStall, kResetFirst };

/// \brief Minimal HTTP/1.1 server on 127.0.0.1 that answers every request with
/// a handler or a sequence of responses, optionally keeping the connection open.
class LoopbackHttpServer {
 public:
  using Handler = std::function<std::string(const std::string&)>;

  explicit LoopbackHttpServer(Handler handler) : handler_(std::move(handler)) {}

  explicit LoopbackHttpServer(std::string response,
                              std::chrono::milliseconds body_byte_interval = {})
      : body_byte_interval_(body_byte_interval), responses_{std::move(response)} {}

  explicit LoopbackHttpServer(std::vector<std::string> responses,
                              ConnectionMode mode = ConnectionMode::kClose)
      : responses_(std::move(responses)), mode_(mode) {}

  ~LoopbackHttpServer() {
    stop_ = true;
    if (thread_.joinable()) {
      thread_.join();
    }
    if (listen_fd_ >= 0) {
      close(listen_fd_);
    }
  }

  LoopbackHttpServer(const LoopbackHttpServer&) = delete;
  LoopbackHttpServer& operator=(const LoopbackHttpServer&) = delete;

  /// \brief Bind an ephemeral port and start serving. Returns false on failure.
  bool Start() {
    listen_fd_ = socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd_ < 0) {
      return false;
    }
    int reuse = 1;
    setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse));

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = 0;
    if (bind(listen_fd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0 ||
        listen(listen_fd_, 8) != 0) {
      return false;
    }
    socklen_t len = sizeof(addr);
    if (getsockname(listen_fd_, reinterpret_cast<sockaddr*>(&addr), &len) != 0) {
      return false;
    }
    port_ = ntohs(addr.sin_port);
    thread_ = std::thread([this] { Serve(); });
    return true;
  }

  size_t request_count() const {
    std::lock_guard lock(requests_mutex_);
    return requests_.size();
  }
  int connection_count() const { return connection_count_.load(); }
  std::vector<std::string> requests() const {
    std::lock_guard lock(requests_mutex_);
    return requests_;
  }
  std::string url(std::string_view path) const {
    return std::format("http://127.0.0.1:{}{}", port_, path);
  }

 private:
  void Serve() {
    while (!stop_) {
      pollfd pfd{.fd = listen_fd_, .events = POLLIN, .revents = 0};
      if (poll(&pfd, 1, /*timeout_ms=*/50) <= 0) {
        continue;
      }
      int conn = accept(listen_fd_, nullptr, nullptr);
      if (conn < 0) {
        continue;
      }
      ++connection_count_;
      do {
        auto request = ReadRequest(conn);
        if (request.empty()) break;
        const auto handled_response = handler_ ? handler_(request) : std::string{};
        size_t index;
        {
          std::lock_guard lock(requests_mutex_);
          index = requests_.size();
          requests_.push_back(std::move(request));
        }
        const auto& response =
            responses_.empty()
                ? handled_response
                : responses_[std::min<size_t>(index, responses_.size() - 1)];
        if (body_byte_interval_ == std::chrono::milliseconds::zero()) {
          SendAll(conn, response);
        } else {
          const auto body_start = response.find("\r\n\r\n") + 4;
          SendAll(conn, response.substr(0, body_start));
          for (size_t i = body_start; i < response.size() && !stop_; ++i) {
            std::this_thread::sleep_for(body_byte_interval_);
            SendAll(conn, response.substr(i, 1));
          }
        }
        if (mode_ == ConnectionMode::kStall) {
          // Drain the upload but leave the response incomplete until the client closes.
          std::array<char, 1024> buffer{};
          while (recv(conn, buffer.data(), buffer.size(), 0) > 0) {
          }
        } else if (mode_ == ConnectionMode::kResetFirst && index == 0) {
          // Let the client receive the partial response before resetting TCP.
          std::this_thread::sleep_for(std::chrono::milliseconds(50));
          linger reset{.l_onoff = 1, .l_linger = 0};
          setsockopt(conn, SOL_SOCKET, SO_LINGER, &reset, sizeof(reset));
        }
      } while (mode_ == ConnectionMode::kKeepAlive && !stop_);
      close(conn);
    }
  }

  std::string ReadRequest(int conn) const {
    timeval timeout{.tv_sec = 10, .tv_usec = 0};
    setsockopt(conn, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
    setsockopt(conn, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));

    std::string request;
    std::array<char, 4096> buf{};
    size_t header_end = std::string::npos;
    size_t content_length = 0;
    while (true) {
      ssize_t n = recv(conn, buf.data(), buf.size(), 0);
      if (n <= 0) {
        return request;
      }
      request.append(buf.data(), static_cast<size_t>(n));
      if (header_end == std::string::npos) {
        header_end = request.find("\r\n\r\n");
        if (header_end == std::string::npos) {
          continue;
        }
        // An early rejection can arrive before the client finishes uploading.
        if (mode_ == ConnectionMode::kStall) return request;
        const auto headers = RequestHeaders(request);
        if (auto it = headers.find("Content-Length"); it != headers.end()) {
          content_length = std::stoul(it->second);
        }
      }
      if (request.size() >= header_end + 4 + content_length) {
        return request;
      }
    }
  }

  static void SendAll(int conn, const std::string& data) {
#  ifdef MSG_NOSIGNAL
    constexpr int kFlags = MSG_NOSIGNAL;
#  else
    constexpr int kFlags = 0;
    int no_sigpipe = 1;
    setsockopt(conn, SOL_SOCKET, SO_NOSIGPIPE, &no_sigpipe, sizeof(no_sigpipe));
#  endif
    size_t sent = 0;
    while (sent < data.size()) {
      ssize_t n = send(conn, data.data() + sent, data.size() - sent, kFlags);
      if (n <= 0) {
        return;
      }
      sent += static_cast<size_t>(n);
    }
  }

  Handler handler_;
  std::chrono::milliseconds body_byte_interval_{};
  std::vector<std::string> responses_;
  ConnectionMode mode_ = ConnectionMode::kClose;
  int listen_fd_ = -1;
  int port_ = 0;
  std::atomic<bool> stop_{false};
  std::atomic<int> connection_count_{0};
  mutable std::mutex requests_mutex_;
  std::vector<std::string> requests_;
  std::thread thread_;
};

std::string ResponseBytes(int code, std::string_view body = "{}",
                          std::string_view extra_headers = "") {
  return std::format(
      "HTTP/1.1 {} Response\r\nContent-Length: {}\r\n{}"
      "Connection: close\r\n\r\n{}",
      code, body.size(), extra_headers, body);
}

class CountingAuthSession final : public auth::AuthSession {
 public:
  Result<HttpRequest> Authenticate(HttpRequest request) override {
    request.headers["Authorization"] = std::format("Bearer attempt-{}", ++calls);
    return request;
  }

  int calls = 0;
};

std::unordered_map<std::string, std::string> RequestForm(const std::string& request) {
  std::unordered_map<std::string, std::string> form;
  auto header_end = request.find("\r\n\r\n");
  if (header_end == std::string::npos) return form;
  auto body = request.substr(header_end + 4);
  std::ranges::replace(body, '+', ' ');
  size_t start = 0;
  while (start < body.size()) {
    auto end = body.find('&', start);
    auto field = body.substr(start, end == std::string::npos ? end : end - start);
    auto separator = field.find('=');
    if (separator != std::string::npos) {
      form.emplace(UrlEncoder::Decode(field.substr(0, separator)),
                   UrlEncoder::Decode(field.substr(separator + 1)));
    }
    if (end == std::string::npos) break;
    start = end + 1;
  }
  return form;
}

std::string JsonResponse(int status, const nlohmann::json& json) {
  return ResponseBytes(status, json.dump(), "Content-Type: application/json\r\n");
}

}  // namespace

TEST(HttpClientTest, ExchangesTokenAndAuthenticatesResourceOverHttp) {
  using auth::AuthProperties;
  using auth::internal::OAuth2Session;
  const std::string initial_token = "Initial+/=";
  const std::string refreshed_token = "Refreshed+/=";
  LoopbackHttpServer server([&](const std::string& request) {
    auto headers = RequestHeaders(request);
    if (request.starts_with("GET /protected ")) {
      if (headers["Authorization"] == "Bearer " + refreshed_token) {
        return JsonResponse(200, {{"ok", true}});
      }
      return JsonResponse(401, {{"error",
                                 {{"code", 401},
                                  {"type", "NotAuthorizedException"},
                                  {"message", "stale token"}}}});
    }

    EXPECT_TRUE(request.starts_with("POST /v1/oauth/tokens "));
    EXPECT_EQ(headers["Authorization"], "Bearer " + initial_token);
    EXPECT_EQ(headers["Content-Type"], "application/x-www-form-urlencoded");
    const std::unordered_map<std::string, std::string> expected_form{
        {"grant_type", "urn:ietf:params:oauth:grant-type:token-exchange"},
        {"subject_token", initial_token},
        {"subject_token_type", AuthProperties::kAccessTokenType},
        {"scope", "catalog reports+read"},
    };
    EXPECT_EQ(RequestForm(request), expected_form);
    return JsonResponse(200,
                        {{"access_token", refreshed_token}, {"token_type", "bearer"}});
  });
  ASSERT_TRUE(server.Start());

  test::MockExecutor executor;
  std::promise<ExecutorTask> queued;
  auto ready = queued.get_future();
  EXPECT_CALL(executor, Submit).WillOnce([&](ExecutorTask task) -> Status {
    queued.set_value(std::move(task));
    return {};
  });
  auto client = std::make_shared<HttpClient>(
      std::unordered_map<std::string, std::string>{
          {"authorization", "Bearer stale-default"}},
      std::chrono::seconds(2), std::chrono::seconds(2));
  ICEBERG_UNWRAP_OR_FAIL(
      auto session,
      OAuth2Session::Make(
          {.access_token = initial_token, .token_type = "bearer", .expires_in_secs = 1},
          {.token_endpoint = server.url("/v1/oauth/tokens"),
           .scope = "catalog reports+read",
           .refresh_mode = auth::internal::RefreshMode::kTokenExchange,
           .refresh_executor = &executor,
           // Keep the subject valid until the test runs the queued refresh.
           .now = [now = std::chrono::steady_clock::now()] { return now; }},
          client, std::nullopt));
  ASSERT_EQ(ready.wait_for(std::chrono::seconds(5)), std::future_status::ready);
  std::move(ready.get())();

  HttpClient resource_client({}, std::chrono::seconds(2), std::chrono::seconds(2));
  const auto& handler = *DefaultErrorHandler::Instance();
  EXPECT_THAT(resource_client.Get(server.url("/protected"), {}, {}, handler, *session),
              IsOk());
  auto old_session =
      auth::AuthSession::MakeDefault({{"Authorization", "Bearer " + initial_token}});
  EXPECT_THAT(
      resource_client.Get(server.url("/protected"), {}, {}, handler, *old_session),
      IsError(ErrorKind::kNotAuthorized));
  EXPECT_EQ(server.request_count(), 3);
}

namespace {

constexpr std::string_view kGatewayAuthorization = "Basic Z2F0ZXdheTpzZWNyZXQ=";

class GatewayHttpClient : public HttpClient {
 public:
  GatewayHttpClient()
      : HttpClient({}, std::chrono::seconds(2), std::chrono::seconds(2)) {}

  Result<HttpResponse> PostForm(
      const std::string& path, const std::unordered_map<std::string, std::string>& form,
      const std::unordered_map<std::string, std::string>& headers,
      const ErrorHandler& error_handler, auth::AuthSession& session) override {
    auto gateway_headers = headers;
    gateway_headers["Authorization"] = kGatewayAuthorization;
    return HttpClient::PostForm(path, form, gateway_headers, error_handler, session);
  }
};

void CheckPublicOAuth2FactoryRefresh(const std::shared_ptr<HttpClient>& client) {
  LoopbackHttpServer server([](const std::string& request) {
    EXPECT_TRUE(request.starts_with("POST /v1/oauth/tokens "));
    auto headers = RequestHeaders(request);
    EXPECT_EQ(headers["Authorization"], kGatewayAuthorization);
    const std::unordered_map<std::string, std::string> expected_form{
        {"grant_type", "client_credentials"},
        {"client_secret", ""},
        {"scope", "catalog"},
    };
    EXPECT_EQ(RequestForm(request), expected_form);
    return JsonResponse(200, {{"access_token", "refreshed"}, {"token_type", "bearer"}});
  });
  ASSERT_TRUE(server.Start());

  test::MockExecutor executor;
  std::promise<ExecutorTask> queued;
  auto ready = queued.get_future();
  EXPECT_CALL(executor, Submit).WillOnce([&](ExecutorTask task) -> Status {
    queued.set_value(std::move(task));
    return {};
  });
  ICEBERG_UNWRAP_OR_FAIL(
      auto session,
      auth::AuthSession::MakeOAuth2(
          {.access_token = "initial", .token_type = "bearer", .expires_in_secs = 0},
          server.url("/v1/oauth/tokens"), "", "", "catalog",
          /*keep_refreshed=*/true, {}, client, &executor));
  ASSERT_EQ(ready.wait_for(std::chrono::seconds(5)), std::future_status::ready);
  std::move(ready.get())();

  EXPECT_EQ(session->OAuth2Info()->token, "refreshed");
  EXPECT_EQ(server.request_count(), 1);
}

}  // namespace

TEST(HttpClientTest, PublicOAuth2FactoryPreservesAuthorizationOnRefresh) {
  CheckPublicOAuth2FactoryRefresh(std::make_shared<HttpClient>(
      std::unordered_map<std::string, std::string>{
          {"authorization", std::string(kGatewayAuthorization)}},
      std::chrono::seconds(2), std::chrono::seconds(2)));
}

TEST(HttpClientTest, PublicOAuth2FactoryRefreshesWithAuthorizationAddedByPostForm) {
  CheckPublicOAuth2FactoryRefresh(std::make_shared<GatewayHttpClient>());
}

class OAuth2HttpRecoveryTest : public ::testing::TestWithParam<bool> {};

TEST_P(OAuth2HttpRecoveryTest, RecoversExpiredTokenOverHttp) {
  using auth::AuthProperties;
  using auth::internal::OAuth2Session;
  const bool exchange_enabled = GetParam();
  const std::string initial_token = "Expired+/=";
  const std::string refreshed_token = "Recovered+/=";
  LoopbackHttpServer server([&](const std::string& request) {
    auto headers = RequestHeaders(request);
    EXPECT_TRUE(request.starts_with("POST /v1/oauth/tokens "));
    EXPECT_EQ(headers["X-Trace"], "KeepThisValue");
    EXPECT_EQ(headers["Content-Type"], "application/x-www-form-urlencoded");
    std::unordered_map<std::string, std::string> expected_form{{"scope", "catalog"}};
    if (exchange_enabled) {
      EXPECT_EQ(headers["Authorization"], "Basic OlNlQ3JFdCUzQVRhaWw=");
      expected_form.insert({
          {"grant_type", "urn:ietf:params:oauth:grant-type:token-exchange"},
          {"subject_token", initial_token},
          {"subject_token_type", AuthProperties::kAccessTokenType},
      });
    } else {
      EXPECT_EQ(headers["Authorization"], "Bearer StaleDefault");
      expected_form.insert(
          {{"grant_type", "client_credentials"}, {"client_secret", "SeCrEt:Tail"}});
    }
    EXPECT_EQ(RequestForm(request), expected_form);
    return JsonResponse(200,
                        {{"access_token", refreshed_token}, {"token_type", "bearer"}});
  });
  ASSERT_TRUE(server.Start());

  test::MockExecutor executor;
  std::promise<ExecutorTask> queued;
  auto ready = queued.get_future();
  EXPECT_CALL(executor, Submit).WillOnce([&](ExecutorTask task) -> Status {
    queued.set_value(std::move(task));
    return {};
  });
  auto client = std::make_shared<HttpClient>(
      std::unordered_map<std::string, std::string>{
          {"authorization", "Bearer StaleDefault"}, {"X-Trace", "KeepThisValue"}},
      std::chrono::seconds(2), std::chrono::seconds(2));
  ICEBERG_UNWRAP_OR_FAIL(
      auto session,
      OAuth2Session::Make(
          {.access_token = initial_token, .token_type = "bearer", .expires_in_secs = 0},
          {.token_endpoint = server.url("/v1/oauth/tokens"),
           .credential = ":SeCrEt:Tail",
           .scope = "catalog",
           .refresh_mode = exchange_enabled
                               ? auth::internal::RefreshMode::kTokenExchange
                               : auth::internal::RefreshMode::kClientCredentials,
           .refresh_executor = &executor},
          client, std::nullopt));
  ASSERT_EQ(ready.wait_for(std::chrono::seconds(5)), std::future_status::ready);
  std::move(ready.get())();
  EXPECT_EQ(session->OAuth2Info()->token, refreshed_token);
  EXPECT_EQ(server.request_count(), 1);
}

INSTANTIATE_TEST_SUITE_P(ExchangeModes, OAuth2HttpRecoveryTest, ::testing::Bool(),
                         [](const ::testing::TestParamInfo<bool>& info) {
                           return info.param ? "Exchange" : "ClientCredentials";
                         });

namespace {

constexpr auto kPartialBody = "HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n{";

struct GetFailure {
  const char* name;
  const char* response;
  ConnectionMode mode;
  const char* error;
};

class HttpGetFailureTest : public ::testing::TestWithParam<GetFailure> {};

TEST_P(HttpGetFailureTest, FailsWithoutRetry) {
  const auto& failure = GetParam();
  LoopbackHttpServer server({failure.response, ResponseBytes(200)}, failure.mode);
  ASSERT_TRUE(server.Start());
  HttpClient client({}, {}, std::chrono::milliseconds(500));
  CountingAuthSession session;
  auto response = client.Get(server.url("/v1/config"), {}, {},
                             *DefaultErrorHandler::Instance(), session);
  EXPECT_THAT(response, IsError(ErrorKind::kIOError));
  EXPECT_THAT(response, HasErrorMessage(failure.error));
  EXPECT_EQ(server.request_count(), 1);
}

INSTANTIATE_TEST_SUITE_P(
    Transfer, HttpGetFailureTest,
    ::testing::Values(GetFailure{"NoResponse", "", ConnectionMode::kStall, "timed out"},
                      GetFailure{"StalledBody", kPartialBody, ConnectionMode::kStall,
                                 "timed out"},
                      GetFailure{"TruncatedBody", kPartialBody, ConnectionMode::kClose,
                                 "failed after status 200"},
                      GetFailure{"BodyReset", kPartialBody, ConnectionMode::kResetFirst,
                                 "failed after status 200"}),
    [](const ::testing::TestParamInfo<GetFailure>& info) { return info.param.name; });

}  // namespace

TEST(HttpClientTest, RequestTimeoutAppliesAfterEarlyPostRejection) {
  // Reject the upload as soon as the request headers arrive, then stall the response.
  LoopbackHttpServer server({"HTTP/1.1 403 Forbidden\r\nContent-Length: 100\r\n\r\n{"},
                            ConnectionMode::kStall);
  ASSERT_TRUE(server.Start());
  HttpClient client({}, {}, std::chrono::milliseconds(250));
  CountingAuthSession session;
  auto response = client.Post(server.url("/v1/commit"), std::string(2 * 1024 * 1024, 'x'),
                              {}, *DefaultErrorHandler::Instance(), session);
  EXPECT_THAT(response, IsError(ErrorKind::kIOError));
  EXPECT_THAT(response, HasErrorMessage("timed out"));
  EXPECT_EQ(server.request_count(), 1);
}

TEST(HttpClientTest, SocketTimeoutLimitsTheWholeAttemptDespiteProgress) {
  // Each byte arrives within the timeout, but the whole body takes longer.
  LoopbackHttpServer server(ResponseBytes(200, "0123456789"),
                            /*body_byte_interval=*/std::chrono::milliseconds(100));
  ASSERT_TRUE(server.Start());
  ICEBERG_UNWRAP_OR_FAIL(auto options, HttpClientOptions::FromProperties(
                                           {{"rest.client.socket-timeout-ms", "500"}}));
  auto client = HttpClient::Make({}, options);
  CountingAuthSession session;
  auto response = client->Get(server.url("/v1/config"), {}, {},
                              *DefaultErrorHandler::Instance(), session);
  EXPECT_THAT(response, IsError(ErrorKind::kIOError));
  EXPECT_THAT(response, HasErrorMessage("timed out"));
  EXPECT_EQ(server.request_count(), 1);
}

TEST(HttpClientTest, RetriesPartialHeaderResetOnlyForSafeRequests) {
  for (const auto method : {HttpMethod::kGet, HttpMethod::kPost}) {
    SCOPED_TRACE(ToString(method));
    LoopbackHttpServer server({"HTTP/1.1 200 OK\r\nX-Partial: value", ResponseBytes(200)},
                              ConnectionMode::kResetFirst);
    ASSERT_TRUE(server.Start());
    auto client = HttpClient::Make({}, {.max_retries = 1});
    CountingAuthSession session;
    if (method == HttpMethod::kGet) {
      EXPECT_THAT(client->Get(server.url("/v1/config"), {}, {},
                              *DefaultErrorHandler::Instance(), session),
                  IsOk());
      EXPECT_EQ(server.request_count(), 2);
    } else {
      EXPECT_THAT(client->Post(server.url("/v1/commit"), "{}", {},
                               *DefaultErrorHandler::Instance(), session),
                  IsError(ErrorKind::kIOError));
      EXPECT_EQ(server.request_count(), 1);
    }
    EXPECT_EQ(session.calls, 1);
  }
}

TEST(HttpClientTest, PreservesFinalHeadersAndTrailers) {
  LoopbackHttpServer server(
      "HTTP/1.1 103 Early Hints\r\nX-Hint: early\r\n\r\n"
      "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n"
      "X-Test: final\r\nTrailer: X-Checksum\r\nConnection: close\r\n\r\n"
      "2\r\n{}\r\n0\r\nX-Checksum: abc\r\n\r\n");
  ASSERT_TRUE(server.Start());
  HttpClient client;
  CountingAuthSession session;
  ICEBERG_UNWRAP_OR_FAIL(auto response,
                         client.Get(server.url("/v1/config"), {}, {},
                                    *DefaultErrorHandler::Instance(), session));
  const auto headers = response.headers();
  EXPECT_FALSE(headers.contains("X-Hint"));
  EXPECT_THAT(headers, testing::Contains(testing::Pair("X-Test", "final")));
  EXPECT_THAT(headers, testing::Contains(testing::Pair("X-Checksum", "abc")));
}

TEST(HttpClientTest, ResponsesOutliveReusedConnectionAndClient) {
  for (const int32_t socket_timeout : {-1, 0, 2000}) {
    SCOPED_TRACE(socket_timeout);
    LoopbackHttpServer server(
        {"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nX-Test: first\r\n\r\n{}",
         ResponseBytes(200, "[]", "X-Test: second\r\n")},
        ConnectionMode::kKeepAlive);
    ASSERT_TRUE(server.Start());
    ICEBERG_UNWRAP_OR_FAIL(
        auto options,
        HttpClientOptions::FromProperties(
            {{"rest.client.connection-timeout-ms", "5000"},
             {"rest.client.socket-timeout-ms", std::to_string(socket_timeout)}}));
    auto client = HttpClient::Make({}, options);
    CountingAuthSession session;
    auto get = [&] {
      return client->Get(server.url("/v1/config"), {}, {},
                         *DefaultErrorHandler::Instance(), session);
    };
    ICEBERG_UNWRAP_OR_FAIL(auto first, get());
    ICEBERG_UNWRAP_OR_FAIL(auto second, get());
    client.reset();

    EXPECT_EQ(server.request_count(), 2);
    EXPECT_EQ(server.connection_count(), 1);
    EXPECT_EQ(first.status_code(), 200);
    EXPECT_EQ(first.body(), "{}");
    EXPECT_EQ(first.headers().at("X-Test"), "first");
    EXPECT_EQ(second.status_code(), 200);
    EXPECT_EQ(second.body(), "[]");
    EXPECT_EQ(second.headers().at("X-Test"), "second");
  }
}

TEST(HttpClientTest, SharesClientAcrossConcurrentRequests) {
  std::promise<void> first_received;
  std::promise<void> second_done;
  LoopbackHttpServer first([&](const std::string&) {
    first_received.set_value();
    EXPECT_EQ(second_done.get_future().wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    return ResponseBytes(200, "first");
  });
  LoopbackHttpServer second(ResponseBytes(200, "second"));
  ASSERT_TRUE(first.Start());
  ASSERT_TRUE(second.Start());
  auto client = HttpClient::Make({}, {.socket_timeout_ms = 5000, .max_retries = 0});
  auto session = auth::AuthSession::MakeDefault({});
  auto get = [&](const LoopbackHttpServer& server) {
    return client->Get(server.url("/v1/config"), {}, {}, *DefaultErrorHandler::Instance(),
                       *session);
  };
  auto pending = std::async(std::launch::async, [&] { return get(first); });
  ASSERT_EQ(first_received.get_future().wait_for(std::chrono::seconds(5)),
            std::future_status::ready);
  auto response = get(second);
  second_done.set_value();
  ASSERT_THAT(response, IsOk());
  EXPECT_EQ(response->body(), "second");
  ICEBERG_UNWRAP_OR_FAIL(auto delayed, pending.get());
  EXPECT_EQ(delayed.body(), "first");
}

TEST(HttpClientTest, RetriesGetOn503BeforeReadingTheBody) {
  LoopbackHttpServer server({"HTTP/1.1 503 Service Unavailable\r\nRetry-After: 1\r\n"
                             "Content-Length: 100\r\n\r\n{",
                             ResponseBytes(200)},
                            ConnectionMode::kStall);
  ASSERT_TRUE(server.Start());
  auto client =
      HttpClient::Make({}, HttpClientOptions{.socket_timeout_ms = 500, .max_retries = 1});
  CountingAuthSession session;
  ICEBERG_UNWRAP_OR_FAIL(auto response,
                         client->Get(server.url("/v1/config"), {}, {},
                                     *DefaultErrorHandler::Instance(), session));
  EXPECT_EQ(response.body(), "{}");
  EXPECT_EQ(server.request_count(), 2);
  EXPECT_EQ(session.calls, 1);
}

TEST(HttpClientTest, RetriesPostOn429WithTheSameAuthenticationAndBody) {
  LoopbackHttpServer server(std::vector<std::string>{
      ResponseBytes(429, "{}", "Retry-After: 1\r\n"), ResponseBytes(200)});
  ASSERT_TRUE(server.Start());
  auto client = HttpClient::Make({}, {.max_retries = 1});
  CountingAuthSession session;
  EXPECT_THAT(client->Post(server.url("/v1/commit"), R"({"updates":[]})", {},
                           *DefaultErrorHandler::Instance(), session),
              IsOk());
  EXPECT_EQ(session.calls, 1);
  const auto requests = server.requests();
  ASSERT_EQ(requests.size(), 2);
  EXPECT_EQ(requests[0], requests[1]);
  EXPECT_THAT(requests[0], testing::HasSubstr("Bearer attempt-1"));
  EXPECT_THAT(requests[0], testing::EndsWith(R"({"updates":[]})"));
}

class HttpCommitFailureTest : public ::testing::TestWithParam<int> {};

TEST_P(HttpCommitFailureTest, PreservesUnknownStateWithoutRetry) {
  // A replay could return a conflict even though the first commit took effect.
  const int code = GetParam();
  const nlohmann::json error = {{"error",
                                 {{"code", code},
                                  {"type", "CommitStateUnknownException"},
                                  {"message", "commit pending"}}}};
  LoopbackHttpServer server(std::vector<std::string>{
      ResponseBytes(code, error.dump(), code == 503 ? "Retry-After: 1\r\n" : ""),
      ResponseBytes(409)});
  ASSERT_TRUE(server.Start());
  HttpClient client;
  CountingAuthSession session;
  auto response = client.Post(server.url("/v1/commit"), "{}", {},
                              *TableCommitErrorHandler::Instance(), session);
  EXPECT_THAT(response, IsError(ErrorKind::kCommitStateUnknown));
  EXPECT_THAT(response, HasErrorMessage("commit pending"));
  EXPECT_EQ(server.request_count(), 1);
  EXPECT_EQ(session.calls, 1);
}

INSTANTIATE_TEST_SUITE_P(ServerErrors, HttpCommitFailureTest,
                         ::testing::Values(500, 502, 503, 504),
                         ::testing::PrintToStringParamName());

TEST(HttpClientTest, PostFormLeavesRateLimitRetriesToOAuth) {
  LoopbackHttpServer server(std::vector<std::string>{
      ResponseBytes(429, R"({"error":"temporarily_unavailable"})", "Retry-After: 1\r\n"),
      ResponseBytes(200)});
  ASSERT_TRUE(server.Start());
  HttpClient client;
  CountingAuthSession session;
  auto response =
      client.PostForm(server.url("/token"), {{"grant_type", "client_credentials"}}, {},
                      *OAuthErrorHandler::Instance(), session);
  EXPECT_THAT(response, IsError(ErrorKind::kRestError));
  EXPECT_THAT(response, HasErrorMessage("temporarily_unavailable"));
  EXPECT_EQ(server.request_count(), 1);
}

TEST(HttpClientTest, DoesNotRetryDelete) {
  for (const auto& failure : {ResponseBytes(504), ResponseBytes(429), std::string{}}) {
    SCOPED_TRACE(failure);
    LoopbackHttpServer server(std::vector<std::string>{failure, ResponseBytes(204, "")});
    ASSERT_TRUE(server.Start());
    HttpClient client;
    CountingAuthSession session;
    auto result = client.Delete(server.url("/v1/namespaces/ns/tables/t"),
                                {{"purgeRequested", "true"}}, {},
                                *TableErrorHandler::Instance(), session);
    EXPECT_FALSE(result.has_value());
    EXPECT_EQ(server.request_count(), 1);
  }
}

TEST(HttpClientTest, DoesNotRetryRejectedProxyConnect) {
  struct ScopedEnv {
    const char* key;
    std::optional<std::string> previous;
    ScopedEnv(const char* name, const std::string& value) : key(name) {
      if (const char* old = std::getenv(key)) previous = old;
      EXPECT_EQ(::setenv(key, value.c_str(), 1), 0);
    }
    ~ScopedEnv() {
      if (previous) {
        ::setenv(key, previous->c_str(), 1);
      } else {
        ::unsetenv(key);
      }
    }
  };
  LoopbackHttpServer proxy(ResponseBytes(403, ""));
  ASSERT_TRUE(proxy.Start());
  ScopedEnv https_proxy("https_proxy", proxy.url(""));
  ScopedEnv no_proxy("no_proxy", "localhost");
  HttpClient client;
  CountingAuthSession session;
  EXPECT_THAT(client.Get("https://127.0.0.1/v1/config", {}, {},
                         *ConfigErrorHandler::Instance(), session),
              IsError(ErrorKind::kIOError));
  EXPECT_THAT(proxy.requests(), testing::ElementsAre(testing::StartsWith("CONNECT ")));
}

TEST(HttpClientTest, RetriesAnEmptyReplyWithoutReauthenticating) {
  for (const auto method : {HttpMethod::kGet, HttpMethod::kHead}) {
    SCOPED_TRACE(ToString(method));
    LoopbackHttpServer server(std::vector<std::string>{"", ResponseBytes(200, "")});
    ASSERT_TRUE(server.Start());
    auto client = HttpClient::Make({}, {.max_retries = 1});
    CountingAuthSession session;
    const auto url = server.url("/v1/resource");
    const auto& handler = *DefaultErrorHandler::Instance();
    auto send = [&] {
      if (method == HttpMethod::kHead) return client->Head(url, {}, handler, session);
      return client->Get(url, {}, {}, handler, session);
    };
    ICEBERG_UNWRAP_OR_FAIL(auto response, send());
    EXPECT_EQ(response.status_code(), 200);
    EXPECT_EQ(session.calls, 1);
    const auto requests = server.requests();
    ASSERT_EQ(requests.size(), 2);
    EXPECT_THAT(requests[0], testing::StartsWith(std::format("{} ", ToString(method))));
    EXPECT_EQ(requests[0], requests[1]);
  }
}

TEST(HttpClientTest, StopsAfterConfiguredNumberOfRetries) {
  LoopbackHttpServer server(std::vector<std::string>{"", "", "", ResponseBytes(200)});
  ASSERT_TRUE(server.Start());
  auto client = HttpClient::Make({}, {.max_retries = 2});
  CountingAuthSession session;
  EXPECT_THAT(client->Get(server.url("/v1/config"), {}, {},
                          *DefaultErrorHandler::Instance(), session),
              IsError(ErrorKind::kIOError));
  EXPECT_EQ(server.request_count(), 3);
  EXPECT_EQ(session.calls, 1);
}

TEST(HttpClientTest, UserAgentUsesPropertyUnlessHeaderIsSet) {
  LoopbackHttpServer server(ResponseBytes(200));
  ASSERT_TRUE(server.Start());
  ICEBERG_UNWRAP_OR_FAIL(auto options, HttpClientOptions::FromProperties(
                                           {{"rest.client.user-agent", "property/1.0"}}));
  CountingAuthSession session;
  for (const auto& client :
       {HttpClient::Make(), HttpClient::Make({}, options),
        HttpClient::Make({{"user-agent", "explicit/2.0"}}, options)}) {
    ASSERT_THAT(client->Get(server.url("/v1/config"), {}, {},
                            *DefaultErrorHandler::Instance(), session),
                IsOk());
  }
  const auto requests = server.requests();
  ASSERT_EQ(requests.size(), 3);
  EXPECT_THAT(RequestHeaders(requests[0]).at("User-Agent"),
              testing::StartsWith("iceberg-cpp/"));
  EXPECT_EQ(RequestHeaders(requests[1]).at("User-Agent"), "property/1.0");
  EXPECT_EQ(RequestHeaders(requests[2]).at("User-Agent"), "explicit/2.0");
}

TEST(HttpClientTest, PostReportsTransferFailureAfterSuccessfulStatus) {
  // A write that got its status may have taken effect, so the caller must treat
  // the result as unknown rather than retrying or cleaning up automatically.
  constexpr std::string_view kBody = R"({"metadata-location":"s3://bucket/m.json"})";
  const auto response_bytes = std::format(
      "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
      "Transfer-Encoding: chunked\r\n\r\n{:x}\r\n{}\r\n",
      kBody.size(), kBody);
  LoopbackHttpServer server(response_bytes);
  ASSERT_TRUE(server.Start());
  HttpClient client;
  CountingAuthSession session;
  auto response = client.Post(server.url("/v1/commit"), "{}", {},
                              *DefaultErrorHandler::Instance(), session);
  EXPECT_EQ(server.request_count(), 1);
  EXPECT_THAT(response, IsError(ErrorKind::kIOError));
  EXPECT_THAT(response, HasErrorMessage("failed after status 200"));
}

#endif

class CapturingAuthSession final : public auth::AuthSession {
 public:
  Result<HttpRequest> Authenticate(HttpRequest request) override {
    request_ = std::move(request);
    return InvalidArgument("captured");
  }

  const HttpRequest& request() const { return request_; }

 private:
  HttpRequest request_;
};

TEST(HttpClientTest, PostFormEncodesFieldNamesAndValuesBeforeAuthentication) {
  HttpClient client;
  CapturingAuthSession session;
  auto result = client.PostForm("https://auth.example/token", {{"a b+c", "x y+z&="}}, {},
                                *DefaultErrorHandler::Instance(), session);
  EXPECT_THAT(result, IsError(ErrorKind::kInvalidArgument));
  EXPECT_EQ(session.request().body, "a+b%2Bc=x+y%2Bz%26%3D");
}

TEST(HttpClientTest, BuildsRequestUriLikeJavaHttpRequest) {
  const std::string base_uri = "https://catalog.example/api/";
  for (const auto& client :
       {std::make_shared<HttpClient>(std::unordered_map<std::string, std::string>{},
                                     std::chrono::milliseconds{},
                                     std::chrono::milliseconds{}, base_uri),
        HttpClient::Make({}, {}, base_uri)}) {
    CapturingAuthSession session;
    const auto& handler = *DefaultErrorHandler::Instance();
    const auto expect_url = [&](const Result<HttpResponse>& response,
                                std::string_view expected_url) {
      EXPECT_THAT(response, IsError(ErrorKind::kInvalidArgument));
      EXPECT_THAT(response, HasErrorMessage("captured"));
      EXPECT_EQ(session.request().url, expected_url);
    };

    const std::string path = "v1/oauth/tokens///";
    const std::string url = "https://catalog.example/api/v1/oauth/tokens";
    expect_url(client->Get(path, {{"page", "2"}}, {}, handler, session), url + "?page=2");
    expect_url(client->Post(path, "{}", {}, handler, session), url);
    expect_url(client->PostForm(path, {}, {}, handler, session), url);
    expect_url(client->Head(path, {}, handler, session), url);
    expect_url(client->Delete(path, {{"page", "2"}}, {}, handler, session),
               url + "?page=2");

    expect_url(client->PostForm("https://auth.example/token/", {}, {}, handler, session),
               "https://auth.example/token/");
  }
}

// Redirect responses must be reported without replaying the request at the target.
TEST(HttpClientTest, DoesNotFollowRedirects) {
#ifdef _WIN32
  GTEST_SKIP() << "Loopback test server is only implemented for POSIX";
#else
  for (const int status_code : {301, 302, 303, 307, 308}) {
    SCOPED_TRACE(status_code);
    LoopbackHttpServer target(ResponseBytes(200));
    ASSERT_TRUE(target.Start());

    LoopbackHttpServer redirector(ResponseBytes(
        status_code, "", std::format("Location: {}\r\n", target.url("/v1/config"))));
    ASSERT_TRUE(redirector.Start());

    HttpClient client({}, std::chrono::seconds(10), std::chrono::seconds(10));
    auto session = auth::AuthSession::MakeDefault(
        {{"Authorization", "Bearer token"},
         {"Original-Authorization", "Bearer delegate-token"},
         {"X-Amz-Security-Token", "session-token"}});
    const auto& handler = *DefaultErrorHandler::Instance();
    const std::string url = redirector.url("/v1/config");

    auto expect_not_followed = [&](const Result<HttpResponse>& result,
                                   std::string_view method) {
      SCOPED_TRACE(method);
      EXPECT_THAT(result, IsError(ErrorKind::kRestError));
      EXPECT_THAT(result, HasErrorMessage(std::format("code: {}", status_code)));
      EXPECT_EQ(target.request_count(), 0);
    };

    expect_not_followed(client.Get(url, {}, {}, handler, *session), "GET");
    expect_not_followed(client.Post(url, "{}", {}, handler, *session), "POST");
    expect_not_followed(client.PostForm(url, {{"grant_type", "client_credentials"}}, {},
                                        handler, *session),
                        "POST form");
    expect_not_followed(client.Head(url, {}, handler, *session), "HEAD");
    expect_not_followed(client.Delete(url, {}, {}, handler, *session), "DELETE");

    EXPECT_EQ(redirector.request_count(), 5);
  }
#endif
}

TEST(HttpClientRetryTest, RetriesRecoverableTransferErrorsOnlyBeforeFinalHeaders) {
  cpr::Response response;
  for (const auto code : {cpr::ErrorCode::GOT_NOTHING, cpr::ErrorCode::SEND_ERROR,
                          cpr::ErrorCode::RECV_ERROR, cpr::ErrorCode::HTTP2,
                          cpr::ErrorCode::HTTP2_STREAM}) {
    SCOPED_TRACE(static_cast<int>(code));
    response.error.code = code;
    for (const auto method : {HttpMethod::kGet, HttpMethod::kHead}) {
      EXPECT_TRUE(detail::ShouldRetry(response, method, 1, 1));
      EXPECT_FALSE(detail::ShouldRetry(response, method, 2, 1));
    }
    EXPECT_FALSE(detail::ShouldRetry(response, HttpMethod::kPost, 1, 1));
    EXPECT_EQ(detail::RetryInterval(response, 1), std::chrono::milliseconds::zero());
  }

  response.error.code = cpr::ErrorCode::RECV_ERROR;
  response.status_code = 200;
  EXPECT_TRUE(detail::ShouldRetry(response, HttpMethod::kGet, 1, 1,
                                  /*final_headers_complete=*/false));
  EXPECT_FALSE(detail::ShouldRetry(response, HttpMethod::kGet, 1, 1));
}

TEST(HttpClientRetryTest, DoesNotRetryOtherTransferFailures) {
  cpr::Response response;
  for (const auto code :
       {cpr::ErrorCode::OPERATION_TIMEDOUT, cpr::ErrorCode::SSL_CONNECT_ERROR,
        cpr::ErrorCode::COULDNT_CONNECT, cpr::ErrorCode::COULDNT_RESOLVE_HOST,
        cpr::ErrorCode::PARTIAL_FILE, cpr::ErrorCode::WEIRD_SERVER_REPLY,
        cpr::ErrorCode::ABORTED_BY_CALLBACK}) {
    SCOPED_TRACE(static_cast<int>(code));
    response.error.code = code;
    EXPECT_FALSE(detail::ShouldRetry(response, HttpMethod::kGet, 1, 1));
  }
}

TEST(HttpClientRetryTest, StatusRetriesRespectMethodAndRetryLimit) {
  const auto check = [](int code, bool retry_read) {
    SCOPED_TRACE(code);
    cpr::Response response;
    response.status_code = code;
    for (const auto method : {HttpMethod::kGet, HttpMethod::kHead}) {
      SCOPED_TRACE(ToString(method));
      EXPECT_EQ(detail::ShouldRetry(response, method, 1, 1), retry_read);
      EXPECT_FALSE(detail::ShouldRetry(response, method, 2, 1));
    }
    EXPECT_EQ(detail::ShouldRetry(response, HttpMethod::kPost, 1, 1), code == 429);
    response.header["retry-after"] = "1";
    EXPECT_EQ(detail::ShouldRetry(response, HttpMethod::kPost, 1, 1), code == 429);
    EXPECT_FALSE(detail::ShouldRetry(response, HttpMethod::kPost, 2, 1));
  };
  for (int code : {408, 429, 500, 502, 503, 504}) check(code, true);
  for (int code : {200, 400, 501}) check(code, false);
}

TEST(HttpClientRetryTest, RetryAfterAcceptsSecondsAndAllHttpDateFormats) {
  cpr::Response response;
  for (const auto* value : {"2", "+2"}) {
    response.header["Retry-After"] = value;
    EXPECT_EQ(detail::RetryInterval(response, 1), std::chrono::seconds(2));
  }

  const auto now =
      std::chrono::system_clock::from_time_t(784111777) - std::chrono::milliseconds(250);
  for (const auto* value :
       {"Sun, 06 Nov 1994 08:49:37 GMT", "Sunday, 06-Nov-94 08:49:37 GMT",
        "Sun Nov  6 08:49:37 1994"}) {
    SCOPED_TRACE(value);
    response.header["Retry-After"] = value;
    EXPECT_EQ(detail::RetryInterval(response, 1, now), std::chrono::milliseconds(250));
  }
}

TEST(HttpClientRetryTest, Rfc850CutoffIncludesTimeOfDay) {
  namespace chrono = std::chrono;
  const auto now = chrono::sys_days{chrono::year{2026} / 12 / 31} + chrono::hours{12};
  cpr::Response response;
  response.header["Retry-After"] = "Thursday, 31-Dec-76 12:00:00 GMT";
  const auto cutoff = chrono::sys_days{chrono::year{2076} / 12 / 31} + chrono::hours{12};
  EXPECT_EQ(detail::RetryInterval(response, 1, now), cutoff - now);
  const auto delay = detail::RetryInterval(response, 1, now - chrono::seconds{1});
  EXPECT_GE(delay, chrono::seconds{1});
  EXPECT_LT(delay, chrono::milliseconds{1100});
}

TEST(HttpClientRetryTest, LargeRetryAfterValuesSaturateWithoutOverflow) {
  for (const auto& value :
       {"9223372036854776", "18446744073709552", "9223372036854775807"}) {
    cpr::Response response;
    response.header["Retry-After"] = value;
    EXPECT_EQ(detail::RetryInterval(response, 1), std::chrono::milliseconds{INT64_MAX});
  }
}

TEST(HttpClientRetryTest, InvalidRetryAfterFallsBackWithoutOverflow) {
  for (const auto& value :
       {"9223372036854775808", "-9223372036854775808", "0", "-1", "invalid",
        "Thu, 01 Jan 1970 00:00:00 GMT", "01 Jan 2035", "Mon, 01 Jan 2035 00:00:00 UTC",
        "Mon, 01 Jan 2035 00:00:00 GMT extra", "Sun, 31 Feb 2030 13:00:00 GMT"}) {
    SCOPED_TRACE(value);
    cpr::Response response;
    response.header["Retry-After"] = value;
    const auto delay = detail::RetryInterval(
        response, 1,
        std::chrono::system_clock::time_point{} + std::chrono::milliseconds(1));
    EXPECT_GE(delay, std::chrono::seconds(1));
    EXPECT_LT(delay, std::chrono::milliseconds(1100));
  }
}

TEST(HttpClientRetryTest, ExponentialBackoffIsCapped) {
  cpr::Response response;
  EXPECT_EQ(detail::RetryInterval(response, 0), std::chrono::milliseconds::zero());
  for (int64_t attempt : {1, 2, 3, 4, 5, 6}) {
    const auto base = std::chrono::milliseconds(1000 << (attempt - 1));
    const auto delay = detail::RetryInterval(response, attempt);
    EXPECT_GE(delay, base);
    EXPECT_LT(delay, base + base / 10);
  }
  for (int64_t attempt : {int64_t{7}, int64_t{8}, INT64_MAX}) {
    const auto delay = detail::RetryInterval(response, attempt);
    EXPECT_GE(delay, std::chrono::seconds(64));
    EXPECT_LT(delay, std::chrono::milliseconds(70400));
  }
}

// Keep brace-initialized calls unambiguous when adding client options.
static_assert(requires {
  HttpClient();
  HttpClient({});
  HttpClient({}, {});
  HttpClient({}, {}, {});
  HttpClient({}, {}, {}, {});
});

TEST(HttpClientOptionsTest, DefaultsMatchCatalogProperties) {
  using Properties = std::unordered_map<std::string, std::string>;
  for (const auto& properties :
       {Properties{}, Properties{{"rest.client.connection-timeout-ms", "0"},
                                 {"rest.client.socket-timeout-ms", "0"}}}) {
    SCOPED_TRACE(properties.empty() ? "defaults" : "explicit zero");
    ICEBERG_UNWRAP_OR_FAIL(auto options, HttpClientOptions::FromProperties(properties));
    EXPECT_EQ(options.connection_timeout_ms,
              RestCatalogProperties::kClientConnectionTimeoutMs.value());
    EXPECT_EQ(options.socket_timeout_ms,
              RestCatalogProperties::kClientSocketTimeoutMs.value());
    EXPECT_EQ(options.max_retries, 5);
    EXPECT_FALSE(options.user_agent.has_value());
  }
}

TEST(HttpClientOptionsTest, AppliesTransportProperties) {
  ICEBERG_UNWRAP_OR_FAIL(auto options,
                         HttpClientOptions::FromProperties(
                             {{"rest.client.connection-timeout-ms", "+2147483648"},
                              {"rest.client.socket-timeout-ms", "29"},
                              {"rest.client.max-retries", "+2"},
                              {"rest.client.user-agent", "custom/1.0"}}));
  EXPECT_EQ(options.connection_timeout_ms, 2147483648LL);
  EXPECT_EQ(options.socket_timeout_ms, 29);
  EXPECT_EQ(options.max_retries, 2);
  EXPECT_EQ(options.user_agent, "custom/1.0");
}

TEST(HttpClientOptionsTest, RejectsInvalidSettingsWithoutEchoingValues) {
  for (auto key : {"rest.client.connection-timeout-ms", "rest.client.socket-timeout-ms",
                   "rest.client.max-retries"}) {
    auto result = HttpClientOptions::FromProperties({{key, "secret-response"}});
    EXPECT_THAT(result, IsError(ErrorKind::kInvalidArgument));
    EXPECT_THAT(result, HasErrorMessage(key));
    EXPECT_THAT(result, testing::Not(HasErrorMessage("secret-response")));
  }
  for (auto value : {"0", "-1", "+2147483648"}) {
    EXPECT_THAT(HttpClientOptions::FromProperties({{"rest.client.max-retries", value}}),
                IsError(ErrorKind::kInvalidArgument));
  }
}

}  // namespace iceberg::rest
