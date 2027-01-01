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

#include "iceberg/catalog/rest/auth/auth_session.h"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <utility>

#include "iceberg/catalog/rest/auth/auth_properties.h"
#include "iceberg/catalog/rest/auth/auth_session_internal.h"
#include "iceberg/catalog/rest/auth/oauth2_util.h"
#include "iceberg/catalog/rest/http_client.h"
#include "iceberg/util/macros.h"

namespace iceberg::rest::auth {

namespace {

/// \brief Default implementation that adds static headers to requests.
class DefaultAuthSession : public AuthSession {
 public:
  explicit DefaultAuthSession(std::unordered_map<std::string, std::string> headers)
      : headers_(std::move(headers)) {}

  Result<HttpRequest> Authenticate(HttpRequest request) override {
    for (const auto& [key, value] : headers_) {
      request.headers.try_emplace(key, value);
    }
    return request;
  }

 private:
  std::unordered_map<std::string, std::string> headers_;
};

}  // namespace

std::shared_ptr<AuthSession> AuthSession::MakeDefault(
    std::unordered_map<std::string, std::string> headers) {
  return std::make_shared<DefaultAuthSession>(std::move(headers));
}

Result<std::shared_ptr<AuthSession>> AuthSession::MakeOAuth2(
    const OAuthTokenResponse& initial_token, const std::string& token_endpoint,
    const std::string& client_id, const std::string& client_secret,
    const std::string& scope, bool keep_refreshed,
    const std::unordered_map<std::string, std::string>& optional_oauth_params,
    std::shared_ptr<HttpClient> client, Executor* auth_executor) {
  // The public factory has always refreshed with client_credentials.
  auto mode = keep_refreshed ? internal::RefreshMode::kClientCredentials
                             : internal::RefreshMode::kDisabled;
  return internal::MakeOAuth2Session(
      initial_token,
      {.token_endpoint = token_endpoint,
       .credential = client_id.empty() ? client_secret : client_id + ":" + client_secret,
       .scope = scope,
       .optional_oauth_params = optional_oauth_params,
       .refresh_mode = mode,
       .refresh_executor = auth_executor},
      std::move(client), keep_refreshed);
}

Result<std::shared_ptr<const internal::ExchangeRecoveryAuth>>
internal::ExchangeRecoveryAuth::FromCredential(const std::string& credential) {
  ICEBERG_ASSIGN_OR_RAISE(
      auto properties,
      AuthProperties::FromProperties({{AuthProperties::kCredential.key(), credential}}));
  static std::atomic<uint64_t> next_cache_id{0};
  return std::shared_ptr<const ExchangeRecoveryAuth>(new ExchangeRecoveryAuth(
      next_cache_id.fetch_add(1, std::memory_order_relaxed), properties));
}

Result<std::shared_ptr<AuthSession>> internal::MakeOAuth2Session(
    const OAuthTokenResponse& initial_token, OAuth2Session::Config config,
    std::shared_ptr<HttpClient> client, bool schedule_refresh,
    std::optional<std::chrono::steady_clock::time_point> token_request_started_at) {
  const bool should_schedule =
      config.refresh_mode != RefreshMode::kDisabled && schedule_refresh;
  ICEBERG_PRECHECK(!should_schedule || config.refresh_executor != nullptr,
                   "OAuth2 token refresh is enabled but no auth executor was provided; "
                   "pass an executor or set {}=false",
                   AuthProperties::kKeepRefreshed.key());
  if (!should_schedule) {
    config.refresh_executor = nullptr;
  }
  ICEBERG_ASSIGN_OR_RAISE(auto session, internal::OAuth2Session::Make(
                                            initial_token, std::move(config),
                                            std::move(client), token_request_started_at));
  return std::static_pointer_cast<AuthSession>(std::move(session));
}

}  // namespace iceberg::rest::auth
