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

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <exception>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <utility>

#include "iceberg/catalog/rest/auth/auth_properties.h"
#include "iceberg/catalog/rest/auth/auth_session.h"
#include "iceberg/catalog/rest/auth/oauth2_util.h"
#include "iceberg/catalog/rest/http_client.h"
#include "iceberg/logging/log_macros.h"
#include "iceberg/util/base64.h"
#include "iceberg/util/macros.h"
#include "iceberg/util/retry_util.h"
#include "iceberg/util/scheduled_executor_internal.h"
#include "iceberg/util/string_util.h"
#include "iceberg/util/url_encoder.h"

namespace iceberg::rest::auth::internal {

inline std::optional<std::chrono::steady_clock::time_point> TokenExpirationTime(
    const OAuthTokenResponse& response,
    std::chrono::steady_clock::time_point request_started_at,
    std::chrono::system_clock::time_point now_system = std::chrono::system_clock::now(),
    std::chrono::steady_clock::time_point now_steady = std::chrono::steady_clock::now()) {
  if (auto exp_ms = OAuth2Util::ExpiresAtMillis(response.access_token);
      exp_ms.has_value()) {
    auto expiration_system =
        std::chrono::system_clock::time_point(std::chrono::milliseconds(*exp_ms));
    return now_steady + (expiration_system - now_system);
  }
  if (response.expires_in_secs.has_value()) {
    return request_started_at + std::chrono::seconds(*response.expires_in_secs);
  }
  return std::nullopt;
}

/// The grant a session may use to refresh its token, independent of scheduling.
enum class RefreshMode { kDisabled, kTokenExchange, kClientCredentials };

/// Client authentication for exchange recovery only. A child can share this
/// without retaining its parent or exposing the credential through OAuth2Info().
struct ExchangeRecoveryAuth {
  /// Shared by all sessions inheriting this authentication, even across token rotations.
  const uint64_t cache_id;
  const std::string client_id;
  const std::string client_secret;

  ExchangeRecoveryAuth(const ExchangeRecoveryAuth&) = delete;
  ExchangeRecoveryAuth& operator=(const ExchangeRecoveryAuth&) = delete;

  static Result<std::shared_ptr<const ExchangeRecoveryAuth>> FromCredential(
      const std::string& credential);

  std::unordered_map<std::string, std::string> BasicAuthHeaders() const {
    // RFC 6749 section 2.3.1 encodes each field before adding the Basic separator.
    auto credential = UrlEncoder::EncodeFormComponent(client_id) + ":" +
                      UrlEncoder::EncodeFormComponent(client_secret);
    return {{"Authorization", "Basic " + Base64::Encode(credential)}};
  }

 private:
  ExchangeRecoveryAuth(uint64_t id, const AuthProperties& properties)
      : cache_id(id),
        client_id(properties.client_id()),
        client_secret(properties.client_secret()) {}
};

/// \brief Internal OAuth2 authentication session.
class OAuth2Session final : public AuthSession,
                            public std::enable_shared_from_this<OAuth2Session> {
 public:
  struct Config {
    std::string token_endpoint;
    std::string credential;
    std::string scope;
    std::unordered_map<std::string, std::string> optional_oauth_params;
    RefreshMode refresh_mode = RefreshMode::kDisabled;
    std::shared_ptr<const ExchangeRecoveryAuth> recovery_auth;
    /// Borrowed executor for background refresh. Null disables scheduling.
    Executor* refresh_executor = nullptr;
    /// Internal clock override for deterministic expiration tests.
    std::function<std::chrono::steady_clock::time_point()> now =
        std::chrono::steady_clock::now;
  };

  static Result<std::shared_ptr<OAuth2Session>> Make(
      const OAuthTokenResponse& initial_token, Config config,
      std::shared_ptr<HttpClient> client,
      std::optional<std::chrono::steady_clock::time_point> token_request_started_at) {
    ICEBERG_PRECHECK(client != nullptr, "OAuth2 session HTTP client must not be null");
    AuthProperties refresh_properties;
    if (config.refresh_mode == RefreshMode::kClientCredentials) {
      ICEBERG_ASSIGN_OR_RAISE(refresh_properties, MakeRefreshProperties(config));
    } else if (config.refresh_mode == RefreshMode::kTokenExchange &&
               !config.recovery_auth && !config.credential.empty()) {
      ICEBERG_ASSIGN_OR_RAISE(config.recovery_auth,
                              ExchangeRecoveryAuth::FromCredential(config.credential));
    }
    auto session = std::shared_ptr<OAuth2Session>(new OAuth2Session(
        std::move(config), std::move(refresh_properties), std::move(client)));
    session->SetInitialToken(initial_token, token_request_started_at);
    return session;
  }

  Result<HttpRequest> Authenticate(HttpRequest request) override {
    std::shared_lock lock(mutex_);
    for (const auto& [key, value] : headers_) {
      request.headers.try_emplace(key, value);
    }
    return request;
  }

  std::optional<OAuth2SessionInfo> OAuth2Info() const override {
    std::shared_lock lock(mutex_);
    return OAuth2SessionInfo{
        .token = token_,
        .issued_token_type = issued_token_type_,
        .credential = config_.credential,
        .scope = config_.scope,
        .oauth2_server_uri = config_.token_endpoint,
        .optional_oauth_params = config_.optional_oauth_params,
        .headers = headers_,
    };
  }

  Status Close() override { return CloseImpl(); }

  /// \brief Stop scheduling token refreshes without waiting.
  ///
  /// Unlike Close(), this does not wait for an in-flight refresh to finish, so it
  /// is safe to call from any thread, including refresh executor workers. The
  /// session keeps its current token and remains usable; an in-flight refresh may
  /// still update the token but will not schedule further refreshes.
  void StopRefreshing() {
    {
      std::lock_guard lock(refresh_mutex_);
      closed_ = true;
    }
    if (scheduler_) {
      scheduler_->Shutdown();
    }
  }

  /// \brief Expiration time of the current token, or std::nullopt if unknown.
  std::optional<std::chrono::steady_clock::time_point> ExpiresAt() const {
    std::shared_lock lock(mutex_);
    if (expires_at_ == std::chrono::steady_clock::time_point{}) {
      return std::nullopt;
    }
    return expires_at_;
  }

  /// \brief Allowed refresh grant, even when no background task is scheduled.
  RefreshMode refresh_mode() const { return config_.refresh_mode; }

  std::shared_ptr<const ExchangeRecoveryAuth> recovery_auth() const {
    return config_.recovery_auth;
  }

  /// \brief Whether this session will keep refreshing its token.
  ///
  /// False if expiration is unknown, refresh is disabled, was stopped by
  /// StopRefreshing() or Close(), or gave up after repeated failures.
  bool IsRefreshable() const {
    std::lock_guard lock(refresh_mutex_);
    return scheduler_.has_value() && !closed_ && !refresh_stopped_;
  }

  ~OAuth2Session() override { std::ignore = CloseImpl(); }

 private:
  OAuth2Session(Config config, AuthProperties refresh_properties,
                std::shared_ptr<HttpClient> client)
      : config_(std::move(config)),
        refresh_properties_(std::move(refresh_properties)),
        client_(std::move(client)) {
    if (refresh_mode() != RefreshMode::kDisabled && config_.refresh_executor != nullptr) {
      scheduler_.emplace(*config_.refresh_executor);
    }
  }

  Status CloseImpl() {
    // Stop queued refreshes before shutting down the scheduler.
    {
      std::lock_guard lock(refresh_mutex_);
      closed_ = true;
    }
    if (scheduler_) {
      scheduler_->Shutdown();
    }
    std::unique_lock lock(refresh_mutex_);
    refresh_cv_.wait(lock, [this] { return active_refresh_count_ == 0; });
    return {};
  }

  static Result<AuthProperties> MakeRefreshProperties(const Config& config) {
    std::unordered_map<std::string, std::string> properties =
        config.optional_oauth_params;
    properties[AuthProperties::kCredential.key()] = config.credential;
    properties[AuthProperties::kScope.key()] = config.scope;
    properties[AuthProperties::kOAuth2ServerUri.key()] = config.token_endpoint;
    return AuthProperties::FromProperties(properties);
  }

  class RefreshAttemptGuard {
   public:
    explicit RefreshAttemptGuard(OAuth2Session& session) : session_(session) {
      std::lock_guard lock(session_.refresh_mutex_);
      active_ = !session_.closed_;
      if (active_) {
        ++session_.active_refresh_count_;
      }
    }

    ~RefreshAttemptGuard() {
      if (!active_) {
        return;
      }
      bool notify = false;
      {
        std::lock_guard lock(session_.refresh_mutex_);
        notify = --session_.active_refresh_count_ == 0;
      }
      if (notify) {
        session_.refresh_cv_.notify_all();
      }
    }

    bool IsActive() const { return active_; }

   private:
    OAuth2Session& session_;
    bool active_ = false;
  };

  void UpdateTokenState(const OAuthTokenResponse& token_response,
                        std::optional<std::chrono::steady_clock::time_point> expiration) {
    token_ = token_response.access_token;
    issued_token_type_ = token_response.issued_token_type.empty()
                             ? AuthProperties::kAccessTokenType
                             : token_response.issued_token_type;
    headers_ = OAuth2Util::AuthHeaders(token_);
    expires_at_ = expiration.value_or(std::chrono::steady_clock::time_point{});
  }

  void SetInitialToken(
      const OAuthTokenResponse& token_response,
      std::optional<std::chrono::steady_clock::time_point> token_request_started_at) {
    auto request_started_at = token_request_started_at.value_or(config_.now());
    UpdateTokenState(
        token_response,
        TokenExpirationTime(token_response, request_started_at,
                            std::chrono::system_clock::now(), config_.now()));
    if (!scheduler_) {
      return;
    }
    // Refresh an already-expired initial token immediately.
    if (auto delay = CalculateRefreshDelay()) {
      ScheduleRefresh(*delay);
    } else {
      MarkRefreshStopped();
    }
  }

  // Complete one refresh, including HTTP retries, on the executor's worker.
  std::optional<std::chrono::milliseconds> Refresh() {
    RefreshAttemptGuard guard(*this);
    if (!guard.IsActive()) {
      return std::nullopt;
    }

    auto result = RetryRunner<retry::StopRetryOn<>>({.num_retries = 5}).Run([this] {
      return RefreshToken();
    });
    if (!result.has_value()) {
      // One final credential-backed attempt, within the same close guard.
      result = RefreshToken(/*recover=*/true);
    }
    if (!result.has_value()) {
      ICEBERG_LOG_WARN("Failed to refresh OAuth2 token: {}", result.error().message);
      MarkRefreshStopped();
      return std::nullopt;
    }
    if (!result->has_value()) {
      MarkRefreshStopped();
    }
    return *result;
  }

  // Record that no further refresh will be scheduled.
  void MarkRefreshStopped() {
    std::lock_guard lock(refresh_mutex_);
    refresh_stopped_ = true;
  }

  Result<OAuthTokenResponse> FetchRefreshToken(const std::string& token,
                                               const std::string& issued_token_type,
                                               bool recover) {
    auto empty_session = AuthSession::MakeDefault({});
    if (refresh_mode() == RefreshMode::kClientCredentials) {
      return OAuth2Util::FetchToken(*client_, *empty_session, refresh_properties_);
    }
    auto headers = recover ? config_.recovery_auth->BasicAuthHeaders()
                           : OAuth2Util::AuthHeaders(token);
    // Explicit request headers override any default Authorization on the client.
    // Keep the current token as subject, without a parent actor.
    ICEBERG_ASSIGN_OR_RAISE(
        auto response, OAuth2Util::ExchangeToken(
                           *client_, *empty_session, headers, token, issued_token_type,
                           std::nullopt, std::nullopt, config_.scope,
                           config_.token_endpoint, config_.optional_oauth_params));
    // RFC 8693 allows N_A in an exchange response, but this session authenticates
    // resource requests with Bearer.
    if (!StringUtils::EqualsIgnoreCase(response.token_type, "bearer")) {
      return ValidationFailed("Cannot use OAuth2 token type '{}' as a bearer token",
                              response.token_type);
    }
    return response;
  }

  Result<std::optional<std::chrono::milliseconds>> RefreshToken(bool recover = false) {
    {
      std::lock_guard lock(refresh_mutex_);
      if (closed_ || refresh_mode() == RefreshMode::kDisabled) {
        return std::nullopt;
      }
    }
    try {
      std::string token;
      std::string issued_token_type;
      {
        std::shared_lock lock(mutex_);
        token = token_;
        issued_token_type = issued_token_type_;
        recover = recover || (expires_at_ != std::chrono::steady_clock::time_point{} &&
                              expires_at_ <= config_.now());
      }
      if (refresh_mode() == RefreshMode::kTokenExchange && recover &&
          !config_.recovery_auth) {
        ICEBERG_LOG_WARN("Stopping OAuth2 token refresh: no credential available");
        return std::nullopt;
      }
      auto request_started_at = config_.now();
      ICEBERG_ASSIGN_OR_RAISE(auto response,
                              FetchRefreshToken(token, issued_token_type, recover));
      auto expiration = TokenExpirationTime(
          response, request_started_at, std::chrono::system_clock::now(), config_.now());
      {
        std::unique_lock lock(mutex_);
        // Keep the current token available for requests and exchange retries until
        // the replacement has passed expiration validation.
        if (expiration.has_value() && *expiration <= config_.now()) {
          return TokenExpired("Refreshed OAuth2 token is already expired");
        }
        UpdateTokenState(response, expiration);
      }
      return CalculateRefreshDelay();
    } catch (const std::exception& e) {
      return UnknownError("OAuth2 token refresh threw: {}", e.what());
    } catch (...) {
      return UnknownError("OAuth2 token refresh threw a non-standard exception");
    }
  }

  static constexpr int kMaxSubmissionRetries = 5;

  void ScheduleRefresh(std::chrono::milliseconds delay, int submission_retries = 0) {
    auto weak_self = weak_from_this();
    ExecutorTask refresh([weak_self] {
      if (auto self = weak_self.lock()) {
        if (auto next_delay = self->Refresh()) {
          self->ScheduleRefresh(*next_delay);
        }
      }
    });
    ::iceberg::internal::TaskSubmissionCallback on_submission(
        [weak_self, submission_retries](Status status) {
          if (status.has_value()) {
            return;
          }
          if (submission_retries >= kMaxSubmissionRetries) {
            ICEBERG_LOG_WARN(
                "Stopping OAuth2 token refresh after repeated submission failures: {}",
                status.error().message);
            if (auto self = weak_self.lock()) {
              self->MarkRefreshStopped();
            }
            return;
          }
          if (auto self = weak_self.lock()) {
            // Requeue on the timer; HTTP retries start only after Submit succeeds.
            auto retry_delay = std::chrono::milliseconds(200) * (1 << submission_retries);
            self->ScheduleRefresh(retry_delay, submission_retries + 1);
          }
        });
    scheduler_->Schedule(delay, std::move(refresh), std::move(on_submission));
  }

  /// Returns nullopt if expiration is unknown.
  std::optional<std::chrono::milliseconds> CalculateRefreshDelay() const {
    std::shared_lock lock(mutex_);
    if (expires_at_ == std::chrono::steady_clock::time_point{}) {
      return std::nullopt;
    }
    auto now = config_.now();
    if (expires_at_ <= now) {
      return std::chrono::milliseconds::zero();
    }
    auto expires_in =
        std::chrono::duration_cast<std::chrono::milliseconds>(expires_at_ - now);
    auto refresh_window = std::min(expires_in / 10, std::chrono::milliseconds(300'000));
    auto wait_time = expires_in - refresh_window;
    return std::max(wait_time, std::chrono::milliseconds(10));
  }

  mutable std::shared_mutex mutex_;
  std::string token_;
  std::string issued_token_type_;
  std::unordered_map<std::string, std::string> headers_;
  std::chrono::steady_clock::time_point expires_at_{};
  Config config_;
  AuthProperties refresh_properties_;
  std::shared_ptr<HttpClient> client_;
  bool closed_ = false;
  // The refresh loop will not schedule another attempt. Guarded by refresh_mutex_.
  bool refresh_stopped_ = false;
  mutable std::mutex refresh_mutex_;
  std::condition_variable refresh_cv_;
  int active_refresh_count_ = 0;
  std::optional<::iceberg::internal::ScheduledExecutor> scheduler_;
};

/// An executor is required only when scheduling is requested and the mode allows refresh.
Result<std::shared_ptr<AuthSession>> MakeOAuth2Session(
    const OAuthTokenResponse& initial_token, OAuth2Session::Config config,
    std::shared_ptr<HttpClient> client, bool schedule_refresh,
    std::optional<std::chrono::steady_clock::time_point> token_request_started_at =
        std::nullopt);

}  // namespace iceberg::rest::auth::internal
