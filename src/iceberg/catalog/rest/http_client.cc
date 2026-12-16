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
#include <charconv>
#include <chrono>
#include <climits>
#include <cstdint>
#include <ctime>
#include <iomanip>
#include <locale>
#include <map>
#include <mutex>
#include <optional>
#include <random>
#include <sstream>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include <cpr/cpr.h>
#include <curl/curl.h>

#include "iceberg/catalog/rest/auth/auth_session.h"
#include "iceberg/catalog/rest/catalog_properties.h"
#include "iceberg/catalog/rest/constant.h"
#include "iceberg/catalog/rest/error_handlers.h"
#include "iceberg/catalog/rest/http_client_internal.h"
#include "iceberg/catalog/rest/idempotency_internal.h"
#include "iceberg/catalog/rest/rest_util.h"
#include "iceberg/result.h"
#include "iceberg/util/macros.h"
#include "iceberg/util/property_util.h"
#include "iceberg/util/url_encoder.h"

namespace iceberg::rest {

namespace {

// Property names follow the Java HTTPClient.
constexpr std::string_view kRestMaxRetries = "rest.client.max-retries";
constexpr std::string_view kRestUserAgent = "rest.client.user-agent";

}  // namespace

Result<HttpClientOptions> HttpClientOptions::FromProperties(
    const std::unordered_map<std::string, std::string>& properties) {
  HttpClientOptions options;
  ICEBERG_ASSIGN_OR_RAISE(
      options.connection_timeout_ms,
      PropertyUtil::PropertyAsInt64(
          properties, RestCatalogProperties::kClientConnectionTimeoutMs.key(),
          options.connection_timeout_ms));
  ICEBERG_ASSIGN_OR_RAISE(
      options.socket_timeout_ms,
      PropertyUtil::PropertyAsInt64(properties,
                                    RestCatalogProperties::kClientSocketTimeoutMs.key(),
                                    options.socket_timeout_ms));
  ICEBERG_ASSIGN_OR_RAISE(
      options.max_retries,
      PropertyUtil::PropertyAsInt32(properties, kRestMaxRetries, options.max_retries));
  if (options.max_retries <= 0) {
    return InvalidArgument("HTTP client property '{}' must be positive", kRestMaxRetries);
  }
  if (auto it = properties.find(std::string(kRestUserAgent)); it != properties.end()) {
    options.user_agent = it->second;
  }
  if (auto it = properties.find(detail::kKeyLifetime); it != properties.end()) {
    options.idempotency_key_lifetime = detail::ParseKeyLifetime(it->second);
  }
  return options;
}

class HttpResponse::Impl {
 public:
  explicit Impl(cpr::Response response)
      : status_code_(static_cast<int32_t>(response.status_code)),
        body_(std::move(response.text)),
        headers_(response.header.begin(), response.header.end()) {}
  ~Impl() = default;

  static Result<HttpResponse> Make(cpr::Response response,
                                   const ErrorHandler& error_handler);

  int32_t status_code() const { return status_code_; }

  std::string body() const { return body_; }

  std::unordered_map<std::string, std::string> headers() const { return headers_; }

 private:
  int32_t status_code_;
  std::string body_;
  std::unordered_map<std::string, std::string> headers_;
};

HttpResponse::HttpResponse() = default;
HttpResponse::HttpResponse(int32_t status_code, std::string body) {
  cpr::Response cpr_response;
  cpr_response.status_code = status_code;
  cpr_response.text = std::move(body);
  impl_ = std::make_unique<HttpResponse::Impl>(std::move(cpr_response));
}

HttpResponse::~HttpResponse() = default;
HttpResponse::HttpResponse(HttpResponse&&) noexcept = default;
HttpResponse& HttpResponse::operator=(HttpResponse&&) noexcept = default;

int32_t HttpResponse::status_code() const { return impl_->status_code(); }

std::string HttpResponse::body() const { return impl_->body(); }

std::unordered_map<std::string, std::string> HttpResponse::headers() const {
  return impl_->headers();
}

namespace {

constexpr std::string_view kHeaderRetryAfter = "Retry-After";

/// \brief Request-execution I/O failures eligible for Java-style retries.
/// An empty reply corresponds to NoHttpResponseException. Premature entity
/// closure, malformed responses, DNS, connect, TLS and timeout errors are excluded.
bool IsRetriableTransportError(cpr::ErrorCode code) {
  switch (code) {
    case cpr::ErrorCode::GOT_NOTHING:
    case cpr::ErrorCode::SEND_ERROR:
    case cpr::ErrorCode::RECV_ERROR:
    case cpr::ErrorCode::HTTP2:
    case cpr::ErrorCode::HTTP2_STREAM:
      return true;
    default:
      return false;
  }
}

std::chrono::milliseconds Backoff(int64_t exec_count) {
  if (exec_count <= 0) return std::chrono::milliseconds::zero();
  return std::chrono::milliseconds(
      1000 * (exec_count > 7 ? int64_t{64} : int64_t{1} << (exec_count - 1)));
}

// Parse the three HTTP-date formats. curl_getdate also accepts non-HTTP
// formats and normalizes invalid dates such as February 31.
std::optional<std::chrono::sys_seconds> ParseHttpDate(
    std::string_view value, std::chrono::system_clock::time_point now) {
  namespace chrono = std::chrono;
  if (value.size() < 24 || value.size() > 33) return std::nullopt;

  std::string text(value);
  const char* format = "%a, %d %b %Y %H:%M:%S GMT";  // IMF-fixdate
  const bool rfc850 = value.size() != 24 && value[3] != ',';
  if (value.size() == 24) {
    format = "%a %b %d %H:%M:%S %Y";  // asctime
    // Normalize the space-padded day without relying on platform support for %e.
    if (text[8] == '0') return std::nullopt;
    if (text[8] == ' ') text[8] = '0';
  } else if (rfc850) {
    format = "%A, %d-%b-%y %H:%M:%S GMT";
  }

  std::tm tm{};
  std::istringstream input(text);
  input.imbue(std::locale::classic());
  if (!(input >> std::get_time(&tm, format)) || tm.tm_sec > 59) return std::nullopt;
  const auto time_of_day =
      chrono::hours{tm.tm_hour} + chrono::minutes{tm.tm_min} + chrono::seconds{tm.tm_sec};
  if (rfc850) {
    // RFC 9110 uses a rolling 50-year cutoff for two-digit years.
    const auto today = chrono::floor<chrono::days>(now);
    const auto cutoff = chrono::year_month_day{today} + chrono::years{50};
    const int yy = tm.tm_year % 100;
    const int year = (static_cast<int>(cutoff.year()) - yy) / 100 * 100 + yy;
    const auto candidate = chrono::year{year} / (tm.tm_mon + 1) / tm.tm_mday;
    tm.tm_year = year - 1900;
    if (candidate > cutoff || (candidate == cutoff && time_of_day > now - today)) {
      tm.tm_year -= 100;
    }
  }

  if (tm.tm_year < 0 || tm.tm_year > 8099) return std::nullopt;
  const auto date = chrono::year{tm.tm_year + 1900} / (tm.tm_mon + 1) / tm.tm_mday;
  if (!date.ok()) return std::nullopt;
  const chrono::sys_days day{date};
  // get_time accepts flexible spacing and field widths. Require an exact match,
  // including the actual weekday, before honoring a potentially long delay.
  tm.tm_wday = static_cast<int>(chrono::weekday{day}.c_encoding());
  std::ostringstream canonical;
  canonical.imbue(std::locale::classic());
  canonical << std::put_time(&tm, format);
  if (canonical.str() != text) return std::nullopt;

  return day + time_of_day;
}

std::optional<std::chrono::milliseconds> RetryAfter(
    const cpr::Response& response, std::chrono::system_clock::time_point now) {
  auto it = response.header.find(std::string(kHeaderRetryAfter));
  if (it == response.header.end()) return std::nullopt;
  auto value = std::string_view(it->second);
  if (value.starts_with('+')) value.remove_prefix(1);
  int64_t seconds = 0;
  auto [end, ec] = std::from_chars(value.data(), value.data() + value.size(), seconds);
  if (ec == std::errc{} && end == value.data() + value.size()) {
    if (seconds <= 0) return std::nullopt;
    if (seconds > INT64_MAX / 1000) return std::chrono::milliseconds{INT64_MAX};
    return std::chrono::milliseconds(seconds * 1000);
  }
  const auto date = ParseHttpDate(it->second, now);
  if (!date) return std::nullopt;
  const auto now_ms = std::chrono::time_point_cast<std::chrono::milliseconds>(now);
  if (*date <= now_ms) return std::nullopt;
  return *date - now_ms;
}

}  // namespace

namespace detail {

bool MutationGuard::Install(cpr::Session& session) {
#ifdef CURL_PREREQFUNC_OK
  // libcurl can transparently resend a write after an empty reply on a reused
  // connection. Only our retry loop may start another attempt. Check expiry
  // here as well, since connection setup can consume the remaining lifetime.
  curl_prereq_callback check = [](void* data, char*, char*, int, int) {
    auto& guard = *static_cast<MutationGuard*>(data);
    if (++guard.send_count > 1 ||
        (guard.retry_window && !guard.retry_window->AllowsRetry())) {
      return CURL_PREREQFUNC_ABORT;
    }
    return CURL_PREREQFUNC_OK;
  };
  auto* handle = session.GetCurlHolder()->handle;
  return curl_easy_setopt(handle, CURLOPT_PREREQDATA, this) == CURLE_OK &&
         curl_easy_setopt(handle, CURLOPT_PREREQFUNCTION, check) == CURLE_OK;
#else
  return false;
#endif
}

bool ShouldRetry(const cpr::Response& response, HttpMethod method, int64_t exec_count,
                 int max_retries, bool final_headers_complete, bool keyed) {
  // A key cannot identify a replacement table if the original drop never arrived.
  if (exec_count > max_retries || method == HttpMethod::kDelete) return false;
  const bool safe = method == HttpMethod::kGet || method == HttpMethod::kHead ||
                    method == HttpMethod::kPut || (method == HttpMethod::kPost && keyed);
  if (response.error) {
    // A reset during the final headers is an execution failure. A failure while
    // reading the response body must be propagated without replaying the request.
    return (!final_headers_complete || response.status_code == 0) && safe &&
           IsRetriableTransportError(response.error.code);
  }
  // A 503 with Retry-After does not establish whether a commit was applied.
  // Replaying an unkeyed POST can turn an unknown outcome into a conflict.
  const auto code = response.status_code;
  return code == 429 || (safe && (code == 408 || code == 500 || code == 502 ||
                                  code == 503 || code == 504));
}

std::chrono::milliseconds RetryInterval(const cpr::Response& response, int64_t exec_count,
                                        std::chrono::system_clock::time_point now) {
  // HttpRequestRetryStrategy's I/O-exception overload defaults to no delay.
  if (response.error) return std::chrono::milliseconds::zero();
  if (auto retry_after = RetryAfter(response, now)) return *retry_after;
  const auto delay = Backoff(exec_count);
  thread_local std::mt19937 generator{std::random_device{}()};
  std::uniform_int_distribution<int64_t> jitter(
      0, std::max<int64_t>(1, delay.count() / 10) - 1);
  return delay + std::chrono::milliseconds(jitter(generator));
}

}  // namespace detail

namespace {

/// \brief Default error type for unparseable REST responses.
constexpr std::string_view kRestExceptionType = "RESTException";

/// \brief Do not follow HTTP redirects on catalog requests.
///
/// cpr follows redirects by default. Signed requests are bound to the exact
/// request URL and cannot be re-signed for a redirect target, and headers set
/// on the request (e.g. the relocated `Original-Authorization` header used by
/// SigV4) would be sent unchanged to the new location. A redirect response is
/// therefore surfaced to the caller as an error instead of being followed.
const cpr::Redirect kNoFollowRedirects{/*maximum=*/0L, /*follow=*/false,
                                       /*cont_send_cred=*/false,
                                       cpr::PostRedirectFlags::POST_ALL};

/// \brief Merge default headers with per-request headers (per-request wins).
HttpHeaders MergeHeaders(
    const HttpHeaders& default_headers,
    const std::unordered_map<std::string, std::string>& request_headers) {
  HttpHeaders merged;
  for (const auto& [key, val] : default_headers) {
    merged.try_emplace(key, val);
  }
  for (const auto& [key, val] : request_headers) {
    merged[key] = val;
  }
  return merged;
}

cpr::Header ToCprHeader(const HttpRequest& request) {
  return {request.headers.begin(), request.headers.end()};
}

bool InCatalogScope(std::string_view url, const std::optional<std::string>& base_uri) {
  if (!base_uri) return true;
  const auto base = TrimTrailingSlash(*base_uri);
  const auto path = url.substr(0, url.find_first_of("?#"));
  // libcurl resolves parent segments before sending the request. A raw prefix
  // match alone would allow /catalog/../other to use /catalog's key lifetime.
  return path.starts_with(base) && path.substr(base.size()).starts_with('/') &&
         path.find("/../") == std::string_view::npos && !path.ends_with("/..");
}

// CPR converts milliseconds to a native long, which is 32 bits on Windows.
std::chrono::milliseconds Timeout(int64_t ms) {
  return std::chrono::milliseconds(std::clamp<int64_t>(ms, 0, LONG_MAX));
}

struct Attempt {
  cpr::Response response;
  bool retry = false;
};

Result<Attempt> SendOnce(const cpr::ConnectionPool& pool, const HttpRequest& request,
                         const HttpClientOptions& options, int64_t exec_count,
                         int max_retries,
                         const std::optional<detail::KeyWindow>& window) {
  Attempt attempt;
  auto& response = attempt.response;
  bool final_headers_complete = false;
  detail::MutationGuard guard{.retry_window =
                                  window && exec_count > 1 ? &*window : nullptr};
  cpr::Session session;
  const bool mutation =
      request.method == HttpMethod::kPost || request.method == HttpMethod::kDelete;
  if (!mutation || guard.Install(session)) {
    session.SetConnectionPool(pool);
  } else {
    // Without a pre-send check, use a fresh connection for writes and never
    // replay a key whose lifetime could expire while connecting.
    if (guard.retry_window) return IOError("Cannot verify idempotency key expiry");
    if (window) max_retries = 0;
  }
  session.SetConnectTimeout(cpr::ConnectTimeout{Timeout(options.connection_timeout_ms)});
  session.SetTimeout(cpr::Timeout{Timeout(options.socket_timeout_ms)});
  session.SetRedirect(kNoFollowRedirects);
  session.SetUrl(cpr::Url{request.url});
  session.SetHeader(ToCprHeader(request));
  session.SetHeaderCallback(
      cpr::HeaderCallback{[&](std::string_view header, intptr_t /*userdata*/) {
        response.raw_header.append(header);
        // Decide once at the end of the final headers. Trailers cannot enable retries.
        if (final_headers_complete || (header != "\r\n" && header != "\n")) {
          return true;
        }
        curl_easy_getinfo(session.GetCurlHolder()->handle, CURLINFO_RESPONSE_CODE,
                          &response.status_code);
        if (response.status_code < 200) return true;
        final_headers_complete = true;
        if (response.status_code < 400) return true;
        attempt.retry = detail::ShouldRetry(response, request.method, exec_count,
                                            max_retries, true, window.has_value());
        if (attempt.retry && window) {
          // Keep the original error body if the wait cannot fit, including jitter.
          response.header = cpr::util::parseHeader(response.raw_header);
          const auto backoff = Backoff(exec_count);
          const auto bound = RetryAfter(response, std::chrono::system_clock::now())
                                 .value_or(backoff + backoff / 10);
          attempt.retry = window->AllowsRetry(bound);
        }
        // Stop before reading a potentially stalled error body.
        return !attempt.retry;
      }});

  cpr::Response completed;
  switch (request.method) {
    case HttpMethod::kGet:
      completed = session.Get();
      break;
    case HttpMethod::kHead:
      completed = session.Head();
      break;
    case HttpMethod::kPost:
      session.SetBody(cpr::Body{request.body});
      completed = session.Post();
      break;
    case HttpMethod::kDelete:
      completed = session.Delete();
      break;
    default:
      return NotSupported("Unsupported HTTP method");
  }

  // Keep the CPR handle local to this attempt. An intentional abort at the
  // final headers reports a write error that must not mask the HTTP status.
  response.status_code = completed.status_code;
  response.text = std::move(completed.text);
  response.header = cpr::util::parseHeader(response.raw_header, &response.status_line,
                                           &response.reason);
  if (!attempt.retry) response.error = std::move(completed.error);
  if (!final_headers_complete && response.error) {
    // XXX: libcurl can report a proxy's CONNECT rejection (e.g. 403) as RECV_ERROR
    // with origin status 0. Without the proxy status, a GET would attempt CONNECT
    // six times by default.
    long proxy_status = 0;  // NOLINT(google-runtime-int)
    curl_easy_getinfo(session.GetCurlHolder()->handle, CURLINFO_HTTP_CONNECTCODE,
                      &proxy_status);
    if (proxy_status != 0 && proxy_status / 100 != 2) {
      return attempt;
    }
    // A blocked resend is an empty reply to the first send. Route it through
    // the same retry and lifetime checks as a fresh connection that closed.
    if (guard.send_count > 1) response.error.code = cpr::ErrorCode::GOT_NOTHING;
    attempt.retry =
        detail::ShouldRetry(response, request.method, exec_count, max_retries,
                            /*final_headers_complete=*/false, window.has_value());
    // Match Java's lifetime check even though I/O retries have no actual wait.
    if (attempt.retry && window) attempt.retry = window->AllowsRetry(Backoff(exec_count));
  }
  return attempt;
}

/// \brief Append URL-encoded query parameters to a URL, sorted by key.
/// \param base_url must not already contain a query string. Callers pass query
///        parameters separately so authentication signs one unambiguous final URL.
Result<std::string> AppendQueryString(
    const std::string& base_url,
    const std::unordered_map<std::string, std::string>& params) {
  if (params.empty()) return base_url;
  if (base_url.find('?') != std::string::npos) {
    return InvalidArgument(
        "HttpClient base URL must not contain a query string when query parameters "
        "are passed separately: {}",
        base_url);
  }
  std::map<std::string, std::string> sorted(params.begin(), params.end());
  std::string url = base_url + "?";
  bool first = true;
  for (const auto& [k, v] : sorted) {
    if (!first) url += "&";
    ICEBERG_ASSIGN_OR_RAISE(auto ek, EncodeString(k));
    ICEBERG_ASSIGN_OR_RAISE(auto ev, EncodeString(v));
    url += ek + "=" + ev;
    first = false;
  }
  return url;
}

Result<HttpRequest> AuthenticateRequest(auth::AuthSession& session, HttpMethod method,
                                        std::string url, HttpHeaders headers,
                                        std::string body = "") {
  return session.Authenticate({.method = method,
                               .url = std::move(url),
                               .headers = std::move(headers),
                               .body = std::move(body)});
}

/// \brief Checks if the HTTP status code indicates a successful response.
bool IsSuccessful(int32_t status_code) {
  return status_code == 200      // OK
         || status_code == 202   // Accepted
         || status_code == 204   // No Content
         || status_code == 304;  // Not Modified
}

/// \brief Builds a default ErrorResponse when the response body cannot be parsed.
ErrorResponse BuildDefaultErrorResponse(const cpr::Response& response) {
  return {
      .code = static_cast<uint32_t>(response.status_code),
      .type = std::string(kRestExceptionType),
      .message = !response.reason.empty() ? response.reason
                                          : GetStandardReasonPhrase(response.status_code),
  };
}

/// \brief Fails a response whose transfer failed, even after a success status.
Status CheckTransfer(const cpr::Response& response) {
  if (response.error.code == cpr::ErrorCode::OPERATION_TIMEDOUT) {
    return IOError("HTTP request timed out: {}", response.error.message);
  }
  if (response.error) {
    if (IsSuccessful(response.status_code)) {
      return IOError("HTTP request failed after status {}: {}", response.status_code,
                     response.error.message);
    }
    return IOError("HTTP request failed: {}", response.error.message);
  }
  return {};
}

/// \brief Handles failure responses by invoking the provided error handler.
///
/// A failed transfer is checked first, as its status code may be 0 or a success.
Status HandleFailureResponse(const cpr::Response& response,
                             const ErrorHandler& error_handler) {
  ICEBERG_RETURN_UNEXPECTED(CheckTransfer(response));
  if (IsSuccessful(response.status_code)) {
    return {};
  }
  auto parse_result = error_handler.ParseResponse(
      static_cast<uint32_t>(response.status_code), response.text);
  const ErrorResponse final_error =
      parse_result.value_or(BuildDefaultErrorResponse(response));
  return error_handler.Accept(final_error);
}

}  // namespace

Result<HttpResponse> HttpResponse::Impl::Make(cpr::Response response,
                                              const ErrorHandler& error_handler) {
  ICEBERG_RETURN_UNEXPECTED(HandleFailureResponse(response, error_handler));
  HttpResponse http_response;
  http_response.impl_ = std::make_unique<Impl>(std::move(response));
  return http_response;
}

// libcurl does not support using a connection cache from several threads at once
// (CURLSHOPT_SHARE(3)).
class HttpClient::ConnectionPools {
 public:
  template <typename Send>
  Result<HttpResponse> Run(const Send& send, const ErrorHandler& error_handler) {
    std::unique_ptr<cpr::ConnectionPool> pool = Acquire();
    Result<HttpResponse> response = [&]() -> Result<HttpResponse> {
      ICEBERG_ASSIGN_OR_RAISE(auto result, send(*pool));
      return HttpResponse::Impl::Make(std::move(result), error_handler);
    }();
    Release(std::move(pool));
    return response;
  }

 private:
  std::unique_ptr<cpr::ConnectionPool> Acquire() {
    {
      std::lock_guard lock(mutex_);
      if (!idle_.empty()) {
        auto pool = std::move(idle_.back());
        idle_.pop_back();
        return pool;
      }
    }
    return std::make_unique<cpr::ConnectionPool>();
  }

  void Release(std::unique_ptr<cpr::ConnectionPool> pool) {
    std::lock_guard lock(mutex_);
    idle_.push_back(std::move(pool));
  }

  std::mutex mutex_;
  // LIFO: the most recently released pool is the likeliest to have a live connection.
  std::vector<std::unique_ptr<cpr::ConnectionPool>> idle_;
};

std::shared_ptr<HttpClient> HttpClient::Make(
    std::unordered_map<std::string, std::string> default_headers,
    HttpClientOptions options, std::optional<std::string> base_uri) {
  auto client = std::make_shared<HttpClient>(std::move(default_headers));
  client->options_ = std::move(options);
  client->base_uri_ = std::move(base_uri);
  return client;
}

HttpClient::HttpClient(std::unordered_map<std::string, std::string> default_headers,
                       std::chrono::milliseconds connection_timeout,
                       std::chrono::milliseconds socket_timeout,
                       std::optional<std::string> base_uri)
    : base_uri_(std::move(base_uri)),
      options_{.connection_timeout_ms = connection_timeout.count(),
               .socket_timeout_ms = socket_timeout.count()},
      default_headers_{default_headers.begin(), default_headers.end()},
      connection_pools_{std::make_unique<ConnectionPools>()} {
  // A key belongs to one mutation. Never reuse a default key across requests.
  default_headers_.erase(detail::kIdempotencyKey);
  // Set default Content-Type for all requests (including GET/HEAD/DELETE).
  // Many systems require that content type is set regardless, even on an empty body.
  default_headers_[kHeaderContentType] = kMimeTypeApplicationJson;
  default_headers_.try_emplace(kHeaderAccept, kMimeTypeApplicationJson);
}

HttpClient::~HttpClient() = default;

Result<std::string> HttpClient::RequestUri(const std::string& path) const {
  // Match Java HTTPRequest.check, then requestUri. URI syntax validation remains
  // the transport's responsibility rather than emulating java.net.URI.
  ICEBERG_PRECHECK(!path.starts_with('/'), "Request paths must not start with '/'");
  const bool has_absolute_path =
      path.starts_with("https://") || path.starts_with("http://");
  ICEBERG_PRECHECK(base_uri_.has_value() || has_absolute_path,
                   "Relative request path requires a base URI");
  std::string full_path;
  if (has_absolute_path) {
    full_path = path;
  } else {
    auto base_uri = TrimTrailingSlash(*base_uri_);
    full_path = std::string(TrimTrailingSlash(std::string(base_uri) + "/" + path));
  }
  return full_path;
}

Result<HttpResponse> HttpClient::Execute(HttpMethod method, const std::string& url,
                                         HttpHeaders headers, std::string body,
                                         const ErrorHandler& error_handler,
                                         auth::AuthSession& session, int max_retries) {
  headers.try_emplace(kHeaderUserAgent,
                      options_.user_agent ? *options_.user_agent : kUserAgent);
  // Only a per-operation key can enable replay. A shared authentication session
  // or a different service cannot claim the catalog's idempotency support.
  std::optional<std::string> key;
  if (auto it = headers.find(detail::kIdempotencyKey); it != headers.end()) {
    key = it->second;
  }
  ICEBERG_ASSIGN_OR_RAISE(
      auto request,
      AuthenticateRequest(session, method, url, std::move(headers), std::move(body)));
  std::optional<detail::KeyWindow> window;
  if (max_retries > 0 && method == HttpMethod::kPost) {
    const auto it = request.headers.find(detail::kIdempotencyKey);
    const auto lifetime = options_.idempotency_key_lifetime;
    if (key && it != request.headers.end() && it->second == *key &&
        detail::IsValidIdempotencyKey(*key) && lifetime &&
        *lifetime > std::chrono::milliseconds::zero() && request.method == method &&
        request.url == url && InCatalogScope(url, base_uri_)) {
      window.emplace(std::chrono::steady_clock::now(), *lifetime);
    } else if (key || it != request.headers.end()) {
      // Even a 429 must not replay a key with an unknown lifetime.
      max_retries = 0;
    }
  }
  return connection_pools_->Run(
      [&](const cpr::ConnectionPool& pool) -> Result<cpr::Response> {
        for (int64_t exec_count = 1;; ++exec_count) {
          ICEBERG_ASSIGN_OR_RAISE(
              auto attempt,
              SendOnce(pool, request, options_, exec_count, max_retries, window));
          if (!attempt.retry) return std::move(attempt.response);
          const auto delay = detail::RetryInterval(attempt.response, exec_count);
          // Response cleanup may consume the remaining window. Recheck after
          // sleeping as well, since the scheduler can wake this thread late.
          if (window && !window->AllowsRetry(delay)) return std::move(attempt.response);
          if (delay > std::chrono::milliseconds::zero()) {
            std::this_thread::sleep_for(delay);
          }
          if (window && !window->AllowsRetry()) return std::move(attempt.response);
        }
      },
      error_handler);
}

Result<HttpResponse> HttpClient::Get(
    const std::string& path, const std::unordered_map<std::string, std::string>& params,
    const std::unordered_map<std::string, std::string>& headers,
    const ErrorHandler& error_handler, auth::AuthSession& session) {
  ICEBERG_ASSIGN_OR_RAISE(auto request_uri, RequestUri(path));
  ICEBERG_ASSIGN_OR_RAISE(auto url, AppendQueryString(request_uri, params));
  return Execute(HttpMethod::kGet, url, MergeHeaders(default_headers_, headers), "",
                 error_handler, session, options_.max_retries);
}

Result<HttpResponse> HttpClient::Post(
    const std::string& path, const std::string& body,
    const std::unordered_map<std::string, std::string>& headers,
    const ErrorHandler& error_handler, auth::AuthSession& session) {
  ICEBERG_ASSIGN_OR_RAISE(auto request_uri, RequestUri(path));
  return Execute(HttpMethod::kPost, request_uri, MergeHeaders(default_headers_, headers),
                 body, error_handler, session, options_.max_retries);
}

Result<HttpResponse> HttpClient::PostForm(
    const std::string& path,
    const std::unordered_map<std::string, std::string>& form_data,
    const std::unordered_map<std::string, std::string>& headers,
    const ErrorHandler& error_handler, auth::AuthSession& session) {
  ICEBERG_ASSIGN_OR_RAISE(auto request_uri, RequestUri(path));
  std::unordered_map<std::string, std::string> form_headers(headers);
  form_headers.insert_or_assign(kHeaderContentType, kMimeTypeFormUrlEncoded);
  std::string encoded_body;
  for (const auto& [key, value] : form_data) {
    if (!encoded_body.empty()) {
      encoded_body += '&';
    }
    encoded_body += UrlEncoder::EncodeFormComponent(key);
    encoded_body += '=';
    encoded_body += UrlEncoder::EncodeFormComponent(value);
  }
  // OAuth refresh already retries, with its own close and expiration checks.
  return Execute(HttpMethod::kPost, request_uri,
                 MergeHeaders(default_headers_, form_headers), std::move(encoded_body),
                 error_handler, session, /*max_retries=*/0);
}

Result<HttpResponse> HttpClient::Head(
    const std::string& path, const std::unordered_map<std::string, std::string>& headers,
    const ErrorHandler& error_handler, auth::AuthSession& session) {
  ICEBERG_ASSIGN_OR_RAISE(auto request_uri, RequestUri(path));
  return Execute(HttpMethod::kHead, request_uri, MergeHeaders(default_headers_, headers),
                 "", error_handler, session, options_.max_retries);
}

Result<HttpResponse> HttpClient::Delete(
    const std::string& path, const std::unordered_map<std::string, std::string>& params,
    const std::unordered_map<std::string, std::string>& headers,
    const ErrorHandler& error_handler, auth::AuthSession& session) {
  ICEBERG_ASSIGN_OR_RAISE(auto request_uri, RequestUri(path));
  ICEBERG_ASSIGN_OR_RAISE(auto url, AppendQueryString(request_uri, params));
  // Retrying a successful drop could delete a new table or namespace with the same name.
  return Execute(HttpMethod::kDelete, url, MergeHeaders(default_headers_, headers), "",
                 error_handler, session, /*max_retries=*/0);
}

}  // namespace iceberg::rest
