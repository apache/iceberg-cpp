<!--
  ~ Licensed to the Apache Software Foundation (ASF) under one
  ~ or more contributor license agreements.  See the NOTICE file
  ~ distributed with this work for additional information
  ~ regarding copyright ownership.  The ASF licenses this file
  ~ to you under the Apache License, Version 2.0 (the
  ~ "License"); you may not use this file except in compliance
  ~ with the License.  You may obtain a copy of the License at
  ~
  ~   http://www.apache.org/licenses/LICENSE-2.0
  ~
  ~ Unless required by applicable law or agreed to in writing,
  ~ software distributed under the License is distributed on an
  ~ "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  ~ KIND, either express or implied.  See the License for the
  ~ specific language governing permissions and limitations
  ~ under the License.
-->

# REST Catalog

With `ICEBERG_BUILD_REST=ON` (the default), use `RestCatalog` to connect to an
Iceberg REST server. Call `AsCatalog()` to use the standard `Catalog` API for
namespace and table operations, or `WithContext()` to use a specific session.

This example loads `sales.orders` from a local server that requires no authentication.

```cpp
#include "iceberg/catalog/rest/rest_catalog.h"
#include "iceberg/util/macros.h"

iceberg::Result<std::shared_ptr<iceberg::Table>> LoadOrders() {
  auto config = iceberg::rest::RestCatalogProperties::FromMap(
      {{"uri", "http://localhost:8181"}, {"warehouse", "demo"}});
  ICEBERG_ASSIGN_OR_RAISE(auto root, iceberg::rest::RestCatalog::Make(config));
  ICEBERG_ASSIGN_OR_RAISE(auto catalog, root->AsCatalog());
  return catalog->LoadTable({.ns = {{"sales"}}, .name = "orders"});
}
```

## HTTP client settings

The REST catalog uses client settings for configuration discovery. It then merges
the server's defaults and overrides with the client settings for subsequent requests.

| Property | Default | Behavior |
| --- | --- | --- |
| `rest.client.connection-timeout-ms` | 0 | Time allowed to establish a connection. Zero uses the libcurl default. |
| `rest.client.socket-timeout-ms` | 0 | Total time per HTTP attempt. Zero disables the limit. |
| `rest.client.max-retries` | 5 | Maximum retries after the initial attempt. Must be positive. |
| `rest.client.user-agent` | `iceberg-cpp/<version>` | Used unless the request already has a `User-Agent` header. |

Both timeouts are in milliseconds. Negative values are treated as zero.
The total timeout includes connection setup, upload and download, even if data
keeps arriving. Each retry starts a new timeout. Time spent waiting between
attempts is separate.

## Retry policy

The client authenticates once and reuses the same request for each retry.

- GET and HEAD retry HTTP 408, 429, 500, 502, 503 and 504.
- The client does not retry DELETE. A table or namespace may have been
  recreated under the same name after the first request succeeded.
- A POST retries only HTTP 429. A 503 with `Retry-After` can leave the outcome
  of a commit unknown, so the client passes that response to the error handler.
- Form POSTs run once. OAuth token refresh handles its own retries.

The client decides whether to retry when the final response headers arrive.
It honors a positive `Retry-After` in seconds or a future HTTP date. Otherwise,
the wait starts at one second and doubles up to 64 seconds, with up to 10%
additional jitter. Waiting is synchronous and can exceed the per-attempt timeout.

GET and HEAD also retry recoverable connection resets, empty replies
and HTTP/2 stream failures before the final headers are complete. These retries
have no delay. The client propagates DNS, connection setup, TLS and timeout
errors, as well as failures while reading the final response body.

By default, REST metrics reporting is synchronous. If the metrics endpoint
returns HTTP 429, retries can delay the return of `Commit()` even after the
commit succeeds. Pass an asynchronous `metrics_executor` to `RestCatalog::Make`
to run the initial metrics POST, backoff waits and retries in one background task.

For temporary storage credentials, see [FileIO](file-io.md#storage-credentials).
