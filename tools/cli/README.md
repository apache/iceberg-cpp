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

# iceberg-cli

`iceberg-cli` is a read-only tool for browsing Iceberg REST catalogs,
inspecting table metadata, and previewing rows.

## Quick start

Save the following as `~/.config/iceberg/config.json`, replacing
`http://localhost:8181` with your REST catalog URL.

```json
{
  "catalogs": {
    "local": {
      "uri": "http://localhost:8181"
    }
  }
}
```

List the namespaces in the catalog, then the tables in a namespace.
This example previews three rows from `reference.countries`.

```console
$ iceberg-cli ls
reference
$ iceberg-cli ls reference
reference.countries
$ iceberg-cli scan reference.countries --select name,country_code,capital_city --limit 3
name | country_code | capital_city
Andorra | AD | Andorra la Vella
United Arab Emirates | AE | Abu Dhabi
Afghanistan | AF | Kabul
```

Use `iceberg-cli ls reference --namespaces` to list child namespaces.
Table names can include multiple levels, such as `reference.eu.countries`.

By default, `scan` reads up to 20 rows from the current snapshot. Use
`--select` to list top-level columns in the order you want them displayed.

### Row and byte limits

`--limit` controls how many rows the CLI prints. Even `--limit 1` can
require reading a large file. A separate limit of 512 MiB applies to the
estimated size of data and delete files, excluding metadata. To raise
that limit to 1 GiB, pass the number of bytes to `--max-bytes`.

```sh
iceberg-cli scan reference.countries --limit 1 --max-bytes 1073741824
```

If the scan exceeds the byte limit, it exits with an error. Any rows
already printed remain in the output.

## Inspect a table

| Command | Output |
| --- | --- |
| `iceberg-cli describe reference.countries` | Location, partitioning, sort order, and current snapshot ID |
| `iceberg-cli schema reference.countries` | Column names, field IDs, types, and whether each column is required |
| `iceberg-cli properties reference.countries` | Table properties |
| `iceberg-cli metadata reference.countries` | Table metadata as JSON |

### Metadata tables

`snapshots` shows which operation created each snapshot. `history` shows
when each snapshot became current. After a rollback, a snapshot can appear
once in `snapshots` and twice in `history`.

```sh
iceberg-cli inspect reference.countries snapshots --select snapshot_id,operation
iceberg-cli inspect reference.countries history --select made_current_at,snapshot_id
```

`refs` lists branches and tags. `manifests` lists the manifest files for
the current snapshot.

```sh
iceberg-cli inspect reference.countries refs
iceberg-cli inspect reference.countries manifests --limit 5
```

`inspect` returns all rows by default. On `snapshots`, `--limit 5` returns
the first five rows, which may not be the five most recent snapshots.

## Choose a catalog

List the configured catalogs or check the settings for one of them
without connecting to the server.

```sh
iceberg-cli catalog list
iceberg-cli catalog show local
```

The CLI uses `~/.config/iceberg/config.json` unless you pass `--config`.
If the file lists only one catalog, no name is needed. Otherwise, set
`default-catalog` in the file or choose a catalog with `--catalog`.

```sh
iceberg-cli --config ./config.json --catalog local ls
```

`catalog show` prints the contents of the selected entry, including secrets.
To keep a token out of the file, set it in the environment and use
`${ICEBERG_TOKEN}` in the configuration. `catalog show` prints the variable
name. The CLI reads its value only when connecting to that catalog.

## S3 and S3-compatible storage

Listing tables requires only catalog access. If `ls` succeeds but `scan`
returns an S3 access error, check that the credentials used for storage
allow reads from the bucket.

- To request temporary credentials from the catalog, set
  `header.X-Iceberg-Access-Delegation` to `vended-credentials`.
- If neither the catalog nor the configuration provides credentials, the CLI
  uses the default AWS credentials. Set `AWS_PROFILE` to choose a profile.
- To specify keys directly, set `s3.access-key-id` and `s3.secret-access-key`.
  Temporary credentials also require `s3.session-token`.

For S3-compatible storage, `uri` points to the REST catalog and `s3.endpoint`
points to the object store. Set `s3.path-style-access` to `true` if the
service expects the bucket name in the URL path.

```json
{
  "default-catalog": "prod",
  "catalogs": {
    "prod": {
      "uri": "https://catalog.example.com",
      "warehouse": "production",
      "rest.auth.type": "oauth2",
      "token": "${ICEBERG_TOKEN}",
      "header.X-Iceberg-Access-Delegation": "vended-credentials",
      "client.region": "us-west-2"
    },
    "local": {
      "uri": "http://localhost:8181",
      "warehouse": "s3://warehouse/",
      "s3.endpoint": "http://localhost:9000",
      "s3.path-style-access": true,
      "client.region": "us-east-1",
      "s3.access-key-id": "${MINIO_ACCESS_KEY}",
      "s3.secret-access-key": "${MINIO_SECRET_KEY}"
    }
  }
}
```

See [S3 configuration](../../mkdocs/docs/file-io.md#configure-s3) for additional settings.

## Build from source

Run these commands from the repository root to build with S3 support.

```sh
cmake -S . -B build -DICEBERG_BUILD_CLI=ON -DICEBERG_S3=ON
cmake --build build --target iceberg-cli
build/tools/cli/iceberg-cli --help
```

If the REST catalog requires AWS SigV4 authentication, add
`-DICEBERG_SIGV4=ON` to the first command. See
[Build with CMake](../../README.md#build-with-cmake) for other build options.
