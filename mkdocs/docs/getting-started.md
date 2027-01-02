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

# Getting Started

## Requirements

**Required:**

- C++23 compliant compiler (GCC 14+, Clang 18+, MSVC Build Tools 14.44+ (Visual Studio 2022 17.14+))
- CMake 3.25+
- [Ninja](https://ninja-build.org/) (recommended build backend)

## Quick Start

```bash
git clone https://github.com/apache/iceberg-cpp.git
cd iceberg-cpp
cmake -S . -B build -G Ninja
cmake --build build
ctest --test-dir build --output-on-failure
```

## Build with CMake

When embedding iceberg-cpp via `add_subdirectory()` or `FetchContent` with a
single-config generator, explicitly set `CMAKE_BUILD_TYPE` in the parent project
(e.g. `-DCMAKE_BUILD_TYPE=Release`). Otherwise, inconsistent build types across
the project and its dependencies may cause linking failures.

### Core Libraries

```bash
cmake -S . -B build -G Ninja -DCMAKE_INSTALL_PREFIX=/path/to/install -DICEBERG_BUILD_STATIC=ON -DICEBERG_BUILD_SHARED=ON
cmake --build build
ctest --test-dir build --output-on-failure
cmake --install build
```

### Bundle Library (with vendored dependencies)

To build Arrow from source even when it is already installed, set
`FETCHCONTENT_TRY_FIND_PACKAGE_MODE=NEVER` to skip FetchContent's installed-package lookup.

```bash
cmake -S . -B build -G Ninja -DCMAKE_INSTALL_PREFIX=/path/to/install -DICEBERG_BUILD_BUNDLE=ON -DFETCHCONTENT_TRY_FIND_PACKAGE_MODE=NEVER
cmake --build build
cmake --install build
```

### Bundle Library (with provided Apache Arrow)

Provided Arrow and Parquet packages must meet the minimum version set by
`ICEBERG_ARROW_BUILD_VERSION`.

```bash
cmake -S . -B build -G Ninja -DCMAKE_INSTALL_PREFIX=/path/to/install -DCMAKE_PREFIX_PATH=/path/to/arrow -DICEBERG_BUILD_BUNDLE=ON
cmake --build build
cmake --install build
```

### CMake Build Options

| Option | Default | Description |
|--------|---------|-------------|
| `ICEBERG_BUILD_STATIC` | `ON` | Build static library |
| `ICEBERG_BUILD_SHARED` | `OFF` | Build shared library |
| `ICEBERG_BUILD_TESTS` | `ON` | Build tests |
| `ICEBERG_BUILD_BUNDLE` | `ON` | Build the battery-included library |
| `ICEBERG_BUILD_REST` | `ON` | Build REST catalog client |
| `ICEBERG_BUILD_REST_INTEGRATION_TESTS` | `OFF` | Build REST catalog integration tests |
| `ICEBERG_BUILD_VERIFICATION_TESTS` | `OFF` | Build conformance tests over the apache/iceberg-verification fixtures |
| `ICEBERG_BUILD_HIVE` | `OFF` | Build Hive (HMS) catalog client |
| `ICEBERG_BUILD_SQL_CATALOG` | `OFF` | Build SQL catalog client |
| `ICEBERG_SQL_SQLITE` | `OFF` | Build the SQLite connector for the SQL catalog |
| `ICEBERG_SQL_POSTGRESQL` | `OFF` | Build the PostgreSQL connector for the SQL catalog |
| `ICEBERG_SQL_MYSQL` | `OFF` | Build the MySQL connector for the SQL catalog |
| `ICEBERG_BUILD_KMS` | `OFF` | Build the AWS KMS client (`iceberg_kms`) with a system AWS SDK 1.11.179 or later and its `kms` component |
| `ICEBERG_ENABLE_ASAN` | `OFF` | Enable Address Sanitizer |
| `ICEBERG_ENABLE_UBSAN` | `OFF` | Enable Undefined Behavior Sanitizer |

## Running Tests

Run all tests:

```bash
ctest --test-dir build --output-on-failure
```

Run a specific test suite:

```bash
ctest --test-dir build -R schema_test --output-on-failure
```

## Build Examples

After installing the core libraries:

```bash
cd example
cmake -S . -B build -G Ninja -DCMAKE_PREFIX_PATH=/path/to/install
cmake --build build
```

If using provided Apache Arrow, include both paths:

```bash
cmake -S . -B build -G Ninja -DCMAKE_PREFIX_PATH="/path/to/install;/path/to/arrow"
```

The examples default to C++23.

### Using the Library from C++20

To use iceberg-cpp from a C++20 application, build the library with
`ICEBERG_CXX20_COMPAT=ON`. The library itself still requires C++23. Run these
commands from the repository root:

```bash
cmake -S . -B build-compat -G Ninja -DICEBERG_CXX20_COMPAT=ON -DCMAKE_INSTALL_PREFIX=/path/to/compat-install
cmake --build build-compat
cmake --install build-compat
```

Then build the example against that installation:

```bash
cmake -S example -B example/build -G Ninja -DCMAKE_PREFIX_PATH=/path/to/compat-install -DICEBERG_EXAMPLE_CXX_STANDARD=20
cmake --build example/build
```

Your toolchain must support C++20 library features such as `std::format`.
In this mode, base setters return base-class references, so call derived-specific
methods separately instead of chaining them. Use matching headers and libraries;
do not mix the default and compatibility packages in one program.

See [Contributing](contributing.md#public-header-compatibility) for implementation
and testing details.

## Customizing Dependency URLs

If you experience network issues when downloading dependencies, you can override the download URLs using environment variables:

| Variable | Dependency |
|----------|------------|
| `ICEBERG_ARROW_URL` | Apache Arrow tarball |
| `ICEBERG_AVRO_URL` | Apache Avro tarball |
| `ICEBERG_AVRO_GIT_URL` | Apache Avro git repository |
| `ICEBERG_NANOARROW_URL` | Nanoarrow tarball |
| `ICEBERG_CROARING_URL` | CRoaring tarball |
| `ICEBERG_UTF8PROC_URL` | utf8proc tarball |
| `ICEBERG_NLOHMANN_JSON_URL` | nlohmann-json tarball |
| `ICEBERG_ZSTD_URL` | zstd tarball |
| `ICEBERG_DATASKETCHES_URL` | Apache DataSketches C++ source zip |
| `ICEBERG_CPR_URL` | cpr tarball |

Example:

```bash
export ICEBERG_ARROW_URL="https://your-mirror.com/apache-arrow-22.0.0.tar.gz"
cmake -S . -B build -G Ninja
```
