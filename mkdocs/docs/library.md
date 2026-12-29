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

# Library Design

Iceberg C++ splits its code into a few libraries so applications can link only
what they need.

## Library boundaries

### `iceberg`

The core library contains schemas, table metadata, manifests, snapshots, table
updates, catalog interfaces, Puffin files, etc. It also owns the Arrow C Data
interface and the nanoarrow-based utilities used by core metadata and data
processing code. These utilities do not depend on the Arrow C++ library.

### `iceberg_data`

This library handles data-plane processing, including delete filtering, data
writers, and scan task readers. Concrete Avro and Parquet readers and writers
are supplied by the `iceberg_bundle` library.

### `iceberg_bundle`

This library combines `iceberg_data` with the Arrow C++, Avro, Parquet, and
Arrow filesystem integrations. It gives applications one link-time dependency.

### `iceberg_rest`, `iceberg_hive`, `iceberg_sql_catalog`

These optional catalog libraries cover REST, Hive Metastore, and SQL databases.
Each depends on `iceberg` and its own client libraries, not on `iceberg_data` or
`iceberg_bundle`.

## Source and header ownership

Production files are kept in the directory for the library that builds them:

- Core files stay in the `iceberg` root or core subdirectories such as
  `deletes/`, `puffin/`, `manifest/`, and `update/`.
- Files under `data/` are built into `iceberg_data`.
- Files under `arrow/`, `avro/`, and `parquet/` are built into
  `iceberg_bundle`.
- Optional catalog implementations stay under `catalog/rest/`, `catalog/hive/`,
  and `catalog/sql/` and are built into their corresponding catalog libraries.

The Arrow C Data files in the `iceberg` root are core infrastructure and are
separate from the Arrow C++ integration under `arrow/`.

Public headers are installed with their existing `iceberg/...` include paths.
Headers whose names contain `internal` are not installed.

## Runtime registration

The core library defines registries for optional file readers, writers, and
filesystem implementations. Integrations register their implementations as
follows:

- Arrow local and S3 `FileIO` implementations are registered when the Arrow
  integration is loaded. `iceberg::arrow::RegisterAll()` additionally registers
  Arrow-based batch projection.
- Avro readers, writers, and logical types are registered by
  `iceberg::avro::RegisterAll()`.
- Parquet readers and writers are registered by
  `iceberg::parquet::RegisterAll()`.

## Rolling data files

Use `DataWriter::Make` to write one file at a specified path. To split a
partition across files, use `RollingFileWriter::MakeDataWriter`. The rolling
writer ignores `DataWriterOptions::path` and uses the location provider to
generate a path for each file. Empty input produces no files. If `schema`
or `io` is missing, `Write` returns an error on the first non-empty batch.

Set `write.target-file-size-bytes` to a positive decimal integer. The default
is 512 MiB. Before writing each non-empty batch, the rolling writer checks
the current file length. If the length reaches or exceeds the target, the
writer starts a new file for that batch.
Each batch goes to a single file, so a large batch can push the file well
past the target. Parquet includes an estimate of the active row group in
the length. Compression and the file footer also affect the final size.

If `Write()` fails, still call `Close()`. Even if `Close()` returns an error,
`Metadata()` lists the files that were successfully finalized before the failure.
Use this partial result only for cleanup. Track any unfinished file separately.

This example shows the success path for one partition with a 256 MiB file size target.
Register the Parquet writer before calling it. Each call to `Write` consumes
the corresponding Arrow batch. After a successful close, `data_files` in
the returned result lists the files in write order with their final sizes
and split offsets. Commit those files to the table separately.

```cpp
#include <span>
#include <utility>
#include "iceberg/data/rolling_file_writer.h"
#include "iceberg/location_provider.h"
#include "iceberg/table.h"
#include "iceberg/table_properties.h"
#include "iceberg/util/macros.h"

iceberg::Result<iceberg::WriteResult> WritePartition(
    const iceberg::Table& table, iceberg::PartitionValues partition,
    std::span<ArrowArray> batches) {
  iceberg::DataWriterOptions options;
  ICEBERG_ASSIGN_OR_RAISE(options.schema, table.schema());
  ICEBERG_ASSIGN_OR_RAISE(options.spec, table.spec());
  options.partition = std::move(partition);
  options.io = table.io();
  options.properties = table.properties().configs();
  options.properties["write.target-file-size-bytes"] = "268435456";
  ICEBERG_ASSIGN_OR_RAISE(auto locations, table.location_provider());
  ICEBERG_ASSIGN_OR_RAISE(auto writer, iceberg::RollingFileWriter::MakeDataWriter(
                                          std::move(options), std::move(locations)));
  for (auto& batch : batches) {
    ICEBERG_RETURN_UNEXPECTED(writer->Write(&batch));
  }
  ICEBERG_RETURN_UNEXPECTED(writer->Close());
  return writer->Metadata();
}
```
