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

# Table Encryption

iceberg-cpp implements the table encryption scheme of the Java implementation
(`StandardEncryptionManager`), so tables encrypted by Java can be read by C++ and the
other way around.

Encryption protects data, delete, manifest and manifest list files:

- Parquet data and delete files use Parquet modular encryption with an encrypted
  footer (`PARE` magic).
- Manifests, manifest lists, Avro data and delete files and Puffin deletion vectors
  are [AES GCM Stream](https://iceberg.apache.org/gcm-stream-spec/) files (`AGS1`
  magic).
- `metadata.json` is not encrypted.

Each file has its own data key. Its key metadata (the data key, an AAD prefix and, for
AES GCM streams, the stored length) is kept with the reference to the file: in the
manifest entry for data and delete files, and in the manifest list for manifests. The
key metadata of a manifest list is encrypted by a key encryption key and stored in the
table's `encryption-keys`; the snapshot's `key-id` names it. Key encryption keys are
wrapped by the table master key, which never leaves the KMS.

## Build

Encryption is part of the bundle library and is enabled by the `ICEBERG_ENCRYPTION`
CMake option. It requires OpenSSL and builds the vendored Arrow with Parquet
encryption. If the static registration of the bundle library is not linked in, call
`iceberg::encryption::RegisterAll()` (from `iceberg/encryption/encryption_register.h`)
before creating catalogs.

## Configuration

The property names are those of Java.

| Level | Property | Description |
|---|---|---|
| Catalog | `encryption.kms-type` | Built-in KMS client, `aws` |
| Catalog | `encryption.kms-impl` | Name of a KMS client registered with `KmsRegistry::Register` |
| Table | `encryption.key-id` | ID of the table master key in the KMS; enables encryption |
| Table | `encryption.data-key-length` | Length of data keys in bytes: 16 (default), 24 or 32 |

Encryption requires table format version 3. The table key ID cannot be changed or
removed once set.

Tables loaded from a catalog with a KMS client get an `EncryptingFileIO`, which scans,
writers and commits use to decrypt and encrypt files. A catalog without a KMS client
can load an encrypted table, but reading its files or committing to it fails.

## KMS clients

The AWS KMS client is in the optional `iceberg_kms` library; see
[Library Design](library.md#iceberg_kms). For other key management services, implement
`iceberg::KeyManagementClient` and register it by name:

```cpp
class MyKms : public iceberg::KeyManagementClient {
 public:
  // Wrap and unwrap keys with master keys kept in your KMS.
  iceberg::Result<std::vector<uint8_t>> WrapKey(
      std::span<const uint8_t> key, std::string_view wrapping_key_id) override;
  iceberg::Result<std::vector<uint8_t>> UnwrapKey(
      std::span<const uint8_t> wrapped_key, std::string_view wrapping_key_id) override;
};

iceberg::KmsRegistry::Register("my-kms", [] { return std::make_unique<MyKms>(); });

// Catalogs create the client from their properties.
auto catalog = iceberg::InMemoryCatalog::Make(
    "catalog", file_io, warehouse, {{"encryption.kms-impl", "my-kms"}});
```

`Initialize()` receives the catalog properties. `InMemoryKms` keeps master keys in
memory and is meant for tests only.

## Security

- The table key ID must come from a trusted source. The in-memory and SQL catalogs
  keep the committed metadata location themselves and trust the key ID in that
  metadata.
- The REST catalog creates its KMS client from the client-side catalog properties
  only, never from configuration returned by the server.

## Not supported yet

Like the Java implementation, iceberg-cpp does not support column-level encryption,
encrypted table and partition statistics files, removing unused keys when snapshots
expire, or re-wrapping keys with a new master key.
