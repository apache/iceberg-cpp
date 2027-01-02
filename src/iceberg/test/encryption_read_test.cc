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

/// Reading tables encrypted by Java.

#include <cstddef>
#include <filesystem>
#include <map>
#include <memory>
#include <string>

#include <gtest/gtest.h>

#include "iceberg/avro/avro_register.h"
#include "iceberg/data_table_scan.h"
#include "iceberg/encryption/encryption_register.h"
#include "iceberg/encryption/standard_key_metadata.h"
#include "iceberg/manifest/manifest_entry.h"
#include "iceberg/manifest/manifest_filter_manager.h"
#include "iceberg/manifest/manifest_list.h"
#include "iceberg/manifest/manifest_reader.h"
#include "iceberg/snapshot.h"
#include "iceberg/table.h"
#include "iceberg/table_identifier.h"
#include "iceberg/test/encryption_fixture.h"
#include "iceberg/test/matchers.h"

namespace iceberg {

class EncryptionReadTest : public ::testing::Test {
 protected:
  static void SetUpTestSuite() {
    avro::RegisterAll();
    encryption::RegisterAll();
  }

  void SetUp() override {
    ICEBERG_UNWRAP_OR_FAIL(fixture_, JavaEncryptedTableFixture::Load());
    ICEBERG_UNWRAP_OR_FAIL(current_, fixture_.metadata->Snapshot());
  }

  JavaEncryptedTableFixture fixture_;
  std::shared_ptr<Snapshot> current_;
};

TEST_F(EncryptionReadTest, ReadsManifestLists) {
  ASSERT_EQ(fixture_.metadata->snapshots.size(), 4);

  for (const auto& snapshot : fixture_.metadata->snapshots) {
    SCOPED_TRACE(snapshot->manifest_list);
    ICEBERG_UNWRAP_OR_FAIL(auto reader, ManifestListReader::Make(*snapshot, fixture_.io));
    ICEBERG_UNWRAP_OR_FAIL(auto manifests, reader->Files());
    // Each commit in this fixture adds one manifest and retains the previous ones.
    EXPECT_EQ(manifests.size(), snapshot->sequence_number);
    for (const auto& manifest : manifests) {
      // Manifests are encrypted: their key metadata includes the stored length, which
      // is also the recorded manifest length.
      ICEBERG_UNWRAP_OR_FAIL(auto key_metadata,
                             StandardKeyMetadata::Parse(manifest.key_metadata));
      auto name = std::filesystem::path(manifest.manifest_path).filename().string();
      auto stored = static_cast<int64_t>(std::filesystem::file_size(
          GetResourcePath("encryption/table/metadata/" + name)));
      ICEBERG_UNWRAP_OR_FAIL(auto file_length, key_metadata.file_length());
      EXPECT_EQ(file_length, stored);
      EXPECT_EQ(manifest.manifest_length, stored);
    }
  }

  // The latest snapshot sees all four manifests (3 data, 1 delete)
  SnapshotReader reader(current_.get());
  ICEBERG_UNWRAP_OR_FAIL(auto data_manifests, reader.DataManifests(fixture_.io));
  ICEBERG_UNWRAP_OR_FAIL(auto delete_manifests, reader.DeleteManifests(fixture_.io));
  EXPECT_EQ(data_manifests.size(), 3);
  EXPECT_EQ(delete_manifests.size(), 1);
}

TEST_F(EncryptionReadTest, FiltersEncryptedManifestList) {
  ICEBERG_UNWRAP_OR_FAIL(
      auto manager, ManifestFilterManager::Make(ManifestContent::kData, fixture_.io));
  // No delete conditions, so filtering only needs to open the manifest list.
  ICEBERG_UNWRAP_OR_FAIL(auto manifests,
                         manager->FilterManifests(*fixture_.metadata, current_, {}));
  EXPECT_EQ(manifests.size(), 3);
}

TEST_F(EncryptionReadTest, PropagatesMissingManifestListKey) {
  current_->key_id = "missing-key";
  EXPECT_THAT(
      ManifestListReader::Make(*current_, fixture_.io),
      testing::AllOf(IsError(ErrorKind::kInvalid), HasErrorMessage("missing-key")));
}

TEST_F(EncryptionReadTest, ManifestListNeedsEncryption) {
  // Without the encryption manager the manifest list cannot be read
  EXPECT_THAT(ManifestListReader::Make(*current_, fixture_.plain_io),
              IsError(ErrorKind::kNotSupported));
  // Reading the AGS1 bytes as Avro fails cleanly
  EXPECT_THAT(ManifestListReader::Make(current_->manifest_list, fixture_.plain_io),
              IsError(ErrorKind::kInvalid));
}

TEST_F(EncryptionReadTest, ReadsManifests) {
  ICEBERG_UNWRAP_OR_FAIL(auto schema, fixture_.metadata->Schema());
  SnapshotReader snapshot_reader(current_.get());
  ICEBERG_UNWRAP_OR_FAIL(auto manifests, snapshot_reader.Manifests(fixture_.io));

  std::map<std::string, std::shared_ptr<DataFile>> files;
  for (const auto& manifest : manifests) {
    SCOPED_TRACE(manifest.manifest_path);
    ICEBERG_UNWRAP_OR_FAIL(
        auto spec, fixture_.metadata->PartitionSpecById(manifest.partition_spec_id));
    ICEBERG_UNWRAP_OR_FAIL(auto reader,
                           ManifestReader::Make(manifest, fixture_.io, schema, spec));
    ICEBERG_UNWRAP_OR_FAIL(auto entries, reader->Entries());
    for (const auto& entry : entries) {
      files[std::filesystem::path(entry.data_file->file_path).filename().string()] =
          entry.data_file;
    }
  }
  ASSERT_EQ(files.size(), 4);

  // Every content file carries its own key metadata, including the stored length.
  for (const auto& [name, file] : files) {
    SCOPED_TRACE(name);
    ICEBERG_UNWRAP_OR_FAIL(auto key_metadata,
                           StandardKeyMetadata::Parse(file->key_metadata));
    ICEBERG_UNWRAP_OR_FAIL(auto file_length, key_metadata.file_length());
    EXPECT_EQ(file_length, file->file_size_in_bytes);
  }
  ASSERT_TRUE(files.contains("data-2.avro"));
  EXPECT_EQ(files.at("data-2.avro")->file_format, FileFormatType::kAvro);
}

TEST_F(EncryptionReadTest, ManifestNeedsEncryption) {
  ICEBERG_UNWRAP_OR_FAIL(auto schema, fixture_.metadata->Schema());
  SnapshotReader snapshot_reader(current_.get());
  ICEBERG_UNWRAP_OR_FAIL(auto manifests, snapshot_reader.Manifests(fixture_.io));
  ASSERT_FALSE(manifests.empty());
  auto manifest = manifests.front();
  ICEBERG_UNWRAP_OR_FAIL(
      auto spec, fixture_.metadata->PartitionSpecById(manifest.partition_spec_id));

  // Without the encryption manager the manifest cannot be read
  EXPECT_THAT(ManifestReader::Make(manifest, fixture_.plain_io, schema, spec),
              IsError(ErrorKind::kNotSupported));

  // Without its key metadata the AGS1 bytes are read as Avro, which fails cleanly
  manifest.key_metadata.clear();
  ICEBERG_UNWRAP_OR_FAIL(auto reader,
                         ManifestReader::Make(manifest, fixture_.io, schema, spec));
  EXPECT_THAT(reader->Entries(), IsError(ErrorKind::kInvalid));
}

TEST_F(EncryptionReadTest, PlansScans) {
  ICEBERG_UNWRAP_OR_FAIL(
      auto table,
      StaticTable::Make(TableIdentifier{.name = "t"}, fixture_.metadata,
                        "encryption/table/metadata/v5.metadata.json", fixture_.io));

  // Each of the first three commits appends one data file, the last one adds a
  // deletion vector.
  for (const auto& snapshot : fixture_.metadata->snapshots) {
    SCOPED_TRACE(snapshot->sequence_number);
    ICEBERG_UNWRAP_OR_FAIL(auto builder, table->NewScan());
    builder->UseSnapshot(snapshot->snapshot_id);
    ICEBERG_UNWRAP_OR_FAIL(auto scan, builder->Build());
    ICEBERG_UNWRAP_OR_FAIL(auto tasks, scan->PlanFiles());
    const bool has_deletes = snapshot->sequence_number == 4;
    EXPECT_EQ(tasks.size(), has_deletes ? 3 : snapshot->sequence_number);
    size_t deletes = 0;
    for (const auto& task : tasks) {
      deletes += task->delete_files().size();
    }
    EXPECT_EQ(deletes, has_deletes ? 1 : 0);
  }
}

}  // namespace iceberg
