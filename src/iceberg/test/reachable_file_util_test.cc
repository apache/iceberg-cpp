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

#include "iceberg/util/reachable_file_util.h"

#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <unordered_set>
#include <utility>
#include <vector>

#include <gmock/gmock.h>

#include "iceberg/avro/avro_register.h"
#include "iceberg/manifest/manifest_entry.h"
#include "iceberg/manifest/manifest_writer.h"
#include "iceberg/partition_spec.h"
#include "iceberg/schema.h"
#include "iceberg/snapshot.h"
#include "iceberg/statistics_file.h"
#include "iceberg/table_metadata.h"
#include "iceberg/test/executor.h"
#include "iceberg/test/matchers.h"
#include "iceberg/test/update_test_base.h"

namespace iceberg {

namespace {

using ::testing::ElementsAre;
using ::testing::UnorderedElementsAre;

constexpr int64_t kFirstSnapshotId = 3051729675574597004;
constexpr int64_t kSecondSnapshotId = 3055729675574597004;

std::unordered_set<std::string> ManifestPaths(
    const std::unordered_set<ManifestFile>& manifests) {
  std::unordered_set<std::string> paths;
  for (const auto& manifest : manifests) {
    paths.insert(manifest.manifest_path);
  }
  return paths;
}

}  // namespace

class ReachableFileUtilTest : public UpdateTestBase {
 protected:
  void SetUp() override {
    UpdateTestBase::SetUp();
    avro::RegisterAll();
    metadata_ = ReloadMetadata();
  }

  std::shared_ptr<DataFile> MakeDataFile(const std::string& path) const {
    return std::make_shared<DataFile>(DataFile{
        .file_path = path,
        .file_format = FileFormatType::kParquet,
        .partition = PartitionValues({Literal::Long(1)}),
        .record_count = 1,
        .file_size_in_bytes = 10,
        .sort_order_id = 0,
    });
  }

  ManifestEntry MakeEntry(ManifestStatus status, int64_t snapshot_id,
                          std::shared_ptr<DataFile> file) const {
    return ManifestEntry{
        .status = status,
        .snapshot_id = snapshot_id,
        .sequence_number = 0,
        .file_sequence_number = 0,
        .data_file = std::move(file),
    };
  }

  ManifestFile WriteDataManifest(const std::string& path, int64_t snapshot_id,
                                 const std::vector<ManifestEntry>& entries) {
    ICEBERG_ASSIGN_OR_THROW(auto schema, metadata_->Schema());
    ICEBERG_ASSIGN_OR_THROW(auto spec,
                            metadata_->PartitionSpecById(metadata_->default_spec_id));
    auto writer_result = ManifestWriter::MakeWriter(
        metadata_->format_version, snapshot_id, path, file_io_, spec, schema,
        ManifestContent::kData, /*first_row_id=*/std::nullopt);
    EXPECT_THAT(writer_result, IsOk());
    auto writer = std::move(writer_result.value());
    for (const auto& entry : entries) {
      EXPECT_THAT(writer->WriteEntry(entry), IsOk());
    }
    EXPECT_THAT(writer->Close(), IsOk());
    auto manifest_result = writer->ToManifestFile();
    EXPECT_THAT(manifest_result, IsOk());
    // Committed manifests carry the sequence number assigned by their snapshot.
    auto manifest = std::move(manifest_result.value());
    manifest.sequence_number = 0;
    manifest.min_sequence_number = 0;
    return manifest;
  }

  void WriteManifestList(const std::string& path, int64_t snapshot_id,
                         int64_t parent_snapshot_id,
                         const std::vector<ManifestFile>& manifests) {
    auto writer_result = ManifestListWriter::MakeWriter(
        metadata_->format_version, snapshot_id, parent_snapshot_id, path, file_io_,
        /*sequence_number=*/std::optional<int64_t>(0),
        /*first_row_id=*/std::nullopt);
    ASSERT_THAT(writer_result, IsOk());
    auto writer = std::move(writer_result.value());
    ASSERT_THAT(writer->AddAll(manifests), IsOk());
    ASSERT_THAT(writer->Close(), IsOk());
  }

  /// \brief Point both snapshots at manifest lists written to the mock file system.
  void WriteSnapshotManifests() {
    const auto metadata_dir = table_location_ + "/metadata/";
    shared_manifest_ = WriteDataManifest(
        metadata_dir + "shared.avro", kFirstSnapshotId,
        {MakeEntry(ManifestStatus::kAdded, kFirstSnapshotId,
                   MakeDataFile(table_location_ + "/data/shared.parquet"))});
    second_manifest_ = WriteDataManifest(
        metadata_dir + "second.avro", kSecondSnapshotId,
        {MakeEntry(ManifestStatus::kAdded, kSecondSnapshotId,
                   MakeDataFile(table_location_ + "/data/live.parquet")),
         MakeEntry(ManifestStatus::kDeleted, kSecondSnapshotId,
                   MakeDataFile(table_location_ + "/data/removed.parquet"))});

    const auto first_manifest_list = metadata_dir + "snap-1.avro";
    const auto second_manifest_list = metadata_dir + "snap-2.avro";
    WriteManifestList(first_manifest_list, kFirstSnapshotId, 0, {shared_manifest_});
    WriteManifestList(second_manifest_list, kSecondSnapshotId, kFirstSnapshotId,
                      {shared_manifest_, second_manifest_});

    metadata_->snapshots.at(0)->manifest_list = first_manifest_list;
    metadata_->snapshots.at(1)->manifest_list = second_manifest_list;
  }

  std::shared_ptr<TableMetadata> metadata_;
  ManifestFile shared_manifest_;
  ManifestFile second_manifest_;
};

TEST_F(ReachableFileUtilTest, LocationsFromMetadata) {
  EXPECT_THAT(ReachableFileUtil::ManifestListLocations(*metadata_),
              UnorderedElementsAre("s3://a/b/1.avro", "s3://a/b/2.avro"));
  EXPECT_THAT(ReachableFileUtil::ManifestListLocations(*metadata_, {kSecondSnapshotId}),
              ElementsAre("s3://a/b/2.avro"));
  EXPECT_TRUE(ReachableFileUtil::ManifestListLocations(*metadata_, {}).empty());

  auto stats = std::make_shared<StatisticsFile>();
  stats->snapshot_id = kFirstSnapshotId;
  stats->path = "s3://a/b/stats-1.puffin";
  auto partition_stats = std::make_shared<PartitionStatisticsFile>();
  partition_stats->snapshot_id = kSecondSnapshotId;
  partition_stats->path = "s3://a/b/partition-stats-2.parquet";
  metadata_->statistics = {stats};
  metadata_->partition_statistics = {partition_stats};

  EXPECT_THAT(ReachableFileUtil::StatisticsFilesLocations(*metadata_),
              UnorderedElementsAre("s3://a/b/stats-1.puffin",
                                   "s3://a/b/partition-stats-2.parquet"));
  EXPECT_THAT(ReachableFileUtil::StatisticsFilesLocationsForSnapshots(
                  *metadata_, {kSecondSnapshotId}),
              ElementsAre("s3://a/b/partition-stats-2.parquet"));
}

TEST_F(ReachableFileUtilTest, MetadataFileLocations) {
  metadata_->metadata_log = {
      {.timestamp_ms = TimePointMsFromUnixMs(1), .metadata_file = "s3://a/m/v1.json"},
      {.timestamp_ms = TimePointMsFromUnixMs(2), .metadata_file = "s3://a/m/v2.json"},
  };
  // Only the metadata log of the given metadata is returned when not recursive.
  ICEBERG_UNWRAP_OR_FAIL(auto locations, ReachableFileUtil::MetadataFileLocations(
                                             *metadata_, "s3://a/m/v3.json",
                                             /*recursive=*/false, file_io_));
  EXPECT_THAT(locations, UnorderedElementsAre("s3://a/m/v1.json", "s3://a/m/v2.json",
                                              "s3://a/m/v3.json"));
  ICEBERG_UNWRAP_OR_FAIL(auto without_current,
                         ReachableFileUtil::MetadataFileLocations(
                             *metadata_, "", /*recursive=*/false, file_io_));
  EXPECT_THAT(without_current,
              UnorderedElementsAre("s3://a/m/v1.json", "s3://a/m/v2.json"));
}

TEST_F(ReachableFileUtilTest, MetadataFileLocationsRecursive) {
  // The most recent previous metadata file is read, and its metadata log is followed,
  // so that files pruned from the current log are also returned.
  const auto prefix = table_location_ + "/metadata/";
  auto write_metadata = [&](const std::string& path, int64_t previous_timestamp,
                            const std::string& previous_file) {
    auto metadata = std::make_shared<TableMetadata>(*metadata_);
    metadata->metadata_log.clear();
    if (!previous_file.empty()) {
      metadata->metadata_log.push_back(
          {.timestamp_ms = TimePointMsFromUnixMs(previous_timestamp),
           .metadata_file = previous_file});
    }
    ASSERT_THAT(TableMetadataUtil::Write(*file_io_, path, *metadata), IsOk());
  };
  // v4 -> v3 -> v2 -> v1, where v2 and v1 are pruned from v4's metadata log.
  write_metadata(prefix + "v1.metadata.json", 0, "");
  write_metadata(prefix + "v2.metadata.json", 1, prefix + "v1.metadata.json");
  write_metadata(prefix + "v3.metadata.json", 2, prefix + "v2.metadata.json");

  metadata_->metadata_log = {
      {.timestamp_ms = TimePointMsFromUnixMs(3),
       .metadata_file = prefix + "v3.metadata.json"},
  };
  ICEBERG_UNWRAP_OR_FAIL(auto locations, ReachableFileUtil::MetadataFileLocations(
                                             *metadata_, prefix + "v4.metadata.json",
                                             /*recursive=*/true, file_io_));
  EXPECT_THAT(locations, UnorderedElementsAre(
                             prefix + "v4.metadata.json", prefix + "v3.metadata.json",
                             prefix + "v2.metadata.json", prefix + "v1.metadata.json"));

  // A previous metadata file that cannot be read fails the walk, since its log and
  // the files it references are then unknown.
  ASSERT_THAT(file_io_->DeleteFile(prefix + "v3.metadata.json"), IsOk());
  EXPECT_THAT(ReachableFileUtil::MetadataFileLocations(
                  *metadata_, prefix + "v4.metadata.json", /*recursive=*/true, file_io_),
              IsError(ErrorKind::kIOError));
}

TEST_F(ReachableFileUtilTest, Manifests) {
  WriteSnapshotManifests();

  ICEBERG_UNWRAP_OR_FAIL(auto first, ReachableFileUtil::ManifestsForSnapshots(
                                         *metadata_, {kFirstSnapshotId}, file_io_));
  EXPECT_THAT(ManifestPaths(first), UnorderedElementsAre(shared_manifest_.manifest_path));

  test::InlineExecutor executor;
  ICEBERG_UNWRAP_OR_FAIL(auto all, ReachableFileUtil::ReachableManifests(
                                       *metadata_, file_io_, std::ref(executor)));
  EXPECT_THAT(ManifestPaths(all), UnorderedElementsAre(shared_manifest_.manifest_path,
                                                       second_manifest_.manifest_path));
  EXPECT_EQ(executor.submit_count(), 2);

  EXPECT_THAT(ReachableFileUtil::ManifestsForSnapshots(*metadata_, {12345}, file_io_),
              IsError(ErrorKind::kNotFound));
}

TEST_F(ReachableFileUtilTest, LiveFileLocations) {
  WriteSnapshotManifests();

  // Deleted entries are excluded.
  ICEBERG_UNWRAP_OR_FAIL(auto second, ReachableFileUtil::LiveFileLocations(
                                          second_manifest_, *metadata_, file_io_));
  EXPECT_THAT(second, UnorderedElementsAre(table_location_ + "/data/live.parquet"));

  ICEBERG_UNWRAP_OR_FAIL(auto all,
                         ReachableFileUtil::LiveFileLocationsForManifests(
                             {shared_manifest_, second_manifest_}, *metadata_, file_io_));
  EXPECT_THAT(all, UnorderedElementsAre(table_location_ + "/data/shared.parquet",
                                        table_location_ + "/data/live.parquet"));

  ICEBERG_UNWRAP_OR_FAIL(auto none, ReachableFileUtil::LiveFileLocationsForManifests(
                                        {}, *metadata_, file_io_));
  EXPECT_TRUE(none.empty());

  ManifestFile missing = second_manifest_;
  missing.manifest_path = table_location_ + "/metadata/missing.avro";
  EXPECT_THAT(ReachableFileUtil::LiveFileLocationsForManifests(
                  {shared_manifest_, missing}, *metadata_, file_io_),
              IsError(ErrorKind::kIOError));

  // Results read on executor threads are merged into one set.
  test::ThreadExecutor threads;
  ICEBERG_UNWRAP_OR_FAIL(auto threaded, ReachableFileUtil::LiveFileLocationsForManifests(
                                            {shared_manifest_, second_manifest_},
                                            *metadata_, file_io_, std::ref(threads)));
  EXPECT_THAT(threaded, UnorderedElementsAre(table_location_ + "/data/shared.parquet",
                                             table_location_ + "/data/live.parquet"));
}

}  // namespace iceberg
