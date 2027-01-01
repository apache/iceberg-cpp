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

#include "iceberg/data/theta_sketch.h"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <span>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include <gtest/gtest.h>

#include "iceberg/puffin/file_metadata.h"
#include "iceberg/puffin/puffin_reader.h"
#include "iceberg/test/matchers.h"
#include "iceberg/test/std_io.h"
#include "iceberg/test/test_config.h"
#include "iceberg/util/macros.h"

namespace iceberg {

namespace {

Result<std::pair<puffin::BlobMetadata, std::vector<std::byte>>> ReadThetaBlob(
    const std::string& file_name) {
  test::StdFileIO io;
  ICEBERG_ASSIGN_OR_RAISE(auto input_file,
                          io.NewInputFile(std::string(ICEBERG_TEST_RESOURCES) +
                                          "/puffin/theta/" + file_name));
  ICEBERG_ASSIGN_OR_RAISE(auto reader, puffin::PuffinReader::Make(std::move(input_file)));
  ICEBERG_ASSIGN_OR_RAISE(auto file_metadata, reader->ReadFileMetadata());
  ICEBERG_CHECK(file_metadata.blobs.size() == 1, "Expected 1 blob in {}, got {}",
                file_name, file_metadata.blobs.size());
  return reader->ReadBlob(file_metadata.blobs[0]);
}

}  // namespace

struct JavaThetaSketchParam {
  std::string name;
  std::string file_name;
  int64_t ndv;
  bool is_empty;
  bool is_estimation_mode;
};

class JavaThetaSketchTest : public ::testing::TestWithParam<JavaThetaSketchParam> {
 protected:
  static void CheckSketch(const ThetaSketch& sketch) {
    const auto& param = GetParam();
    // Java derives the ndv property by truncating the estimate.
    EXPECT_EQ(static_cast<int64_t>(sketch.Estimate()), param.ndv);
    EXPECT_EQ(sketch.IsEmpty(), param.is_empty);
    EXPECT_EQ(sketch.IsEstimationMode(), param.is_estimation_mode);
  }
};

TEST_P(JavaThetaSketchTest, Deserialize) {
  const auto& param = GetParam();
  ICEBERG_UNWRAP_OR_FAIL(auto blob, ReadThetaBlob(param.file_name));
  const auto& [metadata, data] = blob;

  EXPECT_EQ(metadata.type, puffin::StandardBlobTypes::kApacheDatasketchesThetaV1);
  EXPECT_EQ(metadata.input_fields, std::vector<int32_t>{1});
  EXPECT_EQ(metadata.snapshot_id, 1);
  EXPECT_EQ(metadata.sequence_number, 1);
  EXPECT_EQ(
      metadata.properties,
      (std::unordered_map<std::string, std::string>{{"ndv", std::to_string(param.ndv)}}));

  ICEBERG_UNWRAP_OR_FAIL(auto sketch, ThetaSketch::Deserialize(data));
  CheckSketch(sketch);
}

TEST_P(JavaThetaSketchTest, DeserializeUnalignedData) {
  ICEBERG_UNWRAP_OR_FAIL(auto blob, ReadThetaBlob(GetParam().file_name));
  const auto& data = blob.second;

  std::vector<std::byte> buffer(data.size() + 1);
  std::ranges::copy(data, buffer.begin() + 1);
  ICEBERG_UNWRAP_OR_FAIL(auto sketch,
                         ThetaSketch::Deserialize(std::span(buffer).subspan(1)));
  CheckSketch(sketch);
}

INSTANTIATE_TEST_SUITE_P(
    JavaFixtures, JavaThetaSketchTest,
    ::testing::Values(JavaThetaSketchParam{.name = "empty",
                                           .file_name = "empty.puffin",
                                           .ndv = 0,
                                           .is_empty = true,
                                           .is_estimation_mode = false},
                      JavaThetaSketchParam{.name = "single_item",
                                           .file_name = "single-item.puffin",
                                           .ndv = 1,
                                           .is_empty = false,
                                           .is_estimation_mode = false},
                      JavaThetaSketchParam{.name = "exact_mode",
                                           .file_name = "exact-mode.puffin",
                                           .ndv = 1000,
                                           .is_empty = false,
                                           .is_estimation_mode = false},
                      JavaThetaSketchParam{.name = "estimation_mode",
                                           .file_name = "estimation-mode.puffin",
                                           .ndv = 98042,
                                           .is_empty = false,
                                           .is_estimation_mode = true},
                      JavaThetaSketchParam{.name = "merged_estimation_mode",
                                           .file_name = "merged-estimation-mode.puffin",
                                           .ndv = 98045,
                                           .is_empty = false,
                                           .is_estimation_mode = true}),
    [](const ::testing::TestParamInfo<JavaThetaSketchParam>& info) {
      return info.param.name;
    });

TEST(ThetaSketchTest, DeserializeTruncatedData) {
  ICEBERG_UNWRAP_OR_FAIL(auto blob, ReadThetaBlob("exact-mode.puffin"));
  const std::span<const std::byte> data = blob.second;

  EXPECT_THAT(ThetaSketch::Deserialize(data.first(data.size() - 1)),
              IsError(ErrorKind::kInvalidArgument));
}

}  // namespace iceberg
