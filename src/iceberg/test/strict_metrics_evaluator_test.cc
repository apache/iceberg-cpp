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

#include "iceberg/expression/strict_metrics_evaluator.h"

#include <limits>
#include <optional>
#include <vector>

#include <gtest/gtest.h>

#include "iceberg/expression/binder.h"
#include "iceberg/expression/expressions.h"
#include "iceberg/manifest/manifest_entry.h"
#include "iceberg/schema.h"
#include "iceberg/test/matchers.h"
#include "iceberg/type.h"
#include "iceberg/util/temporal_util.h"

namespace iceberg {

namespace {
constexpr bool kRowsMustMatch = true;
constexpr bool kRowsMightNotMatch = false;
}  // namespace
using TestVariant = std::variant<bool, int32_t, int64_t, double, std::string>;

class StrictMetricsEvaluatorTest : public ::testing::Test {
 protected:
  void SetUp() override {
    schema_ = std::make_shared<Schema>(
        std::vector<SchemaField>{
            SchemaField::MakeRequired(1, "id", int64()),
            SchemaField::MakeOptional(2, "name", string()),
            SchemaField::MakeRequired(3, "age", int32()),
            SchemaField::MakeOptional(4, "salary", float64()),
            SchemaField::MakeRequired(5, "active", boolean()),
            SchemaField::MakeRequired(6, "date", string()),
        },
        /*schema_id=*/0);
  }

  Result<std::shared_ptr<Expression>> Bind(const std::shared_ptr<Expression>& expr,
                                           bool case_sensitive = true) {
    return Binder::Bind(*schema_, expr, case_sensitive);
  }

  std::shared_ptr<DataFile> PrepareDataFile(
      const std::string& partition, int64_t record_count, int64_t file_size_in_bytes,
      const std::map<std::string, TestVariant>& lower_bounds,
      const std::map<std::string, TestVariant>& upper_bounds,
      const std::map<int32_t, int64_t>& value_counts = {},
      const std::map<int32_t, int64_t>& null_counts = {},
      const std::map<int32_t, int64_t>& nan_counts = {}) {
    auto parse_bound = [&](const std::map<std::string, TestVariant>& bounds,
                           std::map<int32_t, std::vector<uint8_t>>& bound_values) {
      for (const auto& [key, value] : bounds) {
        if (key == "id") {
          bound_values[1] = Literal::Long(std::get<int64_t>(value)).Serialize().value();
        } else if (key == "name") {
          bound_values[2] =
              Literal::String(std::get<std::string>(value)).Serialize().value();
        } else if (key == "age") {
          bound_values[3] = Literal::Int(std::get<int32_t>(value)).Serialize().value();
        } else if (key == "salary") {
          bound_values[4] = Literal::Double(std::get<double>(value)).Serialize().value();
        } else if (key == "active") {
          bound_values[5] = Literal::Boolean(std::get<bool>(value)).Serialize().value();
        }
      }
    };

    auto data_file = std::make_shared<DataFile>();
    data_file->file_path = "test_path";
    data_file->file_format = FileFormatType::kParquet;
    data_file->partition.AddValue(Literal::String(partition));
    data_file->record_count = record_count;
    data_file->file_size_in_bytes = file_size_in_bytes;
    data_file->column_sizes = {};
    data_file->value_counts = value_counts;
    data_file->null_value_counts = null_counts;
    data_file->nan_value_counts = nan_counts;
    data_file->split_offsets = {1};
    data_file->sort_order_id = 0;
    parse_bound(upper_bounds, data_file->upper_bounds);
    parse_bound(lower_bounds, data_file->lower_bounds);
    return data_file;
  }

  void TestCase(const std::shared_ptr<Expression>& unbound, bool expected_result) {
    ICEBERG_UNWRAP_OR_FAIL(auto evaluator,
                           StrictMetricsEvaluator::Make(unbound, schema_, true));
    auto file = PrepareDataFile(/*partition=*/"20251128", /*record_count=*/10,
                                /*file_size_in_bytes=*/1024,
                                /*lower_bounds=*/{{"id", static_cast<int64_t>(100)}},
                                /*upper_bounds=*/{{"id", static_cast<int64_t>(200)}},
                                /*value_counts=*/{{1, 10}}, /*null_counts=*/{{1, 0}});
    auto result = evaluator->Evaluate(*file);
    ASSERT_TRUE(result.has_value());
    ASSERT_EQ(result.value(), expected_result) << unbound->ToString();
  }

  void TestStringCase(const std::shared_ptr<Expression>& unbound, bool expected_result) {
    ICEBERG_UNWRAP_OR_FAIL(auto evaluator,
                           StrictMetricsEvaluator::Make(unbound, schema_, true));
    auto file = PrepareDataFile(/*partition=*/"20251128", /*record_count=*/10,
                                /*file_size_in_bytes=*/1024,
                                /*lower_bounds=*/{{"name", "123"}}, {{"name", "456"}},
                                /*value_counts=*/{{2, 10}}, /*null_counts=*/{{2, 0}});
    auto result = evaluator->Evaluate(*file);
    ASSERT_TRUE(result.has_value());
    ASSERT_EQ(result.value(), expected_result) << unbound->ToString();
  }

  std::shared_ptr<Schema> schema_;
};

TEST_F(StrictMetricsEvaluatorTest, CaseSensitiveTest) {
  {
    auto unbound = Expressions::Equal("id", Literal::Long(300));
    auto evaluator = StrictMetricsEvaluator::Make(unbound, schema_, true);
    ASSERT_TRUE(evaluator.has_value());
  }
  {
    auto unbound = Expressions::Equal("ID", Literal::Long(300));
    auto evaluator = StrictMetricsEvaluator::Make(unbound, schema_, true);
    ASSERT_FALSE(evaluator.has_value());
    ASSERT_EQ(evaluator.error().kind, ErrorKind::kInvalidExpression);
  }
  {
    auto unbound = Expressions::Equal("ID", Literal::Long(300));
    auto evaluator = StrictMetricsEvaluator::Make(unbound, schema_, false);
    ASSERT_TRUE(evaluator.has_value());
  }
}

TEST_F(StrictMetricsEvaluatorTest, IsNullTest) {
  {
    auto unbound = Expressions::IsNull("name");
    ICEBERG_UNWRAP_OR_FAIL(auto evaluator,
                           StrictMetricsEvaluator::Make(unbound, schema_, true));
    auto file = PrepareDataFile("20251128", 10, 1024, {{"name", "1"}}, {{"name", "2"}},
                                {{2, 10}}, {{2, 5}}, {});
    auto result = evaluator->Evaluate(*file);
    ASSERT_TRUE(result.has_value());
    ASSERT_EQ(result.value(), kRowsMightNotMatch) << unbound->ToString();
  }
  {
    auto unbound = Expressions::IsNull("name");
    ICEBERG_UNWRAP_OR_FAIL(auto evaluator,
                           StrictMetricsEvaluator::Make(unbound, schema_, true));
    auto file = PrepareDataFile("20251128", 10, 1024, {{"name", "1"}}, {{"name", "2"}},
                                {{2, 10}}, {{2, 10}}, {});
    auto result = evaluator->Evaluate(*file);
    ASSERT_TRUE(result.has_value());
    ASSERT_EQ(result.value(), kRowsMustMatch) << unbound->ToString();
  }
}

TEST_F(StrictMetricsEvaluatorTest, NotNullTest) {
  {
    auto unbound = Expressions::NotNull("name");
    ICEBERG_UNWRAP_OR_FAIL(auto evaluator,
                           StrictMetricsEvaluator::Make(unbound, schema_, true));
    auto file = PrepareDataFile("20251128", 10, 1024, {{"name", "1"}}, {{"name", "2"}},
                                {{2, 10}}, {{2, 5}}, {});
    auto result = evaluator->Evaluate(*file);
    ASSERT_TRUE(result.has_value());
    ASSERT_EQ(result.value(), kRowsMightNotMatch) << unbound->ToString();
  }
  {
    auto unbound = Expressions::NotNull("name");
    ICEBERG_UNWRAP_OR_FAIL(auto evaluator,
                           StrictMetricsEvaluator::Make(unbound, schema_, true));
    auto file = PrepareDataFile("20251128", 10, 1024, {{"name", "1"}}, {{"name", "2"}},
                                {{2, 10}}, {{2, 0}}, {});
    auto result = evaluator->Evaluate(*file);
    ASSERT_TRUE(result.has_value());
    ASSERT_EQ(result.value(), kRowsMustMatch) << unbound->ToString();
  }
}

TEST_F(StrictMetricsEvaluatorTest, IsNanTest) {
  {
    auto unbound = Expressions::IsNaN("salary");
    ICEBERG_UNWRAP_OR_FAIL(auto evaluator,
                           StrictMetricsEvaluator::Make(unbound, schema_, true));
    auto file = PrepareDataFile("20251128", 10, 1024, {{"salary", 1.0}},
                                {{"salary", 2.0}}, {{4, 10}}, {{4, 5}}, {{4, 5}});
    auto result = evaluator->Evaluate(*file);
    ASSERT_TRUE(result.has_value());
    ASSERT_EQ(result.value(), kRowsMightNotMatch) << unbound->ToString();
  }
  {
    auto unbound = Expressions::IsNaN("salary");
    ICEBERG_UNWRAP_OR_FAIL(auto evaluator,
                           StrictMetricsEvaluator::Make(unbound, schema_, true));
    auto file = PrepareDataFile("20251128", 10, 1024, {{"salary", 1.0}},
                                {{"salary", 2.0}}, {{4, 10}}, {{4, 10}}, {{4, 5}});
    auto result = evaluator->Evaluate(*file);
    ASSERT_TRUE(result.has_value());
    ASSERT_EQ(result.value(), kRowsMightNotMatch) << unbound->ToString();
  }
  {
    auto unbound = Expressions::IsNaN("salary");
    ICEBERG_UNWRAP_OR_FAIL(auto evaluator,
                           StrictMetricsEvaluator::Make(unbound, schema_, true));
    auto file = PrepareDataFile("20251128", 10, 1024, {{"salary", 1.0}},
                                {{"salary", 2.0}}, {{4, 10}}, {{4, 5}}, {{4, 10}});
    auto result = evaluator->Evaluate(*file);
    ASSERT_TRUE(result.has_value());
    ASSERT_EQ(result.value(), kRowsMustMatch) << unbound->ToString();
  }
}

TEST_F(StrictMetricsEvaluatorTest, NotNanTest) {
  {
    auto unbound = Expressions::NotNaN("salary");
    ICEBERG_UNWRAP_OR_FAIL(auto evaluator,
                           StrictMetricsEvaluator::Make(unbound, schema_, true));
    auto file = PrepareDataFile("20251128", 10, 1024, {{"salary", 1.0}},
                                {{"salary", 2.0}}, {{4, 10}}, {}, {{4, 5}});
    auto result = evaluator->Evaluate(*file);
    ASSERT_TRUE(result.has_value());
    ASSERT_EQ(result.value(), kRowsMightNotMatch) << unbound->ToString();
  }
  {
    auto unbound = Expressions::NotNaN("salary");
    ICEBERG_UNWRAP_OR_FAIL(auto evaluator,
                           StrictMetricsEvaluator::Make(unbound, schema_, true));
    auto file = PrepareDataFile("20251128", 10, 1024, {{"salary", 1.0}},
                                {{"salary", 2.0}}, {{4, 10}}, {}, {{4, 0}});
    auto result = evaluator->Evaluate(*file);
    ASSERT_TRUE(result.has_value());
    ASSERT_EQ(result.value(), kRowsMustMatch) << unbound->ToString();
  }
  {
    auto unbound = Expressions::NotNaN("salary");
    ICEBERG_UNWRAP_OR_FAIL(auto evaluator,
                           StrictMetricsEvaluator::Make(unbound, schema_, true));
    auto file = PrepareDataFile("20251128", 10, 1024, {{"salary", 1.0}},
                                {{"salary", 2.0}}, {{4, 10}}, {{4, 10}}, {});
    auto result = evaluator->Evaluate(*file);
    ASSERT_TRUE(result.has_value());
    ASSERT_EQ(result.value(), kRowsMustMatch) << unbound->ToString();
  }
}

TEST_F(StrictMetricsEvaluatorTest, LTTest) {
  TestCase(Expressions::LessThan("id", Literal::Long(300)), kRowsMustMatch);
  TestCase(Expressions::LessThan("id", Literal::Long(150)), kRowsMightNotMatch);
  TestCase(Expressions::LessThan("id", Literal::Long(100)), kRowsMightNotMatch);
  TestCase(Expressions::LessThan("id", Literal::Long(200)), kRowsMightNotMatch);
  TestCase(Expressions::LessThan("id", Literal::Long(99)), kRowsMightNotMatch);
}

TEST_F(StrictMetricsEvaluatorTest, LTEQTest) {
  TestCase(Expressions::LessThanOrEqual("id", Literal::Long(300)), kRowsMustMatch);
  TestCase(Expressions::LessThanOrEqual("id", Literal::Long(150)), kRowsMightNotMatch);
  TestCase(Expressions::LessThanOrEqual("id", Literal::Long(100)), kRowsMightNotMatch);
  TestCase(Expressions::LessThanOrEqual("id", Literal::Long(200)), kRowsMustMatch);
  TestCase(Expressions::LessThanOrEqual("id", Literal::Long(99)), kRowsMightNotMatch);
}

TEST_F(StrictMetricsEvaluatorTest, GTTest) {
  TestCase(Expressions::GreaterThan("id", Literal::Long(300)), kRowsMightNotMatch);
  TestCase(Expressions::GreaterThan("id", Literal::Long(150)), kRowsMightNotMatch);
  TestCase(Expressions::GreaterThan("id", Literal::Long(100)), kRowsMightNotMatch);
  TestCase(Expressions::GreaterThan("id", Literal::Long(200)), kRowsMightNotMatch);
  TestCase(Expressions::GreaterThan("id", Literal::Long(99)), kRowsMustMatch);
}

TEST_F(StrictMetricsEvaluatorTest, GTEQTest) {
  TestCase(Expressions::GreaterThanOrEqual("id", Literal::Long(300)), kRowsMightNotMatch);
  TestCase(Expressions::GreaterThanOrEqual("id", Literal::Long(150)), kRowsMightNotMatch);
  TestCase(Expressions::GreaterThanOrEqual("id", Literal::Long(100)), kRowsMustMatch);
  TestCase(Expressions::GreaterThanOrEqual("id", Literal::Long(200)), kRowsMightNotMatch);
  TestCase(Expressions::GreaterThanOrEqual("id", Literal::Long(99)), kRowsMustMatch);
}

TEST_F(StrictMetricsEvaluatorTest, EQTest) {
  TestCase(Expressions::Equal("id", Literal::Long(300)), kRowsMightNotMatch);
  TestCase(Expressions::Equal("id", Literal::Long(150)), kRowsMightNotMatch);
  TestCase(Expressions::Equal("id", Literal::Long(100)), kRowsMightNotMatch);
  TestCase(Expressions::Equal("id", Literal::Long(200)), kRowsMightNotMatch);

  auto test_case = [&](const std::shared_ptr<Expression>& unbound, bool expected_result) {
    ICEBERG_UNWRAP_OR_FAIL(auto evaluator,
                           StrictMetricsEvaluator::Make(unbound, schema_, true));
    auto file = PrepareDataFile(/*partition=*/"20251128", /*record_count=*/10,
                                /*file_size_in_bytes=*/1024,
                                /*lower_bounds=*/{{"id", static_cast<int64_t>(100)}},
                                /*upper_bounds=*/{{"id", static_cast<int64_t>(100)}},
                                /*value_counts=*/{{1, 10}}, /*null_counts=*/{{1, 0}});
    auto result = evaluator->Evaluate(*file);
    ASSERT_TRUE(result.has_value());
    ASSERT_EQ(result.value(), expected_result) << unbound->ToString();
  };
  test_case(Expressions::Equal("id", Literal::Long(100)), kRowsMustMatch);
  test_case(Expressions::Equal("id", Literal::Long(200)), kRowsMightNotMatch);
}

TEST_F(StrictMetricsEvaluatorTest, NotEqTest) {
  TestCase(Expressions::NotEqual("id", Literal::Long(300)), kRowsMustMatch);
  TestCase(Expressions::NotEqual("id", Literal::Long(150)), kRowsMightNotMatch);
  TestCase(Expressions::NotEqual("id", Literal::Long(100)), kRowsMightNotMatch);
  TestCase(Expressions::NotEqual("id", Literal::Long(200)), kRowsMightNotMatch);
  TestCase(Expressions::NotEqual("id", Literal::Long(99)), kRowsMustMatch);
}

TEST_F(StrictMetricsEvaluatorTest, InTest) {
  TestCase(Expressions::In("id",
                           {
                               Literal::Long(100),
                               Literal::Long(200),
                               Literal::Long(300),
                               Literal::Long(400),
                               Literal::Long(500),
                           }),
           kRowsMightNotMatch);

  auto test_case = [&](const std::shared_ptr<Expression>& unbound, bool expected_result) {
    ICEBERG_UNWRAP_OR_FAIL(auto evaluator,
                           StrictMetricsEvaluator::Make(unbound, schema_, true));
    auto file = PrepareDataFile(/*partition=*/"20251128", /*record_count=*/10,
                                /*file_size_in_bytes=*/1024,
                                /*lower_bounds=*/{{"id", static_cast<int64_t>(100)}},
                                /*upper_bounds=*/{{"id", static_cast<int64_t>(100)}},
                                /*value_counts=*/{{1, 10}}, /*null_counts=*/{{1, 0}});
    auto result = evaluator->Evaluate(*file);
    ASSERT_TRUE(result.has_value());
    ASSERT_EQ(result.value(), expected_result) << unbound->ToString();
  };
  test_case(Expressions::In("id", {Literal::Long(100), Literal::Long(200)}),
            kRowsMustMatch);
  test_case(Expressions::In("id", {Literal::Long(200), Literal::Long(300)}),
            kRowsMightNotMatch);
}

TEST_F(StrictMetricsEvaluatorTest, NotInTest) {
  TestCase(Expressions::NotIn("id",
                              {
                                  Literal::Long(88),
                                  Literal::Long(99),
                              }),
           kRowsMustMatch);
  TestCase(Expressions::NotIn("id",
                              {
                                  Literal::Long(288),
                                  Literal::Long(299),
                              }),
           kRowsMustMatch);
  TestCase(Expressions::NotIn("id",
                              {
                                  Literal::Long(88),
                                  Literal::Long(288),
                                  Literal::Long(299),
                              }),
           kRowsMustMatch);
  TestCase(Expressions::NotIn("id",
                              {
                                  Literal::Long(88),
                                  Literal::Long(100),
                              }),
           kRowsMightNotMatch);
  TestCase(Expressions::NotIn("id",
                              {
                                  Literal::Long(88),
                                  Literal::Long(101),
                              }),
           kRowsMightNotMatch);
  TestCase(Expressions::NotIn("id",
                              {
                                  Literal::Long(100),
                                  Literal::Long(101),
                              }),
           kRowsMightNotMatch);
}

TEST_F(StrictMetricsEvaluatorTest, StartsWithTest) {
  TestStringCase(Expressions::StartsWith("name", "1"), kRowsMightNotMatch);
  TestStringCase(Expressions::StartsWith("name", ""), kRowsMustMatch);
}

TEST_F(StrictMetricsEvaluatorTest, NotStartsWithTest) {
  TestStringCase(Expressions::NotStartsWith("name", "1"), kRowsMightNotMatch);
}

class StrictMetricsEvaluatorMigratedTest : public StrictMetricsEvaluatorTest {
 protected:
  static constexpr int64_t kIntMinValue = 30;
  static constexpr int64_t kIntMaxValue = 79;
  static constexpr int64_t kAlwaysFive = 5;

  void SetUp() override {
    schema_ = std::make_shared<Schema>(
        std::vector<SchemaField>{
            SchemaField::MakeRequired(1, "id", int64()),
            SchemaField::MakeOptional(2, "no_stats", int64()),
            SchemaField::MakeRequired(3, "required", string()),
            SchemaField::MakeOptional(4, "all_nulls", string()),
            SchemaField::MakeOptional(5, "some_nulls", string()),
            SchemaField::MakeOptional(6, "no_nulls", string()),
            SchemaField::MakeRequired(7, "always_5", int64()),
            SchemaField::MakeOptional(8, "all_nans", float64()),
            SchemaField::MakeOptional(9, "some_nans", float32()),
            SchemaField::MakeOptional(10, "no_nans", float32()),
            SchemaField::MakeOptional(11, "all_nulls_double", float64()),
            SchemaField::MakeOptional(12, "all_nans_v1_stats", float32()),
            SchemaField::MakeOptional(13, "nan_and_null_only", float64()),
            SchemaField::MakeOptional(14, "no_nan_stats", float64()),
            SchemaField::MakeOptional(
                15, "struct",
                std::make_shared<StructType>(std::vector<SchemaField>{
                    SchemaField::MakeOptional(16, "nested_col_no_stats", int64()),
                    SchemaField::MakeOptional(17, "nested_col_with_stats", int64()),
                    SchemaField::MakeOptional(18, "nested_string_col", string())})),
        },
        /*schema_id=*/0);

    file_ = MakePrimaryFile();
    file_with_bounds_ = MakeSomeNullsFile();
    file_with_equal_bounds_ = MakeSomeNullsEqualBoundsFile();
    string_file_ = MakeStringFile();
  }

  std::shared_ptr<DataFile> MakePrimaryFile() {
    auto data_file = std::make_shared<DataFile>();
    data_file->file_path = "file.avro";
    data_file->file_format = FileFormatType::kParquet;
    data_file->record_count = 50;
    data_file->value_counts = {
        {4, 50L},  {5, 50L},  {6, 50L},  {8, 50L},  {9, 50L},  {10, 50L},
        {11, 50L}, {12, 50L}, {13, 50L}, {14, 50L}, {17, 50L},
    };
    data_file->null_value_counts = {
        {4, 50L}, {5, 10L}, {6, 0L}, {11, 50L}, {12, 0L}, {13, 1L}, {17, 0L},
    };
    data_file->nan_value_counts = {
        {8, 50L},
        {9, 10L},
        {10, 0L},
    };
    const float float_nan = std::numeric_limits<float>::quiet_NaN();
    const double double_nan = std::numeric_limits<double>::quiet_NaN();
    data_file->lower_bounds = {
        {1, Literal::Long(kIntMinValue).Serialize().value()},
        {7, Literal::Long(kAlwaysFive).Serialize().value()},
        {12, Literal::Float(float_nan).Serialize().value()},
        {13, Literal::Double(double_nan).Serialize().value()},
        {17, Literal::Long(kIntMinValue).Serialize().value()},
    };
    data_file->upper_bounds = {
        {1, Literal::Long(kIntMaxValue).Serialize().value()},
        {7, Literal::Long(kAlwaysFive).Serialize().value()},
        {12, Literal::Float(float_nan).Serialize().value()},
        {13, Literal::Double(double_nan).Serialize().value()},
        {17, Literal::Long(kIntMaxValue).Serialize().value()},
    };
    return data_file;
  }

  std::shared_ptr<DataFile> MakeSomeNullsFile() {
    auto data_file = std::make_shared<DataFile>();
    data_file->file_path = "file_2.avro";
    data_file->file_format = FileFormatType::kParquet;
    data_file->record_count = 50;
    data_file->value_counts = {
        {4, 50L},
        {5, 50L},
        {6, 50L},
        {8, 50L},
    };
    data_file->null_value_counts = {
        {4, 50L},
        {5, 10L},
        {6, 0L},
    };
    data_file->lower_bounds = {
        {5, Literal::String("bbb").Serialize().value()},
    };
    data_file->upper_bounds = {
        {5, Literal::String("eee").Serialize().value()},
    };
    return data_file;
  }

  std::shared_ptr<DataFile> MakeSomeNullsEqualBoundsFile() {
    auto data_file = std::make_shared<DataFile>();
    data_file->file_path = "file_3.avro";
    data_file->file_format = FileFormatType::kParquet;
    data_file->record_count = 50;
    data_file->value_counts = {
        {4, 50L},
        {5, 50L},
        {6, 50L},
    };
    data_file->null_value_counts = {
        {4, 50L},
        {5, 10L},
        {6, 0L},
    };
    data_file->lower_bounds = {
        {5, Literal::String("bbb").Serialize().value()},
    };
    data_file->upper_bounds = {
        {5, Literal::String("bbb").Serialize().value()},
    };
    return data_file;
  }

  std::shared_ptr<DataFile> MakeStringFile() {
    auto data_file = std::make_shared<DataFile>();
    data_file->file_path = "string_file.avro";
    data_file->file_format = FileFormatType::kParquet;
    data_file->record_count = 50;
    data_file->value_counts = {
        {3, 50L},
    };
    data_file->lower_bounds = {
        {3, Literal::String("abc").Serialize().value()},
    };
    data_file->upper_bounds = {
        {3, Literal::String("abd").Serialize().value()},
    };
    return data_file;
  }

  std::shared_ptr<DataFile> MakeMissingStatsFile() {
    auto data_file = std::make_shared<DataFile>();
    data_file->file_path = "missing.parquet";
    data_file->file_format = FileFormatType::kParquet;
    data_file->record_count = 50;
    return data_file;
  }

  std::shared_ptr<DataFile> MakeZeroRecordFile() {
    auto data_file = std::make_shared<DataFile>();
    data_file->file_path = "zero.parquet";
    data_file->file_format = FileFormatType::kParquet;
    data_file->record_count = 0;
    return data_file;
  }

  std::shared_ptr<DataFile> MakeUnknownRecordCountFile() {
    auto data_file = std::make_shared<DataFile>();
    data_file->file_path = "unknown.parquet";
    data_file->file_format = FileFormatType::kParquet;
    // -1 is the sentinel for an unknown row count.
    data_file->record_count = -1;
    return data_file;
  }

  std::shared_ptr<DataFile> MakeInvalidRecordCountFile() {
    auto data_file = std::make_shared<DataFile>();
    data_file->file_path = "invalid.parquet";
    data_file->file_format = FileFormatType::kParquet;
    // Anything below the -1 sentinel is invalid metadata.
    data_file->record_count = -2;
    return data_file;
  }

  void ExpectShouldRead(const std::shared_ptr<Expression>& expr, bool expected,
                        std::shared_ptr<DataFile> file = nullptr,
                        bool case_sensitive = true) {
    auto target = file ? file : file_;
    ICEBERG_UNWRAP_OR_FAIL(auto evaluator,
                           StrictMetricsEvaluator::Make(expr, schema_, case_sensitive));
    auto eval_result = evaluator->Evaluate(*target);
    ASSERT_TRUE(eval_result.has_value());
    ASSERT_EQ(eval_result.value(), expected) << expr->ToString();
  }

  std::shared_ptr<Schema> schema_;
  std::shared_ptr<DataFile> file_;
  std::shared_ptr<DataFile> file_with_bounds_;
  std::shared_ptr<DataFile> file_with_equal_bounds_;
  std::shared_ptr<DataFile> string_file_;
};

TEST_F(StrictMetricsEvaluatorMigratedTest, AllNulls) {
  ExpectShouldRead(Expressions::NotNull("all_nulls"), false);
  ExpectShouldRead(Expressions::NotNull("some_nulls"), false);
  ExpectShouldRead(Expressions::NotNull("no_nulls"), true);
  ExpectShouldRead(Expressions::NotEqual("all_nulls", Literal::String("a")), true);
}

TEST_F(StrictMetricsEvaluatorMigratedTest, NoNulls) {
  ExpectShouldRead(Expressions::IsNull("all_nulls"), true);
  ExpectShouldRead(Expressions::IsNull("some_nulls"), false);
  ExpectShouldRead(Expressions::IsNull("no_nulls"), false);
}

TEST_F(StrictMetricsEvaluatorMigratedTest, SomeNulls) {
  ExpectShouldRead(Expressions::LessThan("some_nulls", Literal::String("ggg")), false,
                   file_with_bounds_);
  ExpectShouldRead(Expressions::LessThanOrEqual("some_nulls", Literal::String("eee")),
                   false, file_with_bounds_);
  ExpectShouldRead(Expressions::GreaterThan("some_nulls", Literal::String("aaa")), false,
                   file_with_bounds_);
  ExpectShouldRead(Expressions::GreaterThanOrEqual("some_nulls", Literal::String("bbb")),
                   false, file_with_bounds_);
  ExpectShouldRead(Expressions::Equal("some_nulls", Literal::String("bbb")), false,
                   file_with_equal_bounds_);
}

TEST_F(StrictMetricsEvaluatorMigratedTest, IsNaN) {
  ExpectShouldRead(Expressions::IsNaN("all_nans"), true);
  ExpectShouldRead(Expressions::IsNaN("some_nans"), false);
  ExpectShouldRead(Expressions::IsNaN("no_nans"), false);
  ExpectShouldRead(Expressions::IsNaN("all_nulls_double"), false);
  ExpectShouldRead(Expressions::IsNaN("no_nan_stats"), false);
  ExpectShouldRead(Expressions::IsNaN("all_nans_v1_stats"), false);
  ExpectShouldRead(Expressions::IsNaN("nan_and_null_only"), false);
}

TEST_F(StrictMetricsEvaluatorMigratedTest, NotNaN) {
  ExpectShouldRead(Expressions::NotNaN("all_nans"), false);
  ExpectShouldRead(Expressions::NotNaN("some_nans"), false);
  ExpectShouldRead(Expressions::NotNaN("no_nans"), true);
  ExpectShouldRead(Expressions::NotNaN("all_nulls_double"), true);
  ExpectShouldRead(Expressions::NotNaN("no_nan_stats"), false);
  ExpectShouldRead(Expressions::NotNaN("all_nans_v1_stats"), false);
  ExpectShouldRead(Expressions::NotNaN("nan_and_null_only"), false);
}

TEST_F(StrictMetricsEvaluatorMigratedTest, RequiredColumn) {
  ExpectShouldRead(Expressions::NotNull("required"), true);
  ExpectShouldRead(Expressions::IsNull("required"), false);
}

TEST_F(StrictMetricsEvaluatorMigratedTest, MissingColumn) {
  auto expr = Expressions::LessThan("missing", Literal::Long(5));
  auto evaluator = StrictMetricsEvaluator::Make(expr, schema_, true);
  ASSERT_FALSE(evaluator.has_value());
  EXPECT_TRUE(evaluator.error().message.contains("Cannot find field 'missing'"))
      << evaluator.error().message;
}

TEST_F(StrictMetricsEvaluatorMigratedTest, MissingStats) {
  auto missing_stats = MakeMissingStatsFile();
  std::vector<std::shared_ptr<Expression>> expressions = {
      Expressions::LessThan("no_stats", Literal::Long(5)),
      Expressions::LessThanOrEqual("no_stats", Literal::Long(30)),
      Expressions::Equal("no_stats", Literal::Long(70)),
      Expressions::GreaterThan("no_stats", Literal::Long(78)),
      Expressions::GreaterThanOrEqual("no_stats", Literal::Long(90)),
      Expressions::NotEqual("no_stats", Literal::Long(101)),
      Expressions::IsNull("no_stats"),
      Expressions::NotNull("no_stats"),
      Expressions::IsNaN("all_nans"),
      Expressions::NotNaN("all_nans"),
  };
  for (const auto& expr : expressions) {
    ExpectShouldRead(expr, false, missing_stats);
  }
}

TEST_F(StrictMetricsEvaluatorMigratedTest, ZeroRecordFile) {
  auto zero_record_file = MakeZeroRecordFile();
  std::vector<std::shared_ptr<Expression>> expressions = {
      Expressions::LessThan("id", Literal::Long(5)),
      Expressions::LessThanOrEqual("id", Literal::Long(30)),
      Expressions::Equal("id", Literal::Long(70)),
      Expressions::GreaterThan("id", Literal::Long(78)),
      Expressions::GreaterThanOrEqual("id", Literal::Long(90)),
      Expressions::NotEqual("id", Literal::Long(101)),
      Expressions::IsNull("some_nulls"),
      Expressions::NotNull("some_nulls"),
      Expressions::IsNaN("all_nans"),
      Expressions::NotNaN("all_nans"),
  };
  for (const auto& expr : expressions) {
    ExpectShouldRead(expr, true, zero_record_file);
  }
}

TEST_F(StrictMetricsEvaluatorMigratedTest, UnknownRecordCountFile) {
  // A file with an unknown row count (record_count == -1) must not be treated as if
  // every row matches the predicate. AlwaysFalse can never match all rows.
  auto unknown_record_count_file = MakeUnknownRecordCountFile();
  ExpectShouldRead(Expressions::AlwaysFalse(), false, unknown_record_count_file);
}

TEST_F(StrictMetricsEvaluatorMigratedTest, InvalidRecordCountFile) {
  // A record count below the -1 unknown sentinel is invalid and must error out.
  auto invalid_record_count_file = MakeInvalidRecordCountFile();
  ICEBERG_UNWRAP_OR_FAIL(auto evaluator, StrictMetricsEvaluator::Make(
                                             Expressions::AlwaysFalse(), schema_, true));
  auto result = evaluator->Evaluate(*invalid_record_count_file);
  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(result.error().kind, ErrorKind::kInvalidArgument);
}

TEST_F(StrictMetricsEvaluatorMigratedTest, Not) {
  ExpectShouldRead(
      Expressions::Not(Expressions::LessThan("id", Literal::Long(kIntMinValue - 25))),
      true);
  ExpectShouldRead(
      Expressions::Not(Expressions::GreaterThan("id", Literal::Long(kIntMinValue - 25))),
      false);
}

TEST_F(StrictMetricsEvaluatorMigratedTest, And) {
  ExpectShouldRead(
      Expressions::And(Expressions::GreaterThan("id", Literal::Long(kIntMinValue - 25)),
                       Expressions::LessThanOrEqual("id", Literal::Long(kIntMinValue))),
      false);
  ExpectShouldRead(
      Expressions::And(
          Expressions::LessThan("id", Literal::Long(kIntMinValue - 25)),
          Expressions::GreaterThanOrEqual("id", Literal::Long(kIntMinValue - 30))),
      false);
  ExpectShouldRead(
      Expressions::And(
          Expressions::LessThan("id", Literal::Long(kIntMaxValue + 6)),
          Expressions::GreaterThanOrEqual("id", Literal::Long(kIntMinValue - 30))),
      true);
}

TEST_F(StrictMetricsEvaluatorMigratedTest, Or) {
  ExpectShouldRead(
      Expressions::Or(
          Expressions::LessThan("id", Literal::Long(kIntMinValue - 25)),
          Expressions::GreaterThanOrEqual("id", Literal::Long(kIntMaxValue + 1))),
      false);
  ExpectShouldRead(
      Expressions::Or(
          Expressions::LessThan("id", Literal::Long(kIntMinValue - 25)),
          Expressions::GreaterThanOrEqual("id", Literal::Long(kIntMaxValue - 19))),
      false);
  ExpectShouldRead(
      Expressions::Or(Expressions::LessThan("id", Literal::Long(kIntMinValue - 25)),
                      Expressions::GreaterThanOrEqual("id", Literal::Long(kIntMinValue))),
      true);
}

TEST_F(StrictMetricsEvaluatorMigratedTest, IntegerLt) {
  ExpectShouldRead(Expressions::LessThan("id", Literal::Long(kIntMinValue)), false);
  ExpectShouldRead(Expressions::LessThan("id", Literal::Long(kIntMinValue + 1)), false);
  ExpectShouldRead(Expressions::LessThan("id", Literal::Long(kIntMaxValue)), false);
  ExpectShouldRead(Expressions::LessThan("id", Literal::Long(kIntMaxValue + 1)), true);
}

TEST_F(StrictMetricsEvaluatorMigratedTest, IntegerLtEq) {
  ExpectShouldRead(Expressions::LessThanOrEqual("id", Literal::Long(kIntMinValue - 1)),
                   false);
  ExpectShouldRead(Expressions::LessThanOrEqual("id", Literal::Long(kIntMinValue)),
                   false);
  ExpectShouldRead(Expressions::LessThanOrEqual("id", Literal::Long(kIntMaxValue)), true);
  ExpectShouldRead(Expressions::LessThanOrEqual("id", Literal::Long(kIntMaxValue + 1)),
                   true);
}

TEST_F(StrictMetricsEvaluatorMigratedTest, IntegerGt) {
  ExpectShouldRead(Expressions::GreaterThan("id", Literal::Long(kIntMaxValue)), false);
  ExpectShouldRead(Expressions::GreaterThan("id", Literal::Long(kIntMaxValue - 1)),
                   false);
  ExpectShouldRead(Expressions::GreaterThan("id", Literal::Long(kIntMinValue)), false);
  ExpectShouldRead(Expressions::GreaterThan("id", Literal::Long(kIntMinValue - 1)), true);
}

TEST_F(StrictMetricsEvaluatorMigratedTest, IntegerGtEq) {
  ExpectShouldRead(Expressions::GreaterThanOrEqual("id", Literal::Long(kIntMaxValue + 1)),
                   false);
  ExpectShouldRead(Expressions::GreaterThanOrEqual("id", Literal::Long(kIntMaxValue)),
                   false);
  ExpectShouldRead(Expressions::GreaterThanOrEqual("id", Literal::Long(kIntMinValue + 1)),
                   false);
  ExpectShouldRead(Expressions::GreaterThanOrEqual("id", Literal::Long(kIntMinValue)),
                   true);
}

TEST_F(StrictMetricsEvaluatorMigratedTest, IntegerEq) {
  ExpectShouldRead(Expressions::Equal("id", Literal::Long(kIntMinValue - 25)), false);
  ExpectShouldRead(Expressions::Equal("id", Literal::Long(kIntMinValue)), false);
  ExpectShouldRead(Expressions::Equal("id", Literal::Long(kIntMaxValue - 4)), false);
  ExpectShouldRead(Expressions::Equal("id", Literal::Long(kIntMaxValue)), false);
  ExpectShouldRead(Expressions::Equal("id", Literal::Long(kIntMaxValue + 1)), false);
  ExpectShouldRead(Expressions::Equal("always_5", Literal::Long(kIntMinValue - 25)),
                   true);
}

TEST_F(StrictMetricsEvaluatorMigratedTest, IntegerNotEq) {
  ExpectShouldRead(Expressions::NotEqual("id", Literal::Long(kIntMinValue - 25)), true);
  ExpectShouldRead(Expressions::NotEqual("id", Literal::Long(kIntMinValue - 1)), true);
  ExpectShouldRead(Expressions::NotEqual("id", Literal::Long(kIntMinValue)), false);
  ExpectShouldRead(Expressions::NotEqual("id", Literal::Long(kIntMaxValue - 4)), false);
  ExpectShouldRead(Expressions::NotEqual("id", Literal::Long(kIntMaxValue)), false);
  ExpectShouldRead(Expressions::NotEqual("id", Literal::Long(kIntMaxValue + 1)), true);
  ExpectShouldRead(Expressions::NotEqual("id", Literal::Long(kIntMaxValue + 6)), true);
}

TEST_F(StrictMetricsEvaluatorMigratedTest, IntegerNotEqRewritten) {
  ExpectShouldRead(
      Expressions::Not(Expressions::Equal("id", Literal::Long(kIntMinValue - 25))), true);
  ExpectShouldRead(
      Expressions::Not(Expressions::Equal("id", Literal::Long(kIntMinValue - 1))), true);
  ExpectShouldRead(
      Expressions::Not(Expressions::Equal("id", Literal::Long(kIntMinValue))), false);
  ExpectShouldRead(
      Expressions::Not(Expressions::Equal("id", Literal::Long(kIntMaxValue - 4))), false);
  ExpectShouldRead(
      Expressions::Not(Expressions::Equal("id", Literal::Long(kIntMaxValue))), false);
  ExpectShouldRead(
      Expressions::Not(Expressions::Equal("id", Literal::Long(kIntMaxValue + 1))), true);
  ExpectShouldRead(
      Expressions::Not(Expressions::Equal("id", Literal::Long(kIntMaxValue + 6))), true);
}

TEST_F(StrictMetricsEvaluatorMigratedTest, IntegerIn) {
  ExpectShouldRead(Expressions::In("id", {Literal::Long(kIntMinValue - 25),
                                          Literal::Long(kIntMinValue - 24)}),
                   false);
  ExpectShouldRead(Expressions::In("id", {Literal::Long(kIntMinValue - 1),
                                          Literal::Long(kIntMinValue)}),
                   false);
  ExpectShouldRead(Expressions::In("id", {Literal::Long(kIntMaxValue - 4),
                                          Literal::Long(kIntMaxValue - 3)}),
                   false);
  ExpectShouldRead(Expressions::In("id", {Literal::Long(kIntMaxValue),
                                          Literal::Long(kIntMaxValue + 1)}),
                   false);
  ExpectShouldRead(Expressions::In("id", {Literal::Long(kIntMaxValue + 1),
                                          Literal::Long(kIntMaxValue + 2)}),
                   false);
  ExpectShouldRead(Expressions::In("always_5", {Literal::Long(5), Literal::Long(6)}),
                   true);
  ExpectShouldRead(
      Expressions::In("all_nulls", {Literal::String("abc"), Literal::String("def")}),
      false);
  ExpectShouldRead(
      Expressions::In("some_nulls", {Literal::String("abc"), Literal::String("def")}),
      false, file_with_equal_bounds_);
  ExpectShouldRead(
      Expressions::In("no_nulls", {Literal::String("abc"), Literal::String("def")}),
      false);
}

TEST_F(StrictMetricsEvaluatorMigratedTest, IntegerNotIn) {
  ExpectShouldRead(Expressions::NotIn("id", {Literal::Long(kIntMinValue - 25),
                                             Literal::Long(kIntMinValue - 24)}),
                   true);
  ExpectShouldRead(Expressions::NotIn("id", {Literal::Long(kIntMinValue - 1),
                                             Literal::Long(kIntMinValue)}),
                   false);
  ExpectShouldRead(Expressions::NotIn("id", {Literal::Long(kIntMaxValue - 4),
                                             Literal::Long(kIntMaxValue - 3)}),
                   false);
  ExpectShouldRead(Expressions::NotIn("id", {Literal::Long(kIntMaxValue),
                                             Literal::Long(kIntMaxValue + 1)}),
                   false);
  ExpectShouldRead(Expressions::NotIn("id", {Literal::Long(kIntMaxValue + 1),
                                             Literal::Long(kIntMaxValue + 2)}),
                   true);
  ExpectShouldRead(Expressions::NotIn("always_5", {Literal::Long(5), Literal::Long(6)}),
                   false);
  ExpectShouldRead(
      Expressions::NotIn("all_nulls", {Literal::String("abc"), Literal::String("def")}),
      true);
  ExpectShouldRead(
      Expressions::NotIn("some_nulls", {Literal::String("abc"), Literal::String("def")}),
      true, file_with_equal_bounds_);
  ExpectShouldRead(
      Expressions::NotIn("no_nulls", {Literal::String("abc"), Literal::String("def")}),
      false);
}

TEST_F(StrictMetricsEvaluatorMigratedTest, EvaluateOnNestedColumnWithoutStats) {
  ExpectShouldRead(Expressions::GreaterThanOrEqual("struct.nested_col_no_stats",
                                                   Literal::Long(kIntMinValue)),
                   false);
  ExpectShouldRead(Expressions::LessThanOrEqual("struct.nested_col_no_stats",
                                                Literal::Long(kIntMaxValue)),
                   false);
  ExpectShouldRead(Expressions::IsNull("struct.nested_col_no_stats"), false);
  ExpectShouldRead(Expressions::NotNull("struct.nested_col_no_stats"), false);
}

TEST_F(StrictMetricsEvaluatorMigratedTest, EvaluateOnNestedColumnWithStats) {
  ExpectShouldRead(Expressions::GreaterThanOrEqual("struct.nested_col_with_stats",
                                                   Literal::Long(kIntMinValue)),
                   false);
  ExpectShouldRead(Expressions::LessThanOrEqual("struct.nested_col_with_stats",
                                                Literal::Long(kIntMaxValue)),
                   false);
  ExpectShouldRead(Expressions::IsNull("struct.nested_col_with_stats"), false);
  ExpectShouldRead(Expressions::NotNull("struct.nested_col_with_stats"), false);
}

TEST_F(StrictMetricsEvaluatorMigratedTest, StartsWithPrefixBoundsEvaluatesAsExpected) {
  struct PrefixCase {
    const char* prefix;
    bool expected;
  };

  const std::vector<PrefixCase> cases = {
      {.prefix = "a", .expected = true},        // both bounds match.
      {.prefix = "ab", .expected = true},       // both bounds match.
      {.prefix = "abc", .expected = false},     // only lower bound matches.
      {.prefix = "abd", .expected = false},     // only upper bound matches.
      {.prefix = "zzz", .expected = false},     // neither bound matches.
      {.prefix = "abcdef", .expected = false},  // prefix longer than bounds.
      {.prefix = "", .expected = true},         // empty prefix.
  };

  for (const auto& [prefix, expected] : cases) {
    SCOPED_TRACE(prefix);
    ExpectShouldRead(Expressions::StartsWith("required", prefix), expected, string_file_);
  }
}

TEST_F(StrictMetricsEvaluatorMigratedTest, StartsWithDoesNotMatchWhenStatsMissing) {
  ExpectShouldRead(Expressions::StartsWith("required", "a"), false);
  ExpectShouldRead(Expressions::StartsWith("required", ""), false);
}

TEST_F(StrictMetricsEvaluatorMigratedTest, StartsWithDoesNotMatchWhenSingleBoundMissing) {
  auto lower_only = std::make_shared<DataFile>(*string_file_);
  lower_only->upper_bounds.clear();
  ExpectShouldRead(Expressions::StartsWith("required", "ab"), false, lower_only);

  auto upper_only = std::make_shared<DataFile>(*string_file_);
  upper_only->lower_bounds.clear();
  ExpectShouldRead(Expressions::StartsWith("required", "ab"), false, upper_only);
}

TEST_F(StrictMetricsEvaluatorMigratedTest, StartsWithDoesNotMatchForAllNullColumn) {
  ExpectShouldRead(Expressions::StartsWith("all_nulls", "a"), false);
}

TEST_F(StrictMetricsEvaluatorMigratedTest, StartsWithDoesNotMatchWhenColumnHasSomeNulls) {
  ExpectShouldRead(Expressions::StartsWith("some_nulls", "b"), false, file_with_bounds_);
  // Bounds are equal ["bbb", "bbb"], but the column still has nulls.
  ExpectShouldRead(Expressions::StartsWith("some_nulls", "b"), false,
                   file_with_equal_bounds_);
  ExpectShouldRead(Expressions::StartsWith("some_nulls", ""), false,
                   file_with_equal_bounds_);
}

TEST_F(StrictMetricsEvaluatorMigratedTest, StartsWithOptionalColumnNullCounts) {
  struct NullCountCase {
    std::optional<int64_t> null_count;
    bool expected;
  };

  const std::vector<NullCountCase> cases = {
      {.null_count = 0L, .expected = true},
      {.null_count = 1L, .expected = false},
      {.null_count = std::nullopt,
       .expected = false},  // also check if null count is not set.
  };

  auto file = std::make_shared<DataFile>();
  file->file_path = "optional_string.parquet";
  file->file_format = FileFormatType::kParquet;
  file->record_count = 50;
  file->value_counts = {{6, 50L}};
  file->lower_bounds = {{6, Literal::String("abc").Serialize().value()}};
  file->upper_bounds = {{6, Literal::String("abd").Serialize().value()}};

  for (const auto& [null_count, expected] : cases) {
    SCOPED_TRACE(null_count.has_value() ? std::to_string(*null_count) : "missing");
    file->null_value_counts.clear();
    if (null_count.has_value()) {
      file->null_value_counts[6] = *null_count;
    }
    ExpectShouldRead(Expressions::StartsWith("no_nulls", "ab"), expected, file);
  }
}

TEST_F(StrictMetricsEvaluatorMigratedTest, StartsWithDoesNotMatchForNestedColumn) {
  ExpectShouldRead(Expressions::StartsWith("struct.nested_string_col", "a"), false);

  auto nested_with_stats = std::make_shared<DataFile>(*file_);
  nested_with_stats->value_counts[18] = 50L;
  nested_with_stats->null_value_counts[18] = 0L;
  nested_with_stats->lower_bounds[18] = Literal::String("abc").Serialize().value();
  nested_with_stats->upper_bounds[18] = Literal::String("abd").Serialize().value();
  ExpectShouldRead(Expressions::StartsWith("struct.nested_string_col", "ab"), false,
                   nested_with_stats);
}

TEST_F(StrictMetricsEvaluatorMigratedTest, StartsWithDoesNotMatchForTransformTerm) {
  // Truncate is a transform, not a direct column ref, so bounds cannot be used.
  ExpectShouldRead(
      Expressions::StartsWith<BoundTransform>(Expressions::Truncate("required", 2), "ab"),
      false, string_file_);
}

TEST_F(StrictMetricsEvaluatorMigratedTest, StartsWithEvaluatesNegatedNotStartsWith) {
  // Not(NotStartsWith) gets rewritten to StartsWith before evaluation.
  ExpectShouldRead(Expressions::Not(Expressions::NotStartsWith("required", "ab")), true,
                   string_file_);
  ExpectShouldRead(Expressions::Not(Expressions::NotStartsWith("required", "abc")), false,
                   string_file_);
}

TEST_F(StrictMetricsEvaluatorMigratedTest, StartsWithMatchesMultibyteUtf8Prefix) {
  // String bounds use UTF-8, verify comparing multibyte prefixes works.
  const std::string e_accent = "\xC3\xA9";                     // U+00E9
  const std::string grinning_face_emoji = "\xF0\x9F\x98\x80";  // U+1F600

  auto utf8_file = std::make_shared<DataFile>();
  utf8_file->file_path = "utf8_file.parquet";
  utf8_file->file_format = FileFormatType::kParquet;
  utf8_file->record_count = 50;
  utf8_file->value_counts = {{3, 50L}};
  utf8_file->lower_bounds = {{3, Literal::String(e_accent + "a").Serialize().value()}};
  utf8_file->upper_bounds = {{3, Literal::String(e_accent + "b").Serialize().value()}};

  ExpectShouldRead(Expressions::StartsWith("required", e_accent), true, utf8_file);
  // Only lower bound matches e_accent + "a"; emoji does not match either bound.
  ExpectShouldRead(Expressions::StartsWith("required", e_accent + "a"), false, utf8_file);
  ExpectShouldRead(Expressions::StartsWith("required", grinning_face_emoji), false,
                   utf8_file);
}

TEST_F(StrictMetricsEvaluatorMigratedTest, StartsWithRejectsNonStringColumnOnBind) {
  auto result =
      StrictMetricsEvaluator::Make(Expressions::StartsWith("id", "ab"), schema_);
  EXPECT_THAT(result, IsError(ErrorKind::kInvalidExpression));
}

TEST_F(StrictMetricsEvaluatorMigratedTest, StartsWithRejectsNonStringLiteralOnBind) {
  auto result = StrictMetricsEvaluator::Make(
      Expressions::Predicate(Expression::Operation::kStartsWith, "required",
                             Literal::Int(123)),
      schema_);
  EXPECT_FALSE(result.has_value());
}

TEST_F(StrictMetricsEvaluatorMigratedTest, StartsWithRejectsNullLiteralOnBind) {
  auto result = StrictMetricsEvaluator::Make(
      Expressions::Predicate(Expression::Operation::kStartsWith, "required",
                             Literal::Null(string())),
      schema_);
  EXPECT_THAT(result, IsError(ErrorKind::kInvalidExpression));
}

TEST_F(StrictMetricsEvaluatorMigratedTest, NotStartsWithPrefixBounds) {
  struct PrefixCase {
    const char* prefix;
    bool expected;
  };

  // string_file_ has required column 3 with bounds ["abc", "abd"].
  const std::vector<PrefixCase> cases = {
      {.prefix = "aaa", .expected = true},      // lower > prefix, no prefix match.
      {.prefix = "zzz", .expected = true},      // upper < prefix.
      {.prefix = "a", .expected = false},       // both bounds start with prefix.
      {.prefix = "ab", .expected = false},      // both bounds start with prefix (> it).
      {.prefix = "abc", .expected = false},     // lower == prefix.
      {.prefix = "abd", .expected = false},     // upper == prefix.
      {.prefix = "abcd", .expected = false},    // lower is proper prefix of prefix.
      {.prefix = "abde", .expected = true},     // upper is proper prefix (< prefix).
      {.prefix = "aaaaaaa", .expected = true},  // long prefix below lower bound.
      {.prefix = "zzzzzzz", .expected = true},  // long prefix above upper bound.
      {.prefix = "abcdef", .expected = false},  // long prefix within bound range.
      {.prefix = "", .expected = false},        // all non-null strings start with "".
  };
  for (const auto& [prefix, expected] : cases) {
    SCOPED_TRACE(prefix);
    ExpectShouldRead(Expressions::NotStartsWith("required", prefix), expected,
                     string_file_);
  }

  // Wider range ["aa", "dC"]: includes "d" where only upper starts with prefix.
  auto wider = std::make_shared<DataFile>(*string_file_);
  wider->lower_bounds[3] = Literal::String("aa").Serialize().value();
  wider->upper_bounds[3] = Literal::String("dC").Serialize().value();
  ExpectShouldRead(Expressions::NotStartsWith("required", "A"), true, wider);
  ExpectShouldRead(Expressions::NotStartsWith("required", "e"), true, wider);
  ExpectShouldRead(Expressions::NotStartsWith("required", "dD"), true, wider);
  ExpectShouldRead(Expressions::NotStartsWith("required", "a"), false, wider);
  ExpectShouldRead(Expressions::NotStartsWith("required", "c"), false, wider);
  ExpectShouldRead(Expressions::NotStartsWith("required", "d"), false, wider);

  // Writer-truncated upper bound: "abcd" truncated to 2 chars increments to "ac".
  auto truncated = std::make_shared<DataFile>(*string_file_);
  truncated->lower_bounds[3] = Literal::String("aa").Serialize().value();
  truncated->upper_bounds[3] = Literal::String("ac").Serialize().value();
  ExpectShouldRead(Expressions::NotStartsWith("required", "abc"), false, truncated);
  ExpectShouldRead(Expressions::NotStartsWith("required", "ad"), true, truncated);
}

TEST_F(StrictMetricsEvaluatorMigratedTest, NotStartsWithMissingOrSingleBound) {
  // Missing both bounds.
  ExpectShouldRead(Expressions::NotStartsWith("required", "a"), false);
  ExpectShouldRead(Expressions::NotStartsWith("required", ""), false);

  // Lower bound only ("abc"): still matches when lower > prefix without prefix match.
  auto lower_only = std::make_shared<DataFile>(*string_file_);
  lower_only->upper_bounds.clear();
  ExpectShouldRead(Expressions::NotStartsWith("required", "aaa"), true, lower_only);
  ExpectShouldRead(Expressions::NotStartsWith("required", "ab"), false, lower_only);
  ExpectShouldRead(Expressions::NotStartsWith("required", "zzz"), false, lower_only);

  // Upper bound only ("abd"): still matches when upper < prefix.
  auto upper_only = std::make_shared<DataFile>(*string_file_);
  upper_only->lower_bounds.clear();
  ExpectShouldRead(Expressions::NotStartsWith("required", "zzz"), true, upper_only);
  ExpectShouldRead(Expressions::NotStartsWith("required", "abde"), true, upper_only);
  ExpectShouldRead(Expressions::NotStartsWith("required", "ab"), false, upper_only);
  ExpectShouldRead(Expressions::NotStartsWith("required", "aaa"), false, upper_only);
}

TEST_F(StrictMetricsEvaluatorMigratedTest, NotStartsWithNulls) {
  // All-null column satisfies NotStartsWith (even for empty prefix).
  ExpectShouldRead(Expressions::NotStartsWith("all_nulls", "a"), true);
  ExpectShouldRead(Expressions::NotStartsWith("all_nulls", ""), true);

  // Mixed nulls with bounds ["bbb", "eee"] (10 nulls).
  ExpectShouldRead(Expressions::NotStartsWith("some_nulls", "aaa"), true,
                   file_with_bounds_);
  ExpectShouldRead(Expressions::NotStartsWith("some_nulls", "zzz"), true,
                   file_with_bounds_);
  ExpectShouldRead(Expressions::NotStartsWith("some_nulls", "bbb"), false,
                   file_with_bounds_);
  ExpectShouldRead(Expressions::NotStartsWith("some_nulls", "ccc"), false,
                   file_with_bounds_);
  ExpectShouldRead(Expressions::NotStartsWith("some_nulls", ""), false,
                   file_with_bounds_);

  // Mixed nulls with equal bounds ["bbb", "bbb"] (10 nulls).
  ExpectShouldRead(Expressions::NotStartsWith("some_nulls", "bbb"), false,
                   file_with_equal_bounds_);
  ExpectShouldRead(Expressions::NotStartsWith("some_nulls", "aaa"), true,
                   file_with_equal_bounds_);
  ExpectShouldRead(Expressions::NotStartsWith("some_nulls", "zzz"), true,
                   file_with_equal_bounds_);
  ExpectShouldRead(Expressions::NotStartsWith("some_nulls", "bbba"), true,
                   file_with_equal_bounds_);

  // Optional column with missing null_value_counts still matches outside bounds.
  auto optional_no_null_count = std::make_shared<DataFile>(*file_with_bounds_);
  optional_no_null_count->null_value_counts.clear();
  ExpectShouldRead(Expressions::NotStartsWith("some_nulls", "aaa"), true,
                   optional_no_null_count);
  ExpectShouldRead(Expressions::NotStartsWith("some_nulls", "zzz"), true,
                   optional_no_null_count);
  ExpectShouldRead(Expressions::NotStartsWith("some_nulls", "bbb"), false,
                   optional_no_null_count);
}

TEST_F(StrictMetricsEvaluatorMigratedTest, NotStartsWithUnsupportedTerms) {
  // Nested column: rejected without stats, with stats, and even when all nulls.
  ExpectShouldRead(Expressions::NotStartsWith("struct.nested_string_col", "a"), false);

  auto nested_with_stats = std::make_shared<DataFile>(*file_);
  nested_with_stats->value_counts[18] = 50L;
  nested_with_stats->null_value_counts[18] = 0L;
  nested_with_stats->lower_bounds[18] = Literal::String("abc").Serialize().value();
  nested_with_stats->upper_bounds[18] = Literal::String("abd").Serialize().value();
  ExpectShouldRead(Expressions::NotStartsWith("struct.nested_string_col", "zzz"), false,
                   nested_with_stats);
  ExpectShouldRead(Expressions::NotStartsWith("struct.nested_string_col", "aaa"), false,
                   nested_with_stats);

  auto nested_all_nulls = std::make_shared<DataFile>(*file_);
  nested_all_nulls->value_counts[18] = 50L;
  nested_all_nulls->null_value_counts[18] = 50L;
  ExpectShouldRead(Expressions::NotStartsWith("struct.nested_string_col", "a"), false,
                   nested_all_nulls);

  // Transform term: Truncate is not a direct column reference.
  ExpectShouldRead(Expressions::NotStartsWith<BoundTransform>(
                       Expressions::Truncate("required", 2), "zzz"),
                   false, string_file_);
}

TEST_F(StrictMetricsEvaluatorMigratedTest, NotStartsWithEvaluatesNegatedStartsWith) {
  // Not(StartsWith) gets rewritten to NotStartsWith before evaluation.
  ExpectShouldRead(Expressions::Not(Expressions::StartsWith("required", "aaa")), true,
                   string_file_);
  ExpectShouldRead(Expressions::Not(Expressions::StartsWith("required", "zzz")), true,
                   string_file_);
  ExpectShouldRead(Expressions::Not(Expressions::StartsWith("required", "ab")), false,
                   string_file_);
}

TEST_F(StrictMetricsEvaluatorMigratedTest, NotStartsWithMultibyteUtf8) {
  const std::string e_grave = "\xC3\xA8";                      // U+00E8
  const std::string e_accent = "\xC3\xA9";                     // U+00E9
  const std::string e_circumflex = "\xC3\xAA";                 // U+00EA
  const std::string grinning_face_emoji = "\xF0\x9F\x98\x80";  // U+1F600

  auto utf8_file = std::make_shared<DataFile>(*string_file_);
  utf8_file->lower_bounds[3] = Literal::String(e_accent + "a").Serialize().value();
  utf8_file->upper_bounds[3] = Literal::String(e_accent + "b").Serialize().value();

  // Bounds are above "z" (0x7A < 0xC3) and e_grave (U+00E8 < U+00E9).
  ExpectShouldRead(Expressions::NotStartsWith("required", "z"), true, utf8_file);
  ExpectShouldRead(Expressions::NotStartsWith("required", e_grave), true, utf8_file);
  // Bounds are below e_circumflex (U+00EA > U+00E9) and emoji (U+1F600 > U+00E9).
  ExpectShouldRead(Expressions::NotStartsWith("required", e_circumflex), true, utf8_file);
  ExpectShouldRead(Expressions::NotStartsWith("required", grinning_face_emoji), true,
                   utf8_file);
  // Bounds overlap e_accent and e_accent + "a".
  ExpectShouldRead(Expressions::NotStartsWith("required", e_accent), false, utf8_file);
  ExpectShouldRead(Expressions::NotStartsWith("required", e_accent + "a"), false,
                   utf8_file);
}

TEST_F(StrictMetricsEvaluatorMigratedTest, NotStartsWithRejectsInvalidBind) {
  EXPECT_THAT(
      StrictMetricsEvaluator::Make(Expressions::NotStartsWith("id", "ab"), schema_),
      IsError(ErrorKind::kInvalidExpression));
  EXPECT_FALSE(StrictMetricsEvaluator::Make(
                   Expressions::Predicate(Expression::Operation::kNotStartsWith,
                                          "required", Literal::Int(123)),
                   schema_)
                   .has_value());
  EXPECT_THAT(StrictMetricsEvaluator::Make(
                  Expressions::Predicate(Expression::Operation::kNotStartsWith,
                                         "required", Literal::Null(string())),
                  schema_),
              IsError(ErrorKind::kInvalidExpression));
}

TEST_F(StrictMetricsEvaluatorMigratedTest, NegativeNaNUpperBound) {
  const float float_nan = std::numeric_limits<float>::quiet_NaN();
  const double double_nan = std::numeric_limits<double>::quiet_NaN();

  auto make_file = [](int32_t id, std::optional<Literal> lower, const Literal& upper) {
    auto file = std::make_shared<DataFile>();
    file->record_count = 50;
    file->value_counts = {{id, 50L}};
    file->null_value_counts = {{id, 0L}};
    file->nan_value_counts = {{id, 0L}};
    if (lower) {
      file->lower_bounds = {{id, lower->Serialize().value()}};
    }
    file->upper_bounds = {{id, upper.Serialize().value()}};
    return file;
  };

  // Both bounds -NaN, missing lower, and lower=10 with upper=-NaN must not match 50.
  for (const auto& lower : std::vector<std::optional<Literal>>{
           Literal::Float(-float_nan), std::nullopt, Literal::Float(10.0F)}) {
    auto file = make_file(10, lower, Literal::Float(-float_nan));
    ExpectShouldRead(Expressions::LessThan("no_nans", Literal::Float(50.0F)),
                     kRowsMightNotMatch, file);
    ExpectShouldRead(Expressions::LessThanOrEqual("no_nans", Literal::Float(50.0F)),
                     kRowsMightNotMatch, file);
    ExpectShouldRead(Expressions::NotEqual("no_nans", Literal::Float(50.0F)),
                     kRowsMightNotMatch, file);
    ExpectShouldRead(
        Expressions::NotIn("no_nans", {Literal::Float(50.0F), Literal::Float(60.0F)}),
        kRowsMightNotMatch, file);
  }
  for (const auto& lower : std::vector<std::optional<Literal>>{
           Literal::Double(-double_nan), std::nullopt, Literal::Double(10.0)}) {
    auto file = make_file(14, lower, Literal::Double(-double_nan));
    ExpectShouldRead(Expressions::LessThan("no_nan_stats", Literal::Double(50.0)),
                     kRowsMightNotMatch, file);
    ExpectShouldRead(Expressions::LessThanOrEqual("no_nan_stats", Literal::Double(50.0)),
                     kRowsMightNotMatch, file);
    ExpectShouldRead(Expressions::NotEqual("no_nan_stats", Literal::Double(50.0)),
                     kRowsMightNotMatch, file);
    ExpectShouldRead(Expressions::NotIn("no_nan_stats",
                                        {Literal::Double(50.0), Literal::Double(60.0)}),
                     kRowsMightNotMatch, file);
  }

  // With lower=10 and NaN upper, NotIn still use lower unless the set contains NaN.
  for (double upper : {double_nan, -double_nan}) {
    auto file = make_file(14, Literal::Double(10.0), Literal::Double(upper));
    ExpectShouldRead(
        Expressions::NotIn("no_nan_stats", {Literal::Double(1.0), Literal::Double(2.0)}),
        kRowsMustMatch, file);
    ExpectShouldRead(Expressions::NotIn("no_nan_stats", {Literal::Double(1.0),
                                                         Literal::Double(double_nan)}),
                     kRowsMightNotMatch, file);
    ExpectShouldRead(Expressions::NotIn("no_nan_stats", {Literal::Double(1.0),
                                                         Literal::Double(-double_nan)}),
                     kRowsMightNotMatch, file);
  }
}

TEST(StrictMetricsEvaluatorRegressionTest, MissingNullCountForField) {
  // Field 14 (no_nan_stats, float64, optional) has bounds and value_counts but is
  // missing from null_value_counts. The evaluator must conservatively assume nulls
  // may exist and return kRowsMightNotMatch for comparison operators.
  auto schema = std::make_shared<Schema>(
      std::vector<SchemaField>{
          SchemaField::MakeOptional(14, "no_nan_stats", float64()),
      },
      /*schema_id=*/0);

  auto data_file = std::make_shared<DataFile>();
  data_file->file_path = "null_test.parquet";
  data_file->file_format = FileFormatType::kParquet;
  data_file->record_count = 50;
  data_file->value_counts = {{14, 50L}};
  data_file->null_value_counts = {{4, 0L}, {5, 0L}};
  data_file->nan_value_counts = {{14, 0L}};
  data_file->lower_bounds = {{14, Literal::Double(1.0).Serialize().value()}};
  data_file->upper_bounds = {{14, Literal::Double(100.0).Serialize().value()}};

  auto evaluate = [&](const std::shared_ptr<Expression>& expr) {
    ICEBERG_UNWRAP_OR_FAIL(auto eval, StrictMetricsEvaluator::Make(expr, schema, true));
    ICEBERG_UNWRAP_OR_FAIL(auto result, eval->Evaluate(*data_file));
    EXPECT_EQ(result, kRowsMightNotMatch) << expr->ToString();
  };

  evaluate(Expressions::LessThan("no_nan_stats", Literal::Double(200.0)));
  evaluate(Expressions::LessThanOrEqual("no_nan_stats", Literal::Double(200.0)));
  evaluate(Expressions::GreaterThan("no_nan_stats", Literal::Double(-1.0)));
  evaluate(Expressions::GreaterThanOrEqual("no_nan_stats", Literal::Double(-1.0)));
  evaluate(Expressions::Equal("no_nan_stats", Literal::Double(50.0)));
}

TEST(StrictMetricsEvaluatorRegressionTest, MissingNanCountForField) {
  // Field 14 (no_nan_stats, float64, optional) is missing from nan_value_counts.
  // For a floating-point field, the evaluator must conservatively assume NaNs may
  // exist and return kRowsMightNotMatch for comparison operators.
  auto schema = std::make_shared<Schema>(
      std::vector<SchemaField>{
          SchemaField::MakeOptional(14, "no_nan_stats", float64()),
      },
      /*schema_id=*/0);

  auto data_file = std::make_shared<DataFile>();
  data_file->file_path = "nan_test.parquet";
  data_file->file_format = FileFormatType::kParquet;
  data_file->record_count = 50;
  data_file->value_counts = {{14, 50L}};
  data_file->null_value_counts = {{14, 0L}};
  data_file->nan_value_counts = {{8, 0L}};
  data_file->lower_bounds = {{14, Literal::Double(1.0).Serialize().value()}};
  data_file->upper_bounds = {{14, Literal::Double(100.0).Serialize().value()}};

  auto evaluate = [&](const std::shared_ptr<Expression>& expr) {
    ICEBERG_UNWRAP_OR_FAIL(auto eval, StrictMetricsEvaluator::Make(expr, schema, true));
    ICEBERG_UNWRAP_OR_FAIL(auto result, eval->Evaluate(*data_file));
    EXPECT_EQ(result, kRowsMightNotMatch) << expr->ToString();
  };

  evaluate(Expressions::LessThan("no_nan_stats", Literal::Double(200.0)));
  evaluate(Expressions::GreaterThan("no_nan_stats", Literal::Double(-1.0)));
}

TEST(StrictMetricsEvaluatorRegressionTest, NotInWithMissingLowerBound) {
  auto schema = std::make_shared<Schema>(
      std::vector<SchemaField>{SchemaField::MakeRequired(1, "id", int32())},
      /*schema_id=*/0);

  auto data_file = std::make_shared<DataFile>();
  data_file->file_path = "missing_lower_bound.parquet";
  data_file->file_format = FileFormatType::kParquet;
  data_file->record_count = 1;
  data_file->value_counts = {{1, 1L}};
  data_file->null_value_counts = {{1, 0L}};
  data_file->upper_bounds = {{1, Literal::Int(50).Serialize().value()}};

  auto expect_eval = [&](const std::shared_ptr<Expression>& expr, bool expected) {
    ICEBERG_UNWRAP_OR_FAIL(auto eval, StrictMetricsEvaluator::Make(expr, schema, true));
    ICEBERG_UNWRAP_OR_FAIL(auto result, eval->Evaluate(*data_file));
    EXPECT_EQ(result, expected) << expr->ToString();
  };

  // Lower bound is absent (unbounded below), so any literal <= 50 may exist in the file.
  expect_eval(Expressions::NotIn("id", {Literal::Int(40), Literal::Int(50)}),
              kRowsMightNotMatch);
  expect_eval(Expressions::NotIn("id", {Literal::Int(20), Literal::Int(30)}),
              kRowsMightNotMatch);
  expect_eval(Expressions::NotIn("id", {Literal::Int(50), Literal::Int(70)}),
              kRowsMightNotMatch);
  // All literals are strictly above upper_bound, so no row can be in the set.
  expect_eval(Expressions::NotIn("id", {Literal::Int(51), Literal::Int(70)}),
              kRowsMustMatch);
}

TEST(StrictMetricsEvaluatorRegressionTest, NotInWithPromotedDateUpperBound) {
  auto schema = std::make_shared<Schema>(
      std::vector<SchemaField>{SchemaField::MakeRequired(1, "ts", timestamp())},
      /*schema_id=*/0);
  DataFile file;
  file.record_count = 1;
  file.null_value_counts = {{1, 0}};
  ICEBERG_UNWRAP_OR_FAIL(auto upper, Literal::Date(1).Serialize());
  file.upper_bounds = {{1, upper}};

  // The file may contain midnight on January 2, 1970.
  auto expr = Expressions::NotIn("ts", {Literal::Timestamp(internal::kMicrosPerDay),
                                        Literal::Timestamp(2 * internal::kMicrosPerDay)});
  ICEBERG_UNWRAP_OR_FAIL(auto eval, StrictMetricsEvaluator::Make(expr, schema, true));
  ICEBERG_UNWRAP_OR_FAIL(auto result, eval->Evaluate(file));
  EXPECT_EQ(result, kRowsMightNotMatch);
}

TEST(StrictMetricsEvaluatorRegressionTest, NotInWithOutOfRangeDateBound) {
  auto schema = std::make_shared<Schema>(
      std::vector<SchemaField>{SchemaField::MakeRequired(1, "ts", timestamp_ns())});
  ICEBERG_UNWRAP_OR_FAIL(auto epoch, Literal::Date(0).Serialize());
  ICEBERG_UNWRAP_OR_FAIL(auto loose_upper, Literal::Date(106752).Serialize());
  DataFile file{.record_count = 1,
                .lower_bounds = {{1, epoch}},
                .upper_bounds = {{1, loose_upper}}};

  auto expect_not_in = [&](int64_t first, int64_t second, bool expected) {
    auto expr = Expressions::NotIn(
        "ts", {Literal::TimestampNs(first), Literal::TimestampNs(second)});
    ICEBERG_UNWRAP_OR_FAIL(auto eval, StrictMetricsEvaluator::Make(expr, schema, true));
    ICEBERG_UNWRAP_OR_FAIL(auto result, eval->Evaluate(file));
    EXPECT_EQ(result, expected);
  };
  expect_not_in(0, 1, kRowsMightNotMatch);
  expect_not_in(-2, -1, kRowsMustMatch);  // The lower bound is still usable.
}

TEST(StrictMetricsEvaluatorRegressionTest, NotInWithMissingUpperBound) {
  auto schema = std::make_shared<Schema>(
      std::vector<SchemaField>{SchemaField::MakeRequired(1, "id", int32())},
      /*schema_id=*/0);

  auto data_file = std::make_shared<DataFile>();
  data_file->file_path = "missing_upper_bound.parquet";
  data_file->file_format = FileFormatType::kParquet;
  data_file->record_count = 1;
  data_file->value_counts = {{1, 1L}};
  data_file->null_value_counts = {{1, 0L}};
  data_file->lower_bounds = {{1, Literal::Int(50).Serialize().value()}};

  auto expect_eval = [&](const std::shared_ptr<Expression>& expr, bool expected) {
    ICEBERG_UNWRAP_OR_FAIL(auto eval, StrictMetricsEvaluator::Make(expr, schema, true));
    ICEBERG_UNWRAP_OR_FAIL(auto result, eval->Evaluate(*data_file));
    EXPECT_EQ(result, expected) << expr->ToString();
  };

  // Upper bound is absent (unbounded above), so any literal >= 50 may exist in the file.
  expect_eval(Expressions::NotIn("id", {Literal::Int(50), Literal::Int(60)}),
              kRowsMightNotMatch);
  expect_eval(Expressions::NotIn("id", {Literal::Int(30), Literal::Int(50)}),
              kRowsMightNotMatch);
  // All literals are strictly below lower_bound, so no row can be in the set.
  expect_eval(Expressions::NotIn("id", {Literal::Int(20), Literal::Int(49)}),
              kRowsMustMatch);
}

TEST(StrictMetricsEvaluatorRegressionTest, NotInWithMissingBounds) {
  auto schema = std::make_shared<Schema>(
      std::vector<SchemaField>{SchemaField::MakeRequired(1, "id", int32())},
      /*schema_id=*/0);

  auto data_file = std::make_shared<DataFile>();
  data_file->file_path = "missing_bounds.parquet";
  data_file->file_format = FileFormatType::kParquet;
  data_file->record_count = 1;
  data_file->value_counts = {{1, 1L}};
  data_file->null_value_counts = {{1, 0L}};

  ICEBERG_UNWRAP_OR_FAIL(
      auto eval,
      StrictMetricsEvaluator::Make(
          Expressions::NotIn("id", {Literal::Int(40), Literal::Int(50)}), schema, true));
  ICEBERG_UNWRAP_OR_FAIL(auto result, eval->Evaluate(*data_file));
  EXPECT_EQ(result, kRowsMightNotMatch);
}

}  // namespace iceberg
