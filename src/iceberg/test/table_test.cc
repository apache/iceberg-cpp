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

#include "iceberg/table.h"

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "iceberg/labels.h"
#include "iceberg/location_provider.h"
#include "iceberg/schema.h"
#include "iceberg/schema_field.h"
#include "iceberg/table_metadata.h"
#include "iceberg/test/matchers.h"
#include "iceberg/test/mock_catalog.h"
#include "iceberg/test/mock_io.h"
#include "iceberg/transaction.h"

namespace iceberg {

template <typename T>
struct TableTraits;

template <>
struct TableTraits<Table> {
  static constexpr bool kRefreshSupported = true;
  static constexpr bool kTransactionSupported = true;

  static Result<std::shared_ptr<Table>> Make(const TableIdentifier& ident,
                                             std::shared_ptr<TableMetadata> metadata,
                                             const std::string& location,
                                             std::shared_ptr<FileIO> io,
                                             std::shared_ptr<Catalog> catalog) {
    return Table::Make(ident, std::move(metadata), location, std::move(io),
                       std::move(catalog));
  }
};

template <>
struct TableTraits<StaticTable> {
  static constexpr bool kRefreshSupported = false;
  static constexpr bool kTransactionSupported = false;

  static Result<std::shared_ptr<StaticTable>> Make(
      const TableIdentifier& ident, std::shared_ptr<TableMetadata> metadata,
      const std::string& location, std::shared_ptr<FileIO> io, std::shared_ptr<Catalog>) {
    return StaticTable::Make(ident, std::move(metadata), location, std::move(io));
  }
};

template <>
struct TableTraits<StagedTable> {
  static constexpr bool kRefreshSupported = true;
  static constexpr bool kTransactionSupported = true;

  static Result<std::shared_ptr<StagedTable>> Make(
      const TableIdentifier& ident, std::shared_ptr<TableMetadata> metadata,
      const std::string& location, std::shared_ptr<FileIO> io,
      std::shared_ptr<Catalog> catalog) {
    return StagedTable::Make(ident, std::move(metadata), location, std::move(io),
                             std::move(catalog));
  }
};

template <typename T>
class TypedTableTest : public ::testing::Test {
 protected:
  using Traits = TableTraits<T>;

  void SetUp() override {
    io_ = std::make_shared<MockFileIO>();
    catalog_ = std::make_shared<MockCatalog>();

    auto schema = std::make_shared<Schema>(
        std::vector<SchemaField>{SchemaField::MakeRequired(1, "id", int64()),
                                 SchemaField::MakeOptional(2, "name", string())},
        1);
    metadata_ = std::make_shared<TableMetadata>(
        TableMetadata{.format_version = 2, .schemas = {schema}, .current_schema_id = 1});
  }

  Result<std::shared_ptr<T>> MakeTable(const std::string& name) {
    TableIdentifier ident{.ns = Namespace{.levels = {"db"}}, .name = name};
    return Traits::Make(ident, metadata_, "s3://bucket/meta.json", io_, catalog_);
  }

  std::shared_ptr<MockFileIO> io_;
  std::shared_ptr<MockCatalog> catalog_;
  std::shared_ptr<TableMetadata> metadata_;
};

using TableTypes = ::testing::Types<Table, StaticTable, StagedTable>;
TYPED_TEST_SUITE(TypedTableTest, TableTypes);

TYPED_TEST(TypedTableTest, BasicMetadata) {
  ICEBERG_UNWRAP_OR_FAIL(auto table, this->MakeTable("test_table"));

  EXPECT_EQ(table->name().name, "test_table");
  EXPECT_EQ(table->name().ns.levels, (std::vector<std::string>{"db"}));
  EXPECT_EQ(table->full_name(), "db.test_table");
  EXPECT_EQ(table->metadata()->format_version, 2);
  EXPECT_EQ(table->metadata()->schemas.size(), 1);
}

TYPED_TEST(TypedTableTest, Refresh) {
  using Traits = typename TestFixture::Traits;
  ICEBERG_UNWRAP_OR_FAIL(auto table, this->MakeTable("test_table"));

  if constexpr (Traits::kRefreshSupported) {
    if constexpr (std::is_same_v<TypeParam, Table>) {
      TableIdentifier ident{.ns = Namespace{.levels = {"db"}}, .name = "test_table"};
      ICEBERG_UNWRAP_OR_FAIL(auto refreshed,
                             Table::Make(ident, this->metadata_, "s3://bucket/meta2.json",
                                         this->io_, this->catalog_));
      EXPECT_CALL(*this->catalog_, LoadTable(::testing::_))
          .WillOnce(::testing::Return(refreshed));
    }
    EXPECT_THAT(table->Refresh(), IsOk());
    if constexpr (std::is_same_v<TypeParam, Table>) {
      EXPECT_EQ(table->metadata_file_location(), "s3://bucket/meta2.json");
    }
  } else {
    EXPECT_THAT(table->Refresh(), IsError(ErrorKind::kNotSupported));
  }
}

TEST(TableTest, RefreshRejectsRecreatedTable) {
  auto catalog = std::make_shared<MockCatalog>();
  auto io = std::make_shared<MockFileIO>();
  TableIdentifier ident{.ns = Namespace{{"db"}}, .name = "t"};
  auto metadata = std::make_shared<TableMetadata>();
  metadata->table_uuid = "original";
  ICEBERG_UNWRAP_OR_FAIL(auto table,
                         Table::Make(ident, metadata, "v1.json", io, catalog));
  auto replacement = std::make_shared<TableMetadata>();
  replacement->table_uuid = "replacement";
  ICEBERG_UNWRAP_OR_FAIL(auto refreshed,
                         Table::Make(ident, replacement, "v2.json", io, catalog));
  EXPECT_CALL(*catalog, LoadTable(ident)).WillOnce(::testing::Return(refreshed));

  EXPECT_THAT(table->Refresh(), IsError(ErrorKind::kValidationFailed));
  EXPECT_EQ(table->metadata(), metadata);
  EXPECT_EQ(table->metadata_file_location(), "v1.json");
}

TYPED_TEST(TypedTableTest, NewTransaction) {
  using Traits = typename TestFixture::Traits;
  ICEBERG_UNWRAP_OR_FAIL(auto table, this->MakeTable("test_table"));

  if constexpr (Traits::kTransactionSupported) {
    EXPECT_THAT(table->NewTransaction(), IsOk());
  } else {
    EXPECT_THAT(table->NewTransaction(), IsError(ErrorKind::kNotSupported));
  }
}

class TableLabelsTest : public ::testing::Test {
 protected:
  void SetUp() override {
    io_ = std::make_shared<MockFileIO>();
    catalog_ = std::make_shared<MockCatalog>();
    auto schema = std::make_shared<Schema>(
        std::vector<SchemaField>{SchemaField::MakeRequired(1, "id", int64())}, 1);
    metadata_ = std::make_shared<TableMetadata>(
        TableMetadata{.format_version = 2, .schemas = {schema}, .current_schema_id = 1});
  }

  const TableIdentifier ident_{.ns = Namespace{.levels = {"db"}}, .name = "t"};
  const Labels labels_{
      .object_labels = {{"owner", "team-a"}},
      .fields = {{.field_id = 1, .labels = {{"classification", "pii"}}}}};
  std::shared_ptr<MockFileIO> io_;
  std::shared_ptr<MockCatalog> catalog_;
  std::shared_ptr<TableMetadata> metadata_;
};

class TableLabelsRefreshTest : public TableLabelsTest,
                               public ::testing::WithParamInterface<bool> {};

TEST_P(TableLabelsRefreshTest, RefreshKeepsLabels) {
  const std::string metadata_location =
      GetParam() ? "s3://bucket/meta2.json" : "s3://bucket/meta.json";
  const Labels changed_labels{
      .object_labels = {{"owner", "team-b"}},
      .fields = {{.field_id = 1, .labels = {{"classification", "public"}}}}};
  for (const auto& refreshed_labels : {Labels{}, changed_labels}) {
    SCOPED_TRACE(refreshed_labels.empty() ? "Absent labels" : "Changed labels");
    ICEBERG_UNWRAP_OR_FAIL(
        auto table, Table::Make(ident_, metadata_, "s3://bucket/meta.json", io_, catalog_,
                                /*full_name=*/"", /*reporter=*/nullptr,
                                std::make_unique<Labels>(labels_)));
    ICEBERG_UNWRAP_OR_FAIL(
        auto refreshed, Table::Make(ident_, metadata_, metadata_location, io_, catalog_,
                                    /*full_name=*/"", /*reporter=*/nullptr,
                                    refreshed_labels.empty()
                                        ? nullptr
                                        : std::make_unique<Labels>(refreshed_labels)));
    EXPECT_CALL(*catalog_, LoadTable(::testing::_))
        .WillOnce(::testing::Return(refreshed));

    ASSERT_THAT(table->Refresh(), IsOk());

    EXPECT_EQ(table->metadata_file_location(), metadata_location);
    EXPECT_EQ(table->labels(), labels_);
  }
}

INSTANTIATE_TEST_SUITE_P(MetadataLocation, TableLabelsRefreshTest, ::testing::Bool(),
                         [](const ::testing::TestParamInfo<bool>& info) {
                           return info.param ? "Changed" : "Unchanged";
                         });

TEST_F(TableLabelsTest, EmptyTransactionKeepsLabels) {
  ICEBERG_UNWRAP_OR_FAIL(
      auto table, Table::Make(ident_, metadata_, "s3://bucket/meta.json", io_, catalog_,
                              /*full_name=*/"", /*reporter=*/nullptr,
                              std::make_unique<Labels>(labels_)));
  EXPECT_CALL(*catalog_, UpdateTable(::testing::_, ::testing::_, ::testing::_)).Times(0);
  ICEBERG_UNWRAP_OR_FAIL(auto transaction, table->NewTransaction());
  ICEBERG_UNWRAP_OR_FAIL(auto committed, transaction->Commit());

  ASSERT_EQ(committed, table);
  EXPECT_EQ(committed->labels(), labels_);
}

TEST(StaticTableTest, NewMutatingOperationsAreNotSupported) {
  auto io = std::make_shared<MockFileIO>();
  auto schema = std::make_shared<Schema>(
      std::vector<SchemaField>{SchemaField::MakeRequired(1, "id", int64())}, 1);
  auto metadata = std::make_shared<TableMetadata>(
      TableMetadata{.format_version = 2, .schemas = {schema}, .current_schema_id = 1});
  TableIdentifier ident{.ns = Namespace{.levels = {"db"}}, .name = "test_table"};
  ICEBERG_UNWRAP_OR_FAIL(
      auto table, StaticTable::Make(ident, std::move(metadata), "s3://bucket/meta.json",
                                    io, "catalog.db.test_table"));

  EXPECT_EQ(table->full_name(), "catalog.db.test_table");
  EXPECT_THAT(table->NewUpdateStatistics(), IsError(ErrorKind::kNotSupported));
  EXPECT_THAT(table->NewUpdatePartitionStatistics(), IsError(ErrorKind::kNotSupported));
  EXPECT_THAT(table->NewFastAppend(), IsError(ErrorKind::kNotSupported));
  EXPECT_THAT(table->NewMergeAppend(), IsError(ErrorKind::kNotSupported));
  EXPECT_THAT(table->NewDeleteFiles(), IsError(ErrorKind::kNotSupported));
  EXPECT_THAT(table->NewRowDelta(), IsError(ErrorKind::kNotSupported));
  EXPECT_THAT(table->NewOverwrite(), IsError(ErrorKind::kNotSupported));
  EXPECT_THAT(table->NewRewriteFiles(), IsError(ErrorKind::kNotSupported));
  EXPECT_THAT(table->NewReplacePartitions(), IsError(ErrorKind::kNotSupported));
  EXPECT_THAT(table->NewSnapshotManager(), IsError(ErrorKind::kNotSupported));
}

TEST(TableTest, LocationProviderWithEmptyTableLocation) {
  auto make_table = [](int8_t version) {
    auto metadata = std::make_shared<TableMetadata>();
    metadata->format_version = version;
    TableIdentifier ident{.ns = Namespace{{"db"}}, .name = "unlocated"};
    return Table::Make(ident, std::move(metadata), "s3://bucket/meta.json",
                       std::make_shared<MockFileIO>(), std::make_shared<MockCatalog>());
  };

  for (int version : {1, 2, 3}) {
    SCOPED_TRACE(version);
    ICEBERG_UNWRAP_OR_FAIL(auto table, make_table(version));
    ICEBERG_UNWRAP_OR_FAIL(auto provider, table->location_provider());
    EXPECT_EQ(provider->NewDataLocation("f.parquet"), "/data/f.parquet");
  }

  ICEBERG_UNWRAP_OR_FAIL(auto table, make_table(4));
  EXPECT_THAT(table->location_provider(), IsError(ErrorKind::kInvalidArgument));
}

}  // namespace iceberg
