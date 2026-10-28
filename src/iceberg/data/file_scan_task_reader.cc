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

#include "iceberg/data/file_scan_task_reader.h"

#include <algorithm>
#include <memory>
#include <numeric>
#include <optional>
#include <utility>
#include <vector>

#include <nanoarrow/nanoarrow.h>

#include "iceberg/arrow_c_data_guard_internal.h"
#include "iceberg/arrow_c_data_util_internal.h"
#include "iceberg/data/delete_filter.h"
#include "iceberg/expression/binder.h"
#include "iceberg/expression/evaluator.h"
#include "iceberg/file_reader.h"
#include "iceberg/manifest/manifest_entry.h"
#include "iceberg/metadata_columns.h"
#include "iceberg/nanoarrow_status_internal.h"
#include "iceberg/partition_spec.h"
#include "iceberg/row/arrow_array_wrapper.h"
#include "iceberg/schema.h"
#include "iceberg/table_scan.h"
#include "iceberg/transform.h"
#include "iceberg/util/macros.h"

namespace iceberg {

namespace {

Result<ColumnConstants> ConstantsOf(const FileScanTask& task, const Schema& projection) {
  const auto& file = *task.data_file();
  const auto& spec = task.spec();
  ICEBERG_ASSIGN_OR_RAISE(auto partition_field,
                          projection.FindFieldById(MetadataColumns::kPartitionColumnId));
  ICEBERG_ASSIGN_OR_RAISE(auto spec_field,
                          projection.FindFieldById(MetadataColumns::kSpecIdColumnId));
  ColumnConstants constants;
  auto spec_id = file.partition_spec_id;
  if (spec) {
    if (spec_id.has_value() && *spec_id != spec->spec_id()) {
      return InvalidArgument("Data file spec ID {} does not match task spec ID {}",
                             *spec_id, spec->spec_id());
    }
    spec_id = spec->spec_id();
    if (file.partition.num_fields() != spec->fields().size()) {
      return InvalidArgument(
          "Partition value count {} does not match spec field count {}",
          file.partition.num_fields(), spec->fields().size());
    }
    StructConstant partition;
    for (size_t i = 0; i < spec->fields().size(); ++i) {
      const auto& field = spec->fields()[i];
      const auto& value = file.partition.values()[i];
      if (field.transform() == nullptr) {
        return InvalidArgument("Missing transform for partition field {}",
                               field.field_id());
      }
      if (field.transform()->transform_type() == TransformType::kIdentity) {
        constants.emplace(field.source_id(), value);
      }
      if (partition_field.has_value()) {
        partition.emplace(field.field_id(), value);
      }
    }
    if (partition_field.has_value()) {
      constants.emplace(MetadataColumns::kPartitionColumnId, std::move(partition));
    }
  } else if (file.partition.num_fields() != 0 || partition_field.has_value()) {
    return InvalidArgument("A partition spec is required to read partition values");
  }
  if (spec_field.has_value()) {
    if (!spec_id.has_value()) {
      return InvalidArgument("A partition spec ID is required to read _spec_id");
    }
    constants.emplace(MetadataColumns::kSpecIdColumnId, Literal::Int(*spec_id));
  }
  return constants;
}

Result<ReaderOptions> MakeReaderOptions(
    const FileScanTask& task, std::shared_ptr<FileIO> io,
    std::shared_ptr<Schema> projection, std::shared_ptr<Expression> filter, bool case_sensitive,
    std::shared_ptr<NameMapping> name_mapping, ReaderProperties properties,
    std::optional<int64_t> first_row_id, std::optional<int64_t> data_sequence_number) {
  const auto& data_file = *task.data_file();
  ICEBERG_ASSIGN_OR_RAISE(auto constants, ConstantsOf(task, *projection));
  return ReaderOptions{
      .path = data_file.file_path,
      .length = static_cast<size_t>(data_file.file_size_in_bytes),
      .split = task.is_split() ? std::make_optional(
                                     Split{.offset = static_cast<size_t>(task.start()),
                                           .length = static_cast<size_t>(task.length())})
                               : std::nullopt,
      .io = std::move(io),
      .projection = std::move(projection),
      .filter = std::move(filter),
      .case_sensitive = case_sensitive,
      .name_mapping = std::move(name_mapping),
      .first_row_id = first_row_id,
      .data_sequence_number = data_sequence_number,
      .properties = std::move(properties),
      .constants = std::move(constants),
  };
}

// Streams one task's rows through optional delete filtering, optional residual
// evaluation, and projection to the caller's schema. Tasks with deletes and
// tasks whose residual filter is enforced share the same output projection.
// Delete-only columns and row positions are pruned before returning batches.
class TaskStreamSource {
 public:
  TaskStreamSource(std::unique_ptr<Reader> reader,
                   std::unique_ptr<DeleteFilter> delete_filter,
                   std::unique_ptr<Evaluator> residual_evaluator,
                   bool project_all_columns, ProjectionContext projection_context)
      : reader_(std::move(reader)),
        delete_filter_(std::move(delete_filter)),
        residual_evaluator_(std::move(residual_evaluator)),
        project_all_columns_(project_all_columns),
        projection_context_(std::move(projection_context)) {}
  Status Close() {
    if (reader_ == nullptr) {
      return {};
    }
    return reader_->Close();
  }

  Result<std::optional<ArrowArray>> Next() {
    // The context owns the physical Arrow schema in the layout the reader enforces,
    // so every batch is interpreted in the layout the stream declares.
    const ArrowSchema& input_arrow_schema = projection_context_.input_arrow_schema();

    while (true) {
      ICEBERG_ASSIGN_OR_RAISE(auto next_batch, reader_->Next());
      if (!next_batch.has_value()) {
        return std::nullopt;
      }

      ArrowArray input_batch = std::move(next_batch.value());
      internal::ArrowArrayGuard input_batch_guard(&input_batch);

      // Rows still selected. While `filtered` is false, every row of the batch
      // is still a candidate and `selection` has not been materialized.
      std::vector<int32_t> selection;
      bool filtered = false;

      if (delete_filter_ != nullptr) {
        ICEBERG_ASSIGN_OR_RAISE(auto alive, delete_filter_->ComputeAliveRows(
                                                input_arrow_schema, input_batch));
        if (alive.empty()) {
          continue;
        }
        filtered = alive.alive_count() != input_batch.length;
        if (filtered) {
          selection = std::move(alive.indices);
        }
      }

      if (residual_evaluator_ != nullptr) {
        const int64_t candidate_count =
            filtered ? static_cast<int64_t>(selection.size()) : input_batch.length;
        ICEBERG_ASSIGN_OR_RAISE(
            auto kept, KeepResidualMatches(input_arrow_schema, input_batch, selection,
                                           /*all_rows_selected=*/!filtered));
        filtered = filtered || std::cmp_not_equal(kept.size(), candidate_count);
        if (filtered) {
          selection = std::move(kept);
          if (selection.empty()) {
            continue;
          }
        }
      }

      if (!filtered && project_all_columns_) {
        // Transfer ownership to the stream result; the local guard must not release it.
        ArrowArray output_batch = input_batch;
        input_batch.release = nullptr;
        return output_batch;
      }

      if (!filtered) {
        // Project a fully selected batch, e.g. because columns were pruned or
        // reordered for evaluation.
        selection.resize(static_cast<size_t>(input_batch.length));
        std::iota(selection.begin(), selection.end(), int32_t{0});  // NOLINT
      }
      return ProjectBatch(&input_batch, selection, projection_context_);
    }
  }

  Result<ArrowSchema> Schema() {
    ArrowSchema schema{};
    ICEBERG_NANOARROW_RETURN_UNEXPECTED(
        ArrowSchemaDeepCopy(&projection_context_.output_arrow_schema(), &schema));
    return schema;
  }

 private:
  // Returns the candidate rows that match the residual filter: either the
  // previously selected rows, or every row when no filter has removed a row yet.
  Result<std::vector<int32_t>> KeepResidualMatches(const ArrowSchema& input_arrow_schema,
                                                   const ArrowArray& input_batch,
                                                   const std::vector<int32_t>& selection,
                                                   bool all_rows_selected) {
    ICEBERG_PRECHECK(std::in_range<int32_t>(input_batch.length),
                     "Batch length {} exceeds int32_t row index capacity",
                     input_batch.length);
    // DeleteFilter preserves existing field positions when adding delete keys.
    ICEBERG_ASSIGN_OR_RAISE(auto row,
                            ArrowArrayStructLike::Make(input_arrow_schema, input_batch));
    std::vector<int32_t> kept;
    auto keep = [&](int64_t index) -> Status {
      ICEBERG_RETURN_UNEXPECTED(row->Reset(index));
      ICEBERG_ASSIGN_OR_RAISE(bool matches, residual_evaluator_->Evaluate(*row));
      if (matches) {
        kept.push_back(static_cast<int32_t>(index));
      }
      return {};
    };
    if (all_rows_selected) {
      kept.reserve(static_cast<size_t>(input_batch.length));
      for (int64_t index = 0; index < input_batch.length; ++index) {
        ICEBERG_RETURN_UNEXPECTED(keep(index));
      }
    } else {
      kept.reserve(selection.size());
      for (int32_t index : selection) {
        ICEBERG_RETURN_UNEXPECTED(keep(index));
      }
    }
    return kept;
  }

  std::unique_ptr<Reader> reader_;
  std::unique_ptr<DeleteFilter> delete_filter_;
  std::unique_ptr<Evaluator> residual_evaluator_;
  bool project_all_columns_ = false;
  ProjectionContext projection_context_;
};

}  // namespace

class FileScanTaskReader::Impl {
 public:
  static Result<std::unique_ptr<Impl>> Make(Options options) {
    ICEBERG_PRECHECK(options.io != nullptr, "FileIO must not be null");
    ICEBERG_PRECHECK(options.table_schema != nullptr, "Table schema must not be null");
    ICEBERG_PRECHECK(options.projected_schema != nullptr,
                     "Projected schema must not be null");
    for (const auto& schema : options.schemas) {
      ICEBERG_PRECHECK(schema != nullptr, "Schema list must not contain null schemas");
    }

    ICEBERG_ASSIGN_OR_RAISE(
        auto field_lookup,
        DeleteFilter::MakeFieldLookup(options.table_schema, options.schemas));
    auto delete_counter = std::make_shared<DeleteCounter>();

    return std::unique_ptr<Impl>(
        new Impl(std::move(options), std::move(field_lookup), std::move(delete_counter)));
  }

  Result<ArrowArrayStream> Open(const FileScanTask& task) {
    const auto& data_file = task.data_file();
    ICEBERG_PRECHECK(data_file != nullptr, "Data file must not be null");
    ICEBERG_PRECHECK(data_file->file_size_in_bytes >= 0,
                     "Data file size must not be negative: {}",
                     data_file->file_size_in_bytes);
    ICEBERG_PRECHECK(std::in_range<size_t>(data_file->file_size_in_bytes),
                     "Data file size cannot be represented as size_t: {}",
                     data_file->file_size_in_bytes);
    if (task.is_split()) {
      ICEBERG_PRECHECK(task.start() >= 0 &&
                           task.start() <= data_file->file_size_in_bytes &&
                           task.length() > 0 &&
                           task.length() <= data_file->file_size_in_bytes - task.start(),
                       "Task range is outside file {} of size {} (start={}, length={})",
                       data_file->file_path, data_file->file_size_in_bytes, task.start(),
                       task.length());
      // The validated endpoints are bounded by the size_t-representable file size.
      if (data_file->file_format != FileFormatType::kParquet) {
        return NotSupported(
            "Reading a partial FileScanTask requires Parquet: {} "
            "(start={}, length={})",
            data_file->file_path, task.start(), task.length());
      }
    }

    auto filter = task.residual_filter();
    const bool apply_residual = apply_residuals_ && filter != nullptr &&
                                filter->op() != Expression::Operation::kTrue;
    if (apply_residual) {
      ICEBERG_ASSIGN_OR_RAISE(filter,
                              Binder::Bind(*projected_schema_, filter, case_sensitive_));
    }

    if (task.delete_files().empty() && !apply_residual) {
      ICEBERG_ASSIGN_OR_RAISE(
          auto options,
          MakeReaderOptions(task, io_, projected_schema_, filter, case_sensitive_,
                            name_mapping_, properties_, data_file->first_row_id,
                            data_file->data_sequence_number));
      ICEBERG_ASSIGN_OR_RAISE(
          auto reader, ReaderFactoryRegistry::Open(data_file->file_format, options));
      return MakeArrowArrayStream(std::move(reader));
    }

    std::unique_ptr<DeleteFilter> delete_filter;
    std::shared_ptr<Schema> required_schema = projected_schema_;
    if (!task.delete_files().empty()) {
      const bool has_position_deletes =
          std::any_of(task.delete_files().begin(), task.delete_files().end(),
                      [](const std::shared_ptr<DataFile>& f) {
                        return f->content == DataFile::Content::kPositionDeletes;
                      });

      ICEBERG_ASSIGN_OR_RAISE(
          delete_filter,
          DeleteFilter::Make(data_file->file_path, task.delete_files(), projected_schema_,
                             io_, field_lookup_, has_position_deletes, delete_counter_));
      required_schema = delete_filter->RequiredSchema();
    }

    ICEBERG_ASSIGN_OR_RAISE(
        auto options,
        MakeReaderOptions(task, io_, required_schema, filter, case_sensitive_,
                          name_mapping_, properties_, data_file->first_row_id,
                          data_file->data_sequence_number));
    ICEBERG_ASSIGN_OR_RAISE(auto reader,
                            ReaderFactoryRegistry::Open(data_file->file_format, options));

    // Readers enforce the configured list type. Use the same setting for projection
    // so pass-through and filtered batches match the stream's declared schema.
    ICEBERG_ASSIGN_OR_RAISE(
        auto projection_context,
        ProjectionContext::Make(*required_schema, *projected_schema_,
                                ProjectionContext::ResolveProjectBatchFunction(),
                                properties_.Get(ReaderProperties::kArrowValidateBatch),
                                properties_.Get(ReaderProperties::kArrowUseLargeList)));

    std::unique_ptr<Evaluator> residual_evaluator;
    if (apply_residual) {
      ICEBERG_ASSIGN_OR_RAISE(
          residual_evaluator,
          Evaluator::Make(*projected_schema_, task.residual_filter(), case_sensitive_));
    }

    const bool project_all_columns = required_schema->SameSchema(*projected_schema_);
    auto task_source = std::make_unique<TaskStreamSource>(
        std::move(reader), std::move(delete_filter), std::move(residual_evaluator),
        project_all_columns, std::move(projection_context));
    return MakeArrowArrayStream(std::move(task_source));
  }

 private:
  Impl(Options options, DeleteFilter::FieldLookup field_lookup,
       std::shared_ptr<DeleteCounter> delete_counter)
      : io_(std::move(options.io)),
        schemas_(std::move(options.schemas)),
        projected_schema_(std::move(options.projected_schema)),
        case_sensitive_(options.case_sensitive),
        name_mapping_(std::move(options.name_mapping)),
        properties_(ReaderProperties::FromMap(options.properties)),
        apply_residuals_(options.apply_residuals),
        field_lookup_(std::move(field_lookup)),
        delete_counter_(std::move(delete_counter)) {}

  std::shared_ptr<FileIO> io_;
  std::vector<std::shared_ptr<Schema>> schemas_;
  std::shared_ptr<Schema> projected_schema_;
  bool case_sensitive_;
  std::shared_ptr<NameMapping> name_mapping_;
  ReaderProperties properties_;
  bool apply_residuals_ = false;
  DeleteFilter::FieldLookup field_lookup_;
  std::shared_ptr<DeleteCounter> delete_counter_;
};

Result<std::unique_ptr<FileScanTaskReader>> FileScanTaskReader::Make(Options options) {
  ICEBERG_ASSIGN_OR_RAISE(auto impl, Impl::Make(std::move(options)));
  return std::unique_ptr<FileScanTaskReader>(new FileScanTaskReader(std::move(impl)));
}

FileScanTaskReader::FileScanTaskReader(std::unique_ptr<Impl> impl)
    : impl_(std::move(impl)) {}

FileScanTaskReader::~FileScanTaskReader() = default;

Result<ArrowArrayStream> FileScanTaskReader::Open(const FileScanTask& task) {
  return impl_->Open(task);
}

}  // namespace iceberg
