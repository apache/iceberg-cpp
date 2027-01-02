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

#include "iceberg/catalog/memory/in_memory_catalog.h"

#include <algorithm>
#include <iterator>

#include "iceberg/catalog/catalog_util.h"
#include "iceberg/encryption/encrypting_file_io_internal.h"
#include "iceberg/encryption/key_management_client.h"
#include "iceberg/file_io.h"
#include "iceberg/metrics/metrics_reporters.h"
#include "iceberg/table.h"
#include "iceberg/table_identifier.h"
#include "iceberg/table_metadata.h"
#include "iceberg/table_requirement.h"
#include "iceberg/table_requirements.h"
#include "iceberg/table_update.h"
#include "iceberg/transaction.h"
#include "iceberg/util/checked_cast.h"
#include "iceberg/util/macros.h"

namespace iceberg {

/// \brief A hierarchical namespace that manages namespaces and table metadata in-memory.
///
/// Each InMemoryNamespace represents a namespace level and can contain properties,
/// tables, and child namespaces. This structure enables a tree-like representation
/// of nested namespaces.
class ICEBERG_EXPORT InMemoryNamespace {
 public:
  /// \brief Checks whether the given namespace exists.
  ///
  /// \param namespace_ident The namespace to check.
  /// \return Result<bool> indicating whether the namespace exists.
  Result<bool> NamespaceExists(const Namespace& namespace_ident) const;

  /// \brief Lists immediate child namespaces under the given parent namespace.
  ///
  /// \param parent_namespace_ident The parent namespace to list children for.
  /// \return A vector of child namespaces if found; error otherwise.
  Result<std::vector<Namespace>> ListNamespaces(
      const Namespace& parent_namespace_ident) const;

  /// \brief Creates a new namespace with the specified properties.
  ///
  /// \param namespace_ident The namespace to create.
  /// \param properties A map of key-value pairs to associate with the namespace.
  /// \return Status indicating success if the namespace is created;
  ///         ErrorKind::kAlreadyExists if the namespace already exists.
  Status CreateNamespace(const Namespace& namespace_ident,
                         const std::unordered_map<std::string, std::string>& properties);

  /// \brief Deletes an existing namespace.
  ///
  /// \param namespace_ident The namespace to delete.
  /// \return Status indicating success if the namespace is deleted;
  ///         ErrorKind::kNoSuchNamespace if the namespace does not exist;
  ///         ErrorKind::kNotAllowed if the namespace is not empty.
  Status DropNamespace(const Namespace& namespace_ident);

  /// \brief Retrieves the properties of the specified namespace.
  ///
  /// \param namespace_ident The namespace whose properties are to be retrieved.
  /// \return A map of property key-value pairs if the namespace exists;
  ///         error otherwise.
  Result<std::unordered_map<std::string, std::string>> GetProperties(
      const Namespace& namespace_ident) const;

  /// \brief Updates a namespace's properties by applying additions and removals.
  ///
  /// \param namespace_ident The namespace to update.
  /// \param updates Properties to add or overwrite.
  /// \param removals Property keys to remove.
  /// \return Status indicating success if the update is successful;
  ///         ErrorKind::kNoSuchNamespace if the namespace does not exist;
  ///         ErrorKind::kUnsupported if the operation is not supported.
  Status UpdateNamespaceProperties(
      const Namespace& namespace_ident,
      const std::unordered_map<std::string, std::string>& updates,
      const std::unordered_set<std::string>& removals);

  /// \brief Lists all table names under the specified namespace.
  ///
  /// \param namespace_ident The namespace to list tables from.
  /// \return A vector of table names if successful; error otherwise.
  Result<std::vector<std::string>> ListTables(const Namespace& namespace_ident) const;

  /// \brief Registers a table in the given namespace with a metadata location.
  ///
  /// \param table_ident The fully qualified identifier of the table.
  /// \param metadata_location The path to the table's metadata.
  /// \return Status indicating success if the table is registered;
  ///         Error otherwise.
  Status RegisterTable(const TableIdentifier& table_ident,
                       const std::string& metadata_location);

  /// \brief Unregisters a table from the specified namespace.
  ///
  /// \param table_ident The identifier of the table to unregister.
  /// \return Status indicating success if the table is removed;
  ///         ErrorKind::kNoSuchTable if the table does not exist.
  Status UnregisterTable(const TableIdentifier& table_ident);

  /// \brief Checks if a table exists in the specified namespace.
  ///
  /// \param table_ident The identifier of the table to check.
  /// \return Result<bool> indicating whether the table exists.
  Result<bool> TableExists(const TableIdentifier& table_ident) const;

  /// \brief Gets the metadata location for the specified table.
  ///
  /// \param table_ident The identifier of the table.
  /// \return The metadata location if the table exists; error otherwise.
  Result<std::string> GetTableMetadataLocation(const TableIdentifier& table_ident) const;

  /// \brief Updates the metadata location for the specified table.
  ///
  /// \param table_ident The identifier of the table.
  /// \param metadata_location The new metadata location.
  Status UpdateTableMetadataLocation(const TableIdentifier& table_ident,
                                     const std::string& metadata_location);

  /// \brief Internal utility for retrieving a namespace node pointer from the tree.
  ///
  /// \tparam NamespacePtr The type of the namespace node pointer.
  /// \param root The root namespace node.
  /// \param namespace_ident The fully qualified namespace to resolve.
  /// \return A pointer to the namespace node if it exists; error otherwise.
  template <typename NamespacePtr>
  static Result<NamespacePtr> GetNamespaceImpl(NamespacePtr root,
                                               const Namespace& namespace_ident) {
    auto node = root;
    for (const auto& part_level : namespace_ident.levels) {
      auto it = node->children_.find(part_level);
      if (it == node->children_.end()) {
        return NoSuchNamespace("{}", part_level);
      }
      node = &it->second;
    }
    return node;
  }

 private:
  /// Map of child namespace names to their corresponding namespace instances.
  std::unordered_map<std::string, InMemoryNamespace> children_;

  /// Key-value property map for this namespace.
  std::unordered_map<std::string, std::string> properties_;

  /// Mapping of table names to metadata file locations.
  std::unordered_map<std::string, std::string> table_metadata_locations_;
};

Result<InMemoryNamespace*> GetNamespace(InMemoryNamespace* root,
                                        const Namespace& namespace_ident) {
  return InMemoryNamespace::GetNamespaceImpl(root, namespace_ident);
}

Result<const InMemoryNamespace*> GetNamespace(const InMemoryNamespace* root,
                                              const Namespace& namespace_ident) {
  return InMemoryNamespace::GetNamespaceImpl(root, namespace_ident);
}

Result<bool> InMemoryNamespace::NamespaceExists(const Namespace& namespace_ident) const {
  const auto& ns = GetNamespace(this, namespace_ident);
  if (ns.has_value()) {
    return true;
  }
  if (ns.error().kind == ErrorKind::kNoSuchNamespace) {
    return false;
  }
  return ::iceberg::unexpected<Error>(ns.error());
}

Result<std::vector<Namespace>> InMemoryNamespace::ListNamespaces(
    const Namespace& parent_namespace_ident) const {
  const auto nsRs = GetNamespace(this, parent_namespace_ident);
  ICEBERG_RETURN_UNEXPECTED(nsRs);
  auto ns = *nsRs;

  std::vector<Namespace> names;
  auto const& children = ns->children_;
  names.reserve(children.size());
  std::ranges::transform(children, std::back_inserter(names), [&](const auto& pair) {
    auto childNs = parent_namespace_ident;
    childNs.levels.emplace_back(pair.first);
    return childNs;
  });
  return names;
}

Status InMemoryNamespace::CreateNamespace(
    const Namespace& namespace_ident,
    const std::unordered_map<std::string, std::string>& properties) {
  if (namespace_ident.levels.empty()) {
    return InvalidArgument("namespace identifier is empty");
  }

  auto ns = this;
  bool newly_created = false;
  for (const auto& part_level : namespace_ident.levels) {
    if (auto it = ns->children_.find(part_level); it == ns->children_.end()) {
      ns = &ns->children_[part_level];
      newly_created = true;
    } else {
      ns = &it->second;
    }
  }
  if (!newly_created) {
    return AlreadyExists("{}", namespace_ident.levels.back());
  }

  ns->properties_ = properties;
  return {};
}

Status InMemoryNamespace::DropNamespace(const Namespace& namespace_ident) {
  if (namespace_ident.levels.empty()) {
    return InvalidArgument("namespace identifier is empty");
  }

  auto parent_namespace_ident = namespace_ident;
  const auto to_delete = parent_namespace_ident.levels.back();
  parent_namespace_ident.levels.pop_back();

  const auto parentRs = GetNamespace(this, parent_namespace_ident);
  ICEBERG_RETURN_UNEXPECTED(parentRs);

  const auto it = parentRs.value()->children_.find(to_delete);
  if (it == parentRs.value()->children_.end()) {
    return NotFound("namespace {} is not found", to_delete);
  }

  const auto& target = it->second;
  if (!target.children_.empty() || !target.table_metadata_locations_.empty()) {
    return NotAllowed("{} has other sub-namespaces and cannot be deleted", to_delete);
  }

  parentRs.value()->children_.erase(to_delete);
  return {};
}

Result<std::unordered_map<std::string, std::string>> InMemoryNamespace::GetProperties(
    const Namespace& namespace_ident) const {
  const auto ns = GetNamespace(this, namespace_ident);
  ICEBERG_RETURN_UNEXPECTED(ns);
  return ns.value()->properties_;
}

Status InMemoryNamespace::UpdateNamespaceProperties(
    const Namespace& namespace_ident,
    const std::unordered_map<std::string, std::string>& updates,
    const std::unordered_set<std::string>& removals) {
  const auto ns = GetNamespace(this, namespace_ident);
  ICEBERG_RETURN_UNEXPECTED(ns);

  std::ranges::for_each(updates, [&](const auto& prop) {
    ns.value()->properties_[prop.first] = prop.second;
  });
  std::ranges::for_each(removals,
                        [&](const auto& prop) { ns.value()->properties_.erase(prop); });
  return {};
}

Result<std::vector<std::string>> InMemoryNamespace::ListTables(
    const Namespace& namespace_ident) const {
  const auto ns = GetNamespace(this, namespace_ident);
  ICEBERG_RETURN_UNEXPECTED(ns);

  const auto& locations = ns.value()->table_metadata_locations_;
  std::vector<std::string> table_names;
  table_names.reserve(locations.size());

  std::ranges::transform(locations, std::back_inserter(table_names),
                         [](const auto& pair) { return pair.first; });
  std::ranges::sort(table_names);

  return table_names;
}

Status InMemoryNamespace::RegisterTable(const TableIdentifier& table_ident,
                                        const std::string& metadata_location) {
  const auto ns = GetNamespace(this, table_ident.ns);
  ICEBERG_RETURN_UNEXPECTED(ns);
  const auto inserted =
      ns.value()
          ->table_metadata_locations_.try_emplace(table_ident.name, metadata_location)
          .second;
  if (!inserted) {
    return AlreadyExists("Table already exists: {}", table_ident);
  }
  return {};
}

Status InMemoryNamespace::UnregisterTable(const TableIdentifier& table_ident) {
  const auto ns = GetNamespace(this, table_ident.ns);
  ICEBERG_RETURN_UNEXPECTED(ns);
  ns.value()->table_metadata_locations_.erase(table_ident.name);
  return {};
}

Result<bool> InMemoryNamespace::TableExists(const TableIdentifier& table_ident) const {
  const auto ns = GetNamespace(this, table_ident.ns);
  ICEBERG_RETURN_UNEXPECTED(ns);
  return ns.value()->table_metadata_locations_.contains(table_ident.name);
}

Result<std::string> InMemoryNamespace::GetTableMetadataLocation(
    const TableIdentifier& table_ident) const {
  const auto ns = GetNamespace(this, table_ident.ns);
  ICEBERG_RETURN_UNEXPECTED(ns);
  const auto it = ns.value()->table_metadata_locations_.find(table_ident.name);
  if (it == ns.value()->table_metadata_locations_.end()) {
    return NotFound("Table does not exist: {}", table_ident);
  }
  return it->second;
}

Status InMemoryNamespace::UpdateTableMetadataLocation(
    const TableIdentifier& table_ident, const std::string& metadata_location) {
  ICEBERG_ASSIGN_OR_RAISE(auto ns, GetNamespace(this, table_ident.ns));
  ns->table_metadata_locations_[table_ident.name] = metadata_location;
  return {};
}

Result<std::shared_ptr<InMemoryCatalog>> InMemoryCatalog::Make(
    const std::string& name, const std::shared_ptr<FileIO>& file_io,
    const std::string& warehouse_location,
    const std::unordered_map<std::string, std::string>& properties) {
  std::shared_ptr<MetricsReporter> reporter;
  auto it = properties.find(std::string(kMetricsReporterImpl));
  if (it != properties.end() && !it->second.empty() &&
      it->second != kMetricsReporterTypeNoop) {
    ICEBERG_ASSIGN_OR_RAISE(reporter, MetricsReporters::Load(properties));
  }
  ICEBERG_ASSIGN_OR_RAISE(auto kms, KmsRegistry::FromCatalogProperties(properties));
  return std::make_shared<InMemoryCatalog>(name, file_io, warehouse_location, properties,
                                           std::move(reporter), std::move(kms));
}

InMemoryCatalog::InMemoryCatalog(std::string name, std::shared_ptr<FileIO> file_io,
                                 std::string warehouse_location,
                                 std::unordered_map<std::string, std::string> properties,
                                 std::shared_ptr<MetricsReporter> reporter,
                                 std::shared_ptr<KeyManagementClient> kms)
    : catalog_name_(std::move(name)),
      properties_(std::move(properties)),
      file_io_(std::move(file_io)),
      warehouse_location_(std::move(warehouse_location)),
      root_namespace_(std::make_unique<InMemoryNamespace>()),
      reporter_(std::move(reporter)),
      kms_(std::move(kms)) {}

InMemoryCatalog::~InMemoryCatalog() = default;

Result<std::shared_ptr<FileIO>> InMemoryCatalog::TableFileIO(
    const TableMetadata& metadata) const {
  // The table key ID comes from the metadata file. This catalog is meant for tests;
  // production catalogs must take the key ID from the catalog service instead.
  return internal::TableFileIO(file_io_, metadata, kms_);
}

std::string_view InMemoryCatalog::name() const { return catalog_name_; }

Status InMemoryCatalog::CreateNamespace(
    const Namespace& ns, const std::unordered_map<std::string, std::string>& properties) {
  std::unique_lock lock(mutex_);
  return root_namespace_->CreateNamespace(ns, properties);
}

Result<std::unordered_map<std::string, std::string>>
InMemoryCatalog::GetNamespaceProperties(const Namespace& ns) const {
  std::shared_lock lock(mutex_);
  return root_namespace_->GetProperties(ns);
}

Result<std::vector<Namespace>> InMemoryCatalog::ListNamespaces(
    const Namespace& ns) const {
  std::shared_lock lock(mutex_);
  return root_namespace_->ListNamespaces(ns);
}

Status InMemoryCatalog::DropNamespace(const Namespace& ns) {
  std::unique_lock lock(mutex_);
  return root_namespace_->DropNamespace(ns);
}

Result<bool> InMemoryCatalog::NamespaceExists(const Namespace& ns) const {
  std::shared_lock lock(mutex_);
  return root_namespace_->NamespaceExists(ns);
}

Status InMemoryCatalog::UpdateNamespaceProperties(
    const Namespace& ns, const std::unordered_map<std::string, std::string>& updates,
    const std::unordered_set<std::string>& removals) {
  std::unique_lock lock(mutex_);
  return root_namespace_->UpdateNamespaceProperties(ns, updates, removals);
}

Result<std::vector<TableIdentifier>> InMemoryCatalog::ListTables(
    const Namespace& ns) const {
  std::shared_lock lock(mutex_);
  const auto& table_names = root_namespace_->ListTables(ns);
  ICEBERG_RETURN_UNEXPECTED(table_names);
  std::vector<TableIdentifier> table_idents;
  table_idents.reserve(table_names.value().size());
  std::ranges::transform(
      table_names.value(), std::back_inserter(table_idents),
      [&ns](auto const& table_name) { return TableIdentifier(ns, table_name); });
  return table_idents;
}

Result<std::shared_ptr<Table>> InMemoryCatalog::CreateTable(
    const TableIdentifier& identifier, const std::shared_ptr<Schema>& schema,
    const std::shared_ptr<PartitionSpec>& spec, const std::shared_ptr<SortOrder>& order,
    const std::string& location,
    const std::unordered_map<std::string, std::string>& properties) {
  std::unique_lock lock(mutex_);
  ICEBERG_ASSIGN_OR_RAISE(auto namespace_exists,
                          root_namespace_->NamespaceExists(identifier.ns));
  if (!namespace_exists) {
    return NoSuchNamespace("Table namespace does not exist: {}", identifier.ns);
  }
  if (root_namespace_->TableExists(identifier).value_or(false)) {
    return AlreadyExists("Table already exists: {}", identifier);
  }

  std::string base_location =
      location.empty() ? warehouse_location_ + "/" + identifier.ToString() : location;

  ICEBERG_ASSIGN_OR_RAISE(
      auto table_metadata,
      TableMetadata::Make(*schema, *spec, *order, base_location, properties));

  ICEBERG_ASSIGN_OR_RAISE(
      auto metadata_file_location,
      TableMetadataUtil::Write(*file_io_, nullptr, "", *table_metadata));
  ICEBERG_RETURN_UNEXPECTED(
      root_namespace_->UpdateTableMetadataLocation(identifier, metadata_file_location));
  ICEBERG_ASSIGN_OR_RAISE(auto table_io, TableFileIO(*table_metadata));
  return Table::Make(identifier, std::move(table_metadata),
                     std::move(metadata_file_location), std::move(table_io),
                     shared_from_this(), CatalogUtil::FullTableName(name(), identifier),
                     reporter_);
}

Result<std::shared_ptr<Table>> InMemoryCatalog::UpdateTable(
    const TableIdentifier& identifier,
    const std::vector<std::unique_ptr<TableRequirement>>& requirements,
    const std::vector<std::unique_ptr<TableUpdate>>& updates) {
  std::unique_lock lock(mutex_);
  auto base_metadata_location = root_namespace_->GetTableMetadataLocation(identifier);
  std::unique_ptr<TableMetadata> base;
  std::unique_ptr<TableMetadataBuilder> builder;
  ICEBERG_ASSIGN_OR_RAISE(auto is_create, TableRequirements::IsCreate(requirements));
  if (is_create) {
    if (base_metadata_location.has_value()) {
      return AlreadyExists("Table already exists: {}", identifier);
    }
    int8_t format_version = TableMetadata::kDefaultTableFormatVersion;
    for (const auto& update : updates) {
      if (update->kind() == TableUpdate::Kind::kUpgradeFormatVersion) {
        format_version =
            internal::checked_cast<const table::UpgradeFormatVersion&>(*update)
                .format_version();
        // Start at the initial version and replay later upgrades in order.
        break;
      }
    }
    builder = TableMetadataBuilder::BuildFromEmpty(format_version);
  } else {
    ICEBERG_RETURN_UNEXPECTED(base_metadata_location);
    ICEBERG_ASSIGN_OR_RAISE(
        base, TableMetadataUtil::Read(*file_io_, base_metadata_location.value()));
    builder = TableMetadataBuilder::BuildFrom(base.get());
  }

  for (const auto& requirement : requirements) {
    ICEBERG_RETURN_UNEXPECTED(requirement->Validate(base.get()));
  }

  for (const auto& update : updates) {
    update->ApplyTo(*builder);
    ICEBERG_RETURN_UNEXPECTED(builder->CheckErrors());
  }
  ICEBERG_ASSIGN_OR_RAISE(auto updated, builder->Build());
  ICEBERG_ASSIGN_OR_RAISE(
      auto new_metadata_location,
      TableMetadataUtil::Write(
          *file_io_, base.get(),
          base_metadata_location.has_value() ? base_metadata_location.value() : "",
          *updated));
  ICEBERG_RETURN_UNEXPECTED(
      root_namespace_->UpdateTableMetadataLocation(identifier, new_metadata_location));
  TableMetadataUtil::DeleteRemovedMetadataFiles(*file_io_, base.get(), *updated);

  ICEBERG_ASSIGN_OR_RAISE(auto table_io, TableFileIO(*updated));
  return Table::Make(identifier, std::move(updated), std::move(new_metadata_location),
                     std::move(table_io), shared_from_this(),
                     CatalogUtil::FullTableName(name(), identifier), reporter_);
}

Result<std::shared_ptr<Transaction>> InMemoryCatalog::StageCreateTable(
    const TableIdentifier& identifier, const std::shared_ptr<Schema>& schema,
    const std::shared_ptr<PartitionSpec>& spec, const std::shared_ptr<SortOrder>& order,
    const std::string& location,
    const std::unordered_map<std::string, std::string>& properties) {
  std::unique_lock lock(mutex_);
  if (root_namespace_->TableExists(identifier).value_or(false)) {
    return AlreadyExists("Table already exists: {}", identifier);
  }

  std::string base_location =
      location.empty() ? warehouse_location_ + "/" + identifier.ToString() : location;

  ICEBERG_ASSIGN_OR_RAISE(
      auto table_metadata,
      TableMetadata::Make(*schema, *spec, *order, base_location, properties));
  ICEBERG_ASSIGN_OR_RAISE(auto table_io, TableFileIO(*table_metadata));
  ICEBERG_ASSIGN_OR_RAISE(
      auto table,
      StagedTable::Make(identifier, std::move(table_metadata), "", std::move(table_io),
                        shared_from_this(),
                        CatalogUtil::FullTableName(name(), identifier), reporter_));
  return Transaction::Make(std::move(table), TransactionKind::kCreate);
}

Result<bool> InMemoryCatalog::TableExists(const TableIdentifier& identifier) const {
  std::shared_lock lock(mutex_);
  return root_namespace_->TableExists(identifier);
}

Status InMemoryCatalog::DropTable(const TableIdentifier& identifier, bool purge) {
  std::unique_lock lock(mutex_);
  if (purge && file_io_) {
    ICEBERG_ASSIGN_OR_RAISE(auto metadata_location,
                            root_namespace_->GetTableMetadataLocation(identifier));
    ICEBERG_ASSIGN_OR_RAISE(auto metadata,
                            TableMetadataUtil::Read(*file_io_, metadata_location));
    // Delete previous metadata files from the log first, so that if deletion
    // fails and is retried, the current metadata file still exists as an
    // anchor to locate any remaining old files.
    std::vector<std::string> files_to_delete;
    files_to_delete.reserve(metadata->metadata_log.size());
    for (const auto& entry : metadata->metadata_log) {
      files_to_delete.push_back(entry.metadata_file);
    }
    std::ignore = file_io_->DeleteFiles(files_to_delete);
    std::ignore = file_io_->DeleteFile(metadata_location);
  }
  return root_namespace_->UnregisterTable(identifier);
}

Status InMemoryCatalog::RenameTable(const TableIdentifier& from,
                                    const TableIdentifier& to) {
  std::unique_lock lock(mutex_);

  // Renaming a table to itself is a no-op.
  if (from == to) {
    return {};
  }

  // Verify the source table exists.
  ICEBERG_ASSIGN_OR_RAISE(auto from_exists, root_namespace_->TableExists(from));
  if (!from_exists) {
    return NoSuchTable("Source table does not exist: {}", from);
  }

  // Verify the destination table does not already exist.
  ICEBERG_ASSIGN_OR_RAISE(auto to_exists, root_namespace_->TableExists(to));
  if (to_exists) {
    return AlreadyExists("Destination table already exists: {}", to);
  }

  // Get the metadata location from the source table.
  ICEBERG_ASSIGN_OR_RAISE(auto metadata_location,
                          root_namespace_->GetTableMetadataLocation(from));

  // Register the destination with the same metadata location.
  ICEBERG_RETURN_UNEXPECTED(root_namespace_->RegisterTable(to, metadata_location));

  // Unregister the source table.
  ICEBERG_RETURN_UNEXPECTED(root_namespace_->UnregisterTable(from));

  return {};
}

Result<std::shared_ptr<Table>> InMemoryCatalog::LoadTable(
    const TableIdentifier& identifier) {
  if (!file_io_) [[unlikely]] {
    return InvalidArgument("file_io is not set for catalog {}", catalog_name_);
  }

  std::string metadata_location;
  {
    std::shared_lock lock(mutex_);
    ICEBERG_ASSIGN_OR_RAISE(metadata_location,
                            root_namespace_->GetTableMetadataLocation(identifier));
  }

  ICEBERG_ASSIGN_OR_RAISE(auto metadata,
                          TableMetadataUtil::Read(*file_io_, metadata_location));
  ICEBERG_ASSIGN_OR_RAISE(auto table_io, TableFileIO(*metadata));
  return Table::Make(identifier, std::move(metadata), std::move(metadata_location),
                     std::move(table_io), shared_from_this(),
                     CatalogUtil::FullTableName(name(), identifier), reporter_);
}

Result<std::shared_ptr<Table>> InMemoryCatalog::RegisterTable(
    const TableIdentifier& identifier, const std::string& metadata_file_location) {
  if (!file_io_) [[unlikely]] {
    return InvalidArgument("file_io is not set for catalog {}", catalog_name_);
  }

  ICEBERG_ASSIGN_OR_RAISE(auto metadata,
                          TableMetadataUtil::Read(*file_io_, metadata_file_location));

  std::unique_lock lock(mutex_);
  ICEBERG_ASSIGN_OR_RAISE(auto namespace_exists,
                          root_namespace_->NamespaceExists(identifier.ns));
  if (!namespace_exists) {
    return NoSuchNamespace("Table namespace does not exist: {}", identifier.ns);
  }
  ICEBERG_RETURN_UNEXPECTED(
      root_namespace_->RegisterTable(identifier, metadata_file_location));
  ICEBERG_ASSIGN_OR_RAISE(auto table_io, TableFileIO(*metadata));
  return Table::Make(identifier, std::move(metadata), metadata_file_location,
                     std::move(table_io), shared_from_this(),
                     CatalogUtil::FullTableName(name(), identifier), reporter_);
}

}  // namespace iceberg
