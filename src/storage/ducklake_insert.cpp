#include "storage/ducklake_catalog.hpp"
#include "storage/ducklake_schema_entry.hpp"
#include "storage/ducklake_field_data.hpp"
#include "storage/ducklake_insert.hpp"
#include "storage/ducklake_vortex.hpp"
#include "storage/ducklake_table_entry.hpp"
#include "storage/ducklake_transaction.hpp"
#include "common/ducklake_util.hpp"
#include "storage/ducklake_scan.hpp"
#include "storage/ducklake_inline_data.hpp"
#include "storage/ducklake_geo_stats.hpp"
#include "common/ducklake_types.hpp"
#include "functions/ducklake_compaction_functions.hpp"

#include "duckdb/catalog/catalog_entry/copy_function_catalog_entry.hpp"
#include "duckdb/execution/operator/order/physical_order.hpp"
#include "duckdb/execution/operator/projection/physical_projection.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression_binder.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/operator/logical_insert.hpp"
#include "duckdb/planner/operator/logical_create_table.hpp"
#include "duckdb/planner/parsed_data/bound_create_table_info.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/common/multi_file/multi_file_reader.hpp"
#include "duckdb/main/extension_helper.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "storage/ducklake_variant_stats.hpp"
#ifdef DUCKLAKE_VANE_DISTRIBUTED
#include "storage/ducklake_distributed_write.hpp"
#include "storage/ducklake_delete.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/execution/distributed/copy_finalize.hpp"
#include "duckdb/execution/distributed/extension_write_task_provider.hpp"
#endif

namespace duckdb {

DuckLakeInsert::DuckLakeInsert(PhysicalPlan &physical_plan, const vector<LogicalType> &types, DuckLakeTableEntry &table,
                               optional_idx partition_id, string encryption_key_p, DataFileFormat file_format_p)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, types, 1), table(&table), schema(nullptr),
      partition_id(partition_id), encryption_key(std::move(encryption_key_p)), file_format(file_format_p) {
#ifdef DUCKLAKE_VANE_DISTRIBUTED
	InitializeDistributedWritePlan();
#endif
}

DuckLakeInsert::DuckLakeInsert(PhysicalPlan &physical_plan, const vector<LogicalType> &types,
                               SchemaCatalogEntry &schema, unique_ptr<BoundCreateTableInfo> info, string table_uuid_p,
                               string table_data_path_p, string encryption_key_p)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, types, 1), table(nullptr), schema(&schema),
      info(std::move(info)), table_uuid(std::move(table_uuid_p)), table_data_path(std::move(table_data_path_p)),
      encryption_key(std::move(encryption_key_p)) {
#ifdef DUCKLAKE_VANE_DISTRIBUTED
	InitializeDistributedWritePlan();
#endif
}

#ifdef DUCKLAKE_VANE_DISTRIBUTED
namespace {

static void ValidateDistributedCopyShape(const PhysicalCopyToFile &copy, const string &data_path) {
	auto partitioned = copy.partition_output && copy.write_empty_file && !copy.rotate && !copy.per_thread_output;
	auto rotating = !copy.partition_output && !copy.write_empty_file && copy.rotate && !copy.per_thread_output &&
	                copy.file_size_bytes.IsValid();
	if (!partitioned && !rotating) {
		throw NotImplementedException(
		    "Distributed DuckLake writes require the canonical partitioned or rotating COPY writer");
	}
	if (copy.use_tmp_file) {
		throw NotImplementedException("Distributed DuckLake writes do not support temporary COPY output");
	}
	if (copy.partition_output && (!copy.hive_file_pattern || copy.partition_columns.empty())) {
		throw NotImplementedException("Distributed DuckLake partitioned writes require Hive partition paths");
	}
	auto statistics_types = GetCopyFunctionReturnLogicalTypes(CopyFunctionReturnType::WRITTEN_FILE_STATISTICS);
	if (copy.return_type != CopyFunctionReturnType::WRITTEN_FILE_STATISTICS || copy.types != statistics_types) {
		throw SerializationException("Distributed DuckLake COPY must return written-file statistics");
	}
	if (copy.file_path != data_path) {
		throw SerializationException("Distributed DuckLake COPY output path does not match its table data path");
	}
	for (const auto column_index : copy.partition_columns) {
		if (column_index >= copy.names.size()) {
			throw SerializationException("Distributed DuckLake COPY contains an invalid partition column");
		}
	}
}

} // namespace

void AddDuckLakeDistributedDataFiles(ClientContext &context, DuckLakeInsertGlobalState &global_state,
                                     const vector<distributed::DistributedCopyFileInfo> &files,
                                     optional_idx partition_id) {
	auto copy_return_types = GetCopyFunctionReturnLogicalTypes(CopyFunctionReturnType::WRITTEN_FILE_STATISTICS);
	for (const auto &file : files) {
		DataChunk chunk;
		chunk.Initialize(context, copy_return_types, 1);
		chunk.SetCardinality(1);
		chunk.SetValue(0, 0, Value(file.final_path.empty() ? file.staging_path : file.final_path));
		chunk.SetValue(1, 0, Value::UBIGINT(file.row_count));
		chunk.SetValue(2, 0, Value::UBIGINT(file.file_size_bytes));
		chunk.SetValue(3, 0, file.footer_size_bytes);
		chunk.SetValue(4, 0, file.column_statistics);
		chunk.SetValue(5, 0, file.partition_keys);
		DuckLakeInsert::AddWrittenFiles(global_state, chunk, string(), partition_id);
	}
}

void DuckLakeInsert::InitializeDistributedWritePlan() {
	distributed_write_plan.extension_name = "ducklake";
	distributed_write_plan.operator_name = table ? "insert" : "ctas";
}

void DuckLakeInsert::InitializeDistributedWriteTarget(ClientContext &context, DuckLakeTableEntry &table_entry) {
	auto &ducklake_schema = table_entry.ParentSchema().Cast<DuckLakeSchemaEntry>();
	auto &catalog = table_entry.ParentCatalog().Cast<DuckLakeCatalog>();
	auto &transaction = DuckLakeTransaction::Get(context, catalog);
	distributed_catalog_name = catalog.GetName();
	distributed_schema_name = ducklake_schema.name;
	distributed_table_name = table_entry.name;
	distributed_schema_uuid = ducklake_schema.GetSchemaUUID();
	distributed_table_uuid = table_entry.GetTableUUID();
	distributed_data_path = table_entry.DataPath();
	distributed_field_identity = GetDuckLakeDistributedFieldIdentity(table_entry.GetFieldData());
	distributed_partition_identity = GetDuckLakeDistributedPartitionIdentity(table_entry.GetPartitionData().get());
	distributed_sort_identity = GetDuckLakeDistributedSortIdentity(table_entry.GetSortData().get());
	distributed_snapshot = transaction.GetSnapshot();
	distributed_schema_id = ducklake_schema.GetSchemaId();
	distributed_table_id = table_entry.GetTableId();
	distributed_target_initialized = true;
}

void DuckLakeInsert::ConfigureDistributedInsert(ClientContext &context, PhysicalCopyToFile &worker_copy) {
	if (!table) {
		throw InternalException("DuckLake distributed INSERT is missing its target table");
	}
	InitializeDistributedWriteTarget(context, *table);
	distributed_data_path = worker_copy.file_path;
	distributed_artifact_path = CreateDuckLakeDistributedArtifactPath(context, distributed_data_path);
	worker_copy.file_path = distributed_artifact_path;
	distributed_worker_child = &worker_copy;
	distributed_partition_names = GetDuckLakeDistributedPartitionNames(worker_copy);
}

void DuckLakeInsert::ConfigureDistributedCTAS(ClientContext &context, PhysicalCopyToFile &worker_copy,
                                              shared_ptr<DuckLakeFieldData> field_data,
                                              unique_ptr<DuckLakePartition> partition_data) {
	if (!schema || !info || !field_data) {
		throw InternalException("DuckLake distributed CTAS is missing its table definition");
	}
	auto &ducklake_schema = schema->Cast<DuckLakeSchemaEntry>();
	auto &catalog = ducklake_schema.ParentCatalog().Cast<DuckLakeCatalog>();
	auto &transaction = DuckLakeTransaction::Get(context, catalog);
	distributed_write_plan.operator_name = "ctas";
	distributed_catalog_name = catalog.GetName();
	distributed_schema_name = ducklake_schema.name;
	distributed_table_name = info->Base().table;
	distributed_schema_uuid = ducklake_schema.GetSchemaUUID();
	distributed_table_uuid = table_uuid;
	distributed_data_path = worker_copy.file_path;
	distributed_artifact_path = CreateDuckLakeDistributedArtifactPath(context, distributed_data_path);
	worker_copy.file_path = distributed_artifact_path;
	distributed_field_identity = GetDuckLakeDistributedFieldIdentity(*field_data);
	distributed_partition_identity = GetDuckLakeDistributedPartitionIdentity(partition_data.get());
	distributed_snapshot = transaction.GetSnapshot();
	distributed_schema_id = ducklake_schema.GetSchemaId();
	distributed_ctas_field_data = std::move(field_data);
	distributed_ctas_partition = std::move(partition_data);
	distributed_worker_child = &worker_copy;
	distributed_partition_names = GetDuckLakeDistributedPartitionNames(worker_copy);
}

void DuckLakeInsert::ConfigureDistributedUpdate(ClientContext &context, PhysicalCopyToFile &worker_copy,
                                                PhysicalOperator &worker_input, DuckLakeDelete &delete_op) {
	if (!table) {
		throw InternalException("DuckLake distributed UPDATE is missing its target table");
	}
	distributed_write_plan.operator_name = "update";
	InitializeDistributedWriteTarget(context, *table);
	distributed_artifact_path = CreateDuckLakeDistributedArtifactPath(context, distributed_data_path);
	distributed_worker_child = &worker_input;
	distributed_update_copy = &worker_copy;
	distributed_update_delete = &delete_op;
	distributed_partition_names = GetDuckLakeDistributedPartitionNames(worker_copy);
	distributed_update_source_is_statically_empty = delete_op.distributed_source_is_statically_empty;
	if (delete_op.distributed_has_source_scan &&
	    !DuckLakeDistributedSnapshotsMatch(delete_op.distributed_source_snapshot, distributed_snapshot)) {
		throw TransactionException("DuckLake UPDATE source snapshot does not match its target snapshot");
	}
	auto copy_column_count = worker_copy.expected_types.size();
	if (worker_input.types.size() != copy_column_count + 2 ||
	    worker_input.types[copy_column_count] != LogicalType::VARCHAR ||
	    worker_input.types[copy_column_count + 1] != LogicalType::BIGINT) {
		throw InternalException("DuckLake distributed UPDATE worker projection has an invalid output shape");
	}
	for (idx_t index = 0; index < copy_column_count; index++) {
		if (worker_input.types[index] != worker_copy.expected_types[index]) {
			throw InternalException(
			    "DuckLake distributed UPDATE worker projection does not match its COPY input types");
		}
	}
	if (delete_op.distributed_source_prepared && encryption_key.empty()) {
		distributed_write_plan.worker_bind_data = BuildDuckLakeDistributedUpdateBind(
		    context, *table, delete_op.distributed_source_files, worker_copy, copy_column_count, copy_column_count,
		    copy_column_count + 1, distributed_artifact_path, distributed_update_source_is_statically_empty);
	}
}

void DuckLakeInsert::ValidateDistributedWriteShape() const {
	if (distributed_write_plan.extension_name != "ducklake" || !distributed_worker_child ||
	    !distributed_worker_plan_selected || children.size() != 1) {
		throw InvalidInputException("DuckLake distributed write worker plan was not initialized");
	}
	if (distributed_write_plan.operator_name == "update") {
		if (!distributed_target_initialized || !table || schema || info || !distributed_schema_id.IsValid() ||
		    !distributed_table_id.IsValid() || distributed_write_plan.worker_bind_data.empty() ||
		    !distributed_update_copy || !distributed_update_delete || distributed_artifact_path.empty()) {
			throw InvalidInputException("DuckLake distributed UPDATE worker plan was not initialized");
		}
		ValidateDuckLakeDistributedRowDeltaCopyShape(*distributed_update_copy);
		if (distributed_update_source_is_statically_empty) {
			if (distributed_update_delete->distributed_has_source_scan ||
			    !distributed_update_delete->distributed_source_files.empty()) {
				throw InvalidInputException("DuckLake distributed UPDATE has invalid statically-empty source state");
			}
		} else if (!distributed_update_delete->distributed_has_source_scan ||
		           distributed_update_delete->distributed_source_files.empty()) {
			throw InvalidInputException("DuckLake distributed UPDATE is missing its planned source scan");
		}
		return;
	}
	if (!distributed_write_plan.worker_bind_data.empty()) {
		throw InvalidInputException("DuckLake distributed file write unexpectedly contains worker bind data");
	}
	if (distributed_worker_child->type != PhysicalOperatorType::COPY_TO_FILE) {
		throw InvalidInputException(
		    "DuckLake distributed write requires exactly one COPY child returning written-file statistics");
	}
	ValidateDistributedCopyShape(distributed_worker_child->Cast<PhysicalCopyToFile>(), distributed_artifact_path);

	if (distributed_write_plan.operator_name == "insert") {
		if (!distributed_target_initialized || !table || schema || info || !distributed_schema_id.IsValid() ||
		    !distributed_table_id.IsValid()) {
			throw InvalidInputException("DuckLake distributed INSERT target was not initialized");
		}
		return;
	}
	if (distributed_write_plan.operator_name == "ctas") {
		if (distributed_target_initialized || table || !schema || !info || !distributed_schema_id.IsValid() ||
		    distributed_table_id.IsValid() || !distributed_ctas_field_data) {
			throw InvalidInputException("DuckLake distributed CTAS target was not initialized");
		}
		return;
	}
	throw InvalidInputException("DuckLake distributed write has an invalid operation name");
}

DuckLakeSchemaEntry &DuckLakeInsert::ResolveDistributedWriteSchema(ClientContext &context) const {
	auto &catalog = Catalog::GetCatalog(context, distributed_catalog_name).Cast<DuckLakeCatalog>();
	auto &resolved_schema = catalog.GetSchema(context, distributed_schema_name).Cast<DuckLakeSchemaEntry>();
	if (resolved_schema.GetSchemaId() != distributed_schema_id ||
	    resolved_schema.GetSchemaUUID() != distributed_schema_uuid) {
		throw TransactionException("DuckLake schema %s.%s changed after the distributed write was planned",
		                           distributed_catalog_name, distributed_schema_name);
	}
	return resolved_schema;
}

DuckLakeTableEntry &DuckLakeInsert::ResolveDistributedWriteTable(ClientContext &context) const {
	ValidateDistributedWriteShape();
	if (distributed_write_plan.operator_name != "insert" && distributed_write_plan.operator_name != "update") {
		throw InternalException("DuckLake distributed CTAS target is created during coordinator finalization");
	}
	auto &resolved_schema = ResolveDistributedWriteSchema(context);
	auto &resolved_table = Catalog::GetEntry<TableCatalogEntry>(context, distributed_catalog_name,
	                                                            distributed_schema_name, distributed_table_name)
	                           .Cast<DuckLakeTableEntry>();
	auto &catalog = resolved_schema.ParentCatalog().Cast<DuckLakeCatalog>();
	auto &transaction = DuckLakeTransaction::Get(context, catalog);

	if (resolved_table.GetTableId() != distributed_table_id ||
	    resolved_table.GetTableUUID() != distributed_table_uuid) {
		throw TransactionException("DuckLake table %s.%s.%s was replaced after the distributed write was planned",
		                           distributed_catalog_name, distributed_schema_name, distributed_table_name);
	}
	if (resolved_table.IsTransactionLocal() || transaction.HasAnyLocalChanges(resolved_table.GetTableId())) {
		throw NotImplementedException("Distributed DuckLake %s does not support transaction-local table state",
		                              distributed_write_plan.operator_name == "update" ? "UPDATE" : "INSERT");
	}
	auto &file_system = FileSystem::GetFileSystem(context);
	auto current_data_path = distributed::CanonicalDistributedCopyBasePath(file_system, resolved_table.DataPath());
	auto planned_data_path = distributed::CanonicalDistributedCopyBasePath(file_system, distributed_data_path);
	if (current_data_path.is_err() || planned_data_path.is_err() ||
	    current_data_path.value() != planned_data_path.value()) {
		throw TransactionException("DuckLake table %s.%s.%s data path changed after the distributed write was planned",
		                           distributed_catalog_name, distributed_schema_name, distributed_table_name);
	}
	if (GetDuckLakeDistributedFieldIdentity(resolved_table.GetFieldData()) != distributed_field_identity ||
	    GetDuckLakeDistributedPartitionIdentity(resolved_table.GetPartitionData().get()) !=
	        distributed_partition_identity ||
	    GetDuckLakeDistributedSortIdentity(resolved_table.GetSortData().get()) != distributed_sort_identity) {
		throw TransactionException("DuckLake table %s.%s.%s layout changed after the distributed write was planned",
		                           distributed_catalog_name, distributed_schema_name, distributed_table_name);
	}
	ValidateDuckLakeDistributedSnapshotBaseline(context, distributed_catalog_name, distributed_snapshot,
	                                            distributed_write_plan.operator_name == "update" ? "UPDATE" : "INSERT");
	return resolved_table;
}

optional_ptr<distributed::ExtensionWriteTaskProvider> DuckLakeInsert::GetExtensionWriteTaskProvider() {
	if (distributed_write_plan.operator_name == "update") {
		if (!distributed_update_copy || !distributed_update_delete || !table) {
			throw InvalidInputException("DuckLake distributed UPDATE is missing its planning state");
		}
		if (!distributed_update_delete->distributed_source_prepared) {
			throw NotImplementedException(
			    "Distributed DuckLake UPDATE supports committed file-backed source data only");
		}
		if (!encryption_key.empty()) {
			throw NotImplementedException("Distributed DuckLake UPDATE does not support encrypted tables");
		}
		if (distributed_write_plan.worker_bind_data.empty()) {
			throw InvalidInputException("DuckLake distributed UPDATE is missing its frozen worker bind");
		}
		ValidateDuckLakeDistributedRowDeltaCopyShape(*distributed_update_copy);
	}
	SelectDistributedWorkerPlan();
	return this;
}

void DuckLakeInsert::SelectDistributedWorkerPlan() {
	if (distributed_worker_plan_selected) {
		return;
	}
	if (children.size() != 1 || !distributed_worker_child) {
		throw InvalidInputException("DuckLake distributed write requires exactly one physical child");
	}
	children[0] = *distributed_worker_child;
	distributed_worker_plan_selected = true;
}

const distributed::DistributedExtensionWritePlan &DuckLakeInsert::WritePlan() const {
	ValidateDistributedWriteShape();
	return distributed_write_plan;
}

void DuckLakeInsert::ValidateDistributedWrite(ClientContext &context) const {
	ValidateDistributedWriteShape();
	bool expected = false;
	if (!distributed_write_claimed.compare_exchange_strong(expected, true)) {
		throw InvalidInputException("A distributed DuckLake write plan can only be executed once");
	}
	auto &catalog = Catalog::GetCatalog(context, distributed_catalog_name).Cast<DuckLakeCatalog>();
	if (catalog.GetAttached().IsReadOnly()) {
		throw PermissionException("Distributed DuckLake writes require a writable catalog");
	}
	if (catalog.CatalogSnapshot()) {
		throw NotImplementedException("Distributed DuckLake writes do not support snapshot-attached catalogs");
	}
	if (catalog.RetrialsServerSide()) {
		throw NotImplementedException("Distributed DuckLake writes do not support server-side commit retries");
	}
	if (!encryption_key.empty()) {
		throw NotImplementedException("Distributed DuckLake writes do not support encrypted tables");
	}
	if (distributed_data_path.empty() || distributed_artifact_path.empty()) {
		throw InvalidInputException("Distributed DuckLake writes require a non-empty table data path");
	}
	ValidateDuckLakeDistributedArtifactPath(context, distributed_data_path, distributed_artifact_path);
	auto &transaction = DuckLakeTransaction::Get(context, catalog);
	if (transaction.ChangesMade()) {
		throw NotImplementedException("Distributed DuckLake writes require an otherwise empty catalog transaction");
	}

	if (distributed_write_plan.operator_name == "insert") {
		ResolveDistributedWriteTable(context);
		return;
	}
	if (distributed_write_plan.operator_name == "update") {
		auto &target_table = ResolveDistributedWriteTable(context);
		distributed_update_delete->ValidateDistributedSourceBaseline(context, target_table, "UPDATE",
		                                                             distributed_write_plan.worker_bind_data);
		return;
	}
	auto &file_system = FileSystem::GetFileSystem(context);
	auto target_data_path = distributed::CanonicalDistributedCopyBasePath(file_system, table_data_path);
	auto planned_data_path = distributed::CanonicalDistributedCopyBasePath(file_system, distributed_data_path);
	if (target_data_path.is_err() || planned_data_path.is_err() ||
	    target_data_path.value() != planned_data_path.value()) {
		throw TransactionException("DuckLake CTAS data path changed after the distributed write was planned");
	}
	ValidateDuckLakeDistributedSnapshotBaseline(context, distributed_catalog_name, distributed_snapshot, "CTAS");
	ResolveDistributedWriteSchema(context);
	if (info->Base().on_conflict != OnCreateConflict::ERROR_ON_CONFLICT) {
		throw NotImplementedException("Distributed DuckLake CTAS does not support IF NOT EXISTS or OR REPLACE");
	}
	if (!info->Base().sort_keys.empty()) {
		throw NotImplementedException("Distributed DuckLake CTAS does not support SORTED BY");
	}
	if (Catalog::GetEntry<TableCatalogEntry>(context, distributed_catalog_name, distributed_schema_name,
	                                         distributed_table_name, OnEntryNotFound::RETURN_NULL)) {
		throw CatalogException("Table with name \"%s\" already exists", distributed_table_name);
	}
	auto current_field_data = DuckLakeFieldData::FromColumns(info->Base().columns);
	if (GetDuckLakeDistributedFieldIdentity(*current_field_data) != distributed_field_identity ||
	    GetDuckLakeDistributedPartitionIdentity(distributed_ctas_partition.get()) != distributed_partition_identity) {
		throw InvalidInputException("DuckLake distributed CTAS definition changed after planning");
	}
}

DuckLakeTableEntry &DuckLakeInsert::CreateDistributedCTASTable(ClientContext &context) const {
	auto &resolved_schema = ResolveDistributedWriteSchema(context);
	auto &catalog = resolved_schema.ParentCatalog().Cast<DuckLakeCatalog>();
	auto &transaction = DuckLakeTransaction::Get(context, catalog);
	ValidateDuckLakeDistributedSnapshotBaseline(context, distributed_catalog_name, distributed_snapshot, "CTAS");
	auto catalog_transaction = catalog.GetCatalogTransaction(context);
	auto created_entry =
	    resolved_schema.CreateTableExtended(catalog_transaction, *info, distributed_table_uuid, table_data_path);
	if (!created_entry) {
		throw InternalException("DuckLake distributed CTAS did not create its target table");
	}
	auto table_entry = &created_entry->Cast<DuckLakeTableEntry>();
	if (table_entry->GetTableUUID() != distributed_table_uuid || table_entry->DataPath() != table_data_path ||
	    GetDuckLakeDistributedFieldIdentity(table_entry->GetFieldData()) != distributed_field_identity) {
		throw TransactionException("DuckLake distributed CTAS target does not match its planned table identity");
	}
	if (distributed_ctas_partition) {
		auto create_info = table_entry->GetInfo();
		auto &table_info = create_info->Cast<CreateTableInfo>();
		auto partition_copy = make_uniq<DuckLakePartition>(*distributed_ctas_partition);
		partition_copy->partition_id = transaction.GetLocalCatalogId();
		partition_copy->local_partition_id = partition_copy->partition_id;
		auto partitioned_table = make_uniq<DuckLakeTableEntry>(*table_entry, table_info, std::move(partition_copy));
		table_entry = partitioned_table.get();
		transaction.AlterEntry(*created_entry, std::move(partitioned_table));
	}
	return *table_entry;
}

idx_t DuckLakeInsert::FinalizeDistributedWrite(ClientContext &context,
                                               const vector<DistributedWriteTaskResult> &results) const {
	ValidateDistributedWriteShape();
	if (distributed_write_plan.operator_name == "update") {
		bool ownership_transferred = false;
		try {
			auto &target_table = ResolveDistributedWriteTable(context);
			distributed_update_delete->ValidateDistributedSourceBaseline(context, target_table, "UPDATE",
			                                                             distributed_write_plan.worker_bind_data);
			auto &catalog = target_table.catalog.Cast<DuckLakeCatalog>();
			auto &schema = target_table.ParentSchema().Cast<DuckLakeSchemaEntry>();
			auto use_deletion_vectors = catalog.WriteDeletionVectors(context, schema.GetSchemaId(), target_table.GetTableId());
			auto write_info = distributed::ResolveDistributedExtensionWriteInfo(context, distributed_write_plan);
			auto decoded = DecodeDuckLakeDistributedRowDeltaResults(
			    context, distributed_data_path, distributed_artifact_path, write_info, results,
			    DuckLakeDistributedRowDeltaKind::UPDATE, use_deletion_vectors);
			CleanupDuckLakeDistributedRowDelta(context, distributed_data_path, distributed_artifact_path,
			                                   &decoded.selected_artifact_paths);
			if (decoded.affected_rows == 0) {
				if (!decoded.data_files.empty() || !decoded.delete_files.empty()) {
					throw InvalidInputException(
					    "DuckLake distributed UPDATE returned artifacts for zero affected rows");
				}
				CleanupDuckLakeDistributedRowDelta(context, distributed_data_path, distributed_artifact_path);
				return 0;
			}
			if (decoded.data_files.size() != decoded.data_file_artifact_roots.size()) {
				throw InvalidInputException("DuckLake distributed UPDATE returned incomplete data-file ownership");
			}
			for (idx_t index = 0; index < decoded.data_files.size(); index++) {
				vector<distributed::DistributedCopyFileInfo> one_file;
				one_file.push_back(std::move(decoded.data_files[index]));
				ValidateDuckLakeDistributedDataFileArtifactsInRoot(
				    context, decoded.data_file_artifact_roots[index], target_table.GetFieldData(),
				    target_table.GetNotNullFields(), distributed_partition_names, one_file, true);
				decoded.data_files[index] = std::move(one_file[0]);
			}
			auto delete_files = BuildDuckLakeDistributedDeleteFiles(
			    context, distributed_update_delete->distributed_source_files, distributed_write_plan.worker_bind_data,
			    decoded.delete_files, "UPDATE");
			DuckLakeInsertGlobalState insert_state(context, target_table);
			AddDuckLakeDistributedDataFiles(context, insert_state, decoded.data_files, partition_id);
			idx_t data_row_count = 0;
			for (const auto &file : insert_state.written_files) {
				if (file.row_count > NumericLimits<idx_t>::Maximum() - data_row_count) {
					throw InvalidInputException("DuckLake distributed UPDATE data row count overflow");
				}
				data_row_count += file.row_count;
			}
			idx_t delete_row_count = 0;
			for (const auto &file : decoded.delete_files) {
				if (file.new_delete_count > NumericLimits<idx_t>::Maximum() - delete_row_count) {
					throw InvalidInputException("DuckLake distributed UPDATE delete row count overflow");
				}
				delete_row_count += file.new_delete_count;
			}
			if (data_row_count != decoded.affected_rows || delete_row_count != decoded.affected_rows ||
			    insert_state.written_files.empty() || delete_files.empty()) {
				throw InvalidInputException("DuckLake distributed UPDATE produced inconsistent mutation artifacts");
			}
			auto &transaction = DuckLakeTransaction::Get(context, catalog);
			transaction.FailDistributedWriteOnSnapshotConflict();
			transaction.RegisterDistributedArtifact(target_table.GetTableId(), distributed_data_path,
			                                        distributed_artifact_path);
			ownership_transferred = true;
			transaction.AppendFiles(target_table.GetTableId(), std::move(insert_state.written_files));
			transaction.AddDeletes(target_table.GetTableId(), std::move(delete_files));
			return decoded.affected_rows;
		} catch (...) {
			if (!ownership_transferred) {
				try {
					CleanupDuckLakeDistributedRowDelta(context, distributed_data_path, distributed_artifact_path);
				} catch (...) {
				}
			}
			throw;
		}
	}
	auto write_info = distributed::ResolveDistributedExtensionWriteInfo(context, distributed_write_plan);
	try {
		auto files = distributed::DecodeDistributedFileWriteResults(write_info, results);
		case_insensitive_set_t not_null_fields;
		if (distributed_write_plan.operator_name == "ctas") {
			ValidateDuckLakeDistributedDataFileArtifacts(context, distributed_data_path, distributed_artifact_path,
			                                             *distributed_ctas_field_data, not_null_fields,
			                                             distributed_partition_names, files);
		} else {
			not_null_fields = table->GetNotNullFields();
			ValidateDuckLakeDistributedDataFileArtifacts(context, distributed_data_path, distributed_artifact_path,
			                                             table->GetFieldData(), not_null_fields,
			                                             distributed_partition_names, files);
		}

		auto &coordinator_catalog = Catalog::GetCatalog(context, distributed_catalog_name).Cast<DuckLakeCatalog>();
		DuckLakeTransaction::Get(context, coordinator_catalog).FailDistributedWriteOnSnapshotConflict();

		optional_ptr<DuckLakeTableEntry> target_table;
		optional_idx target_partition_id;
		if (distributed_write_plan.operator_name == "ctas") {
			target_table = &CreateDistributedCTASTable(context);
			if (target_table->GetPartitionData()) {
				target_partition_id = target_table->GetPartitionData()->partition_id;
			}
		} else {
			target_table = &ResolveDistributedWriteTable(context);
			target_partition_id = partition_id;
		}

		DuckLakeInsertGlobalState global_state(context, *target_table);
		AddDuckLakeDistributedDataFiles(context, global_state, files, target_partition_id);
		for (const auto &data_file : global_state.written_files) {
			global_state.total_insert_count += data_file.row_count;
		}
		if (!global_state.written_files.empty() || distributed_write_plan.operator_name == "ctas") {
			auto &transaction = DuckLakeTransaction::Get(context, target_table->catalog);
			transaction.AppendDistributedFiles(target_table->GetTableId(), std::move(global_state.written_files),
			                                   distributed_data_path, distributed_artifact_path);
		}
		return global_state.total_insert_count;
	} catch (const std::exception &error) {
		try {
			CleanupDuckLakeDistributedArtifacts(context, distributed_data_path, distributed_artifact_path);
		} catch (const std::exception &cleanup_error) {
			throw IOException("%s; distributed artifact cleanup failed: %s", error.what(), cleanup_error.what());
		}
		throw;
	} catch (...) {
		try {
			CleanupDuckLakeDistributedArtifacts(context, distributed_data_path, distributed_artifact_path);
		} catch (...) {
		}
		throw;
	}
}

void DuckLakeInsert::AbortDistributedWrite(ClientContext &context, const vector<DistributedWriteTaskResult> &) const {
	CleanupDuckLakeDistributedArtifactData(context, distributed_data_path, distributed_artifact_path);
}

void DuckLakeInsert::BuildPipelines(Pipeline &current, MetaPipeline &meta_pipeline) {
	if (distributed_worker_plan_selected) {
		throw InvalidInputException(
		    "A distributed DuckLake worker plan cannot be executed as a native coordinator operator");
	}
	PhysicalOperator::BuildPipelines(current, meta_pipeline);
}
#endif

//===--------------------------------------------------------------------===//
// States
//===--------------------------------------------------------------------===//
DuckLakeInsertGlobalState::DuckLakeInsertGlobalState(ClientContext &context, DuckLakeTableEntry &table,
                                                     DataFileFormat file_format_p)
    : table(table), total_insert_count(0), not_null_fields(table.GetNotNullFields()), file_format(file_format_p) {
	if (file_format == DataFileFormat::VORTEX && DuckLakeVortex::GetFormat(context, table) != DataFileFormat::VORTEX) {
		throw TransactionException("DuckLake data file format changed since the write was planned; "
		                           "prepare the statement again");
	}
}

unique_ptr<GlobalSinkState> DuckLakeInsert::GetGlobalSinkState(ClientContext &context) const {
	optional_ptr<DuckLakeTableEntry> table_ptr;
	if (info) {
		// CREATE TABLE AS - create the table
		auto &catalog = schema->catalog;
		auto &ducklake_schema = schema.get_mutable()->Cast<DuckLakeSchemaEntry>();
		auto transaction = catalog.GetCatalogTransaction(context);
		table_ptr = &ducklake_schema.CreateTableExtended(transaction, *info, table_uuid, table_data_path)
		                 ->Cast<DuckLakeTableEntry>();
	} else {
		// INSERT INTO
		table_ptr = table;
	}
	return make_uniq<DuckLakeInsertGlobalState>(context, *table_ptr, file_format);
}

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
DuckLakeColumnStats DuckLakeInsert::ParseColumnStats(const LogicalType &type, const vector<Value> &col_stats) {
	DuckLakeColumnStats column_stats(type);
	for (idx_t stats_idx = 0; stats_idx < col_stats.size(); stats_idx++) {
		auto &stats_children = StructValue::GetChildren(col_stats[stats_idx]);
		auto &stats_name = StringValue::Get(stats_children[0]);
		if (stats_name == "min") {
			D_ASSERT(!column_stats.has_min);
			column_stats.min = StringValue::Get(stats_children[1]);
			column_stats.has_min = true;
		} else if (stats_name == "max") {
			D_ASSERT(!column_stats.has_max);
			column_stats.max = StringValue::Get(stats_children[1]);
			column_stats.has_max = true;
		} else if (stats_name == "null_count") {
			D_ASSERT(!column_stats.has_null_count);
			column_stats.has_null_count = true;
			column_stats.null_count = StringUtil::ToUnsigned(StringValue::Get(stats_children[1]));
		} else if (stats_name == "num_values") {
			D_ASSERT(!column_stats.has_num_values);
			column_stats.has_num_values = true;
			column_stats.num_values = StringUtil::ToUnsigned(StringValue::Get(stats_children[1]));
		} else if (stats_name == "column_size_bytes") {
			column_stats.column_size_bytes = StringUtil::ToUnsigned(StringValue::Get(stats_children[1]));
		} else if (stats_name == "has_nan") {
			column_stats.has_contains_nan = true;
			column_stats.contains_nan = StringValue::Get(stats_children[1]) == "true";
		} else if (column_stats.extra_stats && column_stats.extra_stats->ParseStats(stats_name, stats_children)) {
			// handled by extra stats
			continue;
		} else {
			throw NotImplementedException("Unsupported stats type \"%s\" in DuckLakeInsert::Sink()", stats_name);
		}
	}
	return column_stats;
}

void DuckLakeInsert::AddWrittenFiles(DuckLakeInsertGlobalState &global_state, DataChunk &chunk,
                                     const string &encryption_key, optional_idx partition_id, bool set_snapshot_id) {
	auto &columns = global_state.table.GetColumns();
	auto row_id_name = DuckLakeUtil::InternalFileColumnName(columns, "_ducklake_internal_row_id");
	auto snapshot_id_name = DuckLakeUtil::InternalFileColumnName(columns, "_ducklake_internal_snapshot_id");
	for (idx_t r = 0; r < chunk.size(); r++) {
		DuckLakeDataFile data_file;
		data_file.file_name = chunk.GetValue(0, r).GetValue<string>();
		data_file.format = global_state.file_format;
		data_file.row_count = chunk.GetValue(1, r).GetValue<idx_t>();
		data_file.file_size_bytes = chunk.GetValue(2, r).GetValue<idx_t>();
		data_file.footer_size = chunk.GetValue(3, r).GetValue<idx_t>();
		data_file.encryption_key = encryption_key;
		if (partition_id.IsValid()) {
			data_file.partition_id = partition_id.GetIndex();
		}

		// extract the column stats
		auto column_stats = chunk.GetValue(4, r);
		auto &map_children = MapValue::GetChildren(column_stats);
		auto &table = global_state.table;
		map<FieldIndex, PartialVariantStats> variant_stats;
		for (idx_t col_idx = 0; col_idx < map_children.size(); col_idx++) {
			auto &struct_children = StructValue::GetChildren(map_children[col_idx]);
			auto &col_name = StringValue::Get(struct_children[0]);
			auto &col_stats = MapValue::GetChildren(struct_children[1]);
			auto column_names = DuckLakeUtil::ParseQuotedList(col_name, '.');
			// The synthetic names are disjoint from the actual table fields.
			if (column_names[0] == snapshot_id_name) {
				if (set_snapshot_id) {
					// set start snapshot id based on the minimum written to the file
					auto snapshot_stats = ParseColumnStats(LogicalType::UBIGINT, col_stats);
					if (snapshot_stats.has_min) {
						data_file.begin_snapshot = StringUtil::ToUnsigned(snapshot_stats.min);
					}
					if (snapshot_stats.has_max) {
						data_file.max_partial_file_snapshot = StringUtil::ToUnsigned(snapshot_stats.max);
					}
				}
				continue;
			}
			if (column_names[0] == row_id_name) {
				if (set_snapshot_id) {
					// extract the min row_id so flushed files preserve the original row_id_start
					auto row_id_stats = ParseColumnStats(LogicalType::BIGINT, col_stats);
					if (row_id_stats.has_min) {
						data_file.flush_row_id_start = StringUtil::ToUnsigned(row_id_stats.min);
					}
				}
				continue;
			}

			optional_idx name_offset;
			auto &field_id = table.GetFieldId(column_names, &name_offset);
			if (name_offset.IsValid()) {
				if (field_id.Type().id() != LogicalTypeId::VARIANT) {
					throw InternalException("name_offset can only be set for variant columns");
				}
				// variant stats are constructed iteratively as they are provided per-field
				auto entry = variant_stats.find(field_id.GetFieldIndex());
				if (entry == variant_stats.end()) {
					// insert empty stats for variants if this is the first stats we encounter for variants
					auto insert_entry =
					    variant_stats.insert(make_pair(field_id.GetFieldIndex(), PartialVariantStats()));
					entry = insert_entry.first;
				}
				entry->second.ParseVariantStats(column_names, name_offset.GetIndex(), col_stats);
				continue;
			}
			if (field_id.Type().id() == LogicalTypeId::VARIANT) {
				throw InvalidInputException("Top-level variant cannot have stats");
			}
			auto column_stats = ParseColumnStats(field_id.Type(), col_stats);
			if (column_stats.null_count > 0 && column_names.size() == 1) {
				// we wrote NULL values to a base column - verify NOT NULL constraint
				if (global_state.not_null_fields.count(column_names[0])) {
					throw ConstraintException("NOT NULL constraint failed: %s.%s", table.name, column_names[0]);
				}
			}

			data_file.column_stats.insert(make_pair(field_id.GetFieldIndex(), std::move(column_stats)));
		}
		// finalize variant stats
		for (auto &entry : variant_stats) {
			// FIXME: verify NOT NULL constraints for variants
			data_file.column_stats.insert(make_pair(entry.first, entry.second.Finalize()));
		}
		// extract the partition info
		auto partition_info = chunk.GetValue(5, r);
		if (!partition_info.IsNull()) {
			auto &partition_children = MapValue::GetChildren(partition_info);
			for (idx_t col_idx = 0; col_idx < partition_children.size(); col_idx++) {
				auto &struct_children = StructValue::GetChildren(partition_children[col_idx]);

				DuckLakeFilePartition file_partition_info;
				file_partition_info.partition_column_idx = col_idx;
				file_partition_info.partition_value = struct_children[1];
				data_file.partition_values.push_back(std::move(file_partition_info));
			}
		}
		if (set_snapshot_id && !data_file.begin_snapshot.IsValid()) {
			if (data_file.row_count == 0) {
				continue;
			}
			throw InvalidInputException("Did not find written snapshot id - but operation requires it to be set");
		}

		global_state.written_files.push_back(std::move(data_file));
	}
}

SinkResultType DuckLakeInsert::Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const {
	auto &global_state = input.global_state.Cast<DuckLakeInsertGlobalState>();
	AddWrittenFiles(global_state, chunk, encryption_key, partition_id);
	return SinkResultType::NEED_MORE_INPUT;
}

//===--------------------------------------------------------------------===//
// GetData
//===--------------------------------------------------------------------===//
SourceResultType DuckLakeInsert::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                 OperatorSourceInput &input) const {
	auto &global_state = sink_state->Cast<DuckLakeInsertGlobalState>();
	auto value = Value::BIGINT(NumericCast<int64_t>(global_state.total_insert_count));
	chunk.SetCardinality(1);
	chunk.SetValue(0, 0, value);
	return SourceResultType::FINISHED;
}
//===--------------------------------------------------------------------===//
// Finalize
//===--------------------------------------------------------------------===//
SinkFinalizeType DuckLakeInsert::Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
                                          OperatorSinkFinalizeInput &input) const {
	auto &global_state = input.global_state.Cast<DuckLakeInsertGlobalState>();

	for (auto &data_file : global_state.written_files) {
		global_state.total_insert_count += data_file.row_count;
	}
	auto &transaction = DuckLakeTransaction::Get(context, global_state.table.catalog);
	transaction.AppendFiles(global_state.table.GetTableId(), std::move(global_state.written_files));

	return SinkFinalizeType::READY;
}

//===--------------------------------------------------------------------===//
// Helpers
//===--------------------------------------------------------------------===//
string DuckLakeInsert::GetName() const {
	return table ? "DUCKLAKE_INSERT" : "DUCKLAKE_CREATE_TABLE_AS";
}

InsertionOrderPreservingMap<string> DuckLakeInsert::ParamsToString() const {
	InsertionOrderPreservingMap<string> result;
	result["Table Name"] = table ? table->name : info->Base().table;
	return result;
}

//===--------------------------------------------------------------------===//
// Plan
//===--------------------------------------------------------------------===//
CopyFunctionCatalogEntry &DuckLakeFunctions::GetCopyFunction(ClientContext &context, const string &name) {
	// Logic is partially duplicated from Catalog::AutoLoadExtensionByCatalogEntry(db, CatalogType::COPY_FUNCTION_ENTRY,
	// name), but that do not offer enough control
	auto &db = *context.db;
	string extension_name = ExtensionHelper::FindExtensionInEntries(name, EXTENSION_COPY_FUNCTIONS);
	if (!extension_name.empty() && Settings::Get<AutoloadKnownExtensionsSetting>(context) &&
	    ExtensionHelper::CanAutoloadExtension(extension_name)) {
		// This will either succeed or throw
		ExtensionHelper::AutoLoadExtension(db, extension_name);
	}
	D_ASSERT(!name.empty());
	auto &system_catalog = Catalog::GetSystemCatalog(db);

	auto entry =
	    system_catalog.GetEntry<CopyFunctionCatalogEntry>(context, DEFAULT_SCHEMA, name, OnEntryNotFound::RETURN_NULL);
	if (!entry) {
		throw MissingExtensionException(
		    "Could not load the copy function for \"%s\". Try explicitly loading the \"%s\" extension", name, name);
	}
	return *entry;
}

static Value GetFieldIdValue(const DuckLakeFieldId &field_id) {
	auto field_id_value = Value::BIGINT(NumericCast<int64_t>(field_id.GetFieldIndex().index));
	if (!field_id.HasChildren()) {
		// primitive type - return the field-id directly
		return field_id_value;
	}
	// nested type - generate a struct and recurse into children
	child_list_t<Value> values;
	values.emplace_back("__duckdb_field_id", std::move(field_id_value));
	for (auto &child : field_id.Children()) {
		values.emplace_back(child->Name(), GetFieldIdValue(*child));
	}
	return Value::STRUCT(std::move(values));
}

static bool WriteRowId(InsertVirtualColumns virtual_columns) {
	return virtual_columns == InsertVirtualColumns::WRITE_ROW_ID ||
	       virtual_columns == InsertVirtualColumns::WRITE_ROW_ID_AND_SNAPSHOT_ID;
}

static bool WriteSnapshotId(InsertVirtualColumns virtual_columns) {
	return virtual_columns == InsertVirtualColumns::WRITE_SNAPSHOT_ID ||
	       virtual_columns == InsertVirtualColumns::WRITE_ROW_ID_AND_SNAPSHOT_ID;
}

static Value WrittenFieldIds(DuckLakeFieldData &field_data, InsertVirtualColumns virtual_columns,
                             const string &row_id_name, const string &snapshot_id_name) {
	child_list_t<Value> values;
	for (idx_t c_idx = 0; c_idx < field_data.GetColumnCount(); c_idx++) {
		auto &field_id = field_data.GetByRootIndex(PhysicalIndex(c_idx));
		values.emplace_back(field_id.Name(), GetFieldIdValue(field_id));
	}
	if (WriteRowId(virtual_columns)) {
		values.emplace_back(row_id_name, Value::BIGINT(MultiFileReader::ROW_ID_FIELD_ID));
	}
	if (WriteSnapshotId(virtual_columns)) {
		values.emplace_back(snapshot_id_name,
		                    Value::BIGINT(MultiFileReader::LAST_UPDATED_SEQUENCE_NUMBER_ID));
	}
	return Value::STRUCT(std::move(values));
}

DuckLakeCopyOptions::DuckLakeCopyOptions(unique_ptr<CopyInfo> info_p, CopyFunction copy_function_p)
    : info(std::move(info_p)), copy_function(std::move(copy_function_p)) {
}

DuckLakeCopyInput::DuckLakeCopyInput(ClientContext &context, DuckLakeTableEntry &table, const string &hive_partition)
    : catalog(table.ParentCatalog().Cast<DuckLakeCatalog>()), columns(table.GetColumns()),
      data_path(table.DataPath() + hive_partition) {
	partition_data = table.GetPartitionData();
	field_data = table.GetFieldData();
	schema_id = table.ParentSchema().Cast<DuckLakeSchemaEntry>().GetSchemaId();
	table_id = table.GetTableId();
	encryption_key = catalog.GenerateEncryptionKey(context);
}

DuckLakeCopyInput::DuckLakeCopyInput(ClientContext &context, DuckLakeSchemaEntry &schema, const ColumnList &columns,
                                     const string &data_path_p)
    : catalog(schema.ParentCatalog().Cast<DuckLakeCatalog>()), columns(columns), data_path(data_path_p) {
	schema_id = schema.GetSchemaId();
	encryption_key = catalog.GenerateEncryptionKey(context);
}

static void StripTrailingSeparator(FileSystem &fs, string &path) {
	auto sep = fs.PathSeparator(path);
	if (!StringUtil::EndsWith(path, sep)) {
		return;
	}
	path = path.substr(0, path.size() - sep.size());
}

const DuckLakeFieldId &DuckLakeInsert::GetTopLevelColumn(DuckLakeCopyInput &copy_input, FieldIndex field_id,
                                                         optional_idx &index) {
	if (!copy_input.field_data) {
		throw InvalidInputException("Partitioning requires field ids");
	}
	auto entry = copy_input.field_data->GetByFieldIndex(field_id);
	if (!entry) {
		throw InvalidInputException("Partitioned column not found");
	}
	auto &top_level_field_ids = copy_input.field_data->GetFieldIds();
	for (idx_t col_idx = 0; col_idx < top_level_field_ids.size(); col_idx++) {
		if (top_level_field_ids[col_idx].get() == entry.get()) {
			index = col_idx;
			return *entry;
		}
	}
	throw InvalidInputException("Partitioning is only supported on top-level columns");
}

static unique_ptr<Expression> CreateColumnReference(DuckLakeCopyInput &copy_input, const LogicalType &type,
                                                    idx_t column_index) {
	if (copy_input.get_table_index.IsValid()) {
		// logical plan generation: generate a bound column ref
		ColumnBinding column_binding(copy_input.get_table_index.GetIndex(), column_index);
		return make_uniq<BoundColumnRefExpression>(type, column_binding);
	}
	// physical plan generation: generate a reference directly
	return make_uniq<BoundReferenceExpression>(type, column_index);
}

static unique_ptr<Expression> GetColumnReference(DuckLakeCopyInput &copy_input, FieldIndex field_id) {
	optional_idx index;
	auto &column_field_id = DuckLakeInsert::GetTopLevelColumn(copy_input, field_id, index);
	return CreateColumnReference(copy_input, column_field_id.Type(), index.GetIndex());
}

static unique_ptr<Expression> GetPartitionExpression(ClientContext &context, DuckLakeCopyInput &copy_input,
                                                     const DuckLakePartitionField &field) {
	auto column_expr = GetColumnReference(copy_input, field.field_id);
	return DuckLakePartitionUtils::ApplyPartitionTransform(context, std::move(column_expr), field);
}

static string GetPartitionExpressionName(DuckLakeCopyInput &copy_input, const DuckLakePartitionField &field,
                                         case_insensitive_set_t &names) {
	auto field_id = copy_input.field_data->GetByFieldIndex(field.field_id);
	return DuckLakePartitionUtils::GetPartitionKeyName(field.transform.type, field_id->Name(), names);
}

static void GeneratePartitionExpressions(ClientContext &context, DuckLakeCopyInput &copy_input,
                                         DuckLakeCopyOptions &copy_options) {
	bool all_identity = true;
	for (auto &field : copy_input.partition_data->fields) {
		if (field.transform.type != DuckLakeTransformType::IDENTITY) {
			all_identity = false;
			break;
		}
	}
	if (all_identity) {
		// all transforms are identity transforms - we can partition on the columns directly
		// just set up the correct references to the partition columns
		for (auto &field : copy_input.partition_data->fields) {
			optional_idx col_idx;
			DuckLakeInsert::GetTopLevelColumn(copy_input, field.field_id, col_idx);
			copy_options.partition_columns.push_back(col_idx.GetIndex());
		}
		return;
	}
	idx_t virtual_column_count;
	switch (copy_input.virtual_columns) {
	case InsertVirtualColumns::WRITE_ROW_ID:
	case InsertVirtualColumns::WRITE_SNAPSHOT_ID:
		virtual_column_count = 1;
		break;
	case InsertVirtualColumns::WRITE_ROW_ID_AND_SNAPSHOT_ID:
		virtual_column_count = 2;
		break;
	default:
		virtual_column_count = 0;
		break;
	}
	// if we have partition columns that are NOT identity, we need to compute them separately, and NOT write them
	idx_t partition_column_start = copy_input.columns.PhysicalColumnCount() + virtual_column_count;
	for (idx_t part_idx = 0; part_idx < copy_input.partition_data->fields.size(); part_idx++) {
		copy_options.partition_columns.push_back(partition_column_start++);
	}
	copy_options.write_partition_columns = false;

	idx_t col_idx = 0;
	for (auto &col : copy_input.columns.Physical()) {
		copy_options.projection_list.push_back(CreateColumnReference(copy_input, col.Type(), col_idx++));
	}
	// push any projected virtual columns
	for (idx_t i = 0; i < virtual_column_count; i++) {
		copy_options.projection_list.push_back(CreateColumnReference(copy_input, LogicalType::BIGINT, col_idx++));
	}
	// push the partition expressions
	case_insensitive_set_t names;
	for (auto &field : copy_input.partition_data->fields) {
		auto expr = GetPartitionExpression(context, copy_input, field);
		copy_options.names.push_back(GetPartitionExpressionName(copy_input, field, names));
		names.insert(copy_options.names.back());
		copy_options.expected_types.push_back(expr->return_type);
		copy_options.projection_list.push_back(std::move(expr));
	}
}

DuckLakeCopyOptions DuckLakeInsert::GetCopyOptions(ClientContext &context, DuckLakeCopyInput &copy_input) {
	if (DuckLakeVortex::GetFormat(context, copy_input.catalog, copy_input.table_id) == DataFileFormat::VORTEX) {
		auto result = DuckLakeVortex::CopyOptions(context, copy_input);
		StripTrailingSeparator(FileSystem::GetFileSystem(context), result.file_path);
		return result;
	}
	auto info = make_uniq<CopyInfo>();
	auto &catalog = copy_input.catalog;
	info->file_path = copy_input.data_path;
	info->format = "parquet";
	info->is_from = false;
	// generate the field ids to be written by the parquet writer
	shared_ptr<DuckLakeFieldData> generated_ids;
	if (!copy_input.field_data) {
		// CTAS - generate new ids from columns
		generated_ids = DuckLakeFieldData::FromColumns(copy_input.columns);
	}
	auto &field_ids = copy_input.field_data ? *copy_input.field_data : *generated_ids;
	auto row_id_name = DuckLakeUtil::InternalFileColumnName(copy_input.columns, "_ducklake_internal_row_id");
	auto snapshot_id_name = DuckLakeUtil::InternalFileColumnName(copy_input.columns, "_ducklake_internal_snapshot_id");
	vector<Value> field_input;
	field_input.push_back(WrittenFieldIds(field_ids, copy_input.virtual_columns, row_id_name, snapshot_id_name));
	info->options["field_ids"] = std::move(field_input);
	if (!copy_input.encryption_key.empty()) {
		child_list_t<Value> values;
		values.emplace_back("footer_key_value", Value::BLOB_RAW(copy_input.encryption_key));
		vector<Value> encryption_input;
		encryption_input.push_back(Value::STRUCT(std::move(values)));
		info->options["encryption_config"] = std::move(encryption_input);
	}
	auto &schema_id = copy_input.schema_id;
	auto &table_id = copy_input.table_id;
	string parquet_compression;
	if (catalog.TryGetConfigOption(context, "parquet_compression", parquet_compression, schema_id, table_id)) {
		info->options["compression"].emplace_back(parquet_compression);
	}
	string parquet_version;
	if (catalog.TryGetConfigOption(context, "parquet_version", parquet_version, schema_id, table_id)) {
		info->options["parquet_version"].emplace_back(parquet_version);
	}
	string parquet_compression_level;
	if (catalog.TryGetConfigOption(context, "parquet_compression_level", parquet_compression_level, schema_id, table_id)) {
		info->options["compression_level"].emplace_back(parquet_compression_level);
	}
	string row_group_size;
	if (catalog.TryGetConfigOption(context, "parquet_row_group_size", row_group_size, schema_id, table_id)) {
		info->options["row_group_size"].emplace_back(row_group_size);
	}
	string row_group_size_bytes;
	if (catalog.TryGetConfigOption(context, "parquet_row_group_size_bytes", row_group_size_bytes, schema_id, table_id)) {
		info->options["row_group_size_bytes"].emplace_back(row_group_size_bytes + " bytes");
	}
	string per_thread_output_str;
	bool per_thread_output = false;
	if (catalog.TryGetConfigOption(context, "per_thread_output", per_thread_output_str, schema_id, table_id)) {
		per_thread_output = per_thread_output_str == "true";
	}
	idx_t target_file_size = catalog.GetTargetFileSize(context, schema_id, table_id);

	// Always use native parquet geometry for writing
	info->options["geoparquet_version"].emplace_back("NONE");

	// Get Parquet Copy function
	auto &copy_fun = DuckLakeFunctions::GetCopyFunction(context, "parquet");

	auto &fs = FileSystem::GetFileSystem(context);
	DuckLakeUtil::EnsureDirectoryExists(fs, copy_input.data_path);

	// Bind Copy Function
	CopyFunctionBindInput bind_input(*info);

	auto names_to_write = copy_input.columns.GetColumnNames();
	auto types_to_write = copy_input.columns.GetColumnTypes();
	if (WriteRowId(copy_input.virtual_columns)) {
		names_to_write.push_back(row_id_name);
		types_to_write.push_back(LogicalType::BIGINT);
	}
	if (WriteSnapshotId(copy_input.virtual_columns)) {
		names_to_write.push_back(snapshot_id_name);
		types_to_write.push_back(LogicalType::BIGINT);
	}

	vector<LogicalType> casted_types;
	for (const auto &type : types_to_write) {
		if (DuckLakeTypes::RequiresCast(type)) {
			casted_types.push_back(DuckLakeTypes::GetCastedType(type));
		} else {
			casted_types.push_back(type);
		}
	}

	auto function_data = copy_fun.function.copy_to_bind(context, bind_input, names_to_write, casted_types);

	DuckLakeCopyOptions result(std::move(info), copy_fun.function);
	result.bind_data = std::move(function_data);

	result.use_tmp_file = false;
	if (copy_input.partition_data) {
		result.filename_pattern.SetFilenamePattern("ducklake-{uuidv7}");
		result.partition_output = true;
		result.write_empty_file = true;
		result.rotate = false;
	} else {
		result.filename_pattern.SetFilenamePattern("ducklake-{uuidv7}");
		result.partition_output = false;
		result.write_empty_file = false;
		// file_size_bytes is currently only supported for unpartitioned writes
		result.file_size_bytes = target_file_size;
		result.rotate = true;
	}
	result.file_path = copy_input.data_path;
	StripTrailingSeparator(fs, result.file_path);
	result.file_extension = "parquet";
	result.overwrite_mode = CopyOverwriteMode::COPY_OVERWRITE_OR_IGNORE;
	result.per_thread_output = per_thread_output;
	result.write_partition_columns = true;
	result.return_type = CopyFunctionReturnType::WRITTEN_FILE_STATISTICS;
	result.names = names_to_write;
	result.expected_types = types_to_write;

	if (copy_input.partition_data) {
		// we are partitioning - generate partition expressions (if any)
		GeneratePartitionExpressions(context, copy_input, result);
	}
	return result;
}

static void GenerateProjection(ClientContext &context, PhysicalPlanGenerator &planner,
                               vector<unique_ptr<Expression>> &expressions, optional_ptr<PhysicalOperator> &plan) {
	// push the projection
	vector<LogicalType> types;
	for (auto &expr : expressions) {
		types.push_back(expr->return_type);
	}
	auto &proj =
	    planner.Make<PhysicalProjection>(std::move(types), std::move(expressions), plan->estimated_cardinality);
	proj.children.push_back(*plan);
	plan = proj;
}

void DuckLakeInsert::InsertCasts(const vector<LogicalType> &types, ClientContext &context,
                                 PhysicalPlanGenerator &planner, optional_ptr<PhysicalOperator> &plan) {
	vector<unique_ptr<Expression>> expressions;
	idx_t col_idx = 0;
	for (auto &expected_type : types) {
		auto expr = make_uniq<BoundReferenceExpression>(expected_type, col_idx++);
		if (DuckLakeTypes::RequiresCast(expected_type)) {
			auto new_type = DuckLakeTypes::GetCastedType(expected_type);
			expressions.push_back(BoundCastExpression::AddCastToType(context, std::move(expr), new_type));
		} else {
			expressions.push_back(std::move(expr));
		}
	}
	GenerateProjection(context, planner, expressions, plan);
}

unique_ptr<LogicalOperator> DuckLakeInsert::InsertCasts(Binder &binder, unique_ptr<LogicalOperator> &plan) {
	vector<unique_ptr<Expression>> cast_expressions;

	auto &types = plan->types;
	auto bindings = plan->GetColumnBindings();

	for (idx_t col_idx = 0; col_idx < types.size(); col_idx++) {
		auto &type = types[col_idx];
		auto &binding = bindings[col_idx];
		auto ref_expr = make_uniq<BoundColumnRefExpression>(type, binding);
		if (DuckLakeTypes::RequiresCast(type)) {
			auto new_type = DuckLakeTypes::GetCastedType(type);
			cast_expressions.push_back(
			    BoundCastExpression::AddCastToType(binder.context, std::move(ref_expr), new_type));
		} else {
			cast_expressions.push_back(std::move(ref_expr));
		}
	}

	auto result = make_uniq<LogicalProjection>(binder.GenerateTableIndex(), std::move(cast_expressions));
	result->children.push_back(std::move(plan));

	return std::move(result);
}

PhysicalOperator &DuckLakeInsert::PlanCopyForInsert(ClientContext &context, PhysicalPlanGenerator &planner,
                                                    DuckLakeCopyInput &copy_input,
                                                    optional_ptr<PhysicalOperator> plan) {
	bool is_encrypted = !copy_input.encryption_key.empty();
	auto copy_options = GetCopyOptions(context, copy_input);
	if (!copy_options.projection_list.empty() && plan) {
		// generate a projection
		GenerateProjection(context, planner, copy_options.projection_list, plan);
	}

	if (DuckLakeTypes::RequiresCast(copy_options.expected_types)) {
		// Insert a cast projection
		if (plan) {
			InsertCasts(copy_options.expected_types, context, planner, plan);
			// Update the expected types to match the cast types
			copy_options.expected_types = plan->types;
		} else {
			// Still update types. If there is no child-plan node, we expect that whoever inserts chunks (e.g.
			// DuckLakeUpdate, DuckLakeMergeInsert) directly into the physical copy operator will pre-cast the data.
			for (auto &type : copy_options.expected_types) {
				if (DuckLakeTypes::RequiresCast(type)) {
					type = DuckLakeTypes::GetCastedType(type);
				}
			}
		}
	}

	auto copy_return_types = GetCopyFunctionReturnLogicalTypes(CopyFunctionReturnType::WRITTEN_FILE_STATISTICS);
	auto &physical_copy = planner
	                          .Make<PhysicalCopyToFile>(copy_return_types, std::move(copy_options.copy_function),
	                                                    std::move(copy_options.bind_data), 1)
	                          .Cast<PhysicalCopyToFile>();

	physical_copy.file_path = std::move(copy_options.file_path);
	physical_copy.use_tmp_file = copy_options.use_tmp_file;
	physical_copy.filename_pattern = std::move(copy_options.filename_pattern);
	physical_copy.file_extension = std::move(copy_options.file_extension);
	physical_copy.overwrite_mode = copy_options.overwrite_mode;
	physical_copy.per_thread_output = copy_options.per_thread_output;
	physical_copy.file_size_bytes = copy_options.file_size_bytes;
	physical_copy.rotate = copy_options.rotate;
	physical_copy.return_type = copy_options.return_type;

	physical_copy.partition_output = copy_options.partition_output;
	physical_copy.write_partition_columns = copy_options.write_partition_columns;
	physical_copy.write_empty_file = copy_options.write_empty_file;
	physical_copy.partition_columns = std::move(copy_options.partition_columns);
	physical_copy.names = std::move(copy_options.names);
	physical_copy.expected_types = std::move(copy_options.expected_types);
	physical_copy.parallel = true;
	physical_copy.hive_file_pattern =
	    copy_input.catalog.UseHiveFilePattern(context, !is_encrypted, copy_input.schema_id, copy_input.table_id);
	if (plan) {
		physical_copy.children.push_back(*plan);
	}

	return physical_copy;
}

PhysicalOperator &DuckLakeInsert::PlanInsert(ClientContext &context, PhysicalPlanGenerator &planner,
                                             DuckLakeTableEntry &table, string encryption_key,
                                             DataFileFormat file_format) {
	auto partition_data = table.GetPartitionData();
	optional_idx partition_id;
	if (partition_data) {
		partition_id = partition_data->partition_id;
	}
	vector<LogicalType> return_types;
	return_types.emplace_back(LogicalType::BIGINT);
	return planner.Make<DuckLakeInsert>(return_types, table, partition_id, std::move(encryption_key), file_format);
}

string DuckLakeCatalog::GenerateEncryptionKey(ClientContext &context) const {
	if (Encryption() != DuckLakeEncryption::ENCRYPTED) {
		// not encrypted
		return string();
	}
	// generate an encryption key
	auto &engine = RandomEngine::Get(context);
	static constexpr const idx_t ENCRYPTION_KEY_SIZE = 16;
	data_t bytes[ENCRYPTION_KEY_SIZE];
	for (idx_t i = 0; i < ENCRYPTION_KEY_SIZE; i += 4) {
		*reinterpret_cast<uint32_t *>(bytes + i) = engine.NextRandomInteger();
	}
	return string(char_ptr_cast(bytes), ENCRYPTION_KEY_SIZE);
}

static void ResolveColumnRefs(unique_ptr<Expression> &expr) {
	if (expr->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
		auto &col_ref = expr->Cast<BoundColumnRefExpression>();
		expr = make_uniq<BoundReferenceExpression>(col_ref.return_type,
		                                           NumericCast<storage_t>(col_ref.binding.column_index));
		return;
	}
	ExpressionIterator::EnumerateChildren(*expr, [](unique_ptr<Expression> &child) { ResolveColumnRefs(child); });
}

static optional_ptr<PhysicalOperator> PlanInsertSort(ClientContext &context, PhysicalPlanGenerator &planner,
                                                     PhysicalOperator &plan, DuckLakeTableEntry &table,
                                                     optional_ptr<DuckLakeSort> sort_data) {
	// Parse the sort expressions from the sort_data
	auto pre_bound_orders = DuckLakeCompactor::ParseSortOrders(*sort_data);
	if (pre_bound_orders.empty()) {
		return nullptr;
	}

	// Validate all column references in sort expressions exist in the table
	DuckLakeTableEntry::ValidateSortExpressionColumns(context, table, pre_bound_orders);

	// Bind the ORDER BY expressions
	auto binder = Binder::CreateBinder(context);
	idx_t table_index = 0;
	auto orders = DuckLakeCompactor::BindSortOrders(*binder, table, table_index, pre_bound_orders);

	// Convert BoundColumnRefExpression to BoundReferenceExpression for physical plan
	for (auto &order : orders) {
		ResolveColumnRefs(order.expression);
	}

	// Create identity projection map
	vector<idx_t> projection_map;
	for (idx_t i = 0; i < plan.types.size(); i++) {
		projection_map.push_back(i);
	}

	auto &order_op = planner.Make<PhysicalOrder>(plan.types, std::move(orders), std::move(projection_map),
	                                             plan.estimated_cardinality);
	order_op.children.push_back(plan);
	return &order_op;
}

class DuckLakeVerifyNotNull : public PhysicalOperator {
public:
	DuckLakeVerifyNotNull(PhysicalPlan &physical_plan, PhysicalOperator &child, DuckLakeTableEntry &table)
	    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, child.types, child.estimated_cardinality),
	      table(table) {
		children.push_back(child);
	}

	OperatorResultType Execute(ExecutionContext &, DataChunk &input, DataChunk &chunk, GlobalOperatorState &,
	                           OperatorState &) const override {
		table.VerifyNotNull(input);
		chunk.Reference(input);
		return OperatorResultType::NEED_MORE_INPUT;
	}

	bool ParallelOperator() const override {
		return true;
	}

	string GetName() const override {
		return "DUCKLAKE_VERIFY_NOT_NULL";
	}

private:
	DuckLakeTableEntry &table;
};

PhysicalOperator &DuckLakeCatalog::PlanInsert(ClientContext &context, PhysicalPlanGenerator &planner, LogicalInsert &op,
                                              optional_ptr<PhysicalOperator> plan) {
	if (op.return_chunk) {
		throw BinderException("RETURNING clause not yet supported for insertion into DuckLake table");
	}
	if (op.on_conflict_info.action_type != OnConflictAction::THROW) {
		throw BinderException("ON CONFLICT clause not yet supported for insertion into DuckLake table");
	}
	if (!op.column_index_map.empty()) {
		plan = planner.ResolveDefaultsProjection(op, *plan);
	}
	auto &ducklake_table = op.table.Cast<DuckLakeTableEntry>();

	// Sort data according to the table's SET SORTED BY configuration
	auto sort_data = ducklake_table.GetSortData();
	auto &ducklake_schema_for_sort = ducklake_table.ParentSchema().Cast<DuckLakeSchemaEntry>();
	bool sort_on_insert = GetConfigOption<string>(context, "sort_on_insert", ducklake_schema_for_sort.GetSchemaId(),
	                                              ducklake_table.GetTableId(), "true") == "true";
	if (sort_data && sort_on_insert) {
		auto sorted_plan = PlanInsertSort(context, planner, *plan, ducklake_table, sort_data);
		if (sorted_plan) {
			plan = sorted_plan;
		}
	}

#ifdef DUCKLAKE_VANE_DISTRIBUTED
	optional_ptr<PhysicalOperator> distributed_plan = plan;
#endif

	if (!ducklake_table.GetNotNullFields().empty()) {
		plan = planner.Make<DuckLakeVerifyNotNull>(*plan, ducklake_table);
	}

	optional_ptr<DuckLakeInlineData> inline_data;

	idx_t data_inlining_row_limit = GetInliningLimit(context, ducklake_table);
	if (data_inlining_row_limit > 0) {
		plan = planner.Make<DuckLakeInlineData>(*plan, data_inlining_row_limit);
		inline_data = plan->Cast<DuckLakeInlineData>();

		// When sort_on_insert=false but inlining is enabled, add sorting AFTER
		// the inline data operator. Data that exceeds the inlining limit passes
		// through to parquet files and must be sorted. Data that is inlined
		// (absorbed by DuckLakeInlineData) never reaches this sort operator.
		if (sort_data && !sort_on_insert) {
			auto sorted_plan = PlanInsertSort(context, planner, *plan, ducklake_table, sort_data);
			if (sorted_plan) {
				plan = sorted_plan;
			}
		}
#ifdef DUCKLAKE_VANE_DISTRIBUTED
		if (sort_data && !sort_on_insert) {
			auto sorted_plan = PlanInsertSort(context, planner, *distributed_plan, ducklake_table, sort_data);
			if (sorted_plan) {
				distributed_plan = sorted_plan;
			}
		}
#endif
	}
	DuckLakeCopyInput copy_input(context, ducklake_table);
	auto &physical_copy = DuckLakeInsert::PlanCopyForInsert(context, planner, copy_input, plan);
	auto &insert =
	    DuckLakeInsert::PlanInsert(context, planner, ducklake_table, std::move(copy_input.encryption_key),
	                               DataFileFormatFromString(physical_copy.Cast<PhysicalCopyToFile>().file_extension));
#ifdef DUCKLAKE_VANE_DISTRIBUTED
	DuckLakeCopyInput distributed_copy_input(context, ducklake_table);
	auto &distributed_copy =
	    DuckLakeInsert::PlanCopyForInsert(context, planner, distributed_copy_input, distributed_plan)
	        .Cast<PhysicalCopyToFile>();
	insert.Cast<DuckLakeInsert>().ConfigureDistributedInsert(context, distributed_copy);
#endif
	if (inline_data) {
		inline_data->insert = insert.Cast<DuckLakeInsert>();
	}
	insert.children.push_back(physical_copy);
	return insert;
}

PhysicalOperator &DuckLakeCatalog::PlanCreateTableAs(ClientContext &context, PhysicalPlanGenerator &planner,
                                                     LogicalCreateTable &op, PhysicalOperator &plan) {
	auto &create_info = op.info->Base();
	auto &columns = create_info.columns;
	auto &duck_transaction = DuckLakeTransaction::Get(context, *this);
	auto &duck_schema = op.schema.Cast<DuckLakeSchemaEntry>();
	// FIXME: if table already exists and we are doing CREATE IF NOT EXISTS - skip
	reference<PhysicalOperator> root = plan;
	optional_ptr<DuckLakeInlineData> inline_data;
	idx_t data_inlining_row_limit = DataInliningRowLimit(context, duck_schema.GetSchemaId(), TableIndex());
	auto &metadata_manager = duck_transaction.GetMetadataManager();
	if (data_inlining_row_limit > 0 && metadata_manager.CanInlineColumns(columns)) {
		root = planner.Make<DuckLakeInlineData>(root.get(), data_inlining_row_limit);
		inline_data = root.get().Cast<DuckLakeInlineData>();
	}
	for (auto &col : op.info->Base().columns.Logical()) {
		DuckLakeTypes::CheckSupportedType(col.Type());
	}
	auto table_uuid = duck_transaction.GenerateUUID();
	auto table_data_path =
	    duck_schema.DataPath() + DuckLakeCatalog::GeneratePathFromName(table_uuid, create_info.table);

	DuckLakeCopyInput copy_input(context, duck_schema, columns, table_data_path);
	auto &physical_copy = DuckLakeInsert::PlanCopyForInsert(context, planner, copy_input, root.get());
	auto &insert = planner.Make<DuckLakeInsert>(op.types, op.schema, std::move(op.info), std::move(table_uuid),
	                                            std::move(table_data_path), std::move(copy_input.encryption_key));
#ifdef DUCKLAKE_VANE_DISTRIBUTED
	auto distributed_field_data = DuckLakeFieldData::FromColumns(columns);
	auto distributed_partition = PlanDuckLakeDistributedCTASPartition(
	    columns, *distributed_field_data, insert.Cast<DuckLakeInsert>().info->Base().partition_keys);
	DuckLakeCopyInput distributed_copy_input(context, duck_schema, columns,
	                                         insert.Cast<DuckLakeInsert>().table_data_path);
	distributed_copy_input.field_data = distributed_field_data.get();
	distributed_copy_input.partition_data = distributed_partition.get();
	auto &distributed_copy =
	    DuckLakeInsert::PlanCopyForInsert(context, planner, distributed_copy_input, &plan).Cast<PhysicalCopyToFile>();
	insert.Cast<DuckLakeInsert>().ConfigureDistributedCTAS(context, distributed_copy, std::move(distributed_field_data),
	                                                       std::move(distributed_partition));
#endif
	if (inline_data) {
		inline_data->insert = insert.Cast<DuckLakeInsert>();
	}
	insert.children.push_back(physical_copy);
	return insert;
}

} // namespace duckdb
