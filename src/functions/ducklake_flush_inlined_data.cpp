#include "functions/ducklake_table_functions.hpp"
#include "storage/ducklake_transaction.hpp"
#include "storage/ducklake_catalog.hpp"
#include "storage/ducklake_schema_entry.hpp"
#include "storage/ducklake_table_entry.hpp"
#include "storage/ducklake_insert.hpp"
#include "storage/ducklake_multi_file_reader.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_copy_to_file.hpp"
#include "duckdb/planner/operator/logical_extension_operator.hpp"
#include "duckdb/planner/operator/logical_set_operation.hpp"
#include "storage/ducklake_compaction.hpp"
#include "duckdb/common/multi_file/multi_file_function.hpp"
#include "storage/ducklake_multi_file_list.hpp"
#include "duckdb/planner/tableref/bound_at_clause.hpp"
#include "duckdb/planner/operator/logical_empty_result.hpp"
#include "storage/ducklake_flush_data.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/catalog/catalog_entry/aggregate_function_catalog_entry.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "storage/ducklake_delete.hpp"
#include "storage/ducklake_delete_filter.hpp"
#include "duckdb/common/types/blob.hpp"
#include "functions/ducklake_compaction_functions.hpp"
#include "storage/ducklake_sort_data.hpp"
#include "common/ducklake_util.hpp"
#include "common/parquet_file_scanner.hpp"
#include "storage/ducklake_vortex.hpp"

namespace duckdb {

static void AttachDeleteFilesToWrittenFiles(vector<DuckLakeDeleteFile> &delete_files,
                                            vector<DuckLakeDataFile> &written_files) {
	unordered_map<string, reference<DuckLakeDataFile>> file_map;
	file_map.reserve(written_files.size());
	for (auto &written_file : written_files) {
		file_map.emplace(written_file.file_name, written_file);
	}
	for (auto &delete_file : delete_files) {
		auto it = file_map.find(delete_file.data_file_path);
		if (it != file_map.end()) {
			it->second.get().delete_files.push_back(std::move(delete_file));
		}
	}
}

//===--------------------------------------------------------------------===//
// Flush Data Operator
//===--------------------------------------------------------------------===//
DuckLakeFlushData::DuckLakeFlushData(PhysicalPlan &physical_plan, const vector<LogicalType> &types,
                                     DuckLakeTableEntry &table, DuckLakeInlinedTableInfo inlined_table_p,
                                     string encryption_key_p, optional_idx partition_id,
                                     string result_schema_p, string result_table_p, PhysicalOperator &child,
                                     DataFileFormat file_format_p)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, types, 0), table(table),
      inlined_table(std::move(inlined_table_p)), encryption_key(std::move(encryption_key_p)),
      partition_id(partition_id), result_schema(std::move(result_schema_p)), result_table(std::move(result_table_p)),
      file_format(file_format_p) {
	children.push_back(child);
}

//===--------------------------------------------------------------------===//
// Source State
//===--------------------------------------------------------------------===//
class DuckLakeFlushDataSourceState : public GlobalSourceState {
public:
	DuckLakeFlushDataSourceState() : returned_result(false) {
	}
	bool returned_result;
};

unique_ptr<GlobalSourceState> DuckLakeFlushData::GetGlobalSourceState(ClientContext &context) const {
	return make_uniq<DuckLakeFlushDataSourceState>();
}

//===--------------------------------------------------------------------===//
// GetData
//===--------------------------------------------------------------------===//
SourceResultType DuckLakeFlushData::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                    OperatorSourceInput &input) const {
	auto &source_state = input.global_state.Cast<DuckLakeFlushDataSourceState>();
	if (source_state.returned_result) {
		return SourceResultType::FINISHED;
	}
	source_state.returned_result = true;

	auto &gstate = this->sink_state->Cast<DuckLakeInsertGlobalState>();
	chunk.SetCardinality(1);
	chunk.SetValue(0, 0, Value(result_schema));
	chunk.SetValue(1, 0, Value(result_table));
	chunk.SetValue(2, 0, Value::BIGINT(static_cast<int64_t>(gstate.rows_flushed)));
	return SourceResultType::FINISHED;
}

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
unique_ptr<GlobalSinkState> DuckLakeFlushData::GetGlobalSinkState(ClientContext &context) const {
	return make_uniq<DuckLakeInsertGlobalState>(context, table, file_format);
}

SinkResultType DuckLakeFlushData::Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const {
	auto &global_state = input.global_state.Cast<DuckLakeInsertGlobalState>();
	DuckLakeInsert::AddWrittenFiles(global_state, chunk, encryption_key, partition_id, true);
	return SinkResultType::NEED_MORE_INPUT;
}

//===--------------------------------------------------------------------===//
// Finalize
//===--------------------------------------------------------------------===//
using DeletesPerFile = unordered_map<string, set<PositionWithSnapshot>>;

struct UncommittedFlushFiles {
	explicit UncommittedFlushFiles(FileSystem &fs) : fs(fs) {
	}
	~UncommittedFlushFiles() {
		for (auto &path : paths) {
			try {
				fs.TryRemoveFile(path);
			} catch (...) {
				// Keep the error that stopped the flush.
			}
		}
	}

	FileSystem &fs;
	vector<string> paths;
};

static void ScanFlushedIdentities(ClientContext &context, const DuckLakeDataFile &file, const ColumnList &columns,
                                  const std::function<void(idx_t, int64_t, int64_t)> &visit) {
	if (file.format == DataFileFormat::VORTEX) {
		DuckLakeVortex::ScanFlushIdentities(context, file, visit);
		return;
	}
	DuckLakeFileData source;
	source.path = file.file_name;
	source.file_size_bytes = file.file_size_bytes;
	source.footer_size = file.footer_size;
	source.encryption_key = file.encryption_key;
	ParquetFileScanner scanner(context, source);
	auto row_index = scanner.FindColumn(DuckLakeUtil::InternalFileColumnName(columns, "_ducklake_internal_row_id"));
	auto begin_index = scanner.FindColumn(DuckLakeUtil::InternalFileColumnName(columns, "_ducklake_internal_snapshot_id"));
	if (!row_index.IsValid() || !begin_index.IsValid() ||
	    scanner.GetTypes()[row_index.GetIndex()] != LogicalType::BIGINT ||
	    scanner.GetTypes()[begin_index.GetIndex()] != LogicalType::BIGINT) {
		throw InvalidInputException("Flushed Parquet file is missing its row identity columns");
	}
	scanner.SetColumnIds({row_index.GetIndex(), begin_index.GetIndex(), MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER});
	DataChunk chunk;
	chunk.Initialize(context, {LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::BIGINT});
	idx_t count = 0;
	while (scanner.Scan(chunk)) {
		if (context.IsInterrupted()) {
			throw InterruptException();
		}
		for (idx_t i = 0; i < chunk.size(); i++) {
			auto row = chunk.GetValue(0, i);
			auto begin = chunk.GetValue(1, i);
			auto position = chunk.GetValue(2, i);
			if (row.IsNull() || begin.IsNull() || position.IsNull() || position.GetValue<int64_t>() < 0) {
				throw InvalidInputException("Invalid flushed Parquet row identity");
			}
			visit(position.GetValue<idx_t>(), row.GetValue<int64_t>(), begin.GetValue<int64_t>());
			count++;
		}
	}
	if (count != file.row_count) {
		throw InvalidInputException("Flushed Parquet row identity count changed");
	}
}

SinkFinalizeType DuckLakeFlushData::Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
                                             OperatorSinkFinalizeInput &input) const {
	auto &global_state = input.global_state.Cast<DuckLakeInsertGlobalState>();
	auto &fs = FileSystem::GetFileSystem(context);
	UncommittedFlushFiles cleanup(fs);
	for (auto &file : global_state.written_files) {
		if (file.created_by_ducklake) {
			cleanup.paths.push_back(file.file_name);
		}
	}
	auto &transaction = DuckLakeTransaction::Get(context, global_state.table.catalog);
	auto maintenance = transaction.PreparePostgresMaintenance("flush DuckLake inline rows", false);
	transaction.AcquirePostgresInlineSnapshot(true);
	auto snapshot = transaction.GetSnapshot();

	if (!global_state.written_files.empty()) {
		DeletesPerFile deletes_per_file;
		// Compute masks from the identities actually written, not from a second
		// evaluation of user sorting/partition expressions in a different session.
		map<pair<int64_t, int64_t>, int64_t> deleted;
		auto result = transaction.Query(snapshot, StringUtil::Format(R"(
SELECT row_id, begin_snapshot, end_snapshot FROM {METADATA_CATALOG}.%s
WHERE begin_snapshot <= {SNAPSHOT_ID} AND end_snapshot IS NOT NULL
)", DuckLakeUtil::SQLIdentifierToString(inlined_table.table_name)));
		if (result->HasError()) {
			result->GetErrorObject().Throw("Failed to read flushed DuckLake row identities: ");
		}
		for (auto &row : *result) {
			auto key = make_pair(row.GetValue<int64_t>(0), row.GetValue<int64_t>(1));
			if (!deleted.emplace(key, row.GetValue<int64_t>(2)).second) {
				throw InvalidInputException("Duplicate DuckLake inline row identity");
			}
		}
		if (!deleted.empty()) {
			for (auto &file : global_state.written_files) {
				auto visit = [&](idx_t position, int64_t row, int64_t begin) {
					if (position >= file.row_count) {
						throw InvalidInputException("Flushed DuckLake row position exceeds its file");
					}
					auto entry = deleted.find(make_pair(row, begin));
					if (entry != deleted.end()) {
						deletes_per_file[file.file_name].insert({NumericCast<int64_t>(position), entry->second});
						deleted.erase(entry);
					}
				};
				ScanFlushedIdentities(context, file, global_state.table.GetColumns(), visit);
			}
			if (!deleted.empty()) {
				throw InvalidInputException("Flushed DuckLake file omitted a deleted row identity");
			}
		}

		if (!deletes_per_file.empty()) {
			vector<DuckLakeDeleteFile> delete_files;

			for (auto &file_entry : deletes_per_file) {
				// write single file, begin_snapshot is the minimum snapshot
				WriteDeleteFileWithSnapshotsInput file_input {context,
				                                              transaction,
				                                              fs,
				                                              table.DataPath(),
				                                              encryption_key,
				                                              file_entry.first,
				                                              file_entry.second,
				                                              DeleteFileSource::FLUSH};
				auto delete_file = DuckLakeDeleteFileWriter::WriteDeleteFileWithSnapshots(context, file_input);
				cleanup.paths.push_back(delete_file.file_name);
				delete_files.push_back(std::move(delete_file));
			}
			AttachDeleteFilesToWrittenFiles(delete_files, global_state.written_files);
		}
	}

	// Compute total rows flushed before moving files
	for (auto &file : global_state.written_files) {
		global_state.rows_flushed += file.row_count;
	}

	transaction.AppendFiles(global_state.table.GetTableId(), std::move(global_state.written_files));
	cleanup.paths.clear();
	transaction.StageInlinedDataFlush(inlined_table, snapshot.snapshot_id);
	return SinkFinalizeType::READY;
}

//===--------------------------------------------------------------------===//
// Helpers
//===--------------------------------------------------------------------===//
string DuckLakeFlushData::GetName() const {
	return "DUCKLAKE_FLUSH_DATA";
}

//===--------------------------------------------------------------------===//
// Logical Operator
//===--------------------------------------------------------------------===//
class DuckLakeLogicalFlush : public LogicalExtensionOperator {
public:
	DuckLakeLogicalFlush(idx_t table_index, DuckLakeTableEntry &table, DuckLakeInlinedTableInfo inlined_table_p,
	                     string encryption_key_p, optional_idx partition_id_p, string result_schema_p,
	                     string result_table_p)
	    : table_index(table_index), table(table), inlined_table(std::move(inlined_table_p)),
	      encryption_key(std::move(encryption_key_p)), partition_id(partition_id_p),
	      result_schema(std::move(result_schema_p)), result_table(std::move(result_table_p)) {
	}

	idx_t table_index;
	DuckLakeTableEntry &table;
	DuckLakeInlinedTableInfo inlined_table;
	string encryption_key;
	optional_idx partition_id;
	string result_schema;
	string result_table;

public:
	PhysicalOperator &CreatePlan(ClientContext &context, PhysicalPlanGenerator &planner) override {
		auto file_format = DataFileFormatFromString(children[0]->Cast<LogicalCopyToFile>().file_extension);
		auto &child = planner.CreatePlan(*children[0]);
		return planner.Make<DuckLakeFlushData>(types, table, std::move(inlined_table), std::move(encryption_key),
		                                       partition_id, std::move(result_schema), std::move(result_table), child, file_format);
	}

	string GetName() const override {
		return "DUCKLAKE_FLUSH_DATA";
	}

	string GetExtensionName() const override {
		return "ducklake";
	}
	vector<ColumnBinding> GetColumnBindings() override {
		vector<ColumnBinding> result;
		result.emplace_back(table_index, 0);
		result.emplace_back(table_index, 1);
		result.emplace_back(table_index, 2);
		return result;
	}

	void ResolveTypes() override {
		types = {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::BIGINT};
	}
};

// Empty superseded PostgreSQL layouts need a registry retirement, not a data
// scan or COPY plan. Stage it only when the flush operator executes, so binding
// or preparing the statement cannot modify the registry.
class DuckLakeRetireEmptyInline : public PhysicalOperator {
public:
	DuckLakeRetireEmptyInline(PhysicalPlan &plan, const vector<LogicalType> &types, DuckLakeTableEntry &table,
	                          DuckLakeInlinedTableInfo layout)
	    : PhysicalOperator(plan, PhysicalOperatorType::EXTENSION, types, 1), table(table), layout(std::move(layout)) {
	}
	bool IsSource() const override {
		return true;
	}
	unique_ptr<GlobalSourceState> GetGlobalSourceState(ClientContext &) const override {
		return make_uniq<DuckLakeFlushDataSourceState>();
	}
	SourceResultType GetDataInternal(ExecutionContext &context, DataChunk &chunk, OperatorSourceInput &input) const override {
		auto &state = input.global_state.Cast<DuckLakeFlushDataSourceState>();
		if (state.returned_result) {
			return SourceResultType::FINISHED;
		}
		state.returned_result = true;
		auto &transaction = DuckLakeTransaction::Get(context.client, table.catalog);
		auto maintenance = transaction.PreparePostgresMaintenance("retire empty DuckLake inline layout", false);
		transaction.AcquirePostgresInlineSnapshot(true);
		auto snapshot = transaction.GetSnapshot();
		transaction.GetMetadataManager().RequireActivePostgresInlineLayout(table.GetTableId(), layout.table_name, snapshot);
		if (transaction.GetMetadataManager().HasPostgresInlineRowsForFlush(layout.table_name, snapshot)) {
			throw TransactionException("DuckLake inline layout changed before retirement; retry the flush");
		}
		transaction.StageInlinedDataFlush(layout, snapshot.snapshot_id);
		chunk.SetCardinality(1);
		chunk.SetValue(0, 0, Value(table.schema.name));
		chunk.SetValue(1, 0, Value(table.name));
		chunk.SetValue(2, 0, Value::BIGINT(0));
		return SourceResultType::FINISHED;
	}
	string GetName() const override {
		return "DUCKLAKE_RETIRE_EMPTY_INLINE";
	}

private:
	DuckLakeTableEntry &table;
	DuckLakeInlinedTableInfo layout;
};

class DuckLakeLogicalRetireEmptyInline : public LogicalExtensionOperator {
public:
	DuckLakeLogicalRetireEmptyInline(idx_t table_index, DuckLakeTableEntry &table, DuckLakeInlinedTableInfo layout)
	    : table_index(table_index), table(table), layout(std::move(layout)) {
	}
	PhysicalOperator &CreatePlan(ClientContext &, PhysicalPlanGenerator &planner) override {
		return planner.Make<DuckLakeRetireEmptyInline>(types, table, std::move(layout));
	}
	string GetName() const override {
		return "DUCKLAKE_RETIRE_EMPTY_INLINE";
	}
	string GetExtensionName() const override {
		return "ducklake";
	}
	vector<ColumnBinding> GetColumnBindings() override {
		return {{table_index, 0}, {table_index, 1}, {table_index, 2}};
	}
	void ResolveTypes() override {
		types = {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::BIGINT};
	}

private:
	idx_t table_index;
	DuckLakeTableEntry &table;
	DuckLakeInlinedTableInfo layout;
};

////===--------------------------------------------------------------------===//
//// Compaction Command Generator
////===--------------------------------------------------------------------===//
class DuckLakeDataFlusher {
public:
	DuckLakeDataFlusher(ClientContext &context, DuckLakeCatalog &catalog, DuckLakeTransaction &transaction,
	                    Binder &binder, DuckLakeTableEntry &latest_table, const DuckLakeInlinedTableInfo &inlined_table);

	unique_ptr<LogicalOperator> GenerateFlushCommand();

private:
	ClientContext &context;
	DuckLakeCatalog &catalog;
	DuckLakeTransaction &transaction;
	Binder &binder;
	DuckLakeTableEntry &latest_table;
	const DuckLakeInlinedTableInfo &inlined_table;
};

DuckLakeDataFlusher::DuckLakeDataFlusher(ClientContext &context, DuckLakeCatalog &catalog,
                                         DuckLakeTransaction &transaction, Binder &binder, DuckLakeTableEntry &latest_table,
                                         const DuckLakeInlinedTableInfo &inlined_table_p)
    : context(context), catalog(catalog), transaction(transaction), binder(binder), latest_table(latest_table),
      inlined_table(inlined_table_p) {
}

unique_ptr<LogicalOperator> DuckLakeDataFlusher::GenerateFlushCommand() {
	// get the table entry at the specified snapshot
	auto entry = catalog.GetEntryForSchemaVersion(transaction, latest_table.GetTableId(), inlined_table.schema_version);
	if (!entry) {
		throw InternalException("DuckLakeCompactor: failed to find table entry for given snapshot id");
	}
	auto &table = entry->Cast<DuckLakeTableEntry>();

	auto table_idx = binder.GenerateTableIndex();
	unique_ptr<FunctionData> bind_data;
	auto scan_function = table.GetMaintenanceScanFunction(context, bind_data, transaction, latest_table,
	                                                      DuckLakeScanType::SCAN_FOR_FLUSH);

	auto &multi_file_bind_data = bind_data->Cast<MultiFileBindData>();
	auto &read_info = scan_function.function_info->Cast<DuckLakeFunctionInfo>();
	multi_file_bind_data.file_list = make_uniq<DuckLakeMultiFileList>(read_info, inlined_table);

	optional_idx partition_id;
	auto partition_data = table.GetPartitionData();
	if (partition_data) {
		partition_id = partition_data->partition_id;
	}

	// generate the LogicalGet
	auto &columns = table.GetColumns();

	DuckLakeCopyInput copy_input(context, table);
	copy_input.get_table_index = table_idx;
	copy_input.virtual_columns = InsertVirtualColumns::WRITE_ROW_ID_AND_SNAPSHOT_ID;

	bool is_encrypted = !copy_input.encryption_key.empty();
	auto copy_options = DuckLakeInsert::GetCopyOptions(context, copy_input);

	auto virtual_columns = table.GetVirtualColumns();
	auto ducklake_scan =
	    make_uniq<LogicalGet>(table_idx, std::move(scan_function), std::move(bind_data), copy_options.expected_types,
	                          copy_options.names, std::move(virtual_columns));
	auto &column_ids = ducklake_scan->GetMutableColumnIds();
	for (idx_t i = 0; i < columns.PhysicalColumnCount(); i++) {
		column_ids.emplace_back(i);
	}
	column_ids.emplace_back(COLUMN_IDENTIFIER_ROW_ID);
	column_ids.emplace_back(DuckLakeMultiFileReader::COLUMN_IDENTIFIER_SNAPSHOT_ID);

	auto root = unique_ptr_cast<LogicalGet, LogicalOperator>(std::move(ducklake_scan));

	if (!copy_options.projection_list.empty()) {
		// push a projection
		auto proj = make_uniq<LogicalProjection>(binder.GenerateTableIndex(), std::move(copy_options.projection_list));
		proj->children.push_back(std::move(root));
		root = std::move(proj);
	}

	// Add another projection with casts if necessary
	root->ResolveOperatorTypes();
	if (DuckLakeTypes::RequiresCast(root->types)) {
		root = DuckLakeInsert::InsertCasts(binder, root);
	}

	// Sort by the current logical table, remapped to the physical inline layout.
	auto sort_data = latest_table.GetSortData();
	if (sort_data) {
		auto layout_sort = DuckLakeSort::ForLayout(context, *sort_data, latest_table, table);
		root = DuckLakeCompactor::InsertSort(binder, root, table, &layout_sort);
	}

	// generate the LogicalCopyToFile
	auto copy = make_uniq<LogicalCopyToFile>(std::move(copy_options.copy_function), std::move(copy_options.bind_data),
	                                         std::move(copy_options.info));

	copy->file_path = std::move(copy_options.file_path);
	copy->use_tmp_file = copy_options.use_tmp_file;
	copy->filename_pattern = std::move(copy_options.filename_pattern);
	copy->file_extension = std::move(copy_options.file_extension);
	copy->overwrite_mode = copy_options.overwrite_mode;
	copy->per_thread_output = copy_options.per_thread_output;
	copy->file_size_bytes = copy_options.file_size_bytes;
	copy->rotate = copy_options.rotate;
	copy->return_type = copy_options.return_type;

	copy->partition_output = copy_options.partition_output;
	copy->write_partition_columns = copy_options.write_partition_columns;
	copy->write_empty_file = copy_options.write_empty_file;
	copy->partition_columns = std::move(copy_options.partition_columns);
	copy->names = std::move(copy_options.names);
	copy->expected_types = std::move(copy_options.expected_types);

	copy->hive_file_pattern =
	    copy_input.catalog.UseHiveFilePattern(context, !is_encrypted, copy_input.schema_id, copy_input.table_id);

	copy->children.push_back(std::move(root));

	// followed by the compaction operator (that writes the results back to the
	auto compaction =
	    make_uniq<DuckLakeLogicalFlush>(binder.GenerateTableIndex(), table, inlined_table,
	                                    std::move(copy_input.encryption_key), partition_id,
	                                    latest_table.schema.name, latest_table.name);
	compaction->children.push_back(std::move(copy));
	return std::move(compaction);
}

//===--------------------------------------------------------------------===//
// Flush Inlined File Deletions
//===--------------------------------------------------------------------===//

struct FileDeleteInfo {
	string file_path;
	set<PositionWithSnapshot> deletions;

	// Existing delete file info (if any)
	bool has_existing_delete_file = false;
	DataFileIndex existing_delete_file_id;
	string existing_delete_path;
	bool existing_delete_path_is_relative = false;
	idx_t existing_delete_begin_snapshot = 0;
	optional_idx existing_delete_snapshot_max;
	string existing_delete_encryption_key;
	DeleteFileFormat existing_delete_format = DeleteFileFormat::PARQUET;
};

static void FlushInlinedFileDeletions(ClientContext &context, DuckLakeCatalog &catalog,
                                      DuckLakeTransaction &transaction, DuckLakeTableEntry &table) {
	auto &metadata_manager = transaction.GetMetadataManager();
	auto table_id = table.GetTableId();
	auto snapshot = transaction.GetSnapshot();

	// Check if this table has an inlined deletion table
	auto inlined_table_name = metadata_manager.GetInlinedDeletionTableName(table_id, snapshot);
	if (inlined_table_name.empty()) {
		// No inlined deletions for this table, skiddadle
		return;
	}

	// Query the inlined deletions with file paths and existing delete file info
	auto retirement = metadata_manager.VortexFileMarkerPredicate(DuckLakeMetadataManager::VortexRetiredSourceTable());
	// Only materialize inline records visible at the admitted flush snapshot.
	// The cleanup cutoff is this snapshot, not the maximum surviving mask
	// entry (duplicate positions retain their earliest deletion).
	string file_filter = "WHERE del.begin_snapshot <= {SNAPSHOT_ID}";
	if (!retirement.empty()) {
		// Keep historical inline masks for a retired source and for a completed mask version.
		file_filter += " AND NOT (" + retirement + R"(
OR EXISTS (
    SELECT 1 FROM {METADATA_CATALOG}.ducklake_delete_file previous
    WHERE previous.data_file_id = data.data_file_id AND previous.end_snapshot = existing_del.begin_snapshot
)
)
)";
	}
	auto deletions_result =
	    transaction.Query(snapshot, StringUtil::Format(R"(
SELECT del.file_id, data.path, data.path_is_relative, del.row_id, del.begin_snapshot,
       existing_del.delete_file_id, existing_del.path as del_path, existing_del.path_is_relative as del_path_is_relative,
       existing_del.begin_snapshot as del_begin_snapshot, existing_del.encryption_key as del_encryption_key,
       existing_del.format as del_format, existing_del.partial_max as del_partial_max
FROM {METADATA_CATALOG}.%s del
JOIN {METADATA_CATALOG}.ducklake_data_file data ON del.file_id = data.data_file_id
LEFT JOIN (
    SELECT * FROM {METADATA_CATALOG}.ducklake_delete_file
    WHERE table_id = %d AND {SNAPSHOT_ID} >= begin_snapshot
          AND ({SNAPSHOT_ID} < end_snapshot OR end_snapshot IS NULL)
) existing_del ON del.file_id = existing_del.data_file_id
%s
	)",
	                                                   inlined_table_name, table_id.index, file_filter));
	if (deletions_result->HasError()) {
		deletions_result->GetErrorObject().Throw("Failed to query inlined file deletions for flush: ");
	}

	unordered_map<idx_t, FileDeleteInfo> files_to_flush;
	unordered_set<idx_t> staged_masks;
	for (auto &entry : transaction.GetLocalChanges().Changes()) {
		if (entry.GetTableIndex() != table_id) {
			continue;
		}
		for (auto &path : entry.GetTableChanges().new_delete_files) {
			for (auto &file : path.second) {
				staged_masks.insert(file.data_file_id.index);
			}
		}
	}

	while (true) {
		auto chunk = deletions_result->Fetch();
		if (!chunk || chunk->size() == 0) {
			break;
		}
		for (idx_t row_idx = 0; row_idx < chunk->size(); row_idx++) {
			auto file_id = chunk->GetValue(0, row_idx).GetValue<idx_t>();
			if (staged_masks.count(file_id)) {
				continue;
			}
			auto row_id = chunk->GetValue(3, row_idx).GetValue<int64_t>();
			auto begin_snapshot = chunk->GetValue(4, row_idx).GetValue<idx_t>();

			// Get or create the file entry
			auto &file_info = files_to_flush[file_id];

			// Initialize file info on first encounter
			if (file_info.file_path.empty()) {
				auto path = chunk->GetValue(1, row_idx).GetValue<string>();
				auto path_is_relative = chunk->GetValue(2, row_idx).GetValue<bool>();
				file_info.file_path = path_is_relative ? table.DataPath() + path : path;

				// Check for existing delete file
				if (!chunk->GetValue(5, row_idx).IsNull()) {
					file_info.has_existing_delete_file = true;
					file_info.existing_delete_file_id = DataFileIndex(chunk->GetValue(5, row_idx).GetValue<idx_t>());
					file_info.existing_delete_path = chunk->GetValue(6, row_idx).GetValue<string>();
					file_info.existing_delete_path_is_relative = chunk->GetValue(7, row_idx).GetValue<bool>();
					file_info.existing_delete_begin_snapshot = chunk->GetValue(8, row_idx).GetValue<idx_t>();
					if (!chunk->GetValue(9, row_idx).IsNull()) {
						file_info.existing_delete_encryption_key =
						    Blob::FromBase64(chunk->GetValue(9, row_idx).GetValue<string>());
					}
					if (!chunk->GetValue(10, row_idx).IsNull()) {
						file_info.existing_delete_format =
						    DeleteFileFormatFromString(chunk->GetValue(10, row_idx).GetValue<string>());
					}
				if (!chunk->GetValue(11, row_idx).IsNull()) {
					file_info.existing_delete_snapshot_max = chunk->GetValue(11, row_idx).GetValue<idx_t>();
				}
				}
			}

			// Add the deletion
			PositionWithSnapshot pos_with_snap;
			pos_with_snap.position = row_id;
			pos_with_snap.snapshot_id = static_cast<int64_t>(begin_snapshot);
			MergeDeletePosition(file_info.deletions, pos_with_snap);
		}
	}

	if (files_to_flush.empty()) {
		return;
	}

	// Write delete files
	auto &fs = FileSystem::GetFileSystem(context);
	UncommittedFlushFiles cleanup(fs);
	vector<DuckLakeDeleteFile> delete_files;

	// Get encryption key if the catalog is encrypted
	string encryption_key;
	if (catalog.IsEncrypted()) {
		encryption_key = catalog.GenerateEncryptionKey(context);
	}

	for (auto &entry : files_to_flush) {
		auto file_id = entry.first;
		auto &file_info = entry.second;
		set<PositionWithSnapshot> merged_deletions;
		bool overwrites_existing = false;

		if (file_info.has_existing_delete_file) {
			overwrites_existing = true;

			// Copy deletions for merging
			merged_deletions = file_info.deletions;

			// Read existing deletions from the delete file
			DuckLakeFileData existing_delete_file_data;
			existing_delete_file_data.path = file_info.existing_delete_path_is_relative
			                                     ? table.DataPath() + file_info.existing_delete_path
			                                     : file_info.existing_delete_path;
			existing_delete_file_data.encryption_key = file_info.existing_delete_encryption_key;
			existing_delete_file_data.format = file_info.existing_delete_format;
			existing_delete_file_data.delete_snapshot_max = file_info.existing_delete_snapshot_max;

			auto existing_deletions = DuckLakeDeleteFilter::ScanDeleteFile(context, existing_delete_file_data);

			// Merge existing deletions with new inlined deletions
			MergeDeletesWithSnapshots(existing_deletions, file_info.existing_delete_begin_snapshot, merged_deletions);
		}

		// Use reference to either merged or original deletions
		const auto &deletions_to_write = merged_deletions.empty() ? file_info.deletions : merged_deletions;

		WriteDeleteFileWithSnapshotsInput file_input {context,
		                                              transaction,
		                                              fs,
		                                              table.DataPath(),
		                                              encryption_key,
		                                              file_info.file_path,
		                                              deletions_to_write,
		                                              DeleteFileSource::FLUSH};
		auto delete_file = DuckLakeDeleteFileWriter::WriteDeleteFileWithSnapshots(context, file_input);
		cleanup.paths.push_back(delete_file.file_name);
		delete_file.data_file_id = DataFileIndex(file_id);

		if (overwrites_existing) {
			delete_file.overwrites_existing_delete = true;
			delete_file.overwritten_delete_file.delete_file_id = file_info.existing_delete_file_id;
			delete_file.overwritten_delete_file.path = file_info.existing_delete_path_is_relative
			                                               ? table.DataPath() + file_info.existing_delete_path
			                                               : file_info.existing_delete_path;
		}

		delete_files.push_back(std::move(delete_file));
	}

	// Commit removes the inlined positions only for flush masks still staged at publication.
	transaction.AddDeletes(table_id, std::move(delete_files));
	cleanup.paths.clear();
}

// File masks are staged by an execution operator, just like the row flush.
// A prepared or explained statement cannot write files or acquire an exclusive lease.
class DuckLakeFlushInlineFileMasks : public PhysicalOperator {
public:
	DuckLakeFlushInlineFileMasks(PhysicalPlan &plan, const vector<LogicalType> &types, DuckLakeTableEntry &table)
	    : PhysicalOperator(plan, PhysicalOperatorType::EXTENSION, types, 1), table(table) {
	}
	bool IsSource() const override {
		return true;
	}
	unique_ptr<GlobalSourceState> GetGlobalSourceState(ClientContext &) const override {
		return make_uniq<DuckLakeFlushDataSourceState>();
	}
	SourceResultType GetDataInternal(ExecutionContext &context, DataChunk &chunk, OperatorSourceInput &input) const override {
		auto &state = input.global_state.Cast<DuckLakeFlushDataSourceState>();
		if (state.returned_result) {
			return SourceResultType::FINISHED;
		}
		state.returned_result = true;
		auto &transaction = DuckLakeTransaction::Get(context.client, table.catalog);
		auto maintenance = transaction.PreparePostgresMaintenance("flush DuckLake inline file masks", false);
		transaction.AcquirePostgresInlineSnapshot(true);
		FlushInlinedFileDeletions(context.client, transaction.GetCatalog(), transaction, table);
		chunk.SetCardinality(1);
		chunk.SetValue(0, 0, Value(table.schema.name));
		chunk.SetValue(1, 0, Value(table.name));
		chunk.SetValue(2, 0, Value::BIGINT(0));
		return SourceResultType::FINISHED;
	}
	string GetName() const override {
		return "DUCKLAKE_FLUSH_INLINE_FILE_MASKS";
	}

private:
	DuckLakeTableEntry &table;
};

class DuckLakeLogicalFlushInlineFileMasks : public LogicalExtensionOperator {
public:
	DuckLakeLogicalFlushInlineFileMasks(idx_t table_index, DuckLakeTableEntry &table)
	    : table_index(table_index), table(table) {
	}
	PhysicalOperator &CreatePlan(ClientContext &, PhysicalPlanGenerator &planner) override {
		return planner.Make<DuckLakeFlushInlineFileMasks>(types, table);
	}
	string GetName() const override {
		return "DUCKLAKE_FLUSH_INLINE_FILE_MASKS";
	}
	string GetExtensionName() const override {
		return "ducklake";
	}
	vector<ColumnBinding> GetColumnBindings() override {
		return {{table_index, 0}, {table_index, 1}, {table_index, 2}};
	}
	void ResolveTypes() override {
		types = {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::BIGINT};
	}

private:
	idx_t table_index;
	DuckLakeTableEntry &table;
};

//===--------------------------------------------------------------------===//
// Function
//===--------------------------------------------------------------------===//
static unique_ptr<LogicalOperator> FlushInlinedDataBind(ClientContext &context, TableFunctionBindInput &input,
                                                        idx_t bind_index, vector<string> &return_names) {
	input.binder->SetAlwaysRequireRebind();
	// gather a list of files to compact
	auto &catalog = DuckLakeBaseMetadataFunction::GetCatalog(context, input.inputs[0]);
	auto &ducklake_catalog = catalog.Cast<DuckLakeCatalog>();
	auto &transaction = DuckLakeTransaction::Get(context, ducklake_catalog);
	auto maintenance = transaction.PreparePostgresMaintenance("flush DuckLake inline rows", false);

	auto &named_parameters = input.named_parameters;

	unordered_map<idx_t, vector<reference<DuckLakeTableEntry>>> schema_table_map;
	string schema, table;

	auto schema_entry = named_parameters.find("schema_name");
	if (schema_entry != named_parameters.end()) {
		// specific schema
		schema = StringValue::Get(schema_entry->second);
	}
	auto table_entry = named_parameters.find("table_name");
	if (table_entry != named_parameters.end()) {
		table = StringValue::Get(table_entry->second);
	}

	// no or table schema specified - scan all schemas
	if (table.empty()) {
		// no specific table
		// scan all tables from schemas
		vector<reference<SchemaCatalogEntry>> schemas;
		if (schema.empty()) {
			// no specific schema - fetch all schemas
			schemas = ducklake_catalog.GetSchemas(context);
		} else {
			// specific schema - fetch it
			schemas.push_back(ducklake_catalog.GetSchema(context, schema));
		}

		// - scan all tables from the relevant schemas
		for (auto &schema_catalog_entry : schemas) {
			schema_catalog_entry.get().Scan(context, CatalogType::TABLE_ENTRY, [&](CatalogEntry &entry) {
				if (entry.type == CatalogType::TABLE_ENTRY) {
					auto &dl_schema = schema_catalog_entry.get().Cast<DuckLakeSchemaEntry>();
					schema_table_map[dl_schema.GetSchemaId().index].push_back(entry.Cast<DuckLakeTableEntry>());
				}
			});
		}
	} else {
		// specific table - fetch the table
		auto table_catalog_entry =
		    ducklake_catalog.GetEntry<TableCatalogEntry>(context, schema, table, OnEntryNotFound::THROW_EXCEPTION);
		auto &dl_schema = table_catalog_entry->schema.Cast<DuckLakeSchemaEntry>();
		schema_table_map[dl_schema.Cast<DuckLakeSchemaEntry>().GetSchemaId().index].push_back(
		    table_catalog_entry.get()->Cast<DuckLakeTableEntry>());
	}
	// Preload the selected configuration scopes in one PostgreSQL statement.
	vector<SchemaIndex> schema_ids;
	vector<TableIndex> table_ids;
	for (auto &schema_table : schema_table_map) {
		schema_ids.emplace_back(schema_table.first);
		for (auto &table_ref : schema_table.second) {
			table_ids.push_back(table_ref.get().GetTableId());
		}
	}
	transaction.PrefetchPostgresConfigOptions(schema_ids, table_ids);
	// try to compact all tables
	vector<unique_ptr<LogicalOperator>> flushes;
	for (auto &schema_table : schema_table_map) {
		for (auto &table_ref : schema_table.second) {
			SchemaIndex schema_index {schema_table.first};
			if (ducklake_catalog.GetConfigOption<string>(context, "auto_compact", schema_index, table_ref.get().GetTableId(),
			                                             "true") != "true") {
				continue;
			}
			auto &table = table_ref.get();
			auto snapshot = transaction.GetSnapshot();
			auto inlined_tables = table.GetInlinedDataTables(transaction, snapshot);
			for (auto &inlined_table : inlined_tables) {
				if (transaction.HasStagedInlineFlush(inlined_table.table_name)) {
					continue;
				}
				// Do not bind a data flush against an empty layout. Retire a superseded
				// registration at execution, retaining the physical relation for old MVCC readers.
				if (ducklake_catalog.HasPostgresMetadata() &&
				    !transaction.GetMetadataManager().HasPostgresInlineRowsForFlush(inlined_table.table_name, snapshot)) {
					if (std::any_of(inlined_tables.begin(), inlined_tables.end(), [&](const DuckLakeInlinedTableInfo &other) {
						    return other.schema_version > inlined_table.schema_version;
					    })) {
						flushes.push_back(make_uniq<DuckLakeLogicalRetireEmptyInline>(
						    input.binder->GenerateTableIndex(), table, inlined_table));
					}
					continue;
				}
				DuckLakeDataFlusher compactor(context, ducklake_catalog, transaction, *input.binder, table, inlined_table);
				flushes.push_back(compactor.GenerateFlushCommand());
			}
			// Plan file-mask staging without performing any writes at bind time.
			if (!transaction.GetMetadataManager().GetInlinedDeletionTableName(table.GetTableId(), snapshot).empty()) {
				flushes.push_back(make_uniq<DuckLakeLogicalFlushInlineFileMasks>(input.binder->GenerateTableIndex(), table));
			}
		}
	}
	return_names.push_back("schema_name");
	return_names.push_back("table_name");
	return_names.push_back("rows_flushed");
	if (flushes.empty()) {
		// nothing to write - generate empty result
		vector<ColumnBinding> bindings;
		vector<LogicalType> return_types;
		bindings.emplace_back(bind_index, 0);
		bindings.emplace_back(bind_index, 1);
		bindings.emplace_back(bind_index, 2);
		return_types.emplace_back(LogicalType::VARCHAR);
		return_types.emplace_back(LogicalType::VARCHAR);
		return_types.emplace_back(LogicalType::BIGINT);
		return make_uniq<LogicalEmptyResult>(std::move(return_types), std::move(bindings));
	}

	// Get the child operator (either single flush or union of flushes)
	unique_ptr<LogicalOperator> child;
	if (flushes.size() == 1) {
		child = std::move(flushes[0]);
	} else {
		child = input.binder->UnionOperators(std::move(flushes));
		// Manually set column_count - this is normally derived during optimization
		// but we need it at bind time for column binding resolution
		auto &set_op = child->Cast<LogicalSetOperation>();
		set_op.column_count = 3;
	}
	// We want to construct the query tree equivalent to the SQL query below.
	// That way we can return the number of rows that were flushed for each table
	//
	//   SELECT
	//     schema_name,
	//     table_name,
	//     SUM(rows_flushed) AS rows_flushed
	//   FROM (flush_1 UNION ALL flush_2 UNION ALL flush_3 UNION ALL ...) t
	//   GROUP BY schema_name, table_name
	//   HAVING rows_flushed > 0;

	// Resolve columns are: [0] schema_name (VARCHAR), [1] table_name (VARCHAR), [2] rows_flushed (BIGINT)
	child->ResolveOperatorTypes();
	auto child_bindings = child->GetColumnBindings();

	// Create GROUP BY expressions (schema_name, table_name)
	vector<unique_ptr<Expression>> groups;
	groups.push_back(make_uniq<BoundColumnRefExpression>(child->types[0], child_bindings[0]));
	groups.push_back(make_uniq<BoundColumnRefExpression>(child->types[1], child_bindings[1]));

	// Create SUM(rows_flushed) aggregate
	auto &system_catalog = Catalog::GetSystemCatalog(context);
	auto &sum_entry = system_catalog.GetEntry<AggregateFunctionCatalogEntry>(context, DEFAULT_SCHEMA, "sum");

	vector<unique_ptr<Expression>> sum_args;
	sum_args.push_back(make_uniq<BoundColumnRefExpression>(child->types[2], child_bindings[2]));

	// Pick the right sum overload
	auto sum_func = sum_entry.functions.GetFunctionByArguments(context, {sum_args[0]->return_type});
	FunctionBinder function_binder(context);
	auto sum_aggregate =
	    function_binder.BindAggregateFunction(sum_func,            // The SUM(BIGINT) -> HUGEINT function
	                                          std::move(sum_args), // Arguments: [rows_flushed column ref]
	                                          nullptr,             // No FILTER clause (e.g., SUM(x) FILTER (WHERE ...))
	                                          AggregateType::NON_DISTINCT // Not SUM(DISTINCT ...)
	    );

	// Create LogicalAggregate with GROUP BY schema_name, table_name and SUM(rows_flushed)
	idx_t group_index = input.binder->GenerateTableIndex();
	idx_t aggregate_index = input.binder->GenerateTableIndex();

	vector<unique_ptr<Expression>> aggregates;
	aggregates.push_back(std::move(sum_aggregate));

	auto aggregate = make_uniq<LogicalAggregate>(group_index, aggregate_index, std::move(aggregates));
	aggregate->groups = std::move(groups);
	aggregate->children.push_back(std::move(child));
	// Resolved columns are: [0] schema_name (VARCHAR), [1] table_name (VARCHAR), [2] SUM(rows_flushed) (HUGEINT)
	aggregate->ResolveOperatorTypes();

	// Create HAVING filter (SUM(rows_flushed) > 0)
	auto agg_bindings = aggregate->GetColumnBindings();
	unique_ptr<Expression> sum_col_ref = make_uniq<BoundColumnRefExpression>(aggregate->types[2], agg_bindings[2]);
	// Note: SUM(BIGINT) returns HUGEINT. We must use the its output type for the 0 constant
	unique_ptr<Expression> zero_const = make_uniq<BoundConstantExpression>(Value::Numeric(aggregate->types[2], 0));
	unique_ptr<Expression> filter_expr = make_uniq<BoundComparisonExpression>(
	    ExpressionType::COMPARE_GREATERTHAN, std::move(sum_col_ref), std::move(zero_const));

	auto filter = make_uniq<LogicalFilter>(std::move(filter_expr));
	filter->children.push_back(std::move(aggregate));
	// Resolved columns are passed through from child: [0] schema_name, [1] table_name, [2] SUM(rows_flushed)
	filter->ResolveOperatorTypes();

	// Need a projection to set the correct table index for column binding resolution
	vector<unique_ptr<Expression>> proj_exprs;
	auto filter_bindings = filter->GetColumnBindings();
	for (idx_t i = 0; i < filter->types.size(); i++) {
		proj_exprs.push_back(make_uniq<BoundColumnRefExpression>(filter->types[i], filter_bindings[i]));
	}
	auto projection = make_uniq<LogicalProjection>(bind_index, std::move(proj_exprs));
	projection->children.push_back(std::move(filter));

	return projection;
}

DuckLakeFlushInlinedDataFunction::DuckLakeFlushInlinedDataFunction()
    : TableFunction("ducklake_flush_inlined_data", {LogicalType::VARCHAR}, nullptr, nullptr, nullptr) {
	named_parameters["schema_name"] = LogicalType::VARCHAR;
	named_parameters["table_name"] = LogicalType::VARCHAR;
	bind_operator = FlushInlinedDataBind;
}

} // namespace duckdb
