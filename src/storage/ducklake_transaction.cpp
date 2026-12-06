#include "storage/ducklake_transaction.hpp"
#include "storage/ducklake_vortex.hpp"

#include "storage/ducklake_commit_state.hpp"
#include "storage/ducklake_transaction_state.hpp"
#include "common/ducklake_types.hpp"
#include "common/ducklake_util.hpp"
#include "duckdb/common/thread.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/catalog/catalog_entry/scalar_macro_catalog_entry.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/function/scalar_macro_function.hpp"
#include "duckdb/function/table_macro_function.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/planner/tableref/bound_at_clause.hpp"
#include "storage/ducklake_catalog.hpp"
#include "storage/ducklake_macro_entry.hpp"
#include "storage/ducklake_schema_entry.hpp"
#include "storage/ducklake_table_entry.hpp"
#include "storage/ducklake_transaction_changes.hpp"
#include "storage/ducklake_transaction_manager.hpp"
#include "storage/ducklake_view_entry.hpp"
#include "duckdb/common/printer.hpp"
#include "duckdb/logging/logger.hpp"
#include "storage/ducklake_log_type.hpp"
#include "duckdb/main/settings.hpp"
#ifdef DUCKLAKE_VANE_DISTRIBUTED
#include "storage/ducklake_distributed_write.hpp"
#endif
#include "duckdb/main/client_config.hpp"
#include "duckdb/transaction/meta_transaction.hpp"
#include "common/vane_postgres_interrupt.hpp"

#ifdef DUCKLAKE_ENABLE_VORTEX
#include "storage/ducklake_vortex_index_catalog.hpp"
#include "storage/ducklake_vortex_optimizer.hpp"
#include "storage/ducklake_vortex_write.hpp"
#endif

namespace duckdb {

bool LocalTableDataChanges::IsEmpty() const {
	if (!new_data_files.empty()) {
		return false;
	}
	if (new_inlined_data) {
		return false;
	}
	if (!new_delete_files.empty()) {
		return false;
	}
	if (!new_inlined_data_deletes.empty()) {
		return false;
	}
	if (!compactions.empty()) {
		return false;
	}
	if (new_inlined_file_deletes) {
		return false;
	}
#ifdef DUCKLAKE_VANE_DISTRIBUTED
	if (!distributed_artifacts.empty()) {
		return false;
	}
#endif
	return true;
}

void LocalTableChanges::Clear() {
	lock_guard<mutex> guard(lock);
	changes.clear();
}

bool LocalTableChanges::HasChanges() const {
	lock_guard<mutex> guard(lock);
	return !changes.empty();
}

void LocalTableChanges::CleanupFiles(DatabaseInstance &db) {
	auto &fs = FileSystem::GetFileSystem(db);
	lock_guard<mutex> guard(lock);
	for (auto &entry : changes) {
		auto &table_changes = entry.second;
		for (auto &file : table_changes.new_data_files) {
			if (file.created_by_ducklake) {
				fs.TryRemoveFile(file.file_name);
			}
			for (auto &del_file : file.delete_files) {
				fs.TryRemoveFile(del_file.file_name);
			}
		}
		for (auto &compaction : table_changes.compactions) {
			auto &file = compaction.written_file;
			if (file.file_name.empty()) {
				continue;
			}
			if (file.created_by_ducklake) {
				fs.TryRemoveFile(file.file_name);
			}
			for (auto &delete_file : file.delete_files) {
				fs.TryRemoveFile(delete_file.file_name);
			}
		}
		for (auto &file : table_changes.new_delete_files) {
			for (auto &delete_files : file.second) {
				fs.TryRemoveFile(delete_files.file_name);
			}
		}
#ifdef DUCKLAKE_VANE_DISTRIBUTED
		for (const auto &artifact : table_changes.distributed_artifacts) {
			try {
				CleanupDuckLakeDistributedArtifacts(fs, artifact.data_path, artifact.artifact_path);
			} catch (...) {
			}
		}
		table_changes.distributed_artifacts.clear();
#endif
		table_changes.new_data_files.clear();
		table_changes.new_delete_files.clear();
		table_changes.compactions.clear();
	}
}

bool LocalTableChanges::HasTransactionLocalInserts(TableIndex table_id) const {
	lock_guard<mutex> guard(lock);
	auto entry = changes.find(table_id);
	if (entry == changes.end()) {
		return false;
	}
	auto &table_changes = entry->second;
	return !table_changes.new_data_files.empty() || table_changes.new_inlined_data;
}

bool LocalTableChanges::HasTransactionInlinedData(TableIndex table_id) const {
	lock_guard<mutex> guard(lock);
	auto entry = changes.find(table_id);
	if (entry == changes.end()) {
		return false;
	}
	auto &table_changes = entry->second;
	return table_changes.new_inlined_data != nullptr;
}

vector<DuckLakeDataFile> LocalTableChanges::GetTransactionLocalFiles(TableIndex table_id) const {
	lock_guard<mutex> guard(lock);
	auto entry = changes.find(table_id);
	if (entry == changes.end()) {
		return vector<DuckLakeDataFile>();
	}
	vector<DuckLakeDataFile> files;
	for (auto &file : entry->second.new_data_files) {
		// SQL reads keep the original inline representation until the
		// physical flush is published with its metadata transaction.
		if (!file.begin_snapshot.IsValid()) {
			files.push_back(file);
		}
	}
	return files;
}

bool LocalTableChanges::HasFlushedDataFile(TableIndex table_id, const string &path) const {
	lock_guard<mutex> guard(lock);
	auto entry = changes.find(table_id);
	if (entry == changes.end()) {
		return false;
	}
	for (auto &file : entry->second.new_data_files) {
		if (file.begin_snapshot.IsValid() && (path.empty() || file.file_name == path)) {
			return true;
		}
	}
	return false;
}

shared_ptr<DuckLakeInlinedData> LocalTableChanges::GetTransactionLocalInlinedData(ClientContext &context,
                                                                                  TableIndex table_id) const {
	lock_guard<mutex> guard(lock);
	auto entry = changes.find(table_id);
	if (entry == changes.end()) {
		return nullptr;
	}
	auto &table_changes = entry->second;
	if (!table_changes.new_inlined_data) {
		return nullptr;
	}
	auto &inlined = *table_changes.new_inlined_data;
	auto result = make_shared_ptr<DuckLakeInlinedData>();
	result->data = make_uniq<ColumnDataCollection>(context, inlined.data->Types());
	for (auto &chunk : inlined.data->Chunks()) {
		result->data->Append(chunk);
	}
	result->row_ids = inlined.row_ids;
	return result;
}

void LocalTableChanges::DropTransactionLocalFile(ClientContext &context, TableIndex table_id, const string &path) {
	lock_guard<mutex> guard(lock);
	auto entry = changes.find(table_id);
	if (entry == changes.end()) {
		throw InternalException(
		    "DropTransactionLocalFile called for a table for which no transaction-local files exist");
	}
	auto &table_changes = entry->second;
	auto &table_files = table_changes.new_data_files;
	auto &fs = FileSystem::GetFileSystem(context);
	for (idx_t i = 0; i < table_files.size(); i++) {
		auto &file = table_files[i];
		if (file.file_name == path) {
			if (file.begin_snapshot.IsValid()) {
				throw TransactionException("Cannot delete a staged inline flush file; commit the flush first");
			}
			for (auto &del_file : file.delete_files) {
				fs.RemoveFile(del_file.file_name);
			}
			file.delete_files.clear();
			// found the file - delete it from the table list and from disk
			table_files.erase_at(i);
			fs.RemoveFile(path);
			if (table_changes.IsEmpty()) {
				// no more files remaining
				changes.erase(entry);
			}
			return;
		}
	}
	throw InternalException("Failed to find matching transaction-local file for DropTransactionLocalFile");
}

void LocalTableChanges::AppendFiles(TableIndex table_id, vector<DuckLakeDataFile> files) {
	lock_guard<mutex> guard(lock);
	auto &table_changes = changes[table_id];
	if (table_changes.new_data_files.empty()) {
		// If empty, just move the entire vector
		table_changes.new_data_files = std::move(files);
	} else {
		// Reserve to avoid reallocations during insertion
		table_changes.new_data_files.reserve(table_changes.new_data_files.size() + files.size());
		// Use move_iterator for efficient batch move
		table_changes.new_data_files.insert(table_changes.new_data_files.end(), std::make_move_iterator(files.begin()),
		                                    std::make_move_iterator(files.end()));
	}
}

#ifdef DUCKLAKE_VANE_DISTRIBUTED
void LocalTableChanges::AddDistributedArtifact(TableIndex table_id, const string &data_path,
                                               const string &artifact_path) {
	lock_guard<mutex> guard(lock);
	auto &table_changes = changes[table_id];
	table_changes.distributed_artifacts.push_back({data_path, artifact_path});
}
#endif

void LocalTableChanges::AppendDeleteFiles(TableIndex table_id, const string &data_file_path,
                                          vector<DuckLakeDeleteFile> files) {
	if (files.empty()) {
		return;
	}
	lock_guard<mutex> guard(lock);
	auto &table_changes = changes[table_id];
	auto &entry = table_changes.new_delete_files[data_file_path];
	for (auto &f : files) {
		entry.push_back(std::move(f));
	}
}

void LocalTableChanges::AppendInlinedData(ClientContext &context, TableIndex table_id,
                                          unique_ptr<DuckLakeInlinedData> new_data) {
	lock_guard<mutex> guard(lock);
	auto &table_changes = changes[table_id];
	if (table_changes.new_inlined_data) {
		// already exists - append
		auto &existing_data = *table_changes.new_inlined_data;
		auto &existing_types = existing_data.data->Types();
		auto &new_types = new_data->data->Types();
		// check if types changed (e.g. due to ALTER COLUMN TYPE)
		if (existing_types != new_types) {
			// if types differ we gotta add a cast.
			auto casted_data = make_uniq<ColumnDataCollection>(context, new_types);
			ColumnDataAppendState append_state;
			casted_data->InitializeAppend(append_state);
			for (auto &chunk : existing_data.data->Chunks()) {
				DataChunk casted_chunk;
				casted_chunk.Initialize(context, new_types);
				for (idx_t col_idx = 0; col_idx < chunk.ColumnCount(); col_idx++) {
					if (existing_types[col_idx] != new_types[col_idx]) {
						VectorOperations::Cast(context, chunk.data[col_idx], casted_chunk.data[col_idx], chunk.size());
					} else {
						casted_chunk.data[col_idx].Reference(chunk.data[col_idx]);
					}
				}
				casted_chunk.SetCardinality(chunk.size());
				casted_data->Append(append_state, casted_chunk);
			}
			existing_data.data = std::move(casted_data);
		}
		ColumnDataAppendState append_state;
		existing_data.data->InitializeAppend(append_state);
		for (auto &chunk : new_data->data->Chunks()) {
			existing_data.data->Append(chunk);
		}
		// merge preserved row_ids from update inlining
		existing_data.MergeRowIds(*new_data, new_data->data->Count());
		for (auto &entry : new_data->column_stats) {
			auto stats_entry = existing_data.column_stats.find(entry.first);
			if (stats_entry == existing_data.column_stats.end()) {
				throw InternalException("Missing stats when merging inlined data");
			}
			stats_entry->second.MergeStats(entry.second);
		}
	} else {
		// does not exist yet - set it
		table_changes.new_inlined_data = std::move(new_data);
	}
}

void LocalTableChanges::AddNewInlinedDeletes(TableIndex table_id, const string &table_name, set<idx_t> new_deletes) {
	lock_guard<mutex> guard(lock);
	auto &table_changes = changes[table_id];
	auto &table_deletes = table_changes.new_inlined_data_deletes;
	auto entry = table_deletes.find(table_name);
	if (entry != table_deletes.end()) {
		// merge deletes
		auto &existing_rows = entry->second->rows;
		for (auto &row_idx : new_deletes) {
			existing_rows.insert(row_idx);
		}
	} else {
		auto new_data = make_uniq<DuckLakeInlinedDataDeletes>();
		new_data->rows = std::move(new_deletes);
		table_deletes.emplace(table_name, std::move(new_data));
	}
}

void LocalTableChanges::DeleteFromLocalInlinedData(ClientContext &context, TableIndex table_id,
                                                   set<idx_t> new_deletes) {
	lock_guard<mutex> guard(lock);
	auto entry = changes.find(table_id);
	if (entry == changes.end()) {
		throw InternalException("DeleteFromLocalInlinedData called but no transaction-local data exists for table");
	}
	auto &table_changes = entry->second;
	auto &inlined_data = *table_changes.new_inlined_data;
	auto &existing = *inlined_data.data;
	// construct a new collection from the existing data minus the deletes
	auto new_data = make_uniq<ColumnDataCollection>(context, existing.Types());

	idx_t base_row_id = 0;
	vector<int64_t> new_row_ids;
	ColumnDataAppendState append_state;
	new_data->InitializeAppend(append_state);
	for (auto &chunk : existing.Chunks()) {
		// slice out non-deleted rows
		SelectionVector sel(chunk.size());
		idx_t selected_rows = 0;

		for (idx_t r = 0; r < chunk.size(); r++) {
			idx_t position = base_row_id + r;
			auto row_id = inlined_data.GetRowId(position);
			if (new_deletes.find(row_id) != new_deletes.end()) {
				// deleted - skip
				continue;
			}
			sel.set_index(selected_rows++, r);
			new_row_ids.push_back(inlined_data.GetOutputRowId(position));
		}
		base_row_id += chunk.size();
		if (selected_rows == 0) {
			continue;
		}
		chunk.Slice(sel, selected_rows);
		new_data->Append(append_state, chunk);
	}

	// override the existing collection and row_ids
	inlined_data.data = std::move(new_data);
	inlined_data.row_ids = std::move(new_row_ids);
}

static void RemoveFieldStats(map<FieldIndex, DuckLakeColumnStats> &column_stats, const DuckLakeFieldId &field_id) {
	column_stats.erase(field_id.GetFieldIndex());
	for (auto &child_id : field_id.Children()) {
		RemoveFieldStats(column_stats, *child_id);
	}
}

void LocalTableChanges::AddColumnToLocalInlinedData(ClientContext &context, TableIndex table_id,
                                                    const LogicalType &new_column_type, FieldIndex new_field_index,
                                                    const Value &default_value) {
	lock_guard<mutex> guard(lock);
	auto entry = changes.find(table_id);
	if (entry == changes.end()) {
		throw InternalException("AddColumnToLocalInlinedData called but no transaction-local data exists");
	}
	auto &table_changes = entry->second;
	if (!table_changes.new_inlined_data) {
		throw InternalException("AddColumnToLocalInlinedData called but no inlined data exists");
	}

	auto &existing = *table_changes.new_inlined_data->data;

	// New types: existing + new column
	auto new_types = existing.Types();
	new_types.push_back(new_column_type);

	auto new_data = make_uniq<ColumnDataCollection>(context, new_types);

	ColumnDataAppendState append_state;
	new_data->InitializeAppend(append_state);

	bool has_default = !default_value.IsNull();

	for (auto &chunk : existing.Chunks()) {
		DataChunk new_chunk;
		new_chunk.Initialize(context, new_types);

		// Copy existing columns
		for (idx_t col_idx = 0; col_idx < chunk.ColumnCount(); col_idx++) {
			new_chunk.data[col_idx].Reference(chunk.data[col_idx]);
		}

		// New column: use default value or NULL
		auto &new_col_vector = new_chunk.data[chunk.ColumnCount()];
		if (has_default) {
			new_col_vector.Reference(default_value);
		} else {
			new_col_vector.SetVectorType(VectorType::CONSTANT_VECTOR);
			ConstantVector::SetNull(new_col_vector, true);
		}

		new_chunk.SetCardinality(chunk.size());
		new_data->Append(append_state, new_chunk);
	}

	// Add stats for new column
	idx_t total_rows = existing.Count();
	DuckLakeColumnStats new_col_stats(new_column_type);
	new_col_stats.num_values = total_rows;
	new_col_stats.has_num_values = true;
	if (has_default) {
		new_col_stats.null_count = 0;
		new_col_stats.has_null_count = true;
		if (total_rows > 0) {
			new_col_stats.any_valid = true;
			auto default_str = default_value.ToString();
			new_col_stats.has_min = true;
			new_col_stats.min = default_str;
			new_col_stats.has_max = true;
			new_col_stats.max = std::move(default_str);
		} else {
			new_col_stats.any_valid = false;
		}
	} else {
		new_col_stats.null_count = total_rows;
		new_col_stats.has_null_count = true;
		new_col_stats.any_valid = false;
	}

	table_changes.new_inlined_data->column_stats.emplace(new_field_index, std::move(new_col_stats));
	table_changes.new_inlined_data->data = std::move(new_data);
}

void LocalTableChanges::RemoveColumnFromLocalInlinedData(ClientContext &context, TableIndex table_id,
                                                         LogicalIndex removed_column_index,
                                                         const DuckLakeFieldId &field_id) {
	lock_guard<mutex> guard(lock);
	auto entry = changes.find(table_id);
	if (entry == changes.end()) {
		throw InternalException("RemoveColumnFromLocalInlinedData called but no transaction-local data exists");
	}
	auto &table_changes = entry->second;
	if (!table_changes.new_inlined_data) {
		throw InternalException("RemoveColumnFromLocalInlinedData called but no inlined data exists");
	}

	auto &existing = *table_changes.new_inlined_data->data;

	// New types: existing minus the removed column
	vector<LogicalType> new_types;
	for (idx_t col_idx = 0; col_idx < existing.Types().size(); col_idx++) {
		if (col_idx == removed_column_index.index) {
			continue;
		}
		new_types.push_back(existing.Types()[col_idx]);
	}

	auto new_data = make_uniq<ColumnDataCollection>(context, new_types);

	ColumnDataAppendState append_state;
	new_data->InitializeAppend(append_state);

	for (auto &chunk : existing.Chunks()) {
		DataChunk new_chunk;
		new_chunk.Initialize(context, new_types);

		idx_t new_col_idx = 0;
		for (idx_t col_idx = 0; col_idx < chunk.ColumnCount(); col_idx++) {
			if (col_idx == removed_column_index.index) {
				continue;
			}
			new_chunk.data[new_col_idx].Reference(chunk.data[col_idx]);
			new_col_idx++;
		}

		new_chunk.SetCardinality(chunk.size());
		new_data->Append(append_state, new_chunk);
	}

	// Remove stats for the dropped field and all its children
	RemoveFieldStats(table_changes.new_inlined_data->column_stats, field_id);

	table_changes.new_inlined_data->data = std::move(new_data);
}

optional_ptr<DuckLakeInlinedDataDeletes> LocalTableChanges::GetInlinedDeletes(TableIndex table_id,
                                                                              const string &table_name) const {
	lock_guard<mutex> guard(lock);
	auto entry = changes.find(table_id);
	if (entry == changes.end()) {
		return nullptr;
	}
	auto &table_changes = entry->second;
	auto delete_entry = table_changes.new_inlined_data_deletes.find(table_name);
	if (delete_entry == table_changes.new_inlined_data_deletes.end()) {
		return nullptr;
	}
	return delete_entry->second.get();
}

void LocalTableChanges::AddNewInlinedFileDeletes(TableIndex table_id, idx_t file_id, set<idx_t> new_deletes) {
	if (new_deletes.empty()) {
		return;
	}
	lock_guard<mutex> guard(lock);
	auto &table_changes = changes[table_id];
	if (!table_changes.new_inlined_file_deletes) {
		table_changes.new_inlined_file_deletes = make_uniq<DuckLakeInlinedFileDeletes>();
	}
	auto &file_deletes = table_changes.new_inlined_file_deletes->file_deletes[file_id];
	for (auto &row_id : new_deletes) {
		file_deletes.insert(row_id);
	}
}

void LocalTableChanges::AddCompaction(TableIndex table_id, DuckLakeCompactionEntry entry) {
	lock_guard<mutex> guard(lock);
	auto &table_changes = changes[table_id];
	table_changes.compactions.push_back(std::move(entry));
}

bool LocalTableChanges::HasLocalDeletes(TableIndex table_id) const {
	lock_guard<mutex> guard(lock);
	auto entry = changes.find(table_id);
	if (entry == changes.end()) {
		return false;
	}
	return !entry->second.new_delete_files.empty();
}

bool LocalTableChanges::HasAnyLocalChanges(TableIndex table_id) const {
	lock_guard<mutex> guard(lock);
	auto entry = changes.find(table_id);
	if (entry != changes.end() && !entry->second.IsEmpty()) {
		return true;
	}
	return false;
}

bool LocalTableChanges::HasLocalDeleteForFile(TableIndex table_id, const string &path) const {
	lock_guard<mutex> guard(lock);
	auto entry = changes.find(table_id);
	if (entry == changes.end()) {
		return false;
	}
	auto &table_changes = entry->second;
	auto file_entry = table_changes.new_delete_files.find(path);
	return file_entry != table_changes.new_delete_files.end() && !file_entry->second.empty() &&
	       file_entry->second.back().source == DeleteFileSource::REGULAR;
}

void LocalTableChanges::GetLocalDeleteForFile(TableIndex table_id, const string &path, DuckLakeFileData &result) const {
	lock_guard<mutex> guard(lock);
	auto entry = changes.find(table_id);
	if (entry == changes.end()) {
		return;
	}
	auto &table_changes = entry->second;
	auto file_entry = table_changes.new_delete_files.find(path);
	if (file_entry == table_changes.new_delete_files.end() || file_entry->second.empty()) {
		return;
	}
	auto &delete_file = file_entry->second.back();
	if (delete_file.source == DeleteFileSource::FLUSH) {
		// A staged physical mask is not a logical delete. The original
		// committed mask and inline positions remain visible until commit.
		return;
	}
	result.path = delete_file.file_name;
	result.file_size_bytes = delete_file.file_size_bytes;
	result.footer_size = delete_file.footer_size;
	result.encryption_key = delete_file.encryption_key;
	result.format = delete_file.format;
	result.delete_snapshot_max = delete_file.max_snapshot;
}

bool LocalTableChanges::HasLocalInlinedFileDeletes(TableIndex table_id) const {
	lock_guard<mutex> guard(lock);
	auto entry = changes.find(table_id);
	if (entry == changes.end()) {
		return false;
	}
	auto &table_changes = entry->second;
	if (!table_changes.new_inlined_file_deletes) {
		return false;
	}
	return !table_changes.new_inlined_file_deletes->file_deletes.empty();
}

void LocalTableChanges::GetLocalInlinedFileDeletesForFile(TableIndex table_id, idx_t file_id,
                                                          set<idx_t> &result) const {
	lock_guard<mutex> guard(lock);
	auto entry = changes.find(table_id);
	if (entry == changes.end()) {
		return;
	}
	auto &table_changes = entry->second;
	if (!table_changes.new_inlined_file_deletes) {
		return;
	}
	auto file_entry = table_changes.new_inlined_file_deletes->file_deletes.find(file_id);
	if (file_entry == table_changes.new_inlined_file_deletes->file_deletes.end()) {
		return;
	}
	// Merge the inlined deletes into the result set
	for (auto &row_id : file_entry->second) {
		result.insert(row_id);
	}
}

void LocalTableChanges::TransactionLocalDelete(ClientContext &context, TableIndex table_id,
                                               const string &data_file_path, DuckLakeDeleteFile delete_file) {
	lock_guard<mutex> guard(lock);
	auto entry = changes.find(table_id);
	if (entry == changes.end()) {
		throw InternalException(
		    "Transaction local delete called for table which does not have transaction local insertions");
	}
	auto &table_changes = entry->second;
	for (auto &file : table_changes.new_data_files) {
		if (file.file_name == data_file_path) {
			if (!file.delete_files.empty()) {
				auto &fs = FileSystem::GetFileSystem(context);
				vector<string> files_to_delete;
				files_to_delete.reserve(file.delete_files.size());
				for (auto &old_file : file.delete_files) {
					files_to_delete.push_back(old_file.file_name);
				}
				fs.RemoveFiles(files_to_delete);
				file.delete_files.clear();
			}
			file.delete_files.push_back(std::move(delete_file));
			return;
		}
	}
	throw InternalException("Failed to find matching transaction-local file for written delete file");
}

void LocalTableChanges::CleanupFiles(ClientContext &context, TableIndex table_id) {
	lock_guard<mutex> guard(lock);
	auto table_entry = changes.find(table_id);
	if (table_entry != changes.end()) {
		auto &table_changes = table_entry->second;
		auto &fs = FileSystem::GetFileSystem(context);
		for (auto &file : table_changes.new_data_files) {
			fs.RemoveFile(file.file_name);
			for (auto &del_file : file.delete_files) {
				fs.TryRemoveFile(del_file.file_name);
			}
		}
		for (auto &compaction : table_changes.compactions) {
			auto &file = compaction.written_file;
			if (file.file_name.empty()) {
				continue;
			}
			if (file.created_by_ducklake) {
				fs.TryRemoveFile(file.file_name);
			}
			for (auto &delete_file : file.delete_files) {
				fs.TryRemoveFile(delete_file.file_name);
			}
		}
		for (auto &file : table_changes.new_delete_files) {
			for (auto &delete_files : file.second) {
				fs.TryRemoveFile(delete_files.file_name);
			}
		}
#ifdef DUCKLAKE_VANE_DISTRIBUTED
		for (const auto &artifact : table_changes.distributed_artifacts) {
			CleanupDuckLakeDistributedArtifacts(fs, artifact.data_path, artifact.artifact_path);
		}
#endif
		changes.erase(table_entry);
	}
}

void LocalTableChanges::AddDeletesToMap(ClientContext &context, vector<DuckLakeDeleteFile> new_deletes,
                                        unordered_map<string, vector<DuckLakeDeleteFile>> &table_delete_map) {
	for (auto &file : new_deletes) {
		auto &data_file_path = file.data_file_path;
		if (data_file_path.empty()) {
			throw InternalException("Data file path needs to be set in delete");
		}
		if (file.source == DeleteFileSource::FLUSH) {
			// If we have a snapshot, this is a flushed delete file, we add it to the rooster
			table_delete_map[data_file_path].push_back(std::move(file));
		} else {
			// If not is a regular deletion
			auto existing_entry = table_delete_map.find(data_file_path);
			if (existing_entry != table_delete_map.end() && !existing_entry->second.empty()) {
				// If a file already exists we remove it
				auto &fs = FileSystem::GetFileSystem(context);
				for (auto &old_file : existing_entry->second) {
					// GetFilesExtended can overlay a staged mask path while
					// retaining the original committed mask ID. Its durable
					// cleanup descriptor must survive every local replacement.
					if (file.overwritten_delete_file.delete_file_id.IsValid() &&
					    file.overwritten_delete_file.delete_file_id == old_file.overwritten_delete_file.delete_file_id) {
						file.overwritten_delete_file.path = old_file.overwritten_delete_file.path;
					}
					fs.RemoveFile(old_file.file_name);
				}
				existing_entry->second.clear();
			}
			// We add the new file in
			table_delete_map[data_file_path].push_back(std::move(file));
		}
	}
}

void LocalTableChanges::AddDeletes(ClientContext &context, TableIndex table_id, vector<DuckLakeDeleteFile> files) {
	if (files.empty()) {
		return;
	}
	lock_guard<mutex> guard(lock);
	auto &table_changes = changes[table_id];
	auto &table_delete_map = table_changes.new_delete_files;
	LocalTableChanges::AddDeletesToMap(context, std::move(files), table_delete_map);
}

LocalTableChangeIterationHelper::LocalTableChangeIterationHelper(
    mutex &local_changes_lock, const map<TableIndex, LocalTableDataChanges> &changes_p)
    : lock(local_changes_lock), changes(changes_p) {
}

LocalTableChangeIterationHelper::LocalTableChangeIteratorEntry::LocalTableChangeIteratorEntry() {
}

TableIndex LocalTableChangeIterationHelper::LocalTableChangeIteratorEntry::GetTableIndex() const {
	return table_id;
}

const LocalTableDataChanges &LocalTableChangeIterationHelper::LocalTableChangeIteratorEntry::GetTableChanges() const {
	return *changes;
}

LocalTableChangeIterationHelper::LocalTableChangeIterator::LocalTableChangeIterator(
    map<TableIndex, LocalTableDataChanges>::const_iterator it_p,
    map<TableIndex, LocalTableDataChanges>::const_iterator end_it_p)
    : it(std::move(it_p)), end_it(std::move(end_it_p)) {
	if (it != end_it) {
		entry.table_id = it->first;
		entry.changes = it->second;
	}
}

LocalTableChangeIterationHelper::LocalTableChangeIterator &
LocalTableChangeIterationHelper::LocalTableChangeIterator::operator++() {
	it++;
	if (it != end_it) {
		entry.table_id = it->first;
		entry.changes = it->second;
	}
	return *this;
}

bool LocalTableChangeIterationHelper::LocalTableChangeIterator::operator!=(
    const LocalTableChangeIterator &other) const {
	return it != other.it;
}

const LocalTableChangeIterationHelper::LocalTableChangeIteratorEntry &
LocalTableChangeIterationHelper::LocalTableChangeIterator::operator*() const {
	return entry;
}

LocalTableChangeIterationHelper LocalTableChanges::Changes() const {
	return LocalTableChangeIterationHelper(lock, changes);
}

DuckLakeTransaction::DuckLakeTransaction(DuckLakeCatalog &ducklake_catalog, TransactionManager &manager,
                                         ClientContext &context)
    : Transaction(manager, context), ducklake_catalog(ducklake_catalog), db(*context.db),
      local_catalog_id(DuckLakeConstants::TRANSACTION_LOCAL_ID_START), catalog_version(0) {
	metadata_manager = DuckLakeMetadataManager::Create(*this);
	state = make_uniq<DuckLakeTransactionState>(db, ducklake_catalog.IsCommitInfoRequired(), new_name_maps,
	                                            ducklake_catalog.DataPath(), ducklake_catalog.Separator());
}

DuckLakeTransaction::~DuckLakeTransaction() {
}

const LocalTableChanges &DuckLakeTransaction::GetLocalChanges() const {
	return state->local_changes;
}
const set<TableIndex> &DuckLakeTransaction::GetDroppedTables() {
	return state->dropped_tables;
}
const set<TableIndex> &DuckLakeTransaction::GetDroppedViews() {
	return state->dropped_views;
}
const set<MacroIndex> &DuckLakeTransaction::GetDroppedScalarMacros() {
	return state->dropped_scalar_macros;
}
const set<MacroIndex> &DuckLakeTransaction::GetDroppedTableMacros() {
	return state->dropped_table_macros;
}
const set<TableIndex> &DuckLakeTransaction::GetRenamedTables() {
	return state->renamed_tables;
}
const case_insensitive_map_t<unique_ptr<DuckLakeCatalogSet>> &DuckLakeTransaction::GetNewTables() {
	return state->new_tables;
}

void DuckLakeTransaction::Start() {
}

void DuckLakeTransaction::Commit() {
	try {
		const auto changes_made = ChangesMade();
#ifdef DUCKLAKE_ENABLE_VORTEX
		unique_ptr<DuckLakeVortexCollectionLock::Key> publication_guard, write_admission;
		auto client = context.lock();
		auto retirement = DuckLakeVortexTableRetirement::Get(*client, ducklake_catalog);
		// A complete delete of a freshly flushed file can leave only staged metadata changes.
		// A missing-key mutation also commits its receipt without adding a snapshot.
		if (changes_made || !state->local_file_deletes.empty() ||
		    DuckLakeVortexWriteBatchState::Get(*client, ducklake_catalog)) {
			write_admission = DuckLakeVortexOptimizer::AdmitWrite(*this, *client, publication_guard);
		}
#endif
		if (changes_made) {
#ifdef DUCKLAKE_ENABLE_VORTEX
			if (retirement) {
				DuckLakeVortexOptimizer::CheckTableRetirement(*client, *this, *retirement);
				retirement->Stage(*this);
			}
			if (DuckLakeVortexRewriteState::Get(*client)) {
				DuckLakeVortexIndex::CheckRewriteCommit(*client, *this);
			} else {
				DuckLakeVortexIndex::CheckFileRetirements(*client, *this);
			}
#endif
			FlushChanges();
		} else if (connection) {
			bool track_postgres_commit = false;
#ifdef DUCKLAKE_ENABLE_VORTEX
			track_postgres_commit = ducklake_catalog.HasPostgresMetadata() && HasMetadataChanges();
#endif
			if (track_postgres_commit) {
				auto &metadata_catalog = Catalog::GetCatalog(*connection->context, ducklake_catalog.MetadataDatabaseName());
				state->commit_outcome = DuckLakeCommitOutcome::UNKNOWN;
				state->CommitMetadataConnection(*connection, metadata_catalog);
				state->commit_outcome = DuckLakeCommitOutcome::COMMITTED;
			} else {
				connection->Commit();
			}
			if (!state->flushed_inlined_tables.empty()) {
				DropEmptySupersededInlinedTablesClientSide();
			}
		}
	} catch (std::exception &ex) {
		ErrorData error(ex);
		if (state->commit_outcome == DuckLakeCommitOutcome::UNKNOWN) {
			error.Throw("DuckLake commit outcome is unknown; transaction files were retained. "
			            "Check the catalog from a new connection before retrying or reclaiming files. ");
		}
		if (state->commit_outcome == DuckLakeCommitOutcome::COMMITTED) {
			error.Throw(
			    "DuckLake metadata commit succeeded but finalization failed; transaction files were retained. ");
		}
		throw;
	}
	connection.reset();
	data_file_formats.clear();
	pending_data_file_formats.clear();
	state->local_changes.Clear();
	SetRequiresNewInlinedTable(false);
}

void DuckLakeTransaction::Rollback() {
	if (connection) {
		// rollback any changes made to the metadata catalog
		if (connection->context->transaction.HasActiveTransaction()) {
			connection->Rollback();
		}
		connection.reset();
	}
	state->CleanupFiles();
	data_file_formats.clear();
	pending_data_file_formats.clear();
	state->local_changes.Clear();
	SetRequiresNewInlinedTable(false);
}

void DuckLakeTransaction::ConfigurePostgresMetadataReads(ClientContext &context) {
	// Bind and scan metadata on the same PostgreSQL connection and snapshot.
	auto &config = DBConfig::GetConfig(context);
	auto &client_config = ClientConfig::GetConfig(context);
	ExtensionOption setting;
	if (!config.TryGetExtensionOption("pg_use_ctid_scan", setting)) {
		throw InvalidConfigurationException("PostgreSQL scanner does not expose pg_use_ctid_scan");
	}
	client_config.user_settings.SetUserSetting(setting.setting_index.GetIndex(), Value::BOOLEAN(false));
	if (config.TryGetExtensionOption("pg_staleness_query_enabled", setting)) {
		client_config.user_settings.SetUserSetting(setting.setting_index.GetIndex(), Value::BOOLEAN(false));
	}
}

Connection &DuckLakeTransaction::GetConnection() {
	lock_guard<mutex> lock(connection_lock);
	if (!connection) {
		connection = make_uniq<Connection>(db);
		// set the search path to the metadata catalog
		auto &client_data = ClientData::Get(*connection->context);
		// ensure we are only looking in the ducklake catalog schema during querying
		CatalogSearchEntry metadata_entry(ducklake_catalog.MetadataDatabaseName(),
		                                  ducklake_catalog.MetadataSchemaName());
		if (metadata_entry.schema.empty()) {
			metadata_entry.schema = "main";
		}
		client_data.catalog_search_path->Set(metadata_entry, CatalogSetPathType::SET_DIRECTLY);

		// set max error reporting to 0 so that during error reporting we don't traverse other schemas / catalogs
		auto &client_config = ClientConfig::GetConfig(*connection->context);
		client_config.user_settings.SetUserSetting(CatalogErrorMaxSchemasSetting::SettingIndex, Value::UBIGINT(0));
		// This connection owns the metadata transaction. Start it on the first metadata access.
		client_config.user_settings.SetUserSetting(ImmediateTransactionModeSetting::SettingIndex,
		                                           Value::BOOLEAN(false));
		if (ducklake_catalog.HasPostgresMetadata()) {
			auto &metadata = *connection->context;
			metadata.registered_state->Insert(VanePostgresInterruptOwner::Key(),
			                                 make_shared_ptr<VanePostgresInterruptOwner>(context));
			// The first metadata ATTACH may be what loads the PostgreSQL extension.
			if (ducklake_catalog.IsInitialized()) {
				ConfigurePostgresMetadataReads(metadata);
			}
		}
		connection->BeginTransaction();
	}
	return *connection;
}

case_insensitive_map_t<unique_ptr<DuckLakeCatalogSet>> &DuckLakeTransaction::GetNewMacroMap(CatalogType type) {
	switch (type) {
	case CatalogType::MACRO_ENTRY:
	case CatalogType::SCALAR_FUNCTION_ENTRY:
		return state->new_scalar_macros;
	case CatalogType::TABLE_MACRO_ENTRY:
	case CatalogType::TABLE_FUNCTION_ENTRY:
		return state->new_table_macros;
	default:
		throw InternalException("Unsupported catalog type for GetNewMacroMap");
	}
}

bool DuckLakeTransaction::ChangesMade() const {
	return state->SchemaChangesMade() || state->local_changes.HasChanges() || !state->dropped_files.empty() ||
	       !new_name_maps.name_maps.empty() || !pending_data_file_formats.empty() ||
	       (ducklake_catalog.HasPostgresMetadata() && !state->flushed_inlined_tables.empty());
}

bool DuckLakeTransaction::HasMetadataChanges() const {
	if (!connection || !connection->context->transaction.HasActiveTransaction()) {
		return false;
	}
	auto modified_db = connection->context->ActiveTransaction().ModifiedDatabase();
	return modified_db && StringUtil::CIEquals(modified_db->GetName(), ducklake_catalog.MetadataDatabaseName());
}

void GetTransactionTableChanges(reference<CatalogEntry> table_entry, TransactionChangeInformation &changes) {
	auto &final_table = table_entry.get().Cast<DuckLakeTableEntry>();
	while (true) {
		auto &table = table_entry.get().Cast<DuckLakeTableEntry>();
		switch (table.GetLocalChange().type) {
		case LocalChangeType::SET_PARTITION_KEY:
		case LocalChangeType::SET_NULL:
		case LocalChangeType::DROP_NULL:
		case LocalChangeType::RENAME_COLUMN:
		case LocalChangeType::ADD_COLUMN:
		case LocalChangeType::REMOVE_COLUMN:
		case LocalChangeType::CHANGE_COLUMN_TYPE:
		case LocalChangeType::SET_DEFAULT: {
			// this table was altered in a way that modifies the ducklake_schema_versions
			auto table_id = table.GetTableId();
			// don't report transaction-local tables yet - these will get added later on
			if (!table_id.IsTransactionLocal()) {
				changes.altered_tables.insert(table_id);
				changes.altered_tables_with_schema_version_changes.insert(table_id);
			}
			break;
		}
		case LocalChangeType::SET_COMMENT:
		case LocalChangeType::SET_COLUMN_COMMENT:
		case LocalChangeType::SET_SORT_KEY: {
			// this table was altered, but not in a way that would break the ability to compact across files (same
			// ducklake_schema_versions)
			auto table_id = table.GetTableId();
			// don't report transaction-local tables yet - these will get added later on
			if (!table_id.IsTransactionLocal()) {
				changes.altered_tables.insert(table_id);
			}
			break;
		}
		case LocalChangeType::NONE:
		case LocalChangeType::CREATED:
		case LocalChangeType::RENAMED: {
			// Intermediate names in the chain never become visible. A rename
			// also conflicts with another change of this committed identity.
			auto &schema = table.ParentSchema().Cast<DuckLakeSchemaEntry>();
			changes.created_tables[schema.name].insert(final_table);
			if (table.GetLocalChange().type == LocalChangeType::RENAMED && !table.GetTableId().IsTransactionLocal()) {
				changes.altered_tables.insert(table.GetTableId());
			}
			break;
		}
		default:
			throw NotImplementedException("Unsupported transaction local change in GetTransactionTableChanges");
		}
		if (!table_entry.get().HasChild()) {
			break;
		}
		table_entry = table_entry.get().Child();
	}
}

void GetTransactionViewChanges(reference<CatalogEntry> view_entry, TransactionChangeInformation &changes) {
	auto &final_view = view_entry.get().Cast<DuckLakeViewEntry>();
	while (true) {
		auto &view = view_entry.get().Cast<DuckLakeViewEntry>();
		switch (view.GetLocalChange().type) {
		case LocalChangeType::SET_COMMENT: {
			// this table was altered
			auto view_id = view.GetViewId();
			// don't report transaction-local views yet - these will get added later on
			if (!view_id.IsTransactionLocal()) {
				changes.altered_views.insert(view_id);
			}
			break;
		}
		case LocalChangeType::NONE:
		case LocalChangeType::CREATED:
		case LocalChangeType::RENAMED: {
			// Only the last name in this transaction's change chain is new.
			auto &schema = view.ParentSchema().Cast<DuckLakeSchemaEntry>();
			changes.created_tables[schema.name].insert(final_view);
			if (view.GetLocalChange().type == LocalChangeType::RENAMED && !view.GetViewId().IsTransactionLocal()) {
				changes.altered_views.insert(view.GetViewId());
			}
			break;
		}
		default:
			throw NotImplementedException("Unsupported transaction local change in GetTransactionTableChanges");
		}

		if (!view_entry.get().HasChild()) {
			break;
		}
		view_entry = view_entry.get().Child();
	}
}

TransactionChangeInformation DuckLakeTransaction::GetTransactionChanges() const {
	auto &dropped_tables = state->dropped_tables;
	auto &dropped_views = state->dropped_views;
	auto &dropped_scalar_macros = state->dropped_scalar_macros;
	auto &dropped_table_macros = state->dropped_table_macros;
	auto &dropped_schemas = state->dropped_schemas;
	auto &new_schemas = state->new_schemas;
	auto &new_scalar_macros = state->new_scalar_macros;
	auto &new_table_macros = state->new_table_macros;
	auto &new_tables = state->new_tables;
	auto &tables_deleted_from = state->tables_deleted_from;
	auto &local_changes = state->local_changes;

	TransactionChangeInformation changes;
	for (auto &dropped_table_idx : dropped_tables) {
		changes.dropped_tables.insert(dropped_table_idx);
	}
	for (auto &dropped_view_idx : dropped_views) {
		changes.dropped_views.insert(dropped_view_idx);
	}
	for (auto &dropped_macro_idx : dropped_scalar_macros) {
		changes.dropped_scalar_macros.insert(dropped_macro_idx);
	}
	for (auto &dropped_macro_idx : dropped_table_macros) {
		changes.dropped_table_macros.insert(dropped_macro_idx);
	}
	for (auto &entry : dropped_schemas) {
		changes.dropped_schemas.insert(entry);
	}
	if (new_schemas) {
		for (auto &entry : new_schemas->GetEntries()) {
			auto &schema_entry = entry.second->Cast<DuckLakeSchemaEntry>();
			changes.created_schemas.insert(schema_entry.name);
		}
	}
	for (auto &schema_entry : new_scalar_macros) {
		for (auto &entry : schema_entry.second->GetEntries()) {
			auto &macro = *entry.second;
			auto &schema = macro.ParentSchema().Cast<DuckLakeSchemaEntry>();
			changes.created_scalar_macros[schema.name].insert(macro);
		}
	}
	for (auto &schema_entry : new_table_macros) {
		for (auto &entry : schema_entry.second->GetEntries()) {
			auto &macro = *entry.second;
			auto &schema = macro.ParentSchema().Cast<DuckLakeSchemaEntry>();
			changes.created_table_macros[schema.name].insert(macro);
		}
	}
	for (auto &schema_entry : new_tables) {
		for (auto &entry : schema_entry.second->GetEntries()) {
			switch (entry.second->type) {
			case CatalogType::TABLE_ENTRY:
				GetTransactionTableChanges(*entry.second, changes);
				break;
			case CatalogType::VIEW_ENTRY:
				GetTransactionViewChanges(*entry.second, changes);
				break;
			default:
				throw InternalException("Unsupported type found in new_tables");
			}
		}
	}
	changes.tables_deleted_from = tables_deleted_from;
	for (auto &entry : local_changes.Changes()) {
		auto table_id = entry.GetTableIndex();
		if (table_id.IsTransactionLocal()) {
			// don't report transaction-local tables yet - these will get added later on
			continue;
		}
		auto &table_changes = entry.GetTableChanges();
		AddTableChanges(table_id, table_changes, changes);
	}
	// The first file-format transition changes the table's write contract. Use
	// the existing snapshot conflict protocol to order it with schema changes.
	for (auto &entry : pending_data_file_formats) {
		if (dropped_tables.find(entry.first) == dropped_tables.end()) {
			changes.altered_tables.insert(entry.first);
		}
	}
#ifdef DUCKLAKE_ENABLE_VORTEX
	auto rewrite = DuckLakeVortexRewriteState::Get(*context.lock());
	if (rewrite && (rewrite->retire || rewrite->prune)) {
		changes.tables_rewrite_delete.insert(TableIndex(rewrite->table_id));
	}
#endif
	return changes;
}

set<TableIndex> DuckLakeTransaction::GetLogicalWriteTables() const {
	auto changes = GetTransactionChanges();
	set<TableIndex> result = state->tables_deleted_from;
#ifdef DUCKLAKE_ENABLE_VORTEX
	result.insert(state->local_file_deletes.begin(), state->local_file_deletes.end());
#endif
	for (auto tables : {&changes.altered_tables, &changes.dropped_tables}) {
		result.insert(tables->begin(), tables->end());
	}
	result.insert(state->renamed_tables.begin(), state->renamed_tables.end());
	for (auto &entry : state->local_changes.Changes()) {
		auto &local = entry.GetTableChanges();
		bool logical =
		    local.new_inlined_data || !local.new_inlined_data_deletes.empty() || local.new_inlined_file_deletes;
		for (auto &file : local.new_data_files) {
			logical |= !file.begin_snapshot.IsValid();
		}
		for (auto &deletes : local.new_delete_files) {
			for (auto &file : deletes.second) {
				logical |= file.source == DeleteFileSource::REGULAR;
			}
		}
		if (logical) {
			result.insert(entry.GetTableIndex());
		}
	}
	return result;
}

// DuckLakeCommitState is defined in storage/ducklake_commit_state.hpp

void DuckLakeTransaction::AddTableChanges(TableIndex table_id, const LocalTableDataChanges &table_changes,
                                          TransactionChangeInformation &changes) {
	bool inserted_data = false;
	bool flushed_inline_data = false;
	for (auto &file : table_changes.new_data_files) {
		if (file.begin_snapshot.IsValid()) {
			flushed_inline_data = true;
		} else {
			inserted_data = true;
		}
	}

	if (inserted_data) {
		changes.tables_inserted_into.insert(table_id);
	}
	if (flushed_inline_data) {
		changes.tables_flushed_inlined.insert(table_id);
	}
	if (table_changes.new_inlined_data) {
		changes.tables_inserted_inlined.insert(table_id);
	}
	if (!table_changes.new_delete_files.empty()) {
		changes.tables_deleted_from.insert(table_id);
	}
	if (!table_changes.new_inlined_data_deletes.empty() || table_changes.new_inlined_file_deletes) {
		changes.tables_deleted_inlined.insert(table_id);
	}
	for (auto &compaction : table_changes.compactions) {
		switch (compaction.type) {
		case CompactionType::MERGE_ADJACENT_TABLES:
			changes.tables_merge_adjacent.insert(table_id);
			break;
		case CompactionType::REWRITE_DELETES:
			changes.tables_rewrite_delete.insert(table_id);
			break;
		default:
			throw InternalException("Unknown compaction type");
		}
	}
}

DuckLakePartitionInfo DuckLakeTransaction::GetNewPartitionKey(DuckLakeCommitState &commit_state,
                                                              DuckLakeTableEntry &table) {
	DuckLakePartitionInfo partition_key;
	partition_key.table_id = commit_state.GetTableId(table);
	if (partition_key.table_id.IsTransactionLocal()) {
		throw InternalException("Trying to write partition with transaction local table-id");
	}
	// insert the new partition data
	auto partition_data = table.GetPartitionData();
	if (!partition_data) {
		// dropping partition data - insert the empty partition key data for this table
		return partition_key;
	}
	// key the remap off the original transaction-local id: a previous failed commit attempt may have
	// already overwritten partition_id, while data files still reference the transaction-local id
	auto local_partition_id = partition_data->local_partition_id.IsValid()
	                              ? partition_data->local_partition_id.GetIndex()
	                              : partition_data->partition_id;
	auto partition_id = commit_state.commit_snapshot.next_catalog_id++;
	partition_key.id = partition_id;
	partition_data->partition_id = partition_id;
	for (auto &field : partition_data->fields) {
		DuckLakePartitionFieldInfo partition_field;
		partition_field.partition_key_index = field.partition_key_index;
		partition_field.field_id = field.field_id;
		switch (field.transform.type) {
		case DuckLakeTransformType::IDENTITY:
			partition_field.transform = "identity";
			break;
		case DuckLakeTransformType::YEAR:
			partition_field.transform = "year";
			break;
		case DuckLakeTransformType::MONTH:
			partition_field.transform = "month";
			break;
		case DuckLakeTransformType::DAY:
			partition_field.transform = "day";
			break;
		case DuckLakeTransformType::HOUR:
			partition_field.transform = "hour";
			break;
		case DuckLakeTransformType::BUCKET:
			partition_field.transform = StringUtil::Format("bucket(%d)", field.transform.bucket_count);
			break;
		default:
			throw NotImplementedException("Unimplemented transform type for partition");
		}
		partition_key.fields.push_back(std::move(partition_field));
	}
	commit_state.committed_partition_ids[local_partition_id] = partition_id;
	return partition_key;
}

DuckLakeSortInfo DuckLakeTransaction::GetNewSortKey(DuckLakeCommitState &commit_state, DuckLakeTableEntry &table) {
	DuckLakeSortInfo sort_key;
	sort_key.table_id = commit_state.GetTableId(table);
	if (sort_key.table_id.IsTransactionLocal()) {
		throw InternalException("Trying to write sort with transaction local table-id");
	}

	// insert the new sort data
	auto sort_data = table.GetSortData();
	if (!sort_data) {
		// dropping sort data - insert the empty sort key data for this table
		return sort_key;
	}

	auto sort_id = commit_state.commit_snapshot.next_catalog_id++;
	sort_key.id = sort_id;
	sort_data->sort_id = sort_id;
	for (auto &field : sort_data->fields) {
		DuckLakeSortFieldInfo sort_field;
		sort_field.sort_key_index = field.sort_key_index;
		sort_field.expression = field.expression;
		sort_field.dialect = field.dialect;
		sort_field.sort_direction = field.sort_direction;
		sort_field.null_order = field.null_order;

		sort_key.fields.push_back(std::move(sort_field));
	}

	return sort_key;
}

vector<DuckLakeColumnInfo> DuckLakeTableEntry::GetTableColumns() const {
	vector<DuckLakeColumnInfo> result;
	auto not_null_fields = GetNotNullFields();
	for (auto &col : GetColumns().Logical()) {
		auto col_info = DuckLakeTableEntry::ConvertColumn(col.GetName(), col.GetType(), GetFieldId(col.Physical()));
		if (not_null_fields.count(col.GetName())) {
			// no null values allowed in this field
			col_info.nulls_allowed = false;
		}
		result.push_back(std::move(col_info));
	}
	return result;
}

DuckLakeTableInfo DuckLakeTableEntry::GetTableInfo() const {
	auto &schema = ParentSchema().Cast<DuckLakeSchemaEntry>();
	DuckLakeTableInfo table_entry;
	table_entry.id = GetTableId();
	table_entry.uuid = GetTableUUID();
	table_entry.schema_id = schema.GetSchemaId();
	table_entry.name = name;
	table_entry.path = DataPath();
	return table_entry;
}

DuckLakeTableInfo DuckLakeTransaction::GetNewTable(DuckLakeCommitState &commit_state, DuckLakeTableEntry &table) {
	auto table_entry = table.GetTableInfo();
	auto original_id = table_entry.id;
	bool is_new_table;
	if (original_id.IsTransactionLocal()) {
		table_entry.id = TableIndex(commit_state.commit_snapshot.next_catalog_id++);
		is_new_table = true;
	} else {
		// this table already has an id - keep it
		// this happens if e.g. this table is renamed
		table_entry.id = original_id;
		is_new_table = false;
	}
	commit_state.RemapIdentifier(table_entry.schema_id);
	if (is_new_table) {
		// if this is a new table - write the columns
		table_entry.columns = table.GetTableColumns();
	}
	return table_entry;
}

DuckLakeViewInfo DuckLakeTransaction::GetNewView(DuckLakeCommitState &commit_state, DuckLakeViewEntry &view) {
	auto &schema = view.ParentSchema().Cast<DuckLakeSchemaEntry>();
	DuckLakeViewInfo view_entry;
	auto original_id = view.GetViewId();
	if (original_id.IsTransactionLocal()) {
		view_entry.id = TableIndex(commit_state.commit_snapshot.next_catalog_id++);
	} else {
		// this view already has an id - keep it
		// this happens if e.g. this view is renamed
		view_entry.id = original_id;
	}
	view_entry.uuid = view.GetViewUUID();
	view_entry.schema_id = commit_state.GetSchemaId(schema);
	view_entry.name = view.name;
	view_entry.dialect = "duckdb";
	view_entry.sql = view.GetQuerySQL();
	view_entry.column_aliases = view.aliases;
	return view_entry;
}

DuckLakeGlobalStatsInfo DuckLakeTransaction::ConvertNewGlobalStats(TableIndex table_id,
                                                                   const DuckLakeNewGlobalStats &new_global_stats) {
	DuckLakeGlobalStatsInfo stats;
	stats.table_id = table_id;

	stats.initialized = new_global_stats.initialized;
	auto &new_stats = new_global_stats.stats;
	for (auto &entry : new_stats.column_stats) {
		DuckLakeGlobalColumnStatsInfo col_stats;
		col_stats.column_id = entry.first;
		auto &column_stats = entry.second;
		col_stats.has_contains_null = column_stats.has_null_count;
		if (column_stats.has_null_count) {
			col_stats.contains_null = column_stats.null_count > 0;
		}
		col_stats.has_contains_nan = column_stats.has_contains_nan;
		if (column_stats.has_contains_nan) {
			col_stats.contains_nan = column_stats.contains_nan;
		}
		col_stats.has_min = column_stats.has_min;
		if (column_stats.has_min) {
			col_stats.min_val = column_stats.min;
		}
		col_stats.has_max = column_stats.has_max;
		if (column_stats.has_max) {
			col_stats.max_val = column_stats.max;
		}
		if (column_stats.extra_stats) {
			col_stats.has_extra_stats = column_stats.extra_stats->TrySerialize(col_stats.extra_stats);
		} else {
			col_stats.has_extra_stats = false;
		}
		stats.column_stats.push_back(std::move(col_stats));
	}
	stats.record_count = new_stats.record_count;
	stats.next_row_id = new_stats.next_row_id;
	stats.table_size_bytes = new_stats.table_size_bytes;
	return stats;
}

DuckLakeColumnStatsInfo DuckLakeColumnStatsInfo::FromColumnStats(FieldIndex field_id,
                                                                 const DuckLakeColumnStats &stats) {
	DuckLakeColumnStatsInfo column_stats;
	column_stats.column_id = field_id;
	column_stats.min_val = stats.has_min ? DuckLakeUtil::StatsToString(stats.min) : "NULL";
	column_stats.max_val = stats.has_max ? DuckLakeUtil::StatsToString(stats.max) : "NULL";
	column_stats.column_size_bytes = to_string(stats.column_size_bytes);
	if (stats.has_null_count && stats.has_num_values) {
		// value_count should be the count of non-null values: num_values - null_count
		// Validate that null_count doesn't exceed num_values to prevent underflow
		if (stats.null_count > stats.num_values) {
			// Invalid stats - null_count can't exceed total values
			column_stats.value_count = "NULL";
			column_stats.null_count = "NULL";
		} else {
			column_stats.value_count = to_string(stats.num_values - stats.null_count);
			column_stats.null_count = to_string(stats.null_count);
		}
	} else {
		column_stats.value_count = "NULL";
		column_stats.null_count = "NULL";
	}
	if (stats.has_contains_nan) {
		column_stats.contains_nan = stats.contains_nan ? "true" : "false";
	} else {
		column_stats.contains_nan = "NULL";
	}
	column_stats.extra_stats = "NULL";
	if (stats.extra_stats) {
		stats.extra_stats->Serialize(column_stats);
	}
	return column_stats;
}

DuckLakeFileInfo DuckLakeTransaction::BuildDataFileInfo(const DuckLakeDataFile &file, DuckLakeSnapshot &commit_snapshot,
                                                        TableIndex table_id, optional_idx row_id_start) {
	DuckLakeFileInfo data_file;
	data_file.id = DataFileIndex(commit_snapshot.next_file_id++);
	data_file.table_id = table_id;
	data_file.file_name = file.file_name;
	data_file.format = file.format;
	data_file.row_count = file.row_count;
	data_file.file_size_bytes = file.file_size_bytes;
	data_file.footer_size = file.footer_size;
	data_file.partition_id = file.partition_id;
	data_file.encryption_key = file.encryption_key;
	data_file.row_id_start = row_id_start;
	data_file.mapping_id = file.mapping_id;
	data_file.begin_snapshot = file.begin_snapshot;
	data_file.max_partial_file_snapshot = file.max_partial_file_snapshot;
	data_file.column_stats = file.column_stats;
	for (auto &partition_entry : file.partition_values) {
		DuckLakeFilePartitionInfo partition_info;
		partition_info.partition_column_idx = partition_entry.partition_column_idx;
		partition_info.partition_value = partition_entry.partition_value;
		data_file.partition_values.push_back(std::move(partition_info));
	}
	return data_file;
}

DuckLakeDeleteFileInfo DuckLakeTransaction::GetNewDeleteFile(TableIndex table_id,
                                                             const DuckLakeCommitState &commit_state,
                                                             const DuckLakeDeleteFile &file) {
	DuckLakeDeleteFileInfo delete_file;
	delete_file.id = DataFileIndex(commit_state.commit_snapshot.next_file_id++);
	delete_file.table_id = table_id;
	delete_file.data_file_id = file.data_file_id;
	delete_file.path = file.file_name;
	delete_file.format = file.format;
	delete_file.delete_count = file.delete_count;
	delete_file.file_size_bytes = file.file_size_bytes;
	delete_file.footer_size = file.footer_size;
	delete_file.encryption_key = file.encryption_key;
	delete_file.begin_snapshot = file.begin_snapshot;
	delete_file.max_snapshot = file.max_snapshot;
	auto resolve_publication = [&](optional_idx &snapshot) {
		if (snapshot.IsValid() && snapshot.GetIndex() == DuckLakeConstants::PENDING_DELETE_SNAPSHOT) {
			snapshot = commit_state.commit_snapshot.snapshot_id;
		}
	};
	resolve_publication(delete_file.begin_snapshot);
	resolve_publication(delete_file.max_snapshot);
	return delete_file;
}

bool DuckLakeTransaction::RetryOnError(const string &original_message) {
	auto message = StringUtil::Lower(original_message);
	// retry on primary key errors
	if (StringUtil::Contains(message, "primary key") || StringUtil::Contains(message, "unique")) {
		return true;
	}
	// retry on conflicts
	if (StringUtil::Contains(message, "conflict")) {
		return true;
	}
	// retry on concurrent access
	if (StringUtil::Contains(message, "concurrent")) {
		return true;
	}
	return false;
}

DuckLakeRetryConfig DuckLakeRetryConfig::FromContext(ClientContext &context) {
	DuckLakeRetryConfig config;
	Value setting_val;
	if (context.TryGetCurrentSetting("ducklake_max_retry_count", setting_val)) {
		config.max_retry_count = setting_val.GetValue<idx_t>();
	}
	if (context.TryGetCurrentSetting("ducklake_retry_wait_ms", setting_val)) {
		config.retry_wait_ms = setting_val.GetValue<idx_t>();
	}
	if (context.TryGetCurrentSetting("ducklake_retry_backoff", setting_val)) {
		config.retry_backoff = setting_val.GetValue<double>();
	}
	return config;
}

void DuckLakeTransaction::FlushChanges() {
	if (!ChangesMade()) {
		return;
	}
	auto retry_config = DuckLakeRetryConfig::FromContext(*context.lock());
#ifdef DUCKLAKE_ENABLE_VORTEX
	if (DuckLakeVortexRewriteState::Get(*context.lock())) {
		retry_config.max_retry_count = 0;
	}
#endif
	if (ducklake_catalog.HasPostgresMetadata() && HasMetadataChanges()) {
		// File changes can be replayed. Metadata statements already issued by the caller cannot.
		retry_config.max_retry_count = 0;
	}
	auto transaction_changes = GetTransactionChanges();
	if (metadata_manager->CanSkipSnapshotFetch(transaction_changes)) {
		lock_guard<mutex> guard(snapshot_lock);
		if (snapshot) {
			metadata_manager->FlushChangesServerSide(*this, *snapshot, transaction_changes, retry_config);
		} else {
			DuckLakeSnapshot sentinel;
			metadata_manager->FlushChangesServerSide(*this, sentinel, transaction_changes, retry_config);
		}
	} else {
		auto transaction_snapshot = GetSnapshot();
		if (metadata_manager->ExecuteRetrialsServerSide()) {
			metadata_manager->FlushChangesServerSide(*this, transaction_snapshot, transaction_changes, retry_config);
		} else {
			RunCommitLoop(transaction_snapshot, transaction_changes, retry_config);
		}
	}
}

void DuckLakeTransaction::ApplyServerSideCommit(idx_t schema_version) {
	state->commit_outcome = DuckLakeCommitOutcome::COMMITTED;
	catalog_version = schema_version;
	if (connection) {
		connection->Commit();
	}
}

void DuckLakeTransaction::MarkCommitAttempted() {
	state->commit_outcome = DuckLakeCommitOutcome::UNKNOWN;
}

void DuckLakeTransaction::DropEmptySupersededInlinedTablesClientSide() {
	if (ducklake_catalog.HasPostgresMetadata()) {
		return;
	}
	DuckLakeCommitContext context;
	context.query_metadata = [&](string q) {
		return metadata_manager->Query(q);
	};
	context.invalidate_schema_cache = [&](idx_t schema_version) {
		ducklake_catalog.InvalidateSchemaCache(schema_version);
	};
	DuckLakeTransactionState::DropEmptySupersededInlinedTables(context);
}

void DuckLakeTransaction::RunCommitLoop(DuckLakeSnapshot transaction_snapshot,
                                        const TransactionChangeInformation &transaction_changes,
                                        const DuckLakeRetryConfig &retry_config) {
#ifdef DUCKLAKE_VANE_DISTRIBUTED
	auto effective_retry_config = retry_config;
	effective_retry_config.fail_on_snapshot_conflict = fail_distributed_write_on_snapshot_conflict;
#endif
#ifdef DUCKLAKE_ENABLE_VORTEX
	const auto &metadata_type = ducklake_catalog.MetadataType();
	const bool native_metadata =
	    metadata_type.empty() || metadata_type == "duckdb" || ducklake_catalog.HasPostgresMetadata();
	const bool native_retries = retry_config.max_retry_count && native_metadata;
	const auto admitted_identity =
	    native_retries ? DuckLakeVortexIndex::BoundCatalogIdentity(*this) : DuckLakeVortexCatalogIdentity {};
#endif
	DuckLakeCommitContext context;
	// Retire emptied superseded layouts atomically with the new files. PostgreSQL
	// retains the physical relation for older MVCC readers until logical table cleanup.
	context.retire_flushed_inlined = ducklake_catalog.HasPostgresMetadata();
	context.skip_drop_empty_inlined = context.retire_flushed_inlined;
	bool postgres_maintenance = false;
	bool postgres_inline_flush = false;
	if (ducklake_catalog.HasPostgresMetadata()) {
		postgres_inline_flush = !state->flushed_inlined_tables.empty();
		// A flush can stage masks even when the table has never contained inline data rows.
		for (auto &entry : state->local_changes.Changes()) {
			for (auto &deletes : entry.GetTableChanges().new_delete_files) {
				for (auto &file : deletes.second) {
					postgres_inline_flush |= file.source == DeleteFileSource::FLUSH;
				}
			}
		}
		postgres_maintenance = postgres_inline_flush || !transaction_changes.tables_merge_adjacent.empty() ||
		                       !transaction_changes.tables_rewrite_delete.empty() ||
		                       !state->validated_ddl_schemas.empty() || !state->GetRowValidatedTables().empty();
	}
	unique_ptr<PostgresMaintenanceScope> commit_maintenance;
	auto require_complete_maintenance_metadata = [&]() {
		if (postgres_maintenance) {
			// A retry uses a new metadata transaction and must load a new maintenance schema.
			commit_maintenance.reset();
			commit_maintenance = PreparePostgresMaintenance("commit validated DuckLake changes", false);
			if (postgres_inline_flush) {
				AcquirePostgresInlineSnapshot(true);
			}
			context.retire_flushed_inlined = !state->flushed_inlined_tables.empty();
			if (context.retire_flushed_inlined &&
			    !GetConnection().TableInfo(ducklake_catalog.MetadataDatabaseName(), ducklake_catalog.MetadataSchemaName(),
			                               "ducklake_retired_inlined_data_tables")) {
				// An old catalog needs the ledger only when a flushed layout has a successor.
				// A DML-only maintenance role may flush the sole current layout without DDL.
				context.retire_flushed_inlined =
				    metadata_manager->MayRetirePostgresInlinedTables(state->flushed_inlined_tables);
				if (context.retire_flushed_inlined) {
					string create = "CREATE TABLE IF NOT EXISTS {METADATA_CATALOG}.ducklake_retired_inlined_data_tables("
					                "table_id BIGINT NOT NULL, table_name VARCHAR PRIMARY KEY, schema_version BIGINT NOT NULL);";
					auto created = metadata_manager->Execute(GetSnapshot(), create);
					if (created->HasError()) {
						created->GetErrorObject().Throw("Failed to initialize DuckLake inline retirement ledger: ");
					}
				}
			}
			// This metadata transaction ends with the commit attempt. Keep the guard active during stats reads.
			commit_maintenance->restore.clear();
		}
	};
	context.conflict_query_executor = [&](string q) -> unique_ptr<QueryResult> {
		auto result = metadata_manager->Query(transaction_snapshot, q);
		if (result->HasError()) {
			result->GetErrorObject().Throw("Failed to commit DuckLake transaction - failed to get snapshot and "
			                               "snapshot changes for conflict resolution:");
		}
		return result;
	};
	context.get_snapshot = [&]() {
		return GetSnapshot();
	};
	context.prepare_physical_rewrite_markers = [&]() {
		if (!ducklake_catalog.HasPostgresMetadata() && !ducklake_catalog.MetadataType().empty() &&
		    ducklake_catalog.MetadataType() != "duckdb") {
			return false;
		}
#ifdef DUCKLAKE_ENABLE_VORTEX
		if (DuckLakeVortexRewriteState::Get(*this->context.lock())) {
			// Indexed maintenance publishes its own source and generation transition.
			return false;
		}
#endif
		metadata_manager->EnsurePhysicalRewriteMarkers();
		return true;
	};
	context.execute_commit_batch = [&](DuckLakeSnapshot snapshot, string &query) {
		auto result = metadata_manager->Execute(snapshot, query);
#ifdef DUCKLAKE_ENABLE_VORTEX
		if (!result->HasError() && DuckLakeVortexRewriteState::Get(*this->context.lock())) {
			DuckLakeVortexIndex::PublishRewrite(*this->context.lock(), *this, snapshot);
		}
#endif
		return result;
	};
	context.before_commit = [&]() {
		if (metadata_manager->TakePendingCacheClear()) {
			metadata_manager->ClearCache();
		}
#ifdef DUCKLAKE_ENABLE_VORTEX
		auto rewrite = DuckLakeVortexRewriteState::Get(*this->context.lock());
		if (rewrite) {
			rewrite->check("rewrite_before_native_commit");
		}
		auto retirement = DuckLakeVortexTableRetirement::Get(*this->context.lock(), ducklake_catalog);
		if (retirement) {
			retirement->check("retire_before_native_commit");
		}
		auto write_batch = DuckLakeVortexWriteBatchState::Get(*this->context.lock(), ducklake_catalog);
		if (write_batch && write_batch->caller.IsInterrupted()) {
			throw InterruptException();
		}
#endif
	};
	context.commit_connection = [&]() {
		auto &metadata_catalog = Catalog::GetCatalog(*connection->context, ducklake_catalog.MetadataDatabaseName());
		state->CommitMetadataConnection(*connection, metadata_catalog);
#ifdef DUCKLAKE_ENABLE_VORTEX
		auto retirement = DuckLakeVortexTableRetirement::Get(*this->context.lock(), ducklake_catalog);
		if (retirement) {
			DuckLakeVortexOptimizer::FinishTableRetirement(*this->context.lock(), *retirement);
		}
#endif
	};
	context.try_rollback = [&]() {
		if (connection->context->transaction.HasActiveTransaction()) {
			connection->Rollback();
		}
	};
	auto read_commit_message_requirement = [&]() {
		if (ducklake_catalog.HasPostgresMetadata()) {
			state->require_commit_message =
			    ducklake_catalog.GetConfigOption<string>(*this, "require_commit_message", {}, {}, "false") == "true";
		}
	};
	context.prepare_retry = [&]() {
		metadata_manager->ClearInlinedTableCaches();
		postgres_config_options.reset();
		connection->BeginTransaction();
		require_complete_maintenance_metadata();
#ifdef DUCKLAKE_ENABLE_VORTEX
		if (native_retries) {
			auto attached = DatabaseManager::Get(*connection->context).GetDatabase(ducklake_catalog.GetName());
			if (!attached || attached->oid != admitted_identity.lake_oid) {
				throw TransactionException("DuckLake catalog attachment changed before commit retry");
			}
			DuckLakeVortexIndex::CheckCatalogIdentity(*this, admitted_identity);
		}
#endif
		snapshot.reset();
		data_file_formats.clear();
		for (auto &entry : pending_data_file_formats) {
			if (state->dropped_tables.find(entry.first) != state->dropped_tables.end()) {
				continue;
			}
			DuckLakeConfigOption option;
			option.table_id = entry.first;
			option.option.key = "experimental_data_file_format";
			option.option.value = DataFileFormatToString(entry.second);
			SetConfigOption(option);
		}
		read_commit_message_requirement();
	};
	context.query_metadata = [&](string q) {
		return metadata_manager->Query(q);
	};
	context.query_metadata_with_snapshot = [&](DuckLakeSnapshot s, string q) {
		return metadata_manager->Query(s, q);
	};
	context.try_append_data_files = [&](DuckLakeSnapshot &snapshot, const vector<DuckLakeFileInfo> &files,
	                                    const vector<DuckLakeTableInfo> &new_tables,
	                                    vector<DuckLakeSchemaInfo> &new_schemas) {
		return metadata_manager->TryAppendDataFiles(snapshot, files, new_tables, new_schemas);
	};
	context.write_inlined_tables = [&](DuckLakeSnapshot snapshot, const vector<DuckLakeTableInfo> &tables,
	                                   const set<TableIndex> &tables_with_staged_inline_rows) {
		return metadata_manager->WriteNewInlinedTables(snapshot, tables, tables_with_staged_inline_rows);
	};
	context.write_inlined_data = [&](DuckLakeSnapshot &snapshot, const vector<DuckLakeInlinedDataInfo> &new_data,
	                                 const vector<DuckLakeTableInfo> &new_tables,
	                                 const vector<DuckLakeTableInfo> &new_inlined_data_tables_result) {
		return metadata_manager->WriteNewInlinedData(snapshot, new_data, new_tables, new_inlined_data_tables_result);
	};
	context.get_table_stats = [&](TableIndex table_id) {
		return ducklake_catalog.GetTableStats(*this, table_id);
	};
	context.get_table_column_schema = [&](TableIndex table_id, DuckLakeSnapshot snapshot) {
		// The full flattened schema at the commit snapshot: top-level roots (is_root=true) plus every nested
		// struct/list/map/array leaf (is_root=false). Roots carry the inlined-data merge (TryMergeInlinedStats
		// references columns by name and bails on any non-scalar root); leaves carry their own per-file stats keyed
		// by leaf FieldIndex, which the rewrite recompute must merge. Each node uses its authoritative stored
		// FieldIndex (ALTER ADD FIELD makes nested leaf ids non-contiguous, so they cannot be re-derived).
		auto read_schema = [&](DuckLakeSnapshot at) {
			vector<DuckLakeColumnSchemaEntry> schema;
			auto entry = ducklake_catalog.GetEntryById(*this, at, table_id);
			if (!entry) {
				return schema;
			}
			std::function<void(const DuckLakeFieldId &, bool)> add_field = [&](const DuckLakeFieldId &field, bool is_root) {
				schema.push_back({field.GetFieldIndex(), field.Name(), field.Type(), is_root});
				for (auto &child : field.Children()) {
					add_field(*child, false);
				}
			};
			for (auto &field : entry->Cast<DuckLakeTableEntry>().GetFieldData().GetFieldIds()) {
				add_field(*field, true);
			}
			return schema;
		};
		auto schema = read_schema(snapshot);
		if (snapshot.schema_version != transaction_snapshot.schema_version) {
			// A rewrite may replay its physical output across a concurrent schema
			// change, but its column statistics were generated for the admitted fields.
			// Keep conservative existing bounds if those fields changed.
			auto admitted = read_schema(transaction_snapshot);
			if (schema.size() != admitted.size() ||
			    !std::equal(schema.begin(), schema.end(), admitted.begin(),
			                [](const DuckLakeColumnSchemaEntry &a, const DuckLakeColumnSchemaEntry &b) {
				                return a.field_index == b.field_index && a.column_name == b.column_name &&
				                       a.column_type == b.column_type && a.is_root == b.is_root;
			                })) {
				schema.clear();
			}
		}
		return schema;
	};
	context.get_inline_stats_input = [&](TableIndex table_id, DuckLakeSnapshot snapshot) {
		DuckLakeInlineStatsInput input;
		auto entry = ducklake_catalog.GetEntryById(*this, snapshot, table_id);
		if (!entry) {
			return input;
		}
		auto &table = entry->Cast<DuckLakeTableEntry>();
		for (auto &layout : table.GetInlinedDataTables(*this, snapshot)) {
			auto count = metadata_manager->GetNetInlinedRowCount(layout.table_name, snapshot);
			if (count == 0) {
				continue;
			}
			if (ducklake_catalog.HasPostgresMetadata()) {
				// PostgreSQL stores several logical scalars as text or binary data. Aggregating their
				// physical MIN/MAX and interpreting those values as logical bounds is not order preserving.
				for (auto &field : table.GetFieldData().GetFieldIds()) {
					auto physical_type = metadata_manager->GetColumnTypeInternal(field->Type());
					if (physical_type == "VARCHAR" || physical_type == "BYTEA") {
						input.comparable = false;
						return input;
					}
				}
			}
			if (ducklake_catalog.HasPostgresMetadata() && layout.schema_version != snapshot.schema_version) {
				auto layout_entry = ducklake_catalog.GetEntryForSchemaVersion(*this, table_id, layout.schema_version);
				if (!layout_entry) {
					input.comparable = false;
					return input;
				}
				auto &historical_table = layout_entry->Cast<DuckLakeTableEntry>();
				for (auto &field : table.GetFieldData().GetFieldIds()) {
					auto prior = historical_table.GetFieldId(field->GetFieldIndex());
					if (!prior || prior->Name() != field->Name() || prior->Type() != field->Type()) {
						input.comparable = false;
						return input;
					}
				}
			}
			input.tables.push_back({layout.table_name, count});
		}
		return input;
	};
	context.get_exact_data_file_row_count = [&](TableIndex table_id, DuckLakeSnapshot snapshot) -> optional_idx {
		return metadata_manager->GetExactDataFileRowCount(table_id, snapshot);
	};
	context.build_stats_map = [&](vector<DuckLakeGlobalStatsInfo> &stats) {
		auto &schema = ducklake_catalog.GetSchemaForSnapshot(*this, GetSnapshot());
		return DuckLakeCatalog::ConstructStatsMap(stats, schema);
	};
	context.invalidate_schema_cache = [&](idx_t schema_version) {
		ducklake_catalog.InvalidateSchemaCache(schema_version);
	};
	context.set_catalog_version = [&](idx_t schema_version) {
		catalog_version = schema_version;
	};
	context.set_committed_snapshot_id = [&](idx_t snapshot_id) {
		ducklake_catalog.SetCommittedSnapshotId(snapshot_id);
	};
	context.commit_info = state->commit_info;
	if (ducklake_catalog.UsesPostgresReadCommitted()) {
		// The commit uses one current option snapshot even after DuckDB clears the active query ID.
		lock_guard<mutex> guard(config_lock);
		postgres_config_options.reset();
	}
	require_complete_maintenance_metadata();
	read_commit_message_requirement();
#ifdef DUCKLAKE_VANE_DISTRIBUTED
	state->Commit(transaction_snapshot, transaction_changes, effective_retry_config, context);
#else
	state->Commit(transaction_snapshot, transaction_changes, retry_config, context);
#endif
}

DataFileFormat DuckLakeTransaction::GetDataFileFormat(TableIndex table_id) {
	if (!table_id.IsValid() || table_id.IsTransactionLocal()) {
		return DataFileFormat::PARQUET;
	}
	lock_guard<mutex> guard(config_lock);
	const auto query_id = active_query.load();
	if (ducklake_catalog.UsesPostgresReadCommitted() && query_id != postgres_format_query_id) {
		data_file_formats.clear();
		postgres_format_query_id = query_id;
	}
	auto cached = data_file_formats.find(table_id);
	if (cached != data_file_formats.end()) {
		return cached->second;
	}
	auto result =
	    Query(StringUtil::Format("SELECT value FROM {METADATA_CATALOG}.ducklake_metadata "
	                             "WHERE key = 'experimental_data_file_format' AND scope = 'table' AND scope_id = %d",
	                             table_id.index));
	if (result->HasError()) {
		result->GetErrorObject().Throw("Failed to read DuckLake data file format: ");
	}
	auto chunk = result->Fetch();
	auto format = chunk && chunk->size() ? DataFileFormatFromString(chunk->GetValue(0, 0).GetValue<string>())
	                                     : DataFileFormat::PARQUET;
	data_file_formats.emplace(table_id, format);
	return format;
}

void DuckLakeTransaction::LoadPostgresConfigOptions(const vector<SchemaIndex> &schemas, const vector<TableIndex> &tables) {
	const auto query_id = active_query.load();
	if (ducklake_catalog.UsesPostgresReadCommitted() && query_id != postgres_config_query_id) {
		postgres_config_options.reset();
	}
	vector<SchemaIndex> missing_schemas;
	vector<TableIndex> missing_tables;
	for (auto schema : schemas) {
		if (schema.IsValid() && !schema.IsTransactionLocal() &&
		    (!postgres_config_options || !postgres_config_options->schemas.count(schema))) {
			missing_schemas.push_back(schema);
		}
	}
	for (auto table : tables) {
		if (table.IsValid() && !table.IsTransactionLocal() &&
		    (!postgres_config_options || !postgres_config_options->tables.count(table))) {
			missing_tables.push_back(table);
		}
	}
	if (!postgres_config_options || !missing_schemas.empty() || !missing_tables.empty()) {
		auto loaded = metadata_manager->ReadConfigOptions(missing_schemas, missing_tables);
		if (!postgres_config_options) {
			postgres_config_options = make_uniq<DuckLakeConfigOptions>(std::move(loaded));
		} else {
			auto &current = *postgres_config_options;
			if (current.generation != loaded.generation || current.global != loaded.global) {
				throw TransactionException("PostgreSQL DuckLake configuration changed during this statement; retry it");
			}
			for (auto &entry : loaded.schemas) {
				auto existing = current.schemas.find(entry.first);
				if (existing != current.schemas.end() && existing->second != entry.second) {
					throw TransactionException("PostgreSQL DuckLake schema configuration changed during this statement");
				}
				current.schemas.emplace(entry.first, std::move(entry.second));
			}
			for (auto &entry : loaded.tables) {
				auto existing = current.tables.find(entry.first);
				if (existing != current.tables.end() && existing->second != entry.second) {
					throw TransactionException("PostgreSQL DuckLake table configuration changed during this statement");
				}
				current.tables.emplace(entry.first, std::move(entry.second));
			}
		}
		postgres_config_query_id = query_id;
	}
}

void DuckLakeTransaction::PrefetchPostgresConfigOptions(const vector<SchemaIndex> &schemas, const vector<TableIndex> &tables) {
	if (!ducklake_catalog.HasPostgresMetadata()) {
		return;
	}
	lock_guard<mutex> guard(config_lock);
	LoadPostgresConfigOptions(schemas, tables);
}

bool DuckLakeTransaction::TryGetPostgresConfigOption(const string &option, string &result, SchemaIndex schema_id,
                                                       TableIndex table_id, bool scoped_only) {
	lock_guard<mutex> guard(config_lock);
	LoadPostgresConfigOptions({schema_id}, {table_id});
	const auto &settings = *postgres_config_options;
	auto table = settings.tables.find(table_id);
	auto schema = settings.schemas.find(schema_id);
	for (auto values : {table == settings.tables.end() ? nullptr : &table->second,
	                    schema == settings.schemas.end() ? nullptr : &schema->second,
	                    scoped_only ? nullptr : &settings.global}) {
		if (!values) {
			continue;
		}
		auto value = values->find(option);
		if (value != values->end()) {
			result = value->second;
			return true;
		}
	}
	return false;
}

void DuckLakeTransaction::SetConfigOption(const DuckLakeConfigOption &option) {
	if (option.option.key == "experimental_data_file_format") {
		if (!option.table_id.IsValid() || option.table_id.IsTransactionLocal() || option.schema_id.IsValid()) {
			throw InvalidInputException("experimental_data_file_format requires a committed table scope");
		}
		auto entry = ducklake_catalog.GetEntryById(*this, GetSnapshot(), option.table_id);
		if (!entry || IsDeleted(*entry)) {
			throw CatalogException("DuckLake format option table no longer exists");
		}
		auto &table = entry->Cast<DuckLakeTableEntry>();
		auto format = DataFileFormatFromString(option.option.value);
		auto current_format = GetDataFileFormat(option.table_id);
		if (format == DataFileFormat::VORTEX) {
			DuckLakeVortex::ValidateTable(table);
		} else if (current_format == DataFileFormat::VORTEX) {
			throw NotImplementedException("Experimental Vortex tables cannot change their data file format");
		}
		if (current_format == format) {
			// In particular, the default Parquet setting needs no metadata row.
			return;
		}
		metadata_manager->SetConfigOption(option);
		lock_guard<mutex> guard(config_lock);
		data_file_formats[option.table_id] = format;
		pending_data_file_formats[option.table_id] = format;
		return;
	}
	// write the config option to the metadata
	metadata_manager->SetConfigOption(option);
	if (ducklake_catalog.HasPostgresMetadata()) {
		lock_guard<mutex> guard(config_lock);
		postgres_config_options.reset();
	} else {
		ducklake_catalog.SetConfigOption(option);
	}
}

DuckLakeSnapshotCommit &DuckLakeTransaction::GetCommitInfo() {
	return state->commit_info;
}

void DuckLakeTransaction::SetCommitMessage(const DuckLakeSnapshotCommit &option) {
	state->commit_info = option;
}

void DuckLakeTransaction::DeleteSnapshots(const vector<DuckLakeSnapshotInfo> &snapshots) {
	auto &metadata_manager = GetMetadataManager();
	metadata_manager.DeleteSnapshots(snapshots);
}

void DuckLakeTransaction::DeleteInlinedData(const DuckLakeInlinedTableInfo &inlined_table) {
	auto &metadata_manager = GetMetadataManager();
	metadata_manager.DeleteInlinedData(inlined_table);
}

bool DuckLakeTransaction::HasStagedInlineFlush(const string &table_name) const {
	for (auto &flush : state->flushed_inlined_tables) {
		if (flush.inlined_table.table_name == table_name) {
			return true;
		}
	}
	return false;
}

void DuckLakeTransaction::StageInlinedDataFlush(DuckLakeInlinedTableInfo inlined_table, idx_t flush_snapshot_id) {
	if (HasStagedInlineFlush(inlined_table.table_name)) {
		throw TransactionException("DuckLake inline layout already has a staged flush");
	}
	state->flushed_inlined_tables.push_back({std::move(inlined_table), flush_snapshot_id});
}

unique_ptr<QueryResult> DuckLakeTransaction::ExecuteRaw(string query) {
	auto &connection = GetConnection();
	auto start = std::chrono::steady_clock::now();
	auto result = connection.Query(query);
	auto end = std::chrono::steady_clock::now();
	auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(end - start).count();

	DUCKDB_LOG(db, DuckLakeMetadataLogType, ducklake_catalog.GetName(), query, elapsed_ms);

	auto &cb = ducklake_catalog.GetQueryCallback();
	if (cb) {
		cb(query, end - start);
	}
	return result;
}

void DuckLakeTransaction::RequireWritable(const char *operation) const {
	auto owner = context.lock();
	const bool owner_read_only =
	    owner && owner->transaction.HasActiveTransaction() && owner->ActiveTransaction().IsReadOnly();
	if (ducklake_catalog.GetAttached().IsReadOnly() || owner_read_only) {
		throw TransactionException("Cannot %s through a read-only attachment or transaction", operation);
	}
}

namespace {
struct PostgresInlineSnapshotState final : ClientContextState {
	static constexpr const char *KEY = "ducklake_postgres_inline_snapshot";
	mutex lock;
	transaction_t transaction_id = MAXIMUM_QUERY_ID;
	bool shared = false;
	bool exclusive = false;
};
struct PostgresMaintenanceState final : ClientContextState {
	static constexpr const char *KEY = "ducklake_postgres_maintenance";
	std::recursive_mutex lock;
	mutex schema_lock;
	idx_t depth = 0;
	unordered_map<string, shared_ptr<DuckLakeSchemaCacheEntry>> schemas;
	map<MappingIndex, shared_ptr<DuckLakeNameMap>> mappings;
};
struct PostgresCompactionMappingsState final : ClientContextState {
	static constexpr const char *KEY = "ducklake_postgres_compaction_mappings";
	mutex lock;
	transaction_t query_id = MAXIMUM_QUERY_ID;
	map<MappingIndex, shared_ptr<DuckLakeNameMap>> mappings;
};
#ifdef DUCKLAKE_ENABLE_VORTEX
struct PostgresCaptureVerifiedState final : ClientContextState {
	static constexpr const char *KEY = "ducklake_postgres_capture_verified";
	mutex lock;
	string access_signature;

	// Verification covers only the current capture in the current PostgreSQL transaction.
	// The connection can be reused by a commit retry, but verification cannot survive it.
	void Reset() {
		lock_guard<mutex> guard(lock);
		access_signature.clear();
	}
	void TransactionBegin(MetaTransaction &, ClientContext &) override {
		Reset();
	}
	void TransactionCommit(MetaTransaction &, ClientContext &) override {
		Reset();
	}
	void TransactionRollback(MetaTransaction &, ClientContext &) override {
		Reset();
	}
};
#endif
} // namespace

void DuckLakeTransaction::AcquirePostgresInlineSnapshot(bool write) {
	if (!ducklake_catalog.HasPostgresMetadata() || (!write && !ducklake_catalog.UsesPostgresReadCommitted())) {
		return;
	}
	auto &metadata = *GetConnection().context;
	auto state = metadata.registered_state->GetOrCreate<PostgresInlineSnapshotState>(PostgresInlineSnapshotState::KEY);
	lock_guard<mutex> guard(state->lock);
	// A commit retry or a refreshed metadata snapshot starts another PostgreSQL
	// transaction. Transaction-scoped leases cannot be reused across that boundary.
	auto transaction_id = metadata.ActiveTransaction().global_transaction_id;
	if (state->transaction_id != transaction_id) {
		state->transaction_id = transaction_id;
		state->shared = false;
		state->exclusive = false;
	}
	if (state->exclusive || (!write && state->shared)) {
		return;
	}
	// PostgreSQL advisory locks are scoped to its database; the registry's
	// physical OID identifies this DuckLake regardless of its attachment alias.
	auto registry = DuckLakeUtil::SQLIdentifierToString(ducklake_catalog.MetadataSchemaName()) +
	                ".ducklake_inlined_data_tables";
	auto key = StringUtil::Format("((1145850188::bigint << 32) + (%s::pg_catalog.regclass::oid)::bigint)",
	                              DuckLakeUtil::PostgresStringLiteral(registry));
	auto sql = StringUtil::Format("SELECT pg_catalog.%s(%s) AS acquired",
	                              write ? "pg_try_advisory_xact_lock" : "pg_try_advisory_xact_lock_shared", key);
	auto result = ExecuteRaw(StringUtil::Format("SELECT * FROM postgres_query(%s, %s)",
	                                            DuckLakeUtil::SQLLiteralToString(ducklake_catalog.MetadataDatabaseName()),
	                                            DuckLakeUtil::SQLLiteralToString(sql)));
	if (result->HasError()) {
		result->GetErrorObject().Throw("Failed to protect DuckLake inline snapshot: ");
	}
	auto chunk = result->Fetch();
	if (!chunk || chunk->size() != 1 || chunk->GetValue(0, 0).IsNull()) {
		throw InternalException("Invalid PostgreSQL DuckLake inline snapshot lease result");
	}
	if (!chunk->GetValue(0, 0).GetValue<bool>()) {
		// Incompatible leases can also belong to two aliases in the same DuckDB
		// transaction. Return a retryable transaction conflict instead of hanging.
		throw TransactionException("DuckLake inline representation is in use by another PostgreSQL transaction; retry");
	}
	state->shared = true;
	state->exclusive |= write;
}

DuckLakeTransaction::PostgresMaintenanceScope::PostgresMaintenanceScope(
    DuckLakeTransaction &transaction, std::unique_lock<std::recursive_mutex> lock)
    : transaction(transaction), lock(std::move(lock)) {
	auto state = transaction.connection->context->registered_state->Get<PostgresMaintenanceState>(
	    PostgresMaintenanceState::KEY);
	lock_guard<mutex> guard(state->schema_lock);
	state->depth++;
}

DuckLakeTransaction::PostgresMaintenanceScope::~PostgresMaintenanceScope() {
	if (!restore.empty()) {
		try {
			transaction.ExecuteRaw(std::move(restore));
		} catch (...) {
			// An interrupted or aborted metadata transaction will restore its settings on rollback.
		}
	}
	auto state = transaction.connection->context->registered_state->Get<PostgresMaintenanceState>(
	    PostgresMaintenanceState::KEY);
	lock_guard<mutex> guard(state->schema_lock);
	D_ASSERT(state->depth > 0);
	if (--state->depth == 0) {
		state->schemas.clear();
		state->mappings.clear();
	}
}

shared_ptr<ClientContext> DuckLakeTransaction::ExistingMetadataContext() const {
	lock_guard<mutex> guard(connection_lock);
	return connection ? connection->context : nullptr;
}

#ifdef DUCKLAKE_ENABLE_VORTEX
void DuckLakeTransaction::MarkPostgresCaptureVerified(string access_signature) {
	if (access_signature.empty()) {
		throw InternalException("Missing PostgreSQL capture access signature");
	}
	auto state = GetConnection().context->registered_state->GetOrCreate<PostgresCaptureVerifiedState>(
	    PostgresCaptureVerifiedState::KEY);
	lock_guard<mutex> guard(state->lock);
	state->access_signature = std::move(access_signature);
}

void DuckLakeTransaction::ClearPostgresCaptureVerification() {
	auto metadata = ExistingMetadataContext();
	if (metadata) {
		auto state = metadata->registered_state->Get<PostgresCaptureVerifiedState>(PostgresCaptureVerifiedState::KEY);
		if (state) {
			state->Reset();
		}
	}
}

string DuckLakeTransaction::GetPostgresCaptureAccessSignature() const {
	if (!ducklake_catalog.HasPostgresMetadata()) {
		return {};
	}
	auto metadata = ExistingMetadataContext();
	if (!metadata) {
		return {};
	}
	auto state = metadata->registered_state->Get<PostgresCaptureVerifiedState>(PostgresCaptureVerifiedState::KEY);
	if (!state) {
		return {};
	}
	lock_guard<mutex> guard(state->lock);
	return state->access_signature;
}
#endif

bool DuckLakeTransaction::IsPostgresMaintenanceActive() const {
	if (!ducklake_catalog.HasPostgresMetadata()) {
		return false;
	}
	auto metadata = ExistingMetadataContext();
	if (!metadata) {
		return false;
	}
	auto state = metadata->registered_state->Get<PostgresMaintenanceState>(PostgresMaintenanceState::KEY);
	if (!state) {
		return false;
	}
	lock_guard<mutex> guard(state->schema_lock);
	return state->depth != 0;
}

shared_ptr<DuckLakeSchemaCacheEntry> DuckLakeTransaction::GetPostgresMaintenanceSchema(
    const string &key, const std::function<shared_ptr<DuckLakeSchemaCacheEntry>()> &load) {
	if (!ducklake_catalog.HasPostgresMetadata()) {
		return nullptr;
	}
	auto metadata = ExistingMetadataContext();
	if (!metadata) {
		return nullptr;
	}
	auto state = metadata->registered_state->Get<PostgresMaintenanceState>(PostgresMaintenanceState::KEY);
	if (!state) {
		return nullptr;
	}
	{
		lock_guard<mutex> guard(state->schema_lock);
		if (!state->depth) {
			return nullptr;
		}
		auto entry = state->schemas.find(key);
		if (entry != state->schemas.end()) {
			return entry->second;
		}
	}
	// The metadata query is made with row_security=off. If a policy would filter it, PostgreSQL
	// rejects the operation instead of allowing a cached, potentially incomplete inventory.
	auto entry = load();
	lock_guard<mutex> guard(state->schema_lock);
	if (state->depth) {
		return state->schemas.emplace(key, std::move(entry)).first->second;
	}
	return entry;
}

shared_ptr<DuckLakeSchemaCacheEntry> DuckLakeTransaction::PinValidatedAlterSchema(
    idx_t schema_version, shared_ptr<DuckLakeSchemaCacheEntry> entry) {
	D_ASSERT(entry);
	return state->validated_ddl_schemas.emplace(schema_version, std::move(entry)).first->second;
}

shared_ptr<DuckLakeNameMap> DuckLakeTransaction::GetPostgresMaintenanceMapping(MappingIndex mapping_id,
                                                                              TableIndex table_id) {
	if (!IsPostgresMaintenanceActive()) {
		throw InternalException("DuckLake mapping validation requires a complete PostgreSQL metadata scope");
	}
	auto &metadata = *GetConnection().context;
	auto scope = metadata.registered_state->Get<PostgresMaintenanceState>(PostgresMaintenanceState::KEY);
	{
		lock_guard<mutex> guard(scope->schema_lock);
		auto found = scope->mappings.find(mapping_id);
		if (found != scope->mappings.end()) {
			if (found->second->table_id != table_id) {
				throw InvalidInputException("DuckLake column mapping does not belong to its table");
			}
			return found->second;
		}
	}
	// Never consult the ordinary catalog cache while proving a complete row
	// inventory. A prior policy-visible scan may have cached only some fields.
	auto loaded = ducklake_catalog.ReadNameMapForMaintenance(*this, mapping_id);
	if (loaded->table_id != table_id) {
		throw InvalidInputException("DuckLake column mapping does not belong to its table");
	}
	auto mapping = make_shared_ptr<DuckLakeNameMap>(std::move(*loaded));
	lock_guard<mutex> guard(scope->schema_lock);
	if (!scope->depth) {
		throw InternalException("DuckLake mapping validation scope ended before the read completed");
	}
	return scope->mappings.emplace(mapping_id, std::move(mapping)).first->second;
}

unique_ptr<DuckLakeTransaction::PostgresMaintenanceScope>
DuckLakeTransaction::PreparePostgresMaintenance(const char *operation, bool dry_run) {
	if (!ducklake_catalog.HasPostgresMetadata()) {
		return nullptr;
	}
	if (!dry_run) {
		RequireWritable(operation);
	}
	auto &metadata = *GetConnection().context;
	auto state = metadata.registered_state->GetOrCreate<PostgresMaintenanceState>(PostgresMaintenanceState::KEY);
	auto scope = make_uniq<PostgresMaintenanceScope>(*this, std::unique_lock<std::recursive_mutex>(state->lock));
	auto alias = DuckLakeUtil::SQLLiteralToString(ducklake_catalog.MetadataDatabaseName());
	auto settings = DuckLakeUtil::SQLLiteralToString("SELECT pg_catalog.current_setting('transaction_read_only')::boolean "
	                                                  "AS read_only, pg_catalog.current_setting('row_security') AS row_security");
	auto result = ExecuteRaw(StringUtil::Format("SELECT * FROM postgres_query(%s, %s)", alias, settings));
	if (result->HasError()) {
		result->GetErrorObject().Throw("Failed to check PostgreSQL DuckLake maintenance access: ");
	}
	auto access = result->Fetch();
	if (!access || access->size() != 1) {
		throw InternalException("Invalid PostgreSQL DuckLake maintenance access result");
	}
	if (!dry_run && access->GetValue(0, 0).GetValue<bool>()) {
		throw TransactionException("Cannot %s through a read-only PostgreSQL transaction", operation);
	}
	if (access->GetValue(1, 0).GetValue<string>() == "off") {
		return scope;
	}
	scope->restore = StringUtil::Format("CALL postgres_execute(%s, 'SET LOCAL row_security = on')", alias);
	// PostgreSQL raises if an inventory SELECT would hide rows through a row security policy.
	auto guard = ExecuteRaw(StringUtil::Format("CALL postgres_execute(%s, 'SET LOCAL row_security = off')", alias));
	if (guard->HasError()) {
		guard->GetErrorObject().Throw("Failed to require complete PostgreSQL DuckLake metadata: ");
	}
	return scope;
}

unique_ptr<QueryResult> DuckLakeTransaction::Query(string query) {
	return metadata_manager->Query(query);
}

unique_ptr<QueryResult> DuckLakeTransaction::Query(DuckLakeSnapshot snapshot, string query) {
	return metadata_manager->Query(snapshot, query);
}

string DuckLakeTransaction::GetDefaultSchemaName() {
	auto &metadata_context = *connection->context;
	auto &db_manager = DatabaseManager::Get(metadata_context);
	auto metadb = db_manager.GetDatabase(metadata_context, ducklake_catalog.MetadataDatabaseName());
	return metadb->GetCatalog().GetDefaultSchema();
}

#ifdef DUCKLAKE_ENABLE_VORTEX
DuckLakeSnapshot DuckLakeTransaction::RefreshVortexRewriteSnapshot() {
	auto rewrite = DuckLakeVortexRewriteState::Get(*context.lock());
	if (!rewrite) {
		throw InternalException("Only a prepared Vortex rewrite can refresh its commit snapshot");
	}
	// Write admission holds exclusive publication through this transaction's commit.
	auto &metadata = GetConnection();
	metadata.Rollback();
	metadata.BeginTransaction();
	DuckLakeVortexIndex::CheckCatalogIdentity(*this, rewrite->identity);
	metadata_manager->ClearCache();
	lock_guard<mutex> guard(snapshot_lock);
	auto fresh = metadata_manager->GetSnapshot();
	if (!snapshot || snapshot->snapshot_id > fresh->snapshot_id) {
		throw TransactionException("Vortex rewrite snapshot changed before commit");
	}
	snapshot = std::move(fresh);
	catalog_version = snapshot->schema_version;
	return *snapshot;
}
#endif

DuckLakeSnapshot DuckLakeTransaction::GetSnapshot() {
	auto catalog_snapshot = ducklake_catalog.CatalogSnapshot();
	if (catalog_snapshot) {
		// the catalog was opened at a specific snapshot - load that snapshot
		return GetSnapshot(catalog_snapshot);
	}
	lock_guard<mutex> guard(snapshot_lock);
	if (!snapshot) {
		// no snapshot loaded yet for this transaction - load it
		snapshot = metadata_manager->GetSnapshot();
	}
	return *snapshot;
}

DuckLakeSnapshot DuckLakeTransaction::GetSnapshot(optional_ptr<BoundAtClause> at_clause, SnapshotBound bound) {
	if (!at_clause) {
		// no AT-clause - get the latest snapshot
		return GetSnapshot();
	}
	// construct a struct value from the AT clause in the form of {"unit": value} (e.g. {"version": 2}
	// this is used as a caching key for the snapshot
	child_list_t<Value> values;
	values.push_back(make_pair(at_clause->Unit(), at_clause->GetValue()));
	auto snapshot_value = Value::STRUCT(std::move(values));

	lock_guard<mutex> guard(snapshot_lock);
	auto entry = snapshot_cache.find(snapshot_value);
	if (entry != snapshot_cache.end()) {
		// we already found this snapshot - return it
		return entry->second;
	}
	// find the snapshot and cache it
	auto result_snapshot = *metadata_manager->GetSnapshot(*at_clause, bound);
	snapshot_cache.insert(make_pair(std::move(snapshot_value), result_snapshot));
	return result_snapshot;
}

idx_t DuckLakeTransaction::GetLocalCatalogId() {
	return local_catalog_id++;
}

bool DuckLakeTransaction::HasTransactionLocalInserts(TableIndex table_id) const {
	return state->local_changes.HasTransactionLocalInserts(table_id);
}

bool DuckLakeTransaction::HasTransactionInlinedData(TableIndex table_id) const {
	return state->local_changes.HasTransactionInlinedData(table_id);
}

vector<DuckLakeDataFile> DuckLakeTransaction::GetTransactionLocalFiles(TableIndex table_id) const {
	return state->local_changes.GetTransactionLocalFiles(table_id);
}

shared_ptr<DuckLakeInlinedData> DuckLakeTransaction::GetTransactionLocalInlinedData(TableIndex table_id) const {
	auto context_ref = context.lock();
	return state->local_changes.GetTransactionLocalInlinedData(*context_ref, table_id);
}

void DuckLakeTransaction::DropTransactionLocalFile(TableIndex table_id, const string &path) {
	auto context_ref = context.lock();
	state->local_changes.DropTransactionLocalFile(*context_ref, table_id, path);
#ifdef DUCKLAKE_ENABLE_VORTEX
	state->local_file_deletes.insert(table_id);
#endif
}

void DuckLakeTransaction::AppendFiles(TableIndex table_id, vector<DuckLakeDataFile> files) {
	if (files.empty()) {
		return;
	}
	state->local_changes.AppendFiles(table_id, std::move(files));
}

#ifdef DUCKLAKE_VANE_DISTRIBUTED
void DuckLakeTransaction::AppendDistributedFiles(TableIndex table_id, vector<DuckLakeDataFile> files,
                                                 const string &data_path, const string &artifact_path) {
	state->local_changes.AppendFiles(table_id, std::move(files));
	state->local_changes.AddDistributedArtifact(table_id, data_path, artifact_path);
}

void DuckLakeTransaction::RegisterDistributedArtifact(TableIndex table_id, const string &data_path,
                                                      const string &artifact_path) {
	state->local_changes.AddDistributedArtifact(table_id, data_path, artifact_path);
}
#endif

void DuckLakeTransaction::AppendInlinedData(TableIndex table_id, unique_ptr<DuckLakeInlinedData> new_data) {
	auto context_ref = context.lock();
	state->local_changes.AppendInlinedData(*context_ref, table_id, std::move(new_data));
}

void DuckLakeTransaction::SetRequiresNewInlinedTable(bool requires_new) {
	requires_new_inlined_table = requires_new;
}

bool DuckLakeTransaction::GetRequiresNewInlinedTable() const {
	return requires_new_inlined_table;
}

void DuckLakeTransaction::AddNewInlinedDeletes(TableIndex table_id, const string &table_name, set<idx_t> new_deletes) {
	if (new_deletes.empty()) {
		return;
	}
	if (HasStagedInlineFlush(table_name)) {
		throw TransactionException("Cannot delete rows of a staged inline flush; commit the flush first");
	}
	state->local_changes.AddNewInlinedDeletes(table_id, table_name, std::move(new_deletes));
}

void DuckLakeTransaction::DeleteFromLocalInlinedData(TableIndex table_id, set<idx_t> new_deletes) {
	auto context_ref = context.lock();
	state->local_changes.DeleteFromLocalInlinedData(*context_ref, table_id, std::move(new_deletes));
}

void DuckLakeTransaction::AddColumnToLocalInlinedData(TableIndex table_id, const LogicalType &new_column_type,
                                                      FieldIndex new_field_index, const Value &default_value) {
	auto context_ref = context.lock();
	state->local_changes.AddColumnToLocalInlinedData(*context_ref, table_id, new_column_type, new_field_index,
	                                                 default_value);
}

void DuckLakeTransaction::RemoveColumnFromLocalInlinedData(TableIndex table_id, LogicalIndex removed_column_index,
                                                           const DuckLakeFieldId &field_id) {
	auto context_ref = context.lock();
	state->local_changes.RemoveColumnFromLocalInlinedData(*context_ref, table_id, removed_column_index, field_id);
}

optional_ptr<DuckLakeInlinedDataDeletes> DuckLakeTransaction::GetInlinedDeletes(TableIndex table_id,
                                                                                const string &table_name) const {
	return state->local_changes.GetInlinedDeletes(table_id, table_name);
}

void DuckLakeTransaction::AddNewInlinedFileDeletes(TableIndex table_id, idx_t file_id, set<idx_t> new_deletes) {
	state->local_changes.AddNewInlinedFileDeletes(table_id, file_id, std::move(new_deletes));
}

void DuckLakeTransaction::AddDeletes(TableIndex table_id, vector<DuckLakeDeleteFile> files) {
	auto context_ref = context.lock();
	state->local_changes.AddDeletes(*context_ref, table_id, std::move(files));
}

void DuckLakeTransaction::AddCompaction(TableIndex table_id, DuckLakeCompactionEntry entry) {
	state->local_changes.AddCompaction(table_id, std::move(entry));
}

bool DuckLakeTransaction::HasLocalDeletes(TableIndex table_id) const {
	return state->local_changes.HasLocalDeletes(table_id);
}

bool DuckLakeTransaction::HasLocalDeleteForFile(TableIndex table_id, const string &path) const {
	return state->local_changes.HasLocalDeleteForFile(table_id, path);
}

bool DuckLakeTransaction::HasAnyLocalChanges(TableIndex table_id) const {
	if (state->local_changes.HasAnyLocalChanges(table_id)) {
		return true;
	}
	return state->tables_deleted_from.find(table_id) != state->tables_deleted_from.end();
}

void DuckLakeTransaction::GetLocalDeleteForFile(TableIndex table_id, const string &path,
                                                DuckLakeFileData &result) const {
	state->local_changes.GetLocalDeleteForFile(table_id, path, result);
}

bool DuckLakeTransaction::HasLocalInlinedFileDeletes(TableIndex table_id) const {
	return state->local_changes.HasLocalInlinedFileDeletes(table_id);
}

void DuckLakeTransaction::GetLocalInlinedFileDeletesForFile(TableIndex table_id, idx_t file_id,
                                                            set<idx_t> &result) const {
	state->local_changes.GetLocalInlinedFileDeletesForFile(table_id, file_id, result);
}

void DuckLakeTransaction::TransactionLocalDelete(TableIndex table_id, const string &data_file_path,
                                                 DuckLakeDeleteFile delete_file) {
	auto context_ref = context.lock();
	state->local_changes.TransactionLocalDelete(*context_ref, table_id, data_file_path, std::move(delete_file));
#ifdef DUCKLAKE_ENABLE_VORTEX
	state->local_file_deletes.insert(table_id);
#endif
}

DuckLakeTransaction &DuckLakeTransaction::Get(ClientContext &context, Catalog &catalog) {
	return Transaction::Get(context, catalog).Cast<DuckLakeTransaction>();
}

void DuckLakeTransaction::CreateEntry(unique_ptr<CatalogEntry> entry) {
	catalog_version = ducklake_catalog.GetNewUncommittedCatalogVersion();
	auto &set = GetOrCreateTransactionLocalEntries(*entry);
	set.CreateEntry(std::move(entry));
}

void DuckLakeTransaction::DropSchema(DuckLakeSchemaEntry &schema) {
	auto &new_schemas = state->new_schemas;
	auto schema_id = schema.GetSchemaId();
	if (schema_id.IsTransactionLocal()) {
		// schema is transaction-local - drop it from the transaction local changes
		if (!new_schemas) {
			throw InternalException("Dropping a transaction local table that does not exist?");
		}
		new_schemas->DropEntry(schema.name);
		if (new_schemas->GetEntries().empty()) {
			// we have dropped all schemas created in this transaction - clear it
			new_schemas.reset();
		}
	} else {
		state->dropped_schemas.insert(make_pair(schema.GetSchemaId(), reference<DuckLakeSchemaEntry>(schema)));
	}
}

void DuckLakeTransaction::DropTable(DuckLakeTableEntry &table) {
	if (state->local_changes.HasFlushedDataFile(table.GetTableId())) {
		throw TransactionException("Cannot drop a table with a staged inline flush; commit the flush first");
	}
	catalog_version = ducklake_catalog.GetNewUncommittedCatalogVersion();
	auto &new_tables = state->new_tables;
	auto table_id = table.GetTableId();
	if (table.IsTransactionLocal()) {
		auto schema_entry = new_tables.find(table.ParentSchema().name);
		if (schema_entry == new_tables.end()) {
			throw InternalException("Dropping a transaction local table %s that does not exist", table.name);
		}
		schema_entry->second->DropEntry(table.name);
		// if we have written any files for this table - clean them up
		auto context_ref = context.lock();
		state->local_changes.CleanupFiles(*context_ref, table_id);
		if (schema_entry->second->GetEntries().empty()) {
			new_tables.erase(schema_entry);
		}
	}

	// The table exists before the transaction, drop the table anyway.
	if (!table_id.IsTransactionLocal()) {
		state->renamed_tables.erase(table_id);
		state->dropped_tables.insert(table_id);
	}
}

void DuckLakeTransaction::DropView(DuckLakeViewEntry &view) {
	auto &new_tables = state->new_tables;
	auto view_id = view.GetViewId();
	if (view.IsTransactionLocal()) {
		auto schema_entry = new_tables.find(view.ParentSchema().name);
		if (schema_entry == new_tables.end()) {
			throw InternalException("Dropping a transaction local view that does not exist?");
		}
		schema_entry->second->DropEntry(view.name);
		if (schema_entry->second->GetEntries().empty()) {
			new_tables.erase(schema_entry);
		}
	}

	// The view exists before the transaction, drop the view anyway.
	if (!view_id.IsTransactionLocal()) {
		state->renamed_views.erase(view_id);
		state->dropped_views.insert(view_id);
	}
}

void DuckLakeTransaction::DropScalarMacro(DuckLakeScalarMacroEntry &macro) {
	state->dropped_scalar_macros.insert(macro.GetIndex());
}

void DuckLakeTransaction::DropTableMacro(DuckLakeTableMacroEntry &macro) {
	state->dropped_table_macros.insert(macro.GetIndex());
}

void DuckLakeTransaction::DropFile(TableIndex table_id, DataFileIndex data_file_id, string path) {
	bool logical_delete = true;
#ifdef DUCKLAKE_ENABLE_VORTEX
	auto rewrite = DuckLakeVortexRewriteState::Get(*context.lock());
	logical_delete = !rewrite || (!rewrite->retire && !rewrite->prune);
#endif
	if (logical_delete) {
		state->tables_deleted_from.insert(table_id);
	}
	state->dropped_files.emplace(std::move(path), data_file_id);
}

bool DuckLakeTransaction::HasDroppedFiles() const {
	return !state->dropped_files.empty();
}

const unordered_map<string, DataFileIndex> &DuckLakeTransaction::GetDroppedFiles() const {
	return state->dropped_files;
}

const set<TableIndex> &DuckLakeTransaction::GetTablesDeletedFrom() const {
	return state->tables_deleted_from;
}

const vector<FlushedInlinedTableInfo> &DuckLakeTransaction::GetFlushedInlinedTables() const {
	return state->flushed_inlined_tables;
}

bool DuckLakeTransaction::FileIsDropped(const string &path) const {
	return state->dropped_files.find(path) != state->dropped_files.end();
}

void DuckLakeTransaction::DropEntry(CatalogEntry &entry) {
	catalog_version = ducklake_catalog.GetNewUncommittedCatalogVersion();
	switch (entry.type) {
	case CatalogType::TABLE_ENTRY:
		DropTable(entry.Cast<DuckLakeTableEntry>());
		break;
	case CatalogType::VIEW_ENTRY:
		DropView(entry.Cast<DuckLakeViewEntry>());
		break;
	case CatalogType::MACRO_ENTRY:
	case CatalogType::TABLE_MACRO_ENTRY: {
		auto local_entry = GetTransactionLocalEntry(entry.type, entry.ParentSchema().name, entry.name);
		if (local_entry) {
			auto &macro_map = GetNewMacroMap(entry.type);
			auto schema_entry = macro_map.find(entry.ParentSchema().name);
			if (schema_entry == macro_map.end()) {
				throw InternalException("Dropping a transaction local macro %s that does not exist.", entry.name);
			}
			schema_entry->second->DropEntry(entry.name);
			if (schema_entry->second->GetEntries().empty()) {
				macro_map.erase(schema_entry);
			}
		} else if (entry.type == CatalogType::MACRO_ENTRY) {
			DropScalarMacro(entry.Cast<DuckLakeScalarMacroEntry>());
		} else {
			DropTableMacro(entry.Cast<DuckLakeTableMacroEntry>());
		}
		break;
	}
	case CatalogType::SCHEMA_ENTRY:
		DropSchema(entry.Cast<DuckLakeSchemaEntry>());
		break;
	default:
		throw InternalException("Unsupported type for drop");
	}
}

bool DuckLakeTransaction::IsDeleted(CatalogEntry &entry) {
	auto &s = *state;
	switch (entry.type) {
	case CatalogType::TABLE_ENTRY: {
		auto &table_entry = entry.Cast<DuckLakeTableEntry>();
		return s.dropped_tables.find(table_entry.GetTableId()) != s.dropped_tables.end();
	}
	case CatalogType::VIEW_ENTRY: {
		auto &view_entry = entry.Cast<DuckLakeViewEntry>();
		return s.dropped_views.find(view_entry.GetViewId()) != s.dropped_views.end();
	}
	case CatalogType::MACRO_ENTRY: {
		auto &macro_entry = entry.Cast<DuckLakeScalarMacroEntry>();
		return s.dropped_scalar_macros.find(macro_entry.GetIndex()) != s.dropped_scalar_macros.end();
	}
	case CatalogType::TABLE_MACRO_ENTRY: {
		auto &macro_entry = entry.Cast<DuckLakeTableMacroEntry>();
		return s.dropped_table_macros.find(macro_entry.GetIndex()) != s.dropped_table_macros.end();
	}
	case CatalogType::SCHEMA_ENTRY: {
		auto &schema_entry = entry.Cast<DuckLakeSchemaEntry>();
		return s.dropped_schemas.find(schema_entry.GetSchemaId()) != s.dropped_schemas.end();
	}
	default:
		throw InternalException("Catalog type not supported for IsDeleted");
	}
}

bool DuckLakeTransaction::IsRenamed(CatalogEntry &entry) {
	auto &s = *state;
	switch (entry.type) {
	case CatalogType::TABLE_ENTRY: {
		auto &table_entry = entry.Cast<DuckLakeTableEntry>();
		return s.renamed_tables.find(table_entry.GetTableId()) != s.renamed_tables.end();
	}
	case CatalogType::VIEW_ENTRY: {
		auto &view_entry = entry.Cast<DuckLakeViewEntry>();
		return s.renamed_views.find(view_entry.GetViewId()) != s.renamed_views.end();
	}
	case CatalogType::MACRO_ENTRY:
	case CatalogType::SCHEMA_ENTRY:
	case CatalogType::TABLE_MACRO_ENTRY: {
		return false;
	}
	default:
		throw InternalException("Catalog type not supported for IsRenamed");
	}
}

void DuckLakeTransaction::AlterEntry(CatalogEntry &entry, unique_ptr<CatalogEntry> new_entry) {
	catalog_version = ducklake_catalog.GetNewUncommittedCatalogVersion();
	if (!new_entry) {
		return;
	}
	switch (entry.type) {
	case CatalogType::TABLE_ENTRY:
		AlterEntryInternal(entry.Cast<DuckLakeTableEntry>(), std::move(new_entry));
		break;
	case CatalogType::VIEW_ENTRY:
		AlterEntryInternal(entry.Cast<DuckLakeViewEntry>(), std::move(new_entry));
		break;
	default:
		throw NotImplementedException("Unsupported catalog type for AlterEntry");
	}
}

static void HandleRenameOldEntry(DuckLakeCatalogSet &entries, const string &old_name, const string &new_name,
                                 TableIndex id, bool entry_is_transaction_local, set<TableIndex> &renamed_set,
                                 const set<TableIndex> &dropped_set) {
	if (entry_is_transaction_local && !StringUtil::CIEquals(old_name, new_name)) {
		// A rename changes the catalog key, not the identity or history of
		// earlier overlays. Preserve their entire transaction-owned chain.
		auto dropped = entries.DropEntry(old_name);
		auto new_entry_ptr = entries.GetEntry(new_name);
		D_ASSERT(new_entry_ptr && dropped && !new_entry_ptr->HasChild());
		new_entry_ptr->SetChild(std::move(dropped));
	}
	// A case-only rename already links the previous overlay in CreateEntry.
	if (!id.IsTransactionLocal()) {
		// Invariant: an id cannot be both renamed and dropped in the same transaction.
		D_ASSERT(dropped_set.find(id) == dropped_set.end());
		renamed_set.insert(id);
	}
}

void DuckLakeTransaction::AlterEntryInternal(DuckLakeTableEntry &table, unique_ptr<CatalogEntry> new_entry) {
	auto &new_table = new_entry->Cast<DuckLakeTableEntry>();
	auto &entries = GetOrCreateTransactionLocalEntries(table);
	entries.CreateEntry(std::move(new_entry));
	switch (new_table.GetLocalChange().type) {
	case LocalChangeType::RENAMED: {
		HandleRenameOldEntry(entries, table.name, new_table.name, table.GetTableId(), table.IsTransactionLocal(),
		                     state->renamed_tables, state->dropped_tables);
		break;
	}
	case LocalChangeType::ADD_COLUMN:
	case LocalChangeType::SET_PARTITION_KEY:
	case LocalChangeType::SET_COMMENT:
	case LocalChangeType::SET_COLUMN_COMMENT:
	case LocalChangeType::SET_NULL:
	case LocalChangeType::DROP_NULL:
	case LocalChangeType::RENAME_COLUMN:
	case LocalChangeType::REMOVE_COLUMN:
	case LocalChangeType::CHANGE_COLUMN_TYPE:
	case LocalChangeType::SET_DEFAULT:
	case LocalChangeType::SET_SORT_KEY:
		break;
	default:
		throw NotImplementedException("Alter type not supported in DuckLakeTransaction::AlterEntry");
	}
}

void DuckLakeTransaction::AlterEntryInternal(DuckLakeViewEntry &view, unique_ptr<CatalogEntry> new_entry) {
	auto &new_view = new_entry->Cast<DuckLakeViewEntry>();
	auto &entries = GetOrCreateTransactionLocalEntries(view);
	entries.CreateEntry(std::move(new_entry));
	switch (new_view.GetLocalChange().type) {
	case LocalChangeType::RENAMED: {
		HandleRenameOldEntry(entries, view.name, new_view.name, view.GetViewId(), view.IsTransactionLocal(),
		                     state->renamed_views, state->dropped_views);
		break;
	}
	case LocalChangeType::SET_COMMENT:
		break;
	default:
		throw NotImplementedException("Alter type not supported in DuckLakeTransaction::AlterEntry");
	}
}

DuckLakeCatalogSet &DuckLakeTransaction::GetOrCreateTransactionLocalEntries(CatalogEntry &entry) {
	auto &new_schemas = state->new_schemas;
	auto &new_tables = state->new_tables;
	auto catalog_type = entry.type;
	if (catalog_type == CatalogType::SCHEMA_ENTRY) {
		if (!new_schemas) {
			new_schemas = make_uniq<DuckLakeCatalogSet>();
		}
		return *new_schemas;
	}
	auto &schema_name = entry.ParentSchema().name;
	auto local_entry = GetTransactionLocalEntries(catalog_type, schema_name);
	if (local_entry) {
		return *local_entry;
	}
	switch (catalog_type) {
	case CatalogType::TABLE_ENTRY:
	case CatalogType::VIEW_ENTRY: {
		auto new_table_list = make_uniq<DuckLakeCatalogSet>();
		auto &result = *new_table_list;
		new_tables.insert(make_pair(schema_name, std::move(new_table_list)));
		return result;
	}
	case CatalogType::MACRO_ENTRY:
	case CatalogType::TABLE_MACRO_ENTRY: {
		auto &macro_map = GetNewMacroMap(catalog_type);
		auto new_macro_list = make_uniq<DuckLakeCatalogSet>();
		auto &result = *new_macro_list;
		macro_map.insert(make_pair(schema_name, std::move(new_macro_list)));
		return result;
	}
	default:
		throw InternalException("Catalog type not supported for transaction local storage");
	}
}

optional_ptr<DuckLakeCatalogSet> DuckLakeTransaction::GetTransactionLocalSchemas() {
	return state->new_schemas;
}

optional_ptr<CatalogEntry> DuckLakeTransaction::GetTransactionLocalEntry(CatalogType catalog_type,
                                                                         const string &schema_name,
                                                                         const string &entry_name) {
	auto set = GetTransactionLocalEntries(catalog_type, schema_name);
	if (!set) {
		return nullptr;
	}
	return set->GetEntry(entry_name);
}

optional_ptr<DuckLakeCatalogSet> DuckLakeTransaction::GetTransactionLocalEntries(CatalogType catalog_type,
                                                                                 const string &schema_name) {
	auto &new_tables = state->new_tables;
	switch (catalog_type) {
	case CatalogType::TABLE_ENTRY:
	case CatalogType::VIEW_ENTRY: {
		auto entry = new_tables.find(schema_name);
		if (entry == new_tables.end()) {
			return nullptr;
		}
		return entry->second;
	}
	case CatalogType::MACRO_ENTRY:
	case CatalogType::TABLE_MACRO_ENTRY:
	case CatalogType::SCALAR_FUNCTION_ENTRY:
	case CatalogType::TABLE_FUNCTION_ENTRY: {
		auto &macro_map = GetNewMacroMap(catalog_type);
		auto entry = macro_map.find(schema_name);
		if (entry == macro_map.end()) {
			return nullptr;
		}
		return entry->second;
	}
	default:
		return nullptr;
	}
}

optional_ptr<CatalogEntry> DuckLakeTransaction::GetLocalEntryById(SchemaIndex schema_id) {
	if (!state->new_schemas) {
		return nullptr;
	}
	return state->new_schemas->GetEntryById(schema_id);
}

optional_ptr<CatalogEntry> DuckLakeTransaction::GetLocalEntryById(TableIndex table_id) {
	for (auto &schema_entry : state->new_tables) {
		auto entry = schema_entry.second->GetEntryById(table_id);
		if (entry) {
			return entry;
		}
	}
	return nullptr;
}

MappingIndex DuckLakeTransaction::AddNameMap(unique_ptr<DuckLakeNameMap> name_map) {
	// check if we can re-use a previously added name map
	auto map_index = ducklake_catalog.TryGetCompatibleNameMap(*this, *name_map);
	if (map_index.IsValid()) {
		return map_index;
	}
	map_index = new_name_maps.TryGetCompatibleNameMap(*name_map);
	if (map_index.IsValid()) {
		// found a compatible map already - return it
		return map_index;
	}
	// no compatible map found - generate a new index
	MappingIndex new_index(GetLocalCatalogId());
	name_map->id = new_index;
	new_name_maps.Add(std::move(name_map));
	return new_index;
}

void DuckLakeTransaction::PreparePostgresCompactionMapping(MappingIndex mapping_id, TableIndex table_id) {
	auto mapping = GetPostgresMaintenanceMapping(mapping_id, table_id);
	auto state = GetConnection().context->registered_state->GetOrCreate<PostgresCompactionMappingsState>(
	    PostgresCompactionMappingsState::KEY);
	lock_guard<mutex> guard(state->lock);
	auto query_id = active_query.load();
	if (state->query_id != query_id) {
		state->mappings.clear();
		state->query_id = query_id;
	}
	state->mappings[mapping_id] = std::move(mapping);
}

shared_ptr<DuckLakeNameMap> DuckLakeTransaction::GetPreparedPostgresCompactionMapping(MappingIndex mapping_id) const {
	auto metadata = ExistingMetadataContext();
	if (metadata) {
		auto state = metadata->registered_state->Get<PostgresCompactionMappingsState>(PostgresCompactionMappingsState::KEY);
		if (state) {
			lock_guard<mutex> guard(state->lock);
			auto mapping = state->mappings.find(mapping_id);
			if (mapping != state->mappings.end()) {
				return mapping->second;
			}
		}
	}
	throw InternalException("DuckLake compaction mapping %llu was not prepared", mapping_id.index);
}

const DuckLakeNameMap &DuckLakeTransaction::GetMappingById(MappingIndex mapping_id) {
	// search the transaction-local name maps
	auto entry = new_name_maps.name_maps.find(mapping_id);
	if (entry != new_name_maps.name_maps.end()) {
		return *entry->second;
	}
	// search the catalog name maps
	auto name_map = ducklake_catalog.TryGetMappingById(*this, mapping_id);
	if (name_map) {
		return *name_map;
	}
	throw InvalidInputException("Unknown name map id %d when trying to map file", mapping_id.index);
}

string DuckLakeTransaction::GenerateUUIDv7() {
	return UUID::ToString(UUIDv7::GenerateRandomUUID());
}

string DuckLakeTransaction::GenerateUUID() const {
	return GenerateUUIDv7();
}

idx_t DuckLakeTransaction::GetCatalogVersion() {
	if (catalog_version > 0) {
		return catalog_version;
	}
	return GetSnapshot().schema_version;
}

} // namespace duckdb
