#include "functions/ducklake_table_functions.hpp"

#include "duckdb/common/operator/subtract.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/types/interval.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/transaction/meta_transaction.hpp"
#include "common/ducklake_util.hpp"
#include "storage/ducklake_catalog.hpp"
#include "storage/ducklake_transaction.hpp"
#ifdef DUCKLAKE_ENABLE_VORTEX
#include "storage/ducklake_vortex_read_view.hpp"
#include "storage/ducklake_vortex_source_retention.hpp"
#endif

namespace duckdb {

struct CleanupBindData : public TableFunctionData {
	explicit CleanupBindData(Catalog &catalog, CleanupType type) : catalog(catalog), type(type) {
	}

	string GetFilter() const {
		if (timestamp_filter.empty()) {
			return "";
		}
		switch (type) {
		case CleanupType::OLD_FILES:
			return StringUtil::Format("WHERE schedule_start < '%s'", timestamp_filter);
		case CleanupType::ORPHANED_FILES:
			return StringUtil::Format(" AND last_modified < '%s'", timestamp_filter);
		default:
			throw InternalException("Unknown Cleanup type for GetFilter()");
		}
	}

	string GetFunctionName() const {
		switch (type) {
		case CleanupType::OLD_FILES:
			return "ducklake_cleanup_old_files";
		case CleanupType::ORPHANED_FILES:
			return "ducklake_delete_orphaned_files";
		default:
			throw InternalException("Unknown Cleanup type for GetFunctionName()");
		}
	}

	Catalog &catalog;
	vector<DuckLakeFileForCleanup> files;
#ifdef DUCKLAKE_ENABLE_VORTEX
	string native_catalog;
	unique_ptr<DuckLakeVortexCatalogIdentity> native_identity;
#endif
	//! If we are going to delete the files for real or not
	bool dry_run = false;

	CleanupType type;
	string timestamp_filter;
};

static unique_ptr<FunctionData> CleanupBind(ClientContext &context, TableFunctionBindInput &input,
                                            vector<LogicalType> &return_types, vector<string> &names,
                                            CleanupType type) {
	auto &catalog = DuckLakeBaseMetadataFunction::GetCatalog(context, input.inputs[0]);
	auto result = make_uniq<CleanupBindData>(catalog, type);

	auto &ducklake_catalog = catalog.Cast<DuckLakeCatalog>();
	if (input.binder && ducklake_catalog.HasPostgresMetadata()) {
		input.binder->SetAlwaysRequireRebind();
	}
	const auto older_than_default = ducklake_catalog.GetConfigOption<string>(context, "delete_older_than", {}, {}, "2 days");

	timestamp_tz_t from_timestamp;
	bool has_timestamp = false;
	bool cleanup_all = false;
	for (auto &entry : input.named_parameters) {
		if (StringUtil::CIEquals(entry.first, "dry_run")) {
			result->dry_run = entry.second.GetValue<bool>();
			;
		} else if (StringUtil::CIEquals(entry.first, "cleanup_all")) {
			cleanup_all = entry.second.GetValue<bool>();
		} else if (StringUtil::CIEquals(entry.first, "older_than")) {
			from_timestamp = entry.second.GetValue<timestamp_tz_t>();
			has_timestamp = true;
		} else {
			throw InternalException("Unsupported named parameter for %s", result->GetFunctionName());
		}
	}
	if ((cleanup_all == has_timestamp && cleanup_all == true) ||
	    (cleanup_all == has_timestamp && cleanup_all == false && older_than_default.empty())) {
		throw InvalidInputException(
		    "%s: either cleanup_all OR older_than must be specified.\nYou can also set a default value for file "
		    "deletion via e.g., CALL ducklake.set_option('delete_older_than', '1 week');",
		    result->GetFunctionName());
	}

	if (has_timestamp) {
		result->timestamp_filter = DuckLakeTableFunctionUtil::FormatTimestampISO8601(timestamp_t(from_timestamp.value));
	} else if (!cleanup_all && !older_than_default.empty()) {
		interval_t interval;
		if (!Interval::FromString(older_than_default, interval)) {
			throw InvalidInputException("Failed to parse interval: '%s'", older_than_default);
		}
		auto current_time = Timestamp::GetCurrentTimestamp();
		auto target_timestamp =
		    SubtractOperator::Operation<timestamp_t, interval_t, timestamp_t>(current_time, interval);
		result->timestamp_filter = DuckLakeTableFunctionUtil::FormatTimestampISO8601(target_timestamp);
	}

	auto &transaction = DuckLakeTransaction::Get(context, catalog);
	if (ducklake_catalog.HasPostgresMetadata()) {
		if (!result->dry_run && (catalog.GetAttached().IsReadOnly() || context.ActiveTransaction().IsReadOnly())) {
			throw TransactionException("Cannot clean up DuckLake files through a read-only attachment or transaction");
		}
		// PostgreSQL raises if an inventory SELECT would hide rows through a row security policy.
		auto preflight = transaction.ExecuteRaw(StringUtil::Format(
		    "SELECT * FROM postgres_query(%s, %s)",
		    DuckLakeUtil::SQLLiteralToString(ducklake_catalog.MetadataDatabaseName()),
		    DuckLakeUtil::SQLLiteralToString("SELECT pg_catalog.current_setting('transaction_read_only')::boolean, "
		                                     "pg_catalog.set_config('row_security','off',true)")));
		if (preflight->HasError()) {
			preflight->GetErrorObject().Throw("Failed to check PostgreSQL DuckLake cleanup access: ");
		}
		auto access = preflight->Fetch();
		if (!access || access->size() != 1) {
			throw InternalException("Invalid PostgreSQL DuckLake cleanup access result");
		}
		if (!result->dry_run && access->GetValue(0, 0).GetValue<bool>()) {
			throw TransactionException("Cannot clean up DuckLake files through a read-only PostgreSQL transaction");
		}
	}
	auto &metadata_manager = transaction.GetMetadataManager();
	result->files = metadata_manager.GetFilesForCleanup(result->GetFilter(), type, ducklake_catalog.Separator());
#ifdef DUCKLAKE_ENABLE_VORTEX
	if (ducklake_catalog.MetadataType().empty() || ducklake_catalog.MetadataType() == "duckdb") {
		result->native_catalog = catalog.GetName();
		result->native_identity = make_uniq<DuckLakeVortexCatalogIdentity>(
		    DuckLakeVortexIndex::ResolveCatalog(context, result->native_catalog, false, "DuckLake cleanup"));
	}
#endif

	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("path");

	return std::move(result);
}
static unique_ptr<FunctionData> DuckLakeCleanupOldFilesBind(ClientContext &context, TableFunctionBindInput &input,
                                                            vector<LogicalType> &return_types, vector<string> &names) {
	return CleanupBind(context, input, return_types, names, CleanupType::OLD_FILES);
}

static unique_ptr<FunctionData> DuckLakeCleanupOrphanedFilesBind(ClientContext &context, TableFunctionBindInput &input,
                                                                 vector<LogicalType> &return_types,
                                                                 vector<string> &names) {
	return CleanupBind(context, input, return_types, names, CleanupType::ORPHANED_FILES);
}

struct DuckLakeCleanupData : public GlobalTableFunctionState {
	DuckLakeCleanupData() : offset(0), executed(false) {
	}

	idx_t offset;
	bool executed;
	vector<DuckLakeFileForCleanup> files;
};

unique_ptr<GlobalTableFunctionState> DuckLakeCleanupInit(ClientContext &context, TableFunctionInitInput &input) {
	auto result = make_uniq<DuckLakeCleanupData>();
	return std::move(result);
}

void DuckLakeCleanupExecute(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &data = data_p.bind_data->Cast<CleanupBindData>();
	auto &state = data_p.global_state->Cast<DuckLakeCleanupData>();
	if (!state.executed && !data.files.empty()) {
		state.files = data.files;
#ifdef DUCKLAKE_ENABLE_VORTEX
		auto interrupt = [&] {
			if (context.IsInterrupted()) {
				throw InterruptException();
			}
		};
		unique_ptr<DuckLakeVortexCollectionLock::Key> publication_guard, admission_guard;
		auto &manager = DatabaseManager::Get(context);
		shared_ptr<AttachedDatabase> lake, metadata;
		string metadata_name;
		unique_ptr<Connection> fresh;
		bool protect_sources = false;
		if (data.native_identity) {
			publication_guard = DuckLakeVortexIndex::PublicationLock().GetExclusiveLock(interrupt);
			lake = manager.GetDatabase(data.native_catalog);
			if (!lake || lake->oid != data.native_identity->lake_oid) {
				throw TransactionException("DuckLake cleanup catalog attachment changed");
			}
			auto &catalog = lake->GetCatalog().Cast<DuckLakeCatalog>();
			metadata_name = catalog.MetadataDatabaseName();
			metadata = manager.GetDatabase(metadata_name);
			if (!metadata || metadata->oid != data.native_identity->metadata_oid) {
				throw TransactionException("DuckLake cleanup metadata attachment changed");
			}
			fresh = make_uniq<Connection>(*context.db);
			protect_sources = DuckLakeVortexSourceRetention::IsInitialized(*fresh, catalog);
		}
		if (!data.dry_run) {
			admission_guard = DuckLakeVortexReadView::AdmissionLock().GetExclusiveLock(interrupt);
			// Do not wait under publication ownership. Admission prevents a new source
			// pin after this check, including a capture opened through another SQL alias.
			if (lake && !DuckLakeVortexSourceRetention::TransactionGate().TryGetExclusiveLock()) {
				state.files.clear();
				state.executed = true;
				return;
			}
		}
		if (protect_sources) {
			auto &transaction = DuckLakeVortexIndex::Begin(*fresh, data.native_catalog, data.native_identity.get());
			DuckLakeVortexSourceRetention::ProtectCleanupFiles(transaction, data.type, data.GetFilter(), state.files);
		}
		interrupt();
		if (data.native_identity &&
		    (manager.GetDatabase(data.native_catalog) != lake || manager.GetDatabase(metadata_name) != metadata)) {
			throw TransactionException("DuckLake cleanup attachment changed");
		}
#endif
		if (!data.dry_run && !state.files.empty()) {
			auto &fs = FileSystem::GetFileSystem(context);
			vector<string> paths;
			paths.reserve(state.files.size());
			for (const auto &file : state.files) {
				paths.push_back(file.path);
			}
			fs.RemoveFiles(paths);
			if (data.type == CleanupType::OLD_FILES) {
				auto &transaction = DuckLakeTransaction::Get(context, data.catalog);
				transaction.GetMetadataManager().RemoveFilesScheduledForCleanup(state.files);
			}
		}
#ifdef DUCKLAKE_ENABLE_VORTEX
		if (protect_sources) {
			fresh->Commit();
		}
#endif
		state.executed = true;
	}
	idx_t count = 0;
	while (state.offset < state.files.size() && count < STANDARD_VECTOR_SIZE) {
		auto &file = state.files[state.offset++];
		output.SetValue(0, count, file.path);
		count++;
	}
	output.SetCardinality(count);
}

DuckLakeCleanupOldFilesFunction::DuckLakeCleanupOldFilesFunction()
    : TableFunction("ducklake_cleanup_old_files", {LogicalType::VARCHAR}, DuckLakeCleanupExecute,
                    DuckLakeCleanupOldFilesBind, DuckLakeCleanupInit) {
	named_parameters["older_than"] = LogicalType::TIMESTAMP_TZ;
	named_parameters["cleanup_all"] = LogicalType::BOOLEAN;
	named_parameters["dry_run"] = LogicalType::BOOLEAN;
}

DuckLakeCleanupOrphanedFilesFunction::DuckLakeCleanupOrphanedFilesFunction()
    : TableFunction("ducklake_delete_orphaned_files", {LogicalType::VARCHAR}, DuckLakeCleanupExecute,
                    DuckLakeCleanupOrphanedFilesBind, DuckLakeCleanupInit) {
	named_parameters["older_than"] = LogicalType::TIMESTAMP_TZ;
	named_parameters["cleanup_all"] = LogicalType::BOOLEAN;
	named_parameters["dry_run"] = LogicalType::BOOLEAN;
}

} // namespace duckdb
