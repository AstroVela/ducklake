#include "storage/ducklake_vortex_search.hpp"
#include "storage/ducklake_vortex_control.hpp"
#include "duckdb/common/opener_file_system.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_config.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/parser/parsed_data/attach_info.hpp"
#include "common/ducklake_util.hpp"
#include "common/ducklake_vortex_gc_io.hpp"
#include "common/ducklake_vortex_json.hpp"
#include "storage/ducklake_catalog.hpp"
#include "storage/ducklake_schema_entry.hpp"
#include "storage/ducklake_table_entry.hpp"
#include "storage/ducklake_transaction.hpp"
#include "storage/ducklake_transaction_manager.hpp"
#include "storage/ducklake_vortex_index_catalog.hpp"
#include "duckdb/transaction/transaction_context.hpp"

#include <atomic>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <exception>
#include <mutex>
#include <thread>

namespace duckdb {
namespace {

struct AttachedCaptureState final : ClientContextState {
	DuckLakeVortexCollectionLock captures;
};

unique_ptr<DuckLakeVortexCollectionLock::Key> LockAttachedCapture(ClientContext &caller) {
	auto state = caller.registered_state->GetOrCreate<AttachedCaptureState>("ducklake_vortex_attached_capture");
	return state->captures.GetExclusiveLock([&] {
		if (caller.IsInterrupted()) {
			throw InterruptException();
		}
	});
}

struct PostgresBackend {
	int32_t pid;
	int64_t backend_start_us;
	int64_t server_start_us;
};

class PostgresCancelConnection {
public:
	PostgresCancelConnection(ClientContext &context, const string &path, const string &type,
	                         const unordered_map<string, Value> &attachment_options)
	    : connection(*context.db) {
		static std::atomic<idx_t> next_id {0};
		AttachInfo info;
		info.name = "__ducklake_vortex_cancel_" + to_string(++next_id);
		info.path = path;
		AttachOptions options(attachment_options, AccessMode::READ_ONLY);
		options.access_mode = AccessMode::READ_ONLY;
		options.visibility = AttachVisibility::HIDDEN;
		options.db_type = type;
		options.options["secret_storage_table"] = Value("");
		auto &client = *connection.context;
		client.RunFunctionInTransaction([&] { DatabaseManager::Get(client).AttachDatabase(client, info, options); });
		name = std::move(info.name);
	}

	~PostgresCancelConnection() {
		try {
			auto &client = *connection.context;
			client.RunFunctionInTransaction(
			    [&] { DatabaseManager::Get(client).DetachDatabase(client, name, OnEntryNotFound::RETURN_NULL); });
		} catch (const std::exception &) {
			// Connection teardown must not supersede the user's interruption.
		}
	}

	void Cancel(const PostgresBackend &backend) {
		// A reconnect can route to another server, where the PID can belong to a different query.
		auto statement = Value(StringUtil::Format(R"(
SELECT pg_catalog.pg_cancel_backend(pid) FROM pg_catalog.pg_stat_activity
WHERE pid=%d AND (EXTRACT(EPOCH FROM backend_start) * 1000000)::bigint=%lld
  AND (EXTRACT(EPOCH FROM pg_catalog.pg_postmaster_start_time()) * 1000000)::bigint=%lld
		)", backend.pid, backend.backend_start_us, backend.server_start_us)).ToSQLString();
		connection.Query(
		    StringUtil::Format("SELECT * FROM postgres_query(%s, %s)", Value(name).ToSQLString(), statement));
	}

private:
	Connection connection;
	string name;
};

class AttachedMetadataCancellation {
public:
	AttachedMetadataCancellation(ClientContext &caller, DuckLakeTransaction &transaction)
	    : caller(caller), capture(LockAttachedCapture(caller)), metadata(transaction.GetConnection()) {
		auto &catalog = transaction.GetCatalog();
		alias = Value(catalog.MetadataDatabaseName()).ToSQLString();
		metadata.context->RunFunctionInTransaction([&] {
			// Inventory binding, scanning and permission checks belong on one transaction backend.
			auto &config = DBConfig::GetConfig(*metadata.context);
			auto &settings = ClientConfig::GetConfig(*metadata.context).user_settings;
			for (auto name : {"pg_use_ctid_scan", "pg_staleness_query_enabled"}) {
				ExtensionOption option;
				if (!config.TryGetExtensionOption(name, option)) {
					throw InvalidConfigurationException("PostgreSQL scanner does not expose %s", name);
				}
				settings.SetUserSetting(option.setting_index.GetIndex(), Value::BOOLEAN(false));
			}
			auto &postgres = Catalog::GetCatalog(*metadata.context, catalog.MetadataDatabaseName());
			metadata_path = postgres.GetDBPath();
			metadata_type = catalog.MetadataType();
			attachment_options = postgres.GetAttached().GetAttachOptions();
		});
		worker = std::thread([this] { Watch(); });
	}

	void VerifyMetadata(DuckLakeCatalog &catalog) {
		auto identity = Probe(R"(
SELECT pg_catalog.pg_backend_pid(), pg_catalog.current_setting('transaction_isolation'),
       (EXTRACT(EPOCH FROM activity.backend_start) * 1000000)::bigint AS backend_start_us,
       (EXTRACT(EPOCH FROM pg_catalog.pg_postmaster_start_time()) * 1000000)::bigint AS server_start_us
FROM pg_catalog.pg_stat_activity activity WHERE activity.pid=pg_catalog.pg_backend_pid()
		)");
		{
			std::lock_guard<std::mutex> lock(mutex);
			backend = {identity->GetValue(0, 0).GetValue<int32_t>(), identity->GetValue(2, 0).GetValue<int64_t>(),
			           identity->GetValue(3, 0).GetValue<int64_t>()};
		}
		auto isolation = identity->GetValue(1, 0).GetValue<string>();
		if (isolation != "repeatable read" && isolation != "serializable") {
			throw InvalidInputException("Vortex attachments require repeatable read or serializable PostgreSQL metadata");
		}
		auto schema = Value(catalog.MetadataSchemaName()).ToSQLString();
		auto rows = Probe(StringUtil::Format(R"(
SELECT pg_catalog.set_config('row_security','off',true),
       EXISTS (
           SELECT 1 FROM pg_catalog.pg_class c
           JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
           WHERE n.nspname=%s AND pg_catalog.left(c.relname::text,9)='ducklake_'
                 AND c.relrowsecurity AND pg_catalog.row_security_active(c.oid)
       )
		)", schema));
		if (rows->GetValue(1, 0).GetValue<bool>()) {
			throw InvalidInputException("Vortex attachments require unfiltered DuckLake metadata");
		}
	}

	~AttachedMetadataCancellation() {
		{
			std::lock_guard<std::mutex> lock(mutex);
			finished = true;
		}
		changed.notify_one();
		worker.join();
	}

private:
	unique_ptr<DataChunk> Probe(const string &sql) {
		if (caller.IsInterrupted()) {
			throw InterruptException();
		}
		auto probe = metadata.Query(StringUtil::Format("SELECT * FROM postgres_query(%s, %s)", alias,
		                                              Value(sql).ToSQLString()));
		if (probe->HasError()) {
			probe->ThrowError();
		}
		auto chunk = probe->Fetch();
		if (!chunk || chunk->size() != 1) {
			throw InternalException("Invalid PostgreSQL metadata preflight result");
		}
		return chunk;
	}

	void Watch() {
		unique_ptr<PostgresCancelConnection> cancellation;
		std::unique_lock<std::mutex> lock(mutex);
		while (!changed.wait_for(lock, std::chrono::milliseconds(20), [&] { return finished; })) {
			if (!caller.IsInterrupted()) {
				continue;
			}
			const auto target = backend;
			lock.unlock();
			metadata.Interrupt();
			if (!target.pid) {
				lock.lock();
				continue;
			}
			// The sole connection in the inventory pool may own the blocking query.
			try {
				if (!cancellation) {
					cancellation =
					    make_uniq<PostgresCancelConnection>(caller, metadata_path, metadata_type, attachment_options);
				}
				cancellation->Cancel(target);
			} catch (const std::exception &) {
				// The query thread owns error reporting and rollback.
				return;
			}
			lock.lock();
		}
	}

	ClientContext &caller;
	unique_ptr<DuckLakeVortexCollectionLock::Key> capture;
	Connection &metadata;
	string alias;
	string metadata_path;
	string metadata_type;
	unordered_map<string, Value> attachment_options;
	std::mutex mutex;
	std::condition_variable changed;
	PostgresBackend backend {};
	bool finished = false;
	std::thread worker;
};

string AttachmentFilePath(ClientContext &context, const string &path) {
	auto &fs = FileSystem::GetFileSystem(context);
	if (fs.IsRemoteFile(path) || path.find("://") != string::npos) {
		throw InvalidInputException("Vortex attachments require a local DuckLake data path");
	}
	auto absolute = fs.ExpandPath(path);
	if (!fs.IsPathAbsolute(absolute)) {
		absolute = fs.JoinPath(fs.GetWorkingDirectory(), absolute);
	}
	return absolute;
}

} // namespace

bool DuckLakeVortexSearch::UsesPostgresMetadata(Catalog &catalog) {
	return catalog.GetCatalogType() == "ducklake" && catalog.Cast<DuckLakeCatalog>().HasPostgresMetadata();
}

string DuckLakeVortexSearch::DescribeAttachment(ClientContext &context, Catalog &catalog, const string &schema_name,
                                               const string &table_name) try {
	if (!UsesPostgresMetadata(catalog) || !context.transaction.IsAutoCommit()) {
		throw InvalidInputException("Vortex attached static B requires PostgreSQL DuckLake metadata and autocommit");
	}
	auto &lake = catalog.Cast<DuckLakeCatalog>();
	auto &transaction = DuckLakeTransactionManager::GetForVortexAttachment(context, lake);
	AttachedMetadataCancellation cancellation(context, transaction);
	cancellation.VerifyMetadata(lake);
	auto snapshot = transaction.GetSnapshot();
	EntryLookupInfo lookup(CatalogType::TABLE_ENTRY, table_name, QueryErrorContext());
	auto entry = lake.GetEntry(context, schema_name, lookup, OnEntryNotFound::THROW_EXCEPTION);
	if (entry->type != CatalogType::TABLE_ENTRY) {
		throw InvalidInputException("Vortex attachments require a DuckLake base table");
	}
	auto &table = entry->Cast<DuckLakeTableEntry>();
	auto &schema = table.schema.Cast<DuckLakeSchemaEntry>();
	if (table.IsTransactionLocal()) {
		throw InvalidInputException("UNCOVERED_STATIC_B_ROWS: attached table requires committed file-backed rows");
	}
	auto &metadata = transaction.GetMetadataManager();
	for (auto &inlined : metadata.ReadInlinedTableRegistry(table.GetTableId(), snapshot)) {
		auto result = transaction.Query(
		    snapshot, StringUtil::Format(R"(
SELECT 1 FROM {METADATA_CATALOG}.%s
WHERE begin_snapshot <= {SNAPSHOT_ID} AND (end_snapshot IS NULL OR end_snapshot > {SNAPSHOT_ID}) LIMIT 1
		    )",
		                                 DuckLakeUtil::SQLIdentifierToString(inlined.table_name)));
		if (result->HasError()) {
			result->GetErrorObject().Throw("Failed to read DuckLake static Vortex inline visibility: ");
		}
		auto chunk = result->Fetch();
		if (chunk && chunk->size()) {
			throw InvalidInputException("UNCOVERED_STATIC_B_ROWS: attached table requires committed file-backed rows");
		}
	}
	auto source = metadata.GetVortexStaticSource(table, snapshot);
	vortex_detail::ViewJSON json;
	auto root = json.Object();
	auto table_info = json.Object();
	auto file_info = json.Object();
	auto fields = json.Array();
	auto deleted = json.Array();
	json.Add(root, "table", table_info);
	json.Add(root, "file", file_info);
	json.Add(root, "deleted_offsets", deleted);
	json.Number(root, "snapshot_id", snapshot.snapshot_id);
	json.Text(table_info, "metadata_schema", lake.MetadataSchemaName());
	json.Text(table_info, "schema_uuid", schema.GetSchemaUUID());
	json.Text(table_info, "table_uuid", table.GetTableUUID());
	json.Number(table_info, "table_id", table.GetTableId().index);
	json.Add(table_info, "field_ids", fields);
	for (auto name : {"id", "embedding", "category", "payload"}) {
		auto field = DuckLakeVortexReadView::ResolveField(table, name).GetFieldIndex().index;
		duckdb_yyjson::yyjson_mut_arr_append(fields, duckdb_yyjson::yyjson_mut_uint(json.doc.get(), field));
	}
	json.Number(file_info, "id", source.id.index);
	json.Text(file_info, "uri", AttachmentFilePath(context, source.file.path));
	json.Number(file_info, "rows", source.row_count);
	json.Number(file_info, "size", source.file.file_size_bytes);
	json.Number(file_info, "begin_snapshot", source.begin_snapshot);
	for (auto offset : source.deleted_offsets) {
		duckdb_yyjson::yyjson_mut_arr_append(deleted, duckdb_yyjson::yyjson_mut_uint(json.doc.get(), offset));
	}
	if (context.IsInterrupted()) {
		throw InterruptException();
	}
	return json.Finish(root);
} catch (...) {
	if (context.IsInterrupted()) {
		throw InterruptException();
	}
	throw;
}

vector<Value> DuckLakeVortexSearch::CollectScratch(ClientContext &context, const string &catalog_name,
                                                   const string &root, idx_t max_objects, idx_t max_bytes,
                                                   const std::function<void(const string &)> &observe) {
	if (!context.transaction.IsAutoCommit()) {
		throw InvalidInputException("Vortex query scratch collection requires autocommit");
	}
	if (root.size() < 2 || root.size() > 65536 || root[0] != '/' || root.back() == '/' || root.find('\0') != string::npos || max_objects < 1 ||
	    max_objects > 16 || max_bytes < 1 || max_bytes > 64 * 1024 * 1024) {
		throw InvalidInputException("Invalid Vortex query scratch collection budgets or root");
	}
	for (const auto &component : StringUtil::Split(root.substr(1), '/')) {
		if (component.empty() || component == "." || component == "..") {
			throw InvalidInputException("Vortex query scratch collection requires the canonical diagnostic root");
		}
	}
	constexpr const char *operation = "Vortex query scratch collection";
	auto identity = DuckLakeVortexIndex::ResolveCatalog(context, catalog_name, false, operation);
	auto &resolved = Catalog::GetCatalog(context, catalog_name);
	if (resolved.GetAttached().oid != identity.lake_oid) {
		throw TransactionException("Vortex query scratch collection catalog attachment changed");
	}
	auto &fs = FileSystem::GetFileSystem(context);
	auto data_path = fs.ExpandPath(resolved.Cast<DuckLakeCatalog>().DataPath());
	const auto lock_path = root + ".lock";
	std::function<void(const string &)> check = [&](const string &stage) {
		if (observe) {
			observe(stage);
		}
		DuckLakeVortexIndex::ResolveCatalog(context, catalog_name, false, operation, &identity);
		vortex_detail::CheckDirectoryAccess(context, root);
		fs.Cast<OpenerFileSystem>().VerifyCanAccessFile(lock_path);
	};
	vector<DuckLakeVortexSourceBuffer> sources;
	DuckLakeVortexControl control {context, check, nullptr, sources};
	DuckLakeVortexScratchInput input {reinterpret_cast<const uint8_t *>(data_path.data()),
	                                  data_path.size(),
	                                  reinterpret_cast<const uint8_t *>(root.data()),
	                                  root.size(),
	                                  max_objects,
	                                  max_bytes,
	                                  DuckLakeVortexControl::Check,
	                                  &control};
	std::unique_ptr<DuckLakeVortexQueryOutput, decltype(&ducklake_vortex_query_free)> result(
	    ducklake_vortex_collect_query_scratch(&input), ducklake_vortex_query_free);
	if (!result) {
		throw InternalException("Native scratch collection returned no owned result");
	}
	if (control.error) {
		std::rethrow_exception(control.error);
	}
	if (context.IsInterrupted()) {
		throw InterruptException();
	}
	if (auto error = ducklake_vortex_query_error(result.get())) {
		throw InvalidInputException("%s", error);
	}
	using namespace duckdb_yyjson;
	auto report = ducklake_vortex_query_diagnostics(result.get());
	std::unique_ptr<yyjson_doc, decltype(&yyjson_doc_free)> parsed(yyjson_read(report, strlen(report), 0),
	                                                               yyjson_doc_free);
	if (!parsed) {
		throw InternalException("Invalid native scratch collection report");
	}
	auto object = yyjson_doc_get_root(parsed.get());
	auto root_value = yyjson_obj_get(object, "root");
	if (!yyjson_is_str(root_value)) {
		throw InternalException("Missing native scratch collection root");
	}
	vector<Value> values {Value(string(yyjson_get_str(root_value), yyjson_get_len(root_value)))};
	for (auto name : {"registered_views", "examined_views", "blocked_views", "collected_objects", "collected_files",
	                  "collected_bytes", "removed_views", "remaining_views"}) {
		auto value = yyjson_obj_get(object, name);
		if (!yyjson_is_uint(value)) {
			throw InternalException("Invalid native scratch collection count: %s", name);
		}
		values.push_back(Value::UBIGINT(yyjson_get_uint(value)));
	}
	return values;
}

DuckLakeVortexSearchResult DuckLakeVortexSearch::Execute(ClientContext &context,
                                                         const DuckLakeVortexViewOptions &options,
                                                         const DuckLakeVortexSearchRequest &request,
                                                         const std::function<void(const string &)> &observe) {
	if (options.index_name.empty() || request.query.empty() || request.query.size() > 4096 || request.k == 0 ||
	    request.k > 64 || request.category.size() > 64 * 1024) {
		throw InvalidInputException("Invalid Vortex SQL index name, query, k or category");
	}
	for (auto value : request.query) {
		if (!std::isfinite(value)) {
			throw InvalidInputException("Vortex SQL query requires finite FLOAT components");
		}
	}
	if (options.dynamic && !context.transaction.IsAutoCommit()) {
		throw InvalidInputException("Dynamic Vortex operations require autocommit");
	}
	Connection reader(*context.db);
	auto view = DuckLakeVortexReadView::AcquireQuery(reader, options, observe, &context);
	const DuckLakeVortexDynamicQueryInput *dynamic = nullptr;
#ifdef DUCKLAKE_ENABLE_VORTEX_DYNAMIC
	DuckLakeVortexDynamicCandidates candidates;
	DuckLakeVortexDynamicQueryInput dynamic_input {};
	std::chrono::steady_clock::time_point dynamic_started;
	if (view.dynamic_head) {
		dynamic_started = std::chrono::steady_clock::now();
		candidates = DuckLakeVortexDynamic::SearchReadView(context, view, request, observe);
		dynamic_input = {candidates.covered.data(), candidates.covered.size(), candidates.hits.data(),
		                 candidates.hits.size(), candidates.filter_us, candidates.index_open_us, candidates.ann_us,
		                 uint8_t(candidates.searched)};
		dynamic = &dynamic_input;
	}
#endif
	vector<DuckLakeVortexQuerySource> sources;
	for (auto &source : view.sources) {
		sources.push_back(
		    {source.file_id, reinterpret_cast<const uint8_t *>(source.bytes.data()), source.bytes.size()});
	}
	std::function<void(const string &)> lease_observe = [&](const string &stage) {
		if (stage == "after_open") {
			view.generation_guard.reset();
		}
		if (observe) {
			observe(stage);
		}
	};
	DuckLakeVortexControl control {context, lease_observe, nullptr, view.sources};
	DuckLakeVortexQueryInput input {reinterpret_cast<const uint8_t *>(view.admission_json.data()),
	                                view.admission_json.size(),
	                                sources.data(),
	                                sources.size(),
	                                reinterpret_cast<const uint8_t *>(view.managed_data_path.data()),
	                                view.managed_data_path.size(),
	                                reinterpret_cast<const uint8_t *>(options.index_name.data()),
	                                options.index_name.size(),
	                                request.query.data(),
	                                request.query.size(),
	                                request.k,
	                                reinterpret_cast<const uint8_t *>(request.category.data()),
	                                request.category.size(),
	                                uint8_t(request.filter_category),
	                                DuckLakeVortexControl::Check,
	                                &control,
	                                dynamic};
	std::unique_ptr<DuckLakeVortexQueryOutput, decltype(&ducklake_vortex_query_free)> result(
	    ducklake_vortex_query(&input), ducklake_vortex_query_free);
	if (!result) {
		throw InternalException("Native Vortex query returned no owned result");
	}
	if (control.error) {
		std::rethrow_exception(control.error);
	}
	if (context.IsInterrupted()) {
		throw InterruptException();
	}
	if (auto error = ducklake_vortex_query_error(result.get())) {
		throw InvalidInputException("%s", error);
	}
	DuckLakeVortexSearchResult output;
	using namespace duckdb_yyjson;
	auto diagnostics = ducklake_vortex_query_diagnostics(result.get());
	std::unique_ptr<yyjson_doc, decltype(&yyjson_doc_free)> parsed(yyjson_read(diagnostics, strlen(diagnostics), 0),
	                                                               yyjson_doc_free);
	if (!parsed) {
		throw InternalException("Invalid native query diagnostics");
	}
	vortex_detail::ViewJSON json;
	auto details = yyjson_val_mut_copy(json.doc.get(), yyjson_doc_get_root(parsed.get()));
	auto capture = json.Object();
	json.Number(capture, "snapshot_id", view.snapshot_id);
	json.Number(capture, "source_bytes", view.source_bytes);
	json.Number(capture, "visible_rows", view.visible_rows);
	json.Number(capture, "inline_rows", view.inline_rows);
	json.Number(capture, "business_rows", view.captured_business_rows);
	json.Number(capture, "oracle_bytes", view.rows_json.size());
	json.Number(capture, "admission_bytes", view.admission_json.size());
	json.Number(capture, "binary_source_count", sources.size());
	json.Number(capture, "binary_source_bytes", view.source_bytes);
	json.Number(capture, "retained_native_source_buffers", view.sources.size());
	json.Add(details, "native_capture", capture);
#ifdef DUCKLAKE_ENABLE_VORTEX_DYNAMIC
	if (view.dynamic_head) {
		const auto &head = *view.dynamic_head;
		auto cost = yyjson_mut_obj_get(details, "cost");
		const auto elapsed = std::chrono::steady_clock::now() - dynamic_started;
		const auto elapsed_us = std::chrono::duration_cast<std::chrono::microseconds>(elapsed).count();
		if (!yyjson_mut_set_uint(yyjson_mut_obj_get(cost, "artifact_bytes"), head.bytes) ||
		    !yyjson_mut_set_uint(yyjson_mut_obj_get(cost, "elapsed_us"), idx_t(elapsed_us))) {
			throw InternalException("Missing dynamic Vortex query cost accounting");
		}
		auto bound = json.Object();
		json.Text(bound, "generation", head.generation);
		json.Number(bound, "revision", head.revision);
		json.Number(bound, "applied_cursor", head.cursor);
		json.Number(bound, "covered_snapshot", head.covered);
		json.Number(bound, "artifact_bytes", head.bytes);
		json.Number(bound, "covered_rows", candidates.covered.size());
		json.Add(details, "dynamic", bound);
	}
#endif
	output.diagnostics = json.Finish(details);
	output.rows = DecodeRows(*result, request);
	return output;
}

vector<vector<Value>> DuckLakeVortexSearch::DecodeRows(const DuckLakeVortexQueryOutput &result,
                                                     const DuckLakeVortexSearchRequest &request) {
	auto count = ducklake_vortex_query_count(&result);
	if (count > request.k) {
		throw InternalException("Native Vortex query returned excess rows");
	}
	vector<vector<Value>> rows;
	rows.reserve(count);
	for (idx_t i = 0; i < count; i++) {
		DuckLakeVortexQueryRow row;
		if (ducklake_vortex_query_row(&result, i, &row) || row.dimension != request.query.size()) {
			throw InternalException("Native Vortex query returned an invalid typed row");
		}
		vector<Value> embedding;
		for (idx_t j = 0; j < row.dimension; j++) {
			embedding.push_back(Value::FLOAT(row.embedding[j]));
		}
		rows.push_back(
		    {row.id_null ? Value(LogicalType::BIGINT) : Value::BIGINT(row.id),
		     Value::LIST(LogicalType::FLOAT, std::move(embedding)),
		     row.category_null ? Value(LogicalType::VARCHAR)
		                       : Value(string(reinterpret_cast<const char *>(row.category), row.category_len)),
		     row.payload_null ? Value(LogicalType::VARCHAR)
		                      : Value(string(reinterpret_cast<const char *>(row.payload), row.payload_len)),
		     Value::FLOAT(row.distance)});
	}
	return rows;
}
} // namespace duckdb
