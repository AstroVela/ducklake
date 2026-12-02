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
#include "mbedtls_wrapper.hpp"

#include <atomic>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <exception>
#include <mutex>
#include <thread>

namespace duckdb {

bool DuckLakeVortexSearch::UsesPostgresMetadata(Catalog &catalog) {
	return catalog.GetCatalogType() == "ducklake" && catalog.Cast<DuckLakeCatalog>().HasPostgresMetadata();
}

namespace {
using namespace duckdb_yyjson;
using vortex_detail::ViewJSON;
constexpr idx_t MAX_T_ROWS = 1024;
constexpr idx_t MAX_T_BYTES = 4 * 1024 * 1024;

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

struct AttachedTable {
	DuckLakeCatalog &lake;
	DuckLakeTransaction &transaction;
	DuckLakeTableEntry &table;
	DuckLakeSnapshot snapshot;
	unique_ptr<AttachedMetadataCancellation> cancellation;
};

AttachedTable ResolveAttachment(ClientContext &context, Catalog &catalog, const string &schema_name,
                                const string &table_name) {
	if (!DuckLakeVortexSearch::UsesPostgresMetadata(catalog) || !context.transaction.IsAutoCommit()) {
		throw InvalidInputException("Vortex attachments require PostgreSQL DuckLake metadata and autocommit");
	}
	auto &lake = catalog.Cast<DuckLakeCatalog>();
	auto &transaction = DuckLakeTransactionManager::GetForVortexAttachment(context, lake);
	auto cancellation = make_uniq<AttachedMetadataCancellation>(context, transaction);
	cancellation->VerifyMetadata(lake);
	auto snapshot = transaction.GetSnapshot();
	EntryLookupInfo lookup(CatalogType::TABLE_ENTRY, table_name, QueryErrorContext());
	auto entry = lake.GetEntry(context, schema_name, lookup, OnEntryNotFound::THROW_EXCEPTION);
	if (entry->type != CatalogType::TABLE_ENTRY) {
		throw InvalidInputException("Vortex attachments require a DuckLake base table");
	}
	auto &table = entry->Cast<DuckLakeTableEntry>();
	if (table.IsTransactionLocal()) {
		throw InvalidInputException("Vortex attachments require a committed table");
	}
	return {lake, transaction, table, snapshot, std::move(cancellation)};
}

vector<FieldIndex> AttachmentTableJSON(ViewJSON &json, yyjson_mut_val *root, AttachedTable &attached) {
	auto table_info = json.Object();
	auto fields = json.Array();
	auto &table = attached.table;
	auto &schema = table.schema.Cast<DuckLakeSchemaEntry>();
	json.Add(root, "table", table_info);
	json.Number(root, "snapshot_id", attached.snapshot.snapshot_id);
	json.Text(table_info, "metadata_schema", attached.lake.MetadataSchemaName());
	json.Text(table_info, "schema_uuid", schema.GetSchemaUUID());
	json.Text(table_info, "table_uuid", table.GetTableUUID());
	json.Number(table_info, "table_id", table.GetTableId().index);
	json.Add(table_info, "field_ids", fields);
	vector<FieldIndex> result;
	for (auto name : {"id", "embedding", "category", "payload"}) {
		auto field = DuckLakeVortexReadView::ResolveField(table, name).GetFieldIndex();
		yyjson_mut_arr_append(fields, yyjson_mut_uint(json.doc.get(), field.index));
		result.push_back(field);
	}
	return result;
}

void AttachmentFileJSON(ClientContext &context, ViewJSON &json, yyjson_mut_val *entry, const DuckLakeVortexSnapshotFile &source) {
	auto file_info = json.Object();
	auto deleted = json.Array();
	json.Add(entry, "file", file_info);
	json.Add(entry, "deleted_offsets", deleted);
	json.Number(file_info, "id", source.id.index);
	json.Text(file_info, "uri", AttachmentFilePath(context, source.file.path));
	json.Number(file_info, "rows", source.row_count);
	json.Number(file_info, "size", source.file.file_size_bytes);
	json.Number(file_info, "begin_snapshot", source.begin_snapshot);
	for (auto offset : source.deleted_offsets) {
		yyjson_mut_arr_append(deleted, yyjson_mut_uint(json.doc.get(), offset));
	}
}

vector<string> InlineColumns(AttachedTable &attached, const DuckLakeInlinedTableInfo &source,
                             const vector<FieldIndex> &fields) {
	auto table_id = attached.table.GetTableId();
	DuckLakeSnapshot schema_snapshot(
	    attached.lake.GetBeginSnapshotForSchemaVersion(table_id, source.schema_version, attached.transaction),
	    source.schema_version, 0, 0);
	auto entry = attached.lake.GetEntryById(attached.transaction, schema_snapshot, table_id);
	if (!entry) {
		throw InvalidInputException("Missing DuckLake T source schema");
	}
	auto &schema = entry->Cast<DuckLakeTableEntry>();
	vector<string> names;
	for (auto field : fields) {
		auto source_field = schema.GetFieldId(field);
		auto query_field = attached.table.GetFieldId(field);
		if (!source_field || !query_field || source_field->Type() != query_field->Type()) {
			throw InvalidInputException("DuckLake T source field changed: %llu", field.index);
		}
		names.push_back(DuckLakeUtil::SQLIdentifierToString(source_field->Name()));
	}
	return names;
}

string BoundedText(const string &column, idx_t bytes) {
	return StringUtil::Format("CASE WHEN octet_length(%s)<=%d THEN %s END", column, bytes, column);
}

string OversizeText(const string &column, idx_t bytes) {
	return StringUtil::Format("COALESCE(octet_length(%s)>%d, false)", column, bytes);
}
} // namespace

string DuckLakeVortexSearch::DescribeAttachment(ClientContext &context, Catalog &catalog, const string &schema_name,
                                                const string &table_name) try {
	auto attached = ResolveAttachment(context, catalog, schema_name, table_name);
	auto files = attached.transaction.GetMetadataManager().GetVortexSnapshotFiles(attached.table, attached.snapshot, 1);
	if (files.front().row_count < 65) {
		throw InvalidInputException("Publishing a static B source requires at least 65 rows");
	}
	ViewJSON json;
	auto root = json.Object();
	AttachmentTableJSON(json, root, attached);
	AttachmentFileJSON(context, json, root, files.front());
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

DuckLakeVortexAttachedQuery DuckLakeVortexSearch::CaptureAttachment(ClientContext &context, Catalog &catalog,
                                                                    const string &schema_name, const string &table_name,
                                                                    idx_t dimension) try {
	auto attached = ResolveAttachment(context, catalog, schema_name, table_name);
	auto &metadata = attached.transaction.GetMetadataManager();
	auto files = metadata.GetVortexSnapshotFiles(attached.table, attached.snapshot, 17);
	ViewJSON json;
	auto inventory = json.Object();
	auto fields = AttachmentTableJSON(json, inventory, attached);
	auto encoded_files = json.Array();
	json.Add(inventory, "files", encoded_files);
	auto &fs = FileSystem::GetFileSystem(context).Cast<OpenerFileSystem>();
	for (const auto &file : files) {
		fs.VerifyCanAccessFile(file.file.path);
		auto entry = json.Object();
		AttachmentFileJSON(context, json, entry, file);
		yyjson_mut_arr_append(encoded_files, entry);
	}

	DuckLakeVortexAttachedQuery query {attached.transaction, attached.snapshot, {}, {}, {}};
	ViewJSON tail;
	auto candidates = tail.Array();
	idx_t expected = 0, count = 0, bytes = 0;
	for (auto &source : metadata.ReadInlinedTableRegistry(attached.table.GetTableId(), attached.snapshot)) {
		auto visible = metadata.GetNetInlinedRowCount(source.table_name, attached.snapshot);
		if (visible == 0) {
			continue;
		}
		if (visible > MAX_T_ROWS - count || (count + visible) * dimension * sizeof(float) > MAX_T_BYTES) {
			throw InvalidInputException("DuckLake T exceeds its row or vector byte budget");
		}
		expected += visible;
		auto names = InlineColumns(attached, source, fields);
		query.tail_business_columns.emplace(source.table_name,
		                                    vector<string> {"row_id", names[0], BoundedText(names[3], 1024 * 1024),
		                                                    OversizeText(names[3], 1024 * 1024)});
		// PostgreSQL metadata stores the non-native FLOAT[] as serialized DuckDB list text.
		auto result =
		    metadata.ReadVortexInlineProjection(attached.snapshot, source.table_name,
		                                        {"row_id", BoundedText(names[1], dimension * 32 + 2),
		                                         BoundedText(names[2], 64 * 1024), OversizeText(names[2], 64 * 1024)},
		                                        visible + 1);
		if (result->HasError()) {
			result->ThrowError();
		}
		auto data = metadata.TransformInlinedData(
		    *result, {LogicalType::BIGINT, LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::BOOLEAN});
		for (auto &chunk : data->data->Chunks()) {
			for (idx_t row = 0; row < chunk.size(); row++) {
				if (context.IsInterrupted()) {
					throw InterruptException();
				}
				auto address = chunk.GetValue(0, row).GetValue<idx_t>();
				auto embedding = chunk.GetValue(1, row).CastAs(context, LogicalType::LIST(LogicalType::FLOAT));
				auto category = chunk.GetValue(2, row);
				if (embedding.IsNull() || ListValue::GetChildren(embedding).size() != dimension ||
				    chunk.GetValue(3, row).GetValue<bool>() || ++count > expected) {
					throw InvalidInputException("DuckLake T has invalid vectors, category or visibility");
				}
				bytes += 64 + dimension * sizeof(float) + (category.IsNull() ? 0 : StringValue::Get(category).size());
				if (bytes > MAX_T_BYTES) {
					throw InvalidInputException("DuckLake T exceeds its capture byte budget");
				}
				auto candidate = tail.Object();
				auto components = tail.Array();
				tail.Text(candidate, "source", source.table_name);
				tail.Number(candidate, "row_id", address);
				tail.NullableText(candidate, "category", category);
				for (auto &value : ListValue::GetChildren(embedding)) {
					if (value.IsNull() || !std::isfinite(value.GetValue<float>())) {
						throw InvalidInputException("DuckLake T requires finite non-NULL vector components");
					}
					yyjson_mut_arr_append(components, yyjson_mut_real(tail.doc.get(), value.GetValue<float>()));
				}
				tail.Add(candidate, "embedding", components);
				yyjson_mut_arr_append(candidates, candidate);
			}
		}
		if (count != expected) {
			throw TransactionException("DuckLake T rows disagree with snapshot visibility");
		}
	}
	query.tail = tail.Finish(candidates);
	if (query.tail.size() > MAX_T_BYTES) {
		throw InvalidInputException("DuckLake T exceeds its serialized byte budget");
	}
	json.Number(inventory, "tail_rows", count);
	json.Text(inventory, "tail_sha", vortex_detail::Hex(duckdb_mbedtls::MbedTlsWrapper::ComputeSha256Hash(query.tail)));
	query.inventory = json.Finish(inventory);
	if (context.IsInterrupted()) {
		throw InterruptException();
	}
	return query;
} catch (...) {
	if (context.IsInterrupted()) {
		throw InterruptException();
	}
	throw;
}

void DuckLakeVortexAttachedQuery::FetchTailBusiness(ClientContext &context, const DuckLakeVortexQueryOutput &result,
                                                    vector<vector<Value>> &rows) const try {
	map<string, map<idx_t, idx_t>> selected;
	for (idx_t rank = 0; rank < rows.size(); rank++) {
		DuckLakeVortexInlineRef address;
		if (ducklake_vortex_remote_inline_ref(&result, rank, &address)) {
			string source(reinterpret_cast<const char *>(address.source), address.source_len);
			if (!selected[source].emplace(address.row_id, rank).second) {
				throw InternalException("Duplicate DuckLake T ranked row");
			}
		}
	}
	if (selected.empty()) {
		return;
	}
	AttachedMetadataCancellation cancellation(context, transaction);
	cancellation.VerifyMetadata(transaction.GetCatalog());
	auto &metadata = transaction.GetMetadataManager();
	for (auto &group : selected) {
		auto columns = tail_business_columns.find(group.first);
		if (columns == tail_business_columns.end()) {
			throw InternalException("DuckLake T ranked source is outside the ReadView");
		}
		vector<idx_t> ids;
		for (const auto &row : group.second) {
			ids.push_back(row.first);
		}
		auto projected =
		    metadata.ReadVortexInlineProjection(snapshot, group.first, columns->second, ids.size() + 1, ids);
		if (projected->HasError()) {
			projected->ThrowError();
		}
		auto data = metadata.TransformInlinedData(
		    *projected, {LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::VARCHAR, LogicalType::BOOLEAN});
		for (auto &chunk : data->data->Chunks()) {
			for (idx_t row = 0; row < chunk.size(); row++) {
				auto rank = group.second.find(chunk.GetValue(0, row).GetValue<idx_t>());
				if (rank == group.second.end() || chunk.GetValue(3, row).GetValue<bool>()) {
					throw InvalidInputException(
					    "DuckLake T ranked row disagrees with the ReadView or exceeds its byte budget");
				}
				rows[rank->second][0] = chunk.GetValue(1, row);
				rows[rank->second][3] = chunk.GetValue(2, row);
				group.second.erase(rank);
			}
		}
		if (!group.second.empty()) {
			throw TransactionException("Missing DuckLake T ranked row in the captured snapshot");
		}
	}
	if (context.IsInterrupted()) {
		throw InterruptException();
	}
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
