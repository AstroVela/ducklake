#include "storage/ducklake_vortex_search.hpp"
#include "storage/ducklake_vortex_control.hpp"
#include "duckdb/common/opener_file_system.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "common/ducklake_util.hpp"
#include "common/ducklake_vortex_gc_io.hpp"
#include "common/ducklake_vortex_json.hpp"
#include "storage/ducklake_catalog.hpp"
#include "storage/ducklake_schema_entry.hpp"
#include "storage/ducklake_table_entry.hpp"
#include "storage/ducklake_transaction.hpp"
#include "storage/ducklake_vortex_index_catalog.hpp"
#include "duckdb/transaction/transaction_context.hpp"

#include <cmath>
#include <exception>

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

void VerifyAttachedMetadata(DuckLakeTransaction &transaction) {
	auto &catalog = transaction.GetCatalog();
	auto alias = Value(catalog.MetadataDatabaseName()).ToSQLString();
	auto schema = DuckLakeUtil::PostgresStringLiteral(catalog.MetadataSchemaName());
	auto schema_identifier = DuckLakeUtil::SQLIdentifierToString(catalog.MetadataSchemaName());
	// The snapshot and schema-cache relations are the ones read by BuildCatalogForSnapshot.
	// A zero-row SELECT acquires AccessShareLock on each relation in this PostgreSQL snapshot
	// before checking its row policies. We never change row_security on the shared session.
	const char *relations[] = {"ducklake_snapshot", "ducklake_schema", "ducklake_table", "ducklake_column",
	                           "ducklake_tag", "ducklake_column_tag", "ducklake_view", "ducklake_partition_info",
	                           "ducklake_partition_column", "ducklake_sort_info", "ducklake_sort_expression",
	                           "ducklake_macro", "ducklake_macro_impl", "ducklake_macro_parameters"};
	string names, qualified;
	for (auto relation : relations) {
		if (!names.empty()) {
			names += ", ";
			qualified += " UNION ALL ";
		}
		names += DuckLakeUtil::PostgresStringLiteral(relation);
		qualified += "(SELECT 1 FROM " + schema_identifier + "." + DuckLakeUtil::SQLIdentifierToString(relation) +
		             " LIMIT 0)";
	}
	auto sql = Value(StringUtil::Format(R"(
WITH cached_relations AS (
    SELECT c.oid, n.oid AS schema_oid, c.relrowsecurity
    FROM pg_catalog.pg_class c
    JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
    WHERE n.nspname=%s AND c.relname IN (%s)
), lock_probe AS (%s)
SELECT pg_catalog.current_setting('transaction_isolation'),
       EXISTS (SELECT 1 FROM cached_relations c WHERE c.relrowsecurity AND pg_catalog.row_security_active(c.oid)),
       COALESCE((SELECT pg_catalog.string_agg(
           c.oid::text || ':' || a.attnum::text || ':' ||
           pg_catalog.has_column_privilege(c.oid,a.attnum,'SELECT')::text || ':' ||
           pg_catalog.has_schema_privilege(c.schema_oid,'USAGE')::text,
           ',' ORDER BY c.oid,a.attnum)
           FROM cached_relations c JOIN pg_catalog.pg_attribute a ON a.attrelid=c.oid
           WHERE a.attnum > 0 AND NOT a.attisdropped), '-') AS access_signature,
       (SELECT count(*) FROM lock_probe)
	)", schema, names, qualified)).ToSQLString();
	auto result = transaction.ExecuteRaw(StringUtil::Format("SELECT * FROM postgres_query(%s, %s)", alias, sql));
	if (result->HasError()) {
		result->ThrowError();
	}
	auto chunk = result->Fetch();
	if (!chunk || chunk->size() != 1) {
		throw InternalException("Invalid PostgreSQL metadata preflight result");
	}
	auto isolation = chunk->GetValue(0, 0).GetValue<string>();
	if (isolation != "repeatable read" && isolation != "serializable") {
		throw InvalidInputException("Vortex attachments require repeatable read or serializable PostgreSQL metadata");
	}
	if (chunk->GetValue(1, 0).GetValue<bool>()) {
		throw InvalidInputException("Vortex attachments require unfiltered DuckLake metadata");
	}
	// A changed grant signature misses the verified schema cache and forces the normal
	// PostgreSQL projections to be checked again, including column-level grants.
	transaction.MarkPostgresCaptureVerified(chunk->GetValue(2, 0).GetValue<string>());
}

class AttachedMetadataScope {
public:
	explicit AttachedMetadataScope(DuckLakeTransaction &transaction_p) : transaction(transaction_p) {
		VerifyAttachedMetadata(transaction);
	}
	~AttachedMetadataScope() {
		transaction.ClearPostgresCaptureVerification();
	}

private:
	DuckLakeTransaction &transaction;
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
	auto capture = LockAttachedCapture(context);
	auto &transaction = DuckLakeTransaction::Get(context, lake);
	AttachedMetadataScope verification(transaction);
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
	auto check_local_changes = [&] {
		if (transaction.HasAnyLocalChanges(table.GetTableId())) {
			throw InvalidInputException("UNCOVERED_STATIC_B_ROWS: attached table has uncommitted changes");
		}
	};
	check_local_changes();
	auto &metadata = transaction.GetMetadataManager();
	for (auto &inlined : metadata.ReadVortexInlineTableRegistry(table.GetTableId(), snapshot)) {
		auto result = metadata.QueryVisibleVortexRelation(snapshot, inlined.table_name, "1 AS visible", " LIMIT 1");
		if (result->HasError()) {
			result->GetErrorObject().Throw("Failed to read DuckLake static Vortex inline visibility: ");
		}
		auto chunk = result->Fetch();
		if (chunk && chunk->size()) {
			throw InvalidInputException("UNCOVERED_STATIC_B_ROWS: attached table requires committed file-backed rows");
		}
	}
	auto source = metadata.GetVortexStaticSource(table, snapshot);
	check_local_changes();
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
