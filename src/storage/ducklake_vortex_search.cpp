#include "storage/ducklake_vortex_search.hpp"
#include "storage/ducklake_vortex_control.hpp"
#include "storage/ducklake_vortex_remote_observer.hpp"
#include "duckdb/common/opener_file_system.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "common/ducklake_types.hpp"
#include "common/ducklake_util.hpp"
#include "common/ducklake_vortex_gc_io.hpp"
#include "common/ducklake_vortex_json.hpp"
#include "storage/ducklake_catalog.hpp"
#include "storage/ducklake_schema_entry.hpp"
#include "storage/ducklake_table_entry.hpp"
#include "storage/ducklake_transaction.hpp"
#include "storage/ducklake_vortex_index_catalog.hpp"
#include "duckdb/transaction/transaction_context.hpp"
#include "mbedtls_wrapper.hpp"

#include <algorithm>
#include <cmath>
#include <exception>

namespace duckdb {

bool DuckLakeVortexSearch::UsesPostgresMetadata(Catalog &catalog) {
	return catalog.GetCatalogType() == "ducklake" && catalog.Cast<DuckLakeCatalog>().HasPostgresMetadata();
}

namespace {
using namespace duckdb_yyjson;
using vortex_detail::ViewJSON;
constexpr idx_t MAX_T_ROWS = 1024;
constexpr idx_t MAX_T_BYTES = 4 * 1024 * 1024;
constexpr idx_t MAX_T_PAYLOAD_BYTES = 1024 * 1024;
// JSON decimal components and escaped category bytes can be wider than the admitted binary values.
constexpr idx_t MAX_T_SERIALIZED_BYTES = 8 * MAX_T_BYTES;
constexpr idx_t T_ROW_OVERHEAD_BYTES = 64;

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

struct NativeMetadataIdentity {
	idx_t database_oid;
	idx_t namespace_oid;
	idx_t data_file_oid;
	idx_t cleanup_queue_oid;
};

NativeMetadataIdentity VerifyAttachedMetadata(DuckLakeTransaction &transaction) {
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
	// Every capture also needs the inline registry and both file inventories. Check
	// their exact regclasses under the same locks, without adding uncached rows to
	// the schema cache signature. Physical inline tables still need individual checks.
	string inventory_policies;
	for (auto relation : {"ducklake_inlined_data_tables", "ducklake_data_file", "ducklake_delete_file"}) {
		auto name = schema_identifier + "." + DuckLakeUtil::SQLIdentifierToString(relation);
		qualified += " UNION ALL (SELECT 1 FROM " + name + " LIMIT 0)";
		inventory_policies += " OR pg_catalog.row_security_active(" + DuckLakeUtil::PostgresStringLiteral(name) +
		                      "::regclass)";
	}
	auto sql = Value(StringUtil::Format(R"(
WITH cached_relations AS (
    SELECT c.oid, n.oid AS schema_oid, c.relrowsecurity
    FROM pg_catalog.pg_class c
    JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
    WHERE n.nspname=%s AND c.relname IN (%s)
), lock_probe AS (%s), native_namespace AS (
    SELECT oid FROM pg_catalog.pg_namespace WHERE nspname=%s
)
SELECT pg_catalog.current_setting('transaction_isolation'),
       EXISTS (SELECT 1 FROM cached_relations c WHERE c.relrowsecurity AND pg_catalog.row_security_active(c.oid))%s,
       COALESCE((SELECT pg_catalog.string_agg(
           c.oid::text || ':' || a.attnum::text || ':' ||
           pg_catalog.has_column_privilege(c.oid,a.attnum,'SELECT')::text || ':' ||
           pg_catalog.has_schema_privilege(c.schema_oid,'USAGE')::text,
           ',' ORDER BY c.oid,a.attnum)
           FROM cached_relations c JOIN pg_catalog.pg_attribute a ON a.attrelid=c.oid
           WHERE a.attnum > 0 AND NOT a.attisdropped), '-') AS access_signature,
       (SELECT count(*) FROM lock_probe),
       (SELECT d.oid::bigint FROM pg_catalog.pg_database d WHERE d.datname=pg_catalog.current_database()) AS database_oid,
       (SELECT oid::bigint FROM native_namespace) AS namespace_oid,
       (SELECT c.oid::bigint FROM pg_catalog.pg_class c JOIN native_namespace n ON n.oid=c.relnamespace
        WHERE c.relname='ducklake_data_file' AND c.relkind='r') AS data_file_oid,
       (SELECT c.oid::bigint FROM pg_catalog.pg_class c JOIN native_namespace n ON n.oid=c.relnamespace
        WHERE c.relname='ducklake_files_scheduled_for_deletion' AND c.relkind='r') AS cleanup_queue_oid
	)", schema, names, qualified, schema, inventory_policies)).ToSQLString();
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
	for (idx_t column = 4; column < 8; column++) {
		if (chunk->GetValue(column, 0).IsNull()) {
			throw InvalidInputException("DUCKLAKE_NATIVE_METADATA_CHANGED");
		}
	}
	NativeMetadataIdentity identity {chunk->GetValue(4, 0).GetValue<idx_t>(),
	                                chunk->GetValue(5, 0).GetValue<idx_t>(),
	                                chunk->GetValue(6, 0).GetValue<idx_t>(),
	                                chunk->GetValue(7, 0).GetValue<idx_t>()};
	// A changed grant signature misses the verified schema cache and forces the normal
	// PostgreSQL projections to be checked again, including column-level grants.
	transaction.MarkPostgresCaptureVerified(chunk->GetValue(2, 0).GetValue<string>());
	return identity;
}

class AttachedMetadataScope {
public:
	explicit AttachedMetadataScope(DuckLakeTransaction &transaction_p)
	    : transaction(transaction_p), identity(VerifyAttachedMetadata(transaction)) {
	}

	const NativeMetadataIdentity &Identity() const {
		return identity;
	}
	~AttachedMetadataScope() {
		transaction.ClearPostgresCaptureVerification();
	}

private:
	DuckLakeTransaction &transaction;
	NativeMetadataIdentity identity;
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
	unique_ptr<DuckLakeVortexCollectionLock::Key> capture;
	unique_ptr<AttachedMetadataScope> verification;
	vector<DuckLakeInlinedTableInfo> inlined_tables;

	void CheckLocalChanges() const {
		if (transaction.HasAnyLocalChanges(table.GetTableId())) {
			throw InvalidInputException("UNCOVERED_STATIC_B_ROWS: attached table has uncommitted changes");
		}
	}
};

AttachedTable ResolveAttachment(ClientContext &context, Catalog &catalog, const string &schema_name,
                                const string &table_name, DuckLakeVortexRemoteStageObserver *stages) {
	if (!DuckLakeVortexSearch::UsesPostgresMetadata(catalog) || !context.transaction.IsAutoCommit()) {
		throw InvalidInputException("Vortex attachments require PostgreSQL DuckLake metadata and autocommit");
	}
	auto &lake = catalog.Cast<DuckLakeCatalog>();
	auto capture = LockAttachedCapture(context);
	auto &transaction = DuckLakeTransaction::Get(context, lake);
	if (stages) {
		stages->Mark("capture_preflight");
	}
	auto verification = make_uniq<AttachedMetadataScope>(transaction);
	if (stages) {
		stages->Mark("capture_snapshot");
	}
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
	AttachedTable attached {lake, transaction, table, snapshot, std::move(capture), std::move(verification), {}};
	attached.CheckLocalChanges();
	attached.inlined_tables = transaction.GetMetadataManager().ReadVortexInlineTableRegistry(table.GetTableId(), snapshot);
	return attached;
}

vector<FieldIndex> AttachmentTableJSON(ViewJSON &json, yyjson_mut_val *root, AttachedTable &attached) {
	auto table_info = json.Object();
	auto fields = json.Array();
	auto &table = attached.table;
	auto &schema = table.schema.Cast<DuckLakeSchemaEntry>();
	json.Add(root, "table", table_info);
	json.Number(root, "snapshot_id", attached.snapshot.snapshot_id);
	json.Text(table_info, "metadata_schema", attached.lake.MetadataSchemaName());
	auto metadata_identity = json.Object();
	auto &identity = attached.verification->Identity();
	json.Add(table_info, "metadata_identity", metadata_identity);
	json.Number(metadata_identity, "database_oid", identity.database_oid);
	json.Number(metadata_identity, "namespace_oid", identity.namespace_oid);
	json.Number(metadata_identity, "data_file_oid", identity.data_file_oid);
	json.Number(metadata_identity, "cleanup_queue_oid", identity.cleanup_queue_oid);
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

struct TailColumns {
	vector<string> names;
	LogicalType id_type;
	LogicalType embedding_type;
};

// A stable field ID's committed schema evolution was already validated
// at each DDL step. A one-step common-type check is not transitive (e.g.
// BOOLEAN -> INTEGER -> FLOAT). As for ordinary DuckLake scans, read the
// original numerical type and let DuckDB cast it to the current type.
bool IsHistoricalInlineNumber(const LogicalType &source) {
	return source.IsNumeric() || source.id() == LogicalTypeId::BOOLEAN;
}

TailColumns InlineColumns(AttachedTable &attached, const DuckLakeInlinedTableInfo &source,
                         const vector<FieldIndex> &fields) {
	auto table_id = attached.table.GetTableId();
	auto columns = attached.transaction.GetMetadataManager().ReadVortexInlineColumns(
	    table_id, source.schema_version, attached.snapshot, fields);
	TailColumns projection {{}, LogicalType::BIGINT, LogicalType::LIST(LogicalType::FLOAT)};
	for (idx_t index = 0; index < fields.size(); index++) {
		auto field = fields[index];
		const auto source_field = std::find_if(columns.begin(), columns.end(),
		                                       [field](const DuckLakeColumnInfo &column) { return column.id == field; });
		auto query_field = attached.table.GetFieldId(field);
		if (!query_field) {
			throw InvalidInputException("DuckLake T source field changed: %llu", field.index);
		}
		if (source_field == columns.end()) {
			// An empty identifier denotes a field added after this layout.
			// Keep its typed initial default separate from PostgreSQL SQL text.
			projection.names.emplace_back();
			continue;
		}
		auto type = DuckLakeTypes::FromString(source_field->type);
		if (type.id() == LogicalTypeId::LIST && !source_field->children.empty()) {
			type = LogicalType::LIST(DuckLakeTypes::FromString(source_field->children.front().type));
		}
		const auto &target = query_field->Type();
		if (type != target) {
			const bool historical_id = index == 0 && IsHistoricalInlineNumber(type);
			const bool historical_vector = index == 1 && type.id() == LogicalTypeId::LIST &&
			                               IsHistoricalInlineNumber(ListType::GetChildType(type));
			if (!historical_id && !historical_vector) {
				throw InvalidInputException("DuckLake T source field type changed: %llu", field.index);
			}
		}
		if (index == 0) {
			projection.id_type = type;
		} else if (index == 1) {
			projection.embedding_type = type;
		}
		// Use the same identifier spelling as the inline table DDL.
		projection.names.push_back(StringUtil::Format("%s", SQLIdentifier(source_field->name)));
	}
	return projection;
}

string BoundedText(const string &column, idx_t bytes) {
	return StringUtil::Format("CASE WHEN octet_length(%s)<=%d THEN %s END", column, bytes, column);
}

string OversizeText(const string &column, idx_t bytes) {
	return StringUtil::Format("COALESCE(octet_length(%s)>%d, false)", column, bytes);
}

bool IsInlineText(const LogicalType &type) {
	// postgres_query can return the text representation as BLOB; the
	// metadata manager only reinterprets BLOB to VARCHAR, never numerics.
	return type.id() == LogicalTypeId::VARCHAR || type.id() == LogicalTypeId::BLOB;
}
} // namespace

string DuckLakeVortexSearch::DescribeAttachment(ClientContext &context, Catalog &catalog, const string &schema_name,
                                                const string &table_name) try {
	auto attached = ResolveAttachment(context, catalog, schema_name, table_name, nullptr);
	auto files = attached.transaction.GetMetadataManager().GetVortexSnapshotFiles(attached.table, attached.snapshot, 1);
	if (files.front().row_count < 65) {
		throw InvalidInputException("Publishing a static B source requires at least 65 rows");
	}
	ViewJSON json;
	auto root = json.Object();
	AttachmentTableJSON(json, root, attached);
	AttachmentFileJSON(context, json, root, files.front());
	attached.CheckLocalChanges();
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

DuckLakeVortexAttachedQuery DuckLakeVortexSearch::CaptureAttachment(
    ClientContext &context, Catalog &catalog, const string &schema_name, const string &table_name, idx_t dimension,
    DuckLakeVortexRemoteStageObserver *stages) try {
	auto attached = ResolveAttachment(context, catalog, schema_name, table_name, stages);
	if (stages) {
		stages->Mark("capture_files");
	}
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

	if (stages) {
		stages->Mark("capture_inline_admit");
	}
	DuckLakeVortexAttachedQuery query {attached.transaction, attached.snapshot, {}, {}, {},
	                                  Value(LogicalType::BIGINT), Value(LogicalType::VARCHAR), false};
	auto initial_default = [&](idx_t index) -> const Value & {
		return attached.table.GetFieldId(fields[index])->GetColumnData().initial_default;
	};
	const auto &initial_category = initial_default(2);
	const auto &initial_payload = initial_default(3);
	query.tail_initial_id = initial_default(0);
	query.tail_initial_payload_oversized =
	    !initial_payload.IsNull() && StringValue::Get(initial_payload).size() > MAX_T_PAYLOAD_BYTES;
	if (!query.tail_initial_payload_oversized) {
		query.tail_initial_payload = initial_payload;
	}
	struct TailSource {
		string table_name;
		TailColumns columns;
		idx_t rows;
	};
	vector<TailSource> admitted;
	const auto embedding_type = LogicalType::LIST(LogicalType::FLOAT);
	const auto vector_bytes = dimension * sizeof(float);
	idx_t admitted_rows = 0, bytes = 0;
	for (auto &source : attached.inlined_tables) {
		const auto remaining_rows = MAX_T_ROWS - admitted_rows;
		const auto remaining_bytes = MAX_T_BYTES - bytes;
		const auto visible =
		    metadata.ReadVortexInlineStats(attached.snapshot, source.table_name, remaining_rows + 1, "0").rows;
		if (visible == 0) {
			continue;
		}
		if (visible > remaining_rows || visible * (T_ROW_OVERHEAD_BYTES + vector_bytes) > remaining_bytes) {
			throw InvalidInputException("DuckLake T exceeds its row or vector byte budget");
		}
		auto columns = InlineColumns(attached, source, fields);
		auto &names = columns.names;
		// DuckLake does not support LIST initial defaults: a layout without
		// the vector field would supply NULL, which is not a valid T vector.
		if (names[1].empty()) {
			throw InvalidInputException("DuckLake T has invalid vectors or visibility");
		}
		// Admit projected PostgreSQL bytes and decoded vectors before fetching
		// candidates. Missing category comes from the typed default in memory,
		// so bill its length for every row without embedding its text in SQL.
		string category_bytes;
		if (names[2].empty()) {
			auto default_bytes = initial_category.IsNull() ? 0 : StringValue::Get(initial_category).size();
			if (default_bytes > remaining_bytes / visible) {
				throw InvalidInputException("DuckLake T exceeds its capture byte budget");
			}
			category_bytes = to_string(default_bytes);
		} else {
			category_bytes = StringUtil::Format("COALESCE(octet_length(%s), 0)", names[2]);
		}
		// A historical numerical vector is first parsed at its stored type,
		// then widened exactly as an ordinary DuckLake scan would do.
		const auto source_vector_bytes = columns.embedding_type == embedding_type
		                                     ? 0
		                                     : dimension * GetTypeIdSize(ListType::GetChildType(columns.embedding_type).InternalType());
		auto row_bytes = StringUtil::Format("GREATEST(COALESCE(octet_length(%s), 0), %llu)::bigint"
		                                   " + %s + %llu + %llu",
		                                   names[1], vector_bytes, category_bytes, T_ROW_OVERHEAD_BYTES,
		                                   source_vector_bytes);
		auto stats = metadata.ReadVortexInlineStats(attached.snapshot, source.table_name, visible + 1, row_bytes);
		if (stats.rows != visible) {
			throw TransactionException("DuckLake T rows disagree with snapshot visibility");
		}
		if (stats.bytes > remaining_bytes) {
			throw InvalidInputException("DuckLake T exceeds its capture byte budget");
		}
		bytes += stats.bytes;
		admitted_rows += visible;
		admitted.push_back({source.table_name, std::move(columns), visible});
	}

	if (stages) {
		stages->Mark("capture_inline_read");
	}
	ViewJSON tail;
	auto candidates = tail.Array();
	idx_t count = 0, expected = 0;
	for (auto &source : admitted) {
		auto &names = source.columns.names;
		expected += source.rows;
		const bool default_id = names[0].empty();
		const bool default_payload = names[3].empty();
		query.tail_business_columns.emplace(
		    source.table_name,
		    DuckLakeVortexTailBusiness {{"row_id", default_id ? "NULL::bigint" : names[0],
		                                 default_payload ? "NULL::text" : BoundedText(names[3], MAX_T_PAYLOAD_BYTES),
		                                 default_payload ? "false" : OversizeText(names[3], MAX_T_PAYLOAD_BYTES)},
		                                source.columns.id_type, default_id, default_payload});
		// PostgreSQL stores LISTs as serialized DuckDB text. Older numeric
		// types (e.g. decimals) can use a wider textual value than FLOAT.
		const auto component_text_bytes = source.columns.embedding_type == embedding_type ? 32 : 64;
		auto result = metadata.ReadVortexInlineProjection(
		    attached.snapshot, source.table_name,
		    {"row_id", BoundedText(names[1], dimension * component_text_bytes + 2),
		     names[2].empty() ? "NULL::text" : names[2]},
		    source.rows + 1);
		if (result->HasError()) {
			result->ThrowError();
		}
		if (result->types.size() != 3 || result->types[0] != LogicalType::BIGINT ||
		    !IsInlineText(result->types[1]) || !IsInlineText(result->types[2])) {
			throw InvalidInputException("DuckLake T candidate projection types disagree with the physical layout");
		}
		auto data =
		    metadata.TransformInlinedData(*result, {LogicalType::BIGINT, LogicalType::VARCHAR, LogicalType::VARCHAR});
		for (auto &chunk : data->data->Chunks()) {
			for (idx_t row = 0; row < chunk.size(); row++) {
				if (context.IsInterrupted()) {
					throw InterruptException();
				}
				auto address = chunk.GetValue(0, row).GetValue<idx_t>();
				auto embedding = chunk.GetValue(1, row).CastAs(context, source.columns.embedding_type);
				if (source.columns.embedding_type != embedding_type) {
					embedding = embedding.CastAs(context, embedding_type);
				}
				auto category = names[2].empty() ? initial_category : chunk.GetValue(2, row);
				if (embedding.IsNull() || ListValue::GetChildren(embedding).size() != dimension || ++count > expected) {
					throw InvalidInputException("DuckLake T has invalid vectors or visibility");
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
	if (stages) {
		stages->Mark("capture_encode");
	}
	query.tail = tail.Finish(candidates);
	if (query.tail.size() > MAX_T_SERIALIZED_BYTES) {
		throw InvalidInputException("DuckLake T exceeds its serialized byte budget");
	}
	json.Number(inventory, "tail_rows", count);
	json.Text(inventory, "tail_sha", vortex_detail::Hex(duckdb_mbedtls::MbedTlsWrapper::ComputeSha256Hash(query.tail)));
	query.inventory = json.Finish(inventory);
	attached.CheckLocalChanges();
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
                                                    vector<vector<Value>> &rows, const std::function<void()> &authorize) const try {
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
	authorize();
	auto capture = LockAttachedCapture(context);
	AttachedMetadataScope verification(transaction);
	auto &metadata = transaction.GetMetadataManager();
	for (auto &group : selected) {
		auto columns = tail_business_columns.find(group.first);
		if (columns == tail_business_columns.end()) {
			throw InternalException("DuckLake T ranked source is outside the ReadView");
		}
		const auto &projection = columns->second;
		if (projection.uses_initial_payload && tail_initial_payload_oversized) {
			throw InvalidInputException("DuckLake T ranked row disagrees with the ReadView or exceeds its byte budget");
		}
		vector<idx_t> ids;
		for (const auto &row : group.second) {
			ids.push_back(row.first);
		}
		auto projected =
		    metadata.ReadVortexInlineProjection(snapshot, group.first, projection.columns, ids.size() + 1, ids);
		if (projected->HasError()) {
			projected->ThrowError();
		}
		if (projected->types.size() != 4 || projected->types[0] != LogicalType::BIGINT ||
		    !IsInlineText(projected->types[2]) || projected->types[3] != LogicalType::BOOLEAN) {
			throw InvalidInputException("DuckLake T ranked projection types disagree with the physical layout");
		}
		// Preserve the actual PostgreSQL physical ID width. TransformInlinedData
		// reinterprets only text; treating a historical INTEGER vector as
		// BIGINT here would read the wrong adjacent physical slots. The logical
		// widening is done below, after reading each value at its original type.
		auto projected_id_type = projected->types[1];
		if (IsInlineText(projected_id_type)) {
			projected_id_type = LogicalType::VARCHAR;
		} else if (!projected_id_type.IsNumeric() && projected_id_type.id() != LogicalTypeId::BOOLEAN) {
			throw InvalidInputException("DuckLake T ranked ID projection is not numeric or its text representation");
		}
		auto data = metadata.TransformInlinedData(
		    *projected, {LogicalType::BIGINT, projected_id_type, LogicalType::VARCHAR, LogicalType::BOOLEAN});
		for (auto &chunk : data->data->Chunks()) {
			for (idx_t row = 0; row < chunk.size(); row++) {
				auto rank = group.second.find(chunk.GetValue(0, row).GetValue<idx_t>());
				if (rank == group.second.end() || chunk.GetValue(3, row).GetValue<bool>()) {
					throw InvalidInputException(
					    "DuckLake T ranked row disagrees with the ReadView or exceeds its byte budget");
				}
				if (projection.uses_initial_id) {
					rows[rank->second][0] = tail_initial_id;
				} else {
					auto id = chunk.GetValue(1, row);
					if (id.type() != projection.id_source_type) {
						id = id.CastAs(context, projection.id_source_type);
					}
					rows[rank->second][0] = id.type() == LogicalType::BIGINT ? id : id.CastAs(context, LogicalType::BIGINT);
				}
				rows[rank->second][3] = projection.uses_initial_payload ? tail_initial_payload : chunk.GetValue(2, row);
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
