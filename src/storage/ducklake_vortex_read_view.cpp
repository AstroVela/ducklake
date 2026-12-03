#include "storage/ducklake_vortex_read_view.hpp"

#include "duckdb/catalog/entry_lookup_info.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/parser/keyword_helper.hpp"
#include "duckdb/transaction/transaction_context.hpp"
#include "storage/ducklake_catalog.hpp"
#include "storage/ducklake_table_entry.hpp"
#include "storage/ducklake_transaction.hpp"
#include "mbedtls_wrapper.hpp"
#include "common/ducklake_vortex_json.hpp"
#include "storage/ducklake_vortex_index_catalog.hpp"
#include "storage/ducklake_vortex_source_retention.hpp"

#include <algorithm>
#include <cmath>
#include <memory>
#include <set>

namespace duckdb {

using namespace duckdb_yyjson;
using namespace vortex_detail;

namespace {

constexpr const char *READ_CAPTURE = "ducklake_vortex_read_capture";

struct ReadCaptureContext final : public ClientContextState {
	unique_ptr<DuckLakeVortexCollectionLock::Key> source_pin;
};

yyjson_mut_val *Business(ViewJSON &json, const vector<Value> &values, uint32_t dimension) {
	auto row = json.Object();
	if (values[0].IsNull()) {
		json.Add(row, "id", yyjson_mut_null(json.doc.get()));
	} else {
		json.Add(row, "id", yyjson_mut_sint(json.doc.get(), values[0].GetValue<int64_t>()));
	}
	if (values[1].IsNull() || ListValue::GetChildren(values[1]).size() != dimension) {
		throw InvalidInputException("Read view vector dimension or NULL list mismatch");
	}
	auto embedding = json.Array();
	for (auto &component : ListValue::GetChildren(values[1])) {
		if (component.IsNull() || !std::isfinite(component.GetValue<float>())) {
			throw InvalidInputException("Read view vectors require finite non-NULL components");
		}
		yyjson_mut_arr_append(embedding, yyjson_mut_real(json.doc.get(), component.GetValue<float>()));
	}
	json.Add(row, "embedding", embedding);
	json.NullableText(row, "category", values[2]);
	json.NullableText(row, "payload", values[3]);
	return row;
}

} // namespace

DuckLakeVortexReadCaptureScope::DuckLakeVortexReadCaptureScope(ClientContext &context_p, bool pin_sources)
    : context(context_p) {
	auto state = context.registered_state->GetOrCreate<ReadCaptureContext>(READ_CAPTURE);
	if (pin_sources) {
		// Admission is held at registration. Keep physical sources alive across SQL aliases
		// while allowing the scheduled worker to take publication before capture.
		state->source_pin = DuckLakeVortexSourceRetention::TransactionGate().GetSharedLock([&] {
			if (context.IsInterrupted()) {
				throw InterruptException();
			}
		});
	}
}

DuckLakeVortexReadCaptureScope::~DuckLakeVortexReadCaptureScope() {
	context.registered_state->Remove(READ_CAPTURE);
}

DuckLakeVortexCollectionLock &DuckLakeVortexReadView::AdmissionLock() {
	static DuckLakeVortexCollectionLock lock;
	return lock;
}

bool DuckLakeVortexReadView::IsCapturing(ClientContext &context) {
	return bool(context.registered_state->Get<ReadCaptureContext>(READ_CAPTURE));
}

const DuckLakeFieldId &DuckLakeVortexReadView::ResolveField(DuckLakeTableEntry &table, const string &name) {
	auto &field = table.GetFieldId(vector<string> {name});
	auto expected = name == "id"          ? LogicalType::BIGINT
	                : name == "embedding" ? LogicalType::LIST(LogicalType::FLOAT)
	                                      : LogicalType::VARCHAR;
	if (field.Type() != expected) {
		throw InvalidInputException("Native read view field type mismatch: %s", name);
	}
	return field;
}

static DuckLakeVortexReadView AcquireView(Connection &reader, const DuckLakeVortexViewOptions &options,
                                          const std::function<void(const string &)> &observe,
                                          optional_ptr<ClientContext> owner, bool oracle_rows, bool build_files = false,
                                          optional_ptr<const DuckLakeVortexCatalogIdentity> identity = nullptr) {
	const bool invalid_dimension =
	    options.index_name.empty() ? options.dimension == 0 || options.dimension > 4096 : options.dimension != 0;
	if (invalid_dimension || options.max_source_bytes == 0 || options.max_source_bytes > 64 * 1024 * 1024 ||
	    options.max_rows == 0 || options.max_rows > 100000) {
		throw InvalidInputException("Invalid native Vortex read view budgets or dimension");
	}
	const auto scheduled = options.pinned_snapshot.IsValid();
	shared_ptr<ReadCaptureContext> scheduled_capture;
	if (scheduled) {
		scheduled_capture = reader.context->registered_state->Get<ReadCaptureContext>(READ_CAPTURE);
	}
	if (scheduled != reader.context->transaction.HasActiveTransaction() ||
	    (scheduled && (!scheduled_capture || !scheduled_capture->source_pin))) {
		throw InvalidInputException(scheduled ? "Scheduled Vortex ReadView requires its pinned transaction"
		                                     : "Read view acquisition requires an idle dedicated connection");
	}
	auto interrupt = [&] {
		if (reader.context->IsInterrupted() || (owner && owner->IsInterrupted())) {
			throw InterruptException();
		}
	};
	auto checkpoint = [&](const string &stage) {
		if (observe) {
			observe(stage);
		}
		interrupt();
	};
	unique_ptr<DuckLakeVortexCollectionLock::Key> generation_guard;
	if (!options.index_name.empty() && !build_files) {
		generation_guard = DuckLakeVortexIndex::CollectionLock().GetSharedLock(interrupt);
	}
	const auto binding = identity ? *identity
	                              : DuckLakeVortexIndex::ResolveCatalog(*reader.context, options.catalog, false,
	                                                                    "Native Vortex read view");
	unique_ptr<DuckLakeVortexCollectionLock::Key> guard;
	unique_ptr<DuckLakeVortexReadCaptureScope> capture;
	if (!scheduled) {
		checkpoint("before_source_admission");
		// BEGIN can start DuckLake transactions eagerly on every attached catalog.
		guard = DuckLakeVortexReadView::AdmissionLock().GetSharedLock(interrupt);
		capture = make_uniq<DuckLakeVortexReadCaptureScope>(*reader.context);
	}
	try {
		if (!scheduled) {
			reader.BeginTransaction();
		}
		auto &resolved = Catalog::GetCatalog(*reader.context, options.catalog);
		if (resolved.GetAttached().oid != binding.lake_oid) {
			throw TransactionException("Vortex catalog attachment changed");
		}
		if (resolved.GetCatalogType() != "ducklake") {
			throw InvalidInputException("Native Vortex read views require an attached DuckLake catalog");
		}
		auto &catalog = resolved.Cast<DuckLakeCatalog>();
		if (!catalog.MetadataType().empty() && catalog.MetadataType() != "duckdb") {
			throw InvalidInputException("Native Vortex read views require DuckDB metadata");
		}
		auto &transaction = DuckLakeTransaction::Get(*reader.context, catalog);
		DuckLakeVortexIndex::CheckCatalogIdentity(transaction, binding);
		auto snapshot = transaction.GetSnapshot();
		if (scheduled && snapshot.snapshot_id != options.pinned_snapshot.GetIndex()) {
			throw TransactionException("Scheduled Vortex ReadView snapshot changed");
		}
		checkpoint("after_snapshot");
		EntryLookupInfo lookup(CatalogType::TABLE_ENTRY, options.table, QueryErrorContext());
		auto entry = catalog.GetEntry(*reader.context, options.schema, lookup, OnEntryNotFound::THROW_EXCEPTION);
		auto &table = entry->Cast<DuckLakeTableEntry>();
		if ((!options.expected_table_uuid.empty() && options.expected_table_uuid != table.GetTableUUID()) ||
		    (options.expected_field_id.IsValid() &&
		     options.expected_field_id.GetIndex() !=
		         table.GetFieldId(vector<string> {"embedding"}).GetFieldIndex().index)) {
			throw InvalidInputException("Vortex optimizer table or vector field identity changed");
		}
		unique_ptr<DuckLakeVortexIndex> index;
		auto dimension = options.dimension;
		if (!options.index_name.empty()) {
			index = make_uniq<DuckLakeVortexIndex>(DuckLakeVortexIndex::Lookup(transaction, table, options.index_name));
			dimension = index->dimension;
		}
#ifdef DUCKLAKE_ENABLE_VORTEX_DYNAMIC
		unique_ptr<DuckLakeVortexDynamicHead> dynamic_head;
		if (options.dynamic) {
			dynamic_head = make_uniq<DuckLakeVortexDynamicHead>(
			    DuckLakeVortexDynamic::BindQuery(transaction, table, snapshot.snapshot_id, dimension,
			                                    options.index_name));
		}
#endif
		if (build_files && options.unindexed_only && index->segments.size() >= DuckLakeVortexIndex::MAX_SEGMENTS) {
			throw InvalidInputException("RESOURCE_EXHAUSTED: Vortex segment count budget exceeded");
		}
		std::set<idx_t> merge_files;
		if (!options.merge_generations.empty()) {
			for (auto &file : index->SelectedFiles(options.merge_generations)) {
				merge_files.insert(file.id);
			}
		}
		ViewJSON json;
		auto admission = json.Object();
		if (index && !build_files && !options.dynamic) {
			auto record = index->ToJSON();
			std::unique_ptr<yyjson_doc, decltype(&yyjson_doc_free)> parsed(yyjson_read(record.data(), record.size(), 0),
			                                                               yyjson_doc_free);
			if (!parsed) {
				throw InvalidInputException("Invalid catalog index record");
			}
			json.Add(admission, "index", yyjson_val_mut_copy(json.doc.get(), yyjson_doc_get_root(parsed.get())));
		}
		json.Number(admission, "format_version", 1);
		auto mixed = json.Object();
		json.Number(mixed, "format_version", 1);
		auto captured = json.Object();
		if (build_files) {
			json.Add(admission, "capture", captured);
		} else {
			json.Add(admission, "capture", mixed);
			json.Add(mixed, "file_capture", captured);
		}
		json.Number(captured, "format_version", 1);
		json.Text(captured, "table_uuid", table.GetTableUUID());
		json.Number(captured, "snapshot_id", snapshot.snapshot_id);
		json.Number(captured, "schema_version", snapshot.schema_version);
		json.Number(captured, "dimension", dimension);
		auto business = json.Object();
		json.Add(captured, "business_fields", business);
		vector<pair<FieldIndex, LogicalType>> business_fields;
		for (auto &name : {"id", "embedding", "category", "payload"}) {
			auto &field = DuckLakeVortexReadView::ResolveField(table, name);
			json.Number(string(name) == "embedding" ? captured : business,
			            string(name) == "embedding" ? "field_id" : name, field.GetFieldIndex().index);
			business_fields.emplace_back(field.GetFieldIndex(), field.Type());
		}
		auto files = transaction.GetMetadataManager().GetExtendedFilesForTable(table, snapshot);
		std::sort(files.begin(), files.end(),
		          [](const DuckLakeFileListExtendedEntry &a, const DuckLakeFileListExtendedEntry &b) {
			          return a.file_id < b.file_id;
		          });
		checkpoint("after_inventory");
		auto inventory = json.Array();
		auto sources = json.Array();
		json.Add(captured, "files", inventory);
		if (oracle_rows) {
			json.Add(admission, "sources", sources);
		}
		map<string, idx_t> by_path;
		DuckLakeVortexReadView result;
		result.generation_guard = std::move(generation_guard);
#ifdef DUCKLAKE_ENABLE_VORTEX_DYNAMIC
		result.dynamic_head = std::move(dynamic_head);
#endif
		result.snapshot_id = snapshot.snapshot_id;
		auto &fs = FileSystem::GetFileSystem(*reader.context);
		result.managed_data_path = fs.ExpandPath(catalog.DataPath());
		idx_t physical_rows = 0, selected_rows = 0, inventory_bytes = 0;
		vector<DuckLakeVortexIndexFile> identities;
		const auto row_limit = MinValue<idx_t>(options.max_rows, 64 * 1024 * 1024 / sizeof(float) / dimension);
		for (auto &file : files) {
			if (file.data_type != DuckLakeDataType::DATA_FILE) {
				continue;
			}
			if (file.file.data_format != DataFileFormat::VORTEX || !file.file.encryption_key.empty()) {
				throw InvalidInputException("Native read views require unencrypted Vortex files");
			}
			if (file.row_count > row_limit - physical_rows) {
				throw InvalidInputException("Read view physical row budget exceeded");
			}
			physical_rows += file.row_count;
			if (file.file.file_size_bytes > options.max_source_bytes - inventory_bytes) {
				throw InvalidInputException("Read view source byte budget exceeded");
			}
			inventory_bytes += file.file.file_size_bytes;
			if (options.unindexed_only || !options.merge_generations.empty()) {
				auto covered =
				    std::find_if(index->files.begin(), index->files.end(),
				                 [&](const DuckLakeVortexIndexFile &old) { return old.id == file.file_id.index; });
				if ((options.unindexed_only && covered != index->files.end()) ||
				    (!options.merge_generations.empty() && !merge_files.count(file.file_id.index))) {
					if (covered != index->files.end()) {
						if (covered->uri != file.file.path || covered->row_count != file.row_count) {
							throw InvalidInputException("Referenced Vortex index file identity changed");
						}
						identities.push_back(*covered);
					}
					continue;
				}
			}
			selected_rows += file.row_count;
			auto handle = fs.OpenFile(file.file.path, FileFlags::FILE_FLAGS_READ);
			auto size = handle->GetFileSize();
			if (size < 0 || idx_t(size) != file.file.file_size_bytes ||
			    idx_t(size) > options.max_source_bytes - result.source_bytes) {
				throw InvalidInputException("Read view source byte budget or file size mismatch");
			}
			string bytes(idx_t(size), '\0');
			if (size) {
				handle->Read(&bytes[0], size, 0);
			}
			result.source_bytes += size;
			auto descriptor = json.Object();
			json.Number(descriptor, "id", file.file_id.index);
			json.Text(descriptor, "uri", file.file.path);
			auto version = "sha256:" + Hex(duckdb_mbedtls::MbedTlsWrapper::ComputeSha256Hash(bytes));
			json.Text(descriptor, "version", version);
			identities.push_back({file.file_id.index, file.file.path, version, file.row_count});
			json.Number(descriptor, "row_count", file.row_count);
			yyjson_mut_arr_append(inventory, descriptor);
			if (oracle_rows) {
				auto source = json.Object();
				json.Number(source, "file_id", file.file_id.index);
				json.Text(source, "hex", Hex(bytes));
				yyjson_mut_arr_append(sources, source);
			} else {
				result.sources.push_back({file.file_id.index, std::move(bytes)});
			}
			if (!by_path.emplace(file.file.path, file.file_id.index).second) {
				throw InvalidInputException("Duplicate native read view file path");
			}
			checkpoint("after_pin");
		}
		if (index && !options.dynamic) {
			index->ValidateCoverage(identities);
		}
		auto visible = json.Array();
		auto inlined = json.Array();
		json.Add(captured, "visible", visible);
		json.Add(mixed, "inline_rows", inlined);
		auto name = KeywordHelper::WriteOptionallyQuoted(options.catalog) + "." +
		            KeywordHelper::WriteOptionallyQuoted(options.schema) + "." +
		            KeywordHelper::WriteOptionallyQuoted(options.table);
		checkpoint("before_rows");

		if (build_files) {
			if (result.sources.empty()) {
				throw InvalidInputException("Vortex index build requires materialized Vortex files");
			}
			result.visible_rows = selected_rows;
		} else if (oracle_rows) {
			auto rows = reader.SendQuery(
			    "SELECT id, embedding, category, payload, filename, file_row_number, rowid FROM " + name +
			    " AT (VERSION => " + to_string(snapshot.snapshot_id) + ") LIMIT " + to_string(row_limit + 1));
			if (rows->HasError()) {
				rows->ThrowError();
			}
			ViewJSON oracle;
			auto expected = oracle.Array();
			idx_t business_bytes = 0;
			idx_t inline_bytes = 0;
			while (auto chunk = rows->Fetch()) {
				for (idx_t row_idx = 0; row_idx < chunk->size(); row_idx++) {
					checkpoint("row");
					if (++result.visible_rows > row_limit) {
						throw InvalidInputException("Read view visible row budget exceeded");
					}
					result.captured_business_rows++;
					vector<Value> values;
					for (idx_t col = 0; col < 4; col++) {
						values.push_back(chunk->GetValue(col, row_idx));
					}
					idx_t row_bytes = dimension * sizeof(float) + 64;
					for (idx_t col = 2; col < 4; col++) {
						if (!values[col].IsNull()) {
							row_bytes += StringValue::Get(values[col]).size();
						}
					}
					if (row_bytes > 64 * 1024 * 1024 - business_bytes) {
						throw InvalidInputException("Read view business byte budget exceeded");
					}
					business_bytes += row_bytes;
					auto filename = chunk->GetValue(4, row_idx).GetValue<string>();
					auto address = json.Object();
					auto oracle_address = oracle.Object();
					auto file = by_path.find(filename);
					if (file != by_path.end()) {
						auto offset = chunk->GetValue(5, row_idx).GetValue<idx_t>();
						json.Number(address, "file_id", file->second);
						json.Number(address, "row_offset", offset);
						yyjson_mut_arr_append(visible, address);
						oracle.Text(oracle_address, "kind", "file");
						oracle.Number(oracle_address, "file_id", file->second);
						oracle.Number(oracle_address, "row_offset", offset);
					} else if (StringUtil::StartsWith(filename, "ducklake_inlined_data_")) {
						if (row_bytes > 4 * 1024 * 1024 - inline_bytes) {
							throw InvalidInputException("Read view inline byte budget exceeded");
						}
						inline_bytes += row_bytes;
						json.Text(address, "kind", "inline");
						json.Text(address, "source", filename);
						json.Number(address, "row_id", chunk->GetValue(6, row_idx).GetValue<idx_t>());
						auto value = json.Object();
						json.Add(value, "row_ref", address);
						json.Add(value, "row", Business(json, values, dimension));
						yyjson_mut_arr_append(inlined, value);
						result.inline_rows++;
						oracle.Text(oracle_address, "kind", "inline");
						oracle.Text(oracle_address, "source", filename);
						oracle.Number(oracle_address, "row_id", chunk->GetValue(6, row_idx).GetValue<idx_t>());
					} else {
						throw InvalidInputException("Visible read view row is outside the native file inventory");
					}
					auto value = oracle.Object();
					oracle.Add(value, "row_ref", oracle_address);
					oracle.Add(value, "row", Business(oracle, values, dimension));
					yyjson_mut_arr_append(expected, value);
				}
			}
			result.rows_json = oracle.Finish(expected);
		} else {
			// QueryEnd releases catalog pins, so own the metadata needed after the visibility scan.
			auto table_id = table.GetTableId();
			auto inlined_tables = table.GetInlinedDataTables(transaction, snapshot);
			auto rows = reader.SendQuery("SELECT filename,file_row_number,rowid FROM " + name + " AT (VERSION => " +
			                             to_string(snapshot.snapshot_id) + ") LIMIT " + to_string(row_limit + 1));
			if (rows->HasError()) {
				rows->ThrowError();
			}
			map<string, set<idx_t>> inline_visible;
			while (auto chunk = rows->Fetch()) {
				for (idx_t r = 0; r < chunk->size(); r++) {
					checkpoint("row");
					if (++result.visible_rows > row_limit) {
						throw InvalidInputException("Read view visible row budget exceeded");
					}
					auto filename = chunk->GetValue(0, r).GetValue<string>();
					auto file = by_path.find(filename);
					if (file != by_path.end()) {
						auto address = json.Object();
						json.Number(address, "file_id", file->second);
						json.Number(address, "row_offset", chunk->GetValue(1, r).GetValue<idx_t>());
						yyjson_mut_arr_append(visible, address);
					} else if (StringUtil::StartsWith(filename, "ducklake_inlined_data_")) {
						if (!inline_visible[filename].insert(chunk->GetValue(2, r).GetValue<idx_t>()).second) {
							throw InvalidInputException("Duplicate visible inline row address");
						}
					} else {
						throw InvalidInputException("Visible read view row is outside the native file inventory");
					}
				}
			}
			rows.reset();
			checkpoint("after_visibility");
			idx_t inline_bytes = 0;
			for (auto &source : inline_visible) {
				// Resolve physical names using the source schema, as the native inlined reader does.
				auto source_table =
				    std::find_if(inlined_tables.begin(), inlined_tables.end(),
				                 [&](const DuckLakeInlinedTableInfo &info) { return info.table_name == source.first; });
				if (source_table == inlined_tables.end()) {
					throw InvalidInputException("Visible inline source is outside the native table inventory");
				}
				DuckLakeSnapshot source_snapshot(
				    catalog.GetBeginSnapshotForSchemaVersion(table_id, source_table->schema_version, transaction),
				    source_table->schema_version, 0, 0);
				auto source_entry = catalog.GetEntryById(transaction, source_snapshot, table_id);
				if (!source_entry) {
					throw InvalidInputException("Missing native inline source schema");
				}
				auto &source_schema = source_entry->Cast<DuckLakeTableEntry>();
				vector<string> projections;
				for (auto &field : business_fields) {
					auto source_field = source_schema.GetFieldId(field.first);
					if (!source_field || source_field->Type() != field.second) {
						throw InvalidInputException("Native inline source field mismatch: %llu", field.first.index);
					}
					projections.push_back(KeywordHelper::WriteOptionallyQuoted(source_field->Name()));
				}
				projections.push_back("row_id");
				// Business visibility still uses the query snapshot in the same metadata transaction.
				auto inlined_rows =
				    transaction.GetMetadataManager().ReadInlinedData(snapshot, source.first, projections);
				if (inlined_rows->HasError()) {
					inlined_rows->ThrowError();
				}
				while (auto chunk = inlined_rows->Fetch()) {
					for (idx_t r = 0; r < chunk->size(); r++) {
						checkpoint("inline_row");
						auto row_id = chunk->GetValue(4, r).GetValue<idx_t>();
						if (source.second.erase(row_id) != 1) {
							throw InvalidInputException("Inline visibility and business rows disagree");
						}
						vector<Value> values;
						for (idx_t col = 0; col < 4; col++) {
							values.push_back(chunk->GetValue(col, r));
						}
						idx_t row_bytes = dimension * sizeof(float) + 64;
						for (idx_t col = 2; col < 4; col++) {
							if (!values[col].IsNull()) {
								row_bytes += StringValue::Get(values[col]).size();
							}
						}
						if (row_bytes > 4 * 1024 * 1024 - inline_bytes) {
							throw InvalidInputException("Read view inline byte budget exceeded");
						}
						inline_bytes += row_bytes;
						auto address = json.Object();
						json.Text(address, "kind", "inline");
						json.Text(address, "source", source.first);
						json.Number(address, "row_id", row_id);
						auto value = json.Object();
						json.Add(value, "row_ref", address);
						json.Add(value, "row", Business(json, values, dimension));
						yyjson_mut_arr_append(inlined, value);
						result.inline_rows++;
						result.captured_business_rows++;
					}
				}
				if (!source.second.empty()) {
					throw InvalidInputException("Missing visible inline business row");
				}
			}
			checkpoint("after_inline");
		}

		checkpoint("before_publish");
		result.admission_json = json.Finish(admission);
		if (result.admission_json.size() > idx_t(oracle_rows ? 160 : 32) * 1024 * 1024) {
			throw InvalidInputException("Read view admission byte budget exceeded");
		}
		if (scheduled_capture) {
			// The view owns all source bytes and rows now. Release before ending the
			// transaction so a deferred collector can proceed when it wakes.
			scheduled_capture->source_pin.reset();
		}
		reader.Commit();
		return result;
	} catch (...) {
		if (reader.context->transaction.HasActiveTransaction()) {
			reader.Rollback();
		}
		throw;
	}
}

DuckLakeVortexReadView DuckLakeVortexReadView::Acquire(Connection &reader, const DuckLakeVortexViewOptions &options,
                                                       const std::function<void(const string &)> &observe,
                                                       optional_ptr<ClientContext> owner,
                                                       optional_ptr<const DuckLakeVortexCatalogIdentity> identity) {
	return AcquireView(reader, options, observe, owner, true, false, identity);
}
DuckLakeVortexReadView DuckLakeVortexReadView::AcquireQuery(Connection &reader,
                                                            const DuckLakeVortexViewOptions &options,
                                                            const std::function<void(const string &)> &observe,
                                                            optional_ptr<ClientContext> owner) {
	return AcquireView(reader, options, observe, owner, false);
}

DuckLakeVortexReadView DuckLakeVortexReadView::AcquireBuild(Connection &reader,
                                                            const DuckLakeVortexViewOptions &options,
                                                            const std::function<void(const string &)> &observe,
                                                            optional_ptr<ClientContext> owner,
                                                            const DuckLakeVortexCatalogIdentity &identity) {
	if ((options.unindexed_only || !options.merge_generations.empty()) != !options.index_name.empty() ||
	    (options.unindexed_only && !options.merge_generations.empty())) {
		throw InvalidInputException("Incremental/merge build capture requires a published index and one selection");
	}
	return AcquireView(reader, options, observe, owner, false, true, &identity);
}

} // namespace duckdb
