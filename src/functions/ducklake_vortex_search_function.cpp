#include "storage/ducklake_vortex_search.hpp"
#include "storage/ducklake_vortex_remote_observer.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/main/settings.hpp"

#include <cmath>
#include <cstring>

namespace duckdb {
struct VortexSearchBind : public TableFunctionData {
	DuckLakeVortexViewOptions options;
	DuckLakeVortexSearchRequest request;
	bool diagnostics = false;
};
struct VortexSearchState : public GlobalTableFunctionState {
	bool initialized = false;
	idx_t offset = 0;
	shared_ptr<DuckLakeVortexRemoteStageObserver> stages;
	vector<vector<Value>> rows;
	std::unique_ptr<DuckLakeVortexQueryOutput, decltype(&ducklake_vortex_query_free)> remote {
	    nullptr, ducklake_vortex_query_free};
};

static void CheckSearchArguments(TableFunctionBindInput &input) {
	for (auto &value : input.inputs) {
		if (value.IsNull()) {
			throw InvalidInputException("Vortex SQL search arguments cannot be NULL");
		}
	}
}

static DuckLakeVortexSearchRequest BindRequest(TableFunctionBindInput &input, idx_t query_index) {
	DuckLakeVortexSearchRequest request;
	auto &query = ListValue::GetChildren(input.inputs[query_index]);
	if (query.empty() || query.size() > 4096) {
		throw InvalidInputException("Vortex SQL query dimension must be between 1 and 4096");
	}
	for (auto &value : query) {
		if (value.IsNull() || !std::isfinite(value.GetValue<float>())) {
			throw InvalidInputException("Vortex SQL query requires finite non-NULL FLOAT components");
		}
		request.query.push_back(value.GetValue<float>());
	}
	auto k = input.inputs[query_index + 1].GetValue<int64_t>();
	if (k < 1 || k > 64) {
		throw InvalidInputException("Vortex SQL k must be between 1 and 64");
	}
	request.k = idx_t(k);
	auto category = input.named_parameters.find("category");
	if (category != input.named_parameters.end()) {
		if (category->second.IsNull()) {
			throw InvalidInputException("Vortex SQL category filter cannot be NULL");
		}
		request.filter_category = true;
		request.category = StringValue::Get(category->second);
		if (request.category.size() > 64 * 1024) {
			throw InvalidInputException("Vortex SQL category filter exceeds its byte budget");
		}
	}
	return request;
}

static void BindResult(vector<LogicalType> &types, vector<string> &names, bool diagnostics) {
	types = {LogicalType::BIGINT, LogicalType::LIST(LogicalType::FLOAT), LogicalType::VARCHAR, LogicalType::VARCHAR,
	         LogicalType::FLOAT};
	names = {"id", "embedding", "category", "payload", "distance"};
	if (diagnostics) {
		child_list_t<LogicalType> fields;
		for (idx_t i = 0; i < names.size(); i++) {
			fields.emplace_back(names[i], types[i]);
		}
		types = {LogicalType::VARCHAR, LogicalType::LIST(LogicalType::STRUCT(std::move(fields)))};
		names = {"diagnostics", "hits"};
	}
}

static unique_ptr<FunctionData> BindSearch(ClientContext &, TableFunctionBindInput &input, vector<LogicalType> &types,
                                          vector<string> &names) {
	CheckSearchArguments(input);
	auto data = make_uniq<VortexSearchBind>();
	data->options = {StringValue::Get(input.inputs[0]),
	                 StringValue::Get(input.inputs[1]),
	                 StringValue::Get(input.inputs[2]),
	                 0,
	                 64 * 1024 * 1024,
	                 100000,
	                 StringValue::Get(input.inputs[3])};
	if (data->options.index_name.empty()) {
		throw InvalidInputException("Vortex SQL index name cannot be empty");
	}
#ifdef DUCKLAKE_ENABLE_VORTEX_DYNAMIC
	auto dynamic = input.named_parameters.find("dynamic");
	if (dynamic != input.named_parameters.end()) {
		if (dynamic->second.IsNull()) {
			throw InvalidInputException("Vortex SQL dynamic option cannot be NULL");
		}
		data->options.dynamic = dynamic->second.GetValue<bool>();
	}
#endif
	data->request = BindRequest(input, 4);
	BindResult(types, names, false);
	return std::move(data);
}

static unique_ptr<FunctionData> BindDiagnostics(ClientContext &context, TableFunctionBindInput &input,
                                                vector<LogicalType> &types, vector<string> &names) {
	auto data = BindSearch(context, input, types, names);
	data->Cast<VortexSearchBind>().diagnostics = true;
	BindResult(types, names, true);
	return data;
}

static unique_ptr<GlobalTableFunctionState> InitSearch(ClientContext &, TableFunctionInitInput &) {
	return make_uniq<VortexSearchState>();
}

static vector<Value> FormatDiagnostics(DataChunk &output, string diagnostics, vector<vector<Value>> rows) {
	auto &hit_type = ListType::GetChildType(output.data[1].GetType());
	vector<Value> hits;
	for (auto &row : rows) {
		hits.push_back(Value::STRUCT(hit_type, std::move(row)));
	}
	return {Value(std::move(diagnostics)), Value::LIST(hit_type, std::move(hits))};
}

struct VortexRemoteTarget {
	string name;
	string table_uuid;
	string schema_hash;
	string attachment;
	string tail;
};

struct VortexRemoteSearchBind : public TableFunctionData {
	VortexRemoteTarget target;
	DuckLakeVortexSearchRequest request;
	bool diagnostics;
};

static void CheckRemoteSearchAccess(ClientContext &context) {
	if (!Settings::Get<EnableExternalAccessSetting>(DBConfig::GetConfig(context))) {
		throw PermissionException("Vortex remote search requires external access");
	}
}

template <bool DIAGNOSTICS>
static unique_ptr<FunctionData> BindRemoteSearch(ClientContext &context, TableFunctionBindInput &input,
                                                vector<LogicalType> &types, vector<string> &names) {
	CheckRemoteSearchAccess(context);
	CheckSearchArguments(input);
	auto result = make_uniq<VortexRemoteSearchBind>();
	result->target = {StringValue::Get(input.inputs[0]),
	                  StringValue::Get(input.inputs[1]),
	                  StringValue::Get(input.inputs[2]),
	                  {},
	                  {}};
	result->request = BindRequest(input, 3);
	result->diagnostics = DIAGNOSTICS;
	BindResult(types, names, DIAGNOSTICS);
	return std::move(result);
}

static void CheckRemoteSearchResult(ClientContext &context, const DuckLakeVortexQueryOutput *result) {
	if (context.IsInterrupted()) {
		throw InterruptException();
	}
	if (!result) {
		throw InternalException("Native Vortex remote search returned no owned result");
	}
	if (auto error = ducklake_vortex_query_error(result)) {
		throw InvalidInputException("%s", error);
	}
}

static uint8_t CheckRemoteSearchInterrupt(void *owner, const uint8_t *stage, uint64_t stage_len) {
	auto &context = *static_cast<ClientContext *>(owner);
	if (context.IsInterrupted()) {
		return 1;
	}
	const char admitted[] = "remote_admitted";
	if (stage_len == sizeof(admitted) - 1 && std::memcmp(stage, admitted, stage_len) == 0) {
		try {
			auto observer = context.registered_state->Get<DuckLakeVortexRemoteAdmissionObserver>(
			    DuckLakeVortexRemoteAdmissionObserver::KEY);
			if (observer && observer->OnAdmitted(context)) {
				return 1;
			}
		} catch (...) {
			return 1;
		}
	}
	return context.IsInterrupted();
}

// The synchronous Rust query borrows this control only for the call. The
// normal interrupt and admission callbacks also run when profiling is on.
struct ObservedRemoteControl {
	ClientContext &context;
	DuckLakeVortexRemoteStageObserver *stages;

	static uint8_t Check(void *owner, const uint8_t *stage, uint64_t length) {
		auto &control = *static_cast<ObservedRemoteControl *>(owner);
		control.stages->OnStage(reinterpret_cast<const char *>(stage), length);
		return CheckRemoteSearchInterrupt(&control.context, stage, length);
	}
};

static void OpenRemoteSearch(ClientContext &context, VortexSearchState &state, DataChunk &output,
                             const VortexRemoteTarget &target, const DuckLakeVortexSearchRequest &request,
                             bool diagnostics, const DuckLakeVortexAttachedQuery *attachment = nullptr) {
	CheckRemoteSearchAccess(context);
	if (!context.transaction.IsAutoCommit()) {
		throw InvalidInputException("Vortex remote search requires autocommit");
	}
	auto bytes = [](const string &value) { return reinterpret_cast<const uint8_t *>(value.data()); };
	DuckLakeVortexRemoteQueryInput remote {bytes(target.name),
	                                       target.name.size(),
	                                       bytes(target.table_uuid),
	                                       target.table_uuid.size(),
	                                       bytes(target.schema_hash),
	                                       target.schema_hash.size(),
	                                       bytes(target.attachment),
	                                       target.attachment.size(),
	                                       bytes(target.tail),
	                                       target.tail.size(),
	                                       request.query.data(),
	                                       request.query.size(),
	                                       request.k,
	                                       bytes(request.category),
	                                       request.category.size(),
	                                       uint8_t(request.filter_category),
	                                       CheckRemoteSearchInterrupt,
	                                       &context};
	ObservedRemoteControl control {context, state.stages.get()};
	if (state.stages) {
		remote.control = ObservedRemoteControl::Check;
		remote.context = &control;
	}
	state.remote.reset(ducklake_vortex_remote_query(&remote));
	CheckRemoteSearchResult(context, state.remote.get());
	if (state.stages) {
		state.stages->Mark("decode");
	}
	auto rows = DuckLakeVortexSearch::DecodeRows(*state.remote, request);
	if (state.stages) {
		state.stages->Mark("tail_business");
	}
	if (attachment) {
		attachment->FetchTailBusiness(context, *state.remote, rows, [&] {
			ducklake_vortex_remote_authorize(state.remote.get(), CheckRemoteSearchInterrupt, &context);
			CheckRemoteSearchResult(context, state.remote.get());
		});
	}
	if (state.stages) {
		state.stages->Mark("publish");
	}
	if (diagnostics) {
		state.rows.push_back(FormatDiagnostics(output, ducklake_vortex_query_diagnostics(state.remote.get()),
		                                       std::move(rows)));
	} else {
		state.rows = std::move(rows);
	}
}

static void PublishSearchRows(ClientContext &context, VortexSearchState &state, DataChunk &output) {
	if (context.IsInterrupted()) {
		throw InterruptException();
	}
	if (state.offset == state.rows.size()) {
		if (state.remote) {
			if (state.stages) {
				state.stages->Mark("close");
			}
			ducklake_vortex_remote_close(state.remote.get(), CheckRemoteSearchInterrupt, &context);
			CheckRemoteSearchResult(context, state.remote.get());
			state.remote.reset();
			if (state.stages) {
				state.stages->Mark("closed");
			}
		}
		return;
	}
	auto count = MinValue<idx_t>(STANDARD_VECTOR_SIZE, state.rows.size() - state.offset);
	for (idx_t row = 0; row < count; row++) {
		for (idx_t col = 0; col < output.ColumnCount(); col++) {
			output.SetValue(col, row, state.rows[state.offset + row][col]);
		}
	}
	if (state.remote) {
		ducklake_vortex_remote_authorize(state.remote.get(), CheckRemoteSearchInterrupt, &context);
		CheckRemoteSearchResult(context, state.remote.get());
	}
	output.SetCardinality(count);
	state.offset += count;
}

static void ExecuteSearch(ClientContext &context, TableFunctionInput &input, DataChunk &output) {
	auto &state = input.global_state->Cast<VortexSearchState>();
	if (!state.initialized) {
		auto &bind = input.bind_data->Cast<VortexSearchBind>();
		auto &options = bind.options;
		auto &catalog = Catalog::GetCatalog(context, options.catalog);
		if (DuckLakeVortexSearch::UsesPostgresMetadata(catalog)) {
			if (options.dynamic) {
				throw InvalidInputException("PostgreSQL DuckLake search uses a published static B generation");
			}
			CheckRemoteSearchAccess(context);
			state.stages = context.registered_state->Get<DuckLakeVortexRemoteStageObserver>(
			    DuckLakeVortexRemoteStageObserver::KEY);
			if (state.stages) {
				state.stages->Mark("capture");
			}
			auto attachment = DuckLakeVortexSearch::CaptureAttachment(context, catalog, options.schema, options.table,
			                                                          bind.request.query.size());
			if (state.stages) {
				state.stages->Mark("captured");
			}
			OpenRemoteSearch(context, state, output,
			                 {options.index_name, {}, {}, std::move(attachment.inventory), std::move(attachment.tail)},
			                 bind.request, bind.diagnostics, &attachment);
		} else {
			auto result = DuckLakeVortexSearch::Execute(context, options, bind.request);
			if (bind.diagnostics) {
				state.rows.push_back(FormatDiagnostics(output, std::move(result.diagnostics), std::move(result.rows)));
			} else {
				state.rows = std::move(result.rows);
			}
		}
		state.initialized = true;
	}
	PublishSearchRows(context, state, output);
}

static unique_ptr<FunctionData> BindRemoteCacheClose(ClientContext &context, TableFunctionBindInput &,
                                                       vector<LogicalType> &types, vector<string> &names) {
	CheckRemoteSearchAccess(context);
	types = {LogicalType::BOOLEAN};
	names = {"closed"};
	return nullptr;
}

static void ExecuteRemoteCacheClose(ClientContext &context, TableFunctionInput &input, DataChunk &output) {
	auto &state = input.global_state->Cast<VortexSearchState>();
	if (state.initialized) {
		return;
	}
	CheckRemoteSearchAccess(context);
	if (!context.transaction.IsAutoCommit()) {
		throw InvalidInputException("Vortex remote cache close requires autocommit");
	}
	std::unique_ptr<DuckLakeVortexQueryOutput, decltype(&ducklake_vortex_query_free)> result(
	    ducklake_vortex_remote_shutdown(), ducklake_vortex_query_free);
	CheckRemoteSearchResult(context, result.get());
	output.SetValue(0, 0, Value::BOOLEAN(true));
	output.SetCardinality(1);
	state.initialized = true;
}

static void ExecuteRemoteSearch(ClientContext &context, TableFunctionInput &input, DataChunk &output) {
	auto &state = input.global_state->Cast<VortexSearchState>();
	if (!state.initialized) {
		auto &bind = input.bind_data->Cast<VortexRemoteSearchBind>();
		OpenRemoteSearch(context, state, output, bind.target, bind.request, bind.diagnostics);
		state.initialized = true;
	}
	PublishSearchRows(context, state, output);
}

struct VortexAttachmentBind : public TableFunctionData {
	string catalog;
	string schema;
	string table;
};

static unique_ptr<FunctionData> BindAttachment(ClientContext &context, TableFunctionBindInput &input,
                                              vector<LogicalType> &types, vector<string> &names) {
	CheckRemoteSearchAccess(context);
	CheckSearchArguments(input);
	auto bind = make_uniq<VortexAttachmentBind>();
	bind->catalog = StringValue::Get(input.inputs[0]);
	bind->schema = StringValue::Get(input.inputs[1]);
	bind->table = StringValue::Get(input.inputs[2]);
	names = {"attachment"};
	types = {LogicalType::VARCHAR};
	return std::move(bind);
}

static void ExecuteAttachment(ClientContext &context, TableFunctionInput &input, DataChunk &output) {
	auto &state = input.global_state->Cast<VortexSearchState>();
	if (state.initialized) {
		return;
	}
	CheckRemoteSearchAccess(context);
	auto &bind = input.bind_data->Cast<VortexAttachmentBind>();
	auto &catalog = Catalog::GetCatalog(context, bind.catalog);
	output.SetValue(0, 0, Value(DuckLakeVortexSearch::DescribeAttachment(context, catalog, bind.schema, bind.table)));
	output.SetCardinality(1);
	state.initialized = true;
}

struct VortexScratchBind : public TableFunctionData {
	string catalog;
	string root;
	idx_t max_objects;
	idx_t max_bytes;
};

static unique_ptr<FunctionData> BindScratch(ClientContext &, TableFunctionBindInput &input, vector<LogicalType> &types,
                                            vector<string> &names) {
	for (auto &value : input.inputs) {
		if (value.IsNull()) {
			throw InvalidInputException("Vortex query scratch collection arguments cannot be NULL");
		}
	}
	auto count = input.inputs[2].GetValue<int64_t>(), bytes = input.inputs[3].GetValue<int64_t>();
	if (count < 1 || count > 16 || bytes < 1 || bytes > 64 * 1024 * 1024) {
		throw InvalidInputException("Invalid Vortex query scratch collection budgets");
	}
	auto bind = make_uniq<VortexScratchBind>();
	bind->catalog = StringValue::Get(input.inputs[0]);
	bind->root = StringValue::Get(input.inputs[1]);
	bind->max_objects = idx_t(count);
	bind->max_bytes = idx_t(bytes);
	names = {"root",
	         "registered_views",
	         "examined_views",
	         "blocked_views",
	         "collected_objects",
	         "collected_files",
	         "collected_bytes",
	         "removed_views",
	         "remaining_views"};
	types.assign(names.size(), LogicalType::UBIGINT);
	types[0] = LogicalType::VARCHAR;
	return std::move(bind);
}

static void ExecuteScratch(ClientContext &context, TableFunctionInput &input, DataChunk &output) {
	auto &state = input.global_state->Cast<VortexSearchState>();
	if (state.initialized) {
		return;
	}
	auto &bind = input.bind_data->Cast<VortexScratchBind>();
	auto row = DuckLakeVortexSearch::CollectScratch(context, bind.catalog, bind.root, bind.max_objects, bind.max_bytes);
	for (idx_t i = 0; i < row.size(); i++) {
		output.SetValue(i, 0, row[i]);
	}
	output.SetCardinality(1);
	state.initialized = true;
}

void RegisterDuckLakeVortexSearch(ExtensionLoader &loader) {
	loader.RegisterFunction(TableFunction("ducklake_vortex_close_remote_cache", {},
	                                      ExecuteRemoteCacheClose, BindRemoteCacheClose, InitSearch));
	loader.RegisterFunction(TableFunction("ducklake_vortex_remote_source",
	                                      {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR},
	                                      ExecuteAttachment, BindAttachment, InitSearch));
	loader.RegisterFunction(
	    TableFunction("ducklake_collect_vortex_query_scratch",
	                  {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::BIGINT, LogicalType::BIGINT},
	                  ExecuteScratch, BindScratch, InitSearch));
	for (auto &name : {"ducklake_vortex_search", "ducklake_vortex_search_diagnostics"}) {
		auto bind = string(name) == "ducklake_vortex_search" ? BindSearch : BindDiagnostics;
		TableFunction function(name,
		                       {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR,
		                        LogicalType::LIST(LogicalType::FLOAT), LogicalType::BIGINT},
		                       ExecuteSearch, bind, InitSearch);
		function.named_parameters["category"] = LogicalType::VARCHAR;
#ifdef DUCKLAKE_ENABLE_VORTEX_DYNAMIC
		function.named_parameters["dynamic"] = LogicalType::BOOLEAN;
#endif
		loader.RegisterFunction(function);
	}
	for (auto &name : {"ducklake_vortex_remote_search", "ducklake_vortex_remote_search_diagnostics"}) {
		auto bind = string(name) == "ducklake_vortex_remote_search" ? BindRemoteSearch<false> : BindRemoteSearch<true>;
		TableFunction function(name,
		                       {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR,
		                        LogicalType::LIST(LogicalType::FLOAT), LogicalType::BIGINT},
		                       ExecuteRemoteSearch, bind, InitSearch);
		function.named_parameters["category"] = LogicalType::VARCHAR;
		loader.RegisterFunction(function);
	}
}
} // namespace duckdb
