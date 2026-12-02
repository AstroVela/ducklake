#include "storage/ducklake_vortex_search.hpp"

#include "duckdb/function/table_function.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/main/settings.hpp"

#include <cmath>

namespace duckdb {
struct VortexSearchBind : public TableFunctionData {
	DuckLakeVortexViewOptions options;
	DuckLakeVortexSearchRequest request;
	bool diagnostics = false;
};
struct VortexSearchState : public GlobalTableFunctionState {
	bool initialized = false;
	idx_t offset = 0;
	vector<vector<Value>> rows;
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

static void ExecuteSearch(ClientContext &context, TableFunctionInput &input, DataChunk &output) {
	auto &state = input.global_state->Cast<VortexSearchState>();
	if (!state.initialized) {
		auto &bind = input.bind_data->Cast<VortexSearchBind>();
		auto result = DuckLakeVortexSearch::Execute(context, bind.options, bind.request);
		if (bind.diagnostics) {
			state.rows.push_back(FormatDiagnostics(output, std::move(result.diagnostics), std::move(result.rows)));
		} else {
			state.rows = std::move(result.rows);
		}
		state.initialized = true;
	}
	if (context.IsInterrupted()) {
		throw InterruptException();
	}
	auto count = MinValue<idx_t>(STANDARD_VECTOR_SIZE, state.rows.size() - state.offset);
	for (idx_t row = 0; row < count; row++) {
		for (idx_t col = 0; col < output.ColumnCount(); col++) {
			output.SetValue(col, row, state.rows[state.offset + row][col]);
		}
	}
	output.SetCardinality(count);
	state.offset += count;
}

struct VortexRemoteSearchBind : public TableFunctionData {
	string name;
	string table_uuid;
	string schema_hash;
	DuckLakeVortexSearchRequest request;
	bool diagnostics;
};

struct VortexRemoteSearchState : public VortexSearchState {
	std::unique_ptr<DuckLakeVortexQueryOutput, decltype(&ducklake_vortex_query_free)> result {
	    nullptr, ducklake_vortex_query_free};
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
	result->name = StringValue::Get(input.inputs[0]);
	result->table_uuid = StringValue::Get(input.inputs[1]);
	result->schema_hash = StringValue::Get(input.inputs[2]);
	result->request = BindRequest(input, 3);
	result->diagnostics = DIAGNOSTICS;
	BindResult(types, names, DIAGNOSTICS);
	return std::move(result);
}

static unique_ptr<GlobalTableFunctionState> InitRemoteSearch(ClientContext &, TableFunctionInitInput &) {
	return make_uniq<VortexRemoteSearchState>();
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

static uint8_t CheckRemoteSearchInterrupt(void *owner, const uint8_t *, uint64_t) {
	return static_cast<ClientContext *>(owner)->IsInterrupted();
}

static void ExecuteRemoteSearch(ClientContext &context, TableFunctionInput &input, DataChunk &output) {
	auto &state = input.global_state->Cast<VortexRemoteSearchState>();
	if (!state.initialized) {
		CheckRemoteSearchAccess(context);
		if (!context.transaction.IsAutoCommit()) {
			throw InvalidInputException("Vortex remote search requires autocommit");
		}
		auto &bind = input.bind_data->Cast<VortexRemoteSearchBind>();
		auto &request = bind.request;
		auto bytes = [](const string &value) {
			return reinterpret_cast<const uint8_t *>(value.data());
		};
		DuckLakeVortexRemoteQueryInput remote {bytes(bind.name),
		                                       bind.name.size(),
		                                       bytes(bind.table_uuid),
		                                       bind.table_uuid.size(),
		                                       bytes(bind.schema_hash),
		                                       bind.schema_hash.size(),
		                                       request.query.data(),
		                                       request.query.size(),
		                                       request.k,
		                                       bytes(request.category),
		                                       request.category.size(),
		                                       uint8_t(request.filter_category),
		                                       CheckRemoteSearchInterrupt,
		                                       &context};
		state.result.reset(ducklake_vortex_remote_query(&remote));
		CheckRemoteSearchResult(context, state.result.get());
		auto rows = DuckLakeVortexSearch::DecodeRows(*state.result, request);
		if (bind.diagnostics) {
			state.rows.push_back(FormatDiagnostics(output, ducklake_vortex_query_diagnostics(state.result.get()),
			                                       std::move(rows)));
		} else {
			state.rows = std::move(rows);
		}
		state.initialized = true;
	}
	if (state.offset == state.rows.size()) {
		if (state.result) {
			ducklake_vortex_remote_close(state.result.get(), CheckRemoteSearchInterrupt, &context);
			CheckRemoteSearchResult(context, state.result.get());
			state.result.reset();
		}
		return;
	}
	auto count = MinValue<idx_t>(STANDARD_VECTOR_SIZE, state.rows.size() - state.offset);
	for (idx_t row = 0; row < count; row++) {
		for (idx_t col = 0; col < output.ColumnCount(); col++) {
			output.SetValue(col, row, state.rows[state.offset + row][col]);
		}
	}
	ducklake_vortex_remote_authorize(state.result.get(), CheckRemoteSearchInterrupt, &context);
	CheckRemoteSearchResult(context, state.result.get());
	output.SetCardinality(count);
	state.offset += count;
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
		                       ExecuteRemoteSearch, bind, InitRemoteSearch);
		function.named_parameters["category"] = LogicalType::VARCHAR;
		loader.RegisterFunction(function);
	}
}
} // namespace duckdb
