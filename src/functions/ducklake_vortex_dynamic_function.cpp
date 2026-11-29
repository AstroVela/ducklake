#include "storage/ducklake_vortex_dynamic.hpp"

#include "duckdb/function/table_function.hpp"
#include "duckdb/main/extension/extension_loader.hpp"

namespace duckdb {
namespace {
enum class Operation { INITIALIZE, ADVANCE, RESEED, STATUS, SEARCH };

struct BindData : public TableFunctionData {
	vector<Value> args;
	vector<float> query;
	DuckLakeVortexDynamicMode mode = DuckLakeVortexDynamicMode::ADVANCE;
};

struct ScanState : public GlobalTableFunctionState {
	bool finished = false;
};

unique_ptr<GlobalTableFunctionState> Init(ClientContext &, TableFunctionInitInput &) {
	return make_uniq<ScanState>();
}

template <Operation OP>
unique_ptr<FunctionData> Bind(ClientContext &, TableFunctionBindInput &input, vector<LogicalType> &types,
                              vector<string> &names) {
	auto bind = make_uniq<BindData>();
	for (const auto &value : input.inputs) {
		if (value.IsNull()) {
			throw InvalidInputException("Dynamic Vortex SQL arguments cannot be NULL");
		}
	}
	bind->args = input.inputs;
	if (OP == Operation::RESEED) {
		bind->mode = DuckLakeVortexDynamicMode::RESEED;
	}
	auto serial_lire = input.named_parameters.find("serial_lire");
	if (serial_lire != input.named_parameters.end()) {
		if (serial_lire->second.IsNull()) {
			throw InvalidInputException("serial_lire cannot be NULL");
		}
		if (serial_lire->second.GetValue<bool>()) {
			bind->mode = DuckLakeVortexDynamicMode::SERIAL_LIRE;
		}
	}
	switch (OP) {
	case Operation::INITIALIZE:
		names = {"initialized"};
		types = {LogicalType::BOOLEAN};
		break;
	case Operation::SEARCH: {
		auto &query = ListValue::GetChildren(input.inputs[4]);
		if (query.size() != 8) {
			throw InvalidInputException("Dynamic Vortex SQL requires eight FLOAT components");
		}
		for (const auto &value : query) {
			if (value.IsNull()) {
				throw InvalidInputException("Dynamic Vortex query components cannot be NULL");
			}
			bind->query.push_back(value.GetValue<float>());
		}
		names = {"id",      "embedding",  "category",   "payload",        "distance",
		         "file_id", "row_offset", "generation", "applied_cursor", "covered_snapshot"};
		types = {LogicalType::BIGINT,  LogicalType::LIST(LogicalType::FLOAT),
		         LogicalType::VARCHAR, LogicalType::VARCHAR,
		         LogicalType::FLOAT,   LogicalType::UBIGINT,
		         LogicalType::UBIGINT, LogicalType::VARCHAR,
		         LogicalType::UBIGINT, LogicalType::UBIGINT};
		break;
	}
	default:
		names = {"generation",       "revision",      "previous_cursor", "applied_cursor",
		         "covered_snapshot", "native_builds", "native_adds",     "native_deletes"};
		types.assign(names.size(), LogicalType::UBIGINT);
		types[0] = LogicalType::VARCHAR;
	}
	return std::move(bind);
}

template <Operation OP>
void Execute(ClientContext &context, TableFunctionInput &input, DataChunk &output) {
	auto &state = input.global_state->Cast<ScanState>();
	if (state.finished) {
		return;
	}
	auto &bind = input.bind_data->Cast<BindData>();
	auto text = [&](idx_t pos) -> const string & {
		return StringValue::Get(bind.args[pos]);
	};
	auto number = [&](idx_t pos) {
		return bind.args[pos].GetValue<idx_t>();
	};
	vector<vector<Value>> rows;
	switch (OP) {
	case Operation::INITIALIZE:
		DuckLakeVortexDynamic::Initialize(context, text(0));
		rows.push_back({Value::BOOLEAN(true)});
		break;
	case Operation::ADVANCE:
	case Operation::RESEED:
		rows.push_back(DuckLakeVortexDynamic::Advance(context, text(0), text(1), text(2), text(3), text(4), number(5),
		                                             number(6), nullptr, bind.mode));
		break;
	case Operation::STATUS:
		rows.push_back(DuckLakeVortexDynamic::Status(context, text(0), text(1), text(2)));
		break;
	case Operation::SEARCH:
		rows = DuckLakeVortexDynamic::Search(context, text(0), text(1), text(2), number(3), bind.query, number(5));
		break;
	}
	for (idx_t row = 0; row < rows.size(); ++row) {
		for (idx_t col = 0; col < rows[row].size(); ++col) {
			output.SetValue(col, row, rows[row][col]);
		}
	}
	output.SetCardinality(rows.size());
	state.finished = true;
}
} // namespace

void RegisterDuckLakeVortexDynamic(ExtensionLoader &loader) {
	const auto text = LogicalType::VARCHAR;
	const auto number = LogicalType::UBIGINT;
	loader.RegisterFunction(TableFunction("ducklake_initialize_vortex_dynamic", {text}, Execute<Operation::INITIALIZE>,
	                                      Bind<Operation::INITIALIZE>, Init));
	TableFunction advance("ducklake_advance_vortex_dynamic", {text, text, text, text, text, number, number},
	                      Execute<Operation::ADVANCE>, Bind<Operation::ADVANCE>, Init);
	advance.named_parameters["serial_lire"] = LogicalType::BOOLEAN;
	loader.RegisterFunction(advance);
	loader.RegisterFunction(TableFunction("ducklake_reseed_vortex_dynamic", {text, text, text, text, text, number, number},
	                                      Execute<Operation::RESEED>, Bind<Operation::RESEED>, Init));
	loader.RegisterFunction(TableFunction("ducklake_vortex_dynamic_status", {text, text, text},
	                                      Execute<Operation::STATUS>, Bind<Operation::STATUS>, Init));
	loader.RegisterFunction(TableFunction("ducklake_vortex_dynamic_search",
	                                      {text, text, text, number, LogicalType::LIST(LogicalType::FLOAT), number},
	                                      Execute<Operation::SEARCH>, Bind<Operation::SEARCH>, Init));
}
} // namespace duckdb
