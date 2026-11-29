#pragma once

#include "duckdb/common/types/value.hpp"
#include "duckdb/main/client_context_state.hpp"

#include <functional>

namespace duckdb {
class ExtensionLoader;
class ClientContext;

struct DuckLakeVortexDynamic {
	static void Initialize(ClientContext &context, const string &catalog);
	static vector<Value> Advance(ClientContext &context, const string &catalog, const string &schema,
	                             const string &table, const string &root, const string &table_uuid,
	                             idx_t expected_revision, idx_t expected_snapshot);
	static vector<Value> Status(ClientContext &context, const string &catalog, const string &schema,
	                            const string &table);
	static vector<vector<Value>> Search(ClientContext &context, const string &catalog, const string &schema,
	                                    const string &table, idx_t expected_snapshot, const vector<float> &query,
	                                    idx_t k);
};

// Validation drivers attach an observer to one SQL connection.
struct DuckLakeVortexDynamicObserver final : public ClientContextState {
	static constexpr const char *KEY = "ducklake_vortex_dynamic_observer";
	std::function<void(const string &)> observe;
};

void RegisterDuckLakeVortexDynamic(ExtensionLoader &loader);
} // namespace duckdb
