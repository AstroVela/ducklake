#pragma once

#include "duckdb/common/types/value.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "storage/ducklake_vortex_query_ffi.hpp"

#include <functional>

namespace duckdb {
class ExtensionLoader;
class ClientContext;
class DuckLakeTableEntry;
class DuckLakeTransaction;
struct DuckLakeVortexReadView;
struct DuckLakeVortexSearchRequest;

struct DuckLakeVortexDynamicHead {
	string uuid, root, generation, reference, manifest, fields;
	idx_t revision = 0, from = 0, cursor = 0, covered = 0, bytes = 0;
	idx_t builds = 0, adds = 0, deletes = 0;
};

struct DuckLakeVortexDynamicCandidates {
	vector<DuckLakeVortexQueryAddress> covered;
	vector<DuckLakeVortexQueryAddress> hits;
	idx_t filter_us = 0, index_open_us = 0, ann_us = 0, elapsed_us = 0;
	bool searched = false;
};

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
	static DuckLakeVortexDynamicHead BindQuery(DuckLakeTransaction &transaction, DuckLakeTableEntry &table,
	                                           idx_t snapshot, uint32_t dimension, const string &index_name);
	static DuckLakeVortexDynamicCandidates SearchReadView(ClientContext &context, DuckLakeVortexReadView &view,
	                                                     const DuckLakeVortexSearchRequest &request,
	                                                     const std::function<void(const string &)> &observe);
};

// Validation drivers attach an observer to one SQL connection.
struct DuckLakeVortexDynamicObserver final : public ClientContextState {
	static constexpr const char *KEY = "ducklake_vortex_dynamic_observer";
	std::function<void(const string &)> observe;
};

void RegisterDuckLakeVortexDynamic(ExtensionLoader &loader);
} // namespace duckdb
