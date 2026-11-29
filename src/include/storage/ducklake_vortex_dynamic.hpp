#pragma once

#include "duckdb/common/types/value.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "storage/ducklake_vortex_query_ffi.hpp"

#include <functional>
#include <set>

namespace duckdb {
class ExtensionLoader;
class ClientContext;
class Connection;
class DuckLakeTableEntry;
class DuckLakeTransaction;
struct DuckLakeVortexReadView;
struct DuckLakeVortexSearchRequest;
struct DuckLakeVortexCatalogIdentity;

struct DuckLakeVortexDynamicTask {
	const DuckLakeVortexCatalogIdentity &identity;
	const string &index_name;
	const string &run_id;
	Connection &source;
	const std::function<void(const string &)> &observe;
};

struct DuckLakeVortexDynamicCoverage {
	idx_t revision;
	idx_t snapshot;
	idx_t live_rows;
	std::set<idx_t> files;
};

struct DuckLakeVortexDynamicHead {
	string uuid, root, generation, reference, manifest, fields;
	idx_t revision = 0, from = 0, cursor = 0, covered = 0, bytes = 0;
	idx_t builds = 0, adds = 0, deletes = 0;
};

struct DuckLakeVortexDynamicCandidates {
	vector<DuckLakeVortexQueryAddress> covered;
	vector<DuckLakeVortexQueryAddress> hits;
	idx_t filter_us = 0, index_open_us = 0, ann_us = 0;
	bool searched = false;
};

enum class DuckLakeVortexDynamicMode { ADVANCE, SERIAL_LIRE, RESEED };

struct DuckLakeVortexDynamic {
	static void Initialize(ClientContext &context, const string &catalog);
	static vector<Value> Advance(ClientContext &context, const string &catalog, const string &schema,
	                             const string &table, const string &root, const string &table_uuid,
	                             idx_t expected_revision, idx_t expected_snapshot,
	                             optional_ptr<const DuckLakeVortexDynamicTask> task = nullptr,
	                             DuckLakeVortexDynamicMode mode = DuckLakeVortexDynamicMode::ADVANCE);
	static DuckLakeVortexDynamicCoverage OptimizerCoverage(DuckLakeTransaction &transaction, DuckLakeTableEntry &table,
	                                                       const string &index_name, const string &root);
	static bool ShouldAdvanceBeforeFlush(Connection &reader, DuckLakeTransaction &transaction, DuckLakeTableEntry &table,
	                                     const string &index_name, idx_t inline_rows,
	                                     const std::function<void()> &check);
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
