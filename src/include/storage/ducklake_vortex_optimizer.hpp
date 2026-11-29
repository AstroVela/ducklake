#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/types/value.hpp"
#include "storage/ducklake_vortex_index_catalog.hpp"
#include <functional>
#include <tuple>

namespace duckdb {
class ClientContext;
class Connection;
class DatabaseInstance;
class ExtensionLoader;
class DuckLakeTransaction;
struct DuckLakeVortexTableRetirement;

// Metadata attachment and schema, table UUID, and index name identify the durable policy.
using DuckLakeVortexPolicyKey = std::tuple<idx_t, string, string, string>;

struct DuckLakeVortexWriteBudget {
	idx_t inline_rows, inline_bytes, unindexed_rows, unindexed_bytes;
};

struct DuckLakeVortexOptimizerConfig {
	string catalog, schema, table, index, root;
	uint32_t dimension = 0;
	idx_t flush_rows = 0, flush_bytes = 0, index_rows = 0, index_bytes = 0;
	bool dynamic = false;
};

class DuckLakeVortexOptimizer {
public:
	static void Initialize(Connection &owner, const string &catalog);
	static void CheckIndexDefinition(DuckLakeTransaction &transaction, const string &table_uuid,
	                                 const DuckLakeVortexIndex &index);
	static void Enable(ClientContext &context, const DuckLakeVortexOptimizerConfig &config,
	                   const std::function<void(const string &)> &observe = nullptr);
	static string Resume(ClientContext &context, const string &catalog, const string &schema, const string &table,
	                     const string &index, const std::function<void(const string &)> &observe = nullptr);
	static void Cancel(ClientContext &context, const string &catalog, const string &schema, const string &table,
	                   const string &index);
	static vector<vector<Value>> Status(ClientContext &context, const string &catalog);
	static void ConfigureCompaction(ClientContext &context, const string &catalog, const string &schema,
	                                const string &table, const string &index, bool enabled, idx_t min_deleted_rows,
	                                idx_t min_deleted_percent);
	static void RecordRewritePublication(DuckLakeTransaction &transaction, const DuckLakeVortexRewriteState &plan);
	static void RecordDynamicPublication(DuckLakeTransaction &transaction, const string &table_uuid, const string &index,
	                                     const string &run_id, const string &generation, idx_t revision);
	static void EnableMaintenance(ClientContext &context, const string &catalog, idx_t max_objects, idx_t max_bytes,
	                              const std::function<void(const string &)> &observe = nullptr);
	static void ResumeMaintenance(ClientContext &context, const string &catalog,
	                              const std::function<void(const string &)> &observe = nullptr);
	static void CancelMaintenance(ClientContext &context, const string &catalog);
	static vector<vector<Value>> MaintenanceStatus(ClientContext &context, const string &catalog);
	static vector<vector<Value>> MaintenanceProfile(ClientContext &context, const string &catalog);
	static void ConfigureSourceRetention(ClientContext &context, const string &catalog, bool enabled,
	                                     idx_t keep_snapshots, idx_t min_age_seconds);
	static void SetWriteBudget(ClientContext &context, const string &catalog, const string &schema, const string &table,
	                           const string &index, const DuckLakeVortexWriteBudget &budget);
	static void CheckRewriteToF(ClientContext &context, const DuckLakeVortexRewriteState &rewrite, idx_t live_rows,
	                            idx_t source_bytes);
	static DuckLakeVortexCollectionLock &WriteAdmissionLock(DatabaseInstance &db);
	static unique_ptr<DuckLakeVortexCollectionLock::Key>
	AdmitWrite(DuckLakeTransaction &transaction, ClientContext &context,
	           unique_ptr<DuckLakeVortexCollectionLock::Key> &publication_guard);
	static void CheckTableRetirement(ClientContext &context, DuckLakeTransaction &transaction,
	                                 DuckLakeVortexTableRetirement &retirement);
	static void FinishTableRetirement(ClientContext &context, const DuckLakeVortexTableRetirement &retirement);
};

void RegisterDuckLakeVortexOptimizer(ExtensionLoader &loader);
} // namespace duckdb
