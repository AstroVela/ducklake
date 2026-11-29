#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/main/connection.hpp"
#include "storage/ducklake_vortex_index_catalog.hpp"
#ifdef DUCKLAKE_ENABLE_VORTEX_DYNAMIC
#include "storage/ducklake_vortex_dynamic.hpp"
#endif

#include <functional>

namespace duckdb {

class DuckLakeFieldId;
class ExtensionLoader;
void RegisterDuckLakeVortexReadView(ExtensionLoader &loader);

struct DuckLakeVortexViewOptions {
	string catalog;
	string schema;
	string table;
	uint32_t dimension;
	idx_t max_source_bytes;
	idx_t max_rows;
	string index_name;
	string expected_table_uuid;
	optional_idx expected_field_id;
	bool unindexed_only;
	vector<string> merge_generations;
	bool dynamic;
	// A scheduled advance consumes the dedicated, already admitted planning transaction.
	optional_idx pinned_snapshot;
};

struct DuckLakeVortexSourceBuffer {
	idx_t file_id;
	string bytes;
};

// Register a dedicated read connection under shared admission before it opens transactions.
class DuckLakeVortexReadCaptureScope {
public:
	explicit DuckLakeVortexReadCaptureScope(ClientContext &context, bool pin_sources = false);
	~DuckLakeVortexReadCaptureScope();
	DuckLakeVortexReadCaptureScope(const DuckLakeVortexReadCaptureScope &) = delete;
	DuckLakeVortexReadCaptureScope &operator=(const DuckLakeVortexReadCaptureScope &) = delete;

private:
	ClientContext &context;
};

struct DuckLakeVortexReadView {
	static DuckLakeVortexCollectionLock &AdmissionLock();
	static bool IsCapturing(ClientContext &context);
	static const DuckLakeFieldId &ResolveField(DuckLakeTableEntry &table, const string &name);
	idx_t snapshot_id;
	idx_t source_bytes = 0;
	idx_t visible_rows = 0;
	idx_t inline_rows = 0;
	string admission_json;
	string rows_json;
	string managed_data_path;
	idx_t captured_business_rows = 0;
	vector<DuckLakeVortexSourceBuffer> sources;
	unique_ptr<DuckLakeVortexCollectionLock::Key> generation_guard;
#ifdef DUCKLAKE_ENABLE_VORTEX_DYNAMIC
	unique_ptr<DuckLakeVortexDynamicHead> dynamic_head;
#endif

	static DuckLakeVortexReadView Acquire(Connection &reader, const DuckLakeVortexViewOptions &options,
	                                      const std::function<void(const string &)> &observe = nullptr,
	                                      optional_ptr<ClientContext> owner = nullptr,
	                                      optional_ptr<const DuckLakeVortexCatalogIdentity> identity = nullptr);
	static DuckLakeVortexReadView AcquireQuery(Connection &reader, const DuckLakeVortexViewOptions &options,
	                                           const std::function<void(const string &)> &observe = nullptr,
	                                           optional_ptr<ClientContext> owner = nullptr);

private:
	friend struct DuckLakeVortexIndex;
	// BuildAndPublish holds the collection guard from registration through publication or reconciliation.
	static DuckLakeVortexReadView AcquireBuild(Connection &reader, const DuckLakeVortexViewOptions &options,
	                                           const std::function<void(const string &)> &observe,
	                                           optional_ptr<ClientContext> owner,
	                                           const DuckLakeVortexCatalogIdentity &identity);
};

} // namespace duckdb
