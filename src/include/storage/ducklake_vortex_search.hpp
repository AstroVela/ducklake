#pragma once

#include "common/ducklake_snapshot.hpp"
#include "storage/ducklake_vortex_query_ffi.hpp"
#include "storage/ducklake_vortex_read_view.hpp"

namespace duckdb {
class DuckLakeVortexRemoteStageObserver;

struct DuckLakeVortexSearchRequest {
	vector<float> query;
	idx_t k;
	bool filter_category = false;
	string category;
};

struct DuckLakeVortexSearchResult {
	vector<vector<Value>> rows;
	string diagnostics;
};

struct DuckLakeVortexTailBusiness {
	vector<string> columns;
	LogicalType id_source_type;
	bool uses_initial_id;
	bool uses_initial_payload;
};

struct DuckLakeVortexAttachedQuery {
	DuckLakeTransaction &transaction;
	DuckLakeSnapshot snapshot;
	string inventory;
	string tail;
	map<string, DuckLakeVortexTailBusiness> tail_business_columns;
	Value tail_initial_id;
	Value tail_initial_payload;
	bool tail_initial_payload_oversized;
	void FetchTailBusiness(ClientContext &context, const DuckLakeVortexQueryOutput &result,
	                       vector<vector<Value>> &rows, const std::function<void()> &authorize) const;
};

class DuckLakeVortexSearch {
public:
	static bool UsesPostgresMetadata(Catalog &catalog);
	static string DescribeAttachment(ClientContext &context, Catalog &catalog, const string &schema_name,
	                                 const string &table_name);
	static DuckLakeVortexAttachedQuery CaptureAttachment(ClientContext &context, Catalog &catalog,
	                                                     const string &schema_name, const string &table_name,
	                                                     idx_t dimension, DuckLakeVortexRemoteStageObserver *stages);
	static vector<Value> CollectScratch(ClientContext &context, const string &catalog, const string &root,
	                                    idx_t max_objects, idx_t max_bytes,
	                                    const std::function<void(const string &)> &observe = nullptr);
	static DuckLakeVortexSearchResult Execute(ClientContext &context, const DuckLakeVortexViewOptions &options,
	                                          const DuckLakeVortexSearchRequest &request,
	                                          const std::function<void(const string &)> &observe = nullptr);
	static vector<vector<Value>> DecodeRows(const DuckLakeVortexQueryOutput &result,
	                                        const DuckLakeVortexSearchRequest &request);
};

void RegisterDuckLakeVortexSearch(ExtensionLoader &loader);
} // namespace duckdb
