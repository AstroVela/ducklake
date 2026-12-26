#pragma once

#include <cstdint>

extern "C" {
struct DuckLakeVortexQuerySource {
	// Bytes live until source_pinned or return; descriptors live until return.
	uint64_t file_id;
	const uint8_t *data;
	uint64_t size;
};
struct DuckLakeVortexQueryAddress {
	uint64_t file_id;
	uint64_t row_offset;
};
struct DuckLakeVortexDynamicQueryInput {
	const DuckLakeVortexQueryAddress *covered;
	uint64_t covered_count;
	const DuckLakeVortexQueryAddress *candidates;
	uint64_t candidate_count;
	uint64_t filter_us;
	uint64_t index_open_us;
	uint64_t ann_us;
	uint8_t searched;
};
struct DuckLakeVortexQueryInput {
	const uint8_t *admission;
	uint64_t admission_len;
	const DuckLakeVortexQuerySource *sources;
	uint64_t source_count;
	const uint8_t *data_path;
	uint64_t data_path_len;
	const uint8_t *index_name;
	uint64_t index_name_len;
	const float *query;
	uint64_t dimension;
	uint64_t k;
	const uint8_t *category;
	uint64_t category_len;
	uint8_t filter_category;
	uint8_t (*control)(void *, const uint8_t *, uint64_t);
	void *context;
	const DuckLakeVortexDynamicQueryInput *dynamic;
};
struct DuckLakeVortexQueryRow {
	int64_t id;
	float distance;
	const float *embedding;
	uint64_t dimension;
	const uint8_t *category;
	uint64_t category_len;
	const uint8_t *payload;
	uint64_t payload_len;
	uint8_t id_null;
	uint8_t category_null;
	uint8_t payload_null;
};
struct DuckLakeVortexQueryOutput;
using DuckLakeVortexRemoteControl = uint8_t (*)(void *, const uint8_t *, uint64_t);
struct DuckLakeVortexRemoteQueryInput {
	const uint8_t *name;
	uint64_t name_len;
	const uint8_t *table_uuid;
	uint64_t table_uuid_len;
	const uint8_t *schema_hash;
	uint64_t schema_hash_len;
	const uint8_t *attachment;
	uint64_t attachment_len;
	const uint8_t *tail;
	uint64_t tail_len;
	const float *query;
	uint64_t dimension;
	uint64_t k;
	const uint8_t *category;
	uint64_t category_len;
	uint8_t filter_category;
	DuckLakeVortexRemoteControl control;
	void *context;
};
DuckLakeVortexQueryOutput *ducklake_vortex_remote_query(const DuckLakeVortexRemoteQueryInput *input);
uint8_t ducklake_vortex_remote_authorize(DuckLakeVortexQueryOutput *output, DuckLakeVortexRemoteControl control,
                                         void *context);
uint8_t ducklake_vortex_remote_close(DuckLakeVortexQueryOutput *output, DuckLakeVortexRemoteControl control,
                                     void *context);
// Quiesce the process's remote SQL work first. Busy leaves the node open.
// Returns an owned result, freed with ducklake_vortex_query_free.
DuckLakeVortexQueryOutput *ducklake_vortex_remote_shutdown();
// Test driver only. Open a fresh node for the fixed-capacity comparison.
// Test cache policies are 0 (off), 1 (recent) and 2 (deferred).
DuckLakeVortexQueryOutput *ducklake_vortex_remote_open_test_cache(uint8_t policy, uint8_t diagnostic);
// Test driver only. Call before the first query to open a diagnostic node,
// then between queries for cumulative counters. Free with ducklake_vortex_query_free.
DuckLakeVortexQueryOutput *ducklake_vortex_remote_cache_stats();
struct DuckLakeVortexInlineRef {
	const uint8_t *source;
	uint64_t source_len;
	uint64_t row_id;
};
uint8_t ducklake_vortex_remote_inline_ref(const DuckLakeVortexQueryOutput *output, uint64_t index,
                                          DuckLakeVortexInlineRef *address);
struct DuckLakeVortexScratchInput {
	const uint8_t *data_path;
	uint64_t data_path_len;
	const uint8_t *root;
	uint64_t root_len;
	uint64_t max_objects;
	uint64_t max_bytes;
	uint8_t (*control)(void *, const uint8_t *, uint64_t);
	void *context;
};
DuckLakeVortexQueryOutput *ducklake_vortex_collect_query_scratch(const DuckLakeVortexScratchInput *input);
// The callback runs with a registered private workspace and must close native handles before returning.
DuckLakeVortexQueryOutput *ducklake_vortex_with_query_scratch(const DuckLakeVortexScratchInput *input,
                                                              uint8_t (*action)(void *, const uint8_t *, uint64_t));
struct DuckLakeVortexPrepared;
struct DuckLakeVortexBindInput {
	const DuckLakeVortexPrepared *prepared;
	uint64_t old_file_id;
	uint64_t new_file_id;
	uint8_t (*control)(void *, const uint8_t *, uint64_t);
	void *context;
};
struct DuckLakeVortexBuildInput {
	const uint8_t *admission;
	uint64_t admission_len;
	const DuckLakeVortexQuerySource *sources;
	uint64_t source_count;
	const uint8_t *data_path;
	uint64_t data_path_len;
	const uint8_t *reference_path;
	uint64_t reference_path_len;
	const uint8_t *generation;
	uint64_t generation_len;
	const uint8_t *workspace;
	uint64_t workspace_len;
	uint8_t (*control)(void *, const uint8_t *, uint64_t);
	void *context;
};
// NULL means success; an owned error must be freed with build_error_free.
char *ducklake_vortex_build(const DuckLakeVortexBuildInput *input);
DuckLakeVortexPrepared *ducklake_vortex_prepare(const DuckLakeVortexBuildInput *input);
const char *ducklake_vortex_prepare_error(const DuckLakeVortexPrepared *prepared);
void ducklake_vortex_prepare_free(DuckLakeVortexPrepared *prepared);
char *ducklake_vortex_bind(const DuckLakeVortexBindInput *input);
void ducklake_vortex_build_error_free(char *error);
DuckLakeVortexQueryOutput *ducklake_vortex_query(const DuckLakeVortexQueryInput *input);
const char *ducklake_vortex_query_error(const DuckLakeVortexQueryOutput *output);
const char *ducklake_vortex_query_diagnostics(const DuckLakeVortexQueryOutput *output);
uint64_t ducklake_vortex_query_count(const DuckLakeVortexQueryOutput *output);
uint8_t ducklake_vortex_query_row(const DuckLakeVortexQueryOutput *output, uint64_t index, DuckLakeVortexQueryRow *row);
void ducklake_vortex_query_free(DuckLakeVortexQueryOutput *output);
}
