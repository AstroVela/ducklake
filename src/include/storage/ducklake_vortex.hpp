#pragma once

#include "common/ducklake_data_file.hpp"
#include "duckdb/common/open_file_info.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/unordered_set.hpp"
#include <functional>

namespace duckdb {

class BaseFileReader;
class ClientContext;
class DuckLakeCatalog;
class DuckLakeTableEntry;
struct DuckLakeCopyInput;
struct DuckLakeCopyOptions;

struct DuckLakeVortex {
	static DataFileFormat GetFormat(ClientContext &context, DuckLakeCatalog &catalog, TableIndex table);
	static DataFileFormat GetFormat(ClientContext &context, DuckLakeTableEntry &table);
	static void ValidateEnabled();
	static void ValidateTable(DuckLakeTableEntry &table);
	static bool IsVortex(const OpenFileInfo &file);
	static shared_ptr<BaseFileReader> CreateReader(ClientContext &context, const OpenFileInfo &file,
	                                               DuckLakeTableEntry &table);
	static DuckLakeCopyOptions CopyOptions(ClientContext &context, DuckLakeCopyInput &input);
	//! Read committed row identity and physical ordinal from a freshly written file.
	static void ScanFlushIdentities(ClientContext &context, const DuckLakeDataFile &file,
	                                const std::function<void(idx_t, int64_t, int64_t)> &visit);
};

} // namespace duckdb
