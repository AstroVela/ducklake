//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/ducklake_sort_data.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "common/index.hpp"
#include "duckdb/common/enums/order_type.hpp"

namespace duckdb {

class DuckLakeTableEntry;

struct DuckLakeSortField {
	idx_t sort_key_index = 0;
	string expression;
	string dialect;
	OrderType sort_direction;
	OrderByNullType null_order;
};

struct DuckLakeSort {
	idx_t sort_id = 0;
	vector<DuckLakeSortField> fields;

	//! Bind current sort expressions to a historical physical layout by immutable field ID.
	static DuckLakeSort ForLayout(const DuckLakeSort &sort_data, const DuckLakeTableEntry &current,
	                              const DuckLakeTableEntry &layout);
	//! Render the already-mapped logical order for the inline delete-position query.
	static string BuildSortOrderSQL(const DuckLakeSort &sort_data);
};

} // namespace duckdb
