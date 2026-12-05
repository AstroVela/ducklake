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
#include <functional>

namespace duckdb {

class DuckLakeTableEntry;
class ParsedExpression;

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

	//! Visit only free table-column references, preserving lexical lambda parameters.
	static void VisitFreeColumns(unique_ptr<ParsedExpression> &expression,
	                             const std::function<void(unique_ptr<ParsedExpression> &)> &visitor);
	//! Bind current sort expressions to a historical physical layout by immutable field ID.
	static DuckLakeSort ForLayout(const DuckLakeSort &sort_data, const DuckLakeTableEntry &current,
	                              const DuckLakeTableEntry &layout);
	//! Render the already-mapped logical order for the inline delete-position query.
	static string BuildSortOrderSQL(const DuckLakeSort &sort_data);
};

} // namespace duckdb
