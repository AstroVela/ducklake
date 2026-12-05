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
class ClientContext;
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
	static void VisitFreeColumns(ClientContext &context, const DuckLakeTableEntry &table,
	                             unique_ptr<ParsedExpression> &expression,
	                             const std::function<void(unique_ptr<ParsedExpression> &)> &visitor,
	                             const vector<string> &avoid_capture = {});
	//! Bind current sort expressions to a historical physical layout by immutable field ID.
	static DuckLakeSort ForLayout(ClientContext &context, const DuckLakeSort &sort_data,
	                              const DuckLakeTableEntry &current,
	                              const DuckLakeTableEntry &layout);
};

} // namespace duckdb
