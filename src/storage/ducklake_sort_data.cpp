#include "storage/ducklake_sort_data.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckdb/parser/expression/cast_expression.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/parser.hpp"
#include "storage/ducklake_table_entry.hpp"

namespace duckdb {

DuckLakeSort DuckLakeSort::ForLayout(const DuckLakeSort &sort_data, const DuckLakeTableEntry &current,
                                     const DuckLakeTableEntry &layout) {
	DuckLakeSort result = sort_data;
	std::function<void(unique_ptr<ParsedExpression> &)> rewrite;
	rewrite = [&](unique_ptr<ParsedExpression> &expr) {
		if (expr->GetExpressionClass() != ExpressionClass::COLUMN_REF) {
			ParsedExpressionIterator::EnumerateChildren(*expr, rewrite);
			return;
		}
		auto &column = expr->Cast<ColumnRefExpression>();
		if (column.IsQualified()) {
			throw BinderException("DuckLake sort expressions require unqualified columns");
		}
		for (auto &field : current.GetFieldData().GetFieldIds()) {
			if (!StringUtil::CIEquals(field->Name(), column.GetColumnName())) {
				continue;
			}
			auto historical = layout.GetFieldId(field->GetFieldIndex());
			if (historical) {
				expr = make_uniq<ColumnRefExpression>(historical->Name());
				if (historical->Type() != field->Type()) {
					expr = make_uniq<CastExpression>(field->Type(), std::move(expr));
				}
			} else {
				// The normal file mapper supplies the initial default for a field
				// that was added after these physical rows were written.
				auto value = field->GetColumnData().initial_default;
				expr = make_uniq<CastExpression>(field->Type(), make_uniq<ConstantExpression>(std::move(value)));
			}
			return;
		}
		throw BinderException("DuckLake sort column %s is not a physical field", column.GetColumnName());
	};
	for (auto &field : result.fields) {
		if (field.dialect != "duckdb") {
			continue;
		}
		auto expressions = Parser::ParseExpressionList(field.expression);
		if (expressions.size() != 1) {
			throw BinderException("Expected one DuckLake sort expression");
		}
		rewrite(expressions[0]);
		field.expression = expressions[0]->ToString();
	}
	return result;
}

string DuckLakeSort::BuildSortOrderSQL(const DuckLakeSort &sort_data) {
	string result;
	for (auto &field : sort_data.fields) {
		if (field.dialect != "duckdb") {
			continue;
		}
		if (!result.empty()) {
			result += ", ";
		}
		result += field.expression;
		result += (field.sort_direction == OrderType::ASCENDING) ? " ASC" : " DESC";
		result += (field.null_order == OrderByNullType::NULLS_FIRST) ? " NULLS FIRST" : " NULLS LAST";
	}
	return result;
}

} // namespace duckdb
