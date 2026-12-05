#include "storage/ducklake_sort_data.hpp"
#include "common/ducklake_util.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/expression/lambda_expression.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/parser.hpp"
#include "storage/ducklake_table_entry.hpp"

namespace duckdb {

static bool SameChildIdentity(const DuckLakeFieldId &current, const DuckLakeFieldId &historical) {
	if (current.Children().size() != historical.Children().size()) {
		return false;
	}
	for (idx_t i = 0; i < current.Children().size(); i++) {
		auto &left = *current.Children()[i];
		auto &right = *historical.Children()[i];
		if (left.GetFieldIndex() != right.GetFieldIndex() || left.Name() != right.Name() ||
		    !SameChildIdentity(left, right)) {
			return false;
		}
	}
	return true;
}

static string LayoutSortValue(const DuckLakeFieldId &current, optional_ptr<const DuckLakeFieldId> historical,
                              const string &source) {
	auto cast = [&](const string &expression) {
		return "CAST(" + expression + " AS " + current.Type().ToString() + ")";
	};
	if (!historical) {
		// The file mapper also supplies the initial default for newly added fields.
		return cast(current.GetColumnData().initial_default.ToSQLString());
	}
	auto same_children = SameChildIdentity(current, *historical);
	if (same_children && current.Type() == historical->Type()) {
		return source;
	}
	if (current.Type().id() == LogicalTypeId::STRUCT && historical->Type().id() == LogicalTypeId::STRUCT) {
		// Ordinary DuckLake STRUCTs can evolve by a nested rename, add or drop.
		// A plain STRUCT cast maps by name, not field ID, and can silently lose values.
		string packed = "struct_pack(";
		for (auto &child : current.Children()) {
			if (packed != "struct_pack(") {
				packed += ", ";
			}
			optional_ptr<const DuckLakeFieldId> old_child;
			for (auto &candidate : historical->Children()) {
				if (candidate->GetFieldIndex() == child->GetFieldIndex()) {
					old_child = *candidate;
					break;
				}
			}
			string old_value;
			if (old_child) {
				old_value =
				    "struct_extract(" + source + ", " + DuckLakeUtil::SQLLiteralToString(old_child->Name()) + ")";
			}
			packed += DuckLakeUtil::SQLIdentifierToString(child->Name()) +
			          " := " + LayoutSortValue(*child, old_child, old_value);
		}
		packed += ")";
		return "CASE WHEN (" + source + ") IS NULL THEN " + cast("NULL") + " ELSE " + cast(packed) + " END";
	}
	if (!same_children) {
		// Do not turn an unsupported nested layout rewrite into a successful but
		// incorrectly sorted file. Vortex's supported FLOAT[] has no nested fields.
		throw NotImplementedException("DuckLake sort cannot remap a changed nested collection layout");
	}
	return cast(source);
}

void DuckLakeSort::VisitFreeColumns(unique_ptr<ParsedExpression> &expression,
                                    const std::function<void(unique_ptr<ParsedExpression> &)> &visitor) {
	vector<case_insensitive_set_t> scopes;
	std::function<void(unique_ptr<ParsedExpression> &, bool)> visit;
	visit = [&](unique_ptr<ParsedExpression> &expr, bool lambda_child) {
		if (expr->GetExpressionClass() == ExpressionClass::COLUMN_REF) {
			auto &column = expr->Cast<ColumnRefExpression>();
			if (!column.IsQualified()) {
				for (auto &scope : scopes) {
					if (scope.count(column.GetColumnName())) {
						return;
					}
				}
			}
			visitor(expr);
			return;
		}
		if (expr->GetExpressionClass() == ExpressionClass::LAMBDA) {
			auto &lambda = expr->Cast<LambdaExpression>();
			// The single-arrow syntax can also be JSON access. Only a known
			// lambda function or the explicit keyword introduces a scope.
			if (lambda_child || lambda.syntax_type == LambdaSyntaxType::LAMBDA_KEYWORD) {
				string error;
				auto parameters = lambda.ExtractColumnRefExpressions(error);
				if (error.empty()) {
					scopes.emplace_back();
					for (auto &parameter : parameters) {
						auto &column = parameter.get().Cast<ColumnRefExpression>();
						if (column.IsQualified()) {
							throw BinderException("DuckLake sort lambda parameters must be unqualified");
						}
						scopes.back().insert(column.GetColumnName());
					}
					visit(lambda.expr, false);
					scopes.pop_back();
					return;
				}
			}
		}
		bool lambda_function = expr->GetExpressionClass() == ExpressionClass::FUNCTION &&
		                       expr->Cast<FunctionExpression>().IsLambdaFunction();
		ParsedExpressionIterator::EnumerateChildren(
		    *expr, [&](unique_ptr<ParsedExpression> &child) { visit(child, lambda_function); });
	};
	visit(expression, false);
}

DuckLakeSort DuckLakeSort::ForLayout(const DuckLakeSort &sort_data, const DuckLakeTableEntry &current,
                                     const DuckLakeTableEntry &layout) {
	DuckLakeSort result = sort_data;
	auto rewrite = [&](unique_ptr<ParsedExpression> &expr) {
		auto &column = expr->Cast<ColumnRefExpression>();
		if (column.IsQualified()) {
			throw BinderException("DuckLake sort expressions require unqualified columns");
		}
		for (auto &field : current.GetFieldData().GetFieldIds()) {
			if (!StringUtil::CIEquals(field->Name(), column.GetColumnName())) {
				continue;
			}
			auto historical = layout.GetFieldId(field->GetFieldIndex());
			auto source = historical ? DuckLakeUtil::SQLIdentifierToString(historical->Name()) : string();
			auto mapped = Parser::ParseExpressionList(LayoutSortValue(*field, historical, source));
			if (mapped.size() != 1) {
				throw InternalException("Invalid DuckLake physical sort expression");
			}
			// Named function arguments are stored as aliases on their expression.
			// Replacing the node must not remove the argument name.
			mapped[0]->SetAlias(expr->GetAlias());
			expr = std::move(mapped[0]);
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
		VisitFreeColumns(expressions[0], rewrite);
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
