#include "storage/ducklake_sort_data.hpp"
#include "common/ducklake_util.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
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

static optional_ptr<const DuckLakeFieldId> HistoricalChild(const DuckLakeFieldId &parent,
                                                            const DuckLakeFieldId &child) {
	for (auto &candidate : parent.Children()) {
		if (candidate->GetFieldIndex() == child.GetFieldIndex()) {
			return *candidate;
		}
	}
	return nullptr;
}

static string LayoutSortValue(const DuckLakeFieldId &current, optional_ptr<const DuckLakeFieldId> historical,
                              const string &source, idx_t depth = 0) {
	auto cast = [&](const string &expression) {
		return "CAST(" + expression + " AS " + current.Type().ToString() + ")";
	};
	if (!historical) {
		// The file mapper also supplies the initial default for newly added fields.
		return cast(current.GetColumnData().initial_default.ToSQLString());
	}
	auto same_children = SameChildIdentity(current, *historical);
	if (same_children) {
		return current.Type() == historical->Type() ? source : cast(source);
	}
	if (current.Type().id() == LogicalTypeId::STRUCT && historical->Type().id() == LogicalTypeId::STRUCT) {
		// Ordinary DuckLake STRUCTs can evolve by a nested rename, add or drop.
		// A plain STRUCT cast maps by name, not field ID, and can silently lose values.
		string packed = "struct_pack(";
		for (auto &child : current.Children()) {
			if (packed != "struct_pack(") {
				packed += ", ";
			}
			auto old_child = HistoricalChild(*historical, *child);
			string old_value;
			if (old_child) {
				old_value =
				    "struct_extract(" + source + ", " + DuckLakeUtil::SQLLiteralToString(old_child->Name()) + ")";
			}
			packed += DuckLakeUtil::SQLIdentifierToString(child->Name()) +
			          " := " + LayoutSortValue(*child, old_child, old_value, depth + 1);
		}
		packed += ")";
		return "CASE WHEN (" + source + ") IS NULL THEN " + cast("NULL") + " ELSE " + cast(packed) + " END";
	}
	if ((current.Type().id() == LogicalTypeId::LIST || current.Type().id() == LogicalTypeId::ARRAY) &&
	    current.Type().id() == historical->Type().id()) {
		// Map each historical element through its field identities, retaining
		// null elements and the collection length.
		auto &element = current.GetChildByIndex(0);
		auto prior = HistoricalChild(*historical, element);
		auto parameter = "__ducklake_sort_element_" + to_string(depth);
		return cast("list_transform(" + source + ", lambda " + parameter + ": " +
		            LayoutSortValue(element, prior, parameter, depth + 1) + ")");
	}
	if (current.Type().id() == LogicalTypeId::MAP && historical->Type().id() == LogicalTypeId::MAP) {
		auto parameter = "__ducklake_sort_entry_" + to_string(depth);
		auto &key = current.GetChildByIndex(0);
		auto &value = current.GetChildByIndex(1);
		auto mapped_key = LayoutSortValue(key, HistoricalChild(*historical, key),
		                                  "struct_extract(" + parameter + ", 'key')", depth + 1);
		auto mapped_value = LayoutSortValue(value, HistoricalChild(*historical, value),
		                                    "struct_extract(" + parameter + ", 'value')", depth + 1);
		return cast("map_from_entries(list_transform(map_entries(" + source + "), lambda " + parameter +
		            ": struct_pack(key := " + mapped_key + ", value := " + mapped_value + ")))");
	}
	throw NotImplementedException("DuckLake sort cannot remap an incompatible nested layout");
}

// Follow DuckDB's catalog resolution before treating a dotted function as
// either a qualified scalar/macro or a method on a column. The latter's
// receiver lives in FunctionExpression::schema until binding.
static optional_ptr<CatalogEntry> NormalizeSortFunction(ClientContext &context, const DuckLakeTableEntry &table,
                                                        FunctionExpression &function) {
	auto catalog = function.catalog;
	auto schema = function.schema;
	Binder::BindSchemaOrCatalog(context, catalog, schema);
	EntryLookupInfo lookup(CatalogType::SCALAR_FUNCTION_ENTRY, function.function_name, QueryErrorContext());
	auto entry = Catalog::GetEntry(context, catalog, schema, lookup, OnEntryNotFound::RETURN_NULL);
	if (entry || schema.empty()) {
		return entry;
	}
	EntryLookupInfo table_lookup(CatalogType::TABLE_FUNCTION_ENTRY, function.function_name, QueryErrorContext());
	if (Catalog::GetEntry(context, catalog, schema, table_lookup, OnEntryNotFound::RETURN_NULL)) {
		return nullptr;
	}
	entry = Catalog::GetEntry(context, INVALID_CATALOG, INVALID_SCHEMA, lookup, OnEntryNotFound::RETURN_NULL);
	if (!entry) {
		return nullptr;
	}
	unique_ptr<ParsedExpression> receiver;
	if (catalog.empty()) {
		receiver = make_uniq<ColumnRefExpression>(schema);
	} else if (StringUtil::CIEquals(catalog, table.name) && table.ColumnExists(schema)) {
		// DuckDB resolves a table-qualified column before a same-named STRUCT
		// root. Sort keys explicitly disallow that qualification.
		throw InvalidInputException("Unexpected qualified column reference - only unqualified columns are supported");
	} else {
		// A dotted STRUCT field is an extraction from its unqualified root.
		vector<unique_ptr<ParsedExpression>> args;
		args.push_back(make_uniq<ColumnRefExpression>(catalog));
		args.push_back(make_uniq<ConstantExpression>(Value(schema)));
		receiver = make_uniq<FunctionExpression>("struct_extract", std::move(args));
	}
	function.children.insert(function.children.begin(), std::move(receiver));
	function.catalog = INVALID_CATALOG;
	function.schema = INVALID_SCHEMA;
	return entry;
}

static bool HasLegacyLambdaArgument(const FunctionExpression &function) {
	return function.children.size() > 1 &&
	       function.children[1]->GetExpressionClass() == ExpressionClass::LAMBDA &&
	       function.children[1]->Cast<LambdaExpression>().syntax_type != LambdaSyntaxType::LAMBDA_KEYWORD;
}

static bool SupportsLambda(optional_ptr<CatalogEntry> entry) {
	if (!entry || entry->type != CatalogType::SCALAR_FUNCTION_ENTRY) {
		return false;
	}
	auto &functions = entry->Cast<ScalarFunctionCatalogEntry>().functions.functions;
	return !functions.empty() && functions.front().GetBindLambdaCallback();
}

void DuckLakeSort::VisitFreeColumns(ClientContext &context, const DuckLakeTableEntry &table,
                                    unique_ptr<ParsedExpression> &expression,
                                    const std::function<void(unique_ptr<ParsedExpression> &)> &visitor,
                                    const vector<string> &avoid_capture) {
	case_insensitive_set_t forbidden, used;
	for (auto &name : avoid_capture) {
		forbidden.insert(name);
		used.insert(name);
	}
	if (!forbidden.empty()) {
		ParsedExpressionIterator::VisitExpression<ColumnRefExpression>(
		    *expression, [&](const ColumnRefExpression &ref) { used.insert(ref.GetColumnName()); });
		// A not-yet-normalized method receiver is stored as a function
		// qualifier. Do not generate a lambda parameter that could capture it.
		ParsedExpressionIterator::VisitExpression<FunctionExpression>(*expression, [&](const FunctionExpression &fn) {
			if (!fn.schema.empty()) {
				used.insert(fn.schema);
			}
			if (!fn.catalog.empty()) {
				used.insert(fn.catalog);
			}
		});
	}
	idx_t next_parameter = 0;
	vector<case_insensitive_map_t<string>> scopes;
	std::function<void(unique_ptr<ParsedExpression> &, bool)> visit;
	visit = [&](unique_ptr<ParsedExpression> &expr, bool lambda_child) {
		if (expr->GetExpressionClass() == ExpressionClass::COLUMN_REF) {
			auto &column = expr->Cast<ColumnRefExpression>();
			if (!column.IsQualified()) {
				for (auto scope = scopes.rbegin(); scope != scopes.rend(); ++scope) {
					auto parameter = scope->find(column.GetColumnName());
					if (parameter != scope->end()) {
						column.column_names.back() = parameter->second;
						return;
					}
				}
			}
			visitor(expr);
			return;
		}
		if (expr->GetExpressionClass() == ExpressionClass::LAMBDA) {
			auto &lambda = expr->Cast<LambdaExpression>();
			if (lambda_child || lambda.syntax_type == LambdaSyntaxType::LAMBDA_KEYWORD) {
				string error;
				auto parameters = lambda.ExtractColumnRefExpressions(error);
				if (error.empty()) {
					scopes.emplace_back();
					auto rename_parameter = [&](unique_ptr<ParsedExpression> &parameter) {
						auto &column = parameter->Cast<ColumnRefExpression>();
						if (column.IsQualified()) {
							throw BinderException("DuckLake sort lambda parameters must be unqualified");
						}
						auto original = column.GetColumnName();
						string renamed = original;
						if (forbidden.count(original)) {
							do {
								renamed = "__ducklake_sort_param_" + to_string(next_parameter++);
							} while (used.count(renamed));
							used.insert(renamed);
							column.column_names.back() = renamed;
						}
						scopes.back()[original] = std::move(renamed);
					};
					if (lambda.lhs->GetExpressionClass() == ExpressionClass::COLUMN_REF) {
						rename_parameter(lambda.lhs);
					} else {
						for (auto &parameter : lambda.lhs->Cast<FunctionExpression>().children) {
							rename_parameter(parameter);
						}
					}
					visit(lambda.expr, false);
					scopes.pop_back();
					return;
				}
			}
		}
		optional_ptr<ParsedExpression> legacy_lambda;
		if (expr->GetExpressionClass() == ExpressionClass::FUNCTION) {
			auto &function = expr->Cast<FunctionExpression>();
			if (!function.schema.empty() || HasLegacyLambdaArgument(function)) {
				auto entry = NormalizeSortFunction(context, table, function);
				// A scalar macro can accept a JSON arrow in its second argument.
				// Only the actual scalar lambda callback creates a lexical scope.
				if (HasLegacyLambdaArgument(function) && SupportsLambda(entry)) {
					legacy_lambda = *function.children[1];
				}
			}
		}
		ParsedExpressionIterator::EnumerateChildren(*expr, [&](unique_ptr<ParsedExpression> &child) {
			visit(child, legacy_lambda && legacy_lambda.get() == child.get());
		});
	};
	visit(expression, false);
}

DuckLakeSort DuckLakeSort::ForLayout(ClientContext &context, const DuckLakeSort &sort_data,
                                     const DuckLakeTableEntry &current,
                                     const DuckLakeTableEntry &layout) {
	DuckLakeSort result = sort_data;
	vector<string> historical_names;
	for (auto &field : layout.GetFieldData().GetFieldIds()) {
		historical_names.push_back(field->Name());
	}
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
		VisitFreeColumns(context, current, expressions[0], rewrite, historical_names);
		field.expression = expressions[0]->ToString();
	}
	return result;
}


} // namespace duckdb
