#include "native_vortex_fixture.hpp"
#include "ducklake_extension.hpp"
#include "duckdb/main/client_context.hpp"
#include "storage/ducklake_vortex_dynamic.hpp"
#include "vortex_extension.hpp"

#include <iostream>

using namespace duckdb;
using namespace duckdb::vortex_test;

int main(int32_t argc, char *argv[]) {
	try {
		Require(argc == 2 || argc == 3, "Usage: ducklake_vortex_dynamic_driver ROOT [stage|during-open]");
		const string root(argv[1]);
		const string stage = argc == 3 ? argv[2] : "";
		DuckDB database(nullptr);
		database.LoadStaticExtension<DucklakeExtension>();
		database.LoadStaticExtension<VortexExtension>();
		Connection caller(database);
		SQL(caller, "SET threads=2; SET autoinstall_known_extensions=false; SET autoload_known_extensions=false;"
		            "LOAD parquet; LOAD json; ATTACH " +
		                Value("ducklake:" + root + "/metadata.ducklake").ToSQLString() + " AS lake(DATA_PATH " +
		                Value(root + "/data").ToSQLString() + ",DATA_INLINING_ROW_LIMIT 1000)");
		auto observer = make_shared_ptr<DuckLakeVortexDynamicObserver>();
		bool reached = false;
		string pending;
		if (stage == "during-open") {
			Require(bool(std::getline(std::cin, pending)), "Missing queued SQL operation");
		}
		if (!stage.empty()) {
			observer->observe = [&](const string &point) {
				if (!reached && stage == "during-open" && point == "dynamic_after_open") {
					reached = true;
					Connection other(database);
					SQL(other, pending);
				} else if (!reached && point == stage) {
					reached = true;
					std::cout << "R7 PAUSE " << point << std::endl;
					string response;
					Require(bool(std::getline(std::cin, response)) && response == "continue",
					        "Dynamic Vortex crash handshake closed");
				}
			};
			caller.context->registered_state->Insert(DuckLakeVortexDynamicObserver::KEY, observer);
		}
		string request;
		while (std::getline(std::cin, request)) {
			auto result = SQL(caller, request);
			auto value =
			    result->RowCount() == 1 && result->ColumnCount() == 1 && result->types[0] == LogicalType::JSON()
			        ? result->GetValue(0, 0).ToString()
			        : "null";
			std::cout << "R7 " << value << std::endl;
		}
		Require(stage.empty() || reached, "Requested dynamic Vortex observation was not reached");
		return 0;
	} catch (const std::exception &error) {
		std::cerr << error.what() << std::endl;
		return 1;
	}
}
