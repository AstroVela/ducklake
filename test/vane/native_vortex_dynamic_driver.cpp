#include "native_vortex_fixture.hpp"
#include "ducklake_extension.hpp"
#include "duckdb/main/client_context.hpp"
#include "storage/ducklake_vortex_dynamic.hpp"
#include "vortex_extension.hpp"

#include <chrono>
#include <iostream>
#include <system_error>
#include <thread>

using namespace duckdb;
using namespace duckdb::vortex_test;

int main(int32_t argc, char *argv[]) {
	try {
		Require(argc == 2 || argc == 3, "Usage: ducklake_vortex_dynamic_driver ROOT [stage|during-open]");
		const string root(argv[1]);
		const string stage = argc == 3 ? argv[2] : "";
		const bool fail_posting_writer = stage == "posting-writer-start-failure";
		const string posting_writer_error = "Injected posting writer start failure";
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
		idx_t visible_rows = 0;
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
				} else if (!reached && stage == "cancel-visibility" && point == "dynamic_visibility" &&
				           ++visible_rows == 128) {
					reached = true;
					caller.Interrupt();
				} else if (!reached && fail_posting_writer && point == "dynamic_after_first_posting_writer") {
					reached = true;
					throw std::system_error(std::make_error_code(std::errc::resource_unavailable_try_again),
					                        posting_writer_error);
				} else if (!reached && stage == "delay-" + point) {
					reached = true;
					std::this_thread::sleep_for(std::chrono::milliseconds(10));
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
			if (fail_posting_writer && !reached) {
				auto rejected = caller.Query(request);
				Require(reached && rejected->HasError() &&
				            rejected->GetError().find(posting_writer_error) != string::npos,
				        "Expected a SQL error after the first posting writer started");
				std::cerr << rejected->GetError() << std::endl;
				std::cout << "R7 null" << std::endl;
				continue;
			}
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
