#include "duckdb.hpp"
#include "ducklake_extension.hpp"
#include "vortex_extension.hpp"

#include <algorithm>
#include <iostream>
#include <string>

int main(int argc, char **argv) {
	duckdb::DBConfig config;
	config.SetOptionByName("threads", duckdb::Value::BIGINT(1));
	// An explicit path allows the locally built PostgreSQL scanner in this test driver.
	config.SetOptionByName("allow_unsigned_extensions", duckdb::Value::BOOLEAN(argc == 2));
	duckdb::DuckDB database(nullptr, &config);
	database.LoadStaticExtension<duckdb::DucklakeExtension>();
	database.LoadStaticExtension<VortexExtension>();
	duckdb::Connection connection(database);
	if (argc == 2) {
		auto loaded = connection.Query("LOAD " + duckdb::Value(argv[1]).ToSQLString());
		if (loaded->HasError()) {
			std::cerr << loaded->GetError() << std::endl;
			return 1;
		}
	}
	std::string sql;
	while (std::getline(std::cin, sql)) {
		auto result = connection.Query(sql);
		if (result->HasError()) {
			auto error = result->GetError();
			std::replace(error.begin(), error.end(), '\n', ' ');
			std::cout << "ERROR " << error << std::endl;
		} else if (result->RowCount() == 1 && result->ColumnCount() == 1) {
			std::cout << "OK " << result->GetValue(0, 0).ToString() << std::endl;
		} else {
			std::cout << "OK" << std::endl;
		}
	}
}
