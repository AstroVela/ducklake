#include "duckdb.hpp"
#include "ducklake_extension.hpp"
#include "vortex_extension.hpp"

#include <algorithm>
#include <iostream>
#include <string>

int main() {
	duckdb::DBConfig config;
	config.SetOptionByName("threads", duckdb::Value::BIGINT(1));
	duckdb::DuckDB database(nullptr, &config);
	database.LoadStaticExtension<duckdb::DucklakeExtension>();
	database.LoadStaticExtension<VortexExtension>();
	duckdb::Connection connection(database);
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
