#include "duckdb.hpp"
#include "ducklake_extension.hpp"
#include "vortex_extension.hpp"

#include <algorithm>
#include <atomic>
#include <cstdlib>
#include <iostream>
#include <pthread.h>
#include <signal.h>
#include <string>
#include <thread>

int main(int argc, char **argv) {
	const auto test_interrupt = std::getenv("DUCKLAKE_VORTEX_TEST_INTERRUPT") != nullptr;
	sigset_t interrupts;
	if (test_interrupt) {
		sigemptyset(&interrupts);
		sigaddset(&interrupts, SIGUSR1);
		if (pthread_sigmask(SIG_BLOCK, &interrupts, nullptr) != 0) {
			return 1;
		}
	}
	duckdb::DBConfig config;
	config.SetOptionByName("threads", duckdb::Value::BIGINT(1));
	// The packaged scanner runs with signature checks. Local source builds may use their raw artifact.
	const auto allow_unsigned = argc == 2 && !std::getenv("DUCKLAKE_VORTEX_TEST_REQUIRE_SIGNED_POSTGRES");
	config.SetOptionByName("allow_unsigned_extensions", duckdb::Value::BOOLEAN(allow_unsigned));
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
	std::atomic<bool> finished {false};
	duckdb::unique_ptr<duckdb::Connection> holder;
	std::thread watcher;
	if (test_interrupt) {
		holder = duckdb::make_uniq<duckdb::Connection>(database);
		watcher = std::thread([&] {
			while (!finished.load()) {
				timespec timeout {0, 20000000};
				if (sigtimedwait(&interrupts, nullptr, &timeout) == SIGUSR1) {
					connection.Interrupt();
				}
			}
		});
	}
	std::string sql;
	while (std::getline(std::cin, sql)) {
		const auto use_holder = holder && sql.compare(0, 7, "HOLDER ") == 0;
		auto result = use_holder ? holder->Query(sql.substr(7)) : connection.Query(sql);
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
	if (watcher.joinable()) {
		finished.store(true);
		watcher.join();
	}
}
