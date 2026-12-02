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

int main() {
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
	duckdb::DuckDB database(nullptr, &config);
	database.LoadStaticExtension<duckdb::DucklakeExtension>();
	database.LoadStaticExtension<VortexExtension>();
	duckdb::Connection connection(database);
	std::atomic<bool> finished {false};
	std::thread watcher;
	if (test_interrupt) {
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
	if (watcher.joinable()) {
		finished.store(true);
		watcher.join();
	}
}
