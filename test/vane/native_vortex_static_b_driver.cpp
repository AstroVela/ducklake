#include "duckdb.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "ducklake_extension.hpp"
#include "storage/ducklake_catalog.hpp"
#include "storage/ducklake_transaction.hpp"
#include "storage/ducklake_vortex_remote_observer.hpp"
#include "storage/ducklake_vortex_query_ffi.hpp"
#include "vortex_extension.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <fstream>
#include <iostream>
#include <memory>
#include <pthread.h>
#include <signal.h>
#include <sstream>
#include <string>
#include <thread>
#include <unistd.h>

namespace {
std::atomic<bool> release_copy_test {false};

int64_t WaitForPostgresCopyTest(int64_t row) {
	auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
	while (!release_copy_test.load()) {
		if (std::chrono::steady_clock::now() >= deadline) {
			throw duckdb::IOException("Timed out waiting to release the PostgreSQL COPY test");
		}
		std::this_thread::sleep_for(std::chrono::milliseconds(2));
	}
	return row;
}

class InterruptMetadataCommit final : public duckdb::ClientContextState {
public:
	explicit InterruptMetadataCommit(duckdb::Connection &caller) : caller(caller) {
	}

	void QueryBegin(duckdb::ClientContext &context) override {
		if (context.GetCurrentQuery() == "COMMIT") {
			caller.Interrupt();
		}
	}

private:
	duckdb::Connection &caller;
};

// A single PROFILE VORTEX command collects one bounded timeline. The test
// coordinator uses the same Linux MONOTONIC clock for nested broker spans.
class RemoteStageTrace final : public duckdb::DuckLakeVortexRemoteStageObserver {
public:
	void OnStage(const char *stage, uint64_t length) noexcept override {
		if (length == 11 && std::memcmp(stage, "remote_wait", 11) == 0) {
			return;
		}
		const auto index = count.fetch_add(1);
		if (index >= events.size()) {
			return;
		}
		auto &event = events[index];
		timespec now {};
		if (length == 0 || length >= sizeof(event.name) || clock_gettime(CLOCK_MONOTONIC, &now) != 0) {
			return;
		}
		std::memcpy(event.name, stage, length);
		event.ns = int64_t(now.tv_sec) * 1000000000 + now.tv_nsec;
	}

	std::string Encode() const {
		const auto size = count.load();
		if (size > events.size()) {
			return {};
		}
		std::ostringstream result;
		for (size_t i = 0; i < size; ++i) {
			if (!events[i].ns) {
				return {};
			}
			result << (i ? "," : "") << events[i].name << "=" << events[i].ns;
		}
		return result.str();
	}

private:
	struct Event {
		char name[32] {};
		int64_t ns = 0;
	};
	std::array<Event, 96> events {};
	std::atomic<size_t> count {0};
};

class RemoteAdmissionGate final : public duckdb::DuckLakeVortexRemoteAdmissionObserver {
public:
	explicit RemoteAdmissionGate(const char *directory) : directory(directory) {
	}

	bool OnAdmitted(duckdb::ClientContext &context) noexcept override {
		if (used.exchange(true)) {
			return false;
		}
		try {
			std::ofstream marker(directory + "/admitted");
			marker << "admitted\n";
			marker.close();
			if (!marker) {
				return true;
			}
			auto deadline = std::chrono::steady_clock::now() + std::chrono::minutes(5);
			const auto release = directory + "/release";
			while (access(release.c_str(), F_OK) != 0) {
				if (context.IsInterrupted() || std::chrono::steady_clock::now() >= deadline) {
					return true;
				}
				std::this_thread::sleep_for(std::chrono::milliseconds(10));
			}
			return false;
		} catch (...) {
			return true;
		}
	}

private:
	std::string directory;
	std::atomic<bool> used {false};
};

duckdb::unique_ptr<duckdb::MaterializedQueryResult> CommitOnWorker(duckdb::Connection &connection) {
	auto pending = connection.PendingQuery("COMMIT");
	const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(15);
	// Check the executor without claiming its task so COMMIT runs on the scheduler worker.
	while (!pending->HasError() && !duckdb::PendingQueryResult::IsResultReady(pending->CheckPulse())) {
		if (std::chrono::steady_clock::now() >= deadline) {
			throw duckdb::IOException("Timed out waiting for the PostgreSQL COMMIT worker");
		}
		std::this_thread::sleep_for(std::chrono::milliseconds(2));
	}
	if (pending->HasError()) {
		return duckdb::make_uniq<duckdb::MaterializedQueryResult>(pending->GetErrorObject());
	}
	return duckdb::unique_ptr_cast<duckdb::QueryResult, duckdb::MaterializedQueryResult>(pending->Execute());
}
} // namespace

int main(int argc, char **argv) {
	const auto test_interrupt = std::getenv("DUCKLAKE_VORTEX_TEST_INTERRUPT") != nullptr;
	sigset_t interrupts;
	if (test_interrupt) {
		sigemptyset(&interrupts);
		sigaddset(&interrupts, SIGUSR1);
		sigaddset(&interrupts, SIGUSR2);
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
	if (const auto gate = std::getenv("DUCKLAKE_VORTEX_TEST_ADMISSION_GATE")) {
		connection.context->registered_state->Insert(duckdb::DuckLakeVortexRemoteAdmissionObserver::KEY,
		                                             duckdb::make_shared_ptr<RemoteAdmissionGate>(gate));
	}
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
		if (const auto gate = std::getenv("DUCKLAKE_VORTEX_TEST_HOLDER_ADMISSION_GATE")) {
			holder->context->registered_state->Insert(duckdb::DuckLakeVortexRemoteAdmissionObserver::KEY,
			                                             duckdb::make_shared_ptr<RemoteAdmissionGate>(gate));
		}
		connection.CreateScalarFunction("wait_for_postgres_copy_test", WaitForPostgresCopyTest);
		watcher = std::thread([&] {
			while (!finished.load()) {
				timespec timeout {0, 20000000};
				auto received = sigtimedwait(&interrupts, nullptr, &timeout);
				if (received == SIGUSR1) {
					connection.Interrupt();
				} else if (received == SIGUSR2) {
					release_copy_test.store(true);
				}
			}
		});
	}
	const std::string interrupt_commit = "INTERRUPT POSTGRES COMMIT ";
	const std::string fail_flush_finalize = "FAIL FLUSH FINALIZE ";
	const std::string start_holder = "START HOLDER ";
	const std::string profile = "PROFILE VORTEX ";
	std::thread holder_worker;
	duckdb::unique_ptr<duckdb::MaterializedQueryResult> holder_result;
	std::string sql;
	while (std::getline(std::cin, sql)) {
		release_copy_test.store(false);
		const bool open_recent = sql == "VORTEX CACHE OPEN RECENT TIMED" || sql == "VORTEX CACHE OPEN RECENT DIAGNOSTIC";
		const bool open_deferred =
		    sql == "VORTEX CACHE OPEN DEFERRED TIMED" || sql == "VORTEX CACHE OPEN DEFERRED DIAGNOSTIC";
		const bool open_off = sql == "VORTEX CACHE OPEN OFF TIMED" || sql == "VORTEX CACHE OPEN OFF DIAGNOSTIC";
		const bool open_cache = open_recent || open_deferred || open_off;
		if (open_cache || sql == "VORTEX CACHE STATS" || sql == "VORTEX CACHE CLOSE STATS") {
			DuckLakeVortexQueryOutput *output;
			if (open_cache) {
				const uint8_t policy = open_deferred ? 2 : (open_recent ? 1 : 0);
				output = ducklake_vortex_remote_open_test_cache(policy, sql.find("DIAGNOSTIC") != std::string::npos);
			} else if (sql == "VORTEX CACHE CLOSE STATS") {
				output = ducklake_vortex_remote_shutdown();
			} else {
				output = ducklake_vortex_remote_cache_stats();
			}
			std::unique_ptr<DuckLakeVortexQueryOutput, decltype(&ducklake_vortex_query_free)> stats(
			    output, ducklake_vortex_query_free);
			if (auto error = ducklake_vortex_query_error(stats.get())) {
				std::string message(error);
				std::replace(message.begin(), message.end(), '\n', ' ');
				std::cout << "ERROR " << message << std::endl;
			} else {
				std::cout << "OK " << ducklake_vortex_query_diagnostics(stats.get()) << std::endl;
			}
			continue;
		}
		if (test_interrupt && sql.compare(0, fail_flush_finalize.size(), fail_flush_finalize) == 0) {
			auto &context = *connection.context;
			context.RunFunctionInTransaction([&] {
				auto &catalog = duckdb::Catalog::GetCatalog(context, sql.substr(fail_flush_finalize.size()));
				int checks = 0;
				catalog.Cast<duckdb::DuckLakeCatalog>().SetQueryCallback(
				    [checks](const std::string &query, std::chrono::steady_clock::duration) mutable {
					    if (query.find("transaction_read_only") != std::string::npos &&
					        query.find("row_security") != std::string::npos && ++checks == 3) {
						    throw duckdb::IOException("Injected PostgreSQL flush finalization failure");
					    }
				    });
			});
			std::cout << "OK" << std::endl;
			continue;
		}
		if (test_interrupt && sql.compare(0, interrupt_commit.size(), interrupt_commit) == 0) {
			auto &context = *connection.context;
			context.RunFunctionInTransaction([&] {
				auto &catalog = duckdb::Catalog::GetCatalog(context, sql.substr(interrupt_commit.size()));
				auto &transaction = duckdb::DuckLakeTransaction::Get(context, catalog);
				transaction.GetConnection().context->registered_state->Insert(
				    "interrupt_metadata_commit", duckdb::make_shared_ptr<InterruptMetadataCommit>(connection));
			});
			sql = "COMMIT";
		}
		const auto use_holder = holder && sql.compare(0, 7, "HOLDER ") == 0;
		duckdb::unique_ptr<duckdb::MaterializedQueryResult> result;
		if (holder && sql.compare(0, start_holder.size(), start_holder) == 0) {
			if (holder_worker.joinable()) {
				std::cout << "ERROR PostgreSQL holder is already active" << std::endl;
				continue;
			}
			const auto query = sql.substr(start_holder.size());
			holder_worker = std::thread([&, query] { holder_result = holder->Query(query); });
			std::cout << "OK" << std::endl;
			continue;
		}
		duckdb::shared_ptr<RemoteStageTrace> trace;
		if (sql.compare(0, profile.size(), profile) == 0) {
			trace = duckdb::make_shared_ptr<RemoteStageTrace>();
			auto &states = *connection.context->registered_state;
			states.Insert(RemoteStageTrace::KEY, trace);
			sql.erase(0, profile.size());
			trace->Mark("sql");
			result = connection.Query(sql);
			trace->Mark("end");
			states.Remove(RemoteStageTrace::KEY);
		} else if (holder && sql == "JOIN HOLDER") {
			if (!holder_worker.joinable()) {
				std::cout << "ERROR No PostgreSQL holder is active" << std::endl;
				continue;
			}
			holder_worker.join();
			result = std::move(holder_result);
		} else if (test_interrupt && sql == "WORKER COMMIT") {
			result = CommitOnWorker(connection);
		} else {
			result = use_holder ? holder->Query(sql.substr(7)) : connection.Query(sql);
		}
		if (result->HasError()) {
			auto error = result->GetError();
			std::replace(error.begin(), error.end(), '\n', ' ');
			std::cout << "ERROR " << error << std::endl;
		} else if (trace) {
			auto timeline = trace->Encode();
			if (result->RowCount() != 1 || result->ColumnCount() != 1 || timeline.empty()) {
				std::cout << "ERROR Invalid Vortex profile response" << std::endl;
			} else {
				std::cout << "OK " << timeline << '\t' << result->GetValue(0, 0).ToString() << std::endl;
			}
		} else if (result->RowCount() == 1 && result->ColumnCount() == 1) {
			std::cout << "OK " << result->GetValue(0, 0).ToString() << std::endl;
		} else {
			std::cout << "OK" << std::endl;
		}
	}
	if (holder_worker.joinable()) {
		holder->Interrupt();
		holder_worker.join();
	}
	if (watcher.joinable()) {
		finished.store(true);
		watcher.join();
	}
	// EOF is an orderly worker stop, not a crash. Wait for the persistent
	// cache's async insertion queue before allowing a new process to open it.
	std::unique_ptr<DuckLakeVortexQueryOutput, decltype(&ducklake_vortex_query_free)> closed(
	    ducklake_vortex_remote_shutdown(), ducklake_vortex_query_free);
	if (auto error = ducklake_vortex_query_error(closed.get())) {
		std::cerr << error << std::endl;
		return 1;
	}
	return 0;
}
