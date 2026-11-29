#include "native_vortex_fixture.hpp"
#include "ducklake_extension.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/client_context.hpp"
#include "storage/ducklake_vortex_dynamic.hpp"
#include "storage/ducklake_vortex_optimizer.hpp"
#include "vortex_extension.hpp"

#include <chrono>
#include <condition_variable>
#include <iostream>
#include <mutex>
#include <system_error>
#include <thread>

using namespace duckdb;
using namespace duckdb::vortex_test;

#ifdef DUCKLAKE_ENABLE_VORTEX_DYNAMIC
void VerifySerialLireBudget();
#endif

static string RunStatement(Connection &caller, const string &request) {
	auto result = SQL(caller, request);
	return result->RowCount() == 1 && result->ColumnCount() == 1 && result->types[0] == LogicalType::JSON()
	           ? result->GetValue(0, 0).ToString()
	           : "null";
}

struct OptimizerGate {
	explicit OptimizerGate(string stage_p) : stage(std::move(stage_p)) {
	}
	void Observe(const string &point) {
		if (point != stage) {
			return;
		}
		std::unique_lock<std::mutex> guard(lock);
		if (!released) {
			std::cout << "R7 PAUSE " << point << std::endl;
			changed.wait(guard, [&] { return released; });
		}
	}
	void Release() {
		std::lock_guard<std::mutex> guard(lock);
		released = true;
		changed.notify_all();
	}
	void Reply(const string &value) {
		std::lock_guard<std::mutex> guard(lock);
		std::cout << "R7 " << value << std::endl;
	}
	const string stage;
	std::mutex lock;
	std::condition_variable changed;
	bool released = false;
};

static void RunOptimizerCommands(Connection &caller, const string &stage) {
	auto gate = std::make_shared<OptimizerGate>(stage);
	const string reject_prefix = "expect-error:";
	try {
		string request;
		while (std::getline(std::cin, request)) {
			if (request == "resume-optimizer") {
				auto state = DuckLakeVortexOptimizer::Resume(
				    *caller.context, "lake", "main", "items", "knn", [gate](const string &point) { gate->Observe(point); });
				gate->Reply("[\"" + state + "\"]");
			} else if (request == "continue-optimizer") {
				gate->Release();
				gate->Reply("null");
			} else if (StringUtil::StartsWith(request, reject_prefix)) {
				const auto separator = request.find('\t', reject_prefix.size());
				Require(separator != string::npos, "Expected a SQL error and statement");
				const auto expected = request.substr(reject_prefix.size(), separator - reject_prefix.size());
				auto result = caller.Query(request.substr(separator + 1));
				Require(result->HasError() && StringUtil::Contains(result->GetError(), expected),
				        "Unexpected optimizer SQL result: " + result->ToString());
				gate->Reply("null");
			} else {
				gate->Reply(RunStatement(caller, request));
			}
		}
	} catch (...) {
		gate->Release();
		throw;
	}
	gate->Release();
}

int main(int32_t argc, char *argv[]) {
	try {
		Require(argc == 2 || argc == 3, "Usage: ducklake_vortex_dynamic_driver ROOT [stage|during-open]");
		const string root(argv[1]);
#ifdef DUCKLAKE_ENABLE_VORTEX_DYNAMIC
		if (argc == 2 && root == "--serial-lire-budget") {
			VerifySerialLireBudget();
			return 0;
		}
#endif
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
		const string optimizer_prefix = "optimizer:";
		if (StringUtil::StartsWith(stage, optimizer_prefix)) {
			RunOptimizerCommands(caller, stage.substr(optimizer_prefix.size()));
			return 0;
		}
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
				} else if (!reached &&
				           ((stage == "cancel-lire-split" && point == "dynamic_lire_split") ||
				            (stage == "cancel-lire-merge" && point == "dynamic_lire_merge"))) {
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
			auto value = RunStatement(caller, request);
			std::cout << "R7 " << value << std::endl;
		}
		Require(stage.empty() || reached, "Requested dynamic Vortex observation was not reached");
		return 0;
	} catch (const std::exception &error) {
		std::cerr << error.what() << std::endl;
		return 1;
	}
}
