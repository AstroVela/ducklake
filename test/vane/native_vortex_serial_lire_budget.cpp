#include "native_vortex_fixture.hpp"

#include <algorithm>
#include <iostream>
#include <numeric>

#include "inc/Core/VectorIndex.h"
#include "serial_lire.hpp"

using SPTAG::SPANN::SerialLire;
using duckdb::vortex_test::Require;

static void RequireBudgetError(const std::function<void()> &action, const char *expected) {
	try {
		action();
	} catch (const std::runtime_error &error) {
		Require(std::string(error.what()) == expected, error.what());
		return;
	}
	Require(false, std::string("Expected budget rejection: ") + expected);
}

void VerifySerialLireBudget() {
	constexpr uint32_t ROUND_STEPS = 16;
	constexpr uint32_t CANDIDATE_STEPS = 100000;
	constexpr uint64_t ROUND_BYTES = 64ULL * 1024 * 1024;
	const auto *work_error = "SPFresh serial LIRE work budget exceeded";
	std::vector<uint32_t> rounds;
	const std::function<void(const std::string &)> observe = [&](const std::string &stage) {
		Require(stage == "dynamic_lire_drain", "Unexpected serial LIRE queue stage");
		rounds.push_back(0);
	};
	SerialLire queue(observe);
	auto job = [&](uint32_t steps) {
		return [&, steps] {
			rounds.back() += steps;
		};
	};

	RequireBudgetError([&] { queue.Enqueue(job(17), 17); }, work_error);
	queue.Enqueue(job(13), 13);
	queue.Enqueue(
	    [&] {
		    rounds.back() += 4;
		    queue.Enqueue(job(12), 12);
	    },
	    4);
	queue.Drain();
	Require(rounds == std::vector<uint32_t> {13, 16}, "Serial LIRE did not defer the entire four-step job");

	uint32_t remaining = CANDIDATE_STEPS - 29;
	while (remaining > 0) {
		const auto steps = std::min(remaining, ROUND_STEPS);
		queue.Enqueue(job(steps), steps);
		remaining -= steps;
	}
	RequireBudgetError([&] { queue.Enqueue(job(1), 1); }, work_error);
	queue.Drain();
	const auto candidate_steps = std::accumulate(rounds.begin(), rounds.end(), uint32_t(0));
	const auto peak_round_steps = *std::max_element(rounds.begin(), rounds.end());
	Require(candidate_steps == CANDIDATE_STEPS && peak_round_steps == ROUND_STEPS,
	        "The serial LIRE queue did not execute the exact candidate budget");
	const auto step_rounds = rounds.size();
	RequireBudgetError([&] { queue.Enqueue(job(1), 1); }, work_error);
	queue.Drain();
	Require(rounds.size() == step_rounds, "A rejected job remained queued after draining");

	rounds.clear();
	SerialLire bytes(observe);
	const auto byte_job_steps = ROUND_STEPS / 2;
	auto charge_first_job = [&] {
		bytes.ChargeRead(ROUND_BYTES - 1);
		bytes.Charge(ROUND_BYTES - 1);
		rounds.back() += byte_job_steps;
	};
	auto charge_second_job = [&] {
		bytes.ChargeRead(1);
		RequireBudgetError([&] { bytes.ChargeRead(1); }, "SPFresh serial LIRE posting read budget exceeded");
		bytes.Charge(1);
		RequireBudgetError([&] { bytes.Charge(1); }, "SPFresh serial LIRE posting byte budget exceeded");
		rounds.back() += byte_job_steps;
	};
	for (int round = 0; round < 2; ++round) {
		bytes.Enqueue(charge_first_job, byte_job_steps);
		bytes.Enqueue(charge_second_job, byte_job_steps);
	}
	bytes.Drain();
	Require(rounds == std::vector<uint32_t> {ROUND_STEPS, ROUND_STEPS},
	        "The serial LIRE byte checks did not execute two jobs in each of two rounds");

	std::cout << "R7 {\"candidate_steps\":" << candidate_steps << ",\"step_rounds\":" << step_rounds
	          << ",\"peak_round_steps\":" << peak_round_steps << ",\"round_read_bytes\":" << ROUND_BYTES
	          << ",\"round_write_bytes\":" << ROUND_BYTES << ",\"byte_rounds\":" << rounds.size()
	          << ",\"byte_jobs_per_round\":2"
	          << ",\"rejected_candidate_extra_steps\":1,\"rejected_round_extra_steps\":1"
	          << ",\"rejected_round_extra_read_bytes\":1,\"rejected_round_extra_write_bytes\":1}" << std::endl;
}
