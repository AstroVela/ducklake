#pragma once

#include "inc/Helper/ThreadPool.h"

#include <cstdint>
#include <deque>
#include <functional>
#include <memory>
#include <stdexcept>
#include <string>
#include <utility>

namespace SPTAG::SPANN {

// Only the writer of a private DuckLake candidate owns this queue.
class SerialLire {
public:
	explicit SerialLire(const std::function<void(const std::string &)> &check_p) : check(check_p) {
	}

	void Enqueue(std::unique_ptr<Helper::ThreadPool::Job> job, uint32_t steps, bool first = false) {
		if (steps == 0 || steps > ROUND_STEPS || steps > remaining_steps) {
			throw std::runtime_error("SPFresh serial LIRE work budget exceeded");
		}
		remaining_steps -= steps;
		if (first) {
			queue.push_front({std::move(job), steps});
		} else {
			queue.push_back({std::move(job), steps});
		}
	}

	void Enqueue(std::function<void()> action, uint32_t steps) {
		struct Job : Helper::ThreadPool::Job {
			explicit Job(std::function<void()> action_p) : action(std::move(action_p)) {
			}

			void exec(IAbortOperation *) override {
				action();
			}

			std::function<void()> action;
		};
		Enqueue(std::make_unique<Job>(std::move(action)), steps);
	}

	void Charge(uint64_t bytes) {
		if (bytes > remaining_bytes) {
			throw std::runtime_error("SPFresh serial LIRE posting byte budget exceeded");
		}
		remaining_bytes -= bytes;
	}

	void ChargeRead(uint64_t bytes) {
		if (bytes > remaining_read_bytes) {
			throw std::runtime_error("SPFresh serial LIRE posting read budget exceeded");
		}
		remaining_read_bytes -= bytes;
	}

	void Drain() {
		Helper::ThreadPool::Abort abort(false);
		while (!queue.empty()) {
			Check("dynamic_lire_drain");
			remaining_bytes = ROUND_BYTES;
			remaining_read_bytes = ROUND_BYTES;
			uint32_t allowance = ROUND_STEPS;
			while (!queue.empty() && queue.front().steps <= allowance) {
				auto work = std::move(queue.front());
				queue.pop_front();
				allowance -= work.steps;
				work.job->exec(&abort);
			}
		}
	}

	void Check(const std::string &stage) const {
		check(stage);
	}

private:
	static constexpr uint32_t ROUND_STEPS = 16;
	static constexpr uint64_t ROUND_BYTES = 64ULL * 1024 * 1024;

	struct Work {
		std::unique_ptr<Helper::ThreadPool::Job> job;
		uint32_t steps;
	};
	std::deque<Work> queue;
	const std::function<void(const std::string &)> &check;
	uint32_t remaining_steps = 100000;
	uint64_t remaining_bytes = 0;
	uint64_t remaining_read_bytes = ROUND_BYTES;
};

} // namespace SPTAG::SPANN
