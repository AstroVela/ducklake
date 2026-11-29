#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <vector>

namespace duckdb {
namespace vortex_dynamic {

constexpr uint32_t DIMENSION = 8;
constexpr uint32_t MAX_VIDS = 100000;
constexpr uint32_t MAX_MUTATIONS = 1000;

struct Hit {
	uint32_t vid;
	float distance;
};

class NativeIndex {
public:
	static std::unique_ptr<NativeIndex> Seed(const std::string &path, const std::vector<float> &vectors,
	                                         const std::function<void()> &after_first_posting_writer);
	static std::unique_ptr<NativeIndex> Open(const std::string &path, bool read_only);
	~NativeIndex();

	uint32_t Total() const;
	uint32_t Live() const;
	bool Deleted(uint32_t vid) const;
	uint32_t Add(const std::vector<float> &vectors,
	             const std::function<void(const std::string &)> &serial_lire = {});
	void Delete(const std::vector<uint32_t> &vids, bool merge,
	            const std::function<void(const std::string &)> &check);
	std::vector<Hit> Search(const std::vector<float> &query, uint32_t k, const std::vector<uint8_t> &allowed = {});
	void Checkpoint(const std::string &path);
	void VerifyPostingCoverage() const;

private:
	struct State;
	explicit NativeIndex(std::unique_ptr<State> state);
	std::unique_ptr<State> state;
};

} // namespace vortex_dynamic
} // namespace duckdb
