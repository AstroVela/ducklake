#include "spfresh.hpp"

#include "inc/Core/SPANN/Index.h"
#include "inc/Core/SPANN/ExtraDynamicSearcher.h"
#include "inc/Core/SPANN/ExtraRocksDBController.h"
#include "inc/Helper/SimpleIniReader.h"

#include <algorithm>
#include <cmath>
#include <cstring>
#include <filesystem>
#include <mutex>
#include <stdexcept>
#include <omp.h>

namespace duckdb {
namespace vortex_dynamic {
namespace {
using Index = SPTAG::SPANN::Index<float>;
using NativePostings = SPTAG::SPANN::ExtraDynamicSearcher<float>;
using SPTAG::ErrorCode;
constexpr uint32_t HEADS = 64;
constexpr uint32_t PAGES = 12;
constexpr uint32_t BLOCK_ROWS = 1024;
std::mutex open_lock;

class OpenMPThreads {
public:
	~OpenMPThreads() {
		omp_set_num_threads(previous);
	}

private:
	int32_t previous = omp_get_max_threads();
};

void Check(bool ok, const char *message) {
	if (!ok) {
		throw std::runtime_error(message);
	}
}

void Check(ErrorCode code, const char *operation) {
	if (code != ErrorCode::Success) {
		throw std::runtime_error(std::string("SPFresh ") + operation + ": " + std::to_string(int32_t(code)));
	}
}

void Set(Index &index, const char *section, const char *name, const std::string &value) {
	Check(index.SetParameter(name, value.c_str(), section), name);
}

void Paths(Index &index, const std::string &root) {
	Set(index, "Base", "IndexDirectory", root);
	Set(index, "Base", "DeletedIDs", root + "/versions.bin");
	Set(index, "BuildSSDIndex", "KVPath", root + "/kv");
	Set(index, "BuildSSDIndex", "SsdInfoFile", root + "/posting-sizes.bin");
	Set(index, "BuildSSDIndex", "TmpDir", root);
}

uint32_t Rows(const std::vector<float> &vectors, uint32_t max_rows) {
	Check(!vectors.empty() && vectors.size() % DIMENSION == 0 && vectors.size() / DIMENSION <= max_rows,
	      "Invalid SPFresh vector count");
	for (float value : vectors) {
		Check(std::isfinite(value), "SPFresh requires finite vectors");
	}
	return uint32_t(vectors.size() / DIMENSION);
}
} // namespace

struct NativeIndex::State {
	Index index;
};

NativeIndex::NativeIndex(std::unique_ptr<State> state_p) : state(std::move(state_p)) {
}

NativeIndex::~NativeIndex() = default;

std::unique_ptr<NativeIndex> NativeIndex::Seed(const std::string &root, const std::vector<float> &vectors,
                                               const std::function<void()> &after_first_posting_writer) {
	const auto count = Rows(vectors, MAX_VIDS);
	Check(count > HEADS, "SPFresh initial build requires at least 65 vectors");
	std::lock_guard<std::mutex> lock(open_lock);
	OpenMPThreads threads;
	SPTAG::SPANN::RocksDBIO::ReadOnly = false;
	auto state = std::make_unique<State>();
	auto &index = state->index;
	Set(index, "Base", "IndexAlgoType", "BKT");
	Set(index, "Base", "ValueType", "Float");
	Set(index, "Base", "DistCalcMethod", "L2");
	Paths(index, root);
	for (auto section : {"Base", "BuildHead"}) {
		Set(index, section, "DataBlockSize", std::to_string(BLOCK_ROWS));
		Set(index, section, "DataCapacity", std::to_string(MAX_VIDS));
	}
	for (auto section : {"SelectHead", "BuildHead", "BuildSSDIndex"}) {
		Set(index, section, "isExecute", "true");
		Set(index, section, "NumberOfThreads", "1");
	}
	Set(index, "SelectHead", "SelectHeadType", "Random");
	Set(index, "SelectHead", "Count", std::to_string(HEADS));
	Set(index, "BuildHead", "DistCalcMethod", "L2");
	Set(index, "BuildHead", "BKTKmeansK", "4");
	Set(index, "BuildHead", "TPTNumber", "4");
	Set(index, "BuildHead", "TPTLeafSize", "32");
	Set(index, "BuildHead", "NeighborhoodSize", "16");
	Set(index, "BuildHead", "RefineIterations", "2");
	for (auto name : {"BuildSsdIndex", "UseKV", "InPlace"}) {
		Set(index, "BuildSSDIndex", name, "true");
	}
	for (auto name : {"UseSPDK", "Update", "ExcludeHead"}) {
		Set(index, "BuildSSDIndex", name, "false");
	}
	for (auto name : {"PostingPageLimit", "SearchPostingPageLimit"}) {
		Set(index, "BuildSSDIndex", name, std::to_string(PAGES));
	}
	Set(index, "BuildSSDIndex", "IOThreadsPerHandler", "1");
	Set(index, "BuildSSDIndex", "ReplicaCount", "4");
	Set(index, "BuildSSDIndex", "InternalResultNum", "32");
	Set(index, "BuildSSDIndex", "SearchInternalResultNum", "64");
	auto &posting_check = index.GetOptions()->m_afterFirstPostingWriter;
	posting_check = after_first_posting_writer;
	Check(index.BuildIndex(vectors.data(), count, DIMENSION, false, false), "BuildIndex");
	posting_check = {};
	return std::unique_ptr<NativeIndex>(new NativeIndex(std::move(state)));
}

std::unique_ptr<NativeIndex> NativeIndex::Open(const std::string &root, bool read_only) {
	std::lock_guard<std::mutex> lock(open_lock);
	OpenMPThreads threads;
	SPTAG::SPANN::RocksDBIO::ReadOnly = read_only;
	auto state = std::make_unique<State>();
	auto &index = state->index;
	SPTAG::Helper::IniReader config;
	Check(config.LoadIniFile(root + "/indexloader.ini"), "LoadIni");
	Check(index.LoadConfig(config), "LoadConfig");
	const auto &options = *index.GetOptions();
	Check(options.m_useKV && !options.m_useSPDK && options.m_inPlace && !options.m_update && !options.m_preReassign &&
	          options.m_valueType == SPTAG::VectorValueType::Float && options.m_distCalcMethod == SPTAG::DistCalcMethod::L2 &&
	          options.m_indexAlgoType == SPTAG::IndexAlgoType::BKT && !options.m_excludehead &&
	          options.m_dim == DIMENSION && options.m_headVectorCount >= int(HEADS) &&
	          options.m_headVectorCount <= int(MAX_VIDS) &&
	          options.m_datasetCapacity == MAX_VIDS && options.m_datasetRowsInBlock == BLOCK_ROWS &&
	          options.m_postingPageLimit == PAGES && options.m_searchPostingPageLimit == PAGES &&
	          options.m_iSSDNumberOfThreads == 1 && options.m_replicaCount == 4,
	      "Invalid SPFresh checkpoint profile");
	Paths(index, root);
	std::vector<std::shared_ptr<SPTAG::Helper::DiskIO>> handles;
	auto files = index.GetIndexFiles();
	for (const auto &name : *files) {
		std::filesystem::path relative(name);
		Check(!relative.is_absolute() && std::find(relative.begin(), relative.end(), "..") == relative.end(),
		      "Invalid SPFresh head file path");
		auto handle = SPTAG::f_createIO();
		Check(handle && handle->Initialize((root + "/" + name).c_str(), std::ios::binary | std::ios::in),
		      "Cannot open SPFresh head file");
		handles.push_back(std::move(handle));
	}
	Check(index.LoadIndexData(handles), "LoadIndexData");
	Check(index.GetMemoryIndex()->GetNumSamples() == options.m_headVectorCount, "Unexpected SPFresh head count");
	index.SetReady(true);
	return std::unique_ptr<NativeIndex>(new NativeIndex(std::move(state)));
}

uint32_t NativeIndex::Total() const {
	auto count = state->index.GetNumVids();
	Check(count >= 0 && uint32_t(count) <= MAX_VIDS, "Invalid SPFresh VID count");
	return uint32_t(count);
}

uint32_t NativeIndex::Live() const {
	auto count = state->index.GetNumSamples();
	Check(count >= 0 && uint32_t(count) <= Total(), "Invalid SPFresh live count");
	return uint32_t(count);
}

bool NativeIndex::Deleted(uint32_t vid) const {
	return state->index.IsDeleted(vid);
}

uint32_t NativeIndex::Add(const std::vector<float> &vectors,
                          const std::function<void(const std::string &)> &serial_lire) {
	const auto total = Total();
	const auto count = Rows(vectors, MAX_MUTATIONS);
	Check(count <= MAX_VIDS - total, "SPFresh VID budget exceeded");
	OpenMPThreads threads;
	std::vector<SPTAG::SizeType> ids(count);
	auto append = [&] { return state->index.AddIndexSPFresh(vectors.data(), count, DIMENSION, ids.data()); };
	ErrorCode result;
	if (serial_lire) {
		SPTAG::SPANN::SerialLire work(serial_lire);
		auto &postings = static_cast<NativePostings &>(*state->index.GetDiskIndex());
		result = postings.WithSerialLire(work, append);
	} else {
		result = append();
	}
	Check(result != ErrorCode::PostingCapacityExceeded, "SPFresh posting capacity exceeded");
	Check(result, "AddIndexSPFresh");
	for (uint32_t i = 0; i < count; ++i) {
		Check(ids[i] == SPTAG::SizeType(total + i), "SPFresh did not append the expected VID");
	}
	return count;
}

void NativeIndex::Delete(const std::vector<uint32_t> &vids, bool merge,
                         const std::function<void(const std::string &)> &check) {
	const auto total = Total();
	constexpr uint8_t NO_DELETION = 0xfe;
	std::vector<uint8_t> removed_versions;
	if (merge) {
		removed_versions.resize(total, NO_DELETION);
	}
	for (auto vid : vids) {
		check("dynamic_before_delete");
		Check(vid < total, "Invalid SPFresh delete VID");
		if (merge) {
			removed_versions[vid] = state->index.GetPostingVersion(vid);
		}
		Check(state->index.DeleteIndex(vid), "DeleteIndex");
	}
	if (merge && Live()) {
		OpenMPThreads threads;
		SPTAG::SPANN::SerialLire work(check);
		auto &postings = static_cast<NativePostings &>(*state->index.GetDiskIndex());
		postings.WithSerialLire(work, [&] {
			postings.MergeSparsePosting(state->index.GetMemoryIndex().get(), removed_versions);
		});
	}
}

std::vector<Hit> NativeIndex::Search(const std::vector<float> &query, uint32_t k,
                                     const std::vector<uint8_t> &allowed) {
	Check(Rows(query, 1) == 1 && k >= 1 && k <= 64, "Invalid SPFresh search input");
	const auto rows = allowed.empty() ? 0 : Total();
	Check(allowed.size() == (rows + 7) / 8, "Invalid SPFresh search filter size");
	OpenMPThreads threads;
	SPTAG::QueryResult result(query.data(), k, false);
	Check(state->index.SearchIndexFiltered(result, allowed.empty() ? nullptr : allowed.data(), rows), "SearchIndex");
	std::vector<Hit> hits;
	for (uint32_t i = 0; i < k; ++i) {
		auto row = result.GetResult(i);
		if (row->VID >= 0) {
			Check(std::isfinite(row->Dist) && row->Dist >= 0, "Invalid SPFresh distance");
			hits.push_back({uint32_t(row->VID), row->Dist});
		}
	}
	return hits;
}

void NativeIndex::Checkpoint(const std::string &root) {
	Check(state->index.GetDiskIndex()->Checkpoint(), "CheckpointPostings");
	state->index.GetOptions()->m_headVectorCount = state->index.GetMemoryIndex()->GetNumSamples();
	Check(state->index.SaveIndex(root), "SaveIndex");
}

void NativeIndex::VerifyPostingCoverage() const {
	auto disk = state->index.GetDiskIndex();
	auto heads = state->index.GetMemoryIndex();
	const auto total = Total();
	// The pinned SDK serializes each posting record as VID, version byte and vector.
	const auto record_bytes = sizeof(SPTAG::SizeType) + sizeof(uint8_t) + state->index.GetValueSize();
	std::vector<bool> posted(total);
	for (SPTAG::SizeType head = 0; head < heads->GetNumSamples(); ++head) {
		std::string posting;
		disk->GetWritePosting(head, posting, false);
		const bool has_records = !posting.empty();
		Check(has_records == disk->CheckValidPosting(head) && posting.size() <= PAGES * SPTAG::PageSize &&
		          posting.size() % record_bytes == 0 && (!has_records || heads->ContainSample(head)),
		      "Invalid SPFresh posting record length");
		for (std::size_t offset = 0; offset < posting.size(); offset += record_bytes) {
			SPTAG::SizeType vid;
			std::memcpy(&vid, posting.data() + offset, sizeof(vid));
			Check(vid >= 0 && uint32_t(vid) < total, "SPFresh posting VID is out of bounds");
			auto version = static_cast<uint8_t>(posting[offset + sizeof(vid)]);
			if (version == state->index.GetPostingVersion(vid)) {
				posted[vid] = true;
			}
		}
	}
	for (uint32_t vid = 0; vid < total; ++vid) {
		Check(posted[vid] || Deleted(vid), "SPFresh posting coverage is incomplete for live VIDs");
	}
}

} // namespace vortex_dynamic
} // namespace duckdb
