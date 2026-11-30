#include "bridge.h"
#include "inc/Core/BKT/Index.h"
#include "inc/Core/SPANN/Index.h"

#include <algorithm>
#include <cstdio>
#include <stdexcept>

namespace {
constexpr uint32_t max_check = 4096;
constexpr uint32_t probes = 64;
constexpr uint32_t pages = 12;

using Bkt = SPTAG::BKT::Index<float>;

struct ResetHeadWorkspace {
    ~ResetHeadWorkspace() {
        Bkt::m_workspace.reset();
    }
};
} // namespace

extern "C" int vortex_spfresh_sparse_cap_search(void *handle, const float *point, uint32_t dimension,
                                               uint32_t k, const uint8_t *row_mask, uint32_t row_mask_bytes,
                                               const uint8_t *eligible, uint32_t heads, uint8_t *evaluated,
                                               int32_t *shortlist, int32_t *ids, float *distances,
                                               uint32_t *checked, uint32_t *postings, char *error) noexcept {
    const int status = vortex_spfresh_search_filtered(handle, point, dimension, 1, k, max_check, probes, pages,
                                                      row_mask, row_mask_bytes, ids, distances, error);
    if (status != 0) {
        return status;
    }
    const auto stats = vortex_spfresh_test_workspaces(handle);
    *checked = stats.checked_leaves;
    *postings = stats.selected_postings;
    std::fill_n(shortlist, probes, -1);
    if (row_mask == nullptr) {
        return 0;
    }

    // The C ABI detaches its TLS workspace. Replay just the BKT predicate on
    // this private handle to record which head ordinals reached eligibility.
    try {
        auto index = vortex_spfresh_benchmark_index(handle).GetMemoryIndex();
        auto *bkt = dynamic_cast<Bkt *>(index.get());
        if (!eligible || !bkt || Bkt::m_workspace || heads != static_cast<uint32_t>(bkt->GetNumSamples())) {
            throw std::runtime_error("Wrong BKT replay shape");
        }
        const ResetHeadWorkspace reset;
        SPTAG::COMMON::QueryResultSet<float> ranked(point, probes);
        const auto predicate = [&](SPTAG::SizeType node) {
            if (node < 0 || static_cast<uint32_t>(node) >= heads) {
                throw std::runtime_error("BKT replay saw an invalid head ordinal");
            }
            const auto flag = uint8_t(1u << (node % 8));
            evaluated[node / 8] |= flag;
            return (eligible[node / 8] & flag) != 0;
        };
        if (bkt->SearchWithHeadFilter(ranked, std::cref(predicate)) != SPTAG::ErrorCode::Success ||
            Bkt::m_workspace->m_iNumberOfCheckedLeaves != stats.checked_leaves) {
            throw std::runtime_error("BKT trace did not reproduce the native checked-leaf count");
        }
        for (uint32_t rank = 0; rank < probes; ++rank) {
            shortlist[rank] = ranked.GetResult(rank)->VID;
        }
        return 0;
    } catch (const std::exception &exception) {
        std::snprintf(error, 1024, "%s", exception.what());
    } catch (...) {
        std::snprintf(error, 1024, "Unknown BKT replay exception");
    }
    return -1;
}
