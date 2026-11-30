#pragma once

#include "bridge.h"
#include "inc/Core/BKT/Index.h"
#include "inc/Core/SPANN/Index.h"

#include <functional>
#include <stdexcept>

namespace spfresh_test {
inline constexpr uint32_t max_check = 4096;
inline constexpr uint32_t probes = 64;
inline constexpr uint32_t pages = 12;

using Bkt = SPTAG::BKT::Index<float>;

// Reopen the search workspace on this private handle after the C ABI detaches it.
inline void trace_filtered_heads(void *handle, const float *point, const uint8_t *eligible, uint32_t heads,
                                 uint32_t checked, uint8_t *evaluated, int32_t *shortlist) {
    auto index = vortex_spfresh_benchmark_index(handle).GetMemoryIndex();
    auto *bkt = dynamic_cast<Bkt *>(index.get());
    if (!eligible || !bkt || Bkt::m_workspace || heads != static_cast<uint32_t>(bkt->GetNumSamples())) {
        throw std::runtime_error("Wrong BKT replay shape");
    }
    struct ResetHeadWorkspace {
        ~ResetHeadWorkspace() {
            Bkt::m_workspace.reset();
        }
    };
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
        !Bkt::m_workspace || Bkt::m_workspace->m_iNumberOfCheckedLeaves != checked) {
        throw std::runtime_error("BKT trace did not reproduce the native checked-leaf count");
    }
    for (uint32_t rank = 0; rank < probes; ++rank) {
        shortlist[rank] = ranked.GetResult(rank)->VID;
    }
}
} // namespace spfresh_test
