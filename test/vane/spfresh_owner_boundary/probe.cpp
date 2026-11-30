#include "../spfresh_sparse_cap/bkt_trace.hpp"

#include <algorithm>
#include <cstdio>

using namespace spfresh_test;

struct OwnerBoundaryStats {
    int32_t direct_heads;
    uint32_t checked_leaves;
    uint32_t posting_pages;
};

extern "C" int vortex_spfresh_owner_boundary_search(
    void *handle, const float *point, uint32_t dimension, uint32_t k, const uint8_t *row_mask, uint32_t row_mask_bytes,
    const uint8_t *eligible, uint32_t heads, uint8_t *evaluated, int32_t *shortlist, int32_t *posting_ids,
    int32_t *ids, float *distances, OwnerBoundaryStats *out, char *error) noexcept {
    const int status = vortex_spfresh_search_filtered(handle, point, dimension, 1, k, max_check, probes, pages,
                                                      row_mask, row_mask_bytes, ids, distances, error);
    if (status != 0) {
        return status;
    }
    try {
        const auto stats = vortex_spfresh_test_workspaces(handle);
        const auto *workspace = static_cast<const SPTAG::SPANN::ExtraWorkSpace *>(stats.postings);
        if (!stats.thread_detached || !workspace || workspace->m_postingIDs.size() != stats.selected_postings ||
            stats.selected_postings > probes) {
            throw std::runtime_error("Wrong retained SPFresh posting workspace");
        }
        *out = {stats.direct_heads, stats.checked_leaves, stats.posting_pages};
        std::fill_n(shortlist, probes, -1);
        std::fill_n(posting_ids, probes, -1);
        std::copy(workspace->m_postingIDs.begin(), workspace->m_postingIDs.end(), posting_ids);
        if (stats.direct_heads < 0) {
            trace_filtered_heads(handle, point, eligible, heads, stats.checked_leaves, evaluated, shortlist);
        }
        return 0;
    } catch (const std::exception &exception) {
        std::snprintf(error, 1024, "%s", exception.what());
    } catch (...) {
        std::snprintf(error, 1024, "Unknown SPFresh owner-boundary probe exception");
    }
    return -1;
}
