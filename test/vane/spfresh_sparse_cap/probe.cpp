#include "bkt_trace.hpp"

#include <algorithm>
#include <cstdio>

using namespace spfresh_test;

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

    try {
        trace_filtered_heads(handle, point, eligible, heads, stats.checked_leaves, evaluated, shortlist);
        return 0;
    } catch (const std::exception &exception) {
        std::snprintf(error, 1024, "%s", exception.what());
    } catch (...) {
        std::snprintf(error, 1024, "Unknown BKT replay exception");
    }
    return -1;
}
