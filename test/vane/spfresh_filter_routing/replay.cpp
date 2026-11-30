#include "bridge.h"
#include "inc/Core/SPANN/Index.h"

#include <cstdio>

extern "C" int vortex_spfresh_replay_search(void *handle,
                                           const float *query,
                                           uint32_t dimension,
                                           uint32_t k,
                                           uint32_t max_check,
                                           uint32_t internal_results,
                                           uint32_t pages,
                                           const uint8_t *allowed_rows,
                                           uint32_t row_mask_bytes,
                                           const uint8_t *eligible_heads,
                                           uint32_t head_mask_bytes,
                                           uint32_t head_count,
                                           int32_t *ids,
                                           float *distances,
                                           uint32_t *checked_leaves,
                                           uint32_t *posting_reads,
                                           char *error) {
    using SPTAG::SPANN::g_routingReplay;
    if (g_routingReplay || (eligible_heads ? head_mask_bytes != (uint64_t(head_count) + 7) / 8 : head_mask_bytes != 0)) {
        std::snprintf(error, 1024, "Invalid routing replay context");
        return -1;
    }
    struct Scope {
        ~Scope() { g_routingReplay = nullptr; }
    } scope;

    SPTAG::SPANN::RoutingReplay replay {eligible_heads, head_count, 0, 0};
    g_routingReplay = &replay;
    const int status = vortex_spfresh_search_filtered(handle, query, dimension, 1, k, max_check, internal_results, pages,
                                                      allowed_rows, row_mask_bytes, ids, distances, error);
    *checked_leaves = replay.checkedLeaves;
    *posting_reads = replay.postingReads;
    return status;
}
