#pragma once

#include "duckdb/main/client_context_state.hpp"

namespace duckdb {

// An internal, context-scoped admission observer. It runs once after the
// broker has admitted the ReadView and before any origin or cache reads.
// Returning true cancels the query; no exception may cross the Rust callback.
class DuckLakeVortexRemoteAdmissionObserver : public ClientContextState {
public:
	static constexpr const char *KEY = "ducklake_vortex_remote_admission_observer";
	virtual bool OnAdmitted(ClientContext &context) noexcept = 0;
};

// Optional observer for the native integration driver. Rust stage names are
// borrowed only for this callback. Observing a stage cannot cancel a query.
class DuckLakeVortexRemoteStageObserver : public ClientContextState {
public:
	static constexpr const char *KEY = "ducklake_vortex_remote_stage_observer";
	virtual void OnStage(const char *stage, uint64_t length) noexcept = 0;

	template <size_t N>
	void Mark(const char (&stage)[N]) noexcept {
		OnStage(stage, N - 1);
	}
};

} // namespace duckdb
