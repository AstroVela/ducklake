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

} // namespace duckdb
