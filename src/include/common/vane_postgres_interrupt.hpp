#pragma once

#include "duckdb/common/exception/transaction_exception.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_context_state.hpp"

#include <atomic>
#include <memory>

namespace duckdb {

class VanePostgresCommitConflictException final : public TransactionException {
public:
	using TransactionException::TransactionException;
};

class VanePostgresCommitObservation : public ClientContextState {
public:
	static constexpr const char *Key() {
		return "ducklake_metadata_commit_observer";
	}

	optional_idx postgres_catalog;
};

// Shared by DuckLake and the PostgreSQL scanner built for the same DuckDB engine.
class VanePostgresInterruptOwner final : public ClientContextState {
public:
	explicit VanePostgresInterruptOwner(weak_ptr<ClientContext> owner_p) : owner(std::move(owner_p)) {
	}

	static constexpr const char *Key() {
		return "vane_postgres_interrupt_owner_v1";
	}

	static constexpr const char *Capability() {
		return "pg_vane_metadata_interrupt";
	}

	static constexpr const char *CommitAbortedKey() {
		return "vane_postgres_commit_aborted";
	}
	static constexpr const char *CommitRetryableKey() {
		return "vane_postgres_commit_retryable";
	}

	bool IsInterrupted() const {
		const auto caller = owner.lock();
		return caller && caller->IsInterrupted();
	}

private:
	weak_ptr<ClientContext> owner;
};

// A bounded credential worker can own a private DuckDB connection after its caller
// has stopped waiting. Its nested PostgreSQL operations share the worker's owned signal.
class VanePostgresInterruptSignal final : public ClientContextState {
public:
	explicit VanePostgresInterruptSignal(std::shared_ptr<const std::atomic<bool>> signal_p)
	    : signal(std::move(signal_p)) {
	}

	static constexpr const char *Key() {
		return "vane_postgres_interrupt_signal_v1";
	}

	bool IsInterrupted() const {
		return signal && signal->load();
	}

private:
	std::shared_ptr<const std::atomic<bool>> signal;
};

class VanePostgresInterrupt {
public:
	explicit VanePostgresInterrupt(optional_ptr<ClientContext> context)
	    : context(context), owner(context ? context->registered_state->Get<VanePostgresInterruptOwner>(
	                                           VanePostgresInterruptOwner::Key())
	                                     : nullptr),
	      signal(context ? context->registered_state->Get<VanePostgresInterruptSignal>(
	                           VanePostgresInterruptSignal::Key())
	                     : nullptr) {
	}

	bool IsInterrupted() const {
		return (context && context->IsInterrupted()) || (owner && owner->IsInterrupted()) ||
		       (signal && signal->IsInterrupted());
	}

	void Check() const {
		if (IsInterrupted()) {
			throw InterruptException();
		}
	}

private:
	optional_ptr<ClientContext> context;
	shared_ptr<VanePostgresInterruptOwner> owner;
	shared_ptr<VanePostgresInterruptSignal> signal;
};

} // namespace duckdb
