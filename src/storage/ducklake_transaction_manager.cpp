#include "storage/ducklake_transaction_manager.hpp"

#include "duckdb/main/settings.hpp"
#ifdef DUCKLAKE_ENABLE_VORTEX
#include "common/ducklake_util.hpp"
#include "storage/ducklake_transaction_state.hpp"
#include "storage/ducklake_vortex_source_retention.hpp"
#include "storage/ducklake_vortex_index_catalog.hpp"
#include "storage/ducklake_vortex_read_view.hpp"
#endif

namespace duckdb {

namespace {
struct SnapshotStart {
	explicit SnapshotStart(const DuckLakeTransactionManager &manager) : manager(manager), previous(active) {
		active = this;
	}
	~SnapshotStart() {
		active = previous;
	}
	static bool IsActive(const DuckLakeTransactionManager &manager) {
		for (auto scope = active; scope; scope = scope->previous) {
			if (&scope->manager == &manager) {
				return true;
			}
		}
		return false;
	}

	const DuckLakeTransactionManager &manager;
	SnapshotStart *previous;
	static thread_local SnapshotStart *active;
};
thread_local SnapshotStart *SnapshotStart::active = nullptr;

#ifdef DUCKLAKE_ENABLE_VORTEX
class PostgresCommitResult final : public ClientContextState {
public:
	explicit PostgresCommitResult(string query_p) : query(std::move(query_p)) {
	}

	static constexpr const char *Key() {
		return "ducklake_postgres_commit_result";
	}

	void QueryBegin(ClientContext &context) override {
		// Direct transaction APIs can finish without a SQL QueryEnd.
		context.registered_state->Remove(Key());
	}

	void Record(const string &catalog, const ErrorData &commit_error, DuckLakeCommitOutcome commit_outcome) {
		const auto name = DuckLakeUtil::SQLIdentifierToString(catalog);
		if (commit_outcome == DuckLakeCommitOutcome::COMMITTED) {
			committed_catalogs.push_back(name);
		}
		if (commit_error.HasError()) {
			error = commit_error;
			outcome = commit_outcome;
			failed_catalog = name;
		}
	}

	void QueryEnd(ClientContext &context, optional_ptr<ErrorData> query_error) override {
		const bool later_failure = error.HasError() && outcome != DuckLakeCommitOutcome::COMMITTED &&
		                           error.Type() != ExceptionType::INTERNAL && !Exception::InvalidatesDatabase(error.Type());
		const bool untracked_failure = query_error && !error.HasError() && query_error->Type() != ExceptionType::INTERRUPT &&
		                               query_error->Type() != ExceptionType::INTERNAL &&
		                               !Exception::InvalidatesDatabase(query_error->Type());
		if (query_error && !committed_catalogs.empty() && (later_failure || untracked_failure)) {
			auto failure = later_failure
			                   ? StringUtil::Format("Commit for %s failed: %s", failed_catalog, error.RawMessage())
			                   : ErrorData(query_error->Message()).RawMessage();
			*query_error = ErrorData(TransactionException("DuckLake PostgreSQL metadata already committed for %s. %s",
			                                              StringUtil::Join(committed_catalogs, ", "), failure));
			context.ProcessError(*query_error, query);
		} else if (query_error && query.empty() && error.HasError()) {
			// Autocommit errors are attached to the result after the usual executor error formatting.
			context.ProcessError(*query_error, query);
		} else if (query_error && query_error->Type() == ExceptionType::INTERRUPT) {
			// The executor has joined the COMMIT task. Its interrupt can precede the commit result.
			if (!error.HasError() && !committed_catalogs.empty()) {
				error = ErrorData(TransactionException(
				    "DuckLake PostgreSQL metadata commit succeeded before interruption for %s",
				    StringUtil::Join(committed_catalogs, ", ")));
			}
			if (error.HasError() && error.Type() != ExceptionType::INTERNAL &&
			    !Exception::InvalidatesDatabase(error.Type()) &&
			    (error.Type() != ExceptionType::INTERRUPT || outcome != DuckLakeCommitOutcome::NOT_COMMITTED)) {
				context.ProcessError(error, query);
				*query_error = std::move(error);
			}
		}
		context.registered_state->Remove(Key());
	}

private:
	const string query;
	ErrorData error;
	DuckLakeCommitOutcome outcome = DuckLakeCommitOutcome::NOT_COMMITTED;
	vector<string> committed_catalogs;
	string failed_catalog;
};
#endif
} // namespace

DuckLakeTransactionManager::DuckLakeTransactionManager(AttachedDatabase &db_p, DuckLakeCatalog &ducklake_catalog)
    : TransactionManager(db_p), ducklake_catalog(ducklake_catalog) {
}

Transaction &DuckLakeTransactionManager::StartTransaction(ClientContext &context) {
#ifdef DUCKLAKE_ENABLE_VORTEX
	unique_ptr<DuckLakeVortexCollectionLock::Key> gate;
	if (!DuckLakeVortexSourceRetention::IsCollector(context)) {
		gate = DuckLakeVortexSourceRetention::TransactionGate().GetSharedLock([&] {
			if (context.IsInterrupted()) {
				throw InterruptException();
			}
		});
	}
#endif
	auto transaction = make_shared_ptr<DuckLakeTransaction>(ducklake_catalog, *this, context);
#ifdef DUCKLAKE_ENABLE_VORTEX
	// Classify every transaction created by the dedicated capture before it is registered.
	transaction->vortex_read_capture = DuckLakeVortexReadView::IsCapturing(context);
#endif
	transaction->Start();
	if (Settings::Get<ImmediateTransactionModeSetting>(context) && !SnapshotStart::IsActive(*this)) {
		SnapshotStart starting(*this);
		transaction->GetSnapshot();
	}
	auto &result = *transaction;
	lock_guard<mutex> l(transaction_lock);
	transactions[result] = std::move(transaction);
	return result;
}

bool DuckLakeTransactionManager::HasOtherTransactions(const DuckLakeTransaction *exclude, bool exclude_vortex_captures,
                                                      const std::function<void()> &on_end) {
	lock_guard<mutex> guard(transaction_lock);
#ifdef DUCKLAKE_ENABLE_VORTEX
	std::unordered_set<const DuckLakeTransaction *> blockers;
#else
	(void)exclude_vortex_captures;
	(void)on_end;
#endif
	for (auto &entry : transactions) {
		auto transaction = entry.second.get();
		if (transaction == exclude) {
			continue;
		}
#ifdef DUCKLAKE_ENABLE_VORTEX
		if (exclude_vortex_captures && transaction->IsVortexReadCapture()) {
			continue;
		}
		if (on_end) {
			blockers.insert(transaction);
			continue;
		}
#endif
		return true;
	}
#ifdef DUCKLAKE_ENABLE_VORTEX
	if (!blockers.empty()) {
		vortex_gc_wake = on_end;
		vortex_gc_blockers = std::move(blockers);
		return true;
	}
#endif
	return false;
}

void DuckLakeTransactionManager::RemoveTransaction(Transaction &transaction) {
	std::function<void()> wake;
	{
		lock_guard<mutex> guard(transaction_lock);
#ifdef DUCKLAKE_ENABLE_VORTEX
		if (vortex_gc_blockers.erase(&transaction.Cast<DuckLakeTransaction>())) {
			wake = std::move(vortex_gc_wake);
			vortex_gc_blockers.clear();
		}
#endif
		transactions.erase(transaction);
	}
	if (wake) {
		wake();
	}
}

ErrorData DuckLakeTransactionManager::CommitTransaction(ClientContext &context, Transaction &transaction) {
	auto &ducklake_transaction = transaction.Cast<DuckLakeTransaction>();
#ifdef DUCKLAKE_ENABLE_VORTEX
	// An explicit SQL COMMIT can execute on a worker while the caller records an interrupt.
	shared_ptr<PostgresCommitResult> postgres_result;
	const bool explicit_commit = transaction.active_query != MAXIMUM_QUERY_ID;
	if (ducklake_catalog.HasPostgresMetadata() && (explicit_commit || Settings::Get<ErrorsAsJSONSetting>(context)) &&
	    (ducklake_transaction.ChangesMade() || ducklake_transaction.HasMetadataChanges())) {
		auto query = explicit_commit ? context.GetCurrentQuery() : string();
		postgres_result =
		    context.registered_state->GetOrCreate<PostgresCommitResult>(PostgresCommitResult::Key(), std::move(query));
	}
#endif
	ErrorData error;
	try {
		ducklake_transaction.Commit();
	} catch (std::exception &ex) {
		error = ErrorData(ex);
		try {
			ducklake_transaction.Rollback();
		} catch (std::exception &rollback_error) {
			error.Merge(ErrorData(rollback_error));
		}
	}
#ifdef DUCKLAKE_ENABLE_VORTEX
	if (!postgres_result && error.HasError()) {
		// A later attachment can fail even when it has no PostgreSQL metadata writes to commit.
		postgres_result = context.registered_state->Get<PostgresCommitResult>(PostgresCommitResult::Key());
	}
	if (postgres_result) {
		const auto outcome = ducklake_catalog.HasPostgresMetadata() ? ducklake_transaction.state->commit_outcome
		                                                          : DuckLakeCommitOutcome::NOT_COMMITTED;
		postgres_result->Record(ducklake_catalog.GetName(), error, outcome);
	}
#endif
	RemoveTransaction(transaction);
	return error;
}

void DuckLakeTransactionManager::RollbackTransaction(Transaction &transaction) {
	auto &ducklake_transaction = transaction.Cast<DuckLakeTransaction>();
	ducklake_transaction.Rollback();
	RemoveTransaction(transaction);
}

} // namespace duckdb
