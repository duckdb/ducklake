#include "storage/ducklake_transaction_manager.hpp"
#include "duckdb/main/attached_database.hpp"

#include "duckdb/main/settings.hpp"

namespace duckdb {

DuckLakeTransactionManager::DuckLakeTransactionManager(AttachedDatabase &db_p, DuckLakeCatalog &ducklake_catalog)
    : TransactionManager(db_p), ducklake_catalog(ducklake_catalog) {
}

Transaction &DuckLakeTransactionManager::StartTransaction(ClientContext &context) {
	auto transaction = make_shared_ptr<DuckLakeTransaction>(ducklake_catalog, *this, context);
	transaction->Start();
	if (Settings::Get<ImmediateTransactionModeSetting>(context) && get_snapshot && ducklake_catalog.IsInitialized() &&
	    !context.registered_state->Get<DuckLakeInternalConnectionState>(DuckLakeInternalConnectionState::KEY)) {
		get_snapshot = false;
		// no snapshot loaded yet for this transaction - load it
		transaction->GetSnapshot();
		get_snapshot = true;
	}
	auto &result = *transaction;
	lock_guard<mutex> l(transaction_lock);
	transactions[result] = std::move(transaction);
	return result;
}

shared_ptr<DuckLakeTransaction> DuckLakeTransactionManager::RemoveTransaction(Transaction &transaction) {
	lock_guard<mutex> l(transaction_lock);
	auto entry = transactions.find(transaction);
	if (entry == transactions.end()) {
		return nullptr;
	}
	auto result = std::move(entry->second);
	transactions.erase(entry);
	return result;
}

static bool GetBooleanSetting(ClientContext &context, const char *name) {
	Value value;
	if (!context.TryGetCurrentSetting(name, value) || value.IsNull()) {
		return false;
	}
	return BooleanValue::Get(value);
}

static idx_t CommitHold(ClientContext &context) {
	Value hold;
	if (!context.TryGetCurrentSetting("ducklake_debug_commit_hold", hold) || hold.IsNull()) {
		return 0;
	}
	return hold.GetValue<idx_t>();
}

ErrorData DuckLakeTransactionManager::CommitTransaction(ClientContext &context, Transaction &transaction) {
	auto &ducklake_transaction = transaction.Cast<DuckLakeTransaction>();
	ErrorData error;
	try {
		bool group_commit = GetBooleanSetting(context, "ducklake_group_commit");
		if ((group_commit || GetBooleanSetting(context, "ducklake_commit_queue")) &&
		    ducklake_transaction.ChangesMade() && ducklake_transaction.CommitsInThisProcess()) {
			DuckLakePendingCommit commit(ducklake_transaction);
			commit.start_snapshot = ducklake_transaction.GetSnapshot();
			// a REST server already grouped the commits of its clients, and their responses need what their own
			// transaction committed, so they take their turn here alone
			commit.shares_snapshot =
			    group_commit && !ducklake_transaction.FilesOwnedByClient() && ducklake_transaction.IsAppendOnly();
			commit_queue.Submit(commit, CommitHold(context), [&](vector<reference<DuckLakePendingCommit>> &commits) {
				RunCommits(context, commits);
			});
			if (commit.interrupted) {
				// LCOV_EXCL_START: only the failure of the queue itself interrupts a commit
				ducklake_transaction.ReportCommitOutcome(DuckLakeCommitOutcome::PUBLICATION_UNKNOWN);
				throw IOException("The commit did not run to its end, it is unknown whether it was published");
			} // LCOV_EXCL_STOP
			error = std::move(commit.error);
		} else {
			ducklake_transaction.Commit();
		}
	} catch (std::exception &ex) {
		error = ErrorData(ex);
	} catch (...) {
		RemoveTransaction(transaction);
		throw;
	}
	// the caller does not roll back a failed commit, so it is released here without removing its files
	RemoveTransaction(transaction);
	return error;
}

void DuckLakeTransactionManager::RunCommits(ClientContext &context, vector<reference<DuckLakePendingCommit>> &commits) {
	if (commits.size() > 1 && RunCommitGroup(context, commits)) {
		return;
	}
	for (auto &entry : commits) {
		RunCommit(entry.get());
	}
}

void DuckLakeTransactionManager::RunCommit(DuckLakePendingCommit &commit) {
	try {
		commit.transaction.PrepareQueuedCommit(commit.start_snapshot);
		commit.transaction.Commit();
	} catch (std::exception &ex) {
		commit.error = ErrorData(ex);
	}
	commit.finished = true;
}

static ErrorData ErrorOfGroup(DuckLakeCommitOutcome outcome, const ErrorData &cause) {
	if (outcome == DuckLakeCommitOutcome::PUBLISHED) {
		return ErrorData(ExceptionType::IO,
		                 "The commit was published in a group commit, but a step after that failed: " +
		                     cause.RawMessage());
	}
	// an IO error, as for a lost response: the transaction must not remove its files, the group may reference them
	return ErrorData(ExceptionType::IO,
	                 "The group commit failed, it is unknown whether it was published: " + cause.RawMessage());
}

bool DuckLakeTransactionManager::RunCommitGroup(ClientContext &context,
                                                vector<reference<DuckLakePendingCommit>> &commits) {
	// conflicts are checked from the oldest snapshot that a transaction of the group started from
	auto oldest = commits[0].get().start_snapshot;
	for (auto &entry : commits) {
		if (entry.get().start_snapshot.snapshot_id < oldest.snapshot_id) {
			oldest = entry.get().start_snapshot;
		}
	}
	shared_ptr<DuckLakeTransaction> group;
	ErrorData error;
	try {
		group = make_shared_ptr<DuckLakeTransaction>(ducklake_catalog, *this, context);
		group->Start();
		group->PrepareGroupCommit(oldest);
		for (auto &entry : commits) {
			entry.get().transaction.CopyAppendsTo(*group);
		}
		group->Commit();
	} catch (std::exception &ex) {
		auto outcome = group ? group->GetCommitOutcome() : DuckLakeCommitOutcome::NOT_PUBLISHED;
		if (group) {
			try {
				group->Rollback();
			} catch (...) { // NOLINT: the metadata transaction may be gone already
			}
		}
		if (outcome == DuckLakeCommitOutcome::NOT_PUBLISHED) {
			// the files belong to the members, which commit them alone now
			return false;
		}
		// a group that is published, or that can be, never runs again one by one: that could append twice
		error = ErrorOfGroup(outcome, ErrorData(ex));
		if (outcome == DuckLakeCommitOutcome::PUBLICATION_UNKNOWN) {
			for (auto &entry : commits) {
				entry.get().transaction.ReportCommitOutcome(outcome);
				entry.get().error = error;
				entry.get().finished = true;
			}
			return true;
		}
	}
	for (auto &entry : commits) {
		auto &commit = entry.get();
		try {
			commit.transaction.FinishCommittedBy(*group);
			commit.error = error;
		} catch (std::exception &ex) {
			commit.error = ErrorData(ex);
		}
		commit.finished = true;
	}
	return true;
}

void DuckLakeTransactionManager::GetWrittenFiles(vector<string> &result) {
	lock_guard<mutex> l(transaction_lock);
	for (auto &entry : transactions) {
		entry.second->GetWrittenFiles(result);
	}
}

void DuckLakeTransactionManager::RollbackTransaction(Transaction &transaction) {
	auto &ducklake_transaction = transaction.Cast<DuckLakeTransaction>();
	try {
		ducklake_transaction.Rollback();
	} catch (...) {
		// the caller counts it as rolled back either way
		RemoveTransaction(transaction);
		throw;
	}
	RemoveTransaction(transaction);
}

} // namespace duckdb
