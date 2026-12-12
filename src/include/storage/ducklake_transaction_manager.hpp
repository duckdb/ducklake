//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/ducklake_transaction_manager.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/transaction/transaction_manager.hpp"
#include "duckdb/main/attached_database.hpp"
#include "storage/ducklake_transaction.hpp"
#include "storage/ducklake_catalog.hpp"
#include "common/ducklake_commit_queue.hpp"

namespace duckdb {

//! A commit in the commit queue of a catalog
struct DuckLakePendingCommit : public DuckLakeQueuedCommit {
	explicit DuckLakePendingCommit(DuckLakeTransaction &transaction_p) : transaction(transaction_p) {
	}

	DuckLakeTransaction &transaction;
	//! The snapshot the transaction started from
	DuckLakeSnapshot start_snapshot;
	//! Whether the commit can share its snapshot with other commits: it only appends and group commit is on
	bool shares_snapshot = false;
	//! Whether the commit ran to its end, with or without an error
	bool finished = false;
	ErrorData error;

	bool CanShareSnapshotWith(const DuckLakePendingCommit &other) const {
		// the same schema version means the same tables with the same columns, so that their appends merge and the
		// group can look the tables up at the oldest snapshot
		return shares_snapshot && other.shares_snapshot &&
		       start_snapshot.schema_version == other.start_snapshot.schema_version;
	}
	bool HasResult() const {
		return finished;
	}
};

class DuckLakeTransactionManager : public TransactionManager {
public:
	DuckLakeTransactionManager(AttachedDatabase &db_p, DuckLakeCatalog &ducklake_catalog);

	Transaction &StartTransaction(ClientContext &context) override;
	ErrorData CommitTransaction(ClientContext &context, Transaction &transaction) override;
	void RollbackTransaction(Transaction &transaction) override;

	void Checkpoint(ClientContext &context, bool force = false) override;
	void GetWrittenFiles(vector<string> &result);

private:
	//! Takes the transaction out, it is destroyed after the lock as its metadata connection can end one of ours
	shared_ptr<DuckLakeTransaction> RemoveTransaction(Transaction &transaction);

	//===--------------------------------------------------------------------===//
	// Commit queue and group commit
	//===--------------------------------------------------------------------===//
	void RunCommits(ClientContext &context, vector<reference<DuckLakePendingCommit>> &commits);
	void RunCommit(DuckLakePendingCommit &commit);
	//! Commits the appends of the commits in one snapshot. Returns false if it published nothing, the commits then
	//! run one by one.
	bool RunCommitGroup(ClientContext &context, vector<reference<DuckLakePendingCommit>> &commits);

	DuckLakeCatalog &ducklake_catalog;
	mutex transaction_lock;
	reference_map_t<Transaction, shared_ptr<DuckLakeTransaction>> transactions;
	bool get_snapshot = true;

	//! The commits of this catalog that run in this process. A REST server queues the commits of its clients in a
	//! queue of its own first, and those land here as well, so that they take turns with the direct writers.
	DuckLakeCommitQueue<DuckLakePendingCommit> commit_queue;
};

} // namespace duckdb
