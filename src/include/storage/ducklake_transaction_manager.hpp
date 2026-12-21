//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storageducklake_transaction_manager.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/transaction/transaction_manager.hpp"
#include "duckdb/transaction/meta_transaction.hpp"
#include "duckdb/main/attached_database.hpp"
#include "storage/ducklake_transaction.hpp"
#include "storage/ducklake_catalog.hpp"

namespace duckdb {

//! The open transactions of one DuckLake
struct DuckLakeOpenTransactions {
	mutex lock;
	reference_map_t<Transaction, shared_ptr<DuckLakeTransaction>> transactions;
};

//! The open transactions of the DuckLakes of an instance, also of a detached one while a transaction uses it
struct DuckLakeInstanceTransactions : public ObjectCacheEntry {
	mutex lock;
	vector<weak_ptr<DuckLakeOpenTransactions>> open_transactions;

	static string ObjectType() {
		return "ducklake_instance_transactions";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	optional_idx GetEstimatedCacheMemory() const override {
		return optional_idx();
	}
};

class DuckLakeTransactionManager : public TransactionManager {
public:
	DuckLakeTransactionManager(AttachedDatabase &db_p, DuckLakeCatalog &ducklake_catalog);

	Transaction &StartTransaction(Context &context, MetaTransaction &meta_transaction) override;
	ErrorData CommitTransaction(ClientContext &context, Transaction &transaction) override;
	void RollbackTransaction(ClientContext &context, Transaction &transaction) override;

	void Checkpoint(ClientContext &context, bool force = false) override;
	//! Collects the files the open transactions of every DuckLake of the instance wrote
	void GetWrittenFiles(vector<string> &result);

private:
	//! Takes the transaction out, it is destroyed after the lock as its metadata connection can end one of ours
	shared_ptr<DuckLakeTransaction> RemoveTransaction(Transaction &transaction);

	DuckLakeCatalog &ducklake_catalog;
	shared_ptr<DuckLakeOpenTransactions> open_transactions;
	shared_ptr<DuckLakeInstanceTransactions> instance_transactions;
	bool get_snapshot = true;
};

} // namespace duckdb
