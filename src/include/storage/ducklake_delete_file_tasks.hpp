//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/ducklake_delete_file_tasks.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "common/ducklake_util.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/parallel/callback_async_task.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "storage/ducklake_transaction.hpp"

namespace duckdb {

//! Reads and writes delete files side by side, as many at a time as fit in an eighth of the memory limit
//! Flushes of inlined rows that run at the same time have a bound each
//! Unless Finish succeeds, it removes the files named with AddFile
class DeleteFileTasks {
	static constexpr idx_t MAX_MEMORY_FRACTION = 8;
	//! Object storage buffers a part of every file that is written
	static constexpr idx_t BYTES_PER_FILE = 8ULL * 1024ULL * 1024ULL;
	//! The most that was measured per delete until its file is written, with several deletion vectors to replace
	static constexpr idx_t BYTES_PER_DELETE = 128;

public:
	DeleteFileTasks(ClientContext &context, DuckLakeTransaction &transaction)
	    : context(context), transaction(transaction),
	      max_bytes(BufferManager::GetBufferManager(context).GetMaxMemory() / MAX_MEMORY_FRACTION) {
	}
	~DeleteFileTasks() {
		try {
			tasks.clear();
			for (auto &entry : created_files) {
				tasks.push_back(make_uniq<CallbackAsyncTask>(
				    [&]() { DuckLakeUtil::TryRemoveFiles(FileSystem::GetFileSystem(context), entry.second); }));
			}
			RunBatch();
		} catch (...) {
			// an orphan cleanup finds the files that are left
		}
	}

	//! Adds a task that writes a delete file, the delete files that it replaces are read into memory
	void Add(idx_t delete_count, idx_t replaced_file_size, std::function<void()> write_file) {
		auto file_bytes = BYTES_PER_FILE + delete_count * BYTES_PER_DELETE + replaced_file_size;
		if (batch_bytes + file_bytes > max_bytes) {
			RunBatch();
		}
		tasks.push_back(make_uniq<CallbackAsyncTask>(std::move(write_file)));
		batch_bytes += file_bytes;
	}

	//! Passes on the path of a delete file ahead of its creation
	//! Not while a commit rewrites its delete files, it holds the lock of the pending files
	void AddFile(const string &path) {
		transaction.AddPendingFile(path);
		lock_guard<mutex> guard(lock);
		created_files[StringUtil::GetFilePath(path)].push_back(path);
	}

	//! Writes the last files, the caller owns all of them from here on
	void Finish() {
		RunBatch();
		created_files.clear();
	}

private:
	void RunBatch() {
		if (tasks.empty()) {
			return;
		}
		// on the async scheduler since the tasks mostly wait on storage
		AsyncResult(std::move(tasks), TaskSchedulerType::ASYNC).ExecuteTasksSynchronously(context);
		tasks.clear();
		batch_bytes = 0;
	}

private:
	ClientContext &context;
	DuckLakeTransaction &transaction;
	const idx_t max_bytes;
	idx_t batch_bytes = 0;
	vector<unique_ptr<AsyncTask>> tasks;
	//! Guards the files that the running tasks add
	mutex lock;
	//! By directory, so that a table without access does not keep the files of another one from being removed
	unordered_map<string, vector<string>> created_files;
};

} // namespace duckdb
