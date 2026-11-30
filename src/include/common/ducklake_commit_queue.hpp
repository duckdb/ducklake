//===----------------------------------------------------------------------===//
//                         DuckDB
//
// common/ducklake_commit_queue.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/deque.hpp"
#include "duckdb/common/mutex.hpp"

#include <chrono>
#include <condition_variable>
#include <functional>

namespace duckdb {

//! The state the queue keeps on every commit it holds, whatever runs the commit
struct DuckLakeQueuedCommit {
	bool done = false;
	//! Whether the commit did not run to its end, so that it is unknown whether it published its changes
	bool interrupted = false;
};

//! Runs the commits of a catalog one at a time. The commit that finds no commit running runs the queued commits itself,
//! the others wait for their result. The commit at the front of the queue runs next, together with all queued commits
//! that can share its snapshot. COMMIT derives from DuckLakeQueuedCommit and has CanShareSnapshotWith(other) and
//! HasResult(), whether it ran to its end with a result or an error.
template <class COMMIT>
class DuckLakeCommitQueue {
public:
	using run_commits_t = std::function<void(vector<reference<COMMIT>> &)>;

	//! The number of commits that share a snapshot at most
	static constexpr idx_t MAX_COMMIT_GROUP = 256;
	//! How long a test holds its commits back at most, so that a hold that is never met fails the test instead of
	//! hanging it
	static constexpr int64_t MAX_COMMIT_HOLD_SECONDS = 60;

	//! With a hold, the commits only start to run once that many wait in the queue (for tests)
	void Submit(COMMIT &commit, idx_t hold, const run_commits_t &run_commits) {
		unique_lock<mutex> guard(lock);
		pending.push_back(commit);
		if (hold > 0) {
			// a test holds its commits back until they all wait, so that they form the groups it expects
			released = released || pending.size() >= hold;
			ready.notify_all();
			bool met = ready.wait_for(guard, std::chrono::seconds(MAX_COMMIT_HOLD_SECONDS),
			                          [&] { return released || commit.done; });
			released = released || !met;
			ready.notify_all();
		}
		ready.wait(guard, [&] { return commit.done || !running; });
		if (commit.done) {
			return;
		}
		running = true;
		vector<reference<COMMIT>> commits;
		try {
			while (!commit.done) {
				commits = TakeNext();
				guard.unlock();
				run_commits(commits);
				guard.lock();
				for (auto &entry : commits) {
					entry.get().done = true;
				}
				commits.clear();
				ready.notify_all();
			}
		} catch (...) {
			// LCOV_EXCL_START: the commits catch their errors, only a failure outside of them gets here
			// the queue must not stay blocked, and it must not keep the commit of a caller that leaves
			if (!guard.owns_lock()) {
				guard.lock();
			}
			for (auto &entry : commits) {
				auto &taken = entry.get();
				taken.interrupted = !taken.HasResult();
				taken.done = true;
			}
			if (!commit.done) {
				for (auto entry = pending.begin(); entry != pending.end(); entry++) {
					if (&entry->get() == &commit) {
						pending.erase(entry);
						break;
					}
				}
				commit.interrupted = true;
				commit.done = true;
			}
		} // LCOV_EXCL_STOP
		running = false;
		released = released && !pending.empty();
		ready.notify_all();
	}

private:
	vector<reference<COMMIT>> TakeNext() {
		vector<reference<COMMIT>> result;
		// the commits are taken off the queue after the only allocation, so that a failure loses none of them
		result.reserve(MinValue<idx_t>(pending.size(), MAX_COMMIT_GROUP));
		result.push_back(pending.front());
		pending.pop_front();
		auto &first = result[0].get();
		// the commits that cannot share the snapshot keep their place in the queue
		for (auto entry = pending.begin(); entry != pending.end() && result.size() < MAX_COMMIT_GROUP;) {
			if (first.CanShareSnapshotWith(entry->get())) {
				result.push_back(*entry);
				entry = pending.erase(entry);
			} else {
				entry++;
			}
		}
		return result;
	}

private:
	mutex lock;
	std::condition_variable ready;
	deque<reference<COMMIT>> pending;
	bool running = false;
	//! Whether the commits that a test held back can run
	bool released = false;
};

} // namespace duckdb
