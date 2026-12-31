#include "common/ducklake_branch_chain.hpp"
#include "storage/ducklake_metadata_info.hpp"
#include "duckdb/common/string_util.hpp"

#include <algorithm>

namespace duckdb {

DuckLakeBranchChain::DuckLakeBranchChain(vector<DuckLakeBranchSegment> segments_p) : segments(std::move(segments_p)) {
}

DuckLakeBranchChain DuckLakeBranchChain::Main() {
	return OfBranch(0);
}

DuckLakeBranchChain DuckLakeBranchChain::OfBranch(idx_t branch_id) {
	vector<DuckLakeBranchSegment> segments;
	segments.push_back({branch_id, optional_idx()});
	return DuckLakeBranchChain(std::move(segments));
}

optional_ptr<const DuckLakeBranchInfo> DuckLakeBranchChain::FindBranch(const vector<DuckLakeBranchInfo> &branches,
                                                                       idx_t branch_id) {
	for (auto &branch : branches) {
		if (branch.branch_id == branch_id) {
			return &branch;
		}
	}
	return nullptr;
}

optional_ptr<const DuckLakeBranchInfo> DuckLakeBranchChain::FindBranch(const vector<DuckLakeBranchInfo> &branches,
                                                                       const string &name) {
	return FindBranch(branches, name, vector<DuckLakeBranchInfo>());
}

optional_ptr<const DuckLakeBranchInfo> DuckLakeBranchChain::FindBranch(const vector<DuckLakeBranchInfo> &branches,
                                                                       const string &name,
                                                                       const vector<DuckLakeBranchInfo> &ignored) {
	optional_ptr<const DuckLakeBranchInfo> result;
	for (auto &branch : branches) {
		if (StringUtil::CIEquals(branch.name, name) && !FindBranch(ignored, branch.branch_id)) {
			result = &branch;
		}
	}
	return result;
}

optional_ptr<const DuckLakeBranchInfo> DuckLakeBranchChain::FindNamedParent(const vector<DuckLakeBranchInfo> &branches,
                                                                            const DuckLakeBranchInfo &branch) {
	auto parent_id = branch.parent_id;
	for (idx_t step = 0; step < branches.size() && parent_id.IsValid(); step++) {
		auto parent = FindBranch(branches, parent_id.GetIndex());
		if (!parent || parent->branch_id == 0 || !parent->name.empty()) {
			return parent;
		}
		parent_id = parent->parent_id;
	}
	return nullptr;
}

DuckLakeBranchChain DuckLakeBranchChain::Resolve(const vector<DuckLakeBranchInfo> &branches, idx_t branch_id) {
	vector<DuckLakeBranchSegment> segments;
	// the cap of a parent is the fork snapshot of its child, clamped by the caps below it
	optional_idx cap;
	auto current = branch_id;
	while (true) {
		if (segments.size() > branches.size()) {
			throw InvalidInputException("Corrupt DuckLake - the parents of branch %llu form a cycle", branch_id);
		}
		auto branch = FindBranch(branches, current);
		if (!branch) {
			throw InvalidInputException("Corrupt DuckLake - branch %llu in the chain of branch %llu does not exist",
			                            current, branch_id);
		}
		segments.push_back({current, cap});
		if (!branch->parent_id.IsValid()) {
			break;
		}
		if (!branch->parent_branch_snapshot.IsValid()) {
			throw InvalidInputException("Corrupt DuckLake - branch %llu has a parent but no parent snapshot", current);
		}
		auto parent_cap = branch->parent_branch_snapshot.GetIndex();
		if (!cap.IsValid() || parent_cap < cap.GetIndex()) {
			cap = parent_cap;
		}
		current = branch->parent_id.GetIndex();
	}
	std::reverse(segments.begin(), segments.end());
	return DuckLakeBranchChain(std::move(segments));
}

bool DuckLakeBranchChain::SharedSnapshot(const DuckLakeBranchChain &left, const DuckLakeBranchChain &right,
                                         optional_idx &snapshot_id) {
	idx_t common = 0;
	while (common < left.segments.size() && common < right.segments.size() &&
	       left.segments[common].branch_id == right.segments[common].branch_id) {
		common++;
	}
	if (common == 0) {
		return false;
	}
	// the chain with the lower cap at the last common branch stops reading it first
	auto &left_cap = left.segments[common - 1].last_snapshot;
	auto &right_cap = right.segments[common - 1].last_snapshot;
	snapshot_id = left_cap;
	if (right_cap.IsValid() && (!left_cap.IsValid() || right_cap.GetIndex() < left_cap.GetIndex())) {
		snapshot_id = right_cap;
	}
	return true;
}

optional_idx DuckLakeBranchChain::YoungestFork(const vector<DuckLakeBranchInfo> &branches, idx_t branch_id) {
	optional_idx youngest_fork;
	for (auto &branch : branches) {
		// a row without a fork snapshot forks nothing
		if (!branch.parent_id.IsValid() || branch.parent_id.GetIndex() != branch_id ||
		    !branch.parent_branch_snapshot.IsValid()) {
			continue;
		}
		auto fork = branch.parent_branch_snapshot.GetIndex();
		if (!youngest_fork.IsValid() || fork > youngest_fork.GetIndex()) {
			youngest_fork = fork;
		}
	}
	return youngest_fork;
}

idx_t DuckLakeBranchChain::BranchId() const {
	return segments.back().branch_id;
}

bool DuckLakeBranchChain::OnBranch() const {
	return BranchId() != 0;
}

DuckLakeBranchChain DuckLakeBranchChain::OwnSegment() const {
	return OfBranch(BranchId());
}

DuckLakeBranchChain DuckLakeBranchChain::Above(idx_t branch_id) const {
	vector<DuckLakeBranchSegment> above;
	for (auto &segment : segments) {
		above.push_back(segment);
		if (segment.branch_id == branch_id) {
			above.clear();
		}
	}
	return DuckLakeBranchChain(std::move(above));
}

DuckLakeBranchChain DuckLakeBranchChain::FromSnapshot(idx_t first_snapshot_id) const {
	vector<DuckLakeBranchSegment> remaining;
	for (auto &segment : segments) {
		if (!segment.last_snapshot.IsValid() || segment.last_snapshot.GetIndex() >= first_snapshot_id) {
			remaining.push_back(segment);
		}
	}
	return DuckLakeBranchChain(std::move(remaining));
}

optional_idx DuckLakeBranchChain::ForkSnapshot() const {
	if (segments.size() < 2) {
		return optional_idx();
	}
	// the fork of the attached branch alone caps the segment of its parent
	return segments[segments.size() - 2].last_snapshot;
}

const vector<DuckLakeBranchSegment> &DuckLakeBranchChain::Segments() const {
	return segments;
}

optional_idx DuckLakeBranchChain::SegmentCap(idx_t position) const {
	if (position >= segments.size()) {
		throw InternalException("Branch chain position %llu is out of range", position);
	}
	return segments[position].last_snapshot;
}

idx_t DuckLakeBranchChain::SnapshotBound(optional_idx position, idx_t read_snapshot) const {
	// an embedded snapshot id of a file applies up to the cap of the segment whose add event the lineage reads
	if (!position.IsValid()) {
		return read_snapshot;
	}
	auto cap = SegmentCap(position.GetIndex());
	if (!cap.IsValid()) {
		return read_snapshot;
	}
	return MinValue(read_snapshot, cap.GetIndex());
}

static string ColumnPrefix(const string &prefix) {
	return prefix.empty() ? string() : prefix + ".";
}

string DuckLakeBranchChain::Predicate(const string &prefix, const string &snapshot_column,
                                      const string &branch_column) const {
	auto column_prefix = ColumnPrefix(prefix);
	vector<string> arms;
	for (auto &segment : segments) {
		auto &cap = segment.last_snapshot;
		if (cap.IsValid()) {
			arms.push_back(StringUtil::Format("(%s%s = %llu AND %s%s <= %llu)", column_prefix, branch_column,
			                                  segment.branch_id, column_prefix, snapshot_column, cap.GetIndex()));
		} else {
			arms.push_back(StringUtil::Format("%s%s = %llu", column_prefix, branch_column, segment.branch_id));
		}
	}
	return StringUtil::Join(arms, " OR ");
}

string DuckLakeBranchChain::SegmentPosition(const string &prefix, const string &branch_column) const {
	string arms;
	for (idx_t position = 0; position < segments.size(); position++) {
		arms += StringUtil::Format(" WHEN %llu THEN %llu", segments[position].branch_id, position);
	}
	return StringUtil::Format("CASE %s%s%s END", ColumnPrefix(prefix), branch_column, arms);
}

const DuckLakeBranchSegment &DuckLakeBranchChain::SegmentOf(idx_t snapshot_id) const {
	// the ids of a chain are contiguous, so the first segment whose cap reaches the id holds it
	for (auto &segment : segments) {
		if (!segment.last_snapshot.IsValid() || snapshot_id <= segment.last_snapshot.GetIndex()) {
			return segment;
		}
	}
	// LCOV_EXCL_START
	return segments.back();
	// LCOV_EXCL_STOP
}

bool DuckLakeBranchChain::Contains(idx_t branch_id, idx_t snapshot_id) const {
	for (auto &segment : segments) {
		if (segment.branch_id != branch_id) {
			continue;
		}
		return !segment.last_snapshot.IsValid() || snapshot_id <= segment.last_snapshot.GetIndex();
	}
	return false;
}

idx_t DuckLakeBranchChain::OwnerOf(idx_t snapshot_id) const {
	return SegmentOf(snapshot_id).branch_id;
}

DuckLakeBranchSide::DuckLakeBranchSide(DuckLakeBranchChain chain_p, idx_t base_id_p, idx_t after_snapshot_p,
                                       idx_t last_snapshot_p)
    : chain(std::move(chain_p)), base_id(base_id_p), after_snapshot(after_snapshot_p), last_snapshot(last_snapshot_p) {
}

string DuckLakeBranchSide::Predicate() const {
	return StringUtil::Format("(%s) AND snapshot_id > %llu AND snapshot_id <= %llu", chain.Predicate(""),
	                          after_snapshot, last_snapshot);
}

} // namespace duckdb
