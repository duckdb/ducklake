#include "storage/ducklake_transaction_changes.hpp"
#include "common/ducklake_util.hpp"

namespace duckdb {

namespace {

enum class ChangeType {
	CREATED_TABLE,
	CREATED_VIEW,
	CREATED_SCHEMA,
	DROPPED_SCHEMA,
	DROPPED_TABLE,
	DROPPED_VIEW,
	INSERTED_INTO_TABLE,
	DELETED_FROM_TABLE,
	INSERTED_INTO_TABLE_INLINED,
	DELETED_FROM_TABLE_INLINED,
	FLUSHED_INLINE_DATA_FOR_TABLE,
	ALTERED_TABLE,
	ALTERED_VIEW,
	COMPACTED_TABLE,
	MERGE_ADJACENT,
	REWRITE_DELETE,
	CREATED_SCALAR_MACRO,
	CREATED_TABLE_MACRO,
	DROPPED_SCALAR_MACRO,
	DROPPED_TABLE_MACRO,
	CREATED_SNAPSHOT_TAG,
	DROPPED_SNAPSHOT_TAG,
	CREATED_BRANCH,
	DROPPED_BRANCH,
	MERGED_BRANCH,
	EXPIRED_SNAPSHOT
};

constexpr StringUtil::EnumStringLiteral CHANGE_TYPE_NAMES[] = {
    {static_cast<uint32_t>(ChangeType::CREATED_TABLE), "created_table"},
    {static_cast<uint32_t>(ChangeType::CREATED_VIEW), "created_view"},
    {static_cast<uint32_t>(ChangeType::CREATED_SCALAR_MACRO), "created_scalar_macro"},
    {static_cast<uint32_t>(ChangeType::CREATED_TABLE_MACRO), "created_table_macro"},
    {static_cast<uint32_t>(ChangeType::CREATED_SCHEMA), "created_schema"},
    {static_cast<uint32_t>(ChangeType::DROPPED_SCHEMA), "dropped_schema"},
    {static_cast<uint32_t>(ChangeType::DROPPED_TABLE), "dropped_table"},
    {static_cast<uint32_t>(ChangeType::DROPPED_VIEW), "dropped_view"},
    {static_cast<uint32_t>(ChangeType::INSERTED_INTO_TABLE), "inserted_into_table"},
    {static_cast<uint32_t>(ChangeType::DROPPED_SCALAR_MACRO), "dropped_scalar_macro"},
    {static_cast<uint32_t>(ChangeType::DROPPED_TABLE_MACRO), "dropped_table_macro"},
    {static_cast<uint32_t>(ChangeType::ALTERED_TABLE), "altered_table"},
    {static_cast<uint32_t>(ChangeType::ALTERED_VIEW), "altered_view"},
    {static_cast<uint32_t>(ChangeType::DELETED_FROM_TABLE), "deleted_from_table"},
    {static_cast<uint32_t>(ChangeType::COMPACTED_TABLE), "compacted_table"},
    {static_cast<uint32_t>(ChangeType::MERGE_ADJACENT), "merge_adjacent"},
    {static_cast<uint32_t>(ChangeType::REWRITE_DELETE), "rewrite_delete"},
    {static_cast<uint32_t>(ChangeType::INSERTED_INTO_TABLE_INLINED), "inlined_insert"},
    {static_cast<uint32_t>(ChangeType::DELETED_FROM_TABLE_INLINED), "inlined_delete"},
    {static_cast<uint32_t>(ChangeType::FLUSHED_INLINE_DATA_FOR_TABLE), "flushed_inlined"},
    {static_cast<uint32_t>(ChangeType::FLUSHED_INLINE_DATA_FOR_TABLE), "inline_flush"},
    {static_cast<uint32_t>(ChangeType::CREATED_SNAPSHOT_TAG), "created_tag"},
    {static_cast<uint32_t>(ChangeType::DROPPED_SNAPSHOT_TAG), "dropped_tag"},
    {static_cast<uint32_t>(ChangeType::CREATED_BRANCH), "created_branch"},
    {static_cast<uint32_t>(ChangeType::DROPPED_BRANCH), "dropped_branch"},
    {static_cast<uint32_t>(ChangeType::MERGED_BRANCH), "merged_branch"},
    {static_cast<uint32_t>(ChangeType::EXPIRED_SNAPSHOT), "expired_snapshot"}};

struct ParsedChange {
	ChangeType change_type;
	string change_value;
};

ChangeType ParseChangeType(const string &changes_made, idx_t &pos) {
	idx_t start_pos = pos;
	for (; pos < changes_made.size(); pos++) {
		if (changes_made[pos] == ':') {
			break;
		}
	}
	auto change_type_str = changes_made.substr(start_pos, pos - start_pos);
	try {
		return static_cast<ChangeType>(
		    StringUtil::StringToEnum(CHANGE_TYPE_NAMES, sizeof(CHANGE_TYPE_NAMES) / sizeof(CHANGE_TYPE_NAMES[0]),
		                             "ChangeType", change_type_str.c_str()));
	} catch (NotImplementedException &) {
		throw InvalidInputException("Unsupported change type %s", change_type_str);
	}
}

string ParseChangeValue(const string &changes_made, idx_t &pos) {
	// parse until we find an unquoted comma
	bool in_quotes = false;
	idx_t start_pos = pos;
	for (; pos < changes_made.size(); pos++) {
		if (!in_quotes && changes_made[pos] == ',') {
			// found an unquoted comma
			break;
		}
		if (changes_made[pos] == '"') {
			in_quotes = !in_quotes;
		}
	}
	return changes_made.substr(start_pos, pos - start_pos);
}

ParsedChange ParseChangeEntry(const string &changes_made, idx_t &pos) {
	ParsedChange info;
	info.change_type = ParseChangeType(changes_made, pos);
	if (pos >= changes_made.size() || changes_made[pos] != ':') {
		throw InvalidInputException("Expected a colon after the change type");
	}
	pos++;
	info.change_value = ParseChangeValue(changes_made, pos);
	return info;
}

vector<ParsedChange> ParseChangesList(const string &changes_made) {
	vector<ParsedChange> result;
	idx_t pos = 0;
	while (pos < changes_made.size()) {
		result.push_back(ParseChangeEntry(changes_made, pos));
		if (pos >= changes_made.size()) {
			break;
		}
		if (changes_made[pos] != ',') {
			throw InvalidInputException("Expected a comma separating the change entry");
		}
		pos++;
	}
	return result;
}

} // namespace

SnapshotChangeInformation SnapshotChangeInformation::ParseChangesMade(const string &changes_made) {
	auto change_list = ParseChangesList(changes_made);

	SnapshotChangeInformation result;
	for (auto &entry : change_list) {
		switch (entry.change_type) {
		case ChangeType::CREATED_TABLE: {
			auto catalog_value = DuckLakeUtil::ParseCatalogEntry(entry.change_value);
			result.created_tables[catalog_value.SchemaKey()].insert(make_pair(std::move(catalog_value.name), "table"));
			break;
		}
		case ChangeType::CREATED_SCALAR_MACRO: {
			auto catalog_value = DuckLakeUtil::ParseCatalogEntry(entry.change_value);
			result.created_scalar_macros[catalog_value.SchemaKey()].insert(
			    make_pair(std::move(catalog_value.name), "scalar_macro"));
			break;
		}
		case ChangeType::CREATED_TABLE_MACRO: {
			auto catalog_value = DuckLakeUtil::ParseCatalogEntry(entry.change_value);
			result.created_table_macros[catalog_value.SchemaKey()].insert(
			    make_pair(std::move(catalog_value.name), "table_macro"));
			break;
		}
		case ChangeType::CREATED_VIEW: {
			auto catalog_value = DuckLakeUtil::ParseCatalogEntry(entry.change_value);
			result.created_tables[catalog_value.SchemaKey()].insert(make_pair(std::move(catalog_value.name), "view"));
			break;
		}
		case ChangeType::CREATED_SCHEMA: {
			auto schema_path = StringsToIdentifiers(DuckLakeUtil::ParseQuotedList(entry.change_value, '.'));
			result.created_schemas.insert(DuckLakeUtil::ToQuotedList(schema_path, '.'));
			break;
		}
		case ChangeType::DROPPED_SCHEMA:
			result.dropped_schemas.insert(SchemaIndex(StringUtil::ToUnsigned(entry.change_value)));
			break;
		case ChangeType::DROPPED_TABLE:
			result.dropped_tables.insert(TableIndex(StringUtil::ToUnsigned(entry.change_value)));
			break;
		case ChangeType::DROPPED_SCALAR_MACRO:
			result.dropped_scalar_macros.insert(MacroIndex(StringUtil::ToUnsigned(entry.change_value)));
			break;
		case ChangeType::DROPPED_TABLE_MACRO:
			result.dropped_table_macros.insert(MacroIndex(StringUtil::ToUnsigned(entry.change_value)));
			break;
		case ChangeType::DROPPED_VIEW:
			result.dropped_views.insert(TableIndex(StringUtil::ToUnsigned(entry.change_value)));
			break;
		case ChangeType::INSERTED_INTO_TABLE:
			result.inserted_tables.insert(TableIndex(StringUtil::ToUnsigned(entry.change_value)));
			break;
		case ChangeType::DELETED_FROM_TABLE:
			result.tables_deleted_from.insert(TableIndex(StringUtil::ToUnsigned(entry.change_value)));
			break;
		case ChangeType::ALTERED_TABLE:
			result.altered_tables.insert(TableIndex(StringUtil::ToUnsigned(entry.change_value)));
			break;
		case ChangeType::ALTERED_VIEW:
			result.altered_views.insert(TableIndex(StringUtil::ToUnsigned(entry.change_value)));
			break;
		case ChangeType::COMPACTED_TABLE:
			result.tables_compacted.insert(TableIndex(StringUtil::ToUnsigned(entry.change_value)));
			break;
		case ChangeType::MERGE_ADJACENT:
			result.tables_merge_adjacent.insert(TableIndex(StringUtil::ToUnsigned(entry.change_value)));
			break;
		case ChangeType::REWRITE_DELETE:
			result.tables_rewrite_delete.insert(TableIndex(StringUtil::ToUnsigned(entry.change_value)));
			break;
		case ChangeType::INSERTED_INTO_TABLE_INLINED:
			result.tables_inserted_inlined.insert(TableIndex(StringUtil::ToUnsigned(entry.change_value)));
			break;
		case ChangeType::DELETED_FROM_TABLE_INLINED:
			result.tables_deleted_inlined.insert(TableIndex(StringUtil::ToUnsigned(entry.change_value)));
			break;
		case ChangeType::FLUSHED_INLINE_DATA_FOR_TABLE:
			result.tables_flushed_inlined.insert(TableIndex(StringUtil::ToUnsigned(entry.change_value)));
			break;
		case ChangeType::CREATED_SNAPSHOT_TAG: {
			idx_t pos = 0;
			result.created_snapshot_tags.insert(DuckLakeUtil::ParseQuotedValue(entry.change_value, pos));
			break;
		}
		case ChangeType::DROPPED_SNAPSHOT_TAG: {
			idx_t pos = 0;
			result.dropped_snapshot_tags.insert(DuckLakeUtil::ParseQuotedValue(entry.change_value, pos));
			break;
		}
		case ChangeType::CREATED_BRANCH: {
			idx_t pos = 0;
			result.created_branches.insert(DuckLakeUtil::ParseQuotedValue(entry.change_value, pos));
			break;
		}
		case ChangeType::DROPPED_BRANCH: {
			idx_t pos = 0;
			result.dropped_branches.insert(DuckLakeUtil::ParseQuotedValue(entry.change_value, pos));
			break;
		}
		case ChangeType::MERGED_BRANCH: {
			idx_t pos = 0;
			result.merged_branches.insert(DuckLakeUtil::ParseQuotedValue(entry.change_value, pos));
			break;
		}
		case ChangeType::EXPIRED_SNAPSHOT:
			result.expired_snapshots.insert(StringUtil::ToUnsigned(entry.change_value));
			break;
		default:
			throw InternalException("Unsupported change type in ParseChangesMade");
		}
	}
	return result;
}

bool SnapshotChangeInformation::TryParseChangesMade(const string &changes_made, SnapshotChangeInformation &result) {
	try {
		result = ParseChangesMade(changes_made);
		return true;
	} catch (InternalException &) {
		// LCOV_EXCL_START: the parser raises no internal error for a changes text
		throw;
		// LCOV_EXCL_STOP
	} catch (std::exception &) { // NOLINT
		// a change type or a value of another build
		return false;
	}
}

set<TableIndex> SnapshotChangeInformation::TablesWithChangedStats() const {
	set<TableIndex> result;
	for (auto tables :
	     {&altered_tables, &inserted_tables, &tables_deleted_from, &tables_inserted_inlined, &tables_deleted_inlined,
	      &tables_flushed_inlined, &tables_merge_adjacent, &tables_rewrite_delete}) {
		result.insert(tables->begin(), tables->end());
	}
	return result;
}

string SnapshotChangeInformation::MoveExpiredSnapshots(const string &changes_made, idx_t after_snapshot, idx_t offset) {
	string result;
	idx_t pos = 0;
	while (pos < changes_made.size()) {
		auto start = pos;
		auto entry = ParseChangeEntry(changes_made, pos);
		if (!result.empty()) {
			result += ",";
		}
		auto snapshot_id =
		    entry.change_type == ChangeType::EXPIRED_SNAPSHOT ? StringUtil::ToUnsigned(entry.change_value) : idx_t(0);
		if (snapshot_id > after_snapshot) {
			result += "expired_snapshot:" + to_string(snapshot_id + offset);
		} else {
			result += changes_made.substr(start, pos - start);
		}
		// the separator of the next entry
		pos++;
	}
	return result;
}

} // namespace duckdb
