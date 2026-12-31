#include "metadata_manager/postgres_metadata_manager.hpp"
#include "common/ducklake_util.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/extension_helper.hpp"
#include "duckdb/transaction/meta_transaction.hpp"
#include "storage/ducklake_catalog.hpp"
#include "storage/ducklake_transaction.hpp"
#include "storage/ducklake_metadata_info.hpp"
#include "storage/ducklake_table_entry.hpp"
#include "common/ducklake_types.hpp"
#include "duckdb/common/type_visitor.hpp"
#include "duckdb/common/vector/list_vector.hpp"
#include "duckdb/common/vector/struct_vector.hpp"

namespace duckdb {

static bool HasFourDigitDatePrefix(const string &value) {
	return value.size() >= 10 && StringUtil::CharacterIsDigit(value[0]) && StringUtil::CharacterIsDigit(value[1]) &&
	       StringUtil::CharacterIsDigit(value[2]) && StringUtil::CharacterIsDigit(value[3]) && value[4] == '-' &&
	       StringUtil::CharacterIsDigit(value[5]) && StringUtil::CharacterIsDigit(value[6]) && value[7] == '-' &&
	       StringUtil::CharacterIsDigit(value[8]) && StringUtil::CharacterIsDigit(value[9]);
}

static bool IsInfinityLiteral(const string &value) {
	return value == "infinity" || value == "-infinity";
}

static bool IsPostgresTemporalStatsType(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::DATE:
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_SEC:
	case LogicalTypeId::TIMESTAMP_MS:
	case LogicalTypeId::TIMESTAMP_TZ:
	case LogicalTypeId::TIMESTAMP_NS:
	case LogicalTypeId::TIMESTAMP_TZ_NS:
	case LogicalTypeId::TIME:
	case LogicalTypeId::TIME_NS:
		return true;
	default:
		return false;
	}
}

static bool IsNanosecondTemporalType(const LogicalType &type) {
	return type.id() == LogicalTypeId::TIMESTAMP_NS || type.id() == LogicalTypeId::TIMESTAMP_TZ_NS ||
	       type.id() == LogicalTypeId::TIME_NS;
}

static bool IsTimeOfDayType(const LogicalType &type) {
	return type.id() == LogicalTypeId::TIME || type.id() == LogicalTypeId::TIME_NS;
}

static string GetPostgresStatsType(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::BOOLEAN:
		return "BOOLEAN";
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
		return "SMALLINT";
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::UTINYINT:
	case LogicalTypeId::USMALLINT:
		return "INTEGER";
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::UINTEGER:
		return "BIGINT";
	case LogicalTypeId::UBIGINT:
	case LogicalTypeId::HUGEINT:
	case LogicalTypeId::UHUGEINT:
		return "NUMERIC";
	case LogicalTypeId::FLOAT:
		return "REAL";
	case LogicalTypeId::DOUBLE:
		return "DOUBLE PRECISION";
	case LogicalTypeId::DATE:
		return "DATE";
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_SEC:
	case LogicalTypeId::TIMESTAMP_MS:
	case LogicalTypeId::TIMESTAMP_NS:
	case LogicalTypeId::TIME:
	case LogicalTypeId::TIME_NS:
		return "TIMESTAMP";
	case LogicalTypeId::TIMESTAMP_TZ:
	case LogicalTypeId::TIMESTAMP_TZ_NS:
		return "TIMESTAMPTZ";
	case LogicalTypeId::DECIMAL:
		return type.ToString();
	default:
		// LCOV_EXCL_START
		return string();
		// LCOV_EXCL_STOP
	}
}

static bool CanCastPostgresStatsForValueComparison(const LogicalType &type) {
	return type.IsNumeric() || type.id() == LogicalTypeId::BOOLEAN || IsPostgresTemporalStatsType(type);
}

static bool CanCastPostgresTemporalValue(const Value &value, const LogicalType &type) {
	auto string_value = value.ToString();
	if (IsInfinityLiteral(string_value)) {
		return true;
	}
	if (!HasFourDigitDatePrefix(string_value)) {
		return false;
	}
	return type.id() != LogicalTypeId::DATE || string_value.size() == 10;
}

string PostgresMetadataManager::CastValueToTarget(const Value &value, const LogicalType &type) {
	if (value.IsNull() || value.ToString().find('\0') != string::npos || type.id() == LogicalTypeId::BLOB) {
		return string();
	}
	if (RequiresValueComparison(type) && (!CanCastPostgresStatsForValueComparison(type) || !ValueIsFinite(value))) {
		return string();
	}
	if (type.id() == LogicalTypeId::UUID) {
		// canonical text sorts like the bytes
		return DuckLakeUtil::WithBinaryCollation(SQLString::ToString(value.ToString()));
	}
	if (!RequiresValueComparison(type) && type.id() != LogicalTypeId::VARCHAR) {
		return string();
	}
	if (IsTimeOfDayType(type)) {
		if (value.type().id() != type.id()) {
			return string();
		}
		// Anchor time to the epoch date so timestamp bounds can widen without wrapping.
		auto micros = value.GetValueUnsafe<int64_t>();
		if (type.id() == LogicalTypeId::TIME_NS) {
			micros /= Interval::NANOS_PER_MICRO;
		}
		return CastValueToTarget(Value::TIMESTAMP(timestamp_t(micros)), LogicalType::TIMESTAMP);
	}
	if (IsNanosecondTemporalType(type) && value.type().id() == type.id()) {
		// postgres keeps microseconds, so floor the constant and widen the stats bounds to match
		auto nanos = value.GetValueUnsafe<int64_t>();
		if (timestamp_t(nanos).IsFinite()) {
			auto micros = nanos / Interval::NANOS_PER_MICRO - (nanos % Interval::NANOS_PER_MICRO < 0 ? 1 : 0);
			auto floored = type.id() == LogicalTypeId::TIMESTAMP_NS ? Value::TIMESTAMP(timestamp_t(micros))
			                                                        : Value::TIMESTAMPTZ(timestamp_tz_t(micros));
			return CastValueToTarget(floored, floored.type());
		}
	}
	if (IsPostgresTemporalStatsType(type) && !CanCastPostgresTemporalValue(value, type)) {
		return string();
	}
	if (type.id() == LogicalTypeId::FLOAT) {
		// a bare number is NUMERIC, which compares with REAL bounds as DOUBLE PRECISION
		return "CAST(" + value.ToString() + " AS " + GetPostgresStatsType(type) + ")";
	}
	if (type.IsNumeric()) {
		return value.ToString();
	}
	auto literal = SQLString::ToString(value.ToString());
	if (type.id() == LogicalTypeId::VARCHAR) {
		return DuckLakeUtil::WithBinaryCollation(literal);
	}
	if (IsPostgresTemporalStatsType(type)) {
		return literal + "::" + GetPostgresStatsType(type);
	}
	if (type.id() == LogicalTypeId::BOOLEAN) {
		return literal + "::BOOLEAN";
	}
	return string();
}

static string PostgresSafeTemporalStatsCast(const string &stats, const LogicalType &type) {
	string regex;
	auto fraction = IsNanosecondTemporalType(type) ? "9" : "6";
	auto value = stats;
	if (IsNanosecondTemporalType(type)) {
		value = StringUtil::Format("regexp_replace(%s, '(\\.[0-9]{6})[0-9]+', '\\1')", stats);
	}
	if (IsTimeOfDayType(type)) {
		regex = StringUtil::Format("'^(([01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9](\\.[0-9]{1,%s})?|24:00:00(\\.0+)?)$'",
		                           fraction);
		return StringUtil::Format("(CASE WHEN %s ~ %s THEN DATE '1970-01-01' + %s::TIME END)", stats, regex, value);
	}
	if (type.id() == LogicalTypeId::DATE) {
		regex = "'^[0-9]{4}-(0[1-9]|1[0-2])-([0][1-9]|[12][0-9]|3[01])$'";
	} else if (type.id() == LogicalTypeId::TIMESTAMP_TZ || type.id() == LogicalTypeId::TIMESTAMP_TZ_NS) {
		regex = StringUtil::Format("'^[0-9]{4}-(0[1-9]|1[0-2])-([0][1-9]|[12][0-9]|3[01]) "
		                           "([01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9](\\.[0-9]{1,%s})?"
		                           "(Z|[+-](0[0-9]|1[0-5])(:[0-5][0-9])?)$'",
		                           fraction);
	} else {
		regex = StringUtil::Format("'^[0-9]{4}-(0[1-9]|1[0-2])-([0][1-9]|[12][0-9]|3[01])"
		                           "( ([01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9](\\.[0-9]{1,%s})?)?$'",
		                           fraction);
	}

	auto year = StringUtil::Format("substring(%s FROM 1 FOR 4)::INTEGER", stats);
	auto month = StringUtil::Format("substring(%s FROM 6 FOR 2)::INTEGER", stats);
	auto day = StringUtil::Format("substring(%s FROM 9 FOR 2)::INTEGER", stats);
	auto max_day = StringUtil::Format(
	    "(CASE WHEN %s = 2 THEN CASE WHEN mod(%s, 4) = 0 AND (mod(%s, 100) <> 0 OR mod(%s, 400) = 0) "
	    "THEN 29 ELSE 28 END WHEN %s IN (4, 6, 9, 11) THEN 30 ELSE 31 END)",
	    month, year, year, year, month);
	auto valid_date = StringUtil::Format("%s > 0 AND %s <= %s", year, day, max_day);
	return StringUtil::Format(
	    "(CASE WHEN %s ~ %s THEN CASE WHEN %s THEN %s::%s END WHEN %s IN ('infinity', '-infinity') THEN %s::%s END)",
	    stats, regex, valid_date, value, GetPostgresStatsType(type), stats, stats, GetPostgresStatsType(type));
}

string PostgresMetadataManager::CastStatsToTarget(const string &stats, const LogicalType &type,
                                                  StatsCastType cast_type) {
	if (IsPostgresTemporalStatsType(type)) {
		auto cast = PostgresSafeTemporalStatsCast(stats, type);
		if (cast_type == StatsCastType::ORDERING) {
			return cast;
		}
		if (IsNanosecondTemporalType(type)) {
			// widen truncated bounds by a microsecond
			cast = StringUtil::Format("(%s %s INTERVAL '1 microsecond')", cast,
			                          cast_type == StatsCastType::MIN ? "-" : "+");
		}
		return BoundOrInfinity(cast, GetPostgresStatsType(type), cast_type);
	}
	if (CanCastPostgresStatsForValueComparison(type)) {
		return stats + "::" + GetPostgresStatsType(type);
	}
	if (type.id() == LogicalTypeId::VARCHAR || type.id() == LogicalTypeId::UUID) {
		return DuckLakeUtil::WithBinaryCollation(stats);
	}
	return string();
}

string PostgresMetadataManager::ListLookupCondition(const vector<Value> &values, StatsListLookups &lookups,
                                                    const string &stats_alias) {
	auto &type = lookups.type;
	vector<string> constants;
	for (auto &value : values) {
		constants.push_back(CastValueToTarget(value, type));
		if (constants.back().empty()) {
			return string();
		}
	}
	auto min_value = CastStatsToTarget(stats_alias + ".min_value", type, StatsCastType::MIN);
	auto max_value = CastStatsToTarget(stats_alias + ".max_value", type, StatsCastType::MAX);
	auto list_type = RequiresValueComparison(type) ? GetPostgresStatsType(type) : "VARCHAR";
	// a subquery without references to the file is evaluated once
	auto sorted_list = StringUtil::Format("ARRAY(SELECT UNNEST(ARRAY[%s]::%s[]) ORDER BY 1)",
	                                      StringUtil::Join(constants, ", "), list_type);
	// another writer may keep the bounds as TEXT, which Postgres before 14 does not look up in a VARCHAR array
	auto position = StringUtil::Format("WIDTH_BUCKET(CAST(%s AS %s), %s)", max_value, list_type, sorted_list);
	// a file that covers the first value skips the search, which walks through the elements of a text or NUMERIC array
	return StringUtil::Format("%s BETWEEN %s AND %s OR (%s)[%s] >= %s", constants[0], min_value, max_value, sorted_list,
	                          position, min_value);
}

PostgresMetadataManager::PostgresMetadataManager(DuckLakeTransaction &transaction)
    : DuckLakeMetadataManager(transaction) {
}

bool PostgresMetadataManager::ShowsConcurrentCommits() const {
	auto &catalog = transaction.GetCatalog();
	if (catalog.OnBranch()) {
		return DuckLakeMetadataManager::ShowsConcurrentCommits();
	}
	// READ COMMITTED metadata reads see the commits of other transactions
	auto &parameters = catalog.MetadataParameters();
	auto isolation_level = parameters.find("isolation_level");
	return isolation_level != parameters.end() && IsReadCommitted(isolation_level->second);
}

bool PostgresMetadataManager::InsertsInlinedRowsAfterBatch(idx_t row_count) const {
	// the copy of a separate insert costs more round trips than parsing the VALUES text of a few rows
	static constexpr idx_t MAX_INLINED_ROWS_IN_BATCH = 100;
	return row_count > MAX_INLINED_ROWS_IN_BATCH;
}

bool PostgresMetadataManager::TypeIsNativelySupported(const LogicalType &type) {
	switch (type.id()) {
	// Unnamed composite types are not supported.
	case LogicalTypeId::STRUCT:
	case LogicalTypeId::MAP:
	case LogicalTypeId::LIST:
	case LogicalTypeId::UBIGINT:
	case LogicalTypeId::HUGEINT:
	case LogicalTypeId::UHUGEINT:
	// Postgres timestamp/date ranges are narrower than DuckDB's, and its TIME keeps only microseconds
	case LogicalTypeId::TIME_NS:
	case LogicalTypeId::DATE:
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_TZ:
	case LogicalTypeId::TIMESTAMP_TZ_NS:
	case LogicalTypeId::TIMESTAMP_SEC:
	case LogicalTypeId::TIMESTAMP_MS:
	case LogicalTypeId::TIMESTAMP_NS:
	// Postgres bytea input format differs from DuckDB's blob text format
	case LogicalTypeId::BLOB:
	// Postgres cannot store null bytes in VARCHAR/TEXT columns
	case LogicalTypeId::VARCHAR:
	case LogicalTypeId::VARIANT:
	// If we knew that the Postgres installation has PostGIS installed, we could support GEOMETRY in the future.
	case LogicalTypeId::GEOMETRY:
		return false;
	default:
		return true;
	}
}

static bool ContainsNulByte(Vector &vector, idx_t offset, idx_t count) {
	vector.Flatten();
	auto &validity = FlatVector::Validity(vector);
	switch (vector.GetType().id()) {
	case LogicalTypeId::VARCHAR: {
		auto strings = FlatVector::GetData<string_t>(vector);
		for (idx_t i = offset; i < offset + count; i++) {
			if (validity.RowIsValid(i) && memchr(strings[i].GetData(), '\0', strings[i].GetSize())) {
				return true;
			}
		}
		return false;
	}
	case LogicalTypeId::STRUCT:
		for (auto &child : StructVector::GetEntries(vector)) {
			if (ContainsNulByte(child, offset, count)) {
				return true;
			}
		}
		return false;
	case LogicalTypeId::LIST:
	case LogicalTypeId::MAP: {
		auto entries = FlatVector::GetData<list_entry_t>(vector);
		auto &child = ListVector::GetChildMutable(vector);
		for (idx_t i = offset; i < offset + count; i++) {
			if (validity.RowIsValid(i) && ContainsNulByte(child, entries[i].offset, entries[i].length)) {
				return true;
			}
		}
		return false;
	}
	default:
		return false;
	}
}

bool PostgresMetadataManager::CanInlineValues(DataChunk &chunk) {
	// nested values are stored as text, which cannot hold a NUL byte
	for (auto &column : chunk.data) {
		auto &type = column.GetType();
		if (DuckLakeTypes::IsNested(type) && TypeVisitor::Contains(type, LogicalTypeId::VARCHAR) &&
		    ContainsNulByte(column, 0, chunk.size())) {
			return false;
		}
	}
	return true;
}

string PostgresMetadataManager::GetColumnTypeInternal(const LogicalType &column_type) {
	switch (column_type.id()) {
	case LogicalTypeId::DOUBLE:
		return "DOUBLE PRECISION";
	case LogicalTypeId::TINYINT:
		return "SMALLINT";
	case LogicalTypeId::UTINYINT:
	case LogicalTypeId::USMALLINT:
	case LogicalTypeId::SQLNULL:
		return "INTEGER";
	case LogicalTypeId::UINTEGER:
		return "BIGINT";
	case LogicalTypeId::FLOAT:
		return "REAL";
	case LogicalTypeId::BLOB:
	case LogicalTypeId::VARCHAR:
		return "BYTEA";
	case LogicalTypeId::UBIGINT:
	case LogicalTypeId::HUGEINT:
	case LogicalTypeId::UHUGEINT:
	case LogicalTypeId::TIME_NS:
	case LogicalTypeId::DATE:
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_TZ:
	case LogicalTypeId::TIMESTAMP_TZ_NS:
	case LogicalTypeId::TIMESTAMP_SEC:
	case LogicalTypeId::TIMESTAMP_MS:
	case LogicalTypeId::TIMESTAMP_NS:
		return "VARCHAR";
	default:
		return column_type.ToString();
	}
}

bool PostgresMetadataManager::IsRetryableCommitError(const string &message) const {
	// constraint names are not translated, so a conflict on a metadata primary key is found in any language
	for (auto end = message.find("_pkey"); end != string::npos; end = message.find("_pkey", end + 1)) {
		auto start = end;
		while (start > 0 && (StringUtil::CharacterIsAlphaNumeric(message[start - 1]) || message[start - 1] == '_')) {
			start--;
		}
		if (StringUtil::StartsWith(message.substr(start, end - start), "ducklake_")) {
			return true;
		}
	}
	// another commit created the inlined deletion table of the batch first, the commit sent again finds it
	if (executed_error.empty() || message != executed_error) {
		return false;
	}
	auto deletion_table = message.find(INLINED_DELETION_TABLE_PREFIX);
	return deletion_table != string::npos && message.find("already exists", deletion_table) != string::npos;
}

string PostgresMetadataManager::CommitErrorHint(const string &message) const {
	if (StringUtil::Contains(message, "canceling statement due to lock timeout")) {
		return "Another transaction holds a lock that this commit needs, such as the lock of a reader on an inlined "
		       "data table that the commit drops or renames (see pg_stat_activity). End that transaction or run the "
		       "statement again later.\n";
	}
	return DuckLakeMetadataManager::CommitErrorHint(message);
}

unique_ptr<QueryResult> PostgresMetadataManager::LockSnapshots(bool short_wait) {
	// the long wait outlasts the default deadlock_timeout, after which an autovacuum of the table gives way
	string lock = short_wait ? "SET LOCAL lock_timeout = '200ms';" : "SET LOCAL lock_timeout = '1500ms';";
	// every commit inserts into the table, a transaction that begins with the lock sees the commits it waited for
	lock += "LOCK TABLE {METADATA_CATALOG}.ducklake_snapshot IN SHARE ROW EXCLUSIVE MODE;";
	// a transaction that waits for the table can hold a lock this one needs, so this one waits for no other lock
	lock += "SET LOCAL lock_timeout = 1;";
	// the server does not see a wait inside this process, so it ends the session after this long without a statement
	lock += "SET LOCAL idle_in_transaction_session_timeout = '10s';";
	return Execute(DuckLakeSnapshot(), lock);
}

bool PostgresMetadataManager::IsLockTimeout(const ErrorData &error) const {
	// the server can translate the text of an error, and an older postgres_scanner does not report the code
	auto code = error.ExtraInfo().find("sqlstate");
	return (code != error.ExtraInfo().end() && code->second == "55P03") ||
	       StringUtil::Contains(error.RawMessage(), "canceling statement due to lock timeout");
}

unordered_set<string> PostgresMetadataManager::ListMetadataTables(const string &prefix) {
	// the server lists the tables, so a table another connection committed is seen without a catalog refresh
	auto &catalog = transaction.GetCatalog();
	auto remote_query = StringUtil::Format("SELECT tablename FROM pg_catalog.pg_tables WHERE schemaname = %s "
	                                       "AND tablename LIKE '%s%%'",
	                                       SQLString::ToString(catalog.MetadataSchemaName().GetIdentifierName()),
	                                       StringUtil::Replace(prefix, "_", "\\_"));
	auto query = StringUtil::Format(
	    "SELECT tablename FROM postgres_query({METADATA_CATALOG_NAME_LITERAL}, %s, use_transaction = true)",
	    SQLString::ToString(remote_query));
	return ReadTableNames(*DuckLakeMetadataManager::Query(query));
}

void PostgresMetadataManager::MigrateInlinedDataTypes() {
	// a 2.0 catalog whose version string was rewound reaches this step with the column rows already converted
	auto columns = DuckLakeMetadataManager::Query(GetInlinedTableColumnsSql(
	    optional_idx(), HasMetadataColumn("ducklake_column", "branch_id"), DuckLakeBranchChain::Main(),
	    HasMetadataColumn("ducklake_inlined_data_tables", "branch_id")));
	columns->ThrowIfError("Failed to read the columns of inlined-data tables while migrating: ");
	map<Identifier, identifier_map_t<string>> inlined_tables;
	for (auto &row : *columns) {
		inlined_tables[row.GetValue<Identifier>(0)][row.GetValue<Identifier>(1)] = row.GetValue<string>(2);
	}
	for (auto &inlined_table : inlined_tables) {
		auto &table_name = inlined_table.first;
		auto probe = DuckLakeMetadataManager::Query(
		    StringUtil::Format("SELECT * FROM {METADATA_CATALOG}.%s LIMIT 0", table_name));
		if (probe->HasError() || probe->GetNames().size() < 3) {
			continue;
		}
		// the metadata columns are always the first three columns, user columns follow
		auto &names = probe->GetNames();
		DuckLakeInlinedColNames col_names(false);
		col_names.row_id = names[0];
		col_names.begin_snapshot = names[1];
		col_names.end_snapshot = names[2];
		vector<string> select_list;
		for (idx_t i = 0; i < 3; i++) {
			select_list.push_back(SQLQuotedIdentifier::ToString(names[i]));
		}
		string column_defs;
		bool rewrite = false;
		for (idx_t i = 3; i < names.size(); i++) {
			auto column_type = inlined_table.second.find(names[i]);
			if (column_type == inlined_table.second.end()) {
				rewrite = false;
				break;
			}
			auto type = DuckLakeTypes::FromString(column_type->second);
			auto native_type = type.HasAlias() ? LogicalType(type.id()) : type;
			// DuckLake 0.3 stored values with the native type of their DuckLake type, other columns are kept
			auto &stored_type = probe->GetTypes()[i];
			string storage_type_name;
			bool convert = false;
			// nested columns are stored as VARCHAR in every version
			if (!DuckLakeTypes::IsNested(type)) {
				DuckLakeColumnInfo column;
				column.type = column_type->second;
				storage_type_name = GetColumnType(column);
				auto storage_type = UnboundType::TryParseAndDefaultBind(storage_type_name);
				convert = stored_type != storage_type && stored_type == native_type;
			}
			auto column_name = SQLQuotedIdentifier::ToString(names[i]);
			column_defs += StringUtil::Format("%s%s %s", column_defs.empty() ? "" : ", ", column_name,
			                                  convert ? storage_type_name : stored_type.ToString());
			select_list.push_back(convert ? DuckLakeUtil::InlinedStorageExpression(*this, column_name, type)
			                              : column_name);
			rewrite = rewrite || convert;
		}
		if (!rewrite) {
			continue;
		}
		auto migrated_name = Identifier(table_name + "_migrated");
		auto migrate_query = InlinedTableDdlSql(migrated_name, column_defs, col_names, false);
		migrate_query += StringUtil::Format("INSERT INTO {METADATA_CATALOG}.%s SELECT %s FROM {METADATA_CATALOG}.%s;",
		                                    migrated_name, StringUtil::Join(select_list, ", "), table_name);
		migrate_query += StringUtil::Format("DROP TABLE {METADATA_CATALOG}.%s;", table_name);
		migrate_query +=
		    StringUtil::Format("ALTER TABLE {METADATA_CATALOG}.%s RENAME TO %s;", migrated_name, table_name);
		auto result = DuckLakeMetadataManager::Execute(migrate_query);
		result->ThrowIfError(
		    StringUtil::Format("Failed to migrate the column types of inlined-data table %s: ", table_name));
	}
}

string PostgresMetadataManager::RowCompanionRenameSql(const string &kind) const {
	// a renamed table keeps the name of its primary key index, a fresh catalog names it after the final table
	auto table = RowVisibilityTableName(kind);
	auto schema = SQLQuotedIdentifier::ToString(transaction.GetCatalog().MetadataSchemaName());
	auto rename_index =
	    StringUtil::Format("ALTER INDEX IF EXISTS %s.%s_pending_pkey RENAME TO %s_pkey", schema, table, table);
	return DuckLakeMetadataManager::RowCompanionRenameSql(kind) +
	       StringUtil::Format("CALL postgres_execute({METADATA_CATALOG_NAME_LITERAL}, %s);\n", SQLString(rename_index));
}

string PostgresMetadataManager::ConfigOptionLockSql() const {
	// every such commit updates the version row, so of two concurrent ones the later fails or waits for the other
	return "UPDATE {METADATA_CATALOG}.ducklake_metadata SET value = value WHERE key = 'version' AND scope IS NULL;\n";
}

string PostgresMetadataManager::BoundedLockWaitSql(const string &statements) const {
	// a drop or a rename behind an open reader of the table gives up, the wait outlasts a vacuum of the system tables
	return "SET LOCAL lock_timeout = 100;\n" + statements + "SET LOCAL lock_timeout TO DEFAULT;\n";
}

unique_ptr<QueryResult> PostgresMetadataManager::Query(string &query) {
	if (StringUtil::Contains(query, "{METADATA_CATALOG}")) {
		// DuckDB repeats a failed lookup and reports the aborted transaction, listing the tables first keeps the cause
		auto &catalog = transaction.GetCatalog();
		auto &context = *transaction.GetConnection().context;
		try {
			context.RunFunctionInTransaction([&]() {
				auto &metadata_catalog = Catalog::GetCatalog(context, catalog.MetadataDatabaseName());
				metadata_catalog.GetSchema(context, catalog.MetadataSchemaName(), OnEntryNotFound::RETURN_NULL);
			});
		} catch (std::exception &ex) {
			return make_uniq<QueryResult>(ErrorData(ex));
		}
	}
	return DuckLakeMetadataManager::Query(query);
}

unique_ptr<QueryResult> PostgresMetadataManager::Execute(DuckLakeSnapshot snapshot, string &query) {
	SubstituteTransactionPlaceholders(snapshot, query);
	auto &ducklake_catalog = transaction.GetCatalog();
	SubstituteCatalogPlaceholders(query, SQLQuotedIdentifier::ToString(ducklake_catalog.MetadataSchemaName()));
	if (query.find('\0') != string::npos) {
		throw InvalidInputException("A DuckLake catalog on PostgreSQL cannot store text that contains a NUL byte, "
		                            "such as a partition value, a name or a commit message");
	}
	auto catalog_literal = SQLString::ToString(ducklake_catalog.MetadataDatabaseName().GetIdentifierName());
	// casts of float bounds to text keep their exact value
	query = "SET LOCAL extra_float_digits = 3;" + query;
	auto result = transaction.ExecuteRaw(
	    StringUtil::Format("CALL postgres_execute(%s, %s, prepare=FALSE)", catalog_literal, SQLString(query)));
	executed_error = result->HasError() ? result->GetErrorObject().RawMessage() : string();
	if (!result->HasError()) {
		// DuckDB does not know that the batch writes, and large tables are read over other connections until it does
		auto &context = *transaction.GetConnection().context;
		context.RunFunctionInTransaction([&]() {
			auto &metadata_catalog = Catalog::GetCatalog(context, ducklake_catalog.MetadataDatabaseName());
			MetaTransaction::Get(context).ModifyDatabase(context, metadata_catalog.GetAttached(),
			                                             DatabaseModificationType::UPDATE_DATA);
		});
	}
	return result;
}

unique_ptr<QueryResult> PostgresMetadataManager::ExecuteWithoutWaiting(DuckLakeSnapshot snapshot, string &query) {
	query = "SET LOCAL lock_timeout = 1;" + query;
	return Execute(snapshot, query);
}

unique_ptr<QueryResult> PostgresMetadataManager::ExecuteDropInTransaction(string &query) {
	// DROP TABLE waits for every open transaction that read the table and the readers queued behind it fail, so it
	// gives up instead and leaves the table to a later cleanup
	auto batch = "CALL postgres_execute({METADATA_CATALOG_NAME_LITERAL}, 'SET LOCAL lock_timeout = 1');\n" + query;
	return ExecuteInTransaction(batch);
}

unique_ptr<QueryResult> PostgresMetadataManager::TryQueryAtHead(string query) {
	// the transaction that asks can hold up the lock request this read would wait behind
	auto result = QueryAtHead("BEGIN TRANSACTION;\nCALL postgres_execute({METADATA_CATALOG_NAME_LITERAL}, "
	                          "'SET LOCAL lock_timeout = 1');");
	if (!result->HasError()) {
		result = QueryAtHead(std::move(query));
	}
	QueryAtHead("ROLLBACK;");
	return result;
}

unique_ptr<QueryResult> PostgresMetadataManager::AttachMetadata(const string &attach_query) {
	auto &context = *transaction.GetConnection().context;
	// postgres_scanner registers the setting when it is loaded and reads it when it attaches the database
	ExtensionHelper::TryAutoLoadExtension(context, "postgres_scanner");
	// Postgres joins the metadata queries with nested loops when it runs them as a whole
	DuckLakeUtil::SetExtensionSetting(context, "pg_enable_remote_pushdown", Value::BOOLEAN(false));
	return DuckLakeMetadataManager::AttachMetadata(attach_query);
}

void PostgresMetadataManager::ClearCache() {
	// clear the cache of the metadata catalog alone, a global clear breaks queries running in other Postgres catalogs
	auto &catalog = transaction.GetCatalog();
	if (catalog.ScopedCacheClear()) {
		auto catalog_literal = SQLString::ToString(catalog.MetadataDatabaseName().GetIdentifierName());
		auto result = transaction.ExecuteRaw(StringUtil::Format(
		    "SELECT * FROM postgres_query(%s, 'SELECT 1', clear_catalog_cache = true);", catalog_literal));
		if (!result->HasError()) {
			return;
		}
		// the error of a postgres_scanner from before the option, which can only clear every catalog
		if (!StringUtil::Contains(result->GetError(), "Invalid named parameter \"clear_catalog_cache\"")) {
			result->ThrowIfError("Failed to clear the PostgreSQL metadata cache: ");
		}
		catalog.SetScopedCacheClear(false);
	}
	auto result = transaction.ExecuteRaw("CALL postgres_clear_cache();");
	result->ThrowIfError("Failed to clear the PostgreSQL metadata cache: ");
}

static string PostgresQuery(const string &remote_query) {
	return StringUtil::Format("SELECT * FROM postgres_query({METADATA_CATALOG_NAME_LITERAL}, %s)",
	                          SQLString(remote_query));
}

bool PostgresMetadataManager::ProbeMetadataColumns() {
	// the scanner lists the tables it cached, so the server is asked for the ones a commit created since
	auto schema = SQLString::ToString(transaction.GetCatalog().MetadataSchemaName().GetIdentifierName());
	auto remote_query = StringUtil::Format(R"(
SELECT c.relname, a.attname
FROM pg_catalog.pg_class c
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid
WHERE n.nspname = %s AND c.relkind IN ('r', 'v', 'm', 'f', 'p') AND a.attnum > 0 AND NOT a.attisdropped
ORDER BY c.relname, a.attnum)",
	                                       schema);
	return ProbeMetadataColumnsFromListing(PostgresQuery(remote_query));
}

DuckLakeCommitOutcome PostgresMetadataManager::ReadCommitOutcome(const DuckLakeSnapshot &commit_snapshot,
                                                                 const vector<string> &created_files) {
	string key = "snapshot_id";
	auto key_value = to_string(commit_snapshot.snapshot_id);
	if (transaction.GetCatalog().SupportsBranching()) {
		key += ", branch_id";
		key_value += ", " + to_string(commit_snapshot.branch_id);
	}
	// a commit that the server still runs holds its key, so the insert waits for its end and is undone before the read
	// the transaction leaves nothing behind, so its own commit does not wait for a standby
	auto wait_for_commit = StringUtil::Format(R"(
SET TRANSACTION ISOLATION LEVEL READ COMMITTED;
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '30s';
SET LOCAL synchronous_commit = off;
SAVEPOINT before_insert;
INSERT INTO {METADATA_CATALOG}.ducklake_snapshot_changes (%s) VALUES (%s) ON CONFLICT (%s) DO NOTHING;
ROLLBACK TO SAVEPOINT before_insert)",
	                                          key, key_value, key);
	string is_created_file = "FALSE";
	if (!created_files.empty()) {
		auto names = StringUtil::Join(created_files, created_files.size(), "), (", [](const string &path) {
			return SQLString::ToString(StringUtil::GetFileName(path));
		});
		// Postgres before version 14 hashes the rows of VALUES, but compares every value of an IN list
		is_created_file = "regexp_replace(path, '^.*[/\\\\]', '') IN (VALUES (" + names + "))";
	}
	// the changes of the newest snapshot of a branch are never deleted, a file that another writer adds has a name map
	auto read_commit = StringUtil::Format(R"(
SELECT EXISTS (SELECT 1 FROM {METADATA_CATALOG}.ducklake_snapshot_changes WHERE snapshot_id >= %llu%s),
       (SELECT bool_or(mapping_id IS NULL)
        FROM (SELECT path, mapping_id FROM {METADATA_CATALOG}.ducklake_data_file
              UNION ALL SELECT path, NULL FROM {METADATA_CATALOG}.ducklake_delete_file) files
        WHERE %s))",
	                                      commit_snapshot.snapshot_id, AttachedSnapshotFilter(), is_created_file);
	auto schema = SQLQuotedIdentifier::ToString(transaction.GetCatalog().MetadataSchemaName());
	SubstituteCatalogPlaceholders(wait_for_commit, schema);
	SubstituteCatalogPlaceholders(read_commit, schema);
	auto batch = StringUtil::Format("CALL postgres_execute({METADATA_CATALOG_NAME_LITERAL}, %s, prepare=FALSE);\n%s;",
	                                SQLString(wait_for_commit), PostgresQuery(read_commit));
	auto result = ExecuteInTransaction(batch);
	if (result->HasError()) {
		return DuckLakeCommitOutcome::PUBLICATION_UNKNOWN;
	}
	while (result->next) {
		result = std::move(result->next);
	}
	for (auto &row : *result) {
		auto has_snapshot = row.GetValue<bool>(0);
		auto has_file = !row.IsNull(1);
		if (!has_snapshot && !has_file) {
			return DuckLakeCommitOutcome::NOT_PUBLISHED;
		}
		if (has_snapshot && has_file && row.GetValue<bool>(1)) {
			return DuckLakeCommitOutcome::PUBLISHED;
		}
	}
	// another commit can have written the snapshot, and another writer can have added the file
	return DuckLakeCommitOutcome::PUBLICATION_UNKNOWN;
}

string PostgresMetadataManager::GetLatestSnapshotQuery(const DuckLakeBranchChain &chain) const {
	// one statement of the server reads the head of the chain from one state at any isolation level
	auto remote_query = DuckLakeMetadataManager::GetLatestSnapshotQuery(chain);
	SubstituteCatalogPlaceholders(remote_query,
	                              SQLQuotedIdentifier::ToString(transaction.GetCatalog().MetadataSchemaName()));
	return PostgresQuery(remote_query);
}

string PostgresMetadataManager::GetSnapshotAndStatsAndChangesQuery(DuckLakeSnapshot snapshot,
                                                                   bool include_exactness) const {
	// one statement reads the latest snapshot and the table stats from the same state at any isolation level
	auto &catalog = transaction.GetCatalog();
	auto remote_query =
	    SnapshotAndStatsAndChangesQuery(include_exactness, catalog.SupportsBranching(),
	                                    catalog.AttachedChain().Predicate(""), catalog.AttachedBranchId());
	SubstituteCatalogPlaceholders(remote_query,
	                              SQLQuotedIdentifier::ToString(transaction.GetCatalog().MetadataSchemaName()));
	SubstituteSnapshotPlaceholders(snapshot, remote_query);
	return PostgresQuery(remote_query);
}

bool PostgresMetadataManager::MaterializeStatsCTEs(DuckLakeSnapshot snapshot, idx_t cte_count) const {
	// from about this many files on Postgres joins the stats of one column in parallel, but only an inlined CTE
	static constexpr idx_t MIN_FILES_FOR_PARALLEL_JOIN = 50000;
	// Postgres misplans inlined stats joins and rescans the stats for every surviving file
	return cte_count > 1 || snapshot.next_file_id < MIN_FILES_FOR_PARALLEL_JOIN;
}

string PostgresMetadataManager::LimitFileList(const string &query, idx_t max_rows) const {
	// a limit on the query itself lets Postgres choose a nested loop that reads the delete files for every data file
	return StringUtil::Format("WITH files AS MATERIALIZED (\n%s\n)\nSELECT * FROM files\nLIMIT %d", query, max_rows);
}

string
PostgresMetadataManager::StoredInlinedRowCountQuery(const vector<DuckLakeInlinedTableInfo> &inlined_tables) const {
	// the scanner fetches every row to count them
	auto remote_query = DuckLakeMetadataManager::StoredInlinedRowCountQuery(inlined_tables);
	SubstituteCatalogPlaceholders(remote_query,
	                              SQLQuotedIdentifier::ToString(transaction.GetCatalog().MetadataSchemaName()));
	return PostgresQuery(remote_query);
}

bool PostgresMetadataManager::SelectPartitionFiles(TableIndex table_id, idx_t partition_id,
                                                   const vector<PartitionKeyFilter> &keys, DuckLakeSnapshot snapshot,
                                                   const string &metadata_table_prefix, PartitionFiles &files) {
	if (MetadataCatalogIsReadCommitted()) {
		// a compaction that commits before the file list is read replaces the files found here
		return false;
	}
	// Postgres cannot estimate how many files a subquery selects and joins them with nested loops, so the few files of
	// a partition are read first and listed by id
	static constexpr idx_t MAX_FILES = 10000;
	auto max_files = MinValue<idx_t>(snapshot.next_file_id / 100, MAX_FILES);
	string path_text;
	string matching_files;
	for (auto &key : keys) {
		path_text += StringUtil::Format("%s(partition_key_index = %d AND %s)", path_text.empty() ? "" : " OR ",
		                                key.partition_key_index, key.path_text);
		auto values = StringUtil::Join(key.partition_values, key.partition_values.size(), ", ", SQLString::ToString);
		matching_files +=
		    StringUtil::Format("%sSELECT data_file_id FROM %s.ducklake_file_partition_value "
		                       "WHERE table_id = %d AND partition_key_index = %d AND partition_value IN (%s)",
		                       matching_files.empty() ? "" : "\nINTERSECT\n", metadata_table_prefix, table_id.index,
		                       key.partition_key_index, values);
	}
	// many files of another partition spec end the lookup early, an index on the partition id can serve the comparisons
	// only a table with imported files has a name mapping
	auto remote_query = StringUtil::Format(R"(
SELECT data_file_id, check_stats FROM (
SELECT data_file_id, TRUE AS check_stats FROM %s.ducklake_data_file
WHERE table_id = %d AND (partition_id < %d OR partition_id > %d OR partition_id IS NULL)
UNION ALL
SELECT data_file_id, TRUE FROM %s.ducklake_file_partition_value
WHERE table_id = %d AND (%s) AND EXISTS (SELECT 1 FROM %s.ducklake_column_mapping WHERE table_id = %d)
UNION ALL
SELECT data_file_id, FALSE FROM (
%s
) matching_files
) partition_files LIMIT %d)",
	                                       metadata_table_prefix, table_id.index, partition_id, partition_id,
	                                       metadata_table_prefix, table_id.index, path_text, metadata_table_prefix,
	                                       table_id.index, matching_files, max_files + 1);
	auto result = Query(PostgresQuery(remote_query));
	result->ThrowIfError("Failed to get the files of a partition from DuckLake: ");
	idx_t row_count = 0;
	set<idx_t> file_ids;
	set<idx_t> unsettled_file_ids;
	for (auto &row : *result) {
		auto file_id = row.GetValue<idx_t>(0);
		file_ids.insert(file_id);
		if (row.GetValue<bool>(1)) {
			unsettled_file_ids.insert(file_id);
		}
		row_count++;
	}
	if (row_count > max_files) {
		return false;
	}
	files.file_ids = file_ids.empty() ? "IN (NULL)" : FileIdList(file_ids);
	files.unsettled_file_ids = FileIdList(unsettled_file_ids);
	return true;
}

string PostgresMetadataManager::GenerateFileListQuery(DuckLakeTableEntry &table, DuckLakeSnapshot snapshot,
                                                      const FilterPushdownInfo *filter_info,
                                                      const vector<DuckLakeFileListOrder> &file_order,
                                                      vector<idx_t> &runtime_filter_stats_columns,
                                                      FileListType file_list_type, const string &) {
	auto schema = SQLQuotedIdentifier::ToString(transaction.GetCatalog().MetadataSchemaName());
	auto remote_query = DuckLakeMetadataManager::GenerateFileListQuery(
	    table, snapshot, filter_info, file_order, runtime_filter_stats_columns, file_list_type, schema);
	// placeholders inside the literal are not replaced later
	SubstituteSnapshotPlaceholders(snapshot, remote_query);
	return PostgresQuery(remote_query);
}

} // namespace duckdb
