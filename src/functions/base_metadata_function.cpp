#include "functions/ducklake_table_functions.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry_retriever.hpp"
#include "duckdb/common/exception/transaction_exception.hpp"
#include "duckdb/common/operator/subtract.hpp"
#include "duckdb/common/types/interval.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/tableref/bound_at_clause.hpp"
#include "duckdb/transaction/meta_transaction.hpp"
#include "common/ducklake_util.hpp"
#include "common/ducklake_version.hpp"
#include "storage/ducklake_catalog.hpp"
#include "storage/ducklake_schema_entry.hpp"
#include "storage/ducklake_table_entry.hpp"
#include "storage/ducklake_transaction.hpp"

namespace duckdb {

//! the maintenance filters only take finite timestamps from the year 1 on
static bool IsFilterTimestamp(const timestamp_t timestamp) {
	return Value::IsFinite(timestamp) && Date::ExtractYear(Timestamp::GetDate(timestamp)) >= 1;
}

string DuckLakeTableFunctionUtil::FormatTimestampOlderThan(const string &option, const string &interval_str) {
	interval_t interval;
	if (!Interval::FromString(interval_str, interval)) {
		throw InvalidInputException("Failed to parse interval: '%s'", interval_str);
	}
	auto current_time = Timestamp::GetCurrentTimestamp();
	auto target_timestamp = SubtractOperator::Operation<timestamp_t, interval_t, timestamp_t>(current_time, interval);
	if (!IsFilterTimestamp(target_timestamp)) {
		throw InvalidInputException("The %s option '%s' reaches back before the year 1", option, interval_str);
	}
	return FormatTimestampISO8601(target_timestamp);
}

bool DuckLakeTableFunctionUtil::TryGetNonNullOption(const TableFunctionBindInput &input, const string &name,
                                                    const string &type_name, Value &result) {
	auto entry = input.named_parameters.find(Identifier(name));
	if (entry == input.named_parameters.end()) {
		return false;
	}
	if (entry->second.IsNull()) {
		throw BinderException("The %s option must be a non-null %s.", name, type_name);
	}
	result = entry->second;
	return true;
}

bool DuckLakeTableFunctionUtil::TryGetTimestampOption(const TableFunctionBindInput &input, const string &name,
                                                      Value &result) {
	if (!TryGetNonNullOption(input, name, "timestamp", result)) {
		return false;
	}
	CheckTimestampOption(name, result);
	return true;
}

void DuckLakeTableFunctionUtil::CheckTimestampOption(const string &name, const Value &value) {
	if (!IsFilterTimestamp(timestamp_t(value.GetValue<timestamp_tz_t>().value))) {
		throw InvalidInputException("The %s option must be a finite timestamp in the year 1 or later, not '%s'", name,
		                            value.ToString());
	}
}

string DuckLakeTableFunctionUtil::GetStringOption(const TableFunctionBindInput &input, const string &name) {
	Value result;
	if (!TryGetNonNullOption(input, name, "string", result)) {
		return string();
	}
	return StringValue::Get(result);
}

bool DuckLakeTableFunctionUtil::GetBooleanOption(const TableFunctionBindInput &input, const string &name,
                                                 bool default_value) {
	Value result;
	return TryGetNonNullOption(input, name, "boolean", result) ? BooleanValue::Get(result) : default_value;
}

string DuckLakeTableFunctionUtil::GetTableName(const Value &input) {
	if (input.IsNull()) {
		throw BinderException("Table cannot be NULL");
	}
	return input.GetValue<string>();
}

void DuckLakeTableFunctionUtil::VerifySnapshotIdentifier(const Value &input) {
	if (input.IsNull()) {
		throw BinderException("Snapshot identifier cannot be NULL");
	}
}

BoundAtClause DuckLakeTableFunctionUtil::AtClauseFromValue(const Value &input) {
	if (input.type().id() == LogicalTypeId::TIMESTAMP_TZ && !input.IsNull()) {
		return BoundAtClause("timestamp", input);
	}
	// rejects a NULL of any type
	return VersionAtClauseFromValue(input);
}

BoundAtClause DuckLakeTableFunctionUtil::VersionAtClauseFromValue(const Value &input) {
	VerifySnapshotIdentifier(input);
	switch (input.type().id()) {
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::VARCHAR:
		return BoundAtClause("version", input);
	default: {
		auto snapshot_id = input.DefaultTryCastAs(LogicalType::BIGINT);
		if (!snapshot_id && input.type().IsIntegral()) {
			// an integer beyond the range of snapshot ids
			throw InvalidInputException("No snapshot found at version %s", input.ToString());
		}
		if (!snapshot_id) {
			throw BinderException("A snapshot is identified by a snapshot id, a tag name or a timestamp, not by a %s",
			                      input.type().ToString());
		}
		return BoundAtClause("version", *snapshot_id);
	}
	}
}

void DuckLakeTableFunctionUtil::VerifyMaintenanceWrite(ClientContext &context, DuckLakeCatalog &catalog) {
	catalog.VerifyWritable();
	VerifyTransactionWritable(context, catalog);
}

void DuckLakeTableFunctionUtil::VerifyTransactionWritable(ClientContext &context, DuckLakeCatalog &catalog) {
	if (MetaTransaction::Get(context).IsReadOnly()) {
		throw TransactionException("Cannot write to database %s - transaction is launched in read-only mode",
		                           catalog.GetName());
	}
}

void DuckLakeTableFunctionUtil::RegisterCatalogWrite(ClientContext &context, TableFunctionBindInput &input,
                                                     DuckLakeCatalog &catalog, DatabaseModificationType modification) {
	catalog.VerifyWritable();
	if (input.binder) {
		input.binder->GetStatementProperties().RegisterDBModify(catalog, context, modification);
	}
}

string DuckLakeTableFunctionUtil::NameFromInput(const Value &input, const char *kind) {
	if (input.IsNull() || StringValue::Get(input).empty()) {
		throw BinderException("%s name cannot be NULL or empty", kind);
	}
	return StringValue::Get(input);
}

void DuckLakeTableFunctionUtil::RefuseSnapshotIdName(const Value &input, const char *kind) {
	// a string that reads as a snapshot id keeps naming that snapshot
	if (DuckLakeUtil::TryParseSnapshotId(input)) {
		throw BinderException("A %s cannot be named like a snapshot id, got \"%s\"", kind, input.ToString());
	}
}

void DuckLakeTableFunctionUtil::SuccessReturnType(vector<LogicalType> &return_types, vector<Identifier> &names) {
	return_types.push_back(LogicalType::BOOLEAN);
	names.push_back("Success");
}

optional_idx DuckLakeTableFunctionUtil::GetSnapshotIdOption(const TableFunctionBindInput &input, const string &name) {
	Value result;
	if (!TryGetNonNullOption(input, name, "integer", result)) {
		return optional_idx();
	}
	return result.DefaultCastAs(LogicalType::UBIGINT).GetValue<idx_t>();
}

unique_ptr<BoundAtClause> DuckLakeTableFunctionUtil::AtClauseFromOptions(const TableFunctionBindInput &input,
                                                                         const string &function_name) {
	Value version;
	Value timestamp;
	bool has_version = TryGetNonNullOption(input, "version", "integer", version);
	bool has_timestamp = TryGetTimestampOption(input, "timestamp", timestamp);
	if (has_version && has_timestamp) {
		throw BinderException("%s: specify either version or timestamp, not both", function_name);
	}
	if (has_version) {
		return make_uniq<BoundAtClause>(AtClauseFromValue(version));
	}
	if (has_timestamp) {
		return make_uniq<BoundAtClause>(AtClauseFromValue(timestamp));
	}
	return nullptr;
}

idx_t DuckLakeTableFunctionUtil::SnapshotFromOptions(ClientContext &context, TableFunctionBindInput &input,
                                                     DuckLakeCatalog &catalog, const string &function_name) {
	auto at_clause = AtClauseFromOptions(input, function_name);
	auto &transaction = DuckLakeTransaction::Get(context, catalog);
	return transaction.GetSnapshot(at_clause.get()).snapshot_id;
}

void DuckLakeTableFunctionUtil::RefuseRemoteCatalog(ClientContext &context, DuckLakeCatalog &catalog,
                                                    const string &feature) {
	if (DuckLakeTransaction::Get(context, catalog).GetMetadataManager().IsRemote()) {
		throw NotImplementedException("DuckLake REST catalogs do not support %s", feature);
	}
}

DuckLakeCatalog &DuckLakeTableFunctionUtil::GetBranchCatalog(ClientContext &context, TableFunctionBindInput &input,
                                                             const string &feature) {
	auto &catalog = DuckLakeBaseMetadataFunction::GetCatalog(context, input);
	RefuseRemoteCatalog(context, catalog, feature);
	if (!catalog.SupportsBranching()) {
		ThrowUnsupportedByVersion(catalog.GetDuckLakeVersion(), feature);
	}
	return catalog;
}

//! The id of the committed branch a name stands for, main in any case is branch 0
static idx_t BranchIdFromName(DuckLakeTransaction &transaction, const vector<DuckLakeBranchInfo> &branches,
                              const string &name) {
	if (StringUtil::CIEquals(name, "main")) {
		return 0;
	}
	auto branch = DuckLakeBranchChain::FindBranch(branches, name);
	if (branch && branch->branch_id == DConstants::INVALID_INDEX) {
		throw InvalidInputException("Branch \"%s\" is %s by this transaction and can be compared after its commit",
		                            name, transaction.ResetsBranch(name) ? "reset" : "created");
	}
	if (transaction.GetMetadataManager().NamesAttachedBranch(name, branches)) {
		// the name of the attach names its row while the row of its id stands
		return transaction.GetCatalog().AttachedBranchId();
	}
	if (!branch) {
		throw InvalidInputException("A branch with the name \"%s\" does not exist", name);
	}
	return branch->branch_id;
}

//! Refuses a branch whose row is gone from the listing or holds no name any more
static void VerifyBranchRow(const vector<DuckLakeBranchInfo> &branches, idx_t branch_id, const string &name) {
	auto branch = DuckLakeBranchChain::FindBranch(branches, branch_id);
	// a reset leaves the row without its name while another branch continues from it, main needs no name
	if (branch && (branch_id == 0 || !branch->name.empty())) {
		return;
	}
	// a rebase or a reset leaves the name under another id, a drop leaves no row of the name
	if (DuckLakeBranchChain::FindBranch(branches, name)) {
		throw InvalidInputException("Branch \"%s\" was reset by another connection: call the function again", name);
	}
	throw InvalidInputException("A branch with the name \"%s\" does not exist", name);
}

DuckLakeBranchSide DuckLakeTableFunctionUtil::BranchSideFromInput(ClientContext &context, DuckLakeCatalog &catalog,
                                                                  const Value &base_branch,
                                                                  const TableFunctionBindInput &input) {
	auto name = NameFromInput(base_branch, "Branch");
	string described;
	Value option;
	if (TryGetNonNullOption(input, "branch", "string", option)) {
		described = NameFromInput(option, "Branch");
	}
	auto &transaction = DuckLakeTransaction::Get(context, catalog);
	// the side ends at the head the transaction reads
	auto head = transaction.GetNewestVisibleSnapshotId();
	auto branches = transaction.GetBranches();
	auto base_id = BranchIdFromName(transaction, branches, name);
	auto described_id =
	    described.empty() ? catalog.AttachedBranchId() : BranchIdFromName(transaction, branches, described);
	// the base can continue from a branch this transaction resets, which the listing leaves out
	auto dropped = transaction.GetDroppedBranches();
	branches.insert(branches.end(), dropped.begin(), dropped.end());
	transaction.VerifyAttachedBranchRowIn(branches);
	bool attached = described_id == catalog.AttachedBranchId();
	auto chain = attached ? catalog.AttachedChain() : DuckLakeBranchChain::Resolve(branches, described_id);
	if (!attached) {
		// the snapshot of the transaction belongs to the attached branch
		auto described_head = transaction.GetMetadataManager().GetHeadSnapshot(chain);
		if (!described_head) {
			// a concurrent drop is named ahead of a chain without a snapshot
			VerifyBranchRow(transaction.GetMetadataManager().LoadBranches(), described_id, described);
			throw InvalidInputException("Branch \"%s\" holds no snapshot", described);
		}
		head = described_head->snapshot_id;
	}
	optional_idx shared;
	if (!DuckLakeBranchChain::SharedSnapshot(chain, DuckLakeBranchChain::Resolve(branches, base_id), shared)) {
		throw InvalidInputException("Branch \"%s\" shares no snapshot with %s", name,
		                            attached ? "the attached branch" : "branch \"" + described + "\"");
	}
	// one branch shares its head
	return DuckLakeBranchSide(std::move(chain), base_id, shared.IsValid() ? shared.GetIndex() : head, head);
}

void DuckLakeTableFunctionUtil::VerifyBranchSide(ClientContext &context, DuckLakeCatalog &catalog,
                                                 const DuckLakeBranchSide &side, const TableFunctionBindInput &input) {
	auto &transaction = DuckLakeTransaction::Get(context, catalog);
	if (side.chain.BranchId() == catalog.AttachedBranchId()) {
		transaction.VerifyAttachedBranchRow();
		return;
	}
	auto branches = transaction.GetMetadataManager().LoadBranches();
	VerifyBranchRow(branches, side.chain.BranchId(), GetStringOption(input, "branch"));
	// a merge of the base ahead of the read of the described head gives its commits to the described branch
	if (side.base_id == catalog.AttachedBranchId()) {
		// the name of the attach stands for its row while that row stands
		transaction.VerifyAttachedBranchRowIn(branches);
		return;
	}
	VerifyBranchRow(branches, side.base_id, NameFromInput(input.inputs[1], "Branch"));
}

DuckLakeCatalog &DuckLakeBaseMetadataFunction::GetCatalog(ClientContext &context, TableFunctionBindInput &input) {
	if (input.binder) {
		// the bind result depends on the transaction so prepared statements are rebound on every execution
		input.binder->SetAlwaysRequireRebind();
	}
	auto &catalog_name = input.inputs[0];
	if (catalog_name.IsNull()) {
		throw BinderException("Catalog cannot be NULL");
	}
	// look up the database to query
	auto db_name = catalog_name.GetValue<string>();
	auto &db_manager = DatabaseManager::Get(context);
	auto db = db_manager.GetDatabase(context, Identifier(db_name));
	if (!db) {
		throw BinderException("Failed to find attached database \"%s\"", db_name);
	}
	auto &catalog = db->GetCatalog();
	if (catalog.GetCatalogType() != "ducklake") {
		throw BinderException("Attached database \"%s\" does not refer to a DuckLake database", db_name);
	}
	auto &ducklake_catalog = catalog.Cast<DuckLakeCatalog>();
	ducklake_catalog.VerifyCheckpointStep(context);
	return ducklake_catalog;
}

DuckLakeTableEntry &DuckLakeBaseMetadataFunction::GetTableEntry(ClientContext &context, DuckLakeCatalog &catalog,
                                                                const string &schema, const EntryLookupInfo &lookup,
                                                                const string &not_a_table_hint) {
	EntryLookupInfo qualified_lookup(lookup, catalog.ResolveEntryName(context, schema, lookup.GetEntryName(),
	                                                                  lookup.GetCatalogType(), lookup.GetAtClause()));
	CatalogEntryRetriever retriever(context);
	auto entry = catalog.LookupEntry(retriever, qualified_lookup, OnEntryNotFound::THROW_EXCEPTION).entry;
	if (entry->type != CatalogType::TABLE_ENTRY) {
		auto error =
		    StringUtil::Format("\"%s\" is a %s, not a table.", lookup.GetEntryName(), CatalogTypeToString(entry->type));
		if (!not_a_table_hint.empty()) {
			error += " " + not_a_table_hint;
		}
		throw CatalogException(error);
	}
	return entry->Cast<DuckLakeTableEntry>();
}

DuckLakeTableEntry &DuckLakeBaseMetadataFunction::GetTableEntry(ClientContext &context, DuckLakeCatalog &catalog,
                                                                const string &schema, const string &table) {
	EntryLookupInfo lookup(CatalogType::TABLE_ENTRY, QualifiedName(Identifier(table)));
	return GetTableEntry(context, catalog, schema, lookup);
}

vector<reference<DuckLakeTableEntry>> DuckLakeBaseMetadataFunction::GetTablesInSchema(ClientContext &context,
                                                                                      SchemaCatalogEntry &schema) {
	vector<reference<DuckLakeTableEntry>> result;
	schema.Scan(context, CatalogType::TABLE_ENTRY, [&](CatalogEntry &entry) {
		if (entry.type == CatalogType::TABLE_ENTRY) {
			result.push_back(entry.Cast<DuckLakeTableEntry>());
		}
	});
	return result;
}

vector<reference<DuckLakeTableEntry>> DuckLakeBaseMetadataFunction::GetTablesInScope(ClientContext &context,
                                                                                     DuckLakeCatalog &catalog,
                                                                                     const string &schema,
                                                                                     const string &table) {
	if (!table.empty()) {
		return {GetTableEntry(context, catalog, schema, table)};
	}
	if (!schema.empty()) {
		return GetTablesInSchema(context, catalog.ResolveSchema(context, schema));
	}
	vector<reference<DuckLakeTableEntry>> result;
	for (auto &schema_entry : catalog.GetSchemas(context)) {
		auto tables = GetTablesInSchema(context, schema_entry.get());
		result.insert(result.end(), tables.begin(), tables.end());
	}
	return result;
}

void DuckLakeBaseMetadataFunction::ScanRows(const vector<vector<Value>> &rows, idx_t &offset, DataChunk &output) {
	idx_t count = 0;
	while (offset < rows.size() && count < STANDARD_VECTOR_SIZE) {
		auto &entry = rows[offset++];
		if (entry.size() != output.ColumnCount()) {
			throw InternalException("Unaligned metadata row in result");
		}
		for (idx_t c = 0; c < entry.size(); c++) {
			output.data[c].Append(entry[c]);
		}
		count++;
	}
	output.SetChildCardinality(count);
}

static void MetadataFunctionExecute(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &data = data_p.bind_data->Cast<MetadataBindData>();
	auto &state = data_p.global_state->Cast<DuckLakeRunOnceState>();
	DuckLakeBaseMetadataFunction::ScanRows(data.rows, state.offset, output);
}

unique_ptr<GlobalTableFunctionState> DuckLakeRunOnceState::Init(ClientContext &context, TableFunctionInitInput &input) {
	return make_uniq<DuckLakeRunOnceState>();
}

static DuckLakeTableEntry &GetWritableTable(ClientContext &context, TableFunctionBindInput &input,
                                            DuckLakeCatalog &catalog, DatabaseModificationType modification) {
	DuckLakeTableFunctionUtil::RegisterCatalogWrite(context, input, catalog, modification);
	if (input.inputs[1].IsNull()) {
		throw InvalidInputException("Table name cannot be NULL");
	}
	auto schema_name = DuckLakeTableFunctionUtil::GetStringOption(input, "schema");
	return DuckLakeBaseMetadataFunction::GetTableEntry(context, catalog, schema_name,
	                                                   StringValue::Get(input.inputs[1]));
}

DuckLakeDataFilesBindData::DuckLakeDataFilesBindData(ClientContext &context, TableFunctionBindInput &input,
                                                     DatabaseModificationType modification)
    : catalog(DuckLakeBaseMetadataFunction::GetCatalog(context, input)),
      table(GetWritableTable(context, input, catalog, modification)) {
}

void DuckLakeDataFilesBindData::BindPaths(const Value &input) {
	if (input.IsNull()) {
		throw InvalidInputException("File list cannot be NULL");
	}
	if (input.type() == LogicalType::VARCHAR) {
		paths.push_back(StringValue::Get(input));
	} else if (input.type() == LogicalType::LIST(LogicalType::VARCHAR)) {
		for (auto &path : ListValue::GetChildren(input)) {
			if (path.IsNull()) {
				throw InvalidInputException("File list cannot contain NULL");
			}
			paths.push_back(StringValue::Get(path));
		}
	} else {
		throw InvalidInputException("File list must be a string or a list of strings");
	}
}

TableFunctionSet DuckLakeDataFilesBindData::GetFunctions(const char *name, table_function_t function,
                                                         table_function_bind_t bind,
                                                         const std::function<void(TypedKwargs &)> &add_options) {
	TableFunctionSet set(name);
	vector<LogicalType> path_types {LogicalType::VARCHAR, LogicalType::LIST(LogicalType::VARCHAR)};
	for (auto &type : path_types) {
		TableFunction overload(name,
		                       FunctionSignature()
		                           .AddPositionalOnly("catalog", LogicalType::VARCHAR)
		                           .AddPositionalOnly("table_name", LogicalType::VARCHAR)
		                           .AddPositionalOnly(type.id() == LogicalTypeId::LIST ? "paths" : "path", type),
		                       function, bind);
		overload.GetSignature().WithTypedKwargs("options", add_options);
		set.AddFunction(overload);
	}
	return set;
}

DuckLakeBaseMetadataFunction::DuckLakeBaseMetadataFunction(Identifier name_p, table_function_bind_t bind)
    : TableFunction(std::move(name_p), FunctionSignature().AddPositionalOnly("catalog", LogicalType::VARCHAR),
                    MetadataFunctionExecute, bind, DuckLakeRunOnceState::Init) {
}

} // namespace duckdb
