#include "functions/ducklake_table_functions.hpp"
#include "duckdb/planner/tableref/bound_at_clause.hpp"
#include "storage/ducklake_catalog.hpp"
#include "storage/ducklake_transaction.hpp"

namespace duckdb {

struct DuckLakeBranchData : public TableFunctionData {
	DuckLakeBranchData(DuckLakeCatalog &catalog, string name) : catalog(catalog), name(std::move(name)) {
	}

	DuckLakeCatalog &catalog;
	string name;
	//! The snapshot the new branch of ducklake_create_branch continues from
	idx_t parent_branch_snapshot = DConstants::INVALID_INDEX;
	//! The branch whose chain holds the snapshot the new branch continues from, empty for main
	string from_branch;
	//! The version or the timestamp of that snapshot, or of the snapshot ducklake_reset_branch goes back to
	unique_ptr<BoundAtClause> at_clause;
	//! The head that ducklake_reset_branch expects the branch to be at
	optional_idx expected_snapshot_id;
};

//! The gate of a creation and a drop of a branch, a REST catalog passes because its commit carries both
static DuckLakeCatalog &GetBranchChangeCatalog(ClientContext &context, TableFunctionBindInput &input) {
	auto &catalog = DuckLakeBaseMetadataFunction::GetCatalog(context, input);
	if (DuckLakeTransaction::Get(context, catalog).GetMetadataManager().IsRemote()) {
		if (input.named_parameters.find("from_branch") != input.named_parameters.end()) {
			// the creation in its commit carries a snapshot id and no branch to continue from
			throw NotImplementedException("DuckLake REST catalogs do not support the from_branch option");
		}
		// the server checks the version of the DuckLake
		return catalog;
	}
	return DuckLakeTableFunctionUtil::GetBranchCatalog(context, input);
}

void DuckLakeTableFunctionUtil::RefuseBranchAttach(const DuckLakeCatalog &catalog, const string &action,
                                                   const string &hint) {
	if (catalog.OnBranch()) {
		catalog.ThrowUnsupportedOnBranch(action, hint);
	}
}

DuckLakeCatalog &DuckLakeTableFunctionUtil::GetBranchCatalog(ClientContext &context, TableFunctionBindInput &input,
                                                             DatabaseModificationType modification,
                                                             const string &feature) {
	auto &catalog = GetBranchCatalog(context, input, feature);
	RegisterCatalogWrite(context, input, catalog, modification);
	return catalog;
}

//! The branch an option names, empty for main and for a call without the option
static string BranchFromOption(const TableFunctionBindInput &input, const string &option) {
	Value value;
	if (!DuckLakeTableFunctionUtil::TryGetNonNullOption(input, option, "string", value)) {
		return string();
	}
	auto &name = StringValue::Get(value);
	if (name.empty()) {
		throw BinderException("The %s option cannot be empty", option);
	}
	return StringUtil::CIEquals(name, "main") ? string() : name;
}

static unique_ptr<FunctionData> CreateBranchBind(ClientContext &context, TableFunctionBindInput &input,
                                                 vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto &catalog = GetBranchChangeCatalog(context, input);
	DuckLakeTableFunctionUtil::RegisterCatalogWrite(context, input, catalog,
	                                                DatabaseModificationType::CREATE_CATALOG_ENTRY);
	DuckLakeTableFunctionUtil::RefuseBranchAttach(catalog);
	auto result =
	    make_uniq<DuckLakeBranchData>(catalog, DuckLakeTableFunctionUtil::NameFromInput(input.inputs[1], "Branch"));
	DuckLakeTableFunctionUtil::RefuseSnapshotIdName(input.inputs[1], "branch");
	DuckLakeTableFunctionUtil::SuccessReturnType(return_types, names);
	result->from_branch = BranchFromOption(input, "from_branch");
	if (result->from_branch.empty()) {
		result->parent_branch_snapshot =
		    DuckLakeTableFunctionUtil::SnapshotFromOptions(context, input, catalog, "ducklake_create_branch");
	} else {
		// the snapshot is resolved in the chain of the branch when the call runs
		result->at_clause = DuckLakeTableFunctionUtil::AtClauseFromOptions(input, "ducklake_create_branch");
	}
	return std::move(result);
}

static void CreateBranchExecute(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &data = data_p.bind_data->Cast<DuckLakeBranchData>();
	auto &transaction = DuckLakeTransaction::Get(context, data.catalog);
	if (data.from_branch.empty()) {
		transaction.CreateBranch(data.name, data.parent_branch_snapshot);
	} else {
		transaction.CreateBranch(data.name, data.from_branch, data.at_clause.get());
	}
}

static unique_ptr<FunctionData> DropBranchBind(ClientContext &context, TableFunctionBindInput &input,
                                               vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto &catalog = GetBranchChangeCatalog(context, input);
	DuckLakeTableFunctionUtil::RegisterCatalogWrite(context, input, catalog,
	                                                DatabaseModificationType::DROP_CATALOG_ENTRY);
	DuckLakeTableFunctionUtil::RefuseBranchAttach(catalog);
	auto result =
	    make_uniq<DuckLakeBranchData>(catalog, DuckLakeTableFunctionUtil::NameFromInput(input.inputs[1], "Branch"));
	DuckLakeTableFunctionUtil::SuccessReturnType(return_types, names);
	// the commit conflicts with branch changes after the snapshot the drop was validated against
	DuckLakeTransaction::Get(context, catalog).GetSnapshot();
	return std::move(result);
}

static void DropBranchExecute(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &data = data_p.bind_data->Cast<DuckLakeBranchData>();
	auto &transaction = DuckLakeTransaction::Get(context, data.catalog);
	transaction.DropBranch(data.name);
}

static unique_ptr<FunctionData> ResetBranchBind(ClientContext &context, TableFunctionBindInput &input,
                                                vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto &catalog = DuckLakeTableFunctionUtil::GetBranchCatalog(
	    context, input, DatabaseModificationType::DROP_CATALOG_ENTRY | DatabaseModificationType::CREATE_CATALOG_ENTRY);
	DuckLakeTableFunctionUtil::RefuseBranchAttach(catalog, "resetting branches", "reset a branch on an attach of main");
	auto result =
	    make_uniq<DuckLakeBranchData>(catalog, DuckLakeTableFunctionUtil::NameFromInput(input.inputs[1], "Branch"));
	DuckLakeTableFunctionUtil::SuccessReturnType(return_types, names);
	result->at_clause = DuckLakeTableFunctionUtil::AtClauseFromOptions(input, "ducklake_reset_branch");
	if (!result->at_clause) {
		throw BinderException("ducklake_reset_branch: specify version or timestamp");
	}
	result->expected_snapshot_id = DuckLakeTableFunctionUtil::GetSnapshotIdOption(input, "expected_snapshot");
	// the commit conflicts with branch changes after the snapshot the reset was validated against
	DuckLakeTransaction::Get(context, catalog).GetSnapshot();
	return std::move(result);
}

static void ResetBranchExecute(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &data = data_p.bind_data->Cast<DuckLakeBranchData>();
	auto &transaction = DuckLakeTransaction::Get(context, data.catalog);
	transaction.ResetBranch(data.name, *data.at_clause, data.expected_snapshot_id);
}

struct DuckLakeMergeBranchData : public TableFunctionData {
	DuckLakeMergeBranchData(DuckLakeCatalog &catalog, string name) : catalog(catalog), name(std::move(name)) {
	}

	DuckLakeCatalog &catalog;
	string name;
	//! The branch the call merges into, empty for main
	string into_branch;
	bool dry_run = false;
	//! The answers of the resolve_tables option by table
	map<TableIndex, DuckLakeMergeAnswer> answers;
	//! Whether the transaction held another change when the statement was bound
	bool changes_made = false;
	//! Whether the function rebases the branch, it merges the branch otherwise
	bool rebase = false;
	//! Whether the name of a merged branch goes to a new branch where the merge lands
	bool keep_branch = false;
};

//! The answers a call of a merge gives by table id, each table once
static map<TableIndex, DuckLakeMergeAnswer> BindMergeAnswers(const TableFunctionBindInput &input) {
	map<TableIndex, DuckLakeMergeAnswer> answers;
	Value option;
	if (!DuckLakeTableFunctionUtil::TryGetNonNullOption(input, "resolve_tables", "map", option)) {
		return answers;
	}
	for (auto &entry : MapValue::GetChildren(option)) {
		auto &key_value = StructValue::GetChildren(entry);
		auto &table_id = key_value[0];
		auto &answer = key_value[1];
		bool taken = false;
		if (!table_id.IsNull() && !answer.IsNull() && table_id.GetValue<int64_t>() >= 0) {
			TableIndex table(NumericCast<idx_t>(table_id.GetValue<int64_t>()));
			auto &word = StringValue::Get(answer);
			if (StringUtil::CIEquals(word, "main")) {
				taken = answers.emplace(table, DuckLakeMergeAnswer::MAIN).second;
			} else if (StringUtil::CIEquals(word, "both")) {
				taken = answers.emplace(table, DuckLakeMergeAnswer::BOTH).second;
			}
		}
		if (!taken) {
			throw BinderException("The resolve_tables option must map table ids to 'main' or 'both', each table once");
		}
	}
	return answers;
}

//! The signature a merge and a rebase share, a merge takes the answers of its call beside it
static FunctionSignature ReplayBranchSignature(bool rebase) {
	auto signature = FunctionSignature()
	                     .AddPositionalOnly("catalog", LogicalType::VARCHAR)
	                     .AddPositionalOnly("branch_name", LogicalType::VARCHAR);
	signature.WithTypedKwargs("options", [rebase](TypedKwargs &options) {
		options.Add("dry_run", LogicalType::BOOLEAN);
		if (!rebase) {
			options.Add("resolve_tables", LogicalType::MAP(LogicalType::BIGINT, LogicalType::VARCHAR));
		}
	});
	return signature;
}

//! What a merge, a rebase and the list of the conflicts of a merge bind alike: an attach of main and the branch
static unique_ptr<DuckLakeMergeBranchData> BindMergedBranch(ClientContext &context, TableFunctionBindInput &input,
                                                            bool rebase = false) {
	auto &catalog = DuckLakeTableFunctionUtil::GetBranchCatalog(context, input);
	if (catalog.OnBranch()) {
		catalog.ThrowUnsupportedOnBranch(rebase ? "rebasing branches" : "merging branches",
		                                 rebase ? "rebase branches on an attach of main"
		                                        : "merge branches on an attach of main");
	}
	auto result = make_uniq<DuckLakeMergeBranchData>(
	    catalog, DuckLakeTableFunctionUtil::NameFromInput(input.inputs[1], "Branch"));
	result->rebase = rebase;
	return result;
}

//! The bind a merge and a rebase share, the flag says which of the two the function does
static unique_ptr<FunctionData> ReplayBranchBind(ClientContext &context, TableFunctionBindInput &input,
                                                 vector<LogicalType> &return_types, vector<Identifier> &names,
                                                 bool rebase) {
	// the words of the answers are checked before the lake is looked at, a rebase takes none
	map<TableIndex, DuckLakeMergeAnswer> answers;
	if (!rebase) {
		answers = BindMergeAnswers(input);
	}
	auto result = BindMergedBranch(context, input, rebase);
	auto &catalog = result->catalog;
	result->dry_run = DuckLakeTableFunctionUtil::GetBooleanOption(input, "dry_run", false);
	result->answers = std::move(answers);
	if (!result->dry_run) {
		// a dry run only reads its plan
		DuckLakeTableFunctionUtil::RegisterCatalogWrite(context, input, catalog,
		                                                DatabaseModificationType::DROP_CATALOG_ENTRY);
	}
	names.emplace_back("source_snapshot");
	return_types.emplace_back(LogicalType::BIGINT);
	names.emplace_back("snapshot");
	return_types.emplace_back(LogicalType::BIGINT);
	names.emplace_back("changes");
	return_types.emplace_back(LogicalType::MAP(LogicalType::VARCHAR, LogicalType::LIST(LogicalType::VARCHAR)));
	names.emplace_back("conflict");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("rewritten_files");
	return_types.emplace_back(LogicalType::BIGINT);
	if (!rebase) {
		names.emplace_back("resolved");
		return_types.emplace_back(LogicalType::MAP(LogicalType::VARCHAR, LogicalType::LIST(LogicalType::VARCHAR)));
	}
	auto &transaction = DuckLakeTransaction::Get(context, catalog);
	// the commit conflicts with branch changes after the snapshot the call was validated against
	transaction.GetSnapshot();
	// no other function of the statement runs yet, while the call executes they write what this reads
	result->changes_made = transaction.ChangesMadeBesidesMerges();
	return std::move(result);
}

static unique_ptr<FunctionData> MergeBranchBind(ClientContext &context, TableFunctionBindInput &input,
                                                vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto result = ReplayBranchBind(context, input, return_types, names, false);
	result->Cast<DuckLakeMergeBranchData>().into_branch = BranchFromOption(input, "into_branch");
	result->Cast<DuckLakeMergeBranchData>().keep_branch =
	    DuckLakeTableFunctionUtil::GetBooleanOption(input, "keep_branch", false);
	return result;
}

static unique_ptr<FunctionData> RebaseBranchBind(ClientContext &context, TableFunctionBindInput &input,
                                                 vector<LogicalType> &return_types, vector<Identifier> &names) {
	return ReplayBranchBind(context, input, return_types, names, true);
}

static void MergeBranchExecute(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &data = data_p.bind_data->Cast<DuckLakeMergeBranchData>();
	auto &state = data_p.global_state->Cast<DuckLakeRunOnceState>();
	if (!state.executed) {
		state.executed = true;
		auto &transaction = DuckLakeTransaction::Get(context, data.catalog);
		auto snapshots = data.rebase ? transaction.RebaseBranch(data.name, data.dry_run, data.changes_made)
		                             : transaction.MergeBranch(data.name, data.into_branch, data.dry_run,
		                                                       data.changes_made, data.answers);
		if (data.keep_branch && !data.dry_run) {
			transaction.KeepMergedBranch();
		}
		for (auto &snapshot : snapshots) {
			vector<Value> row;
			row.push_back(Value::BIGINT(NumericCast<int64_t>(snapshot.source_snapshot)));
			row.push_back(Value::BIGINT(NumericCast<int64_t>(snapshot.snapshot)));
			row.push_back(DuckLakeSnapshotsFunction::ChangesMadeToValue(snapshot.changes_made));
			row.push_back(snapshot.conflict.empty() ? Value(LogicalType::VARCHAR) : Value(snapshot.conflict));
			row.push_back(Value::BIGINT(NumericCast<int64_t>(snapshot.rewritten_files)));
			if (!data.rebase) {
				row.push_back(
				    DuckLakeSnapshotsFunction::ResolvedTablesToValue(snapshot.resolved_main, snapshot.resolved_both));
			}
			state.rows.push_back(std::move(row));
		}
	}
	DuckLakeBaseMetadataFunction::ScanRows(state.rows, state.offset, output);
}

static unique_ptr<FunctionData> MergeConflictsBind(ClientContext &context, TableFunctionBindInput &input,
                                                   vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto result = BindMergedBranch(context, input);
	result->into_branch = BranchFromOption(input, "into_branch");
	auto add_column = [&](const char *name, const LogicalType &type) {
		names.emplace_back(name);
		return_types.push_back(type);
	};
	add_column("unit", LogicalType::VARCHAR);
	add_column("table_id", LogicalType::BIGINT);
	add_column("schema_name", LogicalType::VARCHAR);
	add_column("table_name", LogicalType::VARCHAR);
	add_column("data_file_id", LogicalType::BIGINT);
	add_column("rule", LogicalType::VARCHAR);
	add_column("branch_change", LogicalType::VARCHAR);
	add_column("main_change", LogicalType::VARCHAR);
	add_column("first_source_snapshot", LogicalType::BIGINT);
	add_column("main_snapshot", LogicalType::BIGINT);
	add_column("snapshots", LogicalType::BIGINT);
	add_column("answers", LogicalType::LIST(LogicalType::VARCHAR));
	add_column("tables_in_same_snapshots", LogicalType::LIST(LogicalType::BIGINT));
	add_column("left_out_snapshots", LogicalType::BIGINT);
	add_column("left_out_data_files", LogicalType::BIGINT);
	add_column("left_out_delete_files", LogicalType::BIGINT);
	// the conflicts are those of a merge at the snapshot the transaction reads
	DuckLakeTransaction::Get(context, result->catalog).GetSnapshot();
	return std::move(result);
}

static const char *MergeConflictUnitName(DuckLakeMergeConflictUnit unit) {
	switch (unit) {
	case DuckLakeMergeConflictUnit::TABLE:
		return "table";
	case DuckLakeMergeConflictUnit::DATA_FILE:
		return "data file";
	default:
		return "other";
	}
}

//! The table as main names it at the snapshot of the transaction, or named it last before the commit that dropped it
static optional_ptr<CatalogEntry> FindConflictTable(DuckLakeTransaction &transaction, const DuckLakeBranchMerge &merge,
                                                    TableIndex table_id) {
	if (!table_id.IsValid()) {
		return nullptr;
	}
	auto &catalog = transaction.GetCatalog();
	auto entry = catalog.GetEntryById(transaction, transaction.GetSnapshot(), table_id);
	auto dropped = merge.dropped_tables.find(table_id);
	if (entry || dropped == merge.dropped_tables.end()) {
		return entry;
	}
	BoundAtClause before_drop("version", Value::BIGINT(NumericCast<int64_t>(dropped->second - 1)));
	DuckLakeSnapshot named_last;
	try {
		named_last = transaction.GetSnapshot(&before_drop);
	} catch (InvalidInputException &) {
		// main expired the snapshot before the drop
		return nullptr;
	}
	return catalog.GetEntryById(transaction, named_last, table_id);
}

template <class T>
static Value BigintOrNull(T index) {
	return index.IsValid() ? Value::BIGINT(NumericCast<int64_t>(index.index)) : Value(LogicalType::BIGINT);
}

static Value VarcharOrNull(const string &text) {
	return text.empty() ? Value(LogicalType::VARCHAR) : Value(text);
}

static void MergeConflictsExecute(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &data = data_p.bind_data->Cast<DuckLakeMergeBranchData>();
	auto &state = data_p.global_state->Cast<DuckLakeRunOnceState>();
	if (!state.executed) {
		state.executed = true;
		auto &transaction = DuckLakeTransaction::Get(context, data.catalog);
		auto merge = transaction.MergeConflicts(data.name, data.into_branch);
		// the rows of a table share one lookup of its names
		map<TableIndex, optional_ptr<CatalogEntry>> tables;
		for (auto &conflict : merge.conflicts) {
			auto named = tables.find(conflict.table_id);
			if (named == tables.end()) {
				auto found = FindConflictTable(transaction, merge, conflict.table_id);
				named = tables.emplace(conflict.table_id, found).first;
			}
			auto table = named->second;
			vector<Value> row;
			row.emplace_back(MergeConflictUnitName(conflict.unit));
			row.push_back(BigintOrNull(conflict.table_id));
			row.push_back(table ? Value(table->ParentSchema().GetSchemaName()) : Value(LogicalType::VARCHAR));
			row.push_back(table ? Value(table->name) : Value(LogicalType::VARCHAR));
			row.push_back(BigintOrNull(conflict.data_file_id));
			row.emplace_back(conflict.rule);
			row.push_back(VarcharOrNull(conflict.branch_change));
			row.push_back(VarcharOrNull(conflict.main_change));
			row.push_back(Value::BIGINT(NumericCast<int64_t>(conflict.first_source_snapshot)));
			row.push_back(Value::BIGINT(NumericCast<int64_t>(conflict.main_snapshot)));
			D_ASSERT(conflict.snapshots == conflict.source_snapshots.size());
			row.push_back(Value::BIGINT(NumericCast<int64_t>(conflict.snapshots)));
			vector<Value> answers;
			for (auto &answer : conflict.answers) {
				answers.emplace_back(answer);
			}
			row.push_back(Value::LIST(LogicalType::VARCHAR, std::move(answers)));
			if (conflict.unit == DuckLakeMergeConflictUnit::OTHER) {
				// no table is left out by a conflict without one
				row.emplace_back(LogicalType::LIST(LogicalType::BIGINT));
				row.insert(row.end(), 3, Value(LogicalType::BIGINT));
			} else {
				vector<Value> tables;
				for (auto &table_id : conflict.tables_in_same_snapshots) {
					tables.push_back(Value::BIGINT(NumericCast<int64_t>(table_id.index)));
				}
				row.push_back(Value::LIST(LogicalType::BIGINT, std::move(tables)));
				row.push_back(Value::BIGINT(NumericCast<int64_t>(conflict.left_out_snapshots)));
				row.push_back(Value::BIGINT(NumericCast<int64_t>(conflict.left_out_data_files)));
				row.push_back(Value::BIGINT(NumericCast<int64_t>(conflict.left_out_delete_files)));
			}
			state.rows.push_back(std::move(row));
		}
	}
	DuckLakeBaseMetadataFunction::ScanRows(state.rows, state.offset, output);
}

static unique_ptr<FunctionData> BranchesBind(ClientContext &context, TableFunctionBindInput &input,
                                             vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto &catalog = DuckLakeBaseMetadataFunction::GetCatalog(context, input);
	auto result = make_uniq<MetadataBindData>();
	names.emplace_back("branch_id");
	return_types.emplace_back(LogicalType::BIGINT);
	names.emplace_back("branch_name");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("parent_id");
	return_types.emplace_back(LogicalType::BIGINT);
	names.emplace_back("parent_branch_snapshot");
	return_types.emplace_back(LogicalType::BIGINT);
	// a parent column lists as its row stores it, a row written by hand can hold a value below zero
	auto bigint_or_null = [](optional_idx value) {
		return value.IsValid() ? Value::BIGINT(static_cast<int64_t>(value.GetIndex())) : Value(LogicalType::BIGINT);
	};
	auto &transaction = DuckLakeTransaction::Get(context, catalog);
	for (auto &branch : transaction.GetBranches()) {
		vector<Value> row;
		if (branch.branch_id == DConstants::INVALID_INDEX) {
			// a branch this transaction creates has no id until its commit
			row.emplace_back(LogicalType::BIGINT);
		} else {
			row.push_back(Value::BIGINT(NumericCast<int64_t>(branch.branch_id)));
		}
		row.emplace_back(branch.name);
		row.push_back(bigint_or_null(branch.parent_id));
		row.push_back(bigint_or_null(branch.parent_branch_snapshot));
		result->rows.push_back(std::move(row));
	}
	return std::move(result);
}

static unique_ptr<FunctionData> SharedSnapshotBind(ClientContext &context, TableFunctionBindInput &input,
                                                   vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto &catalog = DuckLakeTableFunctionUtil::GetBranchCatalog(context, input);
	auto side = DuckLakeTableFunctionUtil::BranchSideFromInput(context, catalog, input.inputs[1], input);
	if (side.chain.BranchId() != catalog.AttachedBranchId()) {
		// the head of a branch that is not attached is read behind the listing
		DuckLakeTableFunctionUtil::VerifyBranchSide(context, catalog, side, input);
	}
	auto result = make_uniq<MetadataBindData>();
	names.emplace_back("branch_id");
	return_types.emplace_back(LogicalType::BIGINT);
	names.emplace_back("snapshot_id");
	return_types.emplace_back(LogicalType::BIGINT);
	vector<Value> row;
	row.push_back(Value::BIGINT(NumericCast<int64_t>(side.chain.OwnerOf(side.after_snapshot))));
	// the snapshot lists as the branch rows name it, a row written by hand can name one below zero
	row.push_back(Value::BIGINT(static_cast<int64_t>(side.after_snapshot)));
	result->rows.push_back(std::move(row));
	return std::move(result);
}

static unique_ptr<FunctionData> CurrentBranchBind(ClientContext &context, TableFunctionBindInput &input,
                                                  vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto &catalog = DuckLakeBaseMetadataFunction::GetCatalog(context, input);
	auto result = make_uniq<MetadataBindData>();
	names.emplace_back("branch_id");
	return_types.emplace_back(LogicalType::BIGINT);
	names.emplace_back("branch_name");
	return_types.emplace_back(LogicalType::VARCHAR);
	vector<Value> row;
	if (catalog.SupportsBranching()) {
		row.push_back(Value::BIGINT(NumericCast<int64_t>(catalog.AttachedBranchId())));
		// the name is the one the attach was given, main in any spelling is main
		row.emplace_back(catalog.OnBranch() ? catalog.AttachedBranchName() : string("main"));
	} else {
		// a catalog before 2.0 has no branch, main included
		row.emplace_back(LogicalType::BIGINT);
		row.emplace_back(LogicalType::VARCHAR);
	}
	result->rows.push_back(std::move(row));
	return std::move(result);
}

DuckLakeCreateBranchFunction::DuckLakeCreateBranchFunction()
    : TableFunction("ducklake_create_branch",
                    FunctionSignature()
                        .AddPositionalOnly("catalog", LogicalType::VARCHAR)
                        .AddPositionalOnly("branch_name", LogicalType::VARCHAR),
                    CreateBranchExecute, CreateBranchBind) {
	GetSignature().WithTypedKwargs("options", [&](TypedKwargs &options) {
		options.Add("version", LogicalType::BIGINT)
		    .Add("timestamp", LogicalType::TIMESTAMP_TZ)
		    .Add("from_branch", LogicalType::VARCHAR);
	});
}

DuckLakeDropBranchFunction::DuckLakeDropBranchFunction()
    : TableFunction("ducklake_drop_branch",
                    FunctionSignature()
                        .AddPositionalOnly("catalog", LogicalType::VARCHAR)
                        .AddPositionalOnly("branch_name", LogicalType::VARCHAR),
                    DropBranchExecute, DropBranchBind) {
}

DuckLakeResetBranchFunction::DuckLakeResetBranchFunction()
    : TableFunction("ducklake_reset_branch",
                    FunctionSignature()
                        .AddPositionalOnly("catalog", LogicalType::VARCHAR)
                        .AddPositionalOnly("branch_name", LogicalType::VARCHAR),
                    ResetBranchExecute, ResetBranchBind) {
	GetSignature().WithTypedKwargs("options", [&](TypedKwargs &options) {
		options.Add("version", LogicalType::BIGINT)
		    .Add("timestamp", LogicalType::TIMESTAMP_TZ)
		    .Add("expected_snapshot", LogicalType::BIGINT);
	});
}

DuckLakeMergeBranchFunction::DuckLakeMergeBranchFunction()
    : TableFunction("ducklake_merge_branch", ReplayBranchSignature(false), MergeBranchExecute, MergeBranchBind,
                    DuckLakeRunOnceState::Init) {
	GetSignature().ExtendTypedKwargs([](TypedKwargs &options) {
		options.Add("into_branch", LogicalType::VARCHAR);
		options.Add("keep_branch", LogicalType::BOOLEAN);
	});
}

DuckLakeMergeConflictsFunction::DuckLakeMergeConflictsFunction()
    : TableFunction("ducklake_merge_conflicts",
                    FunctionSignature()
                        .AddPositionalOnly("catalog", LogicalType::VARCHAR)
                        .AddPositionalOnly("branch_name", LogicalType::VARCHAR),
                    MergeConflictsExecute, MergeConflictsBind, DuckLakeRunOnceState::Init) {
	GetSignature().WithTypedKwargs("options",
	                               [](TypedKwargs &options) { options.Add("into_branch", LogicalType::VARCHAR); });
}

DuckLakeRebaseBranchFunction::DuckLakeRebaseBranchFunction()
    : TableFunction("ducklake_rebase_branch", ReplayBranchSignature(true), MergeBranchExecute, RebaseBranchBind,
                    DuckLakeRunOnceState::Init) {
}

DuckLakeBranchesFunction::DuckLakeBranchesFunction() : DuckLakeBaseMetadataFunction("ducklake_branches", BranchesBind) {
}

DuckLakeSharedSnapshotFunction::DuckLakeSharedSnapshotFunction()
    : DuckLakeBaseMetadataFunction("ducklake_shared_snapshot", SharedSnapshotBind) {
	GetSignature().AddPositionalOnly("base_branch", LogicalType::VARCHAR);
	GetSignature().WithTypedKwargs("options",
	                               [&](TypedKwargs &options) { options.Add("branch", LogicalType::VARCHAR); });
}

DuckLakeCurrentBranchFunction::DuckLakeCurrentBranchFunction()
    : DuckLakeBaseMetadataFunction("ducklake_current_branch", CurrentBranchBind) {
}

} // namespace duckdb
