//===----------------------------------------------------------------------===//
//                         DuckDB
//
// common/ducklake_util.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/parser/parsed_expression.hpp"

#include "common/index.hpp"
#include "duckdb/common/common.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/map.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/common/types/value.hpp"

namespace duckdb {
class ClientContext;
class Context;
class ColumnDataCollection;
class DataChunk;
class ColumnList;
class DuckLakeCatalog;
class DuckLakeMetadataManager;
class DuckLakeTransaction;
class FileSystem;
class Expression;
class LogicalType;

struct ParsedCatalogEntry {
	vector<Identifier> schema_path;
	Identifier name;

	string SchemaKey() const;
};

class DuckLakeUtil {
public:
	//! File systems allow at most 255 bytes in a file name
	static constexpr idx_t MAX_FILE_NAME_LENGTH = 255;

	//! Whether a cast to or from the type reads an instant in the time zone of the session, also in a nested type
	static bool DependsOnTimeZone(const LogicalType &type);
	//! The value of a literal or of a cast over one, a cast of a time zone type needs the context
	static bool TryGetLiteralValue(const ParsedExpression &expr, Value &result,
	                               optional_ptr<ClientContext> context = nullptr);
	//! Casts stored text to a type when the value prints as the same text
	static bool TryReadTextAs(const Value &text, const LogicalType &type, Value &result);
	//! The snapshot id a VERSION string reads as, such a string is never the name of a snapshot tag or a branch
	static optional<Value> TryParseSnapshotId(const Value &version);
	//! The expression of a literal default stored as text, for a column of the given type
	static unique_ptr<ParsedExpression> LiteralDefaultExpression(const Value &text, const LogicalType &type);
	//! Extracts a macro parameter default that can be stored as a literal of its DuckLake type
	static bool TryGetMacroDefaultLiteral(const ParsedExpression &expr, Value &result);
	static string ParseQuotedValue(const string &input, idx_t &pos);
	static string ToQuotedList(const vector<Identifier> &input, char list_separator = ',');
	static vector<string> ParseQuotedList(const string &input, char list_separator = ',');
	static string StatsToString(const string &text);
	//! Strips the quotes of a SQL string literal, returns the input if it is not one
	static string UnquoteSQLString(const string &str);
	static string ValueToSQL(DuckLakeMetadataManager &metadata_manager, ClientContext &context, const Value &val);

	static ParsedCatalogEntry ParseCatalogEntry(const string &input);
	static string JoinPath(FileSystem &fs, const string &a, const string &b);
	//! Whether the path has any scheme but file, in any case of letters
	static bool IsRemotePath(const string &path);
	//! Whether the path has a scheme, in any case of letters
	static bool IsURL(const string &path);
	//! The separator of a path, always '/' for a remote path, also before its file system is loaded
	static string PathSeparator(FileSystem &fs, const string &path);
	//! The data path as DuckLake keeps it, which ends in one separator
	static string NormalizeDataPath(string data_path, const string &separator);
	//! The canonical path of a directory, which is resolved only once
	static const string &CanonicalDirectory(FileSystem &fs, const string &directory,
	                                        unordered_map<string, string> &directories);
	//! Whether a path leads to its canonical path without a symbolic link
	//! Only the case and the Unicode normal form of its letters can differ
	static bool IsSamePath(FileSystem &fs, const string &path, const string &canonical_path);

	//! Combine two filter expressions - both must hold, so AND their conjuncts and drop duplicates
	static unique_ptr<Expression> MergeFilterExpressions(unique_ptr<Expression> left, unique_ptr<Expression> right);
	//! Whether an expression reads a struct field by a constant name or position
	static bool IsStructExtract(const Expression &expr);
	//! A leaf filter is evaluated against a single column's stats, so it may only read one column. Returns
	//! that sub-expression, or nullptr when the filter reads none or several.
	static optional_ptr<const Expression> GetFilterSubject(const Expression &expr);

	//! Create the data path directory if it does not yet exist
	static void EnsureDirectoryExists(FileSystem &fs, const string &data_path);
	//! Removes files that nothing refers to, when one cannot be removed the rest is left to an orphan cleanup
	static void TryRemoveFiles(FileSystem &fs, const vector<string> &paths);

	//! Replace occurrences of `from` with `to`, skipping content inside
	//! single-quoted string literals and double-quoted identifiers.
	static string ReplaceSkippingQuotes(const string &sql, const string &from, const string &to);
	//! Replace placeholders outside of literals and quoted identifiers in one pass, without tokenizing generated SQL
	static string ReplacePlaceholders(const string &sql, const vector<pair<string, string>> &replacements);

	//! Returns true if the given column name conflicts with inlined data system columns
	static bool IsInlinedSystemColumn(const Identifier &name, bool prefixed_inlined_columns);

	static string OptionalIdxOrNull(const optional_idx &v);

	static string MappingIdOrNull(const MappingIndex &m);

	static string EncryptionKeyLiteral(const string &key);

	//! The text expression compared byte for byte, in DuckDB and in Postgres
	static string WithBinaryCollation(const string &expression);

	static const char *BoolLiteral(bool v);

	static string TextLiteralOrNull(const Value &v);

	//! Throws if a column name is reserved for inlined data metadata on this catalog
	static void ValidateInlinedSystemColumn(DuckLakeCatalog &catalog, ClientContext &context, SchemaIndex schema_id,
	                                        TableIndex table_id, const Identifier &name,
	                                        optional_ptr<const map<string, string>> table_options = nullptr);
	static void ValidateNoInlinedSystemColumns(DuckLakeCatalog &catalog, ClientContext &context, SchemaIndex schema_id,
	                                           const ColumnList &columns,
	                                           optional_ptr<const map<string, string>> table_options = nullptr);
	//! Throws if a column conflicts with inlined data metadata columns when enabling inlining
	static void ValidateCanEnableInlining(const ColumnList &columns, const DuckLakeCatalog &catalog,
	                                      const Identifier &table_name);

	//! Copy extension-registered settings from one context onto another. Core engine settings
	//! are not copied, and settings that change the types read are turned off.
	//! The extension settings that are set on the connection
	static vector<pair<idx_t, Value>> GetExtensionSettings(Context &from);
	static void ApplyExtensionSettings(const vector<pair<idx_t, Value>> &settings, ClientContext &to);
	static void CopyExtensionSettings(ClientContext &from, ClientContext &to);
	//! Reset the given extension settings of a context to their defaults, skipping those that are not registered
	static void ResetExtensionSettings(ClientContext &context, const vector<string> &names);
	//! Sets an extension setting of the session, if the extension that defines it is loaded
	static void SetExtensionSetting(ClientContext &context, const string &name, const Value &value);

	static string ParseConfigOptionValue(ClientContext &context, const string &option, const Value &val);
	static void ValidateConfigOptionScope(const string &option, bool has_schema, bool has_table);
	static void ValidateConfigOptionName(const string &option);
	//! The description of a config option, NULL if DuckLake does not know the option
	static Value GetConfigOptionDescription(const string &option);
	//! The value of an option of an ATTACH, found by its name in any case
	static optional_ptr<const Value> FindAttachOption(const unordered_map<string, Value> &options, const string &name);

	//! Storage type of an inlined column, VARIANT becomes a BLOB where VARIANT is not native
	static LogicalType GetInlinedStorageType(DuckLakeMetadataManager &metadata_manager, const LogicalType &type);
	//! SQL expression encoding or decoding VARIANT leaves in an inlined column
	static string InlinedVariantExpression(const string &expression, const LogicalType &type, bool encode,
	                                       idx_t depth = 0);
	//! SQL expression converting a value of the given type to the representation stored in an inlined column
	static string InlinedStorageExpression(DuckLakeMetadataManager &metadata_manager, string expression,
	                                       const LogicalType &type);
	//! Formats inlined rows as comma separated cell literals in storage types
	static vector<string> InlinedDataToSQL(ClientContext &context, DuckLakeTransaction &transaction,
	                                       ColumnDataCollection &data);
};

} // namespace duckdb
