#include "common/ducklake_types.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/to_string.hpp"
#include "duckdb/common/array.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/type_visitor.hpp"
#include "duckdb/common/types/decimal.hpp"
#include "duckdb/parser/expression/type_expression.hpp"
#include "storage/ducklake_metadata_info.hpp"

namespace duckdb {

struct DefaultType {
	const char *name;
	LogicalTypeId id;
};

using ducklake_type_array = std::array<DefaultType, 34>;

static constexpr const ducklake_type_array DUCKLAKE_TYPES {{{"boolean", LogicalTypeId::BOOLEAN},
                                                            {"int8", LogicalTypeId::TINYINT},
                                                            {"int16", LogicalTypeId::SMALLINT},
                                                            {"int32", LogicalTypeId::INTEGER},
                                                            {"int64", LogicalTypeId::BIGINT},
                                                            {"int128", LogicalTypeId::HUGEINT},
                                                            {"uint8", LogicalTypeId::UTINYINT},
                                                            {"uint16", LogicalTypeId::USMALLINT},
                                                            {"uint32", LogicalTypeId::UINTEGER},
                                                            {"uint64", LogicalTypeId::UBIGINT},
                                                            {"uint128", LogicalTypeId::UHUGEINT},
                                                            {"float32", LogicalTypeId::FLOAT},
                                                            {"float64", LogicalTypeId::DOUBLE},
                                                            {"decimal", LogicalTypeId::DECIMAL},
                                                            {"time", LogicalTypeId::TIME},
                                                            {"time_ns", LogicalTypeId::TIME_NS},
                                                            {"date", LogicalTypeId::DATE},
                                                            {"timestamp", LogicalTypeId::TIMESTAMP},
                                                            {"timestamp_us", LogicalTypeId::TIMESTAMP},
                                                            {"timestamp_ms", LogicalTypeId::TIMESTAMP_MS},
                                                            {"timestamp_ns", LogicalTypeId::TIMESTAMP_NS},
                                                            {"timestamp_s", LogicalTypeId::TIMESTAMP_SEC},
                                                            {"timestamptz", LogicalTypeId::TIMESTAMP_TZ},
                                                            {"timestamptz_ns", LogicalTypeId::TIMESTAMP_TZ_NS},
                                                            {"timetz", LogicalTypeId::TIME_TZ},
                                                            {"interval", LogicalTypeId::INTERVAL},
                                                            {"varchar", LogicalTypeId::VARCHAR},
                                                            {"blob", LogicalTypeId::BLOB},
                                                            {"uuid", LogicalTypeId::UUID},
                                                            {"struct", LogicalTypeId::STRUCT},
                                                            {"map", LogicalTypeId::MAP},
                                                            {"list", LogicalTypeId::LIST},
                                                            {"null", LogicalTypeId::SQLNULL},
                                                            {"unknown", LogicalTypeId::UNKNOWN}}};

static LogicalType ParseBaseType(const string &str) {
	for (auto &ducklake_type : DUCKLAKE_TYPES) {
		if (StringUtil::CIEquals(str, ducklake_type.name)) {
			return ducklake_type.id;
		}
	}

	if (StringUtil::CIEquals(str, "json")) {
		return LogicalType::JSON();
	}
	if (StringUtil::CIEquals(str, "variant")) {
		return LogicalType::VARIANT();
	}
	if (StringUtil::CIEquals(str, "geometry")) {
		return LogicalType::GEOMETRY();
	}

	throw InvalidInputException("Failed to parse DuckLake type - unsupported type '%s'", str);
}

static string ToStringBaseType(const LogicalType &type) {
	for (auto &ducklake_type : DUCKLAKE_TYPES) {
		if (type.id() == ducklake_type.id) {
			return ducklake_type.name;
		}
	}
	throw InvalidInputException("Failed to convert DuckDB type to DuckLake - unsupported type %s", type);
}

bool DuckLakeTypes::IsStringType(const LogicalType &type) {
	return type.id() == LogicalTypeId::VARCHAR || type.id() == LogicalTypeId::BLOB;
}

bool DuckLakeTypes::IsNested(const LogicalType &type) {
	return type.IsNested() && type.id() != LogicalTypeId::VARIANT;
}

static LogicalType BindDuckLakeTypes(const LogicalType &type) {
	return TypeVisitor::VisitReplace(type, [](const LogicalType &child) {
		if (child.id() != LogicalTypeId::UNBOUND) {
			return child;
		}
		auto &type_expr = UnboundType::GetTypeExpression(child)->Cast<TypeExpression>();
		return DuckLakeTypes::FromString(type_expr.GetTypeName().GetIdentifierName());
	});
}

LogicalType DuckLakeTypes::FromDuckDBString(const string &type) {
	return BindDuckLakeTypes(UnboundType::TryParseAndDefaultBind(type));
}

LogicalType DuckLakeTypes::FromDuckDBString(const string &type, ClientContext &context) {
	try {
		// the Parquet reader creates types like JSON without their extension, so bind them without the catalog
		return FromDuckDBString(type);
	} catch (InvalidInputException &) {
		// types like GEOMETRY with a coordinate system need the client context
		return BindDuckLakeTypes(TransformStringToLogicalType(type, context));
	}
}

//! Parse a DECIMAL width or scale: the whole token must be digits (surrounding spaces allowed)
static bool TryParseDecimalMember(string member, uint64_t &result) {
	StringUtil::Trim(member);
	// at most 18 digits so that the value fits in uint64_t; out of range values fail the range check below
	if (member.empty() || member.size() > 18) {
		return false;
	}
	for (auto c : member) {
		if (!StringUtil::CharacterIsDigit(c)) {
			return false;
		}
	}
	result = std::stoull(member);
	return true;
}

LogicalType DuckLakeTypes::FromString(const string &type) {
	if (StringUtil::CIEquals(type, "decimal")) {
		throw InvalidInputException("Invalid DECIMAL type \"%s\" - expected width and scale", type);
	}
	if (StringUtil::StartsWith(type, "decimal(") && StringUtil::EndsWith(type, ")")) {
		// decimal - parse width/scale
		string decimal_members_str = type.substr(8, type.size() - 9);
		vector<string> decimal_members_vect = StringUtil::SplitWithParentheses(decimal_members_str);
		if (decimal_members_vect.size() != 2) {
			throw NotImplementedException("Invalid DECIMAL type - expected width and scale");
		}
		uint64_t width;
		uint64_t scale;
		if (!TryParseDecimalMember(decimal_members_vect[0], width) ||
		    !TryParseDecimalMember(decimal_members_vect[1], scale)) {
			throw InvalidInputException("Invalid DECIMAL type \"%s\" - width and scale must be numbers", type);
		}
		if (width < 1 || width > Decimal::MAX_WIDTH_DECIMAL || scale > width) {
			throw InvalidInputException("Invalid DECIMAL type \"%s\" - width must be between 1 and %d and scale must "
			                            "not exceed the width",
			                            type, Decimal::MAX_WIDTH_DECIMAL);
		}
		return LogicalType::DECIMAL(NumericCast<uint8_t>(width), NumericCast<uint8_t>(scale));
	}
	return ParseBaseType(type);
}

LogicalType DuckLakeTypes::FromColumnInfo(const DuckLakeColumnInfo &col) {
	auto type = FromString(col.type);
	switch (type.id()) {
	case LogicalTypeId::STRUCT: {
		child_list_t<LogicalType> child_types;
		for (auto &child : col.children) {
			child_types.emplace_back(child.name, FromColumnInfo(child));
		}
		return LogicalType::STRUCT(std::move(child_types));
	}
	case LogicalTypeId::LIST:
		if (col.children.size() != 1) {
			throw InvalidInputException("Lists must have a single child entry");
		}
		return LogicalType::LIST(FromColumnInfo(col.children[0]));
	case LogicalTypeId::MAP:
		if (col.children.size() != 2) {
			throw InvalidInputException("Maps must have two child entries");
		}
		return LogicalType::MAP(FromColumnInfo(col.children[0]), FromColumnInfo(col.children[1]));
	default:
		if (!col.children.empty()) {
			throw InvalidInputException("Unrecognized nested type \"%s\"", col.type);
		}
		return type;
	}
}

string DuckLakeTypes::ToString(const LogicalType &type) {
	if (type.HasAlias()) {
		if (type.IsJSONType()) {
			return "json";
		}
		throw InvalidInputException("Unsupported user-defined type");
	}
	switch (type.id()) {
	case LogicalTypeId::STRUCT:
		if (StructType::GetChildCount(type) == 0) {
			throw InvalidInputException("Failed to convert DuckDB type to DuckLake - unsupported type %s", type);
		}
		return "struct";
	case LogicalTypeId::VARIANT:
		return "variant";
	case LogicalTypeId::GEOMETRY:
		return "geometry";
	case LogicalTypeId::LIST:
		return "list";
	case LogicalTypeId::MAP:
		return "map";
	case LogicalTypeId::DECIMAL:
		if (DecimalType::GetWidth(type) > Decimal::MAX_WIDTH_DECIMAL) {
			throw InvalidInputException("Failed to convert DuckDB type to DuckLake - unsupported type %s", type);
		}
		return "decimal(" + to_string(DecimalType::GetWidth(type)) + "," + to_string(DecimalType::GetScale(type)) + ")";
	case LogicalTypeId::VARCHAR:
		if (!StringType::GetCollation(type).empty()) {
			throw InvalidInputException("Collations are not supported in DuckLake storage");
		}
		return ToStringBaseType(type);
	default:
		return ToStringBaseType(type);
	}
}

void DuckLakeTypes::CheckSupportedType(const LogicalType &type, DuckLakeVersion version) {
	TypeVisitor::VisitReplace(type, [version](const LogicalType &type) {
		if (type.id() == LogicalTypeId::SQLNULL && version < DuckLakeVersion::V1_1) {
			ThrowUnsupportedByVersion(version, "the NULL type");
		}
		if (type.id() == LogicalTypeId::TIMESTAMP_TZ_NS && version < DuckLakeVersion::V1_1) {
			ThrowUnsupportedByVersion(version, "the TIMESTAMPTZ_NS type");
		}
		DuckLakeTypes::ToString(type);
		return type;
	});
}

void DuckLakeTypes::CheckSupportedTypes(const ColumnList &columns, DuckLakeVersion version) {
	for (auto &col : columns.Logical()) {
		CheckSupportedType(col.Type(), version);
	}
}

} // namespace duckdb
