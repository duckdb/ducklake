#include "duckdb/common/algorithm.hpp"
#include "duckdb/common/optional.hpp"
#include "duckdb/common/types/variant/parquet_variant_iterator.hpp"
#include "duckdb/common/types/variant/variant_builder.hpp"
#include "duckdb/common/vector/struct_vector.hpp"
#include "duckdb/function/scalar_function.hpp"

namespace duckdb {

// An inlined VARIANT is stored as the metadata and the value of a Parquet Variant, followed by one byte per decimal in
// the value with its width, which the Parquet encoding does not hold. Rows without these bytes get the width that the
// digits imply. The decimals are in depth first order, with the fields of an object ordered by key.

namespace {

//! The children of an array or an object, with the fields of an object ordered by key
struct VariantChildren {
	explicit VariantChildren(const VariantNode &parent) {
		if (parent.GetTypeId() == LogicalTypeId::LIST) {
			elements.emplace(parent);
			count = elements->size();
		} else {
			fields.emplace(parent, VariantIterationOrder::LEXICOGRAPHIC);
			count = fields->GetOrderedEntries().size();
		}
	}

	VariantNode Next() {
		const auto child = next++;
		return elements ? (*elements)[child] : fields->GetOrderedEntries()[child].value;
	}

	optional<VariantArrayIterator> elements;
	optional<VariantObjectIterator> fields;
	idx_t count;
	idx_t next = 0;
};

} // namespace

//! Appends the width of each decimal in the value
static void AppendDecimalWidths(VariantNode node, string &result) {
	// a stack instead of recursion, a value can be nested deeper than the stack of a thread allows
	vector<VariantChildren> parents;
	while (true) {
		switch (node.IsMissing() ? LogicalTypeId::SQLNULL : node.GetTypeId()) {
		case LogicalTypeId::DECIMAL:
			result.push_back(static_cast<char>(node.GetDecimalProperties().width));
			break;
		case LogicalTypeId::LIST:
		case LogicalTypeId::STRUCT:
			parents.emplace_back(node);
			break;
		default:
			break;
		}
		while (!parents.empty() && parents.back().next == parents.back().count) {
			parents.pop_back();
		}
		if (parents.empty()) {
			return;
		}
		node = parents.back().Next();
	}
}

static void EncodeInlinedVariantFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &input = args.data[0];
	const auto count = args.size();
	child_list_t<LogicalType> parquet_type {{"metadata", LogicalType::BLOB}, {"value", LogicalType::BLOB}};
	Vector parquet(LogicalType::STRUCT(std::move(parquet_type)), count);
	ParquetVariantConversion::ToParquetVariant(input, count, parquet);
	auto &parquet_entries = StructVector::GetEntries(parquet);
	VectorIterator<string_t> metadata_blobs(parquet_entries[0]);
	VectorIterator<string_t> value_blobs(parquet_entries[1]);

	VariantIterator variants(input);
	auto writer = FlatVector::Writer<string_t>(result, count);
	for (idx_t row = 0; row < count; row++) {
		if (!variants.RowIsValid(row)) {
			writer.WriteNull();
			continue;
		}
		auto &metadata = metadata_blobs[row].GetValue();
		auto &value = value_blobs[row].GetValue();
		string widths;
		AppendDecimalWidths(variants.Root(row), widths);

		auto &blob = writer.WriteEmptyString(metadata.GetSize() + value.GetSize() + widths.size());
		auto data = blob.GetDataWriteable();
		memcpy(data, metadata.GetData(), metadata.GetSize());
		data += metadata.GetSize();
		memcpy(data, value.GetData(), value.GetSize());
		data += value.GetSize();
		memcpy(data, widths.data(), widths.size());
		blob.Finalize();
	}
}

static idx_t LoadUnsigned(const_data_ptr_t data, idx_t size) {
	idx_t result = 0;
	memcpy(&result, data, size);
	return result;
}

//! The size of a Parquet Variant value that is a decimal, an array or an object
static idx_t ParquetValueSize(const_data_ptr_t value) {
	auto header = VariantValueMetadata::FromHeaderByte(*value);
	if (header.basic_type == VariantBasicType::PRIMITIVE) {
		// a byte each for the header and the scale
		switch (header.primitive_type) {
		case VariantPrimitiveType::DECIMAL4:
			return 2 + sizeof(int32_t);
		case VariantPrimitiveType::DECIMAL8:
			return 2 + sizeof(int64_t);
		default:
			return 2 + sizeof(hugeint_t);
		}
	}
	const idx_t count_size = header.is_large ? sizeof(uint32_t) : sizeof(uint8_t);
	const auto count = LoadUnsigned(value + 1, count_size);
	auto offsets = 1 + count_size;
	if (header.basic_type == VariantBasicType::OBJECT) {
		offsets += count * header.field_id_size;
	}
	// the last offset is the size of the children, which come after the offsets
	const auto last_offset = offsets + count * header.field_offset_size;
	return last_offset + header.field_offset_size + LoadUnsigned(value + last_offset, header.field_offset_size);
}

static hugeint_t LoadDecimal(const_data_ptr_t value, uint32_t width) {
	switch (VariantDecimalPhysicalType(width)) {
	case PhysicalType::INT16:
		return Load<int16_t>(value);
	case PhysicalType::INT32:
		return Load<int32_t>(value);
	case PhysicalType::INT64:
		return Load<int64_t>(value);
	default:
		return Load<hugeint_t>(value);
	}
}

//! Appends a decimal with its stored width, from the payload of one whose width is implied by its digits
static void AppendDecimal(string &blob, const_data_ptr_t payload, uint8_t stored_width) {
	const auto implied_width = VarintDecode<uint32_t>(payload);
	const auto scale = VarintDecode<uint32_t>(payload);
	const auto value = LoadDecimal(payload, implied_width);
	if (stored_width == 0 || stored_width > Decimal::MAX_WIDTH_INT128 || stored_width < scale) {
		throw InvalidInputException("Corrupt DuckLake - an inlined VARIANT has a decimal with width %d and scale %d",
		                            stored_width, scale);
	}
	// DuckDB does not check the digits of a decimal from a file or from Arrow, so there can be more than its width
	const auto fits = Hugeint::Abs(value) < Hugeint::POWERS_OF_TEN[stored_width];
	const auto width = fits ? stored_width : implied_width;
	VariantBuilderAppendVarint(blob, width);
	VariantBuilderAppendVarint(blob, scale);
	switch (VariantDecimalPhysicalType(width)) {
	case PhysicalType::INT16:
		VariantBuilderAppendFixed(blob, Hugeint::Cast<int16_t>(value));
		break;
	case PhysicalType::INT32:
		VariantBuilderAppendFixed(blob, Hugeint::Cast<int32_t>(value));
		break;
	case PhysicalType::INT64:
		VariantBuilderAppendFixed(blob, Hugeint::Cast<int64_t>(value));
		break;
	default:
		VariantBuilderAppendFixed(blob, value);
		break;
	}
}

//! Gives each decimal of the current row its stored width, with a buffer that is reused across rows
static void RestoreDecimalWidths(VariantBuilder &builder, const_data_ptr_t widths, string &buffer) {
	buffer.clear();
	auto &byte_offsets = builder.byte_offsets;
	for (idx_t i = builder.row_values; i < byte_offsets.size(); i++) {
		const idx_t begin = byte_offsets[i];
		const idx_t end = i + 1 < byte_offsets.size() ? byte_offsets[i + 1] : builder.blob.size();
		const auto payload = const_data_ptr_cast(builder.blob.data()) + begin;
		// BuildVariant refuses a value that grows too large for its offsets
		byte_offsets[i] = static_cast<uint32_t>(buffer.size());
		if (builder.type_ids[i] == static_cast<uint8_t>(VariantLogicalType::DECIMAL)) {
			AppendDecimal(buffer, payload, *widths);
			widths++;
		} else {
			VariantBuilderAppendBytes(buffer, payload, end - begin);
		}
	}
	builder.blob.swap(buffer);
}

namespace {

//! The source BuildVariant reads the inlined rows from
struct InlinedVariantSource {
	explicit InlinedVariantSource(Vector &input) : iterator(input), blobs(input) {
	}

	//! Builds the value of a row, returns true for NULL
	bool Emit(idx_t row, VariantBuilder &builder) {
		if (!blobs[row].IsValid()) {
			return true;
		}
		iterator.BeginRow(row);
		auto &blob = blobs[row].GetValue();
		const auto metadata_size = iterator.GetMetadata().total_size;
		if (metadata_size >= blob.GetSize()) {
			throw InvalidInputException("Corrupt DuckLake - an inlined VARIANT has no value");
		}
		const auto value = const_data_ptr_cast(blob.GetData()) + metadata_size;
		const auto size = blob.GetSize() - metadata_size;
		iterator.EmitBinary(value, value + size, builder);

		const auto row_types = builder.type_ids.begin() + NumericCast<int64_t>(builder.row_values);
		const auto decimals = NumericCast<idx_t>(
		    std::count(row_types, builder.type_ids.end(), static_cast<uint8_t>(VariantLogicalType::DECIMAL)));
		// the offsets of a value that is too large are not valid, BuildVariant refuses it
		if (decimals == 0 || builder.blob.size() > NumericLimits<uint32_t>::Maximum()) {
			return false;
		}
		// older versions store no widths
		const auto value_size = ParquetValueSize(value);
		if (value_size == size) {
			return false;
		}
		// bytes after the widths are skipped, a newer version can add them
		if (value_size + decimals > size) {
			throw InvalidInputException(
			    "Corrupt DuckLake - an inlined VARIANT does not hold the widths of its decimals");
		}
		RestoreDecimalWidths(builder, value + value_size, buffer);
		return false;
	}

	ParquetVariantIterator iterator;
	VectorIterator<string_t> blobs;
	string buffer;
};

} // namespace

static void DecodeInlinedVariantFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	InlinedVariantSource source(args.data[0]);
	BuildVariant(source, args.size(), result);
}

ScalarFunction DuckLakeEncodeInlinedVariantFunction() {
	ScalarFunction function("ducklake_encode_inlined_variant", {LogicalType::VARIANT()}, LogicalType::BLOB,
	                        EncodeInlinedVariantFunction);
	function.SetFallible();
	return function;
}

ScalarFunction DuckLakeDecodeInlinedVariantFunction() {
	ScalarFunction function("ducklake_decode_inlined_variant", {LogicalType::BLOB}, LogicalType::VARIANT(),
	                        DecodeInlinedVariantFunction);
	function.SetFallible();
	return function;
}

} // namespace duckdb
