#include "storage/ducklake_deletion_vector.hpp"

#include "duckdb/common/bswap.hpp"
#include "duckdb/common/operator/numeric_cast.hpp"

#include "duckdb/common/gzip/deflate.hpp"

namespace duckdb {

static constexpr idx_t DELETION_VECTOR_MAGIC_SIZE = sizeof(DuckLakeDeletionVectorData::DELETION_VECTOR_MAGIC);

static uint32_t ComputeChecksum(const_data_ptr_t data, idx_t size) {
	return GZipCRC32(0, data, size);
}

unique_ptr<DuckLakeDeletionVectorData> DuckLakeDeletionVectorData::FromBlob(data_ptr_t blob_start, idx_t blob_length) {
	//! https://iceberg.apache.org/puffin-spec/#deletion-vector-v1-blob-type
	if (blob_length < 12) {
		throw InvalidInputException("Blob is too small (length of %d bytes) to be a deletion-vector-v1", blob_length);
	}
	idx_t vector_size = BSwapIfLE(Load<uint32_t>(blob_start));
	auto checksummed_data = blob_start + sizeof(uint32_t);
	if (vector_size < DELETION_VECTOR_MAGIC_SIZE) {
		throw InvalidInputException("Deletion vector vector_size too small for magic bytes");
	}
	if (memcmp(DELETION_VECTOR_MAGIC, checksummed_data, DELETION_VECTOR_MAGIC_SIZE) != 0) {
		throw InvalidInputException("Magic bytes mismatch, deletion vector is corrupt!");
	}
	auto expected_length = sizeof(uint32_t) + vector_size + sizeof(uint32_t);
	if (blob_length < expected_length) {
		throw InvalidInputException("Deletion vector blob truncated before checksum");
	}
	if (blob_length > expected_length) {
		throw InvalidInputException("Deletion vector blob has %lld unexpected trailing bytes",
		                            NumericCast<int64_t>(blob_length - expected_length));
	}
	auto stored_checksum = BSwapIfLE(Load<uint32_t>(checksummed_data + vector_size));
	auto checksum = ComputeChecksum(checksummed_data, vector_size);
	if (checksum != stored_checksum) {
		throw InvalidInputException(
		    "Stored checksum (%d) does not match computed checksum (%d), the DeletionVector is corrupted",
		    stored_checksum, checksum);
	}

	auto bitmap_data = const_char_ptr_cast(checksummed_data + DELETION_VECTOR_MAGIC_SIZE);
	auto bitmap_size = vector_size - DELETION_VECTOR_MAGIC_SIZE;
	if (bitmap_size < sizeof(uint64_t)) {
		throw InvalidInputException("Deletion vector vector_size too small for bitmap count");
	}
	auto result = make_uniq<DuckLakeDeletionVectorData>();
	try {
		result->bitmap = roaring::Roaring64Map::readSafe(bitmap_data, bitmap_size);
	} catch (std::exception &ex) {
		throw InvalidInputException("Deletion vector bitmap is corrupt: %s", ex.what());
	}
	if (result->bitmap.getSizeInBytes(true) != bitmap_size) {
		throw InvalidInputException("Deletion vector bitmap does not span vector_size");
	}
	return result;
}

// We write the portable roaring format straight from the positions so we never hold a Roaring64Map of every delete
// next to the blob. Roaring's own allocations don't count against memory_limit.
//
// The bytes are what Roaring64Map::write(portable) gives for a bitmap built with add(), which never makes run
// containers. That's a uint64 count of 32 bit buckets, then per bucket its uint32 high key and a 32 bit roaring in the
// SERIAL_COOKIE_NO_RUNCONTAINER layout. The 32 bit roaring is the cookie, the container count, a uint16 key and
// cardinality - 1 per container, a uint32 offset per container, then the containers. A container holds 65536 rows,
// as an array of uint16 when it has 4096 deletes or fewer and as an 8KB bitmap when it has more. All little endian.
// https://github.com/RoaringBitmap/RoaringFormatSpec
static constexpr uint32_t ROARING_NO_RUN_COOKIE = 12346;
static constexpr idx_t ROARING_ARRAY_MAX = 4096;
static constexpr idx_t ROARING_BITMAP_BYTES = 8192;

struct RoaringContainer {
	//! position >> 16
	uint64_t key;
	idx_t cardinality;

	bool IsBitmap() const {
		return cardinality > ROARING_ARRAY_MAX;
	}
	idx_t Bytes() const {
		return IsBitmap() ? ROARING_BITMAP_BYTES : cardinality * sizeof(uint16_t);
	}
};

static void StoreLE16(uint16_t value, data_ptr_t ptr) {
	ptr[0] = static_cast<data_t>(value);
	ptr[1] = static_cast<data_t>(value >> 8);
}

static void StoreLE32(uint32_t value, data_ptr_t ptr) {
	for (idx_t i = 0; i < sizeof(uint32_t); i++) {
		ptr[i] = static_cast<data_t>(value >> (8 * i));
	}
}

static void StoreLE64(uint64_t value, data_ptr_t ptr) {
	for (idx_t i = 0; i < sizeof(uint64_t); i++) {
		ptr[i] = static_cast<data_t>(value >> (8 * i));
	}
}

//! for_each calls its argument with every deleted position in ascending order, we walk them twice: once to size the
//! containers and once to fill them
template <class FOR_EACH>
static AllocatedData PositionsToBlob(Allocator &allocator, FOR_EACH &&for_each) {
	vector<RoaringContainer> containers;
	for_each([&](idx_t position) {
		uint64_t key = static_cast<uint64_t>(position) >> 16;
		if (containers.empty() || containers.back().key != key) {
			containers.push_back(RoaringContainer {key, 0});
		}
		containers.back().cardinality++;
	});

	// containers [bucket_starts[b], bucket_starts[b + 1]) share the high 32 bits
	vector<idx_t> bucket_starts;
	for (idx_t i = 0; i < containers.size(); i++) {
		if (i == 0 || (containers[i].key >> 16) != (containers[i - 1].key >> 16)) {
			bucket_starts.push_back(i);
		}
	}
	bucket_starts.push_back(containers.size());

	idx_t bitmap_size = sizeof(uint64_t);
	for (idx_t b = 0; b + 1 < bucket_starts.size(); b++) {
		auto container_count = bucket_starts[b + 1] - bucket_starts[b];
		bitmap_size += sizeof(uint32_t) + 2 * sizeof(uint32_t) + container_count * 2 * sizeof(uint32_t);
		for (idx_t i = bucket_starts[b]; i < bucket_starts[b + 1]; i++) {
			bitmap_size += containers[i].Bytes();
		}
	}

	//! https://iceberg.apache.org/puffin-spec/#deletion-vector-v1-blob-type
	idx_t vector_size = DELETION_VECTOR_MAGIC_SIZE + bitmap_size;
	// Zeroed, so bitmap containers only need their deleted bits set. A blob is up to a bit per row of the file, about
	// 300MB for the 2.4B row files I've seen in the wild, so it comes from the allocator and counts against
	// memory_limit.
	auto blob_size = sizeof(uint32_t) + vector_size + sizeof(uint32_t);
	auto blob_output = allocator.Allocate(blob_size);
	auto blob_ptr = blob_output.get();
	memset(blob_ptr, 0, blob_size);
	Store<uint32_t>(BSwapIfLE(NumericCast<uint32_t>(vector_size)), blob_ptr);
	auto checksummed_data = blob_ptr + sizeof(uint32_t);
	memcpy(checksummed_data, DuckLakeDeletionVectorData::DELETION_VECTOR_MAGIC, DELETION_VECTOR_MAGIC_SIZE);

	// headers, remembering where each container's data starts
	vector<data_ptr_t> container_data(containers.size());
	auto ptr = checksummed_data + DELETION_VECTOR_MAGIC_SIZE;
	StoreLE64(bucket_starts.size() - 1, ptr);
	ptr += sizeof(uint64_t);
	for (idx_t b = 0; b + 1 < bucket_starts.size(); b++) {
		auto first = bucket_starts[b];
		auto container_count = bucket_starts[b + 1] - first;
		StoreLE32(NumericCast<uint32_t>(containers[first].key >> 16), ptr);
		ptr += sizeof(uint32_t);
		auto roaring_start = ptr;
		StoreLE32(ROARING_NO_RUN_COOKIE, ptr);
		StoreLE32(NumericCast<uint32_t>(container_count), ptr + sizeof(uint32_t));
		ptr += 2 * sizeof(uint32_t);
		for (idx_t i = first; i < bucket_starts[b + 1]; i++) {
			StoreLE16(static_cast<uint16_t>(containers[i].key), ptr);
			StoreLE16(NumericCast<uint16_t>(containers[i].cardinality - 1), ptr + sizeof(uint16_t));
			ptr += 2 * sizeof(uint16_t);
		}
		// offsets are from the start of this bucket's roaring, past the offsets themselves
		auto offset = NumericCast<idx_t>(ptr - roaring_start) + container_count * sizeof(uint32_t);
		for (idx_t i = first; i < bucket_starts[b + 1]; i++) {
			StoreLE32(NumericCast<uint32_t>(offset), ptr);
			ptr += sizeof(uint32_t);
			offset += containers[i].Bytes();
		}
		for (idx_t i = first; i < bucket_starts[b + 1]; i++) {
			container_data[i] = ptr;
			ptr += containers[i].Bytes();
		}
	}
	D_ASSERT(ptr == checksummed_data + vector_size);

	idx_t container_idx = 0;
	for_each([&](idx_t position) {
		uint64_t key = static_cast<uint64_t>(position) >> 16;
		while (containers[container_idx].key != key) {
			container_idx++;
		}
		auto low = static_cast<uint16_t>(position);
		auto &data = container_data[container_idx];
		if (containers[container_idx].IsBitmap()) {
			// a bitmap is 1024 little endian uint64s, so bit `low` is bit low % 8 of byte low / 8
			data[low / 8] |= static_cast<data_t>(1 << (low % 8));
		} else {
			// arrays fill in order since the positions come in ascending
			StoreLE16(low, data);
			data += sizeof(uint16_t);
		}
	});

	Store<uint32_t>(BSwapIfLE(ComputeChecksum(checksummed_data, vector_size)), checksummed_data + vector_size);
#ifdef DEBUG
	// the bytes have to be what roaring itself writes, readers check the bitmap spans vector_size exactly
	roaring::Roaring64Map check;
	for_each([&](idx_t position) { check.add(static_cast<uint64_t>(position)); });
	D_ASSERT(check.getSizeInBytes(true) == bitmap_size);
	vector<char> expected(bitmap_size);
	check.write(expected.data(), true);
	D_ASSERT(memcmp(expected.data(), checksummed_data + DELETION_VECTOR_MAGIC_SIZE, bitmap_size) == 0);
#endif
	return blob_output;
}

AllocatedData DuckLakeDeletionVectorData::ToBlob(Allocator &allocator, const DuckLakeDeletesWithSnapshots &deletes,
                                                 idx_t snapshot_id) {
	return PositionsToBlob(allocator, [&](auto &&callback) { deletes.ForEachPositionUpTo(snapshot_id, callback); });
}

AllocatedData DuckLakeDeletionVectorData::ToBlob(Allocator &allocator, const DuckLakeDeletedRows &positions) {
	return PositionsToBlob(allocator, [&](auto &&callback) { positions.ForEach(callback); });
}

} // namespace duckdb
