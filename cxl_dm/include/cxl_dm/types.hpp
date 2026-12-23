#pragma once

#include "cxl_dm/status.hpp"
#include <array>
#include <functional>
#include <memory>
#include <optional>
#include <vector>

namespace cxl_dm {

using idx_t = uint64_t;
constexpr idx_t KiB = 1024;
constexpr idx_t MiB = 1024 * KiB;
constexpr idx_t GiB = 1024 * MiB;
constexpr idx_t CACHE_LINE_SIZE = 64;

struct RunId {
	uint64_t hi = 0;
	uint64_t lo = 0;
	bool operator==(const RunId &other) const noexcept {
		return hi == other.hi && lo == other.lo;
	}
	bool operator!=(const RunId &other) const noexcept {
		return !(*this == other);
	}
};

struct ByteRange {
	idx_t offset = 0;
	idx_t length = 0;
};

inline bool Contains(idx_t total, idx_t offset, idx_t length) noexcept {
	return offset <= total && length <= total - offset;
}

namespace detail {
struct BytesAccess;
}

class ConstBytes {
public:
	static ConstBytes Empty() noexcept {
		return {};
	}
	static ConstBytes FromVector(const std::vector<uint8_t> &buffer) noexcept {
		return buffer.empty() ? Empty() : FromFirstByte(buffer.front(), buffer.size());
	}
	static ConstBytes FromVector(const std::vector<uint8_t> &&) = delete;
	template <idx_t N>
	static ConstBytes FromArray(const std::array<uint8_t, N> &buffer) noexcept {
		if constexpr (N == 0) {
			return Empty();
		} else {
			return FromFirstByte(buffer.front(), N);
		}
	}
	template <idx_t N>
	static ConstBytes FromArray(const std::array<uint8_t, N> &&) = delete;
	static ConstBytes FromFirstByte(const uint8_t &first, idx_t length) noexcept {
		ConstBytes result;
		if (length != 0) {
			result.first_ = std::cref(first);
			result.length_ = length;
		}
		return result;
	}
	static ConstBytes FromFirstByte(const uint8_t &&, idx_t) = delete;
	idx_t Size() const noexcept {
		return length_;
	}
	bool IsEmpty() const noexcept {
		return length_ == 0;
	}
	Result<ConstBytes> Subview(idx_t offset, idx_t length) const {
		if (!Contains(length_, offset, length)) {
			return Result<ConstBytes>::FromError({ErrorCode::OutOfRange});
		}
		if (length == 0) {
			return Result<ConstBytes>::FromValue(Empty());
		}
		return Result<ConstBytes>::FromValue(FromFirstByte(std::addressof(first_->get())[offset], length));
	}

private:
	std::optional<std::reference_wrapper<const uint8_t>> first_;
	idx_t length_ = 0;
	friend struct detail::BytesAccess;
};

class MutableBytes {
public:
	static MutableBytes Empty() noexcept {
		return {};
	}
	static MutableBytes FromVector(std::vector<uint8_t> &buffer) noexcept {
		return buffer.empty() ? Empty() : FromFirstByte(buffer.front(), buffer.size());
	}
	template <idx_t N>
	static MutableBytes FromArray(std::array<uint8_t, N> &buffer) noexcept {
		if constexpr (N == 0) {
			return Empty();
		} else {
			return FromFirstByte(buffer.front(), N);
		}
	}
	static MutableBytes FromFirstByte(uint8_t &first, idx_t length) noexcept {
		MutableBytes result;
		if (length != 0) {
			result.first_ = std::ref(first);
			result.length_ = length;
		}
		return result;
	}
	idx_t Size() const noexcept {
		return length_;
	}
	bool IsEmpty() const noexcept {
		return length_ == 0;
	}
	ConstBytes AsConst() const noexcept {
		return IsEmpty() ? ConstBytes::Empty() : ConstBytes::FromFirstByte(first_->get(), length_);
	}
	Result<MutableBytes> Subview(idx_t offset, idx_t length) const {
		if (!Contains(length_, offset, length)) {
			return Result<MutableBytes>::FromError({ErrorCode::OutOfRange});
		}
		if (length == 0) {
			return Result<MutableBytes>::FromValue(Empty());
		}
		return Result<MutableBytes>::FromValue(FromFirstByte(std::addressof(first_->get())[offset], length));
	}

private:
	std::optional<std::reference_wrapper<uint8_t>> first_;
	idx_t length_ = 0;
	friend struct detail::BytesAccess;
};

namespace detail {
struct BytesAccess {
	static const uint8_t &First(ConstBytes bytes) {
		return bytes.first_.value().get();
	}
	static uint8_t &First(MutableBytes bytes) {
		return bytes.first_.value().get();
	}
};
} // namespace detail

} // namespace cxl_dm
