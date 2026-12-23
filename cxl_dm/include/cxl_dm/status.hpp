#pragma once

#include <cstdint>
#include <stdexcept>
#include <string_view>
#include <utility>
#include <variant>

namespace cxl_dm {

enum class ErrorCode : uint8_t {
	Ok,
	InvalidArgument,
	OutOfRange,
	SizeMismatch,
	NoSpace,
	UnsupportedSize,
	NotReady,
	Closed,
	Aborted,
	AlreadyOpen,
	InvalidHandle,
	Busy,
	IdentityMismatch,
	UnsupportedPlatform,
	SystemError,
	IntegrityError
};

struct Status {
	ErrorCode code = ErrorCode::Ok;
	int32_t native_errno = 0;

	constexpr bool Ok() const noexcept {
		return code == ErrorCode::Ok;
	}
};

std::string_view ErrorName(ErrorCode code) noexcept;

template <class T>
class Result {
public:
	static Result FromValue(T value) {
		return Result(std::in_place_index<0>, std::move(value));
	}
	static Result FromError(Status error) {
		if (error.Ok()) {
			throw std::invalid_argument("Result error must not be Ok");
		}
		return Result(std::in_place_index<1>, error);
	}
	Result(const Result &) = delete;
	Result &operator=(const Result &) = delete;
	Result(Result &&) = default;
	Result &operator=(Result &&) = default;

	bool Ok() const noexcept {
		return value_.index() == 0;
	}
	const Status &Error() const & {
		return std::get<1>(value_);
	}
	T &Value() & {
		return std::get<0>(value_);
	}
	const T &Value() const & {
		return std::get<0>(value_);
	}
	T TakeValue() && {
		return std::move(std::get<0>(value_));
	}

private:
	template <class U>
	Result(std::in_place_index_t<0>, U &&value) : value_(std::in_place_index<0>, std::forward<U>(value)) {
	}
	Result(std::in_place_index_t<1>, Status error) : value_(std::in_place_index<1>, error) {
	}
	std::variant<T, Status> value_;
};

} // namespace cxl_dm
