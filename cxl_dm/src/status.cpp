#include "cxl_dm/status.hpp"
namespace cxl_dm {
std::string_view ErrorName(ErrorCode code) noexcept {
	switch (code) {
	case ErrorCode::Ok:
		return "Ok";
	case ErrorCode::InvalidArgument:
		return "InvalidArgument";
	case ErrorCode::OutOfRange:
		return "OutOfRange";
	case ErrorCode::SizeMismatch:
		return "SizeMismatch";
	case ErrorCode::NoSpace:
		return "NoSpace";
	case ErrorCode::UnsupportedSize:
		return "UnsupportedSize";
	case ErrorCode::NotReady:
		return "NotReady";
	case ErrorCode::Closed:
		return "Closed";
	case ErrorCode::Aborted:
		return "Aborted";
	case ErrorCode::AlreadyOpen:
		return "AlreadyOpen";
	case ErrorCode::InvalidHandle:
		return "InvalidHandle";
	case ErrorCode::Busy:
		return "Busy";
	case ErrorCode::IdentityMismatch:
		return "IdentityMismatch";
	case ErrorCode::UnsupportedPlatform:
		return "UnsupportedPlatform";
	case ErrorCode::SystemError:
		return "SystemError";
	case ErrorCode::IntegrityError:
		return "IntegrityError";
	}
	return "Unknown";
}
} // namespace cxl_dm
