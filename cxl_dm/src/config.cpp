#include "cxl_dm/config.hpp"
#include <limits>

namespace cxl_dm {

Status ValidateConfig(const SessionConfig &config, const DeviceGeometry &geometry) noexcept {
	const auto alignment = geometry.mapping_alignment;
	if (alignment < CACHE_LINE_SIZE || (alignment & (alignment - 1)) != 0 || config.window.length == 0) {
		return {ErrorCode::InvalidArgument};
	}
	if (!Contains(geometry.capacity_bytes, config.window.device_offset, config.window.length) ||
	    config.window.device_offset > static_cast<idx_t>(std::numeric_limits<int64_t>::max()) ||
	    config.window.length > static_cast<idx_t>(std::numeric_limits<int64_t>::max()) - config.window.device_offset) {
		return {ErrorCode::OutOfRange};
	}
	for (const auto &range : {config.shared_range, config.private_range}) {
		if (range.length == 0 || !Contains(config.window.length, range.offset, range.length)) {
			return {ErrorCode::OutOfRange};
		}
		if (range.offset % alignment != 0 || range.length % alignment != 0) {
			return {ErrorCode::InvalidArgument};
		}
	}
	if (config.window.device_offset % alignment != 0 || config.window.length % alignment != 0) {
		return {ErrorCode::InvalidArgument};
	}
	const auto shared_end = config.shared_range.offset + config.shared_range.length;
	const auto private_end = config.private_range.offset + config.private_range.length;
	if (config.shared_range.offset < private_end && config.private_range.offset < shared_end) {
		return {ErrorCode::InvalidArgument};
	}
	return {};
}

Result<idx_t> PaddedSize(idx_t size, idx_t alignment) {
	if (alignment == 0 || (alignment & (alignment - 1)) != 0) {
		return Result<idx_t>::FromError({ErrorCode::InvalidArgument});
	}
	if (size > std::numeric_limits<idx_t>::max() - (alignment - 1)) {
		return Result<idx_t>::FromError({ErrorCode::OutOfRange});
	}
	return Result<idx_t>::FromValue((size + alignment - 1) & ~(alignment - 1));
}

} // namespace cxl_dm
