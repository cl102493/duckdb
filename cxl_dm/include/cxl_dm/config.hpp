#pragma once

#include "cxl_dm/types.hpp"
#include <string>

namespace cxl_dm {

enum class CopyMode : uint8_t { NonTemporal, WriteBack };
enum class BackingKind : uint8_t { Memory, File, Dax };
enum class SessionPhase : uint8_t { Setup, Prepared, Running, Closed, Aborted };

struct WindowSpec {
	std::string device_path;
	idx_t device_offset = 0;
	idx_t length = 0;
};

struct SessionConfig {
	RunId run_id;
	uint64_t layout_id = 0;
	uint32_t host_id = 0;
	WindowSpec window;
	ByteRange shared_range;
	ByteRange private_range;
	CopyMode copy_mode = CopyMode::NonTemporal;
	std::string lock_dir;
	bool publisher = true;
};

struct StoreConfig {
	idx_t max_block_bytes = 0;
};

struct DeviceGeometry {
	idx_t capacity_bytes = 0;
	idx_t mapping_alignment = 0;
};

struct SessionInfo {
	BackingKind backing = BackingKind::Memory;
	DeviceGeometry geometry;
	idx_t active_offset = 0;
	idx_t active_length = 0;
};

Status ValidateConfig(const SessionConfig &config, const DeviceGeometry &geometry) noexcept;
Result<idx_t> PaddedSize(idx_t size, idx_t alignment);

} // namespace cxl_dm
