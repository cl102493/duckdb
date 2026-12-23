#pragma once

#include "cxl_dm/session.hpp"
#include "platform.hpp"
#include <atomic>
#include <mutex>

namespace cxl_dm {
namespace detail {

struct SnapshotExtent {
	idx_t file_offset = 0;
	idx_t shared_offset = 0;
	idx_t length = 0;
	uint64_t checksum = 0;
};

struct SnapshotManifest {
	RunId run_id;
	uint64_t layout_id = 0;
	uint64_t snapshot_id = 0;
	std::string file_identity;
	idx_t file_length = 0;
	std::vector<SnapshotExtent> extents;
};

struct PhaseNotice {
	RunId run_id;
	uint64_t layout_id = 0;
	uint64_t snapshot_id = 0;
};

struct SessionState {
	SessionConfig config;
	std::unique_ptr<PlatformWindow> window;
	std::atomic<SessionPhase> phase {SessionPhase::Setup};
	std::mutex setup_mutex;
	bool store_opened = false;
	bool shared_sealed = false;
	std::optional<SnapshotManifest> snapshot;
};

enum class SlotPhase : uint8_t { Free, Writing, Live };

struct Slot {
	SlotPhase phase = SlotPhase::Free;
	uint64_t generation = 0;
	idx_t stored_size = 0;
};

struct StoreState {
	std::shared_ptr<SessionState> session;
	idx_t payload_limit = 0;
	idx_t stride = 0;
	std::mutex mutex;
	std::vector<Slot> slots;
	std::vector<idx_t> free_slots;
	StoreStats stats;
};

} // namespace detail
} // namespace cxl_dm
