#include "bootstrap.hpp"
#include "zstd/common/xxhash.hpp"

#include <algorithm>
#include <array>
#include <cassert>
#include <chrono>
#include <cstring>
#include <limits>

namespace cxl_dm {
namespace {

Status RunningStatus(SessionPhase phase) noexcept {
	if (phase == SessionPhase::Aborted) {
		return {ErrorCode::Aborted};
	}
	if (phase == SessionPhase::Closed) {
		return {ErrorCode::Closed};
	}
	return phase == SessionPhase::Running ? Status {} : Status {ErrorCode::NotReady};
}

Status ReadStatus(SessionPhase phase) noexcept {
	return phase == SessionPhase::Closed ? Status {} : RunningStatus(phase);
}

Status SetupStatus(SessionPhase phase) noexcept {
	if (phase == SessionPhase::Setup) {
		return {};
	}
	return phase == SessionPhase::Aborted
	           ? Status {ErrorCode::Aborted}
	           : Status {phase == SessionPhase::Closed ? ErrorCode::Closed : ErrorCode::NotReady};
}

uint64_t Elapsed(std::chrono::steady_clock::time_point begin) noexcept {
	return static_cast<uint64_t>(
	    std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now() - begin).count());
}

class SlotReservation {
public:
	SlotReservation(detail::StoreState &store, idx_t index) noexcept : store_(store), index_(index) {
	}
	~SlotReservation() noexcept {
		if (committed_) {
			return;
		}
		auto &store = store_.get();
		std::lock_guard<std::mutex> guard(store.mutex);
		auto &slot = store.slots[index_];
		assert(slot.phase == detail::SlotPhase::Writing);
		slot.phase = detail::SlotPhase::Free;
		slot.stored_size = 0;
		store.free_slots.push_back(index_);
		store.stats.writing_blocks--;
		store.stats.reserved_bytes -= store.stride;
		store.stats.put_errors++;
	}
	void Commit() noexcept {
		committed_ = true;
	}

private:
	std::reference_wrapper<detail::StoreState> store_;
	idx_t index_;
	bool committed_ = false;
};

} // namespace

Session::Session(std::shared_ptr<detail::SessionState> state) noexcept : state_(std::move(state)) {
}
Session::Session(Session &&other) noexcept = default;
Session &Session::operator=(Session &&other) noexcept {
	if (this != &other) {
		Close();
		state_ = std::move(other.state_);
	}
	return *this;
}
Session::~Session() noexcept {
	Close();
}

Result<Session> Session::Open(const SessionConfig &config) {
	auto opened = detail::PlatformWindow::Open(config, BackingKind::Dax);
	if (!opened.Ok()) {
		return Result<Session>::FromError(opened.Error());
	}
	auto state = std::make_shared<detail::SessionState>();
	state->config = config;
	state->window = std::move(opened).TakeValue();
	state->shared_sealed = !config.publisher;
	return Result<Session>::FromValue(Session(std::move(state)));
}

SessionPhase Session::Phase() const noexcept {
	return state_ ? state_->phase.load(std::memory_order_acquire) : SessionPhase::Closed;
}

SessionInfo Session::GetInfo() const {
	return state_ ? state_->window->Info() : SessionInfo {};
}

void Session::Close() noexcept {
	if (!state_) {
		return;
	}
	auto phase = state_->phase.load(std::memory_order_acquire);
	while (phase != SessionPhase::Closed && phase != SessionPhase::Aborted) {
		if (state_->phase.compare_exchange_weak(phase, SessionPhase::Closed, std::memory_order_acq_rel)) {
			return;
		}
	}
}

Result<PrivateBlockStore> Session::OpenPrivateStore(const StoreConfig &config) {
	if (!state_) {
		return Result<PrivateBlockStore>::FromError({ErrorCode::InvalidHandle});
	}
	std::lock_guard<std::mutex> guard(state_->setup_mutex);
	auto status = SetupStatus(Phase());
	if (!status.Ok()) {
		return Result<PrivateBlockStore>::FromError(status);
	}
	if (state_->store_opened) {
		return Result<PrivateBlockStore>::FromError({ErrorCode::AlreadyOpen});
	}
	if (config.max_block_bytes == 0) {
		return Result<PrivateBlockStore>::FromError({ErrorCode::InvalidArgument});
	}
	auto padded = PaddedSize(config.max_block_bytes, CACHE_LINE_SIZE);
	if (!padded.Ok()) {
		return Result<PrivateBlockStore>::FromError(padded.Error());
	}
	const auto count = state_->config.private_range.length / padded.Value();
	if (count == 0) {
		return Result<PrivateBlockStore>::FromError({ErrorCode::UnsupportedSize});
	}
	auto store = std::make_shared<detail::StoreState>();
	store->session = state_;
	store->payload_limit = config.max_block_bytes;
	store->stride = padded.Value();
	store->slots.resize(count);
	store->free_slots.reserve(count);
	for (idx_t index = count; index > 0; index--) {
		store->free_slots.push_back(index - 1);
	}
	store->stats.capacity_blocks = count;
	status = SetupStatus(Phase());
	if (!status.Ok()) {
		return Result<PrivateBlockStore>::FromError(status);
	}
	state_->store_opened = true;
	return Result<PrivateBlockStore>::FromValue(PrivateBlockStore(std::move(store)));
}

Result<SnapshotReader> Session::OpenSnapshotReader(std::string_view expected_file_identity) const {
	if (!state_) {
		return Result<SnapshotReader>::FromError({ErrorCode::InvalidHandle});
	}
	auto status = RunningStatus(Phase());
	if (!status.Ok()) {
		return Result<SnapshotReader>::FromError(status);
	}
	if (!state_->snapshot || state_->snapshot->file_identity != expected_file_identity) {
		return Result<SnapshotReader>::FromError({ErrorCode::IdentityMismatch});
	}
	return Result<SnapshotReader>::FromValue(SnapshotReader(state_));
}

PrivateBlockStore::PrivateBlockStore(std::shared_ptr<detail::StoreState> state) noexcept : state_(std::move(state)) {
}
PrivateBlockStore::PrivateBlockStore(PrivateBlockStore &&other) noexcept = default;
PrivateBlockStore &PrivateBlockStore::operator=(PrivateBlockStore &&other) noexcept = default;
PrivateBlockStore::~PrivateBlockStore() noexcept = default;

StoreStats PrivateBlockStore::GetStats() const {
	if (!state_) {
		return {};
	}
	std::lock_guard<std::mutex> guard(state_->mutex);
	return state_->stats;
}

Result<OwnedBlock> PrivateBlockStore::TryPut(ConstBytes source) {
	if (!state_) {
		return Result<OwnedBlock>::FromError({ErrorCode::InvalidHandle});
	}
	auto &store = *state_;
	auto status = RunningStatus(store.session->phase.load(std::memory_order_acquire));
	if (!status.Ok()) {
		return Result<OwnedBlock>::FromError(status);
	}
	if (source.IsEmpty()) {
		return Result<OwnedBlock>::FromError({ErrorCode::InvalidArgument});
	}
	auto padded = PaddedSize(source.Size(), CACHE_LINE_SIZE);
	idx_t index;
	uint64_t generation;
	{
		std::lock_guard<std::mutex> guard(store.mutex);
		if (source.Size() > store.payload_limit || !padded.Ok()) {
			store.stats.put_unsupported_size++;
			return Result<OwnedBlock>::FromError({ErrorCode::UnsupportedSize});
		}
		if (store.free_slots.empty()) {
			store.stats.put_no_space++;
			return Result<OwnedBlock>::FromError({ErrorCode::NoSpace});
		}
		index = store.free_slots.back();
		auto &slot = store.slots[index];
		if (slot.generation == std::numeric_limits<uint64_t>::max()) {
			store.session->phase.store(SessionPhase::Aborted, std::memory_order_release);
			store.stats.put_errors++;
			return Result<OwnedBlock>::FromError({ErrorCode::Aborted});
		}
		assert(slot.phase == detail::SlotPhase::Free);
		store.free_slots.pop_back();
		slot.phase = detail::SlotPhase::Writing;
		generation = ++slot.generation;
		store.stats.writing_blocks++;
		store.stats.reserved_bytes += store.stride;
		store.stats.peak_reserved_bytes = std::max(store.stats.peak_reserved_bytes, store.stats.reserved_bytes);
	}
	SlotReservation reservation(store, index);
	auto destination =
	    store.session->window->WriteRegion(detail::RegionKind::Private, index * store.stride, padded.Value());
	if (!destination.Ok()) {
		return Result<OwnedBlock>::FromError(destination.Error());
	}
	const auto begin = std::chrono::steady_clock::now();
	status = detail::CopyPadded(source, destination.Value(), store.session->config.copy_mode);
	const auto elapsed = Elapsed(begin);
	if (!status.Ok()) {
		return Result<OwnedBlock>::FromError(status);
	}
	{
		std::lock_guard<std::mutex> guard(store.mutex);
		store.stats.padded_written_bytes += padded.Value();
		store.stats.write_nanoseconds += elapsed;
		status = RunningStatus(store.session->phase.load(std::memory_order_acquire));
		if (status.Ok()) {
			auto &slot = store.slots[index];
			slot.stored_size = source.Size();
			slot.phase = detail::SlotPhase::Live;
			store.stats.writing_blocks--;
			store.stats.live_blocks++;
			store.stats.stored_written_bytes += source.Size();
			reservation.Commit();
		}
	}
	if (!status.Ok()) {
		return Result<OwnedBlock>::FromError(status);
	}
	return Result<OwnedBlock>::FromValue(OwnedBlock(state_, index, generation, source.Size()));
}

OwnedBlock::OwnedBlock() noexcept = default;
OwnedBlock::OwnedBlock(std::shared_ptr<detail::StoreState> state, idx_t slot, uint64_t generation, idx_t size) noexcept
    : state_(std::move(state)), slot_(slot), generation_(generation), size_(size) {
}
OwnedBlock::OwnedBlock(OwnedBlock &&other) noexcept
    : state_(std::move(other.state_)), slot_(other.slot_), generation_(other.generation_), size_(other.size_) {
	other.size_ = 0;
}
OwnedBlock &OwnedBlock::operator=(OwnedBlock &&other) noexcept {
	if (this != &other) {
		Reset();
		state_ = std::move(other.state_);
		slot_ = other.slot_;
		generation_ = other.generation_;
		size_ = other.size_;
		other.size_ = 0;
	}
	return *this;
}
OwnedBlock::~OwnedBlock() noexcept {
	Reset();
}
bool OwnedBlock::Valid() const noexcept {
	return static_cast<bool>(state_);
}
idx_t OwnedBlock::StoredSize() const noexcept {
	return Valid() ? size_ : 0;
}
idx_t OwnedBlock::CapacityCharge() const noexcept {
	return Valid() ? state_->stride : 0;
}
std::optional<DiagnosticKey> OwnedBlock::PeekKey() const noexcept {
	if (!Valid()) {
		return std::nullopt;
	}
	return DiagnosticKey {state_->session->config.run_id, state_->session->config.host_id, 1, slot_, generation_};
}

void OwnedBlock::Reset() noexcept {
	if (!state_) {
		return;
	}
	auto state = std::move(state_);
	std::lock_guard<std::mutex> guard(state->mutex);
	auto &slot = state->slots[slot_];
	assert(slot.phase == detail::SlotPhase::Live && slot.generation == generation_);
	slot.phase = detail::SlotPhase::Free;
	slot.stored_size = 0;
	state->free_slots.push_back(slot_);
	state->stats.live_blocks--;
	state->stats.reserved_bytes -= state->stride;
	size_ = 0;
}

Status OwnedBlock::ReadInto(MutableBytes destination) const {
	if (!state_) {
		return {ErrorCode::InvalidHandle};
	}
	auto status = ReadStatus(state_->session->phase.load(std::memory_order_acquire));
	if (!status.Ok()) {
		return status;
	}
	if (destination.Size() != size_) {
		return {ErrorCode::SizeMismatch};
	}
	{
		std::lock_guard<std::mutex> guard(state_->mutex);
		const auto &slot = state_->slots[slot_];
		if (slot.phase != detail::SlotPhase::Live || slot.generation != generation_) {
			return {ErrorCode::InvalidHandle};
		}
	}
	auto source = state_->session->window->ReadRegion(detail::RegionKind::Private, slot_ * state_->stride, size_);
	if (!source.Ok()) {
		return source.Error();
	}
	const auto begin = std::chrono::steady_clock::now();
	status = detail::CopyOut(source.Value(), destination);
	const auto elapsed = Elapsed(begin);
	{
		std::lock_guard<std::mutex> guard(state_->mutex);
		state_->stats.read_nanoseconds += elapsed;
		if (status.Ok()) {
			state_->stats.stored_read_bytes += size_;
		}
	}
	return status;
}

SnapshotReader::SnapshotReader(std::shared_ptr<detail::SessionState> state) noexcept : state_(std::move(state)) {
}
SnapshotReader::SnapshotReader(SnapshotReader &&other) noexcept = default;
SnapshotReader &SnapshotReader::operator=(SnapshotReader &&other) noexcept = default;
SnapshotReader::~SnapshotReader() noexcept = default;

Result<ReadOutcome> SnapshotReader::ReadInto(idx_t file_offset, MutableBytes destination) const {
	if (!state_) {
		return Result<ReadOutcome>::FromError({ErrorCode::InvalidHandle});
	}
	auto status = ReadStatus(state_->phase.load(std::memory_order_acquire));
	if (!status.Ok()) {
		return Result<ReadOutcome>::FromError(status);
	}
	assert(state_->snapshot);
	const auto &snapshot = *state_->snapshot;
	if (!Contains(snapshot.file_length, file_offset, destination.Size())) {
		return Result<ReadOutcome>::FromError({ErrorCode::OutOfRange});
	}
	if (destination.IsEmpty()) {
		return Result<ReadOutcome>::FromValue(ReadOutcome::Hit);
	}
	const auto end = file_offset + destination.Size();
	auto cursor = file_offset;
	for (const auto &extent : snapshot.extents) {
		const auto extent_end = extent.file_offset + extent.length;
		if (extent_end <= cursor) {
			continue;
		}
		if (extent.file_offset > cursor) {
			return Result<ReadOutcome>::FromValue(ReadOutcome::NotCovered);
		}
		cursor = std::min(end, extent_end);
		if (cursor == end) {
			break;
		}
	}
	if (cursor != end) {
		return Result<ReadOutcome>::FromValue(ReadOutcome::NotCovered);
	}
	cursor = file_offset;
	for (const auto &extent : snapshot.extents) {
		const auto extent_end = extent.file_offset + extent.length;
		if (extent_end <= cursor) {
			continue;
		}
		const auto length = std::min(end, extent_end) - cursor;
		auto source = state_->window->ReadRegion(detail::RegionKind::Shared,
		                                         extent.shared_offset + cursor - extent.file_offset, length);
		if (!source.Ok()) {
			return Result<ReadOutcome>::FromError(source.Error());
		}
		auto target = destination.Subview(cursor - file_offset, length);
		assert(target.Ok());
		status = detail::CopyOut(source.Value(), target.Value());
		if (!status.Ok()) {
			return Result<ReadOutcome>::FromError(status);
		}
		cursor += length;
		if (cursor == end) {
			break;
		}
	}
	return Result<ReadOutcome>::FromValue(ReadOutcome::Hit);
}

} // namespace cxl_dm

namespace cxl_dm {
namespace detail {
namespace {

bool SameManifest(const SnapshotManifest &left, const SnapshotManifest &right) {
	if (left.run_id != right.run_id || left.layout_id != right.layout_id || left.snapshot_id != right.snapshot_id ||
	    left.file_identity != right.file_identity || left.file_length != right.file_length ||
	    left.extents.size() != right.extents.size()) {
		return false;
	}
	for (idx_t index = 0; index < left.extents.size(); index++) {
		const auto &a = left.extents[index];
		const auto &b = right.extents[index];
		if (a.file_offset != b.file_offset || a.shared_offset != b.shared_offset || a.length != b.length ||
		    a.checksum != b.checksum) {
			return false;
		}
	}
	return true;
}

bool Matches(const SessionConfig &config, const SnapshotManifest &manifest, const PhaseNotice &notice) noexcept {
	return config.run_id == manifest.run_id && config.run_id == notice.run_id &&
	       config.layout_id == manifest.layout_id && config.layout_id == notice.layout_id &&
	       manifest.snapshot_id == notice.snapshot_id;
}

idx_t RegionLength(const SessionConfig &config, RegionKind region) noexcept {
	return region == RegionKind::Shared ? config.shared_range.length : config.private_range.length;
}

Status Seal(SessionState &state) {
	if (state.shared_sealed) {
		return {};
	}
	auto bytes = state.window->ReadRegion(RegionKind::Shared, 0, state.config.shared_range.length);
	if (!bytes.Ok()) {
		return bytes.Error();
	}
	auto status = PublishRange(bytes.Value());
	if (!status.Ok()) {
		return status;
	}
	status = state.window->SealShared();
	if (status.Ok()) {
		state.shared_sealed = true;
	}
	return status;
}

Status ValidateManifest(const SessionConfig &config, const SnapshotManifest &manifest) {
	idx_t last_file_end = 0;
	std::vector<ByteRange> shared_ranges;
	shared_ranges.reserve(manifest.extents.size());
	for (const auto &extent : manifest.extents) {
		if (extent.length == 0 || !Contains(manifest.file_length, extent.file_offset, extent.length) ||
		    !Contains(config.shared_range.length, extent.shared_offset, extent.length) ||
		    extent.file_offset < last_file_end) {
			return {ErrorCode::InvalidArgument};
		}
		last_file_end = extent.file_offset + extent.length;
		shared_ranges.push_back({extent.shared_offset, extent.length});
	}
	std::sort(shared_ranges.begin(), shared_ranges.end(),
	          [](const ByteRange &left, const ByteRange &right) { return left.offset < right.offset; });
	idx_t last_shared_end = 0;
	for (const auto &range : shared_ranges) {
		if (range.offset < last_shared_end) {
			return {ErrorCode::InvalidArgument};
		}
		last_shared_end = range.offset + range.length;
	}
	return {};
}

} // namespace

uint64_t Checksum(ConstBytes bytes) noexcept {
	const uint8_t empty = 0;
	const auto &first = bytes.IsEmpty() ? empty : BytesAccess::First(bytes);
	return duckdb_zstd::XXH64(std::addressof(first), bytes.Size(), 0);
}

uint64_t PatternWord(uint64_t seed, idx_t word_index) noexcept {
	return duckdb_zstd::XXH64(std::addressof(word_index), sizeof(word_index), seed);
}

Result<Session> RunBootstrap::OpenMemory(const SessionConfig &config) {
	auto opened = PlatformWindow::Open(config, BackingKind::Memory);
	if (!opened.Ok()) {
		return Result<Session>::FromError(opened.Error());
	}
	auto state = std::make_shared<SessionState>();
	state->config = config;
	state->window = std::move(opened).TakeValue();
	state->shared_sealed = !config.publisher;
	return Result<Session>::FromValue(Session(std::move(state)));
}

Result<Session> RunBootstrap::OpenFile(const SessionConfig &config) {
	auto opened = PlatformWindow::Open(config, BackingKind::File);
	if (!opened.Ok()) {
		return Result<Session>::FromError(opened.Error());
	}
	auto state = std::make_shared<SessionState>();
	state->config = config;
	state->window = std::move(opened).TakeValue();
	state->shared_sealed = !config.publisher;
	return Result<Session>::FromValue(Session(std::move(state)));
}

Status RunBootstrap::CleanPreviousUse(Session &session) {
	if (!session.state_) {
		return {ErrorCode::InvalidHandle};
	}
	auto &state = *session.state_;
	std::lock_guard<std::mutex> guard(state.setup_mutex);
	auto status = SetupStatus(session.Phase());
	return status.Ok() ? state.window->CleanEntireWindow() : status;
}

Status RunBootstrap::WriteRegion(Session &session, RegionKind region, idx_t offset, ConstBytes source) {
	if (!session.state_) {
		return {ErrorCode::InvalidHandle};
	}
	auto &state = *session.state_;
	std::lock_guard<std::mutex> guard(state.setup_mutex);
	auto status = SetupStatus(session.Phase());
	if (!status.Ok()) {
		return status;
	}
	if (region == RegionKind::Shared && state.shared_sealed) {
		return {ErrorCode::NotReady};
	}
	auto target = state.window->WriteRegion(region, offset, source.Size());
	if (!target.Ok()) {
		return target.Error();
	}
	return CopyOut(source, target.Value());
}

Status RunBootstrap::ReadRegion(Session &session, RegionKind region, idx_t offset, MutableBytes destination,
                                bool prepare) {
	if (!session.state_) {
		return {ErrorCode::InvalidHandle};
	}
	auto &state = *session.state_;
	std::lock_guard<std::mutex> guard(state.setup_mutex);
	auto status = SetupStatus(session.Phase());
	if (!status.Ok()) {
		return status;
	}
	auto source = state.window->ReadRegion(region, offset, destination.Size());
	if (!source.Ok()) {
		return source.Error();
	}
	if (prepare) {
		status = PrepareForRead(source.Value());
		if (!status.Ok()) {
			return status;
		}
	}
	return CopyOut(source.Value(), destination);
}

Status RunBootstrap::FillPattern(Session &session, RegionKind region, uint64_t seed) {
	if (!session.state_) {
		return {ErrorCode::InvalidHandle};
	}
	auto &state = *session.state_;
	std::lock_guard<std::mutex> guard(state.setup_mutex);
	auto status = SetupStatus(session.Phase());
	if (!status.Ok()) {
		return status;
	}
	if (region == RegionKind::Shared && state.shared_sealed) {
		return {ErrorCode::NotReady};
	}
	alignas(CACHE_LINE_SIZE) std::array<uint8_t, 64 * KiB> scratch {};
	const auto length = RegionLength(state.config, region);
	for (idx_t offset = 0; offset < length;) {
		status = SetupStatus(session.Phase());
		if (!status.Ok()) {
			return status;
		}
		const auto count = std::min<idx_t>(scratch.size(), length - offset);
		for (idx_t at = 0; at < count; at += sizeof(uint64_t)) {
			const auto word = PatternWord(seed, (offset + at) / sizeof(uint64_t));
			std::memcpy(std::addressof(scratch[at]), std::addressof(word), std::min<idx_t>(sizeof(word), count - at));
		}
		auto target = state.window->WriteRegion(region, offset, count);
		if (!target.Ok()) {
			return target.Error();
		}
		status = CopyOut(ConstBytes::FromFirstByte(scratch.front(), count), target.Value());
		if (!status.Ok()) {
			return status;
		}
		offset += count;
	}
	auto bytes = state.window->ReadRegion(region, 0, length);
	return bytes.Ok() ? PublishRange(bytes.Value()) : bytes.Error();
}

Status RunBootstrap::VerifyPattern(Session &session, RegionKind region, uint64_t seed, bool prepare) {
	if (!session.state_) {
		return {ErrorCode::InvalidHandle};
	}
	auto &state = *session.state_;
	std::lock_guard<std::mutex> guard(state.setup_mutex);
	auto status = SetupStatus(session.Phase());
	if (!status.Ok()) {
		return status;
	}
	const auto length = RegionLength(state.config, region);
	auto bytes = state.window->ReadRegion(region, 0, length);
	if (!bytes.Ok()) {
		return bytes.Error();
	}
	if (prepare) {
		status = PrepareForRead(bytes.Value());
		if (!status.Ok()) {
			return status;
		}
	}
	alignas(CACHE_LINE_SIZE) std::array<uint8_t, 64 * KiB> scratch {};
	for (idx_t offset = 0; offset < length;) {
		status = SetupStatus(session.Phase());
		if (!status.Ok()) {
			return status;
		}
		const auto count = std::min<idx_t>(scratch.size(), length - offset);
		auto source = bytes.Value().Subview(offset, count);
		assert(source.Ok());
		status = CopyOut(source.Value(), MutableBytes::FromFirstByte(scratch.front(), count));
		if (!status.Ok()) {
			return status;
		}
		for (idx_t at = 0; at < count; at += sizeof(uint64_t)) {
			const auto expected = PatternWord(seed, (offset + at) / sizeof(uint64_t));
			if (std::memcmp(std::addressof(scratch[at]), std::addressof(expected),
			                std::min<idx_t>(sizeof(expected), count - at)) != 0) {
				return {ErrorCode::IntegrityError};
			}
		}
		offset += count;
	}
	return {};
}

Status RunBootstrap::SealShared(Session &session) {
	if (!session.state_) {
		return {ErrorCode::InvalidHandle};
	}
	auto &state = *session.state_;
	std::lock_guard<std::mutex> guard(state.setup_mutex);
	auto status = SetupStatus(session.Phase());
	return status.Ok() ? Seal(state) : status;
}

Result<uint64_t> RunBootstrap::ChecksumRegion(Session &session, RegionKind region, idx_t offset, idx_t length,
                                              bool prepare) {
	if (!session.state_) {
		return Result<uint64_t>::FromError({ErrorCode::InvalidHandle});
	}
	auto &state = *session.state_;
	std::lock_guard<std::mutex> guard(state.setup_mutex);
	if (session.Phase() == SessionPhase::Aborted) {
		return Result<uint64_t>::FromError({ErrorCode::Aborted});
	}
	auto bytes = state.window->ReadRegion(region, offset, length);
	if (!bytes.Ok()) {
		return Result<uint64_t>::FromError(bytes.Error());
	}
	if (prepare) {
		auto status = PrepareForRead(bytes.Value());
		if (!status.Ok()) {
			return Result<uint64_t>::FromError(status);
		}
	}
	return Result<uint64_t>::FromValue(Checksum(bytes.Value()));
}

Status RunBootstrap::PrepareSnapshot(Session &session, const SnapshotManifest &manifest, const PhaseNotice &ready) {
	if (!session.state_) {
		return {ErrorCode::InvalidHandle};
	}
	auto &state = *session.state_;
	std::lock_guard<std::mutex> guard(state.setup_mutex);
	const auto phase = session.Phase();
	if (phase == SessionPhase::Aborted) {
		return {ErrorCode::Aborted};
	}
	if (phase == SessionPhase::Closed) {
		return {ErrorCode::Closed};
	}
	if (!Matches(state.config, manifest, ready)) {
		return {ErrorCode::IdentityMismatch};
	}
	if (phase == SessionPhase::Prepared) {
		return state.snapshot && SameManifest(*state.snapshot, manifest) ? Status {}
		                                                                 : Status {ErrorCode::IdentityMismatch};
	}
	if (phase != SessionPhase::Setup) {
		return {ErrorCode::NotReady};
	}
	auto status = ValidateManifest(state.config, manifest);
	if (!status.Ok()) {
		return status;
	}
	status = Seal(state);
	if (!status.Ok()) {
		return status;
	}
	for (const auto &extent : manifest.extents) {
		status = SetupStatus(session.Phase());
		if (!status.Ok()) {
			return status;
		}
		auto bytes = state.window->ReadRegion(RegionKind::Shared, extent.shared_offset, extent.length);
		if (!bytes.Ok()) {
			return bytes.Error();
		}
		status = PrepareForRead(bytes.Value());
		if (!status.Ok()) {
			return status;
		}
		if (Checksum(bytes.Value()) != extent.checksum) {
			state.phase.store(SessionPhase::Aborted, std::memory_order_release);
			return {ErrorCode::IntegrityError};
		}
	}
	state.snapshot.emplace(manifest);
	auto expected = SessionPhase::Setup;
	if (!state.phase.compare_exchange_strong(expected, SessionPhase::Prepared, std::memory_order_acq_rel)) {
		return expected == SessionPhase::Aborted ? Status {ErrorCode::Aborted} : Status {ErrorCode::Closed};
	}
	return {};
}

Status RunBootstrap::AcceptStart(Session &session, const PhaseNotice &start) {
	if (!session.state_) {
		return {ErrorCode::InvalidHandle};
	}
	auto &state = *session.state_;
	std::lock_guard<std::mutex> guard(state.setup_mutex);
	auto phase = session.Phase();
	if (phase == SessionPhase::Aborted || phase == SessionPhase::Closed) {
		return RunningStatus(phase);
	}
	if (!state.snapshot || !Matches(state.config, *state.snapshot, start)) {
		return {ErrorCode::IdentityMismatch};
	}
	if (phase == SessionPhase::Running) {
		return {};
	}
	if (phase != SessionPhase::Prepared) {
		return {ErrorCode::NotReady};
	}
	if (!state.phase.compare_exchange_strong(phase, SessionPhase::Running, std::memory_order_acq_rel)) {
		return RunningStatus(phase);
	}
	return {};
}

void RunBootstrap::Abort(Session &session) noexcept {
	if (session.state_) {
		session.state_->phase.store(SessionPhase::Aborted, std::memory_order_release);
	}
}

} // namespace detail
} // namespace cxl_dm
