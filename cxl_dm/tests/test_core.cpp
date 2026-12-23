#include "catch.hpp"
#include "bootstrap.hpp"
#include <atomic>
#include <limits>
#include <thread>
#include <type_traits>

using namespace cxl_dm;
using namespace cxl_dm::detail;

namespace {

SessionConfig MemoryConfig() {
	SessionConfig config;
	config.run_id = {19, 23};
	config.layout_id = 7;
	config.window.length = 64 * KiB;
	config.shared_range = {0, 16 * KiB};
	config.private_range = {16 * KiB, 48 * KiB};
	return config;
}

SnapshotManifest Prepare(Session &session, const SessionConfig &config) {
	REQUIRE(RunBootstrap::FillPattern(session, RegionKind::Shared, 12345).Ok());
	REQUIRE(RunBootstrap::SealShared(session).Ok());
	auto checksum = RunBootstrap::ChecksumRegion(session, RegionKind::Shared, 0, config.shared_range.length);
	REQUIRE(checksum.Ok());
	SnapshotManifest manifest;
	manifest.run_id = config.run_id;
	manifest.layout_id = config.layout_id;
	manifest.snapshot_id = 42;
	manifest.file_identity = "immutable-test-file";
	manifest.file_length = config.shared_range.length;
	manifest.extents.push_back({0, 0, manifest.file_length, checksum.Value()});
	REQUIRE(RunBootstrap::PrepareSnapshot(session, manifest, {config.run_id, config.layout_id, 42}).Ok());
	return manifest;
}

void Start(Session &session, const SessionConfig &config) {
	Prepare(session, config);
	REQUIRE(RunBootstrap::AcceptStart(session, {config.run_id, config.layout_id, 42}).Ok());
}

} // namespace

TEST_CASE("bounded byte views and move-only results") {
	static_assert(!std::is_copy_constructible<OwnedBlock>::value, "owner is unique");
	static_assert(!std::is_copy_constructible<Result<OwnedBlock>>::value, "result is movable");
	std::vector<uint8_t> bytes {1, 2, 3, 4};
	auto source = ConstBytes::FromVector(bytes);
	REQUIRE(source.Size() == 4);
	REQUIRE(source.Subview(4, 0).Ok());
	REQUIRE_FALSE(source.Subview(4, 1).Ok());
	REQUIRE_FALSE(source.Subview(std::numeric_limits<idx_t>::max(), 2).Ok());
	std::vector<uint8_t> empty;
	REQUIRE(ConstBytes::FromVector(empty).IsEmpty());
	REQUIRE_THROWS(Result<idx_t>::FromError({}));
}

TEST_CASE("configuration rejects overflow overlap and misalignment") {
	auto config = MemoryConfig();
	REQUIRE(ValidateConfig(config, {64 * KiB, 4096}).Ok());
	config.private_range.offset = 0;
	REQUIRE_FALSE(ValidateConfig(config, {64 * KiB, 4096}).Ok());
	config = MemoryConfig();
	config.window.device_offset = std::numeric_limits<idx_t>::max() - 3;
	REQUIRE_FALSE(ValidateConfig(config, {std::numeric_limits<idx_t>::max(), 4096}).Ok());
	config = MemoryConfig();
	config.shared_range.length = 4097;
	REQUIRE_FALSE(ValidateConfig(config, {64 * KiB, 4096}).Ok());
	REQUIRE_FALSE(PaddedSize(std::numeric_limits<idx_t>::max(), 64).Ok());
	REQUIRE_FALSE(PaddedSize(17, 3).Ok());
	REQUIRE(PaddedSize(65, 64).Value() == 128);
}

TEST_CASE("store gates allocation and recovers capacity with unique ownership") {
	const auto config = MemoryConfig();
	auto opened = RunBootstrap::OpenMemory(config);
	REQUIRE(opened.Ok());
	auto session = std::move(opened).TakeValue();
	auto created = session.OpenPrivateStore({4096});
	REQUIRE(created.Ok());
	auto store = std::move(created).TakeValue();
	REQUIRE_FALSE(session.OpenPrivateStore({4096}).Ok());
	std::vector<uint8_t> input(4096, 77);
	REQUIRE(store.TryPut(ConstBytes::FromVector(input)).Error().code == ErrorCode::NotReady);
	REQUIRE_FALSE(session.OpenSnapshotReader("immutable-test-file").Ok());
	Prepare(session, config);
	REQUIRE_FALSE(session.OpenSnapshotReader("immutable-test-file").Ok());
	REQUIRE_FALSE(RunBootstrap::AcceptStart(session, {config.run_id, config.layout_id, 99}).Ok());
	REQUIRE(RunBootstrap::AcceptStart(session, {config.run_id, config.layout_id, 42}).Ok());
	REQUIRE(store.TryPut(ConstBytes::Empty()).Error().code == ErrorCode::InvalidArgument);
	std::vector<uint8_t> too_large(4097);
	REQUIRE(store.TryPut(ConstBytes::FromVector(too_large)).Error().code == ErrorCode::UnsupportedSize);
	std::vector<OwnedBlock> blocks;
	for (idx_t i = 0; i < 12; i++) {
		auto result = store.TryPut(ConstBytes::FromVector(input));
		REQUIRE(result.Ok());
		blocks.push_back(std::move(result).TakeValue());
	}
	REQUIRE(store.GetStats().reserved_bytes == 48 * KiB);
	REQUIRE(store.TryPut(ConstBytes::FromVector(input)).Error().code == ErrorCode::NoSpace);
	const auto key = blocks.back().PeekKey();
	REQUIRE(key.has_value());
	blocks.back().Reset();
	blocks.back().Reset();
	auto replacement = store.TryPut(ConstBytes::FromVector(input));
	REQUIRE(replacement.Ok());
	REQUIRE(replacement.Value().PeekKey()->slot_id == key->slot_id);
	REQUIRE(replacement.Value().PeekKey()->generation > key->generation);
	std::vector<uint8_t> output(4096);
	REQUIRE(replacement.Value().ReadInto(MutableBytes::FromVector(output)).Ok());
	REQUIRE(output == input);
	std::vector<uint8_t> wrong_size(4095, 9);
	REQUIRE(replacement.Value().ReadInto(MutableBytes::FromVector(wrong_size)).code == ErrorCode::SizeMismatch);
	REQUIRE(wrong_size == std::vector<uint8_t>(4095, 9));
	blocks.clear();
	replacement.Value().Reset();
	REQUIRE(store.GetStats().reserved_bytes == 0);
}

TEST_CASE("owners outlive facades and rollback on exception") {
	const auto config = MemoryConfig();
	OwnedBlock survivor;
	{
		auto opened = RunBootstrap::OpenMemory(config);
		REQUIRE(opened.Ok());
		auto session = std::move(opened).TakeValue();
		auto created = session.OpenPrivateStore({4096});
		REQUIRE(created.Ok());
		auto store = std::move(created).TakeValue();
		Start(session, config);
		std::vector<uint8_t> input(65, 33);
		try {
			auto transient = store.TryPut(ConstBytes::FromVector(input));
			REQUIRE(transient.Ok());
			throw std::runtime_error("route registration failure");
		} catch (const std::exception &) {
		}
		REQUIRE(store.GetStats().live_blocks == 0);
		auto result = store.TryPut(ConstBytes::FromVector(input));
		REQUIRE(result.Ok());
		survivor = std::move(result).TakeValue();
		auto same_block = std::ref(survivor);
		survivor = std::move(same_block.get());
		REQUIRE(survivor.Valid());
	}
	std::vector<uint8_t> output(65);
	REQUIRE(survivor.ReadInto(MutableBytes::FromVector(output)).Ok());
	REQUIRE(output == std::vector<uint8_t>(65, 33));
	survivor.Reset();
	REQUIRE_FALSE(survivor.Valid());
	REQUIRE(survivor.StoredSize() == 0);
	REQUIRE(survivor.ReadInto(MutableBytes::FromVector(output)).code == ErrorCode::InvalidHandle);
}

TEST_CASE("sparse snapshot preflights whole request and abort cannot become close") {
	const auto config = MemoryConfig();
	auto opened = RunBootstrap::OpenMemory(config);
	REQUIRE(opened.Ok());
	auto session = std::move(opened).TakeValue();
	REQUIRE(RunBootstrap::FillPattern(session, RegionKind::Shared, 5678).Ok());
	REQUIRE(RunBootstrap::SealShared(session).Ok());
	auto a = RunBootstrap::ChecksumRegion(session, RegionKind::Shared, 0, 4096);
	auto b = RunBootstrap::ChecksumRegion(session, RegionKind::Shared, 4096, 4096);
	REQUIRE(a.Ok());
	REQUIRE(b.Ok());
	SnapshotManifest manifest {
	    config.run_id, config.layout_id, 42, "sparse", 12288, {{0, 0, 4096, a.Value()}, {8192, 4096, 4096, b.Value()}}};
	REQUIRE(RunBootstrap::PrepareSnapshot(session, manifest, {config.run_id, config.layout_id, 42}).Ok());
	REQUIRE(RunBootstrap::PrepareSnapshot(session, manifest, {config.run_id, config.layout_id, 42}).Ok());
	auto changed = manifest;
	changed.extents.front().checksum ^= 1;
	REQUIRE_FALSE(RunBootstrap::PrepareSnapshot(session, changed, {config.run_id, config.layout_id, 42}).Ok());
	REQUIRE(RunBootstrap::AcceptStart(session, {config.run_id, config.layout_id, 42}).Ok());
	REQUIRE_FALSE(session.OpenSnapshotReader("wrong-file").Ok());
	auto reader_result = session.OpenSnapshotReader("sparse");
	REQUIRE(reader_result.Ok());
	auto reader = std::move(reader_result).TakeValue();
	std::vector<uint8_t> output(8192, 0x5a);
	auto miss = reader.ReadInto(0, MutableBytes::FromVector(output));
	REQUIRE(miss.Ok());
	REQUIRE(miss.Value() == ReadOutcome::NotCovered);
	REQUIRE(output == std::vector<uint8_t>(8192, 0x5a));
	REQUIRE(reader.ReadInto(12288, MutableBytes::Empty()).Value() == ReadOutcome::Hit);
	REQUIRE(reader.ReadInto(12289, MutableBytes::Empty()).Error().code == ErrorCode::OutOfRange);
	std::vector<uint8_t> tail(4096);
	REQUIRE(reader.ReadInto(8192, MutableBytes::FromVector(tail)).Value() == ReadOutcome::Hit);
	session.Close();
	REQUIRE(reader.ReadInto(8192, MutableBytes::FromVector(tail)).Ok());
	RunBootstrap::Abort(session);
	session.Close();
	REQUIRE(session.Phase() == SessionPhase::Aborted);
	REQUIRE(reader.ReadInto(4096, MutableBytes::Empty()).Error().code == ErrorCode::Aborted);
	REQUIRE(reader.ReadInto(4096, MutableBytes::FromVector(tail)).Error().code == ErrorCode::Aborted);
}

TEST_CASE("private object concurrency has no slot aliasing") {
	auto config = MemoryConfig();
	auto opened = RunBootstrap::OpenMemory(config);
	REQUIRE(opened.Ok());
	auto session = std::move(opened).TakeValue();
	auto result = session.OpenPrivateStore({4096});
	REQUIRE(result.Ok());
	auto store = std::move(result).TakeValue();
	Start(session, config);
	std::atomic<idx_t> failures {0};
	std::vector<std::thread> threads;
	for (idx_t thread_id = 0; thread_id < 8; thread_id++) {
		threads.emplace_back([&, thread_id] {
			for (idx_t iteration = 0; iteration < 400; iteration++) {
				const auto length = 1 + (iteration * 17 + thread_id) % 4096;
				std::vector<uint8_t> source(length, static_cast<uint8_t>(thread_id * 29 + iteration));
				std::vector<uint8_t> destination(length);
				auto put = store.TryPut(ConstBytes::FromVector(source));
				if (!put.Ok() || !put.Value().ReadInto(MutableBytes::FromVector(destination)).Ok() ||
				    source != destination) {
					failures.fetch_add(1);
				}
			}
		});
	}
	for (auto &thread : threads) {
		thread.join();
	}
	REQUIRE(failures.load() == 0);
	REQUIRE(store.GetStats().reserved_bytes == 0);
	REQUIRE(store.GetStats().live_blocks == 0);
}
