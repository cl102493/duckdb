#include "bootstrap.hpp"
#include "catch.hpp"

using namespace cxl_dm;
using namespace cxl_dm::detail;

namespace {

SessionConfig BootstrapConfig() {
	SessionConfig config;
	config.run_id = {103, 107};
	config.layout_id = 11;
	config.window.length = 64 * KiB;
	config.shared_range = {0, 16 * KiB};
	config.private_range = {16 * KiB, 48 * KiB};
	return config;
}

Session OpenBootstrapSession(const SessionConfig &config) {
	auto opened = RunBootstrap::OpenMemory(config);
	REQUIRE(opened.Ok());
	return std::move(opened).TakeValue();
}

SnapshotManifest PublishTestSnapshot(Session &session, const SessionConfig &config) {
	REQUIRE(RunBootstrap::FillPattern(session, RegionKind::Shared, 991).Ok());
	REQUIRE(RunBootstrap::SealShared(session).Ok());
	auto checksum = RunBootstrap::ChecksumRegion(session, RegionKind::Shared, 0, config.shared_range.length);
	REQUIRE(checksum.Ok());
	return {config.run_id,        config.layout_id,           29,
	        "bootstrap-snapshot", config.shared_range.length, {{0, 0, config.shared_range.length, checksum.Value()}}};
}

PhaseNotice NoticeFor(const SnapshotManifest &manifest) {
	return {manifest.run_id, manifest.layout_id, manifest.snapshot_id};
}

} // namespace

TEST_CASE("snapshot corruption aborts preparation and cannot be reopened by close") {
	const auto config = BootstrapConfig();
	auto session = OpenBootstrapSession(config);
	auto created = session.OpenPrivateStore({4096});
	REQUIRE(created.Ok());
	auto store = std::move(created).TakeValue();
	const auto original = PublishTestSnapshot(session, config);
	auto corrupt = original;
	corrupt.extents.front().checksum ^= 1;
	REQUIRE(RunBootstrap::PrepareSnapshot(session, corrupt, NoticeFor(corrupt)).code == ErrorCode::IntegrityError);
	REQUIRE(session.Phase() == SessionPhase::Aborted);
	session.Close();
	REQUIRE(session.Phase() == SessionPhase::Aborted);
	REQUIRE(RunBootstrap::PrepareSnapshot(session, original, NoticeFor(original)).code == ErrorCode::Aborted);
	REQUIRE(RunBootstrap::AcceptStart(session, NoticeFor(original)).code == ErrorCode::Aborted);
	REQUIRE(session.OpenSnapshotReader(original.file_identity).Error().code == ErrorCode::Aborted);
	std::vector<uint8_t> source(64, 7);
	REQUIRE(store.TryPut(ConstBytes::FromVector(source)).Error().code == ErrorCode::Aborted);
	REQUIRE(RunBootstrap::WriteRegion(session, RegionKind::Private, 0, ConstBytes::FromVector(source)).code ==
	        ErrorCode::Aborted);
	REQUIRE(store.GetStats().reserved_bytes == 0);
}

TEST_CASE("publisher notice and manifest identities must match the configured run") {
	const auto config = BootstrapConfig();
	auto session = OpenBootstrapSession(config);
	const auto original = PublishTestSnapshot(session, config);
	auto manifest = original;
	auto notice = NoticeFor(original);
	SECTION("manifest run") {
		manifest.run_id.lo++;
	}
	SECTION("manifest layout") {
		manifest.layout_id++;
	}
	SECTION("notice run") {
		notice.run_id.hi++;
	}
	SECTION("notice layout") {
		notice.layout_id++;
	}
	SECTION("notice snapshot") {
		notice.snapshot_id++;
	}
	REQUIRE(RunBootstrap::PrepareSnapshot(session, manifest, notice).code == ErrorCode::IdentityMismatch);
	REQUIRE(session.Phase() == SessionPhase::Setup);
	REQUIRE(RunBootstrap::PrepareSnapshot(session, original, NoticeFor(original)).Ok());
	REQUIRE(session.Phase() == SessionPhase::Prepared);
}

TEST_CASE("start notice cannot select a different prepared run layout or snapshot") {
	const auto config = BootstrapConfig();
	auto session = OpenBootstrapSession(config);
	const auto manifest = PublishTestSnapshot(session, config);
	REQUIRE(RunBootstrap::PrepareSnapshot(session, manifest, NoticeFor(manifest)).Ok());
	auto wrong_start = NoticeFor(manifest);
	SECTION("run") {
		wrong_start.run_id.lo++;
	}
	SECTION("layout") {
		wrong_start.layout_id++;
	}
	SECTION("snapshot") {
		wrong_start.snapshot_id++;
	}
	REQUIRE(RunBootstrap::AcceptStart(session, wrong_start).code == ErrorCode::IdentityMismatch);
	REQUIRE(session.Phase() == SessionPhase::Prepared);
	REQUIRE(session.OpenSnapshotReader(manifest.file_identity).Error().code == ErrorCode::NotReady);
	REQUIRE(RunBootstrap::AcceptStart(session, NoticeFor(manifest)).Ok());
	REQUIRE(session.Phase() == SessionPhase::Running);
	REQUIRE(RunBootstrap::AcceptStart(session, NoticeFor(manifest)).Ok());
	REQUIRE(RunBootstrap::AcceptStart(session, wrong_start).code == ErrorCode::IdentityMismatch);
}

TEST_CASE("prepared retry compares complete manifest rather than only version identifiers") {
	const auto config = BootstrapConfig();
	auto session = OpenBootstrapSession(config);
	const auto original = PublishTestSnapshot(session, config);
	REQUIRE(RunBootstrap::PrepareSnapshot(session, original, NoticeFor(original)).Ok());
	REQUIRE(RunBootstrap::PrepareSnapshot(session, original, NoticeFor(original)).Ok());
	auto changed = original;
	SECTION("file identity") {
		changed.file_identity = "different-file-same-version";
	}
	SECTION("file length") {
		changed.file_length++;
	}
	SECTION("extent file offset") {
		changed.extents.front().file_offset++;
	}
	SECTION("extent shared offset") {
		changed.extents.front().shared_offset++;
	}
	SECTION("extent length") {
		changed.extents.front().length--;
	}
	SECTION("extent checksum") {
		changed.extents.front().checksum ^= 1;
	}
	SECTION("extent count") {
		changed.extents.clear();
	}
	REQUIRE(RunBootstrap::PrepareSnapshot(session, changed, NoticeFor(changed)).code == ErrorCode::IdentityMismatch);
	REQUIRE(session.Phase() == SessionPhase::Prepared);
	REQUIRE(RunBootstrap::PrepareSnapshot(session, original, NoticeFor(original)).Ok());
	REQUIRE(RunBootstrap::AcceptStart(session, NoticeFor(original)).Ok());
	auto reader = session.OpenSnapshotReader(original.file_identity);
	REQUIRE(reader.Ok());
	std::vector<uint8_t> bytes(original.file_length);
	REQUIRE(reader.Value().ReadInto(0, MutableBytes::FromVector(bytes)).Value() == ReadOutcome::Hit);
	REQUIRE(Checksum(ConstBytes::FromVector(bytes)) == original.extents.front().checksum);
}

TEST_CASE("nonpublisher cannot modify shared bytes but owns its private region") {
	auto config = BootstrapConfig();
	config.publisher = false;
	auto session = OpenBootstrapSession(config);
	auto before = RunBootstrap::ChecksumRegion(session, RegionKind::Shared, 0, config.shared_range.length);
	REQUIRE(before.Ok());
	std::vector<uint8_t> input(65, 201);
	REQUIRE(RunBootstrap::WriteRegion(session, RegionKind::Shared, 0, ConstBytes::FromVector(input)).code ==
	        ErrorCode::NotReady);
	REQUIRE(RunBootstrap::FillPattern(session, RegionKind::Shared, 777).code == ErrorCode::NotReady);
	REQUIRE(RunBootstrap::SealShared(session).Ok());
	auto after = RunBootstrap::ChecksumRegion(session, RegionKind::Shared, 0, config.shared_range.length);
	REQUIRE(after.Ok());
	REQUIRE(after.Value() == before.Value());
	REQUIRE(RunBootstrap::WriteRegion(session, RegionKind::Private, 0, ConstBytes::FromVector(input)).Ok());
	std::vector<uint8_t> output(input.size());
	REQUIRE(RunBootstrap::ReadRegion(session, RegionKind::Private, 0, MutableBytes::FromVector(output)).Ok());
	REQUIRE(output == input);
}

TEST_CASE("failed store creation is retryable but successful creation remains unique") {
	const auto config = BootstrapConfig();
	auto session = OpenBootstrapSession(config);
	REQUIRE(session.OpenPrivateStore({0}).Error().code == ErrorCode::InvalidArgument);
	REQUIRE(session.OpenPrivateStore({config.private_range.length + 1}).Error().code == ErrorCode::UnsupportedSize);
	{
		auto opened = session.OpenPrivateStore({4096});
		REQUIRE(opened.Ok());
		REQUIRE(opened.Value().GetStats().capacity_blocks == 12);
		REQUIRE(session.OpenPrivateStore({2048}).Error().code == ErrorCode::AlreadyOpen);
	}
	REQUIRE(session.OpenPrivateStore({4096}).Error().code == ErrorCode::AlreadyOpen);
	REQUIRE(session.Phase() == SessionPhase::Setup);
}
