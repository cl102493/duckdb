#include "catch.hpp"
#include "bootstrap.hpp"
#include <chrono>
#include <filesystem>
#include <fstream>
#include <sys/mman.h>
#include <sys/wait.h>
#include <unistd.h>

using namespace cxl_dm;
using namespace cxl_dm::detail;

namespace {

struct MappingDeleter {
	idx_t length;
	void operator()(uint8_t *address) const noexcept {
		if (static_cast<void *>(address) != MAP_FAILED) {
			munmap(address, length);
		}
	}
};

class TemporaryDirectory {
public:
	TemporaryDirectory() {
		path = std::filesystem::temp_directory_path() /
		       ("cxl_dm_" + std::to_string(getpid()) + "_" +
		        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
		if (!std::filesystem::create_directory(path)) {
			throw std::runtime_error("temporary directory already exists");
		}
	}
	~TemporaryDirectory() {
		std::error_code error;
		std::filesystem::remove_all(path, error);
	}
	std::filesystem::path path;
};

SessionConfig FileConfig(const TemporaryDirectory &temporary) {
	SessionConfig config;
	config.run_id = {5, 9};
	config.layout_id = 4;
	config.window.device_path = (temporary.path / "backing").string();
	config.window.length = 64 * KiB;
	config.shared_range = {0, 16 * KiB};
	config.private_range = {16 * KiB, 48 * KiB};
	config.lock_dir = (temporary.path / "locks").string();
	return config;
}

void CreateBacking(const SessionConfig &config) {
	std::ofstream file(config.window.device_path, std::ios::binary);
	file.seekp(256 * KiB - 1);
	file.put(0);
	REQUIRE(file.good());
}

} // namespace

TEST_CASE("copy paths handle unaligned sources tails and padding") {
	for (const auto mode : {CopyMode::WriteBack, CopyMode::NonTemporal}) {
		if (mode == CopyMode::NonTemporal && !SupportsNonTemporal()) {
			continue;
		}
		for (idx_t length : {1ULL, 7ULL, 8ULL, 63ULL, 64ULL, 65ULL, 4096ULL}) {
			std::vector<uint8_t> source(length + 1, 0x37);
			alignas(64) std::array<uint8_t, 4160> destination;
			destination.fill(0xa5);
			auto source_view = ConstBytes::FromVector(source).Subview(1, length);
			auto padded = PaddedSize(length, 64);
			REQUIRE(source_view.Ok());
			REQUIRE(padded.Ok());
			auto destination_view = MutableBytes::FromArray(destination).Subview(0, padded.Value());
			REQUIRE(destination_view.Ok());
			REQUIRE(CopyPadded(source_view.Value(), destination_view.Value(), mode).Ok());
			for (idx_t i = 0; i < length; i++) {
				REQUIRE(destination[i] == 0x37);
			}
			for (idx_t i = length; i < padded.Value(); i++) {
				REQUIRE(destination[i] == 0);
			}
			REQUIRE(destination[padded.Value()] == 0xa5);
		}
	}
}

TEST_CASE("non temporal tail never reads beyond source mapping") {
	if (!SupportsNonTemporal()) {
		return;
	}
	const auto page_size = static_cast<idx_t>(sysconf(_SC_PAGESIZE));
	auto mapping = std::unique_ptr<uint8_t[], MappingDeleter>(
	    static_cast<uint8_t *>(
	        mmap(nullptr, 2 * page_size, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0)),
	    MappingDeleter {2 * page_size});
	REQUIRE(static_cast<void *>(mapping.get()) != MAP_FAILED);
	REQUIRE(mprotect(mapping.get() + page_size, page_size, PROT_NONE) == 0);
	alignas(64) std::array<uint8_t, 128> destination {};
	for (idx_t length : {1ULL, 7ULL, 63ULL, 65ULL}) {
		for (idx_t i = 0; i < length; i++) {
			mapping[page_size - length + i] = 0x66;
		}
		const auto input = ConstBytes::FromFirstByte(mapping[page_size - length], length);
		auto output = MutableBytes::FromArray(destination).Subview(0, PaddedSize(length, 64).Value());
		REQUIRE(CopyPadded(input, output.Value(), CopyMode::NonTemporal).Ok());
		for (idx_t i = 0; i < length; i++) {
			REQUIRE(destination[i] == 0x66);
		}
	}
}

TEST_CASE("file mappings enforce overlapping OFD ranges and correct backend identity") {
	TemporaryDirectory temporary;
	auto config = FileConfig(temporary);
	CreateBacking(config);
	auto opened = RunBootstrap::OpenFile(config);
	REQUIRE(opened.Ok());
	auto session = std::move(opened).TakeValue();
	REQUIRE(session.GetInfo().backing == BackingKind::File);
	REQUIRE(RunBootstrap::CleanPreviousUse(session).Ok());
	auto duplicate = RunBootstrap::OpenFile(config);
	REQUIRE_FALSE(duplicate.Ok());
	REQUIRE(duplicate.Error().code == ErrorCode::Busy);
	auto overlap = config;
	overlap.window.device_offset = 32 * KiB;
	REQUIRE(RunBootstrap::OpenFile(overlap).Error().code == ErrorCode::Busy);
	auto disjoint = config;
	disjoint.window.device_offset = 128 * KiB;
	REQUIRE(RunBootstrap::OpenFile(disjoint).Ok());
	REQUIRE_FALSE(Session::Open(config).Ok());
	auto child = fork();
	REQUIRE(child >= 0);
	if (child == 0) {
		auto result = RunBootstrap::OpenFile(config);
		_exit(!result.Ok() && result.Error().code == ErrorCode::Busy ? 0 : 1);
	}
	int32_t status = 0;
	REQUIRE(waitpid(child, &status, 0) == child);
	REQUIRE(WIFEXITED(status));
	REQUIRE(WEXITSTATUS(status) == 0);
}

TEST_CASE("mapping lease lasts until final owner reset") {
	TemporaryDirectory temporary;
	const auto config = FileConfig(temporary);
	CreateBacking(config);
	OwnedBlock survivor;
	{
		auto opened = RunBootstrap::OpenFile(config);
		REQUIRE(opened.Ok());
		auto session = std::move(opened).TakeValue();
		auto store_result = session.OpenPrivateStore({4096});
		REQUIRE(store_result.Ok());
		auto store = std::move(store_result).TakeValue();
		REQUIRE(RunBootstrap::SealShared(session).Ok());
		SnapshotManifest manifest {config.run_id, config.layout_id, 1, "empty", 0, {}};
		REQUIRE(RunBootstrap::PrepareSnapshot(session, manifest, {config.run_id, config.layout_id, 1}).Ok());
		REQUIRE(RunBootstrap::AcceptStart(session, {config.run_id, config.layout_id, 1}).Ok());
		std::vector<uint8_t> input(65, 19);
		auto put = store.TryPut(ConstBytes::FromVector(input));
		REQUIRE(put.Ok());
		survivor = std::move(put).TakeValue();
	}
	REQUIRE(RunBootstrap::OpenFile(config).Error().code == ErrorCode::Busy);
	std::vector<uint8_t> output(65);
	REQUIRE(survivor.ReadInto(MutableBytes::FromVector(output)).Ok());
	REQUIRE(output == std::vector<uint8_t>(65, 19));
	survivor.Reset();
	REQUIRE(RunBootstrap::OpenFile(config).Ok());
}
