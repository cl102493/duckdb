#include "cxl_database_read_source.hpp"
#include "bootstrap.hpp"
#include "duckdb.hpp"
#include "duckdb/main/config.hpp"
#include <chrono>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iostream>
#include <mutex>
#include <thread>
#include <unistd.h>

using cxl_dm::ConstBytes;
using cxl_dm::Session;
using cxl_dm::SessionConfig;
using cxl_dm::detail::Checksum;
using cxl_dm::detail::PhaseNotice;
using cxl_dm::detail::RegionKind;
using cxl_dm::detail::RunBootstrap;
using cxl_dm::detail::SnapshotManifest;
using cxl_dm::duckdb_bridge::CxlDatabaseReadSource;

namespace {

void Require(bool condition, const std::string &message) {
	if (!condition) {
		throw std::runtime_error(message);
	}
}

void CheckStatus(const cxl_dm::Status &status, const std::string &operation) {
	Require(status.Ok(), operation + ": " + std::string(cxl_dm::ErrorName(status.code)));
}

template <class FUNCTION>
void ExpectError(FUNCTION &&function, const std::string &message) {
	try {
		function();
	} catch (const std::exception &error) {
		Require(std::string(error.what()).find(message) != std::string::npos,
		        "expected error containing '" + message + "', got: " + error.what());
		return;
	}
	throw std::runtime_error("expected error containing '" + message + "'");
}

class TemporaryDirectory {
public:
	TemporaryDirectory() {
		path = std::filesystem::temp_directory_path() /
		       ("cxl_duckdb_" + std::to_string(getpid()) + "_" +
		        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
		Require(std::filesystem::create_directory(path), "create temporary directory");
	}
	~TemporaryDirectory() {
		std::error_code error;
		std::filesystem::remove_all(path, error);
	}
	std::filesystem::path path;
};

duckdb::unique_ptr<duckdb::QueryResult> Query(duckdb::Connection &connection, const std::string &sql) {
	auto result = connection.Query(sql);
	result->Complete();
	result->ThrowIfError();
	return result;
}

std::vector<uint8_t> ReadFile(const std::filesystem::path &path) {
	const auto length = std::filesystem::file_size(path);
	std::vector<uint8_t> bytes(length);
	std::ifstream input(path, std::ios::binary);
	input.read(reinterpret_cast<char *>(bytes.data()), static_cast<std::streamsize>(bytes.size()));
	Require(input.good(), "read complete frozen database");
	return bytes;
}

void WriteFile(const std::filesystem::path &path, const std::vector<uint8_t> &bytes) {
	std::ofstream output(path, std::ios::binary | std::ios::trunc);
	output.write(reinterpret_cast<const char *>(bytes.data()), static_cast<std::streamsize>(bytes.size()));
	Require(output.good(), "write fixture file");
}

void CreateDatabase(const std::string &path) {
	duckdb::DuckDB database(path);
	duckdb::Connection connection(database);
	Query(connection, "SET threads=4");
	Query(connection, "CREATE TABLE facts AS SELECT i::BIGINT AS id, (i%97)::INTEGER AS grp, "
	                  "(i*13)::DOUBLE AS measure, CASE WHEN i%11=0 THEN NULL ELSE i*17 END AS nullable_value, "
	                  "repeat('payload-' || i::VARCHAR || ':', 600) AS payload, "
	                  "[i,i+1,NULL] AS vals, {'key':i,'label':'row-'||i::VARCHAR} AS record "
	                  "FROM range(4096) t(i)");
	Query(connection, "CHECKPOINT");
}

class SnapshotFixture {
public:
	SnapshotFixture(const std::vector<uint8_t> &image, const std::filesystem::path &directory, bool file_backing,
	                uint64_t covered_bytes)
	    : config(MakeConfig(image.size(), directory)), session(Open(config, file_backing)) {
		CheckStatus(RunBootstrap::WriteRegion(session, RegionKind::Shared, 0, ConstBytes::FromVector(image)),
		            "publish snapshot bytes");
		CheckStatus(RunBootstrap::SealShared(session), "seal snapshot");
		manifest.run_id = config.run_id;
		manifest.layout_id = config.layout_id;
		manifest.snapshot_id = 43;
		manifest.file_identity = "integration-frozen-image";
		manifest.file_length = image.size();
		if (covered_bytes != 0) {
			auto covered = ConstBytes::FromVector(image).Subview(0, covered_bytes);
			Require(covered.Ok(), "snapshot extent bounds");
			manifest.extents.push_back({0, 0, covered_bytes, Checksum(covered.Value())});
		}
		const PhaseNotice notice {config.run_id, config.layout_id, manifest.snapshot_id};
		CheckStatus(RunBootstrap::PrepareSnapshot(session, manifest, notice), "prepare snapshot");
		CheckStatus(RunBootstrap::AcceptStart(session, notice), "start snapshot");
	}

	duckdb::shared_ptr<CxlDatabaseReadSource> Source(const std::string &path) const {
		return duckdb::make_shared_ptr<CxlDatabaseReadSource>(session, path, manifest.file_length,
		                                                      manifest.file_identity);
	}

	SessionConfig config;
	Session session;
	SnapshotManifest manifest;

private:
	static SessionConfig MakeConfig(uint64_t image_length, const std::filesystem::path &directory) {
		SessionConfig result;
		result.run_id = {37, 41};
		result.layout_id = 7;
		const auto shared_length = (image_length + 4095) / 4096 * 4096;
		result.window.length = shared_length + 4096;
		result.window.device_path = (directory / "snapshot.backing").string();
		result.shared_range = {0, shared_length};
		result.private_range = {shared_length, 4096};
		result.copy_mode = cxl_dm::CopyMode::WriteBack;
		result.lock_dir = (directory / "locks").string();
		return result;
	}

	static Session Open(const SessionConfig &config, bool file_backing) {
		if (file_backing) {
			std::ofstream backing(config.window.device_path, std::ios::binary | std::ios::trunc);
			backing.seekp(static_cast<std::streamoff>(config.window.length - 1));
			backing.put(0);
			Require(backing.good(), "create file-backed window");
		}
		auto opened = file_backing ? RunBootstrap::OpenFile(config) : RunBootstrap::OpenMemory(config);
		Require(opened.Ok(), "open snapshot fixture");
		return std::move(opened).TakeValue();
	}
};

std::vector<std::string> Queries() {
	return {"SELECT count(*),sum(id),sum(measure),sum(nullable_value),sum(length(payload)) FROM facts",
	        "SELECT grp,count(*),sum(id),min(nullable_value),max(nullable_value) FROM facts GROUP BY grp ORDER BY grp",
	        "SELECT id,payload,vals,record,nullable_value FROM facts WHERE id%103=0 ORDER BY id",
	        "SELECT sum(list_extract(vals,2)),sum(record.key),sum(length(record.label)) FROM facts"};
}

std::vector<std::string> Results(const std::string &path,
                                 duckdb::shared_ptr<duckdb::DatabaseReadSource> source = nullptr) {
	duckdb::DBConfig config;
	config.options.access_mode = duckdb::AccessMode::READ_ONLY;
	config.database_read_source = std::move(source);
	duckdb::DuckDB database(path, &config);
	duckdb::Connection connection(database);
	Query(connection, "SET threads=4");
	std::vector<std::string> results;
	for (const auto &sql : Queries()) {
		results.push_back(Query(connection, sql)->ToString());
	}
	return results;
}

void CheckStats(const cxl_dm::duckdb_bridge::ReadSourceStats &stats) {
	Require(stats.read_requests == stats.hit_requests + stats.fallback_requests + stats.failed_requests,
	        "completed read request accounting");
	Require(stats.failed_requests == 0, "successful fixture has no read errors");
	Require(stats.requested_bytes == stats.hit_bytes + stats.fallback_bytes, "completed read byte accounting");
	Require(stats.hit_requests > 0 && stats.hit_bytes > 0, "queries reached snapshot copy-out");
}

void FullCoverage(const std::string &path, const std::vector<uint8_t> &image, const std::vector<std::string> &baseline,
                  bool file_backing) {
	TemporaryDirectory temporary;
	SnapshotFixture fixture(image, temporary.path, file_backing, image.size());
	auto source = fixture.Source(path);
	Require(Results(path, source) == baseline, "full snapshot SQL differs from native SQL");
	const auto stats = source->GetStats();
	CheckStats(stats);
	Require(stats.fallback_requests == 0, "full snapshot unexpectedly fell back");
	Require(source->Matches(
	            (std::filesystem::path(path).parent_path() / "." / std::filesystem::path(path).filename()).string()),
	        "canonical path alias must match");
	Require(!source->Matches(path + ".wal"), "WAL path must not match");
	Require(!source->Matches(path + ".tmp"), "temporary path must not match");
	std::cout << "PASS full_" << (file_backing ? "file" : "memory") << " hit_requests=" << stats.hit_requests
	          << " hit_bytes=" << stats.hit_bytes << '\n';
}

void PartialCoverage(const std::string &path, const std::vector<uint8_t> &image,
                     const std::vector<std::string> &baseline) {
	TemporaryDirectory temporary;
	SnapshotFixture fixture(image, temporary.path, false, 12288);
	auto source = fixture.Source(path);
	Require(Results(path, source) == baseline, "partial snapshot SQL differs from native SQL");
	const auto stats = source->GetStats();
	CheckStats(stats);
	Require(stats.fallback_requests > 0 && stats.fallback_bytes > 0,
	        "partial snapshot did not exercise native fallback");
	std::cout << "PASS partial_coverage hit_requests=" << stats.hit_requests
	          << " fallback_requests=" << stats.fallback_requests << '\n';
}

void BindingAndScope(const std::string &path, const std::vector<uint8_t> &image,
                     const std::vector<std::string> &baseline) {
	TemporaryDirectory temporary;
	SnapshotFixture fixture(image, temporary.path, false, image.size());
	ExpectError([&] { CxlDatabaseReadSource source(fixture.session, path, image.size(), "wrong-identity"); },
	            "IdentityMismatch");
	ExpectError(
	    [&] { CxlDatabaseReadSource source(fixture.session, path, image.size() + 1, fixture.manifest.file_identity); },
	    "size mismatch");
	auto source = fixture.Source(path);
	ExpectError([&] { source->Validate(path, image.size() - 1); }, "size mismatch");
	ExpectError([&] { source->Validate(path + ".tmp", image.size()); }, "path mismatch");
	ExpectError(
	    [&] {
		    duckdb::DBConfig config;
		    config.options.access_mode = duckdb::AccessMode::READ_WRITE;
		    config.database_read_source = source;
		    duckdb::DuckDB database(path, &config);
	    },
	    "opened read-only");
	const auto unrelated = (temporary.path / "unrelated.duckdb").string();
	WriteFile(unrelated, image);
	Require(Results(unrelated, source) == baseline, "unrelated database must use native reads");
	Require(source->GetStats().read_requests == 0, "unrelated database reached snapshot source");
	auto changed = fixture.Source(unrelated);
	const auto replacement = temporary.path / "replacement.duckdb";
	WriteFile(replacement, image);
	std::filesystem::rename(replacement, unrelated);
	ExpectError([&] { Results(unrelated, changed); }, "identity changed");
	const auto with_wal = (temporary.path / "with_wal.duckdb").string();
	WriteFile(with_wal, image);
	auto wal_source = fixture.Source(with_wal);
	WriteFile(with_wal + ".wal", {1});
	ExpectError([&] { Results(with_wal, wal_source); }, "nonempty WAL");
	const auto missing = (temporary.path / "missing.duckdb").string();
	WriteFile(missing, image);
	auto missing_source = fixture.Source(missing);
	std::filesystem::remove(missing);
	WriteFile(missing + ".wal", {17, 23});
	Require(missing_source->Matches(missing), "deleted bound path must remain matched");
	ExpectError(
	    [&] {
		    duckdb::DBConfig config;
		    config.options.access_mode = duckdb::AccessMode::READ_WRITE;
		    config.database_read_source = missing_source;
		    duckdb::DuckDB database(missing, &config);
	    },
	    "opened read-only");
	Require(!std::filesystem::exists(missing), "rejected write open must not create missing database");
	Require(ReadFile(missing + ".wal") == std::vector<uint8_t>({17, 23}),
	        "rejected write open must preserve orphan WAL");
	const auto alias = temporary.path / "alias.duckdb";
	std::filesystem::create_symlink(path, alias);
	auto alias_source = fixture.Source(alias.string());
	std::filesystem::remove(alias);
	std::filesystem::create_symlink(unrelated, alias);
	Require(alias_source->Matches(alias.string()), "retargeted bound alias must remain matched");
	ExpectError([&] { alias_source->Validate(alias.string(), image.size()); }, "path identity changed");
	std::cout << "PASS identity_size_path_write_and_wal_rejection\n";
}

void Lifetime(const std::string &path, const std::vector<uint8_t> &image, const std::vector<std::string> &baseline) {
	TemporaryDirectory temporary;
	{
		SnapshotFixture fixture(image, temporary.path, false, image.size());
		auto source = fixture.Source(path);
		fixture.session.Close();
		Require(Results(path, source) == baseline, "existing reader must survive session close");
		ExpectError([&] { fixture.Source(path); }, "Closed");
		CheckStats(source->GetStats());
	}
	{
		SnapshotFixture fixture(image, temporary.path, false, image.size());
		auto source = fixture.Source(path);
		RunBootstrap::Abort(fixture.session);
		ExpectError([&] { Results(path, source); }, "Aborted");
		Require(source->GetStats().failed_requests > 0, "aborted reads must be counted as errors");
		Require(source->GetStats().fallback_requests == 0, "aborted read must never fall back");
	}
	std::cout << "PASS close_and_abort_lifetime\n";
}

void NativeChecksum(const std::string &path, std::vector<uint8_t> image) {
	TemporaryDirectory temporary;
	image.front() ^= 1;
	SnapshotFixture fixture(image, temporary.path, false, image.size());
	auto source = fixture.Source(path);
	ExpectError([&] { Results(path, source); }, "computed checksum");
	Require(source->GetStats().hit_requests > 0, "corrupt bytes must first traverse snapshot source");
	Require(source->GetStats().fallback_requests == 0, "native checksum error must not trigger fallback");
	std::cout << "PASS native_checksum_rejects_transport_valid_corruption\n";
}

void ConcurrentReads(const std::string &path, const std::vector<uint8_t> &image,
                     const std::vector<std::string> &baseline) {
	TemporaryDirectory temporary;
	SnapshotFixture fixture(image, temporary.path, false, image.size());
	auto source = fixture.Source(path);
	std::mutex error_mutex;
	std::string error;
	std::vector<std::thread> threads;
	for (uint32_t index = 0; index < 4; index++) {
		threads.emplace_back([&] {
			try {
				Require(Results(path, source) == baseline, "concurrent SQL differs from native SQL");
			} catch (const std::exception &failure) {
				std::lock_guard<std::mutex> guard(error_mutex);
				error = failure.what();
			}
		});
	}
	for (auto &thread : threads) {
		thread.join();
	}
	Require(error.empty(), error);
	CheckStats(source->GetStats());
	Require(source->GetStats().fallback_requests == 0, "concurrent full snapshot unexpectedly fell back");
	std::cout << "PASS concurrent_sql_reads\n";
}

} // namespace

int main() {
	try {
		TemporaryDirectory temporary;
		const auto path = (temporary.path / "frozen.duckdb").string();
		CreateDatabase(path);
		Require(!std::filesystem::exists(path + ".wal"), "frozen fixture must not have a WAL");
		const auto image = ReadFile(path);
		Require(image.size() > 12288, "fixture must include data blocks");
		const auto baseline = Results(path);
		FullCoverage(path, image, baseline, false);
		FullCoverage(path, image, baseline, true);
		PartialCoverage(path, image, baseline);
		BindingAndScope(path, image, baseline);
		Lifetime(path, image, baseline);
		NativeChecksum(path, image);
		ConcurrentReads(path, image, baseline);
		std::cout << "PASS all DuckDB snapshot integration checks, frozen_bytes=" << image.size() << '\n';
		return 0;
	} catch (const std::exception &error) {
		std::cerr << "FAIL " << error.what() << '\n';
		return 1;
	}
}
