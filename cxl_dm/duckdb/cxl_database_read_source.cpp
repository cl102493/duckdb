#include "cxl_database_read_source.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/file_buffer.hpp"
#include <cerrno>
#include <chrono>
#include <filesystem>
#include <sys/stat.h>

namespace cxl_dm {
namespace duckdb_bridge {
namespace {

std::string AbsolutePath(const std::string &path) {
	std::error_code error;
	auto absolute = std::filesystem::absolute(path, error);
	if (error) {
		throw duckdb::IOException("CXL snapshot cannot resolve absolute path '%s': %s", path, error.message());
	}
	return absolute.lexically_normal().string();
}

std::string CanonicalPath(const std::string &path) {
	std::error_code error;
	auto canonical = std::filesystem::canonical(path, error);
	if (error) {
		throw duckdb::IOException("CXL snapshot cannot resolve database path '%s': %s", path, error.message());
	}
	return canonical.string();
}

[[noreturn]] void ThrowStatus(const char *operation, const Status &status) {
	throw duckdb::IOException("CXL snapshot %s failed: %s (errno=%d)", operation, std::string(ErrorName(status.code)),
	                          status.native_errno);
}

} // namespace

CxlDatabaseReadSource::LocalFileIdentity CxlDatabaseReadSource::InspectFile(const std::string &path) {
	struct stat info {};
	if (stat(path.c_str(), &info) != 0) {
		throw duckdb::IOException("CXL snapshot cannot stat database path '%s' (errno=%d)", path, errno);
	}
	if (!S_ISREG(info.st_mode) || info.st_size < 0) {
		throw duckdb::IOException("CXL snapshot requires a regular database file");
	}
	return {static_cast<uint64_t>(info.st_dev),
	        static_cast<uint64_t>(info.st_ino),
	        static_cast<uint64_t>(info.st_size),
	        info.st_mtim.tv_sec,
	        info.st_mtim.tv_nsec,
	        info.st_ctim.tv_sec,
	        info.st_ctim.tv_nsec};
}

SnapshotReader CxlDatabaseReadSource::OpenReader(const Session &session, const std::string &identity) {
	auto opened = session.OpenSnapshotReader(identity);
	if (!opened.Ok()) {
		ThrowStatus("open reader", opened.Error());
	}
	return std::move(opened).TakeValue();
}

CxlDatabaseReadSource::CxlDatabaseReadSource(const Session &session, std::string path, idx_t file_length,
                                             const std::string &identity)
    : bound_path(AbsolutePath(path)), database_path(CanonicalPath(path)), expected_file_length(file_length),
      local_identity(InspectFile(database_path)), reader(OpenReader(session, identity)) {
	Validate(database_path, local_identity.length);
}

bool CxlDatabaseReadSource::Matches(const duckdb::string &path) const {
	std::error_code error;
	auto absolute = std::filesystem::absolute(path, error);
	if (!error) {
		const auto normalized = absolute.lexically_normal().string();
		if (normalized == bound_path || normalized == database_path) {
			return true;
		}
	}
	auto canonical = std::filesystem::canonical(path, error);
	return !error && canonical.string() == database_path;
}

void CxlDatabaseReadSource::Validate(const duckdb::string &path, duckdb::idx_t file_size) {
	if (!Matches(path)) {
		throw duckdb::IOException("CXL snapshot database path mismatch");
	}
	if (CanonicalPath(path) != database_path) {
		throw duckdb::IOException("CXL snapshot database path identity changed after binding");
	}
	const auto current = InspectFile(database_path);
	if (file_size != expected_file_length || current.length != expected_file_length) {
		throw duckdb::IOException("CXL snapshot database size mismatch: expected %llu, opened %llu, path %llu",
		                          expected_file_length, file_size, current.length);
	}
	if (current.device != local_identity.device || current.inode != local_identity.inode ||
	    current.modified_seconds != local_identity.modified_seconds ||
	    current.modified_nanoseconds != local_identity.modified_nanoseconds ||
	    current.changed_seconds != local_identity.changed_seconds ||
	    current.changed_nanoseconds != local_identity.changed_nanoseconds) {
		throw duckdb::IOException("CXL snapshot local file identity changed after binding");
	}
}

duckdb::DatabaseReadResult CxlDatabaseReadSource::Read(duckdb::FileBuffer &buffer, uint64_t location) {
	const auto length = buffer.AllocSize();
	read_requests.fetch_add(1, std::memory_order_relaxed);
	requested_bytes.fetch_add(length, std::memory_order_relaxed);
	if (!buffer.OwnsInternalBuffer() || (length != 0 && !buffer.InternalBuffer())) {
		failed_requests.fetch_add(1, std::memory_order_relaxed);
		throw duckdb::IOException("CXL snapshot copy-out requires an owned FileBuffer");
	}
	auto destination =
	    length == 0 ? MutableBytes::Empty() : MutableBytes::FromFirstByte(*buffer.InternalBuffer(), length);
	const auto started = std::chrono::steady_clock::now();
	auto outcome = reader.ReadInto(location, destination);
	if (!outcome.Ok()) {
		failed_requests.fetch_add(1, std::memory_order_relaxed);
		ThrowStatus("read", outcome.Error());
	}
	if (outcome.Value() == ReadOutcome::NotCovered) {
		fallback_requests.fetch_add(1, std::memory_order_relaxed);
		fallback_bytes.fetch_add(length, std::memory_order_relaxed);
		return duckdb::DatabaseReadResult::NotCovered;
	}
	const auto elapsed = std::chrono::steady_clock::now() - started;
	copy_time_ns.fetch_add(std::chrono::duration_cast<std::chrono::nanoseconds>(elapsed).count(),
	                       std::memory_order_relaxed);
	hit_requests.fetch_add(1, std::memory_order_relaxed);
	hit_bytes.fetch_add(length, std::memory_order_relaxed);
	return duckdb::DatabaseReadResult::Hit;
}

ReadSourceStats CxlDatabaseReadSource::GetStats() const noexcept {
	return {read_requests.load(std::memory_order_relaxed),     requested_bytes.load(std::memory_order_relaxed),
	        hit_requests.load(std::memory_order_relaxed),      hit_bytes.load(std::memory_order_relaxed),
	        fallback_requests.load(std::memory_order_relaxed), fallback_bytes.load(std::memory_order_relaxed),
	        failed_requests.load(std::memory_order_relaxed),   copy_time_ns.load(std::memory_order_relaxed)};
}

const std::string &CxlDatabaseReadSource::DatabasePath() const noexcept {
	return database_path;
}

} // namespace duckdb_bridge
} // namespace cxl_dm
