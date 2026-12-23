#pragma once

#include "cxl_dm/session.hpp"
#include "duckdb/storage/database_read_source.hpp"
#include <atomic>
#include <string>

namespace cxl_dm {
namespace duckdb_bridge {

struct ReadSourceStats {
	uint64_t read_requests = 0;
	uint64_t requested_bytes = 0;
	uint64_t hit_requests = 0;
	uint64_t hit_bytes = 0;
	uint64_t fallback_requests = 0;
	uint64_t fallback_bytes = 0;
	uint64_t failed_requests = 0;
	uint64_t copy_time_ns = 0;
};

// The caller must freeze the local file and verify its content against the published snapshot.
class CxlDatabaseReadSource final : public duckdb::DatabaseReadSource {
public:
	CxlDatabaseReadSource(const Session &session, std::string database_path, idx_t expected_file_length,
	                      const std::string &expected_file_identity);

	bool Matches(const duckdb::string &path) const override;
	void Validate(const duckdb::string &path, duckdb::idx_t file_size) override;
	duckdb::DatabaseReadResult Read(duckdb::FileBuffer &buffer, uint64_t location) override;
	// Counters are exact after readers finish; an in-flight sample is not an atomic transaction.
	ReadSourceStats GetStats() const noexcept;
	const std::string &DatabasePath() const noexcept;

private:
	struct LocalFileIdentity {
		uint64_t device = 0;
		uint64_t inode = 0;
		uint64_t length = 0;
		int64_t modified_seconds = 0;
		int64_t modified_nanoseconds = 0;
		int64_t changed_seconds = 0;
		int64_t changed_nanoseconds = 0;
	};
	static LocalFileIdentity InspectFile(const std::string &path);
	static SnapshotReader OpenReader(const Session &session, const std::string &identity);

private:
	const std::string bound_path;
	const std::string database_path;
	const idx_t expected_file_length;
	const LocalFileIdentity local_identity;
	SnapshotReader reader;
	std::atomic<uint64_t> read_requests {0};
	std::atomic<uint64_t> requested_bytes {0};
	std::atomic<uint64_t> hit_requests {0};
	std::atomic<uint64_t> hit_bytes {0};
	std::atomic<uint64_t> fallback_requests {0};
	std::atomic<uint64_t> fallback_bytes {0};
	std::atomic<uint64_t> failed_requests {0};
	std::atomic<uint64_t> copy_time_ns {0};
};

} // namespace duckdb_bridge
} // namespace cxl_dm
