//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/database_read_source.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"

namespace duckdb {

class FileBuffer;

enum class DatabaseReadResult : uint8_t { Hit, NotCovered };

//! An optional copy-out source for explicitly matched, immutable database files.
//! The caller must keep the source data and backing database file immutable for the database lifetime.
class DatabaseReadSource {
public:
	virtual ~DatabaseReadSource() = default;

	//! Match the complete database path; unrelated files must remain unaffected.
	virtual bool Matches(const string &path) const = 0;
	//! Validate the path binding and opened file size before any reads are redirected.
	virtual void Validate(const string &path, idx_t file_size) = 0;
	//! Hit fills the entire buffer, including its header; NotCovered requests the native fallback.
	//! Reads can run concurrently. Errors must throw, and must not be reported as NotCovered.
	virtual DatabaseReadResult Read(FileBuffer &buffer, uint64_t location) = 0;
};

} // namespace duckdb
