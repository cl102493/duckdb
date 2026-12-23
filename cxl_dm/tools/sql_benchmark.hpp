#pragma once

#include "cxl_dm/session.hpp"
#include <memory>
#include <string>

namespace cxl_dm {

struct SqlBenchmarkOptions {
	std::string database_path;
	std::string sql_file;
	std::string memory_limit = "128MB";
	idx_t threads = 4;
	double duration_seconds = 5;
	idx_t snapshot_length = 0;
	uint64_t snapshot_checksum = 0;
	bool native_read = false;
};

class SqlBenchmark {
public:
	SqlBenchmark(Session &session, const SqlBenchmarkOptions &options);
	~SqlBenchmark();
	void Go();
	void Finish();
	std::string Verify();

private:
	struct State;
	std::unique_ptr<State> state;
};

} // namespace cxl_dm
