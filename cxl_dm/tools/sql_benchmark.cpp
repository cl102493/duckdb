#include "sql_benchmark.hpp"
#include "cxl_database_read_source.hpp"
#include "duckdb.hpp"
#include "duckdb/main/config.hpp"
#include "zstd/common/xxhash.hpp"

#include <atomic>
#include <chrono>
#include <fstream>
#include <iomanip>
#include <mutex>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <thread>

namespace cxl_dm {
namespace {
using Clock = std::chrono::steady_clock;

uint64_t MonotonicNs() {
	return std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now().time_since_epoch()).count();
}

std::string JsonString(const std::string &value) {
	std::ostringstream out;
	out << '"';
	for (uint8_t ch : value) {
		if (ch == '"' || ch == '\\') {
			out << '\\' << static_cast<char>(ch);
		} else if (ch < 32) {
			out << "\\u" << std::hex << std::setw(4) << std::setfill('0') << uint32_t(ch) << std::dec;
		} else {
			out << static_cast<char>(ch);
		}
	}
	out << '"';
	return out.str();
}

void ValidateImage(const SqlBenchmarkOptions &options) {
	std::ifstream input(options.database_path, std::ios::binary | std::ios::ate);
	if (!input || input.tellg() < 0 || static_cast<idx_t>(input.tellg()) != options.snapshot_length) {
		throw std::runtime_error("local database length differs from the prepared snapshot");
	}
	input.seekg(0);
	std::unique_ptr<duckdb_zstd::XXH64_state_t, decltype(&duckdb_zstd::XXH64_freeState)> state(
	    duckdb_zstd::XXH64_createState(), duckdb_zstd::XXH64_freeState);
	if (!state || duckdb_zstd::XXH64_reset(state.get(), 0) != duckdb_zstd::XXH_OK) {
		throw std::runtime_error("cannot initialize snapshot checksum");
	}
	std::vector<char> buffer(MiB);
	idx_t length = 0;
	while (input) {
		input.read(buffer.data(), buffer.size());
		const auto count = input.gcount();
		if (count > 0) {
			duckdb_zstd::XXH64_update(state.get(), buffer.data(), count);
			length += count;
		}
	}
	if (!input.eof() || length != options.snapshot_length ||
	    duckdb_zstd::XXH64_digest(state.get()) != options.snapshot_checksum) {
		throw std::runtime_error("local database content differs from the prepared snapshot");
	}
}

struct QueryRecord {
	double open_seconds = 0;
	double query_seconds = 0;
	uint64_t start_ns = 0;
	uint64_t end_ns = 0;
	uint64_t cxl_bytes = 0;
	uint64_t open_cxl_bytes = 0;
	uint64_t fallback_bytes = 0;
};
} // namespace

struct SqlBenchmark::State {
	State(Session &session_p, const SqlBenchmarkOptions &options_p) : session(session_p), options(options_p) {
		if (options.database_path.empty() || options.sql_file.empty() || options.threads == 0 ||
		    options.duration_seconds <= 0 || options.duration_seconds > 3600) {
			throw std::invalid_argument("SQL worker needs database, SQL file, threads and positive duration");
		}
		ValidateImage(options);
		std::ifstream input(options.sql_file);
		if (!input) {
			throw std::runtime_error("cannot read SQL file");
		}
		std::ostringstream contents;
		contents << input.rdbuf();
		sql = contents.str();
		if (sql.empty() || sql.size() > MiB) {
			throw std::invalid_argument("SQL file must contain between 1 byte and 1 MiB");
		}
		if (!options.native_read) {
			source = duckdb::make_shared_ptr<duckdb_bridge::CxlDatabaseReadSource>(
			    session, options.database_path, options.snapshot_length, "benchmark");
		}
		try {
			// WARMUP runs queries before the timed worker exists, so cancellation needs its own thread.
			cancellation_watcher = std::thread([this] { WatchCancellation(); });
			QueryRecord warmup_record;
			expected_result = Execute(false, warmup_record);
			if (expected_result.size() > 65536) {
				throw std::invalid_argument("SQL benchmark must return a small deterministic aggregate result");
			}
			if (!options.native_read && Execute(true, warmup_record) != expected_result) {
				throw std::runtime_error("CXL warmup result differs from the native reference result");
			}
			warmup_done_ns = MonotonicNs();
		} catch (...) {
			// A failed constructor does not run ~State, and a joinable thread would terminate the process.
			StopCancellationWatcher();
			throw;
		}
	}

	~State() {
		stop.store(true);
		InterruptActiveConnection();
		if (worker.joinable()) {
			worker.join();
		}
		StopCancellationWatcher();
	}

	void InterruptActiveConnection() {
		std::lock_guard<std::mutex> guard(connection_mutex);
		if (active_connection) {
			active_connection->get().Interrupt();
		}
	}

	void WatchCancellation() {
		while (!watcher_stop.load()) {
			if (stop.load() || session.Phase() != SessionPhase::Running) {
				stop.store(true);
				// Retry until the query exits: starting a query can reset an earlier interrupt.
				InterruptActiveConnection();
			}
			std::this_thread::sleep_for(std::chrono::milliseconds(1));
		}
	}

	void StopCancellationWatcher() {
		watcher_stop.store(true);
		if (cancellation_watcher.joinable()) {
			cancellation_watcher.join();
		}
	}

	void CheckCancellation() const {
		if (stop.load() || session.Phase() != SessionPhase::Running) {
			throw std::runtime_error("SQL run cancelled or session is no longer running");
		}
	}

	std::string Execute(bool use_cxl, QueryRecord &record) {
		CheckCancellation();
		const auto begin = Clock::now();
		duckdb::DBConfig config;
		config.options.access_mode = duckdb::AccessMode::READ_ONLY;
		config.SetOptionByName("memory_limit", duckdb::Value(options.memory_limit));
		config.SetOptionByName("threads", duckdb::Value::UBIGINT(options.threads));
		if (use_cxl) {
			config.database_read_source = source;
		}
		const auto before = source ? source->GetStats() : duckdb_bridge::ReadSourceStats {};
		duckdb::DuckDB db(options.database_path, &config);
		duckdb::Connection connection(db);
		auto setting = connection.Query("SET max_execution_time=60000");
		setting->Complete();
		if (setting->HasError()) {
			throw std::runtime_error(setting->GetError());
		}
		record.open_seconds = std::chrono::duration<double>(Clock::now() - begin).count();
		const auto query_before = source ? source->GetStats() : duckdb_bridge::ReadSourceStats {};
		record.open_cxl_bytes = query_before.hit_bytes - before.hit_bytes;
		record.start_ns = MonotonicNs();
		{
			std::lock_guard<std::mutex> guard(connection_mutex);
			active_connection = std::ref(connection);
		}
		duckdb::unique_ptr<duckdb::QueryResult> result;
		try {
			CheckCancellation();
			result = connection.Query(sql);
			result->Complete();
		} catch (...) {
			std::lock_guard<std::mutex> guard(connection_mutex);
			active_connection.reset();
			throw;
		}
		{
			std::lock_guard<std::mutex> guard(connection_mutex);
			active_connection.reset();
		}
		record.end_ns = MonotonicNs();
		record.query_seconds = double(record.end_ns - record.start_ns) / 1e9;
		if (result->HasError()) {
			throw std::runtime_error(result->GetError());
		}
		CheckCancellation();
		const auto after = source ? source->GetStats() : duckdb_bridge::ReadSourceStats {};
		record.cxl_bytes = after.hit_bytes - query_before.hit_bytes;
		record.fallback_bytes = after.fallback_bytes - query_before.fallback_bytes;
		if (use_cxl && record.cxl_bytes == 0) {
			throw std::runtime_error("SQL query phase performed no CXL reads");
		}
		return result->ToString();
	}

	void Run() noexcept {
		try {
			start_ns = MonotonicNs();
			const auto deadline = Clock::now() + std::chrono::duration<double>(options.duration_seconds);
			do {
				CheckCancellation();
				QueryRecord record;
				if (Execute(!options.native_read, record) != expected_result) {
					throw std::runtime_error("timed SQL result differs from native reference");
				}
				records.push_back(record);
				// Keep per-query records bounded for the controller's single-line response limit.
				if (records.size() >= 2048) {
					throw std::runtime_error("SQL benchmark exceeded 2048 result records");
				}
			} while (Clock::now() < deadline);
			end_ns = MonotonicNs();
		} catch (...) {
			error = std::current_exception();
		}
	}

	Session &session;
	SqlBenchmarkOptions options;
	std::string sql;
	std::string expected_result;
	duckdb::shared_ptr<duckdb_bridge::CxlDatabaseReadSource> source;
	std::vector<QueryRecord> records;
	std::thread worker;
	std::thread cancellation_watcher;
	std::mutex connection_mutex;
	std::optional<std::reference_wrapper<duckdb::Connection>> active_connection;
	std::atomic<bool> stop {false};
	std::atomic<bool> watcher_stop {false};
	std::exception_ptr error;
	bool started = false;
	bool finished = false;
	uint64_t warmup_done_ns = 0;
	uint64_t start_ns = 0;
	uint64_t end_ns = 0;
};

SqlBenchmark::SqlBenchmark(Session &session, const SqlBenchmarkOptions &options)
    : state(std::make_unique<State>(session, options)) {
}

SqlBenchmark::~SqlBenchmark() = default;

void SqlBenchmark::Go() {
	if (state->started) {
		throw std::runtime_error("SQL benchmark already started");
	}
	state->started = true;
	state->worker = std::thread([this] { state->Run(); });
}

void SqlBenchmark::Finish() {
	if (!state->started || state->finished) {
		throw std::runtime_error("SQL FINISH requires one preceding GO");
	}
	state->worker.join();
	state->finished = true;
	if (state->error) {
		std::rethrow_exception(state->error);
	}
}

std::string SqlBenchmark::Verify() {
	if (!state->finished || state->error) {
		throw std::runtime_error("SQL VERIFY requires successful FINISH");
	}
	double query_seconds = 0;
	uint64_t cxl_bytes = 0, fallback_bytes = 0;
	for (const auto &record : state->records) {
		query_seconds += record.query_seconds;
		cxl_bytes += record.cxl_bytes;
		fallback_bytes += record.fallback_bytes;
	}
	const auto elapsed = double(state->end_ns - state->start_ns) / 1e9;
	std::ostringstream out;
	out << std::setprecision(12) << "{\"ok\":true,\"kind\":\"duckdb_sql\",\"role\":\"sql\",\"native_read\":"
	    << (state->options.native_read ? "true" : "false") << ",\"queries\":" << state->records.size()
	    << ",\"elapsed_seconds\":" << elapsed << ",\"query_seconds\":" << query_seconds
	    << ",\"cxl_bytes\":" << cxl_bytes << ",\"fallback_bytes\":" << fallback_bytes
	    << ",\"sql_threads\":" << state->options.threads
	    << ",\"memory_limit\":" << JsonString(state->options.memory_limit)
	    << ",\"warmup_done_monotonic_ns\":" << state->warmup_done_ns
	    << ",\"timed_start_monotonic_ns\":" << state->start_ns << ",\"timed_end_monotonic_ns\":" << state->end_ns
	    << ",\"result\":" << JsonString(state->expected_result)
	    << ",\"cache_policy\":\"fresh_duckdb_instance_per_query_local_os_cache_uncontrolled\""
	    << ",\"cxl_accounting\":\"adapter_payload_query_reads_database_open_reported_separately\""
	    << ",\"timing_policy\":\"complete_last_query_after_duration_no_truncated_results\",\"query_records\":[";
	for (idx_t i = 0; i < state->records.size(); i++) {
		const auto &record = state->records[i];
		out << (i ? "," : "") << "{\"open_seconds\":" << record.open_seconds
		    << ",\"query_seconds\":" << record.query_seconds << ",\"start_monotonic_ns\":" << record.start_ns
		    << ",\"end_monotonic_ns\":" << record.end_ns << ",\"cxl_bytes\":" << record.cxl_bytes
		    << ",\"open_cxl_bytes\":" << record.open_cxl_bytes << ",\"fallback_bytes\":" << record.fallback_bytes
		    << "}";
	}
	out << "]}";
	return out.str();
}
} // namespace cxl_dm
