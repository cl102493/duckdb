#include "bootstrap.hpp"
#ifdef CXL_DM_SQL_WORKER
#include "sql_benchmark.hpp"
#endif
#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cmath>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <poll.h>
#include <sstream>
#include <stdexcept>
#include <thread>
#include <unistd.h>

using namespace cxl_dm;
using namespace cxl_dm::detail;
using Clock = std::chrono::steady_clock;

namespace {

class ControlMonitor {
public:
	explicit ControlMonitor(Session &session)
	    : thread_([this, &session] {
		      pollfd descriptor {STDIN_FILENO, 0, 0};
		      while (!stop_.load(std::memory_order_acquire)) {
			      const auto result = poll(&descriptor, 1, 100);
			      if (result < 0 && errno == EINTR) {
				      continue;
			      }
			      if (result < 0 || (descriptor.revents & (POLLHUP | POLLERR | POLLNVAL))) {
				      RunBootstrap::Abort(session);
				      return;
			      }
		      }
	      }) {
	}

	~ControlMonitor() {
		stop_.store(true, std::memory_order_release);
		thread_.join();
	}

private:
	std::atomic<bool> stop_ {false};
	std::thread thread_;
};

std::string Quote(const std::string &text) {
	std::ostringstream out;
	out << '"';
	for (uint8_t ch : text) {
		if (ch == '"' || ch == '\\') {
			out << '\\' << static_cast<char>(ch);
		} else if (ch < 32) {
			out << "\\u" << std::hex << std::setw(4) << std::setfill('0') << static_cast<uint32_t>(ch) << std::dec;
		} else {
			out << static_cast<char>(ch);
		}
	}
	out << '"';
	return out.str();
}

void Check(Status status) {
	if (!status.Ok()) {
		throw std::runtime_error(std::string(ErrorName(status.code)) +
		                         ": errno=" + std::to_string(status.native_errno));
	}
}

template <class T>
T Take(Result<T> result) {
	if (!result.Ok()) {
		Check(result.Error());
	}
	return std::move(result).TakeValue();
}

idx_t Number(const std::string &text) {
	if (text.empty() || text.front() == '-' || text.front() == '+') {
		throw std::invalid_argument("expected unsigned integer: " + text);
	}
	idx_t value = 0;
	for (auto ch : text) {
		if (ch < '0' || ch > '9' || value > (std::numeric_limits<idx_t>::max() - (ch - '0')) / 10) {
			throw std::invalid_argument("invalid or overflowing integer: " + text);
		}
		value = value * 10 + (ch - '0');
	}
	return value;
}

struct Options {
	std::string command = "verify";
	std::string backend = "memory";
	SessionConfig config;
	idx_t block_bytes = 256 * KiB;
	idx_t working_set = 32 * MiB;
	idx_t threads = 1;
	double duration = 5;
	std::string role = "spill";
	bool readback = true;
	bool allow_write = false;
	double write_gbps = 0;
	uint64_t content_seed = 1;
	uint64_t sample_seed = 1;
#ifdef CXL_DM_SQL_WORKER
	std::string database;
	std::string sql_file;
	std::string memory_limit = "128MB";
	bool native_read = false;
#endif
};

Options Parse(const std::vector<std::string> &arguments) {
	Options options;
	if (!arguments.empty()) {
		options.command = arguments.front();
	}
	std::map<std::string, std::string> values;
	for (idx_t i = 1; i < arguments.size(); i++) {
		const auto &name = arguments[i];
		if (name == "--allow-write" || name == "--publisher") {
			values[name] = "1";
		} else {
			if (i + 1 == arguments.size() || name.rfind("--", 0) != 0) {
				throw std::invalid_argument("expected --option value");
			}
			values[name] = arguments[++i];
		}
	}
	const std::vector<std::string> allowed {"--backend",
	                                        "--device",
	                                        "--offset",
	                                        "--length",
	                                        "--shared-bytes",
	                                        "--private-offset",
	                                        "--private-bytes",
	                                        "--host-id",
	                                        "--run-id",
	                                        "--layout-id",
	                                        "--copy",
	                                        "--block-bytes",
	                                        "--working-set-bytes",
	                                        "--threads",
	                                        "--duration",
	                                        "--role",
	                                        "--readback",
	                                        "--allow-write",
	                                        "--publisher",
	                                        "--lock-dir",
	                                        "--write-GBps",
	                                        "--content-seed",
	                                        "--sample-seed"
#ifdef CXL_DM_SQL_WORKER
	                                        ,
	                                        "--database",
	                                        "--sql-file",
	                                        "--memory-limit",
	                                        "--native-read"
#endif
	};
	for (const auto &entry : values) {
		if (std::find(allowed.begin(), allowed.end(), entry.first) == allowed.end()) {
			throw std::invalid_argument("unknown option: " + entry.first);
		}
	}
	auto get = [&](const std::string &name, const std::string &fallback) {
		auto found = values.find(name);
		return found == values.end() ? fallback : found->second;
	};
	options.backend = get("--backend", "memory");
	options.allow_write = values.count("--allow-write") != 0;
	options.config.window.device_path = get("--device", "");
	options.config.window.device_offset = Number(get("--offset", "0"));
	options.config.window.length = Number(get("--length", std::to_string(64 * MiB)));
	options.config.shared_range = {0, Number(get("--shared-bytes", std::to_string(options.config.window.length / 4)))};
	const auto private_offset = Number(get("--private-offset", std::to_string(options.config.shared_range.length)));
	if (private_offset > options.config.window.length) {
		throw std::invalid_argument("private offset exceeds active window");
	}
	options.config.private_range = {
	    private_offset, Number(get("--private-bytes", std::to_string(options.config.window.length - private_offset)))};
	const auto host = Number(get("--host-id", "0"));
	if (host > std::numeric_limits<uint32_t>::max()) {
		throw std::invalid_argument("host ID exceeds uint32_t");
	}
	options.config.host_id = static_cast<uint32_t>(host);
	options.config.run_id = {
	    0, Number(get("--run-id", std::to_string(std::chrono::system_clock::now().time_since_epoch().count())))};
	options.config.layout_id = Number(get("--layout-id", "1"));
	options.config.lock_dir = get("--lock-dir", "");
	options.config.publisher = options.command != "worker" || values.count("--publisher") != 0;
	const auto copy = get("--copy", "nt");
	if (copy != "nt" && copy != "wb") {
		throw std::invalid_argument("copy must be nt or wb");
	}
	options.config.copy_mode = copy == "nt" ? CopyMode::NonTemporal : CopyMode::WriteBack;
	options.block_bytes = Number(get("--block-bytes", std::to_string(options.block_bytes)));
	options.working_set = Number(get("--working-set-bytes", std::to_string(options.working_set)));
	options.threads = Number(get("--threads", "1"));
	options.duration = std::stod(get("--duration", "5"));
	options.role = get("--role", "spill");
	const auto readback = get("--readback", "1");
	if (readback != "0" && readback != "1") {
		throw std::invalid_argument("readback must be 0 or 1");
	}
	options.readback = readback == "1";
	options.write_gbps = std::stod(get("--write-GBps", "0"));
	options.content_seed = Number(get("--content-seed", "1"));
	options.sample_seed = Number(get("--sample-seed", "1"));
#ifdef CXL_DM_SQL_WORKER
	options.database = get("--database", "");
	options.sql_file = get("--sql-file", "");
	options.memory_limit = get("--memory-limit", "128MB");
	const auto native_read = get("--native-read", "0");
	if (native_read != "0" && native_read != "1") {
		throw std::invalid_argument("native-read must be 0 or 1");
	}
	options.native_read = native_read == "1";
#endif
	if (!std::isfinite(options.write_gbps) || options.write_gbps < 0) {
		throw std::invalid_argument("write budget must be finite and nonnegative");
	}
	if (!std::isfinite(options.duration) || options.duration <= 0 || options.duration > 3600 || options.threads == 0 ||
	    options.threads > 256 || (options.role != "read" && options.role != "spill" && options.role != "idle")) {
		throw std::invalid_argument("invalid duration, thread count or role");
	}
	if (options.command != "worker" && options.command != "verify" && options.command != "bench") {
		throw std::invalid_argument("command must be verify, bench, or worker");
	}
	if (options.backend != "memory" && options.backend != "file" && options.backend != "dax") {
		throw std::invalid_argument("backend must be memory, file, or dax");
	}
	if (options.backend != "memory" && (!options.allow_write || options.config.window.device_path.empty() ||
	                                    !values.count("--offset") || !values.count("--length"))) {
		throw std::invalid_argument("file/DAX writes require explicit --device, --offset, --length and --allow-write");
	}
	if (options.block_bytes < 8 || options.block_bytes > options.config.private_range.length) {
		throw std::invalid_argument("block size must be >=8 and fit private region");
	}
	if (options.command == "bench" && options.role == "spill" &&
	    (options.working_set > options.config.private_range.length ||
	     options.working_set / options.block_bytes < options.threads)) {
		throw std::invalid_argument("working set must fit private region and provide at least one block per thread");
	}
	return options;
}

Session Open(const Options &options) {
	if (options.backend == "memory") {
		return Take(RunBootstrap::OpenMemory(options.config));
	}
	if (options.backend == "file") {
		return Take(RunBootstrap::OpenFile(options.config));
	}
	return Take(Session::Open(options.config));
}

std::string Info(const Options &options, const Session &session) {
	const auto info = session.GetInfo();
	std::ostringstream out;
	out << "\"backend\":" << Quote(options.backend) << ",\"device\":" << Quote(options.config.window.device_path)
	    << ",\"copy\":" << Quote(options.config.copy_mode == CopyMode::NonTemporal ? "nt" : "wb")
	    << ",\"host_id\":" << options.config.host_id << ",\"run_id\":" << options.config.run_id.lo
	    << ",\"content_seed\":" << options.content_seed << ",\"layout_id\":" << options.config.layout_id
	    << ",\"active_offset\":" << info.active_offset << ",\"active_length\":" << info.active_length
	    << ",\"device_capacity\":" << info.geometry.capacity_bytes
	    << ",\"mapping_alignment\":" << info.geometry.mapping_alignment
	    << ",\"shared_bytes\":" << options.config.shared_range.length
	    << ",\"private_offset\":" << options.config.private_range.offset
	    << ",\"private_bytes\":" << options.config.private_range.length;
	return out.str();
}

PhaseNotice Notice(const Options &options) {
	return {options.config.run_id, options.config.layout_id, 1};
}

void Prepare(Session &session, const Options &options, uint64_t checksum, idx_t length) {
	SnapshotManifest manifest;
	manifest.run_id = options.config.run_id;
	manifest.layout_id = options.config.layout_id;
	manifest.snapshot_id = 1;
	manifest.file_identity = "benchmark";
	manifest.file_length = length;
	manifest.extents.push_back({0, 0, length, checksum});
	Check(RunBootstrap::PrepareSnapshot(session, manifest, Notice(options)));
}

void Header(std::vector<uint8_t> &buffer, uint64_t sequence) {
	for (idx_t i = 0; i < 8; i++) {
		buffer[i] = static_cast<uint8_t>(sequence >> (i * 8));
	}
}

void VerifyPayload(const std::vector<uint8_t> &buffer, const std::vector<uint8_t> &expected) {
	if (buffer != expected) {
		throw std::runtime_error("spill readback mismatch");
	}
}

struct Stamp {
	uint64_t utc_ns = 0;
	uint64_t monotonic_ns = 0;
};

Stamp NowStamp() {
	return {static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
	                                  std::chrono::system_clock::now().time_since_epoch())
	                                  .count()),
	        static_cast<uint64_t>(
	            std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now().time_since_epoch()).count())};
}

std::string StampJson(const Stamp &stamp) {
	return "{\"host_utc_ns\":" + std::to_string(stamp.utc_ns) +
	       ",\"host_monotonic_ns\":" + std::to_string(stamp.monotonic_ns) + "}";
}

uint64_t NextSample(uint64_t &state) {
	state += UINT64_C(0x9e3779b97f4a7c15);
	auto value = state;
	value = (value ^ (value >> 30)) * UINT64_C(0xbf58476d1ce4e5b9);
	value = (value ^ (value >> 27)) * UINT64_C(0x94d049bb133111eb);
	return value ^ (value >> 31);
}

struct ThreadStats {
	idx_t operations = 0;
	idx_t read_bytes = 0;
	idx_t write_bytes = 0;
	idx_t checked_blocks = 0;
	idx_t final_checked_blocks = 0;
	uint64_t checksum_sink = 0;
	uint64_t pacing_wait_ns = 0;
	uint64_t pacing_max_wait_ns = 0;
	uint64_t pacing_wait_count = 0;
	uint64_t sample_count = 0;
	double seconds = 0;
	double warmup_seconds = 0;
	std::vector<uint64_t> latency_ns;
	std::vector<uint64_t> latency_histogram = std::vector<uint64_t>(64, 0);
	std::vector<uint64_t> write_windows;
	std::string error;
};

uint64_t Percentile(const std::vector<uint64_t> &sorted, double quantile) {
	if (sorted.empty()) {
		return 0;
	}
	return sorted[static_cast<idx_t>(std::ceil(quantile * sorted.size())) - 1];
}

class BenchmarkRun {
public:
	BenchmarkRun(Session &session, PrivateBlockStore &store, const Options &options, idx_t snapshot_length,
	             std::string role, double seconds, idx_t block_bytes, idx_t threads, idx_t working_set, bool readback,
	             double write_gbps, uint64_t sample_seed)
	    : session_(session), store_(store), options_(options), snapshot_length_(snapshot_length),
	      role_(std::move(role)), seconds_(seconds), block_bytes_(block_bytes), threads_(threads),
	      working_set_(working_set), readback_(readback), write_gbps_(write_gbps), sample_seed_(sample_seed),
	      reader_(Take(session.OpenSnapshotReader("benchmark"))), states_(ValidateThreads(threads)) {
		if ((role_ != "read" && role_ != "spill" && role_ != "idle") || !std::isfinite(seconds_) || seconds_ <= 0 ||
		    seconds_ > 3600 || threads_ == 0 || threads_ > 256 || block_bytes_ != options_.block_bytes ||
		    !std::isfinite(write_gbps_) || write_gbps_ < 0 || (role_ != "spill" && write_gbps_ != 0)) {
			throw std::invalid_argument("invalid benchmark role/duration/threads/block size/write budget");
		}
		if (role_ == "read" && block_bytes_ > snapshot_length_) {
			throw std::invalid_argument("read block exceeds snapshot");
		}
		slots_per_thread_ = working_set_ / block_bytes_ / threads_;
		if (role_ == "spill" &&
		    (slots_per_thread_ == 0 || slots_per_thread_ * threads_ > store_.GetStats().capacity_blocks)) {
			throw std::invalid_argument("working set must provide >=1 slot/thread and fit private capacity");
		}
		burst_bytes_ = role_ == "spill" ? block_bytes_ * threads_ : 0;
	}

	~BenchmarkRun() {
		cancelled_.store(true, std::memory_order_relaxed);
		Join();
	}

	std::string Warmup() {
		Require(Stage::Created);
		stage_times_["warmup_begin"] = NowStamp();
		total_start_ = Clock::now();
		try {
			for (idx_t tid = 0; tid < threads_; tid++) {
				tasks_.emplace_back([this, tid] { ThreadMain(tid); });
			}
		} catch (...) {
			cancelled_.store(true, std::memory_order_relaxed);
			Join();
			throw;
		}
		while (ready_.load(std::memory_order_acquire) != threads_ && !Stopped()) {
			std::this_thread::sleep_for(std::chrono::microseconds(50));
		}
		CheckRunning();
		stage_ = Stage::Warmed;
		stage_times_["warmup_done"] = NowStamp();
		return Ack("warmup", stage_times_["warmup_done"]);
	}

	std::string Go() {
		Require(Stage::Warmed);
		CheckRunning();
		measurement_start_ = Clock::now();
		deadline_ =
		    measurement_start_ + std::chrono::duration_cast<Clock::duration>(std::chrono::duration<double>(seconds_));
		pacer_updated_ = measurement_start_;
		pacer_tokens_ = static_cast<double>(block_bytes_);
		stage_times_["timed_begin"] = NowStamp();
		stage_ = Stage::Running;
		go_.store(true, std::memory_order_release);
		return Ack("go", stage_times_["timed_begin"]);
	}

	std::string Finish() {
		Require(Stage::Running);
		Join();
		CheckRunning();
		stage_ = Stage::Finished;
		stage_times_["finish_ack"] = NowStamp();
		return Ack("finish", stage_times_["finish_ack"]);
	}

	std::string Verify() {
		Require(Stage::Finished);
		CheckRunning();
		stage_times_["verify_begin"] = NowStamp();
		for (auto &state : states_) {
			for (idx_t i = 0; i < state.ring.size(); i++) {
				CheckRunning();
				Check(state.ring[i].ReadInto(MutableBytes::FromVector(state.output)));
				Header(state.input, state.sequences[i]);
				VerifyPayload(state.output, state.input);
				state.stats.final_checked_blocks++;
			}
		}
		stage_times_["verify_done"] = NowStamp();
		stage_ = Stage::Verified;
		const auto result = ResultJson();
		for (auto &state : states_) {
			state.ring.clear();
		}
		return result;
	}

private:
	enum class Stage { Created, Warmed, Running, Finished, Verified };
	struct ThreadState {
		ThreadStats stats;
		std::vector<uint8_t> input;
		std::vector<uint8_t> output;
		std::vector<OwnedBlock> ring;
		std::vector<uint64_t> sequences;
		uint64_t sequence = 0;
		Stamp timed_end;
	};

	static idx_t ValidateThreads(idx_t threads) {
		if (threads == 0 || threads > 256) {
			throw std::invalid_argument("thread count must be in [1, 256]");
		}
		return threads;
	}

	bool Stopped() const {
		return cancelled_.load(std::memory_order_relaxed) || failed_.load(std::memory_order_relaxed) ||
		       session_.Phase() != SessionPhase::Running;
	}

	void Join() {
		for (auto &task : tasks_) {
			if (task.joinable()) {
				task.join();
			}
		}
	}

	void CheckRunning() {
		if (Stopped()) {
			cancelled_.store(true, std::memory_order_relaxed);
			Join();
			for (const auto &state : states_) {
				if (!state.stats.error.empty()) {
					throw std::runtime_error(state.stats.error);
				}
			}
			throw std::runtime_error("benchmark cancelled or session is no longer running");
		}
	}

	void Require(Stage expected) const {
		if (stage_ != expected) {
			throw std::invalid_argument("benchmark command out of order");
		}
	}

	std::string Ack(const std::string &stage, const Stamp &stamp) const {
		return "{\"ok\":true,\"stage\":" + Quote(stage) + ",\"host_utc_ns\":" + std::to_string(stamp.utc_ns) +
		       ",\"host_monotonic_ns\":" + std::to_string(stamp.monotonic_ns) + "}";
	}

	bool WaitForBudget(ThreadStats &stats) {
		if (write_gbps_ == 0) {
			return !Stopped() && Clock::now() < deadline_;
		}
		const auto begin = Clock::now();
		bool waited = false;
		auto record_wait = [&] {
			if (waited) {
				const auto ns = static_cast<uint64_t>(
				    std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - begin).count());
				stats.pacing_wait_ns += ns;
				stats.pacing_max_wait_ns = std::max(stats.pacing_max_wait_ns, ns);
				stats.pacing_wait_count++;
			}
		};
		while (!Stopped()) {
			Clock::time_point wake;
			{
				std::lock_guard<std::mutex> guard(pacer_mutex_);
				const auto now = Clock::now();
				if (now >= deadline_) {
					record_wait();
					return false;
				}
				pacer_tokens_ = std::min<double>(
				    burst_bytes_,
				    pacer_tokens_ + std::chrono::duration<double>(now - pacer_updated_).count() * write_gbps_ * 1e9);
				pacer_updated_ = now;
				if (pacer_tokens_ >= block_bytes_) {
					pacer_tokens_ -= block_bytes_;
					record_wait();
					return true;
				}
				const auto remaining = (block_bytes_ - pacer_tokens_) / (write_gbps_ * 1e9);
				const auto pause = std::chrono::duration_cast<Clock::duration>(
				    std::chrono::duration<double>(std::min(remaining, 0.001)));
				wake = std::min(deadline_, now + std::max(pause, std::chrono::duration_cast<Clock::duration>(
				                                                     std::chrono::nanoseconds(1))));
			}
			waited = true;
			std::this_thread::sleep_until(wake);
		}
		record_wait();
		return false;
	}

	void ThreadMain(idx_t tid) {
		auto &state = states_[tid];
		auto &local = state.stats;
		try {
			const auto warmup_start = Clock::now();
			local.latency_ns.reserve(65536);
			local.write_windows.resize(static_cast<idx_t>(std::ceil(seconds_ * 10)) + 1, 0);
			state.input.resize(block_bytes_,
			                   static_cast<uint8_t>(options_.content_seed + options_.config.host_id + tid + 17));
			state.output.resize(block_bytes_);
			if (role_ == "spill") {
				state.ring.reserve(slots_per_thread_);
				state.sequences.reserve(slots_per_thread_);
				for (idx_t i = 0; i < slots_per_thread_; i++) {
					if (Stopped()) {
						return;
					}
					Header(state.input, ++state.sequence);
					state.ring.push_back(Take(store_.TryPut(ConstBytes::FromVector(state.input))));
					state.sequences.push_back(state.sequence);
				}
			} else if (role_ == "read") {
				const auto offset = (tid % (snapshot_length_ / block_bytes_)) * block_bytes_;
				if (Take(reader_.ReadInto(offset, MutableBytes::FromVector(state.output))) != ReadOutcome::Hit) {
					throw std::runtime_error("benchmark snapshot contains uncovered range");
				}
			}
			local.warmup_seconds = std::chrono::duration<double>(Clock::now() - warmup_start).count();
			ready_.fetch_add(1, std::memory_order_release);
			while (!go_.load(std::memory_order_acquire) && !Stopped()) {
				std::this_thread::sleep_for(std::chrono::microseconds(50));
			}
			if (Stopped()) {
				return;
			}
			uint64_t random_state = sample_seed_ ^ (static_cast<uint64_t>(options_.config.host_id) << 32) ^ tid;
			if (role_ == "idle") {
				while (Clock::now() < deadline_ && !Stopped()) {
					std::this_thread::sleep_until(std::min(deadline_, Clock::now() + std::chrono::milliseconds(1)));
				}
			}
			while (role_ != "idle" && !Stopped() && Clock::now() < deadline_) {
				const auto before = Clock::now();
				if (role_ == "spill" && !WaitForBudget(local)) {
					break;
				}
				const bool sample = (NextSample(random_state) >> 58) == 0;
				if (role_ == "spill") {
					const auto index = local.operations % slots_per_thread_;
					if (readback_) {
						Check(state.ring[index].ReadInto(MutableBytes::FromVector(state.output)));
						Header(state.input, state.sequences[index]);
						VerifyPayload(state.output, state.input);
						local.read_bytes += block_bytes_;
						local.checked_blocks++;
					}
					state.ring[index].Reset();
					Header(state.input, ++state.sequence);
					state.ring[index] = Take(store_.TryPut(ConstBytes::FromVector(state.input)));
					state.sequences[index] = state.sequence;
					local.write_bytes += block_bytes_;
				} else {
					const auto index = (local.operations * threads_ + tid) % (snapshot_length_ / block_bytes_);
					if (Take(reader_.ReadInto(index * block_bytes_, MutableBytes::FromVector(state.output))) !=
					    ReadOutcome::Hit) {
						throw std::runtime_error("benchmark snapshot contains uncovered range");
					}
					local.checksum_sink += state.output.front() + state.output.back();
					local.read_bytes += block_bytes_;
				}
				const auto after = Clock::now();
				if (role_ == "spill") {
					const auto window =
					    static_cast<idx_t>(std::chrono::duration<double>(after - measurement_start_).count() * 10);
					local.write_windows[std::min(window, local.write_windows.size() - 1)] += block_bytes_;
				}
				if (sample) {
					const auto ns = static_cast<uint64_t>(
					    std::chrono::duration_cast<std::chrono::nanoseconds>(after - before).count());
					local.sample_count++;
					if (local.latency_ns.size() < 65536) {
						local.latency_ns.push_back(ns);
					}
					uint64_t bucket = 0, remaining = ns;
					while (remaining > 1 && bucket < 63) {
						remaining >>= 1;
						bucket++;
					}
					local.latency_histogram[bucket]++;
				}
				local.operations++;
			}
			local.seconds = std::chrono::duration<double>(Clock::now() - measurement_start_).count();
			state.timed_end = NowStamp();
		} catch (const std::exception &error) {
			local.error = error.what();
			failed_.store(true, std::memory_order_relaxed);
		}
	}

	std::string ResultJson() const {
		idx_t operations = 0, reads = 0, writes = 0, checked = 0, final_checked = 0;
		uint64_t sink = 0, wait_ns = 0, max_wait_ns = 0, wait_count = 0, sample_count = 0;
		double measured = 0, warmup = 0;
		Stamp timed_end;
		std::vector<uint64_t> samples, histogram(64, 0), windows(states_[0].stats.write_windows.size(), 0);
		for (const auto &state : states_) {
			const auto &entry = state.stats;
			operations += entry.operations;
			reads += entry.read_bytes;
			writes += entry.write_bytes;
			checked += entry.checked_blocks;
			final_checked += entry.final_checked_blocks;
			sink += entry.checksum_sink;
			wait_ns += entry.pacing_wait_ns;
			max_wait_ns = std::max(max_wait_ns, entry.pacing_max_wait_ns);
			wait_count += entry.pacing_wait_count;
			sample_count += entry.sample_count;
			measured = std::max(measured, entry.seconds);
			warmup = std::max(warmup, entry.warmup_seconds);
			if (state.timed_end.monotonic_ns > timed_end.monotonic_ns) {
				timed_end = state.timed_end;
			}
			samples.insert(samples.end(), entry.latency_ns.begin(), entry.latency_ns.end());
			for (idx_t i = 0; i < histogram.size(); i++) {
				histogram[i] += entry.latency_histogram[i];
			}
			for (idx_t i = 0; i < windows.size(); i++) {
				windows[i] += entry.write_windows[i];
			}
		}
		std::sort(samples.begin(), samples.end());
		const auto stride = Take(PaddedSize(block_bytes_, CACHE_LINE_SIZE));
		std::ostringstream out;
		out << std::setprecision(12) << "{\"ok\":true," << Info(options_, session_)
		    << ",\"kind\":\"foundation_microbenchmark\",\"role\":" << Quote(role_) << ",\"threads\":" << threads_
		    << ",\"block_bytes\":" << block_bytes_ << ",\"working_set_requested_bytes\":" << working_set_
		    << ",\"retained_blocks\":" << (role_ == "spill" ? slots_per_thread_ * threads_ : 0)
		    << ",\"retained_capacity_bytes\":" << (role_ == "spill" ? slots_per_thread_ * threads_ * stride : 0)
		    << ",\"read_working_set_bytes\":" << (role_ == "read" ? snapshot_length_ / block_bytes_ * block_bytes_ : 0)
		    << ",\"snapshot_length\":" << snapshot_length_ << ",\"readback\":" << (readback_ ? "true" : "false")
		    << ",\"timed_readback_includes_content_comparison\":" << (role_ == "spill" && readback_ ? "true" : "false")
		    << ",\"operations\":" << operations << ",\"read_bytes\":" << reads << ",\"write_bytes\":" << writes
		    << ",\"padded_write_bytes\":" << (role_ == "spill" ? operations * stride : 0)
		    << ",\"elapsed_seconds\":" << measured
		    << ",\"wall_seconds\":" << std::chrono::duration<double>(Clock::now() - total_start_).count()
		    << ",\"warmup_seconds_max\":" << warmup << ",\"read_GBps\":" << (measured ? reads / measured / 1e9 : 0)
		    << ",\"write_GBps\":" << (measured ? writes / measured / 1e9 : 0)
		    << ",\"target_write_GBps\":" << write_gbps_ << ",\"write_budget_scope\":\"host_all_threads_payload_bytes\""
		    << ",\"pacer_enabled\":" << (write_gbps_ > 0 ? "true" : "false")
		    << ",\"pacer_burst_limit_bytes\":" << (write_gbps_ > 0 ? burst_bytes_ : 0)
		    << ",\"pacer_initial_tokens_bytes\":" << (write_gbps_ > 0 ? block_bytes_ : 0)
		    << ",\"pacer_max_inflight_bytes\":" << (role_ == "spill" ? threads_ * block_bytes_ : 0)
		    << ",\"pacer_wait_poll_limit_ns\":1000000,\"pacer_wait_ns_sum\":" << wait_ns
		    << ",\"pacer_wait_ns_max\":" << max_wait_ns << ",\"pacer_wait_count\":" << wait_count
		    << ",\"latency_p50_ns\":" << Percentile(samples, 0.50)
		    << ",\"latency_p95_ns\":" << Percentile(samples, 0.95)
		    << ",\"latency_p99_ns\":" << Percentile(samples, 0.99)
		    << ",\"latency_sampling\":\"splitmix64_bernoulli_1_over_64_per_thread\",\"latency_sample_seed\":"
		    << sample_seed_ << ",\"latency_stream_seed\":\"sample_seed_xor_host_id_shift32_xor_thread_id\""
		    << ",\"latency_includes_pacer_wait\":true,\"latency_samples\":" << samples.size()
		    << ",\"latency_sampled_operations\":" << sample_count
		    << ",\"latency_samples_truncated\":" << (sample_count > samples.size() ? "true" : "false")
		    << ",\"latency_percentile_scope\":\"first_65536_selected_samples_per_thread\""
		    << ",\"latency_histogram_bin_definition\":\"floor_log2_ns_bin0_includes_zero\",\"latency_histogram\":[";
		for (idx_t i = 0; i < histogram.size(); i++) {
			out << (i ? "," : "") << histogram[i];
		}
		out << "],\"write_window_seconds\":0.1,\"write_window_bytes\":[";
		for (idx_t i = 0; i < windows.size(); i++) {
			out << (i ? "," : "") << windows[i];
		}
		out << "],\"write_window_max_bytes\":" << *std::max_element(windows.begin(), windows.end())
		    << ",\"write_window_accounting\":\"completed_payload_writes_host_local_timed_start_last_bin_includes_"
		       "overrun\""
		    << ",\"validated_spill_blocks\":" << checked + final_checked
		    << ",\"timed_validated_spill_blocks\":" << checked << ",\"final_validated_spill_blocks\":" << final_checked
		    << ",\"read_checksum_sink\":" << sink << ",\"stage_times\":{\"timed_end\":" << StampJson(timed_end);
		for (const auto &entry : stage_times_) {
			out << "," << Quote(entry.first) << ":" << StampJson(entry.second);
		}
		out << "},\"validation\":\"spill_content_checks_and_snapshot_pre_post_checksum\""
		    << ",\"traffic_accounting\":\"software_payload_bytes_not_bus_transactions\"}";
		return out.str();
	}

	Session &session_;
	PrivateBlockStore &store_;
	const Options &options_;
	idx_t snapshot_length_;
	std::string role_;
	double seconds_;
	idx_t block_bytes_, threads_, working_set_, slots_per_thread_ = 0, burst_bytes_ = 0;
	bool readback_;
	double write_gbps_;
	uint64_t sample_seed_;
	SnapshotReader reader_;
	std::vector<ThreadState> states_;
	std::vector<std::thread> tasks_;
	std::atomic<bool> cancelled_ {false}, failed_ {false}, go_ {false};
	std::atomic<idx_t> ready_ {0};
	Clock::time_point total_start_, measurement_start_, deadline_, pacer_updated_;
	std::mutex pacer_mutex_;
	double pacer_tokens_ = 0;
	Stage stage_ = Stage::Created;
	std::map<std::string, Stamp> stage_times_;
};

std::string Benchmark(Session &session, PrivateBlockStore &store, const Options &options, idx_t snapshot_length,
                      const std::string &role, double seconds, idx_t block_bytes, idx_t threads, idx_t working_set,
                      bool readback, double write_gbps, uint64_t sample_seed) {
	BenchmarkRun run(session, store, options, snapshot_length, role, seconds, block_bytes, threads, working_set,
	                 readback, write_gbps, sample_seed);
	run.Warmup();
	run.Go();
	run.Finish();
	return run.Verify();
}

RegionKind Region(const std::string &name) {
	if (name == "shared") {
		return RegionKind::Shared;
	}
	if (name == "private") {
		return RegionKind::Private;
	}
	throw std::invalid_argument("unknown region");
}

std::pair<uint64_t, idx_t> Seal(Session &session, idx_t length) {
	Check(RunBootstrap::SealShared(session));
	return {Take(RunBootstrap::ChecksumRegion(session, RegionKind::Shared, 0, length)), length};
}

std::pair<uint64_t, idx_t> Load(Session &session, const Options &options, const std::string &path) {
	std::ifstream input(path, std::ios::binary | std::ios::ate);
	if (!input || input.tellg() <= 0) {
		throw std::invalid_argument("snapshot file must exist and be nonempty");
	}
	const auto length = static_cast<idx_t>(input.tellg());
	if (length > options.config.shared_range.length) {
		throw std::invalid_argument("snapshot file exceeds S");
	}
	input.seekg(0);
	std::vector<uint8_t> buffer(MiB);
	for (idx_t offset = 0; offset < length;) {
		const auto count = std::min<idx_t>(buffer.size(), length - offset);
		input.read(reinterpret_cast<char *>(buffer.data()), static_cast<std::streamsize>(count));
		if (input.gcount() != static_cast<std::streamsize>(count)) {
			throw std::runtime_error("snapshot input changed or read failed");
		}
		Check(RunBootstrap::WriteRegion(session, RegionKind::Shared, offset,
		                                ConstBytes::FromFirstByte(buffer.front(), count)));
		offset += count;
	}
	return Seal(session, length);
}

std::string SnapshotJson(std::pair<uint64_t, idx_t> snapshot, bool synthetic) {
	return "{\"ok\":true,\"checksum\":" + std::to_string(snapshot.first) +
	       ",\"length\":" + std::to_string(snapshot.second) + ",\"synthetic\":" + (synthetic ? "true" : "false") + "}";
}

bool Worker(Session &session, PrivateBlockStore &store, const Options &options) {
	ControlMonitor monitor(session);
	std::cout << "{\"ok\":true,\"ready\":true," << Info(options, session) << "}" << std::endl;
	uint64_t expected_checksum = 0;
	idx_t snapshot_length = 0;
	std::unique_ptr<BenchmarkRun> benchmark;
#ifdef CXL_DM_SQL_WORKER
	std::unique_ptr<SqlBenchmark> sql_benchmark;
	uint32_t sql_stage = 0;
#endif
	std::string line;
	while (std::getline(std::cin, line)) {
		try {
			if (line.size() > 65536) {
				throw std::invalid_argument("command too long");
			}
			std::istringstream input(line);
			uint64_t run = 0, layout = 0;
			std::string command;
			if (!(input >> run >> layout >> command) || run != options.config.run_id.lo ||
			    layout != options.config.layout_id) {
				throw std::invalid_argument("run/layout identity mismatch");
			}
			input >> std::ws;
			std::string response = "{\"ok\":true}";
			if (command == "QUIT") {
				std::cout << response << std::endl;
				return true;
			} else if (command == "CLEAN") {
				Check(RunBootstrap::CleanPreviousUse(session));
			} else if (command == "VERIFY" && input.peek() == std::char_traits<char>::eof()) {
#ifdef CXL_DM_SQL_WORKER
				if (sql_benchmark) {
					if (sql_stage != 3) {
						throw std::invalid_argument("FINISH required before VERIFY");
					}
					response = sql_benchmark->Verify();
					sql_benchmark.reset();
					sql_stage = 0;
				} else
#endif
				{
					if (!benchmark) {
						throw std::invalid_argument("WARMUP required before VERIFY");
					}
					response = benchmark->Verify();
					benchmark.reset();
				}
			} else if (command == "GO" || command == "FINISH") {
#ifdef CXL_DM_SQL_WORKER
				if (sql_benchmark) {
					if (command == "GO" && sql_stage == 1) {
						sql_benchmark->Go();
						sql_stage = 2;
					} else if (command == "FINISH" && sql_stage == 2) {
						sql_benchmark->Finish();
						sql_stage = 3;
					} else {
						throw std::invalid_argument("SQL benchmark command out of order");
					}
					response = StampJson(NowStamp());
					response.insert(1, "\"ok\":true,");
				} else
#endif
				{
					if (!benchmark) {
						throw std::invalid_argument("WARMUP required before GO/FINISH");
					}
					response = command == "GO" ? benchmark->Go() : benchmark->Finish();
				}
			} else if (command == "FILL" || command == "VERIFY") {
				std::string name;
				uint64_t seed;
				if (!(input >> name >> seed)) {
					throw std::invalid_argument("region and seed required");
				}
				Check(command == "FILL" ? RunBootstrap::FillPattern(session, Region(name), seed)
				                        : RunBootstrap::VerifyPattern(session, Region(name), seed, true));
			} else if (command == "SEAL") {
				response = SnapshotJson(Seal(session, options.config.shared_range.length), true);
			} else if (command == "LOAD") {
				std::string path;
				if (!(input >> std::quoted(path))) {
					throw std::invalid_argument("quoted snapshot path required");
				}
				response = SnapshotJson(Load(session, options, path), false);
			} else if (command == "PREPARE") {
				if (!(input >> expected_checksum >> snapshot_length) || snapshot_length == 0) {
					throw std::invalid_argument("checksum and positive snapshot length required");
				}
				Prepare(session, options, expected_checksum, snapshot_length);
			} else if (command == "START") {
				Check(RunBootstrap::AcceptStart(session, Notice(options)));
			} else if (command == "CHECK") {
				if (snapshot_length == 0 ||
				    Take(RunBootstrap::ChecksumRegion(session, RegionKind::Shared, 0, snapshot_length, true)) !=
				        expected_checksum) {
					throw std::runtime_error("final snapshot checksum mismatch");
				}
			} else if (command == "BENCH" || command == "WARMUP") {
				std::string role;
				double duration;
				idx_t block, threads, working;
				uint32_t readback;
				if (!(input >> role >> duration >> block >> threads >> working >> readback) || readback > 1) {
					throw std::invalid_argument("invalid BENCH parameters");
				}
				double write_gbps = options.write_gbps;
				uint64_t sample_seed = options.sample_seed;
				input >> std::ws;
				if (!input.eof() && !(input >> write_gbps >> sample_seed)) {
					throw std::invalid_argument("write_GBps and sample_seed must be provided together");
				}
				if (benchmark) {
					throw std::invalid_argument("previous benchmark must finish and verify first");
				}
#ifdef CXL_DM_SQL_WORKER
				if (sql_benchmark) {
					throw std::invalid_argument("previous SQL benchmark must finish and verify first");
				}
				if (role == "sql") {
					if (command != "WARMUP" || write_gbps != 0 || !std::isfinite(duration) || duration <= 0 ||
					    duration > 3600 || threads == 0 || threads > 256) {
						throw std::invalid_argument(
						    "SQL requires staged WARMUP, valid duration/threads, and no write budget");
					}
					SqlBenchmarkOptions sql_options;
					sql_options.database_path = options.database;
					sql_options.sql_file = options.sql_file;
					sql_options.memory_limit = options.memory_limit;
					sql_options.native_read = options.native_read;
					sql_options.snapshot_length = snapshot_length;
					sql_options.snapshot_checksum = expected_checksum;
					sql_options.threads = threads;
					sql_options.duration_seconds = duration;
					sql_benchmark.reset(new SqlBenchmark(session, sql_options));
					sql_stage = 1;
					response = StampJson(NowStamp());
					response.insert(1, "\"ok\":true,");
				} else
#endif
				    if (command == "WARMUP") {
					benchmark.reset(new BenchmarkRun(session, store, options, snapshot_length, role, duration, block,
					                                 threads, working, readback != 0, write_gbps, sample_seed));
					response = benchmark->Warmup();
				} else {
					response = Benchmark(session, store, options, snapshot_length, role, duration, block, threads,
					                     working, readback != 0, write_gbps, sample_seed);
				}
			} else {
				throw std::invalid_argument("unknown command");
			}
			std::cout << response << std::endl;
		} catch (const std::exception &error) {
			RunBootstrap::Abort(session);
			std::cout << "{\"ok\":false,\"error\":" << Quote(error.what()) << "}" << std::endl;
			return false;
		}
	}
	RunBootstrap::Abort(session);
	return false;
}

void Single(Session &session, PrivateBlockStore &store, const Options &options) {
	Check(RunBootstrap::CleanPreviousUse(session));
	Check(RunBootstrap::FillPattern(session, RegionKind::Shared, options.content_seed ^ 11));
	Check(RunBootstrap::VerifyPattern(session, RegionKind::Shared, options.content_seed ^ 11));
	Check(RunBootstrap::FillPattern(session, RegionKind::Private, options.content_seed ^ 29));
	Check(RunBootstrap::VerifyPattern(session, RegionKind::Private, options.content_seed ^ 29));
	Check(RunBootstrap::VerifyPattern(session, RegionKind::Shared, options.content_seed ^ 11));
	Check(RunBootstrap::FillPattern(session, RegionKind::Shared, options.content_seed ^ 47));
	Check(RunBootstrap::VerifyPattern(session, RegionKind::Shared, options.content_seed ^ 47));
	Check(RunBootstrap::VerifyPattern(session, RegionKind::Private, options.content_seed ^ 29));
	const auto snapshot = Seal(session, options.config.shared_range.length);
	Prepare(session, options, snapshot.first, snapshot.second);
	Check(RunBootstrap::AcceptStart(session, Notice(options)));
	if (options.command == "verify") {
		std::vector<uint8_t> source(options.block_bytes - 1, 0xA7);
		std::vector<uint8_t> target(source.size());
		for (idx_t i = 0; i < 64; i++) {
			auto owner = Take(store.TryPut(ConstBytes::FromVector(source)));
			Check(owner.ReadInto(MutableBytes::FromVector(target)));
			if (source != target) {
				throw std::runtime_error("single-host block readback mismatch");
			}
		}
		std::cout
		    << "{\"ok\":true,\"kind\":\"single_host_verification\",\"qualification\":\"local_enabled_regions_only\","
		    << Info(options, session) << "}" << std::endl;
	} else {
		const auto result =
		    Benchmark(session, store, options, snapshot.second, options.role, options.duration, options.block_bytes,
		              options.threads, options.working_set, options.readback, options.write_gbps, options.sample_seed);
		if (Take(RunBootstrap::ChecksumRegion(session, RegionKind::Shared, 0, snapshot.second, true)) !=
		    snapshot.first) {
			throw std::runtime_error("post-benchmark snapshot mismatch");
		}
		std::cout << result << std::endl;
	}
}

} // namespace

int32_t main(int32_t argc, char **argv) {
	try {
		std::vector<std::string> arguments;
		for (int32_t i = 1; i < argc; i++) {
			arguments.emplace_back(argv[i]);
		}
		if (!arguments.empty() && (arguments.front() == "--help" || arguments.front() == "help")) {
			std::cout
			    << "cxl_dm_tool verify|bench|worker [--backend memory|file|dax] [--copy nt|wb]\n"
			       "  --device PATH --offset BYTES --length BYTES --allow-write (file/DAX)\n"
			       "  --shared-bytes N --private-offset N --private-bytes N --block-bytes N\n"
			       "  --duration SECONDS --threads N --role read|spill|idle --working-set-bytes N --readback 0|1\n"
			       "  --write-GBps N (host budget; 0=unlimited) --content-seed N --sample-seed N\n";
			return 0;
		}
		const auto options = Parse(arguments);
		if (options.backend != "memory") {
			std::cerr << "Enabled device window: " << options.config.window.device_path
			          << " offset=" << options.config.window.device_offset << " length=" << options.config.window.length
			          << "; qualification overwrites configured S/Pi only.\n";
		}
		auto session = Open(options);
		auto store = Take(session.OpenPrivateStore({options.block_bytes}));
		if (options.command == "worker") {
			if (!Worker(session, store, options)) {
				return 1;
			}
		} else {
			Single(session, store, options);
		}
		session.Close();
		return 0;
	} catch (const std::exception &error) {
		std::cout << "{\"ok\":false,\"error\":" << Quote(error.what()) << "}" << std::endl;
		return 1;
	}
}
