#include "bootstrap.hpp"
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
	const std::vector<std::string> allowed {
	    "--backend",           "--device",  "--offset",   "--length",    "--shared-bytes", "--private-offset",
	    "--private-bytes",     "--host-id", "--run-id",   "--layout-id", "--copy",         "--block-bytes",
	    "--working-set-bytes", "--threads", "--duration", "--role",      "--readback",     "--allow-write",
	    "--publisher",         "--lock-dir"};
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
	    << ",\"layout_id\":" << options.config.layout_id << ",\"active_offset\":" << info.active_offset
	    << ",\"active_length\":" << info.active_length << ",\"device_capacity\":" << info.geometry.capacity_bytes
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

struct ThreadStats {
	idx_t operations = 0;
	idx_t read_bytes = 0;
	idx_t write_bytes = 0;
	idx_t checked_blocks = 0;
	uint64_t checksum_sink = 0;
	double seconds = 0;
	double warmup_seconds = 0;
	std::vector<uint64_t> latency_ns;
	bool samples_truncated = false;
	std::string error;
};

uint64_t Percentile(const std::vector<uint64_t> &sorted, double quantile) {
	if (sorted.empty()) {
		return 0;
	}
	return sorted[static_cast<idx_t>(std::ceil(quantile * sorted.size())) - 1];
}

std::string Benchmark(Session &session, PrivateBlockStore &store, const Options &options, idx_t snapshot_length,
                      const std::string &role, double seconds, idx_t block_bytes, idx_t threads, idx_t working_set,
                      bool readback) {
	if ((role != "read" && role != "spill" && role != "idle") || !std::isfinite(seconds) || seconds <= 0 ||
	    seconds > 3600 || threads == 0 || threads > 256 || block_bytes != options.block_bytes) {
		throw std::invalid_argument("invalid benchmark role/duration/threads/block size");
	}
	if (role == "read" && block_bytes > snapshot_length) {
		throw std::invalid_argument("read block exceeds snapshot");
	}
	const auto slots_per_thread = working_set / block_bytes / threads;
	if (role == "spill" && (slots_per_thread == 0 || slots_per_thread * threads > store.GetStats().capacity_blocks)) {
		throw std::invalid_argument("working set must provide >=1 slot/thread and fit private capacity");
	}
	auto reader = Take(session.OpenSnapshotReader("benchmark"));
	std::vector<ThreadStats> stats(threads);
	std::vector<std::thread> tasks;
	tasks.reserve(threads);
	std::atomic<bool> failed {false};
	std::atomic<idx_t> ready {0};
	std::atomic<bool> go {false};
	Clock::time_point measurement_start;
	const auto total_start = Clock::now();
	try {
		for (idx_t tid = 0; tid < threads; tid++) {
			tasks.emplace_back([&, tid] {
				auto &local = stats[tid];
				try {
					const auto warmup_start = Clock::now();
					local.latency_ns.reserve(65536);
					const auto payload = static_cast<uint8_t>(options.config.host_id + tid + 17);
					std::vector<uint8_t> input(block_bytes, payload);
					std::vector<uint8_t> output(block_bytes);
					std::vector<OwnedBlock> ring;
					std::vector<uint64_t> sequences;
					uint64_t sequence = 0;
					if (role == "spill") {
						ring.reserve(slots_per_thread);
						sequences.reserve(slots_per_thread);
						for (idx_t i = 0; i < slots_per_thread; i++) {
							Header(input, ++sequence);
							ring.push_back(Take(store.TryPut(ConstBytes::FromVector(input))));
							sequences.push_back(sequence);
						}
					}
					local.warmup_seconds = std::chrono::duration<double>(Clock::now() - warmup_start).count();
					ready.fetch_add(1, std::memory_order_release);
					while (!go.load(std::memory_order_acquire) && !failed.load(std::memory_order_relaxed)) {
						std::this_thread::sleep_for(std::chrono::microseconds(50));
					}
					if (failed.load(std::memory_order_relaxed)) {
						return;
					}
					const auto start = measurement_start;
					const auto deadline = start + std::chrono::duration<double>(seconds);
					if (role == "idle") {
						while (Clock::now() < deadline && !failed.load(std::memory_order_relaxed)) {
							if (session.Phase() != SessionPhase::Running) {
								throw std::runtime_error("session is no longer running");
							}
							std::this_thread::sleep_until(
							    std::min(deadline, Clock::now() + std::chrono::duration<double>(0.1)));
						}
					}
					while (role != "idle" && !failed.load(std::memory_order_relaxed) && Clock::now() < deadline) {
						const auto before = Clock::now();
						if (role == "spill") {
							const auto index = local.operations % slots_per_thread;
							if (readback) {
								Check(ring[index].ReadInto(MutableBytes::FromVector(output)));
								Header(input, sequences[index]);
								VerifyPayload(output, input);
								local.read_bytes += block_bytes;
								local.checked_blocks++;
							}
							ring[index].Reset();
							Header(input, ++sequence);
							ring[index] = Take(store.TryPut(ConstBytes::FromVector(input)));
							sequences[index] = sequence;
							local.write_bytes += block_bytes;
						} else {
							const auto blocks = snapshot_length / block_bytes;
							const auto index = (local.operations * threads + tid) % blocks;
							if (Take(reader.ReadInto(index * block_bytes, MutableBytes::FromVector(output))) !=
							    ReadOutcome::Hit) {
								throw std::runtime_error("benchmark snapshot contains uncovered range");
							}
							local.checksum_sink += output.front() + output.back();
							local.read_bytes += block_bytes;
						}
						if (local.operations % 64 == 0) {
							if (local.latency_ns.size() < 65536) {
								local.latency_ns.push_back(
								    std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - before)
								        .count());
							} else {
								local.samples_truncated = true;
							}
						}
						local.operations++;
					}
					local.seconds = std::chrono::duration<double>(Clock::now() - start).count();
					for (idx_t i = 0; i < ring.size(); i++) {
						Check(ring[i].ReadInto(MutableBytes::FromVector(output)));
						Header(input, sequences[i]);
						VerifyPayload(output, input);
						local.checked_blocks++;
					}
				} catch (const std::exception &error) {
					local.error = error.what();
					failed.store(true, std::memory_order_relaxed);
				}
			});
		}
	} catch (...) {
		failed.store(true, std::memory_order_relaxed);
		for (auto &task : tasks) {
			task.join();
		}
		throw;
	}
	while (ready.load(std::memory_order_acquire) != threads && !failed.load(std::memory_order_relaxed)) {
		std::this_thread::sleep_for(std::chrono::microseconds(50));
	}
	measurement_start = Clock::now();
	go.store(true, std::memory_order_release);
	for (auto &task : tasks) {
		task.join();
	}
	const auto wall_seconds = std::chrono::duration<double>(Clock::now() - total_start).count();
	idx_t operations = 0, reads = 0, writes = 0, checked = 0;
	uint64_t checksum_sink = 0;
	double measured = 0, warmup = 0;
	std::vector<uint64_t> samples;
	bool truncated = false;
	for (auto &entry : stats) {
		if (!entry.error.empty()) {
			throw std::runtime_error(entry.error);
		}
		operations += entry.operations;
		reads += entry.read_bytes;
		writes += entry.write_bytes;
		checked += entry.checked_blocks;
		checksum_sink += entry.checksum_sink;
		measured = std::max(measured, entry.seconds);
		warmup = std::max(warmup, entry.warmup_seconds);
		truncated = truncated || entry.samples_truncated;
		samples.insert(samples.end(), entry.latency_ns.begin(), entry.latency_ns.end());
	}
	std::sort(samples.begin(), samples.end());
	const auto stride = Take(PaddedSize(block_bytes, CACHE_LINE_SIZE));
	std::ostringstream out;
	out << std::setprecision(12) << "{\"ok\":true," << Info(options, session)
	    << ",\"kind\":\"foundation_microbenchmark\",\"role\":" << Quote(role) << ",\"threads\":" << threads
	    << ",\"block_bytes\":" << block_bytes << ",\"working_set_requested_bytes\":" << working_set
	    << ",\"retained_blocks\":" << (role == "spill" ? slots_per_thread * threads : 0)
	    << ",\"retained_capacity_bytes\":" << (role == "spill" ? slots_per_thread * threads * stride : 0)
	    << ",\"read_working_set_bytes\":" << (role == "read" ? snapshot_length / block_bytes * block_bytes : 0)
	    << ",\"snapshot_length\":" << snapshot_length << ",\"readback\":" << (readback ? "true" : "false")
	    << ",\"timed_readback_includes_content_comparison\":" << (readback ? "true" : "false")
	    << ",\"operations\":" << operations << ",\"read_bytes\":" << reads << ",\"write_bytes\":" << writes
	    << ",\"padded_write_bytes\":" << (role == "spill" ? operations * stride : 0)
	    << ",\"elapsed_seconds\":" << measured << ",\"wall_seconds\":" << wall_seconds
	    << ",\"warmup_seconds_max\":" << warmup << ",\"read_GBps\":" << (measured ? reads / measured / 1e9 : 0)
	    << ",\"write_GBps\":" << (measured ? writes / measured / 1e9 : 0)
	    << ",\"latency_p50_ns\":" << Percentile(samples, 0.50) << ",\"latency_p95_ns\":" << Percentile(samples, 0.95)
	    << ",\"latency_p99_ns\":" << Percentile(samples, 0.99)
	    << ",\"latency_sample_period\":64,\"latency_samples\":" << samples.size()
	    << ",\"latency_samples_truncated\":" << (truncated ? "true" : "false")
	    << ",\"validated_spill_blocks\":" << checked << ",\"read_checksum_sink\":" << checksum_sink
	    << ",\"validation\":\"spill_content_checks_and_snapshot_pre_post_checksum\""
	    << ",\"traffic_accounting\":\"software_payload_bytes_not_bus_transactions\"}";
	return out.str();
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
			std::string response = "{\"ok\":true}";
			if (command == "QUIT") {
				std::cout << response << std::endl;
				return true;
			} else if (command == "CLEAN") {
				Check(RunBootstrap::CleanPreviousUse(session));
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
			} else if (command == "BENCH") {
				std::string role;
				double duration;
				idx_t block, threads, working;
				uint32_t readback;
				if (!(input >> role >> duration >> block >> threads >> working >> readback) || readback > 1) {
					throw std::invalid_argument("invalid BENCH parameters");
				}
				response = Benchmark(session, store, options, snapshot_length, role, duration, block, threads, working,
				                     readback != 0);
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
	Check(RunBootstrap::FillPattern(session, RegionKind::Shared, 11));
	Check(RunBootstrap::VerifyPattern(session, RegionKind::Shared, 11));
	Check(RunBootstrap::FillPattern(session, RegionKind::Private, 29));
	Check(RunBootstrap::VerifyPattern(session, RegionKind::Private, 29));
	Check(RunBootstrap::VerifyPattern(session, RegionKind::Shared, 11));
	Check(RunBootstrap::FillPattern(session, RegionKind::Shared, 47));
	Check(RunBootstrap::VerifyPattern(session, RegionKind::Shared, 47));
	Check(RunBootstrap::VerifyPattern(session, RegionKind::Private, 29));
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
		const auto result = Benchmark(session, store, options, snapshot.second, options.role, options.duration,
		                              options.block_bytes, options.threads, options.working_set, options.readback);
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
			       "  --duration SECONDS --threads N --role read|spill|idle --working-set-bytes N --readback 0|1\n";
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
