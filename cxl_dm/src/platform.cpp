#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include "platform.hpp"
#include <cerrno>
#include <charconv>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <limits>
#include <string>
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/sysmacros.h>
#include <unistd.h>
#if defined(__x86_64__)
#include <cpuid.h>
#include <immintrin.h>
#endif

namespace cxl_dm {
namespace detail {
namespace {

class FileDescriptor {
public:
	FileDescriptor() noexcept = default;
	explicit FileDescriptor(int32_t value) noexcept : value_(value) {
	}
	~FileDescriptor() noexcept {
		if (value_ >= 0) {
			close(value_);
		}
	}
	FileDescriptor(const FileDescriptor &) = delete;
	FileDescriptor &operator=(const FileDescriptor &) = delete;
	FileDescriptor(FileDescriptor &&other) noexcept : value_(other.value_) {
		other.value_ = -1;
	}
	FileDescriptor &operator=(FileDescriptor &&other) noexcept {
		if (this != &other) {
			if (value_ >= 0) {
				close(value_);
			}
			value_ = other.value_;
			other.value_ = -1;
		}
		return *this;
	}
	int32_t Get() const noexcept {
		return value_;
	}

private:
	int32_t value_ = -1;
};

struct MappingDeleter {
	idx_t length = 0;
	void operator()(uint8_t *address) const noexcept {
		if (address != nullptr) {
			munmap(address, length);
		}
	}
};
using Mapping = std::unique_ptr<uint8_t[], MappingDeleter>;

Result<Mapping> MapRange(int32_t fd, idx_t offset, idx_t length, int32_t protection, bool anonymous) {
	const auto flags = anonymous ? MAP_PRIVATE | MAP_ANONYMOUS : MAP_SHARED;
	auto address = mmap(nullptr, length, protection, flags, fd, static_cast<off_t>(offset));
	if (address == MAP_FAILED) {
		return Result<Mapping>::FromError({ErrorCode::SystemError, errno});
	}
	return Result<Mapping>::FromValue(Mapping(static_cast<uint8_t *>(address), MappingDeleter {length}));
}

Result<idx_t> ReadNumber(const std::filesystem::path &path) {
	std::ifstream input(path);
	std::string value;
	if (!input || !(input >> value)) {
		return Result<idx_t>::FromError({ErrorCode::SystemError, errno ? errno : EIO});
	}
	idx_t number = 0;
	const auto result = std::from_chars(value.data(), value.data() + value.size(), number);
	if (result.ec != std::errc {} || result.ptr != value.data() + value.size()) {
		return Result<idx_t>::FromError({ErrorCode::InvalidArgument});
	}
	return Result<idx_t>::FromValue(number);
}

Result<FileDescriptor> AcquireLease(const SessionConfig &config, const struct stat &device, BackingKind kind) {
	if (config.lock_dir.empty()) {
		return Result<FileDescriptor>::FromError({ErrorCode::InvalidArgument});
	}
	if (mkdir(config.lock_dir.c_str(), 0700) != 0 && errno != EEXIST) {
		return Result<FileDescriptor>::FromError({ErrorCode::SystemError, errno});
	}
	FileDescriptor directory(open(config.lock_dir.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW));
	if (directory.Get() < 0) {
		return Result<FileDescriptor>::FromError({ErrorCode::SystemError, errno});
	}
	struct stat directory_status {};
	if (fstat(directory.Get(), &directory_status) != 0) {
		return Result<FileDescriptor>::FromError({ErrorCode::SystemError, errno});
	}
	if (directory_status.st_uid != geteuid() || (directory_status.st_mode & 0022) != 0) {
		return Result<FileDescriptor>::FromError({ErrorCode::InvalidArgument});
	}
	const auto name =
	    kind == BackingKind::Dax
	        ? "dax-" + std::to_string(major(device.st_rdev)) + "-" + std::to_string(minor(device.st_rdev)) + ".lock"
	        : "file-" + std::to_string(device.st_dev) + "-" + std::to_string(device.st_ino) + ".lock";
	FileDescriptor lock(openat(directory.Get(), name.c_str(), O_RDWR | O_CREAT | O_CLOEXEC | O_NOFOLLOW, 0600));
	if (lock.Get() < 0) {
		return Result<FileDescriptor>::FromError({ErrorCode::SystemError, errno});
	}
	struct stat lock_status {};
	if (fstat(lock.Get(), &lock_status) != 0) {
		return Result<FileDescriptor>::FromError({ErrorCode::SystemError, errno});
	}
	if (!S_ISREG(lock_status.st_mode) || lock_status.st_uid != geteuid() || lock_status.st_nlink != 1 ||
	    (lock_status.st_mode & 0022) != 0) {
		return Result<FileDescriptor>::FromError({ErrorCode::InvalidArgument});
	}
	struct flock region_lock {};
	region_lock.l_type = F_WRLCK;
	region_lock.l_whence = SEEK_SET;
	region_lock.l_start = static_cast<off_t>(config.window.device_offset);
	region_lock.l_len = static_cast<off_t>(config.window.length);
	region_lock.l_pid = 0;
	if (fcntl(lock.Get(), F_OFD_SETLK, &region_lock) != 0) {
		const auto native_error = errno;
		const auto code = native_error == EAGAIN || native_error == EACCES ? ErrorCode::Busy : ErrorCode::SystemError;
		return Result<FileDescriptor>::FromError({code, native_error});
	}
	return Result<FileDescriptor>::FromValue(std::move(lock));
}

bool Overlaps(ConstBytes source, MutableBytes destination) {
	if (source.IsEmpty() || destination.IsEmpty()) {
		return false;
	}
	const auto start = reinterpret_cast<uintptr_t>(std::addressof(BytesAccess::First(source)));
	const auto target = reinterpret_cast<uintptr_t>(std::addressof(BytesAccess::First(destination)));
	return start <= target ? target - start < source.Size() : start - target < destination.Size();
}

Status FlushRange(ConstBytes bytes) {
	if (bytes.IsEmpty()) {
		return {};
	}
#if defined(__x86_64__)
	uint32_t eax = 0, ebx = 0, ecx = 0, edx = 0;
	if (!__get_cpuid(1, &eax, &ebx, &ecx, &edx) || (edx & (1U << 19)) == 0 ||
	    ((ebx >> 8) & 0xff) * 8 != CACHE_LINE_SIZE) {
		return {ErrorCode::UnsupportedPlatform};
	}
	bool optimized = false;
	if (__get_cpuid_count(7, 0, &eax, &ebx, &ecx, &edx)) {
		optimized = (ebx & (1U << 23)) != 0;
	}
	const auto address = std::addressof(BytesAccess::First(bytes));
	idx_t position = 0;
	while (position < bytes.Size()) {
		if (optimized) {
			asm volatile("clflushopt (%0)" : : "r"(address + position) : "memory");
		} else {
			_mm_clflush(address + position);
		}
		const auto step = CACHE_LINE_SIZE - (reinterpret_cast<uintptr_t>(address + position) % CACHE_LINE_SIZE);
		if (step >= bytes.Size() - position) {
			break;
		}
		position += step;
	}
	_mm_mfence();
	return {};
#else
	return {ErrorCode::UnsupportedPlatform};
#endif
}

} // namespace

struct PlatformWindow::Impl {
	SessionConfig config;
	SessionInfo info;
	FileDescriptor lease;
	FileDescriptor device;
	Mapping shared {nullptr, MappingDeleter {}};
	Mapping private_region {nullptr, MappingDeleter {}};
	bool shared_sealed = false;
};

PlatformWindow::PlatformWindow(std::unique_ptr<Impl> impl) noexcept : impl_(std::move(impl)) {
}
PlatformWindow::~PlatformWindow() noexcept = default;

Result<std::unique_ptr<PlatformWindow>> PlatformWindow::Open(const SessionConfig &config, BackingKind kind) {
	auto impl = std::make_unique<Impl>();
	impl->config = config;
	impl->info.backing = kind;
	impl->info.active_offset = config.window.device_offset;
	impl->info.active_length = config.window.length;
	if (config.copy_mode != CopyMode::WriteBack && config.copy_mode != CopyMode::NonTemporal) {
		return Result<std::unique_ptr<PlatformWindow>>::FromError({ErrorCode::InvalidArgument});
	}
	if (config.copy_mode == CopyMode::NonTemporal && !SupportsNonTemporal()) {
		return Result<std::unique_ptr<PlatformWindow>>::FromError({ErrorCode::UnsupportedPlatform});
	}
	const auto page_size = sysconf(_SC_PAGESIZE);
	if (page_size <= 0) {
		return Result<std::unique_ptr<PlatformWindow>>::FromError({ErrorCode::UnsupportedPlatform});
	}
	if (kind == BackingKind::Memory) {
		if (config.window.device_offset > std::numeric_limits<idx_t>::max() - config.window.length) {
			return Result<std::unique_ptr<PlatformWindow>>::FromError({ErrorCode::OutOfRange});
		}
		impl->info.geometry = {config.window.device_offset + config.window.length, static_cast<idx_t>(page_size)};
	} else {
		if (kind != BackingKind::File && kind != BackingKind::Dax) {
			return Result<std::unique_ptr<PlatformWindow>>::FromError({ErrorCode::InvalidArgument});
		}
		impl->device = FileDescriptor(open(config.window.device_path.c_str(), O_RDWR | O_CLOEXEC));
		if (impl->device.Get() < 0) {
			return Result<std::unique_ptr<PlatformWindow>>::FromError({ErrorCode::SystemError, errno});
		}
		struct stat device_status {};
		if (fstat(impl->device.Get(), &device_status) != 0) {
			return Result<std::unique_ptr<PlatformWindow>>::FromError({ErrorCode::SystemError, errno});
		}
		if (kind == BackingKind::File) {
			if (!S_ISREG(device_status.st_mode) || device_status.st_size < 0) {
				return Result<std::unique_ptr<PlatformWindow>>::FromError({ErrorCode::InvalidArgument});
			}
			impl->info.geometry = {static_cast<idx_t>(device_status.st_size), static_cast<idx_t>(page_size)};
		} else {
			if (!S_ISCHR(device_status.st_mode)) {
				return Result<std::unique_ptr<PlatformWindow>>::FromError({ErrorCode::InvalidArgument});
			}
			const auto sysfs =
			    std::filesystem::path("/sys/dev/char") /
			    (std::to_string(major(device_status.st_rdev)) + ":" + std::to_string(minor(device_status.st_rdev)));
			auto capacity = ReadNumber(sysfs / "size");
			auto alignment = ReadNumber(sysfs / "align");
			if (!capacity.Ok()) {
				return Result<std::unique_ptr<PlatformWindow>>::FromError(capacity.Error());
			}
			if (!alignment.Ok()) {
				return Result<std::unique_ptr<PlatformWindow>>::FromError(alignment.Error());
			}
			impl->info.geometry = {capacity.Value(), alignment.Value()};
		}
		const auto valid = ValidateConfig(config, impl->info.geometry);
		if (!valid.Ok()) {
			return Result<std::unique_ptr<PlatformWindow>>::FromError(valid);
		}
		auto lease = AcquireLease(config, device_status, kind);
		if (!lease.Ok()) {
			return Result<std::unique_ptr<PlatformWindow>>::FromError(lease.Error());
		}
		impl->lease = std::move(lease).TakeValue();
	}
	const auto valid = ValidateConfig(config, impl->info.geometry);
	if (!valid.Ok()) {
		return Result<std::unique_ptr<PlatformWindow>>::FromError(valid);
	}
	const auto anonymous = kind == BackingKind::Memory;
	auto shared =
	    MapRange(impl->device.Get(), anonymous ? 0 : config.window.device_offset + config.shared_range.offset,
	             config.shared_range.length, config.publisher ? PROT_READ | PROT_WRITE : PROT_READ, anonymous);
	if (!shared.Ok()) {
		return Result<std::unique_ptr<PlatformWindow>>::FromError(shared.Error());
	}
	impl->shared = std::move(shared).TakeValue();
	auto private_region =
	    MapRange(impl->device.Get(), anonymous ? 0 : config.window.device_offset + config.private_range.offset,
	             config.private_range.length, PROT_READ | PROT_WRITE, anonymous);
	if (!private_region.Ok()) {
		return Result<std::unique_ptr<PlatformWindow>>::FromError(private_region.Error());
	}
	impl->private_region = std::move(private_region).TakeValue();
	return Result<std::unique_ptr<PlatformWindow>>::FromValue(
	    std::unique_ptr<PlatformWindow>(new PlatformWindow(std::move(impl))));
}

Result<ConstBytes> PlatformWindow::ReadRegion(RegionKind kind, idx_t offset, idx_t length) const {
	if (kind != RegionKind::Shared && kind != RegionKind::Private) {
		return Result<ConstBytes>::FromError({ErrorCode::InvalidArgument});
	}
	const auto &range = kind == RegionKind::Shared ? impl_->config.shared_range : impl_->config.private_range;
	if (!Contains(range.length, offset, length)) {
		return Result<ConstBytes>::FromError({ErrorCode::OutOfRange});
	}
	if (length == 0) {
		return Result<ConstBytes>::FromValue(ConstBytes::Empty());
	}
	const auto &mapping = kind == RegionKind::Shared ? impl_->shared : impl_->private_region;
	return Result<ConstBytes>::FromValue(ConstBytes::FromFirstByte(mapping[offset], length));
}

Result<MutableBytes> PlatformWindow::WriteRegion(RegionKind kind, idx_t offset, idx_t length) {
	if (kind != RegionKind::Shared && kind != RegionKind::Private) {
		return Result<MutableBytes>::FromError({ErrorCode::InvalidArgument});
	}
	if (kind == RegionKind::Shared && (!impl_->config.publisher || impl_->shared_sealed)) {
		return Result<MutableBytes>::FromError({ErrorCode::NotReady});
	}
	const auto &range = kind == RegionKind::Shared ? impl_->config.shared_range : impl_->config.private_range;
	if (!Contains(range.length, offset, length)) {
		return Result<MutableBytes>::FromError({ErrorCode::OutOfRange});
	}
	if (length == 0) {
		return Result<MutableBytes>::FromValue(MutableBytes::Empty());
	}
	auto &mapping = kind == RegionKind::Shared ? impl_->shared : impl_->private_region;
	return Result<MutableBytes>::FromValue(MutableBytes::FromFirstByte(mapping[offset], length));
}

Status PlatformWindow::SealShared() {
	if (impl_->shared_sealed) {
		return {};
	}
	if (mprotect(impl_->shared.get(), impl_->config.shared_range.length, PROT_READ) != 0) {
		return {ErrorCode::SystemError, errno};
	}
	impl_->shared_sealed = true;
	return {};
}

Status PlatformWindow::CleanEntireWindow() {
	if (impl_->info.backing == BackingKind::Memory) {
		auto shared = ReadRegion(RegionKind::Shared, 0, impl_->config.shared_range.length);
		auto status = FlushRange(shared.Value());
		if (!status.Ok()) {
			return status;
		}
		return FlushRange(ReadRegion(RegionKind::Private, 0, impl_->config.private_range.length).Value());
	}
	auto all = MapRange(impl_->device.Get(), impl_->config.window.device_offset, impl_->config.window.length, PROT_READ,
	                    false);
	if (!all.Ok()) {
		return all.Error();
	}
	return FlushRange(ConstBytes::FromFirstByte(all.Value()[0], impl_->config.window.length));
}

SessionInfo PlatformWindow::Info() const {
	return impl_->info;
}

bool SupportsNonTemporal() noexcept {
#if defined(__x86_64__)
	return true;
#else
	return false;
#endif
}

Status CopyOut(ConstBytes source, MutableBytes destination) {
	if (source.Size() != destination.Size()) {
		return {ErrorCode::SizeMismatch};
	}
	if (source.IsEmpty()) {
		return {};
	}
	if (Overlaps(source, destination)) {
		return {ErrorCode::InvalidArgument};
	}
	std::memcpy(std::addressof(BytesAccess::First(destination)), std::addressof(BytesAccess::First(source)),
	            source.Size());
	return {};
}

Status CopyPadded(ConstBytes source, MutableBytes destination, CopyMode mode) {
	auto padded = PaddedSize(source.Size(), CACHE_LINE_SIZE);
	if (!padded.Ok()) {
		return padded.Error();
	}
	if (padded.Value() != destination.Size()) {
		return {ErrorCode::SizeMismatch};
	}
	if (mode != CopyMode::WriteBack && mode != CopyMode::NonTemporal) {
		return {ErrorCode::InvalidArgument};
	}
	if (source.IsEmpty()) {
		return {};
	}
	if (Overlaps(source, destination)) {
		return {ErrorCode::InvalidArgument};
	}
	const auto input = std::addressof(BytesAccess::First(source));
	const auto output = std::addressof(BytesAccess::First(destination));
	if (mode == CopyMode::WriteBack) {
		std::memcpy(output, input, source.Size());
		std::memset(output + source.Size(), 0, destination.Size() - source.Size());
		return {};
	}
#if defined(__x86_64__)
	if (reinterpret_cast<uintptr_t>(output) % CACHE_LINE_SIZE != 0) {
		return {ErrorCode::InvalidArgument};
	}
	const auto complete = source.Size() - source.Size() % CACHE_LINE_SIZE;
	for (idx_t offset = 0; offset < complete; offset += sizeof(uint64_t)) {
		uint64_t word;
		std::memcpy(&word, input + offset, sizeof(word));
		_mm_stream_si64(reinterpret_cast<long long *>(output + offset), static_cast<long long>(word));
	}
	if (complete < source.Size()) {
		alignas(64) std::array<uint8_t, CACHE_LINE_SIZE> tail {};
		std::memcpy(tail.data(), input + complete, source.Size() - complete);
		for (idx_t offset = 0; offset < CACHE_LINE_SIZE; offset += sizeof(uint64_t)) {
			uint64_t word;
			std::memcpy(&word, tail.data() + offset, sizeof(word));
			_mm_stream_si64(reinterpret_cast<long long *>(output + complete + offset), static_cast<long long>(word));
		}
	}
	// LocalComplete orders the NT writes before subsequent local reads as well.
	_mm_mfence();
	return {};
#else
	return {ErrorCode::UnsupportedPlatform};
#endif
}

Status PublishRange(ConstBytes bytes) {
	return FlushRange(bytes);
}
Status PrepareForRead(ConstBytes bytes) {
	return FlushRange(bytes);
}

} // namespace detail
} // namespace cxl_dm
