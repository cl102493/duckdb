#pragma once

#include "cxl_dm/config.hpp"
#include <memory>

namespace cxl_dm {
namespace detail {

enum class RegionKind : uint8_t { Shared, Private };

class PlatformWindow {
public:
	static Result<std::unique_ptr<PlatformWindow>> Open(const SessionConfig &config, BackingKind kind);
	~PlatformWindow() noexcept;
	PlatformWindow(const PlatformWindow &) = delete;
	PlatformWindow &operator=(const PlatformWindow &) = delete;

	Result<ConstBytes> ReadRegion(RegionKind kind, idx_t offset, idx_t length) const;
	Result<MutableBytes> WriteRegion(RegionKind kind, idx_t offset, idx_t length);
	Status SealShared();
	Status CleanEntireWindow();
	SessionInfo Info() const;

private:
	struct Impl;
	explicit PlatformWindow(std::unique_ptr<Impl> impl) noexcept;
	std::unique_ptr<Impl> impl_;
};

Status CopyPadded(ConstBytes source, MutableBytes destination, CopyMode mode);
Status CopyOut(ConstBytes source, MutableBytes destination);
Status PublishRange(ConstBytes bytes);
Status PrepareForRead(ConstBytes bytes);
bool SupportsNonTemporal() noexcept;

} // namespace detail
} // namespace cxl_dm
