#pragma once

#include "internal.hpp"

namespace cxl_dm {
namespace detail {

// Trusted setup API; not installed as part of the application interface.
class RunBootstrap {
public:
	static Result<Session> OpenMemory(const SessionConfig &config);
	static Result<Session> OpenFile(const SessionConfig &config);
	static Status CleanPreviousUse(Session &session);
	static Status WriteRegion(Session &session, RegionKind region, idx_t offset, ConstBytes source);
	static Status ReadRegion(Session &session, RegionKind region, idx_t offset, MutableBytes destination,
	                         bool prepare = true);
	static Status FillPattern(Session &session, RegionKind region, uint64_t seed);
	static Status VerifyPattern(Session &session, RegionKind region, uint64_t seed, bool prepare = true);
	static Status SealShared(Session &session);
	static Result<uint64_t> ChecksumRegion(Session &session, RegionKind region, idx_t offset, idx_t length,
	                                       bool prepare = false);
	static Status PrepareSnapshot(Session &session, const SnapshotManifest &manifest, const PhaseNotice &ready);
	static Status AcceptStart(Session &session, const PhaseNotice &start);
	static void Abort(Session &session) noexcept;
};

uint64_t PatternWord(uint64_t seed, idx_t word_index) noexcept;
uint64_t Checksum(ConstBytes bytes) noexcept;

} // namespace detail
} // namespace cxl_dm
