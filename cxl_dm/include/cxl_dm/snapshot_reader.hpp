#pragma once

#include "cxl_dm/config.hpp"
#include <memory>

namespace cxl_dm {
namespace detail {
struct SessionState;
}

enum class ReadOutcome : uint8_t { Hit, NotCovered };

class SnapshotReader {
public:
	SnapshotReader(const SnapshotReader &) = delete;
	SnapshotReader &operator=(const SnapshotReader &) = delete;
	SnapshotReader(SnapshotReader &&other) noexcept;
	SnapshotReader &operator=(SnapshotReader &&other) noexcept;
	~SnapshotReader() noexcept;

	Result<ReadOutcome> ReadInto(idx_t file_offset, MutableBytes destination) const;

private:
	explicit SnapshotReader(std::shared_ptr<detail::SessionState> state) noexcept;
	std::shared_ptr<detail::SessionState> state_;
	friend class Session;
};

} // namespace cxl_dm
