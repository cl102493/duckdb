#pragma once

#include "cxl_dm/owned_block.hpp"

namespace cxl_dm {

struct StoreStats {
	idx_t stored_written_bytes = 0;
	idx_t stored_read_bytes = 0;
	idx_t padded_written_bytes = 0;
	idx_t reserved_bytes = 0;
	idx_t peak_reserved_bytes = 0;
	idx_t live_blocks = 0;
	idx_t writing_blocks = 0;
	idx_t capacity_blocks = 0;
	idx_t put_no_space = 0;
	idx_t put_unsupported_size = 0;
	idx_t put_errors = 0;
	uint64_t write_nanoseconds = 0;
	uint64_t read_nanoseconds = 0;
};

class PrivateBlockStore {
public:
	PrivateBlockStore(const PrivateBlockStore &) = delete;
	PrivateBlockStore &operator=(const PrivateBlockStore &) = delete;
	PrivateBlockStore(PrivateBlockStore &&other) noexcept;
	PrivateBlockStore &operator=(PrivateBlockStore &&other) noexcept;
	~PrivateBlockStore() noexcept;

	Result<OwnedBlock> TryPut(ConstBytes source);
	StoreStats GetStats() const;

private:
	explicit PrivateBlockStore(std::shared_ptr<detail::StoreState> state) noexcept;
	std::shared_ptr<detail::StoreState> state_;
	friend class Session;
};

} // namespace cxl_dm
