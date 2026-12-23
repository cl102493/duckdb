#pragma once

#include "cxl_dm/config.hpp"
#include <memory>

namespace cxl_dm {
namespace detail {
struct StoreState;
}

struct DiagnosticKey {
	RunId run_id;
	uint32_t host_id = 0;
	uint32_t store_id = 0;
	idx_t slot_id = 0;
	uint64_t generation = 0;
};

class OwnedBlock {
public:
	OwnedBlock() noexcept;
	OwnedBlock(const OwnedBlock &) = delete;
	OwnedBlock &operator=(const OwnedBlock &) = delete;
	OwnedBlock(OwnedBlock &&other) noexcept;
	OwnedBlock &operator=(OwnedBlock &&other) noexcept;
	~OwnedBlock() noexcept;

	bool Valid() const noexcept;
	idx_t StoredSize() const noexcept;
	idx_t CapacityCharge() const noexcept;
	Status ReadInto(MutableBytes destination) const;
	void Reset() noexcept;
	std::optional<DiagnosticKey> PeekKey() const noexcept;

private:
	OwnedBlock(std::shared_ptr<detail::StoreState> state, idx_t slot, uint64_t generation, idx_t size) noexcept;
	std::shared_ptr<detail::StoreState> state_;
	idx_t slot_ = 0;
	uint64_t generation_ = 0;
	idx_t size_ = 0;
	friend class PrivateBlockStore;
};

} // namespace cxl_dm
