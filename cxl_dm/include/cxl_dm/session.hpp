#pragma once

#include "cxl_dm/private_block_store.hpp"
#include "cxl_dm/snapshot_reader.hpp"
#include <string_view>

namespace cxl_dm {
namespace detail {
class RunBootstrap;
}

class Session {
public:
	static Result<Session> Open(const SessionConfig &config);
	Session(const Session &) = delete;
	Session &operator=(const Session &) = delete;
	Session(Session &&other) noexcept;
	Session &operator=(Session &&other) noexcept;
	~Session() noexcept;

	Result<PrivateBlockStore> OpenPrivateStore(const StoreConfig &config);
	Result<SnapshotReader> OpenSnapshotReader(std::string_view expected_file_identity) const;
	SessionPhase Phase() const noexcept;
	SessionInfo GetInfo() const;
	void Close() noexcept;

private:
	explicit Session(std::shared_ptr<detail::SessionState> state) noexcept;
	std::shared_ptr<detail::SessionState> state_;
	friend class detail::RunBootstrap;
};

} // namespace cxl_dm
