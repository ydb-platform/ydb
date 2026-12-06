#pragma once

#include <atomic>
#include <stop_token>
#include <string>

namespace NYdbGrpc::inline Dev {

struct TChannelLifetime {
    explicit TChannelLifetime(bool trackCalls)
        : CacheKey('\0' + std::to_string(NextId_.fetch_add(1, std::memory_order_relaxed)))
        , Calls(trackCalls ? std::stop_source{} : std::stop_source{std::nostopstate})
    {}

    // The NUL prefix keeps discovery generations separate from ordinary host:port cache keys.
    const std::string CacheKey;
    std::atomic_bool Retired{false};
    std::stop_source Calls;

private:
    inline static std::atomic_uint64_t NextId_{0};
};

} // namespace NYdbGrpc
