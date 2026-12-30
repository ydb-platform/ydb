#pragma once

#include <ydb/library/actors/core/monotonic.h>

#include <library/cpp/cache/cache.h>

#include <util/digest/multi.h>
#include <util/generic/strbuf.h>

namespace NKikimr::NGRpcService {

// Owned by one proxy actor. Store only fingerprints of client-controlled strings.
class TListEndpointsLogThrottler {
public:
    explicit TListEndpointsLogThrottler(size_t capacity = 4096)
        : NextLogTime(capacity)
    {}

    bool ShouldLog(TStringBuf database, TStringBuf sdkBuildInfo, NActors::TMonotonic now) {
        const auto key = MultiHash(database, sdkBuildInfo);
        auto it = NextLogTime.Find(key);
        if (it != NextLogTime.End() && now < it.Value()) {
            return false;
        }
        NextLogTime.Update(key, now + TDuration::Minutes(5));
        return true;
    }

private:
    TLRUCache<size_t, NActors::TMonotonic> NextLogTime;
};

} // namespace NKikimr::NGRpcService
