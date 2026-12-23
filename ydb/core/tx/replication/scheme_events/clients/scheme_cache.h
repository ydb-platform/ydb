#pragma once

#include "call_result.h"

#include <ydb/core/scheme/scheme_pathid.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/library/actors/async/async.h>

#include <optional>

namespace NKikimr::NReplication::NSchemeEvents {

class ISchemeCacheClient {
public:
    using TPathEntry = NSchemeCache::TSchemeCacheNavigate::TEntry;
    using TDescribePathResult = TCallResult<std::optional<TPathEntry>>;

    virtual ~ISchemeCacheClient() = default;

    virtual NActors::async<TDescribePathResult> DescribePath(TPathId pathId, ui64 minVersion) const = 0;
};

class TSchemeCacheClient final : public ISchemeCacheClient {
public:
    NActors::async<TDescribePathResult> DescribePath(TPathId pathId, ui64 minVersion) const override;
};

}
