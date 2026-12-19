#pragma once

#include <ydb/core/scheme/scheme_pathid.h>
#include <ydb/core/tx/replication/scheme_events/async/async_context.h>
#include <ydb/core/tx/replication/scheme_events/async/result.h>
#include <ydb/core/tx/replication/scheme_events/async/retry_policy.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/library/actors/async/async.h>

#include <util/generic/strbuf.h>
#include <util/generic/string.h>

namespace NKikimr::NReplication::NSchemeEvents::NAsync {

struct TSchemeCache {
    struct TDescribePath {
        static constexpr TStringBuf Name = "SchemeCache::DescribePath";

        struct TRequest {
            TPathId PathId;
            TString Path;
            ui64 MinVersion = 0;
            bool SyncVersion = false;
            NSchemeCache::TSchemeCacheNavigate::EOp Operation =
                NSchemeCache::TSchemeCacheNavigate::OpPath;
        };

        struct TResponse {
            TPathId PathId;
            TString Path;
            ui64 GeneralVersion = 0;
            NSchemeCache::TSchemeCacheNavigate::TEntry Entry;
        };

        using TResult = TCallResult<TResponse>;

        static NActors::async<TResult> ExecuteAction(
            TRequest request,
            TRetryPolicy retryPolicy);
    };
};

static_assert(CAsyncAction<TSchemeCache::TDescribePath>);

}
