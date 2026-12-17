#pragma once

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/scheme/scheme_pathid.h>
#include <ydb/core/scheme_object_events/external/coro/coro_context.h>
#include <ydb/core/scheme_object_events/external/coro/retry_policy.h>
#include <ydb/core/scheme_object_events/models/result.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>

#include <util/generic/strbuf.h>
#include <util/generic/string.h>

#include <optional>

namespace NKikimr::NSchemeObjectEvents::NCoro {

struct TSchemeCache {
    struct TDescribePath {
        static constexpr TStringBuf Name = "SchemeCache::DescribePath";

        struct TRequest {
            TPathId PathId;
            TString Path;
            ui64 MinVersion = 0;
            bool SyncVersion = false;
        };

        struct TResponse {
            TPathId PathId;
            TString Path;
            ui64 GeneralVersion = 0;
            NSchemeCache::TSchemeCacheNavigate::EKind Kind =
                NSchemeCache::TSchemeCacheNavigate::KindUnknown;
            std::optional<NKikimrSchemeOp::TResourcePoolDescription> ResourcePool;
            std::optional<NKikimrSchemeOp::TPersQueueGroupDescription> PersQueueGroup;
        };

        using TResult = TAwaitResult<TResponse>;

        static TResult ExecuteAction(
            const TRequest& request,
            TCoroRuntime& runtime,
            const TRetryPolicy& retryPolicy);
    };
};

}
