#pragma once

#include <ydb/core/scheme_object_events/external/coro/coro_context.h>
#include <ydb/core/scheme_object_events/external/coro/retry_policy.h>
#include <ydb/core/scheme_object_events/models/result.h>

#include <util/generic/strbuf.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>

namespace NKikimr::NSchemeObjectEvents::NCoro {

struct TSchemeShard {
    struct TDescribeLogin {
        static constexpr TStringBuf Name = "SchemeShard::DescribeLogin";

        struct TUserSnapshot {
            TString Name;
            bool IsEnabled = false;
            bool IsLockedOut = false;
            TString PasswordHashes;
        };

        struct TRequest {
            ui64 TabletId = 0;
            TString User;
        };

        struct TResponse {
            TVector<TUserSnapshot> Users;
        };

        using TResult = TAwaitResult<TResponse>;

        static TResult ExecuteAction(
            const TRequest& request,
            TCoroRuntime& runtime,
            const TRetryPolicy& retryPolicy);
    };
};

}
