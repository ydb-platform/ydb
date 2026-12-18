#pragma once

#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/scheme/scheme_pathid.h>
#include <ydb/core/tx/replication/scheme_events/coro/coro_context.h>
#include <ydb/core/tx/replication/scheme_events/coro/result.h>
#include <ydb/core/tx/replication/scheme_events/coro/retry_policy.h>

#include <util/generic/strbuf.h>
#include <util/generic/string.h>

namespace NKikimr::NReplication::NSchemeEvents::NCoro {

struct TSchemeShard {
    struct TDescribeScheme {
        static constexpr TStringBuf Name = "SchemeShard::DescribeScheme";

        struct TRequest {
            ui64 TabletId = 0;
            TPathId PathId;
            TString Path;
            bool ReturnSecretValue = false;
            bool ShowPrivateTable = false;
            bool ReturnChildren = false;
            bool ReturnPartitioningInfo = false;
            bool ReturnPartitionConfig = true;
        };

        using TResponse = NKikimrScheme::TEvDescribeSchemeResult;
        using TResult = TAwaitResult<TResponse>;

        static TResult ExecuteAction(
            const TRequest& request,
            TCoroRuntime& runtime,
            const TRetryPolicy& retryPolicy);
    };

    struct TDescribeLogin {
        static constexpr TStringBuf Name = "SchemeShard::DescribeLogin";

        struct TRequest {
            ui64 TabletId = 0;
            TString User;
        };

        using TResponse = NKikimrScheme::TEvListUsersResult;
        using TResult = TAwaitResult<TResponse>;

        static TResult ExecuteAction(
            const TRequest& request,
            TCoroRuntime& runtime,
            const TRetryPolicy& retryPolicy);
    };
};

}
