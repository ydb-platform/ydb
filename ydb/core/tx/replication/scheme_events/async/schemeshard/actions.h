#pragma once

#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/scheme/scheme_pathid.h>
#include <ydb/core/tx/replication/scheme_events/async/async_context.h>
#include <ydb/core/tx/replication/scheme_events/async/result.h>
#include <ydb/core/tx/replication/scheme_events/async/retry_policy.h>
#include <ydb/library/actors/async/async.h>

#include <util/generic/strbuf.h>
#include <util/generic/string.h>

namespace NKikimr::NReplication::NSchemeEvents::NAsync {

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
        using TResult = TCallResult<TResponse>;

        static NActors::async<TResult> ExecuteAction(
            TRequest request,
            TRetryPolicy retryPolicy);
    };

    struct TDescribeLogin {
        static constexpr TStringBuf Name = "SchemeShard::DescribeLogin";

        struct TRequest {
            ui64 TabletId = 0;
            TString User;
        };

        using TResponse = NKikimrScheme::TEvListUsersResult;
        using TResult = TCallResult<TResponse>;

        static NActors::async<TResult> ExecuteAction(
            TRequest request,
            TRetryPolicy retryPolicy);
    };
};

static_assert(CAsyncAction<TSchemeShard::TDescribeScheme>);
static_assert(CAsyncAction<TSchemeShard::TDescribeLogin>);

}
