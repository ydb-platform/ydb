#pragma once
#include "event_ids.h"

#include <ydb/library/actors/core/events.h>
#include <ydb/library/yql/providers/common/db_id_async_resolver/db_async_resolver.h>
#include <ydb/library/yql/providers/common/db_id_async_resolver/mdb_endpoint_generator.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/status/status.h>

#include <util/digest/multi.h>
#include <yql/essentials/public/issue/yql_issue.h>

namespace NFq {

struct TEvents {
    struct TEvEndpointResponse: NActors::TEventLocal<TEvEndpointResponse, TEventIds::EvEndpointResponse> {
        NYql::TDatabaseResolverResponse DbResolverResponse;

        explicit TEvEndpointResponse(NYql::TDatabaseResolverResponse&& response) noexcept
            : DbResolverResponse(std::move(response))
        {
        }
    };

    struct TEvEndpointRequest: NActors::TEventLocal<TEvEndpointRequest, TEventIds::EvEndpointRequest> {
        const NYql::IDatabaseAsyncResolver::TDatabaseAuthMap DatabaseIds;
        TString YdbMvpEndpoint;
        TString MdbGateway;
        TString TraceId;
        const NYql::IMdbEndpointGenerator::TPtr MdbEndpointGenerator;

        TEvEndpointRequest(const NYql::IDatabaseAsyncResolver::TDatabaseAuthMap& databaseIds, const TString& ydbMvpEndpoint,
            const TString& mdbGateway, const TString& traceId, const NYql::IMdbEndpointGenerator::TPtr& mdbEndpointGenerator)
            : DatabaseIds(databaseIds)
            , YdbMvpEndpoint(ydbMvpEndpoint)
            , MdbGateway(mdbGateway)
            , TraceId(traceId)
            , MdbEndpointGenerator(mdbEndpointGenerator)
        {
        }
    };

    struct TEvSchemaCreated: public NActors::TEventLocal<TEvSchemaCreated, TEventIds::EvSchemaCreated> {
        explicit TEvSchemaCreated(NYdb::TStatus result)
            : Result(std::move(result))
        {
        }

        NYdb::TStatus Result;
    };

    struct TEvSchemaDeleted: public NActors::TEventLocal<TEvSchemaDeleted, TEventIds::EvSchemaDeleted> {
        explicit TEvSchemaDeleted(NYdb::TStatus result)
            : Result(std::move(result))
        {
        }

        NYdb::TStatus Result;
    };

    struct TEvSchemaUpdated: public NActors::TEventLocal<TEvSchemaUpdated, TEventIds::EvSchemaUpdated> {
        explicit TEvSchemaUpdated(NYdb::TStatus result)
            : Result(std::move(result))
        {
        }

        NYdb::TStatus Result;
    };

    struct TEvEffectApplicationResult: public NActors::TEventLocal<TEvEffectApplicationResult, TEventIds::EvEffectApplicationResult> {
        explicit TEvEffectApplicationResult(const NYql::TIssues& issues, bool fataError = false)
            : Issues(issues)
            , FatalError(fataError)
        {
        }

        NYql::TIssues Issues;
        const bool FatalError;
    };
};

}   // namespace NFq

template <>
struct THash<NYql::TDatabaseAuth> {
    inline ui64 operator()(const NYql::TDatabaseAuth& x) const noexcept {
        return MultiHash(x.StructuredToken, x.AddBearerToToken);
    }
};
