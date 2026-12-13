#pragma once

#include <ydb/core/kqp/common/compilation/column_expressions.h>

#include <util/generic/ptr.h>

#include <memory>

namespace NKikimrConfig {
class TTableServiceConfig;
}

namespace NKikimr::NKqp {

struct TKqpSettings;
struct TModuleResolverState;

struct TEvColumnExpressionValidationDone
    : TEventLocal<TEvColumnExpressionValidationDone, EventSpaceBegin(TEvents::ES_PRIVATE)>
{
    TEvColumnExpressionValidationDone(TActorId owner,
        THolder<NPrivateEvents::TEvValidateColumnExpressionsResponse> response)
        : Owner(owner)
        , Response(std::move(response))
    {}

    const TActorId Owner;
    THolder<NPrivateEvents::TEvValidateColumnExpressionsResponse> Response;
};

struct TEvColumnExpressionValidationContinue
    : TEventLocal<TEvColumnExpressionValidationContinue, EventSpaceBegin(TEvents::ES_PRIVATE) + 1>
{};

struct TEvCancelColumnExpressionValidationWorker
    : TEventLocal<TEvCancelColumnExpressionValidationWorker, EventSpaceBegin(TEvents::ES_PRIVATE) + 2>
{};

NActors::IActor* CreateColumnExpressionValidationWorker(
    NPrivateEvents::TEvValidateColumnExpressionsRequest::TPtr request,
    const NKikimrConfig::TTableServiceConfig& tableServiceConfig,
    std::shared_ptr<const TKqpSettings> settings,
    TIntrusivePtr<TModuleResolverState> modules,
    TActorId owner);

} // namespace NKikimr::NKqp
