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
    TEvColumnExpressionValidationDone(TActorId requestSender,
        THolder<NPrivateEvents::TEvValidateColumnExpressionsResponse> response)
        : RequestSender(requestSender)
        , Response(std::move(response))
    {}

    const TActorId RequestSender;
    THolder<NPrivateEvents::TEvValidateColumnExpressionsResponse> Response;
};

NActors::IActor* CreateColumnExpressionValidationWorker(
    NPrivateEvents::TEvValidateColumnExpressionsRequest::TPtr request,
    const NKikimrConfig::TTableServiceConfig& tableServiceConfig,
    std::shared_ptr<const TKqpSettings> settings,
    TIntrusivePtr<TModuleResolverState> modules);

} // namespace NKikimr::NKqp
