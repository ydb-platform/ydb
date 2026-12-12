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
    TEvColumnExpressionValidationDone(TActorId owner, TActorId replyTo, ui64 cookie,
        THolder<NPrivateEvents::TEvValidateColumnExpressionsResponse> response)
        : Owner(owner)
        , ReplyTo(replyTo)
        , Cookie(cookie)
        , Response(std::move(response))
    {}

    const TActorId Owner;
    const TActorId ReplyTo;
    const ui64 Cookie;
    THolder<NPrivateEvents::TEvValidateColumnExpressionsResponse> Response;
};

NActors::IActor* CreateColumnExpressionValidationWorker(
    NPrivateEvents::TEvValidateColumnExpressionsRequest::TPtr request,
    const NKikimrConfig::TTableServiceConfig& tableServiceConfig,
    std::shared_ptr<const TKqpSettings> settings,
    TIntrusivePtr<TModuleResolverState> modules,
    TActorId owner);

} // namespace NKikimr::NKqp
