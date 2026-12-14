#pragma once

#include <ydb/core/kqp/common/compilation/protos/column_expressions.pb.h>
#include <ydb/core/kqp/common/simple/kqp_event_ids.h>
#include <ydb/library/actors/core/event_pb.h>

#include <util/datetime/base.h>

namespace NActors {
class IActor;
}

namespace NKikimrSchemeOp {
class TTableDescription;
}

namespace NKikimr::NKqp::NPrivateEvents {

struct TEvValidateColumnExpressionsRequest
    : TEventPB<TEvValidateColumnExpressionsRequest, NKikimrKqp::TEvValidateColumnExpressionsRequest,
        TKqpEvents::EvValidateColumnExpressionsRequest>
{
    TEvValidateColumnExpressionsRequest() = default;

    explicit TEvValidateColumnExpressionsRequest(const NKikimrSchemeOp::TTableDescription& schema, TInstant deadline = TInstant::Max());
    TEvValidateColumnExpressionsRequest(const NKikimrKqp::TColumnExpressionValidationInput& input, TInstant deadline);
};

struct TEvValidateColumnExpressionsResponse
    : TEventPB<TEvValidateColumnExpressionsResponse, NKikimrKqp::TEvValidateColumnExpressionsResponse,
        TKqpEvents::EvValidateColumnExpressionsResponse>
{};

struct TEvCancelColumnExpressionValidation
    : TEventPB<TEvCancelColumnExpressionValidation, NKikimrKqp::TEvCancelColumnExpressionValidation,
        TKqpEvents::EvCancelColumnExpressionValidation>
{};

} // namespace NKikimr::NKqp::NPrivateEvents

namespace NKikimr::NKqp {

inline bool IsRetryableColumnExpressionValidationStatus(Ydb::StatusIds::StatusCode status) {
    return status == Ydb::StatusIds::UNAVAILABLE
        || status == Ydb::StatusIds::OVERLOADED
        || status == Ydb::StatusIds::TIMEOUT;
}

NActors::IActor* CreateColumnExpressionValidator(NActors::TActorId replyTo, TString database,
    const NKikimrSchemeOp::TTableDescription& schema, TInstant deadline = TInstant::Max());

NKikimrSchemeOp::TTableDescription MakeValidatedColumnDependencies(const NKikimrKqp::TColumnExpressionValidationResult& result);

} // namespace NKikimr::NKqp
