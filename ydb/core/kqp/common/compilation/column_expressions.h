#pragma once

#include <ydb/core/kqp/common/simple/kqp_event_ids.h>
#include <ydb/core/protos/kqp_column_expressions.pb.h>
#include <ydb/library/actors/core/event_pb.h>
#include <ydb/public/api/protos/ydb_status_codes.pb.h>

#include <util/datetime/base.h>
#include <util/generic/hash_set.h>

namespace NKikimrSchemeOp {
class TTableDescription;
}

namespace NKikimr::NKqp::NPrivateEvents {

struct TEvValidateColumnExpressionsRequest
    : TEventPB<TEvValidateColumnExpressionsRequest, NKikimrKqp::TEvValidateColumnExpressionsRequest,
        TKqpEvents::EvValidateColumnExpressionsRequest>
{
    TEvValidateColumnExpressionsRequest() = default;

    explicit TEvValidateColumnExpressionsRequest(const NKikimrSchemeOp::TTableDescription& schema,
        TInstant deadline = TInstant::Max(), const THashSet<TString>* columnsToValidate = nullptr);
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

} // namespace NKikimr::NKqp
