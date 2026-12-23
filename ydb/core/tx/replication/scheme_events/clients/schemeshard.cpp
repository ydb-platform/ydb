#include "schemeshard.h"
#include "tablet_call.h"

#include <ydb/core/tx/schemeshard/schemeshard.h>

#include <util/string/builder.h>

namespace NKikimr::NReplication::NSchemeEvents {

namespace {

namespace TEvSchemeShard = NSchemeShard::TEvSchemeShard;

constexpr ui64 FirstUnconfirmedSeqNo = 0;

ui64 GetNextSeqNo(ui64 confirmedSeqNo) {
    return confirmedSeqNo > 0 ? confirmedSeqNo + 1 : FirstUnconfirmedSeqNo;
}

ISchemeShardClient::TFindPathResult MakeFindPathResult(const NKikimrScheme::TEvDescribeSchemeResult& record) {
    switch (record.GetStatus()) {
        case NKikimrScheme::StatusSuccess:
            return true;
        case NKikimrScheme::StatusPathDoesNotExist:
            return false;
        default:
            return TError{
                Ydb::StatusIds::UNAVAILABLE,
                TStringBuilder() << "SchemeShard cannot describe the path: "
                                 << NKikimrScheme::EStatus_Name(record.GetStatus())
                                 << ", " << record.GetReason(),
            };
    }
}

}

TSchemeShardClient::TSchemeShardClient(ui64 tabletId)
    : TabletId(tabletId)
{
}

NActors::async<ISchemeShardClient::TReadTxEventsResult> TSchemeShardClient::ReadTxEvents(
    ui64 confirmedSeqNo,
    ui64 maxBatchSize) const
{
    auto result = co_await CallTablet<TEvSchemeShard::TEvTxEventsBatch>(
        TabletId,
        MakeHolder<TEvSchemeShard::TEvReadTxEvents>(GetNextSeqNo(confirmedSeqNo), confirmedSeqNo, maxBatchSize));
    if (const auto* timeout = std::get_if<TTimeout>(&result)) {
        co_return *timeout;
    }
    if (const auto* error = std::get_if<TError>(&result)) {
        co_return *error;
    }
    co_return std::get<TEvSchemeShard::TEvTxEventsBatch::TPtr>(result)->Get()->Record;
}

NActors::async<ISchemeShardClient::TFindPathResult> TSchemeShardClient::FindPath(TPathId pathId) const {
    auto result = co_await CallTablet<TEvSchemeShard::TEvDescribeSchemeResult>(
        TabletId,
        MakeHolder<TEvSchemeShard::TEvDescribeScheme>(pathId));
    if (const auto* timeout = std::get_if<TTimeout>(&result)) {
        co_return *timeout;
    }
    if (const auto* error = std::get_if<TError>(&result)) {
        co_return *error;
    }
    co_return MakeFindPathResult(std::get<TEvSchemeShard::TEvDescribeSchemeResult::TPtr>(result)->Get()->GetRecord());
}

}
