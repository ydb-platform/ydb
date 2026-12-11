#pragma once

#include <ydb/core/tx/columnshard/columnshard.h>
#include <ydb/core/tx/columnshard/common/path_id.h>

#include <memory>
#include <vector>

namespace NKikimr::NOlap {
class TPortionInfo;
}

namespace NKikimr::NColumnShard {

struct TMoveDataScanPortion {
    TInternalPathId PathId;
    ui64 PortionId;
    ui64 AccessorMemory;
    std::weak_ptr<const NOlap::TPortionInfo> Portion;
};

struct TEvMoveData {
    struct TEvBatch: NActors::TEventLocal<TEvBatch, TEvColumnShard::EvMoveDataBatch> {
        std::vector<TMoveDataScanPortion> Matches;
        std::vector<TMoveDataScanPortion> Missing;
        size_t Expired = 0;
        size_t Rejected = 0;
    };

    struct TEvContinue: NActors::TEventLocal<TEvContinue, EventSpaceBegin(TEvents::ES_PRIVATE)> {
        std::vector<TMoveDataScanPortion> Retry;
    };

    struct TEvRetryPortionRewrites: NActors::TEventLocal<TEvRetryPortionRewrites, TEvColumnShard::EvMoveDataRetryPortionRewrites> {
        ui64 RequestId;
        std::vector<ui64> PortionIds;

        TEvRetryPortionRewrites(ui64 requestId, std::vector<ui64>&& ids)
            : RequestId(requestId)
            , PortionIds(std::move(ids))
        {
        }
    };

    struct TEvCheckVacuumCompletion: NActors::TEventLocal<TEvCheckVacuumCompletion, TEvColumnShard::EvMoveDataCheckVacuumCompletion> {};

    struct TEvRecheckSharedBlobs: NActors::TEventLocal<TEvRecheckSharedBlobs, TEvColumnShard::EvMoveDataRecheckSharedBlobs> {};
};

}   // namespace NKikimr::NColumnShard
