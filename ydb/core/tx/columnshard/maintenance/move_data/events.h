#pragma once

#include <ydb/core/tx/columnshard/columnshard.h>
#include <ydb/core/tx/columnshard/common/path_id.h>

#include <vector>

namespace NKikimr::NColumnShard {

struct TMoveDataScanPortion {
    TInternalPathId PathId;
    ui64 PortionId;
    ui64 AccessorMemory;
};

struct TEvMoveData {
    struct TEvBatch: NActors::TEventLocal<TEvBatch, TEvColumnShard::EvMoveDataBatch> {
        std::vector<TMoveDataScanPortion> Matches;
        size_t NoMatchedGroups = 0;
        bool Finished = false;
    };

    struct TEvContinue: NActors::TEventLocal<TEvContinue, EventSpaceBegin(TEvents::ES_PRIVATE)> {};

    struct TEvCheckLocalDbVacuumCompletion
        : NActors::TEventLocal<TEvCheckLocalDbVacuumCompletion, TEvColumnShard::EvMoveDataCheckLocalDbVacuumCompletion> {};
};

}   // namespace NKikimr::NColumnShard
