#pragma once
#include "defs.h"

#include <ydb/core/util/backoff.h>

namespace Ydb {
    class Type;
}

namespace NKikimrTxDataShard {
    class TIndexBuildUploadFence;
}

namespace NKikimr {

class TSerializedCellVec;

namespace NTxProxy {

enum class EUploadRowsMode {
    Normal,
    WriteToTableShadow,
    UpsertIfExists,
};

struct TColumnBuildTarget {
    ui64 BuildId;
    TVector<ui32> ColumnIds;
    ui64 SourceTabletId;

    TColumnBuildTarget(ui64 buildId, TVector<ui32> columnIds, ui64 sourceTabletId = 0)
        : BuildId(buildId)
        , ColumnIds(std::move(columnIds))
        , SourceTabletId(sourceTabletId)
    {}

    TColumnBuildTarget(ui64 buildId, ui32 columnId, ui64 sourceTabletId = 0)
        : TColumnBuildTarget(buildId, TVector<ui32>{columnId}, sourceTabletId)
    {}
};

using TUploadTypes = TVector<std::pair<TString, Ydb::Type>>;
using TUploadRows = TVector<std::pair<TSerializedCellVec, TString>>;

IActor* CreateUploadRowsInternal(const TActorId& sender,
                                 const TString& database,
                                 const TString& table,
                                 std::shared_ptr<const TUploadTypes> types,
                                 std::shared_ptr<const TUploadRows> rows,
                                 EUploadRowsMode mode = EUploadRowsMode::Normal,
                                 bool writeToPrivateTable = false,
                                 bool writeToIndexImplTable = false,
                                 bool disableChangeCollection = false,
                                 ui64 cookie = 0,
                                 TBackoff backoff = TBackoff(0),
                                 const NKikimrTxDataShard::TIndexBuildUploadFence* indexBuildUploadFence = nullptr);

// Fill unset cells for a generated column build. This mode updates existing
// rows and suppresses change collection.
IActor* CreateUploadColumnBuild(const TActorId& sender,
                               const TString& database,
                               const TString& table,
                               std::shared_ptr<const TUploadTypes> types,
                               std::shared_ptr<const TUploadRows> rows,
                               TColumnBuildTarget target,
                               ui64 cookie = 0,
                               TBackoff backoff = TBackoff(0));
} // namespace NTxProxy
} // namespace NKikimr
