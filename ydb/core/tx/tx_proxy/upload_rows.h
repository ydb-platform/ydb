#pragma once
#include "defs.h"

#include <ydb/core/tablet/resource_broker_reservation.h>
#include <ydb/core/util/backoff.h>
#include <ydb/library/actors/core/actorsystem.h>

#include <mutex>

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
    ui32 ColumnId;
    ui64 SourceTabletId = 0;
};

using TUploadTypes = TVector<std::pair<TString, Ydb::Type>>;
using TUploadRows = TVector<std::pair<TSerializedCellVec, TString>>;

// A scan's reservation covers one round of shard request payloads. An attempt
// keeps that reservation and the slot until its last payload is destroyed.
class TUploadRowsRequestLimiter final : public TThrRefBase {
public:
    explicit TUploadRowsRequestLimiter(NResourceBroker::TResourceReservation memoryReservation);

    TIntrusivePtr<TThrRefBase> TryAcquire(const NActors::TActorContext& ctx, ui64 wakeupTag);

private:
    class TAttempt;

    const NResourceBroker::TResourceReservation MemoryReservation;
    std::mutex Lock;
    bool Busy = false;
    std::shared_ptr<const NActors::TActorSystem::TSafeSender> Sender;
    TActorId Waiter;
    ui64 WakeupTag = 0;
};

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

// Fill one building column only where its value is still unset. This mode
// updates existing rows and suppresses change collection as one operation.
IActor* CreateUploadColumnBuild(const TActorId& sender,
                               const TString& database,
                               const TString& table,
                               std::shared_ptr<const TUploadTypes> types,
                               std::shared_ptr<const TUploadRows> rows,
                               TColumnBuildTarget target,
                               ui64 cookie = 0,
                               TBackoff backoff = TBackoff(0),
                               TIntrusivePtr<TUploadRowsRequestLimiter> requestLimiter = {});
} // namespace NTxProxy
} // namespace NKikimr
