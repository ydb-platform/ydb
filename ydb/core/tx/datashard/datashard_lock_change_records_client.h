#pragma once

#include "datashard.h"

namespace NKikimr::NDataShard {

    IActor* CreateLockChangeRecordsClient(
        TActorId owner,
        ui64 srcTabletId,
        ui64 dstTabletId,
        const NKikimrTxDataShard::TLockChangeRecordsCursor& cursor);

} // namespace NKikimr::NDataShard
