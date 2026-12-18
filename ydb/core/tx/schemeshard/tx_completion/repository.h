#pragma once

#include "outbox.h"

namespace NKikimr::NIceDb {
    class TNiceDb;
}

namespace NKikimr::NSchemeShard {

class TTxCompletionRepository {
public:
    static constexpr ui64 MetadataRowKey = 0;

    static bool Load(NIceDb::TNiceDb& db, TTxCompletionOutbox& outbox);
    static bool ReadNextBatch(
        NIceDb::TNiceDb& db,
        const TTxCompletionOutbox& outbox,
        ui64 fromSeqNo,
        ui64 maxBatchSize,
        NKikimrScheme::TEvTxCompletionsBatch& batch);
    static void Sync(NIceDb::TNiceDb& db, TTxCompletionOutbox& outbox);
};

}
