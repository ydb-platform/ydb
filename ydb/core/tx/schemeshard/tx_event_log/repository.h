#pragma once

#include "model.h"

#include <util/generic/vector.h>

namespace NKikimr::NIceDb {
    class TNiceDb;
}

namespace NKikimr::NSchemeShard {

enum class EDeleteBatchStatus {
    PageFault,
    Done,
    HasMore,
};

struct TLoadEventLogResult {
    bool Ready = false;
    TTxEventLog Log;
};

struct TReadEventBatchResult {
    bool Ready = false;
    TVector<NKikimrScheme::TTxEvent> Events;
};

class TTxEventLogRepository {
public:
    static constexpr ui64 HeaderRowKey = 0;

    TLoadEventLogResult LoadEventLogHeader(NIceDb::TNiceDb& db) const;
    TReadEventBatchResult ReadEventBatch(
        NIceDb::TNiceDb& db,
        ui64 fromSeqNo,
        ui64 maxBatchSize) const;
    void SaveLogChanges(NIceDb::TNiceDb& db, TTxEventLog& log) const;
    EDeleteBatchStatus DeleteStaleEventsBatch(
        NIceDb::TNiceDb& db,
        const TTxEventLog& log,
        ui64 maxDeleteCount) const;
};

}
