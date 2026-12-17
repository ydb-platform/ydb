#pragma once

#include "tx_completion_log.h"

namespace NKikimr::NIceDb {
    class TNiceDb;
}

namespace NKikimr::NSchemeShard {

class TTxCompletionLogRepository {
public:
    static constexpr ui64 MetadataRowKey = 0;

    static bool LoadCompletions(NIceDb::TNiceDb& db, TTxCompletionLog& log);
    static void SaveAppendDiff(
        NIceDb::TNiceDb& db,
        const TTxCompletionLog::TAppendDiff& diff,
        ui64 lastSeqNo,
        ui64 truncatedUpToSeqNo);
    static void SaveAckDiff(
        NIceDb::TNiceDb& db,
        const TTxCompletionLog::TAckDiff& diff,
        ui64 lastSeqNo);
};

}
