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
    static void Sync(NIceDb::TNiceDb& db, TTxCompletionOutbox& outbox);
};

}
