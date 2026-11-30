#pragma once

#include "global_write_txs.h"

#include <ydb/core/tablet_flat/flat_cxx_database.h>

#include <optional>

namespace NKikimr::NReplication::NController {

class TGlobalWriteTxsRepository {
public:
    static std::optional<TGlobalWriteTxs> Load(
        NIceDb::TNiceDb& db,
        const TGlobalWriteTxsConfig& config,
        TWriteTxIdPool::TPtr writeTxIdPool);
    static void SaveChanges(NIceDb::TNiceDb& db, TGlobalWriteTxs& writeTxs);
};

}
