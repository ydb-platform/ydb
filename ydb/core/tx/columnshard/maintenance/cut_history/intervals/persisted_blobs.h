#pragma once

#include <ydb/core/tablet_flat/flat_cxx_database.h>
#include <ydb/core/tx/columnshard/blobs_action/common/const.h>
#include <ydb/core/tx/columnshard/common/blob.h>

#include <ydb/library/actors/core/log.h>

namespace NKikimr::NColumnShard::NFindEmptyHistoryIntervals {

// A visitor can stop at the current row. A false result asks the executor to retry the read.
template <class TTable, class TVisitor>
bool VisitPersistedBlobs(NIceDb::TNiceDb& db, const NOlap::IBlobGroupSelector& selector, const TVisitor& visit) {
    auto rows = [&] {
        if constexpr (requires { typename TTable::StorageId; }) {
            return db.Table<TTable>().Prefix(NOlap::NBlobOperations::TGlobal::DefaultStorageId).template Select<typename TTable::BlobId>();
        } else {
            return db.Table<TTable>().template Select<typename TTable::BlobId>();
        }
    }();
    if (!rows.IsReady()) {
        return false;
    }
    while (!rows.EndOfSet()) {
        const auto serialized = rows.template GetValue<typename TTable::BlobId>();
        TString error;
        const auto blob = NOlap::TUnifiedBlobId::ParseFromString(serialized, &selector, error);
        YDB_LOG_VERIFY(blob.IsValid(),
            {"error", error},
            {"blob", serialized});
        if (!visit(blob.GetLogoBlobId())) {
            return true;
        }
        if (!rows.Next()) {
            return false;
        }
    }
    return true;
}

}   // namespace NKikimr::NColumnShard::NFindEmptyHistoryIntervals
