#pragma once

#include "datashard_s3_upload.h"

#include <ydb/core/protos/datashard_backup.pb.h>
#include <ydb/core/tablet_flat/flat_cxx_database.h>

#include <util/generic/hash.h>
#include <util/generic/string.h>

namespace NKikimr {
namespace NDataShard {

class TS3UploadsManager {
public:
    bool Load(NIceDb::TNiceDb& db);
    void Reset();

    const TS3Upload* Find(ui64 txId) const;

    const TS3Upload& Store(NIceDb::TNiceDb& db, ui64 txId, const TString& uploadId);
    const TS3Upload& Store(NTable::TDatabase& db, ui64 txId, const TString& uploadId) {
        NIceDb::TNiceDb nicedb(db);
        return Store(nicedb, txId, uploadId);
    }

    const TS3Upload& ChangeStatus(
        NIceDb::TNiceDb& db,
        ui64 txId,
        TS3Upload::EStatus status,
        TMaybe<TString>&& error,
        TVector<TString>&& parts,
        NKikimrBackup::TTableShardDigestState::TPending&& pendingDataDigest = {});

    const TS3Upload& ChangeStatus(
        NTable::TDatabase& db,
        ui64 txId,
        TS3Upload::EStatus status,
        TMaybe<TString>&& error,
        TVector<TString>&& parts,
        NKikimrBackup::TTableShardDigestState::TPending&& pendingDataDigest)
    {
        NIceDb::TNiceDb nicedb(db);
        return ChangeStatus(
            nicedb, txId, status, std::move(error), std::move(parts), std::move(pendingDataDigest));
    }

    void ClearDataDigest(NIceDb::TNiceDb& db, ui64 txId);

private:
    THashMap<ui64, TS3Upload> Uploads;

}; // TS3UploadsManager

} // namespace NDataShard
} // namespace NKikimr
