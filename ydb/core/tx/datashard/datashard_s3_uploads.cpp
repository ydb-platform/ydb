#include "datashard_s3_uploads.h"
#include "datashard_impl.h"

#include <ydb/core/protos/datashard_backup.pb.h>

namespace NKikimr {
namespace NDataShard {

bool TS3UploadsManager::Load(NIceDb::TNiceDb& db) {
    using Schema = TDataShard::Schema;

    {
        auto rowset = db.Table<Schema::S3Uploads>().Range().Select();
        if (!rowset.IsReady()) {
            return false;
        }

        while (!rowset.EndOfSet()) {
            const ui64 txId = rowset.GetValue<Schema::S3Uploads::TxId>();
            const TString uploadId = rowset.GetValue<Schema::S3Uploads::UploadId>();

            auto res = Uploads.emplace(txId, TS3Upload(uploadId));
            Y_ENSURE(res.second, "Unexpected duplicate s3 upload"
                << ": txId# " << txId
                << ", uploadId# " << uploadId);

            auto& upload = res.first->second;

            upload.Status = rowset.GetValue<Schema::S3Uploads::Status>();
            if (rowset.HaveValue<Schema::S3Uploads::Error>()) {
                upload.Error = rowset.GetValue<Schema::S3Uploads::Error>();
            }
            if (upload.Status == TS3Upload::EStatus::Complete
                && rowset.HaveValue<Schema::S3Uploads::PendingDataDigest>())
            {
                NKikimrBackup::TDataDigestState::TPending pending;
                // An older worker can replace the upload and leave this column intact
                if (pending.ParseFromString(rowset.GetValue<Schema::S3Uploads::PendingDataDigest>())
                    && pending.GetUploadId() == upload.Id)
                {
                    upload.DataDigest = std::move(*pending.MutableDigest());
                }
            }

            if (!rowset.Next()) {
                return false;
            }
        }
    }

    if (db.HaveTable<Schema::S3UploadedParts>()) {
        auto rowset = db.Table<Schema::S3UploadedParts>().Range().Select();
        if (!rowset.IsReady()) {
            return false;
        }

        while (!rowset.EndOfSet()) {
            const ui64 txId = rowset.GetValue<Schema::S3UploadedParts::TxId>();

            auto it = Uploads.find(txId);
            Y_ENSURE(it != Uploads.end(), "Unknown s3 upload part"
                << ": txId# " << txId);

            auto& parts = it->second.Parts;

            const ui32 partNumber = rowset.GetValue<Schema::S3UploadedParts::PartNumber>();
            if (parts.size() < partNumber) {
                parts.resize(partNumber);
            }

            parts[partNumber - 1] = rowset.GetValue<Schema::S3UploadedParts::ETag>();

            if (!rowset.Next()) {
                return false;
            }
        }
    }

    return true;
}

void TS3UploadsManager::Reset() {
    Uploads.clear();
}

const TS3Upload* TS3UploadsManager::Find(ui64 txId) const {
    auto it = Uploads.find(txId);
    if (it == Uploads.end()) {
        return nullptr;
    }

    return &it->second;
}

const TS3Upload& TS3UploadsManager::Store(NIceDb::TNiceDb& db, ui64 txId, const TString& uploadId) {
    using Schema = TDataShard::Schema;

    auto it = Uploads.try_emplace(txId, uploadId).first;
    it->second.Id = uploadId;

    db.Table<Schema::S3Uploads>().Key(txId).Update<Schema::S3Uploads::UploadId>(uploadId);

    return ChangeStatus(db, txId, TS3Upload::EStatus::UploadParts, Nothing(), {});
}

const TS3Upload& TS3UploadsManager::ChangeStatus(
    NIceDb::TNiceDb& db,
    ui64 txId,
    TS3Upload::EStatus status,
    TMaybe<TString>&& error,
    TVector<TString>&& parts,
    TString&& pendingDataDigest)
{
    using Schema = TDataShard::Schema;

    auto it = Uploads.find(txId);
    Y_ENSURE(it != Uploads.end());

    auto& upload = it->second;
    for (ui32 partIndex = parts.size(); partIndex < upload.Parts.size(); ++partIndex) {
        db.Table<Schema::S3UploadedParts>().Key(txId, partIndex + 1).Delete();
    }

    upload.Status = status;
    upload.Error = std::move(error);
    upload.Parts = std::move(parts);

    auto row = db.Table<Schema::S3Uploads>().Key(txId);
    row.Update<Schema::S3Uploads::Status>(upload.Status);

    if (upload.Error) {
        row.Update<Schema::S3Uploads::Error>(*upload.Error);
    } else {
        row.UpdateToNull<Schema::S3Uploads::Error>();
    }

    if (status == TS3Upload::EStatus::Complete && !pendingDataDigest.empty()) {
        NKikimrBackup::TDataDigestState::TPending pending;
        pending.SetUploadId(upload.Id);
        pending.SetDigest(std::move(pendingDataDigest));
        row.Update<Schema::S3Uploads::PendingDataDigest>(pending.SerializeAsString());
        upload.DataDigest = std::move(*pending.MutableDigest());
    } else {
        upload.DataDigest.clear();
        row.UpdateToNull<Schema::S3Uploads::PendingDataDigest>();
    }

    for (ui32 partIndex = 0; partIndex < upload.Parts.size(); ++partIndex) {
        const ui32 partNumber = partIndex + 1;
        const auto& eTag = upload.Parts.at(partIndex);

        db.Table<Schema::S3UploadedParts>().Key(txId, partNumber).Update(
            NIceDb::TUpdate<Schema::S3UploadedParts::ETag>(eTag)
        );
    }

    return upload;
}

void TS3UploadsManager::ClearDataDigest(NIceDb::TNiceDb& db, ui64 txId) {
    using Schema = TDataShard::Schema;

    if (const auto it = Uploads.find(txId); it != Uploads.end()) {
        it->second.DataDigest.clear();
        db.Table<Schema::S3Uploads>()
            .Key(txId)
            .UpdateToNull<Schema::S3Uploads::PendingDataDigest>();
    }
}

}   // namespace NDataShard
}   // namespace NKikimr
