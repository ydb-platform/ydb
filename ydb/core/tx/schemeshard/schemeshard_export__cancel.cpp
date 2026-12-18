#include "schemeshard_audit_log.h"
#include "schemeshard_export.h"
#include "schemeshard_export_flow_proposals.h"
#include "schemeshard_export_helpers.h"
#include "schemeshard_impl.h"
#include "schemeshard_xxport__tx_base.h"

#include <ydb/public/api/protos/ydb_issue_message.pb.h>
#include <ydb/public/api/protos/ydb_status_codes.pb.h>

#include <util/generic/algorithm.h>
#include <util/generic/ptr.h>
#include <util/generic/xrange.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::EXPORT

namespace NKikimr {
namespace NSchemeShard {

using namespace NTabletFlatExecutor;

namespace {

bool HasCompletedBackup(TSchemeShard* ss, const TExportInfo& exportInfo, ui32 itemIdx, TTxId txId) {
    const TPath path = TPath::Resolve(ExportItemPathName(ss, exportInfo, itemIdx), ss);
    if (!path.IsResolved()) {
        return false;
    }

    const auto pathId = path.Base()->PathId;
    if (path.Base()->IsColumnTable()) {
        return ss->ColumnTables.contains(pathId) && ss->ColumnTables.at(pathId).GetPtr()->BackupHistory.contains(txId);
    }

    const auto table = ss->Tables.Value(pathId, nullptr);
    return table && table->BackupHistory.contains(txId);
}

} // namespace

bool TSchemeShard::TXxport::TTxBase::IsPathTypeTransferrable(const TExportInfo::TItem& item) {
    return IsPathTypeTable(item) || item.SourcePathType == NKikimrSchemeOp::EPathTypeTableIndex;
}

TTxId TSchemeShard::TXxport::TTxBase::GetActiveBackupTxId(const TExportInfo& exportInfo, ui32 itemIdx) {
    Y_ABORT_UNLESS(exportInfo.Items.at(itemIdx).State == TExportInfo::EState::Transferring);

    const TPath path = TPath::Resolve(ExportItemPathName(Self, exportInfo, itemIdx), Self);
    if (!path.IsResolved() || path.Base()->PathState != NKikimrSchemeOp::EPathStateBackup) {
        return InvalidTxId;
    }

    return path.Base()->LastTxId;
}

void TSchemeShard::TXxport::TTxBase::RecoverActiveBackup(TExportInfo& exportInfo, ui32 itemIdx, NIceDb::TNiceDb& db) {
    auto& item = exportInfo.Items.at(itemIdx);
    if (item.WaitTxId != InvalidTxId || item.State != TExportInfo::EState::Transferring || !IsPathTypeTransferrable(item)) {
        return;
    }

    const auto txId = GetActiveBackupTxId(exportInfo, itemIdx);
    if (txId == InvalidTxId) {
        return;
    }

    item.WaitTxId = txId;
    Self->TxIdToExport[txId] = {exportInfo.Id, itemIdx};
    Self->PersistExportItemState(db, exportInfo, itemIdx);
}

void TSchemeShard::TXxport::TTxBase::MarkExportItemCancelled(NIceDb::TNiceDb& db, TExportInfo& exportInfo, ui32 itemIdx) {
    auto& item = exportInfo.Items.at(itemIdx);
    Self->TxIdToExport.erase(item.ProposedBackupTxId);
    Self->TxIdToExport.erase(item.WaitTxId);
    item.ProposedBackupTxId = InvalidTxId;
    item.WaitTxId = InvalidTxId;
    item.State = TExportInfo::EState::Cancelled;
    Self->PersistExportItemState(db, exportInfo, itemIdx);
}

bool TSchemeShard::TXxport::TTxBase::HasPendingExportCancellation(const TExportInfo& exportInfo) {
    return AnyOf(exportInfo.Items, [](const auto& item) {
        return item.State == TExportInfo::EState::Transferring;
    });
}

void TSchemeShard::TXxport::TTxBase::SendCancelBackup(const TExportInfo& exportInfo, ui32 itemIdx) {
    const auto& item = exportInfo.Items.at(itemIdx);
    Y_ABORT_UNLESS(item.WaitTxId != InvalidTxId);

    YDB_LOG_INFO("TExport: cancel backup's tx",
        {"info", exportInfo.ToString()},
        {"item", item.ToString(itemIdx)},
    );
    Send(Self->SelfId(), CancelPropose(exportInfo, item.WaitTxId), 0, exportInfo.Id);
}

void TSchemeShard::TXxport::TTxBase::CancelExportItemPublication(
    NIceDb::TNiceDb& db,
    TExportInfo& exportInfo,
    ui32 itemIdx)
{
    auto& item = exportInfo.Items[itemIdx];
    const auto* table = FindExportBackupPublication(Self, exportInfo, itemIdx);
    auto uploader = std::exchange(item.SchemeUploader, {});
    if (uploader) {
        Send(uploader, new TEvents::TEvPoisonPill());
        Self->RunningExportSchemeUploaders.erase(uploader);
    }
    if (uploader || (table && table->BackupHistory.contains(item.WaitTxId))) {
        // A stopped uploader cannot acknowledge cancellation. A retained
        // tx id belongs to a completed backup awaiting its marker upload.
        MarkExportItemCancelled(db, exportInfo, itemIdx);
    }
}

void TSchemeShard::TXxport::TTxBase::CancelExportItems(NIceDb::TNiceDb& db, TExportInfo& exportInfo) {
    if (auto uploader = std::exchange(exportInfo.ExportMetadataUploader, {})) {
        Send(uploader, new TEvents::TEvPoisonPill());
        Self->RunningExportSchemeUploaders.erase(uploader);
    }

    for (ui32 itemIdx : xrange(exportInfo.Items.size())) {
        CancelExportItemPublication(db, exportInfo, itemIdx);
        const auto& item = exportInfo.Items.at(itemIdx);
        if (item.State != TExportInfo::EState::Transferring) {
            continue;
        }

        RecoverActiveBackup(exportInfo, itemIdx, db);
        if (item.WaitTxId != InvalidTxId) {
            SendCancelBackup(exportInfo, itemIdx);
            continue;
        }

        // Wait for ordinary proposals unless the backup already finished without its acceptance reply.
        // A checksum proposal is rejected by SchemeShard once the export stops transferring.
        if (item.ProposedBackupTxId != InvalidTxId && !exportInfo.ShouldComputeTableChecksum(itemIdx)
            && !HasCompletedBackup(Self, exportInfo, itemIdx, item.ProposedBackupTxId)) {
            continue;
        }

        MarkExportItemCancelled(db, exportInfo, itemIdx);
    }

    exportInfo.State = HasPendingExportCancellation(exportInfo) ? TExportInfo::EState::Cancellation : TExportInfo::EState::Cancelled;
}

struct TSchemeShard::TExport::TTxCancel: public TSchemeShard::TXxport::TTxBase {
    TEvExport::TEvCancelExportRequest::TPtr Request;

    explicit TTxCancel(TSelf *self, TEvExport::TEvCancelExportRequest::TPtr& ev)
        : TXxport::TTxBase(self)
        , Request(ev)
    {
    }

    TTxType GetTxType() const override {
        return TXTYPE_CANCEL_EXPORT;
    }

    bool DoExecute(TTransactionContext& txc, const TActorContext&) override {
        const auto& request = Request->Get()->Record;

        auto response = MakeHolder<TEvExport::TEvCancelExportResponse>(request.GetTxId());
        auto& cancel = *response->Record.MutableResponse();

        auto it = Self->Exports.find(request.GetRequest().GetId());
        if (it == Self->Exports.end() || !IsSameDomain(it->second, request.GetDatabaseName())) {
            cancel.SetStatus(Ydb::StatusIds::NOT_FOUND);

            Send(Request->Sender, std::move(response), 0, Request->Cookie);
            return true;
        }

        TExportInfo::TPtr exportInfo = it->second;

        if (!exportInfo->IsValid()) {
            cancel.SetStatus(Ydb::StatusIds::UNDETERMINED);

            Send(Request->Sender, std::move(response), 0, Request->Cookie);
            return true;
        }

        cancel.SetStatus(Ydb::StatusIds::SUCCESS);

        const bool allItemsDone = AllOf(exportInfo->Items, &TExportInfo::TItem::IsDone);
        const bool publishingCompletion = exportInfo->IsWorking() && allItemsDone;
        const bool committingS3Export = exportInfo->Kind == TExportInfo::EKind::S3
            && (exportInfo->IsAutoDropping() || publishingCompletion);
        // An existing cancellation may have been initiated by another caller or
        // an internal failure. Preserve its attribution and original issue.
        if (exportInfo->IsFinished() || exportInfo->IsCancelling() || exportInfo->IsDropping() || committingS3Export) {
            Send(Request->Sender, std::move(response), 0, Request->Cookie);
            return true;
        }

        YDB_LOG_DEBUG("TExport::TTxCancel, cancelling manually",
            {"info", exportInfo->ToString()},
        );

        exportInfo->Issue = "Cancelled manually";
        if (request.HasUserSID()) {
            exportInfo->CancelRequestedBy = request.GetUserSID();
        }

        NIceDb::TNiceDb db(txc.DB);
        if (exportInfo->State < TExportInfo::EState::Transferring) {
            Self->TxIdToExport.erase(exportInfo->WaitTxId);
            exportInfo->WaitTxId = InvalidTxId;
        }
        CancelExportItems(db, *exportInfo);

        if (exportInfo->State == TExportInfo::EState::Cancelled) {
            exportInfo->EndTime = TAppData::TimeProvider->Now();
        }

        Self->PersistExportState(db, *exportInfo);
        Self->EraseEncryptionKey(db, *exportInfo);

        Send(Request->Sender, std::move(response), 0, Request->Cookie);
        SendNotificationsIfFinished(exportInfo);

        if (exportInfo->IsFinished()) {
            AuditLogExportEnd(*exportInfo.Get(), Self);
        }

        return true;
    }

    void DoComplete(const TActorContext&) override {
    }

}; // TTxCancel

struct TSchemeShard::TExport::TTxCancelAck: public TSchemeShard::TXxport::TTxBase {
    const ui64 ExportId;
    const TTxId TxId;

    explicit TTxCancelAck(TSelf* self, ui64 exportId, TTxId txId)
        : TXxport::TTxBase(self)
        , ExportId(exportId)
        , TxId(txId)
    {
    }

    explicit TTxCancelAck(TSelf* self, TEvSchemeShard::TEvCancelTxResult::TPtr& ev)
        : TTxCancelAck(self, ev->Cookie, TTxId(ev->Get()->Record.GetTargetTxId()))
    {
    }

    TTxType GetTxType() const override {
        return TXTYPE_CANCEL_EXPORT_ACK;
    }

    bool DoExecute(TTransactionContext& txc, const TActorContext&) override {
        if (!Self->Exports.contains(ExportId)) {
            return true;
        }

        TExportInfo::TPtr exportInfo = Self->Exports.at(ExportId);

        if (exportInfo->State != TExportInfo::EState::Cancellation) {
            return true;
        }

        const auto item = FindIf(exportInfo->Items, [this](const auto& item) {
            return item.State == TExportInfo::EState::Transferring && item.WaitTxId == TxId;
        });
        if (item == exportInfo->Items.end()) {
            return true;
        }

        NIceDb::TNiceDb db(txc.DB);
        MarkExportItemCancelled(db, *exportInfo, item - exportInfo->Items.begin());

        if (!HasPendingExportCancellation(*exportInfo)) {
            exportInfo->State = TExportInfo::EState::Cancelled;
            exportInfo->EndTime = TAppData::TimeProvider->Now();
            Self->PersistExportState(db, *exportInfo);
            Self->EraseEncryptionKey(db, *exportInfo);
        }

        SendNotificationsIfFinished(exportInfo);

        if (exportInfo->IsFinished()) {
            AuditLogExportEnd(*exportInfo.Get(), Self);
        }

        return true;
    }

    void DoComplete(const TActorContext&) override {
    }

}; // TTxCancelAck

ITransaction* TSchemeShard::CreateTxCancelExport(TEvExport::TEvCancelExportRequest::TPtr& ev) {
    return new TExport::TTxCancel(this, ev);
}

ITransaction* TSchemeShard::CreateTxCancelExportAck(TEvSchemeShard::TEvCancelTxResult::TPtr& ev) {
    return new TExport::TTxCancelAck(this, ev);
}

} // NSchemeShard
} // NKikimr

#undef YDB_LOG_THIS_FILE_COMPONENT
