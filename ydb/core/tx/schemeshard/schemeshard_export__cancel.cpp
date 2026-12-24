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
        Self->TxIdToExport.erase(item.WaitTxId);
        item.WaitTxId = InvalidTxId;
        item.State = TExportInfo::EState::Cancelled;
        Self->PersistExportItemState(db, exportInfo, itemIdx);
    }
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
        if (auto uploader = std::exchange(exportInfo->ExportMetadataUploader, {})) {
            Send(uploader, new TEvents::TEvPoisonPill());
            Self->RunningExportSchemeUploaders.erase(uploader);
        }
        for (ui32 itemIdx : xrange(exportInfo->Items.size())) {
            CancelExportItemPublication(db, *exportInfo, itemIdx);
        }

        if (exportInfo->State == TExportInfo::EState::PrepareCopyTables ||
                exportInfo->State == TExportInfo::EState::ReleasingUnusedTablets ||
                (exportInfo->Paced && exportInfo->State == TExportInfo::EState::CopyTables)) {
            if (exportInfo->State == TExportInfo::EState::CopyTables && exportInfo->WaitTxId == InvalidTxId) {
                // A copy may already hold the reserved shards before its proposal reply arrives.
                for (const auto& item : exportInfo->Items) {
                    if (item.PreparedTablets.empty()) {
                        continue;
                    }
                    const auto pathId = TPathId(Self->TabletID(), item.PreparedTablets.front().GetCreate().GetObjectId());
                    const auto* path = Self->PathsById.FindPtr(pathId);
                    if (path && (*path)->PathState == TPathElement::EPathState::EPathStateCreate) {
                        exportInfo->WaitTxId = (*path)->CreateTxId;
                        break;
                    }
                }
            }
            exportInfo->State = TExportInfo::EState::CleaningPreparedTablets;
            Self->TabletCounters->Simple()[COUNTER_PREPARE_COPY_WAITING_BOOT].Sub(std::exchange(exportInfo->WaitingForBoot, 0));
            Self->TabletCounters->Simple()[COUNTER_PREPARE_COPY_PENDING_METADATA].Sub(std::exchange(exportInfo->PendingCreateCount, 0));
            Self->PreparedTabletDispatcher.Forget(exportInfo->Id);
            if (exportInfo->WaitTxId != InvalidTxId) {
                Self->TxIdToExport[exportInfo->WaitTxId] = {exportInfo->Id, Max<ui32>()};
                Send(Self->SelfId(), new TEvSchemeShard::TEvNotifyTxCompletion(ui64(exportInfo->WaitTxId)));
            } else {
                Send(Self->SelfId(), new TEvPrivate::TEvDispatchPreparedTablets(exportInfo->Id));
            }
        } else if (exportInfo->State < TExportInfo::EState::Transferring) {
            exportInfo->State = TExportInfo::EState::Cancelled;

            Self->TxIdToExport.erase(exportInfo->WaitTxId);
            exportInfo->WaitTxId = InvalidTxId;
        } else {
            exportInfo->State = TExportInfo::EState::Cancelled;

            for (const auto& item : exportInfo->Items) {
                if (item.State != TExportInfo::EState::Transferring) {
                    continue;
                }

                if (item.WaitTxId != InvalidTxId) {
                    exportInfo->State = TExportInfo::EState::Cancellation;
                    Send(Self->SelfId(), CancelPropose(*exportInfo, item.WaitTxId), 0, exportInfo->Id);
                }
            }
        }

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

        bool found = false;
        ui32 itemIdx;
        ui32 cancelledItems = 0;
        ui32 cancellableItems = 0;

        for (ui32 i : xrange(exportInfo->Items.size())) {
            auto& item = exportInfo->Items.at(i);

            if (item.State != TExportInfo::EState::Transferring) {
                continue;
            }

            if (item.WaitTxId != InvalidTxId) {
                ++cancellableItems;
            }

            if (item.WaitTxId == TxId) {
                found = true;

                item.State = TExportInfo::EState::Cancelled;
                itemIdx = i;
            }

            if (item.State == TExportInfo::EState::Cancelled) {
                ++cancelledItems;
            }
        }

        if (!found) {
            return true;
        }

        Self->TxIdToExport.erase(TxId);

        NIceDb::TNiceDb db(txc.DB);
        Self->PersistExportItemState(db, *exportInfo, itemIdx);

        if (cancelledItems == cancellableItems) {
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
