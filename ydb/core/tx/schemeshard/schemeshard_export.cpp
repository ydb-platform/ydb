#include "schemeshard_export.h"

#include "schemeshard_export_flow_proposals.h"
#include "schemeshard_impl.h"

#include <ydb/services/workload_manager/common/service_id.h>
#include <ydb/services/workload_manager/events.h>
#include <ydb/public/api/protos/ydb_export.pb.h>
#include <ydb/public/api/protos/ydb_import.pb.h>

#include <util/generic/algorithm.h>
#include <util/generic/xrange.h>

namespace NKikimr {
namespace NSchemeShard {

namespace {

    void AddIssue(NKikimrExport::TExport& exprt, const TString& errorMessage) {
        auto& issue = *exprt.AddIssues();
        issue.set_severity(NYql::TSeverityIds::S_ERROR);
        issue.set_message(errorMessage);
    }

    void FillIssues(NKikimrExport::TExport& exprt, const TExportInfo& exportInfo) {
        if (exportInfo.Issue && !AnyOf(exportInfo.Items, [&](const auto& item) {
            return item.Issue == exportInfo.Issue;
        })) {
            AddIssue(exprt, exportInfo.Issue);
        }

        for (const auto& item : exportInfo.Items) {
            if (item.Issue) {
                AddIssue(exprt, item.Issue);
            }
        }
    }

    void FillItemProgress(TSchemeShard* ss, const TExportInfo& exportInfo, ui32 itemIdx,
            Ydb::Export::ExportItemProgress& itemProgress) {

        Y_ABORT_UNLESS(itemIdx < exportInfo.Items.size());
        const auto& item = exportInfo.Items.at(itemIdx);

        const auto opId = TOperationId(item.WaitTxId, FirstSubTxId);
        if (item.WaitTxId != InvalidTxId && ss->TxInFlight.contains(opId)) {
            const auto& txState = ss->TxInFlight.at(opId);
            if (txState.TxType != TTxState::TxBackup) {
                return;
            }

            itemProgress.set_parts_total(txState.Shards.size());
            itemProgress.set_parts_completed(txState.Shards.size() - txState.ShardsInProgress.size());
            *itemProgress.mutable_start_time() = SecondsToProtoTimeStamp(txState.StartTime.Seconds());
        } else {
            const auto path = TPath::Resolve(ExportItemPathName(ss, exportInfo, itemIdx), ss);
            if (!path.IsResolved() || !ss->Tables.contains(path.Base()->PathId)) {
                return;
            }

            auto table = ss->Tables.at(path.Base()->PathId);
            auto it = table->BackupHistory.end();
            if (item.WaitTxId != InvalidTxId) {
                it = table->BackupHistory.find(item.WaitTxId);
            } else if (table->BackupHistory.size() == 1) {
                it = table->BackupHistory.begin();
            }

            if (it == table->BackupHistory.end()) {
                return;
            }

            const auto& backupResult = it->second;
            itemProgress.set_parts_total(backupResult.TotalShardCount);
            itemProgress.set_parts_completed(backupResult.TotalShardCount);
            *itemProgress.mutable_start_time() = SecondsToProtoTimeStamp(backupResult.StartDateTime);
            *itemProgress.mutable_end_time() = SecondsToProtoTimeStamp(backupResult.CompletionDateTime);
        }
    }

} // anonymous

void TSchemeShard::FromXxportInfo(NKikimrExport::TExport& exprt, const TExportInfo& exportInfo) {
    exprt.SetId(exportInfo.Id);
    exprt.SetStatus(Ydb::StatusIds::SUCCESS);

    if (exportInfo.StartTime != TInstant::Zero()) {
        *exprt.MutableStartTime() = SecondsToProtoTimeStamp(exportInfo.StartTime.Seconds());
    }
    if (exportInfo.EndTime != TInstant::Zero()) {
        *exprt.MutableEndTime() = SecondsToProtoTimeStamp(exportInfo.EndTime.Seconds());
    }

    if (exportInfo.UserSID) {
        exprt.SetUserSID(*exportInfo.UserSID);
    }
    if (exportInfo.CancelRequestedBy) {
        exprt.SetCancelRequestedBy(*exportInfo.CancelRequestedBy);
    }

    switch (exportInfo.State) {
    case TExportInfo::EState::CreateExportDir:
    case TExportInfo::EState::CopyTables:
    case TExportInfo::EState::UploadExportMetadata:
        exprt.SetProgress(Ydb::Export::ExportProgress::PROGRESS_PREPARING);
        break;

    case TExportInfo::EState::AutoDropping:
    case TExportInfo::EState::Transferring:
    case TExportInfo::EState::Done:
        for (ui32 itemIdx : xrange(exportInfo.Items.size())) {
            FillItemProgress(this, exportInfo, itemIdx, *exprt.AddItemsProgress());
        }
        exprt.SetProgress(exportInfo.IsDone()
            ? Ydb::Export::ExportProgress::PROGRESS_DONE
            : Ydb::Export::ExportProgress::PROGRESS_TRANSFER_DATA);
        break;

    case TExportInfo::EState::Dropping:
        exprt.SetProgress(Ydb::Export::ExportProgress::PROGRESS_DONE);
        break;

    case TExportInfo::EState::Cancellation:
        FillIssues(exprt, exportInfo);
        exprt.SetProgress(Ydb::Export::ExportProgress::PROGRESS_CANCELLATION);
        break;

    case TExportInfo::EState::Cancelled:
        exprt.SetStatus(Ydb::StatusIds::CANCELLED);
        FillIssues(exprt, exportInfo);
        exprt.SetProgress(Ydb::Export::ExportProgress::PROGRESS_CANCELLED);
        break;

    default:
        exprt.SetStatus(Ydb::StatusIds::UNDETERMINED);
        exprt.SetProgress(Ydb::Export::ExportProgress::PROGRESS_UNSPECIFIED);
        break;
    }

    switch (exportInfo.Kind) {
    case TExportInfo::EKind::YT:
        Y_ABORT_UNLESS(exprt.MutableExportToYtSettings()->ParseFromString(exportInfo.Settings));
        exprt.MutableExportToYtSettings()->clear_token();
        break;

    case TExportInfo::EKind::S3:
        Y_ABORT_UNLESS(exprt.MutableExportToS3Settings()->ParseFromString(exportInfo.Settings));
        exprt.MutableExportToS3Settings()->clear_access_key();
        exprt.MutableExportToS3Settings()->clear_secret_key();
        break;

    case TExportInfo::EKind::FS:
        Y_ABORT_UNLESS(exprt.MutableExportToFsSettings()->ParseFromString(exportInfo.Settings));
        break;
    }
}

void TSchemeShard::PersistCreateExport(NIceDb::TNiceDb& db, const TExportInfo& exportInfo) {
    db.Table<Schema::Exports>().Key(exportInfo.Id).Update(
        NIceDb::TUpdate<Schema::Exports::Uid>(exportInfo.Uid),
        NIceDb::TUpdate<Schema::Exports::Kind>(static_cast<ui8>(exportInfo.Kind)),
        NIceDb::TUpdate<Schema::Exports::Settings>(exportInfo.Settings),
        NIceDb::TUpdate<Schema::Exports::DomainPathOwnerId>(exportInfo.DomainPathId.OwnerId),
        NIceDb::TUpdate<Schema::Exports::DomainPathId>(exportInfo.DomainPathId.LocalPathId),
        NIceDb::TUpdate<Schema::Exports::Items>(exportInfo.Items.size()),
        NIceDb::TUpdate<Schema::Exports::EnableChecksums>(exportInfo.EnableChecksums),
        NIceDb::TUpdate<Schema::Exports::EnablePermissions>(exportInfo.EnablePermissions),
        NIceDb::TUpdate<Schema::Exports::IncludeIndexData>(exportInfo.IncludeIndexData),
        NIceDb::TUpdate<Schema::Exports::PeerName>(exportInfo.PeerName),
        NIceDb::TUpdate<Schema::Exports::SanitizedToken>(exportInfo.SanitizedToken)
    );

    if (exportInfo.UserSID) {
        db.Table<Schema::Exports>().Key(exportInfo.Id).Update(
            NIceDb::TUpdate<Schema::Exports::UserSID>(*exportInfo.UserSID)
        );
    }

    for (ui32 itemIdx : xrange(exportInfo.Items.size())) {
        const auto& item = exportInfo.Items.at(itemIdx);

        db.Table<Schema::ExportItems>().Key(exportInfo.Id, itemIdx).Update(
            NIceDb::TUpdate<Schema::ExportItems::SourcePathName>(item.SourcePathName),
            NIceDb::TUpdate<Schema::ExportItems::SourceOwnerPathId>(item.SourcePathId.OwnerId),
            NIceDb::TUpdate<Schema::ExportItems::SourcePathId>(item.SourcePathId.LocalPathId),
            NIceDb::TUpdate<Schema::ExportItems::State>(static_cast<ui8>(item.State)),
            NIceDb::TUpdate<Schema::ExportItems::SourcePathType>(item.SourcePathType),
            NIceDb::TUpdate<Schema::ExportItems::ParentIndex>(item.ParentIdx)
        );
    }
}

void TSchemeShard::AddExport(const TExportInfo::TPtr& exportInfo) {
    Exports[exportInfo->Id] = exportInfo;
    ExportsByTime.emplace(exportInfo->StartTime, exportInfo->Id);
    if (exportInfo->Uid) {
        ExportsByUid[exportInfo->Uid] = exportInfo;
    }
}

void TSchemeShard::PersistRemoveExport(NIceDb::TNiceDb& db, const TExportInfo& exportInfo) {
    if (exportInfo.Uid) {
        ExportsByUid.erase(exportInfo.Uid);
    }
    ExportsByTime.erase(std::make_pair(exportInfo.StartTime, exportInfo.Id));
    Exports.erase(exportInfo.Id);

    for (ui32 itemIdx : xrange(exportInfo.Items.size())) {
        db.Table<Schema::ExportItems>().Key(exportInfo.Id, itemIdx).Delete();
    }

    db.Table<Schema::Exports>().Key(exportInfo.Id).Delete();
}

void TSchemeShard::PersistExportPathId(NIceDb::TNiceDb& db, const TExportInfo& exportInfo) {
    db.Table<Schema::Exports>().Key(exportInfo.Id).Update(
        NIceDb::TUpdate<Schema::Exports::ExportOwnerPathId>(exportInfo.ExportPathId.OwnerId),
        NIceDb::TUpdate<Schema::Exports::ExportPathId>(exportInfo.ExportPathId.LocalPathId)
    );
}

void TSchemeShard::PersistExportState(NIceDb::TNiceDb& db, const TExportInfo& exportInfo) {
    db.Table<Schema::Exports>().Key(exportInfo.Id).Update(
        NIceDb::TUpdate<Schema::Exports::State>(static_cast<ui8>(exportInfo.State)),
        NIceDb::TUpdate<Schema::Exports::WaitTxId>(exportInfo.WaitTxId),
        NIceDb::TUpdate<Schema::Exports::Issue>(exportInfo.Issue),
        NIceDb::TUpdate<Schema::Exports::StartTime>(exportInfo.StartTime.Seconds()),
        NIceDb::TUpdate<Schema::Exports::EndTime>(exportInfo.EndTime.Seconds())
    );

    if (exportInfo.CancelRequestedBy) {
        db.Table<Schema::Exports>().Key(exportInfo.Id).Update(
            NIceDb::TUpdate<Schema::Exports::CancelRequestedBy>(*exportInfo.CancelRequestedBy)
        );
    }
}

void TSchemeShard::PersistExportMetadata(NIceDb::TNiceDb& db, const TExportInfo& exportInfo) {
    db.Table<Schema::Exports>().Key(exportInfo.Id).Update(
        NIceDb::TUpdate<Schema::Exports::Settings>(exportInfo.Settings),
        NIceDb::TUpdate<Schema::Exports::ExportMetadata>(exportInfo.ExportMetadata)
    );
}

void TSchemeShard::PersistExportItemState(NIceDb::TNiceDb& db, const TExportInfo& exportInfo, ui32 itemIdx) {
    Y_ABORT_UNLESS(itemIdx < exportInfo.Items.size());
    const auto& item = exportInfo.Items.at(itemIdx);

    db.Table<Schema::ExportItems>().Key(exportInfo.Id, itemIdx).Update(
        NIceDb::TUpdate<Schema::ExportItems::State>(static_cast<ui8>(item.State)),
        NIceDb::TUpdate<Schema::ExportItems::BackupTxId>(item.WaitTxId),
        NIceDb::TUpdate<Schema::ExportItems::Issue>(item.Issue)
    );
}

void TSchemeShard::Handle(TEvExport::TEvCreateExportRequest::TPtr& ev, const TActorContext& ctx) {
    Execute(CreateTxCreateExport(ev), ctx);
}

void TSchemeShard::Handle(TEvExport::TEvGetExportRequest::TPtr& ev, const TActorContext& ctx) {
    Execute(CreateTxGetExport(ev), ctx);
}

void TSchemeShard::Handle(TEvExport::TEvCancelExportRequest::TPtr& ev, const TActorContext& ctx) {
    Execute(CreateTxCancelExport(ev), ctx);
}

void TSchemeShard::Handle(TEvExport::TEvForgetExportRequest::TPtr& ev, const TActorContext& ctx) {
    Execute(CreateTxForgetExport(ev), ctx);
}

void TSchemeShard::Handle(TEvExport::TEvListExportsRequest::TPtr& ev, const TActorContext& ctx) {
    Execute(CreateTxListExports(ev), ctx);
}

void TSchemeShard::Handle(TEvPrivate::TEvExportSchemeUploadResult::TPtr& ev, const TActorContext& ctx) {
    Execute(CreateTxProgressExport(ev), ctx);
}

void TSchemeShard::Handle(TEvPrivate::TEvExportUploadMetadataResult::TPtr& ev, const TActorContext& ctx) {
    Execute(CreateTxProgressExport(ev), ctx);
}

void TSchemeShard::ResumeExports(const TVector<ui64>& exportIds, const TActorContext& ctx) {
    for (const ui64 id : exportIds) {
        const auto& info = *Exports.at(id);
        if (info.ExportMetadata.HasWorkloadVersion() && (info.IsPreparing() || info.IsWorking())) {
            using EState = TExportInfo::EState;
            const bool pendingClassifiers = info.ExportMetadata.ClassifiersSize()
                && (info.State == EState::CreateExportDir || info.State == EState::UploadExportMetadata);
            if (pendingClassifiers || AnyOf(info.Items, [](const auto& item) {
                return item.SourcePathType == NKikimrSchemeOp::EPathTypeResourcePool
                    && item.State != EState::Done && item.State != EState::Cancelled;
            })) {
                Send(NWorkloadManager::MakeServiceId(SelfId().NodeId()),
                    new NWorkloadManager::TEvGetVersion(TPath::Init(info.DomainPathId, this).PathString()),
                    IEventHandle::FlagTrackDelivery, id);
                continue;
            }
        }
        Execute(CreateTxProgressExport(id), ctx);
    }
}

void TSchemeShard::Handle(NWorkloadManager::TEvGetVersionResponse::TPtr& ev, const TActorContext& ctx) {
    const auto info = Exports.Value(ev->Cookie, nullptr);
    if (!info) {
        return;
    }
    const auto& result = *ev->Get();
    TString error;
    if (result.Status != Ydb::StatusIds::SUCCESS) {
        error = TStringBuilder() << "Cannot check workload version: " << Ydb::StatusIds::StatusCode_Name(result.Status)
            << " " << result.Issues.ToOneLineString();
    } else if (result.Version != info->ExportMetadata.GetWorkloadVersion()) {
        error = "Workload version changed during encrypted export";
    }
    Execute(CreateTxProgressExport(ev->Cookie, std::move(error)), ctx);
}

void TSchemeShard::Handle(TEvPrivate::TEvExportCompletionUploadResult::TPtr& ev, const TActorContext& ctx) {
    Execute(CreateTxProgressExport(ev), ctx);
}

} // NSchemeShard
} // NKikimr
