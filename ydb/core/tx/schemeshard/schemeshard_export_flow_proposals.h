#pragma once

#include "schemeshard_impl.h"

#include <ydb/core/backup/common/metadata.h>
#include <ydb/library/conclusion/result.h>

#include <util/generic/ptr.h>

namespace NKikimr {
namespace NSchemeShard {

THolder<TEvSchemeShard::TEvModifySchemeTransaction> MkDirPropose(
    TSchemeShard* ss,
    TTxId txId,
    const TExportInfo& exportInfo
);

THolder<TEvSchemeShard::TEvModifySchemeTransaction> CopyTablesPropose(
    TSchemeShard* ss,
    TTxId txId,
    const TExportInfo& exportInfo
);

THolder<TEvSchemeShard::TEvModifySchemeTransaction> BackupPropose(
    TSchemeShard* ss,
    TTxId txId,
    const TExportInfo& exportInfo,
    ui32 itemIdx,
    TString& error
);

THolder<TEvSchemeShard::TEvModifySchemeTransaction> DropPropose(
    TSchemeShard* ss,
    TTxId txId,
    const TExportInfo& exportInfo,
    ui32 itemIdx
);

THolder<TEvSchemeShard::TEvModifySchemeTransaction> DropPropose(
    TSchemeShard* ss,
    TTxId txId,
    const TExportInfo& exportInfo
);

THolder<TEvSchemeShard::TEvCancelTx> CancelPropose(
    const TExportInfo& exportInfo,
    TTxId backupTxId
);

TString ExportItemPathName(TSchemeShard* ss, const TExportInfo& exportInfo, ui32 itemIdx);
TTableInfo*
FindExportBackupPublication(TSchemeShard* ss, const TExportInfo& exportInfo, ui32 itemIdx);
TString RestoreExportBackupEncoding(
    const TExportInfo& exportInfo,
    ui32 itemIdx,
    NKikimrSchemeOp::TBackupTask& task);
template <typename TSettings>
TConclusion<TString> ExportItemDestinationPrefix(
    TSchemeShard* ss,
    const TExportInfo& exportInfo,
    ui32 itemIdx,
    const TSettings& exportSettings);

// IV of a separate index impl-table export item
NBackup::TEncryptionIV MakeExportIndexItemIV(const NBackup::TEncryptionIV& exportIV, ui32 itemIdx);
TString GetExportItemIV(const TExportInfo& exportInfo, ui32 itemIdx);

// Validate the materialized indexes and assign prefixes for encrypted export.
TConclusion<TVector<NBackup::TIndexMetadata>> PrepareIndexExportMetadata(TSchemeShard* ss, const TPathId& tablePathId, bool encrypted);

void PrepareDropping(TSchemeShard* ss, TExportInfo& exportInfo, NIceDb::TNiceDb& db,
    TExportInfo::EState droppingState, std::function<void(ui64)> func);
void PrepareDropping(TSchemeShard* ss, TExportInfo& exportInfo, NIceDb::TNiceDb& db);
TPathId FindExportCopy(TSchemeShard* ss, const TExportInfo& exportInfo, ui32 itemIdx);

void PersistExportPreparation(
    TSchemeShard* ss,
    NTabletFlatExecutor::TTransactionContext& txc,
    const NKikimrScheme::TEvModifySchemeTransaction& request,
    const NKikimrScheme::TEvModifySchemeTransactionResult& result);

bool IsCancelledExportDroppingEnabled();
bool PrepareCancelledExportDropping(TSchemeShard* ss, TExportInfo& exportInfo, NIceDb::TNiceDb& db);

} // NSchemeShard
} // NKikimr
