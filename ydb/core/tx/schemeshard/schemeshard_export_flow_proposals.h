#pragma once

#include "schemeshard_impl.h"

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
    TString& error);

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
TString ExportItemDestinationPrefix(
    TSchemeShard* ss,
    const TExportInfo& exportInfo,
    ui32 itemIdx,
    const TSettings& exportSettings);

TString GetExportItemIV(const TExportInfo& exportInfo, ui32 itemIdx);

void PrepareDropping(TSchemeShard* ss, TExportInfo& exportInfo, NIceDb::TNiceDb& db,
    TExportInfo::EState droppingState, std::function<void(ui64)> func);
void PrepareDropping(TSchemeShard* ss, TExportInfo& exportInfo, NIceDb::TNiceDb& db);

} // NSchemeShard
} // NKikimr
