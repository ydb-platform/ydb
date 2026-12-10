#pragma once

#include <ydb/core/tx/schemeshard/schemeshard_identificators.h>
#include <ydb/core/tx/schemeshard/schemeshard_path.h>
#include <ydb/core/tx/schemeshard/schemeshard_info_types.h>
#include <ydb/core/tablet_flat/flat_cxx_database.h>

namespace NKikimr {

struct TPathId;

namespace NSchemeShard {

struct TOperationContext;
struct TTxState;

} // namespace NSchemeShard

} // namespace NKikimr

namespace NKikimrTxDataShard {

class TCreateCdcStreamNotice;

} // namespace NKikimrTxDataShard

namespace NKikimr::NSchemeShard::NCdcStreamAtTable {

void FillNotice(const TPathId& pathId, TOperationContext& context, NKikimrTxDataShard::TCreateCdcStreamNotice& notice);

bool IsIndexTypeSupportedForCdc(NKikimrSchemeOp::EIndexType type);

bool CheckInteroperableJsonColumns(const TMap<ui32, TTableInfo::TColumn>& columns, TString& errStr);

bool HasCdcStreamOnImplTables(const TPath& indexPath);

// A stream on an index impl table not accompanied by an index alter must still respect the base table lock.
bool CheckIndexBaseLock(const NKikimrSchemeOp::TModifyScheme& tx, const TPath& workingDirPath,
    TOperationContext& context, TString& errStr);

// Only for the Ready -> Ready index metadata update accompanying a CDC operation.
void MaybeGuardIndexWithBaseCdcScanLock(
    NKikimrSchemeOp::TModifyScheme& tx,
    const TPath& indexPath,
    TOperationContext& context);

void CheckWorkingDirOnPropose(const TPath::TChecker& checks, bool isTableIndex);
void CheckSrcDirOnPropose(
    const TPath::TChecker& checks,
    const TPath& path,
    TTxId op = InvalidTxId,
    bool internal = false);

} // namespace NKikimr::NSchemeShard::NCdcStreamAtTable
