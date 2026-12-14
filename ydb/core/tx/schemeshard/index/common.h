#pragma once

#include <ydb/core/tx/schemeshard/index/build_index.h>
#include <ydb/core/tx/schemeshard/index/build_index_helpers.h>
#include <ydb/core/tx/schemeshard/index/build_index_tx_base.h>
#include <ydb/core/tx/schemeshard/index/index_build_info.h>
#include <ydb/core/tx/schemeshard/index/index_utils.h>
#include <ydb/core/tx/schemeshard/schemeshard_impl.h>

namespace NKikimr {
namespace NSchemeShard {

// A row-id fulltext or JSON index must retain a Ready unique index that maps document ids to primary keys.
bool IsRequiredFulltextRowIdIndex(TSchemeShard* ss, const TPath& indexPath);

// Find a replacement table whose build-time tombstone policy differs from the original.
std::optional<TPath> FindRebuildPolicyRestoreTable(TSchemeShard* ss, const TIndexBuildInfo& build);

TPath GetBuildPath(TSchemeShard* ss, const TIndexBuildInfo& buildInfo, const TString& tableName);

TPath GetShardsPath(TSchemeShard* ss, const TIndexBuildInfo& buildInfo);

THolder<TEvSchemeShard::TEvModifySchemeTransaction> LockPropose
    (TSchemeShard* ss, const TIndexBuildInfo& buildInfo, TTxId txId, const TPath& path);

THolder<TEvSchemeShard::TEvModifySchemeTransaction> UnlockPropose
    (TSchemeShard* ss, const TIndexBuildInfo& buildInfo);

template<typename TOperationInfo>
NKikimrSchemeOp::TModifyScheme AlterMainTableTemplate(
    TSchemeShard* ss, const TOperationInfo& operationInfo)
{
    NKikimrSchemeOp::TModifyScheme modifyScheme;
    modifyScheme.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterTable);
    modifyScheme.SetInternal(true);
    modifyScheme.MutableLockGuard()->SetOwnerTxId(ui64(operationInfo.LockTxId));

    TPath path = TPath::Init(operationInfo.TablePathId, ss);
    modifyScheme.SetWorkingDir(path.Parent().PathString());
    modifyScheme.MutableAlterTable()->SetName(path.LeafName());

    return modifyScheme;
}

} // namespace NSchemeShard
} // namespace NKikimr
