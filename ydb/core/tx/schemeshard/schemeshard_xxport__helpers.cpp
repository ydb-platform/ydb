#include "schemeshard_xxport__helpers.h"

#include <ydb/core/base/auth.h>
#include <ydb/core/backup/common/table_checksum.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/schemeshard/schemeshard_impl.h>
#include <ydb/core/tx/schemeshard/schemeshard_info_types.h>
#include <ydb/library/table_digest/aggregate.h>

#include <ydb/public/api/protos/ydb_operation.pb.h>
#include <ydb/public/lib/ydb_cli/dump/files/files.h>

#include <util/string/hex.h>

namespace NKikimr::NSchemeShard {

TString GetUid(const Ydb::Operations::OperationParams& operationParams) {
    const auto& labels = operationParams.labels();
    auto it = labels.find("uid");
    if (it != labels.end()) {
        return it->second;
    }
    return {};
}

NBackup::TTableChecksum ToTableChecksum(const NYql::NDigest::TState& digest) {
    return {
        .Count = digest.GetCount(),
        .Hash = HexEncode(digest.GetHashBytes()),
        .Algorithm = TString(NYql::NDigest::GetAlgorithmName(digest.GetAlgorithm())),
    };
}

NYql::NDigest::TState TTxState::TShardStatus::GetValidatedDataDigest(
    TStringBuf algorithm,
    bool validateRowCount) const
{
    Y_ENSURE(!DataDigest.empty(), "shard did not provide a table digest");
    const auto state = NYql::NDigest::TState::Deserialize(DataDigest);
    Y_ENSURE(
        state.GetAlgorithm() == NYql::NDigest::ParseAlgorithm(algorithm),
        "table digest algorithm mismatch");
    Y_ENSURE(
        !validateRowCount || state.GetCount() == RowsProcessed,
        "table digest does not match its restore progress");
    return state;
}

NYql::NDigest::TState TTableInfo::TBackupRestoreResult::GetMergedTableDigest(
    TStringBuf algorithm,
    bool validateRowCount) const
{
    Y_ENSURE(ShardStatuses.size() == TotalShardCount, "some shards did not provide a table digest");
    TMaybe<NYql::NDigest::TState> digest;
    for (const auto& [shardIdx, status] : ShardStatuses) {
        Y_ENSURE(status.Success, "shard " << shardIdx << " did not provide a table digest");
        const auto state = status.GetValidatedDataDigest(algorithm, validateRowCount);
        if (digest) {
            digest->Merge(state);
        } else {
            digest = state;
        }
    }
    Y_ENSURE(digest, "shards did not provide a table digest");
    return *digest;
}

template <class TInfo>
THolder<TEvSchemeShard::TEvModifySchemeTransaction> MakeModifySchemeTransactionImpl(TSchemeShard* ss, TTxId txId, const TInfo& xxportInfo) {
    auto propose = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(ui64(txId), ss->TabletID());
    auto& record = propose->Record;
    record.SetPeerName(xxportInfo.PeerName);
    record.SetSanitizedToken(xxportInfo.SanitizedToken);
    if (xxportInfo.UserSID) {
        record.SetOwner(*xxportInfo.UserSID);
        record.SetUserSID(*xxportInfo.UserSID);
    }

    record.SetOwner(ChooseAppropriateOwner(record, AppData()));

    return propose;
}

THolder<TEvSchemeShard::TEvModifySchemeTransaction> MakeModifySchemeTransaction(TSchemeShard* ss, TTxId txId, const TExportInfo& exportInfo) {
    return MakeModifySchemeTransactionImpl(ss, txId, exportInfo);
}

THolder<TEvSchemeShard::TEvModifySchemeTransaction> MakeModifySchemeTransaction(TSchemeShard* ss, TTxId txId, const TImportInfo& importInfo) {
    return MakeModifySchemeTransactionImpl(ss, txId, importInfo);
}

const TVector<XxportProperties>& GetXxportProperties() {
    static TVector<XxportProperties> properties = {
        {NYdb::NDump::NFiles::TableScheme().FileName, NBackup::EBackupFileType::TableSchema, NKikimrSchemeOp::EPathType::EPathTypeTable},
        {NYdb::NDump::NFiles::CreateView().FileName, NBackup::EBackupFileType::ViewCreate, NKikimrSchemeOp::EPathType::EPathTypeView},
        {NYdb::NDump::NFiles::CreateTopic().FileName, NBackup::EBackupFileType::TopicCreate, NKikimrSchemeOp::EPathType::EPathTypePersQueueGroup},
        {NYdb::NDump::NFiles::CreateCoordinationNode().FileName, NBackup::EBackupFileType::CoordinationNodeCreate, NKikimrSchemeOp::EPathType::EPathTypeKesus},
        {NYdb::NDump::NFiles::CreateAsyncReplication().FileName, NBackup::EBackupFileType::AsyncReplicationCreate, NKikimrSchemeOp::EPathType::EPathTypeReplication},
        {NYdb::NDump::NFiles::CreateTransfer().FileName, NBackup::EBackupFileType::TransferCreate, NKikimrSchemeOp::EPathType::EPathTypeTransfer},
        {NYdb::NDump::NFiles::CreateExternalDataSource().FileName, NBackup::EBackupFileType::ExternalDataSourceCreate, NKikimrSchemeOp::EPathType::EPathTypeExternalDataSource},
        {NYdb::NDump::NFiles::CreateExternalTable().FileName, NBackup::EBackupFileType::ExternalTableCreate, NKikimrSchemeOp::EPathType::EPathTypeExternalTable},
        {NYdb::NDump::NFiles::SystemView().FileName, NBackup::EBackupFileType::SysViewDescription, NKikimrSchemeOp::EPathType::EPathTypeSysView},
        {NYdb::NDump::NFiles::Secret().FileName, NBackup::EBackupFileType::SecretDescription, NKikimrSchemeOp::EPathType::EPathTypeSecret},
    };

    return properties;
}

TMaybe<XxportProperties> PathTypeToXxportProperties(NKikimrSchemeOp::EPathType pathType) {
    auto it = std::ranges::find_if(GetXxportProperties(), [&](const XxportProperties& prop) {
        return prop.PathType == pathType;
    });

    if (it == GetXxportProperties().end()) {
        return Nothing();
    }

    return *it;
}

}  // NKikimr::NSchemeShard
