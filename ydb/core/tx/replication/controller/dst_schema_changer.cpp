#include "dst_schema_changer.h"

#include "logging.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/path.h>
#include <ydb/core/tx/replication/common/family_settings.h>
#include <ydb/core/tx/replication/controller/async_rpc/transport.h>

#include <util/generic/algorithm.h>
#include <util/generic/hash.h>
#include <util/stream/output.h>
#include <util/string/builder.h>

#include <algorithm>
#include <optional>
#include <utility>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

namespace {

using TFamily = NKikimrReplication::TSchemaChange::TFamily;

bool IsSupportedCodec(NKikimrSchemeOp::EColumnCodec codec) {
    return codec == NKikimrSchemeOp::ColumnCodecPlain
        || codec == NKikimrSchemeOp::ColumnCodecLZ4
        || codec == NKikimrSchemeOp::ColumnCodecZSTD;
}

bool HasSupportedFamilySettings(const NKikimrSchemeOp::TFamilyDescription& family) {
    if (family.HasColumnCodec()) {
        if (!IsSupportedCodec(family.GetColumnCodec())) {
            return false;
        }
    } else if (family.GetCodec() > 1) {
        return false;
    }

    const auto cacheMode = family.GetColumnCacheMode();
    return cacheMode == NKikimrSchemeOp::ColumnCacheModeRegular
        || cacheMode == NKikimrSchemeOp::ColumnCacheModeTryKeepInMemory;
}

bool CheckColumnFamily(
    const NKikimrSchemeOp::TColumnDescription& column,
    const NKikimrReplication::TSchemaChange::TColumn& desired,
    const THashMap<ui32, TStringBuf>& familyNames,
    NKikimrSchemeOp::TModifyScheme& alter,
    TString& error)
{
    const auto family = familyNames.find(column.GetFamily());
    if (family == familyNames.end() || family->second.empty()) {
        error = TStringBuilder() << "destination column '" << column.GetName()
            << "' refers to unknown family id " << column.GetFamily();
        return false;
    }

    if (family->second == desired.GetFamily()) {
        return true;
    }

    auto* changed = alter.MutableAlterTable()->AddColumns();
    changed->SetName(column.GetName());
    changed->SetFamilyName(desired.GetFamily());
    if (error.empty()) {
        error = TStringBuilder() << "column '" << column.GetName() << "' family"
            << ": expected " << desired.GetFamily()
            << ", actual " << family->second;
    }

    return true;
}

bool CheckAndBuildFamily(
    const NKikimrReplication::TSchemaChange::TFamily& desired,
    const NKikimrSchemeOp::TFamilyDescription* actual,
    NKikimrSchemeOp::TModifyScheme& alter,
    TString& error)
{
    if (actual && !HasSupportedFamilySettings(*actual)) {
        error = TStringBuilder() << "destination column family '" << desired.GetName()
            << "' has unsupported compression or cache mode";
        return false;
    }

    const TFamilySettings expectedSettings{
        .Media = desired.GetMedia(),
        .Compression = desired.GetCompression(),
        .CacheMode = desired.GetCacheMode(),
        .CompressionLevel = desired.GetCompression() == TFamily::COMPRESSION_ZSTD
            ? std::make_optional(desired.GetCompressionLevel())
            : std::nullopt,
    };
    const auto actualSettings = TFamilySettings::FromProto(actual);
    if (actual && expectedSettings == actualSettings) {
        return true;
    }

    auto* changed = alter.MutableAlterTable()->MutablePartitionConfig()->AddColumnFamilies();
    changed->SetName(desired.GetName());
    if (actualSettings.Media != expectedSettings.Media) {
        auto* data = changed->MutableStorageConfig()->MutableData();
        if (expectedSettings.Media) {
            data->SetPreferredPoolKind(desired.GetMedia());
            data->SetAllowOtherKinds(false);
        }
    }

    if (!actual || actualSettings.Compression != expectedSettings.Compression) {
        switch (desired.GetCompression()) {
            case TFamily::COMPRESSION_OFF:
                changed->SetColumnCodec(NKikimrSchemeOp::ColumnCodecPlain);
                break;
            case TFamily::COMPRESSION_LZ4:
                changed->SetColumnCodec(NKikimrSchemeOp::ColumnCodecLZ4);
                break;
            case TFamily::COMPRESSION_ZSTD:
                changed->SetColumnCodec(NKikimrSchemeOp::ColumnCodecZSTD);
                break;
            default:
                error = TStringBuilder() << "unsupported compression for column family '"
                    << desired.GetName() << "'";
                return false;
        }
    }

    if (const auto level = expectedSettings.CompressionLevel; level && level != actualSettings.CompressionLevel) {
        changed->SetColumnCodecLevel(*level);
    }

    if (!actual || actualSettings.CacheMode != expectedSettings.CacheMode) {
        changed->SetColumnCacheMode(desired.GetCacheMode() == TFamily::CACHE_MODE_IN_MEMORY
            ? NKikimrSchemeOp::ColumnCacheModeTryKeepInMemory
            : NKikimrSchemeOp::ColumnCacheModeRegular);
    }

    if (!error.empty()) {
        return true;
    }

    if (!actual && desired.GetName() != DefaultFamilyName) {
        error = TStringBuilder() << "missing column family '" << desired.GetName() << "'";
    } else {
        error = TStringBuilder() << "column family '" << desired.GetName() << "' differs"
            << ": expected " << expectedSettings
            << ", actual " << actualSettings;
    }

    return true;
}

bool CheckAndBuildFamilies(
    const NKikimrSchemeOp::TTableDescription& current,
    const NKikimrReplication::TSchemaChange& desiredSchema,
    NKikimrSchemeOp::TModifyScheme& alter,
    TString& error)
{
    THashSet<TString> desiredFamilies;
    for (const auto& family : desiredSchema.GetFamilies()) {
        if (!family.GetName() || !desiredFamilies.insert(family.GetName()).second) {
            error = "schema change contains an invalid or duplicate column family";
            return false;
        }
    }

    for (const auto& column : desiredSchema.GetColumns()) {
        if (!desiredFamilies.contains(column.GetFamily())) {
            error = TStringBuilder() << "column '" << column.GetName() << "' names unknown family '"
                << column.GetFamily() << "'";
            return false;
        }
    }

    THashMap<TString, const NKikimrSchemeOp::TFamilyDescription*> currentFamilies;
    for (const auto& family : current.GetPartitionConfig().GetColumnFamilies()) {
        const TString name(GetFamilyName(family));
        if (name.empty() || !currentFamilies.emplace(name, &family).second) {
            error = "destination table has an invalid or duplicate column family";
            return false;
        }
    }

    for (const auto& desired : desiredSchema.GetFamilies()) {
        const auto found = currentFamilies.find(desired.GetName());
        const auto* actual = found == currentFamilies.end() ? nullptr : found->second;
        if (!CheckAndBuildFamily(desired, actual, alter, error)) {
            return false;
        }
    }

    return true;
}

bool HasAlterTableChanges(const NKikimrSchemeOp::TModifyScheme& alter) {
    const auto& alterTable = alter.GetAlterTable();
    return alterTable.ColumnsSize()
        || alterTable.DropColumnsSize()
        || alterTable.GetPartitionConfig().ColumnFamiliesSize();
}

bool CheckAndBuildAlter(
    const NKikimrSchemeOp::TTableDescription& current,
    const TPathId& dstPathId,
    const NKikimrReplication::TSchemaChange& desiredSchema,
    NKikimrSchemeOp::TModifyScheme& alter,
    TString& error)
{
    if (current.KeyColumnNamesSize() != desiredSchema.PrimaryKeyColumnNamesSize()) {
        error = "primary-key column count differs from the source schema";
        return false;
    }

    THashSet<TString> desiredKeys;
    for (ui32 idx = 0; idx < current.KeyColumnNamesSize(); ++idx) {
        const auto& key = desiredSchema.GetPrimaryKeyColumnNames(idx);
        if (current.GetKeyColumnNames(idx) != key || !desiredKeys.insert(key).second) {
            error = "primary-key columns differ from the source schema";
            return false;
        }
    }

    THashMap<TString, const NKikimrReplication::TSchemaChange::TColumn*> desiredColumns;
    for (const auto& column : desiredSchema.GetColumns()) {
        if (!column.GetName() || !column.GetType() || !desiredColumns.emplace(column.GetName(), &column).second) {
            error = "schema change contains an invalid or duplicate column";
            return false;
        }
    }
    for (const auto& key : desiredKeys) {
        if (!desiredColumns.contains(key)) {
            error = "schema change key does not name a column";
            return false;
        }
    }

    THashSet<TString> currentColumns;
    alter.Clear();
    alter.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterTable);
    alter.SetInternal(true);
    dstPathId.ToProto(alter.MutableAlterTable()->MutablePathId());

    const bool hasFamilies = desiredSchema.FamiliesSize();
    THashMap<ui32, TStringBuf> familyNames;
    if (hasFamilies) {
        familyNames.emplace(0, DefaultFamilyName);
        for (const auto& family : current.GetPartitionConfig().GetColumnFamilies()) {
            familyNames.emplace(family.GetId(), GetFamilyName(family));
        }
    }

    for (const auto& column : current.GetColumns()) {
        if (!currentColumns.insert(column.GetName()).second) {
            error = "destination table has duplicate column names";
            return false;
        }
        const auto desired = desiredColumns.find(column.GetName());
        if (desired == desiredColumns.end()) {
            if (desiredKeys.contains(column.GetName())) {
                error = TStringBuilder() << "attempt to drop primary-key column: " << column.GetName();
                return false;
            }
            alter.MutableAlterTable()->AddDropColumns()->SetName(column.GetName());
            if (error.empty()) {
                error = TStringBuilder() << "unexpected destination column '" << column.GetName() << "'";
            }
            continue;
        }
        if (desired->second->GetType() != column.GetType()) {
            error = TStringBuilder() << "column type differs from source schema: " << column.GetName()
                << ", source: " << desired->second->GetType()
                << ", destination: " << column.GetType();
            return false;
        }
        if (hasFamilies && !CheckColumnFamily(column, *desired->second, familyNames, alter, error)) {
            return false;
        }
    }

    for (const auto& desired : desiredSchema.GetColumns()) {
        if (currentColumns.contains(desired.GetName())) {
            continue;
        }

        auto* added = alter.MutableAlterTable()->AddColumns();
        added->SetName(desired.GetName());
        added->SetType(desired.GetType());
        if (hasFamilies) {
            added->SetFamilyName(desired.GetFamily());
        }

        if (error.empty()) {
            error = TStringBuilder() << "missing destination column '" << desired.GetName() << "'";
        }
    }

    if (hasFamilies && !CheckAndBuildFamilies(current, desiredSchema, alter, error)) {
        return false;
    }

    return true;
}

bool CheckAndBuildIndexes(
    const NKikimrSchemeOp::TTableDescription& current,
    const TString& path,
    const NKikimrReplication::TSchemaChange& desiredSchema,
    const TSchemaChangeDstAlterSettings& settings,
    NKikimrSchemeOp::TModifyScheme& alter,
    TVector<TString>& notReplicatedIndexes,
    TString& error)
{
    notReplicatedIndexes.clear();
    THashMap<TString, const NKikimrReplication::TSchemaChange::TIndex*> desired;
    for (const auto& index : desiredSchema.GetIndexes().GetItems()) {
        if (!desired.emplace(index.GetName(), &index).second) {
            error = "schema change contains duplicate indexes";
            return false;
        }
    }

    TString dropped;
    for (const auto& index : current.GetTableIndexes()) {
        const auto found = desired.find(index.GetName());
        if (found == desired.end()) {
            if (dropped) {
                error = "dropping multiple indexes in one schema change is not supported";
                return false;
            }
            dropped = index.GetName();
            continue;
        }

        const auto& expected = *found->second;
        const TString typeName = NKikimrSchemeOp::EIndexType_Name(index.GetType());
        const TString type = index.GetType() == NKikimrSchemeOp::EIndexTypeGlobal
            ? TString("GlobalSync")
            : typeName.substr(TStringBuf("EIndexType").size());
        const bool sameKeys = std::equal(
            expected.GetIndexColumns().begin(),
            expected.GetIndexColumns().end(),
            index.GetKeyColumnNames().begin(),
            index.GetKeyColumnNames().end());
        const bool sameData = std::equal(
            expected.GetDataColumns().begin(),
            expected.GetDataColumns().end(),
            index.GetDataColumnNames().begin(),
            index.GetDataColumnNames().end());
        if (expected.GetType() != type || !sameKeys || !sameData) {
            error = TStringBuilder() << "destination index differs from source schema: " << index.GetName();
            return false;
        }

        desired.erase(found);
    }

    const NKikimrReplication::TSchemaChange::TIndex* added = nullptr;
    for (const auto& [name, index] : desired) {
        if (settings.CancelledIndexes.contains(name)) {
            notReplicatedIndexes.push_back(name);
            continue;
        }

        if (index->GetType() == "GlobalSync") {
            if (added || dropped || HasAlterTableChanges(alter)) {
                error = "combined ADD INDEX and other schema changes are not supported";
                return false;
            }
            added = index;
            continue;
        }

        const auto& type = index->GetType();
        const bool asyncReplication = HasAppData()
            && AppData()->FeatureFlags.GetEnableAsyncIndexReplication();
        if (type == "GlobalUnique" || (type == "GlobalAsync" && asyncReplication)) {
            error = TStringBuilder() << "ADD INDEX replication is not supported: " << name;
            return false;
        }

        notReplicatedIndexes.push_back(name);
    }

    if (added) {
        const bool rowSyncEnabled = HasAppData()
            && AppData()->FeatureFlags.GetEnableAsyncReplicationRowSyncIndex();
        if (!settings.GlobalConsistency && !rowSyncEnabled) {
            error = "ADD SYNC INDEX replication requires global consistency";
            return false;
        }

        alter.Clear();
        alter.SetOperationType(NKikimrSchemeOp::ESchemeOpCreateIndexBuild);
        alter.SetInternal(true);
        auto& build = *alter.MutableInitiateIndexBuild();
        build.SetTable(path);
        build.SetForReplication(true);
        auto& index = *build.MutableIndex();
        index.SetName(added->GetName());
        index.SetType(NKikimrSchemeOp::EIndexTypeGlobal);
        *index.MutableKeyColumnNames() = added->GetIndexColumns();
        *index.MutableDataColumnNames() = added->GetDataColumns();
        return true;
    }

    if (!dropped) {
        return true;
    }

    if (HasAlterTableChanges(alter)) {
        error = "combined DROP INDEX and table alteration is not supported";
        return false;
    }

    const auto parts = SplitPath(path);
    if (parts.empty()) {
        error = "destination table path is missing";
        return false;
    }

    alter.Clear();
    alter.SetOperationType(NKikimrSchemeOp::ESchemeOpDropIndex);
    alter.SetInternal(true);
    alter.SetWorkingDir(TString(ExtractParent(path)));
    alter.MutableDropIndex()->SetTableName(parts.back());
    alter.MutableDropIndex()->SetIndexName(dropped);
    return true;
}

NKikimrScheme::EStatus CheckAndBuildIndexCompletion(
    const NKikimrSchemeOp::TTableDescription& current,
    const TString& path,
    const TSchemaChangeDstAlterSettings& settings,
    NKikimrSchemeOp::TModifyScheme& alter,
    TString& error)
{
    bool found = false;
    alter.Clear();
    for (const auto& index : current.GetTableIndexes()) {
        if (index.GetName() != settings.IndexName) {
            continue;
        }

        found = true;
        const auto state = index.GetState();
        const bool validState = state == NKikimrSchemeOp::EIndexStateWriteOnly
            || state == NKikimrSchemeOp::EIndexStateReady;
        if (index.GetType() != NKikimrSchemeOp::EIndexTypeGlobal || !validState) {
            error = "Unexpected replica index type or state";
            return NKikimrScheme::StatusPreconditionFailed;
        }

        if (index.GetState() == NKikimrSchemeOp::EIndexStateWriteOnly) {
            alter.SetOperationType(settings.CancelIndex
                ? NKikimrSchemeOp::ESchemeOpCancelIndexBuild
                : NKikimrSchemeOp::ESchemeOpApplyIndexBuild);
            alter.SetInternal(true);
            auto& apply = *(settings.CancelIndex
                ? alter.MutableCancelIndexBuild()
                : alter.MutableApplyIndexBuild());
            apply.SetTablePath(path);
            apply.SetIndexName(settings.IndexName);
            apply.SetSnapshotTxId(settings.SnapshotTxId);
            apply.SetBuildIndexId(settings.SnapshotTxId);
            apply.SetForReplication(true);
        }
    }

    if (!found && !settings.CancelIndex) {
        error = "Replica index disappeared before Ready";
        return NKikimrScheme::StatusPathDoesNotExist;
    }

    return NKikimrScheme::StatusSuccess;
}

bool IsFatalDescribeStatus(NKikimrScheme::EStatus status) {
    switch (status) {
        case NKikimrScheme::StatusPathDoesNotExist:
        case NKikimrScheme::StatusSchemeError:
        case NKikimrScheme::StatusAccessDenied:
        case NKikimrScheme::StatusInvalidParameter:
        case NKikimrScheme::StatusPreconditionFailed:
            return true;
        default:
            return false;
    }
}

TString EnrichPoolErrorReason(
    const TString& originalReason,
    const NKikimrReplication::TSchemaChange& desiredSchema)
{
    if (originalReason.find("unable determine pool") == TString::npos) {
        return originalReason;
    }

    TStringBuilder reason;
    reason << originalReason;
    for (const auto& family : desiredSchema.GetFamilies()) {
        if (family.HasMedia()) {
            reason << "; family '" << family.GetName() << "' requires pool kind '"
                << family.GetMedia() << "'";
        }
    }
    return reason;
}

NGenerated::TDstSchemaChangerOutcome MakeErrorOutcome(
    const TDstSchemaChangerInput& input,
    ui64 txId,
    NKikimrScheme::EStatus status,
    const TString& error)
{
    const TString reason = TStringBuilder() << "destination table " << input.DstPathId.ToString()
        << ", source schema version " << input.DesiredSchema.GetSourceSchemaVersion() << ": " << error;
    if (NActors::TlsActivationContext) {
        const auto logPrefix = CreateActorLogPrefix("SchemaChangeDstAlterer", input.ReplicationId, input.TargetId);
        YDB_LOG_CREATE_CONTEXT(logPrefix);
        YDB_LOG_ERROR("Schema change destination alter failed",
            {"status", status},
            {"reason", reason});
    }
    return NGenerated::TDstSchemaChangerOutcome{
        .TxId = txId,
        .Status = status,
        .Error = reason,
    };
}

}

TSchemaAlterPlan BuildSchemaAlterPlan(
    const NKikimrSchemeOp::TTableDescription& currentTable,
    const TString& path,
    const TPathId& dstPathId,
    const NKikimrReplication::TSchemaChange& desiredSchema,
    const TSchemaChangeDstAlterSettings& settings)
{
    TSchemaAlterPlan plan;

    if (settings.IndexName) {
        plan.Status = CheckAndBuildIndexCompletion(currentTable, path, settings, plan.Alter, plan.Error);
        if (plan.Status != NKikimrScheme::StatusSuccess) {
            return plan;
        }
    } else if (!CheckAndBuildAlter(currentTable, dstPathId, desiredSchema, plan.Alter, plan.Error)) {
        plan.Status = NKikimrScheme::StatusPreconditionFailed;
        return plan;
    }

    if (desiredSchema.HasIndexes()
        && !CheckAndBuildIndexes(
            currentTable,
            path,
            desiredSchema,
            settings,
            plan.Alter,
            plan.NotReplicatedIndexes,
            plan.Error))
    {
        plan.Status = NKikimrScheme::StatusPreconditionFailed;
        return plan;
    }

    plan.HasTableChanges = HasAlterTableChanges(plan.Alter);
    plan.HasChanges = plan.HasTableChanges
        || plan.Alter.HasDropIndex()
        || plan.Alter.HasInitiateIndexBuild()
        || plan.Alter.HasApplyIndexBuild()
        || plan.Alter.HasCancelIndexBuild();
    return plan;
}

NActors::async<NGenerated::TDstSchemaChangerOutcome> RunDstSchemaChanger(
    TDstSchemaChangerInput input,
    NGenerated::TDstSchemaChangerContext& context)
{
    ui64 txId = input.Settings.TxId;
    const bool startedWithTxId = txId != 0;
    bool mayHaveProposedTxId = false;
    bool alterCompletionConfirmed = false;

    for (;;) {
        const TDuration retryInterval = context.Controls.RetryInterval;

        auto allocateRes = co_await context.TxProxy.AllocateTxId();
        const auto* allocated = std::get_if<NGenerated::TAllocatedTxId>(&allocateRes);
        if (!allocated) {
            co_await NAsyncRpc::SleepOrWakeup(retryInterval);
            continue;
        }

        context.SchemeShard.SetPipeCache(allocated->LeaderPipeCache);
        if (input.Kind != TReplication::ETargetKind::Table || !input.DstPathId) {
            co_return MakeErrorOutcome(
                input,
                txId,
                NKikimrScheme::StatusInvalidParameter,
                "schema changes are supported only for existing table targets");
        }

        const ui64 allocatedTxId = allocated->TxId;

        for (;;) {
            auto describeRes = co_await context.SchemeShard.DescribeScheme(input.SchemeShardId, input.DstPathId);
            const auto* description = std::get_if<NKikimrScheme::TEvDescribeSchemeResult>(&describeRes);
            if (!description) {
                co_await NAsyncRpc::SleepOrWakeup(retryInterval);
                continue;
            }

            if (IsFatalDescribeStatus(description->GetStatus())) {
                co_return MakeErrorOutcome(
                    input,
                    txId,
                    description->GetStatus(),
                    TStringBuilder() << "cannot describe destination table: " << description->GetReason());
            }
            if (description->GetStatus() != NKikimrScheme::StatusSuccess) {
                co_await NAsyncRpc::SleepOrWakeup(retryInterval);
                continue;
            }

            auto plan = BuildSchemaAlterPlan(
                description->GetPathDescription().GetTable(),
                description->GetPath(),
                input.DstPathId,
                input.DesiredSchema,
                input.Settings);
            if (plan.Status != NKikimrScheme::StatusSuccess) {
                co_return MakeErrorOutcome(input, txId, plan.Status, plan.Error);
            }

            if (!plan.HasChanges) {
                if (!alterCompletionConfirmed && (startedWithTxId || mayHaveProposedTxId)) {
                    auto waitRes = co_await context.SchemeShard.NotifyTxCompletion(input.SchemeShardId, txId);
                    const auto* completed = std::get_if<NKikimrScheme::TEvNotifyTxCompletionResult>(&waitRes);
                    if (!completed) {
                        co_await NAsyncRpc::SleepOrWakeup(retryInterval);
                        break;
                    }
                    if (completed->GetTxId() != txId) {
                        co_return MakeErrorOutcome(
                            input,
                            txId,
                            NKikimrScheme::StatusSchemeError,
                            "SchemeShard completed an unexpected transaction id");
                    }
                    alterCompletionConfirmed = true;
                    continue;
                }

                Sort(plan.NotReplicatedIndexes);
                co_return NGenerated::TDstSchemaChangerOutcome{
                    .TxId = txId,
                    .Status = NKikimrScheme::StatusSuccess,
                    .NotReplicatedIndexes = std::move(plan.NotReplicatedIndexes),
                };
            }

            if (alterCompletionConfirmed) {
                co_return MakeErrorOutcome(
                    input,
                    txId,
                    NKikimrScheme::StatusPreconditionFailed,
                    TStringBuilder() << "destination schema differs after the DDL transaction completed: "
                                     << plan.Error);
            }

            if (input.Settings.StopBeforeTableChange && plan.HasTableChanges) {
                co_return NGenerated::TDstSchemaChangerOutcome{
                    .TxId = txId,
                    .Status = NKikimrScheme::StatusSuccess,
                    .StoppedBeforeTableChange = true,
                };
            }

            if (!txId) {
                auto persistRes = co_await context.Parent.PersistTxId(allocatedTxId);
                const auto* persistedTxId = std::get_if<ui64>(&persistRes);
                if (!persistedTxId) {
                    co_await NAsyncRpc::SleepOrWakeup(retryInterval);
                    break;
                }
                txId = *persistedTxId;
            }

            mayHaveProposedTxId = true;
            auto modifyRes = co_await context.SchemeShard.ModifyScheme(
                input.SchemeShardId,
                txId,
                std::move(plan.Alter));

            if (const auto* completed = std::get_if<NKikimrScheme::TEvNotifyTxCompletionResult>(&modifyRes)) {
                if (completed->GetTxId() != txId) {
                    co_return MakeErrorOutcome(
                        input,
                        txId,
                        NKikimrScheme::StatusSchemeError,
                        "SchemeShard completed an unexpected transaction id");
                }
                alterCompletionConfirmed = true;
                continue;
            }

            const auto* proposed = std::get_if<NKikimrScheme::TEvModifySchemeTransactionResult>(&modifyRes);
            if (!proposed) {
                co_await NAsyncRpc::SleepOrWakeup(retryInterval);
                break;
            }

            bool reallocate = false;
            switch (proposed->GetStatus()) {
                case NKikimrScheme::StatusAccepted: {
                    if (proposed->GetTxId() != txId) {
                        co_return MakeErrorOutcome(
                            input,
                            txId,
                            NKikimrScheme::StatusSchemeError,
                            "SchemeShard returned an unexpected transaction id");
                    }
                    auto waitRes = co_await context.SchemeShard.NotifyTxCompletion(input.SchemeShardId, txId);
                    const auto* completed = std::get_if<NKikimrScheme::TEvNotifyTxCompletionResult>(&waitRes);
                    if (!completed) {
                        co_await NAsyncRpc::SleepOrWakeup(retryInterval);
                        reallocate = true;
                        break;
                    }
                    if (completed->GetTxId() != txId) {
                        co_return MakeErrorOutcome(
                            input,
                            txId,
                            NKikimrScheme::StatusSchemeError,
                            "SchemeShard completed an unexpected transaction id");
                    }
                    alterCompletionConfirmed = true;
                    break;
                }
                case NKikimrScheme::StatusMultipleModifications:
                case NKikimrScheme::StatusResourceExhausted:
                    co_await NAsyncRpc::SleepOrWakeup(retryInterval);
                    reallocate = true;
                    break;
                case NKikimrScheme::StatusAlreadyExists:
                    mayHaveProposedTxId = true;
                    break;
                default:
                    co_return MakeErrorOutcome(
                        input,
                        txId,
                        proposed->GetStatus(),
                        EnrichPoolErrorReason(proposed->GetReason(), input.DesiredSchema));
            }

            if (reallocate) {
                break;
            }
        }
    }
}

IActor* CreateSchemaChangeDstAlterer(
    const TActorId& parent,
    ui64 schemeShardId,
    ui64 rid,
    ui64 tid,
    TReplication::ETargetKind kind,
    const TPathId& dstPathId,
    const NKikimrReplication::TSchemaChange& desiredSchema,
    const TSchemaChangeDstAlterSettings& settings)
{
    TDstSchemaChangerInput input{
        .SchemeShardId = schemeShardId,
        .ReplicationId = rid,
        .TargetId = tid,
        .Kind = kind,
        .DstPathId = dstPathId,
        .DesiredSchema = desiredSchema,
        .Settings = settings,
    };

    return new NGenerated::TDstSchemaChangerActor(
        parent,
        schemeShardId,
        rid,
        tid,
        [input = std::move(input)](NGenerated::TDstSchemaChangerContext& context) {
            return RunDstSchemaChanger(input, context);
        });
}

}
