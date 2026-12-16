#include "dst_schema_changer.h"
#include "index_replication.h"

#include "logging.h"
#include "private_events.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/fulltext.h>
#include <ydb/core/base/path.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/tx/replication/common/family_settings.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>

#include <util/generic/hash.h>
#include <util/stream/output.h>

#include <algorithm>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

using namespace NSchemeShard;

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

} // anonymous namespace

// Executes the data-plane schema change after the controller has parked every
// worker at the same CDC barrier. It always describes before proposing and
// after completion: a completed SchemeShard notification alone is not enough
// to distinguish a replay from a conflicting concurrent DDL.
class TSchemaChangeDstAlterer: public TActorBootstrapped<TSchemaChangeDstAlterer> {
    void AllocateTxId() {
        Send(MakeTxProxyID(), new TEvTxUserProxy::TEvAllocateTxId);
        Become(&TThis::StateAllocateTxId);
    }

    STATEFN(StateAllocateTxId) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateAllocateTxId"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTxUserProxy::TEvAllocateTxIdResult, Handle);
        default:
            return StateBase(ev);
        }
    }

    void Handle(TEvTxUserProxy::TEvAllocateTxIdResult::TPtr& ev) {
        YDB_LOG_TRACE("Allocated tx id",
            {"txId", ev->Get()->TxId});

        PipeCache = ev->Get()->Services.LeaderPipeCache;
        if (Kind != TReplication::ETargetKind::Table || !DstPathId) {
            return Error(NKikimrScheme::StatusInvalidParameter,
                "schema changes are supported only for existing table targets");
        }

        AllocatedTxId = ev->Get()->TxId;
        DescribeDst();
    }

    STATEFN(StatePersistTxId) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvPrivate::TEvSchemaChangeDstAlterTxIdSaved, Handle);
        default:
            return StateBase(ev);
        }
    }

    void Handle(TEvPrivate::TEvSchemaChangeDstAlterTxIdSaved::TPtr& ev) {
        TxId = ev->Get()->TxId;
        ProposeAlter();
    }

    void DescribeDst() {
        Send(PipeCache, new TEvPipeCache::TEvForward(
            new TEvSchemeShard::TEvDescribeScheme(DstPathId), SchemeShardId));
        Become(&TThis::StateDescribeDst);
    }

    STATEFN(StateDescribeDst) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateDescribeDst"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvSchemeShard::TEvDescribeSchemeResult, Handle);
            sFunc(TEvents::TEvWakeup, DescribeDst);
        default:
            return StateBase(ev);
        }
    }

    bool CheckColumnFamily(
            const NKikimrSchemeOp::TColumnDescription& column,
            const NKikimrReplication::TSchemaChange::TColumn& desired,
            const THashMap<ui32, TStringBuf>& familyNames,
            TString& error)
    {
        // Family IDs are local to the destination cluster.
        const auto family = familyNames.find(column.GetFamily());
        if (family == familyNames.end() || family->second.empty()) {
            error = TStringBuilder() << "destination column '" << column.GetName()
                << "' refers to unknown family id " << column.GetFamily();
            return false;
        }

        if (family->second == desired.GetFamily()) {
            return true;
        }

        auto* changed = Alter.MutableAlterTable()->AddColumns();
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

        auto* changed = Alter.MutableAlterTable()->MutablePartitionConfig()->AddColumnFamilies();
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

    bool CheckAndBuildFamilies(const NKikimrSchemeOp::TTableDescription& current, TString& error) {
        THashSet<TString> desiredFamilies;
        for (const auto& family : DesiredSchema.GetFamilies()) {
            if (!family.GetName() || !desiredFamilies.insert(family.GetName()).second) {
                error = "schema change contains an invalid or duplicate column family";
                return false;
            }
        }

        for (const auto& column : DesiredSchema.GetColumns()) {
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

        for (const auto& desired : DesiredSchema.GetFamilies()) {
            const auto it = currentFamilies.find(desired.GetName());
            const auto* actual = it == currentFamilies.end() ? nullptr : it->second;
            if (!CheckAndBuildFamily(desired, actual, error)) {
                return false;
            }
        }

        return true;
    }

    bool CheckAndBuildAlter(const NKikimrSchemeOp::TTableDescription& current, TString& error) {
        if (current.KeyColumnNamesSize() != DesiredSchema.PrimaryKeyColumnNamesSize()) {
            error = "primary-key column count differs from the source schema";
            return false;
        }

        THashSet<TString> desiredKeys;
        for (ui32 i = 0; i < current.KeyColumnNamesSize(); ++i) {
            const auto& key = DesiredSchema.GetPrimaryKeyColumnNames(i);
            if (current.GetKeyColumnNames(i) != key || !desiredKeys.insert(key).second) {
                error = "primary-key columns differ from the source schema";
                return false;
            }
        }

        THashMap<TString, const NKikimrReplication::TSchemaChange::TColumn*> desiredColumns;
        for (const auto& column : DesiredSchema.GetColumns()) {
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
        Alter.Clear();
        Alter.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterTable);
        Alter.SetInternal(true);
        DstPathId.ToProto(Alter.MutableAlterTable()->MutablePathId());

        const bool hasFamilies = DesiredSchema.FamiliesSize();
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
                Alter.MutableAlterTable()->AddDropColumns()->SetName(column.GetName());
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
            if (hasFamilies && !CheckColumnFamily(column, *desired->second, familyNames, error)) {
                return false;
            }
        }

        for (const auto& desired : DesiredSchema.GetColumns()) {
            if (currentColumns.contains(desired.GetName())) {
                continue;
            }

            auto* added = Alter.MutableAlterTable()->AddColumns();
            added->SetName(desired.GetName());
            added->SetType(desired.GetType());
            if (AppData()->FeatureFlags.GetEnableChangeFeedDrivenIndexBuilds()
                && desired.GetName() == NTableIndex::NFulltext::RowIdColumn)
            {
                const auto& flags = AppData()->FeatureFlags;
                if (!flags.GetEnableFulltextIndexRowId() || !flags.GetEnableCompactFulltextIndex()) {
                    error = "Online fulltext/JSON replication requires compact and row-id support";
                    return false;
                }
                if (desired.GetType() != "Uint64") {
                    error = "Fulltext/JSON row-id column must have type Uint64";
                    return false;
                }
                Alter.MutableAlterTable()->SetSystemColumnNamesAllowed(true);
                added->SetNotNull(true);
                added->SetDefaultFromSequence(NTableIndex::NFulltext::RowIdSequenceName);
            }
            if (hasFamilies) {
                added->SetFamilyName(desired.GetFamily());
            }

            if (error.empty()) {
                error = TStringBuilder() << "missing destination column '" << desired.GetName() << "'";
            }
        }

        if (hasFamilies && !CheckAndBuildFamilies(current, error)) {
            return false;
        }

        return true;
    }

    bool CheckAndBuildIndexes(const NKikimrSchemeOp::TTableDescription& current,
            const TString& path, TString& error)
    {
        NotReplicatedIndexes.clear();
        THashMap<TString, const NKikimrReplication::TSchemaChange::TIndex*> desired;
        for (const auto& index : DesiredSchema.GetIndexes().GetItems()) {
            if (!desired.emplace(index.GetName(), &index).second) {
                error = "schema change contains duplicate indexes";
                return false;
            }
        }

        TString dropped;
        for (const auto& index : current.GetTableIndexes()) {
            const auto it = desired.find(index.GetName());
            if (it == desired.end()) {
                if (dropped) {
                    error = "dropping multiple indexes in one schema change is not supported";
                    return false;
                }

                dropped = index.GetName();
                continue;
            }

            const auto& expected = *it->second;
            const TString typeName = NKikimrSchemeOp::EIndexType_Name(index.GetType());
            const TString type = index.GetType() == NKikimrSchemeOp::EIndexTypeGlobal
                ? TString("GlobalSync") : typeName.substr(TStringBuf("EIndexType").size());
            const bool sameKeys = std::equal(expected.GetIndexColumns().begin(), expected.GetIndexColumns().end(),
                index.GetKeyColumnNames().begin(), index.GetKeyColumnNames().end());
            const bool sameData = std::equal(expected.GetDataColumns().begin(), expected.GetDataColumns().end(),
                index.GetDataColumnNames().begin(), index.GetDataColumnNames().end());
            const bool sameFulltext = !NTableIndex::IsFulltextOrJsonIndex(index.GetType())
                || !expected.HasFulltextSettings()
                || EqualFulltextSettings(expected.GetFulltextSettings(), index.GetFulltextIndexDescription().GetSettings());
            if (expected.GetType() != type || !sameKeys || !sameData || !sameFulltext) {
                error = TStringBuilder() << "destination index differs from source schema: " << index.GetName();
                return false;
            }

            desired.erase(it);
        }

        const NKikimrReplication::TSchemaChange::TIndex* added = nullptr;
        for (const auto& [name, index] : desired) {
            const auto indexType = GetSchemaIndexType(*index);
            const bool fulltext = NTableIndex::IsFulltextOrJsonIndex(indexType);
            const bool rowId = IsFulltextRowIdIndex(*index);
            if (index->GetType() == "GlobalSync" || fulltext || rowId) {
                if (fulltext || rowId) {
                    const auto& flags = AppData()->FeatureFlags;
                    if (!flags.GetEnableChangeFeedDrivenIndexBuilds() || !flags.GetEnableCompactFulltextIndex()
                        || !flags.GetEnableFulltextIndexRowId())
                    {
                        error = TStringBuilder() << "Online fulltext/JSON replication requires fulltext replication, compact and row-id support: " << name;
                        return false;
                    }
                    if (fulltext && (!NTableIndex::IsCompactFulltextIndex(indexType) || !index->HasFulltextSettings())) {
                        error = TStringBuilder() << "Unsupported source fulltext/JSON index format or missing settings: " << name;
                        return false;
                    }
                }
                if (added || dropped || HasTableChanges()) {
                    error = "combined ADD INDEX and other schema changes are not supported";
                    return false;
                }

                added = index;
                continue;
            }

            const auto& type = index->GetType();
            if (index->HasFulltextSettings() || type.StartsWith("GlobalFulltext") || type.StartsWith("GlobalJson")) {
                error = TStringBuilder() << "Unsupported fulltext/JSON index type '" << type << "': " << name;
                return false;
            }
            // Keep the same filtering as initial destination creation. An
            // index excluded there does not become an ADD on a later snapshot.
            const bool asyncReplication = AppData()->FeatureFlags.GetEnableAsyncIndexReplication();
            if (type == "GlobalUnique" || (type == "GlobalAsync" && asyncReplication)) {
                error = TStringBuilder() << "ADD INDEX replication is not supported: " << name;
                return false;
            }

            NotReplicatedIndexes.push_back(name);
        }

        if (added) {
            const auto type = GetSchemaIndexType(*added);
            if (!GlobalConsistency && !AppData()->FeatureFlags.GetEnableAsyncReplicationRowSyncIndex()
                && !NTableIndex::IsFulltextOrJsonIndex(type) && !IsFulltextRowIdIndex(*added))
            {
                error = "ADD SYNC INDEX replication requires global consistency";
                return false;
            }

            if (NTableIndex::IsFulltextOrJsonIndex(type)
                && type != NKikimrSchemeOp::EIndexTypeGlobalJson
                && type != NKikimrSchemeOp::EIndexTypeGlobalJsonCompact
                && !NKikimr::NFulltext::ValidateSettings(added->GetFulltextSettings(), error))
            {
                return false;
            }

            Alter.Clear();
            Alter.SetOperationType(NKikimrSchemeOp::ESchemeOpCreateIndexBuild);
            Alter.SetInternal(true);
            auto& build = *Alter.MutableInitiateIndexBuild();
            build.SetTable(path);
            build.SetForReplication(true);
            auto& index = *build.MutableIndex();
            index.SetName(added->GetName());
            index.SetType(type);
            if (NTableIndex::IsFulltextOrJsonIndex(type)) {
                *index.MutableFulltextIndexDescription()->MutableSettings() = added->GetFulltextSettings();
            }
            *index.MutableKeyColumnNames() = added->GetIndexColumns();
            *index.MutableDataColumnNames() = added->GetDataColumns();
            return true;
        }

        if (!dropped) {
            return true;
        }

        if (HasTableChanges()) {
            error = "combined DROP INDEX and table alteration is not supported";
            return false;
        }

        const auto parts = SplitPath(path);
        if (parts.empty()) {
            error = "destination table path is missing";
            return false;
        }

        Alter.Clear();
        Alter.SetOperationType(NKikimrSchemeOp::ESchemeOpDropIndex);
        Alter.SetInternal(true);
        Alter.SetWorkingDir(TString(ExtractParent(path)));
        Alter.MutableDropIndex()->SetTableName(parts.back());
        Alter.MutableDropIndex()->SetIndexName(dropped);
        return true;
    }

    bool HasTableChanges() const {
        const auto& alter = Alter.GetAlterTable();
        return alter.ColumnsSize()
            || alter.DropColumnsSize()
            || alter.GetPartitionConfig().ColumnFamiliesSize();
    }

    bool HasChanges() const {
        return HasTableChanges()
            || Alter.HasDropIndex()
            || Alter.HasAlterTableIndex()
            || Alter.HasSequence()
            || Alter.HasInitiateIndexBuild()
            || Alter.HasApplyIndexBuild()
            || Alter.HasCancelIndexBuild();
    }

    NKikimrScheme::EStatus CheckAndBuildIndexCompletion(
            const NKikimrSchemeOp::TTableDescription& current,
            const TString& path,
            TString& error)
    {
        bool found = false;
        Alter.Clear();
        for (const auto& index : current.GetTableIndexes()) {
            if (index.GetName() != ReadyIndex) {
                continue;
            }

            found = true;
            const auto state = index.GetState();
            const bool validState = state == NKikimrSchemeOp::EIndexStateWriteOnly
                || state == NKikimrSchemeOp::EIndexStateReady;
            // Existing reserved indexes must still complete after the creation
            // feature flag is disabled. Validate their identity and shape.
            const bool rowId = IsFulltextRowIdIndex(index);
            if ((index.GetType() != NKikimrSchemeOp::EIndexTypeGlobal
                && !NTableIndex::IsFulltextOrJsonIndex(index.GetType()) && !rowId) || !validState)
            {
                error = "Unexpected replica index type or state";
                return NKikimrScheme::StatusPreconditionFailed;
            }

            if (index.GetState() == NKikimrSchemeOp::EIndexStateWriteOnly) {
                Alter.SetOperationType(CancelIndex ? NKikimrSchemeOp::ESchemeOpCancelIndexBuild
                    : NKikimrSchemeOp::ESchemeOpApplyIndexBuild);
                Alter.SetInternal(true);
                auto& apply = *(CancelIndex ? Alter.MutableCancelIndexBuild() : Alter.MutableApplyIndexBuild());
                apply.SetTablePath(path);
                apply.SetIndexName(ReadyIndex);
                apply.SetSnapshotTxId(SnapshotTxId);
                apply.SetBuildIndexId(SnapshotTxId);
                apply.SetForReplication(true);
            }
        }

        if (!found && !CancelIndex) {
            error = "Replica index disappeared before Ready";
            return NKikimrScheme::StatusPathDoesNotExist;
        }

        return NKikimrScheme::StatusSuccess;
    }

    void Handle(TEvSchemeShard::TEvDescribeSchemeResult::TPtr& ev) {
        const auto& record = ev->Get()->GetRecord();
        switch (record.GetStatus()) {
        case NKikimrScheme::StatusSuccess:
            break;
        case NKikimrScheme::StatusPathDoesNotExist:
        case NKikimrScheme::StatusSchemeError:
        case NKikimrScheme::StatusAccessDenied:
        case NKikimrScheme::StatusInvalidParameter:
        case NKikimrScheme::StatusPreconditionFailed:
            return Error(record.GetStatus(),
                TStringBuilder() << "cannot describe destination table: " << record.GetReason());
        default:
            return RetryDescribe();
        }

        const auto& table = record.GetPathDescription().GetTable();
        RowIdColumnChange = false;
        PreparingRowIdSequence = false;
        if (!ReadyIndex && AppData()->FeatureFlags.GetEnableChangeFeedDrivenIndexBuilds()) {
            for (const auto& column : DesiredSchema.GetColumns()) {
                if (column.GetName() == NTableIndex::NFulltext::RowIdColumn) {
                    RowIdColumnChange = true;
                }
            }
            for (const auto& column : table.GetColumns()) {
                if (column.GetName() == NTableIndex::NFulltext::RowIdColumn) {
                    RowIdColumnChange = false;
                }
            }
            // The source provisions this reserved column and sequence before
            // building its unique row-id index. Reconcile each standard DDL
            // step from the catalog so a controller restart can resume it.
            if (RowIdColumnChange) {
                bool hasSequence = false;
                for (const auto& sequence : table.GetSequences()) {
                    hasSequence |= sequence.GetName() == NTableIndex::NFulltext::RowIdSequenceName;
                }
                if (!hasSequence) {
                    PreparingRowIdSequence = true;
                }
            }
        }
        TString error;
        if (ReadyIndex) {
            const auto status = CheckAndBuildIndexCompletion(table, record.GetPath(), error);
            if (status != NKikimrScheme::StatusSuccess) {
                return Error(status, error);
            }
        } else if (!CheckAndBuildAlter(table, error)) {
            return Error(NKikimrScheme::StatusPreconditionFailed, error);
        }

        if (DesiredSchema.HasIndexes() && !CheckAndBuildIndexes(table, record.GetPath(), error)) {
            return Error(NKikimrScheme::StatusPreconditionFailed, error);
        }

        if (PreparingRowIdSequence) {
            Alter.Clear();
            Alter.SetInternal(true);
            Alter.SetWorkingDir(record.GetPath());
            Alter.SetOperationType(NKikimrSchemeOp::ESchemeOpCreateSequence);
            Alter.MutableSequence()->SetName(NTableIndex::NFulltext::RowIdSequenceName);
        } else if (RowIdColumnChange && TxId && StartedWithTxId && !MayHaveProposedTxId && !AlterCompletionConfirmed) {
            return SubscribeTx(TxId);
        }

        if (!HasChanges()) {
            // SchemeShard publishes the new description at planning time,
            // before all destination shards finish ProposedWaitParts. The
            // persisted TxId may still own an in-flight DDL after recovery.
            // A fresh TxId that was never proposed has nothing to wait for.
            if (!AlterCompletionConfirmed && (StartedWithTxId || MayHaveProposedTxId)) {
                return SubscribeTx(TxId);
            }

            return Success();
        }

        if (AlterCompletionConfirmed) {
            if (RowIdColumnChange && !PreparingRowIdSequence) {
                PreviousTxId = TxId;
                TxId = 0;
                StartedWithTxId = false;
                MayHaveProposedTxId = false;
                AlterCompletionConfirmed = false;
                return AllocateTxId();
            }
            return Error(NKikimrScheme::StatusPreconditionFailed,
                TStringBuilder() << "destination schema differs after the DDL transaction completed: " << error);
        }

        if (StopBeforeTableChange && HasTableChanges()) {
            auto result = MakeHolder<TEvPrivate::TEvSchemaChangeDstAlterResult>(ReplicationId, TargetId, ReportedTxId());
            result->StoppedBeforeTableChange = true;
            Send(Parent, result.Release());
            return PassAway();
        }

        if (!TxId) {
            // A no-op description must not leave an unproposed transaction id
            // in durable barrier state: recovery would wait for it forever.
            TxId = AllocatedTxId;
            auto event = MakeHolder<TEvPrivate::TEvSchemaChangeDstAlterTxId>(ReplicationId, TargetId, TxId);
            event->PreviousTxId = PreviousTxId;
            Send(Parent, event.Release());
            Become(&TThis::StatePersistTxId);
            return;
        }

        ProposeAlter();
    }

    void ProposeAlter() {
        auto ev = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(TxId, SchemeShardId);
        *ev->Record.AddTransaction() = Alter;
        MayHaveProposedTxId = true;
        Send(PipeCache, new TEvPipeCache::TEvForward(ev.Release(), SchemeShardId, true));
        Become(&TThis::StateProposeAlter);
    }

    STATEFN(StateProposeAlter) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateProposeAlter"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvSchemeShard::TEvModifySchemeTransactionResult, Handle);
            hFunc(TEvSchemeShard::TEvNotifyTxCompletionResult, Handle);
            sFunc(TEvents::TEvWakeup, AllocateTxId);
        default:
            return StateBase(ev);
        }
    }

    void Handle(TEvSchemeShard::TEvModifySchemeTransactionResult::TPtr& ev) {
        const auto& record = ev->Get()->Record;
        switch (record.GetStatus()) {
        case NKikimrScheme::StatusAccepted:
            if (record.GetTxId() != TxId) {
                return Error(NKikimrScheme::StatusSchemeError, "SchemeShard returned an unexpected transaction id");
            }
            return SubscribeTx(record.GetTxId());
        case NKikimrScheme::StatusMultipleModifications:
        case NKikimrScheme::StatusResourceExhausted:
            return RetryAllocate();
        case NKikimrScheme::StatusAlreadyExists:
            // A lost proposal result can race its own completed DDL. Never
            // treat this as success blindly: re-describe and release workers
            // only if the destination exactly matches DesiredSchema.
            MayHaveProposedTxId = true;
            return DescribeDst();
        default:
            if (record.GetReason().find("unable determine pool") != TString::npos) {
                TStringBuilder reason;
                reason << record.GetReason();
                for (const auto& family : DesiredSchema.GetFamilies()) {
                    if (family.HasMedia()) {
                        reason << "; family '" << family.GetName() << "' requires pool kind '"
                            << family.GetMedia() << "'";
                    }
                }
                return Error(record.GetStatus(), reason);
            }
            return Error(record.GetStatus(), record.GetReason());
        }
    }

    void SubscribeTx(ui64 txId) {
        Send(PipeCache, new TEvPipeCache::TEvForward(
            new TEvSchemeShard::TEvNotifyTxCompletion(txId), SchemeShardId));
        Become(&TThis::StateProposeAlter);
    }

    void Handle(TEvSchemeShard::TEvNotifyTxCompletionResult::TPtr& ev) {
        if (ev->Get()->Record.GetTxId() != TxId) {
            return Error(NKikimrScheme::StatusSchemeError,
                "SchemeShard completed an unexpected transaction id");
        }

        AlterCompletionConfirmed = true;
        // Re-describe before releasing workers. This makes replay after a
        // controller restart safe and catches an ambiguous completion result.
        DescribeDst();
    }

    void Handle(TEvPipeCache::TEvDeliveryProblem::TPtr& ev) {
        if (ev->Get()->TabletId != SchemeShardId) {
            return;
        }
        RetryAllocate();
    }

    void Handle(TEvents::TEvUndelivered::TPtr&) {
        RetryAllocate();
    }

    void RetryDescribe() {
        Schedule(RetryInterval, new TEvents::TEvWakeup);
    }

    void RetryAllocate() {
        Schedule(RetryInterval, new TEvents::TEvWakeup);
    }

    void Success() {
        auto result = MakeHolder<TEvPrivate::TEvSchemaChangeDstAlterResult>(ReplicationId, TargetId, ReportedTxId());
        result->NotReplicatedIndexes = std::move(NotReplicatedIndexes);
        Sort(result->NotReplicatedIndexes);
        Send(Parent, result.Release());
        PassAway();
    }

    void Error(NKikimrScheme::EStatus status, const TString& error) {
        const TString reason = TStringBuilder() << "destination table " << DstPathId.ToString()
            << ", source schema version " << DesiredSchema.GetSourceSchemaVersion() << ": " << error;
        YDB_LOG_ERROR("Schema change destination alter failed",
            {"status", status},
            {"reason", reason});
        Send(Parent, new TEvPrivate::TEvSchemaChangeDstAlterResult(ReplicationId, TargetId, ReportedTxId(), status, reason));
        PassAway();
    }

    ui64 ReportedTxId() const {
        // Until the next row-id DDL is persisted, the barrier still owns the
        // completed sequence transaction. Flush/error replies must match it.
        return TxId ? TxId : PreviousTxId;
    }

    void PassAway() override {
        if (PipeCache) {
            Send(PipeCache, new TEvPipeCache::TEvUnlink(SchemeShardId));
        }
        TActorBootstrapped<TSchemaChangeDstAlterer>::PassAway();
    }

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::REPLICATION_CONTROLLER_DST_ALTERER;
    }

    TSchemaChangeDstAlterer(
            const TActorId& parent,
            ui64 schemeShardId,
            ui64 rid,
            ui64 tid,
            TReplication::ETargetKind kind,
            const TPathId& dstPathId,
            const NKikimrReplication::TSchemaChange& desiredSchema,
            const TSchemaChangeDstAlterSettings& settings)
        : Parent(parent)
        , SchemeShardId(schemeShardId)
        , ReplicationId(rid)
        , TargetId(tid)
        , Kind(kind)
        , DstPathId(dstPathId)
        , DesiredSchema(desiredSchema)
        , LogPrefix(CreateActorLogPrefix("SchemaChangeDstAlterer", ReplicationId, TargetId))
        , TxId(settings.TxId)
        , StopBeforeTableChange(settings.StopBeforeTableChange)
        , GlobalConsistency(settings.GlobalConsistency)
        , ReadyIndex(settings.IndexName)
        , SnapshotTxId(settings.SnapshotTxId)
        , CancelIndex(settings.CancelIndex)
        , StartedWithTxId(settings.TxId != 0)
    {
    }

    void Bootstrap() {
        YDB_LOG_CREATE_CONTEXT(LogPrefix);
        if (CancelIndex && !DstPathId) {
            // The controller fenced creation before the base was submitted.
            return Success();
        }
        AllocateTxId();
    }

    STATEFN(StateBase) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateBase"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvPipeCache::TEvDeliveryProblem, Handle);
            hFunc(TEvents::TEvUndelivered, Handle);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

private:
    const TActorId Parent;
    const ui64 SchemeShardId;
    const ui64 ReplicationId;
    const ui64 TargetId;
    const TReplication::ETargetKind Kind;
    const TPathId DstPathId;
    const NKikimrReplication::TSchemaChange DesiredSchema;
    NActors::NStructuredLog::TStructuredMessage LogPrefix;

    ui64 TxId = 0;
    ui64 AllocatedTxId = 0;
    ui64 PreviousTxId = 0;
    const bool StopBeforeTableChange;
    const bool GlobalConsistency;
    const TString ReadyIndex;
    const ui64 SnapshotTxId;
    const bool CancelIndex;
    bool StartedWithTxId;
    bool RowIdColumnChange = false;
    bool PreparingRowIdSequence = false;
    bool MayHaveProposedTxId = false;
    bool AlterCompletionConfirmed = false;
    TVector<TString> NotReplicatedIndexes;
    TActorId PipeCache;
    NKikimrSchemeOp::TModifyScheme Alter;
    static constexpr auto RetryInterval = TDuration::Seconds(10);
};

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
    return new TSchemaChangeDstAlterer(parent, schemeShardId, rid, tid, kind, dstPathId, desiredSchema, settings);
}

}
