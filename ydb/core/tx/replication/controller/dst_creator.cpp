#include "dst_scheme_tx_actor.h"
#include "dst_creator.h"
#include "index_replication.h"
#include "logging.h"
#include "private_events.h"
#include "target_discoverer.h"
#include "target_table.h"
#include "util.h"
#include "topic_mirror.h"

#include <ydb/core/base/path.h>
#include <ydb/core/base/table_index.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/cms/console/configs_dispatcher.h>
#include <ydb/core/persqueue/public/constants.h>
#include <ydb/core/persqueue/public/schema/schema.h>
#include <ydb/core/persqueue/public/utils.h>
#include <ydb/core/protos/console_config.pb.h>
#include <ydb/core/protos/pqconfig.pb.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/tx/replication/common/family_settings.h>
#include <ydb/core/tx/replication/ydb_proxy/ydb_proxy.h>
#include <ydb/core/tx/scheme_board/events.h>
#include <ydb/core/tx/scheme_board/subscriber.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/core/ydb_convert/table_description.h>
#include <ydb/core/ydb_convert/topic_description.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>

#include <util/generic/hash.h>
#include <util/string/join.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

using namespace NConsole;
using namespace NSchemeShard;

namespace {

bool CheckColumnFamilySettings(
        const NKikimrSchemeOp::TFamilyDescription& expected,
        const NKikimrSchemeOp::TFamilyDescription& actual,
        TString& error)
{
    const auto name = GetFamilyName(expected);

    const auto expectedCodec = GetColumnCodec(expected);
    const auto actualCodec = GetColumnCodec(actual);
    if (expectedCodec != actualCodec) {
        error = TStringBuilder() << "Column family codec mismatch"
            << ": name: " << name
            << ", expected: " << static_cast<ui32>(expectedCodec)
            << ", got: " << static_cast<ui32>(actualCodec);
        return false;
    }

    if (expectedCodec == NKikimrSchemeOp::ColumnCodecZSTD) {
        const auto expectedLevel = expected.HasColumnCodecLevel() ? expected.GetColumnCodecLevel() : 1;
        const auto actualLevel = actual.HasColumnCodecLevel() ? actual.GetColumnCodecLevel() : 1;
        if (expectedLevel != actualLevel) {
            error = TStringBuilder() << "Column family compression level mismatch"
                << ": name: " << name
                << ", expected: " << expectedLevel
                << ", got: " << actualLevel;
            return false;
        }
    }

    const auto expectedCacheMode = expected.GetColumnCacheMode();
    const auto actualCacheMode = actual.GetColumnCacheMode();
    if (expectedCacheMode != actualCacheMode) {
        error = TStringBuilder() << "Column family cache mode mismatch"
            << ": name: " << name
            << ", expected: " << static_cast<ui32>(expectedCacheMode)
            << ", got: " << static_cast<ui32>(actualCacheMode);
        return false;
    }

    const auto& expectedData = expected.GetStorageConfig().GetData();
    const auto& expectedMedia = expectedData.GetPreferredPoolKind();
    if (!expectedMedia || expectedData.GetAllowOtherKinds()) {
        return true;
    }

    const auto& actualData = actual.GetStorageConfig().GetData();
    const auto& actualMedia = actualData.GetPreferredPoolKind();
    if (expectedMedia == actualMedia && !actualData.GetAllowOtherKinds()) {
        return true;
    }

    error = TStringBuilder() << "Column family media mismatch"
        << ": name: " << name
        << ", expected: " << expectedMedia
        << ", got: " << actualMedia;
    return false;
}

bool AreLiteralDefaultsEqual(
        const NKikimrSchemeOp::TColumnDescription& expected,
        const NKikimrSchemeOp::TColumnDescription& actual)
{
    if (expected.HasDefaultFromLiteral() != actual.HasDefaultFromLiteral()) {
        return false;
    }

    if (!expected.HasDefaultFromLiteral()) {
        return true;
    }

    const auto& expectedDefault = expected.GetDefaultFromLiteral();
    const auto& actualDefault = actual.GetDefaultFromLiteral();
    return expectedDefault.SerializeAsString() == actualDefault.SerializeAsString();
}

bool IsImported(const NKikimrSchemeOp::TTableDescription& table) {
    return table.GetReplicationConfig().GetImportState() == NKikimrSchemeOp::TTableReplicationConfig::IMPORTED;
}

} // anonymous namespace

class TDstCreator: public TDstSchemeTxActor<TDstCreator> {
    friend class TDstSchemeTxActor<TDstCreator>;

    struct TUndiscoveredIndex {
        TString Name;
        TVector<TReplication::ITarget::IConfig::TPtr> Targets;
        size_t NextTarget = 0;
        std::pair<ui64, ui64> CreatedAt{};

        TString GetBackingTablePath() const {
            const auto& target = *Targets[NextTarget];
            return target.GetSrcIsImpl() ? target.GetSrcPath()
                : CanonizePath(ChildPath(SplitPath(target.GetSrcPath()), TString(NTableIndex::ImplTable)));
        }
    };

    struct TBootstrapIndexSchema {
        TReplication::ITarget::IConfig::TPtr Config;
        google::protobuf::RepeatedPtrField<TProtoStringType> KeyColumns;
        google::protobuf::RepeatedPtrField<Ydb::Table::ColumnMeta> Columns;
    };

    bool IsStandby() const {
        return DesiredState == TReplication::EState::Ready;
    }

    void Resolve(const TPathId& pathId) {
        auto request = MakeHolder<NSchemeCache::TSchemeCacheNavigate>();
        request->DatabaseName = Database;

        auto& entry = request->ResultSet.emplace_back();
        entry.TableId = pathId;
        entry.RequestType = NSchemeCache::TSchemeCacheNavigate::TEntry::ERequestType::ByTableId;
        entry.Operation = NSchemeCache::TSchemeCacheNavigate::OpPath;
        entry.RedirectRequired = false;

        Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvNavigateKeySet(request.Release()));
        Become(&TThis::StateResolveDatabase);
    }

    STATEFN(StateResolveDatabase) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateResolveDatabase"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, Handle);
        default:
            return StateBase(ev);
        }
    }

    void Handle(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
        const auto* response = ev->Get()->Request.Get();

        Y_ABORT_UNLESS(response->ResultSet.size() == 1);
        const auto& entry = response->ResultSet.front();

        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()},
            {"entry", entry});

        switch (entry.Status) {
        case NSchemeCache::TSchemeCacheNavigate::EStatus::Ok:
            break;
        default:
            YDB_LOG_WARN("Unexpected status",
                {"entry", entry});
            return Error(NKikimrScheme::StatusSchemeError, "Cannot resolve domain info");
        }

        if (!entry.DomainInfo) {
            YDB_LOG_ERROR("Empty domain info",
                {"entry", entry});
            return Error(NKikimrScheme::StatusSchemeError, "Empty domain info");
        }

        if (entry.SecurityObject) {
            Owner = entry.SecurityObject->GetOwnerSID();
        }

        DescribeSrcPath(true);
    }

    void GetTableProfiles() {
        YDB_LOG_TRACE("Get table profiles");

        using namespace NKikimrConsole;
        auto ev = MakeHolder<TEvConfigsDispatcher::TEvGetConfigRequest>((ui32)TConfigItem::TableProfilesConfigItem);
        Send(MakeConfigsDispatcherID(SelfId().NodeId()), std::move(ev), IEventHandle::FlagTrackDelivery);

        Become(&TThis::StateGetTableProfiles);
    }

    STATEFN(StateGetTableProfiles) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateGetTableProfiles"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvConfigsDispatcher::TEvGetConfigResponse, Handle);
            sFunc(TEvents::TEvUndelivered, DescribeSrcPath);
        default:
            return StateBase(ev);
        }
    }

    void Handle(TEvConfigsDispatcher::TEvGetConfigResponse::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});
        TableProfiles.Load(ev->Get()->Config->GetTableProfilesConfig());
        DescribeSrcPath();
    }

    void DescribeSrcPath(bool bootstrap = false) {
        Become(&TThis::StateDescribeSrcPath);

        switch (Kind) {
        case TReplication::ETargetKind::Table:
        case TReplication::ETargetKind::IndexTable:
            if (bootstrap) {
                GetTableProfiles();
            } else {
                Send(YdbProxy, new TEvYdbProxy::TEvDescribeTableRequest(SrcPath, NYdb::NTable::TDescribeTableSettings()
                    .WithSetVal(true)
                    .RequestType("replication")
                    .WithKeyShardBoundary(true)),
                    0,
                    RetryGeneration);
            }
            break;
        case TReplication::ETargetKind::Topic:
            Send(YdbProxy, new TEvYdbProxy::TEvDescribeTopicRequest(SrcPath, {}), 0, RetryGeneration);
            break;
        case TReplication::ETargetKind::Transfer:
            Y_ABORT("unreachable");
        }
    }

    STATEFN(StateDescribeSrcPath) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateDescribeSrcPath"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvYdbProxy::TEvDescribeTableResponse, Handle);
            hFunc(TEvYdbProxy::TEvDescribeTopicResponse, Handle);
            hFunc(TEvents::TEvWakeup, Handle);
        default:
            return StateBase(ev);
        }
    }

    static NKikimrScheme::EStatus ConvertStatus(NYdb::EStatus status) {
        switch (status) {
        case NYdb::EStatus::SUCCESS:
            return NKikimrScheme::StatusSuccess;
        case NYdb::EStatus::BAD_REQUEST:
            return NKikimrScheme::StatusInvalidParameter;
        case NYdb::EStatus::UNAUTHORIZED:
            return NKikimrScheme::StatusAccessDenied;
        case NYdb::EStatus::SCHEME_ERROR:
            return NKikimrScheme::StatusSchemeError;
        case NYdb::EStatus::PRECONDITION_FAILED:
            return NKikimrScheme::StatusPreconditionFailed;
        case NYdb::EStatus::ALREADY_EXISTS:
            return NKikimrScheme::StatusAlreadyExists;
        default:
            return NKikimrScheme::StatusNotAvailable;
        }
    }

    std::optional<TString> FindIndexWithoutTarget(const NYdb::NTable::TTableDescription& description) const {
        if (!IndexTargets || Kind != TReplication::ETargetKind::Table || Switchover) {
            return std::nullopt;
        }
        // Same targets as ExpandTableTargets: a recreated index can keep its name and need another impl table.
        for (const auto& index : description.GetIndexDescriptions()) {
            if (index.GetIndexType() == NYdb::NTable::EIndexType::GlobalAsync) {
                continue;
            }
            const auto type = NTableIndex::TryConvertIndexType(index.GetIndexType(),
                AppData()->FeatureFlags.GetEnableCompactFulltextIndex());
            if (!type || !NTableIndex::HasReplicatedImplTables(*type)) {
                continue;
            }
            const TString name{index.GetIndexName()};
            if (*type == NKikimrSchemeOp::EIndexTypeGlobal || *type == NKikimrSchemeOp::EIndexTypeGlobalUnique) {
                if (!IndexTargets->contains(name)) {
                    return name;
                }
                continue;
            }
            TVector<TString> keys;
            for (const auto& column : index.GetIndexColumns()) {
                keys.emplace_back(column.data(), column.size());
            }
            for (const auto implTable : NTableIndex::GetImplTables(*type, keys)) {
                const TString path = TStringBuilder() << name << '/' << implTable;
                if (!IndexTargets->contains(path)) {
                    return path;
                }
            }
        }
        return std::nullopt;
    }

    void Handle(TEvYdbProxy::TEvDescribeTableResponse::TPtr& ev) {
        if (ev->Cookie != RetryGeneration) {
            return;
        }

        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});

        Y_ABORT_UNLESS(Kind == TReplication::ETargetKind::Table || Kind == TReplication::ETargetKind::IndexTable);
        const auto& result = ev->Get()->Result;

        if (!result.IsSuccess()) {
            if (IsRetryableError(result)) {
                ReportStatus(TStringBuilder() << "Cannot describe source table " << SrcPath
                    << ": " << result.GetStatus() << ", " << result.GetIssues().ToOneLineString());
                return Retry();
            }

            return Error(ConvertStatus(result.GetStatus()), TStringBuilder() << "Cannot describe table"
                << ": status: " << result.GetStatus()
                << ", issue: " << result.GetIssues().ToOneLineString());
        }

        const auto description = result.GetTableDescription();
        const auto& sourceTable = NYdb::TProtoAccessor::GetProto(description);
        if (Kind == TReplication::ETargetKind::Table
            && AppData()->FeatureFlags.GetEnableChangeFeedDrivenIndexBuilds())
        {
            const auto pendingIndexes = GetBuildingFulltextIndexes(sourceTable);
            if (!pendingIndexes.empty()) {
                ReportStatus(TStringBuilder() << "Waiting for source fulltext/JSON index builds on "
                    << SrcPath << ": " << JoinSeq(", ", pendingIndexes));
                return Retry();
            }
        }
        ReportStatus({});

        if (FulltextOrJsonIndex && (InitialScan || CreatePlaceholder)) {
            SourceBackingTable = description;
            return SubscribeDstPath();
        }

        if (StrictOwnership && Kind == TReplication::ETargetKind::Table && !Switchover) {
            if (const auto index = FindBuildingIndex(description)) {
                // A destination index created now would be ready but empty; a later round retries the join.
                return Error(NKikimrScheme::StatusNotAvailable, TStringBuilder()
                    << "Source index is being built: " << index);
            }
        }
        if (const auto missing = FindIndexWithoutTarget(description)) {
            // Created here, it would be READY and never filled.
            return Error(NKikimrScheme::StatusNotAvailable, TStringBuilder()
                << "Source index has no replication target yet: " << *missing);
        }

        BootstrapIndexTargets.clear();
        BootstrapIndexSchemas.clear();
        UndiscoveredIndexes.clear();
        SourceTableForReconciliation.reset();
        if (DiscoveredIndexes) {
            const bool compactFulltext = AppData()->FeatureFlags.GetEnableCompactFulltextIndex();
            for (const auto& source : sourceTable.indexes()) {
                if (DiscoveredIndexes->contains(source.name())
                    || (!IsFulltextIndex(source) && !IsFulltextRowIdIndex(source)))
                {
                    continue;
                }
                auto targets = GetReplicatedIndexTargets(NYdb::TProtoAccessor::FromProto(source),
                    SrcPath, DstPath, compactFulltext);
                if (targets.empty()) {
                    return Error(NKikimrScheme::StatusPreconditionFailed, TStringBuilder()
                        << "Cannot determine source backing tables for index " << source.name());
                }
                UndiscoveredIndexes.push_back({source.name(), std::move(targets)});
            }
        }

        if (!UndiscoveredIndexes.empty()) {
            if (StreamPath.empty()) {
                return Error(NKikimrScheme::StatusPreconditionFailed,
                    "Cannot reconcile source indexes without the source changefeed path");
            }
            SourceTableForReconciliation = description;
            return DescribeStream();
        }
        BuildDestinationTable(description);
    }

    void DescribeUndiscoveredIndex() {
        if (UndiscoveredIndexes.empty()) {
            auto description = std::move(*SourceTableForReconciliation);
            SourceTableForReconciliation.reset();
            return BuildDestinationTable(description);
        }

        Send(YdbProxy, new TEvYdbProxy::TEvDescribeTableRequest(UndiscoveredIndexes.back().GetBackingTablePath(),
            NYdb::NTable::TDescribeTableSettings().RequestType("replication")), 0, RetryGeneration);
        Become(&TThis::StateDescribeUndiscoveredIndex);
    }

    STATEFN(StateDescribeUndiscoveredIndex) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvYdbProxy::TEvDescribeTableResponse, HandleUndiscoveredIndex);
            hFunc(TEvents::TEvWakeup, Handle);
        default:
            return StateBase(ev);
        }
    }

    void HandleUndiscoveredIndex(TEvYdbProxy::TEvDescribeTableResponse::TPtr& ev) {
        if (ev->Cookie != RetryGeneration) {
            return;
        }

        auto& index = UndiscoveredIndexes.back();
        const auto& result = ev->Get()->Result;
        if (!result.IsSuccess()) {
            if (result.GetStatus() == NYdb::EStatus::SCHEME_ERROR) {
                auto path = index.GetBackingTablePath();
                if (path == MissingIndexBackingTable) {
                    return Error(NKikimrScheme::StatusPreconditionFailed, TStringBuilder()
                        << "Source index " << index.Name << " still exists, but its expected backing table " << path
                        << " could not be described. The source and destination index layouts may differ: "
                        << result.GetIssues().ToOneLineString());
                }
                // Refresh the base table description to account for a concurrent index drop.
                MissingIndexBackingTable = std::move(path);
                return Retry();
            }
            if (IsRetryableError(result)) {
                return Retry();
            }
            return Error(ConvertStatus(result.GetStatus()), TStringBuilder()
                << "Cannot describe source backing table for index " << index.Name << ": " << result.GetIssues().ToOneLineString());
        }

        if (MissingIndexBackingTable && index.GetBackingTablePath() == MissingIndexBackingTable) {
            MissingIndexBackingTable.clear();
        }
        const auto description = result.GetTableDescription();
        const auto& table = NYdb::TProtoAccessor::GetProto(description);
        const auto& createdAt = table.self().created_at();
        if (!createdAt.plan_step()) {
            return Error(NKikimrScheme::StatusPreconditionFailed, TStringBuilder()
                << "Source backing table for index " << index.Name << " has no creation version");
        }

        const std::pair<ui64, ui64> version(createdAt.plan_step(), createdAt.tx_id());
        if (version <= *StreamCreated) {
            // All backing tables for this index must belong to the same creation.
            if (index.NextTarget && version != index.CreatedAt) {
                return Retry();
            }
            index.CreatedAt = version;
            BootstrapIndexSchemas.push_back({
                std::move(index.Targets[index.NextTarget]), table.primary_key(), table.columns()
            });
            if (++index.NextTarget < index.Targets.size()) {
                return DescribeUndiscoveredIndex();
            }
        } else if (index.NextTarget) {
            return Retry();
        } else {
            // Schema replay cannot build these indexes. Bootstrapping from a later
            // schema can also expose an index to an earlier replay that drops it.
            return Error(NKikimrScheme::StatusPreconditionFailed, TStringBuilder()
                << "Source index " << index.Name << " appeared after the changefeed was created; "
                << "schema replay cannot build this index. Recreate replication after the source index is ready");
        }
        UndiscoveredIndexes.pop_back();
        DescribeUndiscoveredIndex();
    }

    void BuildDestinationTable(const NYdb::NTable::TTableDescription& description) {
        const auto& sourceTable = NYdb::TProtoAccessor::GetProto(description);
        Ydb::Table::CreateTableRequest scheme;
        description.SerializeTo(scheme);

        // SDK table descriptions do not retain literal defaults when serialized.
        THashMap<TStringBuf, const Ydb::TypedValue*> literalDefaults;
        for (const auto& column : sourceTable.columns()) {
            if (column.has_from_literal()) {
                literalDefaults.emplace(column.name(), &column.from_literal());
            }
        }
        for (auto& column : *scheme.mutable_columns()) {
            if (const auto it = literalDefaults.find(column.name()); it != literalDefaults.end()) {
                column.mutable_from_literal()->CopyFrom(*it->second);
            }
        }

        // async indexes are unsupported if the EnableAsyncIndexReplication feature flag is unset,
        // others are always supported
        auto& indexes = *scheme.mutable_indexes();
        NotReplicatedIndexes.clear();
        for (auto it = indexes.begin(); it != indexes.end();) {
            const bool unsupportedAsync = it->type_case() == Ydb::Table::TableIndex::kGlobalAsyncIndex
                && !AppData()->FeatureFlags.GetEnableAsyncIndexReplication();
            if (unsupportedAsync) {
                NotReplicatedIndexes.push_back(it->name());
                it = indexes.erase(it);
                continue;
            }
            ++it;
        }

        Ydb::StatusIds::StatusCode status;
        TString error;

        // Sequences (e.g. for serial columns) are only created by the indexed flavor of the create
        // operation, so it is required whenever some column defaults from a sequence.
        bool hasSequences = false;
        for (const auto& column : scheme.columns()) {
            if (column.has_from_sequence()) {
                hasSequences = true;
                break;
            }
        }
        const bool indexedTable = scheme.indexes_size() || hasSequences;

        if (!FillTableDescription(TxBody, scheme, TableProfiles, status, error, indexedTable)) {
            return Error(NKikimrScheme::StatusSchemeError, error);
        }

        std::pair<TString, TString> pathPair;
        if (!TrySplitPathByDb(DstPath, Database, pathPair, error)) {
            return Error(NKikimrScheme::StatusSchemeError, error);
        }

        TxBody.SetWorkingDir(pathPair.first);

        NKikimrSchemeOp::TTableDescription* desc = nullptr;
        if (indexedTable) {
            NeedToCheck = true;
            TxBody.SetOperationType(NKikimrSchemeOp::ESchemeOpCreateIndexedTable);
            TxBody.SetInternal(true);
            desc = TxBody.MutableCreateIndexedTable()->MutableTableDescription();
            if (!FillIndexDescription(*TxBody.MutableCreateIndexedTable(), scheme,
                    AppData()->FeatureFlags.GetEnableCompactFulltextIndex(), status, error, RestoreBloomPrefixes)) {
                return Error(NKikimrScheme::StatusSchemeError, error);
            }
            for (auto& index : *TxBody.MutableCreateIndexedTable()->MutableIndexDescription()) {
                if (!NTableIndex::IsFulltextOrJsonIndex(index.GetType())) {
                    continue;
                }
                for (const auto& source : sourceTable.indexes()) {
                    if (source.name() != index.GetName()) {
                        continue;
                    }
                    if (source.has_global_fulltext_plain_index()) {
                        *index.MutableFulltextIndexDescription()->MutableSettings()
                            = source.global_fulltext_plain_index().fulltext_settings();
                    } else if (source.has_global_fulltext_relevance_index()) {
                        *index.MutableFulltextIndexDescription()->MutableSettings()
                            = source.global_fulltext_relevance_index().fulltext_settings();
                    }
                    break;
                }
            }
        } else {
            TxBody.SetOperationType(NKikimrSchemeOp::ESchemeOpCreateTable);
            desc = TxBody.MutableCreateTable();
        }

        // Import replaces the placeholder. SWITCHOVER keeps the destination's filters.
        if (RestoreBloomPrefixes && InitialScan) {
            RestoreRowTableBloomFilterSettings(*desc, scheme);
        }

        desc->SetName(pathPair.second);

        // Column conversion already copies the row-id default and its sequence.
        for (const auto& column : desc->GetColumns()) {
            if (column.GetName() == NTableIndex::NFulltext::RowIdColumn) {
                desc->SetSystemColumnNamesAllowed(true);
                break;
            }
        }

        FillReplicationConfig(*desc->MutableReplicationConfig());
        if (scheme.indexes_size()) {
            for (auto& index : *TxBody.MutableCreateIndexedTable()->MutableIndexDescription()) {
                // Local indexes live inside the table and have no impl tables to replicate.
                // Async indexes are maintained by the destination's own change exchange.
                // Other index tables have independent replication targets.
                if (NTableIndex::HasReplicatedImplTables(index.GetType())) {
                    for (auto& implTable : *index.MutableIndexImplTableDescriptions()) {
                        FillReplicationConfig(*implTable.MutableReplicationConfig());
                    }
                }
            }
        }

        AllocateTxId();
    }

    void Handle(TEvYdbProxy::TEvDescribeTopicResponse::TPtr& ev) {
        if (ev->Cookie != RetryGeneration) {
            return;
        }

        const auto& result = ev->Get()->Result;
        if (!result.IsSuccess()) {
            if (IsRetryableError(result)) {
                return Retry();
            }

            return Error(ConvertStatus(result.GetStatus()), result.GetIssues().ToOneLineString());
        }

        if (TopicMirror.Error) {
            return Error(NKikimrScheme::StatusInvalidParameter, TopicMirror.Error);
        }

        const auto& source = result.GetTopicDescription();
        ui32 rootPartitions = 0;
        for (const auto& partition : source.GetPartitions()) {
            if (partition.GetParentPartitionIds().empty()) {
                ++rootPartitions;
            }
        }
        if (rootPartitions == 0) {
            return Error(NKikimrScheme::StatusInvalidParameter, "Source topic has no root partitions");
        }

        if (Switchover || AttachImportedTopic) {
            SourceTopic.emplace(source);
        }

        if (Switchover) {
            return AllocateTxId();
        }

        auto request = BuildTopicMirrorRequest(source, TopicMirror.Config->GetConsumer());
        // Create the source roots without triggering local splits when mirroring is activated.
        request.mutable_partitioning_settings()->set_min_active_partitions(rootPartitions);
        request.mutable_partitioning_settings()->set_max_active_partitions(NPQ::MAX_TOPIC_PARTITIONS);

        request.set_path(CanonizePath(DstPath));
        TopicPreparer = Register(NPQ::NSchema::CreateCreateTopicActor(SelfId(), {
            .Database = Database,
            .Request = std::move(request),
            .PrepareOnly = true,
        }));
        Become(&TThis::StatePrepareTopic);
    }

    STATEFN(StatePrepareTopic) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StatePrepareTopic"});
        switch (ev->GetTypeRewrite()) {
            hFunc(NPQ::NSchema::TEvSchemaResponse, Handle);
        default:
            return StateBase(ev);
        }
    }

    void Handle(NPQ::NSchema::TEvSchemaResponse::TPtr& ev) {
        if (ev->Sender != TopicPreparer) {
            return;
        }
        TopicPreparer = {};

        auto& response = *ev->Get();
        if (response.Status != Ydb::StatusIds::SUCCESS) {
            return Error(ConvertStatus(static_cast<NYdb::EStatus>(response.Status)), response.ErrorMessage);
        }

        TxBody = std::move(response.ModifyScheme);

        std::pair<TString, TString> path;
        TString error;
        if (!TrySplitPathByDb(DstPath, Database, path, error)) {
            return Error(NKikimrScheme::StatusInvalidParameter, error);
        }
        // Keep missing parent directories in Name so SchemeShard can create them.
        TxBody.SetWorkingDir(path.first);
        TxBody.MutableCreatePersQueueGroup()->SetName(path.second);

        // Start mirroring only after the controller has persisted the destination id.
        TxBody.MutableCreatePersQueueGroup()->MutablePQTabletConfig()
            ->SetReplicationSourceConsumer(TopicMirror.Config->GetConsumer());

        AllocateTxId();
    }

    void FillReplicationConfig(NKikimrSchemeOp::TTableReplicationConfig& replicationConfig) const {
        NController::FillReplicationConfig(replicationConfig, Mode, Consistency);
        if (CreatePlaceholder) {
            replicationConfig.SetImportState(NKikimrSchemeOp::TTableReplicationConfig::WAITING_IMPORT);
        }
        if (AssignOwner) {
            PathId.ToProto(replicationConfig.MutableOwnerPathId());
        }
    }

    void OnTxIdAllocated() {
        if (AttachTx.HasOperationType()) {
            ExecuteSchemeTx(AttachTx);
        } else if (InitialScan || CreatePlaceholder) {
            CreateDst();
        } else {
            DescribeDstPath();
        }
    }

    void CreateDst() {
        ExecuteSchemeTx(TxBody);
    }

    void PrepareSwitchover(const NKikimrScheme::TEvDescribeSchemeResult& desc) {
        // Demote the table the replication did not create: the same internal alter the controller
        // already uses to release a destination on DONE, in the opposite direction.
        AttachTx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterTable);
        DstPathId.ToProto(AttachTx.MutableAlterTable()->MutablePathId());
        auto& config = *AttachTx.MutableAlterTable()->MutableReplicationConfig();
        FillReplicationConfig(config);
        // The data is already in place, which is what the attach path means by a complete import.
        config.SetImportState(NKikimrSchemeOp::TTableReplicationConfig::IMPORTED);

        ExecuteAttach(desc.GetPathDescription());
    }

    void ClaimImportedTopic(const NKikimrScheme::TEvDescribeSchemeResult& desc) {
        const auto& description = desc.GetPathDescription();
        AttachTx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterPersQueueGroup);
        AttachTx.SetWorkingDir(TString(ExtractParent(desc.GetPath())));
        auto& alter = *AttachTx.MutableAlterPersQueueGroup();
        alter.SetName(description.GetSelf().GetName());
        alter.SetPathId(DstPathId.LocalPathId);
        auto& config = *alter.MutablePQTabletConfig();
        config.CopyFrom(description.GetPersQueueGroup().GetPQTabletConfig());
        config.SetReplicationSourceConsumer(TopicMirror.Config->GetConsumer());

        ExecuteAttach(description);
    }

    void ExecuteAttach(const NKikimrSchemeOp::TPathDescription& desc) {
        const auto version = desc.GetSelf().GetPathVersion();
        if (AttachRefusal && AttachRefusal->PathVersion == version) {
            return Error(AttachRefusal->Status, AttachRefusal->Reason);
        }

        // Only claim the destination version we validated, then describe it again before reporting success.
        AttachTx.SetInternal(true);
        auto& condition = *AttachTx.AddApplyIf();
        condition.SetPathId(DstPathId.LocalPathId);
        condition.SetPathVersion(version);
        NeedToCheck = true;
        AllocateTxId();
    }

    void OnSchemeTxResult(const NKikimrScheme::TEvModifySchemeTransactionResult& record) {
        switch (record.GetStatus()) {
        case NKikimrScheme::StatusAccepted:
            if (!NeedToCheck) {
                DstPathId = TPathId(SchemeShardId, record.GetPathId());
            }
            Y_DEBUG_ABORT_UNLESS(TxId == record.GetTxId());
            return SubscribeTx(record.GetTxId());
        case NKikimrScheme::StatusMultipleModifications:
            if (record.HasPathCreateTxId()) {
                NeedToCheck = true;
                return SubscribeTx(record.GetPathCreateTxId());
            }
            if (AttachTx.HasOperationType()) {
                return Retry();
            }
            return Error(record.GetStatus(), record.GetReason());
        case NKikimrScheme::StatusResourceExhausted:
            // Claiming a topic adds no partitions. Retry the in-flight ALTER limit.
            if (AttachTx.HasAlterPersQueueGroup()) {
                return Retry();
            }
            return Error(record.GetStatus(), record.GetReason());
        case NKikimrScheme::StatusAlreadyExists:
            return DescribeDstPath();
        case NKikimrScheme::StatusPreconditionFailed:
        case NKikimrScheme::StatusPathDoesNotExist:
            if (AttachTx.HasOperationType()) {
                // If the destination changed, revalidate it. Otherwise report the refusal
                // rather than repeating the same alter.
                AttachRefusal = TRefusal{
                    .PathVersion = AttachTx.GetApplyIf(0).GetPathVersion(),
                    .Status = record.GetStatus(),
                    .Reason = record.GetReason(),
                };
                return DescribeDstPath();
            }
            return Error(record.GetStatus(), record.GetReason());
        default:
            return Error(record.GetStatus(), record.GetReason());
        }
    }

    void OnSchemeTxComplete() {
        if (NeedToCheck) {
            DescribeDstPath();
        } else {
            Success();
        }
    }

    void DescribeDstPath() {
        AttachTx.Clear();
        Send(PipeCache, new TEvPipeCache::TEvForward(
            new TEvSchemeShard::TEvDescribeScheme(DstPath), SchemeShardId), 0, ++RetryGeneration);
        Become(&TThis::StateDescribeDstPath);
    }

    STATEFN(StateDescribeDstPath) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateDescribeDstPath"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvSchemeShard::TEvDescribeSchemeResult, Handle);
            hFunc(TEvents::TEvWakeup, Handle);
        default:
            return StateBase(ev);
        }
    }

    void Handle(TEvSchemeShard::TEvDescribeSchemeResult::TPtr& ev) {
        if (ev->Cookie != RetryGeneration) {
            return;
        }

        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});
        const auto& record = ev->Get()->GetRecord();

        switch (record.GetStatus()) {
        case NKikimrScheme::StatusSuccess: {
            if (Kind == TReplication::ETargetKind::Topic) {
                return HandleExistingTopic(record);
            }

            const auto& desc = record.GetPathDescription();
            TString error;
            if (!CheckTableScheme(desc.GetTable(), error)) {
                return Error(NKikimrScheme::StatusSchemeError, error);
            }

            DstPathId = TPathId(record.GetPathOwnerId(), record.GetPathId());
            if (!IsOwnedByThisReplication(desc.GetTable())) {
                return Error(NKikimrScheme::StatusPreconditionFailed, TStringBuilder()
                    << "`" << DstPath << "` is owned by another replication");
            }
            if (NeedsSwitchover(desc.GetTable())) {
                return PrepareSwitchover(record);
            }
            if (NeedsIndexParentCheck(desc.GetTable())) {
                return DescribeIndexParent();
            }
            return DescribeDstBootstrapIndex();
        }
        case NKikimrScheme::StatusPathDoesNotExist:
            if (!InitialScan || (AttachImportedTopic && DstPathId)) {
                return Error(record.GetStatus(), TStringBuilder() << "`" << DstPath << "` does not exist");
            }
            return AllocateTxId();
        case NKikimrScheme::StatusSchemeError:
        case NKikimrScheme::StatusAccessDenied:
        case NKikimrScheme::StatusRedirectDomain:
        case NKikimrScheme::StatusNameConflict:
        case NKikimrScheme::StatusInvalidParameter:
        case NKikimrScheme::StatusPreconditionFailed:
            return Error(record.GetStatus(), record.GetReason());
        default:
            return Retry();
        }
    }

    void DescribeDstBootstrapIndex() {
        if (BootstrapIndexSchemas.empty()) {
            return Success();
        }
        const auto& path = BootstrapIndexSchemas.back().Config->GetDstPath();
        auto describe = MakeHolder<TEvSchemeShard::TEvDescribeScheme>(path);
        describe->Record.MutableOptions()->SetShowPrivateTable(true);
        Send(PipeCache, new TEvPipeCache::TEvForward(describe.Release(), SchemeShardId), 0, ++RetryGeneration);
        Become(&TThis::StateDescribeDstBootstrapIndex);
    }

    STATEFN(StateDescribeDstBootstrapIndex) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvSchemeShard::TEvDescribeSchemeResult, HandleDstBootstrapIndex);
            hFunc(TEvents::TEvWakeup, Handle);
        default:
            return StateBase(ev);
        }
    }

    void HandleDstBootstrapIndex(TEvSchemeShard::TEvDescribeSchemeResult::TPtr& ev) {
        if (ev->Cookie != RetryGeneration) {
            return;
        }
        const auto& record = ev->Get()->GetRecord();
        const auto& expected = BootstrapIndexSchemas.back();
        const auto& path = expected.Config->GetDstPath();
        switch (record.GetStatus()) {
        case NKikimrScheme::StatusSuccess:
            break;
        case NKikimrScheme::StatusPathDoesNotExist:
        case NKikimrScheme::StatusSchemeError:
        case NKikimrScheme::StatusAccessDenied:
        case NKikimrScheme::StatusRedirectDomain:
        case NKikimrScheme::StatusNameConflict:
        case NKikimrScheme::StatusInvalidParameter:
        case NKikimrScheme::StatusPreconditionFailed:
            return Error(record.GetStatus(), TStringBuilder() << "Cannot describe destination backing table "
                << path << ": " << record.GetReason());
        default:
            return Retry();
        }

        const auto& table = record.GetPathDescription().GetTable();
        TString error;
        if (!IsOwnedByThisReplication(table) || !CheckReplicationConfig(table.GetReplicationConfig(), Mode, Consistency, error)) {
            return Error(NKikimrScheme::StatusPreconditionFailed, TStringBuilder()
                << "Cannot attach destination backing table " << path << ": "
                << (error ? error : TString("table is owned by another replication")));
        }
        if (!EqualBackingTableSchema(expected.KeyColumns, expected.Columns, table)) {
            return Error(NKikimrScheme::StatusPreconditionFailed, TStringBuilder()
                << "Source and destination index layouts differ for backing table " << path);
        }
        BootstrapIndexTargets.push_back({expected.Config, TPathId(record.GetPathOwnerId(), record.GetPathId())});
        BootstrapIndexSchemas.pop_back();
        DescribeDstBootstrapIndex();
    }

    static bool EqualBackingTableSchema(const google::protobuf::RepeatedPtrField<TProtoStringType>& keys,
            const google::protobuf::RepeatedPtrField<Ydb::Table::ColumnMeta>& columns,
            const NKikimrSchemeOp::TTableDescription& table)
    {
        if (!std::ranges::equal(keys, table.GetKeyColumnNames()) || columns.size() != table.GetColumns().size()) {
            return false;
        }
        THashMap<TStringBuf, const Ydb::Type*> types;
        for (const auto& column : columns) {
            types.emplace(column.name(), &column.type());
        }
        for (const auto& column : table.GetColumns()) {
            auto it = types.find(column.GetName());
            Ydb::Table::ColumnMeta actual;
            FillColumnDescription(actual, column);
            if (it == types.end() || !google::protobuf::util::MessageDifferencer::Equivalent(*it->second, actual.type())) {
                return false;
            }
        }
        return true;
    }

    void HandleExistingTopic(const NKikimrScheme::TEvDescribeSchemeResult& record) {
        const TPathId pathId(record.GetPathOwnerId(), record.GetPathId());
        // A retry after a conditional ALTER must not claim a replacement at the same path.
        if (DstPathId && DstPathId != pathId) {
            return Error(NKikimrScheme::StatusPreconditionFailed, "Destination topic was replaced during attachment");
        }
        DstPathId = pathId;

        const auto& desc = record.GetPathDescription();
        if (!desc.HasPersQueueGroup()) {
            return Error(NKikimrScheme::StatusSchemeError, Switchover
                ? "Switchover destination is not a standalone topic"
                : "Destination topic was not created by this replication");
        }

        if (!Switchover) {
            const auto& consumer = TopicMirror.Config->GetConsumer();
            const auto& config = desc.GetPersQueueGroup().GetPQTabletConfig();
            if (!consumer.empty() && config.GetReplicationSourceConsumer() == consumer) {
                return Success();
            }
            if (!CanClaimImportedTopic(desc)) {
                return Error(NKikimrScheme::StatusSchemeError, "Destination topic was not created by this replication");
            }
        }

        TString error;
        if (!CheckTopicTopology(desc, error)) {
            return Error(NKikimrScheme::StatusSchemeError, error);
        }
        if (Switchover) {
            return Success();
        }

        // CASCADE can drop the saved destination id. Claim it before reporting success.
        ClaimImportedTopic(record);
    }

    bool CanClaimImportedTopic(const NKikimrSchemeOp::TPathDescription& desc) const {
        if (!AttachImportedTopic || TopicMirror.Config->GetConsumer().empty()) {
            return false;
        }
        if (Owner.empty() || desc.GetSelf().GetOwner() != Owner) {
            return false;
        }

        const auto& config = desc.GetPersQueueGroup().GetPQTabletConfig();
        return config.GetReplicationSourceConsumer().empty() && !config.GetPartitionConfig().HasMirrorFrom();
    }

    bool CheckTopicTopology(const NKikimrSchemeOp::TPathDescription& desc, TString& error) const {
        const auto& topic = desc.GetPersQueueGroup();
        Ydb::Topic::DescribeTopicResult described;
        auto status = Ydb::StatusIds::SUCCESS;
        if (!FillTopicDescription(described, topic, desc.GetSelf(), Nothing(), status, error)) {
            return false;
        }
        const NYdb::NTopic::TTopicDescription destination(std::move(described));
        const auto& source = *SourceTopic;
        const TStringBuf operation = Switchover ? "Topic switchover" : "Topic import";
        if (source.GetPartitioningSettings().GetAutoPartitioningSettings().GetStrategy()
            != destination.GetPartitioningSettings().GetAutoPartitioningSettings().GetStrategy()) {
            error = TStringBuilder() << operation << " requires matching auto-partitioning strategies";
            return false;
        }

        THashMap<ui64, const NYdb::NTopic::TPartitionInfo*> sourceById;
        for (const auto& partition : source.GetPartitions()) {
            if (!sourceById.emplace(partition.GetPartitionId(), &partition).second) {
                error = TStringBuilder() << operation << " partition graph mismatch: duplicate source partition ID";
                return false;
            }
        }

        // Split replay can add children, but cannot change the ranges of existing partitions.
        for (const auto& partition : destination.GetPartitions()) {
            const auto it = sourceById.find(partition.GetPartitionId());
            if (it == sourceById.end()) {
                error = TStringBuilder() << operation << " partition graph mismatch: unexpected destination partition "
                    << partition.GetPartitionId();
                return false;
            }
            const auto& expected = *it->second;
            if (!std::ranges::is_permutation(partition.GetParentPartitionIds(), expected.GetParentPartitionIds())) {
                error = TStringBuilder() << operation << " partition graph mismatch at partition "
                    << partition.GetPartitionId();
                return false;
            }
            if (partition.GetFromBound() != expected.GetFromBound() || partition.GetToBound() != expected.GetToBound()) {
                error = TStringBuilder() << operation << " key range mismatch at partition "
                    << partition.GetPartitionId();
                return false;
            }
            sourceById.erase(it);
        }

        // Split replay can create missing children, but never a missing root.
        for (const auto& [id, partition] : sourceById) {
            if (partition->GetParentPartitionIds().empty()) {
                error = TStringBuilder() << operation << " partition graph mismatch: destination is missing root partition "
                    << id;
                return false;
            }
        }

        return true;
    }

    bool IsOwnedByThisReplication(const NKikimrSchemeOp::TTableDescription& table) const {
        const auto& config = table.GetReplicationConfig();
        if (StrictOwnership && Kind == TReplication::ETargetKind::Table) {
            // Schema sync creates and never adopts: only a table carrying this replication's mark is ours.
            return HasOwnMark(table);
        }
        // Tables without an owner keep the legacy behavior.
        return !config.HasOwnerPathId() || TPathId::FromProto(config.GetOwnerPathId()) == PathId;
    }

    // A destination bootstrapped by SWITCHOVER is an ordinary writable table until the controller
    // demotes it, so the replica configuration checks cannot be applied to it yet. Everything else
    // -- keys, columns, families -- is still verified before anything is altered.
    bool NeedsSwitchover(const NKikimrSchemeOp::TTableDescription& got) const {
        return Switchover
            && got.GetReplicationConfig().GetMode() == NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_NONE;
    }

    // Only a destination an import filled through a placeholder carries a stamp. A SWITCHOVER
    // target is demoted to IMPORTED without one, and a table the controller created was never
    // imported, so neither is checked.
    bool NeedsSnapshotProvenance(const NKikimrSchemeOp::TTableReplicationConfig& config) const {
        return AppData()->FeatureFlags.GetEnableAsyncReplicationSnapshotProvenance()
            && !Switchover
            && StreamName
            && (Kind == TReplication::ETargetKind::Table || Kind == TReplication::ETargetKind::IndexTable)
            && config.GetImportState() == NKikimrSchemeOp::TTableReplicationConfig::IMPORTED;
    }

    // Refuses a snapshot that this replication's feed did not cover. The feed is identified by its
    // name, a GUID this replication minted on that source table, and by its creation version, since
    // a feed recreated after a failed setup keeps the name. The source database is diagnostics
    // only. An unstamped snapshot is refused: a check that passes when it cannot see anything is
    // indistinguishable from no check, and the feature flag is what keeps older sources working.
    bool CheckSnapshotProvenance(const NKikimrSchemeOp::TTableReplicationConfig& config,
            TString& error) const
    {
        if (!NeedsSnapshotProvenance(config)) {
            return true;
        }

        if (!config.GetSnapshotFeedsKnown()) {
            error = TStringBuilder() << "Cannot attach destination table '" << DstPath
                << "': the snapshot that filled it records no async replication provenance, so"
                << " there is no way to tell whether it predates this replication's changefeed."
                << " Export the source with a version that records it, or disable"
                << " EnableAsyncReplicationSnapshotProvenance";
            return false;
        }

        if (!StreamCreated) {
            error = TStringBuilder() << "Cannot attach destination table '" << DstPath
                << "': cannot read the creation version of changefeed '" << StreamPath << "'";
            return false;
        }

        for (const auto& feed : config.GetSnapshotReplicationFeeds()) {
            if (feed.GetName() == StreamName
                && feed.GetCreateStep() == StreamCreated->first
                && feed.GetCreateTxId() == StreamCreated->second)
            {
                return true;
            }
        }

        error = TStringBuilder() << "Cannot attach destination table '" << DstPath
            << "': the snapshot that filled it was not covered by changefeed '" << StreamPath
            << "', so it was taken before that changefeed began capturing changes."
            << " Changes made in between are in neither the snapshot nor the feed. Drop the"
            << " destination table, drop and recreate the replication, then export the source"
            << " only after its changefeeds are ready and import that snapshot";
        return false;
    }

    bool CheckTableScheme(const NKikimrSchemeOp::TTableDescription& got, TString& error) const {
        if (!NeedsSwitchover(got)) {
            if (!got.HasReplicationConfig()) {
                error = TStringBuilder() << "Cannot attach destination table '" << DstPath
                    << "': replication configuration is missing. Recreate the replication and import data"
                    << " into its destination tables before switching to STANDBY";
                return false;
            }

            if (!CheckReplicationConfig(got.GetReplicationConfig(), Mode, Consistency, error)) {
                return false;
            }

            if (!InitialScan && IsStandby() && !IsImported(got)) {
                // Fulltext and vector indexes are replicated as their impl tables, so the index table
                // target refers to an impl table directly (unlike a secondary index one).
                const auto srcParts = SplitPath(SrcPath);
                const auto dstParts = SplitPath(DstPath);
                const bool isIndexImplTable = !srcParts.empty() && !dstParts.empty()
                    && srcParts.back() == dstParts.back();

                if (Kind == TReplication::ETargetKind::IndexTable && isIndexImplTable) {
                    // Its impl table is still importing, i.e. the index was built from the restored data
                    // instead of being imported: its content (segment compaction, clustering) may differ
                    // from the source one, so it cannot be attached to the replication.
                    error = TStringBuilder() << "Cannot attach destination index table '" << DstPath
                        << "': it was built during the import instead of being restored, so its content"
                        << " may differ from the source one. Restore the index together with its data"
                        << " (--include-index-data, --index-population-mode Import) before switching to STANDBY";
                    return false;
                }

                error = "Destination table import is not complete (expected IMPORTED)";
                return false;
            }

            if (!CheckSnapshotProvenance(got.GetReplicationConfig(), error)) {
                return false;
            }
        }

        const NKikimrSchemeOp::TIndexedTableCreationConfig* indexedDesc = nullptr;
        const NKikimrSchemeOp::TTableDescription* tableDesc = nullptr;
        if (TxBody.GetOperationType() == NKikimrSchemeOp::ESchemeOpCreateIndexedTable) {
            indexedDesc = &TxBody.GetCreateIndexedTable();
            tableDesc = &indexedDesc->GetTableDescription();
        } else {
            tableDesc = &TxBody.GetCreateTable();
        }

        Y_ABORT_UNLESS(tableDesc);

        // check key
        if (tableDesc->KeyColumnNamesSize() != got.KeyColumnNamesSize()) {
            error = TStringBuilder() << "Key columns size mismatch"
                << ": expected: " << tableDesc->KeyColumnNamesSize()
                << ", got: " << got.KeyColumnNamesSize();
            return false;
        }

        for (ui32 i = 0; i < tableDesc->KeyColumnNamesSize(); ++i) {
            if (tableDesc->GetKeyColumnNames(i) != got.GetKeyColumnNames(i)) {
                error = TStringBuilder() << "Key column name mismatch"
                    << ": position: " << i
                    << ", expected: " << tableDesc->GetKeyColumnNames(i)
                    << ", got: " << got.GetKeyColumnNames(i);
                return false;
            }
        }

        // check columns
        THashMap<TStringBuf, const NKikimrSchemeOp::TColumnDescription*> columns;
        for (const auto& column : got.GetColumns()) {
            columns.emplace(column.GetName(), &column);
        }

        if (tableDesc->ColumnsSize() != columns.size()) {
            error = TStringBuilder() << "Columns size mismatch"
                << ": expected: " << tableDesc->ColumnsSize()
                << ", got: " << columns.size();
            return false;
        }

        // Compare family names instead of IDs: each cluster assigns its own IDs.
        THashMap<ui32, TStringBuf> gotFamilyNames;
        THashMap<TStringBuf, const NKikimrSchemeOp::TFamilyDescription*> families;
        gotFamilyNames.emplace(0, DefaultFamilyName);
        for (const auto& family : got.GetPartitionConfig().GetColumnFamilies()) {
            const auto name = GetFamilyName(family);
            if (name.empty()) {
                error = TStringBuilder() << "Unnamed non-default destination column family"
                    << ": id: " << family.GetId();
                return false;
            }
            gotFamilyNames[family.GetId()] = name;
            families.emplace(name, &family);
        }

        for (const auto& column : tableDesc->GetColumns()) {
            auto it = columns.find(column.GetName());
            if (it == columns.end()) {
                error = TStringBuilder() << "Cannot find column"
                    << ": name: " << column.GetName();
                return false;
            }

            if (column.GetType() != it->second->GetType()) {
                error = TStringBuilder() << "Column type mismatch"
                    << ": name: " << column.GetName()
                    << ", expected: " << column.GetType()
                    << ", got: " << it->second->GetType();
                return false;
            }

            if (!AreLiteralDefaultsEqual(column, *it->second)) {
                error = TStringBuilder() << "Column literal default mismatch"
                    << ": name: " << column.GetName();
                return false;
            }

            const auto expectedFamily = GetColumnFamilyName(column);
            const auto name = gotFamilyNames.find(it->second->GetFamily());
            const TStringBuf actualFamily = name == gotFamilyNames.end() ? TStringBuf("<unknown>") : name->second;
            if (name == gotFamilyNames.end() || actualFamily != expectedFamily) {
                error = TStringBuilder() << "Column family mismatch"
                    << ": column: " << column.GetName()
                    << ", expected: " << expectedFamily
                    << ", got: " << actualFamily;
                return false;
            }
        }

        for (const auto& expected : tableDesc->GetPartitionConfig().GetColumnFamilies()) {
            const auto name = GetFamilyName(expected);
            auto it = families.find(name);
            if (it == families.end()) {
                error = TStringBuilder() << "Cannot find column family"
                    << ": name: " << name;
                return false;
            }

            if (!CheckColumnFamilySettings(expected, *it->second, error)) {
                return false;
            }

            families.erase(it);
        }

        for (const auto& item : families) {
            if (item.first != DefaultFamilyName) {
                error = TStringBuilder() << "Unexpected column family"
                    << ": name: " << item.first;
                return false;
            }
        }

        // check indexes
        THashMap<TStringBuf, const NKikimrSchemeOp::TIndexDescription*> indexes;
        for (const auto& index : got.GetTableIndexes()) {
            if (RestoreBloomPrefixes && index.GetType() == NKikimrSchemeOp::EIndexTypeLocalBloomFilter) {
                continue;
            }
            indexes.emplace(index.GetName(), &index);
        }

        if (!indexedDesc) {
            if (!indexes.empty()) {
                error = TStringBuilder() << "Indexes size mismatch"
                    << ": expected: " << 0
                    << ", got: " << indexes.size();
                return false;
            }

            return true;
        }

        if (indexedDesc->IndexDescriptionSize() != indexes.size()) {
            error = TStringBuilder() << "Indexes size mismatch"
                << ": expected: " << indexedDesc->IndexDescriptionSize()
                << ", got: " << indexes.size();
            return false;
        }

        for (const auto& index : indexedDesc->GetIndexDescription()) {
            auto it = indexes.find(index.GetName());
            if (it == indexes.end()) {
                error = TStringBuilder() << "Cannot find index"
                    << ": name: " << index.GetName();
                return false;
            }

            if (index.GetType() != it->second->GetType()) {
                error = TStringBuilder() << "Index type mismatch"
                    << ": name: " << index.GetName()
                    << ", expected: " << NKikimrSchemeOp::EIndexType_Name(index.GetType())
                    << ", got: " << NKikimrSchemeOp::EIndexType_Name(it->second->GetType());
                return false;
            }

            if (NTableIndex::IsFulltextOrJsonIndex(index.GetType())
                && !EqualFulltextSettings(index.GetFulltextIndexDescription().GetSettings(),
                    it->second->GetFulltextIndexDescription().GetSettings()))
            {
                error = TStringBuilder() << "Fulltext/JSON settings mismatch: " << index.GetName();
                return false;
            }

            if (index.KeyColumnNamesSize() != it->second->KeyColumnNamesSize()) {
                error = TStringBuilder() << "Index key columns size mismatch"
                    << ": name: " << index.GetName()
                    << ", expected: " << index.KeyColumnNamesSize()
                    << ", got: " << it->second->KeyColumnNamesSize();
                return false;
            }

            for (ui32 i = 0; i < index.KeyColumnNamesSize(); ++i) {
                if (index.GetKeyColumnNames(i) != it->second->GetKeyColumnNames(i)) {
                    error = TStringBuilder() << "Index key column name mismatch"
                        << ": name: " << index.GetName()
                        << ", position: " << i
                        << ", expected: " << index.GetKeyColumnNames(i)
                        << ", got: " << it->second->GetKeyColumnNames(i);
                    return false;
                }
            }

            if (index.DataColumnNamesSize() != it->second->DataColumnNamesSize()) {
                error = TStringBuilder() << "Index data columns size mismatch"
                    << ": name: " << index.GetName()
                    << ", expected: " << index.DataColumnNamesSize()
                    << ", got: " << it->second->DataColumnNamesSize();
                return false;
            }

            for (ui32 i = 0; i < index.DataColumnNamesSize(); ++i) {
                if (index.GetDataColumnNames(i) != it->second->GetDataColumnNames(i)) {
                    error = TStringBuilder() << "Index data column name mismatch"
                        << ": name: " << index.GetName()
                        << ", position: " << i
                        << ", expected: " << index.GetDataColumnNames(i)
                        << ", got: " << it->second->GetDataColumnNames(i);
                    return false;
                }
            }
        }

        return true;
    }

    void SubscribeDstPath() {
        Subscriber = Register(CreateSchemeBoardSubscriber(SelfId(), DstPath));
        Become(&TThis::StateSubscribeDstPath);
    }

    STATEFN(StateSubscribeDstPath) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateSubscribeDstPath"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TSchemeBoardEvents::TEvNotifyDelete, Handle);
            hFunc(TSchemeBoardEvents::TEvNotifyUpdate, Handle);
        default:
            return StateBase(ev);
        }
    }

    void Handle(TSchemeBoardEvents::TEvNotifyDelete::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});

        switch (Kind) {
        case TReplication::ETargetKind::Table:
        case TReplication::ETargetKind::IndexTable:
        case TReplication::ETargetKind::Topic:
            return;
        case TReplication::ETargetKind::Transfer:
            return Error(NKikimrScheme::EStatus::StatusPathDoesNotExist,
                TStringBuilder() << "The target table `" << DstPath << "` does not exist");
        }
    }

    void Handle(TSchemeBoardEvents::TEvNotifyUpdate::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});

        const auto& desc = ev->Get()->DescribeSchemeResult;
        if (desc.GetStatus() != NKikimrScheme::StatusSuccess) {
            return;
        }

        const auto& entryDesc = desc.GetPathDescription().GetSelf();
        if (!entryDesc.HasCreateFinished() || !entryDesc.GetCreateFinished()) {
            return;
        }

        if (Kind == TReplication::ETargetKind::IndexTable && !IsOwnedByThisReplication(desc.GetPathDescription().GetTable())) {
            return Error(NKikimrScheme::StatusPreconditionFailed, "Index table is not owned by this replication");
        }
        if (SourceBackingTable) {
            const auto& source = NYdb::TProtoAccessor::GetProto(*SourceBackingTable);
            if (!EqualBackingTableSchema(source.primary_key(), source.columns(), desc.GetPathDescription().GetTable())) {
                return Error(NKikimrScheme::StatusPreconditionFailed, TStringBuilder()
                    << "Source and destination index layouts differ for backing table " << DstPath);
            }
        }
        DstPathId = ev->Get()->PathId;
        if (Kind == TReplication::ETargetKind::IndexTable && NeedsIndexParentCheck(desc.GetPathDescription().GetTable())) {
            return DescribeIndexParent();
        }
        return Success();
    }

    // An unmarked impl table (built by an index build) is ours only when its table is.
    bool NeedsIndexParentCheck(const NKikimrSchemeOp::TTableDescription& table) const {
        return StrictOwnership && Kind == TReplication::ETargetKind::IndexTable
            && !table.GetReplicationConfig().HasOwnerPathId();
    }

    void DescribeIndexParent() {
        if (!PipeCache) {
            PipeCache = MakePipePerNodeCacheID(false);
        }
        const auto table = TString(ExtractParent(TString(ExtractParent(DstPath))));
        Send(PipeCache, new TEvPipeCache::TEvForward(new TEvSchemeShard::TEvDescribeScheme(table), SchemeShardId));
        Become(&TThis::StateDescribeIndexParent);
    }

    STATEFN(StateDescribeIndexParent) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateDescribeIndexParent"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvSchemeShard::TEvDescribeSchemeResult, HandleIndexParent);
            hFunc(TEvents::TEvWakeup, Handle);
        default:
            return StateBase(ev);
        }
    }

    void HandleIndexParent(TEvSchemeShard::TEvDescribeSchemeResult::TPtr& ev) {
        const auto& record = ev->Get()->GetRecord();
        switch (record.GetStatus()) {
        case NKikimrScheme::StatusSuccess:
            if (record.GetPathDescription().HasTable() && HasOwnMark(record.GetPathDescription().GetTable())) {
                return Success();
            }
            [[fallthrough]];
        case NKikimrScheme::StatusPathDoesNotExist:
        case NKikimrScheme::StatusSchemeError:
        case NKikimrScheme::StatusAccessDenied:
        case NKikimrScheme::StatusRedirectDomain:
        case NKikimrScheme::StatusNameConflict:
        case NKikimrScheme::StatusInvalidParameter:
        case NKikimrScheme::StatusPreconditionFailed:
            return Error(NKikimrScheme::StatusPreconditionFailed, "Index table is not owned by this replication");
        default:
            return Retry();
        }
    }

    void Handle(TEvPipeCache::TEvDeliveryProblem::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});

        if (SchemeShardId != ev->Get()->TabletId) {
            return;
        }

        Retry();
    }

    void Handle(TEvents::TEvUndelivered::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});
        Retry();
    }

    void ReportStatus(const TString& issue) {
        if (LastStatus != issue) {
            LastStatus = issue;
            Send(Parent, new TEvPrivate::TEvSourceStatus(ReplicationId, TargetId, issue));
        }
    }

    void Success() {
        Y_ABORT_UNLESS(DstPathId);
        YDB_LOG_INFO("Success",
            {"dstPathId", DstPathId});

        auto result = MakeHolder<TEvPrivate::TEvCreateDstResult>(ReplicationId, TargetId, DstPathId, CreatePlaceholder);
        result->NotReplicatedIndexes = std::move(NotReplicatedIndexes);
        Sort(result->NotReplicatedIndexes);
        result->BootstrapIndexTargets = std::move(BootstrapIndexTargets);
        Send(Parent, result.Release());
        PassAway();
    }

    void Error(NKikimrScheme::EStatus status, const TString& error) {
        YDB_LOG_ERROR("Error",
            {"status", status},
            {"reason", error});

        if (StrictOwnership && Kind == TReplication::ETargetKind::Table && !PendingError) {
            // A create committed before a controller restart may have left our destination at the path.
            PendingError = TRefusal{.PathVersion = 0, .Status = status, .Reason = error};
            return ProbeOwnDst();
        }

        Send(Parent, new TEvPrivate::TEvCreateDstResult(ReplicationId, TargetId, status, error));
        PassAway();
    }

    void ProbeOwnDst() {
        if (!PipeCache) {
            PipeCache = MakePipePerNodeCacheID(false);
        }
        Send(PipeCache, new TEvPipeCache::TEvForward(new TEvSchemeShard::TEvDescribeScheme(DstPath), SchemeShardId));
        Become(&TThis::StateProbeOwnDst);
    }

    STATEFN(StateProbeOwnDst) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateProbeOwnDst"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvSchemeShard::TEvDescribeSchemeResult, HandleProbe);
            hFunc(TEvents::TEvWakeup, Handle);
        default:
            return StateBase(ev);
        }
    }

    void HandleProbe(TEvSchemeShard::TEvDescribeSchemeResult::TPtr& ev) {
        const auto& record = ev->Get()->GetRecord();
        TPathId own;
        switch (record.GetStatus()) {
        case NKikimrScheme::StatusSuccess:
            if (record.GetPathDescription().HasTable() && HasOwnMark(record.GetPathDescription().GetTable())) {
                own = TPathId(record.GetPathOwnerId(), record.GetPathId());
            }
            break;
        case NKikimrScheme::StatusPathDoesNotExist:
        case NKikimrScheme::StatusSchemeError:
        case NKikimrScheme::StatusAccessDenied:
        case NKikimrScheme::StatusRedirectDomain:
        case NKikimrScheme::StatusNameConflict:
        case NKikimrScheme::StatusInvalidParameter:
        case NKikimrScheme::StatusPreconditionFailed:
            break;
        default:
            return Retry();
        }

        YDB_LOG_INFO("Destination probed after error",
            {"ownDstPathId", own});
        Send(Parent, new TEvPrivate::TEvCreateDstResult(ReplicationId, TargetId,
            PendingError->Status, PendingError->Reason, own));
        PassAway();
    }

    bool HasOwnMark(const NKikimrSchemeOp::TTableDescription& table) const {
        const auto& config = table.GetReplicationConfig();
        return config.HasOwnerPathId() && TPathId::FromProto(config.GetOwnerPathId()) == PathId;
    }

    void Retry() {
        YDB_LOG_DEBUG("Retry");
        Schedule(TDuration::Seconds(10), new TEvents::TEvWakeup(RetryGeneration));
    }

    void Handle(TEvents::TEvWakeup::TPtr& ev) {
        if (ev->Get()->Tag != RetryGeneration) {
            return;
        }

        const auto state = CurrentStateFunc();
        if (state == &TThis::StateDescribeSrcPath || state == &TThis::StateDescribeUndiscoveredIndex) {
            DescribeSrcPath();
        } else if (state == &TThis::StateDescribeStream) {
            DescribeStream();
        } else if (state == &TThis::StateDescribeDstPath) {
            DescribeDstPath();
        } else if (state == &TThis::StateDescribeDstBootstrapIndex) {
            DescribeDstBootstrapIndex();
        } else if (state == &TThis::StateProbeOwnDst) {
            ProbeOwnDst();
        } else if (state == &TThis::StateDescribeIndexParent) {
            DescribeIndexParent();
        } else if (state == &TThis::StateExecuteSchemeTx) {
            if (AttachTx.HasOperationType()) {
                // The attach may have committed before the pipe broke. Describe the current
                // destination because a replay would still carry the previous path version.
                return DescribeDstPath();
            }
            AllocateTxId();
        }
    }

    void Handle(TEvPrivate::TEvUpdateYdbProxy::TPtr& ev) {
        if (YdbProxy == ev->Get()->YdbProxy) {
            return;
        }

        YdbProxy = ev->Get()->YdbProxy;
        MissingIndexBackingTable.clear();
        // The old proxy discards its outstanding requests on shutdown.
        // Ignore late replies/retries and validate using the new credentials.
        if (CurrentStateFunc() == &TThis::StateDescribeSrcPath || CurrentStateFunc() == &TThis::StateDescribeUndiscoveredIndex) {
            ++RetryGeneration;
            DescribeSrcPath();
        } else if (CurrentStateFunc() == &TThis::StateDescribeStream) {
            ++RetryGeneration;
            DescribeStream();
        }
        // Other states either have not used the source yet or are already
        // reconciling local DDL. Keep their requests and retries intact.
    }

    void PassAway() override {
        if (const auto& actorId = std::exchange(TopicPreparer, {})) {
            Send(actorId, new TEvents::TEvPoison());
        }
        if (const auto& actorId = std::exchange(Subscriber, {})) {
            Send(actorId, new TEvents::TEvPoison());
        }
        TActorBootstrapped<TDstCreator>::PassAway();
    }

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::REPLICATION_CONTROLLER_DST_CREATOR;
    }

    explicit TDstCreator(TDstCreatorSettings&& settings)
        : TDstCreator(std::move(settings), TTopicMirrorSettings())
    {
    }

    explicit TDstCreator(const TDstTopicCreatorSettings& settings, TTopicMirrorSettings&& topicMirror)
        : TDstCreator(TDstCreatorSettings{
                .Parent = settings.Parent,
                .SchemeShardId = settings.SchemeShardId,
                .Proxy = settings.Proxy,
                .Database = settings.Database,
                .PathId = settings.PathId,
                .ReplicationId = settings.ReplicationId,
                .TargetId = settings.TargetId,
                .Kind = TReplication::ETargetKind::Topic,
                .SrcPath = settings.SrcPath,
                .DstPath = settings.DstPath,
                .InitialScan = settings.Bootstrap != ETopicBootstrap::Switchover,
                .Switchover = settings.Bootstrap == ETopicBootstrap::Switchover,
            }, std::move(topicMirror))
    {
        AttachImportedTopic = settings.Bootstrap == ETopicBootstrap::Import;
    }

    TDstCreator(TDstCreatorSettings&& settings, TTopicMirrorSettings&& topicMirror)
        : Parent(settings.Parent)
        , SchemeShardId(settings.SchemeShardId)
        , YdbProxy(settings.Proxy)
        , PathId(settings.PathId)
        , ReplicationId(settings.ReplicationId)
        , TargetId(settings.TargetId)
        , Kind(settings.Kind)
        , SrcPath(settings.SrcPath)
        , StreamName(settings.StreamName)
        , StreamPath(settings.StreamPath)
        , DstPath(settings.DstPath)
        , Mode(settings.Mode)
        , Consistency(settings.Consistency)
        , InitialScan(settings.InitialScan)
        , DiscoveredIndexes(std::move(settings.DiscoveredIndexes))
        , FulltextOrJsonIndex(settings.FulltextOrJsonIndex)
        , Switchover(settings.Switchover)
        // A switchover destination already exists and holds its data: there is no placeholder to
        // create for it, paused or not.
        , CreatePlaceholder(Kind != TReplication::ETargetKind::Topic
            && !InitialScan && !Switchover && settings.DesiredState == TReplication::EState::Paused)
        , DesiredState(settings.DesiredState)
        , TopicMirror(std::move(topicMirror))
        , LogPrefix(CreateActorLogPrefix("DstCreator", ReplicationId, TargetId))
        , Database(settings.Database)
        , StrictOwnership(settings.StrictOwnership)
        , ProbeOnly(settings.ProbeOnly)
        , IndexTargets(settings.IndexTargets)
    {
    }

    void Bootstrap() {
        YDB_LOG_CREATE_CONTEXT(LogPrefix);
        if (!Database) {
            return Error(NKikimrScheme::StatusSchemeError, "Database name must not be empty");
        }
        if (ProbeOnly) {
            // Only whether a create committed before a restart left our destination; the source is not needed.
            return Error(NKikimrScheme::StatusNotAvailable, "Destination create stopped by DONE");
        }

        AssignOwner = StrictOwnership || AppData()->FeatureFlags.GetEnableAsyncReplicationTableOwnership();
        // An index implementation table inherits the base table's settings at the time its index is created.
        RestoreBloomPrefixes = Kind == TReplication::ETargetKind::Table
            && !AppData()->FeatureFlags.GetEnableLocalIndexAsSchemeObject();
        if (AppData()->FeatureFlags.GetEnableAsyncReplicationSnapshotProvenance()
            && !InitialScan && !Switchover && StreamName && StreamPath
            && (Kind == TReplication::ETargetKind::Table || Kind == TReplication::ETargetKind::IndexTable))
        {
            return DescribeStream();
        }
        Start();
    }

    void DescribeStream() {
        Send(YdbProxy, new TEvYdbProxy::TEvDescribePathRequest(StreamPath, {}), 0, RetryGeneration);
        Become(&TThis::StateDescribeStream);
    }

    STATEFN(StateDescribeStream) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateDescribeStream"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvYdbProxy::TEvDescribePathResponse, Handle);
            hFunc(TEvents::TEvWakeup, Handle);
        default:
            return StateBase(ev);
        }
    }

    void Handle(TEvYdbProxy::TEvDescribePathResponse::TPtr& ev) {
        if (ev->Cookie != RetryGeneration) {
            return;
        }

        const auto& result = ev->Get()->Result;
        if (result.IsSuccess()) {
            const auto& createdAt = result.GetEntry().CreatedAt;
            StreamCreated.emplace(createdAt.PlanStep, createdAt.TxId);
        } else if (IsRetryableError(result)) {
            return Schedule(TDuration::Seconds(1), new TEvents::TEvWakeup(RetryGeneration));
        } else {
            // Left unset: the check refuses rather than guesses.
            YDB_LOG_WARN("Cannot describe changefeed",
                {"path", StreamPath},
                {"issues", result.GetIssues().ToOneLineString()});
        }
        if (SourceTableForReconciliation) {
            if (!result.IsSuccess() || !StreamCreated->first) {
                return Error(NKikimrScheme::StatusPreconditionFailed, TStringBuilder()
                    << "Cannot read the creation version of source changefeed " << StreamPath);
            }
            return DescribeUndiscoveredIndex();
        }
        Start();
    }

    void Start() {
        switch (Kind) {
        case TReplication::ETargetKind::Table:
        case TReplication::ETargetKind::Topic:
            return Resolve(PathId);
        case TReplication::ETargetKind::IndexTable:
            if (!InitialScan && !CreatePlaceholder) {
                return Resolve(PathId);
            }
            if (FulltextOrJsonIndex) {
                return DescribeSrcPath();
            }
            [[fallthrough]];
        case TReplication::ETargetKind::Transfer:
            // indexed table will be created along with its indexes
            // transfer works with an existing table
            return SubscribeDstPath();
        }
    }

    STATEFN(StateBase) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateBase"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvPipeCache::TEvDeliveryProblem, Handle);
            hFunc(TEvents::TEvUndelivered, Handle);
            hFunc(TEvPrivate::TEvUpdateYdbProxy, Handle);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

private:
    const TActorId Parent;
    const ui64 SchemeShardId;
    TActorId YdbProxy;
    const TPathId PathId;
    const ui64 ReplicationId;
    const ui64 TargetId;
    const TReplication::ETargetKind Kind;
    const TString SrcPath;
    const TString StreamName;
    const TString StreamPath;
    // Creation version of this replication's own changefeed, read from the source.
    std::optional<std::pair<ui64, ui64>> StreamCreated;
    const TString DstPath;
    const EReplicationMode Mode;
    const EConsistencyLevel Consistency;
    const bool InitialScan;
    const std::optional<THashSet<TString>> DiscoveredIndexes;
    const bool FulltextOrJsonIndex;
    std::optional<NYdb::NTable::TTableDescription> SourceBackingTable;
    std::optional<NYdb::NTable::TTableDescription> SourceTableForReconciliation;
    TVector<TUndiscoveredIndex> UndiscoveredIndexes;
    TString MissingIndexBackingTable;
    TVector<TBootstrapIndexSchema> BootstrapIndexSchemas;
    TVector<TEvPrivate::TEvCreateDstResult::TBootstrapIndexTarget> BootstrapIndexTargets;
    const bool Switchover;
    const bool CreatePlaceholder;
    const TReplication::EState DesiredState;
    bool AttachImportedTopic = false;
    const TTopicMirrorSettings TopicMirror;
    std::optional<NYdb::NTopic::TTopicDescription> SourceTopic;
    const NActors::NStructuredLog::TStructuredMessage LogPrefix;

    const TString Database;
    TString Owner;
    TVector<TString> NotReplicatedIndexes;
    TTableProfiles TableProfiles;
    NKikimrSchemeOp::TModifyScheme TxBody;
    NKikimrSchemeOp::TModifyScheme AttachTx;
    struct TRefusal {
        ui64 PathVersion;
        NKikimrScheme::EStatus Status;
        TString Reason;
    };
    std::optional<TRefusal> AttachRefusal;
    std::optional<TRefusal> PendingError;
    bool NeedToCheck = false;
    bool AssignOwner = false;
    const bool StrictOwnership;
    const bool ProbeOnly;
    const std::optional<THashSet<TString>> IndexTargets;
    bool RestoreBloomPrefixes = false;
    ui64 RetryGeneration = 0;
    TPathId DstPathId;
    TActorId Subscriber;
    TActorId TopicPreparer;
    TString LastStatus;

}; // TDstCreator

static NKikimrSchemeOp::TTableReplicationConfig::EConsistencyLevel ConvertConsistencyLevel(EConsistencyLevel value) {
    switch (value) {
    case EConsistencyLevel::Row:
        return NKikimrSchemeOp::TTableReplicationConfig::CONSISTENCY_LEVEL_ROW;
    case EConsistencyLevel::Global:
        return NKikimrSchemeOp::TTableReplicationConfig::CONSISTENCY_LEVEL_GLOBAL;
    }
}

static NKikimrSchemeOp::TTableReplicationConfig::EReplicationMode ConvertMode(EReplicationMode value) {
    switch (value) {
    case EReplicationMode::ReadOnly:
        return NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_READ_ONLY;
    }
}

void FillReplicationConfig(
        NKikimrSchemeOp::TTableReplicationConfig& out,
        EReplicationMode mode,
        EConsistencyLevel consistency)
{
    out.SetMode(ConvertMode(mode));
    out.SetConsistencyLevel(ConvertConsistencyLevel(consistency));
}

bool CheckReplicationConfig(
        const NKikimrSchemeOp::TTableReplicationConfig& in,
        EReplicationMode mode,
        EConsistencyLevel consistency,
        TString& error)
{
    if (in.GetMode() != ConvertMode(mode)) {
        error = TStringBuilder() << "Replication mode mismatch"
            << ": expected: " << ConvertMode(mode)
            << ", got: " << static_cast<int>(in.GetMode());
        return false;
    }

    if (in.GetConsistencyLevel() != ConvertConsistencyLevel(consistency)) {
        error = TStringBuilder() << "Replication consistency level mismatch"
            << ": expected: " << ConvertConsistencyLevel(consistency)
            << ", got: " << static_cast<int>(in.GetConsistencyLevel());
        return false;
    }

    return true;
}

static EConsistencyLevel ConvertConsistencyLevel(const NKikimrReplication::TConsistencySettings& settings) {
    switch (settings.GetLevelCase()) {
    case NKikimrReplication::TConsistencySettings::kRow:
        return EConsistencyLevel::Row;
    case NKikimrReplication::TConsistencySettings::kGlobal:
        return EConsistencyLevel::Global;
    default:
        Y_ABORT("Unexpected consistency level");
    }
}

static ETopicBootstrap GetTopicBootstrap(const NKikimrReplication::TReplicationConfig& config) {
    switch (config.GetBootstrap()) {
    case NKikimrReplication::TReplicationConfig::BOOTSTRAP_MODE_IMPORT:
        return ETopicBootstrap::Import;
    case NKikimrReplication::TReplicationConfig::BOOTSTRAP_MODE_SWITCHOVER:
        return ETopicBootstrap::Switchover;
    default:
        return ETopicBootstrap::Create;
    }
}

IActor* CreateDstCreator(TReplication* replication, ui64 targetId, const TActorContext& ctx, bool probeOnly) {
    const auto* target = replication->FindTarget(targetId);
    Y_ABORT_UNLESS(target);

    if (target->GetKind() == TReplication::ETargetKind::Topic) {
        TTopicMirrorSettings topicMirror(replication->GetConfig().GetSrcConnectionParams(),
            target->GetSrcPath(), target->GetStreamConsumerName());
        return CreateDstTopicCreator({
            .Parent = ctx.SelfID,
            .SchemeShardId = replication->GetSchemeShardId(),
            .Proxy = replication->GetYdbProxy(),
            .Database = replication->GetDatabase(),
            .PathId = replication->GetPathId(),
            .ReplicationId = replication->GetId(),
            .TargetId = target->GetId(),
            .SrcPath = target->GetSrcPath(),
            .DstPath = target->GetDstPath(),
            .Bootstrap = GetTopicBootstrap(replication->GetConfig()),
        }, std::move(topicMirror));
    }

    // Schema sync joins a table with the index targets of the round's describe; a later describe may see more.
    std::optional<THashSet<TString>> indexTargets;
    if (IsSchemaSync(replication->GetConfig()) && target->GetKind() == TReplication::ETargetKind::Table) {
        indexTargets.emplace();
        const TString prefix = CanonizePath(target->GetSrcPath()) + "/";
        for (const auto* other : replication->GetIndexTargets(target->GetSrcPath())) {
            const auto path = CanonizePath(other->GetSrcPath());
            if (other->GetDstState() != TReplication::EDstState::Removing && path.StartsWith(prefix)) {
                indexTargets->emplace(path.substr(prefix.size()));
            }
        }
    }

    std::optional<THashSet<TString>> discoveredIndexes;
    if (target->GetKind() == TReplication::ETargetKind::Table && replication->GetConfig().GetInitialScan()) {
        discoveredIndexes.emplace();
        const auto dstPath = CanonizePath(target->GetDstPath());
        for (const auto* peer : replication->GetIndexTargets(target->GetSrcPath())) {
            const TString dstIndex(ExtractParent(peer->GetDstPath()));
            if (CanonizePath(TString(ExtractParent(dstIndex))) == dstPath) {
                const auto indexPath = SplitPath(peer->GetSrcIndexPath());
                discoveredIndexes->insert(indexPath.back());
            }
        }
    }
    return CreateDstCreator({
        .Parent = ctx.SelfID,
        .SchemeShardId = replication->GetSchemeShardId(),
        .Proxy = replication->GetYdbProxy(),
        .Database = replication->GetDatabase(),
        .PathId = replication->GetPathId(),
        .ReplicationId = replication->GetId(),
        .TargetId = target->GetId(),
        .Kind = target->GetKind(),
        .SrcPath = target->GetSrcPath(),
        .DstPath = target->GetDstPath(),
        .Mode = EReplicationMode::ReadOnly,
        .Consistency = ConvertConsistencyLevel(replication->GetConfig().GetConsistencySettings()),
        .InitialScan = replication->GetConfig().GetInitialScan(),
        .DesiredState = replication->GetDesiredState(),
        .Switchover = IsSwitchover(replication->GetConfig()),
        .StreamName = target->GetStreamName(),
        .StreamPath = target->GetStreamName() ? target->GetStreamPath() : TString(),
        .StrictOwnership = IsSchemaSync(replication->GetConfig()),
        .ProbeOnly = probeOnly,
        .IndexTargets = std::move(indexTargets),
        .DiscoveredIndexes = std::move(discoveredIndexes),
        .FulltextOrJsonIndex = target->GetConfig()->IsFulltextOrJsonIndex(),
    });
}

IActor* CreateDstCreator(TDstCreatorSettings s) {
    return new TDstCreator(std::move(s));
}

IActor* CreateDstTopicCreator(TDstTopicCreatorSettings s, TTopicMirrorSettings&& topicMirror) {
    return new TDstCreator(s, std::move(topicMirror));
}

}
