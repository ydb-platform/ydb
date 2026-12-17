#include "schemeshard_impl.h"
#include "index/index_build_info.h"
#include "schemeshard_generated_column_utils.h"
#include "schemeshard__local_index_migration.h"
#include "schemeshard_svp_migration.h"
#include "schemeshard_operation_registry.h"

#include "olap/bg_tasks/adapter/adapter.h"
#include "olap/bg_tasks/events/global.h"
#include "olap/operations/local_index_helpers.h"
#include "schemeshard.h"
#include "schemeshard__root_shred_manager.h"
#include "schemeshard__tenant_shred_manager.h"
#include "schemeshard_svp_migration.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/logoblob.h>
#include <ydb/core/base/metadata.h>
#include <ydb/core/base/path.h>
#include <ydb/core/base/tx_processing.h>
#include <ydb/core/engine/minikql/flat_local_tx_factory.h>
#include <ydb/core/engine/mkql_proto.h>
#include <ydb/core/keyvalue/keyvalue_events.h>
#include <ydb/core/protos/auth.pb.h>
#include <ydb/core/protos/config.pb.h>
#include <ydb/core/protos/feature_flags.pb.h>
#include <ydb/core/protos/fs_settings.pb.h>
#include <ydb/core/protos/s3_settings.pb.h>
#include <ydb/core/protos/schemeshard_config.pb.h>
#include <ydb/core/protos/schemeshard_database_settings.pb.h>  // for NKikimrDatabaseSettings::TDatabaseSettings
#include <ydb/core/protos/table_stats.pb.h>  // for TStoragePoolsStats
#include <ydb/core/scheme/scheme_types_proto.h>
#include <ydb/core/statistics/events.h>
#include <ydb/core/statistics/service/service.h>
#include <ydb/core/sys_view/common/path.h>
#include <ydb/core/sys_view/common/resolver.h>
#include <ydb/core/sys_view/partition_stats/collector/collector.h>
#include <ydb/core/tablet/tablet_counters_aggregator.h>
#include <ydb/core/tablet/tablet_counters_protobuf.h>
#include <ydb/core/tablet_flat/base/bloom_filter_defaults.h>
#include <ydb/core/tablet_flat/tablet_flat_executed.h>
#include <ydb/core/test_tablet/events.h>
#include <ydb/core/tx/columnshard/bg_tasks/events/events.h>
#include <ydb/core/tx/scheme_board/events_schemeshard.h>
#include <ydb/core/tx/schemeshard/schemeshard_path.h>
#include <ydb/core/tx/schemeshard/schemeshard_sysviews_update.h>

#include <ydb/library/login/account_lockout/account_lockout.h>
#include <ydb/library/login/password_checker/password_checker.h>

#include <yql/essentials/minikql/mkql_type_ops.h>
#include <yql/essentials/providers/common/proto/gateways_config.pb.h>

#include <google/protobuf/descriptor.h>
#include <google/protobuf/message.h>

#include <util/random/random.h>
#include <util/system/byteorder.h>
#include <util/system/unaligned_mem.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::FLAT_TX_SCHEMESHARD

namespace NKikimr {
namespace NSchemeShard {

const ui64 NEW_TABLE_ALTER_VERSION = 1;

namespace {

bool ResolvePoolNames(
    const ui32 channelCount,
    const std::function<TStringBuf(ui32)> &channel2poolKind,
    const TStoragePools &storagePools,
    TChannelsBindings &channelsBinding)
{
    TChannelsBindings result;

    for (ui32 channelId = 0; channelId < channelCount; ++channelId) {
        const auto poolKind = channel2poolKind(channelId);

        auto poolIt = std::find_if(
            storagePools.begin(),
            storagePools.end(),
            [=] (const TStoragePools::value_type& pool) {
                return poolKind == pool.GetKind();
            }
        );

        if (poolIt == storagePools.end()) {
            //unable to construct channel binding with the storage pool
            return false;
        }

        result.emplace_back();
        result.back().SetStoragePoolName(poolIt->GetName());
        result.back().SetStoragePoolKind(poolIt->GetKind());
    }

    channelsBinding.swap(result);
    return true;
}

struct TDirectoryEntry {
    NKikimrSchemeOp::EPathType Type;
    TString Owner;
    TMaybe<NKikimrSysView::ESysViewType> SysViewType;
};


}   // anonymous namespace

const TSchemeLimits TSchemeShard::DefaultLimits = {};

void TSchemeShard::SubscribeToTempTableOwners() {
    auto ctx = ActorContext();
    auto& TempDirsByOwner = TempDirsState.TempDirsByOwner;
    for (const auto& [ownerActorId, tempTables] : TempDirsByOwner) {
        ctx.Send(new IEventHandle(ownerActorId, SelfId(),
                                new TEvSchemeShard::TEvOwnerActorAck(),
                                IEventHandle::FlagTrackDelivery | IEventHandle::FlagSubscribeOnSession));
    }
}

void TSchemeShard::CollectSysViewUpdates(const TActorContext& ctx) {
    TVector<std::pair<TTxId, TModifySysViewRequestInfo>> sysViewUpdates;

    const TPath rootPath = TPath::Root(this);
    const TPath sysViewDirPath = rootPath.Child(TString(NSysView::SysPathName));
    bool needToMakeSysViewDir = false;
    TMap<TString, TDirectoryEntry> sysViewDirContents;

    // make system view dir or collect its contents
    const bool isSysViewDirNameVacant = !sysViewDirPath.Check().IsResolved().NotDeleted().NotUnderDeleting();
    const bool sysViewDirExists = bool(sysViewDirPath.Check().IsResolved().NotDeleted().NotUnderDeleting().IsDirectory());
    if (isSysViewDirNameVacant) { // if it's a first start of SchemeShard
        needToMakeSysViewDir = true;
        TModifySysViewRequestInfo makeSysViewDirRequest;
        makeSysViewDirRequest.OperationType = NKikimrSchemeOp::ESchemeOpMkDir;
        makeSysViewDirRequest.WorkingDir = rootPath.PathString();
        makeSysViewDirRequest.TargetName = sysViewDirPath.LeafName();

        sysViewUpdates.emplace_back(GetCachedTxId(ctx), std::move(makeSysViewDirRequest));
    } else if (sysViewDirExists) { // only if '.sys' entry exists and it's a directory
        for (const auto& [name, pathId] : sysViewDirPath->GetChildren()) {
            const TPath dirEntryPath = TPath::Init(pathId, this);
            const auto checks = dirEntryPath.Check();
            if (checks.IsResolved().NotDeleted().NotUnderDeleting()) {
                TDirectoryEntry dirEntry;
                dirEntry.Type = dirEntryPath->PathType;
                dirEntry.Owner = dirEntryPath->Owner;
                if (checks.IsSysView()) {
                    dirEntry.SysViewType = SysViews.at(pathId)->Type;
                }

                sysViewDirContents.emplace(name, std::move(dirEntry));
            }
        }
    }

    const auto sysViewDirType = IsDomainSchemeShard
        ? NSysView::ISystemViewResolver::ESource::Domain
        : NSysView::ISystemViewResolver::ESource::SubDomain;
    const auto& sysViewsRegistry = NSysView::GetSystemViewResolver().GetSystemViewsTypes(sysViewDirType);

    // create absent system views only if there's no '.sys' entry or '.sys' is a directory
    if (needToMakeSysViewDir || sysViewDirExists) {
        for (const auto& [name, type] : sysViewsRegistry) {
            if (!sysViewDirContents.contains(name)) {
                TModifySysViewRequestInfo createSysViewRequest;
                createSysViewRequest.OperationType = NKikimrSchemeOp::ESchemeOpCreateSysView;
                createSysViewRequest.WorkingDir = sysViewDirPath.PathString();
                createSysViewRequest.TargetName = name;
                createSysViewRequest.SysViewType = type;

                sysViewUpdates.emplace_back(GetCachedTxId(ctx), std::move(createSysViewRequest));
            }
        }
    }

    THashSet<NKikimrSysView::ESysViewType> availableSysViewTypes;
    for (const auto& type : std::views::values(sysViewsRegistry)) {
        availableSysViewTypes.insert(type);
    }

    // drop obsolete system views
    for (const auto& [name, dirEntry] : sysViewDirContents) {
        if (dirEntry.Type == NKikimrSchemeOp::EPathTypeSysView) {
            if (!dirEntry.SysViewType || !availableSysViewTypes.contains(*dirEntry.SysViewType) ||
                (dirEntry.Owner == BUILTIN_ACL_METADATA && !sysViewsRegistry.contains(name))) {
                TModifySysViewRequestInfo dropSysViewRequest;
                dropSysViewRequest.OperationType = NKikimrSchemeOp::ESchemeOpDropSysView;
                dropSysViewRequest.WorkingDir = sysViewDirPath.PathString();
                dropSysViewRequest.TargetName = name;

                sysViewUpdates.emplace_back(GetCachedTxId(ctx), std::move(dropSysViewRequest));
            }
        }
    }

    if (!sysViewUpdates.empty()) {
        Register(CreateSysViewsRosterUpdate(static_cast<TTabletId>(TabletID()), SelfId(), std::move(sysViewUpdates)).Release());
    }
}

void TSchemeShard::CollectLocalIndexMigrations(const TActorContext& ctx) {
    if (!AppData()->FeatureFlags.GetEnableLocalIndexAsSchemeObject()) {
        return;
    }

    TVector<TLocalIndexMigrationItem> items;

    for (const auto& tablePathId : ColumnTables.GetAllPathIds()) {
        const auto tableInfo = ColumnTables.GetVerifiedPtr(tablePathId);
        if (!tableInfo->IsStandalone()) {
            continue;
        }

        const auto& schema = tableInfo->Description.GetSchema();
        if (schema.IndexesSize() == 0) {
            continue;
        }

        const TPathElement::TPtr tablePath = PathsById.at(tablePathId);
        const auto columnIdToName = NOlap::BuildColumnIdToNameMap(schema);
        const TString workingDir = TPath::Init(tablePathId, this).PathString();

        YDB_LOG_INFO_CTX(ctx, "LocalIndexMigrator: processing table",
            {"table", workingDir},
            {"indexCount", schema.IndexesSize()},
        );

        for (const auto& indexProto : schema.GetIndexes()) {
            const TString& indexName = indexProto.GetName();

            // Skip indexes that already exist as live scheme-object children.
            if (const TPathId* childId = tablePath->FindChild(indexName)) {
                const auto& child = PathsById.at(*childId);
                if (child->IsTableIndex() && !child->Dropped()) {
                    YDB_LOG_INFO_CTX(ctx, "LocalIndexMigrator: skipping index (already exists as scheme object)",
                        {"index", indexName},
                    );
                    continue;
                }
            }


            NKikimrSchemeOp::TIndexCreationConfig indexConfig;
            if (!NOlap::ConvertOlapIndexToCreationConfig(indexProto, columnIdToName, indexConfig)) {
                YDB_LOG_ERROR_CTX(ctx, "LocalIndexMigrator skip index: failed to build creation config",
                    {"table", workingDir},
                    {"index", indexName},
                );
                continue;
            }

            YDB_LOG_INFO_CTX(ctx, "LocalIndexMigrator: adding index",
                {"table", workingDir},
                {"index", indexName},
            );
            items.emplace_back(TLocalIndexMigrationItem{
                .WorkingDir = workingDir,
                .IndexConfig = std::move(indexConfig),
            });
        }
    }

    // Row tables: legacy prefix bloom filters live as nameless ByKeyFilterPrefixes in the
    // partition config. Synthesize a named TTableIndex scheme object per prefix.
    for (const auto& [tablePathId, tableInfo] : Tables) {
        const auto& partitionConfig = tableInfo->PartitionConfig();
        if (partitionConfig.ByKeyFilterPrefixesSize() == 0) {
            continue;
        }

        const TPathElement::TPtr tablePath = PathsById.at(tablePathId);
        if (tablePath->Dropped() || !tablePath->IsTable()) {
            continue;
        }
        const TPath path = TPath::Init(tablePathId, this);
        if (!path.IsCommonSensePath()) {
            // Skip index impl tables and other non-user tables.
            continue;
        }

        // Ordered primary-key column names.
        TVector<TString> pkColumns;
        pkColumns.reserve(tableInfo->KeyColumnIds.size());
        for (ui32 colId : tableInfo->KeyColumnIds) {
            auto colIt = tableInfo->Columns.find(colId);
            if (colIt == tableInfo->Columns.end()) {
                break;
            }
            pkColumns.push_back(colIt->second.Name);
        }

        const TString workingDir = path.PathString();

        for (const auto& prefix : partitionConfig.GetByKeyFilterPrefixes()) {
            const ui32 prefixLen = prefix.GetPrefixLength();
            if (prefixLen == 0 || prefixLen > pkColumns.size()) {
                continue;
            }

            // Idempotency: skip if a local bloom index over this prefix already exists.
            bool alreadyExists = false;
            for (const auto& [childName, childPathId] : tablePath->GetChildren()) {
                const auto& child = PathsById.at(childPathId);
                if (child->Dropped() || !child->IsTableIndex()) {
                    continue;
                }
                auto indexIt = Indexes.find(childPathId);
                if (indexIt == Indexes.end()
                    || indexIt->second->Type != NKikimrSchemeOp::EIndexTypeLocalBloomFilter) {
                    continue;
                }
                const auto& indexKeys = indexIt->second->IndexKeys;
                if (indexKeys.size() == prefixLen
                    && std::equal(indexKeys.begin(), indexKeys.end(), pkColumns.begin())) {
                    alreadyExists = true;
                    break;
                }
            }
            if (alreadyExists) {
                continue;
            }

            NKikimrSchemeOp::TIndexCreationConfig indexConfig;
            for (ui32 i = 0; i < prefixLen; ++i) {
                indexConfig.AddKeyColumnNames(pkColumns[i]);
            }
            // Legacy prefixes have no name. Use a deterministic convention
            // "idx_bloom_<prefixLen>" to keep the name stable.
            const TString name = TStringBuilder() << "idx_bloom_" << prefixLen;
            if (tablePath->FindChild(name)) {
                YDB_LOG_NOTICE_CTX(ctx, "CollectLocalIndexMigrations: skipping row bloom prefix (name already taken)",
                    {"table", workingDir},
                    {"name", name},
                    {"prefixLength", prefixLen},
                );
                continue;
            }
            indexConfig.SetName(name);
            indexConfig.SetType(NKikimrSchemeOp::EIndexTypeLocalBloomFilter);
            indexConfig.SetState(NKikimrSchemeOp::EIndexStateReady);
            indexConfig.MutableBloomFilterDescription()->SetFalsePositiveProbability(
                prefix.HasFalsePositiveProbability()
                    ? prefix.GetFalsePositiveProbability()
                    : NTable::DefaultBloomFilterFpp);

            YDB_LOG_INFO_CTX(ctx, "CollectLocalIndexMigrations: adding row bloom index",
                {"table", workingDir},
                {"name", name},
            );
            items.emplace_back(TLocalIndexMigrationItem{
                .WorkingDir = workingDir,
                .IndexConfig = std::move(indexConfig),
                .IsColumnTable = false,
            });
        }
    }

    if (items.empty()) {
        YDB_LOG_NOTICE_CTX(ctx, "LocalIndexMigrator: no indexes to migrate");
        return;
    }

    YDB_LOG_NOTICE_CTX(ctx, "LocalIndexMigrator: starting migrator",
        {"indexCount", items.size()},
    );

    LocalIndexMigratorId = ctx.RegisterWithSameMailbox(CreateLocalIndexMigrator(static_cast<TTabletId>(TabletID()), SelfId(), this, std::move(items)).Release());
}

void TSchemeShard::ActivateAfterInitialization(const TActorContext& ctx, TActivationOpts&& opts) {
    TPathId subDomainPathId = GetCurrentSubDomainPathId();
    TSubDomainInfo::TPtr domainPtr = ResolveDomainInfo(subDomainPathId);
    LoginProvider.Audience = TPath::Init(subDomainPathId, this).PathString();
    domainPtr->UpdateSecurityState(LoginProvider.GetSecurityState());

    TTabletId sysViewProcessorId = domainPtr->GetTenantSysViewProcessorID();
    Send(SysPartitionStatsCollector, NActors::NewEvent<NSysView::TEvSysView::TEvInitPartitionStatsCollector>(
        GetDomainKey(subDomainPathId), sysViewProcessorId ? sysViewProcessorId.GetValue() : 0));

    Execute(CreateTxInitPopulator(std::move(opts.DelayPublications)), ctx);

    DatabaseSpaceSubscriptionsActive = true;
    UpdateDatabaseSpaceSubscriptions();

    if (opts.TablesToClean) {
        Execute(CreateTxCleanTables(std::move(opts.TablesToClean)), ctx);
    }

    if (opts.BlockStoreVolumesToClean) {
        Execute(CreateTxCleanBlockStoreVolumes(std::move(opts.BlockStoreVolumesToClean)), ctx);
    }

    if (opts.RestoreTablesToUnmark) {
        Execute(CreateTxUnmarkRestoreTables(std::move(opts.RestoreTablesToUnmark)), ctx);
    }

    if (IsDomainSchemeShard) {
        InitializeTabletMigrations();
    }

    ResumeExports(opts.ExportIds, ctx);
    ResumeImports(opts.ImportsIds, ctx);
    ResumeCdcStreamScans(opts.CdcStreamScans, ctx);
    ResumeIncrementalBackups(opts.IncrementalBackupIds, ctx);
    ResumeFullBackups(opts.FullBackupIds, ctx);
    ResumeStreamingQueriesOperations(opts.StreamingQueriesOperations);

    ParentDomainLink.SendSync(ctx);

    ScheduleConditionalEraseRun(ctx);
    ScheduleServerlessStorageBilling(ctx);

    Y_ABORT_UNLESS(CleanDroppedPathsDisabled);
    CleanDroppedPathsDisabled = false;
    ScheduleCleanDroppedPaths();
    ScheduleCleanDroppedSubDomains();

    StartStopCompactionQueues();
    BackgroundCleaningQueue->Start();

    StartStopShred();

    ctx.Send(TxAllocatorClient, NActors::NewEvent<TEvTxAllocatorClient::TEvAllocate>(InitiateCachedTxIdsCount));

    // Start local index migration if feature flag is enabled
    // This ensures migration starts even if we don't receive a new TEvAllocateResult
    YDB_LOG_INFO_CTX(ctx, "ActivateAfterInitialization: checking local index migration",
        {"featureFlag", AppData()->FeatureFlags.GetEnableLocalIndexAsSchemeObject()},
        {"localIndexMigrationStarted", LocalIndexMigrationStarted},
    );
    if (AppData()->FeatureFlags.GetEnableLocalIndexAsSchemeObject() && !LocalIndexMigrationStarted) {
        LocalIndexMigrationStarted = true;
        CollectLocalIndexMigrations(ctx);
    }

    StartIndexShadowDataRepair(ctx, std::move(opts.TablesWithShadowData));

    InitializeStatistics(ctx);

    SubscribeToTempTableOwners();

    InitializeTablePartitionsFormatSweep();

    Become(&TThis::StateWork);
}

void TSchemeShard::InitializeTabletMigrations() {
    std::queue<TMigrationInfo> migrations;

    for (auto& [pathId, subdomain] : SubDomains) {
        auto path = TPath::Init(pathId, this);
        if (path->IsRoot()) { // do not migrate main domain
            continue;
        }
        if (subdomain->GetTenantSchemeShardID() == InvalidTabletId) { // no tenant schemeshard
            continue;
        }

        bool createSVP = false;
        bool createSA = false;
        bool createBCT = false;
        bool createWCC = false;

        if (subdomain->GetTenantSysViewProcessorID() == InvalidTabletId) {
            createSVP = true;
        }

        if (EnableStatistics &&
            !IsServerlessDomainGlobal(pathId, subdomain) &&
            subdomain->GetTenantStatisticsAggregatorID() == InvalidTabletId)
        {
            createSA = true;
        }

        // NOTE: BackupController tablet is not created eagerly anymore.
        // It is a placeholder with no real functionality, and its eager creation
        // blocks tenant databases in PENDING state during initial configuration.

        // Serverless databases share the resource database's dinodes, so the
        // compile controller belongs to that database, not to them.
        if (EnableWasmCompileController &&
            !IsServerlessDomainGlobal(pathId, subdomain) &&
            subdomain->GetTenantWasmCompileControllerID() == InvalidTabletId)
        {
            createWCC = true;
        }

        if (!createSVP && !createSA && !createBCT && !createWCC) {
            continue;
        }

        auto workingDir = path.Parent().PathString();
        auto dbName = path.LeafName();
        TMigrationInfo migration{workingDir, dbName, createSVP, createSA, createBCT, createWCC};
        migrations.push(std::move(migration));

        YDB_LOG_INFO("TabletMigrator - creating tablets",
            {"workingDir", workingDir},
            {"dbName", dbName},
            {"createSVP", createSVP},
            {"createSA", createSA},
            {"createBCT", createBCT},
            {"createWCC", createWCC},
            {"schemeshard", TabletID()},
        );
    }

    if (migrations.empty()) {
        return;
    }

    TabletMigrator = Register(CreateTabletMigrator(TabletID(), SelfId(), std::move(migrations)).Release());
}

ui64 TSchemeShard::Generation() const {
    return Executor()->Generation();
}

struct TAttachOrder {
    TVirtualTimestamp DropAt;
    TVirtualTimestamp CreateAt;
    TPathId PathId;

    explicit TAttachOrder(TPathElement::TPtr path)
        : DropAt(path->GetDropTS())
        , CreateAt(path->GetCreateTS())
        , PathId(path->PathId)
    {}

    bool Less (const TAttachOrder& other, EAttachChildResult& decision) const {
        if (DropAt && other.DropAt) {
            // both dropped

            if (DropAt < other.DropAt) {
                decision = EAttachChildResult::AttachedAsNewerDeleted;
                return true;
            } else {
                decision = EAttachChildResult::RejectAsOlderDeleted;
                return false;
            }
        } else if (DropAt || other.DropAt){
            // some one is dropped
            if (DropAt) {
                decision = EAttachChildResult::AttachedAsActual;
                return true;
            } else {
                decision = EAttachChildResult::RejectAsDeleted;
                return false;
            }
        }  else {
            // no one is dropped

            if (CreateAt && other.CreateAt) {
                // both created
                if (CreateAt < other.CreateAt) {
                    decision = EAttachChildResult::AttachedAsNewerActual;
                    return true;
                } else {
                    decision = EAttachChildResult::RejectAsOlderActual;
                    return false;
                }
            } else if (CreateAt || other.CreateAt) {
                // some one is created
                if (CreateAt.Empty()) {
                    decision = EAttachChildResult::AttachedAsCreatedActual;
                    return true;
                } else {
                    decision = EAttachChildResult::RejectAsInactive;
                    return false;
                }
            } else {
                // no one is created
                if (PathId > other.PathId) {
                    decision = EAttachChildResult::AttachedAsOlderUnCreated;
                    return true;
                } else {
                    decision = EAttachChildResult::RejectAsNewerUnCreated;
                    return false;
                }
            }
        }

        Y_UNREACHABLE();
    }

    TString ToString() const {
        return TStringBuilder()
                << "DropAt: " << DropAt.ToString()
                << " CreateAt: " << CreateAt.ToString()
                << " PathId: " << PathId;

    }
};

THolder<TEvDataShard::TEvProposeTransaction> TSchemeShard::MakeDataShardProposal(
        const TPathId& pathId, const TOperationId& opId,
        const TString& body, const TActorContext& ctx) const
{
    return MakeHolder<TEvDataShard::TEvProposeTransaction>(
        NKikimrTxDataShard::TX_KIND_SCHEME, TabletID(), ctx.SelfID,
        ui64(opId.GetTxId()), body, SelectProcessingParams(pathId)
    );
}

THolder<TEvColumnShard::TEvProposeTransaction> TSchemeShard::MakeColumnShardProposal(
        const TPathId& pathId, const TOperationId& opId,
        const TMessageSeqNo& seqNo, const TString& body, const TActorContext& ctx,
        NKikimrTxColumnShard::ETransactionKind kind) const
{
    return MakeHolder<TEvColumnShard::TEvProposeTransaction>(
        kind, TabletID(), ctx.SelfID,
        ui64(opId.GetTxId()), body, seqNo,  SelectProcessingParams(pathId),
        0, 0
    );
}

THolder<::NActors::IEventBase> TSchemeShard::MakeShardProposal(
        const TPath& path, const TOperationId& opId,
        const TMessageSeqNo& seqNo, const TString& body, const TActorContext& ctx) const
{
    if (path->IsTable()) {
        return MakeDataShardProposal(path->PathId, opId, body, ctx);
    } else if (path->IsColumnTable()) {
        return MakeColumnShardProposal(path->PathId, opId, seqNo, body, ctx);
    } else {
        Y_ABORT();
    }
}

TTxId TSchemeShard::GetCachedTxId(const TActorContext &ctx) {
    TTxId txId = InvalidTxId;
    if (CachedTxIds) {
        txId = CachedTxIds.front();
        CachedTxIds.pop_front();
    }

    if (CachedTxIds.size() == InitiateCachedTxIdsCount / 3) {
        ctx.Send(TxAllocatorClient, NActors::NewEvent<TEvTxAllocatorClient::TEvAllocate>(InitiateCachedTxIdsCount));
    }

    return txId;
}

void TSchemeShard::ReturnTxIdToCache(const TTxId txId) {
    CachedTxIds.push_back(txId);
}

EAttachChildResult TSchemeShard::AttachChild(TPathElement::TPtr child) {
    Y_ABORT_UNLESS(PathsById.contains(child->ParentPathId));
    TPathElement::TPtr parent = PathsById.at(child->ParentPathId);

    if (!parent->GetChildren().contains(child->Name)) {
        parent->AddChild(child->Name, child->PathId, true);

        YDB_LOG_DEBUG("AttachChild: child attached as only one child to the parent",
            {"parentId", parent->PathId},
            {"parentName", parent->Name},
            {"childId", child->PathId},
            {"childName", child->Name},
            {"schemeshard", TabletID()},
        );

        return EAttachChildResult::AttachedAsOnlyOne;
    }

    Y_VERIFY_S(parent->GetChildren().contains(child->Name),
               "child id:" << child->PathId << " child name: " << child->Name <<
               " parent id: " << parent->PathId << " parent name: " << parent->Name);
    Y_VERIFY_S(PathsById.contains(parent->GetChildren().at(child->Name)),
               "child id:" << child->PathId << " child name: " << child->Name <<
               " parent id: " << parent->PathId << " parent name: " << parent->Name);

    TPathElement::TPtr prevChild = PathsById.at(parent->GetChildren().at(child->Name));

    auto decision = EAttachChildResult::Undefined;

    TAttachOrder prevChildOrder = TAttachOrder(prevChild);
    TAttachOrder childOrder = TAttachOrder(child);

    if (prevChildOrder.Less(childOrder, decision)) {
        parent->AddChild(child->Name, child->PathId, true);
    }

    YDB_LOG_DEBUG("AttachChild",
        {"decision", decision},
        {"parentName", parent->Name},
        {"parentId", parent->PathId},
        {"childName", child->Name},
        {"prevChildId", prevChild->PathId},
        {"childId", child->PathId},
        {"prevOrder", prevChildOrder.ToString()},
        {"childOrder", childOrder.ToString()},
        {"schemeshard", TabletID()},
    );

    return decision;
}

bool TSchemeShard::PathIsActive(TPathId pathId) const {
    Y_ABORT_UNLESS(PathsById.contains(pathId));
    TPathElement::TPtr path = PathsById.at(pathId);

    if (path->PathId == path->ParentPathId) {
        return true;
    }

    Y_ABORT_UNLESS(PathsById.contains(path->ParentPathId));
    TPathElement::TPtr parent = PathsById.at(path->ParentPathId);

    if (parent->IsExternalSubDomainRoot() && parent->PathState == NKikimrSchemeOp::EPathState::EPathStateUpgrade) {
        // Children list is empty during TPublishGlobal stage as part of upgrade subdomain
        return true;
    }

    if (path->Dropped()) {
        return true;
    }

    Y_VERIFY_S(parent->GetChildren().contains(path->Name),
               " pathId: " << pathId
               << " path name: " << path->Name
               << " parentId: " << parent->PathId
               << " parent Name: " << parent->Name);
    return parent->GetChildren().at(path->Name) == pathId;
}

TMessageSeqNo TSchemeShard::StartRound(TTxState &state) {
    if (!state.SchemeOpSeqNo) {
        state.SchemeOpSeqNo = NextRound();
    }
    return state.SchemeOpSeqNo;
}

TMessageSeqNo TSchemeShard::NextRound() {
    TMessageSeqNo s(Generation(), SchemeOpRound);
    ++SchemeOpRound;
    return s;
}

void TSchemeShard::Clear() {
    HasOrphanPlaceholders = false;

    // disarm ref handles: the whole state resets, PathsById clears first
    for (auto& [opId, txState] : TxInFlight) {
        txState.DisarmPathRefs();
    }
    // ParentRefHeld bits die with their path elements below; nothing to disarm.
    for (auto& [pathId, ref] : OwnDbRefs) {
        ref.DetachWithoutRelease();
    }
    OwnDbRefs.clear();
    for (auto& [txId, pub] : Publications) {
        for (auto& [key, ref] : pub.Paths) {
            ref.DetachWithoutRelease();
        }
    }
    for (auto& [txId, operation] : Operations) {
        for (auto& [key, ref] : operation->Publications) {
            ref.DetachWithoutRelease();
        }
    }

    PathsById.clear();

    for (auto* selfRefMap : DbRefMaps) {
        selfRefMap->clear();
    }

    TTLEnabledTables.clear();
    TablesWithSnapshots.clear();
    SnapshotTables.clear();
    SnapshotsStepIds.clear();
    LockedPaths.clear();

    ColumnTables = { };
    BackgroundSessionsManager = std::make_shared<NKikimr::NOlap::NBackground::TSessionsManager>(
        std::make_shared<NSchemeShard::NBackground::TAdapter>(SelfId(), NKikimr::NOlap::TTabletId(TabletID()), *this));

    RevertedMigrations.clear();

    Operations.clear();
    Publications.clear();
    TxInFlight.clear();

    ShardInfos.clear();
    AdoptedShards.clear();
    TabletIdToShardIdx.clear();

    PartitionMetricsMap.clear();

    if (BackgroundCompactionQueue) {
        BackgroundCompactionQueue->Clear();
        UpdateBackgroundCompactionQueueMetrics();
    }

    if (BorrowedCompactionQueue) {
        BorrowedCompactionQueue->Clear();
        UpdateBorrowedCompactionQueueMetrics();
    }

    if (ForcedCompactionQueue) {
        ForcedCompactionQueue->Clear();
    }

    if (RootShredManager) {
        RootShredManager->Clear();
    }
    if (TenantShredManager) {
        TenantShredManager->Clear();
    }

    ClearTempDirsState();

    ShardsWithBorrowed.clear();
    ShardsWithLoaned.clear();

    for(ui32 idx = 0; idx < TabletCounters->Simple().Size(); ++idx) {
        TabletCounters->Simple()[idx].Set(0);
    }
    TabletCounters->Percentile()[COUNTER_NUM_SHARDS_BY_TTL_LAG].Clear();
    TabletCounters->Percentile()[COUNTER_SHARDS_WITH_SEARCH_HEIGHT].Clear();
    TabletCounters->Percentile()[COUNTER_SHARDS_WITH_FULL_COMPACTION].Clear();
    TabletCounters->Percentile()[COUNTER_SHARDS_WITH_ROW_DELETES].Clear();
}

void TSchemeShard::AcquireOwnDbRef(const TPathId& pathId, TRefLabel reason) {
    const bool inserted = OwnDbRefs.emplace(pathId, TPathDbRef(this, pathId, reason)).second;
    Y_VERIFY_S(inserted, "Duplicate self db ref, pathId: " << pathId << ", reason: " << reason.c_str());
}

void TSchemeShard::ReleaseOwnDbRef(const TPathId& pathId) {
    OwnDbRefs.erase(pathId);
}

void TSchemeShard::IncrementPathDbRefCount(const TPathId& pathId, const TStringBuf& debug) {
    if (IsBeingDestroyed) {
        return;
    }
    auto it = PathsById.find(pathId);
    Y_VERIFY_DEBUG_S(it != PathsById.end(), "pathId: " << pathId << " debug: " << debug);
    if (it != PathsById.end()) {
        YDB_LOG_DEBUG("IncrementPathDbRefCount",
            {"pathId", pathId},
            {"reason", debug},
            {"prevRefCount", it->second->DbRefCount},
        );
        size_t newRefCount = ++it->second->DbRefCount;
        Y_DEBUG_ABORT_UNLESS(newRefCount > 0);
    }
}

void TSchemeShard::DecrementPathDbRefCount(const TPathId& pathId, const TStringBuf& debug) {
    if (IsBeingDestroyed) {
        return;
    }
    auto it = PathsById.find(pathId);
    Y_VERIFY_DEBUG_S(it != PathsById.end(), "pathId " << pathId << " " << debug);
    if (it != PathsById.end()) {
        YDB_LOG_DEBUG("DecrementPathDbRefCount",
            {"pathId", pathId},
            {"prevRefCount", it->second->DbRefCount},
            {"reason", debug},
        );
        Y_DEBUG_ABORT_UNLESS(it->second->DbRefCount > 0);
        if (it->second->DbRefCount > 0) {
            size_t newRefCount = --it->second->DbRefCount;
            if (newRefCount == 0 && it->second->Dropped()) {
                CleanDroppedPathsCandidates.insert(pathId);
                ScheduleCleanDroppedPaths();
            } else if (newRefCount == 1 && it->second->AllChildrenCount == 0 && it->second->Dropped()) {
                auto itSubDomain = SubDomains.find(pathId);
                if (itSubDomain != SubDomains.end() && itSubDomain->second->GetInternalShards().empty()) {
                    // We have an empty dropped subdomain, schedule its deletion
                    CleanDroppedSubDomainsCandidates.insert(pathId);
                    ScheduleCleanDroppedSubDomains();
                }
            }
        }
    }
}

void TSchemeShard::DebugCheckDbRefIntegrity() const {
    auto pathExists = [this](const TPathId& id) { return PathsById.contains(id); };
    for (const auto* selfRefMap : DbRefMaps) {
        selfRefMap->DebugCheckConsistency(pathExists);
    }

    // Reconcile each path's DbRefCount against its actual references (self-ref maps,
    // parent/self refs, tx states, publications, shards). A mismatch means a bad rollback.
    THashMap<TPathId, ui64> counted;
    auto bumpId = [&](const TPathId& id) {
        ++counted[id];
    };
    auto bump = [&](const TPathDbRef& ref) {
        if (ref) {
            bumpId(ref.GetPathId());
        }
    };
    for (const auto* selfRefMap : DbRefMaps) {
        selfRefMap->DebugForEachRef(bumpId);
    }
    for (const auto& [id, path] : PathsById) {
        if (path->ParentRefHeld) {
            bumpId(path->ParentPathId);
        }
    }
    for (const auto& [id, ref] : OwnDbRefs) {
        bump(ref);
    }
    for (const auto& [opId, txState] : TxInFlight) {
        bump(txState.TargetPathRef);
        bump(txState.SourcePathRef);
    }
    for (const auto& [txId, pub] : Publications) {
        for (const auto& [key, ref] : pub.Paths) {
            bump(ref);
        }
    }
    for (const auto& [txId, operation] : Operations) {
        for (const auto& [key, ref] : operation->Publications) {
            bump(ref);
        }
    }
    for (const auto& [shardIdx, shardInfo] : ShardInfos) {
        ++counted[shardInfo.PathId];
    }
    for (const auto& [id, path] : PathsById) {
        Y_VERIFY_DEBUG_S(path->DbRefCount == counted.Value(id, 0),
            "DbRefCount mismatch for pathId " << id << ": stored " << path->DbRefCount
                << " vs counted " << counted.Value(id, 0));
    }
}

bool TSchemeShard::ApplyStorageConfig(
        const TStoragePools &storagePools,
        const NKikimrSchemeOp::TStorageConfig &storageConfig,
        TChannelsBindings &channelsBinding,
        THashMap<TString, TVector<ui32>> &reverseBinding,
        TStorageRoom &room, TString &errorMsg)
{
    if (channelsBinding && !reverseBinding) {
        // Build a hash map from storage pool name to an existing channel number
        for (ui32 channel = 1; channel < channelsBinding.size(); ++channel) {
            reverseBinding[channelsBinding[channel].GetStoragePoolName()].emplace_back(channel);
        }
    }

    auto resolve = [] (const TStoragePools& pools,
            const NKikimrSchemeOp::TStorageSettings& settings)
            -> TStoragePools::const_iterator
    {
        const TString& kind = settings.GetPreferredPoolKind();
        auto it = std::find_if(pools.cbegin(), pools.cend(),
                               [&kind] (const TStoragePools::value_type& pool)
        { return kind == pool.GetKind(); });
        if (it != pools.cend()) {
            return it;
        }

        if (settings.GetAllowOtherKinds()) {
            return pools.cbegin();
        }

        return pools.cend();
    };

    auto allocateChannel = [&] (const TStoragePool& pool, const ui32 reuseIndex = 0) -> ui32 {
        auto it = reverseBinding.find(pool.GetName());
        if (it != reverseBinding.end()) {
            // Try to reuse an existing channel if possible
            if (reuseIndex < it->second.size()) {
                // If we have a channel with the required index, use it
                return it->second[reuseIndex];
            }
        }

        // Otherwise, allocate a new channel
        ui32 channel = channelsBinding.size();
        channelsBinding.emplace_back();
        channelsBinding.back().SetStoragePoolName(pool.GetName());
        channelsBinding.back().SetStoragePoolKind(pool.GetKind());
        reverseBinding[pool.GetName()].emplace_back(channel);
        return channel;
    };

#define LOCAL_CHECK(expr, explanation)           \
    if (Y_UNLIKELY(!(expr))) {               \
    errorMsg = explanation;              \
    return false;                        \
}

    if (channelsBinding.size() < 1) {
        LOCAL_CHECK(storageConfig.HasSysLog(), "no syslog storage setting");
        auto sysLogPool = resolve(storagePools, storageConfig.GetSysLog());
        LOCAL_CHECK(sysLogPool != storagePools.end(), "unable determine pool for syslog storage");

        channelsBinding.emplace_back();
        channelsBinding.back().SetStoragePoolName(sysLogPool->GetName());
        channelsBinding.back().SetStoragePoolKind(sysLogPool->GetKind());
    }

    if (channelsBinding.size() < 2) {
        LOCAL_CHECK(storageConfig.HasLog(), "no log storage setting");
        auto logPool = resolve(storagePools, storageConfig.GetLog());
        LOCAL_CHECK(logPool != storagePools.end(), "unable determine pool for log storage");

        ui32 channel = allocateChannel(*logPool);
        Y_ABORT_UNLESS(channel == 1, "Expected to allocate log channel, not %" PRIu32, channel);
    }

    if (room.GetId() == 0) {
        // SysLog and Log always occupy the first 2 channels in the primary room
        room.AssignChannel(NKikimrStorageSettings::TChannelPurpose::SysLog, 0);
        room.AssignChannel(NKikimrStorageSettings::TChannelPurpose::Log, 1);
    }

    if (storageConfig.HasData()) {
        auto dataPool = resolve(storagePools, storageConfig.GetData());
        LOCAL_CHECK(dataPool != storagePools.end(), "definition of data storage present but unable determine pool for it");

        ui32 channel = allocateChannel(*dataPool);
        room.AssignChannel(NKikimrStorageSettings::TChannelPurpose::Data, channel);
    }

    if (storageConfig.HasExternal()) {
        auto externalPool = resolve(storagePools, storageConfig.GetExternal());
        LOCAL_CHECK(externalPool != storagePools.end(), "definition of externalPool storage present but unable determine pool for it");

        ui32 externalChannelsCount = storageConfig.HasExternalChannelsCount() ? storageConfig.GetExternalChannelsCount() : 1;
        externalChannelsCount = Max<ui32>(externalChannelsCount, 1);
        LOCAL_CHECK(externalChannelsCount < Max<ui8>(), "more than 255 external channels requested");
        for (ui32 i = 0; i < externalChannelsCount; ++i) {
            // In case if we have only 1 external channel, we will have old behavior
            ui32 channel = allocateChannel(*externalPool, i);
            room.AssignChannel(NKikimrStorageSettings::TChannelPurpose::External, channel);
        }
    }

#undef LOCAL_CHECK

    return true;
}

void TSchemeShard::ClearDescribePathCaches(const TPathElement::TPtr node, bool force) {
    Y_ABORT_UNLESS(node);

    if ((node->Dropped() || !node->IsCreateFinished()) && !force) {
        return;
    }

    node->PreSerializedChildrenListing.clear();

    if (node->PathType == NKikimrSchemeOp::EPathType::EPathTypePersQueueGroup) {
        Y_ABORT_UNLESS(Topics.contains(node->PathId));
        TTopicInfo::TPtr pqGroup = Topics.at(node->PathId);
        pqGroup->PreSerializedPathDescription.clear();
        pqGroup->PreSerializedPartitionsDescription.clear();
    } else if (node->PathType == NKikimrSchemeOp::EPathType::EPathTypeTable) {
        Y_ABORT_UNLESS(Tables.contains(node->PathId));
        TTableInfo::TPtr tabletInfo = Tables.at(node->PathId);
        tabletInfo->PreserializedTablePartitionsChunks.clear();
        tabletInfo->PreserializedTablePartitionsNoKeysChunks.clear();
        tabletInfo->PreserializedTableSplitBoundariesChunks.clear();
        tabletInfo->PreserializedTablePartitionStatsElems.clear();
    }
}

bool TSchemeShard::IsStorageConfigLogic(const TTableInfo::TCPtr tableInfo) const {
    const NKikimrSchemeOp::TPartitionConfig& partitionConfig = tableInfo->PartitionConfig();
    const NKikimrSchemeOp::TFamilyDescription* pFamily = nullptr;
    for (const auto& family : partitionConfig.GetColumnFamilies()) {
        if (family.GetId() == 0) {
            pFamily = &family;
        }
    }
    return pFamily && pFamily->HasStorageConfig();
}

bool TSchemeShard::GetBindingsRooms(
        const TPathId domainId,
        const NKikimrSchemeOp::TPartitionConfig& partitionConfig,
        TVector<TStorageRoom> &rooms,
        THashMap<ui32, ui32> &familyRooms,
        TChannelsBindings &channelsBinding,
        TString &errorMsg)
{
    Y_ABORT_UNLESS(rooms.size() >= 1);
    Y_ABORT_UNLESS(rooms[0].GetId() == 0);

    // Find the primary column family
    const NKikimrSchemeOp::TFamilyDescription* pFamily = nullptr;
    for (const auto& family : partitionConfig.GetColumnFamilies()) {
        if (family.GetId() == 0) {
            pFamily = &family;
        }
    }
    Y_ABORT_UNLESS(pFamily && pFamily->HasStorageConfig());

    TSubDomainInfo::TPtr domainInfo = SubDomains.at(domainId);
    auto& storagePools = domainInfo->EffectiveStoragePools();

    if (!storagePools) {
        channelsBinding.clear();
        errorMsg = "database doesn't have storage pools at all";
        return false; //it is a new interface, no indulgences
    }

    THashMap<TString, TVector<ui32>> reverseBinding;

    if (!ApplyStorageConfig(
            storagePools,
            pFamily->GetStorageConfig(),
            channelsBinding,
            reverseBinding,
            rooms[0],
            errorMsg))
    {
        return false;
    }

    // N.B. channel 0 is used for syslog and cannot be used for anything else
    // Here we use channel 0 as a marker for unassigned (default) channel
    ui32 primaryData = rooms[0].GetChannel(NKikimrStorageSettings::TChannelPurpose::Data, 0);
    TSet<ui32> primaryExternals = rooms[0].GetExternalChannels(0);

    struct ChannelsKey {
        TSet<ui32> External;
        ui32 Data;

        bool operator==(const ChannelsKey& other) const {
            return External == other.External && Data == other.Data;
        }
    };
    auto keyHasher = [](const ChannelsKey& k) -> size_t {
        return k.Data + std::accumulate(k.External.begin(), k.External.end(), 0);
    };

    THashMap<ChannelsKey, ui32, decltype(keyHasher)> roomByChannels;

    auto bindRoom = [&](ui32 familyId, const NKikimrSchemeOp::TStorageConfig& storage) {
        TStorageRoom newRoom(rooms.size());
        if (!ApplyStorageConfig(
                storagePools,
                storage,
                channelsBinding,
                reverseBinding,
                newRoom,
                errorMsg))
        {
            return false;
        }

        ui32 dataChannel = newRoom.GetChannel(NKikimrStorageSettings::TChannelPurpose::Data, primaryData);
        TSet<ui32> externalChannels = newRoom.GetExternalChannels(0);
        if (dataChannel == primaryData && externalChannels == primaryExternals) {
            return true; // will use the default room
        }

        ChannelsKey cookie = { externalChannels, dataChannel };

        auto it = roomByChannels.find(cookie);
        if (it != roomByChannels.end()) {
            familyRooms[familyId] = it->second;
            return true;
        }

        auto& room = rooms.emplace_back(rooms.size());
        if (dataChannel != 0) {
            room.AssignChannel(NKikimrStorageSettings::TChannelPurpose::Data, dataChannel);
        }
        for (ui32 externalChannel : externalChannels) {
            if (externalChannel != 0) {
                room.AssignChannel(NKikimrStorageSettings::TChannelPurpose::External, externalChannel);
            }
        }
        roomByChannels[cookie] = room.GetId();
        familyRooms[familyId] = room.GetId();
        return true;
    };

    for (const auto& family : partitionConfig.GetColumnFamilies()) {
        if (family.GetId() != 0 && family.HasStorageConfig() &&
            !bindRoom(family.GetId(), family.GetStorageConfig())) {
            return false;
        }
    }
    for (const auto& tier : partitionConfig.GetTiers()) {
        const auto& family = tier.GetFamily();
        if (family.HasStorageConfig() && !bindRoom(family.GetId(), family.GetStorageConfig())) {
            return false;
        }
    }
    // Channel 255 is reserved by the local DB cookie allocator.
    if (channelsBinding.size() > TLogoBlobID::MaxChannel) {
        errorMsg = TStringBuilder() << "Table storage requires " << channelsBinding.size()
            << " channels, maximum is " << TLogoBlobID::MaxChannel;
        return false;
    }

    return true;
}

bool TSchemeShard::GetBindingsRoomsChanges(
        const TPathId domainId,
        const TVector<TTableShardInfo*>& partitions,
        const NKikimrSchemeOp::TPartitionConfig& partitionConfig,
        TBindingsRoomsChanges& changes,
        TString& errStr)
{
    for (const auto* shard : partitions) {
        const auto& shardInfo = ShardInfos.at(shard->ShardIdx);
        if (!shardInfo.BindedChannels) {
            // Shard has no existing channel bindings, better leave untouched!
            continue;
        }

        auto shardPoolsMapping = GetPoolsMapping(shardInfo.BindedChannels);

        auto& change = changes[shardPoolsMapping];
        if (change.ChannelsBindings) {
            // This change info is already initialized
            continue;
        }

        change.ChannelsBindings = shardInfo.BindedChannels;

        TVector<TStorageRoom> storageRooms;
        THashMap<ui32, ui32> familyRooms;
        storageRooms.emplace_back(0);
        if (!GetBindingsRooms(domainId, partitionConfig, storageRooms, familyRooms, change.ChannelsBindings, errStr)) {
            return false;
        }
        change.ChannelsBindingsUpdated = (GetPoolsMapping(change.ChannelsBindings) != shardPoolsMapping);

        for (const auto& room : storageRooms) {
            change.PerShardConfig.AddStorageRooms()->CopyFrom(room);
        }
        for (const auto& familyRoom : familyRooms) {
            auto* protoFamily = change.PerShardConfig.AddColumnFamilies();
            protoFamily->SetId(familyRoom.first);
            protoFamily->SetRoom(familyRoom.second);
        }
    }

    return true;
}

bool TSchemeShard::GetOlapChannelsBindings(
        const TPathId domainId,
        const NKikimrSchemeOp::TColumnStorageConfig& channelsConfig,
        TChannelsBindings& channelsBindings,
        TString& errStr)
{
    const ui32 dataChannelCount = channelsConfig.GetDataChannelCount();

    if (dataChannelCount < 1) {
        errStr = "Not enough data channels requested";
        channelsBindings.clear();
        return false;
    }

    if (dataChannelCount > 253) {
        errStr = "Too many data channels requested";
        channelsBindings.clear();
        return false;
    }

    TSubDomainInfo::TPtr domainInfo = SubDomains.at(domainId);
    auto& storagePools = domainInfo->EffectiveStoragePools();
    if (!storagePools) {
        errStr = "Database has no configured storage pools";
        channelsBindings.clear();
        return false;
    }

    auto resolveChannel = [&](const NKikimrSchemeOp::TStorageSettings& settings) {
        const TString& preferredKind = settings.GetPreferredPoolKind();
        auto poolIt = std::find_if(
            storagePools.begin(), storagePools.end(),
            [&preferredKind] (const TStoragePools::value_type& pool) {
                return pool.GetKind() == preferredKind;
            });

        if (poolIt == storagePools.end()) {
            if (!settings.GetAllowOtherKinds()) {
                errStr = Sprintf("Database has no storage pool kind '%s'", preferredKind.c_str());
                channelsBindings.clear();
                return false;
            }
            poolIt = storagePools.begin();
        }

        channelsBindings.emplace_back().SetStoragePoolName(poolIt->GetName());
        return true;
    };

    auto resolveDefaultChannel = [&](ui32 channelIndex) {
        Y_ABORT_UNLESS(ChannelProfiles);
        if (ChannelProfiles->Profiles.empty()) {
            errStr = "Database has no default channel profile configured";
            channelsBindings.clear();
            return false;
        }
        const auto& profile = ChannelProfiles->Profiles[0];
        if (channelIndex >= profile.Channels.size()) {
            errStr = Sprintf("Database default channel profile has no channel %" PRIu32 " configured", channelIndex);
            channelsBindings.clear();
            return false;
        }
        const auto& channel = profile.Channels[channelIndex];
        auto poolIt = std::find_if(
            storagePools.begin(), storagePools.end(),
            [&channel] (const TStoragePools::value_type& pool) {
                return channel.PoolKind == pool.GetKind();
            });

        if (poolIt == storagePools.end()) {
            poolIt = storagePools.begin();
        }

        channelsBindings.emplace_back().SetStoragePoolName(poolIt->GetName());
        return true;
    };

    if (channelsConfig.HasSysLog()) {
        resolveChannel(channelsConfig.GetSysLog());
    } else {
        resolveDefaultChannel(0);
    }

    if (channelsConfig.HasLog()) {
        resolveChannel(channelsConfig.GetLog());
    } else {
        resolveDefaultChannel(1);
    }

    if (channelsConfig.HasData()) {
        resolveChannel(channelsConfig.GetData());
    } else {
        resolveDefaultChannel(2);
    }

    // Make all other data channels use the same storage pool
    TString dataPoolName = channelsBindings.back().GetStoragePoolName();
    for (ui32 dataChannel = 1; dataChannel < dataChannelCount; ++dataChannel) {
        channelsBindings.emplace_back().SetStoragePoolName(dataPoolName);
    }

    return true;
}

bool TSchemeShard::IsCompatibleChannelProfileLogic(const TPathId domainId, const TTableInfo::TCPtr tableInfo) const {
    Y_UNUSED(domainId);

    Y_ABORT_UNLESS(!IsStorageConfigLogic(tableInfo));
    if (!ChannelProfiles || !ChannelProfiles->Profiles.size()) {
        return false;
    }

    const NKikimrSchemeOp::TPartitionConfig& partitionConfig = tableInfo->PartitionConfig();
    ui32 profileId = partitionConfig.GetChannelProfileId();
    if (profileId >= ChannelProfiles->Profiles.size()) {
        return false;
    }

    return true;
}

bool TSchemeShard::GetChannelsBindings(const TPathId domainId, const TTableInfo::TCPtr tableInfo, TChannelsBindings &binding, TString &errStr) const {
    Y_ABORT_UNLESS(!IsStorageConfigLogic(tableInfo));
    Y_ABORT_UNLESS(IsCompatibleChannelProfileLogic(domainId, tableInfo));

    const NKikimrSchemeOp::TPartitionConfig& partitionConfig = tableInfo->PartitionConfig();
    ui32 profileId = partitionConfig.GetChannelProfileId();

    TChannelProfiles::TProfile& profile = ChannelProfiles->Profiles.at(profileId);

    TSubDomainInfo::TPtr domainInfo = SubDomains.at(domainId);
    const TStoragePools& storagePools = domainInfo->EffectiveStoragePools();

    if (storagePools.empty()) {
        errStr = "database doesn't have storage pools at all to create tablet channels to storage pool binding by profile id";
        return false;
    }

    if (!TabletResolveChannelsDetails(profileId, profile, storagePools, binding)) {
        errStr = "database doesn't have required storage pools to create tablet channels to storage pool binding by profile id";
        return false;
    }
    return true;
}

bool TSchemeShard::ResolveTabletChannels(ui32 profileId, const TPathId domainId, TChannelsBindings &channelsBinding) const
{
    return ResolveChannelCommon(profileId, domainId, channelsBinding, &TabletResolveChannelsDetails);
}

bool TSchemeShard::ResolveRtmrChannels(const TPathId domainId, TChannelsBindings &channelsBinding) const
{
    const ui32 profileId = 0;
    return ResolveChannelCommon(profileId, domainId, channelsBinding, &ResolveChannelsDetailsAsIs);
}

bool TSchemeShard::ResolveSolomonChannels(const NKikimrSchemeOp::TKeyValueStorageConfig &config, const TPathId domainId, TChannelsBindings& channelsBinding) const
{
    TSubDomainInfo::TPtr domainInfo = SubDomains.at(domainId);
    auto& storagePools = domainInfo->EffectiveStoragePools();

    if (!storagePools) {
        // no storage pool no binding it's Ok
        channelsBinding.clear();
        return false;
    }

    auto getPoolKind = [&] (ui32 channel) {
        return TStringBuf(config.GetChannel(channel).GetPreferredPoolKind());
    };

    return ResolvePoolNames(
        config.ChannelSize(),
        getPoolKind,
        storagePools,
        channelsBinding
    );
}

bool TSchemeShard::ResolveSolomonChannels(ui32 profileId, const TPathId domainId, TChannelsBindings &channelsBinding) const
{
    return ResolveChannelCommon(profileId, domainId, channelsBinding, &ResolveChannelsDetailsAsIs);
}

bool TSchemeShard::ResolvePqChannels(ui32 profileId, const TPathId domainId, TChannelsBindings &channelsBinding) const
{
    return ResolveChannelCommon(profileId, domainId, channelsBinding, &ResolveChannelsDetailsAsIs);
}

bool TSchemeShard::ResolveChannelsByPoolKinds(
    const TVector<TStringBuf> &channelPoolKinds,
    const TPathId domainId,
    TChannelsBindings &channelsBinding) const
{
    TSubDomainInfo::TPtr domainInfo = SubDomains.at(domainId);
    auto& storagePools = domainInfo->EffectiveStoragePools();

    if (!storagePools || !channelPoolKinds) {
        return false;
    }

    if (!ResolvePoolNames(
            channelPoolKinds.size(),
            [&] (ui32 channel) {
                return channelPoolKinds[channel];
            },
            storagePools,
            channelsBinding
        ))
    {
        return false;
    }

    Y_DEBUG_ABORT_UNLESS(!channelsBinding.empty());
    return !channelsBinding.empty();
}

void TSchemeShard::SetNbsChannelsParams(
    const google::protobuf::RepeatedPtrField<NKikimrBlockStore::TChannelProfile>& ecps,
    TChannelsBindings& channelsBinding)
{
    Y_ABORT_UNLESS(channelsBinding.ysize() == ecps.size());

    for (int i = 0; i < ecps.size(); ++i) {
        channelsBinding[i].SetSize(ecps[i].GetSize());
        // XXX IOPS and Throughput should be split into read/write IOPS
        // and read/write Throughput in Hive
        channelsBinding[i].SetThroughput(
            ecps[i].GetReadBandwidth() + ecps[i].GetWriteBandwidth()
        );
        channelsBinding[i].SetIOPS(
            ecps[i].GetReadIops() + ecps[i].GetWriteIops()
        );
    }
}

void TSchemeShard::SetNfsChannelsParams(
    const google::protobuf::RepeatedPtrField<NKikimrFileStore::TChannelProfile>& ecps,
    TChannelsBindings& channelsBinding)
{
    Y_ABORT_UNLESS(channelsBinding.ysize() == ecps.size());

    for (int i = 0; i < ecps.size(); ++i) {
        channelsBinding[i].SetSize(ecps[i].GetSize());
        // XXX IOPS and Throughput should be split into read/write IOPS
        // and read/write Throughput in Hive
        channelsBinding[i].SetThroughput(
            ecps[i].GetReadBandwidth() + ecps[i].GetWriteBandwidth()
        );
        channelsBinding[i].SetIOPS(
            ecps[i].GetReadIops() + ecps[i].GetWriteIops()
        );
    }
}

void TSchemeShard::SetPqChannelsParams(
    const google::protobuf::RepeatedPtrField<NKikimrPQ::TChannelProfile>& ecps,
    TChannelsBindings& channelsBinding)
{
    Y_ABORT_UNLESS(channelsBinding.ysize() == ecps.size());

    for (int i = 0; i < ecps.size(); ++i) {
        channelsBinding[i].SetSize(ecps[i].GetSize());
        // XXX IOPS and Throughput should be split into read/write IOPS
        // and read/write Throughput in Hive
        channelsBinding[i].SetThroughput(
            ecps[i].GetReadBandwidth() + ecps[i].GetWriteBandwidth()
        );
        channelsBinding[i].SetIOPS(
            ecps[i].GetReadIops() + ecps[i].GetWriteIops()
        );
    }
}

bool TSchemeShard::ResolveSubdomainsChannels(const TStoragePools &storagePools, TChannelsBindings &channelsBinding) {
    if (!ChannelProfiles) {
        channelsBinding.clear();
        return false;
    }
    if (ChannelProfiles->Profiles.empty()) {
        channelsBinding.clear();
        return false;
    }
    if (!storagePools) {
        channelsBinding.clear();
        return false;
    }
    return TabletResolveChannelsDetails(0, ChannelProfiles->Profiles[0], storagePools, channelsBinding);
}

bool TSchemeShard::ResolveChannelCommon(ui32 profileId, const TPathId domainId, TChannelsBindings &channelsBinding, std::function<bool (ui32, const TChannelProfiles::TProfile &, const TStoragePools &, TChannelsBindings &)> resolveDetails) const
{
    Y_ABORT_UNLESS(ChannelProfiles);
    if (ChannelProfiles->Profiles.size() == 0) {
        return false; //there is some tests without channels.txt still
    }
    if(profileId >= ChannelProfiles->Profiles.size()) {
        return false;
    }
    const auto& profile = ChannelProfiles->Profiles[profileId];
    Y_ABORT_UNLESS(profile.Channels.size() > 0);

    TSubDomainInfo::TPtr domainInfo = SubDomains.at(domainId);
    auto& storagePools = domainInfo->EffectiveStoragePools();

    if (!storagePools) {
        // no storage pool no binding it's Ok
        channelsBinding.clear();
        return false;
    }

    return resolveDetails(profileId, profile, storagePools, channelsBinding);
}

bool TSchemeShard::ResolveChannelsDetailsAsIs(
    ui32,
    const TChannelProfiles::TProfile &profile,
    const TStoragePools &storagePools,
    TChannelsBindings &channelsBinding)
{
    return ResolvePoolNames(
        profile.Channels.size(),
        [&] (ui32 channel) {
            return TStringBuf(profile.Channels[channel].PoolKind);
        },
        storagePools,
        channelsBinding
    );
}

bool TSchemeShard::TabletResolveChannelsDetails(ui32 profileId, const TChannelProfiles::TProfile &profile, const TStoragePools &storagePools, TChannelsBindings &channelsBinding)
{
    const bool isDefaultProfile = (0 == profileId);

    TChannelsBindings result;
    std::set<TString> uniqPoolsNames;

    for (ui32 channelId = 0; channelId < profile.Channels.size(); ++channelId) {
        const TChannelProfiles::TProfile::TChannel& channel = profile.Channels[channelId];

        auto poolIt = std::find_if(storagePools.begin(), storagePools.end(), [&channel] (const TStoragePools::value_type& pool) {
            return channel.PoolKind == pool.GetKind();
        });

        // substitute missing pool(s) for the default profile (but not for other profiles)
        if (poolIt == storagePools.end()) {
            if (isDefaultProfile) {
                poolIt = storagePools.begin();
            } else {
                // unable to construct channel binding with the storage pool
                return false;
            }
        }

        // sys log channel is 0, log channel is 1 (always)
        if (0 == channelId || 1 == channelId) {
            result.emplace_back();
            result.back().SetStoragePoolName(poolIt->GetName());
            continue;
        }

        // by the way, channel 1 might be shared with data and ext in a new StorageConfig interface
        // but as we already provide variable like ColumnStorage1Ext2 for the clients
        // we do not want to break compatibility and so, until StorageConfig is mainstream,
        // we should always return at least 3 channels
        if (uniqPoolsNames.insert(poolIt->GetName()).second) {
            result.emplace_back();
            result.back().SetStoragePoolName(poolIt->GetName());
        }
    }

    channelsBinding.swap(result);
    return true;
}

TPathId TSchemeShard::ResolvePathIdForDomain(TPathId pathId) const {
    Y_ABORT_UNLESS(pathId != InvalidPathId);
    Y_ABORT_UNLESS(PathsById.contains(pathId));
    return ResolvePathIdForDomain(PathsById.at(pathId));
}

TPathId TSchemeShard::ResolvePathIdForDomain(TPathElement::TPtr pathEl) const {
    TPathId domainId = pathEl->IsDomainRoot()
            ? pathEl->PathId
            : pathEl->DomainPathId;
    Y_ABORT_UNLESS(PathsById.contains(domainId));
    return domainId;
}

TSubDomainInfo::TPtr TSchemeShard::ResolveDomainInfo(TPathId pathId) const {
    Y_ABORT_UNLESS(pathId != InvalidPathId);
    Y_ABORT_UNLESS(PathsById.contains(pathId));
    return ResolveDomainInfo(PathsById.at(pathId));
}

TSubDomainInfo::TPtr TSchemeShard::ResolveDomainInfo(TPathElement::TPtr pathEl) const {
    TPathId domainId = ResolvePathIdForDomain(pathEl);
    Y_ABORT_UNLESS(SubDomains.contains(domainId));
    auto info = SubDomains.at(domainId);
    Y_ABORT_UNLESS(info);
    return info;
}

const TSplitMergeSettings& TSchemeShard::GetSplitMergeSettings() const {
    return SplitMergeSettings;
}

// Base-layer source label: the control value compared against the config
// view and the registered default. ICB wins by definition when its value
// differs from both; an equal value credits the layer below.
ESplitMergeSettingSource TSchemeShard::ResolveBaseControlSource(
    const TControlWrapper& control,
    const google::protobuf::Message* configSection,
    const google::protobuf::FieldDescriptor* configField)
{
    if (configSection && configField) {
        const auto* reflection = configSection->GetReflection();
        if (reflection->HasField(*configSection, configField)) {
            i64 configValue = 0;
            bool configValueRead = true;
            switch (configField->cpp_type()) {
                case google::protobuf::FieldDescriptor::CPPTYPE_INT32:
                    configValue = reflection->GetInt32(*configSection, configField);
                    break;
                case google::protobuf::FieldDescriptor::CPPTYPE_UINT32:
                    configValue = static_cast<i64>(reflection->GetUInt32(*configSection, configField));
                    break;
                case google::protobuf::FieldDescriptor::CPPTYPE_INT64:
                    configValue = reflection->GetInt64(*configSection, configField);
                    break;
                case google::protobuf::FieldDescriptor::CPPTYPE_UINT64:
                    configValue = static_cast<i64>(reflection->GetUInt64(*configSection, configField));
                    break;
                case google::protobuf::FieldDescriptor::CPPTYPE_BOOL:
                    configValue = reflection->GetBool(*configSection, configField) ? 1 : 0;
                    break;
                default:
                    // Not a renderable control kind: a settings page must not
                    // crash the tablet — treat as not config-sourced.
                    Y_DEBUG_ABORT_UNLESS(false, "Unexpected control field type: %s",
                        configField->full_name().c_str());
                    configValueRead = false;
                    break;
            }
            if (configValueRead && i64(control) == configValue) {
                return ESplitMergeSettingSource::CONFIG;
            }
        }
    }
    if (i64(control) != control.GetDefault()) {
        return ESplitMergeSettingSource::ICB;
    }
    return ESplitMergeSettingSource::CODE;
}

NKikimrDatabaseSettings::TSplitMergeSettings TSchemeShard::BuildBaseSplitMergeSettings() const {
    NKikimrDatabaseSettings::TSplitMergeSettings base;
    base.SetSplitByLoadEnabled(i64(SplitSettingsICBControls.SplitByLoadEnabled) != 0);
    base.SetMergeBySizeEnabled(i64(SplitSettingsICBControls.MergeBySizeEnabled) != 0);
    base.SetMergeByLoadMinUptimeSec(i64(SplitSettingsICBControls.MergeByLoadMinUptimeSec));
    base.SetMergeByLoadMinLowLoadDurationSec(i64(SplitSettingsICBControls.MergeByLoadMinLowLoadDurationSec));
    return base;
}

// Shared resolution of the split/merge settings: node-level controls, then
// (when requested) provenance, then the main subdomain's stored overrides
// (RootPathId), gated by EnableDatabaseLevelSettings. The flag gates only
// the override layer: base values and provenance resolve (and render)
// identically while the mechanism is off.
void TSchemeShard::ResolveSplitMergeSettings(
    TSplitMergeSettings& settings,
    std::array<TSplitMergeProvenance, SplitMergeSettingsOverridableCount>* sources) const
{
    settings = TSplitMergeSettings(SplitSettingsICBControls);

    if (sources) {
        std::pair<ESplitMergeSetting, const TControlWrapper*> overridableControls[SplitMergeSettingsOverridableCount] = {
            {ESplitMergeSetting::SplitByLoadEnabled, &SplitSettingsICBControls.SplitByLoadEnabled},
            {ESplitMergeSetting::MergeBySizeEnabled, &SplitSettingsICBControls.MergeBySizeEnabled},
            {ESplitMergeSetting::MergeByLoadMinUptimeSec, &SplitSettingsICBControls.MergeByLoadMinUptimeSec},
            {ESplitMergeSetting::MergeByLoadMinLowLoadDurationSec, &SplitSettingsICBControls.MergeByLoadMinLowLoadDurationSec},
        };
        // The knob's config field is looked up by name in SchemeShardControls;
        // the mirrored TSplitMergeSettings descriptor owns the names.
        const auto& splitDescriptor = *NKikimrDatabaseSettings::TSplitMergeSettings::descriptor();
        const auto& configControls = LastConfigView.GetSchemeShardControls();
        for (const auto& [knob, control] : overridableControls) {
            const auto* configField = configControls.GetDescriptor()->FindFieldByName(
                splitDescriptor.field(int(knob))->name());
            auto& provenance = (*sources)[size_t(knob)];
            provenance.Base = ResolveBaseControlSource(*control, &configControls, configField);
            provenance.Effective = provenance.Base;
        }
    }

    if (!AppData()->FeatureFlags.GetEnableDatabaseLevelSettings()) {
        return;
    }

    // The console subscription is live before TTxInit/TTxInitRoot populate
    // SubDomains[RootPathId()], and a config delivery in that window can
    // already turn the flag on — a missing record is legitimate here; only
    // the DB-override branch is skipped, the base values are complete.
    auto subDomain = SubDomains.FindPtr(RootPathId());
    if (!subDomain) {
        return;
    }
    const auto& stored = (*subDomain)->GetDatabaseSettings().GetSplitMergeSettings();
    const auto apply = [&](ESplitMergeSetting knob, bool has, auto value, auto& dst) {
        if (has) {
            dst = value;
            if (sources) {
                (*sources)[size_t(knob)].Effective = ESplitMergeSettingSource::DATABASE;
            }
        }
    };

    apply(
        ESplitMergeSetting::SplitByLoadEnabled,
        stored.HasSplitByLoadEnabled(),
        stored.GetSplitByLoadEnabled(),
        settings.SplitByLoadEnabled
    );
    apply(
        ESplitMergeSetting::MergeBySizeEnabled,
        stored.HasMergeBySizeEnabled(),
        stored.GetMergeBySizeEnabled(),
        settings.MergeBySizeEnabled
    );
    apply(
        ESplitMergeSetting::MergeByLoadMinUptimeSec,
        stored.HasMergeByLoadMinUptimeSec(),
        ui64(stored.GetMergeByLoadMinUptimeSec()),
        settings.MergeByLoadMinUptimeSec
    );
    apply(
        ESplitMergeSetting::MergeByLoadMinLowLoadDurationSec,
        stored.HasMergeByLoadMinLowLoadDurationSec(),
        ui64(stored.GetMergeByLoadMinLowLoadDurationSec()),
        settings.MergeByLoadMinLowLoadDurationSec
    );

    // The ICB kill switch is one-directional: an ICB-disabled knob stays off
    // even if the database stores Enabled=1; the effective source then follows
    // the base value's provenance.
    if (i64(SplitSettingsICBControls.SplitByLoadEnabled) == 0) {
        settings.SplitByLoadEnabled = false;
        if (sources) {
            (*sources)[size_t(ESplitMergeSetting::SplitByLoadEnabled)].Effective =
                (*sources)[size_t(ESplitMergeSetting::SplitByLoadEnabled)].Base;
        }
    }
    if (i64(SplitSettingsICBControls.MergeBySizeEnabled) == 0) {
        settings.MergeBySizeEnabled = false;
        if (sources) {
            (*sources)[size_t(ESplitMergeSetting::MergeBySizeEnabled)].Effective =
                (*sources)[size_t(ESplitMergeSetting::MergeBySizeEnabled)].Base;
        }
    }
}

void TSchemeShard::RecomputeSplitMergeSettings() {
    ResolveSplitMergeSettings(SplitMergeSettings, nullptr);
}

std::array<TSchemeShard::TSplitMergeProvenance, SplitMergeSettingsOverridableCount>
TSchemeShard::ResolveSplitMergeSettingsSources() const {
    std::array<TSplitMergeProvenance, SplitMergeSettingsOverridableCount> sources;
    TSplitMergeSettings settings;
    ResolveSplitMergeSettings(settings, &sources);
    return sources;
}

TPathId TSchemeShard::GetDomainKey(TPathElement::TPtr pathEl) const {
    auto pathIdForDomain = ResolvePathIdForDomain(pathEl);
    TPathElement::TPtr domainPathElement = PathsById.at(pathIdForDomain);
    Y_ABORT_UNLESS(domainPathElement);
    return domainPathElement->IsRoot() ? ParentDomainId : pathIdForDomain;
}

TPathId TSchemeShard::GetDomainKey(TPathId pathId) const {
    Y_ABORT_UNLESS(pathId != InvalidPathId);
    Y_ABORT_UNLESS(PathsById.contains(pathId));
    return GetDomainKey(PathsById.at(pathId));
}

const NKikimrSubDomains::TProcessingParams &TSchemeShard::SelectProcessingParams(TPathId id) const {
    TPathElement::TPtr item = PathsById.at(id);
    return SelectProcessingParams(item);
}

const NKikimrSubDomains::TProcessingParams &TSchemeShard::SelectProcessingParams(TPathElement::TPtr pathEl) const {
    Y_ABORT_UNLESS(pathEl.Get());

    auto subDomainInfo = ResolveDomainInfo(pathEl);
    if (subDomainInfo->IsSupportTransactions()) {
        return subDomainInfo->GetProcessingParams();
    }

    auto rootDomain = SubDomains.at(RootPathId());
    Y_ABORT_UNLESS(rootDomain->IsSupportTransactions());
    return rootDomain->GetProcessingParams();
}

TTabletId TSchemeShard::SelectCoordinator(TTxId txId, TPathId pathId) const {
    Y_ABORT_UNLESS(pathId != InvalidPathId);
    return SelectCoordinator(txId, PathsById.at(pathId));
}

TTabletId TSchemeShard::SelectCoordinator(TTxId txId, TPathElement::TPtr pathEl) const {
    Y_ABORT_UNLESS(pathEl.Get());

    auto subDomainInfo = ResolveDomainInfo(pathEl->ParentPathId); //for subdomain node we must use parent domain
    if (subDomainInfo->IsSupportTransactions()) {
        return subDomainInfo->GetCoordinator(txId);
    }

    auto rootDomain = SubDomains.at(RootPathId());
    Y_ABORT_UNLESS(rootDomain->IsSupportTransactions());
    return rootDomain->GetCoordinator(txId);
}

TString TSchemeShard::PathToString(TPathElement::TPtr item) {
    Y_ABORT_UNLESS(item);
    TPath path = TPath::Init(item->PathId, this);
    return path.PathString();
}

bool TSchemeShard::CheckApplyIf(const NKikimrSchemeOp::TModifyScheme& scheme, TString& errStr, std::optional<TPathElement::EPathType> pathType) {
    const auto& conditions = scheme.GetApplyIf();

    for (const auto& item: conditions) {
        if (item.HasPathOwnerId() && !item.HasPathId()) {
            errStr = "fail user constraint in ApplyIf section: PathOwnerId requires PathId";
            return false;
        }

        if (item.HasPathId()) {
            const auto ownerId = item.HasPathOwnerId() ? item.GetPathOwnerId() : TabletID();
            const TLocalPathId localPathId = item.GetPathId();
            const TPathId pathId(ownerId, localPathId);

            if (!PathsById.contains(pathId)) {
                errStr = TStringBuilder()
                    << "fail user constraint: ApplyIf section:"
                    << " no path with id " << pathId;
                return false;
            }
            const TPathElement::TPtr pathEl = PathsById.at(pathId);

            if (pathEl->Dropped()) {
                errStr = TStringBuilder()
                    << "fail user constraint: ApplyIf section:"
                    << " path with id " << pathId << " has been dropped";
                return false;
            }

            if (item.HasPathVersion()) {
                const auto requiredVersion = item.GetPathVersion();
                arc_ui64 actualVersion;
                auto path = TPath::Init(pathId, this);
                auto pathVersion = GetPathVersion(path);

                if (item.HasCheckEntityVersion() && item.GetCheckEntityVersion()) {
                    switch(path.Base()->PathType) {
                        case NKikimrSchemeOp::EPathTypePersQueueGroup:
                            actualVersion = pathVersion.GetPQVersion();
                            break;
                        case NKikimrSchemeOp::EPathType::EPathTypeSubDomain:
                        case NKikimrSchemeOp::EPathType::EPathTypeExtSubDomain:
                            actualVersion = pathVersion.GetSubDomainVersion();
                            break;
                        case NKikimrSchemeOp::EPathTypeTable:
                            actualVersion = pathVersion.GetTableSchemaVersion();
                            break;
                        case NKikimrSchemeOp::EPathType::EPathTypeBlockStoreVolume:
                            actualVersion = pathVersion.GetBSVVersion();
                            break;
                        case NKikimrSchemeOp::EPathType::EPathTypeFileStore:
                            actualVersion = pathVersion.GetFileStoreVersion();
                            break;
                        case NKikimrSchemeOp::EPathType::EPathTypeKesus:
                            actualVersion = pathVersion.GetKesusVersion();
                            break;
                        case NKikimrSchemeOp::EPathType::EPathTypeRtmrVolume:
                            actualVersion = pathVersion.GetRTMRVersion();
                            break;
                        case NKikimrSchemeOp::EPathType::EPathTypeSolomonVolume:
                            actualVersion = pathVersion.GetSolomonVersion();
                            break;
                        case NKikimrSchemeOp::EPathType::EPathTypeTableIndex:
                            actualVersion = pathVersion.GetTableIndexVersion();
                            break;
                        case NKikimrSchemeOp::EPathType::EPathTypeColumnStore:
                            actualVersion = pathVersion.GetColumnStoreVersion();
                            break;
                        case NKikimrSchemeOp::EPathType::EPathTypeColumnTable:
                            actualVersion = pathVersion.GetColumnTableVersion();
                            break;
                        case NKikimrSchemeOp::EPathType::EPathTypeCdcStream:
                            actualVersion = pathVersion.GetCdcStreamVersion();
                            break;
                        case NKikimrSchemeOp::EPathType::EPathTypeSequence:
                            actualVersion = pathVersion.GetSequenceVersion();
                            break;
                        case NKikimrSchemeOp::EPathType::EPathTypeReplication:
                        case NKikimrSchemeOp::EPathType::EPathTypeTransfer:
                            actualVersion = pathVersion.GetReplicationVersion();
                            break;
                        case NKikimrSchemeOp::EPathType::EPathTypeExternalTable:
                            actualVersion = pathVersion.GetExternalTableVersion();
                            break;
                        case NKikimrSchemeOp::EPathType::EPathTypeExternalDataSource:
                            actualVersion = pathVersion.GetExternalDataSourceVersion();
                            break;
                        case NKikimrSchemeOp::EPathType::EPathTypeView:
                            actualVersion = pathVersion.GetViewVersion();
                            break;
                        case NKikimrSchemeOp::EPathType::EPathTypeSysView:
                            actualVersion = pathVersion.GetSysViewVersion();
                            break;
                        case NKikimrSchemeOp::EPathType::EPathTypeSecret:
                            actualVersion = pathVersion.GetSecretVersion();
                            break;
                        case NKikimrSchemeOp::EPathType::EPathTypeStreamingQuery:
                            actualVersion = pathVersion.GetStreamingQueryVersion();
                            break;
                        case NKikimrSchemeOp::EPathType::EPathTypeTestShardSet:
                            actualVersion = pathVersion.GetTestShardSetVersion();
                            break;
                        default:
                            actualVersion = pathVersion.GetGeneralVersion();
                            break;
                    }
                } else {
                    actualVersion = pathVersion.GetGeneralVersion();
                }

                if (requiredVersion != actualVersion) {
                    errStr = TStringBuilder()
                        << "fail user constraint in ApplyIf section:"
                        //FIXME: revert to misspelled text as there is dependency on it in the nbs code.
                        // Dependency on text should be replaced by introducing special error code.
                        << " path version mistmach, path with id " << pathEl->PathId
                        << " has actual version " << actualVersion
                        << " but version " << requiredVersion << " was required";
                    return false;
                }
            }

            if (item.HasLockedTxId()) {
                const auto lockOwnerTxId = TTxId(item.GetLockedTxId());

                TString lockErr = "fail user constraint in ApplyIf section:";
                if (!CheckLocks(pathId, lockOwnerTxId, lockErr)) {
                    errStr = lockErr;
                    return false;
                }
            }
        }

        if (AppData()->FeatureFlags.GetEnableAlterDatabase()) {
            if (!item.GetPathTypes().empty()) {
                if (!pathType.has_value()) {
                    errStr = TStringBuilder()
                        << "fail in ApplyIf section:"
                        << " argument `pathType` is undefined,"
                        << " but ApplyIf has non-empty field `PathTypes.`";

                    return false;
                }

                const auto& pathTypes = item.GetPathTypes();
                bool allowed = (std::find(pathTypes.begin(), pathTypes.end(), pathType) != pathTypes.end());
                if (!allowed) {
                    auto enumToString = [](TPathElement::EPathType type) {
                        return NKikimrSchemeOp::EPathType_Name(type);
                    };

                    errStr = TStringBuilder()
                        << "fail in ApplyIf section:"
                        << " wrong Path type."
                        << " Expected types: ";

                        for (int i = 0; i < pathTypes.size(); i++) {
                            errStr += enumToString(static_cast<TPathElement::EPathType>(pathTypes[i]) ) + ",;"[i + 1 == pathTypes.size()] + " ";
                        }

                        errStr += TStringBuilder() << "But actual Path type is " << enumToString(pathType.value());
                    return false;
                }
            }
        } else if (!item.GetPathTypes().empty()) {
            errStr = TStringBuilder()
                << "fail in ApplyIf section:"
                << " Check Path Type is not supported";

            return false;
        }
    }

    return true;
}

bool TSchemeShard::CheckLocks(const TPathId pathId, const NKikimrSchemeOp::TModifyScheme &scheme, TString &errStr) const {
    if (scheme.HasLockGuard() && scheme.GetLockGuard().HasOwnerTxId()) {
        return CheckLocks(pathId, TTxId(scheme.GetLockGuard().GetOwnerTxId()), errStr);
    }

    return CheckLocks(pathId, InvalidTxId, errStr);
}

bool TSchemeShard::CheckLocks(const TPathId pathId, const TTxId lockTxId, TString& errStr) const {
    if (lockTxId == InvalidTxId) {
        // check lock is free
        if (LockedPaths.contains(pathId)) {
            auto explain = TStringBuilder()
                << "path '" << pathId << "'"
                << " has been locked by tx: " << LockedPaths.at(pathId);
            errStr.append(explain);
            return false;
        }

        return true;
    }

    // check lock is correct

    if (!LockedPaths.contains(pathId)) {
        auto explain = TStringBuilder()
            << "path '" << pathId << "'"
            << " hasn't been locked at all"
            << " but it is declared that it should be locked by tx: " << lockTxId;
        errStr.append(explain);
        return false;
    }

    if (LockedPaths.at(pathId) != lockTxId) {
        auto explain = TStringBuilder()
            << "path '" << pathId << "'"
            << " has been locked by tx: " << LockedPaths.at(pathId)
            << " but it is declared that it should be locked by: " << lockTxId;
        errStr.append(explain);
        return false;
    }

    return true;
}

bool TSchemeShard::CheckInFlightLimit(TTxState::ETxType txType, TString& errStr, ui64 count) const {
    auto it = InFlightLimits.find(txType);
    if (it == InFlightLimits.end()) {
        return true;
    }

    if (it->second != 0 && TabletCounters->Simple()[TxTypeInFlightCounter(txType)].Get() + count > it->second) {
        errStr = TStringBuilder() << "the limit of operations with tx type " << TTxState::TypeName(txType)
            << " has been exceeded"
            << ", limit: " << it->second;
        return false;
    }

    return true;
}

bool TSchemeShard::CheckInFlightLimit(NKikimrSchemeOp::EOperationType opType, TString& errStr) const {
    if (const auto txType = ConvertToTxType(opType); txType != TTxState::TxInvalid) {
        return CheckInFlightLimit(txType, errStr);
    }

    return true;
}

bool TSchemeShard::CanCreateSingleSnapshot(const TPathId& tablePathId, TTxId txId, NKikimrScheme::EStatus& status, TString& errStr) const {
    auto it = TablesWithSnapshots.find(tablePathId);
    if (it == TablesWithSnapshots.end() || it->second.empty()) {
        return true;
    }

    const auto& snapshots = it->second;
    TTxId snapshotTxId = snapshots.contains(txId) ? txId : *snapshots.begin();
    TStepId snapshotStepId;

    if (auto sit = SnapshotsStepIds.find(snapshotTxId); sit != SnapshotsStepIds.end()) {
        snapshotStepId = sit->second;
    }

    if (txId == snapshotTxId) {
        status = NKikimrScheme::StatusAlreadyExists;
        errStr = TStringBuilder()
            << "Snapshot with the same txId already present for table"
            << ", tableId:" << tablePathId
            << ", snapshotTxId: " << txId
            << ", snapshotStepId: " << snapshotStepId;
    } else {
        status = NKikimrScheme::StatusSchemeError;
        errStr = TStringBuilder()
            << "Snapshot with another txId already present for table, only one snapshot is allowed for table for now"
            << ", tableId:" << tablePathId
            << ", txId: " << txId
            << ", snapshotTxId: " << snapshotTxId
            << ", snapshotStepId: " << snapshotStepId;
    }

    return false;
}

bool TSchemeShard::HasTableSnapshot(const TPathId& tablePathId) const {
    auto it = TablesWithSnapshots.find(tablePathId);
    return it != TablesWithSnapshots.end() && !it->second.empty();
}

bool TSchemeShard::HasTableSnapshot(const TPathId& tablePathId, TTxId txId) const {
    auto it = TablesWithSnapshots.find(tablePathId);
    return it != TablesWithSnapshots.end() && it->second.find(txId) != it->second.end();
}

TTxId TSchemeShard::GetSingleTableSnapshot(const TPathId& tablePathId) const {
    auto it = TablesWithSnapshots.find(tablePathId);
    Y_ABORT_UNLESS(it != TablesWithSnapshots.end() && it->second.size() == 1,
        "Table %s should have exactly 1 snapshot", tablePathId.ToString().data());
    return *it->second.begin();
}

void TSchemeShard::AddTableSnapshot(const TPathId& tablePathId, TTxId txId) {
    TablesWithSnapshots[tablePathId].insert(txId);
    SnapshotTables[txId].insert(tablePathId);
}

void TSchemeShard::RemoveTableSnapshot(const TPathId& tablePathId, TTxId txId) {
    if (auto it = TablesWithSnapshots.find(tablePathId); it != TablesWithSnapshots.end()) {
        it->second.erase(txId);
        if (it->second.empty()) {
            TablesWithSnapshots.erase(it);
        }
    }

    if (auto it = SnapshotTables.find(txId); it != SnapshotTables.end()) {
        it->second.erase(tablePathId);
        if (it->second.empty()) {
            SnapshotTables.erase(it);
            SnapshotsStepIds.erase(txId);
        }
    } else {
        SnapshotsStepIds.erase(txId);
    }
}

TShardIdx TSchemeShard::ReserveShardIdxs(ui64 count) {
    auto idx = TLocalShardIdx(NextLocalShardIdx);
    NextLocalShardIdx += count;
    return MakeLocalId(idx);
}

TShardIdx TSchemeShard::NextShardIdx(const TShardIdx& shardIdx, ui64 inc) const {
    Y_ABORT_UNLESS(shardIdx.GetOwnerId() == TabletID());

    ui64 nextLocalId = ui64(shardIdx.GetLocalId()) + inc;
    Y_VERIFY_S(nextLocalId < NextLocalShardIdx, "what: nextLocalId: " << nextLocalId << " NextLocalShardIdx: " << NextLocalShardIdx);

    return MakeLocalId(TLocalShardIdx(nextLocalId));
}

const TTableInfo* TSchemeShard::GetMainTableForIndex(TPathId indexTableId) const {
    if (!Tables.contains(indexTableId))
        return nullptr;

    auto pathEl = PathsById.FindPtr(indexTableId);
    if (!pathEl)
        return nullptr;

    TPathId parentId = (*pathEl)->ParentPathId;
    auto parentEl = PathsById.FindPtr(parentId);

    if (!parentEl || !(*parentEl)->IsTableIndex())
        return nullptr;

    TPathId grandParentId = (*parentEl)->ParentPathId;

    if (!Tables.contains(grandParentId))
        return nullptr;

    return Tables.FindPtr(grandParentId)->Get();
}

bool TSchemeShard::IsBackupTable(TPathId pathId) const {
    auto it = Tables.find(pathId);
    if (it == Tables.end()) {
        return false;
    }

    Y_ABORT_UNLESS(it->second);
    return it->second->IsBackup;
}

TPathElement::EPathState TSchemeShard::CalcPathState(TTxState::ETxType txType, TPathElement::EPathState oldState) {
    // Do not change state if PathId is dropped. It can't become alive.
    switch (oldState) {
    case TPathElement::EPathState::EPathStateNotExist:
    case TPathElement::EPathState::EPathStateDrop: // there could be multiple TXs, preserve StateDrop
        return oldState;
    case TPathElement::EPathState::EPathStateUpgrade:
        return oldState;
    default:
        break;
    }

    switch (txType) {
    case TTxState::TxMkDir:
    case TTxState::TxCreateTable:
    case TTxState::TxCopyTable:
    case TTxState::TxReadOnlyCopyColumnTable:
    case TTxState::TxCreatePQGroup:
    case TTxState::TxCreateSubDomain:
    case TTxState::TxCreateExtSubDomain:
    case TTxState::TxCreateBlockStoreVolume:
    case TTxState::TxCreateFileStore:
    case TTxState::TxCreateKesus:
    case TTxState::TxCreateSolomonVolume:
    case TTxState::TxCreateRtmrVolume:
    case TTxState::TxCreateTableIndex:
    case TTxState::TxCreateLocalIndex:
    case TTxState::TxCreateOlapStore:
    case TTxState::TxCreateColumnTable:
    case TTxState::TxCreateCdcStream:
    case TTxState::TxCreateSequence:
    case TTxState::TxCopySequence:
    case TTxState::TxCreateReplication:
    case TTxState::TxCreateTransfer:
    case TTxState::TxCreateBlobDepot:
    case TTxState::TxCreateExternalTable:
    case TTxState::TxCreateExternalDataSource:
    case TTxState::TxCreateView:
    case TTxState::TxCreateContinuousBackup:
    case TTxState::TxCreateResourcePool:
    case TTxState::TxCreateBackupCollection:
    case TTxState::TxCreateSysView:
    case TTxState::TxCreateLongIncrementalBackupOp:
    case TTxState::TxCreateSecret:
    case TTxState::TxCreateStreamingQuery:
    case TTxState::TxCreateTestShardSet:
        return TPathElement::EPathState::EPathStateCreate;
    case TTxState::TxAlterPQGroup:
    case TTxState::TxAlterTable:
    case TTxState::TxAlterBlockStoreVolume:
    case TTxState::TxAlterFileStore:
    case TTxState::TxAlterKesus:
    case TTxState::TxAlterSubDomain:
    case TTxState::TxAlterExtSubDomain:
    case TTxState::TxAlterExtSubDomainCreateHive:
    case TTxState::TxAlterUserAttributes:
    case TTxState::TxInitializeBuildIndex:
    case TTxState::TxPrepareIndexValidation:
    case TTxState::TxPrepareVectorIndex:
    case TTxState::TxFinalizeBuildIndex:
    case TTxState::TxCreateLock:
    case TTxState::TxDropLock:
    case TTxState::TxAlterTableIndex:
    case TTxState::TxAlterLocalIndex:
    case TTxState::TxAlterSolomonVolume:
    case TTxState::TxDropTableIndexAtMainTable:
    case TTxState::TxAlterOlapStore:
    case TTxState::TxAlterColumnTable:
    case TTxState::TxAlterCdcStream:
    case TTxState::TxAlterCdcStreamAtTable:
    case TTxState::TxAlterCdcStreamAtTableDropSnapshot:
    case TTxState::TxCreateCdcStreamAtTable:
    case TTxState::TxCreateCdcStreamAtTableWithInitialScan:
    case TTxState::TxDropCdcStreamAtTable:
    case TTxState::TxDropCdcStreamAtTableDropSnapshot:
    case TTxState::TxRotateCdcStreamAtTable:
    case TTxState::TxAlterSequence:
    case TTxState::TxAlterReplication:
    case TTxState::TxAlterTransfer:
    case TTxState::TxAlterBlobDepot:
    case TTxState::TxUpdateMainTableOnIndexMove:
    case TTxState::TxAlterExternalTable:
    case TTxState::TxAlterExternalDataSource:
    case TTxState::TxAlterView:
    case TTxState::TxAlterContinuousBackup:
    case TTxState::TxAlterResourcePool:
    case TTxState::TxAlterBackupCollection:
    case TTxState::TxChangePathState:
    case TTxState::TxAlterSecret:
    case TTxState::TxAlterStreamingQuery:
    case TTxState::TxTruncateTable:
        return TPathElement::EPathState::EPathStateAlter;
    case TTxState::TxDropTable:
    case TTxState::TxDropPQGroup:
    case TTxState::TxRmDir:
    case TTxState::TxDropSubDomain:
    case TTxState::TxForceDropSubDomain:
    case TTxState::TxForceDropExtSubDomain:
    case TTxState::TxDropBlockStoreVolume:
    case TTxState::TxDropFileStore:
    case TTxState::TxDropKesus:
    case TTxState::TxDropSolomonVolume:
    case TTxState::TxDropTableIndex:
    case TTxState::TxDropLocalIndex:
    case TTxState::TxDropOlapStore:
    case TTxState::TxDropColumnTable:
    case TTxState::TxDropCdcStream:
    case TTxState::TxDropSequence:
    case TTxState::TxDropReplication:
    case TTxState::TxDropReplicationCascade:
    case TTxState::TxDropTransfer:
    case TTxState::TxDropTransferCascade:
    case TTxState::TxDropBlobDepot:
    case TTxState::TxDropExternalTable:
    case TTxState::TxDropExternalDataSource:
    case TTxState::TxDropView:
    case TTxState::TxDropContinuousBackup:
    case TTxState::TxDropResourcePool:
    case TTxState::TxDropBackupCollection:
    case TTxState::TxDropSysView:
    case TTxState::TxDropSecret:
    case TTxState::TxDropStreamingQuery:
    case TTxState::TxDropTestShardSet:
        return TPathElement::EPathState::EPathStateDrop;
    case TTxState::TxBackup:
        return TPathElement::EPathState::EPathStateBackup;
    case TTxState::TxRestore:
        return TPathElement::EPathState::EPathStateRestore;
    case TTxState::TxUpgradeSubDomain:
        return TPathElement::EPathState::EPathStateUpgrade;
    case TTxState::TxUpgradeSubDomainDecision:
        return TPathElement::EPathState::EPathStateAlter; // if only TxUpgradeSubDomainDecision hangs under path it is considered just as Alter
    case TTxState::TxSplitTablePartition:
    case TTxState::TxMergeTablePartition:
        break;
    case TTxState::TxFillIndex:
    case TTxState::TxAllocatePQ:
        Y_ABORT("deprecated");
    case TTxState::TxModifyACL:
    case TTxState::TxInvalid:
    case TTxState::TxAssignBlockStoreVolume:
        Y_UNREACHABLE();
    case TTxState::TxMoveTable:
    case TTxState::TxMoveTableIndex:
    case TTxState::TxMoveLocalIndex:
    case TTxState::TxMoveSequence:
    case TTxState::TxRotateCdcStream:
        return TPathElement::EPathState::EPathStateCreate;
    case TTxState::TxRestoreIncrementalBackupAtTable:
    case TTxState::TxCreateLongIncrementalRestoreOp: // Set this state for now, maybe we need to be more precise
        return TPathElement::EPathState::EPathStateOutgoingIncrementalRestore;
    case TTxState::TxIncrementalRestoreFinalize:
        return TPathElement::EPathState::EPathStateAlter; // Finalization is an alter operation to normalize path states
    case TTxState::TxCreateFullBackupOp:
        // The control op must not flip the backup-collection path to
        // EPathStateCreate; concurrent-backup exclusion is enforced via
        // BCPathToFullBackup, not path-state.
        return oldState;
    }
    return oldState;
}

bool TSchemeShard::TRwTxBase::Execute(NTabletFlatExecutor::TTransactionContext &txc, const TActorContext &ctx) {
    THPTimer cpuTimer;

    // Transactions don't read anything from the DB, they all use in-mem structures and do writes to the DB
    // That's why transactions should never be retried
    txc.DB.NoMoreReadsForTx();

    try {
        DoExecute(txc, ctx);
    } catch (const std::exception& ex) {
        Y_FAIL_S("there must be no leaked exceptions: " << ex.what() << ", at schemeshard: " << Self->TabletID());
    } catch (...) {
        Y_FAIL_S("there must be no leaked exceptions, at schemeshard: " << Self->TabletID());
    }

    ExecuteDuration = TDuration::Seconds(cpuTimer.Passed());
    return true;
}

void TSchemeShard::TRwTxBase::Complete(const TActorContext &ctx) {
    DoComplete(ctx);
}

void TSchemeShard::BumpIncompatibleChanges(NIceDb::TNiceDb& db, ui64 incompatibleChange) {
    if (MaxIncompatibleChange < incompatibleChange) {
        Y_VERIFY_S(incompatibleChange <= Schema::MaxIncompatibleChangeSupported,
            "Attempting to bump incompatible changes to " << incompatibleChange <<
            ", but maximum supported change is " << Schema::MaxIncompatibleChangeSupported);
        // We add a special path on the first incompatible change, which breaks
        // all versions that don't know about incompatible changes. Newer
        // versions will just skip this non-sensible entry.
        if (MaxIncompatibleChange == 0) {
            db.Table<Schema::Paths>().Key(0).Update(
                NIceDb::TUpdate<Schema::Paths::ParentId>(0),
                NIceDb::TUpdate<Schema::Paths::Name>("/incompatible/"));
        }
        // Persist a new maximum incompatible change, this will cause older
        // versions to stop gracefully instead of working inconsistently.
        db.Table<Schema::SysParams>().Key(Schema::SysParam_MaxIncompatibleChange).Update(
            NIceDb::TUpdate<Schema::SysParams::Value>(ToString(incompatibleChange)));
        MaxIncompatibleChange = incompatibleChange;
    }
}

void TSchemeShard::PersistTableIndex(NIceDb::TNiceDb& db, const TPathId& pathId) {
    Y_ABORT_UNLESS(PathsById.contains(pathId));
    TPathElement::TPtr element = PathsById.at(pathId);

    Y_ABORT_UNLESS(Indexes.contains(pathId));
    TTableIndexInfo::TPtr index = Indexes.at(pathId);

    Y_ABORT_UNLESS(IsLocalId(element->PathId));
    Y_ABORT_UNLESS(element->IsTableIndex());

    TTableIndexInfo::TPtr alterData = index->AlterData;
    Y_ABORT_UNLESS(alterData);
    // Relaxed to <= to allow convergence when multiple operations use CoordinatedSchemaVersion
    Y_ABORT_UNLESS(index->AlterVersion <= alterData->AlterVersion);

    db.Table<Schema::TableIndex>().Key(element->PathId.LocalPathId).Update(
                NIceDb::TUpdate<Schema::TableIndex::AlterVersion>(alterData->AlterVersion),
                NIceDb::TUpdate<Schema::TableIndex::IndexType>(alterData->Type),
                NIceDb::TUpdate<Schema::TableIndex::State>(alterData->State),
                NIceDb::TUpdate<Schema::TableIndex::Description>(alterData->SerializeDescription()));

    db.Table<Schema::TableIndexAlterData>().Key(element->PathId.LocalPathId).Delete();

    for (ui32 keyIdx = 0; keyIdx < alterData->IndexKeys.size(); ++keyIdx) {
        db.Table<Schema::TableIndexKeys>().Key(element->PathId.LocalPathId, keyIdx).Update(
                    NIceDb::TUpdate<Schema::TableIndexKeys::KeyName>(alterData->IndexKeys[keyIdx]));

        db.Table<Schema::TableIndexKeysAlterData>().Key(element->PathId.LocalPathId, keyIdx).Delete();
    }

    for (ui32 dataColIdx = 0; dataColIdx < alterData->IndexDataColumns.size(); ++dataColIdx) {
        db.Table<Schema::TableIndexDataColumns>().Key(element->PathId.OwnerId, element->PathId.LocalPathId, dataColIdx).Update(
                    NIceDb::TUpdate<Schema::TableIndexDataColumns::DataColumnName>(alterData->IndexDataColumns[dataColIdx]));

        db.Table<Schema::TableIndexDataColumnsAlterData>().Key(element->PathId.OwnerId, element->PathId.LocalPathId, dataColIdx).Delete();
    }
}

void TSchemeShard::PersistTableIndexAlterData(NIceDb::TNiceDb& db, const TPathId& pathId) {
    Y_ABORT_UNLESS(PathsById.contains(pathId));
    TPathElement::TPtr elem = PathsById.at(pathId);

    Y_ABORT_UNLESS(Indexes.contains(pathId));
    TTableIndexInfo::TPtr index = Indexes.at(pathId);

    Y_ABORT_UNLESS(IsLocalId(pathId));
    Y_ABORT_UNLESS(elem->IsTableIndex());

    TTableIndexInfo::TPtr alterData = index->AlterData;
    Y_ABORT_UNLESS(alterData);

    db.Table<Schema::TableIndexAlterData>().Key(elem->PathId.LocalPathId).Update(
                NIceDb::TUpdate<Schema::TableIndexAlterData::AlterVersion>(alterData->AlterVersion),
                NIceDb::TUpdate<Schema::TableIndexAlterData::IndexType>(alterData->Type),
                NIceDb::TUpdate<Schema::TableIndexAlterData::State>(alterData->State),
                NIceDb::TUpdate<Schema::TableIndexAlterData::Description>(alterData->SerializeDescription()));

    for (ui32 keyIdx = 0; keyIdx < alterData->IndexKeys.size(); ++keyIdx) {
        db.Table<Schema::TableIndexKeysAlterData>().Key(elem->PathId.LocalPathId, keyIdx).Update(
                    NIceDb::TUpdate<Schema::TableIndexKeysAlterData::KeyName>(alterData->IndexKeys[keyIdx]));
    }

    for (ui32 dataColIdx = 0; dataColIdx < alterData->IndexDataColumns.size(); ++dataColIdx) {
        db.Table<Schema::TableIndexDataColumnsAlterData>().Key(elem->PathId.OwnerId, elem->PathId.LocalPathId, dataColIdx).Update(
                    NIceDb::TUpdate<Schema::TableIndexDataColumnsAlterData::DataColumnName>(alterData->IndexDataColumns[dataColIdx]));
    }
}

void TSchemeShard::PersistTableIndexAlterVersion(NIceDb::TNiceDb& db, const TPathId& pathId, const TTableIndexInfo::TPtr indexInfo) {
    if (IsLocalId(pathId)) {
        db.Table<Schema::TableIndex>().Key(pathId.LocalPathId).Update(
            NIceDb::TUpdate<Schema::TableIndex::AlterVersion>(indexInfo->AlterVersion)
        );
    } else {
        db.Table<Schema::MigratedTableIndex>().Key(pathId.OwnerId, pathId.LocalPathId).Update(
            NIceDb::TUpdate<Schema::MigratedTableIndex::AlterVersion>(indexInfo->AlterVersion)
        );
    }
}

void TSchemeShard::PersistCdcStream(NIceDb::TNiceDb& db, const TPathId& pathId) {
    Y_ABORT_UNLESS(PathsById.contains(pathId));
    auto path = PathsById.at(pathId);

    Y_ABORT_UNLESS(CdcStreams.contains(pathId));
    auto stream = CdcStreams.at(pathId);

    Y_ABORT_UNLESS(IsLocalId(pathId));
    Y_ABORT_UNLESS(path->IsCdcStream());

    auto alterData = stream->AlterData;
    Y_ABORT_UNLESS(alterData);
    Y_ABORT_UNLESS(stream->AlterVersion < alterData->AlterVersion);

    db.Table<Schema::CdcStream>().Key(pathId.OwnerId, pathId.LocalPathId).Update(
        NIceDb::TUpdate<Schema::CdcStream::AlterVersion>(alterData->AlterVersion),
        NIceDb::TUpdate<Schema::CdcStream::Mode>(alterData->Mode),
        NIceDb::TUpdate<Schema::CdcStream::Format>(alterData->Format),
        NIceDb::TUpdate<Schema::CdcStream::VirtualTimestamps>(alterData->VirtualTimestamps),
        NIceDb::TUpdate<Schema::CdcStream::ResolvedTimestampsIntervalMs>(alterData->ResolvedTimestamps.MilliSeconds()),
        NIceDb::TUpdate<Schema::CdcStream::SchemaChanges>(alterData->SchemaChanges),
        NIceDb::TUpdate<Schema::CdcStream::AwsRegion>(alterData->AwsRegion),
        NIceDb::TUpdate<Schema::CdcStream::State>(alterData->State),
        NIceDb::TUpdate<Schema::CdcStream::UserSIDs>(alterData->UserSIDs),
        NIceDb::TUpdate<Schema::CdcStream::TraceIds>(alterData->TraceIds),
        NIceDb::TUpdate<Schema::CdcStream::Compression>(alterData->Compression),
        NIceDb::TUpdate<Schema::CdcStream::CompressionLevel>(alterData->CompressionLevel),
        NIceDb::TUpdate<Schema::CdcStream::PartitioningMode>(alterData->PartitioningMode)
    );

    db.Table<Schema::CdcStreamAlterData>().Key(pathId.OwnerId, pathId.LocalPathId).Delete();
}

void TSchemeShard::PersistCdcStreamAlterData(NIceDb::TNiceDb& db, const TPathId& pathId) {
    Y_ABORT_UNLESS(PathsById.contains(pathId));
    auto path = PathsById.at(pathId);

    Y_ABORT_UNLESS(CdcStreams.contains(pathId));
    auto stream = CdcStreams.at(pathId);

    Y_ABORT_UNLESS(IsLocalId(pathId));
    Y_ABORT_UNLESS(path->IsCdcStream());

    auto alterData = stream->AlterData;
    Y_ABORT_UNLESS(alterData);

    db.Table<Schema::CdcStreamAlterData>().Key(pathId.OwnerId, pathId.LocalPathId).Update(
        NIceDb::TUpdate<Schema::CdcStreamAlterData::AlterVersion>(alterData->AlterVersion),
        NIceDb::TUpdate<Schema::CdcStreamAlterData::Mode>(alterData->Mode),
        NIceDb::TUpdate<Schema::CdcStreamAlterData::Format>(alterData->Format),
        NIceDb::TUpdate<Schema::CdcStreamAlterData::VirtualTimestamps>(alterData->VirtualTimestamps),
        NIceDb::TUpdate<Schema::CdcStreamAlterData::ResolvedTimestampsIntervalMs>(alterData->ResolvedTimestamps.MilliSeconds()),
        NIceDb::TUpdate<Schema::CdcStreamAlterData::SchemaChanges>(alterData->SchemaChanges),
        NIceDb::TUpdate<Schema::CdcStreamAlterData::AwsRegion>(alterData->AwsRegion),
        NIceDb::TUpdate<Schema::CdcStreamAlterData::State>(alterData->State),
        NIceDb::TUpdate<Schema::CdcStreamAlterData::UserSIDs>(alterData->UserSIDs),
        NIceDb::TUpdate<Schema::CdcStreamAlterData::TraceIds>(alterData->TraceIds),
        NIceDb::TUpdate<Schema::CdcStreamAlterData::Compression>(alterData->Compression),
        NIceDb::TUpdate<Schema::CdcStreamAlterData::CompressionLevel>(alterData->CompressionLevel),
        NIceDb::TUpdate<Schema::CdcStreamAlterData::PartitioningMode>(alterData->PartitioningMode)
    );
}

void TSchemeShard::PersistRemoveCdcStream(NIceDb::TNiceDb &db, const TPathId& pathId) {
    Y_ABORT_UNLESS(PathsById.contains(pathId));
    auto path = PathsById.at(pathId);

    if (!CdcStreams.contains(pathId)) {
        return;
    }

    auto stream = CdcStreams.at(pathId);
    if (stream->AlterData) {
        db.Table<Schema::CdcStreamAlterData>().Key(pathId.OwnerId, pathId.LocalPathId).Delete();
    }

    db.Table<Schema::CdcStream>().Key(pathId.OwnerId, pathId.LocalPathId).Delete();

    for (const auto& [shardIdx, _] : stream->ScanShards) {
        RemoveCdcStreamScanShardStatus(db, pathId, shardIdx);
    }

    CdcStreams.erase(pathId);
}

void TSchemeShard::PersistAlterUserAttributes(NIceDb::TNiceDb& db, TPathId pathId) {
    Y_ABORT_UNLESS(PathsById.contains(pathId));
    TPathElement::TPtr element = PathsById.at(pathId);

    if (!element->UserAttrs->AlterData) {
        return;
    }

    for (auto& item: element->UserAttrs->AlterData->Attrs) {
        const auto& name = item.first;
        const auto& value = item.second;
        if (pathId.OwnerId == TabletID()) {
            db.Table<Schema::UserAttributesAlterData>().Key(pathId.LocalPathId, name).Update(
                    NIceDb::TUpdate<Schema::UserAttributesAlterData::AttrValue>(value));
        } else {
            db.Table<Schema::MigratedUserAttributesAlterData>().Key(pathId.OwnerId, pathId.LocalPathId, name).Update(
                NIceDb::TUpdate<Schema::MigratedUserAttributesAlterData::AttrValue>(value));
        }
    }
}

void TSchemeShard::ApplyAndPersistUserAttrs(NIceDb::TNiceDb& db, const TPathId& pathId) {
    Y_ABORT_UNLESS(PathsById.contains(pathId));
    TPathElement::TPtr element = PathsById.at(pathId);
    Y_ABORT_UNLESS(element->UserAttrs);

    if (!element->UserAttrs->AlterData) {
        return;
    }

    TabletCounters->Simple()[COUNTER_USER_ATTRIBUTES_COUNT].Add(element->UserAttrs->AlterData->Size());
    TabletCounters->Simple()[COUNTER_USER_ATTRIBUTES_COUNT].Sub(element->UserAttrs->Size());

    PersistUserAttributes(db, pathId, element->UserAttrs, element->UserAttrs->AlterData);

    element->UserAttrs = element->UserAttrs->AlterData;
    element->UserAttrs->AlterData.Reset();
    element->ApplySpecialAttributes();
}


void TSchemeShard::PersistUserAttributes(NIceDb::TNiceDb& db, TPathId pathId,
                                             TUserAttributes::TPtr oldAttrs, TUserAttributes::TPtr alterAttrs) {
    //remove old version
    if (oldAttrs) {
        for (auto& item: oldAttrs->Attrs) {
            const auto& name = item.first;
            if (pathId.OwnerId == TabletID()) {
                db.Table<Schema::UserAttributes>().Key(pathId.LocalPathId, name).Delete();
            }

            db.Table<Schema::MigratedUserAttributes>().Key(pathId.OwnerId, pathId.LocalPathId, name).Delete();
        }
    }
    //apply new version and clear UserAttributesAlterData
    if (!alterAttrs) {
        return;
    }
    for (auto& item: alterAttrs->Attrs) {
        const auto& name = item.first;
        const auto& value = item.second;
        if (pathId.OwnerId == TabletID()) {
            db.Table<Schema::UserAttributes>().Key(pathId.LocalPathId, name).Update(
                    NIceDb::TUpdate<Schema::UserAttributes::AttrValue>(value));

            db.Table<Schema::UserAttributesAlterData>().Key(pathId.LocalPathId, name).Delete();
        } else {
            db.Table<Schema::MigratedUserAttributes>().Key(pathId.OwnerId, pathId.LocalPathId, name).Update(
                NIceDb::TUpdate<Schema::MigratedUserAttributes::AttrValue>(value));
        }

        db.Table<Schema::MigratedUserAttributesAlterData>().Key(pathId.OwnerId, pathId.LocalPathId, name).Delete();
    }

    if (pathId.OwnerId == TabletID()) {
        //update UserAttrs's AlterVersion in Paths table
        db.Table<Schema::Paths>().Key(pathId.LocalPathId).Update(
                NIceDb::TUpdate<Schema::Paths::UserAttrsAlterVersion>(alterAttrs->AlterVersion));
    } else {
        db.Table<Schema::MigratedPaths>().Key(pathId.OwnerId, pathId.LocalPathId).Update(
            NIceDb::TUpdate<Schema::MigratedPaths::UserAttrsAlterVersion>(alterAttrs->AlterVersion));
    }
}

void TSchemeShard::PersistRemoveUserAttributesAlter(NIceDb::TNiceDb& db, TPathElement::TPtr pathElement) {
    if (pathElement->UserAttrs->AlterData) {
        const TPathId& pathId = pathElement->PathId;
        for (const auto& name : pathElement->UserAttrs->AlterData->Attrs | std::views::keys) {
            if (IsLocalId(pathId)) {
                db.Table<Schema::UserAttributesAlterData>().Key(pathId.LocalPathId, name).Delete();
            } else {
                db.Table<Schema::MigratedUserAttributesAlterData>().Key(pathId.OwnerId, pathId.LocalPathId, name).Delete();
            }
        }
        pathElement->UserAttrs->AlterData.Reset();
    }
}

void TSchemeShard::PersistLastTxId(NIceDb::TNiceDb& db, const TPathElement::TPtr path) {
    if (path->PathId.OwnerId == TabletID()) {
        db.Table<Schema::Paths>().Key(path->PathId.LocalPathId).Update(
                    NIceDb::TUpdate<Schema::Paths::LastTxId>(path->LastTxId));
    } else {
        db.Table<Schema::MigratedPaths>().Key(path->PathId.OwnerId, path->PathId.LocalPathId).Update(
                    NIceDb::TUpdate<Schema::MigratedPaths::LastTxId>(path->LastTxId));
    }
}

void TSchemeShard::PersistPath(NIceDb::TNiceDb& db, const TPathId& pathId) {
    Y_ABORT_UNLESS(PathsById.contains(pathId));
    TPathElement::TPtr elem = PathsById.at(pathId);
    if (IsLocalId(pathId)) {
        db.Table<Schema::Paths>().Key(pathId.LocalPathId).Update(
                    NIceDb::TUpdate<Schema::Paths::ParentOwnerId>(elem->ParentPathId.OwnerId),
                    NIceDb::TUpdate<Schema::Paths::ParentId>(elem->ParentPathId.LocalPathId),
                    NIceDb::TUpdate<Schema::Paths::Name>(elem->Name),
                    NIceDb::TUpdate<Schema::Paths::PathType>(elem->PathType),
                    NIceDb::TUpdate<Schema::Paths::StepCreated>(elem->StepCreated),
                    NIceDb::TUpdate<Schema::Paths::CreateTxId>(elem->CreateTxId),
                    NIceDb::TUpdate<Schema::Paths::StepDropped>(elem->StepDropped),
                    NIceDb::TUpdate<Schema::Paths::DropTxId>(elem->DropTxId),
                    NIceDb::TUpdate<Schema::Paths::Owner>(elem->Owner),
                    NIceDb::TUpdate<Schema::Paths::ACL>(elem->ACL),
                    NIceDb::TUpdate<Schema::Paths::LastTxId>(elem->LastTxId),
                    NIceDb::TUpdate<Schema::Paths::DirAlterVersion>(elem->DirAlterVersion),
                    NIceDb::TUpdate<Schema::Paths::UserAttrsAlterVersion>(elem->UserAttrs->AlterVersion),
                    NIceDb::TUpdate<Schema::Paths::ACLVersion>(elem->ACLVersion),
                    NIceDb::TUpdate<Schema::Paths::TempDirOwnerActorIdRaw>(elem->TempDirOwnerActorId)
                    );
    } else {
        db.Table<Schema::MigratedPaths>().Key(pathId.OwnerId, pathId.LocalPathId).Update(
                    NIceDb::TUpdate<Schema::MigratedPaths::ParentOwnerId>(elem->ParentPathId.OwnerId),
                    NIceDb::TUpdate<Schema::MigratedPaths::ParentLocalId>(elem->ParentPathId.LocalPathId),
                    NIceDb::TUpdate<Schema::MigratedPaths::Name>(elem->Name),
                    NIceDb::TUpdate<Schema::MigratedPaths::PathType>(elem->PathType),
                    NIceDb::TUpdate<Schema::MigratedPaths::StepCreated>(elem->StepCreated),
                    NIceDb::TUpdate<Schema::MigratedPaths::CreateTxId>(elem->CreateTxId),
                    NIceDb::TUpdate<Schema::MigratedPaths::StepDropped>(elem->StepDropped),
                    NIceDb::TUpdate<Schema::MigratedPaths::DropTxId>(elem->DropTxId),
                    NIceDb::TUpdate<Schema::MigratedPaths::Owner>(elem->Owner),
                    NIceDb::TUpdate<Schema::MigratedPaths::ACL>(elem->ACL),
                    NIceDb::TUpdate<Schema::MigratedPaths::LastTxId>(elem->LastTxId),
                    NIceDb::TUpdate<Schema::MigratedPaths::DirAlterVersion>(elem->DirAlterVersion),
                    NIceDb::TUpdate<Schema::MigratedPaths::UserAttrsAlterVersion>(elem->UserAttrs->AlterVersion),
                    NIceDb::TUpdate<Schema::MigratedPaths::ACLVersion>(elem->ACLVersion),
                    NIceDb::TUpdate<Schema::MigratedPaths::TempDirOwnerActorIdRaw>(elem->TempDirOwnerActorId)
                    );
    }
}

void TSchemeShard::PersistRemovePath(NIceDb::TNiceDb& db, const TPathElement::TPtr path) {
    Y_ABORT_UNLESS(path->Dropped() && path->DbRefCount == 0);

    // Make sure to cleanup any leftover user attributes for this path
    for (auto& item : path->UserAttrs->Attrs) {
        const auto& name = item.first;
        if (IsLocalId(path->PathId)) {
            db.Table<Schema::UserAttributes>().Key(path->PathId.LocalPathId, name).Delete();
        } else {
            db.Table<Schema::MigratedUserAttributes>().Key(path->PathId.OwnerId, path->PathId.LocalPathId, name).Delete();
        }
    }

    // Defensively clean up any pending UserAttributesAlterData rows that may have been left
    // orphaned if the path was dropped while AlterUserAttributes was still in progress.
    // Normally DropNode() takes care of this, but PersistRemovePath is the final removal
    // point and must guarantee no dangling rows survive path deletion.
    PersistRemoveUserAttributesAlter(db, path);

    if (IsLocalId(path->PathId)) {
        db.Table<Schema::Paths>().Key(path->PathId.LocalPathId).Delete();
    } else {
        db.Table<Schema::MigratedPaths>().Key(path->PathId.OwnerId, path->PathId.LocalPathId).Delete();
    }
    PathsById.erase(path->PathId);

    auto itParent = PathsById.find(path->ParentPathId);
    Y_DEBUG_ABORT_UNLESS(itParent != PathsById.end());
    if (itParent != PathsById.end()) {
        itParent->second->RemoveChild(path->Name, path->PathId);
        // placeholders are never attached to their parent and never counted
        if (!path->IsOrphanPlaceholder) {
            Y_ABORT_UNLESS(itParent->second->AllChildrenCount > 0);
            --itParent->second->AllChildrenCount;
        }
    }

    // Release the parent ref last: the subdomain-cleanup trigger checks DbRefCount
    // and AllChildrenCount together, so the child's AllChildrenCount decrement must land first.
    if (path->ParentRefHeld) {
        DecrementPathDbRefCount(path->ParentPathId, "child path row");
        path->ParentRefHeld = false;
    }
}

void TSchemeShard::PersistPathDirAlterVersion(NIceDb::TNiceDb& db, const TPathElement::TPtr path) {
    if (path->PathId.OwnerId == TabletID()) {
        db.Table<Schema::Paths>().Key(path->PathId.LocalPathId).Update(
                NIceDb::TUpdate<Schema::Paths::DirAlterVersion>(path->DirAlterVersion));
    } else {
        db.Table<Schema::MigratedPaths>().Key(path->PathId.OwnerId, path->PathId.LocalPathId).Update(
            NIceDb::TUpdate<Schema::MigratedPaths::DirAlterVersion>(path->DirAlterVersion));
    }
}

template <typename PersistentTable>
void PersistSchemeLimitsImpl(NIceDb::TNiceDb& db, const TPathId& pathId, const TSubDomainInfo& subDomain) {
    const auto& limits = subDomain.GetSchemeLimits();

    db.Table<PersistentTable>().Key(pathId.LocalPathId).Update(
        NIceDb::TUpdate<typename PersistentTable::DepthLimit>(limits.MaxDepth),
        NIceDb::TUpdate<typename PersistentTable::PathsLimit>(limits.MaxPaths),
        NIceDb::TUpdate<typename PersistentTable::ChildrenLimit>(limits.MaxChildrenInDir),
        NIceDb::TUpdate<typename PersistentTable::ShardsLimit>(limits.MaxShards),
        NIceDb::TUpdate<typename PersistentTable::PathShardsLimit>(limits.MaxShardsInPath),
        NIceDb::TUpdate<typename PersistentTable::TableColumnsLimit>(limits.MaxTableColumns),
        NIceDb::TUpdate<typename PersistentTable::TableColumnNameLengthLimit>(limits.MaxTableColumnNameLength),
        NIceDb::TUpdate<typename PersistentTable::TableKeyColumnsLimit>(limits.MaxTableKeyColumns),
        NIceDb::TUpdate<typename PersistentTable::TableIndicesLimit>(limits.MaxTableIndices),
        NIceDb::TUpdate<typename PersistentTable::AclByteSizeLimit>(limits.MaxAclBytesSize),
        NIceDb::TUpdate<typename PersistentTable::ConsistentCopyingTargetsLimit>(limits.MaxConsistentCopyTargets),
        NIceDb::TUpdate<typename PersistentTable::PathElementLength>(limits.MaxPathElementLength),
        NIceDb::TUpdate<typename PersistentTable::ExtraPathSymbolsAllowed>(limits.ExtraPathSymbolsAllowed),
        NIceDb::TUpdate<typename PersistentTable::PQPartitionsLimit>(limits.MaxPQPartitions),
        NIceDb::TUpdate<typename PersistentTable::TableCdcStreamsLimit>(limits.MaxTableCdcStreams),
        NIceDb::TUpdate<typename PersistentTable::ExportsLimit>(limits.MaxExports),
        NIceDb::TUpdate<typename PersistentTable::ImportsLimit>(limits.MaxImports),
        NIceDb::TUpdate<typename PersistentTable::ColumnTableColumnsLimit>(limits.MaxColumnTableColumns),
        NIceDb::TUpdate<typename PersistentTable::TiersLimit>(limits.MaxTiers)
    );
}

void TSchemeShard::PersistSchemeLimits(NIceDb::TNiceDb& db, const TPathId& pathId, const TSubDomainInfo& subDomain) {
    Y_ABORT_UNLESS(IsLocalId(pathId));
    PersistSchemeLimitsImpl<Schema::SubDomains>(db, pathId, subDomain);
}

void TSchemeShard::PersistSubDomainSchemeLimitsAlter(NIceDb::TNiceDb& db, const TPathId& pathId, const TSubDomainInfo& subDomain) {
    Y_ABORT_UNLESS(IsLocalId(pathId));
    PersistSchemeLimitsImpl<Schema::SubDomainsAlterData>(db, pathId, subDomain);
}

void TSchemeShard::PersistStoragePools(NIceDb::TNiceDb& db, const TPathId& pathId, const TSubDomainInfo& subDomain) {
    Y_ABORT_UNLESS(IsLocalId(pathId));

    for (auto pool: subDomain.GetStoragePools()) {
        db.Table<Schema::StoragePools>().Key(pathId.LocalPathId, pool.GetName(), pool.GetKind()).Update();
        db.Table<Schema::StoragePoolsAlterData>().Key(pathId.LocalPathId, pool.GetName(), pool.GetKind()).Delete();
    }
    db.Table<Schema::SubDomains>().Key(pathId.LocalPathId).Update(
        NIceDb::TUpdate<Schema::SubDomains::AlterVersion>(subDomain.GetVersion()));
}

void TSchemeShard::PersistInitState(NIceDb::TNiceDb& db) {
    db.Table<Schema::SysParams>().Key(Schema::SysParam_TenantInitState).Update(
        NIceDb::TUpdate<Schema::SysParams::Value>(ToString((ui64)InitState)));
}

void TSchemeShard::PersistStorageBillingTime(NIceDb::TNiceDb &db) {
    db.Table<Schema::SysParams>().Key(Schema::SysParam_ServerlessStorageLastBillTime).Update(
        NIceDb::TUpdate<Schema::SysParams::Value>(ToString(this->ServerlessStorageLastBillTime.Seconds())));
}

void TSchemeShard::PersistSubDomainAlter(NIceDb::TNiceDb& db, const TPathId& pathId, const TSubDomainInfo& subDomain) {
    Y_ABORT_UNLESS(IsLocalId(pathId));

    db.Table<Schema::SubDomainsAlterData>().Key(pathId.LocalPathId).Update(
                NIceDb::TUpdate<Schema::SubDomainsAlterData::AlterVersion>(subDomain.GetVersion()),
                NIceDb::TUpdate<Schema::SubDomainsAlterData::PlanResolution>(subDomain.GetPlanResolution()),
                NIceDb::TUpdate<Schema::SubDomainsAlterData::TimeCastBuckets>(subDomain.GetTCB()),
                NIceDb::TUpdate<Schema::SubDomainsAlterData::ResourcesDomainOwnerPathId>(subDomain.GetResourcesDomainId().OwnerId),
                NIceDb::TUpdate<Schema::SubDomainsAlterData::ResourcesDomainLocalPathId>(subDomain.GetResourcesDomainId().LocalPathId),
                NIceDb::TUpdate<Schema::SubDomainsAlterData::SharedHiveId>(subDomain.GetSharedHive()));

    if (subDomain.GetDeclaredSchemeQuotas()) {
        TString declaredSchemeQuotas;
        Y_ABORT_UNLESS(subDomain.GetDeclaredSchemeQuotas()->SerializeToString(&declaredSchemeQuotas));
        db.Table<Schema::SubDomainsAlterData>().Key(pathId.LocalPathId).Update(
                NIceDb::TUpdate<Schema::SubDomainsAlterData::DeclaredSchemeQuotas>(declaredSchemeQuotas));
    } else {
        db.Table<Schema::SubDomainsAlterData>().Key(pathId.LocalPathId).Update(
                NIceDb::TNull<Schema::SubDomainsAlterData::DeclaredSchemeQuotas>());
    }

    if (const auto& databaseQuotas = subDomain.GetDatabaseQuotas()) {
        TString serialized;
        Y_ABORT_UNLESS(databaseQuotas->SerializeToString(&serialized));
        db.Table<Schema::SubDomainsAlterData>().Key(pathId.LocalPathId).Update(
                NIceDb::TUpdate<Schema::SubDomainsAlterData::DatabaseQuotas>(serialized));
    } else {
        db.Table<Schema::SubDomainsAlterData>().Key(pathId.LocalPathId).Update(
                NIceDb::TNull<Schema::SubDomainsAlterData::DatabaseQuotas>());
    }

    if (subDomain.GetTenantSchemeShardID()) {
        // Scheme limits protect SchemeShard tablets from overload.
        // Regular (non-external) subdomains use the root SchemeShard and its limits,
        // so they don't need to persist their scheme limits.
        PersistSubDomainSchemeLimitsAlter(db, pathId, subDomain);
    }
    PersistSubDomainAuditSettingsAlter(db, pathId, subDomain);
    PersistSubDomainServerlessComputeResourcesModeAlter(db, pathId, subDomain);
    PersistSubDomainTablesMetricsLevelAlter(db, pathId, subDomain);

    for (auto shardIdx: subDomain.GetPrivateShards()) {
        db.Table<Schema::SubDomainShardsAlterData>().Key(pathId.LocalPathId, shardIdx.GetLocalId()).Update();
    }

    for (auto pool: subDomain.GetStoragePools()) {
        db.Table<Schema::StoragePoolsAlterData>().Key(pathId.LocalPathId, pool.GetName(), pool.GetKind()).Update();
    }
}

void TSchemeShard::PersistDeleteSubDomainAlter(NIceDb::TNiceDb& db, const TPathId& pathId, const TSubDomainInfo& alterDomain) {
    Y_ABORT_UNLESS(IsLocalId(pathId));

    db.Table<Schema::SubDomainsAlterData>().Key(pathId.LocalPathId).Delete();

    for (auto shardIdx: alterDomain.GetPrivateShards()) {
        db.Table<Schema::SubDomainShardsAlterData>().Key(pathId.LocalPathId, shardIdx.GetLocalId()).Delete();
    }

    for (auto pool: alterDomain.GetStoragePools()) {
        db.Table<Schema::StoragePoolsAlterData>().Key(pathId.LocalPathId, pool.GetName(), pool.GetKind()).Delete();
    }
}

void TSchemeShard::PersistSubDomainVersion(NIceDb::TNiceDb& db, const TPathId& pathId, const TSubDomainInfo& subDomain) {
    Y_ABORT_UNLESS(IsLocalId(pathId));

    db.Table<Schema::SubDomains>().Key(pathId.LocalPathId).Update(
        NIceDb::TUpdate<Schema::SubDomains::AlterVersion>(subDomain.GetVersion()));
}

void TSchemeShard::PersistSubDomainSecurityStateVersion(NIceDb::TNiceDb& db, const TPathId& pathId, const TSubDomainInfo& subDomain) {
    Y_ABORT_UNLESS(IsLocalId(pathId));

    db.Table<Schema::SubDomains>()
        .Key(pathId.LocalPathId)
        .Update<Schema::SubDomains::SecurityStateVersion>(subDomain.GetSecurityStateVersion());
}

void TSchemeShard::PersistSubDomainPrivateShards(NIceDb::TNiceDb& db, const TPathId& pathId, const TSubDomainInfo& subDomain) {
    Y_ABORT_UNLESS(IsLocalId(pathId));

    for (auto shardIdx: subDomain.GetPrivateShards()) {
        db.Table<Schema::SubDomainShards>().Key(pathId.LocalPathId, shardIdx.GetLocalId()).Update();
    }
}

void TSchemeShard::PersistSubDomain(NIceDb::TNiceDb& db, const TPathId& pathId, const TSubDomainInfo& subDomain) {
    Y_ABORT_UNLESS(IsLocalId(pathId));

    db.Table<Schema::SubDomains>().Key(pathId.LocalPathId).Update(
        NIceDb::TUpdate<Schema::SubDomains::AlterVersion>(subDomain.GetVersion()),
        NIceDb::TUpdate<Schema::SubDomains::PlanResolution>(subDomain.GetPlanResolution()),
        NIceDb::TUpdate<Schema::SubDomains::TimeCastBuckets>(subDomain.GetTCB()),
        NIceDb::TUpdate<Schema::SubDomains::ResourcesDomainOwnerPathId>(subDomain.GetResourcesDomainId().OwnerId),
        NIceDb::TUpdate<Schema::SubDomains::ResourcesDomainLocalPathId>(subDomain.GetResourcesDomainId().LocalPathId),
        NIceDb::TUpdate<Schema::SubDomains::SharedHiveId>(subDomain.GetSharedHive()));

    PersistSubDomainDeclaredSchemeQuotas(db, pathId, subDomain);
    PersistSubDomainDatabaseQuotas(db, pathId, subDomain);
    if (subDomain.GetTenantSchemeShardID()) {
        // Scheme limits protect SchemeShard tablets from overload.
        // Regular (non-external) subdomains use the root SchemeShard and its limits,
        // so they don't need to persist their scheme limits.
        PersistSchemeLimits(db, pathId, subDomain);
    }
    PersistSubDomainState(db, pathId, subDomain);

    PersistSubDomainAuditSettings(db, pathId, subDomain);
    PersistSubDomainServerlessComputeResourcesMode(db, pathId, subDomain);
    PersistSubDomainTablesMetricsLevel(db, pathId, subDomain);
    // The sidecar is not persisted here: the only writer is the DevUI
    // ChangeDatabaseSettings action, and no scheme op carries it.

    db.Table<Schema::SubDomainsAlterData>().Key(pathId.LocalPathId).Delete();

    for (auto shardIdx: subDomain.GetPrivateShards()) {
        db.Table<Schema::SubDomainShards>().Key(pathId.LocalPathId, shardIdx.GetLocalId()).Update();
        db.Table<Schema::SubDomainShardsAlterData>().Key(pathId.LocalPathId, shardIdx.GetLocalId()).Delete();
    }

    PersistStoragePools(db, pathId, subDomain);
}

void TSchemeShard::PersistSubDomainDeclaredSchemeQuotas(NIceDb::TNiceDb& db, const TPathId& pathId, const TSubDomainInfo& subDomain) {
    Y_ABORT_UNLESS(IsLocalId(pathId));

    if (subDomain.GetDeclaredSchemeQuotas()) {
        TString declaredSchemeQuotas;
        Y_ABORT_UNLESS(subDomain.GetDeclaredSchemeQuotas()->SerializeToString(&declaredSchemeQuotas));
        db.Table<Schema::SubDomains>().Key(pathId.LocalPathId).Update(
                NIceDb::TUpdate<Schema::SubDomains::DeclaredSchemeQuotas>(declaredSchemeQuotas));
    } else {
        db.Table<Schema::SubDomains>().Key(pathId.LocalPathId).Update(
                NIceDb::TNull<Schema::SubDomains::DeclaredSchemeQuotas>());
    }
}

void TSchemeShard::PersistSubDomainDatabaseQuotas(NIceDb::TNiceDb& db, const TPathId& pathId, const TSubDomainInfo& subDomain) {
    Y_ABORT_UNLESS(IsLocalId(pathId));

    if (const auto& databaseQuotas = subDomain.GetDatabaseQuotas()) {
        TString serialized;
        Y_ABORT_UNLESS(databaseQuotas->SerializeToString(&serialized));
        db.Table<Schema::SubDomains>().Key(pathId.LocalPathId).Update(
                NIceDb::TUpdate<Schema::SubDomains::DatabaseQuotas>(serialized));
    } else {
        db.Table<Schema::SubDomains>().Key(pathId.LocalPathId).Update(
                NIceDb::TNull<Schema::SubDomains::DatabaseQuotas>());
    }
}

void TSchemeShard::PersistSubDomainState(NIceDb::TNiceDb& db, const TPathId& pathId, const TSubDomainInfo& subDomain) {
    Y_ABORT_UNLESS(IsLocalId(pathId));

    db.Table<Schema::SubDomains>().Key(pathId.LocalPathId).Update(
            NIceDb::TUpdate<Schema::SubDomains::StateVersion>(subDomain.GetDomainStateVersion()),
            NIceDb::TUpdate<Schema::SubDomains::DiskQuotaExceeded>(subDomain.GetDiskQuotaExceeded()),
            NIceDb::TUpdate<Schema::SubDomains::SmallBlobsQuotaExceeded>(subDomain.GetSmallBlobsQuotaExceeded()),
            NIceDb::TUpdate<Schema::SubDomains::StorageSpaceExhausted>(subDomain.GetStorageSpaceExhausted()),
            NIceDb::TUpdate<Schema::SubDomains::SeparateStorageSpaceErrors>(subDomain.GetSeparateStorageSpaceErrors()));
}

void TSchemeShard::PersistSubDomainSchemeQuotas(NIceDb::TNiceDb& db, const TPathId& pathId, const TSubDomainInfo& subDomain) {
    Y_ABORT_UNLESS(IsLocalId(pathId));

    const auto& quotas = subDomain.GetSchemeQuotas();

    ui64 idx = 0;
    for (const auto& quota : quotas) {
        if (quota.Dirty) {
            db.Table<Schema::SubDomainSchemeQuotas>().Key(pathId.LocalPathId, idx).Update(
                NIceDb::TUpdate<Schema::SubDomainSchemeQuotas::BucketSize>(quota.BucketSize),
                NIceDb::TUpdate<Schema::SubDomainSchemeQuotas::BucketDurationUs>(quota.BucketDuration.MicroSeconds()),
                NIceDb::TUpdate<Schema::SubDomainSchemeQuotas::Available>(quota.Available),
                NIceDb::TUpdate<Schema::SubDomainSchemeQuotas::LastUpdateUs>(quota.LastUpdate.MicroSeconds()));
            quota.Dirty = false;
        }
        ++idx;
    }

    while (idx < quotas.LastKnownSize) {
        db.Table<Schema::SubDomainSchemeQuotas>().Key(pathId.LocalPathId, idx).Delete();
        ++idx;
    }
    quotas.LastKnownSize = quotas.size();
}

void TSchemeShard::PersistRemoveSubDomain(NIceDb::TNiceDb& db, const TPathId& pathId) {
    Y_ABORT_UNLESS(IsLocalId(pathId));

    auto it = SubDomains.find(pathId);
    if (it != SubDomains.end()) {
        TSubDomainInfo::TPtr subDomain = it->second;

        if (subDomain->GetAlter()) {
            PersistDeleteSubDomainAlter(db, pathId, *subDomain->GetAlter());
        }

        for (auto shardIdx: subDomain->GetPrivateShards()) {
            db.Table<Schema::SubDomainShards>().Key(pathId.LocalPathId, shardIdx.GetLocalId()).Delete();
        }

        const auto& quotas = subDomain->GetSchemeQuotas();
        for (ui64 idx = 0; idx < Max(quotas.size(), quotas.LastKnownSize); ++idx) {
            db.Table<Schema::SubDomainSchemeQuotas>().Key(pathId.LocalPathId, idx).Delete();
        }

        for (const auto& pool : subDomain->GetStoragePools()) {
            db.Table<Schema::StoragePools>().Key(pathId.LocalPathId, pool.GetName(), pool.GetKind()).Delete();
        }

        if (RootShredManager && RootShredManager->Remove(pathId)) {
            db.Table<Schema::ShredGenerations>().Key(RootShredManager->GetGeneration()).Update<Schema::ShredGenerations::Status>(RootShredManager->GetStatus());
            db.Table<Schema::WaitingShredTenants>().Key(pathId.OwnerId, pathId.LocalPathId).Delete();
        }

        subDomain->ApplyStorageSpaceState(false, false, this); // keep the counter right, as nothing will clear it now

        db.Table<Schema::SubDomains>().Key(pathId.LocalPathId).Delete();
        SubDomains.erase(pathId);
        UpdateDatabaseSpaceSubscriptions();
    }
}

template <class Table>
void PersistSubDomainAuditSettingsImpl(NIceDb::TNiceDb& db, const TPathId& pathId, const TSubDomainInfo::TMaybeAuditSettings& value) {
    using Field = typename Table::AuditSettings;
    if (value) {
        TString serialized;
        Y_ABORT_UNLESS(value->SerializeToString(&serialized));
        db.Table<Table>().Key(pathId.LocalPathId).Update(NIceDb::TUpdate<Field>(serialized));
    } else {
        db.Table<Table>().Key(pathId.LocalPathId).template UpdateToNull<Field>();
    }
}

void TSchemeShard::PersistSubDomainAuditSettings(NIceDb::TNiceDb& db, const TPathId& pathId, const TSubDomainInfo& subDomain) {
    PersistSubDomainAuditSettingsImpl<Schema::SubDomains>(db, pathId, subDomain.GetAuditSettings());
}

void TSchemeShard::PersistSubDomainAuditSettingsAlter(NIceDb::TNiceDb& db, const TPathId& pathId, const TSubDomainInfo& subDomain) {
    PersistSubDomainAuditSettingsImpl<Schema::SubDomainsAlterData>(db, pathId, subDomain.GetAuditSettings());
}

template <class Table>
void PersistSubDomainServerlessComputeResourcesModeImpl(NIceDb::TNiceDb& db, const TPathId& pathId,
                                                        const TMaybeServerlessComputeResourcesMode& value) {
    using Field = typename Table::ServerlessComputeResourcesMode;
    if (value) {
        db.Table<Table>().Key(pathId.LocalPathId).Update(NIceDb::TUpdate<Field>(*value));
    }
}

void TSchemeShard::PersistSubDomainServerlessComputeResourcesMode(NIceDb::TNiceDb& db, const TPathId& pathId,
                                                                  const TSubDomainInfo& subDomain) {
    const auto& serverlessComputeResourcesMode = subDomain.GetServerlessComputeResourcesMode();
    PersistSubDomainServerlessComputeResourcesModeImpl<Schema::SubDomains>(db, pathId, serverlessComputeResourcesMode);
}

void TSchemeShard::PersistSubDomainServerlessComputeResourcesModeAlter(NIceDb::TNiceDb& db, const TPathId& pathId,
                                                                       const TSubDomainInfo& subDomain) {
    const auto& serverlessComputeResourcesMode = subDomain.GetServerlessComputeResourcesMode();
    PersistSubDomainServerlessComputeResourcesModeImpl<Schema::SubDomainsAlterData>(db, pathId, serverlessComputeResourcesMode);
}

template <class Table>
void PersistSubDomainTablesMetricsLevelImpl(NIceDb::TNiceDb& db, const TPathId& pathId, ETablesMetricsLevel value) {
    using Field = typename Table::TablesMetricsLevel;
    db.Table<Table>().Key(pathId.LocalPathId).Update(NIceDb::TUpdate<Field>(value));
}

void TSchemeShard::PersistSubDomainTablesMetricsLevel(NIceDb::TNiceDb& db, const TPathId& pathId,
                                                      const TSubDomainInfo& subDomain) {
    PersistSubDomainTablesMetricsLevelImpl<Schema::SubDomains>(db, pathId, subDomain.GetTablesMetricsLevel());
}

void TSchemeShard::PersistSubDomainTablesMetricsLevelAlter(NIceDb::TNiceDb& db, const TPathId& pathId,
                                                           const TSubDomainInfo& subDomain) {
    PersistSubDomainTablesMetricsLevelImpl<Schema::SubDomainsAlterData>(db, pathId, subDomain.GetTablesMetricsLevel());
}

template <class Table>
static void PersistSubDomainDatabaseSettingsImpl(NIceDb::TNiceDb& db, const TPathId& pathId, const NKikimrDatabaseSettings::TDatabaseSettings& value) {
    using Field = typename Table::DatabaseSettings;
    if (value.ByteSizeLong()) {
        TString serialized;
        Y_ABORT_UNLESS(value.SerializeToString(&serialized));
        db.Table<Table>().Key(pathId.LocalPathId).Update(NIceDb::TUpdate<Field>(serialized));
    } else {
        db.Table<Table>().Key(pathId.LocalPathId).template UpdateToNull<Field>();
    }
}

void TSchemeShard::PersistSubDomainDatabaseSettings(NIceDb::TNiceDb& db, const TPathId& pathId, const TSubDomainInfo& subDomain) {
    PersistSubDomainDatabaseSettingsImpl<Schema::SubDomains>(db, pathId, subDomain.GetDatabaseSettings());
}

void TSchemeShard::PersistACL(NIceDb::TNiceDb& db, const TPathElement::TPtr path) {
    if (path->PathId.OwnerId == TabletID()) {
        db.Table<Schema::Paths>().Key(path->PathId.LocalPathId).Update(
                NIceDb::TUpdate<Schema::Paths::ACL>(path->ACL),
                NIceDb::TUpdate<Schema::Paths::ACLVersion>(path->ACLVersion));
    } else {
        db.Table<Schema::MigratedPaths>().Key(path->PathId.OwnerId, path->PathId.LocalPathId).Update(
            NIceDb::TUpdate<Schema::MigratedPaths::ACL>(path->ACL),
            NIceDb::TUpdate<Schema::MigratedPaths::ACLVersion>(path->ACLVersion));
    }
}


void TSchemeShard::PersistOwner(NIceDb::TNiceDb& db, const TPathElement::TPtr path) {
    if (path->PathId.OwnerId == TabletID()) {
        db.Table<Schema::Paths>().Key(path->PathId.LocalPathId).Update(
            NIceDb::TUpdate<Schema::Paths::Owner>(path->Owner));
    } else {
        db.Table<Schema::MigratedPaths>().Key(path->PathId.OwnerId, path->PathId.LocalPathId).Update(
            NIceDb::TUpdate<Schema::MigratedPaths::Owner>(path->Owner));
    }
}

void TSchemeShard::PersistCreateTxId(NIceDb::TNiceDb& db, const TPathId pathId, TTxId txId) {
    Y_ABORT_UNLESS(IsLocalId(pathId));

    db.Table<Schema::Paths>().Key(pathId.LocalPathId).Update(
                NIceDb::TUpdate<Schema::Paths::CreateTxId>(txId));
}

void TSchemeShard::PersistCreateStep(NIceDb::TNiceDb& db, const TPathId pathId, TStepId step) {
    Y_ABORT_UNLESS(IsLocalId(pathId));

    // CreateTxId is saved in PersistPath
    db.Table<Schema::Paths>().Key(pathId.LocalPathId).Update(
                NIceDb::TUpdate<Schema::Paths::StepCreated>(step));
}

void TSchemeShard::PersistSnapshotTable(NIceDb::TNiceDb& db, const TTxId snapshotId, const TPathId tableId) {
    db.Table<Schema::SnapshotTables>().Key(snapshotId, tableId.OwnerId, tableId.LocalPathId).Update();
}

void TSchemeShard::PersistSnapshotStepId(NIceDb::TNiceDb& db, const TTxId snapshotId, const TStepId stepId) {
    db.Table<Schema::SnapshotSteps>().Key(snapshotId).Update(NIceDb::TUpdate<Schema::SnapshotSteps::StepId>(stepId));
}

void TSchemeShard::PersistDropSnapshot(NIceDb::TNiceDb& db, const TTxId snapshotId, const TPathId tableId) {
    db.Table<Schema::SnapshotTables>().Key(snapshotId, tableId.OwnerId, tableId.LocalPathId).Delete();
    db.Table<Schema::SnapshotSteps>().Key(snapshotId).Delete();
}

void TSchemeShard::PersistLongLock(NIceDb::TNiceDb &db, const TTxId lockId, const TPathId pathId) {
    db.Table<Schema::LongLocks>().Key(pathId.OwnerId, pathId.LocalPathId).Update(
        NIceDb::TUpdate<Schema::LongLocks::LockId>(lockId));
}

void TSchemeShard::PersistUnLock(NIceDb::TNiceDb& db, const TPathId pathId) {
    db.Table<Schema::LongLocks>().Key(pathId.OwnerId, pathId.LocalPathId).Delete();
}

void TSchemeShard::PersistDropStep(NIceDb::TNiceDb& db, const TPathId pathId, TStepId step, TOperationId opId) {
    Y_ABORT_UNLESS(step, "Drop step must be valid (not 0)");
    if (pathId.OwnerId == TabletID()) {
        db.Table<Schema::Paths>().Key(pathId.LocalPathId).Update(
                NIceDb::TUpdate<Schema::Paths::StepDropped>(step),
                NIceDb::TUpdate<Schema::Paths::DropTxId>(opId.GetTxId()));
    } else {
        db.Table<Schema::MigratedPaths>().Key(pathId.OwnerId, pathId.LocalPathId).Update(
                NIceDb::TUpdate<Schema::MigratedPaths::StepDropped>(step),
                NIceDb::TUpdate<Schema::MigratedPaths::DropTxId>(opId.GetTxId()));
    }
}

void TSchemeShard::PersistTxState(NIceDb::TNiceDb& db, const TOperationId opId) {
    Y_ABORT_UNLESS(TxInFlight.contains(opId));
    TTxState& txState = TxInFlight.at(opId);

    Y_ABORT_UNLESS(txState.TxType != TTxState::TxInvalid);
    Y_ABORT_UNLESS(txState.State != TTxState::Invalid);
    TString extraData;
    if (txState.TxType == TTxState::TxDropReplication || txState.TxType == TTxState::TxDropReplicationCascade) {
        if (txState.ReplicationSourceCleanup != NKikimrReplication::SOURCE_CLEANUP_POLICY_DROP) {
            NKikimrSchemeOp::TDrop drop;
            drop.SetReplicationSourceCleanup(txState.ReplicationSourceCleanup);
            Y_ABORT_UNLESS(drop.SerializeToString(&extraData));
        }
    } else if (txState.TxType == TTxState::TxSplitTablePartition || txState.TxType == TTxState::TxMergeTablePartition) {
        Y_ABORT_UNLESS(txState.SplitDescription, "Split Tx must have non-empty split description");
        bool serializeRes = txState.SplitDescription->SerializeToString(&extraData);
        Y_ABORT_UNLESS(serializeRes);
    } else if (txState.TxType == TTxState::TxFinalizeBuildIndex) {
        if (txState.BuildIndexOutcome) {
            bool serializeRes = txState.BuildIndexOutcome->SerializeToString(&extraData);
            Y_ABORT_UNLESS(serializeRes);
        }
    } else if (txState.TxType == TTxState::TxAlterTable) {
        TPathId pathId = txState.TargetPathId;

        Y_VERIFY_S(PathsById.contains(pathId), "Path id " << pathId << " doesn't exist");
        Y_VERIFY_S(PathsById.at(pathId)->IsTable(), "Path id " << pathId << " is not a table");
        Y_VERIFY_S(Tables.FindPtr(pathId), "Table " << pathId << " doesn't exist");

        TTableInfo::TPtr tableInfo = Tables.at(pathId);
        extraData = tableInfo->SerializeAlterExtraData();
    } else if (txState.TxType == TTxState::TxCopyTable || txState.TxType == TTxState::TxReadOnlyCopyColumnTable) {
        NKikimrSchemeOp::TGenericTxInFlyExtraData proto;
        txState.CdcPathId.ToProto(proto.MutableTxCopyTableExtraData()->MutableCdcPathId());
        if (txState.TargetPathTargetState) {
            proto.MutableTxCopyTableExtraData()->SetTargetPathTargetState(*txState.TargetPathTargetState);
        }
        bool serializeRes = proto.SerializeToString(&extraData);
        Y_ABORT_UNLESS(serializeRes);
    } else if (txState.TxType == TTxState::TxChangePathState) {
        if (txState.TargetPathTargetState) {
            NKikimrSchemeOp::TGenericTxInFlyExtraData proto;
            proto.MutableTxCopyTableExtraData()->SetTargetPathTargetState(*txState.TargetPathTargetState);
            bool serializeRes = proto.SerializeToString(&extraData);
            Y_ABORT_UNLESS(serializeRes);
        }
    }  else if (txState.TxType == TTxState::TxRotateCdcStreamAtTable) {
        NKikimrSchemeOp::TGenericTxInFlyExtraData proto;
        txState.CdcPathId.ToProto(proto.MutableTxCopyTableExtraData()->MutableCdcPathId());
        bool serializeRes = proto.SerializeToString(&extraData);
        Y_ABORT_UNLESS(serializeRes);
    } else if (txState.TxType == TTxState::TxCreateCdcStreamAtTable ||
               txState.TxType == TTxState::TxCreateCdcStreamAtTableWithInitialScan ||
               txState.TxType == TTxState::TxAlterCdcStreamAtTable ||
               txState.TxType == TTxState::TxAlterCdcStreamAtTableDropSnapshot ||
               txState.TxType == TTxState::TxDropCdcStreamAtTable ||
               txState.TxType == TTxState::TxDropCdcStreamAtTableDropSnapshot) {
        NKikimrSchemeOp::TGenericTxInFlyExtraData proto;
        txState.CdcPathId.ToProto(proto.MutableTxCopyTableExtraData()->MutableCdcPathId());
        bool serializeRes = proto.SerializeToString(&extraData);
        Y_ABORT_UNLESS(serializeRes);
    }

    db.Table<Schema::TxInFlightV2>().Key(opId.GetTxId(), opId.GetSubTxId()).Update(
                NIceDb::TUpdate<Schema::TxInFlightV2::TxType>((ui8)txState.TxType),
                NIceDb::TUpdate<Schema::TxInFlightV2::TargetPathId>(txState.TargetPathId.LocalPathId),
                NIceDb::TUpdate<Schema::TxInFlightV2::State>(txState.State),
                NIceDb::TUpdate<Schema::TxInFlightV2::MinStep>(txState.MinStep),
                NIceDb::TUpdate<Schema::TxInFlightV2::ExtraBytes>(extraData),
                NIceDb::TUpdate<Schema::TxInFlightV2::StartTime>(txState.StartTime.GetValue()),
                NIceDb::TUpdate<Schema::TxInFlightV2::TargetOwnerPathId>(txState.TargetPathId.OwnerId),
                NIceDb::TUpdate<Schema::TxInFlightV2::BuildIndexId>(txState.BuildIndexId),
                NIceDb::TUpdate<Schema::TxInFlightV2::SourceLocalPathId>(txState.SourcePathId.LocalPathId),
                NIceDb::TUpdate<Schema::TxInFlightV2::SourceOwnerId>(txState.SourcePathId.OwnerId),
                NIceDb::TUpdate<Schema::TxInFlightV2::NeedUpdateObject>(txState.NeedUpdateObject),
                NIceDb::TUpdate<Schema::TxInFlightV2::NeedSyncHive>(txState.NeedSyncHive),
                NIceDb::TUpdate<Schema::TxInFlightV2::LoadSplitLineage>(txState.LoadSplitLineage)
                );

    for (const auto& shardOp : txState.Shards) {
        PersistUpdateTxShard(db, opId, shardOp.Idx, shardOp.Operation);
    }
}

void TSchemeShard::PersistTxMinStep(NIceDb::TNiceDb& db, const TOperationId opId, TStepId minStep) {
    db.Table<Schema::TxInFlightV2>().Key(opId.GetTxId(), opId.GetSubTxId()).Update(
                NIceDb::TUpdate<Schema::TxInFlightV2::MinStep>(minStep)
                );
}

void TSchemeShard::ChangeTxState(NIceDb::TNiceDb& db, const TOperationId opId, TTxState::ETxState newState) {
    Y_VERIFY_S(FindTx(opId),
               "Unknown TxId " << opId.GetTxId()
                               << " PartId " << opId.GetSubTxId());
    Y_ABORT_UNLESS(FindTx(opId)->State != TTxState::Invalid);

    const auto& ctx = TActivationContext::AsActorContext();

    YDB_LOG_INFO_CTX(ctx, "Change state for txid",
        {"txId", opId},
        {"from", NKikimr::NSchemeShard::TxStateName(TxInFlight[opId].State)},
        {"to", NKikimr::NSchemeShard::TxStateName(newState)},
    );

    FindTx(opId)->State = newState;
    db.Table<Schema::TxInFlightV2>().Key(opId.GetTxId(), opId.GetSubTxId()).Update(
        NIceDb::TUpdate<Schema::TxInFlightV2::State>(newState));
}

void TSchemeShard::PersistCancelTx(NIceDb::TNiceDb &db, const TOperationId opId, const TTxState &txState) {
    Y_ABORT_UNLESS(txState.TxType == TTxState::TxBackup || txState.TxType == TTxState::TxRestore);

    db.Table<Schema::TxInFlightV2>().Key(opId.GetTxId(), opId.GetSubTxId()).Update(
        NIceDb::TUpdate<Schema::TxInFlightV2::CancelBackup>(txState.Cancel));
}

void TSchemeShard::PersistTxPlanStep(NIceDb::TNiceDb &db, TOperationId opId, TStepId step) {
    db.Table<Schema::TxInFlightV2>().Key(opId.GetTxId(), opId.GetSubTxId()).Update(
        NIceDb::TUpdate<Schema::TxInFlightV2::PlanStep>(step));
}

void TSchemeShard::PersistRemoveTx(NIceDb::TNiceDb& db, const TOperationId opId, const TTxState& txState) {
    db.Table<Schema::TxInFlightV2>().Key(opId.GetTxId(), opId.GetSubTxId()).Delete();
    for (const auto& shardOp : txState.Shards) {
        PersistRemoveTxShard(db, opId, shardOp.Idx);
    }
}

void TSchemeShard::PersistTable(NIceDb::TNiceDb& db, const TPathId tableId) {
    Y_ABORT_UNLESS(Tables.contains(tableId));
    const TTableInfo::TPtr tableInfo = Tables.at(tableId);

    PersistTableAltered(db, tableId, tableInfo);
    PersistTablePartitioning(db, tableId, tableInfo);
}

void TSchemeShard::PersistChannelsBinding(NIceDb::TNiceDb& db, const TShardIdx shardId, const TChannelsBindings& bindedChannels) {
    for (ui32 channelId = 0; channelId < bindedChannels.size(); ++channelId) {
        const auto& bind = bindedChannels[channelId];
        if (IsLocalId(shardId)) {
            db.Table<Schema::ChannelsBinding>().Key(shardId.GetLocalId(), channelId).Update(
                    NIceDb::TUpdate<Schema::ChannelsBinding::PoolName>(bind.GetStoragePoolName()),
                    NIceDb::TUpdate<Schema::ChannelsBinding::Binding>(bind.SerializeAsString()));
        } else {
            db.Table<Schema::MigratedChannelsBinding>().Key(shardId.GetOwnerId(), shardId.GetLocalId(), channelId).Update(
                NIceDb::TUpdate<Schema::MigratedChannelsBinding::PoolName>(bind.GetStoragePoolName()),
                NIceDb::TUpdate<Schema::MigratedChannelsBinding::Binding>(bind.SerializeAsString()));
        }
    }
}

void TSchemeShard::PersistTablePartitioningVersion(NIceDb::TNiceDb& db, const TPathId pathId, const TTableInfo::TPtr tableInfo) {
    if (IsLocalId(pathId)) {
        db.Table<Schema::Tables>().Key(pathId.LocalPathId).Update(
            NIceDb::TUpdate<Schema::Tables::PartitioningVersion>(++tableInfo->PartitioningVersion));
    } else {
        db.Table<Schema::MigratedTables>().Key(pathId.OwnerId, pathId.LocalPathId).Update(
            NIceDb::TUpdate<Schema::MigratedTables::PartitioningVersion>(++tableInfo->PartitioningVersion));
    }
}

void TSchemeShard::PersistTablePartitioning(NIceDb::TNiceDb& db, const TPathId pathId, const TTableInfo::TPtr tableInfo, ui64 startIdx) {
    for (ui64 pi = startIdx; pi < tableInfo->GetPartitions().size(); ++pi) {
        const auto* partition = tableInfo->GetPartitions()[pi];
        if (tableInfo->PartitionsInShardIdxFormat) {
            db.Table<Schema::TablePartitionsByShardIdx>()
                .Key(pathId.OwnerId, pathId.LocalPathId,
                     partition->ShardIdx.GetOwnerId(), partition->ShardIdx.GetLocalId())
                .Update(
                    NIceDb::TUpdate<Schema::TablePartitionsByShardIdx::RangeEnd>(partition->EndOfRange),
                    NIceDb::TUpdate<Schema::TablePartitionsByShardIdx::LastCondErase>(partition->LastCondErase.GetValue()),
                    NIceDb::TUpdate<Schema::TablePartitionsByShardIdx::NextCondErase>(partition->NextCondErase.GetValue()));
        } else if (IsLocalId(pathId) && IsLocalId(partition->ShardIdx)) {
            db.Table<Schema::TablePartitions>().Key(pathId.LocalPathId, pi).Update(
                NIceDb::TUpdate<Schema::TablePartitions::RangeEnd>(partition->EndOfRange),
                NIceDb::TUpdate<Schema::TablePartitions::DatashardIdx>(partition->ShardIdx.GetLocalId()),
                NIceDb::TUpdate<Schema::TablePartitions::LastCondErase>(partition->LastCondErase.GetValue()),
                NIceDb::TUpdate<Schema::TablePartitions::NextCondErase>(partition->NextCondErase.GetValue()));
        } else {
            if (IsLocalId(pathId)) {
                // Incompatible change 1:
                // Store migrated shards of local tables in migrated table partitions
                // This change is incompatible with older versions because partitions
                // may no longer be in a single table and will require sorting at load time.
                BumpIncompatibleChanges(db, 1);
            }
            db.Table<Schema::MigratedTablePartitions>().Key(pathId.OwnerId, pathId.LocalPathId, pi).Update(
                NIceDb::TUpdate<Schema::MigratedTablePartitions::RangeEnd>(partition->EndOfRange),
                NIceDb::TUpdate<Schema::MigratedTablePartitions::OwnerShardIdx>(partition->ShardIdx.GetOwnerId()),
                NIceDb::TUpdate<Schema::MigratedTablePartitions::LocalShardIdx>(partition->ShardIdx.GetLocalId()),
                NIceDb::TUpdate<Schema::MigratedTablePartitions::LastCondErase>(partition->LastCondErase.GetValue()),
                NIceDb::TUpdate<Schema::MigratedTablePartitions::NextCondErase>(partition->NextCondErase.GetValue()));
        }
    }
    if (IsLocalId(pathId)) {
        db.Table<Schema::Tables>().Key(pathId.LocalPathId).Update(
            NIceDb::TUpdate<Schema::Tables::PartitioningVersion>(++tableInfo->PartitioningVersion));
    } else {
        db.Table<Schema::MigratedTables>().Key(pathId.OwnerId, pathId.LocalPathId).Update(
            NIceDb::TUpdate<Schema::MigratedTables::PartitioningVersion>(++tableInfo->PartitioningVersion));
    }
}

void TSchemeShard::PersistTablePartitioningDeletion(NIceDb::TNiceDb& db, const TPathId pathId, const TTableInfo::TPtr tableInfo, ui64 startIdx) {
    const auto& partitions = tableInfo->GetPartitions();
    for (ui64 pi = startIdx; pi < partitions.size(); ++pi) {
        if (tableInfo->PartitionsInShardIdxFormat) {
            const auto& partition = partitions[pi];
            db.Table<Schema::TablePartitionsByShardIdx>()
                .Key(pathId.OwnerId, pathId.LocalPathId,
                     partition->ShardIdx.GetOwnerId(), partition->ShardIdx.GetLocalId())
                .Delete();
            db.Table<Schema::TablePartitionStatsByShardIdx>()
                .Key(pathId.OwnerId, pathId.LocalPathId,
                     partition->ShardIdx.GetOwnerId(), partition->ShardIdx.GetLocalId())
                .Delete();
        } else {
            if (IsLocalId(pathId)) {
                db.Table<Schema::TablePartitions>().Key(pathId.LocalPathId, pi).Delete();
            }
            db.Table<Schema::MigratedTablePartitions>().Key(pathId.OwnerId, pathId.LocalPathId, pi).Delete();
        }
        db.Table<Schema::TablePartitionStats>().Key(pathId.OwnerId, pathId.LocalPathId, pi).Delete();
    }
}

void TSchemeShard::PersistTablePartitionCondErase(NIceDb::TNiceDb& db, const TPathId& pathId, const TTableShardInfo* partition, const TTableInfo::TPtr tableInfo) {
    const ui64 id = partition->Position;
    if (tableInfo->PartitionsInShardIdxFormat) {
        db.Table<Schema::TablePartitionsByShardIdx>()
            .Key(pathId.OwnerId, pathId.LocalPathId,
                 partition->ShardIdx.GetOwnerId(), partition->ShardIdx.GetLocalId())
            .Update(
                NIceDb::TUpdate<Schema::TablePartitionsByShardIdx::LastCondErase>(partition->LastCondErase.GetValue()),
                NIceDb::TUpdate<Schema::TablePartitionsByShardIdx::NextCondErase>(partition->NextCondErase.GetValue()));
    } else if (IsLocalId(pathId) && IsLocalId(partition->ShardIdx)) {
        db.Table<Schema::TablePartitions>().Key(pathId.LocalPathId, id).Update(
            NIceDb::TUpdate<Schema::TablePartitions::LastCondErase>(partition->LastCondErase.GetValue()),
            NIceDb::TUpdate<Schema::TablePartitions::NextCondErase>(partition->NextCondErase.GetValue()));
    } else {
        if (IsLocalId(pathId)) {
            // Incompatible change 1 (see above)
            BumpIncompatibleChanges(db, 1);
        }
        db.Table<Schema::MigratedTablePartitions>().Key(pathId.OwnerId, pathId.LocalPathId, id).Update(
            NIceDb::TUpdate<Schema::MigratedTablePartitions::LastCondErase>(partition->LastCondErase.GetValue()),
            NIceDb::TUpdate<Schema::MigratedTablePartitions::NextCondErase>(partition->NextCondErase.GetValue()));
    }
}

void TSchemeShard::PersistTablePartitioningByShardIdxDelete(NIceDb::TNiceDb& db, const TPathId pathId, const TTableInfo::TPtr tableInfo, const TVector<TShardIdx>& srcShardIdxs) {
    for (const TShardIdx& idx : srcShardIdxs) {
        db.Table<Schema::TablePartitionsByShardIdx>()
            .Key(pathId.OwnerId, pathId.LocalPathId, idx.GetOwnerId(), idx.GetLocalId())
            .Delete();
        db.Table<Schema::TablePartitionStatsByShardIdx>()
            .Key(pathId.OwnerId, pathId.LocalPathId, idx.GetOwnerId(), idx.GetLocalId())
            .Delete();
    }
    // TablePartitionStats is position-keyed: use Position for O(k) lookup.
    for (const TShardIdx& idx : srcShardIdxs) {
        const auto* p = tableInfo->GetPartitionStore().FindPtr(idx);
        Y_ABORT_UNLESS(p);
        db.Table<Schema::TablePartitionStats>()
            .Key(pathId.OwnerId, pathId.LocalPathId, p->Position)
            .Delete();
    }
}

void TSchemeShard::PersistTablePartitioningByShardIdxInsert(NIceDb::TNiceDb& db, const TPathId pathId, const TTableInfo::TPtr tableInfo, ui64 srcFirstIdx, ui64 kAdded) {
    const auto& partitions = tableInfo->GetPartitions();
    for (ui64 i = srcFirstIdx; i < srcFirstIdx + kAdded; ++i) {
        const auto* p = partitions[i];
        db.Table<Schema::TablePartitionsByShardIdx>()
            .Key(pathId.OwnerId, pathId.LocalPathId, p->ShardIdx.GetOwnerId(), p->ShardIdx.GetLocalId())
            .Update(
                NIceDb::TUpdate<Schema::TablePartitionsByShardIdx::RangeEnd>(p->EndOfRange),
                NIceDb::TUpdate<Schema::TablePartitionsByShardIdx::LastCondErase>(p->LastCondErase.GetValue()),
                NIceDb::TUpdate<Schema::TablePartitionsByShardIdx::NextCondErase>(p->NextCondErase.GetValue()));
        PersistTablePartitionStats(db, pathId, p->ShardIdx, tableInfo);
    }
}

void TSchemeShard::PersistTablePartitioningInFormat(NIceDb::TNiceDb& db, const TPathId pathId, const TTableInfo::TPtr tableInfo, bool shardIdxFormat) {
    Y_ABORT_UNLESS(tableInfo->PartitionsInShardIdxFormat != shardIdxFormat,
        "PersistTablePartitioningInFormat called when format already matches target"
    );

    const auto& partitions = tableInfo->GetPartitions();
    for (ui64 pi = 0; pi < partitions.size(); ++pi) {
        const auto* p = partitions[pi];

        if (shardIdxFormat) {
            // position -> shardidx
            db.Table<Schema::TablePartitionsByShardIdx>()
                .Key(pathId.OwnerId, pathId.LocalPathId, p->ShardIdx.GetOwnerId(), p->ShardIdx.GetLocalId())
                .Update(
                    NIceDb::TUpdate<Schema::TablePartitionsByShardIdx::RangeEnd>(p->EndOfRange),
                    NIceDb::TUpdate<Schema::TablePartitionsByShardIdx::LastCondErase>(p->LastCondErase.GetValue()),
                    NIceDb::TUpdate<Schema::TablePartitionsByShardIdx::NextCondErase>(p->NextCondErase.GetValue())
                );
            if (IsLocalId(pathId)) {
                db.Table<Schema::TablePartitions>().Key(pathId.LocalPathId, pi).Delete();
            }
            db.Table<Schema::MigratedTablePartitions>().Key(pathId.OwnerId, pathId.LocalPathId, pi).Delete();
            db.Table<Schema::TablePartitionStats>().Key(pathId.OwnerId, pathId.LocalPathId, pi).Delete();
        } else {
            // shardidx -> position
            if (IsLocalId(pathId) && IsLocalId(p->ShardIdx)) {
                db.Table<Schema::TablePartitions>().Key(pathId.LocalPathId, pi).Update(
                    NIceDb::TUpdate<Schema::TablePartitions::RangeEnd>(p->EndOfRange),
                    NIceDb::TUpdate<Schema::TablePartitions::DatashardIdx>(p->ShardIdx.GetLocalId()),
                    NIceDb::TUpdate<Schema::TablePartitions::LastCondErase>(p->LastCondErase.GetValue()),
                    NIceDb::TUpdate<Schema::TablePartitions::NextCondErase>(p->NextCondErase.GetValue())
                );
            } else {
                if (IsLocalId(pathId)) {
                    BumpIncompatibleChanges(db, 1);
                }
                db.Table<Schema::MigratedTablePartitions>().Key(pathId.OwnerId, pathId.LocalPathId, pi).Update(
                    NIceDb::TUpdate<Schema::MigratedTablePartitions::RangeEnd>(p->EndOfRange),
                    NIceDb::TUpdate<Schema::MigratedTablePartitions::OwnerShardIdx>(p->ShardIdx.GetOwnerId()),
                    NIceDb::TUpdate<Schema::MigratedTablePartitions::LocalShardIdx>(p->ShardIdx.GetLocalId()),
                    NIceDb::TUpdate<Schema::MigratedTablePartitions::LastCondErase>(p->LastCondErase.GetValue()),
                    NIceDb::TUpdate<Schema::MigratedTablePartitions::NextCondErase>(p->NextCondErase.GetValue())
                );
            }
            db.Table<Schema::TablePartitionsByShardIdx>()
                .Key(pathId.OwnerId, pathId.LocalPathId, p->ShardIdx.GetOwnerId(), p->ShardIdx.GetLocalId())
                .Delete();
            db.Table<Schema::TablePartitionStatsByShardIdx>()
                .Key(pathId.OwnerId, pathId.LocalPathId, p->ShardIdx.GetOwnerId(), p->ShardIdx.GetLocalId())
                .Delete();
        }
    }
}

TSchemeShard::EFormatSwitchStatus TSchemeShard::SwitchTablePartitionsFormat(NIceDb::TNiceDb& db, TPathId pathId, bool shardIdxFormat) {
    auto* tableInfoPtr = Tables.FindPtr(pathId);
    if (!tableInfoPtr) {
        return EFormatSwitchStatus::NotATable;
    }
    auto& tableInfo = *tableInfoPtr;
    if (tableInfo->PartitionsInShardIdxFormat == shardIdxFormat) {
        return EFormatSwitchStatus::AlreadyDone;
    }
    if (TPath::Init(pathId, this).IsUnderOperation()) {
        return EFormatSwitchStatus::Busy;
    }

    PersistTablePartitioningInFormat(db, pathId, tableInfo, shardIdxFormat);
    tableInfo->PartitionsInShardIdxFormat = shardIdxFormat;
    // Re-write stats rows in the new format (PersistAllTablePartitionStats is a
    // no-op when EnablePersistentPartitionStats is off).
    PersistAllTablePartitionStats(db, pathId, tableInfo, 0);

    auto prevFormatCounter = shardIdxFormat ? COUNTER_FORMAT_POSITION_TABLE_COUNT : COUNTER_FORMAT_SHARDIDX_TABLE_COUNT;
    auto nextFormatCounter = shardIdxFormat ? COUNTER_FORMAT_SHARDIDX_TABLE_COUNT : COUNTER_FORMAT_POSITION_TABLE_COUNT;

    TabletCounters->Simple()[prevFormatCounter].Sub(1);
    TabletCounters->Simple()[nextFormatCounter].Add(1);

    return EFormatSwitchStatus::Ok;
}

namespace {

// Both Schema::TablePartitionStats and Schema::TablePartitionStatsByShardIdx
// expose identically-named columns; templating on the table type lets us write
// the field block once.
template <typename T, typename TRow>
void WritePartitionStatsRow(TRow& row, const TPartitionStats& stats) {
    row.Update(
        NIceDb::TUpdate<typename T::SeqNoGeneration>(stats.SeqNo.Generation),
        NIceDb::TUpdate<typename T::SeqNoRound>(stats.SeqNo.Round),

        NIceDb::TUpdate<typename T::RowCount>(stats.RowCount),
        NIceDb::TUpdate<typename T::DataSize>(stats.DataSize),
        NIceDb::TUpdate<typename T::IndexSize>(stats.IndexSize),
        NIceDb::TUpdate<typename T::ByKeyFilterSize>(stats.ByKeyFilterSize),

        NIceDb::TUpdate<typename T::LastAccessTime>(stats.LastAccessTime.GetValue()),
        NIceDb::TUpdate<typename T::LastUpdateTime>(stats.LastUpdateTime.GetValue()),

        NIceDb::TUpdate<typename T::ImmediateTxCompleted>(stats.ImmediateTxCompleted),
        NIceDb::TUpdate<typename T::PlannedTxCompleted>(stats.PlannedTxCompleted),
        NIceDb::TUpdate<typename T::TxRejectedByOverload>(stats.TxRejectedByOverload),
        NIceDb::TUpdate<typename T::TxRejectedBySpace>(stats.TxRejectedBySpace),
        NIceDb::TUpdate<typename T::TxCompleteLag>(stats.TxCompleteLag.GetValue()),
        NIceDb::TUpdate<typename T::InFlightTxCount>(stats.InFlightTxCount),

        NIceDb::TUpdate<typename T::RowUpdates>(stats.RowUpdates),
        NIceDb::TUpdate<typename T::RowDeletes>(stats.RowDeletes),
        NIceDb::TUpdate<typename T::RowReads>(stats.RowReads),
        NIceDb::TUpdate<typename T::RangeReads>(stats.RangeReads),
        NIceDb::TUpdate<typename T::RangeReadRows>(stats.RangeReadRows),

        NIceDb::TUpdate<typename T::CPU>(stats.GetCurrentRawCpuUsage()),
        NIceDb::TUpdate<typename T::Memory>(stats.Memory),
        NIceDb::TUpdate<typename T::Network>(stats.Network),
        NIceDb::TUpdate<typename T::Storage>(stats.Storage),
        NIceDb::TUpdate<typename T::ReadThroughput>(stats.ReadThroughput),
        NIceDb::TUpdate<typename T::WriteThroughput>(stats.WriteThroughput),
        NIceDb::TUpdate<typename T::ReadIops>(stats.ReadIops),
        NIceDb::TUpdate<typename T::WriteIops>(stats.WriteIops),

        NIceDb::TUpdate<typename T::SearchHeight>(stats.SearchHeight),
        NIceDb::TUpdate<typename T::FullCompactionTs>(stats.FullCompactionTs),
        NIceDb::TUpdate<typename T::MemDataSize>(stats.MemDataSize),

        NIceDb::TUpdate<typename T::LocksAcquired>(stats.LocksAcquired),
        NIceDb::TUpdate<typename T::LocksWholeShard>(stats.LocksWholeShard),
        NIceDb::TUpdate<typename T::LocksBroken>(stats.LocksBroken)
    );

    if (!stats.StoragePoolsStats.empty()) {
        NKikimrTableStats::TStoragePoolsStats proto;
        for (const auto& [poolKind, poolStats] : stats.StoragePoolsStats) {
            auto* poolUsage = proto.MutablePoolsUsage()->Add();
            poolUsage->SetPoolKind(poolKind);
            poolUsage->SetDataSize(poolStats.DataSize);
            poolUsage->SetIndexSize(poolStats.IndexSize);
        }
        TString serialized;
        Y_ABORT_UNLESS(proto.SerializeToString(&serialized));
        row.Update(NIceDb::TUpdate<typename T::StoragePoolsStats>(serialized));
    } else {
        row.Update(NIceDb::TNull<typename T::StoragePoolsStats>());
    }
}

} // namespace

void TSchemeShard::PersistTablePartitionStatsByPosition(NIceDb::TNiceDb& db, const TPathId& tableId, ui64 partitionId, const TPartitionStats& stats) {
    using T = Schema::TablePartitionStats;
    auto row = db.Table<T>().Key(tableId.OwnerId, tableId.LocalPathId, partitionId);
    WritePartitionStatsRow<T>(row, stats);
}

void TSchemeShard::PersistTablePartitionStatsByShardIdx(NIceDb::TNiceDb& db, const TPathId& tableId, const TShardIdx& shardIdx, const TPartitionStats& stats) {
    using T = Schema::TablePartitionStatsByShardIdx;
    auto row = db.Table<T>().Key(tableId.OwnerId, tableId.LocalPathId, shardIdx.GetOwnerId(), shardIdx.GetLocalId());
    WritePartitionStatsRow<T>(row, stats);
}

void TSchemeShard::PersistTablePartitionStats(NIceDb::TNiceDb& db, const TPathId& tableId, const TShardIdx& shardIdx, const TTableInfo::TPtr tableInfo) {
    if (!AppData()->FeatureFlags.GetEnablePersistentPartitionStats()) {
        return;
    }

    const TTableShardInfo* p = tableInfo->GetPartitionStore().FindPtr(shardIdx);
    if (!p) {
        return;
    }

    const auto& tableStats = tableInfo->GetStats();
    const auto* statsPtr = tableStats.PartitionStats.FindPtr(shardIdx);
    if (!statsPtr) {
        return;
    }

    if (tableInfo->PartitionsInShardIdxFormat) {
        PersistTablePartitionStatsByShardIdx(db, tableId, shardIdx, *statsPtr);
    } else {
        PersistTablePartitionStatsByPosition(db, tableId, p->Position, *statsPtr);
    }
}

void TSchemeShard::PersistAllTablePartitionStats(NIceDb::TNiceDb& db, const TPathId& tableId, const TTableInfo::TPtr tableInfo, ui64 startIdx) {
    if (!AppData()->FeatureFlags.GetEnablePersistentPartitionStats()) {
        return;
    }

    const auto& tableStats = tableInfo->GetStats();
    const auto& partitions = tableInfo->GetPartitions();
    const bool byShardIdx = tableInfo->PartitionsInShardIdxFormat;

    for (ui64 pi = startIdx; pi < partitions.size(); ++pi) {
        const TShardIdx shardIdx = partitions[pi]->ShardIdx;
        const auto* statsPtr = tableStats.PartitionStats.FindPtr(shardIdx);
        if (!statsPtr) {
            continue;
        }
        if (byShardIdx) {
            PersistTablePartitionStatsByShardIdx(db, tableId, shardIdx, *statsPtr);
        } else {
            PersistTablePartitionStatsByPosition(db, tableId, pi, *statsPtr);
        }
    }
}

void TSchemeShard::PersistPersQueueGroupStats(NIceDb::TNiceDb &db, const TPathId pathId, const TTopicStats& stats) {
    db.Table<Schema::PersQueueGroupStats>().Key(pathId.LocalPathId).Update(
        NIceDb::TUpdate<Schema::PersQueueGroupStats::SeqNoGeneration>(stats.SeqNo.Generation),
        NIceDb::TUpdate<Schema::PersQueueGroupStats::SeqNoRound>(stats.SeqNo.Round),

        NIceDb::TUpdate<Schema::PersQueueGroupStats::DataSize>(stats.DataSize),
        NIceDb::TUpdate<Schema::PersQueueGroupStats::UsedReserveSize>(stats.UsedReserveSize)
    );
}

void TSchemeShard::PersistTableAlterVersion(NIceDb::TNiceDb& db, const TPathId pathId, const TTableInfo::TPtr tableInfo) {
    if (pathId.OwnerId == TabletID()) {
        db.Table<Schema::Tables>().Key(pathId.LocalPathId).Update(
            NIceDb::TUpdate<Schema::Tables::AlterVersion>(tableInfo->AlterVersion));
    } else {
        db.Table<Schema::MigratedTables>().Key(pathId.OwnerId, pathId.LocalPathId).Update(
            NIceDb::TUpdate<Schema::MigratedTables::AlterVersion>(tableInfo->AlterVersion));
    }
}

void TSchemeShard::PersistClearAlterTableFull(NIceDb::TNiceDb& db, const TPathId& pathId) {
    if (pathId.OwnerId == TabletID()) {
        db.Table<Schema::Tables>().Key(pathId.LocalPathId).Update(
            NIceDb::TUpdate<Schema::Tables::AlterTableFull>(TString()));
    } else {
        db.Table<Schema::MigratedTables>().Key(pathId.OwnerId, pathId.LocalPathId).Update(
            NIceDb::TUpdate<Schema::MigratedTables::AlterTableFull>(TString()));
    }
}

void TSchemeShard::PersistTableFinishColumnBuilding(NIceDb::TNiceDb& db, const TPathId pathId, const TTableInfo::TPtr tableInfo, ui64 colId) {
    const auto& cinfo = tableInfo->Columns.at(colId);
    if (pathId.OwnerId == TabletID()) {
        db.Table<Schema::Columns>().Key(pathId.LocalPathId, colId).Update(
            NIceDb::TUpdate<Schema::Columns::IsBuildInProgress>(cinfo.IsBuildInProgress));

    } else {
        db.Table<Schema::MigratedColumns>().Key(pathId.OwnerId, pathId.LocalPathId, colId).Update(
            NIceDb::TUpdate<Schema::MigratedColumns::IsBuildInProgress>(cinfo.IsBuildInProgress));
    }
}

void TSchemeShard::PersistTableIsRestore(NIceDb::TNiceDb& db, const TPathId pathId, const TTableInfo::TPtr tableInfo) {
    if (pathId.OwnerId == TabletID()) {
        db.Table<Schema::Tables>().Key(pathId.LocalPathId).Update(
            NIceDb::TUpdate<Schema::Tables::IsRestore>(tableInfo->IsRestore));
    } else {
        db.Table<Schema::MigratedTables>().Key(pathId.OwnerId, pathId.LocalPathId).Update(
            NIceDb::TUpdate<Schema::MigratedTables::IsRestore>(tableInfo->IsRestore));
    }
}

void TSchemeShard::PersistTableIsRestore(NIceDb::TNiceDb& db, const TPathId pathId, const TColumnTableInfo::TPtr tableInfo) {
    db.Table<Schema::ColumnTables>().Key(pathId.LocalPathId).Update(
        NIceDb::TUpdate<Schema::ColumnTables::IsRestore>(tableInfo->IsRestore));
}

void TSchemeShard::PersistTableAltered(NIceDb::TNiceDb& db, const TPathId pathId, const TTableInfo::TPtr tableInfo) {
    TString partitionConfig;
    Y_PROTOBUF_SUPPRESS_NODISCARD tableInfo->PartitionConfig().SerializeToString(&partitionConfig);

    TString ttlSettings;
    if (tableInfo->HasTTLSettings()) {
        Y_PROTOBUF_SUPPRESS_NODISCARD tableInfo->TTLSettings().SerializeToString(&ttlSettings);
    }

    TString detailedMetricsSettings;
    if (tableInfo->HasDetailedMetricsSettings()) {
        Y_PROTOBUF_SUPPRESS_NODISCARD tableInfo->GetDetailedMetricsSettings()
            .SerializeToString(&detailedMetricsSettings);
    }

    TString replicationConfig;
    if (tableInfo->HasReplicationConfig()) {
        Y_PROTOBUF_SUPPRESS_NODISCARD tableInfo->ReplicationConfig().SerializeToString(&replicationConfig);
    }

    TString incrementalBackupConfig;
    if (tableInfo->HasIncrementalBackupConfig()) {
        Y_PROTOBUF_SUPPRESS_NODISCARD tableInfo->IncrementalBackupConfig().SerializeToString(&incrementalBackupConfig);
    }

    TString statistics;
    if (tableInfo->HasMultiColumnStatistics()) {
        NKikimrSchemeOp::TTableDescription statisticsHolder;
        statisticsHolder.MutableMultiColumnStatistics()->CopyFrom(tableInfo->MultiColumnStatistics());
        Y_PROTOBUF_SUPPRESS_NODISCARD statisticsHolder.SerializeToString(&statistics);
    }

    if (pathId.OwnerId == TabletID()) {
        db.Table<Schema::Tables>().Key(pathId.LocalPathId).Update(
            NIceDb::TUpdate<Schema::Tables::NextColId>(tableInfo->NextColumnId),
            NIceDb::TUpdate<Schema::Tables::PartitionConfig>(partitionConfig),
            NIceDb::TUpdate<Schema::Tables::AlterVersion>(tableInfo->AlterVersion),
            NIceDb::TUpdate<Schema::Tables::AlterTable>(TString()),
            NIceDb::TUpdate<Schema::Tables::AlterTableFull>(TString()),
            NIceDb::TUpdate<Schema::Tables::TTLSettings>(ttlSettings),
            NIceDb::TUpdate<Schema::Tables::IsBackup>(tableInfo->IsBackup),
            NIceDb::TUpdate<Schema::Tables::IsRestore>(tableInfo->IsRestore),
            NIceDb::TUpdate<Schema::Tables::ReplicationConfig>(replicationConfig),
            NIceDb::TUpdate<Schema::Tables::IsTemporary>(tableInfo->IsTemporary),
            NIceDb::TUpdate<Schema::Tables::OwnerActorId>(tableInfo->OwnerActorId.ToString()),
            NIceDb::TUpdate<Schema::Tables::IncrementalBackupConfig>(incrementalBackupConfig),
            NIceDb::TUpdate<Schema::Tables::DetailedMetricsSettings>(detailedMetricsSettings),
            NIceDb::TUpdate<Schema::Tables::MultiColumnStatistics>(statistics)
        );
    } else {
        db.Table<Schema::MigratedTables>().Key(pathId.OwnerId, pathId.LocalPathId).Update(
            NIceDb::TUpdate<Schema::MigratedTables::NextColId>(tableInfo->NextColumnId),
            NIceDb::TUpdate<Schema::MigratedTables::PartitionConfig>(partitionConfig),
            NIceDb::TUpdate<Schema::MigratedTables::AlterVersion>(tableInfo->AlterVersion),
            NIceDb::TUpdate<Schema::MigratedTables::AlterTable>(TString()),
            NIceDb::TUpdate<Schema::MigratedTables::AlterTableFull>(TString()),
            NIceDb::TUpdate<Schema::MigratedTables::TTLSettings>(ttlSettings),
            NIceDb::TUpdate<Schema::MigratedTables::IsBackup>(tableInfo->IsBackup),
            NIceDb::TUpdate<Schema::MigratedTables::IsRestore>(tableInfo->IsRestore),
            NIceDb::TUpdate<Schema::MigratedTables::ReplicationConfig>(replicationConfig),
            NIceDb::TUpdate<Schema::MigratedTables::IsTemporary>(tableInfo->IsTemporary),
            NIceDb::TUpdate<Schema::MigratedTables::OwnerActorId>(tableInfo->OwnerActorId.ToString()),
            NIceDb::TUpdate<Schema::MigratedTables::IncrementalBackupConfig>(incrementalBackupConfig),
            NIceDb::TUpdate<Schema::MigratedTables::DetailedMetricsSettings>(detailedMetricsSettings),
            NIceDb::TUpdate<Schema::MigratedTables::MultiColumnStatistics>(statistics)
        );
    }

    for (auto col : tableInfo->Columns) {
        ui32 colId = col.first;
        const TTableInfo::TColumn& cinfo = col.second;
        TString typeData;
        auto columnType = NScheme::ProtoColumnTypeFromTypeInfoMod(cinfo.PType, cinfo.PTypeMod);
        if (columnType.TypeInfo) {
            Y_ABORT_UNLESS(columnType.TypeInfo->SerializeToString(&typeData));
        }
        if (pathId.OwnerId == TabletID()) {
            db.Table<Schema::Columns>().Key(pathId.LocalPathId, colId).Update(
                NIceDb::TUpdate<Schema::Columns::ColName>(cinfo.Name),
                NIceDb::TUpdate<Schema::Columns::ColType>((ui32)columnType.TypeId),
                NIceDb::TUpdate<Schema::Columns::ColTypeData>(typeData),
                NIceDb::TUpdate<Schema::Columns::ColKeyOrder>(cinfo.KeyOrder),
                NIceDb::TUpdate<Schema::Columns::CreateVersion>(cinfo.CreateVersion),
                NIceDb::TUpdate<Schema::Columns::DeleteVersion>(cinfo.DeleteVersion),
                NIceDb::TUpdate<Schema::Columns::Family>(cinfo.Family),
                NIceDb::TUpdate<Schema::Columns::DefaultKind>(cinfo.DefaultKind),
                NIceDb::TUpdate<Schema::Columns::DefaultValue>(cinfo.DefaultValue),
                NIceDb::TUpdate<Schema::Columns::NotNull>(cinfo.NotNull),
                NIceDb::TUpdate<Schema::Columns::IsBuildInProgress>(cinfo.IsBuildInProgress),
                NIceDb::TUpdate<Schema::Columns::SetNotNullInProgress>(cinfo.SetNotNullInProgress));

            db.Table<Schema::ColumnAlters>().Key(pathId.LocalPathId, colId).Delete();
        } else {
            db.Table<Schema::MigratedColumns>().Key(pathId.OwnerId, pathId.LocalPathId, colId).Update(
                NIceDb::TUpdate<Schema::MigratedColumns::ColName>(cinfo.Name),
                NIceDb::TUpdate<Schema::MigratedColumns::ColType>((ui32)columnType.TypeId),
                NIceDb::TUpdate<Schema::MigratedColumns::ColTypeData>(typeData),
                NIceDb::TUpdate<Schema::MigratedColumns::ColKeyOrder>(cinfo.KeyOrder),
                NIceDb::TUpdate<Schema::MigratedColumns::CreateVersion>(cinfo.CreateVersion),
                NIceDb::TUpdate<Schema::MigratedColumns::DeleteVersion>(cinfo.DeleteVersion),
                NIceDb::TUpdate<Schema::MigratedColumns::Family>(cinfo.Family),
                NIceDb::TUpdate<Schema::MigratedColumns::DefaultKind>(cinfo.DefaultKind),
                NIceDb::TUpdate<Schema::MigratedColumns::DefaultValue>(cinfo.DefaultValue),
                NIceDb::TUpdate<Schema::MigratedColumns::NotNull>(cinfo.NotNull),
                NIceDb::TUpdate<Schema::MigratedColumns::IsBuildInProgress>(cinfo.IsBuildInProgress),
                NIceDb::TUpdate<Schema::MigratedColumns::SetNotNullInProgress>(cinfo.SetNotNullInProgress));
        }
        db.Table<Schema::MigratedColumnAlters>().Key(pathId.OwnerId, pathId.LocalPathId, colId).Delete();
    }
}

/// @note Legacy. It's better to use Alter logic here: save new data in AlterData and swap it on complete.
void TSchemeShard::PersistTableCreated(NIceDb::TNiceDb& db, const TPathId pathId) {
    Y_ABORT_UNLESS(IsLocalId(pathId));

    db.Table<Schema::Tables>().Key(pathId.LocalPathId).Update(
        NIceDb::TUpdate<Schema::Tables::AlterVersion>(1));
}

void TSchemeShard::PersistAddAlterTable(NIceDb::TNiceDb& db, TPathId pathId, const TTableInfo::TAlterDataPtr alter) {
    TString proto;
    Y_PROTOBUF_SUPPRESS_NODISCARD alter->TableDescriptionFull->SerializeToString(&proto);
    if (pathId.OwnerId == TabletID()) {
        db.Table<Schema::Tables>().Key(pathId.LocalPathId).Update(
            NIceDb::TUpdate<Schema::Tables::AlterTableFull>(proto));
    } else {
        db.Table<Schema::MigratedTables>().Key(pathId.OwnerId, pathId.LocalPathId).Update(
            NIceDb::TUpdate<Schema::MigratedTables::AlterTableFull>(proto));
    }

    for (auto col : alter->Columns) {
        ui32 colId = col.first;
        const TTableInfo::TColumn& cinfo = col.second;
        TString typeData;
        auto columnType = NScheme::ProtoColumnTypeFromTypeInfoMod(cinfo.PType, cinfo.PTypeMod);
        if (columnType.TypeInfo) {
            Y_ABORT_UNLESS(columnType.TypeInfo->SerializeToString(&typeData));
        }
        if (pathId.OwnerId == TabletID()) {
            db.Table<Schema::ColumnAlters>().Key(pathId.LocalPathId, colId).Update(
                NIceDb::TUpdate<Schema::ColumnAlters::ColName>(cinfo.Name),
                NIceDb::TUpdate<Schema::ColumnAlters::ColType>((ui32)columnType.TypeId),
                NIceDb::TUpdate<Schema::ColumnAlters::ColTypeData>(typeData),
                NIceDb::TUpdate<Schema::ColumnAlters::ColKeyOrder>(cinfo.KeyOrder),
                NIceDb::TUpdate<Schema::ColumnAlters::CreateVersion>(cinfo.CreateVersion),
                NIceDb::TUpdate<Schema::ColumnAlters::DeleteVersion>(cinfo.DeleteVersion),
                NIceDb::TUpdate<Schema::ColumnAlters::Family>(cinfo.Family),
                NIceDb::TUpdate<Schema::ColumnAlters::DefaultKind>(cinfo.DefaultKind),
                NIceDb::TUpdate<Schema::ColumnAlters::DefaultValue>(cinfo.DefaultValue),
                NIceDb::TUpdate<Schema::ColumnAlters::NotNull>(cinfo.NotNull),
                NIceDb::TUpdate<Schema::ColumnAlters::IsBuildInProgress>(cinfo.IsBuildInProgress),
                NIceDb::TUpdate<Schema::ColumnAlters::SetNotNullInProgress>(cinfo.SetNotNullInProgress));
        } else {
            db.Table<Schema::MigratedColumnAlters>().Key(pathId.OwnerId, pathId.LocalPathId, colId).Update(
                NIceDb::TUpdate<Schema::MigratedColumnAlters::ColName>(cinfo.Name),
                NIceDb::TUpdate<Schema::MigratedColumnAlters::ColType>((ui32)columnType.TypeId),
                NIceDb::TUpdate<Schema::MigratedColumnAlters::ColTypeData>(typeData),
                NIceDb::TUpdate<Schema::MigratedColumnAlters::ColKeyOrder>(cinfo.KeyOrder),
                NIceDb::TUpdate<Schema::MigratedColumnAlters::CreateVersion>(cinfo.CreateVersion),
                NIceDb::TUpdate<Schema::MigratedColumnAlters::DeleteVersion>(cinfo.DeleteVersion),
                NIceDb::TUpdate<Schema::MigratedColumnAlters::Family>(cinfo.Family),
                NIceDb::TUpdate<Schema::MigratedColumnAlters::DefaultKind>(cinfo.DefaultKind),
                NIceDb::TUpdate<Schema::MigratedColumnAlters::DefaultValue>(cinfo.DefaultValue),
                NIceDb::TUpdate<Schema::MigratedColumnAlters::NotNull>(cinfo.NotNull),
                NIceDb::TUpdate<Schema::MigratedColumnAlters::IsBuildInProgress>(cinfo.IsBuildInProgress),
                NIceDb::TUpdate<Schema::MigratedColumnAlters::SetNotNullInProgress>(cinfo.SetNotNullInProgress));
        }
    }
}

void TSchemeShard::PersistPersQueueGroup(NIceDb::TNiceDb& db, TPathId pathId, const TTopicInfo::TPtr pqGroup) {
    Y_ABORT_UNLESS(IsLocalId(pathId));

    db.Table<Schema::PersQueueGroups>().Key(pathId.LocalPathId).Update(
        NIceDb::TUpdate<Schema::PersQueueGroups::TabletConfig>(pqGroup->TabletConfig),
        NIceDb::TUpdate<Schema::PersQueueGroups::MaxPQPerShard>(pqGroup->MaxPartsPerTablet),
        NIceDb::TUpdate<Schema::PersQueueGroups::AlterVersion>(pqGroup->AlterVersion),
        NIceDb::TUpdate<Schema::PersQueueGroups::TotalGroupCount>(pqGroup->TotalGroupCount),
        NIceDb::TUpdate<Schema::PersQueueGroups::NextPartitionId>(pqGroup->NextPartitionId));
}

void TSchemeShard::PersistRemovePersQueueGroup(NIceDb::TNiceDb& db, TPathId pathId) {
    Y_ABORT_UNLESS(IsLocalId(pathId));

    auto it = Topics.find(pathId);
    if (it != Topics.end()) {
        TTopicInfo::TPtr pqGroup = it->second;

        if (pqGroup->AlterData) {
            PersistRemovePersQueueGroupAlter(db, pathId);
        }

        for (const auto& shard : pqGroup->Shards) {
            for (const auto& pqInfo : shard.second->Partitions) {
                PersistRemovePersQueue(db, pathId, pqInfo->PqId);
            }
        }

        Topics.erase(pathId);
    }

    db.Table<Schema::PersQueueGroups>().Key(pathId.LocalPathId).Delete();
    db.Table<Schema::PersQueueGroupStats>().Key(pathId.LocalPathId).Delete();
}

void TSchemeShard::PersistAddPersQueueGroupAlter(NIceDb::TNiceDb& db, TPathId pathId, const TTopicInfo::TPtr alterData) {
    Y_ABORT_UNLESS(IsLocalId(pathId));

    db.Table<Schema::PersQueueGroupAlters>().Key(pathId.LocalPathId).Update(
        NIceDb::TUpdate<Schema::PersQueueGroupAlters::TabletConfig>(alterData->TabletConfig),
        NIceDb::TUpdate<Schema::PersQueueGroupAlters::MaxPQPerShard>(alterData->MaxPartsPerTablet),
        NIceDb::TUpdate<Schema::PersQueueGroupAlters::AlterVersion>(alterData->AlterVersion),
        NIceDb::TUpdate<Schema::PersQueueGroupAlters::TotalGroupCount>(alterData->TotalGroupCount),
        NIceDb::TUpdate<Schema::PersQueueGroupAlters::NextPartitionId>(alterData->NextPartitionId));
}

void TSchemeShard::PersistRemovePersQueueGroupAlter(NIceDb::TNiceDb& db, TPathId pathId) {
    Y_ABORT_UNLESS(IsLocalId(pathId));

    db.Table<Schema::PersQueueGroupAlters>().Key(pathId.LocalPathId).Delete();
}

void TSchemeShard::PersistPersQueue(NIceDb::TNiceDb &db, TPathId pathId, TShardIdx shardIdx, const TTopicTabletInfo::TTopicPartitionInfo& partitionInfo) {
    Y_ABORT_UNLESS(IsLocalId(pathId));

    Y_ABORT_UNLESS(partitionInfo.ParentPartitionIds.size() <= 2);
    auto it = partitionInfo.ParentPartitionIds.begin();
    const auto parent = it != partitionInfo.ParentPartitionIds.end() ? *(it++) : Max<ui32>();
    const auto adjacentParent = it != partitionInfo.ParentPartitionIds.end() ? *(it++) : Max<ui32>();

    db.Table<Schema::PersQueues>()
        .Key(pathId.LocalPathId, partitionInfo.PqId)
        .Update(NIceDb::TUpdate<Schema::PersQueues::ShardIdx>(shardIdx.GetLocalId()),
                NIceDb::TUpdate<Schema::PersQueues::GroupId>(partitionInfo.GroupId),
                NIceDb::TUpdate<Schema::PersQueues::AlterVersion>(partitionInfo.AlterVersion),
                NIceDb::TUpdate<Schema::PersQueues::CreateVersion>(partitionInfo.CreateVersion),
                NIceDb::TUpdate<Schema::PersQueues::Status>(partitionInfo.Status),
                NIceDb::TUpdate<Schema::PersQueues::Parent>(parent),
                NIceDb::TUpdate<Schema::PersQueues::AdjacentParent>(adjacentParent));

    if (partitionInfo.CreationTimestamp) {
        db.Table<Schema::PersQueues>().Key(pathId.LocalPathId, partitionInfo.PqId).Update(
            NIceDb::TUpdate<Schema::PersQueues::CreationTimestampSeconds>(partitionInfo.CreationTimestamp.Seconds()));
    }

    if (partitionInfo.KeyRange) {
        if (partitionInfo.KeyRange->FromBound) {
            db.Table<Schema::PersQueues>().Key(pathId.LocalPathId, partitionInfo.PqId).Update(
                NIceDb::TUpdate<Schema::PersQueues::RangeBegin>(*partitionInfo.KeyRange->FromBound));
        }

        if (partitionInfo.KeyRange->ToBound) {
            db.Table<Schema::PersQueues>().Key(pathId.LocalPathId, partitionInfo.PqId).Update(
                NIceDb::TUpdate<Schema::PersQueues::RangeEnd>(*partitionInfo.KeyRange->ToBound));
        }
    }
}

void TSchemeShard::PersistRemovePersQueue(NIceDb::TNiceDb &db, TPathId pathId, ui32 pqId) {
    Y_ABORT_UNLESS(IsLocalId(pathId));

    db.Table<Schema::PersQueues>().Key(pathId.LocalPathId, pqId).Delete();
}

void TSchemeShard::PersistRtmrVolume(NIceDb::TNiceDb &db, TPathId pathId, const TRtmrVolumeInfo::TPtr rtmrVol) {
    Y_ABORT_UNLESS(IsLocalId(pathId));

    db.Table<Schema::RtmrVolumes>().Key(pathId.LocalPathId).Update(
        NIceDb::TUpdate<Schema::RtmrVolumes::PartitionsCount>(rtmrVol->Partitions.size()));

    for (const auto& partition: rtmrVol->Partitions) {
        TString partitionId = TString((const char*)partition.second->Id.dw, sizeof(TGUID));

        db.Table<Schema::RTMRPartitions>().Key(pathId.LocalPathId, partition.second->ShardIdx.GetLocalId()).Update(
            NIceDb::TUpdate<Schema::RTMRPartitions::PartitionId>(partitionId),
            NIceDb::TUpdate<Schema::RTMRPartitions::BusKey>(partition.second->BusKey));
    }
}

void TSchemeShard::PersistExternalTable(NIceDb::TNiceDb &db, TPathId pathId) {
    Y_ABORT_UNLESS(IsLocalId(pathId));
    const auto it = ExternalTables.find(pathId);
    Y_ABORT_UNLESS(it != ExternalTables.end());
    const auto info = it->second;
    Y_ABORT_UNLESS(info);
    PersistExternalTable(db, pathId, info);
}

void TSchemeShard::PersistExternalTable(NIceDb::TNiceDb &db, TPathId pathId, const TExternalTableInfo::TPtr externalTableInfo) {
    Y_ABORT_UNLESS(IsLocalId(pathId));

    db.Table<Schema::ExternalTable>().Key(pathId.OwnerId, pathId.LocalPathId).Update(
        NIceDb::TUpdate<Schema::ExternalTable::SourceType>{externalTableInfo->SourceType},
        NIceDb::TUpdate<Schema::ExternalTable::DataSourcePath>{externalTableInfo->DataSourcePath},
        NIceDb::TUpdate<Schema::ExternalTable::Location>{externalTableInfo->Location},
        NIceDb::TUpdate<Schema::ExternalTable::AlterVersion>{externalTableInfo->AlterVersion},
        NIceDb::TUpdate<Schema::ExternalTable::Content>{externalTableInfo->Content});

    for (auto col : externalTableInfo->Columns) {
        ui32 colId = col.first;
        const TTableInfo::TColumn& cinfo = col.second;
        TString typeData;
        auto columnType = NScheme::ProtoColumnTypeFromTypeInfoMod(cinfo.PType, cinfo.PTypeMod);
        if (columnType.TypeInfo) {
            Y_ABORT_UNLESS(columnType.TypeInfo->SerializeToString(&typeData));
        }
        db.Table<Schema::MigratedColumns>().Key(pathId.OwnerId, pathId.LocalPathId, colId).Update(
            NIceDb::TUpdate<Schema::MigratedColumns::ColName>(cinfo.Name),
            NIceDb::TUpdate<Schema::MigratedColumns::ColType>((ui32)columnType.TypeId),
            NIceDb::TUpdate<Schema::MigratedColumns::ColTypeData>(typeData),
            NIceDb::TUpdate<Schema::MigratedColumns::ColKeyOrder>(cinfo.KeyOrder),
            NIceDb::TUpdate<Schema::MigratedColumns::CreateVersion>(cinfo.CreateVersion),
            NIceDb::TUpdate<Schema::MigratedColumns::DeleteVersion>(cinfo.DeleteVersion),
            NIceDb::TUpdate<Schema::MigratedColumns::Family>(cinfo.Family),
            NIceDb::TUpdate<Schema::MigratedColumns::DefaultKind>(cinfo.DefaultKind),
            NIceDb::TUpdate<Schema::MigratedColumns::DefaultValue>(cinfo.DefaultValue),
            NIceDb::TUpdate<Schema::MigratedColumns::NotNull>(cinfo.NotNull),
            NIceDb::TUpdate<Schema::MigratedColumns::IsBuildInProgress>(cinfo.IsBuildInProgress),
            NIceDb::TUpdate<Schema::MigratedColumns::SetNotNullInProgress>(cinfo.SetNotNullInProgress));
    }
}

void TSchemeShard::PersistRemoveExternalTable(NIceDb::TNiceDb& db, TPathId pathId)
{
    Y_ABORT_UNLESS(IsLocalId(pathId));
    if (ExternalTables.contains(pathId)) {
        auto externalTableInfo = ExternalTables.at(pathId);

        for (auto col : externalTableInfo->Columns) {
            const ui32 colId = col.first;
            db.Table<Schema::MigratedColumns>().Key(pathId.OwnerId, pathId.LocalPathId, colId).Delete();
        }

        ExternalTables.erase(pathId);
    }

    db.Table<Schema::ExternalTable>().Key(pathId.OwnerId, pathId.LocalPathId).Delete();
}

void TSchemeShard::PersistExternalDataSource(NIceDb::TNiceDb &db, TPathId pathId) {
    Y_ABORT_UNLESS(IsLocalId(pathId));
    const auto it = ExternalDataSources.find(pathId);
    Y_ABORT_UNLESS(it != ExternalDataSources.end());
    const auto info = it->second;
    Y_ABORT_UNLESS(info);
    PersistExternalDataSource(db, pathId, info);
}

void TSchemeShard::PersistExternalDataSource(NIceDb::TNiceDb &db, TPathId pathId, const TExternalDataSourceInfo::TPtr externalDataSourceInfo) {
    Y_ABORT_UNLESS(IsLocalId(pathId));

    db.Table<Schema::ExternalDataSource>().Key(pathId.OwnerId, pathId.LocalPathId).Update(
        NIceDb::TUpdate<Schema::ExternalDataSource::AlterVersion>{externalDataSourceInfo->AlterVersion},
        NIceDb::TUpdate<Schema::ExternalDataSource::SourceType>{externalDataSourceInfo->SourceType},
        NIceDb::TUpdate<Schema::ExternalDataSource::Location>{externalDataSourceInfo->Location},
        NIceDb::TUpdate<Schema::ExternalDataSource::Installation>{externalDataSourceInfo->Installation},
        NIceDb::TUpdate<Schema::ExternalDataSource::Auth>{externalDataSourceInfo->Auth.SerializeAsString()},
        NIceDb::TUpdate<Schema::ExternalDataSource::ExternalTableReferences>{externalDataSourceInfo->ExternalTableReferences.SerializeAsString()},
        NIceDb::TUpdate<Schema::ExternalDataSource::Properties>{externalDataSourceInfo->Properties.SerializeAsString()}
    );
}

void TSchemeShard::PersistRemoveExternalDataSource(NIceDb::TNiceDb& db, TPathId pathId)
{
    Y_ABORT_UNLESS(IsLocalId(pathId));
    if (ExternalDataSources.contains(pathId)) {
        ExternalDataSources.erase(pathId);
    }

    db.Table<Schema::ExternalDataSource>().Key(pathId.OwnerId, pathId.LocalPathId).Delete();
}

void TSchemeShard::AddExternalDataSourceReference(TPathId pathId, const TPath& referrer) {
    auto findSource = ExternalDataSources.FindPtr(pathId);
    Y_ABORT_UNLESS(findSource);
    auto* ref = (*findSource)->ExternalTableReferences.AddReferences();
    ref->SetPath(referrer.PathString());
    referrer->PathId.ToProto(ref->MutablePathId());
}

void TSchemeShard::RemoveExternalDataSourceReference(TPathId pathId, TPathId referrer) {
    auto findSource = ExternalDataSources.FindPtr(pathId);
    Y_ABORT_UNLESS(findSource);
    EraseIf(*(*findSource)->ExternalTableReferences.MutableReferences(),
        [referrer](const NKikimrSchemeOp::TExternalTableReferences::TReference& reference) {
            return TPathId::FromProto(reference.GetPathId()) == referrer;
        });
}

void TSchemeShard::PersistExternalDataSourceReference(NIceDb::TNiceDb& db, TPathId pathId, const TPath& referrer) {
    AddExternalDataSourceReference(pathId, referrer);
    db.Table<Schema::ExternalDataSource>()
        .Key(pathId.OwnerId, pathId.LocalPathId)
        .Update(
            NIceDb::TUpdate<Schema::ExternalDataSource::ExternalTableReferences>{ ExternalDataSources.at(pathId)->ExternalTableReferences.SerializeAsString() });
}

void TSchemeShard::PersistRemoveExternalDataSourceReference(NIceDb::TNiceDb& db, TPathId pathId, TPathId referrer) {
    RemoveExternalDataSourceReference(pathId, referrer);
    db.Table<Schema::ExternalDataSource>()
        .Key(pathId.OwnerId, pathId.LocalPathId)
        .Update(
            NIceDb::TUpdate<Schema::ExternalDataSource::ExternalTableReferences>{ ExternalDataSources.at(pathId)->ExternalTableReferences.SerializeAsString() });
}

void TSchemeShard::PersistView(NIceDb::TNiceDb &db, TPathId pathId) {
    Y_ABORT_UNLESS(IsLocalId(pathId));

    const auto path = PathsById.find(pathId);
    Y_ABORT_UNLESS(path != PathsById.end());
    Y_ABORT_UNLESS(path->second && path->second->IsView());

    const auto view = Views.find(pathId);
    Y_ABORT_UNLESS(view != Views.end());
    TViewInfo::TPtr viewInfo = view->second;
    Y_ABORT_UNLESS(viewInfo);

    db.Table<Schema::View>().Key(pathId.LocalPathId).Update(
        NIceDb::TUpdate<Schema::View::AlterVersion>{viewInfo->AlterVersion},
        NIceDb::TUpdate<Schema::View::QueryText>{viewInfo->QueryText},
        NIceDb::TUpdate<Schema::View::CapturedContext>{viewInfo->CapturedContext.SerializeAsString()}
    );
}

void TSchemeShard::PersistRemoveView(NIceDb::TNiceDb& db, TPathId pathId) {
    Y_ABORT_UNLESS(IsLocalId(pathId));
    if (const auto view = Views.find(pathId); view != Views.end()) {
        Views.erase(pathId);
    }
    db.Table<Schema::View>().Key(pathId.LocalPathId).Delete();
}

void TSchemeShard::PersistSysView(NIceDb::TNiceDb& db, TPathId pathId) {
    Y_ABORT_UNLESS(IsLocalId(pathId));

    const auto path = PathsById.find(pathId);
    Y_ABORT_UNLESS(path != PathsById.end());
    Y_ABORT_UNLESS(path->second && path->second->IsSysView());

    const auto sysView = SysViews.find(pathId);
    Y_ABORT_UNLESS(sysView != SysViews.end());
    TSysViewInfo::TPtr sysViewInfo = sysView->second;
    Y_ABORT_UNLESS(sysViewInfo);

    db.Table<Schema::SysView>().Key(pathId.LocalPathId).Update(
        NIceDb::TUpdate<Schema::SysView::AlterVersion>{sysViewInfo->AlterVersion},
        NIceDb::TUpdate<Schema::SysView::SysViewType>{sysViewInfo->Type}
    );
}

void TSchemeShard::PersistRemoveSysView(NIceDb::TNiceDb& db, TPathId pathId) {
    Y_ABORT_UNLESS(IsLocalId(pathId));
    if (const auto sysView = SysViews.find(pathId); sysView != SysViews.end()) {
        SysViews.erase(pathId);
    }

    db.Table<Schema::SysView>().Key(pathId.LocalPathId).Delete();
}

void TSchemeShard::PersistResourcePool(NIceDb::TNiceDb& db, TPathId pathId) {
    Y_ABORT_UNLESS(IsLocalId(pathId));
    const auto it = ResourcePools.find(pathId);
    Y_ABORT_UNLESS(it != ResourcePools.end());
    const auto info = it->second;
    Y_ABORT_UNLESS(info);
    PersistResourcePool(db, pathId, info);
}

void TSchemeShard::PersistResourcePool(NIceDb::TNiceDb& db, TPathId pathId, const TResourcePoolInfo::TPtr resourcePool) {
    Y_ABORT_UNLESS(IsLocalId(pathId));

    db.Table<Schema::ResourcePool>().Key(pathId.OwnerId, pathId.LocalPathId).Update(
        NIceDb::TUpdate<Schema::ResourcePool::AlterVersion>{resourcePool->AlterVersion},
        NIceDb::TUpdate<Schema::ResourcePool::Properties>{resourcePool->Properties.SerializeAsString()}
    );
}

void TSchemeShard::PersistRemoveResourcePool(NIceDb::TNiceDb& db, TPathId pathId)
{
    Y_ABORT_UNLESS(IsLocalId(pathId));
    if (ResourcePools.contains(pathId)) {
        ResourcePools.erase(pathId);
    }

    db.Table<Schema::ResourcePool>().Key(pathId.OwnerId, pathId.LocalPathId).Delete();
}

void TSchemeShard::PersistBackupCollection(NIceDb::TNiceDb& db, TPathId pathId, const TBackupCollectionInfo::TPtr backupCollection) {
    Y_ABORT_UNLESS(IsLocalId(pathId));

    db.Table<Schema::BackupCollection>().Key(pathId.OwnerId, pathId.LocalPathId).Update(
        NIceDb::TUpdate<Schema::BackupCollection::AlterVersion>{backupCollection->AlterVersion},
        NIceDb::TUpdate<Schema::BackupCollection::Description>{backupCollection->Description.SerializeAsString()}
    );
}

void TSchemeShard::PersistRemoveBackupCollection(NIceDb::TNiceDb& db, TPathId pathId) {
    Y_ABORT_UNLESS(IsLocalId(pathId));
    if (BackupCollections.contains(pathId)) {
        UnregisterBackupCollectionTables(BackupCollections.at(pathId));
        BackupCollections.erase(pathId);
    }

    db.Table<Schema::BackupCollection>().Key(pathId.OwnerId, pathId.LocalPathId).Delete();
}

void TSchemeShard::RegisterBackupCollectionTables(const TBackupCollectionInfo::TPtr& collection) {
    if (!collection) return;
    const auto& desc = collection->Description;
    for (const auto& entry : desc.GetExplicitEntryList().GetEntries()) {
        TPath path = TPath::Resolve(entry.GetPath(), this);
        if (path.IsResolved() && path->IsTable()) {
            TableInBackupCollections.insert(path.Base()->PathId);
        }
    }
}

void TSchemeShard::UnregisterBackupCollectionTables(const TBackupCollectionInfo::TPtr& collection) {
    if (!collection) return;
    const auto& desc = collection->Description;
    for (const auto& entry : desc.GetExplicitEntryList().GetEntries()) {
        TPath path = TPath::Resolve(entry.GetPath(), this);
        if (path.IsResolved() && path->IsTable()) {
            TableInBackupCollections.erase(path.Base()->PathId);
        }
    }
}

void TSchemeShard::PersistSecret(NIceDb::TNiceDb& db, TPathId pathId, const TSecretInfo& secretInfo) {
    Y_ABORT_UNLESS(IsLocalId(pathId));

    TString serializedDescription;
    Y_ABORT_UNLESS(secretInfo.Description.SerializeToString(&serializedDescription));

    db.Table<Schema::Secrets>().Key(pathId.LocalPathId).Update(
        NIceDb::TUpdate<Schema::Secrets::AlterVersion>(secretInfo.AlterVersion),
        NIceDb::TUpdate<Schema::Secrets::Description>(serializedDescription));
}

void TSchemeShard::PersistSecret(NIceDb::TNiceDb& db, TPathId pathId) {
    Y_ABORT_UNLESS(PathsById.contains(pathId));
    TPathElement::TPtr elem = PathsById.at(pathId);

    Y_ABORT_UNLESS(Secrets.contains(pathId));
    TSecretInfo::TPtr secretInfo = Secrets.at(pathId);

    Y_ABORT_UNLESS(elem->IsSecret());

    Y_ABORT_UNLESS(secretInfo);

    PersistSecret(db, pathId, *secretInfo);
}

void TSchemeShard::PersistSecretRemove(NIceDb::TNiceDb& db, TPathId pathId) {
    Y_ABORT_UNLESS(IsLocalId(pathId));

    if (!Secrets.contains(pathId)) {
        return;
    }

    auto secretInfo = Secrets.at(pathId);
    if (secretInfo->AlterData) {
        secretInfo->AlterData = nullptr;
        PersistSecretAlterRemove(db, pathId);
    }

    Secrets.erase(pathId);
    db.Table<Schema::Secrets>().Key(pathId.LocalPathId).Delete();
}

void TSchemeShard::PersistSecretAlter(NIceDb::TNiceDb& db, TPathId pathId, const TSecretInfo& secretInfo) {
    Y_ABORT_UNLESS(IsLocalId(pathId));

    TString serializedDescription;
    Y_ABORT_UNLESS(secretInfo.Description.SerializeToString(&serializedDescription));

    db.Table<Schema::SecretsAlterData>().Key(pathId.LocalPathId).Update(
        NIceDb::TUpdate<Schema::SecretsAlterData::AlterVersion>(secretInfo.AlterVersion),
        NIceDb::TUpdate<Schema::SecretsAlterData::Description>(serializedDescription));
}

void TSchemeShard::PersistSecretAlter(NIceDb::TNiceDb& db, TPathId pathId) {
    Y_ABORT_UNLESS(PathsById.contains(pathId));
    TPathElement::TPtr elem = PathsById.at(pathId);

    Y_ABORT_UNLESS(Secrets.contains(pathId));
    TSecretInfo::TPtr secretInfo = Secrets.at(pathId);

    Y_ABORT_UNLESS(elem->IsSecret());

    TSecretInfo::TPtr alterData = secretInfo->AlterData;
    Y_ABORT_UNLESS(alterData);

    PersistSecretAlter(db, pathId, *alterData);
}

void TSchemeShard::PersistSecretAlterRemove(NIceDb::TNiceDb& db, TPathId pathId) {
    Y_ABORT_UNLESS(IsLocalId(pathId));

    db.Table<Schema::SecretsAlterData>().Key(pathId.LocalPathId).Delete();
}

void TSchemeShard::PersistStreamingQuery(NIceDb::TNiceDb& db, TPathId pathId) {
    Y_ABORT_UNLESS(IsLocalId(pathId));

    const auto path = PathsById.find(pathId);
    Y_ABORT_UNLESS(path != PathsById.end());
    Y_ABORT_UNLESS(path->second && path->second->IsStreamingQuery());

    const auto streamingQueryIt = StreamingQueries.find(pathId);
    Y_ABORT_UNLESS(streamingQueryIt != StreamingQueries.end());
    const auto streamingQuery = streamingQueryIt->second;
    Y_ABORT_UNLESS(streamingQuery);

    db.Table<Schema::StreamingQueryState>().Key(pathId.OwnerId, pathId.LocalPathId).Update(
        NIceDb::TUpdate<Schema::StreamingQueryState::AlterVersion>{streamingQuery->AlterVersion},
        NIceDb::TUpdate<Schema::StreamingQueryState::Properties>{streamingQuery->Properties.SerializeAsString()},
        NIceDb::TUpdate<Schema::StreamingQueryState::OperationOwnerActorId>{streamingQuery->OperationOwnerActorId}
    );
}

void TSchemeShard::PersistRemoveStreamingQuery(NIceDb::TNiceDb& db, TPathId pathId) {
    Y_ABORT_UNLESS(IsLocalId(pathId));
    if (const auto it = StreamingQueries.find(pathId); it != StreamingQueries.end()) {
        StreamingQueries.erase(pathId);
    }

    db.Table<Schema::StreamingQueryState>().Key(pathId.OwnerId, pathId.LocalPathId).Delete();
}

void TSchemeShard::ResumeStreamingQueriesOperations(const TVector<TPathId>& ids) {
    for (const auto& id : ids) {
        const auto streamingQueryIt = StreamingQueries.find(id);
        Y_ABORT_UNLESS(streamingQueryIt != StreamingQueries.end());
        const auto streamingQuery = streamingQueryIt->second;
        Y_ABORT_UNLESS(streamingQuery);
        Y_ABORT_UNLESS(streamingQuery->OperationOwnerActorId);

        const auto path = TPath::Init(id, this);
        auto ev = THolder(NActors::NewEvent<NMetadata::NProvider::TEvTrackOperationCompletion>());
        ev->SetTypeId("STREAMING_QUERY");
        ev->SetPathId(id);
        ev->SetRequestGeneration(Generation());
        ev->SetObjectGeneration(streamingQuery->AlterVersion);
        ev->SetOperationOwner(streamingQuery->OperationOwnerActorId);
        ev->SetSchemeTxId(ui64(path.Base()->LastTxId));
        for (const auto& [key, value] : streamingQuery->Properties.GetProperties()) {
            ev->MutableProperties().emplace(key, value);
        }

        const auto database = path.GetDomainPathString();
        ev->SetDatabase(database);
        ev->SetDatabaseId(CreateDatabaseId(database, path.DomainInfo()->GetResourcesDomainId() != path.GetDomainKey(), path.GetDomainKey()));

        std::pair<TString, TString> splitPath;
        TString error;
        Y_ABORT_UNLESS(TrySplitPathByDb(path.PathString(), database, splitPath, error), "%s", error.c_str());
        ev->SetObjectId(std::move(splitPath.second));

        Send(NMetadata::NProvider::MakeServiceId(SelfId().NodeId()), std::move(ev));
    }
}

void TSchemeShard::PersistTestShardSet(NIceDb::TNiceDb& db, TPathId pathId) {
    Y_ABORT_UNLESS(IsLocalId(pathId));

    const auto path = PathsById.find(pathId);
    Y_ABORT_UNLESS(path != PathsById.end());
    Y_ABORT_UNLESS(path->second && path->second->IsTestShardSet());

    const auto testShardSetIt = TestShardSets.find(pathId);
    Y_ABORT_UNLESS(testShardSetIt != TestShardSets.end());
    const auto testShardSet = testShardSetIt->second;
    Y_ABORT_UNLESS(testShardSet);

    NKikimrSchemeOp::TTestShardSetDescription description;
    for (const auto& [shardIdx, tabletId] : testShardSet->TestShards) {
        auto* shardDesc = description.AddShards();
        shardDesc->SetShardIdx(ui64(shardIdx.GetLocalId()));
        shardDesc->SetTabletId(ui64(tabletId));
    }
    TString serializedTestShards;
    Y_ABORT_UNLESS(description.SerializeToString(&serializedTestShards));

    TString serializedCmdInitialize;
    Y_ABORT_UNLESS(testShardSet->CmdInitialize.SerializeToString(&serializedCmdInitialize));

    db.Table<Schema::TestShardSet>().Key(pathId.LocalPathId).Update(
        NIceDb::TUpdate<Schema::TestShardSet::AlterVersion>(testShardSet->AlterVersion),
        NIceDb::TUpdate<Schema::TestShardSet::TestShards>(serializedTestShards),
        NIceDb::TUpdate<Schema::TestShardSet::CmdInitialize>(serializedCmdInitialize)
    );
}

void TSchemeShard::PersistRemoveTestShardSet(NIceDb::TNiceDb& db, TPathId pathId) {
    Y_ABORT_UNLESS(IsLocalId(pathId));
    if (const auto it = TestShardSets.find(pathId); it != TestShardSets.end()) {
        TestShardSets.erase(pathId);
    }
    db.Table<Schema::TestShardSet>().Key(pathId.LocalPathId).Delete();
}

void TSchemeShard::PersistRemoveRtmrVolume(NIceDb::TNiceDb &db, TPathId pathId) {
    Y_ABORT_UNLESS(IsLocalId(pathId));

    auto it = RtmrVolumes.find(pathId);
    if (it != RtmrVolumes.end()) {
        TRtmrVolumeInfo::TPtr rtmrVol = it->second;

        for (const auto& partition : rtmrVol->Partitions) {
            db.Table<Schema::RTMRPartitions>().Key(pathId.LocalPathId, partition.second->ShardIdx.GetLocalId()).Delete();
        }

        RtmrVolumes.erase(pathId);
    }

    db.Table<Schema::RtmrVolumes>().Key(pathId.LocalPathId).Delete();
}

void TSchemeShard::PersistSolomonVolume(NIceDb::TNiceDb &db, TPathId pathId, const TSolomonVolumeInfo::TPtr solomonVol) {
    Y_ABORT_UNLESS(IsLocalId(pathId));

    db.Table<Schema::SolomonVolumes>().Key(pathId.LocalPathId).Update(
        NIceDb::TUpdate<Schema::SolomonVolumes::Version>(solomonVol->Version));

    db.Table<Schema::AlterSolomonVolumes>().Key(pathId.OwnerId, pathId.LocalPathId).Delete();

    for (const auto& part: solomonVol->Partitions) {
        db.Table<Schema::SolomonPartitions>().Key(pathId.LocalPathId, part.first.GetLocalId()).Update(
            NIceDb::TUpdate<Schema::SolomonPartitions::PartitionId>(part.second->PartitionId));

        db.Table<Schema::AlterSolomonPartitions>()
            .Key(
                pathId.OwnerId, pathId.LocalPathId,
                part.first.GetOwnerId(), part.first.GetLocalId())
            .Delete();
    }
}

void TSchemeShard::PersistRemoveSolomonVolume(NIceDb::TNiceDb &db, TPathId pathId) {
    Y_ABORT_UNLESS(IsLocalId(pathId));

    auto it = SolomonVolumes.find(pathId);
    if (it != SolomonVolumes.end()) {
        TSolomonVolumeInfo::TPtr solomonVol = it->second;

        if (solomonVol->AlterData) {
            for (const auto& part : solomonVol->AlterData->Partitions) {
                db.Table<Schema::AlterSolomonPartitions>()
                    .Key(
                        pathId.OwnerId, pathId.LocalPathId,
                        part.first.GetOwnerId(), part.first.GetLocalId())
                    .Delete();
            }
            db.Table<Schema::AlterSolomonVolumes>().Key(pathId.OwnerId, pathId.LocalPathId).Delete();
        }

        for (const auto& part : solomonVol->Partitions) {
            db.Table<Schema::SolomonPartitions>().Key(pathId.LocalPathId, part.first.GetLocalId()).Delete();
        }

        SolomonVolumes.erase(pathId);
    }

    db.Table<Schema::SolomonVolumes>().Key(pathId.LocalPathId).Delete();
}

void TSchemeShard::PersistAlterSolomonVolume(NIceDb::TNiceDb &db, TPathId pathId, const TSolomonVolumeInfo::TPtr solomonVol) {
    Y_ABORT_UNLESS(IsLocalId(pathId));
    Y_ABORT_UNLESS(solomonVol->AlterData);


    db.Table<Schema::AlterSolomonVolumes>().Key(pathId.OwnerId, pathId.LocalPathId).Update(
            NIceDb::TUpdate<Schema::AlterSolomonVolumes::Version>(solomonVol->AlterData->Version));

    for (const auto& part: solomonVol->AlterData->Partitions) {
        db.Table<Schema::AlterSolomonPartitions>()
            .Key(
                pathId.OwnerId, pathId.LocalPathId,
                part.first.GetOwnerId(), part.first.GetLocalId())
            .Update(
                NIceDb::TUpdate<Schema::AlterSolomonPartitions::PartitionId>(part.second->PartitionId));
    }
}

void TSchemeShard::PersistAddTxDependency(NIceDb::TNiceDb& db, const TTxId parentOpId, const TTxId opId) {
    db.Table<Schema::TxDependencies>().Key(parentOpId, opId).Update();
}

void TSchemeShard::PersistRemoveTxDependency(NIceDb::TNiceDb& db, TTxId opId, TTxId dependentOpId) {
    db.Table<Schema::TxDependencies>().Key(opId, dependentOpId).Delete();
}

void TSchemeShard::PersistUpdateTxShard(NIceDb::TNiceDb& db, TOperationId opId, TShardIdx shardIdx, ui32 operation) {
    if (shardIdx.GetOwnerId() == TabletID()) {
        db.Table<Schema::TxShardsV2>().Key(opId.GetTxId(), opId.GetSubTxId(), shardIdx.GetLocalId()).Update(
            NIceDb::TUpdate<Schema::TxShardsV2::Operation>(operation));
    } else {
        db.Table<Schema::MigratedTxShards>().Key(opId.GetTxId(), opId.GetSubTxId(), shardIdx.GetOwnerId(), shardIdx.GetLocalId()).Update(
            NIceDb::TUpdate<Schema::MigratedTxShards::Operation>(operation));
    }
}

void TSchemeShard::PersistRemoveTxShard(NIceDb::TNiceDb& db, TOperationId opId, TShardIdx shardIdx) {
    if (FirstSubTxId == opId.GetSubTxId()) {
        db.Table<Schema::TxShards>().Key(opId.GetTxId(), shardIdx.GetLocalId()).Delete();
    }

    if (shardIdx.GetOwnerId() == TabletID()) {
        db.Table<Schema::TxShardsV2>().Key(opId.GetTxId(), opId.GetSubTxId(), shardIdx.GetLocalId()).Delete();
    }

    db.Table<Schema::MigratedTxShards>().Key(opId.GetTxId(), opId.GetSubTxId(), shardIdx.GetOwnerId(), shardIdx.GetLocalId()).Delete();
}

void TSchemeShard::PersistUpdateNextPathId(NIceDb::TNiceDb& db) const {
    db.Table<Schema::SysParams>().Key(Schema::SysParam_NextPathId).Update(
                NIceDb::TUpdate<Schema::SysParams::Value>(ToString(NextLocalPathId)));
}

void TSchemeShard::PersistUpdateNextShardIdx(NIceDb::TNiceDb& db) const {
    db.Table<Schema::SysParams>().Key(Schema::SysParam_NextShardIdx).Update(
                NIceDb::TUpdate<Schema::SysParams::Value>(ToString(NextLocalShardIdx)));
}

void TSchemeShard::BumpDatabaseSchemaVersion(NIceDb::TNiceDb& db) {
    ++DatabaseSchemaVersion;
    db.Table<Schema::SysParams>().Key(Schema::SysParam_DatabaseSchemaVersion).Update(
        NIceDb::TUpdate<Schema::SysParams::Value>(ToString(DatabaseSchemaVersion)));
}

void TSchemeShard::PersistParentDomain(NIceDb::TNiceDb& db, TPathId parentDomain) const {
    db.Table<Schema::SysParams>().Key(Schema::SysParam_ParentDomainSchemeShard).Update(
        NIceDb::TUpdate<Schema::SysParams::Value>(ToString(parentDomain.OwnerId)));

    db.Table<Schema::SysParams>().Key(Schema::SysParam_ParentDomainPathId).Update(
        NIceDb::TUpdate<Schema::SysParams::Value>(ToString(parentDomain.LocalPathId)));
}

void TSchemeShard::PersistParentDomainEffectiveACL(NIceDb::TNiceDb& db, const TString& owner, const TString& effectiveACL, ui64 effectiveACLVersion) const {
    db.Table<Schema::SysParams>().Key(Schema::SysParam_ParentDomainOwner).Update(
        NIceDb::TUpdate<Schema::SysParams::Value>(owner));

    db.Table<Schema::SysParams>().Key(Schema::SysParam_ParentDomainEffectiveACL).Update(
        NIceDb::TUpdate<Schema::SysParams::Value>(effectiveACL));

    db.Table<Schema::SysParams>().Key(Schema::SysParam_ParentDomainEffectiveACLVersion).Update(
        NIceDb::TUpdate<Schema::SysParams::Value>(ToString(effectiveACLVersion)));
}

void TSchemeShard::PersistShardMapping(NIceDb::TNiceDb& db, TShardIdx shardIdx, TTabletId tabletId, TPathId pathId, TTxId txId, TTabletTypes::EType type) {
    if (IsLocalId(shardIdx)) {
        db.Table<Schema::Shards>().Key(shardIdx.GetLocalId()).Update(
                NIceDb::TUpdate<Schema::Shards::TabletId>(tabletId),
                NIceDb::TUpdate<Schema::Shards::OwnerPathId>(pathId.OwnerId),
                NIceDb::TUpdate<Schema::Shards::PathId>(pathId.LocalPathId),
                NIceDb::TUpdate<Schema::Shards::LastTxId>(txId),
                NIceDb::TUpdate<Schema::Shards::TabletType>(type));
    } else {
        db.Table<Schema::MigratedShards>().Key(shardIdx.GetOwnerId(), shardIdx.GetLocalId()).Update(
            NIceDb::TUpdate<Schema::MigratedShards::TabletId>(tabletId),
            NIceDb::TUpdate<Schema::MigratedShards::OwnerPathId>(pathId.OwnerId),
            NIceDb::TUpdate<Schema::MigratedShards::LocalPathId>(pathId.LocalPathId),
            NIceDb::TUpdate<Schema::MigratedShards::LastTxId>(txId),
            NIceDb::TUpdate<Schema::MigratedShards::TabletType>(type));
    }
}

void TSchemeShard::PersistAdoptedShardMapping(NIceDb::TNiceDb& db, TShardIdx shardIdx, TTabletId tabletId, ui64 prevOwner, TLocalShardIdx prevShardIdx) {
    Y_ABORT_UNLESS(IsLocalId(shardIdx));
    db.Table<Schema::AdoptedShards>().Key(shardIdx.GetLocalId()).Update(
            NIceDb::TUpdate<Schema::AdoptedShards::PrevOwner>(prevOwner),
            NIceDb::TUpdate<Schema::AdoptedShards::PrevShardIdx>(prevShardIdx),
            NIceDb::TUpdate<Schema::AdoptedShards::TabletId>(tabletId));
}

void TSchemeShard::PersistShardPathId(NIceDb::TNiceDb& db, TShardIdx shardIdx, TPathId pathId) {
    if (IsLocalId(shardIdx)) {
        db.Table<Schema::Shards>().Key(shardIdx.GetLocalId()).Update(
                NIceDb::TUpdate<Schema::Shards::OwnerPathId>(pathId.OwnerId),
                NIceDb::TUpdate<Schema::Shards::PathId>(pathId.LocalPathId));
    } else {
        db.Table<Schema::MigratedShards>().Key(shardIdx.GetOwnerId(), shardIdx.GetLocalId()).Update(
            NIceDb::TUpdate<Schema::MigratedShards::OwnerPathId>(pathId.OwnerId),
            NIceDb::TUpdate<Schema::MigratedShards::LocalPathId>(pathId.LocalPathId));
    }
}

void TSchemeShard::PersistAddSharedShard(NIceDb::TNiceDb& db, TShardIdx shardIdx, TPathId pathId) {
    db.Table<Schema::SharedShards>().Key(shardIdx.GetLocalId(), pathId.OwnerId, pathId.LocalPathId).Update();
}

void TSchemeShard::PersistRemoveSharedShard(NIceDb::TNiceDb& db, TShardIdx shardIdx, TPathId pathId) {
    db.Table<Schema::SharedShards>().Key(shardIdx.GetLocalId(), pathId.OwnerId, pathId.LocalPathId).Delete();
}

void TSchemeShard::PersistSharedShardTx(NIceDb::TNiceDb& db, TShardIdx shardIdx, TPathId pathId, TTxId txId) {
    db.Table<Schema::SharedShards>().Key(shardIdx.GetLocalId(), pathId.OwnerId, pathId.LocalPathId).Update(
        NIceDb::TUpdate<Schema::SharedShards::LastTxId>(ui64(txId)));
}

void TSchemeShard::PersistDeleteAdopted(NIceDb::TNiceDb& db, TShardIdx shardIdx) {
    Y_ABORT_UNLESS(IsLocalId(shardIdx));
    db.Table<Schema::AdoptedShards>().Key(shardIdx.GetLocalId()).Delete();
}

void TSchemeShard::PersistShardTx(NIceDb::TNiceDb& db, TShardIdx shardIdx, TTxId txId) {
    if (shardIdx.GetOwnerId() == TabletID()) {
        db.Table<Schema::Shards>().Key(shardIdx.GetLocalId()).Update(
                NIceDb::TUpdate<Schema::Shards::LastTxId>(txId));
    } else {
        db.Table<Schema::MigratedShards>().Key(shardIdx.GetOwnerId(), shardIdx.GetLocalId()).Update(
            NIceDb::TUpdate<Schema::MigratedShards::LastTxId>(txId));
    }
}

void TSchemeShard::PersistShardsToDelete(NIceDb::TNiceDb& db, const THashSet<TShardIdx>& shardsIdxs) {
    for (auto& shardIdx : shardsIdxs) {
        if (shardIdx.GetOwnerId() == TabletID()) {
            db.Table<Schema::ShardsToDelete>().Key(shardIdx.GetLocalId()).Update();
        } else {
            db.Table<Schema::MigratedShardsToDelete>().Key(shardIdx.GetOwnerId(), shardIdx.GetLocalId()).Update();
        }
    }
}

void TSchemeShard::PersistSystemShardsToDelete(NIceDb::TNiceDb& db, const THashSet<TShardIdx>& shardsIdxs) {
    for (auto& shardIdx : shardsIdxs) {
        Y_ABORT_UNLESS(IsLocalId(shardIdx));
        db.Table<Schema::SystemShardsToDelete>().Key(shardIdx.GetLocalId()).Update();
    }
}

void TSchemeShard::PersistShardDeleted(NIceDb::TNiceDb& db, TShardIdx shardIdx, const TChannelsBindings& bindedChannels) {
    if (shardIdx.GetOwnerId() == TabletID()) {
        db.Table<Schema::ShardsToDelete>().Key(shardIdx.GetLocalId()).Delete();
        db.Table<Schema::SystemShardsToDelete>().Key(shardIdx.GetLocalId()).Delete();
        db.Table<Schema::Shards>().Key(shardIdx.GetLocalId()).Delete();
        for (ui32 channelId = 0; channelId < bindedChannels.size(); ++channelId) {
            db.Table<Schema::ChannelsBinding>().Key(shardIdx.GetLocalId(), channelId).Delete();
        }
        db.Table<Schema::TableShardPartitionConfigs>().Key(shardIdx.GetLocalId()).Delete();
    }

    db.Table<Schema::MigratedShardsToDelete>().Key(shardIdx.GetOwnerId(), shardIdx.GetLocalId()).Delete();
    db.Table<Schema::MigratedShards>().Key(shardIdx.GetOwnerId(), shardIdx.GetLocalId()).Delete();
    for (ui32 channelId = 0; channelId < bindedChannels.size(); ++channelId) {
        db.Table<Schema::MigratedChannelsBinding>().Key(shardIdx.GetOwnerId(), shardIdx.GetLocalId(), channelId).Delete();
    }
    db.Table<Schema::MigratedTableShardPartitionConfigs>().Key(shardIdx.GetOwnerId(), shardIdx.GetLocalId()).Delete();
}

void TSchemeShard::PersistUnknownShardDeleted(NIceDb::TNiceDb& db, TShardIdx shardIdx) {
    if (shardIdx.GetOwnerId() == TabletID()) {
        db.Table<Schema::ShardsToDelete>().Key(shardIdx.GetLocalId()).Delete();
        db.Table<Schema::SystemShardsToDelete>().Key(shardIdx.GetLocalId()).Delete();
    }

    db.Table<Schema::MigratedShardsToDelete>().Key(shardIdx.GetOwnerId(), shardIdx.GetLocalId()).Delete();
}

void TSchemeShard::PersistTxShardStatus(NIceDb::TNiceDb& db, TOperationId opId, TShardIdx shardIdx, const TTxState::TShardStatus& status) {
    db.Table<Schema::TxShardStatus>()
        .Key(opId.GetTxId(), shardIdx.GetOwnerId(), shardIdx.GetLocalId())
        .Update(
            NIceDb::TUpdate<Schema::TxShardStatus::Success>(status.Success),
            NIceDb::TUpdate<Schema::TxShardStatus::Error>(status.Error),
            NIceDb::TUpdate<Schema::TxShardStatus::BytesProcessed>(status.BytesProcessed),
            NIceDb::TUpdate<Schema::TxShardStatus::RowsProcessed>(status.RowsProcessed),
            NIceDb::TUpdate<Schema::TxShardStatus::DataDigest>(status.DataDigest)
        );
}

NKikimrSchemeOp::TChangefeedUnderlyingTopics ConvertChangefeedUnderlyingTopics(
    const google::protobuf::RepeatedPtrField<NKikimrSchemeOp::TPathDescription>& changefeedUnderlyingTopics
) {
    NKikimrSchemeOp::TChangefeedUnderlyingTopics result;
    for (const auto& x : changefeedUnderlyingTopics) {
        *result.AddChangefeedUnderlyingTopics() = x;
    }
    return result;
}

static TString SerializeIfPresent(bool present, const google::protobuf::Message& message) {
    return present ? message.SerializeAsString() : TString();
}

void TSchemeShard::PersistBackupSettings(
        NIceDb::TNiceDb& db,
        TPathId pathId,
        const NKikimrSchemeOp::TBackupTask& settings)
{
    // NULL means that the DataShard chooses prefixes. An explicitly empty plan
    // means that the backup must list no materialized indexes, including after reboot.
    const TString prefixBytes = settings.GetIndexExportPrefixes().SerializeAsString();
    const auto prefixUpdate = [&]<class TColumn>() -> NIceDb::TUpdateOp {
        if (settings.HasIndexExportPrefixes()) {
            return NIceDb::TUpdate<TColumn>(prefixBytes);
        }
        return NIceDb::TNull<TColumn>();
    };

#define PERSIST_BACKUP_SETTINGS(Kind) \
    if (settings.Has##Kind()) { \
        if (IsLocalId(pathId)) { \
            db.Table<Schema::BackupSettings>().Key(pathId.LocalPathId).Update( \
                NIceDb::TUpdate<Schema::BackupSettings::TableName>(settings.GetTableName()), \
                NIceDb::TUpdate<Schema::BackupSettings::Kind>(settings.Get##Kind().SerializeAsString()), \
                NIceDb::TUpdate<Schema::BackupSettings::ScanSettings>(settings.GetScanSettings().SerializeAsString()), \
                NIceDb::TUpdate<Schema::BackupSettings::NeedToBill>(settings.GetNeedToBill()), \
                NIceDb::TUpdate<Schema::BackupSettings::TableDescription>(settings.GetTable().SerializeAsString()), \
                NIceDb::TUpdate<Schema::BackupSettings::ChangefeedUnderlyingTopics>(ConvertChangefeedUnderlyingTopics(settings.GetChangefeedUnderlyingTopics()).SerializeAsString()), \
                NIceDb::TUpdate<Schema::BackupSettings::NumberOfRetries>(settings.GetNumberOfRetries()), \
                NIceDb::TUpdate<Schema::BackupSettings::EnableChecksums>(settings.GetEnableChecksums()), \
                NIceDb::TUpdate<Schema::BackupSettings::EnablePermissions>(settings.GetEnablePermissions()), \
                NIceDb::TUpdate<Schema::BackupSettings::EncryptionSettings>(SerializeIfPresent(settings.HasEncryptionSettings(), settings.GetEncryptionSettings())), \
                NIceDb::TUpdate<Schema::BackupSettings::Compression>(SerializeIfPresent(settings.HasCompression(), settings.GetCompression())), \
                prefixUpdate.operator()<Schema::BackupSettings::IndexExportPrefixes>()); \
        } else { \
            db.Table<Schema::MigratedBackupSettings>().Key(pathId.OwnerId, pathId.LocalPathId).Update( \
                NIceDb::TUpdate<Schema::MigratedBackupSettings::TableName>(settings.GetTableName()), \
                NIceDb::TUpdate<Schema::MigratedBackupSettings::Kind>(settings.Get##Kind().SerializeAsString()), \
                NIceDb::TUpdate<Schema::MigratedBackupSettings::ScanSettings>(settings.GetScanSettings().SerializeAsString()), \
                NIceDb::TUpdate<Schema::MigratedBackupSettings::NeedToBill>(settings.GetNeedToBill()), \
                NIceDb::TUpdate<Schema::MigratedBackupSettings::TableDescription>(settings.GetTable().SerializeAsString()), \
                NIceDb::TUpdate<Schema::MigratedBackupSettings::ChangefeedUnderlyingTopics>(ConvertChangefeedUnderlyingTopics(settings.GetChangefeedUnderlyingTopics()).SerializeAsString()), \
                NIceDb::TUpdate<Schema::MigratedBackupSettings::NumberOfRetries>(settings.GetNumberOfRetries()), \
                NIceDb::TUpdate<Schema::MigratedBackupSettings::EnableChecksums>(settings.GetEnableChecksums()), \
                NIceDb::TUpdate<Schema::MigratedBackupSettings::EnablePermissions>(settings.GetEnablePermissions()), \
                NIceDb::TUpdate<Schema::MigratedBackupSettings::EncryptionSettings>(SerializeIfPresent(settings.HasEncryptionSettings(), settings.GetEncryptionSettings())), \
                NIceDb::TUpdate<Schema::MigratedBackupSettings::Compression>(SerializeIfPresent(settings.HasCompression(), settings.GetCompression())), \
                prefixUpdate.operator()<Schema::MigratedBackupSettings::IndexExportPrefixes>()); \
        } \
    }

    PERSIST_BACKUP_SETTINGS(YTSettings)
    PERSIST_BACKUP_SETTINGS(S3Settings)
    PERSIST_BACKUP_SETTINGS(FSSettings)

#undef PERSIST_BACKUP_SETTINGS
}

void TSchemeShard::PersistCompletedBackupRestore(NIceDb::TNiceDb& db, TTxId txId, const TTxState& txState, const TTableInfo::TBackupRestoreResult& info, TTableInfo::TBackupRestoreResult::EKind kind) {
    TPathId pathId = txState.TargetPathId;

    if (IsLocalId(pathId)) {
        auto row = db.Table<Schema::CompletedBackups>().Key(
            pathId.LocalPathId, txId, info.CompletionDateTime);
        row.Update(
            NIceDb::TUpdate<Schema::CompletedBackups::TotalShardCount>(info.TotalShardCount),
            NIceDb::TUpdate<Schema::CompletedBackups::SuccessShardCount>(info.SuccessShardCount),
            NIceDb::TUpdate<Schema::CompletedBackups::StartTime>(info.StartDateTime),
            NIceDb::TUpdate<Schema::CompletedBackups::DataTotalSize>(txState.DataTotalSize),
            NIceDb::TUpdate<Schema::CompletedBackups::Kind>(static_cast<ui8>(kind)));
        if (info.TableDigest) {
            row.Update<Schema::CompletedBackups::TableDigest>(info.TableDigest);
        }
    } else {
        auto row = db.Table<Schema::MigratedCompletedBackups>().Key(
            pathId.OwnerId, pathId.LocalPathId, txId, info.CompletionDateTime);
        row.Update(
            NIceDb::TUpdate<Schema::MigratedCompletedBackups::TotalShardCount>(
                info.TotalShardCount),
            NIceDb::TUpdate<Schema::MigratedCompletedBackups::SuccessShardCount>(
                info.SuccessShardCount),
            NIceDb::TUpdate<Schema::MigratedCompletedBackups::StartTime>(info.StartDateTime),
            NIceDb::TUpdate<Schema::MigratedCompletedBackups::DataTotalSize>(txState.DataTotalSize),
            NIceDb::TUpdate<Schema::MigratedCompletedBackups::Kind>(static_cast<ui8>(kind)));
        if (info.TableDigest) {
            row.Update<Schema::MigratedCompletedBackups::TableDigest>(info.TableDigest);
        }
    }
}

void TSchemeShard::PersistCompletedBackup(NIceDb::TNiceDb& db, TTxId txId, const TTxState& txState, const TTableInfo::TBackupRestoreResult& backupInfo) {
    PersistCompletedBackupRestore(db, txId, txState, backupInfo, TTableInfo::TBackupRestoreResult::EKind::Backup);
}

void TSchemeShard::PersistCompletedRestore(NIceDb::TNiceDb& db, TTxId txId, const TTxState& txState, const TTableInfo::TBackupRestoreResult& restoreInfo) {
    PersistCompletedBackupRestore(db, txId, txState, restoreInfo, TTableInfo::TBackupRestoreResult::EKind::Restore);
}

void TSchemeShard::PersistBackupDone(NIceDb::TNiceDb& db, TPathId pathId) {
    if (IsLocalId(pathId)) {
        db.Table<Schema::BackupSettings>().Key(pathId.LocalPathId).Delete();
    }

    db.Table<Schema::MigratedBackupSettings>().Key(pathId.OwnerId, pathId.LocalPathId).Delete();
}

void TSchemeShard::PersistBlockStorePartition(NIceDb::TNiceDb& db, TPathId pathId, ui32 partitionId, TShardIdx shardIdx, ui64 version)
{
    Y_ABORT_UNLESS(IsLocalId(pathId));
    db.Table<Schema::BlockStorePartitions>().Key(pathId.LocalPathId, partitionId).Update(
        NIceDb::TUpdate<Schema::BlockStorePartitions::ShardIdx>(shardIdx.GetLocalId()),
        NIceDb::TUpdate<Schema::BlockStorePartitions::AlterVersion>(version));
}

void TSchemeShard::PersistBlockStoreVolume(NIceDb::TNiceDb& db, TPathId pathId, const TBlockStoreVolumeInfo::TPtr volume)
{
    Y_ABORT_UNLESS(IsLocalId(pathId));

    TString volumeConfig;
    Y_PROTOBUF_SUPPRESS_NODISCARD volume->VolumeConfig.SerializeToString(&volumeConfig);
    db.Table<Schema::BlockStoreVolumes>().Key(pathId.LocalPathId).Update(
        NIceDb::TUpdate<Schema::BlockStoreVolumes::VolumeConfig>(volumeConfig),
        NIceDb::TUpdate<Schema::BlockStoreVolumes::AlterVersion>(volume->AlterVersion),
        NIceDb::TUpdate<Schema::BlockStoreVolumes::MountToken>(volume->MountToken));
}

void TSchemeShard::PersistBlockStoreVolumeMountToken(NIceDb::TNiceDb& db, TPathId pathId, const TBlockStoreVolumeInfo::TPtr volume)
{
    Y_ABORT_UNLESS(IsLocalId(pathId));
    db.Table<Schema::BlockStoreVolumes>().Key(pathId.LocalPathId).Update(
        NIceDb::TUpdate<Schema::BlockStoreVolumes::MountToken>(volume->MountToken),
        NIceDb::TUpdate<Schema::BlockStoreVolumes::TokenVersion>(volume->TokenVersion));
}

void TSchemeShard::PersistAddBlockStoreVolumeAlter(NIceDb::TNiceDb& db, TPathId pathId, const TBlockStoreVolumeInfo::TPtr volume)
{
    Y_ABORT_UNLESS(IsLocalId(pathId));

    TString volumeConfig;
    Y_PROTOBUF_SUPPRESS_NODISCARD volume->VolumeConfig.SerializeToString(&volumeConfig);
    db.Table<Schema::BlockStoreVolumeAlters>().Key(pathId.LocalPathId).Update(
        NIceDb::TUpdate<Schema::BlockStoreVolumeAlters::VolumeConfig>(volumeConfig),
        NIceDb::TUpdate<Schema::BlockStoreVolumeAlters::AlterVersion>(volume->AlterVersion),
        NIceDb::TUpdate<Schema::BlockStoreVolumeAlters::PartitionCount>(volume->DefaultPartitionCount));
}

void TSchemeShard::PersistRemoveBlockStoreVolumeAlter(NIceDb::TNiceDb& db, TPathId pathId)
{
    Y_ABORT_UNLESS(IsLocalId(pathId));
    db.Table<Schema::BlockStoreVolumeAlters>().Key(pathId.LocalPathId).Delete();
}

void TSchemeShard::PersistRemoveBlockStorePartition(NIceDb::TNiceDb& db, TPathId pathId, ui32 partitionId)
{
    Y_ABORT_UNLESS(IsLocalId(pathId));
    db.Table<Schema::BlockStorePartitions>().Key(pathId.LocalPathId, partitionId).Delete();
}

void TSchemeShard::PersistRemoveBlockStoreVolume(NIceDb::TNiceDb& db, TPathId pathId)
{
    Y_ABORT_UNLESS(IsLocalId(pathId));

    if (BlockStoreVolumes.contains(pathId)) {
        auto volume = BlockStoreVolumes.at(pathId);

        if (volume->AlterData) {
            PersistRemoveBlockStoreVolumeAlter(db, pathId);
        }

        for (auto& shard : volume->Shards) {
            const auto& part = shard.second;
            PersistRemoveBlockStorePartition(db, pathId, part->PartitionId);
        }

        BlockStoreVolumes.erase(pathId);

    }

    db.Table<Schema::BlockStoreVolumes>().Key(pathId.LocalPathId).Delete();
}

void TSchemeShard::PersistFileStoreInfo(NIceDb::TNiceDb& db, TPathId pathId, const TFileStoreInfo::TPtr fs)
{
    Y_ABORT_UNLESS(IsLocalId(pathId));

    TString config;
    Y_PROTOBUF_SUPPRESS_NODISCARD fs->Config.SerializeToString(&config);

    db.Table<Schema::FileStoreInfos>()
        .Key(pathId.LocalPathId)
        .Update(
            NIceDb::TUpdate<Schema::FileStoreInfos::Config>(config),
            NIceDb::TUpdate<Schema::FileStoreInfos::Version>(fs->Version));
}

void TSchemeShard::PersistAddFileStoreAlter(NIceDb::TNiceDb& db, TPathId pathId, const TFileStoreInfo::TPtr fs)
{
    Y_ABORT_UNLESS(IsLocalId(pathId));

    TString config;
    Y_PROTOBUF_SUPPRESS_NODISCARD fs->AlterConfig->SerializeToString(&config);

    db.Table<Schema::FileStoreAlters>()
        .Key(pathId.LocalPathId)
        .Update(
            NIceDb::TUpdate<Schema::FileStoreAlters::Config>(config),
            NIceDb::TUpdate<Schema::FileStoreAlters::Version>(fs->AlterVersion));
}

void TSchemeShard::PersistRemoveFileStoreAlter(NIceDb::TNiceDb& db, TPathId pathId)
{
    Y_ABORT_UNLESS(IsLocalId(pathId));

    db.Table<Schema::FileStoreAlters>()
        .Key(pathId.LocalPathId)
        .Delete();
}

void TSchemeShard::PersistRemoveFileStoreInfo(NIceDb::TNiceDb& db, TPathId pathId)
{
    Y_ABORT_UNLESS(IsLocalId(pathId));

    if (FileStoreInfos.contains(pathId)) {
        auto fs = FileStoreInfos.at(pathId);

        if (fs->AlterConfig) {
            PersistRemoveFileStoreAlter(db, pathId);
        }

        FileStoreInfos.erase(pathId);
    }

    db.Table<Schema::FileStoreInfos>()
        .Key(pathId.LocalPathId)
        .Delete();
}

void TSchemeShard::PersistOlapStore(NIceDb::TNiceDb& db, TPathId pathId, const TOlapStoreInfo& storeInfo, bool isAlter)
{
    Y_ABORT_UNLESS(IsLocalId(pathId));

    TString serialized;
    TString serializedSharding;
    Y_ABORT_UNLESS(storeInfo.GetDescription().SerializeToString(&serialized));
    Y_ABORT_UNLESS(storeInfo.Sharding.SerializeToString(&serializedSharding));

    if (isAlter) {
        db.Table<Schema::OlapStoresAlters>().Key(pathId.LocalPathId).Update(
            NIceDb::TUpdate<Schema::OlapStoresAlters::AlterVersion>(storeInfo.GetAlterVersion()),
            NIceDb::TUpdate<Schema::OlapStoresAlters::Description>(serialized),
            NIceDb::TUpdate<Schema::OlapStoresAlters::Sharding>(serializedSharding));
        if (storeInfo.AlterBody) {
            TString serializedAlterBody;
            Y_ABORT_UNLESS(storeInfo.AlterBody->SerializeToString(&serializedAlterBody));
            db.Table<Schema::OlapStoresAlters>().Key(pathId.LocalPathId).Update(
                NIceDb::TUpdate<Schema::OlapStoresAlters::AlterBody>(serializedAlterBody));
        }
    } else {
        db.Table<Schema::OlapStores>().Key(pathId.LocalPathId).Update(
            NIceDb::TUpdate<Schema::OlapStores::AlterVersion>(storeInfo.GetAlterVersion()),
            NIceDb::TUpdate<Schema::OlapStores::Description>(serialized),
            NIceDb::TUpdate<Schema::OlapStores::Sharding>(serializedSharding));
    }
}

void TSchemeShard::PersistOlapStoreRemove(NIceDb::TNiceDb& db, TPathId pathId, bool isAlter)
{
    Y_ABORT_UNLESS(IsLocalId(pathId));

    if (isAlter) {
        db.Table<Schema::OlapStoresAlters>().Key(pathId.LocalPathId).Delete();
        return;
    }

    if (!OlapStores.contains(pathId)) {
        return;
    }

    auto storeInfo = OlapStores.at(pathId);
    if (storeInfo->AlterData) {
        PersistOlapStoreAlterRemove(db, pathId);
    }

    db.Table<Schema::OlapStores>().Key(pathId.LocalPathId).Delete();
    OlapStores.erase(pathId);
}

void TSchemeShard::PersistOlapStoreAlter(NIceDb::TNiceDb& db, TPathId pathId, const TOlapStoreInfo& storeInfo)
{
    PersistOlapStore(db, pathId, storeInfo, true);
}

void TSchemeShard::PersistOlapStoreAlterRemove(NIceDb::TNiceDb& db, TPathId pathId)
{
    PersistOlapStoreRemove(db, pathId, true);
}

void TSchemeShard::PersistColumnTable(NIceDb::TNiceDb& db, TPathId pathId, const TColumnTableInfo& tableInfo, bool isAlter)
{
    Y_ABORT_UNLESS(IsLocalId(pathId));

    TString serialized;
    TString serializedSharding;
    auto tableInfoCopy = tableInfo;
    if (tableInfo.IsStandalone()) {
        tableInfoCopy.Description.MutableSchema()->SetEngine(NKikimrSchemeOp::COLUMN_ENGINE_REPLACING_TIMESERIES);
    }

    // Keep multi-column statistics out of the Description blob
    TString serializedStatistics;
    {
        NKikimrSchemeOp::TColumnTableDescription statisticsHolder;
        statisticsHolder.MutableMultiColumnStatistics()->CopyFrom(tableInfoCopy.Description.GetMultiColumnStatistics());
        Y_ABORT_UNLESS(statisticsHolder.SerializeToString(&serializedStatistics));
        tableInfoCopy.Description.ClearMultiColumnStatistics();
    }

    Y_ABORT_UNLESS(tableInfoCopy.Description.SerializeToString(&serialized));
    Y_ABORT_UNLESS(tableInfoCopy.Description.GetSharding().SerializeToString(&serializedSharding));

    if (isAlter) {
        db.Table<Schema::ColumnTablesAlters>().Key(pathId.LocalPathId).Update(
            NIceDb::TUpdate<Schema::ColumnTablesAlters::AlterVersion>(tableInfo.AlterVersion),
            NIceDb::TUpdate<Schema::ColumnTablesAlters::Description>(serialized),
            NIceDb::TUpdate<Schema::ColumnTablesAlters::Sharding>(serializedSharding),
            NIceDb::TUpdate<Schema::ColumnTablesAlters::MultiColumnStatistics>(serializedStatistics));
        if (tableInfo.AlterBody) {
            TString serializedAlterBody;
            Y_ABORT_UNLESS(tableInfo.AlterBody->SerializeToString(&serializedAlterBody));
            db.Table<Schema::ColumnTablesAlters>().Key(pathId.LocalPathId).Update(
                NIceDb::TUpdate<Schema::ColumnTablesAlters::AlterBody>(serializedAlterBody));
        }
        if (tableInfo.StandaloneSharding) {
            TString serializedOwnedShards;
            Y_ABORT_UNLESS(tableInfo.StandaloneSharding->SerializeToString(&serializedOwnedShards));
            db.Table<Schema::ColumnTablesAlters>().Key(pathId.LocalPathId).Update(
                NIceDb::TUpdate<Schema::ColumnTablesAlters::StandaloneSharding>(serializedOwnedShards));
        }
    } else {
        db.Table<Schema::ColumnTables>().Key(pathId.LocalPathId).Update(
            NIceDb::TUpdate<Schema::ColumnTables::AlterVersion>(tableInfo.AlterVersion),
            NIceDb::TUpdate<Schema::ColumnTables::Description>(serialized),
            NIceDb::TUpdate<Schema::ColumnTables::Sharding>(serializedSharding),
            NIceDb::TUpdate<Schema::ColumnTables::IsReadOnly>(tableInfo.IsReadOnly),
            NIceDb::TUpdate<Schema::ColumnTables::MultiColumnStatistics>(serializedStatistics));
        if (tableInfo.StandaloneSharding) {
            TString serializedOwnedShards;
            Y_ABORT_UNLESS(tableInfo.StandaloneSharding->SerializeToString(&serializedOwnedShards));
            db.Table<Schema::ColumnTables>().Key(pathId.LocalPathId).Update(
                NIceDb::TUpdate<Schema::ColumnTables::StandaloneSharding>(serializedOwnedShards));
        }
    }
}

void TSchemeShard::UpdateDiskSpaceUsage(NIceDb::TNiceDb& db, TPathId pathId, const TPartitionStats& newPartitionStats, const TPartitionStats& oldPartitionStats, const TActorContext &ctx) {
    auto subDomainId = ResolvePathIdForDomain(pathId);
    auto subDomainInfo = ResolveDomainInfo(pathId);
    subDomainInfo->AggrDiskSpaceUsage(this, newPartitionStats, oldPartitionStats);

    const i64 smallBlobsBytesDelta = static_cast<i64>(newPartitionStats.SmallBlobsVolumeBytes)
        - static_cast<i64>(oldPartitionStats.SmallBlobsVolumeBytes);
    const i64 smallBlobsCountDelta = static_cast<i64>(newPartitionStats.SmallBlobsCount)
        - static_cast<i64>(oldPartitionStats.SmallBlobsCount);
    subDomainInfo->AggrSmallBlobsUsage(this, smallBlobsBytesDelta, smallBlobsCountDelta);

    if (subDomainInfo->CheckQuotas(this)) {
        PersistSubDomainState(db, subDomainId, *subDomainInfo);
        // Publish is done in a separate transaction, so we may call this directly
        TDeque<TPathId> toPublish;
        toPublish.push_back(subDomainId);
        PublishToSchemeBoard(TTxId(), std::move(toPublish), ctx);
    }
}

void TSchemeShard::PersistColumnTableRemove(NIceDb::TNiceDb& db, TPathId pathId, const TActorContext &ctx, bool skipStatsUpdate)
{
    Y_ABORT_UNLESS(IsLocalId(pathId));
    auto tablePtr = ColumnTables.at(pathId);
    if (!tablePtr) {
        return;
    }
    auto& tableInfo = *tablePtr;

    if (tableInfo.AlterData) {
        PersistColumnTableAlterRemove(db, pathId);
    }

    // Unlink table from olap store
    if (!tableInfo.IsStandalone() && tableInfo.GetOlapStorePathIdVerified()) {
        Y_ABORT_UNLESS(OlapStores.contains(tableInfo.GetOlapStorePathIdVerified()));
        auto storeInfo = OlapStores.at(tableInfo.GetOlapStorePathIdVerified());
        storeInfo->ColumnTablesUnderOperation.erase(pathId);
        storeInfo->ColumnTables.erase(pathId);
    }

    if (!skipStatsUpdate) {
        UpdateDiskSpaceUsage(db, pathId, TPartitionStats(), tableInfo.GetStats().Aggregated, ctx);
    }

    ClearBackupRestoreHistory(db, pathId, tableInfo.BackupHistory);
    ClearBackupRestoreHistory(db, pathId, tableInfo.RestoreHistory);

    if (IsLocalId(pathId)) {
        db.Table<Schema::BackupSettings>().Key(pathId.LocalPathId).Delete();
    }
    db.Table<Schema::MigratedBackupSettings>().Key(pathId.OwnerId, pathId.LocalPathId).Delete();

    db.Table<Schema::RestoreTasks>().Key(pathId.OwnerId, pathId.LocalPathId).Delete();

    db.Table<Schema::ColumnTables>().Key(pathId.LocalPathId).Delete();
    ColumnTables.Drop(pathId);
    ReleaseOwnDbRef(pathId);

    Send(SysPartitionStatsCollector, NActors::NewEvent<NSysView::TEvSysView::TEvRemoveTable>(GetDomainKey(pathId), pathId));
}

void TSchemeShard::PersistColumnTableAlter(NIceDb::TNiceDb& db, TPathId pathId, const TColumnTableInfo& tableInfo) {
    PersistColumnTable(db, pathId, tableInfo, true);
}

void TSchemeShard::PersistColumnTableAlterRemove(NIceDb::TNiceDb& db, TPathId pathId) {
    Y_ABORT_UNLESS(IsLocalId(pathId));
    db.Table<Schema::ColumnTablesAlters>().Key(pathId.LocalPathId).Delete();
}

void TSchemeShard::PersistSequence(NIceDb::TNiceDb& db, TPathId pathId, const TSequenceInfo& sequenceInfo)
{
    Y_ABORT_UNLESS(IsLocalId(pathId));

    TString serializedDescription;
    TString serializedSharding;
    Y_ABORT_UNLESS(sequenceInfo.Description.SerializeToString(&serializedDescription));
    Y_ABORT_UNLESS(sequenceInfo.Sharding.SerializeToString(&serializedSharding));

    db.Table<Schema::Sequences>().Key(pathId.LocalPathId).Update(
        NIceDb::TUpdate<Schema::Sequences::AlterVersion>(sequenceInfo.AlterVersion),
        NIceDb::TUpdate<Schema::Sequences::Description>(serializedDescription),
        NIceDb::TUpdate<Schema::Sequences::Sharding>(serializedSharding));
}

void TSchemeShard::PersistSequence(NIceDb::TNiceDb& db, TPathId pathId)
{
    Y_ABORT_UNLESS(PathsById.contains(pathId));
    TPathElement::TPtr elem = PathsById.at(pathId);

    Y_ABORT_UNLESS(Sequences.contains(pathId));
    TSequenceInfo::TPtr sequenceInfo = Sequences.at(pathId);

    Y_ABORT_UNLESS(elem->IsSequence());

    Y_ABORT_UNLESS(sequenceInfo);

    PersistSequence(db, pathId, *sequenceInfo);
}

void TSchemeShard::PersistSequenceRemove(NIceDb::TNiceDb& db, TPathId pathId)
{
    Y_ABORT_UNLESS(IsLocalId(pathId));

    if (!Sequences.contains(pathId)) {
        return;
    }

    auto sequenceInfo = Sequences.at(pathId);
    if (sequenceInfo->AlterData) {
        PersistSequenceAlterRemove(db, pathId);
        sequenceInfo->AlterData = nullptr;
    }

    db.Table<Schema::Sequences>().Key(pathId.LocalPathId).Delete();
    Sequences.erase(pathId);
}

void TSchemeShard::PersistSequenceAlter(NIceDb::TNiceDb& db, TPathId pathId, const TSequenceInfo& sequenceInfo)
{
    Y_ABORT_UNLESS(IsLocalId(pathId));

    TString serializedDescription;
    TString serializedSharding;
    Y_ABORT_UNLESS(sequenceInfo.Description.SerializeToString(&serializedDescription));
    Y_ABORT_UNLESS(sequenceInfo.Sharding.SerializeToString(&serializedSharding));

    db.Table<Schema::SequencesAlters>().Key(pathId.LocalPathId).Update(
        NIceDb::TUpdate<Schema::SequencesAlters::AlterVersion>(sequenceInfo.AlterVersion),
        NIceDb::TUpdate<Schema::SequencesAlters::Description>(serializedDescription),
        NIceDb::TUpdate<Schema::SequencesAlters::Sharding>(serializedSharding));
}

void TSchemeShard::PersistSequenceAlter(NIceDb::TNiceDb& db, TPathId pathId)
{
    Y_ABORT_UNLESS(PathsById.contains(pathId));
    TPathElement::TPtr elem = PathsById.at(pathId);

    Y_ABORT_UNLESS(Sequences.contains(pathId));
    TSequenceInfo::TPtr sequenceInfo = Sequences.at(pathId);

    Y_ABORT_UNLESS(elem->IsSequence());

    TSequenceInfo::TPtr alterData = sequenceInfo->AlterData;
    Y_ABORT_UNLESS(alterData);

    PersistSequenceAlter(db, pathId, *alterData);
}

void TSchemeShard::PersistSequenceAlterRemove(NIceDb::TNiceDb& db, TPathId pathId)
{
    Y_ABORT_UNLESS(IsLocalId(pathId));

    db.Table<Schema::SequencesAlters>().Key(pathId.LocalPathId).Delete();
}

void TSchemeShard::PersistReplication(NIceDb::TNiceDb& db, TPathId pathId, const TReplicationInfo& replicationInfo) {
    Y_ABORT_UNLESS(IsLocalId(pathId));

    TString serializedDescription;
    Y_ABORT_UNLESS(replicationInfo.Description.SerializeToString(&serializedDescription));

    db.Table<Schema::Replications>().Key(pathId.LocalPathId).Update(
        NIceDb::TUpdate<Schema::Replications::AlterVersion>(replicationInfo.AlterVersion),
        NIceDb::TUpdate<Schema::Replications::Description>(serializedDescription));
}

void TSchemeShard::PersistReplicationRemove(NIceDb::TNiceDb& db, TPathId pathId) {
    Y_ABORT_UNLESS(IsLocalId(pathId));

    if (!Replications.contains(pathId)) {
        return;
    }

    auto replicationInfo = Replications.at(pathId);
    if (replicationInfo->AlterData) {
        replicationInfo->AlterData = nullptr;
        PersistReplicationAlterRemove(db, pathId);
    }

    Replications.erase(pathId);
    db.Table<Schema::Replications>().Key(pathId.LocalPathId).Delete();
}

void TSchemeShard::PersistReplicationAlter(NIceDb::TNiceDb& db, TPathId pathId, const TReplicationInfo& replicationInfo) {
    Y_ABORT_UNLESS(IsLocalId(pathId));

    TString serializedDescription;
    Y_ABORT_UNLESS(replicationInfo.Description.SerializeToString(&serializedDescription));

    db.Table<Schema::ReplicationsAlterData>().Key(pathId.LocalPathId).Update(
        NIceDb::TUpdate<Schema::ReplicationsAlterData::AlterVersion>(replicationInfo.AlterVersion),
        NIceDb::TUpdate<Schema::ReplicationsAlterData::Description>(serializedDescription));
}

void TSchemeShard::PersistReplicationAlterRemove(NIceDb::TNiceDb& db, TPathId pathId) {
    Y_ABORT_UNLESS(IsLocalId(pathId));

    db.Table<Schema::ReplicationsAlterData>().Key(pathId.LocalPathId).Delete();
}

void TSchemeShard::PersistBlobDepot(NIceDb::TNiceDb& db, TPathId pathId, const TBlobDepotInfo& blobDepotInfo) {
    Y_ABORT_UNLESS(IsLocalId(pathId));

    TString description;
    const bool success = blobDepotInfo.Description.SerializeToString(&description);
    Y_ABORT_UNLESS(success);

    using T = Schema::BlobDepots;
    db.Table<T>().Key(pathId.LocalPathId).Update(
        NIceDb::TUpdate<T::AlterVersion>(blobDepotInfo.AlterVersion),
        NIceDb::TUpdate<T::Description>(description)
    );
}

void TSchemeShard::PersistKesusInfo(NIceDb::TNiceDb& db, TPathId pathId, const TKesusInfo::TPtr kesus)
{
    TString config;
    Y_PROTOBUF_SUPPRESS_NODISCARD kesus->Config.SerializeToString(&config);

    if (IsLocalId((pathId))) {
        db.Table<Schema::KesusInfos>().Key(pathId.LocalPathId).Update(
            NIceDb::TUpdate<Schema::KesusInfos::Config>(config),
            NIceDb::TUpdate<Schema::KesusInfos::Version>(kesus->Version));
    } else {
        db.Table<Schema::MigratedKesusInfos>().Key(pathId.OwnerId, pathId.LocalPathId).Update(
            NIceDb::TUpdate<Schema::MigratedKesusInfos::Config>(config),
            NIceDb::TUpdate<Schema::MigratedKesusInfos::Version>(kesus->Version));
    }
}

void TSchemeShard::PersistKesusVersion(NIceDb::TNiceDb &db, TPathId pathId, const TKesusInfo::TPtr kesus) {
    if (IsLocalId((pathId))) {
        db.Table<Schema::KesusInfos>().Key(pathId.LocalPathId).Update(
            NIceDb::TUpdate<Schema::KesusInfos::Version>(kesus->Version));
    } else {
        db.Table<Schema::MigratedKesusInfos>().Key(pathId.OwnerId, pathId.LocalPathId).Update(
            NIceDb::TUpdate<Schema::MigratedKesusInfos::Version>(kesus->Version));
    }
}

void TSchemeShard::PersistAddKesusAlter(NIceDb::TNiceDb& db, TPathId pathId, const TKesusInfo::TPtr kesus)
{
    Y_ABORT_UNLESS(kesus->AlterConfig);
    Y_ABORT_UNLESS(kesus->AlterVersion);
    TString config;
    Y_PROTOBUF_SUPPRESS_NODISCARD kesus->AlterConfig->SerializeToString(&config);

    if (IsLocalId((pathId))) {
        db.Table<Schema::KesusAlters>().Key(pathId.LocalPathId).Update(
            NIceDb::TUpdate<Schema::KesusAlters::Config>(config),
            NIceDb::TUpdate<Schema::KesusAlters::Version>(kesus->AlterVersion));
    } else {
        db.Table<Schema::MigratedKesusAlters>().Key(pathId.OwnerId, pathId.LocalPathId).Update(
            NIceDb::TUpdate<Schema::MigratedKesusAlters::Config>(config),
            NIceDb::TUpdate<Schema::MigratedKesusAlters::Version>(kesus->AlterVersion));
    }
}

void TSchemeShard::PersistRemoveKesusAlter(NIceDb::TNiceDb& db, TPathId pathId)
{
    if (IsLocalId((pathId))) {
        db.Table<Schema::KesusAlters>().Key(pathId.LocalPathId).Delete();
    }
    db.Table<Schema::MigratedKesusAlters>().Key(pathId.OwnerId, pathId.LocalPathId).Delete();
}

void TSchemeShard::PersistRemoveKesusInfo(NIceDb::TNiceDb& db, TPathId pathId)
{
    if (KesusInfos.contains(pathId)) {
        auto kesus = KesusInfos.at(pathId);

        if (kesus->AlterConfig) {
            PersistRemoveKesusAlter(db, pathId);
        }

        KesusInfos.erase(pathId);
    }

    if (IsLocalId(pathId)) {
        db.Table<Schema::KesusInfos>().Key(pathId.LocalPathId).Delete();
    } else {
        db.Table<Schema::MigratedKesusInfos>().Key(pathId.OwnerId, pathId.LocalPathId).Delete();
    }
}

void TSchemeShard::PersistRevertedMigration(NIceDb::TNiceDb& db, TPathId pathId, TTabletId abandonedSchemeShardId) {
    Y_ABORT_UNLESS(IsLocalId(pathId));
    db.Table<Schema::RevertedMigrations>().Key(pathId.LocalPathId, abandonedSchemeShardId).Update();
}

void TSchemeShard::ClearBackupRestoreHistory(NIceDb::TNiceDb& db, TPathId pathId, const TMap<TTxId, TTableInfo::TBackupRestoreResult>& history) {
    for (const auto& [txId, result] : history) {
        for (const auto& [shard, _] : result.ShardStatuses) {
            if (IsLocalId(shard)) {
                db.Table<Schema::ShardBackupStatus>().Key(txId, shard.GetLocalId()).Delete();
            }
            db.Table<Schema::MigratedShardBackupStatus>().Key(txId, shard.GetOwnerId(), shard.GetLocalId()).Delete();
            db.Table<Schema::TxShardStatus>().Key(txId, shard.GetOwnerId(), shard.GetLocalId()).Delete();
        }

        if (IsLocalId(pathId)) {
            db.Table<Schema::CompletedBackups>().Key(pathId.LocalPathId, txId, result.CompletionDateTime).Delete();
        }
        db.Table<Schema::MigratedCompletedBackups>().Key(pathId.OwnerId, pathId.LocalPathId, txId, result.CompletionDateTime).Delete();
    }
}

void TSchemeShard::PersistRemoveTable(NIceDb::TNiceDb& db, TPathId pathId, const TActorContext& ctx)
{
    Y_ABORT_UNLESS(PathsById.contains(pathId));
    const TPathElement::TPtr path = PathsById.at(pathId);

    if (!Tables.contains(pathId)) {
        return;
    }
    const TTableInfo::TPtr tableInfo = Tables.at(pathId);

    ClearBackupRestoreHistory(db, pathId, tableInfo->BackupHistory);
    ClearBackupRestoreHistory(db, pathId, tableInfo->RestoreHistory);

    if (IsLocalId(pathId)) {
        db.Table<Schema::BackupSettings>().Key(pathId.LocalPathId).Delete();
    }
    db.Table<Schema::MigratedBackupSettings>().Key(pathId.OwnerId, pathId.LocalPathId).Delete();

    db.Table<Schema::RestoreTasks>().Key(pathId.OwnerId, pathId.LocalPathId).Delete();

    if (tableInfo->AlterData) {
        auto& alterData = tableInfo->AlterData;
        for (auto& cItem: alterData->Columns) {
            if (pathId.OwnerId == TabletID()) {
                db.Table<Schema::ColumnAlters>().Key(pathId.LocalPathId, cItem.first).Delete();
            }
            db.Table<Schema::MigratedColumns>().Key(pathId.OwnerId, pathId.LocalPathId, cItem.first).Delete();
        }
    }

    for (auto& cItem: tableInfo->Columns) {
        if (pathId.OwnerId == TabletID()) {
            db.Table<Schema::Columns>().Key(pathId.LocalPathId, cItem.first).Delete();
        }
        db.Table<Schema::MigratedColumns>().Key(pathId.OwnerId, pathId.LocalPathId, cItem.first).Delete();
    }

    for (ui32 pNo = 0; pNo < tableInfo->GetPartitions().size(); ++pNo) {
        const auto* shardInfo = tableInfo->GetPartitions().at(pNo);

        if (tableInfo->PartitionsInShardIdxFormat) {
            db.Table<Schema::TablePartitionsByShardIdx>()
                .Key(pathId.OwnerId, pathId.LocalPathId,
                     shardInfo->ShardIdx.GetOwnerId(), shardInfo->ShardIdx.GetLocalId())
                .Delete();
            db.Table<Schema::TablePartitionStatsByShardIdx>()
                .Key(pathId.OwnerId, pathId.LocalPathId,
                     shardInfo->ShardIdx.GetOwnerId(), shardInfo->ShardIdx.GetLocalId())
                .Delete();
        } else {
            if (pathId.OwnerId == TabletID()) {
                db.Table<Schema::TablePartitions>().Key(pathId.LocalPathId, pNo).Delete();
            }
            db.Table<Schema::MigratedTablePartitions>().Key(pathId.OwnerId, pathId.LocalPathId, pNo).Delete();
        }
        db.Table<Schema::TablePartitionStats>().Key(pathId.OwnerId, pathId.LocalPathId, pNo).Delete();

        if (auto& lag = shardInfo->LastCondEraseLag) {
            TabletCounters->Percentile()[COUNTER_NUM_SHARDS_BY_TTL_LAG].DecrementFor(lag->Seconds());
            lag.Clear();
        }
    }

    for (const auto& [_, childPathId]: path->GetChildren()) {
        Y_ABORT_UNLESS(PathsById.contains(childPathId));
        auto childPath = PathsById.at(childPathId);

        if (childPath->IsTableIndex()) {
            PersistRemoveTableIndex(db, childPathId);
        }
    }

    if (pathId.OwnerId == TabletID()) {
        db.Table<Schema::Tables>().Key(pathId.LocalPathId).Delete();
    }
    db.Table<Schema::MigratedTables>().Key(pathId.OwnerId, pathId.LocalPathId).Delete();

    if (tableInfo->IsTTLEnabled()) {
        TTLEnabledTables.erase(pathId);
        TabletCounters->Simple()[COUNTER_TTL_ENABLED_TABLE_COUNT].Sub(1);
    }

    if (tableInfo->PartitionsInShardIdxFormat) {
        TabletCounters->Simple()[COUNTER_FORMAT_SHARDIDX_TABLE_COUNT].Sub(1);
    } else {
        TabletCounters->Simple()[COUNTER_FORMAT_POSITION_TABLE_COUNT].Sub(1);
    }

    if (auto it = TablesWithSnapshots.find(pathId); it != TablesWithSnapshots.end()) {
        const TVector<TTxId> snapshotIds(it->second.begin(), it->second.end());
        for (const TTxId snapshotId : snapshotIds) {
            PersistDropSnapshot(db, snapshotId, pathId);
            RemoveTableSnapshot(pathId, snapshotId);
        }
    }

    if (!tableInfo->IsBackup && !tableInfo->IsShardsStatsDetached()) {
        UpdateDiskSpaceUsage(db, pathId, TPartitionStats(), tableInfo->GetStats().Aggregated, ctx);
    }

    // sanity check: by this time compaction queue and metrics must be updated already
    for (const auto& shardIdx : tableInfo->GetPartitionStore() | std::views::keys) {
        OnShardRemoved(shardIdx);
    }

    Tables.erase(pathId);

    Send(SysPartitionStatsCollector, NActors::NewEvent<NSysView::TEvSysView::TEvRemoveTable>(GetDomainKey(pathId), pathId));
}

void TSchemeShard::PersistRemoveTableIndex(NIceDb::TNiceDb &db, TPathId pathId)
{
    Y_ABORT_UNLESS(PathsById.contains(pathId));
    const TPathElement::TPtr path = PathsById.at(pathId);

    if (!Indexes.contains(pathId)) {
        return;
    }

    const TTableIndexInfo::TPtr index = Indexes.at(pathId);
    for (ui32 kNo = 0; kNo < index->IndexKeys.size(); ++kNo) {
        if (IsLocalId(pathId)) {
            db.Table<Schema::TableIndexKeys>().Key(pathId.LocalPathId, kNo).Delete();
        }
        db.Table<Schema::MigratedTableIndexKeys>().Key(pathId.OwnerId, pathId.LocalPathId, kNo).Delete();
    }

    for (ui32 dNo = 0; dNo < index->IndexDataColumns.size(); ++dNo) {
        db.Table<Schema::TableIndexDataColumns>().Key(pathId.OwnerId, pathId.LocalPathId, dNo).Delete();
    }

    if (index->AlterData) {
        auto alterData = index->AlterData;
        for (ui32 kNo = 0; kNo < alterData->IndexKeys.size(); ++kNo) {
            db.Table<Schema::TableIndexKeysAlterData>().Key(pathId.LocalPathId, kNo).Delete();
        }

        for (ui32 dNo = 0; dNo < alterData->IndexDataColumns.size(); ++dNo) {
            db.Table<Schema::TableIndexDataColumnsAlterData>().Key(pathId.OwnerId, pathId.LocalPathId, dNo).Delete();
        }

        db.Table<Schema::TableIndexAlterData>().Key(pathId.LocalPathId).Delete();
    }

    if (IsLocalId(pathId)) {
        db.Table<Schema::TableIndex>().Key(pathId.LocalPathId).Delete();
    }
    db.Table<Schema::MigratedTableIndex>().Key(pathId.OwnerId, pathId.LocalPathId).Delete();
    Indexes.erase(pathId);
}

void TSchemeShard::PersistAddTableShardPartitionConfig(NIceDb::TNiceDb& db, TShardIdx shardIdx, const NKikimrSchemeOp::TPartitionConfig& config)
{
    TString data;
    Y_PROTOBUF_SUPPRESS_NODISCARD config.SerializeToString(&data);

    if (IsLocalId(shardIdx)) {
        db.Table<Schema::TableShardPartitionConfigs>().Key(shardIdx.GetLocalId()).Update(
            NIceDb::TUpdate<Schema::TableShardPartitionConfigs::PartitionConfig>(data));
    } else {
        db.Table<Schema::MigratedTableShardPartitionConfigs>().Key(shardIdx.GetOwnerId(), shardIdx.GetLocalId()).Update(
            NIceDb::TUpdate<Schema::MigratedTableShardPartitionConfigs::PartitionConfig>(data));
    }
}

void TSchemeShard::PersistPublishingPath(NIceDb::TNiceDb& db, TTxId txId, TPathId pathId, ui64 version) {
    // DbRefCount reference is owned by the publication container entry
    if (pathId.OwnerId == TabletID()) {
        db.Table<Schema::PublishingPaths>()
            .Key(txId, pathId.LocalPathId, version)
            .Update();
    } else {
        db.Table<Schema::MigratedPublishingPaths>()
            .Key(txId, pathId.OwnerId, pathId.LocalPathId, version)
            .Update();
    }
}

void TSchemeShard::PersistRemovePublishingPath(NIceDb::TNiceDb& db, TTxId txId, TPathId pathId, ui64 version) {
    // DbRefCount reference is released by the publication container entry erase
    if (pathId.OwnerId == TabletID()) {
        db.Table<Schema::PublishingPaths>()
            .Key(txId, pathId.LocalPathId, version)
            .Delete();
    }

    db.Table<Schema::MigratedPublishingPaths>()
        .Key(txId, pathId.OwnerId, pathId.LocalPathId, version)
        .Delete();
}

void TSchemeShard::PersistLongIncrementalRestoreOp(NIceDb::TNiceDb& db, const NKikimrSchemeOp::TLongIncrementalRestoreOp& op) {
    TString data;
    Y_PROTOBUF_SUPPRESS_NODISCARD op.SerializeToString(&data);

    db.Table<Schema::IncrementalRestoreOperations>()
        .Key(op.GetTxId())
        .Update(
            NIceDb::TUpdate<Schema::IncrementalRestoreOperations::Operation>(data));
    PersistedIncrementalRestoreOps[op.GetTxId()] = TPathId(
        op.GetBackupCollectionPathId().GetOwnerId(), op.GetBackupCollectionPathId().GetLocalId());
}

void TSchemeShard::PersistRemoveLongIncrementalRestoreOp(NIceDb::TNiceDb& db, ui64 operationId) {
    db.Table<Schema::IncrementalRestoreOperations>().Key(operationId).Delete();
    PersistedIncrementalRestoreOps.erase(operationId);
}

TTabletId TSchemeShard::GetGlobalHive() const {
    return TTabletId(AppData()->DomainsInfo->GetHive());
}

TShardIdx TSchemeShard::GetShardIdx(TTabletId tabletId) const {
    const auto* pIdx = TabletIdToShardIdx.FindPtr(tabletId);
    if (!pIdx) {
        return InvalidShardIdx;
    }

    Y_ABORT_UNLESS(*pIdx != InvalidShardIdx);
    return *pIdx;
}

TShardIdx TSchemeShard::MustGetShardIdx(TTabletId tabletId) const {
    auto shardIdx = GetShardIdx(tabletId);
    Y_VERIFY_S(shardIdx != InvalidShardIdx, "Cannot find shard idx for tablet " << tabletId);
    return shardIdx;
}

TTabletTypes::EType TSchemeShard::GetTabletType(TTabletId tabletId) const {
    const auto* pIdx = TabletIdToShardIdx.FindPtr(tabletId);
    if (!pIdx) {
        return TTabletTypes::Unknown;
    }

    Y_ABORT_UNLESS(*pIdx != InvalidShardIdx);
    const auto* pShardInfo = ShardInfos.FindPtr(*pIdx);
    if (!pShardInfo) {
        return TTabletTypes::Unknown;
    }

    return pShardInfo->TabletType;
}

TTabletId TSchemeShard::ResolveHive(TPathId pathId, EHiveSelection selection) const {
    if (!PathsById.contains(pathId)) {
        return GetGlobalHive();
    }

    TSubDomainInfo::TPtr subdomain = ResolveDomainInfo(pathId);

    // for paths inside subdomain and their shards we choose Hive according to that order: tenant, shared, global

    if (selection != EHiveSelection::IGNORE_TENANT && subdomain->GetTenantHiveID()) {
        return subdomain->GetTenantHiveID();
    }

    if (subdomain->GetSharedHive()) {
        return subdomain->GetSharedHive();
    }

    return GetGlobalHive();
}

TTabletId TSchemeShard::ResolveHive(TPathId pathId) const {
    return ResolveHive(pathId, EHiveSelection::ANY);
}

TTabletId TSchemeShard::ResolveHive(TShardIdx shardIdx) const {
    if (!ShardInfos.contains(shardIdx)) {
        return GetGlobalHive();
    }

    return ResolveHive(ShardInfos.at(shardIdx).PathId, EHiveSelection::ANY);
}

void TSchemeShard::DoShardsDeletion(const THashSet<TShardIdx>& shardIdxs, const TActorContext& ctx) {
    TMap<TTabletId, THashSet<TShardIdx>> shardsPerHive;
    for (TShardIdx shardIdx : shardIdxs) {
        TTabletId hiveToRequest = ResolveHive(shardIdx);

        shardsPerHive[hiveToRequest].emplace(shardIdx);
    }

    for (const auto& [hive, shards] : shardsPerHive) {
        ShardDeleter.SendDeleteRequests(hive, shards, ShardInfos, ctx);
    }
}

void TSchemeShard::DoDeleteSystemShards(const THashSet<TShardIdx>& shards, const TActorContext& ctx) {
    if (!shards.empty()) {
        ShardDeleter.SendDeleteRequests(GetGlobalHive(), shards, ShardInfos, ctx);
    }
}

NKikimrSchemeOp::TPathVersion TSchemeShard::GetPathVersion(const TPath& path) const {
    NKikimrSchemeOp::TPathVersion result;

    const auto pathEl = path.Base();
    const auto pathId = pathEl->PathId;

    if (pathEl->Dropped()) {
        result.SetGeneralVersion(Max<ui64>());
        return result;
    }

    ui64 generalVersion = 0;

    if (pathEl->IsCreateFinished()) {
        switch(pathEl->PathType) {
            case NKikimrSchemeOp::EPathType::EPathTypeDir:
                if (pathEl->IsRoot() && IsDomainSchemeShard) {
                    TSubDomainInfo::TPtr subDomain = SubDomains.at(pathId);
                    Y_ABORT_UNLESS(SubDomains.contains(pathId));
                    result.SetSubDomainVersion(subDomain->GetVersion());
                    result.SetSecurityStateVersion(subDomain->GetSecurityStateVersion());
                    generalVersion += result.GetSubDomainVersion();
                    generalVersion += result.GetSecurityStateVersion();

                    if (ui64 version = subDomain->GetDomainStateVersion()) {
                        result.SetSubDomainStateVersion(version);
                        generalVersion += version;
                    }
                }
                break;
            case NKikimrSchemeOp::EPathType::EPathTypeSubDomain:
            case NKikimrSchemeOp::EPathType::EPathTypeExtSubDomain: {
                Y_ABORT_UNLESS(!(pathEl->IsRoot() && IsDomainSchemeShard));

                Y_ABORT_UNLESS(SubDomains.contains(pathId));
                TSubDomainInfo::TPtr subDomain = SubDomains.at(pathId);
                result.SetSubDomainVersion(subDomain->GetVersion());
                result.SetSecurityStateVersion(subDomain->GetSecurityStateVersion());
                generalVersion += result.GetSubDomainVersion();
                generalVersion += result.GetSecurityStateVersion();

                if (ui64 version = subDomain->GetDomainStateVersion()) {
                    result.SetSubDomainStateVersion(version);
                    generalVersion += version;
                }
                break;
            }
            case NKikimrSchemeOp::EPathType::EPathTypeTable:
                Y_VERIFY_S(Tables.contains(pathId),
                           "no table with id: " << pathId << ", at schemeshard: " << SelfTabletId());
                result.SetTableSchemaVersion(Tables.at(pathId)->AlterVersion);
                generalVersion += result.GetTableSchemaVersion();

                result.SetTablePartitionVersion(Tables.at(pathId)->PartitioningVersion);
                generalVersion += result.GetTablePartitionVersion();
                break;
            case NKikimrSchemeOp::EPathType::EPathTypePersQueueGroup:
                Y_ABORT_UNLESS(Topics.contains(pathId));
                result.SetPQVersion(Topics.at(pathId)->AlterVersion);
                generalVersion += result.GetPQVersion();
                break;
            case NKikimrSchemeOp::EPathType::EPathTypeBlockStoreVolume:
                Y_ABORT_UNLESS(BlockStoreVolumes.contains(pathId));
                result.SetBSVVersion(BlockStoreVolumes.at(pathId)->AlterVersion);
                generalVersion += result.GetBSVVersion();
                break;
            case NKikimrSchemeOp::EPathType::EPathTypeFileStore:
                Y_ABORT_UNLESS(FileStoreInfos.contains(pathId));
                result.SetFileStoreVersion(FileStoreInfos.at(pathId)->Version);
                generalVersion += result.GetFileStoreVersion();
                break;
            case NKikimrSchemeOp::EPathType::EPathTypeKesus:
                Y_ABORT_UNLESS(KesusInfos.contains(pathId));
                result.SetKesusVersion(KesusInfos.at(pathId)->Version);
                generalVersion += result.GetKesusVersion();
                break;
            case NKikimrSchemeOp::EPathType::EPathTypeRtmrVolume:
                result.SetRTMRVersion(1);
                generalVersion += result.GetRTMRVersion();
                break;
            case NKikimrSchemeOp::EPathType::EPathTypeSolomonVolume:
                Y_ABORT_UNLESS(SolomonVolumes.contains(pathId));
                result.SetSolomonVersion(SolomonVolumes.at(pathId)->Version);
                generalVersion += result.GetSolomonVersion();
                break;
            case NKikimrSchemeOp::EPathType::EPathTypeTableIndex:
                Y_ABORT_UNLESS(Indexes.contains(pathId));
                result.SetTableIndexVersion(Indexes.at(pathId)->AlterVersion);
                generalVersion += result.GetTableIndexVersion();
                break;
            case NKikimrSchemeOp::EPathType::EPathTypeColumnStore:
                Y_VERIFY_S(OlapStores.contains(pathId),
                           "no olap store with id: " << pathId << ", at schemeshard: " << SelfTabletId());
                result.SetColumnStoreVersion(OlapStores.at(pathId)->GetAlterVersion());
                generalVersion += result.GetColumnStoreVersion();
                break;
            case NKikimrSchemeOp::EPathType::EPathTypeColumnTable: {
                Y_VERIFY_S(ColumnTables.contains(pathId),
                           "no olap table with id: " << pathId << ", at schemeshard: " << SelfTabletId());
                auto tableInfo = ColumnTables.at(pathId);

                result.SetColumnTableVersion(tableInfo->AlterVersion);
                generalVersion += result.GetColumnTableVersion();

                if (tableInfo->Description.HasSchema()) {
                    result.SetColumnTableSchemaVersion(tableInfo->Description.GetSchema().GetVersion());
                } else if (tableInfo->Description.HasSchemaPresetId() && tableInfo->GetOlapStorePathIdVerified()) {
                    Y_ABORT_UNLESS(OlapStores.contains(tableInfo->GetOlapStorePathIdVerified()));
                    auto& storeInfo = OlapStores.at(tableInfo->GetOlapStorePathIdVerified());
                    auto& preset = storeInfo->SchemaPresets.at(tableInfo->Description.GetSchemaPresetId());
                    result.SetColumnTableSchemaVersion(tableInfo->Description.GetSchemaPresetVersionAdj() + preset.GetVersion());
                } else {
                    result.SetColumnTableSchemaVersion(tableInfo->Description.GetSchemaPresetVersionAdj());
                }
                generalVersion += result.GetColumnTableSchemaVersion();

                if (tableInfo->Description.HasTtlSettings()) {
                    result.SetColumnTableTtlSettingsVersion(tableInfo->Description.GetTtlSettings().GetVersion());
                }
                generalVersion += result.GetColumnTableTtlSettingsVersion();

                break;
            }
            case NKikimrSchemeOp::EPathType::EPathTypeCdcStream: {
                Y_ABORT_UNLESS(CdcStreams.contains(pathId));
                result.SetCdcStreamVersion(CdcStreams.at(pathId)->AlterVersion);
                generalVersion += result.GetCdcStreamVersion();
                break;
            }
            case NKikimrSchemeOp::EPathType::EPathTypeSequence: {
                auto it = Sequences.find(pathId);
                Y_ABORT_UNLESS(it != Sequences.end());
                result.SetSequenceVersion(it->second->AlterVersion);
                generalVersion += result.GetSequenceVersion();
                break;
            }
            case NKikimrSchemeOp::EPathType::EPathTypeReplication:
            case NKikimrSchemeOp::EPathType::EPathTypeTransfer: {
                auto it = Replications.find(pathId);
                Y_ABORT_UNLESS(it != Replications.end());
                result.SetReplicationVersion(it->second->AlterVersion);
                generalVersion += result.GetReplicationVersion();
                break;
            }
            case NKikimrSchemeOp::EPathType::EPathTypeBlobDepot:
                if (const auto it = BlobDepots.find(pathId); it != BlobDepots.end()) {
                    const ui64 version = it->second->AlterVersion;
                    result.SetBlobDepotVersion(version);
                    generalVersion += version;
                } else {
                    Y_FAIL_S("BlobDepot for path " << pathId << " not found");
                }
                break;
            case NKikimrSchemeOp::EPathType::EPathTypeExternalTable: {
                auto it = ExternalTables.find(pathId);
                Y_ABORT_UNLESS(it != ExternalTables.end());
                result.SetExternalTableVersion(it->second->AlterVersion);
                generalVersion += result.GetExternalTableVersion();
                break;
            }
            case NKikimrSchemeOp::EPathType::EPathTypeExternalDataSource: {
                auto it = ExternalDataSources.find(pathId);
                Y_ABORT_UNLESS(it != ExternalDataSources.end());
                result.SetExternalDataSourceVersion(it->second->AlterVersion);
                generalVersion += result.GetExternalDataSourceVersion();
                break;
            }
            case NKikimrSchemeOp::EPathType::EPathTypeView: {
                auto it = Views.find(pathId);
                Y_ABORT_UNLESS(it != Views.end());
                result.SetViewVersion(it->second->AlterVersion);
                generalVersion += result.GetViewVersion();
                break;
            }
            case NKikimrSchemeOp::EPathType::EPathTypeResourcePool: {
                auto it = ResourcePools.find(pathId);
                Y_ABORT_UNLESS(it != ResourcePools.end());
                result.SetResourcePoolVersion(it->second->AlterVersion);
                generalVersion += result.GetResourcePoolVersion();
                break;
            }
            case NKikimrSchemeOp::EPathType::EPathTypeBackupCollection: {
                auto it = BackupCollections.find(pathId);
                Y_ABORT_UNLESS(it != BackupCollections.end());
                result.SetBackupCollectionVersion(it->second->AlterVersion);
                generalVersion += result.GetBackupCollectionVersion();
                break;
            }

            case NKikimrSchemeOp::EPathType::EPathTypeSysView: {
                auto it = SysViews.find(pathId);
                Y_ABORT_UNLESS(it != SysViews.end());
                result.SetSysViewVersion(it->second->AlterVersion);
                generalVersion += result.GetSysViewVersion();
                break;
            }
            case NKikimrSchemeOp::EPathType::EPathTypeStreamingQuery: {
                const auto it = StreamingQueries.find(pathId);
                Y_ABORT_UNLESS(it != StreamingQueries.end());
                result.SetStreamingQueryVersion(it->second->AlterVersion);
                generalVersion += result.GetStreamingQueryVersion();
                break;
            }
            case NKikimrSchemeOp::EPathType::EPathTypeTestShardSet: {
                const auto it = TestShardSets.find(pathId);
                Y_ABORT_UNLESS(it != TestShardSets.end());
                result.SetTestShardSetVersion(it->second->AlterVersion);
                generalVersion += result.GetTestShardSetVersion();
                break;
            }

            case NKikimrSchemeOp::EPathType::EPathTypeSecret: {
                auto it = Secrets.find(pathId);
                Y_ABORT_UNLESS(it != Secrets.end());
                result.SetSecretVersion(it->second->AlterVersion);
                generalVersion += result.GetSecretVersion();
                break;
            }

            case NKikimrSchemeOp::EPathType::EPathTypeInvalid: {
                Y_UNREACHABLE();
            }
        }
    }


    result.SetChildrenVersion(pathEl->DirAlterVersion); //not only childrens but also acl children's version increases it
    generalVersion += result.GetChildrenVersion();

    result.SetUserAttrsVersion(pathEl->UserAttrs->AlterVersion);
    generalVersion += result.GetUserAttrsVersion();

    result.SetACLVersion(pathEl->ACLVersion); // do not add ACL version to the generalVersion here
    result.SetEffectiveACLVersion(path.GetEffectiveACLVersion()); // ACL version is added to generalVersion here
    generalVersion += result.GetEffectiveACLVersion();

    result.SetGeneralVersion(generalVersion);

    return result;
}

ui64 TSchemeShard::GetAliveChildren(TPathElement::TPtr pathEl, const std::optional<TPathElement::EPathType>& type) const {
    if (!type) {
        return pathEl->GetAliveChildren();
    }

    ui64 count = 0;
    for (const auto& [_, pathId] : pathEl->GetChildren()) {
        Y_ABORT_UNLESS(PathsById.contains(pathId));
        auto childPath = PathsById.at(pathId);

        if (childPath->Dropped()) {
            continue;
        }

        count += ui64(childPath->PathType == *type);
    }

    return count;
}

TActorId TSchemeShard::TPipeClientFactory::CreateClient(const TActorContext& ctx, ui64 tabletId, const NTabletPipe::TClientConfig& pipeConfig){
    auto clientId = Self->Register(NTabletPipe::CreateClient(ctx.SelfID, tabletId, pipeConfig));
    switch (Self->GetTabletType(TTabletId(tabletId))) {
        case ETabletType::SequenceShard: {
            // Every time we create a new pipe to sequenceshard we use a new round
            auto round = Self->NextRound();
            NTabletPipe::SendData(
                ctx.SelfID, clientId,
                new NSequenceShard::TEvSequenceShard::TEvMarkSchemeShardPipe(
                    Self->TabletID(),
                    round.Generation,
                    round.Round));
            break;
        }
        default: {
            // Other tablets don't need anything special
            break;
        }
    }
    return clientId;
}

TSchemeShard::~TSchemeShard() {
    IsBeingDestroyed = true;
}

TSchemeShard::TSchemeShard(const TActorId &tablet, TTabletStorageInfo *info)
    : TTabletActor(&TThis::StateInit)
    , TTabletExecutedFlat(info, tablet, new NMiniKQL::TMiniKQLFactory)
    , AllowConditionalEraseOperations(1, 0, 1)
    , AllowServerlessStorageBilling(0, 0, 1)
    , DisablePublicationsOfDropping(0, 0, 1)
    , FillAllocatePQ(0, 0, 1)
    , TolerateOrphanedPaths(0, 0, 1)
    , IsReadOnlyMode(false)
    , ParentDomainLink(this)
    , SubDomainsLinks(this)
    , PipeClientCache(NTabletPipe::CreateBoundedClientCache(
        new NTabletPipe::TBoundedClientCacheConfig(),
        GetPipeClientConfig(),
        new TPipeClientFactory(this)))
    , PipeTracker(*PipeClientCache)
    , BackgroundCompactionStarter(this)
    , BorrowedCompactionStarter(this)
    , ForcedCompactionStarter(this)
    , BackgroundCleaningStarter(this)
    , ShardDeleter(info->TabletID)
    , TableStatsQueue(this,
            COUNTER_STATS_QUEUE_SIZE,
            COUNTER_STATS_WRITTEN,
            COUNTER_STATS_BATCH_LATENCY)
    , TopicStatsQueue(this,
            COUNTER_PQ_STATS_QUEUE_SIZE,
            COUNTER_PQ_STATS_WRITTEN,
            COUNTER_PQ_STATS_BATCH_LATENCY)
    , AllowDataColumnForIndexTable(0, 0, 1)
    , LoginProvider(NLogin::TPasswordComplexity({
            .MinLength = AppData()->AuthConfig.GetPasswordComplexity().GetMinLength(),
            .MinLowerCaseCount = AppData()->AuthConfig.GetPasswordComplexity().GetMinLowerCaseCount(),
            .MinUpperCaseCount = AppData()->AuthConfig.GetPasswordComplexity().GetMinUpperCaseCount(),
            .MinNumbersCount = AppData()->AuthConfig.GetPasswordComplexity().GetMinNumbersCount(),
            .MinSpecialCharsCount = AppData()->AuthConfig.GetPasswordComplexity().GetMinSpecialCharsCount(),
            .SpecialChars = AppData()->AuthConfig.GetPasswordComplexity().GetSpecialChars(),
            .CanContainUsername = AppData()->AuthConfig.GetPasswordComplexity().GetCanContainUsername()
        }), {
            .AttemptThreshold = AppData()->AuthConfig.GetAccountLockout().GetAttemptThreshold(),
            .AttemptResetDuration = AppData()->AuthConfig.GetAccountLockout().GetAttemptResetDuration()
        })
{
    TabletCountersPtr.Reset(new TProtobufTabletCounters<
                            ESimpleCounters_descriptor,
                            ECumulativeCounters_descriptor,
                            EPercentileCounters_descriptor,
                            ETxTypes_descriptor
                            >());
    TabletCounters = TabletCountersPtr.Get();

    SelfPinger = new TSelfPinger(SelfTabletId(), TabletCounters);
    BackgroundSessionsManager = std::make_shared<NKikimr::NOlap::NBackground::TSessionsManager>(std::make_shared<NBackground::TAdapter>(tablet, NKikimr::NOlap::TTabletId(TabletID()), *this));
}

const TDomainsInfo::TDomain& TSchemeShard::GetDomainDescription(const TActorContext &ctx) const {
    return *AppData(ctx)->DomainsInfo->GetDomain();
}

const NKikimrConfig::TDomainsConfig& TSchemeShard::GetDomainsConfig() {
    Y_ABORT_UNLESS(AppData());
    return AppData()->DomainsConfig;
}

NKikimrSubDomains::TProcessingParams TSchemeShard::CreateRootProcessingParams(const TActorContext &ctx) {
    const auto& domain = GetDomainDescription(ctx);

    Y_ABORT_UNLESS(domain.Coordinators.size());
    return ExtractProcessingParams(domain);
}

NTabletPipe::TClientConfig TSchemeShard::GetPipeClientConfig() {
    NTabletPipe::TClientConfig config;
    config.RetryPolicy = {
        .MinRetryTime = TDuration::MilliSeconds(50),
        .MaxRetryTime = TDuration::Seconds(2),
    };
    return config;
}


void TSchemeShard::FillTableSchemaVersion(ui64 tableSchemaVersion, NKikimrSchemeOp::TTableDescription* tableDescr) const {
    tableDescr->SetTableSchemaVersion(tableSchemaVersion);
}

void TSchemeShard::BreakTabletAndRestart(const TActorContext &ctx) {
    Become(&TThis::BrokenState);
    ctx.Send(Tablet(), new TEvents::TEvPoisonPill);
}

bool TSchemeShard::IsSchemeShardConfigured() const {
    Y_ABORT_UNLESS(InitState != TTenantInitState::InvalidState);
    return InitState == TTenantInitState::Done || InitState == TTenantInitState::ReadOnlyPreview;
}

void TSchemeShard::Die(const TActorContext &ctx) {
    ctx.Send(SchemeBoardPopulator, new TEvents::TEvPoisonPill());
    ctx.Send(TxAllocatorClient, new TEvents::TEvPoisonPill());
    ctx.Send(SysPartitionStatsCollector, new TEvents::TEvPoisonPill());

    ctx.Send(StatsParserActorId, new TEvents::TEvPoisonPill());

    if (TabletMigrator) {
        ctx.Send(TabletMigrator, new TEvents::TEvPoisonPill());
    }
    if (LocalIndexMigratorId) {
        ctx.Send(LocalIndexMigratorId, new TEvents::TEvPoisonPill());
    }
    if (IndexShadowDataRepairerId) {
        ctx.Send(IndexShadowDataRepairerId, new TEvents::TEvPoisonPill());
    }
    for (TActorId schemeUploader : RunningExportSchemeUploaders) {
        ctx.Send(schemeUploader, new TEvents::TEvPoisonPill());
    }
    for (TActorId schemeGetter : RunningImportSchemeGetters) {
        ctx.Send(schemeGetter, new TEvents::TEvPoisonPill());
    }
    for (TActorId schemeQueryExecutor : RunningImportSchemeQueryExecutors) {
        ctx.Send(schemeQueryExecutor, new TEvents::TEvPoisonPill());
    }
    for (TActorId restorer : RunningImportKesusRestorers) {
        ctx.Send(restorer, new TEvents::TEvPoisonPill());
    }
    for (TActorId continuousBackupCleaner : RunningContinuousBackupCleaners) {
        ctx.Send(continuousBackupCleaner, new TEvents::TEvPoisonPill());
    }

    IndexBuildPipes.Shutdown(ctx);
    SetColumnConstraintPipes.Shutdown(ctx);
    IncrementalRestorePipes.Shutdown(ctx);
    CdcStreamScanPipes.Shutdown(ctx);
    ShardDeleter.Shutdown(ctx);
    ParentDomainLink.Shutdown(ctx);

    if (SAPipeClientId) {
        NTabletPipe::CloseClient(SelfId(), SAPipeClientId);
    }

    UnsubscribeFromDatabaseSpace();

    PipeClientCache->Detach(ctx);

    if (BackgroundCompactionQueue)
        BackgroundCompactionQueue->Shutdown(ctx);

    if (BorrowedCompactionQueue) {
        BorrowedCompactionQueue->Shutdown(ctx);
    }

    if (ForcedCompactionQueue) {
        ForcedCompactionQueue->Shutdown(ctx);
    }

    ClearTempDirsState();
    if (BackgroundCleaningQueue) {
        BackgroundCleaningQueue->Shutdown(ctx);
    }

    return IActor::Die(ctx);
}

void TSchemeShard::OnDetach(const TActorContext &ctx) {
    Die(ctx);
}

void TSchemeShard::OnTabletDead(TEvTablet::TEvTabletDead::TPtr &ev, const TActorContext &ctx) {
    Y_UNUSED(ev);
    Die(ctx);
}

void TSchemeShard::OnActivateExecutor(const TActorContext &ctx) {
    const TTabletId selfTabletId = SelfTabletId();

    const auto& selfDomain = GetDomainDescription(ctx);
    IsDomainSchemeShard = selfTabletId == TTabletId(selfDomain.SchemeRoot);
    InitState = TTenantInitState::Uninitialized;

    auto appData = AppData(ctx);
    Y_ABORT_UNLESS(appData);

    EnableBackgroundCompaction = appData->FeatureFlags.GetEnableBackgroundCompaction();
    EnableBackgroundCompactionServerless = appData->FeatureFlags.GetEnableBackgroundCompactionServerless();
    EnableBorrowedSplitCompaction = appData->FeatureFlags.GetEnableBorrowedSplitCompaction();
    EnableMoveIndex = appData->FeatureFlags.GetEnableMoveIndex();
    EnableRebuildIndex = appData->FeatureFlags.GetEnableRebuildIndex();
    EnableAlterDatabaseCreateHiveFirst = appData->FeatureFlags.GetEnableAlterDatabaseCreateHiveFirst();
    EnableStatistics = appData->FeatureFlags.GetEnableStatistics();
    EnableWasmCompileController = appData->FeatureFlags.GetEnableWasmCompileController();
    EnableServerlessExclusiveDynamicNodes = appData->FeatureFlags.GetEnableServerlessExclusiveDynamicNodes();
    EnableAddColumsWithDefaults = appData->FeatureFlags.GetEnableAddColumsWithDefaults();
    EnableReplaceIfExistsForExternalEntities = appData->FeatureFlags.GetEnableReplaceIfExistsForExternalEntities();
    EnableTempTables = appData->FeatureFlags.GetEnableTempTables();
    EnableInitialUniqueIndex = appData->FeatureFlags.GetEnableUniqConstraint();
    EnableAddUniqueIndex = appData->FeatureFlags.GetEnableAddUniqueIndex();
    EnableOnlineAddUniqueIndex = appData->FeatureFlags.GetEnableOnlineAddUniqueIndex();
    EnableConsistentVectorIndexBuild = appData->FeatureFlags.GetEnableConsistentVectorIndexBuild();
    EnableHnswIndex = appData->FeatureFlags.GetEnableHnswIndex();
    EnableFulltextIndex = appData->FeatureFlags.GetEnableFulltextIndex();
    EnableCompactFulltextIndex = appData->FeatureFlags.GetEnableCompactFulltextIndex();
    EnableJsonIndex = appData->FeatureFlags.GetEnableJsonIndex();
    EnableResourcePoolsOnServerless = appData->FeatureFlags.GetEnableResourcePoolsOnServerless();
    EnableExternalDataSourcesOnServerless = appData->FeatureFlags.GetEnableExternalDataSourcesOnServerless();
    EnableShred = appData->FeatureFlags.GetEnableDataErasure();
    EnableExternalSourceSchemaInference = appData->FeatureFlags.GetEnableExternalSourceSchemaInference();
    EnableVectorIndexTtl = appData->FeatureFlags.GetEnableVectorIndexTtl();

    SplitSettings.Register(appData->Icb);

    // Defense in depth: the resolved snapshot is non-default from here on,
    // before the first config delivery or TTxInit. SubDomains is still empty,
    // so only the base layer resolves.
    RecomputeSplitMergeSettings();

    ConfigureCompactionQueues(appData->CompactionConfig, ctx);
    ConfigureStatsBatching(appData->SchemeShardConfig, ctx);
    ConfigureStatsOperations(appData->SchemeShardConfig, ctx);
    MaxCdcInitialScanShardsInFlight = appData->SchemeShardConfig.GetMaxCdcInitialScanShardsInFlight();
    MaxRestoreBuildIndexShardsInFlight = appData->SchemeShardConfig.GetMaxRestoreBuildIndexShardsInFlight();
    MaxBuildIndexShardsInFlight = appData->SchemeShardConfig.GetMaxBuildIndexShardsInFlight();
    MaxStoredIndexBuilds = appData->SchemeShardConfig.GetMaxStoredIndexBuilds();
    BuildIndexMaxBatchRows = appData->SchemeShardConfig.GetBuildIndexMaxBatchRows();
    BuildIndexMaxBatchBytes = appData->SchemeShardConfig.GetBuildIndexMaxBatchBytes();
    BuildColumnsMaxBatchRows = appData->SchemeShardConfig.GetBuildColumnsMaxBatchRows();
    BuildColumnsMaxBatchBytes = appData->SchemeShardConfig.GetBuildColumnsMaxBatchBytes();
    ConfigureCondErase(appData->SchemeShardConfig, ctx);

    SendStatsIntervalSecondsDedicated = appData->StatisticsConfig.GetBaseStatsSendIntervalSecondsDedicated();
    SendStatsIntervalSecondsServerless = appData->StatisticsConfig.GetBaseStatsSendIntervalSecondsServerless();

    ConfigureBackgroundCleaningQueue(appData->BackgroundCleaningConfig, ctx);
    ConfigureShredManager(appData->ShredConfig);
    ConfigureExternalSources(appData->QueryServiceConfig, ctx);

    if (appData->ChannelProfiles) {
        ChannelProfiles = appData->ChannelProfiles;
    }
    auto& icb = *appData->Icb;

    TControlBoard::RegisterSharedControl(AllowConditionalEraseOperations, icb.SchemeShardControls.AllowConditionalEraseOperations);
    TControlBoard::RegisterSharedControl(DisablePublicationsOfDropping, icb.SchemeShardControls.DisablePublicationsOfDropping);
    TControlBoard::RegisterSharedControl(FillAllocatePQ, icb.SchemeShardControls.FillAllocatePQ);
    TControlBoard::RegisterSharedControl(TolerateOrphanedPaths, icb.SchemeShardControls.TolerateOrphanedPaths);

    TControlBoard::RegisterSharedControl(MaxCommitRedoMB, icb.TabletControls.MaxCommitRedoMB);

    AllowDataColumnForIndexTable = appData->FeatureFlags.GetEnableDataColumnForIndexTable();
    TControlBoard::RegisterSharedControl(AllowDataColumnForIndexTable, icb.SchemeShardControls.AllowDataColumnForIndexTable);

    for (const auto& sid : appData->MeteringConfig.GetSystemBackupSIDs()) {
        SystemBackupSIDs.insert(sid);
    }

    AllowServerlessStorageBilling = appData->FeatureFlags.GetAllowServerlessStorageBillingForSchemeShard();
    TControlBoard::RegisterSharedControl(AllowServerlessStorageBilling, icb.SchemeShardControls.AllowServerlessStorageBilling);

    TxAllocatorClient = RegisterWithSameMailbox(CreateTxAllocatorClient(appData));

    SysPartitionStatsCollector = Register(NSysView::CreatePartitionStatsCollector().Release());

    StatsParserActorId = Register(CreateStatsParserActor(SelfId()));

    BackupSettings.Register(appData->Icb);

    IncrementalRestoreSettings.Register(appData->Icb);

    Executor()->RegisterExternalTabletCounters(TabletCountersPtr);
    Execute(CreateTxInitSchema(), ctx);

    SubscribeConsoleConfigs(ctx);
}

// This is overriden as noop in order to activate the table only at the end of Init transaction
// when all the in-mem state has been populated
void TSchemeShard::DefaultSignalTabletActive(const TActorContext &ctx) {
    Y_UNUSED(ctx);
}

void TSchemeShard::Cleanup(const TActorContext &ctx) {
    Y_UNUSED(ctx);
}

void TSchemeShard::Enqueue(STFUNC_SIG) {
    Y_FAIL_S("No enqueue method implemented."
              << " unhandled event type: " << ev->GetTypeRewrite()
             << " event: " << ev->ToString());

}

void TSchemeShard::StateInit(STFUNC_SIG) {
    TRACE_EVENT(NKikimrServices::FLAT_TX_SCHEMESHARD);
    switch (ev->GetTypeRewrite()) {
        HFuncTraced(TEvents::TEvUndelivered, Handle);

        //console configs
        HFuncTraced(NConsole::TEvConfigsDispatcher::TEvSetConfigSubscriptionResponse, Handle);
        HFunc(NConsole::TEvConsole::TEvConfigNotificationRequest, Handle);
        HFunc(TEvPrivate::TEvConsoleConfigsTimeout, Handle);

        // These may arrive during StateInit after a reboot; re-dispatch happens in TTxInit.
        IgnoreFunc(TEvDataShard::TEvIncrementalRestoreShardProgress);
        IgnoreFunc(TEvTabletPipe::TEvClientConnected);
        IgnoreFunc(TEvTabletPipe::TEvClientDestroyed);

    default:
        StateInitImpl(ev, SelfId());
    }
}

void TSchemeShard::StateConfigure(STFUNC_SIG) {
    SelfPinger->OnAnyEvent(this->ActorContext());

    TRACE_EVENT(NKikimrServices::FLAT_TX_SCHEMESHARD);
    switch (ev->GetTypeRewrite()) {
        HFuncTraced(TEvents::TEvUndelivered, Handle);

        HFuncTraced(NKikimr::NOlap::NBackground::TEvExecuteGeneralLocalTransaction, Handle);
        HFuncTraced(NKikimr::NOlap::NBackground::TEvRemoveSession, Handle);
        HFuncTraced(TEvSchemeShard::TEvInitRootShard, Handle);
        HFuncTraced(TEvSchemeShard::TEvInitTenantSchemeShard, Handle);
        HFuncTraced(TEvSchemeShard::TEvMigrateSchemeShard, Handle);
        HFuncTraced(TEvSchemeShard::TEvPublishTenantAsReadOnly, Handle);

        HFuncTraced(TEvSchemeShard::TEvMeasureSelfResponseTime, SelfPinger->Handle);
        HFuncTraced(TEvSchemeShard::TEvWakeupToMeasureSelfResponseTime, SelfPinger->Handle);

        //operation initiate msg, must return error
        HFuncTraced(TEvSchemeShard::TEvModifySchemeTransaction, Handle);
        HFuncTraced(TEvSchemeShard::TEvDescribeScheme, Handle);
        HFuncTraced(TEvSchemeShard::TEvNotifyTxCompletion, Handle);
        HFuncTraced(TEvSchemeShard::TEvCancelTx, Handle);

        //pipes msg
        HFuncTraced(TEvTabletPipe::TEvClientConnected, Handle);
        HFuncTraced(TEvTabletPipe::TEvClientDestroyed, Handle);
        HFuncTraced(TEvTabletPipe::TEvServerConnected, Handle);
        HFuncTraced(TEvTabletPipe::TEvServerDisconnected, Handle);

        //console configs
        HFuncTraced(NConsole::TEvConfigsDispatcher::TEvSetConfigSubscriptionResponse, Handle);
        HFunc(NConsole::TEvConsole::TEvConfigNotificationRequest, Handle);
        HFunc(TEvPrivate::TEvConsoleConfigsTimeout, Handle);

    default:
        if (!HandleDefaultEvents(ev, SelfId())) {
            YDB_LOG_WARN("StateConfigure: unhandled event",
                {"eventType", ev->GetTypeRewrite()},
                {"event", ev->ToString()},
            );
        }
    }
}

void TSchemeShard::StateWork(STFUNC_SIG) {
    SelfPinger->OnAnyEvent(this->ActorContext());

    TRACE_EVENT(NKikimrServices::FLAT_TX_SCHEMESHARD);
    switch (ev->GetTypeRewrite()) {
        HFuncTraced(TEvents::TEvUndelivered, Handle);
        HFuncTraced(TEvSchemeShard::TEvInitRootShard, Handle);
        HFuncTraced(NKikimr::NOlap::NBackground::TEvExecuteGeneralLocalTransaction, Handle);
        HFuncTraced(NKikimr::NOlap::NBackground::TEvRemoveSession, Handle);

        HFuncTraced(TEvSchemeShard::TEvMeasureSelfResponseTime, SelfPinger->Handle);
        HFuncTraced(TEvSchemeShard::TEvWakeupToMeasureSelfResponseTime, SelfPinger->Handle);

        //operation initiate msg
        HFuncTraced(TEvSchemeShard::TEvModifySchemeTransaction, Handle);
        HFuncTraced(TEvSchemeShard::TEvDescribeScheme, Handle);
        HFuncTraced(TEvSchemeShard::TEvNotifyTxCompletion, Handle);
        HFuncTraced(TEvSchemeShard::TEvCancelTx, Handle);

        //operation schedule msg
        HFuncTraced(TEvPrivate::TEvProgressOperation, Handle);

        //coordination distributed transactions msg
        HFuncTraced(TEvTxProcessing::TEvPlanStep, Handle);

        //operations managed msg
        HFuncTraced(TEvHive::TEvCreateTabletReply, Handle);
        IgnoreFunc(TEvHive::TEvTabletCreationResult);
        HFuncTraced(TEvHive::TEvAdoptTabletReply, Handle);
        HFuncTraced(TEvHive::TEvDeleteTabletReply, Handle);
        HFuncTraced(TEvHive::TEvDeleteOwnerTabletsReply, Handle);
        HFuncTraced(TEvHive::TEvUpdateTabletsObjectReply, Handle);
        HFuncTraced(TEvHive::TEvUpdateDomainReply, Handle);

        HFuncTraced(TEvDataShard::TEvProposeTransactionResult, Handle);
        HFuncTraced(TEvDataShard::TEvSchemaChanged, Handle);
        HFuncTraced(TEvDataShard::TEvStateChanged, Handle);
        HFuncTraced(TEvDataShard::TEvInitSplitMergeDestinationAck, Handle);
        HFuncTraced(TEvDataShard::TEvSplitAck, Handle);
        HFuncTraced(TEvDataShard::TEvSplitPartitioningChangedAck, Handle);
        HFuncTraced(TEvDataShard::TEvPeriodicTableStats, Handle);
        HFuncTraced(TEvPersQueue::TEvPeriodicTopicStats, Handle);
        HFuncTraced(TEvDataShard::TEvGetTableStatsResult, Handle);

        //
        HFuncTraced(TEvColumnShard::TEvProposeTransactionResult, Handle);
        HFuncTraced(TEvColumnShard::TEvNotifyTxCompletionResult, Handle);

        // sequence shard
        HFuncTraced(NSequenceShard::TEvSequenceShard::TEvCreateSequenceResult, Handle);
        HFuncTraced(NSequenceShard::TEvSequenceShard::TEvDropSequenceResult, Handle);
        HFuncTraced(NSequenceShard::TEvSequenceShard::TEvUpdateSequenceResult, Handle);
        HFuncTraced(NSequenceShard::TEvSequenceShard::TEvFreezeSequenceResult, Handle);
        HFuncTraced(NSequenceShard::TEvSequenceShard::TEvRestoreSequenceResult, Handle);
        HFuncTraced(NSequenceShard::TEvSequenceShard::TEvRedirectSequenceResult, Handle);
        HFuncTraced(NSequenceShard::TEvSequenceShard::TEvGetSequenceResult, Handle);

        // replication
        HFuncTraced(NReplication::TEvController::TEvCreateReplicationResult, Handle);
        HFuncTraced(NReplication::TEvController::TEvAlterReplicationResult, Handle);
        HFuncTraced(NReplication::TEvController::TEvDropReplicationResult, Handle);

        // conditional erase
        HFuncTraced(TEvPrivate::TEvRunConditionalErase, Handle);
        HFuncTraced(TEvPrivate::TEvFlushConditionalEraseBatch, Handle);
        HFuncTraced(TEvDataShard::TEvConditionalEraseRowsResponse, Handle);

        HFuncTraced(TEvPrivate::TEvServerlessStorageBilling, Handle);
        HFuncTraced(TEvPrivate::TEvProgressTablePartitionsFormatSweep, Handle);

        HFuncTraced(NSysView::TEvSysView::TEvGetPartitionStats, Handle);

        HFuncTraced(TEvSubDomain::TEvConfigureStatus, Handle);
        HFuncTraced(TEvSchemeShard::TEvInitTenantSchemeShard, Handle);
        HFuncTraced(TEvSchemeShard::TEvInitTenantSchemeShardResult, Handle);
        HFuncTraced(TEvSchemeShard::TEvPublishTenantAsReadOnly, Handle);
        HFuncTraced(TEvSchemeShard::TEvPublishTenantAsReadOnlyResult, Handle);
        HFuncTraced(TEvSchemeShard::TEvPublishTenant, Handle);
        HFuncTraced(TEvSchemeShard::TEvPublishTenantResult, Handle);
        HFuncTraced(TEvSchemeShard::TEvMigrateSchemeShardResult, Handle);
        HFuncTraced(TEvDataShard::TEvMigrateSchemeShardResponse, Handle);
        HFuncTraced(TEvDataShard::TEvCompactTableResult, Handle);
        HFuncTraced(TEvDataShard::TEvCompactBorrowedResult, Handle);

        HFuncTraced(TEvSchemeShard::TEvSyncTenantSchemeShard, Handle);
        HFuncTraced(TEvSchemeShard::TEvProcessingRequest, Handle);

        HFuncTraced(TEvSchemeShard::TEvUpdateTenantSchemeShard, Handle);

        HFuncTraced(NSchemeBoard::NSchemeshardEvents::TEvUpdateAck, Handle);

        HFuncTraced(TEvBlockStore::TEvUpdateVolumeConfigResponse, Handle);
        HFuncTraced(TEvFileStore::TEvUpdateConfigResponse, Handle);
        HFuncTraced(NKesus::TEvKesus::TEvSetConfigResult, Handle);
        HFuncTraced(TEvPersQueue::TEvDropTabletReply, Handle);
        HFuncTraced(TEvPersQueue::TEvUpdateConfigResponse, Handle);
        HFuncTraced(TEvPersQueue::TEvProposeTransactionResult, Handle);
        HFuncTraced(TEvBlobDepot::TEvApplyConfigResult, Handle);

        //pipes msg
        HFuncTraced(TEvTabletPipe::TEvClientConnected, Handle);
        HFuncTraced(TEvTabletPipe::TEvClientDestroyed, Handle);
        HFuncTraced(TEvTabletPipe::TEvServerConnected, Handle);
        HFuncTraced(TEvTabletPipe::TEvServerDisconnected, Handle);

        // namespace NExport {
        HFuncTraced(TEvExport::TEvCreateExportRequest, Handle);
        HFuncTraced(TEvExport::TEvGetExportRequest, Handle);
        HFuncTraced(TEvExport::TEvCancelExportRequest, Handle);
        HFuncTraced(TEvExport::TEvForgetExportRequest, Handle);
        HFuncTraced(TEvExport::TEvListExportsRequest, Handle);
        // } // NExport
        HFuncTraced(NBackground::TEvListRequest, Handle);
        HFuncTraced(TEvPrivate::TEvExportSchemeUploadResult, Handle);
        HFuncTraced(TEvPrivate::TEvExportUploadMetadataResult, Handle);
        HFuncTraced(TEvPrivate::TEvExportCompletionUploadResult, Handle);

        // namespace NImport {
        HFuncTraced(TEvImport::TEvCreateImportRequest, Handle);
        HFuncTraced(TEvImport::TEvGetImportRequest, Handle);
        HFuncTraced(TEvImport::TEvCancelImportRequest, Handle);
        HFuncTraced(TEvImport::TEvForgetImportRequest, Handle);
        HFuncTraced(TEvImport::TEvListImportsRequest, Handle);
        HFuncTraced(TEvImport::TEvListObjectsInS3ExportRequest, Handle);
        HFuncTraced(TEvPrivate::TEvImportSchemeReady, Handle);
        HFuncTraced(TEvPrivate::TEvImportSchemaMappingReady, Handle);
        HFuncTraced(TEvPrivate::TEvImportSchemeQueryResult, Handle);
        HFuncTraced(TEvPrivate::TEvImportKesusResult, Handle);
        // } // NImport

        // namespace NBackup {
        HFuncTraced(TEvBackup::TEvFetchBackupCollectionsRequest, Handle);
        HFuncTraced(TEvBackup::TEvListBackupCollectionsRequest, Handle);
        HFuncTraced(TEvBackup::TEvCreateBackupCollectionRequest, Handle);
        HFuncTraced(TEvBackup::TEvReadBackupCollectionRequest, Handle);
        HFuncTraced(TEvBackup::TEvUpdateBackupCollectionRequest, Handle);
        HFuncTraced(TEvBackup::TEvDeleteBackupCollectionRequest, Handle);

        HFuncTraced(TEvBackup::TEvGetIncrementalBackupRequest, Handle);
        HFuncTraced(TEvBackup::TEvForgetIncrementalBackupRequest, Handle);
        HFuncTraced(TEvBackup::TEvListIncrementalBackupsRequest, Handle);

        HFuncTraced(TEvBackup::TEvGetBackupCollectionRestoreRequest, Handle);
        HFuncTraced(TEvBackup::TEvForgetBackupCollectionRestoreRequest, Handle);
        HFuncTraced(TEvBackup::TEvListBackupCollectionRestoresRequest, Handle);

        HFuncTraced(TEvBackup::TEvGetFullBackupRequest, Handle);
        HFuncTraced(TEvBackup::TEvForgetFullBackupRequest, Handle);
        HFuncTraced(TEvBackup::TEvListFullBackupsRequest, Handle);
        HFuncTraced(TEvPrivate::TEvFullBackupItemDone, Handle);
        // } // NBackup


        //namespace NIndexBuilder {
        HFuncTraced(TEvSetColumnConstraint::TEvCreateRequest, Handle);
        HFuncTraced(TEvSetColumnConstraint::TEvGetRequest, Handle);
        HFuncTraced(TEvSetColumnConstraint::TEvListRequest, Handle);
        HFuncTraced(TEvSetColumnConstraint::TEvForgetRequest, Handle);
        HFuncTraced(TEvSetColumnConstraint::TEvCancelRequest, Handle);
        HFuncTraced(TEvDataShard::TEvValidateRowConditionResponse, Handle);
        HFuncTraced(TEvIndexBuilder::TEvCreateRequest, Handle);
        HFuncTraced(TEvIndexBuilder::TEvGetRequest, Handle);
        HFuncTraced(TEvIndexBuilder::TEvCheckHnswBuildGate, Handle);
        HFuncTraced(TEvIndexBuilder::TEvCancelRequest, Handle);
        HFuncTraced(TEvIndexBuilder::TEvForgetRequest, Handle);
        HFuncTraced(TEvIndexBuilder::TEvListRequest, Handle);
        HFuncTraced(TEvDataShard::TEvBuildIndexProgressResponse, Handle);
        HFuncTraced(TEvPrivate::TEvIndexBuildingMakeABill, Handle);
        HFuncTraced(TEvPrivate::TEvProgressHnswIndexBuild, Handle);
        HFuncTraced(TEvDataShard::TEvSampleKResponse, Handle);
        HFuncTraced(TEvDataShard::TEvReshuffleKMeansResponse, Handle);
        HFuncTraced(TEvDataShard::TEvRecomputeKMeansResponse, Handle);
        HFuncTraced(TEvDataShard::TEvFilterKMeansResponse, Handle);
        HFuncTraced(TEvDataShard::TEvLocalKMeansResponse, Handle);
        HFuncTraced(TEvDataShard::TEvDeltaKMeansResponse, Handle);
        HFuncTraced(TEvDataShard::TEvPrefixKMeansResponse, Handle);
        HFuncTraced(TEvIndexBuilder::TEvUploadSampleKResponse, Handle);
        HFuncTraced(TEvDataShard::TEvValidateUniqueIndexResponse, Handle);
        HFuncTraced(TEvDataShard::TEvBuildFulltextIndexResponse, Handle);
        HFuncTraced(TEvDataShard::TEvBuildFulltextDictResponse, Handle);
        HFuncTraced(TEvIndexBuilder::TEvGetIndexStatsResponse, Handle);
        // } // NIndexBuilder

        // namespace NForcedCompaction {
        HFuncTraced(TEvForcedCompaction::TEvCreateRequest, Handle);
        HFuncTraced(TEvForcedCompaction::TEvGetRequest, Handle);
        HFuncTraced(TEvForcedCompaction::TEvCancelRequest, Handle);
        HFuncTraced(TEvForcedCompaction::TEvForgetRequest, Handle);
        HFuncTraced(TEvForcedCompaction::TEvListRequest, Handle);
        HFuncTraced(TEvPrivate::TEvProgressForcedCompaction, Handle);
        // } // NForcedCompaction

        //namespace NCdcStreamScan {
        HFuncTraced(TEvPrivate::TEvRunCdcStreamScan, Handle);
        HFuncTraced(TEvDataShard::TEvCdcStreamScanResponse, Handle);
        // } // NCdcStreamScan

        //namespace NIncrementalRestore {
        HFuncTraced(TEvPrivate::TEvRunIncrementalRestore, Handle);
        HFuncTraced(TEvPrivate::TEvProgressIncrementalRestore, Handle);
        HFuncTraced(TEvDataShard::TEvIncrementalRestoreShardProgress, Handle);
        // } // NIncrementalRestore

        // namespace NLongRunningCommon {
        HFuncTraced(TEvTxAllocatorClient::TEvAllocateResult, Handle);
        HFuncTraced(TEvSchemeShard::TEvModifySchemeTransactionResult, Handle);
        HFuncTraced(TEvIndexBuilder::TEvCreateResponse, Handle);
        HFuncTraced(TEvSchemeShard::TEvNotifyTxCompletionRegistered, Handle);
        HFuncTraced(TEvSchemeShard::TEvNotifyTxCompletionResult, Handle);
        HFuncTraced(TEvSchemeShard::TEvCancelTxResult, Handle);
        HFuncTraced(TEvIndexBuilder::TEvCancelResponse, Handle);
        // } // NLongRunningCommon

        //console configs
        HFuncTraced(NConsole::TEvConfigsDispatcher::TEvSetConfigSubscriptionResponse, Handle);
        HFunc(NConsole::TEvConsole::TEvConfigNotificationRequest, Handle);
        HFunc(TEvPrivate::TEvConsoleConfigsTimeout, Handle);

        HFuncTraced(TEvSchemeShard::TEvFindTabletSubDomainPathId, Handle);

        IgnoreFunc(TEvTxProxy::TEvProposeTransactionStatus);

        HFuncTraced(TEvPrivate::TEvCleanDroppedPaths, Handle);
        HFuncTraced(TEvPrivate::TEvCleanDroppedSubDomains, Handle);
        HFuncTraced(TEvPrivate::TEvSubscribeToShardDeletion, Handle);
        HFuncTraced(TEvPrivate::TEvMoveShardToStoragePool, Handle);

        // Test-only notification
        IgnoreFunc(TEvPrivate::TEvTestNotifySubdomainCleanup);

        HFuncTraced(TEvPrivate::TEvPersistTableStats, Handle);
        HFuncTraced(TEvPrivate::TEvPeriodicTableStatsParsed, Handle);
        HFuncTraced(TEvPrivate::TEvRevisitSplitMerge, Handle);
        HFuncTraced(TEvPrivate::TEvPersistTopicStats, Handle);

        HFuncTraced(TEvSchemeShard::TEvLogin, Handle);
        HFuncTraced(TEvSchemeShard::TEvListUsers, Handle);

        HFuncTraced(TEvDataShard::TEvProposeTransactionAttachResult, Handle);

        HFuncTraced(TEvTxProxySchemeCache::TEvNavigateKeySetResult, Handle);
        HFuncTraced(TEvPrivate::TEvSendBaseStatsToSA, Handle);

        // for subscriptions on owners
        HFuncTraced(TEvInterconnect::TEvNodeDisconnected, Handle);
        HFuncTraced(TEvPrivate::TEvRetryNodeSubscribe, Handle);

        // shred
        HFuncTraced(TEvSchemeShard::TEvWakeupToRunShred, Handle);
        HFuncTraced(TEvSchemeShard::TEvTenantShredRequest, Handle);
        HFuncTraced(TEvDataShard::TEvVacuumResult, Handle);
        HFuncTraced(TEvKeyValue::TEvVacuumResponse, Handle);
        HFuncTraced(TEvPrivate::TEvAddNewShardToShred, Handle);
        HFuncTraced(TEvSchemeShard::TEvTenantShredResponse, Handle);
        HFuncTraced(TEvSchemeShard::TEvShredInfoRequest, Handle);
        HFuncTraced(TEvSchemeShard::TEvShredManualStartupRequest, Handle);
        HFuncTraced(TEvBlobStorage::TEvControllerShredResponse, Handle);
        HFuncTraced(TEvSchemeShard::TEvWakeupToRunShredBSC, Handle);

        // storage space state
        HFuncTraced(TEvBlobStorage::TEvControllerDatabaseSpaceState, Handle);

        HFuncTraced(NKikimr::NTestShard::TEvControlResponse, Handle);

        HFuncTraced(TEvPersQueue::TEvOffloadStatus, Handle);
        HFuncTraced(TEvPrivate::TEvContinuousBackupCleanerResult, Handle);

    default:
        if (!HandleDefaultEvents(ev, SelfId())) {
            YDB_LOG_WARN("StateWork: unhandled event",
                {"eventType", ev->GetTypeRewrite()},
                {"event", ev->ToString()},
            );
        }
        break;
    }
}

void TSchemeShard::BrokenState(STFUNC_SIG) {
    TRACE_EVENT(NKikimrServices::FLAT_TX_SCHEMESHARD);
    switch (ev->GetTypeRewrite()) {
        HFuncTraced(TEvTablet::TEvTabletDead, HandleTabletDead);
    default:
        if (!HandleDefaultEvents(ev, SelfId())) {
            YDB_LOG_WARN("BrokenState: unhandled event",
                {"eventType", ev->GetTypeRewrite()},
                {"event", ev->ToString()},
            );
        }
        break;
    }
}

void TSchemeShard::DeleteSplitOp(TOperationId operationId, TTxState& txState) {
    Y_ABORT_UNLESS(txState.ShardsInProgress.empty(), "All shards should have already completed their steps");

    TTableInfo::TPtr tableInfo = *Tables.FindPtr(txState.TargetPathId);
    Y_ABORT_UNLESS(tableInfo);
    tableInfo->FinishSplitMergeOp(operationId);

    // A split/merge slot just freed -- let the fair scheduler hand it to a waiting table (edge-triggered).
    ScheduleSplitMergeRevisit(TActivationContext::AsActorContext());
}

bool TSchemeShard::ShardIsUnderSplitMergeOp(const TShardIdx& idx) const {
    const TShardInfo* shardInfo = ShardInfos.FindPtr(idx);
    if (!shardInfo) {
        return false;
    }

    TTxId lastTxId = shardInfo->CurrentTxId;
    if (!lastTxId) {
        return false;
    }

    TTableInfo::TCPtr table = Tables.at(shardInfo->PathId);

    TOperationId lastOpId = TOperationId(lastTxId, 0);
    if (!TxInFlight.contains(lastOpId)) {
        Y_VERIFY_S(!table->IsShardInSplitMergeOp(idx),
                   "shardIdx: " << idx
                   << " pathId: " << shardInfo->PathId);
        return false;
    }

    Y_VERIFY_S(table->IsShardInSplitMergeOp(idx),
               "shardIdx: " << idx
               << " pathId: " << shardInfo->PathId
               << " lastOpId: " << lastOpId);
    return true;
}

TTxState &TSchemeShard::CreateTx(TOperationId opId, TTxState::ETxType txType, TPathId targetPath, TPathId sourcePath) {
    Y_VERIFY_S(!TxInFlight.contains(opId),
               "Trying to create duplicate Tx " << opId);
    TTxState& txState = TxInFlight[opId];
    txState = TTxState(txType, targetPath, sourcePath);
    TabletCounters->Simple()[TxTypeInFlightCounter(txType)].Add(1);
    txState.AcquirePathRefs(this);
    YDB_LOG_DEBUG("CreateTx for txid",
        {"txId", opId},
        {"type", TTxState::TypeName(txType)},
        {"targetPath", targetPath},
        {"sourcePath", sourcePath},
    );
    return txState;
}

TTxState *TSchemeShard::FindTx(TOperationId opId) {
    TTxState* txState = TxInFlight.FindPtr(opId);
    return txState;
}

TTxState* TSchemeShard::FindTxSafe(TOperationId opId, const TTxState::ETxType& txType) {
    TTxState* txState = FindTx(opId);
    Y_ABORT_UNLESS(txState);
    Y_ABORT_UNLESS(txState->TxType == txType);
    return txState;
}

void TSchemeShard::RemoveTx(const TActorContext &ctx, NIceDb::TNiceDb &db, TOperationId opId, TTxState *txState) {
    if (!txState) {
        txState = TxInFlight.FindPtr(opId);
    }
    if (!txState) {
        return;
    }

    YDB_LOG_DEBUG_CTX(ctx, "RemoveTx for txid",
        {"txId", opId},
    );

    PersistRemoveTx(db, opId, *txState);
    TabletCounters->Simple()[TxTypeInFlightCounter(txState->TxType)].Sub(1);

    if (txState->IsItActuallyMerge()) {
        TabletCounters->Cumulative()[TxTypeFinishedCounter(TTxState::TxMergeTablePartition)].Increment(1);
    } else {
        TabletCounters->Cumulative()[TxTypeFinishedCounter(txState->TxType)].Increment(1);
    }

    // TargetPathRef/SourcePathRef are released by TxInFlight.erase below

    // Check if this operation is part of an incremental restore and notify completion
    if (TxIdToIncrementalRestore.contains(opId.GetTxId())) {
        NotifyIncrementalRestoreOperationCompleted(opId, ctx);
    }

    TxInFlight.erase(opId); // must be called last, erases txState invalidating txState ptr
}

TMaybe<NKikimrSchemeOp::TPartitionConfig> TSchemeShard::GetTablePartitionConfigWithAlterData(TPathId pathId) const {
    Y_VERIFY_S(PathsById.contains(pathId), "Unknown pathId " << pathId);
    auto pTable = Tables.FindPtr(pathId);
    if (pTable) {
        TTableInfo::TPtr table = *pTable;
        if (table->AlterData) {
            return table->AlterData->PartitionConfigCompatible();
        }
        return table->PartitionConfig();
    }
    return Nothing();
}

void TSchemeShard::ExamineTreeVFS(TPathId nodeId, std::function<void (TPathElement::TPtr)> func, const TActorContext &ctx) {
    TPathElement::TPtr node = PathsById.at(nodeId);
    Y_ABORT_UNLESS(node);

    YDB_LOG_DEBUG_CTX(ctx, "ExamineTreeVFS visit path",
        {"pathId", nodeId},
        {"name", node->Name},
        {"type", NKikimrSchemeOp::EPathType_Name(node->PathType)},
        {"state", NKikimrSchemeOp::EPathState_Name(node->PathState)},
        {"stepDropped", node->StepDropped},
        {"droppedTxId", node->DropTxId},
        {"parentPathId", node->ParentPathId},
    );

    // node dropped and no hidden tx is in fly
    if (node->Dropped() && !Operations.contains(node->DropTxId)) {
        YDB_LOG_DEBUG_CTX(ctx, "ExamineTreeVFS skip path",
            {"pathId", nodeId},
        );

        if (node->IsTable()) { //lets check indexes
            for (auto childrenIt: node->GetChildren()) {
                ExamineTreeVFS(childrenIt.second, func, ctx);
            }
        }
        return;
    }

    YDB_LOG_DEBUG_CTX(ctx, "ExamineTreeVFS run path",
        {"pathId", nodeId},
    );

    func(node);

    for (auto childrenIt: node->GetChildren()) {
        ExamineTreeVFS(childrenIt.second, func, ctx);
    }
}

THashSet<TPathId> TSchemeShard::ListSubTree(TPathId subdomain_root, const TActorContext &ctx) {
    THashSet<TPathId> paths;

    auto savePath = [&] (TPathElement::TPtr node) {
        paths.insert(node->PathId);
    };

    ExamineTreeVFS(subdomain_root, savePath, ctx);

    return paths;
}

THashSet<TTxId> TSchemeShard::GetRelatedTransactions(const THashSet<TPathId> &paths, const TActorContext &ctx) {
    Y_UNUSED(ctx);
    THashSet<TTxId> transactions;

    for (const auto& txInFly: TxInFlight) {
        TOperationId opId = txInFly.first;
        const TTxState& state = txInFly.second;

        if (!paths.contains(state.TargetPathId)) {
            continue;
        }

        transactions.insert(opId.GetTxId());
    }

    return transactions;
}

THashSet<TShardIdx> TSchemeShard::CollectAllShards(const THashSet<TPathId> &paths) const {
    THashSet<TShardIdx> shards;

    for (const auto& shardItem: ShardInfos) {
        auto idx = shardItem.first;
        const TShardInfo& info = shardItem.second;

        if (!paths.contains(info.PathId)) {
            continue;
        }

        shards.insert(idx);
    }

    for (const auto& pathId: paths) {
        Y_ABORT_UNLESS(PathsById.contains(pathId));
        TPathElement::TPtr path = PathsById.at(pathId);
        if (!path->IsSubDomainRoot()) {
            continue;
        }
        TSubDomainInfo::TPtr domainInfo = SubDomains.at(pathId);
        const auto& domainShards = domainInfo->GetInternalShards();
        shards.insert(domainShards.begin(), domainShards.end());
    }

    return shards;
}

void TSchemeShard::UncountNode(TPathElement::TPtr node) {
    const auto isBackupTable = IsBackupTable(node->PathId);
    EPathCategory pathCategory;
    if (isBackupTable) {
        pathCategory = EPathCategory::Backup;
    } else if (node->IsSystemDirectory() || node->IsSysView()) {
        pathCategory = EPathCategory::System;
    } else {
        pathCategory = EPathCategory::Regular;
    }

    if (node->IsDomainRoot()) {
        ResolveDomainInfo(node->ParentPathId)->DecPathsInside(this, 1, pathCategory);
    } else {
        ResolveDomainInfo(node)->DecPathsInside(this, 1, pathCategory);
    }
    PathsById.at(node->ParentPathId)->DecAliveChildrenPrivate(isBackupTable);

    TabletCounters->Simple()[COUNTER_USER_ATTRIBUTES_COUNT].Sub(node->UserAttrs->Size());

    switch (node->PathType) {
    case TPathElement::EPathType::EPathTypeDir:
        TabletCounters->Simple()[COUNTER_DIR_COUNT].Sub(1);
        break;
    case TPathElement::EPathType::EPathTypeRtmrVolume:
        TabletCounters->Simple()[COUNTER_RTMR_VOLUME_COUNT].Sub(1);
        break;
    case TPathElement::EPathType::EPathTypeTable:
        TabletCounters->Simple()[COUNTER_TABLE_COUNT].Sub(1);
        break;
    case TPathElement::EPathType::EPathTypePersQueueGroup:
        TabletCounters->Simple()[COUNTER_PQ_GROUP_COUNT].Sub(1);
        break;
    case TPathElement::EPathType::EPathTypeSubDomain:
        TabletCounters->Simple()[COUNTER_SUB_DOMAIN_COUNT].Sub(1);
        break;
    case TPathElement::EPathType::EPathTypeExtSubDomain:
        TabletCounters->Simple()[COUNTER_EXTSUB_DOMAIN_COUNT].Sub(1);
        break;
    case TPathElement::EPathType::EPathTypeBlockStoreVolume:
        TabletCounters->Simple()[COUNTER_BLOCKSTORE_VOLUME_COUNT].Sub(1);
        break;
    case TPathElement::EPathType::EPathTypeFileStore:
        TabletCounters->Simple()[COUNTER_FILESTORE_COUNT].Sub(1);
        break;
    case TPathElement::EPathType::EPathTypeKesus:
        TabletCounters->Simple()[COUNTER_KESUS_COUNT].Sub(1);
        break;
    case TPathElement::EPathType::EPathTypeSolomonVolume:
        TabletCounters->Simple()[COUNTER_SOLOMON_VOLUME_COUNT].Sub(1);
        break;
    case TPathElement::EPathType::EPathTypeTableIndex:
        TabletCounters->Simple()[COUNTER_TABLE_INDEXES_COUNT].Sub(1);
        break;
    case TPathElement::EPathType::EPathTypeColumnStore:
    case TPathElement::EPathType::EPathTypeColumnTable:
        // TODO
        break;
    case TPathElement::EPathType::EPathTypeCdcStream:
        TabletCounters->Simple()[COUNTER_CDC_STREAMS_COUNT].Sub(1);
        break;
    case TPathElement::EPathType::EPathTypeSequence:
        TabletCounters->Simple()[COUNTER_SEQUENCE_COUNT].Sub(1);
        break;
    case TPathElement::EPathType::EPathTypeReplication:
        TabletCounters->Simple()[COUNTER_REPLICATION_COUNT].Sub(1);
        break;
    case TPathElement::EPathType::EPathTypeTransfer:
        TabletCounters->Simple()[COUNTER_TRANSFER_COUNT].Sub(1);
        break;
    case TPathElement::EPathType::EPathTypeBlobDepot:
        TabletCounters->Simple()[COUNTER_BLOB_DEPOT_COUNT].Sub(1);
        break;
    case TPathElement::EPathType::EPathTypeExternalTable:
        TabletCounters->Simple()[COUNTER_EXTERNAL_TABLE_COUNT].Sub(1);
        break;
    case TPathElement::EPathType::EPathTypeExternalDataSource:
        TabletCounters->Simple()[COUNTER_EXTERNAL_DATA_SOURCE_COUNT].Sub(1);
        break;
    case TPathElement::EPathType::EPathTypeView:
        TabletCounters->Simple()[COUNTER_VIEW_COUNT].Sub(1);
        break;
    case TPathElement::EPathType::EPathTypeResourcePool:
        TabletCounters->Simple()[COUNTER_RESOURCE_POOL_COUNT].Sub(1);
        break;
    case TPathElement::EPathType::EPathTypeBackupCollection:
        TabletCounters->Simple()[COUNTER_BACKUP_COLLECTION_COUNT].Sub(1);
        break;
    case TPathElement::EPathType::EPathTypeSysView:
        TabletCounters->Simple()[COUNTER_SYS_VIEW_COUNT].Sub(1);
        break;
    case TPathElement::EPathType::EPathTypeSecret:
        TabletCounters->Simple()[COUNTER_SECRET_COUNT].Sub(1);
        break;
    case TPathElement::EPathType::EPathTypeStreamingQuery: {
        TabletCounters->Simple()[COUNTER_STREAMING_QUERY_COUNT].Sub(1);
        const auto it = StreamingQueries.find(node->PathId);
        if (it != StreamingQueries.end()) {
            const auto& props = it->second->Properties.GetProperties();
            if (const auto runIt = props.find("run"); runIt != props.end() && runIt->second == "true") {
                TabletCounters->Simple()[COUNTER_RUNNING_STREAMING_QUERY_COUNT].Sub(1);
            }
        }
        break;
    }
    case TPathElement::EPathType::EPathTypeTestShardSet:
        TabletCounters->Simple()[COUNTER_TEST_SHARD_SET_COUNT].Sub(1);
        break;
    case TPathElement::EPathType::EPathTypeInvalid:
        Y_ABORT("impossible path type");
    }
}

void TSchemeShard::MarkAsMigrated(TPathElement::TPtr node, const TActorContext &ctx) {
    YDB_LOG_WARN_CTX(ctx, "Mark as Migrated path",
        {"pathId", node->PathId},
    );

    Y_ABORT_UNLESS(!node->Dropped());
    Y_VERIFY_S(PathsById.contains(ResolvePathIdForDomain(node)),
               "details:"
                   << " node->PathId: " << node->PathId
                   << ", node->DomainPathId: " << node->DomainPathId);

    Y_VERIFY_S(PathsById.at(ResolvePathIdForDomain(node))->IsExternalSubDomainRoot(),
               "details:"
                   << " pathId: " << ResolvePathIdForDomain(node)
                   << ", pathType: " << NKikimrSchemeOp::EPathType_Name(PathsById.at(ResolvePathIdForDomain(node))->PathType));

    node->PathState = TPathElement::EPathState::EPathStateMigrated;

    UncountNode(node);
}

void TSchemeShard::MarkAsDropping(TPathElement::TPtr node, TTxId txId, const TActorContext &ctx) {
    YDB_LOG_WARN_CTX(ctx, "Mark as Dropping path",
        {"txId", txId},
        {"pathId", node->PathId},
    );
    if (!node->Dropped()) {
        node->PathState = TPathElement::EPathState::EPathStateDrop;
        node->DropTxId = txId;
    }
}

void TSchemeShard::MarkAsDropping(const THashSet<TPathId> &paths, TTxId txId, const TActorContext &ctx) {
    for (auto id: paths) {
        MarkAsDropping(PathsById.at(id), txId, ctx);
    }
}

void TSchemeShard::DropNode(TPathElement::TPtr node, TStepId step, TTxId txId, NIceDb::TNiceDb &db, const TActorContext &ctx) {
    Y_VERIFY_S(node->PathState == TPathElement::EPathState::EPathStateDrop
               || node->IsMigrated(),
               "path id: " << node->PathId <<
                   " type: " << NKikimrSchemeOp::EPathType_Name(node->PathType) <<
                   " state: " << NKikimrSchemeOp::EPathState_Name(node->PathState) <<
                   " txid: " << txId);

    Y_ABORT_UNLESS(node->DropTxId == txId || node->IsMigrated());

    if (!node->IsMigrated()) {
        UncountNode(node);
    }

    node->SetDropped(step, txId);
    PersistDropStep(db, node->PathId, node->StepDropped, TOperationId(node->DropTxId, 0));

    switch (node->PathType) {
        case TPathElement::EPathType::EPathTypeTable:
            PersistRemoveTable(db, node->PathId, ctx);
            break;
        case TPathElement::EPathType::EPathTypeTableIndex:
            PersistRemoveTableIndex(db, node->PathId);
            break;
        case TPathElement::EPathType::EPathTypePersQueueGroup:
            PersistRemovePersQueueGroup(db, node->PathId);
            break;
        case TPathElement::EPathType::EPathTypeBlockStoreVolume:
            PersistRemoveBlockStoreVolume(db, node->PathId);
            break;
        case TPathElement::EPathType::EPathTypeFileStore:
            PersistRemoveFileStoreInfo(db, node->PathId);
            break;
        case TPathElement::EPathType::EPathTypeKesus:
            PersistRemoveKesusInfo(db, node->PathId);
            break;
        case TPathElement::EPathType::EPathTypeSolomonVolume:
            PersistRemoveSolomonVolume(db, node->PathId);
            break;
        case TPathElement::EPathType::EPathTypeColumnStore:
            PersistOlapStoreRemove(db, node->PathId);
            break;
        case TPathElement::EPathType::EPathTypeColumnTable:
            PersistColumnTableRemove(db, node->PathId, ctx);
            break;
        case TPathElement::EPathType::EPathTypeSubDomain:
        case TPathElement::EPathType::EPathTypeExtSubDomain:
            // N.B. we must not remove subdomains as part of a tree drop
            // SubDomains must be removed when there are no longer
            // any references to them, e.g. all shards have been deleted
            // and all operations have been completed.
            break;
        case TPathElement::EPathType::EPathTypeBlobDepot:
            AbortUnimplementedSchemeOperation<NKikimrSchemeOp::ESchemeOpDropBlobDepot>();
        case TPathElement::EPathType::EPathTypeTestShardSet:
            PersistRemoveTestShardSet(db, node->PathId);
            break;
        case TPathElement::EPathType::EPathTypeStreamingQuery:
            PersistRemoveStreamingQuery(db, node->PathId);
            break;
        default:
            // not all path types support removal
            break;
    }

    // If there was a pending AlterUserAttributes in progress when the path was dropped,
    // the UserAttributesAlterData rows in the local DB must be cleaned up explicitly.
    // PersistUserAttributes(..., nullptr) only removes UserAttributes rows and returns early
    // without touching UserAttributesAlterData, which would leave them orphaned and cause
    // a Y_VERIFY_S crash in ReadEverything on restart.
    PersistRemoveUserAttributesAlter(db, node);

    PersistUserAttributes(db, node->PathId, node->UserAttrs, nullptr);
}

void TSchemeShard::DropPaths(const THashSet<TPathId> &paths, TStepId step, TTxId txId, NIceDb::TNiceDb &db, const TActorContext &ctx) {
    for (auto id: paths) {
        DropNode(PathsById.at(id), step, txId, db, ctx);
    }
}

TString TSchemeShard::FillBackupTxBody(TPathId pathId, const NKikimrSchemeOp::TBackupTask& task, ui32 shardNum, TMessageSeqNo seqNo) const
{
    NKikimrTxDataShard::TFlatSchemeTransaction tx;
    FillSeqNo(tx, seqNo);
    auto backup = tx.MutableBackup();
    backup->CopyFrom(task);
    backup->SetTableId(pathId.LocalPathId);
    backup->SetShardNum(shardNum);

    TString txBody;
    Y_PROTOBUF_SUPPRESS_NODISCARD tx.SerializeToString(&txBody);
    return txBody;
}

void TSchemeShard::Handle(TEvDataShard::TEvCompactTableResult::TPtr &ev, const TActorContext &ctx) {
    switch (static_cast<ECompactionType>(ev->Cookie)) {
    case ECompactionType::Unspecified: // Backward compatibility for 0, handle like both Background and Forced.
        // For background compaction, it doesn't matter who started compaction.
        HandleBackgroundCompactionResult(ev, ctx);
        // For forced compaction, shards without a known compact operation will be ignored.
        HandleForcedCompactionResult(ev, ctx);
        break;
    case ECompactionType::Background:
        HandleBackgroundCompactionResult(ev, ctx);
        break;
    case ECompactionType::Forced:
        HandleForcedCompactionResult(ev, ctx);
        break;
    default:
        YDB_LOG_WARN_CTX(ctx, "Got TEvDataShard::TEvCompactTableResult with unknown cookie",
            {"cookie", ev->Cookie},
            {"tablet", ev->Get()->Record.GetTabletId()},
            {"schemeshard", TabletID()},
        );
        break;
    }
}

void TSchemeShard::Handle(TEvDataShard::TEvSchemaChanged::TPtr& ev, const TActorContext &ctx) {
    YDB_LOG_DEBUG_CTX(ctx, "Handle TEvSchemaChanged",
        {"tablet", TabletID()},
        {"message", ev->Get()->Record.ShortDebugString()},
        {"schemeshard", TabletID()},
    );

    const auto txId = TTxId(ev->Get()->Record.GetTxId());
    const auto tableId = TTabletId(ev->Get()->Record.GetOrigin());

    TActorId ackTo = ev->Get()->GetSource();

    if (!Operations.contains(txId)) {
        YDB_LOG_WARN_CTX(ctx, "Got TEvDataShard::TEvSchemaChanged for unknown txId",
            {"txId", txId},
            {"message", ev->Get()->Record.DebugString()},
            {"schemeshard", TabletID()},
        );

        auto event = MakeHolder<TEvDataShard::TEvSchemaChangedResult>(ui64(txId));
        ctx.Send(ackTo, event.Release());
        return;
    }

    auto partId = Operations.at(txId)->FindRelatedPartByTabletId(tableId, ctx);
    if (partId == InvalidSubTxId) {
        YDB_LOG_WARN_CTX(ctx, "Got TEvDataShard::TEvSchemaChanged for unknown part in txId",
            {"txId", txId},
            {"message", ev->Get()->Record.DebugString()},
            {"schemeshard", TabletID()},
        );

        auto event = MakeHolder<TEvDataShard::TEvSchemaChangedResult>(ui64(txId));
        ctx.Send(ackTo, event.Release());
        return;
    }

    Execute(CreateTxOperationReply(TOperationId(txId, partId), ev), ctx);
}

void TSchemeShard::Handle(TEvDataShard::TEvStateChanged::TPtr &ev, const TActorContext &ctx) {
    YDB_LOG_DEBUG_CTX(ctx, "Handle TEvStateChanged",
        {"message", ev->Get()->Record.ShortDebugString()},
        {"schemeshard", TabletID()},
    );

    Execute(CreateTxShardStateChanged(ev), ctx);
}


void TSchemeShard::Handle(TEvDataShard::TEvInitSplitMergeDestinationAck::TPtr& ev, const TActorContext& ctx) {
    const auto txId = TTxId(ev->Get()->Record.GetOperationCookie());
    const auto tabletId = TTabletId(ev->Get()->Record.GetTabletId());
    if (!Operations.contains(txId)) {
        YDB_LOG_WARN_CTX(ctx, "Got InitSplitMergeDestinationAck for unknown txId",
            {"txId", txId},
            {"datashard", tabletId},
            {"schemeshard", TabletID()},
        );
        return;
    }

    Execute(CreateTxOperationReply(TOperationId(txId, 0), ev), ctx);
}

void TSchemeShard::Handle(TEvDataShard::TEvSplitAck::TPtr& ev, const TActorContext& ctx) {
    const auto txId = TTxId(ev->Get()->Record.GetOperationCookie());
    const auto tabletId = TTabletId(ev->Get()->Record.GetTabletId());
    if (!Operations.contains(txId)) {
        YDB_LOG_WARN_CTX(ctx, "Got SplitAck for unknown txId",
            {"txId", txId},
            {"datashard", tabletId},
            {"schemeshard", TabletID()},
        );
        return;
    }

    Execute(CreateTxOperationReply(TOperationId(txId, 0), ev), ctx);
}

void TSchemeShard::Handle(TEvDataShard::TEvSplitPartitioningChangedAck::TPtr& ev, const TActorContext& ctx) {
    const auto txId = TTxId(ev->Get()->Record.GetOperationCookie());
    const auto tabletId = TTabletId(ev->Get()->Record.GetTabletId());
    if (!Operations.contains(txId)) {
        YDB_LOG_WARN_CTX(ctx, "Got TEvSplitPartitioningChangedAck for unknown txId",
            {"txId", txId},
            {"datashard", tabletId},
            {"schemeshard", TabletID()},
        );
        return;
    }

    Execute(CreateTxOperationReply(TOperationId(txId, 0), ev), ctx);
}

void TSchemeShard::Handle(TEvSchemeShard::TEvDescribeScheme::TPtr &ev, const TActorContext &ctx) {
    Execute(CreateTxDescribeScheme(ev), ctx);
}

void TSchemeShard::Handle(TEvSchemeShard::TEvNotifyTxCompletion::TPtr &ev, const TActorContext &ctx) {
    Execute(CreateTxNotifyTxCompletion(ev), ctx);
}

void TSchemeShard::Handle(TEvSchemeShard::TEvInitRootShard::TPtr& ev, const TActorContext& ctx) {
    Execute(CreateTxInitRootCompatibility(ev), ctx);
}

void TSchemeShard::Handle(NKikimr::NOlap::NBackground::TEvRemoveSession::TPtr& ev, const TActorContext& ctx) {
    auto txRemove = BackgroundSessionsManager->TxRemove(ev->Get()->GetClassName(), ev->Get()->GetIdentifier());
    YDB_LOG_VERIFY(!!txRemove);
    Execute(txRemove.release(), ctx);
}

void TSchemeShard::Handle(NKikimr::NOlap::NBackground::TEvExecuteGeneralLocalTransaction::TPtr& ev, const TActorContext& ctx) {
    Execute(ev->Get()->ExtractTransaction().release(), ctx);
}

void TSchemeShard::Handle(TEvSchemeShard::TEvInitTenantSchemeShard::TPtr &ev, const TActorContext &ctx) {
    Execute(CreateTxInitTenantSchemeShard(ev), ctx);
}

void TSchemeShard::Handle(TEvSchemeShard::TEvModifySchemeTransaction::TPtr &ev, const TActorContext &ctx) {
    if (IsReadOnlyMode) {
        ui64 txId = ev->Get()->Record.GetTxId();
        ui64 selfId = TabletID();
        auto result = MakeHolder<TEvSchemeShard::TEvModifySchemeTransactionResult>(
            NKikimrScheme::StatusReadOnly, txId, selfId, "Schema is in ReadOnly mode");

        ctx.Send(ev->Sender, result.Release());

        YDB_LOG_WARN_CTX(ctx, "Schema modification rejected because of ReadOnly mode",
            {"txId", txId},
            {"schemeshard", selfId},
        );
        return;
    }

    Execute(CreateTxOperationPropose(ev), ctx);
}

void TSchemeShard::Handle(TEvSchemeShard::TEvProcessingRequest::TPtr& ev, const TActorContext& ctx) {
    const auto processor = ev->Get()->RestoreProcessor();
    YDB_LOG_DEBUG_CTX(ctx, "TSchemeShard::Handle TEvProcessingRequest",
        {"processor", (processor ? processor->DebugString() : "nullptr")},
        {"schemeshard", TabletID()},
    );
    if (processor) {
        NKikimrScheme::TEvProcessingResponse result;
        processor->Process(*this, result);
        ctx.Send(ev->Sender, new TEvSchemeShard::TEvProcessingResponse(result));
    } else {
        ctx.Send(ev->Sender, new TEvSchemeShard::TEvProcessingResponse("cannot restore processor: " + ev->Get()->Record.GetClassName()));
    }
}

void TSchemeShard::Handle(TEvPrivate::TEvProgressOperation::TPtr &ev, const TActorContext &ctx) {
    const auto txId = TTxId(ev->Get()->TxId);
    if (!Operations.contains(txId)) {
        YDB_LOG_WARN_CTX(ctx, "Got TEvPrivate::TEvProgressOperation for unknown txId",
            {"txId", txId},
            {"schemeshard", TabletID()},
        );
        return;
    }

    Y_ABORT_UNLESS(ev->Get()->TxPartId != InvalidSubTxId);
    Execute(CreateTxOperationProgress(TOperationId(txId, ev->Get()->TxPartId)), ctx);
}

void TSchemeShard::Handle(TEvDataShard::TEvProposeTransactionAttachResult::TPtr& ev, const TActorContext& ctx)
{
    const auto txId = TTxId(ev->Get()->Record.GetTxId());
    if (!Operations.contains(txId)) {
        YDB_LOG_WARN_CTX(ctx, "Got TEvDataShard::TEvProposeTransactionAttachResult for unknown txId",
            {"txId", txId},
            {"message", ev->Get()->Record.ShortDebugString()},
            {"schemeshard", TabletID()},
        );
        return;
    }

    auto tabletId = TTabletId(ev->Get()->Record.GetTabletId());
    TSubTxId partId = Operations.at(txId)->FindRelatedPartByTabletId(tabletId, ctx);
    if (partId == InvalidSubTxId) {
        YDB_LOG_WARN_CTX(ctx, "Got TEvDataShard::TEvProposeTransactionAttachResult but partId is unknown",
            {"txId", txId},
            {"tablet", tabletId},
            {"schemeshard", TabletID()},
        );
        return;
    }

    Execute(CreateTxOperationReply(TOperationId(txId, partId), ev), ctx);
}

void TSchemeShard::Handle(TEvTabletPipe::TEvClientConnected::TPtr &ev, const TActorContext &ctx) {
    const auto tabletId = TTabletId(ev->Get()->TabletId);
    const TActorId clientId = ev->Get()->ClientId;

    YDB_LOG_TRACE_CTX(ctx, "Handle TEvClientConnected, connect to tablet",
        {"tablet", tabletId},
        {"status", NKikimrProto::EReplyStatus_Name(ev->Get()->Status)},
        {"schemeshard", TabletID()},
    );

    Y_ABORT_UNLESS(ev->Get()->Leader);

    if (PipeClientCache->OnConnect(ev)) {
        return; //all Ok
    }

    if (IndexBuildPipes.Has(clientId)) {
        Execute(CreatePipeRetry(IndexBuildPipes.GetOwnerId(clientId), IndexBuildPipes.GetTabletId(clientId)), ctx);
        return;
    }

    if (SetColumnConstraintPipes.Has(clientId)) {
        Execute(CreatePipeRetrySetColumnConstraint(SetColumnConstraintPipes.GetOwnerId(clientId), SetColumnConstraintPipes.GetTabletId(clientId)), ctx);
        return;
    }

    if (IncrementalRestorePipes.Has(clientId)) {
        RetryIncrementalRestorePipe(IncrementalRestorePipes.GetOwnerId(clientId),
                                    IncrementalRestorePipes.GetTabletId(clientId), ctx);
        return;
    }

    if (CdcStreamScanPipes.Has(clientId)) {
        Execute(CreatePipeRetry(CdcStreamScanPipes.GetOwnerId(clientId), CdcStreamScanPipes.GetTabletId(clientId)), ctx);
        return;
    }

    if (ShardDeleter.Has(tabletId, clientId)) {
        ShardDeleter.ResendDeleteRequests(TTabletId(ev->Get()->TabletId), ShardInfos, ctx);
        return;
    }

    if (ParentDomainLink.HasPipeTo(tabletId, clientId)) {
        ParentDomainLink.AtPipeError(ctx);
        return;
    }

    if (clientId == SAPipeClientId) {
        ConnectToSA();
        return;
    }

    YDB_LOG_INFO_CTX(ctx, "Failed to connect to tablet",
        {"tablet", tabletId},
        {"schemeshard", TabletID()},
    );

    BorrowedCompactionHandleDisconnect(tabletId, clientId);
    ConditionalEraseHandleDisconnect(tabletId, clientId, ctx);
    if (IsDomainSchemeShard) {
        RootShredManager->HandleDisconnect(tabletId, clientId, ctx);
    }
    TenantShredManager->HandleDisconnect(tabletId, clientId, ctx);
    RestartPipeTx(tabletId, ctx);
}

void TSchemeShard::Handle(TEvTabletPipe::TEvServerConnected::TPtr &ev, const TActorContext &ctx) {
    Y_UNUSED(ev);
    Y_UNUSED(ctx);

    YDB_LOG_TRACE_CTX(ctx, "Pipe server connected",
        {"tablet", ev->Get()->TabletId},
        {"schemeshard", TabletID()},
    );
}

void TSchemeShard::Handle(TEvTabletPipe::TEvClientDestroyed::TPtr &ev, const TActorContext &ctx) {
    const auto tabletId = TTabletId(ev->Get()->TabletId);
    const TActorId clientId = ev->Get()->ClientId;

    YDB_LOG_TRACE_CTX(ctx, "Client pipe is reset",
        {"tablet", tabletId},
        {"schemeshard", TabletID()},
    );

    PipeClientCache->OnDisconnect(ev);

    if (IndexBuildPipes.Has(clientId)) {
        Execute(CreatePipeRetry(IndexBuildPipes.GetOwnerId(clientId), IndexBuildPipes.GetTabletId(clientId)), ctx);
        return;
    }

    if (SetColumnConstraintPipes.Has(clientId)) {
        Execute(CreatePipeRetrySetColumnConstraint(SetColumnConstraintPipes.GetOwnerId(clientId), SetColumnConstraintPipes.GetTabletId(clientId)), ctx);
        return;
    }

    if (IncrementalRestorePipes.Has(clientId)) {
        RetryIncrementalRestorePipe(IncrementalRestorePipes.GetOwnerId(clientId),
                                    IncrementalRestorePipes.GetTabletId(clientId), ctx);
        return;
    }

    if (CdcStreamScanPipes.Has(clientId)) {
        Execute(CreatePipeRetry(CdcStreamScanPipes.GetOwnerId(clientId), CdcStreamScanPipes.GetTabletId(clientId)), ctx);
        return;
    }

    if (ShardDeleter.Has(tabletId, clientId)) {
        ShardDeleter.ResendDeleteRequests(tabletId, ShardInfos, ctx);
        return;
    }

    if (ParentDomainLink.HasPipeTo(tabletId, clientId)) {
        ParentDomainLink.AtPipeError(ctx);
        return;
    }

    if (clientId == SAPipeClientId) {
        ConnectToSA();
        return;
    }

    BorrowedCompactionHandleDisconnect(tabletId, clientId);
    ConditionalEraseHandleDisconnect(tabletId, clientId, ctx);
    if (IsDomainSchemeShard) {
        RootShredManager->HandleDisconnect(tabletId, clientId, ctx);
    }
    TenantShredManager->HandleDisconnect(tabletId, clientId, ctx);
    RestartPipeTx(tabletId, ctx);
}

void TSchemeShard::Handle(TEvTabletPipe::TEvServerDisconnected::TPtr &ev, const TActorContext &ctx) {
    YDB_LOG_TRACE_CTX(ctx, "Server pipe is reset",
        {"tablet", ev->Get()->TabletId},
        {"schemeshard", TabletID()},
    );
}

void TSchemeShard::Handle(TEvSchemeShard::TEvSyncTenantSchemeShard::TPtr& ev, const TActorContext& ctx) {
    const auto& record = ev->Get()->Record;
    YDB_LOG_DEBUG_CTX(ctx, "Handle TEvSyncTenantSchemeShard",
        {"message", record.ShortDebugString()},
        {"schemeshard", TabletID()},
    );
    Y_VERIFY_S(IsDomainSchemeShard, "unexpected message: schemeshard: " << TabletID() << " msg: " << record.DebugString());

    const TPathId pathId(record.GetDomainSchemeShard(), record.GetDomainPathId());

    if (!SubDomains.contains(pathId)) {
        YDB_LOG_WARN_CTX(ctx, "Handle TEvSyncTenantSchemeShard: ignore spurious message from dropped subdomain's schemeshard (partial cleanup)",
            {"subdomainPathId", pathId},
            {"schemeshard", TabletID()},
        );
        return;
    }

    if (!PathsById.contains(pathId)) {
        YDB_LOG_WARN_CTX(ctx, "Handle TEvSyncTenantSchemeShard: ignore spurious message from dropped subdomain's schemeshard (full cleanup)",
            {"subdomainPathId", pathId},
            {"schemeshard", TabletID()},
        );
        return;
    }

    if (PathsById.at(pathId)->Dropped()) {
        // This could happen when root schemeshard reboots just after marking subdomain's path as dropped
        // but before being able to begin subdomain cleanup. Then, if tenant schemeshard tablet is still alive,
        // it will detect disconnect error in pipe-to-parent, re-establish connection and send TEvSyncTenantSchemeShard.
        // Root schemeshard should ignore it and should not register dropped subdomain in subdomain links again.
        YDB_LOG_WARN_CTX(ctx, "Handle TEvSyncTenantSchemeShard: ignore spurious message from dropped subdomain's schemeshard (pre cleanup)",
            {"subdomainPathId", pathId},
            {"schemeshard", TabletID()},
        );
        return;
    }

    if (SubDomainsLinks.Sync(ev, ctx)) {
        Execute(CreateTxSyncTenant(pathId), ctx);
    }
}

void TSchemeShard::Handle(TEvSchemeShard::TEvUpdateTenantSchemeShard::TPtr& ev, const TActorContext& ctx) {
    const auto& record = ev->Get()->Record;
    YDB_LOG_INFO_CTX(ctx, "Handle TEvUpdateTenantSchemeShard",
        {"message", record.ShortDebugString()},
        {"schemeshard", TabletID()},
    );
    Y_VERIFY_S(!IsDomainSchemeShard, "unexpected message: schemeshard: " << TabletID() << " msg: " << record.DebugString());

    Execute(CreateTxUpdateTenant(ev), ctx);
}

void TSchemeShard::Handle(NSchemeBoard::NSchemeshardEvents::TEvUpdateAck::TPtr& ev, const TActorContext& ctx) {
    const auto& record = ev->Get()->Record;
    YDB_LOG_INFO_CTX(ctx, "Handle TEvUpdateAck",
        {"message", record.ShortDebugString()},
        {"cookie", ev->Cookie},
        {"schemeshard", TabletID()},
    );

    const auto pathId = TPathId(ev->Get()->Record.GetPathOwnerId(), ev->Get()->Record.GetLocalPathId());
    if (DelayedInitTenantReply && DelayedInitTenantDestination && pathId == RootPathId()) {
        ctx.Send(DelayedInitTenantDestination, DelayedInitTenantReply.Release());
        DelayedInitTenantDestination = {};
    }

    const auto txId = TTxId(ev->Cookie);
    if (!txId) {
        // There was no txId, so we are not waiting for an ack
        return;
    }

    if (!Operations.contains(txId) && !Publications.contains(txId)) {
        YDB_LOG_WARN_CTX(ctx, "Got TEvUpdateAck for unknown txId",
            {"txId", txId},
            {"schemeshard", TabletID()},
        );
        return;
    }

    Execute(CreateTxAckPublishToSchemeBoard(ev), ctx);
}

void TSchemeShard::Handle(TEvTxProcessing::TEvPlanStep::TPtr &ev, const TActorContext &ctx) {
    Execute(CreateTxOperationPlanStep(ev), ctx);
}

void TSchemeShard::Handle(TEvHive::TEvCreateTabletReply::TPtr &ev, const TActorContext &ctx) {
    YDB_LOG_DEBUG_CTX(ctx, "Handle TEvCreateTabletReply",
        {"schemeshard", TabletID()},
        {"message", ev->Get()->Record.ShortDebugString()},
    );

    auto shardIdx = TShardIdx(ev->Get()->Record.GetOwner(),
                              TLocalShardIdx(ev->Get()->Record.GetOwnerIdx()));

    if (!ShardInfos.contains(shardIdx)) {
        YDB_LOG_WARN_CTX(ctx, "Got TEvCreateTabletReply for unknown shard idx",
            {"shardIdx", shardIdx},
            {"tablet", ev->Get()->Record.GetTabletID()},
        );
        return;
    }

    TShardInfo& shardInfo = ShardInfos[shardIdx];
    const auto txId = shardInfo.CurrentTxId;

    if (!Operations.contains(txId)) {
        YDB_LOG_WARN_CTX(ctx, "Got TEvCreateTabletReply for unknown txId",
            {"txId", txId},
            {"shardIdx", shardIdx},
            {"tablet", ev->Get()->Record.GetTabletID()},
            {"schemeshard", TabletID()},
        );
        return;
    }

    TSubTxId partId = Operations.at(txId)->FindRelatedPartByShardIdx(shardIdx, ctx);
    if (partId == InvalidSubTxId) {
        YDB_LOG_WARN_CTX(ctx, "Got TEvCreateTabletReply but partId is unknown",
            {"txId", txId},
            {"shardIdx", shardIdx},
            {"tablet", ev->Get()->Record.GetTabletID()},
            {"schemeshard", TabletID()},
        );
        return;
    }

    Execute(CreateTxOperationReply(TOperationId(txId, partId), ev), ctx);
}

void TSchemeShard::Handle(TEvHive::TEvAdoptTabletReply::TPtr &ev, const TActorContext &ctx) {
    auto shardIdx = MakeLocalId(TLocalShardIdx(ev->Get()->Record.GetOwnerIdx()));      // internal id

    if (!ShardInfos.contains(shardIdx)) {
        YDB_LOG_WARN_CTX(ctx, "Got TEvAdoptTabletReply for unknown shard idx",
            {"shardIdx", shardIdx},
            {"tablet", ev->Get()->Record.GetTabletID()},
        );
        return;
    }

    TShardInfo& shardInfo = ShardInfos[shardIdx];
    const auto txId = shardInfo.CurrentTxId;

    if (!Operations.contains(txId)) {
        YDB_LOG_WARN_CTX(ctx, "Got TEvAdoptTabletReply for unknown txId",
            {"txId", txId},
            {"shardIdx", shardIdx},
            {"tablet", ev->Get()->Record.GetTabletID()},
        );

        return;
    }

    Execute(CreateTxOperationReply(TOperationId(txId, 0), ev), ctx);
}

void TSchemeShard::Handle(TEvHive::TEvDeleteTabletReply::TPtr &ev, const TActorContext &ctx) {
    YDB_LOG_DEBUG_CTX(ctx, "Free tablet reply",
        {"message", ev->Get()->Record.ShortDebugString()},
        {"schemeshard", TabletID()},
    );

    Execute(CreateTxDeleteTabletReply(ev), ctx);
}

void TSchemeShard::Handle(TEvHive::TEvDeleteOwnerTabletsReply::TPtr &ev, const TActorContext &ctx) {
    auto& record = ev->Get()->Record;

    YDB_LOG_DEBUG_CTX(ctx, "Free owner tablets reply",
        {"message", record.ShortDebugString()},
        {"schemeshard", TabletID()},
    );

    const auto txId = TTxId(record.GetTxId());

    if (!Operations.contains(txId)) {
        YDB_LOG_WARN_CTX(ctx, "Got TEvDeleteOwnerTabletsReply for unknown txId",
            {"txId", txId},
            {"ownerId", record.GetOwner()},
            {"hive", record.GetOrigin()},
            {"schemeshard", TabletID()},
        );
        return;
    }

    Execute(CreateTxOperationReply(TOperationId(txId, 0), ev), ctx);
}

void TSchemeShard::Handle(TEvHive::TEvUpdateTabletsObjectReply::TPtr &ev, const TActorContext &ctx) {
    auto& record = ev->Get()->Record;

    YDB_LOG_DEBUG_CTX(ctx, "Update tablets object reply",
        {"message", record.ShortDebugString()},
        {"schemeshard", TabletID()},
    );

    const auto txId = TTxId(record.GetTxId());
    const auto partId = TSubTxId(record.GetTxPartId());

    if (!Operations.contains(txId)) {
        YDB_LOG_WARN_CTX(ctx, "Got TEvUpdateTabletsObjectReply for unknown txId",
            {"txId", txId},
            {"schemeshard", TabletID()},
        );
        return;
    }

    Execute(CreateTxOperationReply(TOperationId(txId, partId), ev), ctx);
}

void TSchemeShard::Handle(TEvHive::TEvUpdateDomainReply::TPtr &ev, const TActorContext &ctx) {
    const auto& record = ev->Get()->Record;

    YDB_LOG_DEBUG_CTX(ctx, "Update domain reply",
        {"message", record.ShortDebugString()},
        {"schemeshard", TabletID()},
    );

    const auto txId = TTxId(record.GetTxId());
    if (!Operations.contains(txId)) {
        YDB_LOG_WARN_CTX(ctx, "Got TEvUpdateDomainReply for unknown txId",
            {"txId", txId},
            {"schemeshard", TabletID()},
        );
        return;
    }

    const auto tabletId = TTabletId(record.GetOrigin());
    const auto partId = Operations.at(txId)->FindRelatedPartByTabletId(tabletId, ctx);
    if (partId == InvalidSubTxId) {
        YDB_LOG_WARN_CTX(ctx, "Got TEvHive::TEvUpdateDomainReply but partId is unknown",
            {"txId", txId},
            {"tablet", tabletId},
            {"schemeshard", TabletID()},
        );
        return;
    }

    Execute(CreateTxOperationReply(TOperationId(txId, partId), ev), ctx);
}

void TSchemeShard::Handle(TEvPersQueue::TEvDropTabletReply::TPtr &ev, const TActorContext &ctx) {

    const auto txId = TTxId(ev->Get()->Record.GetTxId());
    if (!Operations.contains(txId)) {
        YDB_LOG_WARN_CTX(ctx, "Got TEvPersQueue::TEvDropTabletReply for unknown txId",
            {"txId", txId},
            {"message", ev->Get()->Record.ShortDebugString()},
        );
        return;
    }

    auto tabletId = TTabletId(ev->Get()->Record.GetTabletId());
    TSubTxId partId = Operations.at(txId)->FindRelatedPartByTabletId(tabletId, ctx);
    if (partId == InvalidSubTxId) {
        YDB_LOG_WARN_CTX(ctx, "Got TEvPersQueue::TEvDropTabletReply but partId is unknown",
            {"txId", txId},
            {"tablet", tabletId},
            {"schemeshard", TabletID()},
        );
        return;
    }

    Execute(CreateTxOperationReply(TOperationId(txId, partId), ev), ctx);
}

void TSchemeShard::Handle(TEvPersQueue::TEvUpdateConfigResponse::TPtr& ev, const TActorContext& ctx)
{
    const TTxId txId(ev->Get()->Record.GetTxId());
    if (!Operations.contains(txId)) {
        YDB_LOG_WARN_CTX(ctx, "Got TEvPersQueue::TEvUpdateConfigResponse for unknown txId",
            {"txId", txId},
            {"message", ev->Get()->Record.ShortDebugString()},
        );
        return;
    }

    const TTabletId tabletId(ev->Get()->Record.GetOrigin());
    const TSubTxId partId = Operations.at(txId)->FindRelatedPartByTabletId(tabletId, ctx);
    if (partId == InvalidSubTxId) {
        YDB_LOG_WARN_CTX(ctx, "Got TEvUpdateConfigResponse but partId is unknown",
            {"txId", txId},
            {"tablet", tabletId},
            {"schemeshard", TabletID()},
        );
        return;
    }

    Execute(CreateTxOperationReply(TOperationId(txId, partId), ev), ctx);
}

void TSchemeShard::Handle(TEvPersQueue::TEvProposeTransactionResult::TPtr& ev, const TActorContext& ctx)
{
    const TTxId txId(ev->Get()->Record.GetTxId());
    if (!Operations.contains(txId)) {
        YDB_LOG_WARN_CTX(ctx, "Got TEvPersQueue::TEvProposeTransactionResult for unknown txId",
            {"txId", txId},
            {"message", ev->Get()->Record.ShortDebugString()},
        );
        return;
    }

    const TTabletId tabletId(ev->Get()->Record.GetOrigin());
    const TSubTxId partId = Operations.at(txId)->FindRelatedPartByTabletId(tabletId, ctx);
    if (partId == InvalidSubTxId) {
        YDB_LOG_WARN_CTX(ctx, "Got TEvProposeTransactionResult but partId is unknown",
            {"txId", txId},
            {"tablet", tabletId},
            {"schemeshard", TabletID()},
        );
        return;
    }

    Execute(CreateTxOperationReply(TOperationId(txId, partId), ev), ctx);
}

void TSchemeShard::Handle(TEvBlobDepot::TEvApplyConfigResult::TPtr& ev, const TActorContext& ctx) {
    const TTxId txId(ev->Get()->Record.GetTxId());
    const TTabletId tabletId(ev->Get()->Record.GetTabletId());
    if (const auto it = Operations.find(txId); it == Operations.end()) {
        YDB_LOG_WARN_CTX(ctx, "Got TEvBlobDepot::TEvApplyConfigResult for unknown txId",
            {"txId", txId},
            {"message", ev->Get()->Record.ShortDebugString()},
        );
    } else if (const TSubTxId partId = it->second->FindRelatedPartByTabletId(tabletId, ctx); partId == InvalidSubTxId) {
        YDB_LOG_WARN_CTX(ctx, "Got TEvBlobDepot::TEvApplyConfigResult but partId is unknown",
            {"txId", txId},
            {"tablet", tabletId},
            {"schemeshard", TabletID()},
        );
    } else {
        Execute(CreateTxOperationReply(TOperationId(txId, partId), ev), ctx);
    }
}

void TSchemeShard::Handle(TEvColumnShard::TEvProposeTransactionResult::TPtr &ev, const TActorContext &ctx) {
    YDB_LOG_DEBUG_CTX(ctx, "Handle TEvProposeTransactionResult",
        {"schemeshard", TabletID()},
        {"message", ev->Get()->Record.ShortDebugString()},
    );

    const auto txId = TTxId(ev->Get()->Record.GetTxId());
    if (!Operations.contains(txId)) {
        YDB_LOG_WARN_CTX(ctx, "Got TEvColumnShard::TEvProposeTransactionResult for unknown txId, ignore it",
            {"txId", txId},
            {"message", ev->Get()->Record.ShortDebugString()},
            {"schemeshard", TabletID()},
        );
        return;
    }

    auto tabletId = TTabletId(ev->Get()->Record.GetOrigin());
    TSubTxId partId = Operations.at(txId)->FindRelatedPartByTabletId(tabletId, ctx);
    if (partId == InvalidSubTxId) {
        YDB_LOG_WARN_CTX(ctx, "Got TEvProposeTransactionResult but partId is unknown",
            {"txId", txId},
            {"tablet", tabletId},
            {"schemeshard", TabletID()},
        );
        return;
    }
    Execute(CreateTxOperationReply(TOperationId(txId, partId), ev), ctx);
}

void TSchemeShard::Handle(TEvColumnShard::TEvNotifyTxCompletionResult::TPtr &ev, const TActorContext &ctx) {
    YDB_LOG_DEBUG_CTX(ctx, "Handle TEvNotifyTxCompletionResult",
        {"schemeshard", TabletID()},
        {"message", ev->Get()->Record.ShortDebugString()},
    );

    const auto txId = TTxId(ev->Get()->Record.GetTxId());
    if (!Operations.contains(txId)) {
        YDB_LOG_WARN_CTX(ctx, "Got TEvColumnShard::TEvNotifyTxCompletionResult for unknown txId, ignore it",
            {"txId", txId},
            {"message", ev->Get()->Record.ShortDebugString()},
            {"schemeshard", TabletID()},
        );
        return;
    }

    auto tabletId = TTabletId(ev->Get()->Record.GetOrigin());
    TSubTxId partId = Operations.at(txId)->FindRelatedPartByTabletId(tabletId, ctx);
    if (partId == InvalidSubTxId) {
        YDB_LOG_WARN_CTX(ctx, "Got TEvNotifyTxCompletionResult but partId is unknown",
            {"txId", txId},
            {"tablet", tabletId},
            {"schemeshard", TabletID()},
        );
        return;
    }
    Execute(CreateTxOperationReply(TOperationId(txId, partId), ev), ctx);
}

void TSchemeShard::Handle(NSequenceShard::TEvSequenceShard::TEvCreateSequenceResult::TPtr &ev, const TActorContext &ctx) {
    YDB_LOG_DEBUG_CTX(ctx, "Handle TEvCreateSequenceResult",
        {"schemeshard", TabletID()},
        {"message", ev->Get()->Record.ShortDebugString()},
    );

    TTxId txId = TTxId(ev->Get()->Record.GetTxId());
    TSubTxId partId = TSubTxId(ev->Get()->Record.GetTxPartId());
    Execute(CreateTxOperationReply(TOperationId(txId, partId), ev), ctx);
}

void TSchemeShard::Handle(NSequenceShard::TEvSequenceShard::TEvDropSequenceResult::TPtr &ev, const TActorContext &ctx) {
    YDB_LOG_DEBUG_CTX(ctx, "Handle TEvDropSequenceResult",
        {"schemeshard", TabletID()},
        {"message", ev->Get()->Record.ShortDebugString()},
    );

    TTxId txId = TTxId(ev->Get()->Record.GetTxId());
    TSubTxId partId = TSubTxId(ev->Get()->Record.GetTxPartId());
    Execute(CreateTxOperationReply(TOperationId(txId, partId), ev), ctx);
}

void TSchemeShard::Handle(NSequenceShard::TEvSequenceShard::TEvUpdateSequenceResult::TPtr &ev, const TActorContext &ctx) {
    YDB_LOG_DEBUG_CTX(ctx, "Handle TEvUpdateSequenceResult",
        {"schemeshard", TabletID()},
        {"message", ev->Get()->Record.ShortDebugString()},
    );

    TTxId txId = TTxId(ev->Get()->Record.GetTxId());
    TSubTxId partId = TSubTxId(ev->Get()->Record.GetTxPartId());
    Execute(CreateTxOperationReply(TOperationId(txId, partId), ev), ctx);
}

void TSchemeShard::Handle(NSequenceShard::TEvSequenceShard::TEvFreezeSequenceResult::TPtr &ev, const TActorContext &ctx) {
    YDB_LOG_DEBUG_CTX(ctx, "Handle TEvFreezeSequenceResult",
        {"schemeshard", TabletID()},
        {"message", ev->Get()->Record.ShortDebugString()},
    );

    TTxId txId = TTxId(ev->Get()->Record.GetTxId());
    TSubTxId partId = TSubTxId(ev->Get()->Record.GetTxPartId());
    Execute(CreateTxOperationReply(TOperationId(txId, partId), ev), ctx);
}

void TSchemeShard::Handle(NSequenceShard::TEvSequenceShard::TEvRestoreSequenceResult::TPtr &ev, const TActorContext &ctx) {
    YDB_LOG_DEBUG_CTX(ctx, "Handle TEvRestoreSequenceResult",
        {"schemeshard", TabletID()},
        {"message", ev->Get()->Record.ShortDebugString()},
    );

    TTxId txId = TTxId(ev->Get()->Record.GetTxId());
    TSubTxId partId = TSubTxId(ev->Get()->Record.GetTxPartId());
    Execute(CreateTxOperationReply(TOperationId(txId, partId), ev), ctx);
}

void TSchemeShard::Handle(NSequenceShard::TEvSequenceShard::TEvRedirectSequenceResult::TPtr &ev, const TActorContext &ctx) {
    YDB_LOG_DEBUG_CTX(ctx, "Handle TEvRedirectSequenceResult",
        {"schemeshard", TabletID()},
        {"message", ev->Get()->Record.ShortDebugString()},
    );

    TTxId txId = TTxId(ev->Get()->Record.GetTxId());
    TSubTxId partId = TSubTxId(ev->Get()->Record.GetTxPartId());
    Execute(CreateTxOperationReply(TOperationId(txId, partId), ev), ctx);
}

void TSchemeShard::Handle(NSequenceShard::TEvSequenceShard::TEvGetSequenceResult::TPtr &ev, const TActorContext &ctx) {
    YDB_LOG_DEBUG_CTX(ctx, "Handle TEvGetSequenceResult",
        {"schemeshard", TabletID()},
        {"message", ev->Get()->Record.ShortDebugString()},
    );

    TTxId txId = TTxId(ev->Get()->Record.GetTxId());
    TSubTxId partId = TSubTxId(ev->Get()->Record.GetTxPartId());
    Execute(CreateTxOperationReply(TOperationId(txId, partId), ev), ctx);
}

void TSchemeShard::Handle(NReplication::TEvController::TEvCreateReplicationResult::TPtr &ev, const TActorContext &ctx) {
    YDB_LOG_DEBUG_CTX(ctx, "Handle TEvCreateReplicationResult",
        {"schemeshard", TabletID()},
        {"message", ev->Get()->Record.ShortDebugString()},
    );

    const auto txId = TTxId(ev->Get()->Record.GetOperationId().GetTxId());
    const auto partId = TSubTxId(ev->Get()->Record.GetOperationId().GetPartId());
    Execute(CreateTxOperationReply(TOperationId(txId, partId), ev), ctx);
}

void TSchemeShard::Handle(NReplication::TEvController::TEvAlterReplicationResult::TPtr &ev, const TActorContext &ctx) {
    YDB_LOG_DEBUG_CTX(ctx, "Handle TEvAlterReplicationResult",
        {"schemeshard", TabletID()},
        {"message", ev->Get()->Record.ShortDebugString()},
    );

    const auto txId = TTxId(ev->Get()->Record.GetOperationId().GetTxId());
    const auto partId = TSubTxId(ev->Get()->Record.GetOperationId().GetPartId());
    Execute(CreateTxOperationReply(TOperationId(txId, partId), ev), ctx);
}

void TSchemeShard::Handle(NReplication::TEvController::TEvDropReplicationResult::TPtr &ev, const TActorContext &ctx) {
    YDB_LOG_DEBUG_CTX(ctx, "Handle TEvDropReplicationResult",
        {"schemeshard", TabletID()},
        {"message", ev->Get()->Record.ShortDebugString()},
    );

    const auto txId = TTxId(ev->Get()->Record.GetOperationId().GetTxId());
    const auto partId = TSubTxId(ev->Get()->Record.GetOperationId().GetPartId());
    Execute(CreateTxOperationReply(TOperationId(txId, partId), ev), ctx);
}

void TSchemeShard::Handle(TEvDataShard::TEvProposeTransactionResult::TPtr &ev, const TActorContext &ctx) {
    YDB_LOG_DEBUG_CTX(ctx, "Handle TEvProposeTransactionResult",
        {"schemeshard", TabletID()},
        {"message", ev->Get()->Record.ShortDebugString()},
    );

    const auto txId = TTxId(ev->Get()->Record.GetTxId());
    if (!Operations.contains(txId)) {
        YDB_LOG_WARN_CTX(ctx, "Got TEvDataShard::TEvProposeTransactionResult for unknown txId, ignore it",
            {"txId", txId},
            {"message", ev->Get()->Record.ShortDebugString()},
            {"schemeshard", TabletID()},
        );
        return;
    }

    auto tabletId = TTabletId(ev->Get()->Record.GetOrigin());
    TSubTxId partId = Operations.at(txId)->FindRelatedPartByTabletId(tabletId, ctx);
    if (partId == InvalidSubTxId) {
        YDB_LOG_WARN_CTX(ctx, "Got TEvProposeTransactionResult but partId is unknown",
            {"txId", txId},
            {"tablet", tabletId},
            {"schemeshard", TabletID()},
        );
        return;
    }
    Execute(CreateTxOperationReply(TOperationId(txId, partId), ev), ctx);
}

void TSchemeShard::Handle(TEvSubDomain::TEvConfigureStatus::TPtr &ev, const TActorContext &ctx) {
    const auto& record = ev->Get()->Record;
    auto tabletId = TTabletId(record.GetOnTabletId());

    TOperationId opId = RouteIncoming(tabletId, ctx);
    if (!opId) {
        YDB_LOG_WARN_CTX(ctx, "Got TEvSubDomain::TEvConfigureStatus: no route has found by tabletId",
            {"tablet", tabletId},
            {"message", ev->Get()->Record.ShortDebugString()},
        );
        return;
    }
    Y_ABORT_UNLESS(opId.GetTxId());

    if (opId.GetSubTxId() == InvalidSubTxId) {
        YDB_LOG_WARN_CTX(ctx, "Got TEvSubDomain::TEvConfigureStatus but partId is unknown",
            {"txId", opId.GetTxId()},
            {"tablet", tabletId},
            {"schemeshard", TabletID()},
        );
        return;
    }

    Execute(CreateTxOperationReply(opId, ev), ctx);
}

void TSchemeShard::Handle(TEvBlockStore::TEvUpdateVolumeConfigResponse::TPtr& ev, const TActorContext& ctx) {
    const auto txId = TTxId(ev->Get()->Record.GetTxId());
    if (!Operations.contains(txId)) {
        YDB_LOG_WARN_CTX(ctx, "Got TEvBlockStore::TEvUpdateVolumeConfigResponse for unknown txId",
            {"txId", txId},
            {"tablet", ev->Get()->Record.GetOrigin()},
            {"schemeshard", TabletID()},
        );
        return;
    }

    auto tabletId = TTabletId(ev->Get()->Record.GetOrigin());
    auto partId = Operations.at(txId)->FindRelatedPartByTabletId(tabletId, ctx);
    if (partId == InvalidSubTxId) {
        YDB_LOG_WARN_CTX(ctx, "Got TEvUpdateVolumeConfigResponse but partId is unknown",
            {"txId", txId},
            {"tablet", tabletId},
            {"schemeshard", TabletID()},
        );
        return;
    }

    Execute(CreateTxOperationReply(TOperationId(txId, partId), ev), ctx);
}

void TSchemeShard::Handle(TEvFileStore::TEvUpdateConfigResponse::TPtr& ev, const TActorContext& ctx) {
    const auto txId = TTxId(ev->Get()->Record.GetTxId());
    if (!Operations.contains(txId)) {
        YDB_LOG_WARN_CTX(ctx, "Got TEvFileStore::TEvUpdateConfigResponse for unknown txId",
            {"txId", txId},
            {"tablet", ev->Get()->Record.GetOrigin()},
            {"schemeshard", TabletID()},
        );
        return;
    }

    auto tabletId = TTabletId(ev->Get()->Record.GetOrigin());
    auto partId = Operations.at(txId)->FindRelatedPartByTabletId(tabletId, ctx);
    if (partId == InvalidSubTxId) {
        YDB_LOG_WARN_CTX(ctx, "Got TEvUpdateVolumeConfigResponse but partId is unknown",
            {"txId", txId},
            {"tablet", tabletId},
            {"schemeshard", TabletID()},
        );
        return;
    }

    Execute(CreateTxOperationReply(TOperationId(txId, partId), ev), ctx);
}

void TSchemeShard::Handle(TEvSchemeShard::TEvInitTenantSchemeShardResult::TPtr& ev, const TActorContext& ctx) {
    const auto& record = ev->Get()->Record;
    auto tabletId = TTabletId(record.GetTenantSchemeShard());

    TOperationId opId = RouteIncoming(tabletId, ctx);
    if (!opId) {
        YDB_LOG_WARN_CTX(ctx, "Got TEvSchemeShard::TEvInitTenantSchemeShardResult: no route has found by tabletId",
            {"tablet", tabletId},
            {"message", ev->Get()->Record.ShortDebugString()},
            {"schemeshard", TabletID()},
        );
        return;
    }
    Y_ABORT_UNLESS(opId.GetTxId());

    if (opId.GetSubTxId() == InvalidSubTxId) {
        YDB_LOG_WARN_CTX(ctx, "Got TEvSubDomain::TEvConfigureStatus but partId is unknown",
            {"txId", opId.GetTxId()},
            {"tablet", tabletId},
            {"schemeshard", TabletID()},
        );
        return;
    }

    Execute(CreateTxOperationReply(opId, ev), ctx);
}

void TSchemeShard::Handle(TEvSchemeShard::TEvPublishTenantAsReadOnlyResult::TPtr& ev, const TActorContext& ctx) {
    const auto& record = ev->Get()->Record;
    auto tabletId = TTabletId(record.GetTenantSchemeShard());

    TOperationId opId = RouteIncoming(tabletId, ctx);
    if (!opId) {
        YDB_LOG_WARN_CTX(ctx, "Got TEvSchemeShard::TEvPublishTenantAsReadOnlyResult: no route has found by tabletId",
            {"tablet", tabletId},
            {"message", ev->Get()->Record.ShortDebugString()},
            {"schemeshard", TabletID()},
        );
        return;
    }
    Y_ABORT_UNLESS(opId.GetTxId());

    if (opId.GetSubTxId() == InvalidSubTxId) {
        YDB_LOG_WARN_CTX(ctx, "Got TEvSchemeShard::TEvPublishTenantAsReadOnlyResult but partId is unknown",
            {"txId", opId.GetTxId()},
            {"tablet", tabletId},
            {"schemeshard", TabletID()},
        );
        return;
    }

    Execute(CreateTxOperationReply(opId, ev), ctx);
}

void TSchemeShard::Handle(TEvSchemeShard::TEvPublishTenantResult::TPtr& ev, const TActorContext& ctx) {
    const auto& record = ev->Get()->Record;
    auto tabletId = TTabletId(record.GetTenantSchemeShard());

    TOperationId opId = RouteIncoming(tabletId, ctx);
    if (!opId) {
        YDB_LOG_WARN_CTX(ctx, "Got TEvSchemeShard::TEvPublishTenantResult: no route has found by tabletId",
            {"tablet", tabletId},
            {"message", ev->Get()->Record.ShortDebugString()},
            {"schemeshard", TabletID()},
        );
        return;
    }
    Y_ABORT_UNLESS(opId.GetTxId());

    if (opId.GetSubTxId() == InvalidSubTxId) {
        YDB_LOG_WARN_CTX(ctx, "Got TEvSchemeShard::TEvPublishTenantResult but partId is unknown",
            {"txId", opId.GetTxId()},
            {"tablet", tabletId},
            {"schemeshard", TabletID()},
        );
        return;
    }

    Execute(CreateTxOperationReply(opId, ev), ctx);
}


void TSchemeShard::Handle(NKesus::TEvKesus::TEvSetConfigResult::TPtr& ev, const TActorContext& ctx) {
    const auto& record = ev->Get()->Record;
    auto tabletId = TTabletId(record.GetTabletId());


    TOperationId opId = RouteIncoming(tabletId, ctx);
    if (!opId) {
        YDB_LOG_WARN_CTX(ctx, "Got NKesus::TEvKesus::TEvSetConfigResult: no route has found by tabletId",
            {"tablet", tabletId},
            {"message", ev->Get()->Record.ShortDebugString()},
            {"schemeshard", TabletID()},
        );
        return;
    }
    Y_ABORT_UNLESS(opId.GetTxId());

    if (opId.GetSubTxId() == InvalidSubTxId) {
        YDB_LOG_WARN_CTX(ctx, "Got NKesus::TEvKesus::TEvSetConfigResult but partId is unknown",
            {"txId", opId.GetTxId()},
            {"tablet", tabletId},
            {"schemeshard", TabletID()},
        );
        return;
    }

    Execute(CreateTxOperationReply(opId, ev), ctx);
}

TOperationId TSchemeShard::RouteIncoming(TTabletId tabletId, const TActorContext& ctx) {
    auto transactionIds = PipeTracker.FindTx(ui64(tabletId));

    Y_ABORT_UNLESS(transactionIds.size() <= 1);

    if (transactionIds.empty()) {
        return InvalidOperationId;
    }

    auto txId = TTxId(*transactionIds.begin());
    Y_ABORT_UNLESS(txId);

    if (!Operations.contains(txId)) {
        return InvalidOperationId;
    }

    TOperation::TPtr operation = Operations.at(txId);
    auto subTxId = operation->FindRelatedPartByTabletId(tabletId, ctx);
    return TOperationId(txId, subTxId);
}

void TSchemeShard::RestartPipeTx(TTabletId tabletId, const TActorContext& ctx) {
    for (auto item : PipeTracker.FindTx(ui64(tabletId))) {
        auto txId = TTxId(item);
        YDB_LOG_INFO_CTX(ctx, "Transaction reset current state because pipe to tablet disconnected",
            {"txId", txId},
            {"tablet", tabletId},
            {"schemeshard", TabletID()},
        );

        if (!Operations.contains(txId)) {
            continue;
        }

        TOperation::TPtr operation = Operations.at(txId);

        if (!operation->PipeBindedMessages.contains(tabletId)) {
            for (ui64 pipeTrackerCookie : PipeTracker.FindCookies(ui64(txId), ui64(tabletId))) {
                YDB_LOG_DEBUG_CTX(ctx, "Pipe attached message is not found, ignore event",
                    {"opId", TOperationId(txId, pipeTrackerCookie)},
                    {"tablet", tabletId},
                    {"schemeshard", TabletID()},
                );
            }
            continue;
        }

        for (auto& item: operation->PipeBindedMessages.at(tabletId)) {
            TPipeMessageId msgCookie = item.first;
            TOperation::TPreSerializedMessage& msg = item.second;

            YDB_LOG_INFO_CTX(ctx, "Pipe attached message is found and resent into the new pipe",
                {"opId", msg.OpId},
                {"tablet", tabletId},
                {"msgType", msg.Type},
                {"msgCookie", msgCookie},
                {"schemeshard", TabletID()},
            );

            // msg.Materialize() is idempotent
            PipeClientCache->Send(ctx, ui64(tabletId),  msg.Type, msg.Materialize(), msgCookie.second);
        }
    }
}

void TSchemeShard::Handle(NMon::TEvRemoteHttpInfo::TPtr& ev, const TActorContext& ctx) {
    RenderHtmlPage(ev, ctx);
}

void TSchemeShard::Handle(TEvSchemeShard::TEvCancelTx::TPtr& ev, const TActorContext& ctx) {
    // Read-only mode rejects new schema operations, but existing backups and
    // restores must still be cancellable so exports and imports can finish.
    Execute(CreateTxOperationPropose(ev), ctx);
}

void TSchemeShard::Handle(TEvSchemeShard::TEvPublishTenantAsReadOnly::TPtr &ev, const TActorContext &ctx) {
    Execute(CreateTxPublishTenantAsReadOnly(ev), ctx);
}

void TSchemeShard::Handle(TEvSchemeShard::TEvPublishTenant::TPtr &ev, const TActorContext &ctx) {
    Execute(CreateTxPublishTenant(ev), ctx);
}

void TSchemeShard::Handle(TEvSchemeShard::TEvMigrateSchemeShard::TPtr &ev, const TActorContext &ctx) {
    if (InitState != TTenantInitState::Inprogress) {
        YDB_LOG_ERROR_CTX(ctx, "Ignoring message TEvSchemeShard::TEvMigrateSchemeShard: schemeshard not in TTenantInitState::Inprogress state",
            {"tenantInitState", (ui64) InitState},
            {"schemeshard", TabletID()},
        );
        return;
    }
    Execute(CreateTxMigrate(ev), ctx);
}

void TSchemeShard::Handle(TEvSchemeShard::TEvMigrateSchemeShardResult::TPtr &ev, const TActorContext &ctx) {
    const auto& record = ev->Get()->Record;
    auto tabletId = TTabletId(record.GetTenantSchemeShard());

    auto opId = RouteIncoming(tabletId, ctx);
    if (!opId) {
        YDB_LOG_WARN_CTX(ctx, "Unable to resolve operation by tabletID, ignore TEvSubDomain::TEvMigrateSchemeShardResult",
            {"tablet", tabletId},
            {"schemeshard", TabletID()},
        );
        return;
    }

    Y_ABORT_UNLESS(opId.GetSubTxId() == FirstSubTxId);

    Execute(CreateTxOperationReply(opId, ev), ctx);
}

void TSchemeShard::Handle(TEvDataShard::TEvMigrateSchemeShardResponse::TPtr &ev, const TActorContext &ctx) {
    const auto& record = ev->Get()->Record;
    auto tabletId = TTabletId(record.GetTabletId());

    auto opId = RouteIncoming(tabletId, ctx);
    if (!opId) {
        YDB_LOG_WARN_CTX(ctx, "Unable to resolve operation by tabletID, ignore TEvDataShard::TEvMigrateSchemeShardResponse",
            {"tablet", tabletId},
            {"schemeshard", TabletID()},
        );
        return;
    }

    Y_ABORT_UNLESS(opId.GetSubTxId() == FirstSubTxId);

    Execute(CreateTxOperationReply(opId, ev), ctx);
}

void TSchemeShard::ScheduleConditionalEraseRun(const TActorContext& ctx) {
    ctx.Schedule(TDuration::Minutes(1), NActors::NewEvent<TEvPrivate::TEvRunConditionalErase>());
}

void TSchemeShard::Handle(TEvPrivate::TEvRunConditionalErase::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_INFO_CTX(ctx, "Handle: TEvRunConditionalErase",
        {"schemeshard", TabletID()},
    );

    Execute(CreateTxRunConditionalErase(ev), ctx);
}

bool TSchemeShard::ProcessPendingConditionalEraseResponseBatch(const TInstant& now, const TActorContext& ctx) {
    const bool completeBySize = (PendingCondEraseResponses.size() >= CondEraseResponseBatchSize);
    const auto batchAge = (now - PendingCondEraseResponsesStartTime);
    const bool completeByTime = (batchAge >= CondEraseResponseBatchMaxTime);

    if (PendingCondEraseResponses.size() > 0 && (completeBySize || completeByTime)) {
        YDB_LOG_DEBUG_CTX(ctx, "Conditional erase, flush pending response batch",
            {"flushReason", (completeBySize ? "size" : "time")},
            {"batchSize", PendingCondEraseResponses.size()},
            {"batchSizeLimit", CondEraseResponseBatchSize},
            {"batchAge", batchAge},
            {"batchAgeLimit", CondEraseResponseBatchMaxTime},
            {"schemeshard", TabletID()},
        );

        Execute(CreateTxScheduleConditionalErase(std::move(PendingCondEraseResponses), PendingCondEraseResponsesStartTime), ctx);
        PendingCondEraseResponses.clear();

        return true;
    }

    return false;
}

void TSchemeShard::Handle(TEvPrivate::TEvFlushConditionalEraseBatch::TPtr& ev, const TActorContext& ctx) {
    if (PendingCondEraseResponsesStartTime > ev->Get()->BatchStartTime) {
        // Current batch is a new one, old batch was already processed.
        return;
    }

    YDB_LOG_DEBUG_CTX(ctx, "Handle: TEvFlushConditionalEraseBatch",
        {"schemeshard", TabletID()},
    );

    // This ensures incomplete batches don't get stuck indefinitely
    // The batch's Complete() will also trigger TTxRunConditionalErase for affected tables
    ProcessPendingConditionalEraseResponseBatch(ctx.Now(), ctx);
}

void TSchemeShard::Handle(TEvDataShard::TEvConditionalEraseRowsResponse::TPtr& ev, const TActorContext& ctx) {
    const auto& record = ev->Get()->Record;
    const TTabletId tabletId(record.GetTabletID());
    const TShardIdx shardIdx = GetShardIdx(tabletId);

    if (!ShardInfos.contains(shardIdx)) {
        YDB_LOG_WARN_CTX(ctx, "Unable to resolve shard info",
            {"tablet", tabletId},
            {"schemeshard", TabletID()},
        );
        return;
    }

    // ACCEPTED and PARTIAL are handled here, outside a local transaction, since
    // neither causes state changes and TTL response processing is a performance bottleneck.
    if (record.GetStatus() == NKikimrTxDataShard::TEvConditionalEraseRowsResponse::ACCEPTED) {
        YDB_LOG_DEBUG_CTX(ctx, "Conditional erase accepted",
            {"tablet", tabletId},
            {"schemeshard", TabletID()},
        );
        return;
    }
    if (record.GetStatus() == NKikimrTxDataShard::TEvConditionalEraseRowsResponse::PARTIAL) {
        YDB_LOG_DEBUG_CTX(ctx, "Conditional erase already running",
            {"tablet", tabletId},
            {"schemeshard", TabletID()},
        );
        return;
    }

    // Check if batching is enabled and batch size is configured
    const bool batchingEnabled = AppData(ctx)->FeatureFlags.GetEnableConditionalEraseResponseBatching()
        && CondEraseResponseBatchSize > 0;

    const auto now = ctx.Now();

    // Accumulate response for batch processing
    if (PendingCondEraseResponses.empty()) {
        PendingCondEraseResponsesStartTime = now;
    }
    PendingCondEraseResponses.push_back(ev);

    if (batchingEnabled) {
        if (!ProcessPendingConditionalEraseResponseBatch(now, ctx)) {
            YDB_LOG_DEBUG_CTX(ctx, "Conditional erase finished on tablet, response batched",
                {"tablet", tabletId},
                {"status", record.GetStatus()},
                {"batchSize", PendingCondEraseResponses.size()},
                {"batchSizeLimit", CondEraseResponseBatchSize},
                {"batchAge", (now - PendingCondEraseResponsesStartTime)},
                {"batchAgeLimit", CondEraseResponseBatchMaxTime},
                {"schemeshard", TabletID()},
            );

            // for the new batch schedule end of time event
            if (PendingCondEraseResponsesStartTime == now) {
                ctx.Schedule(CondEraseResponseBatchMaxTime, NActors::NewEvent<TEvPrivate::TEvFlushConditionalEraseBatch>(PendingCondEraseResponsesStartTime));
            }
        }
    } else {
        // Process response immediately
        Execute(CreateTxScheduleConditionalErase(std::move(PendingCondEraseResponses), PendingCondEraseResponsesStartTime), ctx);
        PendingCondEraseResponses.clear();
    }
}

void TSchemeShard::ScheduleServerlessStorageBilling(const TActorContext &ctx) {
    ctx.Send(SelfId(), NActors::NewEvent<TEvPrivate::TEvServerlessStorageBilling>());
}

void TSchemeShard::Handle(TEvPrivate::TEvServerlessStorageBilling::TPtr &, const TActorContext &ctx) {
    Execute(CreateTxServerlessStorageBilling(), ctx);
}

void TSchemeShard::Handle(TEvTxAllocatorClient::TEvAllocateResult::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_INFO_CTX(ctx, "Handle: TEvAllocateResult",
        {"cookie", ev->Cookie},
        {"schemeshard", TabletID()},
    );

    const ui64 id = ev->Cookie;
    if (0 == id) {
        for (auto txId: ev->Get()->TxIds) {
            CachedTxIds.push_back(TTxId(txId));
        }

        if (AppData()->FeatureFlags.GetEnableRealSystemViewPaths() && !SysViewsRosterUpdateStarted) {
            SysViewsRosterUpdateStarted = true;
            CollectSysViewUpdates(ctx);
        }

        if (AppData()->FeatureFlags.GetEnableLocalIndexAsSchemeObject() && !LocalIndexMigrationStarted) {
            LocalIndexMigrationStarted = true;
            CollectLocalIndexMigrations(ctx);
        }

        return;
    } else if (Exports.contains(id)) {
        return Execute(CreateTxProgressExport(ev), ctx);
    } else if (Imports.contains(id)) {
        return Execute(CreateTxProgressImport(ev), ctx);
    } else if (IncrementalRestoreStates.contains(id)) {
        return Execute(CreateTxProgressIncrementalRestoreAllocateResult(ev), ctx);
    } else if (IndexBuilds.contains(TIndexBuildId(id))) {
        return Execute(CreateTxReply(ev), ctx);
    } else if (SetColumnConstraintOperations.contains(TIndexBuildId(id))) {
        return Execute(CreateTxReplyAllocateSetColumnConstraint(ev), ctx);
    }

    YDB_LOG_WARN_CTX(ctx, "Unable to determine destination for message TEvAllocateResult",
        {"cookie", id},
        {"schemeshard", TabletID()},
    );
}

void TSchemeShard::Handle(TEvSchemeShard::TEvModifySchemeTransactionResult::TPtr& ev, const TActorContext& ctx) {
    {
        YDB_LOG_CREATE_CONTEXT(
            {"txId", ev->Get()->Record.GetTxId()},
            {"status", ev->Get()->Record.GetStatus()},
            {"schemeshard", TabletID()},
        );
        YDB_LOG_INFO_CTX(ctx, "Handle TEvModifySchemeTransactionResult");
        YDB_LOG_DEBUG_CTX(ctx, "Handle TEvModifySchemeTransactionResult",
            {"message", ev->Get()->Record.ShortDebugString()},
        );
    }

    const auto txId = TTxId(ev->Get()->Record.GetTxId());

    if (TxIdToExport.contains(txId)) {
        return Execute(CreateTxProgressExport(ev), ctx);
    } else if (TxIdToImport.contains(txId)) {
        return Execute(CreateTxProgressImport(ev), ctx);
    } else if (TxIdToIncrementalRestore.contains(txId)) {
        return Execute(CreateTxProgressIncrementalRestore(ev, ctx), ctx);
    } else if (TxIdToIndexBuilds.contains(txId)) {
        return Execute(CreateTxReply(ev), ctx);
    } else if (TxIdToSetColumnConstraintOperations.contains(txId)) {
        return Execute(CreateTxReplyModifySetColumnConstraint(ev), ctx);
    } else if (BackgroundCleaningTxToDirPathId.contains(txId)) {
        return HandleBackgroundCleaningTransactionResult(ev);
    }

    YDB_LOG_WARN_CTX(ctx, "Unable to determine destination for message TEvModifySchemeTransactionResult",
        {"txId", txId},
        {"schemeshard", TabletID()},
    );
}

void TSchemeShard::Handle(TEvIndexBuilder::TEvCreateResponse::TPtr& ev, const TActorContext& ctx) {
    {
        YDB_LOG_CREATE_CONTEXT(
            {"txId", ev->Get()->Record.GetTxId()},
            {"status", ev->Get()->Record.GetStatus()},
            {"schemeshard", TabletID()},
        );
        YDB_LOG_INFO_CTX(ctx, "Handle TEvIndexBuilder::TEvCreateResponse");
        YDB_LOG_DEBUG_CTX(ctx, "Handle TEvIndexBuilder::TEvCreateResponse",
            {"message", ev->Get()->Record.ShortDebugString()},
        );
    }

    const auto txId = TTxId(ev->Get()->Record.GetTxId());

    if (TxIdToImport.contains(txId)) {
        return Execute(CreateTxProgressImport(ev), ctx);
    }

    YDB_LOG_WARN_CTX(ctx, "Unable to determine destination for message TEvIndexBuilder::TEvCreateResponse",
        {"txId", txId},
        {"schemeshard", TabletID()},
    );
}

void TSchemeShard::Handle(TEvSchemeShard::TEvNotifyTxCompletionRegistered::TPtr&, const TActorContext&) {
    // just ignore
}

void TSchemeShard::Handle(TEvSchemeShard::TEvNotifyTxCompletionResult::TPtr& ev, const TActorContext& ctx) {
    {
        YDB_LOG_CREATE_CONTEXT(
            {"txId", ev->Get()->Record.GetTxId()},
            {"schemeshard", TabletID()},
        );
        YDB_LOG_INFO_CTX(ctx, "Handle TEvNotifyTxCompletionResult");
        YDB_LOG_DEBUG_CTX(ctx, "Handle TEvNotifyTxCompletionResult",
            {"message", ev->Get()->Record.ShortDebugString()},
        );
    }

    const auto txId = TTxId(ev->Get()->Record.GetTxId());
    bool executed = false;

    if (TxIdToExport.contains(txId) || TxIdToDependentExport.contains(txId)) {
        Execute(CreateTxProgressExport(txId), ctx);
        executed = true;
    }
    if (TxIdToImport.contains(txId)) {
        Execute(CreateTxProgressImport(txId), ctx);
        executed = true;
    }
    if (TxIdToIncrementalRestore.contains(txId)) {
        Execute(CreateTxProgressIncrementalRestore(txId, ctx), ctx);
        executed = true;
    }
    if (TxIdToIndexBuilds.contains(txId) || TxIdToDependentIndexBuild.contains(txId)) {
        Execute(CreateTxReply(txId), ctx);
        executed = true;
    }
    if (FullBackups.contains(ui64(txId))) {
        // Control op completed; finalize the tracked record.
        Execute(CreateTxFullBackupProgress(ui64(txId)), ctx);
    }
    if (TxIdToSetColumnConstraintOperations.contains(txId) || TxIdToDependentSetColumnConstraint.contains(txId)) {
        Execute(CreateTxReplyCompletedSetColumnConstraint(txId), ctx);
        executed = true;
    }
    if (BackgroundCleaningTxToDirPathId.contains(txId)) {
        HandleBackgroundCleaningCompletionResult(txId);
        executed = true;
    }

    if (executed) {
        return;
    }

    YDB_LOG_WARN_CTX(ctx, "Unable to determine destination for message TEvNotifyTxCompletionResult",
        {"txId", txId},
        {"schemeshard", TabletID()},
    );
}

void TSchemeShard::Handle(TEvSchemeShard::TEvCancelTxResult::TPtr& ev, const TActorContext& ctx) {
    {
        YDB_LOG_CREATE_CONTEXT(
            {"cookie", ev->Cookie},
            {"schemeshard", TabletID()},
        );
        YDB_LOG_INFO_CTX(ctx, "Handle TEvCancelTxResult");
        YDB_LOG_DEBUG_CTX(ctx, "Handle TEvCancelTxResult",
            {"message", ev->Get()->Record.ShortDebugString()},
        );
    }

    const ui64 id = ev->Cookie;
    if (Exports.contains(id)) {
        return Execute(CreateTxCancelExportAck(ev), ctx);
    } else if (Imports.contains(id)) {
        return Execute(CreateTxCancelImportAck(ev), ctx);
    }

    YDB_LOG_WARN_CTX(ctx, "Unable to determine destination for message TEvCancelTxResult",
        {"cookie", id},
        {"schemeshard", TabletID()},
    );
}

void TSchemeShard::Handle(TEvIndexBuilder::TEvCancelResponse::TPtr& ev, const TActorContext& ctx) {
    {
        YDB_LOG_CREATE_CONTEXT(
            {"cookie", ev->Cookie},
            {"schemeshard", TabletID()},
        );
        YDB_LOG_INFO_CTX(ctx, "Handle TEvCancelResponse");
        YDB_LOG_DEBUG_CTX(ctx, "Handle TEvCancelResponse",
            {"message", ev->Get()->Record.ShortDebugString()},
        );
    }

    const ui64 id = ev->Cookie;
    if (Imports.contains(id)) {
        return Execute(CreateTxCancelImportAck(ev), ctx);
    }

    YDB_LOG_WARN_CTX(ctx, "Unable to determine destination for message TEvIndexBuilder::TEvCancelResponse",
        {"cookie", id},
        {"schemeshard", TabletID()},
    );
}

void TSchemeShard::FillSeqNo(NKikimrTxDataShard::TFlatSchemeTransaction& tx, TMessageSeqNo seqNo) {
    tx.MutableSeqNo()->SetGeneration(seqNo.Generation);
    tx.MutableSeqNo()->SetRound(seqNo.Round);
}

void TSchemeShard::FillSeqNo(NKikimrTxColumnShard::TSchemaTxBody& tx, TMessageSeqNo seqNo) {
    tx.MutableSeqNo()->SetGeneration(seqNo.Generation);
    tx.MutableSeqNo()->SetRound(seqNo.Round);
}

// The owning index is the source of truth for posting-table settings and the
// embedding column. Use the assigned table column id, including during creation.
void FillHnswPostingTableDescription(
    const TSchemeShard& ss, TPathId tableId, bool pendingIndex,
    NKikimrSchemeOp::TTableDescription* tableDescr
) {
    const auto& path = ss.PathsById.at(tableId);
    if (path->Name != NTableIndex::NKMeans::PostingTable) {
        return;
    }
    const auto indexIt = ss.Indexes.find(path->ParentPathId);
    if (indexIt == ss.Indexes.end()) {
        return;
    }
    // This metadata is derived from the owning index. In particular, a copied
    // posting table must not retain a graph identity from the source table.
    tableDescr->ClearLocalHnswIndex();
    tableDescr->ClearHnswInitialBuildId();
    tableDescr->ClearHnswInitialBuildDeadlineUs();
    const auto index = pendingIndex && indexIt->second->AlterData
        ? indexIt->second->AlterData : indexIt->second;
    if (index->Type != NKikimrSchemeOp::EIndexTypeGlobalHnsw || index->IndexKeys.empty()) {
        return;
    }
    const auto* hnsw = std::get_if<NKikimrSchemeOp::THnswIndexDescription>(
        &index->SpecializedIndexDescription);
    if (!hnsw) {
        return;
    }
    const auto& table = ss.Tables.at(tableId);
    for (const auto& [columnId, column] : table->Columns) {
        if (column.Name != index->IndexKeys.back() || column.IsDropped()) {
            continue;
        }
        auto* description = tableDescr->MutableLocalHnswIndex();
        path->ParentPathId.ToProto(description->MutableIndexId());
        description->SetSchemaVersion(index->AlterVersion);
        *description->MutableHnswIndexDescription() = *hnsw;
        description->MutableHnswIndexDescription()->SetEmbeddingColumnId(columnId);
        break;
    }

    if (!tableDescr->HasLocalHnswIndex() || !AppData()->FeatureFlags.GetEnableHnswIndex()
            || hnsw->GetSettings().settings().vector_type() != Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT) {
        return;
    }
    const auto& indexPath = ss.PathsById.at(path->ParentPathId);
    for (const auto& [buildId, build] : ss.IndexBuilds) {
        if (build->IndexType != NKikimrSchemeOp::EIndexTypeGlobalHnsw
                || build->State != TIndexBuildInfo::EState::Applying
                || !build->HnswWaitStartedAt || build->TablePathId != indexPath->ParentPathId) {
            continue;
        }
        const bool replaced = build->SubState == TIndexBuildInfo::ESubState::RebuildReplacing
            && build->ApplyTxDone && build->IndexName == indexPath->Name;
        if (build->GetBuildIndexName() != indexPath->Name && !replaced) {
            continue;
        }
        const auto timeout = TDuration::Seconds(AppData()->SchemeShardConfig.GetHnswIndexBuildWaitTimeoutSeconds());
        const auto deadline = build->HnswWaitStartedAt + timeout;
        if (timeout && AppData()->TimeProvider->Now() < deadline) {
            tableDescr->SetHnswInitialBuildId(ui64(buildId));
            tableDescr->SetHnswInitialBuildDeadlineUs(deadline.MicroSeconds());
        }
        break;
    }
}

TString TSchemeShard::FillAlterTableTxBody(TPathId pathId, TShardIdx shardIdx, TMessageSeqNo seqNo) const {
    Y_VERIFY_S(Tables.contains(pathId), "Unknown table " << pathId);
    Y_VERIFY_S(PathsById.contains(pathId), "Unknown path " << pathId);

    TPathElement::TPtr path = PathsById.at(pathId);
    TTableInfo::TPtr tableInfo = Tables.at(pathId);
    TTableInfo::TAlterDataPtr alterData = tableInfo->AlterData;

    Y_VERIFY_S(alterData, "No alter data for table " << pathId);

    NKikimrTxDataShard::TFlatSchemeTransaction tx;
    FillSeqNo(tx, seqNo);
    auto* proto = tx.MutableAlterTable();
    FillTableSchemaVersion(alterData->AlterVersion, proto);
    proto->SetName(path->Name);

    proto->SetId_Deprecated(pathId.LocalPathId);
    pathId.ToProto(proto->MutablePathId());

    for (const auto& col : alterData->Columns) {
        const TTableInfo::TColumn& colInfo = col.second;
        // A VIRTUAL generated column never reached the datashards, so neither its addition nor
        // its drop may be sent there (the datashard verifies that a dropped column exists locally)
        if (IsVirtualGeneratedColumn(colInfo)) {
            continue;
        }
        if (colInfo.IsDropped()) {
            auto descr = proto->AddDropColumns();
            descr->SetName(colInfo.Name);
            descr->SetId(colInfo.Id);
            auto columnType = NScheme::ProtoColumnTypeFromTypeInfoMod(colInfo.PType, colInfo.PTypeMod);
            descr->SetTypeId(columnType.TypeId);
            if (columnType.TypeInfo) {
                *descr->MutableTypeInfo() = *columnType.TypeInfo;
            }
        } else {
            auto descr = proto->AddColumns();
            descr->SetName(colInfo.Name);
            descr->SetId(colInfo.Id);
            auto columnType = NScheme::ProtoColumnTypeFromTypeInfoMod(colInfo.PType, colInfo.PTypeMod);
            descr->SetTypeId(columnType.TypeId);
            if (columnType.TypeInfo) {
                *descr->MutableTypeInfo() = *columnType.TypeInfo;
            }
            descr->SetFamily(colInfo.Family);
            descr->SetNotNull(colInfo.NotNull);
            descr->SetSetNotNullInProgress(colInfo.SetNotNullInProgress);
            descr->SetIsBuildInProgress(colInfo.IsBuildInProgress);
            if (colInfo.DefaultKind == ETableColumnDefaultKind::FromSequence) {
                descr->SetDefaultFromSequence(colInfo.DefaultValue);
            }
        }
    }

    for (ui32 keyId : alterData->KeyColumnIds) {
        proto->AddKeyColumnIds(keyId);
    }

    proto->MutablePartitionConfig()->CopyFrom(alterData->PartitionConfigCompatible());
    ProjectTierFamilies(*proto->MutablePartitionConfig());

    if (auto* patch = tableInfo->PerShardPartitionConfig.FindPtr(shardIdx)) {
        ApplyPartitionConfigStoragePatch(
            *proto->MutablePartitionConfig(),
            *patch);
    }

    if (alterData->TableDescriptionFull.Defined()) {
        *proto->MutableActivateCdcStreams() = alterData->TableDescriptionFull->GetActivateCdcStreams();
    }

    if (alterData->TableDescriptionFull.Defined() && alterData->TableDescriptionFull->HasReplicationConfig()) {
        proto->MutableReplicationConfig()->CopyFrom(alterData->TableDescriptionFull->GetReplicationConfig());
    } else if (tableInfo->HasReplicationConfig()) {
        proto->MutableReplicationConfig()->CopyFrom(tableInfo->ReplicationConfig());
    }

    if (alterData->TableDescriptionFull.Defined() && alterData->TableDescriptionFull->HasIncrementalBackupConfig()) {
        proto->MutableIncrementalBackupConfig()->CopyFrom(alterData->TableDescriptionFull->GetIncrementalBackupConfig());
    } else if (tableInfo->HasIncrementalBackupConfig()) {
        proto->MutableIncrementalBackupConfig()->CopyFrom(tableInfo->IncrementalBackupConfig());
    }

    // The alter body is a delta, but DataShard reads its METRICS_LEVEL override
    // out of whatever this message carries, so the effective settings have to be
    // restated on every alter: the pending change if there is one (including an
    // explicit drop, which arrives as NotConfigured), otherwise the current one.
    if (alterData->TableDescriptionFull.Defined() && alterData->TableDescriptionFull->HasDetailedMetricsSettings()) {
        proto->MutableDetailedMetricsSettings()->CopyFrom(alterData->TableDescriptionFull->GetDetailedMetricsSettings());
    } else if (tableInfo->HasDetailedMetricsSettings()) {
        proto->MutableDetailedMetricsSettings()->MutableConfigured()->CopyFrom(tableInfo->GetDetailedMetricsSettings());
    }

    // Refresh derived metadata when index settings have been resolved or changed.
    FillHnswPostingTableDescription(*this, pathId, true, proto);

    TString txBody;
    Y_PROTOBUF_SUPPRESS_NODISCARD tx.SerializeToString(&txBody);
    return txBody;
}

bool TSchemeShard::FillSplitPartitioning(TVector<TString>& rangeEnds, const TConstArrayRef<NScheme::TTypeInfo>& keyColTypes,
                                             const::google::protobuf::RepeatedPtrField<NKikimrSchemeOp::TSplitBoundary> &boundaries,
                                             TString& errStr) {
    for (int i = 0; i < boundaries.size(); ++i) {
        // Convert split boundary to serialized range end
        auto& boundary = boundaries.Get(i);
        TVector<TCell> rangeEnd;
        TSerializedCellVec prefix;
        TVector<TString> memoryOwner;
        if (boundary.HasSerializedKeyPrefix()) {
            prefix.Parse(boundary.GetSerializedKeyPrefix());
            rangeEnd = TVector<TCell>(prefix.GetCells().begin(), prefix.GetCells().end());
        } else if (!NMiniKQL::CellsFromTuple(nullptr, boundary.GetKeyPrefix(), keyColTypes, {}, false, rangeEnd, errStr, memoryOwner)) {
            errStr = Sprintf("Error at split boundary %d: %s", i, errStr.data());
            return false;
        }
        rangeEnd.resize(keyColTypes.size());     // Extend with NULLs
        rangeEnds.push_back(TSerializedCellVec::Serialize(rangeEnd));
    }
    return true;
}

std::optional<TTempDirInfo> TSchemeShard::ResolveTempDirInfo(const TPathId& pathId) {
    auto path = TPath::Init(pathId, this);
    if (!path) {
        return std::nullopt;
    }
    TTempDirInfo info;
    info.Name = path.LeafName();
    info.WorkingDir = path.Parent().PathString();

    auto pathInfo = PathsById.at(path.Base()->PathId);
    if (!pathInfo) {
        return std::nullopt;
    }
    if (!pathInfo->TempDirOwnerActorId) {
        return std::nullopt;
    }

    info.TempDirOwnerActorId = pathInfo->TempDirOwnerActorId;
    return info;
}

// Fills CreateTable transaction for datashard with the specified range
void TSchemeShard::FillChildrenDescriptionTemplate(
    TPathId tableId, const TPathElement::TPtr& pinfo, bool newTable,
    NKikimrSchemeOp::TTableDescription* children
) {
    // Fill indexes & cdc streams (if any)
    for (const auto& child : pinfo->GetChildren()) {
        const auto& childName = child.first;
        const auto& childPathId = child.second;

        Y_ABORT_UNLESS(PathsById.contains(childPathId));
        auto childPath = PathsById.at(childPathId);

        if (childPath->Dropped() || childPath->PlannedToDrop()) {
            continue;
        }

        switch (childPath->PathType) {
            case NKikimrSchemeOp::EPathTypeTableIndex: {
                Y_ABORT_UNLESS(Indexes.contains(childPathId));
                auto info = Indexes.at(childPathId);
                DescribeTableIndex(childPathId, childName, newTable ? info->AlterData : info, false, false,
                    *children->MutableTableIndexes()->Add()
                );
                break;
            }

            case NKikimrSchemeOp::EPathTypeCdcStream: {
                if (!newTable && !childPath->IsCreateFinished()) {
                    continue;
                }
                Y_VERIFY_S(CdcStreams.contains(childPathId), "Cdc stream not found"
                    << ": pathId# " << childPathId
                    << ", name# " << childName);
                auto info = CdcStreams.at(childPathId);
                DescribeCdcStream(childPathId, childName, info, *children->MutableCdcStreams()->Add());
                break;
            }

            case NKikimrSchemeOp::EPathTypeSequence: {
                Y_VERIFY_S(Sequences.contains(childPathId), "Sequence not found"
                    << ": path#d# " << childPathId
                    << ", name# " << childName);
                auto info = Sequences.at(childPathId);
                DescribeSequence(childPathId, childName, info, *children->MutableSequences()->Add());
                break;
            }

            case NKikimrSchemeOp::EPathTypeTable: {
                // TODO: move BackupImplTable under special scheme element
                break;
            }

            default:
                Y_FAIL_S("Unexpected table's child"
                    << ": tableId# " << tableId
                    << ", childId# " << childPathId
                    << ", childName# " << childName
                    << ", childType# " << static_cast<ui32>(childPath->PathType));
        }
    }
}

void TSchemeShard::FillTableDescriptionForShardIdx(
    TPathId tableId, TShardIdx shardIdx, NKikimrSchemeOp::TTableDescription* tableDescr,
    TString rangeBegin, TString rangeEnd,
    bool rangeBeginInclusive, bool rangeEndInclusive, bool newTable
) {
    Y_VERIFY_S(Tables.contains(tableId), "Unknown table id " << tableId);
    const TTableInfo::TPtr tinfo = Tables.at(tableId);
    TPathElement::TPtr pinfo = *PathsById.FindPtr(tableId);

    // Destination-specific enrichments, computed against the live context and
    // shipped to the shared fill pipeline as plain data.
    NKikimrSchemeOp::TTableDescription descriptionPatch;
    FillHnswPostingTableDescription(*this, tableId, newTable, &descriptionPatch);

    NKikimrSchemeOp::TTableDescription childrenTemplate;
    if (!AppData()->DisableRichTableDescriptionForTest) {
        FillChildrenDescriptionTemplate(tableId, pinfo, newTable, &childrenTemplate);
    }

    // The path is needed only to prime a cold description cache.
    TString path;
    if (!tinfo->TableDescription.HasPath()) {
        path = PathToString(pinfo);
    }

    NSchemeShard::FillTableDescriptionForShardIdx(
        {
            .TableInfo = *tinfo,
            .ShardIdx = shardIdx,
            .RangeBegin = std::move(rangeBegin),
            .RangeEnd = std::move(rangeEnd),
            .RangeBeginInclusive = rangeBeginInclusive,
            .RangeEndInclusive = rangeEndInclusive,
            .DescriptionPatch = &descriptionPatch,
            .ChildrenTemplate = &childrenTemplate,
            .Path = std::move(path),
            .Name = pinfo->Name,
            .PathId = tableId,
        },
        tableDescr
    );
}

// Fills CreateTable transaction that is sent to datashards
void TSchemeShard::FillTableDescription(TPathId tableId, ui32 partitionIdx, ui64 schemaVersion,
    NKikimrSchemeOp::TTableDescription* tableDescr)
{
    Y_VERIFY_S(Tables.contains(tableId), "Unknown table id " << tableId);
    const TTableInfo::TPtr tinfo = Tables.at(tableId);

    TString rangeBegin = (partitionIdx != 0)
        ? tinfo->GetPartitions()[partitionIdx-1]->EndOfRange
        : TString();
    TString rangeEnd = tinfo->GetPartitions()[partitionIdx]->EndOfRange;

    // For uniform partitioning we include range start and exclude range end
    FillTableDescriptionForShardIdx(
        tableId,
        tinfo->GetPartitions()[partitionIdx]->ShardIdx,
        tableDescr,
        std::move(rangeBegin),
        std::move(rangeEnd),
        true /* rangeBeginInclusive */, false /* rangeEndInclusive */, true /* newTable */);
    FillTableSchemaVersion(schemaVersion, tableDescr);
}

bool TSchemeShard::FillUniformPartitioning(TVector<TString>& rangeEnds, ui32 keySize, NScheme::TTypeInfo firstKeyColType, ui32 partitionCount, const NScheme::TTypeRegistry* typeRegistry, TString& errStr) {
    Y_UNUSED(typeRegistry);
    if (partitionCount > 1) {
        // RangeEnd key will have first cell with non-NULL value and rest of the cells with NULLs
        TVector<TCell> rangeEnd(keySize);
        ui64 maxVal = 0;
        ui32 valSz = 0;

        // Check that first key column has integer type
        auto typeId = firstKeyColType.GetTypeId();
        switch(typeId) {
        case NScheme::NTypeIds::Uint32:
            maxVal = Max<ui32>();
            valSz = 4;
            break;
        case NScheme::NTypeIds::Uint64:
            maxVal = Max<ui64>();
            valSz = 8;
            break;
        case NScheme::NTypeIds::Uuid: {
            maxVal = Max<ui64>();
            valSz = 16;
            char buffer[16] = {};

            for (ui32 i = 1; i < partitionCount; ++i) {
                ui64 val = maxVal * (double(i) / partitionCount);
                // Make sure most significant byte is at the start of the byte buffer for UUID comparison.
                val = HostToInet(val);
                WriteUnaligned<ui64>(buffer, val);
                rangeEnd[0] = TCell(buffer, valSz);
                rangeEnds.push_back(TSerializedCellVec::Serialize(rangeEnd));
            }

            return true;
        }
        default:
            errStr = TStringBuilder() << "Unsupported first key column type " << NScheme::TypeName(firstKeyColType) << ", only Uint32 and Uint64 are supported";
            return false;
        }

        // Generate range boundaries
        for (ui32 i = 1; i < partitionCount; ++i) {
            ui64 val = maxVal * (double(i)/partitionCount);
            rangeEnd[0] = TCell((const char*)&val, valSz);
            rangeEnds.push_back(TSerializedCellVec::Serialize(rangeEnd));
        }
    }
    return true;
}

void TSchemeShard::SetPartitioning(TPathId pathId, const std::vector<TShardIdx>& partitioning) {
    TVector<std::pair<ui64, ui64>> shardIndices;
    shardIndices.reserve(partitioning.size());
    for (auto& shardIdx : partitioning) {
        shardIndices.emplace_back(ui64(shardIdx.GetOwnerId()), ui64(shardIdx.GetLocalId()));
    }

    auto path = TPath::Init(pathId, this);
    auto ev = NActors::MakeEventUnique<NSysView::TEvSysView::TEvSetPartitioning>(GetDomainKey(pathId), pathId, path.PathString());
    ev->ShardIndices.swap(shardIndices);
    Send(SysPartitionStatsCollector, ev.release());
}

void TSchemeShard::SetPartitioning(TPathId pathId, TOlapStoreInfo::TPtr storeInfo) {
    SetPartitioning(pathId, storeInfo->GetColumnShards());
}

void TSchemeShard::SetPartitioning(TPathId pathId, TColumnTableInfo::TPtr tableInfo) {
    SetPartitioning(pathId, tableInfo->BuildOwnedColumnShardsVerified());
}

void TSchemeShard::SetPartitioning(TPathId pathId, TTableInfo::TPtr tableInfo, TVector<TTableShardInfo>&& newPartitioning) {
    TVector<std::pair<ui64, ui64>> shardIndices;
    shardIndices.reserve(newPartitioning.size());
    for (auto& info : newPartitioning) {
        shardIndices.push_back(
            std::make_pair(ui64(info.ShardIdx.GetOwnerId()), ui64(info.ShardIdx.GetLocalId()))
        );
    }

    auto path = TPath::Init(pathId, this);
    auto ev = NActors::MakeEventUnique<NSysView::TEvSysView::TEvSetPartitioning>(GetDomainKey(pathId), pathId, path.PathString());
    ev->ShardIndices.swap(shardIndices);
    Send(SysPartitionStatsCollector, ev.release());

    tableInfo->SetPartitioning(std::move(newPartitioning));

    // report TTableInfo::VerifyConsistency() time
    TabletCounters->Cumulative()[COUNTER_TABLE_PARTITIONS_CONSISTENCY_CHECK_TIME_NS].Increment(tableInfo->LastVerifyConsistencyTime);
}

void TSchemeShard::MovePartitioning(TPathId pathId, TTableInfo::TPtr tableInfo, TVector<TTableShardInfo>&& newPartitioning) {
    TVector<std::pair<ui64, ui64>> shardIndices;
    shardIndices.reserve(newPartitioning.size());
    for (auto& info : newPartitioning) {
        shardIndices.push_back(
            std::make_pair(ui64(info.ShardIdx.GetOwnerId()), ui64(info.ShardIdx.GetLocalId()))
        );
    }
    auto path = TPath::Init(pathId, this);
    auto ev = NActors::MakeEventUnique<NSysView::TEvSysView::TEvSetPartitioning>(GetDomainKey(pathId), pathId, path.PathString());
    ev->ShardIndices.swap(shardIndices);
    Send(SysPartitionStatsCollector, ev.release());

    if (!tableInfo->IsBackup) {
        const auto& partitionStats = tableInfo->GetStats().PartitionStats;
        const TInstant now = AppData()->TimeProvider->Now();
        for (const auto& p : newPartitioning) {
            auto it = partitionStats.find(p.ShardIdx);
            if (it != partitionStats.end()) {
                EnqueueBackgroundCompaction(p.ShardIdx, it->second);
                UpdateShardMetrics(p.ShardIdx, it->second, now);
            }
        }
        // No OnShardRemoved — same physical shards, just a new path.
    }

    tableInfo->MovePartitioning(std::move(newPartitioning));

    // report TTableInfo::VerifyConsistency() time
    TabletCounters->Cumulative()[COUNTER_TABLE_PARTITIONS_CONSISTENCY_CHECK_TIME_NS].Increment(tableInfo->LastVerifyConsistencyTime);
}

void TSchemeShard::CopyPartitioning(TPathId pathId, TTableInfo::TPtr tableInfo, TVector<TTableShardInfo>&& newPartitioning) {
    TVector<std::pair<ui64, ui64>> shardIndices;
    shardIndices.reserve(newPartitioning.size());
    for (auto& info : newPartitioning) {
        shardIndices.push_back(
            std::make_pair(ui64(info.ShardIdx.GetOwnerId()), ui64(info.ShardIdx.GetLocalId()))
        );
    }
    auto path = TPath::Init(pathId, this);
    auto ev = NActors::MakeEventUnique<NSysView::TEvSysView::TEvSetPartitioning>(GetDomainKey(pathId), pathId, path.PathString());
    ev->ShardIndices.swap(shardIndices);
    Send(SysPartitionStatsCollector, ev.release());

    if (!tableInfo->IsBackup) {
        for (const auto& shardIdx : tableInfo->GetPartitionStore() | std::views::keys) {
            OnShardRemoved(shardIdx); // note that queues might not contain the shard
        }
        // No EnqueueBackgroundCompaction — new shards have no stats yet.
    }

    tableInfo->CopyPartitioning(std::move(newPartitioning));

    // report TTableInfo::VerifyConsistency() time
    TabletCounters->Cumulative()[COUNTER_TABLE_PARTITIONS_CONSISTENCY_CHECK_TIME_NS].Increment(tableInfo->LastVerifyConsistencyTime);
}

void TSchemeShard::ApplySplitMerge(
    TPathId pathId,
    TTableInfo::TPtr tableInfo,
    TVector<TTableShardInfo>&& dstPartitions,
    const TVector<TShardIdx>& removedShards,
    ui64 splitStartIdx,
    bool trackSplitMergeDemand,
    bool loadSplitLineage
) {
    const TInstant now = AppData()->TimeProvider->Now();
    if (!tableInfo->IsBackup) {
        for (const TShardIdx& shardIdx : removedShards) {
            OnShardRemoved(shardIdx);
        }
        // New dst shards have no stats yet; they are enqueued on their first EvPeriodicTableStats.
        const auto& partitionStats = tableInfo->GetStats().PartitionStats;
        for (const auto& dst : dstPartitions) {
            auto it = partitionStats.find(dst.ShardIdx);
            if (it != partitionStats.end()) {
                EnqueueBackgroundCompaction(dst.ShardIdx, it->second);
                UpdateShardMetrics(dst.ShardIdx, it->second, now);
            }
        }
    }

    tableInfo->ApplySplitMerge(std::move(dstPartitions), removedShards, splitStartIdx, now,
        trackSplitMergeDemand, loadSplitLineage);

    // report TTableInfo::VerifyConsistency() time
    TabletCounters->Cumulative()[COUNTER_TABLE_PARTITIONS_CONSISTENCY_CHECK_TIME_NS].Increment(tableInfo->LastVerifyConsistencyTime);

    TVector<std::pair<ui64, ui64>> shardIndices;
    shardIndices.reserve(tableInfo->GetPartitions().size());
    for (const auto* info : tableInfo->GetPartitions()) {
        shardIndices.push_back(
            std::make_pair(ui64(info->ShardIdx.GetOwnerId()), ui64(info->ShardIdx.GetLocalId()))
        );
    }
    auto path = TPath::Init(pathId, this);
    auto ev = NActors::MakeEventUnique<NSysView::TEvSysView::TEvSetPartitioning>(GetDomainKey(pathId), pathId, path.PathString());
    ev->ShardIndices.swap(shardIndices);
    Send(SysPartitionStatsCollector, ev.release());
}

void TSchemeShard::OnShardRemoved(const TShardIdx& shardIdx) {
    RemoveBackgroundCompaction(shardIdx);
    RemoveBorrowedCompaction(shardIdx);
    RemoveShardMetrics(shardIdx);
}

bool TSchemeShard::IsAsyncIndexImplTable(const TPathId& tableId) {
    Y_ABORT_UNLESS(PathsById.contains(tableId));

    auto parent = TPath::Init(tableId, this).Parent();
    Y_ABORT_UNLESS(parent.IsResolved());

    if (!parent.Base()->IsTableIndex()) {
        return false;
    }

    Y_ABORT_UNLESS(Indexes.contains(parent.Base()->PathId));
    auto index = Indexes.at(parent.Base()->PathId);

    return index->Type == TTableIndexInfo::EType::EIndexTypeGlobalAsync;
}

void TSchemeShard::FillAsyncIndexInfo(const TPathId& tableId, NKikimrTxDataShard::TFlatSchemeTransaction& tx) {
    if (IsAsyncIndexImplTable(tableId)) {
        tx.MutableAsyncIndexInfo();
    }
}

bool TSchemeShard::ReadSysValue(NIceDb::TNiceDb &db, ui64 sysTag, TString &value, TString defValue) {
    auto sysParamsRowset = db.Table<Schema::SysParams>().Key(sysTag).Select<Schema::SysParams::Value>();
    if (!sysParamsRowset.IsReady()) {
        return false;
    }

    if (!sysParamsRowset.IsValid()) {
        value = defValue;
        return true;
    }

    value = sysParamsRowset.GetValue<Schema::SysParams::Value>();
    return true;
}

bool TSchemeShard::ReadSysValue(NIceDb::TNiceDb &db, ui64 sysTag, ui64 &value, ui64 defVal) {
    auto sysParamsRowset = db.Table<Schema::SysParams>().Key(sysTag).Select<Schema::SysParams::Value>();
    if (!sysParamsRowset.IsReady()) {
        return false;
    }

    if (!sysParamsRowset.IsValid()) {
        value = defVal;
        return true;
    }

    TString rawValue = sysParamsRowset.GetValue<Schema::SysParams::Value>(); \
    value = FromString<ui64>(rawValue);

    return true;
}

void TSchemeShard::SubscribeConsoleConfigs(const TActorContext &ctx) {
    // Drop this tablet's stale subscriptions first: the dispatcher keys
    // subscriptions by the exact kinds set, so after a rolling upgrade (the
    // kinds set below changed) the old set would keep delivering alongside
    // the new one — two idempotent-but-duplicate applications per change,
    // forever. A remove for a fresh tablet finds no subscriber and no-ops;
    // message order delivers the remove before the subscribe below.
    ctx.Send(
        NConsole::MakeConfigsDispatcherID(ctx.SelfID.NodeId()),
        new NConsole::TEvConfigsDispatcher::TEvRemoveConfigSubscriptionRequest()
    );
    ctx.Send(
        NConsole::MakeConfigsDispatcherID(ctx.SelfID.NodeId()),
        NActors::NewEvent<NConsole::TEvConfigsDispatcher::TEvSetConfigSubscriptionRequest>(std::initializer_list<ui32>{
            (ui32)NKikimrConsole::TConfigItem::FeatureFlagsItem,
            (ui32)NKikimrConsole::TConfigItem::CompactionConfigItem,
            (ui32)NKikimrConsole::TConfigItem::SchemeShardConfigItem,
            (ui32)NKikimrConsole::TConfigItem::TableProfilesConfigItem,
            (ui32)NKikimrConsole::TConfigItem::QueryServiceConfigItem,
            // Without this subscription the configs dispatcher truncates the
            // delivered TAppConfig to the subscribed kinds and
            // LastConfigView's ICB sections (SchemeShardControls/S3Controls/
            // TabletControls) never populate — the CONFIG source label for
            // the ICB-joined knobs would be unreachable. The delivery also
            // acts as the recompute trigger for immediate-controls changes
            // made via `ydb admin`.
            (ui32)NKikimrConsole::TConfigItem::ImmediateControlsConfigItem,
        }),
        IEventHandle::FlagTrackDelivery
    );
    ctx.Schedule(TDuration::Seconds(15), NActors::NewEvent<TEvPrivate::TEvConsoleConfigsTimeout>());
}

void TSchemeShard::Handle(TEvPrivate::TEvConsoleConfigsTimeout::TPtr&, const TActorContext& ctx) {
    YDB_LOG_WARN_CTX(ctx, "Cannot get console configs");
    LoadTableProfiles(nullptr, ctx);
}

void TSchemeShard::Handle(TEvents::TEvUndelivered::TPtr& ev, const TActorContext& ctx) {
    if (CheckOwnerUndelivered(ev)) {
        return;
    }
    YDB_LOG_WARN_CTX(ctx, "Cannot subscribe to console configs");
    LoadTableProfiles(nullptr, ctx);
}

void TSchemeShard::ApplyConsoleConfigs(const NKikimrConfig::TAppConfig& appConfig, const TActorContext& ctx) {
    YDB_LOG_CREATE_CONTEXT(
        {"schemeshard", TabletID()},
    );

    if (appConfig.HasFeatureFlags()) {
        ApplyConsoleConfigs(appConfig.GetFeatureFlags(), ctx);
    }

    if (appConfig.HasCompactionConfig()) {
        const auto& compactionConfig = appConfig.GetCompactionConfig();
        ConfigureCompactionQueues(compactionConfig, ctx);
    }

    if (appConfig.HasBackgroundCleaningConfig()) {
        const auto& backgroundCleaningConfig = appConfig.GetBackgroundCleaningConfig();
        ConfigureBackgroundCleaningQueue(backgroundCleaningConfig, ctx);
    }

    if (appConfig.HasDataErasureConfig()) {
        const auto& shredConfig = appConfig.GetDataErasureConfig();
        ConfigureShredManager(shredConfig);
    }

    if (appConfig.HasSchemeShardConfig()) {
        const auto& schemeShardConfig = appConfig.GetSchemeShardConfig();
        ConfigureStatsBatching(schemeShardConfig, ctx);
        ConfigureStatsOperations(schemeShardConfig, ctx);
        MaxCdcInitialScanShardsInFlight = schemeShardConfig.GetMaxCdcInitialScanShardsInFlight();
        MaxRestoreBuildIndexShardsInFlight = schemeShardConfig.GetMaxRestoreBuildIndexShardsInFlight();
        MaxBuildIndexShardsInFlight = schemeShardConfig.GetMaxBuildIndexShardsInFlight();
        MaxStoredIndexBuilds = schemeShardConfig.GetMaxStoredIndexBuilds();
        BuildIndexMaxBatchRows = schemeShardConfig.GetBuildIndexMaxBatchRows();
        BuildIndexMaxBatchBytes = schemeShardConfig.GetBuildIndexMaxBatchBytes();
        BuildColumnsMaxBatchRows = schemeShardConfig.GetBuildColumnsMaxBatchRows();
        BuildColumnsMaxBatchBytes = schemeShardConfig.GetBuildColumnsMaxBatchBytes();
        ConfigureCondErase(schemeShardConfig, ctx);
    } else {
        // The notification dropped the whole section: rebuild the split/merge
        // entries with an empty config, so a removed override still releases
        // the types back to the default. Other in-flight limits keep the
        // pre-existing stickiness.
        ConfigureStatsOperations(NKikimrConfig::TSchemeShardConfig(), ctx);
    }

    if (appConfig.HasTableProfilesConfig()) {
        LoadTableProfiles(&appConfig.GetTableProfilesConfig(), ctx);
    } else {
        LoadTableProfiles(nullptr, ctx);
    }

    if (appConfig.HasQueryServiceConfig()) {
        const auto& queryServiceConfig = appConfig.GetQueryServiceConfig();
        ConfigureExternalSources(queryServiceConfig, ctx);
    }

    if (appConfig.HasAuthConfig()) {
        ConfigureLoginProvider(appConfig.GetAuthConfig(), ctx);
        ConfigureAccountLockout(appConfig.GetAuthConfig(), ctx);
    }

    if (IsSchemeShardConfigured()) {
        StartStopCompactionQueues();
        if (BackgroundCleaningQueue) {
            BackgroundCleaningQueue->Start();
        }

        StartStopShred();
    }

    // Refresh the config view first: it feeds the per-setting source labeling.
    LastConfigView.Clear();
    if (appConfig.HasSchemeShardConfig()) {
        *LastConfigView.MutableSchemeShardConfig() = appConfig.GetSchemeShardConfig();
    }
    if (appConfig.HasImmediateControlsConfig()) {
        const auto& controlsConfig = appConfig.GetImmediateControlsConfig();
        if (controlsConfig.HasSchemeShardControls()) {
            *LastConfigView.MutableSchemeShardControls() = controlsConfig.GetSchemeShardControls();
        }
        if (controlsConfig.HasBackupControls()) {
            *LastConfigView.MutableS3Controls() = controlsConfig.GetBackupControls().GetS3Controls();
        }
        if (controlsConfig.HasTabletControls()) {
            *LastConfigView.MutableTabletControls() = controlsConfig.GetTabletControls();
        }
    }

    // The config may flip EnableDatabaseLevelSettings: recompute.
    RecomputeSplitMergeSettings();
}

void TSchemeShard::ApplyConsoleConfigs(const NKikimrConfig::TFeatureFlags& featureFlags, const TActorContext& ctx) {
    if (featureFlags.GetAllowServerlessStorageBillingForSchemeShard() != (bool)AllowServerlessStorageBilling) {
        YDB_LOG_NOTICE_CTX(ctx, "ApplyConsoleConfigs: AllowServerlessStorageBillingForSchemeShard has been changed",
            {"oldValue", (bool)AllowServerlessStorageBilling},
            {"newValue", (bool)featureFlags.GetAllowServerlessStorageBillingForSchemeShard()},
        );
        AllowServerlessStorageBilling = (i64)featureFlags.GetAllowServerlessStorageBillingForSchemeShard();
    }

    EnableBackgroundCompaction = featureFlags.GetEnableBackgroundCompaction();
    EnableBackgroundCompactionServerless = featureFlags.GetEnableBackgroundCompactionServerless();
    EnableBorrowedSplitCompaction = featureFlags.GetEnableBorrowedSplitCompaction();
    EnableMoveIndex = featureFlags.GetEnableMoveIndex();
    EnableRebuildIndex = featureFlags.GetEnableRebuildIndex();
    EnableAlterDatabaseCreateHiveFirst = featureFlags.GetEnableAlterDatabaseCreateHiveFirst();
    EnableStatistics = featureFlags.GetEnableStatistics();
    EnableWasmCompileController = featureFlags.GetEnableWasmCompileController();
    EnableServerlessExclusiveDynamicNodes = featureFlags.GetEnableServerlessExclusiveDynamicNodes();
    EnableAddColumsWithDefaults = featureFlags.GetEnableAddColumsWithDefaults();
    EnableTempTables = featureFlags.GetEnableTempTables();
    EnableReplaceIfExistsForExternalEntities = featureFlags.GetEnableReplaceIfExistsForExternalEntities();
    EnableResourcePoolsOnServerless = featureFlags.GetEnableResourcePoolsOnServerless();
    EnableInitialUniqueIndex = featureFlags.GetEnableUniqConstraint();
    EnableAddUniqueIndex = featureFlags.GetEnableAddUniqueIndex();
    EnableConsistentVectorIndexBuild = featureFlags.GetEnableConsistentVectorIndexBuild();
    EnableHnswIndex = featureFlags.GetEnableHnswIndex();
    EnableFulltextIndex = featureFlags.GetEnableFulltextIndex();
    EnableCompactFulltextIndex = featureFlags.GetEnableCompactFulltextIndex();
    EnableJsonIndex = featureFlags.GetEnableJsonIndex();
    EnableExternalDataSourcesOnServerless = featureFlags.GetEnableExternalDataSourcesOnServerless();
    EnableShred = featureFlags.GetEnableDataErasure();
    EnableExternalSourceSchemaInference = featureFlags.GetEnableExternalSourceSchemaInference();
    EnableVectorIndexTtl = featureFlags.GetEnableVectorIndexTtl();
    // A flags delivery may flip EnableDatabaseLevelSettings: make the
    // recompute invariant local to every caller of this overload instead of
    // relying on the TAppConfig overload to recompute later.
    RecomputeSplitMergeSettings();
}

void TSchemeShard::ConfigureStatsBatching(const NKikimrConfig::TSchemeShardConfig& config, const TActorContext& ctx) {
    StatsBatchTimeout = TDuration::MilliSeconds(config.GetStatsBatchTimeoutMs());
    StatsMaxBatchSize = config.GetStatsMaxBatchSize();
    StatsMaxExecuteTime = TDuration::MilliSeconds(config.GetStatsMaxExecuteMs());
    YDB_LOG_NOTICE_CTX(ctx, "StatsBatching config",
        {"statsBatchTimeout", StatsBatchTimeout},
        {"statsMaxBatchSize", StatsMaxBatchSize},
        {"statsMaxExecuteTime", StatsMaxExecuteTime},
    );
}

void ApplySplitMergeInFlightDefaults(
    absl::flat_hash_map<TTxState::ETxType, ui32>& limits,
    ui32 splitMergeDefault)
{
    for (TTxState::ETxType txType : {
             TTxState::ETxType::TxSplitTablePartition,
             TTxState::ETxType::TxMergeTablePartition,
         })
    {
        if (!limits.contains(txType)) {
            limits[txType] = splitMergeDefault;
        }
    }
}

void TSchemeShard::ConfigureStatsOperations(const NKikimrConfig::TSchemeShardConfig& config, const TActorContext& ctx) {
    // The incoming config is the authoritative override set for the split/merge
    // tx types: rebuild their entries on every reload, so an override removed
    // on reload releases the type back to the default instead of sticking
    // forever. Other tx types keep the pre-existing accumulate semantics.
    InFlightLimits.erase(TTxState::ETxType::TxSplitTablePartition);
    InFlightLimits.erase(TTxState::ETxType::TxMergeTablePartition);

    for (const auto& operationConfig: config.GetInFlightCounterConfig()) {
        ui32 limit = operationConfig.GetInFlightLimit();
        auto txState = ConvertToTxType(operationConfig.GetType());
        InFlightLimits[txState] = limit;
    }

    // The split/merge types the config omits fall back to the
    // `SplitMergeInFlightLimit` ICB control - a partial config must not leave
    // them with the unbounded generic proto default (10000).
    ApplySplitMergeInFlightDefaults(InFlightLimits, SplitSettings.SplitMergeInFlightLimit);

    for (auto it = InFlightLimits.begin(); it != InFlightLimits.end(); ++it) {
        YDB_LOG_NOTICE_CTX(ctx, "OperationsProcessing config, in-flight limit for tx type",
            {"txType", TTxState::TypeName(it->first)},
            {"limit", it->second},
        );
    }
}

void TSchemeShard::ConfigureCompactionQueues(
    const NKikimrConfig::TCompactionConfig& compactionConfig,
    const TActorContext &ctx)
{
    if (compactionConfig.HasBackgroundCompactionConfig()) {
        ConfigureBackgroundCompactionQueue(compactionConfig.GetBackgroundCompactionConfig(), ctx);
    } else {
        ConfigureBackgroundCompactionQueue(NKikimrConfig::TCompactionConfig::TBackgroundCompactionConfig(), ctx);
    }

    if (compactionConfig.HasBorrowedCompactionConfig()) {
        ConfigureBorrowedCompactionQueue(compactionConfig.GetBorrowedCompactionConfig(), ctx);
    } else {
        ConfigureBorrowedCompactionQueue(NKikimrConfig::TCompactionConfig::TBorrowedCompactionConfig(), ctx);
    }

    if (compactionConfig.HasForcedCompactionConfig()) {
        ConfigureForcedCompactionQueue(compactionConfig.GetForcedCompactionConfig(), ctx);
    } else {
        ConfigureForcedCompactionQueue(NKikimrConfig::TCompactionConfig::TForcedCompactionConfig(), ctx);
    }
}

void TSchemeShard::ConfigureBackgroundCompactionQueue(
    const NKikimrConfig::TCompactionConfig::TBackgroundCompactionConfig& config,
    const TActorContext &ctx)
{
    // note that we use TCompactionQueueImpl::TConfig
    // instead of its base NOperationQueue::TConfig
    TCompactionQueueImpl::TConfig queueConfig;
    queueConfig.SearchHeightThreshold = config.GetSearchHeightThreshold();
    queueConfig.RowDeletesThreshold = config.GetRowDeletesThreshold();
    queueConfig.RowCountThreshold = config.GetRowCountThreshold();
    queueConfig.CompactSinglePartedShards = config.GetCompactSinglePartedShards();

    TBackgroundCompactionQueue::TConfig compactionConfig;

    // schemeshard specific
    compactionConfig.IsCircular = true;

    compactionConfig.Timeout = TDuration::Seconds(config.GetTimeoutSeconds());
    compactionConfig.WakeupInterval = TDuration::Seconds(config.GetWakeupIntervalSeconds());
    compactionConfig.MinWakeupInterval = TDuration::MilliSeconds(config.GetMinWakeupIntervalMs());
    compactionConfig.InflightLimit = config.GetInflightLimit();
    compactionConfig.RoundInterval = TDuration::Seconds(config.GetRoundSeconds());
    compactionConfig.MaxRate = config.GetMaxRate();
    compactionConfig.MinOperationRepeatDelay = TDuration::Seconds(config.GetMinCompactionRepeatDelaySeconds());

    if (BackgroundCompactionQueue) {
        BackgroundCompactionQueue->UpdateConfig(compactionConfig, queueConfig);
    } else {
        BackgroundCompactionQueue = new TBackgroundCompactionQueue(
            compactionConfig,
            queueConfig,
            BackgroundCompactionStarter);
        ctx.RegisterWithSameMailbox(BackgroundCompactionQueue);
    }

    YDB_LOG_NOTICE_CTX(ctx, "BackgroundCompactionQueue configured",
        {"timeout", compactionConfig.Timeout},
        {"compactSingleParted", (queueConfig.CompactSinglePartedShards ? "yes" : "no")},
        {"rate", BackgroundCompactionQueue->GetRate()},
        {"wakeupInterval", compactionConfig.WakeupInterval},
        {"roundInterval", compactionConfig.RoundInterval},
        {"inflightLimit", compactionConfig.InflightLimit},
        {"minCompactionRepeatDelay", compactionConfig.MinOperationRepeatDelay},
        {"maxRate", compactionConfig.MaxRate},
    );
}

void TSchemeShard::ConfigureBorrowedCompactionQueue(
    const NKikimrConfig::TCompactionConfig::TBorrowedCompactionConfig& config,
    const TActorContext &ctx)
{
    TBorrowedCompactionQueue::TConfig compactionConfig;

    compactionConfig.IsCircular = false;
    compactionConfig.Timeout = TDuration::Seconds(config.GetTimeoutSeconds());
    compactionConfig.MinWakeupInterval = TDuration::MilliSeconds(config.GetMinWakeupIntervalMs());
    compactionConfig.InflightLimit = config.GetInflightLimit();
    compactionConfig.MaxRate = config.GetMaxRate();

    if (BorrowedCompactionQueue) {
        BorrowedCompactionQueue->UpdateConfig(compactionConfig);
    } else {
        BorrowedCompactionQueue = new TBorrowedCompactionQueue(
            compactionConfig,
            BorrowedCompactionStarter);
        ctx.RegisterWithSameMailbox(BorrowedCompactionQueue);
    }

    YDB_LOG_NOTICE_CTX(ctx, "BorrowedCompactionQueue configured",
        {"timeout", compactionConfig.Timeout},
        {"rate", BorrowedCompactionQueue->GetRate()},
        {"wakeupInterval", compactionConfig.WakeupInterval},
        {"inflightLimit", compactionConfig.InflightLimit},
    );
}

void TSchemeShard::ConfigureForcedCompactionQueue(
    const NKikimrConfig::TCompactionConfig::TForcedCompactionConfig& config,
    const TActorContext &ctx)
{
    TForcedCompactionQueue::TConfig compactionConfig;

    compactionConfig.IsCircular = false;
    compactionConfig.Timeout = TDuration::Seconds(config.GetTimeoutSeconds());
    compactionConfig.MinWakeupInterval = TDuration::MilliSeconds(config.GetMinWakeupIntervalMs());
    compactionConfig.InflightLimit = config.GetInflightLimit();
    compactionConfig.MaxRate = config.GetMaxRate();

    if (ForcedCompactionQueue) {
        ForcedCompactionQueue->UpdateConfig(compactionConfig);
    } else {
        ForcedCompactionQueue = new TForcedCompactionQueue(
            compactionConfig,
            ForcedCompactionStarter);
        ctx.RegisterWithSameMailbox(ForcedCompactionQueue);
    }

    ForcedCompactionPersistBatchSize = config.GetPersistBatchSize();
    ForcedCompactionPersistBatchMaxTime = TDuration::MilliSeconds(config.GetPersistBatchMaxTimeMs());

    ForcedCompactionStoredOperationsLimit = config.GetStoredOperationsLimit();
    ForcedCompactionAutoForgetOperations = config.GetAutoForgetOperations();

    YDB_LOG_NOTICE_CTX(ctx, "ForcedCompactionQueue configured",
        {"timeout", compactionConfig.Timeout},
        {"rate", ForcedCompactionQueue->GetRate()},
        {"wakeupInterval", compactionConfig.WakeupInterval},
        {"inflightLimit", compactionConfig.InflightLimit},
        {"persistBatchSize", ForcedCompactionPersistBatchSize},
        {"persistBatchMaxTime", ForcedCompactionPersistBatchMaxTime},
        {"storedOperationsLimit", ForcedCompactionStoredOperationsLimit},
        {"autoForgetOperations", ForcedCompactionAutoForgetOperations},
    );
}

void TSchemeShard::ConfigureBackgroundCleaningQueue(
    const NKikimrConfig::TBackgroundCleaningConfig& config,
    const TActorContext &ctx)
{
    TBackgroundCleaningQueue::TConfig cleaningConfig;

    cleaningConfig.IsCircular = false;
    cleaningConfig.Timeout = TDuration::Seconds(config.GetTimeoutSeconds());
    cleaningConfig.MinWakeupInterval = TDuration::MilliSeconds(config.GetMinWakeupIntervalMs());
    cleaningConfig.InflightLimit = config.GetInflightLimit();
    cleaningConfig.MaxRate = config.GetMaxRate();

    if (config.HasRetrySettings()) {
        BackgroundCleaningRetrySettings = config.GetRetrySettings();
    }

    if (BackgroundCleaningQueue) {
        BackgroundCleaningQueue->UpdateConfig(cleaningConfig);
    } else {
        BackgroundCleaningQueue = new TBackgroundCleaningQueue(
            cleaningConfig,
            BackgroundCleaningStarter);
        ctx.RegisterWithSameMailbox(BackgroundCleaningQueue);
    }

    YDB_LOG_NOTICE_CTX(ctx, "BackgroundCleaningQueue configured",
        {"timeout", cleaningConfig.Timeout},
        {"rate", BackgroundCleaningQueue->GetRate()},
        {"wakeupInterval", cleaningConfig.WakeupInterval},
        {"inflightLimit", cleaningConfig.InflightLimit},
    );
}

void TSchemeShard::ConfigureLoginProvider(
        const ::NKikimrProto::TAuthConfig& config,
        const TActorContext &ctx)
{
    const auto& passwordComplexityConfig = config.GetPasswordComplexity();
    NLogin::TPasswordComplexity passwordComplexity({
        .MinLength = passwordComplexityConfig.GetMinLength(),
        .MinLowerCaseCount = passwordComplexityConfig.GetMinLowerCaseCount(),
        .MinUpperCaseCount = passwordComplexityConfig.GetMinUpperCaseCount(),
        .MinNumbersCount = passwordComplexityConfig.GetMinNumbersCount(),
        .MinSpecialCharsCount = passwordComplexityConfig.GetMinSpecialCharsCount(),
        .SpecialChars = passwordComplexityConfig.GetSpecialChars(),
        .CanContainUsername = passwordComplexityConfig.GetCanContainUsername()
    });
    LoginProvider.UpdatePasswordCheckParameters(passwordComplexity);

    auto getSpecialChars = [&passwordComplexity] () {
        TStringBuilder result;
        for (const auto& ch : passwordComplexity.SpecialChars) {
            result << ch;
        }
        return result;
    };

    YDB_LOG_NOTICE_CTX(ctx, "PasswordComplexity for LoginProvider configured",
        {"minLength", passwordComplexity.MinLength},
        {"minLowerCaseCount", passwordComplexity.MinLowerCaseCount},
        {"minUpperCaseCount", passwordComplexity.MinUpperCaseCount},
        {"minNumbersCount", passwordComplexity.MinNumbersCount},
        {"minSpecialCharsCount", passwordComplexity.MinSpecialCharsCount},
        {"specialChars", getSpecialChars()},
        {"canContainUsername", (passwordComplexity.CanContainUsername ? "true" : "false")},
    );
}

void TSchemeShard::ConfigureAccountLockout(
        const ::NKikimrProto::TAuthConfig& config,
        const TActorContext &ctx)
{
    NLogin::TAccountLockout::TInitializer accountLockoutInitializer {
        .AttemptThreshold = config.GetAccountLockout().GetAttemptThreshold(),
        .AttemptResetDuration = config.GetAccountLockout().GetAttemptResetDuration()
    };

    LoginProvider.UpdateAccountLockout(accountLockoutInitializer);

    YDB_LOG_NOTICE_CTX(ctx, "AccountLockout configured",
        {"attemptThreshold", accountLockoutInitializer.AttemptThreshold},
        {"attemptResetDuration", accountLockoutInitializer.AttemptResetDuration},
    );
}

void TSchemeShard::ConfigureExternalSources(
    const NKikimrConfig::TQueryServiceConfig& config,
    const TActorContext& ctx) {
    const auto& hostnamePatterns = config.GetHostnamePatterns();
    const auto& availableExternalDataSources = config.GetAvailableExternalDataSources();
    std::set<NYql::EDatabaseType> availableTypes;
    for (const auto& type : availableExternalDataSources) {
        // YdbTopics is a legacy configuration alias, not a valid EDS type.
        if (type == "YdbTopics") {
            availableTypes.insert(NYql::EDatabaseType::Ydb);
        } else if (const auto databaseType = NYql::DatabaseTypeFromString(type)) {
            availableTypes.insert(*databaseType);
        } else {
            YDB_LOG_WARN_CTX(ctx, "Unknown external data source type, ignoring it",
                {"sourceType", type});
        }
    }
    ExternalSourceFactory = NExternalSource::CreateExternalSourceFactory(
        std::vector<TString>(hostnamePatterns.begin(), hostnamePatterns.end()),
        nullptr,
        config.GetS3().GetGeneratorPathsLimit(),
        nullptr,
        EnableExternalSourceSchemaInference,
        config.GetS3().GetAllowLocalFiles(),
        config.GetAllExternalDataSourcesAreAvailable(),
        availableTypes
    );

    YDB_LOG_NOTICE_CTX(ctx, "ExternalSources configured",
        {"hostnamePatterns", Join(", ", hostnamePatterns)},
        {"availableExternalDataSources", Join(", ", availableExternalDataSources)},
    );
}

void TSchemeShard::ConfigureCondErase(const NKikimrConfig::TSchemeShardConfig& config, const TActorContext &ctx) {
    MaxTTLShardsInFlight = config.GetMaxTTLShardsInFlight();
    CondEraseResponseBatchSize = config.GetCondEraseResponseBatchSize();
    CondEraseResponseBatchMaxTime = TDuration::MilliSeconds(
        std::max(ui32(1), std::min(ui32(1000), config.GetCondEraseResponseBatchMaxTimeMs()))
    );

    YDB_LOG_NOTICE_CTX(ctx, "Conditional erase configured",
        {"shardsInFlight", MaxTTLShardsInFlight},
        {"batchSize", CondEraseResponseBatchSize},
        {"batchMaxTime", CondEraseResponseBatchMaxTime},
    );
}

void TSchemeShard::StartStopCompactionQueues() {
    // note, that we don't need to check current state of compaction queue
    if (IsServerlessDomain(TPath::Init(RootPathId(), this))) {
        if (EnableBackgroundCompactionServerless) {
            BackgroundCompactionQueue->Start();
        } else {
            BackgroundCompactionQueue->Stop();
        }
    } else {
        if (EnableBackgroundCompaction) {
            BackgroundCompactionQueue->Start();
        } else {
            BackgroundCompactionQueue->Stop();
        }
    }

    BorrowedCompactionQueue->Start();

    if (ForcedCompactionQueue) {
        ForcedCompactionQueue->Start();
    }
}

void TSchemeShard::Handle(NConsole::TEvConfigsDispatcher::TEvSetConfigSubscriptionResponse::TPtr &, const TActorContext &ctx) {
    YDB_LOG_NOTICE_CTX(ctx, "Subscription to Console has been set up",
        {"schemeshard", TabletID()},
    );
}

void TSchemeShard::Handle(NConsole::TEvConsole::TEvConfigNotificationRequest::TPtr &ev, const TActorContext &ctx) {
    auto &rec = ev->Get()->Record;

    YDB_LOG_INFO_CTX(ctx, "Got new config",
        {"config", rec.GetConfig().ShortDebugString()},
        {"schemeshard", TabletID()},
    );

    ApplyConsoleConfigs(rec.GetConfig(), ctx);

    auto resp = MakeHolder<NConsole::TEvConsole::TEvConfigNotificationResponse>(rec);

    YDB_LOG_TRACE_CTX(ctx, "Send TEvConfigNotificationResponse",
        {"message", resp->Record.ShortDebugString()},
        {"schemeshard", TabletID()},
    );

    ctx.Send(ev->Sender, resp.Release(), 0, ev->Cookie);
}

void TSchemeShard::ChangeStreamShardsCount(i64 delta) {
    TabletCounters->Simple()[COUNTER_STREAM_SHARDS_COUNT].Add(delta);
}

void TSchemeShard::ChangeStreamShardsQuota(i64 delta) {
    TabletCounters->Simple()[COUNTER_STREAM_SHARDS_QUOTA].Add(delta);
}

void TSchemeShard::ChangeStreamReservedStorageCount(i64 delta) {
    TabletCounters->Simple()[COUNTER_STREAM_RESERVED_STORAGE].Add(delta);
}

void TSchemeShard::ChangeStreamReservedStorageQuota(i64 delta) {
    TabletCounters->Simple()[COUNTER_STREAM_RESERVED_STORAGE_QUOTA].Add(delta);
}

void TSchemeShard::ChangeDiskSpaceTablesDataBytes(i64 delta) {
    TabletCounters->Simple()[COUNTER_DISK_SPACE_TABLES_DATA_BYTES].Add(delta);
}

void TSchemeShard::ChangeDiskSpaceTablesIndexBytes(i64 delta) {
    TabletCounters->Simple()[COUNTER_DISK_SPACE_TABLES_INDEX_BYTES].Add(delta);
}

void TSchemeShard::ChangeDiskSpaceTablesTotalBytes(i64 delta) {
    TabletCounters->Simple()[COUNTER_DISK_SPACE_TABLES_TOTAL_BYTES].Add(delta);
}

void TSchemeShard::AddDiskSpaceTables(EUserFacingStorageType storageType, ui64 data, ui64 index) {
    if (storageType == EUserFacingStorageType::Ssd) {
        TabletCounters->Simple()[COUNTER_DISK_SPACE_TABLES_DATA_BYTES_ON_SSD].Add(data);
        TabletCounters->Simple()[COUNTER_DISK_SPACE_TABLES_INDEX_BYTES_ON_SSD].Add(index);
        TabletCounters->Simple()[COUNTER_DISK_SPACE_TABLES_TOTAL_BYTES_ON_SSD].Add(data + index);
    } else if (storageType == EUserFacingStorageType::Hdd) {
        TabletCounters->Simple()[COUNTER_DISK_SPACE_TABLES_DATA_BYTES_ON_HDD].Add(data);
        TabletCounters->Simple()[COUNTER_DISK_SPACE_TABLES_INDEX_BYTES_ON_HDD].Add(index);
        TabletCounters->Simple()[COUNTER_DISK_SPACE_TABLES_TOTAL_BYTES_ON_HDD].Add(data + index);
    }
}

void TSchemeShard::ChangeDiskSpaceTopicsTotalBytes(ui64 value) {
    TabletCounters->Simple()[COUNTER_DISK_SPACE_TOPICS_TOTAL_BYTES].Set(value);
}

void TSchemeShard::ChangeSimpleCounter(ESimpleCounters counter, i64 delta) {
    TabletCounters->Simple()[counter].Add(delta);
}

void TSchemeShard::ChangeDiskSpaceHardQuotaBytes(i64 delta) {
    TabletCounters->Simple()[COUNTER_DISK_SPACE_HARD_QUOTA_BYTES].Add(delta);
}

void TSchemeShard::ChangeDiskSpaceSoftQuotaBytes(i64 delta) {
    TabletCounters->Simple()[COUNTER_DISK_SPACE_SOFT_QUOTA_BYTES].Add(delta);
}

void TSchemeShard::AddDiskSpaceSoftQuotaBytes(EUserFacingStorageType storageType, ui64 addend) {
    if (storageType == EUserFacingStorageType::Ssd) {
        TabletCounters->Simple()[COUNTER_DISK_SPACE_SOFT_QUOTA_BYTES_ON_SSD].Add(addend);
    } else if (storageType == EUserFacingStorageType::Hdd) {
        TabletCounters->Simple()[COUNTER_DISK_SPACE_SOFT_QUOTA_BYTES_ON_HDD].Add(addend);
    }
}

void TSchemeShard::ChangeSmallBlobsVolumeBytes(i64 delta) {
    TabletCounters->Simple()[COUNTER_SMALL_BLOBS_VOLUME_BYTES].Add(delta);
}

void TSchemeShard::ChangeSmallBlobsCount(i64 delta) {
    TabletCounters->Simple()[COUNTER_SMALL_BLOBS_COUNT].Add(delta);
}

void TSchemeShard::ChangeSmallBlobsVolumeHardQuotaBytes(i64 delta) {
    TabletCounters->Simple()[COUNTER_SMALL_BLOBS_VOLUME_HARD_QUOTA_BYTES].Add(delta);
}

void TSchemeShard::ChangeSmallBlobsVolumeSoftQuotaBytes(i64 delta) {
    TabletCounters->Simple()[COUNTER_SMALL_BLOBS_VOLUME_SOFT_QUOTA_BYTES].Add(delta);
}

void TSchemeShard::ChangeSmallBlobsCountHardQuota(i64 delta) {
    TabletCounters->Simple()[COUNTER_SMALL_BLOBS_COUNT_HARD_QUOTA].Add(delta);
}

void TSchemeShard::ChangeSmallBlobsCountSoftQuota(i64 delta) {
    TabletCounters->Simple()[COUNTER_SMALL_BLOBS_COUNT_SOFT_QUOTA].Add(delta);
}

void TSchemeShard::ChangePathCount(i64 delta) {
    TabletCounters->Simple()[COUNTER_PATHS].Add(delta);
}

void TSchemeShard::SetPathCount(ui64 value) {
    TabletCounters->Simple()[COUNTER_PATHS].Set(value);
}

void TSchemeShard::SetPathsQuota(ui64 value) {
    TabletCounters->Simple()[COUNTER_PATHS_QUOTA].Set(value);
}

void TSchemeShard::ChangeShardCount(i64 delta) {
    TabletCounters->Simple()[COUNTER_SHARDS].Add(delta);
}

void TSchemeShard::SetShardCount(ui64 value) {
    TabletCounters->Simple()[COUNTER_SHARDS].Set(value);
}

void TSchemeShard::SetShardsQuota(ui64 value) {
    TabletCounters->Simple()[COUNTER_SHARDS_QUOTA].Set(value);
}

void TSchemeShard::Handle(TEvSchemeShard::TEvLogin::TPtr &ev, const TActorContext &ctx) {
    Execute(CreateTxLogin(ev), ctx);
}

void TSchemeShard::Handle(TEvSchemeShard::TEvListUsers::TPtr &ev, const TActorContext &ctx) {
    Execute(CreateTxListUsers(ev), ctx);
}

void TSchemeShard::Handle(TEvSchemeShard::TEvWakeupToRunShred::TPtr &ev, const TActorContext &ctx) {
    if (!IsDomainSchemeShard) {
        YDB_LOG_WARN_CTX(ctx, "Cannot handle EvWakeupToRunShred in tenant schemeshard",
            {"schemeshard", TabletID()},
        );
        return;
    }
    RootShredManager->WakeupToRunShred(ev, ctx);
}

void TSchemeShard::Handle(TEvSchemeShard::TEvShredInfoRequest::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_DEBUG("Handle TEvShredInfoRequest",
        {"schemeshard", TabletID()},
    );
    if (!IsDomainSchemeShard) {
        YDB_LOG_WARN_CTX(ctx, "Cannot handle EvShredInfoRequest in tenant schemeshard",
            {"schemeshard", TabletID()},
        );
        return;
    }
    NKikimrScheme::TEvShredInfoResponse::EStatus status = NKikimrScheme::TEvShredInfoResponse::UNSPECIFIED;

    switch (RootShredManager->GetStatus()) {
    case EShredStatus::UNSPECIFIED:
        status = NKikimrScheme::TEvShredInfoResponse::UNSPECIFIED;
        break;
    case EShredStatus::COMPLETED:
        status = NKikimrScheme::TEvShredInfoResponse::COMPLETED;
        break;
    case EShredStatus::IN_PROGRESS:
        status = NKikimrScheme::TEvShredInfoResponse::IN_PROGRESS_TENANT;
        break;
    case EShredStatus::IN_PROGRESS_BSC:
        status = NKikimrScheme::TEvShredInfoResponse::IN_PROGRESS_BSC;
        break;
    }
    ctx.Send(ev->Sender, new TEvSchemeShard::TEvShredInfoResponse(RootShredManager->GetGeneration(), status));
}

void TSchemeShard::Handle(TEvSchemeShard::TEvShredManualStartupRequest::TPtr&, const TActorContext& ctx) {
    if (!IsDomainSchemeShard) {
        YDB_LOG_WARN_CTX(ctx, "Cannot handle EvShredManualStartupRequest in tenant schemeshard",
            {"schemeshard", TabletID()},
        );
        return;
    }
    RunRootShred();
}

void TSchemeShard::Handle(TEvSchemeShard::TEvTenantShredRequest::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_DEBUG("Handle TEvTenantShredRequest",
        {"schemeshard", TabletID()},
    );
    Execute(CreateTxRunTenantShred(ev), ctx);
}

void TSchemeShard::Handle(TEvDataShard::TEvVacuumResult::TPtr& ev, const TActorContext& ctx) {
    Execute(CreateTxCompleteShredShard<TEvDataShard::TEvVacuumResult::TPtr>(ev), ctx);
}

void TSchemeShard::Handle(TEvKeyValue::TEvVacuumResponse::TPtr& ev, const TActorContext& ctx) {
    Execute(this->CreateTxCompleteShredShard(ev), ctx);
}

void TSchemeShard::Handle(TEvPrivate::TEvAddNewShardToShred::TPtr& ev, const TActorContext& ctx) {
    Execute(CreateTxAddNewShardToShred(ev), ctx);
}

void TSchemeShard::Handle(TEvSchemeShard::TEvTenantShredResponse::TPtr& ev, const TActorContext& ctx) {
    if (!IsDomainSchemeShard) {
        YDB_LOG_WARN_CTX(ctx, "Cannot handle EvTenantShredResponse in tenant schemeshard",
            {"schemeshard", TabletID()},
        );
        return;
    }
    Execute(CreateTxCompleteShredTenant(ev), ctx);
}

void TSchemeShard::Handle(TEvBlobStorage::TEvControllerShredResponse::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_DEBUG("Handle TEvControllerShredResponse",
        {"schemeshard", TabletID()},
    );
    if (!IsDomainSchemeShard) {
        YDB_LOG_WARN_CTX(ctx, "Cannot handle EvControllerShredResponse in tenant schemeshard",
            {"schemeshard", TabletID()},
        );
        return;
    }
    Execute(CreateTxCompleteShredBSC(ev), ctx);
}

void TSchemeShard::Handle(TEvSchemeShard::TEvWakeupToRunShredBSC::TPtr&, const TActorContext& ctx) {
    if (!IsDomainSchemeShard) {
        YDB_LOG_WARN_CTX(ctx, "Cannot handle EvWakeupToRunShredBSC in tenant schemeshard",
            {"schemeshard", TabletID()},
        );
        return;
    }
    RootShredManager->WakeupSendRequestToBSC();
}

void TSchemeShard::Handle(NKikimr::NTestShard::TEvControlResponse::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_DEBUG_CTX(ctx, "Handle TEvControlResponse",
        {"schemeshard", TabletID()},
        {"message", ev->Get()->Record.ShortDebugString()},
    );

    auto tabletId = TTabletId(ev->Get()->Record.GetTabletId());
    auto shardIdx = GetShardIdx(tabletId);
    if (shardIdx == InvalidShardIdx) {
        YDB_LOG_WARN_CTX(ctx, "Got TEvControlResponse for unknown tabletId, ignore it",
            {"tablet", tabletId},
            {"message", ev->Get()->Record.ShortDebugString()},
            {"schemeshard", TabletID()},
        );
        return;
    }

    const auto txId = ShardInfos.at(shardIdx).CurrentTxId;
    if (!Operations.contains(txId)) {
        YDB_LOG_WARN_CTX(ctx, "Got TEvControlResponse for unknown txId, ignore it",
            {"txId", txId},
            {"message", ev->Get()->Record.ShortDebugString()},
            {"schemeshard", TabletID()},
        );
        return;
    }

    TSubTxId partId = Operations.at(txId)->FindRelatedPartByTabletId(tabletId, ctx);
    if (partId == InvalidSubTxId) {
        YDB_LOG_WARN_CTX(ctx, "Got TEvControlResponse but partId is unknown",
            {"txId", txId},
            {"tablet", tabletId},
            {"schemeshard", TabletID()},
        );
        return;
    }
    Execute(CreateTxOperationReply(TOperationId(txId, partId), ev), ctx);
}

void TSchemeShard::Handle(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev, const TActorContext&) {
    YDB_LOG_DEBUG_COMP(NKikimrServices::STATISTICS, "Handle TEvTxProxySchemeCache::TEvNavigateKeySetResult",
        {"schemeshard", TabletID()},
    );

    using TNavigate = NSchemeCache::TSchemeCacheNavigate;
    std::unique_ptr<TNavigate> request(ev->Get()->Request.Release());
    if (request->ResultSet.size() != 1) {
        return;
    }
    auto& entry = request->ResultSet.back();
    if (entry.Status != TNavigate::EStatus::Ok) {
        return;
    }

    if (entry.DomainInfo->Params.HasStatisticsAggregator()) {
        StatisticsAggregatorId = TTabletId(entry.DomainInfo->Params.GetStatisticsAggregator());
        YDB_LOG_DEBUG_COMP(NKikimrServices::STATISTICS, "Handle TEvTxProxySchemeCache::TEvNavigateKeySetResult",
            {"statisticsAggregator", StatisticsAggregatorId},
            {"schemeshard", TabletID()},
        );
        ConnectToSA();
    }
}

void TSchemeShard::Handle(TEvPrivate::TEvSendBaseStatsToSA::TPtr&, const TActorContext& ctx) {
    TDuration delta = SendBaseStatsToSA();
    YDB_LOG_DEBUG_COMP(NKikimrServices::STATISTICS, "Schedule next SendBaseStatsToSA",
        {"intervalSeconds", delta},
        {"schemeshard", TabletID()},
    );
    ctx.Schedule(delta, NActors::NewEvent<TEvPrivate::TEvSendBaseStatsToSA>());
}

void TSchemeShard::InitializeStatistics(const TActorContext& ctx) {
    ResolveSA();
    // Give table shards some time to report statistics. This is not required for correctness,
    // but if we tried to send the statistics right away, info for all paths would probably
    // be incomplete.
    const auto initialDelay = AppData()->StatisticsConfig.GetBaseStatsSendInitialDelaySeconds();
    ctx.Schedule(TDuration::Seconds(initialDelay), NActors::NewEvent<TEvPrivate::TEvSendBaseStatsToSA>());
}

void TSchemeShard::ResolveSA() {
    auto subDomainInfo = SubDomains.at(RootPathId());
    if (IsServerlessDomain(subDomainInfo)) {
        auto resourcesDomainId = subDomainInfo->GetResourcesDomainId();

        using TNavigate = NSchemeCache::TSchemeCacheNavigate;
        auto navigate = std::make_unique<TNavigate>();
        navigate->DatabaseName = AppData()->DomainsInfo->GetDomain()->Name;
        auto& entry = navigate->ResultSet.emplace_back();
        entry.TableId = TTableId(resourcesDomainId.OwnerId, resourcesDomainId.LocalPathId);
        entry.Operation = TNavigate::EOp::OpPath;
        entry.RequestType = TNavigate::TEntry::ERequestType::ByTableId;
        entry.RedirectRequired = false;

        Send(MakeSchemeCacheID(), NActors::NewEvent<TEvTxProxySchemeCache::TEvNavigateKeySet>(TAutoPtr(navigate.release())));
    } else {
        StatisticsAggregatorId = subDomainInfo->GetTenantStatisticsAggregatorID();
        YDB_LOG_DEBUG_COMP(NKikimrServices::STATISTICS, "ResolveSA()",
            {"statisticsAggregator", StatisticsAggregatorId},
            {"schemeshard", TabletID()},
        );
        ConnectToSA();
    }
}

void TSchemeShard::ConnectToSA() {
    if (!EnableStatistics)
        return;

    if (!StatisticsAggregatorId) {
        YDB_LOG_DEBUG_COMP(NKikimrServices::STATISTICS, "ConnectToSA(), no StatisticsAggregator tablet",
            {"schemeshard", TabletID()},
        );
        return;
    }
    auto policy = NTabletPipe::TClientRetryPolicy::WithRetries();
    NTabletPipe::TClientConfig pipeConfig{.RetryPolicy = policy};
    SAPipeClientId = Register(NTabletPipe::CreateClient(SelfId(), (ui64)StatisticsAggregatorId, pipeConfig));

    auto connect = std::make_unique<NStat::TEvStatistics::TEvConnectSchemeShard>();
    connect->Record.SetSchemeShardId(TabletID());

    NTabletPipe::SendData(SelfId(), SAPipeClientId, connect.release());

    YDB_LOG_DEBUG_COMP(NKikimrServices::STATISTICS, "ConnectToSA()",
        {"pipeClientId", SAPipeClientId},
        {"statisticsAggregator", StatisticsAggregatorId},
        {"schemeshard", TabletID()},
    );
}

TDuration TSchemeShard::SendBaseStatsToSA() {
    if (!EnableStatistics) {
        return TDuration::Seconds(30);
    }

    if (!SAPipeClientId) {
        ResolveSA();
        if (!StatisticsAggregatorId) {
            YDB_LOG_DEBUG_COMP(NKikimrServices::STATISTICS, "SendBaseStatsToSA(), no StatisticsAggregator tablet",
                {"schemeshard", TabletID()},
            );
            return TDuration::Seconds(30);
        } else {
            YDB_LOG_DEBUG_COMP(NKikimrServices::STATISTICS, "SendBaseStatsToSA()",
                {"statisticsAggregator", StatisticsAggregatorId},
                {"schemeshard", TabletID()},
            );
        }
    }

    int count = 0;
    int incompleteCount = 0;

    NKikimrStat::TSchemeShardStats record;
    for (const auto& [pathId, tableInfo] : Tables) {
        const auto& stats = tableInfo->GetStats();
        const auto& aggregated = stats.Aggregated;
        bool areStatsFull = stats.AreStatsFull();

        auto* entry = record.AddEntries();
        auto* entryPathId = entry->MutablePathId();
        entryPathId->SetOwnerId(pathId.OwnerId);
        entryPathId->SetLocalId(pathId.LocalPathId);
        entry->SetRowCount(areStatsFull ? aggregated.RowCount : 0);
        entry->SetRowUpdates(areStatsFull ? aggregated.RowUpdates : 0);
        entry->SetRowDeletes(areStatsFull ? aggregated.RowDeletes : 0);
        entry->SetBytesSize(areStatsFull ? aggregated.DataSize : 0);
        entry->SetIsColumnTable(false);
        entry->SetAreStatsFull(areStatsFull);

        ++count;
        if (!areStatsFull) {
            ++incompleteCount;
        }
    }

    auto columnTablesPathIds = ColumnTables.GetAllPathIds();
    for (const auto& pathId : columnTablesPathIds) {
        const auto& tableInfo = ColumnTables.GetVerified(pathId);
        const auto& stats = tableInfo->GetStats();
        const TTableAggregatedStats* aggregatedStats = nullptr;

        // stats are stored differently for standalone and non-standalone column tables
        if (tableInfo->IsStandalone()) {
            aggregatedStats = &stats;
        } else {
            auto it = stats.TableStats.find(pathId);
            if (it == stats.TableStats.end()) {
                continue;
            }
            aggregatedStats = &it->second;
        }
        const auto& aggregated = aggregatedStats->Aggregated;
        bool areStatsFull = aggregatedStats->AreStatsFull();

        auto* entry = record.AddEntries();
        auto* entryPathId = entry->MutablePathId();
        entryPathId->SetOwnerId(pathId.OwnerId);
        entryPathId->SetLocalId(pathId.LocalPathId);
        entry->SetRowCount(areStatsFull ? aggregated.RowCount : 0);
        entry->SetRowUpdates(areStatsFull ? aggregated.RowUpdates : 0);
        entry->SetRowDeletes(areStatsFull ? aggregated.RowDeletes : 0);
        entry->SetBytesSize(areStatsFull ? aggregated.DataSize : 0);
        entry->SetIsColumnTable(true);
        entry->SetAreStatsFull(areStatsFull);

        ++count;
        if (!areStatsFull) {
            ++incompleteCount;
        }
    }

    if (!count) {
        YDB_LOG_DEBUG_COMP(NKikimrServices::STATISTICS, "SendBaseStatsToSA(): no tables to send",
            {"schemeshard", TabletID()},
        );
        return TDuration::Seconds(Max<ui32>(1, AppData()->StatisticsConfig.GetBaseStatsSendInitialDelaySeconds()));
    }

    record.SetAreAllStatsFull(incompleteCount == 0);

    TString stats;
    Y_PROTOBUF_SUPPRESS_NODISCARD record.SerializeToString(&stats);

    auto event = std::make_unique<NStat::TEvStatistics::TEvSchemeShardStats>();
    event->Record.SetSchemeShardId(TabletID());
    event->Record.SetStats(stats);

    NTabletPipe::SendData(SelfId(), SAPipeClientId, event.release());

    YDB_LOG_DEBUG_COMP(NKikimrServices::STATISTICS, "SendBaseStatsToSA()",
        {"pathCount", count},
        {"incompleteStatsPathCount", incompleteCount},
        {"schemeshard", TabletID()},
    );

    if (IsServerlessDomain(SubDomains.at(RootPathId()))) {
        // In serverless subdomains several schemeshards send stats to a single SA
        // so we use a bigger interval with jitter.
        const auto max = TDuration::Seconds(SendStatsIntervalSecondsServerless);
        const auto min = max * 3 / 4;
        return min + TDuration::MilliSeconds(
            RandomNumber<ui64>(max.MilliSeconds() - min.MilliSeconds()));
    } else {
        // Dedicated subdomains can use a smaller interval.
        return TDuration::Seconds(SendStatsIntervalSecondsDedicated);
    }
}

void TSchemeShard::ConfigureShredManager(const NKikimrConfig::TDataErasureConfig& config) {
    if (IsDomainSchemeShard) {
        if (RootShredManager) {
            RootShredManager->UpdateConfig(config);
        } else {
            RootShredManager = MakeHolder<TRootShredManager>(this, config);
        }
    }
    if (TenantShredManager) {
        TenantShredManager->UpdateConfig(config);
    } else {
        TenantShredManager = MakeHolder<TTenantShredManager>(this, config);
    }
}

void TSchemeShard::StartStopShred() {
    if (EnableShred) {
        if (IsDomainSchemeShard) {
            RootShredManager->Start();
        }
        TenantShredManager->Start();
    } else {
        if (IsDomainSchemeShard) {
            RootShredManager->Stop();
        }
        TenantShredManager->Stop();
    }
}

void TSchemeShard::InitRootShred() {
    Execute(CreateTxShredManagerInit(), this->ActorContext());
}

void TSchemeShard::RunRootShred() {
    Execute(CreateTxRunShred(), this->ActorContext());
}

} // namespace NSchemeShard
} // namespace NKikimr

#undef YDB_LOG_THIS_FILE_COMPONENT
