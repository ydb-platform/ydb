#include <ydb/core/tx/schemeshard/index/build_index.h>
#include <ydb/core/tx/schemeshard/index/build_index_helpers.h>
#include <ydb/core/tx/schemeshard/index/build_index_tx_base.h>
#include <ydb/core/tx/schemeshard/schemeshard_impl.h>
#include <ydb/core/tx/schemeshard/index/index_utils.h>
#include <ydb/core/tx/schemeshard/index/common.h>
#include <ydb/core/tx/schemeshard/schemeshard_cdc_stream_common.h>
#include <ydb/core/statistics/events.h>
#include <ydb/core/statistics/service_id.h>

#include <ydb/library/actors/core/log.h>

#include <ydb/public/api/protos/ydb_issue_message.pb.h>
#include <ydb/public/api/protos/ydb_status_codes.pb.h>

#include <ydb/core/base/auth.h>
#include <ydb/core/base/domain.h>
#include <ydb/core/base/table_index.h>
#include <ydb/core/protos/schemeshard_config.pb.h>
#include <ydb/core/scheme/scheme_tablecell.h>
#include <ydb/core/scheme/scheme_types_proto.h>
#include <ydb/core/tx/datashard/range_ops.h>
#include <ydb/core/tx/datashard/scan_common.h>
#include <ydb/core/tx/datashard/upload_stats.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/core/tx/tx_proxy/upload_rows.h>
#include <ydb/core/ydb_convert/table_description.h>

#include <yql/essentials/public/issue/protos/issue_id.pb.h>
#include <yql/essentials/public/issue/yql_issue_message.h>

#include <util/generic/algorithm.h>
#include <util/generic/size_literals.h>

#include <type_traits>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::BUILD_INDEX

namespace NKikimr {
namespace NSchemeShard {

static bool IsTransientGeneratedCleanupStatus(NKikimrScheme::EStatus status) {
    return status == NKikimrScheme::StatusMultipleModifications || status == NKikimrScheme::StatusNotAvailable ||
        status == NKikimrScheme::StatusResourceExhausted;
}

ui64 gVectorIndexSeed = 0;
static constexpr ui64 MaxKMeansBatchBytes = 2_MB;

// return count, parts, step
static std::tuple<NTableIndex::NKMeans::TClusterId, NTableIndex::NKMeans::TClusterId, NTableIndex::NKMeans::TClusterId>
    ComputeKMeansBoundaries(const NSchemeShard::TTableInfo& tableInfo, const TIndexBuildInfo& buildInfo, ui64 maxShardsInPath) {
    const auto& kmeans = buildInfo.KMeans;
    Y_ENSURE(kmeans.K != 0);
    const auto count = kmeans.ChildCount();
    NTableIndex::NKMeans::TClusterId step = 1;
    auto parts = count;
    auto shards = tableInfo.GetPartitionStore().size();
    if (!buildInfo.KMeans.NeedsAnotherLevel() || count <= 1 || shards <= 1) {
        return {1, 1, 1};
    }
    for (; 2 * shards <= parts || parts > maxShardsInPath; parts = (parts + 1) / 2) {
        step *= 2;
    }
    return {count, parts, step};
}

class TUploadSampleK: public TActorBootstrapped<TUploadSampleK> {
    using TThis = TUploadSampleK;
    using TBase = TActorBootstrapped<TThis>;

protected:
    const TString DatabaseName;
    const TString TargetTable;

    const NKikimrIndexBuilder::TIndexBuildScanSettings ScanSettings;
    const std::optional<ui64> MaxBatchBytes;
    const NKikimrTxDataShard::TIndexBuildUploadFence UploadFence;

    const TActorId ResponseActorId;
    const TIndexBuildId BuildId;

    std::shared_ptr<NTxProxy::TUploadTypes> Types;
    TVector<std::pair<TSerializedCellVec, TSerializedCellVec>> InputRows;
    std::shared_ptr<NTxProxy::TUploadRows> UploadRows;

    TActorId Uploader;
    ui32 RetryCount = 0;
    size_t NextRow = 0;
    ui64 UploadBytes = 0;

    NDataShard::TUploadStatus UploadStatus;

    NActors::NStructuredLog::TStructuredMessage LogContext;

public:
    TUploadSampleK(const TString& databaseName,
                   const TString& targetTable,
                   const NKikimrIndexBuilder::TIndexBuildScanSettings& scanSettings,
                   const TActorId& responseActorId,
                   TIndexBuildId buildId,
                   std::shared_ptr<NTxProxy::TUploadTypes> types,
                   TVector<std::pair<TSerializedCellVec, TSerializedCellVec>>&& rows,
                   std::optional<ui64> maxBatchBytes = {},
                   NKikimrTxDataShard::TIndexBuildUploadFence uploadFence = {})
        : DatabaseName(databaseName)
        , TargetTable(targetTable)
        , ScanSettings(scanSettings)
        , MaxBatchBytes(maxBatchBytes)
        , UploadFence(std::move(uploadFence))
        , ResponseActorId(responseActorId)
        , BuildId(buildId)
        , Types(types)
        , InputRows(std::move(rows))
        , LogContext(YDB_LOG_CREATE_MESSAGE(
            {"buildId", buildId},
            {"responseActorId", responseActorId},
        ))
    {}

    static constexpr auto ActorActivityType() {
        return NKikimrServices::TActivity::SAMPLE_K_UPLOAD_ACTOR;
    }

    void UploadStatusToMessage(NKikimrIndexBuilder::TEvUploadSampleKResponse& msg) {
        msg.SetUploadStatus(UploadStatus.StatusCode);
        NYql::IssuesToMessage(UploadStatus.Issues, msg.MutableIssues());
    }

    TString Debug() const {
        return UploadStatus.ToString();
    }

    void Bootstrap() {
        Become(&TThis::StateWork);
        UploadNextBatch();
    }

private:
    void UploadNextBatch() {
        RetryCount = 0;
        UploadRows = std::make_shared<NTxProxy::TUploadRows>();
        if (!MaxBatchBytes) {
            UploadRows->reserve(InputRows.size());
        }
        ui64 batchBytes = 0;
        while (NextRow < InputRows.size()) {
            auto& row = InputRows[NextRow];
            const auto rowBytes = row.first.GetBuffer().size() + row.second.GetBuffer().size();
            if (MaxBatchBytes && !UploadRows->empty() && (UploadRows->size() > ScanSettings.GetMaxBatchRows()
                    || batchBytes + rowBytes > *MaxBatchBytes)) {
                break;
            }
            batchBytes += rowBytes;
            UploadBytes += NDataShard::CountRowCellBytes(row.first.GetCells(), row.second.GetCells());
            UploadRows->emplace_back(std::move(row.first), row.second.ReleaseBuffer());
            ++NextRow;
        }
        if (NextRow == InputRows.size()) {
            InputRows = {}; // release memory
        }
        Upload();
    }

    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTxUserProxy::TEvUploadRowsResponse, Handle);
            cFunc(TEvents::TSystem::Wakeup, HandleWakeup);
            default:
                YDB_LOG_ERROR("TUploadSampleK StateWork unexpected event type",
                    LogContext,
                    {"eventType", ev->GetTypeRewrite()},
                    {"event", ev->ToString()},
                );
        }
    }

    void HandleWakeup() {
        YDB_LOG_DEBUG("TUploadSampleK Retry upload ",
            LogContext,
            {"uploadStatus", Debug()}
        );

        ++RetryCount;
        Upload();
    }

    void ScheduleFenceRetry() {
        Schedule(TDuration::Seconds(8), new TEvents::TEvWakeup);
    }

    STFUNC(StateWaitForFenceSupport) {
        switch (ev->GetTypeRewrite()) {
            case TEvents::TSystem::Wakeup:
                // The original SchemeShard may have stopped while this batch was waiting.
                SendActorLivenessCheck(ResponseActorId);
                break;
            case TEvents::TSystem::ActorAlive:
                Become(&TThis::StateWork);
                Upload();
                break;
            case TEvents::TSystem::ActorDead:
                PassAway();
                break;
            cFunc(TEvents::TSystem::ActorLivenessUnsure, ScheduleFenceRetry);
        }
    }

    void Handle(TEvTxUserProxy::TEvUploadRowsResponse::TPtr& ev) {
        YDB_LOG_DEBUG("TUploadSampleK Handle TEvUploadRowsResponse",
            LogContext,
            {"uploadStatus", Debug()},
            {"uploader", Uploader.ToString()},
            {"sender", ev->Sender.ToString()},
        );

        if (!Uploader) {
            return;
        }
        Y_ENSURE(Uploader == ev->Sender, "TUploadSampleK Mismatch"
            << " buildid: " << BuildId
            << " responseActorId: " << ResponseActorId
            << " Uploader: " << Uploader.ToString()
            << " ev->Sender: " << ev->Sender.ToString()
            << Debug()
        );

        UploadStatus.StatusCode = ev->Get()->Status;
        UploadStatus.Issues = std::move(ev->Get()->Issues);

        if (UploadFence.HasGeneration() && UploadStatus.StatusCode == Ydb::StatusIds::UNAVAILABLE
                && AnyOf(UploadStatus.Issues, [](const NYql::TIssue& issue) {
                    return issue.GetCode() == NYql::TIssuesIds::KIKIMR_UNSUPPORTED;
                })) {
            // Retry the same batch without spending the transient-error retry budget.
            Become(&TThis::StateWaitForFenceSupport);
            ScheduleFenceRetry();
            return;
        }
        if (UploadStatus.IsRetriable() && RetryCount < ScanSettings.GetMaxBatchRetries()) {
            YDB_LOG_NOTICE("TUploadSampleK Got retriable error",
                LogContext,
                {"uploadStatus", Debug()},
                {"retryCount", RetryCount},
            );

            this->Schedule(NDataShard::GetRetryWakeupTimeoutBackoff(RetryCount), new TEvents::TEvWakeup());
            return;
        }
        if (UploadStatus.IsSuccess() && NextRow < InputRows.size()) {
            UploadNextBatch();
            return;
        }
        TAutoPtr<TEvIndexBuilder::TEvUploadSampleKResponse> response = new TEvIndexBuilder::TEvUploadSampleKResponse;

        response->Record.SetId(ui64(BuildId));
        response->Record.MutableMeteringStats()->SetUploadRows(NextRow);
        response->Record.MutableMeteringStats()->SetUploadBytes(UploadBytes);

        UploadStatusToMessage(response->Record);

        this->Send(ResponseActorId, response.Release());
        this->PassAway();
    }

    void Upload() {
        auto actor = NTxProxy::CreateUploadRowsInternal(
            SelfId(),
            DatabaseName,
            TargetTable,
            Types,
            UploadRows,
            NTxProxy::EUploadRowsMode::WriteToTableShadow, // TODO(mbkkt) is it fastest?
            true /*writeToPrivateTable*/,
            true /*writeToIndexImplTable*/,
            false /*disableChangeCollection*/,
            0 /*cookie*/,
            TBackoff(0),
            UploadFence.HasGeneration() ? &UploadFence : nullptr);

        Uploader = this->Register(actor);
    }
};

class TGetStatisticsHelper: public TActorBootstrapped<TGetStatisticsHelper> {
    using TThis = TGetStatisticsHelper;
    using TBase = TActorBootstrapped<TThis>;

    const TActorId ResponseActorId;
    const TIndexBuildId BuildId;
    const TPathId PathId;
    THolder<NStat::TEvStatistics::TEvGetStatistics> Request;
    NActors::NStructuredLog::TStructuredMessage LogContext;

public:
    TGetStatisticsHelper(const TActorId& responseActorId,
        TIndexBuildId buildId, THolder<NStat::TEvStatistics::TEvGetStatistics> request)
        : ResponseActorId(responseActorId)
        , BuildId(buildId)
        , PathId(request->StatRequests.at(0).PathId)
        , Request(request.Release())
        , LogContext(YDB_LOG_CREATE_MESSAGE(
            {"buildId", buildId},
            {"responseActorId", responseActorId},
        ))
    {}

    void Bootstrap() {
        auto statServiceId = NStat::MakeStatServiceID(SelfId().NodeId());
        this->Send(statServiceId, this->Request.Release(), IEventHandle::FlagTrackDelivery);
        this->Become(&TThis::StateWork);
    }

    void HandleResponse(NStat::TEvStatistics::TEvGetStatisticsResult::TPtr& ev) {
        auto *inRes = ev->Get();
        auto response = MakeHolder<TEvIndexBuilder::TEvGetIndexStatsResponse>();
        response->BuildId = ui64(BuildId);
        response->PathId = PathId;
        for (auto& stat: inRes->StatResponses) {
            // Take the most detailed eq_height histogram
            if (stat.Success &&
                stat.Req.ColumnTags.AsMulti() &&
                stat.Req.ColumnTags.AsMulti()->size() > response->FieldCount &&
                stat.EqHeightHistogram.Data) {
                response->FieldCount = stat.Req.ColumnTags.AsMulti()->size();
                response->Histogram = stat.EqHeightHistogram.Data;
            }
        }
        this->Send(ResponseActorId, response.Release());
        this->PassAway();
    }

    void HandleUndelivered(TEvents::TEvUndelivered::TPtr& ev) {
        YDB_LOG_ERROR("TGetStatisticsHelper undelivered",
            LogContext,
            {"eventType", ev->GetTypeRewrite()},
            {"event", ev->ToString()},
        );
        auto response = MakeHolder<TEvIndexBuilder::TEvGetIndexStatsResponse>();
        response->BuildId = ui64(BuildId);
        response->PathId = PathId;
        this->Send(ResponseActorId, response.Release());
        this->PassAway();
    }

private:
    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(NStat::TEvStatistics::TEvGetStatisticsResult, HandleResponse);
            hFunc(TEvents::TEvUndelivered, HandleUndelivered);
            default:
                YDB_LOG_ERROR("TGetStatisticsHelper unexpected event type",
                    LogContext,
                    {"eventType", ev->GetTypeRewrite()},
                    {"event", ev->ToString()},
                );
        }
    }
};

// Fulltext rowid auto-provisioning: build a child TIndexBuildInfo that the parent fulltext build runs,
// sequentially and before acquiring its own lock, to provision the rowid infrastructure. Each child is
// a fully normal build (it takes and releases its own lock + snapshot via the standard pipeline) and
// reports completion back to ParentBuildId. `buildColumn` selects between a BuildColumns child (adds +
// backfills __ydb_row_id from a sequence) and a BuildSecondaryUniqueIndex child (the unique index over
// [__ydb_row_id]). The caller has already allocated childId and persisted it on the parent; here we
// construct, persist, and register the child, then return it for the caller to Progress.
std::shared_ptr<TIndexBuildInfo> CreateRowIdProvisioningChild(
    TSchemeShard* ss, NIceDb::TNiceDb& db, const TIndexBuildInfo& parent, bool buildColumn, TIndexBuildId childId)
{
    auto child = std::make_shared<TIndexBuildInfo>();
    child->Id = childId;
    child->DomainPathId = parent.DomainPathId;
    child->TablePathId = parent.TablePathId;
    child->ScanSettings = parent.ScanSettings;
    child->MaxInProgressShards = parent.MaxInProgressShards;
    child->StartTime = TAppData::TimeProvider->Now();
    child->ParentBuildId = parent.Id;

    if (buildColumn) {
        child->BuildKind = TIndexBuildInfo::EBuildKind::BuildColumns;
        child->TargetName = TPath::Init(parent.TablePathId, ss).PathString();
        Ydb::Type uint64Type;
        uint64Type.set_type_id(Ydb::Type::UINT64);
        child->BuildColumns.push_back(TIndexBuildInfo::TColumnBuildInfo(
            TIndexBuildInfo::TColumnBuildInfo::FromSequenceTag{},
            NTableIndex::NFulltext::RowIdColumn,
            uint64Type,
            NTableIndex::NFulltext::RowIdSequenceName,
            /*bitReverse=*/ true,
            /*notNull=*/ true,
            /*familyName=*/ ""));
    } else {
        child->BuildKind = TIndexBuildInfo::EBuildKind::BuildSecondaryUniqueIndex;
        child->IndexType = NKikimrSchemeOp::EIndexTypeGlobalUnique;
        child->IndexName = parent.AutoUniqueIndexName;
        child->IndexColumns = { NTableIndex::NFulltext::RowIdColumn };
        // Empty ImplTableDescriptions -> the create-build-index composer uses defaults.
    }

    // Run the full standard pipeline starting from Locking (own lock + snapshot, cleanly released).
    child->State = TIndexBuildInfo::EState::Locking;

    ss->PersistCreateBuildIndex(db, *child);
    ss->PersistBuildIndexFulltextProvisioning(db, *child);
    ss->PersistBuildIndexState(db, *child);
    ss->AddIndexBuild(child);
    return child;
}

THolder<TEvSchemeShard::TEvModifySchemeTransaction> CreateIndexPropose(
    TSchemeShard* ss, TIndexBuildInfo& buildInfo)
{
    auto propose = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(ui64(buildInfo.InitiateTxId), ss->TabletID());
    propose->Record.SetFailOnExist(true);
    propose->Record.SetOwner(ChooseAppropriateOwner(propose->Record, AppData()));

    NKikimrSchemeOp::TModifyScheme& modifyScheme = *propose->Record.AddTransaction();
    modifyScheme.SetInternal(true);
    modifyScheme.SetWorkingDir(TPath::Init(buildInfo.DomainPathId, ss).PathString());
    modifyScheme.MutableLockGuard()->SetOwnerTxId(ui64(buildInfo.LockTxId));

    if (buildInfo.IsBuildIndex()) {
        auto path = TPath::Init(buildInfo.TablePathId, ss);
        const auto& tableInfo = ss->Tables.at(path->PathId);
        // For TIndexBuildInfo::FillIndexPresharding()
        buildInfo.IndexPartitions = tableInfo->GetPartitionStore().size();
        modifyScheme.SetOperationType(NKikimrSchemeOp::ESchemeOpCreateIndexBuild);
        buildInfo.SerializeToProto(ss, modifyScheme.MutableInitiateIndexBuild());
    } else if (buildInfo.IsBuildColumns()) {
        modifyScheme.SetOperationType(NKikimrSchemeOp::ESchemeOpCreateColumnBuild);
        buildInfo.SerializeToProto(ss, modifyScheme.MutableInitiateColumnBuild());
    } else {
        Y_ENSURE(false, "Unknown operation kind while building CreateIndexPropose");
    }

    YDB_LOG_NOTICE("CreateIndexPropose",
        {"buildId", buildInfo.Id},
        {"state", buildInfo.State},
        {"propose", propose->Record.ShortDebugString()},
    );

    return propose;
}

THolder<TEvSchemeShard::TEvModifySchemeTransaction> DropBuildPropose(
    TSchemeShard* ss, const TIndexBuildInfo& buildInfo)
{
    Y_ENSURE(buildInfo.IsBuildVectorIndex());

    auto propose = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(ui64(buildInfo.ApplyTxId), ss->TabletID());
    propose->Record.SetFailOnExist(true);

    auto path = GetBuildPath(ss, buildInfo, buildInfo.KMeans.WriteTo(true));

    NKikimrSchemeOp::TModifyScheme& modifyScheme = *propose->Record.AddTransaction();
    modifyScheme.SetInternal(true);
    modifyScheme.SetWorkingDir(path.Parent().PathString());
    if (path.IsLocked()) {
        // because some impl tables may be not locked, do not pass lock guard for them
        // otherwise `CheckLocks` check would fail
        modifyScheme.MutableLockGuard()->SetOwnerTxId(ui64(buildInfo.LockTxId));
    }

    modifyScheme.SetOperationType(NKikimrSchemeOp::ESchemeOpDropTable);
    modifyScheme.MutableDrop()->SetName(path->Name);

    YDB_LOG_NOTICE("DropBuildPropose",
        {"buildId", buildInfo.Id},
        {"state", buildInfo.State},
        {"propose", propose->Record.ShortDebugString()},
    );

    return propose;
}

THolder<TEvSchemeShard::TEvModifySchemeTransaction> DropRebuildImplPropose(
    TSchemeShard* ss, const TIndexBuildInfo& buildInfo)
{
    Y_ENSURE(buildInfo.IsBuildVectorIndex());
    Y_ENSURE(buildInfo.IsRebuild);

    auto propose = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(ui64(buildInfo.ApplyTxId), ss->TabletID());
    // This propose contains only drop operations, so FailOnExist (relevant only for create) is irrelevant here.
    propose->Record.SetFailOnExist(false);

    auto indexPath = TPath::Init(buildInfo.TablePathId, ss).Dive(buildInfo.GetBuildIndexName());
    const TString indexPathStr = indexPath.PathString();

    auto addDropTable = [&](const TString& tableName) {
        auto path = TPath::Init(buildInfo.TablePathId, ss).Dive(buildInfo.GetBuildIndexName()).Dive(tableName);
        if (!path.IsResolved() || path.IsDeleted()) {
            return;
        }
        NKikimrSchemeOp::TModifyScheme& modifyScheme = *propose->Record.AddTransaction();
        modifyScheme.SetInternal(true);
        modifyScheme.SetWorkingDir(indexPathStr);
        if (path.IsLocked()) {
            modifyScheme.MutableLockGuard()->SetOwnerTxId(ui64(buildInfo.LockTxId));
        }
        modifyScheme.SetOperationType(NKikimrSchemeOp::ESchemeOpDropTable);
        modifyScheme.MutableDrop()->SetName(tableName);
    };

    using namespace NTableIndex::NKMeans;
    addDropTable(LevelTable);
    addDropTable(PostingTable);
    // Always attempt to drop the prefix table: it must be removed both when the rebuild
    // target is prefixed (it will be recreated) and when rebuilding a previously prefixed
    // index down to non-prefixed (it must not be left orphaned). addDropTable is a no-op
    // when the table doesn't exist, so plain non-prefixed rebuilds are unaffected.
    addDropTable(PrefixTable);

    YDB_LOG_NOTICE("DropRebuildImplPropose",
        {"buildId", buildInfo.Id},
        {"state", buildInfo.State},
        {"propose", propose->Record.ShortDebugString()},
    );

    return propose;
}

// Index impl tables inherit their base table's detailed metrics level. Gated on the feature
// flag: the base table's setting may have been persisted while the flag was on, and an
// unguarded copy would make the impl table's TCreateTable reject the whole build.
static void InheritDetailedMetricsSettings(
    const TTableInfo::TPtr& tableInfo, NKikimrSchemeOp::TTableDescription& implTableDesc)
{
    if (AppData()->FeatureFlags.GetEnableDataShardDetailedMetrics() && tableInfo->HasDetailedMetricsSettings()) {
        *implTableDesc.MutableDetailedMetricsSettings()->MutableConfigured() = tableInfo->GetDetailedMetricsSettings();
    }
}

THolder<TEvSchemeShard::TEvModifySchemeTransaction> CreateRebuildImplPropose(
    TSchemeShard* ss, const TIndexBuildInfo& buildInfo)
{
    Y_ENSURE(buildInfo.IsBuildVectorIndex());
    Y_ENSURE(buildInfo.IsRebuild);

    auto propose = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(ui64(buildInfo.ApplyTxId), ss->TabletID());
    propose->Record.SetFailOnExist(true);

    const auto& tableInfo = ss->Tables.at(buildInfo.TablePathId);
    const TString indexPathStr = TPath::Init(buildInfo.TablePathId, ss).Dive(buildInfo.GetBuildIndexName()).PathString();

    NKikimrSchemeOp::TModifyScheme indexBuildProto;
    buildInfo.SerializeToProto(ss, indexBuildProto.MutableInitiateIndexBuild());
    const auto& indexDesc = indexBuildProto.GetInitiateIndexBuild().GetIndex();
    THashSet<TString> indexDataColumns{indexDesc.GetDataColumnNames().begin(), indexDesc.GetDataColumnNames().end()};
    if (buildInfo.IndexType == NKikimrSchemeOp::EIndexTypeGlobalHnsw) {
        const auto indexColumns = NTableIndex::ExtractInfo(indexDesc);
        Y_ENSURE(!indexColumns.KeyColumns.empty());
        indexDataColumns.insert(indexColumns.KeyColumns.back());
    }

    auto addCreateTable = [&](NKikimrSchemeOp::TTableDescription&& implTableDesc) {
        InheritDetailedMetricsSettings(tableInfo, implTableDesc);

        // As in the new build, only the posting table keeps its data in the shadow
        // until the index is applied; level/prefix are written to the user table.
        const bool needShadow = implTableDesc.GetName() == NTableIndex::NKMeans::PostingTable;
        implTableDesc.MutablePartitionConfig()->SetShadowData(needShadow);
        implTableDesc.MutablePartitionConfig()->MutableCompactionPolicy()->SetKeepEraseMarkers(needShadow);

        NKikimrSchemeOp::TModifyScheme& modifyScheme = *propose->Record.AddTransaction();
        modifyScheme.SetInternal(true);
        modifyScheme.SetWorkingDir(indexPathStr);
        modifyScheme.SetOperationType(NKikimrSchemeOp::ESchemeOpInitiateBuildIndexImplTable);
        *modifyScheme.MutableCreateTable() = std::move(implTableDesc);
    };

    using namespace NTableIndex::NKMeans;
    auto level = CalcVectorKmeansTreeLevelImplTableDesc(tableInfo->PartitionConfig(), {});
    auto posting = CalcVectorKmeansTreePostingImplTableDesc(tableInfo, tableInfo->PartitionConfig(), indexDataColumns, {});
    if (buildInfo.IndexType == NKikimrSchemeOp::EIndexTypeGlobalHnsw && !buildInfo.IsBuildPrefixedVectorIndex()) {
        const auto domain = TPath::Init(buildInfo.TablePathId, ss).DomainInfo();
        ConfigureHnswPostingPartitions(tableInfo, indexDesc.GetHnswIndexDescription().GetSettings(),
            GetHnswPostingPartitionLimit(*domain, level), posting);
    }
    addCreateTable(std::move(level));
    addCreateTable(std::move(posting));
    if (buildInfo.IsBuildPrefixedVectorIndex()) {
        const auto& baseTableColumns = NTableIndex::ExtractInfo(tableInfo);
        auto indexKeys = NTableIndex::ExtractInfo(indexDesc);
        auto implTableColumns = CalcTableImplDescription(buildInfo.IndexType, baseTableColumns, indexKeys);
        const THashSet<TString> prefixColumns{indexDesc.GetKeyColumnNames().begin(), indexDesc.GetKeyColumnNames().end() - 1};

        // Create prefix table first (localSequences extracted from DefaultFromSequence by ConstructParts),
        // then the sequence under it
        addCreateTable(CalcVectorKmeansTreePrefixImplTableDesc(
            prefixColumns, tableInfo, tableInfo->PartitionConfig(), implTableColumns, {}));
        {
            NKikimrSchemeOp::TModifyScheme& modifyScheme = *propose->Record.AddTransaction();
            modifyScheme.SetInternal(true);
            modifyScheme.SetWorkingDir(indexPathStr + "/" + TString(PrefixTable));
            modifyScheme.SetOperationType(NKikimrSchemeOp::ESchemeOpCreateSequence);
            modifyScheme.MutableSequence()->SetName(TString(IdColumnSequence));
        }
    }

    YDB_LOG_NOTICE("CreateRebuildImplPropose",
        {"buildId", buildInfo.Id},
        {"state", buildInfo.State},
        {"propose", propose->Record.ShortDebugString()},
    );

    return propose;
}

THolder<TEvSchemeShard::TEvModifySchemeTransaction> CreateBuildPropose(
    TSchemeShard* ss, const TIndexBuildInfo& buildInfo)
{
    Y_ENSURE(buildInfo.IsBuildVectorIndex());

    auto propose = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(ui64(buildInfo.ApplyTxId), ss->TabletID());
    propose->Record.SetFailOnExist(true);
    propose->Record.SetOwner(ChooseAppropriateOwner(propose->Record, AppData()));

    NKikimrSchemeOp::TModifyScheme& modifyScheme = *propose->Record.AddTransaction();
    modifyScheme.SetInternal(true);

    auto path = TPath::Init(buildInfo.TablePathId, ss);
    auto maxShardsInPath = path.DomainInfo()->GetSchemeLimits().MaxShardsInPath;

    const auto& tableInfo = ss->Tables.at(path->PathId);
    NTableIndex::TTableColumns implTableColumns;
    THashSet<TString> indexDataColumns;
    {
        buildInfo.SerializeToProto(ss, modifyScheme.MutableInitiateIndexBuild());
        const auto& indexDesc = modifyScheme.GetInitiateIndexBuild().GetIndex();
        const auto& baseTableColumns = NTableIndex::ExtractInfo(tableInfo);
        auto indexKeys = NTableIndex::ExtractInfo(indexDesc);
        if (buildInfo.IsBuildPrefixedVectorIndex() && buildInfo.KMeans.Level != 1) {
            Y_ENSURE(indexKeys.KeyColumns.size() >= 2);
            indexKeys.KeyColumns.erase(indexKeys.KeyColumns.begin(), indexKeys.KeyColumns.end() - 1);
        }
        implTableColumns = CalcTableImplDescription(buildInfo.IndexType, baseTableColumns, indexKeys);
        Y_ENSURE(indexKeys.KeyColumns.size() >= 1);
        implTableColumns.Columns.emplace(indexKeys.KeyColumns.back());
        modifyScheme.ClearInitiateIndexBuild();
        indexDataColumns = THashSet<TString>(buildInfo.DataColumns.begin(), buildInfo.DataColumns.end());
        indexDataColumns.insert(indexKeys.KeyColumns.back());
    }

    using namespace NTableIndex::NKMeans;
    modifyScheme.SetWorkingDir(path.Dive(buildInfo.GetBuildIndexName()).PathString());
    modifyScheme.SetOperationType(NKikimrSchemeOp::ESchemeOpInitiateBuildIndexImplTable);
    auto& op = *modifyScheme.MutableCreateTable();
    auto suffix = buildInfo.KMeans.NextBuildSuffix();
    auto resetPartitionsSettings = [&] {
        auto& config = *op.MutablePartitionConfig();
        config.SetShadowData(false);

        auto& policy = *config.MutablePartitioningPolicy();
        policy.SetSizeToSplit(0); // disable auto split/merge
        policy.ClearFastSplitSettings();
        policy.ClearSplitByLoadSettings();

        op.ClearSplitBoundary();
        return &policy;
    };
    if (buildInfo.IsBuildPrefixedVectorIndex() && buildInfo.KMeans.Level == 1) {
        op.SetName(TString::Join(PostingTable, suffix));
        NTableIndex::FillIndexTableColumns(tableInfo->Columns, implTableColumns.Keys, implTableColumns.Columns, op);
        // This temporary table uses the domain default and has only the implicit default family.
        auto& config = *op.MutablePartitionConfig();
        AppData()->DomainsInfo->GetDefaultUserTablePolicy()->Serialize(*config.MutableCompactionPolicy());
        NTableIndex::FilterIndexTableTierIds(config);
        auto& policy = *resetPartitionsSettings();
        // Prevent merging partitions
        policy.SetMinPartitionsCount(maxShardsInPath);
        policy.SetMaxPartitionsCount(0);

        InheritDetailedMetricsSettings(tableInfo, op);

        YDB_LOG_NOTICE("CreateBuildPropose",
            {"buildId", buildInfo.Id},
            {"state", buildInfo.State},
            {"propose", propose->Record.ShortDebugString()},
        );

        return propose;
    }

    // FIXME: Do first scan with overlap directly into the next level, but this will require the third variant
    // of Local / Reshuffle scans - one which outputs rows with the Foreign flag, but without Distance
    if (buildInfo.KMeans.OverlapClusters > 1 && buildInfo.KMeans.Levels > 1 && buildInfo.KMeans.State != TIndexBuildInfo::TKMeans::Filter) {
        // When OverlapClusters is active, first build table for each level contains 2 additional columns: __ydb_distance and __ydb_foreign,
        // and its primary key has different order - original table's primary key comes first and the cluster ID comes next
        if (buildInfo.KMeans.Level >= buildInfo.KMeans.Levels
                && buildInfo.IndexType != NKikimrSchemeOp::EIndexTypeGlobalHnsw) {
            indexDataColumns = THashSet<TString>(buildInfo.DataColumns.begin(), buildInfo.DataColumns.end());
        }
        op = NTableIndex::CalcVectorKmeansTreeBuildOverlapTableDesc(tableInfo, tableInfo->PartitionConfig(), indexDataColumns, {}, suffix);
        // Prevent merging partitions
        auto& policy = *resetPartitionsSettings();
        policy.SetMinPartitionsCount(maxShardsInPath);
        policy.SetMaxPartitionsCount(0);
        // This also means that we can directly copy split boundaries from the main table!
        const auto& tableInfo = ss->Tables.at(buildInfo.TablePathId);
        size_t parts = tableInfo->GetPartitions().size();
        for (const auto* x: tableInfo->GetPartitions()) {
            if (--parts > 0) {
                op.AddSplitBoundary()->SetSerializedKeyPrefix(x->EndOfRange);
            }
        }
        InheritDetailedMetricsSettings(tableInfo, op);
        YDB_LOG_NOTICE("CreateBuildPropose",
            {"buildId", buildInfo.Id},
            {"state", buildInfo.State},
            {"propose", propose->Record.ShortDebugString()},
        );
        return propose;
    }

    op = NTableIndex::CalcVectorKmeansTreePostingImplTableDesc(tableInfo, tableInfo->PartitionConfig(), indexDataColumns, {}, suffix,
        buildInfo.KMeans.OverlapClusters > 1 && buildInfo.KMeans.Levels > 1);
    const auto [count, parts, step] = ComputeKMeansBoundaries(*tableInfo, buildInfo, maxShardsInPath);

    auto& policy = *resetPartitionsSettings();
    YDB_LOG_DEBUG("Create build table boundaries for table",
        {"buildId", buildInfo.Id},
        {"table", suffix},
        {"count", count},
        {"parts", parts},
        {"step", step},
        {"buildInfo", buildInfo.DebugString()},
    );
    if (parts > 1) {
        const auto from = buildInfo.KMeans.ChildBegin;
        for (auto i = from + step, e = from + count; i < e; i += step) {
            YDB_LOG_DEBUG("Create build table boundary value for table",
                {"buildId", buildInfo.Id},
                {"table", suffix},
                {"value", i},
            );
            auto cell = TCell::Make(i);
            op.AddSplitBoundary()->SetSerializedKeyPrefix(TSerializedCellVec::Serialize({&cell, 1}));
        }
        // Prevent merging partitions
        policy.SetMinPartitionsCount(maxShardsInPath);
        policy.SetMaxPartitionsCount(0);
    }

    InheritDetailedMetricsSettings(tableInfo, op);

    YDB_LOG_NOTICE("CreateBuildPropose",
        {"buildId", buildInfo.Id},
        {"state", buildInfo.State},
        {"propose", propose->Record.ShortDebugString()},
    );

    return propose;
}

THolder<TEvSchemeShard::TEvModifySchemeTransaction> CreateBuildSequencePropose(
    TSchemeShard* ss, const TIndexBuildInfo& buildInfo)
{
    Y_ENSURE(buildInfo.IsBuildColumns(), "Unknown operation kind while building CreateBuildSequencePropose");
    Y_ENSURE(buildInfo.HasFromSequenceBuildColumn());

    auto propose = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(ui64(buildInfo.CreateBuildSequenceTxId), ss->TabletID());

    auto tablePath = TPath::Init(buildInfo.TablePathId, ss);

    for (const auto& colInfo : buildInfo.BuildColumns) {
        if (!colInfo.IsFromSequence()) {
            continue;
        }
        // DefaultFromSequence holds only the sequence leaf name; the sequence lives under the table.
        auto& modifyScheme = *propose->Record.AddTransaction();
        modifyScheme.SetOperationType(NKikimrSchemeOp::ESchemeOpCreateSequence);
        modifyScheme.SetInternal(true);
        modifyScheme.MutableLockGuard()->SetOwnerTxId(ui64(buildInfo.LockTxId));
        modifyScheme.SetWorkingDir(tablePath.PathString());
        auto seq = modifyScheme.MutableSequence();
        seq->SetName(colInfo.DefaultFromSequence);
    }

    YDB_LOG_NOTICE("CreateBuildSequencePropose",
        {"buildId", buildInfo.Id},
        {"state", buildInfo.State},
        {"propose", propose->Record.ShortDebugString()},
    );

    return propose;
}

bool CheckSequences(TSchemeShard* ss, const TIndexBuildInfo& buildInfo, bool shouldExist) {
    for (const auto& col : buildInfo.BuildColumns) {
        if (col.IsFromSequence()) {
            auto seqPath = TPath::Init(buildInfo.TablePathId, ss).Dive(col.DefaultFromSequence);
            if (shouldExist != (seqPath.IsResolved() && !seqPath.IsDeleted())) {
                return false;
            }
        }
    }
    return true;
}

static void AddDropSequencePropose(TSchemeShard* ss, const TIndexBuildInfo& buildInfo,
    TEvSchemeShard::TEvModifySchemeTransaction& propose)
{
    auto tablePath = TPath::Init(buildInfo.TablePathId, ss);

    for (const auto& colInfo : buildInfo.BuildColumns) {
        if (!colInfo.IsFromSequence()) {
            continue;
        }
        auto seqPath = TPath::Init(buildInfo.TablePathId, ss).Dive(colInfo.DefaultFromSequence);
        if (!seqPath.IsResolved() || seqPath.IsDeleted()) {
            continue;
        }
        // Drop the old sequence if it's left from a failed build attempt
        auto& drop = *propose.Record.AddTransaction();
        drop.SetOperationType(NKikimrSchemeOp::ESchemeOpDropSequence);
        drop.SetInternal(true);
        drop.MutableLockGuard()->SetOwnerTxId(ui64(buildInfo.LockTxId));
        drop.SetWorkingDir(tablePath.PathString());
        drop.MutableDrop()->SetName(colInfo.DefaultFromSequence);
    }
}

THolder<TEvSchemeShard::TEvModifySchemeTransaction> CreateDropSequencePropose(
    TSchemeShard* ss, const TIndexBuildInfo& buildInfo)
{
    Y_ENSURE(buildInfo.IsBuildColumns(), "Unknown operation kind while building CreateDropSequencePropose");
    Y_ENSURE(buildInfo.HasFromSequenceBuildColumn());

    auto propose = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(ui64(buildInfo.CreateBuildSequenceTxId), ss->TabletID());
    AddDropSequencePropose(ss, buildInfo, *propose);

    YDB_LOG_NOTICE("CreateDropSequencePropose",
        {"buildId", buildInfo.Id},
        {"state", buildInfo.State},
        {"propose", propose->Record.ShortDebugString()},
    );

    return propose;
}

THolder<TEvSchemeShard::TEvModifySchemeTransaction> CreateBuildFulltextPropose(
    TSchemeShard* ss, const TIndexBuildInfo& buildInfo)
{
    Y_ENSURE(buildInfo.IsBuildFulltextCompact());

    auto propose = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(ui64(buildInfo.ApplyTxId), ss->TabletID());
    propose->Record.SetFailOnExist(true);
    NKikimrSchemeOp::TModifyScheme& modifyScheme = *propose->Record.AddTransaction();
    modifyScheme.SetInternal(true);

    auto path = TPath::Init(buildInfo.TablePathId, ss);
    const auto& tableInfo = ss->Tables.at(path->PathId);

    modifyScheme.SetWorkingDir(path.Dive(buildInfo.GetBuildIndexName()).PathString());
    modifyScheme.SetOperationType(NKikimrSchemeOp::ESchemeOpInitiateBuildIndexImplTable);
    auto& op = *modifyScheme.MutableCreateTable();

    // Fulltext index columns are [prefix..., text]; all but the last are prefix key columns.
    TVector<TString> prefixColumns;
    if (buildInfo.IndexColumns.size() > 1) {
        prefixColumns.assign(buildInfo.IndexColumns.begin(), buildInfo.IndexColumns.end() - 1);
    }

    op = CalcFulltextCompactImplTableDesc(tableInfo, tableInfo->PartitionConfig(),
        NKikimrSchemeOp::TTableDescription(),
        std::get_if<NKikimrSchemeOp::TFulltextIndexDescription>(&buildInfo.SpecializedIndexDescription),
        buildInfo.IndexType, prefixColumns, true);

    // Set a low SizeToSplit so the build table quickly ramps up shard count during data upload.
    auto& policy = *op.MutablePartitionConfig()->MutablePartitioningPolicy();
    policy.SetSizeToSplit(100*1024*1024);
    const auto maxShardsInPath = path.DomainInfo()->GetSchemeLimits().MaxShardsInPath;
    ui32 fulltextShards = tableInfo->GetPartitionStore().size();
    if (fulltextShards < buildInfo.MaxInProgressShards) {
        fulltextShards = buildInfo.MaxInProgressShards;
    }
    if (fulltextShards > maxShardsInPath) {
        fulltextShards = maxShardsInPath;
    }
    policy.SetMinPartitionsCount(fulltextShards);
    policy.SetMaxPartitionsCount(fulltextShards);

    op.SetName(TString::Join(NTableIndex::ImplTable, NTableIndex::NKMeans::BuildSuffix0));

    InheritDetailedMetricsSettings(tableInfo, op);

    YDB_LOG_NOTICE("CreateBuildPropose",
        {"buildId", buildInfo.Id},
        {"state", buildInfo.State},
        {"propose", propose->Record.ShortDebugString()},
    );

    return propose;
}

// Creates the transient "row-id source" table for a compact rowid-mode build: the main table re-keyed
// by the dense seq, holding the indexed text + data columns. Dropped on apply (IsBuildImplTable).
THolder<TEvSchemeShard::TEvModifySchemeTransaction> CreateBuildFulltextRowIdSrcPropose(
    TSchemeShard* ss, const TIndexBuildInfo& buildInfo)
{
    Y_ENSURE(buildInfo.IsBuildFulltextCompactRowId());

    auto propose = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(ui64(buildInfo.ApplyTxId), ss->TabletID());
    propose->Record.SetFailOnExist(true);
    NKikimrSchemeOp::TModifyScheme& modifyScheme = *propose->Record.AddTransaction();
    modifyScheme.SetInternal(true);

    auto path = TPath::Init(buildInfo.TablePathId, ss);
    const auto& tableInfo = ss->Tables.at(path->PathId);

    modifyScheme.SetWorkingDir(path.Dive(buildInfo.GetBuildIndexName()).PathString());
    modifyScheme.SetOperationType(NKikimrSchemeOp::ESchemeOpInitiateBuildIndexImplTable);
    auto& op = *modifyScheme.MutableCreateTable();

    THashSet<TString> dataColumns(buildInfo.DataColumns.begin(), buildInfo.DataColumns.end());
    // Index columns are [prefix..., text]; the indexed text/JSON column is the last one. JSON builds carry
    // no fulltext settings, so the column name must be taken from here rather than the index description.
    Y_ENSURE(!buildInfo.IndexColumns.empty());
    op = CalcFulltextRowIdSrcImplTableDesc(tableInfo, tableInfo->PartitionConfig(),
        dataColumns, buildInfo.IndexColumns, NKikimrSchemeOp::TTableDescription(),
        std::get<NKikimrSchemeOp::TFulltextIndexDescription>(buildInfo.SpecializedIndexDescription));
    const auto maxShardsInPath = path.DomainInfo()->GetSchemeLimits().MaxShardsInPath;
    ui32 fulltextShards = tableInfo->GetPartitionStore().size();
    if (fulltextShards < buildInfo.MaxInProgressShards) {
        fulltextShards = buildInfo.MaxInProgressShards;
    }
    if (fulltextShards > maxShardsInPath) {
        fulltextShards = maxShardsInPath;
    }
    // rowid is bitreverse-sequential, so it uses the whole uint64 range, so we can use uniform partitioning
    op.SetUniformPartitionsCount(fulltextShards);
    auto& policy = *op.MutablePartitionConfig()->MutablePartitioningPolicy();
    policy.SetMinPartitionsCount(fulltextShards);
    policy.SetMaxPartitionsCount(fulltextShards);

    op.SetName(TString::Join(NTableIndex::ImplTable, NTableIndex::NFulltext::RowIdSrcBuildSuffix));

    InheritDetailedMetricsSettings(tableInfo, op);

    YDB_LOG_NOTICE("CreateBuildFulltextRowIdSrcPropose",
        {"buildId", buildInfo.Id},
        {"state", buildInfo.State},
        {"propose", propose->Record.ShortDebugString()},
    );

    return propose;
}

// Copy compact fulltext index table partition boundaries from the 0build table
THolder<TEvSchemeShard::TEvModifySchemeTransaction> AlterIndexPartitioningPropose(
    TSchemeShard* ss, const TIndexBuildInfo& buildInfo)
{
    Y_ENSURE(buildInfo.IsBuildFulltextCompact(), "Unknown operation kind while building AlterIndexPartitioningPropose");

    auto implPath = GetBuildPath(ss, buildInfo, NTableIndex::ImplTable);
    TTableInfo::TPtr implTable = ss->Tables.at(implPath->PathId);
    auto buildPath = GetBuildPath(ss, buildInfo, TString::Join(NTableIndex::ImplTable, NTableIndex::NKMeans::BuildSuffix0));
    TTableInfo::TPtr buildTable = ss->Tables.at(buildPath->PathId);

    if (implTable->GetPartitions().size() > 1 ||
        buildTable->GetPartitions().size() <= 1) {
        return nullptr;
    }

    auto implShardIdx = implTable->GetPartitions()[0]->ShardIdx;
    auto implTabletId = ss->ShardInfos.at(implShardIdx).TabletID;

    if (!implTable->GetStats().PartitionStats.contains(implShardIdx) ||
        implTable->GetStats().PartitionStats.at(implShardIdx).ShardState != NKikimrTxDataShard::Ready) {
        // implTable shard is not Ready - the index is likely so small that
        // the datashard didn't even have time to report its first PeriodicTableStats
        // just skip pre-sharding in this case too
        return nullptr;
    }

    auto propose = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(ui64(buildInfo.ApplyTxId), ss->TabletID());
    propose->Record.SetFailOnExist(true);

    NKikimrSchemeOp::TModifyScheme& modifyScheme = *propose->Record.AddTransaction();

    modifyScheme.SetOperationType(NKikimrSchemeOp::ESchemeOpSplitMergeTablePartitions);
    modifyScheme.SetInternal(true);

    auto& splitMerge = *modifyScheme.MutableSplitMergeTablePartitions();
    splitMerge.SetTablePath(implPath.PathString());
    splitMerge.AddSourceTabletId(ui64(implTabletId));

    const auto& parts = buildTable->GetPartitions();
    for (size_t i = 0; i < parts.size() - 1; i++) {
        splitMerge.AddSplitBoundary()->SetSerializedKeyPrefix(parts[i]->EndOfRange);
    }

    YDB_LOG_NOTICE("AlterIndexPartitioningPropose",
        {"buildId", buildInfo.Id},
        {"propose", propose->Record.ShortDebugString()},
    );
    return propose;
}

THolder<TEvSchemeShard::TEvModifySchemeTransaction> AlterMainTablePropose(
    TSchemeShard* ss, const TIndexBuildInfo& buildInfo)
{
    Y_ENSURE(buildInfo.IsBuildColumns(), "Unknown operation kind while building AlterMainTablePropose");

    auto propose = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(ui64(buildInfo.AlterMainTableTxId), ss->TabletID());
    propose->Record.SetFailOnExist(true);

    auto modifyScheme = AlterMainTableTemplate(ss, buildInfo);

    for (const auto& colInfo : buildInfo.BuildColumns) {
        Y_ENSURE(colInfo.FillAlterColumnDescription(*modifyScheme.MutableAlterTable()->AddColumns()),
            "failed to extract column type info");
    }

    *propose->Record.AddTransaction() = modifyScheme;

    YDB_LOG_NOTICE("AlterMainTablePropose",
        {"buildId", buildInfo.Id},
        {"propose", propose->Record.ShortDebugString()},
    );

    return propose;
}

THolder<TEvSchemeShard::TEvModifySchemeTransaction> PrepareValidationPropose(
    TSchemeShard* ss, const TIndexBuildInfo& buildInfo)
{
    Y_ENSURE(buildInfo.BuildKind == TIndexBuildInfo::EBuildKind::BuildSecondaryUniqueIndex, "Unknown operation kind while building PrepareValidationPropose");

    auto propose = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(ui64(buildInfo.ApplyTxId), ss->TabletID());
    propose->Record.SetFailOnExist(true);

    auto path = TPath::Init(buildInfo.TablePathId, ss);

    NKikimrSchemeOp::TModifyScheme& modifyScheme = *propose->Record.AddTransaction();
    modifyScheme.SetOperationType(NKikimrSchemeOp::ESchemeOpPrepareIndexValidation);
    modifyScheme.SetInternal(true);
    modifyScheme.SetWorkingDir(path.Dive(buildInfo.GetBuildIndexName()).PathString());
    modifyScheme.MutableLockGuard()->SetOwnerTxId(ui64(buildInfo.LockTxId));
    modifyScheme.MutablePrepareIndexValidation()->SetTableName(NTableIndex::ImplTable);

    YDB_LOG_NOTICE("PrepareValidationPropose",
        {"buildId", buildInfo.Id},
        {"state", buildInfo.State},
        {"propose", propose->Record.ShortDebugString()},
    );

    return propose;
}

THolder<TEvSchemeShard::TEvModifySchemeTransaction> PrepareVectorIndexPropose(
    TSchemeShard* ss, const TIndexBuildInfo& buildInfo)
{
    Y_ENSURE(buildInfo.IsBuildVectorIndex());

    auto propose = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(ui64(buildInfo.ApplyTxId), ss->TabletID());
    propose->Record.SetFailOnExist(true);

    NKikimrSchemeOp::TModifyScheme& modifyScheme = *propose->Record.AddTransaction();
    modifyScheme.SetOperationType(NKikimrSchemeOp::ESchemeOpPrepareVectorIndex);
    modifyScheme.SetInternal(true);
    modifyScheme.SetWorkingDir(TPath::Init(buildInfo.TablePathId, ss).PathString());
    modifyScheme.MutableLockGuard()->SetOwnerTxId(ui64(buildInfo.LockTxId));

    auto& prepare = *modifyScheme.MutablePrepareVectorIndex();
    prepare.SetIndexName(buildInfo.GetBuildIndexName());
    if (const auto* settings = buildInfo.TryGetVectorSettings()) {
        // Publish autodetected settings - updates in WriteOnly require correct settings.
        *prepare.MutableVectorIndexKmeansTreeDescription()->MutableSettings() = *settings;
    }

    YDB_LOG_NOTICE("PrepareVectorIndexPropose",
        {"buildId", buildInfo.Id},
        {"state", buildInfo.State},
        {"propose", propose->Record.ShortDebugString()},
    );

    return propose;
}

static bool RebuiltIndexHasCdcStream(TSchemeShard* ss, const TIndexBuildInfo& buildInfo) {
    const auto indexPath = TPath::Init(buildInfo.TablePathId, ss).Dive(buildInfo.IndexName);
    return indexPath.IsResolved() && !indexPath.IsDeleted() && NCdcStreamAtTable::HasCdcStreamOnImplTables(indexPath);
}

THolder<TEvSchemeShard::TEvModifySchemeTransaction> ApplyPropose(
    TSchemeShard* ss, const TIndexBuildInfo& buildInfo)
{
    auto propose = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(ui64(buildInfo.ApplyTxId), ss->TabletID());
    propose->Record.SetFailOnExist(true);

    if (buildInfo.SubState == TIndexBuildInfo::ESubState::RebuildReplacing) {
        auto& modifyScheme = *propose->Record.AddTransaction();
        modifyScheme.SetOperationType(NKikimrSchemeOp::ESchemeOpMoveIndex);
        modifyScheme.SetInternal(true);
        modifyScheme.SetWorkingDir(TPath::Init(buildInfo.DomainPathId, ss).PathString());
        modifyScheme.MutableLockGuard()->SetOwnerTxId(ui64(buildInfo.LockTxId));
        auto& move = *modifyScheme.MutableMoveIndex();
        move.SetTablePath(TPath::Init(buildInfo.TablePathId, ss).PathString());
        move.SetSrcPath(buildInfo.RebuildIndexName);
        move.SetDstPath(buildInfo.IndexName);
        move.SetAllowOverwrite(true);
        return propose;
    }

    NKikimrSchemeOp::TModifyScheme& modifyScheme = *propose->Record.AddTransaction();
    modifyScheme.SetOperationType(NKikimrSchemeOp::ESchemeOpApplyIndexBuild);
    modifyScheme.SetInternal(true);
    modifyScheme.SetWorkingDir(TPath::Init(buildInfo.DomainPathId, ss).PathString());
    modifyScheme.MutableLockGuard()->SetOwnerTxId(ui64(buildInfo.LockTxId));

    auto& indexBuild = *modifyScheme.MutableApplyIndexBuild();
    indexBuild.SetTablePath(TPath::Init(buildInfo.TablePathId, ss).PathString());

    if (buildInfo.IsBuildIndex()) {
        indexBuild.SetIndexName(buildInfo.GetBuildIndexName());
    }

    indexBuild.SetSnapshotTxId(ui64(buildInfo.InitiateTxId));
    indexBuild.SetBuildIndexId(ui64(buildInfo.Id));

    if (buildInfo.IsBuildVectorIndex()) {
        if (const auto* settings = buildInfo.TryGetVectorSettings()) {
            *indexBuild.MutableVectorIndexKmeansTreeDescription()->MutableSettings() = *settings;
        }
    }

    YDB_LOG_NOTICE("ApplyPropose",
        {"buildId", buildInfo.Id},
        {"state", buildInfo.State},
        {"propose", propose->Record.ShortDebugString()},
    );

    return propose;
}

THolder<TEvSchemeShard::TEvModifySchemeTransaction> CancelPropose(
    TSchemeShard* ss, const TIndexBuildInfo& buildInfo)
{
    auto propose = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(ui64(buildInfo.ApplyTxId), ss->TabletID());
    propose->Record.SetFailOnExist(true);

    if (buildInfo.SubState == TIndexBuildInfo::ESubState::RebuildReplacing) {
        // The build snapshot has already been finalized. Only the replacement index remains.
        auto table = TPath::Init(buildInfo.TablePathId, ss);
        auto& modifyScheme = *propose->Record.AddTransaction();
        modifyScheme.SetOperationType(NKikimrSchemeOp::ESchemeOpDropIndex);
        modifyScheme.SetInternal(true);
        modifyScheme.SetWorkingDir(table.Parent().PathString());
        modifyScheme.MutableLockGuard()->SetOwnerTxId(ui64(buildInfo.LockTxId));
        auto& drop = *modifyScheme.MutableDropIndex();
        drop.SetTableName(table.LeafName());
        drop.SetIndexName(buildInfo.RebuildIndexName);
        return propose;
    }

    NKikimrSchemeOp::TModifyScheme& modifyScheme = *propose->Record.AddTransaction();
    modifyScheme.SetOperationType(NKikimrSchemeOp::ESchemeOpCancelIndexBuild);
    modifyScheme.SetInternal(true);
    modifyScheme.SetWorkingDir(TPath::Init(buildInfo.DomainPathId, ss).PathString());
    modifyScheme.MutableLockGuard()->SetOwnerTxId(ui64(buildInfo.LockTxId));

    auto& indexBuild = *modifyScheme.MutableCancelIndexBuild();
    indexBuild.SetTablePath(TPath::Init(buildInfo.TablePathId, ss).PathString());
    indexBuild.SetIndexName(buildInfo.GetBuildIndexName());
    indexBuild.SetSnapshotTxId(ui64(buildInfo.InitiateTxId));
    indexBuild.SetBuildIndexId(ui64(buildInfo.Id));

    YDB_LOG_NOTICE("CancelPropose",
        {"buildId", buildInfo.Id},
        {"state", buildInfo.State},
        {"propose", propose->Record.ShortDebugString()},
    );

    return propose;
}

THolder<TEvSchemeShard::TEvModifySchemeTransaction> DropColumnsPropose(
    TSchemeShard* ss, const TIndexBuildInfo& buildInfo)
{
    auto propose = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(ui64(buildInfo.DropColumnsTxId), ss->TabletID());
    propose->Record.SetFailOnExist(true);

    NKikimrSchemeOp::TModifyScheme& modifyScheme = *propose->Record.AddTransaction();
    modifyScheme.SetOperationType(NKikimrSchemeOp::ESchemeOpDropColumnBuild);
    modifyScheme.SetInternal(true);
    modifyScheme.SetWorkingDir(TPath::Init(buildInfo.DomainPathId, ss).PathString());
    modifyScheme.MutableLockGuard()->SetOwnerTxId(ui64(buildInfo.LockTxId));

    auto* columnBuild = modifyScheme.MutableDropColumnBuild();
    columnBuild->SetSnapshotTxId(ui64(buildInfo.InitiateTxId));
    columnBuild->SetBuildIndexId(ui64(buildInfo.Id));
    buildInfo.SerializeToProto(ss, columnBuild->MutableSettings());

    AddDropSequencePropose(ss, buildInfo, *propose);

    YDB_LOG_NOTICE("DropColumnsPropose",
        {"buildId", buildInfo.Id},
        {"state", buildInfo.State},
        {"propose", propose->Record.ShortDebugString()},
    );

    return propose;
}

THolder<TEvSchemeShard::TEvModifySchemeTransaction> AlterSequencePropose(
    TSchemeShard* ss, const TIndexBuildInfo& buildInfo)
{
    Y_ENSURE(buildInfo.IsBuildPrefixedVectorIndex(), "Unknown operation kind while building AlterSequencePropose");

    auto propose = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(ui64(buildInfo.ApplyTxId), ss->TabletID());

    NKikimrSchemeOp::TModifyScheme& modifyScheme = *propose->Record.AddTransaction();
    modifyScheme.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterSequence);
    modifyScheme.SetInternal(true);

    auto path = TPath::Init(buildInfo.TablePathId, ss);
    path.Dive(buildInfo.GetBuildIndexName());
    path.Dive(NTableIndex::NKMeans::PrefixTable);
    modifyScheme.SetWorkingDir(path.PathString());

    // about 2 * TableSize per each prefix, see PrefixIndexDone and SendPrefixKMeansRequest()
    ui64 minValue = NTableIndex::NKMeans::SetPostingParentFlag(buildInfo.KMeans.ChildBegin + (2 * buildInfo.KMeans.TableSize) * buildInfo.Shards.size());

    auto seq = modifyScheme.MutableSequence();
    seq->SetName(NTableIndex::NKMeans::IdColumnSequence);
    seq->SetMinValue(-0x7FFFFFFFFFFFFFFF);
    seq->SetMaxValue(-1);
    seq->SetStartValue(minValue);
    seq->SetRestart(true);

    YDB_LOG_NOTICE("AlterSequencePropose",
        {"buildId", buildInfo.Id},
        {"state", buildInfo.State},
        {"propose", propose->Record.ShortDebugString()},
    );

    return propose;
}

using namespace NTabletFlatExecutor;

struct TSchemeShard::TIndexBuilder::TTxProgress: public TSchemeShard::TIndexBuilder::TTxBase {
private:
    TMap<TTabletId, THolder<IEventBase>> ToTabletSend;
    TActorId HnswProbeReplyTo;
    bool CloseHnswPipes = false;
    bool ScheduleHnswProgress = false;
    THolder<TEvPrivate::TEvProgressGeneratedCleanup> CleanupWakeup;
    TDuration CleanupDelay;

    bool WaitForHnswBuilds(TIndexBuildInfo& buildInfo, TTransactionContext& txc, const TActorContext& ctx) {
        const auto* vector = std::get_if<NKikimrSchemeOp::THnswIndexDescription>(
            &buildInfo.SpecializedIndexDescription);
        if (buildInfo.IndexType != NKikimrSchemeOp::EIndexTypeGlobalHnsw || !vector
                || vector->GetSettings().settings().vector_type() != Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT) {
            return false;
        }
        // The apply transaction has released the impl-table schema operation,
        // so its size splits may proceed. Keep the main-table build lock until
        // the current posting partitions have finished their graph work.
        const auto posting = TPath::Init(buildInfo.TablePathId, Self)
            .Child(buildInfo.IndexName).Child(NTableIndex::NKMeans::PostingTable);
        if (!posting.IsResolved() || posting.IsDeleted() || !Self->Tables.contains(posting->PathId)) {
            // Schema locks normally prevent this, but recovery must not crash
            // on a path that has disappeared. The published index is optional
            // cache work's only owner, so there is nothing left to wait for.
            CloseHnswPipes = true;
            return false;
        }
        if (!buildInfo.HnswWaitStartedAt) {
            buildInfo.HnswWaitStartedAt = ctx.Now();
            NIceDb::TNiceDb db(txc.DB);
            db.Table<Schema::IndexBuild>().Key(buildInfo.Id).Update(
                NIceDb::TUpdate<Schema::IndexBuild::HnswWaitStartedAt>(buildInfo.HnswWaitStartedAt.MicroSeconds()));
        }
        const auto timeout = TDuration::Seconds(AppData()->SchemeShardConfig.GetHnswIndexBuildWaitTimeoutSeconds());
        const bool finishWithFallback = !AppData()->FeatureFlags.GetEnableHnswIndex() || ctx.Now() >= buildInfo.HnswWaitStartedAt + timeout;
        const auto table = Self->Tables.at(posting->PathId);
        THashSet<ui64> tablets;
        for (const auto* partition : table->GetPartitions()) {
            tablets.insert(ui64(Self->ShardInfos.at(partition->ShardIdx).TabletID));
        }
        const bool samePartitions = buildInfo.HnswPostingPathId == posting->PathId
            && buildInfo.HnswProbeTablets == tablets;
        const bool allReplied = samePartitions && !tablets.empty()
            && buildInfo.HnswBuildStatuses.size() == tablets.size();
        bool topologyReady = allReplied && table->GetSplitOpsInFlight().empty() && !posting.IsUnderOperation();
        bool partitionsReady = topologyReady;
        for (const auto& [_, status] : buildInfo.HnswBuildStatuses) {
            topologyReady &= status.ShardReady;
            partitionsReady &= status.ShardReady && status.StatisticsReady;
        }
        using EPhase = TIndexBuildInfo::EHnswPhase;
        bool phaseChanged = false;
        auto changePhase = [&](EPhase phase) {
            buildInfo.HnswPhase = phase;
            NIceDb::TNiceDb db(txc.DB);
            db.Table<Schema::IndexBuild>().Key(buildInfo.Id).Update(
                NIceDb::TUpdate<Schema::IndexBuild::HnswPhase>(ui32(phase)));
            YDB_LOG_NOTICE("HNSW build phase changed", {"buildId", buildInfo.Id},
                {"phase", ui32(phase)}, {"partitions", tablets.size()},
                {"elapsed", ctx.Now() - buildInfo.HnswWaitStartedAt});
            buildInfo.HnswBuildStatuses.clear();
            phaseChanged = true;
        };
        // Once planned partitions are authorized, writes may keep statistics
        // changing. Wait for graphs and known topology work, not a quiet table.
        bool finished = topologyReady;
        bool released = topologyReady;
        for (const auto& [_, status] : buildInfo.HnswBuildStatuses) {
            finished &= status.Finished && !status.Building;
            released &= status.Released;
        }
        if (finishWithFallback) {
            YDB_LOG_NOTICE((AppData()->FeatureFlags.GetEnableHnswIndex()
                ? "HNSW readiness wait expired; completing with scan fallback"
                : "HNSW disabled; completing with scan fallback"), {"buildId", buildInfo.Id});
            // Best-effort release; the persisted shard deadline also releases
            // an unavailable tablet when it eventually recovers.
        } else if (buildInfo.HnswPhase == EPhase::Releasing && released && finished) {
            CloseHnswPipes = true;
            return false;
        } else if (!samePartitions && buildInfo.HnswPhase != EPhase::Partitioning) {
            changePhase(EPhase::Partitioning);
        } else if (buildInfo.HnswPhase == EPhase::Partitioning && partitionsReady) {
            changePhase(EPhase::Building);
        } else if (buildInfo.HnswPhase == EPhase::Building && finished) {
            for (const auto& [tabletId, status] : buildInfo.HnswBuildStatuses) {
                if (!status.FallbackReason.empty()) {
                    YDB_LOG_NOTICE("HNSW shard completed with scan fallback", {"buildId", buildInfo.Id},
                        {"tabletId", tabletId}, {"reason", status.FallbackReason});
                }
            }
            changePhase(EPhase::Releasing);
        } else if (buildInfo.HnswPhase != EPhase::Partitioning && allReplied && !topologyReady) {
            // New topology work needs another planning pass. Split children
            // inherit the deferred schema, not the parent's authorization.
            changePhase(EPhase::Partitioning);
        }

        // Re-probe after every partitioning change, and retry missing replies.
        // Rounds prevent a delayed response from a preceding probe from making
        // a replacement shard look ready. Only the round is persisted.
        const bool newRound = finishWithFallback || phaseChanged || !samePartitions || allReplied || !buildInfo.HnswProbeRound;
        if (newRound) {
            CloseHnswPipes = !samePartitions;
            buildInfo.HnswPostingPathId = posting->PathId;
            buildInfo.HnswProbeTablets = std::move(tablets);
            buildInfo.HnswBuildStatuses.clear();
            ++buildInfo.HnswProbeRound;
            NIceDb::TNiceDb db(txc.DB);
            db.Table<Schema::IndexBuild>().Key(buildInfo.Id).Update(
                NIceDb::TUpdate<Schema::IndexBuild::HnswProbeRound>(buildInfo.HnswProbeRound));
            Self->ClearHnswProbeAlias(buildInfo);
            if (!finishWithFallback) {
                // Older DataShards reply to the sender without echoing the build id, round or cookie.
                buildInfo.HnswProbeReplyTo = Self->RegisterAlias();
                Self->HnswProbeAliases.emplace(buildInfo.HnswProbeReplyTo, BuildId);
            }
        }
        if (newRound || ctx.Now() >= buildInfo.HnswProbeSentAt + TDuration::Seconds(10)) {
            HnswProbeReplyTo = buildInfo.HnswProbeReplyTo;
            buildInfo.HnswProbeSentAt = ctx.Now();
            for (ui64 tabletId : buildInfo.HnswProbeTablets) {
                if (buildInfo.HnswBuildStatuses.contains(tabletId)) {
                    continue;
                }
                auto request = MakeHolder<TEvDataShard::TEvGetTableStats>(ui64(posting->PathId.LocalPathId));
                request->Record.SetHnswIndexBuildId(ui64(BuildId));
                request->Record.SetHnswProbeRound(buildInfo.HnswProbeRound);
                request->Record.SetHnswStartBuild(!finishWithFallback && buildInfo.HnswPhase == EPhase::Building
                    && table->GetSplitOpsInFlight().empty() && !posting.IsUnderOperation());
                request->Record.SetHnswReleaseBuild(finishWithFallback || buildInfo.HnswPhase == EPhase::Releasing);
                ToTabletSend.emplace(TTabletId(tabletId), std::move(request));
            }
        }
        if (finishWithFallback) {
            CloseHnswPipes = true;
            return false;
        }
        if (!buildInfo.HnswProgressScheduled) {
            buildInfo.HnswProgressScheduled = true;
            ScheduleHnswProgress = true;
        }
        return true;
    }

    template <bool WithSnapshot = true, typename TRequest>
    TTabletId FillScanRequestCommon(TRequest& request, TShardIdx shardIdx, TIndexBuildInfo& buildInfo) {
        TTabletId shardId = Self->ShardInfos.at(shardIdx).TabletID;
        request.SetTabletId(ui64(shardId));

        if constexpr (WithSnapshot) {
            if (buildInfo.SnapshotTxId && !buildInfo.IsBuildGeneratedColumn()) {
                Y_ENSURE(buildInfo.SnapshotStep);
                request.SetSnapshotTxId(ui64(buildInfo.SnapshotTxId));
                request.SetSnapshotStep(ui64(buildInfo.SnapshotStep));
            }
        }

        auto& shardStatus = buildInfo.Shards.at(shardIdx);
        if constexpr (requires { request.MutableKeyRange(); }) {
            if (shardStatus.LastKeyAck) {
                TSerializedTableRange range = TSerializedTableRange(shardStatus.LastKeyAck, "", false, false);
                range.Serialize(*request.MutableKeyRange());
            } else if (buildInfo.KMeans.Parent == 0) {
                shardStatus.Range.Serialize(*request.MutableKeyRange());
            }
        }

        if constexpr (requires { request.MutableScanSettings(); }) {
            auto& settings = *request.MutableScanSettings();
            settings.CopyFrom(buildInfo.ScanSettings);
            settings.ClearMaxPrefixCacheBytes();
            if (buildInfo.IndexType == NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree) {
                if constexpr (std::is_same_v<TRequest, NKikimrTxDataShard::TEvLocalKMeansRequest>
                        || std::is_same_v<TRequest, NKikimrTxDataShard::TEvPrefixKMeansRequest>) {
                    settings.SetMaxPrefixCacheBytes(settings.GetMaxBatchBytes());
                }
                settings.SetMaxBatchBytes(Min<ui64>(settings.GetMaxBatchBytes(), MaxKMeansBatchBytes));
            }
        }

        request.SetSeqNoGeneration(Self->Generation());
        request.SetSeqNoRound(++shardStatus.SeqNoRound);
        return shardId;
    }

    template <typename TRequest>
    void FillScanRequestSeed(TRequest& request) {
        request.SetSeed(gVectorIndexSeed
            ? gVectorIndexSeed
            : request.GetTabletId());
    }

    void FillBuildInfoColumns(TIndexBuildInfo& buildInfo, TTableColumns&& columns) {
        buildInfo.FillIndexColumns.clear();
        buildInfo.FillIndexColumns.reserve(columns.Keys.size());
        for (const auto& x: columns.Keys) {
            buildInfo.FillIndexColumns.emplace_back(x);
            columns.Columns.erase(x);
        }
        buildInfo.FillDataColumns.clear();
        buildInfo.FillDataColumns.reserve(columns.Columns.size());
        for (const auto& x: columns.Columns) {
            buildInfo.FillDataColumns.emplace_back(x);
        }
    }

    void SendSampleKRequest(TShardIdx shardIdx, TIndexBuildInfo& buildInfo) {
        Y_ENSURE(buildInfo.IsBuildVectorIndex());
        auto ev = MakeHolder<TEvDataShard::TEvSampleKRequest>();
        ev->Record.SetId(ui64(BuildId));

        if (buildInfo.KMeans.Level == 1) {
            buildInfo.TablePathId.ToProto(ev->Record.MutablePathId());
        } else {
            auto path = GetBuildPath(Self, buildInfo, buildInfo.KMeans.ReadFrom());
            path->PathId.ToProto(ev->Record.MutablePathId());
        }

        const auto& vectorSettings = buildInfo.GetKMeansVectorSettings();
        // Only send settings when vector_type and vector_dimension are known,
        // otherwise the datashard will sample without format validation
        TString unused;
        if (NKikimr::NKMeans::ValidateSettings(vectorSettings, unused)) {
            *ev->Record.MutableSettings() = vectorSettings;
        }
        ev->Record.SetK(buildInfo.KMeans.K);
        ev->Record.SetMaxProbability(buildInfo.Sample.MaxProbability);
        if (buildInfo.KMeans.Parent != 0) {
            auto from = TCell::Make(buildInfo.KMeans.Parent - 1);
            auto to = TCell::Make(buildInfo.KMeans.Parent);
            TSerializedTableRange range{{&from, 1}, false, {&to, 1}, true};
            range.Serialize(*ev->Record.MutableKeyRange());
        }

        ev->Record.AddColumns(buildInfo.IndexColumns.back());
        if (buildInfo.KMeans.Level > 1 && buildInfo.KMeans.OverlapClusters > 1) {
            // Skip rows from "non-domestic" clusters to not affect K-means centroids
            ev->Record.AddColumns(NTableIndex::NKMeans::IsForeignColumn);
        }

        auto shardId = FillScanRequestCommon(ev->Record, shardIdx, buildInfo);
        FillScanRequestSeed(ev->Record);
        YDB_LOG_NOTICE(LogPrefix << "TTxBuildProgress: TEvSampleKRequest",
            {"record", ev->Record.ShortDebugString()},
        );

        ToTabletSend.emplace(shardId, std::move(ev));
    }

    void SendVectorAutodetectRequest(TShardIdx shardIdx, TIndexBuildInfo& buildInfo) {
        Y_ENSURE(buildInfo.IsBuildVectorIndex());
        auto ev = MakeHolder<TEvDataShard::TEvSampleKRequest>();
        ev->Record.SetId(ui64(BuildId));

        if (buildInfo.KMeans.Level == 1) {
            buildInfo.TablePathId.ToProto(ev->Record.MutablePathId());
        } else {
            auto path = GetBuildPath(Self, buildInfo, buildInfo.KMeans.ReadFrom());
            path->PathId.ToProto(ev->Record.MutablePathId());
        }

        ev->Record.SetK(1);
        ev->Record.SetMaxProbability(std::numeric_limits<ui64>::max());
        ev->Record.AddColumns(buildInfo.IndexColumns.back());
        ev->Record.SetSkipEmptyColumns(true);

        auto shardId = FillScanRequestCommon(ev->Record, shardIdx, buildInfo);
        FillScanRequestSeed(ev->Record);
        YDB_LOG_NOTICE(LogPrefix << "TTxBuildProgress: TEvSampleKRequest (autodetect)",
            {"record", ev->Record.ShortDebugString()},
        );

        ToTabletSend.emplace(shardId, std::move(ev));
    }

    void SendKMeansReshuffleRequest(TShardIdx shardIdx, TIndexBuildInfo& buildInfo) {
        Y_ENSURE(buildInfo.IsBuildVectorIndex());
        auto ev = MakeHolder<TEvDataShard::TEvReshuffleKMeansRequest>();
        ev->Record.SetId(ui64(BuildId));

        auto path = TPath::Init(buildInfo.TablePathId, Self).Dive(buildInfo.GetBuildIndexName());
        if (buildInfo.KMeans.Level == 1) {
            buildInfo.TablePathId.ToProto(ev->Record.MutablePathId());
        } else {
            path.Dive(buildInfo.KMeans.ReadFrom())->PathId.ToProto(ev->Record.MutablePathId());
            path.Rise();
        }

        *ev->Record.MutableSettings() = buildInfo.GetKMeansVectorSettings();
        ev->Record.SetUpload(buildInfo.KMeans.GetUpload());
        ev->Record.SetParent(buildInfo.KMeans.Parent);
        ev->Record.SetChild(buildInfo.KMeans.Child);

        Y_ENSURE(buildInfo.Sample.Rows.size() <= buildInfo.KMeans.K);
        auto& clusters = *ev->Record.MutableClusters();
        clusters.Reserve(buildInfo.Sample.Rows.size());
        for (const auto& [_, row] : buildInfo.Sample.Rows) {
            *clusters.Add() = TSerializedCellVec::ExtractCell(row, 0).AsBuf();
        }

        ev->Record.SetDatabaseName(CanonizePath(Self->RootPathElements));
        ev->Record.SetOutputName(path.Dive(buildInfo.KMeans.WriteTo()).PathString());

        ev->Record.SetEmbeddingColumn(buildInfo.IndexColumns.back());
        *ev->Record.MutableDataColumns() = {buildInfo.DataColumns.begin(), buildInfo.DataColumns.end()};
        ev->Record.SetIndexType(buildInfo.IndexType);

        ev->Record.SetOverlapClusters(buildInfo.KMeans.OverlapClusters);
        ev->Record.SetOverlapRatio(buildInfo.KMeans.OverlapRatio);
        ev->Record.SetOverlapOutForeign(buildInfo.KMeans.OverlapClusters > 1 && buildInfo.KMeans.Levels > 1);

        auto shardId = FillScanRequestCommon(ev->Record, shardIdx, buildInfo);
        {
            auto& shardStatus = buildInfo.Shards.at(shardIdx);
            if (shardStatus.LastKeyAck) {
                TSerializedCellVec lastKey{shardStatus.LastKeyAck};
                TSerializedTableRange range{lastKey.GetCells(), false, {}, false};
                range.Serialize(*ev->Record.MutableKeyRange());
            } else {
                shardStatus.Range.Serialize(*ev->Record.MutableKeyRange());
            }
        }
        YDB_LOG_NOTICE(LogPrefix << "TTxBuildProgress: TEvReshuffleKMeansRequest",
            {"record", ToShortDebugString(ev->Record)},
        );

        ToTabletSend.emplace(shardId, std::move(ev));
    }

    void SendKMeansRecomputeRequest(TShardIdx shardIdx, TIndexBuildInfo& buildInfo) {
        Y_ENSURE(buildInfo.IsBuildVectorIndex());
        auto ev = MakeHolder<TEvDataShard::TEvRecomputeKMeansRequest>();
        ev->Record.SetId(ui64(BuildId));

        auto path = TPath::Init(buildInfo.TablePathId, Self).Dive(buildInfo.GetBuildIndexName());
        if (buildInfo.KMeans.Level == 1) {
            buildInfo.TablePathId.ToProto(ev->Record.MutablePathId());
        } else {
            path.Dive(buildInfo.KMeans.ReadFrom())->PathId.ToProto(ev->Record.MutablePathId());
            path.Rise();
        }

        *ev->Record.MutableSettings() = buildInfo.GetKMeansVectorSettings();
        ev->Record.SetParent(buildInfo.KMeans.Parent);

        Y_ENSURE(buildInfo.Sample.Rows.size() <= buildInfo.KMeans.K);
        auto& clusters = *ev->Record.MutableClusters();
        clusters.Reserve(buildInfo.Sample.Rows.size());
        for (const auto& [_, row] : buildInfo.Sample.Rows) {
            *clusters.Add() = TSerializedCellVec::ExtractCell(row, 0).AsBuf();
        }

        ev->Record.SetEmbeddingColumn(buildInfo.IndexColumns.back());

        auto shardId = FillScanRequestCommon(ev->Record, shardIdx, buildInfo);
        YDB_LOG_NOTICE(LogPrefix << "TTxBuildProgress: TEvRecomputeKMeansRequest",
            {"record", ToShortDebugString(ev->Record)},
        );

        ToTabletSend.emplace(shardId, std::move(ev));
    }

    void SendKMeansLocalRequest(TShardIdx shardIdx, TIndexBuildInfo& buildInfo) {
        Y_ENSURE(buildInfo.IsBuildVectorIndex());
        auto ev = MakeHolder<TEvDataShard::TEvLocalKMeansRequest>();
        ev->Record.SetId(ui64(BuildId));

        auto path = TPath::Init(buildInfo.TablePathId, Self).Dive(buildInfo.GetBuildIndexName());
        if (buildInfo.KMeans.Level == 1) {
            buildInfo.TablePathId.ToProto(ev->Record.MutablePathId());
        } else {
            path.Dive(buildInfo.KMeans.ReadFrom())->PathId.ToProto(ev->Record.MutablePathId());
            path.Rise();
        }
        *ev->Record.MutableSettings() = buildInfo.GetKMeansVectorSettings();
        ev->Record.SetK(buildInfo.KMeans.K);
        ev->Record.SetUpload(buildInfo.KMeans.GetUpload());

        ev->Record.SetNeedsRounds(buildInfo.KMeans.Rounds);

        if (buildInfo.KMeans.State != TIndexBuildInfo::TKMeans::MultiLocal) {
            ev->Record.SetParentFrom(buildInfo.KMeans.Parent);
            ev->Record.SetParentTo(buildInfo.KMeans.Parent);
            ev->Record.SetChild(buildInfo.KMeans.Child);
        } else {
            const auto& range = buildInfo.Shards.at(shardIdx).Range;
            const auto [parentFrom, parentTo] = buildInfo.KMeans.RangeToBorders(range);
            const auto childBegin = buildInfo.KMeans.ChildBegin + (parentFrom - buildInfo.KMeans.ParentBegin) * buildInfo.KMeans.K;
            YDB_LOG_DEBUG(LogPrefix << "shard parent range",
                {"shardIdx", shardIdx},
                {"parentRangeFrom", parentFrom},
                {"parentRangeTo", parentTo},
                {"childBegin", childBegin},
            );
            ev->Record.SetParentFrom(parentFrom);
            ev->Record.SetParentTo(parentTo);
            ev->Record.SetChild(childBegin);
        }

        ev->Record.SetDatabaseName(CanonizePath(Self->RootPathElements));
        ev->Record.SetOutputName(path.Dive(buildInfo.KMeans.WriteTo()).PathString());
        path.Rise().Dive(NTableIndex::NKMeans::LevelTable);
        ev->Record.SetLevelName(path.PathString());

        ev->Record.SetEmbeddingColumn(buildInfo.IndexColumns.back());
        *ev->Record.MutableDataColumns() = {buildInfo.DataColumns.begin(), buildInfo.DataColumns.end()};
        ev->Record.SetIndexType(buildInfo.IndexType);

        ev->Record.SetOverlapClusters(buildInfo.KMeans.OverlapClusters);
        ev->Record.SetOverlapRatio(buildInfo.KMeans.OverlapRatio);
        ev->Record.SetOverlapOutForeign(buildInfo.KMeans.OverlapClusters > 1 && buildInfo.KMeans.Levels > 1);

        auto shardId = FillScanRequestCommon(ev->Record, shardIdx, buildInfo);
        FillScanRequestSeed(ev->Record);
        {
            auto& shardStatus = buildInfo.Shards.at(shardIdx);
            const ui64 parentTo = ev->Record.GetParentTo();
            if (parentTo != 0) {
                auto to = TCell::Make(parentTo);
                if (shardStatus.LastKeyAck) {
                    TSerializedCellVec lastKey{shardStatus.LastKeyAck};
                    TSerializedTableRange range{lastKey.GetCells(), false, {&to, 1}, true};
                    range.Serialize(*ev->Record.MutableKeyRange());
                } else {
                    auto fromCell = TCell::Make(ev->Record.GetParentFrom() - 1);
                    TSerializedTableRange range{{&fromCell, 1}, false, {&to, 1}, true};
                    range.Serialize(*ev->Record.MutableKeyRange());
                }
            } else {
                if (shardStatus.LastKeyAck) {
                    TSerializedCellVec lastKey{shardStatus.LastKeyAck};
                    TSerializedTableRange range{lastKey.GetCells(), false, {}, false};
                    range.Serialize(*ev->Record.MutableKeyRange());
                } else {
                    shardStatus.Range.Serialize(*ev->Record.MutableKeyRange());
                }
            }
        }
        YDB_LOG_NOTICE(LogPrefix << "TTxBuildProgress: TEvLocalKMeansRequest",
            {"record", ev->Record.ShortDebugString()},
        );

        ToTabletSend.emplace(shardId, std::move(ev));
    }

    void SendPrefixKMeansRequest(TShardIdx shardIdx, TIndexBuildInfo& buildInfo) {
        Y_ENSURE(buildInfo.IsBuildPrefixedVectorIndex());
        Y_ENSURE(buildInfo.KMeans.Parent == buildInfo.KMeans.ParentEnd());
        Y_ENSURE(buildInfo.KMeans.Level == 2);

        auto ev = MakeHolder<TEvDataShard::TEvPrefixKMeansRequest>();
        ev->Record.SetId(ui64(BuildId));

        auto path = GetBuildPath(Self, buildInfo, buildInfo.KMeans.ReadFrom());
        path->PathId.ToProto(ev->Record.MutablePathId());
        path.Rise();
        *ev->Record.MutableSettings() = buildInfo.GetKMeansVectorSettings();
        ev->Record.SetK(buildInfo.KMeans.K);
        if (buildInfo.KMeans.Adaptive) {
            ev->Record.SetAdaptive(true);
            ev->Record.SetLevels(buildInfo.KMeans.Levels);
        }
        ev->Record.SetUpload(buildInfo.KMeans.GetUpload());

        ev->Record.SetNeedsRounds(buildInfo.KMeans.Rounds);

        const auto shardIndex = buildInfo.Shards.at(shardIdx).Index;
        // about 2 * TableSize see comment in PrefixIndexDone
        ev->Record.SetChild(buildInfo.KMeans.ChildBegin + (2 * buildInfo.KMeans.TableSize) * shardIndex);

        ev->Record.SetDatabaseName(CanonizePath(Self->RootPathElements));
        ev->Record.SetOutputName(path.Dive(buildInfo.KMeans.WriteTo()).PathString());
        path.Rise().Dive(NTableIndex::NKMeans::LevelTable);
        ev->Record.SetLevelName(path.PathString());
        path.Rise().Dive(NTableIndex::NKMeans::PrefixTable);
        ev->Record.SetPrefixName(path.PathString());

        ev->Record.SetPrefixColumns(buildInfo.IndexColumns.size() - 1);
        ev->Record.SetEmbeddingColumn(buildInfo.IndexColumns.back());
        *ev->Record.MutableDataColumns() = {buildInfo.DataColumns.begin(), buildInfo.DataColumns.end()};
        ev->Record.SetIndexType(buildInfo.IndexType);
        const auto& tableInfo = *Self->Tables.at(buildInfo.TablePathId);
        for (ui32 keyPos: tableInfo.KeyColumnIds) {
            ev->Record.AddSourcePrimaryKeyColumns(tableInfo.Columns.at(keyPos).Name);
        }

        ev->Record.SetOverlapClusters(buildInfo.KMeans.OverlapClusters);
        ev->Record.SetOverlapRatio(buildInfo.KMeans.OverlapRatio);
        ev->Record.SetOverlapOutForeign(buildInfo.KMeans.OverlapClusters > 1 && buildInfo.KMeans.Levels > 1);

        auto shardId = FillScanRequestCommon<false>(ev->Record, shardIdx, buildInfo);
        FillScanRequestSeed(ev->Record);
        {
            auto& shardStatus = buildInfo.Shards.at(shardIdx);
            if (shardStatus.LastKeyAck) {
                TSerializedCellVec lastKey{shardStatus.LastKeyAck};
                TSerializedTableRange range{lastKey.GetCells(), false, {}, false};
                range.Serialize(*ev->Record.MutableKeyRange());
            } else {
                shardStatus.Range.Serialize(*ev->Record.MutableKeyRange());
            }
        }
        YDB_LOG_NOTICE(LogPrefix << "TTxBuildProgress: TEvPrefixKMeansRequest",
            {"record", ev->Record.ShortDebugString()},
        );

        ToTabletSend.emplace(shardId, std::move(ev));
    }

    void SendKMeansFilterRequest(TShardIdx shardIdx, TIndexBuildInfo& buildInfo) {
        Y_ENSURE(buildInfo.IsBuildVectorIndex());
        Y_ENSURE(buildInfo.KMeans.OverlapClusters > 1 && buildInfo.KMeans.Levels > 1);
        auto ev = MakeHolder<TEvDataShard::TEvFilterKMeansRequest>();
        ev->Record.SetId(ui64(BuildId));

        auto path = TPath::Init(buildInfo.TablePathId, Self).Dive(buildInfo.GetBuildIndexName());
        path.Dive(buildInfo.KMeans.ReadFrom())->PathId.ToProto(ev->Record.MutablePathId());
        path.Rise();

        ev->Record.SetUpload(buildInfo.KMeans.GetUpload());
        ev->Record.SetOutputName(path.Dive(buildInfo.KMeans.WriteTo()).PathString());
        ev->Record.SetDatabaseName(CanonizePath(Self->RootPathElements));

        ev->Record.SetOverlapClusters(buildInfo.KMeans.OverlapClusters);
        ev->Record.SetOverlapRatio(buildInfo.KMeans.OverlapRatio);
        ev->Record.SetAcceptCompactBorders(true);

        const auto& shardStatus = buildInfo.Shards.at(shardIdx);
        if (shardStatus.Range.From.GetCells().size() > 1) {
            // Range start is possibly split in the middle of a token
            ev->Record.SetSkipFirstKey(true);
        }
        if (shardStatus.Range.To.GetCells().size() > 1) {
            // Range end is possibly split in the middle of a token
            ev->Record.SetSkipLastKey(true);
        }

        auto shardId = FillScanRequestCommon<false>(ev->Record, shardIdx, buildInfo);
        YDB_LOG_NOTICE(LogPrefix << "TTxBuildProgress: TEvFilterKMeansRequest",
            {"record", ev->Record.ShortDebugString()},
        );

        ToTabletSend.emplace(shardId, std::move(ev));
    }

    static TVector<std::pair<TSerializedCellVec, TSerializedCellVec>> CollectKMeansBorderUploads(
        TIndexBuildInfo::TKMeans& kmeans, size_t keyColumnCount, std::optional<size_t> foreignPos)
    {
        auto borders = std::exchange(kmeans.CompactFilterBorders, {});

        // Legacy shard replies and stored borders carry complete rows in source order.
        TVector<TCell> data;
        for (const auto& row : kmeans.FilterBorderRows) {
            TSerializedCellVec vec;
            Y_ENSURE(TSerializedCellVec::TryParse(row, vec));
            const auto cells = vec.GetCells();
            auto& group = borders[TSerializedCellVec::Serialize(cells.Slice(0, keyColumnCount - 1))];
            const auto values = cells.Slice(keyColumnCount + 1);
            data.assign(values.begin(), values.end());
            TCell foreign;
            if (foreignPos) {
                foreign = data.at(*foreignPos);
                data.erase(data.begin() + *foreignPos);
            }
            const auto& distance = cells.at(keyColumnCount);
            group.Candidates.push_back({cells.at(keyColumnCount - 1).AsValue<ui64>(),
                distance.IsNull() ? 0.0 : distance.AsValue<double>(), foreign,
                group.AddPayload(TSerializedCellVec::Serialize(data))});
        }
        TVector<std::pair<TSerializedCellVec, TSerializedCellVec>> uploadRows;
        for (auto& [sourceKey, group] : borders) {
            const TSerializedCellVec key(sourceKey);
            TVector<TCell> pk(1, TCell{});
            pk.insert(pk.end(), key.GetCells().begin(), key.GetCells().end());

            // Within one source key, the parent was the first differing cell in the legacy byte order.
            Sort(group.Candidates, [](const auto& a, const auto& b) {
                return CompareCellsAsByteString(TCell::Make(a.Parent), TCell::Make(b.Parent), false) < 0;
            });
            TVector<std::pair<NTableIndex::NKMeans::TClusterId, double>> order;
            order.reserve(group.Candidates.size());
            for (size_t i = 0; i < group.Candidates.size(); ++i) {
                order.emplace_back(i, group.Candidates[i].Distance);
            }
            NKikimr::NKMeans::FilterOverlapRows(order, kmeans.OverlapClusters, kmeans.OverlapRatio);

            // Reuse serialized output values for each payload and foreign flag (null, false, true).
            TVector<std::array<std::optional<TSerializedCellVec>, 3>> outputValues(group.Payloads.size());
            for (const auto& [index, _] : order) {
                const auto& row = group.Candidates[index];
                pk[0] = TCell::Make(row.Parent);
                const size_t variant = row.Foreign.IsNull() ? 0 : 1 + row.Foreign.AsValue<bool>();
                auto& output = outputValues[row.PayloadIndex][variant];
                if (!output) {
                    TSerializedCellVec values(group.Payloads[row.PayloadIndex]);
                    if (foreignPos) {
                        const auto cells = values.GetCells();
                        data.assign(cells.begin(), cells.end());
                        data.insert(data.begin() + *foreignPos, row.Foreign);
                        output.emplace(data);
                    } else {
                        output.emplace(std::move(values));
                    }
                }
                uploadRows.emplace_back(TSerializedCellVec(pk), *output);
            }
        }
        return uploadRows;
    }

    void SendUploadKMeansBordersRequest(TIndexBuildInfo& buildInfo) {
        auto buildPath = GetBuildPath(Self, buildInfo, buildInfo.KMeans.ReadFrom());
        const auto& buildTableInfo = Self->Tables.at(buildPath->PathId);
        // input build table key = __ydb_parent + original PK
        const size_t keyColumnCount = buildTableInfo->KeyColumnIds.size();

        TColumnTypes columnTypes;
        TString error;
        Y_ENSURE(ExtractTypes(buildTableInfo, columnTypes, error), error);

        // Same column order as in FilterKMeans scan
        auto types = std::make_shared<NTxProxy::TUploadTypes>();
        {
            Ydb::Type type;
            type.set_type_id(NTableIndex::NKMeans::ClusterIdType);
            types->emplace_back(NTableIndex::NKMeans::ParentColumn, type);
        }
        for (const auto& id: buildTableInfo->KeyColumnIds) {
            const auto& col = buildTableInfo->Columns.at(id);
            const auto& name = col.Name;
            if (name != NTableIndex::NKMeans::ParentColumn) {
                Ydb::Type type;
                NScheme::ProtoFromTypeInfo(columnTypes.at(name), type);
                types->emplace_back(name, type);
            }
        }
        std::optional<size_t> foreignPos;
        for (const auto& col: buildTableInfo->Columns) {
            const auto& name = col.second.Name;
            if (col.second.IsKey() ||
                name == NTableIndex::NKMeans::DistanceColumn ||
                (name == NTableIndex::NKMeans::IsForeignColumn && !buildInfo.KMeans.NeedsAnotherLevel())) {
                continue;
            }
            if (name == NTableIndex::NKMeans::IsForeignColumn) {
                foreignPos = types->size() - keyColumnCount;
            }
            Ydb::Type type;
            NScheme::ProtoFromTypeInfo(columnTypes.at(name), type);
            types->emplace_back(name, type);
        }

        auto uploadRows = CollectKMeansBorderUploads(buildInfo.KMeans, keyColumnCount, foreignPos);
        auto outputPath = buildPath.Rise().Dive(buildInfo.KMeans.WriteTo());
        const auto maxBatchBytes = buildInfo.IndexType == NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree
            ? std::optional(Min<ui64>(buildInfo.ScanSettings.GetMaxBatchBytes(), MaxKMeansBatchBytes))
            : std::nullopt;
        NKikimrTxDataShard::TIndexBuildUploadFence uploadFence;
        uploadFence.SetSchemeShardId(Self->TabletID());
        uploadFence.SetGeneration(Self->Generation());
        outputPath->PathId.ToProto(uploadFence.MutableTargetTableId());
        auto actor = new TUploadSampleK(CanonizePath(Self->RootPathElements), outputPath.PathString(),
            buildInfo.ScanSettings, Self->SelfId(), BuildId, types, std::move(uploadRows), maxBatchBytes, std::move(uploadFence));

        TActivationContext::AsActorContext().MakeFor(Self->SelfId()).Register(actor);

        YDB_LOG_NOTICE(LogPrefix << "TTxBuildProgress: UploadKMeansBorders",
            {"buildInfo", buildInfo},
        );
    }

    void SendBuildSecondaryIndexRequest(TShardIdx shardIdx, TIndexBuildInfo& buildInfo) {
        auto ev = MakeHolder<TEvDataShard::TEvBuildIndexCreateRequest>();
        ev->Record.SetId(ui64(BuildId));

        ev->Record.SetOwnerId(buildInfo.TablePathId.OwnerId);
        ev->Record.SetPathId(buildInfo.TablePathId.LocalPathId);

        if (buildInfo.IsBuildColumns()) {
            auto* settings = ev->Record.MutableColumnBuildSettings();
            buildInfo.SerializeToProto(Self, settings);
            if (buildInfo.IsBuildGeneratedColumn()) {
                buildInfo.Shards.at(shardIdx).ReceivedMetering = TMeteringStatsHelper::ZeroValue();
                settings->mutable_column(0)->SetGeneratedProgram(buildInfo.BuildColumns.front().GeneratedProgram);
            }
        } else {
            if (buildInfo.TargetName.empty()) {
                TPath implTable = GetBuildPath(Self, buildInfo,
                    buildInfo.IsBuildPrefixedVectorIndex() ? buildInfo.KMeans.WriteTo() : NTableIndex::ImplTable);
                buildInfo.TargetName = implTable.PathString();

                const auto& implTableInfo = Self->Tables.at(implTable.Base()->PathId);
                FillBuildInfoColumns(buildInfo, NTableIndex::ExtractInfo(implTableInfo));
            }
            *ev->Record.MutableIndexColumns() = {
                buildInfo.FillIndexColumns.begin(),
                buildInfo.FillIndexColumns.end()
            };
            *ev->Record.MutableDataColumns() = {
                buildInfo.FillDataColumns.begin(),
                buildInfo.FillDataColumns.end()
            };
        }

        ev->Record.SetDatabaseName(buildInfo.IsBuildGeneratedColumn()
            ? TPath::Init(buildInfo.DomainPathId, Self).PathString()
            : CanonizePath(Self->RootPathElements));
        ev->Record.SetTargetName(buildInfo.TargetName);

        auto shardId = FillScanRequestCommon(ev->Record, shardIdx, buildInfo);

        YDB_LOG_NOTICE(LogPrefix << "TTxBuildProgress: TEvBuildIndexCreateRequest",
            {"buildId", BuildId},
            {"shardId", shardId},
            {"generation", ev->Record.GetSeqNoGeneration()},
            {"round", ev->Record.GetSeqNoRound()},
            {"programBytes", buildInfo.IsBuildGeneratedColumn() ? buildInfo.BuildColumns.front().GeneratedProgram.size() : 0},
        );

        ToTabletSend.emplace(shardId, std::move(ev));
    }

    bool GetColumnStats(TTransactionContext& txc, TIndexBuildInfo& buildInfo) {
        if (buildInfo.Sample.State == TIndexBuildInfo::TSample::EState::Collect) {
            YDB_LOG_DEBUG(LogPrefix << "GetColumnStats",
                {"buildInfo", buildInfo.DebugString()},
            );
            buildInfo.Sample.State = TIndexBuildInfo::TSample::EState::Upload;
            SendGetColumnStatsRequest(buildInfo);
            Progress(BuildId);
        } else if (buildInfo.Sample.State == TIndexBuildInfo::TSample::EState::Done) {
            YDB_LOG_DEBUG(LogPrefix << "GetColumnStats Done",
                {"buildInfo", buildInfo.DebugString()},
            );
            NIceDb::TNiceDb db{txc.DB};
            buildInfo.SubState = TIndexBuildInfo::ESubState::None;
            ChangeState(BuildId, TIndexBuildInfo::EState::Initiating);
            Self->PersistBuildIndexState(db, buildInfo);
            Progress(BuildId);
            return true;
        }
        // Wait for the response
        return false;
    }

    void SendGetColumnStatsRequest(TIndexBuildInfo& buildInfo) {
        Y_ENSURE(buildInfo.BuildKind == TIndexBuildInfo::EBuildKind::BuildSecondaryIndex ||
            buildInfo.BuildKind == TIndexBuildInfo::EBuildKind::BuildSecondaryUniqueIndex,
            "Unknown operation kind in SendGetColumnStats");

        auto event = MakeHolder<NStat::TEvStatistics::TEvGetStatistics>();
        event->StatType = NKikimr::NStat::EStatType::EQ_HEIGHT_HISTOGRAM;
        // event->Database is not filled because in a serverless DB statistics belongs
        // to the shared DB and statistics service resolves the DB itself

        // Request all variants of statistics starting from just the 1st index column
        // to all index columns + all table key columns
        auto tags = buildInfo.GetSecondaryIndexKeyTags(Self);
        for (size_t i = 1; i <= tags.size(); i++) {
            event->StatRequests.emplace_back(buildInfo.TablePathId, std::vector<ui32>(tags.begin(), tags.begin() + i));
        }

        auto actor = new TGetStatisticsHelper(Self->SelfId(), buildInfo.Id, std::move(event));
        TActivationContext::AsActorContext().MakeFor(Self->SelfId()).Register(actor);

        YDB_LOG_NOTICE(LogPrefix << "TTxBuildProgress: SendGetColumnStatsRequest",
            {"buildInfo", buildInfo},
        );
    }

    void SendValidateUniqueIndexRequest(TShardIdx shardIdx, TIndexBuildInfo& buildInfo) {
        auto ev = MakeHolder<TEvDataShard::TEvValidateUniqueIndexRequest>();
        auto& record = ev->Record;

        record.SetId(ui64(BuildId));

        auto& indexShardStatus = buildInfo.Shards.at(shardIdx);

        auto path = GetBuildPath(Self, buildInfo, NTableIndex::ImplTable);
        TTableInfo::TPtr table = Self->Tables.at(path->PathId);

        record.SetOwnerId(path->PathId.OwnerId);
        record.SetPathId(path->PathId.LocalPathId);

        record.SetSeqNoGeneration(Self->Generation());
        record.SetSeqNoRound(++indexShardStatus.SeqNoRound);

        *record.MutableIndexColumns() = {
            buildInfo.IndexColumns.begin(),
            buildInfo.IndexColumns.end()
        };

        // Check snapshot and pass it to Validate if it's present
        if (buildInfo.SubState == TIndexBuildInfo::ESubState::UniqConsistentValidation) {
            // The snapshot is already checked in ValidateSecondaryUniqueIndex().
            // The index impl table holds exactly one snapshot at this point.
            auto snapId = Self->GetSingleTableSnapshot(path->PathId);
            record.MutableSnapshot()->SetTxId(ui64(snapId));
            record.MutableSnapshot()->SetStep(ui64(Self->SnapshotsStepIds.at(snapId)));
        }

        TTabletId shardId = Self->ShardInfos.at(shardIdx).TabletID;
        record.SetTabletId(ui64(shardId));

        YDB_LOG_NOTICE(LogPrefix << "TTxBuildProgress: TEvValidateUniqueIndexRequest",
            {"record", record.ShortDebugString()},
        );

        ToTabletSend.emplace(shardId, std::move(ev));
    }

    void SendUploadClustersRequest(TIndexBuildInfo& buildInfo) {
        auto path = GetBuildPath(Self, buildInfo, NTableIndex::NKMeans::LevelTable);
        Y_ENSURE(buildInfo.Sample.Rows.size() <= buildInfo.KMeans.K);

        TVector<std::pair<TSerializedCellVec, TSerializedCellVec>> uploadRows;
        std::array<TCell, 2> pk;
        if (buildInfo.KMeans.IsEmpty) {
            // Generate a fake hierarchy with N levels and 1 cluster on each level for an empty vector index
            Y_ENSURE(buildInfo.Clusters);
            auto emptyVector = buildInfo.Clusters->GetEmptyRow();
            TVector<TCell> emptyCells = {TCell(emptyVector.data(), emptyVector.size())};
            for (ui32 level = 1; level <= buildInfo.KMeans.Levels; level++) {
                pk[0] = TCell::Make((ui64)(level-1));
                pk[1] = TCell::Make(level == buildInfo.KMeans.Levels ? NTableIndex::NKMeans::SetPostingParentFlag((ui64)level) : (ui64)level);
                uploadRows.emplace_back(TSerializedCellVec{pk}, emptyCells);
            }
        } else {
            Y_ENSURE(buildInfo.KMeans.Parent < buildInfo.KMeans.Child);
            Y_ENSURE(buildInfo.KMeans.Child != 0);
            uploadRows.reserve(buildInfo.Sample.Rows.size());
            pk[0] = TCell::Make(buildInfo.KMeans.Parent);
            auto child = buildInfo.KMeans.Child;
            if (!buildInfo.KMeans.NeedsAnotherLevel()) {
                child = NTableIndex::NKMeans::SetPostingParentFlag(child);
            } else {
                NTableIndex::NKMeans::EnsureNoPostingParentFlag(child);
            }
            auto& sizes = buildInfo.Clusters->GetClusterSizes();
            ui32 idx = 0;
            for (auto& [_, row] : buildInfo.Sample.Rows) {
                if (!sizes.size() || sizes.at(idx) != 0) {
                    pk[1] = TCell::Make(child);
                    uploadRows.emplace_back(TSerializedCellVec{pk}, TSerializedCellVec(row));
                }
                child++;
                idx++;
            }
        }

        auto types = std::make_shared<NTxProxy::TUploadTypes>(3);
        Ydb::Type type;
        type.set_type_id(NTableIndex::NKMeans::ClusterIdType);
        (*types)[0] = {NTableIndex::NKMeans::ParentColumn, type};
        (*types)[1] = {NTableIndex::NKMeans::IdColumn, type};
        type.set_type_id(Ydb::Type::STRING);
        (*types)[2] = {NTableIndex::NKMeans::CentroidColumn, type};

        auto actor = new TUploadSampleK(CanonizePath(Self->RootPathElements), path.PathString(),
            buildInfo.ScanSettings, Self->SelfId(), BuildId, types, std::move(uploadRows));

        TActivationContext::AsActorContext().MakeFor(Self->SelfId()).Register(actor);

        YDB_LOG_NOTICE(LogPrefix << "TTxBuildProgress: TUploadSampleK",
            {"buildInfo", buildInfo},
        );
    }

    // Compact rowid-mode prepass: copy the (arbitrary-PK) main table into the transient row-id source
    // table, re-keyed by __ydb_row_id, so the later posting fill visits doc ids in ascending order (the
    // order the compact delta format requires). This is a plain re-keying row copy, so it reuses the
    // generic secondary-index build scan (TBuildIndexScan) rather than a bespoke fulltext scan path: it
    // is a secondary index over [__ydb_row_id] carrying the indexed text + data columns as values.
    void SendBuildFulltextRowIdSrcRequest(TShardIdx shardIdx, TIndexBuildInfo& buildInfo) {
        auto ev = MakeHolder<TEvDataShard::TEvBuildIndexCreateRequest>();
        ev->Record.SetId(ui64(BuildId));

        // Scan the snapshotted main table; FillScanRequestCommon attaches the build snapshot.
        ev->Record.SetOwnerId(buildInfo.TablePathId.OwnerId);
        ev->Record.SetPathId(buildInfo.TablePathId.LocalPathId);

        TPath implTable = GetBuildPath(Self, buildInfo,
            TString::Join(NTableIndex::ImplTable, NTableIndex::NFulltext::RowIdSrcBuildSuffix));
        const auto& implTableInfo = Self->Tables.at(implTable.Base()->PathId);
        auto columns = NTableIndex::ExtractInfo(implTableInfo);
        // Key = [__ydb_row_id]; data = the indexed text column + data columns.
        for (const auto& key : columns.Keys) {
            ev->Record.AddIndexColumns(key);
            columns.Columns.erase(key);
        }
        for (const auto& column : columns.Columns) {
            ev->Record.AddDataColumns(column);
        }

        ev->Record.SetDatabaseName(CanonizePath(Self->RootPathElements));
        ev->Record.SetTargetName(implTable.PathString());

        auto shardId = FillScanRequestCommon(ev->Record, shardIdx, buildInfo);

        YDB_LOG_NOTICE(LogPrefix << "TTxBuildProgress: TEvBuildIndexCreateRequest (fulltext rowid prepass)",
            {"record", ev->Record.ShortDebugString()},
        );

        ToTabletSend.emplace(shardId, std::move(ev));
    }

    void SendBuildFulltextIndexRequest(TShardIdx shardIdx, TIndexBuildInfo& buildInfo) {
        auto ev = MakeHolder<TEvDataShard::TEvBuildFulltextIndexRequest>();
        ev->Record.SetId(ui64(BuildId));

        // The scanned table is the main table, except the compact rowid-mode posting fill, which scans
        // the row-id source table built by the prepass (see GetShardsPath).
        GetShardsPath(Self, buildInfo)->PathId.ToProto(ev->Record.MutablePathId());
        ev->Record.SetDatabaseName(CanonizePath(Self->RootPathElements));

        if (buildInfo.IndexType == NKikimrSchemeOp::EIndexType::EIndexTypeGlobalJson ||
            buildInfo.IndexType == NKikimrSchemeOp::EIndexType::EIndexTypeGlobalJsonCompact) {
            auto *settings = ev->Record.MutableSettings();
            // Only the last key column is the JSON column; prefix columns are handled separately.
            settings->add_columns()->set_column(buildInfo.IndexColumns.back());
        } else {
            *ev->Record.MutableSettings() = std::get<NKikimrSchemeOp::TFulltextIndexDescription>(
                buildInfo.SpecializedIndexDescription).GetSettings();
        }

        if (buildInfo.IsBuildFulltextRelevance()) {
            ev->Record.SetDocsTableName(GetBuildPath(Self, buildInfo, NTableIndex::NFulltext::DocsTable).PathString());
        }

        *ev->Record.MutableDataColumns() = {
            buildInfo.DataColumns.begin(), buildInfo.DataColumns.end()
        };

        // Fulltext index columns are [prefix..., text]; all but the last are prefix key columns.
        if (buildInfo.IndexColumns.size() > 1) {
            for (size_t i = 0; i + 1 < buildInfo.IndexColumns.size(); ++i) {
                ev->Record.AddPrefixColumns(buildInfo.IndexColumns[i]);
            }
        }

        bool compact = buildInfo.IsBuildFulltextCompact();
        if (buildInfo.TargetName.empty()) {
            TPath implTable = GetBuildPath(Self, buildInfo, TString(NTableIndex::ImplTable) + (compact ? NTableIndex::NKMeans::BuildSuffix0 : ""));
            buildInfo.TargetName = implTable.PathString();
        }
        // UseRowIdAsDocId applies only to non-compact (plain/relevance) builds, which scan the main
        // table directly with __ydb_row_id as doc id. Compact builds get the row id via the prepass
        // (the posting fill then scans the row-id source table, whose PK already is the doc id).
        if (!compact) {
            if (const auto* fulltextDesc = std::get_if<NKikimrSchemeOp::TFulltextIndexDescription>(
                    &buildInfo.SpecializedIndexDescription);
                fulltextDesc && fulltextDesc->GetUseRowIdAsDocId())
            {
                ev->Record.SetUseRowIdAsDocId(true);
            }
        }
        ev->Record.SetIndexName(buildInfo.TargetName);
        ev->Record.SetIndexType(ConvertFulltextType(buildInfo.IndexType));

        auto shardId = FillScanRequestCommon(ev->Record, shardIdx, buildInfo);

        const auto& shardStatus = buildInfo.Shards.at(shardIdx);
        if (shardStatus.LastKeyAck) {
            TSerializedTableRange range = TSerializedTableRange(shardStatus.LastKeyAck, "", false, false);
            range.Serialize(*ev->Record.MutableKeyRange());
        } else {
            shardStatus.Range.Serialize(*ev->Record.MutableKeyRange());
        }

        YDB_LOG_NOTICE(LogPrefix << "TTxBuildProgress: TEvBuildFulltextIndexRequest",
            {"record", ev->Record.ShortDebugString()},
        );

        ToTabletSend.emplace(shardId, std::move(ev));
    }

    NKikimrTxDataShard::EFulltextIndexType ConvertFulltextType(NKikimrSchemeOp::EIndexType indexType) {
        switch (indexType) {
        case NKikimrSchemeOp::EIndexTypeGlobalFulltextPlain:
            return NKikimrTxDataShard::EFulltextIndexType::FulltextPlain;
        case NKikimrSchemeOp::EIndexTypeGlobalFulltextRelevance:
            return NKikimrTxDataShard::EFulltextIndexType::FulltextRelevance;
        case NKikimrSchemeOp::EIndexTypeGlobalJson:
            return NKikimrTxDataShard::EFulltextIndexType::Json;
        case NKikimrSchemeOp::EIndexTypeGlobalFulltextCompact:
            return NKikimrTxDataShard::EFulltextIndexType::FulltextCompact;
        case NKikimrSchemeOp::EIndexTypeGlobalFulltextCompactRelevance:
            return NKikimrTxDataShard::EFulltextIndexType::FulltextCompactRelevance;
        case NKikimrSchemeOp::EIndexTypeGlobalJsonCompact:
            return NKikimrTxDataShard::EFulltextIndexType::JsonCompact;
        default:
            Y_ENSURE(false, "Unreachable");
        }
    }

    void SendBuildFulltextDictRequest(TShardIdx shardIdx, TIndexBuildInfo& buildInfo) {
        auto ev = MakeHolder<TEvDataShard::TEvBuildFulltextDictRequest>();
        ev->Record.SetId(ui64(BuildId));
        ev->Record.SetDatabaseName(CanonizePath(Self->RootPathElements));

        auto path = GetBuildPath(Self, buildInfo, NTableIndex::ImplTable);

        ev->Record.SetIndexType(ConvertFulltextType(buildInfo.IndexType));

        if (buildInfo.IsBuildFulltextCompact()) {
            ev->Record.SetPostingTableName(path.PathString());
            path.Rise().Dive(TString(NTableIndex::ImplTable) + NTableIndex::NKMeans::BuildSuffix0);
            path->PathId.ToProto(ev->Record.MutablePathId());
            ev->Record.SetReadShadowData(false);
        } else {
            path->PathId.ToProto(ev->Record.MutablePathId());
            ev->Record.SetReadShadowData(true);
        }

        if (buildInfo.IndexType == NKikimrSchemeOp::EIndexType::EIndexTypeGlobalFulltextRelevance) {
            path.Rise().Dive(NTableIndex::NFulltext::DictTable);
            ev->Record.SetDictTableName(path.PathString());
        }

        const auto& shardStatus = buildInfo.Shards.at(shardIdx);

        // Fulltext index columns are [prefix..., text]; all but the last are prefix key columns.
        // The dict scan needs them to skip prefix cells and compact segments per (prefix, token).
        ui32 prefixColumnCount = 0;
        if (buildInfo.IndexColumns.size() > 1) {
            prefixColumnCount = buildInfo.IndexColumns.size() - 1;
            for (size_t i = 0; i + 1 < buildInfo.IndexColumns.size(); ++i) {
                ev->Record.AddPrefixColumns(buildInfo.IndexColumns[i]);
            }
            if (buildInfo.IsBuildFulltextRelevance()) {
                auto path = GetBuildPath(Self, buildInfo, NTableIndex::NFulltext::StatsTable);
                ev->Record.SetStatsTableName(path.PathString());
                if (shardStatus.Range.From.GetCells().size() > prefixColumnCount) {
                    // Range start is possibly split in the middle of a prefix
                    ev->Record.SetSkipFirstPrefix(true);
                }
                if (shardStatus.Range.To.GetCells().size() > prefixColumnCount) {
                    // Range end is possibly split in the middle of a prefix
                    ev->Record.SetSkipLastPrefix(true);
                }
            }
        }

        if (shardStatus.Range.From.GetCells().size() > prefixColumnCount + 1) {
            // Range start is possibly split in the middle of a token
            ev->Record.SetSkipFirstToken(true);
        }
        if (shardStatus.Range.To.GetCells().size() > prefixColumnCount + 1) {
            // Range end is possibly split in the middle of a token
            ev->Record.SetSkipLastToken(true);
        }

        auto shardId = FillScanRequestCommon<false>(ev->Record, shardIdx, buildInfo);

        YDB_LOG_NOTICE(LogPrefix << "TTxBuildProgress: TEvBuildFulltextDictRequest",
            {"record", ev->Record.ShortDebugString()},
        );

        ToTabletSend.emplace(shardId, std::move(ev));
    }

    void SendUploadFulltextStatsRequest(TIndexBuildInfo& buildInfo) {
        ui64 totalDocLength = 0;
        ui64 docCount = 0;
        for (auto& [shardIdx, shardStatus]: buildInfo.Shards) {
            docCount += shardStatus.DocCount;
            totalDocLength += shardStatus.TotalDocLength;
        }

        TVector<std::pair<TSerializedCellVec, TSerializedCellVec>> uploadRows;
        uploadRows.emplace_back(TSerializedCellVec{TVector<TCell>{TCell::Make((ui32)0)}},
            TSerializedCellVec{TVector<TCell>{TCell::Make(docCount), TCell::Make(totalDocLength)}});

        auto types = std::make_shared<NTxProxy::TUploadTypes>(3);
        Ydb::Type type;
        type.set_type_id(Ydb::Type::UINT32);
        (*types)[0] = {NTableIndex::NFulltext::IdColumn, type};
        type.set_type_id(NTableIndex::NFulltext::DocCountType);
        (*types)[1] = {NTableIndex::NFulltext::DocCountColumn, type};
        (*types)[2] = {NTableIndex::NFulltext::SumDocLengthColumn, type};

        auto path = GetBuildPath(Self, buildInfo, NTableIndex::NFulltext::StatsTable);
        auto actor = new TUploadSampleK(CanonizePath(Self->RootPathElements), path.PathString(),
            buildInfo.ScanSettings, Self->SelfId(), BuildId, types, std::move(uploadRows));

        TActivationContext::AsActorContext().MakeFor(Self->SelfId()).Register(actor);

        YDB_LOG_NOTICE(LogPrefix << "TTxBuildProgress: TUploadFulltextStats",
            {"buildInfo", buildInfo},
        );
    }

    void SendUploadFulltextBordersRequest(TIndexBuildInfo& buildInfo) {
        TMap<TString, NTableIndex::NFulltext::TDocCount> borders;
        for (auto& [shardIdx, shardStatus]: buildInfo.Shards) {
            if (shardStatus.FirstTokenRows) {
                borders[shardStatus.FirstToken] += shardStatus.FirstTokenRows;
            }
            if (shardStatus.LastTokenRows) {
                borders[shardStatus.LastToken] += shardStatus.LastTokenRows;
            }
        }

        ui32 prefixColumns = buildInfo.IndexColumns.size() - 1;
        TVector<std::pair<TSerializedCellVec, TSerializedCellVec>> uploadRows;
        for (auto& [token, docCount]: borders) {
            if (prefixColumns > 0) {
                uploadRows.emplace_back(TSerializedCellVec(token),
                    TSerializedCellVec{TVector<TCell>{TCell::Make(docCount)}});
            } else {
                uploadRows.emplace_back(TSerializedCellVec{TVector<TCell>{TCell(token)}},
                    TSerializedCellVec{TVector<TCell>{TCell::Make(docCount)}});
            }
        }

        auto mainTablePath = TPath::Init(buildInfo.TablePathId, Self);
        const auto& mainTableInfo = Self->Tables.at(mainTablePath->PathId);

        TColumnTypes baseColumnTypes;
        TString error;
        Y_ENSURE(ExtractTypes(mainTableInfo, baseColumnTypes, error), error);
        // Fulltext index columns are [prefix..., text]; the text column is always last.
        Y_ENSURE(!buildInfo.IndexColumns.empty());
        auto textColumnInfo = baseColumnTypes.at(buildInfo.IndexColumns.back());

        auto types = std::make_shared<NTxProxy::TUploadTypes>(2);
        Ydb::Type type;
        NScheme::ProtoFromTypeInfo(textColumnInfo, type);
        (*types)[0] = {NTableIndex::NFulltext::TokenColumn, type};
        type.set_type_id(NTableIndex::NFulltext::DocCountType);
        (*types)[1] = {NTableIndex::NFulltext::FreqColumn, type};

        auto path = GetBuildPath(Self, buildInfo, NTableIndex::NFulltext::DictTable);
        auto actor = new TUploadSampleK(CanonizePath(Self->RootPathElements), path.PathString(),
            buildInfo.ScanSettings, Self->SelfId(), BuildId, types, std::move(uploadRows));

        TActivationContext::AsActorContext().MakeFor(Self->SelfId()).Register(actor);

        YDB_LOG_NOTICE(LogPrefix << "TTxBuildProgress: TUploadFulltextBorders",
            {"buildInfo", buildInfo},
        );
    }

    struct TDocStats {
        NTableIndex::NFulltext::TDocCount DocCount = 0;
        NTableIndex::NFulltext::TDocCount SumDocLength = 0;
    };

    void SendUploadFulltextPrefixBordersRequest(TIndexBuildInfo& buildInfo) {
        TMap<TString, TDocStats> borders;
        for (auto& [shardIdx, shardStatus]: buildInfo.Shards) {
            if (shardStatus.FirstPrefixDocCount) {
                auto& b = borders[shardStatus.FirstPrefix];
                b.DocCount += shardStatus.FirstPrefixDocCount;
                b.SumDocLength += shardStatus.FirstPrefixSumDocLength;
            }
            if (shardStatus.LastPrefixDocCount) {
                auto& b = borders[shardStatus.LastPrefix];
                b.DocCount += shardStatus.LastPrefixDocCount;
                b.SumDocLength += shardStatus.LastPrefixSumDocLength;
            }
        }

        TVector<std::pair<TSerializedCellVec, TSerializedCellVec>> uploadRows;
        for (auto& [prefix, stat]: borders) {
            uploadRows.emplace_back(TSerializedCellVec(prefix),
                TSerializedCellVec{TVector<TCell>{TCell::Make(stat.DocCount), TCell::Make(stat.SumDocLength)}});
        }

        auto mainTablePath = TPath::Init(buildInfo.TablePathId, Self);
        const auto& mainTableInfo = Self->Tables.at(mainTablePath->PathId);

        auto types = std::make_shared<NTxProxy::TUploadTypes>();
        TColumnTypes baseColumnTypes;
        TString error;
        Y_ENSURE(ExtractTypes(mainTableInfo, baseColumnTypes, error), error);
        Y_ENSURE(buildInfo.IndexColumns.size() > 1);
        for (size_t i = 0; i < buildInfo.IndexColumns.size() - 1; i++) {
            Ydb::Type type;
            NScheme::ProtoFromTypeInfo(baseColumnTypes.at(buildInfo.IndexColumns[i]), type);
            types->emplace_back(buildInfo.IndexColumns[i], type);
        }

        Ydb::Type type;
        type.set_type_id(NTableIndex::NFulltext::DocCountType);
        types->emplace_back(NTableIndex::NFulltext::DocCountColumn, type);
        types->emplace_back(NTableIndex::NFulltext::SumDocLengthColumn, type);

        auto path = GetBuildPath(Self, buildInfo, NTableIndex::NFulltext::StatsTable);
        auto actor = new TUploadSampleK(CanonizePath(Self->RootPathElements), path.PathString(),
            buildInfo.ScanSettings, Self->SelfId(), BuildId, types, std::move(uploadRows));

        TActivationContext::AsActorContext().MakeFor(Self->SelfId()).Register(actor);

        YDB_LOG_NOTICE(LogPrefix << "TTxBuildProgress: TUploadFulltextPrefixBorders",
            {"buildInfo", buildInfo},
        );
    }

    void ClearAfterFill(const TActorContext& ctx, TIndexBuildInfo& buildInfo) {
        buildInfo.DoneShards = {};
        buildInfo.InProgressShards = {};
        buildInfo.ToUploadShards = {};

        ToTabletSend.clear();
        Self->IndexBuildPipes.CloseAll(BuildId, ctx);
    }

    template<typename Send>
    bool SendToShards(TIndexBuildInfo& buildInfo, Send&& send) {
        while (!buildInfo.ToUploadShards.empty() && buildInfo.InProgressShards.size() < buildInfo.MaxInProgressShards) {
            auto shardIdx = buildInfo.ToUploadShards.front();
            buildInfo.ToUploadShards.pop_front();
            buildInfo.InProgressShards.emplace(shardIdx);
            send(shardIdx);
        }

        return buildInfo.InProgressShards.empty() && buildInfo.ToUploadShards.empty();
    }

    void AddShard(TIndexBuildInfo& buildInfo, const TShardIdx& idx, const TIndexBuildShardStatus& status) {
        switch (status.Status) {
            case NKikimrIndexBuilder::EBuildStatus::INVALID:
            case NKikimrIndexBuilder::EBuildStatus::ACCEPTED:
            case NKikimrIndexBuilder::EBuildStatus::IN_PROGRESS:
            case NKikimrIndexBuilder::EBuildStatus::ABORTED:
                buildInfo.ToUploadShards.emplace_back(idx);
                break;
            case NKikimrIndexBuilder::EBuildStatus::DONE:
                buildInfo.DoneShards.emplace_back(idx);
                break;
            case NKikimrIndexBuilder::EBuildStatus::BUILD_ERROR:
            case NKikimrIndexBuilder::EBuildStatus::BAD_REQUEST:
                Y_ENSURE(false, "Unreachable");
        }
    }

    bool NoShardsAdded(TIndexBuildInfo& buildInfo) {
        return buildInfo.DoneShards.empty() && buildInfo.InProgressShards.empty() && buildInfo.ToUploadShards.empty();
    }

    void AddAllShards(TIndexBuildInfo& buildInfo) {
        ToTabletSend.clear();
        Self->IndexBuildPipes.CloseAll(BuildId, Self->ActorContext());

        for (const auto& [idx, status] : buildInfo.Shards) {
            AddShard(buildInfo, idx, status);
        }
    }

    void AddGlobalShardsForCurrentParent(TIndexBuildInfo& buildInfo) {
        Y_ENSURE(NoShardsAdded(buildInfo));
        auto it = buildInfo.Cluster2Shards.lower_bound(buildInfo.KMeans.Parent);
        Y_ENSURE(it != buildInfo.Cluster2Shards.end());
        if (it->second.Shards.size() > 1) {
            for (const auto& idx : it->second.Shards) {
                const auto& status = buildInfo.Shards.at(idx);
                AddShard(buildInfo, idx, status);
            }
        }
    }

    void AddLocalClusters(TIndexBuildInfo& buildInfo) {
        Y_ENSURE(NoShardsAdded(buildInfo));
        for (const auto& [to, state] : buildInfo.Cluster2Shards) {
            if (state.Shards.size() == 1) {
                const auto* status = buildInfo.Shards.FindPtr(state.Shards[0]);
                Y_ENSURE(status);
                AddShard(buildInfo, state.Shards[0], *status);
            }
        }
    }

    bool FillSecondaryIndex(TIndexBuildInfo& buildInfo) {
        YDB_LOG_DEBUG(LogPrefix << "FillSecondaryIndex Start");

        if (NoShardsAdded(buildInfo)) {
            AddAllShards(buildInfo);
        }

        auto done = SendToShards(buildInfo, [&](TShardIdx shardIdx) { SendBuildSecondaryIndexRequest(shardIdx, buildInfo); }) &&
               buildInfo.DoneShards.size() == buildInfo.Shards.size();

        if (done) {
            YDB_LOG_DEBUG(LogPrefix << "FillSecondaryIndex Done");
        }

        return done;
    }

    bool ValidateSecondaryUniqueIndex(TIndexBuildInfo& buildInfo, TString& errorDesc) {
        YDB_LOG_DEBUG(LogPrefix << "ValidateSecondaryUniqueIndex Start");

        if (NoShardsAdded(buildInfo)) {
            AddAllShards(buildInfo);
        }

        if (buildInfo.SubState == TIndexBuildInfo::ESubState::UniqConsistentValidation) {
            auto path = GetBuildPath(Self, buildInfo, NTableIndex::ImplTable);
            if (!Self->HasTableSnapshot(path->PathId)) {
                errorDesc = "Consistent validation requested, but index table snapshot is not found";
                return true;
            }
        }

        auto done = SendToShards(buildInfo, [&](TShardIdx shardIdx) { SendValidateUniqueIndexRequest(shardIdx, buildInfo); }) &&
               buildInfo.DoneShards.size() == buildInfo.Shards.size();

        if (done) {
            YDB_LOG_DEBUG(LogPrefix << "ValidateSecondaryUniqueIndex Done");
        }

        return done;
    }

    bool FillSecondaryUniqueIndex(TTransactionContext& txc, TIndexBuildInfo& buildInfo) {
        switch (buildInfo.SubState) {
        case TIndexBuildInfo::ESubState::None: {
            if (FillSecondaryIndex(buildInfo)) {
                ClearAfterFill(TActivationContext::AsActorContext(), buildInfo);

                // After filling unique index we need to validate it.
                // This includes:
                // - Locking index shards
                // - Publishing shadow data and creating a consistent snapshot if enabled
                // - Validating each index shard for index keys uniqueness
                // - Applying cross-shard validation
                NIceDb::TNiceDb db{txc.DB};
                if (Self->EnableOnlineAddUniqueIndex) {
                    buildInfo.SubState = TIndexBuildInfo::ESubState::PrepareValidation;
                } else {
                    buildInfo.SubState = TIndexBuildInfo::ESubState::UniqIndexValidation;
                    Self->PersistBuildIndexShardStatusReset(db, buildInfo);
                }
                Self->PersistBuildIndexState(db, buildInfo);
                ChangeState(BuildId, TIndexBuildInfo::EState::LockBuild);
                Progress(BuildId);
            }
            return false;
        }
        case TIndexBuildInfo::ESubState::PrepareValidation: {
            // LockBuild from above finishes here at Filling again
            // Switch to PrepareValidation + UniqConsistentValidation, it will also finish at Filling
            NIceDb::TNiceDb db{txc.DB};
            if (buildInfo.SubState == TIndexBuildInfo::ESubState::PrepareValidation) {
                buildInfo.SubState = TIndexBuildInfo::ESubState::UniqConsistentValidation;
            } else {
                buildInfo.SubState = TIndexBuildInfo::ESubState::UniqIndexValidation;
            }
            Self->PersistBuildIndexState(db, buildInfo);
            Self->PersistBuildIndexShardStatusReset(db, buildInfo);
            ChangeState(BuildId, TIndexBuildInfo::EState::PrepareValidation);
            Progress(BuildId);
            return false;
        }
        case TIndexBuildInfo::ESubState::UniqIndexValidation:
        case TIndexBuildInfo::ESubState::UniqConsistentValidation: {
            TString errorDesc;
            const bool done = ValidateSecondaryUniqueIndex(buildInfo, errorDesc);
            if (done &&
                (errorDesc != "" || !PerformCrossShardUniqIndexValidation(buildInfo, errorDesc))) {
                NIceDb::TNiceDb db(txc.DB);
                Self->PersistBuildIndexAddIssue(db, buildInfo, errorDesc);
                ChangeState(BuildId, TIndexBuildInfo::EState::Rejection_Applying);
                Progress(BuildId);
                return false;
            }
            return done;
        }
        default:
            Y_ENSURE(false, "Unknown index build sub-state");
        }
    }

    bool FillPrefixKMeans(TTransactionContext& txc, TIndexBuildInfo& buildInfo) {
        if (NoShardsAdded(buildInfo)) {
            AddAllShards(buildInfo);
        }
        size_t i = 0;
        for (auto& [shardIdx, shardStatus]: buildInfo.Shards) {
            shardStatus.Index = i++;
        }
        // Set correct start value for the prefix ID sequence
        if (!buildInfo.KMeans.AlterPrefixSequenceDone) {
            // Alter the sequence
            buildInfo.KMeans.AlterPrefixSequenceDone = true;
            NIceDb::TNiceDb db{txc.DB};
            ChangeState(BuildId, TIndexBuildInfo::EState::AlterSequence);
            Progress(BuildId);
            return false;
        }
        return SendToShards(buildInfo, [&](TShardIdx shardIdx) { SendPrefixKMeansRequest(shardIdx, buildInfo); }) &&
               buildInfo.DoneShards.size() == buildInfo.Shards.size();
    }

    bool FillLocalKMeans(TIndexBuildInfo& buildInfo) {
        if (NoShardsAdded(buildInfo)) {
            AddAllShards(buildInfo);
        }
        return SendToShards(buildInfo, [&](TShardIdx shardIdx) { SendKMeansLocalRequest(shardIdx, buildInfo); }) &&
               buildInfo.DoneShards.size() == buildInfo.Shards.size();
    }

    bool SendKMeansSample(TIndexBuildInfo& buildInfo) {
        if (buildInfo.Sample.MaxProbability == 0) {
            buildInfo.ToUploadShards.clear();
            buildInfo.InProgressShards.clear();
            return true;
        }
        return SendToShards(buildInfo, [&](TShardIdx shardIdx) { SendSampleKRequest(shardIdx, buildInfo); });
    }

    bool SendKMeansReshuffle(TIndexBuildInfo& buildInfo) {
        buildInfo.Sample.MakeStrictTop(buildInfo.KMeans.K);
        return SendToShards(buildInfo, [&](TShardIdx shardIdx) { SendKMeansReshuffleRequest(shardIdx, buildInfo); });
    }

    bool SendKMeansRecompute(TIndexBuildInfo& buildInfo) {
        return SendToShards(buildInfo, [&](TShardIdx shardIdx) { SendKMeansRecomputeRequest(shardIdx, buildInfo); });
    }

    bool SendKMeansFilter(TIndexBuildInfo& buildInfo) {
        if (NoShardsAdded(buildInfo)) {
            AddAllShards(buildInfo);
        }
        return SendToShards(buildInfo, [&](TShardIdx shardIdx) { SendKMeansFilterRequest(shardIdx, buildInfo); });
    }

    bool SendKMeansLocal(TIndexBuildInfo& buildInfo) {
        return SendToShards(buildInfo, [&](TShardIdx shardIdx) { SendKMeansLocalRequest(shardIdx, buildInfo); });
    }

    void StartKMeansBorderUpload(TIndexBuildInfo& buildInfo) {
        // Keep the durable filter phase and shard replies until the upload completes.
        // Older SchemeShards can replay the shards whose replies use compact borders.
        buildInfo.KMeans.State = TIndexBuildInfo::TKMeans::FilterBorders;
        buildInfo.Sample.State = TIndexBuildInfo::TSample::EState::Collect;
        Progress(BuildId);
    }

    bool SendKMeansBorders(TTransactionContext& txc, TIndexBuildInfo& buildInfo) {
        if (buildInfo.Sample.State == TIndexBuildInfo::TSample::EState::Collect) {
            YDB_LOG_DEBUG(LogPrefix << "FillVectorIndex FilterBorders ",
                {"buildInfo", buildInfo.DebugString()},
            );
            buildInfo.Sample.State = TIndexBuildInfo::TSample::EState::Upload;
            SendUploadKMeansBordersRequest(buildInfo);
            Progress(BuildId);
        } else if (buildInfo.Sample.State == TIndexBuildInfo::TSample::EState::Done) {
            YDB_LOG_DEBUG(LogPrefix << "FillVectorIndex FilterBorders Done ",
                {"buildInfo", buildInfo.DebugString()},
            );
            NIceDb::TNiceDb db{txc.DB};
            buildInfo.Processed += std::exchange(buildInfo.KMeans.BorderUploadMetering, {});
            if (buildInfo.DoneShards.empty()) {
                Self->PersistBuildIndexProcessed(db, buildInfo);
            } else {
                ClearDoneShards(txc, buildInfo);
            }
            buildInfo.SubState = TIndexBuildInfo::ESubState::None;
            Self->PersistBuildIndexState(db, buildInfo);
            for (ui32 row = 0; row < buildInfo.KMeans.FilterBorderRows.size(); ++row) {
                db.Table<Schema::KMeansTreeSample>().Key(buildInfo.Id, row).Delete();
            }
            buildInfo.KMeans.FilterBorderRows.clear();
            buildInfo.KMeans.EraseStoredCompactFilterBorders(db, buildInfo.Id);
            buildInfo.KMeans.StoredCompactFilterBorders.clear();
            buildInfo.Sample.Clear();
            return true;
        }
        // Wait for upload
        return false;
    }

    void PersistKMeansState(TTransactionContext& txc, TIndexBuildInfo& buildInfo) {
        NIceDb::TNiceDb db{txc.DB};
        Self->PersistBuildIndexKMeansState(db, buildInfo);
    }

    bool AutoSelectVectorSettings(TTransactionContext& txc, TIndexBuildInfo& buildInfo) {
        TString embeddingCopy;
        TVector<TCell> cells;
        for (const auto& [_, row] : buildInfo.Sample.Rows) {
            // The parsed cells point into `row`, which is alive here;
            // the embedding is copied out below.
            if (TSerializedCellVec::TryParseCells(row, cells)) {
                if (!cells.empty() && !cells[0].IsNull() && cells[0].Size() > 0) {
                    embeddingCopy = TString(cells[0].AsBuf());
                    break;
                }
            }
        }
        TStringBuf embedding = embeddingCopy;
        if (!embedding.empty()) {
            auto& settings = buildInfo.MutableVectorSettings();
            TString error;
            if (NKikimr::NKMeans::AutoSelectVectorSettings(*settings.mutable_settings(), embedding)) {
                buildInfo.Clusters = NKikimr::NKMeans::CreateClusters(
                    buildInfo.GetKMeansVectorSettings(), buildInfo.KMeans.Rounds, error);
            }
        }
        if (!buildInfo.Clusters) {
            NIceDb::TNiceDb db{txc.DB};
            Self->PersistBuildIndexAddIssue(db, buildInfo,
                "Cannot build vector index: "
                "no valid embedding found to auto-detect vector settings, "
                "please specify vector_type and vector_dimension manually");
            ChangeState(BuildId, TIndexBuildInfo::EState::Rejection_Applying);
            Progress(BuildId);
            return false;
        }
        {
            NIceDb::TNiceDb db(txc.DB);
            Self->PersistBuildIndexSpecializedDescription(db, buildInfo);
        }
        buildInfo.KMeans.NeedVectorAutodetect = false;
        buildInfo.Sample.Clear();
        return true;
    }

    void AddNextShardForAutodetect(TIndexBuildInfo& buildInfo) {
        for (const auto& [idx, status] : buildInfo.Shards) {
            if (buildInfo.InProgressShards.contains(idx)) {
                continue;
            }
            if (std::find(buildInfo.DoneShards.begin(), buildInfo.DoneShards.end(), idx) != buildInfo.DoneShards.end()) {
                continue;
            }
            AddShard(buildInfo, idx, status);
            return;
        }
    }

    bool DoVectorAutodetect(TTransactionContext& txc, TIndexBuildInfo& buildInfo, bool isPrefixed = false) {
        if (buildInfo.Sample.Rows.empty()) {
            if (isPrefixed) {
                if (NoShardsAdded(buildInfo)) {
                    AddNextShardForAutodetect(buildInfo);
                }
            }
            if (!buildInfo.ToUploadShards.empty()) {
                auto idx = buildInfo.ToUploadShards.front();
                buildInfo.ToUploadShards.pop_front();
                buildInfo.InProgressShards.emplace(idx);
                SendVectorAutodetectRequest(idx, buildInfo);
                return false;
            }
            YDB_LOG_ERROR(LogPrefix << "FillPrefixedVectorIndex Autodetect: no shards available");
            buildInfo.KMeans.NeedVectorAutodetect = false;
            NIceDb::TNiceDb db{txc.DB};
            Self->PersistBuildIndexAddIssue(db, buildInfo,
                "Cannot build vector index: table is empty and vector_type/vector_dimension were not specified");
            ChangeState(BuildId, TIndexBuildInfo::EState::Rejection_Applying);
            Progress(BuildId);
            return false;
        } else {
            AutoSelectVectorSettings(txc, buildInfo);
            ClearDoneShards(txc, buildInfo);
            buildInfo.InProgressShards.clear();
            buildInfo.ToUploadShards.clear();
        }
        return true;
    }

    bool FillPrefixedVectorIndex(TTransactionContext& txc, TIndexBuildInfo& buildInfo) {
        YDB_LOG_DEBUG(LogPrefix << "FillPrefixedVectorIndex Start ",
            {"buildInfo", buildInfo.DebugString()},
        );

        if (buildInfo.KMeans.State == TIndexBuildInfo::TKMeans::Delta) {
            return FillVectorIndexDelta(buildInfo);
        }

        if (buildInfo.KMeans.Level == 1) {
            if (buildInfo.KMeans.NeedVectorAutodetect) {
                if (!DoVectorAutodetect(txc, buildInfo, true)) {
                    return false;
                }
            }

            if (!FillSecondaryIndex(buildInfo)) {
                return false;
            }
            YDB_LOG_DEBUG(LogPrefix << "FillPrefixedVectorIndex DoneLevel ",
                {"buildInfo", buildInfo.DebugString()},
            );

            const ui64 doneShards = buildInfo.DoneShards.size();
            ClearDoneShards(txc, buildInfo);
            // it's approximate but upper bound, so it's ok
            buildInfo.KMeans.TableSize = std::max<ui64>(1, buildInfo.Processed.GetUploadRows());
            buildInfo.KMeans.PrefixIndexDone(doneShards);
            buildInfo.KMeans.State = TIndexBuildInfo::TKMeans::MultiLocal;
            YDB_LOG_DEBUG(LogPrefix << "FillPrefixedVectorIndex PrefixIndexDone ",
                {"buildInfo", buildInfo.DebugString()},
            );

            PersistKMeansState(txc, buildInfo);
            NIceDb::TNiceDb db{txc.DB};
            Self->PersistBuildIndexShardStatusReset(db, buildInfo);
            ChangeState(BuildId, TIndexBuildInfo::EState::CreateBuild);
            Progress(BuildId);
            return false;
        } else if (buildInfo.KMeans.State == TIndexBuildInfo::TKMeans::Filter) {
            bool filled = SendKMeansFilter(buildInfo);
            if (!filled) {
                return false;
            }
            StartKMeansBorderUpload(buildInfo);
            return false;
        } else if (buildInfo.KMeans.State == TIndexBuildInfo::TKMeans::FilterBorders) {
            if (!SendKMeansBorders(txc, buildInfo)) {
                return false;
            }
            // continue to NextLevel
        } else {
            Y_ENSURE(buildInfo.KMeans.State == TIndexBuildInfo::TKMeans::MultiLocal);
            bool filled = buildInfo.KMeans.Level == 2
                ? FillPrefixKMeans(txc, buildInfo)
                : FillLocalKMeans(buildInfo);
            if (!filled) {
                return false;
            }
            if (buildInfo.KMeans.OverlapClusters > 1) {
                YDB_LOG_DEBUG(LogPrefix << "FillPrefixedVectorIndex Filter ",
                    {"buildInfo", buildInfo.DebugString()},
                );
                buildInfo.KMeans.State = TIndexBuildInfo::TKMeans::Filter;
                PersistKMeansState(txc, buildInfo);
                ClearDoneShards(txc, buildInfo);
                NIceDb::TNiceDb db{txc.DB};
                Self->PersistBuildIndexShardStatusReset(db, buildInfo);
                ChangeState(BuildId, TIndexBuildInfo::EState::DropBuild);
                Progress(BuildId);
                return false;
            }
            // continue to NextLevel
        }

        YDB_LOG_DEBUG(LogPrefix << "FillPrefixedVectorIndex DoneLevel ",
            {"buildInfo", buildInfo.DebugString()},
        );

        ClearDoneShards(txc, buildInfo);
        const bool needsAnotherLevel = buildInfo.KMeans.NextLevel();
        buildInfo.KMeans.State = TIndexBuildInfo::TKMeans::MultiLocal;
        if (buildInfo.KMeans.Level == 2) {
            buildInfo.KMeans.Parent = buildInfo.KMeans.ParentEnd();
        }
        YDB_LOG_DEBUG(LogPrefix << "FillPrefixedVectorIndex NextLevel ",
            {"buildInfo", buildInfo.DebugString()},
        );

        PersistKMeansState(txc, buildInfo);
        NIceDb::TNiceDb db{txc.DB};
        Self->PersistBuildIndexShardStatusReset(db, buildInfo);
        if (!needsAnotherLevel) {
            YDB_LOG_DEBUG(LogPrefix << "FillPrefixedVectorIndex Done ",
                {"buildInfo", buildInfo.DebugString()},
            );
            return true;
        }
        ChangeState(BuildId, TIndexBuildInfo::EState::DropBuild);
        Progress(BuildId);
        return false;
    }

    void EnsureDeltaSnapshots(TIndexBuildInfo& buildInfo) {
        if (!buildInfo.DeltaSnapshotTxId) {
            // The prepare operation's tx id is kept in ApplyTxId until delta scans finish.
            buildInfo.DeltaSnapshotTxId = buildInfo.ApplyTxId;
        }
        Y_ENSURE(buildInfo.DeltaSnapshotTxId);

        if (!buildInfo.DeltaSnapshotStep) {
            auto it = Self->SnapshotsStepIds.find(buildInfo.DeltaSnapshotTxId);
            Y_ENSURE(it != Self->SnapshotsStepIds.end());
            buildInfo.DeltaSnapshotStep = it->second;
        }
        Y_ENSURE(buildInfo.DeltaSnapshotStep);

        Y_ENSURE(buildInfo.InitiateTxId);
        Y_ENSURE(Self->SnapshotsStepIds.contains(buildInfo.InitiateTxId));
    }

    void SendDeltaKMeansRequest(TShardIdx shardIdx, TIndexBuildInfo& buildInfo) {
        Y_ENSURE(buildInfo.IsBuildVectorIndex());
        EnsureDeltaSnapshots(buildInfo);

        auto ev = MakeHolder<TEvDataShard::TEvDeltaKMeansRequest>();
        ev->Record.SetId(ui64(BuildId));

        buildInfo.TablePathId.ToProto(ev->Record.MutablePathId());

        ev->Record.SetFromSnapshotTxId(ui64(buildInfo.InitiateTxId));
        ev->Record.SetFromSnapshotStep(ui64(Self->SnapshotsStepIds.at(buildInfo.InitiateTxId)));
        ev->Record.SetToSnapshotTxId(ui64(buildInfo.DeltaSnapshotTxId));
        ev->Record.SetToSnapshotStep(ui64(buildInfo.DeltaSnapshotStep));

        *ev->Record.MutableSettings() = buildInfo.GetKMeansVectorSettings();
        ev->Record.SetIndexType(buildInfo.IndexType);

        auto path = TPath::Init(buildInfo.TablePathId, Self).Dive(buildInfo.GetBuildIndexName());
        ev->Record.SetOutputName(path.Dive(NTableIndex::NKMeans::PostingTable).PathString());
        ev->Record.SetLevelName(path.Rise().Dive(NTableIndex::NKMeans::LevelTable).PathString());
        if (buildInfo.IsBuildPrefixedVectorIndex()) {
            ev->Record.SetPrefixName(path.Rise().Dive(NTableIndex::NKMeans::PrefixTable).PathString());
            Y_ENSURE(buildInfo.IndexColumns.size() >= 2);
            ev->Record.SetPrefixColumns(buildInfo.IndexColumns.size() - 1);
            for (size_t i = 0; i + 1 < buildInfo.IndexColumns.size(); ++i) {
                ev->Record.AddPrefixColumnNames(buildInfo.IndexColumns[i]);
            }
        }

        ev->Record.SetEmbeddingColumn(buildInfo.IndexColumns.back());
        *ev->Record.MutableDataColumns() = {
            buildInfo.DataColumns.begin(), buildInfo.DataColumns.end()
        };

        ev->Record.SetDatabaseName(CanonizePath(Self->RootPathElements));
        ev->Record.SetOverlapClusters(buildInfo.KMeans.OverlapClusters);
        ev->Record.SetOverlapRatio(buildInfo.KMeans.OverlapRatio);

        auto shardId = FillScanRequestCommon<false>(ev->Record, shardIdx, buildInfo);
        {
            auto& shardStatus = buildInfo.Shards.at(shardIdx);
            if (shardStatus.LastKeyAck) {
                TSerializedCellVec lastKey{shardStatus.LastKeyAck};
                TSerializedTableRange range{lastKey.GetCells(), false, {}, false};
                range.Serialize(*ev->Record.MutableKeyRange());
            } else {
                shardStatus.Range.Serialize(*ev->Record.MutableKeyRange());
            }
        }

        YDB_LOG_NOTICE(LogPrefix << "TTxBuildProgress: TEvDeltaKMeansRequest",
            {"record", ev->Record.ShortDebugString()},
        );

        ToTabletSend.emplace(shardId, std::move(ev));
    }

    bool FillVectorIndexDelta(TIndexBuildInfo& buildInfo) {
        Y_ENSURE(buildInfo.IsBuildVectorIndex());
        Y_ENSURE(buildInfo.KMeans.State == TIndexBuildInfo::TKMeans::Delta);

        EnsureDeltaSnapshots(buildInfo);
        Y_ENSURE(!buildInfo.Shards.empty());

        if (NoShardsAdded(buildInfo)) {
            AddAllShards(buildInfo);
        }

        const bool done = SendToShards(buildInfo, [&](TShardIdx idx) { SendDeltaKMeansRequest(idx, buildInfo); })
            && buildInfo.DoneShards.size() == buildInfo.Shards.size();

        if (done) {
            YDB_LOG_DEBUG(LogPrefix << "FillVectorIndexDelta Done ",
                {"buildInfo", buildInfo.DebugString()},
            );
        }

        return done;
    }

    bool FillVectorIndex(TTransactionContext& txc, TIndexBuildInfo& buildInfo) {
        YDB_LOG_DEBUG(LogPrefix << "FillVectorIndex Start ",
            {"buildInfo", buildInfo.DebugString()},
        );

        if (buildInfo.KMeans.State == TIndexBuildInfo::TKMeans::Delta) {
            return FillVectorIndexDelta(buildInfo);
        }

        // (Sample -> Recompute* -> Reshuffle -> UploadClusters)* -> MultiLocal -> (Filter)? -> NextLevel
        if (buildInfo.KMeans.State == TIndexBuildInfo::TKMeans::Sample ||
            buildInfo.KMeans.State == TIndexBuildInfo::TKMeans::UploadClusters) {
            return FillVectorIndexSamples(txc, buildInfo);
        } else if (buildInfo.KMeans.State == TIndexBuildInfo::TKMeans::Recompute) {
            if (NoShardsAdded(buildInfo)) {
                AddGlobalShardsForCurrentParent(buildInfo);
            }
            if (!SendKMeansRecompute(buildInfo)) {
                return false;
            }
            ClearDoneShards(txc, buildInfo);
            // Finalize cluster aggregation and move them to KMeansTreeSample
            NIceDb::TNiceDb db{txc.DB};
            bool lastRound = buildInfo.Clusters->NextRound();
            Self->PersistBuildIndexClustersToSample(db, buildInfo);
            if (!lastRound) {
                // Recompute again
                buildInfo.KMeans.Round++;
            } else {
                // Cluster generation completed, go to Reshuffle
                // We don't need old cluster sizes anymore so we use them to store non-empty cluster info
                auto n = buildInfo.Clusters->GetClusters().size();
                for (ui32 i = 0; i < n; i++) {
                    buildInfo.Clusters->SetClusterSize(i, 0);
                    Self->PersistBuildIndexClusterSize(db, buildInfo, i);
                }
                buildInfo.KMeans.State = TIndexBuildInfo::TKMeans::Reshuffle;
            }
            YDB_LOG_DEBUG(LogPrefix << "FillVectorIndex NextState ",
                {"buildInfo", buildInfo.DebugString()},
            );
            PersistKMeansState(txc, buildInfo);
            Progress(BuildId);
            return false;
        } else if (buildInfo.KMeans.State == TIndexBuildInfo::TKMeans::ReshuffleLegacy ||
            buildInfo.KMeans.State == TIndexBuildInfo::TKMeans::Reshuffle) {
            if (NoShardsAdded(buildInfo)) {
                AddGlobalShardsForCurrentParent(buildInfo);
            }
            if (!SendKMeansReshuffle(buildInfo)) {
                return false;
            }
            ClearDoneShards(txc, buildInfo);
            if (buildInfo.KMeans.State == TIndexBuildInfo::TKMeans::Reshuffle) {
                // Upload from Collect state to mimic the behaviour after a possible schemeshard restart
                buildInfo.KMeans.State = TIndexBuildInfo::TKMeans::UploadClusters;
                buildInfo.Sample.State = TIndexBuildInfo::TSample::EState::Collect;
                PersistKMeansState(txc, buildInfo);
                Progress(BuildId);
                return false;
            } else {
                buildInfo.Sample.Clear();
                NIceDb::TNiceDb db{txc.DB};
                Self->PersistBuildIndexSampleForget(db, buildInfo);
                return FillVectorIndexNextParent(txc, buildInfo);
            }
        } else if (buildInfo.KMeans.State == TIndexBuildInfo::TKMeans::MultiLocal) {
            if (!SendKMeansLocal(buildInfo)) {
                return false;
            }
            ClearDoneShards(txc, buildInfo);
            return FillVectorIndexNextParent(txc, buildInfo);
        } else if (buildInfo.KMeans.State == TIndexBuildInfo::TKMeans::Filter) {
            if (!SendKMeansFilter(buildInfo)) {
                return false;
            }
            StartKMeansBorderUpload(buildInfo);
            return false;
        } else if (buildInfo.KMeans.State == TIndexBuildInfo::TKMeans::FilterBorders) {
            if (!SendKMeansBorders(txc, buildInfo)) {
                return false;
            }
            return FillVectorIndexNextLevel(txc, buildInfo);
        }
        Y_ENSURE(false, "Unknown vector index build state");
    }

    bool FillVectorIndexSamples(TTransactionContext& txc, TIndexBuildInfo& buildInfo) {
        if (buildInfo.KMeans.State == TIndexBuildInfo::TKMeans::Sample &&
            buildInfo.Sample.State == TIndexBuildInfo::TSample::EState::Collect) {
            if (NoShardsAdded(buildInfo)) {
                AddGlobalShardsForCurrentParent(buildInfo);
                if (!buildInfo.DoneShards.size() && !buildInfo.ToUploadShards.size()) {
                    // No "global" shards to handle - parent only has 1 shard,
                    // it will be handled during the MultiLocal phase.
                    // For single shard tables, autodetect vector settings before proceeding.
                    if (buildInfo.KMeans.NeedVectorAutodetect) {
                        if (buildInfo.Sample.Rows.empty()) {
                            auto it = buildInfo.Cluster2Shards.lower_bound(buildInfo.KMeans.Parent);
                            Y_ENSURE(it != buildInfo.Cluster2Shards.end());
                            Y_ENSURE(it->second.Shards.size() == 1);
                            const auto& idx = it->second.Shards[0];
                            buildInfo.InProgressShards.emplace(idx);
                            SendVectorAutodetectRequest(idx, buildInfo);
                            return false;
                        } else if (!AutoSelectVectorSettings(txc, buildInfo)) {
                            return false;
                        }
                    }
                    return FillVectorIndexNextParent(txc, buildInfo);
                }
                // Otherwise, we collect samples
                YDB_LOG_DEBUG(LogPrefix << "FillVectorIndex Samples ",
                    {"buildInfo", buildInfo.DebugString()},
                );
            }

            if (buildInfo.KMeans.NeedVectorAutodetect) {
                if (DoVectorAutodetect(txc, buildInfo, false)) {
                    Progress(BuildId);
                }
                return false;
            }

            if (!SendKMeansSample(buildInfo)) {
                return false;
            }
            ClearDoneShards(txc, buildInfo);
            if (buildInfo.Sample.Rows.empty()) {
                // No samples
                if (buildInfo.KMeans.Parent == 0) {
                    // Index is empty - add 1 leaf cluster for future index updates
                    buildInfo.KMeans.IsEmpty = true;
                    PersistKMeansState(txc, buildInfo);
                    return FillVectorIndexNextParent(txc, buildInfo);
                }
                // No data for a specific cluster - should not happen
                // Supported to not crash if we have duplicate clusters for some reason
                return FillVectorIndexNextParent(txc, buildInfo);
            }
            if (!buildInfo.Clusters) {
                TStringBuf embedding;
                TString embeddingCopy;
                TVector<TCell> cells;
                for (const auto& [_, row] : buildInfo.Sample.Rows) {
                    // The parsed cells point into `row`, which is alive here;
                    // the embedding is copied out below.
                    if (TSerializedCellVec::TryParseCells(row, cells)) {
                        if (!cells.empty() && !cells[0].IsNull() && cells[0].Size() > 0) {
                            embeddingCopy = TString(cells[0].AsBuf());
                            break;
                        }
                    }
                }
                embedding = embeddingCopy;
                if (!embedding.empty()) {
                    auto& settings = buildInfo.MutableVectorSettings();
                    TString error;
                    if (!NKikimr::NKMeans::AutoSelectVectorSettings(*settings.mutable_settings(), embedding)) {
                        error = "Failed to autodetect vector index settings, please set up vector_dimensions and vector_type manually";
                    } else {
                        buildInfo.Clusters = NKikimr::NKMeans::CreateClusters(
                            buildInfo.GetKMeansVectorSettings(), buildInfo.KMeans.Rounds, error);
                    }
                }

                if (!buildInfo.Clusters) {
                    NIceDb::TNiceDb db{txc.DB};
                    Self->PersistBuildIndexAddIssue(db, buildInfo,
                        "Cannot build vector index: "
                        "no valid embedding found to auto-detect vector settings, "
                        "please specify vector_type and vector_dimension manually");
                    ChangeState(BuildId, TIndexBuildInfo::EState::Rejection_Applying);
                    Progress(BuildId);
                    return false;
                }
            }

            if (buildInfo.KMeans.Parent == 0) {
                // Persist autodetected settings
                // We check parent to prevent multiply time rewrite same thing
                NIceDb::TNiceDb db(txc.DB);
                Self->PersistBuildIndexSpecializedDescription(db, buildInfo);
            }

            // Initialize Clusters
            NIceDb::TNiceDb db(txc.DB);
            buildInfo.Sample.MakeStrictTop(buildInfo.KMeans.K);
            Y_ENSURE(buildInfo.Sample.Rows.size() <= buildInfo.KMeans.K);
            Self->PersistBuildIndexSampleToClusters(db, buildInfo);
            buildInfo.Clusters->SetRound(1);
            if (buildInfo.KMeans.Rounds > 1) {
                YDB_LOG_DEBUG(LogPrefix << "FillVectorIndex Recompute ",
                    {"buildInfo", buildInfo.DebugString()},
                );
                buildInfo.KMeans.State = TIndexBuildInfo::TKMeans::Recompute;
                buildInfo.KMeans.Round = 1;
            } else {
                // Go directly to Reshuffle without Recompute
                // We don't need old cluster sizes anymore so we use them to store non-empty cluster info
                buildInfo.KMeans.State = TIndexBuildInfo::TKMeans::Reshuffle;
                auto n = buildInfo.Clusters->GetClusters().size();
                for (ui32 i = 0; i < n; i++) {
                    buildInfo.Clusters->SetClusterSize(i, 0);
                    Self->PersistBuildIndexClusterSize(db, buildInfo, i);
                }
                YDB_LOG_DEBUG(LogPrefix << "FillVectorIndex NextState ",
                    {"buildInfo", buildInfo.DebugString()},
                );
            }
            PersistKMeansState(txc, buildInfo);
            Progress(BuildId);
            return false;
        } else if (buildInfo.KMeans.State == TIndexBuildInfo::TKMeans::UploadClusters &&
            buildInfo.Sample.State == TIndexBuildInfo::TSample::EState::Collect) {
            YDB_LOG_DEBUG(LogPrefix << "FillVectorIndex SendUploadClusters ",
                {"buildInfo", buildInfo.DebugString()},
            );
            buildInfo.Sample.State = TIndexBuildInfo::TSample::EState::Upload;
            SendUploadClustersRequest(buildInfo);
            Progress(BuildId);
            return false;
        } else if (buildInfo.Sample.State == TIndexBuildInfo::TSample::EState::Upload) {
            // Just wait until samples are uploaded (saved)
            return false;
        } else if (buildInfo.Sample.State == TIndexBuildInfo::TSample::EState::Done) {
            if (buildInfo.Sample.Rows.empty() && buildInfo.KMeans.Parent == 0) {
                // Done
                return true;
            }
            if (buildInfo.KMeans.State != TIndexBuildInfo::TKMeans::UploadClusters) {
                // Legacy path - reshuffle after uploading clusters in Sample+Upload state
                buildInfo.KMeans.State = TIndexBuildInfo::TKMeans::Reshuffle;
                YDB_LOG_DEBUG(LogPrefix << "FillVectorIndex NextState ",
                    {"buildInfo", buildInfo.DebugString()},
                );
                PersistKMeansState(txc, buildInfo);
                Progress(BuildId);
                return false;
            }
            // New path - reshuffle is already finished before uploading, continue to the next parent
            buildInfo.Sample.Clear();
            NIceDb::TNiceDb db{txc.DB};
            Self->PersistBuildIndexSampleForget(db, buildInfo);
            return FillVectorIndexNextParent(txc, buildInfo);
        }
        Y_ENSURE(false, "Unknown vector index sample state");
    }

    bool FillVectorIndexNextParent(TTransactionContext& txc, TIndexBuildInfo& buildInfo) {
        if (buildInfo.KMeans.NextParent()) {
            buildInfo.KMeans.State = TIndexBuildInfo::TKMeans::Sample;
            YDB_LOG_DEBUG(LogPrefix << "FillVectorIndex NextParent ",
                {"buildInfo", buildInfo.DebugString()},
            );
            PersistKMeansState(txc, buildInfo);
            Progress(BuildId);
            return false;
        }

        if (!buildInfo.Cluster2Shards.empty()) {
            AddLocalClusters(buildInfo);
            buildInfo.Cluster2Shards.clear();
            if (!buildInfo.ToUploadShards.empty()) {
                YDB_LOG_DEBUG(LogPrefix << "FillVectorIndex MultiKMeans ",
                    {"buildInfo", buildInfo.DebugString()},
                );
                buildInfo.KMeans.State = TIndexBuildInfo::TKMeans::MultiLocal;
                PersistKMeansState(txc, buildInfo);
                Progress(BuildId);
                return false;
            }
        }

        return FillVectorIndexFilter(txc, buildInfo);
    }

    bool FillVectorIndexFilter(TTransactionContext& txc, TIndexBuildInfo& buildInfo) {
        if (!buildInfo.KMeans.IsEmpty && buildInfo.KMeans.OverlapClusters > 1 && buildInfo.KMeans.Levels > 1) {
            YDB_LOG_DEBUG(LogPrefix << "FillVectorIndex Filter ",
                {"buildInfo", buildInfo.DebugString()},
            );
            buildInfo.KMeans.State = TIndexBuildInfo::TKMeans::Filter;
            ClearDoneShards(txc, buildInfo);
            NIceDb::TNiceDb db(txc.DB);
            Self->PersistBuildIndexShardStatusReset(db, buildInfo);
            ChangeState(BuildId, buildInfo.KMeans.Level > 1
                ? TIndexBuildInfo::EState::DropBuild
                : TIndexBuildInfo::EState::CreateBuild);
            PersistKMeansState(txc, buildInfo);
            Progress(BuildId);
            return false;
        }

        return FillVectorIndexNextLevel(txc, buildInfo);
    }

    bool FillVectorIndexNextLevel(TTransactionContext& txc, TIndexBuildInfo& buildInfo) {
        if (!buildInfo.KMeans.IsEmpty && buildInfo.KMeans.NextLevel()) {
            buildInfo.KMeans.State = TIndexBuildInfo::TKMeans::Sample;
            YDB_LOG_DEBUG(LogPrefix << "FillVectorIndex NextLevel ",
                {"buildInfo", buildInfo.DebugString()},
            );
            PersistKMeansState(txc, buildInfo);
            NIceDb::TNiceDb db{txc.DB};
            Self->PersistBuildIndexShardStatusReset(db, buildInfo);
            ChangeState(BuildId, buildInfo.KMeans.Level > 2 || buildInfo.KMeans.OverlapClusters > 1 && buildInfo.KMeans.Levels > 1
                ? TIndexBuildInfo::EState::DropBuild
                : TIndexBuildInfo::EState::CreateBuild);
            Progress(BuildId);
            return false;
        }

        if (buildInfo.KMeans.IsEmpty) {
            if (!buildInfo.Clusters) {
                NIceDb::TNiceDb db{txc.DB};
                Self->PersistBuildIndexAddIssue(db, buildInfo,
                    "Cannot build vector index: table is empty and vector_type/vector_dimension were not specified");
                ChangeState(BuildId, TIndexBuildInfo::EState::Rejection_Applying);
                Progress(BuildId);
                return false;
            }
            if (buildInfo.Sample.State == TIndexBuildInfo::TSample::EState::Collect) {
                YDB_LOG_DEBUG(LogPrefix << "FillVectorIndex UploadEmpty ",
                    {"buildInfo", buildInfo.DebugString()},
                );
                buildInfo.Sample.State = TIndexBuildInfo::TSample::EState::Upload;
                SendUploadClustersRequest(buildInfo);
                return false;
            } else if (buildInfo.Sample.State == TIndexBuildInfo::TSample::EState::Upload) {
                // Wait
                return false;
            } else if (buildInfo.Sample.State == TIndexBuildInfo::TSample::EState::Done) {
                // Pass through
            } else {
                Y_ENSURE(false, "Unknown vector index sample state");
            }
        }

        YDB_LOG_DEBUG(LogPrefix << "FillVectorIndex Done ",
            {"buildInfo", buildInfo.DebugString()},
        );
        return true;
    }

    void ChangeToFulltextDictionary(TTransactionContext& txc, TIndexBuildInfo& buildInfo) {
        ClearDoneShards(txc, buildInfo);
        NIceDb::TNiceDb db{txc.DB};
        buildInfo.SubState = TIndexBuildInfo::ESubState::FulltextIndexDictionary;
        Self->PersistBuildIndexState(db, buildInfo);
        Self->PersistBuildIndexShardStatusReset(db, buildInfo);
        ChangeState(BuildId, TIndexBuildInfo::EState::LockBuild);
        Progress(BuildId);
    }

    void ChangeToFulltextDone(TTransactionContext& txc, TIndexBuildInfo& buildInfo) {
        ClearDoneShards(txc, buildInfo);
        NIceDb::TNiceDb db{txc.DB};
        buildInfo.SubState = TIndexBuildInfo::ESubState::None;
        Self->PersistBuildIndexState(db, buildInfo);
        Self->PersistBuildIndexShardStatusReset(db, buildInfo);
    }

    bool FillFulltextIndex(TTransactionContext& txc, TIndexBuildInfo& buildInfo) {
        // SubState flow:
        // ("None" = "Posting")
        // - GlobalFulltextPlain / GlobalJson:
        //   None -> END
        // - GlobalFulltextRelevance:
        //   None -> Stats -> Dict -> Borders -> END
        // - GlobalFulltextCompact / GlobalJsonCompact:
        //   None -> Dict -> END
        // - rowid GlobalFulltextCompact / rowid GlobalJsonCompact:
        //   RowIdSrc -> None -> Dict -> END
        // - GlobalFulltextCompactRelevance:
        //   None -> Stats -> Dict -> END
        // - rowid GlobalFulltextCompactRelevance:
        //   RowIdSrc -> None -> Stats -> Dict -> END
        // - prefixed GlobalFulltextCompactRelevance:
        //   None -> Dict -> PrefixBorders -> END
        // - prefixed rowid GlobalFulltextCompactRelevance:
        //   RowIdSrc -> None -> Dict -> PrefixBorders -> END

        bool done = false;

        switch (buildInfo.SubState) {
        case TIndexBuildInfo::ESubState::FulltextRowIdSrc:
            // Compact rowid-mode prepass: copy the main table into the row-id source table (a generic
            // secondary-index build over __ydb_row_id), then go back through CreateBuild (to build the
            // 0build posting table) and the posting fill.
            YDB_LOG_DEBUG(LogPrefix << "FillFulltextIndex RowIdSrc");
            if (NoShardsAdded(buildInfo)) {
                AddAllShards(buildInfo);
            }
            done = SendToShards(buildInfo, [&](TShardIdx shardIdx) { SendBuildFulltextRowIdSrcRequest(shardIdx, buildInfo); }) &&
                buildInfo.DoneShards.size() == buildInfo.Shards.size();
            if (done) {
                YDB_LOG_DEBUG(LogPrefix << "FillFulltextIndex RowIdSrc Done");
                ClearDoneShards(txc, buildInfo);
                NIceDb::TNiceDb db{txc.DB};
                buildInfo.SubState = TIndexBuildInfo::ESubState::None;
                Self->PersistBuildIndexState(db, buildInfo);
                Self->PersistBuildIndexShardStatusReset(db, buildInfo);
                ChangeState(BuildId, TIndexBuildInfo::EState::CreateBuild);
                Progress(BuildId);
                done = false;
            }
            break;
        case TIndexBuildInfo::ESubState::None:
            // Build "posting" table (token-documents)
            YDB_LOG_DEBUG(LogPrefix << "FillFulltextIndex Posting");
            if (NoShardsAdded(buildInfo)) {
                AddAllShards(buildInfo);
            }
            done = SendToShards(buildInfo, [&](TShardIdx shardIdx) { SendBuildFulltextIndexRequest(shardIdx, buildInfo); }) &&
                buildInfo.DoneShards.size() == buildInfo.Shards.size();
            if (done) {
                YDB_LOG_DEBUG(LogPrefix << "FillFulltextIndex Posting Done");
                if (buildInfo.IsBuildFulltextRelevance() && !buildInfo.IsBuildFulltextPrefixedRelevance()) {
                    NIceDb::TNiceDb db{txc.DB};
                    buildInfo.Sample.State = TIndexBuildInfo::TSample::EState::Collect;
                    buildInfo.SubState = TIndexBuildInfo::ESubState::FulltextIndexStats;
                    Self->PersistBuildIndexState(db, buildInfo);
                    Progress(BuildId);
                    done = false;
                } else if (buildInfo.IsBuildFulltextCompact() || buildInfo.IsBuildFulltextPrefixedRelevance()) {
                    ChangeToFulltextDictionary(txc, buildInfo);
                    done = false;
                }
            }
            break;
        case TIndexBuildInfo::ESubState::FulltextIndexStats:
            // Non-prefixed with relevance - index statistics table (DocCount & TotalDocLength)
            if (buildInfo.Sample.State == TIndexBuildInfo::TSample::EState::Collect) {
                YDB_LOG_DEBUG(LogPrefix << "FillFulltextIndex SendUploadStats ",
                    {"buildInfo", buildInfo.DebugString()},
                );
                buildInfo.Sample.State = TIndexBuildInfo::TSample::EState::Upload;
                SendUploadFulltextStatsRequest(buildInfo);
                Progress(BuildId);
            } else if (buildInfo.Sample.State == TIndexBuildInfo::TSample::EState::Done) {
                YDB_LOG_DEBUG(LogPrefix << "FillFulltextIndex UploadStats Done ",
                    {"buildInfo", buildInfo.DebugString()},
                );
                ChangeToFulltextDictionary(txc, buildInfo);
            }
            break;
        case TIndexBuildInfo::ESubState::FulltextIndexDictionary:
            // FulltextRelevance - build dictionary table
            // FulltextCompact - compact token table
            // Prefixed with relevance - per-prefix statistics table
            YDB_LOG_DEBUG(LogPrefix << "FillFulltextIndex Dictionary");
            if (NoShardsAdded(buildInfo)) {
                AddAllShards(buildInfo);
            }
            done = SendToShards(buildInfo, [&](TShardIdx shardIdx) { SendBuildFulltextDictRequest(shardIdx, buildInfo); }) &&
                buildInfo.DoneShards.size() == buildInfo.Shards.size();
            if (done) {
                YDB_LOG_DEBUG(LogPrefix << "FillFulltextIndex Dictionary Done");
                NIceDb::TNiceDb db{txc.DB};
                if (buildInfo.IndexType == NKikimrSchemeOp::EIndexType::EIndexTypeGlobalFulltextRelevance) {
                    buildInfo.Sample.State = TIndexBuildInfo::TSample::EState::Collect;
                    buildInfo.SubState = TIndexBuildInfo::ESubState::FulltextIndexBorders;
                    done = false;
                } else if (buildInfo.IsBuildFulltextPrefixedRelevance()) {
                    buildInfo.Sample.State = TIndexBuildInfo::TSample::EState::Collect;
                    buildInfo.SubState = TIndexBuildInfo::ESubState::FulltextIndexPrefixBorders;
                    done = false;
                } else {
                    buildInfo.SubState = TIndexBuildInfo::ESubState::None;
                    Self->PersistBuildIndexShardStatusReset(db, buildInfo);
                    done = true;
                }
                Self->PersistBuildIndexState(db, buildInfo);
                Progress(BuildId);
            }
            break;
        case TIndexBuildInfo::ESubState::FulltextIndexBorders:
            // FulltextRelevance - aggregate border values for token dictionary
            if (buildInfo.Sample.State == TIndexBuildInfo::TSample::EState::Collect) {
                YDB_LOG_DEBUG(LogPrefix << "FillFulltextIndex SendUploadBorders ",
                    {"buildInfo", buildInfo.DebugString()},
                );
                buildInfo.Sample.State = TIndexBuildInfo::TSample::EState::Upload;
                SendUploadFulltextBordersRequest(buildInfo);
                Progress(BuildId);
            } else if (buildInfo.Sample.State == TIndexBuildInfo::TSample::EState::Done) {
                YDB_LOG_DEBUG(LogPrefix << "FillFulltextIndex UploadBorders Done ",
                    {"buildInfo", buildInfo.DebugString()},
                );
                if (buildInfo.IsBuildFulltextPrefixedRelevance()) {
                    buildInfo.Sample.State = TIndexBuildInfo::TSample::EState::Collect;
                    buildInfo.SubState = TIndexBuildInfo::ESubState::FulltextIndexPrefixBorders;
                    NIceDb::TNiceDb db{txc.DB};
                    Self->PersistBuildIndexState(db, buildInfo);
                    Progress(BuildId);
                } else {
                    ChangeToFulltextDone(txc, buildInfo);
                    done = true;
                }
            }
            break;
        case TIndexBuildInfo::ESubState::FulltextIndexPrefixBorders:
            // Prefixed with relevance - aggregate border values for per-prefix statistics
            if (buildInfo.Sample.State == TIndexBuildInfo::TSample::EState::Collect) {
                YDB_LOG_DEBUG(LogPrefix << "FillFulltextIndex SendUploadPrefixBorders ",
                    {"buildInfo", buildInfo.DebugString()},
                );
                buildInfo.Sample.State = TIndexBuildInfo::TSample::EState::Upload;
                SendUploadFulltextPrefixBordersRequest(buildInfo);
                Progress(BuildId);
            } else if (buildInfo.Sample.State == TIndexBuildInfo::TSample::EState::Done) {
                YDB_LOG_DEBUG(LogPrefix << "FillFulltextIndex UploadPrefixBorders Done ",
                    {"buildInfo", buildInfo.DebugString()},
                );
                ChangeToFulltextDone(txc, buildInfo);
                done = true;
            }
            break;
        default:
            Y_ENSURE(false, "Unknown fulltext index build state");
        }

        if (done) {
            YDB_LOG_DEBUG(LogPrefix << "FillFulltextIndex Done");
        }

        return done;
    }

    bool FillIndex(TTransactionContext& txc, TIndexBuildInfo& buildInfo) {
        // for now build index impl tables don't need snapshot,
        // because they're used only by build index
        if (!buildInfo.IsBuildGeneratedColumn() && !buildInfo.SnapshotTxId
            && GetShardsPath(Self, buildInfo)->PathId == buildInfo.TablePathId)
        {
            Y_ENSURE(Self->HasTableSnapshot(buildInfo.TablePathId, buildInfo.InitiateTxId));

            buildInfo.SnapshotTxId = buildInfo.InitiateTxId;
            Y_ENSURE(buildInfo.SnapshotTxId);
            buildInfo.SnapshotStep = Self->SnapshotsStepIds.at(buildInfo.SnapshotTxId);
            Y_ENSURE(buildInfo.SnapshotStep);
        }
        if (buildInfo.Shards.empty()) {
            NIceDb::TNiceDb db(txc.DB);
            if (!InitiateShards(db, buildInfo)) {
                return false;
            }
        }
        switch (buildInfo.BuildKind) {
            case TIndexBuildInfo::EBuildKind::BuildSecondaryIndex:
            case TIndexBuildInfo::EBuildKind::BuildColumns:
                return FillSecondaryIndex(buildInfo);
            case TIndexBuildInfo::EBuildKind::BuildSecondaryUniqueIndex:
                return FillSecondaryUniqueIndex(txc, buildInfo);
            case TIndexBuildInfo::EBuildKind::BuildVectorIndex:
                return FillVectorIndex(txc, buildInfo);
            case TIndexBuildInfo::EBuildKind::BuildPrefixedVectorIndex:
                return FillPrefixedVectorIndex(txc, buildInfo);
            case TIndexBuildInfo::EBuildKind::BuildFulltext:
                return FillFulltextIndex(txc, buildInfo);
            default:
                Y_ENSURE(false, buildInfo.InvalidBuildKind());
                return true;
        }
    }

    bool PerformCrossShardUniqIndexValidation(TIndexBuildInfo& buildInfo, TString& errorDesc) const {
        if (buildInfo.Shards.size() == 1) {
            return true;
        }

        YDB_LOG_NOTICE(LogPrefix << "TTxBuildProgress: Performing cross shard unique index validation",
            {"buildId", BuildId},
            {"state", buildInfo.State},
        );

        auto path = GetBuildPath(Self, buildInfo, NTableIndex::ImplTable);
        TTableInfo::TPtr table = Self->Tables.at(path->PathId);

        // Make index columns type info
        std::vector<NScheme::TTypeInfoOrder> indexColumnTypeInfos;
        indexColumnTypeInfos.reserve(buildInfo.IndexColumns.size());
        for (const TString& columnName : buildInfo.IndexColumns) {
            bool found = false;
            for (auto&& [_, columnInfo] : table->Columns) {
                if (columnInfo.Name == columnName) {
                    indexColumnTypeInfos.emplace_back(columnInfo.PType);
                    found = true;
                    break;
                }
            }
            Y_ENSURE(found);
        }

        // Arrange shards in ascending order by shard index
        std::vector<const TSerializedTableRange*> sortedRanges;
        sortedRanges.reserve(buildInfo.Shards.size());
        Y_ENSURE(buildInfo.Shards.size() == table->GetPartitions().size());
        for (const auto* x: table->GetPartitions()) {
            auto it = buildInfo.Shards.find(x->ShardIdx);
            Y_ENSURE(it != buildInfo.Shards.end());
            Y_ENSURE(it->second.Status == NKikimrIndexBuilder::EBuildStatus::DONE);
            sortedRanges.emplace_back(&it->second.Range);
        }

        if (!NSchemeShard::PerformCrossShardUniqIndexValidation(indexColumnTypeInfos, buildInfo.IndexColumns, sortedRanges, errorDesc)) {
            YDB_LOG_ERROR(LogPrefix << "TTxBuildProgress: Cross shard index validation failed. Cancelling unique index build",
                {"error", errorDesc},
            );
            return false;
        }
        return true;
    }

    bool CanProgressBuilding(const TIndexBuildInfo& buildInfo) const {
        return !buildInfo.IsBuildColumns() || buildInfo.IsBuildGeneratedColumn() || Self->EnableAddColumsWithDefaults
            || AllOf(buildInfo.BuildColumns, [](const auto& column) { return column.IsFromSequence(); });
    }

public:
    explicit TTxProgress(TSelf* self, TIndexBuildId buildId)
        : TTxBase(self, buildId, TXTYPE_PROGRESS_INDEX_BUILD)
    {}

    bool DoExecute(TTransactionContext& txc, const TActorContext& ctx) override {
        const auto* buildInfoPtr = Self->IndexBuilds.FindPtr(BuildId);
        Y_ENSURE(buildInfoPtr);
        auto& buildInfo = *buildInfoPtr->get();

        YDB_LOG_NOTICE(LogPrefix << "TTxBuildProgress: Execute",
            {"buildId", BuildId},
            {"state", buildInfo.State},
        );
        YDB_LOG_DEBUG(LogPrefix << "TTxBuildProgress: Execute",
            {"buildId", BuildId},
            {"state", buildInfo.State},
            {"buildInfo", buildInfo},
        );

        if (buildInfo.IsBroken) {
            return true;
        }

        if (!buildInfo.DependencyTxIds.empty()) {
            YDB_LOG_NOTICE(LogPrefix << "TTxBuildProgress: waiting for tx dependencies",
                {"buildId", BuildId},
                {"state", buildInfo.State},
                {"txIds", buildInfo.DependencyTxIds},
            );
            return true;
        }

        // A persisted refusal is reconstructed here after restart. Only Progress allocates retry ids.
        if (buildInfo.IsBuildGeneratedColumn()) {
            TTxId* id = nullptr;
            NKikimrScheme::EStatus* status = nullptr;
            bool* done = nullptr;
            switch (buildInfo.State) {
            case TIndexBuildInfo::EState::Cancellation_DroppingColumns:
            case TIndexBuildInfo::EState::Rejection_DroppingColumns:
                id = &buildInfo.DropColumnsTxId;
                status = &buildInfo.DropColumnsTxStatus;
                done = &buildInfo.DropColumnsTxDone;
                break;
            case TIndexBuildInfo::EState::Cancellation_Applying:
            case TIndexBuildInfo::EState::Rejection_Applying:
                id = &buildInfo.ApplyTxId;
                status = &buildInfo.ApplyTxStatus;
                done = &buildInfo.ApplyTxDone;
                break;
            case TIndexBuildInfo::EState::Unlocking:
            case TIndexBuildInfo::EState::Cancellation_Unlocking:
            case TIndexBuildInfo::EState::Rejection_Unlocking:
                id = &buildInfo.UnlockTxId;
                status = &buildInfo.UnlockTxStatus;
                done = &buildInfo.UnlockTxDone;
                break;
            default:
                break;
            }
            if (id && Self->Operations.contains(*id)) {
                // An active operation is stronger acceptance evidence than a delayed/refused reply.
                *status = NKikimrScheme::StatusAccepted;
                *done = false;
                buildInfo.CleanupAllocationPending = false;
                NIceDb::TNiceDb db(txc.DB);
                if (id == &buildInfo.DropColumnsTxId) {
                    Self->PersistBuildIndexDropColumnsTx(db, buildInfo);
                } else if (id == &buildInfo.ApplyTxId) {
                    Self->PersistBuildIndexApplyTx(db, buildInfo);
                } else {
                    Self->PersistBuildIndexUnlockTx(db, buildInfo);
                }
            }
            if (id == &buildInfo.UnlockTxId) {
                const auto* owner = Self->LockedPaths.FindPtr(buildInfo.TablePathId);
                const bool active = Self->Operations.contains(*id);
                if (!active && *status != NKikimrScheme::StatusAccepted && (!owner || *owner != buildInfo.LockTxId)) {
                    Self->TxIdToIndexBuilds.erase(*id);
                    const auto terminal = buildInfo.State == TIndexBuildInfo::EState::Unlocking
                        ? TIndexBuildInfo::EState::Done : buildInfo.State == TIndexBuildInfo::EState::Cancellation_Unlocking
                        ? TIndexBuildInfo::EState::Cancelled : TIndexBuildInfo::EState::Rejected;
                    ChangeState(BuildId, terminal);
                    Progress(BuildId);
                    return true;
                }
                if (*done && owner && *owner == buildInfo.LockTxId) {
                    *done = false;
                    if (!active) {
                        *status = NKikimrScheme::StatusSuccess;
                    }
                    NIceDb::TNiceDb db(txc.DB);
                    Self->PersistBuildIndexUnlockTx(db, buildInfo);
                }
            }
            if (id == &buildInfo.DropColumnsTxId) {
                const auto* table = Self->Tables.FindPtr(buildInfo.TablePathId);
                const auto* column = table ? (*table)->Columns.FindPtr(buildInfo.BuildColumns.front().ColumnId) : nullptr;
                const bool hidden = column && !column->IsDropped() && column->IsBuildInProgress;
                if (hidden && column->Name != buildInfo.BuildColumns.front().ColumnName && !Self->Operations.contains(*id)) {
                    *status = NKikimrScheme::StatusPreconditionFailed;
                    *done = false;
                    NIceDb::TNiceDb db(txc.DB);
                    Self->PersistBuildIndexAddIssue(db, buildInfo,
                        "Generated column cleanup blocked: assigned column name changed; verify table schema before recovery");
                    Self->PersistBuildIndexDropColumnsTx(db, buildInfo);
                }
                if (*done && hidden) {
                    *done = false;
                    if (!Self->Operations.contains(*id)) {
                        *status = NKikimrScheme::StatusSuccess;
                    }
                    NIceDb::TNiceDb db(txc.DB);
                    Self->PersistBuildIndexDropColumnsTx(db, buildInfo);
                } else if (!hidden && !Self->Operations.contains(*id) && *status != NKikimrScheme::StatusSuccess) {
                    *done = true;
                    *status = NKikimrScheme::StatusAccepted;
                    NIceDb::TNiceDb db(txc.DB);
                    Self->PersistBuildIndexDropColumnsTx(db, buildInfo);
                }
            }
            if (status && (*status == NKikimrScheme::StatusSuccess || *status == NKikimrScheme::StatusAccepted || *done)) {
                buildInfo.CleanupRetryAt = {};
                buildInfo.CleanupRetryReady = false;
            }
            if (status && *status != NKikimrScheme::StatusSuccess && *status != NKikimrScheme::StatusAccepted && !*done) {
                if (!buildInfo.CleanupRetryReady) {
                    if (!buildInfo.CleanupRetryAt) {
                        const bool transient = IsTransientGeneratedCleanupStatus(*status);
                        const auto delay = transient
                            ? NDataShard::GetRetryWakeupTimeoutBackoff(Min(buildInfo.CleanupRetryCount++, 6u))
                            : TDuration::Minutes(1);
                        buildInfo.CleanupRetryAt = ctx.Now() + delay;
                        CleanupDelay = delay;
                        CleanupWakeup = MakeHolder<TEvPrivate::TEvProgressGeneratedCleanup>(ui64(BuildId), ui32(buildInfo.State),
                            *id, buildInfo.LockTxId, buildInfo.BuildColumns.front().ColumnId, buildInfo.CleanupRetryAt);
                    }
                    return true;
                }
                buildInfo.CleanupRetryReady = false;
                buildInfo.CleanupRetryAt = {};
                const auto* owner = Self->LockedPaths.FindPtr(buildInfo.TablePathId);
                if (id != &buildInfo.UnlockTxId && (!owner || *owner != buildInfo.LockTxId)) {
                    NIceDb::TNiceDb db(txc.DB);
                    Self->PersistBuildIndexAddIssue(db, buildInfo,
                        "Generated column cleanup blocked: original table lock is missing; restore ownership before retrying");
                    *status = NKikimrScheme::StatusPreconditionFailed;
                    if (id == &buildInfo.DropColumnsTxId) {
                        Self->PersistBuildIndexDropColumnsTx(db, buildInfo);
                    } else {
                        Self->PersistBuildIndexApplyTx(db, buildInfo);
                    }
                    Progress(BuildId);
                    return true;
                }
                if (id == &buildInfo.DropColumnsTxId) {
                    const auto* table = Self->Tables.FindPtr(buildInfo.TablePathId);
                    const auto* column = table ? (*table)->Columns.FindPtr(buildInfo.BuildColumns.front().ColumnId) : nullptr;
                    if (column && !column->IsDropped() && column->IsBuildInProgress &&
                        column->Name != buildInfo.BuildColumns.front().ColumnName)
                    {
                        Progress(BuildId);
                        return true;
                    }
                }
                Self->TxIdToIndexBuilds.erase(*id);
                *id = InvalidTxId;
                *status = NKikimrScheme::StatusSuccess;
                NIceDb::TNiceDb db(txc.DB);
                if (id == &buildInfo.DropColumnsTxId) {
                    Self->PersistBuildIndexDropColumnsTx(db, buildInfo);
                } else if (id == &buildInfo.ApplyTxId) {
                    Self->PersistBuildIndexApplyTx(db, buildInfo);
                } else {
                    Self->PersistBuildIndexUnlockTx(db, buildInfo);
                }
            }
            if (id && *id == InvalidTxId && *status == NKikimrScheme::StatusSuccess) {
                const auto* path = Self->PathsById.FindPtr(buildInfo.TablePathId);
                if (path && (*path)->PathState == NKikimrSchemeOp::EPathStateCopying) {
                    const auto copyTxId = (*path)->LastTxId;
                    buildInfo.DependencyTxIds.insert(copyTxId);
                    Self->TxIdToDependentIndexBuild[copyTxId].insert(BuildId);
                    Send(Self->SelfId(), MakeHolder<TEvSchemeShard::TEvNotifyTxCompletion>(ui64(copyTxId)));
                    return true;
                }
                if (buildInfo.CleanupAllocationPending) {
                    return true;
                }
                buildInfo.CleanupAllocationPending = true;
            } else if (id && *status == NKikimrScheme::StatusSuccess) {
                // The same flag covers allocation and proposal: each reply consumes one outstanding request.
                if (buildInfo.CleanupAllocationPending) {
                    return true;
                }
                buildInfo.CleanupAllocationPending = true;
            }
        }

        switch (buildInfo.State) {
        case TIndexBuildInfo::EState::Invalid:
            Y_ENSURE(false, "Unreachable");

        case TIndexBuildInfo::EState::Locking:
            if (buildInfo.IsBuildGeneratedColumn() && !buildInfo.CreateSender && buildInfo.LockTxId != InvalidTxId &&
                Self->Tables.contains(buildInfo.TablePathId))
            {
                const auto* owner = Self->LockedPaths.FindPtr(buildInfo.TablePathId);
                if (owner && *owner == buildInfo.LockTxId && buildInfo.LockTxStatus != NKikimrScheme::StatusAccepted) {
                    // The durable long lock proves acceptance, even after the operation completed.
                    // Restored builds have no creation sender; live builds still reply through TTxReply.
                    buildInfo.LockTxStatus = NKikimrScheme::StatusAccepted;
                    NIceDb::TNiceDb db(txc.DB);
                    Self->PersistBuildIndexLockTx(db, buildInfo);
                }
            }
            if (buildInfo.LockTxId == InvalidTxId) {
                AllocateTxId(BuildId);
            } else if (buildInfo.LockTxStatus == NKikimrScheme::StatusSuccess) {
                Send(Self->SelfId(), LockPropose(Self, buildInfo, buildInfo.LockTxId, TPath::Init(buildInfo.TablePathId, Self)), 0, ui64(BuildId));
            } else if (!buildInfo.LockTxDone) {
                Send(Self->SelfId(), MakeHolder<TEvSchemeShard::TEvNotifyTxCompletion>(ui64(buildInfo.LockTxId)));
            } else {
                if (buildInfo.IsRebuild && RebuiltIndexHasCdcStream(Self, buildInfo)) {
                    // A stream created before the lock would be dropped by the replacing move.
                    NIceDb::TNiceDb db(txc.DB);
                    Self->PersistBuildIndexAddIssue(db, buildInfo, "Cannot rebuild index with cdc streams");
                    ChangeState(BuildId, TIndexBuildInfo::EState::Rejection_Unlocking);
                    Progress(BuildId);
                    break;
                }
                if (buildInfo.IsBuildColumns()) {
                    if (buildInfo.HasFromSequenceBuildColumn()) {
                        ChangeState(BuildId, TIndexBuildInfo::EState::CreateBuildSequence);
                    } else {
                        ChangeState(BuildId, TIndexBuildInfo::EState::AlterMainTable);
                    }
                } else {
                    if (buildInfo.IsBuildSimpleIndex() && !buildInfo.HasPartitionSettings() &&
                        !buildInfo.IsRebuild) {
                        ChangeState(BuildId, TIndexBuildInfo::EState::GatheringStatistics);
                    } else {
                        ChangeState(BuildId, TIndexBuildInfo::EState::Initiating);
                    }
                }
                Progress(BuildId);
            }
            break;
        case TIndexBuildInfo::EState::CreateBuildSequence:
            Y_ENSURE(buildInfo.IsBuildColumns());
            Y_ENSURE(buildInfo.HasFromSequenceBuildColumn());
            if (buildInfo.CreateBuildSequenceTxId == InvalidTxId) {
                AllocateTxId(BuildId);
            } else if (buildInfo.CreateBuildSequenceTxStatus == NKikimrScheme::StatusSuccess) {
                if (!CheckSequences(Self, buildInfo, false)) {
                    Send(Self->SelfId(), CreateDropSequencePropose(Self, buildInfo), 0, ui64(BuildId));
                } else {
                    Send(Self->SelfId(), CreateBuildSequencePropose(Self, buildInfo), 0, ui64(BuildId));
                }
            } else if (!buildInfo.CreateBuildSequenceTxDone) {
                Send(Self->SelfId(), MakeHolder<TEvSchemeShard::TEvNotifyTxCompletion>(ui64(buildInfo.CreateBuildSequenceTxId)));
            } else {
                buildInfo.CreateBuildSequenceTxId = {};
                buildInfo.CreateBuildSequenceTxStatus = NKikimrScheme::StatusSuccess;
                buildInfo.CreateBuildSequenceTxDone = false;
                NIceDb::TNiceDb db(txc.DB);
                Self->PersistBuildIndexCreateBuildSequenceTx(db, buildInfo);
                if (CheckSequences(Self, buildInfo, true)) {
                    ChangeState(BuildId, TIndexBuildInfo::EState::AlterMainTable);
                }
                // If we just dropped previous sequences, re-allocate txID and recreate them
                Progress(BuildId);
            }
            break;
        case TIndexBuildInfo::EState::AlterMainTable:
            Y_ENSURE(buildInfo.IsBuildColumns());
            if (buildInfo.AlterMainTableTxId == InvalidTxId) {
                AllocateTxId(BuildId);
            } else if (buildInfo.AlterMainTableTxStatus == NKikimrScheme::StatusSuccess) {
                Send(Self->SelfId(), AlterMainTablePropose(Self, buildInfo), 0, ui64(BuildId));
            } else if (!buildInfo.AlterMainTableTxDone) {
                Send(Self->SelfId(), MakeHolder<TEvSchemeShard::TEvNotifyTxCompletion>(ui64(buildInfo.AlterMainTableTxId)));
            } else {
                if (buildInfo.IsBuildGeneratedColumn()) {
                    auto& column = buildInfo.BuildColumns.front();
                    if (!column.ColumnId) {
                        const auto& table = Self->Tables.at(buildInfo.TablePathId);
                        column.ColumnId = table->GetColumnIdByNameSlow(column.ColumnName);
                        Y_ENSURE(column.ColumnId != TTableInfo::InvalidColumnId);
                        NIceDb::TNiceDb db(txc.DB);
                        db.Table<Schema::BuildColumnOperationSettings>().Key(buildInfo.Id, 0).Update(
                            NIceDb::TUpdate<Schema::BuildColumnOperationSettings::BuildColumnId>(column.ColumnId));
                    }
                }
                ChangeState(BuildId, TIndexBuildInfo::EState::Initiating);
                Progress(BuildId);
            }
            break;
        case TIndexBuildInfo::EState::AlterIndexTable: {
            Y_ENSURE(buildInfo.IsBuildFulltextCompact());
            if (buildInfo.ApplyTxId == InvalidTxId) {
                AllocateTxId(BuildId);
                break;
            } else if (buildInfo.ApplyTxStatus == NKikimrScheme::StatusSuccess) {
                auto ev = AlterIndexPartitioningPropose(Self, buildInfo);
                if (ev) {
                    buildInfo.ApplyTxStatus = NKikimrScheme::StatusAccepted;
                    Send(Self->SelfId(), std::move(ev), 0, ui64(BuildId));
                    break;
                }
            } else if (!buildInfo.ApplyTxDone) {
                Send(Self->SelfId(), MakeHolder<TEvSchemeShard::TEvNotifyTxCompletion>(ui64(buildInfo.ApplyTxId)));
                break;
            }

            buildInfo.ApplyTxId = {};
            buildInfo.ApplyTxStatus = NKikimrScheme::StatusSuccess;
            buildInfo.ApplyTxDone = false;

            NIceDb::TNiceDb db(txc.DB);
            Self->PersistBuildIndexApplyTx(db, buildInfo);

            // Next step is FulltextDictionary, previous was LockBuild
            ChangeState(BuildId, TIndexBuildInfo::EState::Filling);
            Progress(BuildId);
            break;
        }
        case TIndexBuildInfo::EState::ProvisioningRowIdColumn: {
            if (!buildInfo.RowIdColumnBuildId) {
                // Mint the child build id (assigned + child created in the AllocateResult handler).
                AllocateTxId(BuildId);
                break;
            }
            auto* child = Self->IndexBuilds.FindPtr(buildInfo.RowIdColumnBuildId);
            if (!child) {
                NIceDb::TNiceDb db(txc.DB);
                auto child = CreateRowIdProvisioningChild(Self, db, buildInfo, /*buildColumn=*/ true,
                    buildInfo.RowIdColumnBuildId);
                Progress(child->Id);
            } else if ((*child)->IsDone()) {
                ChangeState(BuildId, buildInfo.FulltextNeedsUniqueIndex
                    ? TIndexBuildInfo::EState::ProvisioningRowIdUniqueIndex
                    : TIndexBuildInfo::EState::Locking);
                Progress(BuildId);
            } else if ((*child)->IsCancelled()) {
                // The child rolled back its own column on failure; the parent never locked, so it just
                // transitions to Rejected (nothing of its own to unlock or drop).
                NIceDb::TNiceDb db(txc.DB);
                Self->PersistBuildIndexAddIssue(db, buildInfo,
                    TStringBuilder() << "Auto-provisioning of '" << NTableIndex::NFulltext::RowIdColumn
                        << "' column failed (child build " << buildInfo.RowIdColumnBuildId << ")");
                ChangeState(BuildId, TIndexBuildInfo::EState::Rejected);
                Progress(BuildId);
            }
            // else: child still in progress - it calls Progress(parent) when it finishes.
            break;
        }
        case TIndexBuildInfo::EState::ProvisioningRowIdUniqueIndex: {
            if (!buildInfo.RowIdUniqueBuildId) {
                AllocateTxId(BuildId);
                break;
            }
            auto* child = Self->IndexBuilds.FindPtr(buildInfo.RowIdUniqueBuildId);
            if (!child) {
                NIceDb::TNiceDb db(txc.DB);
                auto child = CreateRowIdProvisioningChild(Self, db, buildInfo, /*buildColumn=*/ false,
                    buildInfo.RowIdUniqueBuildId);
                Progress(child->Id);
            } else if ((*child)->IsDone()) {
                ChangeState(BuildId, TIndexBuildInfo::EState::Locking);
                Progress(BuildId);
            } else if ((*child)->IsCancelled()) {
                NIceDb::TNiceDb db(txc.DB);
                Self->PersistBuildIndexAddIssue(db, buildInfo,
                    TStringBuilder() << "Auto-provisioning of the '" << buildInfo.AutoUniqueIndexName
                        << "' unique index failed (child build " << buildInfo.RowIdUniqueBuildId << ")");
                ChangeState(BuildId, TIndexBuildInfo::EState::Rejected);
                Progress(BuildId);
            }
            break;
        }
        case TIndexBuildInfo::EState::GatheringStatistics:
            GetColumnStats(txc, buildInfo);
            break;
        case TIndexBuildInfo::EState::Initiating:
            if (buildInfo.InitiateTxId == InvalidTxId) {
                AllocateTxId(BuildId);
            } else if (buildInfo.InitiateTxStatus == NKikimrScheme::StatusSuccess) {
                Send(Self->SelfId(), CreateIndexPropose(Self, buildInfo), 0, ui64(BuildId));
            } else if (!buildInfo.InitiateTxDone) {
                Send(Self->SelfId(), MakeHolder<TEvSchemeShard::TEvNotifyTxCompletion>(ui64(buildInfo.InitiateTxId)));
            } else {
                if (buildInfo.IsBuildFulltextCompactRowId() &&
                    buildInfo.SubState == TIndexBuildInfo::ESubState::None) {
                    // Run the row-id source prepass first: CreateBuild builds the rowid source table.
                    NIceDb::TNiceDb db(txc.DB);
                    buildInfo.SubState = TIndexBuildInfo::ESubState::FulltextRowIdSrc;
                    Self->PersistBuildIndexState(db, buildInfo);
                }
                if (buildInfo.IsRebuild && buildInfo.RebuildIndexName.empty() && buildInfo.IsBuildVectorIndex()) {
                    // For rebuild: drop old impl tables, then create new ones
                    buildInfo.KMeans.State = TIndexBuildInfo::TKMeans::RebuildDrop;
                    PersistKMeansState(txc, buildInfo);
                    ChangeState(BuildId, TIndexBuildInfo::EState::DropBuild);
                } else if (buildInfo.IsBuildVectorIndex() && buildInfo.KMeans.NeedsAnotherLevel() ||
                    buildInfo.IsBuildFulltextCompact()) {
                    ChangeState(BuildId, TIndexBuildInfo::EState::CreateBuild);
                } else {
                    ChangeState(BuildId, TIndexBuildInfo::EState::Filling);
                }
                Progress(BuildId);
            }

            break;
        case TIndexBuildInfo::EState::Filling: {
            bool canProgress = CanProgressBuilding(buildInfo);
            bool cancel = buildInfo.IsCancellationRequested();
            bool fillRes = false;
            if (canProgress && !cancel) {
                fillRes = FillIndex(txc, buildInfo);
            }
            if (!canProgress || cancel || fillRes) {
                auto nextState = TIndexBuildInfo::EState::Applying;
                if (!canProgress) {
                    Y_ENSURE(buildInfo.IsBuildColumns());
                    buildInfo.AddIssue(TStringBuilder() << "Adding columns with defaults is disabled");
                    nextState = TIndexBuildInfo::EState::Rejection_DroppingColumns;
                } else if (cancel) {
                    nextState = buildInfo.IsBuildColumns()
                        ? TIndexBuildInfo::EState::Cancellation_DroppingColumns
                        : TIndexBuildInfo::EState::Cancellation_Applying;
                } else if (fillRes && buildInfo.IsBuildVectorIndex()) {
                    if (buildInfo.KMeans.State == TIndexBuildInfo::TKMeans::Delta) {
                        // Delta scan finished: release the transaction id held for the
                        // ToSnapshot and proceed to the regular Apply.
                        NIceDb::TNiceDb db(txc.DB);
                        buildInfo.ApplyTxId = {};
                        buildInfo.ApplyTxStatus = NKikimrScheme::StatusSuccess;
                        buildInfo.ApplyTxDone = false;
                        buildInfo.SubState = TIndexBuildInfo::ESubState::None;
                        Self->PersistBuildIndexApplyTx(db, buildInfo);
                        Self->PersistBuildIndexState(db, buildInfo);
                    } else if (Self->EnableConsistentVectorIndexBuild) {
                        // All levels are built: take a main table snapshot and switch
                        // the index to WriteOnly.
                        nextState = TIndexBuildInfo::EState::PrepareVectorIndex;
                    }
                }

                ClearAfterFill(ctx, buildInfo);
                ChangeState(BuildId, nextState);
                Progress(BuildId);

                // make final bill
                if (nextState != TIndexBuildInfo::EState::PrepareVectorIndex) {
                    Bill(buildInfo);
                }
            } else {
                AskToScheduleBilling(buildInfo);
            }
            break;
        }
        case TIndexBuildInfo::EState::DropBuild:
            Y_ENSURE(buildInfo.IsBuildVectorIndex());
            Y_ENSURE(buildInfo.KMeans.State == TIndexBuildInfo::TKMeans::RebuildDrop ||
                buildInfo.KMeans.Level > 2 || buildInfo.KMeans.OverlapClusters > 1 && buildInfo.KMeans.Levels > 1);
            if (buildInfo.ApplyTxId == InvalidTxId) {
                AllocateTxId(BuildId);
            } else if (buildInfo.ApplyTxStatus == NKikimrScheme::StatusSuccess) {
                if (buildInfo.KMeans.State == TIndexBuildInfo::TKMeans::RebuildDrop) {
                    Send(Self->SelfId(), DropRebuildImplPropose(Self, buildInfo), 0, ui64(BuildId));
                } else {
                    Send(Self->SelfId(), DropBuildPropose(Self, buildInfo), 0, ui64(BuildId));
                }
            } else if (!buildInfo.ApplyTxDone) {
                Send(Self->SelfId(), MakeHolder<TEvSchemeShard::TEvNotifyTxCompletion>(ui64(buildInfo.ApplyTxId)));
            } else {
                buildInfo.ApplyTxId = {};
                buildInfo.ApplyTxStatus = NKikimrScheme::StatusSuccess;
                buildInfo.ApplyTxDone = false;

                NIceDb::TNiceDb db(txc.DB);
                Self->PersistBuildIndexApplyTx(db, buildInfo);

                ChangeState(BuildId, TIndexBuildInfo::EState::CreateBuild);
                if (buildInfo.KMeans.State == TIndexBuildInfo::TKMeans::RebuildDrop) {
                    buildInfo.KMeans.State = TIndexBuildInfo::TKMeans::RebuildCreate;
                    PersistKMeansState(txc, buildInfo);
                }
                Progress(BuildId);
            }
            break;
        case TIndexBuildInfo::EState::CreateBuild:
            Y_ENSURE(buildInfo.IsBuildVectorIndex() || buildInfo.IsBuildFulltextCompact());
            if (buildInfo.ApplyTxId == InvalidTxId) {
                AllocateTxId(BuildId);
            } else if (buildInfo.ApplyTxStatus == NKikimrScheme::StatusSuccess) {
                if (buildInfo.IsBuildFulltextCompact()) {
                    if (buildInfo.SubState == TIndexBuildInfo::ESubState::FulltextRowIdSrc) {
                        Send(Self->SelfId(), CreateBuildFulltextRowIdSrcPropose(Self, buildInfo), 0, ui64(BuildId));
                    } else {
                        Send(Self->SelfId(), CreateBuildFulltextPropose(Self, buildInfo), 0, ui64(BuildId));
                    }
                } else if (buildInfo.KMeans.State == TIndexBuildInfo::TKMeans::RebuildCreate) {
                    Send(Self->SelfId(), CreateRebuildImplPropose(Self, buildInfo), 0, ui64(BuildId));
                } else {
                    Send(Self->SelfId(), CreateBuildPropose(Self, buildInfo), 0, ui64(BuildId));
                }
            } else if (!buildInfo.ApplyTxDone) {
                Send(Self->SelfId(), MakeHolder<TEvSchemeShard::TEvNotifyTxCompletion>(ui64(buildInfo.ApplyTxId)));
            } else {
                buildInfo.SnapshotTxId = {};
                buildInfo.SnapshotStep = {};

                buildInfo.ApplyTxId = {};
                buildInfo.ApplyTxStatus = NKikimrScheme::StatusSuccess;
                buildInfo.ApplyTxDone = false;

                NIceDb::TNiceDb db(txc.DB);
                Self->PersistBuildIndexApplyTx(db, buildInfo);

                if (buildInfo.KMeans.State == TIndexBuildInfo::TKMeans::RebuildCreate) {
                    // Rebuild impl tables created, now proceed to normal fill flow
                    buildInfo.KMeans.State = TIndexBuildInfo::TKMeans::Sample;
                    PersistKMeansState(txc, buildInfo);
                    if (buildInfo.KMeans.NeedsAnotherLevel()) {
                        // Multi-level: need to create build tables first
                        ChangeState(BuildId, TIndexBuildInfo::EState::CreateBuild);
                    } else {
                        ChangeState(BuildId, TIndexBuildInfo::EState::Filling);
                    }
                } else {
                    ChangeState(BuildId, TIndexBuildInfo::EState::Filling);
                }
                Progress(BuildId);
            }
            break;
        case TIndexBuildInfo::EState::LockBuild:
            Y_ENSURE(buildInfo.IsBuildVectorIndex() && (buildInfo.KMeans.Level > 1 ||
                buildInfo.KMeans.State == TIndexBuildInfo::TKMeans::Filter ||
                buildInfo.KMeans.State == TIndexBuildInfo::TKMeans::Delta) ||
                buildInfo.SubState == TIndexBuildInfo::ESubState::UniqIndexValidation ||
                buildInfo.SubState == TIndexBuildInfo::ESubState::UniqConsistentValidation ||
                buildInfo.SubState == TIndexBuildInfo::ESubState::PrepareValidation ||
                buildInfo.SubState == TIndexBuildInfo::ESubState::FulltextIndexDictionary ||
                buildInfo.IsBuildFulltextCompact());
            if (buildInfo.ApplyTxId == InvalidTxId) {
                AllocateTxId(BuildId);
            } else if (buildInfo.ApplyTxStatus == NKikimrScheme::StatusSuccess) {
                TString tableName;
                if (buildInfo.SubState == TIndexBuildInfo::ESubState::FulltextIndexDictionary) {
                    if (buildInfo.IsBuildFulltextCompact()) {
                        tableName = TString::Join(NTableIndex::ImplTable, NTableIndex::NKMeans::BuildSuffix0);
                    } else {
                        tableName = NTableIndex::ImplTable;
                    }
                } else if (buildInfo.SubState == TIndexBuildInfo::ESubState::UniqIndexValidation ||
                    buildInfo.SubState == TIndexBuildInfo::ESubState::UniqConsistentValidation ||
                    buildInfo.SubState == TIndexBuildInfo::ESubState::PrepareValidation) {
                    tableName = NTableIndex::ImplTable;
                } else if (buildInfo.SubState == TIndexBuildInfo::ESubState::None && buildInfo.IsBuildFulltextCompactRowId()) {
                    // Lock the row-id source table before the posting fill scans it.
                    tableName = TString::Join(NTableIndex::ImplTable, NTableIndex::NFulltext::RowIdSrcBuildSuffix);
                } else {
                    tableName = buildInfo.KMeans.ReadFrom();
                }
                Send(Self->SelfId(), LockPropose(Self, buildInfo, buildInfo.ApplyTxId, GetBuildPath(Self, buildInfo, tableName)), 0, ui64(BuildId));
            } else if (!buildInfo.ApplyTxDone) {
                Send(Self->SelfId(), MakeHolder<TEvSchemeShard::TEvNotifyTxCompletion>(ui64(buildInfo.ApplyTxId)));
            } else {
                buildInfo.ApplyTxId = InvalidTxId;
                buildInfo.ApplyTxStatus = NKikimrScheme::StatusSuccess;
                buildInfo.ApplyTxDone = false;

                NIceDb::TNiceDb db(txc.DB);
                Self->PersistBuildIndexApplyTx(db, buildInfo);

                if (buildInfo.IsBuildFulltextCompact()) {
                    ChangeState(BuildId, TIndexBuildInfo::EState::AlterIndexTable);
                } else {
                    ChangeState(BuildId, TIndexBuildInfo::EState::Filling);
                }
                Progress(BuildId);
            }
            break;
        case TIndexBuildInfo::EState::AlterSequence:
            Y_ENSURE(buildInfo.IsBuildPrefixedVectorIndex());
            Y_ENSURE(buildInfo.KMeans.Level == 2);
            if (buildInfo.ApplyTxId == InvalidTxId) {
                AllocateTxId(BuildId);
            } else if (buildInfo.ApplyTxStatus == NKikimrScheme::StatusSuccess) {
                Send(Self->SelfId(), AlterSequencePropose(Self, buildInfo), 0, ui64(BuildId));
            } else if (!buildInfo.ApplyTxDone) {
                Send(Self->SelfId(), MakeHolder<TEvSchemeShard::TEvNotifyTxCompletion>(ui64(buildInfo.ApplyTxId)));
            } else {
                buildInfo.ApplyTxId = {};
                buildInfo.ApplyTxStatus = NKikimrScheme::StatusSuccess;
                buildInfo.ApplyTxDone = false;

                NIceDb::TNiceDb db(txc.DB);
                Self->PersistBuildIndexApplyTx(db, buildInfo);

                ChangeState(BuildId, TIndexBuildInfo::EState::Filling);
                Progress(BuildId);
            }
            break;
        case TIndexBuildInfo::EState::PrepareVectorIndex: {
            Y_ENSURE(buildInfo.IsBuildVectorIndex());
            if (buildInfo.ApplyTxId == InvalidTxId) {
                AllocateTxId(BuildId);
            } else if (buildInfo.ApplyTxStatus == NKikimrScheme::StatusSuccess) {
                Send(Self->SelfId(), PrepareVectorIndexPropose(Self, buildInfo), 0, ui64(BuildId));
            } else if (!buildInfo.ApplyTxDone) {
                Send(Self->SelfId(), MakeHolder<TEvSchemeShard::TEvNotifyTxCompletion>(ui64(buildInfo.ApplyTxId)));
            } else {
                NIceDb::TNiceDb db(txc.DB);

                // The prepare transaction id is kept in ApplyTxId: it identifies the
                // ToSnapshot until the delta scan completes (and survives restarts).
                buildInfo.DeltaSnapshotTxId = buildInfo.ApplyTxId;
                buildInfo.DeltaSnapshotStep = Self->SnapshotsStepIds.at(buildInfo.ApplyTxId);
                Y_ENSURE(buildInfo.DeltaSnapshotStep);
                buildInfo.KMeans.State = TIndexBuildInfo::TKMeans::Delta;
                PersistKMeansState(txc, buildInfo);
                Self->PersistBuildIndexState(db, buildInfo);
                Self->PersistBuildIndexShardStatusReset(db, buildInfo);

                ChangeState(BuildId, TIndexBuildInfo::EState::Filling);
                Progress(BuildId);
            }
            break;
        }
        case TIndexBuildInfo::EState::PrepareValidation:
            Y_ENSURE(buildInfo.BuildKind == TIndexBuildInfo::EBuildKind::BuildSecondaryUniqueIndex);
            if (buildInfo.ApplyTxId == InvalidTxId) {
                AllocateTxId(BuildId);
            } else if (buildInfo.ApplyTxStatus == NKikimrScheme::StatusSuccess) {
                Send(Self->SelfId(), PrepareValidationPropose(Self, buildInfo), 0, ui64(BuildId));
            } else if (!buildInfo.ApplyTxDone) {
                Send(Self->SelfId(), MakeHolder<TEvSchemeShard::TEvNotifyTxCompletion>(ui64(buildInfo.ApplyTxId)));
            } else {
                buildInfo.ApplyTxId = {};
                buildInfo.ApplyTxStatus = NKikimrScheme::StatusSuccess;
                buildInfo.ApplyTxDone = false;

                NIceDb::TNiceDb db(txc.DB);
                Self->PersistBuildIndexApplyTx(db, buildInfo);

                ChangeState(BuildId, TIndexBuildInfo::EState::Filling);
                Progress(BuildId);
            }
            break;
        case TIndexBuildInfo::EState::Applying:
            if (buildInfo.ApplyTxId == InvalidTxId) {
                AllocateTxId(BuildId);
            } else if (buildInfo.ApplyTxStatus == NKikimrScheme::StatusSuccess) {
                if (buildInfo.IndexType == NKikimrSchemeOp::EIndexTypeGlobalHnsw && !buildInfo.HnswWaitStartedAt) {
                    buildInfo.HnswWaitStartedAt = ctx.Now();
                    NIceDb::TNiceDb db(txc.DB);
                    db.Table<Schema::IndexBuild>().Key(buildInfo.Id).Update(
                        NIceDb::TUpdate<Schema::IndexBuild::HnswWaitStartedAt>(buildInfo.HnswWaitStartedAt.MicroSeconds()));
                }
                Send(Self->SelfId(), ApplyPropose(Self, buildInfo), 0, ui64(BuildId));
            } else if (!buildInfo.ApplyTxDone) {
                Send(Self->SelfId(), MakeHolder<TEvSchemeShard::TEvNotifyTxCompletion>(ui64(buildInfo.ApplyTxId)));
            } else {
                if (!buildInfo.RebuildIndexName.empty() &&
                    buildInfo.SubState != TIndexBuildInfo::ESubState::RebuildReplacing) {
                    // Finalize the replacement before atomically moving it over the live index.
                    // Persist the phase and transaction reset together so a restart resumes the move.
                    buildInfo.SubState = TIndexBuildInfo::ESubState::RebuildReplacing;
                    buildInfo.ApplyTxId = {};
                    buildInfo.ApplyTxStatus = NKikimrScheme::StatusSuccess;
                    buildInfo.ApplyTxDone = false;
                    NIceDb::TNiceDb db(txc.DB);
                    Self->PersistBuildIndexState(db, buildInfo);
                    Self->PersistBuildIndexApplyTx(db, buildInfo);
                } else {
                    if (WaitForHnswBuilds(buildInfo, txc, ctx)) {
                        break;
                    }
                    ChangeState(BuildId, TIndexBuildInfo::EState::Unlocking);
                }
                Progress(BuildId);
            }
            break;
        case TIndexBuildInfo::EState::Unlocking:
            if (buildInfo.IsBuildGeneratedColumn()) {
                const bool active = Self->Operations.contains(buildInfo.UnlockTxId);
                const auto* owner = Self->LockedPaths.FindPtr(buildInfo.TablePathId);
                if (!active && buildInfo.UnlockTxStatus != NKikimrScheme::StatusAccepted &&
                    (!owner || *owner != buildInfo.LockTxId))
                {
                    // Recheck after restart or allocation: never unlock a replacement owner's lock.
                    Self->TxIdToIndexBuilds.erase(buildInfo.UnlockTxId);
                    ChangeState(BuildId, TIndexBuildInfo::EState::Done);
                    Progress(BuildId);
                    break;
                }
                if (active && buildInfo.UnlockTxStatus == NKikimrScheme::StatusSuccess) {
                    buildInfo.UnlockTxStatus = NKikimrScheme::StatusAccepted;
                    NIceDb::TNiceDb db(txc.DB);
                    Self->PersistBuildIndexUnlockTx(db, buildInfo);
                }
            }
            if (buildInfo.UnlockTxId == InvalidTxId) {
                AllocateTxId(BuildId);
            } else if (buildInfo.UnlockTxStatus == NKikimrScheme::StatusSuccess) {
                Send(Self->SelfId(), UnlockPropose(Self, buildInfo), 0, ui64(BuildId));
            } else if (!buildInfo.UnlockTxDone) {
                Send(Self->SelfId(), MakeHolder<TEvSchemeShard::TEvNotifyTxCompletion>(ui64(buildInfo.UnlockTxId)));
            } else {
                if (buildInfo.IsBuildGeneratedColumn()) {
                    const auto* owner = Self->LockedPaths.FindPtr(buildInfo.TablePathId);
                    if (owner && *owner == buildInfo.LockTxId) {
                        // Completion alone does not prove release. Resolve the same identity;
                        // only a definite proposal rejection permits allocating a fresh id.
                        if (!Self->Operations.contains(buildInfo.UnlockTxId)) {
                            buildInfo.UnlockTxStatus = NKikimrScheme::StatusSuccess;
                        }
                        buildInfo.UnlockTxDone = false;
                        NIceDb::TNiceDb db(txc.DB);
                        Self->PersistBuildIndexUnlockTx(db, buildInfo);
                        Progress(BuildId);
                        break;
                    }
                }
                // A timeout can open pipes for a final best-effort release.
                CloseHnswPipes = bool(buildInfo.HnswWaitStartedAt);
                ChangeState(BuildId, TIndexBuildInfo::EState::Done);
                Progress(BuildId);
            }
            break;
        case TIndexBuildInfo::EState::Done:
            SendNotificationsIfFinished(buildInfo);
            // A provisioning child wakes its parent fulltext build to advance the prefix.
            if (buildInfo.ParentBuildId) {
                Progress(buildInfo.ParentBuildId);
            }
            // stay calm keep status/issues
            break;
        case TIndexBuildInfo::EState::Cancellation_DroppingColumns:
            Y_ENSURE(buildInfo.IsBuildColumns());
            if (buildInfo.DropColumnsTxId == InvalidTxId && (!buildInfo.IsBuildGeneratedColumn() || !buildInfo.DropColumnsTxDone)) {
                AllocateTxId(BuildId);
            } else if (buildInfo.DropColumnsTxStatus == NKikimrScheme::StatusSuccess) {
                Send(Self->SelfId(), DropColumnsPropose(Self, buildInfo), 0, ui64(BuildId));
            } else if (!buildInfo.DropColumnsTxDone) {
                Send(Self->SelfId(), MakeHolder<TEvSchemeShard::TEvNotifyTxCompletion>(ui64(buildInfo.DropColumnsTxId)));
            } else {
                ChangeState(BuildId, TIndexBuildInfo::EState::Cancellation_Applying);
                Progress(BuildId);
            }
            break;
        case TIndexBuildInfo::EState::Cancellation_Applying:
            if (buildInfo.ApplyTxId == InvalidTxId) {
                AllocateTxId(BuildId);
            } else if (buildInfo.ApplyTxStatus == NKikimrScheme::StatusSuccess) {
                Send(Self->SelfId(), CancelPropose(Self, buildInfo), 0, ui64(BuildId));
            } else if (!buildInfo.ApplyTxDone) {
                Send(Self->SelfId(), MakeHolder<TEvSchemeShard::TEvNotifyTxCompletion>(ui64(buildInfo.ApplyTxId)));
            } else {
                ChangeState(BuildId, TIndexBuildInfo::EState::Cancellation_Unlocking);
                Progress(BuildId);
            }
            break;
        case TIndexBuildInfo::EState::Cancellation_Unlocking:
            if (buildInfo.UnlockTxId == InvalidTxId) {
                AllocateTxId(BuildId);
            } else if (buildInfo.UnlockTxStatus == NKikimrScheme::StatusSuccess) {
                Send(Self->SelfId(), UnlockPropose(Self, buildInfo), 0, ui64(BuildId));
            } else if (!buildInfo.UnlockTxDone) {
                Send(Self->SelfId(), MakeHolder<TEvSchemeShard::TEvNotifyTxCompletion>(ui64(buildInfo.UnlockTxId)));
            } else {
                ChangeState(BuildId, TIndexBuildInfo::EState::Cancelled);
                Progress(BuildId);
            }
            break;
        case TIndexBuildInfo::EState::Cancelled:
            SendNotificationsIfFinished(buildInfo);
            if (buildInfo.ParentBuildId) {
                Progress(buildInfo.ParentBuildId);
            }
            // stay calm keep status/issues
            break;
        case TIndexBuildInfo::EState::Rejection_DroppingColumns:
            Y_ENSURE(buildInfo.IsBuildColumns());
            if (buildInfo.DropColumnsTxId == InvalidTxId && (!buildInfo.IsBuildGeneratedColumn() || !buildInfo.DropColumnsTxDone)) {
                AllocateTxId(BuildId);
            } else if (buildInfo.DropColumnsTxStatus == NKikimrScheme::StatusSuccess) {
                Send(Self->SelfId(), DropColumnsPropose(Self, buildInfo), 0, ui64(BuildId));
            } else if (!buildInfo.DropColumnsTxDone) {
                Send(Self->SelfId(), MakeHolder<TEvSchemeShard::TEvNotifyTxCompletion>(ui64(buildInfo.DropColumnsTxId)));
            } else {
                auto notApplied = !buildInfo.ApplyTxDone && buildInfo.ApplyTxStatus == NKikimrScheme::StatusSuccess;
                if (buildInfo.InitiateTxDone && notApplied) {
                    ChangeState(BuildId, TIndexBuildInfo::EState::Rejection_Applying);
                } else {
                    ChangeState(BuildId, TIndexBuildInfo::EState::Rejection_Unlocking);
                }
                Progress(BuildId);
            }
            break;
        case TIndexBuildInfo::EState::Rejection_Applying:
            if (buildInfo.ApplyTxId == InvalidTxId) {
                AllocateTxId(BuildId);
            } else if (buildInfo.ApplyTxStatus == NKikimrScheme::StatusSuccess) {
                Send(Self->SelfId(), CancelPropose(Self, buildInfo), 0, ui64(BuildId));
            } else if (!buildInfo.ApplyTxDone) {
                Send(Self->SelfId(), MakeHolder<TEvSchemeShard::TEvNotifyTxCompletion>(ui64(buildInfo.ApplyTxId)));
            } else {
                ChangeState(BuildId, TIndexBuildInfo::EState::Rejection_Unlocking);
                Progress(BuildId);
            }
            break;
        case TIndexBuildInfo::EState::Rejection_Unlocking:
            if (buildInfo.UnlockTxId == InvalidTxId) {
                AllocateTxId(BuildId);
            } else if (buildInfo.UnlockTxStatus == NKikimrScheme::StatusSuccess) {
                Send(Self->SelfId(), UnlockPropose(Self, buildInfo), 0, ui64(BuildId));
            } else if (!buildInfo.UnlockTxDone) {
                Send(Self->SelfId(), MakeHolder<TEvSchemeShard::TEvNotifyTxCompletion>(ui64(buildInfo.UnlockTxId)));
            } else {
                ChangeState(BuildId, TIndexBuildInfo::EState::Rejected);
                Progress(BuildId);
            }
            break;
        case TIndexBuildInfo::EState::Rejected:
            SendNotificationsIfFinished(buildInfo);
            if (buildInfo.ParentBuildId) {
                Progress(buildInfo.ParentBuildId);
            }
            // stay calm keep status/issues
            break;
        }

        return true;
    }

    void OnUnhandledException(TTransactionContext& txc, const TActorContext& ctx, TIndexBuildInfo* buildInfo, const std::exception& exc) override {
        if (!buildInfo) {
            YDB_LOG_NOTICE(LogPrefix << "TTxBuildProgress: OnUnhandledException: BuildIndexId not found",
                {"buildId", BuildId == InvalidIndexBuildId ? TString("") : TStringBuilder() << BuildId},
            );
            return;
        }

        NIceDb::TNiceDb db(txc.DB);
        Self->PersistBuildIndexAddIssue(db, *buildInfo,
            TStringBuilder() << "Unhandled exception " << exc.what());

        if (buildInfo->State != TIndexBuildInfo::EState::Filling) {
            // no idea how to gracefully stop index build otherwise
            // leave everything as is
            YDB_LOG_ERROR(LogPrefix << "TTxBuildProgress: OnUnhandledException: not a Filling state",
                {"buildId", buildInfo->Id},
                {"buildInfo", *buildInfo},
            );
            return;
        }

        if (buildInfo->IsBuildIndex()) {
            buildInfo->State = TIndexBuildInfo::EState::Rejection_Applying;
        } else if (buildInfo->IsBuildColumns()) {
            buildInfo->State = TIndexBuildInfo::EState::Rejection_DroppingColumns;
        } else {
            Y_ENSURE(false, "TTxBuildProgress: OnUnhandledException: unknown build type");
        }

        Self->PersistBuildIndexState(db, *buildInfo);
        Self->Execute(Self->CreateTxProgress(buildInfo->Id), ctx);
    }

    bool InitiateShards(NIceDb::TNiceDb& db, TIndexBuildInfo& buildInfo) {
        YDB_LOG_DEBUG(LogPrefix << "InitiateShards",
            {"buildInfo", buildInfo.DebugString()},
        );

        Y_ENSURE(buildInfo.Shards.empty());
        Y_ENSURE(buildInfo.ToUploadShards.empty());
        Y_ENSURE(buildInfo.InProgressShards.empty());
        Y_ENSURE(buildInfo.DoneShards.empty());

        TPath path = GetShardsPath(Self, buildInfo);
        if (!path.IsLocked()) { // lock is needed to prevent table shards from being split
            Y_ENSURE(buildInfo.IsBuildVectorIndex() && (buildInfo.KMeans.Level > 1 ||
                buildInfo.KMeans.State == TIndexBuildInfo::TKMeans::Filter) ||
                buildInfo.IsBuildFulltextCompact());
            ChangeState(buildInfo.Id, TIndexBuildInfo::EState::LockBuild);
            Progress(buildInfo.Id);
            return false;
        }
        Y_ENSURE(path.LockedBy() == buildInfo.LockTxId);
        YDB_LOG_DEBUG(LogPrefix << "InitiateShards table",
            {"table", path.PathString()},
        );

        TTableInfo::TPtr table = Self->Tables.at(path->PathId);

        auto tableColumns = NTableIndex::ExtractInfo(table); // skip dropped columns
        static constexpr std::string_view LogPrefix = "";
        TString prevBound = TSerializedCellVec::Serialize(TVector<TCell>(tableColumns.Keys.size()));

        const bool addParents = buildInfo.BuildKind == TIndexBuildInfo::EBuildKind::BuildVectorIndex &&
            buildInfo.KMeans.State != TIndexBuildInfo::TKMeans::Delta &&
            buildInfo.KMeans.State != TIndexBuildInfo::TKMeans::Filter;

        buildInfo.Cluster2Shards.clear();
        for (const auto& x: table->GetPartitions()) {
            Y_ENSURE(Self->ShardInfos.contains(x->ShardIdx));
            // In case of unique index validation the real range will arrive after index validation for each shard:
            // it will describe the first and the last index keys for further validation.
            TSerializedTableRange shardRange = (buildInfo.IsValidatingUniqueIndex()
                ? TSerializedTableRange() : TSerializedTableRange(prevBound, x->EndOfRange, true, false));
            if (addParents) {
                YDB_LOG_DEBUG(LogPrefix << "InitiateShard",
                    {"shardIdx", x->ShardIdx},
                    {"shardrange", buildInfo.KMeans.RangeToDebugStr(shardRange)},
                );
                buildInfo.AddParent(shardRange, x->ShardIdx);
            } else {
                YDB_LOG_DEBUG(LogPrefix << "InitiateShard",
                    {"shardIdx", x->ShardIdx},
                );
            }
            TIndexBuildShardStatus status{std::move(shardRange), ""};
            status.SeqNoRound = (buildInfo.KMeans.State == TIndexBuildInfo::TKMeans::Delta ? (ui64)1 << 32 : 0);
            auto [it, emplaced] = buildInfo.Shards.emplace(x->ShardIdx, status);
            Y_ENSURE(emplaced);
            prevBound = x->EndOfRange;

            Self->PersistBuildIndexShardStatusInitiate(db, BuildId, x->ShardIdx, it->second);
        }

        return true;
    }

    void DoComplete(const TActorContext& ctx) override {
        if (CleanupWakeup) {
            ctx.Schedule(CleanupDelay, CleanupWakeup.Release());
        }
        if (CloseHnswPipes) {
            Self->IndexBuildPipes.CloseAll(BuildId, ctx);
        }
        if (ScheduleHnswProgress) {
            ctx.Schedule(TDuration::Seconds(5), new TEvPrivate::TEvProgressHnswIndexBuild(ui64(BuildId)));
        }
        for (auto& [shardId, ev]: ToTabletSend) {
            Self->IndexBuildPipes.Send(BuildId, shardId, std::move(ev), ctx, HnswProbeReplyTo);
        }
        ToTabletSend.clear();
    }
};

ITransaction* TSchemeShard::CreateTxProgress(TIndexBuildId id) {
    return new TIndexBuilder::TTxProgress(this, id);
}

void TSchemeShard::TIndexBuilder::TTxBase::ClearDoneShards(TTransactionContext& txc, TIndexBuildInfo& buildInfo) {
    if (buildInfo.DoneShards.empty()) {
        return;
    }
    NIceDb::TNiceDb db{txc.DB};
    for (const auto& idx : buildInfo.DoneShards) {
        auto& status = buildInfo.Shards.at(idx);
        Self->PersistBuildIndexShardStatusReset(db, BuildId, idx, status);
    }
    buildInfo.DoneShards.clear();
    Self->PersistBuildIndexProcessed(db, buildInfo);
}

struct TSchemeShard::TIndexBuilder::TTxBilling: public TSchemeShard::TIndexBuilder::TTxBase {
private:
    TInstant ScheduledAt;

public:
    explicit TTxBilling(TSelf* self, TEvPrivate::TEvIndexBuildingMakeABill::TPtr& ev)
        : TTxBase(self, TIndexBuildId(ev->Get()->BuildId), TXTYPE_MAKEBILL_INDEX_BUILD)
        , ScheduledAt(ev->Get()->SendAt)
    {}

    bool DoExecute(TTransactionContext& , const TActorContext& ctx) override {
        YDB_LOG_INFO(LogPrefix << "TTxReply : TTxBilling",
            {"buildId", BuildId},
        );

        const auto* buildInfoPtr = Self->IndexBuilds.FindPtr(BuildId);
        if (!buildInfoPtr) {
            return true;
        }
        auto& buildInfo = *buildInfoPtr->get();

        if (!GotScheduledBilling(buildInfo)) {
            return true;
        }

        Bill(buildInfo, ScheduledAt, ctx.Now());

        AskToScheduleBilling(buildInfo);

        return true;
    }

    void DoComplete(const TActorContext&) override {
    }

    void OnUnhandledException(TTransactionContext&, const TActorContext&, TIndexBuildInfo*, const std::exception&) override {
        // seems safe to ignore
    }
};

struct TSchemeShard::TIndexBuilder::TTxReply: public TSchemeShard::TIndexBuilder::TTxBase {
public:
    explicit TTxReply(TSelf* self, TIndexBuildId buildId)
        : TTxBase(self, buildId, TXTYPE_PROGRESS_INDEX_BUILD)
    {}

    void OnUnhandledException(TTransactionContext& txc, const TActorContext& ctx, TIndexBuildInfo* buildInfo, const std::exception& exc) override {
        if (!buildInfo) {
            YDB_LOG_ERROR(LogPrefix << "TTxReply : OnUnhandledException BuildIndexId not found",
                {"buildId", BuildId == InvalidIndexBuildId ? TString("") : TStringBuilder() << BuildId},
            );
            return;
        }

        NIceDb::TNiceDb db(txc.DB);
        Self->PersistBuildIndexAddIssue(db, *buildInfo,
            TStringBuilder() << "Unhandled exception " << exc.what());

        if (buildInfo->State != TIndexBuildInfo::EState::Filling) {
            // most replies are used at Filling stage
            // no idea how to gracefully stop index build otherwise
            // leave everything as is
            YDB_LOG_ERROR(LogPrefix << "TTxReply : OnUnhandledException not a Filling state",
                {"buildId", buildInfo->Id},
                {"buildInfo", *buildInfo},
            );
            return;
        }

        if (buildInfo->IsBuildIndex()) {
            buildInfo->State = TIndexBuildInfo::EState::Rejection_Applying;
        } else if (buildInfo->IsBuildColumns()) {
            buildInfo->State = TIndexBuildInfo::EState::Rejection_DroppingColumns;
        } else {
            Y_ENSURE(false, "TTxReply : OnUnhandledException: unknown build type");
        }

        Self->PersistBuildIndexState(db, *buildInfo);
        Self->Execute(Self->CreateTxProgress(buildInfo->Id), ctx);
    }

    void DoComplete(const TActorContext&) override {
    }
};

struct TSchemeShard::TIndexBuilder::TTxReplyRetry: public TSchemeShard::TIndexBuilder::TTxReply {
private:
    TTabletId ShardId;

public:
    explicit TTxReplyRetry(TSelf* self, TIndexBuildId buildId, TTabletId shardId)
        : TTxReply(self, buildId)
        , ShardId(shardId)
    {}

    bool DoExecute([[maybe_unused]] TTransactionContext& txc, const TActorContext& ctx) override {
        const auto* buildInfoPtr = Self->IndexBuilds.FindPtr(BuildId);
        if (!buildInfoPtr) {
            return true;
        }
        auto& buildInfo = *buildInfoPtr->get();
        if (buildInfo.State == TIndexBuildInfo::EState::Applying && buildInfo.ApplyTxDone
                && buildInfo.IndexType == NKikimrSchemeOp::EIndexTypeGlobalHnsw) {
            // Readiness probes use posting shards, which are not the source
            // shards in buildInfo.Shards and may disappear after a split.
            // Replace the dead pipe before sending another probe round.
            Self->IndexBuildPipes.Close(BuildId, ShardId, ctx);
            buildInfo.HnswBuildStatuses.erase(ui64(ShardId));
            buildInfo.HnswProbeSentAt = TInstant::Zero();
            Progress(BuildId);
            return true;
        }
        if (buildInfo.State != TIndexBuildInfo::EState::Filling) {
            YDB_LOG_INFO(LogPrefix << "TTxReply : PipeRetry superfluous event",
                {"buildId", BuildId},
            );
            return true;
        }
        const auto& shardIdx = Self->GetShardIdx(ShardId);
        YDB_LOG_NOTICE(LogPrefix << "TTxReply : PipeRetry",
            {"buildId", BuildId},
            {"shardId", ShardId},
            {"shardIdx", shardIdx},
        );
        YDB_LOG_DEBUG(LogPrefix << "TTxReply : PipeRetry",
            {"buildInfo", buildInfo},
            {"shardId", ShardId},
            {"shardIdx", shardIdx},
        );

        if (!buildInfo.Shards.contains(shardIdx)) {
            return true;
        }

        // reschedule shard
        if (buildInfo.InProgressShards.erase(shardIdx)) {
            buildInfo.ToUploadShards.emplace_front(shardIdx);

            Self->IndexBuildPipes.Close(BuildId, ShardId, ctx);

            // generate new message with actual LastKeyAck to continue scan
            Progress(BuildId);
        }

        return true;
    }
};

template<typename TEvResponse>
struct TTxShardReply: public TSchemeShard::TIndexBuilder::TTxReply {
protected:
    TEvResponse::TPtr Response;

public:
    explicit TTxShardReply(TSelf* self, TIndexBuildId buildId, TEvResponse::TPtr& response)
        : TTxReply(self, buildId)
        , Response(response)
    {
    }

    bool DoExecute(TTransactionContext& txc, const TActorContext& ctx) override {
        auto& record = Response->Get()->Record;
        TTabletId shardId = TTabletId(record.GetTabletId());
        TShardIdx shardIdx = Self->GetShardIdx(shardId);

        YDB_LOG_NOTICE(LogPrefix << "TTxReply : " << TypeName<TEvResponse>(),
            {"buildId", BuildId},
            {"shardId", shardId},
            {"shardIdx", shardIdx},
        );

        const auto* buildInfoPtr = Self->IndexBuilds.FindPtr(BuildId);
        if (!buildInfoPtr) {
            return true;
        }

        auto& buildInfo = *buildInfoPtr->get();
        YDB_LOG_DEBUG(LogPrefix << "TTxReply : " << TypeName<TEvResponse>(),
            {"buildInfo", buildInfo},
            {"record", ResponseShortDebugString()},
            {"shardId", shardId},
            {"shardIdx", shardIdx},
        );

        if (!buildInfo.Shards.contains(shardIdx)) {
            return true;
        }

        if (buildInfo.State != TIndexBuildInfo::EState::Filling) {
            YDB_LOG_NOTICE(LogPrefix << "TTxReply : " << TypeName<TEvResponse>() << " superfluous state event",
                {"buildId", BuildId},
                {"buildInfo", buildInfo},
            );
            return true;
        }

        if (!buildInfo.InProgressShards.contains(shardIdx)) {
            YDB_LOG_NOTICE(LogPrefix << "TTxReply : " << TypeName<TEvResponse>() << " superfluous shard event",
                {"buildId", BuildId},
                {"buildInfo", buildInfo},
            );
            return true;
        }

        TIndexBuildShardStatus& shardStatus = buildInfo.Shards.at(shardIdx);
        auto actualSeqNo = std::pair<ui64, ui64>(Self->Generation(), shardStatus.SeqNoRound);
        auto recordSeqNo = std::pair<ui64, ui64>(record.GetRequestSeqNoGeneration(), record.GetRequestSeqNoRound());

        if (actualSeqNo != recordSeqNo) {
            YDB_LOG_DEBUG(LogPrefix << "TTxReply : " << TypeName<TEvResponse>() << " ignore progress message by seqNo",
                {"buildInfo", buildInfo},
                {"shardId", shardId},
                {"shardIdx", shardIdx},
                {"actualSeqNo", TStringBuilder() << Self->Generation() << ":" << shardStatus.SeqNoRound},
                {"record", ResponseShortDebugString()},
            );
            Y_ENSURE(actualSeqNo > recordSeqNo);
            return true;
        }

        NIceDb::TNiceDb db(txc.DB);

        auto stats = GetMeteringStats();
        if constexpr (std::is_same_v<TEvResponse, TEvDataShard::TEvBuildIndexProgressResponse>) {
            if (buildInfo.IsBuildGeneratedColumn() && record.HasMeteringStats()
                && record.GetStatus() != NKikimrIndexBuilder::ABORTED)
            {
                const auto& received = record.GetMeteringStats();
                auto& previous = shardStatus.ReceivedMetering;
                const bool stale = received.GetUploadRows() < previous.GetUploadRows()
                    || received.GetUploadBytes() < previous.GetUploadBytes()
                    || received.GetReadRows() < previous.GetReadRows()
                    || received.GetReadBytes() < previous.GetReadBytes()
                    || received.GetCpuTimeUs() < previous.GetCpuTimeUs();
                if (stale) {
                    stats = TMeteringStatsHelper::ZeroValue();
                } else {
                    stats = received - previous;
                    previous = received;
                    UpdateLastKeyAck(shardStatus, buildInfo, record.GetLastKeyAck());
                }
            } else if (buildInfo.IsBuildGeneratedColumn() && record.GetStatus() == NKikimrIndexBuilder::EBuildStatus::IN_PROGRESS
                && shardStatus.LastKeyAck && !record.GetLastKeyAck().empty())
            {
                const auto& tableInfo = *Self->Tables.at(GetShardsPath(Self, buildInfo)->PathId);
                std::vector<NScheme::TTypeInfo> keyTypes;
                for (const auto keyId : tableInfo.KeyColumnIds) {
                    keyTypes.emplace_back(tableInfo.Columns.at(keyId).PType);
                }
                const TSerializedCellVec next(record.GetLastKeyAck());
                const TSerializedCellVec previous(shardStatus.LastKeyAck);
                if (CompareBorders<true, true>(next.GetCells(), previous.GetCells(), true, true, keyTypes) <= 0) {
                    // The persisted key and counters commit together. Replayed acknowledgements add no usage.
                    return true;
                }
            }
        }

        shardStatus.Processed += stats;
        buildInfo.Processed += stats;

        NYql::TIssues issues;
        NYql::IssuesFromMessage(record.GetIssues(), issues);
        shardStatus.DebugMessage = issues.ToString();
        shardStatus.Status = record.GetStatus();

        switch (shardStatus.Status) {
        case NKikimrIndexBuilder::EBuildStatus::INVALID:
            Y_ENSURE(false, "Unreachable");
        case NKikimrIndexBuilder::EBuildStatus::ACCEPTED: // TODO: do we need ACCEPTED?
        case NKikimrIndexBuilder::EBuildStatus::IN_PROGRESS: {
            HandleProgress(db, shardStatus, buildInfo);
            Self->PersistBuildIndexShardStatus(db, BuildId, shardIdx, shardStatus);
            // no progress
            // no pipe close
            return true;
        }
        case NKikimrIndexBuilder::EBuildStatus::DONE: {
            bool erased = buildInfo.InProgressShards.erase(shardIdx);
            Y_ENSURE(erased);
            buildInfo.DoneShards.emplace_back(shardIdx);
            if (!issues.Empty()) {
                Self->PersistBuildIndexAddIssue(db, buildInfo, issues.ToString());
            }
            HandleDone(db, buildInfo);
            PersistDone(db, shardIdx, shardStatus);
            Self->IndexBuildPipes.Close(BuildId, shardId, ctx);
            Progress(BuildId);
            return true;
        }
        case NKikimrIndexBuilder::EBuildStatus::ABORTED: {
            // datashard gracefully rebooted, reschedule shard
            bool erased = buildInfo.InProgressShards.erase(shardIdx);
            Y_ENSURE(erased);
            buildInfo.ToUploadShards.emplace_front(shardIdx);
            Self->PersistBuildIndexShardStatus(db, BuildId, shardIdx, shardStatus);
            Self->IndexBuildPipes.Close(BuildId, shardId, ctx);
            Progress(BuildId);
            return true;
        }
        case NKikimrIndexBuilder::EBuildStatus::BUILD_ERROR:
        case NKikimrIndexBuilder::EBuildStatus::BAD_REQUEST: {
            Self->PersistBuildIndexAddIssue(db, buildInfo, TStringBuilder()
                << "One of the shards report " << shardStatus.Status << " " << shardStatus.DebugMessage
                << " at Filling stage, process has to be canceled"
                << ", shardId: " << shardId
                << ", shardIdx: " << shardIdx);
            Self->PersistBuildIndexShardStatus(db, BuildId, shardIdx, shardStatus);
            if (buildInfo.IsBuildGeneratedColumn()) {
                Self->IndexBuildPipes.CloseAll(BuildId, ctx);
                // Scheduled billing ignores the build after it leaves Filling.
                Bill(buildInfo);
            } else {
                Self->IndexBuildPipes.Close(BuildId, shardId, ctx);
            }

            if (buildInfo.IsBuildIndex()) {
                ChangeState(buildInfo.Id, TIndexBuildInfo::EState::Rejection_Applying);
            } else if (buildInfo.IsBuildColumns()) {
                ChangeState(buildInfo.Id, TIndexBuildInfo::EState::Rejection_DroppingColumns);
            } else {
                Y_ENSURE(false, "TTxShardReply : DoExecute: unknown build type");
            }

            Progress(BuildId);
            return true;
        }
        }
    }

    virtual void HandleProgress(NIceDb::TNiceDb&, TIndexBuildShardStatus& shardStatus, TIndexBuildInfo& buildInfo) {
        Y_ENSURE(false, TStringBuilder() << "HandleProgress is unreachable for " << TypeName<TEvResponse>()
            << ", TIndexBuildInfo: " << buildInfo
            << ", shardStatus: " << shardStatus.ToString());
    }

    virtual void UpdateLastKeyAck(TIndexBuildShardStatus& shardStatus, TIndexBuildInfo& buildInfo, const TString& lastKeyAck) {
        if (!lastKeyAck.empty()) {
            if (shardStatus.LastKeyAck) {
                // Check that all LastKeyAcks monotonically increase
                const auto& tableInfo = *Self->Tables.at(GetShardsPath(Self, buildInfo)->PathId);
                std::vector<NScheme::TTypeInfo> keyTypes;
                keyTypes.reserve(tableInfo.KeyColumnIds.size());
                for (ui32 keyPos: tableInfo.KeyColumnIds) {
                    keyTypes.emplace_back(tableInfo.Columns.at(keyPos).PType);
                }

                TSerializedCellVec next{lastKeyAck};
                TSerializedCellVec prev{shardStatus.LastKeyAck};

                int cmp = CompareBorders<true, true>(next.GetCells(), prev.GetCells(), true, true, keyTypes);
                if (cmp < 0) {
                    YDB_LOG_WARN(LogPrefix << "Check that all LastKeyAcks are monotonously increase",
                        {"next", DebugPrintPoint(keyTypes, next.GetCells(), *AppData()->TypeRegistry)},
                        {"prev", DebugPrintPoint(keyTypes, prev.GetCells(), *AppData()->TypeRegistry)},
                    );
                } else {
                    shardStatus.LastKeyAck = lastKeyAck;
                }
            } else {
                shardStatus.LastKeyAck = lastKeyAck;
            }
        }
    }

    virtual void HandleDone(NIceDb::TNiceDb& db, TIndexBuildInfo& buildInfo) {
        // no action is needed by default
        Y_UNUSED(db, buildInfo);
    }

    virtual TMeteringStats GetMeteringStats() const {
        auto& record = Response->Get()->Record;
        if constexpr (requires { record.MutableMeteringStats(); }) {
            return record.GetMeteringStats();
        }
        Y_ENSURE(false, "Should be overwritten");
    }

    virtual void PersistDone(NIceDb::TNiceDb& db, const TShardIdx& shardIdx, const TIndexBuildShardStatus& shardStatus) {
        Self->PersistBuildIndexShardStatus(db, BuildId, shardIdx, shardStatus);
    }

    virtual TString ResponseShortDebugString() const {
        auto& record = Response->Get()->Record;
        return record.ShortDebugString();
    }
};

struct TSchemeShard::TIndexBuilder::TTxReplySampleK: public TTxShardReply<TEvDataShard::TEvSampleKResponse> {
    explicit TTxReplySampleK(TSelf* self, TEvDataShard::TEvSampleKResponse::TPtr& response)
        : TTxShardReply(self, TIndexBuildId(response->Get()->Record.GetId()), response)
    {
    }

    void HandleDone(NIceDb::TNiceDb& db, TIndexBuildInfo& buildInfo) override {
        auto& record = Response->Get()->Record;

        if (record.ProbabilitiesSize()) {
            Y_ENSURE(record.RowsSize());
            auto& probabilities = record.GetProbabilities();
            auto& rows = *record.MutableRows();
            Y_ENSURE(probabilities.size() == rows.size());
            auto& sample = buildInfo.Sample.Rows;
            auto from = sample.size();
            for (int i = 0; i != probabilities.size(); ++i) {
                if (probabilities[i] >= buildInfo.Sample.MaxProbability) {
                    break;
                }
                sample.emplace_back(probabilities[i], std::move(rows[i]));
            }
            if (buildInfo.Sample.MakeWeakTop(buildInfo.KMeans.K)) {
                from = 0;
            }
            for (; from < sample.size(); ++from) {
                db.Table<Schema::KMeansTreeSample>().Key(buildInfo.Id, from).Update(
                    NIceDb::TUpdate<Schema::KMeansTreeSample::Probability>(sample[from].P),
                    NIceDb::TUpdate<Schema::KMeansTreeSample::Data>(sample[from].Row)
                );
            }
            for (; from < 2*buildInfo.KMeans.K; ++from) {
                db.Table<Schema::KMeansTreeSample>().Key(buildInfo.Id, from).Delete();
            }
        }
    }

    TString ResponseShortDebugString() const override {
        auto& record = Response->Get()->Record;
        return ToShortDebugString(record);
    }
};

struct TSchemeShard::TIndexBuilder::TTxReplyRecomputeKMeans: public TTxShardReply<TEvDataShard::TEvRecomputeKMeansResponse> {
    explicit TTxReplyRecomputeKMeans(TSelf* self, TEvDataShard::TEvRecomputeKMeansResponse::TPtr& response)
        : TTxShardReply(self, TIndexBuildId(response->Get()->Record.GetId()), response)
    {
    }

    void HandleDone(NIceDb::TNiceDb& db, TIndexBuildInfo& buildInfo) override {
        auto& record = Response->Get()->Record;
        Y_ENSURE(record.ClustersSize() == buildInfo.Sample.Rows.size());
        Y_ENSURE(record.ClusterSizesSize() == buildInfo.Sample.Rows.size());
        auto& clusters = record.GetClusters();
        auto& sizes = record.GetClusterSizes();
        for (ui32 i = 0; i < buildInfo.Sample.Rows.size(); i++) {
            if (sizes[i] > 0) {
                buildInfo.Clusters->AggregateToCluster(i, clusters[i], sizes[i]);
            }
        }
        buildInfo.Clusters->RecomputeClusters();
        Self->PersistBuildIndexClustersUpdate(db, buildInfo);
    }

    TString ResponseShortDebugString() const override {
        auto& record = Response->Get()->Record;
        return ToShortDebugString(record);
    }
};

struct TSchemeShard::TIndexBuilder::TTxReplyFilterKMeans: public TTxShardReply<TEvDataShard::TEvFilterKMeansResponse> {
    explicit TTxReplyFilterKMeans(TSelf* self, TEvDataShard::TEvFilterKMeansResponse::TPtr& response)
        : TTxShardReply(self, TIndexBuildId(response->Get()->Record.GetId()), response)
    {
    }

    void HandleDone(NIceDb::TNiceDb& db, TIndexBuildInfo& buildInfo) override {
        auto& record = Response->Get()->Record;
        auto& kmeans = buildInfo.KMeans;
        Y_ENSURE(buildInfo.Sample.Rows.empty());

        if (record.CompactBordersSize()) {
            using TBorder = Schema::KMeansFilterBorders;
            const auto shardIdx = Self->GetShardIdx(TTabletId(record.GetTabletId()));
            const TString data = record.SerializeAsString();
            ui32 count = 0;
            // A compact reply can still contain several wide payloads.
            constexpr size_t chunkBytes = 512_KB;
            for (size_t offset = 0; offset < data.size(); offset += chunkBytes) {
                db.Table<TBorder>().Key(BuildId, kmeans.Level, shardIdx.GetOwnerId(), shardIdx.GetLocalId(), count++).Update(
                    NIceDb::TUpdate<TBorder::Data>(data.substr(offset, chunkBytes)),
                    NIceDb::TUpdate<TBorder::LastPart>(offset + chunkBytes >= data.size()));
            }
            auto& storedCount = kmeans.StoredCompactFilterBorders[{kmeans.Level, shardIdx}];
            for (ui32 part = count; part < storedCount; ++part) {
                db.Table<TBorder>().Key(BuildId, kmeans.Level, shardIdx.GetOwnerId(), shardIdx.GetLocalId(), part).Delete();
            }
            storedCount = count;
            for (auto& border : *record.MutableCompactBorders()) {
                kmeans.AddCompactFilterBorder(border);
            }
        }

        auto persistLegacyRow = [&](const TString& row) {
            using TSample = Schema::KMeansTreeSample;
            db.Table<TSample>().Key(BuildId, ui32(kmeans.FilterBorderRows.size())).Update(
                NIceDb::TUpdate<TSample::Probability>(0),
                NIceDb::TUpdate<TSample::Data>(row));
            kmeans.FilterBorderRows.push_back(row);
        };
        for (const auto& row : record.GetFirstKeyRows()) {
            persistLegacyRow(row);
        }
        for (const auto& row : record.GetLastKeyRows()) {
            persistLegacyRow(row);
        }
    }

    void PersistDone(NIceDb::TNiceDb& db, const TShardIdx& shardIdx, const TIndexBuildShardStatus& shardStatus) override {
        if (Response->Get()->Record.CompactBordersSize()) {
            auto retry = shardStatus;
            retry.Status = NKikimrIndexBuilder::ABORTED;
            TTxShardReply::PersistDone(db, shardIdx, retry);
        } else {
            TTxShardReply::PersistDone(db, shardIdx, shardStatus);
        }
    }

    TString ResponseShortDebugString() const override {
        return NTableIndex::ToShortDebugString(Response->Get()->Record);
    }
};

struct TSchemeShard::TIndexBuilder::TTxReplyLocalKMeans: public TTxShardReply<TEvDataShard::TEvLocalKMeansResponse> {
    explicit TTxReplyLocalKMeans(TSelf* self, TEvDataShard::TEvLocalKMeansResponse::TPtr& response)
        : TTxShardReply(self, TIndexBuildId(response->Get()->Record.GetId()), response)
    {
    }

    void HandleProgress(NIceDb::TNiceDb&, TIndexBuildShardStatus& shardStatus, TIndexBuildInfo& buildInfo) override {
        UpdateLastKeyAck(shardStatus, buildInfo, Response->Get()->Record.GetLastKeyAck());
    }

    void HandleDone(NIceDb::TNiceDb& db, TIndexBuildInfo& buildInfo) override {
        const auto& record = Response->Get()->Record;
        TTabletId shardId = TTabletId(record.GetTabletId());
        TShardIdx shardIdx = Self->GetShardIdx(shardId);
        TIndexBuildShardStatus& shardStatus = buildInfo.Shards.at(shardIdx);
        UpdateLastKeyAck(shardStatus, buildInfo, record.GetLastKeyAck());

        if (record.GetIsEmpty() && buildInfo.KMeans.Parent == 0) {
            // We only handle the root level through MultiLocal if the table has exactly 1 shard.
            // If that shard is empty then it means the whole index is empty.
            buildInfo.KMeans.IsEmpty = true;
            Self->PersistBuildIndexKMeansState(db, buildInfo);
        }
    }
};

struct TSchemeShard::TIndexBuilder::TTxReplyDeltaKMeans: public TTxShardReply<TEvDataShard::TEvDeltaKMeansResponse> {
    explicit TTxReplyDeltaKMeans(TSelf* self, TEvDataShard::TEvDeltaKMeansResponse::TPtr& response)
        : TTxShardReply(self, TIndexBuildId(response->Get()->Record.GetId()), response)
    {
    }

    void UpdateLastKeyAck(TIndexBuildShardStatus& shardStatus, TIndexBuildInfo&, const TString& lastKeyAck) override {
        // LastKeyAck contains main table key cells, but GetShardsPath may already point
        // to a build table at this point, so skip the generic monotonicity check.
        if (!lastKeyAck.empty()) {
            shardStatus.LastKeyAck = lastKeyAck;
        }
    }

    void HandleProgress(NIceDb::TNiceDb&, TIndexBuildShardStatus& shardStatus, TIndexBuildInfo& buildInfo) override {
        UpdateLastKeyAck(shardStatus, buildInfo, Response->Get()->Record.GetLastKeyAck());
    }

    void HandleDone(NIceDb::TNiceDb&, TIndexBuildInfo& buildInfo) override {
        const auto& record = Response->Get()->Record;
        TTabletId shardId = TTabletId(record.GetTabletId());
        TShardIdx shardIdx = Self->GetShardIdx(shardId);
        TIndexBuildShardStatus& shardStatus = buildInfo.Shards.at(shardIdx);
        UpdateLastKeyAck(shardStatus, buildInfo, record.GetLastKeyAck());
    }
};

struct TSchemeShard::TIndexBuilder::TTxReplyReshuffleKMeans: public TTxShardReply<TEvDataShard::TEvReshuffleKMeansResponse> {
    explicit TTxReplyReshuffleKMeans(TSelf* self, TEvDataShard::TEvReshuffleKMeansResponse::TPtr& response)
        : TTxShardReply(self, TIndexBuildId(response->Get()->Record.GetId()), response)
    {
    }

    void UpdateEmptyClusters(NIceDb::TNiceDb& db, TIndexBuildInfo& buildInfo) {
        const auto& record = Response->Get()->Record;
        auto& sizes = buildInfo.Clusters->GetClusterSizes();
        auto n = buildInfo.Clusters->GetClusters().size();
        auto& empty = record.GetEmptyClusters();
        int emptyPos = 0;
        for (ui32 cluster = 0; cluster < n; cluster++) {
            if (emptyPos < empty.size() && empty[emptyPos] == cluster) {
                emptyPos++;
            } else if (!sizes.at(cluster)) {
                // persist non-empty flag as cluster size
                buildInfo.Clusters->SetClusterSize(cluster, 1);
                Self->PersistBuildIndexClusterSize(db, buildInfo, cluster);
            }
        }
    }

    void HandleProgress(NIceDb::TNiceDb& db, TIndexBuildShardStatus& shardStatus, TIndexBuildInfo& buildInfo) override {
        UpdateEmptyClusters(db, buildInfo);
        UpdateLastKeyAck(shardStatus, buildInfo, Response->Get()->Record.GetLastKeyAck());
    }

    void HandleDone(NIceDb::TNiceDb& db, TIndexBuildInfo& buildInfo) override {
        const auto& record = Response->Get()->Record;
        TTabletId shardId = TTabletId(record.GetTabletId());
        TShardIdx shardIdx = Self->GetShardIdx(shardId);
        TIndexBuildShardStatus& shardStatus = buildInfo.Shards.at(shardIdx);
        UpdateEmptyClusters(db, buildInfo);
        UpdateLastKeyAck(shardStatus, buildInfo, record.GetLastKeyAck());
    }
};

struct TSchemeShard::TIndexBuilder::TTxReplyPrefixKMeans: public TTxShardReply<TEvDataShard::TEvPrefixKMeansResponse> {
    explicit TTxReplyPrefixKMeans(TSelf* self, TEvDataShard::TEvPrefixKMeansResponse::TPtr& response)
        : TTxShardReply(self, TIndexBuildId(response->Get()->Record.GetId()), response)
    {
    }

    void UpdateLastKeyAck(TIndexBuildShardStatus& shardStatus, TIndexBuildInfo&, const TString& lastKeyAck) override {
        // The base UpdateLastKeyAck compares cells using main table key types, but the
        // TEvPrefixKMeansResponse's LastKeyAck contains cells from the build table whose
        // key columns include both prefix columns and main table PK columns.
        // Comparing with main table key types only causes out-of-bounds access in
        // CompareBorders when the key column count differs. Skip the monotonicity check
        // (it's just a diagnostic) and update LastKeyAck directly.
        if (!lastKeyAck.empty()) {
            shardStatus.LastKeyAck = lastKeyAck;
        }
    }

    void HandleProgress(NIceDb::TNiceDb&, TIndexBuildShardStatus& shardStatus, TIndexBuildInfo& buildInfo) override {
        UpdateLastKeyAck(shardStatus, buildInfo, Response->Get()->Record.GetLastKeyAck());
    }

    void HandleDone(NIceDb::TNiceDb& db, TIndexBuildInfo& buildInfo) override {
        const auto& record = Response->Get()->Record;
        TTabletId shardId = TTabletId(record.GetTabletId());
        TShardIdx shardIdx = Self->GetShardIdx(shardId);
        TIndexBuildShardStatus& shardStatus = buildInfo.Shards.at(shardIdx);
        UpdateLastKeyAck(shardStatus, buildInfo, record.GetLastKeyAck());
        Y_UNUSED(db);
    }
};

struct TSchemeShard::TIndexBuilder::TTxReplyUploadSample: public TSchemeShard::TIndexBuilder::TTxReply {
private:
    TEvIndexBuilder::TEvUploadSampleKResponse::TPtr UploadSample;

public:
    explicit TTxReplyUploadSample(TSelf* self, TEvIndexBuilder::TEvUploadSampleKResponse::TPtr& uploadSample)
        : TTxReply(self, TIndexBuildId(uploadSample->Get()->Record.GetId()))
        , UploadSample(uploadSample)
    {
    }

    bool DoExecute([[maybe_unused]] TTransactionContext& txc, [[maybe_unused]] const TActorContext& ctx) override {
        const auto& record = UploadSample->Get()->Record;

        YDB_LOG_NOTICE(LogPrefix << "TTxReply : TEvUploadSampleKResponse",
            {"buildId", BuildId},
        );

        const auto* buildInfoPtr = Self->IndexBuilds.FindPtr(BuildId);
        if (!buildInfoPtr) {
            return true;
        }

        auto& buildInfo = *buildInfoPtr->get();
        YDB_LOG_DEBUG(LogPrefix << "TTxReply : TEvUploadSampleKResponse",
            {"buildInfo", buildInfo},
            {"record", record.ShortDebugString()},
        );
        Y_ENSURE(buildInfo.IsBuildVectorIndex() || buildInfo.IsBuildFulltextIndex());

        if (buildInfo.State != TIndexBuildInfo::EState::Filling) {
            YDB_LOG_INFO(LogPrefix << "TTxReply : TEvUploadSampleKResponse superfluous event",
                {"buildId", BuildId},
            );
            return true;
        }
        Y_ENSURE(!buildInfo.IsBuildVectorIndex() || buildInfo.Sample.State == TIndexBuildInfo::TSample::EState::Upload);

        NIceDb::TNiceDb db(txc.DB);

        const auto status = record.GetUploadStatus();
        const bool borderUpload = buildInfo.IsBuildVectorIndex() && buildInfo.KMeans.State == TIndexBuildInfo::TKMeans::FilterBorders;
        if (borderUpload && status == Ydb::StatusIds::SUCCESS) {
            // Fold in the upload when the filter shard metering and borders are cleared.
            buildInfo.KMeans.BorderUploadMetering = record.GetMeteringStats();
        } else {
            buildInfo.Processed += record.GetMeteringStats();
            if (borderUpload && !buildInfo.DoneShards.empty()) {
                ClearDoneShards(txc, buildInfo);
            } else {
                Self->PersistBuildIndexProcessed(db, buildInfo);
            }
        }

        NYql::TIssues issues;
        NYql::IssuesFromMessage(record.GetIssues(), issues);

        if (status == Ydb::StatusIds::SUCCESS) {
            buildInfo.Sample.State = TIndexBuildInfo::TSample::EState::Done;
            Progress(BuildId);
        } else {
            NYql::TIssues issues;
            NYql::IssuesFromMessage(record.GetIssues(), issues);
            Self->PersistBuildIndexAddIssue(db, buildInfo, issues.ToString());

            if (buildInfo.IsBuildIndex()) {
                ChangeState(buildInfo.Id, TIndexBuildInfo::EState::Rejection_Applying);
            } else if (buildInfo.IsBuildColumns()) {
                ChangeState(buildInfo.Id, TIndexBuildInfo::EState::Rejection_DroppingColumns);
            } else {
                Y_ENSURE(false, "TTxReplyUploadSample : DoExecute: unknown build type");
            }

            Progress(BuildId);
        }

        return true;
    }
};

struct TSchemeShard::TIndexBuilder::TTxReplyValidateUniqueIndex: public TTxShardReply<TEvDataShard::TEvValidateUniqueIndexResponse> {
    TTxReplyValidateUniqueIndex(TSelf* self, TEvDataShard::TEvValidateUniqueIndexResponse::TPtr& response)
        : TTxShardReply(self, TIndexBuildId(response->Get()->Record.GetId()), response)
    {
    }

    void HandleDone(NIceDb::TNiceDb& db, TIndexBuildInfo& buildInfo) override {
        const auto& record = Response->Get()->Record;
        TTabletId shardId = TTabletId(record.GetTabletId());
        TShardIdx shardIdx = Self->GetShardIdx(shardId);
        TIndexBuildShardStatus& shardStatus = buildInfo.Shards.at(shardIdx);

        if (const TString& key = record.GetFirstIndexKey()) {
            shardStatus.Range.From = TSerializedCellVec(key);
        }
        if (const TString& key = record.GetLastIndexKey()) {
            shardStatus.Range.To = TSerializedCellVec(key);
        }

        Self->PersistBuildIndexShardRange(db, BuildId, shardIdx, shardStatus);
    }
};

struct TSchemeShard::TIndexBuilder::TTxReplyFulltextIndex: public TTxShardReply<TEvDataShard::TEvBuildFulltextIndexResponse> {
    TTxReplyFulltextIndex(TSelf* self, TEvDataShard::TEvBuildFulltextIndexResponse::TPtr& response)
        : TTxShardReply(self, TIndexBuildId(response->Get()->Record.GetId()), response)
    {
    }

    void HandleProgress(NIceDb::TNiceDb&, TIndexBuildShardStatus& shardStatus, TIndexBuildInfo& buildInfo) override {
        UpdateLastKeyAck(shardStatus, buildInfo, Response->Get()->Record.GetLastKeyAck());
    }

    void HandleDone(NIceDb::TNiceDb& db, TIndexBuildInfo& buildInfo) override {
        const auto& record = Response->Get()->Record;
        TTabletId shardId = TTabletId(record.GetTabletId());
        TShardIdx shardIdx = Self->GetShardIdx(shardId);
        TIndexBuildShardStatus& shardStatus = buildInfo.Shards.at(shardIdx);
        UpdateLastKeyAck(shardStatus, buildInfo, record.GetLastKeyAck());

        shardStatus.DocCount = record.GetDocCount();
        shardStatus.TotalDocLength = record.GetTotalDocLength();

        Self->PersistBuildIndexShardStatusFulltext(db, BuildId, shardIdx, shardStatus);
    }
};

struct TSchemeShard::TIndexBuilder::TTxReplyFulltextDict: public TTxShardReply<TEvDataShard::TEvBuildFulltextDictResponse> {
    TTxReplyFulltextDict(TSelf* self, TEvDataShard::TEvBuildFulltextDictResponse::TPtr& response)
        : TTxShardReply(self, TIndexBuildId(response->Get()->Record.GetId()), response)
    {
    }

    void HandleDone(NIceDb::TNiceDb& db, TIndexBuildInfo& buildInfo) override {
        const auto& record = Response->Get()->Record;

        if (record.GetFirstTokenRows() || record.GetLastTokenRows() ||
            record.GetFirstPrefixDocCount() || record.GetLastPrefixDocCount()) {
            TTabletId shardId = TTabletId(record.GetTabletId());
            TShardIdx shardIdx = Self->GetShardIdx(shardId);
            TIndexBuildShardStatus& shardStatus = buildInfo.Shards.at(shardIdx);

            shardStatus.FirstToken = record.GetFirstToken();
            shardStatus.FirstTokenRows = record.GetFirstTokenRows();
            shardStatus.LastToken = record.GetLastToken();
            shardStatus.LastTokenRows = record.GetLastTokenRows();

            shardStatus.FirstPrefix = record.GetFirstPrefix();
            shardStatus.FirstPrefixDocCount = record.GetFirstPrefixDocCount();
            shardStatus.FirstPrefixSumDocLength = record.GetFirstPrefixSumDocLength();
            shardStatus.LastPrefix = record.GetLastPrefix();
            shardStatus.LastPrefixDocCount = record.GetLastPrefixDocCount();
            shardStatus.LastPrefixSumDocLength = record.GetLastPrefixSumDocLength();

            Self->PersistBuildIndexShardStatusFulltext(db, BuildId, shardIdx, shardStatus);
        }
    }
};

struct TSchemeShard::TIndexBuilder::TTxReplyProgress: public TTxShardReply<TEvDataShard::TEvBuildIndexProgressResponse> {
    explicit TTxReplyProgress(TSelf* self, TEvDataShard::TEvBuildIndexProgressResponse::TPtr& response)
        : TTxShardReply(self, TIndexBuildId(response->Get()->Record.GetId()), response)
    {
    }

    void HandleProgress(NIceDb::TNiceDb&, TIndexBuildShardStatus& shardStatus, TIndexBuildInfo& buildInfo) override {
        const auto& record = Response->Get()->Record;
        if (!buildInfo.IsBuildGeneratedColumn() || !record.HasMeteringStats()) {
            UpdateLastKeyAck(shardStatus, buildInfo, record.GetLastKeyAck());
        }
    }

    TMeteringStats GetMeteringStats() const override {
        auto& record = Response->Get()->Record;
        // Older senders and ordinary indexes retain the historical equal read/write estimate.
        TMeteringStats result;
        result.SetUploadRows(record.GetRowsDelta());
        result.SetUploadBytes(record.GetBytesDelta());
        result.SetReadRows(record.GetRowsDelta());
        result.SetReadBytes(record.GetBytesDelta());
        return result;
    }
};

struct TSchemeShard::TIndexBuilder::TTxReplyCompleted: public TSchemeShard::TIndexBuilder::TTxReply {
private:
    TTxId CompletedTxId;
public:
    explicit TTxReplyCompleted(TSelf* self, TTxId completedTxId)
        : TTxReply(self, InvalidIndexBuildId)
        , CompletedTxId(completedTxId)
    {}

    bool DoExecute(TTransactionContext& txc, [[maybe_unused]] const TActorContext& ctx) override {
        const auto txId = CompletedTxId;

        const auto* buildIdPtr = Self->TxIdToIndexBuilds.FindPtr(txId);

        if (Self->TxIdToDependentIndexBuild.contains(txId)) {
            THashSet<TIndexBuildId> deps = std::move(Self->TxIdToDependentIndexBuild.at(txId));
            Self->TxIdToDependentIndexBuild.erase(txId);
            for (auto& dependentBuildId: deps) {
                YDB_LOG_NOTICE(LogPrefix << "TTxReply: trying to resume dependent index build",
                    {"txId", txId},
                    {"dependentBuildId", dependentBuildId},
                );
                if (Self->IndexBuilds.contains(dependentBuildId)) {
                    auto& buildInfo = *Self->IndexBuilds.at(dependentBuildId);
                    buildInfo.DependencyTxIds.erase(txId);
                    Progress(dependentBuildId);
                }
            }
            if (!buildIdPtr) {
                return true;
            }
        }

        if (!buildIdPtr) {
            YDB_LOG_INFO(LogPrefix << "TTxReply : TEvNotifyTxCompletionResult superfluous message",
                {"txId", txId},
            );
            return true;
        }

        BuildId = *buildIdPtr;
        auto& buildInfo = *Self->IndexBuilds.at(BuildId);
        YDB_LOG_INFO(LogPrefix << "TTxReply : TEvNotifyTxCompletionResult",
            {"buildId", BuildId},
            {"txId", txId},
        );
        YDB_LOG_DEBUG(LogPrefix << "TTxReply : TEvNotifyTxCompletionResult",
            {"buildInfo", buildInfo},
            {"txId", txId},
        );

        NIceDb::TNiceDb db(txc.DB);

        if (buildInfo.IsBuildGeneratedColumn()) {
            const auto phase = buildInfo.State;
            if (phase == TIndexBuildInfo::EState::Done || phase == TIndexBuildInfo::EState::Cancelled ||
                phase == TIndexBuildInfo::EState::Rejected ||
                ((phase == TIndexBuildInfo::EState::Cancellation_DroppingColumns ||
                  phase == TIndexBuildInfo::EState::Rejection_DroppingColumns) && txId != buildInfo.DropColumnsTxId) ||
                ((phase == TIndexBuildInfo::EState::Cancellation_Applying ||
                  phase == TIndexBuildInfo::EState::Rejection_Applying) && txId != buildInfo.ApplyTxId) ||
                ((phase == TIndexBuildInfo::EState::Unlocking || phase == TIndexBuildInfo::EState::Cancellation_Unlocking ||
                  phase == TIndexBuildInfo::EState::Rejection_Unlocking) && txId != buildInfo.UnlockTxId))
            {
                return true;
            }
        }

        buildInfo.CleanupAllocationPending = false;

        switch (const auto state = buildInfo.State; state) {
        case TIndexBuildInfo::EState::Locking:
        {
            Y_ENSURE(txId == buildInfo.LockTxId);

            buildInfo.LockTxDone = true;
            Self->PersistBuildIndexLockTx(db, buildInfo);
            break;
        }
        case TIndexBuildInfo::EState::AlterMainTable:
        {
            Y_ENSURE(txId == buildInfo.AlterMainTableTxId);

            buildInfo.AlterMainTableTxDone = true;
            Self->PersistBuildIndexAlterMainTableTx(db, buildInfo);
            break;
        }
        case TIndexBuildInfo::EState::CreateBuildSequence:
        {
            Y_ENSURE(txId == buildInfo.CreateBuildSequenceTxId);

            buildInfo.CreateBuildSequenceTxDone = true;
            Self->PersistBuildIndexCreateBuildSequenceTx(db, buildInfo);
            break;
        }
        case TIndexBuildInfo::EState::Initiating:
        {
            Y_ENSURE(txId == buildInfo.InitiateTxId);

            buildInfo.InitiateTxDone = true;
            Self->PersistBuildIndexInitiateTx(db, buildInfo);
            break;
        }
        case TIndexBuildInfo::EState::Cancellation_DroppingColumns:
        case TIndexBuildInfo::EState::Rejection_DroppingColumns:
        {
            Y_ENSURE(txId == buildInfo.DropColumnsTxId);

            buildInfo.DropColumnsTxDone = true;
            Self->PersistBuildIndexDropColumnsTx(db, buildInfo);
            break;
        }
        case TIndexBuildInfo::EState::DropBuild:
        case TIndexBuildInfo::EState::CreateBuild:
        case TIndexBuildInfo::EState::LockBuild:
        case TIndexBuildInfo::EState::AlterSequence:
        case TIndexBuildInfo::EState::AlterIndexTable:
        case TIndexBuildInfo::EState::PrepareValidation:
        case TIndexBuildInfo::EState::PrepareVectorIndex:
        case TIndexBuildInfo::EState::Applying:
        case TIndexBuildInfo::EState::Cancellation_Applying:
        case TIndexBuildInfo::EState::Rejection_Applying:
        {
            Y_ENSURE(txId == buildInfo.ApplyTxId, state);

            buildInfo.ApplyTxDone = true;
            Self->PersistBuildIndexApplyTx(db, buildInfo);
            break;
        }
        case TIndexBuildInfo::EState::Unlocking:
        case TIndexBuildInfo::EState::Cancellation_Unlocking:
        case TIndexBuildInfo::EState::Rejection_Unlocking:
        {
            Y_ENSURE(txId == buildInfo.UnlockTxId, state);

            buildInfo.UnlockTxDone = true;
            Self->PersistBuildIndexUnlockTx(db, buildInfo);
            break;
        }
        case TIndexBuildInfo::EState::Invalid:
        // The provisioning prefix issues no scheme tx of its own (it delegates to child builds), so it
        // never receives a tx-completion here.
        case TIndexBuildInfo::EState::ProvisioningRowIdColumn:
        case TIndexBuildInfo::EState::ProvisioningRowIdUniqueIndex:
        case TIndexBuildInfo::EState::GatheringStatistics:
        case TIndexBuildInfo::EState::Filling:
        case TIndexBuildInfo::EState::Done:
        case TIndexBuildInfo::EState::Cancelled:
        case TIndexBuildInfo::EState::Rejected:
            Y_ENSURE(false, "Unreachable " << state);
        }

        Progress(BuildId);

        return true;
    }
};

struct TSchemeShard::TIndexBuilder::TTxReplyModify: public TSchemeShard::TIndexBuilder::TTxReply {
private:
    TEvSchemeShard::TEvModifySchemeTransactionResult::TPtr ModifyResult;
public:
    explicit TTxReplyModify(TSelf* self, TEvSchemeShard::TEvModifySchemeTransactionResult::TPtr& modifyResult)
        : TTxReply(self, InvalidIndexBuildId)
        , ModifyResult(modifyResult)
    {}

    void ReplyOnCreation(const TIndexBuildInfo& buildInfo,
                         const Ydb::StatusIds::StatusCode status = Ydb::StatusIds::SUCCESS) {
        auto responseEv = MakeHolder<TEvIndexBuilder::TEvCreateResponse>(ui64(buildInfo.Id));

        Fill(*responseEv->Record.MutableIndexBuild(), buildInfo);

        auto& response = responseEv->Record;
        response.SetStatus(status);

        if (buildInfo.GetIssue()) {
            AddIssue(response.MutableIssues(), buildInfo.GetIssue());
        }

        YDB_LOG_NOTICE(LogPrefix << "TIndexBuilder::TTxReply: ReplyOnCreation",
            {"buildId", buildInfo.Id},
            {"status", Ydb::StatusIds::StatusCode_Name(status)},
            {"error", buildInfo.GetIssue()},
            {"replyTo", buildInfo.CreateSender.ToString()},
            {"message", responseEv->Record.ShortDebugString()},
        );

        Send(buildInfo.CreateSender, std::move(responseEv), 0, buildInfo.SenderCookie);
    }

    bool DoExecute(TTransactionContext& txc, [[maybe_unused]] const TActorContext& ctx) override {
        const auto& record = ModifyResult->Get()->Record;
        const auto txId = TTxId(record.GetTxId());

        const auto* buildIdPtr = Self->TxIdToIndexBuilds.FindPtr(txId);
        if (!buildIdPtr) {
            YDB_LOG_INFO(LogPrefix << "TTxReply : TEvModifySchemeTransactionResult superfluous message",
                {"cookie", ModifyResult->Cookie},
                {"record", record.ShortDebugString()},
                {"status", NKikimrScheme::EStatus_Name(record.GetStatus())},
            );
            return true;
        }

        BuildId = *buildIdPtr;
        // We need this because we use buildInfo after EraseBuildInfo
        auto buildInfoPin = Self->IndexBuilds.at(BuildId);
        auto& buildInfo = *buildInfoPin;
        YDB_LOG_INFO(LogPrefix << "TTxReply : TEvModifySchemeTransactionResult",
            {"buildId", BuildId},
            {"cookie", ModifyResult->Cookie},
            {"record", record.ShortDebugString()},
            {"status", NKikimrScheme::EStatus_Name(record.GetStatus())},
        );
        YDB_LOG_DEBUG(LogPrefix << "TTxReply : TEvModifySchemeTransactionResult",
            {"buildInfo", buildInfo},
            {"cookie", ModifyResult->Cookie},
            {"record", record.ShortDebugString()},
            {"status", NKikimrScheme::EStatus_Name(record.GetStatus())},
        );

        if (buildInfo.IsBuildGeneratedColumn()) {
            const auto phase = buildInfo.State;
            if (phase == TIndexBuildInfo::EState::Done || phase == TIndexBuildInfo::EState::Cancelled ||
                phase == TIndexBuildInfo::EState::Rejected ||
                ((phase == TIndexBuildInfo::EState::Cancellation_DroppingColumns ||
                  phase == TIndexBuildInfo::EState::Rejection_DroppingColumns) && txId != buildInfo.DropColumnsTxId) ||
                ((phase == TIndexBuildInfo::EState::Cancellation_Applying ||
                  phase == TIndexBuildInfo::EState::Rejection_Applying) && txId != buildInfo.ApplyTxId) ||
                ((phase == TIndexBuildInfo::EState::Unlocking || phase == TIndexBuildInfo::EState::Cancellation_Unlocking ||
                  phase == TIndexBuildInfo::EState::Rejection_Unlocking) && txId != buildInfo.UnlockTxId))
            {
                return true;
            }
        }

        buildInfo.CleanupAllocationPending = false;

        const auto state = buildInfo.State;
        NIceDb::TNiceDb db(txc.DB);

        auto replyOnCreation = [&] {
            auto statusCode = TranslateStatusCode(buildInfo.LockTxStatus);

            if (statusCode != Ydb::StatusIds::SUCCESS) {
                Self->PersistBuildIndexAddIssue(db, buildInfo, TStringBuilder()
                    << "At " << state << " state got unsuccess propose result"
                    << ", status: " << NKikimrScheme::EStatus_Name(record.GetStatus())
                    << ", reason: " << record.GetReason());
                if (!Self->PersistBuildIndexForget(db, buildInfo)) {
                    return false;
                }
                EraseBuildInfo(buildInfo);
            }

            ReplyOnCreation(buildInfo, statusCode);
            return true;
        };

        auto shouldRetry = [&]() {
            if (record.GetStatus() == NKikimrScheme::StatusMultipleModifications) {
                // most modifications are forbidden during index build, however,
                // copying the main table without indexes, or at least without the
                // new unfinished index is allowed. in this case the main table will
                // have PathStateCopying and we just need to retry our proposal when
                // copying finishes.
                auto it = Self->PathsById.find(buildInfo.TablePathId);
                if (it != Self->PathsById.end() && it->second->PathState == NKikimrSchemeOp::EPathStateCopying) {
                    auto copyTxId = it->second->LastTxId;
                    YDB_LOG_INFO(LogPrefix << "TTxReply : Waiting for txId to retry index build",
                        {"txId", copyTxId},
                        {"buildId", BuildId},
                    );
                    buildInfo.DependencyTxIds.insert(copyTxId);
                    Self->TxIdToDependentIndexBuild[copyTxId].insert(buildInfo.Id);
                    // subscribe to tx notification
                    Send(Self->SelfId(), MakeHolder<TEvSchemeShard::TEvNotifyTxCompletion>(ui64(copyTxId)));
                    return true;
                }
            }
            return false;
        };

        auto ifErrorMoveTo = [&] (TIndexBuildInfo::EState to) {
            if (record.GetStatus() == NKikimrScheme::StatusAccepted) {
                // no op
                return;
            }
            Self->PersistBuildIndexAddIssue(db, buildInfo, TStringBuilder()
                << "At " << state << " state got unsuccess propose result"
                << ", status: " << NKikimrScheme::EStatus_Name(record.GetStatus())
                << ", reason: " << record.GetReason());
            ChangeState(buildInfo.Id, to);
        };

        auto resetApplyTx = [&] (NKikimrScheme::EStatus status = NKikimrScheme::StatusSuccess) {
            Self->TxIdToIndexBuilds.erase(txId);
            buildInfo.ApplyTxId = InvalidTxId;
            buildInfo.ApplyTxStatus = status;
            buildInfo.ApplyTxDone = false;
            Self->PersistBuildIndexApplyTx(db, buildInfo);
        };

        auto rejectedProposal = [&] {
            switch (record.GetStatus()) {
            case NKikimrScheme::StatusPathDoesNotExist:
            case NKikimrScheme::StatusPathIsNotDirectory:
            case NKikimrScheme::StatusSchemeError:
            case NKikimrScheme::StatusNameConflict:
            case NKikimrScheme::StatusInvalidParameter:
            case NKikimrScheme::StatusMultipleModifications:
            case NKikimrScheme::StatusReadOnly:
            case NKikimrScheme::StatusAccessDenied:
            case NKikimrScheme::StatusNotAvailable:
            case NKikimrScheme::StatusPreconditionFailed:
            case NKikimrScheme::StatusRedirectDomain:
            case NKikimrScheme::StatusQuotaExceeded:
            case NKikimrScheme::StatusResourceExhausted:
                return true;
            default:
                return false;
            }
        };

        auto keepGeneratedFinalize = [&] {
            if (!buildInfo.IsBuildGeneratedColumn() || !buildInfo.InitiateTxDone) {
                return false;
            }
            if (Self->Operations.contains(txId)) {
                // Read-only mode can refuse a retry before the duplicate-operation
                // check. The original active operation still proves acceptance.
                buildInfo.ApplyTxStatus = NKikimrScheme::StatusAccepted;
                Self->PersistBuildIndexApplyTx(db, buildInfo);
                return true;
            }
            // Self-proposal retries return Accepted while the operation is in flight.
            // A missing/unknown result must retain its id; recorded acceptance or
            // completion must never be replaced with cancellation after a late reply.
            return buildInfo.ApplyTxDone || buildInfo.ApplyTxStatus == NKikimrScheme::StatusAccepted ||
                (record.GetStatus() != NKikimrScheme::StatusAccepted && !rejectedProposal());
        };

        auto resetDropTx = [&] (NKikimrScheme::EStatus status = NKikimrScheme::StatusSuccess, bool done = false) {
            if (buildInfo.IsBuildGeneratedColumn()) {
                Self->TxIdToIndexBuilds.erase(txId);
            }
            buildInfo.DropColumnsTxId = InvalidTxId;
            buildInfo.DropColumnsTxStatus = status;
            buildInfo.DropColumnsTxDone = done;
            Self->PersistBuildIndexDropColumnsTx(db, buildInfo);
        };

        auto retryGeneratedColumnDrop = [&] {
            if (!buildInfo.IsBuildGeneratedColumn() || record.GetStatus() == NKikimrScheme::StatusAccepted) {
                return false;
            }
            if (Self->Operations.contains(txId) || buildInfo.DropColumnsTxStatus == NKikimrScheme::StatusAccepted) {
                buildInfo.DropColumnsTxStatus = NKikimrScheme::StatusAccepted;
                Self->PersistBuildIndexDropColumnsTx(db, buildInfo);
                Progress(BuildId);
                return true;
            }
            if (!rejectedProposal()) {
                buildInfo.DropColumnsTxStatus = NKikimrScheme::StatusAccepted;
                Self->PersistBuildIndexDropColumnsTx(db, buildInfo);
                Progress(BuildId);
                return true;
            }
            if (shouldRetry()) {
                resetDropTx();
                return true;
            }
            const auto* table = Self->Tables.FindPtr(buildInfo.TablePathId);
            const auto* column = table ? (*table)->Columns.FindPtr(buildInfo.BuildColumns.front().ColumnId) : nullptr;
            if (!column || column->IsDropped() || !column->IsBuildInProgress) {
                resetDropTx(NKikimrScheme::StatusAccepted, true);
                Progress(BuildId);
                return true;
            }
            resetDropTx(record.GetStatus());
            if (!IsTransientGeneratedCleanupStatus(record.GetStatus())) {
                Self->PersistBuildIndexAddIssue(db, buildInfo, TStringBuilder()
                    << "Generated column cleanup of column " << buildInfo.BuildColumns.front().ColumnName
                    << " is blocked: " << NKikimrScheme::EStatus_Name(record.GetStatus()) << ": " << record.GetReason()
                    << "; automatic recovery probes retain the table lock until cleanup succeeds");
            }
            Progress(BuildId);
            return true;
        };

        auto retryGeneratedUnlock = [&] {
            if (!buildInfo.IsBuildGeneratedColumn()) {
                return false;
            }
            if (Self->Operations.contains(txId) || buildInfo.UnlockTxStatus == NKikimrScheme::StatusAccepted) {
                buildInfo.UnlockTxStatus = NKikimrScheme::StatusAccepted;
            } else if (const auto* owner = Self->LockedPaths.FindPtr(buildInfo.TablePathId);
                !owner || *owner != buildInfo.LockTxId)
            {
                Self->TxIdToIndexBuilds.erase(txId);
                const auto terminal = state == TIndexBuildInfo::EState::Unlocking ? TIndexBuildInfo::EState::Done :
                    state == TIndexBuildInfo::EState::Cancellation_Unlocking ? TIndexBuildInfo::EState::Cancelled :
                    TIndexBuildInfo::EState::Rejected;
                ChangeState(BuildId, terminal);
                Progress(BuildId);
                return true;
            } else if (shouldRetry()) {
                Self->TxIdToIndexBuilds.erase(txId);
                buildInfo.UnlockTxId = InvalidTxId;
                buildInfo.UnlockTxStatus = NKikimrScheme::StatusSuccess;
                buildInfo.UnlockTxDone = false;
                Self->PersistBuildIndexUnlockTx(db, buildInfo);
                return true;
            } else if (rejectedProposal()) {
                Self->TxIdToIndexBuilds.erase(txId);
                buildInfo.UnlockTxId = InvalidTxId;
                buildInfo.UnlockTxDone = false;
                buildInfo.UnlockTxStatus = record.GetStatus();
                if (!IsTransientGeneratedCleanupStatus(record.GetStatus())) {
                    Self->PersistBuildIndexAddIssue(db, buildInfo, TStringBuilder()
                        << "Generated column lock release blocked: " << NKikimrScheme::EStatus_Name(record.GetStatus())
                        << ": " << record.GetReason() << "; automatic recovery probes retain the original lock owner");
                }
            } else {
                buildInfo.UnlockTxStatus = NKikimrScheme::StatusAccepted;
            }
            Self->PersistBuildIndexUnlockTx(db, buildInfo);
            Progress(BuildId);
            return true;
        };

        switch (state) {
        case TIndexBuildInfo::EState::Locking:
        {
            Y_ENSURE(txId == buildInfo.LockTxId);

            buildInfo.LockTxStatus = record.GetStatus();
            if (buildInfo.IsBuildGeneratedColumn() && buildInfo.LockTxId != InvalidTxId &&
                Self->Tables.contains(buildInfo.TablePathId))
            {
                const auto* owner = Self->LockedPaths.FindPtr(buildInfo.TablePathId);
                if (owner && *owner == buildInfo.LockTxId) {
                    // A retry refused at admission cannot revoke this original accepted lock.
                    buildInfo.LockTxStatus = NKikimrScheme::StatusAccepted;
                }
            }
            Self->PersistBuildIndexLockTx(db, buildInfo);

            if (!replyOnCreation()) {
                return false;
            }
            break;
        }
        case TIndexBuildInfo::EState::AlterMainTable:
        {
            Y_ENSURE(txId == buildInfo.AlterMainTableTxId);

            if (buildInfo.IsBuildGeneratedColumn()
                && buildInfo.AlterMainTableTxStatus == NKikimrScheme::StatusAccepted)
            {
                // Acceptance is committed atomically with the exact ALTER. A late refusal
                // (including read-only admission on retry) cannot revoke that operation.
                break;
            }
            if (shouldRetry()) {
                buildInfo.AlterMainTableTxId = InvalidTxId;
                buildInfo.AlterMainTableTxStatus = NKikimrScheme::StatusSuccess;
                buildInfo.AlterMainTableTxDone = false;
                Self->PersistBuildIndexAlterMainTableTx(db, buildInfo);
            } else {
                buildInfo.AlterMainTableTxStatus = record.GetStatus();
                Self->PersistBuildIndexAlterMainTableTx(db, buildInfo);
                ifErrorMoveTo(TIndexBuildInfo::EState::Rejection_Unlocking);
            }
            break;
        }
        case TIndexBuildInfo::EState::CreateBuildSequence:
        {
            Y_ENSURE(txId == buildInfo.CreateBuildSequenceTxId);

            if (shouldRetry()) {
                buildInfo.CreateBuildSequenceTxId = InvalidTxId;
                buildInfo.CreateBuildSequenceTxStatus = NKikimrScheme::StatusSuccess;
                buildInfo.CreateBuildSequenceTxDone = false;
                Self->PersistBuildIndexCreateBuildSequenceTx(db, buildInfo);
            } else {
                buildInfo.CreateBuildSequenceTxStatus = record.GetStatus();
                Self->PersistBuildIndexCreateBuildSequenceTx(db, buildInfo);
                ifErrorMoveTo(TIndexBuildInfo::EState::Rejection_Unlocking);
            }
            break;
        }
        case TIndexBuildInfo::EState::Initiating:
        {
            Y_ENSURE(txId == buildInfo.InitiateTxId);

            buildInfo.InitiateTxStatus = record.GetStatus();
            Self->PersistBuildIndexInitiateTx(db, buildInfo);

            if (buildInfo.IsBuildColumns()) {
                ifErrorMoveTo(TIndexBuildInfo::EState::Rejection_DroppingColumns);
            } else {
                ifErrorMoveTo(TIndexBuildInfo::EState::Rejection_Unlocking);
            }
            break;
        }
        case TIndexBuildInfo::EState::AlterIndexTable: {
            Y_ENSURE(txId == buildInfo.ApplyTxId, state);

            if (record.GetStatus() != NKikimrScheme::StatusAccepted &&
                record.GetStatus() != NKikimrScheme::StatusAlreadyExists) {
                // Failure to pre-shard the final index table is non-critical, we just proceed as is
                buildInfo.ApplyTxStatus = NKikimrScheme::StatusAccepted;
                buildInfo.ApplyTxDone = true;
                Self->PersistBuildIndexAddIssue(db, buildInfo, TStringBuilder()
                    << "At " << state << " state got unsuccess propose result"
                    << ", status: " << NKikimrScheme::EStatus_Name(record.GetStatus())
                    << ", reason: " << record.GetReason());
            } else {
                buildInfo.ApplyTxStatus = record.GetStatus();
            }
            Self->PersistBuildIndexApplyTx(db, buildInfo);
            break;
        }
        case TIndexBuildInfo::EState::DropBuild:
        case TIndexBuildInfo::EState::CreateBuild:
        case TIndexBuildInfo::EState::LockBuild:
        case TIndexBuildInfo::EState::AlterSequence:
        case TIndexBuildInfo::EState::PrepareValidation:
        case TIndexBuildInfo::EState::PrepareVectorIndex:
        {
            Y_ENSURE(txId == buildInfo.ApplyTxId, state);

            if (shouldRetry()) {
                buildInfo.ApplyTxId = InvalidTxId;
                buildInfo.ApplyTxStatus = NKikimrScheme::StatusSuccess;
                buildInfo.ApplyTxDone = false;
                Self->PersistBuildIndexApplyTx(db, buildInfo);
            } else {
                if (record.GetStatus() != NKikimrScheme::StatusAccepted &&
                    record.GetStatus() != NKikimrScheme::StatusAlreadyExists) {
                    // Otherwise we won't cancel the index build correctly
                    buildInfo.ApplyTxId = {};
                    buildInfo.ApplyTxStatus = NKikimrScheme::StatusSuccess;
                    buildInfo.ApplyTxDone = false;
                } else {
                    buildInfo.ApplyTxStatus = record.GetStatus();
                }
                Self->PersistBuildIndexApplyTx(db, buildInfo);
                ifErrorMoveTo(TIndexBuildInfo::EState::Rejection_Applying);
            }
            break;
        }
        case TIndexBuildInfo::EState::Applying:
        {
            Y_ENSURE(txId == buildInfo.ApplyTxId);

            if (buildInfo.IsBuildGeneratedColumn() && buildInfo.InitiateTxDone) {
                const auto* table = Self->Tables.FindPtr(buildInfo.TablePathId);
                const auto* column = table ? (*table)->Columns.FindPtr(buildInfo.BuildColumns.front().ColumnId) : nullptr;
                if (column && !column->IsDropped() && !column->IsBuildInProgress) {
                    // Apply may have committed before its Accepted reply was persisted by
                    // the builder. Publication proves acceptance; retain its id and await
                    // completion even if a same-id reproposal was subsequently rejected.
                    buildInfo.ApplyTxStatus = NKikimrScheme::StatusAccepted;
                    Self->PersistBuildIndexApplyTx(db, buildInfo);
                    Progress(BuildId);
                    return true;
                }
            }
            if (keepGeneratedFinalize()) {
                Progress(BuildId);
                return true;
            }
            if (shouldRetry()) {
                if (buildInfo.IsBuildGeneratedColumn()) {
                    Self->TxIdToIndexBuilds.erase(txId);
                }
                buildInfo.ApplyTxId = InvalidTxId;
                buildInfo.ApplyTxStatus = NKikimrScheme::StatusSuccess;
                buildInfo.ApplyTxDone = false;
                Self->PersistBuildIndexApplyTx(db, buildInfo);
            } else {
                buildInfo.ApplyTxStatus = record.GetStatus();
                Self->PersistBuildIndexApplyTx(db, buildInfo);
                if (buildInfo.IsBuildColumns()) {
                    ifErrorMoveTo(TIndexBuildInfo::EState::Rejection_DroppingColumns);
                    if (buildInfo.IsBuildGeneratedColumn() && buildInfo.InitiateTxDone && rejectedProposal()) {
                        resetApplyTx();
                    }
                } else if (!buildInfo.RebuildIndexName.empty() && record.GetStatus() != NKikimrScheme::StatusAccepted) {
                    buildInfo.ApplyTxId = {};
                    buildInfo.ApplyTxStatus = NKikimrScheme::StatusSuccess;
                    buildInfo.ApplyTxDone = false;
                    Self->PersistBuildIndexApplyTx(db, buildInfo);
                    ifErrorMoveTo(TIndexBuildInfo::EState::Rejection_Applying);
                } else {
                    ifErrorMoveTo(TIndexBuildInfo::EState::Rejection_Unlocking);
                }
            }
            break;
        }
        case TIndexBuildInfo::EState::Rejection_Applying:
        {
            Y_ENSURE(txId == buildInfo.ApplyTxId);

            if (keepGeneratedFinalize()) {
                Progress(BuildId);
                return true;
            }
            if (shouldRetry()) {
                if (buildInfo.IsBuildGeneratedColumn()) {
                    Self->TxIdToIndexBuilds.erase(txId);
                }
                buildInfo.ApplyTxId = InvalidTxId;
                buildInfo.ApplyTxStatus = NKikimrScheme::StatusSuccess;
                buildInfo.ApplyTxDone = false;
                Self->PersistBuildIndexApplyTx(db, buildInfo);
            } else if (buildInfo.IsBuildGeneratedColumn() && buildInfo.InitiateTxDone && rejectedProposal()) {
                resetApplyTx(record.GetStatus());
                if (!IsTransientGeneratedCleanupStatus(record.GetStatus())) {
                    Self->PersistBuildIndexAddIssue(db, buildInfo, TStringBuilder()
                        << "Generated column cancellation blocked: " << NKikimrScheme::EStatus_Name(record.GetStatus())
                        << ": " << record.GetReason() << "; automatic recovery probes retain the table lock");
                }
                Progress(BuildId);
                return true;
            } else {
                buildInfo.ApplyTxStatus = record.GetStatus();
                Self->PersistBuildIndexApplyTx(db, buildInfo);
                ifErrorMoveTo(TIndexBuildInfo::EState::Rejection_Unlocking);
            }
            break;
        }
        case TIndexBuildInfo::EState::Unlocking:
        {
            Y_ENSURE(txId == buildInfo.UnlockTxId);

            if (retryGeneratedUnlock()) {
                return true;
            }

            if (shouldRetry()) {
                buildInfo.UnlockTxId = InvalidTxId;
                buildInfo.UnlockTxStatus = NKikimrScheme::StatusSuccess;
                buildInfo.UnlockTxDone = false;
                Self->PersistBuildIndexUnlockTx(db, buildInfo);
            } else {
                buildInfo.UnlockTxStatus = record.GetStatus();
                Self->PersistBuildIndexUnlockTx(db, buildInfo);
                if (buildInfo.IsBuildColumns()) {
                    ifErrorMoveTo(TIndexBuildInfo::EState::Rejection_DroppingColumns);
                } else {
                    ifErrorMoveTo(TIndexBuildInfo::EState::Rejection_Unlocking);
                }
            }
            break;
        }
        case TIndexBuildInfo::EState::Cancellation_DroppingColumns:
        {
            Y_ENSURE(txId == buildInfo.DropColumnsTxId);

            if (retryGeneratedColumnDrop()) {
                return true;
            }
            if (shouldRetry()) {
                resetDropTx();
            } else {
                buildInfo.DropColumnsTxStatus = record.GetStatus();
                Self->PersistBuildIndexDropColumnsTx(db, buildInfo);
                ifErrorMoveTo(TIndexBuildInfo::EState::Cancellation_Applying);
            }
            break;
        }
        case TIndexBuildInfo::EState::Rejection_DroppingColumns:
        {
            Y_ENSURE(txId == buildInfo.DropColumnsTxId);

            if (retryGeneratedColumnDrop()) {
                return true;
            }
            if (shouldRetry()) {
                resetDropTx();
            } else {
                buildInfo.DropColumnsTxStatus = record.GetStatus();
                Self->PersistBuildIndexDropColumnsTx(db, buildInfo);
                auto notApplied = !buildInfo.ApplyTxDone && buildInfo.ApplyTxStatus == NKikimrScheme::StatusSuccess;
                if (buildInfo.InitiateTxDone && notApplied) {
                    ifErrorMoveTo(TIndexBuildInfo::EState::Rejection_Applying);
                } else {
                    ifErrorMoveTo(TIndexBuildInfo::EState::Rejection_Unlocking);
                }
            }
            break;
        }
        case TIndexBuildInfo::EState::Cancellation_Applying:
        {
            Y_ENSURE(txId == buildInfo.ApplyTxId);

            if (keepGeneratedFinalize()) {
                Progress(BuildId);
                return true;
            }
            if (shouldRetry()) {
                if (buildInfo.IsBuildGeneratedColumn()) {
                    Self->TxIdToIndexBuilds.erase(txId);
                }
                buildInfo.ApplyTxId = InvalidTxId;
                buildInfo.ApplyTxStatus = NKikimrScheme::StatusSuccess;
                buildInfo.ApplyTxDone = false;
                Self->PersistBuildIndexApplyTx(db, buildInfo);
            } else if (buildInfo.IsBuildGeneratedColumn() && buildInfo.InitiateTxDone && rejectedProposal()) {
                resetApplyTx(record.GetStatus());
                if (!IsTransientGeneratedCleanupStatus(record.GetStatus())) {
                    Self->PersistBuildIndexAddIssue(db, buildInfo, TStringBuilder()
                        << "Generated column cancellation blocked: " << NKikimrScheme::EStatus_Name(record.GetStatus())
                        << ": " << record.GetReason() << "; automatic recovery probes retain the table lock");
                }
                Progress(BuildId);
                return true;
            } else {
                buildInfo.ApplyTxStatus = record.GetStatus();
                Self->PersistBuildIndexApplyTx(db, buildInfo);
                ifErrorMoveTo(TIndexBuildInfo::EState::Cancellation_Unlocking);
            }
            break;
        }
        case TIndexBuildInfo::EState::Cancellation_Unlocking:
        {
            Y_ENSURE(txId == buildInfo.UnlockTxId);

            if (retryGeneratedUnlock()) {
                return true;
            }
            if (shouldRetry()) {
                buildInfo.UnlockTxId = InvalidTxId;
                buildInfo.UnlockTxStatus = NKikimrScheme::StatusSuccess;
                buildInfo.UnlockTxDone = false;
                Self->PersistBuildIndexUnlockTx(db, buildInfo);
            } else {
                buildInfo.UnlockTxStatus = record.GetStatus();
                Self->PersistBuildIndexUnlockTx(db, buildInfo);
                ifErrorMoveTo(TIndexBuildInfo::EState::Cancelled);
            }
            break;
        }
        case TIndexBuildInfo::EState::Rejection_Unlocking:
        {
            Y_ENSURE(txId == buildInfo.UnlockTxId);

            if (retryGeneratedUnlock()) {
                return true;
            }
            if (shouldRetry()) {
                buildInfo.UnlockTxId = InvalidTxId;
                buildInfo.UnlockTxStatus = NKikimrScheme::StatusSuccess;
                buildInfo.UnlockTxDone = false;
                Self->PersistBuildIndexUnlockTx(db, buildInfo);
            } else {
                buildInfo.UnlockTxStatus = record.GetStatus();
                Self->PersistBuildIndexUnlockTx(db, buildInfo);
                ifErrorMoveTo(TIndexBuildInfo::EState::Rejected);
            }
            break;
        }
        case TIndexBuildInfo::EState::Invalid:
        // The provisioning prefix issues no scheme tx of its own (it delegates to child builds).
        case TIndexBuildInfo::EState::ProvisioningRowIdColumn:
        case TIndexBuildInfo::EState::ProvisioningRowIdUniqueIndex:
        case TIndexBuildInfo::EState::GatheringStatistics:
        case TIndexBuildInfo::EState::Filling:
        case TIndexBuildInfo::EState::Done:
        case TIndexBuildInfo::EState::Cancelled:
        case TIndexBuildInfo::EState::Rejected:
            Y_ENSURE(false, "Unreachable " << state);
        }

        Progress(BuildId);

        return true;
    }

    void DoComplete(const TActorContext& ctx) override {
        Y_UNUSED(ctx);
    }
};

struct TSchemeShard::TIndexBuilder::TTxReplyAllocate: public TSchemeShard::TIndexBuilder::TTxReply {
private:
    TEvTxAllocatorClient::TEvAllocateResult::TPtr AllocateResult;
public:
    explicit TTxReplyAllocate(TSelf* self, TEvTxAllocatorClient::TEvAllocateResult::TPtr& allocateResult)
        : TTxReply(self, TIndexBuildId(allocateResult->Cookie))
        , AllocateResult(allocateResult)
    {}

    bool DoExecute(TTransactionContext& txc,[[maybe_unused]] const TActorContext& ctx) override {
        const auto txId = TTxId(AllocateResult->Get()->TxIds.front());

        const auto* buildInfoPtr = Self->IndexBuilds.FindPtr(BuildId);
        if (!buildInfoPtr) {
            YDB_LOG_INFO(LogPrefix << "TTxReply : TEvAllocateResult superfluous message",
                {"cookie", AllocateResult->Cookie},
                {"txId", txId},
            );
            return true;
        }

        auto& buildInfo = *buildInfoPtr->get();
        if (buildInfo.IsBuildGeneratedColumn() &&
            (buildInfo.State == TIndexBuildInfo::EState::Done || buildInfo.State == TIndexBuildInfo::EState::Cancelled ||
             buildInfo.State == TIndexBuildInfo::EState::Rejected))
        {
            return true;
        }
        YDB_LOG_INFO(LogPrefix << "TTxReply : TEvAllocateResult",
            {"buildId", BuildId},
            {"txId", txId},
        );
        YDB_LOG_DEBUG(LogPrefix << "TTxReply : TEvAllocateResult",
            {"buildInfo", buildInfo},
            {"txId", txId},
        );

        if (buildInfo.IsBuildGeneratedColumn() &&
            (buildInfo.State == TIndexBuildInfo::EState::Cancellation_DroppingColumns ||
             buildInfo.State == TIndexBuildInfo::EState::Rejection_DroppingColumns ||
             buildInfo.State == TIndexBuildInfo::EState::Cancellation_Applying ||
             buildInfo.State == TIndexBuildInfo::EState::Rejection_Applying ||
             buildInfo.State == TIndexBuildInfo::EState::Unlocking ||
             buildInfo.State == TIndexBuildInfo::EState::Cancellation_Unlocking ||
             buildInfo.State == TIndexBuildInfo::EState::Rejection_Unlocking))
        {
            const bool unlocking = buildInfo.State == TIndexBuildInfo::EState::Unlocking ||
                buildInfo.State == TIndexBuildInfo::EState::Cancellation_Unlocking ||
                buildInfo.State == TIndexBuildInfo::EState::Rejection_Unlocking;
            const bool dropping = buildInfo.State == TIndexBuildInfo::EState::Cancellation_DroppingColumns ||
                buildInfo.State == TIndexBuildInfo::EState::Rejection_DroppingColumns;
            const auto currentId = unlocking ? buildInfo.UnlockTxId : dropping ? buildInfo.DropColumnsTxId : buildInfo.ApplyTxId;
            if (currentId != InvalidTxId) {
                return true;
            }
            if (!buildInfo.CleanupAllocationPending) {
                return true;
            }
            buildInfo.CleanupAllocationPending = false;
        }

        NIceDb::TNiceDb db(txc.DB);
        const auto state = buildInfo.State;

        switch (state) {
        case TIndexBuildInfo::EState::AlterMainTable:
            if (!buildInfo.AlterMainTableTxId) {
                buildInfo.AlterMainTableTxId = txId;
                Self->PersistBuildIndexAlterMainTableTx(db, buildInfo);
            }
            break;
        case TIndexBuildInfo::EState::CreateBuildSequence:
            if (!buildInfo.CreateBuildSequenceTxId) {
                buildInfo.CreateBuildSequenceTxId = txId;
                Self->PersistBuildIndexCreateBuildSequenceTx(db, buildInfo);
            }
            break;
        case TIndexBuildInfo::EState::Locking:
            if (!buildInfo.LockTxId) {
                buildInfo.LockTxId = txId;
                Self->PersistBuildIndexLockTx(db, buildInfo);
            }
            break;
        case TIndexBuildInfo::EState::Initiating:
            if (!buildInfo.InitiateTxId) {
                buildInfo.InitiateTxId = txId;
                Self->PersistBuildIndexInitiateTx(db, buildInfo);
            }
            break;
        case TIndexBuildInfo::EState::ProvisioningRowIdColumn:
            if (!buildInfo.RowIdColumnBuildId) {
                buildInfo.RowIdColumnBuildId = TIndexBuildId(ui64(txId));
                Self->PersistBuildIndexFulltextProvisioning(db, buildInfo);
            }
            break;
        case TIndexBuildInfo::EState::ProvisioningRowIdUniqueIndex:
            if (!buildInfo.RowIdUniqueBuildId) {
                buildInfo.RowIdUniqueBuildId = TIndexBuildId(ui64(txId));
                Self->PersistBuildIndexFulltextProvisioning(db, buildInfo);
            }
            break;
        case TIndexBuildInfo::EState::DropBuild:
        case TIndexBuildInfo::EState::CreateBuild:
        case TIndexBuildInfo::EState::LockBuild:
        case TIndexBuildInfo::EState::AlterSequence:
        case TIndexBuildInfo::EState::AlterIndexTable:
        case TIndexBuildInfo::EState::PrepareValidation:
        case TIndexBuildInfo::EState::PrepareVectorIndex:
        case TIndexBuildInfo::EState::Applying:
        case TIndexBuildInfo::EState::Cancellation_Applying:
        case TIndexBuildInfo::EState::Rejection_Applying:
            if (!buildInfo.ApplyTxId) {
                buildInfo.ApplyTxId = txId;
                Self->PersistBuildIndexApplyTx(db, buildInfo);
            }
            break;
        case TIndexBuildInfo::EState::Cancellation_DroppingColumns:
        case TIndexBuildInfo::EState::Rejection_DroppingColumns:
            if (!buildInfo.DropColumnsTxId) {
                buildInfo.DropColumnsTxId = txId;
                Self->PersistBuildIndexDropColumnsTx(db, buildInfo);
            }
            break;
        case TIndexBuildInfo::EState::Unlocking:
        case TIndexBuildInfo::EState::Cancellation_Unlocking:
        case TIndexBuildInfo::EState::Rejection_Unlocking:
            if (!buildInfo.UnlockTxId) {
                buildInfo.UnlockTxId = txId;
                Self->PersistBuildIndexUnlockTx(db, buildInfo);
            }
            break;
        case TIndexBuildInfo::EState::Invalid:
        case TIndexBuildInfo::EState::GatheringStatistics:
        case TIndexBuildInfo::EState::Filling:
        case TIndexBuildInfo::EState::Done:
        case TIndexBuildInfo::EState::Cancelled:
        case TIndexBuildInfo::EState::Rejected:
            Y_ENSURE(false, "Unreachable " << state);
        }

        Progress(BuildId);

        return true;
    }
};

struct TSchemeShard::TIndexBuilder::TTxReplyStatistics: public TSchemeShard::TIndexBuilder::TTxReply {
private:
    TEvIndexBuilder::TEvGetIndexStatsResponse::TPtr StatsResult;
public:
    explicit TTxReplyStatistics(TSelf* self, TEvIndexBuilder::TEvGetIndexStatsResponse::TPtr& statsResult)
        : TTxReply(self, TIndexBuildId(statsResult->Get()->BuildId))
        , StatsResult(statsResult)
    {}

    bool DoExecute([[maybe_unused]] TTransactionContext& txc, [[maybe_unused]] const TActorContext& ctx) override {
        auto *res = StatsResult->Get();
        const auto* buildInfoPtr = Self->IndexBuilds.FindPtr(BuildId);
        if (!buildInfoPtr) {
            YDB_LOG_INFO(LogPrefix << "TTxReply : TEvGetStatisticsResult superfluous message: build not found",
                {"buildId", BuildId},
            );
            return true;
        }

        // Do not persist statistics in the local schemeshard database
        // (similar to the TUploadSampleK response)

        auto& buildInfo = *buildInfoPtr->get();
        if (buildInfo.TablePathId != res->PathId) {
            YDB_LOG_INFO(LogPrefix << "TTxReply : TEvGetStatisticsResult result for a different table",
                {"pathId", res->PathId},
                {"buildId", BuildId},
            );
            buildInfo.IndexHistogramFields = 0;
            buildInfo.IndexHistogram.reset();
        } else {
            buildInfo.IndexHistogramFields = res->FieldCount;
            buildInfo.IndexHistogram = res->Histogram;
        }
        buildInfo.Sample.State = TIndexBuildInfo::TSample::EState::Done;
        Progress(BuildId);

        return true;
    }
};

ITransaction* TSchemeShard::CreateTxReply(TEvTxAllocatorClient::TEvAllocateResult::TPtr& allocateResult) {
    return new TIndexBuilder::TTxReplyAllocate(this, allocateResult);
}

ITransaction* TSchemeShard::CreateTxReply(TEvSchemeShard::TEvModifySchemeTransactionResult::TPtr& modifyResult) {
    return new TIndexBuilder::TTxReplyModify(this, modifyResult);
}

ITransaction* TSchemeShard::CreateTxReply(TTxId completedTxId) {
    return new TIndexBuilder::TTxReplyCompleted(this, completedTxId);
}

ITransaction* TSchemeShard::CreateTxReply(TEvDataShard::TEvBuildIndexProgressResponse::TPtr& progress) {
    return new TIndexBuilder::TTxReplyProgress(this, progress);
}

ITransaction* TSchemeShard::CreateTxReply(TEvDataShard::TEvSampleKResponse::TPtr& sampleK) {
    return new TIndexBuilder::TTxReplySampleK(this, sampleK);
}

ITransaction* TSchemeShard::CreateTxReply(TEvDataShard::TEvReshuffleKMeansResponse::TPtr& reshuffle) {
    return new TIndexBuilder::TTxReplyReshuffleKMeans(this, reshuffle);
}

ITransaction* TSchemeShard::CreateTxReply(TEvDataShard::TEvRecomputeKMeansResponse::TPtr& recompute) {
    return new TIndexBuilder::TTxReplyRecomputeKMeans(this, recompute);
}

ITransaction* TSchemeShard::CreateTxReply(TEvDataShard::TEvFilterKMeansResponse::TPtr& filter) {
    return new TIndexBuilder::TTxReplyFilterKMeans(this, filter);
}

ITransaction* TSchemeShard::CreateTxReply(TEvDataShard::TEvLocalKMeansResponse::TPtr& local) {
    return new TIndexBuilder::TTxReplyLocalKMeans(this, local);
}

ITransaction* TSchemeShard::CreateTxReply(TEvDataShard::TEvDeltaKMeansResponse::TPtr& delta) {
    return new TIndexBuilder::TTxReplyDeltaKMeans(this, delta);
}

ITransaction* TSchemeShard::CreateTxReply(TEvDataShard::TEvPrefixKMeansResponse::TPtr& prefix) {
    return new TIndexBuilder::TTxReplyPrefixKMeans(this, prefix);
}

ITransaction* TSchemeShard::CreateTxReply(TEvIndexBuilder::TEvUploadSampleKResponse::TPtr& upload) {
    return new TIndexBuilder::TTxReplyUploadSample(this, upload);
}

ITransaction* TSchemeShard::CreateTxReply(TEvDataShard::TEvValidateUniqueIndexResponse::TPtr& response) {
    return new TIndexBuilder::TTxReplyValidateUniqueIndex(this, response);
}

ITransaction* TSchemeShard::CreateTxReply(TEvDataShard::TEvBuildFulltextIndexResponse::TPtr& response) {
    return new TIndexBuilder::TTxReplyFulltextIndex(this, response);
}

ITransaction* TSchemeShard::CreateTxReply(TEvDataShard::TEvBuildFulltextDictResponse::TPtr& response) {
    return new TIndexBuilder::TTxReplyFulltextDict(this, response);
}

ITransaction* TSchemeShard::CreateTxReply(TEvIndexBuilder::TEvGetIndexStatsResponse::TPtr& response) {
    return new TIndexBuilder::TTxReplyStatistics(this, response);
}

ITransaction* TSchemeShard::CreatePipeRetry(TIndexBuildId indexBuildId, TTabletId tabletId) {
    return new TIndexBuilder::TTxReplyRetry(this, indexBuildId, tabletId);
}

ITransaction* TSchemeShard::CreateTxBilling(TEvPrivate::TEvIndexBuildingMakeABill::TPtr& ev) {
    return new TIndexBuilder::TTxBilling(this, ev);
}


} // NSchemeShard
} // NKikimr

#undef YDB_LOG_THIS_FILE_COMPONENT
