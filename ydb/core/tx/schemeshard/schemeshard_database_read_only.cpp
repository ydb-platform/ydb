#include "schemeshard_impl.h"
#include "index/index_build_info.h"

#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/base/auth.h>
#include <ydb/core/base/read_only_service_tables.h>
#include <ydb/core/base/metadata.h>
#include <ydb/core/persqueue/events/global.h>
#include <limits>
#include <ydb/core/protos/schemeshard/operations.pb.h>

#include <util/charset/utf8.h>
#include <util/generic/algorithm.h>
#include <util/generic/array_ref.h>
#include <util/string/builder.h>

namespace NKikimr::NSchemeShard {

namespace {

using TStage = NKikimrTxDataShard::TDatabaseReadOnlyState;

constexpr size_t MaxProgressIssueBytes = 4096;
constexpr size_t MaxParticipantIssueBytes = 256;
constexpr size_t MaxProgressParticipants = 8;

TVector<TString> ReadOnlyMetadataRoots(const TString& database) {
    TVector<TString> roots{CanonizePath(TStringBuilder()
        << database << '/' << NMetadata::NProvider::TServiceOperator::GetPath())};
    // Per-database Kafka metadata uses this fixed root independently of the
    // MetadataProvider service configuration.
    const auto kafkaRoot = CanonizePath(TStringBuilder() << database << "/.metadata");
    if (roots.front() != kafkaRoot) {
        roots.push_back(kafkaRoot);
    }
    return roots;
}


// The persistent fence and participant set live in SchemeShard. The worker is
// disposable: after a reboot a retry starts it at FENCE_WRITES and DataShards
// acknowledge stages already completed without moving backwards.
class TDatabaseReadOnlyWorker : public TActorBootstrapped<TDatabaseReadOnlyWorker> {
    const TActorId Owner;
    const ui64 SchemeShardId;
    const TPathId PathId;
    const ui64 Version;
    const TVector<ui64> Shards;
    const THashSet<ui64> PqShards;
    const TString DatabasePath;
    TStage::EStage Stage;
    THashSet<ui64> Pending;
    THashMap<ui64, TActorId> Pipes;
    THashMap<ui64, TString> PendingIssues;
    TDeque<ui64> PollQueue;
    THashSet<ui64> RequestsInFlight;
    THashMap<ui64, TInstant> RetryAfter;

    void ReportProgress() {
        const char* stageName = "UNKNOWN";
        switch (Stage) {
        case TStage::OPEN:
            stageName = "OPEN";
            break;
        case TStage::FENCE_WRITES:
            stageName = "FENCE_WRITES";
            break;

        case TStage::DRAIN_CDC:
            stageName = "DRAIN_CDC";
            break;
        default:
            break;
        }
        TStringBuilder issue;
        const auto count = Shards.size()
            + ((Stage == TStage::OPEN || Stage == TStage::FENCE_WRITES) ? PqShards.size() : 0);
        issue << stageName << ": acknowledged " << count - Pending.size()
            << " of " << count << " tablets (DataShard/PQ); pending " << Pending.size();
        size_t shown = 0;
        // Show participants with diagnostics first, within the same size limit.
        for (const auto& [shard, reason] : PendingIssues) {
            if (shown == MaxProgressParticipants) {
                break;
            }
            issue << "; DataShard " << shard << ": " << reason;
            ++shown;
        }
        for (const auto shard : Pending) {
            if (shown == MaxProgressParticipants) {
                break;
            }
            if (!PendingIssues.contains(shard)) {
                issue << "; DataShard " << shard << ": awaiting acknowledgement";
                ++shown;
            }
        }
        if (shown < Pending.size()) {
            issue << "; " << Pending.size() - shown << " more participants";
        }
        auto result = MakeHolder<TEvSchemeShard::TEvDatabaseReadOnlyResult>();
        result->Record.SetPathId(PathId.LocalPathId);
        result->Record.SetVersion(Version);
        result->Record.SetReady(false);
        result->Record.SetStatus(Ydb::StatusIds::SUCCESS);
        result->Record.SetIssue(TString(Utf8TruncateRobust(issue, MaxProgressIssueBytes)));
        Send(Owner, result.Release());
    }

    void SendPending() {
        size_t examined = 0;
        const auto now = TActivationContext::Now();
        while (!PollQueue.empty() && RequestsInFlight.size() < 32 && examined++ < 64) {
            const auto shard = PollQueue.front();
            PollQueue.pop_front();
            if (!Pending.contains(shard)) {
                continue;
            }
            PollQueue.push_back(shard);
            if (RequestsInFlight.contains(shard) || RetryAfter[shard] > now) {
                continue;
            }
            RequestsInFlight.insert(shard);
            auto& pipe = Pipes[shard];
            if (!pipe) {
                NTabletPipe::TClientConfig config;
                config.RetryPolicy = {.RetryLimitCount = 3};
                pipe = Register(NTabletPipe::CreateClient(SelfId(), shard, config));
            }
            if (PqShards.contains(shard)) {
                auto request = MakeHolder<TEvPersQueue::TEvDatabaseReadOnly>();
                request->Record.SetVersion(Version);
                request->Record.SetReadOnly(Stage != TStage::OPEN);
                request->Record.SetSchemeShardId(SchemeShardId);
                request->Record.SetDomainPathId(PathId.LocalPathId);
                request->Record.SetDatabasePath(DatabasePath);
                NTabletPipe::SendData(SelfId(), pipe, request.Release());
                continue;
            }
            auto request = MakeHolder<TEvDataShard::TEvDatabaseReadOnly>();
            request->Record.SetVersion(Version);
            request->Record.SetSchemeShardId(SchemeShardId);
            request->Record.SetDomainOwnerId(PathId.OwnerId);
            request->Record.SetDomainLocalPathId(PathId.LocalPathId);
            request->Record.SetStage(Stage);
            NTabletPipe::SendData(SelfId(), pipe, request.Release());
        }
    }

    void Finish(ui32 status, const TString& issue = {}) {
        auto result = MakeHolder<TEvSchemeShard::TEvDatabaseReadOnlyResult>();
        result->Record.SetPathId(PathId.LocalPathId);
        result->Record.SetVersion(Version);
        result->Record.SetReady(true);
        result->Record.SetStatus(status);
        result->Record.SetIssue(issue);
        Send(Owner, result.Release());
        PassAway();
    }

    void StartStage() {
        Pending.clear();
        PendingIssues.clear();
        Pending.insert(Shards.begin(), Shards.end());
        if (Stage == TStage::OPEN || Stage == TStage::FENCE_WRITES) {
            Pending.insert(PqShards.begin(), PqShards.end());
        }
        if (Pending.empty()) {
            return Finish(Ydb::StatusIds::SUCCESS);
        }
        PollQueue.clear();
        RequestsInFlight.clear();
        RetryAfter.clear();
        PollQueue.insert(PollQueue.end(), Pending.begin(), Pending.end());
        SendPending();
        ReportProgress();
    }

    void Handle(TEvPersQueue::TEvDatabaseReadOnlyResult::TPtr& ev) {
        const auto& result = ev->Get()->Record;
        if ((Stage != TStage::OPEN && Stage != TStage::FENCE_WRITES)
            || result.GetReadOnly() != (Stage != TStage::OPEN)
            || !PqShards.contains(result.GetTabletId()))
        {
            return;
        }
        HandleResult(result.GetTabletId(), result.GetVersion(), Stage,
            result.GetReady(), result.GetStatus(), result.GetIssue());
    }

    void Handle(TEvDataShard::TEvDatabaseReadOnlyResult::TPtr& ev) {
        const auto& result = ev->Get()->Record;
        if (PqShards.contains(result.GetTabletId())) {
            return;
        }
        HandleResult(result.GetTabletId(), result.GetVersion(), result.GetStage(),
            result.GetReady(), result.GetStatus(), result.GetIssue());
    }

    void HandleResult(ui64 tabletId, ui64 version, TStage::EStage stage,
        bool ready, ui32 status, const TString& issue)
    {
        if (version != Version || stage != Stage || !Pending.contains(tabletId))
        {
            return;
        }
        RequestsInFlight.erase(tabletId);
        RetryAfter[tabletId] = TActivationContext::Now() + TDuration::Seconds(1);
        if (status != Ydb::StatusIds::SUCCESS) {
            return Finish(status, issue);
        }
        if (!ready) {
            if (issue.empty()) {
                PendingIssues.erase(tabletId);
            } else {
                PendingIssues[tabletId] = TString(Utf8TruncateRobust(issue, MaxParticipantIssueBytes));
            }
            SendPending();
            return;
        }
        PendingIssues.erase(tabletId);
        Pending.erase(tabletId);
        RequestsInFlight.erase(tabletId);
        if (Pending.empty()) {
            if (Stage == TStage::OPEN || Stage == TStage::DRAIN_CDC) {
                return Finish(Ydb::StatusIds::SUCCESS);
            }
            Stage = TStage::DRAIN_CDC;
            StartStage();
        } else {
            SendPending();
        }
    }

    void Reconnect(ui64 tabletId) {
        auto it = Pipes.find(tabletId);
        if (it != Pipes.end()) {
            NTabletPipe::CloseClient(SelfId(), it->second);
            Pipes.erase(it);
        }
    }

    void Handle(TEvTabletPipe::TEvClientConnected::TPtr& ev) {
        auto it = Pipes.find(ev->Get()->TabletId);
        if (ev->Get()->Status != NKikimrProto::OK && it != Pipes.end() && it->second == ev->Get()->ClientId) {
            if (Pending.contains(ev->Get()->TabletId)) {
                PendingIssues[ev->Get()->TabletId] = TStringBuilder()
                    << "tablet pipe connection failed, status " << ui32(ev->Get()->Status);
            }
            Reconnect(ev->Get()->TabletId);
        }
    }

    void Handle(TEvTabletPipe::TEvClientDestroyed::TPtr& ev) {
        auto it = Pipes.find(ev->Get()->TabletId);
        if (it != Pipes.end() && it->second == ev->Get()->ClientId) {
            if (Pending.contains(ev->Get()->TabletId)) {
                PendingIssues[ev->Get()->TabletId] = "tablet pipe disconnected";
            }
            Reconnect(ev->Get()->TabletId);
        }
    }

    void Wakeup() {
        RequestsInFlight.clear();
        SendPending();
        ReportProgress();
        Schedule(TDuration::Seconds(1), new TEvents::TEvWakeup);
    }

    void PassAway() override {
        for (const auto& [_, pipe] : Pipes) {
            NTabletPipe::CloseClient(SelfId(), pipe);
        }
        TActorBootstrapped::PassAway();
    }

public:
    TDatabaseReadOnlyWorker(TActorId owner, ui64 schemeShardId, TPathId pathId,
            ui64 version, bool readOnly, TVector<ui64> shards, THashSet<ui64> pqShards,
            TString databasePath)
        : Owner(owner)
        , SchemeShardId(schemeShardId)
        , PathId(pathId)
        , Version(version)
        , Shards(std::move(shards))
        , PqShards(std::move(pqShards))
        , DatabasePath(std::move(databasePath))
        , Stage(readOnly ? TStage::FENCE_WRITES : TStage::OPEN)
    {}

    void Bootstrap() {
        Become(&TThis::StateWork);
        if (Shards.empty() && PqShards.empty()) {
            return Finish(Ydb::StatusIds::SUCCESS);
        }
        StartStage();
        Schedule(TDuration::Seconds(1), new TEvents::TEvWakeup);
    }

    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvDataShard::TEvDatabaseReadOnlyResult, Handle);
            hFunc(TEvPersQueue::TEvDatabaseReadOnlyResult, Handle);
            hFunc(TEvTabletPipe::TEvClientConnected, Handle);
            hFunc(TEvTabletPipe::TEvClientDestroyed, Handle);
            cFunc(TEvents::TEvWakeup::EventType, Wakeup);
            cFunc(TEvents::TEvPoisonPill::EventType, PassAway);
        }
    }
};

bool HasWorkloadManagerTableSchema(TStringBuf name, const TTableInfo& table) {
    struct TColumn {
        TStringBuf Name;
        NScheme::TTypeId Type;
        ui32 KeyOrder = Max<ui32>();
    };
    // Keep in sync with TTablesCreator in services/workload_manager/tables/table_queries.cpp.
    static constexpr TColumn delayedColumns[] = {
        {"database", NScheme::NTypeIds::Text, 0},
        {"pool_id", NScheme::NTypeIds::Text, 1},
        {"start_time", NScheme::NTypeIds::Timestamp, 3},
        {"session_id", NScheme::NTypeIds::Text, 4},
        {"node_id", NScheme::NTypeIds::Uint32, 2},
        {"wait_deadline", NScheme::NTypeIds::Timestamp},
        {"lease_deadline", NScheme::NTypeIds::Timestamp},
    };
    static constexpr TColumn runningColumns[] = {
        {"database", NScheme::NTypeIds::Text, 0},
        {"pool_id", NScheme::NTypeIds::Text, 1},
        {"session_id", NScheme::NTypeIds::Text, 3},
        {"node_id", NScheme::NTypeIds::Uint32, 2},
        {"lease_deadline", NScheme::NTypeIds::Timestamp},
    };
    TConstArrayRef<TColumn> columns;
    size_t keyColumns;
    if (name == "delayed_requests") {
        columns = delayedColumns;
        keyColumns = 5;
    } else if (name == "running_requests") {
        columns = runningColumns;
        keyColumns = 4;
    } else {
        return false;
    }
    if (table.KeyColumnIds.size() != keyColumns) {
        return false;
    }
    size_t activeColumns = 0;
    for (const auto& [id, column] : table.Columns) {
        if (column.IsDropped()) {
            continue;
        }
        const auto expected = FindIf(columns, [&](const auto& item) { return item.Name == column.Name; });
        if (expected == columns.end() || column.PType.GetTypeId() != expected->Type || column.NotNull
            || column.KeyOrder != expected->KeyOrder
            || (expected->KeyOrder != Max<ui32>() && table.KeyColumnIds[expected->KeyOrder] != id))
        {
            return false;
        }
        ++activeColumns;
    }
    return activeColumns == columns.size();
}
} // anonymous namespace

bool TSchemeShard::FillDatabaseReadOnlyResult(ui64 txId, NKikimrScheme::TEvNotifyTxCompletionResult& result) const {
    const auto saved = DatabaseReadOnlyResults.find(txId);
    if (saved == DatabaseReadOnlyResults.end()) {
        return false;
    }
    result.SetStatus(saved->second.GetStatus());
    result.SetIssue(saved->second.GetIssue());
    return true;
}

bool TSchemeShard::IsDatabaseReadOnlyServiceTable(const TPathId& pathId) const {
    // Include synchronous index implementation tables belonging to a registered
    // service table, but never trust a directory prefix or an administrator SID.
    auto path = TPath::Init(pathId, const_cast<TSchemeShard*>(this));
    while (path.IsResolved() && !path.IsDomain()) {
        if (path.Base()->IsTable()) {
            const auto domain = ResolvePathIdForDomain(path.Base()->PathId);
            const auto database = TPath::Init(domain, const_cast<TSchemeShard*>(this)).PathString();
            const auto fullPath = path.PathString();
            const auto workloadManagerPrefix = database + "/.metadata/workload_manager/";
            const auto table = Tables.find(path.Base()->PathId);
            // These two exact names are reserved for WM, independently of the
            // owner: existing WM tables were created without the Metadata SID.
            // Path and schema are a reservation contract, not proof of origin.
            if (path.Base()->PathId == pathId && table != Tables.end()
                && fullPath.StartsWith(workloadManagerPrefix)
                && HasWorkloadManagerTableSchema(TStringBuf(fullPath).SubStr(workloadManagerPrefix.size()), *table->second))
            {
                return true;
            }
            if (path.Base()->Owner == NACLib::TSystemUsers::Metadata().GetUserSID()) {
                for (const auto& root : ReadOnlyMetadataRoots(database)) {
                    const auto prefix = root + '/';
                    if (fullPath.StartsWith(prefix) && IsReadOnlyServiceTablePath(TStringBuf(fullPath).SubStr(prefix.size()))) {
                        return true;
                    }
                }
            }
        }
        path = path.Parent();
    }
    return false;
}

bool TSchemeShard::IsDatabaseReadOnlyBlocking(const NKikimrSchemeOp::TModifyScheme& transaction,
        const TMaybe<NACLib::TUserToken>& userToken) {
    // Lazy initialization needed by Kafka reads is limited to the exact
    // registered service tables and the Metadata principal. These tables do
    // not store user payload and are excluded from the participant snapshot.
    // An arbitrary .metadata table, a copy of user data, or DDL by an admin
    // receives no exemption.
    if (userToken && userToken->GetUserSID() == NACLib::TSystemUsers::Metadata().GetUserSID()) {
        auto workingDir = TPath::Resolve(transaction.GetWorkingDir(), this);
        auto resolvedParent = workingDir.FirstResoledParent();
        if (resolvedParent.IsResolved()) {
            const auto domain = ResolvePathIdForDomain(resolvedParent.Base()->PathId);
            for (const auto& metadataDir : ReadOnlyMetadataRoots(TPath::Init(domain, this).PathString())) {
                TString name;
                bool initialization = false;
                switch (transaction.GetOperationType()) {
                case NKikimrSchemeOp::ESchemeOpCreateTable:
                    name = transaction.GetCreateTable().GetName();
                    initialization = !transaction.GetCreateTable().HasCopyFromTable();
                    break;
                case NKikimrSchemeOp::ESchemeOpCreateIndexedTable:
                    name = transaction.GetCreateIndexedTable().GetTableDescription().GetName();
                    initialization = !transaction.GetCreateIndexedTable().GetTableDescription().HasCopyFromTable()
                        && !transaction.GetCreateIndexedTable().SequenceDescriptionSize()
                        && AllOf(transaction.GetCreateIndexedTable().GetIndexDescription(), [](const auto& index) {
                            return index.GetType() == NKikimrSchemeOp::EIndexTypeGlobal;
                        });
                    break;
                case NKikimrSchemeOp::ESchemeOpAlterTable:
                    name = transaction.GetAlterTable().GetName();
                    initialization = true;
                    break;
                case NKikimrSchemeOp::ESchemeOpModifyACL:
                    name = transaction.GetModifyACL().GetName();
                    initialization = true;
                    break;
                case NKikimrSchemeOp::ESchemeOpMkDir: {
                    const auto target = CanonizePath(TStringBuilder() << transaction.GetWorkingDir() << '/'
                        << transaction.GetMkDir().GetName());
                    if (target == metadataDir || (target.StartsWith(metadataDir + '/')
                        && IsReadOnlyServiceDirectory(TStringBuf(target).SubStr(metadataDir.size() + 1))))
                    {
                        return false;
                    }
                    break;
                }
                case NKikimrSchemeOp::ESchemeOpCreateResourcePool:
                    // Default-pool initialization has no user-data participants.
                    if (transaction.GetInternal() && transaction.GetCreateResourcePool().GetName() == "default"
                        && CanonizePath(transaction.GetWorkingDir()) == metadataDir + "/workload_manager/pools") {
                        return false;
                    }
                    break;
                default:
                    break;
                }
                const auto target = CanonizePath(TStringBuilder() << transaction.GetWorkingDir() << '/' << name);
                if (initialization && target.StartsWith(metadataDir + '/')
                    && IsReadOnlyServiceTablePath(TStringBuf(target).SubStr(metadataDir.size() + 1))) {
                    auto path = TPath::Resolve(target, this);
                    if (!path.IsResolved() || IsDatabaseReadOnlyServiceTable(path.Base()->PathId)) {
                        return false;
                    }
                }
            }
        }
    }

    if (transaction.GetOperationType() == NKikimrSchemeOp::ESchemeOpSetDatabaseReadOnly) {
        return false; // The operation performs its own pending-transition checks.
    }
    if (DatabaseReadOnlyStates.empty()) {
        return false;
    }
    TVector<TPath> mutationPaths{TPath::Resolve(transaction.GetWorkingDir(), this)};
    auto addPath = [&](const TString& path) {
        mutationPaths.push_back(TPath::Resolve(path, this));
    };
    auto addNamedPath = [&](const TString& name) {
        // Resolve the whole name: operations may be rewritten later to
        // create intermediate directories from a multi-component name.
        addPath(TStringBuilder() << transaction.GetWorkingDir() << '/' << name);
    };
    auto addPathId = [&](const auto& pathId) {
        if constexpr (requires { pathId.GetOwnerId(); }) {
            mutationPaths.push_back(TPath::Init(TPathId::FromProto(pathId), this));
        } else {
            mutationPaths.push_back(TPath::Init(MakeLocalId(pathId), this));
        }
    };
    auto addTarget = [&](const auto& description) {
        if constexpr (requires { description.HasName(); }) {
            if (description.HasName()) {
                addNamedPath(description.GetName());
            }
        }
        if constexpr (requires { description.HasPathName(); }) {
            if (description.HasPathName()) {
                addNamedPath(description.GetPathName());
            }
        }
        if constexpr (requires { description.HasTableName(); }) {
            if (description.HasTableName()) {
                addNamedPath(description.GetTableName());
            }
        }
        if constexpr (requires { description.HasTablePath(); }) {
            if (description.HasTablePath()) {
                addPath(description.GetTablePath());
            }
        }
        if constexpr (requires { description.HasPathId(); }) {
            if (description.HasPathId()) {
                addPathId(description.GetPathId());
            }
        }
    };
    // Check payload targets as well as WorkingDir. In particular, a
    // shared SchemeShard can receive a request addressed by path ID or
    // through the parent of an independently frozen domain.
    [&](const auto&... descriptions) {
        (addTarget(descriptions), ...);
    }(
        transaction.GetMkDir(), transaction.GetCreateTable(),
        transaction.GetCreatePersQueueGroup(), transaction.GetAlterPersQueueGroup(),
        transaction.GetDrop(), transaction.GetModifyACL(),
        transaction.GetAlterTable(), transaction.GetSubDomain(),
        transaction.GetCreateRtmrVolume(), transaction.GetCreateBlockStoreVolume(),
        transaction.GetAlterBlockStoreVolume(), transaction.GetAssignBlockStoreVolume(),
        transaction.GetKesus(), transaction.GetCreateSolomonVolume(),
        transaction.GetAlterUserAttributes(), transaction.GetUpgradeSubDomain(),
        transaction.GetInitiateBuildIndexMainTable(), transaction.GetLockConfig(),
        transaction.GetAlterTableIndex(), transaction.GetFinalizeBuildIndexMainTable(),
        transaction.GetApplyIndexBuild(), transaction.GetAlterSolomonVolume(),
        transaction.GetDropIndex(), transaction.GetCancelIndexBuild(),
        transaction.GetCreateFileStore(), transaction.GetAlterFileStore(),
        transaction.GetBackup(), transaction.GetRestore(),
        transaction.GetCreateColumnStore(), transaction.GetCreateColumnTable(),
        transaction.GetAlterColumnStore(), transaction.GetAlterColumnTable(),
        transaction.GetCreateCdcStream(), transaction.GetAlterCdcStream(),
        transaction.GetDropCdcStream(), transaction.GetRotateCdcStream(),
        transaction.GetSequence(), transaction.GetReplication(),
        transaction.GetBlobDepot(), transaction.GetMoveIndex(),
        transaction.GetAllocatePersQueueGroup(), transaction.GetDeallocatePersQueueGroup(),
        transaction.GetCreateExternalTable(), transaction.GetCreateExternalDataSource(),
        transaction.GetDropColumnBuild(), transaction.GetCreateView(),
        transaction.GetAlterReplication(), transaction.GetCreateContinuousBackup(),
        transaction.GetAlterContinuousBackup(), transaction.GetDropContinuousBackup(),
        transaction.GetCreateResourcePool(), transaction.GetCreateBackupCollection(),
        transaction.GetAlterBackupCollection(), transaction.GetDropBackupCollection(),
        transaction.GetBackupBackupCollection(), transaction.GetBackupIncrementalBackupCollection(),
        transaction.GetRestoreBackupCollection(), transaction.GetCreateSysView(),
        transaction.GetCreateSecret(), transaction.GetAlterSecret(),
        transaction.GetCreateStreamingQuery(), transaction.GetTruncateTable(),
        transaction.GetPrepareIndexValidation(), transaction.GetCreateTestShardSet(),
        transaction.GetCreateIndexedTable().GetTableDescription());
    if (transaction.GetAlterTable().HasId_Deprecated()) {
        addPathId(transaction.GetAlterTable().GetId_Deprecated());
    }
    if (transaction.GetDrop().HasId()) {
        addPathId(transaction.GetDrop().GetId());
    }
    if (transaction.GetBackup().HasTableId()) {
        addPathId(transaction.GetBackup().GetTableId());
    }
    if (transaction.GetRestore().HasTableId()) {
        addPathId(transaction.GetRestore().GetTableId());
    }
    if (transaction.HasInitiateIndexBuild()) {
        addPath(transaction.GetInitiateIndexBuild().GetTable());
    }
    if (transaction.HasSplitMergeTablePartitions()) {
        const auto& split = transaction.GetSplitMergeTablePartitions();
        if (split.HasTablePath()) {
            addPath(split.GetTablePath());
        }
        if (split.HasTableLocalId()) {
            mutationPaths.push_back(TPath::Init(TPathId(
                split.HasTableOwnerId() ? split.GetTableOwnerId() : TabletID(),
                split.GetTableLocalId()), this));
        }
    }
    for (const auto* move : {&transaction.GetMoveTable(), &transaction.GetMoveTableIndex(),
        &transaction.GetMoveSequence()})
    {
        if (move->HasSrcPath()) {
            addPath(move->GetSrcPath());
        }
        if (move->HasDstPath()) {
            addPath(move->GetDstPath());
        }
    }
    if (transaction.HasCreateConsistentCopyTables()) {
        for (const auto& copy : transaction.GetCreateConsistentCopyTables().GetCopyTableDescriptions()) {
            addPath(copy.GetDstPath());
            if (copy.HasCreateSrcCdcStream() || copy.HasDropSrcCdcStream()) {
                addPath(copy.GetSrcPath());
            }
        }
    }
    if (transaction.HasChangePathState()) {
        addNamedPath(transaction.GetChangePathState().GetPath());
    }
    if (transaction.HasRestoreMultipleIncrementalBackups()) {
        const auto& restore = transaction.GetRestoreMultipleIncrementalBackups();
        if (restore.HasDstTablePath()) {
            addPath(restore.GetDstTablePath());
        }
        if (restore.HasDstPathId()) {
            addPathId(restore.GetDstPathId());
        }
    }
    if (transaction.HasIncrementalRestoreLockTargets()) {
        for (const auto& path : transaction.GetIncrementalRestoreLockTargets().GetDstPaths()) {
            addPath(path);
        }
        for (const auto& path : transaction.GetIncrementalRestoreLockTargets().GetSrcPaths()) {
            addPath(path);
        }
    }
    if (transaction.HasIncrementalRestoreFinalize()) {
        const auto& restore = transaction.GetIncrementalRestoreFinalize();
        if (restore.HasBackupCollectionPathId()) {
            addPathId(restore.GetBackupCollectionPathId());
        }
        for (const auto& path : restore.GetTargetTablePaths()) {
            addPath(path);
        }
        for (const auto& path : restore.GetBackupTablePaths()) {
            addPath(path);
        }
    }
    if (transaction.HasCreateLongIncrementalBackupOp()) {
        for (const auto& stream : transaction.GetCreateLongIncrementalBackupOp().GetStreamPathIds()) {
            addPathId(stream);
        }
    }
    for (auto& path : mutationPaths) {
        path.RiseUntilExisted();
        if (path.IsResolved() && IsDatabaseReadOnlyBlocking(path.Base()->PathId)) {
            const auto domainId = path.GetPathIdForDomain();
            const auto freeze = DatabaseReadOnlyStates.find(domainId);
            // Let operations accepted before the fence finish their internal
            // stages. CDC initial scan finalization also needs a scheme tx.
            const bool continuation = transaction.GetInternal() && freeze != DatabaseReadOnlyStates.end()
                && !freeze->second.GetParticipantsFixed();
            const bool finishCdcScan =
                transaction.GetOperationType() == NKikimrSchemeOp::EOperationType::ESchemeOpAlterCdcStream
                && transaction.HasAlterCdcStream()
                && transaction.GetAlterCdcStream().HasGetReady();
            if (!continuation && !finishCdcScan) {
                return true;
            }
        }
    }
    return false;
}

bool TSchemeShard::IsDatabaseReadOnlyBlocking(const TPathId& pathId) const {
    if (!PathsById.contains(pathId)) {
        return false;
    }
    const auto domainId = ResolvePathIdForDomain(pathId);
    auto it = DatabaseReadOnlyStates.find(domainId);
    if (it == DatabaseReadOnlyStates.end()) {
        it = DatabaseReadOnlyStates.find(pathId);
    }
    return it != DatabaseReadOnlyStates.end() && (it->second.GetReadOnly() || !it->second.GetReady()
        || it->second.GetStatus() != Ydb::StatusIds::SUCCESS);
}

bool TSchemeShard::HasDatabaseReadOnlySchemaWork(const TPathId& domainId) const {
    for (const auto& [_, tx] : TxInFlight) {
        if (tx.TxType == TTxState::TxSetDatabaseReadOnly) {
            continue;
        }
        if ((PathsById.contains(tx.TargetPathId) && ResolvePathIdForDomain(tx.TargetPathId) == domainId)
            || (PathsById.contains(tx.SourcePathId) && ResolvePathIdForDomain(tx.SourcePathId) == domainId))
        {
            return true;
        }
    }
    for (const auto& [_, build] : IndexBuilds) {
        if (build->DomainPathId == domainId && !build->IsFinished()) {
            return true;
        }
    }
    for (const auto& [_, import] : Imports) {
        if (import->DomainPathId == domainId && !import->IsFinished()) {
            return true;
        }
    }
    for (const auto& [_, exportInfo] : Exports) {
        if (exportInfo->DomainPathId == domainId && exportInfo->IsInProgress()) {
            return true;
        }
    }
    for (const auto& [_, operation] : SetColumnConstraintOperations) {
        if (operation->DomainPathId == domainId && !operation->IsFinished()) {
            return true;
        }
    }
    for (const auto& [_, operation] : IncrementalBackups) {
        if (operation->DomainPathId == domainId && !operation->IsFinished()) {
            return true;
        }
    }
    for (const auto& [_, operation] : FullBackups) {
        if (operation->DomainPathId == domainId && !operation->IsFinished()) {
            return true;
        }
    }
    for (const auto& [_, operation] : IncrementalRestoreStates) {
        if (operation.State != TIncrementalRestoreState::EState::Completed
            && operation.State != TIncrementalRestoreState::EState::Failed
            && PathsById.contains(operation.BackupCollectionPathId)
            && ResolvePathIdForDomain(operation.BackupCollectionPathId) == domainId)
        {
            return true;
        }
    }
    return false;
}

struct TSchemeShard::TTxDatabaseReadOnly : public TSchemeShard::TRwTxBase {
    TEvSchemeShard::TEvDatabaseReadOnly::TPtr Request;
    THolder<TEvSchemeShard::TEvDatabaseReadOnlyResult> Response;
    TPathId PathId;
    bool StartWorker = false;

    TTxDatabaseReadOnly(TSelf* self, TEvSchemeShard::TEvDatabaseReadOnly::TPtr ev)
        : TRwTxBase(self), Request(std::move(ev))
    {}

    TTxType GetTxType() const override { return TXTYPE_DATABASE_READ_ONLY; }

    void DoExecute(TTransactionContext&, const TActorContext&) override {
        const auto& request = Request->Get()->Record;
        PathId = TPathId(Self->TabletID(), request.GetPathId());
        Response = MakeHolder<TEvSchemeShard::TEvDatabaseReadOnlyResult>();
        auto& response = Response->Record;
        response.SetPathId(request.GetPathId());
        response.SetVersion(request.GetVersion());
        response.SetReadOnly(request.GetReadOnly());
        response.SetStatus(Ydb::StatusIds::SUCCESS);
        if (!Self->SubDomains.contains(PathId) || !Self->PathsById.contains(PathId)
            || Self->PathsById.at(PathId)->Dropped())
        {
            response.SetReady(true);
            response.SetStatus(Ydb::StatusIds::NOT_FOUND);
            response.SetIssue("Database is absent at this SchemeShard");
            return;
        }
        const auto current = Self->DatabaseReadOnlyStates.find(PathId);
        if (current == Self->DatabaseReadOnlyStates.end() || current->second.GetVersion() != request.GetVersion())
        {
            response.SetReady(true);
            response.SetStatus(Ydb::StatusIds::ABORTED);
            response.SetIssue("Drain must refer to the current planned READ_ONLY transition");
            return;
        }
        const auto& mode = current->second;
        if (mode.GetReady()) {
            const auto saved = Self->DatabaseReadOnlyResults.find(mode.GetOperationTxId());
            if (saved != Self->DatabaseReadOnlyResults.end() && saved->second.GetReadOnly() == request.GetReadOnly()) {
                response.CopyFrom(saved->second);
                return;
            }
        }
        if (mode.GetReadOnly() != request.GetReadOnly()) {
            response.SetReady(true);
            response.SetStatus(Ydb::StatusIds::ABORTED);
            response.SetIssue("Drain target does not match the current planned transition");
            return;
        }
        const auto* tx = Self->FindTx(TOperationId(TTxId(mode.GetOperationTxId()), 0));
        response.SetReady(mode.GetReady() && (!tx || tx->State == TTxState::Done));
        response.SetStatus(mode.GetReady() ? mode.GetStatus() : ui32(Ydb::StatusIds::SUCCESS));
        const auto progress = Self->DatabaseReadOnlyProgress.find(PathId);
        response.SetIssue(progress == Self->DatabaseReadOnlyProgress.end() ? mode.GetIssue() : progress->second);
        StartWorker = tx && tx->State == TTxState::WaitReadOnlyDrain
            && mode.GetParticipantsFixed() && !mode.GetReady() && mode.GetReadOnly();
    }

    void DoComplete(const TActorContext& ctx) override {
        // Another request may execute before this transaction's Complete.
        // Never start a superseding version using this request's participant
        // readiness, or replace a worker already started by a duplicate poll.
        const auto state = Self->DatabaseReadOnlyStates.find(PathId);
        if (state != Self->DatabaseReadOnlyStates.end()
            && state->second.GetVersion() == Request->Get()->Record.GetVersion())
        {
            if (StartWorker && state->second.GetParticipantsFixed() && !state->second.GetReady()
                && !Self->DatabaseReadOnlyWorkers.contains(PathId))
            {
                // DataShard stores the domain path in its owning SchemeShard,
                // including a tenant SchemeShard's local root path.
                TVector<ui64> shards(state->second.GetShards().begin(), state->second.GetShards().end());
                Self->DatabaseReadOnlyWorkers[PathId] = ctx.RegisterWithSameMailbox(new TDatabaseReadOnlyWorker(
                    Self->SelfId(), Self->TabletID(), PathId, state->second.GetVersion(),
                    state->second.GetReadOnly(), std::move(shards),
                    THashSet<ui64>(state->second.GetPqShards().begin(), state->second.GetPqShards().end()),
                    Self->PathToString(Self->PathsById.at(PathId))));
            }
        }
        ctx.Send(Request->Sender, Response.Release(), 0, Request->Cookie);
    }
};

struct TSchemeShard::TTxDatabaseReadOnlyDone : public TSchemeShard::TRwTxBase {
    TEvSchemeShard::TEvDatabaseReadOnlyResult::TPtr Event;
    TPathId PathId;
    NKikimrScheme::TDatabaseReadOnlyState Completed;

    TTxDatabaseReadOnlyDone(TSelf* self, TEvSchemeShard::TEvDatabaseReadOnlyResult::TPtr ev)
        : TRwTxBase(self), Event(std::move(ev))
    {}

    TTxType GetTxType() const override { return TXTYPE_DATABASE_READ_ONLY; }

    void DoExecute(TTransactionContext& txc, const TActorContext&) override {
        const auto& result = Event->Get()->Record;
        PathId = TPathId(Self->TabletID(), result.GetPathId());
        auto it = Self->DatabaseReadOnlyStates.find(PathId);
        auto worker = Self->DatabaseReadOnlyWorkers.find(PathId);
        if (it == Self->DatabaseReadOnlyStates.end() || worker == Self->DatabaseReadOnlyWorkers.end()
            || worker->second != Event->Sender || it->second.GetVersion() != result.GetVersion())
        {
            PathId = InvalidPathId;
            return;
        }
        Completed.CopyFrom(it->second);
        Completed.SetReady(true);
        Completed.SetStatus(result.GetStatus());
        Completed.SetIssue(result.GetIssue());
        Event->Get()->Record.SetReadOnly(Completed.GetReadOnly());
        NIceDb::TNiceDb db(txc.DB);
        // Keep admission and joining requests consistent even when another
        // transaction executes before this transaction's Complete callback.
        db.Table<Schema::DatabaseReadOnlyStates>().Key(PathId.LocalPathId)
            .Update<Schema::DatabaseReadOnlyStates::State>(Completed.SerializeAsString());
    }

    void DoComplete(const TActorContext& ctx) override {
        const auto state = Self->DatabaseReadOnlyStates.find(PathId);
        if (state != Self->DatabaseReadOnlyStates.end() && state->second.GetVersion() == Completed.GetVersion()) {
            state->second.CopyFrom(Completed);
            Self->DatabaseReadOnlyProgress.erase(PathId);
            Self->DatabaseReadOnlyWorkers.erase(PathId);
            if (Self->PathsById.contains(PathId)) {
                Self->ClearDescribePathCaches(Self->PathsById.at(PathId), true);
            }
            if (!Completed.GetReadOnly() && Completed.GetStatus() == Ydb::StatusIds::SUCCESS) {
                Self->ScheduleSplitMergeRevisit(ctx);
            }
        }
    }
};

void TSchemeShard::Handle(TEvSchemeShard::TEvDatabaseReadOnly::TPtr& ev, const TActorContext& ctx) {
    Execute(new TTxDatabaseReadOnly(this, ev), ctx);
}

void TSchemeShard::Handle(TEvSchemeShard::TEvDatabaseReadOnlyResult::TPtr& ev, const TActorContext& ctx) {
    if (!ev->Get()->Record.GetReady()) {
        const auto& result = ev->Get()->Record;
        const TPathId pathId(TabletID(), result.GetPathId());
        const auto state = DatabaseReadOnlyStates.find(pathId);
        const auto worker = DatabaseReadOnlyWorkers.find(pathId);
        if (state != DatabaseReadOnlyStates.end() && worker != DatabaseReadOnlyWorkers.end()
            && worker->second == ev->Sender && state->second.GetVersion() == result.GetVersion()
            && !state->second.GetReady() && result.GetStatus() == Ydb::StatusIds::SUCCESS)
        {
            DatabaseReadOnlyProgress[pathId] = TString(Utf8TruncateRobust(result.GetIssue(), MaxProgressIssueBytes));
        }
        return;
    }
    Execute(new TTxDatabaseReadOnlyDone(this, ev), ctx);
}

} // namespace NKikimr::NSchemeShard
