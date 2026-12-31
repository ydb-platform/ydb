#include "bootstrap_storage.h"
#include "bootstrapper.h"
#include "logging.h"
#include "private_events.h"
#include "util.h"

#include <ydb/core/base/path.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/public/api/protos/ydb_import.pb.h>
#include <ydb/public/api/protos/ydb_export.pb.h>
#include <ydb/core/tx/replication/ydb_proxy/ydb_proxy.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/schemeshard/schemeshard_import.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/library/operation_id/operation_id.h>
#include <ydb/public/sdk/cpp/src/library/operation_id/protos/operation_id.pb.h>

#include <util/generic/hash_set.h>
#include <util/string/builder.h>
#include <util/string/cast.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

TString BootstrapUid(const TString& bootstrapId, ui32 attempt) {
    return TStringBuilder() << "asyncrepl/" << bootstrapId << "/attempt-" << attempt;
}

namespace {

constexpr ui32 FailReleaseAttempts = 12;

bool IsTransient(const NYdb::TStatus& status) {
    static const TVector<NYdb::EStatus> transient = {
        NYdb::EStatus::UNAVAILABLE,
        NYdb::EStatus::OVERLOADED,
        NYdb::EStatus::TIMEOUT,
        NYdb::EStatus::CLIENT_DISCOVERY_FAILED,
        NYdb::EStatus::CLIENT_LIMITS_REACHED,
    };
    return IsRetryableError(status, transient);
}

bool IsTransient(Ydb::StatusIds::StatusCode status) {
    switch (status) {
    case Ydb::StatusIds::UNAVAILABLE:
    case Ydb::StatusIds::OVERLOADED:
    case Ydb::StatusIds::TIMEOUT:
        return true;
    default:
        return false;
    }
}

NYdb::TOperation::TOperationId MakeExportOperationId(ui64 exportId) {
    Ydb::TOperationId proto;
    proto.SetKind(Ydb::TOperationId::EXPORT);
    NKikimr::NOperationId::AddOptionalValue(proto, "id", ToString(exportId));
    NKikimr::NOperationId::AddOptionalValue(proto, "kind", "s3");
    return NYdb::TOperation::TOperationId(NKikimr::NOperationId::ProtoToString(proto));
}

bool TryParseOperationId(const TString& str, ui64& out) {
    try {
        NKikimr::NOperationId::TOperationId id(str);
        const auto& values = id.GetValue("id");
        if (values.size() != 1) {
            return false;
        }
        return TryFromString(*values[0], out);
    } catch (const std::exception&) {
        return false;
    }
}

// Object prefix of each target in the attempt, mapped to its table on one side.
THashMap<TString, TString> AttemptItems(const TString& prefix, const TVector<std::pair<ui64, TString>>& tables) {
    THashMap<TString, TString> out;
    for (const auto& [id, path] : tables) {
        out.emplace(TStringBuilder() << prefix << '/' << id, path);
    }
    return out;
}

// Any import can carry the uid: the attempt's has its owner, its bucket and exactly its (snapshot, table) pairs.
bool IsAttemptImport(const NKikimrImport::TImport& entry, const TString& owner, const TString& endpoint,
    const TString& bucket, const TString& prefix, const TVector<std::pair<ui64, TString>>& destinations)
{
    const auto& settings = entry.GetImportFromS3Settings();
    if (!entry.HasImportFromS3Settings() || !endpoint || entry.GetUserSID() != owner
        || settings.endpoint() != endpoint || settings.bucket() != bucket || !settings.no_acl())
    {
        return false;
    }
    const auto& items = settings.items();
    const auto expected = AttemptItems(prefix, destinations);
    if (items.empty() || static_cast<size_t>(items.size()) != expected.size()) {
        return false;
    }
    THashSet<TString> seen;
    for (const auto& item : items) {
        const auto* dst = expected.FindPtr(item.source_prefix());
        if (!dst || CanonizePath(*dst) != CanonizePath(item.destination_path()) || !seen.insert(item.source_prefix()).second) {
            return false;
        }
    }
    return true;
}

// Labels are not listed; the attempt's export has its bucket and exactly its (table, object prefix) pairs.
bool IsAttemptExport(const NYdb::NExport::TExportToS3Response& entry, const TString& endpoint, const TString& bucket,
    const TString& prefix, const TVector<std::pair<ui64, TString>>& sources)
{
    const auto& settings = entry.Metadata().Settings;
    if (!endpoint || TString(settings.Endpoint_) != endpoint || TString(settings.Bucket_) != bucket) {
        return false;
    }
    const auto& items = settings.Item_;
    const auto expected = AttemptItems(prefix, sources);
    if (items.empty() || items.size() != expected.size()) {
        return false;
    }
    THashSet<TString> seen;
    for (const auto& item : items) {
        const TString dst(item.Dst);
        const auto* src = expected.FindPtr(dst);
        if (!src || CanonizePath(*src) != CanonizePath(TString(item.Src)) || !seen.insert(dst).second) {
            return false;
        }
    }
    return true;
}

// Cancels (optionally) and forgets the bootstrap's import, then its export; NOT_FOUND counts as released.
class TBootstrapReleaser: public TActorBootstrapped<TBootstrapReleaser> {
    void Step() {
        const bool lookup = (!ImportId && ImportUid && !ImportSearched) || (!ExportId && ExportAttemptPrefix && !ExportSearched);
        if (lookup && !StorageEndpoint && StoragePath && !LocationSearched) {
            return ResolveLocation();
        }
        if (!ImportId && ImportUid && !ImportSearched) {
            return FindImport();
        }
        if (ImportId && !ImportDone) {
            return ImportStep();
        }
        if (!ExportId && ExportAttemptPrefix && !ExportSearched) {
            return ListExports();
        }
        if (ExportId && !ExportDone) {
            return ExportStep();
        }
        Finish();
    }

    void ImportStep() {
        Send(MakeTxProxyID(), new TEvTxUserProxy::TEvAllocateTxId);
    }

    void ResolveLocation() {
        LocationResolver = Register(CreateBootstrapStorageResolver(SelfId(), ReplicationId, StoragePath, Database, StoragePathId));
    }

    void Handle(TEvPrivate::TEvResolveBootstrapStorageResult::TPtr& ev) {
        LocationResolver = {};
        const auto& msg = *ev->Get();
        if (msg.LocationResolved) {
            LocationSearched = true;
            StorageEndpoint = msg.Storage.Endpoint;
            StorageBucket = msg.Storage.Bucket;
            Attempts = 0;
            return Step();
        }
        // Nothing can be adopted without the location: FORCE goes on, otherwise the obligation stays.
        if (Abandon || (MaxAttempts && ++Attempts >= MaxAttempts)) {
            if (!Abandon) {
                Error = TStringBuilder() << "Cannot resolve the storage location: " << msg.Error;
            }
            LocationSearched = true;
            ImportSearched = true;
            ExportSearched = true;
            Attempts = 0;
            return Step();
        }
        YDB_LOG_NOTICE("Cannot resolve the storage location yet",
            {"error", msg.Error},
            {"attempt", Attempts});
        Schedule(WaitInterval, new TEvents::TEvWakeup());
    }

    void FindImport() {
        Finding = true;
        Send(MakeTxProxyID(), new TEvTxUserProxy::TEvAllocateTxId);
    }

    // Only for rows from before the owner was persisted: the owner the create ran as is unknown.
    void DescribeOwner(ui64 txId) {
        FindTxId = txId;
        DescribingOwner = true;
        InFlight = true;
        Send(PipeCache, new TEvPipeCache::TEvForward(
            new NSchemeShard::TEvSchemeShard::TEvDescribeScheme(ReplicationPathId), SchemeShardId, true));
    }

    void HandleOwner(const NKikimrScheme::TEvDescribeSchemeResult& record) {
        DescribingOwner = false;
        if (record.GetStatus() != NKikimrScheme::StatusSuccess) {
            const TString issues = TStringBuilder() << "cannot describe the replication: "
                << NKikimrScheme::EStatus_Name(record.GetStatus()) << ": " << record.GetReason();
            // The import stays unidentified, so even FORCE retries this local lookup.
            if (MaxAttempts && ++Attempts >= MaxAttempts) {
                Error = TStringBuilder() << "Cannot look the import up: " << issues;
                ImportSearched = true;
                return Step();
            }
            YDB_LOG_NOTICE("Cannot look the import up yet",
                {"issues", issues},
                {"attempt", Attempts});
            return (void)Schedule(WaitInterval, new TEvents::TEvWakeup());
        }
        Attempts = 0;
        Owner = record.GetPathDescription().GetSelf().GetOwner();
        SendFindImport(FindTxId);
    }

    // SchemeShard answers a known uid with its import before validating; this request never passes validation.
    void SendFindImport(ui64 txId) {
        NKikimrImport::TCreateImportRequest request;
        (*request.MutableOperationParams()->mutable_labels())["uid"] = ImportUid;
        request.MutableImportFromS3Settings()->add_items(); // no destination and no common source prefix
        InFlight = true;
        Send(PipeCache, new TEvPipeCache::TEvForward(
            new NSchemeShard::TEvImport::TEvCreateImportRequest(txId, Database, request), SchemeShardId, true));
    }

    void Handle(NSchemeShard::TEvImport::TEvCreateImportResponse::TPtr& ev) {
        InFlight = false;
        const auto& entry = ev->Get()->Record.GetResponse().GetEntry();
        if (IsTransient(entry.GetStatus())) {
            if (MaxAttempts && ++Attempts >= MaxAttempts) {
                Error = TStringBuilder() << "Cannot look the import up: " << NYql::IssuesFromMessageAsString(entry.GetIssues());
                ImportSearched = true;
                return Step();
            }
            return (void)Schedule(WaitInterval, new TEvents::TEvWakeup());
        }
        ImportSearched = true;
        Attempts = 0;
        if (entry.GetStatus() != Ydb::StatusIds::SUCCESS) {
            YDB_LOG_INFO("No import carries the attempt's uid",
                {"uid", ImportUid},
                {"status", static_cast<ui32>(entry.GetStatus())});
        } else if (!IsAttemptImport(entry, *Owner, StorageEndpoint, StorageBucket, AttemptPrefix, Destinations)) {
            YDB_LOG_WARN("The import with the attempt's uid is not this replication's",
                {"uid", ImportUid},
                {"importId", entry.GetId()});
        } else {
            YDB_LOG_NOTICE("Adopting the import a lost create left",
                {"importId", entry.GetId()});
            ImportId = entry.GetId();
        }
        Step();
    }

    // Absence needs a pass the list did not change under; a busy source may never give one.
    ui32 ScanLimit() const {
        return MaxAttempts ? MaxAttempts : (Abandon ? FailReleaseAttempts : 0);
    }

    void ListExports() {
        if (!YdbProxy) {
            Y_ABORT_UNLESS(Abandon);
            ExportSearched = true; // FORCE with no source connection left
            return Step();
        }
        Send(YdbProxy, new TEvYdbProxy::TEvListExportToS3OperationsRequest(ListPageSize, ExportListPageToken));
    }

    void Handle(TEvYdbProxy::TEvListExportToS3OperationsResponse::TPtr& ev) {
        const auto& result = ev->Get()->Result;
        if (!result.IsSuccess()) {
            if (MaxAttempts && ++Attempts >= MaxAttempts) {
                Error = TStringBuilder() << "Cannot list exports: " << result.GetIssues().ToOneLineString();
            }
            if (Abandon || Error) {
                ExportSearched = true;
                return Step();
            }
            YDB_LOG_NOTICE("Cannot list exports yet",
                {"status", static_cast<ui32>(result.GetStatus())},
                {"issues", result.GetIssues().ToOneLineString()});
            return (void)Schedule(WaitInterval, new TEvents::TEvWakeup());
        }
        for (const auto& entry : result.GetList()) {
            ui64 id = 0;
            if (!TryParseOperationId(TString(entry.Id().ToString()), id)) {
                continue;
            }
            ListedExports.insert(id);
            if (IsAttemptExport(entry, StorageEndpoint, StorageBucket, ExportAttemptPrefix, Sources)) {
                YDB_LOG_NOTICE("Adopting the export a lost create left",
                    {"exportId", id});
                ExportId = id;
                break;
            }
        }
        Attempts = 0;
        const auto& next = result.NextPageToken();
        if (ExportId) {
            ExportSearched = true;
        } else if (!next.empty() && next != "0") {
            ExportListPageToken = next;
        } else if (PreviousPass && *PreviousPass == ListedExports) {
            ExportSearched = true;
        } else if (PreviousPass && ScanLimit() && ++InconclusiveScans >= ScanLimit()) {
            // The obligation stays: a failure is reported not released, and FORCE does not wait.
            if (!Abandon) {
                Error = "Cannot rule the export out: the source's exports kept changing between scans";
            }
            ExportSearched = true;
        } else {
            // Pages are offsets into a list that can change; only two equal passes prove none was skipped.
            PreviousPass = std::move(ListedExports);
            ListedExports.clear();
            ExportListPageToken.clear();
        }
        Step();
    }

    void Handle(TEvTxUserProxy::TEvAllocateTxIdResult::TPtr& ev) {
        const auto txId = ev->Get()->TxId;
        PipeCache = ev->Get()->Services.LeaderPipeCache;
        if (Finding && !ImportSearched) {
            if (!Owner) {
                return DescribeOwner(txId);
            }
            return SendFindImport(txId);
        }
        if (Describing) {
            return DescribeDestination();
        }

        THolder<IEventBase> request;
        if (Cancel && !ImportCancelled) {
            request.Reset(new NSchemeShard::TEvImport::TEvCancelImportRequest(txId, Database, ImportId));
        } else {
            request.Reset(new NSchemeShard::TEvImport::TEvForgetImportRequest(txId, Database, ImportId));
        }
        InFlight = true;
        Send(PipeCache, new TEvPipeCache::TEvForward(request.Release(), SchemeShardId, true));
    }

    void Handle(NSchemeShard::TEvImport::TEvCancelImportResponse::TPtr& ev) {
        InFlight = false;
        const auto& response = ev->Get()->Record.GetResponse();
        switch (response.GetStatus()) {
        case Ydb::StatusIds::NOT_FOUND:
            ImportDone = true;
            return Step();
        case Ydb::StatusIds::UNAVAILABLE:
        case Ydb::StatusIds::OVERLOADED:
        case Ydb::StatusIds::TIMEOUT:
            return Wait("cancel import", NYql::IssuesFromMessageAsString(response.GetIssues()));
        default:
            ImportCancelled = true;
            return Step();
        }
    }

    void Handle(NSchemeShard::TEvImport::TEvForgetImportResponse::TPtr& ev) {
        InFlight = false;
        const auto& response = ev->Get()->Record.GetResponse();
        switch (response.GetStatus()) {
        case Ydb::StatusIds::SUCCESS:
        case Ydb::StatusIds::NOT_FOUND:
            return OnReleased(ImportDone);
        default:
            // The import is local and races target removal, so FORCE does not abandon it.
            return Wait("forget import", NYql::IssuesFromMessageAsString(response.GetIssues()));
        }
    }

    void Handle(TEvPipeCache::TEvDeliveryProblem::TPtr& ev) {
        if (ev->Get()->TabletId != SchemeShardId || !InFlight) {
            return;
        }
        InFlight = false;
        Schedule(WaitInterval, new TEvents::TEvWakeup());
    }

    void ExportStep() {
        if (!YdbProxy) {
            Y_ABORT_UNLESS(Abandon);
            return OnReleased(ExportDone); // FORCE with no source connection left
        }
        const auto id = MakeExportOperationId(ExportId);
        if (Cancel && !ExportCancelled) {
            Send(YdbProxy, new TEvYdbProxy::TEvCancelOperationRequest(id));
        } else {
            Send(YdbProxy, new TEvYdbProxy::TEvForgetOperationRequest(id));
        }
    }

    void Handle(TEvYdbProxy::TEvCancelOperationResponse::TPtr& ev) {
        const auto& status = ev->Get()->Result;
        if (status.GetStatus() == NYdb::EStatus::NOT_FOUND) {
            return OnReleased(ExportDone);
        }
        if (IsTransient(status) && !Abandon) {
            return Wait("cancel export", status.GetIssues().ToOneLineString());
        }
        ExportCancelled = true;
        Step();
    }

    void Handle(TEvYdbProxy::TEvForgetOperationResponse::TPtr& ev) {
        const auto& status = ev->Get()->Result;
        if (status.IsSuccess() || status.GetStatus() == NYdb::EStatus::NOT_FOUND || Abandon) {
            return OnReleased(ExportDone);
        }
        Wait("forget export", status.GetIssues().ToOneLineString());
    }

    void OnReleased(bool& done) {
        done = true;
        Attempts = 0;
        Step();
    }

    void Wait(TStringBuf what, const TString& issues) {
        YDB_LOG_NOTICE("Cannot release yet",
            {"what", what},
            {"issues", issues},
            {"attempt", Attempts});
        if (MaxAttempts && ++Attempts >= MaxAttempts) {
            Error = TStringBuilder() << "Cannot " << what << ": " << issues;
            return OnReleased(ImportId && !ImportDone ? ImportDone : ExportDone);
        }
        Schedule(WaitInterval, new TEvents::TEvWakeup());
    }

    void Finish() {
        if (ImportId && DestinationIdx < Destinations.size()) {
            return DescribeDestination();
        }
        Send(Parent, new TEvPrivate::TEvBootstrapReleased(ReplicationId, PersistedExportId, PersistedImportId, Error,
            std::move(ResolvedDestinations)));
        PassAway();
    }

    void DescribeDestination() {
        Describing = true;
        if (!PipeCache) {
            Send(MakeTxProxyID(), new TEvTxUserProxy::TEvAllocateTxId);
            return;
        }
        InFlight = true;
        Send(PipeCache, new TEvPipeCache::TEvForward(
            new NSchemeShard::TEvSchemeShard::TEvDescribeScheme(Destinations[DestinationIdx].second), SchemeShardId, true));
    }

    void Handle(NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult::TPtr& ev) {
        InFlight = false;
        const auto& record = ev->Get()->GetRecord();
        if (DescribingOwner) {
            return HandleOwner(record);
        }
        const auto& self = record.GetPathDescription().GetSelf();
        YDB_LOG_DEBUG("Destination after the release",
            {"path", Destinations[DestinationIdx].second},
            {"status", NKikimrScheme::EStatus_Name(record.GetStatus())},
            {"type", NKikimrSchemeOp::EPathType_Name(self.GetPathType())},
            {"localId", self.GetPathId()});
        if (record.GetStatus() == NKikimrScheme::StatusSuccess
            && self.GetPathState() != NKikimrSchemeOp::EPathStateNoChanges)
        {
            // A cancelled import can still have its drop or create of this path in flight.
            Schedule(TDuration::Seconds(1), new TEvents::TEvWakeup());
            return;
        }
        const auto& config = record.GetPathDescription().GetTable().GetReplicationConfig();
        if (record.GetStatus() == NKikimrScheme::StatusSuccess
            && self.GetPathType() == NKikimrSchemeOp::EPathTypeTable
            && record.GetPathDescription().GetTable().HasReplicationConfig()
            && (!config.HasOwnerPathId() || TPathId::FromProto(config.GetOwnerPathId()) == ReplicationPathId))
        {
            ResolvedDestinations.emplace_back(Destinations[DestinationIdx].first,
                TPathId(self.GetSchemeshardId(), self.GetPathId()));
        }
        ++DestinationIdx;
        Finish();
    }

    void PassAway() override {
        if (LocationResolver) {
            Send(LocationResolver, new TEvents::TEvPoison());
        }
        if (PipeCache) {
            Send(PipeCache, new TEvPipeCache::TEvUnlink(0));
        }
        TActorBootstrapped::PassAway();
    }

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::REPLICATION_CONTROLLER_DST_REMOVER;
    }

    explicit TBootstrapReleaser(const TActorId& parent, const TActorId& ydbProxy, ui64 rid,
            ui64 schemeShardId, const TString& database, ui64 exportId, ui64 importId,
            const TBootstrapReleaseSettings& settings)
        : Parent(parent)
        , YdbProxy(ydbProxy)
        , ReplicationId(rid)
        , SchemeShardId(schemeShardId)
        , Database(database)
        , PersistedExportId(exportId)
        , PersistedImportId(importId)
        , Cancel(settings.Cancel)
        , Abandon(settings.Abandon)
        , MaxAttempts(settings.MaxAttempts)
        , Destinations(settings.Destinations)
        , ReplicationPathId(settings.ReplicationPathId)
        , ImportUid(settings.ImportUid)
        , AttemptPrefix(settings.AttemptPrefix)
        , ExportAttemptPrefix(settings.ExportAttemptPrefix)
        , Sources(settings.Sources)
        , StoragePath(settings.StoragePath)
        , StoragePathId(settings.StoragePathId)
        , LogPrefix(CreateActorLogPrefix("BootstrapReleaser", ReplicationId))
        , ExportId(exportId)
        , ImportId(importId)
    {
        Owner = settings.ImportOwner;
        StorageEndpoint = settings.StorageEndpoint;
        StorageBucket = settings.StorageBucket;
    }

    void Bootstrap() {
        YDB_LOG_CREATE_CONTEXT(LogPrefix);
        Become(&TThis::StateWork);
        Step();
    }

    STATEFN(StateWork) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateWork"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTxUserProxy::TEvAllocateTxIdResult, Handle);
            hFunc(NSchemeShard::TEvImport::TEvCancelImportResponse, Handle);
            hFunc(NSchemeShard::TEvImport::TEvForgetImportResponse, Handle);
            hFunc(NSchemeShard::TEvImport::TEvCreateImportResponse, Handle);
            hFunc(TEvPipeCache::TEvDeliveryProblem, Handle);
            hFunc(TEvYdbProxy::TEvCancelOperationResponse, Handle);
            hFunc(TEvYdbProxy::TEvForgetOperationResponse, Handle);
            hFunc(TEvYdbProxy::TEvListExportToS3OperationsResponse, Handle);
            hFunc(NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult, Handle);
            hFunc(TEvPrivate::TEvResolveBootstrapStorageResult, Handle);
            sFunc(TEvents::TEvWakeup, Step);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

private:
    static constexpr auto WaitInterval = TDuration::Seconds(5);

    const TActorId Parent;
    const TActorId YdbProxy;
    const ui64 ReplicationId;
    const ui64 SchemeShardId;
    const TString Database;
    const ui64 PersistedExportId;
    const ui64 PersistedImportId;
    const bool Cancel;
    const bool Abandon;
    const ui32 MaxAttempts;
    const TVector<std::pair<ui64, TString>> Destinations;
    const TPathId ReplicationPathId;
    const TString ImportUid;
    const TString AttemptPrefix;
    const TString ExportAttemptPrefix;
    const TVector<std::pair<ui64, TString>> Sources;
    const TString StoragePath;
    const TPathId StoragePathId;
    const NActors::NStructuredLog::TStructuredMessage LogPrefix;
    static constexpr ui64 ListPageSize = 100;

    TString StorageEndpoint;
    TString StorageBucket;
    bool LocationSearched = false;
    TActorId LocationResolver;

    ui64 ExportId;
    ui64 ImportId;
    bool ExportSearched = false;
    TString ExportListPageToken;
    THashSet<ui64> ListedExports;
    std::optional<THashSet<ui64>> PreviousPass;
    bool Finding = false;
    bool ImportSearched = false;
    bool DescribingOwner = false;
    ui64 FindTxId = 0;
    std::optional<TString> Owner;
    ui32 InconclusiveScans = 0;

    TActorId PipeCache;
    size_t DestinationIdx = 0;
    bool Describing = false;
    TVector<std::pair<ui64, TPathId>> ResolvedDestinations;
    bool InFlight = false;
    bool ImportCancelled = false;
    bool ExportCancelled = false;
    bool ImportDone = false;
    bool ExportDone = false;
    ui32 Attempts = 0;
    TString Error;

}; // TBootstrapReleaser

} // anonymous namespace

IActor* CreateBootstrapReleaser(const TActorId& parent, const TActorId& ydbProxy, ui64 rid,
        ui64 schemeShardId, const TString& database, ui64 exportId, ui64 importId,
        const TBootstrapReleaseSettings& settings)
{
    return new TBootstrapReleaser(parent, ydbProxy, rid, schemeShardId, database, exportId,
        importId, settings);
}

}
