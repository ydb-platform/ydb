#include "bootstrap_marker.h"
#include "bootstrap_storage.h"
#include "bootstrapper.h"
#include "logging.h"
#include "private_events.h"
#include "replication.h"
#include "secret_resolver.h"
#include "util.h"

#include <ydb/core/backup/common/metadata.h>
#include <ydb/core/base/appdata.h>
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

using EPhase = TReplication::EBootstrapPhase;

constexpr auto PollInterval = TDuration::Seconds(5);
constexpr auto RetryInterval = TDuration::Seconds(10);
constexpr auto MaxQuotaRetryInterval = TDuration::Minutes(2);
constexpr ui32 FailReleaseAttempts = 12;
constexpr ui32 HandOverReleaseAttempts = 60;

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

// SchemeShard tells a full quota from its other preconditions only by this text (TPath::TChecker::ExportsLimit/ImportsLimit).
bool IsQuotaExceeded(TStringBuf issues, TStringBuf operations) {
    return issues.Contains(TStringBuilder() << operations << " count limit exceeded");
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

class TBootstrapper: public TActorBootstrapped<TBootstrapper> {
    using TItem = TBootstrapItem;

    void Report(IEventBase* ev) {
        Send(Parent, ev);
        PassAway();
    }

    void Advance(EPhase phase, const TString& prefix = {}, ui64 exportId = 0, ui64 importId = 0,
        const std::optional<TString>& importOwner = std::nullopt)
    {
        Report(new TEvPrivate::TEvBootstrapProgress(ReplicationId, phase, prefix, exportId, importId, Released, importOwner));
    }

    void Stopped() {
        Advance(Phase, Prefix, ExportId, ImportId);
    }

    void Fail(const TString& error) {
        YDB_LOG_ERROR("Bootstrap failed",
            {"error", error});
        // A create of this phase may have been accepted, by this or an earlier bootstrapper, without its id.
        const bool lostExport = Phase == EPhase::Exporting && !ExportId;
        const bool lostImport = Phase == EPhase::Importing && !ImportId;
        const bool nothing = !ExportId && !ImportId && !lostExport && !lostImport;
        if (Stopping || nothing) {
            return Report(TEvPrivate::TEvBootstrapProgress::Failure(ReplicationId, error, Released || nothing));
        }
        // A failed attempt leaves nothing holding the bucket keys, so a retry starts clean.
        FailError = error;
        TVector<std::pair<ui64, TString>> destinations;
        TVector<std::pair<ui64, TString>> sources;
        for (const auto& item : Items) {
            destinations.emplace_back(item.TargetId, item.DstPath); // the import may have replaced them
            sources.emplace_back(item.TargetId, item.SrcPath);
        }
        const auto prefix = Prefix ? Prefix : AttemptPrefix();
        // Without a resolved location the releaser resolves it itself.
        const auto& endpoint = LocationResolved ? Storage.Endpoint : TString();
        const auto& bucket = LocationResolved ? Storage.Bucket : TString();
        Releaser = Register(CreateBootstrapReleaser(SelfId(), YdbProxy, ReplicationId, SchemeShardId,
            Database, ExportId, ImportId, {.Cancel = true, .MaxAttempts = FailReleaseAttempts,
                .Destinations = std::move(destinations), .ReplicationPathId = PathId,
                .ImportUid = lostImport ? Uid() : TString(),
                .AttemptPrefix = lostImport ? prefix : TString(),
                .ImportOwner = lostImport ? Owner : std::nullopt,
                .ExportAttemptPrefix = lostExport ? prefix : TString(),
                .Sources = std::move(sources), .StorageEndpoint = endpoint, .StorageBucket = bucket,
                .StoragePath = StoragePath, .StoragePathId = StoragePathId}));
        Become(&TThis::StateFail);
    }

    void HandleFailReleased(TEvPrivate::TEvBootstrapReleased::TPtr& ev) {
        Releaser = {};
        auto error = FailError;
        if (ev->Get()->Error) {
            error += TStringBuilder() << "; " << ev->Get()->Error;
        }
        // Not released: the retry releases these ids before it starts a new attempt.
        Report(TEvPrivate::TEvBootstrapProgress::Failure(ReplicationId, error, !ev->Get()->Error,
            TVector<std::pair<ui64, TPathId>>(ev->Get()->Destinations)));
    }

    void Retry() {
        Schedule(RetryInterval, new TEvents::TEvWakeup());
    }

    // Waits as long as the other operations hold the slots; only the step is bounded.
    void RetryQuota(TStringBuf operation, const TString& issues) {
        const auto delay = Min(RetryInterval * (ui64(1) << Min<ui32>(QuotaRetries, 4)), MaxQuotaRetryInterval);
        ++QuotaRetries;
        YDB_LOG_NOTICE("No free slot for the operation, retrying",
            {"operation", operation},
            {"retries", QuotaRetries},
            {"delay", delay},
            {"issues", issues});
        Schedule(delay, new TEvents::TEvWakeup());
    }

    void Handle(TEvPrivate::TEvStopBootstrap::TPtr&) {
        Stopping = true;
        if (!CreateInFlight) {
            Stopped();
        }
    }

    void Handle(TEvPipeCache::TEvDeliveryProblem::TPtr& ev) {
        if (ev->Get()->TabletId != SchemeShardId || !SchemeShardInFlight) {
            return;
        }
        YDB_LOG_NOTICE("SchemeShard request not delivered, retrying");
        SchemeShardInFlight = false;
        // A create may have reached SchemeShard; resending it with the same uid learns its id.
        if (Stopping && !CreateInFlight) {
            return Stopped();
        }
        if (NotifyPending) {
            return SendNotify();
        }
        Retry();
    }

    void SendToSchemeShard(IEventBase* ev) {
        SchemeShardInFlight = true;
        Send(PipeCache, new TEvPipeCache::TEvForward(ev, SchemeShardId, true));
    }

    void Prepare() {
        if (Items.empty() && Phase < EPhase::HandingOver) {
            return Advance(EPhase::HandingOver); // only topics: nothing to snapshot
        }
        if (Phase >= EPhase::HandingOver) {
            return RunPhase(); // the storage is no longer needed
        }
        if (IncludeIndexData && !AppData()->FeatureFlags.GetEnableIndexMaterialization()) {
            return Fail("Vector, fulltext and json indexes are restored with their data, which needs"
                " EnableIndexMaterialization on the destination");
        }
        if (!StorageResolved) {
            StorageResolver = Register(CreateBootstrapStorageResolver(
                SelfId(), ReplicationId, StoragePath, Database, StoragePathId));
            return;
        }
        if (!SecretsResolved) {
            return ResolveSecrets();
        }
        RunPhase();
    }

    void ResolveSecrets() {
        SecretsResolver = Register(CreateSecretsResolver(SelfId(), ReplicationId, PathId,
            {AccessKeyIdSecretName, SecretAccessKeySecretName}, 0, Database, false));
    }

    void Handle(TEvPrivate::TEvResolveBootstrapStorageResult::TPtr& ev) {
        StorageResolver = {};
        const auto& msg = *ev->Get();
        if (msg.LocationResolved) {
            Storage = msg.Storage;
            LocationResolved = true;
        }
        if (!msg.IsSuccess()) {
            return Fail(msg.Error);
        }

        AccessKeyIdSecretName = msg.AccessKeyIdSecretName;
        SecretAccessKeySecretName = msg.SecretAccessKeySecretName;
        StorageResolved = true;
        ResolveSecrets();
    }

    void Handle(TEvPrivate::TEvResolveSecretsResult::TPtr& ev) {
        SecretsResolver = {};
        const auto& msg = *ev->Get();
        if (!msg.IsSuccess()) {
            return Fail(TStringBuilder() << "Cannot read the storage credentials: " << msg.Error);
        }
        Y_ABORT_UNLESS(msg.Values.size() == 2);
        Storage.AccessKeyId = msg.Values[0];
        Storage.SecretAccessKey = msg.Values[1];
        SecretsResolved = true;
        RunPhase();
    }

    void RunPhase() {
        if (Stopping && !CreateInFlight) {
            return Stopped();
        }
        switch (Phase) {
        case EPhase::Preparing:
            // No import of this attempt exists yet, so restoring placeholders cannot race one.
            if (Attempt > 1 && !PlaceholdersChecked) {
                return ResetPlaceholders();
            }
            // Persisted before the create is sent, so a restart knows an export of this attempt may exist.
            return Advance(EPhase::Exporting, AttemptPrefix());
        case EPhase::Exporting:
            return ExportId ? PollExport() : StartExport();
        case EPhase::Verifying:
            return VerifyMarker();
        case EPhase::Importing:
            return ImportId ? PollImport() : StartImport();
        case EPhase::HandingOver:
            return HandOver();
        case EPhase::None:
        case EPhase::Completed:
            return Stopped();
        }
    }

    TString AttemptPrefix() const {
        return TBootstrapStorage::AttemptPrefix(ConfiguredPrefix, BootstrapId, Attempt);
    }

    // Deterministic per attempt, so a re-issued create is deduplicated by the server.
    TString Uid() const {
        return BootstrapUid(BootstrapId, Attempt);
    }

    void StartExport() {
        const auto prefix = AttemptPrefix();

        NYdb::NExport::TExportToS3Settings settings;
        settings.Endpoint(Storage.Endpoint)
            .Bucket(Storage.Bucket)
            .AccessKey(Storage.AccessKeyId)
            .SecretKey(Storage.SecretAccessKey)
            .Scheme(Storage.UseHttps ? NYdb::ES3Scheme::HTTPS : NYdb::ES3Scheme::HTTP)
            .UseVirtualAddressing(Storage.UseVirtualAddressing)
            .IncludeIndexData(IncludeIndexData)
            .AddLabel("uid", Uid());
        if (Storage.Region) {
            settings.Region(Storage.Region);
        }
        // Leaf tables, never a directory: the source could expand it to a different set.
        for (const auto& item : Items) {
            settings.AppendItem({
                .Src = item.SrcPath,
                .Dst = TStringBuilder() << prefix << '/' << item.TargetId,
            });
        }

        YDB_LOG_INFO("Starting export",
            {"prefix", prefix},
            {"items", Items.size()});
        CreateInFlight = true;
        Send(YdbProxy, new TEvYdbProxy::TEvExportToS3Request(std::move(settings)));
        Become(&TThis::StateWork);
    }

    void Handle(TEvYdbProxy::TEvExportToS3Response::TPtr& ev) {
        CreateInFlight = false;
        const auto& result = ev->Get()->Result;
        if (!result.Status().IsSuccess()) {
            if (IsTransient(result.Status())) {
                // The export may exist anyway; outstanding until a re-issue with the same uid learns its id.
                CreateInFlight = true;
                return Retry();
            }
            // The uid lookup precedes the limit check, so no export of this attempt existed.
            const TString issues(result.Status().GetIssues().ToOneLineString());
            if (result.Status().GetStatus() == NYdb::EStatus::PRECONDITION_FAILED && IsQuotaExceeded(issues, "exports")) {
                return RetryQuota("export", issues);
            }
            return Fail(TStringBuilder() << "Cannot export the source: "
                << result.Status().GetStatus() << ": " << result.Status().GetIssues().ToOneLineString()
                << (IncludeIndexData ? "; exporting index data needs EnableIndexMaterialization on the source" : ""));
        }

        ui64 exportId = 0;
        if (!TryParseOperationId(result.Id().ToString(), exportId)) {
            return Fail(TStringBuilder() << "Cannot read the export operation id from '"
                << result.Id().ToString() << "'");
        }
        // A known uid returns the existing export whatever it holds; recording a foreign one would let cleanup cancel it.
        if (!IsAttemptExport(result, Storage.Endpoint, Storage.Bucket, AttemptPrefix(), ItemSources())) {
            YDB_LOG_WARN("The export with the attempt's uid is not this replication's",
                {"uid", Uid()},
                {"exportId", exportId});
            return Fail(TStringBuilder() << "The export labeled '" << Uid()
                << "' was not created by this replication: its items or storage differ");
        }

        Advance(EPhase::Exporting, AttemptPrefix(), exportId);
    }

    void PollExport() {
        Send(YdbProxy, new TEvYdbProxy::TEvGetExportToS3OperationRequest(MakeExportOperationId(ExportId)));
        Become(&TThis::StateWork);
    }

    void Handle(TEvYdbProxy::TEvGetExportToS3OperationResponse::TPtr& ev) {
        const auto& result = ev->Get()->Result;
        const auto& status = result.Status();
        if (!status.IsSuccess()) {
            // An export reports only SUCCESS, CANCELLED or UNDETERMINED itself; the rest is the call.
            if (IsTransient(status)) {
                return Retry();
            }
            return Fail(TStringBuilder() << "The export did not complete: "
                << status.GetStatus() << ": " << status.GetIssues().ToOneLineString());
        }

        if (!result.Ready() || result.Metadata().Progress != NYdb::NExport::EExportProgress::Done) {
            return Schedule(PollInterval, new TEvents::TEvWakeup());
        }

        Advance(EPhase::Verifying, Prefix, ExportId);
    }

    void VerifyMarker() {
        Ydb::Export::ExportToS3Settings settings;
        for (const auto& item : Items) {
            settings.add_items()->set_destination_prefix(TStringBuilder() << Prefix << '/' << item.TargetId);
        }
        TVector<TString> objects;
        for (const auto& item : settings.items()) {
            objects.push_back(item.destination_prefix());
        }
        MarkerVerifier = Register(CreateBootstrapMarkerVerifier(SelfId(), ReplicationId,
            Storage, NBackup::GetExportCompletionPrefix(settings), ExportId, std::move(objects)));
        Become(&TThis::StateWork);
    }

    void Handle(TEvPrivate::TEvBootstrapMarkerVerified::TPtr& ev) {
        MarkerVerifier = {};
        const auto& msg = *ev->Get();
        if (!msg.IsSuccess()) {
            return Fail(msg.Error);
        }
        // The marker proves provenance; the metadata checks prove nothing was removed from under it.
        PersistOwner();
    }

    // Allocating a tx id is how this actor learns the pipe cache; it is done once.
    void SendViaPipeCache() {
        if (PipeCache) {
            return SendToSchemeShard(PendingSchemeShardRequest.Release());
        }
        Send(MakeTxProxyID(), new TEvTxUserProxy::TEvAllocateTxId);
        Become(&TThis::StateWork);
    }

    // A failed import leaves tables IMPORTING or IMPORTED; marked placeholders again, a retry imports over them.
    void ResetPlaceholders() {
        PlaceholderIdx = 0;
        DescribePlaceholder();
    }

    void DescribePlaceholder() {
        if (PlaceholderIdx >= Items.size()) {
            PlaceholdersChecked = true;
            return RunPhase();
        }
        PendingSchemeShardRequest.Reset(new NSchemeShard::TEvSchemeShard::TEvDescribeScheme(Items[PlaceholderIdx].DstPath));
        SendViaPipeCache();
    }

    void Handle(NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult::TPtr& ev) {
        SchemeShardInFlight = false;
        const auto& record = ev->Get()->GetRecord();
        if (DescribingOwner) {
            return HandleOwner(record);
        }
        const auto& path = Items[PlaceholderIdx].DstPath;
        if (record.GetStatus() != NKikimrScheme::StatusSuccess) {
            return Fail(TStringBuilder() << "Cannot describe the destination '" << path << "': "
                << NKikimrScheme::EStatus_Name(record.GetStatus()) << ": " << record.GetReason());
        }
        const auto& self = record.GetPathDescription().GetSelf();
        const auto& config = record.GetPathDescription().GetTable().GetReplicationConfig();
        const auto& expected = Items[PlaceholderIdx].DstPathId;
        if ((expected && TPathId(self.GetSchemeshardId(), self.GetPathId()) != expected)
            || (config.HasOwnerPathId() && TPathId::FromProto(config.GetOwnerPathId()) != PathId))
        {
            return Fail(TStringBuilder() << "The destination '" << path << "' is no longer this replication's table");
        }
        switch (config.GetImportState()) {
        case NKikimrSchemeOp::TTableReplicationConfig::IMPORTING:
        case NKikimrSchemeOp::TTableReplicationConfig::IMPORTED:
            break;
        default:
            ++PlaceholderIdx;
            return DescribePlaceholder();
        }

        YDB_LOG_NOTICE("Marking a destination left by an earlier import as a placeholder again",
            {"path", path},
            {"state", NKikimrSchemeOp::TTableReplicationConfig::EImportState_Name(config.GetImportState())});
        NKikimrSchemeOp::TModifyScheme tx;
        tx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterTable);
        tx.SetInternal(true);
        tx.SetWorkingDir(TString(ExtractParent(path)));
        auto& alter = *tx.MutableAlterTable();
        alter.SetName(TString(ExtractBase(path)));
        *alter.MutableReplicationConfig() = config;
        alter.MutableReplicationConfig()->SetImportState(NKikimrSchemeOp::TTableReplicationConfig::WAITING_IMPORT);
        PendingAlter = std::move(tx);
        Send(MakeTxProxyID(), new TEvTxUserProxy::TEvAllocateTxId);
    }

    void Handle(NSchemeShard::TEvSchemeShard::TEvModifySchemeTransactionResult::TPtr& ev) {
        SchemeShardInFlight = false;
        const auto& record = ev->Get()->Record;
        switch (record.GetStatus()) {
        case NKikimrScheme::StatusAccepted:
        case NKikimrScheme::StatusSuccess:
        case NKikimrScheme::StatusAlreadyExists:
            NotifyTxId = record.GetTxId();
            return SendNotify();
        case NKikimrScheme::StatusMultipleModifications:
        case NKikimrScheme::StatusNotAvailable:
            return Retry();
        default:
            return Fail(TStringBuilder() << "Cannot mark '" << Items[PlaceholderIdx].DstPath
                << "' as a placeholder again: " << NKikimrScheme::EStatus_Name(record.GetStatus())
                << ": " << record.GetReason());
        }
    }

    void SendNotify() {
        NotifyPending = true;
        SendToSchemeShard(new NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletion(NotifyTxId));
    }

    void HandlePlaceholderReset(NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletionResult::TPtr&) {
        SchemeShardInFlight = false;
        NotifyPending = false;
        DescribePlaceholder(); // described again: the alter may not have applied
    }

    // The replication's owner creates the replicas, like the destination creator does.
    void StartImport() {
        if (!Owner) {
            return PersistOwner();
        }
        Send(MakeTxProxyID(), new TEvTxUserProxy::TEvAllocateTxId);
        Become(&TThis::StateWork);
    }

    // Persisted with IMPORTING before any create: recovery must match the creator, which an ownership transfer changes.
    void PersistOwner() {
        DescribingOwner = true;
        PendingSchemeShardRequest.Reset(new NSchemeShard::TEvSchemeShard::TEvDescribeScheme(PathId));
        SendViaPipeCache();
    }

    void HandleOwner(const NKikimrScheme::TEvDescribeSchemeResult& record) {
        DescribingOwner = false;
        if (record.GetStatus() != NKikimrScheme::StatusSuccess) {
            return Fail(TStringBuilder() << "Cannot describe the replication: "
                << NKikimrScheme::EStatus_Name(record.GetStatus()) << ": " << record.GetReason());
        }
        Advance(EPhase::Importing, Prefix, ExportId, 0, record.GetPathDescription().GetSelf().GetOwner());
    }

    void Handle(TEvTxUserProxy::TEvAllocateTxIdResult::TPtr& ev) {
        PipeCache = ev->Get()->Services.LeaderPipeCache;
        if (PendingSchemeShardRequest) {
            return SendToSchemeShard(PendingSchemeShardRequest.Release());
        }
        if (PendingAlter) {
            auto request = MakeHolder<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction>(
                ev->Get()->TxId, SchemeShardId);
            *request->Record.AddTransaction() = *PendingAlter;
            PendingAlter.reset();
            return SendToSchemeShard(request.Release());
        }

        const auto txId = ev->Get()->TxId;
        NKikimrImport::TCreateImportRequest request;
        auto& settings = *request.MutableImportFromS3Settings();
        Storage.FillImport(settings);
        settings.set_no_acl(true); // the source's owner and grants mean nothing on this cluster
        (*request.MutableOperationParams()->mutable_labels())["uid"] = Uid();
        // Impl tables that are replication targets must be restored, not rebuilt, to be attachable.
        settings.set_index_population_mode(IncludeIndexData
            ? Ydb::Import::ImportFromS3Settings::INDEX_POPULATION_MODE_IMPORT
            : Ydb::Import::ImportFromS3Settings::INDEX_POPULATION_MODE_BUILD);
        for (const auto& item : Items) {
            auto& out = *settings.add_items();
            out.set_source_prefix(TStringBuilder() << Prefix << '/' << item.TargetId);
            out.set_destination_path(item.DstPath);
        }

        ImportSettings = settings;
        YDB_LOG_INFO("Starting import",
            {"txId", txId},
            {"items", Items.size()});
        CreateInFlight = true;
        auto create = MakeHolder<NSchemeShard::TEvImport::TEvCreateImportRequest>(txId, Database, request);
        if (*Owner) {
            create->Record.SetUserSID(*Owner);
        }
        SendToSchemeShard(create.Release());
    }

    void Handle(NSchemeShard::TEvImport::TEvCreateImportResponse::TPtr& ev) {
        SchemeShardInFlight = false;
        CreateInFlight = false;
        const auto& entry = ev->Get()->Record.GetResponse().GetEntry();
        switch (entry.GetStatus()) {
        case Ydb::StatusIds::SUCCESS:
            if (!IsOwnImport(entry)) {
                return Fail(TStringBuilder() << "The import labeled '" << Uid()
                    << "' was not created by this replication: its items, storage or owner differ");
            }
            return Advance(EPhase::Importing, Prefix, ExportId, entry.GetId());
        case Ydb::StatusIds::OVERLOADED:
        case Ydb::StatusIds::UNAVAILABLE:
            break;
        case Ydb::StatusIds::PRECONDITION_FAILED:
            if (const auto issues = NYql::IssuesFromMessageAsString(entry.GetIssues()); IsQuotaExceeded(issues, "imports")) {
                return RetryQuota("import", issues);
            }
            [[fallthrough]];
        default:
            return Fail(TStringBuilder() << "Cannot import the snapshot: "
                << NYql::IssuesFromMessageAsString(entry.GetIssues()));
        }

        YDB_LOG_NOTICE("Import not accepted yet, retrying",
            {"status", static_cast<ui32>(entry.GetStatus())},
            {"issues", NYql::IssuesFromMessageAsString(entry.GetIssues())});
        Retry();
    }

    bool IsOwnImport(const NKikimrImport::TImport& entry) const {
        return IsAttemptImport(entry, Owner.value_or(""), ImportSettings.endpoint(), ImportSettings.bucket(),
            Prefix, ItemDestinations());
    }

    TVector<std::pair<ui64, TString>> ItemSources() const {
        TVector<std::pair<ui64, TString>> out;
        for (const auto& item : Items) {
            out.emplace_back(item.TargetId, item.SrcPath);
        }
        return out;
    }

    TVector<std::pair<ui64, TString>> ItemDestinations() const {
        TVector<std::pair<ui64, TString>> out;
        for (const auto& item : Items) {
            out.emplace_back(item.TargetId, item.DstPath);
        }
        return out;
    }

    void PollImport() {
        PendingSchemeShardRequest.Reset(new NSchemeShard::TEvImport::TEvGetImportRequest(Database, ImportId));
        SendViaPipeCache();
    }

    void Handle(NSchemeShard::TEvImport::TEvGetImportResponse::TPtr& ev) {
        SchemeShardInFlight = false;
        const auto& entry = ev->Get()->Record.GetResponse().GetEntry();
        if (IsTransient(entry.GetStatus())) {
            return Retry();
        }
        switch (entry.GetStatus()) {
        case Ydb::StatusIds::SUCCESS:
            break;
        case Ydb::StatusIds::STATUS_CODE_UNSPECIFIED:
            return Schedule(PollInterval, new TEvents::TEvWakeup());
        default:
            return Fail(TStringBuilder() << "The import did not complete: "
                << NYql::IssuesFromMessageAsString(entry.GetIssues()));
        }

        if (entry.GetProgress() != Ydb::Import::ImportProgress_Progress_PROGRESS_DONE) {
            return Schedule(PollInterval, new TEvents::TEvWakeup());
        }

        Advance(EPhase::HandingOver, Prefix, ExportId, ImportId);
    }

    // Forget both operations first, so neither SchemeShard keeps the bucket keys.
    void HandOver() {
        if (!Released && (ExportId || ImportId)) {
            Releaser = Register(CreateBootstrapReleaser(SelfId(), YdbProxy, ReplicationId, SchemeShardId,
                Database, ExportId, ImportId, {.MaxAttempts = HandOverReleaseAttempts}));
            Become(&TThis::StateHandOver);
            return;
        }

        NKikimrSchemeOp::TModifyScheme tx;
        tx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterReplication);
        tx.SetInternal(true);
        auto& alter = *tx.MutableAlterReplication();
        PathId.ToProto(alter.MutablePathId());
        alter.MutableState()->MutableStandBy();
        auto* condition = tx.AddApplyIf();
        condition->SetPathId(PathId.LocalPathId);

        HandOverTx = tx;
        Send(MakeTxProxyID(), new TEvTxUserProxy::TEvAllocateTxId);
        Become(&TThis::StateHandOver);
    }

    void HandleHandOverReleased(TEvPrivate::TEvBootstrapReleased::TPtr& ev) {
        Releaser = {};
        if (ev->Get()->Error) {
            return Fail(TStringBuilder() << "Cannot release the bootstrap operations: " << ev->Get()->Error);
        }
        Released = true;
        HandOver();
    }

    void HandleHandOverTxId(TEvTxUserProxy::TEvAllocateTxIdResult::TPtr& ev) {
        PipeCache = ev->Get()->Services.LeaderPipeCache;
        NotifyTxId = ev->Get()->TxId;
        auto request = MakeHolder<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction>(
            ev->Get()->TxId, SchemeShardId);
        *request->Record.AddTransaction() = HandOverTx;
        SendToSchemeShard(request.Release());
    }

    // An applied STANDBY reaches the controller, which ends the bootstrap before the operation completes.
    void HandleHandOverDone(NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletionResult::TPtr&) {
        SchemeShardInFlight = false;
        Fail("The STANDBY hand-over completed without reaching the replication; it was not applied");
    }

    void HandleHandOverResult(NSchemeShard::TEvSchemeShard::TEvModifySchemeTransactionResult::TPtr& ev) {
        SchemeShardInFlight = false;
        const auto& record = ev->Get()->Record;
        switch (record.GetStatus()) {
        case NKikimrScheme::StatusAccepted:
        case NKikimrScheme::StatusAlreadyExists:
            return SendNotify();
        case NKikimrScheme::StatusMultipleModifications:
        case NKikimrScheme::StatusNotAvailable:
            YDB_LOG_NOTICE("Hand-over not accepted yet, retrying",
                {"status", NKikimrScheme::EStatus_Name(record.GetStatus())},
                {"reason", record.GetReason()});
            return Retry();
        default:
            return Fail(TStringBuilder() << "Cannot hand the bootstrap over to STANDBY: "
                << NKikimrScheme::EStatus_Name(record.GetStatus()) << ": " << record.GetReason());
        }
    }

    void PassAway() override {
        for (const auto& child : {StorageResolver, SecretsResolver, MarkerVerifier, Releaser}) {
            if (child) {
                Send(child, new TEvents::TEvPoison());
            }
        }
        if (PipeCache) {
            Send(PipeCache, new TEvPipeCache::TEvUnlink(0));
        }
        TActorBootstrapped::PassAway();
    }

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::REPLICATION_CONTROLLER_DST_CREATOR;
    }

    explicit TBootstrapper(const TActorId& parent, const TActorId& ydbProxy, ui64 rid,
            const TPathId& pathId, ui64 schemeShardId, const TString& database,
            const TReplication::TBootstrap& bootstrap, const TString& storagePath,
            const TPathId& storagePathId, const TString& configuredPrefix,
            TVector<TItem>&& items, bool includeIndexData, const TBootstrapStorage* resolvedStorage)
        : Parent(parent)
        , YdbProxy(ydbProxy)
        , ReplicationId(rid)
        , PathId(pathId)
        , SchemeShardId(schemeShardId)
        , Database(database)
        , Phase(bootstrap.Phase)
        , BootstrapId(bootstrap.Id)
        , Attempt(bootstrap.Attempt)
        , StoragePath(storagePath)
        , StoragePathId(storagePathId)
        , ConfiguredPrefix(configuredPrefix)
        , Items(std::move(items))
        , IncludeIndexData(includeIndexData)
        , LogPrefix(CreateActorLogPrefix("Bootstrapper", ReplicationId))
        , Prefix(bootstrap.Prefix)
        , ExportId(bootstrap.ExportId)
        , ImportId(bootstrap.ImportId)
        , Released(bootstrap.Released)
    {
        Owner = bootstrap.ImportOwner;
        if (resolvedStorage) {
            Storage = *resolvedStorage;
            StorageResolved = true;
            LocationResolved = true;
            SecretsResolved = true;
        }
    }

    void Bootstrap() {
        YDB_LOG_CREATE_CONTEXT(LogPrefix);
        Become(&TThis::StateWork);
        Prepare();
    }

    STATEFN(StateWork) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateWork"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvPrivate::TEvResolveBootstrapStorageResult, Handle);
            hFunc(TEvPrivate::TEvResolveSecretsResult, Handle);
            hFunc(TEvPrivate::TEvBootstrapMarkerVerified, Handle);
            hFunc(TEvYdbProxy::TEvExportToS3Response, Handle);
            hFunc(TEvYdbProxy::TEvGetExportToS3OperationResponse, Handle);
            hFunc(TEvTxUserProxy::TEvAllocateTxIdResult, Handle);
            hFunc(NSchemeShard::TEvImport::TEvCreateImportResponse, Handle);
            hFunc(NSchemeShard::TEvImport::TEvGetImportResponse, Handle);
            hFunc(NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult, Handle);
            hFunc(NSchemeShard::TEvSchemeShard::TEvModifySchemeTransactionResult, Handle);
            hFunc(NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletionResult, HandlePlaceholderReset);
            hFunc(TEvPipeCache::TEvDeliveryProblem, Handle);
            hFunc(TEvPrivate::TEvStopBootstrap, Handle);
            sFunc(TEvents::TEvWakeup, RunPhase);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

    STATEFN(StateHandOver) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateHandOver"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvPrivate::TEvBootstrapReleased, HandleHandOverReleased);
            hFunc(TEvTxUserProxy::TEvAllocateTxIdResult, HandleHandOverTxId);
            hFunc(NSchemeShard::TEvSchemeShard::TEvModifySchemeTransactionResult, HandleHandOverResult);
            hFunc(NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletionResult, HandleHandOverDone);
            hFunc(TEvPipeCache::TEvDeliveryProblem, Handle);
            hFunc(TEvPrivate::TEvStopBootstrap, Handle);
            sFunc(TEvents::TEvWakeup, HandOver);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

    STATEFN(StateFail) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateFail"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvPrivate::TEvBootstrapReleased, HandleFailReleased);
            IgnoreFunc(TEvPrivate::TEvStopBootstrap);
            IgnoreFunc(TEvPipeCache::TEvDeliveryProblem);
            IgnoreFunc(TEvents::TEvWakeup);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

private:
    const TActorId Parent;
    const TActorId YdbProxy;
    const ui64 ReplicationId;
    const TPathId PathId;
    const ui64 SchemeShardId;
    const TString Database;
    const EPhase Phase;
    const TString BootstrapId;
    const ui32 Attempt;
    const TString StoragePath;
    const TPathId StoragePathId;
    const TString ConfiguredPrefix;
    const TVector<TItem> Items;
    const bool IncludeIndexData;
    const NActors::NStructuredLog::TStructuredMessage LogPrefix;

    TString Prefix;
    ui64 ExportId;
    ui64 ImportId;
    TBootstrapStorage Storage;
    TString AccessKeyIdSecretName;
    TString SecretAccessKeySecretName;
    bool StorageResolved = false;
    bool LocationResolved = false;
    bool SecretsResolved = false;
    bool Stopping = false;
    bool CreateInFlight = false;
    bool SchemeShardInFlight = false;
    bool Released;
    bool NotifyPending = false;
    ui64 NotifyTxId = 0;
    size_t PlaceholderIdx = 0;
    bool PlaceholdersChecked = false;
    std::optional<TString> Owner;
    bool DescribingOwner = false;
    Ydb::Import::ImportFromS3Settings ImportSettings;
    std::optional<NKikimrSchemeOp::TModifyScheme> PendingAlter;
    ui32 QuotaRetries = 0;
    TString FailError;
    TActorId StorageResolver;
    TActorId SecretsResolver;
    TActorId MarkerVerifier;
    TActorId Releaser;
    TActorId PipeCache;
    THolder<IEventBase> PendingSchemeShardRequest;
    NKikimrSchemeOp::TModifyScheme HandOverTx;

}; // TBootstrapper

} // anonymous namespace

IActor* CreateBootstrapReleaser(const TActorId& parent, const TActorId& ydbProxy, ui64 rid,
        ui64 schemeShardId, const TString& database, ui64 exportId, ui64 importId,
        const TBootstrapReleaseSettings& settings)
{
    return new TBootstrapReleaser(parent, ydbProxy, rid, schemeShardId, database, exportId,
        importId, settings);
}

IActor* CreateBootstrapper(const TActorId& parent, const TActorId& ydbProxy, ui64 rid,
        const TPathId& pathId, ui64 schemeShardId, const TString& database,
        const TReplication::TBootstrap& bootstrap, const TString& storagePath, const TPathId& storagePathId,
        const TString& configuredPrefix, TVector<TBootstrapItem>&& items, bool includeIndexData)
{
    return new TBootstrapper(parent, ydbProxy, rid, pathId, schemeShardId, database, bootstrap,
        storagePath, storagePathId, configuredPrefix, std::move(items), includeIndexData, nullptr);
}

IActor* CreateBootstrapper(const TActorId& parent, const TActorId& ydbProxy, ui64 rid,
        const TPathId& pathId, ui64 schemeShardId, const TString& database,
        const TReplication::TBootstrap& bootstrap, const TBootstrapStorage& storage,
        const TString& configuredPrefix, TVector<TBootstrapItem>&& items, bool includeIndexData)
{
    return new TBootstrapper(parent, ydbProxy, rid, pathId, schemeShardId, database, bootstrap,
        {}, {}, configuredPrefix, std::move(items), includeIndexData, &storage);
}

}
