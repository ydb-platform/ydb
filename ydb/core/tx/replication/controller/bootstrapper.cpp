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

#include <util/string/builder.h>
#include <util/string/cast.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

TExportListing MatchExportListing(TStringBuf prefix, const TVector<TString>& listedPrefixes,
    const TVector<ui64>& targetIds)
{
    const auto normalize = [](TStringBuf value) {
        while (value.SkipPrefix("/")) {
        }
        while (value.ChopSuffix("/")) {
        }
        return TString(value);
    };

    // Listed prefixes are relative to the requested one: one per target, named by its id.
    const auto base = normalize(prefix);
    const auto relative = [&](TStringBuf value) {
        auto out = normalize(value);
        if (out.StartsWith(base + '/')) {
            out = out.substr(base.size() + 1);
        }
        return out;
    };

    THashSet<TString> found;
    for (const auto& listedPrefix : listedPrefixes) {
        found.insert(relative(listedPrefix));
    }

    TExportListing out;
    out.Objects = found.size();
    for (const auto targetId : targetIds) {
        auto expected = ToString(targetId);
        if (!found.contains(expected)) {
            out.MissingTargets.push_back(std::move(expected));
        }
    }
    return out;
}

namespace {

using EPhase = TReplication::EBootstrapPhase;

constexpr auto PollInterval = TDuration::Seconds(5);
constexpr auto RetryInterval = TDuration::Seconds(10);
constexpr ui32 MaxImportPreconditionRetries = 30;
constexpr ui32 MaxReportedObjects = 10;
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

// Cancels (optionally) and forgets the bootstrap's import, then its export; NOT_FOUND counts as released.
class TBootstrapReleaser: public TActorBootstrapped<TBootstrapReleaser> {
    void Step() {
        if (ImportId && !ImportDone) {
            return ImportStep();
        }
        if (ExportId && !ExportDone) {
            return ExportStep();
        }
        Finish();
    }

    void ImportStep() {
        Send(MakeTxProxyID(), new TEvTxUserProxy::TEvAllocateTxId);
    }

    void Handle(TEvTxUserProxy::TEvAllocateTxIdResult::TPtr& ev) {
        const auto txId = ev->Get()->TxId;
        PipeCache = ev->Get()->Services.LeaderPipeCache;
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
        Send(Parent, new TEvPrivate::TEvBootstrapReleased(ReplicationId, ExportId, ImportId, Error,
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
        , ExportId(exportId)
        , ImportId(importId)
        , Cancel(settings.Cancel)
        , Abandon(settings.Abandon)
        , MaxAttempts(settings.MaxAttempts)
        , Destinations(settings.Destinations)
        , ReplicationPathId(settings.ReplicationPathId)
        , LogPrefix(CreateActorLogPrefix("BootstrapReleaser", ReplicationId))
    {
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
            hFunc(TEvPipeCache::TEvDeliveryProblem, Handle);
            hFunc(TEvYdbProxy::TEvCancelOperationResponse, Handle);
            hFunc(TEvYdbProxy::TEvForgetOperationResponse, Handle);
            hFunc(NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult, Handle);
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
    const ui64 ExportId;
    const ui64 ImportId;
    const bool Cancel;
    const bool Abandon;
    const ui32 MaxAttempts;
    const TVector<std::pair<ui64, TString>> Destinations;
    const TPathId ReplicationPathId;
    const NActors::NStructuredLog::TStructuredMessage LogPrefix;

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

    void Advance(EPhase phase, const TString& prefix = {}, ui64 exportId = 0, ui64 importId = 0) {
        Report(new TEvPrivate::TEvBootstrapProgress(ReplicationId, phase, prefix, exportId, importId, Released));
    }

    void Stopped() {
        Advance(Phase, Prefix, ExportId, ImportId);
    }

    void Fail(const TString& error) {
        YDB_LOG_ERROR("Bootstrap failed",
            {"error", error});
        if (Stopping || (!ExportId && !ImportId)) {
            return Report(TEvPrivate::TEvBootstrapProgress::Failure(ReplicationId, error,
                Released || (!ExportId && !ImportId)));
        }
        // A failed attempt leaves nothing holding the bucket keys, so a retry starts clean.
        FailError = error;
        TVector<std::pair<ui64, TString>> destinations;
        for (const auto& item : Items) {
            destinations.emplace_back(item.TargetId, item.DstPath); // the import may have replaced them
        }
        Releaser = Register(CreateBootstrapReleaser(SelfId(), YdbProxy, ReplicationId, SchemeShardId,
            Database, ExportId, ImportId, {.Cancel = true, .MaxAttempts = FailReleaseAttempts,
                .Destinations = std::move(destinations), .ReplicationPathId = PathId}));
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
                SelfId(), ReplicationId, StoragePath, Database, StoragePin));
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
        if (!msg.IsSuccess()) {
            return Fail(msg.Error);
        }

        Storage = msg.Storage;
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
            return Attempt > 1 && !PlaceholdersChecked ? ResetPlaceholders() : StartExport();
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
        return TStringBuilder() << "asyncrepl/" << BootstrapId << "/attempt-" << Attempt;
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
                // The export may exist anyway; re-issuing it with the same uid learns its id.
                CreateInFlight = Stopping;
                return Retry();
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
        MarkerVerifier = Register(CreateBootstrapMarkerVerifier(SelfId(), ReplicationId,
            Storage, NBackup::GetExportCompletionPrefix(settings), ExportId));
        Become(&TThis::StateWork);
    }

    void Handle(TEvPrivate::TEvBootstrapMarkerVerified::TPtr& ev) {
        MarkerVerifier = {};
        const auto& msg = *ev->Get();
        if (!msg.IsSuccess()) {
            return Fail(msg.Error);
        }
        // The marker proves provenance; the listing proves nothing was removed from under it.
        ListObjects();
    }

    void ListObjects() {
        auto request = MakeHolder<NSchemeShard::TEvImport::TEvListObjectsInS3ExportRequest>();
        auto& record = request->Record;
        record.SetPageSize(0);
        auto& settings = *record.MutableSettings();
        Storage.FillListObjects(settings);
        settings.set_prefix(Prefix);

        PendingSchemeShardRequest.Reset(request.Release());
        SendViaPipeCache();
    }

    void Handle(NSchemeShard::TEvImport::TEvListObjectsInS3ExportResponse::TPtr& ev) {
        SchemeShardInFlight = false;
        const auto& record = ev->Get()->Record;
        if (IsTransient(record.GetStatus())) {
            return Retry();
        }
        if (record.GetStatus() != Ydb::StatusIds::SUCCESS) {
            return Fail(TStringBuilder() << "Cannot list the exported objects at '" << Prefix
                << "': " << NYql::IssuesFromMessageAsString(record.GetIssues()));
        }

        TVector<TString> listed;
        TStringBuilder reported;
        for (const auto& item : record.GetResult().items()) {
            if (listed.size() < MaxReportedObjects) {
                reported << " '" << item.prefix() << "'";
            }
            listed.push_back(item.prefix());
        }
        if (listed.empty()) {
            reported << " nothing";
        } else if (listed.size() > MaxReportedObjects) {
            reported << " and " << (listed.size() - MaxReportedObjects) << " more";
        }

        TVector<ui64> targetIds;
        targetIds.reserve(Items.size());
        for (const auto& item : Items) {
            targetIds.push_back(item.TargetId);
        }

        const auto listing = MatchExportListing(Prefix, listed, targetIds);
        if (!listing.MissingTargets.empty()) {
            return Fail(TStringBuilder() << "The export at '" << Prefix << "' is missing "
                << listing.MissingTargets.size() << " of " << targetIds.size()
                << " replicated tables, starting with '" << listing.MissingTargets[0]
                << "'; the storage holds" << reported);
        }
        if (listing.Objects > targetIds.size()) {
            YDB_LOG_INFO("Export holds objects beyond the replicated tables",
                {"prefix", Prefix},
                {"found", listing.Objects},
                {"targets", targetIds.size()});
        }

        Advance(EPhase::Importing, Prefix, ExportId);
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

    // The import creates the replicas as the replication's owner, like the destination creator does.
    void StartImport() {
        if (!Owner) {
            DescribingOwner = true;
            PendingSchemeShardRequest.Reset(new NSchemeShard::TEvSchemeShard::TEvDescribeScheme(PathId));
            return SendViaPipeCache();
        }
        Send(MakeTxProxyID(), new TEvTxUserProxy::TEvAllocateTxId);
        Become(&TThis::StateWork);
    }

    void HandleOwner(const NKikimrScheme::TEvDescribeSchemeResult& record) {
        DescribingOwner = false;
        if (record.GetStatus() != NKikimrScheme::StatusSuccess) {
            return Fail(TStringBuilder() << "Cannot describe the replication: "
                << NKikimrScheme::EStatus_Name(record.GetStatus()) << ": " << record.GetReason());
        }
        Owner = record.GetPathDescription().GetSelf().GetOwner();
        StartImport();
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
            if (++PreconditionRetries <= MaxImportPreconditionRetries) {
                break;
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

    // Any import carrying this attempt's uid is returned, so only one with exactly this attempt's request is adopted.
    bool IsOwnImport(const NKikimrImport::TImport& entry) const {
        const auto& got = entry.GetImportFromS3Settings();
        if (!entry.HasImportFromS3Settings() || entry.GetUserSID() != Owner.value_or("")
            || got.endpoint() != ImportSettings.endpoint() || got.bucket() != ImportSettings.bucket()
            || got.no_acl() != ImportSettings.no_acl() || got.items_size() != ImportSettings.items_size())
        {
            return false;
        }
        for (int i = 0; i < got.items_size(); ++i) {
            if (got.items(i).source_prefix() != ImportSettings.items(i).source_prefix()
                || got.items(i).destination_path() != ImportSettings.items(i).destination_path())
            {
                return false;
            }
        }
        return true;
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
            const TBootstrapStoragePin& storagePin, const TString& configuredPrefix,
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
        , StoragePin(storagePin)
        , ConfiguredPrefix(configuredPrefix)
        , Items(std::move(items))
        , IncludeIndexData(includeIndexData)
        , LogPrefix(CreateActorLogPrefix("Bootstrapper", ReplicationId))
        , Prefix(bootstrap.Prefix)
        , ExportId(bootstrap.ExportId)
        , ImportId(bootstrap.ImportId)
        , Released(bootstrap.Released)
    {
        if (resolvedStorage) {
            Storage = *resolvedStorage;
            StorageResolved = true;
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
            hFunc(NSchemeShard::TEvImport::TEvListObjectsInS3ExportResponse, Handle);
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
    const TBootstrapStoragePin StoragePin;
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
    ui32 PreconditionRetries = 0;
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
        const TReplication::TBootstrap& bootstrap, const TString& storagePath, const TBootstrapStoragePin& storagePin,
        const TString& configuredPrefix, TVector<TBootstrapItem>&& items, bool includeIndexData)
{
    return new TBootstrapper(parent, ydbProxy, rid, pathId, schemeShardId, database, bootstrap,
        storagePath, storagePin, configuredPrefix, std::move(items), includeIndexData, nullptr);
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
