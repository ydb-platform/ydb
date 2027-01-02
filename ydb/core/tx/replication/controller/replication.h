#pragma once

#include "sys_params.h"

#include <ydb/core/base/defs.h>
#include <ydb/core/scheme/scheme_pathid.h>

#include <util/datetime/base.h>
#include <util/generic/array_ref.h>
#include <util/generic/hash_set.h>
#include <util/generic/ptr.h>

#include <functional>
#include <memory>
#include <optional>

namespace NKikimrReplication {
    class TReplicationConfig;
    class TReplicationLocationConfig;
    class TWorkerStats;
    class TEvDescribeReplicationResult;
}

namespace NKikimr::NReplication::NController {

class TTargetCdcTopic;
struct TSchemaSyncState;

class TReplication: public TSimpleRefCount<TReplication> {
public:
    using TPtr = TIntrusivePtr<TReplication>;

    enum class EState: ui8 {
        Ready,
        Done,
        Removing,
        Paused,
        Error = Max<ui8>()
    };

    enum class ETargetKind: ui8 {
        Table,
        IndexTable,
        Transfer,
        Topic,
        CdcTopic,
    };

    enum class EDstState: ui8 {
        Creating,
        Ready,
        Alter,
        Done,
        Removing,
        Paused,
        Attaching, // Deprecated.
        WaitingImport,
        PreparingCdc,
        Error = Max<ui8>()
    };

    // Mirrors NKikimrReplication::TBootstrapState::EPhase; None: not an AUTO_IMPORT replication.
    enum class EBootstrapPhase: ui8 {
        None = 0,
        Preparing,
        Exporting,
        Verifying,
        Importing,
        HandingOver,
        Completed,
    };

    enum class EStreamState: ui8 {
        Creating,
        Ready,
        Removing,
        Removed,
        Error = Max<ui8>()
    };

    // Parts (total, completed) of a finished initial scan, if the source reported them.
    using TFinalScanProgress = std::optional<std::pair<ui32, ui32>>;

    class ITargetStats {
    public:
        virtual ~ITargetStats() = default;

        virtual void Serialize(NKikimrReplication::TEvDescribeReplicationResult& destination, bool detailed) const = 0;
    };

    class ITarget {
    public:
        struct IConfig {
            using TPtr = std::shared_ptr<const IConfig>;

            virtual ~IConfig() = default;

            virtual ETargetKind GetKind() const = 0;
            virtual const TString& GetSrcPath() const = 0;
            virtual const TString& GetDstPath() const = 0;
            virtual bool GetSrcIsImpl() const = 0;
        };

        virtual ~ITarget() = default;

        virtual ui64 GetId() const = 0;
        virtual ETargetKind GetKind() const = 0;
        virtual bool IsIndexBuild() const = 0;
        virtual void SetIndexBuild(bool value) = 0;

        virtual const IConfig::TPtr& GetConfig() const = 0;
        virtual const TString& GetSrcPath() const = 0;
        virtual const TString& GetDstPath() const = 0;

        virtual EDstState GetDstState() const = 0;
        virtual void SetDstState(const EDstState value) = 0;

        virtual bool HasDstCreator() const = 0;
        virtual bool IsExpectedDstCreator(const TActorId& actorId) const = 0;
        virtual bool IsExpectedDstAlterer(const TActorId& actorId) const = 0;
        virtual bool IsExpectedWorkerRegistar(const TActorId& actorId) const = 0;

        virtual const TPathId& GetDstPathId() const = 0;
        virtual void SetDstPathId(const TPathId& value) = 0;

        virtual const TString& GetStreamName() const = 0;
        virtual void SetStreamName(const TString& value) = 0;
        virtual TString BuildStreamConsumerName() const = 0;
        virtual const TString& GetStreamConsumerName() const = 0;
        virtual void SetStreamConsumerName(const TString& value) = 0;
        virtual TString GetStreamPath() const = 0;

        virtual EStreamState GetStreamState() const = 0;
        // Leaving Ready clears the final scan progress: a recreated stream scans again.
        virtual void SetStreamState(EStreamState value) = 0;
        // Cached for a source connection revision; null if absent or learned from another revision.
        virtual const TFinalScanProgress* GetFinalScanProgress(ui64 revision) const = 0;
        virtual void SetFinalScanProgress(ui64 revision, const TFinalScanProgress& value) = 0;
        virtual bool IsExpectedStreamCreator(const TActorId& actorId) const = 0;

        virtual std::optional<bool> GetStreamSchemaChanges() const = 0;
        virtual void SetStreamSchemaChanges(bool value) = 0;

        virtual const TString& GetIssue() const = 0;
        virtual void SetIssue(const TString& value) = 0;

        virtual const TVector<TString>& GetNotReplicatedIndexes() const = 0;
        virtual void SetNotReplicatedIndexes(const TVector<TString>& value) = 0;

        virtual void AddWorker(ui64 id) = 0;
        virtual void RemoveWorker(ui64 id) = 0;
        virtual TVector<ui64> GetWorkers() const = 0;
        virtual void UpdateLag(ui64 workerId, TDuration lag) = 0;
        virtual void InvalidateLag(ui64 workerId) = 0;
        virtual const std::optional<TDuration> GetLag() const = 0;

        virtual bool UpdateStats(ui64 workerId, const NKikimrReplication::TWorkerStats& stats) = 0;
        virtual void WorkerStatusChanged(ui64 workerId, ui64 status) = 0;
        virtual const ITargetStats* GetStats() = 0;

        virtual void Progress(const TActorContext& ctx) = 0;
        virtual void Shutdown(const TActorContext& ctx) = 0;
        virtual void ResetWorkerRegistar() = 0;
        virtual void MarkWorkerRunRejected() = 0;
        virtual bool IsWorkerRunRejected() const = 0;

        virtual void UpdateConfig(const NKikimrReplication::TReplicationConfig&) = 0;

        virtual TString GetSrcIndexPath() const = 0;

        // Kind-specific behaviour, so shared code does not switch on the kind.
        virtual bool HasOwnershipMark() const = 0; // a destination at our path can be probed for ownership
        virtual bool RunsWorkers() const = 0;
        virtual bool CreatesDstWhilePaused() const = 0;
        virtual bool CleansDstBeforeStream() const = 0; // on removal the destination goes before the source stream

    protected:
        virtual IActor* CreateWorkerRegistar(const TActorContext& ctx) const = 0;
    };

    friend class TTargetBase;
    void AddPendingAlterTarget(ui64 id);
    void RemovePendingAlterTarget(ui64 id);
    void UpdateLag(ui64 targetId, std::optional<TDuration> lag);

    struct TDropOp {
        TActorId Sender;
        std::pair<ui64, ui32> OperationId; // txId, partId
    };

public:
    explicit TReplication(ui64 id, const TPathId& pathId, const NKikimrReplication::TReplicationConfig& config, const TString& database);
    explicit TReplication(ui64 id, const TPathId& pathId, NKikimrReplication::TReplicationConfig&& config, TString&& database);
    explicit TReplication(ui64 id, const TPathId& pathId, const TString& config, const TString& database);

    ui64 AddTarget(ETargetKind kind, const ITarget::IConfig::TPtr& config);
    ITarget* AddTarget(ui64 id, ETargetKind kind, const ITarget::IConfig::TPtr& config);
    const ITarget* FindTarget(ui64 id) const;
    ITarget* FindTarget(ui64 id);
    const ITarget* FindBaseTableTarget(const ITarget& indexTarget) const;
    void RemoveTarget(ui64 id);
    TVector<ITarget*> GetTargets() const;
    TConstArrayRef<TTargetCdcTopic*> GetCdcChildren(ui64 parentId) const;
    bool HasIndexTableTargets() const;
    TVector<ITarget*> GetIndexTargets(const TString& tableSrcPath) const; // IndexTable targets of the table
    TVector<TString> GetTargetTablePaths() const;

    bool IsExpectedTargetDiscoverer(const TActorId& actorId) const;
    void FinishTargetDiscovery();

    void Progress(const TActorContext& ctx);
    void Shutdown(const TActorContext& ctx);

    ui64 GetId() const;
    const TPathId& GetPathId() const;
    const TActorId& GetYdbProxy() const;
    void AddTargetDescriber(const TActorId& actorId);
    void RemoveTargetDescriber(const TActorId& actorId);
    const THashSet<TActorId>& GetTargetDescribers() const;
    // Target id the next stats round starts from.
    ui64 GetTargetDescriberCursor(bool includeStats) const;
    void SetTargetDescriberCursor(bool includeStats, ui64 value);
    // Changes whenever the source connection may change.
    ui64 GetCredentialsRevision() const;
    ui64 GetSchemeShardId() const;
    void SetConfig(NKikimrReplication::TReplicationConfig&& config);
    void SetLocation(const NKikimrReplication::TReplicationLocationConfig& location);
    void ResetCredentials(const TActorContext& ctx);
    const NKikimrReplication::TReplicationConfig& GetConfig() const;
    void SetState(EState state, TString issue = {});
    EState GetState() const;
    EState GetDesiredState() const;
    void SetDesiredState(EState state);
    const TString& GetIssue() const;
    const std::optional<TDuration> GetLag() const;
    void SetLagChangedCallback(std::function<void()> callback);
    void SetProgressCallback(std::function<void()> callback);
    const NKikimrReplication::TReplicationLocationConfig& GetLocation() const;

    void SetNextTargetId(ui64 value);
    ui64 GetNextTargetId() const;

    TSchemaSyncState& GetSchemaSync();
    const TSchemaSyncState& GetSchemaSync() const;

    bool IsCredentialsReady() const;

    struct TBootstrap {
        EBootstrapPhase Phase = EBootstrapPhase::None;
        TString Id;
        ui32 Attempt = 0;
        TString Prefix;
        ui64 ExportId = 0;
        ui64 ImportId = 0;
        bool Released = false; // ExportId and ImportId are cancelled and forgotten
        EBootstrapPhase CreatePending = EBootstrapPhase::None; // set by Complete() while a create had no id
        std::optional<TString> ImportOwner; // persisted before the import create is sent; unknown on old rows

        // The phase whose create may have been accepted without its id being persisted.
        EBootstrapPhase OutstandingCreate() const;
        // Ends the bootstrap, keeping what an outstanding create still owes.
        void Complete();
        // A retry re-issues an unreleased create of this attempt with the same uid instead of starting a new one.
        bool ResumesOnRetry() const;
        // Applies a finished release of these ids; an error keeps the obligation, so the release runs again.
        bool ApplyRelease(ui64 exportId, ui64 importId, bool failed);
    };

    const TBootstrap& GetBootstrap() const;
    TBootstrap& MutableBootstrap();
    bool IsAutoImport() const;
    const TActorId& GetBootstrapper() const;
    void ResetBootstrapper(const TActorContext& ctx);
    const TActorId& GetBootstrapReleaser() const;
    void ResetBootstrapReleaser();
    // Drains the bootstrapper; what it started is released from the persisted ids afterwards.
    void EndBootstrap(const TActorContext& ctx);
    // FORCE: stops the bootstrapper at once (drains a local import create) and restarts the release.
    void AbandonBootstrap(const TActorContext& ctx);
    // FORCE issues the bootstrap's cancels but does not wait for them.
    void SetDropSourceCleanupAbandon(bool value);
    void UpdateSecret(const TString& secretValue);
    bool IsExpectedSecretResolver(const TActorId& actorId, ui64 cookie) const;

    void UpdateResourceId(const TString& value);
    bool IsExpectedResourceIdResolver(const TActorId& actorId) const;

    const TString& GetDatabase() const;

    bool CheckAlterDone() const;

    // Schema sync rounds: one poller at a time, started by Progress when due.
    bool IsExpectedSchemaPoller(const TActorId& actorId, ui64 roundId) const;
    void FinishSchemaRound(TMonotonic now, bool success);
    // A round succeeded on the current source connection: source streams may be created through it.
    void SetSourceVerified();
    void RevokeSourceVerified(); // another source answered: no source stream is created until a round passes again
    bool IsSourceVerified() const;
    void SetSourceCheckFailed(); // a round failed on the current source connection: DONE cancels the creates
    bool IsSourceCheckFailed() const;
    // A deferred alter can bump the revision without ResetCredentials: forget its poller and rerun the round.
    bool DropStaleSchemaPoller(const TActorId& actorId, ui64 roundId);
    void RequestSchemaRound();
    void OnSchemaRoundTimer();
    void DisableSchemaSync();
    // Restarts the report of a fallback to SchemeShard: idempotent, nothing persisted.
    void ReportSchemaSyncFallback(const TActorContext& ctx);
    // A target that joined late stays out of the replication's lag until it reports one.
    void MarkLateTarget(ui64 id);
    void SetVersionCoversScope(bool value);
    // A walk left work for the next one (a partition increase waits for its destination): walk on the next poll.
    void SetSchemaWalkAgain(bool value);
    // Table targets whose own removal or an index's removal failed.
    THashSet<ui64> CollectFailedRemovalTables() const;
    // A catalog target whose worker failed waits, workers stopped, for a round to decide.
    void HoldTarget(ui64 id, const TString& error);
    bool IsTargetHeld(ui64 id) const;
    const TString* GetHeldError(ui64 id) const;
    void MarkInitialSyncDone(ui64 id);
    bool IsInitialSyncDone(ui64 id) const;
    void SetScanCheckCursor(ui64 id); // in memory: after a restart checks start from the first target
    bool HasHeldTargets() const;
    bool ScheduleHeldRecheck(); // false while one is pending
    void OnHeldRecheck();
    // A round can confirm a hold only if its poller started after the hold.
    bool CanConfirmHold(ui64 id, ui64 roundId) const;
    std::optional<TString> ReleaseHeldTarget(ui64 id);

    void SetDropOp(const TActorId& sender, const std::pair<ui64, ui32>& opId);
    const std::optional<TDropOp>& GetDropOp() const;

private:
    class TImpl;
    std::shared_ptr<TImpl> Impl;
    std::optional<TDropOp> DropOp;

}; // TReplication

bool IsTopicTarget(TReplication::ETargetKind kind);

// Whether the replication takes over its destination tables as they are: they already exist and
// already hold the data, so the controller demotes them in place instead of creating anything.
bool IsSwitchover(const NKikimrReplication::TReplicationConfig& config);

// Whether the set of tables follows the source. Decided at CREATE and never changed.
bool IsSchemaSync(const NKikimrReplication::TReplicationConfig& config);
bool FailsReplicationOnObjectError();

// The state a replication is created in. One without an initial scan waits paused until its
// destination tables have been filled and handed over; a switchover has nothing to wait for,
// because its tables already hold the data, so it starts working once they are demoted.
TReplication::EState InitialReplicationState(const NKikimrReplication::TReplicationConfig& config);

}
