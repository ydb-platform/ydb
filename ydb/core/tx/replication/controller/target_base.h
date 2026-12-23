#pragma once

#include "lag_provider.h"
#include "replication.h"

namespace NKikimr::NReplication::NController {

class ITargetBaseStats: public TReplication::ITargetStats {
protected:
    virtual bool UpdateWithSingleStatsItem(ui64 workerId, ui64 key, i64 value) = 0;
    virtual void RemoveWorker(ui64 workerId) = 0;
};

class TTargetBase
    : public TReplication::ITarget
    , public TLagProvider
{
protected:
    using ETargetKind = TReplication::ETargetKind;
    using EDstState = TReplication::EDstState;
    using EStreamState = TReplication::EStreamState;
    struct TWorker: public TItemWithLag {};

    inline TReplication* GetReplication() const {
        return Replication;
    }

    virtual IActor* MakeDstCreator(const TActorContext& ctx, bool probeOnly) const;

    bool HasWorkers() const override;
    bool HasWorker(ui64 id) const;
    void RemoveWorkers(const TActorContext& ctx);
    const NKikimrReplication::TReplicationLocationConfig& GetLocation() const;

public:
    struct TConfigBase: public IConfig {
        using TPtr = std::shared_ptr<TConfigBase>;

        TConfigBase(ETargetKind kind, const TString& srcPath, const TString& dstPath);

        ETargetKind GetKind() const override;
        const TString& GetSrcPath() const override;
        const TString& GetDstPath() const override;
        bool GetSrcIsImpl() const override;

    private:
        const ETargetKind Kind;
        const TString SrcPath;
        const TString DstPath;
    };

    explicit TTargetBase(TReplication* replication, ETargetKind kind,
        ui64 id, const IConfig::TPtr& config);

    ui64 GetId() const override;
    ETargetKind GetKind() const override;
    bool IsIndexBuild() const override { return IndexBuild; }
    void SetIndexBuild(bool value) override { IndexBuild = value; }

    const IConfig::TPtr& GetConfig() const override;
    const TString& GetSrcPath() const override;
    const TString& GetDstPath() const override;

    EDstState GetDstState() const override;
    void SetDstState(const EDstState value) override;

    bool HasDstCreator() const override;
    bool IsExpectedDstCreator(const TActorId& actorId) const override;
    bool IsExpectedDstAlterer(const TActorId& actorId) const override;
    bool IsExpectedWorkerRegistrar(const TActorId& actorId) const override;

    const TPathId& GetDstPathId() const override;
    void SetDstPathId(const TPathId& value) override;

    const TString& GetStreamName() const override;
    void SetStreamName(const TString& value) override;
    const TString& GetStreamConsumerName() const override;
    void SetStreamConsumerName(const TString& value) override;

    EStreamState GetStreamState() const override;
    void SetStreamState(EStreamState value) override;
    const TReplication::TFinalScanProgress* GetFinalScanProgress(ui64 revision) const override;
    void SetFinalScanProgress(ui64 revision, const TReplication::TFinalScanProgress& value) override;

    std::optional<bool> GetStreamSchemaChanges() const override;
    void SetStreamSchemaChanges(bool value) override;

    bool HasCredentialRecoveryError() const override;
    const TString& GetIssue() const override;
    void SetIssue(const TString& value) override;

    const TVector<TString>& GetNotReplicatedIndexes() const override;
    void SetNotReplicatedIndexes(const TVector<TString>& value) override;

    void AddWorker(ui64 id) override;
    void RemoveWorker(ui64 id) override;
    TVector<ui64> GetWorkers() const override;
    void UpdateLag(ui64 workerId, TDuration lag) override;
    void InvalidateLag(ui64 workerId) override;
    const std::optional<TDuration> GetLag() const override;

    void Progress(const TActorContext& ctx) override;
    void Shutdown(const TActorContext& ctx) override;
    void ResetWorkerRegistar() override;
    void MarkWorkerRunRejected() override { WorkerRunRejected = true; }
    bool IsWorkerRunRejected() const override { return WorkerRunRejected; }
    void Reset(TActorId& actorId);

    void UpdateConfig(const NKikimrReplication::TReplicationConfig&) override;

    TString GetSrcIndexPath() const override;

    bool HasOwnershipMark() const override { return true; }
    bool RunsWorkers() const override { return true; }
    bool CreatesDstWhilePaused() const override { return true; }
    bool CleansDstBeforeStream() const override { return false; }

private:
    bool ShouldWaitForCdcBeforeAlter() const;

    TReplication* const Replication;
    const ETargetKind Kind;
    const ui64 Id;

    EDstState DstState = EDstState::Creating;
    TPathId DstPathId;
    TString StreamName;
    TString StreamConsumerName;
    EStreamState StreamState = EStreamState::Ready;
    std::optional<std::pair<ui64, TReplication::TFinalScanProgress>> FinalScanProgress;
    std::optional<bool> StreamSchemaChanges;
    TString Issue;
    TVector<TString> NotReplicatedIndexes;
    bool IndexBuild = false;

    TActorId DstCreator;
    TActorId DstAlterer;
    TActorId DstRemover;
    TActorId WorkerRegistar;
    TActorId WorkerRegistarProxy;
    bool WorkerRunRejected = false;
    THashMap<ui64, TWorker> Workers;
    bool PendingRemoveWorkers = false;

protected:
    IConfig::TPtr Config;

}; // TTargetBase

}
