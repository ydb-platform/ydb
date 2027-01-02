#include "impl.h"
#include "config.h"

#include <ydb/core/base/nameservice.h>
#include <ydb/core/base/tabletid.h>
#include <ydb/core/util/format.h>
#include <ydb/core/blobstorage/base/storage_pool_pile_override.h>
#include <ydb/core/blobstorage/base/utility.h>

#define YDB_LOG_THIS_FILE_COMPONENT BS_CONTROLLER

namespace NKikimr::NBsController {

class TBlobStorageController::TTxCheckUnsynced : public TTransactionBase<TBlobStorageController> {
    NKikimrBlobStorage::TStorageConfig Config;
    std::optional<TConfigState> State;
    THashSet<TBridgePileId> SyncedPiles;

    THashSet<TNodeId> GetRetiredStaticNodes() const {
        THashSet<TNodeId> result;
        if (!Self->SelfManagementEnabled || !Self->BridgeInfo || Self->BridgeInfo->StaticNodeIdToPile.empty() ||
                !Self->StorageConfig || Self->StorageConfig->GetGeneration() != Config.GetGeneration()) {
            return result;
        }
        const auto& dyn = AppData()->DynamicNameserviceConfig;
        const ui32 maxStatic = dyn ? dyn->MaxStaticNodeId : Max<ui32>();
        for (const auto& [nodeId, node] : Self->Nodes) {
            if (nodeId && nodeId <= maxStatic && !node.ConnectedServerId && !node.Registered &&
                    !Self->BridgeInfo->GetPileForNode(nodeId)) {
                result.insert(nodeId);
            }
        }
        return result;
    }

public:
    TTxCheckUnsynced(TBlobStorageController *controller, const NKikimrBlobStorage::TStorageConfig& config)
        : TTransactionBase(controller)
        , Config(config)
    {}

    TTxType GetTxType() const override { return NBlobStorageController::TXTYPE_CHECK_UNSYNCED; }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        State.emplace(*Self, Self->HostRecords, TActivationContext::Now(), TActivationContext::Monotonic());

        Y_ABORT_UNLESS(Config.HasClusterStateDetails());
        // Schema::Node survives removal of the hosts of a pile. Compute the exceptions once per reset,
        // using the membership at entry, not at promotion: a host removed later may have missed a write.
        std::optional<THashSet<TNodeId>> retiredNodes;
        const TBridgePileId pendingOperationPileId = Self->GetPendingOperationPileId();
        for (const auto& pss : Config.GetClusterStateDetails().GetPileSyncState()) {
            if (!pss.GetUnsyncedBSC()) {
                continue;
            }
            const auto unsyncedBridgePileId = TBridgePileId::FromProto(&pss, &std::decay_t<decltype(pss)>::GetBridgePileId);
            if (unsyncedBridgePileId == pendingOperationPileId) {
                continue; // groups don't have all their parts in this pile yet
            }
            const auto members = Self->BackupPileConfigs.find(unsyncedBridgePileId);
            bool somethingUnsynced = members != Self->BackupPileConfigs.end() && !members->second.AllReady();

            // find all bridged groups and check their sync states
            State->Groups.ForEach([&](TGroupId groupId, const TGroupInfo& groupInfo) {
                if (!groupInfo.BridgeGroupInfo) {
                    return; // this is not a bridge proxy group
                }
                const auto& groupState = groupInfo.BridgeGroupInfo->GetBridgeGroupState();
                if (!NBridge::GetGroupPile(groupState, unsyncedBridgePileId)) {
                    return;
                } else if (NBridge::GetAuthorityPileId(groupState) == unsyncedBridgePileId) {
                    return; // nothing is written to the group without this part, it is the one to sync others from
                } else if (const auto it = State->StoragePools.Get().find(groupInfo.StoragePoolId);
                        it != State->StoragePools.Get().end() &&
                        groupInfo.IsBridgePartDropped(unsyncedBridgePileId, it->second.BridgeMode)) {
                    return; // the part is going away, there is nothing to sync
                }
                if (const auto *part = NBridge::GetGroupPile(groupState, unsyncedBridgePileId)) {
                    const auto targetGroupId = TGroupId::FromProto(part, &NKikimrBridge::TGroupState::TPile::GetGroupId);
                    if (part->GetBecameUnsyncedGeneration() < pss.GetBecameUnsyncedGeneration()) {
                        // BSC rewrites the rows of every group obtained for update, so only the ones being reset are
                        TGroupInfo *info = State->Groups.FindForUpdate(groupId);
                        auto *state = info->BridgeGroupInfo->MutableBridgeGroupState();
                        auto *pile = NBridge::GetGroupPile(state, unsyncedBridgePileId);
                        somethingUnsynced = true; // whatever the stage has been, the part is to be synced again
                        const auto pileState = Config.GetClusterState().GetPerPileState(
                            unsyncedBridgePileId.GetPileIndex());
                        const bool promotion = pileState == NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_2 &&
                            pss.GetFromHotStandby();
                        if (pileState == NKikimrBridge::TClusterState::HOT_STANDBY || promotion) {
                            // The stage means nothing to the writers while the pile is in standby. When it is promoted,
                            // the writers taking it into data quorum before knowing this reset send it every write,
                            // instead of skipping it, as they would at the initial stage.
                            pile->SetStage(NKikimrBridge::TGroupState::WRITE_KEEP_BARRIER_DONOTKEEP_DATA);
                        } else {
                            pile->ClearStage(); // initial stage
                        }
                        pile->SetBecameUnsyncedGeneration(pss.GetBecameUnsyncedGeneration());
                        State->GroupContentChanged.insert(groupId);

                        // create entry for syncer, 'cause we want one now
                        const auto [it, inserted] = Self->TargetGroupToSyncerState.try_emplace(targetGroupId, groupId,
                            targetGroupId);
                        if (inserted || Self->VerticalSyncTargets.erase(targetGroupId)) {
                            Self->EnqueueSyncer(it->second);
                        }
                        auto& syncerState = it->second;
                        if (!promotion) {
                            // A fresh standby needs a full scan. Promotion keeps the misses since the last scan.
                            syncerState.StandbyDirty = EStandbyDirty::Data;
                            syncerState.StandbyWritersUnknown = false;
                            syncerState.StandbyRetiredNodes.clear();
                            syncerState.StandbyLeaseCutoff = pileState == NKikimrBridge::TClusterState::HOT_STANDBY
                                ? Self->StandbyLeaseSerial : 0;
                            if (pileState == NKikimrBridge::TClusterState::HOT_STANDBY) {
                                if (!retiredNodes) {
                                    retiredNodes = GetRetiredStaticNodes();
                                }
                                syncerState.StandbyRetiredNodes = *retiredNodes;
                            }
                        }
                        syncerState.StandbySealId = 0;
                        syncerState.StandbySealDone = false;
                        syncerState.StandbySealPendingNodes.clear();
                        syncerState.StandbySealSentNodes.clear();
                        syncerState.StandbySealFlushSentNodes.clear();
                        syncerState.StandbySealFlushing = false;
                        syncerState.StandbySealExcludedNodes.clear();
                    }
                    if (part->GetStage() != NKikimrBridge::TGroupState::SYNCED) {
                        somethingUnsynced = true;
                    }
                }
            });

            // if there were no unsynced groups remaining, then signal to the NW
            if (!somethingUnsynced) {
                SyncedPiles.insert(unsyncedBridgePileId);
            }
        }

        Self->ValidateAndCommitConfigUpdate(State, TConfigTxFlags::SuppressAll(), txc);

        return true;
    }

    void Complete(const TActorContext&) override {
        if (State) {
            State->ApplyConfigUpdates();
        }

        Self->NotifyBridgeSyncFinishedErrors = false;
        Self->NumPendingBridgeSyncFinishedResponses = SyncedPiles.size();

        for (TBridgePileId bridgePileId : SyncedPiles) {
            NKikimrBlobStorage::TEvNodeConfigInvokeOnRoot request;
            auto *cmd = request.MutableNotifyBridgeSyncFinished();
            cmd->SetGeneration(Config.GetClusterState().GetGeneration());
            bridgePileId.CopyToProto(cmd, &std::decay_t<decltype(*cmd)>::SetBridgePileId);
            cmd->SetBSC(true);

            Self->InvokeOnRoot(std::move(request), [self = Self](NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult& result) {
                if (result.GetStatus() != NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK) {
                    self->NotifyBridgeSyncFinishedErrors = true;
                }
                Y_ABORT_UNLESS(self->NumPendingBridgeSyncFinishedResponses);
                if (!--self->NumPendingBridgeSyncFinishedResponses) {
                    self->OnUnsyncedBridgePilesStepDone(self->NotifyBridgeSyncFinishedErrors);
                }
            });
        }

        if (SyncedPiles.empty()) {
            Self->OnUnsyncedBridgePilesStepDone(false);
        }

        Self->ScheduleSyncers();
    }
};

class TBlobStorageController::TTxUpdateBridgeGroupInfo : public TTransactionBase<TBlobStorageController> {
    const TGroupId GroupId;
    const ui32 GroupGeneration;
    NKikimrBlobStorage::TGroupInfo BridgeGroupInfo;
    const TGroupId TargetGroupId;
    std::optional<TConfigState> State;
    bool StageChanged = false;

public:
    TTxUpdateBridgeGroupInfo(TBlobStorageController *controller, TGroupId groupId, ui32 groupGeneration,
            NKikimrBlobStorage::TGroupInfo&& bridgeGroupInfo, TGroupId targetGroupId)
        : TTransactionBase(controller)
        , GroupId(groupId)
        , GroupGeneration(groupGeneration)
        , BridgeGroupInfo(std::move(bridgeGroupInfo))
        , TargetGroupId(targetGroupId)
    {}

    TTxType GetTxType() const override { return NBlobStorageController::TXTYPE_UPDATE_BRIDGE_GROUP_INFO; }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        State.emplace(*Self, Self->HostRecords, TActivationContext::Now(), TActivationContext::Monotonic());

        if (TGroupInfo *group = State->Groups.FindForUpdate(GroupId); group && group->Generation == GroupGeneration) {
            Y_ABORT_UNLESS(group->BridgeGroupInfo);
            group->BridgeGroupInfo->Swap(&BridgeGroupInfo);
            State->GroupContentChanged.insert(GroupId);
            StageChanged = true;
        }

        Self->ValidateAndCommitConfigUpdate(State, TConfigTxFlags::SuppressAll(), txc);

        return true;
    }

    void Complete(const TActorContext&) override {
        if (State) {
            State->ApplyConfigUpdates();
        }

        // target group may have stopped being a pile while this transaction was in flight (e.g. the bridged group was
        // decommitted), then there is nothing to sync anymore
        const auto it = Self->TargetGroupToSyncerState.find(TargetGroupId);
        if (it != Self->TargetGroupToSyncerState.end()) {
            TSyncerState& syncerState = it->second;
            Y_ABORT_UNLESS(syncerState.InCommit);
            syncerState.InCommit = false;
            Self->EnqueueSyncer(syncerState, StageChanged && State);
            if (TGroupInfo *group = Self->FindGroup(syncerState.BridgeProxyGroupId); group && group->BridgeGroupInfo) {
                if (const auto *pile = NBridge::FindGroupPileByGroupId(group->BridgeGroupInfo->GetBridgeGroupState(),
                        TargetGroupId); pile && pile->GetStage() == NKikimrBridge::TGroupState::SYNCED) {
                    for (TNodeId nodeId : syncerState.NodeIds | std::views::keys) {
                        const size_t numErased = Self->NodeToSyncerState.erase({nodeId, &syncerState});
                        Self->BridgeSyncNodeRatesDirty = true;
                        Y_ABORT_UNLESS(numErased == 1);
                    }
                    Self->VerticalSyncTargets.erase(TargetGroupId);
                    Self->TargetGroupToSyncerState.erase(it);
                    // a target finishing any other stage can't make its pile synced
                    Self->CheckUnsyncedBridgePiles();
                }
            }
        }

        Self->ScheduleSyncers();
    }
};

class TBlobStorageController::TTxUpdateBridgeSyncState : public TTransactionBase<TBlobStorageController> {
public:
    struct TChangeStage {
        NKikimrBridge::TGroupState::EStage NewStage = {};
        std::optional<ui64> EstimatedBytesToCopy; // kept for the new stage, see TBridgeSyncState
        ui64 EstimateRound = 0;
    };

    struct TRegisterError {
        NKikimrBridge::TGroupState::EStage Stage;
        TString Error;
    };

    struct TGroupStateUpdate {
        TGroupId TargetGroupId;
        std::variant<TChangeStage, TRegisterError> Operation;
    };

private:
    std::vector<TGroupStateUpdate> Updates;
    TInstant Timestamp;

public:
    TTxUpdateBridgeSyncState(TBlobStorageController *controller, std::vector<TGroupStateUpdate>&& updates,
            TInstant timestamp)
        : TTransactionBase(controller)
        , Updates(std::move(updates))
        , Timestamp(timestamp)
    {}

    TTxType GetTxType() const override { return NBlobStorageController::TXTYPE_UPDATE_BRIDGE_SYNC_STATE; }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        NIceDb::TNiceDb db(txc.DB);
        auto table = db.Table<Schema::BridgeSyncState>();
        for (auto& update : Updates) {
            auto row = table.Key(update.TargetGroupId.GetRawId());
            std::visit(TOverloaded{
                [&](TChangeStage& change) {
                    // when the sync stage gets changed, we forget about any errors that happened before
                    row.Delete();
                    Self->BridgeSyncState.erase(update.TargetGroupId);
                    if (change.EstimatedBytesToCopy) {
                        Self->BridgeSyncState[update.TargetGroupId] = {
                            .Stage = change.NewStage,
                            .EstimatedBytesToCopy = change.EstimatedBytesToCopy,
                            .EstimateRound = change.EstimateRound,
                        };
                        row.Update(
                            NIceDb::TUpdate<Schema::BridgeSyncState::Stage>(change.NewStage),
                            NIceDb::TUpdate<Schema::BridgeSyncState::EstimatedBytesToCopy>(*change.EstimatedBytesToCopy),
                            NIceDb::TUpdate<Schema::BridgeSyncState::EstimateRound>(change.EstimateRound)
                        );
                    }
                },
                [&](TRegisterError& error) {
                    auto& item = Self->BridgeSyncState[update.TargetGroupId];

                    if (item.Stage != error.Stage) {
                        // A legacy row may still hold an estimate that was ignored when loading it.
                        item.EstimatedBytesToCopy.reset();
                        item.EstimateRound = 0;
                        row.UpdateToNull<Schema::BridgeSyncState::EstimatedBytesToCopy, Schema::BridgeSyncState::EstimateRound>();
                    }
                    item.Stage = error.Stage;
                    item.LastError = std::move(error.Error);
                    item.LastErrorTimestamp = Timestamp;

                    if (item.FirstErrorTimestamp == TInstant()) {
                        item.FirstErrorTimestamp = Timestamp;
                        row.Update<Schema::BridgeSyncState::FirstErrorTimestamp>(Timestamp);
                    }

                    ++item.ErrorCount;

                    row.Update(
                        NIceDb::TUpdate<Schema::BridgeSyncState::Stage>(item.Stage),
                        NIceDb::TUpdate<Schema::BridgeSyncState::LastError>(item.LastError),
                        NIceDb::TUpdate<Schema::BridgeSyncState::LastErrorTimestamp>(item.LastErrorTimestamp),
                        NIceDb::TUpdate<Schema::BridgeSyncState::ErrorCount>(item.ErrorCount)
                    );
                }
            }, update.Operation);
            Self->SysViewChangedGroups.insert(update.TargetGroupId);
        }
        return true;
    }

    void Complete(const TActorContext&) override {
    }
};

class TBlobStorageController::TTxConvertToBridge : public TTransactionBase<TBlobStorageController> {
    std::optional<TConfigState> State;
    bool Finished = false;
    bool Failed = false;
    ui64 ConversionId = 0; // the one distconf has started, so that it can tell late notification of another one

public:
    TTxConvertToBridge(TBlobStorageController *controller)
        : TTransactionBase(controller)
    {}

    TTxType GetTxType() const override { return NBlobStorageController::TXTYPE_CONVERT_TO_BRIDGE; }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        // Keep pools ordinary until their mirror-3-dc groups can switch without losing state management.
        for (const auto& [groupId, group] : Self->GroupMap) {
            if ((group->IsBridgeConversionCandidate() || (group->BlocksBridgeConversion() &&
                    !group->BridgeProxyGroupId && !group->BridgePileId)) &&
                    !Self->StoragePools.at(group->StoragePoolId).BackupPileName &&
                    group->NeedsMirror3dcRecoveryBeforeBridgeConversion()) {
                YDB_LOG_INFO("Waiting for mirror-3-dc group recovery before bridge conversion",
                    {"marker", "BSCBR24"},
                    {"groupId", groupId});
                Failed = true; // retry even if the group disappears without an update notification
                return true;
            }
        }

        State.emplace(*Self, Self->HostRecords, TActivationContext::Now(), TActivationContext::Monotonic());
        ConversionId = Self->StorageConfig->GetClusterStateDetails().GetBscConversionId();

        // new groups are created bridged from now on
        auto needsBridgeMode = [](const TStoragePoolInfo& pool) { return !pool.BridgeMode && !pool.DDisk && !pool.BackupPileName; };
        if (std::ranges::any_of(State->StoragePools.Get() | std::views::values, needsBridgeMode)) {
            for (auto& pool : State->StoragePools.Unshare() | std::views::values) {
                if (needsBridgeMode(pool)) {
                    pool.BridgeMode = true;
                }
            }
        }

        // turn existing physical groups into inline piles
        bool blocked = false;
        State->Groups.ForEach([&](TGroupId groupId, const TGroupInfo& groupInfo) {
            if (State->StoragePools.Get().at(groupInfo.StoragePoolId).BackupPileName) {
                return;
            }
            if (groupInfo.IsBridgeConversionCandidate()) {
                State->Groups.FindForUpdate(groupId)->MakeInlinePile(NBridge::GetInlinePileId());
                State->GroupContentChanged.insert(groupId);
            } else if (groupInfo.BlocksBridgeConversion()) {
                blocked = true;
            }
        });

        if (auto error = Self->ValidateAndCommitConfigUpdate(State, TConfigTxFlags::SuppressAll(), txc)) {
            YDB_LOG_ERROR("Failed to commit bridge conversion",
                {"marker", "BSCBR14"},
                {"error", *error});
            Failed = true;
        } else {
            Finished = !blocked;
        }

        return true;
    }

    void Complete(const TActorContext&) override {
        if (State) {
            State->ApplyConfigUpdates();
        }

        YDB_LOG_INFO("Bridge conversion step complete",
            {"marker", "BSCBR15"},
            {"finished", Finished});

        if (!Finished) {
            Self->OnBridgeConversionStepDone(Failed);
            return;
        }

        NKikimrBlobStorage::TEvNodeConfigInvokeOnRoot request;
        request.MutableNotifyBscConversionFinished()->SetBscConversionId(ConversionId);
        Self->InvokeOnRoot(std::move(request), [self = Self](NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult& result) {
            const bool failed = result.GetStatus() != NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK;
            if (failed) {
                YDB_LOG_WARN("Failed to notify distconf about finished bridge conversion",
                    {"marker", "BSCBR16"},
                    {"result", result});
            }
            self->OnBridgeConversionStepDone(failed);
        });
    }
};

bool TBlobStorageController::StartRetriableStep(TRetriableStep& step) {
    if (step.Running) {
        step.Recheck = true;
        return false;
    }
    step.Running = true;
    step.Recheck = false;
    return true;
}

bool TBlobStorageController::FinishRetriableStep(TRetriableStep& step, bool failed) {
    Y_ABORT_UNLESS(step.Running);
    step.Running = false;
    if (step.Recheck) {
        return true;
    } else if (failed) {
        // nothing else may trigger the check on a quiet cluster, so repeat the whole step (not just the notification, as
        // the conditions might have changed meanwhile) after a while
        if (!step.RetryScheduled) {
            step.RetryScheduled = true;
            TActivationContext::Schedule(step.RetryBackoff.Next(), new IEventHandle(step.RetryEventType, 0, SelfId(),
                {}, nullptr, 0));
        }
    } else {
        step.RetryBackoff.Reset();
    }
    return false;
}

void TBlobStorageController::OnRetriableStepRetry(TRetriableStep& step) {
    Y_ABORT_UNLESS(step.RetryScheduled);
    step.RetryScheduled = false;
}

void TBlobStorageController::CheckBridgeConversion() {
    if (Loaded && StorageConfig && StorageConfig->GetClusterStateDetails().GetBscConversionPending() &&
            StartRetriableStep(BridgeConversionStep)) {
        Execute(std::make_unique<TTxConvertToBridge>(this));
    }
}

void TBlobStorageController::OnBridgeConversionStepDone(bool failed) {
    if (FinishRetriableStep(BridgeConversionStep, failed)) {
        CheckBridgeConversion();
    }
}

void TBlobStorageController::HandleRetryBridgeConversion() {
    OnRetriableStepRetry(BridgeConversionStep);
    CheckBridgeConversion();
}

// BSC part of the pending pile operation, or its validation when Response is set: the changes are rolled back then, and
// the response is sent instead of notifying distconf
class TBlobStorageController::TTxBridgePileOperation : public TTransactionBase<TBlobStorageController> {
protected:
    using TOperation = NKikimrBridge::TClusterStateDetails::TPendingPileOperation;

    const TBridgePileId PileId;
    const TOperation::EKind Kind;
    const ui64 OperationId;
    // the storage config being proposed, if the validation has to take it into account
    const std::optional<NKikimrBlobStorage::TStorageConfig> ProposedStorageConfig;
    std::unique_ptr<IEventHandle> Response;
    std::optional<TConfigState> State;
    size_t NumGroups = 0;
    std::optional<TString> Error;

public:
    TTxBridgePileOperation(TBlobStorageController *controller, TBridgePileId pileId, TOperation::EKind kind,
            ui64 operationId, std::optional<NKikimrBlobStorage::TStorageConfig>&& proposedStorageConfig,
            std::unique_ptr<IEventHandle> response)
        : TTransactionBase(controller)
        , PileId(pileId)
        , Kind(kind)
        , OperationId(operationId)
        , ProposedStorageConfig(std::move(proposedStorageConfig))
        , Response(std::move(response))
    {}

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        State.emplace(*Self, Self->HostRecords, TActivationContext::Now(), TActivationContext::Monotonic(),
            ProposedStorageConfig ? &*ProposedStorageConfig : nullptr);
        if (ProposedStorageConfig) {
            // The operation is validated the way it is going to run: BSC gets the pending operation with the
            // StorageConfig, and adopts its storage pool pile overrides first. They may differ from the ones followed now
            // (distconf may have committed them already, with BSC not notified yet).
            State->PileOverrideRules = Self->GetPileOverrideRulesWith(*ProposedStorageConfig);
        }

        try {
            NumGroups = DoStep(*State);
        } catch (const TExError& ex) {
            Error = ex.what();
            Self->RollbackConfigUpdate(State);
            return true;
        }

        Error = Self->ValidateAndCommitConfigUpdate(State, TConfigTxFlags::SuppressAll(), txc, nullptr,
            /*dryRun=*/ static_cast<bool>(Response));

        if (!Error && !Response && Kind == TOperation::ADD) {
            Self->BridgePileAddedOperationId = OperationId;
        }

        return true;
    }

    void Complete(const TActorContext&) override {
        if (State) {
            State->ApplyConfigUpdates();
        }

        YDB_LOG(Error ? PRI_ERROR : PRI_INFO, "Bridge pile operation step complete",
            {"marker", "BSCBR17"},
            {"kind", TOperation::EKind_Name(Kind)},
            {"dryRun", static_cast<bool>(Response)},
            {"pileId", PileId},
            {"operationId", OperationId},
            {"numGroups", NumGroups},
            {"error", Error.value_or("")});

        if (Response) {
            auto& record = Response->Get<TEvBlobStorage::TEvControllerDistconfResponse>()->Record;
            if (Error) {
                record.SetStatus(NKikimrBlobStorage::TEvControllerDistconfResponse::Error);
                record.SetErrorReason(*Error);
            }
            TActivationContext::Send(Response.release());
            return;
        }

        if (!Error) {
            OnCommitted();
        }
        Self->OnBridgePileOperationStepDone(PileId, Kind, OperationId, std::move(Error));
    }

protected:
    // make the changes in the state; returns the number of bridged groups changed, throws TExError on failure
    virtual size_t DoStep(TConfigState& state) = 0;

    // called when the changes are committed (and not when they are validated only)
    virtual void OnCommitted() {}
};

class TBlobStorageController::TTxAddBridgePile : public TTxBridgePileOperation {
    const ui64 BecameUnsyncedGeneration;
    std::vector<std::tuple<TGroupId, TGroupId>> Added;

public:
    TTxAddBridgePile(TBlobStorageController *controller, TBridgePileId pileId, ui64 operationId,
            ui64 becameUnsyncedGeneration)
        : TTxBridgePileOperation(controller, pileId, TOperation::ADD, operationId, std::nullopt, nullptr)
        , BecameUnsyncedGeneration(becameUnsyncedGeneration)
    {}

    // validate addition of the pile against the proposed storage config, which has static VDisks in the pile
    TTxAddBridgePile(TBlobStorageController *controller, TBridgePileId pileId,
            NKikimrBlobStorage::TStorageConfig&& proposedStorageConfig, std::unique_ptr<IEventHandle> response)
        : TTxBridgePileOperation(controller, pileId, TOperation::ADD, 0, std::move(proposedStorageConfig),
            std::move(response))
        , BecameUnsyncedGeneration(0)
    {}

    TTxType GetTxType() const override { return NBlobStorageController::TXTYPE_ADD_BRIDGE_PILE; }

private:
    size_t DoStep(TConfigState& state) override {
        Self->AddBridgePileGroups(state, PileId, BecameUnsyncedGeneration, &Added);
        return Added.size();
    }

    void OnCommitted() override {
        // new parts are unsynced from the very beginning, they get synced when the pile rejoins
        for (const auto& [bridgeProxyGroupId, targetGroupId] : Added) {
            const auto [it, inserted] = Self->TargetGroupToSyncerState.try_emplace(targetGroupId, bridgeProxyGroupId,
                targetGroupId);
            if (inserted) {
                Self->EnqueueSyncer(it->second);
            }
        }
    }
};

class TBlobStorageController::TTxRemoveBridgePile : public TTxBridgePileOperation {
public:
    TTxRemoveBridgePile(TBlobStorageController *controller, TBridgePileId pileId, ui64 operationId,
            std::unique_ptr<IEventHandle> response = nullptr)
        : TTxBridgePileOperation(controller, pileId, TOperation::REMOVE, operationId, std::nullopt, std::move(response))
    {}

    TTxType GetTxType() const override { return NBlobStorageController::TXTYPE_REMOVE_BRIDGE_PILE; }

private:
    size_t DoStep(TConfigState& state) override {
        return Self->RemoveBridgePileGroups(state, PileId);
    }
};

class TBlobStorageController::TTxBridgeRollback : public TTxBridgePileOperation {
public:
    TTxBridgeRollback(TBlobStorageController *controller, TBridgePileId pileId, ui64 operationId,
            std::unique_ptr<IEventHandle> response = nullptr)
        : TTxBridgePileOperation(controller, pileId, TOperation::ROLLBACK, operationId, std::nullopt, std::move(response))
    {}

    TTxType GetTxType() const override { return NBlobStorageController::TXTYPE_BRIDGE_ROLLBACK; }

private:
    size_t DoStep(TConfigState& state) override {
        return Self->RollbackBridgedGroups(state, PileId);
    }
};

ITransaction* TBlobStorageController::CreateTxValidateBridgeRollback(TBridgePileId pileId,
        std::unique_ptr<IEventHandle> response) {
    return new TTxBridgeRollback(this, pileId, 0, std::move(response));
}

size_t TBlobStorageController::RollbackBridgedGroups(TConfigState& state, TBridgePileId pileId) {
    if (!pileId || !BridgeInfo || std::ranges::count_if(BridgeInfo->Piles,
            [](const auto& pile) { return !pile.IsFreeSlot; }) != 1) {
        throw TExError() << "the cluster has to have the only pile to be rolled back";
    }

    // groups of the ordinary cluster follow the settings of their pools only, and Console keeps the base settings of the
    // pools it defines, so the groups allocated with other settings for the pile can't stay as they are
    const auto *bridgePile = BridgeInfo->FindPile(pileId);
    if (!bridgePile) {
        throw TExError() << "the pile is not known";
    } else if (const auto *rules = GetPileOverrideRules();
            (StorageConfig && HasStoragePoolPileOverrides(StorageConfig->GetBlobStorageConfig(), bridgePile->Name)) ||
            (rules && HasStoragePoolPileOverrides(*rules, bridgePile->Name))) { // neither set by config, nor followed
        throw TExError() << "storage pool pile overrides for the pile '" << bridgePile->Name << "' have to be removed"
            " first";
    }

    // the pools keep their settings
    for (auto& [id, pool] : state.StoragePools.Unshare()) {
        if (pool.BridgeMode) {
            pool.BridgeMode = false;
            pool.Generation = pool.Generation.GetOrElse(0) + 1;
        }
    }

    // every bridged group has to be the inline pile in the pile, holding all the data of the group (the same rules as
    // distconf has for static groups, see MakeStaticGroupsOrdinary)
    TStringBuilder unsupported;
    std::vector<TGroupId> groupIds;
    state.Groups.ForEach([&](TGroupId groupId, const TGroupInfo& group) {
        if (!group.BridgeGroupInfo && !group.BridgePileId && !group.BridgeProxyGroupId) {
            return; // ordinary group, it stays as it is
        }
        const NKikimrBridge::TGroupState::TPile *pile = group.BridgeGroupInfo
            ? NBridge::GetGroupPile(group.BridgeGroupInfo->GetBridgeGroupState(), pileId)
            : nullptr;
        std::optional<TString> reason;
        if (!group.IsInlinePile() || group.BridgePileId != pileId) {
            reason = "it is not the inline pile in the original pile";
        } else if (group.VDisksInGroup.empty()) {
            reason = "it has no VDisks";
        } else if (group.DecommitStatus != NKikimrBlobStorage::TGroupDecommitStatus::NONE) {
            reason = "it is being decommitted";
        } else if (!pile || pile->GetStage() != NKikimrBridge::TGroupState::SYNCED) {
            reason = "its part is not synced";
        } else if (const auto authority = NBridge::GetAuthorityPileId(group.BridgeGroupInfo->GetBridgeGroupState());
                authority && authority != pileId) {
            reason = "it relies on another pile";
        } else {
            size_t numParts = 0;
            NBridge::ForEachGroupPile(group.BridgeGroupInfo->GetBridgeGroupState(), [&](TBridgePileId,
                    const NKikimrBridge::TGroupState::TPile&) {
                ++numParts;
            });
            if (numParts != 1) {
                reason = "it has parts in other piles";
            }
        }
        if (reason) {
            unsupported << (unsupported.empty() ? "" : "; ") << "GroupId# " << groupId << ": " << *reason;
        } else {
            groupIds.push_back(groupId);
        }
    });
    if (!unsupported.empty()) {
        throw TExError() << "groups can't be made ordinary ones: " << unsupported;
    }
    for (const TGroupId groupId : groupIds) {
        TGroupInfo *group = state.Groups.FindForUpdate(groupId);
        Y_ABORT_UNLESS(group);
        // the group keeps its id, VDisks and data; its generation is bumped along with the content change, and the
        // syncer bookkeeping goes away with its pile (see CommitSyncerUpdates)
        group->BridgeGroupInfo.reset();
        group->BridgePileId = {};
        group->BridgeProxyGroupId.reset();
        state.GroupContentChanged.insert(groupId);
    }
    state.CheckConsistency();
    return groupIds.size();
}

ITransaction* TBlobStorageController::CreateTxValidateAddBridgePile(TBridgePileId pileId,
        NKikimrBlobStorage::TStorageConfig&& storageConfig, std::unique_ptr<IEventHandle> response) {
    return new TTxAddBridgePile(this, pileId, std::move(storageConfig), std::move(response));
}

ITransaction* TBlobStorageController::CreateTxValidateRemoveBridgePile(TBridgePileId pileId,
        std::unique_ptr<IEventHandle> response) {
    return new TTxRemoveBridgePile(this, pileId, 0, std::move(response));
}

void TBlobStorageController::DropBridgeGroupPart(TConfigState& state, TGroupId proxyGroupId, TBridgePileId pileId) {
    TGroupInfo *proxyGroup = state.Groups.FindForUpdate(proxyGroupId);
    Y_ABORT_UNLESS(proxyGroup && proxyGroup->BridgeGroupInfo);
    auto *groupState = proxyGroup->BridgeGroupInfo->MutableBridgeGroupState();
    const auto *pile = NBridge::GetGroupPile(*groupState, pileId);
    Y_ABORT_UNLESS(pile);
    const auto pileGroupId = TGroupId::FromProto(pile, &NKikimrBridge::TGroupState::TPile::GetGroupId);
    NBridge::RemoveGroupPile(groupState, pileId);
    if (pileGroupId == proxyGroupId) {
        // inline pile: the group keeps its id serving as bridge proxy group only, its VDisks go away
        for (const TVSlotInfo *vslot : proxyGroup->VDisksInGroup) {
            state.DestroyVSlot(vslot->VSlotId);
        }
        proxyGroup->VDisksInGroup.clear();
        proxyGroup->Topology = std::make_shared<TBlobStorageGroupInfo::TTopology>(proxyGroup->Topology->GType, 0, 0, 0);
        proxyGroup->BridgePileId = TBridgePileId();
        proxyGroup->BridgeProxyGroupId.reset();
    } else if (const TGroupInfo *pileGroup = state.Groups.Find(pileGroupId)) {
        // group entries are held by pointers, so deleting other groups keeps `proxyGroup` valid
        state.DeleteExistingGroupWithVSlots(*pileGroup);
    } else {
        Y_DEBUG_ABORT_S("pile group not found GroupId# " << proxyGroupId << " PileGroupId# " << pileGroupId);
    }
    state.GroupContentChanged.insert(proxyGroupId);
}

size_t TBlobStorageController::RemoveBridgePileGroups(TConfigState& state, TBridgePileId pileId) {
    const auto& bridgeInfo = state.BridgeInfo;
    Y_ABORT_UNLESS(bridgeInfo);

    // VDisks in the pile go away along with their data, so they have to belong to the parts of bridged groups
    state.VSlots.ForEach([&](const TVSlotId& vslotId, const TVSlotInfo& vslot) {
        if (vslot.IsBeingDeleted()) {
            return;
        } else if (const auto *pile = bridgeInfo->GetPileForNode(vslotId.NodeId); !pile || pile->BridgePileId != pileId) {
            return;
        } else if (const TGroupInfo *group = state.Groups.Find(vslot.GroupId); !group || (group->BridgePileId != pileId &&
                state.StoragePools.Get().at(group->StoragePoolId).GetBackupPile(bridgeInfo.get()) != pile)) {
            throw TExError() << "GroupId# " << vslot.GroupId << " has VDisks in the pile, but it is not a part of bridged"
                " group, its data would be lost";
        }
    });

    std::vector<TGroupId> proxyGroupIds;
    state.Groups.ForEach([&](TGroupId groupId, const TGroupInfo& group) {
        if (group.BridgeGroupInfo && NBridge::GetGroupPile(group.BridgeGroupInfo->GetBridgeGroupState(), pileId)) {
            if (NBridge::GetAuthorityPileId(group.BridgeGroupInfo->GetBridgeGroupState()) == pileId) {
                throw TExError() << "GroupId# " << groupId << " relies on its part in the pile solely, its data would"
                    " be lost";
            }
            proxyGroupIds.push_back(groupId);
        }
    });

    for (const TGroupId proxyGroupId : proxyGroupIds) {
        DropBridgeGroupPart(state, proxyGroupId, pileId);
    }

    // Removing exclusively owned infrastructure detaches its VSlots durably. The operator's desired capacity
    // stays in the now dormant pool so provision-pile can fit it again in a new incarnation.
    std::vector<TBoxStoragePoolId> backingPools;
    if (const auto* pile = bridgeInfo->FindPile(pileId); pile && !pile->IsFreeSlot && pile->Type == NKikimrBridge::BACKUP) {
        for (const auto& [id, pool] : state.StoragePools.Get()) {
            if (pool.BackupPileName == pile->Name) {
                backingPools.push_back(id);
            }
        }
    }
    for (const auto& id : backingPools) {
        auto& pool = state.StoragePools.Unshare().at(id);
        const ui32 desired = pool.NumGroups;
        std::vector<TGroupId> groups;
        const auto& index = state.StoragePoolGroups.Get();
        for (auto it = index.lower_bound({id, TGroupId::Zero()}); it != index.end() && it->first == id; ++it) {
            groups.push_back(it->second);
        }
        for (const auto groupId : groups) {
            state.DeleteExistingGroupWithVSlots(*state.Groups.Find(groupId));
        }
        pool.NumGroups = desired;
    }

    // nodes of the pile can't connect until it is added again, so nobody can tell how their drives are; INACTIVE set by
    // CMS sentinel when they went away would keep the static groups from getting their parts in the pile being added
    std::vector<TPDiskId> inactivePDiskIds;
    state.PDisks.ForEach([&](const TPDiskId& pdiskId, const TPDiskInfo& pdisk) {
        const auto *pile = bridgeInfo->GetPileForNode(pdiskId.NodeId);
        if (pile && pile->BridgePileId == pileId && pdisk.Status == NKikimrBlobStorage::EDriveStatus::INACTIVE) {
            inactivePDiskIds.push_back(pdiskId);
        }
    });
    for (const TPDiskId& pdiskId : inactivePDiskIds) {
        TPDiskInfo *pdisk = state.PDisks.FindForUpdate(pdiskId);
        pdisk->Status = NKikimrBlobStorage::EDriveStatus::ACTIVE;
        pdisk->StatusTimestamp = state.Timestamp;
        YDB_LOG_INFO("Drive of the removed pile gets ACTIVE status back",
            {"marker", "BSCBR19"},
            {"pileId", pileId},
            {"PDiskId", pdiskId});
    }

    state.CheckConsistency();
    return proxyGroupIds.size();
}

const NKikimrBridge::TClusterStateDetails::TPileSyncState *TBlobStorageController::FindPileSyncState(
        TBridgePileId pileId) const {
    if (StorageConfig) {
        for (const auto& pss : StorageConfig->GetClusterStateDetails().GetPileSyncState()) {
            if (TBridgePileId::FromProto(&pss, &NKikimrBridge::TClusterStateDetails::TPileSyncState::GetBridgePileId) ==
                    pileId) {
                return &pss;
            }
        }
    }
    return nullptr;
}

TBridgePileId TBlobStorageController::GetPendingOperationPileId() const {
    return StorageConfig ? NBridge::GetPendingPileOperationPileId(StorageConfig->GetClusterStateDetails()) : TBridgePileId();
}

bool TBlobStorageController::IsBridgePileBeingRemoved(TBridgePileId pileId) const {
    return pileId && GetPendingOperationPileId() == pileId && StorageConfig->GetClusterStateDetails()
        .GetPendingPileOperation().GetKind() == NKikimrBridge::TClusterStateDetails::TPendingPileOperation::REMOVE;
}

bool TBlobStorageController::IsBeingRolledBack() const {
    return StorageConfig && NBridge::IsRollbackPending(StorageConfig->GetClusterStateDetails());
}

bool TBlobStorageController::IsBridgePileAwaitingParts(TBridgePileId pileId) const {
    if (!pileId || GetPendingOperationPileId() != pileId) {
        return false;
    }
    const auto& op = StorageConfig->GetClusterStateDetails().GetPendingPileOperation();
    return op.GetKind() == NKikimrBridge::TClusterStateDetails::TPendingPileOperation::ADD &&
        op.GetOperationId() != BridgePileAddedOperationId;
}

void TBlobStorageController::CheckBridgePileOperation() {
    const TBridgePileId pileId = GetPendingOperationPileId();
    if (!Loaded || !pileId || !StartRetriableStep(BridgePileOperationStep)) {
        return;
    }

    const auto& details = StorageConfig->GetClusterStateDetails();
    const ui64 operationId = details.GetPendingPileOperation().GetOperationId();
    using TOperation = NKikimrBridge::TClusterStateDetails::TPendingPileOperation;
    switch (details.GetPendingPileOperation().GetKind()) {
        case TOperation::ADD: {
            ui64 becameUnsyncedGeneration = 0;
            for (const auto& pss : details.GetPileSyncState()) {
                if (TBridgePileId::FromProto(&pss, &NKikimrBridge::TClusterStateDetails::TPileSyncState::GetBridgePileId) ==
                        pileId) {
                    becameUnsyncedGeneration = pss.GetBecameUnsyncedGeneration();
                }
            }
            Y_DEBUG_ABORT_UNLESS(becameUnsyncedGeneration); // the pile being added is unsynced
            Execute(std::make_unique<TTxAddBridgePile>(this, pileId, operationId, becameUnsyncedGeneration));
            break;
        }

        case TOperation::REMOVE:
            Execute(std::make_unique<TTxRemoveBridgePile>(this, pileId, operationId));
            break;

        case TOperation::ROLLBACK:
            Execute(std::make_unique<TTxBridgeRollback>(this, pileId, operationId));
            break;

        case NKikimrBridge::TClusterStateDetails_TPendingPileOperation_EKind_TClusterStateDetails_TPendingPileOperation_EKind_INT_MIN_SENTINEL_DO_NOT_USE_:
        case NKikimrBridge::TClusterStateDetails_TPendingPileOperation_EKind_TClusterStateDetails_TPendingPileOperation_EKind_INT_MAX_SENTINEL_DO_NOT_USE_:
            Y_ABORT();
    }
}

void TBlobStorageController::OnBridgePileOperationStepDone(TBridgePileId pileId,
        NKikimrBridge::TClusterStateDetails::TPendingPileOperation::EKind kind, ui64 operationId,
        std::optional<TString> error) {
    // report the result to distconf: success finishes the operation, failure gets recorded (unless it is the same one)
    // and the operation is retried
    NKikimrBlobStorage::TEvNodeConfigInvokeOnRoot request;
    auto *cmd = request.MutableNotifyBridgePileOperation();
    pileId.CopyToProto(cmd, &NKikimrBlobStorage::TEvNodeConfigInvokeOnRoot::TNotifyBridgePileOperation::SetBridgePileId);
    cmd->SetKind(kind);
    cmd->SetOperationId(operationId);
    if (error) {
        cmd->SetErrorReason(*error);
    }
    InvokeOnRoot(std::move(request), [this, failed = error.has_value()](NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult& result) {
        const bool notified = result.GetStatus() == NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK;
        if (!notified) {
            YDB_LOG_WARN("Failed to notify distconf about bridge pile operation",
                {"marker", "BSCBR18"},
                {"result", result});
        }
        if (FinishRetriableStep(BridgePileOperationStep, failed || !notified)) {
            CheckBridgePileOperation();
        }
    });
}

void TBlobStorageController::HandleRetryBridgePileOperation() {
    OnRetriableStepRetry(BridgePileOperationStep);
    CheckBridgePileOperation();
}

class TBlobStorageController::TTxUpdateBridgeGroupModes : public TTransactionBase<TBlobStorageController> {
    std::optional<TConfigState> State;
    bool Failed = false;
    bool RecheckLater = false; // some parts wait to be deleted
    std::vector<TGroupId> StoppedParts; // parts that have stopped getting requests now
    std::vector<TGroupId> NoticedParts; // parts that have been noticed not getting requests
    std::vector<TGroupId> DroppedParts;

public:
    TTxUpdateBridgeGroupModes(TBlobStorageController *controller)
        : TTransactionBase(controller)
    {}

    TTxType GetTxType() const override { return NBlobStorageController::TXTYPE_UPDATE_BRIDGE_GROUP_MODES; }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        State.emplace(*Self, Self->HostRecords, TActivationContext::Now(), TActivationContext::Monotonic());
        const TMonotonic now = TActivationContext::Monotonic();

        // proxies of the pile with the local lease grant don't trust the group states made for older cluster states
        // than it requires; these are renewed when local lease confirmation gets enabled
        ui64 minClusterStateGeneration = 0;
        const auto& details = State->StorageConfig ? State->StorageConfig->GetClusterStateDetails()
            : NKikimrBridge::TClusterStateDetails::default_instance();
        for (const auto& grant : details.GetLocalGetBlock().GetPiles()) {
            if (grant.GetEpoch()) {
                minClusterStateGeneration = Max(minClusterStateGeneration, grant.GetMinGroupClusterStateGeneration());
            }
        }

        std::vector<TGroupId> groupIds, renewedGroupIds;
        const auto& storagePools = State->StoragePools.Get();
        auto isBridgedPool = [&](const TBoxStoragePoolId& storagePoolId) {
            const auto it = storagePools.find(storagePoolId);
            return it != storagePools.end() && it->second.BridgeMode;
        };
        State->Groups.ForEach([&](TGroupId groupId, const TGroupInfo& group) {
            if (!group.BridgeGroupInfo) {
                return;
            }
            const auto& state = group.BridgeGroupInfo->GetBridgeGroupState();
            if (state.GetAuthorityPileId()) {
                groupIds.push_back(groupId);
            } else if (state.GetClusterStateGeneration() < minClusterStateGeneration && IsDynamicGroup(groupId) &&
                    group.DecommitStatus == NKikimrBlobStorage::TGroupDecommitStatus::NONE &&
                    !NBridge::GetAuthorityPileId(state) && isBridgedPool(group.StoragePoolId)) {
                renewedGroupIds.push_back(groupId);
            }
        });
        for (const TGroupId groupId : renewedGroupIds) {
            State->Groups.FindForUpdate(groupId); // the group state gets the current cluster state generation
            State->GroupContentChanged.insert(groupId);
        }

        for (const TGroupId groupId : groupIds) {
            const TGroupInfo *group = State->Groups.Find(groupId);
            const auto it = storagePools.find(group->StoragePoolId);
            if (it == storagePools.end()) {
                Y_DEBUG_ABORT();
                continue;
            } else if (it->second.BridgeMode) {
                UpdateBridgedGroup(*group);
            } else {
                UpdateOrdinaryGroup(*group, now);
            }
        }

        if (auto error = Self->ValidateAndCommitConfigUpdate(State, TConfigTxFlags::SuppressAll(), txc)) {
            YDB_LOG_ERROR("Failed to update bridged groups by the modes of their pools",
                {"marker", "BSCBR20"},
                {"error", *error});
            Failed = true;
            StoppedParts.clear();
            NoticedParts.clear();
            DroppedParts.clear();
        }

        return true;
    }

    void Complete(const TActorContext&) override {
        if (State) {
            State->ApplyConfigUpdates();
        }
        const TMonotonic now = TActivationContext::Monotonic();
        for (const TGroupId groupId : StoppedParts) {
            Self->DroppedBridgePartsSince.insert_or_assign(groupId, now);
        }
        for (const TGroupId groupId : NoticedParts) {
            Self->DroppedBridgePartsSince.try_emplace(groupId, now);
        }
        for (const TGroupId groupId : DroppedParts) {
            Self->DroppedBridgePartsSince.erase(groupId);
        }
        Self->ForgetLocalLeaseFences();
        Self->OnBridgeGroupModesStepDone(Failed, RecheckLater);
    }

private:
    // Parts outside the data quorum catch up on rejoin. The authority pile itself must be synchronized
    // because TTxCheckUnsynced skips its part while the group relies on it.
    void UpdateBridgedGroup(const TGroupInfo& group) {
        const auto& state = group.BridgeGroupInfo->GetBridgeGroupState();
        const auto authorityPileId = NBridge::GetAuthorityPileId(state);
        size_t numParts = 0, numSynced = 0;
        for (const auto& pile : State->BridgeInfo->Piles) {
            if (pile.State == NKikimrBridge::TClusterState::INACTIVE) {
                continue;
            }
            const auto *part = NBridge::GetGroupPile(state, pile.BridgePileId);
            if (!part) {
                return;
            }
            ++numParts;
            if (pile.BridgePileId != authorityPileId && !NBridge::PileStateTraits(pile.State).RequiresDataQuorum) {
                continue;
            }
            if (pile.State != NKikimrBridge::TClusterState::SYNCHRONIZED ||
                    part->GetStage() != NKikimrBridge::TGroupState::SYNCED) {
                return;
            }
            ++numSynced;
        }
        if (numParts > 1 && numSynced < 2) {
            return; // the original part is still the only complete copy
        }
        State->Groups.FindForUpdate(group.ID)->BridgeGroupInfo->MutableBridgeGroupState()->ClearAuthorityPileId();
        State->GroupContentChanged.insert(group.ID);
    }

    // parts of the group of ordinary pool, but the authority one, stop getting requests first (but blocks), then they
    // are deleted after a while; the group doesn't need to designate the part it relies on when it is the only one
    void UpdateOrdinaryGroup(const TGroupInfo& group, TMonotonic now) {
        const auto& state = group.BridgeGroupInfo->GetBridgeGroupState();
        const auto authorityPileId = TBridgePileId::FromProto(&state, &NKikimrBridge::TGroupState::GetAuthorityPileId);
        if (!NBridge::GetGroupPile(state, authorityPileId)) {
            Y_DEBUG_ABORT_S("authority part not found GroupId# " << group.ID);
            return; // nothing is deleted without the part to keep
        }
        std::vector<TBridgePileId> stop, drop;
        std::optional<bool> fenced;
        NBridge::ForEachGroupPile(state, [&](TBridgePileId pileId, const NKikimrBridge::TGroupState::TPile& part) {
            if (pileId == authorityPileId) {
                return;
            }
            const auto partGroupId = TGroupId::FromProto(&part, &NKikimrBridge::TGroupState::TPile::GetGroupId);
            if (part.GetStage() != NKikimrBridge::TGroupState::BLOCKS) {
                stop.push_back(pileId);
                StoppedParts.push_back(partGroupId);
                RecheckLater = true;
            } else if (const auto it = Self->DroppedBridgePartsSince.find(partGroupId);
                    it == Self->DroppedBridgePartsSince.end()) {
                NoticedParts.push_back(partGroupId); // BSC has been restarted, or the part has been just created
                RecheckLater = true;
            } else if (now < it->second + BridgePartDropDelay) {
                RecheckLater = true;
            } else if (!fenced.emplace(fenced ? *fenced :
                    Self->AreLocalLeasesFenced(*State, group))) {
                RecheckLater = true; // the part gets the blocks until local lease confirmations by it are retired
            } else {
                drop.push_back(pileId);
                DroppedParts.push_back(partGroupId);
            }
        });

        if (!stop.empty()) {
            auto *mutableState = State->Groups.FindForUpdate(group.ID)->BridgeGroupInfo->MutableBridgeGroupState();
            for (const TBridgePileId pileId : stop) {
                NBridge::GetGroupPile(mutableState, pileId)->ClearStage(); // only blocks are sent to the part then
            }
            State->GroupContentChanged.insert(group.ID);
        }
        for (const TBridgePileId pileId : drop) {
            Self->DropBridgeGroupPart(*State, group.ID, pileId);
        }

        size_t numParts = 0;
        NBridge::ForEachGroupPile(State->Groups.Find(group.ID)->BridgeGroupInfo->GetBridgeGroupState(),
            [&](TBridgePileId, const NKikimrBridge::TGroupState::TPile&) { ++numParts; });
        if (numParts == 1) {
            State->Groups.FindForUpdate(group.ID)->BridgeGroupInfo->MutableBridgeGroupState()->ClearAuthorityPileId();
            State->GroupContentChanged.insert(group.ID);
        }
    }
};

void TBlobStorageController::CheckBridgeGroupModes() {
    if (Loaded && BridgeInfo && !BridgeInfo->IsImplicit && StartRetriableStep(BridgeGroupModesStep)) {
        Execute(std::make_unique<TTxUpdateBridgeGroupModes>(this));
    }
}

bool TBlobStorageController::AreLocalLeasesFenced(TConfigState& state, const TGroupInfo& group) {
    if (!state.StorageConfig || !state.StorageConfig->GetClusterStateDetails().HasLocalGetBlock()) {
        return true; // the leases of every grant have run out by the time it gets disabled
    } else if (const auto it = LocalLeaseFences.find(group.ID); it != LocalLeaseFences.end() &&
            it->second.Generation == group.Generation && (it->second.Done || it->second.Pending || it->second.Queued ||
                TActivationContext::Monotonic() < it->second.RetryAt)) {
        return it->second.Done;
    }
    // the proxies with older group states don't confirm leases once the fence is written; the newer ones know the part
    // is not to be trusted
    state.Callbacks.push_back([this, id = group.ID, generation = group.Generation] {
        auto& fence = LocalLeaseFences[id];
        const TGroupInfo *group = FindGroup(id);
        if (!group || group->Generation != generation ||
                (fence.Generation == generation && (fence.Pending || fence.Queued || fence.Done))) {
            return; // the group has changed since, it is checked anew
        }
        if (fence.Pending) { // the replies to the fence of the previous generation are ignored from now on
            Y_ABORT_UNLESS(LocalLeaseFencesInFlight);
            --LocalLeaseFencesInFlight;
        }
        if (!fence.Queued) {
            LocalLeaseFenceQueue.push_back(id);
        }
        fence = {.Generation = generation, .Queued = true};
        SendQueuedLocalLeaseFences();
    });
    return false;
}

void TBlobStorageController::SendQueuedLocalLeaseFences() {
    // the fences go in a bounded number at once; the groups are checked when all the fences queued have been done
    while (LocalLeaseFencesInFlight < MaxLocalLeaseFencesInFlight && !LocalLeaseFenceQueue.empty()) {
        const TGroupId id = LocalLeaseFenceQueue.front();
        LocalLeaseFenceQueue.pop_front();
        const auto it = LocalLeaseFences.find(id);
        if (it == LocalLeaseFences.end() || !it->second.Queued) {
            continue;
        }
        auto& fence = it->second;
        fence.Queued = false;
        const TGroupInfo *group = FindGroup(id);
        if (!group || group->Generation != fence.Generation) {
            LocalLeaseFences.erase(it); // the group has changed since, it is checked anew
            continue;
        }
        fence.Pending = SendLocalLeaseFence(SelfId(), *group, ui64(fence.Generation) << 32 | id.GetRawId());
        if (fence.Pending) {
            ++LocalLeaseFencesInFlight;
        } else {
            fence.Done = true;
            LocalLeaseFencesDone = true;
        }
    }
    if (!LocalLeaseFencesInFlight && LocalLeaseFenceQueue.empty() && std::exchange(LocalLeaseFencesDone, false)) {
        CheckBridgeGroupModes(); // the groups fenced go on
    }
}

void TBlobStorageController::ForgetLocalLeaseFences() {
    // the fences of groups changed since, the ones that have lost their parts included, are of no use anymore
    for (auto it = LocalLeaseFences.begin(); it != LocalLeaseFences.end(); ) {
        const TGroupInfo *group = FindGroup(it->first);
        if (!it->second.Pending && !it->second.Queued && (!group || group->Generation != it->second.Generation)) {
            LocalLeaseFences.erase(it++);
        } else {
            ++it;
        }
    }
}

size_t TBlobStorageController::SendLocalLeaseFence(TActorId sender, const TGroupInfo& group, ui64 cookie) const {
    // the parts of piles out of data quorum get no tablet blocks, and the piles get their grants anew when back
    size_t res = 0;
    if (BridgeInfo && group.BridgeGroupInfo) {
        NBridge::ForEachGroupPile(group.BridgeGroupInfo->GetBridgeGroupState(), [&](TBridgePileId pileId,
                const NKikimrBridge::TGroupState::TPile& part) {
            if (const auto *pile = BridgeInfo->FindPile(pileId); pile && NBridge::PileStateTraits(pile->State).RequiresDataQuorum) {
                SendToBSProxy(sender, TGroupId::FromProto(&part, &NKikimrBridge::TGroupState::TPile::GetGroupId),
                    NBridge::MakeGroupFence(group.Generation, part.GetGroupGeneration()).release(),
                    cookie);
                ++res;
            }
        });
    }
    return res;
}

void TBlobStorageController::Handle(TEvBlobStorage::TEvBlockResult::TPtr ev) {
    const auto it = LocalLeaseFences.find(TGroupId::FromValue(static_cast<ui32>(ev->Cookie)));
    if (it == LocalLeaseFences.end() || it->second.Generation != ev->Cookie >> 32 || !it->second.Pending) {
        return;
    }
    auto& fence = it->second;
    fence.Failed |= ev->Get()->Status != NKikimrProto::OK;
    if (!--fence.Pending) {
        if (fence.Failed) {
            // sent anew by the recheck scheduled, not by the checks triggered meanwhile
            fence.RetryAt = TActivationContext::Monotonic() + BridgePartDropDelay / 6;
        } else {
            fence.Done = true;
            LocalLeaseFencesDone = true;
        }
        Y_ABORT_UNLESS(LocalLeaseFencesInFlight);
        --LocalLeaseFencesInFlight;
        SendQueuedLocalLeaseFences();
    }
}

void TBlobStorageController::OnBridgeGroupModesStepDone(bool failed, bool recheckLater) {
    if (FinishRetriableStep(BridgeGroupModesStep, failed)) {
        CheckBridgeGroupModes();
    } else if (recheckLater && !failed && !BridgeGroupModesCheckScheduled) {
        BridgeGroupModesCheckScheduled = true;
        TActivationContext::Schedule(BridgePartDropDelay / 3, new IEventHandle(TEvPrivate::EvCheckBridgeGroupModes, 0,
            SelfId(), {}, nullptr, 0));
    }
}

void TBlobStorageController::HandleRetryBridgeGroupModes() {
    OnRetriableStepRetry(BridgeGroupModesStep);
    CheckBridgeGroupModes();
}

void TBlobStorageController::HandleCheckBridgeGroupModes() {
    Y_ABORT_UNLESS(BridgeGroupModesCheckScheduled);
    BridgeGroupModesCheckScheduled = false;
    CheckBridgeGroupModes();
}

void TBlobStorageController::CheckUnsyncedBridgePiles() {
    if (!StorageConfig->HasClusterStateDetails()) {
        return; // no bridge mode cluster state details available
    }
    const auto& details = StorageConfig->GetClusterStateDetails();
    for (const auto& pss : details.GetPileSyncState()) {
        if (pss.GetUnsyncedBSC()) {
            if (StartRetriableStep(UnsyncedBridgePilesStep)) {
                Execute(std::make_unique<TTxCheckUnsynced>(this, *StorageConfig));
            }
            break;
        }
    }
}

void TBlobStorageController::OnUnsyncedBridgePilesStepDone(bool failed) {
    if (FinishRetriableStep(UnsyncedBridgePilesStep, failed)) {
        CheckUnsyncedBridgePiles();
    }
}

void TBlobStorageController::HandleRetryUnsyncedBridgePiles() {
    OnRetriableStepRetry(UnsyncedBridgePilesStep);
    CheckUnsyncedBridgePiles();
}

void TBlobStorageController::UpdateBridgeSyncCounters() {
    if (!BridgeInfo || BridgeInfo->IsImplicit) {
        BridgeSyncCounters->Update({}, {}, {});
        return;
    }

    std::map<TString, TBridgeSyncCounters::TPileValues> piles;
    BridgeInfo->ForEachPile([&](TBridgePileId pileId) {
        if (const auto *pile = BridgeInfo->GetPile(pileId); !pile->IsFreeSlot) {
            const auto *pss = FindPileSyncState(pileId);
            piles[pile->Name] = {.State = pile->State, .UnsyncedBSC = pss && pss->GetUnsyncedBSC()};
        }
    });

    std::map<TBridgeSyncCounters::TKey, TBridgeSyncCounters::TValues> values;
    std::map<TString, ui64> logicalGroupsAssigned;
    auto scan = [&](const NKikimrBridge::TGroupState& state, const TString& pool) {
        bool assigned = false;
        NBridge::ForEachGroupPile(state, [&](TBridgePileId pileId, const NKikimrBridge::TGroupState::TPile& pile) {
            const auto *bridgePile = BridgeInfo->FindPile(pileId);
            if (!bridgePile) {
                return;
            }
            auto& value = values[{bridgePile->Name, pool}];
            if (static_cast<size_t>(pile.GetStage()) < value.GroupsInStage.size()) {
                ++value.GroupsInStage[pile.GetStage()];
            }
            const auto targetGroupId = TGroupId::FromProto(&pile, &NKikimrBridge::TGroupState::TPile::GetGroupId);
            const auto it = TargetGroupToSyncerState.find(targetGroupId);
            if (it != TargetGroupToSyncerState.end()) {
                value.BytesPerSecond += it->second.CopyRate;
            }
            if (it != TargetGroupToSyncerState.end() && it->second.NodeIds) {
                assigned = true;
                ++value.SyncersRunning;
                for (const auto& [nodeId, perNodeInfo] : it->second.NodeIds) {
                    value.BytesDone += perNodeInfo.Progress.BytesDone;
                    value.BytesTotal += perNodeInfo.Progress.BytesTotal;
                }
            }
            if (pile.GetStage() != NKikimrBridge::TGroupState::SYNCED) {
                const auto remaining = GetBridgeSyncRemaining(pile);
                value.BytesRemaining += remaining ? remaining->Bytes : 0;
                value.GroupsNotEstimated += !remaining || !remaining->Complete;
            }
        });
        logicalGroupsAssigned[pool] += assigned;
    };
    for (const auto& [groupId, group] : GroupMap) {
        if (group->BridgeGroupInfo && group->BridgeGroupInfo->HasBridgeGroupState()) {
            scan(group->BridgeGroupInfo->GetBridgeGroupState(), StoragePools.at(group->StoragePoolId).Name);
        }
    }
    for (const auto& [groupId, group] : StaticGroups) {
        if (group.Info && group.Info->Group && group.Info->Group->HasBridgeGroupState()) {
            scan(group.Info->Group->GetBridgeGroupState(), group.Info->GetStoragePoolName());
        }
    }

    BridgeSyncCounters->Update(piles, values, logicalGroupsAssigned);
}

std::optional<TBlobStorageController::TBridgeSyncRemaining> TBlobStorageController::GetBridgeSyncRemaining(
        const NKikimrBridge::TGroupState::TPile& pile) const {
    const auto targetGroupId = TGroupId::FromProto(&pile, &NKikimrBridge::TGroupState::TPile::GetGroupId);
    const auto stage = pile.GetStage();
    const ui64 round = pile.GetBecameUnsyncedGeneration();
    if (stage == NKikimrBridge::TGroupState::SYNCED) {
        return TBridgeSyncRemaining{.Bytes = 0, .Complete = true};
    }

    const TSyncerProgress *progress = nullptr;
    std::optional<ui64> base; // what was left after a scan over all the blobs, before the copying of the current syncer
    auto left = [](ui64 x, ui64 y) { return x > y ? x - y : 0; };
    if (const auto it = TargetGroupToSyncerState.find(targetGroupId); it != TargetGroupToSyncerState.end()) {
        const auto& syncerState = it->second;
        if (syncerState.StandbyScanCurrent == false) {
            // Only the work observed by a current worker is a lower bound after a missed write.
            for (const auto& [_, worker] : syncerState.NodeIds) {
                if (worker.ProgressStage == stage && worker.ProgressRound == round) {
                    return TBridgeSyncRemaining{.Bytes = left(worker.Progress.BytesToCopy, worker.Progress.BytesCopied), .Complete = false};
                }
            }
            return std::nullopt;
        }
        if (syncerState.CopyStage == stage && syncerState.CopyRound == round) {
            progress = syncerState.LastProgress ? &*syncerState.LastProgress : nullptr;
            base = syncerState.KnownRemaining;
        }
    }
    if (progress && (progress->ScanFinished || progress->BlobsTotal)) {
        return TBridgeSyncRemaining{.Bytes = left(progress->BytesToCopy, progress->BytesCopied), .Complete = progress->ScanFinished};
    }
    if (!base) { // no scan of this stage has finished yet, the one of the previous stage is the best guess
        if (const auto it = BridgeSyncState.find(targetGroupId);
                it != BridgeSyncState.end() && it->second.Stage == stage && it->second.EstimateRound == round) {
            base = it->second.EstimatedBytesToCopy;
        }
    }

    // the scan of the current syncer is under way: what it has found so far is a lower bound
    const ui64 copied = progress ? progress->BytesCopied : 0;
    const ui64 partial = progress ? left(progress->BytesToCopy, copied) : 0;
    if (base) {
        return TBridgeSyncRemaining{.Bytes = Max(left(*base, copied), partial), .Complete = true};
    } else if (progress) {
        return TBridgeSyncRemaining{.Bytes = partial, .Complete = false};
    } else {
        return std::nullopt;
    }
}

const NKikimrBridge::TGroupState::TPile* TBlobStorageController::FindBridgeSyncPile(TGroupId targetGroupId,
        ui64* currentRound) {
    const NKikimrBridge::TGroupState* state = nullptr;
    TBridgePileId pileId;
    if (const TGroupInfo* group = FindGroup(targetGroupId); group && group->BridgeProxyGroupId && group->BridgePileId) {
        if (const TGroupInfo* proxyGroup = FindGroup(*group->BridgeProxyGroupId);
                proxyGroup && proxyGroup->BridgeGroupInfo) {
            state = &proxyGroup->BridgeGroupInfo->GetBridgeGroupState();
            pileId = group->BridgePileId;
        }
    } else if (const auto it = StaticGroups.find(targetGroupId); it != StaticGroups.end() &&
            it->second.Info && it->second.Info->Group &&
            it->second.Info->Group->HasBridgeProxyGroupId() && it->second.Info->Group->HasBridgePileId()) {
        if (const auto proxyIt = StaticGroups.find(TGroupId::FromProto(&it->second.Info->Group.value(),
                    &NKikimrBlobStorage::TGroupInfo::GetBridgeProxyGroupId));
                proxyIt != StaticGroups.end() && proxyIt->second.Info && proxyIt->second.Info->Group &&
                proxyIt->second.Info->Group->HasBridgeGroupState()) {
            state = &proxyIt->second.Info->Group->GetBridgeGroupState();
            pileId = TBridgePileId::FromProto(&it->second.Info->Group.value(),
                &NKikimrBlobStorage::TGroupInfo::GetBridgePileId);
        }
    }
    const auto* pile = state ? NBridge::GetGroupPile(*state, pileId) : nullptr;
    if (pile && TGroupId::FromProto(pile, &NKikimrBridge::TGroupState::TPile::GetGroupId) != targetGroupId) {
        return nullptr;
    }
    if (pile && currentRound) {
        *currentRound = pile->GetBecameUnsyncedGeneration();
        // The authority is never reset. Other parts can still describe the previous rejoin until BSC resets them.
        if (NBridge::GetAuthorityPileId(*state) != pileId) {
            if (const auto* sync = FindPileSyncState(pileId)) {
                *currentRound = Max(*currentRound, sync->GetBecameUnsyncedGeneration());
            }
        }
    }
    return pile;
}

std::optional<TInstant> TBlobStorageController::GetBridgeSyncLastProgressTimestamp(TGroupId targetGroupId) {
    const auto it = BridgeSyncProgress.find(targetGroupId);
    if (it == BridgeSyncProgress.end()) {
        return std::nullopt;
    }
    ui64 currentRound = 0;
    const auto* pile = FindBridgeSyncPile(targetGroupId, &currentRound);
    if (!pile || pile->GetBecameUnsyncedGeneration() != currentRound ||
            it->second.BecameUnsyncedGeneration != currentRound) {
        return std::nullopt;
    }
    return it->second.LastConfirmedProgressAt;
}

void TBlobStorageController::RecordBridgeSyncProgress(TGroupId targetGroupId, ui64 round, TInstant timestamp) {
    ui64 currentRound = 0;
    const auto* pile = FindBridgeSyncPile(targetGroupId, &currentRound);
    if (!pile || pile->GetBecameUnsyncedGeneration() != round || currentRound != round) {
        return;
    }
    auto& progress = BridgeSyncProgress[targetGroupId];
    if (progress.BecameUnsyncedGeneration == round && progress.LastConfirmedProgressAt >= timestamp) {
        return;
    }
    progress = {round, timestamp};
    SysViewChangedGroups.insert(targetGroupId);
}

void TBlobStorageController::ForgetBridgeSyncProgress(TGroupId targetGroupId, ui64 round) {
    const auto it = BridgeSyncProgress.find(targetGroupId);
    if (it != BridgeSyncProgress.end() && it->second.BecameUnsyncedGeneration == round) {
        BridgeSyncProgress.erase(it);
        SysViewChangedGroups.insert(targetGroupId);
    }
}

void TBlobStorageController::UpdateBridgeSyncCopyProgress(TSyncerState& syncerState,
        const NKikimrBridge::TGroupState::TPile& pile, const TSyncerProgress& progress) {
    if (syncerState.CopyStage != pile.GetStage() || syncerState.CopyRound != pile.GetBecameUnsyncedGeneration()) {
        syncerState.CopyStage = pile.GetStage();
        syncerState.CopyRound = pile.GetBecameUnsyncedGeneration();
        syncerState.LastProgress.reset();
        syncerState.KnownRemaining.reset();
    }
    syncerState.LastProgress = progress;
    if (progress.ScanFinished) {
        syncerState.KnownRemaining = progress.BytesToCopy > progress.BytesCopied
            ? progress.BytesToCopy - progress.BytesCopied
            : 0;
    }
}

void TBlobStorageController::UpdateBridgeSyncCopyRates() {
    const TMonotonic now = TActivationContext::Monotonic();
    for (auto& [targetGroupId, syncerState] : TargetGroupToSyncerState) {
        auto& samples = syncerState.CopiedSamples;
        samples.emplace_back(now, syncerState.CopiedTotal);
        // the first sample stays at the beginning of the window or before it, so that the rate covers all of it
        while (samples.size() > 1 && std::get<0>(samples[1]) <= now - BridgeSyncRateWindow) {
            samples.pop_front();
        }
        const auto& [since, copiedSince] = samples.front();
        const ui64 rate = since < now
            ? static_cast<ui64>((syncerState.CopiedTotal - copiedSince) / (now - since).SecondsFloat())
            : 0;
        if (rate != syncerState.CopyRate) {
            syncerState.CopyRate = rate;
            SysViewChangedGroups.insert(targetGroupId);
        }
    }
}

void TBlobStorageController::ApplySyncerState(TNodeId nodeId, const NKikimrBlobStorage::TEvControllerUpdateSyncerState& update,
        TSet<TGroupId>& groupIdsToRead, bool comprehensive) {
    YDB_LOG_DEBUG("ApplySyncerState",
        {"marker", "BSCBR00"},
        {"nodeId", nodeId},
        {"update", update},
        {"comprehensive", comprehensive});

    // make set of existing target-source tuples to drop unused ones
    THashSet<TSyncerState*> unlistedSyncerState;
    if (comprehensive) {
        MarkAllStandbyDirty();
        for (auto it = NodeToSyncerState.lower_bound({nodeId, nullptr}); it != NodeToSyncerState.end() &&
                std::get<0>(*it) == nodeId; ++it) {
            unlistedSyncerState.insert(std::get<1>(*it));
        }
    }

    bool updateNodeWarden = false; // should we send notification in response
    std::vector<TTxUpdateBridgeSyncState::TGroupStateUpdate> updates;

    // scan update
    for (const auto& syncer : update.GetSyncers()) {
        const auto groupId = TGroupId::FromProto(&syncer, &std::decay_t<decltype(syncer)>::GetBridgeProxyGroupId);
        const ui32 generation = syncer.GetBridgeProxyGroupGeneration();
        const auto sourceGroupId = TGroupId::FromProto(&syncer, &std::decay_t<decltype(syncer)>::GetSourceGroupId);
        const auto targetGroupId = TGroupId::FromProto(&syncer, &std::decay_t<decltype(syncer)>::GetTargetGroupId);

        // find this syncer in our map; if we don't have one, we don't need to do anything about it
        const auto it = TargetGroupToSyncerState.find(targetGroupId);
        if (it == TargetGroupToSyncerState.end()) {
            updateNodeWarden = true; // node warden has reported excessive entry, we should send an update
            continue;
        }
        TSyncerState& syncerState = it->second;

        bool updateGroupInfo = false;
        NKikimrBlobStorage::TGroupInfo bridgeGroupInfo;
        bool correct = false;
        bool staticGroup = false;
        TString pool;
        if (const TGroupInfo *group = FindGroup(groupId)) {
            if (generation < group->Generation) {
                updateGroupInfo = true;
            } else if (group->Generation < generation) { // NodeWarden has newer state of group?
                Y_DEBUG_ABORT();
            } else if (group->BridgeGroupInfo && group->BridgeGroupInfo->HasBridgeGroupState()) {
                correct = true;
                bridgeGroupInfo.CopyFrom(*group->BridgeGroupInfo);
                pool = StoragePools.at(group->StoragePoolId).Name;
            } else { // not a bridged group
                Y_DEBUG_ABORT();
            }
        } else if (const auto it = StaticGroups.find(groupId); it != StaticGroups.end()) {
            const auto& info = it->second.Info;
            const auto& group = info->Group;
            if (generation != info->GroupGeneration) {
                // either NodeWarden, or BSC has obsolete static config generation; we can't accept this report, but
                // we have to handle it anyway
                // FIXME
                YDB_LOG_DEBUG("Incorrect static group generation reported",
                    {"marker", "BSCBR13"},
                    {"groupId", groupId},
                    {"reportedGeneration", generation},
                    {"knownGeneration", info->GroupGeneration},
                    {"item", syncer});
            } else if (group && group->HasBridgeGroupState()) {
                correct = true;
                staticGroup = true;
                bridgeGroupInfo.MutableBridgeGroupState()->CopyFrom(group->GetBridgeGroupState());
                pool = info->GetStoragePoolName();
            } else { // not a bridged static group
                Y_DEBUG_ABORT();
            }
        }
        if (updateGroupInfo) {
            // report fresh groups to the NodeWarden
            groupIdsToRead.insert({groupId, sourceGroupId, targetGroupId});
        }
        // BSC of a previous version may have assigned the syncer of the part being dropped with the current group generation;
        // the node is told to stop it, so it must not take a slot
        if (!correct || IsSyncTargetDropped(syncerState)) {
            updateNodeWarden = true;
            continue;
        }

        // a finished syncer not assigned to this node is a repeated report, e.g. after the node re-registers
        const bool assigned = syncerState.NodeIds.contains(nodeId);
        if (const auto it = syncerState.NodeIds.find(nodeId); it != syncerState.NodeIds.end() &&
                ((it->second.Mode != ESyncerMode::Sync) != syncer.GetReconcile() ||
                    (syncer.HasAssignmentId() && syncer.GetAssignmentId() != it->second.AssignmentId))) {
            updateNodeWarden = true; // the report of what the node was assigned before
            continue;
        }

        // see if we can drop this syncer in favor of already running one
        if (!assigned) {
            bool dropNewSyncer = false;
            for (auto it = syncerState.NodeIds.begin(); it != syncerState.NodeIds.end(); ) {
                auto& [existingNodeId, item] = *it;
                if (TNodeInfo *node = FindNode(existingNodeId); node && node->Registered) {
                    // this node already has a working syncer, delete incoming one
                    dropNewSyncer = true;
                    ++it;
                } else {
                    // we have to remove existing syncer; don't need to update it, 'cause node is not connected/working
                    MarkStandbyDirty(syncerState, item.Repairs);
                    SysViewChangedGroups.insert(targetGroupId);
                    NodeToSyncerState.erase({existingNodeId, &syncerState});
                    syncerState.NodeIds.erase(it++);
                    BridgeSyncNodeRatesDirty = true;
                }
            }
            if (dropNewSyncer) {
                updateNodeWarden = true;
                continue;
            }
        }

        unlistedSyncerState.erase(&syncerState);
        auto [perNodeIt, adopted] = syncerState.NodeIds.try_emplace(nodeId);
        auto& perNodeInfo = perNodeIt->second;
        const bool sameSource = perNodeInfo.SourceGroupId == sourceGroupId;
        perNodeInfo.SourceGroupId = sourceGroupId;
        SysViewChangedGroups.insert(targetGroupId);
        if (adopted) {
            // the syncer started by BSC before, what it repairs is unknown
            perNodeInfo.AssignmentId = syncer.GetAssignmentId();
            if (syncer.GetReconcile()) {
                perNodeInfo.Mode = ESyncerMode::Reconcile;
                perNodeInfo.Repairs = EStandbyDirty::Data;
                syncerState.StandbyScanCurrent = false;
            } else {
                syncerState.StandbyScanCurrent.reset();
            }
        }
        if (NodeToSyncerState.emplace(nodeId, &syncerState).second) { // usually it's a report of a known syncer
            BridgeSyncNodeRatesDirty = true;
        }
        syncerState.Unlink();

        // the pile of the target, and its stage the syncer has been working on
        TBridgePileId targetPileId;
        const auto *targetPile = NBridge::FindGroupPile(bridgeGroupInfo.GetBridgeGroupState(), [&](TBridgePileId id,
                const NKikimrBridge::TGroupState::TPile& item) {
            targetPileId = id;
            return TGroupId::FromProto(&item, &NKikimrBridge::TGroupState::TPile::GetGroupId) == targetGroupId;
        });
        Y_DEBUG_ABORT_UNLESS(targetPile);

        // update any progress
        if (syncer.HasBytesDone() || syncer.HasBytesTotal() || syncer.HasBytesError() ||
                syncer.HasBlobsDone() || syncer.HasBlobsTotal() || syncer.HasBlobsError() ||
                syncer.HasBytesToCopy() || syncer.HasBytesCopied() || syncer.HasScanFinished() || syncer.HasScannedItems()) {
            auto& progress = perNodeInfo.Progress;
            if (targetPile && (!sameSource || perNodeInfo.ProgressGeneration != generation ||
                    perNodeInfo.ProgressStage != targetPile->GetStage() ||
                    perNodeInfo.ProgressRound != targetPile->GetBecameUnsyncedGeneration())) {
                progress = {};
                perNodeInfo.ProgressStage = targetPile->GetStage();
                perNodeInfo.ProgressRound = targetPile->GetBecameUnsyncedGeneration();
                perNodeInfo.ProgressGeneration = generation;
                perNodeInfo.ProgressBaselineFields = 0;
                perNodeInfo.ProgressBaseline = {};
            }
#define FETCH_METRIC(NAME) \
            if (syncer.Has##NAME()) { \
                progress.NAME = syncer.Get##NAME(); \
            }

            FETCH_METRIC(BytesDone)
            FETCH_METRIC(BytesTotal)
            FETCH_METRIC(BytesError)
            FETCH_METRIC(BlobsDone)
            FETCH_METRIC(BlobsTotal)
            FETCH_METRIC(BlobsError)
            FETCH_METRIC(BytesToCopy)
            FETCH_METRIC(BytesCopied)
            FETCH_METRIC(ScanFinished)
            FETCH_METRIC(ScannedItems)

#undef FETCH_METRIC

            bool advanced = false;
            bool reset = false;
            ui32 reportedFields = 0;
            const auto observe = [&](bool reported, ui32 bit, ui64& baseline, ui64 after) {
                if (reported) {
                    reportedFields |= bit;
                    if (perNodeInfo.ProgressBaselineFields & bit) {
                        advanced |= after > baseline;
                        reset |= after < baseline;
                    }
                    baseline = Max(baseline, after);
                }
            };
            auto& baseline = perNodeInfo.ProgressBaseline;
            const ui64 previousBytesCopied = baseline.BytesCopied;
            observe(syncer.HasBytesDone(), 1, baseline.BytesDone, progress.BytesDone);
            observe(syncer.HasBlobsDone(), 2, baseline.BlobsDone, progress.BlobsDone);
            observe(syncer.HasBytesCopied(), 4, baseline.BytesCopied, progress.BytesCopied);
            observe(syncer.HasScannedItems(), 8, baseline.ScannedItems, progress.ScannedItems);
            // First reports establish baselines, and replays preserve high-water marks.
            perNodeInfo.ProgressBaselineFields |= reportedFields;
            if (advanced && !reset && targetPile) {
                RecordBridgeSyncProgress(targetGroupId, targetPile->GetBecameUnsyncedGeneration(), TActivationContext::Now());
            }

            if (targetPile) {
                const ui64 copied = adopted ? 0 : baseline.BytesCopied - previousBytesCopied;
                syncerState.CopiedTotal += copied;
                UpdateBridgeSyncCopyProgress(syncerState, *targetPile, progress);
                if (perNodeInfo.Repairs == EStandbyDirty::Data && progress.ScanFinished && syncerState.StandbyDirty != EStandbyDirty::Data) {
                    // A miss reported during this pass still needs the next thorough scan.
                    syncerState.StandbyScanCurrent = true;
                }
                const auto *bridgePile = BridgeInfo ? BridgeInfo->FindPile(targetPileId) : nullptr;
                if (copied && bridgePile) {
                    BridgeSyncCounters->AddCopied({bridgePile->Name, pool}, copied);
                }
            }
            SysViewChangedGroups.insert(targetGroupId);
        }

        if (syncer.GetFinished()) {
            const ESyncerMode mode = perNodeInfo.Mode;
            const EStandbyDirty repairs = perNodeInfo.Repairs;

            // syncer is finished, so we remove it from working set
            size_t numErased = NodeToSyncerState.erase({nodeId, &syncerState});
            BridgeSyncNodeRatesDirty = true;
            Y_ABORT_UNLESS(numErased == 1);
            numErased = syncerState.NodeIds.erase(nodeId);
            Y_ABORT_UNLESS(numErased == 1);
            EnqueueSyncer(syncerState);
            updateNodeWarden = true;

            if (mode != ESyncerMode::Sync && syncer.HasErrorReason()) {
                MarkStandbyDirty(syncerState, repairs); // what the pass was to repair is still to be repaired
            }
            if (mode == ESyncerMode::Reconcile) {
                // the stage of the standby part stays as it is
                const TMonotonic now = TActivationContext::Monotonic();
                if (syncer.HasErrorReason()) {
                    syncerState.StandbyNotBefore = now + syncerState.StandbyRetryBackoff.Next();
                    YDB_LOG_INFO("standby reconciliation failed",
                        {"marker", "BSCBR21"},
                        {"targetGroupId", targetGroupId},
                        {"errorReason", syncer.GetErrorReason()});
                } else {
                    syncerState.StandbyRetryBackoff.Reset();
                    syncerState.StandbyNotBefore = now + StandbyReconcileInterval;
                }
                continue;
            }

            if (syncer.HasErrorReason()) {
                syncerState.NotBefore = TActivationContext::Monotonic() + syncerState.RetryBackoff.Next();
                NKikimrBridge::TGroupState::EStage stage = NKikimrBridge::TGroupState::BLOCKS;
                TBridgePileId pileId;
                const auto *pile = NBridge::FindGroupPile(bridgeGroupInfo.GetBridgeGroupState(), [&](TBridgePileId id,
                        const NKikimrBridge::TGroupState::TPile& item) {
                    pileId = id;
                    return TGroupId::FromProto(&item, &NKikimrBridge::TGroupState::TPile::GetGroupId) == targetGroupId;
                });
                Y_DEBUG_ABORT_UNLESS(pile);
                if (pile) {
                    stage = pile->GetStage();
                    if (const auto *bridgePile = BridgeInfo ? BridgeInfo->FindPile(pileId) : nullptr; bridgePile && assigned) {
                        BridgeSyncCounters->IncErrors({bridgePile->Name, pool});
                    }
                }
                updates.emplace_back(targetGroupId, TTxUpdateBridgeSyncState::TRegisterError{
                    .Stage = stage,
                    .Error = syncer.GetErrorReason(),
                });
                continue;
            }
            if (syncerState.InCommit) {
                // this is just a repeat
                continue;
            }
            syncerState.RetryBackoff.Reset();
            syncerState.NotBefore = {};

            if (mode == ESyncerMode::Promote) {
                continue; // the part is synced by the seal following the pass, unless it has missed something meanwhile
            }

            // let's update syncer state (switch it to next one)
            auto *state = bridgeGroupInfo.MutableBridgeGroupState();
            TTxUpdateBridgeSyncState::TChangeStage changeStage;
            if (auto *pile = NBridge::FindGroupPileByGroupId(state, targetGroupId)) {
                switch (const auto finishedStage = pile->GetStage()) {
                    case NKikimrBridge::TGroupState::BLOCKS:
                    case NKikimrBridge::TGroupState::WRITE_KEEP:
                    case NKikimrBridge::TGroupState::WRITE_KEEP_BARRIER_DONOTKEEP:
                    case NKikimrBridge::TGroupState::WRITE_KEEP_BARRIER_DONOTKEEP_DATA:
                        pile->SetStage(static_cast<NKikimrBridge::TGroupState::EStage>(finishedStage + 1));
                        changeStage.NewStage = pile->GetStage();
                        if (changeStage.NewStage != NKikimrBridge::TGroupState::SYNCED &&
                                syncerState.CopyStage == finishedStage && syncerState.CopyRound == pile->GetBecameUnsyncedGeneration()) {
                            // the blob scan of the finished stage tells what the next one is going to copy
                            changeStage.EstimatedBytesToCopy = syncerState.KnownRemaining;
                            changeStage.EstimateRound = syncerState.CopyRound;
                        }
                        if (changeStage.NewStage != NKikimrBridge::TGroupState::SYNCED &&
                                VerticalSyncTargets.size() < GetMaxVerticalSyncTargets()) {
                            // a target in a backup pile waits for its depot to apply every new generation, so it would keep
                            // the slot idle
                            const TGroupInfo *target = FindGroup(targetGroupId);
                            const auto *bridgePile = BridgeInfo ? BridgeInfo->FindPile(targetPileId) : nullptr;
                            if (target && !target->IsBackupPileMember() && bridgePile &&
                                    bridgePile->State == NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_2) {
                                VerticalSyncTargets.insert(targetGroupId);
                            }
                        }
                        break;

                    case NKikimrBridge::TGroupState::SYNCED:
                        break; // already synced, syncer just did nothing

                    default:
                        Y_DEBUG_ABORT_S("incorrect pile Stage# " << NKikimrBridge::TGroupState::EStage_Name(pile->GetStage())
                            << " GroupId# " << targetGroupId);
                }
            } else {
                Y_DEBUG_ABORT("target group not found in group state");
            }

            updates.emplace_back(targetGroupId, std::move(changeStage));
            CommitBridgeGroupStage(syncerState, groupId, generation, std::move(bridgeGroupInfo), staticGroup);
        }
    }

    // delete missing syncers
    for (TSyncerState *syncerState : unlistedSyncerState) {
        size_t numErased = syncerState->NodeIds.erase(nodeId);
        Y_ABORT_UNLESS(numErased == 1);
        SysViewChangedGroups.insert(syncerState->TargetGroupId);
        numErased = NodeToSyncerState.erase({nodeId, syncerState});
        BridgeSyncNodeRatesDirty = true;
        Y_ABORT_UNLESS(numErased == 1);
        EnqueueSyncer(*syncerState);
    }

    if (!updates.empty()) {
        Execute(std::make_unique<TTxUpdateBridgeSyncState>(this, std::move(updates), TActivationContext::Now()));
    }

    if (updateNodeWarden) {
        ProcessSyncers({nodeId});
    } else if (BridgeSyncNodeRatesDirty) {
        ScheduleSyncers();
    }
}

void TBlobStorageController::UpdateStaticGroupBridgeGroupInfo(TGroupId groupId, ui32 generation,
        NKikimrBlobStorage::TGroupInfo bridgeGroupInfo, TGroupId targetGroupId) {
    auto& syncerState = TargetGroupToSyncerState.at(targetGroupId);
    Y_ABORT_UNLESS(syncerState.InCommit);
    const ui64 commitCookie = syncerState.StaticCommitCookie = ++NextStaticSyncerCommitCookie;
    NKikimrBlobStorage::TEvNodeConfigInvokeOnRoot request;
    auto *cmd = request.MutableUpdateBridgeGroupInfo();
    groupId.CopyToProto(cmd, &std::decay_t<decltype(*cmd)>::SetGroupId);
    cmd->SetGroupGeneration(generation);
    cmd->MutableBridgeGroupInfo()->CopyFrom(bridgeGroupInfo);
    InvokeOnRoot(std::move(request), [this, targetGroupId, commitCookie](NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult& result) {
        const auto it = TargetGroupToSyncerState.find(targetGroupId);
        if (it == TargetGroupToSyncerState.end() || it->second.StaticCommitCookie != commitCookie) {
            return;
        }
        if (result.GetStatus() != NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK) {
            YDB_LOG_ERROR("UpdateBridgeGroupInfo has unexpectedly failed",
                {"marker", "BSCBR08"},
                {"result", result});
            // Another pile may have advanced the group generation. Release this commit and let
            // the syncer retry using the current group configuration instead of resending stale state.
        }
        TSyncerState& syncerState = it->second;
        Y_ABORT_UNLESS(syncerState.InCommit);
        syncerState.InCommit = false;
        EnqueueSyncer(syncerState);
    });
}

void TBlobStorageController::CheckSyncerDisconnectedNodes() {
    const auto now = TActivationContext::Monotonic();

    for (auto it = NodeToSyncerState.begin(); it != NodeToSyncerState.end(); ) {
        const auto& [nodeId, syncerState] = *it;
        const TNodeInfo *node = FindNode(nodeId);
        Y_ABORT_UNLESS(node);

        // find all items for this nodeId
        auto beginIt = it;
        while (it != NodeToSyncerState.end() && std::get<0>(*it) == nodeId) {
            ++it;
        }

        if (node->DisconnectedTimestampMono <= now - DisconnectedSyncerReactionTime) {
            for (auto jt = beginIt; jt != it; ++jt) {
                const auto& [nodeId, syncerState] = *jt;
                // The worker did not finish, so its repair obligation goes back to the part before the assignment is lost.
                MarkStandbyDirty(*syncerState, syncerState->NodeIds.at(nodeId).Repairs);
                const size_t numErased = syncerState->NodeIds.erase(nodeId);
                Y_ABORT_UNLESS(numErased == 1);
                SysViewChangedGroups.insert(syncerState->TargetGroupId);
                EnqueueSyncer(*syncerState);
            }
            NodeToSyncerState.erase(beginIt, it);
            BridgeSyncNodeRatesDirty = true;
            ScheduleSyncers();
        }
    }

    UpdateBridgeSyncCopyRates(); // reuse this 5 s timer of the syncer machinery
    UpdateBridgeSyncCounters();

    TActivationContext::Schedule(TDuration::Seconds(5), new IEventHandle(TEvPrivate::EvCheckSyncerDisconnectedNodes, 0,
        SelfId(), {}, nullptr, 0));
}

void TBlobStorageController::EnqueueSyncer(TSyncerState& syncerState, bool stageCommitted) {
    if (syncerState.NodeIds || syncerState.InCommit) {
        return; // it is running or being committed, and gets here again when that's over
    }
    // ProcessSyncers stops at the first syncer that has to wait: syncers of static groups don't wait, and the slots of
    // vertical targets are kept for them
    if (StaticGroups.contains(syncerState.BridgeProxyGroupId)) {
        SyncersRequiringAction.PushFront(&syncerState);
    } else if (stageCommitted && VerticalSyncTargets.contains(syncerState.TargetGroupId)) {
        auto it = SyncersRequiringAction.begin();
        while (it != SyncersRequiringAction.end() && StaticGroups.contains(it->BridgeProxyGroupId)) {
            ++it;
        }
        syncerState.LinkBefore(it.Item());
    } else {
        VerticalSyncTargets.erase(syncerState.TargetGroupId);
        SyncersRequiringAction.PushBack(&syncerState);
    }
    ScheduleSyncers();
}

void TBlobStorageController::TrimVerticalSyncTargets() {
    while (VerticalSyncTargets.size() > GetMaxVerticalSyncTargets()) {
        const auto it = VerticalSyncTargets.begin();
        TSyncerState& syncerState = TargetGroupToSyncerState.at(*it);
        VerticalSyncTargets.erase(it);
        EnqueueSyncer(syncerState);
    }
}

void TBlobStorageController::ScheduleSyncers() {
    // A rejoining pile can have thousands of blocked targets. Coalesce changes that can make them runnable.
    if (!Loaded || SyncersScheduled || (SyncersRequiringAction.Empty() && !BridgeSyncNodeRatesDirty)) {
        return;
    }
    SyncersScheduled = true;
    auto *ev = new IEventHandle(TEvPrivate::EvProcessSyncers, 0, SelfId(), {}, nullptr, 0);
    if (const auto when = LoadedAt + SyncerReportingTime; TActivationContext::Monotonic() < when) {
        TActivationContext::Schedule(when, ev);
    } else {
        TActivationContext::Send(ev);
    }
}

void TBlobStorageController::HandleProcessSyncers() {
    if (SyncersScheduled) {
        ProcessSyncers();
    }
}

void TBlobStorageController::HandleRetrySyncers() {
    SyncersRetryAt = TMonotonic::Max();
    ProcessSyncers();
}

void TBlobStorageController::OnBackupPileMemberReady(TGroupId groupId, TBridgePileId pileId) {
    if (auto it = TargetGroupToSyncerState.find(groupId); it != TargetGroupToSyncerState.end() && !it->second.Empty()) {
        ProcessSyncers({}, &it->second);
    }
    const auto members = BackupPileConfigs.find(pileId);
    if (members != BackupPileConfigs.end() && members->second.AllReady()) {
        if (const auto* sync = FindPileSyncState(pileId); sync && sync->GetUnsyncedBSC()) {
            CheckUnsyncedBridgePiles();
        }
    }
}

void TBlobStorageController::ProcessSyncers(THashSet<TNodeId> nodesToUpdate, TSyncerState *only) {
    const TMonotonic now = TActivationContext::Monotonic();
    if (now < LoadedAt + SyncerReportingTime) {
        // give nodes some time to connect to BSC and report their syncers: until then BSC doesn't know how many of them
        // are running, so it could exceed the limit
        SendSyncersToNodes(nodesToUpdate);
        return;
    }

    if (!only) {
        // A full pass on a syncer report or retry also handles any pending wakeup.
        SyncersScheduled = false;
    }

    size_t numKeptSlots = std::ranges::count_if(VerticalSyncTargets, [&](TGroupId targetGroupId) {
        return TargetGroupToSyncerState.at(targetGroupId).NodeIds.empty();
    });
    std::vector<TSyncerState*> verticalSyncers; // tried by this pass

    auto limitReached = [&](bool vertical) {
        return BridgeSyncMaxSyncers && BridgeSyncMaxSyncers <= NodeToSyncerState.size() + (vertical ? 0 : numKeptSlots);
    };

    std::optional<size_t> numReconcilersCounted;
    auto numReconcilers = [&]() -> size_t& {
        if (!numReconcilersCounted) {
            numReconcilersCounted.emplace(0);
            for (const auto& [targetGroupId, syncerState] : TargetGroupToSyncerState) {
                *numReconcilersCounted += std::ranges::any_of(syncerState.NodeIds | std::views::values,
                    [](const auto& item) { return item.Mode == ESyncerMode::Reconcile; });
            }
        }
        return *numReconcilersCounted;
    };

    TMonotonic retryAt = TMonotonic::Max();
    // groups being made fully bridged ones take the slots left by the piles getting back, which regain redundancy
    for (const bool upgradePass : {false, true}) {
        auto it = only ? decltype(SyncersRequiringAction)::TIterator(only) : SyncersRequiringAction.begin();
        const auto end = only ? std::next(it) : SyncersRequiringAction.end();
        for (; it != end; ) {
            TSyncerState& syncerState = *it++;

            const bool vertical = VerticalSyncTargets.contains(syncerState.TargetGroupId);
            if (limitReached(vertical) && !StaticGroups.contains(syncerState.BridgeProxyGroupId)) {
                break; // only syncers of static groups don't wait, and they are all ahead
            }
            if (vertical && !upgradePass) {
                verticalSyncers.push_back(&syncerState);
            }
            if (syncerState.InCommit || syncerState.NodeIds) { // can't happen
                Y_FAIL_S("InCommit# " << syncerState.InCommit
                    << " NodeIds# " << FormatList(syncerState.NodeIds | std::views::keys));
            }
            if (now < syncerState.NotBefore) {
                retryAt = Min(retryAt, syncerState.NotBefore);
                continue; // the syncer has failed recently, it is started later
            }
            if (IsSyncTargetDropped(syncerState)) {
                continue; // the target is going away
            }

            const NKikimrBlobStorage::TGroupInfo *bridgeGroupInfo = nullptr;
            const TGroupInfo *proxyGroup = FindGroup(syncerState.BridgeProxyGroupId);
            bool poolBridgeMode = true;
            if (const TGroupInfo *group = proxyGroup) {
                Y_ABORT_UNLESS(group->BridgeGroupInfo);
                Y_ABORT_UNLESS(group->BridgeGroupInfo->HasBridgeGroupState());
                bridgeGroupInfo = &group->BridgeGroupInfo.value();
                if (const auto it = StoragePools.find(group->StoragePoolId); it != StoragePools.end()) {
                    poolBridgeMode = it->second.BridgeMode;
                }
            } else if (const auto it = StaticGroups.find(syncerState.BridgeProxyGroupId); it != StaticGroups.end()) {
                const auto& group = it->second.Info->Group;
                Y_ABORT_UNLESS(group);
                Y_ABORT_UNLESS(group->HasBridgeGroupState());
                bridgeGroupInfo = &group.value();
            } else {
                Y_DEBUG_ABORT();
                continue;
            }

            const auto& state = bridgeGroupInfo->GetBridgeGroupState();
            const TBridgePileId authorityPileId = NBridge::GetAuthorityPileId(state);
            // parts of the group being made fully bridged one get synced in synchronized piles too
            const bool upgrading = poolBridgeMode && state.GetAuthorityPileId();
            if (upgradePass && !upgrading) {
                continue; // the group isn't being made a fully bridged one, so this pass has nothing to do for it
            }
            for (size_t pileIndex = 0; pileIndex < state.PileSize(); ++pileIndex) {
                const auto bridgePileId = TBridgePileId::FromPileIndex(pileIndex);
                const auto *bridgePile = BridgeInfo->FindPile(bridgePileId);
                const bool upgradeSync = upgrading && bridgePile &&
                    bridgePile->State == NKikimrBridge::TClusterState::SYNCHRONIZED;
                // the part of HOT_STANDBY pile is reconciled with its source from time to time, with its stage left as
                // it is
                const bool reconcile = bridgePile && bridgePile->State == NKikimrBridge::TClusterState::HOT_STANDBY;
                if (!bridgePile || (!upgradeSync && !reconcile &&
                        bridgePile->State != NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_2)) {
                    continue; // can't start syncing yet
                }

                const auto *groupPile = NBridge::GetGroupPile(state, bridgePileId);
                if (!groupPile) {
                    continue; // the group has no part in this pile
                }
                const auto& pile = *groupPile;
                const auto targetGroupId = TGroupId::FromProto(&pile, &NKikimrBridge::TGroupState::TPile::GetGroupId);
                if (targetGroupId != syncerState.TargetGroupId) {
                    continue;
                }
                const auto* target = FindGroup(targetGroupId);
                if (target && target->IsBackupPileMemberAwaitingConfig()) {
                    continue; // wait for the depot to fence writers using the previous generation
                }
                if (pile.GetStage() == NKikimrBridge::TGroupState::SYNCED) {
                    continue; // this group is synced
                }
                const auto *pss = FindPileSyncState(bridgePileId);
                if (pss && pile.GetBecameUnsyncedGeneration() < pss->GetBecameUnsyncedGeneration()) {
                    // the part is not reset for the current sync of the pile yet, its stage and generation are the ones
                    // writers that skip the pile may be using; TTxCheckUnsynced (or distconf for static groups) resets it
                    continue;
                }

                if (upgradeSync != upgradePass) {
                    continue;
                }

                // the part of the pile switched to NOT_SYNCHRONIZED_2 right from HOT_STANDBY is synced by reconciliation,
                // if it has missed anything at all
                const bool promotedFromStandby = proxyGroup &&
                    bridgePile->State == NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_2 &&
                    pss && pss->GetFromHotStandby() &&
                    pile.GetStage() == NKikimrBridge::TGroupState::WRITE_KEEP_BARRIER_DONOTKEEP_DATA;
                ESyncerMode mode = ESyncerMode::Sync;

                if (reconcile) {
                    if (bridgePileId == authorityPileId || syncerState.StandbyDirty == EStandbyDirty::None) {
                        continue; // the authority part takes no background writes; or the part has missed nothing
                    } else if (now < syncerState.StandbyNotBefore) {
                        retryAt = Min(retryAt, syncerState.StandbyNotBefore);
                        continue;
                    } else if (MaxStandbyReconcilers <= numReconcilers()) {
                        continue; // it waits for a running pass to finish
                    }
                    mode = ESyncerMode::Reconcile;
                } else if (promotedFromStandby) {
                    // Whether the part has missed anything is known when every node has resolved its background writes
                    // made before the fence, and the client writes they copy. Each miss is reported when the client
                    // write is over, so the pass started after it finds the write in the source.
                    if (!syncerState.StandbySealDone) {
                        if (!syncerState.StandbySealId) {
                            StartStandbySeal(syncerState, *proxyGroup, now, nodesToUpdate);
                        }
                        if (const TMonotonic waitUntil = AdvanceStandbySeal(syncerState, now, nodesToUpdate);
                                syncerState.StandbySealPendingNodes || syncerState.StandbyWritersUnknown) {
                            retryAt = Min(retryAt, waitUntil);
                            continue;
                        }
                        syncerState.StandbySealDone = true;
                        StandbySealingTargets.erase(targetGroupId);
                    }
                    if (syncerState.StandbyDirty == EStandbyDirty::None) {
                        CommitStandbyPromotion(syncerState, syncerState.BridgeProxyGroupId, *proxyGroup);
                        break; // the entry is in commit now
                    }
                    mode = ESyncerMode::Promote;
                }

                // pick the pile to sync from, the primary one preferably; only the part of the synchronized pile is sure to
                // hold everything written to the group, as the pile that has been out may show the SYNCED stage of its
                // previous sync until it gets reset
                auto isSource = [&](TBridgePileId bridgePileId, const NKikimrBridge::TGroupState::TPile& pile) {
                    const auto *bridgePile = BridgeInfo->FindPile(bridgePileId);
                    return bridgePile && bridgePile->State == NKikimrBridge::TClusterState::SYNCHRONIZED &&
                        pile.GetStage() == NKikimrBridge::TGroupState::SYNCED;
                };
                const NKikimrBridge::TGroupState::TPile *source = nullptr;
                if (authorityPileId) {
                    // the group relies on this part solely, it can't be synced while its pile is out
                    const auto *authorityPile = BridgeInfo->FindPile(authorityPileId);
                    source = NBridge::GetGroupPile(state, authorityPileId);
                    if (!authorityPile || !NBridge::PileStateTraits(authorityPile->State).RequiresDataQuorum || !source ||
                            source->GetStage() != NKikimrBridge::TGroupState::SYNCED) {
                        continue;
                    }
                } else if (const auto *primary = BridgeInfo->PrimaryPile) {
                    source = NBridge::GetGroupPile(state, primary->BridgePileId);
                    if (source && !isSource(primary->BridgePileId, *source)) {
                        source = nullptr;
                    }
                }
                if (!source) {
                    source = NBridge::FindGroupPile(state, isSource);
                }
                std::optional<TGroupId> sourceGroupId;
                if (source) {
                    sourceGroupId.emplace(TGroupId::FromProto(source, &NKikimrBridge::TGroupState::TPile::GetGroupId));
                }
                if (!sourceGroupId) {
                    // can't find origin group
                    Y_DEBUG_ABORT();
                    continue;
                }

                // find available nodes
                std::vector<TNodeId> nodes;
                if (target && target->IsBackupPileMember()) {
                    for (const auto nodeId : bridgePile->StaticNodeIds) {
                        if (const auto* node = FindNode(nodeId); node && node->Registered) {
                            nodes.push_back(nodeId);
                        }
                    }
                } else if (target) {
                    for (const auto& vdisk : target->VDisksInGroup) {
                        nodes.push_back(vdisk->VSlotId.NodeId);
                    }
                } else if (const auto it = StaticGroups.find(targetGroupId); it != StaticGroups.end()) {
                    for (const auto& actorId : it->second.Info->GetDynamicInfo().ServiceIdForOrderNumber) {
                        nodes.push_back(actorId.NodeId());
                    }
                } else {
                    Y_ABORT();
                }
                if (nodes.empty()) {
                    for (const auto& [nodeId, node] : Nodes) {
                        nodes.push_back(nodeId);
                    }
                }
                auto pred = [&](TNodeId nodeId) {
                    const TNodeInfo *nodeInfo = FindNode(nodeId);
                    return !nodeInfo || !nodeInfo->Registered;
                };
                std::erase_if(nodes, pred);
                if (nodes.empty()) {
                    YDB_LOG_DEBUG("ProcessSyncers: no nodes to start syncer",
                        {"marker", "BSCBR02"},
                        {"targetGroupId", targetGroupId},
                        {"sourceGroupId", *sourceGroupId});
                    continue;
                }

                // pick a random one of the nodes having the fewest syncers, so that syncers run on as many nodes as possible
                size_t minSyncers = Max<size_t>();
                std::vector<TNodeId> leastLoadedNodes;
                for (TNodeId candidateId : nodes) {
                    size_t numSyncers = 0;
                    for (auto jt = NodeToSyncerState.lower_bound({candidateId, nullptr}); jt != NodeToSyncerState.end() &&
                            std::get<0>(*jt) == candidateId; ++jt) {
                        ++numSyncers;
                    }
                    if (numSyncers < minSyncers) {
                        minSyncers = numSyncers;
                        leastLoadedNodes.clear();
                    }
                    if (numSyncers == minSyncers) {
                        leastLoadedNodes.push_back(candidateId);
                    }
                }
                const TNodeId nodeId = leastLoadedNodes[RandomNumber(leastLoadedNodes.size())];

                YDB_LOG_DEBUG("ProcessSyncers: starting syncer",
                    {"marker", "BSCBR03"},
                    {"targetGroupId", targetGroupId},
                    {"sourceGroupId", *sourceGroupId},
                    {"nodes", nodes},
                    {"nodeId", nodeId},
                    {"groupPile", pile});

                SysViewChangedGroups.insert(targetGroupId);
                auto& perNodeInfo = syncerState.NodeIds[nodeId];
                perNodeInfo = {
                    .SourceGroupId = *sourceGroupId,
                    .AssignmentId = MakeSyncerAssignmentId(),
                    .Mode = mode,
                };
                if (mode != ESyncerMode::Sync) {
                    // what is missed from now on is repaired by the next pass
                    perNodeInfo.Repairs = std::exchange(syncerState.StandbyDirty, EStandbyDirty::None);
                    if (perNodeInfo.Repairs == EStandbyDirty::Data) {
                        syncerState.StandbyScanCurrent = false;
                    }
                    numReconcilers() += mode == ESyncerMode::Reconcile;
                } else {
                    syncerState.StandbyScanCurrent.reset();
                }
                if (mode == ESyncerMode::Promote) {
                    syncerState.StandbySealId = 0; // the pass is followed by a seal of its own
                    syncerState.StandbySealDone = false;
                }
                NodeToSyncerState.emplace(nodeId, &syncerState);
                BridgeSyncNodeRatesDirty = true;
                nodesToUpdate.insert(nodeId);
                syncerState.Unlink();
                numKeptSlots -= vertical;
            }
        }
    }

    for (TSyncerState *syncerState : verticalSyncers) {
        if (!syncerState->Empty()) {
            EnqueueSyncer(*syncerState); // it can't be started now, so its slot goes to the others
        }
    }

    if (retryAt < SyncersRetryAt) {
        SyncersRetryAt = retryAt;
        TActivationContext::Schedule(retryAt, new IEventHandle(TEvPrivate::EvRetrySyncers, 0, SelfId(), {}, nullptr, 0));
    }

    // One barrier covers all seals started in this batch, after the proxy generations were fenced.
    if (std::exchange(StandbyLeaseSyncNeeded, false) && StandbyBrokerPipe) {
        auto request = MakeHolder<NNodeBroker::TEvNodeBroker::TEvSyncNodesRequest>();
        request->Record.SetSeqNo(StandbySubscription);
        NTabletPipe::SendData(SelfId(), StandbyBrokerPipe, request.Release(), NextStandbySealId);
    }
    UpdateBridgeSyncNodeRates(nodesToUpdate);
    SendSyncersToNodes(nodesToUpdate);
}

void TBlobStorageController::SendSyncersToNodes(const THashSet<TNodeId>& nodeIds) {
    for (TNodeId nodeId : nodeIds) {
        auto ev = std::make_unique<TEvBlobStorage::TEvControllerNodeServiceSetUpdate>();
        TSet<TGroupId> groupIdsToRead;
        SerializeSyncers(nodeId, &ev->Record, groupIdsToRead);
        FillBridgeSyncNodeRate(nodeId, &ev->Record);
        ReadGroups(groupIdsToRead, false, ev.get(), nodeId);
        AddStandbySeals(nodeId, &ev->Record);
        YDB_LOG_DEBUG("SendSyncersToNodes: sending an update",
            {"marker", "BSCBR09"},
            {"nodeId", nodeId},
            {"record", ev->Record});
        SendToWarden(nodeId, std::move(ev), 0);
    }
}

bool TBlobStorageController::IsNodeHostingSyncers(TNodeId nodeId) const {
    const auto it = NodeToSyncerState.lower_bound({nodeId, nullptr});
    return it != NodeToSyncerState.end() && std::get<0>(*it) == nodeId;
}

void TBlobStorageController::UpdateBridgeSyncNodeRates(const THashSet<TNodeId>& nodesToUpdate) {
    if (!BridgeSyncNodeRatesDirty || TActivationContext::Monotonic() < LoadedAt + SyncerReportingTime) {
        return; // while nodes are still reporting their syncers, any share would exceed the limit
    }
    BridgeSyncNodeRatesDirty = false;

    // syncers of disconnected nodes count until they get dropped, as they may still be running
    std::vector<TNodeId> hostingNodes;
    for (auto it = NodeToSyncerState.begin(); it != NodeToSyncerState.end();
            it = NodeToSyncerState.lower_bound({std::get<0>(*it) + 1, nullptr})) {
        hostingNodes.push_back(std::get<0>(*it));
    }
    const ui64 rate = BridgeSyncTotalRate && !hostingNodes.empty()
        ? Max<ui64>(BridgeSyncTotalRate / hostingNodes.size(), 1)
        : 0;
    BridgeSyncNodeRate = rate;

    // nodes from nodesToUpdate get the rate along with their syncers
    std::vector<TNodeId> changedNodes;
    for (TNodeId nodeId : hostingNodes) {
        // a node not known to have got any rate may still run on the share got from the previous BSC instance
        if (const auto it = SentBridgeSyncNodeRates.find(nodeId);
                (it == SentBridgeSyncNodeRates.end() || it->second != rate) && !nodesToUpdate.contains(nodeId)) {
            changedNodes.push_back(nodeId);
        }
    }
    for (const auto& [nodeId, sentRate] : SentBridgeSyncNodeRates) {
        if (sentRate && !IsNodeHostingSyncers(nodeId) && !nodesToUpdate.contains(nodeId)) {
            changedNodes.push_back(nodeId);
        }
    }

    for (TNodeId nodeId : changedNodes) {
        auto ev = std::make_unique<TEvBlobStorage::TEvControllerNodeServiceSetUpdate>();
        FillBridgeSyncNodeRate(nodeId, &ev->Record);
        YDB_LOG_DEBUG("UpdateBridgeSyncNodeRates: sending an update",
            {"marker", "BSCBR14"},
            {"nodeId", nodeId},
            {"record", ev->Record});
        SendToWarden(nodeId, std::move(ev), 0);
    }
}

void TBlobStorageController::FillBridgeSyncNodeRate(TNodeId nodeId,
        NKikimrBlobStorage::TEvControllerNodeServiceSetUpdate *update) {
    update->SetControllerGeneration(Executor()->Generation());
    if (!BridgeSyncNodeRate) {
        update->SetKeepBridgeSyncNodeRate(true);
        return;
    }
    const ui64 rate = IsNodeHostingSyncers(nodeId) ? *BridgeSyncNodeRate : 0;
    update->SetBridgeSyncNodeRateBytesPerSecond(rate);
    SentBridgeSyncNodeRates[nodeId] = rate;
}

void TBlobStorageController::MarkAllStandbyDirty() {
    for (auto& [targetGroupId, syncerState] : TargetGroupToSyncerState) {
        MarkStandbyDirty(syncerState, EStandbyDirty::Data);
    }
}

void TBlobStorageController::WatchStandbyLeases() {
    if (!StandbyBrokerPipe && BridgeInfo && AppData()->DynamicNameserviceConfig) {
        ++StandbySubscription;
        StandbyBrokerPipe = Register(NTabletPipe::CreateClient(SelfId(), MakeNodeBrokerID(), NTabletPipe::TClientConfig{}));
    }
}

void TBlobStorageController::ForgetStandbyLeases() {
    if (StandbyBrokerPipe) {
        NTabletPipe::CloseAndForgetClient(SelfId(), StandbyBrokerPipe);
    }
    RetiredDynamicWriters.clear();
}

void TBlobStorageController::Handle(NNodeBroker::TEvNodeBroker::TEvUpdateNodes::TPtr& ev) {
    const auto& record = ev->Get()->GetRecord();
    if (!StandbyBrokerPipe || record.GetSeqNo() != StandbySubscription) {
        return;
    }
    // Never infer expiration from absence, a local clock, or a missed heartbeat. Even an ID
    // reissued and retired again while in standby gets a new serial beyond the original cutoff.
    const auto& dyn = AppData()->DynamicNameserviceConfig;
    for (const auto& update : record.GetUpdates()) {
        if (update.HasNode()) {
            RetiredDynamicWriters.erase(update.GetNode().GetNodeId());
        } else if (update.HasRemovedNode() || update.HasExpiredNode()) {
            const TNodeId id = update.HasRemovedNode() ? update.GetRemovedNode() : update.GetExpiredNode();
            if (dyn && id > dyn->MaxStaticNodeId && id >= dyn->MinDynamicNodeId && id <= dyn->MaxDynamicNodeId &&
                    FindNode(id)) {
                RetiredDynamicWriters[id] = ++StandbyLeaseSerial;
            }
        }
    }
}

void TBlobStorageController::Handle(NNodeBroker::TEvNodeBroker::TEvSyncNodesResponse::TPtr& ev) {
    if (!StandbyBrokerPipe || ev->Get()->Record.GetSeqNo() != StandbySubscription) {
        return;
    }
    // Node Broker delivers all preceding changes on the subscription before this reply.
    // Until the reply arrives the ordinary seal timeout and thorough pass remain in force.
    bool changed = false;
    for (const auto target : StandbySealingTargets) {
        auto it = TargetGroupToSyncerState.find(target);
        if (it == TargetGroupToSyncerState.end()) {
            continue;
        }
        auto& state = it->second;
        if (!state.StandbySealId || state.StandbySealId > ev->Cookie || state.StandbySealDone) {
            continue;
        }
        for (const auto& [id, serial] : RetiredDynamicWriters) {
            const auto* node = FindNode(id);
            if (serial <= state.StandbyLeaseCutoff && node && !node->ConnectedServerId && !node->Registered) {
                changed |= state.StandbySealPendingNodes.erase(id) != 0;
            }
        }
    }
    if (changed) {
        ScheduleSyncers();
    }
}

void TBlobStorageController::OnStandbyWriterLost(TNodeId nodeId) {
    WatchStandbyLeases();
    RetiredDynamicWriters.erase(nodeId);
    for (auto& [targetGroupId, syncerState] : TargetGroupToSyncerState) {
        syncerState.StandbyRetiredNodes.erase(nodeId);
        syncerState.StandbySealSentNodes.erase(nodeId); // it is asked again when it registers
        syncerState.StandbySealFlushSentNodes.erase(nodeId);
    }
}

void TBlobStorageController::OnStandbyWriterRegistered(TNodeId nodeId,
        NKikimrBlobStorage::TEvControllerNodeServiceSetUpdate *response) {
    RetiredDynamicWriters.erase(nodeId);
    for (auto& [targetGroupId, syncerState] : TargetGroupToSyncerState) {
        syncerState.StandbyRetiredNodes.erase(nodeId);
        syncerState.StandbySealExcludedNodes.erase(nodeId);
    }
    // the node may have written to the part with the configuration it has got before the seal started, and it is not
    // counted in the seal unless it was lost
    for (const TGroupId targetGroupId : StandbySealingTargets) {
        if (const auto it = TargetGroupToSyncerState.find(targetGroupId); it != TargetGroupToSyncerState.end() &&
                it->second.StandbySealId && !it->second.StandbySealDone) {
            it->second.StandbySealPendingNodes.insert(nodeId);
        }
    }
    AddStandbySeals(nodeId, response);
}

void TBlobStorageController::StartStandbySeal(TSyncerState& syncerState, const TGroupInfo& proxyGroup, TMonotonic now,
        THashSet<TNodeId>& nodesToUpdate) {
    syncerState.StandbySealId = ++NextStandbySealId;
    syncerState.StandbySealGeneration = proxyGroup.Generation;
    syncerState.StandbySealDone = false;
    syncerState.StandbySealStarted = now;
    syncerState.StandbySealPendingNodes.clear();
    syncerState.StandbySealSentNodes.clear();
    syncerState.StandbySealFlushSentNodes.clear();
    syncerState.StandbySealFlushing = false;
    // Even a node disconnected before HOT_STANDBY can learn the new group generation from a VDisk
    // and write without reporting misses to BSC. Wait for it to register or time out like any lost writer.
    for (const auto& [nodeId, node] : Nodes) {
        // Direct GetGroup requests without a NodeWarden create an entry for node zero, which cannot write.
        if (nodeId && !syncerState.StandbySealExcludedNodes.contains(nodeId) &&
                !syncerState.StandbyRetiredNodes.contains(nodeId)) {
            syncerState.StandbySealPendingNodes.insert(nodeId);
            if (const auto it = RetiredDynamicWriters.find(nodeId); it != RetiredDynamicWriters.end() &&
                    it->second <= syncerState.StandbyLeaseCutoff && !node.ConnectedServerId && !node.Registered) {
                StandbyLeaseSyncNeeded = true;
            }
            if (node.Registered) {
                nodesToUpdate.insert(nodeId);
            }
        }
    }
    StandbySealingTargets.insert(syncerState.TargetGroupId);
}

TMonotonic TBlobStorageController::AdvanceStandbySeal(TSyncerState& syncerState, TMonotonic now,
        THashSet<TNodeId>& nodesToUpdate) {
    TMonotonic waitUntil = TMonotonic::Max();
    std::vector<TNodeId> givenUp;
    auto expired = [&](TMonotonic since) {
        const TMonotonic deadline = Max(since, syncerState.StandbySealStarted) + StandbySealTimeout;
        if (now < deadline) {
            waitUntil = Min(waitUntil, deadline);
            return false;
        }
        return true;
    };
    for (const TNodeId nodeId : syncerState.StandbySealPendingNodes) {
        const TNodeInfo *node = FindNode(nodeId);
        if (node && (node->Registered || node->DisconnectedTimestampMono == TMonotonic::Max())) {
            // the node answers (or it is registering), and it is asked to flush in a while
            if (!syncerState.StandbySealFlushing && expired(TMonotonic::Zero())) {
                syncerState.StandbySealFlushing = true;
            }
            if (syncerState.StandbySealFlushing && node->Registered &&
                    !syncerState.StandbySealFlushSentNodes.contains(nodeId)) {
                nodesToUpdate.insert(nodeId);
            }
        } else if (expired(node ? node->DisconnectedTimestampMono : TMonotonic::Zero())) {
            givenUp.push_back(nodeId);
        }
    }
    const bool unknownGivenUp = syncerState.StandbyWritersUnknown && expired(TMonotonic::Zero());
    if (givenUp.empty() && !unknownGivenUp) {
        return waitUntil;
    }

    // The thorough pass made after the fence finds what these nodes have written before it, as they have had the time
    // to finish their client writes, which are in the source then; they can't write to the group with older generation
    // anymore, and they are not waited for during this promotion, unless they register.
    YDB_LOG_NOTICE("standby seal gives up unreachable writers",
        {"marker", "BSCBR22"},
        {"targetGroupId", syncerState.TargetGroupId},
        {"nodes", givenUp},
        {"writersUnknown", unknownGivenUp});
    for (const TNodeId nodeId : givenUp) {
        syncerState.StandbySealPendingNodes.erase(nodeId);
        syncerState.StandbySealExcludedNodes.insert(nodeId);
    }
    if (unknownGivenUp) {
        syncerState.StandbyWritersUnknown = false;
    }
    MarkStandbyDirty(syncerState, EStandbyDirty::Data);
    return waitUntil;
}

void TBlobStorageController::AddStandbySeals(TNodeId nodeId, NKikimrBlobStorage::TEvControllerNodeServiceSetUpdate *update) {
    const TNodeInfo *node = FindNode(nodeId);
    if (!node || !node->Registered) {
        return;
    }
    for (auto it = StandbySealingTargets.begin(); it != StandbySealingTargets.end(); ) {
        const auto jt = TargetGroupToSyncerState.find(*it);
        if (jt == TargetGroupToSyncerState.end() || !jt->second.StandbySealId || jt->second.StandbySealDone) {
            StandbySealingTargets.erase(it++); // the seal is over
            continue;
        }
        TSyncerState& syncerState = jt->second;
        const bool flush = syncerState.StandbySealFlushing;
        if (syncerState.StandbySealPendingNodes.contains(nodeId) &&
                (!syncerState.StandbySealSentNodes.contains(nodeId) ||
                    (flush && !syncerState.StandbySealFlushSentNodes.contains(nodeId)))) {
            syncerState.StandbySealSentNodes.insert(nodeId);
            if (flush) {
                syncerState.StandbySealFlushSentNodes.insert(nodeId);
            }
            auto *seal = update->AddStandbySeals();
            using T = std::decay_t<decltype(*seal)>;
            syncerState.BridgeProxyGroupId.CopyToProto(seal, &T::SetBridgeProxyGroupId);
            seal->SetBridgeProxyGroupGeneration(syncerState.StandbySealGeneration);
            syncerState.TargetGroupId.CopyToProto(seal, &T::SetTargetGroupId);
            seal->SetSealId(syncerState.StandbySealId);
            if (flush) {
                seal->SetFlush(true);
            }
        }
        ++it;
    }
}

ui64 TBlobStorageController::MakeSyncerAssignmentId() {
    return static_cast<ui64>(Executor()->Generation()) << 32 | ++NextSyncerAssignmentId;
}

void TBlobStorageController::CommitBridgeGroupStage(TSyncerState& syncerState, TGroupId groupId, ui32 generation,
        NKikimrBlobStorage::TGroupInfo bridgeGroupInfo, bool staticGroup) {
    syncerState.InCommit = true; // we are committing syncer state right now
    syncerState.Unlink();
    if (staticGroup) {
        UpdateStaticGroupBridgeGroupInfo(groupId, generation, std::move(bridgeGroupInfo), syncerState.TargetGroupId);
    } else {
        Execute(std::make_unique<TTxUpdateBridgeGroupInfo>(this, groupId, generation, std::move(bridgeGroupInfo),
            syncerState.TargetGroupId));
    }
}

void TBlobStorageController::CommitStandbyPromotion(TSyncerState& syncerState, TGroupId groupId, const TGroupInfo& group) {
    YDB_LOG_INFO("part promoted from HOT_STANDBY is synced",
        {"marker", "BSCBR23"},
        {"groupId", groupId},
        {"targetGroupId", syncerState.TargetGroupId});

    NKikimrBlobStorage::TGroupInfo bridgeGroupInfo(*group.BridgeGroupInfo);
    auto *pile = NBridge::FindGroupPileByGroupId(bridgeGroupInfo.MutableBridgeGroupState(), syncerState.TargetGroupId);
    Y_ABORT_UNLESS(pile);
    pile->SetStage(NKikimrBridge::TGroupState::SYNCED);

    std::vector<TTxUpdateBridgeSyncState::TGroupStateUpdate> updates;
    updates.emplace_back(syncerState.TargetGroupId, TTxUpdateBridgeSyncState::TChangeStage{});
    CommitBridgeGroupStage(syncerState, groupId, group.Generation, std::move(bridgeGroupInfo), false);
    Execute(std::make_unique<TTxUpdateBridgeSyncState>(this, std::move(updates), TActivationContext::Now()));
}

bool TBlobStorageController::IsSyncTargetDropped(const TSyncerState& syncerState) {
    if (StaticGroups.contains(syncerState.BridgeProxyGroupId)) {
        return false;
    }
    const TGroupInfo *group = FindGroup(syncerState.BridgeProxyGroupId);
    const TGroupInfo *target = FindGroup(syncerState.TargetGroupId);
    if (!group || !group->BridgeGroupInfo || !target || !target->BridgePileId) {
        return true; // it isn't a sync target anymore, but the transaction is not completed yet (see CommitSyncerUpdates)
    }
    const auto it = StoragePools.find(group->StoragePoolId);
    return it != StoragePools.end() && group->IsBridgePartDropped(target->BridgePileId, it->second.BridgeMode);
}

void TBlobStorageController::SerializeSyncers(TNodeId nodeId, NKikimrBlobStorage::TEvControllerNodeServiceSetUpdate *update,
        TSet<TGroupId>& groupIdsToRead) {
    for (auto it = NodeToSyncerState.lower_bound({nodeId, nullptr}); it != NodeToSyncerState.end() && std::get<0>(*it) == nodeId; ++it) {
        const auto& [nodeId, syncerState] = *it;

        // The syncer holds its slot and the share of the rate until the transaction dropping the part completes, while the
        // changed groups are visible already. The node must not run the syncer with the new group generation, as its report
        // coming after the slot has been given to others would look valid.
        if (IsSyncTargetDropped(*syncerState)) {
            continue;
        }

        const auto jt = syncerState->NodeIds.find(nodeId);
        Y_ABORT_UNLESS(jt != syncerState->NodeIds.end());
        const TGroupId sourceGroupId = jt->second.SourceGroupId;

        auto *syncer = update->AddSyncers();
        using T = std::decay_t<decltype(*syncer)>;

        syncerState->BridgeProxyGroupId.CopyToProto(syncer, &T::SetBridgeProxyGroupId);
        sourceGroupId.CopyToProto(syncer, &T::SetSourceGroupId);
        syncerState->TargetGroupId.CopyToProto(syncer, &T::SetTargetGroupId);
        if (jt->second.Mode != ESyncerMode::Sync) {
            syncer->SetReconcile(true);
            syncer->SetThorough(jt->second.Repairs == EStandbyDirty::Data);
        }
        if (jt->second.AssignmentId) {
            syncer->SetAssignmentId(jt->second.AssignmentId);
        }

        if (const TGroupInfo *group = FindGroup(syncerState->BridgeProxyGroupId)) {
            syncer->SetBridgeProxyGroupGeneration(group->Generation);
            groupIdsToRead.insert({
                syncerState->BridgeProxyGroupId,
                syncerState->TargetGroupId,
                sourceGroupId,
            });
        } else if (const auto it = StaticGroups.find(syncerState->BridgeProxyGroupId); it != StaticGroups.end()) {
            syncer->SetBridgeProxyGroupGeneration(it->second.Info->GroupGeneration);
        } else {
            Y_DEBUG_ABORT();
            continue;
        }
    }
    update->SetUpdateSyncers(true);
}

void TBlobStorageController::Handle(TEvBlobStorage::TEvControllerUpdateSyncerState::TPtr ev) {
    const TNodeId nodeId = ev->Sender.NodeId();
    YDB_LOG_DEBUG("TEvControllerUpdateSyncerState",
        {"marker", "BSCBR04"},
        {"nodeId", nodeId},
        {"msg", ev->Get()->Record});
    for (const auto& item : ev->Get()->Record.GetStandbyDirty()) {
        const auto targetGroupId = TGroupId::FromProto(&item, &std::decay_t<decltype(item)>::GetTargetGroupId);
        if (const auto it = TargetGroupToSyncerState.find(targetGroupId); it != TargetGroupToSyncerState.end()) {
            if (it->second.StandbyDirty == EStandbyDirty::None) {
                ScheduleSyncers();
            }
            MarkStandbyDirty(it->second, item.GetData() ? EStandbyDirty::Data : EStandbyDirty::Garbage);
        }
    }
    // the marks of the node come before its seals, in this message or in a previous one
    for (const auto& item : ev->Get()->Record.GetStandbySealed()) {
        const auto targetGroupId = TGroupId::FromProto(&item, &std::decay_t<decltype(item)>::GetTargetGroupId);
        if (const auto it = TargetGroupToSyncerState.find(targetGroupId); it != TargetGroupToSyncerState.end() &&
                it->second.StandbySealId == item.GetSealId()) {
            if (it->second.StandbySealPendingNodes.erase(nodeId) && it->second.StandbySealPendingNodes.empty()) {
                ScheduleSyncers();
            }
        }
    }
    TSet<TGroupId> groupIdsToRead;
    ApplySyncerState(nodeId, ev->Get()->Record, groupIdsToRead, false);
    if (groupIdsToRead) {
        auto update = std::make_unique<TEvBlobStorage::TEvControllerNodeServiceSetUpdate>();
        ReadGroups(groupIdsToRead, false, update.get(), nodeId);
        YDB_LOG_DEBUG("TEvControllerUpdateSyncerState: sending update",
            {"marker", "BSCBR05"},
            {"msg", update->Record});
        SendToWarden(nodeId, std::move(update), 0);
    }
}

void TBlobStorageController::RenderBridge(IOutputStream& out) {
    RenderHeader(out);

    HTML(out) {
        if (PileOverridesError) {
            DIV_CLASS("alert alert-danger") {
                out << "Storage pool pile overrides of StorageConfig are not applied, the previous ones (of StorageConfig"
                    " generation " << (AppliedPileOverrides ? AppliedPileOverrides->GetStorageConfigGeneration() : 0)
                    << ") are in effect: ";
                out << *PileOverridesError;
            }
        }

        TAG(TH3) {
            out << "Working syncers";
        }

        TABLE_CLASS("table") {
            TABLEHEAD() {
                TABLER() {
                    TABLEH() { out << "Bridge proxy group id"; }
                    TABLEH() { out << "Target group id"; }
                    TABLEH() { out << "State"; }
                    TABLEH() { out << "Node id"; }
                    TABLEH() { out << "Source group id"; }
                    TABLEH() { out << "Progress"; }
                    TABLEH() { out << "Bytes"; }
                    TABLEH() { out << "Blobs"; }
                    TABLEH() { out << "Left to copy"; }
                    TABLEH() { out << "Copy rate"; }
                }
            }
            TABLEBODY() {
                static const char *bytesSuffixes[] = {"B", "KiB", "MiB", "GiB", "TiB", nullptr};
                for (auto& [targetGroupId, syncerState] : TargetGroupToSyncerState) {
                    TString state;
                    std::optional<TBridgeSyncRemaining> remaining;
                    auto scanPiles = [&](auto& info) {
                        if (!info) {
                            return;
                        }
                        if (const auto *pile = NBridge::FindGroupPileByGroupId(info->GetBridgeGroupState(), targetGroupId)) {
                            remaining = GetBridgeSyncRemaining(*pile);
                            state = NKikimrBridge::TGroupState::EStage_Name(pile->GetStage());
                        }
                    };
                    auto outCopy = [&] {
                        TABLED() {
                            if (remaining) {
                                if (!remaining->Complete) {
                                    out << "&ge;";
                                }
                                FormatHumanReadable(out, remaining->Bytes, 1024, 1, bytesSuffixes);
                            } else {
                                out << "-";
                            }
                        }
                        TABLED() {
                            FormatHumanReadable(out, syncerState.CopyRate, 1024, 1, bytesSuffixes);
                            out << "/s";
                        }
                    };
                    if (const TGroupInfo *group = FindGroup(syncerState.BridgeProxyGroupId)) {
                        scanPiles(group->BridgeGroupInfo);
                    } else if (const auto it = StaticGroups.find(syncerState.BridgeProxyGroupId); it != StaticGroups.end()) {
                        scanPiles(it->second.Info->Group);
                    }

                    if (syncerState.NodeIds.empty()) {
                        TABLER() {
                            TABLED() { out << syncerState.BridgeProxyGroupId; }
                            TABLED() { out << targetGroupId; }
                            TABLED() { out << state; }
                            TABLED() { out << "-"; }
                            TABLED() { out << "-"; }
                            TABLED() { out << "-"; }
                            TABLED() { out << "-"; }
                            TABLED() { out << "-"; }
                            outCopy();
                        }
                    }
                    for (const auto& [nodeId, perNodeInfo] : syncerState.NodeIds) {
                        TABLER() {
                            TABLED() { out << syncerState.BridgeProxyGroupId; }
                            TABLED() { out << targetGroupId; }
                            TABLED() {
                                out << state;
                                if (perNodeInfo.Mode != ESyncerMode::Sync) {
                                    out << (perNodeInfo.Repairs == EStandbyDirty::Data ? " (thorough reconcile" : " (reconcile")
                                        << (perNodeInfo.Mode == ESyncerMode::Promote ? " to promote)" : ")");
                                }
                            }
                            TABLED() {
                                out << "<a href='/node/" << nodeId << "/actors/nodewarden#syncer-" << targetGroupId << "'>" << nodeId << "</a>";
                            }
                            TABLED() {
                                out << perNodeInfo.SourceGroupId;
                            }

                            auto& progress = perNodeInfo.Progress;
                            TABLED() {
                                if (progress.BytesTotal) {
                                    const int percent = 10'000 * progress.BytesDone / progress.BytesTotal;
                                    out << Sprintf("%d.%02d%%", percent / 100, percent % 100);
                                }
                            }
                            TABLED() {
                                FormatHumanReadable(out, progress.BytesDone, 1024, 1, bytesSuffixes);
                                out << '/';
                                FormatHumanReadable(out, progress.BytesTotal, 1024, 1, bytesSuffixes);
                                out << '(';
                                FormatHumanReadable(out, progress.BytesError, 1024, 1, bytesSuffixes);
                                out << ')';
                            }
                            TABLED() {
                                static const char *blobsSuffixes[] = {"", "K", "M", nullptr};
                                FormatHumanReadable(out, progress.BlobsDone, 1000, 1, blobsSuffixes);
                                out << '/';
                                FormatHumanReadable(out, progress.BlobsTotal, 1000, 1, blobsSuffixes);
                                out << '(';
                                FormatHumanReadable(out, progress.BlobsError, 1000, 1, blobsSuffixes);
                                out << ')';
                            }
                            outCopy();
                        }
                    }
                }
            }
        }
    }
}

void TBlobStorageController::ApplyStaticGroupUpdateForSyncers(std::map<TGroupId, TStaticGroupInfo>& prevStaticGroups) {
    // A pile reset can invalidate progress before the groups are updated.
    for (const auto& [targetGroupId, progress] : BridgeSyncProgress) {
        Y_UNUSED(progress);
        if (!GetBridgeSyncLastProgressTimestamp(targetGroupId)) {
            SysViewChangedGroups.insert(targetGroupId);
        }
    }
    // make a list of all currently unsynced groups
    THashSet<TGroupId> targetGroupsToDelete;
    for (const auto& [groupId, group] : prevStaticGroups) {
        if (group.Info && group.Info->Group && group.Info->Group->HasBridgeGroupState()) {
            NBridge::ForEachGroupPile(group.Info->Group->GetBridgeGroupState(), [&](TBridgePileId,
                    const NKikimrBridge::TGroupState::TPile& pile) {
                const auto targetGroupId = TGroupId::FromProto(&pile, &NKikimrBridge::TGroupState::TPile::GetGroupId);
                if (pile.GetStage() != NKikimrBridge::TGroupState::SYNCED) {
                    Y_ABORT_UNLESS(TargetGroupToSyncerState.contains(targetGroupId));
                    const bool inserted = targetGroupsToDelete.insert(targetGroupId).second;
                    Y_ABORT_UNLESS(inserted);
                } else {
                    Y_ABORT_UNLESS(!TargetGroupToSyncerState.contains(targetGroupId));
                }
            });
        }
    }

    // process fresh group list
    THashSet<TNodeId> nodesToUpdate;
    for (const auto& group : StorageConfig->GetBlobStorageConfig().GetServiceSet().GetGroups()) {
        if (group.HasBridgeGroupState()) {
            const auto groupId = TGroupId::FromProto(&group, &NKikimrBlobStorage::TGroupInfo::GetGroupID);
            const auto& bridgeGroupState = group.GetBridgeGroupState();
            NBridge::ForEachGroupPile(bridgeGroupState, [&](TBridgePileId, const NKikimrBridge::TGroupState::TPile& pile) {
                if (pile.GetStage() != NKikimrBridge::TGroupState::SYNCED) {
                    const auto targetGroupId = TGroupId::FromProto(&pile, &NKikimrBridge::TGroupState::TPile::GetGroupId);
                    const auto [it, inserted] = TargetGroupToSyncerState.try_emplace(targetGroupId, groupId,
                        targetGroupId);
                    if (inserted) {
                        EnqueueSyncer(it->second);
                    } else {
                        const size_t n = targetGroupsToDelete.erase(targetGroupId);
                        Y_ABORT_UNLESS(n == 1);

                        const auto prevIt = prevStaticGroups.find(it->second.BridgeProxyGroupId);
                        const auto curIt = StaticGroups.find(it->second.BridgeProxyGroupId);
                        if (prevIt != prevStaticGroups.end() && curIt != StaticGroups.end() &&
                                prevIt->second.Info->GroupGeneration < curIt->second.Info->GroupGeneration) {
                            // bridge proxy group generation has changed and hence we have to issue new command with
                            // the relevant generation
                            for (TNodeId nodeId : it->second.NodeIds | std::views::keys) {
                                YDB_LOG_DEBUG("Refreshing syncers with obsolete static group config",
                                    {"marker", "BSCBR01"},
                                    {"nodeId", nodeId},
                                    {"pile", pile},
                                    {"bridgeGroupState", bridgeGroupState});
                                nodesToUpdate.insert(nodeId);
                            }
                        }
                    }
                }
            });
        }
    }

    // remove obsolete entries; errors of the syncers of the targets gone (synced ones, or the parts in the pile removed)
    // are forgotten as well
    std::vector<TTxUpdateBridgeSyncState::TGroupStateUpdate> syncStateUpdates;
    for (const auto& [groupId, group] : prevStaticGroups) {
        Y_UNUSED(groupId);
        if (group.Info && group.Info->Group && group.Info->Group->HasBridgeGroupState()) {
            NBridge::ForEachGroupPile(group.Info->Group->GetBridgeGroupState(), [&](TBridgePileId,
                    const NKikimrBridge::TGroupState::TPile& previous) {
                const auto targetGroupId = TGroupId::FromProto(&previous, &NKikimrBridge::TGroupState::TPile::GetGroupId);
                const auto* current = FindBridgeSyncPile(targetGroupId);
                if (!current || current->GetBecameUnsyncedGeneration() != previous.GetBecameUnsyncedGeneration()) {
                    ForgetBridgeSyncProgress(targetGroupId, previous.GetBecameUnsyncedGeneration());
                } else if (current->GetStage() > previous.GetStage()) {
                    RecordBridgeSyncProgress(targetGroupId, current->GetBecameUnsyncedGeneration(), TActivationContext::Now());
                }
            });
        }
    }
    for (TGroupId targetGroupId : targetGroupsToDelete) {
        const auto it = TargetGroupToSyncerState.find(targetGroupId);
        Y_ABORT_UNLESS(it != TargetGroupToSyncerState.end());
        TSyncerState& syncerState = it->second;
        for (TNodeId nodeId : syncerState.NodeIds | std::views::keys) {
            const size_t n = NodeToSyncerState.erase({nodeId, &syncerState});
            BridgeSyncNodeRatesDirty = true;
            Y_ABORT_UNLESS(n == 1);
        }
        TargetGroupToSyncerState.erase(it);
        SysViewChangedGroups.insert(targetGroupId);
        if (BridgeSyncState.contains(targetGroupId)) {
            syncStateUpdates.push_back({targetGroupId, TTxUpdateBridgeSyncState::TChangeStage{}});
        }
    }
    if (!syncStateUpdates.empty()) {
        Execute(std::make_unique<TTxUpdateBridgeSyncState>(this, std::move(syncStateUpdates), TActivationContext::Now()));
    }

    // kick syncers for changed groups
    SendSyncersToNodes(nodesToUpdate);
}

void TBlobStorageController::CommitSyncerUpdates(TConfigState& state, TTransactionContext& txc) {
    // collect groups that are not sync targets anymore: deleted groups and piles that stopped being piles (e.g. when the
    // whole bridged group gets decommitted, inline pile stays, but it isn't a pile anymore); a group is a pile iff it has
    // BridgePileId, which is checked when loading
    THashSet<TGroupId> targetGroupIds;
    THashSet<TGroupId> proxyGroupsWithNewGeneration;
    for (const auto& [base, overlay] : state.Groups.Diff()) {
        if (base && base->second->BridgeGroupInfo) {
            const auto* nextState = overlay->second && overlay->second->BridgeGroupInfo
                ? &overlay->second->BridgeGroupInfo->GetBridgeGroupState() : nullptr;
            NBridge::ForEachGroupPile(base->second->BridgeGroupInfo->GetBridgeGroupState(), [&](TBridgePileId pileId,
                    const NKikimrBridge::TGroupState::TPile& previous) {
                const auto targetGroupId = TGroupId::FromProto(&previous, &NKikimrBridge::TGroupState::TPile::GetGroupId);
                const auto* next = nextState ? NBridge::GetGroupPile(*nextState, pileId) : nullptr;
                if (!next || next->GetGroupId() != previous.GetGroupId() ||
                        next->GetBecameUnsyncedGeneration() != previous.GetBecameUnsyncedGeneration()) {
                    ForgetBridgeSyncProgress(targetGroupId, previous.GetBecameUnsyncedGeneration());
                } else if (next->GetStage() > previous.GetStage()) {
                    state.Callbacks.push_back([this, targetGroupId, round = next->GetBecameUnsyncedGeneration()] {
                        RecordBridgeSyncProgress(targetGroupId, round, TActivationContext::Now());
                    });
                }
            });
        }
        if (base && (!overlay->second || (base->second->BridgePileId && !overlay->second->BridgePileId))) {
            targetGroupIds.insert(base->first);
        }
        if (base && overlay->second && overlay->second->BridgeGroupInfo &&
                base->second->Generation != overlay->second->Generation) {
            proxyGroupsWithNewGeneration.insert(overlay->first);
        }
    }

    if (!proxyGroupsWithNewGeneration.empty()) {
        // queries of a syncer running with the old generation get rejected, so its node has to know at once; a report of
        // the syncer would tell BSC about it only after the syncer has made some progress, which it can't
        state.Callbacks.push_back([this, groupIds = std::move(proxyGroupsWithNewGeneration)] {
            THashSet<TNodeId> nodeIds;
            for (TGroupId groupId : groupIds) {
                if (const TGroupInfo *group = FindGroup(groupId); group && group->BridgeGroupInfo) {
                    NBridge::ForEachGroupPile(group->BridgeGroupInfo->GetBridgeGroupState(), [&](TBridgePileId,
                            const NKikimrBridge::TGroupState::TPile& pile) {
                        const auto targetGroupId = TGroupId::FromProto(&pile, &NKikimrBridge::TGroupState::TPile::GetGroupId);
                        const auto it = TargetGroupToSyncerState.find(targetGroupId);
                        if (it == TargetGroupToSyncerState.end() || !it->second.NodeIds) {
                            return;
                        }
                        TSyncerState& syncerState = it->second;
                        const bool dropped = IsSyncTargetDropped(syncerState);
                        for (auto nodeIt = syncerState.NodeIds.begin(); nodeIt != syncerState.NodeIds.end(); ) {
                            const auto& [nodeId, item] = *nodeIt;
                            nodeIds.insert(nodeId);
                            // a disconnected node can't be told to stop the syncer, which may be still running, so it keeps the
                            // slot until the node registers or CheckSyncerDisconnectedNodes gives up on it
                            if (const TNodeInfo *node = FindNode(nodeId); !dropped || !node || !node->ConnectedServerId) {
                                ++nodeIt;
                                continue;
                            }
                            MarkStandbyDirty(syncerState, item.Repairs);
                            const size_t numErased = NodeToSyncerState.erase({nodeId, &syncerState});
                            Y_ABORT_UNLESS(numErased == 1);
                            syncerState.NodeIds.erase(nodeIt++);
                        }
                        if (dropped) { // the part is going away, so its syncer is stopped and gives its slot to others
                            BridgeSyncNodeRatesDirty = true;
                            SysViewChangedGroups.insert(targetGroupId);
                            EnqueueSyncer(syncerState);
                        }
                    });
                }
            }
            SendSyncersToNodes(nodeIds);
            ScheduleSyncers();
        });
    }

    for (const TGroupId groupId : targetGroupIds) {
        if (BridgeSyncState.erase(groupId)) {
            NIceDb::TNiceDb(txc.DB).Table<Schema::BridgeSyncState>().Key(groupId.GetRawId()).Delete();
        }
        if (const auto it = BridgeSyncProgress.find(groupId); it != BridgeSyncProgress.end()) {
            ForgetBridgeSyncProgress(groupId, it->second.BecameUnsyncedGeneration);
        }
    }

    if (!targetGroupIds.empty()) {
        // The syncers of these targets run until their nodes are told to stop them, which can't be done before the commit, so
        // they keep their slots and shares of the rate until then. A disconnected node can't be told, but its syncer can't
        // copy anything anymore.
        state.Callbacks.push_back([this, groupIds = std::move(targetGroupIds)] {
            THashSet<TNodeId> nodeIds;
            for (const TGroupId groupId : groupIds) {
                const auto it = TargetGroupToSyncerState.find(groupId);
                if (it == TargetGroupToSyncerState.end()) {
                    continue;
                }
                TSyncerState& syncerState = it->second;
                for (TNodeId nodeId : syncerState.NodeIds | std::views::keys) {
                    nodeIds.insert(nodeId);
                    const size_t numErased = NodeToSyncerState.erase({nodeId, &syncerState});
                    Y_ABORT_UNLESS(numErased == 1);
                    BridgeSyncNodeRatesDirty = true;
                }
                VerticalSyncTargets.erase(groupId);
                TargetGroupToSyncerState.erase(it);
                SysViewChangedGroups.insert(groupId);
            }
            SendSyncersToNodes(nodeIds);
            // the pile may have been waiting only for the dropped targets to get synced
            CheckUnsyncedBridgePiles();
            ScheduleSyncers();
        });
    }
}

} // NKikimr::NBsController
