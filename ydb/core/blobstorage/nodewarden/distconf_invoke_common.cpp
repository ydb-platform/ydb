#include "distconf_invoke.h"
#include "distconf_quorum.h"

#include <ydb/core/audit/audit_log.h>
#include <ydb/core/blobstorage/base/data_center_states.h>
#include <ydb/core/util/address_classifier.h>

#include <ydb/library/aclib/aclib.h>
#include <google/protobuf/util/message_differencer.h>

#define YDB_LOG_THIS_FILE_COMPONENT BS_NODE

namespace NKikimr::NStorage {

    using TInvokeRequestHandlerActor = TDistributedConfigKeeper::TInvokeRequestHandlerActor;

    namespace {
        void SendInvokeResult(std::unique_ptr<IEventHandle> handle, TActorId sessionId) {
            if (sessionId) {
                handle->Rewrite(TEvInterconnect::EvForward, sessionId);
            }
            TActivationContext::Send(handle.release());
        }

        void SendInvokeResult(TActorId recipient, TActorId sender, ui64 cookie, TActorId sessionId,
                              std::unique_ptr<TEvNodeConfigInvokeOnRootResult> response) {
            SendInvokeResult(IEventHandle::MakeUnique(recipient, sender, response.release(), 0, cookie), sessionId);
        }
    }

    TInvokeRequestHandlerActor::TInvokeRequestHandlerActor(TDistributedConfigKeeper *self, TInvokeQuery&& query,
            std::shared_ptr<TFreshConfigQueryGroup> freshConfigQueryGroup)
        : TActor(&TThis::StateFunc)
        , Self(self)
        , LifetimeToken(Self->LifetimeToken)
        , InvokePipelineGeneration(Self->InvokePipelineGeneration)
        , Query(std::move(query))
        , FreshConfigQueryGroup(std::move(freshConfigQueryGroup))
    {}

    TInvokeRequestHandlerActor::TInvokeRequestHandlerActor(TDistributedConfigKeeper *self,
            TInvokeExternalOperation&& query, ui32 hopNodeId)
        : TActor(&TThis::StateFunc)
        , Self(self)
        , LifetimeToken(Self->LifetimeToken)
        , InvokePipelineGeneration(0) // we don't care about pipeline
        , Query(std::move(query))
        , WaitingReplyFromNode(hopNodeId)
        , Subscriptions{{hopNodeId, {}}}
    {}

    void TInvokeRequestHandlerActor::HandleExecuteQuery() {
        YDB_LOG_DEBUG("HandleExecuteQuery",
            {"marker", "NWDC42"},
            {"selfId", SelfId()},
            {"binding", Self->Binding},
            {"rootState", Self->RootState},
            {"errorReason", Self->ErrorReason},
            {"queryInvokePipelineGeneration", InvokePipelineGeneration},
            {"keeperInvokePipelineGeneration", Self->InvokePipelineGeneration});

        if (InvokePipelineGeneration == Self->InvokePipelineGeneration) {
            Y_ABORT_UNLESS(!Self->Binding);
            if (Self->RootState == ERootState::RELAX) {
                Y_ABORT_UNLESS(Self->Scepter); // node must have scepter
                Self->RootState = ERootState::IN_PROGRESS;
            } else {
                Y_ABORT_UNLESS(Self->RootState == ERootState::INITIAL);
                Y_ABORT_UNLESS(!Self->Scepter); // this operation is invoked without a scepter
                InvokedWithoutScepter = true;
            }
            if (FreshConfigQueryGroup) {
                FreshConfigQueryGroup->Started = true;
            }
            if (Self->Scepter && !BridgeFailover && Self->UsesConfigBallot(*Self->StorageConfig) && NeedsConfigPrepare()) {
                return PrepareConfigBallot();
            }
            ExecuteQuery();
        } else {
            // TEvAbortQuery will come soon (must be already in mailbox)
            Y_ABORT_UNLESS(InvokePipelineGeneration < Self->InvokePipelineGeneration);
        }
    }

    void TInvokeRequestHandlerActor::Handle(TEvPrivate::TEvAbortQuery::TPtr ev) {
        Finish(TResult::RACE, ev->Get()->ErrorReason);
    }

    bool TInvokeRequestHandlerActor::NeedsConfigPrepare() const {
        const auto *op = std::get_if<TInvokeExternalOperation>(&Query);
        if (op && (op->Command.HasDemandRetroTrace() || op->Command.HasSelfHealNodesStateUpdate())) {
            return false;
        }
        if (op && op->Command.GetQueryConfig().GetRequireFresh()) {
            return true;
        }
        if (Self->HasPreparedBallot()) {
            return false;
        }
        if (!op || !Self->LocalCommittedStorageConfig
                || TStorageConfigMeta(*Self->LocalCommittedStorageConfig) != TStorageConfigMeta(*Self->StorageConfig)) {
            return true;
        }
        switch (op->Command.GetRequestCase()) {
            case TQuery::kQueryConfig:
            case TQuery::kFetchStorageConfig:
            case TQuery::kGetStateStorageConfig:
                return false;
            case TQuery::kReplaceStorageConfig:
                return !op->Command.GetReplaceStorageConfig().GetDryRun();
            default:
                return true;
        }
    }

    bool TInvokeRequestHandlerActor::AdoptVotingBase(const TProcessCollectConfigsResult& result) {
        if (!result.RecoveredConfig || !Self->UsesConfigBallot(*result.RecoveredConfig)) {
            return false;
        }
        if (!Self->UsesConfigBallot(*Self->StorageConfig)) {
            Self->ConfigRecoveryRequired = false;
            InvokeOtherActor(*Self, &TDistributedConfigKeeper::ApplyCommittedStorageConfig, *result.RecoveredConfig);
        }
        return Self->UsesConfigBallot(*Self->StorageConfig);
    }

    void TInvokeRequestHandlerActor::PrepareConfigBallot(bool retryHigher) {
        if ((!Self->Scepter && DisconnectingPiles.empty()) || Self->Binding) {
            throw TExNoQuorum() << "No working root to prepare a configuration ballot";
        }
        Self->PreparedBallot.reset();
        Self->ConfigRecoveryRequired = true;
        if (Self->LastConfigRound == Max<ui64>()) {
            throw TExError() << "Configuration ballot exhausted";
        }
        NKikimrBlobStorage::TConfigBallot ballot;
        ballot.SetRound(++Self->LastConfigRound);
        ActorIdToProto(Self->SelfId(), ballot.MutableRootId());
        const auto base = Self->StorageConfig;
        const auto recoveryGeneration = Self->ConfigRecoveryGeneration;
        auto current = [this, base, recoveryGeneration] {
            return (Self->Scepter || !DisconnectingPiles.empty()) && !Self->Binding && InvokePipelineGeneration == Self->InvokePipelineGeneration
                && Self->ConfigRecoveryGeneration == recoveryGeneration && TStorageConfigMeta(*Self->StorageConfig) == TStorageConfigMeta(*base);
        };
        TEvScatter prepare;
        *prepare.MutablePrepareStorageConfig() = ballot;
        auto* layout = prepare.MutableVotingLayout();
        *layout = Self->VotingLayout;
        if (!DisconnectingPiles.empty()) {
            auto& disks = *layout->MutableDisks();
            disks.erase(std::remove_if(disks.begin(), disks.end(), [&](const auto& disk) {
                const auto* pile = Self->BridgeInfo->GetPileForNode(disk.GetNodeId().GetNodeId());
                return pile && DisconnectingPiles.contains(pile->BridgePileId);
            }), disks.end());
        }
        if (layout->GetGeneration() > base->GetGeneration()) {
            const auto source = GetConfigVoters(*base, DisconnectingPiles);
            for (const auto& disk : source.GetDisks()) {
                if (std::ranges::none_of(layout->GetDisks(), [&](const auto& member) {
                        return member.GetNodeId().GetNodeId() == disk.GetNodeId().GetNodeId()
                            && member.GetPath() == disk.GetPath();
                    })) {
                    *layout->AddDisks() = disk;
                }
            }
        }
        const ui64 knownGeneration = Max(base->GetGeneration(), layout->GetGeneration());
        IssueScatterTask(std::move(prepare), [this, base, ballot, current, retryHigher, knownGeneration](TEvGather *res) {
            if (!current() || !res->HasPrepareStorageConfig()) {
                throw TExRace() << "Root changed while preparing a configuration ballot";
            }
            const auto& response = res->GetPrepareStorageConfig();
            if (!IsValidConfigBallot(response.GetBallot()) || ConfigBallotOrder(response.GetBallot()) != ConfigBallotOrder(ballot)) {
                throw TExRace() << "Unexpected ballot in prepare response";
            }
            Self->LastConfigRound = Max(Self->LastConfigRound, response.GetHigherRound());
            if (response.GetHigherRound() >= ballot.GetRound()) {
                if (retryHigher) {
                    return PrepareConfigBallot(false);
                }
                throw TExRace() << "A newer configuration ballot is required";
            }
            auto prepared = Self->GetPreparedConfig(*base, ballot, response, DisconnectingPiles);
            if (!DisconnectingPiles.empty() && prepared.Error) {
                throw TExNoQuorum() << "Cannot prepare surviving piles: " << prepared.Error;
            }
            if (prepared.Error) {
                if (Self->IsBelowKnownAppliedConfig(*base)) {
                    return RecoverVotingExit();
                }
                if (Self->LocalCommittedStorageConfig) {
                    InvokeOtherActor(*Self, &TDistributedConfigKeeper::FanOutReversePush, Self->LocalCommittedStorageConfig.get(), true, std::nullopt);
                }
                if (std::holds_alternative<TCollectConfigsAndPropose>(Query)) {
                    return RecoverVotingExit();
                }
                throw TExNoQuorum() << prepared.Error;
            }
            const auto checkpoint = prepared.Checkpoint;
            const auto behind = [this](const TPrepareConfigResult& prepared) {
                return Self->IsBelowKnownAppliedConfig(*prepared.Checkpoint) && (!prepared.Accepted
                    || Self->KnownAppliedConfigConflicting || TStorageConfigMeta(*prepared.Accepted) != Self->KnownAppliedConfig);
            };
            if (behind(prepared)) {
                return RecoverVotingExit();
            }
            // An older promise may have been sent before its disk was replaced.
            if (prepared.NeedsCheckpointSync && checkpoint->GetGeneration() > knownGeneration) {
                InvokeOtherActor(*Self, &TDistributedConfigKeeper::ObserveVotingLayout, GetConfigVoters(*checkpoint));
                return PrepareConfigBallot(retryHigher);
            }
            if (prepared.RetryPrepare && !retryHigher) {
                throw TExNoQuorum() << "No majority for the new voting layout";
            }
            if (!DisconnectingPiles.empty() && !prepared.NeedsCheckpointSync && !prepared.RetryPrepare) {
                return PrepareBridgeFailover(ballot, prepared);
            }
            if (prepared.Accepted && !prepared.NeedsCheckpointSync) {
                return RecoverAcceptedConfig(ballot, prepared);
            }
            const auto* op = std::get_if<TInvokeExternalOperation>(&Query);
            const bool usePublishedBase = !prepared.Accepted && prepared.CheckpointPublished && !ConfigAwaitingCommit
                && !(op && op->Command.GetQueryConfig().GetRequireFresh());
            if (usePublishedBase && !prepared.NeedsCheckpointSync) {
                return CompletePrepare(ballot, prepared);
            }
            TEvScatter commit;
            *commit.MutableVotingLayout() = GetConfigVoters(*checkpoint, DisconnectingPiles);
            auto *request = commit.MutableProposeStorageConfig();
            *request->MutableBallot() = ballot;
            *request->MutableConfig() = *checkpoint;
            request->SetCommit(true);
            request->SetSupportsDataCenterQuorum(true);
            IssueScatterTask(std::move(commit), [this, current, ballot, usePublishedBase, behind, prepared = std::move(prepared)](TEvGather *res) {
                const auto& checkpoint = prepared.Checkpoint;
                const auto& response = res->GetProposeStorageConfig();
                if (!current() || !res->HasProposeStorageConfig() || behind(prepared)
                        || !Self->CheckProposalResponse(response, *checkpoint, &ballot)) {
                    throw TExRace() << "Configuration changed during ballot recovery";
                }
                if (!DisconnectingPiles.empty() && !prepared.RetryPrepare) {
                    return PrepareBridgeFailover(ballot, prepared);
                }
                if (prepared.Accepted) {
                    return RecoverAcceptedConfig(ballot, prepared);
                }
                if (usePublishedBase) {
                    return CompletePrepare(ballot, prepared);
                }
                std::vector<TSuccessfulDisk> acks = Self->GetProposalAcks(response, *checkpoint, true);
                const auto voters = GetConfigVoters(*checkpoint, DisconnectingPiles);
                if (DisconnectingPiles.empty() ? !HasCommitQuorum(*checkpoint, voters, acks, *Self->Cfg)
                        : !HasVoterMajority(voters, acks)) {
                    throw TExNoQuorum() << "No quorum for the recovered checkpoint";
                }
                if (prepared.RetryPrepare) {
                    InvokeOtherActor(*Self, &TDistributedConfigKeeper::ObserveVotingLayout, GetConfigVoters(*checkpoint));
                    return PrepareConfigBallot(false);
                }
                CommitQuorumConfirmed = true;
                CompletePrepare(ballot, prepared);
            });
        });
    }

    void TInvokeRequestHandlerActor::RecoverVotingExit(std::function<void()> retry) {
        // Disks which have published the exit no longer answer Prepare.
        TEvScatter task;
        task.MutableCollectConfigs();
        IssueScatterTask(std::move(task), [this, generation = Self->ConfigRecoveryGeneration, retry = std::move(retry)](TEvGather* res) {
            if (generation != Self->ConfigRecoveryGeneration || !Self->Scepter || Self->Binding
                    || !res->HasCollectConfigs() || !Self->KnownAppliedConfig || Self->KnownAppliedConfigConflicting) {
                throw TExRace() << "Configuration changed during voting recovery";
            }
            const auto& base = *Self->StorageConfig;
            auto expected = *Self->KnownAppliedConfig;
            const auto& committed = res->GetCollectConfigs().GetCommittedConfigs();
            if (std::ranges::any_of(committed, [&](const auto& item) {
                    return item.DisksSize() && item.GetConfig().GetGeneration() > expected.GetGeneration()
                        && !IsVotingConfig(item.GetConfig());
                })) {
                // Legacy recovery will collect proposals again once it has the published base.
                res->MutableCollectConfigs()->ClearProposedConfigs();
                const auto recovered = Self->ProcessCollectConfigs(res->MutableCollectConfigs(), std::nullopt, true);
                if (recovered.ErrorReason || !recovered.RecoveredConfig || recovered.RequiresRecoveryProposition) {
                    throw TExNoQuorum() << "Unable to confirm a newer non-voting configuration";
                }
                expected = TStorageConfigMeta(*recovered.RecoveredConfig);
            }
            for (const auto& item : committed) {
                const auto& config = item.GetConfig();
                if (!item.DisksSize() || TStorageConfigMeta(config) != expected
                        || config.GetGeneration() <= base.GetGeneration() || config.HasClusterState() != base.HasClusterState()
                        || !config.GetSelfManagementConfig().GetEnabled() || IsVotingConfig(config)
                        || config.GetSelfAssemblyUUID() != base.GetSelfAssemblyUUID() || config.GetClusterUUID() != base.GetClusterUUID()
                        || !Self->CheckFingerprint(config) || ValidateConfig(config)) {
                    continue;
                }
                if (IsVotingExit(config)) {
                    InvokeOtherActor(*Self, &TDistributedConfigKeeper::ApplyCommittedStorageConfig, config);
                } else {
                    if (InvokeOtherActor(*Self, &TDistributedConfigKeeper::ApplyStorageConfig, config)) {
                        Self->RecoveredLegacyBase = Self->StorageConfig;
                    }
                }
                if (std::holds_alternative<TCollectConfigsAndPropose>(Query)) {
                    return ExecuteQuery();
                }
                InvokeOtherActor(*Self, &TDistributedConfigKeeper::RequestConfigRecovery, true);
                throw TExRace() << "Configuration voting was disabled; retry the operation";
            }
            if (retry) {
                return retry();
            }
            throw TExNoQuorum() << "Prepared checkpoint is behind the published configuration";
        });
    }

    void TInvokeRequestHandlerActor::CompletePrepare(const NKikimrBlobStorage::TConfigBallot& ballot,
            const TPrepareConfigResult& prepared) {
        const auto& checkpoint = *prepared.Checkpoint;
        Self->ConfigRecoveryRequired = false;
        InvokeOtherActor(*Self, &TDistributedConfigKeeper::ApplyCommittedStorageConfig, checkpoint);
        if (!Self->Scepter || Self->Binding || TStorageConfigMeta(*Self->StorageConfig) != TStorageConfigMeta(checkpoint)) {
            throw TExRace() << "Root changed during checkpoint publication";
        }
        Self->PreparedBallot.emplace(TPreparedBallot{ballot, TStorageConfigMeta(checkpoint), prepared.DurableClusterState});
        ExecuteQuery();
    }

    void TInvokeRequestHandlerActor::RecoverAcceptedConfig(const NKikimrBlobStorage::TConfigBallot& ballot,
            const TPrepareConfigResult& prepared) {
        auto replay = [this, ballot, prepared] {
            Self->PreparedBallot.emplace(TPreparedBallot{ballot, TStorageConfigMeta(*prepared.Checkpoint)});
            PropositionMode = EPropositionMode::Recovery;
            NKikimrBlobStorage::TStorageConfig proposed(*prepared.Accepted);
            StartPropositionImpl(&proposed, false, prepared.Checkpoint.get(), false);
        };
        if (IsVotingExit(*prepared.Accepted)) {
            return RecoverVotingExit(std::move(replay));
        }
        replay();
    }

    void TInvokeRequestHandlerActor::Handle(TEvNodeConfigInvokeOnRootResult::TPtr ev) {
        auto *op = std::get_if<TInvokeExternalOperation>(&Query);
        Y_ABORT_UNLESS(op);
        if (ev->HasEvent()) {
            TActivationContext::Send(IEventHandle::New(op->Sender, SelfId(), ev->ReleaseBase().Release(), ev->Flags,
                op->Cookie));
        } else {
            TActivationContext::Send(IEventHandle::New(ev->Type, ev->Flags, op->Sender, SelfId(), ev->ReleaseChainBuffer(),
                op->Cookie));
        }
        PassAway();
    }

    void TInvokeRequestHandlerActor::Handle(TEvInterconnect::TEvNodeConnected::TPtr ev) {
        const ui32 nodeId = ev->Get()->NodeId;
        const auto it = Subscriptions.find(nodeId);
        Y_ABORT_UNLESS(it != Subscriptions.end());
        Y_ABORT_UNLESS(!it->second || it->second == ev->Sender);
        it->second = ev->Sender;
        SendPendingVStatusQueries(nodeId, ev->Sender);
    }

    void TInvokeRequestHandlerActor::Handle(TEvInterconnect::TEvNodeDisconnected::TPtr ev) {
        const ui32 nodeId = ev->Get()->NodeId;
        const auto it = Subscriptions.find(nodeId);
        Y_ABORT_UNLESS(it != Subscriptions.end());
        Y_ABORT_UNLESS(!it->second || it->second == ev->Sender);
        Subscriptions.erase(it);
        VStatusQueriesAwaitingConnection.erase(nodeId);
        for (auto [begin, end] = NodeToVDisk.equal_range(nodeId); begin != end; ++begin) {
            OnVStatusError(begin->second);
        }
        if (nodeId == WaitingReplyFromNode) {
            throw TExRace() << "Hop node disconnected";
        }
    }

    void TInvokeRequestHandlerActor::UnsubscribeInterconnect() {
        for (const auto& [nodeId, proxyId] : Subscriptions) {
            const TActorId actorId = proxyId ? proxyId : TActivationContext::InterconnectProxy(nodeId);
            TActivationContext::Send(IEventHandle::New(TEvents::TSystem::Unsubscribe, 0, actorId, SelfId(), nullptr, 0));
        }
    }

    void TInvokeRequestHandlerActor::ExecuteQuery() {
        if (ConfigAwaitingCommit && TStorageConfigMeta(*ConfigAwaitingCommit) != TStorageConfigMeta(*Self->StorageConfig)) {
            throw TExRace() << "Configuration changed while confirming the repeated operation";
        }
        std::visit(TOverloaded{
            [&](TInvokeExternalOperation& op) {
                if ((op.LocalStateStorageSelfHealStep || op.SelfHealCommitToConfirm) && !Self->IsCurrentStateStorageSelfHealActor(op.Sender)) {
                    throw TExRace() << "State Storage self-heal was superseded";
                }
                if (op.SelfHealCommitToConfirm) {
                    return StartCommitConfirmation(op.SelfHealCommitToConfirm.get());
                }
                if (op.LocalStateStorageSelfHealStep) {
                    FilterStateStorageSelfHealStep(op.Command);
                }
                YDB_LOG_DEBUG("ExecuteQuery",
                    {"marker", "NWDC43"},
                    {"selfId", SelfId()},
                    {"command", op.Command});
                switch (op.Command.GetRequestCase()) {
                    case TQuery::kChangeDataCenterState:
                        return ChangeDataCenterState(op.Command.GetChangeDataCenterState());

                    case TQuery::kUpdateConfig:
                        return UpdateConfig(op.Command.MutableUpdateConfig());

                    case TQuery::kQueryConfig:
                        return QueryConfig(op.Command.GetQueryConfig());

                    case TQuery::kReassignGroupDisk:
                        return ReassignGroupDisk(op.Command.GetReassignGroupDisk());

                    case TQuery::kStaticVDiskSlain:
                        return StaticVDiskSlain(op.Command.GetStaticVDiskSlain());

                    case TQuery::kDropDonor:
                        return DropDonor(op.Command.GetDropDonor());

                    case TQuery::kReassignStateStorageNode:
                        return ReassignStateStorageNode(op.Command.GetReassignStateStorageNode());

                    case TQuery::kAdvanceGeneration:
                        return AdvanceGeneration(op.Command.GetAdvanceGeneration());

                    case TQuery::kFetchStorageConfig:
                        return FetchStorageConfig(op.Command.GetFetchStorageConfig());

                    case TQuery::kReplaceStorageConfig:
                        return ReplaceStorageConfig(op.Command.GetReplaceStorageConfig());

                    case TQuery::kBootstrapCluster:
                        return BootstrapCluster(op.Command.GetBootstrapCluster());

                    case TQuery::kSwitchBridgeClusterState:
                        return SwitchBridgeClusterState(op.Command.GetSwitchBridgeClusterState());

                    case TQuery::kReconfigStateStorage:
                        return ReconfigStateStorage(op.Command.GetReconfigStateStorage());

                    case TQuery::kGetStateStorageConfig:
                        return GetStateStorageConfig(op.Command.GetGetStateStorageConfig());

                    case TQuery::kSelfHealStateStorage:
                        return SelfHealStateStorage(op.Command.GetSelfHealStateStorage());

                    case TQuery::kSelfHealNodesStateUpdate:
                        return SelfHealNodesStateUpdate(op.Command.GetSelfHealNodesStateUpdate());

                    case TQuery::kNotifyBridgeSyncFinished:
                        return NotifyBridgeSyncFinished(op.Command.GetNotifyBridgeSyncFinished());

                    case TQuery::kUpdateBridgeGroupInfo:
                        return UpdateBridgeGroupInfo(op.Command.GetUpdateBridgeGroupInfo());

                    case TQuery::kNotifyBridgeSuspended:
                        return NotifyBridgeSuspended(op.Command.GetNotifyBridgeSuspended());

                    case TQuery::kDescendCommittedStorageConfig:
                        return DescendCommittedStorageConfig(op.Command.GetDescendCommittedStorageConfig());

                    case TQuery::kDemandRetroTrace:
                        return DemandRetroTrace(op.Command.GetDemandRetroTrace());

                    case TQuery::kConvertToBridge:
                        return ConvertToBridge(op.Command.GetConvertToBridge());

                    case TQuery::kNotifyBscConversionFinished:
                        return NotifyBscConversionFinished(op.Command.GetNotifyBscConversionFinished());

                    case TQuery::kAddBridgePile:
                        return AddBridgePile(op.Command.GetAddBridgePile());

                    case TQuery::kNotifyBridgePileOperation:
                        return NotifyBridgePileOperation(op.Command.GetNotifyBridgePileOperation());

                    case TQuery::kRemoveBridgePile:
                        return RemoveBridgePile(op.Command.GetRemoveBridgePile());

                    case TQuery::kRollbackBridge:
                        return RollbackBridge(op.Command.GetRollbackBridge());

                    case TQuery::REQUEST_NOT_SET:
                        throw TExError() << "Request field not set";

                    case TQuery::kQueryWorkingRoot:
                        Y_ABORT("QueryWorkingRoot must be handled directly by the keeper");

                    case TQuery::kQueryPileConnectivity:
                        Y_ABORT("QueryPileConnectivity must be handled directly by the keeper");

                    case TQuery::kValidateTargetedProposition:
                        Y_ABORT("ValidateTargetedProposition must be handled directly by the keeper");

                    case TQuery::kQueryBridgeRollbackStatus:
                        Y_ABORT("QueryBridgeRollbackStatus must be handled directly by the keeper");
                }

                throw TExError() << "Unhandled request";
            },
            [&](TCollectDisconnectedPileConfig& op) {
                if (Self->CommittedStorageConfig && TStorageConfigMeta(*Self->CommittedStorageConfig) == op.Expected) {
                    return PropagateDisconnectedPileConfig(Self->CommittedStorageConfig);
                }
                TEvScatter task;
                task.MutableCollectConfigs()->MutableRequestedPublishedConfig()->CopyFrom(op.Expected);
                IssueScatterTask(std::move(task), [this, &op](TEvGather *res) {
                    if (!res->HasCollectConfigs() || res->GetCollectConfigs().GetMetadataOnly()) {
                        throw TExError() << "Incorrect CollectConfigs response";
                    }
                    op.Retry = false;
                    auto *response = res->MutableCollectConfigs();
                    auto *committed = response->HasPublishedConfig() ? response->MutablePublishedConfig() : nullptr;
                    for (auto& item : *response->MutableCommittedConfigs()) {
                        const auto& config = item.GetConfig();
                        if (!item.DisksSize() || config.GetGeneration() < op.Expected.GetGeneration()) {
                            continue;
                        }
                        if (TStorageConfigMeta(config) != op.Expected) {
                            throw TExRace() << "Conflicting or newer committed bridge configuration";
                        }
                        committed = item.MutableConfig();
                    }
                    if (!committed) {
                        // Retry incomplete collections. Applied metadata alone cannot establish commitment.
                        THashSet<TNodeIdentifier> reported;
                        for (const auto& group : response->GetNodes()) {
                            for (const auto& id : group.GetNodeIds()) {
                                reported.emplace(id);
                            }
                        }
                        for (const auto& [id, node] : Self->AllBoundNodes) {
                            if (node.Configs.back() == op.Expected && !reported.contains(id)) {
                                op.Retry = true;
                                throw TExRace() << "Missing configuration report from node " << id.NodeId();
                            }
                        }
                        return Finish(TResult::OK, std::nullopt);
                    }
                    PropagateDisconnectedPileConfig(std::make_shared<NKikimrBlobStorage::TStorageConfig>(std::move(*committed)));
                });
            },
            [&](TCollectConfigsAndPropose&) {
                if (Self->UsesConfigBallot(*Self->StorageConfig)) {
                    if (Self->HasPreparedBallot()) {
                        return Finish(TResult::OK, std::nullopt);
                    }
                    return PrepareConfigBallot();
                }
                YDB_LOG_DEBUG("Starting config collection",
                    {"marker", "NWDC19"});

                TEvScatter task;
                task.MutableCollectConfigs();
                const ui64 recoveryGeneration = Self->ConfigRecoveryGeneration;
                IssueScatterTask(std::move(task), [this, recoveryGeneration](TEvGather *res) {
                    Y_ABORT_UNLESS(Self->StorageConfig); // it can't just disappear
                    Y_ABORT_UNLESS(!Self->CurrentProposition);

                    if (recoveryGeneration != Self->ConfigRecoveryGeneration) {
                        throw TExRace() << "Configuration changed while collecting configs";
                    } else if (!res->HasCollectConfigs()) {
                        throw TExError() << "Incorrect CollectConfigs response";
                    } else if (auto r = Self->ProcessCollectConfigs(res->MutableCollectConfigs(), std::nullopt); r.ErrorReason) {
                        throw TExError() << *r.ErrorReason;
                    } else if (r.IsDistconfDisabledQuorum) {
                        Self->ConfigRecoveryRequired = false;
                        Finish(TResult::OK, std::nullopt);
                    } else if (AdoptVotingBase(r)) {
                        PrepareConfigBallot();
                    } else if (r.ConfigToPropose) {
                        PropositionMode = r.RequiresRecoveryProposition ? EPropositionMode::Recovery : EPropositionMode::Normal;
                        StartProposition(&r.ConfigToPropose.value(), !r.RequiresRecoveryProposition,
                            r.PropositionBase ? &r.PropositionBase.value() : nullptr, r.AutomaticBootstrap);
                    } else {
                        Finish(TResult::OK, std::nullopt);
                    }
                });
            },
            [&](TProposeConfig& op) {
                if (op.Config.GetGeneration() != Self->StorageConfig->GetGeneration()) {
                    return Finish(TResult::OK, std::nullopt);
                }
                StartProposition(&op.Config);
            },
            [&](const TPromoteStaticGroup& op) {
                PromoteStaticGroup(op);
            }
        }, Query);
    }

    void TInvokeRequestHandlerActor::YieldToQueuedFailover() const {
        if (Self->ShouldYieldToBridgeFailover(SelfId())) {
            throw TExRace() << "Interrupted by bridge failover (outcome unknown)";
        }
    }

    void TInvokeRequestHandlerActor::IssueScatterTask(TEvScatter&& task, TGatherCallback callback, TMonotonic gatherDeadline) {
        YieldToQueuedFailover();
        const ui64 cookie = NextScatterCookie++;
        const auto [it, inserted] = ScatterTasks.try_emplace(cookie, std::move(callback));
        Y_ABORT_UNLESS(inserted);

        task.SetTaskId(RandomNumber<ui64>());
        if (auto *op = std::get_if<TCollectDisconnectedPileConfig>(&Query); op && task.HasCollectBridgeCapability()) {
            op->CapabilityTaskId = task.GetTaskId();
        }
        task.SetCookie(cookie);
        Self->IssueScatterTask(SelfId(), std::move(task), {}, gatherDeadline);
    }

    void TInvokeRequestHandlerActor::Handle(TEvNodeConfigGather::TPtr ev) {
        auto& record = ev->Get()->Record;
        YDB_LOG_DEBUG("Handle(TEvNodeConfigGather)",
            {"marker", "NWDC44"},
            {"selfId", SelfId()},
            {"record", record});
        if (record.GetAborted()) {
            throw TExRace() << "Scatter task was aborted due to loss of quorum or other error";
        }

        const auto it = ScatterTasks.find(record.GetCookie());
        Y_ABORT_UNLESS(it != ScatterTasks.end());
        TGatherCallback callback = std::move(it->second);
        ScatterTasks.erase(it);

        // leave it to the end as it may throw exceptions
        callback(&record);
    }

    void TInvokeRequestHandlerActor::UpdateConfig(TQuery::TUpdateConfig *request) {
        RunCommonChecks();
        const NKikimrBlobStorage::TStorageConfig& current = *Self->StorageConfig;
        const NKikimrBlobStorage::TStorageConfig& proposed = request->GetConfig();
        if (current.HasClusterState() && (IsVotingConfig(current) != IsVotingConfig(proposed)
                || (GetRequiredBridgeFeatureLevel(proposed) >= BridgeFeatureLevelVoting
                    && GetRequiredBridgeFeatureLevel(current) < BridgeFeatureLevelVoting))) {
            throw TExError() << "Use Replace to enable or disable bridge voting";
        }
        if (proposed.GetGeneration() < current.GetGeneration()) {
            throw TExRace() << "UpdateConfig generation " << proposed.GetGeneration()
                << " is behind current generation " << current.GetGeneration();
        }
        std::expected<TDataCenterStates, TString> before = ParseDataCenterStates(current.GetDataCenterStates());
        std::expected<TDataCenterStates, TString> after = ParseDataCenterStates(proposed.GetDataCenterStates());
        if (current.HasDataCenterStates() != proposed.HasDataCenterStates()
                || !before || !after || *before != *after) {
            throw TExError() << "Use ChangeDataCenterState to change DC availability";
        }
        CheckStaticGroupStateUpdate(proposed);
        const auto& currentPiles = current.GetClusterStateDetails().GetPileRegistry().GetPiles();
        const auto& nextPiles = proposed.GetClusterStateDetails().GetPileRegistry().GetPiles();
        for (int i = 0; i < Max(currentPiles.size(), nextPiles.size()); ++i) {
            const bool hasBackup = i < currentPiles.size() && currentPiles.Get(i).GetType() == NKikimrBridge::BACKUP;
            const bool willHaveBackup = i < nextPiles.size() && nextPiles.Get(i).GetType() == NKikimrBridge::BACKUP;
            if (hasBackup != willHaveBackup || (hasBackup &&
                    !google::protobuf::util::MessageDifferencer::Equals(currentPiles.Get(i), nextPiles.Get(i)))) {
                throw TExError() << "Use cluster config replace to change backup pile configuration";
            }
        }
        StartProposition(request->MutableConfig());
    }

    void TInvokeRequestHandlerActor::DemandRetroTrace(const TQuery::TDemandRetroTrace& cmd) {
        for (const auto& proto : cmd.GetTraceId()) {
            NWilson::TTraceId traceId(proto);
            if (traceId) {
                Self->PendingRetroTraceIds.push_back(std::move(traceId));
            }
        }

        if (!std::exchange(Self->RetroTraceBatchFlushScheduled, true)) {
            TActivationContext::Schedule(TDuration::Seconds(Self->RootRetroTraceBatchIntervalSec),
                    IEventHandle::New(TEvPrivate::EvFlushRetroTraceBatch, 0, Self->SelfId(), {}, nullptr, 0));
        }

        Finish(TResult::OK, std::nullopt, {}, false);
    }

    void TInvokeRequestHandlerActor::ValidatePublishedBridgeConfig(const NKikimrBlobStorage::TStorageConfig& config) const {
        const auto& current = *Self->StorageConfig;
        if (!config.HasClusterState() || !config.GetSelfManagementConfig().GetEnabled()) {
            throw TExError() << "Not a self-managed bridge configuration";
        } else if (config.GetClusterUUID() != current.GetClusterUUID()) {
            throw TExError() << "Bridge cluster UUID mismatch";
        } else if (current.GetGeneration() && config.GetSelfAssemblyUUID() != current.GetSelfAssemblyUUID()) {
            throw TExError() << "Bridge self-assembly UUID mismatch";
        } else if (!Self->CheckFingerprint(config)) {
            throw TExError() << "Invalid committed bridge configuration fingerprint";
        } else if (const auto error = ValidateConfig(config)) {
            throw TExError() << "Invalid committed bridge configuration: " << *error;
        }
    }

    void TInvokeRequestHandlerActor::PropagateDisconnectedPileConfig(TStorageConfigPtr config) {
        auto& op = std::get<TCollectDisconnectedPileConfig>(Query);
        op.Retry = false;
        ValidatePublishedBridgeConfig(*config);
        const ui32 level = GetBridgeConfigWireLevel(*config);
        op.Retry = true;
        // A parent with a current config may have stale children on pre-upgrade sessions.
        RequireBridgeCapability(level, {}, {}, [this, &op, config = std::move(config)] {
            if (Self->GetDisconnectedPileConfig() == TStorageConfigMeta(*config) &&
                    Self->CanPropagateDisconnectedPileConfig(*config)) {
                InvokeOtherActor(*Self, &TDistributedConfigKeeper::ApplyDisconnectedPileConfig, *config, op.CapabilityTaskId);
            }
            Finish(TResult::OK, std::nullopt);
        });
    }

    void TInvokeRequestHandlerActor::DescendCommittedStorageConfig(const TQuery::TDescendCommittedStorageConfig& request) {
        if (!Self->BridgeInfo) {
            throw TExError() << "Not in bridge mode";
        } else {
            const auto& config = request.GetCommittedStorageConfig();
            if (!Self->CommittedStorageConfig || Self->CommittedStorageConfig->GetGeneration() < config.GetGeneration()) {
                if (!Self->Scepter && NBridge::GetPileState(config.GetClusterState(), Self->SelfNodeBridgePileId)
                        == NKikimrBridge::TClusterState::DISCONNECTED) {
                    // A handshake can supply the missing commit after the applied generation has already propagated.
                    // Keep the copy locally and let recovery check the tree before sending it to children.
                    ValidatePublishedBridgeConfig(config);
                    const auto& current = *Self->StorageConfig;
                    if (config.GetGeneration() < current.GetGeneration() ||
                            (config.GetGeneration() == current.GetGeneration() && config.GetFingerprint() != current.GetFingerprint())) {
                        throw TExRace() << "Stale or conflicting committed bridge configuration";
                    }
                    if (config.GetGeneration() > current.GetGeneration()) {
                        if (!Self->CanPropagateDisconnectedPileConfig(config)) {
                            throw TExRace() << "Bound nodes missing from committed bridge configuration";
                        }
                        InvokeOtherActor(*Self, &TDistributedConfigKeeper::ApplyStorageConfig, config);
                    }
                    InvokeOtherActor(*Self, &TDistributedConfigKeeper::StoreCommittedStorageConfig, config);
                    Self->BridgeConfigCheckPending = true;
                } else {
                    Self->ApplyCommittedStorageConfig(config);
                }
            }
            Finish(TResult::OK, std::nullopt);
        }
    }

    void TInvokeRequestHandlerActor::AdvanceGeneration(const TQuery::TAdvanceGeneration& request) {
        RunCommonChecks();
        if (request.HasRestoreVoterBase() && (!Self->UsesConfigBallot(*Self->StorageConfig)
                || TStorageConfigMeta(*Self->StorageConfig) != TStorageConfigMeta(request.GetRestoreVoterBase()))) {
            throw TExRace() << "Voting configuration changed during disk recovery";
        }
        NKikimrBlobStorage::TStorageConfig config = *Self->StorageConfig;
        StartProposition(&config);
    }

    void TInvokeRequestHandlerActor::QueryConfig(const TQuery::TQueryConfig& request) {
        if (request.GetRequireFresh() && Self->UsesConfigBallot(*Self->StorageConfig) && (!Self->Scepter || !Self->HasPreparedBallot())) {
            throw TExNoQuorum() << "No prepared root for a fresh configuration query";
        }
        const bool fresh = request.GetRequireFresh() && (!Self->IsBridged()
            || GetRequiredBridgeFeatureLevel(*Self->StorageConfig) >= BridgeFeatureLevelVoting);
        auto reply = [this, fresh] {
            Finish(TResult::OK, std::nullopt, [&](auto *record) {
                auto *response = record->MutableQueryConfig();
                if (fresh && Self->UsesConfigBallot(*Self->StorageConfig)) {
                    *response->MutableBallot() = Self->PreparedBallot->Ballot;
                }
                if (Self->StorageConfig) {
                    response->MutableConfig()->CopyFrom(*Self->StorageConfig);
                }
                response->SetFresh(fresh);
            });
        };
        if (fresh && !Self->UsesConfigBallot(*Self->StorageConfig)) {
            CollectConfig([reply = std::move(reply)](TProcessCollectConfigsResult&&) { reply(); });
        } else {
            reply();
        }
    }

    void TInvokeRequestHandlerActor::CollectConfig(std::function<void(TProcessCollectConfigsResult&&)> callback,
                                                 bool allowConflictingGenerationAdvance) {
        if (!Self->StorageConfig || !Self->Scepter) {
            throw TExRace() << "No working root for configuration recovery";
        }
        TEvScatter task;
        task.MutableCollectConfigs();
        const ui64 recoveryGeneration = Self->ConfigRecoveryGeneration;
        IssueScatterTask(std::move(task), [this, recoveryGeneration, callback = std::move(callback), allowConflictingGenerationAdvance]
                                        (TEvGather *res) {
            if (recoveryGeneration != Self->ConfigRecoveryGeneration) {
                throw TExRace() << "Configuration changed while collecting configs";
            }
            if (!res->HasCollectConfigs()) {
                throw TExError() << "Incorrect CollectConfigs response";
            }
            auto result = Self->ProcessCollectConfigs(res->MutableCollectConfigs(), std::nullopt, true,
                                                     allowConflictingGenerationAdvance);
            if (result.RetryAt) {
                return WaitOutPileLeases(*result.RetryAt, [this, callback, allowConflictingGenerationAdvance] {
                    CollectConfig(callback, allowConflictingGenerationAdvance);
                });
            }
            if (result.ErrorReason || result.IsDistconfDisabledQuorum || !result.RecoveredConfig) {
                throw TExNoQuorum() << result.ErrorReason.value_or("No recoverable configuration");
            }
            if (AdoptVotingBase(result)) {
                InvokeOtherActor(*Self, &TDistributedConfigKeeper::RequestConfigRecovery, true);
                throw TExRace() << "Configuration voting was activated; retry the operation";
            }
            if (result.RequiresRecoveryProposition) {
                return StartRecoveryProposition(result);
            }
            if (!result.RequiresGenerationAdvance) {
                Self->ConfigRecoveryRequired = false;
                InvokeOtherActor(*Self, &TDistributedConfigKeeper::ApplyCommittedStorageConfig, *result.RecoveredConfig);
            }
            callback(std::move(result));
        });
    }

    void TInvokeRequestHandlerActor::StartRecoveryProposition(TProcessCollectConfigsResult& result) {
        Y_ABORT_UNLESS(result.RequiresRecoveryProposition && result.ConfigToPropose);
        PropositionMode = EPropositionMode::Recovery;
        StartPropositionImpl(&*result.ConfigToPropose, false, result.PropositionBase ? &*result.PropositionBase : nullptr, false);
    }

    void TInvokeRequestHandlerActor::ResumeAfterBridgeRecovery() {
        if (!BridgeFailover) {
            throw TExRace() << "Configuration was recovered; retry the configuration update";
        }
        PropositionMode = EPropositionMode::Normal;
        SwitchBridgeClusterState(std::get<TInvokeExternalOperation>(Query).Command.GetSwitchBridgeClusterState());
    }

    void TInvokeRequestHandlerActor::CollectBridgeConfig(const NKikimrBlobStorage::TStorageConfig& config,
            std::function<void()> callback) {
        TEvScatter task;
        task.MutableCollectConfigs();
        auto quorumConfig = *Self->StorageConfig;
        quorumConfig.MutableClusterState()->CopyFrom(config.GetClusterState());
        IssueScatterTask(std::move(task), [this, quorumConfig = std::move(quorumConfig), callback = std::move(callback)]
                                        (TEvGather *res) {
            if (!res->HasCollectConfigs() || res->GetCollectConfigs().GetMetadataOnly()) {
                throw TExError() << "Configuration bodies are required for bridge configuration changes";
            }
            std::vector<TSuccessfulDisk> successfulDisks;
            const NKikimrBlobStorage::TStorageConfig *committedConfig = nullptr;
            bool committedConflict = false;
            const auto& collected = res->GetCollectConfigs();
            for (auto&& [field, isCommitted] : {
                        std::make_tuple(&collected.GetCommittedConfigs(), true),
                        std::make_tuple(&collected.GetProposedConfigs(), false),
                    }) {
                for (const auto& item : *field) {
                    const auto& config = item.GetConfig();
                    if (!Self->ObserveConfigGeneration(config) || !config.GetGeneration() || !item.DisksSize()) {
                        continue;
                    }
                    for (const auto& disk : item.GetDisks()) {
                        successfulDisks.emplace_back(disk.GetNodeId(), disk.GetPath(),
                            disk.HasGuid() ? std::make_optional(disk.GetGuid()) : std::nullopt);
                    }
                    if (isCommitted) {
                        if (!committedConfig || config.GetGeneration() > committedConfig->GetGeneration()) {
                            committedConfig = &config;
                            committedConflict = false;
                        } else if (config.GetGeneration() == committedConfig->GetGeneration()
                                   && config.GetFingerprint() != committedConfig->GetFingerprint()) {
                            committedConflict = true;
                        }
                    }
                }
            }
            if (committedConflict) {
                throw TExNoQuorum() << "Conflicting committed bridge configurations";
            }
            if (committedConfig) {
                for (const auto *applied : {Self->StorageConfig.get(), Self->CommittedStorageConfig.get(),
                                             Self->LocalCommittedStorageConfig.get()}) {
                    if (applied && applied->GetGeneration() == committedConfig->GetGeneration()
                        && applied->GetFingerprint() != committedConfig->GetFingerprint()) {
                        throw TExNoQuorum() << "Conflicting committed bridge configurations";
                    }
                }
                if (committedConfig->GetGeneration() > Self->StorageConfig->GetGeneration()) {
                    if (const auto error = ValidateConfig(*committedConfig)) {
                        throw TExError() << "Invalid committed bridge configuration: " << *error;
                    }
                    InvokeOtherActor(*Self, &TDistributedConfigKeeper::ApplyCommittedStorageConfig, *committedConfig);
                    return ResumeAfterBridgeRecovery();
                }
            }
            TStringStream err;
            if (!HasConfigQuorum(quorumConfig, successfulDisks, TBridgePileId(), *Self->Cfg, nullptr, &err)) {
                throw TExNoQuorum() << "No quorum for bridge configuration collection:" << err.Str();
            }
            auto result = Self->ProcessCollectConfigs(res->MutableCollectConfigs(), std::nullopt, true, false,
                                                     &quorumConfig, BridgeFailover);
            if (result.RetryAt) {
                return WaitOutPileLeases(*result.RetryAt, [this, quorumConfig, callback] {
                    CollectBridgeConfig(quorumConfig, callback);
                });
            }
            if (result.ErrorReason || !result.RecoveredConfig) {
                throw TExNoQuorum() << result.ErrorReason.value_or("No recoverable bridge configuration");
            }
            if (result.RequiresRecoveryProposition) {
                return StartRecoveryProposition(result);
            }
            if (TStorageConfigMeta(*result.RecoveredConfig) != TStorageConfigMeta(*Self->StorageConfig)) {
                if (result.RecoveredConfig->GetGeneration() <= Self->StorageConfig->GetGeneration()) {
                    throw TExNoQuorum() << "The current bridge configuration has not been recovered";
                }
                InvokeOtherActor(*Self, &TDistributedConfigKeeper::ApplyCommittedStorageConfig, *result.RecoveredConfig);
                return ResumeAfterBridgeRecovery();
            }
            callback();
        });
    }

    void TInvokeRequestHandlerActor::StartProposition(NKikimrBlobStorage::TStorageConfig *config, bool mindPrev,
            const NKikimrBlobStorage::TStorageConfig *propositionBase, bool fromBootstrap) {
        const bool voting = Self->UsesConfigBallot(*Self->StorageConfig);
        if (voting && PropositionMode == EPropositionMode::Normal && DisconnectingPiles.empty()) {
            const auto source = GetVotersInRetainedPiles(*Self->StorageConfig, *config);
            const auto target = GetVotersInRetainedPiles(*config, *Self->StorageConfig);
            if (!target.DisksSize()) {
                throw TExError() << "Invalid static group layout for configuration voting";
            }
            TEvScatter check;
            for (const auto& disk : target.GetDisks()) {
                if (std::ranges::none_of(source.GetDisks(), [&](const auto& old) { return SameConfigVoter(disk, old); })) {
                    if (check.HasVotingLayout()) {
                        throw TExError() << "Cannot add more than one configuration voter at a time";
                    }
                    *check.MutableVotingLayout()->AddDisks() = disk;
                }
            }
            const auto spare = check.HasVotingLayout() ? std::make_optional(check.GetVotingLayout().GetDisks(0)) : std::nullopt;
            std::vector<TBridgePileId> joining;
            const auto& state = config->GetClusterState();
            for (ui32 i = 0; i < state.PerPileStateSize(); ++i) {
                const auto id = TBridgePileId::FromPileIndex(i);
                if (NBridge::PileStateTraits(state.GetPerPileState(i)).RequiresConfigQuorum &&
                        !NBridge::PileStateTraits(NBridge::GetPileState(Self->StorageConfig->GetClusterState(), id)).RequiresConfigQuorum) {
                    joining.push_back(id);
                    check.MutableVotingLayout()->MergeFrom(GetConfigVoters(*config, id));
                }
            }
            const bool exit = !config->GetSelfManagementConfig().GetEnableDistconfCommitBarrier();
            if (exit || check.HasVotingLayout()) {
                check.MutableCollectConfigs()->SetMetadataOnly(true);
                const TStorageConfigMeta base(*Self->StorageConfig);
                auto savedBase = propositionBase ? std::make_optional(*propositionBase) : std::nullopt;
                return IssueScatterTask(std::move(check), [this, spare, joining = std::move(joining), base, config = *config, mindPrev,
                        savedBase = std::move(savedBase), fromBootstrap](TEvGather* res) mutable {
                    if (base != TStorageConfigMeta(*Self->StorageConfig) || !Self->HasPreparedBallot()) {
                        throw TExRace() << "Configuration changed while checking configuration disks";
                    }
                    const auto& collected = res->GetCollectConfigs();
                    if (!joining.empty()) {
                        auto disks = GetCommittedDisks(collected, base);
                        for (const auto id : joining) {
                            if (!HasCommitQuorum(config, GetConfigVoters(config, id), disks, *Self->Cfg, nullptr, id)) {
                                if (!std::holds_alternative<TProposeConfig>(Query)) {
                                    throw TExNoQuorum() << "The joining pile has not persisted the current configuration";
                                }
                                // Empty disks need the root to serve RequireFresh before they can vote.
                                Self->ConnectedUnsyncedPiles.erase(id);
                                InvokeOtherActor(*Self, &TDistributedConfigKeeper::ScheduleConfigPropagationRetry);
                                return Finish(TResult::OK, std::nullopt);
                            }
                        }
                    } else if (spare) {
                        const bool ready = std::ranges::any_of(collected.GetCommittedConfigs(), [&](const auto& group) {
                            return TStorageConfigMeta(group.GetConfig()) == base && std::ranges::any_of(group.GetDisks(),
                                [&](const auto& disk) { return disk.HasGuid() && SameConfigVoter(disk, *spare); });
                        });
                        if (!ready) {
                            throw TExNoQuorum() << "New voter must first persist the current configuration as a spare";
                        }
                    } else {
                        // After exit, empty disks need a legacy quorum to confirm their first checkpoint.
                        auto disks = GetCommittedDisks(collected, base, /*includeOlder=*/true);
                        if (!HasConfigQuorum(config, disks, TBridgePileId(), *Self->Cfg)) {
                            throw TExNoQuorum() << "No legacy quorum of nonempty disks to disable configuration voting";
                        }
                    }
                    StartPropositionImpl(&config, mindPrev, savedBase ? &*savedBase : nullptr, fromBootstrap);
                });
            }
        }
        if (!voting && (Self->IsBridged() || Self->SelfManagementEnabled) && Self->StorageConfig->GetGeneration()
            && !std::holds_alternative<TCollectConfigsAndPropose>(Query)) {
            const TStorageConfigMeta base(*Self->StorageConfig);
            auto savedBase = propositionBase ? std::make_optional(*propositionBase) : std::nullopt;
            const auto *op = std::get_if<TInvokeExternalOperation>(&Query);
            const bool allowConflictingGenerationAdvance = op && op->Command.HasReplaceStorageConfig();
            auto start = [this, config = *config, mindPrev, savedBase = std::move(savedBase), fromBootstrap, base]
                         (bool advancesConflictingGeneration) mutable {
                if (base != TStorageConfigMeta(*Self->StorageConfig)) {
                    throw TExRace() << "Configuration was recovered; retry the configuration update";
                }
                AdvancesConflictingGeneration = advancesConflictingGeneration;
                StartPropositionImpl(&config, mindPrev, savedBase ? &*savedBase : nullptr, fromBootstrap);
            };
            if (Self->IsBridged() && !mindPrev) {
                CollectBridgeConfig(*config, [start = std::move(start)]() mutable { start(false); });
            } else {
                CollectConfig([start = std::move(start)](TProcessCollectConfigsResult&& result) mutable {
                    start(result.RequiresGenerationAdvance);
                }, allowConflictingGenerationAdvance);
            }
        } else {
            StartPropositionImpl(config, mindPrev, propositionBase, fromBootstrap);
        }
    }

    void TInvokeRequestHandlerActor::StartPropositionImpl(NKikimrBlobStorage::TStorageConfig *config, bool mindPrev,
            const NKikimrBlobStorage::TStorageConfig *propositionBase, bool fromBootstrap) {
        YieldToQueuedFailover();
        const bool voting = Self->UsesConfigBallot(*Self->StorageConfig);
        if (!voting || PropositionMode == EPropositionMode::Normal) {
            auto connected = Self->GetConnectedNodes();
            if (!HasNodeQuorum(*config, connected, TBridgePileId(), *Self->Cfg, nullptr, !voting)) {
                throw TExNoQuorum() << "No quorum to start propose/commit configuration";
            }
        }

        if (const auto until = RetirePileLeases(*config); TActivationContext::Monotonic() < until) {
            YDB_LOG_INFO("Operation waits for pile leases of the grants it retires to run out",
                {"marker", "NWDC94"},
                {"selfId", SelfId()},
                {"wait", until - TActivationContext::Monotonic()});
            auto savedBase = propositionBase ? std::make_optional(*propositionBase) : std::nullopt;
            return WaitOutPileLeases(until, [this, config = *config, mindPrev, savedBase = std::move(savedBase), fromBootstrap,
                    base = TStorageConfigMeta(*Self->StorageConfig)]() mutable {
                if (base != TStorageConfigMeta(*Self->StorageConfig)) {
                    throw TExRace() << "Configuration changed while waiting out pile leases";
                }
                StartPropositionImpl(&config, mindPrev, savedBase ? &*savedBase : nullptr, fromBootstrap);
            });
        }

        if (const auto *op = std::get_if<TInvokeExternalOperation>(&Query); op && PropositionMode == EPropositionMode::Normal) {
            if (const auto& record = op->Command; record.HasReplaceStorageConfig()) {
                AUDIT_LOG(
                    const auto& replaceConfig = record.GetReplaceStorageConfig();

                    NACLib::TUserToken userToken(replaceConfig.GetUserToken());

                    auto wrapEmpty = [](const TString& value) { return value ? value : TString("{none}"); };

                    AUDIT_PART("component", "distconf")
                    AUDIT_PART("remote_address", wrapEmpty(NKikimr::NAddressClassifier::ExtractAddress(replaceConfig.GetPeerName())))
                    AUDIT_PART("subject", wrapEmpty(userToken.GetUserSID()))
                    AUDIT_PART("sanitized_token", wrapEmpty(userToken.GetSanitizedToken()))
                    AUDIT_PART("status", "SUCCESS")
                    AUDIT_PART("reason", TString(), false)
                    AUDIT_PART("operation", "REPLACE CONFIG")
                    AUDIT_PART("old_config", Self->MainConfigYaml)
                    AUDIT_PART("new_config", replaceConfig.GetYAML())
                );
            }
        }

        TStorageConfigPtr base;
        if (propositionBase) {
            base = std::make_shared<NKikimrBlobStorage::TStorageConfig>(*propositionBase);
        } else if (PropositionMode == EPropositionMode::Normal) {
            base = Self->StorageConfig;
        }
        if (base && !base->GetGeneration() && !fromBootstrap) {
            throw TExError() << "First distconf config-changing command has to be BootstrapCluster";
        }

        Y_ABORT_UNLESS(InvokePipelineGeneration == Self->InvokePipelineGeneration);
        auto error = InvokeOtherActor(*Self, &TDistributedConfigKeeper::StartProposition, config, std::move(base),
                                      SelfId(), mindPrev, AdvancesConflictingGeneration, PropositionMode,
                                      FailoverBallot ? &*FailoverBallot : nullptr);
        if (error) {
            YDB_LOG_DEBUG("Config update validation failed",
                {"marker", "NWDC78"},
                {"selfId", SelfId()},
                {"error", *error},
                {"proposedConfig", *config});
            throw TExError() << "Config update validation failed: " << *error;
        }
    }

    TMonotonic TInvokeRequestHandlerActor::RetirePileLeases(const NKikimrBlobStorage::TStorageConfig& proposed) {
        const auto& current = *Self->StorageConfig;
        const auto& granted = current.GetClusterStateDetails().GetLocalGetBlock().GetPiles();
        if (PropositionMode != EPropositionMode::Normal || granted.empty()) {
            return {};
        }
        // Stop extending the retiring grants before proposing, while the nodes still acknowledge beats for the others.
        const auto grants = NBridge::MakeLocalLeaseGrants(current, proposed);
        for (int i = 0; i < granted.size(); ++i) {
            const ui32 epoch = granted[i].GetEpoch();
            if (epoch && (grants.size() <= static_cast<size_t>(i) || grants[i].GetEpoch() != epoch)) {
                const ui64 key = Self->GetGrantKey(TBridgePileId::FromPileIndex(i), epoch);
                if (Self->RetiringGrants.insert(key).second) {
                    RetiringGrants.push_back(key);
                }
            }
        }
        return Self->GetPileLeaseRetirement(RetiringGrants);
    }

    void TInvokeRequestHandlerActor::WaitOutPileLeases(TMonotonic until, std::function<void()> callback) {
        // nothing has been proposed yet, so the failover queued meanwhile interrupts the wait (see HandleFailoverQueued)
        if (Self->QueuedFailover(SelfId()) == TInvokeOperation::EKind::BridgeFailover) {
            throw TExRace() << "Waiting out pile leases interrupted by bridge failover";
        }
        OnLeasesRetired = [this, callback = std::move(callback)] {
            if (Self->QueuedFailover(SelfId()) == TInvokeOperation::EKind::BridgeFailover) {
                // the end of the wait may come before the notification of the failover queued meanwhile
                throw TExRace() << "Waiting out pile leases interrupted by bridge failover";
            }
            callback();
        };
        TActivationContext::Schedule(until, IEventHandle::New(TEvPrivate::EvLeasesRetired, 0, SelfId(), {}, nullptr, 0));
    }

    void TInvokeRequestHandlerActor::HandleLeasesRetired() {
        std::exchange(OnLeasesRetired, {})();
    }

    void TInvokeRequestHandlerActor::Handle(TEvPrivate::TEvConfigProposed::TPtr ev) {
        auto& msg = *ev->Get();

        YDB_LOG_DEBUG("OnConfigProposed",
            {"marker", "NWDC64"},
            {"selfId", SelfId()},
            {"errorReason", msg.ErrorReason},
            {"rootState", Self->RootState});

        YieldToQueuedFailover();
        if (msg.ErrorReason) {
            const bool voting = Self->StorageConfig && Self->UsesConfigBallot(*Self->StorageConfig);
            const auto *op = std::get_if<TInvokeExternalOperation>(&Query);
            bool failover = BridgeFailover || (op && op->Command.HasChangeDataCenterState());
            TResult::EStatus status = (voting || failover) && msg.NoQuorum ? TResult::NO_QUORUM : TResult::ERROR;
            return Finish(status, TStringBuilder() << "Config proposition failed: " << *msg.ErrorReason);
        } else if (FailoverBallot && msg.BallotCommitted) {
            return FinishConfigChange(msg.ProposedConfig);
        } else if (PropositionMode == EPropositionMode::Recovery && msg.BallotCommitted) {
            PropositionMode = EPropositionMode::Normal;
            CommitQuorumConfirmed = true;
            if (!Self->HasPreparedBallot()) {
                return PrepareConfigBallot();
            }
            return ExecuteQuery();
        } else if (PropositionMode == EPropositionMode::Recovery && !std::holds_alternative<TCollectConfigsAndPropose>(Query)) {
            if (BridgeFailover) {
                return ResumeAfterBridgeRecovery();
            }
            RetrySelfHealConfirmationOrFinish(TResult::RACE, "Configuration was recovered; retry the original operation");
        } else if (std::holds_alternative<TInvokeExternalOperation>(Query) && !msg.BallotCommitted) {
            StartCommitConfirmation(&msg.ProposedConfig);
        } else {
            FinishConfigChange(msg.ProposedConfig);
        }
    }

    void TInvokeRequestHandlerActor::FinishConfigChange(const NKikimrBlobStorage::TStorageConfig& committed) {
        Finish(TResult::OK, std::nullopt, [&](TResult *record) {
            if (ReassignGroupDiskResult) {
                record->MutableReassignGroupDisk()->CopyFrom(*ReassignGroupDiskResult);
            }
            if (const auto *op = std::get_if<TInvokeExternalOperation>(&Query); op && op->Command.HasChangeDataCenterState()) {
                record->MutableCommittedDataCenterStates()->CopyFrom(committed.GetDataCenterStates());
            }
        });
    }

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // Query termination and result delivery

    void TInvokeRequestHandlerActor::RunCommonChecks(bool requireScepter) {
        if (!Self->StorageConfig) {
            throw TExError() << "No agreed StorageConfig";
        } else if (auto error = ValidateConfig(*Self->StorageConfig)) {
            throw TExError() << "Current config validation failed: " << *error;
        } else if (requireScepter && !Self->Scepter) {
            throw TExRace() << "No scepter";
        }

        if (requireScepter) {
            Y_ABORT_UNLESS(Self->RootState == ERootState::IN_PROGRESS);
        }

        Y_ABORT_UNLESS(!Self->CurrentProposition);
    }

    void TInvokeRequestHandlerActor::Finish(TResult::EStatus status, std::optional<TStringBuf> errorReason,
            const std::function<void(TResult*)>& callback, bool sendResult) {
        TResult record;
        record.SetStatus(status);
        if (errorReason) {
            record.SetErrorReason(errorReason->data(), errorReason->size());
        }
        if (Self->Scepter) {
            auto *s = record.MutableScepter();
            s->SetId(Self->Scepter->Id);
            s->SetNodeId(SelfId().NodeId());
        }
        if (callback) {
            callback(&record);
        }

        YDB_LOG_DEBUG("Finish",
            {"marker", "NWDC61"},
            {"selfId", SelfId()},
            {"record", record});

        std::optional<TString> switchToError; // when set, we will switch distconf keeper to error state with this reason

        std::visit(TOverloaded{
            [&](TInvokeExternalOperation& op) {
                if (sendResult) {
                    auto ev = std::make_unique<TEvNodeConfigInvokeOnRootResult>();
                    record.Swap(&ev->Record);
                    auto response = IEventHandle::MakeUnique(op.Sender, SelfId(), ev.release(), 0, op.Cookie);
                    if (FreshConfigQueryGroup && (!FreshConfigQueryGroup->AdditionalRequests.empty()
                        || !FreshConfigQueryGroup->RefillRequests.empty())) {
                        auto buffer = response->ReleaseChainBuffer();
                        for (const auto& request : FreshConfigQueryGroup->AdditionalRequests) {
                            SendInvokeResult(IEventHandle::MakeUnique(TEvNodeConfigInvokeOnRootResult::EventType, 0,
                                request.Sender, SelfId(), buffer, request.Cookie), request.SessionId);
                        }
                        for (const auto& [nodeId, request] : FreshConfigQueryGroup->RefillRequests) {
                            SendInvokeResult(IEventHandle::MakeUnique(TEvNodeConfigInvokeOnRootResult::EventType, 0,
                                request.Sender, SelfId(), buffer, request.Cookie), request.SessionId);
                        }
                        if (op.Command.GetQueryConfig().GetRefillNodeId()) {
                            return;
                        }
                        response = IEventHandle::MakeUnique(TEvNodeConfigInvokeOnRootResult::EventType, 0,
                            op.Sender, SelfId(), std::move(buffer), op.Cookie);
                    }
                    SendInvokeResult(std::move(response), op.SessionId);
                }
            },
            [&](TCollectDisconnectedPileConfig& op) {
                if (status != TResult::OK && op.Retry && InvokePipelineGeneration == Self->InvokePipelineGeneration &&
                        Self->GetDisconnectedPileConfig() == op.Expected) {
                    InvokeOtherActor(*Self, &TDistributedConfigKeeper::ScheduleConfigPropagationRetry);
                }
            },
            [&](TCollectConfigsAndPropose&) {
                if (InvokePipelineGeneration == Self->InvokePipelineGeneration && status == TResult::OK) {
                    Self->ConfigRecoveryScheduled = false;
                    if (Self->ConfigRecoveryRequired) {
                        InvokeOtherActor(*Self, &TDistributedConfigKeeper::ScheduleConfigRecovery);
                    }
                } else if (InvokePipelineGeneration == Self->InvokePipelineGeneration) {
                    // reschedule operation
                    TActivationContext::Schedule(Self->CollectConfigsBackoffTimer.Next(),
                        IEventHandle::New(TEvPrivate::EvRetryCollectConfigsAndPropose, 0, Self->SelfId(), {}, nullptr,
                            InvokePipelineGeneration));
                }
            },
            [&](TProposeConfig&) {
                if (status != TResult::OK && InvokePipelineGeneration == Self->InvokePipelineGeneration &&
                        !Self->ShouldYieldToBridgeFailover(SelfId())) {
                    // we were asked to commit config, but error has occured
                    Y_ABORT_UNLESS(errorReason);
                    switchToError.emplace(*errorReason);
                }
            },
            [&](const TPromoteStaticGroup& op) {
                if (op.Sender == Self->StaticGroupStateActor) {
                    // The coordinator fences proposal acknowledgements by owner and cookie.
                    TActivationContext::Send(IEventHandle::New(op.Sender, Self->SelfId(),
                        NActors::NewEvent<NGroupSyncer::TEvGroupState::TEvProposalResult>(), 0, op.Cookie));
                }
            }
        }, Query);

        // terminate this actor
        if (status != TResult::OK && Self->Scepter && !Detached && InvokePipelineGeneration == Self->InvokePipelineGeneration
                && Self->UsesConfigBallot(*Self->StorageConfig) && Self->ConfigRecoveryRequired
                && !std::holds_alternative<TCollectConfigsAndPropose>(Query)) {
            InvokeOtherActor(*Self, &TDistributedConfigKeeper::ScheduleConfigRecovery);
        }
        PassAway();

        // reset root state in keeper actor if this query is still valid and there is no pending proposition
        if (InvokePipelineGeneration == Self->InvokePipelineGeneration && !Self->CurrentProposition && !InvokedWithoutScepter) {
            if (Self->RootState == ERootState::IN_PROGRESS) {
                Self->RootState = ERootState::RELAX;
            } else {
                Y_ABORT_UNLESS(Self->RootState == ERootState::INITIAL); // this operation has been executed without a scepter
            }
        }

        if (switchToError) {
            InvokeOtherActor(*Self, &TDistributedConfigKeeper::SwitchToError, std::move(*switchToError));
        }
    }

    void TInvokeRequestHandlerActor::DetachQuery() {
        Y_ABORT_UNLESS(!LifetimeToken.expired()); // otherwise we shouldn't handle this message at all
        Y_ABORT_UNLESS(!WaitingReplyFromNode); // same thing
        Y_ABORT_UNLESS(!Detached); // can't be called twice

        Detached = true;
        Self->DetachedQueries.insert(SelfId());

        // reset parent state in the same way we would do when we finish processing this query
        if (InvokePipelineGeneration == Self->InvokePipelineGeneration && !Self->CurrentProposition && !InvokedWithoutScepter) {
            if (Self->RootState == ERootState::IN_PROGRESS) {
                Self->RootState = ERootState::RELAX;
            } else {
                Y_ABORT_UNLESS(Self->RootState == ERootState::INITIAL);
            }
        }

        // notify parent actor so it could continue processing queries
        TActivationContext::Send(IEventHandle::New(TEvPrivate::EvQueryFinished, 0, Self->SelfId(), SelfId(), nullptr,
            InvokePipelineGeneration));
    }

    void TInvokeRequestHandlerActor::PassAway() {
        if (!LifetimeToken.expired()) {
            if (FreshConfigQueryGroup) {
                for (const auto& [nodeId, request] : FreshConfigQueryGroup->RefillRequests) {
                    const auto it = Self->PendingRefillQueryGroups.find(nodeId);
                    if (it != Self->PendingRefillQueryGroups.end() && it->second.lock() == FreshConfigQueryGroup) {
                        Self->PendingRefillQueryGroups.erase(it);
                    }
                }
            }
            std::erase_if(Self->ConsoleConfigValidationQ, [actorId = SelfId()](const auto& item) {
                return std::get<0>(item) == actorId;
            });
            if (Detached) {
                const size_t n = Self->DetachedQueries.erase(SelfId());
                Y_ABORT_UNLESS(n == 1);
                TActivationContext::Send(IEventHandle::New(TEvents::TSystem::Unsubscribe, 0, MakeBlobStorageNodeWardenID(
                    SelfId().NodeId()), SelfId(), nullptr, 0)); // unsubscribe from receiving config updates
            } else if (!WaitingReplyFromNode) {
                TActivationContext::Send(IEventHandle::New(TEvPrivate::EvQueryFinished, 0, Self->SelfId(), SelfId(),
                    nullptr, InvokePipelineGeneration));
            }
        }

        if (ControllerPipeId) {
            NTabletPipe::CloseAndForgetClient(SelfId(), ControllerPipeId);
        }

        UnsubscribeInterconnect();

        if (!LifetimeToken.expired()) {
            for (const ui64 key : RetiringGrants) {
                Self->RetiringGrants.erase(key);
            }
        }

        TActor::PassAway();
    }

    STFUNC(TInvokeRequestHandlerActor::StateFunc) {
        if (LifetimeToken.expired()) {
            return PassAway();
        }
        if (!WaitingReplyFromNode && !Detached && InvokePipelineGeneration != Self->InvokePipelineGeneration
            && ev->GetTypeRewrite() != TEvPrivate::EvAbortQuery && ev->GetTypeRewrite() != TEvents::TSystem::Poison) {
            return Finish(TResult::RACE, "root operation superseded");
        }
        try {
            STRICT_STFUNC_BODY(
                cFunc(TEvPrivate::EvExecuteQuery, HandleExecuteQuery);
                cFunc(TEvPrivate::EvFailoverQueued, HandleFailoverQueued);
                cFunc(TEvPrivate::EvLeasesRetired, HandleLeasesRetired);
                hFunc(TEvPrivate::TEvAbortQuery, Handle);
                hFunc(TEvNodeConfigInvokeOnRootResult, Handle);
                hFunc(TEvNodeConfigGather, Handle);
                hFunc(TEvPrivate::TEvConfigProposed, Handle);
                hFunc(TEvInterconnect::TEvNodeConnected, Handle);
                hFunc(TEvInterconnect::TEvNodeDisconnected, Handle);
                hFunc(TEvBlobStorage::TEvVStatusResult, Handle);
                hFunc(TEvents::TEvUndelivered, Handle);
                hFunc(TEvNodeWardenBaseConfig, Handle);
                cFunc(TEvents::TSystem::Poison, PassAway);
                hFunc(TEvBlobStorage::TEvControllerValidateConfigResponse, Handle);
                hFunc(TEvTabletPipe::TEvClientConnected, Handle);
                hFunc(TEvTabletPipe::TEvClientDestroyed, Handle);
                hFunc(TEvBlobStorage::TEvControllerConfigResponse, Handle);
                hFunc(TEvBlobStorage::TEvControllerDistconfResponse, Handle);
                hFunc(TEvNodeWardenStorageConfig, Handle);
                fFunc(TEvents::TSystem::Wakeup, HandleWakeup);
            )
        } catch (const TExError& error) {
            Finish(error.Status, error.what());
            if (error.IsCritical) {
                Y_DEBUG_ABORT("critical error during query processing: %s", error.what());
            }
        }
    }

    void TDistributedConfigKeeper::HandleInvokeOnRoot(TEvNodeConfigInvokeOnRoot::TPtr ev) {
        if (ev->Get()->LocalStateStorageSelfHealStep && (!Scepter || Binding || !IsCurrentStateStorageSelfHealActor(ev->Sender))) {
            auto response = std::make_unique<TEvNodeConfigInvokeOnRootResult>();
            response->Record.SetStatus(NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::RACE);
            response->Record.SetErrorReason("State Storage self-heal was superseded");
            SendInvokeResult(ev->Sender, SelfId(), ev->Cookie, ev->InterconnectSession, std::move(response));
            return;
        }
        if (ev->Get()->Record.HasValidateTargetedProposition()) {
            const auto& request = ev->Get()->Record.GetValidateTargetedProposition();
            const ui32 nodeId = ev->Sender.NodeId();
            bool confirmed = false;
            if (!IsBridged() && Scepter && CurrentProposition && IsPropositionCurrent(*CurrentProposition)
                && request.HasConfig()
                && TStorageConfigMeta(request.GetConfig()) == TStorageConfigMeta(CurrentProposition->StorageConfig)) {
                const auto it = ScatterTasks.find(request.GetScatterCookie());
                if (it != ScatterTasks.end()) {
                    const TScatterTask& task = it->second;
                    const auto containsNode = [nodeId](const auto& node) { return node.GetNodeId() == nodeId; };
                    const auto& proposed = CurrentProposition->StorageConfig;
                    confirmed = std::holds_alternative<TScatterTaskOriginFsm>(task.Origin)
                                && task.ScepterCounter == ScepterCounter
                                && task.Request.HasTaskId() && task.Request.GetTaskId() == request.GetTaskId()
                                && task.Request.HasProposeStorageConfig() && !task.Request.GetProposeStorageConfig().HasBallot()
                                && TStorageConfigMeta(task.Request.GetProposeStorageConfig().GetConfig())
                                   == TStorageConfigMeta(proposed)
                                && AddedNodesScatterTasks.contains({nodeId, request.GetScatterCookie()})
                                && task.PendingNodes.contains(nodeId)
                                && !std::ranges::any_of(CurrentProposition->Base->GetAllNodes(), containsNode)
                                && std::ranges::any_of(proposed.GetAllNodes(), containsNode);
                }
            }
            auto response = std::make_unique<TEvNodeConfigInvokeOnRootResult>();
            response->Record.SetStatus(NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK);
            response->Record.MutableValidateTargetedProposition()->SetConfirmed(confirmed);
            if (confirmed) {
                auto *scepter = response->Record.MutableScepter();
                scepter->SetId(Scepter->Id);
                scepter->SetNodeId(SelfId().NodeId());
            }
            SendInvokeResult(ev->Sender, SelfId(), ev->Cookie, ev->InterconnectSession, std::move(response));
            return;
        }
        if (ev->Get()->Record.HasQueryWorkingRoot()) {
            auto response = std::make_unique<TEvNodeConfigInvokeOnRootResult>();
            response->Record.SetStatus(NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK);
            if (Scepter && HasStaticGroupConfig() && QuorumValid && GlobalQuorum) {
                auto *scepter = response->Record.MutableScepter();
                scepter->SetId(Scepter->Id);
                scepter->SetNodeId(SelfId().NodeId());
            }
            SendInvokeResult(ev->Sender, SelfId(), ev->Cookie, ev->InterconnectSession, std::move(response));
            return;
        }
        if (const auto& record = ev->Get()->Record; !IsSelfStatic && (record.HasQueryBridgeRollbackStatus() ||
                record.HasRollbackBridge() || record.HasChangeDataCenterState())) {
            if (ConnectedToStaticNode && StaticNodeSessionId) {
                // dynamic nodes have no binding of their own, the static node they are subscribed to forwards it
                ForwardInvokeOnRoot(std::move(ev), ConnectedToStaticNode);
            } else {
                auto response = std::make_unique<TEvNodeConfigInvokeOnRootResult>();
                response->Record.SetStatus(NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::NO_QUORUM);
                response->Record.SetErrorReason(record.HasChangeDataCenterState()
                    ? "No static node connection for the data center operation"
                    : "No static node connection for the rollback of the bridged cluster");
                SendInvokeResult(ev->Sender, SelfId(), ev->Cookie, ev->InterconnectSession, std::move(response));
            }
            return;
        }
        if (ev->Get()->Record.HasQueryBridgeRollbackStatus()) {
            if (!Halted && !Binding) {
                // the root collects it; static nodes having binding forward it to the root as usual
                if (Scepter && StorageConfig) {
                    QueryBridgeRollbackStatus(std::move(ev));
                } else {
                    auto response = std::make_unique<TEvNodeConfigInvokeOnRootResult>();
                    response->Record.SetStatus(NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::RACE);
                    response->Record.SetErrorReason("No scepter");
                    SendInvokeResult(ev->Sender, SelfId(), ev->Cookie, ev->InterconnectSession, std::move(response));
                }
                return;
            }
        }
        if (ev->Get()->Record.HasQueryPileConnectivity()) {
            if (!IsSelfStatic && ConnectedToStaticNode && StaticNodeSessionId) {
                // Dynamic nodes subscribe to static nodes; they have no binding subtree of their own.
                ForwardInvokeOnRoot(std::move(ev), ConnectedToStaticNode);
                return;
            }
            if (!IsSelfStatic || !(Binding && Binding->RootNodeId)) {
                auto response = std::make_unique<TEvNodeConfigInvokeOnRootResult>();
                if (!IsSelfStatic) {
                    response->Record.SetStatus(NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::NO_QUORUM);
                    response->Record.SetErrorReason("No static node connection for pile connectivity query");
                } else {
                    FillPileConnectivity(response->Record);
                }
                // A component top must answer even while binding or running a stalled proposition.
                SendInvokeResult(ev->Sender, SelfId(), ev->Cookie, ev->InterconnectSession, std::move(response));
                return;
            }
        }
        if (Halted) {
            auto response = std::make_unique<TEvNodeConfigInvokeOnRootResult>();
            response->Record.SetStatus(NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::ERROR);
            response->Record.SetErrorReason("distconf is halted on this node");
            SendInvokeResult(ev->Sender, SelfId(), ev->Cookie, ev->InterconnectSession, std::move(response));
        } else if (Binding && !Binding->RootNodeId) { // binding is in progess, wait for it to complete
            InvokeOnRootPending.push_back(std::move(ev));
        } else if (Binding) {
            // we have binding, so we have to forward this message to 'hop' node and return answer
            ForwardInvokeOnRoot(std::move(ev), Binding->NodeId);
        } else {
            Invoke(TInvokeExternalOperation{
                .Command = std::move(ev->Get()->Record),
                .Sender = ev->Sender,
                .SessionId = ev->InterconnectSession,
                .Cookie = ev->Cookie,
                .LocalStateStorageSelfHealStep = ev->Get()->LocalStateStorageSelfHealStep,
            });
        }
    }

    // gets the reports of nodes on whether they run with BridgeConfig for the rollback status, see
    // TDistributedConfigKeeper::QueryBridgeRollbackStatus
    class TBridgeRollbackStatusCollector : public TActor<TBridgeRollbackStatusCollector> {
        TDistributedConfigKeeper *const Self;

    public:
        explicit TBridgeRollbackStatusCollector(TDistributedConfigKeeper *self)
            : TActor(&TThis::StateFunc)
            , Self(self)
        {}

        void Handle(TEvNodeConfigGather::TPtr ev) {
            Self->FinishBridgeRollbackStatus(ev->Get()->Record); // aborted one included
            PassAway();
        }

        STRICT_STFUNC(StateFunc,
            hFunc(TEvNodeConfigGather, Handle)
            cFunc(TEvents::TSystem::Poison, PassAway)
        )
    };

    void TDistributedConfigKeeper::QueryBridgeRollbackStatus(TEvNodeConfigInvokeOnRoot::TPtr ev) {
        BridgeRollbackStatusWaiters.push_back({ev->Sender, ev->Cookie, ev->InterconnectSession});
        if (BridgeRollbackStatusCollector) {
            return; // it gets the result of the collection being done
        }
        // nodes report whether they run with BridgeConfig the same way they do for the conversion
        BridgeRollbackStatusCollector = RegisterWithSameMailbox(new TBridgeRollbackStatusCollector(this));
        TEvScatter task;
        task.MutableCollectBridgeCapability();
        task.SetTaskId(RandomNumber<ui64>());
        IssueScatterTask(TActorId(*BridgeRollbackStatusCollector), std::move(task));
    }

    void TDistributedConfigKeeper::FinishBridgeRollbackStatus(const TEvGather& gather) {
        BridgeRollbackStatusCollector.reset();

        NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult record;
        if (gather.GetAborted() || !gather.HasCollectBridgeCapability() || !StorageConfig) {
            record.SetStatus(NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::RACE);
            record.SetErrorReason("Collection of node reports was aborted due to loss of quorum or other error");
        } else {
            const auto& response = gather.GetCollectBridgeCapability();
            const std::set<ui32> bridgeConfigNodeIds(response.GetCapableNodeIds().begin(),
                response.GetCapableNodeIds().end());
            THashSet<ui32> reported(response.GetNotCapableNodeIds().begin(), response.GetNotCapableNodeIds().end());
            reported.insert(bridgeConfigNodeIds.begin(), bridgeConfigNodeIds.end());
            // static nodes not reporting may still run with BridgeConfig and come back later, dynamic nodes not
            // connected can't be enumerated
            std::set<ui32> unreported;
            for (const auto& node : StorageConfig->GetAllNodes()) {
                if (!reported.contains(node.GetNodeId())) {
                    unreported.insert(node.GetNodeId());
                }
            }

            record.SetStatus(NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK);
            auto *status = record.MutableBridgeRollbackStatus();
            status->SetHasClusterState(StorageConfig->HasClusterState());
            const auto& details = StorageConfig->GetClusterStateDetails();
            if (const auto& op = details.GetPendingPileOperation(); NBridge::IsRollbackPending(details)) {
                status->SetRollbackInProgress(true);
                if (op.HasErrorReason()) {
                    status->SetErrorReason(op.GetErrorReason());
                }
            }
            for (const ui32 nodeId : bridgeConfigNodeIds) {
                status->AddBridgeConfigNodeIds(nodeId);
            }
            for (const ui32 nodeId : unreported) {
                status->AddUnreportedStaticNodeIds(nodeId);
            }
        }

        for (const auto& waiter : std::exchange(BridgeRollbackStatusWaiters, {})) {
            auto response = std::make_unique<TEvNodeConfigInvokeOnRootResult>();
            response->Record.CopyFrom(record);
            SendInvokeResult(waiter.Sender, SelfId(), waiter.Cookie, waiter.SessionId, std::move(response));
        }
    }

    void TDistributedConfigKeeper::ForwardInvokeOnRoot(TEvNodeConfigInvokeOnRoot::TPtr ev, ui32 hopNodeId) {
        const TActorId actorId = RegisterWithSameMailbox(new TInvokeRequestHandlerActor(this, {
            .Command = ev->Get()->Record,
            .Sender = ev->Sender,
            .SessionId = ev->InterconnectSession,
            .Cookie = ev->Cookie,
        }, hopNodeId));
        TActivationContext::Send(IEventHandle::New(MakeBlobStorageNodeWardenID(hopNodeId), actorId,
            ev->Release().Release(), IEventHandle::FlagSubscribeOnSession));
    }

    TDistributedConfigKeeper::TInvokeOperation::EKind TInvokeRequestHandlerActor::ClassifyForQueue() {
        using EKind = TInvokeOperation::EKind;
        if (const auto* op = std::get_if<TInvokeExternalOperation>(&Query)) {
            if (op->Command.HasReplaceStorageConfig()) {
                return EKind::ConfigUpdate;
            }
            if (op->Command.HasChangeDataCenterState() && CanPrioritizeDataCenterChange(op->Command.GetChangeDataCenterState())) {
                return EKind::DataCenterFailover;
            }
            if (op->Command.HasSwitchBridgeClusterState() && Self->IsBridged() && Self->StorageConfig->GetGeneration()) {
                try {
                    BridgeFailover = ValidateBridgeSwitch(op->Command.GetSwitchBridgeClusterState());
                    return BridgeFailover ? EKind::BridgeFailover : EKind::Regular;
                } catch (const TExError&) {
                    return EKind::Regular;
                }
            }
        } else if (std::holds_alternative<TProposeConfig>(Query) || std::holds_alternative<TCollectConfigsAndPropose>(Query)) {
            return EKind::ConfigUpdate;
        }
        return EKind::Regular;
    }

    void TDistributedConfigKeeper::Invoke(TInvokeQuery&& query) {
        const bool deferExecution = RootState == ERootState::ERROR_TIMEOUT;
        auto& queue = deferExecution ? InvokePending : InvokeQ;
        std::shared_ptr<TFreshConfigQueryGroup> group;
        if (auto *op = std::get_if<TInvokeExternalOperation>(&query); op && !IsBridged()
            && op->Command.HasQueryConfig() && op->Command.GetQueryConfig().GetRequireFresh()) {
            const ui32 refillNodeId = op->Command.GetQueryConfig().GetRefillNodeId();
            if (refillNodeId) {
                const auto it = PendingRefillQueryGroups.find(refillNodeId);
                if (it != PendingRefillQueryGroups.end()) {
                    if (auto pending = it->second.lock()) {
                        auto request = std::exchange(pending->RefillRequests.at(refillNodeId), std::move(*op));
                        auto response = std::make_unique<TEvNodeConfigInvokeOnRootResult>();
                        response->Record.SetStatus(NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::RACE);
                        response->Record.SetErrorReason("refill request superseded");
                        SendInvokeResult(request.Sender, SelfId(), request.Cookie, request.SessionId, std::move(response));
                        return;
                    }
                    PendingRefillQueryGroups.erase(it);
                }
            }
            group = PendingFreshConfigQueryGroup.lock();
            if (group && !group->Started && !queue.empty() && queue.back().ActorId == group->ActorId) {
                if (refillNodeId) {
                    group->RefillRequests.emplace(refillNodeId, std::move(*op));
                    PendingRefillQueryGroups[refillNodeId] = group;
                } else {
                    group->AdditionalRequests.push_back(std::move(*op));
                }
                return;
            }
            group = std::make_shared<TFreshConfigQueryGroup>();
            PendingFreshConfigQueryGroup = group;
            if (refillNodeId) {
                group->RefillRequests.emplace(refillNodeId, *op);
                PendingRefillQueryGroups[refillNodeId] = group;
            }
        }
        auto* handler = new TInvokeRequestHandlerActor(this, std::move(query), group);
        const TActorId actorId = RegisterWithSameMailbox(handler);
        if (group) {
            group->ActorId = actorId;
        }
        TInvokeOperation operation{actorId, handler->ClassifyForQueue()};
        const bool start = !deferExecution && queue.empty();
        auto pos = queue.end();
        if (operation.IsFailover() && !queue.empty()) {
            pos = std::find_if(deferExecution ? queue.begin() : std::next(queue.begin()), queue.end(),
                [](const TInvokeOperation& item) { return !item.IsFailover(); });
        }
        queue.insert(pos, operation);
        if (start) {
            TActivationContext::Send(IEventHandle::New(TEvPrivate::EvExecuteQuery, 0, actorId, {}, nullptr, 0));
        } else if (!deferExecution && QueuedFailover(queue.front().ActorId) && queue[1].ActorId == actorId) {
            if (CurrentProposition && ShouldYieldToBridgeFailover(queue.front().ActorId)) {
                const auto& command = std::get<TInvokeExternalOperation>(handler->Query).Command.GetSwitchBridgeClusterState();
                ExpireScatterTask(CurrentProposition->ScatterCookie, false, &command.GetNewClusterState());
            } else {
                TActivationContext::Send(IEventHandle::New(TEvPrivate::EvFailoverQueued, 0, queue.front().ActorId, SelfId(), nullptr, 0));
            }
        }
    }

    void TDistributedConfigKeeper::HandleQueryFinished(STFUNC_SIG) {
        if (ev->Cookie != InvokePipelineGeneration) {
            Y_ABORT_UNLESS(ev->Cookie < InvokePipelineGeneration);
            return; // a race with aborted query
        }

        Y_ABORT_UNLESS(!InvokeQ.empty());
        auto& front = InvokeQ.front();
        Y_ABORT_UNLESS(front.ActorId == ev->Sender);
        if (CurrentProposition) {
            Y_ABORT_UNLESS(CurrentProposition->ActorId == ev->Sender);
            Y_ABORT_UNLESS(!DeadActorWaitingForProposition);
            DeadActorWaitingForProposition = true;
        } else {
            InvokeQ.pop_front();
            if (InvokeQ.empty()) {
                CheckForConfigUpdate();
            } else {
                TActivationContext::Send(IEventHandle::New(TEvPrivate::EvExecuteQuery, 0, InvokeQ.front().ActorId, {},
                    nullptr, 0));
            }
        }
    }

    void TDistributedConfigKeeper::OpQueueOnError(const TString& errorReason) {
        PendingFreshConfigQueryGroup.reset();
        PendingRefillQueryGroups.clear();
        for (const auto& item : std::exchange(InvokeQ, {})) {
            Send(item.ActorId, NActors::NewEvent<TEvPrivate::TEvAbortQuery>(errorReason));
        }
        DeadActorWaitingForProposition = false;
        ++InvokePipelineGeneration;
    }

} // NKikimr::NStorage
