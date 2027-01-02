#include "distconf.h"
#include "distconf_invoke.h"
#include "distconf_quorum.h"

#include <library/cpp/containers/absl/flat_hash_set.h>

#include <ydb/core/config/validation/validators.h>
#include <ydb/library/actors/interconnect/interconnect.h>
#include <ydb/library/actors/retro_tracing/collector/retro_span_deserialization.h>
#include <ydb/library/actors/retro_tracing/span/retro_span.h>
#include <ydb/library/actors/retro_tracing/span/span_buffer.h>
#include <ydb/library/protobuf_printer/security_printer.h>

#define YDB_LOG_THIS_FILE_COMPONENT BS_NODE

namespace NKikimr::NStorage {

    namespace {
        bool IsBootstrapProposition(const NKikimrBlobStorage::TStorageConfig& config) {
            return config.GetGeneration() == 1 && config.HasPrevConfig() && !config.GetPrevConfig().GetGeneration();
        }
    }

    static bool RequiresDataCenterQuorumSupport(const NKikimrBlobStorage::TStorageConfig& config) {
        return HasExcludedDataCenters(config) || HasExcludedDataCenters(config.GetPrevConfig());
    }

    static EDataCenterTransition RecoverDataCenterTransition(const NKikimrBlobStorage::TStorageConfig& proposal,
            const NKikimrBlobStorage::TStorageConfig *base) {
        const NKikimrBlobStorage::TStorageConfig& parent = proposal.GetPrevConfig();
        if (!base || TStorageConfigMeta(*base) != TStorageConfigMeta(parent)
                || ClassifyDataCenterTransition(*base, parent) != EDataCenterTransition::Unchanged) {
            return EDataCenterTransition::Invalid;
        }
        return ClassifyDataCenterTransition(*base, proposal);
    }

    void TDistributedConfigKeeper::UpdateQuorums() {
        // update quorum flags, if something has changed
        if (!std::exchange(QuorumValid, true)) {
            // recalculate global and local pile quorums
            Y_ABORT_UNLESS(StorageConfig);
            GlobalQuorum = HasConnectedNodeQuorum(*StorageConfig);
            ConnectedUnsyncedPiles.clear();

            // recalculate unsynced piles' quorum too
            if (BridgeInfo) {
                const bool voting = UsesConfigBallot(*StorageConfig);
                std::vector<TNodeIdentifier> connected;
                for (const auto& pile : BridgeInfo->Piles) {
                    if (pile.State != NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_1) {
                        continue;
                    }
                    if (connected.empty()) {
                        connected = GetConnectedNodes();
                    }
                    if (HasNodeQuorum(*StorageConfig, connected, pile.BridgePileId, *Cfg, nullptr, !voting)
                            && (!voting || HasNodeQuorum(*StorageConfig, connected, {}, *Cfg, nullptr))) {
                        ConnectedUnsyncedPiles.insert(pile.BridgePileId);
                    }
                }
                if (!ConnectedUnsyncedPiles.empty() && InvokeQ.empty()) {
                    CheckForConfigUpdate();
                }
            }
        }
    }

    std::vector<TNodeIdentifier> TDistributedConfigKeeper::GetConnectedNodes() const {
        std::vector<TNodeIdentifier> connected;
        connected.reserve(AllBoundNodes.size());
        for (const auto& [nodeId, node] : AllBoundNodes) {
            connected.push_back(nodeId);
        }
        return connected;
    }

    void TDistributedConfigKeeper::FillPileConnectivity(NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult& record) {
        using TResult = NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult;
        if (!IsBridged() || !StorageConfig || !Cfg) {
            record.SetStatus(TResult::ERROR);
            record.SetErrorReason("cluster is not bridged");
            return;
        }

        std::vector<TNodeIdentifier> connected = GetConnectedNodes();
        absl::flat_hash_set<ui32> connectedNodeIds;
        connectedNodeIds.reserve(connected.size());
        for (const auto& nodeId : connected) {
            connectedNodeIds.insert(nodeId.NodeId());
        }

        auto *report = record.MutablePileConnectivity();
        report->SetReporterNodeId(SelfId().NodeId());
        report->SetHasScepter(static_cast<bool>(Scepter));
        report->SetBindingInProgress(Binding && !Binding->RootNodeId);
        report->SetClusterStateGeneration(StorageConfig->GetClusterState().GetGeneration());

        for (const auto& pile : BridgeInfo->Piles) {
            if (pile.IsFreeSlot) {
                continue;
            }

            auto *item = report->AddPiles();
            pile.BridgePileId.CopyToProto(item, &TResult::TPileConnectivity::TPile::SetBridgePileId);
            item->SetPileName(pile.Name);

            item->SetNumStaticNodes(pile.StaticNodeIds.size());
            const ui32 numConnected = std::ranges::count_if(pile.StaticNodeIds, [&](ui32 nodeId) {
                return connectedNodeIds.contains(nodeId);
            });
            item->SetNumConnectedStaticNodes(numConnected);

            // An inactive pile may have no static-group part, making storage quorum vacuously true.
            item->SetHasNodeQuorum(numConnected && pile.State != NKikimrBridge::TClusterState::INACTIVE
                && HasNodeQuorum(*StorageConfig, connected, pile.BridgePileId, *Cfg, nullptr, true));

            const auto traits = NBridge::PileStateTraits(pile.State);
            item->SetRequiresConfigQuorum(traits.RequiresConfigQuorum);
            item->SetRequiresDataQuorum(traits.RequiresDataQuorum);
        }

        record.SetStatus(TResult::OK);
    }

    void TDistributedConfigKeeper::ReconcileNodeRole() {
        UpdateQuorums();
        if (Halted) {
            return; // the halted keeper neither binds nor takes the scepter
        }
        if (RootProbe && ((HasStaticGroupConfig() && !ConfigRecoveryRequired) || !AllNodeIds.contains(RootProbe->NodeId)
                          || AllBoundNodes.contains(AllNodeIds.at(RootProbe->NodeId)))) {
            AbortRootProbe();
        }
        if (!Binding && !Scepter && !GlobalQuorum && RootState == ERootState::INITIAL && InvokeQ.empty()
                && std::exchange(BridgeConfigCheckPending, false)) {
            if (const auto latest = GetDisconnectedPileConfig()) {
                Invoke(TCollectDisconnectedPileConfig{*latest});
            }
        }
        IssueNextBindRequest();

        Y_VERIFY_S(Binding ? (RootState == ERootState::INITIAL || RootState == ERootState::ERROR_TIMEOUT) && !Scepter :
            RootState == ERootState::INITIAL || RootState == ERootState::ERROR_TIMEOUT ? !Scepter :
            static_cast<bool>(Scepter),
            "Binding# " << (Binding ? Binding->ToString() : "<null>")
            << " RootState# " << RootState
            << " Scepter# " << (Scepter ? ToString(Scepter->Id) : "<null>"));

        // check if we can't start any root activities right now
        if (Binding || RootState == ERootState::ERROR_TIMEOUT) {
            return;
        }

        if (!Scepter && GlobalQuorum) {
            Scepter = std::make_shared<TScepter>();
            BecomeRoot();
        } else if (Scepter && !GlobalQuorum) {
            // if we have local pile quorum, then do not switch into error state, we'll start collecting configs locally
            SwitchToError("quorum lost");
        }
    }

    void TDistributedConfigKeeper::HandleRetryCollectConfigsAndPropose(STATEFN_SIG) {
        YDB_LOG_DEBUG("HandleRetryCollectConfigsAndPropose",
            {"marker", "NWDC84"},
            {"cookie", ev->Cookie},
            {"invokePipelineGeneration", InvokePipelineGeneration});
        if (ev->Cookie == InvokePipelineGeneration) {
            Y_ABORT_UNLESS(Scepter);
            Y_ABORT_UNLESS(!Binding);
            ConfigRecoveryScheduled = true;
            Invoke(TCollectConfigsAndPropose{});
        }
    }

    void TDistributedConfigKeeper::BecomeRoot() {
        YDB_LOG_DEBUG("BecomeRoot",
            {"marker", "NWDC85"},
            {"rootState", RootState},
            {"invokeQSize", InvokeQ.size()});

        // establish connection to console tablet (if we have means to do it)
        Y_ABORT_UNLESS(!ConsolePipeId);
        ConnectToConsole();

        // switch to correct state
        Y_VERIFY_S(RootState == ERootState::INITIAL, "RootState# " << RootState);
        RootState = ERootState::RELAX;

        KnownAppliedConfig.reset();
        KnownAppliedConfigConflicting = false;
        MaxObservedConfigGeneration = StorageConfig->GetGeneration();
        RememberAppliedConfig(*StorageConfig);
        for (const auto& [nodeId, node] : AllBoundNodes) {
            RememberAppliedConfig(node.Configs.back());
        }
        ConfigRecoveryRequired = (!IsBridged() || UsesConfigBallot(*StorageConfig)) && (StorageConfig->GetGeneration() || KnownAppliedConfig);
        ++ConfigRecoveryGeneration;

        // start config collection
        ConfigRecoveryScheduled = true;
        Invoke(TCollectConfigsAndPropose{});
        CollectConfigsBackoffTimer.Reset();

        // The previous root may have lost a selfheal actor mid-reconfiguration.
        // Pull fresh statuses even if Sentinel has observed no node changes.
        StartStateStorageSelfHealRefresh();
        RefreshStaticGroupRepairs();
        ScheduleBeat();
    }

    void TDistributedConfigKeeper::UnbecomeRoot() {
        Beats.clear();
        RecoveredRetirement.reset(); // the leases may have been extended by other roots meanwhile
        AbortRootProbe();
        StopStaticGroupRepairs();
        CancelStateStorageSelfHealRefresh();
        StateStorageSelfHealRefreshStarted = false;
        if (StateStorageSelfHealActor) {
            Send(IEventHandle::New(TEvents::TSystem::Poison, 0, StateStorageSelfHealActor.value(), SelfId(), nullptr, 0));
            StateStorageSelfHealActor.reset();
        }
        DisconnectFromConsole();
    }

    void TDistributedConfigKeeper::SwitchToError(const TString& reason) {
        YDB_LOG_NOTICE("SwitchToError",
            {"marker", "NWDC38"},
            {"rootState", RootState},
            {"reason", reason});
        Y_ABORT_UNLESS(RootState != ERootState::ERROR_TIMEOUT);
        StopRootActivities(reason);
        RootState = ERootState::ERROR_TIMEOUT;
        ErrorReason = reason;
        const TDuration timeout = TDuration::FromValue(ErrorTimeout.GetValue() * (25 + RandomNumber(51u)) / 50);
        TActivationContext::Schedule(timeout, IEventHandle::New(TEvPrivate::EvErrorTimeout, 0, SelfId(), {}, nullptr, 0));
    }

    void TDistributedConfigKeeper::StopRootActivities(const TString& reason) {
        PreparedBallot.reset();
        ConfigPropagationRetryScheduled = false;
        ConfigRecoveryScheduled = false;
        ConfigRecoveryRequired = false;
        KnownAppliedConfig.reset();
        KnownAppliedConfigConflicting = false;
        if (Scepter) {
            UnbecomeRoot();
            Scepter.reset();
            ++ScepterCounter;
        }
        RootState = ERootState::INITIAL;
        OpQueueOnError(reason);
        if (CurrentProposition) {
            UndoCurrentPropositionNodeChange(*CurrentProposition);
            CurrentProposition.reset();
        }
        CurrentSelfAssemblyUUID.reset();
        ApplyConfigUpdateToDynamicNodes(true);
        AbortAllScatterTasks(std::nullopt);
    }

    void TDistributedConfigKeeper::HandleErrorTimeout() {
        YDB_LOG_DEBUG("Error timeout hit",
            {"marker", "NWDC20"});
        Y_ABORT_UNLESS(RootState == ERootState::ERROR_TIMEOUT);
        Y_ABORT_UNLESS(!Scepter);
        Y_ABORT_UNLESS(InvokeQ.empty());
        RootState = ERootState::INITIAL;
        ErrorReason = {};
        InvokeQ = std::exchange(InvokePending, {});
        if (!InvokeQ.empty()) {
            TActivationContext::Send(IEventHandle::New(TEvPrivate::EvExecuteQuery, 0, InvokeQ.front().ActorId, {}, nullptr, 0));
        }
    }

    void TDistributedConfigKeeper::UndoCurrentPropositionNodeChange(TProposition& proposition) {
        if (!proposition.AddedOrChangedNodeIdentifiers.empty()) {
            Send(GetNameserviceActorId(), NActors::NewEvent<TEvNodeWardenStorageConfig>(StorageConfig, SelfManagementEnabled, BridgeInfo));
            if (Cfg->BridgeConfig) {
                Send(MakeDistconfBridgeConnectionCheckerActorId(), NActors::NewEvent<TEvNodeWardenStorageConfig>(
                    StorageConfig, SelfManagementEnabled, BridgeInfo, CommittedStorageConfig));
                Send(MakeDistconfBridgeConnectionCheckerActorId(),
                    NActors::NewEvent<TEvPrivate::TEvUpdateBridgeFeatureRequirement>(std::nullopt));
            }
            for (const auto& node : proposition.AddedOrChangedNodeIdentifiers) {
                UnsubscribeQueue.insert(node.NodeId());
            }
        }
    }

    void TDistributedConfigKeeper::ProcessGather(TEvGather *res) {
        YDB_LOG_DEBUG("ProcessGather",
            {"marker", "NWDC27"},
            {"rootState", RootState},
            {"res", *res});

        if (!res) {
            return SwitchToError("leadership lost while executing query");
        }

        switch (res->GetResponseCase()) {
            case TEvGather::kPrepareStorageConfig:
            case TEvGather::kCollectConfigs:
                Y_DEBUG_ABORT();
                break;

            case TEvGather::kProposeStorageConfig:
                return ProcessProposeStorageConfig(res->MutableProposeStorageConfig());

            case TEvGather::kDemandRetroTrace:
                return;

            case TEvGather::kCollectBridgeCapability:
                Y_DEBUG_ABORT();
                break;

            case TEvGather::RESPONSE_NOT_SET:
                return SwitchToError("response not set");
        }

        SwitchToError("incorrect response from peer");
    }

    bool TDistributedConfigKeeper::HasConnectedNodeQuorum(const NKikimrBlobStorage::TStorageConfig& config,
            TBridgePileId pileId) const {
        if (!pileId && UsesConfigBallot(config) && VotingLayout.GetGeneration() >= config.GetGeneration()) {
            THashSet<ui32> connectedVoters;
            for (const auto& disk : VotingLayout.GetDisks()) {
                if (AllBoundNodes.contains(TNodeIdentifier(disk.GetNodeId()))) {
                    connectedVoters.insert(disk.GetNodeId().GetNodeId());
                }
            }
            const bool majority = HasVoterMajority(VotingLayout, connectedVoters);
            if (VotingLayout.GetGeneration() == config.GetGeneration()) {
                return majority;
            }
            // A pending move may replace voters but cannot authorize dropping a pile.
            if (majority && (!config.HasClusterState() || std::ranges::all_of(BridgeInfo->Piles, [&](const auto& pile) {
                    return !NBridge::PileStateTraits(pile.State).RequiresConfigQuorum
                        || std::ranges::any_of(VotingLayout.GetDisks(), [&](const auto& disk) {
                            return disk.GetNodeId().GetLocation().GetBridgePileName() == pile.Name;
                        });
                }))) {
                return true;
            }
            // A transfer may still need the old voters to finish.
        }
        auto connected = GetConnectedNodes();
        return HasNodeQuorum(config, connected, pileId, *Cfg, nullptr, !pileId || !UsesConfigBallot(config));
    }

    bool TDistributedConfigKeeper::RememberAppliedConfig(const TStorageConfigMeta& meta) {
        if (!Scepter || (IsBridged() && !UsesConfigBallot(*StorageConfig)) || !meta.GetGeneration()) {
            return false;
        }
        MaxObservedConfigGeneration = Max(MaxObservedConfigGeneration, meta.GetGeneration());
        if (!KnownAppliedConfig || KnownAppliedConfig->GetGeneration() < meta.GetGeneration()) {
            KnownAppliedConfig = meta;
            KnownAppliedConfigConflicting = false;
            return true;
        } else if (KnownAppliedConfig->GetGeneration() == meta.GetGeneration() && *KnownAppliedConfig != meta) {
            return !std::exchange(KnownAppliedConfigConflicting, true);
        }
        return false;
    }

    void TDistributedConfigKeeper::RequestConfigRecovery(bool invalidateInFlight) {
        if (!Scepter || (IsBridged() && !UsesConfigBallot(*StorageConfig)) || (!StorageConfig->GetGeneration() && !KnownAppliedConfig)) {
            return;
        }
        if (invalidateInFlight) {
            PreparedBallot.reset();
            ConfigRecoveryRequired = true;
            ++ConfigRecoveryGeneration;
        }
        ScheduleConfigRecovery();
    }

    void TDistributedConfigKeeper::ScheduleConfigRecovery() {
        if (Scepter && !ConfigRecoveryScheduled) {
            ConfigRecoveryScheduled = true;
            Invoke(TCollectConfigsAndPropose{});
        }
    }

    bool TDistributedConfigKeeper::HasLocalConfig() const {
        return (LocalCommittedStorageConfig && LocalCommittedStorageConfig->GetGeneration())
               || std::ranges::any_of(MetadataByPath | std::views::values, [](const auto& record) {
                   return record.GetCommittedStorageConfig().GetGeneration()
                          || (HasLegacyProposal(record) && record.GetProposedStorageConfig().GetGeneration());
               });
    }

    bool TDistributedConfigKeeper::ObserveConfigGeneration(const NKikimrBlobStorage::TStorageConfig& config) {
        if (!CheckFingerprint(config)) {
            YDB_LOG_ERROR("PersistentConfig fingerprint error",
                {"marker", "NWDC58"},
                {"configRecord", config});
            Y_DEBUG_ABORT("PersistentConfig fingerprint error");
            return false;
        }
        MaxObservedConfigGeneration = Max(MaxObservedConfigGeneration, config.GetGeneration());
        return true;
    }

    TDistributedConfigKeeper::TProcessCollectConfigsResult TDistributedConfigKeeper::ProcessCollectConfigs(
            TEvGather::TCollectConfigs *res, std::optional<TString> selfAssemblyUUID, bool dryRun,
            bool allowConflictingGenerationAdvance, const NKikimrBlobStorage::TStorageConfig *collectionQuorumConfig,
            bool bridgeFailover, const THashSet<const NKikimrBlobStorage::TStorageConfig*> *verifiedCommittedConfigs) {
        if (res->GetMetadataOnly()) {
            return {.ErrorReason = "Configuration bodies are required for recovery"};
        }
        struct TDiskConfigInfo {
            NKikimrBlobStorage::TStorageConfig Config;
            std::vector<TSuccessfulDisk> HavingDisksProposedOrCommitted;
            std::vector<TSuccessfulDisk> HavingDisksCommitted;
            bool CommitPending = false;
        };
        THashMap<TStorageConfigMeta, TDiskConfigInfo> persistentConfigs;
        THashSet<std::pair<TNodeIdentifier, TString>> readDrives;
        THashSet<std::tuple<TNodeIdentifier, TString, ui64>> readDrivesWithGuid;
        ui64 maxSeenGeneration = 0;
        bool bootstrapProposalSeen = false;
        auto needsCapableVoters = [](const TEvGather::TCollectConfigs::TPersistentConfig& item) {
            return item.DisksSize() && RequiresDataCenterQuorumSupport(item.GetConfig());
        };
        bool checkCapabilities = std::ranges::any_of(res->GetProposedConfigs(), needsCapableVoters);
        THashSet<TNodeIdentifier> capableNodes;
        std::vector<TNodeIdentifier> successfulNodes;
        for (const auto& item : res->GetNodes()) {
            for (const auto& node : item.GetNodeIds()) {
                successfulNodes.emplace_back(node);
                if (checkCapabilities && item.GetSupportsDataCenterQuorum()) {
                    capableNodes.emplace(successfulNodes.back());
                }
            }
        }
        for (auto&& [field, isCommitted] : {
                    std::make_tuple(&res->GetCommittedConfigs(), true),
                    std::make_tuple(&res->GetProposedConfigs(), false),
                }) {
            for (const TEvGather::TCollectConfigs::TPersistentConfig& item : *field) {
                const NKikimrBlobStorage::TStorageConfig& config = item.GetConfig();
                bool alreadyVerified = isCommitted && verifiedCommittedConfigs && verifiedCommittedConfigs->contains(&config);
                if (!alreadyVerified && !ObserveConfigGeneration(config)) {
                    continue;
                }
                // A node can persist a proposal without supporting its quorum rules.
                if (!isCommitted && needsCapableVoters(item)
                        && std::ranges::any_of(item.GetDisks(), [&](const auto& disk) {
                        return !capableNodes.contains(TNodeIdentifier(disk.GetNodeId()));
                    })) {
                    auto it = persistentConfigs.find(config);
                    if (config.GetGeneration() >= maxSeenGeneration &&
                            (it == persistentConfigs.end() || it->second.HavingDisksCommitted.empty())) {
                        return {.ErrorReason = "A data center proposal was reported by a node without data center quorum support"};
                    }
                }
                const auto [it, inserted] = persistentConfigs.try_emplace(config);
                bootstrapProposalSeen |= !isCommitted && IsBootstrapProposition(config) && item.DisksSize();
                TDiskConfigInfo& r = it->second;
                r.CommitPending |= !isCommitted && item.GetCommitPending() && item.DisksSize()
                    && RequiresCommitBarrier(config);
                if (inserted) {
                    r.Config.CopyFrom(config);
                }
                for (const auto& disk : item.GetDisks()) {
                    if (config.GetGeneration()) {
                        readDrives.emplace(TNodeIdentifier(disk.GetNodeId()), disk.GetPath());
                        if (disk.HasGuid()) {
                            readDrivesWithGuid.emplace(TNodeIdentifier(disk.GetNodeId()), disk.GetPath(), disk.GetGuid());
                        }
                    }
                    r.HavingDisksProposedOrCommitted.emplace_back(disk.GetNodeId(), disk.GetPath(),
                        disk.HasGuid() ? std::make_optional(disk.GetGuid()) : std::nullopt);
                    if (isCommitted) {
                        // A committed copy must be accounted for even before its quorum joins the collection.
                        maxSeenGeneration = Max(maxSeenGeneration, config.GetGeneration());
                        r.HavingDisksCommitted.emplace_back(disk.GetNodeId(), disk.GetPath(),
                            disk.HasGuid() ? std::make_optional(disk.GetGuid()) : std::nullopt);
                    }
                }
            }
        }

        TStringStream err;
        const bool recoverNonzero = !IsBridged()
                                    && (StorageConfig->GetGeneration()
                                        || KnownAppliedConfig
                                        || std::ranges::any_of(res->GetCommittedConfigs(), [](const auto& item) {
                                            return item.GetConfig().GetGeneration();
                                        })
                                        || std::ranges::any_of(res->GetProposedConfigs(), [](const auto& item) {
                                            const auto& config = item.GetConfig();
                                            return config.HasPrevConfig() && config.GetPrevConfig().GetGeneration();
                                        }));

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // Calculate connected node quorum

        const auto& quorumConfig = collectionQuorumConfig ? *collectionQuorumConfig : *StorageConfig;
        const bool nodeQuorum = HasNodeQuorum(quorumConfig, successfulNodes, TBridgePileId(), *Cfg,
            &err, true);

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // Calculate configuration quorum

        std::vector<TSuccessfulDisk> successfulDisks;
        auto addSuccessfulDisk = [&](const auto& disk) {
            successfulDisks.emplace_back(TNodeIdentifier(disk.GetNodeId()), disk.GetPath(),
                disk.HasGuid() ? std::make_optional(disk.GetGuid()) : std::nullopt);
        };
        for (const auto& r : persistentConfigs | std::views::values) {
            if (!recoverNonzero || r.Config.GetGeneration()) {
                successfulDisks.insert(successfulDisks.end(), r.HavingDisksProposedOrCommitted.begin(),
                    r.HavingDisksProposedOrCommitted.end());
            }
        }
        if (!recoverNonzero) {
            for (const auto& disk : res->GetNoMetadata()) {
                addSuccessfulDisk(disk);
            }
        }
        const bool configQuorum = HasConfigQuorum(quorumConfig, successfulDisks, TBridgePileId(),
            *Cfg, nullptr, &err);

        YDB_LOG_DEBUG("ProcessCollectConfigs",
            {"marker", "NWDC31"},
            {"rootState", RootState},
            {"nodeQuorum", nodeQuorum},
            {"configQuorum", configQuorum},
            {"res", *res},
            {"error", err.Str()});

        if (nodeQuorum && !configQuorum) {
            // check if there is quorum of no-distconf config along the cluster
            std::vector<TNodeIdentifier> nodesWithoutDistconf;
            for (const auto& item : res->GetNodes()) {
                if (item.GetBaseConfig().GetSelfManagementConfig().GetEnabled()) {
                    continue;
                }
                for (const auto& node : item.GetNodeIds()) {
                    nodesWithoutDistconf.emplace_back(node);
                }
            }
            if (HasNodeQuorum(*StorageConfig, nodesWithoutDistconf, TBridgePileId(), *Cfg, nullptr)) {
                // yes, distconf is disabled on the majority of the nodes, so we can't do anything about it
                return {.IsDistconfDisabledQuorum = true};
            }
        }

        if (nodeQuorum && !configQuorum && !IsBridged() && !UsesConfigBallot(*StorageConfig)
                && StorageConfig->GetGeneration() && maxSeenGeneration > StorageConfig->GetGeneration()) {
            const TDiskConfigInfo* activation = nullptr;
            for (const auto& [meta, info] : persistentConfigs) {
                if (meta.GetGeneration() == maxSeenGeneration && !info.HavingDisksCommitted.empty()) {
                    if (activation) {
                        return {.ErrorReason = "Conflicting committed configurations"};
                    }
                    activation = &info;
                }
            }
            if (activation && UsesConfigBallot(activation->Config)
                    && activation->Config.GetClusterUUID() == StorageConfig->GetClusterUUID()
                    && activation->Config.GetSelfAssemblyUUID() == StorageConfig->GetSelfAssemblyUUID()
                    && !ValidateConfig(activation->Config)
                    && HasVoterMajority(GetConfigVoters(activation->Config), activation->HavingDisksCommitted)) {
                return {.RecoveredConfig = activation->Config};
            }
        }
        if (!nodeQuorum || !configQuorum) {
            return {.ErrorReason = TStringBuilder() << "no quorum for CollectConfigs:" << err.Str()};
        }

        // TODO: validate self-assembly UUID

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // Pick base config quorum (if we have one) -- it must be the same throughout the cluster even for nodes that
        // are not part of the config quorum

        struct TBaseConfigInfo {
            NKikimrBlobStorage::TStorageConfig Config;
            std::vector<TNodeIdentifier> HavingNodeIds;
        };
        THashMap<TStorageConfigMeta, TBaseConfigInfo> baseConfigs;
        for (const auto& node : res->GetNodes()) {
            if (node.HasBaseConfig()) {
                const auto& baseConfig = node.GetBaseConfig();
                if (!CheckFingerprint(baseConfig)) {
                    YDB_LOG_CRIT("BaseConfig fingerprint error",
                        {"marker", "NWDC57"},
                        {"nodeRecord", node});
                    Y_DEBUG_ABORT("BaseConfig fingerprint error");
                    continue;
                }
                const auto [it, inserted] = baseConfigs.try_emplace(baseConfig);
                TBaseConfigInfo& r = it->second;
                if (inserted) {
                    r.Config.CopyFrom(baseConfig);
                }
                for (const auto& nodeId : node.GetNodeIds()) {
                    r.HavingNodeIds.emplace_back(nodeId);
                }
            }
        }
        for (auto it = baseConfigs.begin(); it != baseConfigs.end(); ) { // filter out configs not having node quorum
            TBaseConfigInfo& r = it->second;
            if (HasNodeQuorum(r.Config, r.HavingNodeIds, TBridgePileId(), *Cfg, nullptr)) {
                ++it;
            } else {
                baseConfigs.erase(it++);
            }
        }
        if (baseConfigs.size() > 1) {
            YDB_LOG_CRIT("Multiple nonintersecting node sets have quorum of BaseConfig",
                {"marker", "NWDC08"},
                {"baseConfigsSize", baseConfigs.size()});
            Y_DEBUG_ABORT("Multiple nonintersecting node sets have quorum of BaseConfig");
            Halt();
            return {.ErrorReason = "Multiple nonintersecting node sets have quorum of BaseConfig"};
        }
        NKikimrBlobStorage::TStorageConfig *baseConfig = nullptr;
        for (auto& [meta, info] : baseConfigs) {
            baseConfig = &info.Config;
        }

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // Create quorums for committed and proposed configurations; we have one such quorum for main cluster part
        // (when in bridge mode) and for every unsynced pile

        // Recovery must enforce the original proposal quorum.
        auto hasProposalQuorum = [&](const NKikimrBlobStorage::TStorageConfig& config, std::span<TSuccessfulDisk> disks) {
            const NKikimrBlobStorage::TStorageConfig *parent = nullptr;
            if (RequiresDataCenterQuorumSupport(config)) {
                TStorageConfigMeta parentMeta(config.GetPrevConfig());
                if (auto it = persistentConfigs.find(parentMeta); it != persistentConfigs.end()) {
                    parent = &it->second.Config;
                } else if (StorageConfig && TStorageConfigMeta(*StorageConfig) == parentMeta) {
                    parent = StorageConfig.get();
                }
                EDataCenterTransition transition = RecoverDataCenterTransition(config, parent);
                if (transition == EDataCenterTransition::Invalid) {
                    return false;
                }
                if (transition == EDataCenterTransition::ToSingle) {
                    parent = nullptr;
                }
            }
            return HasConfigQuorum(config, disks, TBridgePileId(), *Cfg, parent);
        };

        // find the configuration that we can call 'committed' (persisted in any way -- either in committed, or in
        // proposed, but having a quorum)
        std::map<ui64, std::tuple<bool, NKikimrBlobStorage::TStorageConfig*>> configsWithQuorum;
        THashSet<TStorageConfigMeta> admittedConfigs;
        THashSet<ui64> conflictingGenerations;
        for (auto& [meta, r] : persistentConfigs) {
            for (auto&& [candidateCommitted, havingDisksPtr] : {
                        std::make_tuple(true, &r.HavingDisksCommitted),
                        std::make_tuple(false, &r.HavingDisksProposedOrCommitted)
                    }) {
                const bool published = candidateCommitted && r.Config.GetGeneration()
                                       && (!r.HavingDisksCommitted.empty()
                                           || (recoverNonzero && KnownAppliedConfig && *KnownAppliedConfig == meta
                                               && !r.HavingDisksProposedOrCommitted.empty()));
                const bool bootstrapQuorum = !candidateCommitted && !StorageConfig->GetGeneration()
                    && IsBootstrapProposition(r.Config) && !ValidateConfig(r.Config)
                    && HasDiskQuorum(r.Config, *havingDisksPtr, TBridgePileId(), *Cfg, nullptr, "bootstrap");
                if (published || bootstrapQuorum || (!candidateCommitted && r.CommitPending)
                    || hasProposalQuorum(r.Config, *havingDisksPtr)) {
                    admittedConfigs.insert(meta);
                    const ui64 generation = r.Config.GetGeneration();
                    auto& [committed, configPtr] = configsWithQuorum[generation];
                    if (configPtr && configPtr->GetFingerprint() != r.Config.GetFingerprint()) {
                        YDB_LOG_ERROR("Persistent config quorum with different fingerprints",
                            {"marker", "NWDC37"},
                            {"generation", generation},
                            {"config", *configPtr},
                            {"committed", committed},
                            {"otherConfig", r.Config},
                            {"otherCommitted", candidateCommitted});
                        conflictingGenerations.insert(generation);
                        continue;
                    }
                    configPtr = &r.Config;
                    if (candidateCommitted) {
                        committed = true;
                        break; // no reason to check quorum for proposed-and-committed items
                    }
                }
            }
        }

        // find the latest actual configuration with quorum
        NKikimrBlobStorage::TStorageConfig *persistedConfig = nullptr;
        bool persistedPublished = false;
        bool needsCommit = false;
        for (auto& [generation, item] : configsWithQuorum) {
            const auto& [published, config] = item;
            persistedConfig = config; // we pick the latest
            persistedPublished = published;
            needsCommit = !published && RequiresCommitBarrier(*config);
        }

        if (persistedConfig && persistedConfig->HasCompressedStorageYaml()) {
            return {.ErrorReason = UnsupportedStorageYaml};
        }
        const NKikimrBlobStorage::TStorageConfig *recoveryProposal = nullptr;
        if ((!persistedConfig || !persistedConfig->GetGeneration())
            && std::ranges::any_of(persistentConfigs | std::views::values, [&](const auto& info) {
                return info.Config.GetGeneration() && !IsBootstrapProposition(info.Config)
                    && !info.HavingDisksProposedOrCommitted.empty();
            })) {
            return {.ErrorReason = "Cannot recover a non-bootstrap proposal without a nonzero configuration base"};
        }
        if (persistedConfig && persistedConfig->GetGeneration()) {
            THashSet<TStorageConfigMeta> requiredParents;
            for (const auto& [meta, info] : persistentConfigs) {
                if (meta.GetGeneration() <= persistedConfig->GetGeneration()
                    || info.HavingDisksProposedOrCommitted.empty() || !info.Config.HasPrevConfig()) {
                    continue;
                }
                const TStorageConfigMeta parent(info.Config.GetPrevConfig());
                if (parent.GetGeneration() < persistedConfig->GetGeneration()
                    || parent == TStorageConfigMeta(*persistedConfig)) {
                    continue;
                }
                const auto it = persistentConfigs.find(parent);
                if (it == persistentConfigs.end() || it->second.HavingDisksProposedOrCommitted.empty()) {
                    return {.ErrorReason = "Cannot recover the parent of a persisted proposal"};
                }
                requiredParents.insert(parent);
            }
            std::vector<const NKikimrBlobStorage::TStorageConfig*> possibleConfigs;
            for (const auto& [meta, info] : persistentConfigs) {
                const auto& config = info.Config;
                if (config.GetGeneration() < persistedConfig->GetGeneration() || admittedConfigs.contains(meta)
                    || info.HavingDisksProposedOrCommitted.empty()) {
                    continue;
                }
                THashMap<std::pair<ui32, TString>, ui64> expectedGuids;
                for (const auto& pdisk : config.GetBlobStorageConfig().GetServiceSet().GetPDisks()) {
                    expectedGuids.emplace(std::make_pair(pdisk.GetNodeID(), pdisk.GetPath()), pdisk.GetPDiskGuid());
                }
                auto possibleDisks = info.HavingDisksProposedOrCommitted;
                EnumerateConfigDrives(config, 0, [&](const auto& node, const auto& drive) {
                    const TNodeIdentifier id(node);
                    const auto& path = drive.GetPath();
                    const auto it = expectedGuids.find(std::make_pair(node.GetNodeId(), path));
                    const bool wasRead = it == expectedGuids.end()
                        ? readDrives.contains(std::make_pair(id, path))
                        : readDrivesWithGuid.contains(std::make_tuple(id, path, it->second));
                    if (!wasRead) {
                        if (bridgeFailover) {
                            const auto* pile = BridgeInfo->ResolvePile(TNodeLocation(node.GetLocation()).GetBridgePileName());
                            if (pile && pile->State != NKikimrBridge::TClusterState::DISCONNECTED &&
                                    NBridge::GetPileState(quorumConfig.GetClusterState(), pile->BridgePileId) == NKikimrBridge::TClusterState::DISCONNECTED) {
                                return;
                            }
                        }
                        possibleDisks.emplace_back(id, path, it != expectedGuids.end() ? std::optional<ui64>(it->second) : std::nullopt);
                    }
                });
                if (requiredParents.contains(meta)
                    || HasConfigQuorum(config, possibleDisks, TBridgePileId(), *Cfg)) {
                    if (const auto error = ValidateConfig(config)) {
                        return {.ErrorReason = TStringBuilder() << "Invalid possibly chosen configuration: " << *error};
                    }
                    possibleConfigs.push_back(&config);
                }
            }
            auto extends = [&](const NKikimrBlobStorage::TStorageConfig& config,
                               const NKikimrBlobStorage::TStorageConfig& base) {
                const auto *current = &config;
                while (current->HasPrevConfig()) {
                    const TStorageConfigMeta previous(current->GetPrevConfig());
                    if (previous == TStorageConfigMeta(base)) {
                        return true;
                    }
                    if (previous.GetGeneration() <= base.GetGeneration()
                        || previous.GetGeneration() >= current->GetGeneration()) {
                        break;
                    }
                    const auto it = persistentConfigs.find(previous);
                    if (it == persistentConfigs.end()) {
                        break;
                    }
                    current = &it->second.Config;
                }
                return false;
            };
            for (const auto *config : possibleConfigs) {
                if (!extends(*config, *persistedConfig)) {
                    return {.ErrorReason = "Cannot establish ancestry of a possibly chosen configuration"};
                }
                if (!recoveryProposal || config->GetGeneration() > recoveryProposal->GetGeneration()) {
                    recoveryProposal = config;
                }
            }
            for (const auto *config : possibleConfigs) {
                if (config != recoveryProposal && !extends(*recoveryProposal, *config)) {
                    return {.ErrorReason = "Conflicting possibly chosen configurations"};
                }
            }
        }
        if (maxSeenGeneration && (!persistedConfig || persistedConfig->GetGeneration() < maxSeenGeneration)) {
            return {.ErrorReason = "Couldn't obtain quorum for configuration that was seen in effect"};
        }
        const bool persistentConflict = persistedConfig && conflictingGenerations.contains(persistedConfig->GetGeneration());
        const bool appliedConflict = recoverNonzero && KnownAppliedConfig
                                     && (!persistedConfig || IsBelowKnownAppliedConfig(*persistedConfig));
        if (persistentConflict || appliedConflict) {
            if (recoveryProposal) {
                return {.ErrorReason = "Cannot recover a proposal on top of conflicting configuration evidence"};
            }
            if (allowConflictingGenerationAdvance && persistedConfig
                && persistedConfig->GetGeneration() == StorageConfig->GetGeneration()
                && persistentConfigs.contains(TStorageConfigMeta(*StorageConfig))
                && (!KnownAppliedConfig || KnownAppliedConfig->GetGeneration() <= StorageConfig->GetGeneration())
                && !std::ranges::any_of(persistentConfigs | std::views::values, [&](const auto& r) {
                    return r.CommitPending && r.Config.GetGeneration() == persistedConfig->GetGeneration();
                })) {
                return {.RecoveredConfig = *StorageConfig, .RequiresGenerationAdvance = true};
            }
            return {.ErrorReason = persistentConflict
                                   ? "Persistent config quorum with different fingerprints"
                                   : "The newest applied configuration has not been recovered yet"};
        }

        if (recoveryProposal) {
            const auto& parent = persistentConfigs.at(TStorageConfigMeta(recoveryProposal->GetPrevConfig())).Config;
            return {.RecoveredConfig = needsCommit ? *StorageConfig : *persistedConfig,
                    .RequiresRecoveryProposition = true,
                    .PropositionBase = parent,
                    .ConfigToPropose = *recoveryProposal};
        }
        if (needsCommit) {
            return {.RecoveredConfig = *StorageConfig,
                    .RequiresRecoveryProposition = true,
                    .ConfigToPropose = *persistedConfig};
        }
        if (persistedConfig && !persistedPublished && persistedConfig->GetGeneration() > StorageConfig->GetGeneration()) {
            const TStorageConfigMeta parentMeta(persistedConfig->GetPrevConfig());
            const auto it = persistentConfigs.find(parentMeta);
            const auto *parent = parentMeta == TStorageConfigMeta(*StorageConfig)
                ? StorageConfig.get()
                : it != persistentConfigs.end() ? &it->second.Config : nullptr;
            auto& drives = persistentConfigs.at(TStorageConfigMeta(*persistedConfig)).HavingDisksProposedOrCommitted;
            const auto until = GetRecoveredRetirement(*persistedConfig, parent, drives);
            if (!until) { // proposed again to get through the gate
                return {.RecoveredConfig = *StorageConfig,
                        .RequiresRecoveryProposition = true,
                        .PropositionBase = parent ? std::make_optional(*parent) : std::nullopt,
                        .ConfigToPropose = *persistedConfig};
            } else if (TActivationContext::Monotonic() < *until) {
                return {.ErrorReason = "Waiting out pile leases of the grants the recovered configuration retires",
                        .RetryAt = *until};
            }
        } else {
            RecoveredRetirement.reset();
        }

        if (!StorageConfig->GetGeneration() && bootstrapProposalSeen && !persistedConfig) {
            std::vector<TSuccessfulDisk> emptyDisks;
            for (const auto& disk : res->GetNoMetadata()) {
                emptyDisks.emplace_back(TNodeIdentifier(disk.GetNodeId()), disk.GetPath(),
                    disk.HasGuid() ? std::make_optional(disk.GetGuid()) : std::nullopt);
            }
            if (!HasConfigQuorum(*StorageConfig, emptyDisks, TBridgePileId(), *Cfg)) {
                THashSet<std::pair<TNodeIdentifier, TString>> readableDrives;
                for (const auto& [node, path, guid] : emptyDisks) {
                    readableDrives.emplace(node, path);
                }
                for (const auto& r : persistentConfigs | std::views::values) {
                    for (const auto& [node, path, guid] : r.HavingDisksProposedOrCommitted) {
                        readableDrives.emplace(node, path);
                    }
                }
                const auto fullyRead = [&](const auto& config) {
                    bool complete = true;
                    EnumerateConfigDrives(config, 0, [&](const auto& node, const auto& drive) {
                        complete &= readableDrives.contains(std::make_pair(TNodeIdentifier(node), drive.GetPath()));
                    });
                    return complete;
                };
                const bool completeBootstrapRead = res->GetErrors().empty() && baseConfig && !baseConfig->GetGeneration()
                    && fullyRead(*StorageConfig) && fullyRead(*baseConfig)
                    && std::ranges::all_of(persistentConfigs | std::views::values, [&](const auto& r) {
                        return (!r.Config.GetGeneration() || IsBootstrapProposition(r.Config))
                            && !ValidateConfig(r.Config) && fullyRead(r.Config)
                            && (!r.Config.HasPrevConfig() || fullyRead(r.Config.GetPrevConfig()));
                    });
                if (!completeBootstrapRead) {
                    return {.ErrorReason = "Bootstrap proposals without quorum require a complete configuration collection"};
                }
            }
        }

        TProcessCollectConfigsResult result;
        if (persistedConfig) {
            result.RecoveredConfig = *persistedConfig;
        }

        if (persistedConfig && !dryRun) { // we have a committed config, apply and spread it
            ConfigRecoveryRequired = false;
            ApplyCommittedStorageConfig(*persistedConfig);
        }

        NKikimrBlobStorage::TStorageConfig *configToPropose = nullptr;
        std::optional<NKikimrBlobStorage::TStorageConfig> propositionBase;

        auto& sc = *StorageConfig;
        const bool canPropose = sc.HasBlobStorageConfig() && sc.GetBlobStorageConfig().HasDefineBox();

        YDB_LOG_DEBUG("ProcessCollectConfigs",
            {"marker", "NWDC59"},
            {"baseConfig", baseConfig},
            {"persistedConfig", persistedConfig},
            {"canPropose", canPropose});

        bool automaticBootstrap = false;

        if (!canPropose) {
            // we can't propose any configuration here, just ignore
        } else if (persistedConfig) { // we have committed config, check if we need to update it
            propositionBase.emplace(*persistedConfig);
            if (UpdateConfig(persistedConfig)) {
                configToPropose = persistedConfig;
            }
        } else if (baseConfig && !baseConfig->GetGeneration()) {
            const bool canBootstrapAutomatically = baseConfig->GetSelfManagementConfig().GetEnabled() &&
                baseConfig->GetSelfManagementConfig().GetAutomaticBootstrap();
            if (canBootstrapAutomatically || selfAssemblyUUID) {
                if (!selfAssemblyUUID) {
                    if (!dryRun) {
                        if (!CurrentSelfAssemblyUUID) {
                            CurrentSelfAssemblyUUID.emplace(CreateGuidAsString());
                        }
                        selfAssemblyUUID.emplace(CurrentSelfAssemblyUUID.value());
                    } else {
                        // in dry run mode, use a temporary UUID without modifying state
                        selfAssemblyUUID.emplace(CreateGuidAsString());
                    }
                }
                propositionBase.emplace(*baseConfig);
                if (auto error = GenerateFirstConfig(baseConfig, TString(*selfAssemblyUUID))) {
                    return {.ErrorReason = *error};
                }
                configToPropose = baseConfig;
                automaticBootstrap = true;
            }
        }

        if (configToPropose) {
            result.PropositionBase = std::move(propositionBase);
            result.ConfigToPropose = *configToPropose;
            result.AutomaticBootstrap = automaticBootstrap;
        }

        return result;
    }

    bool TDistributedConfigKeeper::IsBelowKnownAppliedConfig(const NKikimrBlobStorage::TStorageConfig& config) const {
        return KnownAppliedConfig
               && (config.GetGeneration() < KnownAppliedConfig->GetGeneration()
                   || (config.GetGeneration() == KnownAppliedConfig->GetGeneration()
                       && (TStorageConfigMeta(config) != *KnownAppliedConfig || KnownAppliedConfigConflicting)));
    }

    bool TDistributedConfigKeeper::IsConflictingGenerationAdvance(const TProposition& proposition) const {
        const ui64 generation = proposition.StorageConfig.GetGeneration();
        return proposition.AdvancesConflictingGeneration
               && generation > MaxObservedConfigGeneration
               && generation > StorageConfig->GetGeneration()
               && (!KnownAppliedConfig || generation > KnownAppliedConfig->GetGeneration());
    }

    bool TDistributedConfigKeeper::IsPropositionCurrent(const TProposition& proposition) const {
        if (proposition.Mode != EPropositionMode::Normal) {
            return !Binding && (Scepter || IsBridged() || proposition.Mode == EPropositionMode::ResumeDataCenterFailover)
                && proposition.ConfigRecoveryGeneration == ConfigRecoveryGeneration;
        }
        return IsBridged() || ((!ConfigRecoveryRequired || IsConflictingGenerationAdvance(proposition))
                   && proposition.ConfigRecoveryGeneration == ConfigRecoveryGeneration);
    }

    bool TDistributedConfigKeeper::UsesConfigBallot(const NKikimrBlobStorage::TStorageConfig& base) const {
        return IsVotingConfig(base) && (!IsBridged() || base.HasClusterState());
    }

    bool TDistributedConfigKeeper::HasPreparedBallot() const {
        return PreparedBallot && !ConfigRecoveryRequired && PreparedBallot->Base == TStorageConfigMeta(*StorageConfig);
    }

    bool TDistributedConfigKeeper::CheckProposalResponse(const TEvGather::TProposeStorageConfig& response,
            const NKikimrBlobStorage::TStorageConfig& config, const NKikimrBlobStorage::TConfigBallot* ballot) {
        if (response.HasBallot() != bool(ballot) || response.HasConfig() != bool(ballot)) {
            return false;
        }
        if (ballot) {
            if (!IsValidConfigBallot(response.GetBallot()) || ConfigBallotOrder(response.GetBallot()) != ConfigBallotOrder(*ballot)
                    || TStorageConfigMeta(response.GetConfig()) != TStorageConfigMeta(config)) {
                return false;
            }
            LastConfigRound = Max(LastConfigRound, response.GetHigherRound());
        }
        return true;
    }

    std::vector<TSuccessfulDisk> TDistributedConfigKeeper::GetProposalAcks(const TEvGather::TProposeStorageConfig& response,
            const NKikimrBlobStorage::TStorageConfig& config, bool commit) {
        std::vector<TSuccessfulDisk> disks;
        TConfigVoteDisks counted;
        bool requireDcSupport = RequiresDataCenterQuorumSupport(config);
        for (const auto& item : response.GetStatus()) {
            if (item.GetCommit() != commit || item.GetStatus() != TEvGather::TProposeStorageConfig::ACCEPTED
                    || (requireDcSupport && !item.GetSupportsDataCenterQuorum())) {
                continue;
            }
            const TNodeIdentifier node(item.GetNodeId());
            for (const auto& drive : item.GetSuccessfulDrives()) {
                if (response.HasBallot() && !counted.Add(node.NodeId(), drive)) {
                    continue;
                }
                disks.emplace_back(node, drive.GetPath(), drive.HasGuid() ? std::make_optional(drive.GetGuid()) : std::nullopt);
            }
        }
        return disks;
    }

    void TDistributedConfigKeeper::IssuePropositionScatter(std::span<const TNodeIdentifier> targets) {
        const auto& proposition = *CurrentProposition;
        TEvScatter task;
        task.SetTaskId(RandomNumber<ui64>());
        auto *request = task.MutableProposeStorageConfig();
        *request->MutableConfig() = proposition.StorageConfig;
        request->SetCommit(proposition.Committing);
        request->SetSupportsDataCenterQuorum(true);
        if (proposition.Ballot) {
            *request->MutableBallot() = *proposition.Ballot;
            *task.MutableVotingLayout() = GetConfigVoters(proposition.Committing || proposition.BridgeFailover
                ? proposition.StorageConfig : *proposition.Base);
        }
        IssueScatterTask(TScatterTaskOriginFsm{}, std::move(task), targets);
    }

    void TDistributedConfigKeeper::ProcessProposeStorageConfig(TEvGather::TProposeStorageConfig *res, bool afterLeaseGate) {
        if (!CurrentProposition) {
            Y_DEBUG_ABORT("no currently proposed StorageConfig");
            return SwitchToError("no currently proposed StorageConfig");
        }

        auto proposition = std::move(*CurrentProposition);
        CurrentProposition.reset();
        Y_ABORT_UNLESS(proposition.ActorId);
        auto finishWithError = [&](TString error, bool noQuorum = false) {
            if (ShouldYieldToBridgeFailover(proposition.ActorId)) {
                MaxObservedConfigGeneration = Max(MaxObservedConfigGeneration, proposition.StorageConfig.GetGeneration());
            }
            if (proposition.Ballot) {
                RequestConfigRecovery(true);
            }
            Send(proposition.ActorId, NActors::NewEvent<TEvPrivate::TEvConfigProposed>(std::move(error), noQuorum));
        };

        std::vector<TSuccessfulDisk> successfulDisks;
        if (CheckProposalResponse(*res, proposition.StorageConfig, proposition.Ballot ? &*proposition.Ballot : nullptr)) {
            successfulDisks = GetProposalAcks(*res, proposition.StorageConfig, proposition.Committing);
        }
        const bool advancesConflict = IsConflictingGenerationAdvance(proposition);
        NKikimrBlobStorage::TConfigVoters source, target;
        if (proposition.Ballot) {
            target = GetConfigVoters(proposition.StorageConfig);
            source = proposition.BridgeFailover ? target : GetConfigVoters(*proposition.Base);
        }
        const bool sameVoters = proposition.Ballot && SameConfigVoters(source, target);
        const bool publishOnAccept = !proposition.Committing && sameVoters
            && HasCommitQuorum(proposition.StorageConfig, target, successfulDisks, *Cfg);
        const bool startCommit = !proposition.Committing && (proposition.Ballot
            ? !publishOnAccept : RequiresCommitBarrier(proposition.StorageConfig));
        const auto hasQuorum = [&](TStringStream& err) {
            if (!proposition.Ballot) {
                const auto *previous = !proposition.Committing && proposition.MindPrev ? proposition.Base.get() : nullptr;
                return HasConfigQuorum(proposition.StorageConfig, successfulDisks, TBridgePileId(), *Cfg, previous, &err);
            }
            if (publishOnAccept) {
                return true;
            }
            return proposition.Committing || IsVotingExit(proposition.StorageConfig)
                ? HasCommitQuorum(proposition.StorageConfig, target, successfulDisks, *Cfg, &err)
                : HasVoterMajority(source, successfulDisks, &err);
        };
        if (!IsPropositionCurrent(proposition) || (proposition.Ballot && ((!Scepter && !proposition.BridgeFailover) || Binding
                || TStorageConfigMeta(*StorageConfig) != TStorageConfigMeta(*proposition.RootConfigAtStart)))) {
            finishWithError("Configuration changed while proposing; configuration recovery is required");
            ScheduleConfigRecovery();
        } else if (startCommit && ShouldYieldToBridgeFailover(proposition.ActorId)) {
            finishWithError("Configuration change interrupted by queued failover");
        } else if (TStringStream err; hasQuorum(err)
                && (proposition.Committing || HasPileLeaseQuorum(proposition.Base.get(), successfulDisks, &err,
                    proposition.Ballot.has_value()))) {
            // the config is applied, or gets its commit started, once the leases of the grants it retires have run out;
            // a failover queued meanwhile waits too, as it would have to recover the proposition having the quorum anyway
            const TMonotonic now = TActivationContext::Monotonic();
            const TMonotonic gate = (proposition.Committing || afterLeaseGate)
                ? TMonotonic()
                : GetPileLeaseGate(proposition.StorageConfig, proposition.Base.get(), *res);
            if (now < gate) {
                YDB_LOG_INFO("Proposition waits for pile leases of the grants it retires to run out",
                    {"marker", "NWDC93"},
                    {"generation", proposition.StorageConfig.GetGeneration()},
                    {"wait", gate - now});
                proposition.GatedGather.emplace(std::move(*res));
                TActivationContext::Schedule(gate, IEventHandle::New(TEvPrivate::EvPileLeaseGate, 0, SelfId(), {},
                    nullptr, proposition.ScatterCookie));
                CurrentProposition.emplace(std::move(proposition));
                return;
            }
            if (startCommit) {
                proposition.Committing = true;
                CurrentProposition.emplace(std::move(proposition));
                auto targets = std::move(CurrentProposition->AddedNodes);
                std::erase_if(targets, [&](const auto& node) {
                    return DirectBoundNodes.contains(node.NodeId()) || AllBoundNodes.contains(node);
                });
                return IssuePropositionScatter(targets);
            }
            // apply configuration and spread it
            if (advancesConflict || proposition.Mode != EPropositionMode::Normal || proposition.BridgeFailover) {
                ConfigRecoveryRequired = false;
            }
            ApplyCommittedStorageConfig(proposition.StorageConfig);
            if (sameVoters && !proposition.BridgeFailover && proposition.Mode == EPropositionMode::Normal && UsesConfigBallot(proposition.StorageConfig)
                    && VotingLayout.GetGeneration() == proposition.StorageConfig.GetGeneration()) {
                // Accept durably advances the voters to the proposal's parent, even before publication.
                PreparedBallot.emplace(TPreparedBallot{*proposition.Ballot, TStorageConfigMeta(proposition.StorageConfig),
                    proposition.Base->GetClusterState().GetGeneration()});
            }

            // this proposition came from actor -- we notify that actor and finish operation
            const bool ballotCommitted = proposition.Ballot && UsesConfigBallot(proposition.StorageConfig);
            Send(proposition.ActorId, NActors::NewEvent<TEvPrivate::TEvConfigProposed>(std::move(proposition.StorageConfig), ballotCommitted));
        } else {
            YDB_LOG_DEBUG("No quorum for ProposedStorageConfig",
                {"marker", "NWDC47"},
                {"proposedStorageConfig", proposition.StorageConfig},
                {"actorId", proposition.ActorId},
                {"error", err.Str()});
            const char *reason = proposition.Committing ? "no quorum for config commit:" : "no quorum for ProposedStorageConfig:";
            finishWithError(TStringBuilder() << reason << err.Str(), /*noQuorum=*/ true);
            if (proposition.Mode != EPropositionMode::Normal) {
                ScheduleConfigRecovery();
            }
        }

        // update nameservice configuration with correct values
        UndoCurrentPropositionNodeChange(proposition);

        // if this proposition was made by an actor, but it has died, then we have to return state to correct one
        if (DeadActorWaitingForProposition) {
            Y_ABORT_UNLESS(proposition.ActorId);
            Y_ABORT_UNLESS(!InvokeQ.empty());
            const auto& front = InvokeQ.front();
            Y_ABORT_UNLESS(proposition.ActorId == front.ActorId);
            Y_ABORT_UNLESS(!TlsActivationContext->Mailbox.FindActor(front.ActorId.LocalId())); // actor is really dead

            Y_ABORT_UNLESS(RootState == ERootState::IN_PROGRESS);
            RootState = ERootState::RELAX;

            InvokeQ.pop_front();
            DeadActorWaitingForProposition = false;

            if (!InvokeQ.empty()) {
                TActivationContext::Send(IEventHandle::New(TEvPrivate::EvExecuteQuery, 0, InvokeQ.front().ActorId,
                    SelfId(), nullptr, 0));
            }
        }
    }

    class TDistributedConfigKeeper::TTargetedPropositionValidationActor
        : public TActorBootstrapped<TTargetedPropositionValidationActor> {
        TDistributedConfigKeeper *const Keeper;
        const std::weak_ptr<TLifetimeToken> Lifetime;
        const ui64 Cookie;
        const TStorageConfigMeta Meta;
        const TScatterTaskOriginTargeted Origin;
        const ui64 ScatterCookie;
        const ui64 TaskId;

        bool IsCurrent() const {
            if (Lifetime.expired()) {
                return false;
            }
            const auto it = Keeper->ScatterTasks.find(Cookie);
            return it != Keeper->ScatterTasks.end()
                   && it->second.TargetedPropositionValidationActor == SelfId()
                   && it->second.Request.HasProposeStorageConfig()
                   && TStorageConfigMeta(it->second.Request.GetProposeStorageConfig().GetConfig()) == Meta;
        }

        void Complete(bool confirmed) {
            if (IsCurrent()) {
                InvokeOtherActor(*Keeper, &TDistributedConfigKeeper::CompleteTargetedPropositionValidation,
                                 Cookie, SelfId(), Meta, confirmed);
            }
            PassAway();
        }

        void Handle(TEvNodeConfigInvokeOnRootResult::TPtr ev) {
            if (ev->Cookie != 1 || ev->Sender != Origin.Sender
                || ev->InterconnectSession != Origin.InterconnectSessionId) {
                return;
            }
            const auto& result = ev->Get()->Record;
            Complete(result.GetStatus() == NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK
                     && result.HasValidateTargetedProposition()
                     && result.GetValidateTargetedProposition().GetConfirmed()
                     && result.HasScepter() && result.GetScepter().GetNodeId() == Origin.Sender.NodeId());
        }

        void HandleTimeout() {
            Complete(false);
        }

        STFUNC(StateFunc) {
            if (!IsCurrent()) {
                return PassAway();
            }
            STRICT_STFUNC_BODY(
                hFunc(TEvNodeConfigInvokeOnRootResult, Handle);
                cFunc(TEvents::TSystem::Wakeup, HandleTimeout);
                cFunc(TEvents::TSystem::Poison, HandleTimeout);
            )
        }

    public:
        TTargetedPropositionValidationActor(TDistributedConfigKeeper *keeper, ui64 cookie, const TScatterTask& task)
            : Keeper(keeper)
            , Lifetime(keeper->LifetimeToken)
            , Cookie(cookie)
            , Meta(task.Request.GetProposeStorageConfig().GetConfig())
            , Origin(std::get<TScatterTaskOriginTargeted>(task.Origin))
            , ScatterCookie(task.Request.GetCookie())
            , TaskId(task.Request.GetTaskId())
        {}

        void Bootstrap() {
            if (!IsCurrent()) {
                return PassAway();
            }
            Become(&TThis::StateFunc);

            auto request = std::make_unique<TEvNodeConfigInvokeOnRoot>();
            auto *validation = request->Record.MutableValidateTargetedProposition();
            validation->MutableConfig()->CopyFrom(Meta);
            validation->SetScatterCookie(ScatterCookie);
            validation->SetTaskId(TaskId);
            auto handle = IEventHandle::MakeUnique(Origin.Sender, SelfId(), request.release(), 0, 1);
            Y_ABORT_UNLESS(Origin.InterconnectSessionId);
            handle->Rewrite(TEvInterconnect::EvForward, Origin.InterconnectSessionId);
            TActivationContext::Send(std::move(handle));
            Schedule(TDuration::Seconds(30), NActors::NewEvent<TEvents::TEvWakeup>());
        }
    };

    void TDistributedConfigKeeper::CompleteTargetedPropositionValidation(ui64 cookie, TActorId actorId,
            const TStorageConfigMeta& meta, bool confirmed) {
        const auto it = ScatterTasks.find(cookie);
        if (it == ScatterTasks.end()) {
            return;
        }
        TScatterTask& task = it->second;
        if (task.TargetedPropositionValidationActor != actorId || !task.Request.HasProposeStorageConfig()
            || TStorageConfigMeta(task.Request.GetProposeStorageConfig().GetConfig()) != meta) {
            return;
        }
        task.TargetedPropositionValidationActor = {};
        if (confirmed) {
            task.TargetedPropositionAdmitted = true;
            PrepareScatterTask(cookie, task);
        } else {
            auto *status = task.Response.MutableProposeStorageConfig()->AddStatus();
            SelfNode.Serialize(status->MutableNodeId());
            status->SetStatus(TEvGather::TProposeStorageConfig::ERROR);
        }
        FinishAsyncOperation(cookie);
    }

    auto TDistributedConfigKeeper::GetLocalProposeStatus(TScatterTask& task) -> TEvGather::TProposeStorageConfig::TStatus* {
        auto *response = task.Response.MutableProposeStorageConfig();
        if (!response->StatusSize()) {
            auto *status = response->AddStatus();
            SelfNode.Serialize(status->MutableNodeId());
            status->SetStatus(TEvGather::TProposeStorageConfig::ACCEPTED);
            status->SetCommit(task.Request.GetProposeStorageConfig().GetCommit());
            status->SetSupportsDataCenterQuorum(true);
            FillPileLeaseHorizons(status);
        }
        return response->MutableStatus(0);
    }

    void TDistributedConfigKeeper::PrepareScatterTask(ui64 cookie, TScatterTask& task) {
        if (task.Request.HasProposeStorageConfig()) {
            const auto& request = task.Request.GetProposeStorageConfig();
            const auto& proposed = request.GetConfig();
            if (proposed.HasCompressedStorageYaml() || (!request.GetSupportsDataCenterQuorum()
                    && (HasExcludedDataCenters(*StorageConfig) || RequiresDataCenterQuorumSupport(proposed)))) {
                TEvGather::TProposeStorageConfig::TStatus *status = task.Response.MutableProposeStorageConfig()->AddStatus();
                SelfNode.Serialize(status->MutableNodeId());
                status->SetStatus(TEvGather::TProposeStorageConfig::ERROR);
                return;
            }
            if (request.HasBallot()) {
                if (request.HasConfig()) {
                    WriteConfigVotes(cookie, task, request.GetBallot(), &proposed, request.GetCommit());
                }
                return;
            }
            const bool bootstrap = IsBootstrapProposition(proposed);
            if (!IsBridged() && std::holds_alternative<TScatterTaskOriginTargeted>(task.Origin)
                && (!LocalCommittedStorageConfig || !LocalCommittedStorageConfig->GetGeneration())
                && !bootstrap && !task.TargetedPropositionAdmitted) {
                const auto containsSelf = [this](const auto& node) { return node.GetNodeId() == SelfNode.NodeId(); };
                if (!task.Request.HasCookie() || !task.Request.HasTaskId() || !proposed.HasPrevConfig()
                    || !std::ranges::any_of(proposed.GetAllNodes(), containsSelf)) {
                    auto *status = task.Response.MutableProposeStorageConfig()->AddStatus();
                    SelfNode.Serialize(status->MutableNodeId());
                    status->SetStatus(TEvGather::TProposeStorageConfig::ERROR);
                } else if (!task.TargetedPropositionValidationActor) {
                    ++task.AsyncOperationsPending;
                    task.TargetedPropositionValidationActor = RegisterWithSameMailbox(
                        new TTargetedPropositionValidationActor(this, cookie, task));
                }
                return;
            }
        }
        switch (task.Request.GetRequestCase()) {
            case TEvScatter::kPrepareStorageConfig:
                WriteConfigVotes(cookie, task, task.Request.GetPrepareStorageConfig());
                break;

            case TEvScatter::kCollectConfigs: {
                auto drives = GetDrives(*StorageConfig);
                if (task.Request.HasVotingLayout()) {
                    const auto& targets = task.Request.GetVotingLayout().GetDisks();
                    std::erase_if(drives, [&](const auto& path) {
                        return std::ranges::none_of(targets, [&](const auto& disk) {
                            return SelfNode == TNodeIdentifier(disk.GetNodeId()) && path == disk.GetPath();
                        });
                    });
                    if (drives.empty()) {
                        break;
                    }
                }
                task.ConfigReaderActor = ReadConfig(std::move(drives), cookie);
                ++task.AsyncOperationsPending;
                break;
            }

            case TEvScatter::kProposeStorageConfig: {
                const auto& request = task.Request.GetProposeStorageConfig();
                const auto& proposed = request.GetConfig();
                const TStorageConfigMeta proposedMeta(proposed);
                const bool duplicate = proposed.GetGeneration() && LocalCommittedStorageConfig
                    && proposedMeta == TStorageConfigMeta(*StorageConfig)
                    && proposedMeta == TStorageConfigMeta(*LocalCommittedStorageConfig);
                if (!IsBridged() && !HasLocalConfig() && !task.TargetedPropositionAdmitted
                    && !IsBootstrapProposition(proposed)) {
                    auto *status = task.Response.MutableProposeStorageConfig()->AddStatus();
                    SelfNode.Serialize(status->MutableNodeId());
                    status->SetStatus(TEvGather::TProposeStorageConfig::ERROR);
                } else if (PersistProposedStorageConfigInFlight) {
                    auto *status = task.Response.MutableProposeStorageConfig()->AddStatus();
                    SelfNode.Serialize(status->MutableNodeId());
                    status->SetStatus(TEvGather::TProposeStorageConfig::RACE);
                } else if (proposed.GetGeneration() <= StorageConfig->GetGeneration() && !duplicate) {
                    // We have already applied a configuration with a generation >= the proposed one, so we must not
                    // persist this proposition (doing so could resurrect an abandoned/divergent config at a generation
                    // that is already settled). Answering ERROR is safe and self-correcting: this reply just won't count
                    // towards the propose quorum, which makes the root re-collect configs and advance the generation.
                    //
                    // This is reachable under normal binding-tree churn (interconnect session resets, node restarts): a
                    // stale propose task lingering in a subtree that got detached from the gather may be re-delivered
                    // (e.g. replayed to a freshly bound node) after the same -- or a newer -- generation has already been
                    // committed elsewhere and applied here. Hence it is not an abort-worthy condition.
                    auto *status = task.Response.MutableProposeStorageConfig()->AddStatus();
                    SelfNode.Serialize(status->MutableNodeId());
                    status->SetStatus(TEvGather::TProposeStorageConfig::ERROR);
                    YDB_LOG_NOTICE_COMP(BS_NODE, "ProposedStorageConfig generation is not newer than the applied one",
                        {"marker", "NWDC49"},
                        {"storageConfig", StorageConfig.get()},
                        {"request", task.Request},
                        {"rootNodeId", GetRootNodeId()});
                } else if (proposed.HasClusterState() && (!BridgeInfo ||
                        !NBridge::PileStateTraits(proposed.GetClusterState().GetPerPileState(
                            BridgeInfo->SelfNodePile->BridgePileId.GetPileIndex())).RequiresConfigQuorum)) {
                    // won't persist proposed config when this node is not part of the quorum
                } else {
                    auto callback = [this, cookie](TEvPrivate::TEvStorageConfigStored& msg) {
                        Y_ABORT_UNLESS(PersistProposedStorageConfigInFlight);
                        if (msg.Complete) {
                            PersistProposedStorageConfigInFlight = false;
                        }

                        if (auto it = ScatterTasks.find(cookie); it != ScatterTasks.end()
                                && !it->second.LocalContributionExpired) {
                            TScatterTask& task = it->second;
                            auto *status = GetLocalProposeStatus(task);
                            for (const auto& disk : msg.StatusPerPath) {
                                if (disk.Ok) {
                                    SetDiskPathAndGuid(status->AddSuccessfulDrives(), disk.Path, disk.Guid);
                                }
                            }
                            YDB_LOG_DEBUG("ProposeStorageConfig TEvStorageConfigStored",
                                {"marker", "NWDC48"},
                                {"cookie", cookie},
                                {"status", *status});
                            if (msg.Complete) {
                                task.PersistCookie = 0;
                                FinishAsyncOperation(cookie);
                            }
                        } else {
                            YDB_LOG_DEBUG("ProposeStorageConfig TEvStorageConfigStored no scatter task",
                                {"marker", "NWDC45"},
                                {"cookie", cookie});
                        }
                    };

                    Y_ABORT_UNLESS(!CommittedStorageConfig || CommittedStorageConfig->GetGeneration() <= proposed.GetGeneration());
                    Y_ABORT_UNLESS(!LocalCommittedStorageConfig || LocalCommittedStorageConfig->GetGeneration() <= proposed.GetGeneration());

                    std::vector<TString> drivesToWrite;
                    bool skippedBusyDrive = false;

                    for (const NKikimrBlobStorage::TStorageConfig *config : {LocalCommittedStorageConfig.get(), &proposed}) {
                        if (config) {
                            EnumerateConfigDrives(*config, SelfId().NodeId(), [&](auto& /*node*/, auto& drive) {
                                const TString& path = drive.GetPath();
                                const auto it = MetadataByPath.find(path);
                                if (it != MetadataByPath.end() && HasConfigBallot(it->second)) {
                                    return;
                                }
                                if (duplicate || request.GetCommit()) {
                                    if (it == MetadataByPath.end()) {
                                        return;
                                    }
                                    auto& metadata = it->second;
                                    const auto& committed = metadata.GetCommittedStorageConfig();
                                    const bool needsCommit = TStorageConfigMeta(committed) != proposedMeta;
                                    if (needsCommit && (!request.GetCommit() || committed.GetGeneration() >= proposed.GetGeneration()
                                            || TStorageConfigMeta(metadata.GetProposedStorageConfig()) != proposedMeta)) {
                                        return;
                                    }
                                    if (duplicate && PersistQ.contains(path)) {
                                        skippedBusyDrive = true;
                                        return;
                                    }
                                    if (needsCommit) {
                                        metadata.SetCommitPendingFingerprint(proposed.GetFingerprint());
                                    }
                                } else {
                                    MetadataByPath[path].MutableProposedStorageConfig()->CopyFrom(proposed);
                                }
                                drivesToWrite.push_back(path);
                            });
                        }
                    }

                    if (drivesToWrite.empty() && skippedBusyDrive) {
                        auto *status = task.Response.MutableProposeStorageConfig()->AddStatus();
                        SelfNode.Serialize(status->MutableNodeId());
                        status->SetStatus(TEvGather::TProposeStorageConfig::RACE);
                        break;
                    }
                    std::ranges::sort(drivesToWrite);
                    const auto [begin, end] = std::ranges::unique(drivesToWrite);
                    drivesToWrite.erase(begin, end);

                    task.PersistCookie = PersistConfig(callback, drivesToWrite);
                    PersistProposedStorageConfigInFlight = true;

                    ++task.AsyncOperationsPending;
                }
                break;
            }

            case TEvScatter::kDemandRetroTrace:
            case TEvScatter::kCollectBridgeCapability:
                break;

            case TEvScatter::REQUEST_NOT_SET:
                break;
        }
    }

    void TDistributedConfigKeeper::PerformScatterTask(TScatterTask& task) {
        switch (task.Request.GetRequestCase()) {
            case TEvScatter::kPrepareStorageConfig:
                Perform(task.Response.MutablePrepareStorageConfig(), task.Request.GetPrepareStorageConfig(), task);
                break;

            case TEvScatter::kCollectConfigs:
                Perform(task.Response.MutableCollectConfigs(), task.Request.GetCollectConfigs(), task);
                break;

            case TEvScatter::kProposeStorageConfig:
                Perform(task.Response.MutableProposeStorageConfig(), task.Request.GetProposeStorageConfig(), task);
                break;

            case TEvScatter::kDemandRetroTrace:
                Perform(task.Response.MutableDemandRetroTrace(), task.Request.GetDemandRetroTrace(), task);
                break;

            case TEvScatter::kCollectBridgeCapability:
                Perform(task.Response.MutableCollectBridgeCapability(), task.Request.GetCollectBridgeCapability(), task);
                break;

            case TEvScatter::REQUEST_NOT_SET:
                // unexpected case
                break;
        }
    }

    void TDistributedConfigKeeper::Perform(TEvGather::TCollectConfigs *response,
            const TEvScatter::TCollectConfigs& request, TScatterTask& task) {
        TEvGather::TCollectConfigs local;
        local.Swap(response);
        auto *self = local.AddNodes();
        self->MutableBaseConfig()->CopyFrom(*BaseConfig);
        self->SetSupportsDataCenterQuorum(true);
        SelfNode.Serialize(self->AddNodeIds());

        const bool metadataOnly = request.GetMetadataOnly();
        response->SetMetadataOnly(metadataOnly);
        // This is either a published commit or a committed checkpoint read on startup, never a pending proposal.
        if (request.HasRequestedPublishedConfig() && LocalCommittedStorageConfig &&
                TStorageConfigMeta(*LocalCommittedStorageConfig) == request.GetRequestedPublishedConfig()) {
            response->MutablePublishedConfig()->CopyFrom(*LocalCommittedStorageConfig);
        }
        auto copyConfig = [metadataOnly](auto *target, const auto& config) {
            if (metadataOnly) {
                target->SetGeneration(config.GetGeneration());
                target->SetFingerprint(config.GetFingerprint());
            } else {
                target->CopyFrom(config);
            }
        };
        THashMap<std::pair<TStorageConfigMeta, bool>, TEvGather::TCollectConfigs::TNode*> baseConfigs;
        THashSet<TNodeIdentifier> nodesAlreadyReplied;

        THashMap<TStorageConfigMeta, TEvGather::TCollectConfigs::TPersistentConfig*> committedConfigs;
        THashMap<TStorageConfigMeta, TEvGather::TCollectConfigs::TPersistentConfig*> proposedConfigs;
        auto addBaseConfig = [&](const TEvGather::TCollectConfigs::TNode& item, auto *nodesToIgnore) {
            const auto& config = item.GetBaseConfig();
            auto& ptr = baseConfigs[{TStorageConfigMeta(config), item.GetSupportsDataCenterQuorum()}];
            for (const auto& nodeId : item.GetNodeIds()) {
                TNodeIdentifier n(nodeId);
                if (const auto [_, inserted] = nodesAlreadyReplied.emplace(n); inserted) {
                    if (!ptr) {
                        ptr = response->AddNodes();
                        ptr->SetSupportsDataCenterQuorum(item.GetSupportsDataCenterQuorum());
                        copyConfig(ptr->MutableBaseConfig(), config);
                    }
                    ptr->AddNodeIds()->CopyFrom(nodeId);
                } else {
                    nodesToIgnore->insert(std::move(n));
                }
            }
        };

        auto addPerDiskConfig = [&](const TEvGather::TCollectConfigs::TPersistentConfig& item, auto addFunc, auto& set,
                const auto& nodesToIgnore, bool configValidated) {
            const auto& config = item.GetConfig();
            if (!configValidated && !CheckFingerprint(config)) {
                for (const auto& disk : item.GetDisks()) {
                    if (!nodesToIgnore.contains(TNodeIdentifier(disk.GetNodeId()))) {
                        response->AddErrors()->CopyFrom(disk);
                    }
                }
                return;
            }
            auto& ptr = set[config];
            for (const auto& disk : item.GetDisks()) {
                if (!nodesToIgnore.contains(TNodeIdentifier(disk.GetNodeId()))) {
                    if (!ptr) {
                        ptr = (response->*addFunc)();
                        copyConfig(ptr->MutableConfig(), config);
                    }
                    ptr->AddDisks()->CopyFrom(disk);
                    if (item.GetCommitPending()) {
                        ptr->SetCommitPending(true);
                    }
                }
            }
        };

        auto addResponse = [&](const TEvGather::TCollectConfigs& cc, bool localConfigsValidated) {
            if (!metadataOnly && cc.GetMetadataOnly()) {
                return;
            }
            if (request.HasRequestedPublishedConfig() && !response->HasPublishedConfig() && cc.HasPublishedConfig() &&
                    TStorageConfigMeta(cc.GetPublishedConfig()) == request.GetRequestedPublishedConfig()) {
                response->MutablePublishedConfig()->CopyFrom(cc.GetPublishedConfig());
            }
            THashSet<TNodeIdentifier> nodesToIgnore;
            for (const auto& item : cc.GetNodes()) {
                addBaseConfig(item, &nodesToIgnore);
            }
            for (const auto& item : cc.GetCommittedConfigs()) {
                addPerDiskConfig(item, &TEvGather::TCollectConfigs::AddCommittedConfigs, committedConfigs,
                    nodesToIgnore, localConfigsValidated || cc.GetMetadataOnly());
            }
            for (const auto& item : cc.GetProposedConfigs()) {
                addPerDiskConfig(item, &TEvGather::TCollectConfigs::AddProposedConfigs, proposedConfigs,
                    nodesToIgnore, localConfigsValidated || cc.GetMetadataOnly());
            }
            for (const auto& item : cc.GetNoMetadata()) {
                if (!nodesToIgnore.contains(TNodeIdentifier(item.GetNodeId()))) {
                    response->AddNoMetadata()->CopyFrom(item);
                }
            }
            for (const auto& item : cc.GetErrors()) {
                if (!nodesToIgnore.contains(TNodeIdentifier(item.GetNodeId()))) {
                    response->AddErrors()->CopyFrom(item);
                }
            }
        };
        addResponse(local, true);
        for (const auto& reply : task.CollectedResponses) {
            if (reply.HasCollectConfigs()) {
                addResponse(reply.GetCollectConfigs(), false);
            }
        }
    }

    void TDistributedConfigKeeper::Perform(TEvGather::TProposeStorageConfig *response,
            const TEvScatter::TProposeStorageConfig& request, TScatterTask& task) {
        if (request.HasBallot()) {
            response->MutableBallot()->CopyFrom(request.GetBallot());
            response->MutableConfig()->CopyFrom(TStorageConfigMeta(request.GetConfig()));
            if (!task.ConfigVote) {
                return;
            }
        }
        THashSet<TNodeIdentifier> nodesAlreadyReplied;
        for (auto& reply : task.CollectedResponses) {
            if (!reply.HasProposeStorageConfig()) {
                continue;
            }
            auto *child = reply.MutableProposeStorageConfig();
            if (child->HasBallot() != request.HasBallot()) {
                continue;
            }
            if (request.HasBallot()) {
                if (reply.GetAborted() || ConfigBallotOrder(child->GetBallot()) != ConfigBallotOrder(request.GetBallot())
                        || TStorageConfigMeta(child->GetConfig()) != TStorageConfigMeta(response->GetConfig())) {
                    continue;
                }
                response->SetHigherRound(Max(response->GetHigherRound(), child->GetHigherRound()));
            }
            for (auto& status : *child->MutableStatus()) {
                const bool include = request.HasBallot()
                    ? status.GetCommit() == request.GetCommit() && status.GetStatus() == TEvGather::TProposeStorageConfig::ACCEPTED
                    : nodesAlreadyReplied.insert(status.GetNodeId()).second;
                if (include) {
                    response->AddStatus()->Swap(&status);
                }
            }
        }
    }

    void TDistributedConfigKeeper::Perform(TEvGather::TCollectBridgeCapability *response,
            const TEvScatter::TCollectBridgeCapability& /*request*/, TScatterTask& task) {
        auto add = [&](ui32 nodeId, bool capable, ui32 bridgeFeatureLevel) {
            if (capable) {
                response->AddCapableNodeIds(nodeId);
                if (bridgeFeatureLevel >= BridgeFeatureLevelPileList) {
                    response->AddPileListChangeCapableNodeIds(nodeId);
                }
                if (bridgeFeatureLevel) {
                    auto *item = response->AddFeatureLevels();
                    item->SetNodeId(nodeId);
                    item->SetLevel(bridgeFeatureLevel);
                }
            } else {
                response->AddNotCapableNodeIds(nodeId);
            }
        };

        add(SelfId().NodeId(), static_cast<bool>(Cfg->BridgeConfig), BridgeFeatureLevel);
        for (const ui32 nodeId : ConnectedDynamicNodes) {
            const auto it = DynamicNodeFeatureLevels.find(nodeId);
            add(nodeId, BridgeCapableDynamicNodes.contains(nodeId), it != DynamicNodeFeatureLevels.end() ? it->second : 0);
        }
        for (const auto& reply : task.CollectedResponses) {
            if (reply.HasCollectBridgeCapability()) {
                const auto& item = reply.GetCollectBridgeCapability();
                for (const ui32 nodeId : item.GetCapableNodeIds()) {
                    response->AddCapableNodeIds(nodeId);
                }
                for (const ui32 nodeId : item.GetNotCapableNodeIds()) {
                    response->AddNotCapableNodeIds(nodeId);
                }
                for (const ui32 nodeId : item.GetPileListChangeCapableNodeIds()) {
                    response->AddPileListChangeCapableNodeIds(nodeId);
                }
                response->MutableFeatureLevels()->MergeFrom(item.GetFeatureLevels());
            }
        }
    }

    void TDistributedConfigKeeper::HandleFlushRetroTraceBatch() {
        RetroTraceBatchFlushScheduled = false;
        FlushRetroTraceBatch();
    }

    void TDistributedConfigKeeper::FlushRetroTraceBatch() {
        if (PendingRetroTraceIds.empty()) {
            return;
        }

        TEvScatter task;
        auto* demandRetroTrace = task.MutableDemandRetroTrace();
        for (const NWilson::TTraceId& traceId : PendingRetroTraceIds) {
            traceId.Serialize(demandRetroTrace->AddTraceId());
        }
        PendingRetroTraceIds.clear();

        IssueScatterTask(TScatterTaskOriginFsm{}, std::move(task));
    }

    void TDistributedConfigKeeper::Perform(TEvGather::TDemandRetroTrace* /*response*/,
            const TEvScatter::TDemandRetroTrace& request, TScatterTask& /*task*/) {
        std::vector<NWilson::TTraceId> traceIds;
        for (const auto& proto : request.GetTraceId()) {
            NWilson::TTraceId traceId(proto);
            if (traceId) {
                traceIds.push_back(std::move(traceId));
            }
        }

        std::vector<std::unique_ptr<NRetroTracing::TRetroSpan>> spans = NRetroTracing::GetSpansOfTraces(traceIds);
        for (const std::unique_ptr<NRetroTracing::TRetroSpan>& span : spans) {
            std::unique_ptr<NWilson::TSpan> wilson = span->MakeWilsonSpan();
            wilson->Attribute("type", "RETRO");
            wilson->End();
        }
    }

    bool TDistributedConfigKeeper::NeedsConfigUpdate(ui32 refererNodeId, const TBoundNode& node,
                                                     const NKikimrBlobStorage::TStorageConfig& config) const {
        bool outdated = false;
        for (const auto& nodeId : node.BoundNodeIds) {
            const auto& meta = *AllBoundNodes.at(nodeId).Refs.at(refererNodeId);
            if (meta.GetGeneration() > config.GetGeneration()
                || (meta.GetGeneration() == config.GetGeneration() && meta.GetFingerprint() != config.GetFingerprint())) {
                return false;
            }
            outdated |= meta.GetGeneration() < config.GetGeneration();
        }
        return outdated;
    }

    std::optional<TStorageConfigMeta> TDistributedConfigKeeper::GetDisconnectedPileConfig() const {
        const bool bootstrapping = !StorageConfig->GetGeneration() && BaseConfig->GetSelfManagementConfig().GetEnabled();
        if (Scepter || Binding || Halted || !IsBridged() || DirectBoundNodes.empty() || (!SelfManagementEnabled && !bootstrapping)) {
            return std::nullopt;
        }

        // A pile can lose its uplink before the disconnect reaches the whole tree. Metadata travels up even
        // without a scepter. Recheck it after collection in case the tree changed while reading the disks.
        TStorageConfigMeta latest(*StorageConfig);
        bool conflict = false;
        bool outdated = false;
        for (const auto& node : AllBoundNodes | std::views::values) {
            for (const auto& meta : node.Configs) {
                if (meta.GetGeneration() > latest.GetGeneration()) {
                    latest = meta;
                    outdated = true;
                    conflict = false;
                } else if (meta.GetGeneration() == latest.GetGeneration()) {
                    conflict |= meta != latest;
                } else {
                    outdated = true;
                }
            }
        }
        if (conflict || !outdated || (latest.GetGeneration() == StorageConfig->GetGeneration()
                && BridgeInfo->SelfNodePile->State != NKikimrBridge::TClusterState::DISCONNECTED)) {
            return std::nullopt;
        }
        return latest;
    }

    bool TDistributedConfigKeeper::CanPropagateDisconnectedPileConfig(const NKikimrBlobStorage::TStorageConfig& config) const {
        // Reverse pushes reach children before the new node list takes effect. Every recipient must still be a member.
        const auto registry = GetConfigPileRegistry(config);
        size_t members = 0;
        bool disconnected = false;
        for (const auto& node : config.GetAllNodes()) {
            if (AllBoundNodes.contains(TNodeIdentifier(node))) {
                ++members;
                if (!disconnected) {
                    const auto pile = ResolveNodePileId(registry, TNodeLocation(node.GetLocation()));
                    disconnected = pile && NBridge::GetPileState(config.GetClusterState(), *pile)
                        == NKikimrBridge::TClusterState::DISCONNECTED;
                }
            }
        }
        if (members != AllBoundNodes.size()) {
            YDB_LOG_WARN("Cannot propagate disconnect to nodes missing from the committed configuration",
                {"generation", config.GetGeneration()},
                {"members", members},
                {"bound", AllBoundNodes.size()});
            return false;
        }
        return disconnected;
    }

    void TDistributedConfigKeeper::HandleRetryConfigPropagation(STATEFN_SIG) {
        if (ev->Cookie != ScepterCounter) {
            return;
        }
        ConfigPropagationRetryScheduled = false;
        if (!Scepter && IsBridged()) {
            BridgeConfigCheckPending = true;
        } else if (Scepter && SelfManagementEnabled && CommittedStorageConfig) {
            if (IsBridged() && UsesConfigBallot(*StorageConfig)) {
                QuorumValid = false;
            }
            if (ConfigRecoveryRequired) {
                ScheduleConfigRecovery();
            } else {
                FanOutReversePush(CommittedStorageConfig.get(), true);
            }
        }
    }

    void TDistributedConfigKeeper::ApplyDisconnectedPileConfig(const NKikimrBlobStorage::TStorageConfig& config, ui64 taskId) {
        // A handshake can advance the configuration while a recovery push is in flight.
        if (config.GetGeneration() < StorageConfig->GetGeneration() || (config.GetGeneration() == StorageConfig->GetGeneration() &&
                config.GetFingerprint() != StorageConfig->GetFingerprint())) {
            return;
        }
        const bool published = CommittedStorageConfig && TStorageConfigMeta(*CommittedStorageConfig) == TStorageConfigMeta(config);
        FanOutReversePush(&config, /*onlyOutdated=*/ published, taskId);
        if (!published) {
            ApplyStorageConfig(config);
            StoreCommittedStorageConfig(config);
        }
    }

    void TDistributedConfigKeeper::FanOutReversePush(const NKikimrBlobStorage::TStorageConfig *committedStorageConfig,
                                                     bool onlyOutdated, std::optional<ui64> recoveryTaskId) {
        const ui32 rootNodeId = GetRootNodeId();
        if (committedStorageConfig && !IsBridged()) {
            const ui64 generation = committedStorageConfig->GetGeneration();
            const bool belowKnown = IsBelowKnownAppliedConfig(*committedStorageConfig);
            const bool publishedVotingBase = onlyOutdated && committedStorageConfig == LocalCommittedStorageConfig.get()
                && UsesConfigBallot(*committedStorageConfig) && TStorageConfigMeta(*committedStorageConfig) == TStorageConfigMeta(*StorageConfig);
            if (generation < StorageConfig->GetGeneration() || (Scepter && (belowKnown || (ConfigRecoveryRequired && !publishedVotingBase)))) {
                committedStorageConfig = nullptr;
            }
        }
        if (committedStorageConfig && !onlyOutdated) {
            ConfigPropagationRetryDelay = TDuration::Seconds(1);
        }
        bool configSent = false;
        for (auto& [nodeId, info] : DirectBoundNodes) {
            if (committedStorageConfig || info.LastReportedRootNodeId != rootNodeId) {
                if (onlyOutdated && committedStorageConfig && !NeedsConfigUpdate(nodeId, info, *committedStorageConfig)) {
                    continue;
                }
                auto ev = std::make_unique<TEvNodeConfigReversePush>(rootNodeId);
                if (recoveryTaskId) {
                    // A child joining after our reply has not been checked by the top. Its metadata triggers a new check.
                    if (info.BridgeCapabilityTaskId != recoveryTaskId) {
                        continue;
                    }
                    ev->Record.SetRecoveryTaskId(*recoveryTaskId);
                }
                if (committedStorageConfig) {
                    ev->Record.MutableCommittedStorageConfig()->CopyFrom(*committedStorageConfig);
                    configSent = true;
                }
                SendEvent(nodeId, info, std::move(ev));
                info.LastReportedRootNodeId = GetRootNodeId();
            }
        }
        if (configSent && Scepter) {
            ScheduleConfigPropagationRetry();
        }
    }

    void TDistributedConfigKeeper::ScheduleConfigPropagationRetry() {
        if (!ConfigPropagationRetryScheduled) {
            ConfigPropagationRetryScheduled = true;
            TActivationContext::Schedule(ConfigPropagationRetryDelay, IEventHandle::New(TEvPrivate::EvRetryConfigPropagation, 0,
                                                                                     SelfId(), {}, nullptr, ScepterCounter));
            ConfigPropagationRetryDelay = Min(ConfigPropagationRetryDelay * 2, TDuration::Seconds(30));
        }
    }

    std::optional<TString> TDistributedConfigKeeper::PrepareProposition(NKikimrBlobStorage::TStorageConfig& config,
            const NKikimrBlobStorage::TStorageConfig& parent, ui64 durableClusterState) {
        if (std::optional<TString> error = TransformConfigBeforeCommit(&config, parent, durableClusterState)) {
            return error;
        }
        SetStorageConfigParent(config, parent);
        UpdateFingerprint(&config);
        return std::nullopt;
    }

    std::optional<TString> TDistributedConfigKeeper::StartProposition(NKikimrBlobStorage::TStorageConfig *configToPropose,
            TStorageConfigPtr propositionBase, TActorId actorId, bool mindPrev,
            bool advancesConflictingGeneration, EPropositionMode mode, const NKikimrBlobStorage::TConfigBallot *failoverBallot) {
        // ensure we are not proposing any other config right now
        Y_ABORT_UNLESS(!CurrentProposition);

        bool recoveryProposition = mode != EPropositionMode::Normal;
        const bool voting = UsesConfigBallot(*StorageConfig);
        if (!voting && ((propositionBase && UsesConfigBallot(*propositionBase))
                || (!propositionBase && !IsBridged() && !configToPropose->HasClusterState()
                    && configToPropose->GetPrevConfig().GetGeneration() && RequiresCommitBarrier(*configToPropose)))) {
            return "The voting configuration must be recovered before proposing";
        }
        if (failoverBallot && (!voting || !IsBridged() || (!propositionBase && !recoveryProposition) || Binding)) {
            return "Bridge failover lost its voting configuration";
        }
        if (voting && !failoverBallot && (!Scepter || !PreparedBallot || (!recoveryProposition && !HasPreparedBallot()) || !propositionBase
                || TStorageConfigMeta(*propositionBase) != PreparedBallot->Base)) {
            return "A prepared ballot for the current configuration is required";
        }

        if (recoveryProposition) {
            if (!CheckFingerprint(*configToPropose)) {
                return "Recovery proposition fingerprint is incorrect";
            }
            if (RequiresDataCenterQuorumSupport(*configToPropose)) {
                EDataCenterTransition transition = RecoverDataCenterTransition(*configToPropose, propositionBase.get());
                if (transition == EDataCenterTransition::Invalid) {
                    return "Cannot recover the previous data center quorum of this proposal";
                }
                mindPrev = transition != EDataCenterTransition::ToSingle;
            }
        } else {
            if (propositionBase->GetGeneration() == configToPropose->GetGeneration()) {
                configToPropose->SetGeneration(propositionBase->GetGeneration() + 1);
            } else {
                Y_VERIFY_S(propositionBase->GetGeneration() < configToPropose->GetGeneration(),
                    "PropositionBase# " << NKikimr::SecureDebugString(*propositionBase)
                    << " ConfigToPropose# " << NKikimr::SecureDebugString(*configToPropose));
            }

            if (StorageConfig->GetGeneration()) {
                const ui64 observedGeneration = Max(MaxObservedConfigGeneration, StorageConfig->GetGeneration());
                configToPropose->SetGeneration(Max(configToPropose->GetGeneration(), observedGeneration + 1));
            }

            const ui64 durableClusterState = voting && !failoverBallot ? PreparedBallot->DurableClusterState : 0;
            if (std::optional<TString> error = PrepareProposition(*configToPropose, *propositionBase, durableClusterState)) {
                return error;
            }
        }

#define VALIDATE_SELECTION(NAME) \
        if (configToPropose->Has##NAME##Config()) { \
            if (TString error = NConfig::ValidateStateStorageConfigSelection(configToPropose->Get##NAME##Config())) { \
                return TStringBuilder() << #NAME << ' ' << error; \
            } \
        }
        VALIDATE_SELECTION(StateStorage)
        VALIDATE_SELECTION(StateStorageBoard)
        VALIDATE_SELECTION(SchemeBoard)
#undef VALIDATE_SELECTION

        YDB_LOG_INFO("StartProposition",
            {"marker", "NWDC60"},
            {"configToPropose", *configToPropose},
            {"propositionBase", propositionBase.get()},
            {"storageConfig", StorageConfig.get()},
            {"actorId", actorId});

        if (!propositionBase) {
            Y_ABORT_UNLESS(recoveryProposition);
            if (auto error = ValidateConfig(*configToPropose)) {
                return error;
            }
            // Recovery reissues an already selected value. Targeted requests still need its original node list.
            propositionBase = std::make_shared<NKikimrBlobStorage::TStorageConfig>(configToPropose->GetPrevConfig());
        } else if (auto error = ValidateConfig(*propositionBase)) {
            return TStringBuilder() << "failed to propose configuration, base config contains errors: " << *error;
        } else if (auto error = ValidateConfigUpdate(*propositionBase, *configToPropose)) {
            return TStringBuilder() << "incorrect config proposed: " << *error
                << " Base# " << NKikimr::SecureDebugString(*propositionBase)
                << " Proposed# " << NKikimr::SecureDebugString(*configToPropose);
        }

        // remember proposition
        CurrentProposition.emplace(TProposition{
            .StorageConfig = std::move(*configToPropose),
            .Base = std::move(propositionBase),
            .RootConfigAtStart = StorageConfig,
            .ActorId = actorId,
            .MindPrev = mindPrev,
            .ConfigRecoveryGeneration = ConfigRecoveryGeneration,
            .AdvancesConflictingGeneration = advancesConflictingGeneration,
            .Mode = mode,
        });
        if (failoverBallot) {
            CurrentProposition->BridgeFailover = true;
            CurrentProposition->Ballot = *failoverBallot;
        } else if (voting) {
            CurrentProposition->Ballot = std::move(PreparedBallot->Ballot);
            PreparedBallot.reset();
        }

        Y_ABORT_UNLESS(StorageConfig);
        THashMap<ui32, TNodeIdentifier> currentNodes;
        currentNodes.reserve(StorageConfig->AllNodesSize());
        for (const auto& node : StorageConfig->GetAllNodes()) {
            currentNodes.try_emplace(node.GetNodeId(), node);
        }

        const auto& proposed = CurrentProposition->StorageConfig;
        auto& addedOrChangedNodeIdentifiers = CurrentProposition->AddedOrChangedNodeIdentifiers;
        addedOrChangedNodeIdentifiers.reserve(proposed.AllNodesSize());

        std::vector<TNodeIdentifier> addedNodes;
        for (const auto& nodeProto : proposed.GetAllNodes()) {
            TNodeIdentifier node(nodeProto);
            const auto it = currentNodes.find(node.NodeId());
            const bool isAdded = it == currentNodes.end();
            if (isAdded && !voting) {
                addedNodes.push_back(node);
            }
            if (isAdded || it->second != node) {
                addedOrChangedNodeIdentifiers.push_back(std::move(node));
            }
        }
        std::ranges::sort(addedOrChangedNodeIdentifiers, {}, &TNodeIdentifier::NodeId);

        if (!addedOrChangedNodeIdentifiers.empty()) {
            Send(GetNameserviceActorId(), NActors::NewEvent<TEvNodeWardenStorageConfig>(
                std::make_shared<NKikimrBlobStorage::TStorageConfig>(proposed),
                SelfManagementEnabled,
                Cfg->BridgeConfig ? GenerateBridgeInfo(proposed) : nullptr));
            if (Cfg->BridgeConfig) {
                Send(MakeDistconfBridgeConnectionCheckerActorId(), NActors::NewEvent<TEvPrivate::TEvUpdateBridgeFeatureRequirement>(
                    GetRequiredBridgeFeatureLevel(proposed)));
            }
        }

        // issue scatter task
        if (RequiresCommitBarrier(proposed)) {
            CurrentProposition->AddedNodes = addedNodes;
        }
        IssuePropositionScatter(addedNodes);

        return std::nullopt;
    }

    void TDistributedConfigKeeper::CheckForConfigUpdate() {
        Y_ABORT_UNLESS(InvokeQ.empty()); // ensure there is nothing to do in parallel
        if (!StorageConfig || !StorageConfig->GetGeneration() || !Scepter) {
            return;
        }
        if (NKikimrBlobStorage::TStorageConfig config(*StorageConfig); UpdateConfig(&config)) {
            YDB_LOG_DEBUG("CheckForConfigUpdate",
                {"marker", "NWDC63"},
                {"config", config});
            Invoke(TProposeConfig{
                .Config = std::move(config),
            });
        } else {
            YDB_LOG_DEBUG("CheckForConfigUpdate: no update",
                {"marker", "NWDC83"});
        }
    }

} // NKikimr::NStorage
