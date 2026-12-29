#include "distconf_invoke.h"
#include "distconf_selfheal.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/statestorage.h>
#include <ydb/core/base/nodestate.h>
#include <ydb/core/config/validation/validators.h>

#define YDB_LOG_THIS_FILE_COMPONENT BS_NODE

namespace NKikimr::NStorage {

    using TInvokeRequestHandlerActor = TDistributedConfigKeeper::TInvokeRequestHandlerActor;

    bool TInvokeRequestHandlerActor::GetRecommendedStateStorageConfig(NKikimrBlobStorage::TStateStorageConfig* currentConfig, bool pileupReplicas, ui32 overrideReplicasInRingCount, ui32 overrideRingsCount, ui32 replicasSpecificVolume) {
        const NKikimrBlobStorage::TStorageConfig& config = *Self->StorageConfig;
        const auto& selfManagement = config.GetSelfManagementConfig();
        bool result = true;
        std::unordered_set<ui32> usedNodes;

        const bool enableRingIndexSelection = AppData()->FeatureFlags.GetEnableStateStorageSelfHealRingIndexSelection();
        const auto setSelectionPolicy = [&](const auto& current, auto& recommended) {
            // Disabling automatic adoption must preserve the policy of already migrated piles.
            std::unordered_set<ui32> migratedPiles;
            for (const auto& group : current.GetRingGroups()) {
                if (group.GetUseRingIndexForNodeSelection()) {
                    migratedPiles.insert(group.GetBridgePileId());
                }
            }
            for (auto& group : *recommended.MutableRingGroups()) {
                if (enableRingIndexSelection || current.GetRing().GetUseRingIndexForNodeSelection()
                        || migratedPiles.contains(group.GetBridgePileId())) {
                    group.SetUseRingIndexForNodeSelection(true);
                }
            }
        };

#define GENERATE_CONFIG(NAME) \
    { \
        const auto& allowedNodes = selfManagement.Get##NAME##SelfHealAllowedNodes(); \
        const std::unordered_set<ui32> nodesToUse(allowedNodes.begin(), allowedNodes.end()); \
        const bool automaticManagement = selfManagement.GetAutomatic##NAME##Management(); \
        result &= Self->GenerateStateStorageConfig(currentConfig->Mutable##NAME##Config(), config, usedNodes, nodesToUse, &config.Get##NAME##Config(), automaticManagement, overrideReplicasInRingCount, overrideRingsCount, replicasSpecificVolume); \
        if (automaticManagement) { \
            setSelectionPolicy(config.Get##NAME##Config(), *currentConfig->Mutable##NAME##Config()); \
        } \
        if (pileupReplicas) { \
            usedNodes.clear(); \
        } \
    }

        GENERATE_CONFIG(StateStorage)
        GENERATE_CONFIG(StateStorageBoard)
        GENERATE_CONFIG(SchemeBoard)

#undef GENERATE_CONFIG

        return result;
    }

    void TInvokeRequestHandlerActor::AdjustRingGroupActorIdOffsetInRecommendedStateStorageConfig(NKikimrBlobStorage::TStateStorageConfig* currentConfig) {
        const NKikimrBlobStorage::TStorageConfig &config = *Self->StorageConfig;
        auto testNewConfig = [](auto newSSInfo, auto oldSSInfo) {
            THashSet<TActorId> replicas;
            for (const auto& ssInfo : { newSSInfo, oldSSInfo }) {
                for (auto& ringGroup : ssInfo->RingGroups) {
                    for (auto& ring : ringGroup.Rings) {
                        for (auto& node : ring.Replicas) {
                            if (!replicas.insert(node).second) {
                                return false;
                            }
                        }
                    }
                }
            }
            return true;
        };
        auto process = [&](const char *name, auto getFunc, auto ssMutableFunc, auto buildFunc) {
            ui32 actorIdOffset = 0;
            auto *newMutableConfig = (currentConfig->*ssMutableFunc)();
            if (newMutableConfig->RingGroupsSize() == 0) {
                return;
            }
            TIntrusivePtr<TStateStorageInfo> newSSInfo;
            TIntrusivePtr<TStateStorageInfo> oldSSInfo;
            oldSSInfo = (*buildFunc)((config.*getFunc)());
            newSSInfo = (*buildFunc)(*newMutableConfig);
            while (!testNewConfig(newSSInfo, oldSSInfo)) {
                if (actorIdOffset > 16) {
                    throw TExError() << name << " can not adjust RingGroupActorIdOffset";
                }
                for (ui32 rg : xrange(newMutableConfig->RingGroupsSize())) {
                    newMutableConfig->MutableRingGroups(rg)->SetRingGroupActorIdOffset(++actorIdOffset);
                }
                newSSInfo = (*buildFunc)(*newMutableConfig);
            }
        };
        #define F(NAME) \
            if (config.GetSelfManagementConfig().GetAutomatic##NAME##Management()) { \
                process(#NAME, &NKikimrBlobStorage::TStorageConfig::Get##NAME##Config, \
                    &NKikimrBlobStorage::TStateStorageConfig::Mutable##NAME##Config, &NKikimr::Build##NAME##Info); \
            }
        F(StateStorage)
        F(StateStorageBoard)
        F(SchemeBoard)
        #undef F
    }

    void TInvokeRequestHandlerActor::GetCurrentStateStorageConfig(NKikimrBlobStorage::TStateStorageConfig* currentConfig, bool getNodesState) {
        const NKikimrBlobStorage::TStorageConfig &config = *Self->StorageConfig;
        currentConfig->MutableStateStorageConfig()->CopyFrom(config.GetStateStorageConfig());
        currentConfig->MutableStateStorageBoardConfig()->CopyFrom(config.GetStateStorageBoardConfig());
        currentConfig->MutableSchemeBoardConfig()->CopyFrom(config.GetSchemeBoardConfig());
        if (!getNodesState) {
            return;
        }
        for (const auto& node : config.GetAllNodes()) {
            TNodeLocation location(node.GetLocation());
            ui32 nodeId = node.GetNodeId();
            auto* nodeState = currentConfig->AddNodesState();
            nodeState->SetNodeId(nodeId);
            ui32 state = Self->SelfHealNodesState.contains(nodeId) ? Self->SelfHealNodesState.at(nodeId) : (ui32)ENodeState::UNKNOWN;
            nodeState->SetState(state);
            nodeState->SetLocation(location.GetRackId());
        }
    }

    void TInvokeRequestHandlerActor::GetStateStorageConfig(const TQuery::TGetStateStorageConfig& cmd) {
        RunCommonChecks();

        Finish(TResult::OK, std::nullopt, [&](auto *record) {
            auto* currentConfig = record->MutableStateStorageConfig();

            if (cmd.GetRecommended()) {
                GetRecommendedStateStorageConfig(currentConfig, cmd.GetPileupReplicas(), cmd.GetOverrideReplicasInRingCount(), cmd.GetOverrideRingsCount(), cmd.GetReplicasSpecificVolume());
                AdjustRingGroupActorIdOffsetInRecommendedStateStorageConfig(currentConfig);
            } else {
                GetCurrentStateStorageConfig(currentConfig, cmd.GetNodesState());
            }
        });
    }

    bool TDistributedConfigKeeper::IsCurrentStateStorageSelfHealActor(TActorId actorId) const {
        return StateStorageSelfHealActor == actorId && TlsActivationContext->Mailbox.FindActor(actorId.LocalId());
    }

    void TInvokeRequestHandlerActor::SelfHealNodesStateUpdate(const TQuery::TSelfHealNodesStateUpdate& cmd) {
        RunCommonChecks();
        // A regular Sentinel push also satisfies the current root's refresh.
        Self->CancelStateStorageSelfHealRefresh();
        Self->SelfHealNodesState.clear();
        for (const auto& node : cmd.GetNodesState()) {
            Self->SelfHealNodesState[node.GetNodeId()] = node.GetState();
        }
        if (!cmd.GetEnableSelfHealStateStorage()) {
            return Finish(TResult::OK, std::nullopt);
        }
        if (Self->UsesConfigBallot(*Self->StorageConfig) && !Self->HasPreparedBallot()) {
            return PrepareConfigBallot();
        }
        SelfHealStateStorage(cmd.GetWaitForConfigStep(), true, cmd.GetPileupReplicas(), cmd.GetOverrideReplicasInRingCount(), cmd.GetOverrideRingsCount(), cmd.GetReplicasSpecificVolume());
    }

    void TInvokeRequestHandlerActor::SelfHealStateStorage(const TQuery::TSelfHealStateStorage& cmd) {
        SelfHealStateStorage(cmd.GetWaitForConfigStep(), cmd.GetForceHeal(), cmd.GetPileupReplicas(), cmd.GetOverrideReplicasInRingCount(), cmd.GetOverrideRingsCount(), cmd.GetReplicasSpecificVolume());
    }

    void TInvokeRequestHandlerActor::SelfHealStateStorage(ui32 waitForConfigStep, bool forceHeal, bool pileupReplicas, ui32 overrideReplicasInRingCount, ui32 overrideRingsCount, ui32 replicasSpecificVolume) {
        RunCommonChecks();
        YDB_LOG_DEBUG("TInvokeRequestHandlerActor::SelfHealStateStorage",
            {"marker", "NW105"},
            {"waitForConfigStep", waitForConfigStep},
            {"forceHeal", forceHeal},
            {"pileupReplicas", pileupReplicas},
            {"overrideReplicasInRingCount", overrideReplicasInRingCount},
            {"overrideRingsCount", overrideRingsCount},
            {"replicasSpecificVolume", replicasSpecificVolume});
        NKikimrBlobStorage::TStateStorageConfig targetConfig;
        const bool goodConfig = GetRecommendedStateStorageConfig(&targetConfig, pileupReplicas,
            overrideReplicasInRingCount, overrideRingsCount, replicasSpecificVolume);
        const auto ensureGenerated = [&](bool automaticManagement, const auto& config, const char *name) {
            if (automaticManagement && !config.HasRing() && config.RingGroupsSize() == 0) {
                throw TExError() << "Failed to generate a nonempty " << name << " configuration";
            }
        };
        const auto& selfManagement = Self->StorageConfig->GetSelfManagementConfig();
        ensureGenerated(selfManagement.GetAutomaticStateStorageManagement(),
            targetConfig.GetStateStorageConfig(), "StateStorage");
        ensureGenerated(selfManagement.GetAutomaticStateStorageBoardManagement(),
            targetConfig.GetStateStorageBoardConfig(), "StateStorageBoard");
        ensureGenerated(selfManagement.GetAutomaticSchemeBoardManagement(),
            targetConfig.GetSchemeBoardConfig(), "SchemeBoard");
        if (!goodConfig && !forceHeal) {
            throw TExError() << "Recommended configuration has faulty nodes and can not be applyed";
        }

        NKikimrBlobStorage::TStateStorageConfig currentConfig;
        GetCurrentStateStorageConfig(&currentConfig, false);

        if (Self->StateStorageSelfHealActor) {
            Self->Send(IEventHandle::Create(TEvents::TSystem::Poison, 0, Self->StateStorageSelfHealActor.value(), Self->SelfId(), nullptr, 0));
            Self->StateStorageSelfHealActor.reset();
        }
        Self->StateStorageSelfHealPermissions = {};
        enum ReconfigType {
            NONE,
            ONE_NODE,
            FULL
        };
        std::unordered_map<ui32, std::tuple<ui32, ui32, ui32>> nodesToReplace;
        auto needReconfig = [&](bool automaticManagement, auto clearFunc, auto ssMutableFunc, auto buildFunc) {
            const auto noReconfig = [&] {
                (targetConfig.*clearFunc)();
                return ReconfigType::NONE;
            };
            if (!automaticManagement) {
                return noReconfig();
            }
            auto copyCurrentConfig = currentConfig;
            auto ss = *(copyCurrentConfig.*ssMutableFunc)();
            auto targetSS = *(targetConfig.*ssMutableFunc)();
            const auto clearActorIdOffsets = [](auto& config) {
                if (config.RingGroupsSize() == 0) {
                    config.MutableRing()->ClearRingGroupActorIdOffset();
                } else {
                    for (auto& ringGroup : *config.MutableRingGroups()) {
                        ringGroup.ClearRingGroupActorIdOffset();
                    }
                }
            };
            clearActorIdOffsets(ss);
            clearActorIdOffsets(targetSS);
            TIntrusivePtr<TStateStorageInfo> newSSInfo;
            TIntrusivePtr<TStateStorageInfo> oldSSInfo;
            oldSSInfo = (*buildFunc)(ss);
            newSSInfo = (*buildFunc)(targetSS);
            if (oldSSInfo->RingGroups == newSSInfo->RingGroups) {
                 YDB_LOG_DEBUG("NeedReconfig clear config",
                     {"marker", "NW104"},
                     {"currentConfig", ss},
                     {"targetConfig", targetSS},
                     {"oldSSInfo", oldSSInfo->ToString()},
                     {"newSSInfo", newSSInfo->ToString()});
                return noReconfig();
            }

            if (oldSSInfo->RingGroups.size() != newSSInfo->RingGroups.size()) {
                return ReconfigType::FULL;
            }

            bool hasBadNodes = false;
            for (ui32 ringGroupIdx : xrange(oldSSInfo->RingGroups.size())) {
                auto& oldRg = oldSSInfo->RingGroups[ringGroupIdx];
                auto& newRg = newSSInfo->RingGroups[ringGroupIdx];
                if (!oldRg.SameSelectionParameters(newRg)) {
                    return ReconfigType::FULL;
                }
                for (ui32 j : xrange(oldRg.Rings.size())) {
                    auto& oldRing = oldRg.Rings[j];
                    auto& newRing = newRg.Rings[j];
                    if (oldRing.IsDisabled != newRing.IsDisabled
                        || oldRing.UseRingSpecificNodeSelection != newRing.UseRingSpecificNodeSelection
                        || oldRing.Replicas.size() != newRing.Replicas.size()) {
                        return ReconfigType::FULL;
                    }
                    for (auto& actorId : oldRing.Replicas) {
                        if (!Self->SelfHealNodesState.contains(actorId.NodeId()) || Self->SelfHealNodesState.at(actorId.NodeId()) > 0) {
                            hasBadNodes = true;
                        }
                    }
                }
            }
            if (!hasBadNodes && !pileupReplicas) {
                return noReconfig(); // Current config is optimal and all nodes are good
            }

            // Check can be node replacement applyed; the replacements of this subsystem only decide how it changes
            std::unordered_map<ui32, std::tuple<ui32, ui32, ui32>> localNodesToReplace;
            for (ui32 ringGroupIdx : xrange(oldSSInfo->RingGroups.size())) {
                auto& oldRg = oldSSInfo->RingGroups[ringGroupIdx];
                auto& newRg = newSSInfo->RingGroups[ringGroupIdx];

                // Find not changed rings and place them on previous position
                auto equalRingsByNodes = [](auto& ring1, auto& ring2) {
                    if (ring1.Replicas.size() != ring2.Replicas.size()) {
                        return false;
                    }
                    for(ui32 replicaPos : xrange(ring1.Replicas.size())) {
                        if (ring1.Replicas[replicaPos].NodeId() != ring2.Replicas[replicaPos].NodeId()) {
                            return false;
                        }
                    }
                    return true;
                };
                for (ui32 oldRingIdx : xrange(oldRg.Rings.size())) {
                    for (ui32 newRingIdx : xrange(newRg.Rings.size())) {
                        if (newRingIdx != oldRingIdx && equalRingsByNodes(oldRg.Rings[oldRingIdx], newRg.Rings[newRingIdx])) {
                            std::swap(newRg.Rings[newRingIdx], newRg.Rings[oldRingIdx]);
                            break;
                        }
                    }
                }
                for (ui32 ringIdx : xrange(oldRg.Rings.size())) {
                    auto& oldRing = oldRg.Rings[ringIdx];
                    auto& newRing = newRg.Rings[ringIdx];
                    if (oldRing == newRing) {
                        continue;
                    }
                    // Place replicas in ring on previous position
                    for (ui32 oldReplicaPos : xrange(oldRing.Replicas.size())) {
                        for (ui32 newReplicaPos : xrange(newRing.Replicas.size())) {
                            if (newReplicaPos != oldReplicaPos && oldRing.Replicas[oldReplicaPos].NodeId() == newRing.Replicas[newReplicaPos].NodeId()) {
                                std::swap(newRing.Replicas[newReplicaPos], newRing.Replicas[oldReplicaPos]);
                                break;
                            }
                        }
                    }

                    for (ui32 k : xrange(oldRing.Replicas.size())) {
                        auto oldRep = oldRing.Replicas[k].NodeId();
                        auto newRep = newRing.Replicas[k].NodeId();
                        if (oldRep == newRep) {
                            continue;
                        }
                        std::tuple<ui32, ui32, ui32> placement{ ringGroupIdx, ringIdx, newRep };
                        if (auto it = localNodesToReplace.find(oldRep); it != localNodesToReplace.end() && it->second != placement) {
                            return ReconfigType::FULL;
                        }
                        localNodesToReplace[oldRep] = placement;
                    }
                }
            }
            if (localNodesToReplace.empty()) {
                return noReconfig(); // the rings only got reordered
            }
            // all the subsystems replacing a node have to replace it the same way
            for (const auto& [oldRep, placement] : localNodesToReplace) {
                if (auto it = nodesToReplace.find(oldRep); it != nodesToReplace.end() && it->second != placement) {
                    return ReconfigType::FULL;
                }
                nodesToReplace[oldRep] = placement;
            }
            if (localNodesToReplace.size() == 1) {
                auto placement = localNodesToReplace.begin();
                auto oldRg = oldSSInfo->RingGroups[std::get<0>(placement->second)];
                // the rings unavailable while the node is replaced: the ring of the node itself, as its first step
                // disables it, and the disabled rings, as well as rings with nodes not known to be good
                std::unordered_set<ui32> badRings;
                for (ui32 ringIdx : xrange(oldRg.Rings.size())) {
                    auto& oldRing = oldRg.Rings[ringIdx];
                    if (oldRing.IsDisabled) {
                        badRings.insert(ringIdx);
                    }
                    for (auto& rep : oldRing.Replicas) {
                        auto oldRep = rep.NodeId();
                        const auto it = Self->SelfHealNodesState.find(oldRep);
                        if (oldRep == placement->first || it == Self->SelfHealNodesState.end() || it->second) {
                            badRings.insert(ringIdx);
                        }
                    }
                }
                ui32 majority = oldRg.NToSelect / 2 + 1;
                return badRings.size() <= oldRg.NToSelect - majority ? ReconfigType::ONE_NODE : ReconfigType::FULL;
            }
            return ReconfigType::FULL;
        };
        #define NEED_RECONFIG(NAME) needReconfig( \
            selfManagement.GetAutomatic##NAME##Management(), \
            &NKikimrBlobStorage::TStateStorageConfig::Clear##NAME##Config, \
            &NKikimrBlobStorage::TStateStorageConfig::Mutable##NAME##Config, &NKikimr::Build##NAME##Info)
        auto needReconfigSS = NEED_RECONFIG(StateStorage);
        auto needReconfigSSB = NEED_RECONFIG(StateStorageBoard);
        auto needReconfigSB = NEED_RECONFIG(SchemeBoard);
        #undef NEED_RECONFIG

        const auto& op = std::get<TInvokeExternalOperation>(Query);
        const bool waitForCompletion = op.Command.GetSelfHealNodesStateUpdate().GetWaitForCompletion();
        if (needReconfigSS == ReconfigType::NONE && needReconfigSSB == ReconfigType::NONE && needReconfigSB == ReconfigType::NONE) {
            if (waitForCompletion) {
                return Finish(TResult::OK, std::nullopt, [](auto* record) {
                    record->SetSelfHealCompleted(true);
                });
            }
            throw TExError() << "Current configuration is recommended. Nothing to self-heal.";
        }
        if (nodesToReplace.size() == 1 && needReconfigSS != ReconfigType::FULL && needReconfigSSB != ReconfigType::FULL && needReconfigSB != ReconfigType::FULL) {
            YDB_LOG_DEBUG("Need to reconfig one node",
                {"marker", "NW100"},
                {"first", nodesToReplace.begin()->first},
                {"toNode", std::get<2>(nodesToReplace.begin()->second)},
                {"currentConfig", currentConfig},
                {"targetConfig", targetConfig});
            Self->StateStorageSelfHealActor = RegisterWithSameMailbox(new TStateStorageReassignNodeSelfhealActor(op.Sender, op.Cookie
                , TDuration::Seconds(waitForConfigStep), nodesToReplace.begin()->first, std::get<2>(nodesToReplace.begin()->second)
                , needReconfigSS == ReconfigType::ONE_NODE, needReconfigSSB == ReconfigType::ONE_NODE, needReconfigSB == ReconfigType::ONE_NODE, waitForCompletion));
            return Finish(TResult::OK, std::nullopt, {}, !waitForCompletion);
        }

        AdjustRingGroupActorIdOffsetInRecommendedStateStorageConfig(&targetConfig);

        // A lost root may have left both old and new groups readable. Keep one
        // readable version per pile before introducing a fresh target, otherwise
        // restarting the protocol would create a third version. Retire the other
        // versions through WriteOnly first, keeping the healthier readable group.
        bool prepareCurrentConfig = false;
        auto prepareReadableGroups = [&](auto *cfg, const auto& target) {
            if (!target.RingGroupsSize()) {
                return; // Automatic management is disabled for this subsystem.
            }
            if (!cfg->RingGroupsSize()) {
                return;
            }
            const auto current = cfg->GetRingGroups();
            std::unordered_map<ui32, ui32> selected;
            for (ui32 i : xrange(current.size())) {
                const auto& group = current.Get(i);
                if (group.GetWriteOnly() || selected.contains(group.GetBridgePileId())) {
                    continue;
                }
                const auto source = ChooseStateStorageSelfHealSource(*cfg, group.GetBridgePileId(), Self->SelfHealNodesState);
                if (!source) {
                    throw TExError() << "Node states are not ready for choosing a readable State Storage group";
                }
                selected.emplace(group.GetBridgePileId(), *source);
            }
            std::vector<ui32> readable;
            for (const auto& [pileId, index] : selected) {
                readable.push_back(index);
            }
            std::ranges::sort(readable, [&](ui32 x, ui32 y) {
                return current.Get(x).GetBridgePileId() < current.Get(y).GetBridgePileId();
            });
            cfg->ClearRingGroups();
            for (ui32 i : readable) {
                cfg->AddRingGroups()->CopyFrom(current.Get(i));
            }
            for (ui32 i : xrange(current.size())) {
                const auto& group = current.Get(i);
                if (const auto it = selected.find(group.GetBridgePileId()); it != selected.end() && it->second != i) {
                    auto *obsolete = cfg->AddRingGroups();
                    obsolete->CopyFrom(group);
                    obsolete->SetWriteOnly(true);
                    prepareCurrentConfig = true;
                }
            }
        };
        prepareReadableGroups(currentConfig.MutableStateStorageConfig(), targetConfig.GetStateStorageConfig());
        prepareReadableGroups(currentConfig.MutableStateStorageBoardConfig(), targetConfig.GetStateStorageBoardConfig());
        prepareReadableGroups(currentConfig.MutableSchemeBoardConfig(), targetConfig.GetSchemeBoardConfig());

        YDB_LOG_DEBUG("Need to reconfig, starting StateStorageSelfHealActor",
            {"marker", "NW101"},
            {"currentConfig", currentConfig},
            {"targetConfig", targetConfig});

        Self->StateStorageSelfHealActor = RegisterWithSameMailbox(new TStateStorageSelfhealActor(op.Sender, op.Cookie,
            TDuration::Seconds(waitForConfigStep), std::move(currentConfig), std::move(targetConfig), prepareCurrentConfig, waitForCompletion));
        Finish(TResult::OK, std::nullopt, {}, !waitForCompletion);
    }

    void TInvokeRequestHandlerActor::FilterStateStorageSelfHealStep(TQuery& command) const {
        const auto& allowed = Self->StateStorageSelfHealPermissions;
        if (command.HasReconfigStateStorage()) {
            auto& step = *command.MutableReconfigStateStorage();
            if (!allowed.StateStorage) {
                step.ClearStateStorageConfig();
            }
            if (!allowed.StateStorageBoard) {
                step.ClearStateStorageBoardConfig();
            }
            if (!allowed.SchemeBoard) {
                step.ClearSchemeBoardConfig();
            }
            if (step.HasStateStorageConfig() || step.HasStateStorageBoardConfig() || step.HasSchemeBoardConfig()) {
                return;
            }
        } else {
            Y_ABORT_UNLESS(command.HasReassignStateStorageNode());
            auto& step = *command.MutableReassignStateStorageNode();
            step.SetStateStorage(step.GetStateStorage() && allowed.StateStorage);
            step.SetStateStorageBoard(step.GetStateStorageBoard() && allowed.StateStorageBoard);
            step.SetSchemeBoard(step.GetSchemeBoard() && allowed.SchemeBoard);
            if (step.GetStateStorage() || step.GetStateStorageBoard() || step.GetSchemeBoard()) {
                return;
            }
        }
        throw TExRace() << "Current policy requires a fresh State Storage self-heal plan for all subsystems in this step";
    }

    void TInvokeRequestHandlerActor::ReconfigStateStorage(const NKikimrBlobStorage::TStateStorageConfig& cmd) {
        RunCommonChecks();

        YDB_LOG_DEBUG("TInvokeRequestHandlerActor::ReconfigStateStorage",
            {"marker", "NW67"},
            {"stateStorageConfig", cmd});

        NKikimrBlobStorage::TStorageConfig config = *Self->StorageConfig;
        if (!cmd.HasStateStorageConfig() && !cmd.HasStateStorageBoardConfig() && !cmd.HasSchemeBoardConfig()) {
            throw TExError() << "New configuration is not defined";
        }
        auto process = [&](const char *name, auto hasFunc, auto func, auto configHasFunc, auto configMutableFunc) {
            if (!(cmd.*hasFunc)()) {
                return;
            }
            if (!(config.*configHasFunc)()) {
                throw TExError() << name << " configuration is not filled in";
            }
            const auto &newSSConfig = (cmd.*func)();

            if (newSSConfig.HasRing()) {
                throw TExError() << "New " << name << " configuration Ring option is not allowed, use RingGroups";
            }
            const auto error = NKikimr::NConfig::ValidateStateStorageConfig(name, *(config.*configMutableFunc)(), newSSConfig);
            if(!error.empty()) {
                throw TExError() << error;
            }

            auto* ssConfig = (config.*configMutableFunc)();
            if (newSSConfig.RingGroupsSize() == 1 && !config.HasClusterState()) {
                // single ring group is stored in legacy form for compatibility, but bridged config requires RingGroups
                ssConfig->MutableRing()->CopyFrom(newSSConfig.GetRingGroups(0));
                ssConfig->ClearRingGroups();
            } else {
                ssConfig->CopyFrom(newSSConfig);
            }
        };

#define PROCESS(NAME) \
        process(#NAME, \
                &NKikimrBlobStorage::TStateStorageConfig::Has##NAME##Config, \
                &NKikimrBlobStorage::TStateStorageConfig::Get##NAME##Config, \
                &NKikimrBlobStorage::TStorageConfig::Has##NAME##Config, \
                &NKikimrBlobStorage::TStorageConfig::Mutable##NAME##Config);
        PROCESS(StateStorage)
        PROCESS(StateStorageBoard)
        PROCESS(SchemeBoard)

        StartProposition(&config);
    }

    void TInvokeRequestHandlerActor::ReassignStateStorageNode(const TQuery::TReassignStateStorageNode& cmd) {
        RunCommonChecks();

        NKikimrBlobStorage::TStorageConfig config = *Self->StorageConfig;

        YDB_LOG_DEBUG("TInvokeRequestHandlerActor::ReassignStateStorageNode",
            {"marker", "NW67"},
            {"config", config});
        auto process = [&](const char *name, auto hasFunc, auto mutableFunc) {
            if (!(config.*hasFunc)()) {
                throw TExError() << name << " configuration is not filled in";
            }

            bool found = false;
            auto processRing = [&](auto* ring) {
                if (ring->RingSize() && ring->NodeSize()) {
                    throw TExError() << name << " incorrect configuration: both Ring and Node fields are set";
                }

                if (ring->NodeSize() && cmd.GetDisableRing()) {
                    std::optional<int> nodeIndex;
                    for (size_t i = 0; i < ring->NodeSize(); ++i) {
                        if (ring->GetNode(i) == cmd.GetFrom()) {
                            if (found || nodeIndex) {
                                throw TExError() << name << " ambiguous From node";
                            }
                            nodeIndex = i;
                        }
                    }
                    if (nodeIndex) {
                        if (ring->GetRingGroupActorIdOffset()) {
                            throw TExError() << name
                                << " flat Node configuration with RingGroupActorIdOffset requires full migration";
                        }
                        const auto nodes = ring->GetNode();
                        ring->ClearNode();
                        ring->ClearIsDisabled();
                        for (int i = 0; i < nodes.size(); ++i) {
                            auto *nestedRing = ring->AddRing();
                            nestedRing->AddNode(nodes[i]);
                            nestedRing->SetUseSingleNodeActorId(true);
                            if (i == *nodeIndex) {
                                nestedRing->SetIsDisabled(true);
                            }
                        }
                        found = true;
                    }
                    return;
                }

                const size_t numItems = Max(ring->RingSize(), ring->NodeSize());

                auto replace = [&](auto *ring, size_t i) {
                    if (ring->GetNode(i) == cmd.GetFrom()) {
                        if (found) {
                            throw TExError() << name << " ambiguous From node";
                        } else {
                            found = true;
                            if (!cmd.GetDisableRing()) {
                                ring->MutableNode()->Set(i, cmd.GetTo());
                                ring->ClearIsDisabled();
                            } else {
                                ring->SetIsDisabled(true);
                            }
                        }
                    }
                };

                for (size_t i = 0; i < numItems; ++i) {
                    if (ring->RingSize()) {
                        const auto& r = ring->GetRing(i);
                        if (r.RingSize()) {
                            throw TExError() << name << " incorrect configuration: Ring is way too nested";
                        }
                        const size_t numNodes = r.NodeSize();
                        for (size_t k = 0; k < numNodes; ++k) {
                            if (r.GetNode(k) == cmd.GetFrom()) {
                                replace(ring->MutableRing(i), k);
                            }
                        }
                    } else {
                        if (ring->GetNode(i) == cmd.GetFrom()) {
                            replace(ring, i);
                        }
                    }
                }

            };
            auto *m = (config.*mutableFunc)();
            const auto oldConfig = *m;

            if (m->RingGroupsSize() && m->HasRing()) {
                throw TExError() << name << " incorrect configuration: both Ring and RingGroups fields are set";
            }
            for (size_t i = 0; i < m->RingGroupsSize(); i++) {
                auto *ring = m->MutableRingGroups(i);
                processRing(ring);
            }
            if (m->HasRing()) {
                processRing(m->MutableRing());
            }
            if (!found) {
                throw TExError() << name << " From node not found";
            }
            if (const auto error = NKikimr::NConfig::ValidateStateStorageConfig(name, oldConfig, *m, true)) {
                throw TExError() << error;
            }
        };

#define F(NAME) \
        if (cmd.Get##NAME()) { \
            process(#NAME, &NKikimrBlobStorage::TStorageConfig::Has##NAME##Config, \
                &NKikimrBlobStorage::TStorageConfig::Mutable##NAME##Config); \
        }
        F(StateStorage)
        F(StateStorageBoard)
        F(SchemeBoard)
#undef F
        YDB_LOG_DEBUG("TInvokeRequestHandlerActor::ReassignStateStorageNode new config",
            {"marker", "NW67"},
            {"config", config});
        StartProposition(&config);
    }

} // NKikimr::NStorage
