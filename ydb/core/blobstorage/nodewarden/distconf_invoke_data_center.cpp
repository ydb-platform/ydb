#include "distconf_invoke.h"
#include "distconf_quorum.h"

#include <ydb/core/blobstorage/base/data_center_states.h>

namespace NKikimr::NStorage {

    using TInvokeRequestHandlerActor = TDistributedConfigKeeper::TInvokeRequestHandlerActor;

    namespace {
        using TStorageConfig = NKikimrBlobStorage::TStorageConfig;
        using TState = NKikimrBlobStorage::TDataCenterState;
        using TChange = NKikimrBlobStorage::TEvNodeConfigInvokeOnRoot::TChangeDataCenterState;

        struct TDataCenterChange {
            TStorageConfig Next;
            THashSet<TString> ActiveDataCenters;
            bool Changed = false;
        };

        THashSet<TString> GetStaticDataCenters(const TStorageConfig& base, const TChange& command) {
            Y_ENSURE(base.GetGeneration() && base.GetSelfManagementConfig().GetEnabled() && !base.HasClusterState(),
                "Data center changes require an initialized non-bridged distconf cluster");
            const auto& groups = base.GetBlobStorageConfig().GetServiceSet().GetGroups();
            Y_ENSURE(!groups.empty() && std::ranges::all_of(groups, IsOrdinaryMirror3dcGroup),
                "Data center changes require ordinary mirror-3-dc static groups");

            THashSet<TString> dataCenters;
            for (const auto& node : base.GetAllNodes()) {
                const TString& dc = node.GetLocation().GetDataCenter();
                Y_ENSURE(!dc.empty(), "Missing data center for node " << node.GetNodeId());
                dataCenters.insert(dc);
            }
            Y_ENSURE(dataCenters.size() == 3, "DC failover requires exactly three named data centers for static nodes");
            Y_ENSURE(dataCenters.contains(command.GetName()), "Unknown data center: " << command.GetName());
            return dataCenters;
        }

        TDataCenterChange MakeDataCenterChange(const TStorageConfig& base, const TChange& command) {
            THashSet<TString> active = GetStaticDataCenters(base, command);
            std::expected<TDataCenterStates, TString> previous = ParseDataCenterStates(base.GetDataCenterStates());
            Y_ENSURE(previous, previous.error());
            TDataCenterStates states = *previous;
            for (const auto& [dc, state] : states) {
                if (state == TState::EXCLUDED) {
                    active.erase(dc);
                }
            }

            if (command.GetFailed()) {
                states[command.GetName()] = TState::EXCLUDED;
                active.erase(command.GetName());
            } else if (active.insert(command.GetName()).second) {
                states.erase(command.GetName());
            }
            Y_ENSURE(!active.empty(), "Cannot exclude the last data center");

            TDataCenterChange change{.Next = base, .ActiveDataCenters = std::move(active)};
            change.Changed = ApplyStaticDataCenterStates(&change.Next, *previous, states);
            return change;
        }
    }

    bool TInvokeRequestHandlerActor::CanPrioritizeDataCenterChange(const TChange& command) const {
        if (!command.HasFailed() || !Self->SelfManagementEnabled || Self->IsBridged() || !Self->StorageConfig) {
            return false;
        }
        try {
            // Earlier requests can change the realm roles before this one reaches the front.
            GetStaticDataCenters(*Self->StorageConfig, command);
            return true;
        } catch (const yexception&) {
            return false;
        }
    }

    void TInvokeRequestHandlerActor::CheckDataCenterCapabilities(const TEvGather::TCollectConfigs& collected,
            const TChange& command, const TStorageConfig& next, const THashSet<TString>& activeDataCenters) const {
        THashSet<TNodeIdentifier> capable;
        for (const auto& item : collected.GetNodes()) {
            if (!item.GetSupportsDataCenterQuorum() && item.NodeIdsSize()) {
                throw TExError() << "Upgrade the connected static nodes before changing the data center quorum";
            }
            for (const auto& node : item.GetNodeIds()) {
                capable.emplace(node);
            }
        }
        for (const auto& node : Self->GetConnectedNodes()) {
            if (!capable.contains(node)) {
                throw TExRace() << "Data center capability collection did not cover the connected nodes";
            }
        }
        for (const auto& node : next.GetAllNodes()) {
            if (!command.GetFailed() && node.GetLocation().GetDataCenter() == command.GetName()
                    && !capable.contains(TNodeIdentifier(node))) {
                throw TExNoQuorum() << "Data center capability was not confirmed for returning node " << node.GetNodeId();
            }
        }
        THashMap<TString, std::pair<ui32, ui32>> drivesByDc;
        EnumerateConfigDrives(next, 0, [&](const auto& node, const auto&) {
            const TString& dc = node.GetLocation().GetDataCenter();
            if (activeDataCenters.contains(dc)) {
                auto& [supported, total] = drivesByDc[dc];
                supported += capable.contains(TNodeIdentifier(node));
                ++total;
            }
        });
        for (const auto& [dc, counts] : drivesByDc) {
            if (counts.first <= counts.second / 2) {
                throw TExNoQuorum() << "Data center quorum support was not confirmed by enough drives in " << dc;
            }
        }
        std::vector<TNodeIdentifier> nodes(capable.begin(), capable.end());
        if (!HasNodeQuorum(next, nodes, {}, *Self->Cfg, nullptr, true)) {
            throw TExNoQuorum() << "The nodes reporting data center quorum support do not cover the new quorum";
        }
    }

    void TInvokeRequestHandlerActor::CheckDataCenterGroups(const TStorageConfig& base,
            const TStorageConfig& next, std::function<void()> onReady) {
        // ApplyStaticDataCenterStates changes groups in place. Query the old
        // generation, using the destination layout for the durability quorum.
        auto& check = DataCenterCheck.emplace();
        const auto& groups = base.GetBlobStorageConfig().GetServiceSet().GetGroups();
        const auto& targets = next.GetBlobStorageConfig().GetServiceSet().GetGroups();
        if (groups.size() != targets.size()) {
            throw TExError() << "Static group count changed from " << groups.size() << " to " << targets.size();
        }
        for (int i = 0; i < groups.size(); ++i) {
            const auto& group = groups[i];
            const auto& target = targets[i];
            if (group.GetGroupID() != target.GetGroupID()) {
                throw TExError() << "Expected static group " << group.GetGroupID() << " at index " << i
                    << ", got " << target.GetGroupID();
            }
            if (group.GetGroupGeneration() == target.GetGroupGeneration()) {
                continue;
            }
            auto info = TBlobStorageGroupInfo::Parse(group, nullptr, nullptr);
            auto destination = TBlobStorageGroupInfo::Parse(target, nullptr, nullptr);
            check.Groups.emplace(group.GetGroupID(), TDataCenterCheck::TGroup{info, destination, &destination->GetTopology()});
        }
        check.Deadline = TActivationContext::Monotonic() + TDuration::Seconds(30);
        check.OnReady = [this, generation = Self->ConfigRecoveryGeneration, current = TStorageConfigMeta(*Self->StorageConfig),
                onReady = std::move(onReady)] {
            if (generation != Self->ConfigRecoveryGeneration || !Self->StorageConfig
                    || current != TStorageConfigMeta(*Self->StorageConfig)) {
                throw TExRace() << "Configuration changed during data center recovery";
            }
            onReady();
        };
        PollDataCenterGroups();
    }

    void TInvokeRequestHandlerActor::PollDataCenterGroups() {
        if (!DataCenterCheck) {
            return;
        }
        auto& check = *DataCenterCheck;
        if (check.Groups.empty()) {
            auto ready = std::move(check.OnReady);
            DataCenterCheck.reset();
            return ready();
        }
        if (TActivationContext::Monotonic() >= check.Deadline) {
            throw TExNoQuorum() << "Static groups did not confirm durability for the requested data center state";
        }
        // Never accumulate votes across polls, including for groups which were
        // already ready while a different group was still catching up.
        check.Queries.clear();
        check.Remaining = check.Groups.size();
        for (auto& [id, group] : check.Groups) {
            group.Ready = false;
            group.Confirmed = &group.Target->GetTopology();
            for (const auto& disk : group.Current->GetVDisks()) {
                const auto vdisk = group.Current->GetVDiskId(disk.OrderNumber);
                if (NGroupSyncer::IsTransitionVoter(group.Target->GetMirror3dcState().State,
                        group.Target->GetFailRealmState(vdisk.FailRealm))) {
                    check.Queries.emplace(++check.Cookie, vdisk);
                    Send(group.Current->GetActorId(disk.OrderNumber), new TEvBlobStorage::TEvVStatus(vdisk), 0, check.Cookie);
                }
            }
        }
        TActivationContext::Schedule(TDuration::Seconds(5), IEventHandle::Create(TEvents::TSystem::Wakeup, 0,
            SelfId(), {}, nullptr, DataCenterPollCookie));
    }

    void TInvokeRequestHandlerActor::HandleDataCenterStatus(TEvBlobStorage::TEvVStatusResult::TPtr ev) {
        auto& check = *DataCenterCheck;
        const auto it = check.Queries.find(ev->Cookie);
        if (it == check.Queries.end()) {
            return;
        }
        const TVDiskID disk = it->second;
        check.Queries.erase(it);
        auto& group = check.Groups.at(disk.GroupID.GetRawId());
        if (group.Ready || ev->Sender.NodeId() != group.Current->GetActorId(disk).NodeId()
                || !NGroupSyncer::ConfirmsTransition(ev->Get()->Record, disk)) {
            return;
        }
        group.Confirmed |= TBlobStorageGroupInfo::TGroupVDisks(&group.Target->GetTopology(), TVDiskIdShort(disk));
        group.Ready = group.Target->CheckQuorumForConfiguredGroup(group.Confirmed);
        if (group.Ready && !--check.Remaining) {
            auto ready = std::move(check.OnReady);
            DataCenterCheck.reset();
            ready();
        }
    }

    void TInvokeRequestHandlerActor::ChangeDataCenterState(const TQuery::TChangeDataCenterState& command) {
        RunCommonChecks(/*requireScepter=*/false);
        if (command.GetName().empty() || !command.HasFailed()) {
            throw TExError() << "Data center name and operational status are required";
        }
        if (!Self->SelfManagementEnabled || Self->IsBridged()) {
            throw TExError() << "Changing data center state requires non-bridged distconf self-management";
        }

        TEvScatter task;
        task.MutableCollectConfigs();
        ui64 recoveryGeneration = Self->ConfigRecoveryGeneration;
        IssueScatterTask(std::move(task), [this, command, recoveryGeneration](TEvGather *res) {
            if (recoveryGeneration != Self->ConfigRecoveryGeneration) {
                throw TExRace() << "Configuration changed during data center recovery";
            }
            if (!res->HasCollectConfigs() || res->GetCollectConfigs().GetMetadataOnly()) {
                throw TExError() << "Configuration bodies are required for data center recovery";
            }
            TEvGather::TCollectConfigs *collected = res->MutableCollectConfigs();
            // The local config may predate the first exclusion.
            const TStorageConfig *base = Self->StorageConfig.get();
            THashSet<const TStorageConfig*> verifiedCommittedConfigs;
            for (const auto& item : collected->GetCommittedConfigs()) {
                const TStorageConfig& config = item.GetConfig();
                if (!item.DisksSize() || !config.GetGeneration()) {
                    continue;
                }
                if (!Self->ObserveConfigGeneration(config) || config.GetSelfAssemblyUUID() != base->GetSelfAssemblyUUID()) {
                    throw TExNoQuorum() << "Inconsistent data center configuration evidence";
                }
                verifiedCommittedConfigs.insert(&config);
                if (config.GetGeneration() > base->GetGeneration()) {
                    base = &config;
                } else if (config.GetGeneration() == base->GetGeneration() && config.GetFingerprint() != base->GetFingerprint()) {
                    throw TExNoQuorum() << "Conflicting committed data center configurations";
                }
            }
            TDataCenterChange change;
            try {
                change = MakeDataCenterChange(*base, command);
            } catch (const yexception& ex) {
                throw TExError() << ex.what();
            }

            EDataCenterTransition transition = ClassifyDataCenterTransition(*base, change.Next);
            if (transition == EDataCenterTransition::Invalid) {
                throw TExError() << "Invalid data center transition";
            }
            bool emergency = transition == EDataCenterTransition::ToSingle;
            if (!Self->Scepter && !emergency && change.Changed) {
                throw TExNoQuorum() << "No working root or previously prepared two-data-center configuration";
            }
            TProcessCollectConfigsResult result = Self->ProcessCollectConfigs(collected, std::nullopt, true, false,
                emergency ? &change.Next : base, /*bridgeFailover=*/false, &verifiedCommittedConfigs);
            if (result.ErrorReason || result.IsDistconfDisabledQuorum || !result.RecoveredConfig) {
                throw TExNoQuorum() << result.ErrorReason.value_or("No recoverable data center configuration");
            }
            if (result.RequiresRecoveryProposition && Self->Scepter) {
                return StartRecoveryProposition(result);
            }
            if (result.RequiresRecoveryProposition) {
                const TStorageConfig& pending = *result.ConfigToPropose;
                if (!emergency || pending.GetGeneration() <= base->GetGeneration() ||
                        TStorageConfigMeta(pending.GetPrevConfig()) != TStorageConfigMeta(*base)) {
                    throw TExNoQuorum() << "Cannot complete an unrelated proposal on the surviving quorum";
                }
                change.Next.SetGeneration(pending.GetGeneration());
                if (std::optional<TString> error = Self->PrepareProposition(change.Next, *base)) {
                    throw TExError() << *error;
                }
                if (change.Next.GetFingerprint() != pending.GetFingerprint()) {
                    throw TExNoQuorum() << "The outstanding proposal does not match the requested data center failover";
                }
                ProposedStorageConfig = std::move(*result.ConfigToPropose);
                return CheckDataCenterGroups(*base, ProposedStorageConfig, [this, savedBase = *base]() mutable {
                    PropositionMode = EPropositionMode::ResumeDataCenterFailover;
                    StartPropositionImpl(&ProposedStorageConfig, /*mindPrev=*/false, &savedBase, false);
                });
            }
            const TStorageConfig& recovered = *result.RecoveredConfig;
            if (recovered.GetGeneration() < base->GetGeneration() || (recovered.GetGeneration() == base->GetGeneration()
                    && recovered.GetFingerprint() != base->GetFingerprint())) {
                throw TExNoQuorum() << "The latest data center configuration was not recovered";
            }
            if (std::optional<TString> error = ValidateConfig(recovered)) {
                throw TExError() << *error;
            }
            if (TStorageConfigMeta(recovered) != TStorageConfigMeta(*Self->StorageConfig)) {
                InvokeOtherActor(*Self, &TDistributedConfigKeeper::ApplyCommittedStorageConfig, recovered);
                return ChangeDataCenterState(command);
            }
            Self->ConfigRecoveryRequired = false;
            if (!change.Changed) {
                return StartCommitConfirmation(&recovered);
            }
            if (!emergency) {
                CheckDataCenterCapabilities(*collected, command, change.Next, change.ActiveDataCenters);
            }
            ProposedStorageConfig = std::move(change.Next);
            CheckDataCenterGroups(recovered, ProposedStorageConfig, [this, emergency] {
                RunCommonChecks(/*requireScepter=*/!emergency);
                StartPropositionImpl(&ProposedStorageConfig, /*mindPrev=*/!emergency, nullptr, false);
            });
        });
    }

} // namespace NKikimr::NStorage
