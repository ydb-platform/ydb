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
            bool SingleSurvivor = false;
        };

        TDataCenterChange MakeDataCenterChange(const TStorageConfig& base, const TChange& command) {
            Y_ENSURE(base.GetGeneration() && base.GetSelfManagementConfig().GetEnabled() && !base.HasClusterState(),
                "Data center changes require an initialized non-bridged distconf cluster");
            const auto& groups = base.GetBlobStorageConfig().GetServiceSet().GetGroups();
            Y_ENSURE(!groups.empty() && std::ranges::all_of(groups, IsOrdinaryMirror3dcGroup),
                "Data center changes require ordinary mirror-3-dc static groups");

            const auto previous = ParseDataCenterStates(base.GetDataCenterStates());
            Y_ENSURE(previous, previous.error());
            auto states = *previous;
            TDataCenterChange change{.Next = base};
            auto& active = change.ActiveDataCenters;
            for (const auto& node : base.GetAllNodes()) {
                const auto& dc = node.GetLocation().GetDataCenter();
                Y_ENSURE(!dc.empty(), "Missing data center for node " << node.GetNodeId());
                active.insert(dc);
            }
            Y_ENSURE(active.size() == 3, "DC failover requires exactly three named data centers for static nodes");
            Y_ENSURE(active.contains(command.GetName()), "Unknown data center: " << command.GetName());
            for (const auto& [dc, state] : states) {
                if (state == TState::EXCLUDED) {
                    active.erase(dc);
                }
            }

            const auto before = active.size();
            if (command.GetFailed()) {
                states[command.GetName()] = TState::EXCLUDED;
                active.erase(command.GetName());
            } else if (active.insert(command.GetName()).second) {
                // Preserve an explicitly included DC when the requested state is already in effect.
                states.erase(command.GetName());
            }
            Y_ENSURE(!active.empty(), "Cannot exclude the last data center");

            change.SingleSurvivor = base.GetDataCenterQuorumEnabled() && before == 2 && active.size() == 1;
            const bool quorumEnabled = active.size() < 3 && (base.GetDataCenterQuorumEnabled() || command.GetFailed());
            change.Next.SetDataCenterQuorumEnabled(quorumEnabled);
            change.Changed = ApplyStaticDataCenterStates(&change.Next, *previous, states);
            change.Changed |= quorumEnabled != base.GetDataCenterQuorumEnabled();
            const ui64 replicaGroup = ExpectedSchemeBoardReplicaGroup(base, change.Next);
            Y_ENSURE(replicaGroup <= Max<ui32>(), "SchemeBoard replica group number exhausted");
            change.Next.SetSchemeBoardReplicaGroup(static_cast<ui32>(replicaGroup));
            return change;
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
        // Returning replicas must speak the current protocol before their DC rejoins the quorum.
        for (const auto& node : next.GetAllNodes()) {
            if (!command.GetFailed() && node.GetLocation().GetDataCenter() == command.GetName()
                    && !capable.contains(TNodeIdentifier(node))) {
                throw TExNoQuorum() << "Data center capability was not confirmed for returning node " << node.GetNodeId();
            }
        }
        THashMap<TString, std::pair<ui32, ui32>> drivesByDc;
        EnumerateConfigDrives(next, 0, [&](const auto& node, const auto&) {
            const auto& dc = node.GetLocation().GetDataCenter();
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

    void TInvokeRequestHandlerActor::ChangeDataCenterState(const TQuery::TChangeDataCenterState& command) {
        RunCommonChecks(/*requireScepter=*/false);
        if (command.GetName().empty() || !command.HasFailed()) {
            throw TExError() << "Data center name and operational status are required";
        }
        if (!Self->SelfManagementEnabled || Self->IsBridged()) {
            throw TExError() << "Changing data center state requires non-bridged distconf self-management";
        }
        // A voting cluster requires a prepared ballot from the original quorum, which a single survivor cannot obtain.
        if (Self->UsesConfigBallot(*Self->StorageConfig)) {
            throw TExError() << "Data center failover is not supported with configuration voting";
        }

        TEvScatter task;
        task.MutableCollectConfigs();
        const auto recoveryGeneration = Self->ConfigRecoveryGeneration;
        IssueScatterTask(std::move(task), [this, command, recoveryGeneration](TEvGather *res) {
            if (recoveryGeneration != Self->ConfigRecoveryGeneration) {
                throw TExRace() << "Configuration changed during data center recovery";
            }
            if (!res->HasCollectConfigs() || res->GetCollectConfigs().GetMetadataOnly()) {
                throw TExError() << "Configuration bodies are required for data center recovery";
            }
            auto *collected = res->MutableCollectConfigs();
            // A survivor can still be running a configuration from before the first DC was excluded.
            // Use the newest published layout to evaluate the collection, then let recovery decide the base.
            const auto *base = Self->StorageConfig.get();
            THashSet<const TStorageConfig*> verifiedCommittedConfigs;
            for (const auto& item : collected->GetCommittedConfigs()) {
                const auto& config = item.GetConfig();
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
            if (Self->UsesConfigBallot(*base)) {
                throw TExRace() << "Configuration voting was enabled during data center recovery";
            }
            TDataCenterChange change;
            try {
                change = MakeDataCenterChange(*base, command);
            } catch (const yexception& ex) {
                throw TExError() << ex.what();
            }

            const bool emergency = change.SingleSurvivor;
            if (!Self->Scepter && !emergency && change.Changed) {
                throw TExNoQuorum() << "No working root or previously prepared two-data-center configuration";
            }
            auto result = Self->ProcessCollectConfigs(collected, std::nullopt, true, false, emergency ? &change.Next : base,
                /*bridgeFailover=*/false, &verifiedCommittedConfigs);
            if (result.ErrorReason || result.IsDistconfDisabledQuorum || !result.RecoveredConfig) {
                throw TExNoQuorum() << result.ErrorReason.value_or("No recoverable data center configuration");
            }
            if (result.RequiresRecoveryProposition && Self->Scepter) {
                return StartRecoveryProposition(result);
            }
            if (result.RequiresRecoveryProposition) {
                const auto& pending = *result.ConfigToPropose;
                if (!emergency || pending.GetGeneration() <= base->GetGeneration() ||
                        TStorageConfigMeta(pending.GetPrevConfig()) != TStorageConfigMeta(*base)) {
                    throw TExNoQuorum() << "Cannot complete an unrelated proposal on the surviving quorum";
                }
                // A restart may leave the original failover on disk before its commit is published.
                // Recreate the command at that generation, including its compact parent and transition marker.
                change.Next.SetGeneration(pending.GetGeneration());
                if (auto error = Self->PrepareProposition(change.Next, *base, /*mindPrev=*/false)) {
                    throw TExError() << *error;
                }
                if (change.Next.GetFingerprint() != pending.GetFingerprint()) {
                    throw TExNoQuorum() << "The outstanding proposal does not match the requested data center failover";
                }
                PropositionMode = EPropositionMode::ResumeDataCenterFailover;
                return StartPropositionImpl(&*result.ConfigToPropose, /*mindPrev=*/false, base, false);
            }
            const auto& recovered = *result.RecoveredConfig;
            if (recovered.GetGeneration() < base->GetGeneration() || (recovered.GetGeneration() == base->GetGeneration()
                    && recovered.GetFingerprint() != base->GetFingerprint())) {
                throw TExNoQuorum() << "The latest data center configuration was not recovered";
            }
            if (auto error = ValidateConfig(recovered)) {
                throw TExError() << *error;
            }
            if (TStorageConfigMeta(recovered) != TStorageConfigMeta(*Self->StorageConfig)) {
                InvokeOtherActor(*Self, &TDistributedConfigKeeper::ApplyCommittedStorageConfig, recovered);
                return ChangeDataCenterState(command); // repeat the read against the recovered membership
            }
            Self->ConfigRecoveryRequired = false;
            if (!change.Changed) {
                return StartDataCenterReconciliation(recovered);
            }
            if ((!base->GetDataCenterQuorumEnabled() && change.Next.GetDataCenterQuorumEnabled()) || !command.GetFailed()) {
                CheckDataCenterCapabilities(*collected, command, change.Next, change.ActiveDataCenters);
            }
            if (!command.GetFailed() && recovered.HasDataCenterStates()) {
                ProposedStorageConfig = std::move(change.Next);
                DataCenterPreflight = true;
                return StartDataCenterReconciliation(recovered);
            }
            // Only 2 -> 1 can replace the previous quorum. Its survivors already participated in
            // every prepared two-DC write. Other transitions still require the previous layout.
            StartPropositionImpl(&change.Next, /*mindPrev=*/!emergency, nullptr, false);
        });
    }

} // namespace NKikimr::NStorage
