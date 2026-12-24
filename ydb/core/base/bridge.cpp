#include "bridge.h"
#include "blobstorage.h"
#include "tabletid.h"

#include <ydb/core/protos/blobstorage.pb.h>
#include <ydb/core/protos/blobstorage_base.pb.h>
#include <ydb/core/protos/blobstorage_distributed_config.pb.h>
#include <ydb/core/protos/config.pb.h>

#include <google/protobuf/util/message_differencer.h>
#include <util/generic/hash_set.h>
#include <util/string/builder.h>

namespace NKikimr {

    bool IsBridgeMode(const TActorContext &ctx) {
        return AppData(ctx)->BridgeModeEnabled;
    }

    const TBridgeInfo::TPile *TBridgeInfo::ResolvePile(const std::optional<TString>& pileName) const {
        if (!pileName) {
            return ImplicitPile;
        }
        for (const TPile& pile : Piles) {
            if (!pile.IsFreeSlot && pile.Name == *pileName) {
                return &pile;
            }
        }
        return nullptr;
    }

    namespace NBridge {

        bool IsSameClusterState(const NKikimrBridge::TClusterState& x, const NKikimrBridge::TClusterState& y) {
            // number of piles differs when the list of piles changes
            return x.PerPileStateSize() == y.PerPileStateSize()
                && std::ranges::equal(x.GetPerPileState(), y.GetPerPileState())
                && x.GetPrimaryPile() == y.GetPrimaryPile()
                && x.GetPromotedPile() == y.GetPromotedPile()
                && x.GetGeneration() == y.GetGeneration()
                && x.GetGuid() == y.GetGuid();
        }

        std::optional<size_t> ResolvePileIndex(const NKikimrConfig::TBridgeConfig& bridgeConfig,
                const std::optional<TString>& pileName) {
            if (!pileName) {
                return bridgeConfig.PilesSize() == 1 ? std::make_optional<size_t>(0) : std::nullopt;
            }
            const auto& piles = bridgeConfig.GetPiles();
            for (int i = 0; i < piles.size(); ++i) {
                if (piles.Get(i).GetName() == *pileName) {
                    return i;
                }
            }
            return std::nullopt;
        }

        std::optional<size_t> ResolveStartupPileIndex(const NKikimrConfig::TBridgeConfig& bridgeConfig,
                const std::optional<TString>& pileName, bool isDynamicNode) {
            if (const auto index = ResolvePileIndex(bridgeConfig, pileName)) {
                return index;
            } else if (!pileName && isDynamicNode && bridgeConfig.PilesSize()) {
                // the only pile of the cluster being converted takes the first slot of the registry, see
                // ConvertStorageConfigToBridge; its groups become inline piles in the same pile
                return GetInlinePileId().GetPileIndex();
            }
            return std::nullopt;
        }

        static void CopyPileSettings(NKikimrBridge::TPileRegistry::TPile *slot, const NKikimrConfig::TBridgeConfig::TPile& pile) {
            slot->SetType(pile.GetType());
            if (pile.HasBackup()) {
                if (!slot->HasBackup() || !google::protobuf::util::MessageDifferencer::Equals(slot->GetBackup(), pile.GetBackup())) {
                    slot->SetBackupConfigRevision(slot->GetBackupConfigRevision() + 1);
                }
                slot->MutableBackup()->CopyFrom(pile.GetBackup());
            } else {
                slot->ClearBackup();
                slot->ClearBackupConfigRevision();
                slot->ClearBackupDefinitionGeneration();
            }
        }

        NKikimrBridge::TPileRegistry MakePileNameRegistry(const NKikimrConfig::TBridgeConfig& bridgeConfig) {
            NKikimrBridge::TPileRegistry registry;
            for (const auto& pile : bridgeConfig.GetPiles()) {
                registry.AddPiles()->SetName(pile.GetName());
            }
            if (bridgeConfig.PilesSize() == 1) {
                TBridgePileId::FromPileIndex(0).CopyToProto(&registry,
                    &NKikimrBridge::TPileRegistry::SetImplicitPileId);
            }
            return registry;
        }

        NKikimrBridge::TPileRegistry MakeImpliedPileRegistry(const NKikimrConfig::TBridgeConfig& bridgeConfig) {
            auto registry = MakePileNameRegistry(bridgeConfig);
            for (int i = 0; i < bridgeConfig.GetPiles().size(); ++i) {
                CopyPileSettings(registry.MutablePiles(i), bridgeConfig.GetPiles(i));
            }
            return registry;
        }

        TBridgePileId ResolvePileId(const NKikimrBridge::TPileRegistry& registry, const std::optional<TString>& pileName) {
            if (!pileName) {
                return TBridgePileId::FromProto(&registry, &NKikimrBridge::TPileRegistry::GetImplicitPileId);
            }
            for (size_t i = 0; i < registry.PilesSize(); ++i) {
                if (const auto& pile = registry.GetPiles(i); pile.HasName() && pile.GetName() == *pileName) {
                    return TBridgePileId::FromPileIndex(i);
                }
            }
            return TBridgePileId();
        }

        NKikimrBridge::TPileRegistry AssignPileIds(const NKikimrBridge::TPileRegistry& registry,
                const NKikimrConfig::TBridgeConfig& bridgeConfig) {
            THashMap<TString, const NKikimrConfig::TBridgeConfig::TPile*> configured;
            for (const auto& pile : bridgeConfig.GetPiles()) {
                configured.emplace(pile.GetName(), &pile);
            }

            // settings of the registry other than the list of piles (like PileListChanged) are kept as they are
            NKikimrBridge::TPileRegistry res = registry;
            res.ClearPiles();
            res.ClearImplicitPileId();
            THashSet<TString> placed;
            for (const auto& pile : registry.GetPiles()) {
                auto *slot = res.AddPiles();
                if (auto it = configured.find(pile.GetName()); pile.HasName() && it != configured.end()) {
                    slot->CopyFrom(pile); // retain AddedGeneration
                    CopyPileSettings(slot, *it->second);
                    placed.insert(pile.GetName());
                }
            }

            size_t freeIndex = 0;
            for (const auto& pile : bridgeConfig.GetPiles()) {
                if (!placed.insert(pile.GetName()).second) {
                    continue; // this pile already has its slot
                }
                while (freeIndex < res.PilesSize() && res.GetPiles(freeIndex).HasName()) {
                    ++freeIndex;
                }
                auto *slot = freeIndex < res.PilesSize() ? res.MutablePiles(freeIndex) : res.AddPiles();
                slot->SetName(pile.GetName());
                CopyPileSettings(slot, pile);
            }

            while (res.PilesSize() && !res.GetPiles(res.PilesSize() - 1).HasName()) {
                res.MutablePiles()->RemoveLast();
            }

            // implicit pile keeps its slot as long as it remains in the config
            if (const auto implicitPileId = TBridgePileId::FromProto(&registry,
                    &NKikimrBridge::TPileRegistry::GetImplicitPileId);
                    implicitPileId && implicitPileId.GetPileIndex() < registry.PilesSize()) {
                const auto& pile = registry.GetPiles(implicitPileId.GetPileIndex());
                if (pile.HasName() && configured.contains(pile.GetName())) {
                    res.SetImplicitPileId(registry.GetImplicitPileId());
                }
            }

            return res;
        }

        std::optional<TString> ValidatePileRegistry(const NKikimrBridge::TPileRegistry& registry,
                const NKikimrBridge::TClusterState& clusterState) {
            if (registry.PilesSize() != clusterState.PerPileStateSize()) {
                return TStringBuilder() << "number of piles in PileRegistry (" << registry.PilesSize()
                    << ") doesn't match number of piles in ClusterState (" << clusterState.PerPileStateSize() << ')';
            }
            const auto implicitPileId = TBridgePileId::FromProto(&registry,
                &NKikimrBridge::TPileRegistry::GetImplicitPileId);
            if (implicitPileId && registry.PilesSize() <= implicitPileId.GetPileIndex()) {
                return "ImplicitPileId in PileRegistry is out of range";
            } else if (implicitPileId && clusterState.GetPerPileState(implicitPileId.GetPileIndex()) ==
                    NKikimrBridge::TClusterState::INACTIVE) {
                return "implicit pile is INACTIVE"; // nodes of implicit pile must be able to connect
            }
            const auto primary = TBridgePileId::FromProto(&clusterState, &NKikimrBridge::TClusterState::GetPrimaryPile);
            const auto promoted = TBridgePileId::FromProto(&clusterState, &NKikimrBridge::TClusterState::GetPromotedPile);
            THashSet<TString> names;
            for (size_t i = 0; i < registry.PilesSize(); ++i) {
                const auto& pile = registry.GetPiles(i);
                const auto pileId = TBridgePileId::FromPileIndex(i);
                const auto state = clusterState.GetPerPileState(i);
                if (pile.HasName()) {
                    if (!names.insert(pile.GetName()).second) {
                        return TStringBuilder() << "duplicate pile name in PileRegistry: '" << pile.GetName() << "'";
                    }
                } else if (i + 1 == registry.PilesSize()) {
                    return "PileRegistry ends with a free slot";
                } else if (pileId == primary || pileId == promoted || pileId == implicitPileId) {
                    return TStringBuilder() << "free slot of PileRegistry is the primary, promoted or implicit pile"
                        " PileIndex# " << i;
                } else if (state != NKikimrBridge::TClusterState::INACTIVE) {
                    return TStringBuilder() << "free slot of PileRegistry is in state "
                        << NKikimrBridge::TClusterState::EPileState_Name(state) << " PileIndex# " << i;
                }
            }
            return std::nullopt;
        }

        std::optional<TString> ApplyPileRegistryChange(const NKikimrBridge::TPileRegistry& current,
                const NKikimrBridge::TPileRegistry& next, NKikimrBridge::TClusterState *clusterState) {
            auto *states = clusterState->MutablePerPileState();
            if (current.PilesSize() != static_cast<size_t>(states->size())) {
                return "number of piles in PileRegistry doesn't match number of piles in ClusterState";
            }
            for (size_t i = 0; i < current.PilesSize(); ++i) {
                const auto& pile = current.GetPiles(i);
                if (i < next.PilesSize() && next.GetPiles(i).HasName() &&
                        next.GetPiles(i).GetName() == pile.GetName()) {
                    continue; // the pile keeps its slot
                } else if (pile.HasName() && states->Get(i) != NKikimrBridge::TClusterState::INACTIVE) {
                    return TStringBuilder() << "pile '" << pile.GetName() << "' in state "
                        << NKikimrBridge::TClusterState::EPileState_Name(states->Get(i))
                        << " can't be removed from BridgeConfig, only INACTIVE piles can";
                }
                states->Set(i, NKikimrBridge::TClusterState::INACTIVE); // pile is new to this slot, or slot is free
            }
            states->Resize(next.PilesSize(), NKikimrBridge::TClusterState::INACTIVE);
            return std::nullopt;
        }

        TBridgePileId GetInlinePileId() {
            return TBridgePileId::FromPileIndex(0);
        }

        void MakeInlinePileGroupState(NKikimrBridge::TGroupState *state, TGroupId groupId, ui32 generation,
                TBridgePileId bridgePileId) {
            state->Clear();
            auto *pile = AddGroupPile(state, bridgePileId); // index of the pile in the state is its pile id
            groupId.CopyToProto(pile, &NKikimrBridge::TGroupState::TPile::SetGroupId);
            pile->SetGroupGeneration(generation);
            pile->SetStage(NKikimrBridge::TGroupState::SYNCED);
        }

        void MakeInlinePile(NKikimrBlobStorage::TGroupInfo *group) {
            const auto groupId = TGroupId::FromProto(group, &NKikimrBlobStorage::TGroupInfo::GetGroupID);
            MakeInlinePileGroupState(group->MutableBridgeGroupState(), groupId, group->GetGroupGeneration());
            groupId.CopyToProto(group, &NKikimrBlobStorage::TGroupInfo::SetBridgeProxyGroupId);
            GetInlinePileId().CopyToProto(group, &NKikimrBlobStorage::TGroupInfo::SetBridgePileId);
        }

        NKikimrBridge::TClusterState MakeInitialClusterState(size_t numPiles) {
            NKikimrBridge::TClusterState state;
            for (size_t i = 0; i < numPiles; ++i) {
                state.AddPerPileState(NKikimrBridge::TClusterState::SYNCHRONIZED);
            }
            TBridgePileId::FromPileIndex(0).CopyToProto(&state, &NKikimrBridge::TClusterState::SetPrimaryPile);
            TBridgePileId::FromPileIndex(0).CopyToProto(&state, &NKikimrBridge::TClusterState::SetPromotedPile);
            return state;
        }

        const TLocalLeaseGrant *GetLocalLeaseGrant(const NKikimrBlobStorage::TStorageConfig& config, TBridgePileId pileId) {
            const auto& grants = config.GetClusterStateDetails().GetLocalGetBlock().GetPiles();
            if (!pileId || grants.size() <= static_cast<int>(pileId.GetPileIndex())) {
                return nullptr;
            }
            const auto& grant = grants[pileId.GetPileIndex()];
            return grant.GetEpoch() ? &grant : nullptr;
        }

        std::vector<TLocalLeaseGrant> MakeLocalLeaseGrants(const NKikimrBlobStorage::TStorageConfig& prev,
                const NKikimrBlobStorage::TStorageConfig& config) {
            const auto& details = config.GetClusterStateDetails();
            if (!details.HasLocalGetBlock()) {
                return {};
            }
            const auto& cluster = config.GetClusterState();
            std::vector<TLocalLeaseGrant> res(cluster.PerPileStateSize());
            // the proposition may carry the generation of its base until it is committed; blocks have 32-bit generations
            const ui64 generation = Max(prev.GetGeneration() + 1, config.GetGeneration());
            if (IsRollbackPending(details) || generation > Max<ui32>()) {
                return res;
            }
            for (size_t i = 0; i < res.size(); ++i) {
                const auto pileId = TBridgePileId::FromPileIndex(i);
                if (cluster.GetPerPileState(i) != NKikimrBridge::TClusterState::SYNCHRONIZED) {
                    continue;
                }
                if (const auto *prevGrant = GetLocalLeaseGrant(prev, pileId)) {
                    res[i] = *prevGrant;
                    continue;
                }
                res[i].SetEpoch(generation);
                // BSC resets the parts of the pile entering data quorum, so the group states made since then hold its
                // parts as they are; when that is not known (the confirmation gets enabled, starting a cluster state), BSC
                // renews group states
                ui64 since = cluster.GetGeneration();
                for (const auto& pss : prev.GetClusterStateDetails().GetPileSyncState()) {
                    if (TBridgePileId::FromProto(&pss, &NKikimrBridge::TClusterStateDetails::TPileSyncState::GetBridgePileId) == pileId) {
                        since = pss.GetBecameUnsyncedGeneration();
                    }
                }
                res[i].SetMinGroupClusterStateGeneration(since);
            }
            return res;
        }

        std::unique_ptr<IEventBase> MakeGroupFence(ui32 groupGeneration, ui32 partGeneration) {
            auto ev = std::make_unique<TEvBlobStorage::TEvBlock>(BridgeGroupFenceTabletId, groupGeneration,
                TActivationContext::Now() + TDuration::Seconds(30), TWriteSource::BridgeLocalLeaseFence);
            ev->IsIdempotent = true; // repeated fences and the ones copied from other parts are taken for written
            ev->ForceGroupGeneration = partGeneration;
            return ev;
        }

        TBridgePileId GetAuthorityPileId(const NKikimrBridge::TGroupState& state) {
            if (const auto pileId = TBridgePileId::FromProto(&state, &NKikimrBridge::TGroupState::GetAuthorityPileId)) {
                return pileId;
            }
            TBridgePileId res;
            size_t numParts = 0;
            ForEachGroupPile(state, [&](TBridgePileId pileId, const NKikimrBridge::TGroupState::TPile&) {
                res = pileId;
                ++numParts;
            });
            return numParts == 1 ? res : TBridgePileId();
        }

        NKikimrBridge::TGroupState::TPile *AddGroupPile(NKikimrBridge::TGroupState *state, TBridgePileId bridgePileId) {
            Y_ABORT_UNLESS(bridgePileId && !GetGroupPile(*state, bridgePileId));
            while (state->PileSize() <= bridgePileId.GetPileIndex()) {
                state->AddPile()->SetAbsent(true);
            }
            auto *pile = state->MutablePile(bridgePileId.GetPileIndex());
            pile->Clear();
            return pile;
        }

        void RemoveGroupPile(NKikimrBridge::TGroupState *state, TBridgePileId bridgePileId) {
            auto *pile = GetGroupPile(state, bridgePileId);
            Y_ABORT_UNLESS(pile);
            pile->Clear();
            pile->SetAbsent(true);
            while (state->PileSize() && state->GetPile(state->PileSize() - 1).GetAbsent()) {
                state->MutablePile()->RemoveLast();
            }
        }

    } // NBridge

} // NKikimr
