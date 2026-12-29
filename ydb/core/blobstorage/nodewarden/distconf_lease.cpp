#include "distconf.h"
#include "distconf_quorum.h"

#include <util/generic/algorithm.h>

#define YDB_LOG_THIS_FILE_COMPONENT BS_NODE

namespace NKikimr::NStorage {

    // Pile leases. The root makes a beat every period and sends it down the binding tree; every node acknowledges it to its
    // parent, which relays the acks up to the root. The beat acknowledged by the config quorum is confirmed by the next
    // one, and the leases of the grants it carries last until the moment the root has made it plus the lease duration.
    // Nodes know that moment by its lower bound in their own clocks, the anchor: the root's anchor is the moment itself,
    // and the anchor of a node is the time it has sent its latest ack to the parent minus the time that ack has taken to
    // come after the parent's anchor, as the parent measures it. Only the rates of the clocks matter then.
    //
    // A config retiring a grant is applied only after every lease of it has run out. Every node accepting the proposition
    // reports how long the leases from the beats it has acknowledged may last, and acknowledges no beat of the roots of
    // older configs since then, even after it restarts. The beat needs a quorum in every active pile (a majority of the
    // static voters when voting, the disk quorum otherwise). Persisting the proposition on that quorum in even one pile
    // of the current config (see HasPileLeaseQuorum) ensures a node reports each beat the current root could confirm.
    // The roots of older configs confirm no beats made after the current config has been committed, as it
    // has been accepted the same way. The proposal found persisted when the configs are recovered may have got no further
    // than the gate: the root extends the grants it retires no more, and applies it a lease duration later (see
    // GetRecoveredRetirement).

    namespace {

        i64 Diff(TMonotonic x, TMonotonic y) {
            return static_cast<i64>(x.MicroSeconds()) - static_cast<i64>(y.MicroSeconds());
        }

        // the end, by this clock, of the leases lasting the duration (measured by another clock) since the moment
        TMonotonic GetLeaseHorizon(TMonotonic moment, TDuration duration = NBridge::PileLeaseDuration) {
            return moment + duration + NBridge::ClockRateMargin(duration);
        }

    } // anonymous

    ui64 TDistributedConfigKeeper::GetGrantKey(const NKikimrBlobStorage::TEvNodeConfigBeat::TGrant& grant) {
        return GetGrantKey(TBridgePileId::FromProto(&grant, &NKikimrBlobStorage::TEvNodeConfigBeat::TGrant::GetBridgePileId),
            grant.GetEpoch());
    }

    THashSet<ui64> TDistributedConfigKeeper::GetGrantKeys(const NKikimrBlobStorage::TStorageConfig& config) {
        THashSet<ui64> res;
        const auto& grants = config.GetClusterStateDetails().GetLocalGetBlock().GetPiles();
        for (int i = 0; i < grants.size(); ++i) {
            if (const ui32 epoch = grants[i].GetEpoch()) {
                res.insert(GetGrantKey(TBridgePileId::FromPileIndex(i), epoch));
            }
        }
        return res;
    }

    bool TDistributedConfigKeeper::PileLeasesActive() const {
        return IsSelfStatic && Scepter && !Binding && !Halted && StorageConfig && IsBridged() &&
            StorageConfig->GetClusterStateDetails().HasLocalGetBlock();
    }

    void TDistributedConfigKeeper::ScheduleBeat() {
        if (!BeatScheduled && PileLeasesActive()) {
            BeatScheduled = true;
            TActivationContext::Schedule(NBridge::PileLeaseBeatPeriod, IEventHandle::New(TEvPrivate::EvBeat, 0, SelfId(),
                {}, nullptr, 0));
        }
    }

    void TDistributedConfigKeeper::HandleBeat() {
        Y_ABORT_UNLESS(BeatScheduled);
        BeatScheduled = false;
        if (!PileLeasesActive()) {
            Beats.clear();
            return;
        }
        const TMonotonic now = TActivationContext::Monotonic();

        // the beats left unconfirmed for the lease duration can't extend anything anymore
        while (!Beats.empty() && Beats.begin()->second.Timestamp + NBridge::PileLeaseDuration <= now) {
            Beats.erase(Beats.begin());
        }

        if (!BeatVoters && !BeatQuorumLayout) {
            BeatQuorumLayout = std::make_shared<const TDiskQuorumLayout>(*StorageConfig, TBridgePileId(), *Cfg);
        }

        const ui64 seq = NextBeatSeq++;
        const auto it = Beats.try_emplace(seq).first;
        TBeat& beat = it->second;
        beat.Timestamp = now;
        beat.Voters = BeatVoters;
        beat.QuorumLayout = BeatQuorumLayout;
        if (beat.QuorumLayout) {
            beat.AckedDrives = beat.QuorumLayout->MakeCounts();
        }
        const auto& grants = StorageConfig->GetClusterStateDetails().GetLocalGetBlock().GetPiles();
        for (int i = 0; i < grants.size(); ++i) {
            const auto pileId = TBridgePileId::FromPileIndex(i);
            const ui32 epoch = grants[i].GetEpoch();
            const ui64 key = GetGrantKey(pileId, epoch);
            const bool retiring = RetiringGrants.contains(key) ||
                (RecoveredRetirement && RecoveredRetirement->Grants.contains(key));
            if (epoch && !retiring) {
                auto *grant = beat.Grants.Add();
                pileId.CopyToProto(grant, &NKikimrBlobStorage::TEvNodeConfigBeat::TGrant::SetBridgePileId);
                grant->SetEpoch(epoch);
                LastBeatExtending[key] = now;
            }
        }

        NKikimrBlobStorage::TEvNodeConfigBeat record;
        record.SetSeq(seq);
        record.SetRootGuid(Scepter->Id);
        record.SetRootConfigGeneration(StorageConfig->GetGeneration());
        record.MutableGrants()->CopyFrom(beat.Grants);
        if (CanAcknowledgeBeat(record.GetRootConfigGeneration())) { // the root acks its beat too
            AcknowledgeBeat(record.GetGrants());
            CountBeatAck(beat, SelfId().NodeId());
        }
        ForwardBeat(record);
        CheckBeatQuorum(it);
        ScheduleBeat();
    }

    void TDistributedConfigKeeper::ObserveLeaseMetadata(const TString& path, const NKikimrBlobStorage::TPDiskMetadataRecord& record) {
        LoadedConfigGeneration = Max(LoadedConfigGeneration, record.GetCommittedStorageConfig().GetGeneration(),
            record.GetProposedStorageConfig().GetGeneration());
        if (Cfg->BridgeConfig && record.HasCommittedStorageConfig()) {
            LoadedLeaseDrives.insert(path);
        }
    }

    bool TDistributedConfigKeeper::CanAcknowledgeBeat(ui64 generation) const {
        // Wait for the root's config to know which local voters can fence this beat. A failed read on restart
        // can hide a newer Accept even after the root's config has been copied into MetadataByPath.
        if (!StorageConfig || generation < StorageConfig->GetGeneration() || generation < LoadedConfigGeneration) {
            return false;
        }
        if (generation > StorageConfig->GetGeneration()) {
            const auto paths = GetDrives(*StorageConfig);
            if (paths.empty() || !std::ranges::all_of(paths, [&](const auto& path) { return LoadedLeaseDrives.contains(path); })) {
                return false;
            }
        }
        if (BeatVoters) {
            for (const auto& disk : BeatVoters->GetDisks()) {
                if (disk.GetNodeId().GetNodeId() == SelfId().NodeId() && !LoadedLeaseDrives.contains(disk.GetPath())) {
                    return false;
                }
            }
        }
        for (const auto& [path, record] : MetadataByPath) {
            if (generation < record.GetCommittedStorageConfig().GetGeneration()
                    || generation < record.GetProposedStorageConfig().GetGeneration()) {
                return false;
            }
        }
        return true;
    }

    void TDistributedConfigKeeper::Handle(TEvNodeConfigBeat::TPtr ev) {
        auto& record = ev->Get()->Record;
        if (IsSelfStatic) {
            if (!Binding || !Binding->Expected(*ev) || !Binding->RootNodeId) {
                return; // the beat of the root this node is not bound to anymore
            }
            if (record.HasConfirmation()) {
                AcceptBeatConfirmation(record.GetConfirmation());
            }
            // the node acknowledging the beat of the root having older config could let it confirm the beat after the
            // newer config retiring its grants has been accepted
            if (CanAcknowledgeBeat(record.GetRootConfigGeneration())) {
                AcknowledgeBeat(record.GetGrants());
                SendBeatAck(record.GetRootGuid(), record.GetSeq(), {SelfId().NodeId()});
            }
            record.ClearConfirmation();
            ForwardBeat(record);
        } else if (ev->Sender.NodeId() == ConnectedToStaticNode && StaticNodeSessionId &&
                ev->InterconnectSession == StaticNodeSessionId) {
            if (record.HasConfirmation()) {
                AcceptBeatConfirmation(record.GetConfirmation());
            }
            SendBeatAck(record.GetRootGuid(), record.GetSeq(), {}); // only for the anchor of the next confirmation
        }
    }

    void TDistributedConfigKeeper::Handle(TEvNodeConfigBeatAck::TPtr ev) {
        const auto& record = ev->Get()->Record;
        const TMonotonic now = TActivationContext::Monotonic();
        const ui32 senderNodeId = ev->Sender.NodeId();
        if (const auto it = DirectBoundNodes.find(senderNodeId); it != DirectBoundNodes.end() && it->second.Expected(*ev)) {
            it->second.LastBeatAck.emplace(record.GetCookie(), now);
            if (!record.NodeIdsSize()) {
                // nothing to relay
            } else if (Scepter) {
                if (const auto beat = Beats.find(record.GetSeq()); beat != Beats.end() && record.GetRootGuid() == Scepter->Id) {
                    for (const ui32 nodeId : record.GetNodeIds()) {
                        CountBeatAck(beat->second, nodeId);
                    }
                    CheckBeatQuorum(beat);
                }
            } else if (Binding && Binding->SessionId && Binding->RootNodeId) {
                SendBeatAck(record.GetRootGuid(), record.GetSeq(), {record.GetNodeIds().begin(), record.GetNodeIds().end()});
            }
        } else if (const auto it = DynamicConfigSubscribers.find(ev->InterconnectSession);
                it != DynamicConfigSubscribers.end() && it->second.NodeId() == senderNodeId) {
            DynamicBeatAcks[it->first] = {record.GetCookie(), now};
        }
    }

    void TDistributedConfigKeeper::AcknowledgeBeat(
            const google::protobuf::RepeatedPtrField<NKikimrBlobStorage::TEvNodeConfigBeat::TGrant>& grants) {
        // the root may confirm the beat with this ack, and the leases from it may last until then
        const TMonotonic horizon = GetLeaseHorizon(TActivationContext::Monotonic());
        for (const auto& grant : grants) {
            AckedGrantHorizons[GetGrantKey(grant)] = horizon;
        }
    }

    void TDistributedConfigKeeper::SendBeatAck(ui64 rootGuid, ui64 seq, std::vector<ui32> nodeIds) {
        const TMonotonic now = TActivationContext::Monotonic();
        // the confirmation anchored on an older ack would come too late to be taken
        while (!SentBeatAcks.empty() && std::get<1>(SentBeatAcks.front()) + NBridge::PileLeaseDuration * 2 < now) {
            SentBeatAcks.pop_front();
        }
        const ui64 cookie = NextBeatAckCookie++;
        SentBeatAcks.emplace_back(cookie, now);
        auto ev = std::make_unique<TEvNodeConfigBeatAck>();
        ev->Record.SetCookie(cookie);
        ev->Record.SetSeq(seq);
        ev->Record.SetRootGuid(rootGuid);
        for (const ui32 nodeId : nodeIds) {
            ev->Record.AddNodeIds(nodeId);
        }
        if (IsSelfStatic) {
            SendEvent(*Binding, std::move(ev));
        } else {
            SendEvent(ConnectedToStaticNode, 0, StaticNodeSessionId, std::move(ev));
        }
    }

    void TDistributedConfigKeeper::AcceptBeatConfirmation(
            const NKikimrBlobStorage::TEvNodeConfigBeat::TConfirmation& confirmation) {
        const auto it = std::ranges::find(SentBeatAcks, confirmation.GetAckCookie(),
            [](const auto& item) { return std::get<0>(item); });
        const i64 delay = confirmation.GetAckDelayUs();
        const i64 maxDelay = NBridge::PileLeaseDuration.MicroSeconds();
        if (it == SentBeatAcks.end() || delay < -maxDelay || maxDelay < delay) {
            return; // the ack is not known, or the drift between the clocks over the delay can be too large
        }
        const TDuration absDelay = TDuration::MicroSeconds(delay < 0 ? -delay : delay);
        // the ack has left this node before it has come to the parent, and both clocks have gone by nearly the same since
        // the parent's anchor
        const i64 anchor = static_cast<i64>(std::get<1>(*it).MicroSeconds()) - delay -
            static_cast<i64>(NBridge::ClockRateMargin(absDelay).MicroSeconds());
        if (anchor > 0) {
            SetBeatAnchor(confirmation.GetSeq(), TMonotonic::MicroSeconds(anchor), confirmation.GetGrants());
        }
    }

    void TDistributedConfigKeeper::SetBeatAnchor(ui64 seq, TMonotonic anchor,
            const google::protobuf::RepeatedPtrField<NKikimrBlobStorage::TEvNodeConfigBeat::TGrant>& grants) {
        if (!BeatAnchor || BeatAnchor->Anchor < anchor) {
            BeatAnchor = TBeatAnchor{seq, anchor, grants};
            ExtendOwnPileLease();
        }
    }

    void TDistributedConfigKeeper::ExtendOwnPileLease() {
        const auto *pile = BridgeInfo ? BridgeInfo->SelfNodePile : nullptr;
        const auto *grant = pile && StorageConfig ? NBridge::GetLocalLeaseGrant(*StorageConfig, pile->BridgePileId) : nullptr;
        if (!BeatAnchor || !grant) {
            return;
        }
        const ui64 key = GetGrantKey(pile->BridgePileId, grant->GetEpoch());
        for (const auto& item : BeatAnchor->Grants) {
            if (GetGrantKey(item) == key) {
                // this clock reaches the end before the real moment the beat has been made plus the lease duration
                PileLease->Extend(grant->GetEpoch(), BeatAnchor->Anchor + NBridge::PileLeaseDuration -
                    NBridge::ClockRateMargin(NBridge::PileLeaseDuration));
            }
        }
    }

    void TDistributedConfigKeeper::ForwardBeat(const NKikimrBlobStorage::TEvNodeConfigBeat& record) {
        const TMonotonic now = TActivationContext::Monotonic();
        const bool confirm = BeatAnchor && now < BeatAnchor->Anchor + NBridge::PileLeaseDuration;
        auto make = [&](const std::optional<std::tuple<ui64, TMonotonic>>& ack) {
            auto ev = std::make_unique<TEvNodeConfigBeat>();
            ev->Record.CopyFrom(record);
            if (confirm && ack) {
                const auto& [cookie, timestamp] = *ack;
                auto *confirmation = ev->Record.MutableConfirmation();
                confirmation->SetSeq(BeatAnchor->Seq);
                confirmation->MutableGrants()->CopyFrom(BeatAnchor->Grants);
                confirmation->SetAckCookie(cookie);
                confirmation->SetAckDelayUs(Diff(timestamp, BeatAnchor->Anchor));
            }
            return ev;
        };
        for (const auto& [nodeId, info] : DirectBoundNodes) {
            SendEvent(nodeId, info, make(info.LastBeatAck));
        }
        for (const auto& [sessionId, actorId] : DynamicConfigSubscribers) {
            // older nodes don't know the beat
            if (const auto it = DynamicNodeFeatureLevels.find(actorId.NodeId()); it != DynamicNodeFeatureLevels.end() &&
                    it->second >= BridgeFeatureLevelLocalLeases) {
                const auto ack = DynamicBeatAcks.find(sessionId);
                auto handle = IEventHandle::MakeUnique(actorId, SelfId(), make(ack != DynamicBeatAcks.end()
                    ? std::make_optional(ack->second) : std::nullopt).release());
                handle->Rewrite(TEvInterconnect::EvForward, sessionId);
                TActivationContext::Send(std::move(handle));
            }
        }
    }

    void TDistributedConfigKeeper::CountBeatAck(TBeat& beat, ui32 nodeId) {
        if (beat.AckedNodeIds.insert(nodeId).second && beat.QuorumLayout) {
            beat.QuorumLayout->AddNode(nodeId, beat.AckedDrives);
        }
    }

    void TDistributedConfigKeeper::CheckBeatQuorum(std::map<ui64, TBeat>::iterator it) {
        // Use the layout at send time, even if voting was activated while the beat was in flight.
        auto& [seq, beat] = *it;
        if (beat.Voters ? HasVoterMajority(*beat.Voters, beat.AckedNodeIds) : beat.QuorumLayout->HasQuorum(beat.AckedDrives)) {
            SetBeatAnchor(seq, beat.Timestamp, beat.Grants);
            Beats.erase(Beats.begin(), std::next(it));
        }
    }

    void TDistributedConfigKeeper::OnPileLeaseConfigApplied(ui64 prevGeneration) {
        BeatQuorumLayout.reset();
        BeatVoters.reset();
        if (IsSelfStatic && StorageConfig->GetClusterStateDetails().HasLocalGetBlock() && UsesConfigBallot(*StorageConfig)) {
            // A pending commit can move VotingLayout ahead of the applied config.
            BeatVoters = std::make_shared<const NKikimrBlobStorage::TConfigVoters>(
                VotingLayout.GetGeneration() == StorageConfig->GetGeneration() ? VotingLayout : GetConfigVoters(*StorageConfig));
        }
        if (StorageConfig->GetGeneration() != prevGeneration) {
            ConfigAppliedTimestamp = TActivationContext::Monotonic();
            RecoveredRetirement.reset(); // the next recovery finds out anew
        }
        // the grants retired get extended no more
        const THashSet<ui64> grants = GetGrantKeys(*StorageConfig);
        EraseNodesIf(LastBeatExtending, [&](const auto& item) { return !grants.contains(item.first); });
        ExtendOwnPileLease(); // the grant may have been issued after the beat extending it has been confirmed
        ScheduleBeat();
    }

    void TDistributedConfigKeeper::FillPileLeaseHorizons(TEvGather::TProposeStorageConfig::TStatus *status) {
        const TMonotonic now = TActivationContext::Monotonic();
        auto add = [&](ui64 key, TMonotonic horizon) {
            auto *item = status->AddPileLeaseHorizons();
            item->SetBridgePileId(static_cast<ui32>(key >> 32)); // TBridgePileId::GetLocalDb(), see GetGrantKey
            item->SetEpoch(static_cast<ui32>(key));
            item->SetRemainingUs((horizon - now).MicroSeconds());
        };
        EraseNodesIf(AckedGrantHorizons, [&](const auto& item) { return item.second <= now; });
        for (const auto& [key, horizon] : AckedGrantHorizons) {
            add(key, horizon);
        }
        if (const TMonotonic horizon = GetLeaseHorizon(StartTimestamp); now < horizon) {
            add(0, horizon); // any grant: the beats acknowledged before the start are not known
        }
    }

    TMonotonic TDistributedConfigKeeper::GetOlderRootsLeaseHorizon(ui64 grantKey) const {
        // the roots of older configs could have extended the grant, but they confirm no beats made after the current
        // config has been committed; those of newer ones would have retired it
        return static_cast<ui32>(grantKey) < StorageConfig->GetGeneration()
            ? GetLeaseHorizon(ConfigAppliedTimestamp)
            : TMonotonic::Zero();
    }

    TMonotonic TDistributedConfigKeeper::GetPileLeaseRetirement(const std::vector<ui64>& grantKeys) const {
        TMonotonic res;
        for (const ui64 key : grantKeys) {
            if (const auto it = LastBeatExtending.find(key); it != LastBeatExtending.end()) {
                res = Max(res, GetLeaseHorizon(it->second));
            }
            res = Max(res, GetOlderRootsLeaseHorizon(key));
        }
        return res;
    }

    bool TDistributedConfigKeeper::HasPileLeaseQuorum(const NKikimrBlobStorage::TStorageConfig *base,
            std::span<TSuccessfulDisk> drives, IOutputStream *out) const {
        // the quorum of the new config may share no node with the beats confirmed by the quorum of the current one, as
        // the layout of the drives may change, so it is to have the quorum of the current config too; only the drives
        // having the proposal persisted count, as only their nodes refuse the beats of the roots of older configs for sure
        auto check = [&](const auto& config) {
            if (GetGrantKeys(config).empty()) {
                return true;
            }
            if (UsesConfigBallot(config)) {
                const auto& state = config.GetClusterState();
                for (size_t i = 0; i < state.PerPileStateSize(); ++i) {
                    if (NBridge::PileStateTraits(state.GetPerPileState(i)).RequiresConfigQuorum
                            && HasVoterMajority(GetConfigVoters(config, TBridgePileId::FromPileIndex(i)), drives)) {
                        return true;
                    }
                }
            } else if (HasDiskQuorumInAnyPile(config, drives, *Cfg)) {
                return true;
            }
            if (out) {
                *out << " pile-leases:no-quorum-of-generation:" << config.GetGeneration();
            }
            return false;
        };
        return check(*StorageConfig) && (!base || base == StorageConfig.get() || check(*base));
    }

    THashSet<ui64> TDistributedConfigKeeper::GetRetiredGrantKeys(const THashSet<ui64>& kept,
            const NKikimrBlobStorage::TStorageConfig *base) const {
        auto retired = GetGrantKeys(*StorageConfig);
        if (base && base != StorageConfig.get()) {
            for (const ui64 key : GetGrantKeys(*base)) {
                retired.insert(key);
            }
        }
        for (const ui64 key : kept) {
            retired.erase(key);
        }
        return retired;
    }

    std::optional<TMonotonic> TDistributedConfigKeeper::GetRecoveredRetirement(
            const NKikimrBlobStorage::TStorageConfig& config, const NKikimrBlobStorage::TStorageConfig *parent,
            std::span<TSuccessfulDisk> drives) {
        // Even a proposal keeping every grant can change the drive layout. Older roots must lose their beat quorum.
        if ((!parent && (StorageConfig->GetClusterStateDetails().HasLocalGetBlock() ||
                config.GetClusterStateDetails().HasLocalGetBlock())) || !HasPileLeaseQuorum(parent, drives, nullptr)) {
            RecoveredRetirement.reset();
            return std::nullopt;
        }
        auto retired = GetRetiredGrantKeys(GetGrantKeys(config), parent);
        if (retired.empty()) {
            RecoveredRetirement.reset();
            return TMonotonic::Zero();
        }
        // the nodes reporting the proposal found on their drives acknowledge no beats of the roots of older configs since
        // they have read it, which is before now; when they make the quorum the nodes accepting the proposition are to
        // make, the beats that may still get confirmed have been made before now too, and this root makes no more of the
        // ones extending the grants it retires, as the nodes may restart and forget the proposal meanwhile
        const TStorageConfigMeta meta(config);
        if (!RecoveredRetirement || RecoveredRetirement->Proposal != meta) {
            const TMonotonic now = TActivationContext::Monotonic();
            RecoveredRetirement = TRecoveredRetirement{
                .Proposal = meta,
                .Grants = std::move(retired),
                .Until = GetLeaseHorizon(now),
            };
            YDB_LOG_INFO("Recovered proposal waits for pile leases of the grants it retires to run out",
                {"marker", "NWDC95"},
                {"generation", config.GetGeneration()},
                {"wait", RecoveredRetirement->Until - now});
        }
        return RecoveredRetirement->Until;
    }

    TMonotonic TDistributedConfigKeeper::GetPileLeaseGate(const NKikimrBlobStorage::TStorageConfig& config,
            const NKikimrBlobStorage::TStorageConfig *base,
            const TEvGather::TProposeStorageConfig& res) const {
        const THashSet<ui64> kept = GetGrantKeys(config);
        auto retired = GetRetiredGrantKeys(kept, base);

        // the leases from the beats the nodes accepting the proposition have acknowledged (see HasPileLeaseQuorum)
        const TMonotonic now = TActivationContext::Monotonic();
        TMonotonic gate;
        std::optional<TDuration> anyGrant;
        for (const auto& status : res.GetStatus()) {
            if (status.GetStatus() != TEvGather::TProposeStorageConfig::ACCEPTED || status.GetCommit()) {
                continue;
            }
            for (const auto& item : status.GetPileLeaseHorizons()) {
                const TDuration remaining = TDuration::MicroSeconds(item.GetRemainingUs());
                const ui64 key = GetGrantKey(TBridgePileId::FromLocalDb(item.GetBridgePileId()), item.GetEpoch());
                if (!item.GetEpoch()) {
                    anyGrant = Max(anyGrant.value_or(TDuration::Zero()), remaining);
                } else if (!kept.contains(key)) {
                    retired.insert(key);
                    gate = Max(gate, GetLeaseHorizon(now, remaining));
                }
            }
        }
        if (retired.empty()) {
            return gate;
        } else if (anyGrant) {
            gate = Max(gate, GetLeaseHorizon(now, *anyGrant));
        }
        for (const ui64 key : retired) {
            gate = Max(gate, GetOlderRootsLeaseHorizon(key));
        }
        return gate;
    }

    void TDistributedConfigKeeper::HandlePileLeaseGate(STATEFN_SIG) {
        if (!CurrentProposition || CurrentProposition->ScatterCookie != ev->Cookie || !CurrentProposition->GatedGather) {
            return; // the proposition has been aborted meanwhile
        }
        auto res = std::move(*CurrentProposition->GatedGather);
        CurrentProposition->GatedGather.reset();
        ProcessProposeStorageConfig(&res, /*afterLeaseGate=*/ true);
    }

} // NKikimr::NStorage
