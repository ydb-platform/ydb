#pragma once

#include "vdisk_leader_events.h"

#include <util/generic/hash.h>

#include <memory>
#include <optional>
#include <tuple>

namespace NKikimr {

struct TVDiskLeaderToken {
    TVDiskID LeaderId;
    ui64 Term = 0;
    ui64 LeaderRunGuid = 0;

    bool operator==(const TVDiskLeaderToken&) const = default;
};

struct TVDiskLeaderVDiskState {
    TVDiskID VDiskId;
    bool Connected = false;
    ui64 RunGuid = 0;
    ui64 ConnectionEpoch = 0;
    ui64 StateSeq = 0;
    google::protobuf::Any State;
};

struct TVDiskLeaderStateSnapshot {
    std::optional<TVDiskLeaderToken> LeaderToken;
    ui64 QuorumEpoch = 0;
    TVector<TVDiskID> ConnectedVDisks;
    bool HasQuorum = false;
    THashMap<TVDiskIdShort, TVDiskLeaderVDiskState> VDiskStates;
};

class TVDiskLeaderState {
public:
    explicit TVDiskLeaderState(const TVDiskID& selfVDiskId)
        : SelfVDiskId(selfVDiskId)
    {}

    void AdvanceGeneration(const TVDiskID& newSelfVDiskId) {
        SelfVDiskId = newSelfVDiskId;
        Snapshot = {};
    }

    void Handle(const TEvVDiskLeaderElected& ev) {
        // Terms are generation-scoped; only a newer token from the current generation can replace the latest one.
        const auto token = GetToken(ev);
        if (token.LeaderId.GroupID != SelfVDiskId.GroupID
                || token.LeaderId.GroupGeneration != SelfVDiskId.GroupGeneration
                || (LastLeaderToken && !IsNewer(token, *LastLeaderToken))) {
            return;
        }
        LastLeaderToken = token;
        Snapshot = {};
        Snapshot.LeaderToken = token;
    }

    void Handle(const TEvVDiskLeaderRemoved& ev) {
        if (!Snapshot.LeaderToken || *Snapshot.LeaderToken != GetToken(ev)) {
            return;
        }
        Snapshot = {};
    }

    void Handle(const TEvVDiskLeaderQuorumChanged& ev) {
        // Equal and older epochs are duplicates or stale snapshots and never replace the current one.
        if (!Snapshot.LeaderToken || *Snapshot.LeaderToken != GetToken(ev)
                || ev.QuorumEpoch <= Snapshot.QuorumEpoch) {
            return;
        }
        Snapshot.QuorumEpoch = ev.QuorumEpoch;
        Snapshot.ConnectedVDisks = ev.ConnectedVDisks;
        Snapshot.HasQuorum = ev.HasQuorum;
    }

    void Handle(const TEvVDiskLeaderVDiskConnected& ev) {
        if (!IsSelfLeader() || !IsCurrentGeneration(ev.VDiskId)) {
            return;
        }
        auto [it, inserted] = Snapshot.VDiskStates.try_emplace(TVDiskIdShort(ev.VDiskId));
        // Peer sessions increase the epoch on every reconnect, including a remote run change.
        if (!inserted && ev.ConnectionEpoch <= it->second.ConnectionEpoch) {
            return;
        }
        it->second = TVDiskLeaderVDiskState{
            .VDiskId = ev.VDiskId,
            .Connected = true,
            .RunGuid = ev.RunGuid,
            .ConnectionEpoch = ev.ConnectionEpoch,
            .StateSeq = ev.StateSeq,
            .State = ev.State,
        };
    }

    void Handle(const TEvVDiskLeaderVDiskDisconnected& ev) {
        auto *record = FindCurrentRecord(ev.VDiskId, ev.RunGuid, ev.ConnectionEpoch);
        if (!record) {
            return;
        }
        record->Connected = false;
    }

    void Handle(const TEvVDiskLeaderVDiskStateChanged& ev) {
        auto *record = FindCurrentRecord(ev.VDiskId, ev.RunGuid, ev.ConnectionEpoch);
        if (!record || !record->Connected || ev.StateSeq <= record->StateSeq) {
            return;
        }
        record->StateSeq = ev.StateSeq;
        record->State = ev.State;
    }

    const TVDiskLeaderStateSnapshot& GetCurrentSnapshot() const {
        return Snapshot;
    }

    std::shared_ptr<const TVDiskLeaderStateSnapshot> GetSnapshot() const {
        return std::make_shared<const TVDiskLeaderStateSnapshot>(Snapshot);
    }

private:
    template<typename T>
    static TVDiskLeaderToken GetToken(const T& ev) {
        return {ev.LeaderId, ev.Term, ev.LeaderRunGuid};
    }

    static bool IsNewer(const TVDiskLeaderToken& candidate, const TVDiskLeaderToken& current) {
        return std::tie(candidate.LeaderId.GroupGeneration, candidate.Term)
            > std::tie(current.LeaderId.GroupGeneration, current.Term);
    }

    bool IsSelfLeader() const {
        return Snapshot.LeaderToken && Snapshot.LeaderToken->LeaderId == SelfVDiskId;
    }

    bool IsCurrentGeneration(const TVDiskID& vdiskId) const {
        return vdiskId.GroupID == SelfVDiskId.GroupID
            && vdiskId.GroupGeneration == SelfVDiskId.GroupGeneration;
    }

    TVDiskLeaderVDiskState* FindCurrentRecord(const TVDiskID& vdiskId, ui64 runGuid, ui64 connectionEpoch) {
        if (!IsSelfLeader() || !IsCurrentGeneration(vdiskId)) {
            return nullptr;
        }
        auto it = Snapshot.VDiskStates.find(TVDiskIdShort(vdiskId));
        if (it == Snapshot.VDiskStates.end()
                || it->second.RunGuid != runGuid || it->second.ConnectionEpoch != connectionEpoch) {
            return nullptr;
        }
        return &it->second;
    }

private:
    TVDiskID SelfVDiskId;
    std::optional<TVDiskLeaderToken> LastLeaderToken;
    TVDiskLeaderStateSnapshot Snapshot;
};

} // namespace NKikimr
