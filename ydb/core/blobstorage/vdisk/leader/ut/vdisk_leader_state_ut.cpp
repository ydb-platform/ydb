#include <ydb/core/blobstorage/vdisk/common/vdisk_events.h>
#include <ydb/core/blobstorage/vdisk/leader/vdisk_leader_state.h>

#include <library/cpp/testing/unittest/registar.h>

#include <vector>

namespace NKikimr {
namespace {

using EVDiskStatus = NKikimrBlobStorage::EVDiskStatus;

const TVDiskID SelfVDiskId(42, 7, 0, 0, 0);
const TVDiskID PeerVDiskId(42, 7, 0, 1, 0);
const TVDiskID OtherPeerVDiskId(42, 7, 0, 2, 0);
constexpr ui64 TestConnectionCookie = 1000;

TVDiskID MakeRemoteVDiskId(ui32 generation = 7) {
    return TVDiskID(42, generation, 1, 0, 0);
}

google::protobuf::Any MakeState(EVDiskStatus status) {
    NKikimrBlobStorage::TVDiskOperatingState state;
    state.SetStatus(status);
    google::protobuf::Any result;
    result.PackFrom(state);
    return result;
}

void CheckState(const google::protobuf::Any& any, EVDiskStatus status) {
    NKikimrBlobStorage::TVDiskOperatingState state;
    UNIT_ASSERT(any.UnpackTo(&state));
    UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(state.GetStatus()), static_cast<int>(status));
}

void Elect(TVDiskLeaderState& state, const TVDiskID& leaderId = SelfVDiskId, ui64 term = 3,
        ui64 leaderRunGuid = 100) {
    state.Handle(TEvVDiskLeaderElected({leaderId, term, leaderRunGuid}));
}

void ChangeQuorum(TVDiskLeaderState& state, ui64 epoch, std::vector<TVDiskID> connected, bool hasQuorum,
        const TVDiskID& leaderId = SelfVDiskId, ui64 term = 3, ui64 leaderRunGuid = 100) {
    state.Handle(TEvVDiskLeaderQuorumChanged({leaderId, term, leaderRunGuid}, epoch, std::move(connected), hasQuorum));
}

void Remove(TVDiskLeaderState& state, const TVDiskID& leaderId = SelfVDiskId, ui64 term = 3,
        ui64 leaderRunGuid = 100) {
    state.Handle(TEvVDiskLeaderRemoved({leaderId, term, leaderRunGuid},
        NKikimrBlobStorage::TEvVDiskLeaderElectionLeaderRemoved::QUORUM_LOST));
}

void CheckLeader(const TVDiskLeaderStateSnapshot& snapshot, const TVDiskID& leaderId, ui64 term,
        ui64 leaderRunGuid) {
    UNIT_ASSERT(snapshot.LeaderToken);
    UNIT_ASSERT_VALUES_EQUAL(snapshot.LeaderToken->LeaderId, leaderId);
    UNIT_ASSERT_VALUES_EQUAL(snapshot.LeaderToken->Term, term);
    UNIT_ASSERT_VALUES_EQUAL(snapshot.LeaderToken->LeaderRunGuid, leaderRunGuid);
}

} // namespace

Y_UNIT_TEST_SUITE(VDiskLeaderState) {

Y_UNIT_TEST(SelfElectionInitialQuorumAndTrueToTrueMembershipChanges) {
    TVDiskLeaderState state(SelfVDiskId);
    UNIT_ASSERT(!state.GetSnapshot()->LeaderToken);

    Elect(state);
    auto snapshot = state.GetSnapshot();
    CheckLeader(*snapshot, SelfVDiskId, 3, 100);
    UNIT_ASSERT_VALUES_EQUAL(snapshot->QuorumEpoch, 0u);
    UNIT_ASSERT(snapshot->ConnectedVDisks.empty());
    UNIT_ASSERT(!snapshot->HasQuorum);
    UNIT_ASSERT(snapshot->VDiskStates.empty());

    ChangeQuorum(state, 1, {SelfVDiskId, PeerVDiskId}, true);
    snapshot = state.GetSnapshot();
    UNIT_ASSERT_VALUES_EQUAL(snapshot->QuorumEpoch, 1u);
    UNIT_ASSERT_VALUES_EQUAL(snapshot->ConnectedVDisks.size(), 2u);
    UNIT_ASSERT(snapshot->HasQuorum);

    ChangeQuorum(state, 2, {SelfVDiskId, PeerVDiskId, OtherPeerVDiskId}, true);
    snapshot = state.GetSnapshot();
    UNIT_ASSERT_VALUES_EQUAL(snapshot->QuorumEpoch, 2u);
    UNIT_ASSERT_VALUES_EQUAL(snapshot->ConnectedVDisks.size(), 3u);
    UNIT_ASSERT(snapshot->HasQuorum);
    CheckLeader(*snapshot, SelfVDiskId, 3, 100);

    ChangeQuorum(state, 3, {SelfVDiskId, OtherPeerVDiskId}, true);
    snapshot = state.GetSnapshot();
    UNIT_ASSERT_VALUES_EQUAL(snapshot->QuorumEpoch, 3u);
    UNIT_ASSERT_VALUES_EQUAL(snapshot->ConnectedVDisks.size(), 2u);
    UNIT_ASSERT_VALUES_EQUAL(snapshot->ConnectedVDisks[0], SelfVDiskId);
    UNIT_ASSERT_VALUES_EQUAL(snapshot->ConnectedVDisks[1], OtherPeerVDiskId);
    UNIT_ASSERT(snapshot->HasQuorum);
    CheckLeader(*snapshot, SelfVDiskId, 3, 100);
}

Y_UNIT_TEST(FinalQuorumLossThenRemovalClearsLeadershipAndStates) {
    TVDiskLeaderState state(SelfVDiskId);
    Elect(state);
    ChangeQuorum(state, 1, {SelfVDiskId, PeerVDiskId}, true);
    state.Handle(TEvVDiskLeaderVDiskConnected(PeerVDiskId, 200, 1, 10, MakeState(EVDiskStatus::READY), TestConnectionCookie));

    ChangeQuorum(state, 2, {SelfVDiskId}, false);
    auto snapshot = state.GetSnapshot();
    CheckLeader(*snapshot, SelfVDiskId, 3, 100);
    UNIT_ASSERT_VALUES_EQUAL(snapshot->QuorumEpoch, 2u);
    UNIT_ASSERT(!snapshot->HasQuorum);
    UNIT_ASSERT_VALUES_EQUAL(snapshot->VDiskStates.size(), 1u);

    Remove(state);
    snapshot = state.GetSnapshot();
    UNIT_ASSERT(!snapshot->LeaderToken);
    UNIT_ASSERT_VALUES_EQUAL(snapshot->QuorumEpoch, 0u);
    UNIT_ASSERT(snapshot->ConnectedVDisks.empty());
    UNIT_ASSERT(!snapshot->HasQuorum);
    UNIT_ASSERT(snapshot->VDiskStates.empty());

    Remove(state);
    ChangeQuorum(state, 3, {SelfVDiskId, PeerVDiskId}, true);
    state.Handle(TEvVDiskLeaderVDiskConnected(PeerVDiskId, 200, 2, 20, MakeState(EVDiskStatus::READY), TestConnectionCookie));
    snapshot = state.GetSnapshot();
    UNIT_ASSERT(!snapshot->LeaderToken);
    UNIT_ASSERT_VALUES_EQUAL(snapshot->QuorumEpoch, 0u);
    UNIT_ASSERT(snapshot->VDiskStates.empty());

    Elect(state, SelfVDiskId, 4, 100);
    snapshot = state.GetSnapshot();
    CheckLeader(*snapshot, SelfVDiskId, 4, 100);
    UNIT_ASSERT_VALUES_EQUAL(snapshot->QuorumEpoch, 0u);
    UNIT_ASSERT(snapshot->VDiskStates.empty());
}

Y_UNIT_TEST(RemoteLeaderRemovalMatchingAndReplacementOrdering) {
    const TVDiskID firstLeader = MakeRemoteVDiskId();
    const TVDiskID secondLeader = MakeRemoteVDiskId();
    TVDiskLeaderState state(SelfVDiskId);
    Elect(state, firstLeader, 5, 500);
    ChangeQuorum(state, 1, {firstLeader, SelfVDiskId}, true, firstLeader, 5, 500);

    Remove(state, firstLeader, 4, 500);
    Remove(state, firstLeader, 5, 501);
    CheckLeader(*state.GetSnapshot(), firstLeader, 5, 500);

    Remove(state, firstLeader, 5, 500);
    UNIT_ASSERT(!state.GetSnapshot()->LeaderToken);

    Elect(state, secondLeader, 6, 600);
    auto snapshot = state.GetSnapshot();
    CheckLeader(*snapshot, secondLeader, 6, 600);
    UNIT_ASSERT_VALUES_EQUAL(snapshot->QuorumEpoch, 0u);
    UNIT_ASSERT(snapshot->ConnectedVDisks.empty());
    UNIT_ASSERT(!snapshot->HasQuorum);

    Remove(state, firstLeader, 5, 500);
    CheckLeader(*state.GetSnapshot(), secondLeader, 6, 600);
}

Y_UNIT_TEST(DuplicateAndStaleLeaderAndQuorumEventsAreIgnored) {
    TVDiskLeaderState state(SelfVDiskId);
    Elect(state, SelfVDiskId, 5, 100);
    ChangeQuorum(state, 4, {SelfVDiskId, PeerVDiskId}, true, SelfVDiskId, 5, 100);

    Elect(state, SelfVDiskId, 5, 100);
    Elect(state, SelfVDiskId, 4, 100);
    Elect(state, PeerVDiskId, 5, 200);
    auto snapshot = state.GetSnapshot();
    CheckLeader(*snapshot, SelfVDiskId, 5, 100);
    UNIT_ASSERT_VALUES_EQUAL(snapshot->QuorumEpoch, 4u);
    UNIT_ASSERT_VALUES_EQUAL(snapshot->ConnectedVDisks.size(), 2u);
    UNIT_ASSERT(snapshot->HasQuorum);

    ChangeQuorum(state, 4, {}, false, SelfVDiskId, 5, 100);
    ChangeQuorum(state, 3, {SelfVDiskId}, false, SelfVDiskId, 5, 100);
    ChangeQuorum(state, 5, {}, false, SelfVDiskId, 5, 101);
    snapshot = state.GetSnapshot();
    UNIT_ASSERT_VALUES_EQUAL(snapshot->QuorumEpoch, 4u);
    UNIT_ASSERT_VALUES_EQUAL(snapshot->ConnectedVDisks.size(), 2u);
    UNIT_ASSERT(snapshot->HasQuorum);

    Elect(state, SelfVDiskId, 6, 100);
    ChangeQuorum(state, 1, {SelfVDiskId}, false, SelfVDiskId, 6, 100);
    Remove(state, SelfVDiskId, 5, 100);
    Elect(state, SelfVDiskId, 5, 100);
    snapshot = state.GetSnapshot();
    CheckLeader(*snapshot, SelfVDiskId, 6, 100);
    UNIT_ASSERT_VALUES_EQUAL(snapshot->QuorumEpoch, 1u);
    UNIT_ASSERT(!snapshot->HasQuorum);

    Remove(state, SelfVDiskId, 6, 100);
    Elect(state, SelfVDiskId, 6, 100);
    UNIT_ASSERT(!state.GetSnapshot()->LeaderToken);

    auto nextGeneration = MakeRemoteVDiskId(8);
    auto nextSelf = SelfVDiskId;
    ++nextSelf.GroupGeneration;
    state.AdvanceGeneration(nextSelf);
    Elect(state, nextGeneration, 1, 700);
    Elect(state, MakeRemoteVDiskId(7), 100, 800);
    CheckLeader(*state.GetSnapshot(), nextGeneration, 1, 700);
}

Y_UNIT_TEST(VDiskStateCollectionIsLimitedToCurrentSelfLeadership) {
    TVDiskLeaderState state(SelfVDiskId);
    state.Handle(TEvVDiskLeaderVDiskConnected(SelfVDiskId, 100, 1, 1, MakeState(EVDiskStatus::READY), TestConnectionCookie));
    UNIT_ASSERT(state.GetSnapshot()->VDiskStates.empty());

    const TVDiskID remoteLeader = MakeRemoteVDiskId();
    Elect(state, remoteLeader, 3, 300);
    state.Handle(TEvVDiskLeaderVDiskConnected(PeerVDiskId, 200, 1, 1, MakeState(EVDiskStatus::READY), TestConnectionCookie));
    state.Handle(TEvVDiskLeaderVDiskStateChanged(PeerVDiskId, 200, 1, 2, MakeState(EVDiskStatus::ERROR)));
    UNIT_ASSERT(state.GetSnapshot()->VDiskStates.empty());

    Remove(state, remoteLeader, 3, 300);
    Elect(state, SelfVDiskId, 4);
    state.Handle(TEvVDiskLeaderVDiskConnected(SelfVDiskId, 100, 1, 1, MakeState(EVDiskStatus::READY), TestConnectionCookie));
    state.Handle(TEvVDiskLeaderVDiskConnected(PeerVDiskId, 200, 1, 1, MakeState(EVDiskStatus::REPLICATING), TestConnectionCookie));
    auto wrongGeneration = OtherPeerVDiskId;
    ++wrongGeneration.GroupGeneration;
    state.Handle(TEvVDiskLeaderVDiskConnected(wrongGeneration, 300, 1, 1, MakeState(EVDiskStatus::READY), TestConnectionCookie));

    auto snapshot = state.GetSnapshot();
    UNIT_ASSERT_VALUES_EQUAL(snapshot->VDiskStates.size(), 2u);
    const auto& self = snapshot->VDiskStates.at(TVDiskIdShort(SelfVDiskId));
    const auto& peer = snapshot->VDiskStates.at(TVDiskIdShort(PeerVDiskId));
    UNIT_ASSERT_VALUES_EQUAL(self.VDiskId, SelfVDiskId);
    UNIT_ASSERT_VALUES_EQUAL(peer.VDiskId, PeerVDiskId);
    UNIT_ASSERT(self.Connected);
    UNIT_ASSERT(peer.Connected);
    CheckState(self.State, EVDiskStatus::READY);
    CheckState(peer.State, EVDiskStatus::REPLICATING);
}

Y_UNIT_TEST(ConnectionRunEpochAndStateSequenceFencing) {
    TVDiskLeaderState state(SelfVDiskId);
    Elect(state);
    state.Handle(TEvVDiskLeaderVDiskConnected(PeerVDiskId, 200, 7, 10, MakeState(EVDiskStatus::READY), TestConnectionCookie));

    auto snapshot = state.GetSnapshot();
    auto record = snapshot->VDiskStates.at(TVDiskIdShort(PeerVDiskId));
    UNIT_ASSERT(record.Connected);
    UNIT_ASSERT_VALUES_EQUAL(record.RunGuid, 200u);
    UNIT_ASSERT_VALUES_EQUAL(record.ConnectionEpoch, 7u);
    UNIT_ASSERT_VALUES_EQUAL(record.StateSeq, 10u);
    CheckState(record.State, EVDiskStatus::READY);

    state.Handle(TEvVDiskLeaderVDiskConnected(PeerVDiskId, 200, 7, 99, MakeState(EVDiskStatus::ERROR), TestConnectionCookie));
    state.Handle(TEvVDiskLeaderVDiskStateChanged(PeerVDiskId, 200, 7, 11, MakeState(EVDiskStatus::REPLICATING)));
    state.Handle(TEvVDiskLeaderVDiskStateChanged(PeerVDiskId, 200, 7, 11, MakeState(EVDiskStatus::ERROR)));
    state.Handle(TEvVDiskLeaderVDiskStateChanged(PeerVDiskId, 200, 7, 10, MakeState(EVDiskStatus::ERROR)));
    state.Handle(TEvVDiskLeaderVDiskStateChanged(PeerVDiskId, 201, 7, 12, MakeState(EVDiskStatus::ERROR)));
    state.Handle(TEvVDiskLeaderVDiskStateChanged(PeerVDiskId, 200, 6, 12, MakeState(EVDiskStatus::ERROR)));
    snapshot = state.GetSnapshot();
    record = snapshot->VDiskStates.at(TVDiskIdShort(PeerVDiskId));
    UNIT_ASSERT_VALUES_EQUAL(record.StateSeq, 11u);
    CheckState(record.State, EVDiskStatus::REPLICATING);

    state.Handle(TEvVDiskLeaderVDiskDisconnected(PeerVDiskId, 201, 7));
    state.Handle(TEvVDiskLeaderVDiskDisconnected(PeerVDiskId, 200, 6));
    UNIT_ASSERT(state.GetSnapshot()->VDiskStates.at(TVDiskIdShort(PeerVDiskId)).Connected);

    state.Handle(TEvVDiskLeaderVDiskDisconnected(PeerVDiskId, 200, 7));
    state.Handle(TEvVDiskLeaderVDiskStateChanged(PeerVDiskId, 200, 7, 12, MakeState(EVDiskStatus::ERROR)));
    snapshot = state.GetSnapshot();
    record = snapshot->VDiskStates.at(TVDiskIdShort(PeerVDiskId));
    UNIT_ASSERT(!record.Connected);
    UNIT_ASSERT_VALUES_EQUAL(record.StateSeq, 11u);
    CheckState(record.State, EVDiskStatus::REPLICATING);

    state.Handle(TEvVDiskLeaderVDiskConnected(PeerVDiskId, 300, 8, 1, MakeState(EVDiskStatus::ERROR), TestConnectionCookie));
    state.Handle(TEvVDiskLeaderVDiskDisconnected(PeerVDiskId, 200, 7));
    state.Handle(TEvVDiskLeaderVDiskStateChanged(PeerVDiskId, 200, 7, 100, MakeState(EVDiskStatus::READY)));
    snapshot = state.GetSnapshot();
    record = snapshot->VDiskStates.at(TVDiskIdShort(PeerVDiskId));
    UNIT_ASSERT(record.Connected);
    UNIT_ASSERT_VALUES_EQUAL(record.RunGuid, 300u);
    UNIT_ASSERT_VALUES_EQUAL(record.ConnectionEpoch, 8u);
    UNIT_ASSERT_VALUES_EQUAL(record.StateSeq, 1u);
    CheckState(record.State, EVDiskStatus::ERROR);

    state.Handle(TEvVDiskLeaderVDiskConnected(PeerVDiskId, 200, 7, 100, MakeState(EVDiskStatus::READY), TestConnectionCookie));
    snapshot = state.GetSnapshot();
    record = snapshot->VDiskStates.at(TVDiskIdShort(PeerVDiskId));
    UNIT_ASSERT_VALUES_EQUAL(record.RunGuid, 300u);
    UNIT_ASSERT_VALUES_EQUAL(record.ConnectionEpoch, 8u);
    CheckState(record.State, EVDiskStatus::ERROR);
}

Y_UNIT_TEST(GenerationAdvanceClearsStateAndFencesOldGeneration) {
    auto nextSelf = SelfVDiskId;
    ++nextSelf.GroupGeneration;
    auto nextPeer = PeerVDiskId;
    ++nextPeer.GroupGeneration;

    TVDiskLeaderState state(SelfVDiskId);
    Elect(state);
    ChangeQuorum(state, 1, {SelfVDiskId, PeerVDiskId}, true);
    state.Handle(TEvVDiskLeaderVDiskConnected(PeerVDiskId, 200, 1, 10, MakeState(EVDiskStatus::READY), TestConnectionCookie));

    state.AdvanceGeneration(nextSelf);
    auto snapshot = state.GetSnapshot();
    UNIT_ASSERT(!snapshot->LeaderToken);
    UNIT_ASSERT_VALUES_EQUAL(snapshot->QuorumEpoch, 0u);
    UNIT_ASSERT(snapshot->ConnectedVDisks.empty());
    UNIT_ASSERT(!snapshot->HasQuorum);
    UNIT_ASSERT(snapshot->VDiskStates.empty());

    Elect(state, SelfVDiskId, 100, 900);
    UNIT_ASSERT(!state.GetSnapshot()->LeaderToken);

    Elect(state, nextSelf, 1, 101);
    state.Handle(TEvVDiskLeaderVDiskConnected(nextSelf, 101, 1, 1, MakeState(EVDiskStatus::READY), TestConnectionCookie));
    state.Handle(TEvVDiskLeaderVDiskConnected(nextPeer, 201, 1, 1, MakeState(EVDiskStatus::REPLICATING), TestConnectionCookie));
    state.Handle(TEvVDiskLeaderVDiskConnected(PeerVDiskId, 200, 2, 20, MakeState(EVDiskStatus::ERROR), TestConnectionCookie));
    state.Handle(TEvVDiskLeaderVDiskStateChanged(PeerVDiskId, 200, 2, 21, MakeState(EVDiskStatus::ERROR)));

    snapshot = state.GetSnapshot();
    CheckLeader(*snapshot, nextSelf, 1, 101);
    UNIT_ASSERT_VALUES_EQUAL(snapshot->VDiskStates.size(), 2u);
    UNIT_ASSERT(snapshot->VDiskStates.contains(TVDiskIdShort(nextSelf)));
    UNIT_ASSERT(snapshot->VDiskStates.contains(TVDiskIdShort(nextPeer)));
    CheckState(snapshot->VDiskStates.at(TVDiskIdShort(nextSelf)).State, EVDiskStatus::READY);
    CheckState(snapshot->VDiskStates.at(TVDiskIdShort(nextPeer)).State, EVDiskStatus::REPLICATING);

    Elect(state, MakeRemoteVDiskId(7), 100, 800);
    CheckLeader(*state.GetSnapshot(), nextSelf, 1, 101);
}

Y_UNIT_TEST(SkeletonStateResultCarriesImmutableSnapshot) {
    TVDiskLeaderState state(SelfVDiskId);
    Elect(state);
    auto initial = state.GetSnapshot();

    TEvGetSkeletonStateResult result{TActorId()};
    UNIT_ASSERT(!result.LeaderState);
    result.LeaderState = initial;

    ChangeQuorum(state, 1, {SelfVDiskId, PeerVDiskId}, true);
    auto current = state.GetSnapshot();
    UNIT_ASSERT_VALUES_EQUAL(initial->QuorumEpoch, 0u);
    UNIT_ASSERT(!initial->HasQuorum);
    UNIT_ASSERT_VALUES_EQUAL(result.LeaderState->QuorumEpoch, 0u);
    UNIT_ASSERT_VALUES_EQUAL(current->QuorumEpoch, 1u);
    UNIT_ASSERT(current->HasQuorum);
    CheckLeader(*result.LeaderState, SelfVDiskId, 3, 100);
}

} // Y_UNIT_TEST_SUITE(VDiskLeaderState)

} // namespace NKikimr
