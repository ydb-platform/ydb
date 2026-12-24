#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo.h>
#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk.h>
#include <ydb/core/blobstorage/vdisk/common/blobstorage_dblogcutter.h>
#include <ydb/core/blobstorage/vdisk/metadata/metadata_actor.h>
#include <ydb/core/testlib/actors/test_runtime.h>
#include <ydb/core/testlib/basics/appdata.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr {
namespace {

using TElectionState = NKikimrVDiskData::TElectionState;
using TMetadataEntryPoint = NKikimrVDiskData::TMetadataEntryPoint;

TElectionState MakeElectionState(ui64 term, ui64 runGuid) {
    TElectionState state;
    state.SetGroupId(42);
    state.SetGroupGeneration(3);
    state.SetCurrentTerm(term);
    state.MutableVotedFor()->SetGroupID(42);
    state.MutableVotedFor()->SetGroupGeneration(3);
    state.MutableVotedFor()->SetRing(1);
    state.MutableVotedFor()->SetDomain(2);
    state.MutableVotedFor()->SetVDisk(3);
    state.SetCandidateRunGuid(runGuid);
    return state;
}

struct TMetadataActorFixture {
    TTestActorRuntime Runtime;
    TActorId LoggerId;
    TActorId LogCutterId;
    TActorId MetadataActorId;

    explicit TMetadataActorFixture(bool writeMetadata, const TMetadataEntryPoint& entryPoint = {})
    {
        Runtime.Initialize(TAppPrepare().Unwrap());
        LoggerId = Runtime.AllocateEdgeActor();
        LogCutterId = Runtime.AllocateEdgeActor();

        auto groupInfo = MakeIntrusive<TBlobStorageGroupInfo>(TBlobStorageGroupType::ErasureNone);
        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        auto vctx = MakeIntrusive<TVDiskContext>(TActorId(), groupInfo->PickTopology(), counters,
            TVDiskID(0, 1, 0, 0, 0), nullptr, NPDisk::DEVICE_TYPE_UNKNOWN);
        auto lsnMngr = MakeIntrusive<TLsnMngr>(ui64(0), ui64(0), false);
        auto pdiskParams = MakeIntrusive<TPDiskParams>(NPDisk::TOwner(1), 1u, 0u, 128u << 20, 4096u,
            0u, 1000000000u, 1000000000u, 65536u, 65536u, 65536u, NPDisk::DEVICE_TYPE_UNKNOWN,
            false, 4096u);
        auto pdiskCtx = std::make_shared<TPDiskCtx>(pdiskParams, TActorId(), TString());
        auto logCtx = MakeIntrusive<TVDiskLogContext>(vctx, lsnMngr, pdiskCtx, LoggerId, LogCutterId,
            writeMetadata);
        MetadataActorId = Runtime.Register(CreateMetadataActor(logCtx, entryPoint));
    }

    void Send(const TActorId& sender, TEvCommitVDiskMetadata* event, ui64 cookie = 0) {
        Runtime.Send(IEventHandle::Create(MetadataActorId, sender, event, 0, cookie));
    }

    NPDisk::TEvLog::TPtr GrabLog() {
        return Runtime.GrabEdgeEventRethrow<NPDisk::TEvLog>(LoggerId, TDuration::Seconds(5));
    }

    TEvCommitVDiskMetadataDone::TPtr GrabDone(const TActorId& sender) {
        return Runtime.GrabEdgeEventRethrow<TEvCommitVDiskMetadataDone>(sender, TDuration::Seconds(5));
    }

    void Complete(const NPDisk::TEvLog::TPtr& log) {
        auto result = NActors::MakeEventUnique<NPDisk::TEvLogResult>(NKikimrProto::OK, 0, TString(), 0);
        result->Results.emplace_back(log->Get()->Lsn, log->Get()->Cookie);
        Runtime.Send(MetadataActorId, LoggerId, result.release());
    }

    TMetadataEntryPoint Decode(const NPDisk::TEvLog::TPtr& log) {
        TMetadataEntryPoint entryPoint;
        UNIT_ASSERT(entryPoint.ParseFromArray(log->Get()->Data.GetData(), log->Get()->Data.GetSize()));
        return entryPoint;
    }

    void AssertNoEvents(const TActorId& edgeActor) {
        auto events = Runtime.CaptureMailboxEvents(edgeActor.Hint(), edgeActor.NodeId());
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 0);
    }
};

Y_UNIT_TEST_SUITE(TMetadataElection) {

Y_UNIT_TEST(LegacyAndElectionRoundTrip) {
    TMetadataEntryPoint legacy;
    legacy.SetHullCompLevel0MaxSstsAtOnce(7);
    legacy.SetHullCompSortedPartsNum(11);

    TMetadataEntryPoint decoded;
    UNIT_ASSERT(decoded.ParseFromString(legacy.SerializeAsString()));
    UNIT_ASSERT(!decoded.HasElection());
    UNIT_ASSERT_VALUES_EQUAL(decoded.GetHullCompLevel0MaxSstsAtOnce(), 7);
    UNIT_ASSERT_VALUES_EQUAL(decoded.GetHullCompSortedPartsNum(), 11);

    TElectionState empty;
    UNIT_ASSERT_VALUES_EQUAL(empty.GetGroupId(), 0);
    UNIT_ASSERT_VALUES_EQUAL(empty.GetGroupGeneration(), 0);
    UNIT_ASSERT_VALUES_EQUAL(empty.GetCurrentTerm(), 0);
    UNIT_ASSERT(!empty.HasVotedFor());
    UNIT_ASSERT_VALUES_EQUAL(empty.GetCandidateRunGuid(), 0);

    legacy.MutableElection()->CopyFrom(MakeElectionState(19, 123456789));
    UNIT_ASSERT(decoded.ParseFromString(legacy.SerializeAsString()));
    UNIT_ASSERT(decoded.HasElection());
    const auto& election = decoded.GetElection();
    UNIT_ASSERT_VALUES_EQUAL(election.GetGroupId(), 42);
    UNIT_ASSERT_VALUES_EQUAL(election.GetGroupGeneration(), 3);
    UNIT_ASSERT_VALUES_EQUAL(election.GetCurrentTerm(), 19);
    UNIT_ASSERT_VALUES_EQUAL(election.GetCandidateRunGuid(), 123456789);
    UNIT_ASSERT_VALUES_EQUAL(election.GetVotedFor().GetGroupID(), 42);
    UNIT_ASSERT_VALUES_EQUAL(election.GetVotedFor().GetGroupGeneration(), 3);
    UNIT_ASSERT_VALUES_EQUAL(election.GetVotedFor().GetRing(), 1);
    UNIT_ASSERT_VALUES_EQUAL(election.GetVotedFor().GetDomain(), 2);
    UNIT_ASSERT_VALUES_EQUAL(election.GetVotedFor().GetVDisk(), 3);
}

TVDiskGroupConfig ConfigFor(EMirror3dcGroupState state, ui32 generation, ui64 guid = 123) {
    const TBlobStorageGroupInfo base(TBlobStorageGroupType::ErasureMirror3dc, 1, 3, 3);
    TBlobStorageGroupInfo::TDynamicInfo dynamic(base.GroupID, generation);
    dynamic.ServiceIdForOrderNumber = base.GetDynamicInfo().ServiceIdForOrderNumber;
    dynamic.Mirror3dcState = {state, *GetMirror3dcRealmStates(state)};
    const TBlobStorageGroupInfo info(base.PickTopology(), std::move(dynamic), {}, {}, NPDisk::DEVICE_TYPE_UNKNOWN);
    return MakeVDiskGroupConfig(info, guid);
}

Y_UNIT_TEST(OnlySurvivingSourcesUntilDurableSync) {
    using G = NKikimrBlobStorage::TGroupState;
    for (auto from : {G::DC_SOLO_RECOVERY_INV1, G::DC_SOLO_RECOVERY_INV2}) {
        auto disk = ConfigFor(from, 10);
        MarkMetadataSynced(disk);
        for (ui32 generation : {11u, 11u, 12u, 13u, 13u}) {
            TVDiskGroupConfig restored;
            UNIT_ASSERT(restored.ParseFromString(disk.SerializeAsString()));
            auto next = ConfigFor(G::DC_FAILURE_INV1, generation);
            UNIT_ASSERT(CanStartWithGroupConfig(restored, next));
            PrepareMetadataSync(restored, next);
            UNIT_ASSERT_VALUES_EQUAL(next.GetMetadataGeneration(), 10);
            UNIT_ASSERT_VALUES_EQUAL(next.GetMetadataSourceRealms(), 0b001u);
            UNIT_ASSERT_VALUES_EQUAL(NeedsMetadataSnapshot(next), generation > 11);
            UNIT_ASSERT(CanConfirmLocalFinal(next, 0));
            // The rejoined realm may confirm its GUID before inheriting metadata.
            UNIT_ASSERT(CanConfirmLocalFinal(next, 1));
            disk = std::move(next);
        }
        MarkMetadataSynced(disk);
        auto restart = ConfigFor(G::DC_FAILURE_INV1, 13);
        PrepareMetadataSync(disk, restart);
        UNIT_ASSERT_VALUES_EQUAL(restart.GetMetadataGeneration(), 13);
        UNIT_ASSERT_VALUES_EQUAL(restart.GetMetadataSourceRealms(), 0b011u);
        UNIT_ASSERT(!NeedsMetadataSnapshot(restart));
        UNIT_ASSERT(CanConfirmLocalFinal(restart, 1));
        UNIT_ASSERT(!CanConfirmLocalFinal(restart, 2));
    }
}

Y_UNIT_TEST(EveryTransitionUsesPhysicalIncludedIntersection) {
    for (const auto& edge : Mirror3dcAllowedGroupTransitions) {
        auto before = ConfigFor(edge.From, 7);
        MarkMetadataSynced(before);
        auto after = ConfigFor(edge.To, 8);
        PrepareMetadataSync(before, after);
        ui32 expected = 0;
        for (ui32 realm = 0; realm < 3; ++realm) {
            if (IsIncluded(before.GetCurrentGroup().GetRings(realm).GetState())
                    && IsIncluded(after.GetCurrentGroup().GetRings(realm).GetState())) {
                expected |= 1u << realm;
            }
        }
        UNIT_ASSERT(expected);
        UNIT_ASSERT_VALUES_EQUAL(after.GetMetadataSourceRealms(), expected);
        UNIT_ASSERT_VALUES_EQUAL(after.GetMetadataGeneration(), 7);
    }
}

Y_UNIT_TEST(IntactGapAllowsGuidConfirmationButStillRequiresSnapshot) {
    using G = NKikimrBlobStorage::TGroupState;
    auto before = ConfigFor(G::DC_FAILURE, 10);
    MarkMetadataSynced(before);
    auto check = [&](TVDiskGroupConfig next) {
        PrepareMetadataSync(before, next);
        UNIT_ASSERT(!next.HasMetadataGeneration());
        UNIT_ASSERT(!next.HasMetadataSourceRealms());
        UNIT_ASSERT(NeedsMetadataSnapshot(next));
        UNIT_ASSERT(!CanConfirmLocalFinal(next, 0));
        auto restart = next;
        restart.SetIncarnationGuid(123);
        PrepareMetadataSync(next, restart);
        UNIT_ASSERT(!CanConfirmLocalFinal(restart, 0));
    };
    auto gap = ConfigFor(G::DC_FAILURE_INV1, 12);
    PrepareMetadataSync(before, gap);
    for (ui32 generation : {12u, 13u}) {
        auto restarted = ConfigFor(G::DC_FAILURE_INV1, generation);
        PrepareMetadataSync(gap, restarted);
        UNIT_ASSERT_VALUES_EQUAL(restarted.GetMetadataGeneration(), 10);
        UNIT_ASSERT(!restarted.HasMetadataSourceRealms());
        UNIT_ASSERT(NeedsMetadataSnapshot(restarted));
        UNIT_ASSERT(CanConfirmLocalFinal(restarted, 0));
        gap = std::move(restarted);
    }
    check(ConfigFor(G::DC_FAILURE_INV1, 11, 456)); // new incarnation
    auto moved = ConfigFor(G::DC_FAILURE_INV1, 11);
    moved.MutableCurrentGroup()->MutableRings(0)->MutableFailDomains(0)->MutableVDiskLocations(0)->SetVDiskSlotID(7);
    check(moved);
    UNIT_ASSERT(!CanStartWithGroupConfig(before, ConfigFor(G::DC_FAILURE, 9)));
    UNIT_ASSERT(!CanStartWithGroupConfig(before, ConfigFor(G::DC_FAILURE_INV1, 10)));
    auto substituted = before;
    substituted.MutableCurrentGroup()->MutableRings(0)->MutableFailDomains(0)->MutableVDiskLocations(0)->SetNodeID(55);
    UNIT_ASSERT(!CanStartWithGroupConfig(before, substituted));
    auto wipe = ConfigFor(G::DC_FAILURE_INV1, 11);
    PrepareMetadataSync({}, wipe);
    UNIT_ASSERT(NeedsMetadataSnapshot(wipe));
    UNIT_ASSERT(!CanConfirmLocalFinal(wipe, 0));
    auto first = ConfigFor(G::NORMAL, 1);
    UNIT_ASSERT(!NeedsMetadataSnapshot(first));
    UNIT_ASSERT_VALUES_EQUAL(first.GetMetadataSourceRealms(), 0b111u);
}

Y_UNIT_TEST(LocalFinalSurvivesGapBeforeFirstMetadataCheckpoint) {
    using G = NKikimrBlobStorage::TGroupState;
    auto disk = ConfigFor(G::NORMAL, 1);
    for (ui32 generation : {3u, 3u, 4u}) {
        auto current = ConfigFor(G::DC_FAILURE_INV1, generation);
        PrepareMetadataSync(disk, current);
        UNIT_ASSERT(!current.HasMetadataGeneration() && !current.HasMetadataSourceRealms());
        UNIT_ASSERT(NeedsMetadataSnapshot(current));
        UNIT_ASSERT(CanConfirmLocalFinal(current, 0));
        UNIT_ASSERT(!CanConfirmLocalFinal(current, 2));
        disk = std::move(current);
    }
}

Y_UNIT_TEST(ElectionCommitPreservesMetadataCheckpoint) {
    using G = NKikimrBlobStorage::TGroupState;
    TMetadataActorFixture fixture(true);
    const auto sender = fixture.Runtime.AllocateEdgeActor();
    auto previous = ConfigFor(G::DC_SOLO_RECOVERY_INV1, 10);
    MarkMetadataSynced(previous);
    auto* msg = NActors::NewEvent<TEvCommitVDiskMetadata>();
    msg->GroupConfig = ConfigFor(G::DC_FAILURE_INV1, 11);
    PrepareMetadataSync(previous, *msg->GroupConfig);
    fixture.Send(sender, msg, 1);
    auto first = fixture.GrabLog();
    const auto pending = fixture.Decode(first).GetGroupConfig();
    UNIT_ASSERT_VALUES_EQUAL(pending.GetMetadataSourceRealms(), 1);
    UNIT_ASSERT_VALUES_EQUAL(pending.GetMetadataGeneration(), 10);

    auto* synced = NActors::NewEvent<TEvCommitVDiskMetadata>();
    synced->GroupConfig = pending;
    MarkMetadataSynced(*synced->GroupConfig);
    fixture.Send(sender, synced, 2);
    fixture.Send(sender, NActors::NewEvent<TEvCommitVDiskMetadata>(MakeElectionState(5, 100)), 3);
    fixture.Complete(first);
    UNIT_ASSERT_VALUES_EQUAL(fixture.GrabDone(sender)->Cookie, 1);
    auto second = fixture.GrabLog();
    const auto committed = fixture.Decode(second).GetGroupConfig();
    UNIT_ASSERT_VALUES_EQUAL(committed.GetMetadataSourceRealms(), 3);
    UNIT_ASSERT_VALUES_EQUAL(committed.GetMetadataGeneration(), 11);
    UNIT_ASSERT_VALUES_EQUAL(committed.GetIncarnationGuid(), 123);
    UNIT_ASSERT_VALUES_EQUAL(committed.GetCurrentGroup().GetGroupGeneration(), 11);
    fixture.Complete(second);
    UNIT_ASSERT_VALUES_EQUAL(fixture.GrabDone(sender)->Cookie, 2);
    auto third = fixture.GrabLog();
    const auto entry = fixture.Decode(third);
    UNIT_ASSERT_VALUES_EQUAL(entry.GetElection().GetCurrentTerm(), 5);
    UNIT_ASSERT_VALUES_EQUAL(entry.GetGroupConfig().SerializeAsString(), committed.SerializeAsString());
    fixture.Complete(third);
    UNIT_ASSERT_VALUES_EQUAL(fixture.GrabDone(sender)->Cookie, 3);
}

Y_UNIT_TEST(UpdatesAreCommittedFifo) {
    TMetadataEntryPoint initial;
    initial.SetHullCompLevel0MaxSstsAtOnce(7);
    initial.SetHullCompSortedPartsNum(11);
    TMetadataActorFixture fixture(true, initial);
    const auto firstSender = fixture.Runtime.AllocateEdgeActor();
    const auto secondSender = fixture.Runtime.AllocateEdgeActor();

    fixture.Send(firstSender, NActors::NewEvent<TEvCommitVDiskMetadata>(MakeElectionState(5, 100)), 1001);
    auto firstLog = fixture.GrabLog();
    fixture.Send(secondSender, NActors::NewEvent<TEvCommitVDiskMetadata>(MakeElectionState(6, 200)), 1002);
    fixture.AssertNoEvents(fixture.LoggerId);
    fixture.AssertNoEvents(firstSender);
    fixture.AssertNoEvents(secondSender);

    auto firstWritten = fixture.Decode(firstLog);
    UNIT_ASSERT_VALUES_EQUAL(firstWritten.GetHullCompLevel0MaxSstsAtOnce(), 7);
    UNIT_ASSERT_VALUES_EQUAL(firstWritten.GetHullCompSortedPartsNum(), 11);
    UNIT_ASSERT_VALUES_EQUAL(firstWritten.GetElection().GetCurrentTerm(), 5);
    UNIT_ASSERT_VALUES_EQUAL(firstWritten.GetElection().GetCandidateRunGuid(), 100);

    fixture.Complete(firstLog);
    auto firstDone = fixture.GrabDone(firstSender);
    UNIT_ASSERT_VALUES_EQUAL(firstDone->Get()->Status, NKikimrProto::OK);
    UNIT_ASSERT_VALUES_EQUAL(firstDone->Cookie, 1001);
    fixture.AssertNoEvents(secondSender);

    auto secondLog = fixture.GrabLog();
    auto secondWritten = fixture.Decode(secondLog);
    UNIT_ASSERT_VALUES_EQUAL(secondWritten.GetHullCompLevel0MaxSstsAtOnce(), 7);
    UNIT_ASSERT_VALUES_EQUAL(secondWritten.GetHullCompSortedPartsNum(), 11);
    UNIT_ASSERT_VALUES_EQUAL(secondWritten.GetElection().GetCurrentTerm(), 6);
    UNIT_ASSERT_VALUES_EQUAL(secondWritten.GetElection().GetCandidateRunGuid(), 200);

    fixture.Complete(secondLog);
    auto secondDone = fixture.GrabDone(secondSender);
    UNIT_ASSERT_VALUES_EQUAL(secondDone->Get()->Status, NKikimrProto::OK);
    UNIT_ASSERT_VALUES_EQUAL(secondDone->Cookie, 1002);
    fixture.AssertNoEvents(fixture.LoggerId);
}

Y_UNIT_TEST(CutOnlyWriteDoesNotAcknowledgeQueuedElection) {
    TMetadataActorFixture fixture(true);
    const auto sender = fixture.Runtime.AllocateEdgeActor();

    fixture.Runtime.Send(IEventHandle::Create(fixture.MetadataActorId, fixture.LogCutterId,
        NActors::NewEvent<NPDisk::TEvCutLog>(1, 0, 1, 0, 0, 0, 0)));
    auto cutLog = fixture.GrabLog();
    UNIT_ASSERT(!fixture.Decode(cutLog).HasElection());

    fixture.Send(sender, NActors::NewEvent<TEvCommitVDiskMetadata>(MakeElectionState(5, 100)), 1001);
    fixture.AssertNoEvents(sender);
    fixture.Complete(cutLog);
    fixture.AssertNoEvents(sender);

    auto electionLog = fixture.GrabLog();
    UNIT_ASSERT_VALUES_EQUAL(fixture.Decode(electionLog).GetElection().GetCurrentTerm(), 5u);
    fixture.Complete(electionLog);
    auto done = fixture.GrabDone(sender);
    UNIT_ASSERT_VALUES_EQUAL(done->Get()->Status, NKikimrProto::OK);
    UNIT_ASSERT_VALUES_EQUAL(done->Cookie, 1001u);
}

Y_UNIT_TEST(CutDuringElectionWriteReachesRequestedLsn) {
    TMetadataActorFixture fixture(true);
    const auto sender = fixture.Runtime.AllocateEdgeActor();
    fixture.Send(sender, NActors::NewEvent<TEvCommitVDiskMetadata>(MakeElectionState(5, 100)), 1001);
    auto election = fixture.GrabLog();
    const ui64 lsn = election->Get()->Lsn;
    for (ui64 cut : {lsn + 1, lsn}) {
        fixture.Runtime.Send(fixture.MetadataActorId, fixture.LogCutterId,
            NActors::NewEvent<NPDisk::TEvCutLog>(1, 0, cut, 0, 0, 0, 0));
    }
    fixture.AssertNoEvents(fixture.LoggerId);

    fixture.Complete(election);
    UNIT_ASSERT_VALUES_EQUAL(fixture.GrabDone(sender)->Cookie, 1001u);
    auto first = fixture.Runtime.GrabEdgeEventRethrow<TEvVDiskCutLog>(fixture.LogCutterId, TDuration::Seconds(5));
    UNIT_ASSERT(first);
    UNIT_ASSERT_VALUES_EQUAL(first->Get()->LastKeepLsn, lsn);
    auto next = fixture.GrabLog();
    UNIT_ASSERT(next);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Decode(next).GetElection().GetCurrentTerm(), 5u);
    fixture.Complete(next);
    auto last = fixture.Runtime.GrabEdgeEventRethrow<TEvVDiskCutLog>(fixture.LogCutterId, TDuration::Seconds(5));
    UNIT_ASSERT(last);
    UNIT_ASSERT(last->Get()->LastKeepLsn >= lsn + 1);
    fixture.AssertNoEvents(fixture.LoggerId);
    fixture.AssertNoEvents(sender);
}

Y_UNIT_TEST(EmptyStartupCommitKeepsExistingBehavior) {
    TMetadataEntryPoint initial;
    initial.SetHullCompLevel0MaxSstsAtOnce(7);
    TMetadataActorFixture fixture(true, initial);
    const auto sender = fixture.Runtime.AllocateEdgeActor();

    fixture.Send(sender, NActors::NewEvent<TEvCommitVDiskMetadata>());
    auto log = fixture.GrabLog();
    fixture.AssertNoEvents(sender);
    auto written = fixture.Decode(log);
    UNIT_ASSERT_VALUES_EQUAL(written.GetHullCompLevel0MaxSstsAtOnce(), 7);
    UNIT_ASSERT(!written.HasElection());

    fixture.Complete(log);
    auto done = fixture.GrabDone(sender);
    UNIT_ASSERT_VALUES_EQUAL(done->Get()->Status, NKikimrProto::OK);
    UNIT_ASSERT_VALUES_EQUAL(done->Cookie, 0);
    fixture.AssertNoEvents(fixture.LoggerId);
}

Y_UNIT_TEST(DisabledWritesRejectElectionUpdate) {
    TMetadataActorFixture fixture(false);
    const auto sender = fixture.Runtime.AllocateEdgeActor();

    fixture.Send(sender, NActors::NewEvent<TEvCommitVDiskMetadata>());
    auto startupDone = fixture.GrabDone(sender);
    UNIT_ASSERT_VALUES_EQUAL(startupDone->Get()->Status, NKikimrProto::OK);
    UNIT_ASSERT_VALUES_EQUAL(startupDone->Cookie, 0);

    fixture.Send(sender, NActors::NewEvent<TEvCommitVDiskMetadata>(MakeElectionState(5, 100)), 1001);
    auto electionDone = fixture.GrabDone(sender);
    UNIT_ASSERT_VALUES_EQUAL(electionDone->Get()->Status, NKikimrProto::ERROR);
    UNIT_ASSERT_VALUES_EQUAL(electionDone->Cookie, 1001);
    fixture.AssertNoEvents(fixture.LoggerId);
}

} // Y_UNIT_TEST_SUITE(TMetadataElection)
} // namespace
} // namespace NKikimr
