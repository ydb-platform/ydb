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
    UNIT_ASSERT(!decoded.HasGroupConfig());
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

Y_UNIT_TEST(GroupConfigRejectsRollbackAndSubstitution) {
    const TBlobStorageGroupInfo info(TBlobStorageGroupType::ErasureMirror3dc, 1, 3, 3);
    auto stored = MakeVDiskGroupConfig(info, 123);
    stored.SetMetadataGeneration(6);
    stored.MutableGroup()->SetGroupGeneration(7);
    auto next = stored;
    next.SetMetadataGeneration(7);
    UNIT_ASSERT(CanStartWithGroupConfig(stored, next));
    next.MutableGroup()->SetGroupGeneration(6);
    UNIT_ASSERT(!CanStartWithGroupConfig(stored, next));
    next = stored;
    next.MutableGroup()->SetMirror3dcState(NKikimrBlobStorage::TGroupState::DC_FAILURE);
    UNIT_ASSERT(!CanStartWithGroupConfig(stored, next));
    next = stored;
    next.MutableGroup()->MutableRings(0)->SetState(NKikimrBlobStorage::TDataCenterState::LEAVING);
    UNIT_ASSERT(!CanStartWithGroupConfig(stored, next));
    next = stored;
    next.MutableGroup()->MutableRings(2)->MutableFailDomains(1)->MutableVDiskLocations(0)->SetVDiskSlotID(42);
    UNIT_ASSERT(!CanStartWithGroupConfig(stored, next));
    next.MutableGroup()->SetGroupGeneration(8);
    UNIT_ASSERT(CanStartWithGroupConfig(stored, next));
    next.MutableGroup()->SetGroupID(42);
    UNIT_ASSERT(!CanStartWithGroupConfig(stored, next));
}

TVDiskGroupConfig MirrorConfig(ui32 generation, EMirror3dcGroupState state, ui64 guid = 123) {
    TVDiskGroupConfig config;
    config.SetIncarnationGuid(guid);
    auto* group = config.MutableGroup();
    group->SetGroupID(42);
    group->SetGroupGeneration(generation);
    group->SetErasureSpecies(TBlobStorageGroupType::ErasureMirror3dc);
    group->SetMirror3dcState(state);
    const auto roles = *GetMirror3dcRealmStates(state);
    for (auto role : roles) {
        group->AddRings()->SetState(role);
    }
    return config;
}

Y_UNIT_TEST(FirstSyncAfterRejoinSurvivesConfigCommitAndRestart) {
    using G = NKikimrBlobStorage::TGroupState;
    for (auto from : {G::DC_SOLO_RECOVERY_INV1, G::DC_SOLO_RECOVERY_INV2}) {
        auto stored = MirrorConfig(11, from);
        stored.SetMetadataGeneration(11);
        stored.SetRequireTwoRealmSync(false);
        auto next = MirrorConfig(12, G::DC_FAILURE_INV1);
        PrepareMetadataSync(stored, next, 1, true);
        UNIT_ASSERT(next.GetRequireTwoRealmSync());
        UNIT_ASSERT(!CanConfirmLocalFinal(next));
        UNIT_ASSERT_VALUES_EQUAL(next.GetMetadataGeneration(), 11);
        auto restart = [&](const TVDiskGroupConfig& saved, ui64 guid = 123) {
            auto current = MirrorConfig(12, G::DC_FAILURE_INV1, guid);
            PrepareMetadataSync(saved, current, 1, false);
            return current;
        };
        auto recovered = restart(next);
        UNIT_ASSERT(recovered.GetRequireTwoRealmSync());
        UNIT_ASSERT(!CanConfirmLocalFinal(recovered));
        recovered.SetMetadataGeneration(12);
        recovered.SetRequireTwoRealmSync(false);
        UNIT_ASSERT(!restart(recovered).GetRequireTwoRealmSync());
        UNIT_ASSERT(CanConfirmLocalFinal(restart(recovered)));
        UNIT_ASSERT(restart(recovered, 456).GetRequireTwoRealmSync());
        UNIT_ASSERT(!restart(recovered, 456).HasMetadataGeneration());
        UNIT_ASSERT(!CanConfirmLocalFinal(restart(recovered, 456)));
        // A pre-upgrade M12 could have been obtained from a single realm.
        auto legacy = recovered;
        legacy.ClearRequireTwoRealmSync();
        UNIT_ASSERT(restart(legacy).GetRequireTwoRealmSync());
        UNIT_ASSERT(!restart(legacy).HasMetadataGeneration());
        UNIT_ASSERT(!CanConfirmLocalFinal(restart(legacy)));
        recovered.SetMetadataGeneration(11);
        UNIT_ASSERT(restart(recovered).GetRequireTwoRealmSync());
        UNIT_ASSERT(!CanConfirmLocalFinal(restart(recovered)));
        recovered.ClearMetadataGeneration();
        UNIT_ASSERT(restart(recovered).GetRequireTwoRealmSync());
        UNIT_ASSERT(!CanConfirmLocalFinal(restart(recovered)));
        UNIT_ASSERT(restart({}).GetRequireTwoRealmSync());
    }
    auto first = MirrorConfig(11, G::DC_FAILURE);
    auto next = MirrorConfig(12, G::DC_FAILURE_INV1);
    PrepareMetadataSync(first, next, 0, true);
    UNIT_ASSERT(!next.GetRequireTwoRealmSync());
    auto gap = MirrorConfig(13, G::DC_FAILURE_INV1);
    PrepareMetadataSync(first, gap, 0, true);
    UNIT_ASSERT(gap.GetRequireTwoRealmSync());
    next.SetMetadataGeneration(12);
    auto pending = MirrorConfig(13, G::DC_FAILURE_INV2_PENDING);
    PrepareMetadataSync(next, pending, 0, true);
    UNIT_ASSERT(!pending.GetRequireTwoRealmSync());
    UNIT_ASSERT(CanConfirmLocalFinal(pending));
    auto active = MirrorConfig(14, G::DC_FAILURE_INV2);
    PrepareMetadataSync(pending, active, 0, false);
    UNIT_ASSERT(!CanConfirmLocalFinal(active));
}

Y_UNIT_TEST(SoloRecoveryRestartProofIsBoundToIncarnationAndRole) {
    using G = NKikimrBlobStorage::TGroupState;
    for (auto [pending, active] : {std::pair{G::DC_SOLO_RECOVERY_INV1_PENDING, G::DC_SOLO_RECOVERY_INV1},
            std::pair{G::DC_SOLO_RECOVERY_INV2_PENDING, G::DC_SOLO_RECOVERY_INV2}}) {
        auto before = MirrorConfig(10, pending, 123);
        before.SetMetadataGeneration(10);
        before.SetRequireTwoRealmSync(false);
        auto prepare = [&](const TVDiskGroupConfig& stored, ui32 realm, bool replicated, ui64 guid = 123) {
            auto config = MirrorConfig(11, active, guid);
            PrepareMetadataSync(stored, config, realm, replicated);
            return config;
        };
        const auto valid = prepare(before, 0, true);
        UNIT_ASSERT(CanConfirmLocalFinal(valid));
        UNIT_ASSERT(CanConfirmLocalFinal(prepare(valid, 0, false)));
        UNIT_ASSERT(!CanConfirmLocalFinal(prepare(valid, 0, false, 456)));
        UNIT_ASSERT(!CanConfirmLocalFinal(prepare(before, 0, false)));
        UNIT_ASSERT(!CanConfirmLocalFinal(prepare(before, 1, true)));
        before.SetMetadataGeneration(9);
        UNIT_ASSERT(!CanConfirmLocalFinal(prepare(before, 0, true)));
    }
}

Y_UNIT_TEST(GroupConfigSurvivesElectionCommit) {
    TMetadataActorFixture fixture(true);
    const auto sender = fixture.Runtime.AllocateEdgeActor();
    const TBlobStorageGroupInfo info(TBlobStorageGroupType::ErasureMirror3dc, 1, 3, 3);
    auto* config = NActors::NewEvent<TEvCommitVDiskMetadata>();
    config->GroupConfig = MakeVDiskGroupConfig(info, 123);
    fixture.Send(sender, config, 1);
    auto first = fixture.GrabLog();
    UNIT_ASSERT(!fixture.Decode(first).GetGroupConfig().HasMetadataGeneration());
    fixture.Send(sender, NActors::NewEvent<TEvCommitVDiskMetadata>(MakeElectionState(5, 100)), 2);
    fixture.Complete(first);
    UNIT_ASSERT_VALUES_EQUAL(fixture.GrabDone(sender)->Cookie, 1);
    auto second = fixture.GrabLog();
    const auto entry = fixture.Decode(second);
    UNIT_ASSERT_VALUES_EQUAL(entry.GetElection().GetCurrentTerm(), 5);
    UNIT_ASSERT_VALUES_EQUAL(entry.GetGroupConfig().GetIncarnationGuid(), 123);
    UNIT_ASSERT_VALUES_EQUAL(entry.GetGroupConfig().GetGroup().RingsSize(), 3);
    fixture.Complete(second);
    UNIT_ASSERT_VALUES_EQUAL(fixture.GrabDone(sender)->Cookie, 2);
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
