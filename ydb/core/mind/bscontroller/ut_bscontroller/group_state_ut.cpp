#include <ydb/core/blobstorage/base/blobstorage_events.h>
#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo_sets.h>
#include <ydb/core/blobstorage/syncer/group_state.h>
#include <ydb/core/blobstorage/syncer/syncer.h>
#include <ydb/library/actors/core/interconnect.h>
#include <ydb/core/testlib/basics/runtime.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <library/cpp/testing/unittest/registar.h>
#include <util/generic/map.h>

using namespace NActors;
using namespace NKikimr;
using namespace NKikimr::NGroupSyncer;

namespace {
using TFailRealm = NKikimrBlobStorage::TDataCenterState;

struct TVDiskReplicationStatus {
    bool Replicated = true;
    std::optional<ui32> ReplicatingRealm;
    std::optional<TVDiskIdShort> ErrorDisk;
    std::optional<bool> DurabilityReplicated = true;
    bool FailSecondRealm = false;
    bool OnlyFirstRealm = false;
    bool ReadOnly = false;
    ui32 StatusFlags = NKikimrBlobStorage::StatusIsValid;
};

class TGroupStateFixture {
public:
    TTestBasicRuntime Runtime;
    TActorId Controller;
    TActorId Actor;
    TActorId Warden;
    TActorId WardenService;
    TGroupReplicationInfo Info;

    TGroupStateFixture() {
        TAppPrepare app;
        Runtime.Initialize(app.Unwrap());
        Controller = Runtime.AllocateEdgeActor();
        Warden = Runtime.AllocateEdgeActor();
        WardenService = MakeBlobStorageNodeWardenID(Warden.NodeId());
        Runtime.RegisterService(WardenService, Warden);
        Actor = Runtime.Register(CreateGroupStateActor(Controller));
        Runtime.EnableScheduleForActor(Actor);
        Info.Topology = std::make_shared<TBlobStorageGroupInfo::TTopology>(
            TBlobStorageGroupType(TBlobStorageGroupType::ErasureMirror3dc), 3, 3, 1, true);
        for (ui32 realm = 0; realm < 3; ++realm) {
            for (ui32 domain = 0; domain < 3; ++domain) {
                Info.VDisks.push_back({TVDiskID(42, 1, realm, domain, 0), Runtime.AllocateEdgeActor()});
            }
        }
    }

    void Update(ui32 generation, EMirror3dcGroupState state, const TFailRealmStates& states, ui32 groupId = 42) {
        Info.Generation = generation;
        Info.States = states;
        Info.GroupState = state;
        for (TGroupReplicationInfo::TVDisk& disk : Info.VDisks) {
            disk.Id = TVDiskID(groupId, generation, disk.Id.FailRealm, disk.Id.FailDomain, 0);
        }
        std::unique_ptr<TEvGroupState::TEvUpdate> event = NActors::MakeEventUnique<TEvGroupState::TEvUpdate>(groupId);
        event->Info = Info;
        Runtime.Send(IEventHandle::Create(Actor, Controller, event.release()), 0, true);
    }

    void ReplyRound(ui32 requests, const TVDiskReplicationStatus& status = {}) {
        TSet<TActorId> disks;
        for (const TGroupReplicationInfo::TVDisk& disk : Info.VDisks) {
            disks.insert(disk.ActorId);
        }
        for (ui32 index = 0; index < requests; ++index) {
            ReplyStatus(*Runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvVStatus>(disks), status);
        }
    }

    TMap<TVDiskIdShort, IEventHandle::TPtr> CaptureStatusRound() {
        TMap<TVDiskIdShort, IEventHandle::TPtr> requests;
        for (const auto& disk : Info.VDisks) {
            auto events = Runtime.CaptureMailboxEvents(disk.ActorId.Hint(), disk.ActorId.NodeId());
            const bool excluded = Info.PolicyStep
                ? !IsTransitionVoter(Info.PolicyStep->State, Info.PolicyStep->Realms[disk.Id.FailRealm])
                : IsExcluded(Info.States[disk.Id.FailRealm]);
            UNIT_ASSERT_VALUES_EQUAL(events.size(), excluded ? 0u : 1u);
            if (!excluded) {
                UNIT_ASSERT_VALUES_EQUAL(events.front()->GetTypeRewrite(), TEvBlobStorage::TEvVStatus::EventType);
                requests.emplace(TVDiskIdShort(disk.Id), std::move(events.front()));
            }
        }
        return requests;
    }

    void ReplyStatus(const IEventHandle& request, const TVDiskReplicationStatus& status = {}) {
        TVDiskID disk = VDiskIDFromVDiskID(request.CastAsLocal<TEvBlobStorage::TEvVStatus>()->Record.GetVDiskID());
        UNIT_ASSERT_VALUES_EQUAL(disk.GroupGeneration, Info.Generation);
        const bool available = !status.FailSecondRealm || disk.FailRealm != 1 || disk.FailDomain != 0;
        if (!available || (status.OnlyFirstRealm && disk.FailRealm != 0)) {
            --disk.GroupGeneration;
        }
        const TVDiskIdShort diskId(disk);
        const bool replicated = status.Replicated && available && status.ReplicatingRealm != disk.FailRealm;
        const auto replyStatus = status.ErrorDisk == diskId ? NKikimrProto::ERROR : NKikimrProto::OK;
        std::unique_ptr<TEvBlobStorage::TEvVStatusResult> result =
            std::make_unique<TEvBlobStorage::TEvVStatusResult>(replyStatus, disk, true, replicated, status.ReadOnly, 1);
        result->Record.SetStatusFlags(status.StatusFlags);
        if (status.DurabilityReplicated) {
            result->Record.SetDurabilityReplicated(*status.DurabilityReplicated && available);
        }
        Runtime.Send(new IEventHandle(request.Sender, request.Recipient, result.release(), 0, request.Cookie), 0, true);
    }

    void AssertNoRequests() {
        UNIT_ASSERT(Runtime.CaptureMailboxEvents(Controller.Hint(), Controller.NodeId()).empty());
        for (const TGroupReplicationInfo::TVDisk& disk : Info.VDisks) {
            UNIT_ASSERT(Runtime.CaptureMailboxEvents(disk.ActorId.Hint(), disk.ActorId.NodeId()).empty());
        }
    }

    NGroupSyncer::TEvRunMirror3dcRepair::TPtr GetRepair() {
        NGroupSyncer::TEvRunMirror3dcRepair::TPtr request =
            Runtime.GrabEdgeEventRethrow<NGroupSyncer::TEvRunMirror3dcRepair>(Warden);
        UNIT_ASSERT_VALUES_EQUAL(request->Get()->Record.GetGroupId(), 42);
        UNIT_ASSERT_VALUES_EQUAL(request->Get()->Record.GetGeneration(), Info.Generation);
        UNIT_ASSERT(!request->Get()->Record.GetCancel());
        return request;
    }

    void ReplyRepair(const NGroupSyncer::TEvRunMirror3dcRepair::TPtr& request, NKikimrProto::EReplyStatus status) {
        std::unique_ptr<NGroupSyncer::TEvRunMirror3dcRepairResult> result =
            std::make_unique<NGroupSyncer::TEvRunMirror3dcRepairResult>();
        result->Record.SetGroupId(request->Get()->Record.GetGroupId());
        result->Record.SetGeneration(request->Get()->Record.GetGeneration());
        result->Record.SetStatus(status);
        Runtime.Send(new IEventHandle(request->Sender, Warden, result.release(), 0, request->Cookie), 0, true);
    }

    void AssertNoProposal() {
        UNIT_ASSERT(Runtime.CaptureMailboxEvents(Controller.Hint(), Controller.NodeId()).empty());
    }

    void AssertNoRepair() {
        TEventsList events = Runtime.CaptureMailboxEvents(Warden.Hint(), Warden.NodeId());
        for (const TAutoPtr<IEventHandle>& event : events) {
            UNIT_ASSERT_C(event->GetTypeRewrite() != NGroupSyncer::TEvRunMirror3dcRepair::EventType,
                event->GetTypeRewrite());
        }
        Runtime.PushMailboxEventsFront(Warden.Hint(), Warden.NodeId(), events);
    }

    TMirror3dcGroupConfiguration GetProposal(ui32 groupId = 42, ui64* cookie = nullptr) {
        auto event = Runtime.GrabEdgeEventRethrow<TEvGroupState::TEvPropose>(Controller);
        UNIT_ASSERT_VALUES_EQUAL(event->Sender, Actor);
        const auto& proposal = *event->Get();
        UNIT_ASSERT_VALUES_EQUAL(proposal.GroupId, groupId);
        UNIT_ASSERT_VALUES_EQUAL(proposal.Generation, Info.Generation);
        if (cookie) {
            *cookie = event->Cookie;
        }
        return proposal.Next;
    }
};
}

Y_UNIT_TEST_SUITE(BsControllerGroupState) {
    Y_UNIT_TEST(ConfigQuorumIntersectsEveryPreviousWrite) {
        using TInfo = TBlobStorageGroupInfo;
        auto top = std::make_shared<TInfo::TTopology>(TBlobStorageGroupType(TBlobStorageGroupType::ErasureMirror3dc), 3, 3, 1, true);
        for (const auto& edge : Mirror3dcAllowedGroupTransitions) {
            auto before = *GetMirror3dcRealmStates(edge.From);
            std::sort(before.begin(), before.end());
            do {
                auto layouts = *GetMirror3dcGroupLayouts(edge.From);
                auto writer = TInfo::TBlobQuorum::TryCreate(before, edge.From, layouts.Write, layouts.Ensured);
                UNIT_ASSERT(writer);
                auto after = *GetMirror3dcRealmStates(edge.To);
                std::sort(after.begin(), after.end());
                do {
                    if (!IsAllowedMirror3dcGroupTransition({edge.From, before}, {edge.To, after})) {
                        continue;
                    }
                    TInfo::TDynamicInfo dynamic(TGroupId::FromValue(42), 2);
                    dynamic.Mirror3dcState = {edge.To, after};
                    dynamic.ServiceIdForOrderNumber.resize(9);
                    TInfo info(top, std::move(dynamic), TString(), {}, NPDisk::DEVICE_TYPE_UNKNOWN);
                    for (ui32 mask = 0; mask < (1u << 9); ++mask) {
                        auto outstanding = TInfo::TSubgroupVDisks::CreateFromMask(top.get(), mask);
                        if (!writer->CheckQuorumForSubgroup(outstanding)) {
                            continue;
                        }
                        TInfo::TGroupVDisks unconfirmed(top.get());
                        for (ui32 i = 0; i < 9; ++i) {
                            if (outstanding[i]) {
                                ui32 realm = i % 3;
                                unconfirmed += {top.get(), TVDiskIdShort(realm, i / 3, 0)};
                            }
                        }
                        const ui32 sources = Mirror3dcIncludedRealms(before) & Mirror3dcIncludedRealms(after);
                        bool confirmed = info.CheckMetadataQuorumForGroup(~unconfirmed, sources);
                        UNIT_ASSERT(!info.CheckFailureModelForGroup(unconfirmed));
                        UNIT_ASSERT_C(!confirmed, "old state# " << NKikimrBlobStorage::TGroupState::EState_Name(edge.From)
                            << " new state# " << NKikimrBlobStorage::TGroupState::EState_Name(edge.To)
                            << " unconfirmed disks# " << mask);
                    }
                } while (std::next_permutation(after.begin(), after.end()));
            } while (std::next_permutation(before.begin(), before.end()));
        }
    }

    Y_UNIT_TEST(TargetPollCoversReadWriteForEveryPlacement) {
        using TInfo = TBlobStorageGroupInfo;
        auto top = std::make_shared<TInfo::TTopology>(TBlobStorageGroupType::ErasureMirror3dc, 3, 3, 1, true);
        for (const auto& edge : Mirror3dcAllowedGroupTransitions) {
            auto from = *GetMirror3dcRealmStates(edge.From);
            std::sort(from.begin(), from.end());
            do {
                auto to = *GetMirror3dcRealmStates(edge.To);
                std::sort(to.begin(), to.end());
                do {
                    if (!IsAllowedMirror3dcGroupTransition({edge.From, from}, {edge.To, to})) {
                        continue;
                    }
                    TInfo::TDynamicInfo dynamic(TGroupId::FromValue(42), 8);
                    dynamic.Mirror3dcState = {edge.To, to};
                    dynamic.ServiceIdForOrderNumber.resize(9);
                    TInfo target(top, std::move(dynamic), TString(), {}, NPDisk::DEVICE_TYPE_UNKNOWN);
                    ui32 polled = 0;
                    for (ui32 i = 0; i < 9; ++i) {
                        const auto realm = top->GetVDiskId(i).FailRealm;
                        if (IsTransitionVoter(edge.To, to[realm])) {
                            UNIT_ASSERT(!IsExcluded(from[realm]));
                            polled |= 1u << i;
                        }
                    }
                    for (ui32 replies = 0; replies < 512; ++replies) {
                        auto quorum = [&](ui32 mask) {
                            return target.CheckQuorumForConfiguredGroup(TInfo::TGroupVDisks::CreateFromMask(top.get(), mask));
                        };
                        UNIT_ASSERT_VALUES_EQUAL(quorum(replies), quorum(replies & polled));
                    }
                } while (std::next_permutation(to.begin(), to.end()));
            } while (std::next_permutation(from.begin(), from.end()));
        }
    }

    Y_UNIT_TEST(StableFailureDoesNotStartReplication) {
        TGroupStateFixture fixture;
        fixture.Update(1, NKikimrBlobStorage::TGroupState::DC_FAILURE_INV1, {TFailRealm::INCLUDED, TFailRealm::INCLUDED, TFailRealm::EXCLUDED});
        fixture.AssertNoRequests();
        fixture.AssertNoRepair();
    }

    Y_UNIT_TEST(ConfigQuorumThenRepairThenTransition) {
        TGroupStateFixture fixture;
        fixture.Update(1, NKikimrBlobStorage::TGroupState::DC_FAILURE,
            {TFailRealm::INCLUDED, TFailRealm::INCLUDED, TFailRealm::LEAVING});
        TVDiskReplicationStatus status;
        status.OnlyFirstRealm = true;
        fixture.ReplyRound(9, status);
        fixture.AssertNoRepair();
        fixture.AssertNoProposal();
        // Repair Syncer checks placement after ordinary VDisk startup.
        status.OnlyFirstRealm = false;
        status.DurabilityReplicated = false;
        fixture.ReplyRound(6, status);
        NGroupSyncer::TEvRunMirror3dcRepair::TPtr repair = fixture.GetRepair();
        fixture.AssertNoProposal();
        fixture.ReplyRepair(repair, NKikimrProto::OK);
        // Repair can start before generation sync finishes, but promotion needs explicit confirmation.
        fixture.ReplyRound(6, status);
        fixture.Runtime.SimulateSleep(TDuration::Seconds(5));
        fixture.AssertNoProposal();
        status.DurabilityReplicated.reset();
        fixture.ReplyRound(6, status);
        fixture.Runtime.SimulateSleep(TDuration::Seconds(5));
        fixture.AssertNoProposal();
        status.DurabilityReplicated = true;
        // With an unhealthy disk in each Included realm, the next E=1+1 can still be hidden.
        status.ReplicatingRealm = 1;
        status.ErrorDisk.emplace(0, 0, 0);
        fixture.ReplyRound(6, status);
        fixture.AssertNoProposal();
        fixture.AssertNoRepair();
        // An entire realm without metadata cannot survive losing the other one.
        status.ErrorDisk.reset();
        fixture.ReplyRound(6, status);
        fixture.AssertNoProposal();
        status.ReplicatingRealm.reset();
        status.ErrorDisk.emplace(1, 0, 0);
        fixture.ReplyRound(6, status);
        auto proposal = fixture.GetProposal();
        UNIT_ASSERT(proposal.State == NKikimrBlobStorage::TGroupState::DC_FAILURE_INV1);
        UNIT_ASSERT(proposal.Realms[2] == TFailRealm::EXCLUDED);
    }

    Y_UNIT_TEST(ReadOnlyVDiskCannotConfirmPromotionAfterRepair) {
        using S = NKikimrBlobStorage::TGroupState;
        TGroupStateFixture fixture;
        fixture.Update(1, S::DC_FAILURE_INV2_PENDING, {TFailRealm::INCLUDED, TFailRealm::INCLUDED, TFailRealm::EXCLUDED});
        fixture.ReplyRound(6);
        fixture.ReplyRepair(fixture.GetRepair(), NKikimrProto::OK);

        // The extra disk is needed to place two confirmed copies in each realm.
        const TVDiskIdShort extraDisk(0, 1, 0);
        auto replyPromotionRound = [&](bool readOnly) {
            for (const auto& [disk, request] : fixture.CaptureStatusRound()) {
                TVDiskReplicationStatus status;
                status.DurabilityReplicated = disk.FailDomain == 0 || disk == extraDisk || disk == TVDiskIdShort(1, 1, 0);
                status.ReadOnly = readOnly && disk == extraDisk;
                fixture.ReplyStatus(*request, status);
            }
        };
        fixture.Runtime.SimulateSleep(TDuration::Seconds(6));
        replyPromotionRound(true);
        fixture.Runtime.SimulateSleep(TDuration::Seconds(5));
        fixture.AssertNoProposal();
        replyPromotionRound(false);
        UNIT_ASSERT(fixture.GetProposal().State == S::DC_FAILURE_INV2);
        fixture.AssertNoRepair();
    }

    Y_UNIT_TEST(SoloWaitsForSurvivingMetadata) {
        using S = NKikimrBlobStorage::TGroupState;
        for (auto [from, to, required] : {
                std::tuple{S::DC_FAILURE_INV1, S::DC_SOLO_INV1, 3u},
                std::tuple{S::DC_FAILURE_INV2_PENDING, S::DC_SOLO_INV2_PENDING, 3u},
                std::tuple{S::DC_FAILURE_INV2, S::DC_SOLO_INV2, 2u}}) {
            TGroupStateFixture fixture;
            fixture.Info.PolicyStep = TMirror3dcGroupConfiguration{to,
                {TFailRealm::INCLUDED, TFailRealm::EXCLUDED, TFailRealm::EXCLUDED}};
            fixture.Update(7, from, {TFailRealm::INCLUDED, TFailRealm::INCLUDED, TFailRealm::EXCLUDED});
            fixture.Runtime.SimulateSleep(TDuration::MilliSeconds(1));
            auto reply = [&](ui32 count, bool readOnly) {
                auto round = fixture.CaptureStatusRound();
                UNIT_ASSERT_VALUES_EQUAL(round.size(), 3);
                for (const auto& [disk, request] : round) {
                    TVDiskReplicationStatus status;
                    status.DurabilityReplicated = disk.FailDomain < count;
                    status.ReadOnly = readOnly && disk.FailDomain == 0;
                    fixture.ReplyStatus(*request, status);
                }
            };
            reply(required - 1, false);
            fixture.AssertNoProposal();
            fixture.Runtime.SimulateSleep(TDuration::Seconds(5));
            reply(required, true); // Do not count an earlier confirmation from the read-only disk.
            fixture.AssertNoProposal();
            fixture.Runtime.SimulateSleep(TDuration::Seconds(5));
            reply(required, false);
            UNIT_ASSERT(fixture.GetProposal().State == to);
        }
    }

    Y_UNIT_TEST(CancellingRecoveryRequiresFreshDurability) {
        using G = NKikimrBlobStorage::TGroupState;
        for (auto [from, to] : {
                std::pair{G::DC_SOLO_RECOVERY_INV1, G::DC_SOLO_INV1},
                std::pair{G::DC_SOLO_RECOVERY_INV2, G::DC_SOLO_INV2},
                std::pair{G::DC_SOLO_RECOVERY_INV1_PENDING, G::DC_SOLO_INV1},
                std::pair{G::DC_SOLO_RECOVERY_INV2_PENDING, G::DC_SOLO_INV2},
                std::pair{G::DC_RECOVERY_INV1, G::DC_FAILURE_INV1}}) {
            TGroupStateFixture fixture;
            fixture.Info.PolicyStep = TMirror3dcGroupConfiguration{to, *GetMirror3dcRealmStates(to)};
            fixture.Update(8, from, *GetMirror3dcRealmStates(from));
            fixture.Runtime.SimulateSleep(TDuration::MilliSeconds(1));
            const ui32 count = from == G::DC_RECOVERY_INV1 ? 6 : 3;
            fixture.ReplyRound(count, {.DurabilityReplicated = false});
            fixture.AssertNoProposal();
            fixture.ReplyRound(count);
            UNIT_ASSERT(fixture.GetProposal().State == to);
        }
    }

    Y_UNIT_TEST(PolicyChangeDiscardsInFlightConfirmations) {
        using S = NKikimrBlobStorage::TGroupState;
        TGroupStateFixture fixture;
        const TFailRealmStates roles{TFailRealm::INCLUDED, TFailRealm::INCLUDED, TFailRealm::EXCLUDED};
        fixture.Info.PolicyStep = TMirror3dcGroupConfiguration{S::DC_FAILURE_INV2_PENDING, roles};
        fixture.Update(7, S::DC_FAILURE_INV1, roles);
        fixture.Runtime.SimulateSleep(TDuration::MilliSeconds(1));
        auto old = fixture.CaptureStatusRound();
        fixture.Info.PolicyStep = TMirror3dcGroupConfiguration{S::DC_SOLO_INV1,
            {TFailRealm::INCLUDED, TFailRealm::EXCLUDED, TFailRealm::EXCLUDED}};
        fixture.Update(7, S::DC_FAILURE_INV1, roles);
        fixture.Runtime.SimulateSleep(TDuration::MilliSeconds(1));
        auto current = fixture.CaptureStatusRound();
        for (const auto& [_, request] : old) {
            fixture.ReplyStatus(*request);
        }
        fixture.AssertNoProposal();
        for (const auto& [_, request] : current) {
            fixture.ReplyStatus(*request);
        }
        UNIT_ASSERT(fixture.GetProposal().State == S::DC_SOLO_INV1);
    }

    Y_UNIT_TEST(RejoinRequiresTargetReadWriteAfterRepair) {
        using G = NKikimrBlobStorage::TGroupState;
        for (auto state : {G::DC_SOLO_RECOVERY_INV1, G::DC_SOLO_RECOVERY_INV2}) {
            for (bool reverse : {false, true}) {
                TGroupStateFixture fixture;
                fixture.Update(11, state, *GetMirror3dcRealmStates(state));
                fixture.ReplyRound(6);
                fixture.ReplyRepair(fixture.GetRepair(), NKikimrProto::OK);
                fixture.Runtime.SimulateSleep(TDuration::Seconds(6));
                auto reply = [&](ui32 a, ui32 b) {
                    auto round = fixture.CaptureStatusRound();
                    UNIT_ASSERT_VALUES_EQUAL(round.size(), 6u);
                    for (const auto& [disk, request] : round) {
                        TVDiskReplicationStatus status;
                        status.DurabilityReplicated = disk.FailDomain < (disk.FailRealm == 0 ? a : b);
                        fixture.ReplyStatus(*request, status);
                    }
                };
                reply(3, 1);
                fixture.Runtime.SimulateSleep(TDuration::Seconds(5));
                fixture.AssertNoProposal();
                reply(2, 2);
                fixture.Runtime.SimulateSleep(TDuration::Seconds(5));
                fixture.AssertNoProposal();
                reply(reverse ? 2 : 3, reverse ? 3 : 2);
                UNIT_ASSERT(fixture.GetProposal().State == G::DC_FAILURE_INV1);
            }
        }
    }

    Y_UNIT_TEST(SoloRecoveryPendingWaitsForRecoveringVDiskStartup) {
        using S = NKikimrBlobStorage::TGroupState;
        const TVDiskIdShort included3(0, 2, 0);
        const TVDiskIdShort recovering1(1, 0, 0);
        const TVDiskIdShort recovering2(1, 1, 0);
        const TVDiskIdShort recovering3(1, 2, 0);
        for (auto [pending, ready] : {std::pair{S::DC_SOLO_RECOVERY_INV1_PENDING, S::DC_SOLO_RECOVERY_INV1},
                std::pair{S::DC_SOLO_RECOVERY_INV2_PENDING, S::DC_SOLO_RECOVERY_INV2}}) {
            TGroupStateFixture fixture;
            fixture.Update(3, pending, {TFailRealm::INCLUDED, TFailRealm::RECOVERING, TFailRealm::EXCLUDED});
            TVDiskReplicationStatus syncing;
            syncing.DurabilityReplicated = false;
            fixture.ReplyRound(6, syncing);
            fixture.Runtime.SimulateSleep(TDuration::Seconds(6));
            fixture.AssertNoProposal();
            auto first = fixture.CaptureStatusRound();
            // Every disk replies, but R3 has not finished replicating.
            for (const auto& [disk, request] : first) {
                TVDiskReplicationStatus status;
                status.Replicated = disk != recovering3;
                status.DurabilityReplicated = status.Replicated;
                fixture.ReplyStatus(*request, status);
            }

            fixture.Runtime.SimulateSleep(TDuration::Seconds(5));
            fixture.AssertNoProposal();
            auto second = fixture.CaptureStatusRound();
            // R1 and R2 stop, and only R3 replies in Recovering.
            for (const auto& [disk, request] : second) {
                if (disk != recovering1 && disk != recovering2) {
                    fixture.ReplyStatus(*request);
                }
            }

            fixture.Runtime.SimulateSleep(TDuration::Seconds(5));
            fixture.AssertNoProposal();
            auto third = fixture.CaptureStatusRound();
            // R1's reply to the previous round arrives after this round starts.
            fixture.ReplyStatus(*second.at(recovering1));
            for (const auto& [disk, request] : third) {
                if (disk != recovering1) {
                    fixture.ReplyStatus(*request);
                }
            }

            fixture.Runtime.SimulateSleep(TDuration::Seconds(5));
            fixture.AssertNoProposal();
            auto healthy = fixture.CaptureStatusRound();
            for (const auto& [disk, request] : healthy) {
                // INV2 can finish the round with two Included replies.
                if (pending != S::DC_SOLO_RECOVERY_INV2_PENDING || disk != included3) {
                    TVDiskReplicationStatus status;
                    // All three returning disks are started. Two fresh D votes
                    // in that realm suffice for the active target W=2+2.
                    status.DurabilityReplicated = disk != recovering3;
                    fixture.ReplyStatus(*request, status);
                }
            }
            auto proposal = fixture.GetProposal();
            UNIT_ASSERT(proposal.State == ready);
            UNIT_ASSERT(proposal.Realms == fixture.Info.States);
            fixture.AssertNoRepair();
        }
    }

    Y_UNIT_TEST(SoloRecoveryPendingRepollsBeforeRetryingProposal) {
        using S = NKikimrBlobStorage::TGroupState;
        const TVDiskIdShort included1(0, 0, 0);
        for (auto [pending, ready] : {std::pair{S::DC_SOLO_RECOVERY_INV1_PENDING, S::DC_SOLO_RECOVERY_INV1},
                std::pair{S::DC_SOLO_RECOVERY_INV2_PENDING, S::DC_SOLO_RECOVERY_INV2}}) {
            TGroupStateFixture fixture;
            fixture.Update(3, pending, {TFailRealm::INCLUDED, TFailRealm::RECOVERING, TFailRealm::EXCLUDED});
            fixture.ReplyRound(6);
            ui64 cookie = 0;
            UNIT_ASSERT(fixture.GetProposal(42, &cookie).State == ready);
            // The controller finishes the attempt without committing a new generation.
            fixture.Runtime.Send(IEventHandle::Create(fixture.Actor, fixture.Controller,
                NActors::NewEvent<TEvGroupState::TEvProposalResult>(), 0, cookie), 0, true);

            fixture.Runtime.SimulateSleep(TDuration::Seconds(6));
            fixture.AssertNoProposal();
            auto retry = fixture.CaptureStatusRound();
            // Recovering is ready, but Included has lost quorum since the first attempt.
            for (const auto& [disk, request] : retry) {
                if (disk == included1 || IsRecovering(fixture.Info.States[disk.FailRealm])) {
                    fixture.ReplyStatus(*request);
                }
            }

            fixture.Runtime.SimulateSleep(TDuration::Seconds(5));
            fixture.AssertNoProposal();
            auto healthy = fixture.CaptureStatusRound();
            for (const auto& request : healthy) {
                fixture.ReplyStatus(*request.second);
            }
            ui64 retryCookie = 0;
            UNIT_ASSERT(fixture.GetProposal(42, &retryCookie).State == ready);
            UNIT_ASSERT_VALUES_UNEQUAL(cookie, retryCookie);
            fixture.AssertNoRepair();
        }
    }

    Y_UNIT_TEST(FailedRepairRetriesWithoutTransition) {
        TGroupStateFixture fixture;
        fixture.Update(2, NKikimrBlobStorage::TGroupState::DC_SOLO_INV2_PENDING, {TFailRealm::INCLUDED, TFailRealm::EXCLUDED, TFailRealm::EXCLUDED});
        fixture.ReplyRound(3);
        NGroupSyncer::TEvRunMirror3dcRepair::TPtr repair = fixture.GetRepair();
        fixture.ReplyRepair(repair, NKikimrProto::ERROR);
        fixture.AssertNoProposal();
        repair = fixture.GetRepair();
        fixture.AssertNoRequests();
        fixture.ReplyRepair(repair, NKikimrProto::OK);
        fixture.ReplyRound(3);
        UNIT_ASSERT(fixture.GetProposal().State == NKikimrBlobStorage::TGroupState::DC_SOLO_INV2);
    }

    Y_UNIT_TEST(ConfirmedConfigWaitsForRepairSlotWithoutPollingAgain) {
        TGroupStateFixture fixture;
        for (ui32 groupId = 42; groupId < 59; ++groupId) {
            fixture.Update(1, NKikimrBlobStorage::TGroupState::DC_SOLO_INV2_PENDING,
                {TFailRealm::INCLUDED, TFailRealm::EXCLUDED, TFailRealm::EXCLUDED}, groupId);
        }
        fixture.ReplyRound(17 * 3);
        TVector<NGroupSyncer::TEvRunMirror3dcRepair::TPtr> repairs;
        for (ui32 index = 0; index < 16; ++index) {
            repairs.push_back(fixture.Runtime.GrabEdgeEventRethrow<NGroupSyncer::TEvRunMirror3dcRepair>(fixture.Warden));
        }
        fixture.Runtime.SimulateSleep(TDuration::Seconds(6));
        fixture.AssertNoRepair();
        fixture.AssertNoRequests();
        fixture.ReplyRepair(repairs.front(), NKikimrProto::OK);
        fixture.ReplyRound(3);
        fixture.GetProposal(repairs.front()->Get()->Record.GetGroupId());
        NGroupSyncer::TEvRunMirror3dcRepair::TPtr next =
            fixture.Runtime.GrabEdgeEventRethrow<NGroupSyncer::TEvRunMirror3dcRepair>(fixture.Warden);
        for (const NGroupSyncer::TEvRunMirror3dcRepair::TPtr& repair : repairs) {
            UNIT_ASSERT(next->Get()->Record.GetGroupId() != repair->Get()->Record.GetGroupId());
        }
        fixture.AssertNoRequests();
    }

    Y_UNIT_TEST(FailedRepairsDoNotStarveWaitingGroup) {
        TGroupStateFixture fixture;
        const TFailRealmStates realms{TFailRealm::INCLUDED, TFailRealm::EXCLUDED, TFailRealm::EXCLUDED};
        TVector<NGroupSyncer::TEvRunMirror3dcRepair::TPtr> repairs;
        for (ui32 groupId = 42; groupId < 58; ++groupId) {
            fixture.Update(1, NKikimrBlobStorage::TGroupState::DC_SOLO_INV2_PENDING, realms, groupId);
            fixture.ReplyRound(3);
            repairs.push_back(fixture.Runtime.GrabEdgeEventRethrow<NGroupSyncer::TEvRunMirror3dcRepair>(fixture.Warden));
            UNIT_ASSERT_VALUES_EQUAL(repairs.back()->Get()->Record.GetGroupId(), groupId);
        }
        fixture.Update(1, NKikimrBlobStorage::TGroupState::DC_SOLO_INV2_PENDING, realms, 58);
        fixture.ReplyRound(3);
        fixture.AssertNoRepair();
        for (const auto& repair : repairs) {
            fixture.ReplyRepair(repair, NKikimrProto::ERROR);
        }
        auto next = fixture.Runtime.GrabEdgeEventRethrow<NGroupSyncer::TEvRunMirror3dcRepair>(fixture.Warden);
        UNIT_ASSERT_VALUES_EQUAL(next->Get()->Record.GetGroupId(), 58);
    }

    Y_UNIT_TEST(GroupUpdateCancelsRepairAndIgnoresOldSuccess) {
        TGroupStateFixture fixture;
        TFailRealmStates realms{TFailRealm::INCLUDED, TFailRealm::INCLUDED, TFailRealm::EXCLUDED};
        fixture.Update(4, NKikimrBlobStorage::TGroupState::DC_FAILURE_INV2_PENDING, realms);
        fixture.ReplyRound(6);
        NGroupSyncer::TEvRunMirror3dcRepair::TPtr oldRepair = fixture.GetRepair();
        fixture.Update(5, NKikimrBlobStorage::TGroupState::DC_FAILURE_INV2_PENDING, realms);
        NGroupSyncer::TEvRunMirror3dcRepair::TPtr cancel =
            fixture.Runtime.GrabEdgeEventRethrow<NGroupSyncer::TEvRunMirror3dcRepair>(fixture.Warden);
        UNIT_ASSERT(cancel->Get()->Record.GetCancel());
        UNIT_ASSERT_VALUES_EQUAL(cancel->Cookie, oldRepair->Cookie);
        UNIT_ASSERT_VALUES_EQUAL(cancel->Get()->Record.GetGeneration(), 4);
        fixture.ReplyRepair(oldRepair, NKikimrProto::OK);
        fixture.AssertNoProposal();
        fixture.ReplyRound(6);
        NGroupSyncer::TEvRunMirror3dcRepair::TPtr repair = fixture.GetRepair();
        fixture.ReplyRepair(repair, NKikimrProto::OK);
        fixture.ReplyRound(6);
        UNIT_ASSERT(fixture.GetProposal().State == NKikimrBlobStorage::TGroupState::DC_FAILURE_INV2);
    }

    Y_UNIT_TEST(DisconnectedRepairCannotFinishTransition) {
        TGroupStateFixture fixture;
        fixture.Update(8, NKikimrBlobStorage::TGroupState::DC_SOLO_INV2_PENDING, {TFailRealm::INCLUDED, TFailRealm::EXCLUDED, TFailRealm::EXCLUDED});
        fixture.ReplyRound(3);
        NGroupSyncer::TEvRunMirror3dcRepair::TPtr repair = fixture.GetRepair();
        fixture.Runtime.Send(IEventHandle::Create(fixture.Actor, {},
            NActors::NewEvent<TEvInterconnect::TEvNodeDisconnected>(fixture.Warden.NodeId()), 0, repair->Cookie), 0, true);
        NGroupSyncer::TEvRunMirror3dcRepair::TPtr cancel =
            fixture.Runtime.GrabEdgeEventRethrow<NGroupSyncer::TEvRunMirror3dcRepair>(fixture.Warden);
        UNIT_ASSERT(cancel->Get()->Record.GetCancel());
        fixture.ReplyRepair(repair, NKikimrProto::OK);
        fixture.AssertNoProposal();
    }

    Y_UNIT_TEST(UndeliveredRepairIsRetried) {
        TGroupStateFixture fixture;
        fixture.Update(9, NKikimrBlobStorage::TGroupState::DC_SOLO_INV2_PENDING, {TFailRealm::INCLUDED, TFailRealm::EXCLUDED, TFailRealm::EXCLUDED});
        fixture.ReplyRound(3);
        NGroupSyncer::TEvRunMirror3dcRepair::TPtr repair = fixture.GetRepair();
        fixture.Runtime.Send(new IEventHandle(fixture.Actor, {},
            new TEvents::TEvUndelivered(NGroupSyncer::TEvRunMirror3dcRepair::EventType, TEvents::TEvUndelivered::ReasonActorUnknown),
            0, repair->Cookie), 0, true);
        NGroupSyncer::TEvRunMirror3dcRepair::TPtr cancel =
            fixture.Runtime.GrabEdgeEventRethrow<NGroupSyncer::TEvRunMirror3dcRepair>(fixture.Warden);
        UNIT_ASSERT(cancel->Get()->Record.GetCancel());
        fixture.AssertNoProposal();
        repair = fixture.GetRepair();
        fixture.AssertNoRequests();
        fixture.ReplyRepair(repair, NKikimrProto::OK);
        fixture.ReplyRound(3);
        UNIT_ASSERT(fixture.GetProposal().State == NKikimrBlobStorage::TGroupState::DC_SOLO_INV2);
    }

    Y_UNIT_TEST(NormalDoesNotStartRepair) {
        TGroupStateFixture fixture;
        fixture.Update(7, NKikimrBlobStorage::TGroupState::NORMAL, {TFailRealm::INCLUDED, TFailRealm::INCLUDED, TFailRealm::INCLUDED});
        fixture.AssertNoRequests();
        fixture.AssertNoRepair();
    }

    Y_UNIT_TEST(RecoveryWaitsForSpaceEvenWithMetadataQuorum) {
        using S = NKikimrBlobStorage::TGroupState;
        TGroupStateFixture fixture;
        fixture.Update(6, S::DC_RECOVERY_INV1, {TFailRealm::INCLUDED, TFailRealm::RECOVERING, TFailRealm::INCLUDED});
        fixture.ReplyRound(9);
        fixture.ReplyRepair(fixture.GetRepair(), NKikimrProto::OK);
        fixture.Runtime.SimulateSleep(TDuration::Seconds(6));
        auto reply = [&](std::optional<ui32> flags) {
            for (const auto& [disk, request] : fixture.CaptureStatusRound()) {
                TVDiskReplicationStatus status;
                if (disk == TVDiskIdShort(1, 0, 0)) {
                    if (!flags) {
                        continue;
                    }
                    status.StatusFlags = *flags;
                }
                fixture.ReplyStatus(*request, status);
            }
        };
        const ui32 valid = NKikimrBlobStorage::StatusIsValid;
        for (std::optional<ui32> flags : std::array<std::optional<ui32>, 4>{
                valid | NKikimrBlobStorage::StatusDiskSpaceRed, std::nullopt, 0u,
                valid | NKikimrBlobStorage::StatusDiskSpaceBlack}) {
            reply(flags);
            fixture.Runtime.SimulateSleep(TDuration::Seconds(5));
            fixture.AssertNoProposal();
        }
        reply(valid | NKikimrBlobStorage::StatusDiskSpaceOrange);
        UNIT_ASSERT(fixture.GetProposal().State == S::NORMAL);
        fixture.AssertNoRepair();
    }

    Y_UNIT_TEST(RecoveryCompletesAfterRepair) {
        TGroupStateFixture fixture;
        fixture.Update(6, NKikimrBlobStorage::TGroupState::DC_RECOVERY_INV1, {TFailRealm::INCLUDED, TFailRealm::RECOVERING, TFailRealm::INCLUDED});
        fixture.ReplyRound(9);
        NGroupSyncer::TEvRunMirror3dcRepair::TPtr repair = fixture.GetRepair();
        fixture.ReplyRepair(repair, NKikimrProto::OK);
        fixture.ReplyRound(9);
        UNIT_ASSERT(fixture.GetProposal().State == NKikimrBlobStorage::TGroupState::NORMAL);
    }
}
