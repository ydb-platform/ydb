#include <ydb/core/blobstorage/dsproxy/dsproxy_strategy_put_mirror3dc.h>
#include <ydb/core/blobstorage/dsproxy/dsproxy_strategy_put_m3dc.h>
#include <ydb/core/blobstorage/dsproxy/dsproxy_strategy_accelerate_put_m3dc.h>
#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo_mirror3dc_state.h>

#include <library/cpp/testing/unittest/registar.h>

using TDataCenterState = NKikimrBlobStorage::TDataCenterState;

namespace NKikimr {
namespace {

using TCounts = std::array<ui32, 3>;

TIntrusivePtr<TBlobStorageGroupInfo> MakeInfo(const TMirror3dcGroupState& states) {
    TBlobStorageGroupInfo::TDynamicInfo dynamic(TGroupId::Zero(), 1);
    dynamic.Mirror3dcState = states;
    return MakeIntrusive<TBlobStorageGroupInfo>(TBlobStorageGroupInfo::TTopology(
        TBlobStorageGroupType::ErasureMirror3dc, 3, 4, 1), std::move(dynamic), "");
}

struct TTest {
    TIntrusivePtr<TBlobStorageGroupInfo> Info;
    TIntrusivePtr<TGroupQueues> Queues;
    TBlackboard Blackboard;
    TLogoBlobID Id;
    TLogContext LogCtx{NKikimrServices::BS_PROXY_PUT, false};

    explicit TTest(const TMirror3dcGroupState& states, ui32 cookie = 0)
        : Info(MakeInfo(states))
        , Queues(MakeIntrusive<TGroupQueues>(Info->GetTopology()))
        , Blackboard(Info, Queues, NKikimrBlobStorage::UserData, NKikimrBlobStorage::FastRead)
        , Id(1, 1, 1, 0, 8, cookie)
    {
        LogCtx.LogAcc.IsLogEnabled = false;
        Blackboard.AccelerationMode = TBlackboard::AccelerationModeSkipMarked;
        Blackboard.RegisterBlobForPut(Id, 0);
        TStackVec<TRope, TypicalPartsInBlob> parts(3);
        ErasureSplit(TErasureType::CrcModeNone, Info->Type, TRope(TString("testdata")), parts,
            nullptr, GetDefaultRcBufAllocator());
        for (ui32 part = 0; part < 3; ++part) {
            Blackboard.AddPartToPut(Id, part, std::move(parts[part]));
        }
    }

    ui32 Realm(ui32 disk) {
        return Info->GetVDiskId(Blackboard[Id].Disks[disk].OrderNumber).FailRealm;
    }

    void Set(const TCounts& counts, TBlobState::ESituation situation) {
        for (ui32 disk = 0; disk < 9; ++disk) {
            if (disk / 3 < counts[Realm(disk)]) {
                Blackboard[Id].Disks[disk].DiskParts[disk % 3].Situation = situation;
            }
        }
    }

    EStrategyOutcome Run(TEvBlobStorage::TEvPut::ETactic tactic, bool accelerate = false, TMirror3dcPutOptions options = {}) {
        Blackboard.GroupDiskRequests.PutsPending.clear();
        return TMirror3dcPutStrategy(tactic, options, accelerate).Process(
            LogCtx, Blackboard[Id], *Info, Blackboard, Blackboard.GroupDiskRequests, {});
    }

    EStrategyOutcome RunLegacy(TEvBlobStorage::TEvPut::ETactic tactic, bool accelerate = false, bool mod3x3 = false) {
        Blackboard.GroupDiskRequests.PutsPending.clear();
        if (accelerate) {
            return TAcceleratePut3dcStrategy(tactic, mod3x3).Process(
                LogCtx, Blackboard[Id], *Info, Blackboard, Blackboard.GroupDiskRequests, {});
        }
        return TPut3dcStrategy(tactic, mod3x3).Process(
            LogCtx, Blackboard[Id], *Info, Blackboard, Blackboard.GroupDiskRequests, {});
    }

    ui32 RequestMask() const {
        ui32 mask = 0;
        for (const auto& request : Blackboard.GroupDiskRequests.PutsPending) {
            const ui32 disk = Info->GetIdxInSubgroup(Info->GetVDiskId(request.OrderNumber), Id.Hash());
            UNIT_ASSERT_VALUES_EQUAL(request.Id.PartId(), disk % 3 + 1);
            UNIT_ASSERT(!(mask & (1u << disk)));
            mask |= 1u << disk;
        }
        return mask;
    }

    TCounts Requests() const {
        TCounts counts{};
        for (const auto& request : Blackboard.GroupDiskRequests.PutsPending) {
            ++counts[Info->GetVDiskId(request.OrderNumber).FailRealm];
            const ui32 disk = Info->GetIdxInSubgroup(Info->GetVDiskId(request.OrderNumber), Id.Hash());
            UNIT_ASSERT_VALUES_EQUAL(request.Id.PartId(), disk % 3 + 1);
        }
        return counts;
    }

    void Expect(const TCounts& counts) const {
        const auto actual = Requests();
        for (ui32 realm = 0; realm < 3; ++realm) {
            UNIT_ASSERT_VALUES_EQUAL_C(actual[realm], counts[realm], "realm " << realm);
        }
    }
};

} // namespace

Y_UNIT_TEST_SUITE(TMirror3dcPutStrategyTest) {
    Y_UNIT_TEST(WrittenQuorumUsesCurrentLayoutAndExcludesExpiredDisks) {
        for (ui32 cookie = 0; cookie < 3; ++cookie) {
            TTest t({NKikimrBlobStorage::TGroupState::DC_SOLO_INV1, {TDataCenterState::INCLUDED, TDataCenterState::EXCLUDED, TDataCenterState::EXCLUDED}}, cookie);
            t.Set({2, 3, 3}, TBlobState::ESituation::Present);
            TBlobStorageGroupInfo::TGroupVDisks expired(&t.Info->GetTopology());
            const auto& state = t.Blackboard[t.Id];
            UNIT_ASSERT(state.HasWrittenQuorum(*t.Info, expired));
            for (ui32 disk = 0; disk < 3; ++disk) {
                if (t.Realm(disk) == 0) {
                    expired += TBlobStorageGroupInfo::TGroupVDisks(&t.Info->GetTopology(),
                        t.Info->GetVDiskId(state.Disks[disk].OrderNumber));
                }
            }
            UNIT_ASSERT(!state.HasWrittenQuorum(*t.Info, expired));
        }
    }

    Y_UNIT_TEST(NormalInitialAndPartialRepliesMatchLegacy) {
        for (auto tactic : {TEvBlobStorage::TEvPut::TacticDefault, TEvBlobStorage::TEvPut::TacticMaxThroughput, TEvBlobStorage::TEvPut::TacticMinLatency}) {
            for (bool mod3x3 : {false, true}) {
                const TMirror3dcPutOptions options{.EnableRequestMod3x3ForMinLatency = mod3x3};
                for (ui32 cookie = 0; cookie < 3; ++cookie) {
                    TTest initial({NKikimrBlobStorage::TGroupState::NORMAL, {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::INCLUDED}}, cookie);
                    TTest legacyInitial({NKikimrBlobStorage::TGroupState::NORMAL, {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::INCLUDED}}, cookie);
                    UNIT_ASSERT_VALUES_EQUAL(ui32(initial.Run(tactic, false, options).Value),
                        ui32(legacyInitial.RunLegacy(tactic, false, mod3x3).Value));
                    const ui32 initialMask = initial.RequestMask();
                    UNIT_ASSERT_VALUES_EQUAL(initialMask, legacyInitial.RequestMask());
                    // Every subset of initial requests has replied OK; the others remain Sent.
                    for (ui32 replied = initialMask; ; replied = (replied - 1) & initialMask) {
                        TTest current({NKikimrBlobStorage::TGroupState::NORMAL, {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::INCLUDED}}, cookie);
                        TTest legacy({NKikimrBlobStorage::TGroupState::NORMAL, {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::INCLUDED}}, cookie);
                        for (ui32 disk = 0; disk < 9; ++disk) {
                            if (initialMask & (1u << disk)) {
                                const auto situation = replied & (1u << disk) ? TBlobState::ESituation::Present : TBlobState::ESituation::Sent;
                                current.Blackboard[current.Id].Disks[disk].DiskParts[disk % 3].Situation = situation;
                                legacy.Blackboard[legacy.Id].Disks[disk].DiskParts[disk % 3].Situation = situation;
                            }
                        }
                        const auto context = TStringBuilder() << "tactic " << ui32(tactic)
                            << " 3x3 " << mod3x3 << " cookie " << cookie << " replied " << replied;
                        UNIT_ASSERT_VALUES_EQUAL_C(ui32(current.Run(tactic, false, options).Value),
                            ui32(legacy.RunLegacy(tactic, false, mod3x3).Value), context);
                        UNIT_ASSERT_VALUES_EQUAL_C(current.RequestMask(), legacy.RequestMask(), context);
                        if (!replied) {
                            break;
                        }
                    }
                }
            }
        }
    }

    Y_UNIT_TEST(NormalFailureMasksMatchLegacy) {
        for (auto tactic : {TEvBlobStorage::TEvPut::TacticDefault, TEvBlobStorage::TEvPut::TacticMaxThroughput, TEvBlobStorage::TEvPut::TacticMinLatency}) {
            for (bool mod3x3 : {false, true}) {
                const TMirror3dcPutOptions options{.EnableRequestMod3x3ForMinLatency = mod3x3};
                for (ui32 errors = 0; errors < 512; ++errors) {
                    TTest current({NKikimrBlobStorage::TGroupState::NORMAL, {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::INCLUDED}});
                    TTest legacy({NKikimrBlobStorage::TGroupState::NORMAL, {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::INCLUDED}});
                    for (ui32 disk = 0; disk < 9; ++disk) {
                        if (errors & (1u << disk)) {
                            current.Blackboard[current.Id].Disks[disk].DiskParts[disk % 3].Situation = TBlobState::ESituation::Error;
                            legacy.Blackboard[legacy.Id].Disks[disk].DiskParts[disk % 3].Situation = TBlobState::ESituation::Error;
                        }
                    }
                    const auto context = TStringBuilder() << "tactic " << ui32(tactic)
                        << " 3x3 " << mod3x3 << " errors " << errors;
                    const auto outcome = current.Run(tactic, false, options);
                    UNIT_ASSERT_VALUES_EQUAL_C(ui32(outcome.Value),
                        ui32(legacy.RunLegacy(tactic, false, mod3x3).Value), context);
                    if (outcome == EStrategyOutcome::ERROR) {
                        UNIT_ASSERT_VALUES_EQUAL(current.RequestMask(), 0);
                        UNIT_ASSERT_VALUES_EQUAL(legacy.RequestMask(), 0);
                        continue;
                    }
                    UNIT_ASSERT_VALUES_EQUAL_C(current.RequestMask(), legacy.RequestMask(), context);
                    // Resolve each strategy's own requests successfully and compare completion.
                    for (auto* test : {&current, &legacy}) {
                        for (const auto& request : test->Blackboard.GroupDiskRequests.PutsPending) {
                            test->Blackboard.AddPutOkResponse(request.Id, request.OrderNumber);
                        }
                    }
                    UNIT_ASSERT(current.Run(tactic, false, options) == EStrategyOutcome::DONE);
                    UNIT_ASSERT(legacy.RunLegacy(tactic, false, mod3x3) == EStrategyOutcome::DONE);
                }
            }
        }
    }

    Y_UNIT_TEST(NormalInitialAccelerationMatchesLegacy) {
        for (auto tactic : {TEvBlobStorage::TEvPut::TacticDefault, TEvBlobStorage::TEvPut::TacticMaxThroughput, TEvBlobStorage::TEvPut::TacticMinLatency}) {
            for (bool mod3x3 : {false, true}) {
                const TMirror3dcPutOptions options{.EnableRequestMod3x3ForMinLatency = mod3x3};
                TTest current({NKikimrBlobStorage::TGroupState::NORMAL, {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::INCLUDED}});
                TTest legacy({NKikimrBlobStorage::TGroupState::NORMAL, {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::INCLUDED}});
                UNIT_ASSERT(current.Run(tactic, false, options) == EStrategyOutcome::IN_PROGRESS);
                UNIT_ASSERT(legacy.RunLegacy(tactic, false, mod3x3) == EStrategyOutcome::IN_PROGRESS);
                UNIT_ASSERT_VALUES_EQUAL(ui32(current.Run(tactic, true, options).Value),
                    ui32(legacy.RunLegacy(tactic, true, mod3x3).Value));
                UNIT_ASSERT_VALUES_EQUAL(current.RequestMask(), legacy.RequestMask());
            }
        }
    }

    Y_UNIT_TEST(NormalMinLatencyLosesOneDCInFlight) {
        constexpr auto tactic = TEvBlobStorage::TEvPut::TacticMinLatency;
        for (bool expand : {false, true}) {
            const TMirror3dcPutOptions options{.Enable3Plus3ForMinLatency = expand};
            TTest t(TMirror3dcGroupState{});
            UNIT_ASSERT(t.Run(tactic, false, options) == EStrategyOutcome::IN_PROGRESS);
            UNIT_ASSERT_VALUES_EQUAL(t.RequestMask(), 0b000111111u); // 2+2+2 in both modes.

            // Fail the two initial writes in the last column and their handoff.
            for (ui32 disk : {2u, 5u, 8u}) {
                const auto& state = t.Blackboard[t.Id].Disks[disk];
                UNIT_ASSERT(state.DiskParts[2].Situation == TBlobState::ESituation::Sent);
                t.Blackboard.AddErrorResponse(TLogoBlobID(t.Id, 3), state.OrderNumber, "DC unavailable");
                UNIT_ASSERT(t.Run(tactic, false, options) == EStrategyOutcome::IN_PROGRESS);
                if (disk == 2) {
                    UNIT_ASSERT_VALUES_EQUAL(t.RequestMask(), 1u << 8);
                } else if (disk == 5) {
                    UNIT_ASSERT_VALUES_EQUAL(t.RequestMask(), 0u);
                }
            }
            // Four writes are still pending. Only 3+3 sends the two spare writes.
            UNIT_ASSERT_VALUES_EQUAL(t.RequestMask(), expand ? 0b011000000u : 0u);
            for (ui32 disk : {0u, 1u, 3u, 4u}) {
                t.Blackboard.AddPutOkResponse(TLogoBlobID(t.Id, disk % 3 + 1), t.Blackboard[t.Id].Disks[disk].OrderNumber);
            }
            UNIT_ASSERT(t.Run(tactic, false, options) == EStrategyOutcome::DONE);
            UNIT_ASSERT_VALUES_EQUAL(t.RequestMask(), 0u);
        }
    }

    Y_UNIT_TEST(NormalMinLatencyFlags) {
        constexpr auto tactic = TEvBlobStorage::TEvPut::TacticMinLatency;
        for (bool mod3x3 : {false, true}) {
            for (bool expand : {false, true}) {
                const TMirror3dcPutOptions options{
                    .EnableRequestMod3x3ForMinLatency = mod3x3,
                    .Enable3Plus3ForMinLatency = expand,
                };
                const ui32 copies = mod3x3 || expand ? 3 : 2;
                for (ui32 cookie = 0; cookie < 3; ++cookie) {
                    TTest healthy(TMirror3dcGroupState{}, cookie);
                    healthy.Blackboard[healthy.Id].Disks[0].IsSlow = true;
                    UNIT_ASSERT(healthy.Run(tactic, false, options) == EStrategyOutcome::IN_PROGRESS);
                    healthy.Expect(mod3x3 ? TCounts{3, 3, 3} : TCounts{2, 2, 2});
                    UNIT_ASSERT_VALUES_EQUAL(bool(healthy.RequestMask() & 1u), mod3x3);

                    TTest degraded(TMirror3dcGroupState{}, cookie);
                    degraded.Set({0, 0, 3}, TBlobState::ESituation::Error);
                    UNIT_ASSERT(degraded.Run(tactic, false, options) == EStrategyOutcome::IN_PROGRESS);
                    degraded.Expect({copies, copies, 0});
                    UNIT_ASSERT(degraded.Run(tactic, false, options) == EStrategyOutcome::IN_PROGRESS);
                    degraded.Expect({0, 0, 0});
                    // Extra requests never raise the acknowledgement threshold.
                    degraded.Set({2, 2, 0}, TBlobState::ESituation::Present);
                    UNIT_ASSERT(degraded.Run(tactic, false, options) == EStrategyOutcome::DONE);
                    degraded.Expect({0, 0, 0});

                    TTest accelerated(TMirror3dcGroupState{}, cookie);
                    accelerated.Set({0, 0, 3}, TBlobState::ESituation::Error);
                    accelerated.Set({1, 0, 0}, TBlobState::ESituation::Sent);
                    UNIT_ASSERT(accelerated.Run(tactic, true, options) == EStrategyOutcome::IN_PROGRESS);
                    accelerated.Expect({2, copies, 0});
                }
            }
        }
    }

    Y_UNIT_TEST(NormalFailureModelIsCheckedBeforeWrittenQuorum) {
        for (auto tactic : {TEvBlobStorage::TEvPut::TacticMaxThroughput, TEvBlobStorage::TEvPut::TacticMinLatency}) {
            TTest current({NKikimrBlobStorage::TGroupState::NORMAL, {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::INCLUDED}});
            TTest legacy({NKikimrBlobStorage::TGroupState::NORMAL, {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::INCLUDED}});
            for (auto* test : {&current, &legacy}) {
                test->Set({3, 3, 3}, TBlobState::ESituation::Present);
                test->Set({2, 2, 0}, TBlobState::ESituation::Error); // Remaining copies 1+1+3 satisfy W, errors violate legacy's E.
            }
            UNIT_ASSERT(current.Run(tactic) == EStrategyOutcome::ERROR);
            UNIT_ASSERT(legacy.RunLegacy(tactic) == EStrategyOutcome::ERROR);
            UNIT_ASSERT_VALUES_EQUAL(current.RequestMask(), 0);
            UNIT_ASSERT_VALUES_EQUAL(legacy.RequestMask(), 0);
        }
    }

    Y_UNIT_TEST(FailureModelUsesCurrentEnsuredLayoutAndIgnoresRecoveryAndFailedRealms) {
        for (ui32 cookie = 0; cookie < 3; ++cookie) {
            for (auto tactic : {TEvBlobStorage::TEvPut::TacticMaxThroughput, TEvBlobStorage::TEvPut::TacticMinLatency}) {
                for (bool accelerate : {false, true}) {
                    TTest inv1({NKikimrBlobStorage::TGroupState::DC_SOLO_RECOVERY_INV1, {TDataCenterState::INCLUDED, TDataCenterState::RECOVERING, TDataCenterState::EXCLUDED}}, cookie);
                    inv1.Set({1, 0, 0}, TBlobState::ESituation::Error); // E=1 in I; W=2+2 is still attainable.
                    UNIT_ASSERT(inv1.Run(tactic, accelerate) == EStrategyOutcome::ERROR);
                    inv1.Expect({0, 0, 0});

                    TTest inv2({NKikimrBlobStorage::TGroupState::DC_SOLO_RECOVERY_INV2, {TDataCenterState::INCLUDED, TDataCenterState::RECOVERING, TDataCenterState::EXCLUDED}}, cookie);
                    inv2.Set({1, 0, 3}, TBlobState::ESituation::Error); // E=2 permits one failed disk in I.
                    UNIT_ASSERT(inv2.Run(tactic, accelerate) == EStrategyOutcome::IN_PROGRESS);

                    TTest recovering({NKikimrBlobStorage::TGroupState::DC_RECOVERY_INV1, {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::RECOVERING}}, cookie);
                    recovering.Set({1, 0, 3}, TBlobState::ESituation::Error); // E=1+1 uses only I realms.
                    UNIT_ASSERT(recovering.Run(tactic, accelerate) == EStrategyOutcome::IN_PROGRESS);
                    recovering.Set({1, 1, 3}, TBlobState::ESituation::Error);
                    UNIT_ASSERT(recovering.Run(tactic, accelerate) == EStrategyOutcome::ERROR);
                    recovering.Expect({0, 0, 0});
                }
            }
        }
    }

    Y_UNIT_TEST(InitialLayoutsFollowRealmRoles) {
        struct TCase {
            TMirror3dcGroupState States;
            TCounts Throughput;
            TCounts Latency;
        };
        const TCase cases[] = {
            {{NKikimrBlobStorage::TGroupState::NORMAL, {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::INCLUDED}}, {1, 1, 1}, {2, 2, 2}}, // W = 1+1+1 OR 2+2.
            {{NKikimrBlobStorage::TGroupState::DC_RECOVERY_INV1, {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::RECOVERING}}, {1, 1, 1}, {2, 2, 1}}, // Union of 1+1+1 and 2+2 in I/I.
            {{NKikimrBlobStorage::TGroupState::DC_FAILURE_INV1, {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::EXCLUDED}}, {2, 2, 0}, {3, 3, 0}}, // W = 2+2, expand to 3+3.
            {{NKikimrBlobStorage::TGroupState::DC_FAILURE_INV2, {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::EXCLUDED}}, {2, 2, 0}, {3, 3, 0}},
            {{NKikimrBlobStorage::TGroupState::DC_SOLO_INV1, {TDataCenterState::INCLUDED, TDataCenterState::EXCLUDED, TDataCenterState::EXCLUDED}}, {2, 0, 0}, {3, 0, 0}},
            {{NKikimrBlobStorage::TGroupState::DC_SOLO_INV2, {TDataCenterState::INCLUDED, TDataCenterState::EXCLUDED, TDataCenterState::EXCLUDED}}, {2, 0, 0}, {3, 0, 0}},
            {{NKikimrBlobStorage::TGroupState::DC_SOLO_RECOVERY_INV1, {TDataCenterState::INCLUDED, TDataCenterState::RECOVERING, TDataCenterState::EXCLUDED}}, {2, 2, 0}, {3, 3, 0}}, // W = 2+2 in I/R.
        };
        for (const auto& test : cases) {
            std::array<ui32, 3> permutation = {0, 1, 2};
            do {
                for (ui32 cookie = 0; cookie < 3; ++cookie) {
                    for (auto tactic : {TEvBlobStorage::TEvPut::TacticDefault, TEvBlobStorage::TEvPut::TacticMaxThroughput, TEvBlobStorage::TEvPut::TacticMinLatency}) {
                        TTest t({test.States.State, {test.States.FailRealmStates[permutation[0]], test.States.FailRealmStates[permutation[1]], test.States.FailRealmStates[permutation[2]]}}, cookie);
                        UNIT_ASSERT(t.Run(tactic) == EStrategyOutcome::IN_PROGRESS);
                        const auto& expected = tactic == TEvBlobStorage::TEvPut::TacticMinLatency ? test.Latency : test.Throughput;
                        t.Expect({expected[permutation[0]], expected[permutation[1]], expected[permutation[2]]});
                        // Re-running while all requests are pending does not send duplicates.
                        UNIT_ASSERT(t.Run(tactic) == EStrategyOutcome::IN_PROGRESS);
                        t.Expect({0, 0, 0});
                    }
                }
            } while (std::next_permutation(permutation.begin(), permutation.end()));
        }
    }

    Y_UNIT_TEST(PresentAndSentReduceNewRequests) {
        TTest throughput({NKikimrBlobStorage::TGroupState::NORMAL, {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::INCLUDED}});
        throughput.Set({2, 0, 0}, TBlobState::ESituation::Present);
        UNIT_ASSERT(throughput.Run(TEvBlobStorage::TEvPut::TacticMaxThroughput) == EStrategyOutcome::IN_PROGRESS);
        throughput.Expect({0, 1, 1}); // Prefer three realms even with two copies in the first.

        TTest latency({NKikimrBlobStorage::TGroupState::NORMAL, {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::INCLUDED}});
        latency.Set({1, 0, 0}, TBlobState::ESituation::Present);
        latency.Set({0, 1, 0}, TBlobState::ESituation::Sent);
        UNIT_ASSERT(latency.Run(TEvBlobStorage::TEvPut::TacticMinLatency) == EStrategyOutcome::IN_PROGRESS);
        latency.Expect({1, 1, 2}); // Complete the 3x2 rectangle without repeating writes.
    }

    Y_UNIT_TEST(PartialRectangleAndErrorFallback) {
        for (auto tactic : {TEvBlobStorage::TEvPut::TacticMaxThroughput, TEvBlobStorage::TEvPut::TacticMinLatency}) {
            TTest t({NKikimrBlobStorage::TGroupState::NORMAL, {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::INCLUDED}});
            t.Set({0, 1, 3}, TBlobState::ESituation::Error); // Available: 3+2+0; only W = 2+2 remains.
            UNIT_ASSERT(t.Run(tactic, false, {.Enable3Plus3ForMinLatency = true}) == EStrategyOutcome::IN_PROGRESS);
            t.Expect(tactic == TEvBlobStorage::TEvPut::TacticMinLatency ? TCounts{3, 2, 0} : TCounts{2, 2, 0});
        }
        TTest t({NKikimrBlobStorage::TGroupState::NORMAL, {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::INCLUDED}});
        t.Set({0, 2, 2}, TBlobState::ESituation::Error); // W is attainable, but the errors exceed E.
        UNIT_ASSERT(t.Run(TEvBlobStorage::TEvPut::TacticMinLatency) == EStrategyOutcome::ERROR);
        t.Expect({0, 0, 0});
    }

    Y_UNIT_TEST(RecoveryCannotReplaceAnAvailableNormalRealm) {
        TTest t({NKikimrBlobStorage::TGroupState::DC_RECOVERY_INV1, {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::RECOVERING}});
        t.Set({2, 0, 2}, TBlobState::ESituation::Present);
        UNIT_ASSERT(t.Run(TEvBlobStorage::TEvPut::TacticMaxThroughput) == EStrategyOutcome::IN_PROGRESS);
        t.Expect({0, 1, 0}); // Complete 1+1+1, not 2+2 in I/R.
        t.Set({0, 3, 0}, TBlobState::ESituation::Error);
        UNIT_ASSERT(t.Run(TEvBlobStorage::TEvPut::TacticMaxThroughput) == EStrategyOutcome::ERROR);
        t.Expect({0, 0, 0});
    }

    Y_UNIT_TEST(DoneUsesWriteWithoutWaitingForDurability) {
        TTest t({NKikimrBlobStorage::TGroupState::DC_RECOVERY_INV1, {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::RECOVERING}});
        t.Set({2, 2, 0}, TBlobState::ESituation::Present); // W = 2+2 is complete, D = 1+1+1 is not.
        UNIT_ASSERT(t.Run(TEvBlobStorage::TEvPut::TacticMinLatency) == EStrategyOutcome::DONE);
        t.Expect({0, 0, 0});

        TTest solo({NKikimrBlobStorage::TGroupState::DC_SOLO_INV1, {TDataCenterState::INCLUDED, TDataCenterState::EXCLUDED, TDataCenterState::EXCLUDED}});
        solo.Set({3, 3, 3}, TBlobState::ESituation::Present);
        solo.Set({1, 0, 0}, TBlobState::ESituation::Error); // Violates E = 1 but W = 2 remains satisfied.
        UNIT_ASSERT(solo.Run(TEvBlobStorage::TEvPut::TacticMaxThroughput) == EStrategyOutcome::ERROR);
        solo.Expect({0, 0, 0});
    }

    Y_UNIT_TEST(AccelerationUsesFreshDisks) {
        for (auto tactic : {TEvBlobStorage::TEvPut::TacticMaxThroughput, TEvBlobStorage::TEvPut::TacticMinLatency}) {
            TTest t({NKikimrBlobStorage::TGroupState::NORMAL, {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::INCLUDED}});
            UNIT_ASSERT(t.Run(tactic) == EStrategyOutcome::IN_PROGRESS);
            UNIT_ASSERT(t.Run(tactic, true) == EStrategyOutcome::IN_PROGRESS);
            t.Expect({1, 1, 1});
            UNIT_ASSERT(t.Run(tactic) == EStrategyOutcome::IN_PROGRESS);
            t.Expect({0, 0, 0});
        }
        TTest t({NKikimrBlobStorage::TGroupState::DC_SOLO_RECOVERY_INV1, {TDataCenterState::INCLUDED, TDataCenterState::RECOVERING, TDataCenterState::EXCLUDED}});
        t.Set({1, 1, 0}, TBlobState::ESituation::Present);
        UNIT_ASSERT(t.Run(TEvBlobStorage::TEvPut::TacticMaxThroughput) == EStrategyOutcome::IN_PROGRESS);
        t.Expect({1, 1, 0});
        UNIT_ASSERT(t.Run(TEvBlobStorage::TEvPut::TacticMaxThroughput, true) == EStrategyOutcome::IN_PROGRESS);
        t.Expect({1, 1, 0});
        UNIT_ASSERT(t.Run(TEvBlobStorage::TEvPut::TacticMaxThroughput, true) == EStrategyOutcome::IN_PROGRESS);
        t.Expect({0, 0, 0}); // All remaining disks already have a pending write.
    }

    Y_UNIT_TEST(SlowDisksAreAvoidedOnlyWhileQuorumRemainsPossible) {
        TTest t({NKikimrBlobStorage::TGroupState::NORMAL, {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::INCLUDED}});
        for (ui32 disk = 0; disk < 9; ++disk) {
            t.Blackboard[t.Id].Disks[disk].IsSlow = t.Realm(disk) == 2;
        }
        UNIT_ASSERT(t.Run(TEvBlobStorage::TEvPut::TacticMaxThroughput) == EStrategyOutcome::IN_PROGRESS);
        t.Expect({2, 2, 0});

        TTest solo({NKikimrBlobStorage::TGroupState::DC_SOLO_INV1, {TDataCenterState::INCLUDED, TDataCenterState::EXCLUDED, TDataCenterState::EXCLUDED}});
        for (auto& disk : solo.Blackboard[solo.Id].Disks) {
            disk.IsSlow = true;
        }
        UNIT_ASSERT(solo.Run(TEvBlobStorage::TEvPut::TacticMaxThroughput) == EStrategyOutcome::IN_PROGRESS);
        solo.Expect({2, 0, 0});
    }

    Y_UNIT_TEST(Explicit3x3ModeStillSkipsFailedRealms) {
        const TMirror3dcPutOptions options{.EnableRequestMod3x3ForMinLatency = true};
        TTest normal({NKikimrBlobStorage::TGroupState::NORMAL, {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::INCLUDED}});
        UNIT_ASSERT(normal.Run(TEvBlobStorage::TEvPut::TacticMinLatency, false, options) == EStrategyOutcome::IN_PROGRESS);
        normal.Expect({3, 3, 3});
        TTest failed({NKikimrBlobStorage::TGroupState::DC_FAILURE, {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::LEAVING}});
        UNIT_ASSERT(failed.Run(TEvBlobStorage::TEvPut::TacticMinLatency, false, options) == EStrategyOutcome::IN_PROGRESS);
        failed.Expect({3, 3, 0});
        // Explicit 3x3 mode must also reject errors that exceed E.
        TTest partial({NKikimrBlobStorage::TGroupState::NORMAL, {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::INCLUDED}});
        partial.Set({1, 1, 2}, TBlobState::ESituation::Error);
        UNIT_ASSERT(partial.Run(TEvBlobStorage::TEvPut::TacticMinLatency, false, options) == EStrategyOutcome::ERROR);
        partial.Expect({0, 0, 0});
    }

    Y_UNIT_TEST(InvalidStateDoesNotSendWrites) {
        TTest t({NKikimrBlobStorage::TGroupState::NORMAL, {TDataCenterState::INCLUDED, TDataCenterState::RECOVERING, TDataCenterState::RECOVERING}});
        UNIT_ASSERT(t.Run(TEvBlobStorage::TEvPut::TacticMaxThroughput) == EStrategyOutcome::ERROR);
        t.Expect({0, 0, 0});
    }

    Y_UNIT_TEST(EveryFailureMaskTerminatesAccordingToWriteQuorumAndFailureModel) {
        // 512 binary failure masks, not a Cartesian product of all reply statuses.
        for (const auto states : {TMirror3dcGroupState{NKikimrBlobStorage::TGroupState::NORMAL, {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::INCLUDED}}, TMirror3dcGroupState{NKikimrBlobStorage::TGroupState::DC_RECOVERY_INV1, {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::RECOVERING}},
                TMirror3dcGroupState{NKikimrBlobStorage::TGroupState::DC_FAILURE_INV1, {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::EXCLUDED}}, TMirror3dcGroupState{NKikimrBlobStorage::TGroupState::DC_SOLO_RECOVERY_INV1, {TDataCenterState::INCLUDED, TDataCenterState::RECOVERING, TDataCenterState::EXCLUDED}}, TMirror3dcGroupState{NKikimrBlobStorage::TGroupState::DC_SOLO_INV1, {TDataCenterState::INCLUDED, TDataCenterState::EXCLUDED, TDataCenterState::EXCLUDED}}}) {
            for (auto tactic : {TEvBlobStorage::TEvPut::TacticMaxThroughput, TEvBlobStorage::TEvPut::TacticMinLatency}) {
                for (ui32 errors = 0; errors < 512; ++errors) {
                    TTest t(states);
                    const auto checker = t.Info->TryPrepareBlobQuorum(t.Id.Hash());
                    UNIT_ASSERT(checker);
                    const auto possible = TBlobStorageGroupInfo::TSubgroupVDisks::CreateFromMask(
                        &t.Info->GetTopology(), 511 ^ errors);
                    TBlobStorageGroupInfo::TSubgroupVDisks observedFailures(&t.Info->GetTopology());
                    ui32 sent = 0;
                    for (ui32 step = 0; ; ++step) {
                        UNIT_ASSERT(step < 10);
                        const auto outcome = t.Run(tactic);
                        if (outcome != EStrategyOutcome::IN_PROGRESS) {
                            const bool failureModel = checker->CheckFailModelForSubgroup(observedFailures);
                            const bool expected = failureModel && checker->CheckQuorumForSubgroup(possible);
                            UNIT_ASSERT_VALUES_EQUAL_C(outcome == EStrategyOutcome::DONE, expected,
                                "errors " << errors << " tactic " << static_cast<ui32>(tactic));
                            break;
                        }
                        UNIT_ASSERT(!t.Blackboard.GroupDiskRequests.PutsPending.empty());
                        for (const auto& request : t.Blackboard.GroupDiskRequests.PutsPending) {
                            const ui32 disk = t.Info->GetIdxInSubgroup(t.Info->GetVDiskId(request.OrderNumber), t.Id.Hash());
                            UNIT_ASSERT(!(sent & (1u << disk)));
                            UNIT_ASSERT(states.FailRealmStates[t.Realm(disk)] != TDataCenterState::EXCLUDED);
                            sent |= 1u << disk;
                            if (errors & (1u << disk)) {
                                observedFailures += TBlobStorageGroupInfo::TSubgroupVDisks(&t.Info->GetTopology(), disk);
                                t.Blackboard.AddErrorResponse(request.Id, request.OrderNumber, "test error");
                            } else {
                                t.Blackboard.AddPutOkResponse(request.Id, request.OrderNumber);
                            }
                        }
                    }
                }
            }
        }
    }

}

} // namespace NKikimr
