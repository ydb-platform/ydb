#include "dsproxy_env_mock_ut.h"
#include "dsproxy_test_state_ut.h"

#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo_mirror3dc_state.h>

using TDataCenterState = NKikimrBlobStorage::TDataCenterState;

namespace NKikimr {
namespace {

using TCounts = std::array<ui32, 3>;

enum class ERead { Range, Index, Get, Restore, VerifyKeep };
enum class EGcFlags { None, KeepFirst, DoNotKeepFirst, KeepInIndexOnly, KeepOnData };

void CheckRead(ERead operation, const TMirror3dcGroupState& realms, const TCounts& copies,
        const TCounts& failures, NKikimrProto::EReplyStatus expected, bool phantomCheck = false,
        bool expectRestore = false, bool expectBlobError = false, EGcFlags gcFlags = EGcFlags::None) {
    const bool range = operation == ERead::Range;
    const bool verify = operation == ERead::VerifyKeep;
    ui32 writes = 0;
    bool sentKeep = false;
    bool sentDoNotKeep = false;
    TTestBasicRuntime runtime;
    runtime.SetDispatchTimeout(TDuration::Seconds(10));
    SetupRuntime(runtime);
    TDSProxyEnv env;
    env.Configure(runtime, TBlobStorageGroupType(TErasureType::ErasureMirror3dc),
        0, 0, TBlobStorageGroupInfo::EEM_NONE, DormantTimeoutDefaultControl, false, TVector<EMirror3dcFailRealmState>(realms.FailRealmStates.begin(), realms.FailRealmStates.end()), realms.State);
    TTestState state(runtime, env.Info);
    auto& group = state.GetGroupMock();
    const TString data = "testdata";
    const TLogoBlobID id(72075186224047637, 1, 1, 0, data.size(), 1);
    for (ui32 disk = 0; disk < 9; ++disk) {
        const auto vdisk = env.Info->GetVDiskInSubgroup(disk, id.Hash());
        const ui32 realm = vdisk.FailRealm;
        UNIT_ASSERT(copies[realm] + failures[realm] <= 3);
        if (disk / 3 < copies[realm]) {
            group.PutPartAtSlot(id, disk, disk % 3 + 1, data);
        }
        if (disk / 3 >= 3 - failures[realm]) {
            group.SetError(vdisk, NKikimrProto::ERROR);
        }
    }
    if (range) {
        runtime.Send(IEventHandle::Create(env.RealProxyActorId, state.EdgeActor,
            NActors::NewEvent<TEvBlobStorage::TEvRange>(id.TabletID(), id, id,
                false, TInstant::Max(), true)), 0, true);
    } else {
        auto query = NActors::MakeEventUnique<TEvBlobStorage::TEvGet>(id, 0, 0, TInstant::Max(),
            NKikimrBlobStorage::FastRead, operation != ERead::Get, operation == ERead::Index || verify);
        query->VerifyKeepFlags = verify;
        query->PhantomCheck = phantomCheck;
        runtime.Send(IEventHandle::Create(env.RealProxyActorId, state.EdgeActor, query.release()), 0, true);
    }
    for (;;) {
        TAutoPtr<IEventHandle> handle;
        auto [get, put, rangeResult, indexResult] = runtime.GrabEdgeEventsRethrow<TEvBlobStorage::TEvVGet, TEvBlobStorage::TEvVPut,
            TEvBlobStorage::TEvRangeResult, TEvBlobStorage::TEvGetResult>(handle);
        if (get) {
            const auto vdisk = VDiskIDFromVDiskID(get->Record.GetVDiskID());
            UNIT_ASSERT(IsReadable(realms.FailRealmStates[vdisk.FailRealm]) || (verify && env.Info->IsWriteTargetRealm(vdisk.FailRealm)));
            UNIT_ASSERT(!verify || get->Record.GetIndexOnly());
            const ui32 disk = env.Info->GetIdxInSubgroup(vdisk, id.Hash());
            TEvBlobStorage::TEvVGet::TPtr request(
                static_cast<TEventHandle<TEvBlobStorage::TEvVGet>*>(handle.Release()));
            auto reply = state.CreateEventResultPtr(request, NKikimrProto::UNKNOWN);
            if (range || !get->Record.GetIndexOnly() || disk / 3 >= 3 - failures[vdisk.FailRealm]) {
                group.OnVGet(*request->Get(), *reply->Get());
            } else {
                // Index VGet replies identify the full blob and describe local parts in ingress.
                reply->Get()->Record.SetStatus(NKikimrProto::OK);
                reply->Get()->Record.SetCookie(get->Record.GetCookie());
                const bool present = disk / 3 < copies[vdisk.FailRealm];
                TIngress ingress;
                if (present) {
                    ingress = *TIngress::CreateIngressWithLocal(&env.Info->GetTopology(),
                        TVDiskIdShort(vdisk), TLogoBlobID(id, disk % 3 + 1));
                }
                ui64 raw = ingress.Raw();
                ui64 cookie = get->Record.GetExtremeQueries(0).GetCookie();
                const auto local = ingress.LocalParts(env.Info->Type);
                reply->Get()->AddResult(present ? NKikimrProto::OK : NKikimrProto::NODATA,
                    id, &cookie, &raw, &local, false, false);
            }
            if (gcFlags == EGcFlags::KeepOnData) {
                for (auto& item : *reply->Get()->Record.MutableResult()) {
                    item.SetKeep(item.GetStatus() == NKikimrProto::OK);
                }
            } else if (gcFlags != EGcFlags::None) {
                const bool keep = gcFlags == EGcFlags::KeepInIndexOnly ? get->Record.GetIndexOnly()
                    : gcFlags == EGcFlags::KeepFirst ? !sentKeep : sentDoNotKeep;
                for (auto& item : *reply->Get()->Record.MutableResult()) {
                    if (keep) {
                        item.SetKeep(true);
                        sentKeep = true;
                    } else {
                        item.SetDoNotKeep(true);
                        sentDoNotKeep = true;
                    }
                }
            }
            runtime.Send(reply.Release());
        } else if (put) {
            UNIT_ASSERT(!verify);
            const auto vdisk = VDiskIDFromVDiskID(put->Record.GetVDiskID());
            UNIT_ASSERT(realms.FailRealmStates[vdisk.FailRealm] != TDataCenterState::EXCLUDED);
            TEvBlobStorage::TEvVPut::TPtr request(
                static_cast<TEventHandle<TEvBlobStorage::TEvVPut>*>(handle.Release()));
            auto reply = state.CreateEventResultPtr(request, group.OnVPut(*request->Get()), vdisk);
            runtime.Send(reply.Release());
            ++writes;
        } else if (rangeResult) {
            UNIT_ASSERT(range);
            UNIT_ASSERT_VALUES_EQUAL(rangeResult->Status,
                expected == NKikimrProto::NODATA ? NKikimrProto::OK : expected);
            if (rangeResult->Status == NKikimrProto::OK) {
                UNIT_ASSERT_VALUES_EQUAL(rangeResult->Responses.size(), expected == NKikimrProto::OK ? 1 : 0);
            }
            break;
        } else {
            UNIT_ASSERT(!range && indexResult);
            UNIT_ASSERT_VALUES_EQUAL_C(indexResult->Status,
                verify || expected == NKikimrProto::NODATA || expectBlobError ? NKikimrProto::OK : expected,
                "operation# " << static_cast<ui32>(operation) << " ErrorReason# " << indexResult->ErrorReason);
            if (indexResult->Status == NKikimrProto::OK) {
                UNIT_ASSERT_VALUES_EQUAL(indexResult->ResponseSz, 1);
                UNIT_ASSERT_VALUES_EQUAL(indexResult->Responses[0].Status, expected);
                if (gcFlags == EGcFlags::KeepOnData) {
                    UNIT_ASSERT(indexResult->Responses[0].Keep && !indexResult->Responses[0].DoNotKeep);
                } else if (gcFlags != EGcFlags::None) {
                    UNIT_ASSERT(sentKeep && sentDoNotKeep);
                    UNIT_ASSERT(!indexResult->Responses[0].Keep);
                    UNIT_ASSERT(indexResult->Responses[0].DoNotKeep);
                }
                if (expected == NKikimrProto::OK && operation != ERead::Index && !verify && !phantomCheck) {
                    UNIT_ASSERT_VALUES_EQUAL(indexResult->Responses[0].Buffer.ConvertToString(), data);
                }
                if (phantomCheck && expected == NKikimrProto::NODATA) {
                    UNIT_ASSERT(indexResult->Responses[0].LooksLikePhantom.value_or(false));
                }
            }
            break;
        }
    }
    if (expectRestore) {
        UNIT_ASSERT(writes > 0);
    }
}

void CheckPut(const TMirror3dcGroupState& realms, const TCounts& failures, NKikimrProto::EReplyStatus expected) {
    TTestBasicRuntime runtime;
    runtime.SetDispatchTimeout(TDuration::Seconds(10));
    SetupRuntime(runtime);
    TDSProxyEnv env;
    env.Configure(runtime, TBlobStorageGroupType(TErasureType::ErasureMirror3dc),
        0, 0, TBlobStorageGroupInfo::EEM_NONE, DormantTimeoutDefaultControl, false, TVector<EMirror3dcFailRealmState>(realms.FailRealmStates.begin(), realms.FailRealmStates.end()), realms.State);
    TTestState state(runtime, env.Info);
    auto& group = state.GetGroupMock();
    const TString data = "testdata";
    const TLogoBlobID id(72075186224047637, 1, 1, 0, data.size(), 1);
    for (ui32 disk = 0; disk < 9; ++disk) {
        const auto vdisk = env.Info->GetVDiskInSubgroup(disk, id.Hash());
        if (disk / 3 < failures[vdisk.FailRealm]) {
            group.SetError(vdisk, NKikimrProto::ERROR);
        }
    }
    const TBlobTestSet::TBlob blob(id, data);
    auto query = state.CreatePutRequest(blob, TEvBlobStorage::TEvPut::TacticMaxThroughput,
        NKikimrBlobStorage::TabletLog);
    runtime.Register(env.CreatePutRequestActor(query).release());
    for (;;) {
        TAutoPtr<IEventHandle> handle;
        auto [put, result] = runtime.GrabEdgeEventsRethrow<TEvBlobStorage::TEvVPut,
            TEvBlobStorage::TEvPutResult>(handle);
        if (result) {
            UNIT_ASSERT_VALUES_EQUAL(result->Status, expected);
            break;
        }
        UNIT_ASSERT(put);
        const auto vdisk = VDiskIDFromVDiskID(put->Record.GetVDiskID());
        UNIT_ASSERT(realms.FailRealmStates[vdisk.FailRealm] != TDataCenterState::EXCLUDED);
        TEvBlobStorage::TEvVPut::TPtr request(
            static_cast<TEventHandle<TEvBlobStorage::TEvVPut>*>(handle.Release()));
        auto reply = state.CreateEventResultPtr(request, group.OnVPut(*request->Get()), vdisk);
        runtime.Send(reply.Release());
    }
}

} // namespace

Y_UNIT_TEST_SUITE(TDSProxyIndexRestoreGet) {
    Y_UNIT_TEST(MalformedIndexReplies) {
        TTestBasicRuntime runtime;
        SetupRuntime(runtime);
        TDSProxyEnv env;
        env.Configure(runtime, TBlobStorageGroupType::ErasureNone, 0, 0, TBlobStorageGroupInfo::EEM_NONE);
        TTestState state(runtime, env.Info);
        const TLogoBlobID first(123456, 1, 1, 0, 8, 1);
        const TLogoBlobID last(123456, 1, 1, 0, 8, 2);
        for (auto operation : {ERead::Range, ERead::Index, ERead::VerifyKeep}) {
            const bool range = operation == ERead::Range;
            auto check = [&](const std::function<void(NKikimrBlobStorage::TEvVGetResult&)>& corrupt, bool reverse = false) {
                if (range) {
                    runtime.Send(IEventHandle::Create(env.RealProxyActorId, state.EdgeActor,
                        NActors::NewEvent<TEvBlobStorage::TEvRange>(first.TabletID(), reverse ? last : first,
                            reverse ? first : last, false, TInstant::Max(), true)));
                } else {
                    using TGet = TEvBlobStorage::TEvGet;
                    TArrayHolder<TGet::TQuery> queries(new TGet::TQuery[2]);
                    queries[0].Set(first);
                    queries[1].Set(last);
                    auto get = NActors::MakeEventUnique<TGet>(queries, 2, TInstant::Max(), NKikimrBlobStorage::FastRead, true, true);
                    get->VerifyKeepFlags = operation == ERead::VerifyKeep;
                    runtime.Send(IEventHandle::Create(env.RealProxyActorId, state.EdgeActor, get.release()));
                }
                auto request = state.GrabEventPtr<TEvBlobStorage::TEvVGet>();
                auto reply = state.CreateEventResultPtr(request, NKikimrProto::OK);
                auto& record = reply->Get()->Record;
                if (range) {
                    reply->Get()->AddResult(NKikimrProto::OK, reverse ? last : first);
                    reply->Get()->AddResult(NKikimrProto::OK, reverse ? first : last);
                } else {
                    record.SetCookie(request->Get()->Record.GetCookie());
                    for (const auto& query : request->Get()->Record.GetExtremeQueries()) {
                        const ui64 cookie = query.GetCookie();
                        reply->Get()->AddResult(NKikimrProto::NODATA, LogoBlobIDFromLogoBlobID(query.GetId()), &cookie);
                    }
                }
                UNIT_ASSERT_VALUES_EQUAL(record.ResultSize(), 2);
                corrupt(record);
                runtime.Send(reply.Release());
                if (range) {
                    auto result = state.GrabEventPtr<TEvBlobStorage::TEvRangeResult>();
                    UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::ERROR);
                    UNIT_ASSERT(!result->Get()->ErrorReason.empty());
                    UNIT_ASSERT(result->Get()->Responses.empty());
                } else {
                    auto result = state.GrabEventPtr<TEvBlobStorage::TEvGetResult>();
                    UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::ERROR);
                    UNIT_ASSERT(!result->Get()->ErrorReason.empty());
                    UNIT_ASSERT_VALUES_EQUAL(result->Get()->Responses[0].Status, NKikimrProto::ERROR);
                    UNIT_ASSERT_VALUES_EQUAL(result->Get()->Responses[1].Status, NKikimrProto::ERROR);
                }
            };
            check([](auto& r) { r.SetStatus(NKikimrProto::NOT_YET); });
            check([](auto& r) { r.MutableResult(1)->ClearStatus(); });
            check([](auto& r) { r.MutableResult(1)->SetStatus(NKikimrProto::ALREADY); });
            check([](auto& r) { r.MutableResult(1)->ClearBlobID(); });
            check([&](auto& r) { LogoBlobIDFromLogoBlobID(TLogoBlobID(last, 1), r.MutableResult(1)->MutableBlobID()); });
            check([](auto& r) { r.MutableResult(1)->AddParts(0); });
            check([](auto& r) { r.MutableResult(1)->AddParts(2); });
            if (range) {
                check([](auto& r) { r.MutableResult(1)->SetStatus(NKikimrProto::NODATA); });
                for (bool reverse : {false, true}) {
                    check([](auto& r) { r.MutableResult()->SwapElements(0, 1); }, reverse);
                }
            } else {
                check([](auto& r) { r.ClearCookie(); });
                check([](auto& r) { r.SetCookie(0); });
                check([](auto& r) { r.SetCookie(2); });
                check([](auto& r) { r.MutableResult(0)->ClearCookie(); });
                check([](auto& r) { r.MutableResult(1)->SetCookie(2); });
                check([](auto& r) { r.MutableResult(0)->SetCookie(ui64(1) << 32); });
                check([&](auto& r) { LogoBlobIDFromLogoBlobID(first, r.MutableResult(1)->MutableBlobID()); });
                check([](auto& r) { *r.MutableResult(1) = r.GetResult(0); });
                check([](auto& r) { r.MutableResult()->RemoveLast(); });
            }
        }
    }

    Y_UNIT_TEST(DoNotKeepOverridesKeepAcrossDisks) {
        const TMirror3dcGroupState normal{NKikimrBlobStorage::TGroupState::NORMAL,
            {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::INCLUDED}};
        for (const auto operation : {ERead::Get, ERead::Index}) {
            for (const auto flags : {EGcFlags::KeepFirst, EGcFlags::DoNotKeepFirst}) {
                CheckRead(operation, normal, {}, {}, NKikimrProto::NODATA, false, false, false, flags);
            }
        }
    }

    Y_UNIT_TEST(RestoreReadDoNotKeepOverridesIndexKeep) {
        const TMirror3dcGroupState solo{NKikimrBlobStorage::TGroupState::DC_SOLO_INV1,
            {TDataCenterState::INCLUDED, TDataCenterState::EXCLUDED, TDataCenterState::EXCLUDED}};
        CheckRead(ERead::Index, solo, {1, 0, 0}, {}, NKikimrProto::OK, false, true, false,
            EGcFlags::KeepInIndexOnly);
    }

    Y_UNIT_TEST(KeepCheckUsesMetadataQuorum) {
        const TMirror3dcGroupState normal{NKikimrBlobStorage::TGroupState::NORMAL,
            {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::INCLUDED}};
        CheckRead(ERead::VerifyKeep, normal, {1, 1, 1}, {}, NKikimrProto::OK, false, false, false, EGcFlags::KeepOnData);

        const TMirror3dcGroupState recovery{NKikimrBlobStorage::TGroupState::DC_RECOVERY_INV1,
            {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::RECOVERING}};
        CheckRead(ERead::VerifyKeep, recovery, {1, 0, 0}, {}, NKikimrProto::OK, false, false, false, EGcFlags::KeepFirst);
        CheckRead(ERead::VerifyKeep, recovery, {}, {}, NKikimrProto::NODATA);
        CheckRead(ERead::VerifyKeep, recovery, {1, 0, 0}, {}, NKikimrProto::UNKNOWN);
    }

    Y_UNIT_TEST(NewerGenerationErrorUpdatesGroup) {
        for (auto status : {NKikimrProto::DEADLINE, NKikimrProto::ERROR}) {
            TTestBasicRuntime runtime;
            SetupRuntime(runtime);
            TDSProxyEnv env;
            env.Configure(runtime, TBlobStorageGroupType::ErasureNone, 0, 0, TBlobStorageGroupInfo::EEM_NONE);
            TTestState state(runtime, env.Info);
            const TActorId warden = runtime.AllocateEdgeActor();
            runtime.RegisterService(MakeBlobStorageNodeWardenID(runtime.GetNodeId()), warden);

            runtime.Send(IEventHandle::Create(env.RealProxyActorId, state.EdgeActor,
                NActors::NewEvent<TEvBlobStorage::TEvGet>(TLogoBlobID(1, 1, 1, 0, 1, 0), 0, 0, TInstant::Max(),
                    NKikimrBlobStorage::FastRead, true, true)));
            auto vget = state.GrabEventPtr<TEvBlobStorage::TEvVGet>();
            auto reply = state.CreateEventResultPtr(vget, status);
            reply->Get()->Record.MutableVDiskID()->SetGroupGeneration(env.Info->GroupGeneration + 1);
            runtime.Send(reply.Release());

            auto update = runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvUpdateGroupInfo>(warden);
            UNIT_ASSERT_VALUES_EQUAL(update->Get()->GroupId, env.Info->GroupID);
            UNIT_ASSERT_VALUES_EQUAL(update->Get()->GroupGeneration, env.Info->GroupGeneration + 1);
            auto result = state.GrabEventPtr<TEvBlobStorage::TEvGetResult>();
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::ERROR);
        }
    }

    Y_UNIT_TEST(RestartPreservesForceBlockTabletData) {
        TTestBasicRuntime runtime(1, false);
        runtime.SetDispatchTimeout(TDuration::Seconds(10));
        SetupRuntime(runtime);
        TDSProxyEnv env;
        env.Configure(runtime, TBlobStorageGroupType(TErasureType::ErasureNone), 0, 0,
            TBlobStorageGroupInfo::EEM_NONE);
        TTestState state(runtime, env.Info);
        const TActorId warden = runtime.AllocateEdgeActor();
        runtime.RegisterService(MakeBlobStorageNodeWardenID(runtime.GetNodeId()), warden);

        const ui64 tabletId = 72075186224047637;
        const ui32 blockedGeneration = 7;
        const TLogoBlobID id(tabletId, 3, 1, 0, 1, 0);
        auto request = NActors::MakeEventUnique<TEvBlobStorage::TEvGet>(id, 0, 0, TInstant::Max(),
            NKikimrBlobStorage::FastRead, true /*mustRestoreFirst*/, true /*isIndexOnly*/,
            TEvBlobStorage::TEvGet::TForceBlockTabletData(tabletId, blockedGeneration));
        runtime.Send(IEventHandle::Create(env.RealProxyActorId, state.EdgeActor, request.release()));

        auto vget = state.GrabEventPtr<TEvBlobStorage::TEvVGet>();
        const auto& record = vget->Get()->Record;
        UNIT_ASSERT(record.HasForceBlockTabletData());
        UNIT_ASSERT_VALUES_EQUAL(record.GetForceBlockTabletData().GetId(), tabletId);
        UNIT_ASSERT_VALUES_EQUAL(record.GetForceBlockTabletData().GetGeneration(), blockedGeneration);

        auto race = state.CreateEventResultPtr(vget, NKikimrProto::RACE);
        race->Get()->Record.MutableVDiskID()->SetGroupGeneration(record.GetVDiskID().GetGroupGeneration() + 1);
        race->Get()->Record.SetCookie(record.GetCookie());
        runtime.Send(race.Release());

        const auto retry = runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvGet>(warden);
        UNIT_ASSERT_VALUES_EQUAL(retry->Get()->RestartCounter, 1);
        UNIT_ASSERT(retry->Get()->ForceBlockTabletData);
        UNIT_ASSERT_VALUES_EQUAL(retry->Get()->ForceBlockTabletData->Id, tabletId);
        UNIT_ASSERT_VALUES_EQUAL(retry->Get()->ForceBlockTabletData->Generation, blockedGeneration);
    }
}

Y_UNIT_TEST_SUITE(TDSProxyMirror3dcIndexRange) {
    Y_UNIT_TEST(NormalAndSoloWriteQuorumsReturnOk) {
        for (bool range : {false, true}) {
            CheckRead(range ? ERead::Range : ERead::Index, {NKikimrBlobStorage::TGroupState::NORMAL, {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::INCLUDED}}, {1, 1, 1}, {}, NKikimrProto::OK);
            CheckRead(range ? ERead::Range : ERead::Index, {NKikimrBlobStorage::TGroupState::DC_SOLO_INV1, {TDataCenterState::INCLUDED, TDataCenterState::EXCLUDED, TDataCenterState::EXCLUDED}}, {2, 0, 0}, {}, NKikimrProto::OK);
            CheckRead(range ? ERead::Range : ERead::Index, {NKikimrBlobStorage::TGroupState::DC_SOLO_RECOVERY_INV1, {TDataCenterState::INCLUDED, TDataCenterState::RECOVERING, TDataCenterState::EXCLUDED}}, {2, 2, 0}, {}, NKikimrProto::OK);
        }
    }

    Y_UNIT_TEST(EnsuredLayoutControlsGroupFailures) {
        for (bool range : {false, true}) {
            CheckRead(range ? ERead::Range : ERead::Index, {NKikimrBlobStorage::TGroupState::DC_SOLO_INV1, {TDataCenterState::INCLUDED, TDataCenterState::EXCLUDED, TDataCenterState::EXCLUDED}}, {}, {}, NKikimrProto::NODATA);
            CheckRead(range ? ERead::Range : ERead::Index, {NKikimrBlobStorage::TGroupState::DC_SOLO_INV1, {TDataCenterState::INCLUDED, TDataCenterState::EXCLUDED, TDataCenterState::EXCLUDED}}, {}, {1, 0, 0}, NKikimrProto::ERROR);
            CheckRead(range ? ERead::Range : ERead::Index, {NKikimrBlobStorage::TGroupState::DC_SOLO_INV2, {TDataCenterState::INCLUDED, TDataCenterState::EXCLUDED, TDataCenterState::EXCLUDED}}, {}, {1, 0, 0}, NKikimrProto::NODATA);
            CheckRead(range ? ERead::Range : ERead::Index, {NKikimrBlobStorage::TGroupState::DC_RECOVERY_INV1, {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::RECOVERING}}, {}, {1, 1, 3}, NKikimrProto::ERROR);
            CheckRead(range ? ERead::Range : ERead::Index, {NKikimrBlobStorage::TGroupState::DC_RECOVERY_INV1, {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::RECOVERING}}, {}, {2, 2, 3}, NKikimrProto::ERROR);
        }
    }

    Y_UNIT_TEST(AbsenceDependsOnNormalRealmsInEnsuredPair) {
        const TMirror3dcGroupState recovery{NKikimrBlobStorage::TGroupState::DC_RECOVERY_INV1,
            {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::RECOVERING}};
        for (const ERead operation : {ERead::Range, ERead::Index, ERead::Get, ERead::Restore}) {
            CheckRead(operation, recovery, {}, {1, 1, 1}, NKikimrProto::ERROR);
            CheckRead(operation, recovery, {}, {2, 0, 2},
                operation == ERead::Index ? NKikimrProto::NODATA : NKikimrProto::ERROR);
            CheckRead(operation, recovery, {}, {1, 1, 0}, NKikimrProto::ERROR);
            CheckRead(operation, recovery, {}, {0, 0, 3}, NKikimrProto::NODATA);
        }
    }

    Y_UNIT_TEST(OrdinaryGetReadsIncludedAndLeavingRealms) {
        CheckRead(ERead::Get, {NKikimrBlobStorage::TGroupState::DC_SOLO_INV1, {TDataCenterState::INCLUDED, TDataCenterState::EXCLUDED, TDataCenterState::EXCLUDED}}, {1, 0, 0}, {}, NKikimrProto::OK);
        CheckRead(ERead::Get, {NKikimrBlobStorage::TGroupState::DC_FAILURE, {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::LEAVING}}, {0, 0, 2}, {}, NKikimrProto::OK);
        CheckRead(ERead::Get, {NKikimrBlobStorage::TGroupState::DC_SOLO_RECOVERY_INV1, {TDataCenterState::INCLUDED, TDataCenterState::RECOVERING, TDataCenterState::EXCLUDED}}, {0, 1, 0}, {}, NKikimrProto::NODATA);
    }

    Y_UNIT_TEST(PhantomCheckSkipsUnreadableRealmsAndReportsReadErrors) {
        CheckRead(ERead::Get, {NKikimrBlobStorage::TGroupState::DC_SOLO_INV1, {TDataCenterState::INCLUDED, TDataCenterState::EXCLUDED, TDataCenterState::EXCLUDED}}, {}, {}, NKikimrProto::NODATA, true);
        const TMirror3dcGroupState recovery{NKikimrBlobStorage::TGroupState::DC_RECOVERY_INV1,
            {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::RECOVERING}};
        CheckRead(ERead::Get, recovery, {}, {0, 0, 3}, NKikimrProto::NODATA, true);
        CheckRead(ERead::Get, recovery, {}, {1, 0, 3}, NKikimrProto::ERROR, true, false, true);
    }

    Y_UNIT_TEST(PartialCopiesAreRestoredThroughNewPutStrategy) {
        for (const auto operation : {ERead::Index, ERead::Restore}) {
            CheckRead(operation, {NKikimrBlobStorage::TGroupState::DC_SOLO_INV1, {TDataCenterState::INCLUDED, TDataCenterState::EXCLUDED, TDataCenterState::EXCLUDED}}, {1, 0, 0}, {}, NKikimrProto::OK, false, true);
            CheckRead(operation, {NKikimrBlobStorage::TGroupState::DC_SOLO_RECOVERY_INV1, {TDataCenterState::INCLUDED, TDataCenterState::RECOVERING, TDataCenterState::EXCLUDED}}, {1, 0, 0}, {}, NKikimrProto::OK, false, true);
        }
    }

    Y_UNIT_TEST(OrdinaryPutChecksFailureModelAndWriteQuorumAndSkipsFailedRealms) {
        CheckPut({NKikimrBlobStorage::TGroupState::NORMAL, {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::INCLUDED}}, {1, 1, 1}, NKikimrProto::ERROR);
        CheckPut({NKikimrBlobStorage::TGroupState::DC_SOLO_INV1, {TDataCenterState::INCLUDED, TDataCenterState::EXCLUDED, TDataCenterState::EXCLUDED}}, {1, 0, 0}, NKikimrProto::ERROR);
        CheckPut({NKikimrBlobStorage::TGroupState::DC_SOLO_INV2, {TDataCenterState::INCLUDED, TDataCenterState::EXCLUDED, TDataCenterState::EXCLUDED}}, {1, 0, 0}, NKikimrProto::OK);
        CheckPut({NKikimrBlobStorage::TGroupState::DC_SOLO_INV1, {TDataCenterState::INCLUDED, TDataCenterState::EXCLUDED, TDataCenterState::EXCLUDED}}, {2, 0, 0}, NKikimrProto::ERROR);
        CheckPut({NKikimrBlobStorage::TGroupState::DC_SOLO_RECOVERY_INV1, {TDataCenterState::INCLUDED, TDataCenterState::RECOVERING, TDataCenterState::EXCLUDED}}, {1, 1, 0}, NKikimrProto::ERROR);
        CheckPut({NKikimrBlobStorage::TGroupState::DC_SOLO_RECOVERY_INV1, {TDataCenterState::INCLUDED, TDataCenterState::RECOVERING, TDataCenterState::EXCLUDED}}, {0, 1, 0}, NKikimrProto::OK);
        CheckPut({NKikimrBlobStorage::TGroupState::DC_SOLO_RECOVERY_INV1, {TDataCenterState::INCLUDED, TDataCenterState::RECOVERING, TDataCenterState::EXCLUDED}}, {0, 2, 0}, NKikimrProto::ERROR);
    }

}

} // namespace NKikimr
