#include "dsproxy_env_mock_ut.h"
#include "dsproxy_test_state_ut.h"

namespace NKikimr {
namespace {

void CheckRangePagination(bool reverse, ui32 crcMode) {
    TTestBasicRuntime runtime;
    SetupRuntime(runtime);
    TDSProxyEnv env;
    env.Configure(runtime, TBlobStorageGroupType(TErasureType::ErasureMirror3dc),
        0, 0, TBlobStorageGroupInfo::EEM_NONE);
    TTestState state(runtime, env.Info);
    auto& group = state.GetGroupMock();
    constexpr ui64 tabletId = 72075186224047637;
    constexpr ui32 blobCount = 8097; // one more than the Range actor's page size
    const TString data = "data";
    TVector<TLogoBlobID> ids;
    for (ui32 cookie = 1; cookie <= blobCount; ++cookie) {
        const auto id = TLogoBlobID::Make(tabletId, 1, 1, 0, data.size(), cookie, crcMode);
        ids.push_back(id);
        // Fully replicated data, including handoffs: all disks have the same
        // page boundary. Use the real erasure splitter, including its CRC.
        for (ui32 slot = 0; slot < 9; ++slot) {
            group.PutPartAtSlot(id, slot, slot % 3 + 1, data);
        }
    }
    runtime.Send(IEventHandle::Create(env.RealProxyActorId, state.EdgeActor,
        NActors::NewEvent<TEvBlobStorage::TEvRange>(tabletId,
            reverse ? ids.back() : ids.front(), reverse ? ids.front() : ids.back(),
            false, TInstant::Max(), true)), 0, true);

    ui32 fullPages = 0;
    for (;;) {
        TAutoPtr<IEventHandle> handle;
        auto [get, result] = runtime.GrabEdgeEventsRethrow<TEvBlobStorage::TEvVGet,
            TEvBlobStorage::TEvRangeResult>(handle);
        if (get) {
            UNIT_ASSERT(get->Record.HasRangeQuery());
            TEvBlobStorage::TEvVGet::TPtr request(
                static_cast<TEventHandle<TEvBlobStorage::TEvVGet>*>(handle.Release()));
            auto reply = state.CreateEventResultPtr(request, NKikimrProto::UNKNOWN);
            group.OnVGet(*request->Get(), *reply->Get());
            UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.GetStatus(), NKikimrProto::OK);
            fullPages += reply->Get()->Record.GetIsRangeOverflow();
            runtime.Send(reply.Release());
        } else {
            UNIT_ASSERT(result);
            UNIT_ASSERT_VALUES_EQUAL(fullPages, 9);
            UNIT_ASSERT_VALUES_EQUAL(result->Status, NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(result->Responses.size(), ids.size());
            for (ui32 i = 0; i < ids.size(); ++i) {
                UNIT_ASSERT_VALUES_EQUAL(result->Responses[i].Id,
                    ids[reverse ? ids.size() - 1 - i : i]);
            }
            break;
        }
    }
}

} // anonymous namespace

Y_UNIT_TEST_SUITE(TDSProxyReadValidation) {
    Y_UNIT_TEST(InvalidGetQueries) {
        TTestBasicRuntime runtime;
        SetupRuntime(runtime);
        TDSProxyEnv env;
        env.Configure(runtime, TBlobStorageGroupType::ErasureNone, 0, 0, TBlobStorageGroupInfo::EEM_NONE);
        TTestState state(runtime, env.Info);
        const TString data = "data";
        const TLogoBlobID id(123456, 1, 1, 0, data.size(), 0);
        state.GetGroupMock().PutPartAtSlot(id, 0, 1, data);

        auto check = [&](TLogoBlobID badId, ui32 shift, ui32 size, ui32 count = 1) {
            for (bool indexOnly : {false, true}) {
                using TGet = TEvBlobStorage::TEvGet;
                TArrayHolder<TGet::TQuery> queries(new TGet::TQuery[count]);
                queries[0].Set(id);
                auto& bad = queries[count - 1];
                bad.Id = badId;
                bad.Shift = shift;
                bad.Size = size;
                runtime.Send(IEventHandle::Create(env.RealProxyActorId, state.EdgeActor, NActors::NewEvent<TGet>(
                    queries, count, TInstant::Max(), NKikimrBlobStorage::FastRead, false, indexOnly)), 0);
                TAutoPtr<IEventHandle> handle;
                auto [get, result] = runtime.GrabEdgeEventsRethrow<TEvBlobStorage::TEvVGet, TEvBlobStorage::TEvGetResult>(handle);
                UNIT_ASSERT(!get && result);
                UNIT_ASSERT_VALUES_EQUAL(result->Status, NKikimrProto::ERROR);
                UNIT_ASSERT(!result->ErrorReason.empty());
                UNIT_ASSERT_VALUES_EQUAL(result->ResponseSz, count);
                for (ui32 i = 0; i < count; ++i) {
                    UNIT_ASSERT_VALUES_EQUAL(result->Responses[i].Status, NKikimrProto::ERROR);
                }
                const auto& response = result->Responses[count - 1];
                UNIT_ASSERT_VALUES_EQUAL(response.Id, badId);
                UNIT_ASSERT_VALUES_EQUAL(response.Shift, shift);
                UNIT_ASSERT_VALUES_EQUAL(response.RequestedSize, size);
            }
        };
        check(id, id.BlobSize(), 0, 2);
        check(id, id.BlobSize(), 1);
        check(id, id.BlobSize() + 1, 1);
        check(TLogoBlobID(id.TabletID(), 1, 1, 0, 0, 0), 0, 0);
        check(TLogoBlobID(id, 1), 0, 0);
        check(TLogoBlobID(), 0, 0);

        for (ui32 size : {0u, 2u}) {
            runtime.Send(IEventHandle::Create(env.RealProxyActorId, state.EdgeActor, NActors::NewEvent<TEvBlobStorage::TEvGet>(
                id, id.BlobSize() - 1, size, TInstant::Max(), NKikimrBlobStorage::FastRead)), 0);
            state.HandleVGetsWithMock(1);
            auto result = state.GrabEventPtr<TEvBlobStorage::TEvGetResult>();
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Responses[0].Buffer.ConvertToString(), "a");
        }
    }

    Y_UNIT_TEST(MismatchedRangeEndpoints) {
        TTestBasicRuntime runtime;
        SetupRuntime(runtime);
        TDSProxyEnv env;
        env.Configure(runtime, TBlobStorageGroupType::ErasureNone, 0, 0, TBlobStorageGroupInfo::EEM_NONE);
        TTestState state(runtime, env.Info);
        const TLogoBlobID id(123456, 1, 1, 0, 16, 0);
        const TLogoBlobID other(id.TabletID() + 1, 1, 1, 0, 16, 0);
        for (bool reverse : {false, true}) {
            const auto from = reverse ? other : id;
            const auto to = reverse ? id : other;
            runtime.Send(IEventHandle::Create(env.RealProxyActorId, state.EdgeActor, NActors::NewEvent<TEvBlobStorage::TEvRange>(
                id.TabletID(), from, to, false, TInstant::Max())), 0);
            TAutoPtr<IEventHandle> handle;
            auto [get, result] = runtime.GrabEdgeEventsRethrow<TEvBlobStorage::TEvVGet, TEvBlobStorage::TEvRangeResult>(handle);
            UNIT_ASSERT(!get && result);
            UNIT_ASSERT_VALUES_EQUAL(result->Status, NKikimrProto::ERROR);
            UNIT_ASSERT(!result->ErrorReason.empty());
            UNIT_ASSERT_VALUES_EQUAL(result->From, from);
            UNIT_ASSERT_VALUES_EQUAL(result->To, to);
            UNIT_ASSERT(result->Responses.empty());
        }
    }
}

Y_UNIT_TEST_SUITE(TDSProxyRangePagination) {
    Y_UNIT_TEST(IncompleteScanAndFailedBlockUseTheirOwnReplies) {
        using DC = NKikimrBlobStorage::TDataCenterState;
        TTestBasicRuntime runtime;
        SetupRuntime(runtime);
        TDSProxyEnv env;
        env.Configure(runtime, TBlobStorageGroupType::ErasureMirror3dc, 0, 0,
            TBlobStorageGroupInfo::EEM_NONE, DormantTimeoutDefaultControl, false,
            {DC::INCLUDED, DC::INCLUDED, DC::RECOVERING}, NKikimrBlobStorage::TGroupState::DC_RECOVERY_INV1);
        TTestState state(runtime, env.Info);
        const TLogoBlobID id(123456, 1, 1, 0, state.BlobSize, 0);
        for (ui32 forceBlockedGeneration : {0u, 1u}) {
            runtime.Send(IEventHandle::Create(env.RealProxyActorId, state.EdgeActor,
                NActors::NewEvent<TEvBlobStorage::TEvRange>(id.TabletID(), id, id,
                    false, TInstant::Max(), true, forceBlockedGeneration)), 0);
            for (ui32 i = 0; i < 6; ++i) {
                auto request = state.GrabEventPtr<TEvBlobStorage::TEvVGet>();
                auto reply = state.CreateEventResultPtr(request, NKikimrProto::OK);
                const auto disk = VDiskIDFromVDiskID(request->Get()->Record.GetVDiskID());
                if (disk.FailRealm == 0 && disk.FailDomain < 2) {
                    reply->Get()->MarkRangeOverflow();
                }
                runtime.Send(reply.Release());
            }
            auto result = state.GrabEventPtr<TEvBlobStorage::TEvRangeResult>();
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, forceBlockedGeneration ? NKikimrProto::ERROR : NKikimrProto::OK);
            if (forceBlockedGeneration) {
                UNIT_ASSERT_VALUES_EQUAL(result->Get()->ErrorReason, "Failed disks check fails on OK event status");
            }
        }
    }

    Y_UNIT_TEST(FailedLeavingDiskCanMakeRangeIncomplete) {
        using DC = NKikimrBlobStorage::TDataCenterState;
        TTestBasicRuntime runtime;
        SetupRuntime(runtime);
        TDSProxyEnv env;
        env.Configure(runtime, TBlobStorageGroupType(TErasureType::ErasureMirror3dc), 0, 0,
            TBlobStorageGroupInfo::EEM_NONE, DormantTimeoutDefaultControl, false,
            {DC::INCLUDED, DC::INCLUDED, DC::LEAVING}, NKikimrBlobStorage::TGroupState::DC_FAILURE);
        TTestState state(runtime, env.Info);
        TGroupMock& group = state.GetGroupMock();
        const TLogoBlobID id(123456, 1, 1, 0, state.BlobSize, 0);
        for (ui32 slot = 0; slot < 6; ++slot) {
            auto& disk = group.GetVDiskInSubgroup(id, slot);
            if (disk.GetVDiskId().FailRealm != 1) {
                group.PutPartAtSlot(id, slot, slot % 3 + 1, state.BlobData);
            }
        }
        for (bool leavingUnavailable : {false, true}) {
            runtime.Send(IEventHandle::Create(env.RealProxyActorId, state.EdgeActor,
                NActors::NewEvent<TEvBlobStorage::TEvRange>(id.TabletID(), id, id, false, TInstant::Max(), true)), 0);
            for (ui32 i = 0; i < 9; ++i) {
                auto request = state.GrabEventPtr<TEvBlobStorage::TEvVGet>();
                auto reply = state.CreateEventResultPtr(request, NKikimrProto::UNKNOWN);
                const TVDiskID disk = VDiskIDFromVDiskID(request->Get()->Record.GetVDiskID());
                // One failed disk in each realm can hide 1+1+1.
                if (disk.FailDomain == 0 && (disk.FailRealm != 2 || leavingUnavailable)) {
                    reply->Get()->Record.SetStatus(NKikimrProto::ERROR);
                } else {
                    group.OnVGet(*request->Get(), *reply->Get());
                }
                runtime.Send(reply.Release());
            }
            auto result = state.GrabEventPtr<TEvBlobStorage::TEvRangeResult>();
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, leavingUnavailable ? NKikimrProto::ERROR : NKikimrProto::OK);
            if (leavingUnavailable) {
                UNIT_ASSERT_VALUES_EQUAL(result->Get()->ErrorReason, "Failed disks check fails on non-OK event status");
            } else {
                UNIT_ASSERT_VALUES_EQUAL(result->Get()->Responses.size(), 1);
                UNIT_ASSERT_VALUES_EQUAL(result->Get()->Responses.front().Id, id);
            }
        }
    }
    Y_UNIT_TEST(ReverseWithCrc) {
        CheckRangePagination(true, TErasureType::CrcModeWholePart);
    }
    Y_UNIT_TEST(ForwardWithCrc) {
        CheckRangePagination(false, TErasureType::CrcModeWholePart);
    }
    Y_UNIT_TEST(ReverseWithoutCrc) {
        CheckRangePagination(true, TErasureType::CrcModeNone);
    }
}

} // namespace NKikimr
