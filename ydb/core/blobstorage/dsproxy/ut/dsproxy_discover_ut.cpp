#include "defs.h"
#include "dsproxy_env_mock_ut.h"
#include "dsproxy_vdisk_mock_ut.h"
#include "dsproxy_test_state_ut.h"

#include <ydb/core/testlib/basics/runtime.h>
#include <ydb/core/testlib/actor_helpers.h>
#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo.h>
#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo_mirror3dc_state.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_events.h>

using TDataCenterState = NKikimrBlobStorage::TDataCenterState;

namespace NKikimr {
namespace NDSProxyDiscoverTest {

Y_UNIT_TEST_SUITE(TDSProxyDiscover) {

void SendDiscover(TTestBasicRuntime& runtime, const TDSProxyEnv& env, const TTestState& state, ui64 tabletId) {
    runtime.Send(IEventHandle::Create(env.RealProxyActorId, state.EdgeActor,
        NActors::NewEvent<TEvBlobStorage::TEvDiscover>(
            tabletId, 1, true, false, TInstant::Max(), 0, true)), 0, true);
}

Y_UNIT_TEST(MalformedDiscoverGetBlock) {
    for (auto erasure : {TErasureType::Erasure4Plus2Block, TErasureType::ErasureMirror3dc}) {
        for (auto status : {NKikimrProto::OK, NKikimrProto::NOT_YET}) {
            TTestBasicRuntime runtime;
            SetupRuntime(runtime);
            TDSProxyEnv env;
            env.Configure(runtime, TBlobStorageGroupType(erasure), 0, 0, TBlobStorageGroupInfo::EEM_NONE);
            TTestState state(runtime, env.Info);
            const ui64 tabletId = 123456;
            runtime.Send(IEventHandle::Create(env.RealProxyActorId, state.EdgeActor,
                NActors::NewEvent<TEvBlobStorage::TEvDiscover>(tabletId, 1, false, true, TInstant::Max(), 0, true)), 0, true);
            auto request = state.GrabEventPtr<TEvBlobStorage::TEvVGetBlock>();
            auto reply = state.CreateEventResultPtr(request, status, tabletId);
            reply->Get()->Record.ClearGeneration();
            runtime.Send(reply.Release());

            auto result = state.GrabEventPtr<TEvBlobStorage::TEvDiscoverResult>();
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::ERROR);
            UNIT_ASSERT(result->Get()->ErrorReason);
        }
    }
}

Y_UNIT_TEST(MalformedDiscoverIndex) {
    for (auto erasure : {TErasureType::Erasure4Plus2Block, TErasureType::ErasureMirror3dc, TErasureType::ErasureMirror3of4}) {
        const TBlobStorageGroupType type(erasure);
        const TLogoBlobID id(123456, 1, 2, 0, 16, 0);
        const auto check = [&](const std::function<void(NKikimrBlobStorage::TEvVGetResult&)>& corrupt) {
            TTestBasicRuntime runtime;
            SetupRuntime(runtime);
            TDSProxyEnv env;
            env.Configure(runtime, type, 0, 0, TBlobStorageGroupInfo::EEM_NONE);
            TTestState state(runtime, env.Info);
            SendDiscover(runtime, env, state, id.TabletID());

            auto request = state.GrabEventPtr<TEvBlobStorage::TEvVGet>();
            auto reply = state.CreateEventResultPtr(request, NKikimrProto::OK);
            const ui64 ingress = 0;
            reply->Get()->AddResult(NKikimrProto::OK, id, nullptr, &ingress);
            corrupt(reply->Get()->Record);
            runtime.Send(reply.Release());

            auto result = state.GrabEventPtr<TEvBlobStorage::TEvDiscoverResult>();
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::ERROR);
            UNIT_ASSERT(result->Get()->ErrorReason);
        };

        check([](auto& r) { r.MutableVDiskID()->SetRing(9); });
        check([](auto& r) { r.MutableVDiskID()->SetDomain(!r.GetVDiskID().GetDomain()); });
        check([](auto& r) { r.SetStatus(NKikimrProto::NOT_YET); });
        check([](auto& r) { r.MutableResult(0)->ClearStatus(); });
        check([](auto& r) { r.MutableResult(0)->SetStatus(NKikimrProto::ALREADY); });
        check([](auto& r) { r.MutableResult(0)->ClearBlobID(); });
        check([&](auto& r) { LogoBlobIDFromLogoBlobID(TLogoBlobID(id, 1), r.MutableResult(0)->MutableBlobID()); });
        check([](auto& r) { r.AddResult()->CopyFrom(r.GetResult(0)); });
        if (erasure == TErasureType::ErasureMirror3of4) {
            check([](auto& r) { r.MutableResult(0)->AddParts(0); });
            check([&](auto& r) { r.MutableResult(0)->AddParts(type.TotalPartCount() + 1); });
        } else {
            check([](auto& r) { r.MutableResult(0)->ClearIngress(); });
        }
    }
}

void CheckMirror3of4PendingPages(NKikimrProto::EReplyStatus firstPageStatus, bool trailingFailures = true) {
    TBlobStorageGroupType type(TErasureType::ErasureMirror3of4);
    TTestBasicRuntime runtime;
    SetupRuntime(runtime);
    TDSProxyEnv env;
    env.Configure(runtime, type, 0, 0, TBlobStorageGroupInfo::EEM_NONE);
    TTestState testState(runtime, env.Info);

    const ui64 tabletId = 72075186224047637;
    const TLogoBlobID fragmentId(tabletId, 1, 2, 0, testState.BlobSize, 0);
    auto& group = testState.GetGroupMock();
    constexpr ui32 pageSize = 32;
    for (ui32 index = 5; index < 8; ++index) {
        auto& disk = group.GetVDiskInSubgroup(fragmentId, index);
        for (ui32 step = 2; step < 2 + pageSize; ++step) {
            const TLogoBlobID id(tabletId, 1, step, 0, testState.BlobSize, 0);
            UNIT_ASSERT_VALUES_EQUAL(disk.Put(TLogoBlobID(id, 3), TString()), NKikimrProto::OK);
        }
    }
    group.GetVDiskInSubgroup(fragmentId, 4).SetError(NKikimrProto::ERROR);

    SendDiscover(runtime, env, testState, tabletId);

    // Model abandoned MinLatency puts: only metadata on three disks survived.
    // Each disk has exactly one full page of unrecoverable remnants. The other
    // disks return one error and four empty ranges.
    TVector<TEvBlobStorage::TEvVGet::TPtr> initial;
    for (ui32 i = 0; i < 8; ++i) {
        initial.push_back(testState.GrabEventPtr<TEvBlobStorage::TEvVGet>());
    }
    for (auto& request : initial) {
        UNIT_ASSERT(request->Get()->Record.HasRangeQuery());
        const auto disk = VDiskIDFromVDiskID(request->Get()->Record.GetVDiskID());
        const ui32 index = env.Info->GetIdxInSubgroup(disk, fragmentId.Hash());
        auto reply = testState.CreateEventResultPtr(request, NKikimrProto::UNKNOWN);
        group.OnVGet(*request->Get(), *reply->Get());
        if (index >= 5) {
            UNIT_ASSERT_VALUES_EQUAL(request->Get()->Record.GetRangeQuery().GetMaxResults(), pageSize);
            UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.ResultSize(), pageSize);
            UNIT_ASSERT(reply->Get()->Record.GetIsRangeOverflow());
        }
        runtime.Send(reply.Release());
    }

    // Each metadata stream is queried again below fragmentId. Hold whole requests
    // at three independent mock disks; no events within one disk are reordered.
    TVector<TEvBlobStorage::TEvVGet::TPtr> nextPages;
    THashSet<ui32> queriedDisks;
    for (ui32 i = 0; i < 3; ++i) {
        auto request = testState.GrabEventPtr<TEvBlobStorage::TEvVGet>();
        const auto& record = request->Get()->Record;
        UNIT_ASSERT(record.HasRangeQuery());
        UNIT_ASSERT(LogoBlobIDFromLogoBlobID(record.GetRangeQuery().GetFrom()) < fragmentId);
        const auto disk = VDiskIDFromVDiskID(record.GetVDiskID());
        const ui32 index = env.Info->GetIdxInSubgroup(disk, fragmentId.Hash());
        UNIT_ASSERT(index >= 5 && index < 8);
        UNIT_ASSERT(queriedDisks.insert(index).second);
        nextPages.push_back(std::move(request));
    }
    for (ui32 i = 0; i < nextPages.size(); ++i) {
        const auto status = i == 0 ? firstPageStatus
            : trailingFailures ? NKikimrProto::ERROR : NKikimrProto::OK;
        auto& request = nextPages[i];
        if (status != NKikimrProto::OK) {
            group.SetError(VDiskIDFromVDiskID(request->Get()->Record.GetVDiskID()), status);
        }
        auto reply = testState.CreateEventResultPtr(request, NKikimrProto::UNKNOWN);
        group.OnVGet(*request->Get(), *reply->Get());
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.GetStatus(), status);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.ResultSize(), 0);
        runtime.Send(reply.Release());
    }

    // With trailing failures, the failure model is exceeded. An early empty
    // page (or the second failed disk) cannot justify NODATA. The controls have
    // at most two failed disks and must return NODATA after all remaining pages.
    auto result = testState.GrabEventPtr<TEvBlobStorage::TEvDiscoverResult>();
    UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status,
        trailingFailures ? NKikimrProto::ERROR : NKikimrProto::NODATA);
}

Y_UNIT_TEST(Mirror3of4EmptyPageDoesNotHidePendingFailures) {
    CheckMirror3of4PendingPages(NKikimrProto::OK);
}

Y_UNIT_TEST(Mirror3of4FailedPageDoesNotHidePendingFailures) {
    CheckMirror3of4PendingPages(NKikimrProto::ERROR);
}

Y_UNIT_TEST(Mirror3of4EmptyRemainingPagesReturnNoData) {
    CheckMirror3of4PendingPages(NKikimrProto::OK, false);
}

Y_UNIT_TEST(Mirror3of4TwoFailedDisksAndEmptyRemainderReturnNoData) {
    CheckMirror3of4PendingPages(NKikimrProto::ERROR, false);
}

void CheckOtherErasurePendingPages(TErasureType::EErasureSpecies erasure,
        NKikimrProto::EReplyStatus firstPageStatus, bool trailingFailures) {
    const bool mirror = erasure == TErasureType::ErasureMirror3dc;
    TBlobStorageGroupType type(erasure);
    TTestBasicRuntime runtime;
    SetupRuntime(runtime);
    TDSProxyEnv env;
    env.Configure(runtime, type, 0, 0, TBlobStorageGroupInfo::EEM_NONE);
    TTestState state(runtime, env.Info);
    auto& group = state.GetGroupMock();
    const ui64 tabletId = 72075186224047637;
    const TLogoBlobID anchor(tabletId, 1, 2, 0, state.BlobSize, 0);
    const TVector<ui32> slots = mirror ? TVector<ui32>{0, 3, 6} : TVector<ui32>{0, 6, 7};
    TVector<TVDiskMock*> pageDisks;
    THashSet<TVDiskID> pageDiskIds;
    for (ui32 slot : slots) {
        auto& disk = group.GetVDiskInSubgroup(anchor, slot);
        pageDisks.push_back(&disk);
        pageDiskIds.insert(disk.GetVDiskId());
    }
    const ui32 pageSize = mirror ? 100 : 10;
    TVector<TLogoBlobID> ids;
    for (ui32 step = 2; ids.size() < pageSize && step < 100000; ++step) {
        const TLogoBlobID id(tabletId, 1, step, 0, state.BlobSize, 0);
        bool valid = true;
        for (auto* disk : pageDisks) {
            valid &= bool(TIngress::CreateIngressWithLocal(&env.Info->GetTopology(),
                disk->GetVDiskId(), TLogoBlobID(id, 1)));
        }
        if (!valid) {
            continue;
        }
        ids.push_back(id);
        for (auto* disk : pageDisks) {
            UNIT_ASSERT_VALUES_EQUAL(disk->Put(TLogoBlobID(id, 1),
                TString(type.PartSize(id), 'x')), NKikimrProto::OK);
        }
    }
    UNIT_ASSERT_VALUES_EQUAL(ids.size(), pageSize);
    // block-4-2: three copies of one part are still an unrecoverable fragment.
    // mirror-3dc: copies in only one realm are recoverable but not fully written.
    // Two initial failures in a different realm still fit its failure model.
    group.GetVDiskInSubgroup(anchor, mirror ? 1 : 4).SetError(NKikimrProto::ERROR);
    if (mirror) {
        group.GetVDiskInSubgroup(anchor, 4).SetError(NKikimrProto::ERROR);
    }
    SendDiscover(runtime, env, state, tabletId);
    TVector<TEvBlobStorage::TEvVGet::TPtr> initial;
    for (ui32 i = 0; i < env.Info->GetTotalVDisksNum(); ++i) {
        initial.push_back(state.GrabEventPtr<TEvBlobStorage::TEvVGet>());
    }
    for (auto& request : initial) {
        UNIT_ASSERT(request->Get()->Record.HasRangeQuery());
        auto reply = state.CreateEventResultPtr(request, NKikimrProto::UNKNOWN);
        group.OnVGet(*request->Get(), *reply->Get());
        const auto disk = VDiskIDFromVDiskID(request->Get()->Record.GetVDiskID());
        if (pageDiskIds.contains(disk)) {
            UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.ResultSize(), pageSize);
            UNIT_ASSERT(reply->Get()->Record.GetIsRangeOverflow());
        }
        runtime.Send(reply.Release());
    }
    if (mirror) {
        // Lose the unconfirmed copies after the index read, before body reads.
        // Get must return NODATA for each phantom before Discover asks for more.
        for (auto* disk : pageDisks) {
            disk->Wipe();
        }
    }
    TVector<TEvBlobStorage::TEvVGet::TPtr> nextPages;
    THashSet<TVDiskID> queried;
    ui32 bodyQueries = 0;
    while (nextPages.size() < pageDisks.size()) {
        auto request = state.GrabEventPtr<TEvBlobStorage::TEvVGet>();
        const auto& record = request->Get()->Record;
        if (!record.HasRangeQuery()) {
            UNIT_ASSERT(mirror);
            UNIT_ASSERT(++bodyQueries < 10000);
            auto reply = state.CreateEventResultPtr(request, NKikimrProto::UNKNOWN);
            group.OnVGet(*request->Get(), *reply->Get());
            runtime.Send(reply.Release());
            continue;
        }
        const auto disk = VDiskIDFromVDiskID(record.GetVDiskID());
        UNIT_ASSERT(pageDiskIds.contains(disk));
        UNIT_ASSERT(queried.insert(disk).second);
        UNIT_ASSERT(LogoBlobIDFromLogoBlobID(record.GetRangeQuery().GetFrom()) < ids.front());
        nextPages.push_back(std::move(request));
    }
    UNIT_ASSERT(!mirror || bodyQueries > 0);
    for (ui32 i = 0; i < nextPages.size(); ++i) {
        auto& request = nextPages[i];
        const auto status = i == 0 ? firstPageStatus
            : trailingFailures ? NKikimrProto::ERROR : NKikimrProto::OK;
        if (status != NKikimrProto::OK) {
            group.SetError(VDiskIDFromVDiskID(request->Get()->Record.GetVDiskID()), status);
        }
        auto reply = state.CreateEventResultPtr(request, NKikimrProto::UNKNOWN);
        group.OnVGet(*request->Get(), *reply->Get());
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.GetStatus(), status);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.ResultSize(), 0);
        runtime.Send(reply.Release());
    }
    auto result = state.GrabEventPtr<TEvBlobStorage::TEvDiscoverResult>();
    UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status,
        trailingFailures ? NKikimrProto::ERROR : NKikimrProto::NODATA);
}

#define PENDING_PAGE_TESTS(Name, Erasure) \
Y_UNIT_TEST(Name##EmptyPageDoesNotHidePendingFailures) { \
    CheckOtherErasurePendingPages(Erasure, NKikimrProto::OK, true); \
} \
Y_UNIT_TEST(Name##FailedPageDoesNotHidePendingFailures) { \
    CheckOtherErasurePendingPages(Erasure, NKikimrProto::ERROR, true); \
} \
Y_UNIT_TEST(Name##EmptyRemainingPagesReturnNoData) { \
    CheckOtherErasurePendingPages(Erasure, NKikimrProto::OK, false); \
} \
Y_UNIT_TEST(Name##ToleratedFailureAndEmptyRemainderReturnNoData) { \
    CheckOtherErasurePendingPages(Erasure, NKikimrProto::ERROR, false); \
}

PENDING_PAGE_TESTS(Block42, TErasureType::Erasure4Plus2Block)
PENDING_PAGE_TESTS(Mirror3dc, TErasureType::ErasureMirror3dc)
#undef PENDING_PAGE_TESTS

Y_UNIT_TEST(Block42Success) {
    TBlobStorageGroupType type(TErasureType::Erasure4Plus2Block);
    TTestBasicRuntime runtime;
    SetupRuntime(runtime);
    TDSProxyEnv env;
    env.Configure(runtime, type, 0, 0, TBlobStorageGroupInfo::EEM_NONE);
    TTestState testState(runtime, env.Info);

    const ui64 tabletId = 72075186224047637;
    TLogoBlobID blobId1(tabletId, 1, 1, 0, testState.BlobSize, 0);
    TLogoBlobID blobId2(tabletId, 1, 2, 0, testState.BlobSize, 0);

    TGroupMock& groupMock = testState.GetGroupMock();
    groupMock.Put(blobId1, testState.BlobData);
    groupMock.Put(blobId2, testState.BlobData);

    SendDiscover(runtime, env, testState, tabletId);

    testState.HandleVGetsWithMock(8); // range queries
    testState.HandleVGetsWithMock(8); // get the blob

    TEvBlobStorage::TEvDiscoverResult::TPtr ev = testState.GrabEventPtr<TEvBlobStorage::TEvDiscoverResult>();
    UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Status, NKikimrProto::OK);
    UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Id, blobId2);
}

void CheckBlock42LateGetBlock(bool readBody, bool hasBlob) {
    TBlobStorageGroupType type(TErasureType::Erasure4Plus2Block);
    TTestBasicRuntime runtime;
    SetupRuntime(runtime);
    TDSProxyEnv env;
    env.Configure(runtime, type, 0, 0, TBlobStorageGroupInfo::EEM_NONE);
    TTestState testState(runtime, env.Info);

    const ui64 tabletId = 72075186224047637;
    const TLogoBlobID id(tabletId, 1, 1, 0, testState.BlobSize, 0);
    if (hasBlob) {
        testState.GetGroupMock().Put(id, testState.BlobData);
    }
    runtime.Send(IEventHandle::Create(env.RealProxyActorId, testState.EdgeActor,
        NActors::NewEvent<TEvBlobStorage::TEvDiscover>(tabletId, 1, readBody, true, TInstant::Max(), 0, true)), 0, true);

    testState.HandleVGetsWithMock(8);
    if (hasBlob && readBody) {
        testState.HandleVGetsWithMock(8);
    }
    for (ui32 i = 0; i < type.TotalPartCount(); ++i) {
        auto request = testState.GrabEventPtr<TEvBlobStorage::TEvVGetBlock>();
        auto reply = testState.CreateEventResultPtr(request, NKikimrProto::OK, tabletId);
        reply->Get()->Record.SetGeneration(i + 1);
        runtime.Send(reply.Release());
    }
    const auto result = testState.GrabEventPtr<TEvBlobStorage::TEvDiscoverResult>();
    UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, hasBlob ? NKikimrProto::OK : NKikimrProto::NODATA);
    UNIT_ASSERT_VALUES_EQUAL(result->Get()->BlockedGeneration, type.TotalPartCount());
    if (hasBlob) {
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Id, id);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Buffer, readBody ? testState.BlobData : TString());
    }
}

Y_UNIT_TEST(Block42LateGetBlock) {
    CheckBlock42LateGetBlock(false, true);
    CheckBlock42LateGetBlock(true, true);
    CheckBlock42LateGetBlock(false, false);
}

Y_UNIT_TEST(Block42SuccessLastBlobMissingParts) {
    TBlobStorageGroupType type(TErasureType::Erasure4Plus2Block);
    TTestBasicRuntime runtime;
    SetupRuntime(runtime);
    TDSProxyEnv env;
    env.Configure(runtime, type, 0, 0, TBlobStorageGroupInfo::EEM_NONE);
    TTestState testState(runtime, env.Info);

    const ui64 tabletId = 72075186224047637;
    TLogoBlobID blobId1(tabletId, 1, 1, 0, testState.BlobSize, 0);
    TLogoBlobID blobId2(tabletId, 1, 2, 0, testState.BlobSize, 0);

    TGroupMock& groupMock = testState.GetGroupMock();
    groupMock.Put(blobId1, testState.BlobData);
    THashSet<ui32> selectedParts{3, 4, 5, 6};
    groupMock.Put(blobId2, testState.BlobData, 0, &selectedParts);

    SendDiscover(runtime, env, testState, tabletId);

    testState.HandleVGetsWithMock(8);
    testState.HandleVGetsWithMock(8);
    testState.HandleVPutsWithMock(2); // restore puts

    TEvBlobStorage::TEvDiscoverResult::TPtr ev = testState.GrabEventPtr<TEvBlobStorage::TEvDiscoverResult>();
    UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Status, NKikimrProto::OK);
    UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Id, blobId2);
}

Y_UNIT_TEST(Block42SuccessLastBlobNotFullyWritten) {
    TBlobStorageGroupType type(TErasureType::Erasure4Plus2Block);
    TTestBasicRuntime runtime;
    SetupRuntime(runtime);
    TDSProxyEnv env;
    env.Configure(runtime, type, 0, 0, TBlobStorageGroupInfo::EEM_NONE);
    TTestState testState(runtime, env.Info);

    const ui64 tabletId = 72075186224047637;
    TLogoBlobID blobId1(tabletId, 1, 1, 0, testState.BlobSize, 0);
    TLogoBlobID blobId2(tabletId, 1, 2, 0, testState.BlobSize, 0);

    TGroupMock& groupMock = testState.GetGroupMock();
    groupMock.Put(blobId1, testState.BlobData);
    THashSet<ui32> selectedParts{1, 2, 3};
    groupMock.Put(blobId2, testState.BlobData, 0, &selectedParts);

    SendDiscover(runtime, env, testState, tabletId);

    testState.HandleVGetsWithMock(8);
    testState.HandleVGetsWithMock(8);

    TEvBlobStorage::TEvDiscoverResult::TPtr ev = testState.GrabEventPtr<TEvBlobStorage::TEvDiscoverResult>();
    UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Status, NKikimrProto::OK);
    UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Id, blobId1);
}

Y_UNIT_TEST(Block42ErrorWhenBlobIsLostAfterDiscover) {
    TBlobStorageGroupType type(TErasureType::Erasure4Plus2Block);
    TTestBasicRuntime runtime;
    SetupRuntime(runtime);
    TDSProxyEnv env;
    env.Configure(runtime, type, 0, 0, TBlobStorageGroupInfo::EEM_NONE);
    TTestState testState(runtime, env.Info);

    const ui64 tabletId = 72075186224047637;
    TLogoBlobID blobId1(tabletId, 1, 1, 0, testState.BlobSize, 0);
    TLogoBlobID blobId2(tabletId, 1, 2, 0, testState.BlobSize, 0);

    TGroupMock& groupMock = testState.GetGroupMock();
    groupMock.Put(blobId1, testState.BlobData);
    THashSet<ui32> selectedParts{1, 2, 3, 4};
    groupMock.Put(blobId2, testState.BlobData, 0, &selectedParts);

    SendDiscover(runtime, env, testState, tabletId);

    testState.HandleVGetsWithMock(8);
    testState.GroupMock.SetError(TVDiskID(0, 1, 0, 2, 0), NKikimrProto::ERROR);
    testState.HandleVGetsWithMock(8);

    TEvBlobStorage::TEvDiscoverResult::TPtr ev = testState.GrabEventPtr<TEvBlobStorage::TEvDiscoverResult>();
    UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Status, NKikimrProto::ERROR);
}

void CheckMirror3dcSurvivingDiscovery(const TMirror3dcGroupState& states,
        bool readBody, bool hasBlob) {

    const TBlobStorageGroupType type(TErasureType::ErasureMirror3dc);
    TTestBasicRuntime runtime;
    SetupRuntime(runtime);
    TDSProxyEnv env;
    env.Configure(runtime, type, 0, 0, TBlobStorageGroupInfo::EEM_NONE,
        DormantTimeoutDefaultControl, false, TVector<EMirror3dcFailRealmState>(states.FailRealmStates.begin(), states.FailRealmStates.end()), states.State);
    TTestState testState(runtime, env.Info);
    TGroupMock& group = testState.GetGroupMock();
    const ui64 tabletId = 72075186224047637;
    const TLogoBlobID blobId(tabletId, 1, 1, 0, testState.BlobSize, 0);
    for (ui32 idx = 0; idx < 9; ++idx) {
        TVDiskMock& disk = group.GetVDiskInSubgroup(blobId, idx);
        const ui32 realm = disk.GetVDiskId().FailRealm;
        if (states.FailRealmStates[realm] != TDataCenterState::EXCLUDED && states.FailRealmStates[realm] != TDataCenterState::RECOVERING) {
            if (hasBlob) {
                UNIT_ASSERT_VALUES_EQUAL(disk.Put(TLogoBlobID(blobId, idx % 3 + 1), testState.BlobData), NKikimrProto::OK);
            }
            break;
        }
    }
    ui32 rangeRequests = 0;
    bool readData = false;
    runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& event) {
        if (std::find(env.VDisks.begin(), env.VDisks.end(), event->Recipient) == env.VDisks.end()) {
            return TTestActorRuntime::EEventAction::PROCESS;
        }
        switch (event->GetTypeRewrite()) {
            case TEvBlobStorage::EvVGet: {
                TEvBlobStorage::TEvVGet::TPtr request(static_cast<TEventHandle<TEvBlobStorage::TEvVGet>*>(event.Release()));
                const TVDiskID disk = VDiskIDFromVDiskID(request->Get()->Record.GetVDiskID());
                UNIT_ASSERT_C(!env.Info->IsFailRealmExcluded(disk.FailRealm), "Discover must not query F");
                TEvBlobStorage::TEvVGetResult::TPtr reply = testState.CreateEventResultPtr(request, NKikimrProto::UNKNOWN);
                if (request->Get()->Record.HasRangeQuery()) {
                    ++rangeRequests;
                } else {
                    readData |= !request->Get()->Record.GetIndexOnly();
                }
                group.OnVGet(*request->Get(), *reply->Get());
                runtime.Send(reply.Release());
                return TTestActorRuntime::EEventAction::DROP;
            }
            case TEvBlobStorage::EvVPut: {
                TEvBlobStorage::TEvVPut::TPtr request(static_cast<TEventHandle<TEvBlobStorage::TEvVPut>*>(event.Release()));
                const TVDiskID disk = group.GetVDiskID(*request->Get());
                UNIT_ASSERT(!env.Info->IsFailRealmExcluded(disk.FailRealm));
                const NKikimrProto::EReplyStatus status = group.OnVPut(*request->Get());
                TEvBlobStorage::TEvVPutResult::TPtr reply = testState.CreateEventResultPtr(request, status, disk);
                runtime.Send(reply.Release());
                return TTestActorRuntime::EEventAction::DROP;
            }
            case TEvBlobStorage::EvVGetBlock: {
                TEvBlobStorage::TEvVGetBlock::TPtr request(static_cast<TEventHandle<TEvBlobStorage::TEvVGetBlock>*>(event.Release()));
                const TVDiskID disk = VDiskIDFromVDiskID(request->Get()->Record.GetVDiskID());
                UNIT_ASSERT(!env.Info->IsFailRealmExcluded(disk.FailRealm));
                TEvBlobStorage::TEvVGetBlockResult::TPtr reply = testState.CreateEventResultPtr(request, NKikimrProto::OK, tabletId);
                reply->Get()->Record.SetGeneration(7);
                runtime.Send(reply.Release());
                return TTestActorRuntime::EEventAction::DROP;
            }
            default:
                return TTestActorRuntime::EEventAction::PROCESS;
        }
    });
    std::unique_ptr<TEvBlobStorage::TEvDiscover> discover = NActors::MakeEventUnique<TEvBlobStorage::TEvDiscover>(
        tabletId, 1, readBody, true, TInstant::Max(), 0, true);
    runtime.Send(IEventHandle::Create(env.RealProxyActorId, testState.EdgeActor, discover.release()), 0, true);
    const TEvBlobStorage::TEvDiscoverResult::TPtr result = testState.GrabEventPtr<TEvBlobStorage::TEvDiscoverResult>();
    const bool allFailed = std::all_of(states.FailRealmStates.begin(), states.FailRealmStates.end(), [](EMirror3dcFailRealmState state) { return state == TDataCenterState::EXCLUDED; });
    const NKikimrProto::EReplyStatus expected = allFailed ? NKikimrProto::ERROR
        : hasBlob ? NKikimrProto::OK : NKikimrProto::NODATA;
    UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, expected);
    if (expected != NKikimrProto::ERROR) {
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->BlockedGeneration, 7);
    }
    if (expected == NKikimrProto::OK) {
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Id, blobId);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Buffer, readBody ? testState.BlobData : TString());
    }
    UNIT_ASSERT_VALUES_EQUAL(rangeRequests, 3 * std::count_if(states.FailRealmStates.begin(), states.FailRealmStates.end(),
        IsReadable));
    if (hasBlob) {
        UNIT_ASSERT(readData || !readBody);
    }
    runtime.SetObserverFunc(TTestActorRuntime::DefaultObserverFunc);
}

Y_UNIT_TEST(Mirror3dcAllRealmsExcluded) {

    CheckMirror3dcSurvivingDiscovery({NKikimrBlobStorage::TGroupState::NORMAL, {TDataCenterState::EXCLUDED, TDataCenterState::EXCLUDED, TDataCenterState::EXCLUDED}}, false, false);
}

Y_UNIT_TEST(Mirror3dcSurvivingCopyInSoloRealm) {

    CheckMirror3dcSurvivingDiscovery({NKikimrBlobStorage::TGroupState::DC_SOLO_INV1, {TDataCenterState::INCLUDED, TDataCenterState::EXCLUDED, TDataCenterState::EXCLUDED}}, true, true);
}

Y_UNIT_TEST(Mirror3dcSuccess) {
    TBlobStorageGroupType type(TErasureType::ErasureMirror3dc);
    TTestBasicRuntime runtime;
    SetupRuntime(runtime);
    TDSProxyEnv env;
    env.Configure(runtime, type, 0, 0, TBlobStorageGroupInfo::EEM_NONE);
    TTestState testState(runtime, env.Info);

    const ui64 tabletId = 72075186224047637;
    TLogoBlobID blobId1(tabletId, 1, 1, 0, testState.BlobSize, 0);
    TLogoBlobID blobId2(tabletId, 1, 2, 0, testState.BlobSize, 0);

    TGroupMock& groupMock = testState.GetGroupMock();
    groupMock.Put(blobId1, testState.BlobData);
    groupMock.Put(blobId2, testState.BlobData);

    SendDiscover(runtime, env, testState, tabletId);

    testState.HandleVGetsWithMock(9);
    testState.HandleVGetsWithMock(9);
    testState.HandleVPutsWithMock(1);

    TEvBlobStorage::TEvDiscoverResult::TPtr ev = testState.GrabEventPtr<TEvBlobStorage::TEvDiscoverResult>();
    UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Status, NKikimrProto::OK);
    UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Id, blobId2);
}

Y_UNIT_TEST(Mirror3dcSkipsNewerCandidateBelowEnsuredLayout) {
    TBlobStorageGroupType type(TErasureType::ErasureMirror3dc);
    TTestBasicRuntime runtime;
    SetupRuntime(runtime);
    TDSProxyEnv env;
    env.Configure(runtime, type, 0, 0, TBlobStorageGroupInfo::EEM_NONE);
    TTestState testState(runtime, env.Info);

    const ui64 tabletId = 72075186224047637;
    TLogoBlobID blobId1(tabletId, 1, 1, 0, testState.BlobSize, 0);
    TLogoBlobID blobId2(tabletId, 1, 2, 0, testState.BlobSize, 0);

    TGroupMock& groupMock = testState.GetGroupMock();
    groupMock.Put(blobId1, testState.BlobData);
    THashSet<ui32> selectedParts{1};
    groupMock.Put(blobId2, testState.BlobData, 0, &selectedParts);

    SendDiscover(runtime, env, testState, tabletId);

    testState.HandleVGetsWithMock(9);
    testState.HandleVGetsWithMock(9);
    testState.HandleVPutsWithMock(1);

    TEvBlobStorage::TEvDiscoverResult::TPtr ev = testState.GrabEventPtr<TEvBlobStorage::TEvDiscoverResult>();
    UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Status, NKikimrProto::OK);
    UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Id, blobId1);
}

Y_UNIT_TEST(Mirror3dcLeavingRealmCompletesEnsuredCandidate) {
    TTestBasicRuntime runtime;
    SetupRuntime(runtime);
    TDSProxyEnv env;
    env.Configure(runtime, TBlobStorageGroupType(TErasureType::ErasureMirror3dc), 0, 0,
        TBlobStorageGroupInfo::EEM_NONE, DormantTimeoutDefaultControl, false,
        {TDataCenterState::INCLUDED, TDataCenterState::LEAVING, TDataCenterState::INCLUDED},
        NKikimrBlobStorage::TGroupState::DC_FAILURE);
    TTestState state(runtime, env.Info);
    const TLogoBlobID id(123456, 1, 1, 0, state.BlobSize, 0);
    auto& group = state.GetGroupMock();
    group.Put(id, state.BlobData); // 1+1+1 satisfies E for a blob written before the exclusion.
    runtime.Send(IEventHandle::Create(env.RealProxyActorId, state.EdgeActor,
        NActors::NewEvent<TEvBlobStorage::TEvDiscover>(id.TabletID(), 1, true, false, TInstant::Max(), 0, true)), 0);
    state.HandleVGetsWithMock(9);
    group.Wipe();
    for (;;) {
        TAutoPtr<IEventHandle> handle;
        auto [get, result] = runtime.GrabEdgeEventsRethrow<TEvBlobStorage::TEvVGet, TEvBlobStorage::TEvDiscoverResult>(handle);
        if (result) {
            UNIT_ASSERT_VALUES_EQUAL(result->Status, NKikimrProto::ERROR);
            break;
        }
        UNIT_ASSERT(get && !get->Record.HasRangeQuery());
        TEvBlobStorage::TEvVGet::TPtr vget(static_cast<TEventHandle<TEvBlobStorage::TEvVGet>*>(handle.Release()));
        auto reply = state.CreateEventResultPtr(vget, NKikimrProto::UNKNOWN);
        group.OnVGet(*vget->Get(), *reply->Get());
        runtime.Send(reply.Release());
    }
}

// The first disk of the subgroup is the only one that knows about the newest blob, but it doesn't have the data.
struct TMirror3dcLostCopy {
    EMirror3dcGroupState State = NKikimrBlobStorage::TGroupState::NORMAL;
    std::vector<ui32> FailedIdxs;
    std::vector<ui32> OtherCopies = {}; // other copies known to the first disk
    std::vector<ui32> DeletedCopies = {}; // deleted handoff copies known to the first disk
    bool Unreadable = false; // the first disk has the data, but fails to read it
    bool Skipped = false; // the blob wasn't confirmed for sure
};

void CheckMirror3dcLostCopy(const TMirror3dcLostCopy& params) {
    const TBlobStorageGroupType type(TErasureType::ErasureMirror3dc);
    const auto roles = GetMirror3dcRealmStates(params.State);
    UNIT_ASSERT(roles);
    TTestBasicRuntime runtime;
    SetupRuntime(runtime);
    TDSProxyEnv env;
    env.Configure(runtime, type, 0, 0, TBlobStorageGroupInfo::EEM_NONE, DormantTimeoutDefaultControl, false,
        TVector<EMirror3dcFailRealmState>(roles->begin(), roles->end()), params.State);
    TTestState testState(runtime, env.Info);
    TGroupMock& group = testState.GetGroupMock();
    const auto& topology = env.Info->GetTopology();

    const ui64 tabletId = 72075186224047637;
    const TLogoBlobID older(tabletId, 1, 1, 0, testState.BlobSize, 0);
    for (ui32 idx = 0; idx < type.BlobSubgroupSize(); ++idx) {
        group.GetVDiskInSubgroup(older, idx).Put(TLogoBlobID(older, idx % 3 + 1), testState.BlobData);
    }

    // parts of the newest blob are in the order of the data centers
    TLogoBlobID newest(tabletId, 1, 2, 0, testState.BlobSize, 0);
    while (group.GetVDiskInSubgroup(newest, 0).GetVDiskId().FailRealm != 0) {
        newest = TLogoBlobID(tabletId, 1, newest.Step() + 1, 0, testState.BlobSize, 0);
    }
    const auto disk = [&](ui32 idx) { return group.GetVDiskInSubgroup(newest, idx).GetVDiskId(); };
    const auto part = [&](ui32 idx) { return TLogoBlobID(newest, idx % 3 + 1); };
    group.GetVDiskInSubgroup(newest, 0).Put(part(0), testState.BlobData);
    TIngress ingress = params.Unreadable
        ? *TIngress::CreateIngressWithLocal(&topology, disk(0), part(0))
        : *TIngress::CreateIngressWOLocal(&topology, disk(0), part(0));
    for (const ui32 idx : params.OtherCopies) {
        ingress.Merge(*TIngress::CreateIngressWOLocal(&topology, disk(idx), part(idx)));
    }
    for (const ui32 idx : params.DeletedCopies) {
        ingress.Merge(*TIngress::CreateIngressWOLocal(&topology, disk(idx), part(idx)));
        ingress.DeleteHandoff(&topology, disk(idx), part(idx));
    }
    for (const ui32 idx : params.FailedIdxs) {
        group.SetError(disk(idx), NKikimrProto::ERROR);
    }

    runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& event) {
        if (std::find(env.VDisks.begin(), env.VDisks.end(), event->Recipient) == env.VDisks.end()) {
            return TTestActorRuntime::EEventAction::PROCESS;
        }
        if (event->GetTypeRewrite() == TEvBlobStorage::EvVGet) {
            TEvBlobStorage::TEvVGet::TPtr request(static_cast<TEventHandle<TEvBlobStorage::TEvVGet>*>(event.Release()));
            auto reply = testState.CreateEventResultPtr(request, NKikimrProto::UNKNOWN);
            group.OnVGet(*request->Get(), *reply->Get());
            for (auto& item : *reply->Get()->Record.MutableResult()) {
                if (LogoBlobIDFromLogoBlobID(item.GetBlobID()).FullID() == newest && item.GetStatus() == NKikimrProto::OK) {
                    if (request->Get()->Record.HasRangeQuery()) {
                        item.SetIngress(ingress.Raw());
                    } else {
                        item.SetStatus(params.Unreadable ? NKikimrProto::ERROR : NKikimrProto::NOT_YET);
                    }
                }
            }
            runtime.Send(reply.Release());
            return TTestActorRuntime::EEventAction::DROP;
        } else if (event->GetTypeRewrite() == TEvBlobStorage::EvVPut) {
            TEvBlobStorage::TEvVPut::TPtr request(static_cast<TEventHandle<TEvBlobStorage::TEvVPut>*>(event.Release()));
            const TVDiskID vdiskId = group.GetVDiskID(*request->Get());
            const NKikimrProto::EReplyStatus status = group.OnVPut(*request->Get());
            auto reply = testState.CreateEventResultPtr(request, status, vdiskId);
            runtime.Send(reply.Release());
            return TTestActorRuntime::EEventAction::DROP;
        }
        return TTestActorRuntime::EEventAction::PROCESS;
    });

    SendDiscover(runtime, env, testState, tabletId);
    const auto result = testState.GrabEventPtr<TEvBlobStorage::TEvDiscoverResult>();
    const TString context = TStringBuilder() << "State# " << NKikimrBlobStorage::TGroupState::EState_Name(params.State)
        << " Ingress# " << ingress.ToString(&topology, disk(0), newest);
    UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Status, params.Skipped ? NKikimrProto::OK : NKikimrProto::ERROR, context);
    if (params.Skipped) {
        UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Id, older, context);
        UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Buffer, testState.BlobData, context);
    }
    runtime.SetObserverFunc(TTestActorRuntime::DefaultObserverFunc);
}

Y_UNIT_TEST(Mirror3dcSkipsBlobWithTheOnlyCopyLost) {
    using TState = NKikimrBlobStorage::TGroupState;
    CheckMirror3dcLostCopy({.State = TState::NORMAL, .FailedIdxs = {1, 4, 7, 2}, .Skipped = true});
    CheckMirror3dcLostCopy({.State = TState::NORMAL, .FailedIdxs = {1, 4, 7, 3}, .Skipped = true});
    CheckMirror3dcLostCopy({.State = TState::DC_FAILURE, .FailedIdxs = {1, 2}, .Skipped = true});
    CheckMirror3dcLostCopy({.State = TState::DC_FAILURE_INV1, .FailedIdxs = {1}, .Skipped = true});
    CheckMirror3dcLostCopy({.State = TState::DC_FAILURE_INV2_PENDING, .FailedIdxs = {1}, .Skipped = true});
    CheckMirror3dcLostCopy({.State = TState::DC_RECOVERY_INV1, .FailedIdxs = {1}, .Skipped = true});
    CheckMirror3dcLostCopy({.State = TState::DC_SOLO_INV2, .FailedIdxs = {3}, .Skipped = true});
    CheckMirror3dcLostCopy({.State = TState::DC_SOLO_RECOVERY_INV2_PENDING, .FailedIdxs = {3}, .Skipped = true});
    CheckMirror3dcLostCopy({.State = TState::DC_SOLO_RECOVERY_INV2, .FailedIdxs = {3}, .Skipped = true});
}

Y_UNIT_TEST(Mirror3dcErrorWhenOtherCopyWasKnown) {
    using TState = NKikimrBlobStorage::TGroupState;
    CheckMirror3dcLostCopy({.State = TState::NORMAL, .FailedIdxs = {1, 4, 7, 2}, .OtherCopies = {2}});
    CheckMirror3dcLostCopy({.State = TState::NORMAL, .FailedIdxs = {1, 4, 7, 2}, .DeletedCopies = {3}});
    // the other copy is in an excluded data center
    CheckMirror3dcLostCopy({.State = TState::DC_FAILURE_INV1, .FailedIdxs = {1}, .OtherCopies = {2}});
    CheckMirror3dcLostCopy({.State = TState::DC_SOLO_INV2, .FailedIdxs = {3}, .OtherCopies = {1}});
}

Y_UNIT_TEST(Mirror3dcErrorWhenTheOnlyCopyIsUnreadable) {
    using TState = NKikimrBlobStorage::TGroupState;
    CheckMirror3dcLostCopy({.State = TState::NORMAL, .FailedIdxs = {1, 4, 7, 2}, .Unreadable = true});
    CheckMirror3dcLostCopy({.State = TState::DC_FAILURE_INV1, .FailedIdxs = {1}, .Unreadable = true});
    CheckMirror3dcLostCopy({.State = TState::DC_SOLO_INV2, .FailedIdxs = {3}, .Unreadable = true});
}

// One copy is all that is guaranteed for a confirmed blob here, so the blob can't be skipped even if this copy is lost.
Y_UNIT_TEST(Mirror3dcErrorWhenSingleCopyIsEnough) {
    CheckMirror3dcLostCopy({.State = NKikimrBlobStorage::TGroupState::DC_SOLO_INV1});
}

Y_UNIT_TEST(Mirror3dcErrorWhenBlobIsLostAfterDiscover) {
    TBlobStorageGroupType type(TErasureType::ErasureMirror3dc);
    TTestBasicRuntime runtime;
    SetupRuntime(runtime);
    TDSProxyEnv env;
    env.Configure(runtime, type, 0, 0, TBlobStorageGroupInfo::EEM_NONE);
    TTestState testState(runtime, env.Info);

    const ui64 tabletId = 72075186224047637;
    TLogoBlobID blobId1(tabletId, 1, 1, 0, testState.BlobSize, 0);
    TLogoBlobID blobId2(tabletId, 1, 2, 0, testState.BlobSize, 0);

    TGroupMock& groupMock = testState.GetGroupMock();
    groupMock.Put(blobId1, testState.BlobData);
    groupMock.Put(blobId2, testState.BlobData);

    SendDiscover(runtime, env, testState, tabletId);

    testState.HandleVGetsWithMock(9);
    testState.GroupMock.SetError(TVDiskID(0, 1, 0, 0, 0), NKikimrProto::ERROR);
    testState.GroupMock.SetError(TVDiskID(0, 1, 1, 0, 0), NKikimrProto::NOT_YET);
    testState.GroupMock.SetError(TVDiskID(0, 1, 2, 0, 0), NKikimrProto::NOT_YET);
    testState.HandleVGetsWithMock(9);

    TEvBlobStorage::TEvDiscoverResult::TPtr ev = testState.GrabEventPtr<TEvBlobStorage::TEvDiscoverResult>();
    UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Status, NKikimrProto::ERROR);
}

} // TDSProxyDiscover

} // NDSProxyDiscoverTest
} // NKikimr
