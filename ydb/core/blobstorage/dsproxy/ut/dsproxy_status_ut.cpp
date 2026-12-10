#include "dsproxy_env_mock_ut.h"
#include "dsproxy_test_state_ut.h"

#include <ydb/core/blobstorage/base/blobstorage_events.h>

namespace NKikimr {

Y_UNIT_TEST_SUITE(TDSProxyStatus) {
    Y_UNIT_TEST(InvalidSubgroupConfigurationRejectsRequestsAndCanRecover) {
        using DC = NKikimrBlobStorage::TDataCenterState;
        TTestBasicRuntime runtime;
        SetupRuntime(runtime);
        TDSProxyEnv env;
        env.Configure(runtime, TErasureType::ErasureMirror3dc, 0, 0, TBlobStorageGroupInfo::EEM_NONE,
            DormantTimeoutDefaultControl, false, {DC::EXCLUDED, DC::EXCLUDED, DC::EXCLUDED});
        TTestState state(runtime, env.Info);
        TLogoBlobID id(1, 1, 1, 0, 1, 0);

        auto sendGet = [&] {
            runtime.Send(new IEventHandle(env.RealProxyActorId, state.EdgeActor,
                new TEvBlobStorage::TEvGet(id, 0, 0, TInstant::Max(), NKikimrBlobStorage::FastRead)));
        };
        auto expectGetError = [&] {
            auto result = state.GrabEventPtr<TEvBlobStorage::TEvGetResult>();
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::ERROR);
            UNIT_ASSERT_STRING_CONTAINS(result->Get()->ErrorReason, "Unsupported subgroup configuration");
        };
        auto configure = [&](TIntrusivePtr<TBlobStorageGroupInfo> info) {
            runtime.Send(new IEventHandle(env.RealProxyActorId, state.EdgeActor,
                new TEvBlobStorage::TEvConfigureProxy(std::move(info), nullptr)));
        };
        auto recover = [&](ui32 generation) {
            TBlobStorageGroupInfo::TDynamicInfo dynamic(env.Info->GroupID, generation);
            dynamic.ServiceIdForOrderNumber = env.VDisks;
            configure(MakeIntrusive<TBlobStorageGroupInfo>(env.Info->PickTopology(), std::move(dynamic), "",
                TMaybe<TKikimrScopeId>{}, NPDisk::DEVICE_TYPE_UNKNOWN));
            runtime.Send(new IEventHandle(env.RealProxyActorId, state.EdgeActor,
                new TEvBlobStorage::TEvStatus(TInstant::Max())));
            for (ui32 i = 0; i < env.VDisks.size(); ++i) {
                auto request = state.GrabEventPtr<TEvBlobStorage::TEvVStatus>();
                TVDiskID disk = VDiskIDFromVDiskID(request->Get()->Record.GetVDiskID());
                UNIT_ASSERT_VALUES_EQUAL(disk.GroupGeneration, generation);
                runtime.Send(new IEventHandle(request->Sender, request->Recipient,
                    new TEvBlobStorage::TEvVStatusResult(NKikimrProto::OK, disk, true, false, false, 1),
                    0, request->Cookie));
            }
            auto result = state.GrabEventPtr<TEvBlobStorage::TEvStatusResult>();
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::OK);
        };

        sendGet();
        expectGetError();
        recover(2);

        // A bad update must stop a working proxy even when its queues are connected.
        TBlobStorageGroupInfo::TTopology topology(TErasureType::ErasureMirror3dc, 4, 3, 1);
        TBlobStorageGroupInfo::TDynamicInfo dynamic(env.Info->GroupID, 3);
        for (ui32 i = 0; i < 12; ++i) {
            dynamic.PushBackActorId(runtime.AllocateEdgeActor());
        }
        auto wide = MakeIntrusive<TBlobStorageGroupInfo>(std::move(topology), std::move(dynamic), "");
        configure(wide);
        runtime.Send(new IEventHandle(env.RealProxyActorId, state.EdgeActor,
            new TEvBlobStorage::TEvPut(id, TString("x"), TInstant::Max())));
        auto put = state.GrabEventPtr<TEvBlobStorage::TEvPutResult>();
        UNIT_ASSERT_VALUES_EQUAL(put->Get()->Status, NKikimrProto::ERROR);
        UNIT_ASSERT_STRING_CONTAINS(put->Get()->ErrorReason, "Unsupported subgroup configuration");

        // A request buffered before configuration must receive the same error.
        configure(nullptr);
        sendGet();
        TBlobStorageGroupInfo::TTopology uneven(TErasureType::ErasureMirror3dc, 3, 3, 1);
        uneven.FailRealms[1].FailDomains.pop_back();
        TBlobStorageGroupInfo::TDynamicInfo next(env.Info->GroupID, 4);
        next.ServiceIdForOrderNumber = env.VDisks;
        next.ServiceIdForOrderNumber.pop_back();
        configure(MakeIntrusive<TBlobStorageGroupInfo>(std::move(uneven), std::move(next), ""));
        expectGetError();
        recover(5);
    }

    Y_UNIT_TEST(SpaceForNewWritesAndStartupQuorum) {
        using G = NKikimrBlobStorage::TGroupState;
        using DC = NKikimrBlobStorage::TDataCenterState;
        auto check = [](const TMirror3dcGroupState& config, unsigned healthyIncludedDisksPerRealm,
                NKikimrProto::EReplyStatus expected, float expectedSpace) {
            TTestBasicRuntime runtime;
            SetupRuntime(runtime);
            TDSProxyEnv env;
            env.Configure(runtime, TBlobStorageGroupType(TErasureType::ErasureMirror3dc), 0, 0,
                TBlobStorageGroupInfo::EEM_NONE, DormantTimeoutDefaultControl, false,
                {config.FailRealmStates.begin(), config.FailRealmStates.end()}, config.State);
            TTestState state(runtime, env.Info);
            runtime.Send(new IEventHandle(env.RealProxyActorId, state.EdgeActor, new TEvBlobStorage::TEvStatus(TInstant::Max())), 0);
            const auto requested = 3 * std::count_if(config.FailRealmStates.begin(), config.FailRealmStates.end(),
                [](auto role) { return !IsExcluded(role); });
            for (auto i = 0; i < requested; ++i) {
                auto request = state.GrabEventPtr<TEvBlobStorage::TEvVStatus>();
                TVDiskID disk = VDiskIDFromVDiskID(request->Get()->Record.GetVDiskID());
                auto role = config.FailRealmStates[disk.FailRealm];
                UNIT_ASSERT(!IsExcluded(role));
                bool healthy = !IsIncluded(role) || disk.FailDomain < healthyIncludedDisksPerRealm;
                auto status = healthy ? NKikimrProto::OK : NKikimrProto::ERROR;
                auto reply = std::make_unique<TEvBlobStorage::TEvVStatusResult>(status, disk, true, /*replicated=*/false, false, 1);
                reply->Record.SetApproximateFreeSpaceShare(IsIncluded(role) ? 0.5f : 0.125f);
                runtime.Send(new IEventHandle(request->Sender, request->Recipient, reply.release(), 0, request->Cookie), 0);
            }
            auto result = state.GrabEventPtr<TEvBlobStorage::TEvStatusResult>();
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, expected);
            if (expected == NKikimrProto::OK) {
                UNIT_ASSERT_VALUES_EQUAL(result->Get()->ApproximateFreeSpaceShare, expectedSpace);
            }
        };
        check({G::DC_FAILURE, {DC::LEAVING, DC::INCLUDED, DC::INCLUDED}}, 3, NKikimrProto::OK, 0.5f);
        check({G::DC_SOLO_RECOVERY_INV1_PENDING, {DC::INCLUDED, DC::RECOVERING, DC::EXCLUDED}}, 3, NKikimrProto::OK, 0.5f);
        check({G::DC_SOLO_RECOVERY_INV1, {DC::INCLUDED, DC::RECOVERING, DC::EXCLUDED}}, 3, NKikimrProto::OK, 0.125f);
    }
}

} // namespace NKikimr
