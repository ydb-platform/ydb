#include "dsproxy_env_mock_ut.h"
#include "dsproxy_test_state_ut.h"

#include <ydb/core/blobstorage/base/blobstorage_events.h>

namespace NKikimr {

Y_UNIT_TEST_SUITE(TDSProxyStatus) {
    Y_UNIT_TEST(MalformedQuorumReplies) {
        THashMap<TActorId, std::pair<TActorId, ui64>> requesters; // queue -> sender and cookie of its last request
        TTestBasicRuntime runtime;
        SetupRuntime(runtime);
        TDSProxyEnv env;
        env.Configure(runtime, TBlobStorageGroupType::ErasureNone, 0, 0, TBlobStorageGroupInfo::EEM_NONE);
        TTestState state(runtime, env.Info);
        using BS = TEvBlobStorage;
        auto check = [&]<class TQuery, class TReply, class TResult>(auto makeRequest) {
            runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
                if (ev->GetTypeRewrite() == TQuery::EventType) {
                    requesters[ev->GetRecipientRewrite()] = {ev->Sender, ev->Cookie};
                }
                return TTestActorRuntime::EEventAction::PROCESS;
            });
            constexpr bool hasMsgQoS = !std::is_same_v<TQuery, BS::TEvVStatus>;
            auto send = [&](auto change, bool bypassQueue = false) {
                runtime.Send(IEventHandle::Create(env.RealProxyActorId, state.EdgeActor, makeRequest()), 0);
                auto request = state.GrabEventPtr<TQuery>();
                auto reply = NActors::MakeEventUnique<TReply>();
                auto& record = reply->Record;
                record.SetStatus(NKikimrProto::OK);
                *record.MutableVDiskID() = request->Get()->Record.GetVDiskID();
                if constexpr (hasMsgQoS) {
                    *record.MutableMsgQoS()->MutableMsgId() = request->Get()->Record.GetMsgQoS().GetMsgId();
                }
                change(record);
                const auto [recipient, cookie] = bypassQueue
                    ? requesters.at(request->Sender)
                    : std::make_pair(request->Sender, request->Cookie);
                runtime.Send(IEventHandle::Create(recipient, request->Recipient, reply.release(), 0, cookie));
                auto result = state.GrabEventPtr<TResult>();
                UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::ERROR);
                UNIT_ASSERT(!result->Get()->ErrorReason.empty());
            };
            // BS_QUEUE itself rejects a reply without status when the reply carries MsgQoS
            send([](auto& r) { r.ClearStatus(); }, hasMsgQoS);
            send([](auto& r) { r.ClearVDiskID(); });
            send([](auto& r) { r.SetStatus(NKikimrProto::NOT_YET); });
            send([](auto& r) { r.MutableVDiskID()->SetRing(1); });
            send([](auto& r) { r.MutableVDiskID()->SetDomain(1); });
            send([](auto& r) { r.MutableVDiskID()->SetVDisk(256); });
        };
        check.operator()<BS::TEvVBlock, BS::TEvVBlockResult, BS::TEvBlockResult>(
            [] { return NActors::NewEvent<BS::TEvBlock>(123456, 1, TInstant::Max()); });
        check.operator()<BS::TEvVCollectGarbage, BS::TEvVCollectGarbageResult, BS::TEvCollectGarbageResult>(
            [] { return NActors::NewEvent<BS::TEvCollectGarbage>(123456, 1, 1, 0, true, 1, 1, nullptr, nullptr, TInstant::Max(), false); });
        check.operator()<BS::TEvVGetBlock, BS::TEvVGetBlockResult, BS::TEvGetBlockResult>(
            [] { return NActors::NewEvent<BS::TEvGetBlock>(123456, TInstant::Max()); });
        check.operator()<BS::TEvVStatus, BS::TEvVStatusResult, BS::TEvStatusResult>(
            [] { return NActors::NewEvent<BS::TEvStatus>(TInstant::Max()); });
    }

    Y_UNIT_TEST(SpaceForNewWritesUsesCurrentRealmRoles) {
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
            runtime.Send(IEventHandle::Create(env.RealProxyActorId, state.EdgeActor, NActors::NewEvent<TEvBlobStorage::TEvStatus>(TInstant::Max())), 0);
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
                reply->Record.SetStatusFlags(NKikimrBlobStorage::StatusIsValid |
                    (IsIncluded(role) ? 0u : NKikimrBlobStorage::StatusDiskSpaceRed));
                reply->Record.SetApproximateFreeSpaceShare(IsIncluded(role) ? 0.5f : 0.125f);
                runtime.Send(IEventHandle::Create(request->Sender, request->Recipient, reply.release(), 0, request->Cookie), 0);
            }
            auto result = state.GrabEventPtr<TEvBlobStorage::TEvStatusResult>();
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, expected);
            if (expected == NKikimrProto::OK) {
                UNIT_ASSERT_VALUES_EQUAL(result->Get()->ApproximateFreeSpaceShare, expectedSpace);
                UNIT_ASSERT_VALUES_EQUAL(result->Get()->StatusFlags.Raw, ui32(NKikimrBlobStorage::StatusIsValid));
            }
        };
        check({G::DC_FAILURE, {DC::LEAVING, DC::INCLUDED, DC::INCLUDED}}, 3, NKikimrProto::OK, 0.5f);
        check({G::DC_SOLO_RECOVERY_INV1_PENDING, {DC::INCLUDED, DC::RECOVERING, DC::EXCLUDED}}, 3, NKikimrProto::OK, 0.5f);
        check({G::DC_SOLO_RECOVERY_INV1, {DC::INCLUDED, DC::RECOVERING, DC::EXCLUDED}}, 3, NKikimrProto::OK, 0.125f);
    }
}

} // namespace NKikimr
