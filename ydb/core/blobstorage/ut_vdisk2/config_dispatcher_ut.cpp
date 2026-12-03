#include "env.h"

#include <util/generic/scope.h>

namespace NKikimr {

Y_UNIT_TEST_SUITE(VDiskConfigDispatcher) {
    Y_UNIT_TEST(RemovesSubscriberBeforeNextUpdate) {
        TTestEnv env;
        auto& runtime = *env.GetRuntime();
        const ui32 node = 1;
        const auto dispatcher = NConsole::MakeConfigsDispatcherID(node);
        const auto first = runtime.AllocateEdgeActor(node);
        const auto second = runtime.AllocateEdgeActor(node);
        ui32 firstUpdates = 0;
        ui32 secondUpdates = 0;
        runtime.FilterEnqueue = [&](ui32, std::unique_ptr<IEventHandle>& ev, ISchedulerCookie*, TInstant) {
            if (ev->GetTypeRewrite() == NConsole::TEvConsole::TEvConfigNotificationRequest::EventType) {
                if (ev->Recipient == first) {
                    ++firstUpdates;
                    return false;
                }
                if (ev->Recipient == second) {
                    ++secondUpdates;
                    return false;
                }
            }
            return true;
        };

        Y_DEFER { runtime.FilterEnqueue = {}; };

        namespace TEv = NConsole::TEvConfigsDispatcher;
        constexpr auto kind = NKikimrConsole::TConfigItem::BlobStorageConfigItem;
        runtime.Send(new IEventHandle(dispatcher, first, new TEv::TEvSetConfigSubscriptionRequest(kind)), node);
        runtime.Send(new IEventHandle(dispatcher, first, new TEv::TEvSetConfigSubscriptionRequest(kind, second)), node);
        env.ChangeMinHugeBlobSize(8192);
        UNIT_ASSERT_VALUES_EQUAL(firstUpdates, 1);
        UNIT_ASSERT_VALUES_EQUAL(secondUpdates, 1);

        runtime.Send(new IEventHandle(dispatcher, first, new TEv::TEvRemoveConfigSubscriptionRequest(second)), node);
        runtime.WaitForEdgeActorEvent<TEv::TEvRemoveConfigSubscriptionResponse>(first, false);
        env.ChangeMinHugeBlobSize(16384);
        UNIT_ASSERT_VALUES_EQUAL(firstUpdates, 2);
        UNIT_ASSERT_VALUES_EQUAL(secondUpdates, 1);

        runtime.Send(new IEventHandle(dispatcher, first, new TEv::TEvRemoveConfigSubscriptionRequest()), node);
        runtime.WaitForEdgeActorEvent<TEv::TEvRemoveConfigSubscriptionResponse>(first, false);
        env.ChangeMinHugeBlobSize(32768);
        UNIT_ASSERT_VALUES_EQUAL(firstUpdates, 2);
        UNIT_ASSERT_VALUES_EQUAL(secondUpdates, 1);
    }
}

} // namespace NKikimr
