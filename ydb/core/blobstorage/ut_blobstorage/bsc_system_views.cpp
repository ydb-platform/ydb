#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>
#include <ydb/core/sys_view/common/events.h>

#include <util/string/join.h>

Y_UNIT_TEST_SUITE(BscSystemViews) {

    // The statuses of the VDisks, as BSC shows them to the health check, by node.
    std::map<ui32, TString> GetVDiskStatuses(TEnvironmentSetup& env) {
        const TActorId edge = env.Runtime->AllocateEdgeActor(env.Settings.ControllerNodeId, __FILE__, __LINE__);
        env.Runtime->SendToPipe(env.TabletId, edge, new NSysView::TEvSysView::TEvGetVSlotsRequest, 0,
            TTestActorSystem::GetPipeConfigWithRetries());
        auto response = env.WaitForEdgeActorEvent<NSysView::TEvSysView::TEvGetVSlotsResponse>(edge);
        std::map<ui32, std::set<TString>> statuses;
        for (const auto& entry : response->Get()->Record.GetEntries()) {
            statuses[entry.GetKey().GetNodeId()].insert(entry.GetInfo().GetStatusV2());
        }
        std::map<ui32, TString> res;
        for (const auto& [nodeId, items] : statuses) {
            res.emplace(nodeId, JoinSeq(",", items));
        }
        return res;
    }

    Y_UNIT_TEST(DisksOfDisconnectedNodesAreShownAtOnce) {
        TEnvironmentSetup env({
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        });
        env.CreateBoxAndPool(1, 8);
        env.Sim(TDuration::Seconds(30));

        for (const auto& [nodeId, statuses] : GetVDiskStatuses(env)) {
            UNIT_ASSERT_VALUES_EQUAL_C(statuses, "READY", nodeId);
        }

        ui32 numUpdates = 0;
        env.Runtime->FilterFunction = [&](ui32 /*nodeId*/, std::unique_ptr<IEventHandle>& ev) {
            numUpdates += ev->GetTypeRewrite() == TEvBlobStorage::EvControllerUpdateSystemViews;
            return true;
        };

        // the periodic update comes every 5 seconds, so it can't be in time for all of these
        for (const std::vector<ui32>& nodes : {std::vector<ui32>{2}, {3}, {4, 5, 6, 7, 8}}) {
            env.Sim(TDuration::MilliSeconds(1700));
            numUpdates = 0;
            for (ui32 nodeId : nodes) {
                env.StopNode(nodeId);
            }
            env.Sim(TDuration::MilliSeconds(500));
            const ui32 numUpdatesAfterStop = numUpdates;
            const auto statuses = GetVDiskStatuses(env);
            for (ui32 nodeId : nodes) {
                UNIT_ASSERT_VALUES_EQUAL_C(statuses.at(nodeId), "ERROR", nodeId);
            }
            UNIT_ASSERT_VALUES_EQUAL(statuses.at(1), "READY");
            // the nodes lost together share the update, and the periodic one may happen to run too
            UNIT_ASSERT_LE(numUpdatesAfterStop, 2);
        }

        // the requested updates must not multiply the periodic ones
        numUpdates = 0;
        env.Sim(TDuration::Seconds(50));
        UNIT_ASSERT_LE(numUpdates, 11);
    }
}
