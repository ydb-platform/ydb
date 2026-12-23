#include <ydb/core/blobstorage/nodewarden/group_stat_aggregator.h>
#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>

Y_UNIT_TEST_SUITE(NodeWardenLatency) {
    Y_UNIT_TEST(ReportsWaitForControllerPipe) {
        TEnvironmentSetup env{{
            .NodeCount = 2,
            .Erasure = TBlobStorageGroupType::ErasureNone,
            .ControllerNodeId = 2,
        }};
        env.CreateBoxAndPool(/*numDrivesPerNode=*/1, /*numGroups=*/1, /*numStorageNodes=*/1);

        const auto warden = MakeBlobStorageNodeWardenID(1);
        TActorId pipe;
        ui32 sample = 0;
        bool pauseAggregator = false;
        ui32 reports = 0;
        ui32 receivedSample = 0;
        Y_DEFER { env.Runtime->FilterFunction = {}; };
        env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            if (ev->Type == TEvBlobStorage::EvGroupStatReport && ev->Recipient == warden) {
                if (pauseAggregator) {
                    return false;
                }
                // Mark each snapshot so we can identify the one sent after reconnect.
                ev->Get<TEvGroupStatReport>()->Record.MutableGetFast()->SetBuckets(0, ++sample);
            } else if (ev->Type == TEvBlobStorage::EvControllerUpdateGroupStat) {
                if (nodeId == 1 && ev->GetTypeRewrite() == TEvTabletPipe::EvSend) {
                    // Count messages entering the pipe, including those queued before connection.
                    pipe = ev->Recipient;
                    ++reports;
                } else if (nodeId == 2 && ev->GetTypeRewrite() == TEvBlobStorage::EvControllerUpdateGroupStat) {
                    const auto& record = ev->Get<TEvBlobStorage::TEvControllerUpdateGroupStat>()->Record;
                    UNIT_ASSERT_VALUES_EQUAL(record.PerGroupReportSize(), 1);
                    receivedSample = record.GetPerGroupReport(0).GetGetFast().GetBuckets(0);
                }
            }
            return true;
        };

        env.Sim(TDuration::Seconds(30));
        UNIT_ASSERT(reports && receivedSample);
        const auto oldPipe = pipe;
        env.StopNode(2);
        env.Sim(TDuration::Seconds(5));
        reports = 0;
        const ui32 before = sample;
        env.Sim(TDuration::Minutes(1));
        UNIT_ASSERT(sample > before);
        UNIT_ASSERT_VALUES_EQUAL(reports, 0);

        // A late success from the previous client must not enable the replacement pipe.
        env.Runtime->Send(IEventHandle::Create(warden, oldPipe,
            NActors::NewEvent<TEvTabletPipe::TEvClientConnected>(env.TabletId, NKikimrProto::OK, oldPipe, TActorId{}, true, false, 1)), 1);
        env.Sim(TDuration::Seconds(15));
        UNIT_ASSERT_VALUES_EQUAL(reports, 0);

        // The first report must use the last snapshot collected during the outage.
        pauseAggregator = true;
        receivedSample = 0;
        env.StartNode(2);
        const auto deadline = env.Runtime->GetClock() + TDuration::Seconds(30);
        env.Runtime->Sim([&] { return !receivedSample && env.Runtime->GetClock() < deadline; });
        UNIT_ASSERT(pipe != oldPipe);
        UNIT_ASSERT_VALUES_EQUAL(reports, 1);
        UNIT_ASSERT_VALUES_EQUAL(receivedSample, sample);

        const auto newPipe = pipe;
        env.Runtime->Send(IEventHandle::Create(warden, oldPipe,
            NActors::NewEvent<TEvTabletPipe::TEvClientDestroyed>(env.TabletId, oldPipe, TActorId{})), 1);
        env.Sim(TDuration::Seconds(15));
        UNIT_ASSERT(reports > 1);
        UNIT_ASSERT_VALUES_EQUAL(pipe, newPipe);
    }
}
