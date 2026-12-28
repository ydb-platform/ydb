#include "defs.h"

#include "dsproxy_env_mock_ut.h"
#include "dsproxy_test_state_ut.h"
#include "dsproxy_vdisk_mock_ut.h"

#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo_partlayout.h>
#include <ydb/core/blobstorage/nodewarden/group_stat_aggregator.h>

#include <cstring>


namespace NKikimr {

namespace NDSProxyCountersTest {


void SetLogPriorities(TTestBasicRuntime &runtime) {
    bool IsVerbose = false;
    if (IsVerbose) {
        runtime.SetLogPriority(NKikimrServices::BS_PROXY_PATCH, NLog::PRI_DEBUG);
        runtime.SetLogPriority(NKikimrServices::BS_PROXY_GET, NLog::PRI_DEBUG);
        runtime.SetLogPriority(NKikimrServices::BS_PROXY_PUT, NLog::PRI_DEBUG);
        runtime.SetLogPriority(NActorsServices::TEST, NLog::PRI_DEBUG);
    }
    runtime.SetLogPriority(NKikimrServices::BS_PROXY, NLog::PRI_CRIT);
    runtime.SetLogPriority(NKikimrServices::BS_QUEUE, NLog::PRI_CRIT);
}


Y_UNIT_TEST_SUITE(DSProxyCounters) {

Y_UNIT_TEST(CountThroughputWithLimitedMonitoring) {
    auto counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
    auto nodeMon = MakeIntrusive<TDsProxyNodeMon>(counters, true);
    auto mon = MakeIntrusive<TBlobStorageGroupProxyMon>(counters, counters, counters, nullptr, nodeMon, true);

    mon->CountThroughput(NKikimrBlobStorage::TabletLog, 256);
    UNIT_ASSERT(!counters->FindSubgroup("subsystem", "throughput"));
}

Y_UNIT_TEST(BatchedLatencyMatchesIndividualUpdates) {
    constexpr auto kind = TGroupStat::EKind::GET_FAST;
    const auto start = TInstant::Seconds(1);
    const auto now = start + TLatencyHistogram::HalfFadeoutInterval;
    TGroupStat expected;
    for (size_t i = 0; i < 8; ++i) {
        expected.Update(kind, TDuration::Zero(), start);
    }
    TGroupStat actual = expected;
    TGroupLatencyReport report{kind};
    for (size_t i = 0; i < MaxBatchedPutRequests; ++i) {
        const auto sample = i % 2 ? TDuration::Max() : TLatencyHistogram::GetBucketValue(i);
        expected.Update(kind, sample, now);
        report.Add(sample);
    }
    report.ApplyTo(actual, now);
    UNIT_ASSERT_VALUES_EQUAL(actual.GetItem(kind, 0), 5); // eight old samples decay to four, plus one new sample
    UNIT_ASSERT_VALUES_EQUAL(actual.GetItem(kind, NumGroupStatBuckets - 1), MaxBatchedPutRequests / 2);
    for (size_t i = 0; i < NumGroupStatBuckets; ++i) {
        UNIT_ASSERT_VALUES_EQUAL(actual.GetItem(kind, i), expected.GetItem(kind, i));
    }
}

Y_UNIT_TEST(MultiPutReportsPartialAndFinalLatencies) {
    TTestBasicRuntime runtime(1, false);
    runtime.SetDispatchTimeout(TDuration::Seconds(1));
    SetupRuntime(runtime);
    TDSProxyEnv env;
    env.Configure(runtime, TBlobStorageGroupType(TErasureType::ErasureNone), 0, 0,
        TBlobStorageGroupInfo::EEM_NONE, DormantTimeoutDefaultControl, true);
    TTestState state(runtime, env.Info);
    runtime.RegisterService(MakeGroupStatAggregatorId(env.VDisks.front()), state.EdgeActor);

    TVector<size_t> partial, final;
    auto reportObserver = runtime.AddObserver<TEvLatencyReport>([&](TEvLatencyReport::TPtr& ev) {
        partial.push_back(ev->Get()->Latency.Count);
    });
    auto deathObserver = runtime.AddObserver<TEvDeathNote>([&](TEvDeathNote::TPtr& ev) {
        if (ev->Get()->Latency.Count) {
            final.push_back(ev->Get()->Latency.Count);
        }
    });

    // Finish just before the periodic group report so its histogram has not faded.
    runtime.AdvanceCurrentTime(TDuration::MilliSeconds(9900));
    const auto start = runtime.GetCurrentMonotonicTime();
    const TString data(256, 'x');
    auto bunch = NActors::MakeEventUnique<TEvBlobStorage::TEvBunchOfEvents>();
    TMap<TLogoBlobID, NKikimrProto::EReplyStatus> expected;
    for (ui32 step = 1; step <= 4; ++step) {
        const TLogoBlobID id(100500, 1, step, 0, data.size(), 0);
        expected[id] = step <= 2 ? NKikimrProto::BLOCKED : NKikimrProto::OK;
        bunch->Bunch.emplace_back(IEventHandle::Create(env.RealProxyActorId, state.EdgeActor,
            NActors::NewEvent<TEvBlobStorage::TEvPut>(id, data, TInstant::Max(), NKikimrBlobStorage::TabletLog)));
    }
    runtime.Send(IEventHandle::Create(env.RealProxyActorId, state.EdgeActor, bunch.release()));
    auto put = state.GrabEventPtr<TEvBlobStorage::TEvVMultiPut>();
    const auto& record = put->Get()->Record;
    TVector<NKikimrProto::EReplyStatus> statuses;
    for (const auto& item : record.GetItems()) {
        statuses.push_back(expected.at(TLogoBlobID(LogoBlobIDFromLogoBlobID(item.GetBlobID()), 0)));
    }
    UNIT_ASSERT_VALUES_EQUAL(statuses.size(), expected.size());
    runtime.AdvanceCurrentTime(TDuration::MilliSeconds(25));
    const auto elapsed = runtime.GetCurrentMonotonicTime() - start;
    runtime.Send(state.CreateEventResultPtr(put, NKikimrProto::OK, statuses,
        VDiskIDFromVDiskID(record.GetVDiskID())).Release());
    state.ReceivePutResults(expected.size(), expected);

    runtime.AdvanceCurrentTime(TDuration::MilliSeconds(100));
    auto report = state.GrabEventPtr<TEvGroupStatReport>();
    UNIT_ASSERT_VALUES_EQUAL(partial, TVector<size_t>{2});
    UNIT_ASSERT_VALUES_EQUAL(final, TVector<size_t>{2});
    TGroupStat stat;
    UNIT_ASSERT(report->Get()->GetStat(stat));
    const size_t bucket = TLatencyHistogram::GetBucket(elapsed);
    for (size_t i = 0; i < NumGroupStatBuckets; ++i) {
        UNIT_ASSERT_VALUES_EQUAL(stat.GetItem(TGroupStat::EKind::PUT_TABLET_LOG, i), i == bucket ? 4u : 0u);
    }
}

Y_UNIT_TEST(FastReadLatencyWithDeathNote) {
    TTestBasicRuntime runtime(1, false);
    runtime.SetDispatchTimeout(TDuration::Seconds(1));
    SetupRuntime(runtime);
    TDSProxyEnv env;
    env.Configure(runtime, TBlobStorageGroupType(TErasureType::ErasureNone), 0, 0,
        TBlobStorageGroupInfo::EEM_NONE);
    TTestState state(runtime, env.Info);
    size_t notes = 0;
    auto deaths = runtime.AddObserver<TEvDeathNote>([&](TEvDeathNote::TPtr& ev) {
        const auto& latency = ev->Get()->Latency;
        UNIT_ASSERT_VALUES_EQUAL(latency.Count, 1);
        UNIT_ASSERT(latency.Kind == TGroupStat::EKind::GET_FAST);
        ++notes;
    });
    auto reports = runtime.AddObserver<TEvLatencyReport>([](TEvLatencyReport::TPtr&) {
        UNIT_FAIL("FastRead sent a separate latency report");
    });

    const TLogoBlobID id(100500, 1, 1, 0, state.BlobSize, 0);
    runtime.Send(IEventHandle::Create(env.RealProxyActorId, state.EdgeActor,
        NActors::NewEvent<TEvBlobStorage::TEvGet>(id, 0, id.BlobSize(), TInstant::Max(), NKikimrBlobStorage::FastRead)));
    state.HandleVGetsWithMock(1);
    auto result = state.GrabEventPtr<TEvBlobStorage::TEvGetResult>();
    UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::OK);
    UNIT_ASSERT_VALUES_EQUAL(result->Get()->Responses[0].Status, NKikimrProto::NODATA);
    runtime.SimulateSleep(TDuration::MilliSeconds(1));
    UNIT_ASSERT_VALUES_EQUAL(notes, 1);
}

Y_UNIT_TEST(LatencyReportWithoutDeathNote) {
    TTestBasicRuntime runtime(1, false);
    runtime.SetDispatchTimeout(TDuration::Seconds(1));
    SetupRuntime(runtime);
    TDSProxyEnv env;
    env.Configure(runtime, TBlobStorageGroupType(TErasureType::ErasureNone), 0, 0,
        TBlobStorageGroupInfo::EEM_NONE);
    TTestState state(runtime, env.Info);
    TVector<TGroupStat::EKind> kinds;
    auto reports = runtime.AddObserver<TEvLatencyReport>([&](TEvLatencyReport::TPtr& ev) {
        UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Latency.Count, 1);
        kinds.push_back(*ev->Get()->Latency.Kind);
        ev.Reset(); // consume the report addressed to the edge actor
    });
    auto deaths = runtime.AddObserver<TEvDeathNote>([](TEvDeathNote::TPtr&) {
        UNIT_FAIL("Death notes were disabled for this request");
    });

    for (auto cls : {NKikimrBlobStorage::UserData, NKikimrBlobStorage::AsyncBlob}) {
        const TLogoBlobID id(100500, 1, 1, 0, state.BlobSize, 0);
        auto put = state.CreatePutRequest({id, state.BlobData}, TEvBlobStorage::TEvPut::TacticDefault, cls);
        runtime.Register(env.CreatePutRequestActor(put, false).release(), 0, 0,
            TMailboxType::Simple, 0, state.EdgeActor);
        state.HandleVPutsWithMock(1);
        state.ReceivePutResults(1, {{id, NKikimrProto::OK}});
    }
    runtime.SimulateSleep(TDuration::MilliSeconds(1));
    UNIT_ASSERT_VALUES_EQUAL(kinds.size(), 1);
    UNIT_ASSERT(kinds.front() == TGroupStat::EKind::PUT_USER_DATA);
}

Y_UNIT_TEST(MultiGetByteCountsAboveFourGiB) {
    constexpr ui32 blobSize = 1 << 20;
    constexpr ui32 count = 4097;
    const TRope data(TString(blobSize, 'x'));
    TArrayHolder<TEvBlobStorage::TEvGet::TQuery> queries(new TEvBlobStorage::TEvGet::TQuery[count]);
    TEvBlobStorage::TEvGetResult result(NKikimrProto::OK, count, 1u);
    for (ui32 i = 0; i < count; ++i) {
        queries[i].Set(TLogoBlobID(100500, 1, i + 1, 0, blobSize, 0));
        result.Responses[i].Buffer = data;
    }
    const ui64 bytes = ui64(count) * blobSize;
    UNIT_ASSERT_VALUES_EQUAL(TEvBlobStorage::TEvGet::CountRequestBytes({queries.Get(), count}), bytes);
    UNIT_ASSERT_VALUES_EQUAL(result.PayloadSizeBytes(), bytes);
}

Y_UNIT_TEST(PutGeneratedSubrequestBytes) {
    NKikimr::TBlobStorageGroupType erasure = TErasureType::Erasure4Plus2Block;
    TTestBasicRuntime runtime(1, false);
    SetLogPriorities(runtime);
    SetupRuntime(runtime);
    TDSProxyEnv env;
    env.Configure(runtime, erasure, 1, 0);
    TTestState testState(runtime, env.Info);

    TEvBlobStorage::TEvPut::ETactic tactic = TEvBlobStorage::TEvPut::TacticDefault;
    NKikimrBlobStorage::EPutHandleClass handleClass = NKikimrBlobStorage::TabletLog;


    TLogoBlobID blobId = TLogoBlobID(72075186224047637, 1, 863, 1, 254, 24576);
    ui32 requestBytes = blobId.BlobSize();

    TRequestMonItem &requestMonItem = env.StoragePoolCounters->GetItem(HandleClassToHandleClass(handleClass), requestBytes);
    UNIT_ASSERT_VALUES_EQUAL(requestMonItem.RequestBytes->Val(), 0);
    UNIT_ASSERT_VALUES_EQUAL(requestMonItem.GeneratedSubrequests->Val(), 0);
    UNIT_ASSERT_VALUES_EQUAL(requestMonItem.GeneratedSubrequestBytes->Val(), 0);

    TString buffer = TString::Uninitialized(blobId.BlobSize());
    for (char &ch : buffer) {
        ch = 'a';
    }
    TVector<TBlobTestSet::TBlob> blobs {
        TBlobTestSet::TBlob(blobId, buffer)
    };

    TEvBlobStorage::TEvPut::TPtr put = testState.CreatePutRequest(blobs[0], tactic, handleClass);
    runtime.Register(env.CreatePutRequestActor(put).release());

    TMap<TPartLocation, NKikimrProto::EReplyStatus> specialStatuses;
    for (ui64 part = 1; part <= env.Info->Type.TotalPartCount(); ++part) {
        TLogoBlobID partBlobId(blobId, part);
        TPartLocation id = testState.PrimaryVDiskForBlobPart(partBlobId);
        specialStatuses[id] = NKikimrProto::OK;
    }

    TGroupMock &groupMock = testState.GetGroupMock();
    groupMock.SetSpecialStatuses(specialStatuses);

    testState.HandleVPutsWithMock(env.Info->Type.TotalPartCount());

    TMap<TLogoBlobID, NKikimrProto::EReplyStatus> expectedStatus;
    expectedStatus[blobId] = NKikimrProto::OK;
    testState.ReceivePutResults(expectedStatus.size(), expectedStatus);

    UNIT_ASSERT_VALUES_EQUAL(requestMonItem.RequestBytes->Val(), 254);
    UNIT_ASSERT_VALUES_EQUAL(requestMonItem.GeneratedSubrequests->Val(), 6);
    UNIT_ASSERT_VALUES_EQUAL(requestMonItem.GeneratedSubrequestBytes->Val(), 64 * 6);
}

Y_UNIT_TEST(MultiPutGeneratedSubrequestBytes) {
    return; // KIKIMR-9016

    NKikimr::TBlobStorageGroupType erasure = TErasureType::Erasure4Plus2Block;
    TTestBasicRuntime runtime(1, false);
    SetLogPriorities(runtime);
    SetupRuntime(runtime);
    TDSProxyEnv env;
    env.Configure(runtime, erasure, 1, 0);
    TTestState testState(runtime, env.Info);

    TEvBlobStorage::TEvPut::ETactic tactic = TEvBlobStorage::TEvPut::TacticDefault;
    NKikimrBlobStorage::EPutHandleClass handleClass = NKikimrBlobStorage::TabletLog;


    TLogoBlobID blobId = TLogoBlobID(72075186224047637, 1, 863, 1, 254, 24576);
    ui32 requestBytes = blobId.BlobSize();

    TRequestMonItem &requestMonItem = env.StoragePoolCounters->GetItem(HandleClassToHandleClass(handleClass), requestBytes);
    UNIT_ASSERT_VALUES_EQUAL(requestMonItem.RequestBytes->Val(), 0);
    UNIT_ASSERT_VALUES_EQUAL(requestMonItem.GeneratedSubrequests->Val(), 0);
    UNIT_ASSERT_VALUES_EQUAL(requestMonItem.GeneratedSubrequestBytes->Val(), 0);

    TString buffer = TString::Uninitialized(blobId.BlobSize());
    for (char &ch : buffer) {
        ch = 'a';
    }
    TVector<TBlobTestSet::TBlob> blobs {
        TBlobTestSet::TBlob(blobId, buffer)
    };

    TBatchedVec<TEvBlobStorage::TEvPut::TPtr> batched;
    testState.CreatePutRequests(blobs, std::back_inserter(batched), tactic, handleClass);
    runtime.Register(env.CreatePutRequestActor(batched, tactic, handleClass).release());

    TMap<TPartLocation, NKikimrProto::EReplyStatus> specialStatuses;
    for (ui64 part = 1; part <= env.Info->Type.TotalPartCount(); ++part) {
        TLogoBlobID partBlobId(blobId, part);
        TPartLocation id = testState.PrimaryVDiskForBlobPart(partBlobId);
        specialStatuses[id] = NKikimrProto::OK;
    }

    TGroupMock &groupMock = testState.GetGroupMock();
    groupMock.SetSpecialStatuses(specialStatuses);

    testState.HandleVMultiPutsWithMock(env.Info->Type.TotalPartCount());

    TMap<TLogoBlobID, NKikimrProto::EReplyStatus> expectedStatus;
    expectedStatus[blobId] = NKikimrProto::OK;
    testState.ReceivePutResults(expectedStatus.size(), expectedStatus);

    UNIT_ASSERT_VALUES_EQUAL(requestMonItem.RequestBytes->Val(), 254);
    UNIT_ASSERT_VALUES_EQUAL(requestMonItem.GeneratedSubrequests->Val(), 6);
    UNIT_ASSERT_VALUES_EQUAL(requestMonItem.GeneratedSubrequestBytes->Val(), 64 * 6);
}


}


} // NDSProxyPatchTest

} // NKikimr
