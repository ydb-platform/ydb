#include <ydb/core/mon_alloc/stats.h>
#include <ydb/core/testlib/basics/runtime.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>
#include <ydb/core/tx/schemeshard/ut_helpers/ut_backup_restore_common.h>
#include <ydb/core/wrappers/ut_helpers/s3_mock.h>
#include <ydb/library/aws_init/aws.h>
#include <ydb/public/api/protos/ydb_export.pb.h>

#include <library/cpp/testing/common/network.h>
#include <library/cpp/testing/gbenchmark/benchmark.h>

#include <util/generic/scope.h>
#include <util/system/hp_timer.h>

#ifdef COUNT_EXPORT_ITEM_ALLOCATIONS
static thread_local ui64 ItemSizedAllocations = 0;

extern "C" void* __real__Znwm(size_t size);
extern "C" void* __wrap__Znwm(size_t size) {
    if (size == sizeof(Ydb::Export::ExportToS3Settings::Item)) {
        ++ItemSizedAllocations;
    }
    return __real__Znwm(size);
}
#endif

namespace {

using namespace NSchemeShardUT_Private;
using NKikimr::NWrappers::NTestHelpers::TS3Mock;

void ExportTopicUploaders(benchmark::State& state) {
    const size_t topics = state.range(0);
    if (!NKikimr::TAllocState::Get().AllocatedMemory) {
        state.SkipWithError("The allocator does not report live bytes");
        return;
    }
    NKikimr::InitAwsAPI();
    Y_DEFER { NKikimr::ShutdownAwsAPI(); };
    const auto port = NTesting::GetFreePort();
    TS3Mock s3{TS3Mock::TSettings(port)};
    Y_ENSURE(s3.Start());

    for (auto _ : state) {
        NActors::TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().SchemeShardLogPriority(NActors::NLog::PRI_WARN));
        TVector<TString> items;
        ui64 txId = 100;
        for (size_t i = 0; i < topics; ++i) {
            const NDescUT::TSimpleTopic topic(1000 + i); // Equal-length paths at every size.
            TestCreatePQGroup(runtime, ++txId, "/MyRoot", topic.GetPrivateProto().DebugString());
            env.TestWaitNotification(runtime, txId);
            items.push_back(topic.GetExportRequestItem());
        }

        size_t registered = 0;
        i64 initialBytes = 0;
        THPTimer timer;
#ifdef COUNT_EXPORT_ITEM_ALLOCATIONS
        ui64 initialAllocations = 0;
#endif
        // The single-threaded runtime registers the entire batch in one SchemeShard
        // transaction. Measure from dispatch of that event through the last registration.
        auto dispatch = runtime.AddObserver([&](NActors::IEventHandle::TPtr&) {
            Y_ENSURE(registered == 0 || registered == topics, "Uploaders were registered across multiple events");
            if (!registered) {
                initialBytes = NKikimr::TAllocState::Get().AllocatedMemory;
#ifdef COUNT_EXPORT_ITEM_ALLOCATIONS
                initialAllocations = ItemSizedAllocations;
#endif
                timer.Reset();
            }
        });
        NActors::TTestActorRuntimeBase::TRegistrationObserver previous;
        previous = runtime.SetRegistrationObserverFunc([&](auto& rt, const auto& parent, const auto& actor) {
            previous(rt, parent, actor);
            if (rt.GetActorName(actor).Contains("::TSchemeUploader<") && ++registered == topics) {
                const double elapsed = timer.Passed();
                const i64 liveBytes = i64(NKikimr::TAllocState::Get().AllocatedMemory) - initialBytes;
#ifdef COUNT_EXPORT_ITEM_ALLOCATIONS
                state.counters["itemSizedAllocations"] = ItemSizedAllocations - initialAllocations;
#endif
                state.counters["liveBytes"] = liveBytes;
                state.counters["liveBytesPerTopic"] = double(liveBytes) / topics;
                state.SetIterationTime(elapsed);
            }
        });
        Y_DEFER { runtime.SetRegistrationObserverFunc(previous); };

        TestExport(runtime, ++txId, "/MyRoot", NDescUT::TExportRequest(port, items).GetRequest());
        env.TestWaitNotification(runtime, txId);
        TestGetExport(runtime, txId, "/MyRoot", Ydb::StatusIds::SUCCESS);
        Y_ENSURE(registered == topics);
    }
}

BENCHMARK(ExportTopicUploaders)->ArgName("topics")->RangeMultiplier(2)->Range(16, 128)
    ->Iterations(1)->UseManualTime();

} // namespace
