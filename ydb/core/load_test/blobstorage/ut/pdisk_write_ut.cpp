#include <ydb/core/blobstorage/pdisk/mock/pdisk_mock.h>
#include <ydb/core/load_test/service_actor.h>
#include <ydb/core/util/actorsys_test/testactorsys.h>

#include <library/cpp/protobuf/util/pb_io.h>
#include <library/cpp/testing/unittest/registar.h>
#include <util/generic/scope.h>

using namespace NKikimr;
using namespace NActors;

Y_UNIT_TEST_SUITE(PDiskWriteLoadTest) {
    Y_UNIT_TEST(SingleSlotWritesWholeChunk) {
        TTestActorSystem runtime(1);
        const auto timeProvider = TAppData::TimeProvider;
        TAppData::TimeProvider = TTestActorSystem::CreateTimeProvider();
        Y_DEFER {
            runtime.Stop();
            TAppData::TimeProvider = timeProvider;
        };
        runtime.Start();

        constexpr ui32 nodeId = 1;
        auto state = MakeIntrusive<TPDiskMockState>(nodeId, 99u, 12345ULL, 1ULL << 30, 1u << 20);
        const auto pdisk = runtime.Register(CreatePDiskMockActor(state), nodeId);
        runtime.RegisterService(MakeBlobStoragePDiskID(nodeId, 99), pdisk);

        const TString configText(R"(
            PDiskId: 99
            PDiskGuid: 12345
            VDiskId: {GroupID: 1 GroupGeneration: 1 Ring: 0 Domain: 0 VDisk: 0}
            Chunks: { Slots: 1 Weight: 1 }
            DurationSeconds: 1
            DelayBeforeMeasurementsSeconds: 0
            InFlightWrites: 1
            LogMode: LOG_NONE
            IsWardenlessTest: true
        )");
        TStringInput config(configText);
        const auto cmd = ParseFromTextFormat<TEvLoadTestRequest::TPDiskWriteLoad>(config);
        const auto parent = runtime.AllocateEdgeActor(nodeId, __FILE__, __LINE__);
        const auto load = runtime.Register(CreatePDiskWriterLoadTest(cmd, parent,
            MakeIntrusive<::NMonitoring::TDynamicCounters>(), 0, 42), nodeId);

        const auto deadline = runtime.GetClock() + TDuration::Seconds(1);
        bool written = false;
        runtime.Sim([&] { return !written && runtime.GetClock() < deadline; }, [&](IEventHandle& event) {
            if (event.Recipient == load && event.GetTypeRewrite() == NPDisk::TEvChunkWriteResult::EventType) {
                const auto* result = event.Get<NPDisk::TEvChunkWriteResult>();
                UNIT_ASSERT_VALUES_EQUAL_C(result->Status, NKikimrProto::OK, result->ErrorReason);
                const TIntervalSet<i64> wholeChunk(0, state->GetChunkSize());
                UNIT_ASSERT(wholeChunk.IsSubsetOf(state->GetWrittenAreas(result->ChunkIdx)));
                written = true;
            }
        });
        UNIT_ASSERT(written);
    }
}
