#include <ydb/core/blobstorage/pdisk/mock/pdisk_mock.h>
#include <ydb/core/load_test/service_actor.h>
#include <ydb/core/util/actorsys_test/testactorsys.h>

#include <library/cpp/protobuf/util/pb_io.h>
#include <library/cpp/testing/unittest/registar.h>
#include <util/generic/scope.h>

using namespace NKikimr;
using namespace NActors;

Y_UNIT_TEST_SUITE(PDiskWriteLoadResult) {
    using TCommand = TEvLoadTestRequest;
    using namespace NPDisk;

    void CheckResult(TCommand::ELogMode mode, ui32 failedEvent = 0, ui32 delayedEvent = 0) {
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
            Chunks: { Slots: 2 Weight: 1 }
            DurationSeconds: 1
            DelayBeforeMeasurementsSeconds: 0
            InFlightWrites: 1
            IntervalMsMin: 20
            IntervalMsMax: 20
            IsWardenlessTest: true
        )");
        TStringInput config(configText);
        auto cmd = ParseFromTextFormat<TCommand::TPDiskWriteLoad>(config);
        cmd.SetLogMode(mode);
        if (mode == TCommand::LOG_PARALLEL) {
            cmd.SetInFlightWrites(2);
            cmd.SetIntervalMsMin(0);
            cmd.SetIntervalMsMax(0);
        }
        auto counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
        auto loadCounters = counters->GetSubgroup("tag", "42")->GetSubgroup("pdisk", "000000099");
        auto bytes = loadCounters->GetCounter("LoadActorBytesWritten", true);
        auto logs = loadCounters->GetCounter("LoadActorLogEntriesWritten", true);
        const auto parent = runtime.AllocateEdgeActor(nodeId, __FILE__, __LINE__);
        const auto load = runtime.Register(CreatePDiskWriterLoadTest(cmd, parent, counters, 0, 42), nodeId);

        ui32 outstandingWrites = 0;
        ui32 outstandingLogs = 0;
        ui64 confirmedBytes = 0;
        ui64 confirmedLogs = 0;
        bool injected = false;
        bool delayed = false;
        bool cleanup = false;
        bool finished = false;
        auto inject = [&](auto* msg) {
            msg->Status = NKikimrProto::ERROR;
            msg->ErrorReason = "mock rejected operation";
            injected = true;
        };
        runtime.FilterFunction = [&](ui32 node, std::unique_ptr<IEventHandle>& event) {
            const ui32 type = event->GetTypeRewrite();
            if (event->Recipient == load) {
                if (type == delayedEvent && !delayed) {
                    delayed = true;
                    runtime.Schedule(TDuration::MilliSeconds(10), event.release(), nullptr, node);
                    return false;
                }
                if (type == TEvChunkWriteResult::EventType) {
                    UNIT_ASSERT(outstandingWrites > 0);
                    --outstandingWrites;
                    auto* msg = event->Get<TEvChunkWriteResult>();
                    if (type == failedEvent) {
                        inject(msg);
                    } else {
                        UNIT_ASSERT_VALUES_EQUAL(msg->Status, NKikimrProto::OK);
                        confirmedBytes += state->GetChunkSize() / 2;
                    }
                } else if (type == TEvLogResult::EventType) {
                    auto* msg = event->Get<TEvLogResult>();
                    UNIT_ASSERT(outstandingLogs >= msg->Results.size());
                    outstandingLogs -= msg->Results.size();
                    if (type == failedEvent) {
                        inject(msg);
                    } else {
                        UNIT_ASSERT_VALUES_EQUAL(msg->Status, NKikimrProto::OK);
                        confirmedLogs += msg->Results.size();
                    }
                } else if (type == TEvHarakiriResult::EventType && type == failedEvent) {
                    inject(event->Get<TEvHarakiriResult>());
                } else if (type == TEvChunkReserveResult::EventType && type == failedEvent) {
                    inject(event->Get<TEvChunkReserveResult>());
                }
            } else if (event->Sender == load && type == TEvChunkWrite::EventType) {
                ++outstandingWrites;
            } else if (event->Sender == load && type == TEvLog::EventType) {
                ++outstandingLogs;
            } else if (event->Sender == load && type == TEvHarakiri::EventType) {
                UNIT_ASSERT_VALUES_EQUAL(outstandingWrites, 0);
                UNIT_ASSERT_VALUES_EQUAL(outstandingLogs, 0);
                UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(*bytes), confirmedBytes);
                UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(*logs), confirmedLogs);
                cleanup = true;
                // The cleanup reply is controlled separately from data and log writes.
                runtime.Send(new IEventHandle(load, pdisk,
                    new TEvHarakiriResult(NKikimrProto::OK, 0, {})), node);
                return false;
            } else if (event->Recipient == parent && type == TEvLoad::TEvLoadTestFinished::EventType) {
                const auto* msg = event->Get<TEvLoad::TEvLoadTestFinished>();
                if (failedEvent) {
                    UNIT_ASSERT(!msg->Report);
                    UNIT_ASSERT_STRING_CONTAINS(msg->ErrorReason, "mock rejected operation");
                } else {
                    UNIT_ASSERT_C(msg->Report, msg->ErrorReason);
                    UNIT_ASSERT(confirmedBytes > 0 && confirmedLogs > 0);
                }
                finished = true;
                return false;
            }
            return true;
        };

        const auto deadline = runtime.GetClock() + TDuration::Seconds(2);
        runtime.Sim([&] { return !finished && runtime.GetClock() < deadline; });
        runtime.FilterFunction = {};
        UNIT_ASSERT_VALUES_EQUAL(injected, failedEvent != 0);
        UNIT_ASSERT_VALUES_EQUAL(delayed, delayedEvent != 0);
        UNIT_ASSERT(cleanup && finished);
        if (mode == TCommand::LOG_SEQUENTIAL && failedEvent == TEvChunkWriteResult::EventType) {
            UNIT_ASSERT_VALUES_EQUAL(confirmedLogs, 0);
        }
    }

    Y_UNIT_TEST(SequentialSuccess) { CheckResult(TCommand::LOG_SEQUENTIAL); }
    Y_UNIT_TEST(ReserveFailure) { CheckResult(TCommand::LOG_NONE, TEvChunkReserveResult::EventType); }
    Y_UNIT_TEST(DataFailureWithoutLog) { CheckResult(TCommand::LOG_NONE, TEvChunkWriteResult::EventType); }
    Y_UNIT_TEST(DataFailureBeforeSequentialLog) { CheckResult(TCommand::LOG_SEQUENTIAL, TEvChunkWriteResult::EventType); }
    Y_UNIT_TEST(SequentialLogFailure) { CheckResult(TCommand::LOG_SEQUENTIAL, TEvLogResult::EventType); }
    Y_UNIT_TEST(ParallelDataFailureBeforeLogReply) {
        CheckResult(TCommand::LOG_PARALLEL, TEvChunkWriteResult::EventType, TEvLogResult::EventType);
    }
    Y_UNIT_TEST(ParallelLogFailureBeforeDataReply) {
        CheckResult(TCommand::LOG_PARALLEL, TEvLogResult::EventType, TEvChunkWriteResult::EventType);
    }
    Y_UNIT_TEST(CleanupFailure) { CheckResult(TCommand::LOG_SEQUENTIAL, TEvHarakiriResult::EventType); }
}
