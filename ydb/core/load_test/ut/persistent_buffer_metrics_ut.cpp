#include <ydb/core/base/appdata.h>
#include <ydb/core/base/blobstorage.h>
#include <ydb/core/blobstorage/ddisk/ddisk.h>
#include <ydb/core/load_test/service_actor.h>
#include <ydb/core/util/actorsys_test/testactorsys.h>

#include <library/cpp/testing/unittest/registar.h>
#include <util/generic/scope.h>

namespace NKikimr {

Y_UNIT_TEST_SUITE(PersistentBufferMetrics) {
    using TLoad = TEvLoadTestRequest::TPersistentBufferWriteLoad;

    void CheckMetrics(TLoad::EMeasureType mode, bool mixed) {
        using TStatus = NKikimrBlobStorage::NDDisk::TReplyStatus;
        TTestActorSystem runtime{1};
        auto oldTimeProvider = TAppData::TimeProvider;
        TAppData::TimeProvider = TTestActorSystem::CreateTimeProvider();
        Y_DEFER { TAppData::TimeProvider = std::move(oldTimeProvider); };
        runtime.Start();
        Y_DEFER { runtime.Stop(); };

        const auto parent = runtime.AllocateEdgeActor(1, __FILE__, __LINE__);
        const auto buffer = runtime.AllocateEdgeActor(1, __FILE__, __LINE__);
        runtime.RegisterService(MakeBlobStoragePersistentBufferId(1, 1, 1), buffer);

        TLoad cmd;
        cmd.SetDurationSeconds(60);
        cmd.SetDelayBeforeMeasurementsSeconds(0);
        cmd.SetInFlightWrites(1);
        cmd.SetMeasureType(mode);
        cmd.SetReadRatio(mode == TLoad::READ ? 100 : 0);
        cmd.SetEraseRatio(mode == TLoad::ERASE ? 100 : 0);
        auto* id = cmd.MutableDDiskId();
        id->SetNodeId(1);
        id->SetPDiskId(1);
        id->SetDDiskSlotId(1);
        auto* info = cmd.AddWriteInfos();
        info->SetSize(4096);
        info->SetWeight(1);
        auto counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
        const auto load = runtime.Register(CreatePersistentBufferWriterLoadTest(cmd, parent,
            counters, 0, 77, false), 1);

        auto reply = [&]<typename TRequest>(auto* result) {
            const auto request = runtime.WaitForEdgeActorEvent<TRequest>(buffer, false);
            runtime.Send(new IEventHandle(load, buffer, result, 0, request->Cookie), 1);
        };
        reply.operator()<NDDisk::TEvConnect>(new NDDisk::TEvConnectResult(
            TStatus::OK, std::nullopt, 1, NDDisk::TConnectionToken(1, 1)));
        reply.operator()<NDDisk::TEvGetPersistentBufferRegistrationToken>(
            new NDDisk::TEvGetPersistentBufferRegistrationTokenResult(TStatus::OK));
        reply.operator()<NDDisk::TEvRegisterPersistentBuffer>(new NDDisk::TEvRegisterPersistentBufferResult(TStatus::OK));
        reply.operator()<NDDisk::TEvListPersistentBuffer>(new NDDisk::TEvListPersistentBufferResult(TStatus::OK));

        auto write = [&] {
            reply.operator()<NDDisk::TEvWritePersistentBuffer>(
                new NDDisk::TEvWritePersistentBufferResult(TStatus::OK, std::nullopt, 0.25));
        };
        if (mode == TLoad::ERASE) {
            // The first write reaches the fill threshold. Subsequent writes trigger erases.
            write();
        }
        auto complete = [&]<typename TRequest, typename TResult>(bool last) {
            const auto request = runtime.WaitForEdgeActorEvent<TRequest>(buffer, false);
            if (last) {
                runtime.Send(new IEventHandle(load, parent, new TEvents::TEvPoisonPill()), 1);
            }
            const bool ok = last && mixed;
            runtime.Schedule(TDuration::MilliSeconds(ok ? 1 : 10),
                new IEventHandle(load, buffer, new TResult(ok ? TStatus::OK : TStatus::ERROR),
                    0, request->Cookie), nullptr, 1);
        };
        for (bool last : {false, true}) {
            if (mode == TLoad::READ) {
                write();
                complete.operator()<NDDisk::TEvReadPersistentBuffer, NDDisk::TEvReadPersistentBufferResult>(last);
            } else if (mode == TLoad::ERASE) {
                write();
                complete.operator()<NDDisk::TEvErasePersistentBuffer, NDDisk::TEvErasePersistentBufferResult>(last);
            } else {
                complete.operator()<NDDisk::TEvWritePersistentBuffer, NDDisk::TEvWritePersistentBufferResult>(last);
            }
        }

        if (mode != TLoad::WRITE || mixed) {
            reply.operator()<NDDisk::TEvErasePersistentBuffer>(new NDDisk::TEvErasePersistentBufferResult(TStatus::OK));
        }
        const auto disconnect = runtime.WaitForEdgeActorEvent<NDDisk::TEvDisconnect>(buffer, false);
        const auto bytes = counters->GetSubgroup("tag", "77")->GetSubgroup("ddisk", "1:1:1")
            ->GetCounter("LoadActorBytesWritten", true);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(*bytes), mixed ? 4096 : 0);

        // Let the monitoring tick sample the completed requests before actor teardown.
        runtime.Schedule(TDuration::Seconds(1), new IEventHandle(load, buffer,
            new NDDisk::TEvDisconnectResult(TStatus::OK), 0, disconnect->Cookie), nullptr, 1);
        const auto finished = runtime.WaitForEdgeActorEvent<TEvLoad::TEvLoadTestFinished>(parent);
        UNIT_ASSERT_VALUES_EQUAL(finished->Get()->ErrorReason, "persistent buffer load completed with errors");
        const auto& report = finished->Get()->Report;
        UNIT_ASSERT(report);
        UNIT_ASSERT_VALUES_EQUAL(report->RwSpeedBps.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(report->RwSpeedBps.front(), mixed ? 4096 : 0);
        UNIT_ASSERT_VALUES_EQUAL(report->LatencyUs.GetPercentile(1.0), mixed ? 1000 : 0);
    }

    Y_UNIT_TEST(RefusedRequestsDoNotContributeToMetrics) {
        for (auto mode : {TLoad::WRITE, TLoad::READ, TLoad::ERASE}) {
            CheckMetrics(mode, false);
            CheckMetrics(mode, true);
        }
    }
}

} // namespace NKikimr
