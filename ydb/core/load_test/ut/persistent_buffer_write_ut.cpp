#include <ydb/core/base/appdata.h>
#include <ydb/core/base/blobstorage.h>
#include <ydb/core/blobstorage/ddisk/ddisk.h>
#include <ydb/core/load_test/service_actor.h>
#include <ydb/core/util/actorsys_test/testactorsys.h>

#include <library/cpp/testing/unittest/registar.h>
#include <util/generic/scope.h>

namespace NKikimr {

Y_UNIT_TEST_SUITE(PersistentBufferWriteLoad) {
    Y_UNIT_TEST(FinishedPageContainsWriteStatistics) {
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

        TEvLoadTestRequest::TPersistentBufferWriteLoad cmd;
        cmd.SetDurationSeconds(60);
        cmd.SetDelayBeforeMeasurementsSeconds(0);
        cmd.SetInFlightWrites(1);
        cmd.SetMeasureType(TEvLoadTestRequest::TPersistentBufferWriteLoad::WRITE);
        auto* id = cmd.MutableDDiskId();
        id->SetNodeId(1);
        id->SetPDiskId(1);
        id->SetDDiskSlotId(1);
        auto* info = cmd.AddWriteInfos();
        info->SetSize(4096);
        info->SetWeight(1);
        const auto load = runtime.Register(CreatePersistentBufferWriterLoadTest(cmd, parent,
            MakeIntrusive<::NMonitoring::TDynamicCounters>(), 0, 77, false), 1);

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

        // Stop admitting new work while the only write is still in flight.
        const auto write = runtime.WaitForEdgeActorEvent<NDDisk::TEvWritePersistentBuffer>(buffer, false);
        runtime.Send(new IEventHandle(load, parent, new TEvents::TEvPoisonPill()), 1);
        runtime.Send(new IEventHandle(load, buffer,
            new NDDisk::TEvWritePersistentBufferResult(TStatus::OK), 0, write->Cookie), 1);
        reply.operator()<NDDisk::TEvErasePersistentBuffer>(new NDDisk::TEvErasePersistentBufferResult(TStatus::OK));
        reply.operator()<NDDisk::TEvDisconnect>(new NDDisk::TEvDisconnectResult(TStatus::OK));

        const auto finished = runtime.WaitForEdgeActorEvent<TEvLoad::TEvLoadTestFinished>(parent);
        UNIT_ASSERT_VALUES_EQUAL(finished->Get()->ErrorReason, "OK");
        const auto& page = finished->Get()->LastHtmlPage;
        UNIT_ASSERT_STRING_CONTAINS(page, "Bytes processed</td><td>4096");
        UNIT_ASSERT_STRING_CONTAINS(page, "TEvWritePersistentBufferResult msgs received, OK</td><td>1");
        UNIT_ASSERT_STRING_CONTAINS(page, "Average speed since start, MB/s");
        UNIT_ASSERT_STRING_CONTAINS(page, "percentile# 0.990 since start, ms");
    }
}

} // namespace NKikimr
