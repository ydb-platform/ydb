#include "transport_chaos_injector.h"

#include "storage_transport_mock.h"

#include <ydb/core/nbs/cloud/storage/core/libs/common/error_utils.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NYdb::NBS::NBlockStore::NStorage::NTransport {

using namespace NKikimrBlobStorage::NDDisk;

namespace {

////////////////////////////////////////////////////////////////////////////////

THostConnection MakeConnection(ui32 nodeId)
{
    return {
        .ConnectionType = THostConnection::EConnectionType::DDisk,
        .DDiskId = {nodeId, 1, 1},
    };
}

TDDiskId MakePersistentBufferId(ui32 nodeId)
{
    TDDiskId id;
    id.SetNodeId(nodeId);
    id.SetPDiskId(1);
    id.SetDDiskSlotId(1);
    return id;
}

// Replies to an indirect write in two parts, as a slow coordinator does.
class TTransportWithPartialReplies final: public TStorageTransportMock
{
public:
    void WriteToManyPBuffers(
        const THostConnection& connection,
        const NKikimr::NDDisk::TBlockSelector& selector,
        const ui64 lsn,
        const NKikimr::NDDisk::TWriteInstruction instruction,
        TVector<NKikimrBlobStorage::NDDisk::TDDiskId> persistentBufferIds,
        TDuration replyTimeout,
        const TGuardedSgList& data,
        const TBlockChecksums& checksums,
        std::shared_ptr<NWilson::TSpan> span,
        TWriteToManyPBuffersCallback callback) override
    {
        Y_UNUSED(connection, selector, lsn, instruction, replyTimeout);
        Y_UNUSED(data, checksums);
        Y_ABORT_UNLESS(persistentBufferIds.size() > 1);

        TEvWriteToManyPersistentBuffersResult first;
        TEvWriteToManyPersistentBuffersResult rest;
        for (size_t i = 0; i < persistentBufferIds.size(); ++i) {
            auto& result = *(i == 0 ? first : rest).AddResult();
            result.MutableResult()->SetStatus(TReplyStatus::OK);
            *result.MutablePersistentBufferId() = persistentBufferIds[i];
        }
        callback(first, span);
        callback(rest, span);
    }
};

void AssertUndelivered(const auto& result)
{
    UNIT_ASSERT(result.GetStatus() == TReplyStatus::ERROR);
    UNIT_ASSERT_STRINGS_EQUAL(UndeliveryErrorMessage, result.GetErrorReason());
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TTransportChaosInjectorTest)
{
    Y_UNIT_TEST(ShouldDelegateRequestsToEnabledNodes)
    {
        auto underlying = std::make_shared<TStorageTransportMock>();
        underlying->WriteToDDiskStatus = TReplyStatus::OUTDATED;
        auto injector = CreateTransportChaosInjector(std::move(underlying));

        const auto result = injector->WriteToDDisk(
            MakeConnection(42),
            {},
            NKikimr::NDDisk::TWriteInstruction(0),
            {},
            /*checksums=*/{},
            nullptr);

        UNIT_ASSERT(
            result.GetValueSync().GetStatus() == TReplyStatus::OUTDATED);
    }

    Y_UNIT_TEST(ShouldReturnUndeliveredForDisabledNodes)
    {
        auto injector = CreateTransportChaosInjector(
            std::make_shared<TStorageTransportMock>());
        injector->DisableNode(42);
        UNIT_ASSERT(injector->IsNodeDisabled(42));

        const auto connection = MakeConnection(42);
        AssertUndelivered(
            injector->Connect(connection).ConnectFuture.GetValueSync());
        AssertUndelivered(
            injector->ReadFromDDisk(connection, {}, {}, {}, nullptr)
                .GetValueSync());
        AssertUndelivered(injector
                              ->WriteToDDisk(
                                  connection,
                                  {},
                                  NKikimr::NDDisk::TWriteInstruction(0),
                                  {},
                                  /*checksums=*/{},
                                  nullptr)
                              .GetValueSync());
        AssertUndelivered(
            injector->DeleteTabletChunks(connection).GetValueSync());
    }

    Y_UNIT_TEST(ShouldDelegateAgainAfterNodeIsEnabled)
    {
        auto injector = CreateTransportChaosInjector(
            std::make_shared<TStorageTransportMock>());
        injector->DisableNode(42);
        injector->EnableNode(42);
        UNIT_ASSERT(!injector->IsNodeDisabled(42));

        const auto result = injector->WriteToDDisk(
            MakeConnection(42),
            {},
            NKikimr::NDDisk::TWriteInstruction(0),
            {},
            /*checksums=*/{},
            nullptr);

        UNIT_ASSERT(result.GetValueSync().GetStatus() == TReplyStatus::OK);
    }

    Y_UNIT_TEST(ShouldReplaceRepliesFromDisabledPersistentBufferNodes)
    {
        auto underlying = std::make_shared<TStorageTransportMock>();
        auto injector = CreateTransportChaosInjector(underlying);
        injector->DisableNode(43);

        const TVector<TDDiskId> persistentBufferIds = {
            MakePersistentBufferId(42),
            MakePersistentBufferId(43),
            MakePersistentBufferId(44),
        };

        ui32 callbackCount = 0;
        IStorageTransport::TEvWriteToManyPersistentBuffersResult response;
        injector->WriteToManyPBuffers(
            MakeConnection(42),
            {},
            1,
            NKikimr::NDDisk::TWriteInstruction(0),
            persistentBufferIds,
            TDuration::Seconds(1),
            {},
            /*checksums=*/{},
            nullptr,
            [&callbackCount, &response](const auto& result, auto)
            {
                ++callbackCount;
                response = result;
            });

        UNIT_ASSERT_VALUES_EQUAL(1, callbackCount);
        UNIT_ASSERT_VALUES_EQUAL(
            persistentBufferIds.size(),
            underlying->LastWriteToManyPBuffersDiskIds.size());
        for (size_t i = 0; i < persistentBufferIds.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(
                persistentBufferIds[i].GetNodeId(),
                underlying->LastWriteToManyPBuffersDiskIds[i].GetNodeId());
        }

        UNIT_ASSERT_VALUES_EQUAL(3, response.ResultSize());
        UNIT_ASSERT(
            response.GetResult(0).GetResult().GetStatus() == TReplyStatus::OK);
        AssertUndelivered(response.GetResult(1).GetResult());
        UNIT_ASSERT(
            response.GetResult(2).GetResult().GetStatus() == TReplyStatus::OK);
    }

    Y_UNIT_TEST(ShouldDeliverDirectWriteAndLoseItsReply)
    {
        auto underlying = std::make_shared<TStorageTransportMock>();
        auto injector = CreateTransportChaosInjector(underlying);
        injector->LoseWriteRepliesFromNode(42);
        UNIT_ASSERT(injector->AreWriteRepliesLost(42));
        UNIT_ASSERT(!injector->IsNodeDisabled(42));

        const TBlockChecksums checksums = {7};
        const auto result = injector->WriteToPBuffer(
            MakeConnection(42),
            {},
            1,
            NKikimr::NDDisk::TWriteInstruction(0),
            {},
            checksums,
            nullptr);

        // The underlying transport got the write, the caller got an error.
        UNIT_ASSERT_VALUES_EQUAL(checksums, underlying->LastWriteChecksums);
        AssertUndelivered(result.GetValueSync());
    }

    Y_UNIT_TEST(ShouldDeliverIndirectWriteAndLoseCoordinatorReply)
    {
        auto underlying = std::make_shared<TStorageTransportMock>();
        auto injector = CreateTransportChaosInjector(underlying);
        injector->LoseWriteRepliesFromNode(42);

        const TVector<TDDiskId> persistentBufferIds = {
            MakePersistentBufferId(42),
            MakePersistentBufferId(43),
            MakePersistentBufferId(44),
        };

        ui32 callbackCount = 0;
        IStorageTransport::TEvWriteToManyPersistentBuffersResult response;
        injector->WriteToManyPBuffers(
            MakeConnection(42),
            {},
            1,
            NKikimr::NDDisk::TWriteInstruction(0),
            persistentBufferIds,
            TDuration::Seconds(1),
            {},
            /*checksums=*/{},
            nullptr,
            [&callbackCount, &response](const auto& result, auto)
            {
                ++callbackCount;
                response = result;
            });

        // The coordinator got the request for every PBuffer. The caller sees
        // the coordinator as undelivered and the other disks as failed through
        // it.
        UNIT_ASSERT_VALUES_EQUAL(1, callbackCount);
        UNIT_ASSERT_VALUES_EQUAL(
            persistentBufferIds.size(),
            underlying->LastWriteToManyPBuffersDiskIds.size());
        UNIT_ASSERT_VALUES_EQUAL(3, response.ResultSize());
        AssertUndelivered(response.GetResult(0).GetResult());
        for (size_t i = 1; i < response.ResultSize(); ++i) {
            const auto& result = response.GetResult(i).GetResult();
            UNIT_ASSERT(result.GetStatus() == TReplyStatus::ERROR);
            UNIT_ASSERT_STRINGS_EQUAL(
                CoordinatorFailedErrorMessage,
                result.GetErrorReason());
        }
    }

    Y_UNIT_TEST(ShouldReportLostCoordinatorReplyOnce)
    {
        auto injector = CreateTransportChaosInjector(
            std::make_shared<TTransportWithPartialReplies>());
        injector->LoseWriteRepliesFromNode(42);

        ui32 callbackCount = 0;
        IStorageTransport::TEvWriteToManyPersistentBuffersResult response;
        injector->WriteToManyPBuffers(
            MakeConnection(42),
            {},
            1,
            NKikimr::NDDisk::TWriteInstruction(0),
            {
                MakePersistentBufferId(42),
                MakePersistentBufferId(43),
                MakePersistentBufferId(44),
            },
            TDuration::Seconds(1),
            {},
            /*checksums=*/{},
            nullptr,
            [&callbackCount, &response](const auto& result, auto)
            {
                ++callbackCount;
                response = result;
            });

        // Two partial replies of the coordinator make one undelivery.
        UNIT_ASSERT_VALUES_EQUAL(1, callbackCount);
        UNIT_ASSERT_VALUES_EQUAL(3, response.ResultSize());
    }

    Y_UNIT_TEST(ShouldLoseRepliesFromTargetNodesOfIndirectWrite)
    {
        auto underlying = std::make_shared<TStorageTransportMock>();
        auto injector = CreateTransportChaosInjector(underlying);
        injector->LoseWriteRepliesFromNode(43);

        const TVector<TDDiskId> persistentBufferIds = {
            MakePersistentBufferId(42),
            MakePersistentBufferId(43),
            MakePersistentBufferId(44),
        };

        IStorageTransport::TEvWriteToManyPersistentBuffersResult response;
        injector->WriteToManyPBuffers(
            MakeConnection(42),
            {},
            1,
            NKikimr::NDDisk::TWriteInstruction(0),
            persistentBufferIds,
            TDuration::Seconds(1),
            {},
            /*checksums=*/{},
            nullptr,
            [&response](const auto& result, auto) { response = result; });

        UNIT_ASSERT_VALUES_EQUAL(3, response.ResultSize());
        UNIT_ASSERT(
            response.GetResult(0).GetResult().GetStatus() == TReplyStatus::OK);
        AssertUndelivered(response.GetResult(1).GetResult());
        UNIT_ASSERT(
            response.GetResult(2).GetResult().GetStatus() == TReplyStatus::OK);
    }

    Y_UNIT_TEST(ShouldKeepOneChaosModePerNode)
    {
        auto injector = CreateTransportChaosInjector(
            std::make_shared<TStorageTransportMock>());

        injector->LoseWriteRepliesFromNode(42);
        injector->DisableNode(42);
        UNIT_ASSERT(injector->IsNodeDisabled(42));
        UNIT_ASSERT(!injector->AreWriteRepliesLost(42));

        injector->LoseWriteRepliesFromNode(42);
        UNIT_ASSERT(!injector->IsNodeDisabled(42));
        UNIT_ASSERT(injector->AreWriteRepliesLost(42));

        injector->EnableNode(42);
        UNIT_ASSERT(!injector->IsNodeDisabled(42));
        UNIT_ASSERT(!injector->AreWriteRepliesLost(42));
    }

    Y_UNIT_TEST(ShouldListAndClearArmedFaultRules)
    {
        auto injector = CreateTransportChaosInjector(
            std::make_shared<TStorageTransportMock>());

        TFaultRule first;
        first.RemainingHits = 2;
        first.Reason = "first fault";
        TFaultRule second;
        second.RemainingHits = 5;
        second.Reason = "second fault";
        injector->ArmFaultRule(first);
        injector->ArmFaultRule(second);

        const auto rules = injector->GetFaultRules();
        UNIT_ASSERT_VALUES_EQUAL(2, rules.size());
        UNIT_ASSERT_VALUES_EQUAL(2, rules[0].RemainingHits);
        UNIT_ASSERT_VALUES_EQUAL(0, rules[0].Hits);
        UNIT_ASSERT_STRINGS_EQUAL("first fault", rules[0].Reason);
        UNIT_ASSERT_VALUES_EQUAL(5, rules[1].RemainingHits);
        UNIT_ASSERT_VALUES_EQUAL(0, rules[1].Hits);
        UNIT_ASSERT_STRINGS_EQUAL("second fault", rules[1].Reason);

        const auto result = injector->WriteToDDisk(
            MakeConnection(42),
            {},
            NKikimr::NDDisk::TWriteInstruction(0),
            {},
            /*checksums=*/{},
            nullptr);
        UNIT_ASSERT(result.GetValueSync().GetStatus() == TReplyStatus::OK);

        injector->ClearFaultRules();
        UNIT_ASSERT(injector->GetFaultRules().empty());
    }
}

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NBlockStore::NStorage::NTransport
