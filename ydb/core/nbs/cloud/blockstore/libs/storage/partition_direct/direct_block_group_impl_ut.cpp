#include "direct_block_group_impl.h"

#include "base_test_fixture.h"
#include "direct_block_group_test_fixture.h"
#include "partition_direct_service_mock.h"
#include "vchunk.h"

#include <ydb/core/nbs/cloud/blockstore/libs/common/constants.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/storage_transport/storage_transport_mock.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/storage_transport/testlib/ic_storage_transport_test_adapter.h>

#include <ydb/core/nbs/cloud/storage/core/libs/coroutine/executor.h>
#include <ydb/core/nbs/cloud/storage/core/libs/coroutine/executor_ut.h>

#include <ydb/core/base/appdata_fwd.h>
#include <ydb/core/testlib/actors/test_runtime.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/algorithm.h>

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

using namespace NKikimr;
using namespace NThreading;

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr auto WaitTimeout = TDuration::Seconds(10);

using EConnectionType = NTransport::THostConnection::EConnectionType;
using TStorageTransportMock = NTransport::TStorageTransportMock;
using TListPersistentBufferResult =
    TStorageTransportMock::TEvListPersistentBufferResult;
using TICStorageTransportTestAdapter =
    NTransport::NTestLib::TICStorageTransportTestAdapter;
using TDDiskId = NBsController::TDDiskId;

////////////////////////////////////////////////////////////////////////////////

// Holds replies routed through a different host until the PBuffer reconnects.
class TDelayedReplyTransport final: public TStorageTransportMock
{
public:
    TPromise<TEvSyncResult> Sync = NewPromise<TEvSyncResult>();
    std::function<void()> ReplyToWrite;

    TFuture<TEvSyncResult> SyncWithPBuffer(
        const NTransport::THostConnection&,
        const NTransport::THostConnection&,
        TVector<NKikimr::NDDisk::TBlockSelector>,
        TVector<TPBufferKey>,
        NWilson::TSpan*) override
    {
        return Sync.GetFuture();
    }

    void WriteToManyPBuffers(
        const NTransport::THostConnection&,
        const NKikimr::NDDisk::TBlockSelector&,
        ui64,
        NKikimr::NDDisk::TWriteInstruction,
        TVector<NKikimrBlobStorage::NDDisk::TDDiskId> ids,
        TDuration,
        const TGuardedSgList&,
        const TBlockChecksums&,
        std::shared_ptr<NWilson::TSpan>,
        TWriteToManyPBuffersCallback callback) override
    {
        UNIT_ASSERT_VALUES_EQUAL(2, ids.size());
        ReplyToWrite = [ids = std::move(ids), callback = std::move(callback)]
        {
            TEvWriteToManyPersistentBuffersResult result;
            auto* coordinator = result.AddResult();
            *coordinator->MutablePersistentBufferId() = ids.front();
            coordinator->MutableResult()->SetStatus(TReplyStatus::OK);
            auto* peer = result.AddResult();
            *peer->MutablePersistentBufferId() = ids.back();
            peer->MutableResult()->SetStatus(TReplyStatus::BROKEN);
            callback(result, nullptr);
        };
    }
};

class TSyncResultTransportMock final: public TStorageTransportMock
{
public:
    TEvSyncResult SyncResult;

    TFuture<TEvSyncResult> SyncWithPBuffer(
        const NTransport::THostConnection& pbufferConnection,
        const NTransport::THostConnection& ddiskConnection,
        TVector<NKikimr::NDDisk::TBlockSelector> selectors,
        TVector<TPBufferKey> pBufferKeys,
        NWilson::TSpan* span) override
    {
        Y_UNUSED(
            pbufferConnection,
            ddiskConnection,
            selectors,
            pBufferKeys,
            span);
        return MakeFuture(TEvSyncResult(SyncResult));
    }
};

TVector<TDDiskId> MakeDDiskIds(ui32 baseNodeId, ui32 count)
{
    TVector<TDDiskId> ids;
    ids.reserve(count);
    for (ui32 i = 0; i < count; ++i) {
        ids.emplace_back(baseNodeId + i, 1, i);
    }
    return ids;
}

size_t CountListRequests(
    const TStorageTransportMock& transport,
    const TDDiskId& pbufferId)
{
    return Count(transport.RequestedPBufferIds, pbufferId);
}

// A successful connect result that carries the token.
TStorageTransportMock::TEvConnectResult MakeConnectResultWithToken(
    const NKikimr::NDDisk::TConnectionToken& token)
{
    auto result = TStorageTransportMock::MakeConnectResult();
    token.Serialize(result.MutableConnectionToken());
    return result;
}

// The last listing request to the PBuffer was sent with the expected
// connection token.
void AssertLastListRequestToken(
    const TStorageTransportMock& transport,
    const TDDiskId& pbufferId,
    const NKikimr::NDDisk::TConnectionToken& expected)
{
    const auto* token = transport.LastListRequestTokens.FindPtr(pbufferId);
    UNIT_ASSERT(token);
    UNIT_ASSERT(*token);
    UNIT_ASSERT_VALUES_EQUAL(expected.Low, (*token)->Low);
    UNIT_ASSERT_VALUES_EQUAL(expected.High, (*token)->High);
}

TGuardedSgList MakeSgList(TString& buffer)
{
    return TGuardedSgList(TSgList{TBlockDataRef{buffer.data(), buffer.size()}});
}

// Unwraps a future-of-future for single-thread rests on TransportMock.
template <typename T>
T GetResponse(const TFuture<TFuture<T>>& outer, TDuration timeout = WaitTimeout)
{
    return outer.GetValue(timeout).GetValue(timeout);
}

// Resolves pending connect promises in the half-open range [from, to)
void ResolveConnects(
    TVector<TStorageTransportMock::TConnectPromise>& promises,
    size_t from,
    size_t to)
{
    for (size_t i = from; i < to; ++i) {
        promises[i].SetValue(TStorageTransportMock::MakeConnectResult());
    }
}

// Creates and starts a vchunk of the given index on a running dbg.
std::shared_ptr<TVChunk> StartVChunk(
    NActors::TActorSystem* actorSystem,
    ITraceService* traceService,
    const TDiskDescription& diskDescription,
    const std::shared_ptr<TDirectBlockGroup>& dbg,
    TPartitionDirectServiceMock& service,
    ui32 vChunkIndex,
    bool touched = false)
{
    auto vchunk = std::make_shared<TVChunk>(
        actorSystem,
        traceService,
        &service,
        diskDescription,
        TVChunkConfig::MakeDefault(
            vChunkIndex,
            DirectBlockGroupHostCount,
            DefaultPrimaryCount),
        touched,
        TDirtyMapStateProto{},
        dbg,
        1000,   // syncRequestsBatchSize
        DefaultBlockSize,
        DefaultVChunkSize);
    vchunk->Start();
    return vchunk;
}

NWilson::TTraceId CreateTraceId()
{
    return NWilson::TTraceId::NewTraceId(
        NWilson::TTraceId::MAX_VERBOSITY,
        NWilson::TTraceId::MAX_TIME_TO_LIVE);
}

void ExpectChecksums(
    const TBlockChecksums& expected,
    const TBlockChecksums& actual)
{
    UNIT_ASSERT_VALUES_EQUAL(expected.size(), actual.size());
    for (size_t i = 0; i < expected.size(); ++i) {
        UNIT_ASSERT_VALUES_EQUAL(expected[i], actual[i]);
    }
}

// The connection to the first host holds the expected token.
void AssertConnectionToken(
    const TExecutorPtr& executor,
    const std::shared_ptr<TDirectBlockGroup>& dbg,
    NTransport::THostConnection::EConnectionType connectionType,
    const NKikimr::NDDisk::TConnectionToken& expected)
{
    const auto token = TDBGFixture::GetConnectionToken(
        executor,
        dbg,
        connectionType,
        0,
        WaitTimeout);
    UNIT_ASSERT(token);
    UNIT_ASSERT_VALUES_EQUAL(expected.Low, token->Low);
    UNIT_ASSERT_VALUES_EQUAL(expected.High, token->High);
}

// Exercises the same delayed Sync and forwarded write at both send times.
struct TRelayedBrokenFixture: public TDBGFixture
{
    enum class ESendTime
    {
        BeforeReconnect,
        DuringReconnect,
    };

    void CheckRelayedBroken(ESendTime send)
    {
        const auto source = THostIndex(0);
        const auto peer = THostIndex(1);
        auto executor = MakeExecutor();
        auto transport = std::make_shared<TDelayedReplyTransport>();
        auto dbg = MakeDirectBlockGroup(executor, transport);
        WaitReady(executor, RunAndGetInitialReady(dbg, false));

        // Neither the DDisk nor the write coordinator loses its connection.
        const auto id = transport->GetPBufferIds().front();
        TStorageTransportMock::TConnectPromise reconnect;
        auto startReconnect = [&]
        {
            const auto type = EConnectionType::PBuffer;
            reconnect = transport->SetPendingConnect(type, id);
            transport->FireDisconnect(type, id, id.NodeId);
            DrainExecutor(executor);
            DrainExecutor(executor);
            UNIT_ASSERT_VALUES_EQUAL(
                2,
                transport->GetConnectCredentials(type, id).size());
        };
        if (send == ESendTime::DuringReconnect) {
            startReconnect();
        }

        auto write = NewPromise<TDBGWriteBlocksToManyPBuffersResponse>();
        auto written = write.GetFuture();
        TString data(DefaultBlockSize, 'p');
        auto sglist = MakeSgList(data);
        auto flush = RunOnExecutor(
                         executor,
                         [&]
                         {
                             THostMask hosts;
                             hosts.Set(peer);
                             hosts.Set(source);
                             const auto range = TBlockRange16::WithLength(0, 1);
                             dbg->WriteBlocksToManyPBuffers(
                                 0,
                                 peer,
                                 hosts,
                                 TPBufferKey{.Generation = 1, .Lsn = 101},
                                 range,
                                 TDuration::Seconds(1),
                                 sglist,
                                 TBlockChecksums(),
                                 CreateTraceId(),
                                 [write](TDBGWriteBlocksToManyPBuffersResponse
                                             response) mutable
                                 { write.SetValue(std::move(response)); });
                             return dbg->SyncWithPBuffer(
                                 0,
                                 source,
                                 peer,
                                 {TPBufferSegment(
                                     TPBufferKey{.Generation = 1, .Lsn = 100},
                                     range)},
                                 CreateTraceId());
                         })
                         .GetValue(WaitTimeout);
        UNIT_ASSERT(!flush.HasValue());
        UNIT_ASSERT(transport->ReplyToWrite);

        if (send == ESendTime::BeforeReconnect) {
            startReconnect();
        }
        const NDDisk::TConnectionToken token{2, 22};
        reconnect.SetValue(MakeConnectResultWithToken(token));
        DrainExecutor(executor);
        AssertConnectionToken(executor, dbg, EConnectionType::PBuffer, token);

        TStorageTransportMock::TEvSyncResult result;
        result.SetStatus(TStorageTransportMock::TReplyStatus::ERROR);
        result.AddSegmentResults()->SetStatus(
            TStorageTransportMock::TReplyStatus::BROKEN);
        transport->Sync.SetValue(std::move(result));
        const auto flushed = WaitFuture(executor, flush, WaitTimeout);
        UNIT_ASSERT_VALUES_EQUAL(1, flushed.Errors.size());
        UNIT_ASSERT(IsDeviceBrokenError(flushed.Errors.front()));
        UNIT_ASSERT(Service->PersistHostHealthRequests.empty());

        transport->ReplyToWrite();
        transport->ReplyToWrite = {};
        const auto reply = WaitFuture(executor, written, WaitTimeout);
        UNIT_ASSERT_VALUES_EQUAL(2, reply.Responses.size());
        UNIT_ASSERT(!HasError(reply.Responses.front().Error));
        UNIT_ASSERT_VALUES_EQUAL(source, reply.Responses.back().HostIndex);
        UNIT_ASSERT(IsDeviceBrokenError(reply.Responses.back().Error));
        UNIT_ASSERT(Service->PersistHostHealthRequests.empty());
        for (auto host: {source, peer}) {
            const auto& stats = dbg->GetOracle()->GetHostStatistics(host);
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                stats.InflightCount(EOperation::FlushCrossNode));
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                stats.InflightCount(EOperation::WriteToManyPBuffers));
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                stats.GetErrorsInfo(TInstant::Now()).ConsecutiveErrorCount);
        }
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TDirectBlockGroupTest)
{
    Y_UNIT_TEST_F(ShouldRestorePBufferFromAddedHostOnStartup, TDBGFixture)
    {
        constexpr ui32 hostCount = DirectBlockGroupHostCount + 1;

        auto executor = MakeExecutor();
        auto transport = std::make_shared<TStorageTransportMock>();
        const auto ddisks = MakeDDiskIds(100, hostCount);
        const auto pbuffers = MakeDDiskIds(200, hostCount);

        const TPBufferKey key{.Generation = 1, .Lsn = 17};
        auto addedHostListPromise = NewPromise<TListPersistentBufferResult>();
        transport->ListResponsesByPBufferId[pbuffers.back()] =
            addedHostListPromise.GetFuture();

        auto dbg = MakeDirectBlockGroup(executor, transport, ddisks, pbuffers);
        WaitReady(executor, RunAndGetInitialReady(dbg));

        auto vchunk = std::make_shared<TVChunk>(
            Runtime->GetActorSystem(0),
            TraceService.get(),
            Service.get(),
            DiskDescription,
            TVChunkConfig::MakeDefault(0, hostCount, DefaultPrimaryCount),
            false,
            TDirtyMapStateProto{},
            dbg,
            1000,
            DefaultBlockSize,
            DefaultVChunkSize);
        vchunk->Start();
        DrainExecutor(executor);

        RunOnExecutor(
            executor,
            [transport, vchunk, pbuffers]
            {
                UNIT_ASSERT_VALUES_EQUAL(
                    pbuffers.size(),
                    transport->RequestedPBufferIds.size());
                UNIT_ASSERT(transport->RequestedPBufferIds == pbuffers);

                UNIT_ASSERT(!TBaseFixture::IsDirtyMapReady(*vchunk));

                return true;
            })
            .GetValue(WaitTimeout);

        addedHostListPromise.SetValue(
            TStorageTransportMock::MakeListing({key}));
        WaitDirtyMapReady(executor, vchunk);

        RunOnExecutor(
            executor,
            [vchunk]
            {
                UNIT_ASSERT_VALUES_EQUAL(1, vchunk->GetPBuffersUsage(5).Count);
                UNIT_ASSERT_VALUES_EQUAL(
                    DefaultBlockSize,
                    vchunk->GetPBuffersUsage(5).Size);

                for (THostIndex host = 0; host < 5; ++host) {
                    UNIT_ASSERT_VALUES_EQUAL(
                        0,
                        vchunk->GetPBuffersUsage(host).Count);
                }

                return true;
            })
            .GetValue(WaitTimeout);

        vchunk->Stop().GetValue(WaitTimeout);
    }

    Y_UNIT_TEST_F(ShouldListFailedHostAgainOnStartup, TDBGFixture)
    {
        auto executor = MakeExecutor();
        auto transport = std::make_shared<TStorageTransportMock>();
        const auto pbuffers = transport->GetPBufferIds();

        const TPBufferKey firstKey{.Generation = 1, .Lsn = 16};
        const TPBufferKey key{.Generation = 1, .Lsn = 17};
        transport->ListResponsesByPBufferId[pbuffers.front()] =
            MakeFuture(TStorageTransportMock::MakeListing({firstKey}));
        auto failedListPromise = NewPromise<TListPersistentBufferResult>();
        transport->ListResponsesByPBufferId[pbuffers.back()] =
            failedListPromise.GetFuture();

        auto dbg = MakeDirectBlockGroup(executor, transport);
        WaitReady(
            executor,
            RunAndGetInitialReady(dbg, false /* dropScheduledCallbacks */));

        auto restored = RunOnExecutor(
                            executor,
                            [dbg] { return dbg->RestoreDBGPBuffers(0); })
                            .GetValue(WaitTimeout);
        DrainExecutor(executor);
        UNIT_ASSERT_VALUES_EQUAL(false, restored.HasValue());

        // Arm the second list of the host before the first one fails.
        auto retriedListPromise = NewPromise<TListPersistentBufferResult>();
        transport->ListResponsesByPBufferId[pbuffers.back()] =
            retriedListPromise.GetFuture();

        TListPersistentBufferResult failedList;
        failedList.SetStatus(NKikimrBlobStorage::NDDisk::TReplyStatus::ERROR);
        failedListPromise.SetValue(std::move(failedList));

        // Drain the failed list (queues the retry), then the retry itself.
        DrainExecutor(executor);
        DrainExecutor(executor);

        // A failed list is asked again instead of publishing a partial one.
        UNIT_ASSERT_VALUES_EQUAL(false, restored.HasValue());
        const auto requested =
            RunOnExecutor(
                executor,
                [transport] { return transport->RequestedPBufferIds; })
                .GetValue(WaitTimeout);
        UNIT_ASSERT_VALUES_EQUAL(pbuffers.size() + 1, requested.size());
        UNIT_ASSERT(requested.back() == pbuffers.back());

        retriedListPromise.SetValue(TStorageTransportMock::MakeListing({key}));
        const auto response = WaitFuture(executor, restored, WaitTimeout);

        // The record of the first attempt is kept next to the retried one.
        UNIT_ASSERT_VALUES_EQUAL(2, response.Meta.size());
        UNIT_ASSERT_VALUES_EQUAL(
            0u,
            static_cast<ui32>(response.Meta[0].HostIndex));
        UNIT_ASSERT_VALUES_EQUAL(firstKey.Lsn, response.Meta[0].PBufferKey.Lsn);
        UNIT_ASSERT_VALUES_EQUAL(
            4u,
            static_cast<ui32>(response.Meta[1].HostIndex));
        UNIT_ASSERT_VALUES_EQUAL(key.Lsn, response.Meta[1].PBufferKey.Lsn);
    }

    Y_UNIT_TEST_F(ShouldNotListAgainAfterBlockedGeneration, TDBGFixture)
    {
        auto executor = MakeExecutor();
        auto transport = std::make_shared<TStorageTransportMock>();
        const auto pbuffers = transport->GetPBufferIds();

        auto failedListPromise = NewPromise<TListPersistentBufferResult>();
        transport->ListResponsesByPBufferId[pbuffers.back()] =
            failedListPromise.GetFuture();

        auto dbg = MakeDirectBlockGroup(executor, transport);
        WaitReady(
            executor,
            RunAndGetInitialReady(dbg, false /* dropScheduledCallbacks */));

        auto restored = RunOnExecutor(
                            executor,
                            [dbg] { return dbg->RestoreDBGPBuffers(0); })
                            .GetValue(WaitTimeout);

        // A newer tablet generation blocks this one while a list is failing.
        RunOnExecutor(
            executor,
            [dbg]
            {
                TDBGFixture::HandleBlockedGeneration(dbg, 0);
                return true;
            })
            .GetValue(WaitTimeout);

        TListPersistentBufferResult failedList;
        failedList.SetStatus(NKikimrBlobStorage::NDDisk::TReplyStatus::ERROR);
        failedListPromise.SetValue(std::move(failedList));
        DrainExecutor(executor);
        DrainExecutor(executor);

        // The stale tablet neither asks the host again nor publishes.
        UNIT_ASSERT_VALUES_EQUAL(false, restored.HasValue());
        const auto requested =
            RunOnExecutor(
                executor,
                [transport] { return transport->RequestedPBufferIds; })
                .GetValue(WaitTimeout);
        UNIT_ASSERT_VALUES_EQUAL(pbuffers.size(), requested.size());
    }

    // Before the restore is published the dirty maps are empty, so the drain
    // check cannot see the host's records and the removal is refused.
    Y_UNIT_TEST_F(ShouldRejectRemoveHostUntilPBuffersRestored, TDBGFixture)
    {
        constexpr ui32 grownHostCount = DirectBlockGroupHostCount + 1;

        auto executor = MakeExecutor();
        auto transport = std::make_shared<TStorageTransportMock>();
        const auto ddisks = MakeDDiskIds(100, grownHostCount);
        const auto pbuffers = MakeDDiskIds(200, grownHostCount);

        auto listPromise = NewPromise<TListPersistentBufferResult>();
        transport->ListResponsesByPBufferId[pbuffers.back()] =
            listPromise.GetFuture();

        auto dbg = MakeDirectBlockGroup(executor, transport, ddisks, pbuffers);
        WaitReady(executor, RunAndGetInitialReady(dbg));

        auto restored = RunOnExecutor(
                            executor,
                            [dbg] { return dbg->RestoreDBGPBuffers(0); })
                            .GetValue(WaitTimeout);

        RunOnExecutor(
            executor,
            [dbg]
            {
                dbg->QueryRemoveHost(2);
                return true;
            })
            .GetValue(WaitTimeout);
        UNIT_ASSERT_VALUES_EQUAL(0u, Service->RemoveHostRequests.size());

        listPromise.SetValue(TStorageTransportMock::MakeListing({}));
        WaitFuture(executor, restored, WaitTimeout);

        RunOnExecutor(
            executor,
            [dbg]
            {
                dbg->QueryRemoveHost(2);
                return true;
            })
            .GetValue(WaitTimeout);
        UNIT_ASSERT_VALUES_EQUAL(1u, Service->RemoveHostRequests.size());
    }

    Y_UNIT_TEST_F(ShouldSkipRemovedSlotWhenRestoringPBuffers, TDBGFixture)
    {
        constexpr ui32 hostCount = DirectBlockGroupHostCount + 1;

        auto executor = MakeExecutor();
        auto transport = std::make_shared<TStorageTransportMock>();
        const auto ddisks = MakeDDiskIds(100, hostCount);
        const auto pbuffers = MakeDDiskIds(200, hostCount);

        const TPBufferKey key{.Generation = 1, .Lsn = 17};
        transport->ListResponsesByPBufferId[pbuffers.back()] =
            MakeFuture(TStorageTransportMock::MakeListing({key}));

        auto dbg = MakeDirectBlockGroup(executor, transport, ddisks, pbuffers);
        Service = std::make_shared<TPartitionDirectServiceMock>(
            true /* dropScheduledCallbacks */);

        auto vchunk = std::make_shared<TVChunk>(
            Runtime->GetActorSystem(0),
            TraceService.get(),
            Service.get(),
            DiskDescription,
            TVChunkConfig::MakeDefault(0, hostCount, DefaultPrimaryCount),
            false,
            TDirtyMapStateProto{},
            dbg,
            1000,
            DefaultBlockSize,
            DefaultVChunkSize);
        vchunk->Start();

        RunOnExecutor(
            executor,
            [dbg]
            {
                dbg->OnRemoveHostSucceeded(4, 1);
                TDBGFixture::CompleteConnectionsAndListPBuffers(dbg);

                return true;
            })
            .GetValue(WaitTimeout);
        WaitDirtyMapReady(executor, vchunk);

        RunOnExecutor(
            executor,
            [transport, vchunk, pbuffers]
            {
                const TVector<TDDiskId> expected{
                    pbuffers[0],
                    pbuffers[1],
                    pbuffers[2],
                    pbuffers[3],
                    pbuffers[5]};

                UNIT_ASSERT_VALUES_EQUAL(
                    expected.size(),
                    transport->RequestedPBufferIds.size());
                UNIT_ASSERT(transport->RequestedPBufferIds == expected);

                UNIT_ASSERT_VALUES_EQUAL(0, vchunk->GetPBuffersUsage(4).Count);
                UNIT_ASSERT_VALUES_EQUAL(1, vchunk->GetPBuffersUsage(5).Count);
                UNIT_ASSERT_VALUES_EQUAL(
                    DefaultBlockSize,
                    vchunk->GetPBuffersUsage(5).Size);

                return true;
            })
            .GetValue(WaitTimeout);

        vchunk->Stop().GetValue(WaitTimeout);
    }

    Y_UNIT_TEST_F(ShouldSelectDDiskOnMostLoadedHostForDemote, TDBGFixture)
    {
        auto executor = MakeExecutor();
        auto dbg = MakeDirectBlockGroup(
            executor,
            std::make_shared<TStorageTransportMock>());
        auto initialReady = RunAndGetInitialReady(dbg);
        WaitReady(executor, initialReady);

        auto first = StartVChunk(
            Runtime->GetActorSystem(0),
            TraceService.get(),
            DiskDescription,
            dbg,
            *Service,
            0);
        auto second = StartVChunk(
            Runtime->GetActorSystem(0),
            TraceService.get(),
            DiskDescription,
            dbg,
            *Service,
            1);
        WaitDirtyMapReady(executor, first);
        WaitDirtyMapReady(executor, second);

        const auto selected = RunOnExecutor(
                                  executor,
                                  [&] {
                                      return dbg->SelectDDiskForDemote(
                                          THostMask::MakeMask({0, 1, 3}));
                                  })
                                  .GetValue(WaitTimeout);
        UNIT_ASSERT(selected == THostMask::MakeOne(1));

        const auto none =
            RunOnExecutor(
                executor,
                [&]
                { return dbg->SelectDDiskForDemote(THostMask::MakeEmpty()); })
                .GetValue(WaitTimeout);
        UNIT_ASSERT(none.Empty());

        first->Stop().GetValue(WaitTimeout);
        second->Stop().GetValue(WaitTimeout);
    }

    Y_UNIT_TEST_F(ShouldCountBalanceDDisksByStrategyAndPending, TDBGFixture)
    {
        auto executor = MakeExecutor();
        auto dbg = MakeDirectBlockGroup(
            executor,
            std::make_shared<TStorageTransportMock>());
        auto initialReady = RunAndGetInitialReady(dbg);
        WaitReady(executor, initialReady);

        auto touched = StartVChunk(
            Runtime->GetActorSystem(0),
            TraceService.get(),
            DiskDescription,
            dbg,
            *Service,
            0,
            true);
        auto untouched = StartVChunk(
            Runtime->GetActorSystem(0),
            TraceService.get(),
            DiskDescription,
            dbg,
            *Service,
            DirectBlockGroupHostCount);
        WaitDirtyMapReady(executor, touched);
        WaitDirtyMapReady(executor, untouched);

        auto touchedCounts = CountDDisksByHostDebugOnly(
            executor,
            dbg,
            EDDiskBalanceStrategy::Touched,
            WaitTimeout);
        auto configuredCounts = CountDDisksByHostDebugOnly(
            executor,
            dbg,
            EDDiskBalanceStrategy::Configured,
            WaitTimeout);
        UNIT_ASSERT_VALUES_EQUAL(size_t(1), touchedCounts[0]);
        UNIT_ASSERT_VALUES_EQUAL(size_t(1), touchedCounts[1]);
        UNIT_ASSERT_VALUES_EQUAL(size_t(1), touchedCounts[2]);
        UNIT_ASSERT_VALUES_EQUAL(size_t(2), configuredCounts[0]);
        UNIT_ASSERT_VALUES_EQUAL(size_t(2), configuredCounts[1]);
        UNIT_ASSERT_VALUES_EQUAL(size_t(2), configuredCounts[2]);

        auto snapshot = WaitFuture(
            executor,
            dbg->BuildMonSnapshot(EDbgMonSnapshotDetail::Summary),
            WaitTimeout);
        UNIT_ASSERT_VALUES_EQUAL(2, snapshot.ConfiguredDDiskImbalance.Moves);
        UNIT_ASSERT_VALUES_EQUAL(
            6,
            snapshot.ConfiguredDDiskImbalance.TotalDDiskCount);
        UNIT_ASSERT_VALUES_EQUAL(33, snapshot.ConfiguredDDiskImbalance.Percent);
        UNIT_ASSERT_VALUES_EQUAL(0, snapshot.TouchedDDiskImbalance.Moves);
        UNIT_ASSERT_VALUES_EQUAL(
            3,
            snapshot.TouchedDDiskImbalance.TotalDDiskCount);
        UNIT_ASSERT_VALUES_EQUAL(0, snapshot.TouchedDDiskImbalance.Percent);

        constexpr THostIndex pendingHost = 3;
        RunOnExecutor(
            executor,
            [&]
            {
                dbg->AllocateDDiskPromotion(
                    touched->GetConfig().GetVChunkIndex(),
                    pendingHost);
                return true;
            })
            .GetValue(WaitTimeout);

        touchedCounts = CountDDisksByHostDebugOnly(
            executor,
            dbg,
            EDDiskBalanceStrategy::Touched,
            WaitTimeout);
        configuredCounts = CountDDisksByHostDebugOnly(
            executor,
            dbg,
            EDDiskBalanceStrategy::Configured,
            WaitTimeout);
        UNIT_ASSERT_VALUES_EQUAL(size_t(1), touchedCounts[pendingHost]);
        UNIT_ASSERT_VALUES_EQUAL(size_t(1), configuredCounts[pendingHost]);

        snapshot = WaitFuture(
            executor,
            dbg->BuildMonSnapshot(EDbgMonSnapshotDetail::Summary),
            WaitTimeout);
        UNIT_ASSERT_VALUES_EQUAL(1, snapshot.ConfiguredDDiskImbalance.Moves);
        UNIT_ASSERT_VALUES_EQUAL(
            7,
            snapshot.ConfiguredDDiskImbalance.TotalDDiskCount);
        UNIT_ASSERT_VALUES_EQUAL(14, snapshot.ConfiguredDDiskImbalance.Percent);
        UNIT_ASSERT_VALUES_EQUAL(0, snapshot.TouchedDDiskImbalance.Moves);
        UNIT_ASSERT_VALUES_EQUAL(
            4,
            snapshot.TouchedDDiskImbalance.TotalDDiskCount);

        RunOnExecutor(
            executor,
            [&]
            {
                dbg->GetOracle()->OnHostRemoved(1);
                return true;
            })
            .GetValue(WaitTimeout);
        touchedCounts = CountDDisksByHostDebugOnly(
            executor,
            dbg,
            EDDiskBalanceStrategy::Touched,
            WaitTimeout);
        UNIT_ASSERT_VALUES_EQUAL(size_t(0), touchedCounts[1]);

        snapshot = WaitFuture(
            executor,
            dbg->BuildMonSnapshot(EDbgMonSnapshotDetail::Summary),
            WaitTimeout);
        UNIT_ASSERT_VALUES_EQUAL(1, snapshot.ConfiguredDDiskImbalance.Moves);
        UNIT_ASSERT_VALUES_EQUAL(
            5,
            snapshot.ConfiguredDDiskImbalance.TotalDDiskCount);
        UNIT_ASSERT_VALUES_EQUAL(20, snapshot.ConfiguredDDiskImbalance.Percent);
        UNIT_ASSERT_VALUES_EQUAL(
            3,
            snapshot.TouchedDDiskImbalance.TotalDDiskCount);

        RunOnExecutor(
            executor,
            [&]
            {
                dbg->CommitDDiskPromotion(touched->GetConfig());
                return true;
            })
            .GetValue(WaitTimeout);
        touched->Stop().GetValue(WaitTimeout);
        untouched->Stop().GetValue(WaitTimeout);
    }

    Y_UNIT_TEST_F(ShouldIgnoreDisabledDDiskInImbalance, TDBGFixture)
    {
        auto executor = MakeExecutor();
        auto dbg = MakeDirectBlockGroup(
            executor,
            std::make_shared<TStorageTransportMock>());
        auto initialReady = RunAndGetInitialReady(dbg);
        WaitReady(executor, initialReady);

        auto config = TVChunkConfig::MakeDefault(
            0,
            DirectBlockGroupHostCount,
            DefaultPrimaryCount);
        config.PromoteHost(3);
        config.DisableHost(0);
        auto vchunk = std::make_shared<TVChunk>(
            Runtime->GetActorSystem(0),
            TraceService.get(),
            Service.get(),
            DiskDescription,
            config,
            true,
            TDirtyMapStateProto{},
            dbg,
            1000,
            DefaultBlockSize,
            DefaultVChunkSize);
        vchunk->Start();
        WaitDirtyMapReady(executor, vchunk);

        const auto snapshot = WaitFuture(
            executor,
            dbg->BuildMonSnapshot(EDbgMonSnapshotDetail::Summary),
            WaitTimeout);
        UNIT_ASSERT_VALUES_EQUAL(
            3,
            snapshot.ConfiguredDDiskImbalance.TotalDDiskCount);
        UNIT_ASSERT_VALUES_EQUAL(
            3,
            snapshot.TouchedDDiskImbalance.TotalDDiskCount);

        vchunk->Stop().GetValue(WaitTimeout);
    }

    Y_UNIT_TEST_F(ShouldAllocateDDiskWithQuorum, TDBGFixture)
    {
        auto executor = MakeExecutor();
        auto dbg = MakeDirectBlockGroup(
            executor,
            std::make_shared<TStorageTransportMock>());
        auto initialReady = RunAndGetInitialReady(dbg);
        WaitReady(executor, initialReady);

        auto enoughDDisks = TVChunkConfig::MakeDefault(
            0,
            DirectBlockGroupHostCount,
            DefaultPrimaryCount);
        const auto spare =
            RunOnExecutor(
                executor,
                [&] { return dbg->AllocateDDiskForPromote(enoughDDisks); })
                .GetValue(WaitTimeout);
        UNIT_ASSERT_VALUES_EQUAL(THostIndex(3), spare);

        RunOnExecutor(
            executor,
            [&]
            {
                dbg->CommitDDiskPromotion(enoughDDisks);
                return true;
            })
            .GetValue(WaitTimeout);

        auto noCandidate = TVChunkConfig::MakeDefault(
            1,
            DirectBlockGroupHostCount,
            DefaultPrimaryCount);
        noCandidate.DisableHost(0);
        noCandidate.DisableHost(3);
        noCandidate.DisableHost(4);
        const auto impossible =
            RunOnExecutor(
                executor,
                [&] { return dbg->AllocateDDiskForPromote(noCandidate); })
                .GetValue(WaitTimeout);
        UNIT_ASSERT_VALUES_EQUAL(InvalidHostIndex, impossible);
    }

    Y_UNIT_TEST_F(
        ShouldReserveDifferentHostsForConcurrentPromotions,
        TDBGFixture)
    {
        auto executor = MakeExecutor();
        auto dbg = MakeDirectBlockGroup(
            executor,
            std::make_shared<TStorageTransportMock>());
        auto initialReady = RunAndGetInitialReady(dbg);
        WaitReady(executor, initialReady);

        auto first = StartVChunk(
            Runtime->GetActorSystem(0),
            TraceService.get(),
            DiskDescription,
            dbg,
            *Service,
            0);
        auto second = StartVChunk(
            Runtime->GetActorSystem(0),
            TraceService.get(),
            DiskDescription,
            dbg,
            *Service,
            DirectBlockGroupHostCount);
        auto existing = StartVChunk(
            Runtime->GetActorSystem(0),
            TraceService.get(),
            DiskDescription,
            dbg,
            *Service,
            1);
        WaitDirtyMapReady(executor, first);
        WaitDirtyMapReady(executor, second);
        WaitDirtyMapReady(executor, existing);

        RunOnExecutor(
            executor,
            [&]
            {
                first->SetHostState(0, EHostState::Offline);
                second->SetHostState(0, EHostState::Offline);
                return true;
            })
            .GetValue(WaitTimeout);

        UNIT_ASSERT_VALUES_EQUAL(2, Service->UpdateConfigRequests.size());
        UNIT_ASSERT_VALUES_EQUAL(
            EHostRole::Primary,
            Service->UpdateConfigRequests[0].Config.GetDDiskRole(4));
        UNIT_ASSERT_VALUES_EQUAL(
            EHostRole::Primary,
            Service->UpdateConfigRequests[1].Config.GetDDiskRole(3));

        auto requests = std::move(Service->UpdateConfigRequests);
        Service->UpdateConfigRequests.clear();
        requests[0].Promise.SetValue(EPersistResult::Success);
        DrainExecutor(executor);

        auto third = StartVChunk(
            Runtime->GetActorSystem(0),
            TraceService.get(),
            DiskDescription,
            dbg,
            *Service,
            2 * DirectBlockGroupHostCount);
        WaitDirtyMapReady(executor, third);
        RunOnExecutor(
            executor,
            [&]
            {
                third->SetHostState(0, EHostState::Offline);
                return true;
            })
            .GetValue(WaitTimeout);

        // The committed reservation is gone; only the second promotion is
        // still pending, so host 4 is currently less loaded than host 3.
        bool foundThirdPromotion = false;
        for (const auto& request: Service->UpdateConfigRequests) {
            if (request.Config.GetVChunkIndex() ==
                2 * DirectBlockGroupHostCount)
            {
                UNIT_ASSERT_VALUES_EQUAL(
                    EHostRole::Primary,
                    request.Config.GetDDiskRole(4));
                foundThirdPromotion = true;
            }
        }
        UNIT_ASSERT(foundThirdPromotion);

        requests[1].Promise.SetValue(EPersistResult::Success);
        for (auto& request: Service->UpdateConfigRequests) {
            request.Promise.SetValue(EPersistResult::Success);
        }
        Service->UpdateConfigRequests.clear();
        DrainExecutor(executor);

        first->Stop().GetValue(WaitTimeout);
        second->Stop().GetValue(WaitTimeout);
        existing->Stop().GetValue(WaitTimeout);
        third->Stop().GetValue(WaitTimeout);
    }

    Y_UNIT_TEST_F(ShouldIncludeCurrentFreshDDisksInMonSnapshot, TDBGFixture)
    {
        auto executor = MakeExecutor();
        auto dbg = MakeDirectBlockGroup(
            executor,
            std::make_shared<TStorageTransportMock>());
        auto initialReady = RunAndGetInitialReady(dbg);
        WaitReady(executor, initialReady);

        auto vchunk = StartVChunk(
            Runtime->GetActorSystem(0),
            TraceService.get(),
            DiskDescription,
            dbg,
            *Service,
            0,
            true);
        WaitDirtyMapReady(executor, vchunk);

        const auto summary = WaitFuture(
            executor,
            dbg->BuildMonSnapshot(EDbgMonSnapshotDetail::Summary),
            WaitTimeout);
        UNIT_ASSERT(summary.VChunks.empty());

        auto snapshot = WaitFuture(
            executor,
            dbg->BuildMonSnapshot(EDbgMonSnapshotDetail::Full),
            WaitTimeout);
        UNIT_ASSERT_VALUES_EQUAL(1, snapshot.VChunks.size());
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            snapshot.VChunks.front().Config.GetVChunkIndex());
        UNIT_ASSERT(snapshot.VChunks.front().Touched);
        UNIT_ASSERT(snapshot.FreshDDisks.empty());

        RunOnExecutor(
            executor,
            [&]
            {
                TBaseFixture::AccessBlocksDirtyMap(*vchunk)
                    .SetReadablePrefixDebugOnly(0, DefaultBlockSize);
                return true;
            })
            .GetValue(WaitTimeout);

        snapshot = WaitFuture(
            executor,
            dbg->BuildMonSnapshot(EDbgMonSnapshotDetail::Full),
            WaitTimeout);
        UNIT_ASSERT_VALUES_EQUAL(1, snapshot.FreshDDisks.size());
        UNIT_ASSERT(snapshot.FreshDDisks.at(0).Get(0));
        UNIT_ASSERT_VALUES_EQUAL(
            DefaultVChunkSize - DefaultBlockSize,
            snapshot.VChunks.front().FreshBytes);
        UNIT_ASSERT_VALUES_EQUAL(0, snapshot.VChunks.front().RottenBytes);
        UNIT_ASSERT_VALUES_EQUAL(0, snapshot.VChunks.front().PBufferBytes);

        RunOnExecutor(
            executor,
            [&]
            {
                auto config = vchunk->GetConfig();
                config.DisableHost(0);
                TBaseFixture::AccessBlocksDirtyMap(*vchunk).UpdateConfig(
                    config,
                    true);
                return true;
            })
            .GetValue(WaitTimeout);

        snapshot = WaitFuture(
            executor,
            dbg->BuildMonSnapshot(EDbgMonSnapshotDetail::Full),
            WaitTimeout);
        UNIT_ASSERT(snapshot.FreshDDisks.at(0).Get(0));
    }

    Y_UNIT_TEST_F(ShouldDelegateCopyRangeBudgetToService, TDBGFixture)
    {
        auto executor = MakeExecutor();
        auto dbg = MakeDirectBlockGroup(
            executor,
            std::make_shared<TStorageTransportMock>());

        auto initialReady = RunAndGetInitialReady(dbg);
        WaitReady(executor, initialReady);

        Service->CopyRangeBudgetDelay = TDuration::MilliSeconds(250);
        const auto delay = RunOnExecutor(
                               executor,
                               [dbg] { return dbg->TakeCopyRangeBudget(2_MB); })
                               .GetValue(WaitTimeout);

        UNIT_ASSERT_VALUES_EQUAL(TDuration::MilliSeconds(250), delay);
        UNIT_ASSERT_VALUES_EQUAL(1u, Service->CopyRangeBudgetRequestCount);
        UNIT_ASSERT_VALUES_EQUAL(2_MB, Service->LastCopyRangeBudgetByteCount);
    }

    // The initial-ready signal fires exactly once, only after the locked
    // quorum (3 of 5 DDisk sessions and PBuffers) is reached.
    Y_UNIT_TEST_F(ShouldSignalInitialReadyOnceLockedQuorumReached, TDBGFixture)
    {
        auto executor = MakeExecutor();
        auto transport = std::make_shared<TStorageTransportMock>();
        const auto& ddisks = transport->GetDDiskIds();

        // All DDisk connects are deferred -> the sessions stay NotLocked until
        // the test resolves them.
        TVector<TStorageTransportMock::TConnectPromise> connectDDiskPromises;
        for (const auto& ddiskId: ddisks) {
            connectDDiskPromises.push_back(
                transport->SetPendingConnect(EConnectionType::DDisk, ddiskId));
        }

        const auto& pbuffers = transport->GetPBufferIds();
        TVector<TStorageTransportMock::TConnectPromise> connectPBufferPromises;
        for (size_t i = 2; i < pbuffers.size(); ++i) {
            connectPBufferPromises.push_back(transport->SetPendingConnect(
                EConnectionType::PBuffer,
                pbuffers[i]));
        }

        auto dbg = MakeDirectBlockGroup(executor, std::move(transport));

        auto initialReady = RunAndGetInitialReady(dbg);

        // Establish-connections has run, but no DDisk session is locked yet.
        DrainExecutor(executor);
        UNIT_ASSERT(!initialReady.HasValue());

        // Resolve 3 ddisk sessions: still don't have pbuffer's quorum.
        ResolveConnects(connectDDiskPromises, 0, 3);
        DrainExecutor(executor);
        UNIT_ASSERT(!initialReady.HasValue());

        // The third PBuffer connected
        ResolveConnects(connectPBufferPromises, 0, 1);
        DrainExecutor(executor);
        UNIT_ASSERT(initialReady.HasValue());
    }

    Y_UNIT_TEST_F(ShouldReadWriteOnQuorum, TDBGFixture)
    {
        auto executor = MakeExecutor();
        auto transport = std::make_shared<TStorageTransportMock>();

        const auto& ddisks = transport->GetDDiskIds();
        // Hosts 0..2 connect immediately (default) and form the quorum; hosts
        // 3 and 4 stay pending.
        auto pendingHost3 =
            transport->SetPendingConnect(EConnectionType::DDisk, ddisks[3]);
        transport->SetPendingConnect(EConnectionType::DDisk, ddisks[4]);

        auto dbg = MakeDirectBlockGroup(executor, std::move(transport));
        auto initialReady = RunAndGetInitialReady(dbg);

        // 3 immediate sessions -> quorum reached.
        WaitReady(initialReady);
        const auto range = TBlockRange16::WithLength(0, 1);

        // Read from a locked host completes right away.
        {
            TString readyBuffer(DefaultBlockSize, 'r');
            auto readyRead = RunOnExecutor(
                executor,
                [&]
                {
                    return dbg->ReadBlocksFromDDisk(
                        0,
                        0,
                        range,
                        MakeSgList(readyBuffer),
                        CreateTraceId());
                });
            UNIT_ASSERT_VALUES_EQUAL(
                S_OK,
                GetResponse(readyRead).Error.GetCode());
        }

        // Write to a locked host completes right away.
        {
            TString readyWriteBuffer(DefaultBlockSize, 'w');
            auto readyWrite = RunOnExecutor(
                executor,
                [&]
                {
                    return dbg->WriteBlocksToDDisk(
                        0,
                        1,
                        range,
                        MakeSgList(readyWriteBuffer),
                        TBlockChecksums(),
                        CreateTraceId());
                });
            UNIT_ASSERT_VALUES_EQUAL(
                S_OK,
                GetResponse(readyWrite).Error.GetCode());
        }
    }

    // With a 3-of-5 quorum, reads/writes to a locked host pass through,
    // while a request to a still-connecting host is suspended until its session
    // is established.
    Y_UNIT_TEST_F(ShouldBlockDDiskIoUntilSessionEstablished, TDBGFixture)
    {
        auto executor = MakeExecutor();
        auto transport = std::make_shared<TStorageTransportMock>();

        const auto& ddisks = transport->GetDDiskIds();
        // Hosts 0..2 connect immediately (default) and form the quorum; hosts
        // 3 and 4 stay pending.
        auto pendingHost3 =
            transport->SetPendingConnect(EConnectionType::DDisk, ddisks[3]);
        transport->SetPendingConnect(EConnectionType::DDisk, ddisks[4]);

        auto dbg = MakeDirectBlockGroup(executor, std::move(transport));
        auto initialReady = RunAndGetInitialReady(dbg);

        // Three immediate sessions -> quorum reached.
        WaitReady(initialReady);
        const auto range = TBlockRange16::WithLength(0, 1);

        // Read from the still-connecting host 3 suspends inside the method, so
        // the outer future (carrying the returned future) is not resolved.
        TString pendingBuffer(DefaultBlockSize, 'p');
        auto pendingRead = RunOnExecutor(
            executor,
            [&]
            {
                return dbg->ReadBlocksFromDDisk(
                    0,
                    3,
                    range,
                    MakeSgList(pendingBuffer),
                    CreateTraceId());
            });
        auto inFlightRead = WaitFuture(executor, pendingRead, WaitTimeout);
        DrainExecutor(executor);
        UNIT_ASSERT(!inFlightRead.HasValue());

        // Establishing the session unblocks the read.
        pendingHost3.SetValue(TStorageTransportMock::MakeConnectResult());
        DrainExecutor(executor);
        auto response = WaitFuture(executor, inFlightRead, WaitTimeout);
        UNIT_ASSERT_VALUES_EQUAL(S_OK, response.Error.GetCode());
    }

    // The tablet-wide "all DBGs ready" gate (WaitAll over per-DBG
    // initial-ready futures) stays unresolved while any single DBG is below its
    // quorum, and resolves once every DBG reaches it.
    Y_UNIT_TEST_F(ShouldWaitAllDBGsInitiallyReady, TDBGFixture)
    {
        // DBG A: every DDisk session connects immediately -> ready after Run.
        auto executorA = MakeExecutor();
        auto transportA = std::make_shared<TStorageTransportMock>();
        ui32 baseNodeId = transportA->GetDDiskIds()[0].NodeId;
        auto dbgA = MakeDirectBlockGroup(executorA, std::move(transportA));

        // DBG B: every DDisk session is deferred -> not ready yet.
        auto executorB = MakeExecutor();
        auto transportB =
            std::make_shared<TStorageTransportMock>(baseNodeId + 100);

        const auto& ddisksB = transportB->GetDDiskIds();
        TVector<TStorageTransportMock::TConnectPromise> connectPromisesB;
        for (const auto& ddiskId: ddisksB) {
            connectPromisesB.push_back(
                transportB->SetPendingConnect(EConnectionType::DDisk, ddiskId));
        }
        auto dbgB = MakeDirectBlockGroup(executorB, std::move(transportB));

        // Mirror fast_path_service.cpp: WaitAll over per-DBG initial-ready
        // futures returned by Run().
        auto initialReadyA = RunAndGetInitialReady(dbgA);
        auto initialReadyB = RunAndGetInitialReady(dbgB);

        TVector<TFuture<void>> initialReadyFutures{
            initialReadyA,
            initialReadyB};
        auto allReady = NThreading::WaitAll(initialReadyFutures);

        // DBG A is ready; DBG B is not -> the aggregate gate is not resolved.
        WaitReady(initialReadyA);
        DrainExecutor(executorB);
        UNIT_ASSERT(!allReady.HasValue());

        // Bring DBG B to its quorum (3 of 5).
        ResolveConnects(connectPromisesB, 0, 2);
        DrainExecutor(executorB);
        UNIT_ASSERT(!allReady.HasValue());

        ResolveConnects(connectPromisesB, 2, 3);

        // Now every DBG is ready -> the aggregate gate resolves.
        WaitReady(allReady);
    }

    Y_UNIT_TEST_F(OracleShouldIgnoreCancelledError, TDBGFixture)
    {
        const auto ddiskHost = THostIndex(3);

        auto executor = MakeExecutor();
        auto dbg = MakeDirectBlockGroup(
            executor,
            std::make_shared<TStorageTransportMock>());

        TPartitionDirectServiceMock service(true);
        auto initialReady = dbg->Run(TraceService.get(), &service);
        initialReady.Wait(WaitTimeout);
        UNIT_ASSERT(initialReady.HasValue());

        TString pendingBuffer(DefaultBlockSize, 'p');
        TGuardedSgList guardedSglist = MakeSgList(pendingBuffer);
        guardedSglist.Close();

        auto pendingRead = RunOnExecutor(
            executor,
            [&]
            {
                return dbg->ReadBlocksFromDDisk(
                    0,           // VChunkIndex
                    ddiskHost,   // host
                    TBlockRange16::WithLength(0, 3),
                    guardedSglist,
                    CreateTraceId());
            });
        auto readyReadResponse =
            pendingRead.GetValue(WaitTimeout).GetValue(WaitTimeout);

        UNIT_ASSERT_VALUES_EQUAL(
            true,
            IsCanNotAcquireDataError(readyReadResponse.Error));

        const auto& hostStat = dbg->GetOracle()->GetHostStatistics(ddiskHost);
        const auto& errorsInfo = hostStat.GetErrorsInfo(TInstant::Now());
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            hostStat.InflightCount(EOperation::ReadFromDDisk));
        UNIT_ASSERT_VALUES_EQUAL(0, errorsInfo.ConsecutiveErrorCount);
        UNIT_ASSERT_VALUES_EQUAL(0, errorsInfo.ConsecutiveSuccessCount);
    }

    Y_UNIT_TEST_F(ShouldSendPBufferBarrierOfOwnVChunksOnLsnStep, TDBGFixture)
    {
        StorageServiceConfig.SetPBufferCleanupLsnStep(3);
        auto executor = MakeExecutor();
        const ui64 inflightLsn = 100;
        auto transport = std::make_shared<TStorageTransportMock>();
        transport->SetPBufferListing({{.Generation = 1, .Lsn = inflightLsn}});
        auto dbg = MakeDirectBlockGroup(executor, transport);
        TPartitionDirectServiceMock service(true /* dropScheduledCallbacks */);
        service.LsnGenerator = inflightLsn;
        WaitReady(executor, dbg->Run(TraceService.get(), &service));
        auto vchunk = StartVChunk(
            Runtime->GetActorSystem(0),
            TraceService.get(),
            DiskDescription,
            dbg,
            service,
            0   // vChunkIndex
        );
        WaitDirtyMapReady(executor, vchunk);

        // Lsn 101 is not a step.
        WriteBlock(
            executor,
            vchunk,
            0   // blockIndex
        );
        DoAllExecutorAndRuntimeWork(executor);
        UNIT_ASSERT_VALUES_EQUAL(0u, transport->BarrierErases.size());

        // Lsn 102 is: the barrier goes out below the restored record.
        WriteBlock(
            executor,
            vchunk,
            1   // blockIndex
        );
        WaitBarrierErases(executor, transport, DirectBlockGroupHostCount);
        UNIT_ASSERT_VALUES_EQUAL(
            DirectBlockGroupHostCount,
            transport->BarrierErases.size());
        for (const auto& [node, lsn]: transport->BarrierErases) {
            UNIT_ASSERT_VALUES_EQUAL_C(inflightLsn - 1, lsn, "node " << node);
        }
    }

    Y_UNIT_TEST_F(
        ShouldHoldPBufferBarrierWhileOlderGenerationInflight,
        TDBGFixture)
    {
        StorageServiceConfig.SetPBufferCleanupLsnStep(1);
        DiskDescription.Generation = 2;
        auto executor = MakeExecutor();

        // DBG 0 restored a record of the previous generation.
        auto transport0 =
            std::make_shared<TStorageTransportMock>(100 /* baseNodeId */);
        transport0->SetPBufferListing({{.Generation = 1, .Lsn = 5}});
        auto dbg0 = MakeDirectBlockGroup(
            executor,
            transport0,
            0   // directBlockGroupIndex
        );
        // DBG 1 restored a record of the current generation.
        const ui64 inflightLsn = 100;
        auto transport1 =
            std::make_shared<TStorageTransportMock>(200 /* baseNodeId */);
        transport1->SetPBufferListing(
            {{.Generation = 2, .Lsn = inflightLsn}},
            1   // vChunkIndex
        );
        auto dbg1 = MakeDirectBlockGroup(
            executor,
            transport1,
            1   // directBlockGroupIndex
        );
        TPartitionDirectServiceMock service(true /* dropScheduledCallbacks */);
        service.LsnGenerator = inflightLsn;
        WaitReady(executor, dbg0->Run(TraceService.get(), &service));
        auto vchunk0 = StartVChunk(
            Runtime->GetActorSystem(0),
            TraceService.get(),
            DiskDescription,
            dbg0,
            service,
            0   // vChunkIndex
        );
        WaitDirtyMapReady(executor, vchunk0);
        WaitReady(executor, dbg1->Run(TraceService.get(), &service));
        auto vchunk1 = StartVChunk(
            Runtime->GetActorSystem(0),
            TraceService.get(),
            DiskDescription,
            dbg1,
            service,
            1   // vChunkIndex
        );
        WaitDirtyMapReady(executor, vchunk1);

        WriteBlock(
            executor,
            vchunk0,
            0   // blockIndex
        );
        WriteBlock(executor, vchunk1, VolumeConfig->BlocksPerStripe);
        WaitBarrierErases(executor, transport1, DirectBlockGroupHostCount);

        UNIT_ASSERT_VALUES_EQUAL(0u, transport0->BarrierErases.size());
        for (const auto& [node, lsn]: transport1->BarrierErases) {
            UNIT_ASSERT_VALUES_EQUAL_C(inflightLsn - 1, lsn, "node " << node);
        }
    }

    Y_UNIT_TEST_F(ShouldNotResendNonAdvancingPBufferBarrier, TDBGFixture)
    {
        StorageServiceConfig.SetPBufferCleanupLsnStep(1);
        auto executor = MakeExecutor();
        const ui64 inflightLsn = 100;
        auto transport = std::make_shared<TStorageTransportMock>();
        transport->SetPBufferListing({{.Generation = 1, .Lsn = inflightLsn}});
        auto dbg = MakeDirectBlockGroup(executor, transport);
        TPartitionDirectServiceMock service(true /* dropScheduledCallbacks */);
        service.LsnGenerator = inflightLsn;
        WaitReady(executor, dbg->Run(TraceService.get(), &service));
        auto vchunk = StartVChunk(
            Runtime->GetActorSystem(0),
            TraceService.get(),
            DiskDescription,
            dbg,
            service,
            0   // vChunkIndex
        );
        WaitDirtyMapReady(executor, vchunk);

        WriteBlock(
            executor,
            vchunk,
            0   // blockIndex
        );
        WaitBarrierErases(executor, transport, DirectBlockGroupHostCount);
        // The minimum did not move: the same bound must not go out again.
        WriteBlock(
            executor,
            vchunk,
            1   // blockIndex
        );
        DoAllExecutorAndRuntimeWork(executor);

        UNIT_ASSERT_VALUES_EQUAL(
            DirectBlockGroupHostCount,
            transport->BarrierErases.size());
    }

    Y_UNIT_TEST_F(
        OracleShouldUpdateErrorCountersForAllPBuffersHosts,
        TDBGFixture)
    {
        auto executor = MakeExecutor();
        auto transport = std::make_shared<TStorageTransportMock>();
        transport->WriteToManyPBufferStatus =
            NKikimrBlobStorage::NDDisk::TReplyStatus::ERROR;
        auto dbg = MakeDirectBlockGroup(executor, std::move(transport));

        TPartitionDirectServiceMock service(true);
        auto initialReady = dbg->Run(TraceService.get(), &service);
        initialReady.Wait(WaitTimeout);
        UNIT_ASSERT(initialReady.HasValue());

        TString pendingBuffer(DefaultBlockSize, 'p');
        TGuardedSgList guardedSglist = MakeSgList(pendingBuffer);
        THostMask hosts;
        hosts.Set(1);
        hosts.Set(2);
        hosts.Set(3);

        auto pendingIndirectWrite = RunOnExecutor(
            executor,
            [&]
            {
                NThreading::TPromise<TDBGWriteBlocksToManyPBuffersResponse>
                    promise = NThreading::NewPromise<
                        TDBGWriteBlocksToManyPBuffersResponse>();
                auto future = promise.GetFuture();
                TDirectBlockGroup::TWriteBlocksToManyPBuffersCallback cb =
                    [promise = std::move(promise)]   //
                    (TDBGWriteBlocksToManyPBuffersResponse r) mutable
                {
                    promise.SetValue(std::move(r));
                };

                dbg->WriteBlocksToManyPBuffers(
                    0,   // VChunkIndex
                    2,   // Coordinator
                    hosts,
                    TPBufferKey{.Generation = 1, .Lsn = 100},
                    TBlockRange16::WithLength(0, 3),
                    TDuration::Seconds(1),
                    guardedSglist,
                    TBlockChecksums(),
                    CreateTraceId(),
                    cb);
                return future;
            });
        auto writeResponse =
            pendingIndirectWrite.GetValue(WaitTimeout).GetValue(WaitTimeout);

        UNIT_ASSERT_VALUES_EQUAL(3, writeResponse.Responses.size());
        for (const auto& response: writeResponse.Responses) {
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_FAIL,
                response.Error.GetCode(),
                FormatError(response.Error));
        }

        auto checkHostStat = [&](ui32 hostIndex)
        {
            const auto& hostStat =
                dbg->GetOracle()->GetHostStatistics(hostIndex);
            const auto& errorsInfo = hostStat.GetErrorsInfo(TInstant::Now());
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                hostStat.InflightCount(EOperation::WriteToPBuffer));
            UNIT_ASSERT_VALUES_EQUAL(1, errorsInfo.ConsecutiveErrorCount);
            UNIT_ASSERT_VALUES_EQUAL(0, errorsInfo.ConsecutiveSuccessCount);
        };
        checkHostStat(1);
        checkHostStat(2);
        checkHostStat(3);
    }

    Y_UNIT_TEST_F(
        ShouldUpdatePBufferHostStatForCrossNodeFlushWhenError,
        TDBGFixture)
    {
        const auto pbufferHost = THostIndex(1);
        const auto ddiskHost = THostIndex(2);

        auto transport = std::make_shared<TStorageTransportMock>();
        transport->SyncWithPBufferStatus =
            NKikimrBlobStorage::NDDisk::TReplyStatus::ERROR;

        auto executor = MakeExecutor();
        auto dbg = MakeDirectBlockGroup(executor, std::move(transport));

        TPartitionDirectServiceMock service(true);
        auto initialReady = dbg->Run(TraceService.get(), &service);
        initialReady.Wait(WaitTimeout);
        UNIT_ASSERT(initialReady.HasValue());

        auto pendingFlush = RunOnExecutor(
            executor,
            [&]
            {
                TVector<TPBufferSegment> segments;
                segments.push_back(TPBufferSegment(
                    TPBufferKey{.Generation = 1, .Lsn = 100},
                    TBlockRange16::WithLength(0, 3)));

                return dbg->SyncWithPBuffer(
                    10,   // VChunkIndex
                    pbufferHost,
                    ddiskHost,
                    segments,
                    CreateTraceId());
            });
        auto flushResponse =
            pendingFlush.GetValue(WaitTimeout).GetValue(WaitTimeout);

        UNIT_ASSERT_VALUES_EQUAL(1, flushResponse.Errors.size());
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_FAIL,
            flushResponse.Errors[0].GetCode(),
            FormatError(flushResponse.Errors[0]));

        {   // Should not count an error for the pbuffer host
            const auto& hostStat =
                dbg->GetOracle()->GetHostStatistics(pbufferHost);
            const auto& errorsInfo = hostStat.GetErrorsInfo(TInstant::Now());
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                hostStat.InflightCount(EOperation::FlushCrossNode));
            UNIT_ASSERT_VALUES_EQUAL(0, errorsInfo.ConsecutiveErrorCount);
            UNIT_ASSERT_VALUES_EQUAL(0, errorsInfo.ConsecutiveSuccessCount);
        }
        {   // Should count an error for the ddisk host
            const auto& hostStat =
                dbg->GetOracle()->GetHostStatistics(ddiskHost);
            const auto& errorsInfo = hostStat.GetErrorsInfo(TInstant::Now());
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                hostStat.InflightCount(EOperation::FlushCrossNode));
            UNIT_ASSERT_VALUES_EQUAL(1, errorsInfo.ConsecutiveErrorCount);
            UNIT_ASSERT_VALUES_EQUAL(0, errorsInfo.ConsecutiveSuccessCount);
        }
    }

    Y_UNIT_TEST_F(
        ShouldUpdateBothHostsStatForCrossNodeFlushWhenSuccess,
        TDBGFixture)
    {
        const auto pbufferHost = THostIndex(1);
        const auto ddiskHost = THostIndex(2);

        auto executor = MakeExecutor();
        auto dbg = MakeDirectBlockGroup(
            executor,
            std::make_shared<TStorageTransportMock>());

        TPartitionDirectServiceMock service(true);
        auto initialReady = dbg->Run(TraceService.get(), &service);
        initialReady.Wait(WaitTimeout);
        UNIT_ASSERT(initialReady.HasValue());

        auto pendingFlush = RunOnExecutor(
            executor,
            [&]
            {
                TVector<TPBufferSegment> segments;
                segments.push_back(TPBufferSegment(
                    TPBufferKey{.Generation = 1, .Lsn = 100},
                    TBlockRange16::WithLength(0, 3)));

                return dbg->SyncWithPBuffer(
                    10,   // VChunkIndex
                    pbufferHost,
                    ddiskHost,
                    segments,
                    CreateTraceId());
            });
        auto flushResponse =
            pendingFlush.GetValue(WaitTimeout).GetValue(WaitTimeout);

        UNIT_ASSERT_VALUES_EQUAL(1, flushResponse.Errors.size());
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            flushResponse.Errors[0].GetCode(),
            FormatError(flushResponse.Errors[0]));

        {   // Should count a success for the pbuffer host
            const auto& hostStat =
                dbg->GetOracle()->GetHostStatistics(pbufferHost);
            const auto& errorsInfo = hostStat.GetErrorsInfo(TInstant::Now());
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                hostStat.InflightCount(EOperation::FlushCrossNode));
            UNIT_ASSERT_VALUES_EQUAL(0, errorsInfo.ConsecutiveErrorCount);
            UNIT_ASSERT_VALUES_EQUAL(1, errorsInfo.ConsecutiveSuccessCount);
        }
        {   // Should count a success for the ddisk host
            const auto& hostStat =
                dbg->GetOracle()->GetHostStatistics(ddiskHost);
            const auto& errorsInfo = hostStat.GetErrorsInfo(TInstant::Now());
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                hostStat.InflightCount(EOperation::FlushCrossNode));
            UNIT_ASSERT_VALUES_EQUAL(0, errorsInfo.ConsecutiveErrorCount);
            UNIT_ASSERT_VALUES_EQUAL(1, errorsInfo.ConsecutiveSuccessCount);
        }
    }

    Y_UNIT_TEST_F(
        ShouldSendCoordinatorDDiskFirstInWriteToManyPBuffers,
        TDBGFixture)
    {
        const auto coordinatorHost = THostIndex(3);

        auto executor = MakeExecutor();
        auto transport = std::make_shared<TStorageTransportMock>();
        auto* transportPtr = transport.get();
        auto dbg = MakeDirectBlockGroup(executor, std::move(transport));

        TPartitionDirectServiceMock service(true);
        auto initialReady = dbg->Run(TraceService.get(), &service);
        initialReady.Wait(WaitTimeout);
        UNIT_ASSERT(initialReady.HasValue());

        TString pendingBuffer(DefaultBlockSize, 'p');
        TGuardedSgList guardedSglist = MakeSgList(pendingBuffer);
        THostMask hosts;
        hosts.Set(1);
        hosts.Set(coordinatorHost);
        hosts.Set(4);

        auto pendingWrite = RunOnExecutor(
            executor,
            [&]
            {
                NThreading::TPromise<TDBGWriteBlocksToManyPBuffersResponse>
                    promise = NThreading::NewPromise<
                        TDBGWriteBlocksToManyPBuffersResponse>();
                auto future = promise.GetFuture();
                TDirectBlockGroup::TWriteBlocksToManyPBuffersCallback cb =
                    [promise = std::move(promise)]   //
                    (TDBGWriteBlocksToManyPBuffersResponse r) mutable
                {
                    promise.SetValue(std::move(r));
                };

                dbg->WriteBlocksToManyPBuffers(
                    0,   // VChunkIndex
                    coordinatorHost,
                    hosts,
                    TPBufferKey{.Generation = 1, .Lsn = 100},
                    TBlockRange16::WithLength(0, 3),
                    TDuration::Seconds(1),
                    guardedSglist,
                    TBlockChecksums(),
                    CreateTraceId(),
                    cb);
                return future;
            });
        pendingWrite.GetValue(WaitTimeout).GetValue(WaitTimeout);

        // The coordinator's PBuffer DDisk must be first in the request.
        const auto& pbuffers = transportPtr->GetPBufferIds();
        const auto& sentIds = transportPtr->LastWriteToManyPBuffersDiskIds;
        UNIT_ASSERT_VALUES_EQUAL(3, sentIds.size());
        UNIT_ASSERT_VALUES_EQUAL(
            pbuffers[coordinatorHost].NodeId,
            sentIds[0].GetNodeId());
        UNIT_ASSERT_VALUES_EQUAL(
            pbuffers[coordinatorHost].PDiskId,
            sentIds[0].GetPDiskId());
        UNIT_ASSERT_VALUES_EQUAL(
            pbuffers[coordinatorHost].DDiskSlotId,
            sentIds[0].GetDDiskSlotId());

        UNIT_ASSERT_VALUES_EQUAL(pbuffers[1].NodeId, sentIds[1].GetNodeId());
        UNIT_ASSERT_VALUES_EQUAL(pbuffers[1].PDiskId, sentIds[1].GetPDiskId());
        UNIT_ASSERT_VALUES_EQUAL(
            pbuffers[1].DDiskSlotId,
            sentIds[1].GetDDiskSlotId());

        UNIT_ASSERT_VALUES_EQUAL(pbuffers[4].NodeId, sentIds[2].GetNodeId());
        UNIT_ASSERT_VALUES_EQUAL(pbuffers[4].PDiskId, sentIds[2].GetPDiskId());
        UNIT_ASSERT_VALUES_EQUAL(
            pbuffers[4].DDiskSlotId,
            sentIds[2].GetDDiskSlotId());
    }

    Y_UNIT_TEST_F(ShouldAnswerEveryDiskOnIndirectUndelivery, TDBGFixture)
    {
        const auto coordinatorHost = THostIndex(2);

        auto executor = MakeExecutor();
        auto transport = std::make_shared<TStorageTransportMock>();
        transport->WriteToManyPBuffersUndelivered = true;
        auto dbg = MakeDirectBlockGroup(executor, std::move(transport));

        TPartitionDirectServiceMock service(true);
        auto initialReady = dbg->Run(TraceService.get(), &service);
        initialReady.Wait(WaitTimeout);
        UNIT_ASSERT(initialReady.HasValue());

        TString pendingBuffer(DefaultBlockSize, 'p');
        TGuardedSgList guardedSglist = MakeSgList(pendingBuffer);
        THostMask hosts;
        hosts.Set(1);
        hosts.Set(coordinatorHost);
        hosts.Set(3);

        auto pendingWrite = RunOnExecutor(
            executor,
            [&]
            {
                NThreading::TPromise<TDBGWriteBlocksToManyPBuffersResponse>
                    promise = NThreading::NewPromise<
                        TDBGWriteBlocksToManyPBuffersResponse>();
                auto future = promise.GetFuture();
                TDirectBlockGroup::TWriteBlocksToManyPBuffersCallback cb =
                    [promise = std::move(promise)]   //
                    (TDBGWriteBlocksToManyPBuffersResponse r) mutable
                {
                    promise.SetValue(std::move(r));
                };

                dbg->WriteBlocksToManyPBuffers(
                    0,   // VChunkIndex
                    coordinatorHost,
                    hosts,
                    TPBufferKey{.Generation = 1, .Lsn = 100},
                    TBlockRange16::WithLength(0, 3),
                    TDuration::Seconds(1),
                    guardedSglist,
                    TBlockChecksums(),
                    CreateTraceId(),
                    cb);
                return future;
            });
        auto writeResponse =
            pendingWrite.GetValue(WaitTimeout).GetValue(WaitTimeout);

        UNIT_ASSERT_VALUES_EQUAL(3, writeResponse.Responses.size());
        for (const auto& hostResponse: writeResponse.Responses) {
            if (hostResponse.HostIndex == coordinatorHost) {
                UNIT_ASSERT_VALUES_EQUAL_C(
                    E_FAIL,
                    hostResponse.Error.GetCode(),
                    FormatError(hostResponse.Error));
            } else {
                UNIT_ASSERT_C(
                    IsCoordinatorFailedError(hostResponse.Error),
                    FormatError(hostResponse.Error));
            }
        }

        // Coordinator host: the WriteToManyPBuffers inflight is drained and an
        // error is counted.
        {
            const auto& hostStat =
                dbg->GetOracle()->GetHostStatistics(coordinatorHost);
            const auto& errorsInfo = hostStat.GetErrorsInfo(TInstant::Now());
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                hostStat.InflightCount(EOperation::WriteToManyPBuffers));
            UNIT_ASSERT_VALUES_EQUAL(1, errorsInfo.ConsecutiveErrorCount);
        }
        // Non-coordinator hosts should not have errors or inflight changes.
        for (auto host: {THostIndex(1), THostIndex(3)}) {
            const auto& hostStat = dbg->GetOracle()->GetHostStatistics(host);
            const auto& errorsInfo = hostStat.GetErrorsInfo(TInstant::Now());
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                hostStat.InflightCount(EOperation::WriteToManyPBuffers));
            UNIT_ASSERT_VALUES_EQUAL(0, errorsInfo.ConsecutiveErrorCount);
        }
    }

    // BLOCKED at Connect: the stale tablet must suicide, mark the
    // session terminally broken, reject the pending read, and never reconnect.
    Y_UNIT_TEST_F(ShouldSuicideOnBlockedConnect, TDBGFixture)
    {
        auto executor = MakeExecutor();
        auto transport = std::make_shared<TStorageTransportMock>();
        auto* transportPtr = transport.get();

        const auto& ddisks = transportPtr->GetDDiskIds();
        // host[0] connect is deferred; hosts 1..4 connect immediately -> the
        // quorum (3 of 5) is reached without host[0].
        auto pendingConnect0 =
            transportPtr->SetPendingConnect(EConnectionType::DDisk, ddisks[0]);

        auto dbg = MakeDirectBlockGroup(executor, std::move(transport));

        TPartitionDirectServiceMock service(true);
        auto initialReady = dbg->Run(TraceService.get(), &service);
        initialReady.Wait(WaitTimeout);
        UNIT_ASSERT(initialReady.HasValue());

        // Snapshot connect attempts on host[0] before BLOCKED is delivered.
        const size_t connectsBefore =
            transportPtr
                ->GetConnectCredentials(EConnectionType::DDisk, ddisks[0])
                .size();

        // Read on the still-connecting host[0] suspends in WaitForSessionLock.
        const auto range = TBlockRange16::WithLength(0, 1);
        TString pendingBuffer(DefaultBlockSize, 'p');
        auto pendingRead = RunOnExecutor(
            executor,
            [&]
            {
                return dbg->ReadBlocksFromDDisk(
                    0,
                    0,
                    range,
                    MakeSgList(pendingBuffer),
                    CreateTraceId());
            });

        auto inFlightRead = WaitFuture(executor, pendingRead, WaitTimeout);
        DoAllExecutorAndRuntimeWork(executor);
        UNIT_ASSERT(!inFlightRead.HasValue());

        // Resolve the connect with BLOCKED -> stale generation, suicide.
        pendingConnect0.SetValue(TStorageTransportMock::MakeConnectResult(
            1,
            NKikimrBlobStorage::NDDisk::TReplyStatus::BLOCKED));

        // The suspended read is rejected once the session becomes Broken.
        auto response = WaitFuture(executor, inFlightRead, WaitTimeout);
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response.Error.GetCode());

        const auto state = GetBlockedDetected(executor, dbg, 0, WaitTimeout);
        UNIT_ASSERT(state.DDiskSessionBroken);
        UNIT_ASSERT(state.BlockedGenerationDetected);

        UNIT_ASSERT_VALUES_EQUAL(1, service.BlockedGenerationCount);
        UNIT_ASSERT(service.LastBlockedReason.Contains("Connect"));
        UNIT_ASSERT(service.LastBlockedReason.Contains("BLOCKED"));

        // No reconnect was issued for host[0].
        const size_t connectsAfter =
            transportPtr
                ->GetConnectCredentials(EConnectionType::DDisk, ddisks[0])
                .size();
        UNIT_ASSERT_VALUES_EQUAL(connectsBefore, connectsAfter);
    }

    // BLOCKED on a regular DDisk write: the response is rejected and the
    // instance suicides.
    Y_UNIT_TEST_F(ShouldSuicideOnBlockedWrite, TDBGFixture)
    {
        auto executor = MakeExecutor();
        auto transport = std::make_shared<TStorageTransportMock>();
        transport->WriteToDDiskStatus =
            NKikimrBlobStorage::NDDisk::TReplyStatus::BLOCKED;
        auto dbg = MakeDirectBlockGroup(executor, std::move(transport));

        TPartitionDirectServiceMock service(true);
        auto initialReady = dbg->Run(TraceService.get(), &service);
        initialReady.Wait(WaitTimeout);
        UNIT_ASSERT(initialReady.HasValue());

        const auto range = TBlockRange16::WithLength(0, 1);
        TString writeBuffer(DefaultBlockSize, 'w');
        auto pendingWrite = RunOnExecutor(
            executor,
            [&]
            {
                return dbg->WriteBlocksToDDisk(
                    0,
                    0,
                    range,
                    MakeSgList(writeBuffer),
                    TBlockChecksums(),
                    CreateTraceId());
            });
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            GetResponse(pendingWrite).Error.GetCode());

        const auto state = GetBlockedDetected(executor, dbg, 0, WaitTimeout);
        UNIT_ASSERT(state.DDiskSessionBroken);
        UNIT_ASSERT(state.BlockedGenerationDetected);

        UNIT_ASSERT_VALUES_EQUAL(1, service.BlockedGenerationCount);
        UNIT_ASSERT(service.LastBlockedReason.Contains("WriteToDDisk"));
    }

    // BLOCKED on a regular DDisk read: same terminal reaction as write.
    Y_UNIT_TEST_F(ShouldSuicideOnBlockedRead, TDBGFixture)
    {
        auto executor = MakeExecutor();
        auto transport = std::make_shared<TStorageTransportMock>();
        transport->ReadFromDDiskStatus =
            NKikimrBlobStorage::NDDisk::TReplyStatus::BLOCKED;
        auto* transportPtr = transport.get();
        auto dbg = MakeDirectBlockGroup(executor, std::move(transport));

        TPartitionDirectServiceMock service(true);
        auto initialReady = dbg->Run(TraceService.get(), &service);
        initialReady.Wait(WaitTimeout);
        UNIT_ASSERT(initialReady.HasValue());

        const auto range = TBlockRange16::WithLength(0, 1);
        TString readBuffer(DefaultBlockSize, 'r');
        auto pendingRead = RunOnExecutor(
            executor,
            [&]
            {
                return dbg->ReadBlocksFromDDisk(
                    0,
                    0,
                    range,
                    MakeSgList(readBuffer),
                    CreateTraceId());
            });
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            GetResponse(pendingRead).Error.GetCode());

        const auto state = GetBlockedDetected(executor, dbg, 0, WaitTimeout);
        UNIT_ASSERT(state.DDiskSessionBroken);
        UNIT_ASSERT(state.BlockedGenerationDetected);

        UNIT_ASSERT_VALUES_EQUAL(1, service.BlockedGenerationCount);
        UNIT_ASSERT(service.LastBlockedReason.Contains("ReadFromDDisk"));

        // The DDisk was connected before BLOCKED. Its old successful connect
        // result must not cause another attempt to wait for the session.
        const TVector<TPBufferSegment> segments{
            {TPBufferKey{.Generation = 1, .Lsn = 100},
             TBlockRange16::WithLength(0, 1)},
            {TPBufferKey{.Generation = 1, .Lsn = 101},
             TBlockRange16::WithLength(1, 1)}};

        struct TRequests
        {
            TFuture<TDBGReadBlocksResponse> Read;
            TFuture<TDBGReadBlocksResponse> ReadFromOtherHost;
            TFuture<TDBGWriteBlocksResponse> Write;
            TFuture<TDBGFlushResponse> Flush;
            bool AllPending = false;
        };

        const auto requests =
            RunOnExecutor(
                executor,
                [&]
                {
                    // A read through the transport on a still-connected host
                    // would succeed, even though the tablet is now blocked.
                    transportPtr->ReadFromDDiskStatus =
                        NKikimrBlobStorage::NDDisk::TReplyStatus::OK;
                    TRequests result{
                        .Read = dbg->ReadBlocksFromDDisk(
                            0,
                            0,
                            range,
                            MakeSgList(readBuffer),
                            CreateTraceId()),
                        .ReadFromOtherHost = dbg->ReadBlocksFromDDisk(
                            0,
                            1,
                            range,
                            MakeSgList(readBuffer),
                            CreateTraceId()),
                        .Write = dbg->WriteBlocksToDDisk(
                            0,
                            0,
                            range,
                            MakeSgList(readBuffer),
                            TBlockChecksums(),
                            CreateTraceId()),
                        .Flush = dbg->SyncWithPBuffer(
                            0,
                            1,
                            0,
                            segments,
                            CreateTraceId())};
                    result.AllPending = !result.Read.HasValue() &&
                                        !result.ReadFromOtherHost.HasValue() &&
                                        !result.Write.HasValue() &&
                                        !result.Flush.HasValue();
                    return result;
                })
                .GetValue(WaitTimeout);

        UNIT_ASSERT(requests.AllPending);
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            requests.Read.GetValue(WaitTimeout).Error.GetCode());
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            requests.ReadFromOtherHost.GetValue(WaitTimeout).Error.GetCode());
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            requests.Write.GetValue(WaitTimeout).Error.GetCode());
        const auto& flush = requests.Flush.GetValue(WaitTimeout);
        UNIT_ASSERT_VALUES_EQUAL(segments.size(), flush.Errors.size());
        for (const auto& error: flush.Errors) {
            UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, error.GetCode());
        }
        UNIT_ASSERT_VALUES_EQUAL(1, service.BlockedGenerationCount);
    }

    Y_UNIT_TEST_F(
        ShouldIgnoreRelayedBrokenAfterPBufferReconnect,
        TRelayedBrokenFixture)
    {
        CheckRelayedBroken(ESendTime::BeforeReconnect);
    }

    Y_UNIT_TEST_F(
        ShouldIgnoreRelayedBrokenSentDuringPBufferReconnect,
        TRelayedBrokenFixture)
    {
        CheckRelayedBroken(ESendTime::DuringReconnect);
    }

    Y_UNIT_TEST_F(ShouldAttributeBrokenCrossNodeFlushToFailedHost, TDBGFixture)
    {
        using TReplyStatus = TStorageTransportMock::TReplyStatus;
        const auto pbufferHost = THostIndex(1);
        const auto ddiskHost = THostIndex(2);
        const TVector<TPBufferSegment> segments = {
            TPBufferSegment(
                TPBufferKey{.Generation = 1, .Lsn = 100},
                TBlockRange16::WithLength(0, 3)),
            TPBufferSegment(
                TPBufferKey{.Generation = 1, .Lsn = 101},
                TBlockRange16::WithLength(3, 3))};

        for (const bool sourceBroken: {true, false}) {
            auto transport = std::make_shared<TSyncResultTransportMock>();
            transport->SyncResult.SetStatus(
                sourceBroken ? TReplyStatus::ERROR : TReplyStatus::BROKEN);
            transport->SyncResult.AddSegmentResults()->SetStatus(
                sourceBroken ? TReplyStatus::OK : TReplyStatus::BROKEN);
            transport->SyncResult.AddSegmentResults()->SetStatus(
                TReplyStatus::BROKEN);

            auto executor = MakeExecutor();
            TPartitionDirectServiceMock service(true);
            auto dbg = MakeDirectBlockGroup(executor, std::move(transport));
            auto initialReady = dbg->Run(TraceService.get(), &service);
            initialReady.Wait(WaitTimeout);
            UNIT_ASSERT(initialReady.HasValue());

            auto pendingFlush = RunOnExecutor(
                executor,
                [&]
                {
                    return dbg->SyncWithPBuffer(
                        10,
                        pbufferHost,
                        ddiskHost,
                        segments,
                        CreateTraceId());
                });
            const auto response = GetResponse(pendingFlush);
            UNIT_ASSERT_VALUES_EQUAL(2, response.Errors.size());
            UNIT_ASSERT_VALUES_EQUAL(
                sourceBroken ? S_OK : E_INVALID_STATE,
                response.Errors[0].GetCode());
            UNIT_ASSERT(IsDeviceBrokenError(response.Errors[1]));

            const auto failedHost = sourceBroken ? pbufferHost : ddiskHost;
            const auto healthyHost = sourceBroken ? ddiskHost : pbufferHost;
            UNIT_ASSERT_VALUES_EQUAL(
                1,
                service.PersistHostHealthRequests.size());
            UNIT_ASSERT_VALUES_EQUAL(
                failedHost,
                service.PersistHostHealthRequests[0].HostIndex);
            UNIT_ASSERT(
                service.PersistHostHealthRequests[0].NewHealth ==
                EHostHealth::Broken);

            const auto& failedHostStats =
                dbg->GetOracle()->GetHostStatistics(failedHost);
            const auto& healthyHostStats =
                dbg->GetOracle()->GetHostStatistics(healthyHost);
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                failedHostStats.InflightCount(EOperation::FlushCrossNode));
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                healthyHostStats.InflightCount(EOperation::FlushCrossNode));
            const auto now = TInstant::Now();
            UNIT_ASSERT_VALUES_EQUAL(
                1,
                failedHostStats.GetErrorsInfo(now).ConsecutiveErrorCount);
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                healthyHostStats.GetErrorsInfo(now).ConsecutiveErrorCount);
        }
    }

    // BLOCKED on SyncWithPBuffer: the DDisk receiver is stale. All segments
    // are rejected and the suicide is attributed to the DDisk host.
    Y_UNIT_TEST_F(ShouldSuicideOnBlockedSyncWithPBuffer, TDBGFixture)
    {
        const auto pbufferHost = THostIndex(1);
        const auto ddiskHost = THostIndex(2);

        auto executor = MakeExecutor();
        auto transport = std::make_shared<TStorageTransportMock>();
        transport->SyncWithPBufferStatus =
            NKikimrBlobStorage::NDDisk::TReplyStatus::BLOCKED;
        auto dbg = MakeDirectBlockGroup(executor, std::move(transport));

        TPartitionDirectServiceMock service(true);
        auto initialReady = dbg->Run(TraceService.get(), &service);
        initialReady.Wait(WaitTimeout);
        UNIT_ASSERT(initialReady.HasValue());

        auto pendingFlush = RunOnExecutor(
            executor,
            [&]
            {
                TVector<TPBufferSegment> segments;
                segments.push_back(TPBufferSegment(
                    TPBufferKey{.Generation = 1, .Lsn = 100},
                    TBlockRange16::WithLength(0, 3)));

                return dbg->SyncWithPBuffer(
                    10,
                    pbufferHost,
                    ddiskHost,
                    segments,
                    CreateTraceId());
            });
        auto flushResponse =
            pendingFlush.GetValue(WaitTimeout).GetValue(WaitTimeout);

        UNIT_ASSERT_VALUES_EQUAL(1, flushResponse.Errors.size());
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, flushResponse.Errors[0].GetCode());

        const auto state =
            GetBlockedDetected(executor, dbg, ddiskHost, WaitTimeout);
        UNIT_ASSERT(state.DDiskSessionBroken);
        UNIT_ASSERT(state.BlockedGenerationDetected);

        UNIT_ASSERT_VALUES_EQUAL(1, service.BlockedGenerationCount);
        UNIT_ASSERT(service.LastBlockedReason.Contains("SyncWithPBuffer"));
    }

    // Idempotency: several BLOCKED responses across hosts trigger the
    // suicide (OnBlockedGeneration) exactly once.
    Y_UNIT_TEST_F(ShouldTriggerSuicideOnceOnMultipleBlocked, TDBGFixture)
    {
        auto executor = MakeExecutor();
        auto transport = std::make_shared<TStorageTransportMock>();
        const auto& ddisks = transport->GetDDiskIds();
        auto firstReply = transport->SetPendingWriteToDDisk(
            EConnectionType::DDisk,
            ddisks[0]);
        auto secondReply = transport->SetPendingWriteToDDisk(
            EConnectionType::DDisk,
            ddisks[1]);
        auto dbg = MakeDirectBlockGroup(executor, std::move(transport));

        TPartitionDirectServiceMock service(true);
        auto initialReady = dbg->Run(TraceService.get(), &service);
        initialReady.Wait(WaitTimeout);
        UNIT_ASSERT(initialReady.HasValue());

        const auto range = TBlockRange16::WithLength(0, 1);
        TString writeBuffer(DefaultBlockSize, 'w');
        const auto writes =
            RunOnExecutor(
                executor,
                [&]
                {
                    TVector<TFuture<TDBGWriteBlocksResponse>> requests;
                    for (THostIndex host: {THostIndex(0), THostIndex(1)}) {
                        requests.push_back(dbg->WriteBlocksToDDisk(
                            0,
                            host,
                            range,
                            MakeSgList(writeBuffer),
                            TBlockChecksums(),
                            CreateTraceId()));
                    }
                    return requests;
                })
                .GetValue(WaitTimeout);
        for (const auto& write: writes) {
            UNIT_ASSERT(!write.HasValue());
        }

        const auto makeBlockedReply = []
        {
            NKikimrBlobStorage::NDDisk::TEvWriteResult result;
            result.SetStatus(NKikimrBlobStorage::NDDisk::TReplyStatus::BLOCKED);
            return result;
        };
        firstReply.SetValue(makeBlockedReply());
        secondReply.SetValue(makeBlockedReply());

        for (const auto& write: writes) {
            UNIT_ASSERT_VALUES_EQUAL(
                E_REJECTED,
                write.GetValue(WaitTimeout).Error.GetCode());
        }

        // Barrier on the executor to make sure all callbacks have run.
        const auto state = GetBlockedDetected(executor, dbg, 0, WaitTimeout);
        UNIT_ASSERT(state.DDiskSessionBroken);
        UNIT_ASSERT(state.BlockedGenerationDetected);

        UNIT_ASSERT_VALUES_EQUAL(1, service.BlockedGenerationCount);
    }

    // After BLOCKED no reconnect is issued even on an IC disconnect.
    Y_UNIT_TEST_F(ShouldNotReconnectAfterBlocked, TDBGFixture)
    {
        auto executor = MakeExecutor();
        auto transport = std::make_shared<TStorageTransportMock>();
        auto* transportPtr = transport.get();

        const auto& ddisks = transportPtr->GetDDiskIds();
        auto pendingConnect0 =
            transportPtr->SetPendingConnect(EConnectionType::DDisk, ddisks[0]);

        auto dbg = MakeDirectBlockGroup(executor, std::move(transport));

        TPartitionDirectServiceMock service(true);
        auto initialReady = dbg->Run(TraceService.get(), &service);
        initialReady.Wait(WaitTimeout);
        UNIT_ASSERT(initialReady.HasValue());

        pendingConnect0.SetValue(TStorageTransportMock::MakeConnectResult(
            1,
            NKikimrBlobStorage::NDDisk::TReplyStatus::BLOCKED));

        const auto state = GetBlockedDetected(executor, dbg, 0, WaitTimeout);
        UNIT_ASSERT(state.BlockedGenerationDetected);

        const size_t connectsBefore =
            transportPtr
                ->GetConnectCredentials(EConnectionType::DDisk, ddisks[0])
                .size();

        transportPtr->FireDisconnect(
            EConnectionType::DDisk,
            ddisks[0],
            ddisks[0].NodeId);
        // Drain OnNodeDisconnected and any (suppressed) reconnect.
        DrainExecutor(executor);
        DrainExecutor(executor);

        const size_t connectsAfter =
            transportPtr
                ->GetConnectCredentials(EConnectionType::DDisk, ddisks[0])
                .size();
        UNIT_ASSERT_VALUES_EQUAL(connectsBefore, connectsAfter);
    }

    // A non-BLOCKED connect failure on DDisk (e.g. ERROR/unavailable) must NOT
    // be terminal: the session is reset and a fresh Connect is retried with the
    // next seq_no.
    Y_UNIT_TEST_F(ShouldReconnectDDiskOnNonBlockedConnectError, TDBGFixture)
    {
        auto executor = MakeExecutor();
        auto transport = std::make_shared<TStorageTransportMock>();
        auto* transportPtr = transport.get();

        const auto& ddisks = transportPtr->GetDDiskIds();
        // host[0] connect is deferred; hosts 1..4 connect immediately -> the
        // quorum (3 of 5) is reached without host[0].
        auto pendingConnect0 =
            transportPtr->SetPendingConnect(EConnectionType::DDisk, ddisks[0]);

        auto dbg = MakeDirectBlockGroup(executor, std::move(transport));
        auto initialReady = RunAndGetInitialReady(dbg, false);
        WaitReady(executor, initialReady);

        // Only the first (initial) connect attempt was issued for host[0].
        const size_t connectsBefore =
            transportPtr
                ->GetConnectCredentials(EConnectionType::DDisk, ddisks[0])
                .size();
        UNIT_ASSERT_VALUES_EQUAL(1, connectsBefore);

        // Arm the next (reconnect) Connect for host[0] before delivering the
        // failure.
        auto reconnectPending =
            transportPtr->SetPendingConnect(EConnectionType::DDisk, ddisks[0]);

        // Resolve the in-flight connect with a non-BLOCKED error.
        pendingConnect0.SetValue(TStorageTransportMock::MakeConnectResult(
            1,
            NKikimrBlobStorage::NDDisk::TReplyStatus::ERROR));

        // Drain OnConnectResponse (queues the reconnect) then the
        // reconnect itself (issues a fresh Connect).
        DrainExecutor(executor);
        DrainExecutor(executor);

        // A reconnect Connect was issued and carries the next seq_no (=2).
        const auto credentials = transportPtr->GetConnectCredentials(
            EConnectionType::DDisk,
            ddisks[0]);
        UNIT_ASSERT_VALUES_EQUAL(connectsBefore + 1, credentials.size());
        UNIT_ASSERT_VALUES_EQUAL(2, credentials.back().DDiskSessionSeqNo);

        // No suicide on a non-BLOCKED connect error.
        UNIT_ASSERT_VALUES_EQUAL(0, Service->BlockedGenerationCount);
        {
            const auto state =
                GetBlockedDetected(executor, dbg, 0, WaitTimeout);
            UNIT_ASSERT(!state.DDiskSessionBroken);
            UNIT_ASSERT(!state.BlockedGenerationDetected);
        }

        // The retry succeeds -> the session is confirmed at seq_no=2.
        reconnectPending.SetValue(TStorageTransportMock::MakeConnectResult());
        DrainExecutor(executor);

        const auto seqNos = ReadAllDDiskSeqNos(executor, dbg, WaitTimeout);
        UNIT_ASSERT_VALUES_EQUAL(2, seqNos[0]);
        UNIT_ASSERT_VALUES_EQUAL(0, Service->BlockedGenerationCount);
    }

    Y_UNIT_TEST_F(ShouldMarkBrokenPBufferDuringStartup, TDBGFixture)
    {
        using TReplyStatus = TStorageTransportMock::TReplyStatus;
        for (const bool failConnect: {true, false}) {
            auto executor = MakeExecutor();
            auto transport = std::make_shared<TStorageTransportMock>();
            const auto id = transport->GetPBufferIds().front();
            auto connect =
                transport->SetPendingConnect(EConnectionType::PBuffer, id);
            auto listing = NewPromise<TListPersistentBufferResult>();
            transport->ListResponsesByPBufferId[id] = listing.GetFuture();

            auto dbg = MakeDirectBlockGroup(executor, transport);
            auto ready = RunAndGetInitialReady(dbg, true);
            WaitReady(executor, ready);
            auto restored = RunOnExecutor(
                                executor,
                                [dbg] { return dbg->RestoreDBGPBuffers(0); })
                                .GetValue(WaitTimeout);
            DrainExecutor(executor);
            connect.SetValue(TStorageTransportMock::MakeConnectResult(
                1,
                failConnect ? TReplyStatus::BROKEN : TReplyStatus::OK));
            if (!failConnect) {
                TListPersistentBufferResult result;
                result.SetStatus(TReplyStatus::BROKEN);
                listing.SetValue(std::move(result));
            }
            DrainExecutor(executor);
            DrainExecutor(executor);

            // Mark only the failed host and never publish a partial restore.
            UNIT_ASSERT_VALUES_EQUAL(
                1,
                Service->PersistHostHealthRequests.size());
            const auto& request = Service->PersistHostHealthRequests.front();
            UNIT_ASSERT_VALUES_EQUAL(0, request.HostIndex);
            UNIT_ASSERT(request.NewHealth == EHostHealth::Broken);
            UNIT_ASSERT_VALUES_EQUAL(
                failConnect ? 0u : 1u,
                CountListRequests(*transport, id));
            UNIT_ASSERT(!restored.HasValue());
        }
    }

    // A non-BLOCKED connect failure on PBuffer is retried the same way. PBuffer
    // has no session/lock, so only the reconnect (a fresh Connect) is asserted,
    // and no suicide happens.
    Y_UNIT_TEST_F(ShouldReconnectPBufferOnNonBlockedConnectError, TDBGFixture)
    {
        auto executor = MakeExecutor();
        auto transport = std::make_shared<TStorageTransportMock>();
        auto* transportPtr = transport.get();

        const auto& pbuffers = transportPtr->GetPBufferIds();
        // PBuffer[0] connect is deferred; the rest connect immediately -> the
        // PBuffer quorum is reached without PBuffer[0]. All DDisks connect
        // immediately -> locked quorum is reached too.
        auto pendingConnect0 = transportPtr->SetPendingConnect(
            EConnectionType::PBuffer,
            pbuffers[0]);

        auto dbg = MakeDirectBlockGroup(executor, std::move(transport));
        auto initialReady = RunAndGetInitialReady(dbg, false);
        WaitReady(executor, initialReady);

        // Only the first (initial) connect attempt was issued for PBuffer[0].
        const size_t connectsBefore =
            transportPtr
                ->GetConnectCredentials(EConnectionType::PBuffer, pbuffers[0])
                .size();
        UNIT_ASSERT_VALUES_EQUAL(1, connectsBefore);

        // Arm the next (reconnect) Connect for PBuffer[0] before delivering the
        // failure.
        auto reconnectPending = transportPtr->SetPendingConnect(
            EConnectionType::PBuffer,
            pbuffers[0]);

        // Resolve the in-flight PBuffer connect with a non-BLOCKED error.
        pendingConnect0.SetValue(TStorageTransportMock::MakeConnectResult(
            1,
            NKikimrBlobStorage::NDDisk::TReplyStatus::ERROR));

        // Drain OnConnectResponse (queues the reconnect) then the
        // reconnect itself (issues a fresh Connect).
        DrainExecutor(executor);
        DrainExecutor(executor);

        // A reconnect Connect was issued for PBuffer[0].
        const size_t connectsAfter =
            transportPtr
                ->GetConnectCredentials(EConnectionType::PBuffer, pbuffers[0])
                .size();
        UNIT_ASSERT_VALUES_EQUAL(connectsBefore + 1, connectsAfter);

        // A PBuffer connect error never triggers a suicide.
        UNIT_ASSERT_VALUES_EQUAL(0, Service->BlockedGenerationCount);

        // The retry succeeds without any crash/suicide.
        reconnectPending.SetValue(TStorageTransportMock::MakeConnectResult());
        DrainExecutor(executor);
        UNIT_ASSERT_VALUES_EQUAL(0, Service->BlockedGenerationCount);
    }

    // A PBuffer deactivates the connection when its interconnect session is
    // lost, so the old token is rejected. An IC disconnect on a PBuffer must
    // therefore trigger a fresh Connect, and the token from its result must
    // replace the old one. The DDisk of the same host is not reconnected.
    Y_UNIT_TEST_F(ShouldReconnectPBufferOnNodeDisconnect, TDBGFixture)
    {
        auto executor = MakeExecutor();
        auto transport = std::make_shared<TStorageTransportMock>();
        auto* transportPtr = transport.get();

        const auto& ddisks = transportPtr->GetDDiskIds();
        const auto& pbuffers = transportPtr->GetPBufferIds();

        const NDDisk::TConnectionToken firstToken{1, 11};
        const NDDisk::TConnectionToken secondToken{2, 22};

        auto firstConnect = transportPtr->SetPendingConnect(
            EConnectionType::PBuffer,
            pbuffers[0]);

        auto dbg = MakeDirectBlockGroup(executor, std::move(transport));
        auto initialReady = RunAndGetInitialReady(dbg, false);
        WaitReady(executor, initialReady);

        firstConnect.SetValue(MakeConnectResultWithToken(firstToken));
        DrainExecutor(executor);

        AssertConnectionToken(
            executor,
            dbg,
            EConnectionType::PBuffer,
            firstToken);

        UNIT_ASSERT_VALUES_EQUAL(
            1,
            transportPtr
                ->GetConnectCredentials(EConnectionType::PBuffer, pbuffers[0])
                .size());
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            transportPtr
                ->GetConnectCredentials(EConnectionType::DDisk, ddisks[0])
                .size());

        // Defer the reconnect of PBuffer[0].
        auto secondConnect = transportPtr->SetPendingConnect(
            EConnectionType::PBuffer,
            pbuffers[0]);

        transportPtr->FireDisconnect(
            EConnectionType::PBuffer,
            pbuffers[0],
            pbuffers[0].NodeId);
        // drain OnNodeDisconnected and queue reconnect
        DrainExecutor(executor);
        // drain reconnect
        DrainExecutor(executor);

        // A reconnect Connect was issued for PBuffer[0]; PBuffer has no
        // session seq_no.
        const auto credentials = transportPtr->GetConnectCredentials(
            EConnectionType::PBuffer,
            pbuffers[0]);
        UNIT_ASSERT_VALUES_EQUAL(2, credentials.size());
        UNIT_ASSERT_VALUES_EQUAL(0, credentials.back().DDiskSessionSeqNo);

        // The DDisk of the same host keeps its session.
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            transportPtr
                ->GetConnectCredentials(EConnectionType::DDisk, ddisks[0])
                .size());
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            GetDDiskSessionSeqNo(executor, dbg, 0, WaitTimeout));

        secondConnect.SetValue(MakeConnectResultWithToken(secondToken));
        DrainExecutor(executor);

        // Further PBuffer requests carry the token of the new connection.
        AssertConnectionToken(
            executor,
            dbg,
            EConnectionType::PBuffer,
            secondToken);

        UNIT_ASSERT_VALUES_EQUAL(0, Service->BlockedGenerationCount);
    }

    // The transport reports a disconnect for every completed connect attempt,
    // failed ones included. After a failed connect and its successful retry,
    // one IC disconnect resolves the disconnect futures of both attempts, and
    // only the current attempt's may start a reconnect: two concurrent
    // reconnects would resolve the same connect promise twice.
    Y_UNIT_TEST_F(
        ShouldReconnectOnceAfterFailedConnectAndDisconnect,
        TDBGFixture)
    {
        for (const auto connectionType:
             {EConnectionType::PBuffer, EConnectionType::DDisk})
        {
            auto executor = MakeExecutor();
            auto transport = std::make_shared<TStorageTransportMock>();
            auto* transportPtr = transport.get();

            const auto hostId = connectionType == EConnectionType::DDisk
                                    ? transportPtr->GetDDiskIds()[0]
                                    : transportPtr->GetPBufferIds()[0];
            const auto connectCount = [&]
            {
                return transportPtr
                    ->GetConnectCredentials(connectionType, hostId)
                    .size();
            };

            auto firstConnect =
                transportPtr->SetPendingConnect(connectionType, hostId);

            auto dbg = MakeDirectBlockGroup(executor, std::move(transport));
            auto initialReady = RunAndGetInitialReady(dbg, false);
            WaitReady(executor, initialReady);
            UNIT_ASSERT_VALUES_EQUAL(1, connectCount());

            // The first attempt fails and its retry succeeds.
            auto secondConnect =
                transportPtr->SetPendingConnect(connectionType, hostId);
            firstConnect.SetValue(TStorageTransportMock::MakeConnectResult(
                1,
                NKikimrBlobStorage::NDDisk::TReplyStatus::ERROR));
            DrainExecutor(executor);
            DrainExecutor(executor);
            UNIT_ASSERT_VALUES_EQUAL(2, connectCount());
            secondConnect.SetValue(TStorageTransportMock::MakeConnectResult());
            DrainExecutor(executor);

            // The disconnect resolves the disconnect futures of both attempts.
            auto thirdConnect =
                transportPtr->SetPendingConnect(connectionType, hostId);
            transportPtr->FireDisconnect(connectionType, hostId, hostId.NodeId);
            // drain OnNodeDisconnected and queue reconnect
            DrainExecutor(executor);
            // drain reconnect
            DrainExecutor(executor);
            UNIT_ASSERT_VALUES_EQUAL_C(
                3,
                connectCount(),
                "a single reconnect is expected");

            const NDDisk::TConnectionToken token{3, 33};
            thirdConnect.SetValue(MakeConnectResultWithToken(token));
            DrainExecutor(executor);
            DrainExecutor(executor);
            UNIT_ASSERT_VALUES_EQUAL(3, connectCount());

            AssertConnectionToken(executor, dbg, connectionType, token);
            UNIT_ASSERT_VALUES_EQUAL(0, Service->BlockedGenerationCount);
        }
    }

    // The startup listing of a PBuffer disconnected while connecting fails and
    // is asked again, and the PBuffer is listed once it is reconnected. An
    // unreachable node ends every connect attempt this way.
    Y_UNIT_TEST_F(ShouldRestorePBufferListedAfterReconnect, TDBGFixture)
    {
        auto executor = MakeExecutor();
        auto transport = std::make_shared<TStorageTransportMock>();
        auto* transportPtr = transport.get();

        const auto& pbuffers = transportPtr->GetPBufferIds();
        const TPBufferKey key{.Generation = 1, .Lsn = 17};
        transportPtr->ListResponsesByPBufferId[pbuffers[0]] =
            MakeFuture(TStorageTransportMock::MakeListing({key}));

        auto firstConnect = transportPtr->SetPendingConnect(
            EConnectionType::PBuffer,
            pbuffers[0]);

        auto dbg = MakeDirectBlockGroup(executor, std::move(transport));
        auto initialReady = RunAndGetInitialReady(dbg, false);
        WaitReady(executor, initialReady);
        auto restored = RunOnExecutor(
                            executor,
                            [dbg] { return dbg->RestoreDBGPBuffers(0); })
                            .GetValue(WaitTimeout);

        auto secondConnect = transportPtr->SetPendingConnect(
            EConnectionType::PBuffer,
            pbuffers[0]);
        transportPtr->FireDisconnect(
            EConnectionType::PBuffer,
            pbuffers[0],
            pbuffers[0].NodeId);
        DrainExecutor(executor);
        DrainExecutor(executor);
        UNIT_ASSERT_VALUES_EQUAL(
            2,
            transportPtr
                ->GetConnectCredentials(EConnectionType::PBuffer, pbuffers[0])
                .size());
        UNIT_ASSERT_C(
            !restored.HasValue(),
            "the restore must wait for the listing of every PBuffer");

        secondConnect.SetValue(TStorageTransportMock::MakeConnectResult());
        const auto response = WaitFuture(executor, restored, WaitTimeout);
        UNIT_ASSERT_C(!HasError(response.Error), FormatError(response.Error));
        UNIT_ASSERT_VALUES_EQUAL(1, response.Meta.size());
        UNIT_ASSERT_VALUES_EQUAL(0, response.Meta[0].HostIndex);
        UNIT_ASSERT_VALUES_EQUAL(key.Lsn, response.Meta[0].PBufferKey.Lsn);
        Y_UNUSED(firstConnect);
    }

    Y_UNIT_TEST_F(ShouldIgnoreBrokenListingFromOldPBufferSession, TDBGFixture)
    {
        auto executor = MakeExecutor();
        auto transport = std::make_shared<TStorageTransportMock>();
        const auto id = transport->GetPBufferIds().front();
        auto oldListing = NewPromise<TListPersistentBufferResult>();
        transport->ListResponsesByPBufferId[id] = oldListing.GetFuture();

        auto dbg = MakeDirectBlockGroup(executor, transport);
        auto ready = RunAndGetInitialReady(dbg, false);
        WaitReady(executor, ready);
        auto restored = RunOnExecutor(
                            executor,
                            [dbg] { return dbg->RestoreDBGPBuffers(0); })
                            .GetValue(WaitTimeout);
        DrainExecutor(executor);
        UNIT_ASSERT_VALUES_EQUAL(1, CountListRequests(*transport, id));

        // Deliver the old failure only after a replacement session is ready.
        auto reconnect =
            transport->SetPendingConnect(EConnectionType::PBuffer, id);
        transport->FireDisconnect(EConnectionType::PBuffer, id, id.NodeId);
        DrainExecutor(executor);
        DrainExecutor(executor);
        UNIT_ASSERT_VALUES_EQUAL(
            2,
            transport->GetConnectCredentials(EConnectionType::PBuffer, id)
                .size());
        const NDDisk::TConnectionToken token{2, 22};
        reconnect.SetValue(MakeConnectResultWithToken(token));
        DrainExecutor(executor);
        AssertConnectionToken(executor, dbg, EConnectionType::PBuffer, token);

        transport->ListResponsesByPBufferId.erase(id);
        TListPersistentBufferResult failed;
        failed.SetStatus(TStorageTransportMock::TReplyStatus::BROKEN);
        oldListing.SetValue(std::move(failed));

        const auto response = WaitFuture(executor, restored, WaitTimeout);
        UNIT_ASSERT_C(!HasError(response.Error), FormatError(response.Error));
        UNIT_ASSERT_VALUES_EQUAL(2, CountListRequests(*transport, id));
        AssertLastListRequestToken(*transport, id, token);
        UNIT_ASSERT(Service->PersistHostHealthRequests.empty());
    }

    // A listing lost with its connection fails, and the PBuffer is listed
    // again over the re-established connection, with its token.
    Y_UNIT_TEST_F(
        ShouldListPBufferAgainOverReestablishedConnection,
        TDBGFixture)
    {
        auto executor = MakeExecutor();
        auto transport = std::make_shared<TStorageTransportMock>();
        auto* transportPtr = transport.get();

        const auto& pbuffers = transportPtr->GetPBufferIds();
        const TPBufferKey key{.Generation = 1, .Lsn = 17};
        auto lostListing = NewPromise<TListPersistentBufferResult>();
        transportPtr->ListResponsesByPBufferId[pbuffers[0]] =
            lostListing.GetFuture();

        auto dbg = MakeDirectBlockGroup(executor, std::move(transport));
        auto initialReady = RunAndGetInitialReady(dbg, false);
        WaitReady(executor, initialReady);
        auto restored = RunOnExecutor(
                            executor,
                            [dbg] { return dbg->RestoreDBGPBuffers(0); })
                            .GetValue(WaitTimeout);
        DrainExecutor(executor);
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            CountListRequests(*transportPtr, pbuffers[0]));

        auto reconnect = transportPtr->SetPendingConnect(
            EConnectionType::PBuffer,
            pbuffers[0]);
        // As the transport does, the disconnect is reported before the
        // requests of the lost session are rejected.
        RunOnExecutor(
            executor,
            [&]
            {
                transportPtr->ListResponsesByPBufferId[pbuffers[0]] =
                    MakeFuture(TStorageTransportMock::MakeListing({key}));
                transportPtr->FireDisconnect(
                    EConnectionType::PBuffer,
                    pbuffers[0],
                    pbuffers[0].NodeId);
                TListPersistentBufferResult rejected;
                rejected.SetStatus(
                    NKikimrBlobStorage::NDDisk::TReplyStatus::OUTDATED);
                lostListing.SetValue(std::move(rejected));
                return true;
            })
            .GetValue(WaitTimeout);
        DrainExecutor(executor);
        DrainExecutor(executor);
        UNIT_ASSERT_VALUES_EQUAL(
            2,
            transportPtr
                ->GetConnectCredentials(EConnectionType::PBuffer, pbuffers[0])
                .size());
        // The listing is asked again and waits for the reconnect.
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            CountListRequests(*transportPtr, pbuffers[0]));
        UNIT_ASSERT(!restored.HasValue());

        const NDDisk::TConnectionToken token{2, 22};
        reconnect.SetValue(MakeConnectResultWithToken(token));

        const auto response = WaitFuture(executor, restored, WaitTimeout);
        UNIT_ASSERT_C(!HasError(response.Error), FormatError(response.Error));
        UNIT_ASSERT_VALUES_EQUAL(1, response.Meta.size());
        UNIT_ASSERT_VALUES_EQUAL(0, response.Meta[0].HostIndex);
        UNIT_ASSERT_VALUES_EQUAL(key.Lsn, response.Meta[0].PBufferKey.Lsn);
        UNIT_ASSERT_VALUES_EQUAL(
            2,
            CountListRequests(*transportPtr, pbuffers[0]));
        AssertLastListRequestToken(*transportPtr, pbuffers[0], token);
    }

    // A host removed while the listing waits for its PBuffer connect fails its
    // listing and is not listed again: the restore is published without it,
    // and the late connect result is ignored.
    Y_UNIT_TEST_F(ShouldRestoreWithoutHostRemovedWhileConnecting, TDBGFixture)
    {
        auto executor = MakeExecutor();
        auto transport = std::make_shared<TStorageTransportMock>();
        auto* transportPtr = transport.get();

        const auto& pbuffers = transportPtr->GetPBufferIds();
        const TPBufferKey key{.Generation = 1, .Lsn = 17};
        transportPtr->ListResponsesByPBufferId[pbuffers[1]] =
            MakeFuture(TStorageTransportMock::MakeListing({key}));

        auto firstConnect = transportPtr->SetPendingConnect(
            EConnectionType::PBuffer,
            pbuffers[0]);

        auto dbg = MakeDirectBlockGroup(executor, std::move(transport));
        auto initialReady = RunAndGetInitialReady(dbg, false);
        WaitReady(executor, initialReady);
        auto restored = RunOnExecutor(
                            executor,
                            [dbg] { return dbg->RestoreDBGPBuffers(0); })
                            .GetValue(WaitTimeout);
        DrainExecutor(executor);
        UNIT_ASSERT(!restored.HasValue());

        RunOnExecutor(
            executor,
            [dbg]
            {
                dbg->OnRemoveHostSucceeded(0, 1);
                return true;
            })
            .GetValue(WaitTimeout);

        const auto response = WaitFuture(executor, restored, WaitTimeout);
        UNIT_ASSERT_C(!HasError(response.Error), FormatError(response.Error));
        UNIT_ASSERT_VALUES_EQUAL(1, response.Meta.size());
        UNIT_ASSERT_VALUES_EQUAL(1, response.Meta[0].HostIndex);
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            CountListRequests(*transportPtr, pbuffers[0]));

        firstConnect.SetValue(TStorageTransportMock::MakeConnectResult());
        DrainExecutor(executor);
        DrainExecutor(executor);
    }

    // A host removed while the listing waits for an earlier host fails its
    // listing when its turn comes and is not listed again.
    Y_UNIT_TEST_F(ShouldSkipHostRemovedDuringPBufferListing, TDBGFixture)
    {
        auto executor = MakeExecutor();
        auto transport = std::make_shared<TStorageTransportMock>();
        auto* transportPtr = transport.get();

        const auto& pbuffers = transportPtr->GetPBufferIds();
        const THostIndex removed = pbuffers.size() - 1;
        const TPBufferKey key{.Generation = 1, .Lsn = 17};
        transportPtr->ListResponsesByPBufferId[pbuffers[0]] =
            MakeFuture(TStorageTransportMock::MakeListing({key}));

        auto firstConnect = transportPtr->SetPendingConnect(
            EConnectionType::PBuffer,
            pbuffers[0]);

        auto dbg = MakeDirectBlockGroup(executor, std::move(transport));
        auto initialReady = RunAndGetInitialReady(dbg, false);
        WaitReady(executor, initialReady);
        auto restored = RunOnExecutor(
                            executor,
                            [dbg] { return dbg->RestoreDBGPBuffers(0); })
                            .GetValue(WaitTimeout);

        RunOnExecutor(
            executor,
            [dbg, removed]
            {
                dbg->OnRemoveHostSucceeded(removed, 1);
                return true;
            })
            .GetValue(WaitTimeout);
        firstConnect.SetValue(TStorageTransportMock::MakeConnectResult());

        const auto response = WaitFuture(executor, restored, WaitTimeout);
        UNIT_ASSERT_C(!HasError(response.Error), FormatError(response.Error));
        UNIT_ASSERT_VALUES_EQUAL(1, response.Meta.size());
        UNIT_ASSERT_VALUES_EQUAL(0, response.Meta[0].HostIndex);
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            CountListRequests(*transportPtr, pbuffers[removed]));
    }

    // A host removed after its PBuffer connect succeeded, but before the
    // listing waiting for that connect resumes, is not listed: the removal
    // leaves the successful connect in place.
    Y_UNIT_TEST_F(ShouldNotListHostRemovedAfterItsConnect, TDBGFixture)
    {
        auto executor = MakeExecutor();
        auto transport = std::make_shared<TStorageTransportMock>();
        auto* transportPtr = transport.get();

        const auto& pbuffers = transportPtr->GetPBufferIds();
        const TPBufferKey key{.Generation = 1, .Lsn = 17};
        transportPtr->ListResponsesByPBufferId[pbuffers[0]] =
            MakeFuture(TStorageTransportMock::MakeListing({key}));
        transportPtr->ListResponsesByPBufferId[pbuffers[1]] =
            MakeFuture(TStorageTransportMock::MakeListing({key}));

        auto firstConnect = transportPtr->SetPendingConnect(
            EConnectionType::PBuffer,
            pbuffers[0]);

        auto dbg = MakeDirectBlockGroup(executor, std::move(transport));
        auto initialReady = RunAndGetInitialReady(dbg, false);
        WaitReady(executor, initialReady);
        auto restored = RunOnExecutor(
                            executor,
                            [dbg] { return dbg->RestoreDBGPBuffers(0); })
                            .GetValue(WaitTimeout);
        DrainExecutor(executor);
        UNIT_ASSERT(!restored.HasValue());

        // The connect result is handled first and wakes the listing up, and
        // the removal is handled before the listing resumes.
        RunOnExecutor(
            executor,
            [&]
            {
                firstConnect.SetValue(
                    TStorageTransportMock::MakeConnectResult());
                auto removeHost = [dbg]
                {
                    dbg->OnRemoveHostSucceeded(0, 1);
                };
                executor->ExecuteSimple(std::move(removeHost));
                return true;
            })
            .GetValue(WaitTimeout);

        const auto response = WaitFuture(executor, restored, WaitTimeout);
        UNIT_ASSERT_C(!HasError(response.Error), FormatError(response.Error));
        UNIT_ASSERT_VALUES_EQUAL(1, response.Meta.size());
        UNIT_ASSERT_VALUES_EQUAL(1, response.Meta[0].HostIndex);
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            CountListRequests(*transportPtr, pbuffers[0]));
    }

    // A host removed while its listing is in flight is not restored from,
    // though its listing succeeds.
    Y_UNIT_TEST_F(ShouldNotRestoreFromHostRemovedDuringItsListing, TDBGFixture)
    {
        auto executor = MakeExecutor();
        auto transport = std::make_shared<TStorageTransportMock>();
        auto* transportPtr = transport.get();

        const auto& pbuffers = transportPtr->GetPBufferIds();
        const TPBufferKey key{.Generation = 1, .Lsn = 17};
        auto listing =
            NewPromise<TStorageTransportMock::TEvListPersistentBufferResult>();
        transportPtr->ListResponsesByPBufferId[pbuffers[0]] =
            listing.GetFuture();
        transportPtr->ListResponsesByPBufferId[pbuffers[1]] =
            MakeFuture(TStorageTransportMock::MakeListing({key}));

        auto dbg = MakeDirectBlockGroup(executor, std::move(transport));
        auto initialReady = RunAndGetInitialReady(dbg, false);
        WaitReady(executor, initialReady);
        auto restored = RunOnExecutor(
                            executor,
                            [dbg] { return dbg->RestoreDBGPBuffers(0); })
                            .GetValue(WaitTimeout);
        DrainExecutor(executor);
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            CountListRequests(*transportPtr, pbuffers[0]));
        UNIT_ASSERT(!restored.HasValue());

        RunOnExecutor(
            executor,
            [dbg]
            {
                dbg->OnRemoveHostSucceeded(0, 1);
                return true;
            })
            .GetValue(WaitTimeout);
        listing.SetValue(TStorageTransportMock::MakeListing({key}));

        const auto response = WaitFuture(executor, restored, WaitTimeout);
        UNIT_ASSERT_C(!HasError(response.Error), FormatError(response.Error));
        UNIT_ASSERT_VALUES_EQUAL(1, response.Meta.size());
        UNIT_ASSERT_VALUES_EQUAL(1, response.Meta[0].HostIndex);
    }

    // A blocked generation stops all reconnects, so the waiters of pending
    // connects, like the startup listing, are released.
    Y_UNIT_TEST_F(ShouldReleaseConnectWaitersOnBlockedGeneration, TDBGFixture)
    {
        auto executor = MakeExecutor();
        auto transport = std::make_shared<TStorageTransportMock>();
        auto* transportPtr = transport.get();

        const auto& ddisks = transportPtr->GetDDiskIds();
        const auto& pbuffers = transportPtr->GetPBufferIds();
        auto pendingDDisk1 =
            transportPtr->SetPendingConnect(EConnectionType::DDisk, ddisks[1]);
        auto pendingPBuffer0 = transportPtr->SetPendingConnect(
            EConnectionType::PBuffer,
            pbuffers[0]);

        auto dbg = MakeDirectBlockGroup(executor, std::move(transport));
        auto initialReady = RunAndGetInitialReady(dbg, false);
        WaitReady(executor, initialReady);
        auto restored = RunOnExecutor(
                            executor,
                            [dbg] { return dbg->RestoreDBGPBuffers(0); })
                            .GetValue(WaitTimeout);
        DrainExecutor(executor);
        UNIT_ASSERT(!restored.HasValue());

        pendingDDisk1.SetValue(TStorageTransportMock::MakeConnectResult(
            1,
            NKikimrBlobStorage::NDDisk::TReplyStatus::BLOCKED));
        DrainExecutor(executor);
        DrainExecutor(executor);
        UNIT_ASSERT_VALUES_EQUAL(1, Service->BlockedGenerationCount);

        const auto pbufferConnect = GetConnectFuture(
            executor,
            dbg,
            EConnectionType::PBuffer,
            0,
            WaitTimeout);
        UNIT_ASSERT(pbufferConnect.HasValue());
        UNIT_ASSERT(HasError(pbufferConnect.GetValue()));
        // The restore of a stale generation is not published.
        UNIT_ASSERT(!restored.HasValue());

        // The result of the abandoned connect is ignored.
        pendingPBuffer0.SetValue(TStorageTransportMock::MakeConnectResult());
        DrainExecutor(executor);
        DrainExecutor(executor);
    }

    // A host removed while its PBuffer was connecting is not a connected
    // PBuffer for the initial quorum.
    Y_UNIT_TEST_F(ShouldNotCountRemovedHostInPBufferQuorum, TDBGFixture)
    {
        constexpr ui32 hostCount = DirectBlockGroupHostCount + 1;

        auto executor = MakeExecutor();
        auto transport = std::make_shared<TStorageTransportMock>();
        auto* transportPtr = transport.get();
        const auto ddisks = MakeDDiskIds(100, hostCount);
        const auto pbuffers = MakeDDiskIds(200, hostCount);

        // Two PBuffers connect at once, one short of the quorum.
        TVector<TStorageTransportMock::TConnectPromise> pendingPBuffers;
        for (ui32 host = 0; host + 2 < hostCount; ++host) {
            pendingPBuffers.push_back(transportPtr->SetPendingConnect(
                EConnectionType::PBuffer,
                pbuffers[host]));
        }
        auto pendingDDisk =
            transportPtr->SetPendingConnect(EConnectionType::DDisk, ddisks[1]);

        auto dbg = MakeDirectBlockGroup(executor, transport, ddisks, pbuffers);
        auto initialReady = RunAndGetInitialReady(dbg, false);
        DrainExecutor(executor);
        UNIT_ASSERT(!initialReady.HasValue());

        RunOnExecutor(
            executor,
            [dbg]
            {
                dbg->OnRemoveHostSucceeded(0, 1);
                return true;
            })
            .GetValue(WaitTimeout);
        // A successful connect makes the group check its quorums again.
        pendingDDisk.SetValue(TStorageTransportMock::MakeConnectResult());
        DrainExecutor(executor);
        DrainExecutor(executor);
        UNIT_ASSERT(!initialReady.HasValue());

        pendingPBuffers[1].SetValue(TStorageTransportMock::MakeConnectResult());
        WaitReady(executor, initialReady);
    }

    // A host removed after its PBuffer connected is no longer a quorum member.
    Y_UNIT_TEST_F(
        ShouldNotCountHostRemovedAfterConnectInPBufferQuorum,
        TDBGFixture)
    {
        constexpr ui32 hostCount = DirectBlockGroupHostCount + 1;

        auto executor = MakeExecutor();
        auto transport = std::make_shared<TStorageTransportMock>();
        auto* transportPtr = transport.get();
        const auto ddisks = MakeDDiskIds(100, hostCount);
        const auto pbuffers = MakeDDiskIds(200, hostCount);

        // PBuffers 0, 4 and 5 connect at once and make the quorum; DDisks 4
        // and 5 lock, one short of the quorum.
        TVector<TStorageTransportMock::TConnectPromise> pendingDDisks;
        TVector<TStorageTransportMock::TConnectPromise> pendingPBuffers;
        for (ui32 host = 0; host + 2 < hostCount; ++host) {
            pendingDDisks.push_back(transportPtr->SetPendingConnect(
                EConnectionType::DDisk,
                ddisks[host]));
            if (host != 0) {
                pendingPBuffers.push_back(transportPtr->SetPendingConnect(
                    EConnectionType::PBuffer,
                    pbuffers[host]));
            }
        }

        auto dbg = MakeDirectBlockGroup(executor, transport, ddisks, pbuffers);
        auto initialReady = RunAndGetInitialReady(dbg, false);
        DrainExecutor(executor);
        UNIT_ASSERT(!initialReady.HasValue());

        RunOnExecutor(
            executor,
            [dbg]
            {
                dbg->OnRemoveHostSucceeded(0, 1);
                return true;
            })
            .GetValue(WaitTimeout);
        // DDisk 1 completes the locked quorum, but only two live PBuffers are
        // connected.
        pendingDDisks[1].SetValue(TStorageTransportMock::MakeConnectResult());
        DrainExecutor(executor);
        DrainExecutor(executor);
        UNIT_ASSERT(!initialReady.HasValue());

        // PBuffer 1.
        pendingPBuffers[0].SetValue(TStorageTransportMock::MakeConnectResult());
        WaitReady(executor, initialReady);
    }

    // A host removed after its DDisk locked is no longer a quorum member.
    Y_UNIT_TEST_F(ShouldNotCountHostRemovedAfterLockInLockedQuorum, TDBGFixture)
    {
        constexpr ui32 hostCount = DirectBlockGroupHostCount + 1;

        auto executor = MakeExecutor();
        auto transport = std::make_shared<TStorageTransportMock>();
        auto* transportPtr = transport.get();
        const auto ddisks = MakeDDiskIds(100, hostCount);
        const auto pbuffers = MakeDDiskIds(200, hostCount);

        // DDisks 0, 4 and 5 lock at once and make the quorum; PBuffers 4 and
        // 5 connect, one short of the quorum.
        TVector<TStorageTransportMock::TConnectPromise> pendingDDisks;
        TVector<TStorageTransportMock::TConnectPromise> pendingPBuffers;
        for (ui32 host = 0; host + 2 < hostCount; ++host) {
            if (host != 0) {
                pendingDDisks.push_back(transportPtr->SetPendingConnect(
                    EConnectionType::DDisk,
                    ddisks[host]));
            }
            pendingPBuffers.push_back(transportPtr->SetPendingConnect(
                EConnectionType::PBuffer,
                pbuffers[host]));
        }

        auto dbg = MakeDirectBlockGroup(executor, transport, ddisks, pbuffers);
        auto initialReady = RunAndGetInitialReady(dbg, false);
        DrainExecutor(executor);
        UNIT_ASSERT(!initialReady.HasValue());

        RunOnExecutor(
            executor,
            [dbg]
            {
                dbg->OnRemoveHostSucceeded(0, 1);
                return true;
            })
            .GetValue(WaitTimeout);
        // PBuffer 1 completes the PBuffer quorum, but only two live DDisks are
        // locked.
        pendingPBuffers[1].SetValue(TStorageTransportMock::MakeConnectResult());
        DrainExecutor(executor);
        DrainExecutor(executor);
        UNIT_ASSERT(!initialReady.HasValue());

        // DDisk 1.
        pendingDDisks[0].SetValue(TStorageTransportMock::MakeConnectResult());
        WaitReady(executor, initialReady);
    }

    // A reconnect scheduled before another host reports a blocked generation
    // must not connect the stale generation again.
    Y_UNIT_TEST_F(ShouldNotRunScheduledReconnectAfterBlocked, TDBGFixture)
    {
        auto executor = MakeExecutor();
        auto transport = std::make_shared<TStorageTransportMock>();
        auto* transportPtr = transport.get();

        const auto& ddisks = transportPtr->GetDDiskIds();
        const auto& pbuffers = transportPtr->GetPBufferIds();
        const auto connectCount = [&]
        {
            return transportPtr
                ->GetConnectCredentials(EConnectionType::PBuffer, pbuffers[0])
                .size();
        };

        auto pendingDDisk1 =
            transportPtr->SetPendingConnect(EConnectionType::DDisk, ddisks[1]);

        auto dbg = MakeDirectBlockGroup(executor, std::move(transport));
        auto initialReady = RunAndGetInitialReady(dbg, false);
        WaitReady(executor, initialReady);
        DrainExecutor(executor);
        UNIT_ASSERT_VALUES_EQUAL(1, connectCount());

        // The disconnect handler is queued first, then the BLOCKED connect
        // result, and only then the reconnect that the handler schedules.
        RunOnExecutor(
            executor,
            [&]
            {
                transportPtr->FireDisconnect(
                    EConnectionType::PBuffer,
                    pbuffers[0],
                    pbuffers[0].NodeId);
                pendingDDisk1.SetValue(TStorageTransportMock::MakeConnectResult(
                    1,
                    NKikimrBlobStorage::NDDisk::TReplyStatus::BLOCKED));
                return true;
            })
            .GetValue(WaitTimeout);
        DrainExecutor(executor);
        DrainExecutor(executor);

        UNIT_ASSERT_VALUES_EQUAL(1, Service->BlockedGenerationCount);
        UNIT_ASSERT_VALUES_EQUAL(1, connectCount());
    }

    // A disconnect handled after the connect succeeded, but before the listing
    // waiting for that connect resumes, resets the connection without failing
    // the waited future. The listing must not go out over the token of the
    // reset connection: it fails and is asked again over the re-established
    // connection.
    Y_UNIT_TEST_F(
        ShouldNotListPBufferOverConnectionResetDuringWait,
        TDBGFixture)
    {
        auto executor = MakeExecutor();
        auto transport = std::make_shared<TStorageTransportMock>();
        auto* transportPtr = transport.get();

        const auto& pbuffers = transportPtr->GetPBufferIds();
        const TPBufferKey key{.Generation = 1, .Lsn = 17};
        transportPtr->ListResponsesByPBufferId[pbuffers[0]] =
            MakeFuture(TStorageTransportMock::MakeListing({key}));

        auto firstConnect = transportPtr->SetPendingConnect(
            EConnectionType::PBuffer,
            pbuffers[0]);

        auto dbg = MakeDirectBlockGroup(executor, std::move(transport));
        auto initialReady = RunAndGetInitialReady(dbg, false);
        WaitReady(executor, initialReady);
        auto restored = RunOnExecutor(
                            executor,
                            [dbg] { return dbg->RestoreDBGPBuffers(0); })
                            .GetValue(WaitTimeout);
        DrainExecutor(executor);
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            CountListRequests(*transportPtr, pbuffers[0]));

        auto reconnect = transportPtr->SetPendingConnect(
            EConnectionType::PBuffer,
            pbuffers[0]);
        // The connect result is handled first and wakes the listing up, and
        // the disconnect is handled before the listing resumes.
        RunOnExecutor(
            executor,
            [&]
            {
                firstConnect.SetValue(MakeConnectResultWithToken(
                    NDDisk::TConnectionToken{1, 11}));
                transportPtr->FireDisconnect(
                    EConnectionType::PBuffer,
                    pbuffers[0],
                    pbuffers[0].NodeId);
                return true;
            })
            .GetValue(WaitTimeout);
        DrainExecutor(executor);
        DrainExecutor(executor);
        UNIT_ASSERT_VALUES_EQUAL(
            2,
            transportPtr
                ->GetConnectCredentials(EConnectionType::PBuffer, pbuffers[0])
                .size());
        UNIT_ASSERT_VALUES_EQUAL_C(
            0,
            CountListRequests(*transportPtr, pbuffers[0]),
            "the token of the reset connection must not be used");
        UNIT_ASSERT(!restored.HasValue());

        const NDDisk::TConnectionToken token{2, 22};
        reconnect.SetValue(MakeConnectResultWithToken(token));

        const auto response = WaitFuture(executor, restored, WaitTimeout);
        UNIT_ASSERT_C(!HasError(response.Error), FormatError(response.Error));
        UNIT_ASSERT_VALUES_EQUAL(1, response.Meta.size());
        UNIT_ASSERT_VALUES_EQUAL(0, response.Meta[0].HostIndex);
        UNIT_ASSERT_VALUES_EQUAL(key.Lsn, response.Meta[0].PBufferKey.Lsn);
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            CountListRequests(*transportPtr, pbuffers[0]));
        AssertLastListRequestToken(*transportPtr, pbuffers[0], token);
    }

    // A connect result of an attempt already superseded by a reconnect must
    // not resolve the promise of the reconnect: resolving it twice terminates.
    // The interconnect transport drops the result of a connect pending at a
    // node disconnect, but the group does not rely on that.
    Y_UNIT_TEST_F(ShouldIgnoreConnectResultOfSupersededAttempt, TDBGFixture)
    {
        for (const auto connectionType:
             {EConnectionType::PBuffer, EConnectionType::DDisk})
        {
            auto executor = MakeExecutor();
            auto transport = std::make_shared<TStorageTransportMock>();
            auto* transportPtr = transport.get();

            const auto hostId = connectionType == EConnectionType::DDisk
                                    ? transportPtr->GetDDiskIds()[0]
                                    : transportPtr->GetPBufferIds()[0];
            const auto connectCount = [&]
            {
                return transportPtr
                    ->GetConnectCredentials(connectionType, hostId)
                    .size();
            };

            auto firstConnect =
                transportPtr->SetPendingConnect(connectionType, hostId);

            auto dbg = MakeDirectBlockGroup(executor, std::move(transport));
            auto initialReady = RunAndGetInitialReady(dbg, false);
            WaitReady(executor, initialReady);
            UNIT_ASSERT_VALUES_EQUAL(1, connectCount());

            auto secondConnect =
                transportPtr->SetPendingConnect(connectionType, hostId);
            transportPtr->FireDisconnect(connectionType, hostId, hostId.NodeId);
            firstConnect.SetValue(
                MakeConnectResultWithToken(NDDisk::TConnectionToken{1, 11}));
            // drain OnNodeDisconnected, the superseded result and the
            // reconnect
            DrainExecutor(executor);
            DrainExecutor(executor);
            UNIT_ASSERT_VALUES_EQUAL(2, connectCount());

            const NDDisk::TConnectionToken token{2, 22};
            secondConnect.SetValue(MakeConnectResultWithToken(token));
            DrainExecutor(executor);

            AssertConnectionToken(executor, dbg, connectionType, token);
            UNIT_ASSERT_VALUES_EQUAL(0, Service->BlockedGenerationCount);
        }
    }

    // A host removed while its reconnect waits for the backoff delay must not
    // be connected again.
    Y_UNIT_TEST_F(ShouldNotReconnectRemovedHost, TDBGFixture)
    {
        auto executor = MakeExecutor();
        auto transport = std::make_shared<TStorageTransportMock>();
        auto* transportPtr = transport.get();

        const auto& pbuffers = transportPtr->GetPBufferIds();
        const THostIndex host = pbuffers.size() - 1;
        const auto connectCount = [&]
        {
            return transportPtr
                ->GetConnectCredentials(
                    EConnectionType::PBuffer,
                    pbuffers[host])
                .size();
        };

        auto dbg = MakeDirectBlockGroup(executor, std::move(transport));
        auto initialReady = RunAndGetInitialReady(dbg, false);
        WaitReady(executor, initialReady);
        DrainExecutor(executor);
        UNIT_ASSERT_VALUES_EQUAL(1, connectCount());

        // The disconnect handler is queued first, then the removal, and only
        // then the reconnect that the handler schedules.
        RunOnExecutor(
            executor,
            [transportPtr, executor, dbg, &pbuffers, host]
            {
                transportPtr->FireDisconnect(
                    EConnectionType::PBuffer,
                    pbuffers[host],
                    pbuffers[host].NodeId);
                executor->ExecuteSimple(
                    [dbg, host] { dbg->OnRemoveHostSucceeded(host, 1); });
                return true;
            })
            .GetValue(WaitTimeout);
        DrainExecutor(executor);
        DrainExecutor(executor);

        UNIT_ASSERT_VALUES_EQUAL(1, connectCount());
    }

    // Nothing reconnects a removed host, so the waiters of its pending
    // connects are released with an error.
    Y_UNIT_TEST_F(ShouldReleaseConnectWaitersOfRemovedHost, TDBGFixture)
    {
        auto executor = MakeExecutor();
        auto transport = std::make_shared<TStorageTransportMock>();
        auto* transportPtr = transport.get();

        const auto& ddisks = transportPtr->GetDDiskIds();
        const auto& pbuffers = transportPtr->GetPBufferIds();
        const THostIndex host = pbuffers.size() - 1;

        auto dbg = MakeDirectBlockGroup(executor, std::move(transport));
        auto initialReady = RunAndGetInitialReady(dbg, false);
        WaitReady(executor, initialReady);
        DrainExecutor(executor);

        // Both connections of the host are lost and their reconnects hang.
        auto ddiskReconnect = transportPtr->SetPendingConnect(
            EConnectionType::DDisk,
            ddisks[host]);
        auto pbufferReconnect = transportPtr->SetPendingConnect(
            EConnectionType::PBuffer,
            pbuffers[host]);
        // Both are fired on the executor: the reconnects they start use the
        // transport mock too.
        RunOnExecutor(
            executor,
            [&]
            {
                transportPtr->FireDisconnect(
                    EConnectionType::DDisk,
                    ddisks[host],
                    ddisks[host].NodeId);
                transportPtr->FireDisconnect(
                    EConnectionType::PBuffer,
                    pbuffers[host],
                    pbuffers[host].NodeId);
                return true;
            })
            .GetValue(WaitTimeout);
        DrainExecutor(executor);
        DrainExecutor(executor);
        const EConnectionType types[] = {
            EConnectionType::DDisk,
            EConnectionType::PBuffer};
        for (const auto type: types) {
            UNIT_ASSERT(
                !GetConnectFuture(executor, dbg, type, host, WaitTimeout)
                     .HasValue());
        }

        RunOnExecutor(
            executor,
            [dbg, host]
            {
                dbg->OnRemoveHostSucceeded(host, 1);
                return true;
            })
            .GetValue(WaitTimeout);

        for (const auto type: types) {
            const auto connect =
                GetConnectFuture(executor, dbg, type, host, WaitTimeout);
            UNIT_ASSERT(connect.HasValue());
            UNIT_ASSERT(HasError(connect.GetValue()));
        }

        // The results of the abandoned connects are ignored.
        ddiskReconnect.SetValue(TStorageTransportMock::MakeConnectResult());
        pbufferReconnect.SetValue(TStorageTransportMock::MakeConnectResult());
        DrainExecutor(executor);
        DrainExecutor(executor);
    }

    // Startup must not fail permanently on a non-BLOCKED connect
    // error: initial-ready stays unresolved while the DDisk connects keep
    // failing, and resolves once the retried connects reach the locked quorum.
    Y_UNIT_TEST_F(
        ShouldReachInitialReadyAfterTransientConnectError,
        TDBGFixture)
    {
        auto executor = MakeExecutor();
        auto transport = std::make_shared<TStorageTransportMock>();
        auto* transportPtr = transport.get();

        const auto& ddisks = transportPtr->GetDDiskIds();
        // Defer every DDisk connect so we control when the quorum is reached.
        // PBuffers connect immediately -> PBuffer quorum is satisfied.
        TVector<TStorageTransportMock::TConnectPromise> firstConnects;
        for (const auto& ddiskId: ddisks) {
            firstConnects.push_back(transportPtr->SetPendingConnect(
                EConnectionType::DDisk,
                ddiskId));
        }

        auto dbg = MakeDirectBlockGroup(executor, std::move(transport));
        auto initialReady = RunAndGetInitialReady(dbg, false);

        DrainExecutor(executor);
        UNIT_ASSERT(!initialReady.HasValue());

        // Arm the reconnect Connect for the first three DDisks (the quorum).
        constexpr size_t quorum = QuorumDirectBlockGroupHostCount;
        TVector<TStorageTransportMock::TConnectPromise> reconnects;
        for (size_t i = 0; i < quorum; ++i) {
            reconnects.push_back(transportPtr->SetPendingConnect(
                EConnectionType::DDisk,
                ddisks[i]));
        }

        // First attempt fails on all three with a non-BLOCKED error.
        for (size_t i = 0; i < quorum; ++i) {
            firstConnects[i].SetValue(TStorageTransportMock::MakeConnectResult(
                1,
                NKikimrBlobStorage::NDDisk::TReplyStatus::ERROR));
        }
        // Drain OnConnectResponse + queued reconnects, then the
        // reconnects.
        DrainExecutor(executor);
        DrainExecutor(executor);

        // Still not ready: no DDisk session is locked yet.
        UNIT_ASSERT(!initialReady.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(0, Service->BlockedGenerationCount);

        // The retried connects succeed -> the locked quorum is reached and
        // startup completes.
        for (auto& reconnect: reconnects) {
            reconnect.SetValue(TStorageTransportMock::MakeConnectResult());
        }
        WaitReady(executor, initialReady);

        // The recovered sessions are confirmed at seq_no=2 (attempt + retry),
        // and no suicide happened.
        const auto seqNos = ReadAllDDiskSeqNos(executor, dbg, WaitTimeout);
        for (size_t i = 0; i < quorum; ++i) {
            UNIT_ASSERT_VALUES_EQUAL(2, seqNos[i]);
        }
        UNIT_ASSERT_VALUES_EQUAL(0, Service->BlockedGenerationCount);
    }

    // A PBuffer error must NOT trigger the suicide: the BLOCKED check is
    // only wired into DDisk-addressed responses.
    Y_UNIT_TEST_F(ShouldNotSuicideOnPBufferError, TDBGFixture)
    {
        auto executor = MakeExecutor();
        auto transport = std::make_shared<TStorageTransportMock>();
        transport->WriteToManyPBufferStatus =
            NKikimrBlobStorage::NDDisk::TReplyStatus::BLOCKED;
        auto dbg = MakeDirectBlockGroup(executor, std::move(transport));

        TPartitionDirectServiceMock service(true);
        auto initialReady = dbg->Run(TraceService.get(), &service);
        initialReady.Wait(WaitTimeout);
        UNIT_ASSERT(initialReady.HasValue());

        TString pendingBuffer(DefaultBlockSize, 'p');
        TGuardedSgList guardedSglist = MakeSgList(pendingBuffer);
        THostMask hosts;
        hosts.Set(1);
        hosts.Set(2);
        hosts.Set(3);

        auto pendingIndirectWrite = RunOnExecutor(
            executor,
            [&]
            {
                NThreading::TPromise<TDBGWriteBlocksToManyPBuffersResponse>
                    promise = NThreading::NewPromise<
                        TDBGWriteBlocksToManyPBuffersResponse>();
                auto future = promise.GetFuture();
                TDirectBlockGroup::TWriteBlocksToManyPBuffersCallback cb =
                    [promise = std::move(promise)]   //
                    (TDBGWriteBlocksToManyPBuffersResponse r) mutable
                {
                    promise.SetValue(std::move(r));
                };

                dbg->WriteBlocksToManyPBuffers(
                    0,
                    2,
                    hosts,
                    TPBufferKey{.Generation = 1, .Lsn = 100},
                    TBlockRange16::WithLength(0, 3),
                    TDuration::Seconds(1),
                    guardedSglist,
                    TBlockChecksums(),
                    CreateTraceId(),
                    cb);
                return future;
            });
        auto writeResponse =
            pendingIndirectWrite.GetValue(WaitTimeout).GetValue(WaitTimeout);

        UNIT_ASSERT_VALUES_EQUAL(3, writeResponse.Responses.size());
        for (const auto& response: writeResponse.Responses) {
            UNIT_ASSERT_VALUES_UNEQUAL(S_OK, response.Error.GetCode());
        }

        const auto state = GetBlockedDetected(executor, dbg, 0, WaitTimeout);
        UNIT_ASSERT(!state.DDiskSessionBroken);
        UNIT_ASSERT(!state.BlockedGenerationDetected);
        UNIT_ASSERT_VALUES_EQUAL(0, service.BlockedGenerationCount);
    }

    // QueryAddHost() routes an add-host request to the partition-direct
    // service, tagged with this DBG's index and the DBG connections config
    // generation it was built from.
    Y_UNIT_TEST_F(ShouldQueryAddHostThroughService, TDBGFixture)
    {
        auto executor = MakeExecutor();
        auto dbg = MakeDirectBlockGroup(
            executor,
            std::make_shared<TStorageTransportMock>(),
            0,    // directBlockGroupIndex
            7);   // dbgConnectionsConfigGeneration

        auto initialReady = RunAndGetInitialReady(dbg);
        WaitReady(executor, initialReady);

        UNIT_ASSERT_VALUES_EQUAL(0u, Service->AddHostRequests.size());

        RunOnExecutor(
            executor,
            [&]
            {
                dbg->QueryAddHost();
                return true;
            })
            .GetValue(WaitTimeout);

        UNIT_ASSERT_VALUES_EQUAL(1u, Service->AddHostRequests.size());
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            Service->AddHostRequests[0].DirectBlockGroupId);
        UNIT_ASSERT_VALUES_EQUAL(
            7,
            Service->AddHostRequests[0].DBGConnectionsConfigGeneration);
    }

    // On restart a DBG comes up with the committed connection count (here N+1).
    // The Oracle is born at that count in the constructor, and a vchunk whose
    // persisted config still lags at N is caught up by the DBG the moment it
    // registers - the same OnHostAppended path a live AddHost uses, with no
    // partition involved.
    Y_UNIT_TEST_F(ShouldCatchUpHostsOnStartup, TDBGFixture)
    {
        constexpr ui32 grownHostCount = DirectBlockGroupHostCount + 1;
        constexpr ui64 vChunkSize = MaxVChunkSize;

        auto executor = MakeExecutor();

        // The DBG comes up already grown to N+1 connections.
        auto dbg = MakeDirectBlockGroup(
            executor,
            std::make_shared<TStorageTransportMock>(),
            MakeDDiskIds(100, grownHostCount),
            MakeDDiskIds(100 + grownHostCount, grownHostCount));

        auto initialReady = RunAndGetInitialReady(dbg, false);
        WaitReady(executor, initialReady);

        // A vchunk that still only knows the pre-add host count.
        auto vchunk = std::make_shared<TVChunk>(
            Runtime->GetActorSystem(0),
            TraceService.get(),
            Service.get(),
            DiskDescription,
            TVChunkConfig::MakeDefault(
                100,
                DirectBlockGroupHostCount,
                DefaultPrimaryCount),
            false,
            TDirtyMapStateProto(),
            dbg,
            3,
            DefaultBlockSize,
            vChunkSize);

        TString oracleDump;
        TString configBefore;
        RunOnExecutor(
            executor,
            [&]
            {
                oracleDump = dbg->GetOracle()->Dump();
                configBefore = TBaseFixture::AccessConfig(*vchunk).DebugPrint();
                dbg->Register(vchunk);
                return true;
            })
            .GetValue(WaitTimeout);

        // The Oracle is born at the connection count - the grown slot H5 is
        // already present.
        UNIT_ASSERT_STRING_CONTAINS(oracleDump, "H5");

        // The grown host slot (H5) is absent in the vchunk before registering
        // and present after - the DBG caught it up at registration.
        UNIT_ASSERT_VALUES_EQUAL(
            "[DBG0/V100]{Primary,Primary,Primary,HandOff,HandOff}",
            configBefore);

        // Reply UpdateConfig request.
        {
            UNIT_ASSERT_VALUES_EQUAL(1, ReplyUpdateRequests());
            DrainExecutor(executor);
        }

        TString configAfter;
        TString dirtyMapDDiskAfter;

        RunOnExecutor(
            executor,
            [&]
            {
                configAfter = TBaseFixture::AccessConfig(*vchunk).DebugPrint();
                dirtyMapDDiskAfter = TBaseFixture::AccessBlocksDirtyMap(*vchunk)
                                         .DebugPrintDDiskState();
                return true;
            })
            .GetValue(WaitTimeout);

        // VChunk config contains six enabled hosts
        UNIT_ASSERT_VALUES_EQUAL(
            "[DBG0/V100]{Primary,Primary,Primary,HandOff,HandOff,HandOff}",
            configAfter);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0*{Operational,32768};"
            "H1*{Operational,32768};"
            "H2*{Operational,32768};"
            "H3+{Disabled,0};"
            "H4+{Disabled,0};"
            "H5+{Disabled,0};",
            dirtyMapDDiskAfter);
    }

    // QueryRemoveHost() validates locally and routes a remove-host request to
    // the partition-direct service, tagged with the DBG's index and the host
    // index. The registered vchunk keeps the semantic checks live: the host
    // must be disabled there for the request to pass.
    Y_UNIT_TEST_F(ShouldQueryRemoveHostThroughService, TDBGFixture)
    {
        constexpr ui32 grownHostCount = DirectBlockGroupHostCount + 1;
        constexpr ui64 vChunkSize = MaxVChunkSize;

        auto executor = MakeExecutor();
        auto dbg = MakeDirectBlockGroup(
            executor,
            std::make_unique<TStorageTransportMock>(),
            MakeDDiskIds(100, grownHostCount),
            MakeDDiskIds(100 + grownHostCount, grownHostCount));

        auto initialReady = RunAndGetInitialReady(dbg);
        WaitReady(executor, initialReady);

        // A host is removed only after the PBuffer restore is published.
        WaitFuture(
            executor,
            RunOnExecutor(
                executor,
                [dbg] { return dbg->RestoreDBGPBuffers(0); })
                .GetValue(WaitTimeout),
            WaitTimeout);

        auto config = TVChunkConfig::MakeDefault(
            100,
            grownHostCount,
            DefaultPrimaryCount);
        config.DisableHost(2);
        auto vchunk = std::make_shared<TVChunk>(
            Runtime->GetActorSystem(0),
            TraceService.get(),
            Service.get(),
            DiskDescription,
            config,
            false,
            TDirtyMapStateProto(),
            dbg,
            3,
            DefaultBlockSize,
            vChunkSize);

        auto& service = *Service;

        RunOnExecutor(
            executor,
            [&]
            {
                dbg->Register(vchunk);
                // Out of range -> rejected locally, nothing is routed.
                dbg->QueryRemoveHost(17);
                // Still enabled in the vchunk -> rejected.
                dbg->QueryRemoveHost(3);
                // Disabled in every registered vchunk -> routed.
                dbg->QueryRemoveHost(2);
                return true;
            })
            .GetValue(WaitTimeout);

        UNIT_ASSERT_VALUES_EQUAL(1u, service.RemoveHostRequests.size());
        UNIT_ASSERT_VALUES_EQUAL(
            0u,
            service.RemoveHostRequests[0].DirectBlockGroupId);
        UNIT_ASSERT_VALUES_EQUAL(2u, service.RemoveHostRequests[0].HostIndex);
    }

    // RequestRemoveHost() is called from the mon page thread and passes the
    // same validation on the executor. The detail snapshot reports per host
    // whether the removal is accepted.
    Y_UNIT_TEST_F(ShouldRequestRemoveHostFromMonPage, TDBGFixture)
    {
        constexpr ui32 grownHostCount = DirectBlockGroupHostCount + 1;
        constexpr ui64 vChunkSize = MaxVChunkSize;

        auto executor = MakeExecutor();
        auto dbg = MakeDirectBlockGroup(
            executor,
            std::make_unique<TStorageTransportMock>(),
            MakeDDiskIds(100, grownHostCount),
            MakeDDiskIds(100 + grownHostCount, grownHostCount));

        auto initialReady = RunAndGetInitialReady(dbg);
        WaitReady(executor, initialReady);

        // A host is removed only after the PBuffer restore is published.
        WaitFuture(
            executor,
            RunOnExecutor(
                executor,
                [dbg] { return dbg->RestoreDBGPBuffers(0); })
                .GetValue(WaitTimeout),
            WaitTimeout);

        auto config = TVChunkConfig::MakeDefault(
            100,
            grownHostCount,
            DefaultPrimaryCount);
        config.DisableHost(2);
        auto vchunk = std::make_shared<TVChunk>(
            Runtime->GetActorSystem(0),
            TraceService.get(),
            Service.get(),
            DiskDescription,
            config,
            false,
            TDirtyMapStateProto(),
            dbg,
            3,
            DefaultBlockSize,
            vChunkSize);

        RunOnExecutor(
            executor,
            [&]
            {
                dbg->Register(vchunk);
                return true;
            })
            .GetValue(WaitTimeout);

        // Still enabled in the vchunk -> rejected.
        dbg->RequestRemoveHost(3);
        // Disabled in every registered vchunk -> routed.
        dbg->RequestRemoveHost(2);

        // The snapshot is built on the executor after both requests.
        auto snapshot = WaitFuture(
            executor,
            dbg->BuildMonSnapshot(EDbgMonSnapshotDetail::Full),
            WaitTimeout);

        UNIT_ASSERT_VALUES_EQUAL(1u, Service->RemoveHostRequests.size());
        UNIT_ASSERT_VALUES_EQUAL(
            0u,
            Service->RemoveHostRequests[0].DirectBlockGroupId);
        UNIT_ASSERT_VALUES_EQUAL(2u, Service->RemoveHostRequests[0].HostIndex);

        UNIT_ASSERT_VALUES_EQUAL(size_t(grownHostCount), snapshot.Hosts.size());
        UNIT_ASSERT(snapshot.Hosts[2].CanBeRemoved);
        UNIT_ASSERT_VALUES_EQUAL("", snapshot.Hosts[2].RemoveRejectReason);
        UNIT_ASSERT(!snapshot.Hosts[3].CanBeRemoved);
        UNIT_ASSERT_VALUES_EQUAL(
            "host is still enabled in vchunk 100",
            snapshot.Hosts[3].RemoveRejectReason);
    }

    // Removal is irreversible, so it is refused while any vchunk lacks a
    // quorum of healthy ddisks (enabled, Primary, fully caught up).
    Y_UNIT_TEST_F(ShouldRejectRemoveHostBelowHealthyDDiskQuorum, TDBGFixture)
    {
        constexpr ui32 grownHostCount = DirectBlockGroupHostCount + 1;
        constexpr ui64 vChunkSize = MaxVChunkSize;

        auto executor = MakeExecutor();
        auto dbg = MakeDirectBlockGroup(
            executor,
            std::make_unique<TStorageTransportMock>(),
            MakeDDiskIds(100, grownHostCount),
            MakeDDiskIds(100 + grownHostCount, grownHostCount));

        auto initialReady = RunAndGetInitialReady(dbg);
        WaitReady(executor, initialReady);

        // A host is removed only after the PBuffer restore is published.
        WaitFuture(
            executor,
            RunOnExecutor(
                executor,
                [dbg] { return dbg->RestoreDBGPBuffers(0); })
                .GetValue(WaitTimeout),
            WaitTimeout);

        auto config =
            TVChunkConfig::MakeDefault(0, grownHostCount, DefaultPrimaryCount);
        config.DisableHost(2);
        // Disabling one of three primary replicas drops the healthy DDisk
        // count below the quorum.
        auto vchunk = std::make_shared<TVChunk>(
            Runtime->GetActorSystem(0),
            TraceService.get(),
            Service.get(),
            DiskDescription,
            config,
            true,
            TDirtyMapStateProto(),
            dbg,
            3,
            DefaultBlockSize,
            vChunkSize);

        RunOnExecutor(
            executor,
            [&]
            {
                dbg->Register(vchunk);
                dbg->QueryRemoveHost(2);
                return true;
            })
            .GetValue(WaitTimeout);

        UNIT_ASSERT_VALUES_EQUAL(0u, Service->RemoveHostRequests.size());
    }
}

Y_UNIT_TEST_SUITE(TDDiskSessionSeqNoTest)
{
    Y_UNIT_TEST_F(ShouldHaveZeroConfirmedSeqNoBeforeConnect, TDBGFixture)
    {
        auto executor = MakeExecutor();
        auto transport = std::make_shared<TStorageTransportMock>();
        const auto& ddisks = transport->GetDDiskIds();

        // Defer every DDisk connect so no session gets confirmed.
        TVector<TStorageTransportMock::TConnectPromise> connectPromises;
        for (const auto& ddiskId: ddisks) {
            connectPromises.push_back(
                transport->SetPendingConnect(EConnectionType::DDisk, ddiskId));
        }

        auto dbg = MakeDirectBlockGroup(executor, std::move(transport));
        auto initialReady = RunAndGetInitialReady(dbg);

        DrainExecutor(executor);
        UNIT_ASSERT(!initialReady.HasValue());

        const auto values = ReadAllDDiskSeqNos(executor, dbg, WaitTimeout);
        for (size_t i = 0; i < DirectBlockGroupHostCount; ++i) {
            UNIT_ASSERT_VALUES_EQUAL(0, values[i]);
        }
    }

    Y_UNIT_TEST_F(ShouldSeqNoOnInitialConnects, TDBGFixture)
    {
        constexpr ui64 DirectBlockGroupIndex = 42;
        auto executor = MakeExecutor();
        auto transport = std::make_shared<TStorageTransportMock>();
        auto* transportPtr = transport.get();

        const auto& ddisks = transportPtr->GetDDiskIds();
        const auto& pbuffers = transportPtr->GetPBufferIds();

        auto dbg = MakeDirectBlockGroup(
            executor,
            std::move(transport),
            DirectBlockGroupIndex);
        auto initialReady = RunAndGetInitialReady(dbg);

        WaitReady(initialReady);

        // DDisks
        for (const auto& ddiskId: ddisks) {
            const auto credentials = transportPtr->GetConnectCredentials(
                EConnectionType::DDisk,
                ddiskId);
            UNIT_ASSERT_VALUES_EQUAL(1, credentials.size());
            UNIT_ASSERT_VALUES_EQUAL(1, credentials[0].DDiskSessionSeqNo);
            UNIT_ASSERT_VALUES_EQUAL(
                DirectBlockGroupIndex,
                credentials[0].DirectBlockGroupIndex);
        }

        // PBuffers
        for (const auto& pbufferId: pbuffers) {
            const auto credentials = transportPtr->GetConnectCredentials(
                EConnectionType::PBuffer,
                pbufferId);
            UNIT_ASSERT_VALUES_EQUAL(1, credentials.size());
            UNIT_ASSERT_VALUES_EQUAL(0, credentials[0].DDiskSessionSeqNo);
            UNIT_ASSERT_VALUES_EQUAL(
                DirectBlockGroupIndex,
                credentials[0].DirectBlockGroupIndex);
        }
    }

    Y_UNIT_TEST_F(ShouldStoreConnectionTokenFromConnectResult, TDBGFixture)
    {
        auto executor = MakeExecutor();
        auto transport = std::make_shared<TStorageTransportMock>();
        const auto& ddisks = transport->GetDDiskIds();
        auto pendingConnect =
            transport->SetPendingConnect(EConnectionType::DDisk, ddisks[0]);

        auto dbg = MakeDirectBlockGroup(executor, std::move(transport));
        RunAndGetInitialReady(dbg);
        DrainExecutor(executor);

        const NDDisk::TConnectionToken expectedToken{
            0x0123'4567'89ab'cdef,
            0xfedc'ba98'7654'3210};
        auto result = TStorageTransportMock::MakeConnectResult();
        expectedToken.Serialize(result.MutableConnectionToken());
        pendingConnect.SetValue(std::move(result));
        DrainExecutor(executor);

        const auto actualToken = GetConnectionToken(
            executor,
            dbg,
            EConnectionType::DDisk,
            0,
            WaitTimeout);
        UNIT_ASSERT(actualToken);
        UNIT_ASSERT_VALUES_EQUAL(expectedToken.Low, actualToken->Low);
        UNIT_ASSERT_VALUES_EQUAL(expectedToken.High, actualToken->High);
    }

    // After the first Connect every DDisk has seq_no=1 and credentials carry
    // seq_no=1. After a disconnect + reconnect of one DDisk its seq_no becomes
    // 2, while the others stay at 1 (independent per-DDisk counters).
    Y_UNIT_TEST_F(
        ShouldConfirmSeqNoAfterInitialConnectAndReconnect,
        TDBGFixture)
    {
        auto executor = MakeExecutor();
        auto transport = std::make_shared<TStorageTransportMock>();
        auto* transportPtr = transport.get();

        const auto& ddisks = transportPtr->GetDDiskIds();
        auto dbg = MakeDirectBlockGroup(executor, std::move(transport));
        auto initialReady = RunAndGetInitialReady(dbg, false);
        WaitReady(initialReady);

        // All sessions confirmed at seq_no=1.
        for (const auto seqNo: ReadAllDDiskSeqNos(executor, dbg, WaitTimeout)) {
            UNIT_ASSERT_VALUES_EQUAL(1, seqNo);
        }

        // Defer the reconnect of DDisk[0].
        auto reconnectPromise =
            transportPtr->SetPendingConnect(EConnectionType::DDisk, ddisks[0]);

        transportPtr->FireDisconnect(
            EConnectionType::DDisk,
            ddisks[0],
            ddisks[0].NodeId);
        // drain OnNodeDisconnected and queue reconnect
        DrainExecutor(executor);
        // drain reconnect
        DrainExecutor(executor);

        // The reconnect Connect already carries seq_no=2.
        const auto credentials = transportPtr->GetConnectCredentials(
            EConnectionType::DDisk,
            ddisks[0]);
        UNIT_ASSERT_VALUES_EQUAL(2, credentials.back().DDiskSessionSeqNo);

        reconnectPromise.SetValue(TStorageTransportMock::MakeConnectResult());
        DrainExecutor(executor);

        const auto values = ReadAllDDiskSeqNos(executor, dbg, WaitTimeout);
        UNIT_ASSERT_VALUES_EQUAL(2, values[0]);
        for (size_t i = 1; i < DirectBlockGroupHostCount; ++i) {
            UNIT_ASSERT_VALUES_EQUAL(1, values[i]);
        }
    }

    // A stale connect response (seq_no <= ConfirmedSessionSeqNo) is ignored and
    // does not roll back the confirmed seq_no or connection token.
    Y_UNIT_TEST_F(ShouldIgnoreStaleConnectResponse, TDBGFixture)
    {
        auto executor = MakeExecutor();
        auto transport = std::make_shared<TStorageTransportMock>();
        auto* transportPtr = transport.get();

        const auto& ddisks = transportPtr->GetDDiskIds();
        // seq_no=1 on DDisk[0] is in flight.
        auto firstConnect =
            transportPtr->SetPendingConnect(EConnectionType::DDisk, ddisks[0]);

        auto dbg = MakeDirectBlockGroup(executor, std::move(transport));
        auto initialReady = RunAndGetInitialReady(dbg, false);
        DrainExecutor(executor);

        // seq_no=2 on DDisk[0] is in flight.
        auto secondConnect =
            transportPtr->SetPendingConnect(EConnectionType::DDisk, ddisks[0]);

        transportPtr->FireDisconnect(
            EConnectionType::DDisk,
            ddisks[0],
            ddisks[0].NodeId);
        DrainExecutor(executor);

        const NDDisk::TConnectionToken firstToken{1, 11};
        const NDDisk::TConnectionToken secondToken{2, 22};

        // Resolve the new (seq_no=2) connect first.
        auto secondResult = TStorageTransportMock::MakeConnectResult();
        secondToken.Serialize(secondResult.MutableConnectionToken());
        secondConnect.SetValue(std::move(secondResult));
        DrainExecutor(executor);

        auto afterNew = GetDDiskSessionSeqNo(executor, dbg, 0, WaitTimeout);
        UNIT_ASSERT_VALUES_EQUAL(2, afterNew);
        auto tokenAfterNew = GetConnectionToken(
            executor,
            dbg,
            EConnectionType::DDisk,
            0,
            WaitTimeout);
        UNIT_ASSERT(tokenAfterNew);
        UNIT_ASSERT_VALUES_EQUAL(secondToken.Low, tokenAfterNew->Low);
        UNIT_ASSERT_VALUES_EQUAL(secondToken.High, tokenAfterNew->High);

        // resolve the stale connect. It must be ignored.
        auto firstResult = TStorageTransportMock::MakeConnectResult();
        firstToken.Serialize(firstResult.MutableConnectionToken());
        firstConnect.SetValue(std::move(firstResult));
        DrainExecutor(executor);

        auto afterStale = GetDDiskSessionSeqNo(executor, dbg, 0, WaitTimeout);
        UNIT_ASSERT_VALUES_EQUAL(2, afterStale);
        auto tokenAfterStale = GetConnectionToken(
            executor,
            dbg,
            EConnectionType::DDisk,
            0,
            WaitTimeout);
        UNIT_ASSERT(tokenAfterStale);
        UNIT_ASSERT_VALUES_EQUAL(secondToken.Low, tokenAfterStale->Low);
        UNIT_ASSERT_VALUES_EQUAL(secondToken.High, tokenAfterStale->High);
    }
}

Y_UNIT_TEST_SUITE(TSessionsWithRealTransport)
{
    Y_UNIT_TEST_F(ShouldCancelSessionWaitersOnDisconnect, TDBGFixture)
    {
        auto executor = MakeExecutor();
        auto transport =
            std::make_shared<TICStorageTransportTestAdapter>(Runtime.get());
        auto* transportPtr = transport.get();

        const auto& ddisks = transportPtr->GetDDiskIds();
        // DDisk[0] stays pending; hosts 1..4 connect immediately -> quorum 4/5.
        transportPtr->SetPendingConnect(EConnectionType::DDisk, ddisks[0]);

        auto dbg = MakeDirectBlockGroup(executor, std::move(transport));
        auto initialReady = RunAndGetInitialReady(dbg);
        WaitReady(executor, initialReady);

        const auto range = TBlockRange16::WithLength(0, 1);
        TString buffer(DefaultBlockSize, 'r');

        // The read on host 0 suspends inside ReadBlocksFromDDisk.
        auto pendingRead = RunOnExecutor(
            executor,
            [&]
            {
                return dbg->ReadBlocksFromDDisk(
                    0,
                    0,
                    range,
                    MakeSgList(buffer),
                    CreateTraceId());
            });
        auto inFlightRead = WaitFuture(executor, pendingRead, WaitTimeout);
        DoAllExecutorAndRuntimeWork(executor);
        UNIT_ASSERT(!inFlightRead.HasValue());

        // The disconnect resets the session: ResetSession wakes the waiter with
        // an error.
        transportPtr->FireDisconnect(
            EConnectionType::DDisk,
            ddisks[0],
            transportPtr->GetNodeId());

        auto response = WaitFuture(executor, inFlightRead, WaitTimeout);
        UNIT_ASSERT_VALUES_UNEQUAL(S_OK, response.Error.GetCode());
    }

    Y_UNIT_TEST_F(ShouldCancelActiveRequestsOnDisconnect, TDBGFixture)
    {
        auto executor = MakeExecutor();
        auto transport =
            std::make_shared<TICStorageTransportTestAdapter>(Runtime.get());
        auto* transportPtr = transport.get();

        const auto& ddisks = transportPtr->GetDDiskIds();
        auto dbg = MakeDirectBlockGroup(executor, std::move(transport));
        auto initialReady = RunAndGetInitialReady(dbg);
        WaitReady(executor, initialReady);

        // DDisk[0] no longer answers reads: the read future stays pending.
        transportPtr->SetPendingReadFromDDisk(
            EConnectionType::DDisk,
            ddisks[0]);

        const auto range = TBlockRange16::WithLength(0, 1);
        TString buffer(DefaultBlockSize, 'r');

        auto pendingRead = RunOnExecutor(
            executor,
            [&]
            {
                return dbg->ReadBlocksFromDDisk(
                    0,
                    0,
                    range,
                    MakeSgList(buffer),
                    CreateTraceId());
            });

        // The session is already established, so the read does not suspend.
        auto inFlightRead = WaitFuture(executor, pendingRead, WaitTimeout);
        DoAllExecutorAndRuntimeWork(executor);
        UNIT_ASSERT(!inFlightRead.HasValue());

        // The disconnect rejects the in-flight read with a "Session broken"
        // error.
        transportPtr->SetPendingConnect(EConnectionType::DDisk, ddisks[0]);
        transportPtr->FireDisconnect(
            EConnectionType::DDisk,
            ddisks[0],
            transportPtr->GetNodeId());

        auto response = WaitFuture(executor, inFlightRead, WaitTimeout);
        UNIT_ASSERT_VALUES_UNEQUAL(S_OK, response.Error.GetCode());
    }
}

////////////////////////////////////////////////////////////////////////////////

// Same scenarios as TSessionsWithRealTransport, but with a fake IDirectSession
// injected so datapath uses TICDirectStorageTransport's direct Send path.
Y_UNIT_TEST_SUITE(TSessionsWithDirectSessionTransport)
{
    Y_UNIT_TEST_F(ShouldReadViaDirectSession, TDBGFixture)
    {
        auto executor = MakeExecutor();
        auto transport =
            std::make_shared<TICStorageTransportTestAdapter>(Runtime.get());
        auto* transportPtr = transport.get();
        transportPtr->EnableFakeDirectSession();

        auto dbg = MakeDirectBlockGroup(executor, std::move(transport));
        auto initialReady = RunAndGetInitialReady(dbg);
        WaitReady(executor, initialReady);

        // Ready-path Connect is actor-based, but readiness may already have
        // issued datapath reads via the fake session. Snapshot and require the
        // explicit read below to increase the counter.
        const ui64 sentBefore =
            transportPtr->GetFakeDirectSessionSentEventCount();

        const auto range = TBlockRange16::WithLength(0, 1);
        TString buffer(DefaultBlockSize, 'r');

        auto pendingRead = RunOnExecutor(
            executor,
            [&]
            {
                return dbg->ReadBlocksFromDDisk(
                    0,
                    0,
                    range,
                    MakeSgList(buffer),
                    CreateTraceId());
            });
        auto inFlightRead = WaitFuture(executor, pendingRead, WaitTimeout);
        auto response = WaitFuture(executor, inFlightRead, WaitTimeout);
        UNIT_ASSERT_VALUES_EQUAL(S_OK, response.Error.GetCode());
        UNIT_ASSERT_GT(
            transportPtr->GetFakeDirectSessionSentEventCount(),
            sentBefore);
    }

    Y_UNIT_TEST_F(
        ShouldCancelActiveRequestsOnDirectSessionDisconnect,
        TDBGFixture)
    {
        auto executor = MakeExecutor();
        auto transport =
            std::make_shared<TICStorageTransportTestAdapter>(Runtime.get());
        auto* transportPtr = transport.get();
        transportPtr->EnableFakeDirectSession();

        const auto& ddisks = transportPtr->GetDDiskIds();
        auto dbg = MakeDirectBlockGroup(executor, std::move(transport));
        auto initialReady = RunAndGetInitialReady(dbg);
        WaitReady(executor, initialReady);

        transportPtr->SetPendingReadFromDDisk(
            EConnectionType::DDisk,
            ddisks[0]);

        const auto range = TBlockRange16::WithLength(0, 1);
        TString buffer(DefaultBlockSize, 'r');

        auto pendingRead = RunOnExecutor(
            executor,
            [&]
            {
                return dbg->ReadBlocksFromDDisk(
                    0,
                    0,
                    range,
                    MakeSgList(buffer),
                    CreateTraceId());
            });

        auto inFlightRead = WaitFuture(executor, pendingRead, WaitTimeout);
        DoAllExecutorAndRuntimeWork(executor);
        UNIT_ASSERT(!inFlightRead.HasValue());
        UNIT_ASSERT_GT(transportPtr->GetFakeDirectSessionSentEventCount(), 0u);

        transportPtr->SetPendingConnect(EConnectionType::DDisk, ddisks[0]);
        transportPtr->FireDisconnect(
            EConnectionType::DDisk,
            ddisks[0],
            transportPtr->GetNodeId());

        auto response = WaitFuture(executor, inFlightRead, WaitTimeout);
        UNIT_ASSERT_VALUES_UNEQUAL(S_OK, response.Error.GetCode());
    }

    // Each write method forwards the given checksums to the transport.
    Y_UNIT_TEST_F(ShouldForwardWriteChecksumsToTransport, TDBGFixture)
    {
        auto executor = MakeExecutor();
        auto transport = std::make_shared<TStorageTransportMock>();
        auto* transportPtr = transport.get();
        auto dbg = MakeDirectBlockGroup(executor, std::move(transport));
        WaitReady(executor, RunAndGetInitialReady(dbg));

        const auto range = TBlockRange16::WithLength(0, 1);
        TString buffer(DefaultBlockSize, 'w');
        const auto guardedSglist = MakeSgList(buffer);
        const TBlockChecksums ddiskChecksums{11, 22};
        const TBlockChecksums pbufferChecksums{33, 44};
        const TBlockChecksums manyChecksums{55, 66};

        auto ddiskWrite = RunOnExecutor(
            executor,
            [&]
            {
                return dbg->WriteBlocksToDDisk(
                    0,
                    0,
                    range,
                    guardedSglist,
                    ddiskChecksums,
                    CreateTraceId());
            });
        UNIT_ASSERT_VALUES_EQUAL(S_OK, GetResponse(ddiskWrite).Error.GetCode());
        ExpectChecksums(ddiskChecksums, transportPtr->LastWriteChecksums);

        auto pbufferWrite = RunOnExecutor(
            executor,
            [&]
            {
                return dbg->WriteBlocksToPBuffer(
                    0,
                    0,
                    TPBufferKey{.Generation = 1, .Lsn = 100},
                    range,
                    guardedSglist,
                    pbufferChecksums,
                    CreateTraceId());
            });
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            GetResponse(pbufferWrite).Error.GetCode());
        ExpectChecksums(pbufferChecksums, transportPtr->LastWriteChecksums);

        THostMask hosts;
        hosts.Set(1);
        hosts.Set(2);
        hosts.Set(3);
        auto manyWrite = RunOnExecutor(
            executor,
            [&]
            {
                auto promise = NThreading::NewPromise<
                    TDBGWriteBlocksToManyPBuffersResponse>();
                auto future = promise.GetFuture();
                dbg->WriteBlocksToManyPBuffers(
                    0,
                    2,
                    hosts,
                    TPBufferKey{.Generation = 1, .Lsn = 100},
                    range,
                    TDuration::Seconds(1),
                    guardedSglist,
                    manyChecksums,
                    CreateTraceId(),
                    [promise = std::move(promise)](
                        TDBGWriteBlocksToManyPBuffersResponse response) mutable
                    { promise.SetValue(std::move(response)); });
                return future;
            });
        const auto manyResponse = GetResponse(manyWrite);
        UNIT_ASSERT_VALUES_EQUAL(3, manyResponse.Responses.size());
        for (const auto& one: manyResponse.Responses) {
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                one.Error.GetCode(),
                FormatError(one.Error));
        }
        ExpectChecksums(manyChecksums, transportPtr->LastWriteChecksums);
    }

    // Checksums survive a DDisk write that waits until the session is Locked.
    // PBuffer writes do not wait for that session and still forward checksums.
    Y_UNIT_TEST_F(
        ShouldForwardWriteChecksumsWhenDDiskSessionNotLocked,
        TDBGFixture)
    {
        auto executor = MakeExecutor();
        auto transport = std::make_shared<TStorageTransportMock>();
        auto* transportPtr = transport.get();

        const auto& ddisks = transportPtr->GetDDiskIds();
        // Hosts 0..2 connect immediately and form the quorum. Host 3 stays
        // NotLocked until the test resolves its connect.
        auto pendingHost3 =
            transportPtr->SetPendingConnect(EConnectionType::DDisk, ddisks[3]);
        transportPtr->SetPendingConnect(EConnectionType::DDisk, ddisks[4]);

        auto dbg = MakeDirectBlockGroup(executor, std::move(transport));
        WaitReady(RunAndGetInitialReady(dbg));

        const auto range = TBlockRange16::WithLength(0, 1);
        TString buffer(DefaultBlockSize, 'w');
        const auto guardedSglist = MakeSgList(buffer);
        const THostIndex pendingHost = 3;
        const TBlockChecksums pbufferChecksums{33, 44};
        const TBlockChecksums manyChecksums{55, 66};
        const TBlockChecksums ddiskChecksums{77, 88};

        auto pbufferWrite = RunOnExecutor(
            executor,
            [&]
            {
                return dbg->WriteBlocksToPBuffer(
                    0,
                    pendingHost,
                    TPBufferKey{.Generation = 1, .Lsn = 100},
                    range,
                    guardedSglist,
                    pbufferChecksums,
                    CreateTraceId());
            });
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            GetResponse(pbufferWrite).Error.GetCode());
        ExpectChecksums(pbufferChecksums, transportPtr->LastWriteChecksums);

        THostMask hosts;
        hosts.Set(1);
        hosts.Set(2);
        hosts.Set(pendingHost);
        auto manyWrite = RunOnExecutor(
            executor,
            [&]
            {
                auto promise = NThreading::NewPromise<
                    TDBGWriteBlocksToManyPBuffersResponse>();
                auto future = promise.GetFuture();
                dbg->WriteBlocksToManyPBuffers(
                    0,
                    pendingHost,
                    hosts,
                    TPBufferKey{.Generation = 1, .Lsn = 100},
                    range,
                    TDuration::Seconds(1),
                    guardedSglist,
                    manyChecksums,
                    CreateTraceId(),
                    [promise = std::move(promise)](
                        TDBGWriteBlocksToManyPBuffersResponse response) mutable
                    { promise.SetValue(std::move(response)); });
                return future;
            });
        UNIT_ASSERT_VALUES_EQUAL(3, GetResponse(manyWrite).Responses.size());
        ExpectChecksums(manyChecksums, transportPtr->LastWriteChecksums);

        auto pendingWrite = RunOnExecutor(
            executor,
            [&]
            {
                return dbg->WriteBlocksToDDisk(
                    0,
                    pendingHost,
                    range,
                    guardedSglist,
                    ddiskChecksums,
                    CreateTraceId());
            });
        auto inFlightWrite = WaitFuture(executor, pendingWrite, WaitTimeout);
        DrainExecutor(executor);
        UNIT_ASSERT(!inFlightWrite.HasValue());
        ExpectChecksums(manyChecksums, transportPtr->LastWriteChecksums);

        pendingHost3.SetValue(TStorageTransportMock::MakeConnectResult());
        DrainExecutor(executor);
        auto response = WaitFuture(executor, inFlightWrite, WaitTimeout);
        UNIT_ASSERT_VALUES_EQUAL(S_OK, response.Error.GetCode());
        ExpectChecksums(ddiskChecksums, transportPtr->LastWriteChecksums);
    }
}

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
