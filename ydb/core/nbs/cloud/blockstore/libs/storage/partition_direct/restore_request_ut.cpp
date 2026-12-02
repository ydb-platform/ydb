#include "restore_request.h"

#include "base_test_fixture.h"

#include <library/cpp/testing/unittest/registar.h>

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

using namespace NThreading;

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TRestoreRequestTest)
{
    Y_UNIT_TEST_F(ShouldRestoreQuorumFromAddedHost, TBaseFixture)
    {
        Init();
        VChunkConfig.AppendHost();
        UNIT_ASSERT_VALUES_EQUAL("", VChunkConfig.DemoteHost(THostIndex{2}));
        VChunkConfig.PromoteHost(THostIndex{5});
        UNIT_ASSERT(VChunkConfig.IsValid());
        UNIT_ASSERT_VALUES_EQUAL(
            "[H0,H1,H5]",
            VChunkConfig.GetDesiredPBuffers().Print());
        DirtyMap->UpdateConfig(VChunkConfig, true);

        const auto hosts = THostMask::MakeAll(VChunkConfig.GetHostCount());
        const auto key = MakeKey(5);
        const auto range = TBlockRange16::WithLength(10, 1);
        TMap<THostIndex, TPromise<TListPBufferResponse>> promises;
        DirectBlockGroup->ListPBuffersHandler = [&promises](THostIndex host)
        {
            auto promise = NewPromise<TListPBufferResponse>();
            promises.emplace(host, promise);
            return promise.GetFuture();
        };

        const auto request = std::make_shared<TRestoreRequestExecutor>(
            Runtime->GetActorSystem(0),
            DirectBlockGroup,
            hosts);
        const auto future = request->GetFuture();
        request->Run();
        UNIT_ASSERT_VALUES_EQUAL(6, promises.size());

        for (const auto host: hosts) {
            TListPBufferResponse response;
            if (VChunkConfig.GetDesiredPBuffers().Get(host)) {
                response.Meta.push_back(
                    {.VChunkIndex = VChunkConfig.GetVChunkIndex(),
                     .PBufferKey = key,
                     .Range = range});
            }
            if (host == THostIndex{5}) {
                UNIT_ASSERT_VALUES_EQUAL(false, future.HasValue());
            }
            promises.at(host).SetValue(std::move(response));
        }

        const auto& response = future.GetValue();
        UNIT_ASSERT_VALUES_EQUAL(S_OK, response.Error.GetCode());
        UNIT_ASSERT_VALUES_EQUAL(6, response.Meta.size());
        for (const auto& [host, entries]: response.Meta) {
            for (const auto& entry: entries) {
                DirtyMap->RestorePBuffer(entry.PBufferKey, entry.Range, host);
            }
        }
        const auto readHint = DirtyMap->MakeReadHint(range);
        UNIT_ASSERT_VALUES_EQUAL(
            "1:5{[H0,H1,H5][10..10][0..0]};",
            readHint.DebugPrint());
    }

    Y_UNIT_TEST_F(ShouldListNonContiguousHosts, TBaseFixture)
    {
        Init();
        const auto hosts = THostMask::MakeMask({0, 1, 3, 5});
        THostMask requested;
        DirectBlockGroup->ListPBuffersHandler = [&requested](THostIndex host)
        {
            requested.Set(host);
            return MakeFuture(TListPBufferResponse{});
        };
        const auto request = std::make_shared<TRestoreRequestExecutor>(
            Runtime->GetActorSystem(0),
            DirectBlockGroup,
            hosts);
        const auto future = request->GetFuture();
        request->Run();

        UNIT_ASSERT_VALUES_EQUAL(hosts.Print(), requested.Print());
        UNIT_ASSERT_VALUES_EQUAL(true, future.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(S_OK, future.GetValue().Error.GetCode());
        UNIT_ASSERT_VALUES_EQUAL(hosts.Count(), future.GetValue().Meta.size());
    }

    Y_UNIT_TEST_F(ShouldRetryAddedHostListError, TBaseFixture)
    {
        Init();
        TVector<TPromise<TListPBufferResponse>> addedHostLists;
        DirectBlockGroup->ListPBuffersHandler = [&](THostIndex host)
        {
            if (host != THostIndex{5}) {
                return MakeFuture(TListPBufferResponse{});
            }
            addedHostLists.push_back(NewPromise<TListPBufferResponse>());
            return addedHostLists.back().GetFuture();
        };
        const auto request = std::make_shared<TRestoreRequestExecutor>(
            Runtime->GetActorSystem(0),
            DirectBlockGroup,
            THostMask::MakeAll(6));
        const auto future = request->GetFuture();
        request->Run();
        UNIT_ASSERT_VALUES_EQUAL(1, addedHostLists.size());

        // A failed list is asked again instead of publishing a partial one.
        addedHostLists[0].SetValue({.Error = MakeError(E_FAIL)});
        UNIT_ASSERT_VALUES_EQUAL(false, future.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(
            true,
            WaitScheduledTasks(1, TDuration::Seconds(10)));
        UNIT_ASSERT_VALUES_EQUAL(
            TDuration::MilliSeconds(100),
            ScheduledTasks[0].Delay);
        RunScheduledTasks().GetValue(TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(2, addedHostLists.size());

        // The next failure of the same host waits twice as long.
        addedHostLists[1].SetValue({.Error = MakeError(E_FAIL)});
        UNIT_ASSERT_VALUES_EQUAL(
            true,
            WaitScheduledTasks(1, TDuration::Seconds(10)));
        UNIT_ASSERT_VALUES_EQUAL(
            TDuration::MilliSeconds(200),
            ScheduledTasks[0].Delay);
        RunScheduledTasks().GetValue(TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(3, addedHostLists.size());

        addedHostLists[2].SetValue({});
        UNIT_ASSERT_VALUES_EQUAL(true, future.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(S_OK, future.GetValue().Error.GetCode());
        UNIT_ASSERT_VALUES_EQUAL(6, future.GetValue().Meta.size());
    }
}

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
