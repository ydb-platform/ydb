#pragma once

#include "direct_block_group_mock.h"
#include "partition_direct_service_mock.h"
#include "vchunk.h"

#include <ydb/core/nbs/cloud/blockstore/libs/common/constants.h>
#include <ydb/core/nbs/cloud/blockstore/libs/service/context.h>
#include <ydb/core/nbs/cloud/blockstore/libs/service/storage_test.h>
#include <ydb/core/nbs/cloud/blockstore/libs/service/trace_service_mock.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/model/disk_description.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/model/log_title.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/dirty_map/pbuffer_key_test_helpers.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/dirty_map/write_hosts_test_helpers.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model/host_roles.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model/region_geometry.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model/vchunk_config.h>

#include <ydb/core/testlib/actors/test_runtime.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

////////////////////////////////////////////////////////////////////////////////

// Default vchunk size.
constexpr ui64 DefaultVChunkSize = MaxVChunkSize;

////////////////////////////////////////////////////////////////////////////////

TString GenerateRandomString(size_t size);

////////////////////////////////////////////////////////////////////////////////

struct TScheduledTask
{
    TDuration Delay;
    TCallback Callback;
};

struct TBaseFixture: public NUnitTest::TBaseFixture
{
    static constexpr ui32 FixtureVChunkIndex = 100;

    const ui32 BlockSize = DefaultBlockSize;
    const ui64 VChunkBlockCount =
        GetVChunkBlockCount(BlockSize, DefaultVChunkSize);
    const ui64 BlocksPerCopy = CopyRangeSize / BlockSize;
    const THostIndex FreshDDisk = 1;
    TVChunkConfig VChunkConfig = TVChunkConfig::MakeDefault(
        FixtureVChunkIndex,
        DirectBlockGroupHostCount,
        DefaultPrimaryCount);
    TDirtyMapStateProto DirtyMapStateProto;
    TDiskDescription DiskDescription{
        .DiskId = "disk-id",
        .TabletId = 100,
        .Generation = 1};
    TLogTitle LogTitle{
        GetCycleCount(),
        TLogTitle::TVChunk{
            .DiskId = DiskDescription.DiskId,
            .VChunkIndex = VChunkConfig.GetVChunkIndex()}};

    std::unique_ptr<NActors::TTestActorRuntime> Runtime;
    std::shared_ptr<TTraceServiceMock> TraceService =
        std::make_shared<TTraceServiceMock>();
    TPartitionDirectServiceMockPtr PartitionDirectService;
    TDirectBlockGroupMockPtr DirectBlockGroup;
    TBlocksDirtyMapPtr DirtyMap = std::make_shared<TBlocksDirtyMap>(
        CreateArenaAllocatorPool(),
        VChunkConfig,
        false,
        DirtyMapStateProto,
        BlockSize,
        VChunkBlockCount);

    THostIndex ExpectedHost = 0;
    TBlockRange16 ExpectedRange;
    TString RangeData;

    TMutex PromisesGuard;
    TVector<TScheduledTask> ScheduledTasks;
    TVector<NThreading::TPromise<TDBGReadBlocksResponse>> ReadPromises;
    TVector<NThreading::TPromise<TDBGWriteBlocksResponse>> WritePromises;
    TVector<NThreading::TPromise<TDBGFlushResponse>> FlushPromises;
    TVector<NThreading::TPromise<TDBGEraseResponse>> ErasePromises;

    virtual void Init();

    // Joins the direct block group's executor before Runtime is destroyed.
    // TVChunk::Stop() keeps the chunk alive until the executor drops the stop
    // task, which is after the stop future is ready. Without this join,
    // ~TVChunk can log through an already freed TActorSystem.
    void TearDown(NUnitTest::TTestContext& context) override;

    TGuardedSgList MakeSgList() const;

    bool WaitScheduledTasks(size_t count, TDuration timeout);
    NThreading::TFuture<void> RunScheduledTasks();

    void SetReadResult(TDBGReadBlocksResponse response, bool async);
    bool WaitReadRequests(size_t count, TDuration timeout);

    void SetWriteResult(TDBGWriteBlocksResponse response, bool async);
    bool WaitWriteRequests(size_t count, TDuration timeout);

    void SetFlushResult(TDBGFlushResponse response, bool async);
    bool WaitFlushRequests(size_t count, TDuration timeout);

    void SetEraseResult(TDBGEraseResponse response, bool async);
    bool WaitEraseRequests(size_t count, TDuration timeout);

    size_t ReplyUpdateRequests();
    size_t ReplyUpdateDirtyMapStateRequests();

    // Completes erase requests, with the cleanups and dirty map persists they
    // wait for, until none is left.
    void FinishEraseRequests();

    // Checks that the dirty map of the vchunk is consistent and that its
    // queued flush or erase work will be picked up.
    void CheckVChunkInvariants(TVChunk& vchunk);

    static auto& AccessBlocksDirtyMap(TVChunk& vchunk)
    {
        return *vchunk.BlocksDirtyMap;
    }

    static auto& AccessConfig(TVChunk& vchunk)
    {
        return vchunk.VChunkConfig;
    }

    static bool IsDirtyMapReady(TVChunk& vchunk)
    {
        return vchunk.DirtyMapReady.HasValue();
    }

    static bool IsPersisting(TVChunk& vchunk)
    {
        return vchunk.Persisting;
    }

    // Must be invoked on the vchunk's executor thread.
    static void InvokeMaybeStartPersist(TVChunk& vchunk)
    {
        vchunk.MaybeStartPersist();
    }

    // Must be invoked on the vchunk's executor thread.
    static void InvokeFlush(TVChunk& vchunk)
    {
        vchunk.DoFlush(false);
    }

    static auto& AccessDirtyMapReadyPromise(TVChunk& vchunk)
    {
        return vchunk.DirtyMapReady;
    }

    // Must be invoked on the vchunk's executor thread.
    static void InvokeOnCopyComplete(
        TVChunk& vchunk,
        THostIndex hostIndex,
        TDDiskDataCopier::EResult result)
    {
        vchunk.OnCopyComplete(hostIndex, result);
    }

    // Must be invoked on the vchunk's executor thread.
    static void InvokeScheduleCleaningUp(TVChunk& vchunk)
    {
        vchunk.ScheduleCleaningUp();
    }

    // Must be invoked on the vchunk's executor thread. Queued flush or erase
    // work must be picked up by a scheduled cleanup or by the completion of a
    // request in flight.
    static bool IsMaintenanceArmed(TVChunk& vchunk)
    {
        const auto& dirtyMap = *vchunk.BlocksDirtyMap;
        if (!dirtyMap.NeedFlush() && !dirtyMap.NeedErase()) {
            return true;
        }
        return vchunk.CleaningUpScheduled || vchunk.InflightFlushesCount ||
               vchunk.InflightWritesCount;
    }

    // Must be invoked on the vchunk's executor thread.
    static void InvokeUpdateDirtyMap(
        TVChunk& vchunk,
        const TDBGRestoreResponse& response)
    {
        vchunk.UpdateDirtyMap(response);
    }

private:
    template <typename T>
    void SetResult(
        TVector<NThreading::TPromise<T>>& promises,
        T response,
        bool async);

    template <typename T>
    bool Wait(TVector<T>& items, size_t count, TDuration timeout);
};

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
