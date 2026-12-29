#include "blobstorage_pdisk_ut.h"
#include "blobstorage_pdisk_ut_env.h"
#include "blobstorage_pdisk_completion_impl.h"

namespace NKikimr {

Y_UNIT_TEST_SUITE(TPDiskLogRestart) {

    Y_UNIT_TEST(DecommitInProgressChunkKeepsItsOwnerInSysLog) {
        TActorTestContext testCtx({
            .DiskSize = 1ull << 30,
            .ChunkSize = 1 << 20,
            .SmallDisk = true,
        });
        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();
        vdisk.ReserveChunk();
        vdisk.CommitReservedChunks();
        const auto owner = vdisk.PDiskParams->Owner;
        const TChunkIdx chunk = *vdisk.Chunks[EChunkState::COMMITTED].begin();

        // Cut away the allocation record so replay cannot restore ownership on its own.
        const auto logHead = testCtx.SafeRunOnPDisk([](NPDisk::TPDisk* pdisk) {
            return pdisk->SysLogRecord.LogHeadChunkIdx;
        });
        vdisk.SendEvLogSync(testCtx.GetPDisk()->Format.ChunkSize);
        vdisk.CutLogAllButOne();
        testCtx.GetRuntime()->WaitFor("log head to advance", [&] {
            return testCtx.SafeRunOnPDisk([&](NPDisk::TPDisk* pdisk) {
                return pdisk->SysLogRecord.LogHeadChunkIdx != logHead;
            });
        }, TDuration::Seconds(10));

        // Stop between BeforeLoggingCommitRecord and the durable DeleteToDecommitted record.
        TSignalEvent written;
        const ui64 nonce = testCtx.SafeRunOnPDisk([&](NPDisk::TPDisk* pdisk) {
            auto& state = pdisk->ChunkState[chunk];
            UNIT_ASSERT_VALUES_EQUAL(state.CommitState, NPDisk::TChunkState::DATA_COMMITTED);
            state.CommitState = NPDisk::TChunkState::DATA_COMMITTED_DECOMMIT_IN_PROGRESS;
            pdisk->WriteSysLogRestorePoint(new NPDisk::TCompletionSignal(&written),
                NPDisk::TReqId(NPDisk::TReqId::Test0, 0), {});
            return state.Nonce;
        });
        written.WaitI();

        testCtx.RestartPDiskSync();
        vdisk.Init();
        testCtx.SafeRunOnPDisk([&](NPDisk::TPDisk* pdisk) {
            const auto& state = pdisk->ChunkState[chunk];
            UNIT_ASSERT_VALUES_EQUAL(state.OwnerId, owner);
            UNIT_ASSERT_VALUES_EQUAL(state.Nonce, nonce);
            UNIT_ASSERT_VALUES_EQUAL(state.CommitState, NPDisk::TChunkState::DATA_COMMITTED);
        });
    }

}

} // namespace NKikimr
