#include "blobstorage_pdisk_ut.h"

#include "blobstorage_pdisk_abstract.h"
#include "blobstorage_pdisk_impl.h"
#include "blobstorage_pdisk_ut_env.h"

#include <ydb/core/blobstorage/crypto/default.h>
#include <ydb/core/testlib/actors/test_runtime.h>

#include <util/system/hp_timer.h>
#include <util/random/random.h>

namespace NKikimr {

Y_UNIT_TEST_SUITE(TPDiskRaces) {
    void TestYardInitOrder(bool firstOwnerBusy) {
        TActorTestContext testCtx({});
        const TVDiskID firstVDisk(1, 1, 0, 0, 0);
        const TVDiskID secondVDisk(2, 1, 0, 0, 0);
        for (const auto& vdisk : {firstVDisk, secondVDisk}) {
            testCtx.TestResponse<NPDisk::TEvYardInitResult>(
                NActors::NewEvent<NPDisk::TEvYardInit>(2, vdisk, testCtx.TestCtx.PDiskGuid), NKikimrProto::OK);
        }

        auto* pdisk = testCtx.GetPDisk();
        pdisk->PDiskThread.StopSync();
        const NPDisk::TEvYardInit firstEvent(3, firstVDisk, testCtx.TestCtx.PDiskGuid);
        const NPDisk::TEvYardInit secondEvent(3, secondVDisk, testCtx.TestCtx.PDiskGuid);
        std::unique_ptr<NPDisk::TYardInit> first(
            pdisk->ReqCreator.CreateFromEv<NPDisk::TYardInit>(firstEvent, testCtx.Sender));
        std::unique_ptr<NPDisk::TYardInit> second(
            pdisk->ReqCreator.CreateFromEv<NPDisk::TYardInit>(secondEvent, testCtx.Sender));
        // Submit in descending pointer order to expose pointer-sorted pending requests.
        if (std::less<NPDisk::TYardInit*>()(first.get(), second.get())) {
            first.swap(second);
        }
        const auto firstOwner = pdisk->VDiskOwners.at(first->VDiskIdWOGeneration());
        const auto secondOwner = pdisk->VDiskOwners.at(second->VDiskIdWOGeneration());
        pdisk->InputRequest(first.release());
        pdisk->InputRequest(second.release());
        pdisk->EnqueueAll();
        pdisk->ProcessFastOperationsQueue();

        auto& inFlight = pdisk->OwnerData[firstOwner].InFlight->ChunkWrites;
        if (firstOwnerBusy) {
            ++inFlight;
        }
        pdisk->ProcessPendingYardInits();
        auto result = testCtx.Recv<NPDisk::TEvYardInitResult>();
        UNIT_ASSERT_VALUES_EQUAL(result->Status, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(result->PDiskParams->Owner, firstOwnerBusy ? secondOwner : firstOwner);
        if (firstOwnerBusy) {
            --inFlight;
            pdisk->ProcessPendingYardInits();
        }
        result = testCtx.Recv<NPDisk::TEvYardInitResult>();
        UNIT_ASSERT_VALUES_EQUAL(result->Status, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(result->PDiskParams->Owner, firstOwnerBusy ? firstOwner : secondOwner);
        UNIT_ASSERT(pdisk->PendingYardInits.empty());
    }

    Y_UNIT_TEST(YardInitReadyOwnersPreserveOrder) {
        TestYardInitOrder(false);
    }

    Y_UNIT_TEST(YardInitBusyOwnerDoesNotBlockReadyOwner) {
        TestYardInitOrder(true);
    }

    void TestKillOwnerWhileDeletingChunk(bool usePDiskMock, ui32 timeLimit, ui32 inflight, ui32 reservedChunks, ui32 vdisksNum) {
        THPTimer timer;
        while (timer.Passed() < timeLimit) {
            TActorTestContext::TSettings settings{};
            settings.IsBad = false;
            settings.UsePDiskMock = usePDiskMock;
            TActorTestContext testCtx(settings);
            const TString data = PrepareData(4096);

            auto logNoTest = [&](TVDiskMock& mock, NPDisk::TCommitRecord rec) {
                auto evLog = NActors::MakeEventHolder<NPDisk::TEvLog>(mock.PDiskParams->Owner, mock.PDiskParams->OwnerRound, 0, TRcBuf(PrepareData(1)),
                        mock.GetLsnSeg(), nullptr);
                evLog->Signature.SetCommitRecord();
                evLog->CommitRecord = std::move(rec);
                testCtx.Send(evLog.Release());
            };

            TVDiskMock mock(&testCtx);
            mock.Init();

            std::vector<TVDiskMock> mocks;
            for (ui32 i = 0; i < vdisksNum; ++i) {
                mocks.push_back(TVDiskMock(&testCtx));
                mocks[i].Init();
            }

            for (ui32 i = 0; i < reservedChunks; ++i) {
                mock.ReserveChunk();
            }
            mock.CommitReservedChunks();
            TVector<TChunkIdx> chunkIds(mock.Chunks[EChunkState::COMMITTED].begin(), mock.Chunks[EChunkState::COMMITTED].end());

            while (mock.Chunks[EChunkState::COMMITTED].size() > 0) {
                auto it = mock.Chunks[EChunkState::COMMITTED].begin();
                for (ui32 i = 0; i < inflight; ++i) {
                    testCtx.Send(NActors::NewEvent<NPDisk::TEvChunkWrite>(mock.PDiskParams->Owner, mock.PDiskParams->OwnerRound,
                        *it, 0, new NPDisk::TEvChunkWrite::TAlignedParts(TString(data)), nullptr, false, 0));
                }
                NPDisk::TCommitRecord rec;
                rec.DeleteChunks.push_back(*it);
                logNoTest(mock, rec);
                mock.Chunks[EChunkState::COMMITTED].erase(it);
            }
            mock.Chunks[EChunkState::COMMITTED].clear();

            testCtx.Send(NActors::NewEvent<NPDisk::TEvHarakiri>(mock.PDiskParams->Owner, mock.PDiskParams->OwnerRound));

            for (ui32 c = 0, i = 0; i < 300; c = (c + 1) % mocks.size(), ++i) {
                testCtx.Send(NActors::NewEvent<NPDisk::TEvChunkReserve>(mocks[c].PDiskParams->Owner, mocks[c].PDiskParams->OwnerRound, 1));
                THolder<NPDisk::TEvChunkReserveResult> evRes = testCtx.Recv<NPDisk::TEvChunkReserveResult>();
                if (!evRes || evRes->Status != NKikimrProto::OK) {
                    break;
                }
                const ui32 reservedChunk = evRes->ChunkIds.front();
                auto& reservedChunks = mocks[c].Chunks[EChunkState::RESERVED];
                reservedChunks.emplace(reservedChunk);

                NPDisk::TCommitRecord rec;
                rec.CommitChunks.push_back(*reservedChunks.begin());
                logNoTest(mocks[c], rec);
                reservedChunks.clear();
            }
            testCtx.Recv<NPDisk::TEvHarakiriResult>();
        }
    }

    Y_UNIT_TEST(KillOwnerWhileDeletingChunk) {
        TestKillOwnerWhileDeletingChunk(false, 20, 0, 10, 100);
    }

    Y_UNIT_TEST(KillOwnerWhileDeletingChunkWithInflight) {
        TestKillOwnerWhileDeletingChunk(false, 20, 50, 10, 100);
    }

    Y_UNIT_TEST(KillOwnerWhileDeletingChunkWithInflightMock) {
        TestKillOwnerWhileDeletingChunk(true, 20, 50, 10, 100);
    }

    void TestDecommit(bool usePDiskMock, ui32 timeLimit, ui32 inflight, ui32 reservedChunks) {
        THPTimer timer;
        while (timer.Passed() < timeLimit) {
            TActorTestContext::TSettings settings{};
            settings.IsBad = false;
            settings.UsePDiskMock = usePDiskMock;
            TActorTestContext testCtx(settings);
            const TString data = PrepareData(4096);

            auto logNoTest = [&](TVDiskMock& mock, NPDisk::TCommitRecord rec) {
                auto evLog = NActors::MakeEventHolder<NPDisk::TEvLog>(mock.PDiskParams->Owner, mock.PDiskParams->OwnerRound, 0, TRcBuf(PrepareData(1)),
                        mock.GetLsnSeg(), nullptr);
                evLog->Signature.SetCommitRecord();
                evLog->CommitRecord = std::move(rec);
                testCtx.Send(evLog.Release());
            };

            auto sendManyReads = [&](TVDiskMock& mock, TChunkIdx chunk, ui32 number, ui64& cookie) {
                for (ui32 i = 0; i < number; ++i) {
                    testCtx.Send(NActors::NewEvent<NPDisk::TEvChunkRead>(mock.PDiskParams->Owner, mock.PDiskParams->OwnerRound,
                        chunk, 0, data.size(), 0, (void*)(cookie++)));
                }
            };

            auto sendManyWrites = [&](TVDiskMock& mock, TChunkIdx chunk, ui32 number, ui64& cookie) {
                for (ui32 i = 0; i < number; ++i) {
                    testCtx.Send(NActors::NewEvent<NPDisk::TEvChunkWrite>(mock.PDiskParams->Owner, mock.PDiskParams->OwnerRound,
                        chunk, 0, new NPDisk::TEvChunkWrite::TAlignedParts(TString(data)), (void*)(cookie++), false, 0));
                }
            };

            TVDiskMock mock(&testCtx);
            mock.Init();

            for (ui32 i = 0; i < reservedChunks; ++i) {
                mock.ReserveChunk();
            }

            {
                auto& chunkIds = mock.Chunks[EChunkState::COMMITTED];
                for (auto it = chunkIds.begin(); it != chunkIds.end(); ++it) {
                    testCtx.TestResponse<NPDisk::TEvChunkWriteResult>(NActors::NewEvent<NPDisk::TEvChunkWrite>(mock.PDiskParams->Owner, mock.PDiskParams->OwnerRound,
                        *it, 0, new NPDisk::TEvChunkWrite::TAlignedParts(TString(data)), (void*)10, false, 0),
                        NKikimrProto::OK);
                }
            }

            mock.CommitReservedChunks();

            auto& chunkIds = mock.Chunks[EChunkState::COMMITTED];

            ui64 cookie = 0;
            for (auto it = chunkIds.begin(); it != chunkIds.end(); ++it) {
                sendManyWrites(mock, *it, inflight, cookie);
                sendManyReads(mock, *it, inflight, cookie);
                NPDisk::TCommitRecord rec;
                rec.DeleteChunks.push_back(*it);
                rec.DeleteToDecommitted = true;
                logNoTest(mock, rec);
                sendManyWrites(mock, *it, inflight, cookie);
                sendManyReads(mock, *it, inflight, cookie);
            }
            mock.Chunks[EChunkState::COMMITTED].clear();

            for (ui32 i = 0; i < inflight * 2 * reservedChunks; ++i) {
                {
                    auto res = testCtx.Recv<NPDisk::TEvChunkReadResult>();
                    UNIT_ASSERT_VALUES_EQUAL_C(res->Status, NKikimrProto::OK, res->ToString());
                    if (res->Data.IsReadable()) {
                        UNIT_ASSERT_VALUES_EQUAL(res->Data.ToString(), data);
                    }
                }
                {
                    auto res = testCtx.Recv<NPDisk::TEvChunkWriteResult>();
                    UNIT_ASSERT_VALUES_EQUAL_C(res->Status, NKikimrProto::OK, res->ToString());
                }
            }
            for (ui32 i = 0; i < reservedChunks; ++i) {
                testCtx.TestResponse<NPDisk::TEvChunkForgetResult>(NActors::NewEvent<NPDisk::TEvChunkForget>(mock.PDiskParams->Owner, mock.PDiskParams->OwnerRound),
                        NKikimrProto::OK);
            }
        }
    }

    Y_UNIT_TEST(Decommit) {
        TestDecommit(false, 20, 0, 10);
    }

    Y_UNIT_TEST(DecommitWithInflight) {
        TestDecommit(false, 20, 50, 10);
    }

    Y_UNIT_TEST(DecommitWithInflightMock) {
        TestDecommit(true, 20, 50, 10);
    }

    void TestKillOwnerWhileDecommitting(bool usePDiskMock, ui32 timeLimit, ui32 inflight, ui32 reservedChunks, ui32 vdisksNum) {
        THPTimer timer;
        while (timer.Passed() < timeLimit) {
            TActorTestContext::TSettings settings{};
            settings.IsBad = false;
            settings.UsePDiskMock = usePDiskMock;
            TActorTestContext testCtx(settings);
            const TString data = PrepareData(4096);

            auto logNoTest = [&](TVDiskMock& mock, NPDisk::TCommitRecord rec) {
                auto evLog = NActors::MakeEventHolder<NPDisk::TEvLog>(mock.PDiskParams->Owner, mock.PDiskParams->OwnerRound, 0, TRcBuf(PrepareData(1)),
                        mock.GetLsnSeg(), nullptr);
                evLog->Signature.SetCommitRecord();
                evLog->CommitRecord = std::move(rec);
                testCtx.Send(evLog.Release());
            };

            TVDiskMock mock(&testCtx);
            mock.Init();

            std::vector<TVDiskMock> mocks;
            for (ui32 i = 0; i < vdisksNum; ++i) {
                mocks.push_back(TVDiskMock(&testCtx));
                mocks[i].Init();
            }

            for (ui32 i = 0; i < reservedChunks; ++i) {
                mock.ReserveChunk();
            }
            mock.CommitReservedChunks();
            TVector<TChunkIdx> chunkIds(mock.Chunks[EChunkState::COMMITTED].begin(), mock.Chunks[EChunkState::COMMITTED].end());

            while (mock.Chunks[EChunkState::COMMITTED].size() > 0) {
                auto it = mock.Chunks[EChunkState::COMMITTED].begin();
                for (ui32 i = 0; i < inflight; ++i) {
                    testCtx.Send(NActors::NewEvent<NPDisk::TEvChunkWrite>(mock.PDiskParams->Owner, mock.PDiskParams->OwnerRound,
                        *it, 0, new NPDisk::TEvChunkWrite::TAlignedParts(TString(data)), nullptr, false, 0));
                }
                NPDisk::TCommitRecord rec;
                rec.DeleteChunks.push_back(*it);
                rec.DeleteToDecommitted = true;
                logNoTest(mock, rec);
                mock.Chunks[EChunkState::COMMITTED].erase(it);
            }
            mock.Chunks[EChunkState::COMMITTED].clear();

            testCtx.Send(NActors::NewEvent<NPDisk::TEvHarakiri>(mock.PDiskParams->Owner, mock.PDiskParams->OwnerRound));

            for (ui32 c = 0, i = 0; i < 300; c = (c + 1) % mocks.size(), ++i) {
                testCtx.Send(NActors::NewEvent<NPDisk::TEvChunkReserve>(mocks[c].PDiskParams->Owner, mocks[c].PDiskParams->OwnerRound, 1));
                THolder<NPDisk::TEvChunkReserveResult> evRes = testCtx.Recv<NPDisk::TEvChunkReserveResult>();
                if (!evRes || evRes->Status != NKikimrProto::OK) {
                    break;
                }
                const ui32 reservedChunk = evRes->ChunkIds.front();
                auto& reservedChunks = mocks[c].Chunks[EChunkState::RESERVED];
                reservedChunks.emplace(reservedChunk);

                NPDisk::TCommitRecord rec;
                rec.CommitChunks.push_back(*reservedChunks.begin());
                logNoTest(mocks[c], rec);
                reservedChunks.clear();
            }
            testCtx.Recv<NPDisk::TEvHarakiriResult>();
        }
    }

    Y_UNIT_TEST(KillOwnerWhileDecommitting) {
        TestKillOwnerWhileDecommitting(false, 20, 0, 10, 100);
    }

    Y_UNIT_TEST(KillOwnerWhileDecommittingWithInflight) {
        TestKillOwnerWhileDecommitting(false, 20, 50, 10, 100);
    }

    Y_UNIT_TEST(KillOwnerWhileDecommittingWithInflightMock) {
        TestKillOwnerWhileDecommitting(true, 20, 50, 10, 100);
    }

    void OwnerRecreationRaces(bool usePDiskMock, ui32 timeLimit, ui32 vdisksNum) {
        TActorTestContext::TSettings settings{};
        settings.IsBad = false;
        settings.UsePDiskMock = usePDiskMock;
        TActorTestContext testCtx(settings);

        std::vector<TVDiskMock> mocks;
        enum EMockState {
            Empty,
            InitStarted,
            InitFinished,
            KillStarted,
            KillFinished
        };
        std::vector<EMockState> mockState(vdisksNum, EMockState::Empty);
        for (ui32 i = 0; i < vdisksNum; ++i) {
            mocks.push_back(TVDiskMock(&testCtx));
        }

        THPTimer timer;
        while (timer.Passed() < timeLimit) {
            ui32 i = RandomNumber(vdisksNum);
            ui32 action = RandomNumber<ui32>(10);
            if (action != 0 && mocks[i].PDiskParams) {
                auto evLog = NActors::MakeEventHolder<NPDisk::TEvLog>(mocks[i].PDiskParams->Owner, mocks[i].PDiskParams->OwnerRound, 0, TRcBuf(PrepareData(1)),
                        mocks[i].GetLsnSeg(), nullptr);
                evLog->Signature = TLogSignature::SignatureLogoBlobOpt;
                testCtx.Send(evLog.Release());
            } else {
                switch (mockState[i]) {
                case EMockState::InitStarted:
                    {
                        auto res = testCtx.Recv<NPDisk::TEvYardInitResult>();
                        UNIT_ASSERT_VALUES_EQUAL(res->Status, NKikimrProto::OK);
                        mocks[i].PDiskParams.Reset(res->PDiskParams);
                        mocks[i].OwnerRound = res->PDiskParams->OwnerRound;
                        mockState[i] = EMockState::InitFinished;
                    }
                    break;
                case EMockState::InitFinished:
                    {
                        auto evSlay = NActors::MakeEventHolder<NPDisk::TEvSlay>(mocks[i].VDiskID, mocks[i].OwnerRound++, 0, 0);
                        testCtx.Send(evSlay.Release());
                        mockState[i] = EMockState::KillStarted;
                    }
                    break;
                case EMockState::KillStarted:
                    {
                        testCtx.Recv<NPDisk::TEvSlayResult>();
                        mockState[i] = EMockState::KillFinished;
                    }
                    break;
                case EMockState::Empty: case EMockState::KillFinished:
                    {
                        auto evInit = NActors::MakeEventHolder<NPDisk::TEvYardInit>(mocks[i].OwnerRound++, mocks[i].VDiskID, testCtx.TestCtx.PDiskGuid);
                        testCtx.Send(evInit.Release());
                        mockState[i] = EMockState::InitStarted;
                    }
                    break;
                }
            }
        }
    }

    Y_UNIT_TEST(OwnerRecreationRaces) {
        OwnerRecreationRaces(false, 20, 1);
    }

    void TestKillOwnerWhileReadingLog(ui32 timeLimit) {
        // This test is not deterministic, so we run it multiple times to increase the chance of catching the bug.
        // We expect to see quarantined log chunks in the log at least once (however locally it was seen every time).
        // The original bug was crashing the server, so this test also tests this and that's why it doesn't break the cycle
        // upon encountering quarantined log chunks.
        bool capturedQuarantinedLogChunks = false;
        THPTimer timer;
        while (timer.Passed() < timeLimit) {
            TStringStream ss;

            TActorTestContext testCtx({
                .IsBad = false,
                .UsePDiskMock = false,
                .LogBackend = new TStreamLogBackend(&ss),
            });
            const TString data = PrepareData(10_MB);

            auto logNoTest = [&](TVDiskMock& mock, NPDisk::TCommitRecord rec) {
                TString dataCopy = data;
                auto evLog = NActors::MakeEventHolder<NPDisk::TEvLog>(mock.PDiskParams->Owner, mock.PDiskParams->OwnerRound, 0, TRcBuf(dataCopy),
                        mock.GetLsnSeg(), nullptr);
                evLog->Signature.SetCommitRecord();
                evLog->CommitRecord = std::move(rec);
                testCtx.Send(evLog.Release());
            };

            TVDiskMock mock(&testCtx);
            mock.Init();

            for (ui32 i = 0; i < 20; ++i) {
                NPDisk::TCommitRecord rec;
                logNoTest(mock, rec);
                testCtx.Recv<NPDisk::TEvLogResult>();
            }

            testCtx.RestartPDiskSync();

            mock.Init();

            NPDisk::TLogPosition position{0, 0};

            bool readCallbackCalled = false;

            testCtx.TestCtx.SectorMap->SetReadCallback([&]() {
                if (!readCallbackCalled) {
                    readCallbackCalled = true;

                    testCtx.Send(NActors::NewEvent<NPDisk::TEvHarakiri>(mock.PDiskParams->Owner, mock.PDiskParams->OwnerRound));
                }
            });

            testCtx.Send(NActors::NewEvent<NPDisk::TEvReadLog>(mock.PDiskParams->Owner, mock.PDiskParams->OwnerRound, position));

            testCtx.Recv<NPDisk::TEvHarakiriResult>();

            {
                TVDiskMock mock(&testCtx);
                mock.Init();

                for (ui32 i = 0; i < 13; ++i) {
                    NPDisk::TCommitRecord rec;
                    logNoTest(mock, rec);
                    testCtx.Recv<NPDisk::TEvLogResult>();
                }
            }

            if (!capturedQuarantinedLogChunks) {
                TString log = ss.Str();
                capturedQuarantinedLogChunks = log.Contains("along with log chunks");
            }
        }

        UNIT_ASSERT(capturedQuarantinedLogChunks);
    }

    Y_UNIT_TEST(OwnerKilledWhileReadingLog) {
        TestKillOwnerWhileReadingLog(20);
    }

    void TestKillOwnerWhileReadingLogAndThenKillLastOwner(ui32 timeLimit) {
        bool capturedQuarantinedLogChunks = false;
        THPTimer timer;
        while (timer.Passed() < timeLimit) {
            TStringStream ss;

            TActorTestContext testCtx({
                .IsBad = false,
                .UsePDiskMock = false,
                .LogBackend = new TStreamLogBackend(&ss),
            });
            const TString data = PrepareData(10_MB);

            auto logNoTest = [&](TVDiskMock& mock, NPDisk::TCommitRecord rec) {
                TString dataCopy = data;
                auto evLog = NActors::MakeEventHolder<NPDisk::TEvLog>(mock.PDiskParams->Owner, mock.PDiskParams->OwnerRound, 0, TRcBuf(dataCopy),
                        mock.GetLsnSeg(), nullptr);
                evLog->Signature.SetCommitRecord();
                evLog->CommitRecord = std::move(rec);
                testCtx.Send(evLog.Release());
            };

            TVDiskMock mock1(&testCtx);
            mock1.Init();

            TVDiskMock mock2(&testCtx);
            mock2.Init();

            for (ui32 i = 0; i < 20; ++i) {
                {
                    NPDisk::TCommitRecord rec;
                    logNoTest(mock1, rec);
                    testCtx.Recv<NPDisk::TEvLogResult>();
                }
                {
                    NPDisk::TCommitRecord rec;
                    logNoTest(mock2, rec);
                    testCtx.Recv<NPDisk::TEvLogResult>();
                }
            }

            testCtx.RestartPDiskSync();

            mock1.Init();
            mock2.InitFull();

            NPDisk::TLogPosition position{0, 0};

            bool readCallbackCalled = false;

            testCtx.TestCtx.SectorMap->SetReadCallback([&]() {
                if (!readCallbackCalled) {
                    readCallbackCalled = true;

                    testCtx.Send(NActors::NewEvent<NPDisk::TEvHarakiri>(mock1.PDiskParams->Owner, mock1.PDiskParams->OwnerRound));
                    testCtx.Send(NActors::NewEvent<NPDisk::TEvHarakiri>(mock2.PDiskParams->Owner, mock2.PDiskParams->OwnerRound));
                }
            });

            testCtx.Send(NActors::NewEvent<NPDisk::TEvReadLog>(mock1.PDiskParams->Owner, mock1.PDiskParams->OwnerRound, position));

            testCtx.Recv<NPDisk::TEvHarakiriResult>();
            testCtx.Recv<NPDisk::TEvHarakiriResult>();

            {
                TVDiskMock mock(&testCtx);
                mock.Init();

                for (ui32 i = 0; i < 30; ++i) {
                    NPDisk::TCommitRecord rec;
                    logNoTest(mock, rec);
                    testCtx.Recv<NPDisk::TEvLogResult>();
                }
            }

            if (!capturedQuarantinedLogChunks) {
                TString log = ss.Str();
                capturedQuarantinedLogChunks = log.Contains("along with log chunks");
            }
        }

        UNIT_ASSERT(capturedQuarantinedLogChunks);
    }

    Y_UNIT_TEST(OwnerKilledWhileReadingLogAndThenKillLastOwner) {
        TestKillOwnerWhileReadingLogAndThenKillLastOwner(20);
    }
}

}
