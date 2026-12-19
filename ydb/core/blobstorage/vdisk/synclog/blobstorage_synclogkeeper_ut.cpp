#include "blobstorage_synclogkeeper_state.h"
#include "blobstorage_synclogreader.h"
#include <library/cpp/testing/unittest/registar.h>

#include <util/stream/null.h>

#include <algorithm>

#define STR Cnull

namespace NKikimr {

    using namespace NSyncLog;

    ////////////////////////////////////////////////////////////////////////////
    // TEntryPointPair
    // Entry point serialized data + entry point lsn
    ////////////////////////////////////////////////////////////////////////////
    struct TEntryPointPair {
        TString EntryPoint;
        ui64 EntryPointLsn = 0;
    };

    ////////////////////////////////////////////////////////////////////////////
    // PrintStatus
    // Entry point serialized data + entry point lsn
    ////////////////////////////////////////////////////////////////////////////
    static void PrintStatus(const TSyncLogKeeperState *state, const TString &str = {}) {
        STR << "    " << str << "FirstLsnToKeep# " << state->CalculateFirstLsnToKeep()
            << " Decomposed# " << state->CalculateFirstLsnToKeepDecomposed() << "\n"
            << "    boundaries# " << state->GetSyncLogSnapshot()->BoundariesToString() << "\n";
    }

    ////////////////////////////////////////////////////////////////////////////
    // TPayloadWriter
    // Write one sample record to log/synclog, allocates next lsn for it
    ////////////////////////////////////////////////////////////////////////////
    class TPayloadWriter {
    public:
        void WriteToLog(TSyncLogKeeperState *state, ui64 *lsn) {
            ++*lsn;
            ++Gen;
            ui32 size = NSyncLog::TSerializeRoutines::SetBlock(Buf, *lsn, TabletId, Gen, 0);
            state->PutOne((const NSyncLog::TRecordHdr *)Buf, size);
            STR << "Put lsn# " << *lsn << "\n";
        }

        void WriteDoNotKeep(TSyncLogKeeperState* state, ui64 lsn, const TLogoBlobID& id) {
            const TBlobStorageGroupType groupType(TBlobStorageGroupType::Erasure4Plus2Block);
            const ui32 size = TSerializeRoutines::SetGC(groupType, Buf, lsn, TDeque<TLogoBlobID>{id});
            state->PutMany(Buf, size);
        }

    private:
        const ui64 TabletId = 1;
        ui64 Gen = 1;
        char Buf[NSyncLog::MaxRecFullSize];
    };

    ////////////////////////////////////////////////////////////////////////////
    // TSyncLogKeeperTest
    ////////////////////////////////////////////////////////////////////////////
    class TSyncLogKeeperTest {
    public:
        void CreateState(TEntryPointPair ep, ui64 recoveredLsn = 0, ui32 chunkSize = 512u << 10u);
        void Run();

        void PrintStatus(const TString &str = {}) {
            ::NKikimr::PrintStatus(State.get(), str);
        }
        void RunDisposeTest(bool trimDuringWrite);
        void RunRecoveryBaseTest();
        void RunPeerReadRangeTest(ui64 snapshotLast);
        void RunUnseenPeerAfterRestartTest();
        void RunFullSyncReservationTest(bool previousCursorStillUsable);
        void RunRecoveredFullSyncCursorTest();
        void RunDoNotKeepSpillTest();
        void RunEvictedDoNotKeepTest();
        void RunMemOverflowTest();

        // the sync log memory limit used by the next CreateState
        ui64 SyncLogMaxMemAmount = ui64(64) << ui64(20);

    private:
        std::unique_ptr<TSyncLogKeeperState> State;
        TPayloadWriter PayloadWriter;

        void WriteThrough(ui64& lsn, ui64 end) {
            while (lsn < end) {
                PayloadWriter.WriteToLog(State.get(), &lsn);
            }
        }

        bool Trim(ui64 lsn);
        bool CutLog(ui64 lsn);
        TEntryPointPair SpillThrough(ui64 lsn);
    };

    void TSyncLogKeeperTest::CreateState(TEntryPointPair ep, ui64 recoveredLsn, ui32 chunkSize) {
        TBlobStorageGroupInfo groupInfo(TBlobStorageGroupType::Erasure4Plus2Block, 2, 4);
        TIntrusivePtr<TVDiskContext> vctx = new TVDiskContext(
                TActorId(),
                groupInfo.PickTopology(),
                new ::NMonitoring::TDynamicCounters(),
                TVDiskID(),
                nullptr,
                NPDisk::DEVICE_TYPE_UNKNOWN);

        const ui64 pdiskGuid = 19283489374;
        const ui32 appendBlockSize = 4064;
        const ui32 syncLogAdvisedIndexedBlockSize = ui32(1) << ui32(20);
        const ui64 syncLogMaxEntryPointSize = ui64(128) << ui64(10);

        // Create SyncLogRecovery
        NSyncLog::TSyncLogParams params = {
            pdiskGuid,
            chunkSize,
            appendBlockSize,
            syncLogAdvisedIndexedBlockSize,
            vctx->SyncLogCache
        };
        TString explanation;
        auto r = TSyncLogRepaired::Construct(std::move(params), ep.EntryPoint, ep.EntryPointLsn, explanation);
        Y_ABORT_UNLESS(r);
        std::unique_ptr<NSyncLog::TSyncLogRecovery> recovery = std::make_unique<NSyncLog::TSyncLogRecovery>("", std::move(r));
        const ui64 lastLsnOfIndexRecord = recovery->GetLastLsnOfIndexRecord();
        std::unique_ptr<TSyncLogRepaired> repaired = recovery->ReleaseRepaired();

        const ui64 syncLogMaxMemAmount = SyncLogMaxMemAmount;
        const ui64 syncLogMaxDiskAmount = 0;
        const ui32 maxResponseSize = 10 << 20;

        auto slCtx = MakeIntrusive<NSyncLog::TSyncLogCtx>(
            vctx,
            MakeIntrusive<TLsnMngr>(Max(recoveredLsn, ep.EntryPointLsn), lastLsnOfIndexRecord, false),
            nullptr,
            TActorId{},
            TActorId{},
            TActorId{},
            TActorId{},
            syncLogMaxDiskAmount,
            syncLogMaxEntryPointSize,
            syncLogMaxMemAmount,
            maxResponseSize,
            nullptr,
            false,
            TControlWrapper(0, 0, 1),
            false,
            TControlWrapper(20'000'000, 1, 100'000'000'000),
            TControlWrapper(1'000'000, 1, 10'000'000));

        State = std::make_unique<TSyncLogKeeperState>(slCtx, std::move(repaired), syncLogMaxMemAmount, syncLogMaxDiskAmount,
                syncLogMaxEntryPointSize);
        State->Init(nullptr, std::make_shared<TFakeLoggerCtx>(), TActorId{});

        STR << "CREATE STATE entryPointLsn# " << ep.EntryPointLsn <<
            " entryPoint# " << (ep.EntryPoint.empty() ? "<empty>" : "<exists>") << "\n";
        STR << "    GetLastLsnOfIndexRecord# " << lastLsnOfIndexRecord << "\n";
        PrintStatus();
    }

    bool TSyncLogKeeperTest::Trim(ui64 lsn) {
        State->TrimTailEvent(lsn);
        STR << "Trim lsn# " << lsn << "\n";
        bool commit = State->PerformTrimTailAction();
        PrintStatus();
        return commit;
    }

    bool TSyncLogKeeperTest::CutLog(ui64 lsn) {
        State->CutLogEvent(lsn);
        STR << "CutLog lsn# " << lsn << "\n";
        bool commit = State->PerformCutLogAction([] (ui64) {});
        PrintStatus();
        return commit;
    }

    class TCommitWithNoSwapAndDelChunks {
    public:
        TCommitWithNoSwapAndDelChunks()
        {}

        void Start(TSyncLogKeeperState *state, ui64 recoveryLogConfirmedLsn) {
            CommitData = std::make_unique<TSyncLogKeeperCommitData>(state->PrepareCommitData(recoveryLogConfirmedLsn));
            Y_ABORT_UNLESS((!CommitData->SwapSnap || CommitData->SwapSnap->Empty()) &&
                    CommitData->ChunksToDelete.empty());
            STR << "Commit started\n";
            PrintStatus(state);
        }

        TEntryPointPair Finish(TSyncLogKeeperState *state, ui64 commitLsn) {
            TStringStream s;
            TDeltaToDiskRecLog delta(10);
            TEntryPointSerializer entryPointSerializer(CommitData->SyncLogSnap,
                {}, CommitData->RecoveryLogConfirmedLsn);
            entryPointSerializer.Serialize(delta);

            TCommitHistory commitHistory(TInstant(), commitLsn, CommitData->RecoveryLogConfirmedLsn);
            TEvSyncLogCommitDone commitDone(commitHistory, entryPointSerializer.GetEntryPointDbgInfo(),
                std::move(delta), {});

            // apply commit result
            state->ApplyCommitResult(&commitDone);
            STR << "Commit finished lsn# " << commitLsn << "\n";
            PrintStatus(state);

            return {entryPointSerializer.GetSerializedData(), commitLsn};
        }
    private:
        std::unique_ptr<TSyncLogKeeperCommitData> CommitData;
    };

    ////////////////////////////////////////////////////////////////////////////
    // TCommitWithSwap
    // Simulates the committer writing the swap snapshot to disk (assigning fresh
    // chunk indices) and applies the commit result to the keeper state.
    ////////////////////////////////////////////////////////////////////////////
    class TCommitWithSwap {
    public:
        void Start(TSyncLogKeeperState *state, ui64 recoveryLogConfirmedLsn) {
            CommitData = std::make_unique<TSyncLogKeeperCommitData>(state->PrepareCommitData(recoveryLogConfirmedLsn));
            STR << "Swap commit started\n";
        }

        bool HasSwap() const {
            return CommitData->SwapSnap && !CommitData->SwapSnap->Empty();
        }

        TVector<ui32> GetChunksToDelete() const {
            return CommitData->ChunksToDelete;
        }

        TEntryPointPair Finish(TSyncLogKeeperState *state, ui64 commitLsn, ui32 firstChunkIdx, TVector<ui32> *writtenChunks) {
            auto snap = CommitData->SyncLogSnap;
            const ui32 indexBulk = snap->DiskSnapPtr->IndexBulk;
            const ui32 pagesInChunk = snap->DiskSnapPtr->PagesInChunk;

            TDeltaToDiskRecLog delta(indexBulk);
            auto &swap = CommitData->SwapSnap;
            ui32 chunkIdx = firstChunkIdx;
            if (swap && !swap->Empty()) {
                ui32 total = swap->Size();
                ui32 pos = 0;
                while (pos < total) {
                    ui32 m = Min(pagesInChunk, total - pos);
                    TVector<TSyncLogPageSnap> pages;
                    for (ui32 i = 0; i < m; ++i) {
                        pages.push_back((*swap)[pos + i]);
                    }
                    delta.Append(chunkIdx, pages);
                    if (writtenChunks) {
                        writtenChunks->push_back(chunkIdx);
                    }
                    ++chunkIdx;
                    pos += m;
                }
            }

            TEntryPointSerializer entryPointSerializer(snap, {}, CommitData->RecoveryLogConfirmedLsn);
            entryPointSerializer.Serialize(delta);
            TCommitHistory commitHistory(TInstant(), commitLsn, CommitData->RecoveryLogConfirmedLsn);
            TEvSyncLogCommitDone commitDone(commitHistory, entryPointSerializer.GetEntryPointDbgInfo(),
                std::move(delta), std::move(CommitData->ChunksToDelete));
            state->ApplyCommitResult(&commitDone);
            STR << "Swap commit finished lsn# " << commitLsn << "\n";
            return {entryPointSerializer.GetSerializedData(), commitLsn};
        }

    private:
        std::unique_ptr<TSyncLogKeeperCommitData> CommitData;
    };

    TEntryPointPair TSyncLogKeeperTest::SpillThrough(ui64 lsn) {
        UNIT_ASSERT(CutLog(lsn + 1));
        TCommitWithSwap commit;
        commit.Start(State.get(), lsn);
        UNIT_ASSERT(commit.HasSwap());
        return commit.Finish(State.get(), lsn + 1, 1000, nullptr);
    }

    static bool Contains(const TVector<ui32> &v, ui32 x) {
        return std::find(v.begin(), v.end(), x) != v.end();
    }

    void TSyncLogKeeperTest::RunDisposeTest(bool trimDuringWrite) {
        CreateState(TEntryPointPair{TString(), 0});

        // write sample payload
        ui64 lsn = 0;
        for (ui64 i = 0; i < 10; ++i) {
            PayloadWriter.WriteToLog(State.get(), &lsn);
        }

        // Force a swap-to-disk commit so the disk sync log gets some chunks.
        bool commit = CutLog(100);
        Y_ABORT_UNLESS(commit);

        TCommitWithSwap swapCommit;
        swapCommit.Start(State.get(), 0);
        Y_ABORT_UNLESS(swapCommit.HasSwap());
        TVector<ui32> writtenChunks;
        swapCommit.Finish(State.get(), 11, 1000, &writtenChunks);
        Y_ABORT_UNLESS(!writtenChunks.empty());

        // disk sync log must be non-empty now
        UNIT_ASSERT(!State->GetSyncLogSnapshot()->DiskSnapPtr->Empty());

        // The committer appended to the last disk chunk and allocated one new chunk
        // before the next allocation failed.
        const ui32 appendedChunk = writtenChunks.back();
        const ui32 orphanChunk = 2000;
        if (trimDuringWrite) {
            State->BaldLogEvent(true);
        }
        State->DisposeDiskSyncLog({{appendedChunk, orphanChunk}, {}});

        // disk log must be dropped immediately
        UNIT_ASSERT(State->GetSyncLogSnapshot()->DiskSnapPtr->Empty());

        // Drive the disposal commit: swap must be suppressed and all disk chunks +
        // orphan must be scheduled for deletion.
        TCommitWithSwap disposalCommit;
        disposalCommit.Start(State.get(), 11);
        UNIT_ASSERT(!disposalCommit.HasSwap());

        TVector<ui32> chunksToDelete = disposalCommit.GetChunksToDelete();
        UNIT_ASSERT_VALUES_EQUAL(chunksToDelete.size(), writtenChunks.size() + 1);
        for (ui32 c : writtenChunks) {
            UNIT_ASSERT_C(Contains(chunksToDelete, c), "disk chunk# " << c << " not scheduled for deletion");
        }
        UNIT_ASSERT_C(Contains(chunksToDelete, orphanChunk), "orphan chunk not scheduled for deletion");

        TVector<ui32> nothingWritten;
        disposalCommit.Finish(State.get(), 12, 3000, &nothingWritten);
        UNIT_ASSERT(nothingWritten.empty());

        // disk log stays empty after the disposal commit
        UNIT_ASSERT(State->GetSyncLogSnapshot()->DiskSnapPtr->Empty());

        UNIT_ASSERT_VALUES_EQUAL(State->GetChunksToForget(), TVector<ui32>{orphanChunk});
        State->FreeChunkEvent(appendedChunk);
        UNIT_ASSERT_VALUES_EQUAL(State->GetChunksToForget(), TVector<ui32>{appendedChunk});
    }

    void TSyncLogKeeperTest::Run() {
        TEntryPointPair entryPointPair;
        CreateState(TEntryPointPair{TString(), 0});
        // start with empty log
        ui64 lsn = 0;
        bool commit = false;
        // write sample payload
        for (ui64 i = 0; i < 10; ++i) {
            PayloadWriter.WriteToLog(State.get(), &lsn);
        }
        PrintStatus();

        // Trim all written data
        commit = Trim(10);
        Y_ABORT_UNLESS(!commit);

        // Try to cut log and initiate commit
        commit = CutLog(12);
        Y_ABORT_UNLESS(commit);

        // start parallel commit
        TCommitWithNoSwapAndDelChunks parallelCommit;
        parallelCommit.Start(State.get(), 10);

        // write more messages during parallel commit
        lsn = 21;
        for (ui64 i = 0; i < 10; ++i) {
            PayloadWriter.WriteToLog(State.get(), &lsn);
        }
        PrintStatus();

        // commit finished with lsn=31
        entryPointPair = parallelCommit.Finish(State.get(), 31);

        // trim all written data
        commit = Trim(31);
        Y_ABORT_UNLESS(!commit);

        commit = CutLog(31);
        Y_ABORT_UNLESS(commit);

        // start parallel commit
        TCommitWithNoSwapAndDelChunks parallelCommit2;
        parallelCommit2.Start(State.get(), 31);

        // commit finished with lsn=33
        entryPointPair = parallelCommit2.Finish(State.get(), 33);

        STR << "\n************************** RESTART ***********************************************************\n\n";

        ////////////////////////////////////////////////////////////////////////////////////
        // RESTART
        ////////////////////////////////////////////////////////////////////////////////////
        State.reset();
        CreateState(entryPointPair);

        // imitate other VDisk that is syncing with current VDisk
        const ui64 syncedLsn = 31;
        const ui64 dbBirthLsn = 0;
        NSyncLog::TLogEssence e;
        State->FillInSyncLogEssence(&e);
        auto reportInternals = [] () { return TString(); };
        TWhatsNextOutcome outcome = WhatsNext("", syncedLsn, dbBirthLsn, &e, reportInternals);
        STR << "Sync result: outcome# " << Name2Str(outcome.WhatsNext)
            << " explanation# " << outcome.Explanation << "\n";
        UNIT_ASSERT(outcome.WhatsNext == EReadWhatsNext::EWnDiskSynced);
    }

    ////////////////////////////////////////////////////////////////////////////
    // Unit tests
    ////////////////////////////////////////////////////////////////////////////
    void TSyncLogKeeperTest::RunRecoveryBaseTest() {
        CreateState({});
        State->PerformInitialCommit();
        State->AdvanceRecoveryBase(9);
        Trim(3);
        UNIT_ASSERT_VALUES_EQUAL(State->GetSyncLogSnapshot()->LogStartLsn, 10);
        UNIT_ASSERT(State->PerformInitialCommit());
        TCommitWithNoSwapAndDelChunks commit;
        commit.Start(State.get(), 9);
        const TEntryPointPair entryPoint = commit.Finish(State.get(), 10);
        CreateState(entryPoint);
        UNIT_ASSERT_VALUES_EQUAL(State->GetSyncLogSnapshot()->LogStartLsn, 10);
        State->AdvanceRecoveryBase(9);
        UNIT_ASSERT(!State->PerformInitialCommit());
    }

    void TSyncLogKeeperTest::RunPeerReadRangeTest(ui64 snapshotLast) {
        CreateState({});
        ui64 lsn = 0;
        WriteThrough(lsn, Min<ui64>(10, snapshotLast));
        if (snapshotLast <= 10) {
            State->NotePeerReadSnapshot(1, 1);
        }
        WriteThrough(lsn, 10);
        SpillThrough(10);
        lsn = 11;
        if (snapshotLast > 10) {
            WriteThrough(lsn, snapshotLast);
            State->NotePeerReadSnapshot(1, 1);
        }

        State->BaldLogEvent(true); // Drop the chunk ending at 10.
        UNIT_ASSERT_VALUES_EQUAL(State->GetSyncLogSnapshot()->LogStartLsn, 11);
        WriteThrough(lsn, 20);
        State->NotePeerReadSnapshot(2, 20);
        UNIT_ASSERT(CutLog(21));
        const auto data = State->PrepareCommitData(20);
        // A reply ending exactly at 10 can resume. So can a partial reply from a
        // snapshot that extends beyond the cut, even though its request started at 1.
        UNIT_ASSERT_VALUES_EQUAL_C(data.SyncLogSnap->LogStartLsn, snapshotLast < 10 ? 21u : 11u,
            "snapshotLast# " << snapshotLast);
    }

    void TSyncLogKeeperTest::RunUnseenPeerAfterRestartTest() {
        CreateState({});
        ui64 lsn = 0;
        WriteThrough(lsn, 10);
        Trim(5);
        CreateState(SpillThrough(10));

        lsn = 11;
        WriteThrough(lsn, 20);
        State->NotePeerReadSnapshot(1, 20);
        UNIT_ASSERT(CutLog(21));
        const auto data = State->PrepareCommitData(20);
        // An unseen neighbor could have received a cursor through 10 before restart.
        UNIT_ASSERT_VALUES_EQUAL(data.SyncLogSnap->LogStartLsn, 6u);
    }

    void TSyncLogKeeperTest::RunRecoveredFullSyncCursorTest() {
        // The birth LSN can be durable before its SyncLog entry point is written.
        CreateState({}, 10);
        State->AdvanceRecoveryBase(10);
        State->PerformTrimTailAction();
        ui64 lsn = 10;
        WriteThrough(lsn, 20);
        State->NotePeerReadSnapshot(1, 20);
        UNIT_ASSERT(CutLog(21));
        UNIT_ASSERT_VALUES_EQUAL(State->PrepareCommitData(20).SyncLogSnap->LogStartLsn, 11u);
    }

    void TSyncLogKeeperTest::RunFullSyncReservationTest(bool previousCursorStillUsable) {
        CreateState({});
        State->AdvanceRecoveryBase(10);
        State->PerformTrimTailAction();
        ui64 lsn = 10;
        WriteThrough(lsn, 30);
        if (previousCursorStillUsable) {
            State->NotePeerReadSnapshot(1, 15);
        }
        UNIT_ASSERT(!State->ReserveFullSync(1, 9));
        UNIT_ASSERT(State->ReserveFullSync(1, 20));
        UNIT_ASSERT(State->ReserveFullSync(1, 25));
        State->NotePeerReadSnapshot(1, 28, /*speculative=*/true);
        State->NotePeerReadSnapshot(2, 30);
        UNIT_ASSERT(CutLog(31));
        const auto data = State->PrepareCommitData(30);
        // Neither the first scan nor its retry acknowledges completion.
        UNIT_ASSERT_VALUES_EQUAL(data.SyncLogSnap->LogStartLsn, previousCursorStillUsable ? 16u : 21u);
    }

    void TSyncLogKeeperTest::RunDoNotKeepSpillTest() {
        CreateState({});
        ui64 lsn = 0;
        WriteThrough(lsn, 10);
        SpillThrough(10);
        State->BaldLogEvent(true);
        UNIT_ASSERT_VALUES_EQUAL(State->GetSyncLogSnapshot()->LogStartLsn, 11u);

        const TBlobStorageGroupType groupType(TBlobStorageGroupType::Erasure4Plus2Block);
        const TLogoBlobID id(42, 1, 1, 0, 1, 0);
        const ui64 flagLsn = 12;
        lsn = flagLsn;
        PayloadWriter.WriteDoNotKeep(State.get(), flagLsn, id);
        WriteThrough(lsn, 20);
        State->NotePeerReadSnapshot(2, 20);
        UNIT_ASSERT(CutLog(21));
        const auto data = State->PrepareCommitData(20);
        UNIT_ASSERT(data.SyncLogSnap->LogStartLsn < flagLsn);
        UNIT_ASSERT(data.SwapSnap);
        TMemRecLogSnapshot::TIterator it(data.SwapSnap.Get());
        it.Seek(flagLsn);
        UNIT_ASSERT(it.Valid());
        UNIT_ASSERT(it.Get()->Lsn == flagLsn && it.Get()->RecType == TRecordHdr::RecLogoBlob);
        UNIT_ASSERT_VALUES_EQUAL(it.Get()->GetLogoBlob()->LogoBlobID(), id);
        UNIT_ASSERT(it.Get()->GetLogoBlob()->Ingress.IsDoNotKeep(groupType));
    }

    void TSyncLogKeeperTest::RunEvictedDoNotKeepTest() {
        CreateState({}, 0, 4096); // One page per chunk, two chunks allowed.
        ui64 lsn = 1;
        PayloadWriter.WriteDoNotKeep(State.get(), lsn, TLogoBlobID(42, 1, 1, 0, 1, 0));
        SpillThrough(lsn);
        ++lsn; // Entry point.
        WriteThrough(lsn, 999);
        const ui64 secondFlagLsn = ++lsn;
        const TLogoBlobID secondId(42, 1, 2, 0, 1, 0);
        PayloadWriter.WriteDoNotKeep(State.get(), secondFlagLsn, secondId);
        WriteThrough(lsn, 1020);

        // Spilling two pages evicts the chunk with the first flag.
        constexpr ui64 firstCut = 350;
        UNIT_ASSERT(CutLog(firstCut));
        TCommitWithSwap eviction;
        eviction.Start(State.get(), lsn);
        UNIT_ASSERT_VALUES_EQUAL(eviction.GetChunksToDelete().size(), 1u);
        eviction.Finish(State.get(), lsn + 1, 2000, nullptr);
        UNIT_ASSERT_VALUES_EQUAL(State->GetSyncLogSnapshot()->LogStartLsn, 2u);

        State->NotePeerReadSnapshot(2, lsn);
        UNIT_ASSERT(CutLog(lsn + 1));
        const auto data = State->PrepareCommitData(lsn);
        UNIT_ASSERT_GT(data.SyncLogSnap->LogStartLsn, firstCut);
        UNIT_ASSERT(data.SyncLogSnap->LogStartLsn < secondFlagLsn);
        UNIT_ASSERT(data.SwapSnap && !data.SwapSnap->Empty());
        // Drop all complete pages before the cursor from which the builder can read the flag.
        UNIT_ASSERT((*data.SwapSnap)[0].GetLastLsn() >= secondFlagLsn - 1);
        TMemRecLogSnapshot::TIterator it(data.SwapSnap.Get());
        it.Seek(secondFlagLsn);
        UNIT_ASSERT(it.Valid() && it.Get()->Lsn == secondFlagLsn && it.Get()->RecType == TRecordHdr::RecLogoBlob);
        UNIT_ASSERT_VALUES_EQUAL(it.Get()->GetLogoBlob()->LogoBlobID(), secondId);
        UNIT_ASSERT(it.Get()->GetLogoBlob()->Ingress.IsDoNotKeep(TBlobStorageGroupType::Erasure4Plus2Block));
    }

    // On memory overflow the keeper drops pages that are no longer needed. A page that ends with the first record
    // still needed (neither trimmed nor written to disk) must stay, or a neighbour synced up to the record before it
    // skips that record.
    void TSyncLogKeeperTest::RunMemOverflowTest() {
        SyncLogMaxMemAmount = 2 * 4064; // two memory pages, so that four pages overflow it
        CreateState({});
        ui64 lsn = 0;
        auto memPages = [&] { return State->GetSyncLogSnapshot()->MemSnapPtr->Size(); };
        while (memPages() < 2) {
            PayloadWriter.WriteToLog(State.get(), &lsn);
        }
        const ui64 firstPageLastLsn = lsn - 1; // the record just written opened the second page
        while (memPages() < 4) {
            PayloadWriter.WriteToLog(State.get(), &lsn);
        }

        // the neighbours have confirmed everything up to the record before the last one of the first page
        const ui64 confirmedLsn = firstPageLastLsn - 1;
        Trim(confirmedLsn);
        UNIT_ASSERT_VALUES_EQUAL(State->GetSyncLogSnapshot()->LogStartLsn, firstPageLastLsn);
        State->PerformMemOverflowAction();
        PrintStatus("after memory overflow: ");

        const TSyncLogSnapshotPtr snap = State->GetSyncLogSnapshot();
        TMemRecLogSnapshot::TIterator it(snap->MemSnapPtr);
        it.Seek(confirmedLsn + 1);
        UNIT_ASSERT_C(it.Valid(), "no records after lsn# " << confirmedLsn);
        UNIT_ASSERT_VALUES_EQUAL_C(it.Get()->Lsn, confirmedLsn + 1,
            "a neighbour synced up to lsn# " << confirmedLsn << " would skip a record; boundaries# "
            << snap->BoundariesToString());
    }

    Y_UNIT_TEST_SUITE(TBlobStorageSyncLogKeeper) {
        Y_UNIT_TEST(MemOverflowKeepsTheFirstNeededRecord) {
            TSyncLogKeeperTest test;
            test.RunMemOverflowTest();
        }

        Y_UNIT_TEST(SpillSkipsFlagFreePagesAfterDoNotKeepChunkEviction) {
            TSyncLogKeeperTest test;
            test.RunEvictedDoNotKeepTest();
        }

        Y_UNIT_TEST(SpillRetainsMemoryOnlyDoNotKeepForStalePeer) {
            TSyncLogKeeperTest test;
            test.RunDoNotKeepSpillTest();
        }

        Y_UNIT_TEST(SpillPreservesPossiblePeerReadCursors) {
            TSyncLogKeeperTest test;
            for (ui64 snapshotLast : {9u, 10u, 12u}) {
                test.RunPeerReadRangeTest(snapshotLast);
            }
        }

        Y_UNIT_TEST(SpillPreservesUnseenPeerAfterRestart) {
            TSyncLogKeeperTest test;
            test.RunUnseenPeerAfterRestartTest();
        }

        Y_UNIT_TEST(SpillPreservesBirthLsnOfferedBeforeRestart) {
            TSyncLogKeeperTest test;
            test.RunRecoveredFullSyncCursorTest();
        }

        Y_UNIT_TEST(FullSyncRetryPreservesResumeCursors) {
            TSyncLogKeeperTest test;
            test.RunFullSyncReservationTest(false);
            test.RunFullSyncReservationTest(true);
        }

        Y_UNIT_TEST(RecoveryBaseSurvivesEntryPointReload) {
            TSyncLogKeeperTest test;
            test.RunRecoveryBaseTest();
        }


        Y_UNIT_TEST(CutLog_EntryPointNewFormat) {
            TSyncLogKeeperTest test;
            test.Run();
        }

        Y_UNIT_TEST(DisposeDiskSyncLogOnOutOfSpace) {
            TSyncLogKeeperTest test;
            test.RunDisposeTest(false);
        }

        Y_UNIT_TEST(DisposeWaitsForReadersOfConcurrentlyTrimmedChunk) {
            TSyncLogKeeperTest test;
            test.RunDisposeTest(true);
        }

        Y_UNIT_TEST(WhatsNextReadsMemoryWhenCacheStartsBeforeDisk) {
            const ui64 logStartLsn = 61651193845;
            const ui64 firstMemLsn = 61651094865;
            const ui64 lastMemLsn = 61659572661;
            const ui64 firstDiskLsn = 61651193845;
            const ui64 lastDiskLsn = 61657894935;
            const ui64 dbBirthLsn = 361818;
            const ui64 syncedLsn = lastDiskLsn;

            TLogEssence e(
                logStartLsn,
                false,
                false,
                firstMemLsn,
                lastMemLsn,
                firstDiskLsn,
                lastDiskLsn);

            TWhatsNextOutcome outcome = WhatsNext("", syncedLsn, dbBirthLsn, &e, [] {
                return TString("stale memory cache prefix before disk start");
            });
            UNIT_ASSERT_C(outcome.WhatsNext == EWnMemRead,
                "unexpected outcome# " << Name2Str(outcome.WhatsNext)
                << " explanation# " << outcome.Explanation);
        }

        Y_UNIT_TEST(WhatsNextAcceptsConfirmedReadAfterGap) {
            const TLogEssence e(11, true, false, 0, 0, 11, 20);
            const ui64 dbBirthLsn = 8;
            const ui64 confirmedLsn = 25;
            auto outcome = [&](ui64 cursor, ui64 birthLsn, std::optional<ui64> confirmed = std::nullopt) {
                return WhatsNext("", cursor, birthLsn, &e, [] { return TString(); }, confirmed).WhatsNext;
            };

            UNIT_ASSERT(outcome(confirmedLsn, dbBirthLsn, confirmedLsn) == EWnDiskSynced);
            UNIT_ASSERT(outcome(confirmedLsn + 1, dbBirthLsn, confirmedLsn) == EWnError);
            UNIT_ASSERT(outcome(confirmedLsn, dbBirthLsn) == EWnError);
            UNIT_ASSERT(outcome(9, dbBirthLsn, confirmedLsn) == EWnFullSync);
            UNIT_ASSERT(outcome(22, 23, confirmedLsn) == EWnFullSync);
        }

    }

} // NKikimr
