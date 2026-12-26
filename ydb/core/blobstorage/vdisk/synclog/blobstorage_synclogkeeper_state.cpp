#include "blobstorage_synclogkeeper_state.h"

#include <ydb/core/blobstorage/vdisk/hulldb/generic/hullds_sst_it.h>
#include <ydb/core/blobstorage/vdisk/synclog/blobstorage_synclog_private_events.h>
#include <ydb/core/blobstorage/vdisk/synclog/phantom_flag_storage/phantom_flag_chunk_extractor.h>
#include <ydb/core/blobstorage/vdisk/synclog/phantom_flag_storage/phantom_flag_storage_builder.h>
#include <ydb/core/blobstorage/vdisk/synclog/blobstorage_synclogmsgreader.h>

using namespace NKikimrServices;

namespace NKikimr {
    namespace NSyncLog {

        ////////////////////////////////////////////////////////////////////////////
        // Utilities
        ////////////////////////////////////////////////////////////////////////////
        namespace {
            static ui32 CalcMaxMemPages(ui64 maxMemAmount, ui32 appendBlockSize) {
                ui32 maxMemPages = maxMemAmount / appendBlockSize;
                return (maxMemPages < 2) ? 2 : maxMemPages;
            }

            static ui32 CalcMaxDiskChunks(ui64 maxDiskAmount, ui32 chunkSize) {
                ui32 maxDiskChunks = maxDiskAmount / chunkSize;
                return (maxDiskChunks < 2) ? 2 : maxDiskChunks;
            }

        } // namespace

        ////////////////////////////////////////////////////////////////////////////
        // TSyncLogKeeperState
        ////////////////////////////////////////////////////////////////////////////
        TSyncLogKeeperState::TSyncLogKeeperState(
                TIntrusivePtr<TSyncLogCtx> slCtx,
                std::unique_ptr<TSyncLogRepaired> repaired,
                ui64 syncLogMaxMemAmount,
                ui64 syncLogMaxDiskAmount,
                ui64 syncLogMaxEntryPointSize)
            : SlCtx(std::move(slCtx))
            , SyncLogPtr(std::move(repaired->SyncLogPtr))
            , ChunksToDelete(std::move(repaired->ChunksToDelete))
            , LastCommit(repaired->CommitHistory)
            , MaxMemPages(CalcMaxMemPages(syncLogMaxMemAmount, SyncLogPtr->GetAppendBlockSize()))
            , MaxDiskChunks(CalcMaxDiskChunks(syncLogMaxDiskAmount, SyncLogPtr->GetChunkSize()))
            , SyncLogMaxEntryPointSize(syncLogMaxEntryPointSize)
            , NeedsInitialCommit(repaired->NeedsInitialCommit)
            , PhantomFlagStorageState(SlCtx)
            , EnablePhantomFlagStorage(SlCtx->EnablePhantomFlagStorage)
            , EnablePersistentPhantomFlagStorage(SlCtx->EnablePersistentPhantomFlagStorage)
            , PhantomFlagStorageLimit(SlCtx->PhantomFlagStorageLimit)
            , VolatilePhantomFlagStorageBlobSizeLimit(SlCtx->VolatilePhantomFlagStorageBlobSizeLimit)
            , SelfOrderNumber(SlCtx->VCtx->Top->GetOrderNumber(SlCtx->VCtx->ShortSelfVDisk))
        {
            Y_VERIFY_S(SlCtx->VCtx->Top->GetTotalVDisksNum() <= MaxPossibleDisksInGroup,
                    "Bad erasure# " << TBlobStorageGroupType::ErasureSpeciesName(SlCtx->VCtx->Top->GType.GetErasure()));
            SyncedLsns.resize(SlCtx->VCtx->Top->GetTotalVDisksNum());
            SyncedLsns[SelfOrderNumber] = Max<ui64>();
            // A pre-restart full sync can advertise a recovered DB birth LSN even
            // before the SyncLog entry point storing that base has been committed.
            const ui64 recoveredLsn = SlCtx->LsnMngr->GetOriginallyRecoveredLsn();
            const ui64 lastLsn = SyncLogPtr->GetLastLsn();
            PeerResumeRanges.resize(SyncedLsns.size(), {0, Max(recoveredLsn, lastLsn)});
            if (lastLsn && lastLsn >= SyncLogPtr->GetFirstLsn()) {
                PossibleDoNotKeepLsns.emplace_back(0, lastLsn);
            }
            SyncedMask.reset();
            SyncedMask.set(SelfOrderNumber, true);
        }

        void TSyncLogKeeperState::Init(std::shared_ptr<IActorNotify> notifier,
                std::shared_ptr<ILoggerCtx> loggerCtx, const TActorId& selfId) {
            Notifier = std::move(notifier);
            LoggerCtx = std::move(loggerCtx);
            SelfId = selfId;

            if (EnablePersistentPhantomFlagStorage) {
                TPhantomFlagStorageData phantomFlagStorageData = SyncLogPtr->GetPhantomFlagStorageData();
                ChunksToExtract = SyncLogPtr->GetChunksToExtract();
                PhantomFlagStorageState.InitializePersistent(std::move(phantomFlagStorageData), SelfId,
                        SlCtx->ChunkKeeperId, SyncLogPtr->GetAppendBlockSize());
                for (const auto& [chunkIdx, usedPagesNum] : ChunksToExtract) {
                    // No snapshot readers survive restart to send TEvSyncLogFreeChunk.
                    // Forget the source once its deletion commits.
                    ChunksToForgetPending.insert(chunkIdx);
                    TActivationContext::Register(CreatePhantomFlagChunkExtractorActor(
                            SlCtx, PhantomFlagStorageState.GetProcessorId(),
                            TDeletedChunk{chunkIdx, usedPagesNum},
                            SyncLogPtr->GetAppendBlockSize(), nullptr, SyncedMask));
                }
            }
        }

        void TSyncLogKeeperState::FillInSpaceStat(TEvSyncLogSpaceStatResult *result) const {
            const TSyncLogDiskSpaceStat stat = SyncLogPtr->GetDiskSpaceStat();
            result->ChunkSizeBytes = stat.ChunkSizeBytes;
            result->ActiveChunkCount = stat.ActiveChunkCount;
            result->UsedBytes = stat.UsedBytes;
            result->FreeBytes = stat.FreeBytes;
        }

        // Calculate first lsn in recovery log we must keep
        ui64 TSyncLogKeeperState::CalculateFirstLsnToKeep() const {
            // calculate first lsn for data
            ui64 firstDataInRecovLogLsnToKeep = CalculateFirstDataInRecovLogLsnToKeep();
            // we still want to keep data in recovery log
            ui64 result = Min(firstDataInRecovLogLsnToKeep, LastCommit.FirstLsnToKeep());
            return result;
        }

        TString TSyncLogKeeperState::CalculateFirstLsnToKeepDecomposed() const {
            TStringStream str;
            str << "{FreeUpToLsn# " << FreeUpToLsn
                << " LastCommit.EntryPointLsn# " << LastCommit.EntryPointLsn
                << " LastCommit.RecoveryLogConfirmedLsn# " << LastCommit.RecoveryLogConfirmedLsn
                << " TrimTailLsn# " << TrimTailLsn
                << " firstDataInRecovLogLsnToKeep# " << SyncLogPtr->FirstLsnToKeep()
                << " firstDataInRecovLogLsnToKeepDecomposed# " << SyncLogPtr->FirstLsnToKeepDecomposed()
                << "}";
            return str.Str();
        }

        void TSyncLogKeeperState::PutOne(const TRecordHdr *rec, ui32 size) {
            PutMany(rec, size);
        }

        void TSyncLogKeeperState::PutMany(const void *buf, ui32 size) {
            Y_DEBUG_ABORT_UNLESS(size);
            if (EnablePersistentPhantomFlagStorage) {
                // Persistent mode extracts flags from the disk chunks when they are evicted.
                SyncLogPtr->PutMany(buf, size);
            } else {
                const bool captureFlags = PhantomFlagStorageState.IsActive();
                const auto& groupType = SlCtx->VCtx->Top->GType;
                const auto* rec = static_cast<const TRecordHdr*>(buf);
                while (size) {
                    const ui32 recSize = rec->GetSize();
                    Y_DEBUG_ABORT_UNLESS(recSize <= size);
                    SyncLogPtr->PutOne(rec, recSize);
                    if (rec->RecType == TRecordHdr::RecLogoBlob) {
                        const auto* blob = rec->GetLogoBlob();
                        if (blob->Ingress.IsDoNotKeep(groupType)) {
                            if (PossibleDoNotKeepLsns.empty() ||
                                    PossibleDoNotKeepLsns.back().Last < SyncLogPtr->GetLastMemPageFirstLsn()) {
                                PossibleDoNotKeepLsns.emplace_back(rec->Lsn, rec->Lsn);
                            } else {
                                PossibleDoNotKeepLsns.back().Last = rec->Lsn;
                            }
                        }
                        if (captureFlags) {
                            PhantomFlagStorageState.ProcessBlobRecordFromSyncLog(blob,
                                    PhantomFlagStorageLimit, VolatilePhantomFlagStorageBlobSizeLimit);
                        }
                    }
                    rec = rec->Next();
                    size -= recSize;
                }
            }

            if (SyncLogPtr->GetNumberOfPagesInMemory() > MaxMemPages) {
                DelayedActions.MemOverflow = true;
            }
        }

        // put the whole level into SyncLog
        void TSyncLogKeeperState::PutLevelSegment(const TLevelSegment<TKeyLogoBlob, TMemRecLogoBlob> *seg) {
            char buffer[MaxRecFullSize];
            TLevelSegment<TKeyLogoBlob, TMemRecLogoBlob>::TMemIterator it(seg);
            ui64 lsn = seg->Info.FirstLsn;
            it.SeekToFirst();
            while (it.Valid()) {
                ui32 len = TSerializeRoutines::SetLogoBlob(SlCtx->VCtx->Top->GType,
                        buffer,
                        lsn,
                        it.GetCurKey().LogoBlobID(),
                        it.GetMemRec().GetIngress());
                Y_DEBUG_ABORT_UNLESS(len <= sizeof(buffer));
                PutOne(reinterpret_cast<const TRecordHdr *>(buffer), len);
                it.Next();
                ++lsn;
            }
            Y_VERIFY_S(lsn <= seg->Info.LastLsn + 1, SlCtx->VCtx->VDiskLogPrefix);
        }

        void TSyncLogKeeperState::AdvanceRecoveryBase(ui64 lsn) {
            Y_ABORT_UNLESS(lsn != Max<ui64>());
            RecoveryBaseLsn = Max(RecoveryBaseLsn, lsn);
            if (lsn && SyncLogPtr->GetFirstLsn() <= RecoveryBaseLsn) {
                TrimTailEvent(RecoveryBaseLsn);
                // Persist LogStartLsn even when advancing an empty journal removes no chunks.
                NeedsInitialCommit = true;
            }
        }

        void TSyncLogKeeperState::TrimTailEvent(ui64 trimTailLsn) {
            YDB_LOG_DEBUG_CTX_COMP(*LoggerCtx, BS_SYNCLOG, VDISKP(SlCtx->VCtx->VDiskLogPrefix, "KEEPER: TEvSyncLogTrim: trimLsn# %" PRIu64, trimTailLsn));

            TrimTailLsn = trimTailLsn;
            DelayedActions.TrimTail = true;
        }

        void TSyncLogKeeperState::BaldLogEvent(bool dropChunksExplicitly) {
            if (dropChunksExplicitly) {
                TSyncLogSnapshotPtr snapshot = SyncLogPtr->GetSnapshot();
                const ui32 numCurChunks = SyncLogPtr->GetSizeInChunks();
                if (numCurChunks > 0) {
                    TVector<TDeletedChunk> droppedChunks = SyncLogPtr->TrimLogByRemovingChunks(numCurChunks, Notifier);
                    DropUnsyncedChunks(droppedChunks, snapshot);
                }

                YDB_LOG_DEBUG_CTX_COMP(*LoggerCtx, BS_SYNCLOG, VDISKP(SlCtx->VCtx->VDiskLogPrefix, "KEEPER: TEvSyncLogBaldLog DropChunksExplicitly: numChunks# %" PRIu32, numCurChunks));
            } else {
                const ui64 baldLsn = SyncLogPtr->GetLastLsn();
                YDB_LOG_DEBUG_CTX_COMP(*LoggerCtx, BS_SYNCLOG, VDISKP(SlCtx->VCtx->VDiskLogPrefix, "KEEPER: TEvSyncLogBaldLog: baldLsn# %" PRIu64, baldLsn));

                TrimTailLsn = baldLsn;
                DelayedActions.TrimTail = true;
            }
        }

        void TSyncLogKeeperState::CutLogEvent(ui64 freeUpToLsn) {
            YDB_LOG_DEBUG_CTX_COMP(*LoggerCtx, BS_LOGCUTTER, VDISKP(SlCtx->VCtx->VDiskLogPrefix, "KEEPER: NPDisk::TEvCutLog: freeUpToLsn# %" PRIu64, freeUpToLsn));

            FreeUpToLsn = freeUpToLsn;
            CutLogRetries = 0;
            DelayedActions.CutLog = true;
        }

        void TSyncLogKeeperState::RetryCutLogEvent() {
            ++CutLogRetries;
            if (CutLogRetries > 2) {
                // error condition, retry doens't help
                YDB_LOG_ERROR_CTX_COMP(*LoggerCtx, BS_LOGCUTTER, VDISKP(SlCtx->VCtx->VDiskLogPrefix, "KEEPER: RetryCutLogEvent: limit exceeded; FreeUpToLsn# %" PRIu64, FreeUpToLsn));
            } else {
                YDB_LOG_DEBUG_CTX_COMP(*LoggerCtx, BS_LOGCUTTER, VDISKP(SlCtx->VCtx->VDiskLogPrefix, "KEEPER: RetryCutLogEvent: retried; FreeUpToLsn# %" PRIu64, FreeUpToLsn));

                // retry event with old value of FreeUpToLsn
                DelayedActions.CutLog = true;
            }
        }

        void TSyncLogKeeperState::FreeChunkEvent(ui32 chunkIdx) {
            YDB_LOG_DEBUG_CTX_COMP(*LoggerCtx, BS_SYNCLOG, VDISKP(SlCtx->VCtx->VDiskLogPrefix, "KEEPER: TEvSyncLogFreeChunk: chunkIdx# %" PRIu32, chunkIdx));
            const size_t n = DeletedChunksPending.erase(chunkIdx);
            Y_ABORT_UNLESS(n == 1);
            if (DeletedChunks.erase(chunkIdx)) {
                ChunksToForget.push_back(chunkIdx);
            } else { // we haven't committed this chunk deletion yet, postpone its forgetting
                const auto [it, inserted] = ChunksToForgetPending.insert(chunkIdx);
                Y_ABORT_UNLESS(inserted);
            }
        }

        bool TSyncLogKeeperState::PerformCutLogAction(std::function<void(ui64)> &&notCommitHandler) {
            if (DelayedActions.CutLog) {
                DelayedActions.CutLog = false;
            } else {
                return false;
            }

            const ui64 firstLsnToKeep = CalculateFirstLsnToKeep();
            //
            //       -----------  FreeUpToLsn (excluding)
            //                 \/
            //       -------------------------------------------------> time (lsn)
            //                  ^
            //                  |---------- FirstLsnToKeep
            //
            // ok = firstLsnToKeep >= FreeUpToLsn;
            //
            // if commit == false => no action required
            // if commit == true  => we will do all work in FixMemoryAndDiskOverflow based on FreeUpToLsn

            const bool commit = firstLsnToKeep < FreeUpToLsn;
            if (!commit) {
                notCommitHandler(firstLsnToKeep);
            }

            YDB_LOG_DEBUG_CTX_COMP(*LoggerCtx, BS_LOGCUTTER, VDISKP(SlCtx->VCtx->VDiskLogPrefix, "KEEPER: PerformCutLogAction: commit# %d decomposed# %s", int(commit), CalculateFirstLsnToKeepDecomposed().data()));

            return commit;
        }

        bool TSyncLogKeeperState::PerformTrimTailAction() {
            if (DelayedActions.TrimTail) {
                DelayedActions.TrimTail = false;
            } else {
                return false;
            }

            YDB_LOG_DEBUG_CTX_COMP(*LoggerCtx, BS_SYNCLOG, VDISKP(SlCtx->VCtx->VDiskLogPrefix, "KEEPER: cut log: TrimTailLsn# %" PRIu64 " ChunksToDelete# %s", TrimTailLsn, FormatList(ChunksToDelete).data()));

            TrimLog(Max(TrimTailLsn, RecoveryBaseLsn));
            return !ChunksToDelete.empty();
        }

        void TSyncLogKeeperState::TrimLog(ui64 lsn) {
            auto logger = [this] (const TString &msg) {
                YDB_LOG_INFO_CTX_COMP(*LoggerCtx, BS_SYNCLOG, VDISKP(SlCtx->VCtx->VDiskLogPrefix, "KEEPER: %s", msg.data()));
            };

            TVector<ui32> scheduledChunks = SyncLogPtr->TrimLogByConfirmedLsn(lsn, Notifier, logger);
            ForgetTrimmedDoNotKeepLsns(SyncLogPtr->GetFirstLsn());
            ChunksToDelete.insert(ChunksToDelete.end(), scheduledChunks.begin(), scheduledChunks.end());
            DeletedChunksPending.insert(scheduledChunks.begin(), scheduledChunks.end());
        }

        bool TSyncLogKeeperState::PerformMemOverflowAction() {
            if (DelayedActions.MemOverflow) {
                DelayedActions.MemOverflow = false;
            } else {
                return false;
            }

            // if not enough memory try to remove cache pages
            bool memOverflow = SyncLogPtr->GetNumberOfPagesInMemory() > MaxMemPages;
            if (memOverflow) {
                // RemoveCachedPages takes the last lsn that is not needed: the records up to TrimTailLsn are trimmed,
                // and the records before FirstLsnToKeep() are either trimmed or written to disk
                const ui64 firstLsnToKeep = SyncLogPtr->FirstLsnToKeep();
                Y_DEBUG_ABORT_UNLESS(firstLsnToKeep);
                SyncLogPtr->RemoveCachedPages(MaxMemPages, Max(TrimTailLsn, firstLsnToKeep - 1));
            }

            // if we still have memory overflow, perform write swap to disk
            bool stillMemOverflow = SyncLogPtr->GetNumberOfPagesInMemory() > MaxMemPages;
            return stillMemOverflow;
        }

        bool TSyncLogKeeperState::PerformInitialCommit() {
            return std::exchange(NeedsInitialCommit, false);
        }

        TSyncLogKeeperCommitData TSyncLogKeeperState::PrepareCommitData(ui64 recoveryLogConfirmedLsn) {
            if (!SuppressSwapToDisk && (SyncLogPtr->GetNumberOfPagesInMemory() > MaxMemPages ||
                    !FreeUpToLsnSatisfied())) {
                TrimBeforeSwap(recoveryLogConfirmedLsn);
            }
            // take snap
            TSyncLogSnapshotPtr syncLogSnapshot = SyncLogPtr->GetSnapshot();
            // fix mem and disk overflow
            TMemRecLogSnapshotPtr swapSnap = FixMemoryAndDiskOverflow(syncLogSnapshot);

            // NOTE: if there is no updates going to SyncLog (and recovery log respectively),
            // recoveryLogConfirmedLsn can be very old and pessimistic. And more important, it doens't
            // change in time, because there is updates. That means that we can't cut log even if
            // we write a new entry point! We refine recoveryLogConfirmedLsn by taking into account
            // current entry point.
            // Proof that it's correct. Entry point lsn is already written, it means, that we received all
            // records before this lsn. We take into account these records for new entry point.
            const ui64 refinedRecoveryLogConfirmedLsn = Max(LastCommit.EntryPointLsn, recoveryLogConfirmedLsn);

            TSyncLogKeeperCommitData result(
                    std::move(syncLogSnapshot),
                    std::move(swapSnap),
                    std::exchange(ChunksToDelete, {}),
                    refinedRecoveryLogConfirmedLsn);
            return result;
        }

        ui64 TSyncLogKeeperState::ApplyCommitResult(TEvSyncLogCommitDone *msg) {
            // apply all appends to DiskRecLog and update dbg info
            SyncLogPtr->UpdateDiskIndex(msg->Delta, msg->EntryPointDbgInfo);
            // save last commit info
            LastCommit = msg->CommitInfo;

            for (ui32 chunkIdx : msg->ChunksDeleted) {
                if (ChunksToForgetPending.erase(chunkIdx)) { // this chunk has been released while commit was in flight
                    ChunksToForget.push_back(chunkIdx);
                } else {
                    const auto [it, inserted] = DeletedChunks.insert(chunkIdx);
                    Y_ABORT_UNLESS(inserted);
                }
            }

            const TEntryPointDbgInfo &info = SyncLogPtr->GetLastEntryPointDbgInfo();
            if (info.ByteSize > SyncLogMaxEntryPointSize) {
                YDB_LOG_ERROR_CTX_COMP(*LoggerCtx, BS_SYNCLOG, VDISKP(SlCtx->VCtx->VDiskLogPrefix, "KEEPER: last entry point size " "is too large; LastEntryPointDbgInfo# %s " "SyncLogMaxEntryPointSize# %" PRIu64, info.ToString().data(), SyncLogMaxEntryPointSize));
            }
            const ui64 firstLsnToKeep = CalculateFirstLsnToKeep();
            return firstLsnToKeep;
        }

        void TSyncLogKeeperState::DisposeDiskSyncLog(const TEvSyncLogDiskOutOfSpace& failedCommit) {
            // Retry the aborted deletions with their existing reader-release state.
            ChunksToDelete.insert(ChunksToDelete.end(), failedCommit.ChunksToDelete.begin(), failedCommit.ChunksToDelete.end());
            // Drop every chunk currently in the disk sync log. These chunks may still
            // be referenced by outstanding snapshots, so TrimLogByRemovingChunks attaches
            // a notifier to each of them; the chunk is actually forgotten (TEvChunkForget)
            // only once the last snapshot referencing it is released (see FreeChunkEvent).
            const ui32 numChunks = SyncLogPtr->GetSizeInChunks();
            if (numChunks > 0) {
                for (const TDeletedChunk& chunk : SyncLogPtr->TrimLogByRemovingChunks(numChunks, Notifier)) {
                    ChunksToDelete.push_back(chunk.ChunkIdx);
                    DeletedChunksPending.insert(chunk.ChunkIdx);
                }
                ForgetTrimmedDoNotKeepLsns(SyncLogPtr->GetFirstLsn());
            }

            // An append to an existing chunk follows its snapshot's release notification,
            // even if the chunk was trimmed during the failed commit. Fresh allocations
            // have no readers and can be forgotten as soon as the deletion commits.
            for (ui32 chunkIdx : failedCommit.WrittenChunks) {
                if (!DeletedChunksPending.contains(chunkIdx) && ChunksToForgetPending.insert(chunkIdx).second) {
                    ChunksToDelete.push_back(chunkIdx);
                }
            }

            YDB_LOG_NOTICE_CTX_COMP(*LoggerCtx, BS_SYNCLOG, VDISKP(SlCtx->VCtx->VDiskLogPrefix, "KEEPER: DisposeDiskSyncLog: chunksToDelete# %s", FormatList(ChunksToDelete).data()));
            if (!ChunksToDelete.empty()) {
                DelayedActions.DeleteChunk = true;
            }

            // Do not try to swap memory to disk in the disposal commit, otherwise it
            // would just hit OUT_OF_SPACE again.
            SuppressSwapToDisk = true;
        }

        // Fix Disk overflow, i.e. remove some chunks from SyncLog
        TVector<TDeletedChunk> TSyncLogKeeperState::FixDiskOverflow(ui32 numChunksToAdd) {
            // prepare disk write
            const ui32 numCurChunks = SyncLogPtr->GetSizeInChunks();
            bool diskOverflow = (numCurChunks + numChunksToAdd) > MaxDiskChunks;
            if (numCurChunks && diskOverflow) {
                // NOTE: we can swap many chunks, more than MaxDiskChunks, we have seen this
                const ui32 numChunksToDel = numCurChunks + numChunksToAdd - MaxDiskChunks;
                // returns chunk ids we can schedule for deletion;
                // we can't delete them right now, because they can be used by snapshot
                return SyncLogPtr->TrimLogByRemovingChunks(numChunksToDel, Notifier);
            } else {
                return {};
            }
        }

        TMemRecLogSnapshotPtr TSyncLogKeeperState::BuildSwapSnap() {
            // One-shot suppression: the disposal commit (triggered on OUT_OF_SPACE) must
            // not swap memory to disk, otherwise it would hit OUT_OF_SPACE again.
            if (SuppressSwapToDisk) {
                SuppressSwapToDisk = false;
                YDB_LOG_DEBUG_CTX_COMP(*LoggerCtx, BS_LOGCUTTER, VDISKP(SlCtx->VCtx->VDiskLogPrefix, "KEEPER: BuildSwapSnap: swap suppressed for disposal commit"));
                return {};
            }

            const ui32 pagesInMemory = SyncLogPtr->GetNumberOfPagesInMemory();
            // find mem pages to write to disk
            const bool stillMemOverflow = pagesInMemory > MaxMemPages;
            const ui64 firstLsnToKeep = CalculateFirstLsnToKeep();
            const bool wantToCutRecoveryLog = FreeUpToLsn > firstLsnToKeep;

            TMemRecLogSnapshotPtr swapSnap;
            if (stillMemOverflow || wantToCutRecoveryLog) {
                // we write those records, that are not written to disk yet
                const ui64 diskLastLsn = SyncLogPtr->GetDiskLastLsn();
                // free pages in case of memory overflow
                ui32 freeNPages;
                if (stillMemOverflow) {
                    const ui32 leavePages = Max<ui32>(1, MaxMemPages / 2);
                    freeNPages = pagesInMemory - leavePages;
                } else {
                    freeNPages = 0;
                }

                // if wantToCutRecoveryLog, then FreeUpToLsn must > 0
                Y_VERIFY_S(!wantToCutRecoveryLog || (FreeUpToLsn > 0), SlCtx->VCtx->VDiskLogPrefix);
                const ui64 freeUpToLsn = wantToCutRecoveryLog ? FreeUpToLsn : 0;

                // build swap snap
                swapSnap = SyncLogPtr->BuildMemSwapSnapshot(diskLastLsn, freeUpToLsn, freeNPages);
                YDB_LOG_DEBUG_CTX_COMP(*LoggerCtx, BS_LOGCUTTER, VDISKP(SlCtx->VCtx->VDiskLogPrefix, "KEEPER: BuildSwapSnap: wantToCutRecoveryLog# %" PRIu32 " stillMemOverflow# %" PRIu32 " diskLastLsn# %" PRIu64 " freeUpToLsn# %" PRIu64 " freeNPages# %" PRIu32 " swapSnap# %s", ui32(wantToCutRecoveryLog), ui32(stillMemOverflow), diskLastLsn, freeUpToLsn, freeNPages, (swapSnap ? swapSnap->BoundariesToString().data() : "{Mem: empty}")));
            }

            return swapSnap;
        }

        TMemRecLogSnapshotPtr TSyncLogKeeperState::FixMemoryAndDiskOverflow(const TSyncLogSnapshotPtr& snapshot) {
            // build a bunch of memory pages to swap to disk
            TMemRecLogSnapshotPtr swapSnap = BuildSwapSnap();
            // find out how many new chunks we must add
            ui32 numChunksToAdd = SyncLogPtr->HowManyChunksAdds(swapSnap);
            // get current number of allocated chunks for SyncLog
            ui32 numCurChunks = SyncLogPtr->GetSizeInChunks();

            // if memory synclog is enormously large (hmm, we've seen this after
            // multiple unsuccessful attempts to recover), we want to save to disk
            // too much data and overflow quota, log this event at least
            if (numChunksToAdd > MaxDiskChunks) {
                YDB_LOG_ERROR_CTX_COMP(*LoggerCtx, BS_SYNCLOG, VDISKP(SlCtx->VCtx->VDiskLogPrefix, "KEEPER: we've got disk overflow for SyncLog:" " numCurChunks# %" PRIu32 " numChunksToAdd# %" PRIu32 " MaxDiskChunks# %" PRIu32, numCurChunks, numChunksToAdd, MaxDiskChunks));
            }

            // trim SyncLog in case of disk overflow
            TVector<TDeletedChunk> scheduledChunks = FixDiskOverflow(numChunksToAdd);
            DropUnsyncedChunks(scheduledChunks, snapshot);

            return swapSnap;
        }

        ui64 TSyncLogKeeperState::CalculateFirstDataInRecovLogLsnToKeep() const {
            // what SyncLog thinks about first lsn (including LogStartLsn)
            ui64 firstSyncLogLsnToKeep = SyncLogPtr->FirstLsnToKeep();
            // we don't need records before TrimTailLsn, so take Max
            ui64 firstDataInRecovLogLsnToKeep = Max(TrimTailLsn, firstSyncLogLsnToKeep);
            return firstDataInRecovLogLsnToKeep;
        }

        void TSyncLogKeeperState::ListChunks(const THashSet<TChunkIdx>& chunksOfInterest, THashSet<TChunkIdx>& chunks) {
            auto process = [&](const auto& m) {
                for (const TChunkIdx chunkId : m) {
                    if (chunksOfInterest.contains(chunkId)) {
                        chunks.insert(chunkId);
                    }
                }
            };

            process(ChunksToDelete);

            TSet<ui32> temp;
            SyncLogPtr->GetOwnedChunks(temp);
            process(temp);
        }


        void TSyncLogKeeperState::ExtendPeerResumeRange(ui32 orderNumber, ui64 first, ui64 last) {
            const ui64 logStart = SyncLogPtr->GetFirstLsn();
            auto& range = PeerResumeRanges[orderNumber];
            // Until the peer commits, it can return with any previous cursor still present in SyncLog.
            range.First = logStart && range.Last < logStart - 1 ? first : Min(range.First, first);
            range.Last = Max(range.Last, last);
        }

        void TSyncLogKeeperState::NotePeerReadSnapshot(ui32 orderNumber, ui64 syncedLsn, bool speculative) {
            const ui64 first = SyncLogPtr->GetFirstLsn();
            const ui64 last = SyncLogPtr->GetLastLsn();
            if ((first == 0 || syncedLsn >= first - 1) && syncedLsn >= RecoveryBaseLsn && syncedLsn <= last) {
                // The next request confirms progress. Until then the peer might
                // have received any prefix of this snapshot, including no reply.
                if (speculative) {
                    ExtendPeerResumeRange(orderNumber, syncedLsn, last);
                } else {
                    PeerResumeRanges[orderNumber] = {syncedLsn, last};
                }
            }
        }

        bool TSyncLogKeeperState::ReserveFullSync(ui32 orderNumber, ui64 lsn) {
            const ui64 first = SyncLogPtr->GetFirstLsn();
            const ui64 discarded = first ? first - 1 : 0;
            if (lsn < Max(discarded, TrimTailLsn, RecoveryBaseLsn)) {
                return false;
            }
            ExtendPeerResumeRange(orderNumber, lsn, lsn);
            return true;
        }

        void TSyncLogKeeperState::ForgetTrimmedDoNotKeepLsns(ui64 firstLsn) {
            while (!PossibleDoNotKeepLsns.empty() && PossibleDoNotKeepLsns.front().Last < firstLsn) {
                PossibleDoNotKeepLsns.pop_front();
            }
        }

        void TSyncLogKeeperState::TrimBeforeSwap(ui64 confirmedLsn) {
            const ui64 first = SyncLogPtr->GetFirstLsn();
            if (first <= 1 || SlCtx->IsReadOnlyVDisk || EnablePersistentPhantomFlagStorage ||
                    (EnablePhantomFlagStorage && !PhantomFlagStorageState.IsActive())) {
                return;
            }

            std::optional<ui64> trimThrough;
            for (ui32 i = 0; i < PeerResumeRanges.size(); ++i) {
                const auto& range = PeerResumeRanges[i];
                if (i != SelfOrderNumber && range.Last >= first - 1) {
                    if (range.First < first) {
                        return;
                    }
                    trimThrough = trimThrough ? Min(*trimThrough, range.First) : range.First;
                }
            }
            if (trimThrough) {
                ui64 cut = Min(*trimThrough, confirmedLsn, SyncLogPtr->GetLastLsn());
                if (!PossibleDoNotKeepLsns.empty()) {
                    // The phantom flag builder scans records strictly after LogStartLsn.
                    // Keep the new start strictly before the first potentially needed flag.
                    const ui64 firstFlag = PossibleDoNotKeepLsns.front().First;
                    if (firstFlag <= first + 1) {
                        return;
                    }
                    cut = Min(cut, firstFlag - 2);
                }
                if (cut >= first) {
                    TrimLog(cut);
                }
            }
        }

        void TSyncLogKeeperState::UpdateNeighbourSyncedLsn(ui32 orderNumber, ui64 syncedLsn) {
            SyncedLsns[orderNumber] = std::max(SyncedLsns[orderNumber], syncedLsn);

            // If there are no unsynced disks left, deactivate the PhantomFlagStorage
            // and remove all records from it.
            // TODO: more precise pruning
            ui64 firstStoredLsn = SyncLogPtr->GetFirstLsn();
            if (PhantomFlagStorageState.IsActive()) {
                if (std::all_of(SyncedLsns.begin(), SyncedLsns.end(), [&](ui64 lsn) {
                    return lsn == Max<ui64>() || lsn + 1 >= firstStoredLsn;
                })) {
                    PhantomFlagStorageState.Deactivate();
                }
            }
        }

        void TSyncLogKeeperState::FinishPhantomFlagStorageBuilder(TPhantomFlags&& flags, TPhantomFlagThresholds&& thresholds) {
            PhantomFlagStorageState.FinishInitialBuilding(std::move(flags), std::move(thresholds),
                    PhantomFlagStorageLimit, VolatilePhantomFlagStorageBlobSizeLimit);
        }

        void TSyncLogKeeperState::RecoverPhantomFlagStorage(TPhantomFlagThresholds&& thresholdsBatch, bool eof) {
            PhantomFlagStorageState.Recover(std::move(thresholdsBatch), eof);
        }

        void TSyncLogKeeperState::RequestPhantomFlagStorageSnapshot(TEvPhantomFlagStorageGetSnapshot::TPtr request) const {
            if (PhantomFlagStorageState.IsPersistent()) {
                request->Get()->SyncLogSnapshot = SyncLogPtr->GetSnapshot();
            }
            PhantomFlagStorageState.RequestSnapshot(request);
        }

        void TSyncLogKeeperState::ContinuePhantomFlagStorageSnapshot(
                std::unique_ptr<TEvPhantomFlagStorageGetSnapshot> request) const {
            Y_ABORT_UNLESS(PhantomFlagStorageState.IsPersistent());
            request->SyncLogSnapshot = SyncLogPtr->GetSnapshot();
            TActivationContext::Send(IEventHandle::Create(
                    PhantomFlagStorageState.GetProcessorId(), SelfId, request.release()));
        }

        void TSyncLogKeeperState::ProcessLocalSyncData(ui32 orderNumber, const TString& data) {
            PhantomFlagStorageState.ProcessLocalSyncData(orderNumber, data);
        }

        void TSyncLogKeeperState::DropUnsyncedChunks(const TVector<TDeletedChunk>& chunks, const TSyncLogSnapshotPtr& snapshot) {
            ui64 firstStoredLsn = SyncLogPtr->GetFirstLsn();
            ForgetTrimmedDoNotKeepLsns(firstStoredLsn);
            for (ui32 orderNumber = 0; orderNumber < SlCtx->VCtx->Top->GType.BlobSubgroupSize(); ++orderNumber) {
                bool synced = (orderNumber == SelfOrderNumber) || (SyncedLsns[orderNumber] + 1 >= firstStoredLsn);
                SyncedMask.set(orderNumber, synced);
            }

            if (EnablePhantomFlagStorage) {
                PhantomFlagStorageState.UpdateSyncedMask(SyncedMask);
                if (!PhantomFlagStorageState.IsActive() && !chunks.empty() && SelfId != TActorId{}) {
                    PhantomFlagStorageState.StartBuilding();
                    TActivationContext::Register(
                            CreatePhantomFlagStorageBuilderActor(SlCtx, SelfId, snapshot, true));
                }
            }

            if (PhantomFlagStorageState.IsActive() && PhantomFlagStorageState.IsPersistent() &&
                    !chunks.empty()) {
                std::shared_ptr<const TPhantomFlagThresholds> thresholdsSharedCopy =
                        std::make_shared<const TPhantomFlagThresholds>(PhantomFlagStorageState.GetThresholdsCopy());
                for (const TDeletedChunk& deleted : chunks) {
                    ChunksToExtract.emplace(deleted.ChunkIdx, deleted.UsedPagesNum);
                    DeletedChunksPending.insert(deleted.ChunkIdx);
                    TActivationContext::Register(CreatePhantomFlagChunkExtractorActor(
                            SlCtx, PhantomFlagStorageState.GetProcessorId(), deleted,
                            SyncLogPtr->GetAppendBlockSize(), thresholdsSharedCopy, SyncedMask));
                }
                SyncLogPtr->UpdateChunksToExtract(ChunksToExtract);
                DelayedActions.DeleteChunk = true;
            } else {
                for (const TDeletedChunk& deleted : chunks) {
                    ChunksToDelete.push_back(deleted.ChunkIdx);
                    DeletedChunksPending.insert(deleted.ChunkIdx);
                }
                if (!ChunksToDelete.empty()) {
                    DelayedActions.DeleteChunk = true;
                }
            }
        }

        void TSyncLogKeeperState::UpdateMetrics() {
            PhantomFlagStorageState.UpdateMetrics();
            SlCtx->PhantomFlagStorageGroup.SyncedMask() = SyncedMask.to_ullong();
        }

        void TSyncLogKeeperState::UpdatePhantomFlagStorageData(std::optional<TPhantomFlagStorageData>&& data) {
            SyncLogPtr->UpdatePhantomFlagStorageData(std::move(data));
        }

        void TSyncLogKeeperState::RetireExtractedChunks(const std::vector<ui32>& chunkIdxs) {
            for (ui32 chunkIdx : chunkIdxs) {
                ChunksToExtract.erase(chunkIdx);
                ChunksToDelete.push_back(chunkIdx);
            }
            if (!chunkIdxs.empty()) {
                SyncLogPtr->UpdateChunksToExtract(ChunksToExtract);
                DelayedActions.DeleteChunk = true;
            }
        }

        void TSyncLogKeeperState::Terminate() {
            PhantomFlagStorageState.Terminate();
        }

        void TSyncLogKeeperState::UpdateAtomics(TInstant now) {
            VolatilePhantomFlagStorageBlobSizeLimit.Update(now);
            PhantomFlagStorageLimit.Update(now);
            EnablePhantomFlagStorage.Update(now);
        }

    } // NSyncLog
} // NKikimr
