#pragma once

#include "defs.h"

#include "blobstorage_synclogdata.h"
#include "blobstorage_synclogrecovery.h"
#include "blobstorage_synclogkeeper_committer.h"
#include "blobstorage_synclog_private_events.h"

#include <ydb/core/blobstorage/vdisk/synclog/phantom_flag_storage/phantom_flags.h>
#include <ydb/core/blobstorage/vdisk/synclog/phantom_flag_storage/phantom_flag_storage_state.h>
#include <ydb/core/blobstorage/vdisk/synclog/phantom_flag_storage/phantom_flag_storage_snapshot.h>

#include <deque>
#include <vector>

namespace NKikimr {
    namespace NSyncLog {

        ////////////////////////////////////////////////////////////////////////////
        // TDelayedActions
        ////////////////////////////////////////////////////////////////////////////
        struct TDelayedActions {
            // Has any action?
            bool HasActions() const {
                return TrimTail || CutLog || MemOverflow || DeleteChunk;
            }

            bool TrimTail = false;
            bool CutLog = false;
            bool MemOverflow = false;
            bool DeleteChunk = false;
        };

        ////////////////////////////////////////////////////////////////////////////
        // TSyncLogKeeperState
        // Manages entry point and commits additionally to TSyncLog
        ////////////////////////////////////////////////////////////////////////////
        class TSyncLogKeeperState {
        public:
            TSyncLogKeeperState(
                    TIntrusivePtr<TSyncLogCtx> slCtx,
                    std::unique_ptr<TSyncLogRepaired> repaired,
                    ui64 syncLogMaxMemAmount,
                    ui64 syncLogMaxDiskAmount,
                    ui64 syncLogMaxEntryPointSize);

            void Init(std::shared_ptr<IActorNotify> notifier, std::shared_ptr<ILoggerCtx> loggerCtx,
                    const TActorId& selfId);

            bool HasDelayedActions() const { return DelayedActions.HasActions(); }
            bool GetDeleteChunkAndClear() { return std::exchange(DelayedActions.DeleteChunk, false); }

            TSyncLogSnapshotPtr GetSyncLogSnapshot() const {
                return SyncLogPtr->GetSnapshot();
            }

            void FillInSyncLogEssence(TLogEssence *e) const {
                SyncLogPtr->FillInLogEssence(e);
            }

            void FillInSpaceStat(TEvSyncLogSpaceStatResult *result) const;

            // Calculate first lsn in recovery log we must to keep
            ui64 CalculateFirstLsnToKeep() const;
            TString CalculateFirstLsnToKeepDecomposed() const;
            void PutOne(const TRecordHdr *rec, ui32 size);
            void PutMany(const void *buf, ui32 size);
            // put the whole level into SyncLog
            void PutLevelSegment(const TLevelSegment<TKeyLogoBlob, TMemRecLogoBlob> *seg);

            // incoming events
            void TrimTailEvent(ui64 trimTailLsn);
            void AdvanceRecoveryBase(ui64 lsn);
            void BaldLogEvent(bool dropChunksExplicitly);
            void CutLogEvent(ui64 freeUpToLsn);
            void RetryCutLogEvent();
            void FreeChunkEvent(ui32 chunkIdx);

            // action performers
            bool PerformCutLogAction(std::function<void(ui64)> &&notCommitHandler);
            // just trim log based by TrimTailLsn (which is confirmed lsn from peers)
            bool PerformTrimTailAction();
            bool PerformMemOverflowAction();
            bool PerformInitialCommit();

            bool FreeUpToLsnSatisfied() const { return CalculateFirstLsnToKeep() >= FreeUpToLsn; }
            TSyncLogKeeperCommitData PrepareCommitData(ui64 recoveryLogConfirmedLsn);
            // applies commit result and returns first lsn to keep
            ui64 ApplyCommitResult(TEvSyncLogCommitDone *msg);

            // Dispose the whole on-disk sync log after a chunk write returned
            // OUT_OF_SPACE. Drops all disk chunks (scheduling them for deletion) and
            // suppresses swapping memory to disk for the next (disposal) commit.
            // allocatedChunks are the chunks the committer managed to write during the
            // aborted commit; the ones not already owned by the disk log are orphans
            // that have to be deleted and forgotten as well.
            void DisposeDiskSyncLog(TVector<ui32> allocatedChunks);

            void ListChunks(const THashSet<TChunkIdx>& chunksOfInterest, THashSet<TChunkIdx>& chunks);

            void NotePeerReadSnapshot(ui32 orderNumber, ui64 syncedLsn);
            bool ReserveFullSync(ui32 orderNumber, ui64 lsn);
            void UpdateNeighbourSyncedLsn(ui32 orderNumber, ui64 syncedLsn);

            // Add flags from cut sync log snapshot
            void FinishPhantomFlagStorageBuilder(TPhantomFlags&& flags, TPhantomFlagThresholds&& thresholds);
            void RecoverPhantomFlagStorage(TPhantomFlagThresholds&& thresholdsBatch, bool eof);
            void RequestPhantomFlagStorageSnapshot(TEvPhantomFlagStorageGetSnapshot::TPtr request) const;
            // Re-issue snapshot request to the persistent processor (used during
            // streaming recovery to fetch the next chunk).
            void ContinuePhantomFlagStorageSnapshot(std::unique_ptr<TEvPhantomFlagStorageGetSnapshot> request) const;
            void UpdatePhantomFlagStorageData(std::optional<TPhantomFlagStorageData>&& data);
            void RetireExtractedChunks(const std::vector<ui32>& chunkIdxs);
            void ProcessLocalSyncData(ui32 orderNumber, const TString& data);

            void UpdateMetrics();
            void UpdateAtomics(TInstant now);

            TVector<ui32> GetChunksToForget() {
                return std::exchange(ChunksToForget, {});
            }

            void Terminate();

        private:
            // VDisk Context
            TIntrusivePtr<TSyncLogCtx> SlCtx;
            // SyncLog data structres
            TSyncLogPtr SyncLogPtr;
            // chunks we can and must delete for the next commit message
            TVector<ui32> ChunksToDelete;
            // last commit info: entry point lsn and time
            TCommitHistory LastCommit;
            // all vdisk peers synced with this lsn, i.e. confirmed lsn
            ui64 TrimTailLsn = 0;
            ui64 RecoveryBaseLsn = 0;
            // last request to cut log from Yard/PDisk
            ui64 FreeUpToLsn = 0;
            // actions we must apply but have not applied yet
            TDelayedActions DelayedActions;
            // notifier for deleted chunks
            std::shared_ptr<IActorNotify> Notifier;
            // logger ctx
            std::shared_ptr<ILoggerCtx> LoggerCtx;
            // number of retries me made to cut the log
            ui32 CutLogRetries = 0;
            // settings:
            const ui32 MaxMemPages;
            const ui32 MaxDiskChunks;
            const ui64 SyncLogMaxEntryPointSize;
            // does it need initial commit?
            bool NeedsInitialCommit;
            // one-shot flag: when set, the next commit must not swap memory to disk
            // (used by the disposal commit triggered on OUT_OF_SPACE)
            bool SuppressSwapToDisk = false;
            // Id of Keeper actor which possesses the state
            TActorId SelfId;

            // synced lsns of neighbours
            std::vector<ui64> SyncedLsns;
            TSyncedMask SyncedMask;

            // A peer can resume anywhere between its request and the last record in its
            // read snapshot. Full sync can also supply a cursor before the next request.
            std::vector<TLsnSeg> PeerResumeRanges;

            // First and last DoNotKeep LSN per flagged page. Flag positions in the recovered prefix are unknown.
            std::deque<TLsnSeg> PossibleDoNotKeepLsns;

            // phantom flag storage
            TPhantomFlagStorageState PhantomFlagStorageState;
            TMemorizableControlWrapper EnablePhantomFlagStorage;
            bool EnablePersistentPhantomFlagStorage;
            TMemorizableControlWrapper PhantomFlagStorageLimit;
            TMemorizableControlWrapper VolatilePhantomFlagStorageBlobSizeLimit;

            ui32 SelfOrderNumber;

            TVector<ui32> ChunksToForget;
            THashSet<ui32> ChunksToForgetPending;
            THashSet<ui32> DeletedChunks;
            THashSet<ui32> DeletedChunksPending;

            std::unordered_map<ui32, ui32> ChunksToExtract;

        private:
            void TrimLog(ui64 lsn);
            void ForgetTrimmedDoNotKeepLsns(ui64 firstLsn);
            void TrimBeforeSwap(ui64 confirmedLsn);
            // Fix Disk overflow, i.e. remove some chunks from SyncLog
            TVector<TDeletedChunk> FixDiskOverflow(ui32 numChunksToAdd);
            // Build Snapshot of memory pages for swapping to disk
            TMemRecLogSnapshotPtr BuildSwapSnap();
            // We have limits on
            // 1. RAM used for SyncLog
            // 2. Disk chunks used for SyncLog
            // The function fixes limitation excess by
            // 1. returning swapSnap to write to disk (frees memory)
            // 2. removing some old chunks (putting them to ChunksToDelete)
            TMemRecLogSnapshotPtr FixMemoryAndDiskOverflow(const TSyncLogSnapshotPtr& snapshot);
            // Calculate first lsn to keep in recovery log for _DATA_RECORDS_,
            // i.e. for those records in SyncLog which keep user data
            ui64 CalculateFirstDataInRecovLogLsnToKeep() const;
            // Schedule chunks deletion and activate PhantomFlagStorage if needed
            void DropUnsyncedChunks(const TVector<TDeletedChunk>& chunks,
                    const TSyncLogSnapshotPtr& snapshot);
        };

    } // NSyncLog
} // NKikimr
