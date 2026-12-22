#pragma once

#include "defs.h"
#include "blobstorage_synclogdata.h"
#include "blobstorage_synclog_context.h"

namespace NKikimr {
    namespace NSyncLog {

        ////////////////////////////////////////////////////////////////////////////
        // TCommitHistory
        ////////////////////////////////////////////////////////////////////////////
        struct TCommitHistory {
            // commit time
            TInstant Time;
            // lsn of entry point
            ui64 EntryPointLsn = 0;
            // this is last confirmed lsn at commit moment
            ui64 RecoveryLogConfirmedLsn = 0;

            TCommitHistory(const TInstant &time, ui64 entryPointLsn, ui64 recoveryLogConfirmedLsn)
                : Time(time)
                , EntryPointLsn(entryPointLsn)
                , RecoveryLogConfirmedLsn(recoveryLogConfirmedLsn)
            {}

            TCommitHistory(const TCommitHistory &) = default;
            TCommitHistory(TCommitHistory &&) = default;
            TCommitHistory &operator=(const TCommitHistory &) = default;
            TCommitHistory &operator=(TCommitHistory &&) = default;

            void Output(IOutputStream &str) const {
                str << "{Time# " << Time
                    << " EntryPointLsn# " << EntryPointLsn
                    << " RecoveryLogConfirmedLsn# " << RecoveryLogConfirmedLsn << "}";
            }

            TString ToString() const {
                TStringStream s;
                Output(s);
                return s.Str();
            }

            ui64 FirstLsnToKeep() const {
                return Min(EntryPointLsn, RecoveryLogConfirmedLsn);
            }
        };


        ////////////////////////////////////////////////////////////////////////////
        // TEvSyncLogCommitDone
        ////////////////////////////////////////////////////////////////////////////
        struct TEvSyncLogCommitDone
            : public TEventLocal<TEvSyncLogCommitDone, TEvBlobStorage::EvSyncLogCommitDone>
        {
            const TCommitHistory CommitInfo;
            const TEntryPointDbgInfo EntryPointDbgInfo;
            TDeltaToDiskRecLog Delta;
            TVector<ui32> ChunksDeleted;

            TEvSyncLogCommitDone(const TCommitHistory &commitInfo,
                                 const TEntryPointDbgInfo &layout,
                                 TDeltaToDiskRecLog &&delta,
                                 TVector<ui32>&& chunksDeleted)
                : CommitInfo(commitInfo)
                , EntryPointDbgInfo(layout)
                , Delta(std::move(delta))
                , ChunksDeleted(std::move(chunksDeleted))
            {}

            void Output(IOutputStream &s) const {
                s << "{CommitInfo# ";
                CommitInfo.Output(s);
                s << " EntryPointDbgInfo# ";
                EntryPointDbgInfo.Output(s);
                s << " Delta# ";
                Delta.Output(s);
                s << "}";
            }

            TString ToString() const {
                TStringStream s;
                Output(s);
                return s.Str();
            }
        };

        ////////////////////////////////////////////////////////////////////////////
        // TEvSyncLogDiskOutOfSpace
        // Sent by the committer to the keeper when a sync log chunk write returns
        // OUT_OF_SPACE. Returns the successful writes and uncommitted deletions
        // to the keeper for the disposal commit.
        ////////////////////////////////////////////////////////////////////////////
        struct TEvSyncLogDiskOutOfSpace
            : public TEventLocal<TEvSyncLogDiskOutOfSpace, TEvBlobStorage::EvSyncLogDiskOutOfSpace>
        {
            TVector<ui32> WrittenChunks;
            TVector<ui32> ChunksToDelete;

            TEvSyncLogDiskOutOfSpace(TVector<ui32>&& writtenChunks, TVector<ui32>&& chunksToDelete)
                : WrittenChunks(std::move(writtenChunks))
                , ChunksToDelete(std::move(chunksToDelete))
            {}
        };

        ////////////////////////////////////////////////////////////////////////////
        // TSyncLogKeeperCommitData
        ////////////////////////////////////////////////////////////////////////////
        struct TSyncLogKeeperCommitData {
            TSyncLogSnapshotPtr SyncLogSnap;
            TMemRecLogSnapshotPtr SwapSnap;
            TVector<ui32> ChunksToDelete;
            const ui64 RecoveryLogConfirmedLsn;

            TSyncLogKeeperCommitData(
                    TSyncLogSnapshotPtr syncLogSnap,
                    TMemRecLogSnapshotPtr &&swapSnap,
                    TVector<ui32> &&chunksToDelete,
                    ui64 recoveryLogConfirmedLsn)
                : SyncLogSnap(syncLogSnap)
                , SwapSnap(std::move(swapSnap))
                , ChunksToDelete(std::move(chunksToDelete))
                , RecoveryLogConfirmedLsn(recoveryLogConfirmedLsn)
            {}
            TSyncLogKeeperCommitData(TSyncLogKeeperCommitData &&) = default;
            TSyncLogKeeperCommitData &operator=(TSyncLogKeeperCommitData &&) = default;
            TSyncLogKeeperCommitData(const TSyncLogKeeperCommitData &) = delete;
            TSyncLogKeeperCommitData &operator=(const TSyncLogKeeperCommitData &) = delete;

            void Output(IOutputStream &str) const {
                str << "{SyncLogSnap->Boundaries# " << SyncLogSnap->BoundariesToString()
                    << " SwapSnap# " << (SwapSnap ? SwapSnap->BoundariesToString() : "<empty>")
                    << " ChunksToDelete# " << ChunksToDelete.size()
                    << " RecoveryLogConfirmedLsn# " << RecoveryLogConfirmedLsn
                    << "}";
            }

            TString ToString() const {
                TStringStream str;
                Output(str);
                return str.Str();
            }
        };

        ////////////////////////////////////////////////////////////////////////////
        // CreateSyncLogCommitter
        ////////////////////////////////////////////////////////////////////////////
        IActor *CreateSyncLogCommitter(
                TIntrusivePtr<TSyncLogCtx> slCtx,
                const TActorId &notifyID,
                TSyncLogKeeperCommitData &&commitData);

    } // NSyncLog
} // NKikimr
