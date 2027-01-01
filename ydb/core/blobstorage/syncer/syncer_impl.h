#pragma once

#include "defs.h"
#include "syncer.h"

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/core/base/blobstorage.h>
#include <ydb/core/base/bridge.h>
#include <ydb/core/blobstorage/base/blobstorage_events.h>
#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo.h>

#include <ydb/core/blobstorage/nodewarden/node_warden_events.h> // for TEvNodeConfigInvokeOnRootResult

#include <library/cpp/monlib/dynamic_counters/counters.h>

#include <util/generic/hash_set.h>

namespace NKikimr::NGroupSyncer {

    class TSyncerActor : public TActorBootstrapped<TSyncerActor> {
        TIntrusivePtr<TBlobStorageGroupInfo> Info;
        const TGroupId SourceGroupId;
        const TGroupId TargetGroupId;
        std::shared_ptr<TSyncerDataStats> SyncerDataStats;
        ::NMonitoring::TDynamicCounters::TCounterPtr PayloadBytesWritten;

        // Counters of the stage being synced, shared by all the syncers of the node: the times are summed over the syncers,
        // and the scans of the source and the target run at the same time.
        struct TScanCounters {
            ::NMonitoring::TDynamicCounters::TCounterPtr Pages; // including the empty one a scan ends with
            ::NMonitoring::TDynamicCounters::TCounterPtr Items; // blocks, barriers and blobs, without duplicates from VDisks
            ::NMonitoring::TDynamicCounters::TCounterPtr ReplyBytes; // as VDisks have sent them, duplicates included
            ::NMonitoring::TDynamicCounters::TCounterPtr Microsec; // from sending a request (having got its quota) to the reply
        };
        std::array<TScanCounters, 2> ScanCounters; // indexed by toTargetGroup
        ::NMonitoring::TDynamicCounters::TCounterPtr QuotaWaitMicrosec;

        TString LogId;
        NKikimrBridge::TGroupState::EStage Stage;
        bool Finished = false;
        ui32 Step = 0;
        std::deque<TLogoBlobID> RestoreQueue;
        size_t UnverifiedTargetBlobs = 0;
        std::deque<TLogoBlobID> AbsenceQueue; // target blobs with keep flag, to be released if the synced piles lack them
        struct TSourceBlobFlags {
            bool Keep = false;
            bool DoNotKeep = false;
        };
        // Preserve both flags observed by assimilation: the later data read may use VDisks that do not know them yet.
        THashMap<TLogoBlobID, TSourceBlobFlags> SourceBlobFlags;
        // blobs counted in BytesToCopy by the scan of the data stage, as the target has no data for them; the others
        // are counted when the target turns out to lack them
        THashSet<TLogoBlobID> CountedToCopy;
        TReplQuoter::TPtr SyncRateQuoter;

        // Reconciliation of the part of HOT_STANDBY pile: step 1 reads blocks and barriers, step 2 reads blobs, step 3
        // sends the barriers read at step 1. The keep flags of the blobs a barrier covers are set before the barrier,
        // so the blob scan started after it sees them all, and they get to the part before the barrier.
        const bool Reconcile;
        const bool Thorough; // check the data of every blob of the source, not only of the missing ones
        std::vector<std::unique_ptr<IEventBase>> PendingBarriers;

    public:
        TSyncerActor(TIntrusivePtr<TBlobStorageGroupInfo> info, TGroupId sourceGroupId, TGroupId targetGroupId,
            std::shared_ptr<TSyncerDataStats> syncerDataStats, TReplQuoter::TPtr syncRateQuoter,
            bool reconcile, bool thorough);

        void Bootstrap();
        void BeginNextStep();
        void PassAway() override;

        void Terminate(std::optional<TString> errorReason);

        STFUNC(StateFunc);

        void Handle(TEvBlobStorage::TEvControllerConfigResponse::TPtr ev);
        void Handle(NStorage::TEvNodeConfigInvokeOnRootResult::TPtr ev);

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // Main sync logic

        struct TAbsenceCheck {
            std::vector<TLogoBlobID> Ids;
            std::vector<ui8> Observations; // bit 0: absent/DoNotKeep; bit 1: live
            ui32 ResponsesPending = 0;
            bool Failed = false;
        };

        struct TQueryPayload {
            bool ToTargetGroup;
            std::shared_ptr<TAbsenceCheck> AbsenceCheck;
            TMonotonic ScanStarted; // when the assimilate request was sent
        };

        const ui32 MaxQueriesInFlight = 16;
        ui32 QueriesInFlight = 0;
        THashMap<ui64, TQueryPayload> Payloads;
        std::deque<std::tuple<std::unique_ptr<IEventHandle>, ui64>> QuotaQueue; // queries with in-flight slots waiting for quota
        bool WaitingForQuota = false; // the first query in QuotaQueue has its quota taken and waits for the time to come
        TMonotonic QuotaWaitStarted;
        std::deque<std::tuple<std::unique_ptr<IEventHandle>, ui64>> PendingQueries; // handle and bytes to charge
        // The blobs read already go first, as a restart of the syncer loses them and reads for them are paid for. Reads don't
        // starve, because every put comes from a read that has finished.
        std::deque<std::tuple<std::unique_ptr<IEventHandle>, ui64>> PendingPuts;
        ui64 NextCookie = 1;

        bool Errors = false;

        void DoMergeLoop();

        void CheckIfDone();

        template<typename T, typename TCallback, typename TKey>
        bool DoMergeEntities(std::deque<T>& source, std::deque<T>& target, bool sourceFinished, bool targetFinished,
            TCallback&& merge, std::optional<TKey>& lastMerged);

        void IssueQuery(bool toTargetGroup, std::unique_ptr<IEventBase> ev, TQueryPayload queryPayload = {},
            ui64 quoterBytes = 0);
        void IssueQuery(TGroupId groupId, std::unique_ptr<IEventBase> ev, TQueryPayload queryPayload = {},
            ui64 quoterBytes = 0);
        void SendQuery(std::unique_ptr<IEventHandle> handle, ui64 quoterBytes);
        void DispatchQuery(std::unique_ptr<IEventHandle> handle);
        void ProcessQuotaQueue();
        void FinishQuotaWait();
        void Handle(TEvBlobStorage::TEvBlockResult::TPtr ev);
        void Handle(TEvBlobStorage::TEvCollectGarbageResult::TPtr ev);
        void Handle(TEvBlobStorage::TEvPutResult::TPtr ev);
        void Handle(TEvBlobStorage::TEvGetResult::TPtr ev);
        void Handle(TEvents::TEvUndelivered::TPtr ev);
        void Handle(TEvents::TEvWakeup::TPtr ev);
        TQueryPayload OnQueryFinished(ui64 cookie, bool success);

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // Blob restoration

        static constexpr ui32 MaxDataPerIndexQuery = 10_MB;

        void ProcessRestoreQueue();
        TSourceBlobFlags TakeSourceBlobFlags(const TLogoBlobID& id);
        bool ScansBlobs() const; // whether the current step merges blobs
        bool ChecksTargetData() const; // whether the data of every source blob gets checked in the target
        void CountToCopy(const TLogoBlobID& id);
        void CountCopied(const TLogoBlobID& id);

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // Per-group assimilation status

        struct TAssimilateState {
            std::optional<ui64> SkipBlocksUpTo;
            std::optional<std::tuple<ui64, ui8>> SkipBarriersUpTo;
            std::optional<TLogoBlobID> SkipBlobsUpTo;
            std::deque<TEvBlobStorage::TEvAssimilateResult::TBlock> Blocks;
            std::deque<TEvBlobStorage::TEvAssimilateResult::TBarrier> Barriers;
            std::deque<TEvBlobStorage::TEvAssimilateResult::TBlob> Blobs;
            ui64 UnchargedReplyBytes = 0; // the size of the last page from the source group, charged with the next request
            bool RequestInFlight = false;
            bool BlocksFinished = false;
            bool BarriersFinished = false;
            bool BlobsFinished = false;
        };
        std::array<TAssimilateState, 2> GroupAssimilateState; // indexed by toTargetGroup
        TAssimilateState& SourceState = GroupAssimilateState[0];
        TAssimilateState& TargetState = GroupAssimilateState[1];

        std::optional<std::tuple<ui64>> LastMergedBlocks;
        std::optional<std::tuple<ui64, ui8>> LastMergedBarriers;
        std::optional<std::tuple<TLogoBlobID>> LastMergedBlobs;

        // The next page of a side is requested before its items run out, otherwise the sides would take turns loading pages as
        // soon as they differ. A page has about this many items, so a side holds about two pages at most.
        static constexpr size_t MaxItemsToReadAhead = 10'000;

        void ReadAhead();
        void IssueAssimilateRequest(bool toTargetGroup);
        void Handle(TEvBlobStorage::TEvAssimilateResult::TPtr ev);
    };

} // NKikimr::NGroupSyncer
