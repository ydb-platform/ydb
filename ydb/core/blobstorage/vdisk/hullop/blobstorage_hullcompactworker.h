#pragma once

#include "defs.h"
#include "blobstorage_readbatch.h"
#include "blobstorage_hullcompactdeferredqueue.h"
#include <ydb/core/blobstorage/vdisk/balance/handoff_map.h>
#include <ydb/core/blobstorage/vdisk/hulldb/generic/blobstorage_hullwritesst.h>
#include <ydb/core/blobstorage/vdisk/hulldb/hull_ds_all_snap.h>
#include <ydb/core/blobstorage/vdisk/hulldb/generic/blobstorage_hullmergeits.h>
#include <ydb/core/blobstorage/vdisk/scrub/restore_corrupted_blob_actor.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_hugeblobctx.h>
#include <ydb/core/base/appdata.h>

namespace NKikimr {

    template<typename TKey, typename TMemRec, typename TIterator>
    class THullCompactionWorker {
        static constexpr bool LogoBlobs = std::is_same_v<TKey, TKeyLogoBlob>;

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // COMMON TYPE ALIASES
        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////

        // handoff map
        using THandoffMap = NKikimr::THandoffMap<TKey, TMemRec>;
        using THandoffMapPtr = TIntrusivePtr<THandoffMap>;

        // compaction record merger
        using TCompactRecordMerger = NKikimr::TCompactRecordMerger<TKey, TMemRec>;

        // level segment
        using TLevelSegment = NKikimr::TLevelSegment<TKey, TMemRec>;
        using TWriter = typename TLevelSegment::TWriter;

        // level index
        using TLevelIndex = NKikimr::TLevelIndex<TKey, TMemRec>;
        using TLevelIndexSnapshot = NKikimr::TLevelIndexSnapshot<TKey, TMemRec>;

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // DEFERRED ITEM QUEUE PROCESSOR
        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////

        class TDeferredItemQueue : public TDeferredItemQueueBase<TDeferredItemQueue> {
            THullCompactionWorker *Worker = nullptr;

            friend class TDeferredItemQueueBase<TDeferredItemQueue>;

            void StartImpl(THullCompactionWorker *worker) {
                Y_VERIFY_S(!Worker, this->VDiskLogPrefix);
                Worker = worker;
                Y_VERIFY_S(Worker, this->VDiskLogPrefix);
                Y_VERIFY_S(Worker->WriterPtr, this->VDiskLogPrefix);
            }

            void ProcessItemImpl(const TDiskPart& preallocatedLocation, TRope&& buffer, bool isInline) {
                Y_DEBUG_ABORT_UNLESS(Worker);

                if (isInline) {
                    const TDiskPart writtenLocation = Worker->WriterPtr->PushDataOnly(std::move(buffer));
                    Y_VERIFY_S(writtenLocation == preallocatedLocation, this->VDiskLogPrefix);
                } else {
                    Y_VERIFY_S(preallocatedLocation.Size == buffer.GetSize(), this->VDiskLogPrefix);
                    size_t fullSize = buffer.GetSize();
                    if (const size_t misalign = fullSize % Worker->PDiskCtx->Dsk->AppendBlockSize) {
                        fullSize += Worker->PDiskCtx->Dsk->AppendBlockSize - misalign;
                    }
                    auto partsPtr = MakeIntrusive<NPDisk::TEvChunkWrite::TRopeAlignedParts>(std::move(buffer), fullSize);
                    void *cookie = nullptr;
                    auto write = std::make_unique<NPDisk::TEvChunkWrite>(Worker->PDiskCtx->Dsk->Owner,
                        Worker->PDiskCtx->Dsk->OwnerRound, preallocatedLocation.ChunkIdx, preallocatedLocation.Offset,
                        partsPtr, cookie, true, NPriWrite::HullComp, TWriteSource::HullCompactWorkerWrite,
                        false);
                    Worker->PendingWrites.push_back(std::move(write));
                }
            }

            void FinishImpl() {
                Y_VERIFY_S(Worker, this->VDiskLogPrefix);
                Worker = nullptr;
            }

        public:
            TDeferredItemQueue(const TString& prefix, TRopeArena& arena, TBlobStorageGroupType gtype,
                    EBlobHeaderMode blobHeaderMode)
                : TDeferredItemQueueBase<TDeferredItemQueue>(prefix, arena, gtype, blobHeaderMode)
            {}
        };

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // LOCAL TYPE DEFINITIONS
        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////

        // state of compaction worker automaton
        enum class EState {
            Invalid,                // invalid state; this state should never be reached
            GetNextItem,            // going to extract next item for processing or finish if there are no more items
            WaitForSlotAllocation,  // waiting for slot allocation from huge keeper
            TryProcessItem,         // trying to write item into SST
            WaitingForDeferredItems,
            FlushingSST,            // flushing SST to disk
            WaitForPendingRequests, // waiting for all pending requests to finish
        };

        // status of try
        enum class ETryProcessItemStatus {
            Success,        // item was written to SST
            NeedMoreChunks, // we need more chunks to create new writer
            NeedStripeSlot, // we need a stripe-heap slot for a small SST
            FinishSST,      // we need to flush current SST to start a new one as this is full
        };

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // MEMBER VARIABLES
        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////

        // basic contexts
        THullCtxPtr HullCtx;
        TPDiskCtxPtr PDiskCtx;
        THugeBlobCtxPtr HugeBlobCtx;
        ui32 MinHugeBlobInBytes;

        // Group Type
        const TBlobStorageGroupType GType;

        // pointer to level index
        const TIntrusivePtr<TLevelIndex> LevelIndex;

        // handoff map we use to transform items
        THandoffMapPtr Hmp;

        // garbage collector iterator
        TIntrusivePtr<TBarriersSnapshot::TBarriersEssence> Barriers;

        // LSN range
        const ui64 FirstLsn = 0;
        const ui64 LastLsn = 0;

        // level DB iterator
        TIterator It;

        // true if fresh segment is being compacted
        const bool IsFresh;

        // maximum number of chunks we use per SST
        ui32 ChunksToUse;

        // chunks obtained from TEvChunkReserve and not yet handed to a writer; these are ours
        // to recycle, and nothing owned by anyone else may enter this deque
        TDeque<TChunkIdx> ReservedChunks;

        // every chunk obtained from TEvChunkReserve during the compaction, used or not; never
        // pruned, so it is a superset of ReservedChunks
        TDeque<TChunkIdx> AllocatedChunks;

        // the chunk of the stripe-heap slot a small SST is written into, held separately from
        // ReservedChunks because it belongs to the huge keeper: it is accounted by
        // AllocatedStripeBlobs and released through the heap, never by us
        TDeque<TChunkIdx> StripeChunk;

        // record merger for compaction
        TCompactRecordMerger IndexMerger;

        // current handoff-transformed MemRec
        std::optional<TMemRec> MemRec;

        // SST writer
        std::unique_ptr<TWriter> WriterPtr;
        bool WriterHasPendingOperations = false;

        // number of chunks we have asked to reserve, but not yet confirmed
        ui32 ChunkReservePending = 0;

        // chunks a Fresh segment held for this compaction before its records were admitted
        ui32 PreReservedChunks = 0;
        bool OutgrewPreReservedChunks = false;

        // A planned compaction (EnableVDiskPlannedCompaction) writes into the chunks reserved for it by its plan and
        // takes none on its way: it places no data into new huge slots or heap stripes, and a record that does not fit
        // what was reserved stops it (PlanExceeded). A worker made for planning never writes anything; it replays the
        // job through the same decisions and counts the SSTs it would write (PlanQuantum).
        bool Planned = false;
        bool PlanExceeded = false;
        // A compaction that takes no new huge slots: a planned one, or one selected in emergency mode, whose selector
        // counts the chunks it writes but not new heap chunks its huge slots could take.
        bool NoNewHugeSlots = false;
        std::optional<TSstSpaceModel<TKey, TMemRec>> PlanSst;
        ui32 PlannedSsts = 0;

        // automaton state
        EState State = EState::Invalid;

        // number of currently unresponded write requests
        ui32 InFlightWrites = 0;

        // number of currently unresponded read requests
        ui32 InFlightReads = 0;

        // vector of freed huge blobs
        TDiskPartVec FreedHugeBlobs;
        TDiskPartVec AllocatedHugeBlobs;
        TDiskPartVec AllocatedStripeBlobs;
        TDiskPart StripeSstLocation;
        std::vector<ui32> StripeSstAllocSizes;

        // generated level segments
        TVector<TIntrusivePtr<TLevelSegment>> LevelSegments;

        // generated chunks
        TVector<TChunkIdx> CommitChunks;

        // pointer to an atomic variable contaning number of in flight reads
        TAtomic *ReadsInFlight;

        // pointer to an atomic variable contaning number of in flight writes
        TAtomic *WritesInFlight;

        // max inflight request to pdisk
        ui32 MaxInFlightWrites;
        ui32 MaxInFlightReads;

        struct TBatcherPayload {
            ui64 Id = 0;
            ui8 PartIdx;
            TLogoBlobID BlobId;
            TDiskPart Location;

            TBatcherPayload() = default;
            TBatcherPayload(ui64 id, ui8 partIdx, TLogoBlobID blobId, TDiskPart location)
                : Id(id)
                , PartIdx(partIdx)
                , BlobId(blobId)
                , Location(location)
            {}
        };
        TCompactReadBatcher<TBatcherPayload> ReadBatcher;

        // arena for different kinds of small-block allocations
        TRopeArena Arena;

        TDeferredItemQueue DeferredItems;
        ui64 NextDeferredItemId = 1;

        TKey Key; // current key
        std::optional<TKey> PreviousKey; // previous key (nullopt for the first iteration)

        typename TLevelIndexSnapshot::TForwardIterator* LevelSnapIt = nullptr;

    public:
        struct TStatistics {
            THullCtxPtr HullCtx;
            // read/write stat
            ui64 BytesRead = 0;
            ui64 ReadIOPS = 0;
            ui64 BytesWritten = 0;
            ui64 WriteIOPS = 0;
            ui64 ItemsWritten = 0;
            // garbage collect stat
            ui64 KeepItemsWithData = 0;
            ui64 KeepItemsWOData = 0;
            ui64 DontKeepItems = 0;
            // time stat
            TInstant CreationTime;
            TInstant StartTime;

            TStatistics(THullCtxPtr hullCtx)
                : HullCtx(hullCtx)
                , CreationTime(TAppData::TimeProvider->Now())
            {}

            TString ToString() const {
                TStringStream str;
                str << "{WaitTime# " << (StartTime - CreationTime).ToString()
                    << " BytesRead# " << BytesRead << " ReadIOPS# " << ReadIOPS
                    << " BytesWritten# " << BytesWritten << " WriteIOPS# " << WriteIOPS
                    << " ItemsWritten# " << ItemsWritten
                    << " KeepItemsWithData# " << KeepItemsWithData
                    << " KeepItemsWOData# " << KeepItemsWOData
                    << " DontKeepItems# " << DontKeepItems << "}";

                return str.Str();
            }

            void ItemAdded() {
                ItemsWritten++;
            }

            void Update(const NPDisk::TEvChunkRead *msg) {
                BytesRead += msg->Size;
                ReadIOPS++;
                ++HullCtx->LsmHullGroup.LsmCompactionReadRequests();
                HullCtx->LsmHullGroup.LsmCompactionBytesRead() += msg->Size;
            }

            void Update(const NPDisk::TEvChunkWrite *msg) {
                ui32 bytes = msg->PartsPtr ? msg->PartsPtr->ByteSize() : 0;
                BytesWritten += bytes;
                WriteIOPS++;
                ++HullCtx->LsmHullGroup.LsmCompactionWriteRequests();
                HullCtx->LsmHullGroup.LsmCompactionBytesWritten() += bytes;
            }
        };

        TStatistics Statistics;
        TDuration RestoreDeadline;

        // Partition key is used for splitting resulting SSTs by the PartitionKey if present. Partition key
        // is used for compaction policy implementation to limit number of intermediate chunks durint compaction.
        std::optional<TKey> PartitionKey;

        const bool AllowGarbageCollection;

        std::deque<std::unique_ptr<NPDisk::TEvChunkWrite>> PendingWrites;

    public:
        THullCompactionWorker(THullCtxPtr hullCtx,
                              TPDiskCtxPtr pdiskCtx,
                              THugeBlobCtxPtr hugeBlobCtx,
                              ui32 minHugeBlobInBytes,
                              TIntrusivePtr<TLevelIndex> levelIndex,
                              const TIterator& it,
                              bool isFresh,
                              ui64 firstLsn,
                              ui64 lastLsn,
                              TDuration restoreDeadline,
                              std::optional<TKey> partitionKey,
                              bool allowGarbageCollection)
            : HullCtx(std::move(hullCtx))
            , PDiskCtx(std::move(pdiskCtx))
            , HugeBlobCtx(std::move(hugeBlobCtx))
            , MinHugeBlobInBytes(minHugeBlobInBytes)
            , GType(HullCtx->VCtx->Top->GType)
            , LevelIndex(std::move(levelIndex))
            , FirstLsn(firstLsn)
            , LastLsn(lastLsn)
            , It(it)
            , IsFresh(isFresh)
            , IndexMerger(GType, HullCtx->VCfg->BlobHeaderMode)
            , ReadBatcher(HullCtx->VCtx->VDiskLogPrefix,
                    PDiskCtx->Dsk->ReadBlockSize,
                    PDiskCtx->Dsk->SeekTimeUs * PDiskCtx->Dsk->ReadSpeedBps / 1000000,
                    HullCtx->HullCompReadBatchEfficiencyThreshold)
            , Arena(&TRopeArenaBackend::Allocate)
            , DeferredItems(HullCtx->VCtx->VDiskLogPrefix, Arena, HullCtx->VCtx->Top->GType, HullCtx->VCfg->BlobHeaderMode)
            , Statistics(HullCtx)
            , RestoreDeadline(restoreDeadline)
            , PartitionKey(partitionKey)
            , AllowGarbageCollection(allowGarbageCollection)
        {
            if (IsFresh) {
                ChunksToUse = HullCtx->HullSstSizeInChunksFresh;
                ReadsInFlight = &LevelIndex->FreshCompReadsInFlight;
                WritesInFlight = &LevelIndex->FreshCompWritesInFlight;
            } else {
                ChunksToUse = HullCtx->HullSstSizeInChunksLevel;
                ReadsInFlight = &LevelIndex->HullCompReadsInFlight;
                WritesInFlight = &LevelIndex->HullCompWritesInFlight;
            }

            MaxInFlightWrites = GetMaxInFlightWrites();
            MaxInFlightReads = GetMaxInFlightReads();
        }

        void Prepare(THandoffMapPtr hmp, TIntrusivePtr<TBarriersSnapshot::TBarriersEssence> barriers,
                typename TLevelIndexSnapshot::TForwardIterator* levelSnapIt) {
            Hmp = std::move(hmp);
            Barriers = std::move(barriers);
            LevelSnapIt = levelSnapIt;
            State = EState::GetNextItem;
        }

        // main cycle function; return true if compaction is finished and compaction actor can proceed to index load;
        // when there is more work to do, return false; MUST NOT return true unless all pending requests are finished
        bool MainCycle(TVector<std::unique_ptr<IEventBase>>& msgsForYard, std::vector<ui32> **slotAllocations) {
            for (;;) {
                switch (State) {
                    case EState::Invalid:
                        Y_ABORT("unexpected state");

                    case EState::GetNextItem:
                        if (It.Valid()) {
                            Key = It.GetCurKey();
                            Y_VERIFY_S(!PreviousKey || *PreviousKey < Key, HullCtx->VCtx->VDiskLogPrefix
                                << "duplicate keys: " << PreviousKey->ToString() << " -> " << Key.ToString());

                            // iterator is valid and we have one more item to process; instruct merger whether we want
                            // data or not and proceed to TryProcessItem state
                            It.PutToMergerAndAdvance(&IndexMerger);

                            const bool haveToProcessItem = PreprocessItem();
                            if (!haveToProcessItem) {
                                FinishItem();
                            } else if (TDataMerger& dataMerger = IndexMerger.GetDataMerger(); !LogoBlobs ||
                                    dataMerger.GetSlotsToAllocate().empty()) {
                                State = EState::TryProcessItem;
                            } else {
                                State = EState::WaitForSlotAllocation;
                                *slotAllocations = &dataMerger.GetSlotsToAllocate();
                                return false; // expect allocated slots to continue compacting
                            }
                        }  else if (WriterPtr) {
                            StartCollectingDeferredItems();
                        } else {
                            // iterator is not valid and we have no writer -- so just proceed to WaitForPendingRequests
                            // state and finish
                            State = EState::WaitForPendingRequests;
                        }
                        break;

                    case EState::WaitForSlotAllocation:
                        return false;

                    case EState::TryProcessItem:
                        // ensure we have transformed item
                        Y_VERIFY_S(MemRec, HullCtx->VCtx->VDiskLogPrefix);
                        // try to process it
                        switch (TryProcessItem()) {
                            case ETryProcessItemStatus::Success:
                                // try to send some messages if needed
                                ProcessPendingMessages(msgsForYard);
                                // finalize item
                                FinishItem();
                                // continue with next item
                                State = EState::GetNextItem;
                                break;

                            case ETryProcessItemStatus::NeedMoreChunks:
                                if (Planned) {
                                    // the plan said this would not happen; the job has to be stopped
                                    PlanExceeded = true;
                                    return false;
                                }
                                // generate request for chunk reservation and try again
                                if (auto msg = CheckForReservation()) {
                                    msgsForYard.push_back(std::move(msg));
                                } else {
                                    Y_VERIFY_S(ChunkReservePending, HullCtx->VCtx->VDiskLogPrefix);
                                }
                                return false;

                            case ETryProcessItemStatus::NeedStripeSlot:
                                StripeSstAllocSizes.assign(1, HullCtx->VCfg->HeapAllocatorMaxSstInBytes);
                                *slotAllocations = &StripeSstAllocSizes;
                                State = EState::WaitForSlotAllocation;
                                return false;

                            case ETryProcessItemStatus::FinishSST:
                                StartCollectingDeferredItems();
                                break;
                        }
                        break;

                    case EState::WaitingForDeferredItems:
                        ProcessPendingMessages(msgsForYard); // issue any messages generated by deferred items queue
                        if (PendingWrites.size()) {
                            return false;
                        }
                        if (!DeferredItems.AllProcessed()) {
                            return false;
                        }
                        DeferredItems.Finish();
                        // we have finished will all of the deferred items, it's a good time to flush SST now
                        State = EState::FlushingSST;
                        ReadBatcher.Finish();
                        break;

                    case EState::FlushingSST: {
                        // if MemRec is set, then this state was invoked from the TryProcessItem call
                        const bool finished = FlushSST();
                        State = !finished ? State : MemRec ? EState::TryProcessItem : EState::GetNextItem;
                        ProcessPendingMessages(msgsForYard); // issue any generated messages
                        if (finished) {
                            Y_VERIFY_S(!WriterPtr->GetPendingMessage(), HullCtx->VCtx->VDiskLogPrefix);
                            WriterPtr.reset();
                        } else {
                            Y_VERIFY_S(InFlightWrites == MaxInFlightWrites, HullCtx->VCtx->VDiskLogPrefix);
                            return false;
                        }
                        break;
                    }


                    case EState::WaitForPendingRequests:
                        // wait until all writes succeed
                        if (InFlightWrites) {
                            return false;
                        }

                        // wait until chunk reservation finishes (if any)
                        if (ChunkReservePending) {
                            return false;
                        }

                        // should never return to main cycle
                        State = EState::Invalid;

                        // return true indicating successful completion of this compaction job
                        return true;
                }
            }
        }

        void StartCollectingDeferredItems() {
            DeferredItems.Start(this);
            ReadBatcher.Start();
            State = EState::WaitingForDeferredItems;
        }

        TEvRestoreCorruptedBlob *Apply(NPDisk::TEvChunkReadResult *msg, TInstant now) {
            AtomicDecrement(*ReadsInFlight);
            Y_VERIFY_S(InFlightReads > 0, HullCtx->VCtx->VDiskLogPrefix);
            --InFlightReads;

            // apply read result to batcher
            ReadBatcher.Apply(msg, PDiskCtx.get());
            return ProcessReadBatcher(now);
        }

        bool ExpectingBlobRestoration = false;

        TEvRestoreCorruptedBlob *Apply(TEvRestoreCorruptedBlobResult *msg, bool *isAborting, TInstant now) {
            Y_VERIFY_S(msg->Items.size() == 1, HullCtx->VCtx->VDiskLogPrefix);
            Y_VERIFY_S(ExpectingBlobRestoration, HullCtx->VCtx->VDiskLogPrefix);
            ExpectingBlobRestoration = false;
            auto& item = msg->Items.front();
            switch (item.Status) {
                case NKikimrProto::OK: {
                    Y_DEBUG_ABORT_UNLESS(item.Needed.CountBits() == 1);
                    const ui8 partIdx = item.Needed.FirstPosition();
                    DeferredItems.AddReadDiskBlob(item.Cookie, std::move(item.Parts[partIdx]), partIdx);
                    return ProcessReadBatcher(now);
                }

                case NKikimrProto::DEADLINE:
                case NKikimrProto::ERROR:
                    *isAborting = true;
                    return nullptr;

                default:
                    Y_ABORT_S(HullCtx->VCtx->VDiskLogPrefix);
            }
        }

        TEvRestoreCorruptedBlob *ProcessReadBatcher(TInstant now) {
            if (ExpectingBlobRestoration) {
                return nullptr;
            }
            // try to extract as much as possible items from read batcher
            ui64 serial;
            TBatcherPayload payload;
            NKikimrProto::EReplyStatus status;
            TRcBuf buffer;
            while (ReadBatcher.GetResultItem(&serial, &payload, &status, &buffer)) {
                if (status == NKikimrProto::CORRUPTED) {
                    ExpectingBlobRestoration = true;
                    const auto needed = NMatrix::TVectorType::MakeOneHot(payload.PartIdx, GType.TotalPartCount());
                    TEvRestoreCorruptedBlob::TItem item(payload.BlobId, needed, GType, payload.Location, payload.Id);
                    return new TEvRestoreCorruptedBlob(now + RestoreDeadline, {1u, item}, false, true);
                } else {
                    Y_VERIFY_S(status == NKikimrProto::OK, HullCtx->VCtx->VDiskLogPrefix
                        << " Status# " << static_cast<int>(status)
                        << " (" << NKikimrProto::EReplyStatus_Name(status) << ')');
                    DeferredItems.AddReadDiskBlob(payload.Id, TRope(std::move(buffer)), payload.PartIdx);
                }
            }
            return nullptr;
        }

        void Apply(NPDisk::TEvChunkWriteResult * /*msg*/) {
            // adjust number of in flight messages
            Y_VERIFY_S(InFlightWrites > 0, HullCtx->VCtx->VDiskLogPrefix);
            --InFlightWrites;
            AtomicDecrement(*WritesInFlight);
        }

        void Apply(NPDisk::TEvChunkReserveResult *msg) {
            // reset in flight allocation counter
            ChunkReservePending = 0;

            // add newly allocated chunks to reserved chunks set
            ReservedChunks.insert(ReservedChunks.end(), msg->ChunkIds.begin(), msg->ChunkIds.end());
            AllocatedChunks.insert(AllocatedChunks.end(), msg->ChunkIds.begin(), msg->ChunkIds.end());
        }

        void Apply(TEvHugeAllocateSlotsResult *msg) {
            Y_DEBUG_ABORT_UNLESS(State == EState::WaitForSlotAllocation);
            State = EState::TryProcessItem;
            Y_VERIFY_S(msg->Locations.size() == msg->IsStripe.size(), HullCtx->VCtx->VDiskLogPrefix);
            if constexpr (LogoBlobs) {
                for (size_t i = 0; i < msg->Locations.size(); ++i) {
                    if (msg->IsStripe[i]) {
                        AllocatedStripeBlobs.PushBack(msg->Locations[i]);
                    } else {
                        AllocatedHugeBlobs.PushBack(msg->Locations[i]);
                    }
                }
                IndexMerger.GetDataMerger().ApplyAllocatedSlots(msg->Locations);
            } else {
                Y_VERIFY_S(msg->Locations.size() == 1, HullCtx->VCtx->VDiskLogPrefix);
                Y_VERIFY_S(msg->IsStripe.front(), HullCtx->VCtx->VDiskLogPrefix
                    << " Blocks/Barriers SST requested a stripe, but the huge keeper allocated a slot");
                StripeSstLocation = msg->Locations.front();
                AllocatedStripeBlobs.PushBack(StripeSstLocation);
            }
        }

        const TVector<TIntrusivePtr<TLevelSegment>>& GetLevelSegments() { return LevelSegments; }
        const TVector<TChunkIdx>& GetCommitChunks() const { return CommitChunks; }
        const TDiskPartVec& GetFreedHugeBlobs() const { return FreedHugeBlobs; }
        const TDiskPartVec& GetAllocatedHugeBlobs() const { return AllocatedHugeBlobs; }
        const TDiskPartVec& GetAllocatedStripeBlobs() const { return AllocatedStripeBlobs; }
        const TDeque<TChunkIdx>& GetReservedChunks() const { return ReservedChunks; }
        const TDeque<TChunkIdx>& GetAllocatedChunks() const { return AllocatedChunks; }

        // Chunks a Fresh segment reserved for its compaction before admitting its records (see TFreshData), or the
        // ones a planned compaction reserved for its plan. From here on they are this compaction's own, exactly as if
        // it had reserved them itself: the ones it writes are committed, the rest forgotten, and all of them
        // forgotten should it abort.
        void AddPreReservedChunks(const TVector<TChunkIdx>& chunks) {
            Y_VERIFY_S((IsFresh || Planned) && AllocatedChunks.empty() && !ChunkReservePending,
                HullCtx->VCtx->VDiskLogPrefix);
            ReservedChunks.insert(ReservedChunks.end(), chunks.begin(), chunks.end());
            AllocatedChunks.insert(AllocatedChunks.end(), chunks.begin(), chunks.end());
            PreReservedChunks = chunks.size();
        }

        void SetPlanned() {
            Y_VERIFY_S(!IsFresh && State == EState::Invalid, HullCtx->VCtx->VDiskLogPrefix);
            Planned = true;
            NoNewHugeSlots = true;
        }

        void SetNoNewHugeSlots() {
            Y_VERIFY_S(State == EState::Invalid, HullCtx->VCtx->VDiskLogPrefix);
            NoNewHugeSlots = true;
        }

        bool IsPlanExceeded() const {
            return PlanExceeded;
        }

        // Planning: goes through up to `maxItems` more records exactly as MainCycle would, writing nothing, and returns
        // true once all of them have been seen. Must be called on a worker of its own, prepared like the real one.
        bool PlanQuantum(ui32 maxItems) {
            Y_VERIFY_S(Planned && State == EState::GetNextItem, HullCtx->VCtx->VDiskLogPrefix);
            for (ui32 i = 0; i < maxItems && It.Valid(); ++i) {
                Key = It.GetCurKey();
                Y_VERIFY_S(!PreviousKey || *PreviousKey < Key, HullCtx->VCtx->VDiskLogPrefix
                    << "duplicate keys: " << PreviousKey->ToString() << " -> " << Key.ToString());
                It.PutToMergerAndAdvance(&IndexMerger);
                if (PreprocessItem()) {
                    PlanItem();
                }
                FinishItem();
            }
            return !It.Valid();
        }

        // The chunks the job has to have reserved to write everything it plans: each SST starts its writer only with
        // ChunksToUse of them at hand (TryProcessItem), so this is enough whatever each one ends up using.
        ui32 GetPlannedChunks() const {
            return PlannedSsts * ChunksToUse;
        }

    private:
        void PlanItem() {
            Y_VERIFY_S(MemRec, HullCtx->VCtx->VDiskLogPrefix);
            if constexpr (LogoBlobs) {
                Y_VERIFY_S(IndexMerger.GetDataMerger().GetSlotsToAllocate().empty(), HullCtx->VCtx->VDiskLogPrefix);
            }
            // the same decision TryProcessItem and TWriter::PushIndexOnly make
            if (PartitionKey && PreviousKey && *PreviousKey < *PartitionKey && Key <= *PartitionKey && PlanSst) {
                PlanSst.reset();
            }
            const ui32 inplacedDataSize = MemRec->GetType() == TBlobType::DiskBlob ? MemRec->DataSize() : 0;
            const ui32 numAddedOuts = LogoBlobs ? IndexMerger.GetDataMerger().GetSavedHugeBlobs().size() : 0;
            if (!PlanSst || !PlanSst->Push(inplacedDataSize, numAddedOuts)) {
                PlanSst.emplace(PDiskCtx->Dsk->ChunkSize, PDiskCtx->Dsk->AppendBlockSize, ChunksToUse);
                ++PlannedSsts;
                const bool fits = PlanSst->Push(inplacedDataSize, numAddedOuts);
                Y_VERIFY_S(fits, HullCtx->VCtx->VDiskLogPrefix << " a record does not fit into an empty SST");
            }
        }

        void CollectRemovedHugeBlobs(const std::vector<TDiskPart>& hugeBlobs) {
            for (const TDiskPart& p : hugeBlobs) {
                if (!p.Empty()) {
                    FreedHugeBlobs.PushBack(p);
                }
            }
        }

        // start item processing; this function transforms item using handoff map and adds collected huge blobs, if any
        // it returns true if we should keep this item; otherwise it returns false
        bool PreprocessItem() {
            NGc::TKeepStatus keep(true);

            if constexpr (LogoBlobs) {
                if (!PreviousKey) {
                    LevelSnapIt->Seek(Key);
                } else {
                    for (ui32 i = 0; i < 6 && LevelSnapIt->Valid() && LevelSnapIt->GetCurKey() < Key; ++i) {
                        LevelSnapIt->Next();
                    }
                    if (LevelSnapIt->Valid() && LevelSnapIt->GetCurKey() < Key) {
                        LevelSnapIt->Seek(Key);
                    }
                }
                Y_VERIFY_S(LevelSnapIt->Valid(), HullCtx->VCtx->VDiskLogPrefix);
                Y_VERIFY_S(LevelSnapIt->GetCurKey() == Key, HullCtx->VCtx->VDiskLogPrefix);

                const ui32 subsKeep = IndexMerger.GetNumKeepFlags();
                const ui32 subsDoNotKeep = IndexMerger.GetNumDoNotKeepFlags();

                IndexMerger.SetExternalDataStage();
                LevelSnapIt->PutToMergerAndAdvance(&IndexMerger);

                const ui32 wholeKeep = IndexMerger.GetNumKeepFlags() - subsKeep; // they are counted too
                const ui32 wholeDoNotKeep = IndexMerger.GetNumDoNotKeepFlags() - subsDoNotKeep; // so are they

                NGcOpt::TKeepFlagStat keepFlagStat;
                if (IsFresh) {
                    // we need this record only if it does contain DoNotKeep flag and there is Keep flag somewhere else
                    keepFlagStat.Needed = subsDoNotKeep != 0 && subsKeep < wholeKeep;
                } else {
                    keepFlagStat = {subsKeep, subsDoNotKeep, wholeKeep, wholeDoNotKeep};
                }
                keep = Barriers->Keep(Key, IndexMerger.GetMemRecForBarriers(), keepFlagStat, HullCtx->AllowKeepFlags,
                    AllowGarbageCollection);

                const TLogoBlobID& id = Key.LogoBlobID();
                if (!TBlobStorageGroupType::IsCrcModeValid(id.CrcMode())) {
                    YDB_LOG_CRIT_COMP(NKikimrServices::BS_SKELETON, "Invalid CrcMode in BlobId found during compaction",
                        {"VDiskLogPrefix", HullCtx->VCtx->VDiskLogPrefix},
                        {"blobId", id},
                        {"keepIndex", keep.KeepIndex},
                        {"keepData", keep.KeepData},
                        {"subsKeep", subsKeep},
                        {"subsDoNotKeep", subsDoNotKeep},
                        {"wholeKeep", wholeKeep},
                        {"wholeDoNotKeep", wholeDoNotKeep});
                }

                // A compaction that takes no new huge slots writes a blob with inline parts inline, its huge parts
                // included, as its plan or its selector counts; only a blob that is all huge stays in its slots.
                IndexMerger.Finish(!NoNewHugeSlots && HugeBlobCtx->IsHugeBlob(GType, id, MinHugeBlobInBytes),
                    keep.KeepData);
            } else if constexpr (std::is_same_v<TKey, TKeyBlock>) {
                // One merged record per tablet; Max generation is the deletion tombstone and must stay.
                keep = NGc::TKeepStatus(true);
                IndexMerger.Finish(false, false);
            } else {
                Y_VERIFY_S(Barriers, HullCtx->VCtx->VDiskLogPrefix);
                keep = Barriers->Keep(Key, IndexMerger.GetMemRecForBarriers(), {}, HullCtx->AllowKeepFlags,
                    AllowGarbageCollection);

                IndexMerger.Finish(false, false);
            }

            Y_VERIFY_S(keep.KeepIndex || !keep.KeepData, HullCtx->VCtx->VDiskLogPrefix); // either we keep the item, or we drop it along with data

            if (keep.KeepIndex) {
                ++(keep.KeepData ? Statistics.KeepItemsWithData : Statistics.KeepItemsWOData);
            } else {
                ++Statistics.DontKeepItems;
            }

            if (keep.KeepIndex) {
                Hmp->Transform(Key, MemRec.emplace(IndexMerger.GetMemRec()), IndexMerger.GetDataMerger());
            }
            Hmp->Next();

            if constexpr (LogoBlobs) {
                CollectRemovedHugeBlobs(IndexMerger.GetDataMerger().GetDeletedHugeBlobs());
            }

            return keep.KeepIndex;
        }

        ETryProcessItemStatus TryProcessItem() {
            // if we have PartitionKey, check it is time to split partitions by PartitionKey
            if (PartitionKey && PreviousKey && *PreviousKey < *PartitionKey && Key <= *PartitionKey && WriterPtr) {
                return ETryProcessItemStatus::FinishSST;
            }

            // if there is no active writer, create one and start writing
            if (!WriterPtr) {
                if (UseStripeSst()) {
                    if (StripeSstLocation.Empty()) {
                        return ETryProcessItemStatus::NeedStripeSlot;
                    }
                    // The writer draws its single chunk from here rather than from
                    // ReservedChunks, so a stripe it never gets round to using cannot be
                    // handed out as an ordinary SST chunk and committed as ours while the
                    // heap still owns it. Left unused it stays here, accounted all along by
                    // AllocatedStripeBlobs.
                    StripeChunk.assign(1, StripeSstLocation.ChunkIdx);
                    WriterPtr = std::make_unique<TWriter>(HullCtx->VCtx, IsFresh ? EWriterDataType::Fresh : EWriterDataType::Comp,
                        1, PDiskCtx->Dsk->Owner, PDiskCtx->Dsk->OwnerRound, StripeSstLocation.Size,
                        PDiskCtx->Dsk->AppendBlockSize, (ui32)PDiskCtx->Dsk->BulkWriteBlockSize, LevelIndex->AllocSstId(),
                        false, StripeChunk, Arena, HullCtx->VCfg->BlobHeaderMode, StripeSstLocation.Offset, PDiskCtx.get());
                    WriterHasPendingOperations = false;
                } else {
                    // ensure we have enough reserved chunks to do operation; or else request for allocation and wait
                    if (ReservedChunks.size() < ChunksToUse) {
                        return ETryProcessItemStatus::NeedMoreChunks;
                    }

                    // create new instance of writer
                    WriterPtr = std::make_unique<TWriter>(HullCtx->VCtx, IsFresh ? EWriterDataType::Fresh : EWriterDataType::Comp,
                        ChunksToUse, PDiskCtx->Dsk->Owner, PDiskCtx->Dsk->OwnerRound, (ui32)PDiskCtx->Dsk->ChunkSize,
                        PDiskCtx->Dsk->AppendBlockSize, (ui32)PDiskCtx->Dsk->BulkWriteBlockSize, LevelIndex->AllocSstId(),
                        false, ReservedChunks, Arena, HullCtx->VCfg->BlobHeaderMode, 0, PDiskCtx.get());

                    WriterHasPendingOperations = false;
                }
            }

            // try to push blob to the index
            TDataMerger& dataMerger = IndexMerger.GetDataMerger();
            TDiskPart preallocatedLocation;
            if (!WriterPtr->PushIndexOnly(Key, *MemRec, LogoBlobs ? &dataMerger : nullptr, &preallocatedLocation)) {
                return ETryProcessItemStatus::FinishSST;
            }

            // count added item
            Statistics.ItemAdded();

            if constexpr (LogoBlobs) {
                const TLogoBlobID& blobId = Key.LogoBlobID();

                auto& collectTask = dataMerger.GetCollectTask();
                if (MemRec->GetType() == TBlobType::DiskBlob && MemRec->DataSize()) {
                    // ensure preallocated location has correct size
                    Y_DEBUG_ABORT_UNLESS(preallocatedLocation.ChunkIdx && preallocatedLocation.Size == MemRec->DataSize());
                    // producing inline blob with data here
                    for (const auto& [location, partIdx, isHugeBlob] : collectTask.Reads) {
                        ReadBatcher.AddReadItem(location, {NextDeferredItemId, partIdx, blobId, location},
                            isHugeBlob ? TLogoBlobID(blobId, partIdx + 1) : TLogoBlobID());
                    }
                    if (!collectTask.Reads.empty() || WriterHasPendingOperations) { // defer this blob
                        DeferredItems.Put(NextDeferredItemId++, collectTask.Reads.size(), preallocatedLocation,
                            collectTask.BlobMerger, blobId, true);
                        WriterHasPendingOperations = true;
                    } else { // we can and will produce this inline blob now
                        const TDiskPart writtenLocation = WriterPtr->PushDataOnly(dataMerger.CreateDiskBlob(Arena));
                        Y_VERIFY_S(writtenLocation == preallocatedLocation, HullCtx->VCtx->VDiskLogPrefix);
                    }
                } else {
                    Y_VERIFY_S(collectTask.BlobMerger.ContainsMetadataPartsOnly() || collectTask.BlobMerger.Empty(),
                        HullCtx->VCtx->VDiskLogPrefix);
                    Y_VERIFY_S(collectTask.Reads.empty(), HullCtx->VCtx->VDiskLogPrefix);
                }

                for (const auto& [partIdx, from, to] : dataMerger.GetHugeBlobWrites()) {
                    const auto parts = NMatrix::TVectorType::MakeOneHot(partIdx, GType.TotalPartCount());
                    DeferredItems.Put(NextDeferredItemId++, 0, to, TDiskBlob(from, parts, GType, blobId), blobId, false);
                }

                for (const auto& [partIdx, from, to] : dataMerger.GetHugeBlobMoves()) {
                    ReadBatcher.AddReadItem(from, {NextDeferredItemId, partIdx, blobId, from},
                        TLogoBlobID(blobId, partIdx + 1));
                    DeferredItems.Put(NextDeferredItemId++, 1, to, TDiskBlobMerger(), blobId, false);
                }
            }

            // return success indicating that this item required no further processing
            return ETryProcessItemStatus::Success;
        }

        void FinishItem() {
            // adjust previous key
            PreviousKey.emplace(Key);
            IndexMerger.Clear();
            MemRec.reset();
        }

        bool FlushSST() {
            // try to flush some more data; if the flush fails, it means that we have reached in flight write limit and
            // there is nothing to do here now, so we return
            if (!WriterPtr->FlushNext(FirstLsn, LastLsn, MaxInFlightWrites - InFlightWrites)) {
                return false;
            }

            // get writer conclusion and fill in entrypoint and used chunks vector
            const auto& conclusion = WriterPtr->GetConclusion();
            LevelSegments.push_back(conclusion.LevelSegment);
            if (!StripeSstLocation.Empty()) {
                // The stripe was reserved at a worst-case size before the SST was written; now that its real length is
                // known, shrink the reservation to the extent actually filled so that the commit hands the rest back
                // to the heap. Keeping the SST to a single index part starting at the stripe origin is what lets the
                // stripe be recovered from the SST address alone, so nothing about it has to be stored.
                const TDiskPart& last = conclusion.LevelSegment->LastPartAddr;
                Y_VERIFY_S(conclusion.LevelSegment->IndexParts.size() == 1 &&
                    last.ChunkIdx == StripeSstLocation.ChunkIdx && last.Offset == StripeSstLocation.Offset &&
                    last.Size <= StripeSstLocation.Size, HullCtx->VCtx->VDiskLogPrefix
                    << " IndexParts# " << conclusion.LevelSegment->IndexParts.size()
                    << " last# " << last.ToString() << " stripe# " << StripeSstLocation.ToString());

                bool found = false;
                for (TDiskPart& p : AllocatedStripeBlobs.Vec) {
                    if (p.ChunkIdx == last.ChunkIdx && p.Offset == last.Offset) {
                        p.Size = last.Size;
                        found = true;
                        break;
                    }
                }
                Y_VERIFY_S(found, HullCtx->VCtx->VDiskLogPrefix << " stripe# " << StripeSstLocation.ToString());

                conclusion.LevelSegment->HeapStripe = last;
                StripeSstLocation = {};
            } else {
                CommitChunks.insert(CommitChunks.end(), conclusion.UsedChunks.begin(), conclusion.UsedChunks.end());
            }

            return true;
        }

        void ProcessPendingMessages(TVector<std::unique_ptr<IEventBase>>& msgsForYard) {
            // ensure that we have writer
            Y_VERIFY_S(WriterPtr, HullCtx->VCtx->VDiskLogPrefix);
            Y_VERIFY_S(MaxInFlightWrites, HullCtx->VCtx->VDiskLogPrefix);
            Y_VERIFY_S(MaxInFlightReads, HullCtx->VCtx->VDiskLogPrefix);

            // send new messages until we reach in flight limit
            std::unique_ptr<NPDisk::TEvChunkWrite> msg;
            while (InFlightWrites < MaxInFlightWrites && (msg = GetPendingWriteMessage())) {
                HullCtx->VCtx->CountCompactionCost(*msg);
                Statistics.Update(msg.get());
                msgsForYard.push_back(std::move(msg));
                ++InFlightWrites;
                AtomicIncrement(*WritesInFlight);
            }

            std::unique_ptr<NPDisk::TEvChunkRead> readMsg;
            while (InFlightReads < MaxInFlightReads && (readMsg = ReadBatcher.GetPendingMessage(
                            PDiskCtx->Dsk->Owner, PDiskCtx->Dsk->OwnerRound, NPriRead::HullComp))) {
                // opened here, in the batch pool, rather than in the PDisk completion thread
                readMsg->RawSectors = UseRawSectorReads(*PDiskCtx);
                HullCtx->VCtx->CountCompactionCost(*readMsg);
                Statistics.Update(readMsg.get());
                msgsForYard.push_back(std::move(readMsg));
                ++InFlightReads;
                AtomicIncrement(*ReadsInFlight);
            }
        }

        std::unique_ptr<NPDisk::TEvChunkWrite> GetPendingWriteMessage() {
            std::unique_ptr<NPDisk::TEvChunkWrite> res = WriterPtr->GetPendingMessage();
            if (!res && !PendingWrites.empty()) {
                res = std::move(PendingWrites.front());
                PendingWrites.pop_front();
            }
            return res;
        }

        std::unique_ptr<NPDisk::TEvChunkReserve> CheckForReservation() {
            if (ReservedChunks.size() + ChunkReservePending >= ChunksToUse) {
                return nullptr;
            }
            if (PreReservedChunks && !OutgrewPreReservedChunks) {
                // Expected when something wrote to the segment without being admitted to it, e.g. sync data;
                // the compaction then reserves the rest itself, as it would with no reservation at all.
                OutgrewPreReservedChunks = true;
                YDB_LOG_NOTICE_COMP(NKikimrServices::BS_HULLCOMP, "Fresh compaction outgrew the chunks reserved for it",
                    {"VDiskLogPrefix", HullCtx->VCtx->VDiskLogPrefix},
                    {"preReservedChunks", PreReservedChunks},
                    {"marker", "BSHC50"});
            }
            const ui32 num = ChunksToUse - (ReservedChunks.size() + ChunkReservePending);
            ChunkReservePending += num;
            // Compaction output: this is what gives space back, so it is not held behind
            // the static group reserve the way a write of newly accepted data is.
            return std::make_unique<NPDisk::TEvChunkReserve>(PDiskCtx->Dsk->Owner, PDiskCtx->Dsk->OwnerRound, num,
                /*forHousekeeping=*/true);
        }

        ui32 GetMaxInFlightWrites() {
            return IsFresh ? HullCtx->VCfg->FreshCompMaxInFlightWrites : HullCtx->VCfg->HullCompMaxInFlightWrites;
        }

        ui32 GetMaxInFlightReads() {
            return IsFresh ? (ui32) HullCtx->VCfg->FreshCompMaxInFlightReads : (ui32) HullCtx->VCfg->HullCompMaxInFlightReads;
        }

        bool UseStripeAllocator() const {
            return HullCtx->VCfg->UseHeapAllocator;
        }

        bool UseStripeSst() const {
            if constexpr (LogoBlobs) {
                return false;
            }
            // a stripe comes from the huge keeper, which is not what a planned compaction has reserved
            return !Planned && UseStripeAllocator() && HullCtx->VCfg->HeapAllocatorMaxSstInBytes > 0;
        }
    };

} // NKikimr
