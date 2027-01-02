#include "defs.h"
#include "blobstorage_repl.h"
#include "blobstorage_replbroker.h"
#include "blobstorage_replproxy.h"
#include "blobstorage_replrecoverymachine.h"
#include <ydb/core/blobstorage/vdisk/hulldb/bulksst_add/hulldb_bulksst_add.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_private_events.h>
#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo_partlayout.h>
#include <ydb/core/blobstorage/backpressure/queue_backpressure_client.h>
#include <ydb/core/blobstorage/vdisk/query/query_spacetracker.h>
#include <ydb/core/blobstorage/vdisk/skeleton/blobstorage_takedbsnap.h>
#include <util/datetime/cputimer.h>

#define YDB_LOG_THIS_FILE_COMPONENT BS_REPL

// FIXME: we need a process that asyncronously transfers handoff parts to their correct vdisk
// FIXME: when VDiskProxy reports error, we can get lot of errors during recovery, we want to distinguish them
//        from other errors


namespace NKikimr {

    using namespace NRepl;

    struct TEvReplPlanFinished : public TEventLocal<TEvReplPlanFinished, TEvBlobStorage::EvReplPlanFinished> {
        std::unique_ptr<TRecoveryMachine> RecoveryMachine;
        TLogoBlobID LastKey;
        bool Eof;
        std::deque<TLogoBlobID> DroppedBlobs;
        TMilestoneQueue MilestoneQueue;

        TEvReplPlanFinished(std::unique_ptr<TRecoveryMachine>&& recoveryMachine, const TLogoBlobID& lastKey, bool eof,
                std::deque<TLogoBlobID>&& droppedBlobs, TMilestoneQueue&& milestoneQueue)
            : RecoveryMachine(std::move(recoveryMachine))
            , LastKey(lastKey)
            , Eof(eof)
            , DroppedBlobs(std::move(droppedBlobs))
            , MilestoneQueue(std::move(milestoneQueue))
        {}
    };

    ////////////////////////////////////////////////////////////////////////////
    // THullReplPlannerActor
    ////////////////////////////////////////////////////////////////////////////
    class THullReplPlannerActor : public TActorBootstrapped<THullReplPlannerActor> {
        std::unique_ptr<TRecoveryMachine> RecoveryMachine;
        std::shared_ptr<TReplCtx> ReplCtx;
        TIntrusivePtr<TBlobStorageGroupInfo> GInfo;
        TActorId Recipient;
        TLogoBlobID StartKey;
        std::optional<TLogoBlobID> KeyToResumeNextTime;
        TEvReplFinished::TInfoPtr ReplInfo;
        TBlobIdQueuePtr BlobsToReplicatePtr;
        TBlobIdQueuePtr UnreplicatedBlobsPtr;
        std::deque<TLogoBlobID> DroppedBlobs;
        ui64 QuantumBytes = 0;
        bool AddingTasks = true;
        TMilestoneQueue MilestoneQueue;

    public:
        void Bootstrap(const TActorId& parentId) {
            Recipient = parentId;

            // count unreplicated so far blobs in this work too
            ReplInfo->WorkUnitsTotal += UnreplicatedBlobsPtr->GetNumWorkUnits();
            ReplInfo->ItemsTotal += UnreplicatedBlobsPtr->GetNumItems();

            // prepare the recovery machine
            RecoveryMachine = std::make_unique<TRecoveryMachine>(ReplCtx, ReplInfo);

            // request for snapshot
            Send(ReplCtx->SkeletonId, NActors::NewEvent<TEvTakeHullSnapshot>(true));

            // switch state func
            Become(&TThis::StateFunc);
        }

        void Handle(TEvTakeHullSnapshotResult::TPtr ev) {
            auto& snap = ev->Get()->Snap;
            const bool allowKeepFlags = snap.HullCtx->AllowKeepFlags;

            // create barriers essence
            auto barriers = snap.BarriersSnap.CreateEssence(snap.HullCtx);

            // create iterator for the logoblobs metabase
            TLogoBlobsSnapshot::TIndexForwardIterator it(snap.HullCtx, &snap.LogoBlobsSnap);
            bool eof = false;
            const ui64 plannedEndTime = GetCycleCountFast() + DurationToCycles(ReplCtx->VDiskCfg->ReplPlanQuantum);
            ui32 counter = 0;

            if (BlobsToReplicatePtr) {
                // iterate over queue items and match them with iterator
                for (; !BlobsToReplicatePtr->IsEmpty() && AddingTasks; BlobsToReplicatePtr->PopFront()) {
                    if (++counter % 1024 == 0 && GetCycleCountFast() >= plannedEndTime) {
                        Send(ReplCtx->SkeletonId, NActors::NewEvent<TEvTakeHullSnapshot>(true));
                        return;
                    } else {
                        const TLogoBlobID& key = BlobsToReplicatePtr->Front();
                        it.Seek(key);
                        const bool processed = it.Valid() && it.GetCurKey().LogoBlobID() == key &&
                            ProcessItem(it, *barriers, allowKeepFlags);
                        if (!processed) {
                            DroppedBlobs.push_back(key);
                        }
                    }
                }
                ReplInfo->WorkUnitsTotal += BlobsToReplicatePtr->GetNumWorkUnits();
                ReplInfo->ItemsTotal += BlobsToReplicatePtr->GetNumItems();
                eof = BlobsToReplicatePtr->IsEmpty();
            } else {
                // scan through the index until we have enough blobs to recover or the time is out
                const TBlobStorageGroupInfo::TTopology& topology = *ReplCtx->VCtx->Top;

                it.Seek(StartKey);

                auto checkRestart = [&] {
                    if (++counter % 1024 == 0 && GetCycleCountFast() >= plannedEndTime) {
                        // we have event processing timer expired, restart processing later with new snapshot starting
                        // with current key
                        Send(ReplCtx->SkeletonId, NActors::NewEvent<TEvTakeHullSnapshot>(true));
                        return true;
                    }
                    return false;
                };

                if (AddingTasks) {
                    for (; it.Valid(); it.Next()) {
                        StartKey = it.GetCurKey().LogoBlobID();

                        if (checkRestart()) {
                            return;
                        }

                        // we still have some space in recovery machine logic, so we can add new item
                        ProcessItem(it, *barriers, allowKeepFlags);
                        MilestoneQueue.PopIfNeeded(StartKey);

                        if (!AddingTasks) { // we have finished adding tasks after this key, remember it
                            it.Next();
                            Y_VERIFY_S(!KeyToResumeNextTime, ReplCtx->VCtx->VDiskLogPrefix);
                            if (it.Valid()) {
                                KeyToResumeNextTime.emplace(it.GetCurKey().LogoBlobID());
                            }
                            break;
                        }
                    }
                    eof = !it.Valid(); // we finish this quantum when there are no more tasks to generate
                }

                for (; it.Valid(); it.Next()) {
                    StartKey = it.GetCurKey().LogoBlobID();

                    if (checkRestart()) {
                        return;
                    }

                    // check the milestone queue, if we have requested blob
                    if (MilestoneQueue.Match(StartKey, &ReplInfo->ItemsTotal, &ReplInfo->WorkUnitsTotal)) {
                        break;
                    }

                    // no space in recovery machine logic, but we still have to count remaining work
                    const TMemRecLogoBlob memRec = it.GetMemRec();
                    const TIngress ingress = memRec.GetIngress();
                    const auto parts = ingress.PartsWeMustHaveLocally(&topology, ReplCtx->VCtx->ShortSelfVDisk,
                        StartKey) - ingress.LocalParts(topology.GType);
                    if (!parts.Empty() && barriers->Keep(StartKey, memRec, {}, allowKeepFlags,
                            true /*allowGarbageCollection*/).KeepData) {
                        ++ReplInfo->ItemsTotal;
                        ReplInfo->WorkUnitsTotal += StartKey.BlobSize();
                        MilestoneQueue.Push(StartKey, StartKey.BlobSize());
                    }
                }

                if (!it.Valid()) {
                    MilestoneQueue.Finish();
                }
            }

            // the planning stage has finished, issue reply to the job actor
            Send(Recipient, NActors::NewEvent<TEvReplPlanFinished>(std::move(RecoveryMachine), KeyToResumeNextTime.value_or(TLogoBlobID()),
                eof, std::move(DroppedBlobs), std::move(MilestoneQueue)));

            // finish processing for this actor
            PassAway();
        }

        bool ProcessItem(const TLogoBlobsSnapshot::TIndexForwardIterator& it,
                TBarriersSnapshot::TBarriersEssence& barriers, bool allowKeepFlags) {
            // aliases for convenient access
            const TBlobStorageGroupInfo::TTopology& topology = *ReplCtx->VCtx->Top;
            const TBlobStorageGroupType gtype = topology.GType;
            const TLogoBlobID& key = it.GetCurKey().LogoBlobID();
            const TMemRecLogoBlob &memRec = it.GetMemRec();
            const TIngress &ingress = memRec.GetIngress();
            NMatrix::TVectorType parts = ingress.PartsWeMustHaveLocally(&topology, ReplCtx->VCtx->ShortSelfVDisk,
                key) - ingress.LocalParts(topology.GType);
            if (parts.Empty()) {
                return false; // nothing to recover
            }

            const NGc::TKeepStatus status = barriers.Keep(key, it.GetMemRec(), {}, allowKeepFlags, true /*allowGarbageCollection*/);
            if (!status.KeepData) {
                return false; // no need to recover
            }

            // scan for metadata parts
            for (ui8 i = parts.FirstPosition(); i != parts.GetSize(); i = parts.NextPosition(i)) {
                const TLogoBlobID id(key, i + 1);
                if (!gtype.PartSize(id)) {
                    parts.Clear(i);
                    RecoveryMachine->AddMetadataPart(id);
                }
            }

            const bool phantomLike = !status.KeepByBarrier && ReplInfo->DonorVDiskId == TVDiskID();
            RecoveryMachine->AddTask(key, parts, phantomLike, ingress);

            ++ReplInfo->ItemsPlanned;
            ReplInfo->WorkUnitsPlanned += key.BlobSize();

            ++ReplInfo->ItemsTotal;
            ReplInfo->WorkUnitsTotal += key.BlobSize();

            if (phantomLike) {
                ++ReplCtx->MonGroup.ReplPhantomLikeDiscovered();
                ReplCtx->MonGroup.ReplUnreplicatedPhantoms() = 1;
            } else {
                ReplCtx->MonGroup.ReplUnreplicatedNonPhantoms() = 1;
            }

            // calculate part size and total size to recover
            for (ui8 partIdx = parts.FirstPosition(); partIdx != parts.GetSize(); partIdx = parts.NextPosition(partIdx)) {
                QuantumBytes += gtype.PartSize(TLogoBlobID(key, partIdx + 1));
            }

            if (RecoveryMachine->FullOfTasks() || QuantumBytes >= ReplCtx->VDiskCfg->ReplMaxQuantumBytes) {
                AddingTasks = false;
            }

            return true;
        }

        STRICT_STFUNC(StateFunc,
            hFunc(TEvTakeHullSnapshotResult, Handle);
            cFunc(TEvents::TSystem::Poison, PassAway);
        )

    public:
        static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
            return NKikimrServices::TActivity::BS_HULL_REPL_PLANNER;
        }

        THullReplPlannerActor(std::shared_ptr<TReplCtx> replCtx,
                TIntrusivePtr<TBlobStorageGroupInfo> ginfo,
                const TLogoBlobID &startKey,
                TEvReplFinished::TInfoPtr replInfo,
                TBlobIdQueuePtr blobsToReplicatePtr,
                TBlobIdQueuePtr unreplicatedBlobsPtr,
                TMilestoneQueue milestoneQueue)
            : ReplCtx(std::move(replCtx))
            , GInfo(std::move(ginfo))
            , StartKey(startKey)
            , ReplInfo(replInfo)
            , BlobsToReplicatePtr(std::move(blobsToReplicatePtr))
            , UnreplicatedBlobsPtr(std::move(unreplicatedBlobsPtr))
            , MilestoneQueue(std::move(milestoneQueue))
        {}
    };

    ////////////////////////////////////////////////////////////////////////////
    // THullReplJobActor
    ////////////////////////////////////////////////////////////////////////////
    class THullReplJobActor : public TActorBootstrapped<THullReplJobActor> {
    private:
        enum class EProcessQueueAction {
            Continue,
            Restart,
            Exit
        };

        std::shared_ptr<TReplCtx> ReplCtx;
        TIntrusivePtr<TBlobStorageGroupInfo> GInfo;
        const TActorId ParentId;
        const TLogoBlobID StartKey;
        TEvReplFinished::TInfoPtr ReplInfo;
        TRecoveryMachine::TRecoveredBlobsQueue RecoveryQueue;
        TReplSstStreamWriter Writer;
        bool RecoveryMachineFinished, WriterFinished;
        TTimeAccount TimeAccount;
        TActiveActors ActiveActors;

        // huge blob replication part
        ui32 HugeBlobsInFlight;
        const ui32 HugeBlobsInFlightMax;

        TQueueActorMapPtr QueueActorMapPtr;
        TBlobIdQueuePtr BlobsToReplicatePtr;
        TBlobIdQueuePtr UnreplicatedBlobsPtr;
        TUnreplicatedBlobRecords UnreplicatedBlobRecords;
        TMilestoneQueue MilestoneQueue;
        std::optional<std::pair<TVDiskID, TActorId>> Donor;
        TVDiskProxyPtr DonorProxy;
        std::optional<TRecoveryMachine::TPartSet> DonorItem;

        // parameters from planner
        std::unique_ptr<TRecoveryMachine> RecoveryMachine;
        TLogoBlobID LastKey;
        bool Eof = false;

        struct TPeerRead {
            ui32 NumBlobs = 0;
            ui32 NumQueries = 0;
            ui64 Bytes = 0;
            TArrayHolder<TEvBlobStorage::TEvGet::TQuery> Queries;
            std::optional<TReplMemTokenId> Token;
            std::unique_ptr<TEvBlobStorage::TEvGetResult> Result;
            ui32 NextResponse = 0;
            bool Ready = false;
        };

        // Phantom checks use 32-bit cookies. Consume peer batches in plan order even when replies race.
        static constexpr ui64 FirstPeerCookie = 1ull << 32;
        ui64 NextPeerCookie = FirstPeerCookie;
        std::map<ui64, TPeerRead> PeerReads;
        size_t PrefetchedBlobs = 0;
        ui64 PrefetchedBytes = 0;
        TMessageRelevanceOwner PeerReadOwner;
        std::shared_ptr<const TReplicationQueues> ReplicationQueues;
        TProxyStat PeerStat;

        using TPhantomCheck = std::tuple<TLogoBlobID, NMatrix::TVectorType, TRecoveryMachine::TPartSet, TIngress>;
        std::deque<TPhantomCheck> PhantomChecksPending;
        std::unordered_multimap<ui64, TPhantomCheck> PhantomChecksInFlight;
        std::unordered_set<ui64> OtherCopyChecksInFlight; // cookies of the checks sent by CheckOtherCopies
        ui32 LastPhantomCheckId = 0;
        TDeque<TLogoBlobID> Phantoms;

        THashSet<TChunkIdx> WrittenChunkIdxSet;

        friend class TActorBootstrapped<THullReplJobActor>;

        // OOS handling
        constexpr static TDuration OOSRecoveryRetryDelay = TDuration::Seconds(60);
        enum class EStatus {
            Working,
            WaitingForRetry,
        };
        EStatus Status;

        // TODO: postpone replication on CYAN flag with possibilty of manual force continuation
        NKikimrBlobStorage::EStatusFlags PostponeReplicationThreshold = NKikimrBlobStorage::StatusDiskSpaceYellowStop;

    private:
        void Finish() {
            YDB_LOG_DEBUG(VDISKP(ReplCtx->VCtx->VDiskLogPrefix, "finished replication job"),
                {"marker", "BSVR01"},
                {"lastKey", LastKey},
                {"eof", Eof});

            if (Phantoms.empty()) {
                HandleDetectedPhantomBlobCommitted();
            } else {
                YDB_LOG_DEBUG(VDISKP(ReplCtx->VCtx->VDiskLogPrefix, "sending phantoms"),
                    {"marker", "BSVR06"},
                    {"numPhantoms", Phantoms.size()});
                Send(ReplCtx->SkeletonId, NActors::NewEvent<TEvDetectedPhantomBlob>(std::exchange(Phantoms, {})));
            }
        }

        void HandleDetectedPhantomBlobCommitted() {
            const bool dropDonor = Donor && (!DonorProxy || DonorProxy->NoTransientErrors());
            const bool donorNotReady = DonorProxy && DonorProxy->IsBSQueueNotReady();
            ReplInfo->Finish(LastKey, Eof, dropDonor, donorNotReady, std::move(UnreplicatedBlobRecords),
                std::move(MilestoneQueue));
            ReplInfo->ProxyStat = std::make_unique<TProxyStat>(DonorProxy ? DonorProxy->Stat : PeerStat);

            TimeAccount.SetState(ETimeState::COUNT);
            TimeAccount.UpdateInfo(*ReplInfo);

            Send(ParentId, NActors::NewEvent<TEvReplFinished>(ReplInfo));
            PassAway();
        }

        void Bootstrap() {
            YDB_LOG_DEBUG(VDISKP(ReplCtx->VCtx->VDiskLogPrefix, "THullReplJobActor::Bootstrap"),
                {"marker", "BSVR02"});

            TimeAccount.SetState(ETimeState::PREPARE_PLAN);
            auto actor = std::make_unique<THullReplPlannerActor>(ReplCtx, GInfo, StartKey, ReplInfo, BlobsToReplicatePtr,
                UnreplicatedBlobsPtr, std::move(MilestoneQueue));
            auto aid = RunInBatchPool(ActorContext(), actor.release());
            ActiveActors.Insert(aid, __FILE__, __LINE__, TActivationContext::AsActorContext(), NKikimrServices::BLOBSTORAGE);
            Become(&TThis::StatePreparePlan);
        }

        void Handle(TEvReplPlanFinished::TPtr& ev) {
            YDB_LOG_DEBUG(VDISKP(ReplCtx->VCtx->VDiskLogPrefix, "THullReplJobActor::Handle(TEvReplPlanFinished)"),
                {"marker", "BSVR03"});
            ActiveActors.Erase(ev->Sender);
            RecoveryMachine = std::move(ev->Get()->RecoveryMachine);
            LastKey = ev->Get()->LastKey;
            Eof = ev->Get()->Eof;
            MilestoneQueue = std::move(ev->Get()->MilestoneQueue);

            for (const TLogoBlobID& id : ev->Get()->DroppedBlobs) {
                DropUnreplicatedBlobRecord(id);
            }

            auto& mon = ReplCtx->MonGroup;

            if ((mon.ReplWorkUnitsRemaining() && ReplInfo->WorkUnitsTotal > (ui64)mon.ReplWorkUnitsRemaining()) ||
                    (mon.ReplItemsRemaining() && ReplInfo->ItemsTotal > (ui64)mon.ReplItemsRemaining())) {
                YDB_LOG_WARN(VDISKP(ReplCtx->VCtx->VDiskLogPrefix, "replication work added"),
                    {"marker", "BSVR36"},
                    {"workUnitsTotal", ReplInfo->WorkUnitsTotal},
                    {"replWorkUnitsRemaining", (ui64)mon.ReplWorkUnitsRemaining()},
                    {"itemsTotal", ReplInfo->ItemsTotal},
                    {"replItemsRemaining", (ui64)mon.ReplItemsRemaining()},
                    {"lastKey", LastKey},
                    {"eof", Eof},
                    {"blobsToReplicatePtrSize", ssize_t(BlobsToReplicatePtr ? BlobsToReplicatePtr->GetNumItems() : (ssize_t)-1)},
                    {"unreplicatedBlobsPtrSize", UnreplicatedBlobsPtr->GetNumItems()});
            }

            mon.ReplWorkUnitsRemaining() = ReplInfo->WorkUnitsTotal;
            mon.ReplItemsRemaining() = ReplInfo->ItemsTotal;

            if (RecoveryMachine->NoTasks()) {
                Finish();
                return;
            }

            // we will receive TEvReplResume from the Recipient a bit later
            Send(ParentId, NActors::NewEvent<TEvReplStarted>());
            TimeAccount.SetState(ETimeState::TOKEN_WAIT);
            Become(&TThis::StateToken);
        }

        void HandleResume() {
            YDB_LOG_DEBUG(VDISKP(ReplCtx->VCtx->VDiskLogPrefix, "THullReplJobActor::HandleResume"),
                {"marker", "BSVR04"});
            TimeAccount.SetState(ETimeState::PROXY_WAIT);

            Become(&TThis::StateMerge);
            if (Donor) {
                SetupDonorProxy();
                if (DonorProxy) {
                    ActiveActors.Insert(DonorProxy->Run(SelfId()), __FILE__, __LINE__, TActivationContext::AsActorContext(),
                        NKikimrServices::BLOBSTORAGE);
                    return;
                }
            } else {
                PeerReadOwner = std::make_shared<TMessageRelevanceTracker>();
                ReplicationQueues = std::make_shared<TReplicationQueues>(QueueActorMapPtr, PeerReadOwner);
                PrefetchPeerReads();
            }
            Merge();
        }

        void SetupDonorProxy() {
            for (size_t i = 0; i < RecoveryMachine->NumTasks(); ++i) {
                const auto& task = RecoveryMachine->GetTask(i);
                const auto parts = task.PartsToRecover;
                if (parts.Empty()) {
                    continue; // Metadata parts are generated locally.
                }
                if (!DonorProxy) {
                    DonorProxy = MakeIntrusive<TVDiskProxy>(ReplCtx, Donor->first, Donor->second);
                }
                for (ui8 j = parts.FirstPosition(); j != parts.GetSize(); j = parts.NextPosition(j)) {
                    const TLogoBlobID id(task.Id, j + 1);
                    DonorProxy->Put(id, GInfo->Type.PartSize(id));
                }
            }
        }

        bool RecoverDonorBlob() {
            // A writer callback may resume the job while the next portion is in flight.
            if (DonorProxy && !DonorProxy->Valid() && !DonorProxy->IsEof()) {
                return false;
            }

            TimeAccount.SetState(ETimeState::MERGE);
            const auto& task = RecoveryMachine->GetTask(0);
            if (!DonorItem) {
                DonorItem.emplace(task.Id, GInfo->Type);
            }

            // The donor returns parts in request order. One blob can span several portions.
            while (DonorProxy && DonorProxy->Valid() && DonorProxy->GenLogoBlobId() == task.Id) {
                TLogoBlobID id;
                NKikimrProto::EReplyStatus status;
                TRope data;
                DonorProxy->FetchData(&id, &status, &data);
                if (status != NKikimrProto::OK || data) {
                    DonorItem->AddData(ReplCtx->VCtx->Top->GetIdxInSubgroup(DonorProxy->VDiskId, id.Hash()), id, status,
                        std::move(data));
                }
                if (!DonorProxy->Valid() && !DonorProxy->IsEof()) {
                    DonorProxy->SendNextRequest();
                    return false;
                }
            }

            RecoveryMachine->Recover(*DonorItem, RecoveryQueue, *this);
            DonorItem.reset();
            return true;
        }

        void PrefetchPeerReads() {
            constexpr size_t MaxRequestsInFlight = 3;
            const auto& cfg = *ReplCtx->VDiskCfg;
            ui64 maxBytes = cfg.ReplMaxResponseSize;
            if (const auto& quoter = ReplCtx->VCtx->ReplNodeRequestQuoter) {
                maxBytes = Min(maxBytes, quoter->GetMaxPacketSize());
            }

            while (PrefetchedBlobs < RecoveryMachine->NumTasks() && PeerReads.size() < MaxRequestsInFlight
                    && (PeerReads.empty() || (PrefetchedBlobs < cfg.ReplPrefetchElements && PrefetchedBytes < cfg.ReplPrefetchDataSize))) {
                const ui64 cookie = NextPeerCookie++;
                auto& batch = PeerReads[cookie];
                const ui64 tabletId = RecoveryMachine->GetTask(PrefetchedBlobs).Id.TabletID();
                TQueryResultSizeTracker size;
                size.Init();

                // Keep all wanted parts of one blob together. The blackboard may retain all source parts.
                for (size_t i = PrefetchedBlobs; i < RecoveryMachine->NumTasks(); ++i) {
                    const auto& task = RecoveryMachine->GetTask(i);
                    const ui32 queries = batch.NumQueries + task.PartsToRecover.CountBits();
                    if (batch.NumBlobs && (task.Id.TabletID() != tabletId || queries > Min(cfg.ReplRequestElements, 10000u)
                            || batch.NumBlobs >= cfg.ReplRequestElements)) {
                        break;
                    }
                    if (!task.PartsToRecover.Empty()) {
                        size.AddAllPartsOfLogoBlob(GInfo->Type, task.Id);
                        if (batch.NumQueries && (size.IsOverflow() || size.GetSize() > maxBytes)) {
                            break;
                        }
                    }
                    ++batch.NumBlobs;
                    batch.NumQueries = queries;
                    batch.Bytes = size.GetSize();
                }

                if (batch.NumQueries) {
                    batch.Queries.Reset(new TEvBlobStorage::TEvGet::TQuery[batch.NumQueries]);
                    ui32 index = 0;
                    for (size_t i = 0; i < batch.NumBlobs; ++i) {
                        const auto& task = RecoveryMachine->GetTask(PrefetchedBlobs + i);
                        const auto parts = task.PartsToRecover;
                        for (ui8 j = parts.FirstPosition(); j != parts.GetSize(); j = parts.NextPosition(j)) {
                            batch.Queries[index++].Set(TLogoBlobID(task.Id, j + 1));
                        }
                    }
                    if (!Send(MakeBlobStorageReplBrokerID(), NActors::NewEvent<TEvQueryReplMemToken>(batch.Bytes), 0, cookie)) {
                        SendPeerRead(cookie, batch);
                    }
                } else {
                    batch.Ready = true; // metadata parts are generated locally
                }
                PrefetchedBlobs += batch.NumBlobs;
                PrefetchedBytes += batch.Bytes;
            }
        }

        void SendPeerRead(ui64 cookie, TPeerRead& batch) {
            const TInstant deadline = ReplCtx->VDiskCfg->ReplRequestTimeout.ToDeadLine(TAppData::TimeProvider->Now());
            auto get = NActors::MakeEventUnique<TEvBlobStorage::TEvGet>(batch.Queries, batch.NumQueries, deadline,
                NKikimrBlobStorage::AsyncRead);
            get->ReplicationTarget = GInfo->GetOrderNumber(ReplCtx->VCtx->ShortSelfVDisk);
            get->ReplicationQueues = ReplicationQueues;
            get->ForceGroupGeneration = GInfo->GroupGeneration;
            get->ReportDetailedPartMap = true;
            SendToBSProxy(SelfId(), GInfo->GroupID, get.release(), cookie);
        }

        void Handle(TEvReplMemToken::TPtr& ev) {
            auto& batch = PeerReads.at(ev->Cookie);
            batch.Token = ev->Get()->Token;
            SendPeerRead(ev->Cookie, batch);
        }

        void HandlePeerResult(TEvBlobStorage::TEvGetResult::TPtr& ev) {
            auto& batch = PeerReads.at(ev->Cookie);
            batch.Result.reset(ev->Release().Release());
            if (batch.Token) {
                Send(MakeBlobStorageReplBrokerID(), NActors::NewEvent<TEvUpdateReplMemToken>(*batch.Token, batch.Result->PayloadSizeBytes()));
            }
            if (const auto& stat = batch.Result->ReplicationStat) {
                PeerStat += *stat;
            }
            // Peer queues charge the incoming VGet bytes, including late replies to accelerated requests.
            // Wait for that traffic here, outside the GET deadline.
            TReplQuoter::QuoteMessage(ReplCtx->VCtx->ReplNodeRequestQuoter, IEventHandle::MakeUnique(
                SelfId(), SelfId(), NActors::NewEvent<TEvents::TEvWakeup>(ev->Cookie)), 0, 0,
                ReplCtx->MonGroup.ReplNodeRequestThrottledMicrosecondsPtr());
        }

        void Handle(TEvents::TEvWakeup::TPtr& ev) {
            auto& batch = PeerReads.at(ev->Get()->Tag);
            // The writer can be blocked on disk space. Only bounded prefetch remains after admission.
            if (batch.Token) {
                Send(MakeBlobStorageReplBrokerID(), NActors::NewEvent<TEvReleaseReplMemToken>(*batch.Token));
            }
            batch.Ready = true;
            Merge();
        }

        bool RecoverPeerBlob() {
            auto& batch = PeerReads.begin()->second;
            if (!batch.Ready) {
                return false;
            }

            TimeAccount.SetState(ETimeState::MERGE);
            const auto& task = RecoveryMachine->GetTask(0);
            TRecoveryMachine::TPartSet item(task.Id, GInfo->Type);
            if (batch.Result && batch.Result->Status == NKikimrProto::OK) {
                Y_VERIFY_S(batch.Result->ResponseSz == batch.NumQueries, ReplCtx->VCtx->VDiskLogPrefix);
                const auto parts = task.PartsToRecover;
                for (ui8 i = parts.FirstPosition(); i != parts.GetSize(); i = parts.NextPosition(i)) {
                    auto& r = batch.Result->Responses[batch.NextResponse++];
                    Y_VERIFY_S(r.Id == TLogoBlobID(task.Id, i + 1), ReplCtx->VCtx->VDiskLogPrefix);
                    if (r.Status == NKikimrProto::OK) {
                        item.AddPart(r.Id, std::move(r.Buffer));
                    }
                    if (i == parts.FirstPosition()) {
                        for (const auto& entry : r.PartMap) {
                            const ui32 idx = GInfo->GetIdxInSubgroup(GInfo->GetVDiskId(entry.DiskOrderNumber), task.Id.Hash());
                            for (const auto& [part, status] : entry.Status) {
                                item.RecordReply(idx, part, status);
                            }
                        }
                    }
                }
            }
            RecoveryMachine->Recover(item, RecoveryQueue, *this);
            --PrefetchedBlobs;
            if (!--batch.NumBlobs) {
                PrefetchedBytes -= batch.Bytes;
                PeerReads.erase(PeerReads.begin());
                PrefetchPeerReads();
            }
            return true;
        }

        void Merge() {
            while (Status == EStatus::Working && MergeIteration()) {}
        }

        bool MergeIteration() {
            for (;;) {
                const TReplSstStreamWriter::EState state = Writer.GetState();
                const bool noWorkForWriter = RecoveryQueue.empty() || RecoveryQueue.front().IsHugeBlob;
                if (state == TReplSstStreamWriter::EState::COLLECT) {
                    Y_VERIFY_S(!WriterFinished, ReplCtx->VCtx->VDiskLogPrefix);
                    break;
                } else if (state == TReplSstStreamWriter::EState::STOPPED && noWorkForWriter) {
                    break;
                }

                switch (state) {
                    case TReplSstStreamWriter::EState::STOPPED:
                        Y_VERIFY_S(RecoveryQueue && !RecoveryQueue.front().IsHugeBlob && !WriterFinished,
                            ReplCtx->VCtx->VDiskLogPrefix);
                        Writer.Begin();
                        break;

                    case TReplSstStreamWriter::EState::PDISK_MESSAGE_PENDING: {
                        // obtain pending message
                        std::unique_ptr<IEventBase> msg = Writer.GetPendingPDiskMsg();

                        // if this is chunk write, then check if we are writing new chunk; if so, count it
                        if (msg->Type() == TEvBlobStorage::EvChunkWrite) {
                            auto *write = static_cast<NPDisk::TEvChunkWrite*>(msg.get());
                            // if we have seen new chunk index, then increase some counters
                            if (WrittenChunkIdxSet.insert(write->ChunkIdx).second) {
                                ++ReplInfo->ChunksWritten;
                                ++ReplCtx->MonGroup.ReplChunksWritten();
                            }
                            const ui64 bytes = write->PartsPtr ? write->PartsPtr->ByteSize() : 0;
                            ReplInfo->SstBytesWritten += bytes;
                            // and check if we have to postpone it
                            TReplQuoter::QuoteMessage(ReplCtx->VCtx->ReplPDiskWriteQuoter, IEventHandle::MakeUnique(
                                ReplCtx->PDiskCtx->PDiskId, SelfId(), msg.release()), bytes, 0, ReplCtx->MonGroup.ReplPDiskWriteThrottledMicrosecondsPtr()
                            );
                        } else {
                            Send(ReplCtx->PDiskCtx->PDiskId, msg.release());
                        }
                        break;
                    }

                    case TReplSstStreamWriter::EState::NOT_READY:
                        TimeAccount.SetState(ETimeState::PDISK_OP);
                        return false; // we can't proceed right now

                    case TReplSstStreamWriter::EState::COLLECT:
                        Y_ABORT(); // should have exited a few lines above

                    case TReplSstStreamWriter::EState::COMMIT_PENDING: {
                        // acquire commit message from writer and send to the level index actor, writer state will
                        // automatically switch to WAITING_FOR_COMMIT after this stage
                        auto msg = Writer.GetPendingCommitMsg();
                        msg->NotifyId = SelfId(); // receive notification after commit
                        TimeAccount.SetState(ETimeState::COMMIT);
                        Send(ReplCtx->HullDs->LogoBlobs->LIActor, msg.release());
                        return false; // no further processing now
                    }

                    case TReplSstStreamWriter::EState::WAITING_FOR_COMMIT:
                        return false; // just waiting for something to happen

                    case TReplSstStreamWriter::EState::ERROR:
                        Y_ABORT("replication failed"); // FIXME: do something sane

                    default:
                        Y_ABORT("unexpected state");
                }
            }

            // preprocess existing items, if any
            switch (ProcessQueue()) {
                case EProcessQueueAction::Continue:
                    break;
                case EProcessQueueAction::Restart:
                    return true;
                case EProcessQueueAction::Exit:
                    return false;
            }

            { Y_DEFER {
                RunPhantomChecks();
            };

            while (RecoveryMachine->NumTasks()) {
                if (DonorProxy && DonorProxy->IsEof() && !DonorItem
                        && !RecoveryMachine->GetTask(0).PartsToRecover.Empty()) {
                    break; // Finish queues unattempted tasks for retry after a donor failure.
                }
                const bool processed = Donor ? RecoverDonorBlob() : RecoverPeerBlob();
                if (!processed) {
                    TimeAccount.SetState(ETimeState::PROXY_WAIT);
                    return false;
                }
                const auto action = ProcessQueue();
                if (action != EProcessQueueAction::Continue) {
                    TimeAccount.SetState(ETimeState::OTHER);
                    return action == EProcessQueueAction::Restart;
                }
            }

            } // Y_DEFER

            if (!PhantomChecksInFlight.empty()) {
                TimeAccount.SetState(ETimeState::PHANTOM);
                return false; // still waiting for proxy response about phantom validation
            }
            Y_VERIFY_S(PhantomChecksPending.empty(), ReplCtx->VCtx->VDiskLogPrefix);

            Y_VERIFY_S((!DonorProxy || DonorProxy->IsEof()) && PeerReads.empty() && RecoveryQueue.empty(),
                ReplCtx->VCtx->VDiskLogPrefix);
            TimeAccount.SetState(ETimeState::OTHER);

            if (!RecoveryMachineFinished) {
                RecoveryMachine->Finish(RecoveryQueue, *this);
                RecoveryMachineFinished = true;
                YDB_LOG_DEBUG(VDISKP(ReplCtx->VCtx->VDiskLogPrefix, "finished recovery machine"),
                    {"marker", "BSVR07"},
                    {"recoveryQueueSize", RecoveryQueue.size()});

                // sort unreplicated blobs vector as it may contain records in incorrect order due to phantom checking
                UnreplicatedBlobsPtr->Sort();
                return true;
            }

            if (!WriterFinished && Writer.GetState() != TReplSstStreamWriter::EState::STOPPED) {
                YDB_LOG_DEBUG(VDISKP(ReplCtx->VCtx->VDiskLogPrefix, "finished writer"),
                    {"marker", "BSVR08"});
                Writer.Finish();
                WriterFinished = true;
                return true;
            }

            if (HugeBlobsInFlight != 0) {
                // do not finish until all in-flight requests are completed
                YDB_LOG_DEBUG(VDISKP(ReplCtx->VCtx->VDiskLogPrefix, "huge blobs unwritten"),
                    {"marker", "BSVR09"},
                    {"hugeBlobsInFlight", HugeBlobsInFlight});
                return false;
            }

            if (Writer.GetState() == TReplSstStreamWriter::EState::STOPPED) {
                Y_VERIFY_S(RecoveryQueue.empty(), ReplCtx->VCtx->VDiskLogPrefix);
                Finish();
                return false;
            }

            Y_ABORT_S(ReplCtx->VCtx->VDiskLogPrefix << "incorrect merger state State# " << ui32(Writer.GetState()));
        }

        void RunPhantomChecks() {
            while (!PhantomChecksPending.empty() && PhantomChecksInFlight.size() < 32) {
                const ui64 cookie = ++LastPhantomCheckId;

                size_t numItems = 0;
                const ui64 tabletId = std::get<0>(PhantomChecksPending.front()).TabletID();
                for (auto it = PhantomChecksPending.begin(); it != PhantomChecksPending.end() && numItems < 32 &&
                    std::get<0>(*it).TabletID() == tabletId; ++it, ++numItems) {}

                TArrayHolder<TEvBlobStorage::TEvGet::TQuery> queries(new TEvBlobStorage::TEvGet::TQuery[numItems]);
                for (size_t i = 0; i < numItems; ++i) {
                    auto& pending = PhantomChecksPending.front();
                    auto& [id, parts, partSet, ingress] = pending;
                    queries[i].Set(id);
                    PhantomChecksInFlight.emplace(cookie, pending);
                    PhantomChecksPending.pop_front();
                }

                auto ev = NActors::MakeEventUnique<TEvBlobStorage::TEvGet>(queries, numItems, TInstant::Max(),
                    NKikimrBlobStorage::EGetHandleClass::AsyncRead);
                ev->PhantomCheck = true;
                ev->PhantomCheckUnfencedDisks = ReplCtx->VCtx->GetUnfencedPeers();
                ev->ForceGroupGeneration = GInfo->GroupGeneration;
                SendToBSProxy(SelfId(), GInfo->GroupID, ev.release(), cookie);
            }
        }

        // This group may lack a blob because the blob is still being copied here: from another pile of the bridged group, or
        // from the BlobDepot when the group is being recommissioned. Returns the group which all the copies are read through.
        std::optional<TGroupId> GetGroupWithOtherCopies() const {
            if (const auto groupId = GInfo->GetBridgeProxyGroupId()) {
                return groupId;
            } else if (GInfo->DecommitStatus == NKikimrBlobStorage::TGroupDecommitStatus::RECOMMISSIONING) {
                return GInfo->GroupID; // served by the BlobDepot agent
            }
            return std::nullopt;
        }

        // The DoNotKeep flag of a phantom can't be revoked, so a blob missing in this group is a phantom only when there are
        // no other copies of it. The blob stays unreplicated until the next pass if they can't be checked now.
        void CheckOtherCopies(TGroupId groupId, std::vector<TPhantomCheck>&& checks) {
            const ui64 cookie = ++LastPhantomCheckId;
            TArrayHolder<TEvBlobStorage::TEvGet::TQuery> queries(new TEvBlobStorage::TEvGet::TQuery[checks.size()]);
            for (size_t i = 0; i < checks.size(); ++i) {
                queries[i].Set(std::get<0>(checks[i]));
            }
            auto ev = NActors::MakeEventUnique<TEvBlobStorage::TEvGet>(queries, checks.size(),
                ReplCtx->VDiskCfg->ReplRequestTimeout.ToDeadLine(TAppData::TimeProvider->Now()),
                NKikimrBlobStorage::EGetHandleClass::AsyncRead);
            ev->PhantomCheck = true;
            SendToBSProxy(SelfId(), groupId, ev.release(), cookie);
            OtherCopyChecksInFlight.insert(cookie);
            for (auto& check : checks) {
                PhantomChecksInFlight.emplace(cookie, std::move(check));
            }
        }

        void Handle(TEvBlobStorage::TEvGetResult::TPtr ev) {
            if (ev->Cookie >= FirstPeerCookie) {
                HandlePeerResult(ev);
                return;
            }

            YDB_LOG_INFO(VDISKP(ReplCtx->VCtx->VDiskLogPrefix, "Received phantom validation reply"),
                {"marker", "BSVR34"},
                {"msg", ev->Get()->ToString()});

            auto [begin, end] = PhantomChecksInFlight.equal_range(ev->Cookie);
            Y_VERIFY_S(begin != end, ReplCtx->VCtx->VDiskLogPrefix);

            std::unordered_map<TLogoBlobID, std::tuple<bool, bool>> isPhantom;
            auto *msg = ev->Get();
            for (size_t i = 0; i < msg->ResponseSz; ++i) {
                auto& r = msg->Responses[i];
                auto looksLikePhantom = r.LooksLikePhantom;
                bool isNoData = r.Status == NKikimrProto::NODATA;
                if (!looksLikePhantom) {
                    Y_VERIFY_DEBUG_S(r.Status == NKikimrProto::ERROR, ReplCtx->VCtx->VDiskLogPrefix
                        << "LooksLikePhantom undefined r.Status# " << r.Status
                        << " msg.Status# " << msg->Status);
                    looksLikePhantom = isNoData = false;
                }
                isPhantom.try_emplace(r.Id, isNoData, *looksLikePhantom);
            }

            const auto groupWithOtherCopies = OtherCopyChecksInFlight.erase(ev->Cookie) ? std::nullopt : GetGroupWithOtherCopies();
            std::vector<TPhantomCheck> otherCopyChecks;

            for (auto it = begin; it != end; ++it) {
                auto& [_, item] = *it;
                const auto& [id, parts, partSet, ingress] = item;
                auto node = isPhantom.extract(id);
                Y_VERIFY_S(node, ReplCtx->VCtx->VDiskLogPrefix);
                auto [phantom, looksLikePhantom] = node.mapped();
                if (phantom && groupWithOtherCopies) {
                    otherCopyChecks.push_back(std::move(item));
                    continue;
                }
                RecoveryMachine->ProcessPhantomBlob(partSet, parts, phantom, looksLikePhantom, ingress, *this);
                if (phantom) {
                    Phantoms.push_back(id);
                }
            }

            PhantomChecksInFlight.erase(begin, end);
            Y_VERIFY_S(isPhantom.empty(), ReplCtx->VCtx->VDiskLogPrefix);
            if (!otherCopyChecks.empty()) {
                CheckOtherCopies(*groupWithOtherCopies, std::move(otherCopyChecks));
            }

            Merge();
        }

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // TRecoveryMachine interoperation

        friend class TRecoveryMachine;

        void AddUnreplicatedBlobRecord(const TRecoveryMachine::TPartSet& item, TIngress ingress, bool looksLikePhantom) {
            TUnreplicatedBlobRecord record{ingress, item.PartsMask | item.SourcePartsMask, item.DisksRepliedOK,
                item.DisksRepliedNODATA, item.DisksRepliedNOT_YET, item.DisksRepliedOther, looksLikePhantom};
            const auto [it, inserted] = UnreplicatedBlobRecords.try_emplace(item.Id, record);
            ReplCtx->MonGroup.ReplTotalBlobsWithProblems() += inserted;
            if (!inserted) {
                if (it->second.LooksLikePhantom < record.LooksLikePhantom) {
                    ++ReplCtx->MonGroup.ReplPhantomBlobsWithProblems();
                } else if (record.LooksLikePhantom < it->second.LooksLikePhantom) {
                    --ReplCtx->MonGroup.ReplPhantomBlobsWithProblems();
                }
                it->second = record;
            } else if (record.LooksLikePhantom) {
                ++ReplCtx->MonGroup.ReplPhantomBlobsWithProblems();
            }
            UnreplicatedBlobsPtr->Push(item.Id);
            if (!looksLikePhantom && !std::exchange(ReplInfo->UnrecoveredNonphantomBlobs, true)) {
                // Revoke the previous pass's phantom-only verdict as soon as contrary evidence is known,
                // even if other work prevents this quantum from finishing.
                TActivationContext::Send(IEventHandle::New(TEvBlobStorage::EvReplDone, 0, ParentId,
                    SelfId(), nullptr, static_cast<ui64>(EReplDone::NonPhantomsRemain)));
            }
        }

        void DropUnreplicatedBlobRecord(const TLogoBlobID& id) {
            if (const auto it = UnreplicatedBlobRecords.find(id); it != UnreplicatedBlobRecords.end()) {
                --ReplCtx->MonGroup.ReplTotalBlobsWithProblems();
                if (it->second.LooksLikePhantom) {
                    --ReplCtx->MonGroup.ReplPhantomBlobsWithProblems();
                }
                UnreplicatedBlobRecords.erase(it);
            }
        }

        void AddPhantomBlobRecord(const TRecoveryMachine::TPartSet& item, TIngress ingress, NMatrix::TVectorType partsToRecover) {
            YDB_LOG_INFO(VDISKP(ReplCtx->VCtx->VDiskLogPrefix, "Sending phantom validation query"),
                {"marker", "BSVR33"},
                {"groupId", GInfo->GroupID},
                {"curKey", item.Id});
            PhantomChecksPending.emplace_back(item.Id, partsToRecover, item, ingress);
        }

        EProcessQueueAction ProcessQueue() {
            while (!RecoveryQueue.empty()) {
                auto& front = RecoveryQueue.front();

                // special handling of hugeblobs through Skeleton
                if (front.IsHugeBlob) {
                    if (HugeBlobsInFlight == HugeBlobsInFlightMax) {
                        // we are already at in flight limit, do not accept more messages
                        return EProcessQueueAction::Exit;
                    }
                    Y_VERIFY_S(HugeBlobsInFlight < HugeBlobsInFlightMax, ReplCtx->VCtx->VDiskLogPrefix);
                    ++HugeBlobsInFlight;

                    ++ReplCtx->MonGroup.ReplHugeBlobsRecovered();
                    ReplCtx->MonGroup.ReplHugeBlobBytesRecovered() += front.Data.GetSize();

                    const ui64 bytes = front.Data.GetSize();
                    TReplQuoter::QuoteMessage(ReplCtx->VCtx->ReplPDiskWriteQuoter, IEventHandle::MakeUnique(
                        ReplCtx->SkeletonId, SelfId(), NActors::NewEvent<TEvRecoveredHugeBlob>(front.Id, std::move(front.Data))),
                        bytes, 0, ReplCtx->MonGroup.ReplPDiskWriteThrottledMicrosecondsPtr());

                    RecoveryQueue.pop();
                    continue;
                }

                switch (Writer.GetState()) {
                    case TReplSstStreamWriter::EState::STOPPED:
                        return EProcessQueueAction::Restart;
                    case TReplSstStreamWriter::EState::COLLECT:
                        break;
                    default:
                        Y_ABORT("unexpected State# %" PRIu32, static_cast<ui32>(Writer.GetState()));
                }

                if (Writer.AddRecoveredBlob(front)) {
                    ++ReplCtx->MonGroup.ReplBlobsRecovered();
                    ReplCtx->MonGroup.ReplBlobBytesRecovered() += front.Data.GetSize();
                    RecoveryQueue.pop();
                }

                // restart cycle if we have output data pending or something has changed
                if (Writer.GetState() != TReplSstStreamWriter::EState::COLLECT) {
                    return EProcessQueueAction::Restart;
                }
            }

            return EProcessQueueAction::Continue;
        }

        void HandleYard(NPDisk::TEvChunkWriteResult::TPtr& ev) {
            CHECK_PDISK_RESPONSE(ReplCtx->VCtx, ev, ActorContext());
            Writer.Apply(ev->Get());
            CheckSpace(ev);
            Merge();
        }

        void HandleYard(NPDisk::TEvChunkReserveResult::TPtr& ev) {
            CHECK_PDISK_RESPONSE(ReplCtx->VCtx, ev, ActorContext());
            YDB_LOG_INFO(VDISKP(ReplCtx->VCtx->VDiskLogPrefix, "reserved chunks"),
                {"marker", "BSVR10"},
                {"chunkIds", FormatList(ev->Get()->ChunkIds)});
            Writer.Apply(ev->Get());
            CheckSpace(ev);
            Merge();
        }

        void Handle(TEvReplProxyNextResult::TPtr& ev) {
            Y_VERIFY_S(DonorProxy && DonorProxy->VDiskId == ev->Get()->VDiskId, ReplCtx->VCtx->VDiskLogPrefix);
            DonorProxy->HandleNext(ev);
            Merge();
        }

        void Handle(TEvAddBulkSstResult::TPtr& ev) {
            Y_UNUSED(ev);
            Writer.ApplyCommit();
            Merge();
        }

        void Handle(TEvBlobStorage::TEvVPutResult::TPtr& ev) {
            // this message is received when huge blob is written by Skeleton
            Y_VERIFY_S(HugeBlobsInFlight != 0, ReplCtx->VCtx->VDiskLogPrefix);
            --HugeBlobsInFlight;
            const auto& record = ev->Get()->Record;
            TStorageStatusFlags flags(record.GetStatusFlags());
            switch (record.GetStatus()) {
                case NKikimrProto::OUT_OF_SPACE:
                    YDB_LOG_ERROR(VDISKP(ReplCtx->VCtx->VDiskLogPrefix, "PDisk out of space, delaying replication"),
                        {"marker", "BSVR43"},
                        {"statusFlags", flags});
                    SwitchToRetriableErrorState();
                    break;
                case NKikimrProto::OK:
                default: {  // TODO: Handle other reply statuses
                    if (flags.Check(PostponeReplicationThreshold)) {
                        YDB_LOG_ERROR(VDISKP(ReplCtx->VCtx->VDiskLogPrefix, "Available space is running low, delaying replication"),
                            {"marker", "BSVR41"},
                            {"statusFlags", flags});
                        SwitchToRetriableErrorState();
                    }
                    Merge();
                    break;
                }
            }
        }

        void SwitchToRetriableErrorState() {
            if (std::exchange(Status, EStatus::WaitingForRetry) == EStatus::Working) {
                ScheduleSpaceCheck();
                TimeAccount.SetState(ETimeState::OUT_OF_SPACE_DELAY);
                // we don't have to relinquish replication token here, because other VDisks
                // on this PDisk also lack space
            }
        }

        void ScheduleSpaceCheck() {
            ui8 owner = ReplCtx->PDiskCtx->Dsk->Owner;
            ui64 ownerRound = ReplCtx->PDiskCtx->Dsk->OwnerRound;
            TActivationContext::Schedule(OOSRecoveryRetryDelay, IEventHandle::New(
                    ReplCtx->PDiskCtx->PDiskId, SelfId(), NActors::NewEvent<NPDisk::TEvCheckSpace>(owner, ownerRound)));
        }

        template <class TYardEventPtr>
        void CheckSpace(const TYardEventPtr& ev) {
            TStorageStatusFlags flags(ev->Get()->StatusFlags);
            if (flags.Check(PostponeReplicationThreshold)) {
                YDB_LOG_ERROR(VDISKP(ReplCtx->VCtx->VDiskLogPrefix, "Available space is running low, delaying replication"),
                    {"marker", "BSVR40"},
                    {"statusFlags", flags});
                SwitchToRetriableErrorState();
            }
        }

        void Handle(NPDisk::TEvCheckSpaceResult::TPtr& ev) {
            TStorageStatusFlags flags(ev->Get()->StatusFlags);
            if (!flags.Check(PostponeReplicationThreshold)) {
                YDB_LOG_NOTICE(VDISKP(ReplCtx->VCtx->VDiskLogPrefix, "Enough space on PDisk, continuing replication"),
                    {"marker", "BSVR42"});
                EStatus prevStatus = std::exchange(Status, EStatus::Working);
                Y_DEBUG_ABORT_UNLESS(prevStatus == EStatus::WaitingForRetry);
                Merge();
            } else {
                ScheduleSpaceCheck();
            }
        }

        void PassAway() override {
            if (PeerReadOwner) {
                PeerReadOwner.reset();
                Send(MakeBlobStorageReplBrokerID(), NActors::NewEvent<TEvPruneQueue>());
            }
            ActiveActors.KillAndClear(ActorContext());
            TActorBootstrapped::PassAway();
        }

        void Handle(TEvReplInvoke::TPtr ev) {
            ev->Get()->Callback(UnreplicatedBlobRecords, {});
        }

        STRICT_STFUNC(StatePreparePlan,
            hFunc(TEvReplPlanFinished, Handle)
            cFunc(TEvents::TSystem::Poison, PassAway)
            hFunc(TEvReplInvoke, Handle)
        )

        STRICT_STFUNC(StateMerge,
            hFunc(TEvReplProxyNextResult, Handle)

            // yard messages coming to Writer
            hFunc(NPDisk::TEvChunkWriteResult, HandleYard)
            hFunc(NPDisk::TEvChunkReserveResult, HandleYard)

            hFunc(TEvReplMemToken, Handle)
            hFunc(TEvents::TEvWakeup, Handle)
            hFunc(TEvBlobStorage::TEvGetResult, Handle)
            hFunc(TEvAddBulkSstResult, Handle)
            hFunc(TEvBlobStorage::TEvVPutResult, Handle)
            cFunc(TEvBlobStorage::EvDetectedPhantomBlobCommitted, HandleDetectedPhantomBlobCommitted)
            cFunc(TEvents::TSystem::Poison, PassAway)
            hFunc(TEvReplInvoke, Handle)
            hFunc(NPDisk::TEvCheckSpaceResult, Handle)
        )

        STRICT_STFUNC(StateToken,
            cFunc(TEvBlobStorage::EvReplResume, HandleResume)
            cFunc(TEvents::TSystem::Poison, PassAway)
            hFunc(TEvReplInvoke, Handle)
        )

        STATEFN(TerminateStateFunc) {
            switch (ev->GetTypeRewrite()) {
                cFunc(TEvents::TSystem::Poison, PassAway)
                hFunc(TEvReplInvoke, Handle)
            }
        }

    public:
        static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
            return NKikimrServices::TActivity::BS_HULL_REPL_JOB;
        }

        THullReplJobActor(
                std::shared_ptr<TReplCtx> replCtx,
                const TActorId &parentId,
                const TLogoBlobID &startKey,
                TQueueActorMapPtr&& queueActorMapPtr,
                TBlobIdQueuePtr&& blobsToReplicatePtr,
                TBlobIdQueuePtr&& unreplicatedBlobsPtr,
                const std::optional<std::pair<TVDiskID, TActorId>>& donor,
                TUnreplicatedBlobRecords&& ubr,
                TMilestoneQueue&& milestoneQueue)
            : TActorBootstrapped<THullReplJobActor>()
            , ReplCtx(std::move(replCtx))
            , GInfo(ReplCtx->GInfo) // it is safe to take it here
            , ParentId(parentId)
            , StartKey(startKey)
            , ReplInfo(new TEvReplFinished::TInfo())
            , Writer(ReplCtx, ReplCtx->HullDs)
            , RecoveryMachineFinished(false)
            , WriterFinished(false)
            , HugeBlobsInFlight(0)
            , HugeBlobsInFlightMax(3)
            , QueueActorMapPtr(std::move(queueActorMapPtr))
            , BlobsToReplicatePtr(std::move(blobsToReplicatePtr))
            , UnreplicatedBlobsPtr(std::move(unreplicatedBlobsPtr))
            , UnreplicatedBlobRecords(std::move(ubr))
            , MilestoneQueue(std::move(milestoneQueue))
            , Donor(donor)
            , Status(EStatus::Working)
        {
            if (Donor) {
                ReplInfo->DonorVDiskId = Donor->first;
            }
            ui64 phantomLike = 0;
            for (const auto& [id, item] : UnreplicatedBlobRecords) {
                phantomLike += item.LooksLikePhantom;
            }
            auto& mg = ReplCtx->MonGroup;
            Y_DEBUG_ABORT_UNLESS(mg.ReplTotalBlobsWithProblems() == (i64)UnreplicatedBlobRecords.size(),
                "%" PRIi64 " != %zu", (i64)mg.ReplTotalBlobsWithProblems(), UnreplicatedBlobRecords.size());
           Y_DEBUG_ABORT_UNLESS(mg.ReplPhantomBlobsWithProblems() == (i64)phantomLike,
                "%" PRIi64 " != %" PRIu64, (i64)mg.ReplPhantomBlobsWithProblems(), phantomLike);
            mg.ReplTotalBlobsWithProblems() = UnreplicatedBlobRecords.size();
            mg.ReplPhantomBlobsWithProblems() = phantomLike;
        }
    };


    ////////////////////////////////////////////////////////////////////////////
    // CreateReplJobActor
    ////////////////////////////////////////////////////////////////////////////
    IActor *CreateReplJobActor(
            std::shared_ptr<TReplCtx> replCtx,
            const TActorId &parentId,
            const TLogoBlobID &startKey,
            TQueueActorMapPtr queueActorMapPtr,
            TBlobIdQueuePtr blobsToReplicatePtr,
            TBlobIdQueuePtr unreplicatedBlobsPtr,
            const std::optional<std::pair<TVDiskID, TActorId>>& donor,
            TUnreplicatedBlobRecords&& ubr,
            TMilestoneQueue&& milestoneQueue)
    {
        return new THullReplJobActor(std::move(replCtx), parentId, startKey, std::move(queueActorMapPtr),
            std::move(blobsToReplicatePtr), std::move(unreplicatedBlobsPtr), donor, std::move(ubr),
            std::move(milestoneQueue));
    }

} // NKikimr
