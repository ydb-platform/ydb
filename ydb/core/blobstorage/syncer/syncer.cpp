#include "syncer.h"
#include "syncer_impl.h"
#include <ydb/core/base/counters.h>
#include <ydb/core/blobstorage/bridge/keep_check.h>
#include <ydb/core/blobstorage/nodewarden/node_warden_events.h>

#define YDB_LOG_THIS_FILE_COMPONENT BS_BRIDGE_SYNC

namespace NKikimr::NGroupSyncer {

    TSyncerActor::TSyncerActor(TIntrusivePtr<TBlobStorageGroupInfo> info, TGroupId sourceGroupId, TGroupId targetGroupId,
            std::shared_ptr<TSyncerDataStats> syncerDataStats, TReplQuoter::TPtr syncRateQuoter, bool reconcile,
            bool thorough)
        : Info(std::move(info))
        , SourceGroupId(sourceGroupId)
        , TargetGroupId(targetGroupId)
        , SyncerDataStats(std::move(syncerDataStats))
        , SyncRateQuoter(std::move(syncRateQuoter))
        , Reconcile(reconcile)
        , Thorough(thorough)
    {
        Y_ABORT_UNLESS(Info);
        Y_ABORT_UNLESS(Info->IsBridged());
    }

    void TSyncerActor::Bootstrap() {
        const auto counters = GetServiceCounters(AppData()->Counters, "bridge|nodewarden")
            ->GetSubgroup("mode", Reconcile ? "reconcile" : "sync");
        PayloadBytesWritten = counters->GetCounter("SyncPayloadBytesWritten", true);
        LogId = TStringBuilder() << SelfId() << Info->GroupID << '{' << SourceGroupId << "->" << TargetGroupId << '}';

        const auto& state = Info->Group->GetBridgeGroupState();
        if (const auto *source = NBridge::FindGroupPileByGroupId(state, SourceGroupId)) {
            if (source->GetStage() != NKikimrBridge::TGroupState::SYNCED) {
                // An old assignment may be stamped with a newer group generation after its source was suspended.
                return Terminate("group is not synced for primary pile");
            }
        } else {
            return Terminate("source group not found in TGroupState");
        }
        const auto *target = NBridge::FindGroupPileByGroupId(state, TargetGroupId);
        if (!target) {
            Y_DEBUG_ABORT("target group not found in TGroupState");
            return Terminate("target group not found in TGroupState");
        }
        Stage = target->GetStage();
        if (Stage == NKikimrBridge::TGroupState::SYNCED && !Reconcile) {
            return Terminate(std::nullopt); // everything is already synced
        }

        const auto stageCounters = counters->GetSubgroup("stage", NKikimrBridge::TGroupState::EStage_Name(Stage));
        QuotaWaitMicrosec = stageCounters->GetCounter("SyncQuotaWaitMicrosec", true);
        for (const bool toTargetGroup : {false, true}) {
            const auto side = stageCounters->GetSubgroup("side", toTargetGroup ? "target" : "source");
            ScanCounters[toTargetGroup] = {
                .Pages = side->GetCounter("SyncScanPages", true),
                .Items = side->GetCounter("SyncScanItems", true),
                .ReplyBytes = side->GetCounter("SyncScanReplyBytes", true),
                .Microsec = side->GetCounter("SyncScanMicrosec", true),
            };
        }

        LogId = TStringBuilder() << SelfId() << Info->GroupID << '{' << SourceGroupId << "->" << TargetGroupId << '#'
            << (Reconcile ? TString(Thorough ? "RECONCILE_THOROUGH" : "RECONCILE")
                : TString(NKikimrBridge::TGroupState::EStage_Name(Stage))) << '}';

        YDB_LOG_DEBUG("Bootstrapping bridged blobstorage syncer",
            {"marker", "BRSS00"},
            {"logId", LogId});

        Become(&TThis::StateFunc);

        BeginNextStep();
    }

    void TSyncerActor::BeginNextStep() {
        ++Step;
        Finished = false;

        std::ranges::fill(GroupAssimilateState, TAssimilateState());

        // reset sync states to their original state and decide what to synchronize
        if (Reconcile) {
            if (Step != 1) {
                SourceState.SkipBlocksUpTo.emplace(TargetState.SkipBlocksUpTo.emplace());
                SourceState.SkipBarriersUpTo.emplace(TargetState.SkipBarriersUpTo.emplace());
            }
        } else {
            if (Stage != NKikimrBridge::TGroupState::BLOCKS) {
                // we can blocks only in BLOCKS stage
                SourceState.SkipBlocksUpTo.emplace(TargetState.SkipBlocksUpTo.emplace());
            }

            if (Stage != NKikimrBridge::TGroupState::WRITE_KEEP_BARRIER_DONOTKEEP || Step != 1) {
                // we need barriers only at first step while syncing barriers and do not keep flags
                SourceState.SkipBarriersUpTo.emplace(TargetState.SkipBarriersUpTo.emplace());
            }
        }

        if (!ScansBlobs()) {
            SourceState.SkipBlobsUpTo.emplace(TargetState.SkipBlobsUpTo.emplace());
        }

        LastMergedBlocks.reset();
        LastMergedBarriers.reset();
        LastMergedBlobs.reset();

        // issue requests
        IssueAssimilateRequest(false);
        IssueAssimilateRequest(true);
    }

    bool TSyncerActor::ScansBlobs() const {
        if (Reconcile) {
            return Step != 1; // step 1 merges blocks and barriers, step 2 scans blobs
        }
        // blobs not needed only at the first stage, when we are syncing blocks, or when we are syncing barriers solely
        return Stage != NKikimrBridge::TGroupState::BLOCKS &&
            (Stage != NKikimrBridge::TGroupState::WRITE_KEEP_BARRIER_DONOTKEEP || Step != 1);
    }

    bool TSyncerActor::ChecksTargetData() const {
        return Reconcile ? Thorough : Stage == NKikimrBridge::TGroupState::WRITE_KEEP_BARRIER_DONOTKEEP_DATA;
    }

    void TSyncerActor::CountToCopy(const TLogoBlobID& id) {
        SyncerDataStats->BytesToCopy += id.BlobSize();
    }

    void TSyncerActor::CountCopied(const TLogoBlobID& id) {
        SyncerDataStats->BytesCopied += id.BlobSize();
    }

    void TSyncerActor::PassAway() {
        YDB_LOG_DEBUG("PassAway",
            {"marker", "BRSS15"},
            {"logId", LogId});
        if (WaitingForQuota) {
            FinishQuotaWait();
        }
        TActorBootstrapped::PassAway();
    }

    void TSyncerActor::Terminate(std::optional<TString> errorReason) {
        YDB_LOG_DEBUG("Syncing finished",
            {"marker", "BRSS04"},
            {"logId", LogId},
            {"errorReason", errorReason});
        Send(MakeBlobStorageNodeWardenID(SelfId().NodeId()), NActors::NewEvent<NStorage::TEvNodeWardenNotifySyncerFinished>(Info->GroupID,
            Info->GroupGeneration, SourceGroupId, TargetGroupId, std::move(errorReason)));
        PassAway();
    }

    void TSyncerActor::Handle(TEvBlobStorage::TEvControllerConfigResponse::TPtr ev) {
        auto& record = ev->Get()->Record;
        YDB_LOG_DEBUG("TEvControllerConfigResponse",
            {"marker", "BRSS01"},
            {"logId", LogId},
            {"record", record});
        const auto& response = record.GetResponse();
        if (!response.GetSuccess()) {
            Terminate(TStringBuilder() << "failed to switch group state in BSC: " << response.GetErrorDescription());
        }
    }

    void TSyncerActor::Handle(NStorage::TEvNodeConfigInvokeOnRootResult::TPtr ev) {
        auto& record = ev->Get()->Record;
        YDB_LOG_DEBUG("TEvNodeConfigInvokeOnRootResult",
            {"marker", "BRSS12"},
            {"logId", LogId},
            {"record", record});
        if (record.GetStatus() != NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK) {
            Terminate(TStringBuilder() << "failed to switch static group state: " << record.GetErrorReason());
        }
    }

    void TSyncerActor::DoMergeLoop() {
        std::vector<TLogoBlobID> keepToIssue;
        std::vector<TLogoBlobID> doNotKeepToIssue;

        auto mergeBlocks = [&](auto *sourceItem, auto *targetItem, const auto& key) {
            YDB_LOG_DEBUG("Merging block",
                {"marker", "BRSS05"},
                {"logId", LogId},
                {"sourceItem", sourceItem},
                {"targetItem", targetItem});
            // this operation is only possible while syncing blocks, so enforce it
            Y_ABORT_UNLESS(Stage == NKikimrBridge::TGroupState::BLOCKS || Reconcile);
            const auto& [tabletId] = key;
            const ui32 generation = Max(sourceItem ? sourceItem->BlockedGeneration : 0,
                targetItem ? targetItem->BlockedGeneration : 0);
            for (bool toTargetGroup : {false, true}) {
                if (Reconcile && (!toTargetGroup || (targetItem && generation <= targetItem->BlockedGeneration))) {
                    continue; // reconciliation writes to the standby part only, and only what it misses
                }
                auto request = NActors::MakeEventUnique<TEvBlobStorage::TEvBlock>(tabletId, generation, TInstant::Max(),
                    TWriteSource::SyncerMergeBlock);
                request->IsIdempotent = true;
                IssueQuery(toTargetGroup, std::move(request));
            }
        };

        auto mergeBarriers = [&](auto *sourceItem, auto *targetItem, const auto& /*key*/) {
            YDB_LOG_DEBUG("Merging barrier",
                {"marker", "BRSS06"},
                {"logId", LogId},
                {"sourceItem", sourceItem},
                {"targetItem", targetItem});
            Y_ABORT_UNLESS(Stage == NKikimrBridge::TGroupState::WRITE_KEEP_BARRIER_DONOTKEEP || Reconcile);
            if (!sourceItem) {
                return;
            }
            auto issueCollectGarbage = [&](auto& item, auto *existingItem, bool hard) {
                if (existingItem) {
                    if (item.RecordGeneration == existingItem->RecordGeneration &&
                            item.PerGenerationCounter == existingItem->PerGenerationCounter &&
                            item.CollectStep == existingItem->CollectStep &&
                            item.CollectGeneration == existingItem->CollectGeneration) {
                        return; // nothing to update
                    }
                    const auto& existingKey = std::make_tuple(existingItem->RecordGeneration, existingItem->PerGenerationCounter);
                    const auto& newKey = std::make_tuple(item.RecordGeneration, item.PerGenerationCounter);
                    if (existingKey < newKey) {
                        // update, newer key received
                    } else if (newKey < existingKey) {
                        // we have newer key, maybe it was written just now
                        return;
                    } else {
                        YDB_LOG_CRIT("Incorrect barrier",
                            {"marker", "BRSS13"},
                            {"logId", LogId},
                            {"targetRecordGeneration", existingItem->RecordGeneration},
                            {"targetPerGenerationCounter", existingItem->PerGenerationCounter},
                            {"targetCollectGeneration", existingItem->CollectGeneration},
                            {"targetCollectStep", existingItem->CollectStep},
                            {"sourceRecordGeneration", item.RecordGeneration},
                            {"sourcePerGenerationCounter", item.PerGenerationCounter},
                            {"sourceCollectGeneration", item.CollectGeneration},
                            {"sourceCollectStep", item.CollectStep},
                            {"hard", hard});
                    }
                }

                if (item.RecordGeneration || item.PerGenerationCounter || item.CollectGeneration || item.CollectStep) {
                    auto ev = NActors::MakeEventUnique<TEvBlobStorage::TEvCollectGarbage>(sourceItem->TabletId,
                        item.RecordGeneration, item.PerGenerationCounter, sourceItem->Channel, true,
                        item.CollectGeneration, item.CollectStep, nullptr, nullptr, TInstant::Max(), false, TWriteSource::SyncerMergeGC, hard, true);
                    if (Reconcile) {
                        PendingBarriers.push_back(std::move(ev)); // sent when the part keeps what the source does
                    } else {
                        IssueQuery(true, std::move(ev));
                    }
                }
            };
            issueCollectGarbage(sourceItem->Soft, targetItem ? &targetItem->Soft : nullptr, false);
            issueCollectGarbage(sourceItem->Hard, targetItem ? &targetItem->Hard : nullptr, true);
        };

        // the target holds the data of the blob, only the flags may differ
        auto syncFlags = [&](auto *sourceItem, auto *targetItem, const TLogoBlobID& blobId) {
            if (sourceItem->DoNotKeep && !targetItem->DoNotKeep) {
                doNotKeepToIssue.push_back(blobId);
            } else if (sourceItem->Keep && !targetItem->Keep && !targetItem->DoNotKeep) {
                keepToIssue.push_back(blobId);
            }
        };

        // check the target blob (restoring its redundancy) and copy it from the source when it is missing
        auto restoreBlob = [&](auto *sourceItem, auto *targetItem, const TLogoBlobID& blobId, bool missingData) {
            SyncerDataStats->BytesTotal += blobId.BlobSize();
            ++SyncerDataStats->BlobsTotal;
            if (!missingData && targetItem->Complete) { // the scan has already found all the parts of it
                syncFlags(sourceItem, targetItem, blobId);
                SyncerDataStats->BytesDone += blobId.BlobSize();
                ++SyncerDataStats->BlobsDone;
                return;
            }
            RestoreQueue.push_back(blobId);
            if (missingData) {
                CountToCopy(blobId);
                CountedToCopy.insert(blobId);
            } else {
                ++UnverifiedTargetBlobs;
            }
            if (sourceItem->Keep || sourceItem->DoNotKeep) {
                SourceBlobFlags.emplace(blobId, TSourceBlobFlags{sourceItem->Keep, sourceItem->DoNotKeep});
            }
            if (sourceItem->DoNotKeep && (!targetItem || !targetItem->DoNotKeep)) {
                doNotKeepToIssue.push_back(blobId);
            }
        };

        auto mergeBlobs = [&](auto *sourceItem, auto *targetItem, const auto& key) {
            YDB_LOG_DEBUG("Merging blob",
                {"marker", "BRSS03"},
                {"logId", LogId},
                {"sourceItem", sourceItem},
                {"targetItem", targetItem});

            const auto& [blobId] = key;

            // Is the target missing the data of this source blob? A Keep flag reaches the target before the data
            // does, so the target may have a record of the blob with no data in it.
            const bool missingData = sourceItem && (!targetItem || !targetItem->HasData);

            if (Reconcile) {
                if (sourceItem && (Thorough || missingData)) {
                    restoreBlob(sourceItem, targetItem, blobId, missingData);
                } else if (sourceItem) {
                    syncFlags(sourceItem, targetItem, blobId);
                } else if (targetItem->Keep && !targetItem->DoNotKeep) {
                    // the source has collected the blob (or the write racing the scan has got to the target first)
                    AbsenceQueue.push_back(blobId);
                }
                return;
            }

            switch (Stage) {
                case NKikimrBridge::TGroupState::WRITE_KEEP:
                    if (sourceItem && sourceItem->Keep && targetItem && !targetItem->Keep) {
                        // we have target blob and it misses the Keep flag -- go recover it
                        keepToIssue.push_back(blobId);
                    }
                    if (missingData && sourceItem->HasData) {
                        CountToCopy(blobId); // an estimate for the data stage
                    }
                    break;

                case NKikimrBridge::TGroupState::WRITE_KEEP_BARRIER_DONOTKEEP:
                    if (missingData && sourceItem->HasData) {
                        CountToCopy(blobId); // an estimate for the data stage
                    }
                    if (sourceItem && sourceItem->DoNotKeep && (!targetItem || !targetItem->DoNotKeep)) {
                        doNotKeepToIssue.push_back(blobId);
                    } else if (!sourceItem && targetItem && targetItem->Keep && !targetItem->DoNotKeep) {
                        // The source scan may predate a concurrent Put followed by Keep, which reaches the target
                        // even though Put does not at this stage. Confirm absence after observing the target's Keep
                        // before releasing it. Genuinely collected source blobs must still be collected in the target.
                        AbsenceQueue.push_back(blobId);
                    }
                    break;

                case NKikimrBridge::TGroupState::WRITE_KEEP_BARRIER_DONOTKEEP_DATA:
                    if (!sourceItem) {
                        // source item is missing; when we are running in this stage, it can mean only that there is a
                        // race in writing: blob got written to target group just before that to the source one; or
                        // there is a bug and this blob is a phantom; or there is a data loss
                        break;
                    }
                    restoreBlob(sourceItem, targetItem, blobId, missingData);
                    break;

                default:
                    Y_ABORT();
            }
        };

        auto finish = [&] {
            std::ranges::sort(keepToIssue);
            std::ranges::sort(doNotKeepToIssue);
            size_t keep = 0;
            size_t doNotKeep = 0;
            while (keep < keepToIssue.size() || doNotKeep < doNotKeepToIssue.size()) {
                ui64 tabletId;
                if (keep == keepToIssue.size()) {
                    tabletId = doNotKeepToIssue[doNotKeep].TabletID();
                } else if (doNotKeep == doNotKeepToIssue.size()) {
                    tabletId = keepToIssue[keep].TabletID();
                } else {
                    tabletId = Min(keepToIssue[keep].TabletID(), doNotKeepToIssue[doNotKeep].TabletID());
                }
                std::vector<TLogoBlobID> tempKeep;
                auto dkv = std::make_unique<TVector<TLogoBlobID>>();
                while (keep < keepToIssue.size() && keepToIssue[keep].TabletID() == tabletId) {
                    tempKeep.push_back(keepToIssue[keep++]);
                }
                while (doNotKeep < doNotKeepToIssue.size() && doNotKeepToIssue[doNotKeep].TabletID() == tabletId) {
                    dkv->push_back(doNotKeepToIssue[doNotKeep++]);
                }
                auto kv = std::make_unique<TVector<TLogoBlobID>>();
                std::ranges::set_difference(tempKeep, *dkv, std::back_inserter(*kv)); // do not keep flag overrides keep
                IssueQuery(true, NActors::MakeEventUnique<TEvBlobStorage::TEvCollectGarbage>(tabletId, Max<ui32>(), 0u, 0u,
                    false, 0u, 0u, kv->empty() ? nullptr : kv.release(), dkv->empty() ? nullptr : dkv.release(),
                    TInstant::Max(), true, TWriteSource::SyncerMergeGC, false, true));
            }
        };

#define MERGE(NAME) \
        if (!DoMergeEntities(SourceState.NAME, TargetState.NAME, SourceState.NAME##Finished, TargetState.NAME##Finished, \
                merge##NAME, LastMerged##NAME)) { \
            ReadAhead(); \
            finish(); \
            ProcessRestoreQueue(); \
            return; \
        }
        MERGE(Blocks)
        MERGE(Barriers)
        MERGE(Blobs)
#undef MERGE

        finish();
        Finished = true;
        CheckIfDone();
    }

    void TSyncerActor::ProcessRestoreQueue() {
        while (QueriesInFlight < MaxQueriesInFlight) {
            const bool absenceCheck = !AbsenceQueue.empty();
            auto& queue = absenceCheck ? AbsenceQueue : RestoreQueue;
            if (queue.empty()) {
                break;
            }

            std::optional<ui64> tabletId;
            ui32 dataSize = 0;
            auto it = queue.begin();
            for (; it != queue.end(); ++it) {
                if (tabletId && (it->TabletID() != *tabletId || dataSize + it->BlobSize() > MaxDataPerIndexQuery)) {
                    break;
                }
                tabletId.emplace(it->TabletID());
                dataSize += it->BlobSize();
            }

            auto jt = queue.begin();
            size_t numBlobs = std::distance(queue.begin(), it);
            TArrayHolder<TEvBlobStorage::TEvGet::TQuery> q(new TEvBlobStorage::TEvGet::TQuery[numBlobs]);
            for (size_t i = 0; i < numBlobs; ++i) {
                q[i].Set(*jt++);
            }
            auto ev = NActors::MakeEventUnique<TEvBlobStorage::TEvGet>(q, numBlobs, TInstant::Max(),
                NKikimrBlobStorage::FastRead, true, true);
            ev->DoNotReportIndexRestoreGetMissingBlobs = true; // they may be missing, do not report errors in this case
            if (absenceCheck) {
                // Cluster state may advance before BSC resets the physical generations. A different synchronized
                // source can then accept a write while our assigned source is suspended and genuinely lacks it.
                auto check = std::make_shared<TAbsenceCheck>();
                check->Ids.assign(queue.begin(), it);
                check->Observations.resize(numBlobs);
                NBridge::ForEachGroupPile(Info->Group->GetBridgeGroupState(), [&](TBridgePileId, const auto& pile) {
                    if (pile.GetStage() == NKikimrBridge::TGroupState::SYNCED) {
                        ++check->ResponsesPending;
                        IssueQuery(TGroupId::FromValue(pile.GetGroupId()),
                            NActors::MakeEventUnique<TEvBlobStorage::TEvGet>(TEvBlobStorage::CloneEventPolicy, *ev),
                            TQueryPayload{.AbsenceCheck = check});
                    }
                });
                Y_ABORT_UNLESS(check->ResponsesPending);
            } else {
                IssueQuery(true, std::move(ev));
            }

            queue.erase(queue.begin(), it);
        }
    }

    void TSyncerActor::CheckIfDone() {
        ProcessRestoreQueue();

        if (Finished && ScansBlobs() && !UnverifiedTargetBlobs && !SyncerDataStats->ScanFinished.load(std::memory_order_relaxed)) {
            SyncerDataStats->ScanFinished = true;
        }
        if (Finished && !QueriesInFlight) {
            Y_VERIFY_S(Payloads.empty() && RestoreQueue.empty() && AbsenceQueue.empty(), " Payloads.size# "
                << Payloads.size() << " RestoreQueue.size# " << RestoreQueue.size()
                << " AbsenceQueue.size# " << AbsenceQueue.size());
            if (Errors) {
                Terminate("errors encountered during sync");
            } else if (Step == 1 && (Reconcile || Stage == NKikimrBridge::TGroupState::WRITE_KEEP_BARRIER_DONOTKEEP)) {
                BeginNextStep();
            } else if (Reconcile && Step == 2 && !PendingBarriers.empty()) {
                // the part keeps everything the source does now, and its blobs may be collected the same way
                ++Step;
                for (auto& ev : std::exchange(PendingBarriers, {})) {
                    IssueQuery(true, std::move(ev));
                }
            } else {
                // sync stage finished successfully for this group
                Terminate(std::nullopt);
            }
        }
    }

    template<typename T, typename TCallback, typename TKey>
    bool TSyncerActor::DoMergeEntities(std::deque<T>& source, std::deque<T>& target, bool sourceFinished, bool targetFinished,
            TCallback&& merge, std::optional<TKey>& lastMerged) {
        while ((!source.empty() || sourceFinished) && (!target.empty() || targetFinished)) {
            auto *sourceItem = source.empty() ? nullptr : &source.front();
            auto *targetItem = target.empty() ? nullptr : &target.front();
            if (!sourceItem && !targetItem) { // both queues have exhausted
                Y_ABORT_UNLESS(sourceFinished && targetFinished);
                return true;
            }
            const TKey& key = sourceItem && (!targetItem || targetItem->GetKey() < sourceItem->GetKey())
                ? sourceItem->GetKey()
                : targetItem->GetKey();
            if (sourceItem && targetItem) {
                if (sourceItem->GetKey() < targetItem->GetKey()) {
                    sourceItem = nullptr;
                } else if (targetItem->GetKey() < sourceItem->GetKey()) {
                    targetItem = nullptr;
                }
            }
            Y_ABORT_UNLESS(!lastMerged || key < lastMerged);
            Y_DEBUG_ABORT_UNLESS(!sourceItem || sourceItem->GetKey() == key);
            Y_DEBUG_ABORT_UNLESS(!targetItem || targetItem->GetKey() == key);
            lastMerged.emplace(key);
            merge(sourceItem, targetItem, key);
            ++SyncerDataStats->ScannedItems;
            if (sourceItem) {
                source.pop_front();
            }
            if (targetItem) {
                target.pop_front();
            }
        }

        return false;
    }

    void TSyncerActor::IssueQuery(bool toTargetGroup, std::unique_ptr<IEventBase> ev, TQueryPayload payload,
            ui64 quoterBytes) {
        IssueQuery(toTargetGroup ? TargetGroupId : SourceGroupId, std::move(ev), std::move(payload), quoterBytes);
    }

    void TSyncerActor::IssueQuery(TGroupId groupId, std::unique_ptr<IEventBase> ev, TQueryPayload payload,
            ui64 quoterBytes) {
        const auto *pile = NBridge::FindGroupPileByGroupId(Info->Group->GetBridgeGroupState(), groupId);
        Y_ABORT_UNLESS(pile);
        switch (ev->Type()) {
#define MSG(TYPE) \
            case TEvBlobStorage::TYPE: { \
                auto& msg = static_cast<TEvBlobStorage::T##TYPE&>(*ev); \
                YDB_LOG_DEBUG("Process message", \
                    {"type", #TYPE}, \
                    {"marker", "BRSS07"}, \
                    {"logId", LogId}, \
                    {"groupId", groupId}, \
                    {"msg", msg}, \
                    {"queriesInFlight", QueriesInFlight}, \
                    {"pendingQueriesSize", PendingQueries.size()}, \
                    {"pendingPutsSize", PendingPuts.size()}, \
                    {"maxQueriesInFlight", MaxQueriesInFlight}, \
                    {"payloadsSize", Payloads.size()}); \
                msg.ForceGroupGeneration.emplace(pile->GetGroupGeneration()); \
                break; \
            }

            MSG(EvAssimilate)
            MSG(EvBlock)
            MSG(EvCollectGarbage)
            MSG(EvPut)
            MSG(EvGet)

            default:
                Y_ABORT();
#undef MSG
        }

        const ui64 cookie = NextCookie++;
        const auto [it, inserted] = Payloads.emplace(cookie, std::move(payload));
        Y_ABORT_UNLESS(inserted);

        auto& queue = ev->Type() == TEvBlobStorage::EvPut ? PendingPuts : PendingQueries;
        std::unique_ptr<IEventHandle> handle(CreateEventForBSProxy(SelfId(), groupId, ev.release(), cookie));

        if (QueriesInFlight < MaxQueriesInFlight) {
            SendQuery(std::move(handle), quoterBytes);
            ++QueriesInFlight;
        } else {
            queue.emplace_back(std::move(handle), quoterBytes);
        }
    }

    void TSyncerActor::SendQuery(std::unique_ptr<IEventHandle> handle, ui64 quoterBytes) {
        if (SyncRateQuoter && quoterBytes) {
            QuotaQueue.emplace_back(std::move(handle), quoterBytes);
            ProcessQuotaQueue();
        } else {
            DispatchQuery(std::move(handle));
        }
    }

    void TSyncerActor::DispatchQuery(std::unique_ptr<IEventHandle> handle) {
        TVector<TLogoBlobID> kept;
        if (handle->GetTypeRewrite() == TEvBlobStorage::EvPut) {
            const auto& put = *handle->Get<TEvBlobStorage::TEvPut>();
            if (put.IssueKeepFlag) {
                kept.push_back(put.Id);
            }
        } else if (handle->GetTypeRewrite() == TEvBlobStorage::EvCollectGarbage) {
            const auto& gc = *handle->Get<TEvBlobStorage::TEvCollectGarbage>();
            if (gc.Keep) {
                kept = *gc.Keep;
            }
        } else if (handle->GetTypeRewrite() == TEvBlobStorage::EvAssimilate) {
            Payloads.at(handle->Cookie).ScanStarted = TActivationContext::Monotonic();
        }
        if (!kept.empty()) {
            const auto& state = Info->Group->GetBridgeGroupState();
            handle->Sender = Register(NBridge::CreateKeepCheckActor(SelfId(), {*NBridge::FindGroupPileByGroupId(state, SourceGroupId)},
                *NBridge::FindGroupPileByGroupId(state, TargetGroupId), std::move(kept), /*waitForCheck=*/true));
        }
        TActivationContext::Send(handle.release());
    }

    void TSyncerActor::ProcessQuotaQueue() {
        // The quota is taken for one query at a time, as it can't be returned: a syncer getting restarted would leave the
        // quota of queries it hasn't sent to the next one, and all queries but one get charged at the current rate. Queries
        // keep their in-flight slots here, and a stopped syncer doesn't send them.
        while (!WaitingForQuota && !QuotaQueue.empty()) {
            auto& [handle, quoterBytes] = QuotaQueue.front();
            const TMonotonic now = TActivationContext::Monotonic();
            const TDuration timeout = SyncRateQuoter->Take(now, quoterBytes);
            if (timeout != TDuration::Zero()) {
                WaitingForQuota = true;
                QuotaWaitStarted = now;
                Schedule(timeout, NActors::NewEvent<TEvents::TEvWakeup>());
            } else {
                DispatchQuery(std::move(handle));
                QuotaQueue.pop_front();
            }
        }
    }

    void TSyncerActor::FinishQuotaWait() {
        WaitingForQuota = false;
        *QuotaWaitMicrosec += (TActivationContext::Monotonic() - QuotaWaitStarted).MicroSeconds();
    }

    void TSyncerActor::Handle(TEvents::TEvWakeup::TPtr) {
        Y_ABORT_UNLESS(WaitingForQuota && !QuotaQueue.empty());
        FinishQuotaWait();
        auto& [handle, quoterBytes] = QuotaQueue.front();
        DispatchQuery(std::move(handle));
        QuotaQueue.pop_front();
        ProcessQuotaQueue();
    }

    void TSyncerActor::Handle(TEvBlobStorage::TEvBlockResult::TPtr ev) {
        auto& msg = *ev->Get();
        YDB_LOG_DEBUG("TEvBlockResult",
            {"marker", "BRSS09"},
            {"logId", LogId},
            {"msg", msg});
        const NKikimrProto::EReplyStatus status = msg.Status;
        const bool success = status == NKikimrProto::OK;
        OnQueryFinished(ev->Cookie, success);
        CheckIfDone();
    }

    void TSyncerActor::Handle(TEvBlobStorage::TEvCollectGarbageResult::TPtr ev) {
        auto& msg = *ev->Get();
        YDB_LOG_DEBUG("TEvCollectGarbageResult",
            {"marker", "BRSS10"},
            {"logId", LogId},
            {"msg", msg});
        const NKikimrProto::EReplyStatus status = msg.Status;
        const bool success = status == NKikimrProto::OK;
        OnQueryFinished(ev->Cookie, success);
        CheckIfDone();
    }

    void TSyncerActor::Handle(TEvBlobStorage::TEvPutResult::TPtr ev) {
        auto& msg = *ev->Get();
        YDB_LOG_DEBUG("TEvPutResult",
            {"marker", "BRSS11"},
            {"logId", LogId},
            {"msg", msg});
        const NKikimrProto::EReplyStatus status = msg.Status;
        const bool success = status == NKikimrProto::OK;
        OnQueryFinished(ev->Cookie, success);
        if (success) {
            *PayloadBytesWritten += msg.Id.BlobSize();
            SyncerDataStats->BytesDone += msg.Id.BlobSize();
            ++SyncerDataStats->BlobsDone;
            CountCopied(msg.Id);
        } else {
            SyncerDataStats->BytesError += msg.Id.BlobSize();
            ++SyncerDataStats->BlobsError;
        }
        CheckIfDone();
    }

    void TSyncerActor::Handle(TEvBlobStorage::TEvGetResult::TPtr ev) {
        auto& msg = *ev->Get();
        std::optional<TString> errorReason;

        if (msg.Status != NKikimrProto::OK) {
            errorReason = TStringBuilder() << "TEvGet failed Status# " << msg.Status
                << " ErrorReason# " << msg.ErrorReason;
        } else if (const auto& absenceCheck = Payloads.at(ev->Cookie).AbsenceCheck) {
            auto& check = *absenceCheck;
            Y_ABORT_UNLESS(msg.ResponseSz == check.Ids.size());
            for (size_t i = 0; i < msg.ResponseSz; ++i) {
                const auto& r = msg.Responses[i];
                Y_ABORT_UNLESS(r.Id == check.Ids[i]);
                if (r.Status == NKikimrProto::NODATA || (r.Status == NKikimrProto::OK && r.DoNotKeep)) {
                    check.Observations[i] |= 1;
                } else if (r.Status == NKikimrProto::OK) {
                    check.Observations[i] |= 2;
                } else {
                    errorReason = TStringBuilder() << "source absence check failed Status# " << r.Status;
                }
            }
        } else if (msg.GroupId == SourceGroupId.GetRawId()) { // it was a data query for copying
            for (size_t i = 0; i < msg.ResponseSz; ++i) {
                const auto sourceFlags = TakeSourceBlobFlags(msg.Responses[i].Id);
                if (auto& r = msg.Responses[i]; r.Status == NKikimrProto::OK) {
                    // rewrite this blob with keep flag, if set; DataKind is deliberately left at
                    // USER -- it is a per-request admission hint that is never stored with the blob,
                    // so the original kind cannot be recovered here, and a lagging pile should not
                    // spend the system reserve on catching up
                    IssueQuery(true, NActors::MakeEventUnique<TEvBlobStorage::TEvPut>(TEvBlobStorage::TEvPut::TParameters{
                        .BlobId = r.Id,
                        .Buffer = TRope(TRcBuf(r.Buffer)),
                        .Deadline = TInstant::Max(),
                        .HandleClass = NKikimrBlobStorage::AsyncBlob,
                        .Tactic = TEvBlobStorage::TEvPut::TacticDefault,
                        .WriteSource = TWriteSource::SyncerMergePut,
                        .IssueKeepFlag = (r.Keep || sourceFlags.Keep) && !(r.DoNotKeep || sourceFlags.DoNotKeep),
                        .IgnoreBlock = true,
                    }));
                } else if (r.Status == NKikimrProto::NODATA) {
                    // this blob may have vanished, it's okay if we couldn't have read it; there was no matching target item
                    // so we don't need to issue any keep flags
                    SyncerDataStats->BytesDone += r.Id.BlobSize();
                    ++SyncerDataStats->BlobsDone;
                    CountCopied(r.Id);
                } else if (r.Status == NKikimrProto::ERROR) { // an error occured when reading this exact blob
                    SyncerDataStats->BytesError += r.Id.BlobSize();
                    ++SyncerDataStats->BlobsError;
                    errorReason = "TEvGet from source group failed with ERROR";
                } else {
                    Y_DEBUG_ABORT();
                    errorReason = TStringBuilder() << "TEvGet from source group failed with " << r.Status;
                }
            }
        } else if (msg.GroupId == TargetGroupId.GetRawId()) { // it was an index query for checking target blob
            std::unique_ptr<TVector<TLogoBlobID>> keep;
            for (size_t i = 0; i < msg.ResponseSz; ++i) {
                const auto& r = msg.Responses[i];
                const bool counted = CountedToCopy.erase(r.Id);
                if (!counted && (r.Status == NKikimrProto::OK || r.Status == NKikimrProto::NODATA)) {
                    Y_DEBUG_ABORT_UNLESS(UnverifiedTargetBlobs);
                    --UnverifiedTargetBlobs;
                }
                if (r.Status == NKikimrProto::OK) {
                    // blob exists and okay; its redundancy has been restored; its keep flag was synced earlier, unless
                    // the blob has been written since then without it, as the bridge proxy restoring it may do
                    const auto sourceFlags = TakeSourceBlobFlags(r.Id);
                    if (sourceFlags.Keep && !sourceFlags.DoNotKeep && r.DoNotKeep) {
                        // Do not accept a previous failed repair just because its data is still readable.
                        errorReason = "target released a blob kept by the source";
                        SyncerDataStats->BytesError += r.Id.BlobSize();
                        ++SyncerDataStats->BlobsError;
                        continue;
                    }
                    if (counted) {
                        CountCopied(r.Id); // it has been written since the scan
                    }
                    if (sourceFlags.Keep && !sourceFlags.DoNotKeep && !r.Keep && !r.DoNotKeep) {
                        if (!keep) {
                            keep = std::make_unique<TVector<TLogoBlobID>>();
                        }
                        keep->push_back(r.Id);
                    }
                    SyncerDataStats->BytesDone += r.Id.BlobSize();
                    ++SyncerDataStats->BlobsDone;
                } else if (r.Status == NKikimrProto::NODATA) {
                    // we have to query this blob and do full rewrite -- there was no data for it
                    if (!counted) {
                        CountToCopy(r.Id); // the target has a record of the blob, but its data can't be read
                    }
                    // the rate limits traffic between piles, and the read brings about one copy of the blob data across
                    IssueQuery(false, NActors::MakeEventUnique<TEvBlobStorage::TEvGet>(r.Id, 0, 0, TInstant::Max(),
                        NKikimrBlobStorage::AsyncRead), {}, r.Id.BlobSize());
                } else if (r.Status == NKikimrProto::ERROR) {
                    SourceBlobFlags.erase(r.Id);
                    SyncerDataStats->BytesError += r.Id.BlobSize();
                    ++SyncerDataStats->BlobsError;
                    errorReason = "TEvGet from target group failed with ERROR";
                } else {
                    Y_DEBUG_ABORT();
                    errorReason = TStringBuilder() << "TEvGet from target group failed with " << r.Status;
                }
            }
            if (keep) {
                const ui64 tabletId = keep->front().TabletID(); // the index query is made for blobs of a single tablet
                IssueQuery(true, NActors::MakeEventUnique<TEvBlobStorage::TEvCollectGarbage>(tabletId, Max<ui32>(), 0u, 0u,
                    false, 0u, 0u, keep.release(), nullptr, TInstant::Max(), true, TWriteSource::SyncerMergeGC, false,
                    true));
            }
        } else {
            Y_DEBUG_ABORT();
            errorReason = "TEvGetResult from unexpected group";
        }
        YDB_LOG(errorReason ? PRI_NOTICE : PRI_DEBUG, "TEvGetResult",
            {"marker", "BRSS08"},
            {"logId", LogId},
            {"msg", msg},
            {"errorReason", errorReason});
        OnQueryFinished(ev->Cookie, !errorReason);
        CheckIfDone();
    }

    TSyncerActor::TSourceBlobFlags TSyncerActor::TakeSourceBlobFlags(const TLogoBlobID& id) {
        if (const auto it = SourceBlobFlags.find(id); it != SourceBlobFlags.end()) {
            const auto flags = it->second;
            SourceBlobFlags.erase(it);
            return flags;
        }
        return {};
    }

    TSyncerActor::TQueryPayload TSyncerActor::OnQueryFinished(ui64 cookie, bool success) {
        const auto it = Payloads.find(cookie);
        Y_ABORT_UNLESS(it != Payloads.end());
        TQueryPayload res = std::move(it->second);
        Payloads.erase(it);

        Errors |= !success;

        if (const auto& check = res.AbsenceCheck) {
            check->Failed |= !success;
            if (!--check->ResponsesPending && !check->Failed) {
                auto doNotKeep = std::make_unique<TVector<TLogoBlobID>>();
                for (size_t i = 0; i < check->Ids.size(); ++i) {
                    if (check->Observations[i] == 1) {
                        doNotKeep->push_back(check->Ids[i]);
                    } else if (check->Observations[i] == 3) {
                        // Keeping the blob but completing the stage would let a stale source omit it in DATA too.
                        Errors = true;
                    }
                }
                if (!doNotKeep->empty()) {
                    const ui64 tabletId = doNotKeep->front().TabletID();
                    IssueQuery(true, NActors::MakeEventUnique<TEvBlobStorage::TEvCollectGarbage>(tabletId, Max<ui32>(), 0u, 0u,
                        false, 0u, 0u, nullptr, doNotKeep.release(), TInstant::Max(), true, TWriteSource::SyncerMergeGC,
                        false, true));
                }
            }
        }

        auto& queue = PendingPuts.empty() ? PendingQueries : PendingPuts;
        if (queue.empty()) {
            --QueriesInFlight;
        } else {
            Y_ABORT_UNLESS(QueriesInFlight == MaxQueriesInFlight);
            auto& [handle, quoterBytes] = queue.front();
            SendQuery(std::move(handle), quoterBytes);
            queue.pop_front();
        }

        return res;
    }

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // Assimilator operation

    void TSyncerActor::ReadAhead() {
        for (const bool toTargetGroup : {false, true}) {
            const TAssimilateState& state = GroupAssimilateState[toTargetGroup];
            const size_t numItems = state.Blocks.size() + state.Barriers.size() + state.Blobs.size();
            if (!state.RequestInFlight && !state.BlobsFinished && numItems < MaxItemsToReadAhead) {
                IssueAssimilateRequest(toTargetGroup);
            }
        }
    }

    void TSyncerActor::IssueAssimilateRequest(bool toTargetGroup) {
        TAssimilateState& state = GroupAssimilateState[toTargetGroup];

        Y_ABORT_UNLESS(state.BlocksFinished >= state.BarriersFinished);
        Y_ABORT_UNLESS(state.BarriersFinished >= state.BlobsFinished);
        Y_ABORT_UNLESS(!state.BlobsFinished);

        YDB_LOG_DEBUG("Issuing assimilate request",
            {"marker", "BRSS02"},
            {"logId", LogId},
            {"toTargetGroup", toTargetGroup},
            {"skipBlocksUpTo", state.SkipBlocksUpTo ? ToString(*state.SkipBlocksUpTo) : "<none>"},
            {"skipBarriersUpTo", state.SkipBarriersUpTo
                ? TString(TStringBuilder() << '['
                    << std::get<0>(*state.SkipBarriersUpTo)
                    << ':' << (int)std::get<1>(*state.SkipBarriersUpTo)
                    << ']')
                : "<none>"},
            {"skipBlobsUpTo", state.SkipBlobsUpTo ? state.SkipBlobsUpTo->ToString() : "<none>"});

        // The size of a page is known only after it has come, so a page gets charged when the next one is requested. There
        // is one such request at a time, so this can't let much through. Reading ends with a result having no items, and it
        // is the only one left uncharged, unless the syncer gets stopped between pages.
        auto request = NActors::MakeEventUnique<TEvBlobStorage::TEvAssimilate>(
            state.SkipBlocksUpTo, state.SkipBarriersUpTo, state.SkipBlobsUpTo,
            /*ignoreDecommitState=*/ true, /*reverse=*/ true);
        request->IncludePartPlacement = toTargetGroup && ScansBlobs() && ChecksTargetData();
        request->ReduceInterpileTraffic = !toTargetGroup;
        IssueQuery(toTargetGroup, std::move(request),
            TQueryPayload{
                .ToTargetGroup = toTargetGroup,
            }, std::exchange(state.UnchargedReplyBytes, 0));

        Y_ABORT_UNLESS(!state.RequestInFlight);
        state.RequestInFlight = true;
    }

    void TSyncerActor::Handle(TEvBlobStorage::TEvAssimilateResult::TPtr ev) {
        auto& msg = *ev->Get();

        if (msg.Status != NKikimrProto::OK) {
            return Terminate(TStringBuilder() << "TEvAssimilate failed: " << ev->Get()->ErrorReason);
        }

        TQueryPayload payload = OnQueryFinished(ev->Cookie, true);
        TAssimilateState& state = GroupAssimilateState[payload.ToTargetGroup];

        const TDuration scanTime = TActivationContext::Monotonic() - payload.ScanStarted;
        const auto& counters = ScanCounters[payload.ToTargetGroup];
        ++*counters.Pages;
        *counters.Items += msg.Blocks.size() + msg.Barriers.size() + msg.Blobs.size();
        *counters.ReplyBytes += msg.ReplyBytes;
        *counters.Microsec += scanTime.MicroSeconds();

        YDB_LOG_DEBUG("Got assimilate result",
            {"marker", "BRSS14"},
            {"logId", LogId},
            {"status", msg.Status},
            {"blocksSize", msg.Blocks.size()},
            {"barriersSize", msg.Barriers.size()},
            {"blobsSize", msg.Blobs.size()},
            {"replyBytes", msg.ReplyBytes},
            {"scanTime", scanTime},
            {"toTargetGroup", payload.ToTargetGroup});

        Y_ABORT_UNLESS(state.RequestInFlight);
        state.RequestInFlight = false;
        if (!payload.ToTargetGroup) { // the target group is in the pile of this syncer, so this traffic stays within the pile
            state.UnchargedReplyBytes = msg.ReplyBytes;
        }

#define CHECK(PREV_FINISHED, WHAT, NO_NEXT, KEY) \
        if (bool& finished = state.WHAT##Finished; PREV_FINISHED && !finished) { \
            if (msg.WHAT.empty() || !(NO_NEXT)) { \
                finished = true; \
                state.Skip##WHAT##UpTo.emplace(); \
            } else { \
                state.Skip##WHAT##UpTo.emplace(msg.WHAT.back().KEY); \
            } \
        } else { \
            Y_ABORT_UNLESS(msg.WHAT.empty()); \
        } \
        if (state.WHAT.empty()) { \
            state.WHAT = std::move(msg.WHAT); \
        } else { \
            state.WHAT.insert(state.WHAT.end(), msg.WHAT.begin(), msg.WHAT.end()); \
        }

        //    PREV_FINISHED           WHAT      NO_NEXT                                    KEY
        CHECK(true,                   Blocks,   msg.Barriers.empty() && msg.Blobs.empty(), TabletId)
        CHECK(state.BlocksFinished,   Barriers, msg.Blobs.empty(),                         GetKey())
        CHECK(state.BarriersFinished, Blobs,    true,                                      Id      )
#undef CHECK

        DoMergeLoop();
    }

    void TSyncerActor::Handle(TEvents::TEvUndelivered::TPtr ev) {
        // the group has gone (e.g. it was deleted while being synced), so this syncer is useless now
        YDB_LOG_DEBUG("TEvUndelivered",
            {"marker", "BRSS16"},
            {"logId", LogId},
            {"sourceType", ev->Get()->SourceType},
            {"reason", ev->Get()->Reason});
        Terminate(TStringBuilder() << "request undelivered SourceType# " << ev->Get()->SourceType);
    }

    STRICT_STFUNC(TSyncerActor::StateFunc,
        hFunc(TEvBlobStorage::TEvControllerConfigResponse, Handle)
        hFunc(TEvBlobStorage::TEvAssimilateResult, Handle)
        hFunc(TEvBlobStorage::TEvBlockResult, Handle)
        hFunc(TEvBlobStorage::TEvCollectGarbageResult, Handle)
        hFunc(TEvBlobStorage::TEvPutResult, Handle)
        hFunc(TEvBlobStorage::TEvGetResult, Handle)
        hFunc(NStorage::TEvNodeConfigInvokeOnRootResult, Handle)
        hFunc(TEvents::TEvUndelivered, Handle)
        hFunc(TEvents::TEvWakeup, Handle)
        cFunc(TEvents::TSystem::Poison, PassAway)
    )

    IActor *CreateSyncerActor(TIntrusivePtr<TBlobStorageGroupInfo> info, TGroupId sourceGroupId, TGroupId targetGroupId,
            std::shared_ptr<TSyncerDataStats> syncerDataStats, TReplQuoter::TPtr syncRateQuoter, bool reconcile,
            bool thorough) {
        return new TSyncerActor(std::move(info), sourceGroupId, targetGroupId, std::move(syncerDataStats),
            std::move(syncRateQuoter), reconcile, thorough);
    }

} // NKikimr::NGroupSyncer
