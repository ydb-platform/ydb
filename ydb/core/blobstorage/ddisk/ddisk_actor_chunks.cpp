#include "ddisk_actor.h"
#include "direct_io_op.h"
#include <ydb/library/actors/async/async.h>
#include <ydb/library/actors/async/wait_for_event.h>

#include <algorithm>
#include <util/generic/scope.h>
#include <ydb/core/protos/blobstorage_ddisk_internal.pb.h>
#include <ydb/library/actors/core/interconnect.h>

#define YDB_LOG_THIS_FILE_COMPONENT BS_DDISK

namespace NKikimr::NDDisk {

    void TDDiskActor::SubmitIntegrityWork(TIntegrityManager::TWork work) {
        TDataRequestGuard guard(*this);
        const bool allocationsChanged = !work.ReturnedChunks.empty() || !work.Allocations.empty();
        for (auto chunk : work.ReturnedChunks) {
            ChunkManager.ReturnChunk(chunk);
        }
        for (auto token : work.Allocations) {
            if (Stopping || IsBroken()) {
                SubmitIntegrityWork(IntegrityManager->CompleteAllocation(token, 0));
            } else {
                ChunkManager.Enqueue(TChunkForIntegrity{token});
            }
        }
        for (auto& write : work.Writes) {
            SubmitIntegrityWrite(std::move(write));
        }
        IntegrityManager->NotifyCompleted();
        if (allocationsChanged && !Stopping) {
            HandleChunkReserved();
        }
    }

    void TDDiskActor::SubmitIntegrityWrite(TIntegrityManager::TWriteSubmission write) {
        TDataRequestGuard requestGuard(*this);
        auto batch = AllocateBatchedIOAwaiter();
        bool ok = false;
        if (!Stopping && !IsBroken()) {
            batch->Add(PrepareCriticalWrite(write.ChunkIdx, write.OffsetInBytes, std::move(write.Data)));
            co_await batch->Wait();
            ok = batch->DataResult.Status == NKikimrBlobStorage::NDDisk::TReplyStatus::OK;
            if (!ok && !Stopping) {
                EnterBroken(batch->DataResult.ErrorMessage);
            }
        }
        SubmitIntegrityWork(IntegrityManager->CompleteWrite(write.Id, ok && !IsBroken()));
        ReturnBatchedIOAwaiter(std::move(batch));
        if (!Stopping && !IsBroken()) {
            PrepareIntegrityReclamation();
        }
        requestGuard.Release();
        if (Stopping && !GetDirectIoInflight()) {
            FinishStopping();
        }
    }

    std::unique_ptr<TDDiskActor::TDDiskIoOp> TDDiskActor::PrepareCriticalWrite(TChunkIdx chunk, ui32 offset,
            TRcBuf data, std::optional<size_t> metadataIndex)
    {
        auto write = AllocateOp<TDDiskIoOp>();
        write->SetCritical();
        if (metadataIndex) {
            write->SetMetadataIndex(*metadataIndex);
        }
        write->PrepareWrite(TRope(std::move(data)), DiskFormat->Offset(chunk, 0, offset), chunk, offset);
        return write;
    }

    void TDDiskActor::CountIntegrityResult(const TIntegrityManager::TOperationResult& result) {
        if (result.Status == TIntegrityManager::EOperationStatus::Corrupted) {
            Counters.Checksums.IntegrityCorruption->Inc();
            if (result.LostWriteDetected) {
                Counters.Checksums.IntegrityLostWriteDetected->Inc();
            }
        }
    }

    bool TDDiskActor::IsChunkCommitted(ui64 tabletId, ui64 vChunkIndex) const {
        return !IsBroken() && !DataChunkAllocationsInFlight.contains({tabletId, vChunkIndex});
    }

    void TDDiskActor::IssueChunkAllocation(ui64 tabletId, ui64 vChunkIndex) {
        if (Stopping || Y_UNLIKELY(IsBroken())) {
            return;
        }
        Tablets.at(tabletId).ChunkRefs.at(vChunkIndex).AllocationPending = true;
        const ui64 token = NextDataAllocationToken++;
        Y_ABORT_UNLESS(DataChunkAllocationsInFlight.emplace(std::make_pair(tabletId, vChunkIndex),
            TDataChunkAllocationInFlight{.Token = token}).second);
        ChunkManager.Enqueue(TChunkForData{tabletId, vChunkIndex, token});
        HandleChunkReserved();
    }

    void TDDiskActor::Handle(TEvPrivate::TEvIssuePersistentBufferChunkAllocation::TPtr ev) {
        if (!CanHandleQuery(ev)) {
            return;
        }
        if (!IssuePersistentBufferChunkAllocationInflight) {
            IssuePersistentBufferChunkAllocationInflight = true;
            ChunkManager.Enqueue(TChunkForPersistentBuffer{});
            HandleChunkReserved();
        }
    }

    void TDDiskActor::Handle(TEvPrivate::TEvDeallocatePersistentBufferChunk::TPtr ev) {
        auto chunkIdx = ev->Get()->ChunkIdx;
        auto it = std::ranges::find(PersistentBufferChunks, chunkIdx, &TPersistentBufferChunk::ChunkIdx);
        Y_DEBUG_ABORT_UNLESS(it != PersistentBufferChunks.end());
        PersistentBufferChunks.erase(it);
        PersistentBufferWriteSequence = Max(PersistentBufferWriteSequence, ev->Get()->WriteSequence);
        auto ticket = std::make_shared<TLogTicket>();
        IssuePDiskLogRecord(TLogSignature::SignaturePersistentBufferChunkMap, 0,
            CreatePersistentBufferChunkMapSnapshot(), &PersistentBufferChunkMapSnapshotLsn,
            {chunkIdx}, ticket);
        if (co_await WaitForLog(ticket)) {
            Send(PersistentBufferActorId, NActors::NewEvent<TEvPrivate::TEvDeallocatePersistentBufferChunkResult>(chunkIdx));
            --*Counters.Chunks.ChunksOwned;
        }
    }

    void TDDiskActor::ReserveChunks(size_t count) {
        YDB_LOG_DEBUG("TDDiskActor::ReserveChunks requesting chunk reserve",
            {"marker", "BSDD28"},
            {"DDiskId", DDiskId},
            {"chunkReserveSize", ChunkManager.GetReservedChunkCount()},
            {"minChunksReserved", MinChunksReserved},
            {"formattingChunks", FormattingChunks.size()},
            {"requestCount", count});
        ChunkManager.BeginReservation();
        const ui64 cookie = NActors::AllocateWaitCookie();
        Y_ABORT_UNLESS(!ReservationCookie);
        ReservationCookie = cookie;
        auto request = NActors::MakeEventUnique<NPDisk::TEvChunkReserve>(PDiskParams->Owner,
            PDiskParams->OwnerRound, count);
        request->IsDDisk = true;
        Send(BaseInfo.PDiskActorID, request.release(), IEventHandle::FlagTrackDelivery, cookie);
    }

    void TDDiskActor::Handle(NPDisk::TEvChunkReserveResult::TPtr ev) {
        if (!ReservationCookie || *ReservationCookie != ev->Cookie) {
            return;
        }
        ReservationCookie.reset();
        ChunkManager.FinishReservation();
        const auto& msg = *ev->Get();
        YDB_LOG_DEBUG("TDDiskActor::ReserveChunks received reserve result",
            {"marker", "BSDD04"},
            {"DDiskId", DDiskId},
            {"msg", msg});
        if (Stopping) {
            if (msg.Status == NKikimrProto::OK) {
                for (TChunkIdx chunk : msg.ChunkIds) {
                    ChunkManager.ReturnChunk(chunk);
                }
                if (OwnDrainFinishing) {
                    ReleaseUncommittedChunks();
                }
            }
            TryCompleteStop();
            return;
        }
        if (!CheckPDiskReply(msg.Status, msg.ErrorReason, "ReserveChunks")) {
            return;
        }
        for (TChunkIdx chunk : msg.ChunkIds) {
            if (Config.EnableChecksums || IsBroken()) {
                ChunkManager.ReturnChunk(chunk);
            } else {
                Y_ABORT_UNLESS(FormattingChunks.insert(chunk).second);
                FormatChunk(chunk);
            }
        }
        HandleChunkReserved();
    }

    void TDDiskActor::ReleaseUncommittedChunks() {
        if (IsPersistentBufferActor || !PDiskParams || !LogReplayComplete) {
            return;
        }
        Y_ABORT_UNLESS(Stopping && !GetDirectIoInflight() && !DataRequestsInFlight);

        TVector<TChunkIdx> chunks = ChunkManager.ExtractReservations();
        for (const auto chunkIdx : FormattingChunks) {
            chunks.push_back(chunkIdx);
        }
        FormattingChunks.clear();
        chunks.insert(chunks.end(), PendingChunkRelease.begin(), PendingChunkRelease.end());
        PendingChunkRelease.clear();
        for (const auto& [_, allocation] : DataChunkAllocationsInFlight) {
            // A submitted commit can still succeed after this actor stops.
            if (allocation.ChunkIdx && !allocation.LogIssued) {
                chunks.push_back(allocation.ChunkIdx);
            }
        }
        if (IntegrityManager) {
            for (const TChunkIdx chunkIdx : IntegrityManager->GetIntegrityChunkIdxs()) {
                if (!IsIntegrityChunkCommitted(chunkIdx)) {
                    chunks.push_back(chunkIdx);
                }
            }
        }
        std::sort(chunks.begin(), chunks.end());
        chunks.erase(std::unique(chunks.begin(), chunks.end()), chunks.end());
        // PDisk validates the entire batch: repeating an already forgotten ID
        // would reject fresh reservations in the same request as well.
        std::erase_if(chunks, [this](TChunkIdx chunkIdx) {
            return !ShutdownChunkReleasesIssued.insert(chunkIdx).second;
        });
        if (!chunks.empty()) {
            YDB_LOG_NOTICE("DDisk releasing uncommitted reservations", {"DDiskId", DDiskId}, {"chunks", chunks});
            auto request = NActors::MakeEventUnique<NPDisk::TEvChunkForget>(
                PDiskParams->Owner, PDiskParams->OwnerRound, std::move(chunks));
            request->IsDDisk = true;
            Send(BaseInfo.PDiskActorID, request.release());
        }
    }

    void TDDiskActor::FormatChunk(TChunkIdx chunkIdx) {
        static constexpr ui32 FormatSliceSize = 16u << 20;
        Y_ABORT_UNLESS(!Config.EnableChecksums && DiskFormat->ChunkSize <= Max<ui32>());
        TDataRequestGuard requestGuard(*this);
        auto batch = AllocateBatchedIOAwaiter();
        ui32 offset = 0;
        while (offset < DiskFormat->ChunkSize && !Stopping && !IsBroken()) {
            const ui32 size = Min(FormatSliceSize, static_cast<ui32>(DiskFormat->ChunkSize) - offset);
            auto zero = TRcBuf::UninitializedPageAligned(size);
            memset(zero.GetDataMut(), 0, size);
            batch->Add(PrepareCriticalWrite(chunkIdx, offset, std::move(zero)));
            co_await batch->Wait();
            if (batch->DataResult.Status != NKikimrBlobStorage::NDDisk::TReplyStatus::OK) {
                if (!Stopping && !IsBroken()) {
                    EnterBroken(TStringBuilder() << "failed to zero-format newly reserved chunk " << chunkIdx
                        << " at offset " << offset << ": " << batch->DataResult.ErrorMessage);
                }
                break;
            }
            offset += size;
            batch->ClearForReuse();
        }
        FormattingChunks.erase(chunkIdx);
        if (Stopping || IsBroken() || offset != DiskFormat->ChunkSize) {
            PendingChunkRelease.insert(chunkIdx);
        } else {
            ChunkManager.ReturnChunk(chunkIdx);
            HandleChunkReserved();
        }
        ReturnBatchedIOAwaiter(std::move(batch));
        requestGuard.Release();
        if (Stopping && !GetDirectIoInflight()) {
            FinishStopping();
        }
    }

    void TDDiskActor::HandleChunkReserved() {
        if (Stopping) {
            return;
        }
        if (HandlingChunkReserved) {
            ChunkReservedAgain = true;
            return;
        }
        HandlingChunkReserved = true;
        Y_DEFER { HandlingChunkReserved = false; };
        Y_ABORT_UNLESS(!IsPersistentBufferActor);
        if (IsBroken()) {
            // Broken retains PB service but must never hand a physical chunk to a canceled
            // data/integrity request while manager Stop is draining its callbacks.
            ChunkManager.RetainPersistentBufferAllocations();
        }
        do {
            ChunkReservedAgain = false;
            while (auto allocation = ChunkManager.TakeAllocation()) {
                const auto& [chunkAllocate, chunkIdx] = *allocation;
                AllocateChunk(chunkAllocate, chunkIdx);
                // Chunk-map increments (data and integrity alike) need a snapshot starting point to
                // replay from.
                if (!std::holds_alternative<TChunkForPersistentBuffer>(chunkAllocate)
                        && ChunkMapSnapshotLsn == Max<ui64>()) {
                    IssuePDiskLogRecord(TLogSignature::SignatureDDiskChunkMap, 0, CreateChunkMapSnapshot(),
                        &ChunkMapSnapshotLsn);
                }
            }
            const size_t count = IsBroken()
                ? ChunkManager.GetRefillCount(ChunkManager.CountPendingPersistentBufferAllocations())
                : ChunkManager.GetRefillCount(MinChunksReserved, FormattingChunks.size());
            if (count) {
                ReserveChunks(count);
            }
        }
        while (ChunkReservedAgain && !Stopping);
    }

    void TDDiskActor::AllocateChunk(TChunkManager::TAllocation allocation, TChunkIdx chunkIdx) {
        if (const auto* data = std::get_if<TChunkForData>(&allocation)) {
            AllocateDataChunk(data->TabletId, data->VChunkIndex, data->Token, chunkIdx);
        } else if (const auto* integrity = std::get_if<TChunkForIntegrity>(&allocation)) {
            SubmitIntegrityWork(IntegrityManager->CompleteAllocation(integrity->Token, chunkIdx));
        } else {
            AllocatePersistentBufferChunk(chunkIdx);
        }
    }

    void TDDiskActor::AllocatePersistentBufferChunk(TChunkIdx chunkIdx) {
        Y_DEBUG_ABORT_UNLESS(std::ranges::find(PersistentBufferChunks, chunkIdx,
            &TPersistentBufferChunk::ChunkIdx) == PersistentBufferChunks.end());
        // Every data header that an earlier use left in the chunk precedes the last chunk release, and
        // every new one gets a greater sequence.
        PersistentBufferChunks.push_back({
            .ChunkIdx = chunkIdx,
            .IgnoreHeadersThroughSequence = PersistentBufferWriteSequence,
        });
        auto ticket = std::make_shared<TLogTicket>();
        IssuePDiskLogRecord(TLogSignature::SignaturePersistentBufferChunkMap,
            chunkIdx, CreatePersistentBufferChunkMapSnapshot(), &PersistentBufferChunkMapSnapshotLsn,
            {}, ticket);
        if (co_await WaitForLog(ticket)) {
            IssuePersistentBufferChunkAllocationInflight = false;
            Send(PersistentBufferActorId, NActors::NewEvent<TEvPrivate::TEvHandlePersistentBufferEventForChunk>(chunkIdx));
            ++*Counters.Chunks.ChunksOwned;
        }
    }

    void TDDiskActor::AllocateDataChunk(ui64 tabletId, ui64 vChunkIndex, ui64 token, TChunkIdx chunkIdx) {
        const auto key = std::make_pair(tabletId, vChunkIndex);
        auto current = [&] {
            const auto it = DataChunkAllocationsInFlight.find(key);
            return it != DataChunkAllocationsInFlight.end() && it->second.Token == token
                && !Stopping && !IsBroken();
        };
        if (!current()) {
            ChunkManager.ReturnChunk(chunkIdx);
            co_return;
        }
        DataChunkAllocationsInFlight.at(key).ChunkIdx = chunkIdx;
        TDataRequestGuard requestGuard(*this);
        {
            auto& chunk = Tablets.at(tabletId).ChunkRefs.at(vChunkIndex);
            ++chunk.ChunkRefPins;
            Y_DEFER { --chunk.ChunkRefPins; };
            std::optional<TIntegrityManager::TExtent> extent;
            do {
                if (Config.EnableChecksums) {
                    auto started = IntegrityManager->StartExtent({tabletId, vChunkIndex}, chunkIdx);
                    extent.emplace(std::move(started.first));
                    SubmitIntegrityWork(std::move(started.second));
                    while (current() && !extent->GetPlacedResult()) {
                        auto waiter = extent->WaitChanged();
                        co_await NonCancellable(waiter);
                    }
                    if (!current() || !extent->GetPlacedResult().value_or(false)) {
                        break;
                    }
                }
                SetDataChunkMapping(tabletId, &chunk, chunkIdx);
                chunk.AllocationPending = false;
                chunk.AllocationReady.NotifyAll();
                if (extent) {
                    while (current() && !extent->GetReadyResult()) {
                        auto waiter = extent->WaitChanged();
                        co_await NonCancellable(waiter);
                    }
                    if (!current() || !extent->GetReadyResult().value_or(false)) {
                        break;
                    }
                }
                while (current() && WaitingGroupSnapshots) {
                    auto waiter = GroupSnapshotsSubmitted.Wait();
                    co_await NonCancellable(waiter);
                }
                if (current()) {
                    ++DataIncrementsInFlight;
                    if ((co_await WaitForLog(CommitDataChunk(tabletId, vChunkIndex, token))) && current()) {
                        CompleteDataChunkAllocation(tabletId, vChunkIndex, token);
                    }
                    if (!--DataIncrementsInFlight) {
                        DataIncrementsDrained.NotifyAll();
                    }
                }
            } while (false);
        }
        requestGuard.Release();
        if (Stopping && !GetDirectIoInflight()) {
            FinishStopping();
        }
    }

    bool TDDiskActor::IsIntegrityChunkCommitted(TChunkIdx chunkIdx) const {
        return std::any_of(CommittedIntegrityChunks.begin(), CommittedIntegrityChunks.end(),
            [chunkIdx](const auto& entry) { return entry.ChunkIdx == chunkIdx; });
    }

    TDDiskActor::TIntegrityReclamation TDDiskActor::PrepareIntegrityReclamation(bool wait) {
        if (Stopping) {
            return {false, {}};
        }
        if (!Config.EnableChecksums) {
            return {true, {}};
        }
        Y_ABORT_UNLESS(Config.EnableChecksums && IntegrityManager);
        if (Y_UNLIKELY(IsBroken())) {
            return {false, {}};
        }

        auto work = IntegrityManager->TakeReleasableIntegrityChunks();
        const auto releasableChunks = std::exchange(work.ReturnedChunks, {});
        SubmitIntegrityWork(std::move(work));

        TVector<TChunkIdx> chunksToDelete;
        for (const TChunkIdx chunkIdx : releasableChunks) {
            if (IsIntegrityChunkCommitted(chunkIdx)) {
                const size_t erased = std::erase_if(CommittedIntegrityChunks, [chunkIdx](const auto& entry) {
                    return entry.ChunkIdx == chunkIdx;
                });
                Y_ABORT_UNLESS(erased == 1);
                chunksToDelete.push_back(chunkIdx);
            } else {
                ChunkManager.ReturnChunk(chunkIdx);
            }
        }

        if (chunksToDelete.empty()) {
            return {true, {}};
        }

        *Counters.Chunks.ChunksOwned -= chunksToDelete.size();
        auto ticket = wait ? std::make_shared<TLogTicket>() : nullptr;
        if (ticket) {
            ticket->IsDDisk = true;
        }
        IssuePDiskLogRecord(TLogSignature::SignatureDDiskChunkMap, TChunkIdx(0), CreateChunkMapSnapshot(),
            &ChunkMapSnapshotLsn, std::move(chunksToDelete), ticket);
        return {true, std::move(ticket)};
    }

    std::shared_ptr<TDDiskActor::TLogTicket> TDDiskActor::CommitDataChunk(ui64 tabletId, ui64 vChunkIndex, ui64 token) {
        if (Stopping || Y_UNLIKELY(IsBroken())) {
            return {};
        }

        const auto it = DataChunkAllocationsInFlight.find({tabletId, vChunkIndex});
        if (it == DataChunkAllocationsInFlight.end() || it->second.Token != token) {
            return {};
        }
        auto& allocation = it->second;
        if (allocation.LogIssued) {
            return {};
        }

        allocation.LogIssued = true;
        const TChunkIdx chunkIdx = allocation.ChunkIdx;

        TVector<TChunkIdx> commitChunks;
        const TIntegrityManager::TMappingSnapshot::TIntegrityChunkEntry* integrityChunk = nullptr;
        TIntegrityManager::TMappingSnapshot::TIntegrityChunkEntry integrityEntry;
        const TIntegrityManager::TExtentRef* ref = nullptr;
        if (Config.EnableChecksums) {
            Y_ABORT_UNLESS(IntegrityManager);
            Y_ABORT_UNLESS(IntegrityManager->IsExtentReady({tabletId, vChunkIndex}));
            ref = IntegrityManager->FindExtentRef({tabletId, vChunkIndex});
            Y_ABORT_UNLESS(ref);
            if (!IsIntegrityChunkCommitted(ref->IntegrityChunkIdx)) {
                integrityEntry = {
                    .ChunkIdx = ref->IntegrityChunkIdx,
                    .Generation = IntegrityManager->GetIntegrityChunkGeneration(ref->IntegrityChunkIdx),
                };
                CommittedIntegrityChunks.push_back(integrityEntry);
                integrityChunk = &CommittedIntegrityChunks.back();
                commitChunks.push_back(ref->IntegrityChunkIdx);
            }
        }
        commitChunks.push_back(chunkIdx);
        allocation.NewlyCommittedChunks = commitChunks.size();

        auto ticket = std::make_shared<TLogTicket>();
        ticket->IsDDisk = true;
        IssuePDiskLogRecord(TLogSignature::SignatureDDiskChunkMap, std::move(commitChunks),
            CreateChunkMapIncrement(tabletId, vChunkIndex, chunkIdx, ref, integrityChunk),
            nullptr, {}, ticket);
        return ticket;
    }

    void TDDiskActor::CompleteDataChunkAllocation(ui64 tabletId, ui64 vChunkIndex, ui64 token) {
        if (Y_UNLIKELY(IsBroken())) {
            return;
        }

        const auto it = DataChunkAllocationsInFlight.find({tabletId, vChunkIndex});
        if (it == DataChunkAllocationsInFlight.end() || it->second.Token != token) {
            return;
        }
        auto allocation = std::move(it->second);
        DataChunkAllocationsInFlight.erase(it);

        TChunkRef& chunkRef = Tablets.at(tabletId).ChunkRefs.at(vChunkIndex);
        Y_ABORT_UNLESS(chunkRef.ChunkIdx == allocation.ChunkIdx);
        Y_ABORT_UNLESS(chunkRef.ChunkRefPins);

        Y_ABORT_UNLESS(allocation.LogIssued);
        *Counters.Chunks.ChunksOwned += allocation.NewlyCommittedChunks;

        chunkRef.CommitReady.NotifyAll();
        QueueSyncsForChunk(tabletId, vChunkIndex);
    }

    void TDDiskActor::Handle(NPDisk::TEvCutLog::TPtr ev) {
        auto& msg = *ev->Get();
        YDB_LOG_DEBUG("TDDiskActor::Handle(TEvCutLog)",
            {"marker", "BSDD06"},
            {"DDiskId", DDiskId},
            {"msg", msg});

        ++*Counters.RecoveryLog.CutLogMessages;

        // YardInit installs the CutLog recipient before chunk-map replay is complete. Until
        // ApplyMappingSnapshot runs, ChunkRefs may already contain restored data chunks while the
        // integrity manager is still empty, so a snapshot here would either abort or omit replayed
        // mappings. Coalesce early requests and process the strongest one after recovery.
        if (!LogReplayComplete) {
            DeferredCutLogFreeUpToLsn = Max(DeferredCutLogFreeUpToLsn.value_or(0), msg.FreeUpToLsn);
            return;
        }

        ProcessCutLog(msg.FreeUpToLsn);
    }

    void TDDiskActor::ProcessCutLog(ui64 freeUpToLsn) {
        Y_ABORT_UNLESS(LogReplayComplete);

        if (!IsBroken() && ChunkMapSnapshotLsn < freeUpToLsn) { // we have to rewrite snapshot
            IssuePDiskLogRecord(TLogSignature::SignatureDDiskChunkMap, 0, CreateChunkMapSnapshot(), &ChunkMapSnapshotLsn);
        }
        if (PersistentBufferChunkMapSnapshotLsn < freeUpToLsn) { // we have to rewrite snapshot
            IssuePDiskLogRecord(TLogSignature::SignaturePersistentBufferChunkMap, 0, CreatePersistentBufferChunkMapSnapshot(), &PersistentBufferChunkMapSnapshotLsn);
        }
    }

    NKikimrBlobStorage::NDDisk::NInternal::TPersistentBufferChunkMapLogRecord TDDiskActor::CreatePersistentBufferChunkMapSnapshot() {
        NKikimrBlobStorage::NDDisk::NInternal::TPersistentBufferChunkMapLogRecord record;
        for (const auto& chunk : PersistentBufferChunks) {
            record.AddChunkIdxs(chunk.ChunkIdx);
            if (chunk.IgnoreHeadersThroughSequence) {
                (*record.MutableIgnoreHeadersThroughSequence())[chunk.ChunkIdx] = chunk.IgnoreHeadersThroughSequence;
            }
        }
        record.SetUniqueId(PersistentBufferUniqueId);
        record.SetWriteSequenceAtLastChunkRelease(PersistentBufferWriteSequence);
        Y_ABORT_UNLESS(PersistentBufferUniqueId != 0);
        return record;
    }

    NKikimrBlobStorage::NDDisk::NInternal::TChunkMapLogRecord TDDiskActor::CreateChunkMapSnapshot() {
        NKikimrBlobStorage::NDDisk::NInternal::TChunkMapLogRecord record;
        record.SetChecksumsDisabled(!Config.EnableChecksums);
        auto *snapshot = record.MutableSnapshot();

        const auto fillExtentRef = [this](auto *item, ui64 tabletId, ui64 vChunkIndex) {
            Y_ABORT_UNLESS(Config.EnableChecksums && IntegrityManager);
            // Non-null for every chunk with a log record: the extent is Ready by the time its
            // increment is issued, and refs survive until the chunk is deleted.
            const auto *ref = IntegrityManager->FindExtentRef({tabletId, vChunkIndex});
            Y_ABORT_UNLESS(ref);
            auto *extentRef = item->MutableExtentRef();
            extentRef->SetIntegrityChunkIdx(ref->IntegrityChunkIdx);
            extentRef->SetExtentSlot(ref->ExtentSlot);
            extentRef->SetVChunkGeneration(ref->VChunkGeneration);
        };

        for (const auto& [tabletId, tablet] : Tablets) {
            const auto& chunks = tablet.ChunkRefs;
            if (chunks.empty()) {
                continue;
            }
            auto *tabletRecord = snapshot->AddTabletRecords();
            tabletRecord->SetTabletId(tabletId);

            for (const auto& [vChunkIndex, chunkRef] : chunks) {
                if (!chunkRef.ChunkIdx) {
                    continue;
                }
                if (const auto allocation = DataChunkAllocationsInFlight.find({tabletId, vChunkIndex});
                        allocation != DataChunkAllocationsInFlight.end() && !allocation->second.LogIssued) {
                    // This mapping has no preceding log record yet.
                    continue;
                }
                auto *item = tabletRecord->AddChunkRefs();
                item->SetVChunkIndex(vChunkIndex);
                item->SetChunkIdx(chunkRef.ChunkIdx);
                item->SetDirectBlockGroupIndex(chunkRef.DirectBlockGroupIndex);
                if (Config.EnableChecksums) {
                    fillExtentRef(item, tabletId, vChunkIndex);
                }
            }
        }

        if (Config.EnableChecksums) {
            for (const auto& entry : CommittedIntegrityChunks) {
                auto *chunk = snapshot->AddIntegrityChunks();
                chunk->SetChunkIdx(entry.ChunkIdx);
                chunk->SetGeneration(entry.Generation);
            }
            snapshot->SetGenerationCounter(IntegrityManager->GetGenerationCounter());
        }

        ++*Counters.RecoveryLog.NumChunkMapSnapshots;
        return record;
    }

    NKikimrBlobStorage::NDDisk::NInternal::TChunkMapLogRecord TDDiskActor::CreateChunkMapIncrement(ui64 tabletId,
            ui64 vChunkIndex, TChunkIdx chunkIdx, const TIntegrityManager::TExtentRef* extentRef,
            const TIntegrityManager::TMappingSnapshot::TIntegrityChunkEntry* integrityChunk) {
        NKikimrBlobStorage::NDDisk::NInternal::TChunkMapLogRecord record;
        record.SetChecksumsDisabled(!Config.EnableChecksums);
        auto *increment = record.MutableIncrement();
        if (integrityChunk) {
            auto *chunk = increment->MutableIntegrityChunk();
            chunk->SetChunkIdx(integrityChunk->ChunkIdx);
            chunk->SetGeneration(integrityChunk->Generation);
        }

        auto *data = increment->MutableDataChunk();
        data->SetTabletId(tabletId);
        data->SetVChunkIndex(vChunkIndex);
        data->SetChunkIdx(chunkIdx);
        data->SetDirectBlockGroupIndex(Tablets.at(tabletId).ChunkRefs.at(vChunkIndex).DirectBlockGroupIndex);

        if (extentRef) {
            auto *ref = data->MutableExtentRef();
            ref->SetIntegrityChunkIdx(extentRef->IntegrityChunkIdx);
            ref->SetExtentSlot(extentRef->ExtentSlot);
            ref->SetVChunkGeneration(extentRef->VChunkGeneration);
        }

        ++*Counters.RecoveryLog.NumChunkMapIncrements;
        return record;
    }

    using TStatus = NKikimrBlobStorage::NDDisk::TReplyStatus;

    void TDDiskActor::Handle(TEvDeleteDirectBlockGroupChunks::TPtr ev) {
        // A server context can resolve without a live connection. Only an original
        // client token can identify the exact session to retire on success.
        if (IsPersistentBufferActor || ev->Get()->Record.GetCredentials().HasInternal()) {
            SendReply(*ev, std::make_unique<TEvDeleteDirectBlockGroupChunksResult>(
                TStatus::INCORRECT_REQUEST, "group deletion requires a data DDisk connection token"));
            return;
        }
        TQueryCredentials creds;
        if (CheckQueryImpl<false>(*ev, nullptr, creds)) {
            DeleteChunks({EDeletionScope::DirectBlockGroup, creds, {ev->Sender, ev->InterconnectSession, ev->Cookie}});
        }
    }

    void TDDiskActor::Handle(TEvDeleteTabletChunks::TPtr ev) {
        TQueryCredentials creds;
        if (CheckQueryImpl<false>(*ev, nullptr, creds)) {
            DeleteChunks({EDeletionScope::Tablet, creds, {ev->Sender, ev->InterconnectSession, ev->Cookie}});
        }
    }

    bool TDDiskActor::DeletionBlocks(const TQueryCredentials& creds, std::optional<ui64> vChunkIndex) const {
        const auto it = ChunkDeletions.find(creds.TabletId);
        return it != ChunkDeletions.end() && it->second.Matches(creds.DirectBlockGroupIndex, vChunkIndex);
    }

    void TDDiskActor::ReplyChunkDeletion(
        const TChunkDeletion& deletion,
        TStatus::E status,
        const std::optional<TString>& reason)
    {
        const auto& creds = deletion.Creds;
        std::unique_ptr<IEventBase> reply;
        if (deletion.Scope == EDeletionScope::Tablet) {
            if (status == TStatus::OK) {
                DropTabletConnections(creds.TabletId, creds.Generation,
                    EConnectionTokenInvalidationReason::TabletChunksDeleted);
            }
            reply = std::make_unique<TEvDeleteTabletChunksResult>(status, reason);
        } else {
            if (status == TStatus::OK) {
                // A replacement session may have the same generation. Leave it and
                // any fence established by interconnect session loss intact.
                auto it = ConnectionIndexBySession.find(TConnectionKey{creds.TabletId, creds.DirectBlockGroupIndex});
                if (it != ConnectionIndexBySession.end() && Connections[it->second].Token == *creds.ConnectionToken) {
                    DeactivateConnection(it, EConnectionTokenInvalidationReason::GroupChunksDeleted);
                }
            }
            reply = std::make_unique<TEvDeleteDirectBlockGroupChunksResult>(status, reason);
        }
        SendReply(deletion.Reply.OriginalRequester, deletion.Reply.Cookie, deletion.Reply.InterconnectSession, std::move(reply));
    }

    void TDDiskActor::DeleteChunks(TChunkDeletion deletion) {
        const ui64 tabletId = deletion.Creds.TabletId;
        YDB_LOG_DEBUG("TDDiskActor::DeleteChunks",
            {"marker", "BSDD51"},
            {"DDiskId", DDiskId},
            {"tabletId", tabletId},
            {"wholeTablet", deletion.Scope == EDeletionScope::Tablet},
            {"directBlockGroupIndex", deletion.Creds.DirectBlockGroupIndex});

        if (ChunkDeletions.contains(tabletId)) {
            ReplyChunkDeletion(deletion, TStatus::BUSY, "chunk deletion is in flight");
            return;
        }

        TVector<TChunkIdx> chunksToDelete;
        const auto tablet = Tablets.find(tabletId);
        if (tablet != Tablets.end()) {
            for (const auto& [index, ref] : tablet->second.ChunkRefs) {
                if (!deletion.Matches(ref.DirectBlockGroupIndex)) {
                    continue;
                }
                // The owner is set even before reservation. A foreign read may
                // pin this same key, and an issued increment is still in flight.
                if (ref.AllocationPending || ref.ChunkRefPins || DataChunkAllocationsInFlight.contains({tabletId, index})
                        || (Config.EnableChecksums && IntegrityManager->HasInFlightOperations({tabletId, index}))) {
                    ReplyChunkDeletion(deletion, TStatus::BUSY, "chunk allocation or I/O is in flight");
                    return;
                }
                if (ref.ChunkIdx) {
                    deletion.VChunks.insert(index);
                    chunksToDelete.push_back(ref.ChunkIdx);
                }
            }
        }

        // A Sync can be waiting for its source before its destination even exists.
        for (const auto& [_, sync] : SyncsInFlight) {
            if (sync->Creds.TabletId == tabletId && deletion.Matches(sync->Creds.DirectBlockGroupIndex, sync->VChunkIndex)) {
                ReplyChunkDeletion(deletion, TStatus::BUSY, "sync is in flight");
                return;
            }
        }
        if (chunksToDelete.empty()) {
            if (deletion.Scope == EDeletionScope::Tablet && tablet != Tablets.end()) {
                tablet->second.ChunkRefs.clear();
                CountTabletChunks(tabletId, 0);
            }
            ReplyChunkDeletion(deletion, TStatus::OK);
            return;
        }

        // Install the guard before detaching any mapping. The retained keys also
        // protect against another group's first write until the final log commits.
        Y_ABORT_UNLESS(ChunkDeletions.emplace(tabletId, std::move(deletion)).second);
        CommitChunkDeletion(tabletId, std::move(chunksToDelete));
    }

    std::shared_ptr<TDDiskActor::TLogTicket> TDDiskActor::PendingPersistentBufferMap() {
        auto it = LogWaiters.find(PersistentBufferChunkMapSnapshotLsn);
        if (it == LogWaiters.end()) {
            return {};
        }
        // A cut-log snapshot normally has no waiter. Attach one only when
        // a deletion needs to use that starting point for FirstLsnToKeep.
        auto& ticket = it->second.Ticket;
        if (!ticket) {
            ticket = std::make_shared<TLogTicket>();
        }
        return ticket;
    }

    void TDDiskActor::CommitChunkDeletion(ui64 tabletId, TVector<TChunkIdx> chunksToDelete) {
        const bool scoped = ChunkDeletions.at(tabletId).Scope == EDeletionScope::DirectBlockGroup;
        enum class EPhase { Data, Integrity };
        for (auto phase : {EPhase::Data, EPhase::Integrity}) {
            // At RED, PDisk may accept a deletion after rejecting an allocation.
            // Both the surviving data mappings and the PB starting point used
            // for log retention must be confirmed. Recheck both after each wait.
            while (scoped) {
                if (auto pb = PendingPersistentBufferMap()) {
                    if (!(co_await WaitForLog(std::move(pb)))) {
                        co_return;
                    }
                } else if (DataIncrementsInFlight) {
                    ++WaitingGroupSnapshots;
                    auto waiter = DataIncrementsDrained.Wait();
                    co_await NonCancellable(waiter);
                    if (!--WaitingGroupSnapshots) {
                        // NotifyAll queues continuations. No new increment can run
                        // before we submit this snapshot or suspend on a PB map.
                        GroupSnapshotsSubmitted.NotifyAll();
                    }
                } else {
                    break;
                }
                if (Stopping || IsBroken()) {
                    co_return;
                }
            }

            std::shared_ptr<TLogTicket> ticket;
            if (phase == EPhase::Data) {
                auto& refs = Tablets.at(tabletId).ChunkRefs;
                for (ui64 index : ChunkDeletions.at(tabletId).VChunks) {
                    if (Config.EnableChecksums) {
                        IntegrityManager->PrepareChunkDeletion({tabletId, index});
                    }
                    refs.erase(index);
                }
                CountTabletChunks(tabletId, -static_cast<i64>(chunksToDelete.size()));
                *Counters.Chunks.ChunksOwned -= chunksToDelete.size();
                ticket = std::make_shared<TLogTicket>();
                ticket->IsDDisk = true;
                IssuePDiskLogRecord(TLogSignature::SignatureDDiskChunkMap, 0,
                    CreateChunkMapSnapshot(), &ChunkMapSnapshotLsn, std::move(chunksToDelete), ticket);
            } else {
                // Keep the integrity slots quarantined until the data snapshot is durable.
                for (ui64 index : ChunkDeletions.at(tabletId).VChunks) {
                    IntegrityManager->CommitChunkDeletion({tabletId, index});
                }
                IntegrityManager->NotifyCompleted();
                auto reclamation = PrepareIntegrityReclamation(true);
                if (!reclamation.Ok) {
                    co_return;
                }
                ticket = std::move(reclamation.Ticket);
            }
            if (ticket && !(co_await WaitForLog(ticket))) {
                co_return;
            }
            if (!Config.EnableChecksums) {
                break;
            }
        }
        // Broken/Stopping consumes the same entry and sends the terminal error.
        if (auto it = ChunkDeletions.find(tabletId); it != ChunkDeletions.end()) {
            ReplyChunkDeletion(it->second, TStatus::OK);
            ChunkDeletions.erase(it);
        }
    }

} // NKikimr::NDDisk
