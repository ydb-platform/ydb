#include "blobstorage_pdisk_impl.h"
#include "blobstorage_pdisk_completion_impl.h"
#include <util/random/fast.h>
#include <util/system/type_name.h>

#define YDB_LOG_THIS_FILE_COMPONENT BS_PDISK

namespace NKikimr::NPDisk {

    namespace {

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // TCompletionReadMetadata handles single slot read during metadata loading on a formatted device

        class TCompletionReadMetadata : public TCompletionAction {
            TPDisk* const PDisk;
            std::unique_ptr<TInitialReadMetadataResult> Req;
            TRcBuf Buffer;

        public:
            TCompletionReadMetadata(TPDisk *pdisk, size_t bytesToRead, std::unique_ptr<TInitialReadMetadataResult> req)
                : PDisk(pdisk)
                , Req(std::move(req))
                , Buffer(TRcBuf::UninitializedPageAligned(bytesToRead))
            {}

            void *GetBuffer() {
                return Buffer.GetDataMut();
            }

            bool CanHandleResult() const override { return true; }

            void Exec(TActorSystem *actorSystem) override {
                if (Result != EIoResult::Ok) {
                    Req->UnknownSequenceNumber = !Req->Header.has_value();
                    Req->ErrorReason = std::move(ErrorReason);
                    PDisk->InputRequest(Req.release());
                    return Release(actorSystem);
                }

                Req->ErrorReason = "unspecified error"; // we assume error

                TPDiskStreamCypher cypher(PDisk->Cfg->EnableFormatAndMetadataEncryption);
                cypher.SetKey(PDisk->Format.ChunkKey);

                // obtain the header and decrypt its encrypted part, then validate the hash
                TMetadataHeader *header = reinterpret_cast<TMetadataHeader*>(GetBuffer());
                header->Encrypt(cypher);
                const bool validHeader = header->CheckHash((ui64*)(void*)&PDisk->Format.ChunkKey);
                if (validHeader && header->RecordIndex + 1 == header->TotalRecords) {
                    Req->LastPartSequence = Max(Req->LastPartSequence, ui64(header->SequenceNumber));
                }
                if (Req->Header && (!validHeader || std::memcmp(&*Req->Header, header, sizeof(*header)) != 0)) {
                    if (validHeader && header->SequenceNumber > Req->Header->SequenceNumber) {
                        Req->Header = *header;
                    }
                    Req->UnknownSequenceNumber = true;
                    Req->ErrorReason = "metadata slot header changed between reads";
                } else if (validHeader) {
                    Req->Header = *header;
                    const ui64 total = sizeof(TMetadataHeader) + ui64(header->Length);
                    const auto& format = PDisk->Format;
                    const ui32 slotBytes = format.ChunkSize / (2 * format.SectorSize) * format.SectorSize;
                    if (total > slotBytes) {
                        Req->ErrorReason = "metadata length exceeds slot size";
                    } else if (total <= Buffer.size()) {
                        // already have all the buffer
                        header->EncryptData(cypher);
                        if (header->CheckDataHash()) {
                            Req->ErrorReason = {};
                            Req->Payload = TRcBuf(TRcBuf::Piece, reinterpret_cast<const char*>(header + 1), header->Length, Buffer);
                        } else {
                            Req->ErrorReason = "metadata slot header passes validation, data does not -- corrupt data on disk";
                        }
                    } else {
                        // have only the part of the buffer -- read more
                        const size_t bytesToRead = format.RoundUpToSectorSize(total);
                        Buffer = TRcBuf::UninitializedPageAligned(bytesToRead); // __header is not valid anymore__
                        const ui64 offset = PDisk->Format.Offset(Req->Key.ChunkIdx, Req->Key.OffsetInSectors);
                        auto buffer = GetBuffer();
                        auto reqId = Req->ReqId;
                        auto callback = [buffer, bytesToRead, offset, this, reqId](bool success, TActorSystem *actorSystem) {
                            if (success) {
                                PDisk->BlockDevice->PreadAsync(buffer, bytesToRead, offset, this, reqId, nullptr);
                            } else {
                                Release(actorSystem);
                            }
                        };
                        return PDisk->InputRequest(PDisk->ReqCreator.CreateFromArgs<TContinueReadMetadata>(callback));
                    }
                } else {
                    Req->ErrorReason = "header checksum does not pass validation";
                }

                PDisk->InputRequest(Req.release());
                Release(actorSystem);
            }

            void Release(TActorSystem * /*actorSystem*/) override {
                delete this;
            }
        };

        class TCompletionWriteMetadata : public TCompletionAction {
            TPDisk* const PDisk;
            const TActorId Sender;
            std::deque<std::tuple<NMeta::TSlotKey, TRcBuf>> WriteQueue;

        public:
            TCompletionWriteMetadata(TPDisk *pdisk, TActorId sender)
                : PDisk(pdisk)
                , Sender(sender)
            {}

            bool CanHandleResult() const override { return true; }

            void AddQuery(NMeta::TSlotKey key, TRcBuf&& buffer) {
                WriteQueue.emplace_back(key, std::move(buffer));
            }

            void IssueQuery(TActorSystem *actorSystem) {
                Y_VERIFY_S(!WriteQueue.empty(), PDisk->PCtx->PDiskLogPrefix);
                auto& [key, buffer] = WriteQueue.front();
                const ui64 writeOffset = PDisk->Format.Offset(key.ChunkIdx, key.OffsetInSectors);
                YDB_LOG_DEBUG_CTX(*actorSystem, "TCompletionWriteMetadata::IssueQuery",
                    {"marker", "BPD01"},
                    {"bufferSize", buffer.size()},
                    {"writeOffset", writeOffset},
                    {"chunkIdx", key.ChunkIdx},
                    {"offsetInSectors", key.OffsetInSectors});
                PDisk->BlockDevice->PwriteAsync(buffer.data(), buffer.size(), writeOffset, this, {}, nullptr);
            }

            void Exec(TActorSystem *actorSystem) override {
                YDB_LOG_DEBUG_CTX(*actorSystem, "TCompletionWriteMetadata::Exec",
                    {"marker", "BPD01"},
                    {"result", Result});
                Y_VERIFY_S(!WriteQueue.empty(), PDisk->PCtx->PDiskLogPrefix);
                WriteQueue.pop_front();
                if (Result != EIoResult::Ok) {
                    PDisk->InputRequest(PDisk->ReqCreator.CreateFromArgs<TWriteMetadataResult>(false, Sender));
                } else if (WriteQueue.empty()) {
                    PDisk->InputRequest(PDisk->ReqCreator.CreateFromArgs<TWriteMetadataResult>(true, Sender));
                } else {
                    return IssueQuery(actorSystem);
                }
                delete this;
            }

            void Release(TActorSystem *actorSystem) override {
                actorSystem->Send(Sender, NActors::NewEvent<TEvWriteMetadataResult>(EPDiskMetadataOutcome::ERROR, std::nullopt));
                delete this;
            }
        };

        class TCompletionReadUnformattedMetadata : public TCompletionAction {
            TPDisk* const PDisk;
            const TMetadataFormatSector Format;
            const bool WantEvent;
            TRcBuf Buffer;

        public:
            TCompletionReadUnformattedMetadata(TPDisk *pdisk, const TMetadataFormatSector& format, bool wantEvent)
                : PDisk(pdisk)
                , Format(format)
                , WantEvent(wantEvent)
            {}

            bool CanHandleResult() const override { return true; }

            void IssueQuery() {
                const size_t bytesToRead = Format.Length;
                Buffer = TRcBuf::UninitializedPageAligned(bytesToRead);
                PDisk->BlockDevice->PreadAsync(Buffer.GetDataMut(), Buffer.size(), Format.Offset, this, {}, nullptr);
            }

            void Exec(TActorSystem *actorSystem) override {
                std::unique_ptr<TInitialReadMetadataResult> req(
                    PDisk->ReqCreator.CreateFromArgs<TInitialReadMetadataResult>(NMeta::TSlotKey()));
                if (Result != EIoResult::Ok) {
                    req->ErrorReason = "read failed";
                } else if (Buffer.size() < sizeof(TMetadataHeader)) {
                    req->ErrorReason = "buffer is too small to hold TMetadataHeader";
                } else {
                    TPDiskStreamCypher cypher(PDisk->Cfg->EnableFormatAndMetadataEncryption);
                    cypher.SetKey(Format.DataKey);

                    auto *header = reinterpret_cast<TMetadataHeader*>(Buffer.GetDataMut());
                    header->Encrypt(cypher);
                    if (!header->CheckHash((ui64*)(void*)&Format.DataKey)) {
                        req->ErrorReason = "header has is not valid";
                    } else if (header->TotalRecords != 1 || header->RecordIndex != 0 || header->SequenceNumber != 0) {
                        req->ErrorReason = "header fields are filled incorrectly";
                    } else if (Buffer.size() < sizeof(TMetadataHeader) + header->Length) {
                        req->ErrorReason = "payload does not fit";
                    } else {
                        header->EncryptData(cypher);
                        if (!header->CheckDataHash()) {
                            req->ErrorReason = "data hash is not valid";
                        } else {
                            req->Header = *header;
                            req->Payload = {TRcBuf::Piece, reinterpret_cast<const char*>(header + 1), header->Length, Buffer};
                        }
                    }
                }
                if (WantEvent) {
                    actorSystem->Send(PDisk->PCtx->PDiskActor, NActors::NewEvent<TEvPDiskMetadataLoaded>(req->ErrorReason ? std::nullopt :
                        std::make_optional(req->Payload), req->ErrorReason));
                }
                PDisk->InputRequest(req.release());
                Release(actorSystem);
            }

            void Release(TActorSystem* /*actorSystem*/) override {
                delete this;
            }
        };

        class TCompletionWriteUnformattedMetadata : public TCompletionAction {
            TPDisk* const PDisk;
            const TActorId Sender;
            const TMetadataFormatSector Format;
            TRcBuf Payload;
            const TMainKey MainKey;
            int FormatIndex = -1; // -1 for payload
            ui32 BadSectors = 0;

        public:
            TCompletionWriteUnformattedMetadata(TPDisk *pdisk, TActorId sender, const TMetadataFormatSector& format,
                    TRcBuf&& payload, const TMainKey& mainKey)
                : PDisk(pdisk)
                , Sender(sender)
                , Format(format)
                , Payload(std::move(payload))
                , MainKey(mainKey)
            {}

            void IssueQuery() {
                const ui64 offset = FormatIndex == -1
                    ? Format.Offset
                    : FormatIndex * FormatSectorSize;

                if (FormatIndex != -1) {
                    Y_VERIFY_S(static_cast<ui32>(FormatIndex) < ReplicationFactor, PDisk->PCtx->PDiskLogPrefix);
                    Payload = TRcBuf::UninitializedPageAligned(FormatSectorSize);
                    TPDisk::MakeMetadataFormatSector(
                        reinterpret_cast<ui8*>(Payload.GetDataMut()),
                        MainKey,
                        Format,
                        PDisk->Cfg->EnableFormatAndMetadataEncryption);
                }

                YDB_LOG_DEBUG_CTX(*PDisk->PCtx->ActorSystem, "TCompletionWriteUnformattedMetadata::IssueQuery",
                    {"marker", "BPD01"},
                    {"formatIndex", FormatIndex},
                    {"payloadSize", Payload.size()},
                    {"offset", offset});

                PDisk->BlockDevice->PwriteAsync(Payload.data(), Payload.size(), offset, this, {}, nullptr);
            }

            bool CanHandleResult() const override { return true; }

            void Exec(TActorSystem * actorSystem) override {
                YDB_LOG_DEBUG_CTX(*actorSystem, "TCompletionWriteUnformattedMetadata::Exec",
                    {"marker", "BPD01"},
                    {"result", Result},
                    {"formatIndex", FormatIndex},
                    {"badSectors", BadSectors},
                    {"replicationFactor", ReplicationFactor});
                if (Result != EIoResult::Ok) {
                    if (FormatIndex == -1) {
                        return Finish(false);
                    } else {
                        ++BadSectors;
                    }
                }
                if (++FormatIndex == ReplicationFactor) { // finish query
                    Finish(BadSectors < (ReplicationFactor + 1) / 2);
                } else {
                    IssueQuery();
                }
            }

            void Release(TActorSystem *actorSystem) override {
                actorSystem->Send(Sender, NActors::NewEvent<TEvWriteMetadataResult>(EPDiskMetadataOutcome::ERROR, std::nullopt));
                delete this;
            }

            void Finish(bool success) {
                PDisk->InputRequest(PDisk->ReqCreator.CreateFromArgs<TWriteMetadataResult>(success, Sender));
                delete this;
            }
        };

    } // anonymous

    void TPDisk::InitFormattedMetadata() {
        Y_VERIFY_S(std::holds_alternative<std::monostate>(Meta.State), PCtx->PDiskLogPrefix);
        auto& formatted = Meta.State.emplace<NMeta::TFormatted>();

        std::vector<TChunkIdx> metadataChunks;

        with_lock (StateMutex) {
            // collect all existing metadata chunks
            for (size_t chunkIdx = 0; chunkIdx < ChunkState.size(); ++chunkIdx) {
                if (TChunkState& state = ChunkState[chunkIdx]; state.OwnerId == OwnerMetadata) {
                    metadataChunks.push_back(chunkIdx);
                }
            }

            // calculate amount of megabytes we need to have
            const ui32 chunkSize = Format.ChunkSize;
            ui64 metadataBytes = static_cast<ui64>(metadataChunks.size()) * chunkSize;
            const ui64 requiredBytes = 2 * Cfg->MaxMetadataMegabytes * 1_MB; // double the number because we have to store old and current meta

            // allocate more metadata chunks to satisfy config requirements
            size_t chunkIdx = ChunkState.size();
            while (chunkIdx > 0 && metadataBytes < requiredBytes) {
                if (TChunkState& state = ChunkState[--chunkIdx]; !IsOwnerAllocated(state.OwnerId)) {
                    state.OwnerId = OwnerMetadata;
                    state.CommitState = TChunkState::DATA_RESERVED;
                    metadataChunks.push_back(chunkIdx);
                    metadataBytes += chunkSize;
                }
            }
        }

        // prepare metadata slots for reading
        const ui32 half = Format.ChunkSize / (2 * Format.SectorSize);
        for (TChunkIdx chunk : metadataChunks) {
            const NMeta::TSlotKey slot1(chunk, 0);
            formatted.Slots.emplace(slot1, NMeta::ESlotState::READ_PENDING);
            formatted.ReadPending.push_back(slot1);
            const NMeta::TSlotKey slot2(chunk, half);
            formatted.Slots.emplace(slot2, NMeta::ESlotState::READ_PENDING);
            formatted.ReadPending.push_back(slot2);
        }

        YDB_LOG_P_LOG(PRI_DEBUG, "InitMetadata",
            {"marker", "BPD01"},
            {"metadataChunks", FormatList(metadataChunks)});
    }

    void TPDisk::RescanFormattedMetadata() {
        Meta.StoredMetadata.emplace<NMeta::TScanInProgress>();
        Meta.UnconfirmedSequence.reset();
        Meta.ScanHasUnknownSequence = false;
        auto& formatted = GetFormattedMeta();
        for (auto& [key, state] : formatted.Slots) {
            state = NMeta::ESlotState::READ_PENDING;
            formatted.ReadPending.push_back(key);
        }
        ReadFormattedMetadataIfNeeded();
    }

    void TPDisk::ReadFormattedMetadataIfNeeded() {
        Y_VERIFY_S(std::holds_alternative<NMeta::TScanInProgress>(Meta.StoredMetadata), PCtx->PDiskLogPrefix);
        auto& formatted = GetFormattedMeta();

        Y_VERIFY_S(formatted.NumReadsInFlight < formatted.MaxReadsInFlight, PCtx->PDiskLogPrefix);

        while (!formatted.ReadPending.empty()) {
            // find the slot we have to read
            const NMeta::TSlotKey& key = formatted.ReadPending.front();
            const auto it = formatted.Slots.find(key);
            Y_VERIFY_S(it != formatted.Slots.end(), PCtx->PDiskLogPrefix);
            Y_VERIFY_S(it->second == NMeta::ESlotState::READ_PENDING, PCtx->PDiskLogPrefix);

            // make completion object and the request that will be pushed back to PDisk thread when the request is complete
            const size_t bytesToRead = Format.RoundUpToSectorSize(sizeof(TMetadataHeader));
            std::unique_ptr<TInitialReadMetadataResult> req(ReqCreator.CreateFromArgs<TInitialReadMetadataResult>(key));
            const TReqId reqId = req->ReqId;
            auto completion = std::make_unique<TCompletionReadMetadata>(this, bytesToRead, std::move(req));
            completion->CostNs = DriveModel.TimeForSizeNs(bytesToRead, key.ChunkIdx, TDriveModel::OP_TYPE_READ);
            void *buffer = completion->GetBuffer();
            const ui64 readOffset = Format.Offset(key.ChunkIdx, key.OffsetInSectors);

            YDB_LOG_P_LOG(PRI_DEBUG, "ReadMetadataIfNeeded: initiating read",
                {"marker", "BPD01"},
                {"chunkIdx", key.ChunkIdx},
                {"offsetInSectors", key.OffsetInSectors},
                {"readOffset", readOffset},
                {"bytesToRead", bytesToRead},
                {"reqId", reqId});

            // issue the request
            BlockDevice->PreadAsync(buffer, bytesToRead, readOffset, completion.release(), reqId, nullptr);

            // switch state and remove slot from the read pending queue
            it->second = NMeta::ESlotState::READ_IN_PROGRESS;
            formatted.ReadPending.pop_front();

            if (++formatted.NumReadsInFlight == formatted.MaxReadsInFlight) { // at full capacity
                return;
            }
        }

        if (!formatted.NumReadsInFlight) {
            FinishReadingFormattedMetadata();
        }
    }

    void TPDisk::ProcessInitialReadMetadataResult(TInitialReadMetadataResult& request) {
        std::visit(TOverloaded{
            [](std::monostate&) { Y_ABORT("incorrect case"); },
            [&](NMeta::TUnformatted&) {
                YDB_LOG_P_LOG(PRI_DEBUG, "ProcessInitialReadMetadataResult (unformatted)",
                    {"marker", "BPD01"},
                    {"errorReason", request.ErrorReason},
                    {"payloadSize", request.Payload.size()});

                if (request.ErrorReason) {
                    Meta.StoredMetadata = NMeta::TError{.Description = std::move(*request.ErrorReason)};
                } else {
                    Meta.StoredMetadata = std::move(request.Payload);
                }
                ProcessMetadataRequestQueue();
            },
            [&](NMeta::TFormatted& formatted) {
                const auto it = formatted.Slots.find(request.Key);
                Y_VERIFY_S(it != formatted.Slots.end(), PCtx->PDiskLogPrefix);
                Y_VERIFY_S(it->second == NMeta::ESlotState::READ_IN_PROGRESS, PCtx->PDiskLogPrefix);
                Y_VERIFY_S(formatted.NumReadsInFlight, PCtx->PDiskLogPrefix);
                --formatted.NumReadsInFlight;

                YDB_LOG_P_LOG(PRI_DEBUG, "ProcessInitialReadMetadataResult (formatted)",
                    {"marker", "BPD01"},
                    {"chunkIdx", request.Key.ChunkIdx},
                    {"offsetInSectors", request.Key.OffsetInSectors},
                    {"errorReason", request.ErrorReason},
                    {"payloadSize", request.Payload.size()});

                formatted.MinimumReliableSequence = Max(formatted.MinimumReliableSequence, request.LastPartSequence);
                if (request.ErrorReason) { // we couldn't read the slot -- mark it as a free one
                    Meta.ScanHasUnknownSequence |= request.UnknownSequenceNumber;
                    if (request.Header) {
                        Meta.UnconfirmedSequence = Max(Meta.UnconfirmedSequence.value_or(0), ui64(request.Header->SequenceNumber));
                    }
                    it->second = NMeta::ESlotState::FREE;
                } else {
                    formatted.Parts.emplace_back(request.Key, *request.Header, std::move(request.Payload));
                    it->second = NMeta::ESlotState::PROCESSED;
                }

                ReadFormattedMetadataIfNeeded(); // issue next query
            },
        }, Meta.State);
    }

    void TPDisk::FinishReadingFormattedMetadata() {
        auto& formatted = GetFormattedMeta();

        Y_VERIFY_S(formatted.ReadPending.empty(), PCtx->PDiskLogPrefix);
        for (auto& [_, state] : formatted.Slots) {
            Y_VERIFY_S(state == NMeta::ESlotState::FREE || state == NMeta::ESlotState::PROCESSED, PCtx->PDiskLogPrefix);
        }

        std::sort(formatted.Parts.begin(), formatted.Parts.end());
        Meta.StoredMetadata.emplace<NMeta::TNoMetadata>(); // for the case when we find nothing
        const ui64 lastReadableSequence = formatted.Parts.empty() ? 0 : formatted.Parts.back().Header.SequenceNumber;
        Meta.NextSequenceNumber = Max(Meta.NextSequenceNumber, Max(lastReadableSequence, Meta.UnconfirmedSequence.value_or(0)) + 1);

        auto markSlots = [&](auto begin, auto end, NMeta::ESlotState newState) {
            for (auto it = begin; it != end; ++it) {
                const NMeta::ESlotState prev = std::exchange(formatted.Slots[it->Key], newState);
                Y_VERIFY_S(prev == NMeta::ESlotState::PROCESSED, PCtx->PDiskLogPrefix);
            }
        };

        ui64 recoveredSequence = 0;
        for (auto it = formatted.Parts.rbegin(); it != formatted.Parts.rend(); ) {
            NMeta::TPart& part = *it;
            const ui64 sequenceNumber = part.Header.SequenceNumber;

            // find the ending range for this sequence number
            decltype(it) endIt;
            for (endIt = it; endIt != formatted.Parts.rend() && endIt->Header.SequenceNumber == sequenceNumber; ++endIt) {}

            // check the validness
            const ui32 totalParts = part.Header.TotalRecords;
            TRope buffer;
            ui32 expectedRecordIndex = totalParts - 1;
            bool success = std::distance(it, endIt) == totalParts;
            for (auto temp = it; temp != endIt; ++temp) {
                Y_VERIFY_S(temp->Header.SequenceNumber == sequenceNumber, PCtx->PDiskLogPrefix);
                if (success && temp->Header.TotalRecords == totalParts && temp->Header.RecordIndex == expectedRecordIndex) {
                    --expectedRecordIndex;
                    buffer.Insert(buffer.Begin(), std::move(temp->Payload));
                } else {
                    success = false;
                }
            }
            if (success) { // yes, the sequence is valid, we can apply it
                recoveredSequence = sequenceNumber;
                markSlots(it, endIt, NMeta::ESlotState::OCCUPIED);
                markSlots(endIt, formatted.Parts.rend(), NMeta::ESlotState::FREE);
                Meta.StoredMetadata.emplace<TRcBuf>(buffer);
                if (Meta.UnconfirmedSequence && *Meta.UnconfirmedSequence < sequenceNumber) {
                    Meta.UnconfirmedSequence.reset();
                }
                break;
            } else { // no, we have to drop this sequence and proceed with the lower one
                markSlots(it, endIt, NMeta::ESlotState::FREE);
                it = endIt;
            }
        }
        formatted.Parts.clear();
        if (recoveredSequence < formatted.MinimumReliableSequence) {
            Meta.UnconfirmedSequence = Max(Meta.UnconfirmedSequence.value_or(0), formatted.MinimumReliableSequence);
        } else {
            formatted.MinimumReliableSequence = recoveredSequence;
        }

        // start processing any pending metadata requests
        Y_VERIFY_S(!Meta.WriteInFlight, PCtx->PDiskLogPrefix);
        ProcessMetadataRequestQueue(/*justScanned=*/true);
    }

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

    void TPDisk::ProcessPushUnformattedMetadataSector(TPushUnformattedMetadataSector& request) {
        Y_VERIFY_S(std::holds_alternative<std::monostate>(Meta.State), PCtx->PDiskLogPrefix);
        auto& unformatted = Meta.State.emplace<NMeta::TUnformatted>();
        unformatted.Format = request.Format;
        if (unformatted.Format) {
            auto *completion = new TCompletionReadUnformattedMetadata(this, *unformatted.Format, request.WantEvent);
            completion->IssueQuery();
            Meta.NextSequenceNumber = unformatted.Format->SequenceNumber + 1;
        } else {
            Meta.StoredMetadata.emplace<NMeta::TNoMetadata>();
            ProcessMetadataRequestQueue();
            if (request.WantEvent) {
                PCtx->ActorSystem->Send(PCtx->PDiskActor, NActors::NewEvent<TEvPDiskMetadataLoaded>(std::nullopt));
            }
        }
    }

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

    void TPDisk::ProcessMetadataRequestQueue(bool justScanned) {
        Y_VERIFY_S(!std::holds_alternative<NMeta::TScanInProgress>(Meta.StoredMetadata), PCtx->PDiskLogPrefix);
        while (!Meta.Requests.empty() && !Meta.WriteInFlight) {
            const bool rescan = !justScanned && Meta.IsUncertain() && std::holds_alternative<NMeta::TFormatted>(Meta.State);
            const size_t sizeBefore = Meta.Requests.size();
            switch (auto& front = Meta.Requests.front(); front->GetType()) {
                case ERequestType::RequestReadMetadata:
                    if (rescan) {
                        return RescanFormattedMetadata();
                    }
                    HandleNextReadMetadata();
                    break;

                case ERequestType::RequestWriteMetadata: {
                    const auto& write = static_cast<const TWriteMetadata&>(*front);
                    if (rescan && (write.ExpectedMetadata || write.Guard)) {
                        return RescanFormattedMetadata();
                    }
                    HandleNextWriteMetadata();
                    break;
                }

                default:
                    Y_ABORT();
            }
            Y_VERIFY_S(Meta.Requests.size() < sizeBefore || Meta.WriteInFlight, PCtx->PDiskLogPrefix);
        }
    }

    void TPDisk::EnqueueMetadataRequest(std::unique_ptr<TRequestBase> req) {
        YDB_LOG_P_LOG(PRI_DEBUG, "EnqueueMetadataRequest",
            {"marker", "BPD01"},
            {"requestType", TypeName(*req)},
            {"sender", req->Sender},
            {"scanInProgress", std::holds_alternative<NMeta::TScanInProgress>(Meta.StoredMetadata)},
            {"requestsCount", Meta.Requests.size()});
        Meta.Requests.push_back(std::move(req));
        if (std::holds_alternative<NMeta::TScanInProgress>(Meta.StoredMetadata) || Meta.Requests.size() > 1) {
            return;
        }
        ProcessMetadataRequestQueue();
    }

    void TPDisk::HandleNextReadMetadata() {
        auto& front = Meta.Requests.front();
        Y_VERIFY_S(front->GetType() == ERequestType::RequestReadMetadata, PCtx->PDiskLogPrefix);
        Y_VERIFY_S(!Meta.WriteInFlight, PCtx->PDiskLogPrefix);
        auto guid = std::visit<std::optional<ui64>>(TOverloaded{
            [](std::monostate&) -> std::nullopt_t { Y_ABORT("incorrect case"); },
            [&](NMeta::TFormatted&) { return Format.Guid; },
            [&](NMeta::TUnformatted&) { return std::nullopt; },
        }, Meta.State);
        YDB_LOG_P_LOG(PRI_DEBUG, "HandleNextReadMetadata",
            {"marker", "BPD01"},
            {"guid", guid},
            {"sender", front->Sender},
            {"storedMetadata", NMeta::ToString(&Meta.StoredMetadata)});
        auto *response = std::visit<TEvReadMetadataResult*>(TOverloaded{
            [](NMeta::TScanInProgress) -> std::nullptr_t { Y_ABORT("incorrect case"); },
            [&](NMeta::TNoMetadata&) { return NActors::NewEvent<TEvReadMetadataResult>(EPDiskMetadataOutcome::NO_METADATA, guid); },
            [&](NMeta::TError&) { return NActors::NewEvent<TEvReadMetadataResult>(EPDiskMetadataOutcome::ERROR, guid); },
            [&](TRcBuf& buffer) { return NActors::NewEvent<TEvReadMetadataResult>(TRcBuf(buffer), guid); },
        }, Meta.StoredMetadata);
        response->Uncertain = Meta.IsUncertain();
        PCtx->ActorSystem->Send(front->Sender, response);
        Meta.Requests.pop_front();
    }

    void TPDisk::HandleNextWriteMetadata() {
        Y_VERIFY_S(!Meta.Requests.empty(), PCtx->PDiskLogPrefix);
        const auto& front = Meta.Requests.front();
        Y_VERIFY_S(front->GetType() == ERequestType::RequestWriteMetadata, PCtx->PDiskLogPrefix);
        auto& write = static_cast<TWriteMetadata&>(*front);
        Y_VERIFY_S(!Meta.WriteInFlight, PCtx->PDiskLogPrefix);

        YDB_LOG_P_LOG(PRI_DEBUG, "HandleNextWriteMetadata",
            {"marker", "BPD01"},
            {"metadataSize", write.Metadata.size()});

        if (write.ExpectedMetadata || write.Guard) {
            const auto *actual = std::get_if<TRcBuf>(&Meta.StoredMetadata);
            const bool known = !Meta.IsUncertain() &&
                (actual || std::holds_alternative<NMeta::TNoMetadata>(Meta.StoredMetadata));
            if (!known || !CanWriteMetadata(actual, write.ExpectedMetadata, write.Guard)) {
                const auto guid = std::holds_alternative<NMeta::TFormatted>(Meta.State)
                    ? std::make_optional(Format.Guid) : std::nullopt;
                PCtx->ActorSystem->Send(write.Sender, NActors::NewEvent<TEvWriteMetadataResult>(EPDiskMetadataOutcome::ERROR, guid,
                    /*conditionFailed=*/known));
                Meta.Requests.pop_front();
                return;
            }
        }

        const auto rejectUnlessAlreadyStored = [&](std::optional<ui64> guid) {
            auto reply = NActors::MakeEventUnique<TEvWriteMetadataResult>(EPDiskMetadataOutcome::ERROR, guid);
            if (write.ExpectedMetadata || write.Guard) {
                const auto* current = std::get_if<TRcBuf>(&Meta.StoredMetadata);
                if (current && MetadataMatches(write.Metadata, current)) {
                    reply->Outcome = EPDiskMetadataOutcome::OK;
                } else {
                    reply->CurrentOnCapacityError.emplace(current ? *current : TRcBuf{});
                }
            }
            const bool failed = reply->Outcome == EPDiskMetadataOutcome::ERROR;
            PCtx->ActorSystem->Send(write.Sender, reply.release());
            Meta.Requests.pop_front();
            return failed;
        };
        const bool submitted = std::visit(TOverloaded{
            [](std::monostate&) -> bool { Y_ABORT("incorrect case"); },
            [&](NMeta::TFormatted& formatted) {
                // calculate number of slots required to store provided meta
                const ui64 metadataSize = write.Metadata.size();
                const ui32 slotSize = Format.ChunkSize / (2 * Format.SectorSize) * Format.SectorSize - sizeof(TMetadataHeader);
                const ui32 numSlotsRequired = Max<ui32>(1, (metadataSize + slotSize - 1) / slotSize);

                // find free slots to store metadata
                std::vector<NMeta::TSlotKey> freeSlotKeys;
                for (const auto& [slotKey, state] : formatted.Slots) {
                    if (state == NMeta::ESlotState::FREE) {
                        freeSlotKeys.push_back(slotKey);
                        if (freeSlotKeys.size() == numSlotsRequired) {
                            break;
                        }
                    }
                }

                // check we have them enough
                if (freeSlotKeys.size() < numSlotsRequired) {
                    if (rejectUnlessAlreadyStored(Format.Guid)) {
                        YDB_LOG_P_LOG(PRI_ERROR, "ProcessWriteMetadata (formatted): not enough free slots",
                            {"marker", "BPD01"},
                            {"required", numSlotsRequired},
                            {"available", freeSlotKeys.size()});
                    }
                    return false;
                }

                // generate write queue
                auto completion = std::make_unique<TCompletionWriteMetadata>(this, write.Sender);
                size_t offset = 0;
                for (ui32 i = 0; i < numSlotsRequired; ++i, offset += slotSize) {
                    const NMeta::TSlotKey key = freeSlotKeys[i];

                    const size_t payloadSize = Min<size_t>(slotSize, metadataSize - offset);
                    TRcBuf payload = CreateMetadataPayload(write.Metadata, offset, payloadSize, Format.SectorSize,
                        Format.ChunkKey, Meta.NextSequenceNumber, i, numSlotsRequired, (ui64*)(void*)&Format.ChunkKey);

                    completion->AddQuery(key, std::move(payload));
                    completion->CostNs += DriveModel.TimeForSizeNs(payload.size(), key.ChunkIdx, TDriveModel::OP_TYPE_WRITE);

                    const auto it = formatted.Slots.find(key);
                    Y_VERIFY_S(it != formatted.Slots.end(), PCtx->PDiskLogPrefix);
                    Y_VERIFY_S(it->second == NMeta::ESlotState::FREE, PCtx->PDiskLogPrefix);
                    it->second = NMeta::ESlotState::BEING_WRITTEN;
                }

                completion.release()->IssueQuery(PCtx->ActorSystem);
                return true;
            },
            [&](NMeta::TUnformatted& unformatted) {
                TMetadataFormatSector& fmt = unformatted.FormatInFlight;
                memset(&fmt, 0, sizeof(fmt));

                if (unformatted.Format) {
                    fmt.DataKey = unformatted.Format->DataKey;
                } else {
                    fmt.DataKey = RandomNumber<TKey>();
                }

                TRcBuf payload = CreateMetadataPayload(write.Metadata, 0, write.Metadata.size(), DefaultSectorSize,
                    fmt.DataKey, 0, 0, 1, (ui64*)(void*)&fmt.DataKey);
                const size_t bytesToWrite = payload.size();

                ui64 rawDeviceSize = 0;
                if (Cfg->SectorMap) {
                    rawDeviceSize = Cfg->SectorMap->GetDeviceSize();
                } else {
                    try {
                        bool isBlockDevice = false;
                        DetectFileParameters(Cfg->Path, rawDeviceSize, isBlockDevice);
                    } catch (const std::exception&) {
                        rawDeviceSize = 0;
                    }
                }

                const ui64 deviceSizeInBytes = rawDeviceSize & ~ui64(DefaultSectorSize - 1);
                auto& cur = unformatted.Format;
                const ui64 endOffset = !cur || cur->Offset + cur->Length + bytesToWrite <= deviceSizeInBytes
                    ? deviceSizeInBytes
                    : cur->Offset;

                if (endOffset < bytesToWrite + FormatSectorSize * ReplicationFactor) { // way too large metadata
                    if (rejectUnlessAlreadyStored(std::nullopt)) {
                        YDB_LOG_P_LOG(PRI_ERROR, "ProcessWriteMetadata (unformatted): not enough free space",
                            {"marker", "BPD01"},
                            {"endOffset", endOffset},
                            {"rawDeviceSize", rawDeviceSize},
                            {"deviceSizeInBytes", deviceSizeInBytes},
                            {"bytesToWrite", bytesToWrite});
                    }
                    return false;
                }

                fmt.Offset = endOffset - bytesToWrite;
                fmt.Length = bytesToWrite;
                fmt.SequenceNumber = Meta.NextSequenceNumber;

                auto *completion = new TCompletionWriteUnformattedMetadata(this, write.Sender, fmt, std::move(payload),
                    write.MainKey);
                completion->IssueQuery();
                return true;
            },
        }, Meta.State);

        if (submitted) {
            ++Meta.NextSequenceNumber;
            Meta.WriteInFlight = true;
        }
    }

    void TPDisk::ProcessWriteMetadataResult(TWriteMetadataResult& request) {
        Y_VERIFY_S(Meta.WriteInFlight, PCtx->PDiskLogPrefix);
        Meta.WriteInFlight = false;

        Y_VERIFY_S(!Meta.Requests.empty(), PCtx->PDiskLogPrefix);
        auto& front = Meta.Requests.front();
        Y_VERIFY_S(front->GetType() == ERequestType::RequestWriteMetadata, PCtx->PDiskLogPrefix);
        auto& write = static_cast<TWriteMetadata&>(*front);

        std::optional<ui64> guid;

        std::visit(TOverloaded{
            [](std::monostate&) { Y_ABORT("incorrect case"); },
            [&](NMeta::TFormatted& formatted) {
                if (request.Success) {
                    formatted.MinimumReliableSequence = Meta.NextSequenceNumber - 1;
                }
                for (auto& [_, state] : formatted.Slots) {
                    if (request.Success) {
                        if (state == NMeta::ESlotState::BEING_WRITTEN) {
                            state = NMeta::ESlotState::OCCUPIED;
                        } else if (state == NMeta::ESlotState::OCCUPIED) {
                            state = NMeta::ESlotState::FREE;
                        }
                    } else {
                        if (state == NMeta::ESlotState::BEING_WRITTEN) {
                            state = NMeta::ESlotState::FREE;
                        }
                    }
                }
                guid = Format.Guid;
            },
            [&](NMeta::TUnformatted& unformatted) {
                if (request.Success) {
                    unformatted.Format.emplace(unformatted.FormatInFlight);
                }
            },
        }, Meta.State);

        if (request.Success) { // update persisted metadata cache in memory
            Meta.StoredMetadata.emplace<TRcBuf>(std::move(write.Metadata));
            Meta.UnconfirmedSequence.reset();
        } else {
            Meta.UnconfirmedSequence = Meta.NextSequenceNumber - 1;
        }

        PCtx->ActorSystem->Send(write.Sender, NActors::NewEvent<TEvWriteMetadataResult>(request.Success ? EPDiskMetadataOutcome::OK :
            EPDiskMetadataOutcome::ERROR, guid));

        Meta.Requests.pop_front();

        ProcessMetadataRequestQueue();
    }

    void TPDisk::DropAllMetadataRequests() {
        for (auto& item : std::exchange(Meta.Requests, {})) {
            TRequestBase::AbortDelete(item.release(), PCtx->ActorSystem);
        }
    }

    TRcBuf TPDisk::CreateMetadataPayload(TRcBuf& metadata, size_t offset, size_t payloadSize, ui32 sectorSize,
            const TKey& key, ui64 sequenceNumber, ui32 recordIndex, ui32 totalRecords, const ui64 *magic) {
        Y_VERIFY_S(offset + payloadSize <= metadata.size(), PCtx->PDiskLogPrefix);

        Y_VERIFY_DEBUG_S(IsPowerOf2(sectorSize), PCtx->PDiskLogPrefix);
        const size_t dataSize = sizeof(TMetadataHeader) + payloadSize;
        const size_t bytesToWrite = (dataSize + sectorSize - 1) & ~size_t(sectorSize - 1);

        TPDiskStreamCypher cypher(Cfg->EnableFormatAndMetadataEncryption);
        cypher.SetKey(key);

        auto buffer = TRcBuf::UninitializedPageAligned(bytesToWrite);

        Y_VERIFY_S(recordIndex <= Max<ui16>(), PCtx->PDiskLogPrefix);
        Y_VERIFY_S(totalRecords <= Max<ui16>(), PCtx->PDiskLogPrefix);
        Y_VERIFY_S(payloadSize <= Max<ui32>(), PCtx->PDiskLogPrefix);

        auto *header = reinterpret_cast<TMetadataHeader*>(buffer.GetDataMut());
        void *data = header + 1;
        if (payloadSize) {
            memcpy(data, metadata.data() + offset, payloadSize);
        }
        TPDiskHashCalculator dataHasher;
        dataHasher.Hash(data, payloadSize);

        *header = {
            .Nonce = RandomNumber<ui64>(),
            .SequenceNumber = sequenceNumber,
            .RecordIndex = static_cast<ui16>(recordIndex),
            .TotalRecords = static_cast<ui16>(totalRecords),
            .Length = static_cast<ui32>(payloadSize),
            .DataHash = dataHasher.GetHashResult(),
        };

        header->SetHash(magic);
        header->EncryptData(cypher);
        header->Encrypt(cypher);

        // fill padding to make msan comfortable
        memset(buffer.GetDataMut() + sizeof(TMetadataHeader) + payloadSize, 0,
            bytesToWrite - sizeof(TMetadataHeader) - payloadSize);
        return buffer;
    }

    bool TPDisk::WriteMetadataSync(TRcBuf&& metadata, const TDiskFormat& format) {
        YDB_LOG_P_LOG(PRI_DEBUG, "WriteMetadataSync: transferring metadata",
            {"marker", "BPD01"},
            {"metadataSize", metadata.size()});

        // calculate number of slots required to store provided meta
        const ui64 metadataSize = metadata.size();
        const ui32 half = format.ChunkSize / (2 * format.SectorSize);
        const ui32 slotSize = half * format.SectorSize - sizeof(TMetadataHeader);
        const ui32 numSlotsRequired = Max<ui32>(1, (metadataSize + slotSize - 1) / slotSize);

        // find free slots to store metadata
        std::vector<NMeta::TSlotKey> freeSlotKeys;
        for (ui32 chunkIdx = 0; chunkIdx < ChunkState.size(); ++chunkIdx) {
            if (ChunkState[chunkIdx].OwnerId == OwnerMetadata) {
                freeSlotKeys.emplace_back(chunkIdx, 0);
                if (freeSlotKeys.size() < numSlotsRequired) {
                    freeSlotKeys.emplace_back(chunkIdx, half);
                }
                if (freeSlotKeys.size() == numSlotsRequired) {
                    break;
                }
            }
        }

        // check we have them enough
        if (freeSlotKeys.size() < numSlotsRequired) {
            return false;
        }

        // generate write queue
        size_t offset = 0;
        for (ui32 i = 0; i < numSlotsRequired; ++i, offset += slotSize) {
            const NMeta::TSlotKey key = freeSlotKeys[i];
            const size_t payloadSize = Min<size_t>(slotSize, metadataSize - offset);
            TRcBuf payload = CreateMetadataPayload(metadata, offset, payloadSize, format.SectorSize,
                format.ChunkKey, 1, i, numSlotsRequired, (ui64*)(void*)&format.ChunkKey);
            BlockDevice->PwriteSync(payload.data(), payload.size(), format.Offset(key.ChunkIdx, key.OffsetInSectors), {}, nullptr);
        }

        return true;
    }

    std::optional<TMetadataFormatSector> TPDisk::CheckMetadataFormatSector(const ui8 *data, size_t len,
            const TMainKey& mainKey, const TString& logPrefix, bool encryption) {
        if (len != FormatSectorSize * ReplicationFactor) {
            Y_UNUSED(logPrefix);
            Y_DEBUG_ABORT_S(logPrefix << "unexpected metadata format sector size");
            return {}; // definitely not correct
        }

        constexpr ui32 usefulDataSize = FormatSectorSize - sizeof(TDataSectorFooter);
        static_assert(sizeof(TMetadataFormatSector) <= usefulDataSize);

        TPDiskStreamCypher cypher(encryption);
        auto decrypted = TRcBuf::Uninitialized(usefulDataSize);
        auto& decryptedSector = *reinterpret_cast<TMetadataFormatSector*>(decrypted.GetDataMut());

        std::optional<TMetadataFormatSector> winner;

        for (ui32 i = 0; i < ReplicationFactor; ++i, data += FormatSectorSize) {
            auto& footer = *reinterpret_cast<const TDataSectorFooter*>(data + usefulDataSize);
            for (const auto& key : mainKey.Keys) {
                cypher.SetKey(key);
                cypher.StartMessage(footer.Nonce);
                cypher.Encrypt(decrypted.GetDataMut(), data, decrypted.size());
                TPDiskHashCalculator hasher;
                hasher.Hash(decrypted.data(), decrypted.size());
                if (hasher.GetHashResult() == footer.Hash && decryptedSector.Magic == MagicMetadataFormatSector) {
                    if (!winner || winner->SequenceNumber < decryptedSector.SequenceNumber) {
                        winner.emplace(decryptedSector);
                    }
                }
            }
        }

        return winner;
    }

    void TPDisk::MakeMetadataFormatSector(ui8 *data, const TMainKey& mainKey, const TMetadataFormatSector& format, bool encryption) {
        TReallyFastRng32 rng(RandomNumber<ui64>());
        for (ui32 *p = reinterpret_cast<ui32*>(data); static_cast<void*>(p) < data + FormatSectorSize; ++p) {
            *p = rng();
        }

        TMetadataFormatSector *p = reinterpret_cast<TMetadataFormatSector*>(data);
        *p = format;
        p->Magic = MagicMetadataFormatSector;

        TPDiskHashCalculator hasher;
        constexpr ui32 usefulDataSize = FormatSectorSize - sizeof(TDataSectorFooter);
        hasher.Hash(data, usefulDataSize);

        auto& footer = *reinterpret_cast<TDataSectorFooter*>(data + usefulDataSize);
        memset(&footer, 0, sizeof(footer));
        footer.Nonce = RandomNumber<ui64>();
        footer.SetVersionAndEncryption(encryption);
        footer.Hash = hasher.GetHashResult();

        TPDiskStreamCypher cypher(encryption);
        cypher.SetKey(mainKey.Keys.back());
        cypher.StartMessage(footer.Nonce);
        cypher.InplaceEncrypt(data, usefulDataSize);
    }

    NMeta::TFormatted& TPDisk::GetFormattedMeta() {
        Y_VERIFY_S(std::holds_alternative<NMeta::TFormatted>(Meta.State), PCtx->PDiskLogPrefix);
        return std::get<NMeta::TFormatted>(Meta.State);
    }

} // NKikimr::NPDisk
