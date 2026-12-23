#include "defs.h"
#include "blobstorage_pdisk_crypto.h"
#include "blobstorage_pdisk_impl.h"
#include "blobstorage_pdisk_logreader.h"
#include "blobstorage_pdisk_sectorrestorator.h"


namespace NKikimr {
namespace NPDisk {

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// TPDisk log reading
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

//
// Called by the TLogReader on success with the current chunkOwnerMap
//
void TPDisk::ProcessChunkOwnerMap(TMap<ui32, TChunkState> &chunkOwnerMap) {
    TGuard<TMutex> guard(StateMutex);
    auto print = [&] () {
        std::map<TOwner, std::vector<ui32>> ownerToChunks;
        for (const auto& [idx, state] : chunkOwnerMap) {
            ownerToChunks[state.OwnerId].push_back(idx);
        }

        TStringStream str;
        str << PCtx->PDiskLogPrefix << "ProcessChunkOwnerMap; ";
        for (auto& [owner, chunks] : ownerToChunks) {
            std::sort(chunks.begin(), chunks.end());
            str << " Owner# " << owner << " [";
            bool first = true;
            for (auto idx : chunks) {
                str << (std::exchange(first, false) ? "" : " ") << idx;
            }
            str << "];";

        }
        return str.Str();
    };
    YDB_LOG_P_LOG(PRI_INFO, print(),
        {"marker", "BPD01"});

    for (TMap<ui32, TChunkState>::iterator it = chunkOwnerMap.begin(); it != chunkOwnerMap.end(); ++it) {
        ui32 chunkIdx = it->first;
        TOwner ownerId = it->second.OwnerId;
        ui64 chunkNonce = it->second.Nonce;
        TChunkState &state = ChunkState[chunkIdx];

        if (state.OwnerId == OwnerSystem && IsOwnerAllocated(ownerId)) {
            // The situation is:
            // ChunkState record states that the chunk is used by System (log or syslog/format)
            // OwnerMap states that the chunk is used by some user

            // Make sure the chunk is not really a part of syslog/format
            Y_VERIFY_S(chunkIdx > Format.SystemChunkCount, PCtx->PDiskLogPrefix
                    << "chunkIdx# " << chunkIdx
                    << " SystemChunkCount# " << Format.SystemChunkCount);

            // Make sure the chunk is not really a part of the log
            for (const auto& logChunk : LogChunks) {
                if (logChunk.ChunkIdx == chunkIdx) {
                    TStringStream out;
                    out << PCtx->PDiskLogPrefix << "chunkIdx# " << chunkIdx;
                    out << " is a part of the log and is owned by user, ownerIdx# " << ownerId;
                    out << " LogChunks# {";
                    for (const auto& chunk : LogChunks) {
                        out << chunk << ", ";
                    }
                    out << "}";
                    Y_FAIL_S(out.Str());
                }
            }
            // After all, it looks like it's OK
        }

        if (state.OwnerId != OwnerSystem || state.OwnerId == ownerId) {
            if (IsOwnerUser(state.OwnerId) && state.CommitState == TChunkState::DATA_COMMITTED) {
                Mon.CommitedDataChunks->Dec();
                YDB_LOG_P_LOG(PRI_DEBUG, "CommitedDataChunks is decremented",
                    {"marker", "BPD01"},
                    {"commitedDataChunks", Mon.CommitedDataChunks->Val()},
                    {"chunkIdx", chunkIdx},
                    {"prevOwnerId", (ui32)state.OwnerId});
            }
            state.OwnerId = ownerId;
            state.Nonce = chunkNonce;
            if (IsOwnerAllocated(ownerId)) {
                state.CommitState = TChunkState::DATA_COMMITTED;
                if (IsOwnerUser(ownerId)) {
                    Mon.CommitedDataChunks->Inc();
                    YDB_LOG_P_LOG(PRI_DEBUG, "CommitedDataChunks is incremented",
                        {"marker", "BPD01"},
                        {"commitedDataChunks", Mon.CommitedDataChunks->Val()},
                        {"chunkIdx", chunkIdx},
                        {"prevOwnerId", (ui32)state.OwnerId});
                }
            } else {
                state.CommitState = TChunkState::FREE;
            }
        }
    }
}

bool TPDisk::ProcessReadLogRecord(TLogRecordHeader &header, TString &data, NPDisk::TOwner owner, ui64 nonce,
    NPDisk::TEvReadLogResult* result, TMap<ui32, TChunkState> *outChunkOwnerMap, bool isInitial,
    bool parseCommitMessage) {

    if (isInitial || header.OwnerId == owner) {
        if (header.Signature.HasCommitRecord()) {
            auto invalidRecord = [&](TStringBuf field) {
                result->ErrorReason = TStringBuilder() << "Invalid commit record " << field
                    << " ownerId# " << (ui32)header.OwnerId << " lsn# " << header.OwnerLsn
                    << " size# " << data.size();
                return false;
            };
            if (data.size() < sizeof(TCommitRecordFooter)) {
                return invalidRecord("footer");
            }
            TCommitRecordFooter *footer = (TCommitRecordFooter*)
                ((ui8*)data.data() + data.size() - sizeof(TCommitRecordFooter));
    #ifdef ENABLE_PDISK_SHRED
            ui32 dirtyCount = footer->DirtyCount;
    #else
            ui32 dirtyCount = 0;
    #endif
            const ui64 arraySize = ui64(footer->CommitCount) * (sizeof(ui32) + sizeof(ui64))
                + (ui64(footer->DeleteCount) + dirtyCount) * sizeof(ui32);
            if (arraySize > data.size() - sizeof(*footer)) {
                return invalidRecord("CommitCount/DeleteCount/DirtyCount");
            }
            if (footer->UserDataSize != data.size() - sizeof(*footer) - arraySize) {
                return invalidRecord("UserDataSize");
            }
            ui32 *dirties = (ui32*)((ui8*)footer - dirtyCount * sizeof(ui32));
            ui32 *deletes = (ui32*)((ui8*)dirties - footer->DeleteCount * sizeof(ui32));
            ui64 *commitNonces = (ui64*)((ui8*)deletes - footer->CommitCount * sizeof(ui64));
            ui32 *commits = (ui32*)((ui8*)commitNonces - footer->CommitCount * sizeof(ui32));
            {
                TGuard<TMutex> guard(StateMutex);
                auto validChunks = [&](const ui32 *chunks, ui32 count, TStringBuf field) {
                    for (ui32 i = 0; i < count; ++i) {
                        if (ReadUnaligned<ui32>(&chunks[i]) >= ChunkState.size()) {
                            return invalidRecord(field);
                        }
                    }
                    return true;
                };
                if (!validChunks(commits, footer->CommitCount, "CommitChunks")
                        || !validChunks(deletes, footer->DeleteCount, "DeleteChunks")
                        || !validChunks(dirties, dirtyCount, "DirtyChunks")) {
                    return false;
                }
                TOwnerData &ownerData = OwnerData[header.OwnerId];
                if (isInitial) {
                    if (parseCommitMessage) {
                        for (ui32 i = 0; i < dirtyCount; ++i) {
                            const ui32 chunkId = ReadUnaligned<ui32>(&dirties[i]);
                            (*outChunkOwnerMap)[chunkId].IsDirty = true;
                        }
                        for (ui32 i = 0; i < footer->DeleteCount; ++i) {
                            const ui32 chunkId = ReadUnaligned<ui32>(&deletes[i]);
                            (*outChunkOwnerMap)[chunkId].OwnerId = OwnerUnallocated;
                            (*outChunkOwnerMap)[chunkId].IsDirty = true;
                        }
                        for (ui32 i = 0; i < footer->CommitCount; ++i) {
                            const ui32 chunkId = ReadUnaligned<ui32>(&commits[i]);
                            (*outChunkOwnerMap)[chunkId].OwnerId = header.OwnerId;
                            (*outChunkOwnerMap)[chunkId].Nonce = ReadUnaligned<ui64>(&commitNonces[i]);
                        }
                    }
                    if (ownerData.VDiskId != TVDiskID::InvalidId) {
                        ui64 firstLsnToKeep = ReadUnaligned<ui64>(&footer->FirstLsnToKeep);
                        if (ownerData.CurrentFirstLsnToKeep < firstLsnToKeep) {
                            YDB_LOG_P_LOG(PRI_INFO, "ProcessReadLogRecord set new FirstLsnToKeep for Owner caused by Lsn",
                                {"marker", "BPD01"},
                                {"ownerId", (ui32)header.OwnerId},
                                {"firstLsnToKeep", firstLsnToKeep},
                                {"lsn", header.OwnerLsn});
                            ownerData.CurrentFirstLsnToKeep = firstLsnToKeep;
                        }
                        ownerData.LogRecordsInitiallyRead++;
                    }
                } else {
                    if (ownerData.VDiskId != TVDiskID::InvalidId) {
                        ownerData.LogRecordsConsequentlyRead++;
                    }
                }
            }

            data.resize(footer->UserDataSize);
            if (isInitial && footer->IsStartingPoint) {
                TGuard<TMutex> guard(StateMutex);
                TOwnerData &ownerData = OwnerData[header.OwnerId];
                if (ownerData.VDiskId != TVDiskID::InvalidId) {
                    TLogSignature unmasked = header.Signature.GetUnmasked();
                    ownerData.StartingPoints[unmasked] = NPDisk::TLogRecord(unmasked, TRcBuf(data), header.OwnerLsn);
                }
            }
        } else {
            TGuard<TMutex> guard(StateMutex);
            TOwnerData &ownerData = OwnerData[header.OwnerId];
            if (ownerData.VDiskId != TVDiskID::InvalidId) {
                if (isInitial) {
                    ownerData.LogRecordsInitiallyRead++;
                } else {
                    ownerData.LogRecordsConsequentlyRead++;
                }
            }
        }

        if (header.OwnerId == owner) {
            {
                TGuard<TMutex> guard(StateMutex);
                TOwnerData &ownerData = OwnerData[header.OwnerId];

                if (ownerData.VDiskId != TVDiskID::InvalidId) {
                    if (!ownerData.IsNextLsnOk(header.OwnerLsn)) {
                        TStringStream str;
                        str << PCtx->PDiskLogPrefix << "Lsn reversal!"
                            << " ownerId# " << (ui32)owner
                            << " LogStartPosition# " << ownerData.LogStartPosition
                            << " LastSeenLsn# " << ownerData.LastSeenLsn
                            << " header.OwnerLsn# " << header.OwnerLsn
                            << " nonce# " << nonce
                            << Endl;
                        Y_FAIL_S(str.Str() << " operation log# " << ownerData.OperationLog.ToString());
                    }
                    ownerData.LastSeenLsn = header.OwnerLsn;
                }
            }
            result->Results.push_back(NPDisk::TLogRecord(header.Signature.GetUnmasked(), TRcBuf(data), header.OwnerLsn));
        }
    }
    return true;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// TLogReader part
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

struct TLogReader::TSectorData {
    ui64 Offset;
    TBuffer::TPtr Buffer;
    ui32 DataSize;
    ui64 PreparedOffset;
    ui64 PreparedSize;
    bool IsScheduled;

    TSectorData(TBuffer *buffer, ui32 dataSize)
        : Offset(0)
        , Buffer(buffer)
        , DataSize(dataSize)
        , PreparedOffset(0)
        , PreparedSize(0)
        , IsScheduled(false)
    {
        Y_VERIFY_S(buffer && dataSize <= buffer->Size(), "buffer has size less than log reader's sector, dataSize# "
                << dataSize << " bufferSize# " << (buffer ? (i64)buffer->Size() : -1));
    }

    TString ToString() {
        TStringStream str;
        str << "{Offset# " << Offset
            << " Buffer->Data()# " << (void*)Buffer->Data()
            << " DataSize# " << DataSize
            << " PreparedOffset# " << PreparedOffset
            << " PreparedSize# " << PreparedSize
            << " IsScheduled# " << (IsScheduled ? "true" : "false")
            << "}";
        return str.Str();
    }

    ui8* GetData() {
        return Buffer->Data() + (Offset - PreparedOffset);
    }

    bool IsAvailable(ui64 offset, ui64 size) const {
        return PreparedOffset <= offset && offset + size <= PreparedOffset + PreparedSize;
    }

    bool IsAvailable(ui64 size) const {
        return IsAvailable(Offset, size);
    }

    ui8* GetDataIfAvailable(ui64 offset, ui64 size) {
        return IsAvailable(offset, size) ? GetData() : nullptr;
    }

    bool SetOffset(ui64 newOffset) {
        bool isValid = false;
        if (PreparedOffset <= newOffset && newOffset < PreparedOffset + PreparedSize) {
            if (newOffset < Offset) {
                PreparedOffset = 0;
                PreparedSize = 0;
            } else {
                isValid = true;
            }
        }
        Offset = newOffset;
        return isValid;
    }

    void Prepare(ui64 size) {
        PreparedOffset = Offset;
        PreparedSize = size;
    }
};

class TLogReader::TDoubleBuffer {
    const ui64 PDiskSectorSize;
    const ui32 BufferSizeSectors;
    THolder<TSectorData> SectorA;
    THolder<TSectorData> SectorB;

public:
    TDoubleBuffer(TPDisk *pdisk, ui32 bufferSizeSectors)
        : PDiskSectorSize(pdisk->Format.SectorSize)
        , BufferSizeSectors(bufferSizeSectors)
        , SectorA(MakeHolder<TSectorData>(pdisk->BufferPool->Pop(), PDiskSectorSize * BufferSizeSectors))
        , SectorB(MakeHolder<TSectorData>(pdisk->BufferPool->Pop(), PDiskSectorSize * BufferSizeSectors))
    {}

    ui64 BufferIdxFromOffset(ui64 innerOffset) const {
        return (innerOffset / (PDiskSectorSize * BufferSizeSectors)) % 2;
    }

    TSectorData *DataByOffset(ui64 offset) const {
        return DataByIdx(BufferIdxFromOffset(offset));
    }

    TSectorData *DataByIdx(ui32 idx) const {
        if (idx % 2) {
            return SectorB.Get();
        } else {
            return SectorA.Get();
        }
    }
};

TLogReader::TLogReader(bool isInitial,TPDisk *pDisk, TActorSystem * const actorSystem, const TActorId &replyTo, NPDisk::TOwner owner,
        TLogPosition ownerLogStartPosition, EOwnerGroupType ownerGroupType, TLogPosition position, ui64 sizeLimit,
        ui64 lastNonce, ui32 logEndChunkIdx, ui64 logEndSectorIdx, TReqId reqId,
        TVector<TLogChunkItem> &&chunksToRead, ui64 firstLsnToKeep, ui64 firstNonceToKeep, TVDiskID ownerVDiskId)
    : IsInitial(isInitial)
    , PDisk(pDisk)
    , PCtx(pDisk->PCtx)
    , ReplyTo(replyTo)
    , Owner(owner)
    , OwnerLogStartPosition(ownerLogStartPosition)
    , Position(position)
    , SizeLimit(sizeLimit)
    , Result(NActors::NewEvent<NPDisk::TEvReadLogResult>(
        NKikimrProto::ERROR, position, TLogPosition::Invalid(), false,
        pDisk->GetStatusFlags(owner, ownerGroupType), "", owner))
    , ChunkInfo(nullptr)
    , BufferSizeSectors(pDisk->BufferPool->GetBufferSize() / pDisk->Format.SectorSize)
    , Sector(new TDoubleBuffer(pDisk, BufferSizeSectors))
    , ChunkOwnerMap(IsInitial ? new TMap<ui32, TChunkState>() : nullptr)
    , State(ELogReaderState::PrepareToRead)
    , IsReplied(false)
    , LastGoodToWriteLogPosition{0, 0}
    , MaxNonce(lastNonce)
    , LastNonce(lastNonce)
    , LastDataNonce(lastNonce)
    , OnEndOfSplice(false)
    , OffsetInSector(0)
    , SetLastGoodToWritePosition(true)
    , ChunkIdx(0)
    , SectorIdx(0)
    , IsLastRecordHeaderValid(false)
    , FirstLsnToKeep(firstLsnToKeep)
    , FirstNonceToKeep(firstNonceToKeep)
    , OwnerVDiskId(ownerVDiskId)
    , IsLastRecordSkipped(true)
    , ResultSize(0)
    , LastRecordHeader(0, 0, 0)
    , LastRecordHeaderNonce(0)
    , LastRecordDataWritePosition(0)
    , EndSectorIdx(0)
    , ExpectedOffset(0)
    , LogEndChunkIdx(logEndChunkIdx)
    , LogEndSectorIdx(logEndSectorIdx)
    , ReqId(reqId)
    , ChunksToRead(std::move(chunksToRead))
    , CurrentChunkToRead(ChunksToRead.end())
    , ParseCommits(false) // Actual only if IsInitial
{
    Y_VERIFY_DEBUG(PCtx);
    Y_VERIFY_DEBUG_S(PCtx->ActorSystem == actorSystem, PCtx->PDiskLogPrefix);
    Y_VERIFY_S(PDisk->PDiskThread.Id() == TThread::CurrentThreadId(),
            PCtx->PDiskLogPrefix << "Constructor of TLogReader must be called from PDiskThread");
    AtomicIncrement(PDisk->InFlightLogRead);

    // If there was no log chunks when SysLog was written FirstLogChunkToParseCommits is equals to LogHeadChunkIdx
    ParseCommits = PDisk->FirstLogChunkToParseCommits == PDisk->SysLogRecord.LogHeadChunkIdx;

    auto printChunks = [&]() {
        TStringStream ss;
        ss << SelfInfo() << " ChunksToRead# [";
        bool first = true;
        for (auto item : ChunksToRead) {
            ss << (first ? first = false, "" : " ");
            if (item.IsPreviousChunkDropped) {
                ss << "- ";
            }
            if (item.IsPreviousChunkCut) {
                ss << "x ";
            }
            ss << item.ChunkIdx;
        }
        ss << "]";
        return ss.Str();
    };

    YDB_LOG_P_LOG(PRI_INFO, SelfInfo(),
        {"marker", "BPD01"},
        {"chunksToRead", printChunks()});
}

TLogReader::~TLogReader() {
    AtomicDecrement(PDisk->InFlightLogRead);
}

void TLogReader::Exec(ui64 offsetRead, TVector<ui64> &badOffsets, TActorSystem *actorSystem) {
    Y_UNUSED(actorSystem);
    TGuard<TMutex> guard(ExecMutex);
    if (IsReplied.load()) {
        return;
    }
    TDiskFormat &format = PDisk->Format;
    if (badOffsets.size()) {
        bool isOk = RegisterBadOffsets(badOffsets);
        if (!isOk) {
            YDB_LOG_P_LOG(PRI_ERROR, "Log is damaged and unrecoverable",
                {"marker", "BPD01"});

            ReplyError();
            return;
        }
    }
    ui64 idxRead = Sector->BufferIdxFromOffset(offsetRead);
    ui64 idxExpected = Sector->BufferIdxFromOffset(ExpectedOffset);
    Sector->DataByIdx(idxRead)->IsScheduled = false;

    if (idxRead != idxExpected && Sector->DataByIdx(idxExpected)->IsScheduled) {
        return;
    }

    Sector->DataByIdx(idxRead)->SetOffset(ExpectedOffset);

    while (true) {
        switch(State) {
        case ELogReaderState::PrepareToRead:
            if (PrepareToRead()) {
                return; // Already replied
            }
            State = ELogReaderState::NewLogChunk;
            break;
        case ELogReaderState::NewLogChunk:
            if (ChunkIdx == 0) {
                if (IsInitial) {
                    YDB_LOG_P_LOG(PRI_NOTICE, "In case ELogReaderState::NewLogChunk got new chunk",
                        {"marker", "LR014"},
                        {"selfInfo", SelfInfo()},
                        {"chunkIdx", ChunkIdx},
                        {"lastGoodToWriteLogPosition", LastGoodToWriteLogPosition});
                } else {
                    Y_FAIL_S(SelfInfo() << " File# " << __FILE__ << " Line# " << __LINE__);
                }

                ReplyOk();
                return; // Already replied
            }
            if (IsInitial) {
                PDisk->LogChunks.push_back(TLogChunkInfo(ChunkIdx, (ui32)PDisk->OwnerData.size()));
                *PDisk->Mon.LogChunks = PDisk->LogChunks.size();
                ChunkInfo = &PDisk->LogChunks.back();
                ChunkInfo->IsEndOfSplice = std::exchange(OnEndOfSplice, false);
                if (PDisk->LogChunks.size() > 1) {
                    auto last = PDisk->LogChunks.rbegin();
                    // May be set in NonceJump record processing, and if so it should not be changed
                    if (!last->DesiredPrevChunkLastNonce) {
                        YDB_LOG_P_LOG(PRI_INFO, "In case ELogReaderState::NewLogChunk strange. changing",
                            {"marker", "LR015"},
                            {"selfInfo", SelfInfo()},
                            {"desiredPrevChunkLastNonce", last->DesiredPrevChunkLastNonce},
                            {"nextChunkLastNonce", std::next(last)->LastNonce});
                        last->DesiredPrevChunkLastNonce = std::next(last)->LastNonce;
                    }
                }
                UpdateNewChunkInfo(ChunkIdx, {});
            }
            State = ELogReaderState::ScheduleForwardReads;
            break;
        case ELogReaderState::ScheduleForwardReads:
        {
            if (SectorIdx >= EndSectorIdx) {
                // Read next chunk reference
                if (IsInitial) {
                    UpdateLastGoodToWritePosition();

                    ui64 offset = format.Offset(ChunkIdx, SectorIdx);
                    ui64 idxToRead = Sector->BufferIdxFromOffset(offset);
                    TSectorData *data = Sector->DataByIdx(idxToRead);
                    if (!data->IsScheduled) {
                        State = ELogReaderState::TryProceedNextChunk;
                        ExpectedOffset = offset;
                        if (!data->SetOffset(offset)) {
                            ReleaseUsedBadOffsets();
                            ScheduleReadAsync(*data, ReplicationFactor);
                            return; // Continue when the next sector arrives
                        }
                        idxRead = idxToRead;
                        break;
                    }
                    ExpectedOffset = offset;
                    ReleaseUsedBadOffsets();
                    State = ELogReaderState::ScheduleForwardReads;
                    return; // Continue when the next sector arrives
                } else {
                    ++CurrentChunkToRead;
                    if (CurrentChunkToRead == ChunksToRead.end()) {
                        ReplyOk();
                        return; // Already replied
                    }
                    SwitchToChunk(CurrentChunkToRead->ChunkIdx);
                    if (CurrentChunkToRead->IsPreviousChunkDropped || CurrentChunkToRead->IsPreviousChunkCut) {
                        IsLastRecordSkipped = true; // There are gaps in the log!
                        IsLastRecordHeaderValid = false;
                    }
                    State = ELogReaderState::ScheduleForwardReads;
                }
            }
            UpdateLastGoodToWritePosition();
            ui64 offset = format.Offset(ChunkIdx, SectorIdx);
            ExpectedOffset = offset;

            ui64 idxToRead = Sector->BufferIdxFromOffset(offset);
            TSectorData *data = Sector->DataByIdx(idxToRead);
            if (data->IsScheduled) {
                ReleaseUsedBadOffsets();
                ScheduleForward(offset);
                State = ELogReaderState::ScheduleForwardReads;
                return; // Continue when the next sector arrives
            }
            State = ELogReaderState::ProcessAlreadyReadSectors;
            if (!data->SetOffset(offset)) {
                ui64 sectorsToRead = Min(EndSectorIdx - SectorIdx + ReplicationFactor, (ui64)BufferSizeSectors);
                ReleaseUsedBadOffsets();
                ScheduleReadAsync(*data, sectorsToRead);
                ScheduleForward(offset);
                return; // Continue when the next sector arrives
            }
            if (idxRead != idxToRead) {
                ScheduleForward(offset);
            }
            idxRead = idxToRead;
            break;
        }
        case ELogReaderState::ProcessAlreadyReadSectors:
        {
            ui64 sizeToProcess = (ui64)format.SectorSize;
            TSectorData *data = Sector->DataByIdx(idxRead);
            Y_VERIFY_S(data->IsAvailable(sizeToProcess), PCtx->PDiskLogPrefix);
            bool isEndOfLog = ProcessSectorSet(data);
            data->SetOffset(data->Offset + sizeToProcess);
            if (isEndOfLog) {
                return; // Nothing to read
            }
            State = ELogReaderState::ScheduleForwardReads;
            break;
        }
        case ELogReaderState::TryProceedNextChunk:
        {
            ui64 sectorsToProcess = format.IsErasureEncodeNextChunkReference() ?  ReplicationFactor : 1;
            ui64 sizeToProcess = format.SectorSize * sectorsToProcess;
            TSectorData *data = Sector->DataByIdx(idxRead);
            if (!data->IsAvailable(sizeToProcess)) {
                ui64 offset = format.Offset(ChunkIdx, SectorIdx);
                ExpectedOffset = offset;
                data->SetOffset(offset);
                ScheduleReadAsync(*data, sectorsToProcess);
                return; // Continue when the next sector arrives
            }
            if (ProcessNextChunkReference(*data)) {
                return; // There is no next chunk, already replied
            }
            State = ELogReaderState::NewLogChunk;
            break;
        }
        default:
            Y_ABORT("unexpected case");
            break;
        }
    }// while (true)
}

void TLogReader::NotifyError(ui64 offsetRead, TString& errorReason) {
    TGuard<TMutex> guard(ExecMutex);
    if (IsReplied.load()) {
        return;
    }

    Result->ErrorReason = errorReason;

    YDB_LOG_P_LOG(PRI_ERROR, "Error reading log",
        {"marker", "BPD01"},
        {"offset", offsetRead});

    ReplyError();
}

TString TLogReader::SelfInfo() {
    TStringStream ss;
    ss << PCtx->PDiskLogPrefix
        << "LogReader"
        << " IsInitial# " << IsInitial;
    if (!IsInitial) {
        ss << " Owner# " << ui32(Owner)
            << " VDiskId# " << OwnerVDiskId.ToStringWOGeneration();
    }
    ss << " ChunkIdx# " << ChunkIdx
        << " SectorIdx# " << SectorIdx
        << " OffsetInSector# " << OffsetInSector;
    return ss.Str();
}

bool TLogReader::PrepareToRead() {
    TDiskFormat &format = PDisk->Format;
    if (Position == TLogPosition::Invalid()) {
        Y_VERIFY_S(!IsInitial, PCtx->PDiskLogPrefix);
        ReplyOk();
        return true;
    }
    if (Position == TLogPosition{0, 0}) {
        if (IsInitial) {
            Position = PDisk->LogPosition(PDisk->SysLogRecord.LogHeadChunkIdx, 0, 0);
        } else {
            if (ChunksToRead.size() == 0) {
                ReplyOk();
                return true;
            }
            if (OwnerLogStartPosition != TLogPosition{0, 0}) {
                ui32 startChunkIdx = OwnerLogStartPosition.ChunkIdx;
                Y_VERIFY_S(startChunkIdx == ChunksToRead[0].ChunkIdx, PCtx->PDiskLogPrefix);
                Position = OwnerLogStartPosition;
            } else {
                Position = PDisk->LogPosition(ChunksToRead[0].ChunkIdx, 0, 0);
            }
            CurrentChunkToRead = ChunksToRead.begin();
        }
        ChunkIdx = Position.ChunkIdx;
    } else {
        ChunkIdx = Position.ChunkIdx;
        if (!IsInitial) {
            auto keepIt = ChunksToRead.begin();
            while (keepIt != ChunksToRead.end() && keepIt->ChunkIdx != ChunkIdx) {
                ++keepIt;
            }
            ChunksToRead.erase(ChunksToRead.begin(), keepIt);
            if (ChunksToRead.size() == 0) {
                YDB_LOG_P_LOG(PRI_ERROR, "No chunks to read log",
                    {"marker", "BPD01"});
                ReplyError();
                return true;
            }
            CurrentChunkToRead = ChunksToRead.begin();
        }
    }
    EndSectorIdx = PDisk->UsableSectorsPerLogChunk();
    ui64 noErasureSectorIdx = Position.OffsetInChunk / format.SectorSize;
    // TODO(cthulhu): Check that Position format can be used with 16 TB HDD
    SectorIdx = noErasureSectorIdx;
    OffsetInSector = Position.OffsetInChunk - noErasureSectorIdx * format.SectorSize;

    LastGoodToWriteLogPosition = Position;

    if (!IsInitial && ChunkIdx == LogEndChunkIdx && SectorIdx >= LogEndSectorIdx) {
        ReplyOk();
        return true;
    }

    return false;
}

void TLogReader::ScheduleForward(ui64 offset) {
    ui64 sectorsToRead = Min((ui64)EndSectorIdx - SectorIdx + ReplicationFactor, (ui64)BufferSizeSectors);
    ui64 nextSectorIdx = SectorIdx + sectorsToRead;
    if (nextSectorIdx < EndSectorIdx + ReplicationFactor) {
        offset += (ui64)sectorsToRead * (ui64)PDisk->Format.SectorSize;
        sectorsToRead = Min((ui64)EndSectorIdx - nextSectorIdx + ReplicationFactor, (ui64)BufferSizeSectors);

        TSectorData *data = Sector->DataByOffset(offset);
        if (!data->IsScheduled && !data->SetOffset(offset)) {
            ScheduleReadAsync(*data, sectorsToRead);
        }
    }
}

void TLogReader::UpdateLastGoodToWritePosition() {
    // SET ? Initial ?
    if (IsInitial || SetLastGoodToWritePosition) {
        // TODO: consider fixing offset in sector!
        LastGoodToWriteLogPosition = PDisk->LogPosition(ChunkIdx, SectorIdx + 0, OffsetInSector);
        if (IsInitial) {
            PDisk->InitialPreviousNonce = MaxNonce;
        }
        SetLastGoodToWritePosition = false;
    }
}

void TLogReader::LogRawData(ui8* data, ui64 size, TString info) {
    TStringStream str;
    ui64 lineSize = 20;
    ui64 lines = size / lineSize;
    str << info << Endl;
    str << "    : ";
    for (ui64 columnIdx = 0; columnIdx < lineSize; ++columnIdx) {
        str << Sprintf("%04" PRIu64 " ", (ui64)columnIdx);
    }
    str << Endl;
    for (ui64 lineIdx = 0; lineIdx < lines; ++lineIdx) {
        ui64 columns = (size - lineIdx * lineSize < lineSize) ? size % lineSize : lineSize;
        str << Sprintf("%04" PRIu64 ": ", (ui64)(lineIdx * lineSize));
        for (ui64 columnIdx = 0; columnIdx < columns; ++columnIdx) {
            ui64 byteIdx = lineIdx * lineSize + columnIdx;
            ui8 c = data[byteIdx];
            str << Sprintf("%02" PRIx64 "_%c ", (ui64)c, c >= ' ' && c <= 'z' ? (char)c : '?');
        }
        str << Endl;
    }
    Cerr << str.Str();
}

void TLogReader::ProcessLogPageTerminator(ui8 *data, ui32 sectorPayloadSize) {
    // log terminator offset in sector = OffsetInSector
    // The rest of the sector contains no data.
    auto *firstPageHeader = reinterpret_cast<TFirstLogPageHeader*>(data);
    ui32 sizeLeft = sectorPayloadSize - OffsetInSector;
    Y_VERIFY_S(firstPageHeader->Size + sizeof(TFirstLogPageHeader) == sizeLeft, PCtx->PDiskLogPrefix);
    OffsetInSector += sizeLeft;
    SetLastGoodToWritePosition = true;
}

void TLogReader::ProcessLogPageNonceJump2(ui8 *data, const ui64 previousNonce, const ui64 previousDataNonce) {
    auto *nonceJumpLogPageHeader2 = reinterpret_cast<TNonceJumpLogPageHeader2*>(data);
    OffsetInSector += sizeof(TNonceJumpLogPageHeader2);

    if (IsInitial) {
        PDisk->LastNonceJumpLogPageHeader2 = *nonceJumpLogPageHeader2;

        const ui64 headerPrevNonce = ReadUnaligned<ui64>(&nonceJumpLogPageHeader2->PreviousNonce);

        if (SectorIdx == 0) {
            YDB_LOG_P_LOG(PRI_WARN, "Nonce jump2",
                {"marker", "LR016"},
                {"selfInfo", SelfInfo()},
                {"isEndOfSplice", ChunkInfo->IsEndOfSplice},
                {"replacing", ChunkInfo->DesiredPrevChunkLastNonce},
                {"with", headerPrevNonce});


            if (ChunkInfo->IsEndOfSplice) {
                // NonceJump can't be interpreted the usual way
                ChunkInfo->DesiredPrevChunkLastNonce = headerPrevNonce;
            } else {
                // For future log splices DesiredPrevChunkLastNonce should be equal to expected in NonceJump record
                ChunkInfo->DesiredPrevChunkLastNonce = headerPrevNonce;
            }
        }

        // TODO: Investigate / process error the proper way here.
        if (previousNonce > headerPrevNonce && previousDataNonce > headerPrevNonce) {
            // We just came across an outdated nonce jump. This means the end of the log.
            YDB_LOG_P_LOG(PRI_WARN, "ReplyOk",
                {"marker", "LR001"},
                {"selfInfo", SelfInfo()},
                {"currentSectorIdx", SectorIdx},
                {"previousNonce", previousNonce},
                {"previousDataNonce", previousDataNonce},
                {"headerPreviousNonce", headerPrevNonce},
                {"lastGoodToWriteLogPosition", LastGoodToWriteLogPosition});
            ReplyOk();
            return;
        } else if (previousNonce < headerPrevNonce && previousDataNonce < headerPrevNonce) {
            TStringStream str;
            str << PCtx->PDiskLogPrefix
                << "previousNonce# " << previousNonce
                << " and previousDataNonce# " << previousDataNonce
                << " != header->PreviousNonce# " << headerPrevNonce
                << " OffsetInSector# " << OffsetInSector
                << " sizeof(TNonceJumpLogPageHeader)# " << sizeof(TNonceJumpLogPageHeader2)
                << " chunkIdx# " << ChunkIdx
                << " sectorIdx# " << SectorIdx
                << " header# " << nonceJumpLogPageHeader2->ToString(false)
                << Endl;
            Y_FAIL_S(str.Str());
        }
    } else if (ChunkIdx == LogEndChunkIdx && SectorIdx >= LogEndSectorIdx) {
        YDB_LOG_P_LOG(PRI_DEBUG, "ReplyOk, marker LR003",
            {"marker", "BPD01"},
            {"selfInfo", SelfInfo()},
            {"logEndChunkIdx", LogEndChunkIdx},
            {"logEndSectorId", LogEndSectorIdx});
        ReplyOk();
        return;
    }

    SetLastGoodToWritePosition = true;
    IsLastRecordSkipped = false;
    IsLastRecordHeaderValid = false;
}

void TLogReader::ProcessLogPageNonceJump1(ui8 *data, const ui64 previousNonce) {
    auto *nonceJumpLogPageHeader1 = reinterpret_cast<TNonceJumpLogPageHeader1*>(data);
    OffsetInSector += sizeof(TNonceJumpLogPageHeader1);
    if (IsInitial) {
        // TODO: Investigate / process error the proper way here.
        if (previousNonce > nonceJumpLogPageHeader1->PreviousNonce) {
            // We just came across an outdated nonce jump. This means the end of the log.
            YDB_LOG_P_LOG(PRI_NOTICE, "In ProcessLogPageNonceJump1 got previousNonce > nonceJumpLogPageHeader1->PreviousNonce",
                {"marker", "LR017"},
                {"selfInfo", SelfInfo()},
                {"previousNonce", previousNonce},
                {"headerPreviousNonce", nonceJumpLogPageHeader1->PreviousNonce},
                {"lastGoodToWriteLogPosition", LastGoodToWriteLogPosition});
            ReplyOk();
            return;
        }
        Y_VERIFY_S(previousNonce == nonceJumpLogPageHeader1->PreviousNonce, PCtx->PDiskLogPrefix
                << "previousNonce# " << (ui64)previousNonce
                << " != header->PreviousNonce# " << (ui64)nonceJumpLogPageHeader1->PreviousNonce
                << " OffsetInSector# " << (ui64)OffsetInSector
                << " sizeof(TNonceJumpLogPageHeader1)# " << (ui64)sizeof(TNonceJumpLogPageHeader1)
                << " chunkIdx# " << (ui64)ChunkIdx
                << " sectorIdx# " << (ui64)SectorIdx);
    }

    if (!IsInitial && ChunkIdx == LogEndChunkIdx && SectorIdx >= LogEndSectorIdx) {
        ReplyOk();
        return;
    }

    SetLastGoodToWritePosition = true;
    IsLastRecordSkipped = false;
    IsLastRecordHeaderValid = false;
}

bool TLogReader::ProcessSectorSet(TSectorData *sector) {
    TDiskFormat &format = PDisk->Format;
    UpdateLastGoodToWritePosition();

    const ui64 magic = format.MagicLogChunk;
    TSectorRestorator restorator(false, LogErasureDataParts, false, format, PCtx.get(), &PDisk->Mon,
        PDisk->BufferPool.Get(), {});
    restorator.Restore(sector->GetData(), sector->Offset, magic, LastNonce, Owner);

    if (!restorator.GoodSectorFlags) {
        if (IsInitial) {
            YDB_LOG_P_LOG(PRI_NOTICE, "In ProcessSectorSet got !restorator.GoodSectorFlags",
                {"marker", "LR018"},
                {"selfInfo", SelfInfo()},
                {"lastGoodToWriteLogPosition", LastGoodToWriteLogPosition});
        } else {
            bool outsideLogEnd = ChunkIdx == LogEndChunkIdx && SectorIdx >= LogEndSectorIdx;

            if (!outsideLogEnd) {
                // If read invalid data from the log (but not outside this owner's log bounds), check if the owner is on quarantine.
                TGuard<TMutex> guard(PDisk->StateMutex);
                TOwnerData &ownerData = PDisk->OwnerData[Owner];

                if (ownerData.OnQuarantine) {
                    YDB_LOG_P_LOG(PRI_WARN, "In ProcessSectorSet got !restorator.GoodSectorFlags with owner on quarantine",
                        {"marker", "LR019"},
                        {"selfInfo", SelfInfo()},
                        {"logEndChunkIdx", LogEndChunkIdx},
                        {"logEndSectorIdx", LogEndSectorIdx});
                    ReplyOk();
                    return true;
                }
            }

            Y_VERIFY_S(outsideLogEnd, SelfInfo()
                    << " File# " << __FILE__
                    << " Line# " << __LINE__
                    << " LogEndChunkIdx# " << LogEndChunkIdx
                    << " LogEndSectorIdx# " << LogEndSectorIdx);

            if (outsideLogEnd) {
                // It's ok.
                YDB_LOG_P_LOG(PRI_WARN, "In ProcessSectorSet got !restorator.GoodSectorFlags outside the LogEndSector",
                    {"marker", "LR004"},
                    {"selfInfo", SelfInfo()},
                    {"logEndChunkIdx", LogEndChunkIdx},
                    {"logEndSectorIdx", LogEndSectorIdx});
            }
        }

        ReplyOk();
        return true;
    }
    {
        UpdateLastGoodToWritePosition();
        if (!(restorator.GoodSectorFlags & 1)) {
            if (IsInitial) {
                YDB_LOG_P_LOG(PRI_NOTICE, "In ProcessSectorSet got !(restorator.GoodSectorFlags & 1)",
                    {"marker", "LR005"},
                    {"selfInfo", SelfInfo()},
                    {"goodSectorFlags", restorator.GoodSectorFlags},
                    {"lastGoodToWriteLogPosition", LastGoodToWriteLogPosition});
            } else {
                Y_VERIFY_S(ChunkIdx == LogEndChunkIdx && SectorIdx >= LogEndSectorIdx, SelfInfo()
                        << " LogEndChunkIdx# " << LogEndChunkIdx
                        << " LogEndSectorIdx# " << LogEndSectorIdx);
            }
            ReplyOk();
            return true;
        }

        ui8* rawSector = sector->GetData();
        TDataSectorFooter *sectorFooter = (TDataSectorFooter*)
            (rawSector + format.SectorSize - sizeof(TDataSectorFooter));

        YDB_LOG_P_LOG(PRI_DEBUG, SelfInfo(),
            {"marker", "LR020"},
            {"currentSectorIdx", SectorIdx},
            {"sectorNonce", sectorFooter->Nonce});

        ui64 previousNonce = std::exchange(LastNonce, sectorFooter->Nonce);
        ui64 previousDataNonce = std::exchange(LastDataNonce, sectorFooter->Nonce);
        if (LastNonce > MaxNonce) {
            MaxNonce = LastNonce;
        }
        if (IsInitial) {
            if (ChunkInfo->FirstNonce == 0) {
                ChunkInfo->FirstNonce = sectorFooter->Nonce;
            }
            ChunkInfo->LastNonce = sectorFooter->Nonce;
        }

        ui8 *data = rawSector;
        // Decrypt data
        TPDiskStreamCypher cypher(sectorFooter->IsEncrypted());
        cypher.SetKey(PDisk->Format.LogKey);
        cypher.StartMessage(sectorFooter->Nonce);
        cypher.InplaceEncrypt(data, format.SectorSize - ui32(sizeof(TDataSectorFooter)));
        PDisk->CheckLogCanary(rawSector, ChunkIdx, SectorIdx);

        ui32 maxOffsetInSector = format.SectorPayloadSize() - ui32(sizeof(TFirstLogPageHeader));
        while (OffsetInSector <= maxOffsetInSector) {
            TLogPageHeader *pageHeader = (TLogPageHeader*)(data + OffsetInSector);
            Y_VERIFY_S(pageHeader->Version == PDISK_DATA_VERSION, PCtx->PDiskLogPrefix
                << "incompatible log page header version: " << (ui32)pageHeader->Version
                << " (expected: " << (ui32)PDISK_DATA_VERSION << ") at chunk " << (ui32)ChunkIdx
                << " SectorIdx: " << (ui32)SectorIdx << " Sector: 0"
                << " Offset in sector: " << (ui32)OffsetInSector
                << " A: %" << (ui32)pageHeader->A << " B: %" << (ui32)pageHeader->B);

            if (pageHeader->Flags & LogPageTerminator) {
                ProcessLogPageTerminator(data + OffsetInSector, format.SectorPayloadSize());
                continue;
            }
            if (pageHeader->Flags & LogPageNonceJump2) {
                if (IsInitial) {
                    YDB_LOG_P_LOG(PRI_INFO, "In ProcessSectorSet saw LogPageNonceJump2, before processing",
                        {"marker", "LR006"},
                        {"selfInfo", SelfInfo()},
                        {"lastNonce", LastNonce},
                        {"lastDataNonce", LastDataNonce},
                        {"previousNonce", previousNonce},
                        {"previousDataNonce", previousDataNonce},
                        {"lastGoodToWriteLogPosition", LastGoodToWriteLogPosition},
                        {"chunkLastNonce", ChunkInfo->LastNonce});
                }

                ProcessLogPageNonceJump2(data + OffsetInSector, previousNonce, previousDataNonce);
                if (IsInitial) {
                    YDB_LOG_P_LOG(PRI_INFO, "In ProcessSectorSet saw LogPageNonceJump2, afer processing",
                        {"marker", "LR007"},
                        {"selfInfo", SelfInfo()},
                        {"lastNonce", LastNonce},
                        {"lastDataNonce", LastDataNonce},
                        {"previousNonce", previousNonce},
                        {"previousDataNonce", previousDataNonce},
                        {"lastGoodToWriteLogPosition", LastGoodToWriteLogPosition},
                        {"chunkLastNonce", ChunkInfo->LastNonce});
                }
                if (IsReplied.load()) {
                    return true;
                }
                continue;
            }
            if (pageHeader->Flags & LogPageNonceJump1) {
                ProcessLogPageNonceJump1(data + OffsetInSector, previousNonce);
                if (IsReplied.load()) {
                    return true;
                }
                continue;
            }

            if (IsInitial && previousNonce != 0) {
                if (SectorIdx == 0) {
                    if (OffsetInSector == 0) {
                        // Mark the desired prev chunk nonce so that splicing the log works as intended
                        ChunkInfo->DesiredPrevChunkLastNonce = previousNonce;
                    }

                    if (LastNonce != previousNonce + 1) {
                        YDB_LOG_P_LOG(PRI_NOTICE, "In ProcessSectorSet got LastNonce != previousNonce + 1",
                            {"marker", "LR008"},
                            {"selfInfo", SelfInfo()},
                            {"lastNonce", LastNonce},
                            {"previousNonce", previousNonce},
                            {"lastGoodToWriteLogPosition", LastGoodToWriteLogPosition},
                            {"chunkIsEndOfSplice", ChunkInfo->IsEndOfSplice});

                        Y_VERIFY_S(!ChunkInfo->IsEndOfSplice, SelfInfo() <<
                                " Unexpectedly got LastNonce != previosNonce + 1 at Sector0 at the EndOfSplice"
                                << " LastNonce# " << LastNonce
                                << " previousNonce# " << previousNonce
                                << " LastGoodToWriteLogPosition# " << LastGoodToWriteLogPosition
                                << " ChunkInfo->IsEndOfSplice# " << ChunkInfo->IsEndOfSplice
                                << " Marker# LR009");

                        ReplyOk();
                        return true;
                    }
                } else {
                    if (LastNonce != previousNonce + 1) {
                        YDB_LOG_P_LOG(PRI_NOTICE, "In ProcessSectorSet got LastNonce != previousNonce + 1",
                            {"marker", "LR010"},
                            {"selfInfo", SelfInfo()},
                            {"lastNonce", LastNonce},
                            {"previousNonce", previousNonce},
                            {"lastGoodToWriteLogPosition", LastGoodToWriteLogPosition},
                            {"chunkIsEndOfSplice", ChunkInfo->IsEndOfSplice});

                        Y_VERIFY_S(!ChunkInfo->IsEndOfSplice, SelfInfo() <<
                                " Unexpectedly got LastNonce != previosNonce + 1 at the EndOfSplice"
                                << " LastNonce# " << LastNonce
                                << " previousNonce# " << previousNonce
                                << " LastGoodToWriteLogPosition# " << LastGoodToWriteLogPosition
                                << " ChunkInfo->IsEndOfSplice# " << ChunkInfo->IsEndOfSplice
                                << " Marker# LR011");

                        ReplyOk();
                        return true;
                    }
                }
            }

            if (pageHeader->Flags & LogPageFirst) {
                TFirstLogPageHeader *firstPageHeader = (TFirstLogPageHeader*)(data + OffsetInSector);
                OffsetInSector += sizeof(TFirstLogPageHeader);
                // TODO(cthulhu): ReplyError() and return true;
                Y_VERIFY_S(!IsLastRecordHeaderValid, SelfInfo() <<
                        " LogPageNonceJump must be the first record after the last abrupt log termination");
                if (IsInitial || firstPageHeader->LogRecordHeader.OwnerId == Owner) {
                    if (IsInitial) {
                        FirstNonceToKeep = (ui64)-1;
                        FirstLsnToKeep = (ui64)-1;
                        TGuard<TMutex> guard(PDisk->StateMutex);
                        ui32 recordOwnerId = firstPageHeader->LogRecordHeader.OwnerId;
                        TOwnerData &ownerData = PDisk->OwnerData[recordOwnerId];
                        if (ownerData.VDiskId != TVDiskID::InvalidId) {
                            FirstLsnToKeep = ownerData.CurrentFirstLsnToKeep;
                            FirstNonceToKeep = PDisk->SysLogFirstNoncesToKeep.FirstNonceToKeep[recordOwnerId];
                            if (ownerData.LogStartPosition == TLogPosition{0, 0}) {
                                ownerData.LogStartPosition = PDisk->LogPosition(ChunkIdx, SectorIdx,
                                    OffsetInSector - sizeof(TFirstLogPageHeader));
                                TStringStream str;
                                str << "(B) Initial ownerId# " << (ui32)recordOwnerId
                                    << " set LogStartPosition# " << ownerData.LogStartPosition
                                    << " FirstNonceToKeep# " << FirstNonceToKeep << Endl;
                                YDB_LOG_P_LOG(PRI_DEBUG, "(B) Initial",
                                    {"marker", "BPD01"},
                                    {"selfInfo", SelfInfo()},
                                    {"ownerId", (ui32)recordOwnerId},
                                    {"logStartPosition", ownerData.LogStartPosition},
                                    {"firstNonceToKeep", FirstNonceToKeep});
                            }
                        }
                    }
                    if (sectorFooter->Nonce < FirstNonceToKeep ||
                            firstPageHeader->LogRecordHeader.OwnerLsn < FirstLsnToKeep) {
                        IsLastRecordSkipped = true;
                        OffsetInSector += firstPageHeader->Size;
                        continue;
                    }
                    if (!IsInitial) {
                        ResultSize += firstPageHeader->DataSize;
                        if (ResultSize > SizeLimit && ResultSize != firstPageHeader->DataSize) {
                            OffsetInSector -= sizeof(TFirstLogPageHeader);
                            ReplyOkInTheMiddle();
                            return true;
                        }
                    }
                    IsLastRecordSkipped = false;
                    LastRecordHeader = firstPageHeader->LogRecordHeader;
                    LastRecordHeaderNonce = sectorFooter->Nonce;
                    IsLastRecordHeaderValid = true;
                    LastRecordData = TString::Uninitialized(firstPageHeader->DataSize);
                    Y_VERIFY_S(firstPageHeader->Size <= LastRecordData.size(), PCtx->PDiskLogPrefix);
                    memcpy((void*)LastRecordData.data(), data + OffsetInSector, firstPageHeader->Size);
                    LastRecordDataWritePosition = firstPageHeader->Size;
                } else {
                    IsLastRecordSkipped = true;
                }
                OffsetInSector += firstPageHeader->Size;
            } else {
                OffsetInSector += sizeof(TLogPageHeader);
                if (IsLastRecordSkipped) {
                    OffsetInSector += pageHeader->Size;
                    continue;
                }
                if (!IsLastRecordHeaderValid) {
                    Y_FAIL_S(SelfInfo() << " Last record header is corrupted."
                            << " Invalid last record, then middle of record."
                            << " IsLastRecordSkipped# " << IsLastRecordSkipped
                            << " OffsetInSector# " << OffsetInSector
                            << " LastRecordDataWritePosition# " << LastRecordDataWritePosition
                            << " pageHeader->Size# " << pageHeader->Size
                            << " LastRecordData.Size()# " << LastRecordData.size()
                            << " LastRecordHeaderNonce# " << LastRecordHeaderNonce
                            << " sectorFooter->Nonce# " << sectorFooter->Nonce
                            << " LastRecordHeader.OwnerId# " << LastRecordHeader.OwnerId
                            << " LastRecordHeader.OwnerLsn# " << LastRecordHeader.OwnerLsn
                            << " pageHeader# " << pageHeader->ToString()
                            << Endl);

                    // TODO: skip the incorrect entry gracefully?  ReplyError() and return true
                }
                if (IsInitial || LastRecordHeader.OwnerId == Owner) {
                    void* destination = (void*)((ui8*)LastRecordData.data() + LastRecordDataWritePosition);
                    if (LastRecordDataWritePosition + pageHeader->Size > LastRecordData.size()) {
                        Y_FAIL_S(SelfInfo() << " Last record header is corrupted! Size mismatch."
                            << " IsLastRecordSkipped# " << IsLastRecordSkipped
                            << " OffsetInSector# " << OffsetInSector
                            << " LastRecordDataWritePosition# " << LastRecordDataWritePosition
                            << " pageHeader->Size# " << pageHeader->Size
                            << " LastRecordData.Size()# " << LastRecordData.size()
                            << " LastRecordHeaderNonce# " << LastRecordHeaderNonce
                            << " sectorFooter->Nonce# " << sectorFooter->Nonce
                            << " LastRecordHeader.OwnerId# " << LastRecordHeader.OwnerId
                            << " LastRecordHeader.OwnerLsn# " << LastRecordHeader.OwnerLsn
                            << " pageHeader# " << pageHeader->ToString()
                            << Endl);
                    }
                    memcpy(destination, data + OffsetInSector, pageHeader->Size);
                    LastRecordDataWritePosition += pageHeader->Size;
                }
                OffsetInSector += pageHeader->Size;
            }
            if (IsInitial && IsLastRecordHeaderValid) {
                TGuard<TMutex> guard(PDisk->StateMutex);
                if (LastRecordHeaderNonce >=
                        PDisk->SysLogFirstNoncesToKeep.FirstNonceToKeep[LastRecordHeader.OwnerId]) {
                    TLogChunkInfo &info = *ChunkInfo;
                    info.RegisterLogSector<true>(LastRecordHeader.OwnerId, LastRecordHeader.OwnerLsn);
                }
            }
            if (IsLastRecordHeaderValid && (pageHeader->Flags & LogPageLast)) {
                // Log page last
                SetLastGoodToWritePosition = true;

                IsLastRecordHeaderValid = false;
                Y_VERIFY_S(LastRecordDataWritePosition == LastRecordData.size(),
                    SelfInfo() << " LastRecordDataWritePosition# " << LastRecordDataWritePosition
                    << " LastRecordData.size()# " << LastRecordData.size()
                    << " pageHeader->Size# " << pageHeader->Size
                    << " pageHeader->Flags# " << ui64(pageHeader->Flags)
                    << " OffsetInSector# " << OffsetInSector
                    << " maxOffsetInSector# " << maxOffsetInSector
                    << " rawSector# " << (void*)rawSector
                    << " IsLastRecordSkipped# " << IsLastRecordSkipped
                    << " LastRecordHeaderNonce# " << LastRecordHeaderNonce
                    << " sectorFooter->Nonce# " << sectorFooter->Nonce
                    << " LastRecordHeader.OwnerId# " << LastRecordHeader.OwnerId
                    << " LastRecordHeader.OwnerLsn# " << LastRecordHeader.OwnerLsn
                    << " pageHeader# " << pageHeader->ToString());

                if (!PDisk->ProcessReadLogRecord(LastRecordHeader, LastRecordData, Owner, sectorFooter->Nonce,
                        Result.get(), ChunkOwnerMap.Get(), IsInitial, ParseCommits)) {
                    YDB_LOG_P_LOG(PRI_ERROR, Result->ErrorReason,
                        {"marker", "BPD103"});
                    ReplyError();
                    return true;
                }
                LastRecordData = TString();
            }
        }// while OffsetInSector <= maxOffsetInSector

        OffsetInSector = 0;
    }
    ++SectorIdx;
    return false;
}

void TLogReader::ReplyOk() {
    {
        TPDiskHashCalculator hasher;
        TGuard<TMutex> guard(PDisk->StateMutex);
        if (!IsInitial) {
            TOwnerData &ownerData = PDisk->OwnerData[Owner];
            if (OwnerVDiskId != TVDiskID::InvalidId &&
                    ownerData.LogRecordsInitiallyRead &&
                    !ownerData.LogRecordsConsequentlyRead) {
                TStringStream str;
                str << PCtx->PDiskLogPrefix
                    << "LogRecordsConsequentlyRead# " << ownerData.LogRecordsConsequentlyRead
                    << " LogRecordsInitiallyRead# " << ownerData.LogRecordsInitiallyRead;
                Y_FAIL_S(str.Str());
            }
            // End of log reached
            if (OwnerVDiskId != TVDiskID::InvalidId) {
                ADD_RECORD_WITH_TIMESTAMP_TO_OPERATION_LOG(ownerData.OperationLog, "Has read the whole log, OwnerId# " << Owner);
                ownerData.HasReadTheWholeLog = true;
            }
        }
    }

    Result->Status = NKikimrProto::OK;
    Result->NextPosition = IsInitial ? LastGoodToWriteLogPosition : TLogPosition::Invalid();
    Result->IsEndOfLog = true;
    if (IsInitial) {
        Result->LastGoodChunkIdx = ChunkIdx;
        Result->LastGoodSectorIdx = SectorIdx;
    }
    Reply();
}

void TLogReader::ReplyOkInTheMiddle() {
    Result->Status = NKikimrProto::OK;
    Result->NextPosition = PDisk->LogPosition(ChunkIdx, SectorIdx, OffsetInSector);
    Result->IsEndOfLog = false;
    Reply();
}

void TLogReader::ReplyError() {
    Result->Status = NKikimrProto::ERROR;
    Result->NextPosition = TLogPosition::Invalid();
    Result->IsEndOfLog = true;
    Reply();
}

void TLogReader::Reply() {
    Y_VERIFY_S(!IsReplied.load(), PCtx->PDiskLogPrefix);
    if (IsInitial) {
        PDisk->ProcessChunkOwnerMap(*ChunkOwnerMap.Get());
        ChunkOwnerMap.Destroy();

        PDisk->BlockDevice->EraseCacheRange(
            PDisk->Format.Offset(ChunkIdx, 0),
            PDisk->Format.Offset(ChunkIdx + 1, 0)
        );
    }
    YDB_LOG_P_LOG(PRI_NOTICE, "Reply to owner",
        {"marker", "BPD01"},
        {"ownerId", (ui32)Owner},
        {"result", Result->ToString()});
    PCtx->ActorSystem->Send(ReplyTo, Result.release());
    if (!IsInitial) {
        PDisk->Mon.LogRead.CountResponse(ResultSize);
    }
    IsReplied.store(true);
}

bool TLogReader::GetIsReplied() const {
    return IsReplied.load();
}

bool TLogReader::ProcessNextChunkReference(TSectorData& sector) {
    TDiskFormat &format = PDisk->Format;

    TSectorRestorator restorator(true, 0, format.IsErasureEncodeNextChunkReference(),
            PDisk->Format, PCtx.get(), &PDisk->Mon,
            PDisk->BufferPool.Get(), {});
    restorator.Restore(sector.GetData(), sector.Offset, format.MagicNextLogChunkReference, LastNonce,
            Owner);
    YDB_LOG_P_LOG(PRI_DEBUG, "ProcessNextChunkReference",
        {"marker", "BPD01"},
        {"selfInfo", SelfInfo()});

    if (restorator.LastGoodIdx < ReplicationFactor) {
        ui8* const rawSector = sector.GetData() + restorator.LastGoodIdx * format.SectorSize;
        TDataSectorFooter *sectorFooter = (TDataSectorFooter*)
            (rawSector + format.SectorSize - sizeof(TDataSectorFooter));
        if (sectorFooter->Nonce < LastNonce) {
            YDB_LOG_P_LOG(PRI_NOTICE, "ProcessNextChunkReference, Nonce reordering",
                {"marker", "LR012"},
                {"selfInfo", SelfInfo()},
                {"sectorNonce", sectorFooter->Nonce},
                {"lastNonce", LastNonce},
                {"lastGoodToWriteLogPosition", LastGoodToWriteLogPosition});
            // This one came unexpectedly out of the blue!
            // TODO(cthulhu): Write a unit-test that hits this line.
            // Steps to reproduce:
            // B - Begin
            // C - Continuation
            // 123 - Idea of nonce
            // Wirte something like B1C2 C3C4 B5C6 B7C8
            // Cut up to B5, cut up to B7, stop
            // Backup C3C4
            // Start, write B9C10 C11C12 so that we get B9C10 C11C12 -B5C6- B7C8
            // Stop
            // Restore C3C4 and get B9C10 C3C4 -B5C6- B7C8
            // Start
            ReplyOk();
            return true;
        }

        // Decrypt data
        TPDiskStreamCypher cypher(sectorFooter->IsEncrypted());
        cypher.SetKey(PDisk->Format.LogKey);
        cypher.StartMessage(sectorFooter->Nonce);
        cypher.InplaceEncrypt(rawSector, ui32(format.SectorSize - sizeof(TDataSectorFooter)));
        PDisk->CheckLogCanary(rawSector);

        TNextLogChunkReference2 *nextLogChunkReference = (TNextLogChunkReference2*)rawSector;
        switch (nextLogChunkReference->Version) {
        case PDISK_DATA_VERSION_2:
            LastNonce = sectorFooter->Nonce;
            break;
        case PDISK_DATA_VERSION_3:
        default:
            auto *nextRef = static_cast<TNextLogChunkReference3*>(nextLogChunkReference);
            if (nextRef->NextChunkFirstNonce) {
                IsLastRecordHeaderValid = false;
                IsLastRecordSkipped = true;
                LastRecordData = TString();
                LastRecordDataWritePosition = 0;
                LastNonce = nextRef->NextChunkFirstNonce - 1;
                OnEndOfSplice = true;

                if (IsInitial) {
                    YDB_LOG_P_LOG(PRI_INFO, "ProcessNextChunkReference contains NextChunkFirstNonce",
                        {"marker", "BPD01"},
                        {"selfInfo", SelfInfo()},
                        {"nextChunkFirstNonce", nextRef->NextChunkFirstNonce},
                        {"sectorNonce", sectorFooter->Nonce},
                        {"lastNonce", LastNonce});
                }
            } else {
                LastNonce = sectorFooter->Nonce;
                OnEndOfSplice = false;
            }

            if (nextRef->IsNotCompatible) {
                TStringStream ss;
                ss << SelfInfo() << " ReplyError: unexpected data version in TNextLogChunkReference, version# "
                    << (ui32)nextLogChunkReference->Version;
                YDB_LOG_P_LOG(PRI_ERROR, ss.Str(),
                    {"marker", "BPD01"});
                Result->ErrorReason = ss.Str();
                ReplyError();
                return true;
            }
        }
        ChunkInfo->LastNonce = sectorFooter->Nonce;
        MaxNonce = Max(MaxNonce, LastNonce);

        ui32 prevChunkIdx = ChunkIdx;
        YDB_LOG_P_LOG(PRI_DEBUG, "ProcessNextChunkReference, record is valid",
            {"marker", "BPD01"},
            {"selfInfo", SelfInfo()},
            {"prevChunkIdx", prevChunkIdx},
            {"nextChunkIdx", nextLogChunkReference->NextChunk},
            {"lastNonce", LastNonce},
            {"onEndOfSplice", OnEndOfSplice});
        SwitchToChunk(nextLogChunkReference->NextChunk);
        if (IsInitial) {
            UpdateNewChunkInfo(ChunkIdx, prevChunkIdx);
        }
        return false;
    } else {
        // As we always write next chunk reference, the situation we are in is impossible.
        YDB_LOG_P_LOG(PRI_NOTICE, "ProcessNextChunkReference, nextLogChunkReference not in a valid state !(restorator.LastGoodIdx < ReplicationFactor)",
            {"marker", "LR013"},
            {"selfInfo", SelfInfo()},
            {"lastGoodIdx", restorator.LastGoodIdx},
            {"replicationFactor", ReplicationFactor},
            {"lastGoodToWriteLogPosition", LastGoodToWriteLogPosition});
        ReplyOk();
        return true;
    }
}

void TLogReader::UpdateNewChunkInfo(ui32 currChunk, const TMaybe<ui32> prevChunkIdx) {
    TGuard<TMutex> guard(PDisk->StateMutex);
    if (prevChunkIdx) {
        PDisk->ChunkState[*prevChunkIdx].CommitState = TChunkState::LOG_COMMITTED;
        if (TPDisk::IS_SHRED_ENABLED) {
            PDisk->ChunkState[*prevChunkIdx].IsDirty = true;
        }
    }

    TChunkState& state = PDisk->ChunkState[currChunk];
    if (IsOwnerUser(state.OwnerId)) {
        YDB_LOG_P_LOG(PRI_WARN, "Chunk will be treated as log chunk, but in ChunkState is marked as owned by user",
            {"marker", "BPD01"},
            {"selfInfo", SelfInfo()},
            {"chunkState", state});
    }
    state.CommitState = TChunkState::LOG_RESERVED;
    state.IsDirty = true;
    YDB_LOG_P_LOG(PRI_INFO, "Chunk is the next log chunk",
        {"marker", "BPD01"},
        {"selfInfo", SelfInfo()},
        {"prevOwnerId", ui32(state.OwnerId)},
        {"newOwnerId", ui32(OwnerSystem)});
    state.OwnerId = OwnerSystem;
    state.PreviousNonce = LastNonce;
}

void TLogReader::SwitchToChunk(ui32 chunkIdx) {
    ChunkIdx = chunkIdx;
    SectorIdx = 0;
    OffsetInSector = 0;
    if (!ParseCommits) {
        ParseCommits = PDisk->FirstLogChunkToParseCommits == chunkIdx;
    }
}

void TLogReader::ScheduleReadAsync(TSectorData &sector, ui32 sectorsToRead) {
    TDiskFormat &format = PDisk->Format;
    sector.Prepare(sectorsToRead * format.SectorSize);
    TCompletionLogReadPart *completion = new TCompletionLogReadPart(this, sector.Offset);
    Sector->DataByOffset(sector.Offset)->IsScheduled = true;
    ui32 sizeToRead = format.SectorSize * sectorsToRead;
    completion->CostNs = PDisk->DriveModel.TimeForSizeNs(sizeToRead, sector.Offset / format.ChunkSize,
            TDriveModel::OP_TYPE_READ);
    PDisk->BlockDevice->CachedPreadAsync(sector.Buffer->Data(), sizeToRead, sector.Offset, completion, ReqId, {});
}

bool TLogReader::RegisterBadOffsets(TVector<ui64> &badOffsets) {
    BadOffsets.insert(BadOffsets.end(), badOffsets.begin(), badOffsets.end());
    Sort(BadOffsets.begin(), BadOffsets.end());
    TDiskFormat &format = PDisk->Format;

    TVector<ui64>::iterator it = BadOffsets.begin();
    if (it != BadOffsets.end()) {
        ui32 erasureSectors = PDisk->UsableSectorsPerLogChunk();
        Y_UNUSED(erasureSectors);

        ui64 prevOffset = *it;
        ui32 prevChunk = ui32(prevOffset / format.ChunkSize);
        ui64 prevSector = (prevOffset - ui64(prevChunk) * ui64(format.ChunkSize)) / ui64(format.SectorSize);
        ui32 prevErasurePartSetBads = 1;
        ui64 prevErasurePartSet = prevSector;
        if (prevSector >= erasureSectors) {
            prevErasurePartSet = (ui64)-1;
        }

        for (++it; it != BadOffsets.end(); ++it) {
            ui64 currOffset = *it;
            ui32 currChunk = ui32(currOffset / ui64(format.ChunkSize));
            ui64 currSector = (currOffset - ui64(currChunk) * ui64(format.ChunkSize)) / ui64(format.SectorSize);
            if (currChunk != prevChunk) {
                prevChunk = currChunk;
                prevErasurePartSetBads = 0;
            } else {
                if (prevSector == currSector) {
                    continue;
                }
            }
            prevSector = currSector;
            if (currSector < erasureSectors) {
                ui32 currErasurePartSet = currSector;
                if (currErasurePartSet == prevErasurePartSet) {
                    ++prevErasurePartSetBads;
                    if (prevErasurePartSetBads > 1) {
                        // Report unrecoverable error
                        return false;
                    }
                } else {
                    prevErasurePartSet = currErasurePartSet;
                    prevErasurePartSetBads = 1;
                }
            } else {
                if (prevErasurePartSet == (ui64)-1) {
                    ++prevErasurePartSetBads;
                    if (prevErasurePartSetBads >= ReplicationFactor) {
                        // Report unrecoverable error
                        return false;
                    }
                } else {
                    prevErasurePartSet = (ui64)-1;
                    prevErasurePartSetBads = 1;
                }
            }
        }
    }
    return true;
}

void TLogReader::ReleaseUsedBadOffsets() {
    ui64 firstSectorToKeep = SectorIdx;
    ui32 erasureSectors = PDisk->UsableSectorsPerLogChunk();
    if (SectorIdx >= erasureSectors) {
        firstSectorToKeep = erasureSectors;
    }
    TDiskFormat &format = PDisk->Format;
    ui64 offset = format.Offset(ChunkIdx, firstSectorToKeep);
    TVector<ui64>::iterator lowerBound = LowerBound(BadOffsets.begin(), BadOffsets.end(), offset);
    if (lowerBound != BadOffsets.begin()) {
        BadOffsets.erase(BadOffsets.begin(), lowerBound);
    }
}

} // NPDisk
} // NKikimr
