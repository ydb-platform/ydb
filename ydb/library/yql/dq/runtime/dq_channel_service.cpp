#include <algorithm>
#include <queue>
#include <mutex>

#include "dq_arrow_helpers.h"
#include "dq_channel_service_impl.h"
#include "dq_output.h"

#include <ydb/library/actors/core/log.h>
#include <ydb/library/yql/dq/actors/dq.h>

#include <util/random/random.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::KQP_CHANNELS

namespace NYql::NDq {

template<typename T>
void AppendNumber(TChunkedBuffer& rope, T data) {
    static_assert(std::is_integral_v<T>);
    rope.Append(TString(reinterpret_cast<const char*>(&data), sizeof(T)));
}

template<typename T>
T ReadNumber(TStringBuf& src) {
    static_assert(std::is_integral_v<T>);
    YQL_ENSURE(src.size() >= sizeof(T), "Premature end of spilled data");
    T result = ReadUnaligned<T>(src.data());
    src.Skip(sizeof(T));
    return result;
}

void BufferToData(TDataChunk& data, TBuffer&& buffer) {
    auto sharedBuffer = std::make_shared<TBuffer>(std::move(buffer));

    TStringBuf source(sharedBuffer->Data(), sharedBuffer->Size());

    data.Bytes = ReadNumber<ui32>(source);
    data.Rows = ReadNumber<ui32>(source);
    data.TransportVersion = static_cast<NDqProto::EDataTransportVersion>(ReadNumber<ui32>(source));
    data.PackerVersion = static_cast<NKikimr::NMiniKQL::EValuePackerVersion>(ReadNumber<ui32>(source));
    data.Finished = ReadNumber<bool>(source);
    data.ConfirmFinish = ReadNumber<bool>(source);
    data.Timestamp = TInstant::MicroSeconds(ReadNumber<ui64>(source));

    bool hasCheckpoint = ReadNumber<bool>(source);
    if (hasCheckpoint) {
        data.Checkpoint = NDqProto::TCheckpoint{};
        data.Checkpoint->SetId(ReadNumber<ui64>(source));
        data.Checkpoint->SetGeneration(ReadNumber<ui64>(source));
        data.Checkpoint->SetType(static_cast<NYql::NDqProto::ECheckpointType>(ReadNumber<ui8>(source)));
    }
    bool hasWatermark = ReadNumber<bool>(source);
    if (hasWatermark) {
        data.Watermark = NDqProto::TWatermark{};
        data.Watermark->SetTimestampUs(ReadNumber<ui64>(source));
    }

    ui64 size = ReadNumber<ui64>(source);
    YQL_ENSURE(size == source.size(), "Spilled data is corrupted");
    data.Buffer = TChunkedBuffer(source, sharedBuffer);
}

TChunkedBuffer DataToBuffer(TDataChunk&& data) {
    TChunkedBuffer result;

    AppendNumber<ui32>(result, data.Bytes);
    AppendNumber<ui32>(result, data.Rows);
    AppendNumber<ui32>(result, static_cast<ui32>(data.TransportVersion));
    AppendNumber<ui32>(result, static_cast<ui32>(data.PackerVersion));
    AppendNumber<bool>(result, data.Finished);
    AppendNumber<bool>(result, data.ConfirmFinish);
    AppendNumber<ui64>(result, data.Timestamp.MicroSeconds());
    AppendNumber<bool>(result, !data.Checkpoint.Empty());
    if (data.Checkpoint) {
        AppendNumber<ui64>(result, data.Checkpoint->GetId());
        AppendNumber<ui64>(result, data.Checkpoint->GetGeneration());
        AppendNumber<ui8>(result, data.Checkpoint->GetType());
    }
    AppendNumber<bool>(result, !data.Watermark.Empty());
    if (data.Watermark) {
        AppendNumber<ui64>(result, data.Watermark->GetTimestampUs());
    }

    AppendNumber<ui64>(result, data.Buffer.Size());
    result.Append(std::move(data.Buffer));

    return result;
}

// quotaManager may be null: a bind is aborted before the descriptor is assigned one
THolder<NYql::NDq::TEvDq::TEvAbortExecution> BuildMemoryLimitError(TChannelFullInfo& info, IMemoryQuotaManager::TPtr quotaManager, ui64 bytes) {
    TStringBuilder message;
    message << "Channel: " << info.ChannelId
        << ", SrcStageId: " << info.SrcStageId << ", DstStageId: " << info.DstStageId
        << ", Channel memory limit exceeded, allocated: ";
    if (quotaManager) {
        message << quotaManager->GetCurrentQuota();
    } else {
        message << "unknown";
    }
    message << " bytes, Needed: " << bytes << " bytes";
    return NYql::NDq::TEvDq::TEvAbortExecution::Build(
            NYql::NDqProto::StatusIds::OVERLOADED, TIssuesIds::KIKIMR_PRECONDITION_FAILED, message);
}

// Both actors of the channel: the one whose quota ran out and the one which would wait for it for good
void AbortChannelByMemoryLimit(NActors::TActorSystem* actorSystem, TChannelFullInfo& info, IMemoryQuotaManager::TPtr quotaManager, ui64 bytes) {
    actorSystem->Send(info.OutputActorId, BuildMemoryLimitError(info, quotaManager, bytes).Release());
    actorSystem->Send(info.InputActorId, BuildMemoryLimitError(info, quotaManager, bytes).Release());
}

THolder<NYql::NDq::TEvDq::TEvAbortExecution> BuildTempUnavailableError(TChannelFullInfo& info, const TString& message) {
    return NYql::NDq::TEvDq::TEvAbortExecution::Build(
            NYql::NDqProto::StatusIds::UNAVAILABLE, TIssuesIds::KIKIMR_TEMPORARILY_UNAVAILABLE,
            TStringBuilder() << "Channel: " << info.ChannelId
            << ", SrcStageId: " << info.SrcStageId << ", DstStageId: " << info.DstStageId
            << ", " << message
        );
}

void IChannelBuffer::SendFinish() {
    Push(TDataChunk(true));
}

EDqFillLevel TLocalBuffer::GetFillLevel() const {
    std::lock_guard lock(Mutex);
    return FillLevel;
}

TLocalBuffer::~TLocalBuffer() {
    if (QuotaManager) {
        QuotaManager->FreeQuota(InflightQuotaBytes);
    }
    *Registry->LocalBufferInflightBytes -= InflightBytes.load();
    Registry->DeleteLocalBufferInfo(Info);
}

void TLocalBuffer::SetFillAggregator(std::shared_ptr<TDqFillAggregator> aggregator) {
    std::lock_guard lock(Mutex);
    Aggregator = aggregator;
    Aggregator->AddCount(FillLevel);
}

void TLocalBuffer::Push(TDataChunk&& data) {
    if ((!FinishPushed && !Finished.load()) ||
        data.Checkpoint // Checkpoints may be generated after channel finish
    ) {
        if (data.Finished) {
            FinishPushed = true;
        }

        (*Registry->LocalBufferChunks)++;
        *Registry->LocalBufferBytes += data.Bytes;
        PushDataChunk(std::move(data));
    }
}

// Under Mutex. Count the reservation even before the peer supplies a quota manager.
bool TLocalBuffer::ReserveInflight(ui64 bytes) {
    const auto quota = Info.QuotaBytes(bytes);
    if (QuotaManager && !QuotaManager->AllocateQuota(quota, /* isOptional = */ false)) {
        AbortChannelByMemoryLimit(quota);
        return false;
    }
    InflightQuotaBytes += quota;
    InflightBytes += bytes;
    *Registry->LocalBufferInflightBytes += bytes;
    return true;
}

void TLocalBuffer::PushDataChunk(TDataChunk&& data) {
    std::lock_guard lock(Mutex);

    if (PushStats.CollectBasic()) {
        PushStats.Chunks++;
        PushStats.Rows += data.Rows;
        PushStats.Bytes += data.Bytes;
        PushStats.Resume();
    }

    EDqFillLevel fillLevel = FillLevel;

    RefreshMemoryPressure();
    auto maxInflightBytes = GetMaxInflightBytes();

    if (Storage && (SpilledBytes.load() > 0 || InflightBytes.load() >= maxInflightBytes)) {
        // Continue spilling until earlier chunks have been loaded to preserve order.
        SpilledChunkBytes.push(data.Bytes);
        SpilledBytes += data.Bytes;
        Storage->Put(++HeadBlobId, DataToBuffer(std::move(data)));
        fillLevel = Storage->IsFull() ? EDqFillLevel::HardLimit : EDqFillLevel::SoftLimit;
    } else {
        if (!ReserveInflight(data.Bytes)) {
            return;
        }
        Queue.push(std::move(data));
        fillLevel = InflightBytes.load() >= maxInflightBytes
            ? (Storage ? EDqFillLevel::SoftLimit : EDqFillLevel::HardLimit)
            : EDqFillLevel::NoLimit;
    }

    if (FillLevel != fillLevel) {
        if (FillLevel != EDqFillLevel::NoLimit) {
            PopStats.TryPause();
        }
        if (Aggregator) {
            Aggregator->UpdateCount(FillLevel, fillLevel);
        }
        FillLevel = fillLevel;
        NeedToNotifyOutput.store(true);
    }

    ReadyHook.Mark();
    NotifyInput(Finished.load());
}

bool TLocalBuffer::IsFinished() {
    auto result = Finished.load();
    if (!result) {
        // loaded first: this is called for every row pushed, and the flags are set most of the time
        if (!NeedToNotifyInput.load()) {
            NeedToNotifyInput.store(true);
        }
        if (!NeedToNotifyOutput.load()) {
            NeedToNotifyOutput.store(true);
        }
    }
    return result;
}

bool TLocalBuffer::IsEarlyFinished() {
    return EarlyFinished.load();
}

bool TLocalBuffer::IsEmpty() {
    std::lock_guard lock(Mutex);
    auto result = Queue.empty();
    if (result) {
        NeedToNotifyInput.store(true);
    }
    return result;
}

bool TLocalBuffer::Pop(TDataChunk& data) {
    std::lock_guard lock(Mutex);

    if (Queue.empty()) {
        PushStats.TryPause();
        NeedToNotifyInput.store(true);
        return false;
    }

    data = std::move(Queue.front());
    Queue.pop();

    const auto quota = Info.QuotaBytes(data.Bytes);
    InflightQuotaBytes -= quota;
    if (QuotaManager) {
        QuotaManager->FreeQuota(quota);
    }

    if (PopStats.CollectBasic()) {
        PopStats.Chunks++;
        PopStats.Rows += data.Rows;
        PopStats.Bytes += data.Bytes;
        PopStats.Resume();
    }
    *Registry->LocalBufferLatency += (TInstant::Now() - data.Timestamp).MicroSeconds();

    EDqFillLevel fillLevel = FillLevel;

    Y_ENSURE(InflightBytes.load() >= data.Bytes);
    InflightBytes -= data.Bytes;
    *Registry->LocalBufferInflightBytes -= data.Bytes;

    RefreshMemoryPressure();

    if (data.Finished) {
        if (!Finished.exchange(true)) {
            FinishTime = TInstant::Now();
            if (FinishEpoch) {
                (*FinishEpoch)++;
            }
        }
        fillLevel = EDqFillLevel::NoLimit;
    } else {
        while (InflightBytes.load() < GetMinInflightBytes() && !SpilledChunkBytes.empty()) {
            auto bytes = SpilledChunkBytes.front();
            // quota for a spilled chunk is allocated as soon as it is counted as inflight (and released on pop),
            // no matter whether it is loaded right here or via LoadingQueue
            if (!ReserveInflight(bytes)) {
                break;
            }
            SpilledChunkBytes.pop();
            Y_ENSURE(TailBlobId < HeadBlobId);

            TLoadingInfo info(++TailBlobId, bytes);
            info.Loaded = Storage->Get(info.BlobId, info.Buffer);
            if (LoadingQueue.empty() && info.Loaded) {
                TDataChunk data;
                BufferToData(data, std::move(info.Buffer));
                Queue.emplace(std::move(data));
                SpilledBytes -= bytes;
            } else {
                LoadingQueue.emplace(std::move(info));
            }
        }

        if (SpilledBytes.load() == 0 && InflightBytes.load() < GetMinInflightBytes()) {
            fillLevel = EDqFillLevel::NoLimit;
        } else if (Storage) {
            fillLevel = Storage->IsFull() ? EDqFillLevel::HardLimit : EDqFillLevel::SoftLimit;
        } else if (InflightBytes.load() >= GetMaxInflightBytes()) {
            fillLevel = EDqFillLevel::HardLimit;
        }
    }

    if (FillLevel != fillLevel) {
        if (Aggregator) {
            Aggregator->UpdateCount(FillLevel, fillLevel);
        }
        FillLevel = fillLevel;
        // HardLimit -> SoftLimit and SoftLimit -> NoLimit can unblock different consumers.
        // The first notification must not suppress the second one if the producer is still waiting.
        NotifyOutput(true);
    } else if (Queue.empty() || Finished.load())  {
        NotifyOutput(true);
    }

    return true;
}

void TLocalBuffer::EarlyFinish() {
    if (!EarlyFinished.exchange(true)) {
        if (OutputBound.load()) {
            if (!Finished.exchange(true)) {
                {
                    std::lock_guard lock(Mutex);
                    ReadyHook.Mark();
                    if (FinishEpoch) {
                        (*FinishEpoch)++;
                    }
                }
                NotifyInput(true);
                NotifyOutput(true);
                FinishTime = TInstant::Now();

                std::lock_guard lock(Mutex);
                if (FillLevel != EDqFillLevel::NoLimit) {
                    if (Aggregator) {
                        Aggregator->UpdateCount(FillLevel, EDqFillLevel::NoLimit);
                    }
                    FillLevel = EDqFillLevel::NoLimit;
                }
            }
        }
    }
}

void TLocalBuffer::StorageWakeupHandler() {
    std::lock_guard lock(Mutex);

    if (FillLevel == EDqFillLevel::HardLimit && !Storage->IsFull()) {
        if (Aggregator) {
            Aggregator->UpdateCount(EDqFillLevel::HardLimit, EDqFillLevel::SoftLimit);
        }
        FillLevel = EDqFillLevel::SoftLimit;
        NotifyOutput(true);
    }

    ui32 chunksLoaded = 0;

    while (!LoadingQueue.empty()) {
        auto& info = LoadingQueue.front();

        if (!info.Loaded) {
            info.Loaded = Storage->Get(info.BlobId, info.Buffer);
        }
        if (!info.Loaded) {
            break;
        }

        TDataChunk data;
        BufferToData(data, std::move(info.Buffer));
        // quota is already allocated for this chunk in TLocalBuffer::Pop
        Queue.emplace(std::move(data));
        SpilledBytes -= info.Bytes;

        LoadingQueue.pop();
        chunksLoaded++;
    }

    if (chunksLoaded) {
        ReadyHook.Mark();
        NotifyInput(false);
    }
}

void TLocalBuffer::BindInput() {
    if (!InputBound.exchange(true)) {
        NotifyOutput(false);
    }
}

void TLocalBuffer::BindOutput() {
    if (!OutputBound.exchange(true)) {
        if (EarlyFinished.load()) {
            if (!Finished.exchange(true)) {
                {
                    std::lock_guard lock(Mutex);
                    ReadyHook.Mark();
                    if (FinishEpoch) {
                        (*FinishEpoch)++;
                    }
                }
                NotifyInput(true);
                NotifyOutput(true);
                FinishTime = TInstant::Now();
            }
        }
    }
}

void TLocalBuffer::BindStorage(std::shared_ptr<TLocalBuffer>& self, IDqChannelStorage::TPtr storage) {
    storage->SetWakeUpCallback([weakSelf=std::weak_ptr<TLocalBuffer>(self)]() {
        if (auto sharedSelf = weakSelf.lock(); sharedSelf) {
            sharedSelf->StorageWakeupHandler();
        }
    });
    Storage = std::move(storage);
}

void TLocalBuffer::NotifyInput(bool force) {
    if (NeedToNotifyInput.exchange(false) || force) {
        NActors::TActivationContext::Send<NActors::ESendingType::Tail>(
            NActors::IEventHandle::Create(Info.InputActorId, NActors::TActorId{}, NActors::NewEvent<TEvDqCompute::TEvResumeExecution>(EResumeSource::CAWakeupCallback))
        );
        LastInputNotificationTime.store(TInstant::Now());
    }
}

void TLocalBuffer::NotifyOutput(bool force) {
    if (NeedToNotifyOutput.exchange(false) || force) {
        NActors::TActivationContext::Send<NActors::ESendingType::Tail>(
            NActors::IEventHandle::Create(Info.OutputActorId, NActors::TActorId{}, NActors::NewEvent<TEvDqCompute::TEvResumeExecution>(EResumeSource::CAWakeupCallback))
        );
        LastOutputNotificationTime.store(TInstant::Now());
    }
}

void TLocalBuffer::SetReadyHook(const TDqInputReadyHook& hook) {
    std::lock_guard lock(Mutex);
    ReadyHook = hook;
}

void TLocalBuffer::SetFinishEpoch(const std::shared_ptr<TDqOutputFinishEpoch>& epoch) {
    std::lock_guard lock(Mutex);
    FinishEpoch = epoch;
}

void TLocalBuffer::ExportPushStats(TDqAsyncStats& stats) {
    PushStats.Export(stats);
}

void TLocalBuffer::ExportPopStats(TDqAsyncStats& stats) {
    PopStats.Export(stats);
}

void TLocalBuffer::AbortChannelByMemoryLimit(ui64 bytes) {
    if (!Aborted.exchange(true)) {
        NDq::AbortChannelByMemoryLimit(ActorSystem, Info, QuotaManager, bytes);
    }
}

TOutputDescriptor::~TOutputDescriptor() {
    if (PeerMemoryPressure.load()) {
        (*OutputBufferThrottledCount)--;
    }
    if (IsQuotaAssigned()) {
        // no concurrency here, all TOutputItems hold a reference to the descriptor and are already destroyed
        QuotaManager->FreeQuota(WaitQueueQuotaBytes);
    }
}

void TOutputDescriptor::PushDataChunk(TDataChunk&& data, TNodeState* nodeState, std::shared_ptr<TOutputDescriptor> self) {

    if (PushStats.CollectBasic()) {
        PushStats.Chunks++;
        PushStats.Rows += data.Rows;
        PushStats.Bytes += data.Bytes;
        PushStats.Resume();
    }

    auto finished = data.Finished;
    if (FinishPushed.load() && !data.ConfirmFinish &&
        !data.Checkpoint // Checkpoint traffic should be handled after finish
    ) {
        return;
    }

    bool spilled = false;
    const ui64 chunkBytes = data.Bytes;

    {
        std::lock_guard lock(FlowControlMutex);

        auto fillLevel = FillLevel;
        auto maxInflightBytes = GetMaxInflightBytes();

        if (Storage) {
            // A confirmation of the finish carries no bytes, the window does not hold it back. It must not pass
            // the checkpoints still in the storage, the peer lets the channel go on it; after an early finish
            // they are not wanted and it goes at once
            bool spill = data.ConfirmFinish
                ? !EarlyFinished.load() && (!SpilledChunks.empty() || !LoadingQueue.empty())
                : (SpilledBytes.load() > 0) || (PushBytes.load() >= RemotePopBytes.load() + maxInflightBytes);
            if (spill) {
                if (SpilledChunks.empty()) {
                    YDB_LOG_DEBUG_CTX(*ActorSystem, "START SPILLING",
                        {"channelId", Info.ChannelId},
                        {"pushBytes", PushBytes.load()},
                        {"popBytes", RemotePopBytes.load()},
                        {"spilledBytes", SpilledBytes.load()},
                        {"#_data.Bytes", data.Bytes});
                }
                SpilledChunks.push_back({static_cast<ui32>(data.Bytes), finished || data.ConfirmFinish || data.Checkpoint.Defined()});
                SpilledBytes += data.Bytes;
                Storage->Put(++HeadBlobId, DataToBuffer(std::move(data)));
                spilled = true;
                fillLevel = Storage->IsFull() ? EDqFillLevel::HardLimit : EDqFillLevel::SoftLimit;
                if (EarlyFinished.load() || ConfirmFinishSent.load()) {
                    // nothing opens the window any more, see ReloadSpilled
                    ReloadSpilled(nodeState, self);
                }
            } else {
                PushBytes += data.Bytes;
            }
        } else {
            PushBytes += data.Bytes;
            if (PushBytes.load() >= RemotePopBytes.load() + maxInflightBytes) {
                fillLevel = EDqFillLevel::HardLimit;
            }
        }

        if (FillLevel != fillLevel) {
            if (Aggregator) {
                Aggregator->UpdateCount(FillLevel, fillLevel);
            }
            FillLevel = fillLevel;
            NeedToNotifyOutput.store(true);
        }

        if (finished) {
            FinishPushed.store(true);
        }
    }

    (*OutputBufferChunks)++;
    *OutputBufferBytes += chunkBytes;

    if (!spilled) {
        auto confirmFinish = data.ConfirmFinish;
        nodeState->PushDataChunk(std::move(data), self);
        if (confirmFinish) {
            std::lock_guard lock(FlowControlMutex);
            OnFinishConfirmed();
        }
    }
}

// The confirmation of the finish is with the session: the channel is complete. Under FlowControlMutex
void TOutputDescriptor::OnFinishConfirmed() {
    Finished.store(true);
    if (FinishEpoch) {
        (*FinishEpoch)++;
    }
    ActorSystem->Send(Info.OutputActorId, NActors::NewEvent<TEvDqCompute::TEvResumeExecution>(EResumeSource::CAWakeupCallback));
}

bool TOutputDescriptor::IsStorageEmpty() const {
    return !Storage || (SpilledChunks.empty() && LoadingQueue.empty());
}

// The peer reads no more: the data in the storage is never wanted and must not hold back the control
// chunks behind it - the checkpoints, and the finish the peer waits for to let the channel go. The flag
// and the drop go together under FlowControlMutex: ReloadSpilled reads the flag as leave to pass the
// window, and a wake-up of the storage in between would reload the whole backlog
void TOutputDescriptor::HandleEarlyFinish(TNodeState* nodeState, std::shared_ptr<TOutputDescriptor> self) {
    std::lock_guard lock(FlowControlMutex);
    EarlyFinished.store(true);
    if (Storage) {
        DropSpilledData();
        DrainLoadingQueue(nodeState, self);
        ReloadSpilled(nodeState, self);
    }
}

void TOutputDescriptor::DropSpilledData() {
    ui64 dropped = 0;
    for (auto& chunk : SpilledChunks) {
        if (!chunk.Control && !chunk.Dropped) {
            chunk.Dropped = true;
            SpilledBytes -= chunk.Bytes;
            dropped += chunk.Bytes;
        }
    }
    if (dropped) {
        YDB_LOG_DEBUG_CTX(*ActorSystem, "DROP SPILLED",
            {"channelId", Info.ChannelId},
            {"droppedBytes", dropped},
            {"spilledBytes", SpilledBytes.load()},
            {"spilledChunks", SpilledChunks.size()},
            {"loading", LoadingQueue.size()});
    }
}

void TOutputDescriptor::DrainLoadingQueue(TNodeState* nodeState, std::shared_ptr<TOutputDescriptor> self) {
    while (!LoadingQueue.empty()) {
        auto& info = LoadingQueue.front();

        if (!info.Loaded) {
            info.Loaded = Storage->Get(info.BlobId, info.Buffer);
        }
        if (!info.Loaded) {
            break;
        }

        TDataChunk data;
        BufferToData(data, std::move(info.Buffer));
        auto confirmFinish = data.ConfirmFinish;
        nodeState->PushDataChunk(std::move(data), self);
        SpilledBytes -= info.Bytes;

        LoadingQueue.pop();
        if (confirmFinish) {
            OnFinishConfirmed();
        }
    }
}

// The storage is read as far as the window allows - or all the way after an early finish or once the peer has
// popped the finish: what is left to read is the control chunks, and the window may not open any more
void TOutputDescriptor::ReloadSpilled(TNodeState* nodeState, std::shared_ptr<TOutputDescriptor> self) {
    while (!SpilledChunks.empty() && (EarlyFinished.load() || ConfirmFinishSent.load()
        || PushBytes.load() < RemotePopBytes.load() + GetMaxInflightBytes())) {
        auto chunk = SpilledChunks.front();
        SpilledChunks.pop_front();
        Y_ENSURE(TailBlobId < HeadBlobId);
        ++TailBlobId;
        if (chunk.Dropped) {
            continue;
        }

        PushBytes += chunk.Bytes;
        TLoadingInfo info(TailBlobId, chunk.Bytes);
        info.Loaded = Storage->Get(info.BlobId, info.Buffer);
        if (LoadingQueue.empty() && info.Loaded) {
            TDataChunk data;
            BufferToData(data, std::move(info.Buffer));
            auto confirmFinish = data.ConfirmFinish;
            nodeState->PushDataChunk(std::move(data), self);
            SpilledBytes -= chunk.Bytes;
            if (confirmFinish) {
                OnFinishConfirmed();
            }
        } else {
            LoadingQueue.emplace(std::move(info));
        }
    }
}

void TOutputDescriptor::AddPopChunk(ui64 bytes, ui64 rows) {
    PopStats.Bytes += bytes;
    PopStats.Chunks++;
    PopStats.Rows += rows;
}

bool TOutputDescriptor::RecalcFillLevel() {
    EDqFillLevel fillLevel = FillLevel;

    if (SpilledBytes.load() == 0 && PushBytes.load() < RemotePopBytes.load() + GetMinInflightBytes()) {
        fillLevel = EDqFillLevel::NoLimit;
    } else if (Storage) {
        fillLevel = Storage->IsFull() ? EDqFillLevel::HardLimit : EDqFillLevel::SoftLimit;
    } else if (PushBytes.load() >= RemotePopBytes.load() + GetMaxInflightBytes()) {
        fillLevel = EDqFillLevel::HardLimit;
    }

    if (FillLevel == fillLevel) {
        return false;
    }

    if (Aggregator) {
        Aggregator->UpdateCount(FillLevel, fillLevel);
    }
    FillLevel = fillLevel;
    return true;
}

void TOutputDescriptor::UpdatePopBytes(ui64 bytes, TNodeState* nodeState, std::shared_ptr<TOutputDescriptor> self) {
#if !defined(NDEBUG)
    YDB_LOG_TRACE_CTX(*ActorSystem, "OD UPDATE POP",
        {"#_nodeState->LogPrefix", nodeState->LogPrefix},
        {"channelId", Info.ChannelId},
        {"OA", Info.OutputActorId},
        {"IA", Info.InputActorId},
        {"finishPushed", FinishPushed.load()},
        {"remotePopBytes", bytes},
        {"pushBytes", PushBytes.load()});
#endif

    if (bytes <= RemotePopBytes.load()) {
        return;
    }

    bool notifyOutput = false;

    {
        std::lock_guard lock(FlowControlMutex);
        if (bytes <= RemotePopBytes.load()) {
            return;
        }
        RemotePopBytes.store(bytes);

        if (Storage) {
            ReloadSpilled(nodeState, self);
        }

        const bool fillLevelChanged = RecalcFillLevel();
        if (!fillLevelChanged && PushBytes.load() > RemotePopBytes.load()) {
            return;
        }

        const bool flushed = PushBytes.load() == RemotePopBytes.load();
        // what is still in the storage is a checkpoint after the finish, or the confirmation of the finish
        if (flushed && FinishPushed.load() && IsStorageEmpty()) {
#if !defined(NDEBUG)
            YDB_LOG_TRACE_CTX(*ActorSystem, "OD FINISH",
                {"#_nodeState->LogPrefix", nodeState->LogPrefix},
                {"channelId", Info.ChannelId},
                {"OA", Info.OutputActorId},
                {"IA", Info.InputActorId},
                {"remotePopBytes", bytes},
                {"pushBytes", PushBytes.load()});
#endif
            Finished.store(true);
            if (FinishEpoch) {
                (*FinishEpoch)++;
            }
        }
        // A producer woken at SoftLimit may still need a notification when the window reopens.
        // Clear the flag under the same lock as PushDataChunk, so a later push can arm it again.
        notifyOutput = NeedToNotifyOutput.exchange(false) || fillLevelChanged || flushed;
    }

    if (notifyOutput) {
        ActorSystem->Send(Info.OutputActorId, NActors::NewEvent<TEvDqCompute::TEvResumeExecution>(EResumeSource::CAWakeupCallback));
    }
}

void TOutputDescriptor::AbortOnGenMajor(ui64 prevGenMajor, ui64 genMajor, TStringBuf message) {
    TString text = TStringBuilder() << "OD.G=" << prevGenMajor << " vs G=" << genMajor << ' ' << message;
    YDB_LOG_WARN_CTX(*ActorSystem, "",
        {"text", text});
    AbortChannel(text);
}

bool TOutputDescriptor::IsFinished() {
    auto result = Finished.load();
    // loaded first: this is called for every row pushed, and the flag is set most of the time
    if (!result && !NeedToNotifyOutput.load()) {
        NeedToNotifyOutput.store(true);
    }
    return result;
}

bool TOutputDescriptor::IsEarlyFinished() {
    return EarlyFinished.load();
}

void TOutputDescriptor::Terminate() {
    Terminated.store(true);
}

bool TOutputDescriptor::IsTerminatedOrAborted() {
    return Terminated.load() || Aborted.load();
}

void TOutputDescriptor::AbortChannel(const TString& message) {
    if (!Aborted.exchange(true)) {
        ActorSystem->Send(Info.OutputActorId, BuildTempUnavailableError(Info, message).Release());
    }
}

void TOutputDescriptor::AbortChannelByMemoryLimit(ui64 bytes) {
    if (!Aborted.exchange(true)) {
        NDq::AbortChannelByMemoryLimit(ActorSystem, Info, GetQuotaManager(), bytes);
    }
}

void TOutputDescriptor::UpdateMemoryPressure(bool memoryPressure, TNodeState* nodeState) {
    // a peer with the feature enabled must not throttle this node while it is disabled here,
    // PeerMemoryPressure stays false and the inflight window is the pre-feature one
    if (!nodeState->Limits.EnableSpillingChannelBackpressure) {
        return;
    }

    if (PeerMemoryPressure.exchange(memoryPressure) == memoryPressure) {
        return;
    }

    YDB_LOG_DEBUG_CTX(*ActorSystem, "OD PRESSURE",
        {"#_nodeState->LogPrefix", nodeState->LogPrefix},
        {"#_num_0", (memoryPressure ? "ON" : "OFF")},
        {"channelId", Info.ChannelId},
        {"OA", Info.OutputActorId},
        {"IA", Info.InputActorId},
        {"pushBytes", PushBytes.load()},
        {"remotePopBytes", RemotePopBytes.load()});

    if (memoryPressure) {
        (*OutputBufferThrottledCount)++;
    } else {
        (*OutputBufferThrottledCount)--;
    }

    bool wakeup = false;

    {
        std::lock_guard lock(FlowControlMutex);
        if (RecalcFillLevel()) {
            if (FillLevel == EDqFillLevel::NoLimit) {
                // the window has just reopened, always wake the output up - it may be parked without
                // NeedToNotifyOutput set. The flag is set under this mutex by PushDataChunk, so it is
                // cleared under it too: clearing it after the unlock would swallow a concurrent request
                NeedToNotifyOutput.store(false);
                wakeup = true;
            } else {
                NeedToNotifyOutput.store(true);
            }
        }
    }

    if (wakeup) {
        ActorSystem->Send(Info.OutputActorId, NActors::NewEvent<TEvDqCompute::TEvResumeExecution>(EResumeSource::CAWakeupCallback));
    }
}

void TOutputDescriptor::HandleUpdate(bool earlyFinish, ui64 popBytes, bool finishing, bool memoryPressure, TNodeState* nodeState, std::shared_ptr<TOutputDescriptor> self) {
    bool active = !IsTerminatedOrAborted();
    if (active) {
        // before UpdatePopBytes, so that the fill level is recomputed with the new inflight window
        UpdateMemoryPressure(memoryPressure, nodeState);
        // before the confirmation of the finish, which completes the channel: an early finish is seen with it
        if (earlyFinish) {
            HandleEarlyFinish(nodeState, self);
            PushDataChunk(TDataChunk(true), nodeState, self);
        }
    }
    // The receiver reports Finishing with every pop after the finish chunk, the confirmation goes once - and
    // the channel is finished only once the confirmation is with the session, see OnFinishConfirmed: the
    // output actor it wakes up sees the channel complete, the confirmation counted with the rest. Before the
    // flush of UpdatePopBytes, which may finish the channel as well
    if (finishing && !ConfirmFinishSent.exchange(true)) {
        TDataChunk data;
        data.ConfirmFinish = true;
        // the age of the chunk orders it among the waiters, a zero one would be served first
        data.Timestamp = TInstant::Now();
        PushDataChunk(std::move(data), nodeState, self);
#if !defined(NDEBUG)
        YDB_LOG_TRACE_CTX(*ActorSystem, "SEND CONFIRM",
            {"#_nodeState->LogPrefix", nodeState->LogPrefix},
            {"channelId", Info.ChannelId},
            {"OA", Info.OutputActorId},
            {"IA", Info.InputActorId},
            {"earlyFinished", EarlyFinished.load()});
#endif
    }
    if (active && popBytes) {
        UpdatePopBytes(popBytes, nodeState, self);
    }
}

void TOutputDescriptor::SetFinishEpoch(const std::shared_ptr<TDqOutputFinishEpoch>& epoch) {
    std::lock_guard lock(FlowControlMutex);
    FinishEpoch = epoch;
}

void TOutputDescriptor::BindStorage(std::shared_ptr<TOutputDescriptor>& self, std::shared_ptr<TNodeState>& nodeState, IDqChannelStorage::TPtr storage) {
    // Storage is read under FlowControlMutex, and the session thread may already push into a descriptor
    // created by an early finish of the peer. SetWakeUpCallback only sends an event, it is safe under the lock
    std::lock_guard lock(FlowControlMutex);
    storage->SetWakeUpCallback([weakSelf=std::weak_ptr<TOutputDescriptor>(self), weakNodeState=std::weak_ptr<TNodeState>(nodeState)]() {
        if (auto sharedSelf = weakSelf.lock(); sharedSelf) {
            if (auto sharedNodeState = weakNodeState.lock(); sharedNodeState) {
                sharedSelf->StorageWakeupHandler(sharedNodeState.get(), sharedSelf);
            }
        }
    });
    Storage = std::move(storage);
}

void TOutputDescriptor::StorageWakeupHandler(TNodeState* nodeState, std::shared_ptr<TOutputDescriptor> self) {
    std::lock_guard lock(FlowControlMutex);

    if (FillLevel == EDqFillLevel::HardLimit && !Storage->IsFull()) {
        if (Aggregator) {
            Aggregator->UpdateCount(EDqFillLevel::HardLimit, EDqFillLevel::SoftLimit);
        }
        FillLevel = EDqFillLevel::SoftLimit;
        NeedToNotifyOutput.store(false);
        ActorSystem->Send(Info.OutputActorId, NActors::NewEvent<TEvDqCompute::TEvResumeExecution>(EResumeSource::CAWakeupCallback));
    }

    DrainLoadingQueue(nodeState, self);
    if (EarlyFinished.load() || ConfirmFinishSent.load()) {
        ReloadSpilled(nodeState, self);
    }
}

TOutputItem::~TOutputItem() {
    if (IsQuoted && Data.Bytes) {
        Descriptor->FreeChunkQuota(Data.Bytes);
    }
}

TOutputBuffer::~TOutputBuffer() {
    NodeState->TerminateOutputDescriptor(Descriptor);
}

EDqFillLevel TOutputBuffer::GetFillLevel() const {
    std::lock_guard lock(Descriptor->FlowControlMutex);
    return Descriptor->FillLevel;
}

void TOutputBuffer::SetFillAggregator(std::shared_ptr<TDqFillAggregator> aggregator) {
    std::lock_guard lock(Descriptor->FlowControlMutex);
    Descriptor->Aggregator = aggregator;
    Descriptor->Aggregator->AddCount(Descriptor->FillLevel);
}

void TOutputBuffer::Push(TDataChunk&& data) {
    if (!Descriptor->IsTerminatedOrAborted() && (!Descriptor->IsFinished() ||
        data.Checkpoint // Checkpoints may be generated after channel finish
    )) {
        Descriptor->PushDataChunk(std::move(data), NodeState.get(), Descriptor);
    }
}

bool TOutputBuffer::IsFinished() {
    return Descriptor->IsFinished();
}

bool TOutputBuffer::IsEarlyFinished() {
    return Descriptor->IsEarlyFinished();
}

bool TOutputBuffer::IsEmpty() {
    return false;
}

bool TOutputBuffer::Pop(TDataChunk&) {
    Y_ENSURE(false, "TOutputBuffer::Pop not allowed");
    return false;
}

void TOutputBuffer::EarlyFinish() {
    Y_ENSURE(false, "TOutputBuffer::EarlyFinish not allowed");
}

void TOutputBuffer::ExportPushStats(TDqAsyncStats& stats) {
    Descriptor->PushStats.Export(stats);
}

void TOutputBuffer::ExportPopStats(TDqAsyncStats& stats) {
    Descriptor->PopStats.Export(stats);
}

TInputDescriptor::~TInputDescriptor() {
    if (QuotaManager) {
        QuotaManager->FreeQuota(GetQueueQuotaBytes());
    }
    *InputBufferInflightBytes -= InflightBytes.load();
}

// The consumer polls its inputs far more often than chunks arrive: an empty queue is told without QueueMutex,
// whose line the session thread writes on every chunk. The flag is armed before the 2nd look at QueueSize, and
// PushDataChunk increments QueueSize before it takes the flag, both seq_cst: either the 2nd look sees the chunk,
// or the push sees the flag and wakes the consumer up
bool TInputDescriptor::IsEmptyFast() {
    if (QueueSize.load()) {
        return false;
    }
    if (!NeedToNotifyInput.load()) {
        NeedToNotifyInput.store(true);
    }
    return QueueSize.load() == 0;
}

bool TInputDescriptor::IsEmpty() {
    if (IsEmptyFast()) {
        return true;
    }
    std::lock_guard lock(QueueMutex);
    auto result = Queue.empty();
    if (result) {
        NeedToNotifyInput.store(true);
    }
    return result;
}

bool TInputDescriptor::PushDataChunk(TDataChunk&& data) {

    PushStats.Chunks++;
    PushStats.Bytes += data.Bytes;
    PushStats.Rows += data.Rows;

    (*InputBufferChunks)++;
    *InputBufferBytes += data.Bytes;

    if (FinishPushed.load()) {
        if (data.ConfirmFinish) {
            Finished.store(true);
            {
                std::lock_guard lock(QueueMutex);
                ReadyHook.Mark();
            }
            ActorSystem->Send(Info.InputActorId, NActors::NewEvent<TEvDqCompute::TEvResumeExecution>(EResumeSource::CAWakeupCallback));
        }

        // Checkpoints may be generated after channel finish
        if (!data.Checkpoint) {
            return false;
        }
    }

    std::lock_guard lock(QueueMutex);

    RefreshMemoryPressure();

    const auto quota = Info.QuotaBytes(data.Bytes);
    if (QuotaManager && !QuotaManager->AllocateQuota(quota, /* isOptional = */ false)) {
        AbortChannelByMemoryLimit(quota);
        return false;
    }

    InflightBytes += data.Bytes;
    *InputBufferInflightBytes += data.Bytes;

    if (data.Finished) {
        FinishPushed.store(true);
        if (EarlyFinished.load()) {
            std::queue<TInputItem> tmpQueue;
            Queue.swap(tmpQueue);
            QueueSize.store(0);
            const auto quotaBytes = GetQueueQuotaBytes() + quota;
            QueueBlockQuotaBytes = 0;
            auto queueBytes = QueueBytes.exchange(0) + data.Bytes;

            PopStats.Bytes += queueBytes;
            if (QuotaManager) {
                QuotaManager->FreeQuota(quotaBytes);
            }
            InflightBytes -= queueBytes;
            *InputBufferInflightBytes -= queueBytes;

            Finishing.store(true);
            return true;
        }
    }

    QueueBlockQuotaBytes += TChannelFullInfo::BlockQuotaBytes(data.Bytes);
    QueueBytes += data.Bytes;
    QueueSize++;
    Queue.emplace(std::move(data));
    ReadyHook.Mark();
    if (NeedToNotifyInput.exchange(false)) {
        ActorSystem->Send(Info.InputActorId, NActors::NewEvent<TEvDqCompute::TEvResumeExecution>(EResumeSource::CAWakeupCallback));
    }

    return false;
}

void TInputDescriptor::SetReadyHook(const TDqInputReadyHook& hook) {
    std::lock_guard lock(QueueMutex);
    ReadyHook = hook;
}

bool TInputDescriptor::IsFinished() {
    auto result = Finished.load();
    if (!result && !NeedToNotifyInput.load()) {
        NeedToNotifyInput.store(true);
    }
    return result;
}

bool TInputDescriptor::IsEarlyFinished() {
    return EarlyFinished.load();
}

bool TInputDescriptor::PopDataChunk(TDataChunk& data) {
    // no RefreshMemoryPressure for an empty queue: pushes and pops refresh it, and a flip while nothing is queued
    // holds no sender back
    if (IsEmptyFast()) {
        return false;
    }
    std::lock_guard lock(QueueMutex);
    RefreshMemoryPressure();
    if (Queue.empty()) {
        NeedToNotifyInput.store(true);
        return false;
    } else {
        data = std::move(Queue.front().Data);
        PopStats.Chunks++;
        PopStats.Rows += data.Rows;
        PopStats.Bytes += data.Bytes;
        Queue.pop();
        QueueSize--;
        QueueBlockQuotaBytes -= TChannelFullInfo::BlockQuotaBytes(data.Bytes);
        QueueBytes -= data.Bytes;
        if (data.Finished) {
            Finishing.store(true);
        }
        InflightBytes -= data.Bytes;
        *InputBufferInflightBytes -= data.Bytes;
        if (QuotaManager) {
            QuotaManager->FreeQuota(Info.QuotaBytes(data.Bytes));
        }
        return true;
    }
}

bool TInputDescriptor::EarlyFinish() {
    if (!EarlyFinished.exchange(true)) {
        std::lock_guard lock(QueueMutex);
        if (!Queue.empty()) {
            std::queue<TInputItem> tmpQueue;
            Queue.swap(tmpQueue);
            QueueSize.store(0);
            const auto quotaBytes = GetQueueQuotaBytes();
            QueueBlockQuotaBytes = 0;
            auto queueBytes = QueueBytes.exchange(0);
            PopStats.Bytes += queueBytes;
            if (QuotaManager) {
                QuotaManager->FreeQuota(quotaBytes);
            }
            InflightBytes -= queueBytes;
            *InputBufferInflightBytes -= queueBytes;
            if (FinishPushed.load()) {
                Finishing.store(true);
            }
        }
        return true;
    }
    return false;
}

void TInputDescriptor::Terminate() {
}

void TInputDescriptor::AbortChannel(const TString& message) {
    if (!Aborted.exchange(true)) {
        ActorSystem->Send(Info.InputActorId, BuildTempUnavailableError(Info,
            TStringBuilder() << "Push-Pop: " << PushStats.Bytes.load() << '-' << PopStats.Bytes.load() << '=' << (PushStats.Bytes.load() - PopStats.Bytes.load())
            << ", Q: " << QueueBytes.load() << ", FP: " << FinishPushed.load() << ", F: " << Finished.load() << ", EF: " << EarlyFinished.load()
            << ", " << message
        ).Release());
    }
}

void TInputDescriptor::AbortChannelByMemoryLimit(ui64 bytes, IMemoryQuotaManager::TPtr quotaManager) {
    if (!Aborted.exchange(true)) {
        NDq::AbortChannelByMemoryLimit(ActorSystem, Info, quotaManager ? quotaManager : QuotaManager, bytes);
    }
}

ui32 TInputDescriptor::GetQueueSize() {
    std::lock_guard lock(QueueMutex);
    return Queue.size();
}

TInputBuffer::~TInputBuffer() {
    NodeState->TerminateInputDescriptor(Descriptor);
}

bool TInputBuffer::IsEmpty() {
    return Descriptor->IsEmpty();
}

void TInputBuffer::Push(TDataChunk&&) {
    Y_ENSURE(false, "TInputBuffer::Push not allowed");
}

bool TInputBuffer::IsFinished() {
    return Descriptor->IsFinished();
}

bool TInputBuffer::IsEarlyFinished() {
    return Descriptor->IsEarlyFinished();
}

bool TInputBuffer::Pop(TDataChunk& data) {
    auto result = Descriptor->PopDataChunk(data);
    // a flip of MemoryPressure refreshed by a push is reported by the next pop, empty or not
    if (result || !Descriptor->IsMemoryPressureReported()) {
        NodeState->UpdateProgress(Descriptor);
    }
    return result;
}

void TInputBuffer::EarlyFinish() {
    if (Descriptor->EarlyFinish()) {
        NodeState->UpdateProgress(Descriptor);
    }
}

void TInputBuffer::ExportPushStats(TDqAsyncStats& stats) {
    Descriptor->PushStats.Export(stats);
}

void TInputBuffer::ExportPopStats(TDqAsyncStats& stats) {
    Descriptor->PopStats.Export(stats);
}

TLocalBufferRegistry::~TLocalBufferRegistry() {
    std::lock_guard lock(Mutex);
    *LocalBufferCount -= LocalBuffers.size();
}

std::shared_ptr<TLocalBuffer> TLocalBufferRegistry::GetOrCreateLocalBuffer(const std::shared_ptr<TLocalBufferRegistry>& registry, const TChannelFullInfo& info, IMemoryQuotaManager::TPtr quotaManager) {
    std::unique_lock registryLock(Mutex);

    auto it = LocalBuffers.find(info);
    if (it != LocalBuffers.end()) {
        auto result = it->second.lock();
        if (result) {
            // The strong reference keeps the buffer alive. Release the registry lock before taking
            // the buffer lock, since a buffer can send actor events while holding its lock.
            registryLock.unlock();
            std::lock_guard bufferLock(result->Mutex);
            if (info.SrcStageId) {
                result->Info.SrcStageId = info.SrcStageId;
            }
            if (info.DstStageId) {
                result->Info.DstStageId = info.DstStageId;
            }
            // Planner-local producers can push without a quota manager before the consumer binds.
            // Include pending reloads. The executor can create an empty buffer before
            // the producer supplies the row type.
            if (!result->QuotaManager && quotaManager) {
                if (!result->InflightBytes.load()) {
                    result->Info.UseBlockMetadataQuota = info.UseBlockMetadataQuota;
                }
                const auto bytes = result->InflightQuotaBytes;
                if (!bytes || quotaManager->AllocateQuota(bytes, /* isOptional = */ false)) {
                    result->QuotaManager = std::move(quotaManager);
                } else if (!result->Aborted.exchange(true)) {
                    NDq::AbortChannelByMemoryLimit(result->ActorSystem, result->Info, quotaManager, bytes);
                }
            }
            return result;
        } else {
            LocalBuffers.erase(it);
        }
    }
    auto result = std::make_shared<TLocalBuffer>(registry, info, quotaManager, ActorSystem, MaxInflightBytes, MinInflightBytes, ColdInflightBytes,
        EnableSpillingBackpressure);
    LocalBuffers.emplace(info, result);
    (*LocalBufferCount)++;

    return result;
}

void TLocalBufferRegistry::DeleteLocalBufferInfo(const TChannelInfo& info) {
    (*LocalBufferCount)--;
    std::lock_guard lock(Mutex);
    // called from ~TLocalBuffer, whose entry is expired by now: a live one is a buffer created for the same
    // channel after this one expired, see GetOrCreateLocalBuffer, and it keeps the entry
    if (auto it = LocalBuffers.find(info); it != LocalBuffers.end() && it->second.expired()) {
        LocalBuffers.erase(it);
    }
}

TNodeState::~TNodeState() {
    std::lock_guard lock(Mutex);
    if (InputDescriptors.empty() && OutputDescriptors.empty()) {
        YDB_LOG_DEBUG_CTX(*ActorSystem, "DESTROYED",
            {"logPrefix", LogPrefix},
            {"nodeActorId", NodeActorId});
    } else {
        YDB_LOG_ERROR_CTX(*ActorSystem, "DESTROYED",
            {"logPrefix", LogPrefix},
            {"nodeActorId", NodeActorId},
            {"ID", InputDescriptors.size()},
            {"OD", OutputDescriptors.size()});
        FailDescriptors("Node session destroyed with the channel still open");
    }
    *OutputBufferCount -= OutputDescriptors.size();
    *InputBufferCount -= InputDescriptors.size();
    *OutputBufferInflightBytes -= InflightBytes.load();
    *OutputBufferInflightMessages -= Queue.size();
    *OutputBufferWaiterCount -= WaitersQueue.size();
    *OutputBufferWaiterBytes -= WaiterBytes.load();
    *OutputBufferWaiterMessages -= WaiterMessages.load();
}

void TNodeState::FailDescriptors(const TString& reason) {
    FailInputs(NActors::TActorId{}, 0, reason);
    FailOutputs(reason);
}

void TNodeState::PushDataChunk(TDataChunk&& data, std::shared_ptr<TOutputDescriptor> descriptor) {
    auto bytes = data.Bytes;
    auto rows = data.Rows;

    // hot path is lock free, the chunk is not tracked by the quota if QuotaManager is not assigned yet
    bool quoted = descriptor->IsQuotaAssigned();
    if (quoted && !descriptor->AllocateChunkQuota(bytes)) {
        descriptor->AbortChannelByMemoryLimit(descriptor->Info.QuotaBytes(bytes));
        return;
    }

    // WaitQueueSize counts a chunk SendFromWaiters has taken off the WaitQueue until the chunk has its SeqNo,
    // so that the lock free check below never lets a push of the channel overtake an older chunk
    if (descriptor->WaitQueueSize.load()) {
        // we are not allowed to reorder messages
        std::lock_guard lock(descriptor->WaitQueueMutex);
        if (descriptor->Aborted.load()) {
            // never to be sent, see DrainAbortedWaiter
            if (quoted) {
                descriptor->FreeChunkQuota(bytes);
            }
            return;
        }
        if (!descriptor->WaitQueue.empty()) {

            if (!descriptor->PrepareWaitQuota(quoted, bytes)) {
                descriptor->AbortChannelByMemoryLimit(descriptor->Info.QuotaBytes(bytes));
                return;
            }

            descriptor->WaitQueue.push(std::move(data));
            descriptor->WaitQueueBytes += bytes;
            descriptor->WaitQueueSize++;

            WaiterBytes += bytes;
            WaiterMessages++;
            *OutputBufferWaiterBytes += bytes;
            (*OutputBufferWaiterMessages)++;

            return;
        }
    }

    // A lock free guess at the admission below: the message is built before the lock when it is likely to go,
    // and the chunk goes straight to the WaitQueue when it is not. The admission is decided under Mutex as
    // before, and a wrong guess costs a wasted build, or a turn as a waiter which the next ack or
    // TEvSendWaiters ends
    if (Reconciliation.load() == 0 && InflightBytes.load() < Limits.RemoteSessionInflightBytes) {
        // declared before the lock: one which is not sent is destroyed after it
        auto ev = BuildDataEvent(data, *descriptor);
        bool sent = false;
        {
            // in Reconciliation state we do not send new messages
            std::lock_guard lock(Mutex);
            if (Reconciliation.load() == 0 && InflightBytes.load() < Limits.RemoteSessionInflightBytes && Queue.size() < MaxInflightMessages
                && descriptor->CheckGenMajor(GenMajor, "Inconsistent Send GenMajor")) {
                auto item = std::make_shared<TOutputItem>(std::move(data), descriptor, quoted);
                item->SeqNo = ++SeqNo;
                item->ChannelSeqNo = descriptor->SeqNo.fetch_add(1) + 1;
                item->Leading = descriptor->Leading.exchange(false);
                if (Queue.empty()) {
                    LastQueueProgress.store(TInstant::Now());
                }
                Queue.push_back(item);
                SendDataEvent(std::move(ev), *item);
                InflightBytes += bytes;
                sent = true;
            }
        }
        if (sent) {
            descriptor->AddPopChunk(bytes, rows);
            SendCount++;
            (*SessionMessagesSent)++;
            *OutputBufferInflightBytes += bytes;
            (*OutputBufferInflightMessages)++;
            return;
        }
        PrebuildMisses++;
    }

    bool result = false;

    std::lock_guard lock(descriptor->WaitQueueMutex);

    // A chunk of an aborted channel is never sent, and nothing would take it off the WaitQueue: the channel
    // left WaitersQueue for good in SendFromWaiters, or will do so there, see DrainAbortedWaiter
    if (descriptor->Aborted.load()) {
        if (quoted) {
            descriptor->FreeChunkQuota(bytes);
        }
        return;
    }

    if (!descriptor->PrepareWaitQuota(quoted, bytes)) {
        descriptor->AbortChannelByMemoryLimit(descriptor->Info.QuotaBytes(bytes));
        return;
    }

    if (descriptor->WaitQueue.empty()) {
        descriptor->WaitTimestamp = data.Timestamp;
        result = true;
    }
    descriptor->WaitQueue.push(std::move(data));
    descriptor->WaitQueueBytes += bytes;
    descriptor->WaitQueueSize++;

    WaiterBytes += bytes;
    WaiterMessages++;
    *OutputBufferWaiterBytes += bytes;
    (*OutputBufferWaiterMessages)++;

    if (result) {
        std::lock_guard lock(Mutex);
        // rare race is possible when Queue was emptied during PushDataChunk, we should explicitly process waiters in this case
        auto forceSendWaiters = Queue.empty();
        WaitersQueue.push(descriptor);
        WaitersQueueSize++;
        (*OutputBufferWaiterCount)++;
        if (forceSendWaiters) {
            ActorSystem->Send(NodeActorId, NActors::NewEvent<TEvPrivate::TEvSendWaiters>());
        }
    }
}

THolder<TEvDqCompute::TEvChannelDataV2> TNodeState::BuildDataEvent(const TDataChunk& data, const TOutputDescriptor& descriptor) {
    auto ev = MakeHolder<TEvDqCompute::TEvChannelDataV2>();

    // the channel id and the actor ids of Info never change, unlike the stage ids, see GetOrCreateOutputDescriptor
    NActors::ActorIdToProto(descriptor.Info.OutputActorId, ev->Record.MutableSrcActorId());
    NActors::ActorIdToProto(descriptor.Info.InputActorId, ev->Record.MutableDstActorId());
    ev->Record.SetChannelId(descriptor.Info.ChannelId);

    if (!data.Buffer.Empty()) {
        ev->Record.SetPayloadId(ev->AddPayload(MakeReadOnlyRope(data.Buffer)));
        ev->Record.SetTransportVersion(data.TransportVersion);
        ev->Record.SetValuePackerVersion(ToProto(data.PackerVersion));
    }
    ev->Record.SetRows(data.Rows);
    ev->Record.SetBytes(data.Bytes);
    if (data.Finished) {
        ev->Record.SetFinished(true);
    }
    if (data.ConfirmFinish) {
        ev->Record.SetConfirmFinish(true);
    }

    if (data.Checkpoint) {
        *ev->Record.MutableCheckpoint() = data.Checkpoint.GetRef();
    }

    if (data.Watermark) {
        *ev->Record.MutableWatermark() = data.Watermark.GetRef();
    }

    return ev;
}

void TNodeState::SendDataEvent(THolder<TEvDqCompute::TEvChannelDataV2> ev, const TOutputItem& item) {
    Y_ENSURE(InputNodeActorId);

    ev->Record.SetGenMajor(GenMajor);
    ev->Record.SetGenMinor(GenMinor);
    ev->Record.SetSeqNo(item.SeqNo);
    ev->Record.SetChannelSeqNo(item.ChannelSeqNo);
    if (item.Leading) {
        ev->Record.SetLeading(true);
    }
    Y_ABORT_UNLESS(!item.Descriptor->Leading.load());

    ui32 flags = SendFlags(DqIcChannelData);
#if !defined(NDEBUG)
    if (auto failCount = FailureLossSend.load(); failCount > 0) {
        FailureLossSend.store(failCount - 1);
        if (flags & NActors::IEventHandle::FlagSubscribeOnSession) {
            Subscribed.store(false); // the lost send has not subscribed
        }
    } else {
        if (auto failCount = FailureDoubleSend.load(); failCount > 0) {
            FailureDoubleSend.store(failCount - 1);
            auto ev2 = MakeHolder<TEvDqCompute::TEvChannelDataV2>();
            ev2->Record = ev->Record;
            // one subscription per flag: two dropped ones would bring two TEvNodeDisconnected
            ActorSystem->Send(new NActors::IEventHandle(InputNodeActorId, NodeActorId, ev2.Release(),
                flags & ~NActors::IEventHandle::FlagSubscribeOnSession, item.SeqNo));
        }
#endif
#if !defined(NDEBUG)
        YDB_LOG_TRACE_CTX(*ActorSystem, "SEND DATA",
            {"logPrefix", LogPrefix},
            {"g", GenMajor},
            {"genMinor", GenMinor},
            {"seqNo", item.SeqNo},
            {"channelSeqNo", item.ChannelSeqNo},
            {"channelId", item.Descriptor->Info.ChannelId},
            {"leading", item.Leading},
            {"finished", item.Data.Finished},
            {"bytes", item.Data.Bytes});
#endif
        ActorSystem->Send(new NActors::IEventHandle(InputNodeActorId, NodeActorId, ev.Release(), flags, item.SeqNo));
#if !defined(NDEBUG)
    }
#endif
}

void TNodeState::SendMessage(const TOutputItem& item) {
    SendDataEvent(BuildDataEvent(item.Data, *item.Descriptor), item);
}

void TNodeState::FailInputs(const NActors::TActorId& outputNodeActorId, ui64 outputNodeGenMajor, const TString& reason) {
    if (InputDescriptors.empty()) {
        return;
    }

    std::vector<TChannelInfo> failedBuffers;

    for (auto& [info, descriptor] : InputDescriptors) {
        if (!descriptor->IsFinished()) {
            // a descriptor which has not heard from any peer yet is fine with the peer which comes; it is
            // as bound to a session which goes as the others
            bool mismatch = descriptor->OutputNodeGenMajor
                && (descriptor->OutputNodeActorId != outputNodeActorId || descriptor->OutputNodeGenMajor != outputNodeGenMajor);
            if (!outputNodeActorId || mismatch) {
                TStringBuilder message;
                if (outputNodeActorId) {
                    // the same actor at a higher generation has reconciled, not restarted
                    message << (descriptor->OutputNodeActorId != outputNodeActorId
                            ? "Peer node session has been replaced"
                            : "Peer node session has advanced its generation")
                        << ", OutputNodeActorId=" << descriptor->OutputNodeActorId
                        << ", OutputNodeGenMajor=" << descriptor->OutputNodeGenMajor
                        << " DO NOT MATCH outputNodeActorId=" << outputNodeActorId
                        << ", outputNodeGenMajor=" << outputNodeGenMajor;
                } else {
                    // no peer to name here, and an empty id would read as a mismatch which never happened
                    message << reason
                        << ", OutputNodeActorId=" << descriptor->OutputNodeActorId
                        << ", OutputNodeGenMajor=" << descriptor->OutputNodeGenMajor;
                }
                message << ", Session=" << LogPrefix << ", Log=" << GetReconciliationLog();
                descriptor->AbortChannel(message);
                failedBuffers.push_back(info);
#if !defined(NDEBUG)
                YDB_LOG_TRACE_CTX(*ActorSystem, "ID ERASE/FAIL",
                    {"logPrefix", LogPrefix},
                    {"channelId", descriptor->Info.ChannelId},
                    {"OA", descriptor->Info.OutputActorId},
                    {"IA", descriptor->Info.InputActorId},
                    {"earlyFinished", descriptor->EarlyFinished.load()},
                    {"popBytes", descriptor->PopStats.Bytes.load()},
                    {"finishing", descriptor->Finishing.load()},
                    {"finished", descriptor->Finished.load()});
#endif
            }
        }
    }

    *InputBufferCount -= failedBuffers.size();
    if (failedBuffers.size() == InputDescriptors.size()) {
        InputDescriptors.clear();
    } else {
        for (auto info : failedBuffers) {
            InputDescriptors.erase(info);
        }
    }
}

void TNodeState::FailOutputs(const TString& reason) {
    if (OutputDescriptors.empty()) {
        return;
    }

    for (auto& [info, descriptor] : OutputDescriptors) {
        descriptor->AbortChannel(
            TStringBuilder() << reason
            << ", EF=" << descriptor->EarlyFinished.load()
            << ", FP=" << descriptor->FinishPushed.load()
            << ", F=" << descriptor->Finished.load()
            << ", T=" << descriptor->Terminated.load()
            << ", A=" << descriptor->Aborted.load()
            << ", Session=" << LogPrefix << ", Log=" << GetReconciliationLog()
        );
    }

    *OutputBufferCount -= OutputDescriptors.size();
    OutputDescriptors.clear();
}

void TNodeState::SendAck(THolder<TEvDqCompute::TEvChannelAckV2>& evAck, ui64 cookie) {
    ui32 flags = SendFlags(DqIcChannelControl);

    ActorSystem->Send(new NActors::IEventHandle(OutputNodeActorId, NodeActorId, evAck.Release(), flags, cookie));
}

void TNodeState::SendAckWithError(ui64 cookie, const TString& message) {
    auto evAck = MakeHolder<TEvDqCompute::TEvChannelAckV2>();

    evAck->Record.SetGenMajor(OutputNodeGenMajor.load());
    evAck->Record.SetGenMinor(OutputNodeGenMinor.load());
    evAck->Record.SetStatus(NYql::NDqProto::TEvChannelAckV2::ERROR);
    evAck->Record.SetSeqNo(ConfirmedSeqNo.load(std::memory_order_relaxed));
    evAck->Record.SetMessage(message);

    SendAck(evAck, cookie);
}

void TNodeState::HandleChannelData(TEvDqCompute::TEvChannelDataV2::TPtr& ev) {

    auto& record = ev->Get()->Record;

    TChannelFullInfo info(record.GetChannelId(),
        NActors::ActorIdFromProto(record.GetSrcActorId()),
        NActors::ActorIdFromProto(record.GetDstActorId()), 0, 0, TCollectStatsLevel::None);

    auto descriptor = GetOrCreateInputDescriptor(info, nullptr, false, record.GetLeading());
    if (!descriptor) {
        // do not auto create if not leading and fail sender except finish confirmation
        TString errorMessage = TStringBuilder() << "NOT FOUND ID, ChannelId=" << info.ChannelId
        << ", OA=" << info.OutputActorId << ", IA=" << info.InputActorId
        << ", Bytes=" << record.GetBytes() << ", L=" << record.GetLeading()
        << ", F=" << record.GetFinished() << ", CF=" << record.GetConfirmFinish()
        << ", Log=" << GetReconciliationLog();
        YDB_LOG_WARN_CTX(*ActorSystem, "",
            {"logPrefix", LogPrefix},
            {"errorMessage", errorMessage});
        if (record.GetConfirmFinish()) {
            // the consumer has let go of the channel already, nobody waits for the confirmation; it is
            // still confirmed, or the sender holds it in its queue
            SendAckOk(info, ev->Cookie);
        } else {
            SendAckWithError(ev->Cookie, errorMessage);
        }
        return;
    }

    if (descriptor->OutputNodeGenMajor) {
        if (descriptor->OutputNodeActorId != OutputNodeActorId || descriptor->OutputNodeGenMajor != OutputNodeGenMajor.load()) {
            descriptor->Terminate();
            TString errorMessage = TStringBuilder() << "MISMATCH ID G=" << descriptor->OutputNodeGenMajor
                << ", Peer=" << descriptor->OutputNodeGenMajor << " vs G=" << OutputNodeGenMajor.load()
                << ", Peer=" << OutputNodeActorId
                << ", ChannelId=" << info.ChannelId
                << ", OA=" << info.OutputActorId << ", IA=" << info.InputActorId
                << ", Bytes=" << record.GetBytes() << ", L=" << record.GetLeading()
                << ", F=" << record.GetFinished() << ", CF=" << record.GetConfirmFinish()
                << ", Log=" << GetReconciliationLog();

#if !defined(NDEBUG)
            YDB_LOG_TRACE_CTX(*ActorSystem, "ID ERASE/GEN",
                {"logPrefix", LogPrefix},
                {"errorMessage", errorMessage});
#endif
            {
                std::lock_guard lock(Mutex);
                // by identity, as TerminateInputDescriptor does: a Leading resend may have replaced it already
                if (auto it = InputDescriptors.find(info); it != InputDescriptors.end() && it->second == descriptor) {
                    InputDescriptors.erase(it);
                    (*InputBufferCount)--;
                }
            }
            SendAckWithError(ev->Cookie, errorMessage);
            return;
        }
    } else {
        descriptor->OutputNodeActorId = OutputNodeActorId;
        descriptor->OutputNodeGenMajor = OutputNodeGenMajor.load();
    }

    TDataChunk data(TChunkedBuffer(), record.GetRows(), record.GetTransportVersion(),
      FromProto(record.GetValuePackerVersion()), record.GetFinished());

    if (ev->Get()->GetPayloadCount() > 0) {
        data.Buffer = MakeChunkedBuffer(ev->Get()->GetPayload(record.GetPayloadId()));
        // data.Timestamp = TInstant::MicroSeconds(record.GetSendTime());
    }
    data.Bytes = record.GetBytes();
    if (!record.GetConfirmFinish()) {
        Y_ENSURE(data.Bytes > data.Buffer.Size(), "data.Bytes " << data.Bytes << " data.Buffer.Size() " << data.Buffer.Size()); // record.GetBytes() == data.Buffer.Size() + const
    }

    if (record.HasWatermark()) {
        data.Watermark = record.GetWatermark();
    }
    if (record.HasCheckpoint()) {
        data.Checkpoint = record.GetCheckpoint();
    }
    if (record.GetConfirmFinish()) {
        data.ConfirmFinish = true;
#if !defined(NDEBUG)
        YDB_LOG_TRACE_CTX(*ActorSystem, "CONFIRM FINISH",
            {"logPrefix", LogPrefix},
            {"channelId", info.ChannelId},
            {"OA", info.OutputActorId},
            {"IA", info.InputActorId});
#endif
    }
    auto correctSeqNo = true;
    if (auto channelSeqNo = record.GetChannelSeqNo()) {
        auto descriptorSeqNo = descriptor->SeqNo.load();
        if (channelSeqNo <= descriptorSeqNo) {
            YDB_LOG_WARN_CTX(*ActorSystem, "IGNORE CHANNEL SEQNO",
                {"logPrefix", LogPrefix},
                {"#_ID.SeqNo", descriptorSeqNo},
                {"#_record.ChannelSeqNo", channelSeqNo},
                {"channelId", info.ChannelId},
                {"OA", info.OutputActorId},
                {"IA", info.InputActorId},
                {"log", GetReconciliationLog()});
            correctSeqNo = false;
        } else if (channelSeqNo == descriptorSeqNo + 1) {
            descriptor->SeqNo++;
        } else {
            TString errorMessage = TStringBuilder() << "CHANNEL SEQNO ID.SeqNo=" << descriptorSeqNo
                << ", record.ChannelSeqNo=" << channelSeqNo
                << ", ChannelId=" << info.ChannelId
                << ", OA=" << info.OutputActorId << ", IA=" << info.InputActorId
                << ", Bytes=" << record.GetBytes() << ", L=" << record.GetLeading()
                << ", F=" << record.GetFinished() << ", CF=" << record.GetConfirmFinish()
                << ", Log=" << GetReconciliationLog();
            YDB_LOG_ERROR_CTX(*ActorSystem, "INCORRECT",
                {"logPrefix", LogPrefix},
                {"errorMessage", errorMessage});
            descriptor->AbortChannel(errorMessage);
            correctSeqNo = false;
        }
    }
    if (correctSeqNo && descriptor->PushDataChunk(std::move(data))) {
        UpdateProgress(descriptor);
    }

    SendAckOk(info, ev->Cookie);
}

void TNodeState::SendAckOk(const TChannelInfo& info, ui64 cookie) {
    auto evAck = MakeHolder<TEvDqCompute::TEvChannelAckV2>();

    evAck->Record.SetGenMajor(OutputNodeGenMajor.load());
    evAck->Record.SetGenMinor(OutputNodeGenMinor.load());
    evAck->Record.SetStatus(NYql::NDqProto::TEvChannelAckV2::OK);
    evAck->Record.SetSeqNo(ConfirmedSeqNo.load(std::memory_order_relaxed));

    NActors::ActorIdToProto(info.OutputActorId, evAck->Record.MutableSrcActorId());
    NActors::ActorIdToProto(info.InputActorId, evAck->Record.MutableDstActorId());
    evAck->Record.SetChannelId(info.ChannelId);

    // no EarlyFinished and PopBytes here, see HandleAck: progress goes with TEvChannelUpdateV2
    SendAck(evAck, cookie);
}

void TNodeState::HandleDisconnected(NActors::TEvInterconnect::TEvNodeDisconnected::TPtr&) {
    YDB_LOG_WARN_CTX(*ActorSystem, "DISCONNECTED",
        {"logPrefix", LogPrefix});
    std::lock_guard lock(Mutex);
    Subscribed.store(false);
    StartReconciliation(false, 'D');
}

void TNodeState::HandleUndelivered(NActors::TEvents::TEvUndelivered::TPtr& ev) {

    switch (ev->Get()->SourceType) {
        case TEvDqCompute::TEvChannelDataV2::EventType: {
            TReleaseGuard release{*this};
            std::lock_guard lock(Mutex);
            if (ev->Get()->Reason == NActors::TEvents::TEvUndelivered::ReasonActorUnknown) {
                if (Reconciliation.load() == 0) { // ignore errors in recovery
                    // The bounce names the actor the message was addressed to. InputNodeActorId changes
                    // only with a major reconciliation, which resends the queue to the actor replacing it,
                    // so a bounce naming anyone else is the echo of a superseded copy: acting on it would
                    // advance the generation under a live peer, which then fails the unfinished channels
                    // bound to the previous one.
                    if (ev->Sender != InputNodeActorId) {
                        YDB_LOG_DEBUG_CTX(*ActorSystem, "UNDELIVERED/STALE, InputNodeActorId",
                            {"logPrefix", LogPrefix},
                            {"inputNodeActorId", InputNodeActorId},
                            {"sender", ev->Sender});
                    } else {
                        YDB_LOG_WARN_CTX(*ActorSystem, "UNDELIVERED/UNKNOWN, InputNodeActorId",
                            {"logPrefix", LogPrefix},
                            {"inputNodeActorId", InputNodeActorId},
                            {"sender", ev->Sender});
                        StartReconciliation(true, 'U');
                    }
                }
            } else {
                YDB_LOG_WARN_CTX(*ActorSystem, "UNDELIVERED/OTHER",
                    {"logPrefix", LogPrefix});
                StartReconciliation(false, 'O');
            }
            break;
        }
        case TEvDqCompute::TEvChannelDiscoveryV2::EventType: {
            // No reconciliation on purpose: DoReconciliation sends every discovery, so one is always in
            // progress here and owns the retry. The bounce returns at once, so retrying on it would spend
            // every attempt in microseconds and destroy the session with all of its channels.
            std::lock_guard lock(Mutex);
            if (ev->Get()->Reason == NActors::TEvents::TEvUndelivered::ReasonActorUnknown) {
                YDB_LOG_WARN_CTX(*ActorSystem, "UNDELIVERED DISCOVERY/UNKNOWN, no channel service on the peer node",
                    {"logPrefix", LogPrefix},
                    {"g", GenMajor},
                    {"genMinor", GenMinor},
                    {"log", GetReconciliationLog()});
            } else {
                // Subscribed mirrors the interconnect session: a dropped event carrying
                // FlagSubscribeOnSession is answered with TEvNodeDisconnected, which clears the flag.
                YDB_LOG_WARN_CTX(*ActorSystem, "UNDELIVERED DISCOVERY/DISCONNECTED",
                    {"logPrefix", LogPrefix},
                    {"g", GenMajor},
                    {"genMinor", GenMinor},
                    {"log", GetReconciliationLog()});
            }
            break;
        }
        case TEvDqCompute::TEvChannelAckV2::EventType: {
            // Ack will be requested by peer with next reconciliation
            YDB_LOG_WARN_CTX(*ActorSystem, "UNDELIVERED ACK",
                {"logPrefix", LogPrefix});
            break;
        }
        case TEvDqCompute::TEvChannelUpdateV2::EventType: {
            // Updates will be resend after next reconciliation
            YDB_LOG_WARN_CTX(*ActorSystem, "UNDELIVERED UPDATE",
                {"logPrefix", LogPrefix});
            break;
        }
    }
}

void TNodeState::ConnectSession(NActors::TActorId& sender, ui64 genMajor, ui64 genMinor) {
    if (OutputNodeActorId == sender && OutputNodeGenMajor.load() == genMajor) {
#if !defined(NDEBUG)
        YDB_LOG_TRACE_CTX(*ActorSystem, "RECONNECTED",
            {"logPrefix", LogPrefix},
            {"outputNodeActorId", sender},
            {"PG", genMajor},
            {"genMinor", genMinor});
#endif
    } else {
        OutputNodeActorId = sender;
        OutputNodeGenMajor.store(genMajor);
        ConfirmedSeqNo.store(0, std::memory_order_relaxed);
        YDB_LOG_DEBUG_CTX(*ActorSystem, "RECONNECTED",
            {"logPrefix", LogPrefix},
            {"outputNodeActorId", sender},
            {"PG", genMajor},
            {"genMinor", genMinor});
    }
    OutputNodeGenMinor.store(genMinor);
    PublishPeer();
    FailInputs(OutputNodeActorId, OutputNodeGenMajor.load());
}

void TNodeState::PublishPeer() {
    auto seq = PeerSeq.load(std::memory_order_relaxed);
    PeerSeq.store(seq + 1, std::memory_order_relaxed);
    std::atomic_thread_fence(std::memory_order_release);
    PeerActorIdX1.store(OutputNodeActorId.RawX1(), std::memory_order_relaxed);
    PeerActorIdX2.store(OutputNodeActorId.RawX2(), std::memory_order_relaxed);
    PeerGenMajor.store(OutputNodeGenMajor.load(), std::memory_order_relaxed);
    PeerGenMinor.store(OutputNodeGenMinor.load(), std::memory_order_relaxed);
    PeerSeq.store(seq + 2, std::memory_order_release);
}

TNodeState::TPeer TNodeState::ReadPeer() const {
    while (true) {
        auto seq = PeerSeq.load(std::memory_order_acquire);
        if (seq & 1) {
            continue; // the writer is in the middle, for a few stores
        }
        TPeer peer{
            NActors::TActorId(PeerActorIdX1.load(std::memory_order_relaxed), PeerActorIdX2.load(std::memory_order_relaxed)),
            PeerGenMajor.load(std::memory_order_relaxed),
            PeerGenMinor.load(std::memory_order_relaxed)};
        std::atomic_thread_fence(std::memory_order_acquire);
        if (PeerSeq.load(std::memory_order_relaxed) == seq) {
            return peer;
        }
    }
}

void TNodeState::HandleDiscovery(TEvDqCompute::TEvChannelDiscoveryV2::TPtr& ev) {

    LastPeerActivity.store(TInstant::Now());
    auto& record = ev->Get()->Record;

    std::lock_guard lock(Mutex);
    ConnectSession(ev->Sender, record.GetGenMajor(), record.GetGenMinor());

    auto evAck = MakeHolder<TEvDqCompute::TEvChannelAckV2>();

    evAck->Record.SetGenMajor(OutputNodeGenMajor.load());
    evAck->Record.SetGenMinor(OutputNodeGenMinor.load());
    auto confirmedSeqNo = ConfirmedSeqNo.load(std::memory_order_relaxed);
    evAck->Record.SetStatus(record.GetSeqNo() <= confirmedSeqNo ? NYql::NDqProto::TEvChannelAckV2::OK : NYql::NDqProto::TEvChannelAckV2::RESEND);
    evAck->Record.SetSeqNo(confirmedSeqNo);

    ui32 flags = SendFlags(DqIcChannelControl);

    ActorSystem->Send(new NActors::IEventHandle(OutputNodeActorId, NodeActorId, evAck.Release(), flags, ev->Cookie));

    ResendUpdates();
}

void TNodeState::ResendUpdates() {
    if (!OutputNodeActorId) {
        return;
    }
    // pairs with the fence in SendUpdateProgress, for a consumer which found no peer
    std::atomic_thread_fence(std::memory_order_seq_cst);
    // after ConnectSession has published the peer: an update a consumer sends meanwhile to the previous one is
    // either before this resend under UpdateMutex, or reads the new peer itself
    for (auto& [_, descriptor] : InputDescriptors) {
        if (descriptor->EarlyFinished.load() || descriptor->PushStats.Bytes.load()) {
            UpdateProgress(descriptor);
        }
    }
}

void TNodeState::HandleData(TEvDqCompute::TEvChannelDataV2::TPtr& ev) {

    // Data is proof the peer is alive, obsolete data as much as any: without this a session whose channels
    // are all inbound looks idle to HandleCleanup however much the peer streams to it.
    LastPeerActivity.store(TInstant::Now());

    auto& record = ev->Get()->Record;
    auto genMajor = record.GetGenMajor();
    auto genMinor = record.GetGenMinor();
    auto seqNo = record.GetSeqNo();

    if (OutputNodeActorId != ev->Sender || OutputNodeGenMajor.load() != genMajor || OutputNodeGenMinor.load() != genMinor) {
        YDB_LOG_DEBUG_CTX(*ActorSystem, "OBSOLETE DATA, vs",
            {"logPrefix", LogPrefix},
            {"outputNodeActorId", OutputNodeActorId},
            {"#_,_G", OutputNodeGenMajor.load()},
            {"#_OutputNodeGenMinor.load", OutputNodeGenMinor.load()},
            {"sender", ev->Sender},
            {"#_dup_,_G", genMajor},
            {"genMinor", genMinor},
            {"seqNo", seqNo});
        return;
    } else {
#if !defined(NDEBUG)
        YDB_LOG_TRACE_CTX(*ActorSystem, "RECV DATA",
            {"logPrefix", LogPrefix},
            {"g", genMajor},
            {"genMinor", genMinor},
            {"seqNo", seqNo},
            {"channelSeqNo", record.GetChannelSeqNo()},
            {"channelId", record.GetChannelId()},
            {"leading", record.GetLeading()},
            {"finished", record.GetFinished()},
            {"bytes", record.GetBytes()});
#endif
    }

    auto confirmedSeqNo = ConfirmedSeqNo.load(std::memory_order_relaxed);

    if (seqNo <= confirmedSeqNo) {
        YDB_LOG_WARN_CTX(*ActorSystem, "DATA/IGNORED",
            {"logPrefix", LogPrefix},
            {"seqNo", seqNo},
            {"confirmedSeqNo", confirmedSeqNo});
        return;
    }

    if (seqNo - confirmedSeqNo > 1) {
        if (!ResendAsked.exchange(true)) {
            YDB_LOG_WARN_CTX(*ActorSystem, "DATA/RESEND",
                {"logPrefix", LogPrefix},
                {"seqNo", seqNo},
                {"confirmedSeqNo", confirmedSeqNo});

            auto evAck = MakeHolder<TEvDqCompute::TEvChannelAckV2>();

            evAck->Record.SetGenMajor(OutputNodeGenMajor.load());
            evAck->Record.SetGenMinor(OutputNodeGenMinor.load());
            evAck->Record.SetStatus(NYql::NDqProto::TEvChannelAckV2::RESEND);
            evAck->Record.SetSeqNo(confirmedSeqNo + 1);

            ui32 flags = SendFlags(DqIcChannelControl);

            ActorSystem->Send(new NActors::IEventHandle(OutputNodeActorId, NodeActorId, evAck.Release(), flags, ev->Cookie));
        }
        return;
    }

    // happy path
    ResendAsked.store(false);
    ConfirmedSeqNo.store(confirmedSeqNo + 1, std::memory_order_relaxed);
    HandleChannelData(ev);
}

std::shared_ptr<TOutputDescriptor> TNodeState::PopWaiterLocked() {
    // Re-checked for every waiter message: PushDataChunk adds from the producer threads, and a snapshot would drain
    // waiters well past the window. Checked before the bytes are added, so exceeded by at most one message.
    if (Reconciliation.load() > 0 || InflightBytes.load() >= Limits.RemoteSessionInflightBytes
        || Queue.size() >= MaxInflightMessages || WaitersQueue.empty()) {
        return {};
    }
    auto waiter = WaitersQueue.top();
    WaitersQueue.pop();
    WaitersQueueSize--;
    (*OutputBufferWaiterCount)--;
    return waiter;
}

// The HandleAck pop sites release the bytes under Mutex before any early return, so InflightBytes matches
// the Queue here.
void TNodeState::SendFromWaiters(std::shared_ptr<TOutputDescriptor> waiter) {

    if (!waiter) {
        // Lock free: a waiter which registers after this load either finds the Queue empty and sends
        // TEvSendWaiters, or is picked up after the ack of a queued message, see PushDataChunk
        if (Reconciliation.load() > 0 || WaitersQueueSize.load() == 0) {
            return;
        }
        std::lock_guard lock(Mutex);
        waiter = PopWaiterLocked();
    }

    while (waiter) {
        std::shared_ptr<TOutputDescriptor> next;

        // TODO: Handle delayed (spilled) data

        if (waiter->CheckGenMajor(GenMajor, "Inconsistent Waiter Gen")) {
            ui64 bytes = 0;

            {
                std::lock_guard lock(waiter->WaitQueueMutex);
                Y_ENSURE(!waiter->WaitQueue.empty());

                auto& data = waiter->WaitQueue.front();
                bytes = data.Bytes;

                // unquoted chunks always precede quoted ones in the WaitQueue, see TOutputDescriptor::PrepareWaitQuota
                const bool quoted = !waiter->UnquotedWaitBytes;
                // built off Mutex, the WaitQueueMutex held keeps the rest of the channel behind this chunk meanwhile
                auto ev = BuildDataEvent(data, *waiter);
                auto item = std::make_shared<TOutputItem>(std::move(data), waiter, quoted);
                if (!quoted) {
                    Y_DEBUG_ABORT_UNLESS(waiter->UnquotedWaitBytes >= bytes,
                        "UnquotedWaitBytes underflow: %" PRIu64 " < %" PRIu64, waiter->UnquotedWaitBytes, bytes);
                    // clamped on purpose: an underflow here would make UnquotedWaitBytes wrap and every
                    // subsequent chunk of the descriptor would be treated as unquoted, leaking the quota
                    waiter->UnquotedWaitBytes -= std::min(waiter->UnquotedWaitBytes, bytes);
                } else if (bytes) {
                    waiter->WaitQueueQuotaBytes -= waiter->Info.QuotaBytes(bytes);
                }
                waiter->AddPopChunk(bytes, item->Data.Rows);
                waiter->WaitQueue.pop();
                waiter->WaitQueueBytes -= bytes;
                OnWaiterDequeued();

                std::lock_guard lock1(Mutex);

                if (!waiter->WaitQueue.empty()) {
                    waiter->WaitTimestamp = waiter->WaitQueue.front().Timestamp;
                    WaitersQueue.push(waiter);
                    WaitersQueueSize++;
                    (*OutputBufferWaiterCount)++;
                }

                item->SeqNo = ++SeqNo;
                item->ChannelSeqNo = waiter->SeqNo.fetch_add(1) + 1;
                item->Leading = waiter->Leading.exchange(false);
                if (Queue.empty()) {
                    LastQueueProgress.store(TInstant::Now());
                }
                Queue.push_back(item);
                SendDataEvent(std::move(ev), *item);
                InflightBytes += bytes;
                // Only now, when the chunk has its SeqNo: until then a push of the channel must not skip the
                // WaitQueue, see TNodeState::PushDataChunk, or it would overtake this chunk
                waiter->WaitQueueSize--;
                next = PopWaiterLocked();
            }

            SendCount++;
            (*SessionMessagesSent)++;
            *OutputBufferInflightBytes += bytes;
            (*OutputBufferInflightMessages)++;
            WaiterBytes -= bytes;
            WaiterMessages--;
            *OutputBufferWaiterBytes -= bytes;
            (*OutputBufferWaiterMessages)--;
        } else {
            DrainAbortedWaiter(waiter);
            std::lock_guard lock(Mutex);
            next = PopWaiterLocked();
        }

        waiter = std::move(next);
    }
}

void TNodeState::DrainAbortedWaiter(const std::shared_ptr<TOutputDescriptor>& descriptor) {
    // CheckGenMajor has failed, so the channel is aborted: nothing enters the WaitQueue once the lock below is
    // released, see PushDataChunk, and the chunks are destroyed after it
    std::queue<TDataChunk> drained;
    ui64 bytes = 0;
    ui64 size = 0;
    ui64 quotedBytes = 0;
    {
        std::lock_guard lock(descriptor->WaitQueueMutex);
        drained.swap(descriptor->WaitQueue);
        bytes = descriptor->WaitQueueBytes.exchange(0);
        size = descriptor->WaitQueueSize.exchange(0);
        quotedBytes = std::exchange(descriptor->WaitQueueQuotaBytes, 0);
        descriptor->UnquotedWaitBytes = 0;
    }
    // a quoted chunk means the QuotaManager is assigned, see TOutputDescriptor::PrepareWaitQuota
    if (quotedBytes) {
        descriptor->GetQuotaManager()->FreeQuota(quotedBytes);
    }
    WaiterBytes -= bytes;
    WaiterMessages -= size;
    *OutputBufferWaiterBytes -= bytes;
    *OutputBufferWaiterMessages -= size;
}

void TNodeState::FreeReleasedItems() {
    ReleasedItems.clear();
    // a whole window may leave at once, e.g. with the ack of a reconciliation, the capacity is not kept for it
    if (ReleasedItems.capacity() > 256) {
        ReleasedItems.shrink_to_fit();
    }
}

ui64 TNodeState::ReleaseInflight(const TOutputItem& item) {
    // Unsigned: releasing more than it holds would wrap it and the session would stop sending for good.
    // The sensor loses the same amount, or it goes negative where the counter is clamped.
    Y_DEBUG_ABORT_UNLESS(InflightBytes.load() >= item.Data.Bytes,
        "%s, InflightBytes=%" PRIu64 ", item.Bytes=%" PRIu64 ", item.SeqNo=%" PRIu64,
        LogPrefix.c_str(), InflightBytes.load(), item.Data.Bytes, item.SeqNo);
    auto released = std::min<ui64>(InflightBytes.load(), item.Data.Bytes);
    if (released != item.Data.Bytes) {
        YDB_LOG_ERROR_CTX(*ActorSystem, "INFLIGHT UNDERFLOW",
            {"logPrefix", LogPrefix},
            {"inflightBytes", InflightBytes.load()},
            {"#_item.Bytes", item.Data.Bytes},
            {"#_item.SeqNo", item.SeqNo});
    }
    InflightBytes -= released;
    *OutputBufferInflightBytes -= released;
    (*OutputBufferInflightMessages)--;
    return released;
}

void TNodeState::HandleAck(TEvDqCompute::TEvChannelAckV2::TPtr& ev) {

    auto now = TInstant::Now();
    LastPeerActivity.store(now);
#if !defined(NDEBUG)
    if (auto failCount = FailureReconciliation.load(); failCount > 0) {
        TReleaseGuard release{*this};
        std::lock_guard lock(Mutex);
        FailureReconciliation.store(failCount - 1);
        StartReconciliation(true, 'J');
        return;
    }
#endif

    auto& record = ev->Get()->Record;
    ui64 deltaBytes = 0;
    std::shared_ptr<TOutputDescriptor> waiter;

    {
        // before the lock: the items popped below are destroyed after it is released, and before the waiters
        // are sent to, so that their quota is back by then
        TReleaseGuard release{*this};
        std::lock_guard lock(Mutex);

        auto genMajor = record.GetGenMajor();
        auto genMinor = record.GetGenMinor();
        if (GenMajor != genMajor || GenMinor != genMinor) {
            YDB_LOG_WARN_CTX(*ActorSystem, "ACK/IGNORED",
                {"logPrefix", LogPrefix},
                {"g", GenMajor},
                {"genMinor", GenMinor},
                {"#_ack.G", genMajor},
                {"genMinor", genMinor},
                {"sender", ev->Sender});
            return;
        }

        auto seqNo = record.GetSeqNo();
        auto status = record.GetStatus();

        if (status == NYql::NDqProto::TEvChannelAckV2::FAIL) {
            YDB_LOG_ERROR_CTX(*ActorSystem, "FAILED",
                {"logPrefix", LogPrefix},
                {"seqNo", SeqNo},
                {"#_ack.SeqNo", seqNo},
                {"msg", record.GetMessage()});
            StartReconciliation(true, 'F');
            return;
        }

        if (InputNodeActorId == NActors::TActorId{}) {
            InputNodeActorId = ev->Sender;
            YDB_LOG_DEBUG_CTX(*ActorSystem, "PEER/ACK",
                {"logPrefix", LogPrefix},
                {"inputNodeActorId", ev->Sender});
        }

        if (seqNo > SeqNo) {
            YDB_LOG_WARN_CTX(*ActorSystem, "SEQ/LARGE",
                {"logPrefix", LogPrefix},
                {"seqNo", SeqNo},
                {"#_ack.SeqNo", seqNo});
            StartReconciliation(true, 'L');
            return;
        }

        while (!Queue.empty()) {
            auto& item = Queue.front();
            if (item->SeqNo >= seqNo) {
                break;
            }
            if (item->Descriptor->GenMajor.load() != GenMajor) {
                item->Descriptor->AbortChannel(TStringBuilder() << "By Outdated GenMajor " << item->Descriptor->GenMajor.load() << " vs " << GenMajor);
            }
            deltaBytes += ReleaseInflight(*item);
            ReleasedItems.push_back(std::move(item));
            Queue.pop_front();
            LastQueueProgress.store(now);
        }

        if (Queue.empty()) {
            if (status == NYql::NDqProto::TEvChannelAckV2::RESEND) {
                YDB_LOG_WARN_CTX(*ActorSystem, "SEQ/CANTRESEND",
                    {"logPrefix", LogPrefix},
                    {"seqNo", SeqNo},
                    {"#_ack.SeqNo", seqNo});
                StartReconciliation(true, 'N');
                return;
            }
        } else {
            auto& item = Queue.front();

            // An ack behind the front is the discovery reply of a major reconciliation, which renumbered the
            // queue from 1 while the peer still reports its own ConfirmedSeqNo: the block below resends it.
            if (item->SeqNo == seqNo) {
                if (status == NYql::NDqProto::TEvChannelAckV2::RESEND) {
                    // The 2 senders of a RESEND are told apart by the cookie they echo: a gap answer echoes
                    // the SeqNo of the data it answers, never 0, and asks to resend from this item; a
                    // discovery reply echoes the 0 of SendDiscovery and reports this item as the last one
                    // confirmed.
                    if (ev->Cookie != 0) {
                        YDB_LOG_WARN_CTX(*ActorSystem, "SEQ/RESEND",
                            {"logPrefix", LogPrefix},
                            {"seqNo", seqNo});
                        StartReconciliation(false, 'R');
                        return;
                    }
                    // a retried discovery is answered twice, the 2nd reply may come after the reconciliation
                    if (Reconciliation.load()) {
                        YDB_LOG_DEBUG_CTX(*ActorSystem, "SEQ/RESEND, confirmed by discovery",
                            {"logPrefix", LogPrefix},
                            {"seqNo", seqNo});
                    } else {
                        YDB_LOG_WARN_CTX(*ActorSystem, "SEQ/RESEND, confirmed by a late discovery reply",
                            {"logPrefix", LogPrefix},
                            {"seqNo", seqNo});
                    }
                }

                // The progress of a channel comes with TEvChannelUpdateV2 only, EarlyFinished and PopBytes of the
                // ack are ignored: TOutputDescriptor::HandleUpdate may not run here, under Mutex, as it pushes
                // through TNodeState::PushDataChunk, which takes Mutex again
                if (item->Descriptor->CheckGenMajor(GenMajor, "by Ack") && status == NYql::NDqProto::TEvChannelAckV2::ERROR
                    && !item->Descriptor->EarlyFinished) {
                    item->Descriptor->AbortChannel("(Peer) " + record.GetMessage());
                }

                deltaBytes += ReleaseInflight(*item);
                ReleasedItems.push_back(std::move(item));
                Queue.pop_front();
                LastQueueProgress.store(now);
            }
        }

        if (Reconciliation.exchange(0) > 0) {
            ReconciliationCount = 0;
            ReconSent.store(TInstant::Zero());
            LastQueueProgress.store(now);
            YDB_LOG_INFO_CTX(*ActorSystem, "RECONCILED",
                {"logPrefix", LogPrefix},
                {"q", (Queue.empty() ? "E" : ToString(Queue.front()->SeqNo))},
                {"seqNo", SeqNo},
                {"WQ", WaitersQueueSize.load()},
                {"inflightBytes", InflightBytes.load()},
                {"released", deltaBytes});
            if (!Queue.empty()) {
                for (auto& item : Queue) {
                    SendMessage(*item);
                    ResendCount++;
                    (*SessionMessagesResent)++;
                    item->Descriptor->CheckGenMajor(GenMajor, [&]() {
                        return TString(TStringBuilder() << "Abort by Repeat from SeqNo=" << Queue.front()->SeqNo << ", item->SeqNo=" << item->SeqNo);
                    });
                }
            }
        }

        // with the window as the pops above left it: none picked means none could be sent now
        waiter = PopWaiterLocked();
    }

    if (waiter) {
        SendFromWaiters(std::move(waiter));
    }
}

void TNodeState::HandleUpdate(TEvDqCompute::TEvChannelUpdateV2::TPtr& ev) {

    LastPeerActivity.store(TInstant::Now());
    auto& record = ev->Get()->Record;

    if (record.GetGenMajor() != GenMajor) {
        YDB_LOG_WARN_CTX(*ActorSystem, "UPDATE IGNORED/GEN",
            {"logPrefix", LogPrefix},
            {"g", GenMajor},
            {"genMinor", GenMinor},
            {"#_update.GenMajor", record.GetGenMajor()});
        return;
    }

    // GenMinor ???
    // ConfirmedSeqNo ???

    auto earlyFinished = record.GetEarlyFinished();
    auto popBytes = record.GetPopBytes();
    auto finishing = record.GetFinishing();
    auto memoryPressure = record.GetMemoryPressure();

    // an update carrying only a memory pressure request is meaningful, do not drop it as void.
    // The mirror case - pressure released with no progress at all - is still dropped here, which is
    // harmless: with popBytes == 0 the channel is at the cold window anyway (see IsCold), and the
    // release is delivered by the first update that does carry progress.
    if (!earlyFinished && popBytes == 0 && !record.HasMemoryPressure()) {
        YDB_LOG_WARN_CTX(*ActorSystem, "UPDATE IGNORED/VOID, EarlyFinished=false, PopBytes=0",
            {"logPrefix", LogPrefix});
        return;
    }

    TChannelFullInfo info(record.GetChannelId(),
        NActors::ActorIdFromProto(record.GetSrcActorId()),
        NActors::ActorIdFromProto(record.GetDstActorId()), 0, 0, TCollectStatsLevel::None);

    // an update which only reports memory pressure must not create a descriptor on its own
    auto descriptor = GetOrCreateOutputDescriptor(info, nullptr, false, popBytes == 0 && earlyFinished);
    if (!descriptor) {
        if (!finishing && (earlyFinished || popBytes)) // it's OK to miss update to confirm or to throttle
        {
            if (LastLostInfo != info) {
                YDB_LOG_WARN_CTX(*ActorSystem, "UPDATE IGNORED/LOST",
                    {"logPrefix", LogPrefix},
                    {"channelId", info.ChannelId},
                    {"OA", info.OutputActorId},
                    {"IA", info.InputActorId},
                    {"EF", earlyFinished},
                    {"pop", popBytes},
                    {"fi", finishing},
                    {"log", GetReconciliationLog()});
                LastLostInfo = info;
            }
        }
        return;
    }

#if !defined(NDEBUG)
    YDB_LOG_TRACE_CTX(*ActorSystem, "RECV UPDATE",
        {"logPrefix", LogPrefix},
        {"channelId", info.ChannelId},
        {"OA", info.OutputActorId},
        {"IA", info.InputActorId},
        {"EF", earlyFinished},
        {"pop", popBytes},
        {"fi", finishing},
        {"MP", memoryPressure},
        {"#_T:A", descriptor->Terminated.load()},
        {"#_descriptor->Aborted.load", descriptor->Aborted.load()},
        {"g", descriptor->GenMajor.load()},
        {"#_update.G", GenMajor},
        {"log", GetReconciliationLog()});
#endif
    if (!descriptor->IsTerminatedOrAborted() && descriptor->CheckGenMajor(GenMajor, [&]() {
            return TString(TStringBuilder() << LogPrefix << "Inconsistent GenMajor in HandleUpdate " << TInstant::Now());
        })) {
        descriptor->HandleUpdate(earlyFinished, popBytes, finishing, memoryPressure, this, descriptor);
    }
}

void TNodeState::HandleSendWaiters(TEvPrivate::TEvSendWaiters::TPtr&) {
   SendFromWaiters();
}

void TNodeState::UpdateProgress(std::shared_ptr<TInputDescriptor>& descriptor) {
    std::lock_guard lock(descriptor->UpdateMutex);
    SendUpdateProgress(descriptor);
}

void TNodeState::SendUpdateProgress(std::shared_ptr<TInputDescriptor>& descriptor) {

    auto memoryPressure = descriptor->MemoryPressure.load();

    // a flip of the memory pressure flag is worth an update on its own, even without any progress
    if (!descriptor->EarlyFinished.load() && descriptor->PopStats.Bytes.load() == 0
        && memoryPressure == descriptor->LastSentMemoryPressure) {
        return; // noop
    }

    auto peer = ReadPeer();
    if (!peer.ActorId) {
        // pairs with the fence in ResendUpdates: either this sees the peer or the resend sees the update
        std::atomic_thread_fence(std::memory_order_seq_cst);
        peer = ReadPeer();
    }
    if (!peer.ActorId) {
        // sent after the discovery, by ResendUpdates or the next pop; a send to nobody would spend FlagSubscribeOnSession
        return;
    }

    descriptor->LastSentMemoryPressure = memoryPressure;
    if (memoryPressure) {
        (*InputBufferPressureReports)++;
    }

    auto evUpdate = MakeHolder<TEvDqCompute::TEvChannelUpdateV2>();

    evUpdate->Record.SetGenMajor(peer.GenMajor);
    evUpdate->Record.SetGenMinor(peer.GenMinor);
    // evUpdate->Record.SetSeqNo(ConfirmedSeqNo);

    NActors::ActorIdToProto(descriptor->Info.OutputActorId, evUpdate->Record.MutableSrcActorId());
    NActors::ActorIdToProto(descriptor->Info.InputActorId, evUpdate->Record.MutableDstActorId());
    evUpdate->Record.SetChannelId(descriptor->Info.ChannelId);

    evUpdate->Record.SetEarlyFinished(descriptor->EarlyFinished.load());
    evUpdate->Record.SetPopBytes(descriptor->PopStats.Bytes.load());
    evUpdate->Record.SetFinishing(descriptor->Finishing.load());
    // set only when there is pressure, so that HasMemoryPressure() on the sender means exactly
    // "the peer asks to throttle" - an absent field is "no pressure", same as from an old peer
    if (memoryPressure) {
        evUpdate->Record.SetMemoryPressure(true);
    }

    // it may subscribe only under SubscribeMutex: a consumer runs it off the session thread and Mutex, see HandlePoison
    std::unique_lock subscribeLock(SubscribeMutex, std::defer_lock);
    if (!Subscribed.load()) {
        subscribeLock.lock();
    }
    ui32 flags = subscribeLock.owns_lock() ? SendFlags(DqIcChannelControl) : TrackFlags(DqIcChannelControl);

#if !defined(NDEBUG)
    YDB_LOG_TRACE_CTX(*ActorSystem, "SEND UPDATE",
        {"logPrefix", LogPrefix},
        {"channelId", descriptor->Info.ChannelId},
        {"OA", descriptor->Info.OutputActorId},
        {"IA", descriptor->Info.InputActorId},
        {"earlyFinished", descriptor->EarlyFinished.load()},
        {"popBytes", descriptor->PopStats.Bytes.load()},
        {"finishing", descriptor->Finishing.load()},
        {"memoryPressure", memoryPressure});
#endif

    ActorSystem->Send(new NActors::IEventHandle(peer.ActorId, NodeActorId, evUpdate.Release(), flags));
}

std::shared_ptr<TOutputDescriptor> TNodeState::GetOrCreateOutputDescriptor(const TChannelFullInfo& info, IMemoryQuotaManager::TPtr quotaManager, bool bound, bool leading) {
    std::lock_guard lock(Mutex);
    auto it = OutputDescriptors.find(info);
    if (it != OutputDescriptors.end()) {
        auto result = it->second;
        if (bound) {
            std::lock_guard lock(result->FlowControlMutex);
            result->IsBound = true;
            result->Info.SrcStageId = info.SrcStageId;
            result->Info.DstStageId = info.DstStageId;
            result->SetQuotaManager(std::move(quotaManager), info.UseBlockMetadataQuota);
            ActorSystem->Send(result->Info.OutputActorId, NActors::NewEvent<TEvDqCompute::TEvResumeExecution>(EResumeSource::CAWakeupCallback));
        }
        return result;
    }

    if (!bound && !leading) {
#if !defined(NDEBUG)
        YDB_LOG_TRACE_CTX(*ActorSystem, "OD NOT FOUND",
            {"logPrefix", LogPrefix},
            {"channelId", info.ChannelId},
            {"OA", info.OutputActorId},
            {"IA", info.InputActorId},
            {"OD", OutputDescriptors.size()});
#endif
        return {};
    }

    auto result = std::make_shared<TOutputDescriptor>(info, quotaManager, ActorSystem, OutputBufferBytes, OutputBufferChunks, OutputBufferThrottledCount,
        Limits.RemoteChannelInflightBytes, Limits.RemoteChannelInflightBytes * 8 / 10, Limits.RemoteChannelColdInflightBytes);
    OutputDescriptors.emplace(info, result);
    (*OutputBufferCount)++;
    if (bound) {
        result->IsBound = true;
    } else {
        UnboundOutputs.emplace(info, TInstant::Now() + Limits.UnboundWaitPeriod);
    }
#if !defined(NDEBUG)
    YDB_LOG_TRACE_CTX(*ActorSystem, "OD CREATE",
        {"logPrefix", LogPrefix},
        {"channelId", result->Info.ChannelId},
        {"OA", result->Info.OutputActorId},
        {"IA", result->Info.InputActorId});
#endif
    return result;
}

std::shared_ptr<TInputDescriptor> TNodeState::GetOrCreateInputDescriptor(const TChannelFullInfo& info, IMemoryQuotaManager::TPtr quotaManager, bool bound, bool leading) {
    std::lock_guard lock(Mutex);
    auto it = InputDescriptors.find(info);
    if (it != InputDescriptors.end()) {
        auto result = it->second;
        if (bound) {
            std::lock_guard lock(result->QueueMutex);
            result->IsBound = true;
            result->Info.SrcStageId = info.SrcStageId;
            result->Info.DstStageId = info.DstStageId;
            if (result->QuotaManager) {
                result->QuotaManager->FreeQuota(result->GetQueueQuotaBytes());
            }
            result->Info.UseBlockMetadataQuota = info.UseBlockMetadataQuota;
            const auto quotaBytes = result->GetQueueQuotaBytes();
            if (quotaManager && !quotaManager->AllocateQuota(quotaBytes, /* isOptional = */ false)) {
                result->AbortChannelByMemoryLimit(quotaBytes, quotaManager);
                quotaManager = nullptr;
            }
            result->QuotaManager = quotaManager;
            result->RefreshMemoryPressure();
            ActorSystem->Send(result->Info.InputActorId, NActors::NewEvent<TEvDqCompute::TEvResumeExecution>(EResumeSource::CAWakeupCallback));
        }
        return result;
    }

    if (!bound && !leading) {
#if !defined(NDEBUG)
        YDB_LOG_TRACE_CTX(*ActorSystem, "ID NOT FOUND",
            {"logPrefix", LogPrefix},
            {"channelId", info.ChannelId},
            {"OA", info.OutputActorId},
            {"IA", info.InputActorId});
#endif
        return {};
    }

    auto result = std::make_shared<TInputDescriptor>(info, quotaManager, ActorSystem, InputBufferBytes, InputBufferChunks, InputBufferInflightBytes,
        Limits.EnableSpillingChannelBackpressure);
    InputDescriptors.emplace(info, result);
    (*InputBufferCount)++;
    if (bound) {
        result->IsBound = true;
    } else {
        UnboundInputs.emplace(info, TInstant::Now() + Limits.UnboundWaitPeriod);
    }
#if !defined(NDEBUG)
    YDB_LOG_TRACE_CTX(*ActorSystem, "ID CREATE",
        {"logPrefix", LogPrefix},
        {"channelId", result->Info.ChannelId},
        {"OA", result->Info.OutputActorId},
        {"IA", result->Info.InputActorId});
#endif
    return result;
}

void TNodeState::TerminateOutputDescriptor(const std::shared_ptr<TOutputDescriptor>& descriptor) {
    descriptor->Terminate();
    std::lock_guard lock(Mutex);
#if !defined(NDEBUG)
    YDB_LOG_TRACE_CTX(*ActorSystem, "OD ERASE/TERM",
        {"logPrefix", LogPrefix},
        {"channelId", descriptor->Info.ChannelId},
        {"OA", descriptor->Info.OutputActorId},
        {"IA", descriptor->Info.InputActorId},
        {"EF", descriptor->EarlyFinished.load()},
        {"FP", descriptor->FinishPushed.load()},
        {"f", descriptor->Finished.load()},
        {"push", descriptor->PushBytes.load()},
        {"RPop", descriptor->RemotePopBytes.load()});
#endif
    // FailOutputs erases the descriptor of an aborted channel while its buffer lives on, and an update of
    // the peer reporting an early finish creates another under the same Info (HandleUpdate): erasing by
    // key would drop that live one and take the sensor down for a descriptor this call does not own.
    if (auto it = OutputDescriptors.find(descriptor->Info); it != OutputDescriptors.end() && it->second == descriptor) {
        OutputDescriptors.erase(it);
        (*OutputBufferCount)--;
    }
    if (Limits.IdleDestroyPeriod == TDuration::Zero() && InputDescriptors.empty() && OutputDescriptors.empty()) {
        Terminating.store(true);
        ActorSystem->Send(NActors::IEventHandle::Create(MakeChannelServiceActorID(NodeActorId.NodeId()), NodeActorId,
            NActors::NewEvent<TEvPrivate::TEvFreeNodeSession>(NodeId)));
    }
}

void TNodeState::TerminateInputDescriptor(const std::shared_ptr<TInputDescriptor>& descriptor) {
    std::lock_guard lock(Mutex);
#if !defined(NDEBUG)
    YDB_LOG_TRACE_CTX(*ActorSystem, "ID ERASE/TERM",
        {"logPrefix", LogPrefix},
        {"channelId", descriptor->Info.ChannelId},
        {"OA", descriptor->Info.OutputActorId},
        {"IA", descriptor->Info.InputActorId},
        {"earlyFinished", descriptor->EarlyFinished.load()},
        {"popBytes", descriptor->PopStats.Bytes.load()},
        {"finishing", descriptor->Finishing.load()},
        {"finished", descriptor->Finished.load()});
#endif
    // Erased by FailInputs or by the ID ERASE/GEN path, and matched by identity as for outputs above; here
    // it is the peer resending the leading message of the channel which creates another under the Info.
    if (auto it = InputDescriptors.find(descriptor->Info); it != InputDescriptors.end() && it->second == descriptor) {
        InputDescriptors.erase(it);
        (*InputBufferCount)--;
    }
    if (Limits.IdleDestroyPeriod == TDuration::Zero() && InputDescriptors.empty() && OutputDescriptors.empty()) {
        Terminating.store(true);
        ActorSystem->Send(NActors::IEventHandle::Create(MakeChannelServiceActorID(NodeActorId.NodeId()), NodeActorId,
            NActors::NewEvent<TEvPrivate::TEvFreeNodeSession>(NodeId)));
    }
}

void TNodeState::HandleCleanup() {
    auto now = TInstant::Now();

    if ((now - LastCleanup) < Limits.CleanupPeriod || Reconciliation.load()) {
        return;
    }
    LastCleanup = now;

    std::lock_guard lock(Mutex);
    while (!UnboundInputs.empty()) {
        auto& front = UnboundInputs.front();
        if (front.second > now) {
            break;
        }
        if (auto it = InputDescriptors.find(front.first); it != InputDescriptors.end()) {
            if (!it->second->IsBound) {
#if !defined(NDEBUG)
                YDB_LOG_TRACE_CTX(*ActorSystem, "ID ERASE/UNBOUND",
                    {"logPrefix", LogPrefix},
                    {"channelId", it->second->Info.ChannelId},
                    {"OA", it->second->Info.OutputActorId},
                    {"IA", it->second->Info.InputActorId},
                    {"earlyFinished", it->second->EarlyFinished.load()},
                    {"popBytes", it->second->PopStats.Bytes.load()},
                    {"finishing", it->second->Finishing.load()},
                    {"finished", it->second->Finished.load()});
#endif
                InputDescriptors.erase(it);
                (*InputBufferCount)--;
            }
        }
        UnboundInputs.pop();
    }
    while (!UnboundOutputs.empty()) {
        auto& front = UnboundOutputs.front();
        if (front.second > now) {
            break;
        }
        if (auto it = OutputDescriptors.find(front.first); it != OutputDescriptors.end()) {
            if (!it->second->IsBound) {
                OutputDescriptors.erase(it);
                (*OutputBufferCount)--;
            }
        }
        UnboundOutputs.pop();
    }

    auto idlePeriod = now - LastPeerActivity.load();
    // One session covers both directions, so the traffic of the peer does not say whether our own sending
    // has stalled, and nothing else notices a stuck queue: the receiver drops stale data silently and every
    // other trigger needs an ack, a bounce or a dropped link. The last message of a channel may still be
    // queued after the channel is gone, so this is asked with or without descriptors.
    const bool queueStuck = !Queue.empty() && now - LastQueueProgress.load() > Limits.IdlePingPeriod;

    if (OutputDescriptors.empty() && InputDescriptors.empty() && Queue.empty()) {
        // is the session still in use: a question about the peer, which its traffic answers
        if (idlePeriod > Limits.IdleDestroyPeriod) {
            Terminating.store(true);
            ActorSystem->Send(NActors::IEventHandle::Create(MakeChannelServiceActorID(NodeActorId.NodeId()), NodeActorId,
                NActors::NewEvent<TEvPrivate::TEvFreeNodeSession>(NodeId)));
        }
    } else if (queueStuck || idlePeriod > Limits.IdlePingPeriod) {
        // With nothing stuck it is the 1st question again: a peer which freed its session with the link up
        // sends no disconnect, and the discovery makes it announce itself for ConnectSession to fail those
        // channels rather than leave them hanging.
        StartReconciliation(false, 'I');
        // A quiet peer may be a sender blocked by an update it never got: the ping of this side carries
        // the updates too, as the answer to its ping does. The pings of the two sides refresh each other's
        // activity, so whichever asks first may be the only one to ask.
        ResendUpdates();
    }

}

void TNodeState::HandleWakeup(NActors::TEvents::TEvWakeup::TPtr&) {
    // NOOP
}

// All reconciliation activity is processed from NodeStateActor event loop, thus it is single threaded and need
// no additional synchronization. Other (sender actor's) threads look for Reconciliation atomic only and wait
// for reconciliation to finish. But common use fields like Queue are still used from sender thread and require
// some kind of synchronization

void TNodeState::HandleReconciliation(TEvPrivate::TEvReconciliation::TPtr& ev) {
    auto& msg = *ev->Get();
    if (msg.GenMajor == Reconciliation.load() /* GenMajor */ && msg.GenMinor == GenMinor  && msg.Count == ReconciliationCount) {
        TReleaseGuard release{*this};
        std::lock_guard lock(Mutex);
        DoReconciliation('T');
    }
}

void TNodeState::StartReconciliation(bool major, char logSymbol) {
    if (Reconciliation.load() == 0 || (major && (GenMinor > 1))) {
        ReconCount++;
        (*SessionReconciliations)++;
        if (major) {
            GenMajor++;
            GenMinor = 1;
            SeqNo = 0;
            InputNodeActorId = NActors::TActorId{};
        } else {
            GenMinor++;
        }
        Reconciliation.store(GenMajor);
        ReconciliationCount = 0;
        DoReconciliation(logSymbol);
    } else {
        AddReconciliationLog('-');
        AddReconciliationLog(logSymbol);
    }
}

void TNodeState::AddReconciliationLog(char logSymbol) {
    if (ReconciliationLog.size() >= ReconciliationLogSize) {
        ReconciliationLog.pop_front();
    }
    ReconciliationLog.push_back(logSymbol);
}

TString TNodeState::GetReconciliationLog() {
    TStringBuilder builder;
    for (auto s : ReconciliationLog) {
        builder << s;
    }
    return builder;
}

void TNodeState::DoReconciliation(char logSymbol) {
    AddReconciliationLog(logSymbol);
    if (ReconciliationCount >= Limits.ReconciliationCount) {
        // nothing to deliver: a push during a reconciliation waits in its descriptor, not in the queue
        if (Queue.empty() && WaitersQueueSize.load() == 0 && LastPeerActivity.load() > ReconSent.load()) {
            // The peer heard from since the last discovery is alive, only slow to answer. Giving up
            // would fail its channels to this node for nothing, the probe goes on instead, its timeout
            // doubling as before up to MaxReconciliationTimeout.
            AddReconciliationLog('K');
            YDB_LOG_WARN_CTX(*ActorSystem, "RECONCILIATION x unanswered by a peer which is heard from",
                {"logPrefix", LogPrefix},
                {"reconciliationCount", ReconciliationCount},
                {"g", GenMajor},
                {"genMinor", GenMinor},
                {"log", GetReconciliationLog()});
        } else {
            // give up and request destroy
            AddReconciliationLog('X');
            YDB_LOG_ERROR_CTX(*ActorSystem, "RECONCILIATION FAILURE x",
                {"logPrefix", LogPrefix},
                {"reconciliationCount", ReconciliationCount});
            Terminating.store(true);
            FailDescriptors(TStringBuilder() << "Node session terminated, the peer has not answered "
                << ReconciliationCount << " discoveries in a row");
            ActorSystem->Send(NActors::IEventHandle::Create(MakeChannelServiceActorID(NodeActorId.NodeId()), NodeActorId,
                NActors::NewEvent<TEvPrivate::TEvFreeNodeSession>(NodeId)));
            return;
        }
    }
    ReconciliationCount++;

    auto reconciliationTimeout = std::min(ReconciliationTimeout * (1ULL << std::min<ui64>(ReconciliationCount - 1, 20)), MaxReconciliationTimeout);
    auto reconciliationLog = GetReconciliationLog();
    if (ReconciliationCount > 1) {
        YDB_LOG_WARN_CTX(*ActorSystem, "RECONCILIATION x",
            {"logPrefix", LogPrefix},
            {"reconciliationCount", ReconciliationCount},
            {"g", GenMajor},
            {"genMinor", GenMinor},
            {"q", (Queue.empty() ? "E" : ToString(Queue.front()->SeqNo))},
            {"seqNo", SeqNo},
            {"WQ", WaitersQueueSize.load()},
            {"log", reconciliationLog});
    } else {
        YDB_LOG_DEBUG_CTX(*ActorSystem, "RECONCILIATION",
            {"logPrefix", LogPrefix},
            {"g", GenMajor},
            {"genMinor", GenMinor},
            {"q", (Queue.empty() ? "E" : ToString(Queue.front()->SeqNo))},
            {"seqNo", SeqNo},
            {"WQ", WaitersQueueSize.load()},
            {"log", reconciliationLog});
    }

    // rebuilt on the 1st attempt of a major reconciliation only: the queue is frozen between the attempts,
    // and renumbering it again would count past what the peer, back at ConfirmedSeqNo 0, can ask for
    if (GenMinor == 1 && ReconciliationCount == 1) {
        std::deque<std::shared_ptr<TOutputItem>> RebuiltQueue;
        while (!Queue.empty()) {

            auto& item = Queue.front();

            if (item->Leading) {
                auto prevGenMajor = item->Descriptor->GenMajor.exchange(GenMajor);
                if (prevGenMajor != GenMajor) {
                    YDB_LOG_WARN_CTX(*ActorSystem, "CHANGE OD to by RECONCILIATION",
                        {"logPrefix", LogPrefix},
                        {"g", prevGenMajor},
                        {"genMajor", GenMajor},
                        {"channel", item->Descriptor->Info.ChannelId},
                        {"srcStageId", item->Descriptor->Info.SrcStageId},
                        {"dstStageId", item->Descriptor->Info.DstStageId},
                        {"log", reconciliationLog});
                }
            }

            if (item->Descriptor->CheckGenMajor(GenMajor, [&]() { return TString(TStringBuilder() << "Abort by Reconciliation, Log=" << reconciliationLog); })) {
                item->SeqNo = ++SeqNo;
                RebuiltQueue.push_back(std::move(item));
            } else {
                ReleaseInflight(*item);
                ReleasedItems.push_back(std::move(item));
            }

            Queue.pop_front();
        }
        Queue.swap(RebuiltQueue);
    }

    SendDiscovery();
    ReconSent.store(TInstant::Now());
    ActorSystem->Schedule(reconciliationTimeout,
        NActors::IEventHandle::Create(NodeActorId, NodeActorId, NActors::NewEvent<TEvPrivate::TEvReconciliation>(GenMajor, GenMinor, ReconciliationCount)));
}

void TNodeState::SendDiscovery() {
    auto evDiscovery = MakeHolder<TEvDqCompute::TEvChannelDiscoveryV2>();

    evDiscovery->Record.SetGenMajor(GenMajor);
    evDiscovery->Record.SetGenMinor(GenMinor);
    evDiscovery->Record.SetSeqNo(SeqNo);

    ui32 flags = SendFlags(DqIcChannelData);

    // the cookie 0 is what the reply echoes, and how HandleAck tells it from a gap RESEND
    ActorSystem->Send(new NActors::IEventHandle(MakeChannelServiceActorID(NodeId), NodeActorId, evDiscovery.Release(), flags, 0));
}

void TDebugNodeState::HandleNullMode(TEvDqCompute::TEvChannelDataV2::TPtr& ev) {

    auto& record = ev->Get()->Record;

    OutputNodeGenMinor.store(record.GetGenMinor());
    PublishPeer();

    auto seqNo = record.GetSeqNo();

    ConfirmedSeqNo.store(seqNo, std::memory_order_relaxed);

    TChannelFullInfo info(record.GetChannelId(),
        NActors::ActorIdFromProto(record.GetSrcActorId()),
        NActors::ActorIdFromProto(record.GetDstActorId()), 0, 0, TCollectStatsLevel::None);

    auto descriptor = GetOrCreateInputDescriptor(info, nullptr, false, record.GetLeading());
    if (!descriptor) {
        // do not auto create if not leading and fail sender
        SendAckWithError(ev->Cookie, "[TDebugNodeState] Can't find peer for not leading message");
        return;
    }

    descriptor->PopStats.Bytes += record.GetBytes();

    auto evAck = MakeHolder<TEvDqCompute::TEvChannelAckV2>();

    evAck->Record.SetGenMajor(OutputNodeGenMajor.load());
    evAck->Record.SetGenMinor(OutputNodeGenMinor.load());
    evAck->Record.SetStatus(NYql::NDqProto::TEvChannelAckV2::OK);
    evAck->Record.SetSeqNo(seqNo);

    NActors::ActorIdToProto(info.OutputActorId, evAck->Record.MutableSrcActorId());
    NActors::ActorIdToProto(info.InputActorId, evAck->Record.MutableDstActorId());
    evAck->Record.SetChannelId(info.ChannelId);

    SendAck(evAck, ev->Cookie);
    // an ack carries no progress, see HandleAck
    UpdateProgress(descriptor);
}

void TDebugNodeState::OnWaiterDequeued() {
    if (!HoldWaiterDequeue.load()) {
        return;
    }
    WaiterDequeueHeld.store(true);
    auto deadline = TInstant::Now() + TDuration::Seconds(10);
    while (HoldWaiterDequeue.load() && TInstant::Now() < deadline) {
        Sleep(TDuration::MilliSeconds(1));
    }
}

void TDebugNodeState::StartSession() {
    ActorSystem->Send(NActors::IEventHandle::Create(NodeActorId, NodeActorId,
        NActors::NewEvent<TEvPrivate::TEvReconciliation>(GenMajor, GenMinor, ReconciliationCount)));
}

void TDebugNodeState::PauseChannelData() {
    ChannelDataPaused.store(true);
}

void TDebugNodeState::ResumeChannelData() {
    ChannelDataPaused.store(false);
    ActorSystem->Send(NActors::IEventHandle::Create(NodeActorId, NodeActorId, NActors::NewEvent<TEvPrivate::TEvProcessPending>(0)));
}

void TDebugNodeState::PauseChannelAck() {
    ChannelAckPaused.store(true);
}

void TDebugNodeState::ResumeChannelAck() {
    ChannelAckPaused.store(false);
    ActorSystem->Send(NActors::IEventHandle::Create(NodeActorId, NodeActorId, NActors::NewEvent<TEvPrivate::TEvProcessPending>(0)));
}

void TDebugNodeState::PauseChannelUpdate() {
    ChannelUpdatePaused.store(true);
}

void TDebugNodeState::ResumeChannelUpdate() {
    ChannelUpdatePaused.store(false);
    ActorSystem->Send(NActors::IEventHandle::Create(NodeActorId, NodeActorId, NActors::NewEvent<TEvPrivate::TEvProcessPending>(0)));
}

void TDebugNodeState::SetLossProbability(double dataLossProbability, ui64 dataLossCount, double ackLossProbability, ui64 ackLossCount) {
    DataLossProbability.store(dataLossProbability);
    DataLossCount.store(dataLossCount);
    AckLossProbability.store(ackLossProbability);
    AckLossCount.store(ackLossCount);
}

bool TDebugNodeState::ShouldLooseData() {
    auto result = RandomNumber<double>() < DataLossProbability.load();
    if (auto count = DataLossCount.load()) {
        count--;
        DataLossCount.store(count);
        if (count == 0) {
            DataLossProbability.store(0.0);
        }
    }
    return result;
}

bool TDebugNodeState::ShouldLooseAck() {
    auto result = RandomNumber<double>() < AckLossProbability.load();
    if (auto count = AckLossCount.load()) {
        count--;
        AckLossCount.store(count);
        if (count == 0) {
            AckLossProbability.store(0.0);
        }
    }
    return result;
}

void TDebugNodeState::ProcessPending(ui32 maxCount) {
    ActorSystem->Send(NActors::IEventHandle::Create(NodeActorId, NodeActorId, NActors::NewEvent<TEvPrivate::TEvProcessPending>(maxCount)));
}

void TDebugNodeState::SetNullMode() {
    NullMode.store(true);
}

bool TDebugNodeState::IsNullMode() {
    return NullMode.load();
}

std::shared_ptr<TNodeState> TDqChannelService::GetOrCreateNodeState(ui32 nodeId) {
    auto it = NodeStates.find(nodeId);
    if (it != NodeStates.end()) {
        if (it->second->Terminating.load()) {
            DropNodeSession(it, "Node session replaced with the channel still open");
        } else {
            return it->second;
        }
    }

    auto nodeState = std::make_shared<TNodeState>(ActorSystem, nodeId, Counters, Limits);
    nodeState->NodeActorId = ActorSystem->Register(new TNodeSessionActor(nodeState), NActors::TMailboxType::HTSwap, PoolId);
    nodeState->Self = nodeState;
    nodeState->LogPrefix = TStringBuilder() << '[' << nodeState->NodeActorId.NodeId() << "=>" << nodeId << "] ";
    NodeStates.emplace(nodeId, nodeState);
    YDB_LOG_DEBUG_CTX(*ActorSystem, "CREATED",
        {"#_nodeState->LogPrefix", nodeState->LogPrefix},
        {"nodeActorId", nodeState->NodeActorId});
    ActorSystem->Send(NActors::IEventHandle::Create(nodeState->NodeActorId, nodeState->NodeActorId, NActors::NewEvent<TEvPrivate::TEvReconciliation>(nodeState->GenMajor, nodeState->GenMinor, nodeState->ReconciliationCount)));
    if (!CleanupScheduled.exchange(true)) { // we need no cleanup until very first node session
        ActorSystem->Schedule(Limits.CleanupPeriod, NActors::IEventHandle::Create(ServiceActorId, ServiceActorId, NActors::NewEvent<TEvPrivate::TEvCleanup>()));
    }
    return nodeState;
}

std::shared_ptr<TDebugNodeState> TDqChannelService::CreateDebugNodeState(ui32 nodeId) {
    std::lock_guard lock(Mutex);
    Y_ENSURE(NodeStates.find(nodeId) == NodeStates.end());

    auto nodeState = std::make_shared<TDebugNodeState>(ActorSystem, nodeId, Counters, Limits);
    nodeState->NodeActorId = ActorSystem->Register(new TDebugNodeSessionActor(nodeState));
    nodeState->Self = nodeState;
    nodeState->LogPrefix = TStringBuilder() << '[' << nodeState->NodeActorId.NodeId() << "=>" << nodeId << "] ";
    NodeStates.emplace(nodeId, nodeState);
    YDB_LOG_NOTICE_CTX(*ActorSystem, "CREATED/DEBUG",
        {"#_nodeState->LogPrefix", nodeState->LogPrefix},
        {"nodeActorId", nodeState->NodeActorId});
    // Discovering here would make the service of the peer create a session of its own, failing the
    // Y_ENSURE above for a test which means to register a debug session there too.
    if (!CleanupScheduled.exchange(true)) { // as GetOrCreateNodeState does, or this session gets no cleanup
        ActorSystem->Schedule(Limits.CleanupPeriod, NActors::IEventHandle::Create(ServiceActorId, ServiceActorId, NActors::NewEvent<TEvPrivate::TEvCleanup>()));
    }
    return nodeState;
}

void TDqChannelService::FreeNodeSession(ui32 nodeId, NActors::TActorId sender) {
    std::lock_guard lock(Mutex);
    if (auto it = NodeStates.find(nodeId); it != NodeStates.end()) {
        auto& nodeState = it->second;
        if (nodeState->NodeActorId == sender && nodeState->Terminating.load()) {
            DropNodeSession(it, "Node session freed with the channel still open");
        }
    }
}

// A buffer bound to the session keeps it alive after this, but nothing reaches it any more: the peer
// talks to the session which takes its place. Whatever is still bound is failed, see HandlePoison.
void TDqChannelService::DropNodeSession(std::unordered_map<ui32, std::shared_ptr<TNodeState>>::iterator it, const TString& reason) {
    auto& nodeState = it->second;
    {
        std::lock_guard lock(nodeState->Mutex);
        nodeState->DropReason = reason;
    }
    ActorSystem->Send(nodeState->NodeActorId, new NActors::TEvents::TEvPoison());
    NodeStates.erase(it);
}

// The receiving half of the session is the actor's alone, HandleChannelData writes it without Mutex: the
// descriptors are failed by the actor itself, behind whatever its mailbox still holds
void TNodeState::HandlePoison() {
    std::lock_guard lock(Mutex);
    FailDescriptors(DropReason ? DropReason : "Node session poisoned with the channel still open");
    // a dead subscriber lingers until the hourly liveness check. Subscribed stays set so that later sends do not
    // resubscribe; an update which has taken the flag holds SubscribeMutex until it is sent
    std::lock_guard subscribeLock(SubscribeMutex);
    if (Subscribed.exchange(true)) {
        ActorSystem->Send(NActors::IEventHandle::Create(ActorSystem->InterconnectProxy(NodeId), NodeActorId,
            NActors::NewEvent<NActors::TEvents::TEvUnsubscribe>()));
    }
}

// unbinded stubs

std::shared_ptr<IChannelBuffer> TDqChannelService::GetUnboundBuffer(const TChannelFullInfo& info) {
    return std::make_shared<TChannelStub>(info);
}

// binded helpers

std::shared_ptr<IChannelBuffer> TDqChannelService::GetOutputBuffer(const TChannelFullInfo& info, IMemoryQuotaManager::TPtr quotaManager, IDqChannelStorage::TPtr storage) {
    Y_ENSURE(info.OutputActorId.NodeId() == NodeId);
    return (info.InputActorId.NodeId() == NodeId) ? GetLocalBuffer(info, quotaManager, false, storage) : GetRemoteOutputBuffer(info, quotaManager, storage);
}

std::shared_ptr<IChannelBuffer> TDqChannelService::GetInputBuffer(const TChannelFullInfo& info, IMemoryQuotaManager::TPtr quotaManager) {
    Y_ENSURE(info.InputActorId.NodeId() == NodeId);
    return (info.OutputActorId.NodeId() == NodeId) ? GetLocalBuffer(info, quotaManager, true, nullptr) : GetRemoteInputBuffer(info, quotaManager);
}

// binding

void TDqChannelService::SetServiceActorId(NActors::TActorId serviceActorId) {
    ServiceActorId = serviceActorId;
}

// remote buffers

std::shared_ptr<TOutputBuffer> TDqChannelService::GetRemoteOutputBuffer(const TChannelFullInfo& info, IMemoryQuotaManager::TPtr quotaManager, IDqChannelStorage::TPtr storage) {
    Y_ENSURE(info.InputActorId.NodeId() != NodeId);
    std::lock_guard lock(Mutex);
    auto nodeState = GetOrCreateNodeState(info.InputActorId.NodeId());
    auto descriptor = nodeState->GetOrCreateOutputDescriptor(info, quotaManager, true, true);
    if (storage) {
        descriptor->BindStorage(descriptor, nodeState, storage);
    }
    return std::make_shared<TOutputBuffer>(nodeState, descriptor);
}

std::shared_ptr<TInputBuffer> TDqChannelService::GetRemoteInputBuffer(const TChannelFullInfo& info, IMemoryQuotaManager::TPtr quotaManager) {
    Y_ENSURE(info.OutputActorId.NodeId() != NodeId);
    std::lock_guard lock(Mutex);
    auto nodeState = GetOrCreateNodeState(info.OutputActorId.NodeId());
    return std::make_shared<TInputBuffer>(nodeState, nodeState->GetOrCreateInputDescriptor(info, quotaManager, true, true));
}

// local buffer

std::shared_ptr<IChannelBuffer> TDqChannelService::GetLocalBuffer(const TChannelFullInfo& info, IMemoryQuotaManager::TPtr quotaManager, bool bindInput, IDqChannelStorage::TPtr storage) {
    Y_ENSURE(info.OutputActorId.NodeId() == NodeId);
    Y_ENSURE(info.InputActorId.NodeId() == NodeId);

    auto buffer = LocalBufferRegistry->GetOrCreateLocalBuffer(LocalBufferRegistry, info, quotaManager);
    if (bindInput) {
        buffer->BindInput();
    } else {
        buffer->BindOutput();
    }
    if (storage) {
        buffer->BindStorage(buffer, storage);
    }
    return buffer;
}

// unbinded channels

IDqOutputChannel::TPtr TDqChannelService::GetOutputChannel(const TDqChannelSettings& settings) {
    auto buffer = GetUnboundBuffer(TChannelFullInfo(settings));
    return new TFastDqOutputChannel(Self, settings, buffer, false);
}

IDqInputChannel::TPtr TDqChannelService::GetInputChannel(const TDqChannelSettings& settings) {
    auto buffer = GetUnboundBuffer(TChannelFullInfo(settings));
    return new TFastDqInputChannel(Self, settings, buffer);
}

void TDqChannelService::NotifyCleanup() {
    YDB_LOG_TRACE_CTX(*ActorSystem, "CLEANUP");
    ActorSystem->Schedule(Limits.CleanupPeriod, NActors::IEventHandle::Create(ServiceActorId, ServiceActorId, NActors::NewEvent<TEvPrivate::TEvCleanup>()));
    std::lock_guard lock(Mutex);
    for (auto& [_, nodeState] : NodeStates) {
        ActorSystem->Send(nodeState->NodeActorId, NActors::NewEvent<TEvPrivate::TEvCleanup>());
    }
}

// TFastDqOutputChannel::

bool TFastDqInputChannel::Pop(NKikimr::NMiniKQL::TUnboxedValueBatch& batch, TMaybe<TInstant>& watermark) {
    if (PausedByCheckpoint) {
        return false;
    }

    TDataChunk chunk;
    bool popResult = Buffer->Pop(chunk);
    // a consumer polls its inputs mostly to find them empty: the time is taken for a pop with data and for the 1st
    // empty one after it, so that PopTime tells since when an input has been dry without a clock read per poll
    if (popResult || PushStats.PopResult) {
        PushStats.PopTime = TInstant::Now();
    }
    PushStats.PopResult = popResult;

    if (popResult && chunk.Checkpoint) {
        if (Callback) {
            Callback->TakeCheckpoint(*chunk.Checkpoint, GetChannelId());
        }
        Y_ENSURE(batch.RowCount() == 0);
        // false, and the buffer may have more: the union must come back, see IDqInput::BindReadySet
        ReadyHook.Mark();
        return false;
    }

    if (popResult && chunk.Watermark) {
        watermark = TInstant::MicroSeconds(chunk.Watermark->GetTimestampUs());
        return true;
    }

    bool hasData = popResult && !chunk.Buffer.Empty();
    if (hasData) {
        if (chunk.TransportVersion != Deserializer->TransportVersion || chunk.PackerVersion != Deserializer->PackerVersion) {
            auto deserializer = CreateDeserializer(Deserializer->RowType, chunk.TransportVersion, chunk.PackerVersion, Deserializer->DatumValidationMode, Nothing(), Deserializer->HolderFactory);
            Deserializer = std::move(deserializer);
        }
        Deserializer->Deserialize(std::move(chunk.Buffer), batch);
        Y_ENSURE(batch.RowCount() > 0);
    } else if (popResult) {
        // a chunk without rows (the finish): false, and the buffer may have more
        ReadyHook.Mark();
    }

    return hasData;
}

void TFastDqOutputChannel::Bind(NActors::TActorId outputActorId, NActors::TActorId inputActorId) {
    IsLocalChannel = outputActorId.NodeId() == inputActorId.NodeId();
    auto service = Service.lock();
    Y_ENSURE(service, "Channel has been binded or service is not available");

    if (IsLocalChannel) {
        Serializer = ConvertToLocalSerializer(std::move(Serializer));
    }
    Serializer->Buffer->Info.OutputActorId = outputActorId;
    Serializer->Buffer->Info.InputActorId = inputActorId;
    auto buffer = service->GetOutputBuffer(Serializer->Buffer->Info, ChannelQuotaManager, Storage);
    if (Aggregator) {
        buffer->SetFillAggregator(Aggregator);
    }
    Serializer->Buffer = buffer;
    if (FinishEpoch) {
        // the stub never finishes: the bound buffer may have already
        Serializer->Buffer->SetFinishEpoch(FinishEpoch);
        (*FinishEpoch)++;
    }
    Service.reset();
}

void TFastDqInputChannel::Bind(NActors::TActorId outputActorId, NActors::TActorId inputActorId) {
    IsLocalChannel = outputActorId.NodeId() == inputActorId.NodeId();
    auto service = Service.lock();
    Y_ENSURE(service, "Channel has been binded or service is not available");

    Buffer->Info.OutputActorId = outputActorId;
    Buffer->Info.InputActorId = inputActorId;
    auto buffer = service->GetInputBuffer(Buffer->Info, ChannelQuotaManager);
    Buffer = buffer;
    if (ReadyHook) {
        // the stub held no data: the bound buffer may have some already
        Buffer->SetReadyHook(ReadyHook);
        ReadyHook.Mark();
    }
    Service.reset();
}

void TChannelServiceActor::Handle(NActors::NMon::TEvHttpInfo::TPtr& ev) {
    std::lock_guard lock(ChannelService->Mutex);

    const TCgiParameters &cgiParams = ev->Get()->Request.GetParams();
    auto node = cgiParams.Get("node");
    if (node) {
        ui32 nodeId;
        if (TryFromString(node, nodeId)) {
            auto failure = cgiParams.Get("fail");
            if (failure) {
                if (auto it = ChannelService->NodeStates.find(nodeId); it != ChannelService->NodeStates.end()) {
                    if (failure == "destroy") {
                        it->second->Terminating.store(true);
                        Send(NActors::IEventHandle::Create(SelfId(), it->second->NodeActorId, NActors::NewEvent<TEvPrivate::TEvFreeNodeSession>(nodeId)));
#if !defined(NDEBUG)
                    } else if (failure == "loss") {
                        it->second->FailureLossSend++;
                    } else if (failure == "double") {
                        it->second->FailureDoubleSend++;
                    } else if (failure == "recon") {
                        it->second->FailureReconciliation++;
#endif
                    }
                }
            } else
            {
                TStringStream response;
                response << "HTTP/1.1 307 Temporary Redirect\r\n";
                response << "Location: /node/" << nodeId << "/actors/kqp_channels" << "\r\n";
                response << "Connection: Keep-Alive\r\n";
                response << "\r\n";
                Send(ev->Sender, NActors::NewEvent<NActors::NMon::TEvHttpInfoRes>(response.Str(), 0, NActors::NMon::IEvHttpInfoRes::EContentType::Custom));
                return;
            }
        }
    }

    TStringStream str;
    HTML(str) {
        PRE() {
            str << "Channel Service NodeId: " << ChannelService->NodeId << Endl;

            str << Endl << "Local Buffers:";

            TABLE_SORTABLE_CLASS("table table-condensed") {
                TABLEHEAD() {
                    TABLER() {
                        TABLEH_ATTRS({{"title", "ChannelId"}}) {str << "Id";}
                        TABLEH() {str << "OutputActorId";}
                        TABLEH() {str << "InputActorId";}
                        TABLEH_ATTRS({{"title", "SrcStageId"}}) {str << "Src";}
                        TABLEH_ATTRS({{"title", "DstStageId"}}) {str << "Dst";}
                        TABLEH() {str << "Fill (Agg)";}
                        TABLEH_ATTRS({{"title", "OutputBound"}}) {str << "O";}
                        TABLEH_ATTRS({{"title", "InputBound"}}) {str << "I";}
                        TABLEH_ATTRS({{"title", "IsFinished"}}) {str << "F";}
                        TABLEH_ATTRS({{"title", "EarlyFinished"}}) {str << "EF";}
                        TABLEH_ATTRS({{"title", "This node is under memory pressure"}}) {str << "MP";}
                        TABLEH() {str << "PushBytes";}
                        TABLEH() {str << "PopBytes";}
                        TABLEH() {str << "OutputNotificationTime";}
                        TABLEH() {str << "InputNotificationTime";}
                        TABLEH() {str << "InflightBytes";}
                        TABLEH() {str << "QueueSize";}
                        TABLEH() {str << "SpilledBytes";}
                        TABLEH() {str << "LoadingQueueSize";}
                        TABLEH() {str << "HeadBlobId";}
                        TABLEH() {str << "TailBlobId";}
                    }
                }
                TABLEBODY() {
                    // collected under the registry lock and rendered without it: the page may become the last
                    // owner of a buffer, and ~TLocalBuffer takes the registry lock
                    std::vector<std::shared_ptr<TLocalBuffer>> buffers;
                    {
                        auto registry = ChannelService->LocalBufferRegistry;
                        std::lock_guard lock(registry->Mutex);
                        for (auto& [info, weakBuffer] : registry->LocalBuffers) {
                            if (auto buffer = weakBuffer.lock()) {
                                buffers.push_back(std::move(buffer));
                            }
                        }
                    }
                    for (auto& sharedBuffer : buffers) {
                        ui32 srcStageId;
                        ui32 dstStageId;
                        EDqFillLevel fillLevel;
                        std::shared_ptr<TDqFillAggregator> aggregator;
                        size_t queueSize;
                        size_t loadingQueueSize;
                        ui64 headBlobId;
                        ui64 tailBlobId;
                        {
                            std::lock_guard lock(sharedBuffer->Mutex);
                            srcStageId = sharedBuffer->Info.SrcStageId;
                            dstStageId = sharedBuffer->Info.DstStageId;
                            fillLevel = sharedBuffer->FillLevel;
                            aggregator = sharedBuffer->Aggregator;
                            queueSize = sharedBuffer->Queue.size();
                            loadingQueueSize = sharedBuffer->LoadingQueue.size();
                            headBlobId = sharedBuffer->HeadBlobId;
                            tailBlobId = sharedBuffer->TailBlobId;
                        }
                        {
                            TABLER() {
                                TABLED() {str << sharedBuffer->Info.ChannelId;}
                                TABLED() {
                                    HREF(NActors::NMon::BuildActorsLink("kqp_node", ev->Get()->Request.GetParams(), {{"ca", ToString(sharedBuffer->Info.OutputActorId)}}))  {
                                        str << sharedBuffer->Info.OutputActorId;
                                    }
                                }
                                TABLED() {
                                    HREF(NActors::NMon::BuildActorsLink("kqp_node", ev->Get()->Request.GetParams(), {{"ca", ToString(sharedBuffer->Info.InputActorId)}}))  {
                                        str << sharedBuffer->Info.InputActorId;
                                    }
                                }
                                TABLED() {str << srcStageId;}
                                TABLED() {str << dstStageId;}
                                TABLED() {
                                    str << FillLevelToString(fillLevel);
                                    if (aggregator) {
                                        str << " (" << FillLevelToString(aggregator->GetFillLevel()) << ")";
                                    }
                                }
                                TABLED() {str << sharedBuffer->OutputBound.load();}
                                TABLED() {str << sharedBuffer->InputBound.load();}
                                TABLED() {str << sharedBuffer->Finished.load();}
                                TABLED() {str << sharedBuffer->EarlyFinished.load();}
                                TABLED() {str << sharedBuffer->MemoryPressure.load();}
                                TABLED() {str << sharedBuffer->PushStats.Bytes.load();}
                                TABLED() {str << sharedBuffer->PopStats.Bytes.load();}
                                TABLED() {str << sharedBuffer->LastOutputNotificationTime.load();}
                                TABLED() {str << sharedBuffer->LastInputNotificationTime.load();}
                                TABLED() {str << sharedBuffer->InflightBytes.load();}
                                TABLED() {str << queueSize;}
                                TABLED() {str << sharedBuffer->SpilledBytes.load();}
                                TABLED() {str << loadingQueueSize;}
                                TABLED() {str << headBlobId;}
                                TABLED() {str << tailBlobId;}
                            }
                        }
                    }
                }
            }

            str << Endl << "Node " << ChannelService->NodeId << " Sessions:";

            TABLE_SORTABLE_CLASS ("table table-condensed") {
                TABLEHEAD() {
                    TABLER() {
                        TABLEH() {str << "PeerNodeId";}
#if !defined(NDEBUG)
                        TABLEH_ATTRS({{"title", "FailureLossSend"}}) {str << "F-";}
                        TABLEH_ATTRS({{"title", "FailureDoubleSend"}}) {str << "Fx";}
                        TABLEH_ATTRS({{"title", "FailureReconciliation"}}) {str << "FR";}
#endif
                        TABLEH_ATTRS({{"title", "FailureDestroy"}}) {str << "F~";}
                        TABLEH_ATTRS({{"title", "Gen"}}) {str << "G";}
                        TABLEH_ATTRS({{"title", "Queue.front()->SeqNo"}}) {str << "f/SeqNo";}
                        TABLEH() {str << "SeqNo";}
                        TABLEH_ATTRS({{"title", "InflightBytes"}}) {str << "InflightB";}
                        TABLEH_ATTRS({{"title", "SendCount"}}) {str << "Send";}
                        TABLEH_ATTRS({{"title", "ResendCount"}}) {str << "Resend";}
                        TABLEH_ATTRS({{"title", "PrebuildMisses: messages built off the lock for the window and then not admitted to it"}}) {str << "PMiss";}
                        TABLEH_ATTRS({{"title", "ReconCount"}}) {str << "Recon";}
                        TABLEH() {str << "ReconSent";}
                        TABLEH_ATTRS({{"title", "since the Queue last moved: the watchdog of the outbound half"}}) {str << "Q/Idle";}
                        TABLEH_ATTRS({{"title", "since the peer was last heard from: the liveness probe"}}) {str << "P/Idle";}
                        TABLEH_ATTRS({{"title", "WaitersQueueSize"}}) {str << "W/Queue";}
                        TABLEH_ATTRS({{"title", "WaitersMessages"}}) {str << "W/Msg";}
                        TABLEH_ATTRS({{"title", "OutputNodeGen"}}) {str << "OG";}
                        TABLEH_ATTRS({{"title", "ConfirmedSeqNo"}}) {str << "C/SeqNo";}
                        TABLEH() {str << "OutputNodeActorId";}
                        TABLEH() {str << "InputNodeActorId";}
                        TABLEH() {str << "NodeActorId";}
                        TABLEH() {str << "ReconciliationLog";}
                    }
                }
                TABLEBODY() {
                    for (auto& [nodeId, state] : ChannelService->NodeStates) {
                        std::lock_guard lock(state->Mutex);
                        TABLER() {
                            TABLED() {
                                HREF(NActors::NMon::BuildActorsLink("", cgiParams, {{"node", ToString(nodeId)}, {"fail", ""}})) {
                                    str << nodeId;
                                }
                            }
#if !defined(NDEBUG)
                            TABLED() {
                                HREF(NActors::NMon::BuildActorsLink("", cgiParams, {{"node", ToString(nodeId)}, {"fail", "loss"}})) {
                                    str << state->FailureLossSend.load();
                                }
                            }
                            TABLED() {
                                HREF(NActors::NMon::BuildActorsLink("", cgiParams, {{"node", ToString(nodeId)}, {"fail", "double"}})) {
                                    str << state->FailureDoubleSend.load();
                                }
                            }
                            TABLED() {
                                HREF(NActors::NMon::BuildActorsLink("", cgiParams, {{"node", ToString(nodeId)}, {"fail", "recon"}})) {
                                    str << state->FailureReconciliation.load();
                                }
                            }
#endif
                            TABLED() {
                                HREF(NActors::NMon::BuildActorsLink("", cgiParams, {{"node", ToString(nodeId)}, {"fail", "destroy"}})) {
                                    str << "X";
                                }
                            }
                            TABLED() {str << state->GenMajor << '.' << state->GenMinor;}
                            TABLED() {
                                if (!state->Queue.empty()) {
                                    str << state->Queue.front()->SeqNo;
                                }
                            }
                            TABLED() {str << state->SeqNo;}
                            TABLED() {str << state->InflightBytes.load();}
                            TABLED() {str << state->SendCount.load();}
                            TABLED() {str << state->ResendCount.load();}
                            TABLED() {str << state->PrebuildMisses.load();}
                            TABLED() {str << state->ReconCount.load();}
                            TABLED() {str << state->ReconSent.load();}
                            TABLED() {str << (TInstant::Now() - state->LastQueueProgress.load());}
                            TABLED() {str << (TInstant::Now() - state->LastPeerActivity.load());}
                            TABLED() {str << state->WaitersQueue.size();}
                            TABLED() {str << state->WaiterMessages.load();}
                            TABLED() {str << state->OutputNodeGenMajor.load() << '.' << state->OutputNodeGenMinor.load();}
                            TABLED() {str << state->ConfirmedSeqNo.load();}
                            TABLED() {str << state->OutputNodeActorId;}
                            TABLED() {str << state->InputNodeActorId;}
                            TABLED() {str << state->NodeActorId;}
                            TABLED() {str << state->GetReconciliationLog();}
                        }
                    }
                }
            }

            str << Endl << "Output Descriptors:";

            TABLE_SORTABLE_CLASS ("table table-condensed") {
                TABLEHEAD() {
                    TABLER() {
                        TABLEH_ATTRS({{"title", "ChannelId"}}) {str << "Id";}
                        TABLEH() {str << "PeerNodeId";}
                        TABLEH_ATTRS({{"title", "SrcStageId"}}) {str << "Src";}
                        TABLEH_ATTRS({{"title", "DstStageId"}}) {str << "Dst";}
                        TABLEH() {str << "Fill (Agg)";}
                        TABLEH_ATTRS({{"title", "PushBytes w/o Spilling"}}) {str << "PushBytes*";}
                        TABLEH() {str << "PopBytes";}
                        TABLEH_ATTRS({{"title", "RemotePopBytes"}}) {str << "RemotePop";}
                        TABLEH_ATTRS({{"title", "EarlyFinished"}}) {str << "EF";}
                        TABLEH_ATTRS({{"title", "FinishPushed"}}) {str << "Fp";}
                        TABLEH_ATTRS({{"title", "Finished"}}) {str << "F";}
                        TABLEH_ATTRS({{"title", "Terminated"}}) {str << "T";}
                        TABLEH_ATTRS({{"title", "Aborted"}}) {str << "A";}
                        TABLEH_ATTRS({{"title", "Bound"}}) {str << "B";}
                        TABLEH_ATTRS({{"title", "Peer node reports memory pressure"}}) {str << "MP";}
                        TABLEH_ATTRS({{"title", "Effective MaxInflightBytes, cold while MP or before the 1st peer pop"}}) {str << "MaxInflightBytes";}
                        TABLEH_ATTRS({{"title", "Effective MinInflightBytes, cold while MP or before the 1st peer pop"}}) {str << "MinInflightBytes";}
                        TABLEH() {str << "InflightBytes";}
                        TABLEH() {str << "WaitQueueBytes";}
                        TABLEH() {str << "SpilledBytes";}
                        TABLEH() {str << "LoadingQueueSize";}
                        TABLEH() {str << "HeadBlobId";}
                        TABLEH() {str << "TailBlobId";}
                        TABLEH() {str << "OutputActorId";}
                        TABLEH() {str << "InputActorId";}
                    }
                }
                TABLEBODY() {
                    for (auto& [nodeId, state] : ChannelService->NodeStates) {
                        std::vector<std::pair<TChannelInfo, std::shared_ptr<TOutputDescriptor>>> descriptors;
                        {
                            std::lock_guard lock(state->Mutex);
                            descriptors.assign(state->OutputDescriptors.begin(), state->OutputDescriptors.end());
                        }
                        for (auto& [info, descriptor] : descriptors) {
                            auto pushBytes = descriptor->PushBytes.load();
                            auto popBytes = descriptor->RemotePopBytes.load();
                            ui32 srcStageId;
                            ui32 dstStageId;
                            EDqFillLevel fillLevel;
                            std::shared_ptr<TDqFillAggregator> aggregator;
                            bool isBound;
                            size_t loadingQueueSize;
                            ui64 headBlobId;
                            ui64 tailBlobId;
                            {
                                std::lock_guard lock(descriptor->FlowControlMutex);
                                srcStageId = descriptor->Info.SrcStageId;
                                dstStageId = descriptor->Info.DstStageId;
                                fillLevel = descriptor->FillLevel;
                                aggregator = descriptor->Aggregator;
                                isBound = descriptor->IsBound;
                                loadingQueueSize = descriptor->LoadingQueue.size();
                                headBlobId = descriptor->HeadBlobId;
                                tailBlobId = descriptor->TailBlobId;
                            }
                            TABLER() {
                                TABLED() {str << info.ChannelId;}
                                TABLED() {str << nodeId;}
                                TABLED() {str << srcStageId;}
                                TABLED() {str << dstStageId;}
                                TABLED() {
                                    str << FillLevelToString(fillLevel);
                                    if (aggregator) {
                                        str << " (" << FillLevelToString(aggregator->GetFillLevel()) << ")";
                                    }
                                }
                                TABLED() {str << pushBytes;}
                                TABLED() {str << descriptor->PopStats.Bytes.load();}
                                TABLED() {str << popBytes;}
                                TABLED() {str << descriptor->EarlyFinished.load();}
                                TABLED() {str << descriptor->FinishPushed.load();}
                                TABLED() {str << descriptor->Finished.load();}
                                TABLED() {str << descriptor->Terminated.load();}
                                TABLED() {str << descriptor->Aborted.load();}
                                TABLED() {str << isBound;}
                                TABLED() {str << descriptor->PeerMemoryPressure.load();}
                                TABLED() {str << descriptor->GetMaxInflightBytes();}
                                TABLED() {str << descriptor->GetMinInflightBytes();}
                                TABLED() {str << (pushBytes - popBytes);}
                                TABLED() {str << descriptor->WaitQueueBytes.load();}
                                TABLED() {str << descriptor->SpilledBytes.load();}
                                TABLED() {str << loadingQueueSize;}
                                TABLED() {str << headBlobId;}
                                TABLED() {str << tailBlobId;}
                                TABLED() {
                                    HREF(NActors::NMon::BuildActorsLink("kqp_node", ev->Get()->Request.GetParams(), {{"ca", ToString(info.OutputActorId)}}))  {
                                        str << info.OutputActorId;
                                    }
                                }
                                TABLED() {
                                    HREF(NActors::NMon::BuildActorsLink("kqp_node", ev->Get()->Request.GetParams(), {{"ca", ToString(info.InputActorId)}}))  {
                                        str << info.InputActorId;
                                    }
                                }
                            }
                        }
                    }
                }
            }

            str << Endl << "Input Descriptors:";

            TABLE_SORTABLE_CLASS ("table table-condensed") {
                TABLEHEAD() {
                    TABLER() {
                        TABLEH_ATTRS({{"title", "ChannelId"}}) {str << "Id";}
                        TABLEH() {str << "PeerNodeId";}
                        TABLEH_ATTRS({{"title", "SrcStageId"}}) {str << "Src";}
                        TABLEH_ATTRS({{"title", "DstStageId"}}) {str << "Dst";}
                        TABLEH() {str << "PushBytes";}
                        TABLEH() {str << "QueueSize";}
                        TABLEH() {str << "QueueBytes";}
                        TABLEH() {str << "PopBytes";}
                        TABLEH_ATTRS({{"title", "EarlyFinished"}}) {str << "EF";}
                        TABLEH_ATTRS({{"title", "FinishPushed"}}) {str << "Fp";}
                        TABLEH_ATTRS({{"title", "Finishing"}}) {str << "Fi";}
                        TABLEH_ATTRS({{"title", "Finished"}}) {str << "F";}
                        TABLEH_ATTRS({{"title", "Bound"}}) {str << "B";}
                        TABLEH_ATTRS({{"title", "This node reports memory pressure to the sender"}}) {str << "MP";}
                        TABLEH() {str << "OutputActorId";}
                        TABLEH() {str << "InputActorId";}
                    }
                }
                TABLEBODY() {
                    for (auto& [nodeId, state] : ChannelService->NodeStates) {
                        std::vector<std::pair<TChannelInfo, std::shared_ptr<TInputDescriptor>>> descriptors;
                        {
                            std::lock_guard lock(state->Mutex);
                            descriptors.assign(state->InputDescriptors.begin(), state->InputDescriptors.end());
                        }
                        for (auto& [info, descriptor] : descriptors) {
                            ui32 srcStageId;
                            ui32 dstStageId;
                            bool isBound;
                            {
                                std::lock_guard lock(descriptor->QueueMutex);
                                srcStageId = descriptor->Info.SrcStageId;
                                dstStageId = descriptor->Info.DstStageId;
                                isBound = descriptor->IsBound;
                            }
                            TABLER() {
                                TABLED() {str << info.ChannelId;}
                                TABLED() {str << nodeId;}
                                TABLED() {str << srcStageId;}
                                TABLED() {str << dstStageId;}
                                TABLED() {str << descriptor->PushStats.Bytes.load();}
                                TABLED() {str << descriptor->QueueSize.load();}
                                TABLED() {str << descriptor->QueueBytes.load();}
                                TABLED() {str << descriptor->PopStats.Bytes.load();}
                                TABLED() {str << descriptor->EarlyFinished.load();}
                                TABLED() {str << descriptor->FinishPushed.load();}
                                TABLED() {str << descriptor->Finishing.load();}
                                TABLED() {str << descriptor->Finished.load();}
                                TABLED() {str << isBound;}
                                TABLED() {str << descriptor->MemoryPressure.load();}
                                TABLED() {
                                    HREF(NActors::NMon::BuildActorsLink("kqp_node", ev->Get()->Request.GetParams(), {{"ca", ToString(info.OutputActorId)}}))  {
                                        str << info.OutputActorId;
                                    }
                                }
                                TABLED() {
                                    HREF(NActors::NMon::BuildActorsLink("kqp_node", ev->Get()->Request.GetParams(), {{"ca", ToString(info.InputActorId)}}))  {
                                        str << info.InputActorId;
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
    Send(ev->Sender, NActors::NewEvent<NActors::NMon::TEvHttpInfoRes>(str.Str()));
}

void TNodeSessionActor::Handle(NActors::TEvents::TEvPoison::TPtr&) {
    YDB_LOG_DEBUG("PASS AWAY",
        {"#_NodeState->LogPrefix", NodeState->LogPrefix});
    NodeState->HandlePoison();
    PassAway();
}

void TDebugNodeSessionActor::Handle(NActors::TEvents::TEvPoison::TPtr&) {
    YDB_LOG_DEBUG("PASS AWAY/DEBUG",
        {"#_NodeState->LogPrefix", NodeState->LogPrefix});
    NodeState->HandlePoison();
    PassAway();
}

NActors::IActor* CreateLocalChannelServiceActor(NActors::TActorSystem* actorSystem, ui32 nodeId,
        NMonitoring::TDynamicCounterPtr counters, const TDqChannelLimits& limits,
        ui32 poolId, std::shared_ptr<IDqChannelService>& service) {
    auto channelService = std::make_shared<TDqChannelService>(actorSystem, nodeId, counters, limits, poolId);
    channelService->Self = channelService;
    service = channelService;
    return new TChannelServiceActor(channelService);
}

} // namespace NYql::NDq
