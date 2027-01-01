#include "partition.h"
#include <ydb/core/persqueue/pqtablet/common/constants.h>
#include <ydb/core/persqueue/public/write_meta/write_meta.h>
#include "partition_util.h"
#include <ydb/library/actors/core/log.h>

namespace NKikimr::NPQ {
std::unique_ptr<TEvPQ::TEvRead> MakeEvRead(const TActorId& selfId, ui64 nextRequestCookie, ui64 startOffset, ui64 lastOffset, TMaybe<ui64> nextPartNo = Nothing()) {
    auto evRead = std::make_unique<TEvPQ::TEvRead>(
        nextRequestCookie,
        startOffset,
        lastOffset,
        nextPartNo.GetOrElse(0), // partNo
        std::numeric_limits<ui32>::max(), // count
        TString{}, // sessionId
        CLIENTID_COMPACTION_CONSUMER, // clientId
        3000, // timeout
        std::numeric_limits<ui32>::max(), // size
        false, // readToBlobEnd
        0, // maxTimeLagMs
        0, // readTimestampMs
        "unknown", // clientDC
        false, // externalOperation
        TActorId{}, // pipeClient
        selfId // replyTo
    );
    return evRead;
}

namespace {

const char* CompactionStepName(TPartitionCompaction::EStep step) {
    switch (step) {
        case TPartitionCompaction::EStep::PENDING:
            return "pending";
        case TPartitionCompaction::EStep::READING:
            return "reading";
        case TPartitionCompaction::EStep::COMPACTING:
            return "compacting";
    }
    Y_ABORT("unexpected compaction step");
}

} // namespace

TStructuredMessage TPartitionCompaction::MakeLogPrefix(const TPartition* actor, const char* compactionStep) {
    TStructuredMessage prefix = MakeRuntimeLogPrefix(*actor);
    prefix.AppendMessage(YDB_LOG_CREATE_MESSAGE({"compactionStep", compactionStep}));
    return prefix;
}

TStructuredMessage TPartitionCompaction::LogPrefix() const {
    return MakeLogPrefix(PartitionActor, CompactionStepName(Step));
}

TStructuredMessage TPartitionCompaction::TReadState::LogPrefix() const {
    return MakeLogPrefix(PartitionActor, "reading");
}

TStructuredMessage TPartitionCompaction::TCompactState::LogPrefix() const {
    return MakeLogPrefix(PartitionActor, "compacting");
}

TPartitionCompaction::TPartitionCompaction(ui64 firstUncompactedOffset, ui64 partRequestCookie, TPartition* partitionActor)
    : FirstUncompactedOffset(firstUncompactedOffset)
    , PartRequestCookie(partRequestCookie)
    , PartitionActor(partitionActor)
{
    UpdateSizeCounters();
}

void TPartitionCompaction::TryCompactionIfPossible() {
    YDB_LOG_ENSURE(PartitionActor->Config.GetEnableCompactification(),
        {"tabletId", PartitionActor->TabletId},
        {"partitionId", PartitionActor->Partition},
        {"topic", PartitionActor->TopicName()});
    if (PartitionActor->CompacterPartitionRequestInflight || PartitionActor->CompacterKvRequestInflight) {
        return;
    }

    FirstUncompactedOffset = Max(PartitionActor->CompactionBlobEncoder.StartOffset, FirstUncompactedOffset);
    switch (Step) {
    case EStep::PENDING:
        ReadState = TReadState(FirstUncompactedOffset, PartitionActor);
        ReadCycleStart = PartitionActor->ActorContext().Now();
        Step = EStep::READING;
        [[fallthrough]];
    case EStep::READING: {
        auto step = ReadState->ContinueIfPossible(PartRequestCookie);
        Step = step;

        if (step == EStep::READING) {
            break;
        } else if (step == EStep::COMPACTING) {
            Step = EStep::COMPACTING;
            CompactState.ConstructInPlace(std::move(ReadState->GetData()), FirstUncompactedOffset, ReadState->GetLastOffset(), PartitionActor, &Counters);
            YDB_LOG_ENSURE(FirstUncompactedOffset < ReadState->GetLastOffset(),
                {"firstUncompactedOffset", FirstUncompactedOffset},
                {"lastOffset", ReadState->GetLastOffset()},
                {"tabletId", PartitionActor->TabletId},
                {"partitionId", PartitionActor->Partition},
                {"topic", PartitionActor->TopicName()});
            FirstUncompactedOffset = ReadState->GetLastOffset();
            Counters.CurrentReadCycleKeys = CompactState->TopicData.size();
            Counters.ReadCyclesCount += 1;
            ReadState.Clear();
            ReadCycleStart = TInstant::Zero();
        } else {
            break;
        }
        [[fallthrough]];
    }
    case EStep::COMPACTING: {
        auto step = CompactState->ContinueIfPossible(PartRequestCookie);
        Step = step;
        if (step == EStep::COMPACTING) {
            break;
        } else {
            Counters.WriteCyclesCount += 1;
            CompactState.Clear();
        }
    }
    }
}

void TPartitionCompaction::ProcessResponse(TEvPQ::TEvError::TPtr& ev) {
    LOG_E(
        "Compaction for topic proxy ERROR",
        {"clientSideName", PartitionActor->TopicConverter->GetClientsideName()},
        {"response", ev->Get()->Error}
    );
    PartitionActor->Send(PartitionActor->TabletActorId, new TEvents::TEvPoison());
    Step = EStep::PENDING;
    return;
}

void TPartitionCompaction::ProcessResponse(TEvPQ::TEvProxyResponse::TPtr& ev) {
    LOG_D(
        "Compaction for topic proxy response",
        {"clientSideName", PartitionActor->TopicConverter->GetClientsideName()},
        {"cookie", ev->Get()->Cookie}
    );
    if (ev->Get()->Cookie != PartRequestCookie) {
        return;
    }
    bool processResponseResult = true;
    switch (Step) {
        case EStep::READING: {
            YDB_LOG_ENSURE(ReadState);
            processResponseResult = ReadState->ProcessResponse(ev);
            break;
        }
        case EStep::COMPACTING: {
            YDB_LOG_ENSURE(CompactState);
            processResponseResult = CompactState->ProcessResponse(ev);
            break;
        }
        case EStep::PENDING:
            break;
        default:
            YDB_LOG_ENSURE(false,
                {"step", static_cast<int>(Step)},
                {"tabletId", PartitionActor->TabletId},
                {"partitionId", PartitionActor->Partition},
                {"topic", PartitionActor->TopicName()});
    }
    if (!processResponseResult) {
        PartitionActor->Send(PartitionActor->TabletActorId, new TEvents::TEvPoison());
        return;
    }
    TryCompactionIfPossible();
}

void TPartitionCompaction::ProcessResponse(NBatching::TEvProcessBatchKeysResult::TPtr& ev) {
    switch (Step) {
        case EStep::READING:
            if (ReadState) {
                ReadState->ProcessResponse(ev);
            }
            break;
        case EStep::COMPACTING:
            if (CompactState) {
                if (!CompactState->ProcessResponse(ev)) {
                    PartitionActor->Send(PartitionActor->TabletActorId, new TEvents::TEvPoison());
                    return;
                }
            }
            break;
        case EStep::PENDING:
            break;
    }
    TryCompactionIfPossible();
}

void TPartitionCompaction::ProcessResponse(TEvKeyValue::TEvResponse::TPtr& ev) {
    //Partition must reset this flag;
    YDB_LOG_ENSURE(!PartitionActor->CompacterKvRequestInflight);
    LOG_D(
        "Compaction for topic Process KV response",
        {"clientSideName", PartitionActor->TopicConverter->GetClientsideName()});
    if (CompactState) {
        if (!CompactState->ProcessKVResponse(ev)) {
            LOG_E(
                "Compaction for topic Process KV response: BAD Status",
                {"clientSideName", PartitionActor->TopicConverter->GetClientsideName()});

            PartitionActor->Send(PartitionActor->TabletActorId, new TEvents::TEvPoison());
            return;
        }
    }
    TryCompactionIfPossible();
}

void TPartitionCompaction::UpdateSizeCounters() {
    for (const auto& k : PartitionActor->CompactionBlobEncoder.DataKeysBody) {
        if (k.Key.GetOffset() >= FirstUncompactedOffset) {
            const auto& last = PartitionActor->CompactionBlobEncoder.DataKeysBody.back();
            Counters.CompactedSize = k.CumulativeSize;
            Counters.UncompactedSize = last.CumulativeSize + last.Size - k.CumulativeSize;
            break;
        }
    }

}

TKeyCompactionCounters TPartitionCompaction::GetCounters() const {
    if (ReadCycleStart != TInstant::Zero()) {
        Counters.CurrReadCycleDuration = PartitionActor->ActorContext().Now() - ReadCycleStart;
    } else {
        Counters.CurrReadCycleDuration = TDuration::Zero();
    };
    return Counters;
}

TPartitionCompaction::TReadState::TReadState(ui64 firstOffset, TPartition* partitionActor)
    : OffsetToRead(firstOffset)
    , LastOffset(partitionActor->BlobEncoder.DataKeysBody.empty()
            ? partitionActor->BlobEncoder.Head.Offset
            : partitionActor->BlobEncoder.DataKeysBody.front().Key.GetOffset())
    , PartitionActor(partitionActor)
{
    if(partitionActor->CompactionBlobEncoder.DataKeysBody.empty()) {
        LastOffset = firstOffset;
    }
}

bool IsSucess(const TEvPQ::TEvProxyResponse::TPtr& ev) {
    return ev->Get()->Response->GetStatus() == NMsgBusProxy::MSTATUS_OK &&
        ev->Get()->Response->GetErrorCode() == NPersQueue::NErrorCode::OK;
}

bool IsReadResponse(const TEvPQ::TEvProxyResponse::TPtr& ev) {
    return ev->Get()->Response->GetPartitionResponse().HasCmdReadResult();
}

bool IsEmptyReadResponse(const TEvPQ::TEvProxyResponse::TPtr& ev) {
    return !ev->Get()->Response->GetPartitionResponse().GetCmdReadResult().ResultSize();
}

ui64 GetLogicalMessageCount(const NKikimrClient::TCmdReadResult::TResult& message) {
    return Max<ui64>(message.GetLogicalMessageCount(), 1);
}

void TPartitionCompaction::TReadState::ProcessResponse(NBatching::TEvProcessBatchKeysResult::TPtr& ev) {
    YDB_LOG_ENSURE(BatchKeysRequestsInflight > 0);
    --BatchKeysRequestsInflight;

    for (auto& [offset, key] : ev->Get()->OffsetToKey) {
        AddKey(key, offset);
    }
}

bool TPartitionCompaction::TReadState::ProcessResponse(TEvPQ::TEvProxyResponse::TPtr& ev) {
    if (!IsSucess(ev) || !IsReadResponse(ev)) {
        return false;
    }
    if (IsEmptyReadResponse(ev)) {
        return true;
    }

    const auto& readResult = ev->Get()->Response->GetPartitionResponse().GetCmdReadResult();
    for (ui32 i = 0; i < readResult.ResultSize(); ++i) {
        auto& res = readResult.GetResult(i);
        if (SkipOffset && res.GetOffset() == SkipOffset) {
            continue;
        }
        if (res.GetData().size() == 0) {
            SkipOffset = res.GetOffset();
            continue;
        }
        bool haveTruncatedMessage = LastMessage.Defined() && LastMessage->GetTotalParts() > LastMessage->GetPartNo() + 1;
        bool isNewMsg = !res.HasPartNo() || res.GetPartNo() == 0;
        if (haveTruncatedMessage && isNewMsg) {
            // Probably previous message was deleted (do we really expect this to happen though?)
            // Drop it anyway.
            LastMessage = Nothing();
        }
        bool isLastPart = !res.HasTotalParts()
                          || res.GetTotalParts() == res.GetPartNo() + 1;

        if (isNewMsg) {
            if (!isLastPart) {
                LastMessage.ConstructInPlace().CopyFrom(res);
            }
            // otherwise it's a single part message, will parse it in place
        } else { //glue to last res
            YDB_LOG_ENSURE(LastMessage.Defined());
            //auto rr = partResp->MutableResult(partResp->ResultSize() - 1);
            if (LastMessage->GetSeqNo() != res.GetSeqNo()
                || LastMessage->GetPartNo() + 1 != res.GetPartNo()
            ) {
                LOG_C(
                    "Partition compaction: Handle TEvRead last read pos readed now",
                    {"seqNoPartNo", LastMessage->GetSeqNo()},
                                    {"lastMessagePartNo",
                    LastMessage->GetPartNo()},
                                    {"seqNo", res.GetSeqNo()},
                                    {"partNo", res.GetPartNo()}
                );
            }
            YDB_LOG_ENSURE(LastMessage->GetSeqNo() == res.GetSeqNo());
            (*LastMessage->MutableData()) += res.GetData();
            LastMessage->SetPartitionKey(res.GetPartitionKey());
            LastMessage->SetPartNo(res.GetPartNo());
            LastMessage->SetUncompressedSize(LastMessage->GetUncompressedSize() + res.GetUncompressedSize());
            LastMessage->SetLogicalMessageCount(res.GetLogicalMessageCount());
            LastMessage->SetIsBatch(res.GetIsBatch());
            if (res.HasTotalParts() && res.GetPartNo() + 1 == res.GetTotalParts()) {
                YDB_LOG_ENSURE((ui32)LastMessage->GetTotalSize() == (ui32)LastMessage->GetData().size());
            }
        }
        if (isLastPart) {
            const auto& message = LastMessage.Defined() ? LastMessage.GetRef() : res;
            OffsetToRead = message.GetOffset() + GetLogicalMessageCount(message);
            NextPartNo = 0;

            if (message.GetIsBatch()) {
                PartitionActor->Send(PartitionActor->BatchProcessorActor, new NBatching::TEvProcessBatchKeys(NBatching::TBatchKeysProcessingContext{
                    .PartitionId = PartitionActor->Partition.InternalPartitionId,
                    .ResponseActor = PartitionActor->SelfId(),
                    .Results = {message},
                }));
                ++BatchKeysRequestsInflight;
                LastMessage = Nothing();
                continue;
            }

            auto proto(GetDeserializedData(message.GetData()));
            if (proto.GetChunkType() != NKikimrPQClient::TDataChunk::REGULAR) {
                LastMessage = Nothing();
                continue; //no such chunks must be on prod - ?
            }
            auto offset = message.GetOffset();
            TString key;
            for (const auto& kv : proto.GetMessageMeta()) {
                if (kv.key() == "__key") {
                    key = kv.value();
                    break;
                }
            }
            AddKey(key, offset);

            LastMessage = Nothing();
        } else {
            YDB_LOG_ENSURE(LastMessage.Defined());
            OffsetToRead = LastMessage->GetOffset();
            NextPartNo = LastMessage->GetPartNo() + 1;
        }
    }

    return true;
}

TPartitionCompaction::EStep TPartitionCompaction::TReadState::ContinueIfPossible(ui64 nextRequestCookie) {
    if (BatchKeysRequestsInflight > 0) {
        return EStep::READING;
    }

    if (TopicData.size() >= MAX_DATA_KEYS)
        return EStep::COMPACTING;

    if (OffsetToRead >= LastOffset) {
        return TopicData.size() ? EStep::COMPACTING : EStep::PENDING;
    }
    auto evRead = MakeEvRead(PartitionActor->SelfId(), nextRequestCookie, OffsetToRead, LastOffset, NextPartNo);
    PartitionActor->Send(PartitionActor->SelfId(), evRead.release());
    LOG_D(
        "Compaction for topic Send EvRead (Read state)",
        {"clientSideName", PartitionActor->TopicConverter->GetClientsideName()},
            {"fromOffset", OffsetToRead},
            {"nextPartNo", NextPartNo}
    );
    PartitionActor->CompacterPartitionRequestInflight = true;
    return EStep::READING;
}

void TPartitionCompaction::TReadState::AddKey(const TString& key, ui64 offset) {
    auto [it, inserted] = TopicData.emplace(key, offset);
    if (inserted) {
        TopicDataKeysBytes += key.size();
    } else {
        it->second = offset;
    }
}

static ui64 GetTopicDataMemoryUsage(size_t keysCount, ui64 keysBytes) {
    static constexpr ui64 entryBytes = sizeof(THashMap<TString, ui64>::value_type)
        + HASH_NODE_OVERHEAD_BYTES + STRING_HEAP_OVERHEAD_BYTES;
    return keysCount * entryBytes + keysBytes;
}

ui64 TPartitionCompaction::TReadState::GetMemoryUsage() const {
    return GetTopicDataMemoryUsage(TopicData.size(), TopicDataKeysBytes);
}

ui64 TPartitionCompaction::TCompactState::GetMemoryUsage() const {
    static constexpr ui64 keyBufferBytes = TKey::KeySizeWithOffsetDelta() + STRING_HEAP_OVERHEAD_BYTES;
    static constexpr ui64 treeKeyBytes = sizeof(decltype(UpdatedKeys)::value_type) + TREE_NODE_OVERHEAD_BYTES + keyBufferBytes;

    return GetTopicDataMemoryUsage(TopicData.size(), TopicDataKeysBytes)
        + RequestBytes
        + (LastBatch ? LastBatch->GetUnpackedSize() : 0)
        + DataKeysBody.size() * (sizeof(TDataKey) + keyBufferBytes) // the tokens are shared with the partition
        + (UpdatedKeys.size() + DeletedKeys.size() + EmptyBlobs.size()) * treeKeyBytes;
}

ui64 TPartitionCompaction::GetMemoryUsage() const {
    return sizeof(TPartitionCompaction)
        + (ReadState ? ReadState->GetMemoryUsage() : 0)
        + (CompactState ? CompactState->GetMemoryUsage() : 0);
}

THashMap<TString, ui64>&& TPartitionCompaction::TReadState::GetData() {
    return std::move(TopicData);
}

ui64 TPartitionCompaction::TReadState::GetLastOffset() {
    return OffsetToRead;
}

TPartitionCompaction::TCompactState::TCompactState(
        THashMap<TString, ui64>&& data, ui64 firstUncompactedOffset, ui64 maxOffset, TPartition* partitionActor, TKeyCompactionCounters* counters
)
    : MaxOffset(maxOffset)
    , TopicData(std::move(data))
    , PartitionActor(partitionActor)
    , CommittedOffset(firstUncompactedOffset)
    , DataKeysBody(partitionActor->CompactionBlobEncoder.DataKeysBody)
    , Counters(counters)
{
    if (!PartitionActor->CompactionBlobEncoder.HeadKeys.empty()) {
        FirstHeadOffset = PartitionActor->CompactionBlobEncoder.HeadKeys.front().Key.GetOffset();
        FirstHeadPartNo = PartitionActor->CompactionBlobEncoder.HeadKeys.front().Key.GetPartNo();
    } else if (!PartitionActor->BlobEncoder.DataKeysBody.empty()) {
        FirstHeadOffset = PartitionActor->BlobEncoder.DataKeysBody.front().Key.GetOffset();
        FirstHeadPartNo = PartitionActor->BlobEncoder.DataKeysBody.front().Key.GetPartNo();
    } else {
        FirstHeadPartNo = 0;
        FirstHeadOffset = PartitionActor->BlobEncoder.EndOffset;
    }
    if (DataKeysBody.empty()) {
        Failure = true; //Probably, also an internal error ?
    }
    if (TopicData.empty()) {
        LOG_C(
            "Partition compaction state created with empty topic data",
            {"topic", PartitionActor->TopicName()},
                    {"partitionActorPartitionOriginalPartitionId",
            PartitionActor->Partition.OriginalPartitionId}
        );
        Failure = true;
    }
    for (const auto& [key, offset] : TopicData) {
        TopicDataKeysBytes += key.size();
        if (offset < firstUncompactedOffset) {
            LOG_C(
                "Partition compaction state - got less then uncompacted",
                {"offset", offset},
                {"firstUncompactedOffset", firstUncompactedOffset},
                {"topic", PartitionActor->TopicName()},
                            {"partitionActorPartitionOriginalPartitionId",
                PartitionActor->Partition.OriginalPartitionId}
            );
            Failure = true;
        }
    }
    LOG_D(
        "Compaction for topic Created compact state. first head",
        {"clientSideName", PartitionActor->TopicConverter->GetClientsideName()},
            {"startOffset", partitionActor->CompactionBlobEncoder.StartOffset},
            {"offset", FirstHeadOffset},
            {"endOffset", partitionActor->BlobEncoder.EndOffset}
    );
    MaxOffset = std::min(MaxOffset, FirstHeadOffset);
    Counters->CompactedCount = 0;
     KeysIter = DataKeysBody.begin();
}

TPartitionCompaction::EStep TPartitionCompaction::TCompactState::ContinueIfPossible(ui64 nextRequestCookie) {
    if (Failure) {
        return EStep::PENDING;
    }
    if (BatchKeysRequestInflight) {
        return EStep::COMPACTING;
    }
    YDB_LOG_ENSURE(!PartitionActor->CompacterPartitionRequestInflight && !PartitionActor->CompacterKvRequestInflight);

    bool doFinalize = false;
    while (KeysIter != DataKeysBody.end()) {
        const auto& currKey = KeysIter->Key;
        auto maxBlobOffset = currKey.GetOffset() + currKey.GetCount();
        if (maxBlobOffset >= MaxOffset) {
            doFinalize = true;
            break;
        }
        if (BlobsToWriteInRequest >= 3) {
            break;
        }
        //Need to read and process this blob.
        auto evRead = MakeEvRead(PartitionActor->SelfId(), nextRequestCookie, currKey.GetOffset(), maxBlobOffset + 1, currKey.GetPartNo());
        PartitionActor->Send(PartitionActor->SelfId(), evRead.release());
        LOG_D(
            "Compaction for topic Send EvRead (Compact state)",
            {"clientSideName", PartitionActor->TopicConverter->GetClientsideName()},
                    {"fromOffset", currKey.GetOffset()},
                    {"currKeyPartNo", currKey.GetPartNo()}
        );
        PartitionActor->CompacterPartitionRequestInflight = true;
        return EStep::COMPACTING;
    }
    // Probably processed everything
    if (doFinalize) {
        SaveLastBatch();
    }
    if (Request) {
        RunKvRequest();
        return EStep::COMPACTING;
    }
    if (!CommitDone) {
        SendCommit(nextRequestCookie);
        return EStep::COMPACTING;
    }
    // Nothing to do
    return EStep::PENDING;
}

void TPartitionCompaction::TCompactState::AddCmdWrite(const TKey& key, TBatch& batch) {
    if (!Request) {
        Request = MakeHolder<TEvKeyValue::TEvRequest>();
    }
    TString data;
    batch.Pack();
    batch.SerializeTo(data);
    TClientBlob::CheckBlob(key, data);
    UpdatedKeys.emplace(key, data.size());
    RequestBytes += data.size();
    PartitionActor->AddCmdWrite(TPartitionedBlob::TFormedBlobInfo{key, data}, Request.Get(), batch.EndWriteTimestamp, PartitionActor->ActorContext(), false);
    BlobsToWriteInRequest++;
}

void ClearBlob(TClientBlob& blob) {
    blob.Data = TString{};
    blob.UncompressedSize = 0;

    if (blob.PartData) {
        blob.PartData->TotalSize = 0;
    }
}

void TPartitionCompaction::TCompactState::SaveLastBatch() {
    if (!LastBatch)
        return;

    for (auto& blob : CurrMsgPartsFromLastBatch) {
        LastBatch->AddBlob(std::move(blob));
    }
    AddCmdWrite(LastBatchKey, LastBatch.GetRef());
    LastBatch = Nothing();
    CurrMsgPartsFromLastBatch.clear();
    LastBatchKey = TKey();
}


bool TPartitionCompaction::TCompactState::ProcessResponse(TEvPQ::TEvProxyResponse::TPtr& ev) {
    if (!IsSucess(ev)) {
        return false;
        // Will retry the request next;
    }
    if (ev->Get()->Cookie == CommitCookie) {
        CommitDone = true;
        CommitCookie = 0;
        return true;
    }

    if (!IsReadResponse(ev) || IsEmptyReadResponse(ev)) {
        return true;
    }

    auto& readResult = *ev->Get()->Response->MutablePartitionResponse()->MutableCmdReadResult();

    if (MaybeRequestBatchKeys(readResult)) {
        return true;
    }

    return ProcessReadResult(readResult);
}

bool TPartitionCompaction::TCompactState::MaybeRequestBatchKeys(NKikimrClient::TCmdReadResult& readResult) {
    if (BatchKeysRequestInflight || PendingReadResult) {
        return true;
    }

    TVector<NKikimrClient::TCmdReadResult::TResult> results;
    for (ui32 i = 0; i < readResult.ResultSize(); ++i) {
        const auto& result = readResult.GetResult(i);
        if (result.GetIsBatch()) {
            results.push_back(result);
        }
    }

    if (results.empty()) {
        return false;
    }

    PendingReadResult.ConstructInPlace(std::move(readResult));
    BatchKeysRequestInflight = true;
    PartitionActor->Send(PartitionActor->BatchProcessorActor, new NBatching::TEvProcessBatchKeys(NBatching::TBatchKeysProcessingContext{
        .PartitionId = PartitionActor->Partition.InternalPartitionId,
        .ResponseActor = PartitionActor->SelfId(),
        .Results = std::move(results),
    }));
    return true;
}

bool TPartitionCompaction::TCompactState::ProcessResponse(NBatching::TEvProcessBatchKeysResult::TPtr& ev) {
    YDB_LOG_ENSURE(BatchKeysRequestInflight);
    YDB_LOG_ENSURE(PendingReadResult);

    BatchKeysRequestInflight = false;
    PendingBatchOffsetKeys = std::move(ev->Get()->OffsetToKey);

    auto readResult = std::move(PendingReadResult.GetRef());
    PendingReadResult = Nothing();
    const bool result = ProcessReadResult(readResult);
    PendingBatchOffsetKeys.clear();
    return result;
}

bool TPartitionCompaction::TCompactState::ProcessReadResult(NKikimrClient::TCmdReadResult& readResult) {
    ui64 lastExpectedOffset = (KeysIter + 1 == DataKeysBody.end())
                               ? FirstHeadOffset
                               : (KeysIter + 1)->Key.GetOffset();
    ui64 lastExpectedPartNo = (KeysIter + 1 == DataKeysBody.end())
                              ? FirstHeadPartNo
                              : (KeysIter + 1)->Key.GetPartNo();

    //Shows if current blob has truncated message in the end; If it hass, we cannot deside either to save or drop the last message
    //So we keep both it's batch and separetely it's parts
    bool isTruncatedBlob = lastExpectedPartNo > 0 && lastExpectedOffset < MaxOffset;
    bool isMiddlePartOfMessage = (lastExpectedOffset == readResult.GetResult(0).GetOffset()
                                 && readResult.GetResult(0).GetPartNo() > 0);

    ui32 offsetSpan = 0;
    ui16 internalPartsCount = 0;
    TMaybe<TBatch> currentBatch;
    TVector<TClientBlob> currentMessageBlobs;
    bool hasNonZeroParts = false;
    LOG_D(
        "Compaction for topic process read result in CompState starting isTruncatedBlob",
        {"clientSideName", PartitionActor->TopicConverter->GetClientsideName()},
            {"from", readResult.GetResult(0).GetOffset()},
            {"readResultResult0PartNo", readResult.GetResult(0).GetPartNo()},
            {"isTruncatedBlob", isTruncatedBlob}
    );
    for (ui32 i = 0; i < readResult.ResultSize(); ++i) {
        auto& res = *readResult.MutableResult(i);
        if (res.GetOffset() == lastExpectedOffset && res.GetPartNo() == lastExpectedPartNo) {
            break;
        }
        if (!res.HasTotalParts() || res.GetTotalParts() == res.GetPartNo() + 1) {
            offsetSpan += GetLogicalMessageCount(res);
        } else {
            ++internalPartsCount;
        }
        if (!currentBatch) {
            currentBatch.ConstructInPlace(res.GetOffset(), res.GetPartNo());
        }
        auto tmpData = res.GetData();
        TClientBlob blob(std::move(*res.MutableSourceId()), res.GetSeqNo(), std::move(tmpData),
                         Nothing(),
                         TInstant::MilliSeconds(res.GetWriteTimestampMS()), TInstant::MilliSeconds(res.GetCreateTimestampMS()),
                         res.GetUncompressedSize(), std::move(*res.MutablePartitionKey()), std::move(*res.MutableExplicitHash()),
                         res.GetLogicalMessageCount(), res.GetIsBatch());

        if (res.HasTotalParts()) {
            blob.PartData = TPartData{static_cast<ui16>(res.GetPartNo()), static_cast<ui16>(res.GetTotalParts()), res.GetTotalSize()};
        }
        if (SkipOffset && res.GetOffset() == SkipOffset) { // skip parts of zeroed message
            ClearBlob(blob);
            currentBatch->AddBlob(std::move(blob));
            continue;
        }
        if (res.GetData().empty() || res.GetOffset() < PartitionActor->CompactionBlobEncoder.StartOffset) {
            SkipOffset = res.GetOffset();
            ClearBlob(blob);
            currentBatch->AddBlob(std::move(blob));
            continue;
        }

        hasNonZeroParts = true;

        if ((LastProcessedOffset.Defined() && res.GetOffset() <= *LastProcessedOffset)
            // These are parts of last message that we don't wan't to process
            || (CurrentMessage.Defined() && res.GetOffset() == CurrentMessage->GetOffset() && res.GetPartNo() <= CurrentMessage->GetPartNo())
            // We reached max offset and don't want to process more messages, but still need to add them to batch
            || res.GetOffset() >= MaxOffset
        ) {
            // This is either first parts of blob we processed before or parts of last message that we don't wan't to process,
            // so just add these to batch instantly.
            currentBatch->AddBlob(std::move(blob));
            continue;
        }

        bool haveTruncatedMessage = CurrentMessage.Defined() && CurrentMessage->GetTotalParts() > CurrentMessage->GetPartNo() + 1;
        bool isNewMsg = !res.HasPartNo() || res.GetPartNo() == 0;
        if (haveTruncatedMessage && isNewMsg) {
            // Probably previous message was deleted (do we really expect this to happen though?)
            // Drop it anyway.
            YDB_LOG_ENSURE(false,
                {"reason", "truncated message before new message"},
                {"tabletId", PartitionActor->TabletId},
                {"partitionId", PartitionActor->Partition},
                {"topic", PartitionActor->TopicName()},
                {"offset", res.GetOffset()},
                {"seqNo", res.GetSeqNo()});
            CurrentMessage = Nothing();
        }
        YDB_LOG_ENSURE(res.GetData().size() != 0);

        bool isLastPart = !res.HasTotalParts()
                          || res.GetTotalParts() == res.GetPartNo() + 1;


        if (isNewMsg) {
            CurrentMessage.ConstructInPlace().CopyFrom(res);
        } else { //glue to last res
            YDB_LOG_ENSURE(CurrentMessage.Defined());
            if (CurrentMessage->GetSeqNo() != res.GetSeqNo()
                || CurrentMessage->GetPartNo() + 1 != res.GetPartNo()
            ) {
                LOG_C(
                    "Partition compaction: Handle TEvRead last read pos readed now",
                    {"seqNoPartNo", CurrentMessage->GetSeqNo()},
                                    {"currentMessagePartNo",
                    CurrentMessage->GetPartNo()},
                                    {"seqNo", res.GetSeqNo()},
                                    {"partNo", res.GetPartNo()}
                );
            }
            YDB_LOG_ENSURE(CurrentMessage->GetSeqNo() == res.GetSeqNo());
            (*CurrentMessage->MutableData()) += res.GetData();
            CurrentMessage->SetPartNo(res.GetPartNo());
            CurrentMessage->SetUncompressedSize(CurrentMessage->GetUncompressedSize() + res.GetUncompressedSize());
            CurrentMessage->SetLogicalMessageCount(res.GetLogicalMessageCount());
            CurrentMessage->SetIsBatch(res.GetIsBatch());

        }

        CurrentMessage->SetPartitionKey(blob.PartitionKey);
        CurrentMessage->SetSourceId(blob.SourceId);
        CurrentMessage->SetExplicitHash(blob.ExplicitHashKey);

        currentMessageBlobs.push_back(std::move(blob));

        if (isLastPart) {
            LastProcessedOffset = res.GetOffset();
            YDB_LOG_ENSURE(!CurrentMessage->HasTotalSize() || (ui32)CurrentMessage->GetTotalSize() == CurrentMessage->GetData().size());
            auto offset = CurrentMessage->GetOffset();
            bool keepMessage = false;
            if (CurrentMessage->GetIsBatch()) {
                const ui64 endOffset = offset + GetLogicalMessageCount(*CurrentMessage);
                bool hasKeys = false;
                for (const auto& [keyOffset, key] : PendingBatchOffsetKeys) {
                    if (keyOffset < offset || keyOffset >= endOffset) {
                        continue;
                    }
                    hasKeys = true;
                    auto iter = TopicData.find(key);
                    if (iter.IsEnd() || iter->second == keyOffset) {
                        keepMessage = true;
                        break;
                    }
                }
                keepMessage = keepMessage || !hasKeys;
            } else {
                auto proto(GetDeserializedData(CurrentMessage->GetData()));
                if (proto.GetChunkType() != NKikimrPQClient::TDataChunk::REGULAR) {
                    CurrentMessage = Nothing();
                    YDB_LOG_ENSURE(false,
                        {"reason", "unexpected chunk type"},
                        {"chunkType", static_cast<int>(proto.GetChunkType())},
                        {"tabletId", PartitionActor->TabletId},
                        {"partitionId", PartitionActor->Partition},
                        {"topic", PartitionActor->TopicName()});
                    continue; //no such chunks must be on prod - ?
                }
                TString key;
                for (const auto& kv : proto.GetMessageMeta()) {
                    if (kv.key() == "__key") {
                        key = kv.value();
                        break;
                    }
                }
                auto iter = TopicData.find(key);
                keepMessage = (iter.IsEnd() || iter->second == offset);
            }

            LOG_D(
                "Compaction for topic LastPart processed read result in CompState starting res.GetOffset() isTruncatedBlob hasNonZeroParts keepMessage LastBatch",
                {"clientSideName", PartitionActor->TopicConverter->GetClientsideName()},
                            {"from", readResult.GetResult(0).GetOffset()},
                            {"readResultResult0PartNo", readResult.GetResult(0).GetPartNo()},
                            {"offset", res.GetOffset()},
                            {"isTruncatedBlob", isTruncatedBlob},
                            {"hasNonZeroParts", hasNonZeroParts},
                            {"keepMessage", keepMessage},
                            {"lastBatch", !!LastBatch}
            );


            if (LastBatch) {
                if (!keepMessage) {
                    for (auto& blob: CurrMsgPartsFromLastBatch) {
                        ClearBlob(blob);
                    }
                }
                SaveLastBatch();
            }

            if (!keepMessage) {
                for (auto& key : CurrMsgMiddleBlobKeys) {
                    AddDeleteRange(key);
                }
                for (auto& blob: currentMessageBlobs) {
                    ClearBlob(blob);
                }
            }
            Counters->CompactedCount += static_cast<ui32>(keepMessage);
            CurrMsgMiddleBlobKeys.clear();
            for (auto& blob: currentMessageBlobs) {
                currentBatch->AddBlob(std::move(blob));
            }
            currentMessageBlobs.clear();
            CurrentMessage = Nothing();
        }
    }

    LOG_D(
        "Compaction for topic processed read result in CompState starting isTruncatedBlob hasNonZeroParts isMiddlePartOfMessage",
        {"clientSideName", PartitionActor->TopicConverter->GetClientsideName()},
            {"from", readResult.GetResult(0).GetOffset()},
            {"readResultResult0PartNo", readResult.GetResult(0).GetPartNo()},
            {"isTruncatedBlob", isTruncatedBlob},
            {"hasNonZeroParts", hasNonZeroParts},
            {"isMiddlePartOfMessage", isMiddlePartOfMessage}
    );

    YDB_LOG_ENSURE(KeysIter->Key.GetInternalPartsCount() == internalPartsCount,
        {"keyInternalParts", KeysIter->Key.GetInternalPartsCount()},
        {"internalPartsCount", internalPartsCount},
        {"key", KeysIter->Key},
        {"tabletId", PartitionActor->TabletId},
        {"partitionId", PartitionActor->Partition});
    YDB_LOG_ENSURE(KeysIter->Key.GetCount() == offsetSpan,
        {"keyCount", KeysIter->Key.GetCount()},
        {"offsetSpan", offsetSpan},
        {"key", KeysIter->Key.ToString()},
        {"tabletId", PartitionActor->TabletId},
        {"partitionId", PartitionActor->Partition});
    if (!hasNonZeroParts) {
        EmptyBlobs.emplace(isTruncatedBlob ? lastExpectedOffset : lastExpectedOffset - 1, KeysIter->Key);
    }

    if (isMiddlePartOfMessage) {
        CurrMsgMiddleBlobKeys.emplace_back(KeysIter->Key);
        KeysIter++;
        return true;
    }
    if (isTruncatedBlob && hasNonZeroParts) {
        CurrMsgPartsFromLastBatch = std::move(currentMessageBlobs);
        LastBatchKey = KeysIter->Key;
        LastBatch = std::move(currentBatch);
        if (BlobsToWriteInRequest >= 3) {
            // Current message is not complete yet. But we cannot read another blob as KV WriteRequest may become too large.
            // Drop parts of last message as they are and keep Keys Iterator on same position - we will continue
            // from the same blob on next iteration.
            // Also keep current offset - so we know we ignore all parts of already processed messages on next iteration.
            SaveLastBatch();
            return true;
        }
    } else if (hasNonZeroParts) {
        AddCmdWrite(KeysIter->Key, currentBatch.GetRef());
        currentBatch = Nothing();
    }

    KeysIter++; //Blob processed, go on.
    return true;
}

void TPartitionCompaction::TCompactState::AddDeleteRange(const TKey& key) {
    // Currently unused;
    //DroppedKeys.push_back(key);
    if (!Request) {
        Request = MakeHolder<TEvKeyValue::TEvRequest>();
    }
    LOG_D(
        "Compaction for topic add CmdDeleteRange for key",
        {"clientSideName", PartitionActor->TopicConverter->GetClientsideName()},
            {"key", key}
    );

    auto* cmd = Request->Record.AddCmdDeleteRange();
    auto* range = cmd->MutableRange();

    range->SetFrom(key.data(), key.size());
    range->SetIncludeFrom(true);
    range->SetTo(key.data(), key.size());
    range->SetIncludeTo(true);
    DeletedKeys.emplace(key);
}

void TPartitionCompaction::TCompactState::RunKvRequest() {
    // TODO verify that the last message is full
    CurrentMessage.Clear();
    YDB_LOG_ENSURE(Request);
    YDB_LOG_ENSURE(!PartitionActor->CompacterKvRequestInflight);

    for (const auto&[offset, key] : EmptyBlobs) {
        AddDeleteRange(key);
    }
    Request->Record.SetCookie(static_cast<ui64>(TPartition::ERequestCookie::CompactificationWrite));
    EmptyBlobs.clear();

    PartitionActor->SendCompacterWriteRequest(std::move(Request));
    BlobsToWriteInRequest = 0;
}


bool TPartitionCompaction::TCompactState::ProcessKVResponse(TEvKeyValue::TEvResponse::TPtr& ev) {
    YDB_LOG_ENSURE(!PartitionActor->CompacterKvRequestInflight);
    RequestBytes = 0;
    auto& response = ev->Get()->Record;
    if (response.GetStatus() != NMsgBusProxy::MSTATUS_OK) {
        LOG_C("Partition compaction state: Got not OK KV response");
        return false;
    }
    if (response.DeleteRangeResultSize()) {
        for (ui32 i = 0; i < response.DeleteRangeResultSize(); ++i) {
            if (response.GetDeleteRangeResult(i).GetStatus() != NKikimrProto::OK) {
                LOG_C("Partition compaction state: Got not OK DeleteRange response");
                return false;
            }
        }
    }

    if (response.WriteResultSize()) {
        for (ui32 i = 0; i < response.WriteResultSize(); ++i) {
            if (response.GetWriteResult(i).GetStatus() != NKikimrProto::OK) {
                LOG_C("Partition compaction state: Got not OK Write response");
                return false;
            }
        }
    }

    UpdateDataKeysBody();
    return true;
}

void TPartitionCompaction::TCompactState::SendCommit(ui64 cookie) {
    CommitCookie = cookie;
    auto ev = MakeHolder<TEvPQ::TEvSetClientInfo>(CommitCookie, CLIENTID_COMPACTION_CONSUMER, MaxOffset, TString{}, 0, 0, 0, TActorId{});
    ev->IsInternal = true;
    LOG_D(
        "Compaction for topic commit",
        {"clientSideName", PartitionActor->TopicConverter->GetClientsideName()},
            {"offset", MaxOffset}
    );
    PartitionActor->CompacterPartitionRequestInflight = true;
    PartitionActor->Send(PartitionActor->SelfId(), ev.Release());
}

void TPartitionCompaction::TCompactState::UpdateDataKeysBody() {
    YDB_LOG_ENSURE(UpdatedKeys || DeletedKeys);

    auto itUpdated = UpdatedKeys.begin();
    auto itDeleted = DeletedKeys.begin();

    std::deque<TDataKey> oldDataKeys = std::move(PartitionActor->CompactionBlobEncoder.DataKeysBody);
    PartitionActor->CompactionBlobEncoder.DataKeysBody.clear();
    auto itExisting = oldDataKeys.begin();

    ui64 currCumulSize = 0;
    ui64 zeroedKeys = 0;
    ui64 sizeDiff = 0;

    Counters->CompactedSize = 0;
    Counters->UncompactedSize = 0;
    auto addCurrentKey = [&]() {
        itExisting->CumulativeSize = currCumulSize;
        currCumulSize += itExisting->Size;
        if (itExisting->Key.GetOffset() <= LastProcessedOffset.GetOrElse(0)) {
            Counters->CompactedSize += itExisting->Size;
        } else {
            Counters->UncompactedSize += itExisting->Size;
        }
        PartitionActor->CompactionBlobEncoder.DataKeysBody.emplace_back(std::move(*itExisting));
        Counters->CompactedSize = currCumulSize;
    };

    while (itExisting != oldDataKeys.end()) {
        if (itDeleted != DeletedKeys.end() && itExisting->Key == *itDeleted) {
            ++zeroedKeys;
            sizeDiff += itExisting->Size;
            itDeleted++;
        } else if (itUpdated != UpdatedKeys.end() && itUpdated->first == itExisting->Key) {
            sizeDiff += itExisting->Size - itUpdated->second;
            itExisting->Size = itUpdated->second;
            addCurrentKey();
            itUpdated++;
        } else {
            YDB_LOG_ENSURE(itUpdated == UpdatedKeys.end() || itUpdated->first.GetOffset() > itExisting->Key.GetOffset()
                || itUpdated->first.GetOffset() == itExisting->Key.GetOffset() && itUpdated->first.GetPartNo() > itExisting->Key.GetPartNo(),
                {"offsetL", itUpdated->first.GetOffset()},
                {"offsetR", itExisting->Key.GetOffset()},
                {"partNoL", itUpdated->first.GetPartNo()},
                {"partNoR", itExisting->Key.GetPartNo()});
            YDB_LOG_ENSURE(itDeleted == DeletedKeys.end() || itDeleted->GetOffset() > itExisting->Key.GetOffset()
                || itDeleted->GetOffset() == itExisting->Key.GetOffset() && itDeleted->GetPartNo() > itExisting->Key.GetPartNo(),
                {"offsetL", itDeleted->GetOffset()},
                {"offsetR", itExisting->Key.GetOffset()},
                {"partNoL", itDeleted->GetPartNo()},
                {"partNoR", itExisting->Key.GetPartNo()});
            addCurrentKey();
        }
        itExisting++;
    }

    YDB_LOG_ENSURE(PartitionActor->CompactionBlobEncoder.DataKeysBody.size() == oldDataKeys.size() - zeroedKeys,
        {"dataKeysBodySize", PartitionActor->CompactionBlobEncoder.DataKeysBody.size()},
        {"oldDataKeysSize", oldDataKeys.size()},
        {"zeroedKeys", zeroedKeys},
        {"tabletId", PartitionActor->TabletId},
        {"partitionId", PartitionActor->Partition});
    YDB_LOG_ENSURE(currCumulSize == PartitionActor->CompactionBlobEncoder.BodySize - sizeDiff,
        {"currCumulSize", currCumulSize},
        {"bodySize", PartitionActor->CompactionBlobEncoder.BodySize},
        {"sizeDiff", sizeDiff},
        {"tabletId", PartitionActor->TabletId},
        {"partitionId", PartitionActor->Partition});
    PartitionActor->CompactionBlobEncoder.BodySize = currCumulSize;
    if (PartitionActor->IsTopicRetentionDeleteLastBlobEnabled()) {
        if (PartitionActor->CompactionBlobEncoder.DataKeysBody.empty()) {
            const ui64 startOffset = FirstHeadOffset + (FirstHeadPartNo > 0 ? 1 : 0);
            PartitionActor->CompactionBlobEncoder.StartOffset = startOffset;
            PartitionActor->CompactionBlobEncoder.EndOffset = startOffset;
            PartitionActor->CompactionBlobEncoder.Head.Offset = startOffset;
            PartitionActor->CompactionBlobEncoder.Head.PartNo = 0;
        } else {
            PartitionActor->CompactionBlobEncoder.StartOffset = Max(
                            PartitionActor->CompactionBlobEncoder.StartOffset,
                            PartitionActor->CompactionBlobEncoder.DataKeysBody.front().Key.GetOffset()
                                + (ui32)(PartitionActor->CompactionBlobEncoder.DataKeysBody.front().Key.GetPartNo() > 0));
        }
    } else {
        PartitionActor->CompactionBlobEncoder.StartOffset = Max(
                        PartitionActor->CompactionBlobEncoder.StartOffset,
                        PartitionActor->CompactionBlobEncoder.DataKeysBody.front().Key.GetOffset()
                            + (ui32)(PartitionActor->CompactionBlobEncoder.DataKeysBody.front().Key.GetPartNo() > 0));
    }

    UpdatedKeys.clear();
    DeletedKeys.clear();

    Counters->UncompactedCount = MaxOffset - LastProcessedOffset.GetOrElse(0);
}

} // namespace NKikimr::NPQ
