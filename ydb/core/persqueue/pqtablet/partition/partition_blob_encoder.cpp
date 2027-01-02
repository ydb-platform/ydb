#include "partition_blob_encoder.h"
#include "partition_util.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/persqueue/pqtablet/common/constants.h>
#include <ydb/core/persqueue/public/config.h>
#include <ydb/library/actors/core/log.h>

namespace NKikimr::NPQ {

TPartitionBlobEncoder::TPartitionBlobEncoder(const TPartitionId& partition, bool fastWrite)
    : StartOffset(0)
    , EndOffset(0)
    , PartitionedBlob(partition, 0, "", 0, 0, 0, Head, NewHead, true, false, 8_MB)
    , NewHeadKey{TKey{}, 0, TInstant::Zero(), 0}
    , BodySize(0)
    , MaxWriteResponsesSize(0)
    , ForFastWrite(fastWrite)
{
}

void TPartitionBlobEncoder::CheckHeadConsistency(const TVector<ui32>& compactLevelBorder,
                                                 const ui32 totalLevels,
                                                 const ui32 totalMaxCount) const
{
    ui32 p = 0;
    for (ui32 j = 0; j < DataKeysHead.size(); ++j) {
        ui32 s = 0;
        for (ui32 k = 0; k < DataKeysHead[j].KeysCount(); ++k) {
            YDB_LOG_ENSURE(p < HeadKeys.size());
            YDB_LOG_ENSURE(DataKeysHead[j].GetKey(k) == HeadKeys[p].Key,
                {"j", j},
                {"k", k},
                {"p", p},
                {"l", DataKeysHead[j].GetKey(k)},
                {"r", HeadKeys[p].Key});
            YDB_LOG_ENSURE(DataKeysHead[j].GetSize(k) == HeadKeys[p].Size);
            s += DataKeysHead[j].GetSize(k);
            YDB_LOG_ENSURE(j + 1 == totalLevels || DataKeysHead[j].GetSize(k) >= compactLevelBorder[j + 1]);
            ++p;
        }
        YDB_LOG_ENSURE(s < DataKeysHead[j].Border());
    }
    YDB_LOG_ENSURE(DataKeysBody.empty() ||
                   Head.Offset >= DataKeysBody.back().Key.GetOffset() + DataKeysBody.back().Key.GetCount(),
        {"dataKeysBodySize", DataKeysBody.size()},
        {"lastKey", DataKeysBody.back().Key},
        {"headOffset", Head.Offset});
    YDB_LOG_ENSURE(p == HeadKeys.size());
    if (!HeadKeys.empty()) {
        YDB_LOG_ENSURE(HeadKeys.size() <= totalMaxCount);
        YDB_LOG_ENSURE(HeadKeys.front().Key.GetOffset() == Head.Offset);
        YDB_LOG_ENSURE(HeadKeys.front().Key.GetPartNo() == Head.PartNo);
        for (p = 1; p < HeadKeys.size(); ++p) {
            YDB_LOG_ENSURE(HeadKeys[p].Key.GetOffset() == HeadKeys[p-1].Key.GetOffset() + HeadKeys[p-1].Key.GetCount());
            YDB_LOG_ENSURE(HeadKeys[p].Key.ToString() > HeadKeys[p-1].Key.ToString());
        }
    }
}

ui64 TPartitionBlobEncoder::GetSize() const
{
    return BodySize + Head.PackedSize;
}

ui64 TPartitionBlobEncoder::GetMemoryUsage() const
{
    // The serialized key is stored twice: in the buffer of TDataKey::Key and in the token.
    static constexpr ui64 dataKeyBytes = sizeof(TDataKey) + sizeof(TBlobKeyToken)
        + 2 * (TKey::KeySizeWithOffsetDelta() + STRING_HEAP_OVERHEAD_BYTES);

    return static_cast<ui64>(Head.PackedSize) + NewHead.PackedSize
        + (DataKeysBody.size() + HeadKeys.size()) * dataKeyBytes;
}

ui64 TPartitionBlobEncoder::GetBodySizeBefore(TInstant expirationTimestamp) const
{
    ui64 size = 0;
    for (size_t i = 1; i < DataKeysBody.size() && DataKeysBody[i].Timestamp < expirationTimestamp; ++i) {
        size += DataKeysBody[i].Size;
    }
    return size;
}

bool TPartitionBlobEncoder::IsKeyGreaterThan(const TKey& key, ui64 offset, ui32 partNo) const {
    return offset < key.GetOffset() || (offset == key.GetOffset() && partNo < key.GetPartNo());
}

TVector<TRequestedBlob> TPartitionBlobEncoder::GetBlobsFromBody(const ui64 startOffset,
                                                                const ui16 partNo,
                                                                const ui32 maxCount,
                                                                const ui32 maxSize,
                                                                ui32& count,
                                                                ui32& size,
                                                                ui64 lastOffset,
                                                                TBlobKeyTokens* blobKeyTokens) const
{
    TVector<TRequestedBlob> blobs;
    if (!DataKeysBody.empty() && PositionInBody(startOffset, partNo)) { //will read smth from body
        auto it = std::upper_bound(DataKeysBody.begin(), DataKeysBody.end(), std::make_pair(startOffset, partNo),
            [this](const std::pair<ui64, ui16>& offsetAndPartNo, const TDataKey& p) { return IsKeyGreaterThan(p.Key, offsetAndPartNo.first, offsetAndPartNo.second); });
        if (it == DataKeysBody.begin()) { //could be true if data is deleted or gaps are created
            return blobs;
        }
        YDB_LOG_ENSURE(it != DataKeysBody.begin()); //always greater, startoffset can't be less that StartOffset
        YDB_LOG_ENSURE(it == DataKeysBody.end() || it->Key.GetOffset() > startOffset || it->Key.GetOffset() == startOffset && it->Key.GetPartNo() > partNo);
        --it;

        while (
            (it != DataKeysBody.begin()) &&
            (it->Key.GetPartNo() > partNo) &&
            ((std::prev(it)->Key.HasOffsetDelta() && std::prev(it)->Key.GetOffset() + *(std::prev(it)->Key.GetOffsetDelta()) > startOffset))
        ) {
            --it;
        }

        YDB_LOG_ENSURE(it->Key.GetOffset() < startOffset || (it->Key.GetOffset() == startOffset && it->Key.GetPartNo() <= partNo));
        ui32 cnt = 0;
        ui32 sz = 0;
        if (startOffset > it->Key.GetOffset() + it->Key.GetCount()) { //there is a gap or startOffset is inside the batch
            if (!it->Key.HasOffsetDelta() || startOffset >= it->Key.GetOffset() + *it->Key.GetOffsetDelta()) {
                ++it;
            }
            if (it != DataKeysBody.end()) {
                cnt = it->Key.GetCount();
                sz = it->Size;
            }
        } else {
            YDB_LOG_ENSURE(it->Key.GetCount() >= (startOffset - it->Key.GetOffset()));
            cnt = it->Key.GetCount() - (startOffset - it->Key.GetOffset()); //don't count all elements from first blob
            sz = (cnt == it->Key.GetCount() ? it->Size : 0); //not readed client blobs can be of ~8Mb, so don't count this size at all
        }
        while (it != DataKeysBody.end()
               && (size < maxSize && count < maxCount || count == 0) //count== 0 grants that blob with offset from ReadFromTimestamp will be readed
               && (lastOffset == 0 || it->Key.GetOffset() < lastOffset)
        ) {
            size += sz;
            count += cnt;
            TRequestedBlob reqBlob(it->Key.GetOffset(), it->Key.GetPartNo(), it->Key.GetCount(),
                                   it->Key.GetInternalPartsCount(), it->Size, TString(), it->Key, it->Timestamp.Seconds());
            blobs.push_back(reqBlob);

            blobKeyTokens->Append(it->BlobKeyToken);

            ++it;
            if (it == DataKeysBody.end())
                break;
            sz = it->Size;
            cnt = it->Key.GetCount();
        }
    }
    return blobs;
}

TVector<TClientBlob> TPartitionBlobEncoder::GetBlobsFromHead(const ui64 startOffset,
                                                             const ui16 partNo,
                                                             const ui32 maxCount,
                                                             const ui32 maxSize,
                                                             const ui64 readTimestampMs,
                                                             ui32& count,
                                                             ui32& size,
                                                             ui64& insideHeadOffset,
                                                             ui64 lastOffset) const
{
    TVector<TClientBlob> res;
    std::optional<ui64> firstAddedBlobOffset{};
    ui32 pos = 0;
    if (!Head.GetBatches().empty() && PositionInHead(startOffset, partNo)) {
        pos = Head.FindPos(startOffset, partNo);
        YDB_LOG_ENSURE(pos != Max<ui32>());
    }
    ui32 lastBlobSize = 0;
    for (; pos < Head.GetBatches().size(); ++pos) {
        TVector<TClientBlob> blobs;
        Head.GetBatch(pos).UnpackTo(&blobs);
        ui32 i = 0;
        ui64 offset = Head.GetBatch(pos).GetOffset();
        ui16 pno = Head.GetBatch(pos).GetPartNo();
        for (; i < blobs.size(); ++i) {

            ui64 curOffset = offset;

            YDB_LOG_ENSURE(pno == blobs[i].GetPartNo());
            // For a client batch covering [100, 105), a read at (103, 1)
            // must skip part 0 even though the batch starts at 100, not 103.
            // Do not apply this part filter to later messages (offset > startOffset).
            bool skip = (offset + blobs[i].LogicalMessageCount <= startOffset)
                || (offset <= startOffset && blobs[i].GetPartNo() < partNo);

            if (0 < lastOffset && lastOffset <= offset) {
                break;
            }
            if (blobs[i].IsLastPart()) {
                offset += blobs[i].LogicalMessageCount;
                pno = 0;
            } else {
                ++pno;
            }

            if (skip) continue;

            if (blobs[i].IsLastPart()) {
                const bool messageSkippingBehaviourEnabledInConfig = PreciseReadFromTimestampBehaviourEnabled(*AppData());
                bool messageSkippingBehaviour = messageSkippingBehaviourEnabledInConfig
                    && readTimestampMs > blobs[i].WriteTimestamp.MilliSeconds();
                ++count;
                if (messageSkippingBehaviour) { //do not count in limits; message will be skippend in proxy
                    --count;
                    size -= lastBlobSize;
                }
                lastBlobSize = 0;

                if (count > maxCount) {// blob is counted already
                    break;
                }
                if (size > maxSize) {
                    break;
                }
            }
            size += blobs[i].GetSerializedSize();
            lastBlobSize += blobs[i].GetSerializedSize();
            res.push_back(blobs[i]);

            if (!firstAddedBlobOffset)
                firstAddedBlobOffset = curOffset;

        }
        if (i < blobs.size()) // already got limit
            break;
    }
    insideHeadOffset = firstAddedBlobOffset.value_or(insideHeadOffset);
    return res;
}

ui64 TPartitionBlobEncoder::GetHeadGapSize() const
{
    return DataKeysBody.empty() ? 0 : (Head.Offset - (DataKeysBody.back().Key.GetOffset() + DataKeysBody.back().Key.GetCount()));
}

ui64 TPartitionBlobEncoder::GetSizeLag(i64 offset) const
{
    ui64 sizeLag = 0;
    bool offsetInBody = false;

    if (!DataKeysBody.empty()) {
        const auto& lastInBody = DataKeysBody.back();
        const i64 offsetAfterBody = lastInBody.Key.GetOffset() + lastInBody.Key.GetCount();

        if (offset < offsetAfterBody) {
            offsetInBody = true;
        } else if ((offset == offsetAfterBody) && !HeadKeys.empty()) {
            const auto& firstInHead = HeadKeys.front();
            if (((i64)firstInHead.Key.GetOffset() == offset) && (firstInHead.Key.GetPartNo() > 0)) {
                offsetInBody = true;
            }
        }
    }

    if (offsetInBody) {
        auto it = std::upper_bound(DataKeysBody.begin(), DataKeysBody.end(), std::make_pair(offset, 0),
                [](const std::pair<ui64, ui16>& offsetAndPartNo, const TDataKey& p) { return offsetAndPartNo.first < p.Key.GetOffset() || offsetAndPartNo.first == p.Key.GetOffset() && offsetAndPartNo.second < p.Key.GetPartNo();});
        if (it != DataKeysBody.begin())
            --it; //point to blob with this offset
        YDB_LOG_ENSURE(it != DataKeysBody.end());
        sizeLag = DataKeysBody.back().CumulativeSize + DataKeysBody.back().Size - it->CumulativeSize;
        YDB_LOG_ENSURE(BodySize == DataKeysBody.back().CumulativeSize + DataKeysBody.back().Size - DataKeysBody.front().CumulativeSize,
            {"bodySize", BodySize},
            {"dataKeysBodyBackCumulativeSize", DataKeysBody.back().CumulativeSize},
            {"dataKeysBodyBackSize", DataKeysBody.back().Size},
            {"dataKeysBodyFrontCumulativeSize", DataKeysBody.front().CumulativeSize});
    }

    if (HeadKeys.empty()) {
        return sizeLag;
    }

    bool nextBlobHasPartNo = false;
    for (int i = HeadKeys.size() - 1; i >= 0; --i) {
        const auto& b = HeadKeys[i];
        if ((i64)b.Key.GetOffset() >= offset) {
            sizeLag += b.Size;
        } else {
            // b.Key.GetOffset < offset
            const i64 offsetAfterBlob = b.Key.GetOffset() + b.Key.GetCount();
            if ((offsetAfterBlob > offset) || ((offsetAfterBlob == offset) && nextBlobHasPartNo)) {
                // offset где-то внутри блоба
                sizeLag += b.Size;
            }
            // мы идём от конца к началу. нет смысла проверять остальные блобы
            break;
        }
        nextBlobHasPartNo = b.Key.GetPartNo();
    }

    return sizeLag;
}

bool TPartitionBlobEncoder::PositionInBody(ui64 offset, ui32 partNo) const
{
    if (HeadKeys.empty()) {
        if (DataKeysBody.empty()) {
            return false;
        }

        const auto required = std::make_pair(offset, partNo);
        const auto& firstKey = DataKeysBody.front().Key;
        auto pos = std::make_pair(firstKey.GetOffset(), firstKey.GetPartNo());

        if (required < pos) {
            return false;
        }

        const auto& lastKey = DataKeysBody.back().Key;
        if (lastKey.HasOffsetDelta()) {
            pos = std::make_pair(lastKey.GetOffset() + *lastKey.GetOffsetDelta(), 0);
            return required < pos;
        }

        pos = std::make_pair(lastKey.GetOffset() + lastKey.GetCount(), 0);
        return required <= pos;
    }

    if (Head.PartNo > partNo && !DataKeysBody.empty()) {
        const auto& lastKey = DataKeysBody.back().Key;
        if (lastKey.HasOffsetDelta()) {
            return offset < lastKey.GetOffset() + *lastKey.GetOffsetDelta();
        }
    }

    return (offset < Head.Offset) || ((Head.Offset == offset) && (partNo < Head.PartNo));
}

bool TPartitionBlobEncoder::PositionInHead(ui64 offset, ui32 partNo) const
{
    if (HeadKeys.empty()) {
        return false;
    }

    return Head.Offset < offset || ((Head.Offset == offset) && (Head.PartNo <= partNo));
}

bool TPartitionBlobEncoder::IsEmpty() const
{
    return DataKeysBody.empty() && HeadKeys.empty();
}

const TDataKey* TPartitionBlobEncoder::GetLastKey() const
{
    const TDataKey* lastKey = nullptr;
    if (!HeadKeys.empty()) {
        lastKey = &HeadKeys.back();
    } else if (!DataKeysBody.empty()) {
        lastKey = &DataKeysBody.back();
    }
    return lastKey;
}

TString TPartitionBlobEncoder::SerializeForKey(const TKey& key, ui32 size,
                                               ui64 endOffset,
                                               TInstant& writeTimestamp) const
{
    TString valueD;
    valueD.reserve(size);

    ui32 pp = Head.FindPos(key.GetOffset(), key.GetPartNo());
    if (pp < Max<ui32>() && key.GetOffset() < endOffset) { //this batch trully contains this offset
        YDB_LOG_ENSURE(pp < Head.GetBatches().size());
        YDB_LOG_ENSURE(Head.GetBatch(pp).GetOffset() == key.GetOffset());
        YDB_LOG_ENSURE(Head.GetBatch(pp).GetPartNo() == key.GetPartNo());

        for (; pp < Head.GetBatches().size(); ++pp) { //TODO - merge small batches here
            YDB_LOG_ENSURE(Head.GetBatch(pp).Packed);
            const auto& b = Head.GetBatch(pp);
            b.SerializeTo(valueD);
            writeTimestamp = std::max(writeTimestamp, b.GetEndWriteTimestamp());
        }
    }

    for (const auto& b : NewHead.GetBatches()) {
        YDB_LOG_ENSURE(b.Packed,
            {"key", key});
        b.SerializeTo(valueD);
        writeTimestamp = std::max(writeTimestamp, b.GetEndWriteTimestamp());
    }

    YDB_LOG_ENSURE(size >= valueD.size());

    if (size > valueD.size() && key.HasSuffix()) { //change to real size if real packed size is smaller
        YDB_LOG_ENSURE(false,
            {"reason", "Can't be here right now, only after merging of small batches"},
            {"key", key},
            {"size", size},
            {"valueSize", valueD.size()});

        //for (auto it = DataKeysHead.rbegin(); it != DataKeysHead.rend(); ++it) {
        //    if (it->KeysCount() > 0 ) {
        //        auto res2 = it->PopBack();
        //        YDB_LOG_ENSURE(res2 == res);
        //        res2.second = valueD.size();

        //        DataKeysHead[TotalLevels - 1].AddKey(res2.first, res2.second);

        //        res2 = Compact(res2.first, res2.second, headCleared);

        //        YDB_LOG_ENSURE(res2.first == key);
        //        YDB_LOG_ENSURE(res2.second == valueD.size());
        //        res = res2;
        //        break;
        //    }
        //}
    }

    YDB_LOG_ENSURE(size == valueD.size() || key.HasSuffix());

    TClientBlob::CheckBlob(key, valueD);

    return valueD;
}

namespace {

TKey WithHeadOffsetDelta(TKey&& key, const THead& head) {
    if (CanWriteOffsetDeltaInKeys() && !head.GetBatches().empty()) {
        const ui64 offsetDelta = head.GetOffsetDelta();
        if (offsetDelta > 0) {
            key.SetOffsetDelta(offsetDelta);
        }
    }
    return std::move(key);
}

} // namespace

TKey TPartitionBlobEncoder::KeyForWrite(TKeyPrefix::EType type,
                                        const TPartitionId& partitionId,
                                        bool needCompaction) const
{
    YDB_LOG_ENSURE(!ForFastWrite);
    if (needCompaction) {
        return WithHeadOffsetDelta(
            TKey::ForBody(type, partitionId, NewHead.Offset, NewHead.PartNo, NewHead.GetCount(), NewHead.GetInternalPartsCount()),
            NewHead);
    }
    return WithHeadOffsetDelta(
        TKey::ForHead(type, partitionId, NewHead.Offset, NewHead.PartNo, NewHead.GetCount(), NewHead.GetInternalPartsCount()),
        NewHead);
}

TKey TPartitionBlobEncoder::KeyForFastWrite(TKeyPrefix::EType type, const TPartitionId& partitionId) const
{
    YDB_LOG_ENSURE(ForFastWrite);
    return WithHeadOffsetDelta(
        TKey::ForFastWrite(type, partitionId, NewHead.Offset, NewHead.PartNo, NewHead.GetCount(), NewHead.GetInternalPartsCount()),
        NewHead);
}

void TPartitionBlobEncoder::NewPartitionedBlob(const TPartitionId& partitionId,
                                               const ui64 offset,
                                               const TString& sourceId,
                                               const ui64 seqNo,
                                               const ui16 totalParts,
                                               const ui32 totalSize,
                                               bool headCleared,
                                               bool needCompactHead,
                                               const ui32 maxBlobSize,
                                               ui16 nextPartNo)
{
    PartitionedBlob = TPartitionedBlob(partitionId,
                                       offset,
                                       sourceId,
                                       seqNo,
                                       totalParts,
                                       totalSize,
                                       Head,
                                       NewHead,
                                       headCleared,
                                       needCompactHead,
                                       maxBlobSize,
                                       nextPartNo,
                                       ForFastWrite);
}

void TPartitionBlobEncoder::ClearPartitionedBlob(const TPartitionId& partitionId, ui32 maxBlobSize)
{
    PartitionedBlob = TPartitionedBlob(partitionId,
                                       0,
                                       "",
                                       0,
                                       0,
                                       0,
                                       Head,
                                       NewHead,
                                       true,
                                       false,
                                       maxBlobSize);
}

void TPartitionBlobEncoder::SyncHeadKeys()
{
    if (!CompactedKeys.empty()) {
        for (auto& k : HeadKeys) {
            ScheduleDelete(k);
        }

        HeadKeys.clear();
    }
}

void TPartitionBlobEncoder::SyncNewHeadKey()
{
    if (NewHeadKey.Size <= 0) {
        return;
    }

    auto isLess = [](const TKey& lhs, const TKey& rhs) {
        if (lhs.GetOffset() < rhs.GetOffset()) {
            return true;
        }
        if (lhs.GetOffset() == rhs.GetOffset()) {
            return lhs.GetPartNo() < rhs.GetPartNo();
        }
        return false;
    };

    while (!HeadKeys.empty() && !isLess(HeadKeys.back().Key, NewHeadKey.Key)) {
        // HeadKeys.back >= NewHeadKey
        ScheduleDelete(HeadKeys.back());
        HeadKeys.pop_back();
    }

    HeadKeys.push_back(std::move(NewHeadKey));

    NewHeadKey = TDataKey{TKey{}, 0, TInstant::Zero(), 0};
}

void TPartitionBlobEncoder::SyncDataKeysBody(TInstant now,
                                             TBlobKeyTokenCreator makeBlobKeyToken,
                                             ui64& startOffset,
                                             std::deque<std::pair<ui64, ui64>>& gapOffsets,
                                             ui64& gapSize)
{
    auto getNextOffset = [](const TKey& k) {
        return k.GetOffset() + k.GetCount();
    };
    auto getDataSize = [](const TDataKey& k) {
        return k.CumulativeSize + k.Size;
    };

    while (!CompactedKeys.empty()) {
        const auto& [key, blobSize] = CompactedKeys.front();
        //AFL_ENSURE(!key.HasSuffix(),
        //               "key=%s",
        //               key.ToString().data());

        BodySize += blobSize;

        ui64 lastOffset = DataKeysBody.empty() ? 0 : getNextOffset(DataKeysBody.back().Key);
        //if (!(lastOffset <= key.GetOffset())) {
        //    Dump();
        //}
        YDB_LOG_ENSURE(lastOffset <= key.GetOffset(),
            {"lastOffset", lastOffset},
            {"key", key});

        if (DataKeysBody.empty()) {
            startOffset = key.GetOffset() + (key.GetPartNo() > 0 ? 1 : 0);
        } else if (lastOffset < key.GetOffset()) {
            gapOffsets.emplace_back(lastOffset, key.GetOffset());
            gapSize += key.GetOffset() - lastOffset;
        }

        DataKeysBody.emplace_back(key,
                                  blobSize,
                                  now,
                                  DataKeysBody.empty() ? 0 : getDataSize(DataKeysBody.back()),
                                  makeBlobKeyToken(key.ToString()));

        CompactedKeys.pop_front();
    } // head cleared, all data moved to body
}

void TPartitionBlobEncoder::SyncHeadFromNewHead()
{
    Head.PackedSize = 0;
    Head.Offset = NewHead.Offset;
    Head.PartNo = NewHead.PartNo; //no partNo at this point
    Head.ClearBatches();
}

void TPartitionBlobEncoder::SyncHead(ui64& startOffset, ui64& endOffset)
{
    YDB_LOG_ENSURE(!ForFastWrite);
    //append Head with newHead
    while (!NewHead.GetBatches().empty()) {
        Head.AddBatch(NewHead.ExtractFirstBatch());
    }
    Head.PackedSize += NewHead.PackedSize;

    if (NewHead.PackedSize > 0) {
        Head.TrailingOffsetDelta = NewHead.TrailingOffsetDelta;
    }

    if (Head.PackedSize > 0 && DataKeysBody.empty()) {
        startOffset = Head.Offset + (Head.PartNo > 0 ? 1 : 0);
    }

    endOffset = Head.GetNextOffset();
}

void TPartitionBlobEncoder::SyncHeadFastWrite(ui64& startOffset, ui64& endOffset)
{
    YDB_LOG_ENSURE(ForFastWrite);
    YDB_LOG_ENSURE(Head.PackedSize == 0,
        {"headPackedSize", Head.PackedSize});

    // We calculate the initial offset if this is the first write operation.
    if (NewHead.PackedSize > 0 && DataKeysBody.empty()) {
        YDB_LOG_ENSURE(Head.Offset == NewHead.Offset);
        YDB_LOG_ENSURE(Head.PartNo == NewHead.PartNo);

        startOffset = NewHead.Offset + (NewHead.PartNo > 0 ? 1 : 0);
    }

    // In the FastWrite zone, everything is stored in the body. That's why we need to move the keys out of my head.
    for (auto& k : HeadKeys) {
        BodySize += k.Size;
        k.CumulativeSize = DataKeysBody.empty() ? 0 : (DataKeysBody.back().CumulativeSize + DataKeysBody.back().Size);
        DataKeysBody.push_back(std::move(k));
    }
    HeadKeys.clear();

    // Here is the Head.Packed Size != 0. Therefore, the keys must be in the body.
    YDB_LOG_ENSURE(!DataKeysBody.empty());

    endOffset = NewHead.GetNextOffset();

    // In the FastWrite zone, the head should be empty after the write operation.
    Head.Clear();
    Head.Offset = endOffset;

    // There's nothing in my head. Therefore, the packaging levels also need to be cleaned.
    for (ui32 i = 0; i < DataKeysHead.size(); ++i) {
        DataKeysHead[i].Clear();
    }
}

void TPartitionBlobEncoder::ResetNewHead(ui64 endOffset)
{
    NewHead.Clear();
    NewHead.Offset = endOffset;
}

bool TPartitionBlobEncoder::IsNothingWritten() const
{
    return CompactedKeys.empty() && (NewHead.PackedSize == 0);
}

bool TPartitionBlobEncoder::IsLastBatchPacked() const
{
    return NewHead.GetBatches().empty() || NewHead.GetLastBatch().Packed;
}

void TPartitionBlobEncoder::PackLastBatch()
{
    NewHead.MutableLastBatch().Pack();
    NewHead.PackedSize += NewHead.GetLastBatch().GetPackedSize(); //add real packed size for this blob

    NewHead.PackedSize -= GetMaxHeaderSize(); //instead of upper bound
    NewHead.PackedSize -= NewHead.GetLastBatch().GetUnpackedSize();
}

std::pair<TKey, ui32> TPartitionBlobEncoder::Compact(const TKey& key, bool headCleared)
{
    const ui32 size = NewHead.PackedSize;
    std::pair<TKey, ui32> res(key, size);
    ui32 x = headCleared ? 0 : Head.PackedSize;

    YDB_LOG_ENSURE(std::accumulate(DataKeysHead.begin(), DataKeysHead.end(), 0u, [](ui32 sum, const TKeyLevel& level){return sum + level.Sum();}) == NewHead.PackedSize + x);
    for (auto it = DataKeysHead.rbegin(); it != DataKeysHead.rend(); ++it) {
        auto jt = it; ++jt;
        if (it->NeedCompaction()) {
            res = it->Compact();
            // NewHead pushes OffsetDelta to the next key.
            // level 3: [key1] [key2] [key3] [NewHead key (with offset delta!)]
            // level 2: [key4]
            // level 1: [key5] [key6]
            // level 0: [key7] [key8]
            // ...
            // level 3: []
            // level 2: [key4] [key1 + key2 + key3 + NewHead key (with offset delta!)]
            // level 1: [key5] [key6]
            // level 0: [key7] [key8]
            // ...
            if (CanWriteOffsetDeltaInKeys()) {
                YDB_LOG_ENSURE(NewHead.GetOffsetDelta() > 0,
                    {"newHeadOffset", NewHead.Offset},
                    {"newHeadCount", NewHead.GetCount()},
                    {"newHeadTrailingOffsetDelta", NewHead.TrailingOffsetDelta});
                res.first.SetOffsetDelta(NewHead.Offset - res.first.GetOffset() + NewHead.GetOffsetDelta());
            }

            if (jt != DataKeysHead.rend()) {
                jt->AddKey(res.first, res.second);
            }
        } else {
            YDB_LOG_ENSURE(jt == DataKeysHead.rend() || !jt->NeedCompaction()); //compact must start from last level, not internal
        }
        YDB_LOG_ENSURE(!it->NeedCompaction());
    }
    YDB_LOG_ENSURE(res.second >= size);
    YDB_LOG_ENSURE(res.first.GetOffset() < key.GetOffset() || res.first.GetOffset() == key.GetOffset() && res.first.GetPartNo() <= key.GetPartNo());
    if (CanWriteOffsetDeltaInKeys()) {
        YDB_LOG_ENSURE(res.first.HasOffsetDelta(),
            {"key", res.first});
    }
    return res;
}

void TPartitionBlobEncoder::pop_front() {
    auto& key = DataKeysBody.front();
    ScheduleDelete(key);
    BodySize -= key.Size;
    DataKeysBody.pop_front();
}

void TPartitionBlobEncoder::PopFrontHeadKey() {
    YDB_LOG_ENSURE(!HeadKeys.empty());

    const TDataKey deletedKey = HeadKeys.front();
    ScheduleDelete(HeadKeys.front());
    HeadKeys.pop_front();

    for (auto& level : DataKeysHead) {
        if (level.KeysCount() > 0) {
            YDB_LOG_ENSURE(level.GetKey(0) == deletedKey.Key);
            level.PopFront();
            break;
        }
    }

    YDB_LOG_ENSURE(Head.PackedSize >= deletedKey.Size);
    Head.PackedSize -= deletedKey.Size;

    if (HeadKeys.empty()) {
        Head.Clear();
        return;
    }

    const auto& frontKey = HeadKeys.front().Key;
    Head.Offset = frontKey.GetOffset();
    Head.PartNo = frontKey.GetPartNo();

    while (!Head.GetBatches().empty()) {
        const auto& batch = Head.GetBatch(0);
        if (batch.GetOffset() > frontKey.GetOffset() ||
            (batch.GetOffset() == frontKey.GetOffset() && batch.GetPartNo() >= frontKey.GetPartNo())) {
            break;
        }
        Head.ExtractFirstBatch();
    }
}

void TPartitionBlobEncoder::ScheduleDelete(TDataKey& key) {
    if (key.BlobKeyToken->NeedDelete) {
        DeletedKeys.emplace_back(key.BlobKeyToken);
    }
}

//void TPartitionBlobEncoder::Dump() const
//{
//    auto dumpCompactedKeys = [this](const std::deque<std::pair<TKey, ui32>>& keys, const char* prefix) {
//        Y_UNUSED(this);
//        Y_UNUSED(prefix);
//        for (size_t i = 0; i < keys.size(); ++i) {
//            DBGTRACE_LOG(prefix << "[" << i << "]=" << keys[i].first.ToString() << " (" << keys[i].second << ")");
//        }
//    };
//    auto dumpKeys = [this](const std::deque<TDataKey>& keys, const char* prefix) {
//        Y_UNUSED(this);
//        Y_UNUSED(prefix);
//        if (keys.size() > 10) {
//            auto dumpSubkeys = [this](const std::deque<TDataKey>& keys, size_t begin, size_t end, const char* prefix) {
//                Y_UNUSED(this);
//                Y_UNUSED(keys);
//                Y_UNUSED(prefix);
//                for (size_t i = begin; i < end; ++i) {
//                    DBGTRACE_LOG(prefix << "[" << i << "]=" << keys[i].Key.ToString() <<
//                                 ", Size=" << keys[i].Size << ", CumulativeSize=" << keys[i].CumulativeSize);
//                }
//            };
//            dumpSubkeys(keys, 0, 3, prefix);
//            DBGTRACE_LOG("...");
//            dumpSubkeys(keys, keys.size() - 3, keys.size(), prefix);
//            return;
//        }
//        for (size_t i = 0; i < keys.size(); ++i) {
//            DBGTRACE_LOG(prefix << "[" << i << "]=" << keys[i].Key.ToString() <<
//                         ", Size=" << keys[i].Size << ", CumulativeSize=" << keys[i].CumulativeSize);
//        }
//    };
//    auto dumpHead = [this](const THead& head, const char* prefix) {
//        Y_UNUSED(this);
//        Y_UNUSED(head);
//        Y_UNUSED(prefix);
//        DBGTRACE_LOG(prefix <<
//                     ": Offset=" << head.Offset << ", PartNo=" << head.PartNo <<
//                     ", PackedSize=" << head.PackedSize <<
//                     ", Batches.size=" << head.GetBatches().size());
//    };
//    auto dumpDataKeysHead = [this](const TVector<TKeyLevel>& levels, const char* prefix) {
//        Y_UNUSED(this);
//        Y_UNUSED(prefix);
//        for (size_t i = 0; i < levels.size(); ++i) {
//            const auto& level = levels[i];
//            DBGTRACE_LOG(prefix << "[" << i << "] " << level.Sum() << " / " << level.Border());
//            for (ui32 j = 0; j < level.KeysCount(); ++j) {
//                DBGTRACE_LOG("    [" << j << "] " << level.GetKey(j).ToString() << " (" << level.GetSize(j) << ")");
//            }
//        }
//    };
//
//    DBGTRACE_LOG("StartOffset=" << StartOffset << ", EndOffset=" << EndOffset);
//    dumpCompactedKeys(CompactedKeys, "CompactedKeys");
//    DBGTRACE_LOG("BodySize=" << BodySize);
//    dumpKeys(DataKeysBody, "Body");
//    dumpKeys(HeadKeys, "Head");
//    dumpHead(Head, "Head");
//    dumpDataKeysHead(DataKeysHead, "Levels");
//    dumpHead(NewHead, "NewHead");
//    DBGTRACE_LOG("NewHeadKey=" << NewHeadKey.Key.ToString() << " (" << NewHeadKey.Size << ")");
//}

}
