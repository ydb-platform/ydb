#include "blob.h"
#include "blob_offset.h"
#include "header.h"

#include <util/string/builder.h>
#include <util/string/escape.h>
#include <util/system/unaligned_mem.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/core/base/appdata.h>

#include <algorithm>

namespace NKikimr {
namespace NPQ {

namespace {

bool CanWriteOffsetDeltaInKeys() {
    return HasAppData() && AppData()->FeatureFlags.GetEnableTopicWriteOffsetDeltaInKeys();
}

}

//
// TPartData
//

TPartData::TPartData(const ui16 partNo, const ui16 totalParts, const ui32 totalSize)
        : PartNo(partNo)
        , TotalParts(totalParts)
        , TotalSize(totalSize) {
}

bool TPartData::IsLastPart() const {
        return PartNo + 1 == TotalParts;
}


//
// TClientBlob
//

TClientBlob::TClientBlob()
    : SeqNo(0)
    , UncompressedSize(0) {
}

TClientBlob::TClientBlob(TString&& sourceId, ui64 seqNo, TString&& data, const TMaybe<TPartData>& partData,
        const TInstant writeTimestamp, const TInstant createTimestamp, const ui64 uncompressedSize,
        TString&& partitionKey, TString&& explicitHashKey, ui32 logicalMessageCount, bool isBatch)
        : SourceId(std::move(sourceId))
        , SeqNo(seqNo)
        , Data(std::move(data))
        , PartData(partData)
        , WriteTimestamp(writeTimestamp)
        , CreateTimestamp(createTimestamp)
        , UncompressedSize(uncompressedSize)
        , PartitionKey(std::move(partitionKey))
        , ExplicitHashKey(std::move(explicitHashKey))
        , LogicalMessageCount(logicalMessageCount)
        , IsBatch(isBatch) {
    YDB_LOG_ENSURE(PartitionKey.size() <= 256,
        {"partitionKeySize", PartitionKey.size()});
    YDB_LOG_ENSURE(ExplicitHashKey.size() <= Max<ui8>(),
        {"explicitHashKeySize", ExplicitHashKey.size()});
    YDB_LOG_ENSURE(LogicalMessageCount >= 1 && LogicalMessageCount <= MAX_LOGICAL_MESSAGE_COUNT,
        {"logicalMessageCount", LogicalMessageCount},
        {"maxLogicalMessageCount", MAX_LOGICAL_MESSAGE_COUNT});
}


ui16 TClientBlob::GetPartNo() const {
    return PartData ? PartData->PartNo : 0;
}

ui16 TClientBlob::GetTotalParts() const {
    return PartData ? PartData->TotalParts : 1;
}

ui16 TClientBlob::GetTotalSize() const {
    return PartData ? PartData->TotalSize : UncompressedSize;
}

bool TClientBlob::IsLastPart() const {
    return !PartData || PartData->IsLastPart();
}

void TClientBlob::CheckBlob(const TKey& key, const TString& blob)
{
    for (TBlobIterator it(key, blob); it.IsValid(); it.Next());
}

TString TClientBlob::DebugString() const {
    auto sb = TStringBuilder() << "{"
        << " SourceId='" << SourceId << "'"
        << ", SeqNo=" << SeqNo
        << ", WriteTimestamp=" << WriteTimestamp
        << ", CreateTimestamp=" << CreateTimestamp
        << ", UncompressedSize=" << UncompressedSize
        << ", PartitionKey='" << PartitionKey << "'"
        << ", ExplicitHashKey='" << ExplicitHashKey << "'"
        << ", LogicalMessageCount=" << LogicalMessageCount;

    if (PartData) {
        sb << ", PartNo=" << PartData->PartNo
           << ", TotalParts=" << PartData->TotalParts
           << ", TotalSize=" << PartData->TotalSize;
    }

    sb << " }";

    return sb;
}


//
// TBatch
//

TBatch::TBatch()
    : Packed(false)
{
    PackedData.Reserve(8_MB);
}

TBatch::TBatch(const ui64 offset, const ui16 partNo)
    : TBatch()
{
    Header.SetOffset(offset);
    Header.SetPartNo(partNo);
    Header.SetUnpackedSize(0);
    Header.SetCount(0);
    Header.SetInternalPartsCount(0);
}

TBatch::TBatch(const NKikimrPQ::TBatchHeader &header, const char* data)
    : Packed(true)
    , Header(header)
    , PackedData(data, header.GetPayloadSize())
{
}

TBatch TBatch::FromBlobs(const ui64 offset, std::deque<TClientBlob>&& blobs) {
    YDB_LOG_ENSURE(!blobs.empty());
    TBatch batch(offset, blobs.front().GetPartNo());
    for (auto& b : blobs) {
        batch.AddBlob(b);
    }
    return batch;
}

void TBatch::AddBlob(const TClientBlob &b) {
    ui32 count = GetCount();
    ui64 offsetDelta = GetOffsetDelta();
    if (!Header.HasOffsetDelta() && !Blobs.empty()) {
        offsetDelta = GetCount();
        if (!Blobs.back().IsLastPart()) {
            ++offsetDelta;
        }
    }

    ui32 unpackedSize = GetUnpackedSize();
    ui32 i = Blobs.size();

    if (!b.PartData || b.PartData->PartNo == 0 || Blobs.empty()) {
        offsetDelta += b.LogicalMessageCount;
    }

    ui64 offsetFromBatchStart = 0;
    if (!Blobs.empty()) {
        const auto& previous = Blobs.back();
        offsetFromBatchStart = previous.OffsetFromBatchStart;
        if (previous.IsLastPart()) {
            offsetFromBatchStart += previous.LogicalMessageCount;
        }
    }
    Blobs.push_back(b);
    Blobs.back().OffsetFromBatchStart = offsetFromBatchStart;
    unpackedSize += b.GetSerializedSize();
    if (b.IsLastPart()) {
        count += b.LogicalMessageCount;
    } else {
        InternalPartsPos.push_back(i);
    }

    if (CanWriteOffsetDeltaInKeys() || Header.HasOffsetDelta() || b.LogicalMessageCount > 1) {
        Header.SetOffsetDelta(offsetDelta);
    } else {
        Header.ClearOffsetDelta();
    }
    Header.SetUnpackedSize(unpackedSize);
    Header.SetCount(count);
    Header.SetInternalPartsCount(InternalPartsPos.size());
    if (Blobs.size() != Header.GetCount() + Header.GetInternalPartsCount()) {
        Header.SetClientBlobCount(Blobs.size());
    } else {
        Header.ClearClientBlobCount();
    }

    EndWriteTimestamp = std::max(EndWriteTimestamp, b.WriteTimestamp);
}

ui64 TBatch::GetOffset() const {
    return Header.GetOffset();
}

ui16 TBatch::GetPartNo() const {
    return Header.GetPartNo();
}

ui32 TBatch::GetUnpackedSize() const {
    return Header.GetUnpackedSize();
}

ui32 TBatch::GetCount() const {
    return Header.GetCount();
}

ui16 TBatch::GetInternalPartsCount() const {
    return Header.GetInternalPartsCount();
}

ui64 TBatch::GetOffsetDelta() const {
    return Header.HasOffsetDelta() ? Header.GetOffsetDelta() : 0;
}

bool TBatch::HasOffsetDelta() const {
    return Header.HasOffsetDelta();
}

void TBatch::SetOffsetDelta(ui64 offsetDelta) {
    Header.SetOffsetDelta(offsetDelta);
}

void TBatch::ClearOffsetDelta() {
    Header.ClearOffsetDelta();
}

bool TBatch::IsGreaterThan(ui64 offset, ui16 partNo) const {
    return GetOffset() > offset || GetOffset() == offset && GetPartNo() > partNo;
}

bool TBatch::Empty() const {
    return Blobs.empty();
}

TInstant TBatch::GetEndWriteTimestamp() const {
    return EndWriteTimestamp;
}

ui32 TBatch::GetPackedSize() const {
    YDB_LOG_ENSURE(Packed);
    return sizeof(ui16) + PackedData.size() + Header.ByteSize();
}

TPosition TBatch::FindPos(const ui64 offset, const ui16 partNo) const {
    YDB_LOG_ENSURE(!Packed);
    const TPosition notFound{Max<ui32>(), 0, 0};
    if (offset < GetOffset() || (offset == GetOffset() && partNo < GetPartNo())) {
        return notFound;
    }

    if (!HasOffsetDelta()) {
        ui32 pos = 0;
        if (offset == GetOffset()) {
            pos = partNo - GetPartNo();
        } else {
            pos = offset - GetOffset();
            for (ui32 i = 0; i < InternalPartsPos.size() && InternalPartsPos[i] < pos; ++i) {
                ++pos;
            }
            pos += partNo;
        }

        if (pos >= Blobs.size()) {
            return notFound;
        }

        if (!Blobs[pos].PartData && partNo == 0) {
            return TPosition{pos, offset, partNo};
        } else if (!Blobs[pos].PartData) {
            return notFound;
        }

        return partNo == Blobs[pos].GetPartNo() ?
            TPosition{pos, offset, partNo} :
            notFound;
    }

    const ui64 relativeOffset = offset - GetOffset();
    if (GetPartNo() == 0 && InternalPartsPos.empty() && GetOffsetDelta() == Blobs.size()) {
        return relativeOffset < Blobs.size() && partNo == 0
            ? TPosition{static_cast<ui32>(relativeOffset), offset, partNo}
            : notFound;
    }

    const auto next = std::ranges::upper_bound(Blobs, relativeOffset, {}, &TClientBlob::OffsetFromBatchStart);
    if (next == Blobs.begin()) {
        return notFound;
    }

    // Parts of the same record share an offset and are stored in consecutive order.
    const size_t lastPos = next - Blobs.begin() - 1;
    const auto& last = Blobs[lastPos];
    const ui16 lastPartNo = last.GetPartNo();
    if (partNo > lastPartNo || static_cast<size_t>(lastPartNo - partNo) > lastPos) {
        return notFound;
    }

    const size_t pos = lastPos - (lastPartNo - partNo);
    const auto& blob = Blobs[pos];
    const ui64 blobOffsetFromBatchStart = blob.OffsetFromBatchStart;
    if (blobOffsetFromBatchStart != last.OffsetFromBatchStart || blob.GetPartNo() != partNo
        || relativeOffset - blobOffsetFromBatchStart >= blob.LogicalMessageCount) {
        return notFound;
    }

    return TPosition{static_cast<ui32>(pos), GetOffset() + blobOffsetFromBatchStart, partNo};
}




//
// THead
//

IOutputStream& operator <<(IOutputStream& out, const THead& value)
{
    out << "Offset " << value.Offset << " PartNo " << value.PartNo << " PackedSize " << value.PackedSize << " count " << value.GetCount()
        << " nextOffset " << value.GetNextOffset() << " batches " << value.Batches.size();
    return out;
}

ui32 THead::FindPos(const ui64 offset, const ui16 partNo) const {
    if (Batches.empty()) {
        return Max<ui32>();
    }

    ui32 i = Batches.size() - 1;
    while (i > 0 && Batches[i].IsGreaterThan(offset, partNo)) {
        --i;
    }

    if (Batches[i].IsGreaterThan(offset, partNo)) {
        return Max<ui32>();
    }

    // Parts of one client batch share its starting offset, even when the batch
    // contains several logical messages. For example, a client batch covering
    // offsets [100, 105) may have parts 0, 1 and 2 in separate storage batches:
    //     B0: (100, 0)    B1: (100, 1)    B2: (100, 2)
    // For a read at (103, 0), the search above stops at B2, but we need B0.
    // Walk back while the current batch starts after the requested part and
    // the previous batch still covers the requested offset. OffsetDelta in
    // its header lets us check this without unpacking the batch.
    while (i > 0 && Batches[i].GetPartNo() > partNo) {
        const auto& previous = Batches[i - 1];
        if (!previous.HasOffsetDelta() || previous.GetOffset() + previous.GetOffsetDelta() <= offset) {
            break;
        }
        --i;
    }

    return i;
}

void THead::AddBatch(const TBatch& batch) {
    auto& b = Batches.emplace_back(batch);
    InternalPartsCount += b.GetInternalPartsCount();

    if (batch.HasOffsetDelta()) {
        TrailingOffsetDelta = batch.GetOffsetDelta() - batch.GetCount();
    } else if (!batch.Packed && !batch.Blobs.empty()) {
        const auto& lastBlob = batch.Blobs.back();
        TrailingOffsetDelta = !lastBlob.IsLastPart() ? lastBlob.LogicalMessageCount : 0;
    } else {
        TrailingOffsetDelta = 0;
    }
}

void THead::ClearBatches() {
    Batches.clear();
    InternalPartsCount = 0;
    TrailingOffsetDelta = 0;
}

const std::deque<TBatch>& THead::GetBatches() const {
    return Batches;
}

const TBatch& THead::GetBatch(ui32 idx) const {
    return Batches.at(idx);
}

const TBatch& THead::GetLastBatch() const {
    YDB_LOG_ENSURE(!Batches.empty());
    return Batches.back();
}

TBatch THead::ExtractFirstBatch() {
    YDB_LOG_ENSURE(!Batches.empty());
    auto batch = std::move(Batches.front());
    InternalPartsCount -= batch.GetInternalPartsCount();
    Batches.pop_front();
    return batch;
}

void THead::AddBlob(const TClientBlob& blob) {
    YDB_LOG_ENSURE(!Batches.empty());
    auto& batch = Batches.back();
    InternalPartsCount -= batch.GetInternalPartsCount();
    batch.AddBlob(blob);
    InternalPartsCount += batch.GetInternalPartsCount();
    TrailingOffsetDelta = !blob.IsLastPart() ? blob.LogicalMessageCount : 0;
}

void THead::Clear()
{
    Offset = PartNo = PackedSize = TrailingOffsetDelta = 0;
    ClearBatches();
}

ui64 THead::GetNextOffset() const
{
    return Offset + GetCount();
}

ui16 THead::GetInternalPartsCount() const
{
    return InternalPartsCount;
}

ui32 THead::GetCount() const
{
    if (Batches.empty())
        return 0;

    //how much offsets before last batch and how much offsets in last batch
    YDB_LOG_ENSURE(Batches.front().GetOffset() == Offset,
        {"frontOffset", Batches.front().GetOffset()},
        {"offset", Offset});

    return Batches.back().GetOffset() - Offset + Batches.back().GetCount();
}

ui64 THead::GetOffsetDelta() const
{
    if (Batches.empty())
        return 0;

    return GetCount() + TrailingOffsetDelta;
}


//
// THead::TBatchAccessor
//

THead::TBatchAccessor THead::MutableBatch(ui32 idx) {
    YDB_LOG_ENSURE(idx < Batches.size());
    return TBatchAccessor(Batches[idx]);
}

THead::TBatchAccessor THead::MutableLastBatch() {
    YDB_LOG_ENSURE(!Batches.empty());
    return TBatchAccessor(Batches.back());
}

THead::TBatchAccessor::TBatchAccessor(TBatch& batch)
    : Batch(batch)
{}

void THead::TBatchAccessor::Pack() {
    Batch.Pack();
}

void THead::TBatchAccessor::Unpack() {
    Batch.Unpack();
}


//
// TPartitionedBlob
//

bool TPartitionedBlob::IsInited() const {
    return TotalParts > 0;
}

bool TPartitionedBlob::HasFormedBlobs() const {
    return !FormedBlobs.empty();
}

ui64 TPartitionedBlob::GetOffset() const {
    return Offset;
}

ui16 TPartitionedBlob::GetHeadPartNo() const {
    return HeadPartNo;
}

TPartitionedBlob::TRenameFormedBlobInfo::TRenameFormedBlobInfo(const TKey& oldKey, const TKey& newKey, ui32 size, TInstant creationUnixTime)
    : OldKey(oldKey)
    , NewKey(newKey)
    , Size(size)
    , CreationUnixTime(creationUnixTime)
{
}

TPartitionedBlob& TPartitionedBlob::operator=(const TPartitionedBlob& x)
{
    Partition = x.Partition;
    Offset = x.Offset;
    InternalPartsCount = x.InternalPartsCount;
    StartOffset = x.StartOffset;
    StartPartNo = x.StartPartNo;
    SourceId = x.SourceId;
    SeqNo = x.SeqNo;
    TotalParts = x.TotalParts;
    TotalSize = x.TotalSize;
    NextPartNo = x.NextPartNo;
    HeadPartNo = x.HeadPartNo;
    Blobs = x.Blobs;
    BlobsSize = x.BlobsSize;
    FormedBlobs = x.FormedBlobs;
    Head = x.Head;
    NewHead = x.NewHead;
    HeadSize = x.HeadSize;
    GlueHead = x.GlueHead;
    GlueNewHead = x.GlueNewHead;
    NeedCompactHead = x.NeedCompactHead;
    MaxBlobSize = x.MaxBlobSize;
    FastWrite = x.FastWrite;
    return *this;
}

TPartitionedBlob::TPartitionedBlob(const TPartitionedBlob& x)
    : Partition(x.Partition)
    , Offset(x.Offset)
    , InternalPartsCount(x.InternalPartsCount)
    , StartOffset(x.StartOffset)
    , StartPartNo(x.StartPartNo)
    , SourceId(x.SourceId)
    , SeqNo(x.SeqNo)
    , TotalParts(x.TotalParts)
    , TotalSize(x.TotalSize)
    , NextPartNo(x.NextPartNo)
    , HeadPartNo(x.HeadPartNo)
    , Blobs(x.Blobs)
    , BlobsSize(x.BlobsSize)
    , FormedBlobs(x.FormedBlobs)
    , Head(x.Head)
    , NewHead(x.NewHead)
    , HeadSize(x.HeadSize)
    , GlueHead(x.GlueHead)
    , GlueNewHead(x.GlueNewHead)
    , NeedCompactHead(x.NeedCompactHead)
    , MaxBlobSize(x.MaxBlobSize)
    , FastWrite(x.FastWrite)
{}

TPartitionedBlob::TPartitionedBlob(const TPartitionId& partition, const ui64 offset, const TString& sourceId, const ui64 seqNo, const ui16 totalParts,
                                    const ui32 totalSize, THead& head, THead& newHead, bool headCleared, bool needCompactHead, const ui32 maxBlobSize,
                                    const ui16 nextPartNo, const bool fastWrite)
    : Partition(partition)
    , Offset(offset)
    , InternalPartsCount(0)
    , StartOffset(head.Offset)
    , StartPartNo(head.PartNo)
    , SourceId(sourceId)
    , SeqNo(seqNo)
    , TotalParts(totalParts)
    , TotalSize(totalSize)
    , NextPartNo(nextPartNo)
    , HeadPartNo(0)
    , BlobsSize(0)
    , Head(head)
    , NewHead(newHead)
    , HeadSize(NewHead.PackedSize)
    , GlueHead(false)
    , GlueNewHead(true)
    , NeedCompactHead(needCompactHead)
    , MaxBlobSize(maxBlobSize)
    , FastWrite(fastWrite)
{
    //AFL_ENSURE(NewHead.Offset == Head.GetNextOffset() && NewHead.PartNo == 0 || headCleared || needCompactHead || Head.PackedSize == 0) // if head not cleared, then NewHead is going after Head
    //    ("Head.NextOffset", Head.GetNextOffset())
    //    ("Head.PackedSize", Head.PackedSize)
    //    ("NewHead.Offset", NewHead.Offset)
    //    ("NewHead.PartNo", NewHead.PartNo)
    //    ("headCleared", headCleared)
    //    ("needCompactHead", needCompactHead);
    if (!headCleared) {
        HeadSize = Head.PackedSize + NewHead.PackedSize;
        InternalPartsCount = Head.GetInternalPartsCount() + NewHead.GetInternalPartsCount();
        GlueHead = true;
    } else {
        InternalPartsCount = NewHead.GetInternalPartsCount();
        StartOffset = NewHead.Offset;
        StartPartNo = NewHead.PartNo;
        HeadSize = NewHead.PackedSize;
        GlueHead = false;
    }
    if (HeadSize == 0) {
        StartOffset = offset;
        NewHead.Offset = offset;
        //AFL_ENSURE(StartPartNo == 0);
    }
}

TPartitionedBlob::TCompactHeadResult TPartitionedBlob::CompactHead(bool glueHead, THead& head, bool glueNewHead, THead& newHead, ui32 estimatedSize)
{
    TInstant endWriteTimestamp = TInstant::Zero();
    TString valueD;
    valueD.reserve(estimatedSize);
    if (glueHead) {
        for (ui32 pp = 0; pp < head.Batches.size(); ++pp) {
            endWriteTimestamp = std::max(endWriteTimestamp, head.Batches[pp].GetEndWriteTimestamp());
            YDB_LOG_ENSURE(head.Batches[pp].Packed);
            head.Batches[pp].SerializeTo(valueD);
        }
    }
    if (glueNewHead) {
        for (ui32 pp = 0; pp < newHead.Batches.size(); ++pp) {
            TBatch *b = &newHead.Batches[pp];
            TBatch batch;
            if (!b->Packed) {
                YDB_LOG_ENSURE(pp + 1 == newHead.Batches.size());
                batch = newHead.Batches[pp];
                batch.Pack();
                b = &batch;
            }
            endWriteTimestamp = std::max(endWriteTimestamp,b->GetEndWriteTimestamp());
            YDB_LOG_ENSURE(b->Packed);
            b->SerializeTo(valueD);
        }
    }
    return {std::move(valueD), endWriteTimestamp};
}

ui64 TPartitionedBlob::GetOffsetDelta() const {
    bool newHeadIncluded = GlueNewHead && NewHead.Batches.size() > 0;
    bool headIncluded = GlueHead && Head.Batches.size() > 0;

    // check the invariant that there is not holes in the glued content
    if (headIncluded && newHeadIncluded) {
        YDB_LOG_ENSURE(NewHead.Offset == Head.GetNextOffset(),
            {"headOffset", Head.Offset},
            {"headNextOffset", Head.GetNextOffset()},
            {"newHeadOffset", NewHead.Offset});
    }

    // check the invariant that the offset is the end of the glued content
    if (!Blobs.empty() && (headIncluded || newHeadIncluded)) {
        const ui64 gluedContentEnd = newHeadIncluded ? NewHead.GetNextOffset() : Head.GetNextOffset();
        YDB_LOG_ENSURE(Offset == gluedContentEnd,
            {"offset", Offset},
            {"gluedContentEnd", gluedContentEnd},
            {"glueHead", GlueHead},
            {"glueNewHead", GlueNewHead});
    }

    ui64 offsetDelta = 0;
    if (headIncluded) {
        offsetDelta += Head.GetOffsetDelta();
    }
    if (newHeadIncluded) {
        offsetDelta += NewHead.GetOffsetDelta();
        if (headIncluded) {
            offsetDelta -= Head.TrailingOffsetDelta;
        }
    }

    for (size_t i = 0; i < Blobs.size(); ++i) {
        const auto& blob = Blobs[i];
        if (!blob.PartData || blob.PartData->PartNo == 0 || (i == 0 && !headIncluded && !newHeadIncluded)) {
            offsetDelta += blob.LogicalMessageCount;
        }
    }

    return offsetDelta;
}

auto TPartitionedBlob::CreateFormedBlob(ui32 size, bool useRename) -> std::optional<TFormedBlobInfo>
{
    HeadPartNo = NextPartNo;
    ui32 count = (GlueHead ? Head.GetCount() : 0) + (GlueNewHead ? NewHead.GetCount() : 0);

    YDB_LOG_ENSURE(Offset >= (GlueHead ? Head.Offset : NewHead.Offset));

    YDB_LOG_ENSURE(NewHead.GetNextOffset() >= (GlueHead ? Head.Offset : NewHead.Offset));

    const ui64 offsetDelta = CanWriteOffsetDeltaInKeys() ? GetOffsetDelta() : 0;
    TMaybe<ui64> keyOffsetDelta;
    if (offsetDelta > 0) {
        keyOffsetDelta = offsetDelta;
    }

    TKey tmpKey, dataKey;
    if (FastWrite) {
        tmpKey = TKey::ForFastWrite(
            TKeyPrefix::TypeTmpData,
            Partition,
            StartOffset,
            StartPartNo,
            count,
            InternalPartsCount,
            keyOffsetDelta);
        dataKey = TKey::ForFastWrite(
            TKeyPrefix::TypeData,
            Partition,
            StartOffset,
            StartPartNo,
            count,
            InternalPartsCount,
            keyOffsetDelta);
    } else {
        tmpKey = TKey::ForBody(
            TKeyPrefix::TypeTmpData,
            Partition,
            StartOffset,
            StartPartNo,
            count,
            InternalPartsCount,
            keyOffsetDelta);
        dataKey = TKey::ForBody(
            TKeyPrefix::TypeData,
            Partition,
            StartOffset,
            StartPartNo,
            count,
            InternalPartsCount,
            keyOffsetDelta);
    }

    StartOffset = Offset;
    StartPartNo = NextPartNo;
    InternalPartsCount = 0;

    auto [valueD, endWriteTimestamp] = CompactHead(GlueHead, Head, GlueNewHead, NewHead, HeadSize + BlobsSize + (BlobsSize > 0 ? GetMaxHeaderSize() : 0));

    GlueHead = GlueNewHead = false;
    if (!Blobs.empty()) {
        auto batch = TBatch::FromBlobs(Offset, std::move(Blobs));
        Blobs.clear();
        batch.Pack();
        endWriteTimestamp = std::max(endWriteTimestamp, batch.GetEndWriteTimestamp());
        YDB_LOG_ENSURE(batch.Packed);
        batch.SerializeTo(valueD);
    }
    YDB_LOG_ENSURE(valueD.size() <= MaxBlobSize && (valueD.size() + size + 1_MB > MaxBlobSize || HeadSize + BlobsSize + size + GetMaxHeaderSize() <= MaxBlobSize));
    HeadSize = 0;
    BlobsSize = 0;
    TClientBlob::CheckBlob(tmpKey, valueD);
    if (useRename) {
        FormedBlobs.emplace_back(tmpKey, dataKey, valueD.size(), endWriteTimestamp);
    }
    Blobs.clear();

    return {{useRename ? tmpKey : dataKey, valueD}};
}

auto TPartitionedBlob::Add(TClientBlob&& blob) -> std::optional<TFormedBlobInfo>
{
    YDB_LOG_ENSURE(NewHead.Offset >= Head.Offset,
        {"headOffset", Head.Offset},
        {"newHeadOffset", NewHead.Offset});
    const ui32 size = blob.GetSerializedSize();
    YDB_LOG_ENSURE(InternalPartsCount < 1000); //just check for future packing
    if (HeadSize + BlobsSize + size + GetMaxHeaderSize() > MaxBlobSize) {
        NeedCompactHead = true;
    }
    if (HeadSize + BlobsSize == 0) { //if nothing to compact at all
        NeedCompactHead = false;
    }

    std::optional<TFormedBlobInfo> res;
    if (NeedCompactHead) { // need form blob without last chunk, on start or in case of big head
        NeedCompactHead = false;
        res = CreateFormedBlob(size, true);
    }
    BlobsSize += size + GetMaxHeaderSize();
    ++NextPartNo;
    Blobs.push_back(std::move(blob));
    if (!IsComplete()) {
        ++InternalPartsCount;
    }
    return res;
}

auto TPartitionedBlob::Add(const TKey& oldKey, ui32 size, TInstant timestamp, bool isFastWrite) -> std::optional<TFormedBlobInfo>
{
    if (HeadSize + BlobsSize == 0) { //if nothing to compact at all
        NeedCompactHead = false;
    }

    std::optional<TFormedBlobInfo> res;
    if (NeedCompactHead) {
        NeedCompactHead = false;
        res = CreateFormedBlob(0, false);

        StartOffset = NewHead.Offset + NewHead.GetCount();
        NewHead.Clear();
        NewHead.Offset = StartOffset;
    }

    auto newKey = TKey::FromKey(oldKey, TKeyPrefix::TypeData, Partition, StartOffset);
    if (isFastWrite) {
        newKey.SetFastWrite();
    } else {
        newKey.SetBody();
    }

    FormedBlobs.emplace_back(oldKey, newKey, size, timestamp);

    StartOffset += oldKey.GetCount();
    //NewHead.Offset += oldKey.GetOffset() + oldKey.GetCount();

    return res;
}

bool TPartitionedBlob::IsComplete() const
{
    return NextPartNo == TotalParts;
}


bool TPartitionedBlob::IsNextPart(const TString& sourceId, const ui64 seqNo, const ui16 partNo, TString *reason) const
{
    if (sourceId != SourceId || seqNo != SeqNo || partNo != NextPartNo) {
        TStringBuilder s;
        s << "waited sourceId '" << EscapeC(SourceId) << "' seqNo "
          << SeqNo << " partNo " << NextPartNo << " got sourceId '" << EscapeC(sourceId)
          << "' seqNo " << seqNo << " partNo " << partNo;
         *reason = s;
         return false;
    }
    return true;
}


//
// TBlobIterator
//


TBlobIterator::TBlobIterator(const TKey& key, const TString& blob)
    : Key(key)
    , Data(blob.c_str())
    , End(Data + blob.size())
    , Offset(key.GetOffset())
    , Count(0)
    , InternalPartsCount(0)
{
    YDB_LOG_ENSURE(Data != End,
        {"key", Key},
        {"blobSize", blob.size()});
    ParseBatch();
    YDB_LOG_ENSURE(Header.GetPartNo() == Key.GetPartNo());
}

void TBlobIterator::ParseBatch() {
    YDB_LOG_ENSURE(Data < End);
    Header = ExtractHeader(Data, End - Data);
    //AFL_ENSURE(Header.GetOffset() == Offset);
    Count += Header.GetCount();
    Offset += Header.GetCount();
    InternalPartsCount += Header.GetInternalPartsCount();
    YDB_LOG_ENSURE(Count <= Key.GetCount());
    YDB_LOG_ENSURE(InternalPartsCount <= Key.GetInternalPartsCount());
}

bool TBlobIterator::IsValid()
{
    return Data != End;
}

bool TBlobIterator::Next()
{
    YDB_LOG_ENSURE(IsValid());
    Data += Header.GetPayloadSize() + sizeof(ui16) + Header.ByteSize();
    if (Data == End) { //this was last batch
        YDB_LOG_ENSURE(Count == Key.GetCount());
        YDB_LOG_ENSURE(InternalPartsCount == Key.GetInternalPartsCount());
        return false;
    }
    ParseBatch();
    return true;
}

TBatch TBlobIterator::GetBatch()
{
    YDB_LOG_ENSURE(IsValid());

    return TBatch(Header, Data + sizeof(ui16) + Header.ByteSize());
}

TVector<TBatch> GetUnpackedBatches(const TKey& key, const TString& blob)
{
    TVector<TBatch> batches;
    for (TBlobIterator iterator(key, blob); iterator.IsValid(); iterator.Next()) {
        auto batch = iterator.GetBatch();
        batch.Unpack();
        batches.push_back(std::move(batch));
    }
    return batches;
}

TMaybe<ui64> FindFirstOffsetAtOrAfterTimestamp(
    TInstant timestamp,
    ui64 startOffset,
    const TVector<TClientBlob>& blobs)
{
    ui64 offset = startOffset;
    for (const auto& blob : blobs) {
        if (blob.GetPartNo() == 0 && blob.WriteTimestamp >= timestamp) {
            return offset;
        }
        if (blob.IsLastPart()) {
            offset += blob.LogicalMessageCount;
        }
    }
    return Nothing();
}

TMaybe<ui64> FindFirstOffsetAtOrAfterTimestamp(
    TInstant timestamp,
    ui64 blobKeyOffset,
    const TVector<TBatch>& unpackedBatches)
{
    if (unpackedBatches.empty()) {
        return Nothing();
    }
    const ui64 firstHeaderOffset = unpackedBatches.front().GetOffset();
    for (const auto& batch : unpackedBatches) {
        const ui64 startOffset = HeaderOffsetToKeySpace(
            blobKeyOffset, firstHeaderOffset, batch.GetOffset());
        if (auto found = FindFirstOffsetAtOrAfterTimestamp(timestamp, startOffset, batch.Blobs)) {
            return found;
        }
    }
    return Nothing();
}

}// NPQ
}// NKikimr
