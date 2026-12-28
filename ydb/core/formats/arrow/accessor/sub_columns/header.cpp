#include "header.h"

#include <ydb/core/formats/arrow/serializer/abstract.h>

#include <ydb/library/formats/arrow/validation/validation.h>

namespace NKikimr::NArrow::NAccessor::NSubColumns {

TConclusion<TSubColumnsHeader> TSubColumnsHeader::BuildFromMetadata(
    std::shared_ptr<const TSubColumnsAccessorData> metadata, const ui64 payloadSize) {
    auto layout = NV2::TReadLayout::Build(std::move(metadata), payloadSize);
    if (layout.IsFail()) {
        return layout;
    }
    auto result = BuildEmpty();
    result.Layout = layout.DetachResult();
    result.ColumnPayloadHeaders.resize(result.Layout->GetPathNames().KeyPaths.size());
    result.FinishPayloadHeaders();
    return result;
}

bool TSubColumnsHeader::IsSubColumnsV2() const {
    return Layout.has_value();
}

TReadRange TSubColumnsHeader::GetPayloadRange(const ui32 index, const bool isColumn) const {
    if (!Layout) {
        return isColumn ? GetColumnReadRange(index) : GetOthersReadRange();
    }
    if (!isColumn && !Layout->GetOthersReadRange()) {
        return TReadRange(0, 0);
    }
    const auto& range = isColumn ? Layout->GetColumnReadRange(index) : *Layout->GetOthersReadRange();
    return TReadRange(range.Offset, range.Size);
}

const NV2::TSubColumnPayloadHeader& TSubColumnsHeader::GetColumnPayloadHeader(const ui32 index) const {
    YDB_LOG_ENSURE(index < ColumnPayloadHeaders.size() && ColumnPayloadHeaders[index]);
    return *ColumnPayloadHeaders[index];
}

TReadRange TSubColumnsHeader::GetPayloadBodyRange(const ui32 index, const bool isColumn) const {
    const auto range = GetPayloadRange(index, isColumn);
    if (!range.GetSize()) {
        return range;
    }
    YDB_LOG_ENSURE(isColumn || OthersPayloadHeader);
    const auto& body = isColumn ? GetColumnPayloadHeader(index).BodyRange : OthersPayloadHeader->BodyRange;
    return TReadRange(range.GetOffset() + body.Offset, body.Size);
}

TConclusionStatus TSubColumnsHeader::ReadPayloadHeader(
    const bool isColumn, const ui32 index, const TStringBuf prefix, const ui32 recordsCount) {
    YDB_LOG_ENSURE(Layout);
    const auto range = GetPayloadRange(index, isColumn);
    if (isColumn) {
        auto header = NV2::TSubColumnPayloadHeader::ReadHeader(prefix, range.GetSize(), recordsCount);
        if (header.IsFail()) {
            return header;
        }
        ColumnPayloadHeaders[index] = header.DetachResult();
    } else {
        auto header = NV2::TOthersPayloadHeader::ReadHeader(prefix, range.GetSize(), recordsCount, Layout->GetPathNames().OtherPaths.size());
        if (header.IsFail()) {
            return header;
        }
        OthersPayloadHeader = header.DetachResult();
    }
    return TConclusionStatus::Success();
}

void TSubColumnsHeader::FinishPayloadHeaders() {
    YDB_LOG_ENSURE(Layout);
    const auto& paths = Layout->GetPathNames();
    AddressesProto.Clear();
    HeaderSize = ColumnsSize = OthersSize = 0;
    TDictStats::TBuilder columns;
    for (ui32 i = 0; i < paths.KeyPaths.size(); ++i) {
        auto* address = AddressesProto.AddKeyColumns();
        if (const auto& header = ColumnPayloadHeaders[i]) {
            const auto& proto = header->Proto;
            columns.Add(paths.KeyPaths[i], proto.GetRecordsCount(), proto.GetRawBytes(), header->Constructor->GetType(),
                static_cast<EValueType>(proto.GetValueType()));
            address->SetSize(header->BodyRange.Size);
            if (const auto additionalData = header->AdditionalData->SerializeToProto()) {
                *address->MutableAdditionalAccessorData() = *additionalData;
            }
            HeaderSize += header->BodyRange.Offset;
            ColumnsSize += header->BodyRange.Size;
        } else {
            columns.AddName(paths.KeyPaths[i]);
        }
    }
    TDictStats::TBuilder others;
    for (ui32 i = 0; i < paths.OtherPaths.size(); ++i) {
        if (OthersPayloadHeader) {
            const auto& stats = OthersPayloadHeader->Proto.GetPathStats(i);
            others.Add(paths.OtherPaths[i], stats.GetRecordsCount(), stats.GetRawBytes(), IChunkedArray::EType::Array, EValueType::BinaryJson);
        } else {
            others.AddName(paths.OtherPaths[i]);
        }
    }
    if (OthersPayloadHeader) {
        const auto& proto = OthersPayloadHeader->Proto;
        AddressesProto.SetOtherRecordsCount(proto.GetRecordsCount());
        AddressesProto.AddOtherColumns()->SetSize(proto.GetRecordIndicesSize());
        AddressesProto.AddOtherColumns()->SetSize(proto.GetKeysSize());
        AddressesProto.AddOtherColumns()->SetSize(proto.GetValuesSize());
        HeaderSize += OthersPayloadHeader->BodyRange.Offset;
        OthersSize = OthersPayloadHeader->BodyRange.Size;
    }
    ColumnStats = columns.Finish();
    OtherStats = others.Finish();
}

TConclusion<TSubColumnsHeader> TSubColumnsHeader::ReadHeader(const TString& originalData, const TChunkConstructionData& externalInfo) {
    if (auto metadata = std::dynamic_pointer_cast<const TSubColumnsAccessorData>(externalInfo.GetAdditionalAccessorData())) {
        auto header = BuildFromMetadata(std::move(metadata), originalData.size());
        if (header.IsFail()) {
            return header;
        }
        auto read = [&](const bool isColumn, const ui32 index) {
            const auto range = header->GetPayloadRange(index, isColumn);
            return header->ReadPayloadHeader(isColumn, index,
                TStringBuf(originalData.data() + range.GetOffset(), range.GetSize()), externalInfo.GetRecordsCount());
        };
        for (ui32 i = 0; i < header->ColumnPayloadHeaders.size(); ++i) {
            if (auto status = read(true, i); status.IsFail()) {
                return status;
            }
        }
        if (header->Layout->GetOthersReadRange()) {
            if (auto status = read(false, 0); status.IsFail()) {
                return status;
            }
        }
        header->FinishPayloadHeaders();
        return header;
    }
    TStringInput si(originalData);
    ui32 protoSize;
    si.Read(&protoSize, sizeof(protoSize));
    ui32 currentIndex = sizeof(protoSize);
    NKikimrArrowAccessorProto::TSubColumnsAccessor proto;
    if (!proto.ParseFromArray(originalData.data() + currentIndex, protoSize)) {
        return TConclusionStatus::Fail("cannot parse proto");
    }
    currentIndex += protoSize;
    TDictStats columnStats = [&]() {
        if (proto.GetColumnStatsSize()) {
            return TDictStats::DeserializeFromBlob(TString(originalData.data() + currentIndex, proto.GetColumnStatsSize()));
        } else {
            return TDictStats::BuildEmpty();
        }
    }();
    currentIndex += proto.GetColumnStatsSize();
    TDictStats otherStats = [&]() {
        if (proto.GetOtherStatsSize()) {
            return TDictStats::DeserializeFromBlob(TString(originalData.data() + currentIndex, proto.GetOtherStatsSize()));
        } else {
            return TDictStats::BuildEmpty();
        }
    }();
    currentIndex += proto.GetOtherStatsSize();
    return TSubColumnsHeader(std::move(columnStats), std::move(otherStats), std::move(proto), currentIndex);
}

}   // namespace NKikimr::NArrow::NAccessor::NSubColumns
