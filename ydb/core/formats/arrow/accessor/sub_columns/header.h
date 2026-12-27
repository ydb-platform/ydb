#pragma once
#include "read_layout.h"
#include "stats.h"

#include <ydb/core/formats/arrow/accessor/common/chunk_data.h>

#include <util/generic/hash.h>

#include <array>

namespace NKikimr::NArrow::NAccessor::NSubColumns {

class TSettings;
class TOthersData;

TConclusion<TBlobWithAdditionalAccessorData> BuildSubColumnsBlob(const TDictStats& columnStats, const TDictStats& otherStats,
    ui32 otherRecordsCount, const TSettings& settings, const std::vector<TBlobWithAdditionalAccessorData>& keyBodies,
    const std::array<TString, 3>& otherBodies);

class TReadRange {
private:
    YDB_READONLY(ui32, Offset, 0);
    YDB_READONLY(ui32, Size, 0);

public:
    TReadRange(ui32 offset, ui32 size);
};

class TSubColumnsHeader {
private:
    TDictStats ColumnStats;
    TDictStats OtherStats;
    NKikimrArrowAccessorProto::TSubColumnsAccessor AddressesProto;
    ui32 HeaderSize;
    ui32 ColumnsSize = 0;
    ui32 OthersSize = 0;
    std::shared_ptr<const NV2::TReadLayout> ReadLayout;
    THashMap<ui32, NV2::TSubColumnPayloadHeader> ColumnHeaders;
    std::optional<NV2::TOthersPayloadHeader> OthersHeader;

public:
    TSubColumnsHeader(
        TDictStats&& columnStats, TDictStats&& otherStats, NKikimrArrowAccessorProto::TSubColumnsAccessor&& proto, ui32 headerSize);

    NJson::TJsonValue DebugJson() const;
    bool IsSubColumnsV2() const;
    ui32 GetColumnsCount() const;
    bool HasOthers() const;
    bool IsColumnHeaderLoaded(ui32 index) const;
    bool IsOthersHeaderLoaded() const;
    bool IsColumnEmpty(ui32 index) const;
    std::optional<ui32> FindColumnIndex(TStringBuf name) const;
    std::optional<ui32> FindOtherIndex(TStringBuf name) const;
    TString GetColumnName(ui32 index) const;
    ui32 GetColumnRecordsCount(ui32 index) const;
    std::optional<ui64> GetColumnRawBytes(ui32 index) const;
    std::shared_ptr<IAdditionalAccessorData> GetColumnAdditionalData(ui32 index) const;
    TConstructorContainer GetAccessorConstructor(ui32 index, const TEncodingParams& encodingParams) const;
    std::shared_ptr<arrow::Field> GetField(ui32 index) const;
    TReadRange GetColumnReadRange(ui32 index) const;
    TReadRange GetColumnBodyReadRange(ui32 index) const;
    TReadRange GetOthersReadRange() const;

    TConclusionStatus InitColumnHeader(ui32 index, TStringBuf prefix, ui32 sourceRows);
    TConclusionStatus InitOthersHeader(TStringBuf prefix, ui32 sourceRows);
    TConclusion<std::shared_ptr<IChunkedArray>> ReadColumn(
        ui32 index, const TString& blob, const TChunkConstructionData& externalInfo, const TEncodingParams& encodingParams, bool deserialize);
    TConclusion<TOthersData> ReadOthers(const TString& blob, const TChunkConstructionData& externalInfo, bool deserialize);

    const TDictStats& GetColumnStats() const;
    const TDictStats& GetOtherStats() const;
    const NKikimrArrowAccessorProto::TSubColumnsAccessor& GetAddressesProto() const;
    ui32 GetHeaderSize() const;
    ui32 GetColumnsSize() const;
    ui32 GetOthersSize() const;

    static TSubColumnsHeader BuildEmpty();
    static TConclusion<TSubColumnsHeader> ReadHeader(const TString& originalData, const TChunkConstructionData& externalInfo);
    static TSubColumnsHeader BuildFromV2(NV2::TReadLayout layout);
};

}   // namespace NKikimr::NArrow::NAccessor::NSubColumns
