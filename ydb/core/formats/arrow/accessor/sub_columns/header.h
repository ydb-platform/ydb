#pragma once
#include "layout.h"
#include "stats.h"

#include <ydb/core/formats/arrow/accessor/common/chunk_data.h>
#include <ydb/library/conclusion/verify/verify.h>

namespace NKikimr::NArrow::NAccessor::NSubColumns {

class TReadRange {
private:
    YDB_READONLY(ui32, Offset, 0);
    YDB_READONLY(ui32, Size, 0);

public:
    TReadRange(const ui32 offset, const ui32 size)
        : Offset(offset)
        , Size(size) {
    }
};

class TSubColumnsHeader {
private:
    TDictStats ColumnStats;
    TDictStats OtherStats;
    NKikimrArrowAccessorProto::TSubColumnsAccessor AddressesProto;
    ui32 HeaderSize;
    ui32 ColumnsSize = 0;
    ui32 OthersSize = 0;
    std::shared_ptr<const TSubColumnsAccessorData> Metadata;
    std::vector<NV2::TPayloadRange> KeyRanges;
    std::optional<NV2::TPayloadRange> OthersRange;
    std::vector<std::optional<NV2::TSubColumnPayloadHeader>> ColumnPayloadHeaders;
    std::optional<NV2::TOthersPayloadHeader> OthersPayloadHeader;

    TReadRange GetPayloadBodyRange(ui32 index, bool isColumn) const;
    const NV2::TSubColumnPayloadHeader& GetColumnPayloadHeader(ui32 index) const;

public:
    static TConclusion<TSubColumnsHeader> BuildFromMetadata(std::shared_ptr<const TSubColumnsAccessorData> metadata, ui64 payloadSize);
    bool IsSubColumnsV2() const;
    TConclusionStatus ReadPayloadHeader(bool isColumn, ui32 index, TStringBuf prefix, ui32 recordsCount);
    void FinishPayloadHeaders();
    TReadRange GetPayloadRange(ui32 index, bool isColumn) const;

    NJson::TJsonValue DebugJson() const {
        NJson::TJsonValue blobSizeColumns = NJson::JSON_ARRAY;
        for (const auto& keyColumn: AddressesProto.GetKeyColumns()) {
            blobSizeColumns.AppendValue(keyColumn.GetSize());
        }
        NJson::TJsonValue blobSizeOthers = NJson::JSON_ARRAY;
        for (const auto& otherColumn: AddressesProto.GetOtherColumns()) {
            blobSizeOthers.AppendValue(otherColumn.GetSize());
        }
        NJson::TJsonValue result = NJson::JSON_MAP;
        result.InsertValue("columns", ColumnStats.DebugJson());
        result.InsertValue("others", OtherStats.DebugJson());
        result.InsertValue("h_size", HeaderSize);
        result.InsertValue("c_size", ColumnsSize);
        result.InsertValue("o_size", OthersSize);
        result.InsertValue("blob_size_columns", blobSizeColumns);
        result.InsertValue("blob_size_others", blobSizeOthers);
        return result;
    }

    bool HasSubColumn(const TString& subColumnName) const {
        return ColumnStats.GetKeyOrPrefixIndexOptional(std::string_view(subColumnName.data(), subColumnName.size())) ||
               OtherStats.GetKeyOrPrefixIndexOptional(std::string_view(subColumnName.data(), subColumnName.size()));
    }

    TConstructorContainer GetAccessorConstructor(const ui32 colIndex, const TEncodingParams& encodingParams) const {
        return Metadata ? GetColumnPayloadHeader(colIndex).Constructor : ColumnStats.GetAccessorConstructor(colIndex, encodingParams);
    }

    std::shared_ptr<arrow::Field> GetField(const ui32 colIndex) const {
        return ColumnStats.GetField(colIndex);
    }

    TReadRange GetColumnReadRange(const ui32 idx) const {
        if (Metadata) {
            return GetPayloadBodyRange(idx, true);
        }
        YDB_LOG_VERIFY_OR_THROW(idx < (ui32)AddressesProto.GetKeyColumns().size(),
            {"count", AddressesProto.GetKeyColumns().size()},
            {"idx", idx});
        ui32 idxLocal = 0;
        ui32 predShift = 0;
        for (auto&& i : AddressesProto.GetKeyColumns()) {
            if (idxLocal == idx) {
                return TReadRange(HeaderSize + predShift, i.GetSize());
            }
            ++idxLocal;
            predShift += i.GetSize();
        }
        YDB_LOG_VERIFY_OR_THROW(false);
        return TReadRange(0, 0);
    }

    TReadRange GetOthersReadRange() const {
        if (Metadata) {
            return GetPayloadBodyRange(0, false);
        }
        return TReadRange(HeaderSize + ColumnsSize, OthersSize);
    }

    const TDictStats& GetColumnStats() const {
        return ColumnStats;
    }
    const TDictStats& GetOtherStats() const {
        return OtherStats;
    }

    const NKikimrArrowAccessorProto::TSubColumnsAccessor& GetAddressesProto() const {
        return AddressesProto;
    }

    ui32 GetHeaderSize() const {
        return HeaderSize;
    }

    ui32 GetColumnsSize() const {
        return ColumnsSize;
    }

    ui32 GetOthersSize() const {
        return OthersSize;
    }

    TSubColumnsHeader(
        TDictStats&& columnStats, TDictStats&& otherStats, NKikimrArrowAccessorProto::TSubColumnsAccessor&& proto, const ui32 headerSize)
        : ColumnStats(std::move(columnStats))
        , OtherStats(std::move(otherStats))
        , AddressesProto(std::move(proto))
        , HeaderSize(headerSize) {
        ColumnsSize = 0;
        for (ui32 i = 0; i < (ui32)AddressesProto.GetKeyColumns().size(); ++i) {
            ColumnsSize += AddressesProto.GetKeyColumns(i).GetSize();
        }
        OthersSize = 0;
        for (ui32 i = 0; i < (ui32)AddressesProto.GetOtherColumns().size(); ++i) {
            OthersSize += AddressesProto.GetOtherColumns(i).GetSize();
        }
    }

    static TSubColumnsHeader BuildEmpty() {
        static TSubColumnsHeader result =
            TSubColumnsHeader(TDictStats::BuildEmpty(), TDictStats::BuildEmpty(), NKikimrArrowAccessorProto::TSubColumnsAccessor(), 0);
        return result;

    }

    static TConclusion<TSubColumnsHeader> ReadHeader(const TString& originalData, const TChunkConstructionData& externalInfo);
};

}   // namespace NKikimr::NArrow::NAccessor::NSubColumns
