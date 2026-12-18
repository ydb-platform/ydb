#pragma once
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
    const ui32 HeaderSize;
    ui32 ColumnsSize = 0;
    ui32 OthersSize = 0;

public:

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
        return ColumnStats.GetAccessorConstructor(colIndex, encodingParams);
    }

    std::shared_ptr<arrow::Field> GetField(const ui32 colIndex) const {
        return ColumnStats.GetField(colIndex);
    }

    TReadRange GetColumnReadRange(const ui32 idx) const {
<<<<<<< HEAD
        AFL_VERIFY(idx < (ui32)AddressesProto.GetKeyColumns().size())("count", AddressesProto.GetKeyColumns().size())("idx", idx);
=======
        YDB_LOG_VERIFY_OR_THROW(idx < (ui32)AddressesProto.GetKeyColumns().size(),
            {"count", AddressesProto.GetKeyColumns().size()},
            {"idx", idx});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        ui32 idxLocal = 0;
        ui32 predShift = 0;
        for (auto&& i : AddressesProto.GetKeyColumns()) {
            if (idxLocal == idx) {
                return TReadRange(HeaderSize + predShift, i.GetSize());
            }
            ++idxLocal;
            predShift += i.GetSize();
        }
<<<<<<< HEAD
        AFL_VERIFY(false);
=======
        YDB_LOG_VERIFY_OR_THROW(false);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        return TReadRange(0, 0);
    }

    TReadRange GetOthersReadRange() const {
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
