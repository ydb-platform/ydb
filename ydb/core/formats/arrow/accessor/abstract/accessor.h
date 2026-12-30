#pragma once

#include "common.h"
#include "minmax_utils.h"

#include <ydb/library/accessor/accessor.h>
#include <ydb/library/accessor/validator.h>
#include <ydb/library/formats/arrow/splitter/similar_packer.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/array/array_base.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/chunked_array.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/scalar.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/type.h>
#include <library/cpp/json/writer/json_value.h>
#include <util/string/builder.h>
#include <ydb/library/conclusion/verify/verify.h>

namespace NKikimr::NScheme {
class TTypeInfo;
}

namespace NKikimr::NArrow::NSerialization {
class ISerializer;
}

namespace NKikimr::NArrow {
class TColumnFilter;

}

namespace NKikimr::NArrow::NAccessor {

class TColumnLoader;
class IChunkedArray;

class TChunkedArraySerialized {
private:
    YDB_READONLY_DEF(std::shared_ptr<IChunkedArray>, Array);
    YDB_READONLY_DEF(TString, SerializedData);

public:
    TChunkedArraySerialized(const std::shared_ptr<IChunkedArray>& array, const TString& serializedData);
};

class IChunkedArray {
public:
    // PERSISTENT ENUM!!. DONT CHANGE ELEMENT'S IDS
    enum class EType: ui8 {
        Undefined = 0,
        Array = 1,
        ChunkedArray = 2,
        SerializedChunkedArray = 3,
        CompositeChunkedArray = 4,
        SparsedArray = 5,
        SubColumnsArray = 6,
        SubColumnsPartialArray = 7,
        Dictionary = 8
    };

    using TValuesSimpleVisitor = std::function<void(std::shared_ptr<arrow::Array>)>;

    class TCommonChunkAddress {
    private:
        YDB_READONLY(ui64, StartPosition, 0);
        YDB_READONLY(ui64, FinishPosition, 0);
        YDB_READONLY(ui64, ChunkIndex, 0);

    public:
        TString DebugString() const {
            return TStringBuilder() << "start=" << StartPosition << ";"
                                    << "chunk_index=" << ChunkIndex << ";"
                                    << "finish=" << FinishPosition << ";"
                                    << "size=" << FinishPosition - StartPosition << ";";
        }

        ui64 GetLength() const {
            return FinishPosition - StartPosition;
        }

        bool Contains(const ui64 position) const {
            return position >= StartPosition && position < FinishPosition;
        }

        TCommonChunkAddress(const ui64 start, const ui64 finish, const ui64 index)
            : StartPosition(start)
            , FinishPosition(finish)
            , ChunkIndex(index)
        {
<<<<<<< HEAD
            AFL_VERIFY(FinishPosition > StartPosition);
=======
            YDB_LOG_VERIFY_OR_THROW(FinishPosition > StartPosition);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        }
    };

    class TAddressChain {
    private:
        YDB_READONLY_DEF(std::deque<TCommonChunkAddress>, Addresses);
        YDB_READONLY(ui32, GlobalStartPosition, 0);
        YDB_READONLY(ui32, GlobalFinishPosition, 0);

    public:
        TAddressChain() = default;

        ui32 GetSize() const {
            return Addresses.size();
        }

        ui32 GetLocalIndex(const ui32 global) const {
<<<<<<< HEAD
            AFL_VERIFY(Contains(global))("pos", global)("start", GlobalStartPosition);
=======
            YDB_LOG_VERIFY_OR_THROW(Contains(global),
                {"pos", global},
                {"start", GlobalStartPosition});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            return global - GlobalStartPosition;
        }

        ui32 GetGlobalIndex(const ui32 local) const {
            return local + GlobalStartPosition;
        }

        bool Contains(const ui32 position) const {
            return GlobalStartPosition <= position && position < GlobalFinishPosition;
        }

        const TCommonChunkAddress& GetAddress(const ui32 index) const {
<<<<<<< HEAD
            AFL_VERIFY(index < Addresses.size());
=======
            YDB_LOG_VERIFY_OR_THROW(index < Addresses.size());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            return Addresses[index];
        }

        void Add(const TCommonChunkAddress& address) {
            if (Addresses.size()) {
<<<<<<< HEAD
                AFL_VERIFY(address.GetFinishPosition() <= Addresses.back().GetLength());
=======
                YDB_LOG_VERIFY_OR_THROW(address.GetFinishPosition() <= Addresses.back().GetLength());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            }
            Addresses.emplace_back(address);
            GlobalStartPosition += address.GetStartPosition();
            GlobalFinishPosition = GlobalStartPosition + address.GetLength();
        }

        const TCommonChunkAddress& GetLastAddress() const {
<<<<<<< HEAD
            AFL_VERIFY(Addresses.size());
=======
            YDB_LOG_VERIFY_OR_THROW(Addresses.size());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            return Addresses.back();
        }

        TString DebugString() const {
            TStringBuilder sb;
            sb << "start=" << GlobalStartPosition << ";finish=" << GlobalFinishPosition << ";addresses_count=" << Addresses.size() << ";";
            for (auto&& i : Addresses) {
                sb << "addresses=" << i.DebugString() << ";";
            }
            return sb;
        }
    };

    class TFullChunkedArrayAddress {
    private:
        YDB_READONLY_DEF(std::shared_ptr<IChunkedArray>, Array);
        YDB_ACCESSOR_DEF(TAddressChain, Address);

    public:
        TFullChunkedArrayAddress(const std::shared_ptr<IChunkedArray>& arr, TAddressChain&& address)
            : Array(arr)
            , Address(std::move(address))
        {
<<<<<<< HEAD
            AFL_VERIFY(Address.GetSize());
            AFL_VERIFY(Array);
            AFL_VERIFY(Array->GetRecordsCount());
=======
            YDB_LOG_VERIFY_OR_THROW(Address.GetSize());
            YDB_LOG_VERIFY_OR_THROW(Array);
            YDB_LOG_VERIFY_OR_THROW(Array->GetRecordsCount());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        }
    };

    class TLocalChunkedArrayAddress {
    private:
        YDB_READONLY_DEF(std::shared_ptr<IChunkedArray>, Array);
        TCommonChunkAddress Address;

    public:
        const TCommonChunkAddress& GetAddress() const {
            return Address;
        }

        TLocalChunkedArrayAddress(const std::shared_ptr<IChunkedArray>& arr, const TCommonChunkAddress& address)
            : Array(arr)
            , Address(address)
        {
<<<<<<< HEAD
            AFL_VERIFY(arr);
            AFL_VERIFY(address.GetLength() == (ui32)arr->GetRecordsCount());
=======
            YDB_LOG_VERIFY_OR_THROW(arr);
            YDB_LOG_VERIFY_OR_THROW(address.GetLength() == (ui32)arr->GetRecordsCount());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        }

        TLocalChunkedArrayAddress(const std::shared_ptr<IChunkedArray>& arr, const ui32 start, const ui32 chunkIdx)
            : Array(arr)
            , Address(TCommonChunkAddress(start, start + TValidator::CheckNotNull(arr)->GetRecordsCount(), chunkIdx))
        {
        }
    };

    class TFullDataAddress {
    private:
        YDB_READONLY_DEF(std::shared_ptr<arrow::Array>, Array);
        YDB_ACCESSOR_DEF(TAddressChain, Address);

    public:
        TString DebugString(const ui64 position, const NKikimr::NScheme::TTypeInfo* logicalType = nullptr) const;

        std::shared_ptr<arrow::Array> CopyRecord(const ui64 recordIndex) const;

        std::partial_ordering Compare(const ui64 position, const TFullDataAddress& item, const ui64 itemPosition) const;

        TFullDataAddress(const std::shared_ptr<arrow::Array>& arr, TAddressChain&& address)
            : Array(arr)
            , Address(std::move(address))
        {
<<<<<<< HEAD
            AFL_VERIFY(Array);
            AFL_VERIFY(Address.GetSize());
=======
            YDB_LOG_VERIFY_OR_THROW(Array);
            YDB_LOG_VERIFY_OR_THROW(Address.GetSize());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        }
    };

    class TLocalDataAddress {
    private:
        YDB_READONLY_DEF(std::shared_ptr<arrow::Array>, Array);
        TCommonChunkAddress Address;

    public:
        void Reallocate();

        const TCommonChunkAddress& GetAddress() const {
            return Address;
        }

        TLocalDataAddress(const std::shared_ptr<arrow::Array>& arr, const ui32 start, const ui32 chunkIdx)
            : Array(arr)
            , Address(start, start + TValidator::CheckNotNull(arr)->length(), chunkIdx)
        {
        }

        TLocalDataAddress(const std::shared_ptr<arrow::Array>& arr, const TCommonChunkAddress& address)
            : Array(arr)
            , Address(address)
        {
<<<<<<< HEAD
            AFL_VERIFY(address.GetLength() == (ui32)arr->length());
=======
            YDB_LOG_VERIFY_OR_THROW(address.GetLength() == (ui32)arr->length());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        }
    };

    class TAddress {
    private:
        YDB_READONLY_DEF(std::shared_ptr<arrow::Array>, Array);
        YDB_READONLY(ui64, Position, 0);

    public:
        bool NextPosition() {
            if (Position + 1 < (ui32)Array->length()) {
                ++Position;
                return true;
            }
            return false;
        }

        TAddress(const std::shared_ptr<arrow::Array>& arr, const ui64 position)
            : Array(arr)
            , Position(position)
        {
<<<<<<< HEAD
            AFL_VERIFY(!!Array);
            AFL_VERIFY(position < (ui32)Array->length());
=======
            YDB_LOG_VERIFY_OR_THROW(!!Array);
            YDB_LOG_VERIFY_OR_THROW(position < (ui32)Array->length());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        }

        const std::partial_ordering Compare(const TAddress& item) const;
    };

private:
    YDB_READONLY_DEF(std::shared_ptr<arrow::DataType>, DataType);
    YDB_READONLY(ui64, RecordsCount, 0);
    YDB_READONLY(EType, Type, EType::Undefined);
    virtual NJson::TJsonValue DoDebugJson() const {
        NJson::TJsonValue result = NJson::JSON_MAP;
        result.InsertValue("data", GetChunkedArray()->ToString());
        return result;
    }
    virtual std::optional<ui64> DoGetRawSize() const = 0;
    virtual std::shared_ptr<arrow::Scalar> DoGetScalar(const ui32 index) const = 0;
    virtual std::optional<bool> DoCheckOneValueAccessor(std::shared_ptr<arrow::Scalar>& /*value*/) const {
        return std::nullopt;
    }

    virtual TLocalChunkedArrayAddress DoGetLocalChunkedArray(
        const std::optional<TCommonChunkAddress>& /*chunkCurrent*/, const ui64 /*position*/) const {
<<<<<<< HEAD
        AFL_VERIFY(false);
=======
        YDB_LOG_VERIFY_OR_THROW(false);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        return TLocalChunkedArrayAddress(nullptr, 0, 0);
    }
    virtual TLocalDataAddress DoGetLocalData(const std::optional<TCommonChunkAddress>& chunkCurrent, const ui64 position) const = 0;
    virtual std::shared_ptr<IChunkedArray> DoISlice(const ui32 offset, const ui32 count) const = 0;
    virtual ui32 DoGetNullsCount() const = 0;
    virtual ui32 DoGetValueRawBytes() const = 0;
    virtual std::shared_ptr<IChunkedArray> DoApplyFilter(const TColumnFilter& filter) const;
    virtual void DoVisitValues(const TValuesSimpleVisitor& visitor) const = 0;
    virtual void DoVisitDistinctValues(const TValuesSimpleVisitor& visitor) const {
        DoVisitValues(visitor);
    }

protected:
    virtual std::shared_ptr<arrow::ChunkedArray> GetChunkedArrayTrivial() const;

    std::shared_ptr<arrow::Schema> GetArraySchema() const {
        const arrow::FieldVector fields = { std::make_shared<arrow::Field>("val", GetDataType()) };
        return std::make_shared<arrow::Schema>(fields);
    }

    TLocalChunkedArrayAddress GetLocalChunkedArray(const std::optional<TCommonChunkAddress>& chunkCurrent, const ui64 position) const {
        return DoGetLocalChunkedArray(chunkCurrent, position);
    }
    virtual TMinMax DoGetMinMaxScalars() const = 0;

    template <class TCurrentPosition, class TChunkAccessor>
    void SelectChunk(const std::optional<TCurrentPosition>& chunkCurrent, const ui64 position, const TChunkAccessor& accessor) const {
        if (!chunkCurrent || chunkCurrent->GetStartPosition() <= position) {
            ui32 startIndex = 0;
            ui64 idx = 0;
            if (chunkCurrent) {
                if (position < chunkCurrent->GetFinishPosition()) {
                    return accessor.OnArray(chunkCurrent->GetChunkIndex(), chunkCurrent->GetStartPosition());
                } else if (position == chunkCurrent->GetFinishPosition() && chunkCurrent->GetChunkIndex() + 1 < accessor.GetChunksCount()) {
                    return accessor.OnArray(chunkCurrent->GetChunkIndex() + 1, position);
                }
<<<<<<< HEAD
                AFL_VERIFY(chunkCurrent->GetChunkIndex() < accessor.GetChunksCount());
=======
                YDB_LOG_VERIFY_OR_THROW(chunkCurrent->GetChunkIndex() < accessor.GetChunksCount());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
                startIndex = chunkCurrent->GetChunkIndex();
                idx = chunkCurrent->GetStartPosition();
            }
            for (ui32 i = startIndex; i < accessor.GetChunksCount(); ++i) {
                const ui64 nextIdx = idx + accessor.GetChunkLength(i);
                if (idx <= position && position < nextIdx) {
                    return accessor.OnArray(i, idx);
                }
                idx = nextIdx;
            }
        } else {
<<<<<<< HEAD
            AFL_VERIFY(chunkCurrent->GetChunkIndex() > 0);
=======
            YDB_LOG_VERIFY_OR_THROW(chunkCurrent->GetChunkIndex() > 0);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            if (position + 1 == chunkCurrent->GetStartPosition()) {
                const ui32 chunkIndex = chunkCurrent->GetChunkIndex() - 1;
                return accessor.OnArray(chunkIndex, chunkCurrent->GetStartPosition() - accessor.GetChunkLength(chunkIndex));
            }

            ui64 idx = chunkCurrent->GetStartPosition();
            for (i32 i = chunkCurrent->GetChunkIndex() - 1; i >= 0; --i) {
<<<<<<< HEAD
                AFL_VERIFY(idx >= accessor.GetChunkLength(i))("idx", idx)("length", accessor.GetChunkLength(i));
=======
                YDB_LOG_VERIFY_OR_THROW(idx >= accessor.GetChunkLength(i),
                    {"idx", idx},
                    {"length", accessor.GetChunkLength(i)});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
                const ui64 nextIdx = idx - accessor.GetChunkLength(i);
                if (nextIdx <= position && position < idx) {
                    return accessor.OnArray(i, nextIdx);
                }
                idx = nextIdx;
            }
        }
        TStringBuilder sb;
        ui64 recordsCountChunks = 0;
        for (ui32 i = 0; i < accessor.GetChunksCount(); ++i) {
            sb << accessor.GetChunkLength(i) << ",";
            recordsCountChunks += accessor.GetChunkLength(i);
        }
        TStringBuilder chunkCurrentInfo;
        if (chunkCurrent) {
            chunkCurrentInfo << chunkCurrent->DebugString();
        }
<<<<<<< HEAD
        AFL_VERIFY(recordsCountChunks == GetRecordsCount())("pos", position)("count", GetRecordsCount())("chunks_map", sb)(
            "chunk_current", chunkCurrentInfo)("chunks_count", recordsCountChunks);
        AFL_VERIFY(false)("pos", position)("count", GetRecordsCount())("chunks_map", sb)("chunk_current", chunkCurrentInfo);
=======
        YDB_LOG_VERIFY_OR_THROW(recordsCountChunks == GetRecordsCount(),
            {"pos", position},
            {"count", GetRecordsCount()},
            {"chunksMap", sb},
            {"chunkCurrent", chunkCurrentInfo},
            {"chunksCount", recordsCountChunks});
        YDB_LOG_VERIFY_OR_THROW(false,
            {"pos", position},
            {"count", GetRecordsCount()},
            {"chunksMap", sb},
            {"chunkCurrent", chunkCurrentInfo});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    }

    virtual std::shared_ptr<arrow::ChunkedArray> DoGetChunkedArray(const TColumnConstructionContext& context) const;

public:
    std::shared_ptr<IChunkedArray> ApplyFilter(const TColumnFilter& filter, const std::shared_ptr<IChunkedArray>& selfPtr) const;

    virtual bool HasWholeDataVolume() const {
        return true;
    }

    // nullopt: no check available; false: has more than one value; true: all rows have one value.
    // Only on true the value is defined: it is non-null and may be an Arrow NULL scalar.
    // NULL is considered a distinct value.
    std::optional<bool> CheckOneValueAccessor(std::shared_ptr<arrow::Scalar>& value) const {
        const auto result = DoCheckOneValueAccessor(value);
        if (result && *result) {
<<<<<<< HEAD
            AFL_VERIFY(value);
=======
            YDB_LOG_VERIFY_OR_THROW(value);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        }
        return result;
    }

    virtual bool HasSubColumnData(const TString& /*subColumnName*/) const {
        return true;
    }

    virtual void Reallocate() {
    }

    void VisitValues(const TValuesSimpleVisitor& visitor) const {
        DoVisitValues(visitor);
    }

    // Optimized version of VisitValues for consumers that do not care about order, positions, nulls and duplicate
    // multiplicity. For implementations that do not have an optimized version it is the same as VisitValues.
    void VisitDistinctValues(const TValuesSimpleVisitor& visitor) const {
        DoVisitDistinctValues(visitor);
    }

    template <class TResult, class TActor>
    static std::optional<TResult> VisitDataOwners(const std::shared_ptr<IChunkedArray>& arr, const TActor& actor) {
<<<<<<< HEAD
        AFL_VERIFY(arr);
=======
        YDB_LOG_VERIFY_OR_THROW(arr);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        std::optional<IChunkedArray::TFullChunkedArrayAddress> arrCurrent;
        for (ui32 currentIndex = 0; currentIndex < arr->GetRecordsCount();) {
            arrCurrent = arr->GetArray(arrCurrent, currentIndex, arr);
            auto result = actor(arrCurrent->GetArray());
            if (result) {
                return result;
            }
            currentIndex = currentIndex + arrCurrent->GetArray()->GetRecordsCount();
        }
        return std::nullopt;
    }

    NJson::TJsonValue DebugJson() const {
        NJson::TJsonValue result = NJson::JSON_MAP;
        result.InsertValue("type", ::ToString(Type));
        result.InsertValue("records_count", RecordsCount);
        result.InsertValue("internal", DoDebugJson());
        return result;
    }

    ui32 GetNullsCount() const {
        return DoGetNullsCount();
    }

    ui32 GetValueRawBytes() const {
        return DoGetValueRawBytes();
    }

    TLocalDataAddress GetLocalData(const std::optional<TCommonChunkAddress>& chunkCurrent, const ui64 position) const {
<<<<<<< HEAD
        AFL_VERIFY(position < GetRecordsCount())("position", position)("records_count", GetRecordsCount());
=======
        YDB_LOG_VERIFY_OR_THROW(position < GetRecordsCount(),
            {"position", position},
            {"recordsCount", GetRecordsCount()});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        return DoGetLocalData(chunkCurrent, position);
    }

    class TReader {
    private:
        std::shared_ptr<IChunkedArray> ChunkedArray;
        mutable std::optional<TFullDataAddress> CurrentChunkAddress;

    public:
        TReader(const std::shared_ptr<IChunkedArray>& data)
            : ChunkedArray(data)
        {
<<<<<<< HEAD
            AFL_VERIFY(ChunkedArray);
=======
            YDB_LOG_VERIFY_OR_THROW(ChunkedArray);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        }

        ui64 GetRecordsCount() const {
            return ChunkedArray->GetRecordsCount();
        }

        TAddress GetReadChunk(const ui64 position) const;
        static std::partial_ordering CompareColumns(
            const std::vector<TReader>& l, const ui64 lPosition, const std::vector<TReader>& r, const ui64 rPosition);
        void AppendPositionTo(arrow::ArrayBuilder& builder, const ui64 position, ui64* recordSize) const;
        std::shared_ptr<arrow::Array> CopyRecord(const ui64 recordIndex) const;
        TString DebugString(const ui32 position) const;
    };

    std::shared_ptr<arrow::Scalar> GetScalar(const ui32 index) const {
<<<<<<< HEAD
        AFL_VERIFY(index < GetRecordsCount());
=======
        YDB_LOG_VERIFY_OR_THROW(index < GetRecordsCount());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        return DoGetScalar(index);
    }

    template <class TSerializer>
    std::vector<TChunkedArraySerialized> SplitBySizes(
        const TSerializer& serialize, const TString& fullSerializedData, const std::vector<ui64>& splitSizes) {
        const std::vector<ui32> recordsCount = NSplitter::TSimilarPacker::SizesToRecordsCount(GetRecordsCount(), fullSerializedData, splitSizes);
        std::vector<TChunkedArraySerialized> result;
        ui32 currentStartIndex = 0;
        for (auto&& i : recordsCount) {
            std::shared_ptr<IChunkedArray> slice = ISlice(currentStartIndex, i);
            result.emplace_back(slice, serialize(slice));
            currentStartIndex += i;
        }
        return result;
    }

    std::shared_ptr<arrow::Scalar> GetMaxScalar() const {
<<<<<<< HEAD
        AFL_VERIFY(GetRecordsCount());
=======
        YDB_LOG_VERIFY_OR_THROW(GetRecordsCount());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        return GetMinMaxScalars().Max();
    }

    TMinMax GetMinMaxScalars() const {
<<<<<<< HEAD
        AFL_VERIFY(GetRecordsCount());
=======
        YDB_LOG_VERIFY_OR_THROW(GetRecordsCount());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        return DoGetMinMaxScalars();
    }

    std::optional<ui64> GetRawSize() const {
        return DoGetRawSize();
    }

    ui64 GetRawSizeVerified() const {
        auto result = GetRawSize();
<<<<<<< HEAD
        AFL_VERIFY(result);
=======
        YDB_LOG_VERIFY_OR_THROW(result);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        return *result;
    }

    std::shared_ptr<arrow::ChunkedArray> GetChunkedArray(
        const TColumnConstructionContext& context = Default<TColumnConstructionContext>()) const;
    virtual ~IChunkedArray() = default;

    std::shared_ptr<arrow::ChunkedArray> Slice(const ui32 offset, const ui32 count) const;
    std::shared_ptr<IChunkedArray> ISlice(const ui32 offset, const ui32 count) const {
<<<<<<< HEAD
        AFL_VERIFY(offset + count <= GetRecordsCount())("offset", offset)("count", count)("records", GetRecordsCount());
        auto result = DoISlice(offset, count);
        AFL_VERIFY(result);
        AFL_VERIFY(result->GetRecordsCount() == count)("records", result->GetRecordsCount())("count", count);
=======
        YDB_LOG_VERIFY_OR_THROW(offset + count <= GetRecordsCount(),
            {"offset", offset},
            {"count", count},
            {"records", GetRecordsCount()});
        auto result = DoISlice(offset, count);
        YDB_LOG_VERIFY_OR_THROW(result);
        YDB_LOG_VERIFY_OR_THROW(result->GetRecordsCount() == count,
            {"records", result->GetRecordsCount()},
            {"count", count});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        return result;
    }

    bool IsDataOwner() const {
        switch (Type) {
            case EType::SparsedArray:
            case EType::ChunkedArray:
            case EType::SubColumnsArray:
            case EType::SubColumnsPartialArray:
            case EType::Array:
            case EType::Dictionary:
                return true;
            case EType::Undefined:
<<<<<<< HEAD
                AFL_VERIFY(false);
=======
                YDB_LOG_VERIFY_OR_THROW(false);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            case EType::SerializedChunkedArray:
            case EType::CompositeChunkedArray:
                return false;
        };
    }

    TFullChunkedArrayAddress GetArray(
        const std::optional<TAddressChain>& chunkCurrent, const ui64 position, const std::shared_ptr<IChunkedArray>& selfPtr) const;

    TFullDataAddress GetChunk(const std::optional<TFullDataAddress>& chunkCurrent, const ui64 position) const {
        if (chunkCurrent) {
            return GetChunk(chunkCurrent->GetAddress(), position);
        } else {
            return GetChunk(std::optional<TAddressChain>(), position);
        }
    }

    TFullDataAddress GetChunkSlow(const ui64 position) const {
        return GetChunk(std::optional<TAddressChain>(), position);
    }

    TFullChunkedArrayAddress GetArray(
        const std::optional<TFullChunkedArrayAddress>& chunkCurrent, const ui64 position, const std::shared_ptr<IChunkedArray>& selfPtr) const {
        if (chunkCurrent) {
            return GetArray(chunkCurrent->GetAddress(), position, selfPtr);
        } else {
            return GetArraySlow(position, selfPtr);
        }
    }

    TFullChunkedArrayAddress GetArraySlow(const ui64 position, const std::shared_ptr<IChunkedArray>& selfPtr) const {
        return GetArray(std::optional<TAddressChain>(), position, selfPtr);
    }

    TFullDataAddress GetChunk(const std::optional<TAddressChain>& chunkCurrent, const ui64 position) const;

    IChunkedArray(const ui64 recordsCount, const EType type, const std::shared_ptr<arrow::DataType>& dataType)
        : DataType(dataType)
        , RecordsCount(recordsCount)
        , Type(type)
    {
    }
};

}   // namespace NKikimr::NArrow::NAccessor
