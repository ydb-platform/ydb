#pragma once
#include <ydb/core/formats/arrow/accessor/abstract/accessor.h>
#include <ydb/core/formats/arrow/accessor/plain/accessor.h>
#include <ydb/core/formats/arrow/arrow_helpers.h>

#include <ydb/library/accessor/accessor.h>
#include <ydb/library/formats/arrow/size_calcer.h>
#include <ydb/library/formats/arrow/switch/switch_type.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/array/array_base.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/record_batch.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/type_fwd.h>
#include <ydb/library/conclusion/verify/verify.h>

namespace NKikimr::NArrow {
class TColumnFilter;
}

namespace NKikimr::NArrow::NAccessor {

class TSparsedArrayChunk {
private:
    YDB_READONLY(ui32, RecordsCount, 0);
    YDB_READONLY_DEF(std::shared_ptr<arrow::RecordBatch>, Records);
    std::shared_ptr<arrow::Scalar> DefaultValue;
    std::shared_ptr<arrow::DataType> DataType;

    std::shared_ptr<arrow::Array> ColIndex;
    const ui32* RawValues = nullptr;
    ui32 NotDefaultRecordsCount = 0;
    YDB_READONLY_DEF(std::shared_ptr<arrow::UInt32Array>, UI32ColIndex);
    YDB_READONLY_DEF(std::shared_ptr<arrow::Array>, ColValue);

    class TInternalChunkInfo {
    private:
        YDB_READONLY(ui32, StartExt, 0);
        YDB_READONLY(ui32, StartInt, 0);
        YDB_READONLY(ui32, Size, 0);
        YDB_READONLY(bool, IsDefault, false);

    public:
        TInternalChunkInfo(const ui32 startExt, const ui32 startInt, const ui32 size, const bool defaultFlag)
            : StartExt(startExt)
            , StartInt(startInt)
            , Size(size)
            , IsDefault(defaultFlag)
        {
<<<<<<< HEAD
            AFL_VERIFY(Size);
=======
            YDB_LOG_VERIFY_OR_THROW(Size);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        }

        bool operator<(const TInternalChunkInfo& item) const {
            return StartExt < item.StartExt;
        }
    };
    std::vector<TInternalChunkInfo> RemapExternalToInternal;
    std::shared_ptr<arrow::Array> DefaultsArray;
    TSparsedArrayChunk(const TSparsedArrayChunk&) = default;

    TSparsedArrayChunk(const ui32 recordsCount, const TSparsedArrayChunk& original)
        : TSparsedArrayChunk(original)
    {
<<<<<<< HEAD
        AFL_VERIFY(!original.GetNotDefaultRecordsCount());
        RecordsCount = recordsCount;
        AFL_VERIFY(RemapExternalToInternal.size() == 1);
        AFL_VERIFY(RemapExternalToInternal[0].GetStartExt() == 0);
        AFL_VERIFY(RemapExternalToInternal[0].GetStartInt() == 0);
        AFL_VERIFY(RemapExternalToInternal[0].GetIsDefault());
=======
        YDB_LOG_VERIFY_OR_THROW(!original.GetNotDefaultRecordsCount());
        RecordsCount = recordsCount;
        YDB_LOG_VERIFY_OR_THROW(RemapExternalToInternal.size() == 1);
        YDB_LOG_VERIFY_OR_THROW(RemapExternalToInternal[0].GetStartExt() == 0);
        YDB_LOG_VERIFY_OR_THROW(RemapExternalToInternal[0].GetStartInt() == 0);
        YDB_LOG_VERIFY_OR_THROW(RemapExternalToInternal[0].GetIsDefault());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        RemapExternalToInternal[0] = TInternalChunkInfo(0, 0, recordsCount, true);
    }

public:
    TSparsedArrayChunk& operator=(TSparsedArrayChunk&&) noexcept = default;
    TSparsedArrayChunk(TSparsedArrayChunk&&) = default;

    void VisitValues(const IChunkedArray::TValuesSimpleVisitor& visitor) const {
        ui32 prevIndex = 0;
        for (ui32 idx = 0; idx < UI32ColIndex->length(); ++idx) {
            auto currentIndex = UI32ColIndex->Value(idx);
            for (ui32 i = prevIndex; i < currentIndex; ++i) {
                visitor(DefaultsArray);
            }
            visitor(ColValue->Slice(idx, 1));
            prevIndex = currentIndex + 1;
        }
        for (; prevIndex < RecordsCount; ++prevIndex) {
            visitor(DefaultsArray);
        }
    }

    void VisitDistinctValues(const IChunkedArray::TValuesSimpleVisitor& visitor) const {
        if (GetNotDefaultRecordsCount() < GetRecordsCount()) {
            visitor(DefaultsArray);
        }
        if (GetNotDefaultRecordsCount()) {
            visitor(ColValue);
        }
    }

    ui32 GetFinishPosition() const {
        return RecordsCount;
    }

    ui32 GetNotDefaultRecordsCount() const {
        return NotDefaultRecordsCount;
    }

    ui32 GetIndexUnsafeFast(const ui32 i) const {
        return RawValues[i];
    }

    ui32 GetFirstIndexNotDefault() const;

    TMinMax GetMinMaxScalars() const;

    std::shared_ptr<arrow::Scalar> GetScalar(const ui32 index) const;

    IChunkedArray::TLocalDataAddress GetChunk(const std::optional<IChunkedArray::TCommonChunkAddress>& chunkCurrent, const ui64 position) const;

    TSparsedArrayChunk(
        const ui32 recordsCount, const std::shared_ptr<arrow::RecordBatch>& records, const std::shared_ptr<arrow::Scalar>& defaultValue);

    ui64 GetRawSize() const;

    ui32 GetNullsCount() const {
        if (!!DefaultValue) {
            return ColValue->null_count();
        } else {
<<<<<<< HEAD
            AFL_VERIFY(GetNotDefaultRecordsCount() <= GetRecordsCount());
=======
            YDB_LOG_VERIFY_OR_THROW(GetNotDefaultRecordsCount() <= GetRecordsCount());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            return GetRecordsCount() - GetNotDefaultRecordsCount();
        }
    }
    ui32 GetValueRawBytes() const {
        return NArrow::GetArrayDataSize(ColValue);
    }

    TSparsedArrayChunk ApplyFilter(const TColumnFilter& filter) const;
    TSparsedArrayChunk Slice(const ui32 offset, const ui32 count) const;
    TSparsedArrayChunk MakeCopy(const ui32 recordsCount) const {
        return TSparsedArrayChunk(recordsCount, *this);
    }
};

class TSparsedArray: public IChunkedArray {
private:
    using TBase = IChunkedArray;
    YDB_READONLY_DEF(std::shared_ptr<arrow::Scalar>, DefaultValue);
    TSparsedArrayChunk Record;
    friend class TSparsedArrayChunk;

    virtual void DoVisitValues(const IChunkedArray::TValuesSimpleVisitor& visitor) const override {
        Record.VisitValues(visitor);
    }

    virtual void DoVisitDistinctValues(const IChunkedArray::TValuesSimpleVisitor& visitor) const override {
        Record.VisitDistinctValues(visitor);
    }

    virtual std::optional<bool> DoCheckOneValueAccessor(std::shared_ptr<arrow::Scalar>& value) const override {
        if (Record.GetNotDefaultRecordsCount()) {
            return false;
        } else {
            value = DefaultValue ? DefaultValue : arrow::MakeNullScalar(GetDataType());
            return true;
        }
    }

protected:
    virtual TMinMax DoGetMinMaxScalars() const override;

    virtual ui32 DoGetNullsCount() const override {
        return Record.GetNullsCount();
    }
    virtual std::optional<bool> DoHasNulls() const override {
        return ((!DefaultValue || !DefaultValue->is_valid) && Record.GetNotDefaultRecordsCount() < GetRecordsCount()) ||
            Record.GetColValue()->null_count() != 0;
    }
    virtual ui32 DoGetValueRawBytes() const override {
        return Record.GetValueRawBytes();
    }

    virtual std::shared_ptr<IChunkedArray> DoISlice(const ui32 offset, const ui32 count) const override {
        TBuilder builder(DefaultValue, GetDataType());
        builder.AddChunk(Record.Slice(offset, count));
        return builder.Finish();
    }

    virtual std::shared_ptr<IChunkedArray> DoApplyFilter(const TColumnFilter& filter) const override {
        TBuilder builder(DefaultValue, GetDataType());
        builder.AddChunk(Record.ApplyFilter(filter));
        return builder.Finish();
    }

    virtual TLocalDataAddress DoGetLocalData(const std::optional<TCommonChunkAddress>& chunkCurrent, const ui64 position) const override {
        return Record.GetChunk(chunkCurrent, position);
    }
    virtual std::optional<ui64> DoGetRawSize() const override {
        return Record.GetRawSize();
    }

    TSparsedArray(TSparsedArrayChunk&& data, const std::shared_ptr<arrow::Scalar>& defaultValue, const std::shared_ptr<arrow::DataType>& type)
        : TBase(data.GetRecordsCount(), EType::SparsedArray, type)
        , DefaultValue(defaultValue)
        , Record(std::move(data))
    {
    }

    static ui32 GetLastIndex(const std::shared_ptr<arrow::RecordBatch>& batch);

    static std::shared_ptr<arrow::Schema> BuildSchema(const std::shared_ptr<arrow::DataType>& typePtr) {
        std::shared_ptr<arrow::Schema> result;
        NArrow::SwitchType(typePtr->id(), [&](const auto& /*type*/) {
            static const std::shared_ptr<arrow::Schema> schemaResult = [&]() {
                std::vector<std::shared_ptr<arrow::Field>> fields = { std::make_shared<arrow::Field>("index", arrow::uint32()),
                    std::make_shared<arrow::Field>("value", typePtr) };
                return std::make_shared<arrow::Schema>(fields);
            }();
            result = schemaResult;
            return true;
        });
<<<<<<< HEAD
        AFL_VERIFY(result);
=======
        YDB_LOG_VERIFY_OR_THROW(result);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        return result;
    }

    static TSparsedArrayChunk MakeDefaultChunk(
        const std::shared_ptr<arrow::Scalar>& defaultValue, const std::shared_ptr<arrow::DataType>& type, const ui32 recordsCount);

public:
    static EType GetTypeStatic() {
        return EType::SparsedArray;
    }

    virtual void Reallocate() override;

    static std::shared_ptr<TSparsedArray> BuildFalseArrayUI8(const ui32 recordsCount) {
        static const std::shared_ptr<TSparsedArray> preResult(
            new NAccessor::TSparsedArray(std::make_shared<arrow::UInt8Scalar>(0), arrow::uint8(), 1));
        return std::shared_ptr<NAccessor::TSparsedArray>(
            new NAccessor::TSparsedArray(preResult->Record.MakeCopy(recordsCount), preResult->DefaultValue, preResult->GetDataType()));
    }

    static std::shared_ptr<TSparsedArray> BuildTrueArrayUI8(const ui32 recordsCount) {
        static const std::shared_ptr<TSparsedArray> preResult(
            new NAccessor::TSparsedArray(std::make_shared<arrow::UInt8Scalar>(1), arrow::uint8(), 1));
        return std::shared_ptr<NAccessor::TSparsedArray>(
            new NAccessor::TSparsedArray(preResult->Record.MakeCopy(recordsCount), preResult->DefaultValue, preResult->GetDataType()));
    }

    static std::shared_ptr<TSparsedArray> Make(const IChunkedArray& defaultArray, const std::shared_ptr<arrow::Scalar>& defaultValue);

    TSparsedArray(const std::shared_ptr<arrow::Scalar>& defaultValue, const std::shared_ptr<arrow::DataType>& type, const ui32 recordsCount)
        : TBase(recordsCount, EType::SparsedArray, type)
        , DefaultValue(defaultValue)
        , Record(MakeDefaultChunk(defaultValue, type, recordsCount))
    {
    }

    const TSparsedArrayChunk& GetSparsedChunk(const ui64 position) const {
<<<<<<< HEAD
        AFL_VERIFY(position < Record.GetRecordsCount());
=======
        YDB_LOG_VERIFY_OR_THROW(position < Record.GetRecordsCount());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        return Record;
    }

    const TSparsedArrayChunk& GetSparsedChunk() const {
        return Record;
    }

    virtual std::shared_ptr<arrow::Scalar> DoGetScalar(const ui32 index) const override {
        return Record.GetScalar(index);
    }

    std::shared_ptr<arrow::RecordBatch> GetRecordBatchVerified() const {
        return Record.GetRecords();
    }

    class TSparsedBuilderBase {
    private:
        std::unique_ptr<arrow::ArrayBuilder> IndexBuilder;
        std::unique_ptr<arrow::ArrayBuilder> ValueBuilder;
        const std::shared_ptr<arrow::DataType> ValueType;
        const std::shared_ptr<arrow::Scalar> DefaultValue;
        std::optional<ui32> LastRecordIndex;

        void AdvanceRecordIndex(const ui32 recordIndex) {
            if (LastRecordIndex) {
<<<<<<< HEAD
                AFL_VERIFY(*LastRecordIndex < recordIndex)("last", LastRecordIndex)("index", recordIndex);
=======
                YDB_LOG_VERIFY_OR_THROW(*LastRecordIndex < recordIndex,
                    {"last", LastRecordIndex},
                    {"index", recordIndex});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            }
            LastRecordIndex = recordIndex;
        }

    protected:
        arrow::ArrayBuilder& GetValueBuilder() {
            return *ValueBuilder;
        }

        template <class TAppender>
        void AddAt(const ui32 recordIndex, const TAppender& append) {
            AdvanceRecordIndex(recordIndex);
<<<<<<< HEAD
            AFL_VERIFY(NArrow::Append<arrow::UInt32Type>(*IndexBuilder, recordIndex));
=======
            YDB_LOG_VERIFY_OR_THROW(NArrow::Append<arrow::UInt32Type>(*IndexBuilder, recordIndex));
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            append(*ValueBuilder);
        }

    public:
        TSparsedBuilderBase(std::unique_ptr<arrow::ArrayBuilder> valueBuilder, const std::shared_ptr<arrow::DataType>& valueType,
            const std::shared_ptr<arrow::Scalar>& defaultValue, const ui32 reserveItems)
            : IndexBuilder(NArrow::MakeBuilder(arrow::uint32(), reserveItems, 0))
            , ValueBuilder(std::move(valueBuilder))
            , ValueType(valueType)
            , DefaultValue(defaultValue)
        {
<<<<<<< HEAD
            AFL_VERIFY(!!ValueBuilder);
=======
            YDB_LOG_VERIFY_OR_THROW(!!ValueBuilder);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        }

        void AddNull(const ui32 recordIndex) {
            AdvanceRecordIndex(recordIndex);
            if (!!DefaultValue && DefaultValue->type->id() != arrow::null()->id()) {
<<<<<<< HEAD
                AFL_VERIFY(NArrow::Append<arrow::UInt32Type>(*IndexBuilder, recordIndex));
                TStatusValidator::Validate(ValueBuilder->AppendNull());
=======
                YDB_LOG_VERIFY_OR_THROW(NArrow::Append<arrow::UInt32Type>(*IndexBuilder, recordIndex));
                TStatusValidator::ValidateOrThrow(ValueBuilder->AppendNull());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            }
        }

        std::shared_ptr<IChunkedArray> Finish(const ui32 recordsCount) {
            TBuilder builder(DefaultValue, ValueType);
            builder.AddChunk(recordsCount, NArrow::FinishBuilder(std::move(IndexBuilder)), NArrow::FinishBuilder(std::move(ValueBuilder)));
            return builder.Finish();
        }
    };

    template <class TDataType>
    class TSparsedBuilder: public TSparsedBuilderBase {
    public:
        TSparsedBuilder(const std::shared_ptr<arrow::Scalar>& defaultValue, const ui32 reserveItems, const ui32 reserveData)
            : TSparsedBuilderBase(NArrow::MakeBuilder(arrow::TypeTraits<TDataType>::type_singleton(), reserveItems, reserveData),
                  arrow::TypeTraits<TDataType>::type_singleton(), defaultValue, reserveItems) {
        }

        void AddRecord(const ui32 recordIndex, const std::string_view value) {
            AddAt(recordIndex, [&](arrow::ArrayBuilder& builder) {
<<<<<<< HEAD
                AFL_VERIFY(NArrow::Append<TDataType>(builder, arrow::util::string_view(value.data(), value.size())));
=======
                YDB_LOG_VERIFY_OR_THROW(NArrow::Append<TDataType>(builder, arrow::util::string_view(value.data(), value.size())));
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            });
        }
    };

    static TSparsedBuilder<arrow::BinaryType> MakeBuilderBinary(const ui32 reserveItems = 0, const ui32 reserveData = 0) {
        return TSparsedBuilder<arrow::BinaryType>(nullptr, reserveItems, reserveData);
    }

    static TSparsedBuilder<arrow::StringType> MakeBuilderUtf8(const ui32 reserveItems = 0, const ui32 reserveData = 0) {
        return TSparsedBuilder<arrow::StringType>(nullptr, reserveItems, reserveData);
    }

    class TBuilder {
    private:
        ui32 RecordsCount = 0;
        std::vector<TSparsedArrayChunk> Chunks;
        std::shared_ptr<arrow::Scalar> DefaultValue;
        std::shared_ptr<arrow::DataType> Type;

    public:
        TBuilder(const std::shared_ptr<arrow::Scalar>& defaultValue, const std::shared_ptr<arrow::DataType>& type)
            : DefaultValue(defaultValue)
            , Type(type)
        {
        }

        void AddChunk(const ui32 recordsCount, const std::shared_ptr<arrow::RecordBatch>& data);
        void AddChunk(const ui32 recordsCount, const std::shared_ptr<arrow::Array>& indexes, const std::shared_ptr<arrow::Array>& values);
        void AddChunk(TSparsedArrayChunk&& chunk) {
            RecordsCount += chunk.GetRecordsCount();
            Chunks.emplace_back(std::move(chunk));
<<<<<<< HEAD
            AFL_VERIFY(Chunks.size() == 1);
        }

        std::shared_ptr<TSparsedArray> Finish() {
            AFL_VERIFY(Chunks.size() == 1);
=======
            YDB_LOG_VERIFY_OR_THROW(Chunks.size() == 1);
        }

        std::shared_ptr<TSparsedArray> Finish() {
            YDB_LOG_VERIFY_OR_THROW(Chunks.size() == 1);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            return std::shared_ptr<TSparsedArray>(new TSparsedArray(std::move(Chunks.front()), DefaultValue, Type));
        }
    };
};

}   // namespace NKikimr::NArrow::NAccessor
