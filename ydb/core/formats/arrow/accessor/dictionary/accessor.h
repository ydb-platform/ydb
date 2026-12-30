#pragma once
#include <ydb/core/formats/arrow/accessor/abstract/accessor.h>
#include <ydb/core/formats/arrow/arrow_helpers.h>

#include <library/cpp/json/writer/json_value.h>
#include <ydb/library/formats/arrow/arrow_helpers.h>
#include <ydb/library/formats/arrow/size_calcer.h>
#include <ydb/library/formats/arrow/switch/switch_type.h>
#include <ydb/library/formats/arrow/validation/validation.h>
#include <ydb/library/conclusion/verify/verify.h>

namespace NKikimr::NArrow::NAccessor {

class TDictionaryArray: public IChunkedArray {
private:
    using TBase = IChunkedArray;
    std::shared_ptr<arrow::Array> ArrayDictionary;
    std::shared_ptr<arrow::Array> ArrayPositions;

    virtual void DoVisitValues(const TValuesSimpleVisitor& visitor) const override {
        visitor(DoGetLocalData(std::nullopt, 0).GetArray());
    }

    virtual void DoVisitDistinctValues(const TValuesSimpleVisitor& visitor) const override {
        visitor(ArrayDictionary);
<<<<<<< HEAD
=======
        // Defensive check for null positions even if the dictionary has no null entry.
        if (ArrayPositions->null_count() && !ArrayDictionary->null_count()) {
            visitor(NArrow::TStatusValidator::GetValidOrThrow(arrow::MakeArrayOfNull(ArrayDictionary->type(), 1)));
        }
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    }

    ui32 GetIndexImpl(const ui32 index) const;

protected:
    virtual std::optional<ui64> DoGetRawSize() const override {
        return NArrow::GetArrayDataSize(ArrayDictionary) + NArrow::GetArrayDataSize(ArrayPositions);
    }

    virtual TLocalDataAddress DoGetLocalData(const std::optional<TCommonChunkAddress>& /*chunkCurrent*/, const ui64 /*position*/) const override;
    virtual std::shared_ptr<arrow::Scalar> DoGetScalar(const ui32 index) const override {
        if (ArrayPositions->IsNull(index)) {
            return arrow::MakeNullScalar(ArrayDictionary->type());
        }
        return NArrow::TStatusValidator::GetValidOrThrow(ArrayDictionary->GetScalar(GetIndexImpl(index)));
    }
    virtual TMinMax DoGetMinMaxScalars() const override;
    virtual std::shared_ptr<IChunkedArray> DoISlice(const ui32 offset, const ui32 count) const override;
    virtual ui32 DoGetNullsCount() const override {
        return ArrayPositions->null_count();
    }
    virtual ui32 DoGetValueRawBytes() const override {
        return NArrow::GetArrayDataSize(ArrayDictionary) + NArrow::GetArrayDataSize(ArrayPositions);
    }

    virtual std::optional<bool> DoCheckOneValueAccessor(std::shared_ptr<arrow::Scalar>& value) const override {
        if (ArrayDictionary->length() == 1 && (ArrayDictionary->IsNull(0) || !ArrayPositions->null_count())) {
            value = NArrow::TStatusValidator::GetValidOrThrow(ArrayDictionary->GetScalar(0));
            return true;
        }
        if (ArrayPositions->length() && ArrayPositions->null_count() == ArrayPositions->length()) {
            value = arrow::MakeNullScalar(ArrayDictionary->type());
            return true;
        }
        return false;
    }

    virtual NJson::TJsonValue DoDebugJson() const override;

public:
    static EType GetTypeStatic() {
        return EType::Dictionary;
    }

    virtual void Reallocate() override {
        ArrayDictionary = NArrow::ReallocateArray(ArrayDictionary);
        ArrayPositions = NArrow::ReallocateArray(ArrayPositions);
    }

    const std::shared_ptr<arrow::Array>& GetDictionary() const {
        return ArrayDictionary;
    }

    const std::shared_ptr<arrow::Array>& GetPositions() const {
        return ArrayPositions;
    }

    TDictionaryArray(const std::shared_ptr<arrow::Array>& dictionary, const std::shared_ptr<arrow::Array>& positions)
        : TBase(TValidator::CheckNotNull(positions)->length(), EType::Dictionary, TValidator::CheckNotNull(dictionary)->type())
        , ArrayDictionary(TValidator::CheckNotNull(dictionary))
        , ArrayPositions(TValidator::CheckNotNull(positions))
    {
    }
};

}   // namespace NKikimr::NArrow::NAccessor
