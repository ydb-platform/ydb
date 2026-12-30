#pragma once

#include <arrow/datum.h>
#include <library/cpp/json/writer/json_value.h>
#include <util/system/types.h>

namespace NKikimr::NArrow::NAccessor {

struct TMinMax {
    enum class ESerializationHeader : ui8 {
        // Older writers used this one-byte payload for an absent column.
        LegacyAllNulls = '\0',
        AllNulls = '0',
        // The bounds do not record whether the original data contained NULL or NaN.
        MinMaxWithoutFlags = '1',
        // Old readers skip the header and read the same two length-prefixed scalars.
        MinMaxWithoutNullsOrNaNs = 0x80,
        MinMaxWithNulls = 0x81,
        MinMaxWithNaNs = 0x82,
        MinMaxWithNullsAndNaNs = 0x83,
    };

    arrow::StructScalar MinMax;
    TMinMax(arrow::StructScalar minmax)
        : MinMax(minmax) 
    {
    }
    
    static TMinMax MakeNull(std::shared_ptr<arrow::DataType> type) {
        return *arrow::StructScalar::Make({ arrow::MakeNullScalar(type), arrow::MakeNullScalar(type) }, { "min", "max" }).ValueOrDie();
    }

    bool IsNull() const;

    std::shared_ptr<arrow::DataType> ElementType() const;

    std::shared_ptr<arrow::Scalar>& Min() {
        return MinMax.value[0];
    }

    const std::shared_ptr<arrow::Scalar>& Min() const {
        return MinMax.value[0];
    }

    std::shared_ptr<arrow::Scalar>& Max() {
        return MinMax.value[1];
    }

    const std::shared_ptr<arrow::Scalar>& Max() const {
        return MinMax.value[1];
    }

    void UniteWith(TMinMax other);

    static TMinMax FromBinaryString(std::string_view string, const std::shared_ptr<arrow::DataType>& fieldType);

    static TMinMax Compute(std::shared_ptr<arrow::Array> arr);
    static TMinMax Compute(std::shared_ptr<arrow::ChunkedArray> arr);

    TString ToBinaryString() const;
};

namespace NArrowCompare {

bool Less(const std::shared_ptr<arrow::Scalar>& left, const std::shared_ptr<arrow::Scalar>& right);

bool Greater(const std::shared_ptr<arrow::Scalar>& left, const std::shared_ptr<arrow::Scalar>& right);

bool LessOrEqual(const std::shared_ptr<arrow::Scalar>& left, const std::shared_ptr<arrow::Scalar>& right);

bool GreaterOrEqual(const std::shared_ptr<arrow::Scalar>& left, const std::shared_ptr<arrow::Scalar>& right);

}   // namespace NArrowCompare

}   // namespace NKikimr::NArrow::NAccessor
