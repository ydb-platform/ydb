#pragma once

#include <ydb/core/formats/arrow/accessor/abstract/minmax_utils.h>

#include <optional>

namespace NKikimr::NArrow::NAccessor {
class IChunkedArray;
}

namespace NKikimr::NOlap::NIndexes::NMinMax {

class TIndexData {
private:
    // Both scalars are invalid when there are no comparable values.
    NArrow::NAccessor::TMinMax ComparableBounds;
    std::optional<bool> HasNullValues;
    std::optional<bool> HasNaNValues;

public:
    TIndexData(NArrow::NAccessor::TMinMax bounds, std::optional<bool> hasNulls, std::optional<bool> hasNaNs)
        : ComparableBounds(std::move(bounds))
        , HasNullValues(hasNulls)
        , HasNaNValues(hasNaNs)
    {
    }

    const std::shared_ptr<arrow::Scalar>& MinComparableValue() const {
        return ComparableBounds.Min();
    }

    const std::shared_ptr<arrow::Scalar>& MaxComparableValue() const {
        return ComparableBounds.Max();
    }

    const NArrow::NAccessor::TMinMax& GetComparableBounds() const {
        return ComparableBounds;
    }

    bool HasComparableValues() const {
        return !ComparableBounds.IsNull();
    }

    // Legacy bounds do not record the presence of special values: nullopt means unknown.
    std::optional<bool> HasNulls() const {
        return HasNullValues;
    }

    // IEEE NaN presence for Float/Double; binary-backed logical types need their own semantics.
    std::optional<bool> HasNaNs() const {
        return HasNaNValues;
    }

    void UniteWith(const TIndexData& other);

    static TIndexData Build(const std::shared_ptr<NArrow::NAccessor::IChunkedArray>& data);
    // Both special-value presence flags must be known before serialization.
    TString ToBinaryString() const;
    static TIndexData FromBinaryString(std::string_view data, const std::shared_ptr<arrow::DataType>& type);
};

}   // namespace NKikimr::NOlap::NIndexes::NMinMax
