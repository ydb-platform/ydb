#pragma once

#include <yql/essentials/minikql/computation/mkql_computation_node_holders.h>
#include <yql/essentials/public/udf/udf_type_ops.h>

#include <arrow/array/data.h>
#include <arrow/util/bit_util.h>

#include <cmath>
#include <functional>
#include <type_traits>

namespace NKikimr::NMiniKQL {

using TAggregationBlockHashUpdater = void (*)(const arrow::ArrayData&, size_t, size_t, ui64*, bool);

namespace NDqHashCombineBlockHash {

template <typename T>
struct TNumberReader {
    explicit TNumberReader(const arrow::ArrayData& data, size_t offset)
        : Values(data.GetValues<T>(1, data.offset + offset))
    {}

    ui64 operator()(size_t i) const {
        if constexpr (std::is_floating_point_v<T>) {
            if (std::isunordered(Values[i], Values[i])) {
                return ~0ULL;
            }
        }
        return std::hash<T>{}(Values[i]);
    }

    const T* Values;
};

struct TStringReader {
    explicit TStringReader(const arrow::ArrayData& data, size_t offset)
        : Offsets(data.GetValues<i32>(1, data.offset + offset))
        , Values(data.GetValues<char>(2, 0))
    {}

    ui64 operator()(size_t i) const {
        const auto size = Offsets[i + 1] - Offsets[i];
        return NUdf::GetStringHash(size ? TStringBuf(Values + Offsets[i], size) : TStringBuf(""));
    }

    const i32* Offsets;
    const char* Values;
};

template <typename TReader>
void Update(const arrow::ArrayData& data, size_t offset, size_t count, ui64* hashes, bool singleKey) {
    const TReader reader(data, offset);
    if (!data.GetNullCount()) {
        for (size_t i = 0; i < count; ++i) {
            hashes[i] = CombineHashes(hashes[i], reader(i));
        }
    } else {
        const auto* valid = data.GetValues<ui8>(0, 0);
        for (size_t i = 0; i < count; ++i) {
            if (arrow::BitUtil::GetBit(valid, data.offset + offset + i)) {
                hashes[i] = CombineHashes(hashes[i], reader(i));
            } else {
                // The scalar hasher omits the seed for a single null key
                hashes[i] = singleKey ? HashOfNull : CombineHashes(hashes[i], HashOfNull);
            }
        }
    }
}

}

inline TAggregationBlockHashUpdater GetAggregationBlockHashUpdater(NUdf::EDataSlot slot) {
    using namespace NDqHashCombineBlockHash;
    using NUdf::EDataSlot;
    switch (slot) {
        case EDataSlot::Bool:
        case EDataSlot::Uint8: return &Update<TNumberReader<ui8>>;
        case EDataSlot::Int8: return &Update<TNumberReader<i8>>;
        case EDataSlot::Int16: return &Update<TNumberReader<i16>>;
        case EDataSlot::Uint16:
        case EDataSlot::Date: return &Update<TNumberReader<ui16>>;
        case EDataSlot::Int32:
        case EDataSlot::Date32: return &Update<TNumberReader<i32>>;
        case EDataSlot::Uint32:
        case EDataSlot::Datetime: return &Update<TNumberReader<ui32>>;
        case EDataSlot::Int64:
        case EDataSlot::Interval:
        case EDataSlot::Datetime64:
        case EDataSlot::Timestamp64:
        case EDataSlot::Interval64: return &Update<TNumberReader<i64>>;
        case EDataSlot::Uint64:
        case EDataSlot::Timestamp: return &Update<TNumberReader<ui64>>;
        case EDataSlot::Float: return &Update<TNumberReader<float>>;
        case EDataSlot::Double: return &Update<TNumberReader<double>>;
        case EDataSlot::String:
        case EDataSlot::Utf8: return &Update<TStringReader>;
        default: return nullptr;
    }
}

}
