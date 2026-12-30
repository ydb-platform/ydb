#pragma once
#include "data_extractor.h"

#include <ydb/core/formats/arrow/accessor/abstract/accessor.h>
#include <ydb/core/formats/arrow/arrow_helpers.h>

#include <ydb/library/formats/arrow/protos/accessor.pb.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/array/builder_base.h>
#include <library/cpp/containers/absl/flat_hash_set.h>

#include <string_view>
#include <ydb/library/conclusion/verify/verify.h>

namespace NKikimr::NArrow::NAccessor::NSubColumns {

// Versions are mapped to a set of encoding parameters.
//   0 - legacy: arrow IPC, no re-encoding (the default)
//   1 - present-only length/index streams, each buffer framed separately
struct TEncodingParams {
    bool UseDenseEncoder = false;

    bool IsEnabled() const {
        return UseDenseEncoder;
    }

    static TEncodingParams FromVersion(ui32 version);
};

ui32 GetMaxDenseEncodingVersion();

class TSettings {
private:
    YDB_ACCESSOR(ui32, SparsedDetectorKff, 20);
    YDB_ACCESSOR(ui32, ColumnsLimit, 1024);
    YDB_ACCESSOR(ui32, ChunkMemoryLimit, 50 * 1024 * 1024);
    YDB_READONLY(double, OthersAllowedFraction, 0.05);
    YDB_ACCESSOR(std::optional<double>, DictionaryUniqueFraction, std::nullopt);
    YDB_ACCESSOR(std::optional<bool>, EnableNativeColumns, std::nullopt);
    YDB_ACCESSOR(std::optional<ui32>, DenseEncodingVersion, std::nullopt);
    YDB_ACCESSOR_DEF(TDataAdapterContainer, DataExtractor);

public:
    class TColumnsDistributor {
    private:
        const TSettings& Settings;
        const ui64 SumSize;
        const ui32 RecordsCount;
        ui64 CurrentColumnsSize = 0;
        ui32 SeparatedCount = 0;
        std::optional<ui64> PredSize;

    public:
        TColumnsDistributor(const TSettings& settings, const ui64 size, const ui32 recordsCount)
            : Settings(settings)
            , SumSize(size)
            , RecordsCount(recordsCount) {
        }

        enum class EColumnType {
            Separated,
            Other
        };

        EColumnType TakeAndDetect(const ui64 columnSize, const ui32 columnValuesCount);
    };

    TColumnsDistributor BuildDistributor(const ui64 size, const ui32 recordsCount) const {
        return TColumnsDistributor(*this, size, recordsCount);
    }

    TSettings() = default;
    TSettings(const ui32 sparsedDetectorKff, const ui32 columnsLimit, const ui32 chunkMemoryLimit, const double othersAllowedFraction,
        const TDataAdapterContainer& dataExtractor, const double dictionaryUniqueFraction = 0)
        : SparsedDetectorKff(sparsedDetectorKff)
        , ColumnsLimit(columnsLimit)
        , ChunkMemoryLimit(chunkMemoryLimit)
        , OthersAllowedFraction(othersAllowedFraction)
        , DictionaryUniqueFraction(dictionaryUniqueFraction)
        , DataExtractor(dataExtractor) {
<<<<<<< HEAD
        AFL_VERIFY(!!DataExtractor);
        AFL_VERIFY(OthersAllowedFraction >= 0 && OthersAllowedFraction <= 1)("others_fraction", OthersAllowedFraction);
    }

    TSettings& SetOthersAllowedFraction(const double value) {
        AFL_VERIFY(value >= 0 && value <= 1)("others_fraction_value", value);
=======
        YDB_LOG_VERIFY_OR_THROW(!!DataExtractor);
        YDB_LOG_VERIFY_OR_THROW(OthersAllowedFraction >= 0 && OthersAllowedFraction <= 1,
            {"othersFraction", OthersAllowedFraction});
    }

    TSettings& SetOthersAllowedFraction(const double value) {
        YDB_LOG_VERIFY_OR_THROW(value >= 0 && value <= 1,
            {"othersFractionValue", value});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        OthersAllowedFraction = value;
        return *this;
    }

    NJson::TJsonValue DebugJson() const {
        NJson::TJsonValue result = NJson::JSON_MAP;
        result.InsertValue("sparsed_detector_kff", SparsedDetectorKff);
        result.InsertValue("columns_limit", ColumnsLimit);
        result.InsertValue("memory_limit", ChunkMemoryLimit);
        result.InsertValue("others_allowed_fraction", OthersAllowedFraction);
        if (DictionaryUniqueFraction) {
            result.InsertValue("dictionary_unique_fraction", *DictionaryUniqueFraction);
        }
        if (EnableNativeColumns) {
            result.InsertValue("enable_native_columns", *EnableNativeColumns);
        }
        if (DenseEncodingVersion) {
            result.InsertValue("dense_encoding_version", *DenseEncodingVersion);
        }
        result.InsertValue("data_extractor", DataExtractor->DebugJson());
        return result;
    }

    bool IsSparsed(const ui32 /*keyUsageCount*/, const ui32 /*recordsCount*/) const {
        // TODO: Return when sparsed is fixed
<<<<<<< HEAD
        // AFL_VERIFY(recordsCount);
=======
        // YDB_LOG_VERIFY_OR_THROW(recordsCount);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        // return keyUsageCount * SparsedDetectorKff < recordsCount;
        return false;
    }

    // True once `enumerate` produces at least `count` distinct values; stops as early as possible.
    // `enumerate(consumer)` must call `consumer(TStringBuf)` per value and stop once `consumer` returns false.
    template <class TEnumerator>
    static bool HasAtLeastUniqueValues(const ui32 count, const TEnumerator& enumerate) {
        if (count == 0) {
            return true;
        }
        absl::flat_hash_set<TStringBuf> seen;
        seen.reserve(count);
        bool reached = false;
        enumerate([&](const TStringBuf value) {
            seen.emplace(value);
            if (seen.size() >= count) {
                reached = true;
                return false;
            }
            return true;
        });
        return reached;
    }

    // Dictionary-encode a column unless it has "too many" distinct values.
    // `enumerate` feeds the values counted toward the distinct set. Short-circuits as soon as the verdict is clear.
    template <class TEnumerator>
    bool IsDictionary(const ui32 presentCount, const TEnumerator& enumerate) const {
        double fraction = GetDictionaryUniqueFractionResolved();
        if (fraction == 0) {
            return false;
        }
        if (fraction == 1) {
            return true;
        }
        const ui32 tooManyUnique = static_cast<ui32>(fraction * presentCount) + 1;
        return !HasAtLeastUniqueValues(tooManyUnique, enumerate);
    }

    template <class TProto>
    void SerializeToProtoImpl(TProto& result) const {
        result.SetSparsedDetectorKff(SparsedDetectorKff);
        result.SetColumnsLimit(ColumnsLimit);
        result.SetChunkMemoryLimit(ChunkMemoryLimit);
        result.SetOthersAllowedFraction(OthersAllowedFraction);
        // These are set only when non-default, so an unset option (equivalent to its default)
        // is not persisted and not surfaced back by SHOW CREATE.
        if (DictionaryUniqueFraction) {
            result.SetDictionaryUniqueFraction(*DictionaryUniqueFraction);
        }
        if (EnableNativeColumns) {
            result.SetEnableNativeColumns(*EnableNativeColumns);
        }
        if (DenseEncodingVersion) {
            result.SetDenseEncodingVersion(*DenseEncodingVersion);
        }
        DataExtractor.SerializeToProto(*result.MutableDataExtractor());
    }

    template <class TProto>
    bool DeserializeFromProtoImpl(const TProto& proto) {
        SparsedDetectorKff = proto.GetSparsedDetectorKff();
        ColumnsLimit = proto.GetColumnsLimit();
        ChunkMemoryLimit = proto.GetChunkMemoryLimit();
        OthersAllowedFraction = proto.GetOthersAllowedFraction();
        if (proto.HasDictionaryUniqueFraction()) {
            DictionaryUniqueFraction = proto.GetDictionaryUniqueFraction();
        }
        if (proto.HasEnableNativeColumns()) {
            EnableNativeColumns = proto.GetEnableNativeColumns();
        }
        if (proto.HasDenseEncodingVersion()) {
            DenseEncodingVersion = proto.GetDenseEncodingVersion();
        }
        if (!proto.HasDataExtractor()) {
<<<<<<< HEAD
            AFL_VERIFY(DataExtractor.Initialize(TJsonScanExtractor::GetClassNameStatic()));
=======
            YDB_LOG_VERIFY_OR_THROW(DataExtractor.Initialize(TJsonScanExtractor::GetClassNameStatic()));
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        } else if (!DataExtractor.DeserializeFromProto(proto.GetDataExtractor())) {
            return false;
        }
        return true;
    }

    double GetDictionaryUniqueFractionResolved() const {
        return DictionaryUniqueFraction.value_or(0);
    }

    bool GetEnableNativeColumnsResolved() const {
        return EnableNativeColumns.value_or(false);
    }

    ui32 GetDenseEncodingVersionResolved() const {
        return DenseEncodingVersion.value_or(0);
    }

    bool IsDenseEncodingVersionSupported() const {
        return GetDenseEncodingVersionResolved() <= GetMaxDenseEncodingVersion();
    }

    TEncodingParams GetEncodingParams() const {
        const ui32 version = GetDenseEncodingVersionResolved();
        return version ? TEncodingParams::FromVersion(version) : TEncodingParams{};
    }

    NKikimrArrowAccessorProto::TConstructor::TSubColumns::TSettings SerializeToProto() const {
        NKikimrArrowAccessorProto::TConstructor::TSubColumns::TSettings result;
        SerializeToProtoImpl(result);
        return result;
    }

    bool DeserializeFromProto(const NKikimrArrowAccessorProto::TConstructor::TSubColumns::TSettings& proto) {
        return DeserializeFromProtoImpl(proto);
    }

    NKikimrArrowAccessorProto::TRequestedConstructor::TSubColumns::TSettings SerializeToRequestedProto() const {
        NKikimrArrowAccessorProto::TRequestedConstructor::TSubColumns::TSettings result;
        SerializeToProtoImpl(result);
        return result;
    }

    bool DeserializeFromRequestedProto(const NKikimrArrowAccessorProto::TRequestedConstructor::TSubColumns::TSettings& proto) {
        return DeserializeFromProtoImpl(proto);
    }
};

}   // namespace NKikimr::NArrow::NAccessor::NSubColumns
