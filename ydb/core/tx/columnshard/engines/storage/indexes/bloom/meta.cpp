#include "meta.h"

#include <ydb/core/formats/arrow/hash/calcer.h>
#include <ydb/core/local_indexes/bloom/sizing.h>
#include <ydb/core/tx/columnshard/engines/scheme/index_info.h>
#include <ydb/core/tx/columnshard/engines/storage/chunks/data.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/bits_storage/array_power2.h>
#include <ydb/core/tx/program/program.h>
#include <ydb/core/tx/schemeshard/olap/schema/schema.h>

#include <ydb/library/formats/arrow/hash/xx_hash.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/array/builder_primitive.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/compute/cast.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/type_traits.h>
#include <library/cpp/deprecated/atomic/atomic.h>

#include <bit>
#include <cmath>
#include <limits>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COLUMNSHARD

namespace NKikimr::NOlap::NIndexes {

namespace {

struct TFloatingScalarValue {
    double Value;
    int Precision;
};

std::optional<TFloatingScalarValue> GetFloatingScalarValue(const std::shared_ptr<arrow::Scalar>& scalar) {
    std::optional<TFloatingScalarValue> result;
    NArrow::SwitchType(scalar->type->id(), [&](const auto& type) {
        using T = typename std::decay_t<decltype(type)>::T;
        if constexpr (arrow::is_physical_floating_type<T>::value) {
            using TScalar = typename arrow::TypeTraits<T>::ScalarType;
            result = TFloatingScalarValue{ static_cast<double>(static_cast<const TScalar&>(*scalar).value),
                std::numeric_limits<typename T::c_type>::digits };
        }
        return true;
    });
    return result;
}

std::shared_ptr<arrow::Scalar> GetOppositeFloatingZero(const std::shared_ptr<arrow::Scalar>& scalar) {
    std::shared_ptr<arrow::Scalar> result;
    NArrow::SwitchType(scalar->type->id(), [&](const auto& type) {
        using T = typename std::decay_t<decltype(type)>::T;
        if constexpr (arrow::is_physical_floating_type<T>::value) {
            using TScalar = typename arrow::TypeTraits<T>::ScalarType;
            const auto value = static_cast<const TScalar&>(*scalar).value;
            if (value == 0) {
                result = std::make_shared<TScalar>(-value);
            }
        }
        return true;
    });
    return result;
}

bool IsByteHashedType(const std::shared_ptr<arrow::DataType>& type) {
    return NArrow::SwitchType(type->id(), [](const auto& typeTag) {
        using T = typename std::decay_t<decltype(typeTag)>::T;
        return arrow::has_string_view<T>::value;
    });
}

// Value with byte representation corresponding to column type
std::shared_ptr<arrow::Scalar> GetHashableScalar(
    const std::shared_ptr<arrow::Scalar>& value, const std::shared_ptr<arrow::DataType>& columnType) {
    if (value->type->Equals(columnType) || (IsByteHashedType(value->type) && IsByteHashedType(columnType))) {
        return value;
    }

    const auto sourceType = value->type->id();
    const auto targetType = columnType->id();
    // Timestamp literals are represented as UInt64 microseconds.
    if (sourceType == arrow::Type::UINT64 && columnType->Equals(arrow::timestamp(arrow::TimeUnit::MICRO))) {
        return value;
    }
    if (!(arrow::is_integer(sourceType) || arrow::is_floating(sourceType)) ||
        !(arrow::is_integer(targetType) || arrow::is_floating(targetType))) {
        return nullptr;
    }

    if (const auto floating = GetFloatingScalarValue(value); floating && arrow::is_integer(targetType)) {
        // Distinct large integers can compare equal after conversion to a floating-point type.
        if (!std::isfinite(floating->Value) || std::abs(floating->Value) >= std::ldexp(1.0, floating->Precision)) {
            return nullptr;
        }
    }

    const auto casted = arrow::compute::Cast(arrow::Datum(value), columnType);
    if (!casted.ok()) {
        return nullptr;
    }
    const auto hashValue = casted->scalar();
    if (const auto floating = GetFloatingScalarValue(hashValue); floating && !std::isfinite(floating->Value)) {
        return nullptr;
    }
    const auto restored = arrow::compute::Cast(*casted, value->type);
    return restored.ok() && restored->scalar()->Equals(*value) ? hashValue : nullptr;
}

}   // namespace

TConclusionStatus TBloomIndexMeta::ValidateForSchema(const NSchemeShard::TOlapSchema& schema) const {
    if (auto status = TBase::ValidateForSchema(schema); status.IsFail()) {
        return status;
    }
    const auto* column = schema.GetColumns().GetById(GetColumnId());
    if (!IsSupportedBloomColumnType(column->GetType().GetTypeId())) {
        return TConclusionStatus::Fail("inappropriate column type for bloom index: " + column->GetTypeName());
    }
    return TConclusionStatus::Success();
}

std::vector<std::shared_ptr<NChunks::TPortionIndexChunk>> TBloomIndexMeta::DoBuildIndexImpl(
    TChunkedBatchReader& reader, const ui32 recordsCount) const {
    const ui32 hashesCount = Request.ResolvedHashesCount();
    std::deque<std::shared_ptr<NArrow::NAccessor::IChunkedArray>> dataOwners;
    ui32 indexHitsCount = 0;
    bool hasSubColumnPaths = false;
    for (reader.Start(); reader.IsCorrect();) {
        YDB_LOG_VERIFY(reader.GetColumnsCount() == 1);
        for (auto&& i : reader) {
            dataOwners.emplace_back(i.GetCurrentChunk());
            auto indexHitsCountLocal = GetDataExtractor()->GetIndexHitsCount(dataOwners.back());
            for (auto&& hc : indexHitsCountLocal) {
                indexHitsCount += hc.second;
                hasSubColumnPaths |= hc.first != 0;
            }
        }
        reader.ReadNext(reader.begin()->GetCurrentChunk()->GetRecordsCount());
    }
    TDynBitMap filterBits;
    filterBits.Reserve(hashesCount * std::max<ui32>(indexHitsCount, 10) / std::log(2));
    const ui32 bitsCount = filterBits.Size();
    const ui32 pow2BitsCount = std::bit_floor(bitsCount - 1);
    std::unique_ptr<TArrayPower2BitsStorage> pow2Bits;
    // JSON subcolumns can put several path-prefixed values in one bitmap. CombineHashes XORs the same path mask into
    // every seeded value hash, so paths with matching low mask bits share all probes in a power-of-two bitmap.
    // Occupancy cannot detect these cross-path false positives; retain the original bitmap for subcolumn indexes.
    // This problem may still happen if filterBits size is a power of 2.
    if (!hasSubColumnPaths && pow2BitsCount >= TArrayPower2BitsStorage::MinBitSize) {
        pow2Bits = std::make_unique<TArrayPower2BitsStorage>(pow2BitsCount);
    }

    const auto setHash = [&](const ui64 hash) {
        filterBits.Set(hash % bitsCount);
        if (pow2Bits) {
            (*pow2Bits)(hash);
        }
    };
    while (dataOwners.size()) {
        GetDataExtractor()->VisitAll(
            dataOwners.front(),
            [&](const std::shared_ptr<arrow::Array>& arr, const ui64 hashBase) {
                const auto pred = [&](const ui64 hash, const ui32 /*idx*/) {
                    setHash(hashBase ? CombineHashes(hashBase, hash) : hash);
                };
                for (ui64 i = 0; i < hashesCount; ++i) {
                    NArrow::NHash::TXX64::CalcForAll(arr, i, pred);
                }
            },
            [&](const NArrow::NAccessor::TJsonValueView& data, const ui64 hashBase) {
                auto view = data.GetScalarOptional();
                if (!view.has_value()) {
                    return;
                }
                for (ui64 i = 0; i < hashesCount; ++i) {
                    const ui64 hash = NArrow::NHash::TXX64::CalcSimple(view.value(), i);
                    setHash(hashBase ? CombineHashes(hashBase, hash) : hash);
                }
            });
        dataOwners.pop_front();
    }

    TString indexData;
    const double falsePositiveProbability = Request.ResolvedFalsePositiveProbability();
    if (pow2Bits) {
        if (const auto distinctCount = NLocalIndex::NBloom::EstimateDistinctCount(filterBits.Count(), bitsCount, hashesCount)) {
            const ui64 estimatedBitsCount =
                NLocalIndex::NBloom::CalculateBitCountForFalsePositiveProbability(*distinctCount, hashesCount, falsePositiveProbability);
            const ui64 requestedBits = std::max<ui64>(TArrayPower2BitsStorage::MinBitSize, estimatedBitsCount);
            if (requestedBits <= pow2BitsCount && pow2Bits->EstimateFalsePositiveProbability(hashesCount) <= falsePositiveProbability) {
                auto trimmed =
                    TrimBloomBitsStorageForFalsePositiveProbability(std::move(*pow2Bits), requestedBits, hashesCount, falsePositiveProbability);
                indexData = GetBitsStorageConstructor()->SerializeToString(trimmed);
            }
        }
    }
    if (indexData.empty()) {
        indexData = GetBitsStorageConstructor()->SerializeToString(std::move(filterBits));
    }
    return { std::make_shared<NChunks::TPortionIndexChunk>(TChunkAddress(GetIndexId(), 0), recordsCount, indexData.size(), indexData) };
}

bool TBloomIndexMeta::DoCheckValueImpl(const IBitsStorageViewer& data, const std::optional<ui64> category,
    const std::shared_ptr<arrow::Scalar>& value, const NArrow::NSSA::TIndexCheckOperation& op, const TIndexInfo& info) const {
    auto hashValue = value;
    if (!category) {   // for subcolumns we do not know the target type
        hashValue = GetHashableScalar(value, info.GetColumnFieldVerified(GetColumnId())->type());
        if (!hashValue) {
            return true;
        }
    }

    const ui32 hashesCount = Request.ResolvedHashesCount();
    YDB_LOG_VERIFY(op.GetOperation() == EOperation::Equals,
        {"op", op.DebugString()});
    const ui32 bitsCount = data.GetBitsCount();
    // Zero means "no path prefix", as in DoBuildIndexImpl: the SUB_COLUMN extractor stores raw value hashes.
    const ui64 hashBase = category.value_or(0);
    const auto checkCandidate = [&](const std::shared_ptr<arrow::Scalar>& candidate) {
        for (ui64 hashSeed = 0; hashSeed < hashesCount; ++hashSeed) {
            const ui64 hash = NArrow::NHash::TXX64::CalcForScalar(candidate, hashSeed);
            if (!data.Get((hashBase ? CombineHashes(hashBase, hash) : hash) % bitsCount)) {
                return false;
            }
        }
        return true;
    };

    if (checkCandidate(hashValue)) {
        return true;
    }
    if (const auto oppositeZero = GetOppositeFloatingZero(hashValue)) {
        return checkCandidate(oppositeZero);
    }
    return false;
}

std::optional<ui64> TBloomIndexMeta::DoCalcCategory(const NArrow::NAccessor::NSubColumns::TCanonicalSubColumnName& subColumnName) const {
    ui64 result;
    const NRequest::TOriginalDataAddress addr(GetColumnId(), subColumnName);
    YDB_LOG_VERIFY(GetDataExtractor()->CheckForIndex(addr, &result));
    if (subColumnName) {
        return result;
    } else {
        return std::nullopt;
    }
}

TConclusionStatus TBloomIndexMeta::DoCheckModificationCompatibility(const IIndexMeta& newMeta) const {
    const auto* bMeta = dynamic_cast<const TBloomIndexMeta*>(&newMeta);
    if (!bMeta) {
        return TConclusionStatus::Fail(
            "cannot read meta as appropriate class: " + GetClassName() + ". Meta said that class name is " + newMeta.GetClassName());
    }

    return TBase::CheckSameColumnsForModification(newMeta);
}

TConclusionStatus TBloomIndexMeta::DoCheckReuseCompatibility(const IIndexMeta& newMeta) const {
    const auto& bMeta = static_cast<const TBloomIndexMeta&>(newMeta);
    if (Request.ResolvedHashesCount() != bMeta.Request.ResolvedHashesCount()) {
        return TConclusionStatus::Fail("cannot reuse bloom index data with a different hashes_count");
    }
    return TConclusionStatus::Success();
}

TConclusionStatus TBloomIndexMeta::DoDeserializeFromProto(const NKikimrSchemeOp::TOlapIndexDescription& proto) {
    if (auto status = TBase::DoDeserializeFromProto(proto); status.IsFail()) {
        return status;
    }
    if (!proto.HasBloomFilter()) {
        return TConclusionStatus::Fail("Missing BloomFilter section");
    }
    auto& bFilter = proto.GetBloomFilter();
    {
        auto conclusion = TBase::DeserializeFromProtoImpl(bFilter);
        if (conclusion.IsFail()) {
            YDB_LOG_ERROR("",
                {"indexParsing", conclusion.GetErrorMessage()});
            return conclusion;
        }
    }

    Request = TRequestSettings::FromProtoFilter(bFilter);
    if (auto status = ValidateRequest(); status.IsFail()) {
        YDB_LOG_WARN("",
            {"indexInit", status.GetErrorMessage()});
        return status;
    }

    if (bFilter.ColumnIdsSize() != 1 || !bFilter.GetColumnIds(0)) {
        return TConclusionStatus::Fail("Bloom index must reference exactly one nonzero column id");
    }
    AddColumnId(bFilter.GetColumnIds(0));

    if (!MutableDataExtractor().DeserializeFromProto(bFilter.GetDataExtractor())) {
        return TConclusionStatus::Fail("Invalid Bloom data extractor");
    }

    if (!Initialize()) {
        return TConclusionStatus::Fail("Cannot initialize Bloom index");
    }
    return TConclusionStatus::Success();
}

void TBloomIndexMeta::DoSerializeToProto(NKikimrSchemeOp::TOlapIndexDescription& proto) const {
    auto* filterProto = proto.MutableBloomFilter();
    TBase::SerializeToProtoImpl(*filterProto);
    Request.SerializeToProtoFilter(*filterProto);
    for (auto&& i : GetColumnIds()) {
        filterProto->AddColumnIds(i);
    }

    *filterProto->MutableDataExtractor() = GetDataExtractor().SerializeToProto();
}

bool TBloomIndexMeta::Initialize() {
    YDB_LOG_VERIFY(!ResultSchema);
    if (auto c = ValidateRequest(); c.IsFail()) {
        YDB_LOG_WARN("",
            {"indexInit", c.GetErrorMessage()});
        return false;
    }

    std::vector<std::shared_ptr<arrow::Field>> fields = { std::make_shared<arrow::Field>(
        "", arrow::TypeTraits<arrow::BooleanType>::type_singleton()) };
    ResultSchema = std::make_shared<arrow::Schema>(fields);
    return true;
}

}   // namespace NKikimr::NOlap::NIndexes
