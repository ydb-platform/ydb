#include "meta.h"

#include <ydb/core/formats/arrow/hash/calcer.h>
#include <ydb/core/local_indexes/bloom/sizing.h>
#include <ydb/core/tx/columnshard/engines/storage/chunks/data.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/bits_storage/array_power2.h>
#include <ydb/core/tx/program/program.h>
#include <ydb/core/tx/schemeshard/olap/schema/schema.h>

#include <ydb/library/formats/arrow/hash/xx_hash.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/array/builder_primitive.h>
#include <library/cpp/deprecated/atomic/atomic.h>

#include <bit>
#include <cmath>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COLUMNSHARD

namespace NKikimr::NOlap::NIndexes {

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
    const std::shared_ptr<arrow::Scalar>& value, const NArrow::NSSA::TIndexCheckOperation& op, const TIndexInfo&) const {
    const ui32 hashesCount = Request.ResolvedHashesCount();
    std::set<ui64> hashes;
    YDB_LOG_VERIFY(op.GetOperation() == EOperation::Equals,
        {"op", op.DebugString()});
    const ui32 bitsCount = data.GetBitsCount();
    if (!!category) {
        for (ui64 hashSeed = 0; hashSeed < hashesCount; ++hashSeed) {
            const ui64 hash = NArrow::NHash::TXX64::CalcForScalar(value, hashSeed);
            if (!data.Get(CombineHashes(*category, hash) % bitsCount)) {
                return false;
            }
        }
    } else {
        for (ui64 hashSeed = 0; hashSeed < hashesCount; ++hashSeed) {
            const ui64 hash = NArrow::NHash::TXX64::CalcForScalar(value, hashSeed);
            if (!data.Get(hash % bitsCount)) {
                return false;
            }
        }
    }

    return true;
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
