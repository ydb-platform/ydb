#include "meta.h"

#include <ydb/core/formats/arrow/hash/calcer.h>
#include <ydb/core/tx/columnshard/engines/storage/chunks/data.h>
#include <ydb/core/tx/program/program.h>
#include <ydb/core/tx/schemeshard/olap/schema/schema.h>

#include <ydb/library/formats/arrow/hash/xx_hash.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/array/builder_primitive.h>
#include <library/cpp/deprecated/atomic/atomic.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COLUMNSHARD

namespace NKikimr::NOlap::NIndexes {

std::vector<std::shared_ptr<NChunks::TPortionIndexChunk>> TBloomIndexMeta::DoBuildIndexImpl(
    TChunkedBatchReader& reader, const ui32 recordsCount) const {
    const ui32 hashesCount = Request.ResolvedHashesCount();
    std::deque<std::shared_ptr<NArrow::NAccessor::IChunkedArray>> dataOwners;
    ui32 indexHitsCount = 0;
    for (reader.Start(); reader.IsCorrect();) {
        YDB_LOG_VERIFY(reader.GetColumnsCount() == 1);
        for (auto&& i : reader) {
            dataOwners.emplace_back(i.GetCurrentChunk());
            auto indexHitsCountLocal = GetDataExtractor()->GetIndexHitsCount(dataOwners.back());
            for (auto&& hc : indexHitsCountLocal) {
                indexHitsCount += hc.second;
            }
        }
        reader.ReadNext(reader.begin()->GetCurrentChunk()->GetRecordsCount());
    }
    TDynBitMap filterBits;
    filterBits.Reserve(hashesCount * std::max<ui32>(indexHitsCount, 10) / std::log(2));
    const ui64 bitsCount = filterBits.Size();

    const auto predNoBase = [&](const ui64 hash, const ui32 /*idx*/) {
        filterBits.Set(hash % bitsCount);
    };
    while (dataOwners.size()) {
        GetDataExtractor()->VisitAll(
            dataOwners.front(),
            [&](const std::shared_ptr<arrow::Array>& arr, const ui64 hashBase) {
                for (ui64 i = 0; i < hashesCount; ++i) {
                    if (hashBase) {
                        const auto predWithBase = [&](const ui64 hash, const ui32 /*idx*/) {
                            filterBits.Set(CombineHashes(hashBase, hash) % bitsCount);
                        };
                        NArrow::NHash::TXX64::CalcForAll(arr, i, predWithBase);
                    } else {
                        NArrow::NHash::TXX64::CalcForAll(arr, i, predNoBase);
                    }
                }
            },
            [&](const NArrow::NAccessor::TJsonValueView& data, const ui64 hashBase) {
                auto view = data.GetScalarOptional();
                if (!view.has_value()) {
                    return;
                }
                for (ui64 i = 0; i < hashesCount; ++i) {
                    const ui64 hash = NArrow::NHash::TXX64::CalcSimple(view.value(), i);
                    if (hashBase) {
                        filterBits[CombineHashes(hashBase, hash) % bitsCount] = true;
                    } else {
                        filterBits[hash % bitsCount] = true;
                    }
                }
            });
        dataOwners.pop_front();
    }

    const TString indexData = GetBitsStorageConstructor()->SerializeToString(std::move(filterBits));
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
