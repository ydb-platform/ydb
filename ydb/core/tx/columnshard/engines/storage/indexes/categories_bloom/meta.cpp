#include "header.h"
#include "meta.h"

#include <ydb/core/formats/arrow/accessor/common/const.h>
#include <ydb/core/formats/arrow/hash/calcer.h>
#include <ydb/core/local_indexes/bloom/probability.h>
#include <ydb/core/tx/columnshard/engines/protos/index.pb.h>
#include <ydb/core/tx/columnshard/engines/storage/chunks/data.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/portions/extractor/default.h>
#include <ydb/core/tx/program/program.h>
#include <ydb/core/tx/schemeshard/olap/schema/schema.h>

#include <ydb/library/formats/arrow/hash/xx_hash.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/array/builder_primitive.h>
#include <library/cpp/deprecated/atomic/atomic.h>

#include <cmath>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COLUMNSHARD

namespace NKikimr::NOlap::NIndexes::NCategoriesBloom {

class TCategoryBuilder {
private:
    YDB_READONLY_DEF(std::set<ui64>, Categories);
    YDB_ACCESSOR_DEF(TDynBitMap, Filter);

public:
    TCategoryBuilder(std::set<ui64>&& categories, const ui32 count, const ui32 hashesCount)
        : Categories(categories)
    {
        AFL_VERIFY(count);
        const ui32 bitsCount = hashesCount * std::max<ui32>(count, 10) / std::log(2);
        AFL_VERIFY(bitsCount);
        Filter.Reserve(bitsCount);
    }
};

class TFiltersBuilder {
private:
    YDB_ACCESSOR_DEF(std::deque<TCategoryBuilder>, Builders);
    THashMap<ui64, TDynBitMap*> FiltersByHash;

public:
    TDynBitMap& MutableFilter(const ui64 hashBase) {
        auto it = FiltersByHash.find(hashBase);
        AFL_VERIFY(it != FiltersByHash.end());
        return *it->second;
    }

    void AddCategory(std::set<ui64>&& categories, const ui32 count, const ui32 hashesCount) {
        Builders.emplace_back(std::move(categories), count, hashesCount);
        for (auto&& i : Builders.back().GetCategories()) {
            AFL_VERIFY(FiltersByHash.emplace(i, &Builders.back().MutableFilter()).second);
        }
    }
};

class TCategoriesBuilder {
private:
    THashMap<ui64, ui32> CountByHash;

public:
    void AddHash(const ui64 hashBase, const ui32 hitsCount) {
        auto it = CountByHash.find(hashBase);
        if (it == CountByHash.end()) {
            it = CountByHash.emplace(hashBase, 0).first;
        }
        it->second += hitsCount;
    }

    [[nodiscard]] TFiltersBuilder Finalize(const ui32 hashesCount, const ui32 hitsLimit) {
        std::map<ui32, std::vector<ui64>> hashesBySize;
        for (auto&& i : CountByHash) {
            hashesBySize[i.second].emplace_back(i.first);
            AFL_VERIFY(i.second);
        }
        TFiltersBuilder result;
        ui32 currentCount = 0;
        std::set<ui64> currentHashes;
        for (auto&& i : hashesBySize) {
            for (auto&& c : i.second) {
                currentCount += i.first;
                currentHashes.emplace(c);
                if (currentCount >= hitsLimit) {
                    result.AddCategory(std::move(currentHashes), currentCount, hashesCount);
                    currentCount = 0;
                    currentHashes.clear();
                }
            }
        }
        if (currentCount) {
            result.AddCategory(std::move(currentHashes), currentCount, hashesCount);
        }
        return result;
    }
};

std::vector<std::shared_ptr<NChunks::TPortionIndexChunk>> TIndexMeta::DoBuildIndexImpl(
    TChunkedBatchReader& reader, const ui32 /*recordsCount*/) const {
    std::vector<std::shared_ptr<NChunks::TPortionIndexChunk>> result;
    ui32 chunkIdx = 0;
    for (reader.Start(); reader.IsCorrect(); reader.ReadNext(reader.begin()->GetCurrentChunk()->GetRecordsCount())) {
        std::deque<std::shared_ptr<NArrow::NAccessor::IChunkedArray>> dataOwners;
        TCategoriesBuilder categories;
        AFL_VERIFY(reader.GetColumnsCount() == 1);
        for (auto&& i : reader) {
            dataOwners.emplace_back(i.GetCurrentChunk());
            const THashMap<ui64, ui32> indexHitsCount = GetDataExtractor()->GetIndexHitsCount(dataOwners.back());
            for (auto&& hitInfo : indexHitsCount) {
                categories.AddHash(hitInfo.first, hitInfo.second);
            }
        }
        auto filtersBuilder = categories.Finalize(HashesCount, 1024);
        while (dataOwners.size()) {
            GetDataExtractor()->VisitAll(
                dataOwners.front(),
                [&](const std::shared_ptr<arrow::Array>& arr, const ui64 hashBase) {
                    auto& filterBits = filtersBuilder.MutableFilter(hashBase);
                    const ui32 size = filterBits.Size();
                    const auto pred = [&](const ui64 hash, const ui32 /*idx*/) {
                        filterBits.Set(hash % size);
                    };
                    for (ui64 i = 0; i < HashesCount; ++i) {
                        NArrow::NHash::TXX64::CalcForAll(arr, i, pred);
                    }
                },
                [&](const NArrow::NAccessor::TJsonValueView& data, const ui64 hashBase) {
                    auto view = data.GetScalarOptional();
                    if (!view.has_value()) {
                        return;
                    }
                    auto& filterBits = filtersBuilder.MutableFilter(hashBase);
                    const ui32 size = filterBits.Size();
                    for (ui64 i = 0; i < HashesCount; ++i) {
                        const ui64 hash = NArrow::NHash::TXX64::CalcSimple(view.value(), i);
                        filterBits.Set(hash % size);
                    }
                });
            dataOwners.pop_front();
        }
        NKikimrTxColumnShard::TIndexCategoriesDescription protoDescription;
        std::vector<TString> filterDescriptions;
        ui32 filtersSumSize = 0;
        for (auto&& i : filtersBuilder.MutableBuilders()) {
            filterDescriptions.emplace_back(GetBitsStorageConstructor()->SerializeToString(std::move(i.MutableFilter())));
            filtersSumSize += filterDescriptions.back().size();
            auto* category = protoDescription.AddCategories();
            category->SetFilterSize(filterDescriptions.back().size());
            for (auto&& h : i.GetCategories()) {
                category->AddHashes(h);
            }
        }
        auto protoString = protoDescription.SerializeAsString();
        TString indexData;
        {
            indexData.reserve(sizeof(ui32) + protoString.size() + filtersSumSize);
            TStringOutput so(indexData);
            const ui32 protoSize = protoString.size();
            so.Write(&protoSize, sizeof(ui32));
            so.Write(protoString.data(), protoString.size());
            for (auto&& i : filterDescriptions) {
                so.Write(i.data(), i.size());
            }
        }
        result.emplace_back(std::make_shared<NChunks::TPortionIndexChunk>(
            TChunkAddress(GetIndexId(), chunkIdx++), reader.begin()->GetCurrentChunk()->GetRecordsCount(), indexData.size(), indexData));
    }
    return result;
}

TConclusion<std::shared_ptr<IIndexHeader>> TIndexMeta::DoBuildHeader(const TChunkOriginalData& data) const {
    if (!data.HasData()) {
        return std::shared_ptr<IIndexHeader>();
    }
    auto conclusion = IIndexHeader::ReadHeader(data.GetDataVerified());
    if (conclusion.IsFail()) {
        return conclusion;
    }
    NKikimrTxColumnShard::TIndexCategoriesDescription proto;
    if (!proto.ParseFromArray(conclusion->data(), conclusion->size())) {
        return TConclusionStatus::Fail("cannot parse proto in header");
    }
    return std::make_shared<TCompositeBloomHeader>(std::move(proto), IIndexHeader::ReadHeaderSize(data.GetDataVerified(), true).DetachResult());
}

bool TIndexMeta::DoCheckValueImpl(const IBitsStorageViewer& data, const std::optional<ui64> category,
    const std::shared_ptr<arrow::Scalar>& value, const NArrow::NSSA::TIndexCheckOperation& op, const TIndexInfo&) const {
    AFL_VERIFY(!!category);
    AFL_VERIFY(op.GetOperation() == EOperation::Equals)("op", op.DebugString());
    AFL_VERIFY(op.GetCaseSensitive());
    const ui32 bitsCount = data.GetBitsCount();
    if (!bitsCount) {
        return false;
    }
    for (ui64 hashSeed = 0; hashSeed < HashesCount; ++hashSeed) {
        const ui64 hash = NArrow::NHash::TXX64::CalcForScalar(value, hashSeed);
        if (!data.Get(hash % bitsCount)) {
            return false;
        }
    }
    return true;
}

std::optional<ui64> TIndexMeta::DoCalcCategory(const NArrow::NAccessor::NSubColumns::TCanonicalSubColumnName& subColumnName) const {
    ui64 result;
    const NRequest::TOriginalDataAddress addr(GetColumnId(), subColumnName);
    AFL_VERIFY(GetDataExtractor()->CheckForIndex(addr, &result));
    return result;
}

<<<<<<< HEAD
bool TIndexMeta::DoDeserializeFromProto(const NKikimrSchemeOp::TOlapIndexDescription& proto) {
    AFL_VERIFY(TBase::DoDeserializeFromProto(proto));
    AFL_VERIFY(proto.HasBloomFilter());
=======
TConclusionStatus TIndexMeta::ValidateForSchema(const NSchemeShard::TOlapSchema& schema) const {
    if (auto status = TBase::ValidateForSchema(schema); status.IsFail()) {
        return status;
    }
    const auto* column = schema.GetColumns().GetById(GetColumnId());
    if (column->GetType().GetTypeId() != NScheme::NTypeIds::JsonDocument) {
        return TConclusionStatus::Fail("Category Bloom index requires a JsonDocument column");
    }
    const auto& accessor = column->GetAccessorConstructor();
    if (!accessor || accessor.GetClassName() != NArrow::NAccessor::TGlobalConst::SubColumnsDataAccessorName) {
        return TConclusionStatus::Fail("Category Bloom index requires sub_columns accessor");
    }
    if (GetDataExtractor().GetClassName() != TDefaultDataExtractor::GetClassNameStatic()) {
        return TConclusionStatus::Fail("Category Bloom index requires DEFAULT data extractor");
    }
    return TConclusionStatus::Success();
}

TConclusionStatus TIndexMeta::DoDeserializeFromProto(const NKikimrSchemeOp::TOlapIndexDescription& proto) {
    if (auto status = TBase::DoDeserializeFromProto(proto); status.IsFail()) {
        return status;
    }
    if (!proto.HasBloomFilter()) {
        return TConclusionStatus::Fail("Missing BloomFilter section");
    }
>>>>>>> 385188b137f (index validations have been added (#63638))
    auto& bFilter = proto.GetBloomFilter();
    {
        auto conclusion = TBase::DeserializeFromProtoImpl(bFilter);
        if (conclusion.IsFail()) {
            YDB_LOG_ERROR("",
                {"indexParsing", conclusion.GetErrorMessage()});
            return conclusion;
        }
    }
    FalsePositiveProbability =
        bFilter.HasFalsePositiveProbability() ? bFilter.GetFalsePositiveProbability() : NDefaults::FalsePositiveProbability;
    if (!NLocalIndex::NBloom::IsValidFalsePositiveProbability(FalsePositiveProbability, 0.01)) {
        return TConclusionStatus::Fail("false_positive_probability must be in interval [0.01, 1)");
    }
    if (bFilter.ColumnIdsSize() != 1 || !bFilter.GetColumnIds(0)) {
        return TConclusionStatus::Fail("Category Bloom index must reference exactly one nonzero column id");
    }
    AddColumnId(bFilter.GetColumnIds(0));
    if (!MutableDataExtractor().DeserializeFromProto(bFilter.GetDataExtractor())) {
        return TConclusionStatus::Fail("Invalid category Bloom data extractor");
    }
    Initialize();
    return TConclusionStatus::Success();
}

void TIndexMeta::DoSerializeToProto(NKikimrSchemeOp::TOlapIndexDescription& proto) const {
    auto* filterProto = proto.MutableBloomFilter();
    TBase::SerializeToProtoImpl(*filterProto);
    filterProto->SetFalsePositiveProbability(FalsePositiveProbability);
    for (auto&& i : GetColumnIds()) {
        filterProto->AddColumnIds(i);
    }
    *filterProto->MutableDataExtractor() = GetDataExtractor().SerializeToProto();
}

}   // namespace NKikimr::NOlap::NIndexes::NCategoriesBloom
