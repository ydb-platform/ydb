#pragma once
#include <ydb/core/local_indexes/bloom/probability.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/helper/index_defaults.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/portions/meta.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/skip_index/meta.h>

namespace NKikimr::NOlap::NIndexes::NCategoriesBloom {

class TIndexMeta: public TSkipBitmapIndex {
public:
    static TString GetClassNameStatic() {
        return "CATEGORY_BLOOM_FILTER";
    }

private:
    using TBase = TSkipBitmapIndex;
    double FalsePositiveProbability = NDefaults::FalsePositiveProbability;
    ui32 HashesCount = 0;
    static inline auto Registrator = TFactory::TRegistrator<TIndexMeta>(GetClassNameStatic());

    void Initialize() {
<<<<<<< HEAD
        AFL_VERIFY(FalsePositiveProbability < 1 && FalsePositiveProbability >= 0.01);
=======
        YDB_LOG_VERIFY(NLocalIndex::NBloom::IsValidFalsePositiveProbability(FalsePositiveProbability, 0.01));
>>>>>>> 385188b137f (index validations have been added (#63638))
        HashesCount = -1 * std::log(FalsePositiveProbability) / std::log(2);
    }

    virtual bool DoCheckValueImpl(const IBitsStorageViewer& data, const std::optional<ui64> category,
        const std::shared_ptr<arrow::Scalar>& value, const NArrow::NSSA::TIndexCheckOperation& op, const TIndexInfo&) const override;

    virtual TConclusion<std::shared_ptr<IIndexHeader>> DoBuildHeader(const TChunkOriginalData& data) const override;

    virtual bool DoIsAppropriateFor(const NArrow::NSSA::TIndexCheckOperation& op) const override {
        if (!op.GetCaseSensitive()) {
            return false;
        }
        if (op.GetOperation() != EOperation::Equals) {
            return false;
        }
        return true;
    }

    virtual std::optional<ui64> DoCalcCategory(const NArrow::NAccessor::NSubColumns::TCanonicalSubColumnName& subColumnName) const override;

protected:
    virtual TConclusionStatus DoCheckModificationCompatibility(const IIndexMeta& newMeta) const override {
        const auto* bMeta = dynamic_cast<const TIndexMeta*>(&newMeta);
        if (!bMeta) {
            return TConclusionStatus::Fail(
                "cannot read meta as appropriate class: " + GetClassName() + ". Meta said that class name is " + newMeta.GetClassName());
        }
<<<<<<< HEAD
        AFL_VERIFY(FalsePositiveProbability < 1 && FalsePositiveProbability >= 0.01);
=======
        YDB_LOG_VERIFY(NLocalIndex::NBloom::IsValidFalsePositiveProbability(FalsePositiveProbability, 0.01));
>>>>>>> 385188b137f (index validations have been added (#63638))
        return TBase::CheckSameColumnsForModification(newMeta);
    }

    virtual std::vector<std::shared_ptr<NChunks::TPortionIndexChunk>> DoBuildIndexImpl(
        TChunkedBatchReader& reader, const ui32 recordsCount) const override;

    virtual TConclusionStatus DoDeserializeFromProto(const NKikimrSchemeOp::TOlapIndexDescription& proto) override;
    virtual void DoSerializeToProto(NKikimrSchemeOp::TOlapIndexDescription& proto) const override;

public:
    TIndexMeta() = default;

    TConclusionStatus ValidateForSchema(const NSchemeShard::TOlapSchema& schema) const override;

    TIndexMeta(const ui32 indexId, const TString& indexName, const TString& storageId, const bool inheritPortionStorage, const ui32 columnId,
        const double fpProbability, const TReadDataExtractorContainer& dataExtractor,
        const std::shared_ptr<IBitsStorageConstructor>& bitsStorageConstructor)
        : TBase(indexId, indexName, columnId, storageId, inheritPortionStorage, dataExtractor, bitsStorageConstructor)
        , FalsePositiveProbability(fpProbability)
    {
        Initialize();
    }

    virtual TString GetClassName() const override {
        return GetClassNameStatic();
    }
};

}   // namespace NKikimr::NOlap::NIndexes::NCategoriesBloom
