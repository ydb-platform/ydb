#pragma once
#include <ydb/core/tx/columnshard/engines/storage/indexes/portions/extractor/default.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/portions/meta.h>

namespace NKikimr::NOlap::NIndexes::NCountMinSketch {

class TIndexMeta: public TIndexByColumns {
public:
    static TString GetClassNameStatic() {
        return "COUNT_MIN_SKETCH";
    }

private:
    using TBase = TIndexByColumns;

    static inline auto Registrator = TFactory::TRegistrator<TIndexMeta>(GetClassNameStatic());

protected:
    virtual TConclusionStatus DoCheckModificationCompatibility(const IIndexMeta& newMeta) const override {
        const auto* bMeta = dynamic_cast<const TIndexMeta*>(&newMeta);
        if (!bMeta) {
            return TConclusionStatus::Fail(
                "cannot read meta as appropriate class: " + GetClassName() + ". Meta said that class name is " + newMeta.GetClassName());
        }
        return TBase::CheckSameColumnsForModification(newMeta);
    }

    virtual std::vector<std::shared_ptr<NChunks::TPortionIndexChunk>> DoBuildIndexImpl(
        TChunkedBatchReader& reader, const ui32 recordsCount) const override;

<<<<<<< HEAD
    virtual bool DoDeserializeFromProto(const NKikimrSchemeOp::TOlapIndexDescription& proto) override {
        AFL_VERIFY(TBase::DoDeserializeFromProto(proto));
        AFL_VERIFY(proto.HasCountMinSketch());
        auto& sketch = proto.GetCountMinSketch();
        for (auto&& i : sketch.GetColumnIds()) {
            AddColumnId(i);
=======
    virtual TConclusionStatus DoDeserializeFromProto(const NKikimrSchemeOp::TOlapIndexDescription& proto) override {
        if (auto status = TBase::DoDeserializeFromProto(proto); status.IsFail()) {
            return status;
>>>>>>> 385188b137f (index validations have been added (#63638))
        }
        if (!proto.HasCountMinSketch()) {
            return TConclusionStatus::Fail("Missing CountMinSketch section");
        }
        auto& sketch = proto.GetCountMinSketch();
        if (sketch.ColumnIdsSize() != 1 || !sketch.GetColumnIds(0)) {
            return TConclusionStatus::Fail("Count-min sketch index must reference exactly one nonzero column id");
        }
        AddColumnId(sketch.GetColumnIds(0));
        if (!MutableDataExtractor().Initialize(TDefaultDataExtractor::GetClassNameStatic())) {
            return TConclusionStatus::Fail("Cannot initialize count-min sketch data extractor");
        }
        return TConclusionStatus::Success();
    }

    virtual void DoSerializeToProto(NKikimrSchemeOp::TOlapIndexDescription& proto) const override {
        auto* sketchProto = proto.MutableCountMinSketch();
        for (auto&& i : GetColumnIds()) {
            sketchProto->AddColumnIds(i);
        }
    }

public:
    TIndexMeta() = default;

    TIndexMeta(const ui32 indexId, const TString& indexName, const TString& storageId, const bool inheritPortionStorage, const ui32 columnId)
        : TBase(indexId, indexName, columnId, storageId, inheritPortionStorage, std::make_shared<TDefaultDataExtractor>())
    {
    }

    virtual TString GetClassName() const override {
        return GetClassNameStatic();
    }
};

}   // namespace NKikimr::NOlap::NIndexes::NCountMinSketch
