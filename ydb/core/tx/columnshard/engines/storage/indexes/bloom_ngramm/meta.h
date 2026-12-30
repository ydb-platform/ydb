#pragma once

#include <ydb/core/local_indexes/bloom/const.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/helper/index_defaults.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/portions/meta.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/skip_index/meta.h>

#include <optional>

namespace NKikimr::NOlap::NIndexes::NBloomNGramm {

using namespace NKikimr::NLocalIndex::NBloom;

class TIndexMeta: public TSkipBitmapIndex {
public:
    static TString GetClassNameStatic() {
        return "BLOOM_NGRAMM_FILTER";
    }

private:
    using TBase = TSkipBitmapIndex;
    std::shared_ptr<arrow::Schema> ResultSchema;
    TRequestSettings Request;
    static inline auto Registrator = TFactory::TRegistrator<TIndexMeta>(GetClassNameStatic());

    TConclusionStatus ValidateRequest() const {
        return TConstants::ValidateRequest(Request);
    }

    [[nodiscard]] bool Initialize() {
        YDB_LOG_VERIFY(!ResultSchema);
        if (auto c = ValidateRequest(); c.IsFail()) {
            YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD, "",
                {"indexInit", c.GetErrorMessage()});
            return false;
        }

        std::vector<std::shared_ptr<arrow::Field>> fields = { std::make_shared<arrow::Field>("", arrow::boolean()) };
        ResultSchema = std::make_shared<arrow::Schema>(fields);
        return true;
    }

    virtual bool DoIsAppropriateFor(const NArrow::NSSA::TIndexCheckOperation& op) const override {
        switch (op.GetOperation()) {
            case EOperation::Equals:
            case EOperation::StartsWith:
            case EOperation::EndsWith:
            case EOperation::Contains:
                return !Request.ResolvedCaseSensitive() || op.GetCaseSensitive();
            default:
                return false;
        }
    }

protected:
    virtual TConclusionStatus DoCheckModificationCompatibility(const IIndexMeta& newMeta) const override {
        const auto* bMeta = dynamic_cast<const TIndexMeta*>(&newMeta);
        if (!bMeta) {
            return TConclusionStatus::Fail(
                "cannot read meta as appropriate class: " + GetClassName() + ". Meta said that class name is " + newMeta.GetClassName());
        }

        auto currentValidation = ValidateRequest();
        if (currentValidation.IsFail()) {
            return TConclusionStatus::Fail("current bloom ngram index parameters are invalid: " + currentValidation.GetErrorMessage());
        }

        auto nextValidation = bMeta->ValidateRequest();
        if (nextValidation.IsFail()) {
            return TConclusionStatus::Fail("new bloom ngram index parameters are invalid: " + nextValidation.GetErrorMessage());
        }

        if (Request.IsOldSizingMode() && Request.ResolvedFalsePositiveProbability() != bMeta->Request.ResolvedFalsePositiveProbability()) {
            return TConclusionStatus::Fail(
                "cannot change false_positive_probability on a bloom ngram index created with deprecated sizing "
                "(filter_size_bytes/hashes_count/records_count); drop and recreate the index instead");
        }

        if (!Request.IsOldSizingMode() && bMeta->Request.IsOldSizingMode()) {
            return TConclusionStatus::Fail(
                "cannot switch bloom ngram index from false_positive_probability mode to deprecated sizing "
                "(filter_size_bytes/hashes_count/records_count) mode; drop and recreate the index instead");
        }

        return TBase::CheckSameColumnsForModification(newMeta);
    }

    virtual TConclusionStatus DoCheckReuseCompatibility(const IIndexMeta& newMeta) const override {
        const auto& bMeta = static_cast<const TIndexMeta&>(newMeta);
        if (Request.ResolvedCaseSensitive() != bMeta.Request.ResolvedCaseSensitive()) {
            return TConclusionStatus::Fail("cannot reuse bloom ngram index data with a different case_sensitive");
        }

        if (Request.ResolvedNGrammSize() != bMeta.Request.ResolvedNGrammSize()) {
            return TConclusionStatus::Fail("cannot reuse bloom ngram index data with a different ngram_size");
        }

        if (Request.ResolvedHashesCount() != bMeta.Request.ResolvedHashesCount()) {
            return TConclusionStatus::Fail("cannot reuse bloom ngram index data with a different hashes_count");
        }

        return TConclusionStatus::Success();
    }

    virtual std::vector<std::shared_ptr<NChunks::TPortionIndexChunk>> DoBuildIndexImpl(
        TChunkedBatchReader& reader, const ui32 recordsCount) const override;

    virtual TConclusionStatus DoDeserializeFromProto(const NKikimrSchemeOp::TOlapIndexDescription& proto) override {
        if (auto status = TBase::DoDeserializeFromProto(proto); status.IsFail()) {
            return status;
        }
        if (!proto.HasBloomNGrammFilter()) {
            return TConclusionStatus::Fail("Missing BloomNGrammFilter section");
        }
        const auto& bFilter = proto.GetBloomNGrammFilter();

        {
            auto conclusion = TBase::DeserializeFromProtoImpl(bFilter);
            if (conclusion.IsFail()) {
                YDB_LOG_ERROR_COMP(NKikimrServices::TX_COLUMNSHARD, "",
                    {"indexParsing", conclusion.GetErrorMessage()});
                return conclusion;
            }
        }

        if (!MutableDataExtractor().DeserializeFromProto(bFilter.GetDataExtractor())) {
            return TConclusionStatus::Fail("Invalid Bloom ngram data extractor");
        }

        if (!bFilter.HasColumnId() || !bFilter.GetColumnId()) {
            return TConclusionStatus::Fail("Bloom ngram index column id cannot be zero");
        }

        Request = TRequestSettings::FromProtoFilter(bFilter);
        if (auto c = ValidateRequest(); c.IsFail()) {
            YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD, "",
                {"indexParsing", c.GetErrorMessage()});
            return c;
        }

        AddColumnId(bFilter.GetColumnId());
        if (!Initialize()) {
            return TConclusionStatus::Fail("Cannot initialize Bloom ngram index");
        }
        return TConclusionStatus::Success();
    }

    virtual void DoSerializeToProto(NKikimrSchemeOp::TOlapIndexDescription& proto) const override {
        auto* filterProto = proto.MutableBloomNGrammFilter();
        TBase::SerializeToProtoImpl(*filterProto);
        Request.SerializeToProtoFilterRaw(*filterProto);
        filterProto->SetColumnId(GetColumnId());
        *filterProto->MutableDataExtractor() = GetDataExtractor().SerializeToProto();
    }

    bool DoCheckValueImpl(const IBitsStorageViewer& data, const std::optional<ui64> category, const std::shared_ptr<arrow::Scalar>& value,
        const NArrow::NSSA::TIndexCheckOperation& op, const TIndexInfo&) const override;

public:
    TIndexMeta() = default;

    TConclusionStatus ValidateForSchema(const NSchemeShard::TOlapSchema& schema) const override;

    TIndexMeta(const ui32 indexId, const TString& indexName, const TString& storageId, const bool inheritPortionIndex, const ui32 columnId,
        const TReadDataExtractorContainer& dataExtractor, const std::shared_ptr<IBitsStorageConstructor>& bitsStorageConstructor,
        const TRequestSettings& request)
        : TBase(indexId, indexName, columnId, storageId, inheritPortionIndex, dataExtractor, bitsStorageConstructor)
        , Request(request)
    {
        YDB_LOG_VERIFY(Initialize());
    }

    virtual TString GetClassName() const override {
        return GetClassNameStatic();
    }

    ui32 GetNGrammSize() const {
        return Request.ResolvedNGrammSize();
    }

    // A case-sensitive index rejects a case-insensitive probe. A case-insensitive index accepts both.
    bool AcceptsCaseMode(const bool caseSensitive) const {
        return !Request.ResolvedCaseSensitive() || caseSensitive;
    }

    std::optional<ui32> GetCompatibleBloomNgramSize(const bool caseSensitive) const override {
        if (!AcceptsCaseMode(caseSensitive)) {
            return std::nullopt;
        }
        return GetNGrammSize();
    }
};

}   // namespace NKikimr::NOlap::NIndexes::NBloomNGramm
