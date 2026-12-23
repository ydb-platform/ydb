#include "collection.h"
#include "execution.h"
#include "filter.h"

#include <ydb/core/formats/arrow/filter/filter.h>

#include <ydb/library/conclusion/verify/verify.h>
#include <ydb/library/formats/arrow/arrow_helpers.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COLUMNSHARD_SCAN

namespace NKikimr::NArrow::NSSA {

class TFilterVisitor: public arrow::ArrayVisitor {
    NArrow::TColumnFilter FiltersMerged = NArrow::TColumnFilter::BuildAllowFilter();
    bool Started = false;

public:
    void Add(const bool value, const ui32 count) {
        FiltersMerged.Add(value, count);
    }

    NArrow::TColumnFilter ExtractColumnFilter() {
        return std::move(FiltersMerged);
    }

    arrow::Status Visit(const arrow::BooleanArray& array) override {
        return VisitImpl(array);
    }

    arrow::Status Visit(const arrow::Int8Array& array) override {
        return VisitImpl(array);
    }

    arrow::Status Visit(const arrow::UInt8Array& array) override {
        return VisitImpl(array);
    }

    class TModificationGuard: public TNonCopyable {
    private:
        TFilterVisitor& Owner;

    public:
        TModificationGuard(TFilterVisitor& owner)
            : Owner(owner) {
            YDB_LOG_VERIFY_OR_THROW(!Owner.Started);
            Owner.Started = true;
        }

        ~TModificationGuard() {
            Owner.Started = false;
        }
    };

    TModificationGuard StartVisit() {
        return TModificationGuard(*this);
    }

private:
    template <class TArray>
    arrow::Status VisitImpl(const TArray& array) {
        YDB_LOG_VERIFY_OR_THROW(Started);
        for (ui32 i = 0; i < array.length(); ++i) {
            FiltersMerged.Add(!array.IsNull(i) && (bool)array.Value(i));
        }
        return arrow::Status::OK();
    }
};

TConclusion<TExecutionResult> TFilterProcessor::DoExecute(
    const TProcessorContext& context, const TExecutionNodeContext& nodeContext) const {
    const ui32 inputId = GetInputColumnIdOnce();
    std::shared_ptr<IChunkedArray> inputColumn;
    if (nodeContext.GetRemoveResourceIds().contains(inputId)) {
        inputColumn = context.MutableResources().ExtractAccessorOptional(inputId);
    } else {
        inputColumn = context.GetResources().GetAccessorOptional(inputId);
    }
    YDB_LOG_VERIFY_OR_FAIL(!!inputColumn,
        {"event", "filter_input_not_found"},
        {"column_id", inputId});
    const ui32 recordsCount = inputColumn->GetRecordsCount();
    TFilterVisitor filterVisitor;
    std::shared_ptr<arrow::Scalar> monoValue;
    const auto isMonoValue = inputColumn->CheckOneValueAccessor(monoValue);
    if (isMonoValue && *isMonoValue) {
        const auto isTrueConclusion = ScalarIsTrue(monoValue);
        const auto isFalseConclusion = ScalarIsFalse(monoValue);
        if (isTrueConclusion.IsFail()) {
            return isTrueConclusion;
        } else if (*isTrueConclusion) {
            filterVisitor.Add(true, recordsCount);
        } else if (isFalseConclusion.IsFail()) {
            return isFalseConclusion;
        } else if (*isFalseConclusion) {
            filterVisitor.Add(false, recordsCount);
        }
    } else {
        auto cArr = inputColumn->GetChunkedArray();
        auto g = filterVisitor.StartVisit();
        for (auto&& i : cArr->chunks()) {
            const auto status = i->Accept(&filterVisitor);
            YDB_LOG_VERIFY_OR_FAIL(status.ok(),
                {"event", "filter_input_type_not_supported"},
                {"column_id", inputId},
                {"type", i->type()->ToString()},
                {"status", status.ToString()});
        }
    }
    NArrow::TColumnFilter filter = filterVisitor.ExtractColumnFilter();
    YDB_LOG_VERIFY_OR_FAIL(filter.GetRecordsCountVerified() == recordsCount,
        {"event", "filter_records_mismatch"},
        {"filter", filter.GetRecordsCountVerified()},
        {"input", recordsCount});
    {
        const auto status = context.MutableResources().AddFilter(filter);
        if (status.IsFail()) {
            return status;
        }
    }
    if (context.GetLimit()) {
        const auto status =
            context.MutableResources().CutFilter(context.GetResources().GetRecordsCountRobustVerified(), *context.GetLimit(), context.GetReverse());
        if (status.IsFail()) {
            return status;
        }
    }
    return TExecutionResult::Done();
}

}   // namespace NKikimr::NArrow::NSSA
