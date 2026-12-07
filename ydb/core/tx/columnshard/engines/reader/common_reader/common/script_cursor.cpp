#include "script_cursor.h"

#include <ydb/core/tx/columnshard/blobs_reader/task.h>
#include <ydb/core/tx/columnshard/engines/reader/common_reader/iterator/source.h>

#include <ydb/library/actors/struct_log/log_stack.h>

#include <yql/essentials/minikql/mkql_terminator.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COLUMNSHARD_SCAN

namespace NKikimr::NOlap::NReader::NCommon {

namespace {

std::optional<ui64> GetStepRows(const IDataSource& source) {
    if (source.HasStageResult()) {
        const auto& result = source.GetStageResult();
        if (result.IsEmpty()) {
            return 0;
        }
        const auto& filter = result.GetNotAppliedFilter();
        if (filter) {
            if (auto count = filter->GetFilteredCount()) {
                return *count;
            }
        }
        if (const auto& batch = result.GetBatch()) {
            return batch->num_rows();
        }
    } else if (source.HasStageData() && source.GetStageData().HasTable()) {
        return source.GetStageData().GetTable().GetRecordsCountActualOptional();
    }
    return std::nullopt;
}

}   // namespace

void TFetchingScriptCursor::RecordReadBytes(const IDataSource& source, const NBlobOperations::NRead::TCompositeReadBlobs& blobs) const {
    const auto& counters = source.GetContext()->GetCommonContext()->GetCounters();
    const auto& step = Script->GetStep(CurrentStepIdx);
    if (counters.HasStepStats() && step->GetMetastepKind() != NColumnShard::UNSPECIFIED) {
        counters.AddStepReadBytes(step->GetMetastepKind(), step->GetName(), blobs.GetTotalBlobsSize());
    }
}

TConclusion<TExecutionResult> TFetchingScriptCursor::Execute(IDataSource& source) {
    YDB_LOG_CREATE_CONTEXT(
        {"sourceIdx", source.GetSourceIdx()},
        {"tabletId", source.GetContext()->GetCommonContext()->GetReadMetadata()->GetTabletId()});
    NMiniKQL::TThrowingBindTerminator bind;
    if (StepStartInstant == TMonotonic::Zero()) {
        StepStartInstant = TMonotonic::Now();
    }
    Script->OnExecute();
    YDB_LOG_VERIFY(!Script->IsFinished(CurrentStepIdx));
    while (!Script->IsFinished(CurrentStepIdx)) {
        if (source.HasStageData() && source.GetStageData().IsEmptyWithData()) {
            YDB_LOG_DEBUG("",
                {"event", "empty_data"},
                {"scanStepIdx", CurrentStepIdx});
            source.OnEmptyStageData();
            break;
        } else if (source.HasStageResult() && source.GetStageResult().IsEmpty()) {
            YDB_LOG_DEBUG("",
                {"event", "empty_result"},
                {"scanStepIdx", CurrentStepIdx});
            break;
        }
        const auto& context = *source.GetContext();
        const auto& counters = context.GetCommonContext()->GetCounters();
        if (StepEndIfStepIsAsync.has_value()) {
            // previous step was asynchronous; measure how long we waited since it finished
            auto waitDuration = TMonotonic::Now() - *StepEndIfStepIsAsync;
            if (CurrentStepIdx == 0) {
                return TConclusionStatus::Fail("Internal error: step 0 should not have a predecessor");
            }
            const auto& previousStep = Script->GetStep(CurrentStepIdx - 1);
            counters.CountersForStep(previousStep->GetName()).WaitDurationMicroSeconds->Add(waitDuration.MicroSeconds());
            if (counters.HasStepStats() && previousStep->GetMetastepKind() != NColumnShard::UNSPECIFIED) {
                counters.AddStepWait(previousStep->GetMetastepKind(), previousStep->GetName(), waitDuration);
            }
        }
        auto step = Script->GetStep(CurrentStepIdx);
        std::optional<TMemoryProfileGuard> mGuard;
        if (IS_DEBUG_LOG_ENABLED(NKikimrServices::TX_COLUMNSHARD_SCAN_MEMORY)) {
            mGuard.emplace("SCAN_PROFILE::FETCHING::" + step->GetName() + "::" + Script->GetBranchName());
        }
        YDB_LOG_DEBUG("",
            {"scanStep", step->DebugString()},
            {"scanStepIdx", CurrentStepIdx});

        const auto kind = step->GetMetastepKind();
        const bool collectStats = counters.HasStepStats() && kind != NColumnShard::UNSPECIFIED;
        const auto inputRows = collectStats ? GetStepRows(source) : std::nullopt;
        const TMonotonic startInstant = TMonotonic::Now();
        auto resultStep = step->ExecuteInplace(source, *this);
        const auto executionTime = TMonotonic::Now() - startInstant;

        counters.CountersForStep(step->GetName()).ExecutionDurationMicroSeconds->Add(executionTime.MicroSeconds());
        counters.AddExecutionDuration(executionTime);
        Script->AddStepDuration(CurrentStepIdx, executionTime, TMonotonic::Now() - StepStartInstant);
        if (collectStats) {
            const auto outputRows = resultStep.IsSuccess() && !resultStep->IsPending() ? GetStepRows(source) : std::nullopt;
            NColumnShard::TStep description;
            description.SetName(step->GetName());
            step->BuildStatisticsDetails(description, &context);
            counters.AddStepExecution(kind, description, executionTime, inputRows, outputRows);
        }

        if (resultStep.IsFail()) {
            YDB_LOG_DEBUG("",
                {"scanStep", step->DebugString()},
                {"scanStepIdx", CurrentStepIdx},
                {"error", resultStep.GetErrorMessage()});
            return resultStep;
        }
        if (resultStep->IsPending()) {
            StepEndIfStepIsAsync.emplace(TMonotonic::Now());
            YDB_LOG_DEBUG("",
                {"scanStep", step->DebugString()},
                {"scanStepIdx", CurrentStepIdx});
            return resultStep;
        }
        StepEndIfStepIsAsync = std::nullopt;
        StepStartInstant = TMonotonic::Now();
        ++CurrentStepIdx;
    }
    FOR_DEBUG_LOG(NKikimrServices::COLUMNSHARD_SCAN_EVLOG, source.AddEvent("fcursor"));
    return TExecutionResult::Done();
}

}   // namespace NKikimr::NOlap::NReader::NCommon
