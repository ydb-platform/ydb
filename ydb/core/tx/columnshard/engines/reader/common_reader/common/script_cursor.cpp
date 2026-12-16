#include "script_cursor.h"

#include <ydb/core/tx/columnshard/engines/reader/common_reader/iterator/source.h>

#include <ydb/library/actors/struct_log/log_stack.h>

#include <yql/essentials/minikql/mkql_terminator.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COLUMNSHARD_SCAN

namespace NKikimr::NOlap::NReader::NCommon {

void TFetchingScriptCursor::FinishStepWait(const NColumnShard::TConcreteScanCounters& counters) {
    if (PendingStepWait) {
        const auto waitDuration = TMonotonic::Now() - PendingStepWait->StartedAt;
        const auto& pendingStep = Script->GetStep(PendingStepWait->StepIndex);
        PendingStepWait.reset();
        counters.CountersForStep(pendingStep->GetName()).WaitDurationMicroSeconds->Add(waitDuration.MicroSeconds());
        if (pendingStep->GetMetastepKind() != NColumnShard::UNSPECIFIED && counters.HasStepStats()) {
            counters.AddStepWait(pendingStep->GetMetastepKind(), pendingStep->GetName(), waitDuration);
        }
    }
}

TConclusion<TExecutionResult> TFetchingScriptCursor::Execute(IDataSource& source) {
    YDB_LOG_CREATE_CONTEXT(
        {"sourceIdx", source.GetSourceIdx()},
        {"tabletId", source.GetContext()->GetCommonContext()->GetReadMetadata()->GetTabletId()});
    NMiniKQL::TThrowingBindTerminator bind;
    const auto& context = *source.GetContext();
    const auto& counters = context.GetCommonContext()->GetCounters();
    FinishStepWait(counters);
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
        auto step = Script->GetStep(CurrentStepIdx);
        std::optional<TMemoryProfileGuard> mGuard;
        if (IS_DEBUG_LOG_ENABLED(NKikimrServices::TX_COLUMNSHARD_SCAN_MEMORY)) {
            mGuard.emplace("SCAN_PROFILE::FETCHING::" + step->GetName() + "::" + Script->GetBranchName());
        }
        YDB_LOG_DEBUG("",
            {"scanStep", step->DebugString()},
            {"scanStepIdx", CurrentStepIdx});

        const auto kind = step->GetMetastepKind();
        const bool collectStats = kind != NColumnShard::UNSPECIFIED && counters.HasStepStats();
        const TMonotonic startInstant = TMonotonic::Now();
        auto resultStep = step->ExecuteInplace(source, *this);
        const auto executionTime = TMonotonic::Now() - startInstant;

        counters.CountersForStep(step->GetName()).ExecutionDurationMicroSeconds->Add(executionTime.MicroSeconds());
        counters.AddExecutionDuration(executionTime);
        Script->AddStepDuration(CurrentStepIdx, executionTime, TMonotonic::Now() - StepStartInstant);
        if (collectStats) {
            NColumnShard::TStep description;
            description.SetName(step->GetName());
            if (resultStep.IsSuccess() && !resultStep->IsPending()) {
                step->BuildStatisticsDetails(description, &context);
            }
            counters.AddStepExecution(kind, description, executionTime);
        }

        if (resultStep.IsFail()) {
            YDB_LOG_DEBUG("",
                {"scanStep", step->DebugString()},
                {"scanStepIdx", CurrentStepIdx},
                {"error", resultStep.GetErrorMessage()});
            return resultStep;
        }
        if (resultStep->IsPending()) {
            YDB_LOG_DEBUG("",
                {"scanStep", step->DebugString()},
                {"scanStepIdx", CurrentStepIdx});
            return resultStep;
        }
        StepStartInstant = TMonotonic::Now();
        ++CurrentStepIdx;
    }
    FOR_DEBUG_LOG(NKikimrServices::COLUMNSHARD_SCAN_EVLOG, source.AddEvent("fcursor"));
    return TExecutionResult::Done();
}

}   // namespace NKikimr::NOlap::NReader::NCommon
