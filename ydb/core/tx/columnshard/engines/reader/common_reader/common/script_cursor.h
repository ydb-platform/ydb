#pragma once
#include "script.h"

namespace NKikimr::NOlap::NBlobOperations::NRead {
class TCompositeReadBlobs;
}

namespace NKikimr::NOlap::NReader::NCommon {

class TFetchingScriptCursor {
private:
    struct TPendingStepWait {
        TMonotonic StartedAt;
        ui32 StepIndex;
    };

    ui32 CurrentStepIdx = 0;
    YDB_READONLY(TMonotonic, StepStartInstant, TMonotonic::Zero());
    std::shared_ptr<TFetchingScript> Script;
    std::optional<TPendingStepWait> PendingStepWait;

public:
    TFetchingScriptCursor(const std::shared_ptr<TFetchingScript>& script, const ui32 index)
        : CurrentStepIdx(index)
        , Script(script)
    {
        YDB_LOG_VERIFY(!Script->IsFinished(CurrentStepIdx));
    }

    const TString& GetName() const {
        return Script->GetStep(CurrentStepIdx)->GetName();
    }

    void RecordReadBytes(const IDataSource& source, const NBlobOperations::NRead::TCompositeReadBlobs& blobs) const;

    TString GetPrevName() const {
        if (CurrentStepIdx > 0) {
            return Script->GetStep(CurrentStepIdx - 1)->GetName();
        }
        return TString();
    }

    TString GetTracingName() const {
        if (CurrentStepIdx > 0) {
            return GetPrevName() + " - " + GetName();
        }
        return GetName();
    }

    ui32 GetStepIndex() const {
        return CurrentStepIdx;
    }

    void StartStepWait() {
        PendingStepWait = TPendingStepWait{ TMonotonic::Now(), CurrentStepIdx };
    }

    TString DebugString() const {
        return Script->GetStep(CurrentStepIdx)->DebugString();
    }

    bool Next() {
        YDB_LOG_VERIFY(StepStartInstant != TMonotonic::Zero());
        const auto now = TMonotonic::Now();
        Script->AddStepDuration(CurrentStepIdx, TDuration::Zero(), now - StepStartInstant);
        StepStartInstant = TMonotonic::Now();
        return !Script->IsFinished(++CurrentStepIdx);
    }

    TConclusion<TExecutionResult> Execute(IDataSource& source);
};

}   // namespace NKikimr::NOlap::NReader::NCommon
