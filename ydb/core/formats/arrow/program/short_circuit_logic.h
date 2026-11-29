#pragma once
#include "abstract.h"
#include "functions.h"

#include <yql/essentials/core/arrow_kernels/request/request.h>

namespace NKikimr::NArrow::NSSA {

class TShortCircuitLogicProcessor: public IResourceProcessor {
private:
    using TBase = IResourceProcessor;
    static inline TAtomicCounter Counter = 0;
    const i64 FinishMarker = Counter.Inc();
    const NKernels::EOperation Operation;
    std::shared_ptr<IStepFunction> Function;

    virtual NJson::TJsonValue DoDebugJson() const override;
    virtual TConclusion<TExecutionResult> DoExecute(const TProcessorContext& context, const TExecutionNodeContext& nodeContext) const override;
    bool HandleMonoValue(
        const bool monoValue, const bool isAccumulatorInput, const std::shared_ptr<IChunkedArray>& accumulatedResult, const TProcessorContext& context) const;
    TConclusion<bool> CombineInput(const TFunctionResult& input, const TProcessorContext& context) const;

    virtual bool IsAggregation() const override {
        return false;
    }

    TConclusion<std::optional<bool>> GetMonoInput(const std::shared_ptr<IChunkedArray>& inputArray) const;
    TConclusion<bool> GetMonoInput(const std::shared_ptr<arrow::Scalar>& scalar) const;

    bool IsFinishAccessor(const std::shared_ptr<IChunkedArray>& accessor) const;
    virtual ui64 DoGetWeight() const override;

public:
    NKernels::EOperation GetOperation() const {
        return Operation;
    }
    TConclusion<bool> OnInputReady(const ui32 inputId, const TProcessorContext& context, const TExecutionNodeContext& nodeContext) const;
    TShortCircuitLogicProcessor(std::vector<TColumnChainInfo>&& input, const TColumnChainInfo& output, const NKernels::EOperation op);
};

}   // namespace NKikimr::NArrow::NSSA
