#pragma once

#include "abstract.h"

#include <ydb/core/formats/arrow/filter/filter.h>

#include <limits>

namespace NKikimr::NArrow::NSSA {

// Produces a predicate over the current rows. The source owns version lookup and
// winner selection; SSA only combines the resulting mask with the user predicate.
class TDeduplicationProcessor: public IResourceProcessor {
private:
    TConclusion<TExecutionResult> DoExecute(const TProcessorContext& context, const TExecutionNodeContext& nodeContext) const override;

    ui64 DoGetWeight() const override {
        return std::numeric_limits<ui64>::max();
    }

public:
    explicit TDeduplicationProcessor(const ui32 outputId)
        : IResourceProcessor({}, { TColumnChainInfo(outputId) }, EProcessorType::Deduplication) {
    }

    bool IsAggregation() const override {
        return false;
    }

    // The manager returns a mask over the original portion, even if earlier
    // filters have already compacted the arrays in this collection.
    static TConclusionStatus SetResult(TAccessorsCollection& resources, const ui32 outputId, TColumnFilter filter);
};

}   // namespace NKikimr::NArrow::NSSA
