#pragma once
#include "abstract.h"
#include <ydb/library/conclusion/verify/verify.h>

namespace NKikimr::NArrow::NSSA {

class TConstProcessor: public IResourceProcessor {
private:
    using TBase = IResourceProcessor;
    YDB_READONLY_DEF(std::shared_ptr<arrow::Scalar>, ScalarConstant);

    virtual TConclusion<TExecutionResult> DoExecute(const TProcessorContext& context, const TExecutionNodeContext& nodeContext) const override;

    virtual NJson::TJsonValue DoDebugJson() const override;

    virtual bool IsAggregation() const override {
        return false;
    }

public:
    TConstProcessor(const std::shared_ptr<arrow::Scalar>& scalar, const ui32 columnId)
        : TBase(std::vector<TColumnChainInfo>(), std::vector<TColumnChainInfo>({ TColumnChainInfo(columnId) }), EProcessorType::Const)
        , ScalarConstant(scalar) {
<<<<<<< HEAD
        AFL_VERIFY(ScalarConstant);
=======
        YDB_LOG_VERIFY_OR_THROW(ScalarConstant);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    }
};

}   // namespace NKikimr::NArrow::NSSA
