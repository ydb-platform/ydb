#pragma once

#include <ydb/core/tx/columnshard/normalizer/abstract/abstract.h>

namespace NKikimr::NOlap {

class TResetSubDomainSpaceReasonsNormalizer: public TNormalizationController::INormalizerComponent {
    using TBase = TNormalizationController::INormalizerComponent;

public:
    static TString GetClassNameStatic() {
        return ::ToString(ENormalizerSequentialId::ResetSubDomainSpaceReasons);
    }

private:
    static inline TFactory::TRegistrator<TResetSubDomainSpaceReasonsNormalizer> Registrator =
        TFactory::TRegistrator<TResetSubDomainSpaceReasonsNormalizer>(GetClassNameStatic());

    std::optional<ENormalizerSequentialId> DoGetEnumSequentialId() const override {
        return ENormalizerSequentialId::ResetSubDomainSpaceReasons;
    }

    TConclusion<std::vector<INormalizerTask::TPtr>> DoInit(
        const TNormalizationController& controller, NTabletFlatExecutor::TTransactionContext& txc) override;

public:
    using TBase::TBase;

    TString GetClassName() const override {
        return GetClassNameStatic();
    }
};

}   // namespace NKikimr::NOlap
