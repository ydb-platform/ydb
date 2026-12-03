#include "reset_opt.h"

#include <util/string/split.h>

namespace NKikimr::NKqp {

TConclusionStatus TResetOptionsOperation::DoDeserialize(NYql::TObjectSettingsImpl::TFeaturesExtractor& features) {
    auto fValue = features.Extract("NAME");
    if (!fValue) {
        return TConclusionStatus::Fail("can't find alter parameter NAME");
    }
    // the schemeshard knows the options and checks the names
    for (auto&& name : StringSplitter(*fValue).SplitBySet(", ").SkipEmpty().ToList<TString>()) {
        Options.emplace(std::move(name));
    }
    if (Options.empty()) {
        return TConclusionStatus::Fail("NAME is empty");
    }
    return TConclusionStatus::Success();
}

void TResetOptionsOperation::DoSerializeScheme(NKikimrSchemeOp::TAlterColumnTableSchema& schemaData) const {
    for (const auto& option : Options) {
        schemaData.MutableOptions()->AddResetOptions(option);
    }
}

}   // namespace NKikimr::NKqp
