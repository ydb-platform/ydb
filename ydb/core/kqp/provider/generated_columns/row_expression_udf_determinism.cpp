#include "row_expression_udf_determinism.h"

namespace NYql {

bool TRowUdfChecks::AcceptsSourceCall(const TExprNode& call, bool canDefer) {
    switch (Classify(call)) {
        case ERowUdfDeterminism::Unknown:
            return false;
        case ERowUdfDeterminism::Deterministic:
            return true;
        case ERowUdfDeterminism::NeedsArguments:
            break;
    }
    if (!call.IsCallable("SqlCall")) {
        return false;
    }
    const auto name = GetUdfName(call);
    const auto args = GetSqlCallArguments(call);
    if (CheckRowUdfArguments(name, args)) {
        return true;
    }
    return canDefer && name == "Url.BuildQueryString" && !args.empty() && !args.front()->GetTypeAnn() && Defer(call);
}

bool TRowUdfChecks::AcceptsApplication(const TExprNode& callee, const TExprNode& application) {
    if (Classify(callee) != ERowUdfDeterminism::NeedsArguments) {
        // The resolved traversal checks the Udf node itself for an unknown contract.
        return true;
    }
    if (application.IsCallable("NamedApply")) {
        const bool hasOnlyPositionalArgs = application.ChildrenSize() == 3 && application.Child(1)->IsList()
            && application.Child(2)->IsCallable("AsStruct") && !application.Child(2)->ChildrenSize();
        if (!hasOnlyPositionalArgs) {
            return false;
        }

        const auto positionalArgs = application.Child(1)->Children();
        return CheckRowUdfArguments(GetUdfName(callee), positionalArgs);
    }

    return CheckRowUdfArguments(GetUdfName(callee), application.Children().Slice(1));
}

bool TRowUdfChecks::Defer(const TExprNode& call) {
    if (PendingNames.contains(call.Child(0))) {
        return true;
    }
    // Expansion can copy a call, but preserves its name atom. Only use an atom
    // owned by a single source call as evidence for that particular overload.
    if (!call.Head().Unique()) {
        return false;
    }
    PendingNames.emplace(call.Child(0), call.HeadPtr());
    return true;
}

void TRowUdfChecks::CheckDeferredArguments(const TExprNode& call) {
    if (PendingNames.empty() || !call.IsCallable("SqlCall") || !call.ChildrenSize()) {
        return;
    }
    const auto it = PendingNames.find(call.Child(0));
    if (it != PendingNames.end() && CheckRowUdfArguments(GetUdfName(call), GetSqlCallArguments(call))) {
        PendingNames.erase(it);
    }
}

const TExprNode* TRowUdfChecks::FirstUncheckedName() const {
    return PendingNames.empty() ? nullptr : PendingNames.begin()->first;
}

} // namespace NYql
