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
    // The resolved traversal reports unknown bindings at the Udf node itself.
    return Classify(callee) != ERowUdfDeterminism::NeedsArguments
        || CheckApplicationArguments(GetUdfName(callee), application);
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
