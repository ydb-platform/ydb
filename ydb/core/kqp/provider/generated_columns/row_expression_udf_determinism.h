#pragma once

#include <ydb/core/kqp/common/udf_determinism/udf_determinism.h>

namespace NYql {

// A generated column can defer an argument-dependent check until its call is annotated.
class TRowUdfChecks : public TUdfDeterminism {
public:
    using TUdfDeterminism::TUdfDeterminism;

    bool AcceptsSourceCall(const TExprNode& call, bool canDefer);
    bool AcceptsApplication(const TExprNode& callee, const TExprNode& application);

    const TExprNode* FirstUncheckedName() const;
    void CheckDeferredArguments(const TExprNode& call);

private:
    bool Defer(const TExprNode& call);

    TNodeOnNodeOwnedMap PendingNames;
};

} // namespace NYql
