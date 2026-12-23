#pragma once
#include <yql/essentials/ast/yql_expr.h>
#include <util/generic/hash_set.h>
#include <util/generic/maybe.h>

namespace NYql {

struct TTypeAnnotationContext;
struct TExprContext;

struct TLineageRunOptions {
    bool Standalone = false;
    ui32 Version = 1;
    bool YsonTypeFormat = false;
    // Collects schema ambiguities hidden by merging reads when DistinctReadSchemas is disabled.
    THashSet<TString>* AmbiguousReadSchemas = nullptr;
};

TString CalculateLineage(const TExprNode& root, TTypeAnnotationContext& ctx, TExprContext& exprCtx, const TLineageRunOptions& options);

// Check that lineage section is not empty
void ValidateLineage(const TString& lineageStr);

// Compare lineage content independently of reference Ids and throw on a mismatch.
// The memory limit covers comparison containers; parsed TNode trees use their own allocator.
void CheckEquvalentLineages(const TString& lineageFirst, const TString& lineageSecond,
                            const THashSet<TString>& ambiguousReadSchemas = {}, TMaybe<ui64> memoryLimit = {});

} // namespace NYql
