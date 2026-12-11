#pragma once

#include <ydb/core/kqp/host/new_parser/kqp_type_annotation.h>
#include <ydb/core/kqp/opt/rbo/kqp_operator.h>

namespace NKikimr::NKqp::NNewYql {

// The host provides the provider-specific table node only after validating
// that its catalog identity still matches the snapshot used for resolution.
// The lowerer needs storage kind for the read but does not load metadata itself.
struct TRboTable {
    NYql::TExprNode::TPtr Table; // TKqpTable, including path ID and schema version.
    NYql::EStorageType StorageType = NYql::EStorageType::RowStorage;
    // Query-context lambdas over a named physical row; never physical read IUs.
    THashMap<TString, NYql::TExprNode::TPtr> VirtualColumns = {};
};

// The callback may request frontend fallback; returning a node for a different
// schema would invalidate both resolved column identities and annotated types.
using TRboTableLookup = std::function<TRboTable(const TTableMetadata&)>;

// Translate a resolved and annotated query directly into a logical RBO root.
// Scalar expressions reuse the annotator's rewrites and coercions; relational
// stages produce operators and map AST column IDs to IUs in one plan registry.
// The root defines the visible result columns and retains the query's ordering.
// orderedColumns controls plain-star column presentation; it does not request
// row sorting. Each call creates an independent lowerer and sharing caches.
//
// The returned root owns its IU registry and subplans; expression context must
// outlive it. Syntax, names and annotations are unchanged and may be reused.
// Table lookup must reject unavailable or changed metadata. Unsupported
// semantics throw TNewYqlParserFallback; no partial plan escapes, and the caller
// decides whether to retry through the legacy frontend.
TIntrusivePtr<TOpRoot> LowerToRbo(const TQuery& query, const TScriptAST& script,
    const TResolvedNames& names, const TAnnotatedAst& annotations,
    NYql::TExprContext& ctx, const TRboTableLookup& tables, bool orderedColumns = false, TCompileTrace* trace = nullptr);

struct TRboWriteSettings {
    bool OrderedColumns = false;
    bool EnableIndexStreamWrite = true;
};

// Translate an annotated INSERT/UPSERT/REPLACE/UPDATE/DELETE into a logical
// TableEffect and result root. The input can be VALUES, a query, or a searched
// target-table read. Annotated assignments/defaults and target metadata determine
// the write row, index-maintenance values and RETURNING schema.
// settings controls RETURNING column presentation and index stream-write options;
// the returned root owns the IU registry, subplans and effect flags for this call.
// Input reuse, expression-context lifetime, table validation and fallback follow
// the same contract as LowerToRbo. Writes currently require row storage.
TIntrusivePtr<TOpRoot> LowerWriteToRbo(const TWriteStatement& write, const TScriptAST& script,
    const TResolvedNames& names, const TAnnotatedAst& annotations,
    NYql::TExprContext& ctx, const TRboTableLookup& tables, const TRboWriteSettings& settings = {}, TCompileTrace* trace = nullptr);

} // namespace NKikimr::NKqp::NNewYql
