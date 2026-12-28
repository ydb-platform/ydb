#pragma once

#include <ydb/core/kqp/opt/cbo/cbo_interesting_orderings.h>
#include <ydb/core/kqp/opt/cbo/cbo_optimizer_new.h>
#include <ydb/core/kqp/opt/rbo/kqp_operator.h>

#include <memory>
#include <util/generic/hash.h>
#include <util/generic/ptr.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>
#include <util/system/types.h>

namespace NYql {

struct TTypeAnnotationContext;

} // namespace NYql

namespace NKikimr::NKqp {

constexpr size_t MaxShuffleEliminationRelationCount = 256;

// Mark joins have no CBO representation. Until the hypergraph checks null
// rejection, keep null-safe joins as leaves too. In (A LEFT B) LEFT C,
// B.k IS NOT DISTINCT FROM C.k can match C even when B is missing.
inline bool IsCBOJoinBoundary(const TOpJoin& join) {
    return join.IsMarkJoin() || HasEqualNullsKey(join.JoinKeys);
}

struct TShuffleEliminationContext {
    TSimpleSharedPtr<TOrderingsStateMachine> FSM;
    TTableAliasMap TableAliasMap;
};

struct TCBOBoundaryEdge {
    IOperator* Parent = nullptr;
    ui32 ChildIndex = 0;

    bool operator==(const TCBOBoundaryEdge& other) const {
        return Parent == other.Parent && ChildIndex == other.ChildIndex;
    }

    struct THashFunction {
        size_t operator()(const TCBOBoundaryEdge& key) const {
            return THash<IOperator*>()(key.Parent) ^ THash<ui32>()(key.ChildIndex);
        }
    };
};

// A boundary input of the CBO tree. Its output IDs are its CBO columns.
struct TCBOLeaf {
    TIntrusivePtr<IOperator> Op;
    TCBOBoundaryEdge Edge;
    TString RelationName;
    TString SourceTableName;
};

TVector<TCBOLeaf> BuildCBOLeaves(const TOpCBOTree& cboTree);

TShuffleEliminationContext BuildShuffleEliminationContext(
    const std::shared_ptr<TJoinOptimizerNode>& joinTree,
    TVector<std::shared_ptr<TRelOptimizerNode>>& rels,
    const TVector<TCBOLeaf>& leaves);

std::shared_ptr<TJoinOptimizerNode> ConvertJoinTree(
    TIntrusivePtr<TOpCBOTree>& cboTree,
    NYql::TTypeAnnotationContext& typeCtx,
    const TColumnLineage& lineage,
    TVector<std::shared_ptr<TRelOptimizerNode>>& rels,
    const TVector<TCBOLeaf>& leaves);

TIntrusivePtr<IOperator> ConvertOptimizedTree(
    std::shared_ptr<IBaseOptimizerNode> tree,
    const TVector<TCBOLeaf>& leaves,
    TPositionHandle pos,
    TExprContext& ctx,
    TPlanProps& props);

std::string FormatJoinTree(const char* title, const std::shared_ptr<IBaseOptimizerNode>& joinTree);

} // namespace NKikimr::NKqp
