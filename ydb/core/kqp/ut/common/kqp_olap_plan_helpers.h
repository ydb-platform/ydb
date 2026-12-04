#pragma once

#include "kqp_ut_common.h"

#include <ydb/core/kqp/expr_nodes/kqp_expr_nodes.h>
#include <yql/essentials/core/yql_expr_optimize.h>

namespace NKikimr::NKqp {

// Inspect the physical read and its processing lambda, independently of the
// legacy SSA explain format and of let-variable names in the printed AST.
class TOlapPhysicalPlan {
public:
    explicit TOlapPhysicalPlan(const TString& ast) {
        auto parsed = NYql::ParseAst(ast);
        UNIT_ASSERT_C(parsed.IsOk(), parsed.Issues.ToString());
        UNIT_ASSERT_C(NYql::CompileExpr(*parsed.Root, Root, Ctx, nullptr, nullptr),
            Ctx.IssueManager.GetIssues().ToString());
        const auto reads = NYql::FindNodes(Root, [](const NYql::TExprNode::TPtr& node) {
            return NYql::NNodes::TKqpReadOlapTableRangesBase::Match(node.Get());
        });
        UNIT_ASSERT_VALUES_EQUAL_C(reads.size(), 1, ast);
        Read = reads.front();
    }

    NYql::NNodes::TKqpReadOlapTableRangesBase GetRead() const {
        return NYql::NNodes::TKqpReadOlapTableRangesBase(Read);
    }

    NYql::TExprNode::TPtr FindInProcess(TStringBuf callable) const {
        return NYql::FindNode(GetRead().Process().Ptr(), [callable](const NYql::TExprNode::TPtr& node) {
            return node->IsCallable(callable);
        });
    }

    void CheckItemsLimit(ui64 limit) const {
        const auto setting = NYql::FindNode(GetRead().Settings().Ptr(), [](const NYql::TExprNode::TPtr& node) {
            return node->IsList() && node->ChildrenSize() == 2 && node->Head().IsAtom("ItemsLimit");
        });
        UNIT_ASSERT_C(setting, "No ItemsLimit on the physical OLAP read");
        UNIT_ASSERT(setting->Tail().IsCallable("Uint64"));
        UNIT_ASSERT_VALUES_EQUAL(setting->Tail().Head().Content(), ToString(limit));
    }

    bool HasSetting(TStringBuf name) const {
        for (const auto& setting : GetRead().Settings()) {
            if (setting.Name().Value() == name) {
                return true;
            }
        }
        return false;
    }

private:
    NYql::TExprContext Ctx;
    NYql::TExprNode::TPtr Root;
    NYql::TExprNode::TPtr Read;
};

inline NJson::TJsonValue GetRboOlapRead(const NJson::TJsonValue& plan, TStringBuf path) {
    // A successful legacy fallback must not satisfy the new-optimizer twin.
    UNIT_ASSERT_C(plan["SimplifiedPlan"]["OptimizerStats"].Has("CBOTreesTotal"), plan);
    auto read = FindPlanNodeByKv(plan["Plan"], "Path", TString(path));
    UNIT_ASSERT_C(read.IsDefined(), plan);
    UNIT_ASSERT_VALUES_EQUAL_C(read["Storage"].GetStringSafe(), "Column", plan);
    UNIT_ASSERT_C(read["ReadColumns"].IsArray(), plan);
    return read;
}

} // namespace NKikimr::NKqp
