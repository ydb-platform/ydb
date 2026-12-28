#pragma once

#include <ydb/core/kqp/provider/yql_kikimr_expr_nodes.h>
#include <ydb/core/kqp/provider/yql_kikimr_gateway.h>

namespace NKikimr::NKqp {

class TTableParameters;

namespace NOpt {
struct TKqpOptimizeContext;
}

// The optimizer decides whether a compiled query is reusable. The compile service
// provides the implementation that stores an eligible plan.
class TGenericPlanner {
public:
    virtual ~TGenericPlanner() = default;

    void SetProgram(const NYql::TExprNode::TPtr& program);
    static void CheckOptimizerInput(NOpt::TKqpOptimizeContext& opt, const NYql::TTypeAnnotationContext& types);
    void Capture(const NKikimrKqp::TPreparedQuery& query, const NYql::TKikimrTablesData& tables,
        const TTableParameters& parameters, bool allowCache,
        const TMaybe<TString>& commandTagName);

private:
    virtual void StorePlan(const NKikimrKqp::TPreparedQuery& query, const NYql::TKikimrTablesData& tables,
        const TTableParameters& parameters, bool allowCache,
        const TMaybe<TString>& commandTagName, bool compareStatistics) = 0;

    bool ProgramFits = false;
    bool InputFits = false;
    bool CompareStatistics = false;
    const NYql::TTypeAnnotationContext* Types = nullptr;
};

} // namespace NKikimr::NKqp
