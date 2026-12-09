#include <ydb/library/testlib/helpers.h>
#include <ydb/library/yql/dq/constraints/dq_constraints.h>
#include <ydb/library/yql/dq/expr_nodes/dq_expr_nodes.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NYql::NDq {

    Y_UNIT_TEST_SUITE(DqStageConstraints) {
        Y_UNIT_TEST_TWIN(WideChannelSortKeys, ProcessSortConstraint) {
            using namespace NNodes;
            TExprContext ctx;
            const auto pos = ctx.AppendPosition({});
            const auto* keyType = ctx.MakeType<TDataExprType>(NUdf::EDataSlot::Uint64);
            const auto* row = ctx.MakeType<TStructExprType>(TVector<const TItemExprType*>{
                ctx.MakeType<TItemExprType>("id", keyType), ctx.MakeType<TItemExprType>("value", keyType)});
            const auto* rows = ctx.MakeType<TListExprType>(row);
            const auto* wideRows = ctx.MakeType<TStreamExprType>(
                ctx.MakeType<TMultiExprType>(TVector<const TTypeAnnotationNode*>{keyType, keyType}));

            const auto sortBy = [&](std::string_view descending, std::string_view ascending) {
                using TSet = TPartOfConstraintBase::TSetType;
                using TPath = TPartOfConstraintBase::TPathType;
                return ctx.MakeConstraint<TSortedConstraintNode>(TSortedConstraintNode::TContainerType{
                    {TSet{TPath{descending}}, false}, {TSet{TPath{ascending}}, true}});
            };
            const auto* named = sortBy("value", "id");
            const auto* positional = sortBy("1", "0");

            auto sortColumns = ctx.NewList(pos, {
                                                    ctx.NewList(pos, {ctx.NewAtom(pos, "value"), ctx.NewAtom(pos, "Desc")}),
                                                    ctx.NewList(pos, {ctx.NewAtom(pos, "id"), ctx.NewAtom(pos, "Asc")}),
                                                });
            auto connection = ctx.NewCallable(pos, TDqCnMerge::CallableName(),
                                              {ctx.NewCallable(pos, TDqOutput::CallableName(), {}), sortColumns});
            connection->SetTypeAnn(rows);
            connection->AddConstraint(named);
            auto arg = ctx.NewArgument(pos, "wide");
            arg->SetTypeAnn(wideRows);
            arg->SetState(TExprNode::EState::TypeComplete);
            auto program = ctx.NewLambda(pos, ctx.NewArguments(pos, {arg}), TExprNode::TPtr(arg));
            program->SetTypeAnn(wideRows);
            auto stage = ctx.NewCallable(pos, TDqPhyStage::CallableName(),
                                         {ctx.NewList(pos, {connection}), program, ctx.NewList(pos, {})});
            stage->SetTypeAnn(ctx.MakeType<TTupleExprType>(TVector<const TTypeAnnotationNode*>{rows}));

            UNIT_ASSERT_VALUES_EQUAL(ConstraintDqStage(stage, ctx, ProcessSortConstraint), IGraphTransformer::TStatus::Repeat);
            UNIT_ASSERT_EQUAL(arg->GetConstraint<TSortedConstraintNode>(), positional);
            program->SetConstraints(arg->GetConstraintSet());
            program->SetState(TExprNode::EState::ConstrComplete);
            UNIT_ASSERT_VALUES_EQUAL(ConstraintDqStage(stage, ctx, ProcessSortConstraint), IGraphTransformer::TStatus::Ok);
            stage->SetState(TExprNode::EState::ConstrComplete);
            UNIT_ASSERT_EQUAL(stage->GetConstraint<TSortedConstraintNode>(), ProcessSortConstraint ? named : nullptr);

            auto output = ctx.NewCallable(pos, TDqOutput::CallableName(), {stage, ctx.NewAtom(pos, "0")});
            output->SetTypeAnn(rows);
            UNIT_ASSERT_VALUES_EQUAL(ConstraintDqOutput(output, ctx, ProcessSortConstraint), IGraphTransformer::TStatus::Ok);
            UNIT_ASSERT_EQUAL(output->GetConstraint<TSortedConstraintNode>(), named);

            auto merge = ctx.NewCallable(pos, TDqCnMerge::CallableName(), {output, sortColumns});
            merge->SetTypeAnn(rows);
            UNIT_ASSERT_VALUES_EQUAL(ConstraintDqCnMerge(merge, ctx), IGraphTransformer::TStatus::Ok);
            auto nextArg = ctx.NewArgument(pos, "nextWide");
            nextArg->SetTypeAnn(wideRows);
            nextArg->SetState(TExprNode::EState::TypeComplete);
            auto nextProgram = ctx.NewLambda(pos, ctx.NewArguments(pos, {nextArg}), TExprNode::TPtr(nextArg));
            nextProgram->SetTypeAnn(wideRows);
            auto nextStage = ctx.NewCallable(pos, TDqPhyStage::CallableName(),
                                             {ctx.NewList(pos, {merge}), nextProgram, ctx.NewList(pos, {})});
            nextStage->SetTypeAnn(stage->GetTypeAnn());
            UNIT_ASSERT_VALUES_EQUAL(ConstraintDqStage(nextStage, ctx, ProcessSortConstraint), IGraphTransformer::TStatus::Repeat);
            UNIT_ASSERT_EQUAL(nextArg->GetConstraint<TSortedConstraintNode>(), positional);
        }
    } // Y_UNIT_TEST_SUITE(DqStageConstraints)

} // namespace NYql::NDq
