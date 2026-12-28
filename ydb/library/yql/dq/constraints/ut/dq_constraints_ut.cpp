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

            // clang-format off
            auto sortColumns = ctx.Builder(pos)
                .List()
                    .List(0)
                        .Atom(0, "value")
                        .Atom(1, "Desc")
                    .Seal()
                    .List(1)
                        .Atom(0, "id")
                        .Atom(1, "Asc")
                    .Seal()
                .Seal()
                .Build();
            auto connection = ctx.Builder(pos)
                .Callable(TDqCnMerge::CallableName())
                    .Callable(0, TDqOutput::CallableName()).Seal()
                    .Add(1, sortColumns)
                .Seal()
                .Build();
            // clang-format on
            connection->SetTypeAnn(rows);
            connection->AddConstraint(named);
            // clang-format off
            auto program = ctx.Builder(pos)
                .Lambda()
                    .Param("wide")
                    .Arg("wide")
                .Seal()
                .Build();
            // clang-format on
            auto arg = program->Child(0)->Child(0);
            arg->SetTypeAnn(wideRows);
            arg->SetState(TExprNode::EState::TypeComplete);
            program->SetTypeAnn(wideRows);
            // clang-format off
            auto stage = ctx.Builder(pos)
                .Callable(TDqPhyStage::CallableName())
                    .List(0)
                        .Add(0, connection)
                    .Seal()
                    .Add(1, program)
                    .List(2).Seal()
                .Seal()
                .Build();
            // clang-format on
            stage->SetTypeAnn(ctx.MakeType<TTupleExprType>(TVector<const TTypeAnnotationNode*>{rows}));

            UNIT_ASSERT_VALUES_EQUAL(ConstraintDqStage(stage, ctx, ProcessSortConstraint), IGraphTransformer::TStatus::Repeat);
            UNIT_ASSERT_EQUAL(arg->GetConstraint<TSortedConstraintNode>(), positional);
            program->SetConstraints(arg->GetConstraintSet());
            program->SetState(TExprNode::EState::ConstrComplete);
            UNIT_ASSERT_VALUES_EQUAL(ConstraintDqStage(stage, ctx, ProcessSortConstraint), IGraphTransformer::TStatus::Ok);
            stage->SetState(TExprNode::EState::ConstrComplete);
            UNIT_ASSERT_EQUAL(stage->GetConstraint<TSortedConstraintNode>(), ProcessSortConstraint ? named : nullptr);

            // clang-format off
            auto output = ctx.Builder(pos)
                .Callable(TDqOutput::CallableName())
                    .Add(0, stage)
                    .Atom(1, "0")
                .Seal()
                .Build();
            // clang-format on
            output->SetTypeAnn(rows);
            UNIT_ASSERT_VALUES_EQUAL(ConstraintDqOutput(output, ctx, ProcessSortConstraint), IGraphTransformer::TStatus::Ok);
            UNIT_ASSERT_EQUAL(output->GetConstraint<TSortedConstraintNode>(), named);

            // clang-format off
            auto merge = ctx.Builder(pos)
                .Callable(TDqCnMerge::CallableName())
                    .Add(0, output)
                    .Add(1, sortColumns)
                .Seal()
                .Build();
            // clang-format on
            merge->SetTypeAnn(rows);
            UNIT_ASSERT_VALUES_EQUAL(ConstraintDqCnMerge(merge, ctx), IGraphTransformer::TStatus::Ok);
            // clang-format off
            auto nextProgram = ctx.Builder(pos)
                .Lambda()
                    .Param("nextWide")
                    .Arg("nextWide")
                .Seal()
                .Build();
            // clang-format on
            auto nextArg = nextProgram->Child(0)->Child(0);
            nextArg->SetTypeAnn(wideRows);
            nextArg->SetState(TExprNode::EState::TypeComplete);
            nextProgram->SetTypeAnn(wideRows);
            // clang-format off
            auto nextStage = ctx.Builder(pos)
                .Callable(TDqPhyStage::CallableName())
                    .List(0)
                        .Add(0, merge)
                    .Seal()
                    .Add(1, nextProgram)
                    .List(2).Seal()
                .Seal()
                .Build();
            // clang-format on
            nextStage->SetTypeAnn(stage->GetTypeAnn());
            UNIT_ASSERT_VALUES_EQUAL(ConstraintDqStage(nextStage, ctx, ProcessSortConstraint), IGraphTransformer::TStatus::Repeat);
            UNIT_ASSERT_EQUAL(nextArg->GetConstraint<TSortedConstraintNode>(), positional);
        }
    } // Y_UNIT_TEST_SUITE(DqStageConstraints)

} // namespace NYql::NDq
