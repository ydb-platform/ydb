#include <ydb/core/kqp/compute_actor/kqp_compute_actor.h>
#include <ydb/core/kqp/query_compiler/kqp_mkql_compiler.h>
#include <ydb/core/kqp/runtime/kqp_scan_data.h>
#include <ydb/library/yql/dq/comp_nodes/ut/utils/utils.h>
#include <ydb/library/yql/dq/type_ann/dq_type_ann.h>

#include <yql/essentials/core/yql_type_annotation.h>
#include <yql/essentials/providers/common/transform/yql_visit.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NKqp {

Y_UNIT_TEST_SUITE(KqpHashJoinCore) {
    Y_UNIT_TEST(CompileAndExecuteFullBlockHashJoin) {
        using namespace NMiniKQL;
        struct TCase {
            bool Grid;
            TVector<ui64> Right;
            TVector<std::optional<ui64>> ExpectedLeft;
            TVector<std::optional<ui64>> ExpectedRight;
        };
        const TCase cases[] = {
            {false, {2, 3}, {1, 2, {}}, {{}, 2, 3}},
            {true, {2, 3}, {1, 1, 2, 2}, {2, 3, 2, 3}},
            {true, {}, {1, 2}, {std::nullopt, std::nullopt}},
        };
        for (const auto& test : cases) {
            TKqpScanComputeContext computeCtx(NYql::NDqProto::DQ_STATS_MODE_NONE);
            TSetup<false> setup(GetKqpActorComputeFactory(&computeCtx, std::nullopt));
            TKqlCompileContext compileCtx("ut", MakeIntrusive<NYql::TKikimrTablesData>(),
                                          *setup.Env, *setup.FunctionRegistry);
            NYql::TTypeAnnotationContext types;
            const auto compiler = CreateKqlCompiler(compileCtx, types);
            NYql::TExprContext ctx;
            const auto pos = ctx.AppendPosition({});
            auto& pb = compileCtx.PgmBuilder();
            NYql::NCommon::TMkqlBuildContext buildCtx(*compiler, pb, ctx);

            // Supply a physical core directly so this test does not depend on optimizer selection.
            const auto* key = ctx.MakeType<NYql::TDataExprType>(NUdf::EDataSlot::Uint64);
            const auto* inputType = ctx.MakeType<NYql::TStreamExprType>(ctx.MakeType<NYql::TMultiExprType>(
                NYql::TTypeAnnotationNode::TListType{
                    ctx.MakeType<NYql::TBlockExprType>(key), ctx.MakeType<NYql::TScalarExprType>(key)}));
            const auto input = [&](TStringBuf name, const TVector<ui64>& values) {
                auto arg = ctx.NewArgument(pos, name);
                arg->SetTypeAnn(inputType);
                const auto rows = pb.Zip(BuildListNodes(pb, values));
                buildCtx.Memoization.emplace(arg.Get(), pb.WideToBlocks(ToWideStream(pb, rows)));
                return arg;
            };
            const auto keys = [&](TStringBuf value) {
                return test.Grid ? ctx.NewList(pos, {}) : ctx.NewList(pos, {ctx.NewAtom(pos, value)});
            };
            const auto join = ctx.NewCallable(pos, "BlockHashJoinCore", {
                input("left", {1, 2}), input("right", test.Right),
                ctx.NewAtom(pos, "Full"), keys("0"), keys("0"), keys("l.key"), keys("r.key"), ctx.NewList(pos, {}),
            });
            NYql::TExprNode::TPtr annotated;
            const auto status = NYql::NDq::CreateDqTypeAnnotationTransformer()->Transform(join, annotated, ctx);
            UNIT_ASSERT_C(status == NYql::IGraphTransformer::TStatus::Ok, ctx.IssueManager.GetIssues().ToString());

            const auto program = NYql::NCommon::MkqlBuildExpr(*annotated, buildCtx);
            const auto expected = ConvertVectorsToTuples(setup, test.ExpectedLeft, test.ExpectedRight);
            auto graph = setup.BuildGraph(program);
            CompareListAndBlockStreamIgnoringOrder(expected, *graph);
        }
    }
}

} // namespace NKikimr::NKqp
