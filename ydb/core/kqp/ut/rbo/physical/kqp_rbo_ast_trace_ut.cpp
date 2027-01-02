#include <ydb/core/kqp/opt/rbo/traces/kqp_rbo_yql_ast_trace.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NKqp {

Y_UNIT_TEST_SUITE(KqpRboAstTrace) {
    Y_UNIT_TEST(CorrelationAndWindowAliasesHaveTheirOperatorColor) {
        using NYqlAstTrace::OperatorColorFor;
        using optimizer_trace::OperatorColor;
        for (const auto* op : {"AddDependencies", "KqpOpAddDependencies", "Correlated", "CBOTree", "DependentJoin"}) {
            UNIT_ASSERT_C(OperatorColorFor(op) == OperatorColor::Violet, op);
        }
        UNIT_ASSERT(OperatorColorFor("YqlAggWin") == OperatorColor::Amber);
        UNIT_ASSERT(OperatorColorFor("EmptySource") == OperatorColor::Teal);
    }

    Y_UNIT_TEST(PhysicalShuffleKeepsExecutionFlagsOutOfTheLabel) {
        NYql::TExprContext ctx;
        const NYql::TPositionHandle pos;
        const auto expr = ctx.NewCallable(pos, "DqCnHashShuffle", {
            ctx.NewCallable(pos, "DqOutput", {}), ctx.NewList(pos, {ctx.NewAtom(pos, "key")}),
            ctx.NewAtom(pos, "1"), ctx.NewAtom(pos, "HashV2")});
        const auto node = NYqlAstTrace::BuildExprTree(*expr);
        UNIT_ASSERT_VALUES_EQUAL(node.op, "DqCnHashShuffle");
        UNIT_ASSERT(node.label.find("HashV2") == std::string::npos);
        UNIT_ASSERT_VALUES_EQUAL(node.fields.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(node.fields[0].key, "UseSpilling");
        UNIT_ASSERT_VALUES_EQUAL(node.fields[0].value, "1");
        UNIT_ASSERT_VALUES_EQUAL(node.fields[1].key, "HashFunction");
        UNIT_ASSERT_VALUES_EQUAL(node.fields[1].value, "HashV2");
    }

    Y_UNIT_TEST(PhysicalChannelUsesItsOwnTypedProgramArgument) {
        NYql::TExprContext ctx;
        const NYql::TPositionHandle pos;
        const auto* value = ctx.MakeType<NYql::TDataExprType>(NYql::NUdf::EDataSlot::Uint64);
        const auto blocks = ctx.NewArgument(pos, "a");
        blocks->SetTypeAnn(ctx.MakeType<NYql::TStreamExprType>(ctx.MakeType<NYql::TMultiExprType>(
            NYql::TTypeAnnotationNode::TListType{ctx.MakeType<NYql::TBlockExprType>(value), ctx.MakeType<NYql::TScalarExprType>(value)})));
        const auto rows = ctx.NewArgument(pos, "b");
        rows->SetTypeAnn(ctx.MakeType<NYql::TFlowExprType>(ctx.MakeType<NYql::TMultiExprType>(
            NYql::TTypeAnnotationNode::TListType{value})));
        const auto narrow = ctx.NewArgument(pos, "c");
        narrow->SetTypeAnn(ctx.MakeType<NYql::TStreamExprType>(value));
        const auto unknown = ctx.NewArgument(pos, "d");
        const auto inputs = ctx.NewList(pos, {
            ctx.NewCallable(pos, "DqCnHashShuffle", {}), ctx.NewCallable(pos, "DqCnMap", {}),
            ctx.NewCallable(pos, "DqCnBroadcast", {}), ctx.NewCallable(pos, "DqCnMap", {})});
        const auto program = ctx.NewLambda(pos, ctx.NewArguments(pos, {blocks, rows, narrow, unknown}), ctx.NewCallable(pos, "Body", {}));
        const auto stage = ctx.NewCallable(pos, "DqPhyStage", {inputs, program, ctx.NewList(pos, {})});
        const auto plan = NYqlAstTrace::BuildExprTree(*stage);
        const auto& edges = plan.children.at(0).children;
        UNIT_ASSERT_VALUES_EQUAL(edges.at(0).fields.at(0).key, "ChannelFormat");
        UNIT_ASSERT_VALUES_EQUAL(edges.at(0).fields.at(0).value, "Blocks");
        UNIT_ASSERT_VALUES_EQUAL(edges.at(1).fields.at(0).value, "Wide rows");
        UNIT_ASSERT_VALUES_EQUAL(edges.at(2).fields.at(0).value, "Rows");
        UNIT_ASSERT(edges.at(3).fields.empty());
        UNIT_ASSERT(!unknown->GetTypeAnn());
    }

    Y_UNIT_TEST(DeepAndWidePlansPreserveSourceSlots) {
        NYql::TExprContext ctx;
        const NYql::TPositionHandle pos;
        auto expr = ctx.NewCallable(pos, "KqpOpRead", {});
        for (size_t i = 0; i < 96; ++i) {
            expr = ctx.NewCallable(pos, "KqpOpFilter", {ctx.NewAtom(pos, "inline"), expr});
        }
        NYql::TExprNode::TListType stages{expr};
        for (size_t i = 1; i < 401; ++i) {
            stages.push_back(ctx.NewCallable(pos, "DqPhyStage", {}));
        }
        const auto root = NYqlAstTrace::BuildExprTree(*ctx.NewCallable(pos, "KqpPhysicalQuery", std::move(stages)));
        UNIT_ASSERT_VALUES_EQUAL(root.children.size(), 401);
        UNIT_ASSERT_VALUES_EQUAL(root.inputLabels.size(), root.children.size());
        UNIT_ASSERT_VALUES_EQUAL(root.inputLabels.back(), "$400");
        UNIT_ASSERT_VALUES_EQUAL(root.children.back().op, "DqPhyStage");
        const auto* node = &root.children.front();
        for (size_t i = 0; i < 96; ++i) {
            UNIT_ASSERT_VALUES_EQUAL(node->children.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(node->inputLabels.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(node->inputLabels.front(), "$1");
            UNIT_ASSERT(node->color == optimizer_trace::OperatorColor::Blue);
            node = &node->children.front();
        }
        UNIT_ASSERT_VALUES_EQUAL(node->op, "KqpOpRead");
        UNIT_ASSERT(node->color == optimizer_trace::OperatorColor::Teal);
    }

    Y_UNIT_TEST(TypesStayAtTheirUsesAndKeepComputedInputs) {
        NYql::TExprContext ctx;
        const NYql::TPositionHandle pos;
        const auto type = ctx.NewCallable(pos, "OptionalType", {
            ctx.NewCallable(pos, "DataType", {ctx.NewAtom(pos, "Int64")})});
        const auto read = ctx.NewCallable(pos, "Read", {});
        const auto field = ctx.NewList(pos, {ctx.NewAtom(pos, "a b"), type});
        const auto root = NYqlAstTrace::BuildExprTree(*ctx.NewCallable(pos, "Example", {
            type, read, ctx.NewList(pos, {}), type, read, ctx.NewCallable(pos, "Void", {}),
            ctx.NewCallable(pos, "StructType", {field}), ctx.NewCallable(pos, "OptionalType", {read})}));
        UNIT_ASSERT_VALUES_EQUAL(root.label,
            "Example (OptionalType (DataType Int64)) $1 (List) (OptionalType (DataType Int64)) $4 (Void) $6 $7");
        UNIT_ASSERT_VALUES_EQUAL(root.children.size(), 4);
        UNIT_ASSERT_VALUES_EQUAL(root.inputLabels.at(1), "$4");
        UNIT_ASSERT_VALUES_EQUAL(root.children.at(1).referenceId.value(), root.children.front().id);
        UNIT_ASSERT_VALUES_EQUAL(root.children.at(2).label, "StructType (List \"a b\" (OptionalType (DataType Int64)))");
        UNIT_ASSERT_VALUES_EQUAL(root.children.back().label, "OptionalType $0");
        UNIT_ASSERT_VALUES_EQUAL(root.children.back().children.at(0).referenceId.value(), root.children.front().id);
    }

    Y_UNIT_TEST(SharedLiteralsKeepValuesWithoutMergingComputedInputs) {
        NYql::TExprContext ctx;
        const NYql::TPositionHandle pos;
        const auto value = ctx.NewCallable(pos, "Just", {ctx.NewCallable(pos, "Int32", {ctx.NewAtom(pos, "42")})});
        const auto slot = ctx.NewCallable(pos, "Member", {ctx.NewArgument(pos, "row"), ctx.NewAtom(pos, "name")});
        const auto cast = ctx.NewCallable(pos, "Cast", {slot, ctx.NewCallable(pos, "DataType", {ctx.NewAtom(pos, "Int64")})});
        const auto longValue = ctx.NewCallable(pos, "String", {ctx.NewAtom(pos, TString(512, 'x'))});
        const auto root = NYqlAstTrace::BuildExprTree(*ctx.NewCallable(pos, "Example",
            {value, slot, cast, value, cast, longValue}));
        UNIT_ASSERT_VALUES_EQUAL(root.label, "Example (Just (Int32 42)) (Member $row name) $2 (Just (Int32 42)) $4 $5");
        UNIT_ASSERT_VALUES_EQUAL(root.children.size(), 3);
        UNIT_ASSERT_VALUES_EQUAL(root.children.front().label, "Cast (Member $row name) (DataType Int64)");
        UNIT_ASSERT_VALUES_EQUAL(root.children.at(1).referenceId.value(), root.children.front().id);
        UNIT_ASSERT_VALUES_EQUAL(root.children.back().label, "String " + std::string(512, 'x'));
    }

    Y_UNIT_TEST(StageIdsAreMetadataOnlyInStageSettings) {
        NYql::TExprContext ctx;
        const NYql::TPositionHandle pos;
        auto pair = [&](TStringBuf name, TStringBuf value) {
            return ctx.NewList(pos, {ctx.NewAtom(pos, name), ctx.NewAtom(pos, value)});
        };
        auto stage = [&](TStringBuf id, TStringBuf mode) {
            return ctx.NewCallable(pos, "DqPhyStage", {ctx.NewList(pos, {}), ctx.NewCallable(pos, "Program", {}),
                ctx.NewList(pos, {pair("_id", id), pair("_logical_id", "72"), pair("_partition_mode", mode)})});
        };
        const auto first = NYqlAstTrace::BuildExprTree(*stage("run1", "single"));
        const auto second = NYqlAstTrace::BuildExprTree(*stage("run2", "single"));
        const auto changed = NYqlAstTrace::BuildExprTree(*stage("run2", "aggregate"));
        UNIT_ASSERT_VALUES_EQUAL(first.label, second.label);
        UNIT_ASSERT_VALUES_UNEQUAL(first.label, changed.label);
        UNIT_ASSERT_VALUES_EQUAL(first.label, "DqPhyStage (List) $1 (List (List _partition_mode single))");
        UNIT_ASSERT_VALUES_EQUAL(first.fields.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(first.fields.at(0).key, "StageGuid");
        UNIT_ASSERT_VALUES_EQUAL(second.fields.at(0).value, "run2");
        UNIT_ASSERT_VALUES_EQUAL(first.fields.at(1).key, "LogicalStageId");
        UNIT_ASSERT_VALUES_EQUAL(first.fields.at(1).value, "72");

        // A non-literal forces the settings list out of line. It can also
        // be shared with a normal expression where _id is meaningful data.
        const auto settings = ctx.NewList(pos, {pair("_id", "fresh"), ctx.NewCallable(pos, "Wide", {})});
        const auto dq = ctx.NewCallable(pos, "DqStage", {ctx.NewList(pos, {}), ctx.NewList(pos, {}), settings});
        const auto root = NYqlAstTrace::BuildExprTree(*ctx.NewCallable(pos, "Example", {dq, settings}));
        const auto& projected = root.children.at(0);
        UNIT_ASSERT_VALUES_EQUAL(projected.fields.at(0).value, "fresh");
        UNIT_ASSERT_VALUES_EQUAL(projected.children.at(0).label, "List $1");
        UNIT_ASSERT_VALUES_EQUAL(root.children.at(1).label, "List (List _id fresh) $1");
    }

    Y_UNIT_TEST(PrintsAstSourceWithoutConsumingCompilerIds) {
        NYql::TExprContext ctx;
        const NYql::TPositionHandle pos;
        const auto read = ctx.NewCallable(pos, "Read", {ctx.NewAtom(pos, "sales")});
        const auto filter = ctx.NewCallable(pos, "Filter", {read, ctx.NewAtom(pos, "x")});
        const auto nextId = ctx.NextUniqueId;
        const auto tile = NYqlAstTrace::ExprTile(ctx, "Logical", *filter);
        UNIT_ASSERT(tile.textRepresentation);
        UNIT_ASSERT_STRING_CONTAINS(*tile.textRepresentation, "Filter");
        UNIT_ASSERT_STRING_CONTAINS(*tile.textRepresentation, "sales");
        const auto stages = NYqlAstTrace::PhysicalListTile(ctx, "Stages", {filter, read}, "Stages", "Stage");
        UNIT_ASSERT(stages.textRepresentation);
        const auto& text = *stages.textRepresentation;
        UNIT_ASSERT_STRING_CONTAINS(text, "Read");
        UNIT_ASSERT_VALUES_EQUAL(text.find("Read"), text.rfind("Read"));
        UNIT_ASSERT_VALUES_EQUAL(ctx.NextUniqueId, nextId);
    }

    Y_UNIT_TEST(ShareDefinitionsAcrossStagesButNotSnapshots) {
        NYql::TExprContext ctx;
        const NYql::TPositionHandle pos;
        const auto read = ctx.NewCallable(pos, "KqpBlockReadOlapTableRanges", {});
        const auto join = ctx.NewCallable(pos, "BlockHashJoinCore", {read, read});
        const auto stages = NYqlAstTrace::BuildExprListTree({join, read}, "Stages", "Stage");
        UNIT_ASSERT_VALUES_EQUAL(stages.children.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(stages.inputLabels.at(1), "Stage 1");
        const auto& first = stages.children.front();
        UNIT_ASSERT(first.color == optimizer_trace::OperatorColor::Violet);
        UNIT_ASSERT_VALUES_EQUAL(first.children.size(), 2);
        const auto& id = first.children.front().id;
        UNIT_ASSERT(!id.empty());
        UNIT_ASSERT_VALUES_EQUAL(first.children.back().referenceId.value(), id);
        UNIT_ASSERT_VALUES_EQUAL(stages.children.back().referenceId.value(), id);
        const auto next = NYqlAstTrace::BuildExprTree(*read);
        UNIT_ASSERT_VALUES_EQUAL(next.id, id);
        UNIT_ASSERT(!next.referenceId);
        UNIT_ASSERT(next.color == optimizer_trace::OperatorColor::Teal);
    }
}

} // namespace NKikimr::NKqp
