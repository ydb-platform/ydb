#include <yql/essentials/providers/common/provider/yql_provider_names.h>
#include <yql/essentials/providers/result/provider/yql_result_provider.h>
#include <yql/essentials/ast/yql_ast_annotation.h>
#include <yql/essentials/ast/yql_expr.h>
#include <yql/essentials/core/type_ann/type_ann_core.h>
#include <yql/essentials/core/type_ann/type_ann_expr.h>
#include <yql/essentials/core/yql_graph_transformer.h>
#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/core/common_opt/yql_co_ifpresent.h>
#include <yql/essentials/core/yql_expr_constraint_streaming.h>
#include <yql/essentials/core/services/yql_transform_pipeline.h>
#include <yql/essentials/core/peephole_opt/yql_opt_peephole_physical.h>
#include <yql/essentials/minikql/mkql_function_registry.h>
#include <yql/essentials/minikql/invoke_builtins/mkql_builtins.h>
#include <yql/essentials/public/langver/yql_langver.h>

#include <library/cpp/iterator/zip.h>
#include <library/cpp/testing/unittest/registar.h>
#include <util/string/cast.h>
#include <util/string/builder.h>
#include <util/string/printf.h>

#include <array>

namespace NYql {

Y_UNIT_TEST_SUITE(TYqlExprConstraints) {

void EnableFixedPartitionsByKeysAndLMapBehavior(TTypeAnnotationContext& types) {
    types.FixedPartitionsByKeysAndLMapBehavior = true;
}

struct TParseAndAnnotateSettings {
    void (*ConfigureTypes)(TTypeAnnotationContext&) = nullptr;
    bool EnableMatchRecognize = false;
    bool EnableOptimization = false;
    bool EnablePeephole = false;
    bool WithFinalStageRules = false;
    bool EnableKeepWorld = false;
    TLangVersion LangVer = MinLangVersion;
    TStringBuf ExpectedError;
    TStringBuf OptimizerFlag;
};

TExprNode::TPtr ParseAndAnnotate(const TStringBuf program, TExprContext& exprCtx, const TParseAndAnnotateSettings& settings = {}) {
    TAstParseResult astRes = ParseAst(program);
    UNIT_ASSERT_C(astRes.IsOk(), astRes.Issues.ToString());
    TExprNode::TPtr exprRoot;
    UNIT_ASSERT_C(CompileExpr(*astRes.Root, exprRoot, exprCtx, nullptr, nullptr), exprCtx.IssueManager.GetIssues().ToString());

    auto functionRegistry = NKikimr::NMiniKQL::CreateFunctionRegistry(NKikimr::NMiniKQL::CreateBuiltinRegistry());
    auto typeAnnotationContext = MakeIntrusive<TTypeAnnotationContext>();
    typeAnnotationContext->RandomProvider = CreateDeterministicRandomProvider(1);
    typeAnnotationContext->MatchRecognize = settings.EnableMatchRecognize;
    if (settings.ConfigureTypes) {
        settings.ConfigureTypes(*typeAnnotationContext);
    }
    if (settings.OptimizerFlag) {
        typeAnnotationContext->OptimizerFlags.insert(to_lower(TString(settings.OptimizerFlag)));
    }
    typeAnnotationContext->LangVer = settings.LangVer;
    if (settings.EnableKeepWorld) {
        typeAnnotationContext->OptimizerFlags.insert("keepworld");
    }

    auto writerFactory = []() { return CreateYsonResultWriter(NYson::EYsonFormat::Binary); };
    auto resultProviderConfig = MakeIntrusive<TResultProviderConfig>(*typeAnnotationContext,
                                                                     *functionRegistry, IDataProvider::EResultFormat::Yson, ToString((ui32)NYson::EYsonFormat::Binary), writerFactory);
    resultProviderConfig->SupportsResultPosition = true;
    auto resultProvider = CreateResultProvider(resultProviderConfig);
    typeAnnotationContext->AddDataSink(ResultProviderName, resultProvider);

    auto pipeline = TTransformationPipeline(typeAnnotationContext);
    pipeline
        .AddServiceTransformers()
        .AddPreTypeAnnotation()
        .AddExpressionEvaluation(*functionRegistry)
        .AddIOAnnotation()
        .AddTypeAnnotation()
        .AddPostTypeAnnotation();
    if (settings.EnableOptimization) {
        pipeline.AddCommonOptimization();
    }
    if (settings.EnablePeephole) {
        pipeline.Add(CreateFunctorTransformer([typeAnnotationContext, withFinalStageRules = settings.WithFinalStageRules](TExprNode::TPtr input, TExprNode::TPtr& output, TExprContext& ctx) {
                         bool hasNonDeterministicFunctions = false;
                         // The final stage deliberately removes AssumeUnique and AssumeDistinct.
                         return PeepHoleOptimizeNode(input, output, ctx, *typeAnnotationContext, /*typeAnnotator=*/nullptr,
                                                     hasNonDeterministicFunctions, {.WithFinalStageRules = withFinalStageRules});
                     }), "Peephole");
    }
    auto transformer = pipeline.Build();

    const auto status = SyncTransform(*transformer, exprRoot, exprCtx);

    if (settings.ExpectedError) {
        const auto issuesStr = exprCtx.IssueManager.GetIssues().ToString();
        UNIT_ASSERT_VALUES_EQUAL_C(status, IGraphTransformer::TStatus::Error, issuesStr);
        UNIT_ASSERT_STRING_CONTAINS(issuesStr, settings.ExpectedError);
    } else {
        UNIT_ASSERT_VALUES_EQUAL_C(status, IGraphTransformer::TStatus::Ok, exprCtx.IssueManager.GetIssues().ToString());
    }

    return exprRoot;
}

template <class TConstraint>
void CheckConstraint(const TExprNode& nodeToCheck, const TStringBuf constrStr) {
    UNIT_ASSERT(nodeToCheck.GetState() == TExprNode::EState::ConstrComplete);
    const auto constr = nodeToCheck.GetConstraint<TConstraint>();
    if (constrStr.empty()) {
        UNIT_ASSERT_C(!constr, "Unexpected constraint " << constr->GetName() << " for " << nodeToCheck.Content());
    } else {
        UNIT_ASSERT_C(constr, "Missing constraint " << constrStr << " for " << nodeToCheck.Content());
        UNIT_ASSERT_C(constr->IsApplicableToType(*nodeToCheck.GetTypeAnn()), "Constraint " << constr->GetName() << " is not applicable to " << nodeToCheck.Content());
        UNIT_ASSERT_VALUES_EQUAL(ToString(*constr), constrStr);
    }
}

template <class TConstraint>
void CheckConstraint(const TExprNode::TPtr& exprRoot, const TStringBuf nodeName, const TStringBuf constrStr) {
    TExprNode* nodeToCheck = nullptr;
    VisitExpr(exprRoot, [nodeName, &nodeToCheck](const TExprNode::TPtr& node) {
        if (node->IsCallable(nodeName)) {
            nodeToCheck = node.Get();
        }
        return !nodeToCheck;
    });
    UNIT_ASSERT_C(nodeToCheck, "Node " << nodeName << " not found, ast:\n"
                                       << exprRoot->Dump());
    CheckConstraint<TConstraint>(*nodeToCheck, constrStr);
}

template <class TConstraint>
void CheckConstraints(const TExprNode::TPtr& exprRoot, const TStringBuf nodeName, std::initializer_list<TStringBuf> constrStrs) {
    TVector<TExprNode*> nodesToCheck;
    VisitExpr(exprRoot, [nodeName, &nodesToCheck](const TExprNode::TPtr& node) {
        if (node->IsCallable(nodeName)) {
            nodesToCheck.push_back(node.Get());
        }
        return true;
    });
    UNIT_ASSERT_VALUES_EQUAL_C(nodesToCheck.size(), constrStrs.size(), "Node " << nodeName << " count mismatch, ast:\n"
                                                                               << exprRoot->Dump());
    for (const auto [nodeToCheck, constrStr] : Zip(nodesToCheck, constrStrs)) {
        CheckConstraint<TConstraint>(*nodeToCheck, constrStr);
    }
}

Y_UNIT_TEST(Sort) {
    const auto s = R"((
            (let res (DataSink 'result))
            (let list (AsList
                (AsStruct '('key (String '4)) '('subkey (String 'c)) '('value (String 'v)))
                (AsStruct '('key (String '1)) '('subkey (String 'd)) '('value (String 'v)))
                (AsStruct '('key (String '3)) '('subkey (String 'b)) '('value (String 'v)))
            ))
            (let sorted (Sort list (Bool 'True) (lambda '(item) (Member item 'key))))
            (let world (Write! world res (Key) sorted '()))
            (let world (Commit! world res))
            (return world)
        ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TSortedConstraintNode>(exprRoot, "Sort", "Sorted(key[asc])");
}

Y_UNIT_TEST(SortByStablePickle) {
    const auto s = R"((
            (let res (DataSink 'result))
            (let list (AsList
                (AsStruct '('key (String '4)) '('subkey (String 'c)) '('value (String 'v)))
                (AsStruct '('key (String '1)) '('subkey (String 'd)) '('value (String 'v)))
                (AsStruct '('key (String '3)) '('subkey (String 'b)) '('value (String 'v)))
            ))
            (let sorted (Sort list '((Bool 'False) (Bool 'True)) (lambda '(item) '((Member item 'key) (StablePickle (Member item 'subkey))))))
            (let world (Write! world res (Key) sorted '()))
            (let world (Commit! world res))
            (return world)
        ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TSortedConstraintNode>(exprRoot, "Sort", "");
}

Y_UNIT_TEST(SortByTranspentIfPresent) {
    const auto s = R"((
            (let res (DataSink 'result))
            (let list (AsList
                (Just (AsStruct '('key (String '4)) '('subkey (String 'c)) '('value (String 'v))))
                (Just (AsStruct '('key (String '1)) '('subkey (String 'd)) '('value (String 'v))))
                (Just (AsStruct '('key (String '3)) '('subkey (String 'b)) '('value (String 'v))))
            ))
            (let sorted (Sort list (Bool 'True) (lambda '(row) (FlatMap row (lambda '(item) (Just (Member item 'key)))))))
            (let map (OrderedFlatMap sorted (lambda '(item) item)))
            (let world (Write! world res (Key) map '()))
            (let world (Commit! world res))
            (return world)
        ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TSortedConstraintNode>(exprRoot, "OrderedFlatMap", "Sorted(key[asc])");
}

Y_UNIT_TEST(SortByDuplicateColumn) {
    const auto s = R"((
            (let res (DataSink 'result))
            (let list (AsList
                (AsStruct '('key (String '4)) '('subkey (String 'c)) '('value (String 'v)))
                (AsStruct '('key (String '1)) '('subkey (String 'd)) '('value (String 'v)))
                (AsStruct '('key (String '3)) '('subkey (String 'b)) '('value (String 'v)))
            ))
            (let sorted (Sort list '((Bool 'True) (Bool 'False) (Bool 'True)) (lambda '(item) '((Member item 'key) (Member item 'key) (Member item 'subkey)))))
            (let world (Write! world res (Key) sorted '()))
            (let world (Commit! world res))
            (return world)
        ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TSortedConstraintNode>(exprRoot, "Sort", "Sorted(key[asc];subkey[asc])");
}

Y_UNIT_TEST(SortByFullRow) {
    const auto s = R"((
            (let res (DataSink 'result))
            (let list (AsList (Utf8 's) (Utf8 'o) (Utf8 'r) (Utf8 't)))
            (let sorted (Sort list (Bool 'True) (lambda '(item) item)))
            (let map (OrderedMap sorted (lambda '(item) (AsStruct '('key item)))))
            (let world (Write! world res (Key) map '()))
            (let world (Commit! world res))
            (return world)
        ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TSortedConstraintNode>(exprRoot, "Sort", "Sorted(/[asc])");
    CheckConstraint<TSortedConstraintNode>(exprRoot, "OrderedMap", "Sorted(key[asc])");
}

Y_UNIT_TEST(SortByTuple) {
    const auto s = R"((
            (let res (DataSink 'result))
            (let list (AsList
                (AsStruct '('key (String '4)) '('subkey (String 'c)) '('value (String 'v)))
                (AsStruct '('key (String '1)) '('subkey (String 'd)) '('value (String 'v)))
                (AsStruct '('key (String '3)) '('subkey (String 'b)) '('value (String 'v)))
            ))
            (let sorted (Sort list (Bool 'False) (lambda '(item) '((Member item 'key) (Member item 'subkey)))))
            (let world (Write! world res (Key) sorted '()))
            (let world (Commit! world res))
            (return world)
        ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TSortedConstraintNode>(exprRoot, "Sort", "Sorted(key[desc];subkey[desc])");
}

Y_UNIT_TEST(SortByTupleElements) {
    const auto s = R"((
            (let res (DataSink 'result))
            (let list (AsList
                (AsStruct '('key (String '4)) '('subkey (String 'c)) '('value '((String 'x) (String 'a) (String 'u))))
                (AsStruct '('key (String '1)) '('subkey (String 'd)) '('value '((String 'y) (String 'b) (String 'v))))
                (AsStruct '('key (String '3)) '('subkey (String 'b)) '('value '((String 'z) (String 'c) (String 'w))))
            ))
            (let sorted (Sort list '((Not (Bool 'False)) (Bool 'False) (Not (Bool 'True))) (lambda '(item) '((Nth (Member item 'value) '2) (Member item 'key) (Nth (Member item 'value) '0)))))
            (let map (OrderedMap sorted (lambda '(item) (AsStruct '('tuple '((Nth (Member item 'value) '1) (Nth (Member item 'value) '2) (Nth (Member item 'value) '0) (Member item 'subkey) (Member item 'key)))))))
            (let world (Write! world res (Key) map '()))
            (let world (Commit! world res))
            (return world)
        ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TSortedConstraintNode>(exprRoot, "Sort", "Sorted(value/2[asc];key[desc];value/0[desc])");
    CheckConstraint<TSortedConstraintNode>(exprRoot, "OrderedMap", "Sorted(tuple/1[asc];tuple/4[desc];tuple/2[desc])");
}

Y_UNIT_TEST(SortByAllTupleElementsInRightOrder) {
    const auto s = R"((
            (let res (DataSink 'result))
            (let list (AsList
                (AsStruct '('key (String '4)) '('subkey (String 'c)) '('value '((String 'x) (String 'a) (String 'u))))
                (AsStruct '('key (String '1)) '('subkey (String 'd)) '('value '((String 'y) (String 'b) (String 'v))))
                (AsStruct '('key (String '3)) '('subkey (String 'b)) '('value '((String 'z) (String 'c) (String 'w))))
            ))
            (let sorted (Sort list (Bool 'False) (lambda '(item) '((Nth (Member item 'value) '0) (Nth (Member item 'value) '1) (Nth (Member item 'value) '2)))))
            (let map (OrderedMap sorted (lambda '(item) (AsStruct '('tuple (Member item 'value))))))
            (let world (Write! world res (Key) map '()))
            (let world (Commit! world res))
            (return world)
        ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TSortedConstraintNode>(exprRoot, "Sort", "Sorted(value[desc])");
    CheckConstraint<TSortedConstraintNode>(exprRoot, "OrderedMap", "Sorted(tuple[desc])");
}

Y_UNIT_TEST(SortByAllTupleElementsInWrongOrder) {
    const auto s = R"((
            (let res (DataSink 'result))
            (let list (AsList
                (AsStruct '('key (String '4)) '('subkey (String 'c)) '('value '((String 'x) (String 'a) (String 'u))))
                (AsStruct '('key (String '1)) '('subkey (String 'd)) '('value '((String 'y) (String 'b) (String 'v))))
                (AsStruct '('key (String '3)) '('subkey (String 'b)) '('value '((String 'z) (String 'c) (String 'w))))
            ))
            (let sorted (Sort list (Bool 'True) (lambda '(item) '((Nth (Member item 'value) '1) (Nth (Member item 'value) '0) (Nth (Member item 'value) '2)))))
            (let map (OrderedMap sorted (lambda '(item) (AsStruct '('tuple (Member item 'value))))))
            (let world (Write! world res (Key) map '()))
            (let world (Commit! world res))
            (return world)
        ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TSortedConstraintNode>(exprRoot, "Sort", "Sorted(value/1[asc];value/0[asc];value/2[asc])");
    CheckConstraint<TSortedConstraintNode>(exprRoot, "OrderedMap", "Sorted(tuple/1[asc];tuple/0[asc];tuple/2[asc])");
}

Y_UNIT_TEST(SortByTupleWithSingleElementAndCopyOfElement) {
    const auto s = R"((
            (let res (DataSink 'result))
            (let list (AsList
                (AsStruct '('key (String '4)) '('subkey (String 'c)) '('value '((String 'x))))
                (AsStruct '('key (String '1)) '('subkey (String 'd)) '('value '((String 'y))))
                (AsStruct '('key (String '3)) '('subkey (String 'b)) '('value '((String 'z))))
            ))
            (let sorted (Sort list (Bool 'False) (lambda '(item) '((Nth (Member item 'value) '0)))))
            (let map (OrderedMap sorted (lambda '(item) (AsStruct '('tuple (Member item 'value)) '('element (Nth (Member item 'value) '0))))))
            (let world (Write! world res (Key) map '()))
            (let world (Commit! world res))
            (return world)
        ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TSortedConstraintNode>(exprRoot, "OrderedMap", "Sorted(element,tuple[desc])");
}

Y_UNIT_TEST(SortByFullTupleOnTop) {
    const auto s = R"((
            (let res (DataSink 'result))
            (let list (AsList
                '((String 'x) (String 'a) (String 'u))
                '((String 'y) (String 'b) (String 'v))
                '((String 'z) (String 'c) (String 'w))
            ))
            (let sorted (Sort list (Bool 'False) (lambda '(item) item)))
            (let map (OrderedMap sorted (lambda '(item) (AsStruct '('one (Nth item '0)) '('two (Nth item '1)) '('three (Nth item '2))))))
            (let world (Write! world res (Key) map '()))
            (let world (Commit! world res))
            (return world)
        ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TSortedConstraintNode>(exprRoot, "Sort", "Sorted(0[desc];1[desc];2[desc])");
    CheckConstraint<TSortedConstraintNode>(exprRoot, "OrderedMap", "Sorted(one[desc];two[desc];three[desc])");
}

Y_UNIT_TEST(SortByColumnAndExpr) {
    const auto s = R"((
            (let res (DataSink 'result))
            (let list (AsList
                (AsStruct '('key (String '4)) '('subkey (String 'c)) '('value (String 'v)))
                (AsStruct '('key (String '1)) '('subkey (String 'd)) '('value (String 'v)))
                (AsStruct '('key (String '3)) '('subkey (String 'b)) '('value (String 'v)))
            ))
            (let sorted (Sort list '((Bool 'True) (Bool 'False) (Bool 'True)) (lambda '(item) '((Member item 'key) (SafeCast (Member item 'value) (DataType 'Utf8)) (Member item 'subkey)))))
            (let world (Write! world res (Key) sorted '()))
            (let world (Commit! world res))
            (return world)
        ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TSortedConstraintNode>(exprRoot, "Sort", "");
}

Y_UNIT_TEST(SortDesc) {
    const auto s = R"((
            (let res (DataSink 'result))
            (let list (AsList
                (AsStruct '('key (String '4)) '('subkey (String 'c)) '('value (String 'v)))
                (AsStruct '('key (String '1)) '('subkey (String 'd)) '('value (String 'v)))
                (AsStruct '('key (String '3)) '('subkey (String 'b)) '('value (String 'v)))
            ))
            (let sorted (Sort list '((Bool 'True) (Bool 'False)) (lambda '(item) '((Member item 'key) (Member item 'subkey)))))
            (let world (Write! world res (Key) sorted '()))
            (let world (Commit! world res))
            (return world)
        ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TSortedConstraintNode>(exprRoot, "Sort", "Sorted(key[asc];subkey[desc])");
}

Y_UNIT_TEST(StreamingConstraintFailsOnSort) {
    const TStringBuf s = R"((
            (let res (DataSink 'result))
            (let list (AsList
                (AsStruct '('key (String '4)) '('subkey (String 'c)) '('value (String 'v)))
                (AsStruct '('key (String '1)) '('subkey (String 'd)) '('value (String 'v)))
                (AsStruct '('key (String '3)) '('subkey (String 'b)) '('value (String 'v)))
            ))
            (let streamingList (AssumeConstraints list '"{\"Streaming\" = [\"key\"]}"))
            (let sorted (Sort streamingList (Bool 'True) (lambda '(item) (Member item 'key))))
            (let world (Write! world res (Key) sorted '()))
            (let world (Commit! world res))
            (return world)
        ))";

    TExprContext exprCtx;
    ParseAndAnnotate(s, exprCtx, {.ExpectedError = "Sorting of streaming input is not supported"});
}

Y_UNIT_TEST(SortedOverWideMap) {
    const auto s = R"((
            (let res (DataSink 'result))
            (let list (AsList
                (AsStruct '('key (String '4)) '('subkey (String 'c)) '('value (String 'v)))
                (AsStruct '('key (String '1)) '('subkey (String 'd)) '('value (String 'v)))
                (AsStruct '('key (String '3)) '('subkey (String 'b)) '('value (String 'v)))
            ))
            (let sorted (ToFlow (Sort list '((Bool 'True) (Bool 'False)) (lambda '(item) '((Member item 'key) (Member item 'subkey))))))
            (let expand (ExpandMap sorted (lambda '(item) (Member item 'key) (Member item 'subkey) (Member item 'value))))
            (let wide (WideMap expand (lambda '(a b c) c b a)))
            (let narrow (NarrowMap wide (lambda '(x y z) (AsStruct '('x x) '('y y) '('z z)))))
            (let world (Write! world res (Key) (Collect narrow) '()))
            (let world (Commit! world res))
            (return world)
        ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TSortedConstraintNode>(exprRoot, "Collect", "Sorted(z[asc];y[desc])");
}

Y_UNIT_TEST(SortedOverWideTopSort) {
    const auto s = R"((
            (let res (DataSink 'result))
            (let list (AsList
                (AsStruct '('key (String '4)) '('subkey (String 'c)) '('value (String 'v)))
                (AsStruct '('key (String '1)) '('subkey (String 'd)) '('value (String 'v)))
                (AsStruct '('key (String '3)) '('subkey (String 'b)) '('value (String 'v)))
            ))
            (let flow (ToFlow list))
            (let expand (ExpandMap flow (lambda '(item) (Member item 'key) (Member item 'subkey) (Member item 'value))))
            (let wide (WideTopSort expand (Uint64 '2) '('('2 (Bool 'False)) '('0 (Bool 'True)))))
            (let narrow (NarrowMap wide (lambda '(x y z) (AsStruct '('x x) '('y y) '('z z)))))
            (let world (Write! world res (Key) (Collect narrow) '()))
            (let world (Commit! world res))
            (return world)
        ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TSortedConstraintNode>(exprRoot, "Collect", "Sorted(z[desc];x[asc])");
}

Y_UNIT_TEST(SortedTupleKeyOverNarrowMap) {
    const auto s = R"((
        (let res (DataSink 'result))
        (let list (AsList (String 'b) (String 'a)))
        (let wide (ExpandMap (ToFlow list) (lambda '(item) '(item item))))
        (let sorted (WideSort wide '('('0 (Bool 'False)))))
        (let narrow (NarrowMap sorted (lambda '(key) (AsStruct '('key key)))))
        (return (Commit! (Write! world res (Key) (Collect narrow) '()) res))
    ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TSortedConstraintNode>(exprRoot, "NarrowMap", "Sorted(key[desc])");
}

Y_UNIT_TEST(Chain1MapRebuildsOneRow) {
    const TStringBuf rebuilt = "(AsStruct '('k (Member row 'k)) '('v (Int32 '0)))";
    for (const bool rebuildInit : {false, true}) {
        const TString query = TStringBuilder() << R"((
            (let res (DataSink 'result))
            (let rows (AsList (AsStruct '('k (Int32 '2)) '('v (Int32 '3))) (AsStruct '('k (Int32 '1)) '('v (Int32 '4)))))
            (let sorted (Sort rows (Bool 'True) (lambda '(row) (Member row 'k))))
            (let chain (Chain1Map sorted
                (lambda '(row) )" << (rebuildInit ? rebuilt : "row")
                                               << R"()
                (lambda '(row prev) )" << (rebuildInit ? "row" : rebuilt)
                                               << R"()))
            (return (Commit! (Write! world res (Key) chain '()) res))
        ))";
        TExprContext ctx;
        const auto root = ParseAndAnnotate(query, ctx);
        CheckConstraint<TSortedConstraintNode>(root, "Chain1Map", "Sorted(k[asc])");
    }
}

Y_UNIT_TEST(Chain1MapRebuildsNestedKey) {
    const auto query = R"((
        (let res (DataSink 'result))
        (let rows (AsList (AsStruct '('k '((Int32 '2) (Int32 '3)))) (AsStruct '('k '((Int32 '1) (Int32 '4))))))
        (let sorted (Sort rows (Bool 'True) (lambda '(row) (Nth (Member row 'k) '0))))
        (let chain (Chain1Map sorted (lambda '(row) row)
            (lambda '(row prev) (AsStruct '('k '((Nth (Member row 'k) '0) (Int32 '0)))))))
        (return (Commit! (Write! world res (Key) chain '()) res))
    ))";
    TExprContext ctx;
    const auto root = ParseAndAnnotate(query, ctx);
    CheckConstraint<TSortedConstraintNode>(root, "Chain1Map", "Sorted(k/0[asc])");
}

Y_UNIT_TEST(SortedTupleKeyOverWideChain1Map) {
    const auto s = R"((
        (let res (DataSink 'result))
        (let list (AsList (String 'b) (String 'a)))
        (let wide (ExpandMap (ToFlow list) (lambda '(item) '(item item))))
        (let sorted (WideSort wide '('('0 (Bool 'False)))))
        (let chain (WideChain1Map sorted (lambda '(key) key) (lambda '(key prev) key)))
        (let narrow (NarrowMap chain (lambda '(key) key)))
        (return (Commit! (Write! world res (Key) (Collect narrow) '()) res))
    ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TSortedConstraintNode>(exprRoot, "WideSort", "Sorted(0[desc])");
    CheckConstraint<TSortedConstraintNode>(exprRoot, "WideChain1Map", "Sorted(0[desc])");
}

Y_UNIT_TEST(WideChain1MapDropsUnusedStateAndKeepsSort) {
    for (const auto projection : {
             "(NarrowMap chain (lambda '(unused k) (AsStruct '('a k) '('b k))))",
             "(NarrowMap (Take (WideMap chain (lambda '(unused k) k)) (Uint64 '1)) (lambda '(k) (AsStruct '('a k) '('b k))))",
         }) {
        const TString s = TStringBuilder() << R"((
        (let res (DataSink 'result))
        (let wide (ExpandMap (ToFlow (AsList (Int32 '1) (Int32 '2))) (lambda '(k) k)))
        (let sorted (WideSort wide '('('0 (Bool 'False)))))
        (let chain (WideChain1Map sorted (lambda '(k) k k) (lambda '(k prev key) prev k)))
        (let result )" << projection << R"()
        (return (Commit! (Write! world res (Key) (Collect result) '()) res))
    ))";

        TExprContext ctx;
        const auto root = ParseAndAnnotate(s, ctx, {.EnablePeephole = true, .WithFinalStageRules = true});
        CheckConstraint<TSortedConstraintNode>(root, "WideChain1Map", "Sorted(0[desc])");
        CheckConstraint<TSortedConstraintNode>(root, "NarrowMap", "Sorted(a,b[desc])");
        CheckConstraint<TSortedConstraintNode>(root, "Collect", "Sorted(a,b[desc])");
    }
}

Y_UNIT_TEST(WideChain1MapKeyEncodings) {
    for (const bool sameEncoding : {false, true}) {
        // ToString(1) and ToBytes(49) both produce the string "1".
        const TString query = TStringBuilder() << R"((
            (let res (DataSink 'result))
            (let rows (AsList (AsStruct '('k (Uint8 '1))) (AsStruct '('k (Uint8 '49)))))
            (let rows (AssumeDistinct (AssumeUnique rows '('k)) '('k)))
            (let wide (ExpandMap (ToFlow rows) (lambda '(row) (Member row 'k))))
            (let chain (WideChain1Map wide (lambda '(a) (ToString a))
                (lambda '(a prev) ()" << (sameEncoding ? "ToString" : "ToBytes")
                                               << R"( a))))
            (let result (NarrowMap chain (lambda '(key) (AsStruct '('key key)))))
            (return (Commit! (Write! world res (Key) (Collect result) '()) res))
        ))";
        TExprContext ctx;
        const auto root = ParseAndAnnotate(query, ctx);
        CheckConstraint<TUniqueConstraintNode>(root, "Collect", sameEncoding ? "Unique((key))" : "");
        CheckConstraint<TDistinctConstraintNode>(root, "Collect", sameEncoding ? "Distinct((key))" : "");
    }
}

Y_UNIT_TEST(Chain1MapNestedKeyEncodings) {
    const auto query = R"((
        (let res (DataSink 'result))
        (let rows (AsList (AsStruct '('k (Uint8 '1))) (AsStruct '('k (Uint8 '49)))))
        (let rows (AssumeDistinct (AssumeUnique rows '('k)) '('k)))
        (let chain (Chain1Map rows
            (lambda '(row) (AsStruct '('keys '((Member row 'k) (ToString (Member row 'k))))))
            (lambda '(row prev) (AsStruct '('keys '((Member row 'k) (ToBytes (Member row 'k))))))))
        (return (Commit! (Write! world res (Key) chain '()) res))
    ))";
    TExprContext ctx;
    const auto root = ParseAndAnnotate(query, ctx);
    CheckConstraint<TUniqueConstraintNode>(root, "Chain1Map", "Unique((keys/0))");
    CheckConstraint<TDistinctConstraintNode>(root, "Chain1Map", "Distinct((keys/0))");
}

Y_UNIT_TEST(WideTupleKeyConstraints) {
    for (const auto input : {
             "wide",
             "(WideChain1Map wide (lambda '(k) k) (lambda '(k prev) k))",
             "(WideChain1Map wide (lambda '(k) '((Nth k '0) (Nth k '1))) (lambda '(k prev) k))",
             "(WideChain1Map wide (lambda '(k) k) (lambda '(k prev) '((Nth k '0) (Nth k '1))))",
         }) {
        const TString query = TStringBuilder() << R"((
            (let res (DataSink 'result))
            (let rows (AsList (AsStruct '('k '((Int32 '1) (Int32 '2)))) (AsStruct '('k '((Int32 '3) (Int32 '4))))))
            (let rows (AssumeChopped (AssumeDistinct (AssumeUnique rows '('k)) '('k)) '('k)))
            (let wide (ExpandMap (ToFlow rows) (lambda '(row) (Member row 'k))))
            (let result (NarrowMap )" << input << R"( (lambda '(k) (AsStruct '('key k)))))
            (return (Commit! (Write! world res (Key) (Collect result) '()) res))
        ))";
        TExprContext ctx;
        const auto root = ParseAndAnnotate(query, ctx);
        CheckConstraint<TUniqueConstraintNode>(root, "Collect", "Unique((key))");
        CheckConstraint<TDistinctConstraintNode>(root, "Collect", "Distinct((key))");
        CheckConstraint<TChoppedConstraintNode>(root, "Collect", "Chopped((key))");
    }
}

Y_UNIT_TEST(WideCondense1SwitchKey) {
    for (const auto comparison : {"(AggrNotEquals k b)", "(AggrNotEquals (StablePickle k) (StablePickle b))", "(AggrNotEquals '(k) '(b))", "(AggrNotEquals '((StablePickle k)) '((StablePickle b)))"}) {
        for (const TStringBuf update : {"b", "k", "(Int32 '0)", "other"}) {
            // Only changes to b can split the run. The unrelated slot may change freely.
            const TString query = TStringBuilder() << R"((
                (let res (DataSink 'result))
                (let rows (AsList (Int32 '1) (Int32 '1) (Int32 '1)))
                (let wide (ExpandMap (ToFlow rows) (lambda '(k) k)))
                (let sorted (WideSort wide '('('0 (Bool 'True)))))
                (let groups (WideCondense1 sorted (lambda '(k) k k (Int32 '0))
                    (lambda '(k a b other) )" << comparison
                                                   << R"()
                    (lambda '(k a b other) a )" << update
                                                   << R"( (Int32 '2))))
                (let result (NarrowMap groups (lambda '(a b other) (AsStruct '('key a)))))
                (return (Commit! (Write! world res (Key) (Collect result) '()) res))
            ))";
            TExprContext ctx;
            const auto root = ParseAndAnnotate(query, ctx);
            const bool grouped = update == "b" || update == "k";
            CheckConstraint<TUniqueConstraintNode>(root, "Collect", grouped ? "Unique((key))" : "");
            CheckConstraint<TDistinctConstraintNode>(root, "Collect", grouped ? "Distinct((key))" : "");
        }
    }
}

Y_UNIT_TEST(WideChain1MapMixingPreviousAndCurrentTupleKeys) {
    const auto s = R"((
        (let res (DataSink 'result))
        (let list (AsList '((Int32 '1) (Int32 '9)) '((Int32 '2) (Int32 '0))))
        (let wide (ExpandMap (ToFlow list) (lambda '(key) key)))
        (let sorted (WideSort wide '('('0 (Bool 'True)))))
        (let chain (WideChain1Map sorted
            (lambda '(key) (Nth key '0) (Nth key '1))
            (lambda '(key prev0 prev1) prev0 (Nth key '1))))
        (let narrow (NarrowMap chain (lambda '(a b) '(a b))))
        (return (Commit! (Write! world res (Key) (Collect narrow) '()) res))
    ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TSortedConstraintNode>(exprRoot, "WideSort", "Sorted(0[asc])");
    CheckConstraint<TSortedConstraintNode>(exprRoot, "WideChain1Map", "");
}

Y_UNIT_TEST(WideChain1MapOnlyCurrentKeyRemainsUniqueAndDistinct) {
    const auto s = R"((
        (let res (DataSink 'result))
        (let rows (AsList (AsStruct '('k (Int32 '1))) (AsStruct '('k (Int32 '2)))))
        (let rows (AssumeDistinct (AssumeUnique rows '('k)) '('k)))
        (let wide (ExpandMap (ToFlow rows) (lambda '(row) (Member row 'k))))
        (let chain (WideChain1Map wide
            (lambda '(key) key key)
            (lambda '(key prevKey prevFirst) key prevFirst)))
        (let result (NarrowMap chain (lambda '(key first) (AsStruct '('key key) '('first first)))))
        (return (Commit! (Write! world res (Key) (Collect result) '()) res))
    ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "Collect", "Unique((key))");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "Collect", "Distinct((key))");
}

Y_UNIT_TEST(WideChain1MapDoesNotInferEqualityOfProjectedColumns) {
    const auto s = R"((
        (let res (DataSink 'result))
        (let rows (AsList (AsStruct '('k (Int32 '1))) (AsStruct '('k (Int32 '2)))))
        (let rows (AssumeDistinct (AssumeUnique rows '('k)) '('k)))
        (let wide (ExpandMap (ToFlow rows) (lambda '(row) (Member row 'k) (Member row 'k))))
        (let chain (WideChain1Map wide (lambda '(a b) a) (lambda '(a b prev) b)))
        (let result (NarrowMap chain (lambda '(key) (AsStruct '('key key)))))
        (return (Commit! (Write! world res (Key) (Collect result) '()) res))
    ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "ExpandMap", "Unique(({0,1}))");
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "Collect", "");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "Collect", "");
}

Y_UNIT_TEST(WideChain1MapDoesNotTraceCopiesThroughWideMap) {
    const auto s = R"((
        (let res (DataSink 'result))
        (let rows (AsList (Int32 '2) (Int32 '1)))
        (let sorted (Sort rows (Bool 'True) (lambda '(k) k)))
        (let copies (ExpandMap (ToFlow sorted) (lambda '(k) k k)))
        (let swapped (WideMap copies (lambda '(a b) b a)))
        (let chain (WideChain1Map swapped (lambda '(a b) a) (lambda '(a b prev) b)))
        (let result (NarrowMap chain (lambda '(key) (AsStruct '('key key)))))
        (return (Commit! (Write! world res (Key) (Collect result) '()) res))
    ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TSortedConstraintNode>(exprRoot, "WideMap", "Sorted(0,1[asc])");
    CheckConstraint<TSortedConstraintNode>(exprRoot, "Collect", "");
}

Y_UNIT_TEST(WideChain1MapPreviousColumnSplitsChoppedGroup) {
    const auto s = R"((
        (let res (DataSink 'result))
        (let rows (AsList
            (AsStruct '('a (Int32 '1)) '('b (Int32 '9)))
            (AsStruct '('a (Int32 '2)) '('b (Int32 '0)))
            (AsStruct '('a (Int32 '3)) '('b (Int32 '9)))))
        (let rows (AssumeChopped rows '('a) '('b)))
        (let wide (ExpandMap (ToFlow rows) (lambda '(row) (Member row 'a) (Member row 'b))))
        (let chain (WideChain1Map wide (lambda '(a b) a b) (lambda '(a b prevA prevB) prevA b)))
        (let result (NarrowMap chain (lambda '(a b) '(a b))))
        (return (Commit! (Write! world res (Key) (Collect result) '()) res))
    ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TChoppedConstraintNode>(exprRoot, "WideChain1Map", "");
}

Y_UNIT_TEST(WideChain1MapSwappingColumnsDuplicatesCompositeKey) {
    const auto s = R"((
        (let res (DataSink 'result))
        (let rows (AsList
            (AsStruct '('a (Int32 '1)) '('b (Int32 '2)))
            (AsStruct '('a (Int32 '2)) '('b (Int32 '1)))))
        (let rows (AssumeDistinct (AssumeUnique rows '('a 'b)) '('a 'b)))
        (let wide (ExpandMap (ToFlow rows) (lambda '(row) (Member row 'a) (Member row 'b))))
        (let chain (WideChain1Map wide (lambda '(a b) a b) (lambda '(a b prevA prevB) b a)))
        (let result (NarrowMap chain (lambda '(a b) '(a b))))
        (return (Commit! (Write! world res (Key) (Collect result) '()) res))
    ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "WideChain1Map", "");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "WideChain1Map", "");
}

Y_UNIT_TEST(SortedOverOrderedMultiMap) {
    const auto s = R"((
            (let res (DataSink 'result))
            (let list (AsList
                (AsStruct '('key (String '4)) '('subkey (String 'c)) '('value (String 'u)))
                (AsStruct '('key (String '1)) '('subkey (String 'd)) '('value (String 'v)))
                (AsStruct '('key (String '3)) '('subkey (String 'b)) '('value (String 'w)))
            ))
            (let sorted (Sort list (Bool 'True) (lambda '(item) '((Member item 'key) (Member item 'value)))))
            (let map (OrderedMultiMap sorted (lambda '(row)
                (AsStruct '('x (Member row 'key)) '('y (Member row 'subkey)) '('z (Member row 'value)))
                (AsStruct '('x (Member row 'key)) '('y (String 'subkey_stub)) '('z (Member row 'value)))
            )))
            (let world (Write! world res (Key) map '()))
            (let world (Commit! world res))
            (return world)
        ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TSortedConstraintNode>(exprRoot, "OrderedMultiMap", "Sorted(x[asc];z[asc])");
}

Y_UNIT_TEST(SortedOverNestedFlatMap) {
    const auto s = R"((
            (let res (DataSink 'result))
            (let list (AsList
                (AsStruct '('key (String '4)) '('subkey (String 'c)) '('value (String 'u)))
                (AsStruct '('key (String '1)) '('subkey (String 'd)) '('value (String 'v)))
                (AsStruct '('key (String '3)) '('subkey (String 'b)) '('value (String 'w)))
            ))
            (let sorted (Sort list (Bool 'True) (lambda '(item) '((Member item 'key) (Member item 'value)))))
            (let map (OrderedFlatMap sorted (lambda '(row) (FlatMap (ListFromRange (Uint8 '0) (Uint8 '5) (Uint8 '1)) (lambda '(index)
                (OptionalIf (AggrNotEquals index (Uint8 '3)) (AsStruct '('x (Member row 'key)) '('y (Concat (ToString index) (Member row 'subkey))) '('z (Member row 'value))))
            )))))
            (let world (Write! world res (Key) (LazyList map) '()))
            (let world (Commit! world res))
            (return world)
        ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TSortedConstraintNode>(exprRoot, "LazyList", "Sorted(x[asc];z[asc])");
}

Y_UNIT_TEST(SortedOverListKeyProjection) {
    const auto s = R"((
        (let res (DataSink 'result))
        (let list (Parameter 'rows (ListType (StructType '('key (DataType 'Uint32)) '('items (ListType (DataType 'Uint32)))))))
        (let sorted (Sort list (Bool 'True) (lambda '(row) '((Member row 'key) (Member row 'items)))))
        (let map (OrderedFlatMap sorted (lambda '(row) (Just (AsStruct '('k (Member row 'key)) '('v (Member row 'items)))))))
        (let world (Write! world res (Key) map '()))
        (return (Commit! world res))
    ))";

    TExprContext ctx;
    const auto root = ParseAndAnnotate(s, ctx);
    CheckConstraint<TSortedConstraintNode>(root, "OrderedFlatMap", "Sorted(k[asc];v[asc])");
}

Y_UNIT_TEST(SortedOverOptionalListFields) {
    const auto s = R"((
        (let res (DataSink 'result))
        (let list (Parameter 'rows (ListType (StructType
            '('items (OptionalType (ListType (DataType 'Uint32))))
            '('key (DataType 'Uint32))))))
        (let sorted (Sort list (Bool 'True) (lambda '(row) '((Member row 'items) (Member row 'key)))))
        (let map (OrderedMap sorted (lambda '(row) (block '(
            (let items (ListFromRange (Uint32 '0) (Member row 'key) (Uint32 '1)))
            (let nested (OrderedMap items (lambda '(i) (AsStruct '('i i) '('v (Member row 'key))))))
            (return (AsStruct '('copy (Member row 'items)) '('nested (Just nested)) '('wrapped (Just (Just nested)))))
        )))))
        (let world (Write! world res (Key) map '()))
        (return (Commit! world res))
    ))";

    TExprContext ctx;
    const auto root = ParseAndAnnotate(s, ctx);
    CheckConstraint<TSortedConstraintNode>(root, "OrderedMap", "Sorted(copy[asc])");
}

Y_UNIT_TEST(SortedOverFilteredNestedList) {
    for (const auto key : {"(Uint32 '0)", "(Member row 'key)"}) {
        const TString s = TStringBuilder() << R"((
        (let res (DataSink 'result))
        (let list (Parameter 'rows (ListType (StructType '('key (DataType 'Uint32)) '('subkey (DataType 'Uint32))))))
        (let sorted (Sort list (Bool 'True) (lambda '(row) '((Member row 'key) (Member row 'subkey)))))
        (let map (OrderedFlatMap sorted (lambda '(row) (block '(
            (let items (ListFromRange (Uint32 '0) (Member row 'subkey) (Uint32 '1)))
            (let filtered (OrderedFlatMap items (lambda '(i) (OptionalIf (> i (Uint32 '1)) (AsStruct '('i i) '('k )"
                                           << key << R"())))))
            (let nested (OrderedFlatMap filtered (lambda '(i) (Just (AsStruct '('i (Member i 'i)) '('v (Member row 'subkey)))))))
            (return (Just (AsStruct '('k (Member row 'key)) '('nested nested))))
        )))))
        (let world (Write! world res (Key) map '()))
        (return (Commit! world res))
    ))";

        for (bool optimize : {false, true}) {
            TExprContext exprCtx;
            const auto root = ParseAndAnnotate(s, exprCtx, {.EnableOptimization = optimize});
            CheckConstraint<TSortedConstraintNode>(root, "OrderedFlatMap", "Sorted(k[asc])");
        }
    }
}

Y_UNIT_TEST(SortedOverFlattenedNestedMaps) {
    const auto s = R"((
        (let res (DataSink 'result))
        (let list (Parameter 'rows (ListType (StructType '('key (DataType 'Uint32)) '('subkey (DataType 'Uint32))))))
        (let sorted (Sort list (Bool 'True) (lambda '(row) '((Member row 'key) (Member row 'subkey)))))
        (let map (OrderedFlatMap sorted (lambda '(row) (block '(
            (let items (ListFromRange (Uint32 '0) (Member row 'subkey) (Uint32 '1)))
            (let inner (OrderedMap items (lambda '(i) (AsStruct '('v (Member row 'subkey))))))
            (return (OrderedMap inner (lambda '(x) (AsStruct '('k (Member row 'key)) '('v (Member x 'v))))))
        )))))
        (let world (Write! world res (Key) map '()))
        (return (Commit! world res))
    ))";
    TExprContext ctx;
    const auto root = ParseAndAnnotate(s, ctx);
    CheckConstraint<TSortedConstraintNode>(root, "OrderedFlatMap", "Sorted(k[asc];v[asc])");
}

Y_UNIT_TEST(IfWithDifferentSortOrigins) {
    for (const auto branches : {"(Member row 'key) (Member x 'subkey)", "(Member x 'subkey) (Member row 'key)"}) {
        const TString s = TStringBuilder() << R"((
        (let res (DataSink 'result))
        (let list (Parameter 'rows (ListType (StructType '('key (DataType 'Uint32)) '('subkey (DataType 'Uint32))))))
        (let sorted (Sort list (Bool 'True) (lambda '(row) (Member row 'key))))
        (let map (OrderedFlatMap sorted (lambda '(row) (block '(
            (let items (Sort list (Bool 'True) (lambda '(i) (Member i 'subkey))))
            (return (OrderedMap items (lambda '(x) (If (== (Member x 'subkey) (Uint32 '2)) )"
                                           << branches << R"())))
        )))))
        (let world (Write! world res (Key) map '()))
        (return (Commit! world res))
    ))";
        TExprContext ctx;
        const auto root = ParseAndAnnotate(s, ctx);
        CheckConstraint<TSortedConstraintNode>(root, "OrderedMap", "");
        CheckConstraint<TSortedConstraintNode>(root, "OrderedFlatMap", "");
    }
}

Y_UNIT_TEST(SortedOverNestedOrderedFlatMapWithSort) {
    const auto s = R"((
            (let res (DataSink 'result))
            (let list (AsList
                (AsStruct '('key (String '4)) '('subkey (String 'c)) '('value (String 'u)))
                (AsStruct '('key (String '1)) '('subkey (String 'd)) '('value (String 'v)))
                (AsStruct '('key (String '3)) '('subkey (String 'b)) '('value (String 'w)))
            ))
            (let sorted (Sort list (Bool 'True) (lambda '(item) '((Member item 'key) (Member item 'value)))))
            (let map (OrderedFlatMap sorted (lambda '(row) (OrderedFlatMap (Sort (ListFromRange (Uint8 '0) (Uint8 '5) (Uint8 '1)) (Bool 'True) (lambda '(item) item)) (lambda '(index)
                (OptionalIf (AggrNotEquals index (Uint8 '3)) (AsStruct '('x (Member row 'key)) '('y (Concat (ToString index) (Member row 'subkey))) '('z (Member row 'value))))
            )))))
            (let world (Write! world res (Key) (LazyList map) '()))
            (let world (Commit! world res))
            (return world)
        ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TSortedConstraintNode>(exprRoot, "LazyList", "Sorted(x[asc];z[asc])");
}

Y_UNIT_TEST(ExtractSortedTuple) {
    const auto s = R"((
            (let res (DataSink 'result))
            (let list (AsList
                (AsStruct '('a (String '4)) '('b (String 'c)) '('c (String 'x)))
                (AsStruct '('a (String '1)) '('b (String 'd)) '('c (String 'y)))
                (AsStruct '('a (String '3)) '('b (String 'b)) '('c (String 'z)))
            ))
            (let sorted (Sort list '((Bool 'True) (Bool 'True)) (lambda '(item) '((Member item 'a) (Member item 'b)))))
            (let map (OrderedFlatMap sorted (lambda '(item) (OptionalIf (== (Member item 'a) (String '1)) (AddMember item 'x '((Member item 'a) (Member item 'b)))))))
            (let extract (ExtractMembers map '('x)))
            (let world (Write! world res (Key) extract '()))
            (let world (Commit! world res))
            (return world)
        ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TSortedConstraintNode>(exprRoot, "OrderedFlatMap", "Sorted(a,x/0[asc];b,x/1[asc])");
    CheckConstraint<TSortedConstraintNode>(exprRoot, "ExtractMembers", "Sorted(x[asc])");
}

Y_UNIT_TEST(ExtractMembersStreaming) {
    const TStringBuf s = R"((
            (let res (DataSink 'result))
            (let list (AsList
                (AsStruct '('a (String '4)) '('b (String 'c)) '('c (String 'x)))
                (AsStruct '('a (String '1)) '('b (String 'd)) '('c (String 'y)))
                (AsStruct '('a (String '3)) '('b (String 'b)) '('c (String 'z)))
            ))
            (let streamingList (AssumeConstraints list '"{\"Streaming\" = [\"a\"]}"))
            (let extract (ExtractMembers streamingList '('a)))
            (let world (Write! world res (Key) extract '()))
            (let world (Commit! world res))
            (return world)
        ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "ExtractMembers", "Streaming(a)");
}

Y_UNIT_TEST(TopSort) {
    const auto s = R"((
            (let res (DataSink 'result))
            (let list (AsList
                (AsStruct '('key (String '4)) '('subkey (String 'c)) '('value (String 'v)))
                (AsStruct '('key (String '1)) '('subkey (String 'd)) '('value (String 'v)))
                (AsStruct '('key (String '3)) '('subkey (String 'b)) '('value (String 'v)))
            ))
            (let sorted (TopSort list (Uint64 '2) '((Bool 'True) (Bool 'True)) (lambda '(item) '((Member item 'key) (Member item 'subkey)))))
            (let world (Write! world res (Key) sorted '()))
            (let world (Commit! world res))
            (return world)
        ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TSortedConstraintNode>(exprRoot, "TopSort", "Sorted(key[asc];subkey[asc])");
}

Y_UNIT_TEST(MergeWithFirstEmpty) {
    const auto s = R"((
            (let res (DataSink 'result))
            (let list (AsList
                (AsStruct '('key (String '4)) '('subkey (String 'c)) '('value (String 'v)))
                (AsStruct '('key (String '1)) '('subkey (String 'd)) '('value (String 'v)))
                (AsStruct '('key (String '3)) '('subkey (String 'b)) '('value (String 'v)))
            ))
            (let sorted (Sort list (Bool 'True) (lambda '(item) (Member item 'key))))
            (let empty (List (ListType (StructType '('key (DataType 'String)) '('subkey (DataType 'String)) '('value (DataType 'String))))))
            (let merged (Merge empty sorted))
            (let world (Write! world res (Key) merged '()))
            (let world (Commit! world res))
            (return world)
        ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TSortedConstraintNode>(exprRoot, "Merge", "Sorted(key[asc])");
}

Y_UNIT_TEST(MergeWithAllInputsEmpty) {
    const TStringBuf program = R"((
        (let sink (DataSink 'result))
        (let empty (List (ListType (StructType '('key (DataType 'String))))))
        (let sorted (Sort empty (Bool 'true) (lambda '(item) (Member item 'key))))
        (let merged (Merge empty sorted))
        (let world (Write! world sink (Key) merged '()))
        (return (Commit! world sink))
    ))";
    TExprContext exprCtx;
    const auto root = ParseAndAnnotate(program, exprCtx);
    CheckConstraint<TSortedConstraintNode>(root, "Merge", "Sorted(key[asc])");
}

Y_UNIT_TEST(MergeWithCloneColumns) {
    const auto s = R"((
            (let res (DataSink 'result))
            (let list (AsList
                (AsStruct '('key (String '4)) '('subkey (String 'c)) '('value (String 'v)))
                (AsStruct '('key (String '1)) '('subkey (String 'd)) '('value (String 'v)))
                (AsStruct '('key (String '3)) '('subkey (String 'b)) '('value (String 'v)))
            ))
            (let sorted (Sort list (Bool 'False) (lambda '(item) (Member item 'key))))
            (let clone (OrderedMap sorted (lambda '(row) (AsStruct '('key (Member row 'key)) '('subkey (Member row 'key)) '('value (Member row 'key))))))
            (let merged (Merge clone sorted))
            (let world (Write! world res (Key) merged '()))
            (let world (Commit! world res))
            (return world)
        ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TSortedConstraintNode>(exprRoot, "Merge", "Sorted(key[desc])");
}

Y_UNIT_TEST(UnionMergeWithDiffTypes) {
    const auto s = R"((
            (let res (DataSink 'result))
            (let list1 (AsList
                (AsStruct '('key (String '4)) '('subkey (String 'c)) '('value (String 'v)))
                (AsStruct '('key (String '1)) '('subkey (String 'd)) '('value (String 'v)))
                (AsStruct '('key (String '3)) '('subkey (String 'b)) '('value (String 'v)))
            ))
            (let list2 (AsList
                (AsStruct '('key (String '4)) '('subkey (Utf8 'c)) '('value (String 'v)))
                (AsStruct '('key (String '1)) '('subkey (Utf8 'd)) '('value (String 'v)))
                (AsStruct '('key (String '3)) '('subkey (Utf8 'b)) '('value (String 'v)))
            ))
            (let sorted1 (Sort list1 (Bool 'False) (lambda '(item) '((Member item 'key) (Member item 'subkey) (Member item 'value)))))
            (let sorted2 (Sort list2 (Bool 'False) (lambda '(item) '((Member item 'key) (Member item 'subkey) (Member item 'value)))))
            (let merged (UnionMerge sorted1 sorted2))
            (let world (Write! world res (Key) merged '()))
            (let world (Commit! world res))
            (return world)
        ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TSortedConstraintNode>(exprRoot, "UnionMerge", "Sorted(key[desc])");
}

Y_UNIT_TEST(UnionMergeWithEmptyDiffSort) {
    const auto s = R"((
            (let res (DataSink 'result))
            (let list1 (AsList
                (AsStruct '('key (String '4)) '('subkey (String 'c)) '('value (String 'v)))
                (AsStruct '('key (String '1)) '('subkey (String 'd)) '('value (String 'v)))
                (AsStruct '('key (String '3)) '('subkey (String 'b)) '('value (String 'v)))
            ))
            (let list2 (AsList
                (AsStruct '('key (String '4)) '('subkey (Utf8 'c)) '('value (String 'v)))
                (AsStruct '('key (String '1)) '('subkey (Utf8 'd)) '('value (String 'v)))
                (AsStruct '('key (String '3)) '('subkey (Utf8 'b)) '('value (String 'v)))
            ))
            (let sorted1 (Sort list1 (Bool 'True) (lambda '(item) (Member item 'key))))
            (let sorted2 (Sort list2 (Bool 'True) (lambda '(item) (Member item 'value))))
            (let sorted2 (Take sorted2 (Uint64 '0)))
            (let merged (UnionMerge sorted1 sorted2))
            (let world (Write! world res (Key) merged '()))
            (let world (Commit! world res))
            (return world)
        ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TSortedConstraintNode>(exprRoot, "UnionMerge", "Sorted(key[asc])");
}

Y_UNIT_TEST(ExtractMembersKey) {
    const auto s = R"((
            (let res (DataSink 'result))
            (let list (AsList
                (AsStruct '('key (String '4)) '('subkey (String 'c)) '('value (String 'v)))
                (AsStruct '('key (String '1)) '('subkey (String 'd)) '('value (String 'w)))
                (AsStruct '('key (String '3)) '('subkey (String 'b)) '('value (String 'u)))
            ))
            (let sorted (Sort list '((Bool 'True) (Bool 'True)) (lambda '(item) '((Member item 'key) (Member item 'subkey)))))
            (let sorted (ExtractMembers sorted '('key)))
            (let world (Write! world res (Key) sorted '()))
            (let world (Commit! world res))
            (return world)
        ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TSortedConstraintNode>(exprRoot, "ExtractMembers", "Sorted(key[asc])");
}

Y_UNIT_TEST(ExtractMembersNonKey) {
    const auto s = R"((
            (let res (DataSink 'result))
            (let list (AsList
                (AsStruct '('key (String '4)) '('subkey (String 'c)) '('value (String 'v)))
                (AsStruct '('key (String '1)) '('subkey (String 'd)) '('value (String 'w)))
                (AsStruct '('key (String '3)) '('subkey (String 'b)) '('value (String 'u)))
            ))
            (let sorted (Sort list '((Bool 'True) (Bool 'True)) (lambda '(item) '((Member item 'key) (Member item 'subkey)))))
            (let sorted (ExtractMembers sorted '('value)))
            (let world (Write! world res (Key) sorted '()))
            (let world (Commit! world res))
            (return world)
        ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TSortedConstraintNode>(exprRoot, "ExtractMembers", "");
}

Y_UNIT_TEST(OrderedLMap) {
    const auto s = R"((
            (let res (DataSink 'result))
            (let list (AsList
                (AsStruct '('key (String '4)) '('subkey (String 'c)) '('value (String 'v)))
                (AsStruct '('key (String '1)) '('subkey (String 'd)) '('value (String 'w)))
                (AsStruct '('key (String '3)) '('subkey (String 'b)) '('value (String 'u)))
            ))
            (let sorted (Sort list '((Bool 'False) (Bool 'False)) (lambda '(item) '((Member item 'key) (Member item 'subkey)))))
            (let sorted (OrderedLMap sorted (lambda '(stream) (OrderedFlatMap stream (lambda '(item) (Just item))))))
            (let world (Write! world res (Key) sorted '()))
            (let world (Commit! world res))
            (return world)
        ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TSortedConstraintNode>(exprRoot, "OrderedLMap", "Sorted(key[desc];subkey[desc])");
    CheckConstraint<TSortedConstraintNode>(exprRoot, "OrderedFlatMap", "Sorted(key[desc];subkey[desc])");
}

Y_UNIT_TEST(OrderedFlatMap) {
    const auto s = R"((
            (let res (DataSink 'result))
            (let list (AsList
                (AsStruct '('key (String '4)) '('subkey (String 'c)) '('value (String 'v)))
                (AsStruct '('key (String '1)) '('subkey (String 'd)) '('value (String 'w)))
                (AsStruct '('key (String '3)) '('subkey (String 'b)) '('value (String 'u)))
            ))
            (let list (AssumeUnique list '('key) '('subkey 'value)))
            (let list (AssumeDistinct list '('key 'subkey) '('value)))
            (let sorted (Sort list '((Bool 'True) (Bool 'True)) (lambda '(item) '((Member item 'key) (Member item 'subkey)))))
            (let sorted (OrderedFlatMap sorted (lambda '(item) (OptionalIf (== (Member item 'key) (String '1)) (AsStruct '('k (Member item 'key)) '('v (Member item 'value)))))))
            (let world (Write! world res (Key) sorted '()))
            (let world (Commit! world res))
            (return world)
        ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TSortedConstraintNode>(exprRoot, "OrderedFlatMap", "Sorted(k[asc])");
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "OrderedFlatMap", "Unique((k))");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "OrderedFlatMap", "Distinct((v))");
}

Y_UNIT_TEST(OrderedFlatMapWithEmptyFilter) {
    const auto s = R"((
            (let res (DataSink 'result))
            (let list (AsList
                (AsStruct '('key (String '4)) '('subkey (String 'c)) '('value (String 'v)))
                (AsStruct '('key (String '1)) '('subkey (String 'd)) '('value (String 'w)))
                (AsStruct '('key (String '3)) '('subkey (String 'b)) '('value (String 'u)))
            ))
            (let list (AssumeUnique list '('key) '('subkey 'value)))
            (let list (AssumeDistinct list '('key 'subkey) '('value)))
            (let sorted (Sort list '((Bool 'True) (Bool 'True)) (lambda '(item) '((Member item 'key) (Member item 'subkey)))))
            (let sorted (OrderedFlatMap sorted (lambda '(item) (OptionalIf (Bool 'false) (AsStruct '('k (Member item 'key)) '('v (Member item 'value)))))))
            (let world (Write! world res (Key) sorted '()))
            (let world (Commit! world res))
            (return world)
        ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TSortedConstraintNode>(exprRoot, "OrderedFlatMap", "Sorted(k[asc])");
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "OrderedFlatMap", "Unique((k))");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "OrderedFlatMap", "Distinct((v))");
}

Y_UNIT_TEST(OrderedFlatMapNonKey) {
    const auto s = R"((
            (let res (DataSink 'result))
            (let list (AsList
                (AsStruct '('key (String '4)) '('subkey (String 'c)) '('value (String 'v)))
                (AsStruct '('key (String '1)) '('subkey (String 'd)) '('value (String 'w)))
                (AsStruct '('key (String '3)) '('subkey (String 'b)) '('value (String 'u)))
            ))
            (let sorted (Sort list '((Bool 'True) (Bool 'True)) (lambda '(item) '((Member item 'key) (Member item 'subkey)))))
            (let sorted (OrderedFlatMap sorted (lambda '(item) (OptionalIf (== (Member item 'key) (String '1)) (AsStruct '('key (Member item 'value)))))))
            (let world (Write! world res (Key) sorted '()))
            (let world (Commit! world res))
            (return world)
        ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TSortedConstraintNode>(exprRoot, "OrderedFlatMap", "");
}

Y_UNIT_TEST(OrderedFilter) {
    const auto s = R"((
            (let res (DataSink 'result))
            (let list (AsList
                (AsStruct '('key (String '4)) '('subkey (String 'c)) '('value (String 'v)))
                (AsStruct '('key (String '1)) '('subkey (String 'd)) '('value (String 'w)))
                (AsStruct '('key (String '3)) '('subkey (String 'b)) '('value (String 'u)))
            ))
            (let list (AssumeUnique list '('key) '('subkey 'value)))
            (let list (AssumeDistinct list '('key 'subkey) '('value)))
            (let sorted (Sort list '((Bool 'True) (Bool 'True)) (lambda '(item) '((Member item 'key) (Member item 'subkey)))))
            (let sorted (OrderedFilter sorted (lambda '(item) (> (Member item 'key) (String '0)))))
            (let world (Write! world res (Key) sorted '()))
            (let world (Commit! world res))
            (return world)
        ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TSortedConstraintNode>(exprRoot, "OrderedFilter", "Sorted(key[asc];subkey[asc])");
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "OrderedFilter", "Unique((key)(subkey,value))");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "OrderedFilter", "Distinct((key,subkey)(value))");
}

Y_UNIT_TEST(OrderedMapNullifyOneColumn) {
    const auto s = R"((
            (let res (DataSink 'result))
            (let list (AsList
                (AsStruct '('key (String '4)) '('subkey (String 'c)) '('value (String 'v)))
                (AsStruct '('key (String '1)) '('subkey (String 'd)) '('value (String 'w)))
                (AsStruct '('key (String '3)) '('subkey (String 'b)) '('value (String 'u)))
            ))
            (let list (AssumeUnique list '('key) '('subkey 'value)))
            (let list (AssumeDistinct list '('key 'subkey) '('value)))
            (let sorted (Sort list (Bool 'False) (lambda '(row) '((Member row 'key) (Member row 'subkey) (Member row 'value)))))
            (let map (OrderedMap sorted (lambda '(row) (AsStruct '('k (Member row 'key)) '('s (OptionalIf (AggrNotEquals (Member row 'key) (Member row 'value)) (Member row 'subkey))) '('v (Member row 'value))))))
            (let world (Write! world res (Key) map '()))
            (let world (Commit! world res))
            (return world)
        ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TSortedConstraintNode>(exprRoot, "OrderedMap", "Sorted(k[desc])");
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "OrderedMap", "Unique((k)(s,v))");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "OrderedMap", "Distinct((v))");
}

Y_UNIT_TEST(NestedFlatMapByOptional) {
    const auto s = R"((
            (let res (DataSink 'result))
            (let list (AsList
                (AsStruct '('key (String '4)) '('subkey (String 'c)) '('value (String 'v)))
                (AsStruct '('key (String '1)) '('subkey (String 'd)) '('value (String 'w)))
                (AsStruct '('key (String '3)) '('subkey (String 'b)) '('value (String 'u)))
            ))
            (let list (AssumeUnique list '('key 'subkey) '('value)))
            (let list (AssumeDistinct list '('key) '('subkey 'value)))
            (let sorted (Sort list '((Bool 'False) (Bool 'True)) (lambda '(item) '((Member item 'value) (Member item 'subkey)))))
            (let mapped (OrderedFlatMap sorted (lambda '(item) (FlatMap (StrictCast (Member item 'key) (OptionalType (DataType 'Uint8)))
                (lambda '(key) (Just (AsStruct '('k key) '('s (Member item 'subkey)) '('v (Member item 'value)))))
            ))))
            (let world (Write! world res (Key) mapped '()))
            (let world (Commit! world res))
            (return world)
        ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TSortedConstraintNode>(exprRoot, "OrderedFlatMap", "Sorted(v[desc];s[asc])");
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "OrderedFlatMap", "Unique((k,s)(v))");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "OrderedFlatMap", "Distinct((s,v))");
}

Y_UNIT_TEST(FlattenMembers) {
    const auto s = R"((
            (let res (DataSink 'result))
            (let list (AsList
                (AsStruct '('key (String '4)) '('subkey (String 'c)) '('value (String 'v)))
                (AsStruct '('key (String '1)) '('subkey (String 'd)) '('value (String 'w)))
                (AsStruct '('key (String '3)) '('subkey (String 'b)) '('value (String 'u)))
            ))
            (let list (AssumeUnique list '('key) '('subkey 'value)))
            (let list (AssumeDistinct list '('key 'subkey) '('value)))
            (let sorted (Sort list '((Bool 'True) (Bool 'True)) (lambda '(item) '((Member item 'key) (Member item 'subkey)))))
            (let mapped (OrderedMap sorted (lambda '(item) '((AsStruct '('key (Member item 'key)) '('subkey (Member item 'subkey))) (AsStruct '('subkey (Member item 'subkey)) '('value (Member item 'value)))))))
            (let flatten (OrderedMap mapped (lambda '(pair) (FlattenMembers '('one (Nth pair '0)) '('two (Nth pair '1))))))
            (let world (Write! world res (Key) (LazyList flatten) '()))
            (let world (Commit! world res))
            (return world)
        ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TSortedConstraintNode>(exprRoot, "LazyList", "Sorted(onekey[asc];onesubkey,twosubkey[asc])");
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "LazyList", "Unique((onekey)({onesubkey,twosubkey},twovalue))");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "LazyList", "Distinct((onekey,{onesubkey,twosubkey})(twovalue))");
}

Y_UNIT_TEST(Visit) {
    const auto s = R"((
(let res (DataSink 'result))

(let list (AsList
    (AsStruct '('key (String 'aaa)))
    (AsStruct '('key (String 'bbb)))
    (AsStruct '('key (String 'ccc)))
))

(let structType (StructType '('key (DataType 'String)) '('value (DataType 'String))))
(let tupleType (TupleType structType structType structType))
(let vt (VariantType tupleType))
(let vlist (Extend
    (Map list (lambda '(x) (Variant (AsStruct '('key (Member x 'key)) '('value (String '0))) '0 vt)))
    (Map list (lambda '(x) (Variant (AsStruct '('key (Member x 'key)) '('value (String '1))) '1 vt)))
    (Map list (lambda '(x) (Variant (AsStruct '('key (Member x 'key)) '('value (String '2))) '2 vt)))
))

(let vlist (FlatMap vlist (lambda '(item) (Visit item
    '0 (lambda '(v) (Just (Variant (AsStruct '('key (Member v 'key)) '('value (Member v 'value))) '1 vt)))
    (Nothing (OptionalType vt))
))))

(let result (Map vlist (lambda '(item) (VariantItem item))))

(let world (Write! world res (Key) result '()))
(let world (Commit! world res))
(return world)
))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TMultiConstraintNode>(exprRoot, "Extend", "Multi(0:{},1:{},2:{})");
    CheckConstraint<TMultiConstraintNode>(exprRoot, "Visit", "Multi(1:{})");
    CheckConstraint<TVarIndexConstraintNode>(exprRoot, "Visit", "VarIndex(1:0)");
    CheckConstraint<TMultiConstraintNode>(exprRoot, "FlatMap", "Multi(1:{})");
    CheckConstraint<TMultiConstraintNode>(exprRoot, "VariantItem", "");
    CheckConstraint<TMultiConstraintNode>(exprRoot, "Map", "");
}

Y_UNIT_TEST(FlatMapEmptyVariantRemapping) {
    for (bool keepFirst : {true, false}) {
        const auto program = Sprintf(R"((
            (let empty (List (ListType (DataType 'String))))
            (let rows (AsList (String 'value)))
            (let vt (VariantType (TupleType (DataType 'String) (DataType 'String))))
            (let result (FlatMap (Mux '(rows empty empty)) (lambda '(item) (Visit item
                '0 (lambda '(v) %s)
                '1 (lambda '(v) (Just (Variant v '1 vt)))
                '2 (lambda '(v) (Just (Variant v '1 vt)))
            ))))
            (let sink (DataSink 'result))
            (let world (Write! world sink (Key) result '()))
            (return (Commit! world sink))
        ))", keepFirst ? "(Just (Variant v '0 vt))" : "(Nothing (OptionalType vt))");
        TExprContext ctx;
        const auto root = ParseAndAnnotate(program, ctx);
        CheckConstraint<TMultiConstraintNode>(root, "FlatMap", keepFirst ? "Multi(0:{})" : "");
        CheckConstraint<TEmptyConstraintNode>(root, "FlatMap", keepFirst ? "" : "Empty");
    }
}

Y_UNIT_TEST(FlatMapVisitWithIdenticalHandlers) {
    const auto program = R"((
        (let empty (List (ListType (DataType 'String))))
        (let rows (AsList (String 'value)))
        (let vt (VariantType (TupleType (DataType 'String))))
        (let handler (lambda '(v) (Just (Variant v '0 vt))))
        (let result (FlatMap (Mux '(empty rows)) (lambda '(item)
            (Visit item '0 handler '1 handler)
        )))
        (let sink (DataSink 'result))
        (let world (Write! world sink (Key) result '()))
        (return (Commit! world sink))
    ))";
    for (const bool optimize : {false, true}) {
        TExprContext ctx;
        const auto root = ParseAndAnnotate(program, ctx, {.EnableOptimization = optimize});
        CheckConstraint<TVarIndexConstraintNode>(root, optimize ? "VariantItem" : "Visit", "VarIndex(0:1)");
    }
}

Y_UNIT_TEST(VarIndexWithConstantFieldOrBranch) {
    TExprContext ctx;
    TConstraintSet mapped;
    const auto* index = ctx.MakeConstraint<TVarIndexConstraintNode>(size_t{1});
    mapped.AddConstraint(index);
    const TConstraintSet constant;
    const std::vector<const TConstraintSet*> inputs{&mapped, &constant};
    UNIT_ASSERT_VALUES_EQUAL(TVarIndexConstraintNode::MergeFields(inputs, ctx), index);
    UNIT_ASSERT(!TVarIndexConstraintNode::MakeCommon(inputs, ctx));
}

Y_UNIT_TEST(FlatMapVariantWithEmptyPayload) {
    const auto program = R"((
        (let opt (OptionalType (DataType 'String)))
        (let vt (VariantType (TupleType opt)))
        (let result (FlatMap (AsList (String 'value)) (lambda '(item)
            (Just (Variant (Nothing opt) '0 vt)))))
        (let sink (DataSink 'result))
        (let world (Write! world sink (Key) result '()))
        (return (Commit! world sink))
    ))";
    TExprContext ctx;
    const auto root = ParseAndAnnotate(program, ctx);
    CheckConstraint<TEmptyConstraintNode>(root, "FlatMap", "");
    CheckConstraint<TMultiConstraintNode>(root, "FlatMap", "Multi(0:{})");
}

Y_UNIT_TEST(FlatMapDynamicVariantWithEmptyPayload) {
    const auto program = R"((
        (let opt (OptionalType (DataType 'String)))
        (let vt (VariantType (TupleType opt opt)))
        (let input (If (Bool 'true)
            (DynamicVariant (Nothing opt) (Uint32 '0) vt)
            (Just (Variant (Just (String 'value)) '1 vt))))
        (let result (FlatMap input (lambda '(item) (Visit item
            '0 (lambda '(v) (Just (Variant v '0 vt)))
            '1 (lambda '(v) (Nothing (OptionalType vt)))
        ))))
        (let sink (DataSink 'result))
        (let world (Write! world sink (Key) result '()))
        (return (Commit! world sink))
    ))";
    TExprContext ctx;
    const auto root = ParseAndAnnotate(program, ctx);
    CheckConstraint<TEmptyConstraintNode>(root, "FlatMap", "");
    CheckConstraint<TMultiConstraintNode>(root, "FlatMap", "Multi(0:{})");
}

Y_UNIT_TEST(FlatMapVariantWithConstantBranch) {
    for (const auto* body : {
             "(Variant (Visit item '0 (lambda '(v) (String 'constant)) '1 pass '2 pass) '0 vt)",
             "(If (Bool 'true) (Variant (String 'constant) '0 vt) (Visit item '0 other '1 mapped '2 mapped))",
             "(IfPresent (Just (String 'constant)) mapped (Visit item '0 other '1 mapped '2 mapped))",
         }) {
        const auto program = Sprintf(R"((
            (let empty (List (ListType (DataType 'String))))
            (let rows (AsList (String 'value)))
            (let vt (VariantType (TupleType (DataType 'String) (DataType 'String))))
            (let pass (lambda '(v) v))
            (let other (lambda '(v) (Variant v '1 vt)))
            (let mapped (lambda '(v) (Variant v '0 vt)))
            (let result (FlatMap (Mux '(rows empty empty)) (lambda '(item) (Just %s))))
            (let sink (DataSink 'result))
            (let world (Write! world sink (Key) result '()))
            (return (Commit! world sink))
        ))", body);
        TExprContext ctx;
        const auto root = ParseAndAnnotate(program, ctx);
        CheckConstraint<TEmptyConstraintNode>(root, "FlatMap", "");
        const auto flatMap = FindNode(root, [](const auto& node) { return node->IsCallable("FlatMap"); });
        UNIT_ASSERT(flatMap);
        const auto* multi = flatMap->GetConstraint<TMultiConstraintNode>();
        UNIT_ASSERT(multi && multi->GetItem(0));
        UNIT_ASSERT(!multi->GetItem(0)->GetConstraint<TEmptyConstraintNode>());
    }
}

Y_UNIT_TEST(FlatMapReachableVariant) {
    for (const auto* body : {
             "(Just (Variant (Guess item '1) '0 vt))",
             "(Visit item '0 (lambda '(v) (Just (Variant (Nothing opt) '0 vt))) '1 mapped '2 mapped)",
             "(FlatMap (Just item) (lambda '(x) (Just (Variant (Just (Visit x '0 (lambda '(v) (String 'constant)) '1 pass '2 pass)) '0 vt))))",
         }) {
        const auto program = Sprintf(R"((
            (let empty (List (ListType (DataType 'String))))
            (let rows (AsList (String 'value)))
            (let opt (OptionalType (DataType 'String)))
            (let vt (VariantType (TupleType opt (DataType 'String))))
            (let pass (lambda '(v) v))
            (let mapped (lambda '(v) (Just (Variant v '1 vt))))
            (let result (FlatMap (Mux '(rows empty empty)) (lambda '(item) %s)))
            (let sink (DataSink 'result))
            (let world (Write! world sink (Key) result '()))
            (return (Commit! world sink))
        ))", body);
        TExprContext ctx;
        const auto root = ParseAndAnnotate(program, ctx);
        CheckConstraint<TEmptyConstraintNode>(root, "FlatMap", "");
        CheckConstraint<TMultiConstraintNode>(root, "FlatMap", "Multi(0:{})");
    }
}

Y_UNIT_TEST(SwitchWithConstantVisitBranch) {
    const auto program = R"((
        (let rows (AsList (String 'value)))
        (let vt (VariantType (TupleType (DataType 'String))))
        (let handler (lambda '(stream) (FlatMap stream (lambda '(x)
            (Just (Variant (Visit x
                '0 (lambda '(v) (String 'constant))
                '1 (lambda '(v) v)
            ) '0 vt))
        ))))
        (let result (FlatMap (Mux '(rows rows rows)) (lambda '(item)
            (Collect (Switch (Iterator (AsList item)) '0
                '('0) (lambda '(stream) stream)
                '('1 '2) handler
            ))
        )))
        (let sink (DataSink 'result))
        (let world (Write! world sink (Key) result '()))
        (return (Commit! world sink))
    ))";
    TExprContext ctx;
    const auto root = ParseAndAnnotate(program, ctx);
    CheckConstraint<TVarIndexConstraintNode>(root, "Switch", "VarIndex(1:2,1:4294967295)");
}

Y_UNIT_TEST(SwitchAsFilter) {
    const auto s = R"((
(let res (DataSink 'result))

(let list (AsList
    (AsStruct '('key (String 'aaa)))
    (AsStruct '('key (String 'bbb)))
    (AsStruct '('key (String 'ccc)))
))

(let structType (StructType '('key (DataType 'String)) '('value (DataType 'String))))
(let tupleType (TupleType structType structType structType))
(let vt (VariantType tupleType))
(let vlist (Extend
    (Map list (lambda '(x) (Variant (AsStruct '('key (Member x 'key)) '('value (String '0))) '0 vt)))
    (Map list (lambda '(x) (Variant (AsStruct '('key (Member x 'key)) '('value (String '1))) '1 vt)))
    (Map list (lambda '(x) (Variant (AsStruct '('key (Member x 'key)) '('value (String '2))) '2 vt)))
))

(let result (Switch (Iterator vlist) '0 '('0) (lambda '(item) item)))

(let world (Write! world res (Key) (Collect result) '()))
(let world (Commit! world res))
(return world)
))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TMultiConstraintNode>(exprRoot, "Extend", "Multi(0:{},1:{},2:{})");
    CheckConstraint<TMultiConstraintNode>(exprRoot, "Switch", "");
}

Y_UNIT_TEST(EmptyForMissingMultiOut) {
    const auto s = R"((
(let res (DataSink 'result))

(let list (AsList
    (AsStruct '('key (String 'aaa)))
    (AsStruct '('key (String 'bbb)))
    (AsStruct '('key (String 'ccc)))
))

(let structType (StructType '('key (DataType 'String)) '('value (DataType 'String))))
(let tupleType3 (TupleType structType structType structType))
(let vt3 (VariantType tupleType3))
(let tupleType2 (TupleType structType structType))
(let vt2 (VariantType tupleType2))
(let vlist (Extend
    (Map list (lambda '(x) (Variant (AsStruct '('key (Member x 'key)) '('value (String '0))) '0 vt3)))
    (Map list (lambda '(x) (Variant (AsStruct '('key (Member x 'key)) '('value (String '1))) '1 vt3)))
))

(let vlist (FlatMap vlist (lambda '(item) (Visit item
    '0 (lambda '(v) (Just (Variant v '0 vt2)))
    '1 (lambda '(v) (Just (Variant v '0 vt2)))
    '2 (lambda '(v) (Just (Variant v '1 vt2)))
))))

(let result (Map vlist (lambda '(item) (VariantItem item))))

(let world (Write! world res (Key) result '()))
(let world (Commit! world res))
(return world)
))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TMultiConstraintNode>(exprRoot, "Extend", "Multi(0:{},1:{})");
    CheckConstraint<TMultiConstraintNode>(exprRoot, "FlatMap", "Multi(0:{})");
}

Y_UNIT_TEST(SwitchEmptyInputConstraints) {
    struct TCase {
        const char* Input;
        const char* Handlers;
        const char* ExpectedEmpty;
        const char* ExpectedMulti;
    };
    const std::array<TCase, 15> cases = {{
        {.Input = "empty", .Handlers = "'('0) constant", .ExpectedEmpty = "Empty", .ExpectedMulti = ""},
        {.Input = "rows", .Handlers = "'('0) unknownVariants", .ExpectedEmpty = "", .ExpectedMulti = ""},
        {.Input = "empty", .Handlers = "'('0) identity '('0) identity", .ExpectedEmpty = "Empty", .ExpectedMulti = ""},
        {.Input = "empty", .Handlers = "'('0) constant '('0) identity", .ExpectedEmpty = "Empty", .ExpectedMulti = ""},
        {.Input = "(Mux '(empty empty))", .Handlers = "'('0) constant '('1) constant", .ExpectedEmpty = "Empty", .ExpectedMulti = ""},
        {.Input = "(Mux '(empty rows))", .Handlers = "'('0) constant '('1) constant", .ExpectedEmpty = "", .ExpectedMulti = "Multi(1:{})"},
        {.Input = "(Mux '(empty rows))", .Handlers = "'('0) constant '('1) constantEmpty", .ExpectedEmpty = "Empty", .ExpectedMulti = ""},
        {.Input = "(Mux '(empty rows empty))", .Handlers = "'('0 '2) unknownVariants '('1) constant", .ExpectedEmpty = "", .ExpectedMulti = "Multi(2:{})"},
        {.Input = "(Mux '(empty rows empty))", .Handlers = "'('0 '2) constant", .ExpectedEmpty = "Empty", .ExpectedMulti = ""},
        {.Input = "(Mux '(empty rows empty))", .Handlers = "'('0 '2) constant '('0) identity", .ExpectedEmpty = "Empty", .ExpectedMulti = ""},
        {.Input = "(Mux '(empty rows empty))", .Handlers = "'('0 '2) unknownVariants '('1) identity", .ExpectedEmpty = "", .ExpectedMulti = "Multi(2:{})"},
        {.Input = "(Mux '(empty rows empty))", .Handlers = "'('0 '1) identity '('2) constant", .ExpectedEmpty = "", .ExpectedMulti = "Multi(1:{})"},
        {.Input = "(Mux '(empty rows))", .Handlers = "'('0) identity '('1) unknownVariants", .ExpectedEmpty = "", .ExpectedMulti = "Multi(1:{},2:{})"},
        {.Input = "explicitEmpty", .Handlers = "'('1) constant", .ExpectedEmpty = "Empty", .ExpectedMulti = ""},
        {.Input = "explicitEmpty", .Handlers = "'('1 '0) identity", .ExpectedEmpty = "", .ExpectedMulti = "Multi(1:{})"},
    }};
    const TParseAndAnnotateSettings settings{
        .ConfigureTypes = [](TTypeAnnotationContext& types) { types.FixedSwitchBehavior = true; },
    };
    for (const auto& test : cases) {
        const auto program = Sprintf(R"((
            (let empty (List (ListType (DataType 'String))))
            (let rows (AsList (String 'value)))
            (let vt (VariantType (TupleType (DataType 'String) (DataType 'String))))
            (let explicitEmpty (AssumeConstraints (AsList (Variant (String 'value) '0 vt))
                '"{\"Multi\"=[[0u;{}];[1u;{\"Empty\"=#}]]}"))
            (let identity (lambda '(items) items))
            (let constant (lambda '(unused) (Iterator rows)))
            (let constantEmpty (lambda '(unused) (Iterator empty)))
            (let unknownVariants (lambda '(unused) (Iterator (Unpickle (ListType vt)
                (Pickle (AsList (Variant (String 'value) '0 vt)))))))
            (let result (Switch (Iterator %s) '0 %s))
            (let sink (DataSink 'result))
            (let world (Write! world sink (Key) (Collect result) '()))
            (return (Commit! world sink))
        ))", test.Input, test.Handlers);
        TExprContext ctx;
        const auto root = ParseAndAnnotate(program, ctx, settings);
        CheckConstraint<TEmptyConstraintNode>(root, "Switch", test.ExpectedEmpty);
        CheckConstraint<TMultiConstraintNode>(root, "Switch", test.ExpectedMulti);
    }
}

Y_UNIT_TEST(SwitchWithReplicate) {
    const auto s = R"((
(let res (DataSink 'result))

(let list (AsList
    (AsStruct '('key (String 'aaa)))
    (AsStruct '('key (String 'bbb)))
    (AsStruct '('key (String 'ccc)))
))

(let vlist (Switch (Iterator list) '0 '('0) (lambda '(item) item) '('0) (lambda '(item) item)))

(let result (Map vlist (lambda '(item) (VariantItem item))))

(let world (Write! world res (Key) (Collect result) '()))
(let world (Commit! world res))
(return world)
))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TMultiConstraintNode>(exprRoot, "Switch", "Multi(0:{},1:{})");
    CheckConstraint<TMultiConstraintNode>(exprRoot, "Map", "");
}

Y_UNIT_TEST(SwitchWithMultiOut) {
    const auto s = R"((
(let res (DataSink 'result))

(let list (AsList
    (AsStruct '('key (String 'aaa)))
    (AsStruct '('key (String 'bbb)))
    (AsStruct '('key (String 'ccc)))
))

(let structType (StructType '('key (DataType 'String)) '('value (DataType 'String))))
(let tupleType (TupleType structType structType structType))
(let vt (VariantType tupleType))
(let vlist (Extend
    (Map list (lambda '(x) (Variant (AsStruct '('key (Member x 'key)) '('value (String '0))) '0 vt)))
    (Map list (lambda '(x) (Variant (AsStruct '('key (Member x 'key)) '('value (String '1))) '1 vt)))
    (Map list (lambda '(x) (Variant (AsStruct '('key (Member x 'key)) '('value (String '2))) '2 vt)))
))

(let vlist (Switch (Iterator vlist) '0 '('0) (lambda '(s) (Map s (lambda '(item) (Variant item '1 vt)))) '('1) (lambda '(s) s)))

(let result (Map vlist (lambda '(item) (VariantItem item))))

(let world (Write! world res (Key) (Collect result) '()))
(let world (Commit! world res))
(return world)
))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TMultiConstraintNode>(exprRoot, "Extend", "Multi(0:{},1:{},2:{})");
    CheckConstraint<TMultiConstraintNode>(exprRoot, "Switch", "Multi(1:{},3:{})");
}

Y_UNIT_TEST(LMapEmptyInput) {
    for (const auto callable : {"LMap", "OrderedLMap"}) {
        for (const bool empty : {true, false}) {
            const auto rows = empty ? "(List (ListType (DataType 'Int32)))" : "(AsList (Int32 '1))";
            for (const auto output : {"(AsList marker)", "(Just marker)", "(Iterator (AsList marker))"}) {
                const auto program = Sprintf(R"((
                    (let rows %s)
                    (let marker (Int32 '42))
                    (let result (%s rows (lambda '(stream) %s)))
                    (let sink (DataSink 'result))
                    (let world (Write! world sink (Key) result '()))
                    (return (Commit! world sink))
                ))", rows, callable, output);
                TExprContext exprCtx;
                const auto exprRoot = ParseAndAnnotate(program, exprCtx, {.ConfigureTypes = EnableFixedPartitionsByKeysAndLMapBehavior});
                CheckConstraint<TEmptyConstraintNode>(exprRoot, callable, empty ? "Empty" : "");
            }
        }
    }
}

Y_UNIT_TEST(LMapPreservesHandlerConstraints) {
    const TParseAndAnnotateSettings settings{
        .ConfigureTypes = EnableFixedPartitionsByKeysAndLMapBehavior,
        .EnablePeephole = true,
        .OptimizerFlag = "PromoteExpandLMapOrShuffleByKeys",
    };
    for (const auto callable : {"LMap", "OrderedLMap"}) {
        for (const auto handler : {"rows", "(Take stream (Uint64 '1))"}) {
            const auto program = Sprintf(R"((
                (let rows (AssumeDistinct (AssumeUnique
                    (Unpickle (ListType (StructType '('key (DataType 'Int32))))
                        (Pickle (AsList (AsStruct '('key (Int32 '42)))))) '('key)) '('key)))
                (let result (%s rows (lambda '(stream) %s)))
                (let sink (DataSink 'result))
                (let world (Write! world sink (Key) result '()))
                (return (Commit! world sink))
            ))", callable, handler);
            TExprContext ctx;
            const auto root = ParseAndAnnotate(program, ctx, settings);
            const auto write = FindNode(root, [](const auto& node) { return node->IsCallable("ResWrite!"); });
            UNIT_ASSERT(write);
            CheckConstraint<TDistinctConstraintNode>(*write->Child(3), "Distinct((key))");
            CheckConstraint<TUniqueConstraintNode>(*write->Child(3), "Unique((key))");
        }
    }
}

Y_UNIT_TEST(MultiOutLMapWithEmptyInput) {
    auto s = R"((
(let res (DataSink 'result))

(let structType (StructType '('key (DataType 'String)) '('value (DataType 'String))))
(let tupleType (TupleType structType structType structType))
(let vt (VariantType tupleType))

(let vlist (LMap (List (ListType structType)) (lambda '(stream)
    (FlatMap stream (lambda '(item)
        (Extend (AsList (Variant item '0 vt)) (AsList (Variant item '1 vt)))
    ))
)))

(let vlist (Switch (Iterator vlist) '0 '('0) (lambda '(s) s) '('1) (lambda '(s) s)))

(let result (Map vlist (lambda '(item) (VariantItem item))))

(let world (Write! world res (Key) (Collect result) '()))
(let world (Commit! world res))
(return world)
))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TEmptyConstraintNode>(exprRoot, "LMap", "Empty");
    CheckConstraint<TMultiConstraintNode>(exprRoot, "LMap", "");
    CheckConstraint<TEmptyConstraintNode>(exprRoot, "Switch", "Empty");
    CheckConstraint<TMultiConstraintNode>(exprRoot, "Switch", "");
}

Y_UNIT_TEST(Unique) {
    const auto s = R"((
    (let res (DataSink 'result))
    (let list (AsList
        (AsStruct '('key (String '4)) '('subkey (String 'c)) '('value (String 'x)))
        (AsStruct '('key (String '1)) '('subkey (String 'b)) '('value (String 'y)))
        (AsStruct '('key (String '4)) '('subkey (String 'b)) '('value (String 'z)))
    ))
    (let list (AssumeUnique list '('key 'subkey) '('value)))
    (let list (FlatMap list (lambda '(item) (block '(
        (let res (Map (Just item) (lambda '(m)
            (AsStruct
                '('key1 (Member m 'key))
                '('key2 (Member m 'key))
                '('subkey (Member m 'subkey))
                '('value (Member m 'value))
            )
        )))
        (let res (Map res (lambda '(m)
            (AsStruct
                '('p.key1 (Member m 'key1))
                '('p.key2 (Member m 'key2))
                '('p.subkey (Member m 'subkey))
                '('value (Member m 'value))
            )
        )))
        (return res)
    )))))
    (let world (Write! world res (Key) (Take list (Uint64 '2)) '()))
    (let world (Commit! world res))
    (return world)
))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "Take", "Unique(({p.key1,p.key2},p.subkey)(value))");
}

Y_UNIT_TEST(UniqueOverTuple) {
    const auto s = R"((
    (let res (DataSink 'result))
    (let list (AsList
        (AsStruct '('key (String '4)) '('subkey (String 'c)) '('value (String 'm)))
        (AsStruct '('key (String '1)) '('subkey (String 'b)) '('value (String 'm)))
        (AsStruct '('key (String '3)) '('subkey (String 'b)) '('value (String 'n)))
    ))
    (let list (AssumeUnique list '('key) '('subkey 'value)))
    (let list (FlatMap list (lambda '(item) (block '(
        (let res (Map (Just item) (lambda '(m)
            '(
                (Member m 'key)
                (Member m 'key)
                (Member m 'subkey)
                (Member m 'value)
            )
        )))
        (let res (Map res (lambda '(m)
            (AsStruct
                '('p.key1 (Nth m '0))
                '('p.key2 (Nth m '1))
                '('p.subkey (Nth m '2))
                '('value (Nth m '3))
            )
        )))
        (return (Just (DivePrefixMembers (Unwrap res) '('p.))))
    )))))
    (let world (Write! world res (Key) list '()))
    (let world (Commit! world res))
    (return world)
))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TPartOfUniqueConstraintNode>(exprRoot, "Unwrap", "PartOfUnique(p.key1:key,p.key2:key,p.subkey:subkey,value:value)");
    CheckConstraint<TPartOfUniqueConstraintNode>(exprRoot, "DivePrefixMembers", "PartOfUnique(key1:key,key2:key,subkey:subkey)");
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "FlatMap", "Unique(({key1,key2}))");
}

Y_UNIT_TEST(UniqueOverWideFlow) {
    const auto s = R"((
    (let res (DataSink 'result))
    (let list (AsList
        (AsStruct '('key (String '4)) '('subkey (String 'c)) '('value (String 'x)))
        (AsStruct '('key (String '1)) '('subkey (String 'b)) '('value (String 'y)))
        (AsStruct '('key (String '4)) '('subkey (String 'b)) '('value (String 'z)))
    ))
    (let list (AssumeUnique list '('key 'subkey) '('value)))
    (let list (FlatMap list (lambda '(item) (block '(
        (let res (ExpandMap (ToFlow (Just item)) (lambda '(m)
            (Member m 'key)
            (Member m 'key)
            (Member m 'subkey)
            (Member m 'value)
        )))
        (let res (WideMap res (lambda '(m0 m1 m2 m3) m0 m2 m3 m1)))
        (let res (NarrowMap res (lambda '(m0 m1 m2 m3)
            (AsStruct
                '('p.key1 m0)
                '('p.key2 m3)
                '('p.subkey m1)
                '('value m2)
            )
        )))
        (return (Map res (lambda '(row) (DivePrefixMembers row '('p.)))))
    )))))
    (let world (Write! world res (Key) (Collect list) '()))
    (let world (Commit! world res))
    (return world)
))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TPartOfUniqueConstraintNode>(exprRoot, "NarrowMap", "PartOfUnique(p.key1:key,p.key2:key,p.subkey:subkey,value:value)");
    CheckConstraint<TPartOfUniqueConstraintNode>(exprRoot, "Map", "PartOfUnique(key1:key,key2:key,subkey:subkey)");
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "FlatMap", "Unique(({key1,key2},subkey))");
}

Y_UNIT_TEST(UniqueExOverWideFlow) {
    const auto s = R"((
    (let res (DataSink 'result))
    (let list (AsList
        (AsStruct '('key (String '4)) '('subkey (String 'c)) '('value (String 'v)))
        (AsStruct '('key (String '1)) '('subkey (String 'd)) '('value (String 'v)))
        (AsStruct '('key (String '3)) '('subkey (String 'b)) '('value (String 'v)))
    ))
    (let list (AssumeUnique list))
    (let list (FlatMap list (lambda '(item) (block '(
        (let res (ExpandMap (ToFlow (Just item)) (lambda '(m)
            (Member m 'key)
            (Member m 'key)
            (Member m 'subkey)
            (Member m 'value)
        )))
        (let res (WideMap res (lambda '(m0 m1 m2 m3) (AsStruct '('xxx m0) '('yyy m2)) '(m1 m3))))
        (let res (WideMap res (lambda '(s0 t1) '((Member s0 'xxx) (Nth t1 '1)) (ReplaceMember s0 'xxx (Nth t1 '0)))))
        (let res (NarrowMap res (lambda '(t0 s1) (AddMember (AddMember s1 'one (Nth t0 '1)) 'two (Nth t0 '0)))))
        (return (Collect res))
    )))))
    (let world (Write! world res (Key) (LazyList list) '()))
    (let world (Commit! world res))
    (return world)
))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "LazyList", "Unique((one,{two,xxx},yyy))");
}

Y_UNIT_TEST(UniqueNarrowCast) {
    const auto s = R"((
            (let res (DataSink 'result))
            (let list (AsList
                (AsStruct '('key (String '4)) '('subkey (String 'c)) '('value (String 'x)))
                (AsStruct '('key (String '1)) '('subkey (String 'b)) '('value (String 'y)))
                (AsStruct '('key (String '4)) '('subkey (String 'b)) '('value (String 'z)))
            ))
            (let list (AssumeUnique list '('key 'subkey)))
            (let list (Map list (lambda '(item)
                (SafeCast item (StructType '('key (DataType 'String)) '('value (DataType 'String))))
            )))
            (let world (Write! world res (Key) list '()))
            (let world (Commit! world res))
            (return world)
        ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "Map", "");
}

Y_UNIT_TEST(Distinct) {
    const auto s = R"((
    (let res (DataSink 'result))
    (let list (AsList
        (AsStruct '('key (String '4)) '('subkey (String 'c)) '('value (String 'x)))
        (AsStruct '('key (String '1)) '('subkey (String 'b)) '('value (String 'y)))
        (AsStruct '('key (String '4)) '('subkey (String 'b)) '('value (String 'z)))
    ))
    (let list (AssumeDistinct list '('key 'subkey) '('value)))
    (let list (FlatMap list (lambda '(item) (block '(
        (let res (Map (Just item) (lambda '(m)
            (AsStruct
                '('key1 (Member m 'key))
                '('key2 (Member m 'key))
                '('subkey (Member m 'subkey))
                '('value (Member m 'value))
            )
        )))
        (let res (Map res (lambda '(m)
            (AsStruct
                '('p.key1 (Member m 'key1))
                '('p.key2 (Member m 'key2))
                '('p.subkey (Member m 'subkey))
                '('value (Member m 'value))
            )
        )))
        (return res)
    )))))
    (let world (Write! world res (Key) (Take list (Uint64 '2)) '()))
    (let world (Commit! world res))
    (return world)
))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "Take", "Distinct(({p.key1,p.key2},p.subkey)(value))");
}

Y_UNIT_TEST(DistinctOverTuple) {
    const auto s = R"((
    (let res (DataSink 'result))
    (let list (AsList
        (AsStruct '('key (String '4)) '('subkey (String 'c)) '('value (String 'm)))
        (AsStruct '('key (String '1)) '('subkey (String 'b)) '('value (String 'm)))
        (AsStruct '('key (String '3)) '('subkey (String 'b)) '('value (String 'n)))
    ))
    (let list (AssumeDistinct list '('key) '('subkey 'value)))
    (let list (FlatMap list (lambda '(item) (block '(
        (let res (Map (Just item) (lambda '(m)
            '(
                (Member m 'key)
                (Member m 'key)
                (Member m 'subkey)
                (Member m 'value)
            )
        )))
        (let res (Map res (lambda '(m)
            (AsStruct
                '('p.key1 (Nth m '0))
                '('p.key2 (Nth m '1))
                '('p.subkey (Nth m '2))
                '('value (Nth m '3))
            )
        )))
        (return (Just (DivePrefixMembers (Unwrap res) '('p.))))
    )))))
    (let world (Write! world res (Key) list '()))
    (let world (Commit! world res))
    (return world)
))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TPartOfDistinctConstraintNode>(exprRoot, "Unwrap", "PartOfDistinct(p.key1:key,p.key2:key,p.subkey:subkey,value:value)");
    CheckConstraint<TPartOfDistinctConstraintNode>(exprRoot, "DivePrefixMembers", "PartOfDistinct(key1:key,key2:key,subkey:subkey)");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "FlatMap", "Distinct(({key1,key2}))");
}

Y_UNIT_TEST(DistinctOverWideFlow) {
    const auto s = R"((
    (let res (DataSink 'result))
    (let list (AsList
        (AsStruct '('key (String '4)) '('subkey (String 'c)) '('value (String 'x)))
        (AsStruct '('key (String '1)) '('subkey (String 'b)) '('value (String 'y)))
        (AsStruct '('key (String '4)) '('subkey (String 'b)) '('value (String 'z)))
    ))
    (let list (AssumeDistinct list '('key 'subkey) '('value)))
    (let list (FlatMap list (lambda '(item) (block '(
        (let res (ExpandMap (ToFlow (Just item)) (lambda '(m)
            (Member m 'key)
            (Member m 'key)
            (Member m 'subkey)
            (Member m 'value)
        )))
        (let res (WideMap res (lambda '(m0 m1 m2 m3) m0 m2 m3 m1)))
        (let res (NarrowMap res (lambda '(m0 m1 m2 m3)
            (AsStruct
                '('p.key1 m0)
                '('p.key2 m3)
                '('p.subkey m1)
                '('value m2)
            )
        )))
        (return (Map res (lambda '(row) (DivePrefixMembers row '('p.)))))
    )))))
    (let world (Write! world res (Key) (Collect list) '()))
    (let world (Commit! world res))
    (return world)
))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TPartOfDistinctConstraintNode>(exprRoot, "NarrowMap", "PartOfDistinct(p.key1:key,p.key2:key,p.subkey:subkey,value:value)");
    CheckConstraint<TPartOfDistinctConstraintNode>(exprRoot, "Map", "PartOfDistinct(key1:key,key2:key,subkey:subkey)");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "FlatMap", "Distinct(({key1,key2},subkey))");
}

Y_UNIT_TEST(DistinctExOverWideFlow) {
    const auto s = R"((
    (let res (DataSink 'result))
    (let list (AsList
        (AsStruct '('key (String '4)) '('subkey (String 'c)) '('value (String 'v)))
        (AsStruct '('key (String '1)) '('subkey (String 'd)) '('value (String 'v)))
        (AsStruct '('key (String '3)) '('subkey (String 'b)) '('value (String 'v)))
    ))
    (let list (AssumeDistinct list))
    (let list (FlatMap list (lambda '(item) (block '(
        (let res (ExpandMap (ToFlow (Just item)) (lambda '(m)
            (Member m 'key)
            (Member m 'key)
            (Member m 'subkey)
            (Member m 'value)
        )))
        (let res (WideMap res (lambda '(m0 m1 m2 m3) (AsStruct '('xxx m0) '('yyy m2)) '(m1 m3))))
        (let res (WideMap res (lambda '(s0 t1) '((Member s0 'xxx) (Nth t1 '1)) (ReplaceMember s0 'xxx (Nth t1 '0)))))
        (let res (NarrowMap res (lambda '(t0 s1) (AddMember (AddMember s1 'one (Nth t0 '1)) 'two (Nth t0 '0)))))
        (return (Collect res))
    )))))
    (let world (Write! world res (Key) (LazyList list) '()))
    (let world (Commit! world res))
    (return world)
))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "LazyList", "Distinct((one,{two,xxx},yyy))");
}

Y_UNIT_TEST(PartitionsByKeysEmptyConstraint) {
    for (const bool emptyInput : {false, true}) {
        for (const bool emptyHandler : {false, true}) {
            const TString query = TStringBuilder() << R"((
                (let input )" << (emptyInput ? "(List (ListType (DataType 'Int32)))" : "(AsList (Int32 '1))")
                                                   << R"()
                (let result (PartitionsByKeys input (lambda '(item) item) (Void) (Void)
                    (lambda '(items) )" << (emptyHandler ? "(List (ListType (DataType 'String)))" : "(AsList (String 'result))")
                                                   << R"()))
                (let sink (DataSink 'result))
                (let world (Write! world sink (Key) result '()))
                (return (Commit! world sink))
            ))";
            TExprContext ctx;
            const auto root = ParseAndAnnotate(query, ctx, {.ConfigureTypes = EnableFixedPartitionsByKeysAndLMapBehavior});
            CheckConstraint<TEmptyConstraintNode>(root, "PartitionsByKeys", emptyInput || emptyHandler ? "Empty" : "");
        }
    }
}

Y_UNIT_TEST(PartitionsByKeysEmptyInput) {
    const TStringBuf query = R"((
        (let input (EmptyIterator (FlowType (DataType 'Int32))))
        (let result (PartitionsByKeys input (lambda '(item) item) (Void) (Void)
            (lambda '(items) (ToFlow (AsList (String 'result))))))
        (let sink (DataSink 'result))
        (let world (Write! world sink (Key) (Collect result) '()))
        (return (Commit! world sink))
    ))";
    for (const bool optimize : {false, true}) {
        TExprContext ctx;
        const auto root = ParseAndAnnotate(query, ctx, {.ConfigureTypes = EnableFixedPartitionsByKeysAndLMapBehavior, .EnableOptimization = optimize});
        const auto write = FindNode(root, [](const TExprNode::TPtr& node) { return node->IsCallable("ResWrite!"); });
        UNIT_ASSERT(write);
        CheckConstraint<TEmptyConstraintNode>(*write->Child(3), "Empty");
        UNIT_ASSERT_VALUES_EQUAL(bool(FindNode(root, [](const TExprNode::TPtr& node) {
                                     return node->IsCallable("PartitionsByKeys");
                                 })), !optimize);
    }
}

Y_UNIT_TEST(PartitionsByKeysPreservesVariantConstraints) {
    for (const bool peephole : {false, true}) {
        for (const TStringBuf partition : {
                 "(PartitionsByKeys input (lambda '(item) (Int32 '0)) (Void) (Void) (lambda '(items) (Take items (Uint64 '1))))",
                 "(Chopper (ToFlow input) (lambda '(item) (Int32 '0)) (lambda '(key item) (Bool 'false)) (lambda '(key items) (Take items (Uint64 '1))))"}) {
            const TString query = TStringBuilder() << R"((
                (let list (AssumeDistinct (AssumeUnique
                    (Unpickle (ListType (StructType '('key (DataType 'Int32))))
                        (Pickle (AsList (AsStruct '('key (Int32 '1)))))) '('key)) '('key)))
                (let input (Mux '(list list)))
                (let result )" << partition << R"()
                (let sink (DataSink 'result))
                (let world (Write! world sink (Key) (Collect result) '()))
                (return (Commit! world sink))
            ))";
            TExprContext ctx;
            const auto root = ParseAndAnnotate(query, ctx, {.ConfigureTypes = EnableFixedPartitionsByKeysAndLMapBehavior, .EnablePeephole = peephole});
            CheckConstraint<TMultiConstraintNode>(root, "Collect", "Multi(0:{Distinct((key)),Unique((key))},1:{Distinct((key)),Unique((key))})");
        }
    }
}

Y_UNIT_TEST(PartitionByKeyEmptyInput) {
    for (const auto input : {"rows", "(Iterator rows)", "(ToFlow rows)"}) {
        for (const bool empty : {true, false}) {
            const auto rows = empty ? "(List (ListType (DataType 'Int32)))" : "(AsList (Int32 '1))";
            const auto program = Sprintf(R"((
                (let rows %s)
                (let result (PartitionByKey %s (lambda '(x) x) (Void) (Void)
                    (lambda '(groups) (AsList (Int32 '42)))))
                (let sink (DataSink 'result))
                (let world (Write! world sink (Key) (Collect result) '()))
                (return (Commit! world sink))
            ))", rows, input);
            TExprContext exprCtx;
            const auto exprRoot = ParseAndAnnotate(program, exprCtx);
            CheckConstraint<TEmptyConstraintNode>(exprRoot, "PartitionByKey", empty ? "Empty" : "");
        }
    }
}

Y_UNIT_TEST(ChopperIndependentHandlerPreservesUnique) {
    const TStringBuf query = R"((
        (let input (Unpickle (ListType (DataType 'Int32)) (Pickle (AsList (Int32 '1) (Int32 '2)))))
        (let rows (AssumeUnique (AsList (AsStruct '('key (Int32 '42)))) '('key)))
        (let count (Unpickle (DataType 'Uint64) (Pickle (Uint64 '2))))
        (let result (Chopper (Take (ToFlow input) count) (lambda '(item) (Int32 '0))
            (lambda '(key item) (Bool 'false)) (lambda '(key group) (ToFlow rows))))
        (let sink (DataSink 'result))
        (let world (Write! world sink (Key) (Collect result) '()))
        (return (Commit! world sink))
    ))";
    for (const bool optimize : {false, true}) {
        TExprContext ctx;
        const auto root = ParseAndAnnotate(query, ctx, {.ConfigureTypes = EnableFixedPartitionsByKeysAndLMapBehavior, .EnableOptimization = optimize});
        CheckConstraint<TUniqueConstraintNode>(root, "Collect", "Unique((key))");
    }
}

Y_UNIT_TEST(PartitionsByKeysIndependentHandlerConstraints) {
    for (const bool peephole : {false, true}) {
        const TStringBuf query = R"((
            (let input (Unpickle (ListType (DataType 'Int32)) (Pickle (AsList (Int32 '1) (Int32 '2)))))
            (let rows (AssumeDistinct (AssumeUnique
                (Unpickle (ListType (StructType '('key (DataType 'Int32))))
                    (Pickle (AsList (AsStruct '('key (Int32 '42)))))) '('key)) '('key)))
            (let result (PartitionsByKeys input (lambda '(item) (Int32 '0)) (Void) (Void) (lambda '(items) rows)))
            (let sink (DataSink 'result))
            (let world (Write! world sink (Key) (Collect result) '()))
            (return (Commit! world sink))
        ))";
        TExprContext ctx;
        const auto root = ParseAndAnnotate(query, ctx, {.ConfigureTypes = EnableFixedPartitionsByKeysAndLMapBehavior, .EnablePeephole = peephole});
        CheckConstraint<TDistinctConstraintNode>(root, "Collect", "Distinct((key))");
        CheckConstraint<TUniqueConstraintNode>(root, "Collect", "Unique((key))");
    }
}

Y_UNIT_TEST(PartitionsByKeysIndependentHandlerVariantConstraints) {
    for (const bool peephole : {false, true}) {
        const TStringBuf query = R"((
            (let input (Unpickle (ListType (DataType 'Int32)) (Pickle (AsList (Int32 '1) (Int32 '2)))))
            (let rows (AssumeDistinct (AssumeUnique
                (Unpickle (ListType (StructType '('key (DataType 'Int32))))
                    (Pickle (AsList (AsStruct '('key (Int32 '42)))))) '('key)) '('key)))
            (let result (PartitionsByKeys input (lambda '(item) (Int32 '0)) (Void) (Void)
                (lambda '(items) (Mux '(rows rows)))))
            (let sink (DataSink 'result))
            (let world (Write! world sink (Key) (Collect result) '()))
            (return (Commit! world sink))
        ))";
        TExprContext ctx;
        const auto root = ParseAndAnnotate(query, ctx, {.ConfigureTypes = EnableFixedPartitionsByKeysAndLMapBehavior, .EnablePeephole = peephole});
        CheckConstraint<TMultiConstraintNode>(root, "Collect", "Multi(0:{Distinct((key)),Unique((key))},1:{Distinct((key)),Unique((key))})");
    }
}

Y_UNIT_TEST(BlockEmptyConstraint) {
    for (const bool empty : {false, true}) {
        const TString query = TStringBuilder() << R"((
            (let input )" << (empty ? "(List (ListType (DataType 'Int32)))" : "(AsList (Int32 '1))")
                                               << R"()
            (let result (Block (lambda '(parent) (Collect (ToFlow input (DependsOn parent))))))
            (let sink (DataSink 'result))
            (let world (Write! world sink (Key) result '()))
            (return (Commit! world sink))
        ))";
        TExprContext ctx;
        const auto root = ParseAndAnnotate(query, ctx);
        CheckConstraint<TEmptyConstraintNode>(root, "Block", empty ? "Empty" : "");
    }
}

void CheckWideChopperSingleGroupConstraints(TStringBuf keys, TStringBuf keyArgs) {
    for (const TStringBuf chop : {"false", "true"}) {
        const TString query = TStringBuilder() << R"((
            (let list (AssumeDistinct (AssumeUnique
                (Unpickle (ListType (StructType '('key (DataType 'Int32))))
                    (Pickle (AsList (AsStruct '('key (Int32 '1)))))) '('key)) '('key)))
            (let input (ExpandMap (ToFlow list) (lambda '(item) (Member item 'key))))
            (let result (WideChopper input (lambda '(item) )"
                                               << keys << R"()
                (lambda '()" << keyArgs << " item) (Bool '"
                                               << chop
                                               << R"())
                (lambda '()" << keyArgs << R"( items) (Take items (Uint64 '1)))))
            (let sink (DataSink 'result))
            (let world (Write! world sink (Key)
                (Collect (NarrowMap result (lambda '(item) (AsStruct '('key item))))) '()))
            (return (Commit! world sink))
        ))";
        TExprContext ctx;
        const auto root = ParseAndAnnotate(query, ctx);
        CheckConstraint<TDistinctConstraintNode>(root, "Collect", chop == "false" ? "Distinct((key))" : "");
        CheckConstraint<TUniqueConstraintNode>(root, "Collect", chop == "false" ? "Unique((key))" : "");
    }
}

Y_UNIT_TEST(WideChopperSingleGroupConstraints) {
    CheckWideChopperSingleGroupConstraints("item", "key");
}

Y_UNIT_TEST(WideChopperSingleGroupConstraintsWithoutKeys) {
    CheckWideChopperSingleGroupConstraints("", "");
}

Y_UNIT_TEST(WideChopperSingleGroupConstraintsWithMultipleKeys) {
    CheckWideChopperSingleGroupConstraints("item (Int32 '0)", "key1 key2");
}

Y_UNIT_TEST(Condense1OverGroupedSessionStarts) {
    const auto check = [](TStringBuf resetStart, TStringBuf extraSwitch, bool explicitGrouping) {
        const TString query = TStringBuilder() << R"((
            (let res (DataSink 'result))
            (let rows (AsList
                (AsStruct '('p (Int32 '0)) '('t (Int32 '1)))
                (AsStruct '('p (Int32 '0)) '('t (Int32 '1)))
                (AsStruct '('p (Int32 '1)) '('t (Int32 '2)))
                (AsStruct '('p (Int32 '0)) '('t (Int32 '3)))))
            (let grouped (AssumeChopped rows '('p) '('t)))
            (let sessions (Chain1Map grouped
                (lambda '(row) '(row (Member row 't)))
                (lambda '(row prev) (If
                    (AggrNotEquals (Member row 'p) (Member (Nth prev '0) 'p))
                    '(row )" << resetStart << R"()
                    '(row (If (AggrEquals (Member row 't) (Int32 '2)) (Member row 't) (Nth prev '1)))))))
            )" << (explicitGrouping ? "(let sessions (AssumeChopped sessions '('('0 'p)) '('1)))" : "")
                                               << R"(
            (let result (Condense1 sessions
                (lambda '(item) (AsStruct '('p (Member (Nth item '0) 'p)) '('s (Nth item '1))))
                (lambda '(item state) (Or
                    (AggrNotEquals (Member (Nth item '0) 'p) (Member state 'p))
                    (AggrNotEquals (Nth item '1) (Member state 's)) )"
                                               << extraSwitch << R"())
                (lambda '(item state) state)))
            (return (Commit! (Write! world res (Key) result '()) res))
        ))";
        TExprContext ctx;
        const auto root = ParseAndAnnotate(query, ctx);
        CheckConstraint<TUniqueConstraintNode>(root, "Condense1", explicitGrouping ? "Unique((p,s))" : "");
        CheckConstraint<TDistinctConstraintNode>(root, "Condense1", explicitGrouping ? "Distinct((p,s))" : "");
    };
    check("(Member row 't)", "", true);
    check("(Member row 't)", "", false);
    check("(Nth prev '1)", "", false);
    check("(Member row 't)", "(Bool 'true)", false);
}

Y_UNIT_TEST(PartitionsByKeysWithCondense1) {
    const auto s = R"(
(
    (let res (DataSink 'result))
    (let list (AsList
        (AsStruct '('key (Just (String '4))) '('subkey (Just (String 'c))) '('value (Just (String 'x))))
        (AsStruct '('key (Just (String '1))) '('subkey (Just (String 'b))) '('value (Just (String 'y))))
        (AsStruct '('key (Just (String '4))) '('subkey (Just (String 'b))) '('value (Just (String 'z))))
    ))
    (let extractor (lambda '(item) '((Member item 'key) (Member item 'subkey))))
    (let aggr (PartitionsByKeys list extractor (Void) (Void)
        (lambda '(stream) (Condense1 stream (lambda '(row) row)
            (lambda '(row state) (IsKeySwitch row state extractor extractor))
            (lambda '(row state) (AsStruct '('key (Member row 'key)) '('subkey (Member row 'subkey)) '('value (Coalesce (Member row 'value) (Member state 'value)))))
        ))
    ))
    (let world (Write! world res (Key) (Skip aggr (Uint64 '1)) '()))
    (let world (Commit! world res))
    (return world)
)
    )";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "Skip", "Unique((key,subkey))");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "Skip", "Distinct((key,subkey))");
}

Y_UNIT_TEST(PartitionsByKeysWithCondense1AndStablePickle) {
    const auto s = R"(
(
    (let res (DataSink 'result))
    (let list (AsList
        (AsStruct '('key (Just (String '4))) '('subkey (Just (String 'c))) '('value (Just (String 'x))))
        (AsStruct '('key (Just (String '1))) '('subkey (Just (String 'b))) '('value (Just (String 'y))))
        (AsStruct '('key (Just (String '4))) '('subkey (Just (String 'b))) '('value (Just (String 'z))))
    ))
    (let extractor (lambda '(item) '((Member item 'key) (StablePickle(Member item 'subkey)))))
    (let aggr (PartitionsByKeys list extractor (Void) (Void)
        (lambda '(stream) (Condense1 stream (lambda '(row) row)
            (lambda '(row state) (IsKeySwitch row state extractor extractor))
            (lambda '(row state) (AsStruct '('key (Member row 'key)) '('subkey (Member row 'subkey)) '('value (Coalesce (Member row 'value) (Member state 'value)))))
        ))
    ))
    (let world (Write! world res (Key) (Skip aggr (Uint64 '1)) '()))
    (let world (Commit! world res))
    (return world)
)
    )";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "Skip", "Unique((key,subkey))");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "Skip", "Distinct((key,subkey))");
}

Y_UNIT_TEST(PartitionsByKeysWithCondense1WithSingleItemTupleKey) {
    const auto s = R"(
(
    (let res (DataSink 'result))
    (let list (AsList
        (AsStruct '('key '((Just (String '4)))) '('subkey (Just (String 'c))) '('value (Just (String 'x))))
        (AsStruct '('key '((Just (String '1)))) '('subkey (Just (String 'b))) '('value (Just (String 'y))))
        (AsStruct '('key '((Just (String '4)))) '('subkey (Just (String 'b))) '('value (Just (String 'z))))
    ))
    (let deep (lambda '(row) (Nth (Member row 'key) '0)))
    (let aggr (PartitionsByKeys list (lambda '(item) (Member item 'key)) (Void) (Void)
        (lambda '(stream) (Map (Condense1 stream deep
            (lambda '(row state) (IsKeySwitch row state deep (lambda '(item) item)))
            (lambda '(row state) state)
        )
            (lambda '(item) (AsStruct '('key '(item))))
        ))
    ))
    (let world (Write! world res (Key) (Skip aggr (Uint64 '1)) '()))
    (let world (Commit! world res))
    (return world)
)
    )";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "Skip", "Unique((key))");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "Skip", "Distinct((key))");
}

Y_UNIT_TEST(PartitionsByKeysWithCondense1WithPairItemsTupleKeyAndDuplicateOut) {
    const auto s = R"(
(
    (let res (DataSink 'result))
    (let list (AsList
        (AsStruct '('key '((Just (String '4)) (Just (String '%)))) '('subkey (Just (String 'c))) '('value (Just (String 'x))))
        (AsStruct '('key '((Just (String '1)) (Just (String '€)))) '('subkey (Just (String 'b))) '('value (Just (String 'y))))
        (AsStruct '('key '((Just (String '4)) (Just (String '$)))) '('subkey (Just (String 'b))) '('value (Just (String 'z))))
    ))
    (let extractor (lambda '(row) '((Nth (Member row 'key) '0) (Nth (Member row 'key) '1))))
    (let aggr (PartitionsByKeys list (lambda '(item) (Member item 'key)) (Void) (Void)
        (lambda '(stream) (Map (Condense1 stream extractor
            (lambda '(row state) (IsKeySwitch row state extractor (lambda '(item) item)))
            (lambda '(row state) state)
        )
            (lambda '(item) (AsStruct '('one '(item)) '('two '(item))))
        ))
    ))
    (let world (Write! world res (Key) (Skip aggr (Uint64 '1)) '()))
    (let world (Commit! world res))
    (return world)
)
    )";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "Skip", "Unique(({one,two}))");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "Skip", "Distinct(({one,two}))");
}

Y_UNIT_TEST(ShuffleByKeysWithConstantVisitBranch) {
    for (const bool variant : {true, false}) {
        const auto program = Sprintf(R"((
            (let rows (AsList (String 'value)))
            (let empty (List (ListType (DataType 'String))))
            (let vt (VariantType (TupleType (DataType 'String))))
            (let result (FlatMap (Mux '(rows empty)) (lambda '(item) (block '(
                (let value (Visit item '0 (lambda '(v) (String 'constant)) '1 (lambda '(v) v)))
                (return (ShuffleByKeys (AsList item)
                    (lambda '(key) (String 'key))
                    (lambda '(group) (AsList %s))
                ))
            )))))
            (let sink (DataSink 'result))
            (let world (Write! world sink (Key) result '()))
            (return (Commit! world sink))
        ))", variant ? "(Variant value '0 vt)" : "value");
        TExprContext ctx;
        const auto root = ParseAndAnnotate(program, ctx);
        CheckConstraint<TEmptyConstraintNode>(root, "ShuffleByKeys", "");
        CheckConstraint<TMultiConstraintNode>(root, "ShuffleByKeys", variant ? "Multi(0:{})" : "");
    }
}

Y_UNIT_TEST(ShuffleByKeysInputUnique) {
    const auto s = R"(
(
    (let res (DataSink 'result))
    (let list (AsList
        (AsStruct '('key (Just (String '4))) '('subkey (Just (String 'c))) '('value (Just (String 'x))))
        (AsStruct '('key (Just (String '1))) '('subkey (Just (String 'b))) '('value (Just (String 'y))))
        (AsStruct '('key (Just (String '4))) '('subkey (Just (String 'b))) '('value (Just (String 'z))))
    ))
    (let list (AssumeUnique list '('key) '('subkey)))
    (let list (AssumeDistinct list '('key 'subkey)))
    (let aggr (ShuffleByKeys list
        (lambda '(item) '((Member item 'key) (Member item 'subkey)))
        (lambda '(stream) (Take stream (Uint64 '100)))
    ))
    (let world (Write! world res (Key) (Skip aggr (Uint64 '1)) '()))
    (let world (Commit! world res))
    (return world)
)
    )";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "Skip", "Unique((key)(subkey))");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "Skip", "Distinct((key,subkey))");
}

Y_UNIT_TEST(ShuffleByKeysHandlerUnique) {
    const auto s = R"(
(
    (let res (DataSink 'result))
    (let list (AsList
        (AsStruct '('key (Just (String '4))) '('subkey (Just (String 'c))) '('value (Just (String 'x))))
        (AsStruct '('key (Just (String '1))) '('subkey (Just (String 'b))) '('value (Just (String 'y))))
        (AsStruct '('key (Just (String '4))) '('subkey (Just (String 'b))) '('value (Just (String 'z))))
    ))
    (let list (AssumeUnique list '('key) '('subkey)))
    (let list (AssumeDistinct list '('key 'subkey)))
    (let aggr (ShuffleByKeys list
        (lambda '(item) '((Member item 'key) (Member item 'subkey)))
        (lambda '(stream) (AssumeDistinct (AssumeUnique stream '('key) '('subkey)) '('key 'subkey)))
    ))
    (let world (Write! world res (Key) (Skip aggr (Uint64 '1)) '()))
    (let world (Commit! world res))
    (return world)
)
    )";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "Skip", "Unique((key)(subkey))");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "Skip", "Distinct((key,subkey))");
}

Y_UNIT_TEST(Reverse) {
    const auto s = R"(
(
    (let res (DataSink 'result))
    (let list (AsList
        (AsStruct '('key (Just (String '4))) '('subkey (Just (String 'c))) '('value (Just (String 'x))))
        (AsStruct '('key (Just (String '1))) '('subkey (Just (String 'b))) '('value (Just (String 'y))))
        (AsStruct '('key (Just (String '4))) '('subkey (Just (String 'b))) '('value (Just (String 'z))))
    ))
    (let list (AssumeUnique list '('key) '('subkey)))
    (let list (AssumeDistinct list '('key 'subkey)))
    (let sorted (Sort list '((Bool 'False) (Bool 'True)) (lambda '(item) '((Member item 'key) (Member item 'subkey)))))
    (let reverse (Reverse sorted))
    (let world (Write! world res (Key) reverse '()))
    (let world (Commit! world res))
    (return world)
)
    )";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "Reverse", "Unique((key)(subkey))");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "Reverse", "Distinct((key,subkey))");
    CheckConstraint<TSortedConstraintNode>(exprRoot, "Reverse", "Sorted(key[asc];subkey[desc])");
}

Y_UNIT_TEST(DictItems) {
    const auto s = R"(
(
    (let res (DataSink 'result))
    (let list (AsList
        (AsStruct '('key (Just (String '4))) '('subkey (Just (String 'c))) '('value (Just (String 'x))))
        (AsStruct '('key (Just (String '1))) '('subkey (Just (String 'b))) '('value (Just (String 'y))))
        (AsStruct '('key (Just (String '4))) '('subkey (Just (String 'b))) '('value (Just (String 'z))))
    ))
    (let list (AssumeUnique list '('key) '('subkey)))
    (let list (AssumeDistinct list '('key 'subkey)))
    (let dict (ToDict list (lambda '(item) (Member item 'value)) (lambda '(item) (AsStruct '('k (Member item 'key)) '('s (Member item 'subkey)))) '('One 'Hashed)))
    (let items (Map (DictItems dict) (lambda '(item) (AsStruct '('v (Nth item '0)) '('k (Member (Nth item '1) 'k)) '('s (Member (Nth item '1) 's))))))
    (let world (Write! world res (Key) items '()))
    (let world (Commit! world res))
    (return world)
)
    )";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "Map", "Unique((k)(s)(v))");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "Map", "Distinct((k,s)(v))");
}

Y_UNIT_TEST(DictKeys) {
    const auto s = R"(
(
    (let res (DataSink 'result))
    (let list (AsList
        (AsStruct '('key (Just (String '4))) '('subkey (Just (String 'c))) '('value (Just (String 'x))))
        (AsStruct '('key (Just (String '1))) '('subkey (Just (String 'b))) '('value (Just (String 'y))))
        (AsStruct '('key (Just (String '4))) '('subkey (Just (String 'b))) '('value (Just (String 'z))))
    ))
    (let dict (ToDict list (lambda '(item) (Member item 'value)) (lambda '(item) (AsStruct '('k (Member item 'key)) '('s (Member item 'subkey)))) '('One 'Hashed)))
    (let items (Map (DictKeys dict) (lambda '(row) (AsStruct '('v row)))))
    (let world (Write! world res (Key) items '()))
    (let world (Commit! world res))
    (return world)
)
    )";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "Map", "Unique((v))");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "Map", "Distinct((v))");
}

Y_UNIT_TEST(DictPayloads) {
    const auto s = R"(
(
    (let res (DataSink 'result))
    (let list (AsList
        (AsStruct '('key (Just (String '4))) '('subkey (Just (String 'c))) '('value (Just (String 'x))))
        (AsStruct '('key (Just (String '1))) '('subkey (Just (String 'b))) '('value (Just (String 'y))))
        (AsStruct '('key (Just (String '4))) '('subkey (Just (String 'b))) '('value (Just (String 'z))))
    ))
    (let list (AssumeUnique list '('key) '('subkey)))
    (let list (AssumeDistinct list '('key 'subkey)))
    (let dict (ToDict list (lambda '(item) (Member item 'value)) (lambda '(item) (AsStruct '('k (Member item 'key)) '('s (Member item 'subkey)))) '('One 'Hashed)))
    (let items (DictPayloads dict))
    (let world (Write! world res (Key) items '()))
    (let world (Commit! world res))
    (return world)
)
    )";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "DictPayloads", "Unique((k)(s))");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "DictPayloads", "Distinct((k,s))");
}

Y_UNIT_TEST(GraceJoinInner) {
    const auto s = R"(
(
    (let list1 (AsList
    (AsStruct '('key1 (Int32 '1)) '('subkey1 (Uint8 '0)) '('value1 (String 'A)))
    (AsStruct '('key1 (Int32 '7)) '('subkey1 (Uint8 '0)) '('value1 (String 'B)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '0)) '('value1 (String 'C)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '1)) '('value1 (String 'D)))
    ))

    (let list1 (AssumeUnique list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeDistinct list1 '('key1 'subkey1) '('value1)))

    (let list2 (AsList
    (AsStruct '('key2 (Int32 '9)) '('subkey2 (Uint8 '0)) '('value2 (String 'Z)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '0)) '('value2 (String 'Y)))
    (AsStruct '('key2 (Int32 '3)) '('subkey2 (Uint8 '1)) '('value2 (String 'X)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '1)) '('value2 (String 'W)))
    (AsStruct '('key2 (Int32 '8)) '('subkey2 (Uint8 '1)) '('value2 (String 'V)))
    ))

    (let list2 (AssumeUnique list2 '('key2 'subkey2) '('value2)))
    (let list2 (AssumeDistinct list2 '('key2 'subkey2) '('value2)))

    (let flow1 (ExpandMap (ToFlow list1) (lambda '(item) (Member item 'key1) (Member item 'subkey1) (Member item 'value1))))
    (let flow2 (ExpandMap (ToFlow list2) (lambda '(item) (Member item 'key2) (Member item 'subkey2) (Member item 'value2))))

    (let join (GraceJoinCore flow1 flow2 'Inner '('0 '1) '('0 '1) '('0 '0 '2 '1) '('0 '2 '1 '3 '2 '4) '() '() '()))
    (let list (Collect (NarrowMap join (lambda '(lk lv rk rs rv) (AsStruct '('lk lk) '('lv lv) '('rk rk) '('rs rs) '('rv rv))))))

    (let res (DataSink 'result))
    (let world (Write! world res (Key) list '()))

    (let world (Commit! world res))
    (return world)
)
        )";
    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "Collect", "Unique((lv)(rk,rs)(rv))");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "Collect", "Distinct((lv)(rk,rs)(rv))");
}

Y_UNIT_TEST(GraceJoinLeft) {
    const auto s = R"(
(
    (let list1 (AsList
    (AsStruct '('key1 (Int32 '1)) '('subkey1 (Uint8 '0)) '('value1 (String 'A)))
    (AsStruct '('key1 (Int32 '7)) '('subkey1 (Uint8 '0)) '('value1 (String 'B)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '0)) '('value1 (String 'C)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '1)) '('value1 (String 'D)))
    ))

    (let list1 (AssumeUnique list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeDistinct list1 '('key1 'subkey1) '('value1)))

    (let list2 (AsList
    (AsStruct '('key2 (Int32 '9)) '('subkey2 (Uint8 '0)) '('value2 (String 'Z)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '0)) '('value2 (String 'Y)))
    (AsStruct '('key2 (Int32 '3)) '('subkey2 (Uint8 '1)) '('value2 (String 'X)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '1)) '('value2 (String 'W)))
    (AsStruct '('key2 (Int32 '8)) '('subkey2 (Uint8 '1)) '('value2 (String 'V)))
    ))

    (let list2 (AssumeUnique list2 '('key2 'subkey2) '('value2)))
    (let list2 (AssumeDistinct list2 '('key2 'subkey2) '('value2)))

    (let flow1 (ExpandMap (ToFlow list1) (lambda '(item) (Member item 'key1) (Member item 'subkey1) (Member item 'value1))))
    (let flow2 (ExpandMap (ToFlow list2) (lambda '(item) (Member item 'key2) (Member item 'subkey2) (Member item 'value2))))

    (let join (GraceJoinCore flow1 flow2 'Left '('0 '1) '('0 '1) '('0 '0 '2 '1) '('0 '2 '1 '3 '2 '4) '() '() '()))
    (let list (Collect (NarrowMap join (lambda '(lk lv rk rs rv) (AsStruct '('lk lk) '('lv lv) '('rk rk) '('rs rs) '('rv rv))))))

    (let res (DataSink 'result))
    (let world (Write! world res (Key) list '()))

    (let world (Commit! world res))
    (return world)
)
        )";
    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "Collect", "Unique((lv)(rk,rs)(rv))");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "Collect", "Distinct((lv))");
}

Y_UNIT_TEST(GraceJoinFull) {
    const auto s = R"(
(
    (let list1 (AsList
    (AsStruct '('key1 (Int32 '1)) '('subkey1 (Uint8 '0)) '('value1 (String 'A)))
    (AsStruct '('key1 (Int32 '7)) '('subkey1 (Uint8 '0)) '('value1 (String 'B)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '0)) '('value1 (String 'C)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '1)) '('value1 (String 'D)))
    ))

    (let list1 (AssumeUnique list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeDistinct list1 '('key1 'subkey1) '('value1)))

    (let list2 (AsList
    (AsStruct '('key2 (Int32 '9)) '('subkey2 (Uint8 '0)) '('value2 (String 'Z)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '0)) '('value2 (String 'Y)))
    (AsStruct '('key2 (Int32 '3)) '('subkey2 (Uint8 '1)) '('value2 (String 'X)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '1)) '('value2 (String 'W)))
    (AsStruct '('key2 (Int32 '8)) '('subkey2 (Uint8 '1)) '('value2 (String 'V)))
    ))

    (let list2 (AssumeUnique list2 '('key2 'subkey2) '('value2)))
    (let list2 (AssumeDistinct list2 '('key2 'subkey2) '('value2)))

    (let flow1 (ExpandMap (ToFlow list1) (lambda '(item) (Member item 'key1) (Member item 'subkey1) (Member item 'value1))))
    (let flow2 (ExpandMap (ToFlow list2) (lambda '(item) (Member item 'key2) (Member item 'subkey2) (Member item 'value2))))

    (let join (GraceJoinCore flow1 flow2 'Full '('0 '1) '('0 '1) '('0 '0 '2 '1) '('0 '2 '1 '3 '2 '4) '() '() '()))
    (let list (Collect (NarrowMap join (lambda '(lk lv rk rs rv) (AsStruct '('lk lk) '('lv lv) '('rk rk) '('rs rs) '('rv rv))))))

    (let res (DataSink 'result))
    (let world (Write! world res (Key) list '()))

    (let world (Commit! world res))
    (return world)
)
        )";
    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "Collect", "Unique((lv)(rk,rs)(rv))");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "Collect", "");
}

Y_UNIT_TEST(GraceJoinRight) {
    const auto s = R"(
(
    (let list1 (AsList
    (AsStruct '('key1 (Int32 '1)) '('subkey1 (Uint8 '0)) '('value1 (String 'A)))
    (AsStruct '('key1 (Int32 '7)) '('subkey1 (Uint8 '0)) '('value1 (String 'B)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '0)) '('value1 (String 'C)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '1)) '('value1 (String 'D)))
    ))

    (let list1 (AssumeUnique list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeDistinct list1 '('key1 'subkey1) '('value1)))

    (let list2 (AsList
    (AsStruct '('key2 (Int32 '9)) '('subkey2 (Uint8 '0)) '('value2 (String 'Z)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '0)) '('value2 (String 'Y)))
    (AsStruct '('key2 (Int32 '3)) '('subkey2 (Uint8 '1)) '('value2 (String 'X)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '1)) '('value2 (String 'W)))
    (AsStruct '('key2 (Int32 '8)) '('subkey2 (Uint8 '1)) '('value2 (String 'V)))
    ))

    (let list2 (AssumeUnique list2 '('key2 'subkey2) '('value2)))
    (let list2 (AssumeDistinct list2 '('key2 'subkey2) '('value2)))

    (let flow1 (ExpandMap (ToFlow list1) (lambda '(item) (Member item 'key1) (Member item 'subkey1) (Member item 'value1))))
    (let flow2 (ExpandMap (ToFlow list2) (lambda '(item) (Member item 'key2) (Member item 'subkey2) (Member item 'value2))))

    (let join (GraceJoinCore flow1 flow2 'Right '('0 '1) '('0 '1) '('0 '0 '2 '1) '('0 '2 '1 '3 '2 '4) '() '() '()))
    (let list (Collect (NarrowMap join (lambda '(lk lv rk rs rv) (AsStruct '('lk lk) '('lv lv) '('rk rk) '('rs rs) '('rv rv))))))

    (let res (DataSink 'result))
    (let world (Write! world res (Key) list '()))

    (let world (Commit! world res))
    (return world)
)
        )";
    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "Collect", "Unique((lv)(rk,rs)(rv))");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "Collect", "Distinct((rk,rs)(rv))");
}

Y_UNIT_TEST(GraceJoinExclusion) {
    const auto s = R"(
(
    (let list1 (AsList
    (AsStruct '('key1 (Int32 '1)) '('subkey1 (Uint8 '0)) '('value1 (String 'A)))
    (AsStruct '('key1 (Int32 '7)) '('subkey1 (Uint8 '0)) '('value1 (String 'B)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '0)) '('value1 (String 'C)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '1)) '('value1 (String 'D)))
    ))

    (let list1 (AssumeUnique list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeDistinct list1 '('key1 'subkey1) '('value1)))

    (let list2 (AsList
    (AsStruct '('key2 (Int32 '9)) '('subkey2 (Uint8 '0)) '('value2 (String 'Z)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '0)) '('value2 (String 'Y)))
    (AsStruct '('key2 (Int32 '3)) '('subkey2 (Uint8 '1)) '('value2 (String 'X)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '1)) '('value2 (String 'W)))
    (AsStruct '('key2 (Int32 '8)) '('subkey2 (Uint8 '1)) '('value2 (String 'V)))
    ))

    (let list2 (AssumeUnique list2 '('key2 'subkey2) '('value2)))
    (let list2 (AssumeDistinct list2 '('key2 'subkey2) '('value2)))

    (let flow1 (ExpandMap (ToFlow list1) (lambda '(item) (Member item 'key1) (Member item 'subkey1) (Member item 'value1))))
    (let flow2 (ExpandMap (ToFlow list2) (lambda '(item) (Member item 'key2) (Member item 'subkey2) (Member item 'value2))))

    (let join (GraceJoinCore flow1 flow2 'Exclusion '('0 '1) '('0 '1) '('0 '0 '2 '1) '('0 '2 '1 '3 '2 '4) '() '() '()))
    (let list (Collect (NarrowMap join (lambda '(lk lv rk rs rv) (AsStruct '('lk lk) '('lv lv) '('rk rk) '('rs rs) '('rv rv))))))

    (let res (DataSink 'result))
    (let world (Write! world res (Key) list '()))

    (let world (Commit! world res))
    (return world)
)
        )";
    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "Collect", "Unique((lv)(rk,rs)(rv))");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "Collect", "");
}

Y_UNIT_TEST(GraceJoinLeftSemi) {
    const auto s = R"(
(
    (let list1 (AsList
    (AsStruct '('key1 (Int32 '1)) '('subkey1 (Uint8 '0)) '('value1 (String 'A)))
    (AsStruct '('key1 (Int32 '7)) '('subkey1 (Uint8 '0)) '('value1 (String 'B)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '0)) '('value1 (String 'C)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '1)) '('value1 (String 'D)))
    ))

    (let list1 (AssumeUnique list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeDistinct list1 '('key1 'subkey1) '('value1)))

    (let list2 (AsList
    (AsStruct '('key2 (Int32 '9)) '('subkey2 (Uint8 '0)) '('value2 (String 'Z)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '0)) '('value2 (String 'Y)))
    (AsStruct '('key2 (Int32 '3)) '('subkey2 (Uint8 '1)) '('value2 (String 'X)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '1)) '('value2 (String 'W)))
    (AsStruct '('key2 (Int32 '8)) '('subkey2 (Uint8 '1)) '('value2 (String 'V)))
    ))

    (let list2 (AssumeUnique list2 '('key2 'subkey2) '('value2)))
    (let list2 (AssumeDistinct list2 '('key2 'subkey2) '('value2)))

    (let flow1 (ExpandMap (ToFlow list1) (lambda '(item) (Member item 'key1) (Member item 'subkey1) (Member item 'value1))))
    (let flow2 (ExpandMap (ToFlow list2) (lambda '(item) (Member item 'key2) (Member item 'subkey2) (Member item 'value2))))

    (let join (GraceJoinCore flow1 flow2 'LeftSemi '('0 '1) '('0 '1) '('0 '2 '1 '1 '2 '0) '() '() '() '()))
    (let list (Collect (NarrowMap join (lambda '(lv ls lk) (AsStruct '('lk lk) '('lv lv) '('ls ls))))))

    (let res (DataSink 'result))
    (let world (Write! world res (Key) list '()))

    (let world (Commit! world res))
    (return world)
)
        )";
    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "Collect", "Unique((lk,ls)(lv))");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "Collect", "Distinct((lk,ls)(lv))");
}

Y_UNIT_TEST(GraceJoinLeftOnly) {
    const auto s = R"(
(
    (let list1 (AsList
    (AsStruct '('key1 (Int32 '1)) '('subkey1 (Uint8 '0)) '('value1 (String 'A)))
    (AsStruct '('key1 (Int32 '7)) '('subkey1 (Uint8 '0)) '('value1 (String 'B)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '0)) '('value1 (String 'C)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '1)) '('value1 (String 'D)))
    ))

    (let list1 (AssumeUnique list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeDistinct list1 '('key1 'subkey1) '('value1)))

    (let list2 (AsList
    (AsStruct '('key2 (Int32 '9)) '('subkey2 (Uint8 '0)) '('value2 (String 'Z)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '0)) '('value2 (String 'Y)))
    (AsStruct '('key2 (Int32 '3)) '('subkey2 (Uint8 '1)) '('value2 (String 'X)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '1)) '('value2 (String 'W)))
    (AsStruct '('key2 (Int32 '8)) '('subkey2 (Uint8 '1)) '('value2 (String 'V)))
    ))

    (let list2 (AssumeUnique list2 '('key2 'subkey2) '('value2)))
    (let list2 (AssumeDistinct list2 '('key2 'subkey2) '('value2)))

    (let flow1 (ExpandMap (ToFlow list1) (lambda '(item) (Member item 'key1) (Member item 'subkey1) (Member item 'value1))))
    (let flow2 (ExpandMap (ToFlow list2) (lambda '(item) (Member item 'key2) (Member item 'subkey2) (Member item 'value2))))

    (let join (GraceJoinCore flow1 flow2 'LeftOnly '('0 '1) '('0 '1) '('0 '1 '2 '0) '() '() '() '()))
    (let list (Collect (NarrowMap join (lambda '(lv lk) (AsStruct '('lk lk) '('lv lv))))))

    (let res (DataSink 'result))
    (let world (Write! world res (Key) list '()))

    (let world (Commit! world res))
    (return world)
)
        )";
    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "Collect", "Unique((lv))");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "Collect", "Distinct((lv))");
}

Y_UNIT_TEST(GraceJoinRightOnly) {
    const auto s = R"(
(
    (let list1 (AsList
    (AsStruct '('key1 (Int32 '1)) '('subkey1 (Uint8 '0)) '('value1 (String 'A)))
    (AsStruct '('key1 (Int32 '7)) '('subkey1 (Uint8 '0)) '('value1 (String 'B)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '0)) '('value1 (String 'C)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '1)) '('value1 (String 'D)))
    ))

    (let list1 (AssumeUnique list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeDistinct list1 '('key1 'subkey1) '('value1)))

    (let list2 (AsList
    (AsStruct '('key2 (Int32 '9)) '('subkey2 (Uint8 '0)) '('value2 (String 'Z)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '0)) '('value2 (String 'Y)))
    (AsStruct '('key2 (Int32 '3)) '('subkey2 (Uint8 '1)) '('value2 (String 'X)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '1)) '('value2 (String 'W)))
    (AsStruct '('key2 (Int32 '8)) '('subkey2 (Uint8 '1)) '('value2 (String 'V)))
    ))

    (let list2 (AssumeUnique list2 '('key2 'subkey2) '('value2)))
    (let list2 (AssumeDistinct list2 '('key2 'subkey2) '('value2)))

    (let flow1 (ExpandMap (ToFlow list1) (lambda '(item) (Member item 'key1) (Member item 'subkey1) (Member item 'value1))))
    (let flow2 (ExpandMap (ToFlow list2) (lambda '(item) (Member item 'key2) (Member item 'subkey2) (Member item 'value2))))

    (let join (GraceJoinCore flow1 flow2 'RightOnly '('0 '1) '('0 '1) '() '('0 '2 '1 '1 '2 '0) '() '() '()))
    (let list (Collect (NarrowMap join (lambda '(rv rs rk) (AsStruct '('rk rk) '('rv rv) '('rs rs))))))

    (let res (DataSink 'result))
    (let world (Write! world res (Key) list '()))

    (let world (Commit! world res))
    (return world)
)
        )";
    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "Collect", "Unique((rk,rs)(rv))");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "Collect", "Distinct((rk,rs)(rv))");
}

Y_UNIT_TEST(GraceJoinRightSemi) {
    const auto s = R"(
(
    (let list1 (AsList
    (AsStruct '('key1 (Int32 '1)) '('subkey1 (Uint8 '0)) '('value1 (String 'A)))
    (AsStruct '('key1 (Int32 '7)) '('subkey1 (Uint8 '0)) '('value1 (String 'B)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '0)) '('value1 (String 'C)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '1)) '('value1 (String 'D)))
    ))

    (let list1 (AssumeUnique list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeDistinct list1 '('key1 'subkey1) '('value1)))

    (let list2 (AsList
    (AsStruct '('key2 (Int32 '9)) '('subkey2 (Uint8 '0)) '('value2 (String 'Z)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '0)) '('value2 (String 'Y)))
    (AsStruct '('key2 (Int32 '3)) '('subkey2 (Uint8 '1)) '('value2 (String 'X)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '1)) '('value2 (String 'W)))
    (AsStruct '('key2 (Int32 '8)) '('subkey2 (Uint8 '1)) '('value2 (String 'V)))
    ))

    (let list2 (AssumeUnique list2 '('key2 'subkey2) '('value2)))
    (let list2 (AssumeDistinct list2 '('key2 'subkey2) '('value2)))

    (let flow1 (ExpandMap (ToFlow list1) (lambda '(item) (Member item 'key1) (Member item 'subkey1) (Member item 'value1))))
    (let flow2 (ExpandMap (ToFlow list2) (lambda '(item) (Member item 'key2) (Member item 'subkey2) (Member item 'value2))))

    (let join (GraceJoinCore flow1 flow2 'RightSemi '('0 '1) '('0 '1) '() '('0 '1 '2 '0) '() '() '()))
    (let list (Collect (NarrowMap join (lambda '(rv rk) (AsStruct '('rk rk) '('rv rv))))))

    (let res (DataSink 'result))
    (let world (Write! world res (Key) list '()))

    (let world (Commit! world res))
    (return world)
)
        )";
    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "Collect", "Unique((rv))");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "Collect", "Distinct((rv))");
}

Y_UNIT_TEST(GraceJoinInnerBothAny) {
    const auto s = R"(
(
    (let list1 (AsList
    (AsStruct '('key1 (Int32 '1)) '('subkey1 (Uint8 '1)) '('value1 (String 'A)))
    (AsStruct '('key1 (Int32 '7)) '('subkey1 (Uint8 '2)) '('value1 (String 'B)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '3)) '('value1 (String 'C)))
    (AsStruct '('key1 (Int32 '8)) '('subkey1 (Uint8 '4)) '('value1 (String 'D)))
    ))

    (let list1 (AssumeUnique list1 '('key1) '('value1)))
    (let list1 (AssumeDistinct list1 '('subkey1) '('value1)))

    (let list2 (AsList
    (AsStruct '('key2 (Int32 '0)) '('subkey2 (Uint8 '2)) '('value2 (String 'Z)))
    (AsStruct '('key2 (Int32 '0)) '('subkey2 (Uint8 '2)) '('value2 (String 'Y)))
    (AsStruct '('key2 (Int32 '0)) '('subkey2 (Uint8 '3)) '('value2 (String 'X)))
    (AsStruct '('key2 (Int32 '3)) '('subkey2 (Uint8 '3)) '('value2 (String 'W)))
    (AsStruct '('key2 (Int32 '3)) '('subkey2 (Uint8 '3)) '('value2 (String 'V)))
    ))

    (let list2 (AssumeUnique list2 '('key2 'value2)))
    (let list2 (AssumeDistinct list2 '('subkey2 'value2)))

    (let flow1 (ExpandMap (ToFlow list1) (lambda '(item) (Member item 'key1) (Member item 'subkey1) (Member item 'value1))))
    (let flow2 (ExpandMap (ToFlow list2) (lambda '(item) (Member item 'key2) (Member item 'subkey2) (Member item 'value2))))

    (let join (GraceJoinCore flow1 flow2 'Inner '('0 '1) '('0 '1) '('0 '0 '1 '1 '2 '2) '('0 '3 '1 '4 '2 '5) '() '() '('LeftAny 'RightAny)))
    (let list (Collect (NarrowMap join (lambda '(lk ls lv rk rs rv) (AsStruct '('lk lk) '('ls ls) '('lv lv) '('rk rk) '('rs rs) '('rv rv))))))

    (let res (DataSink 'result))
    (let world (Write! world res (Key) list '()))

    (let world (Commit! world res))
    (return world)
)
        )";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "Collect", "Unique((lk)(lv)(rk,rv))");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "Collect", "Distinct((ls)(lv)(rs,rv))");
}

Y_UNIT_TEST(MapJoinInnerOne) {
    const auto s = R"(
(
    (let list1 (AsList
    (AsStruct '('key1 (Int32 '1)) '('subkey1 (Uint8 '0)) '('value1 (String 'A)))
    (AsStruct '('key1 (Int32 '7)) '('subkey1 (Uint8 '0)) '('value1 (String 'B)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '0)) '('value1 (String 'C)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '1)) '('value1 (String 'D)))
    ))

    (let list1 (AssumeUnique list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeDistinct list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeConstraints list1 '"{\"Streaming\" = [\"key1\"]}"))

    (let list2 (AsList
    (AsStruct '('key2 (Int32 '9)) '('subkey2 (Uint8 '0)) '('value2 (String 'Z)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '0)) '('value2 (String 'Y)))
    (AsStruct '('key2 (Int32 '3)) '('subkey2 (Uint8 '1)) '('value2 (String 'X)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '1)) '('value2 (String 'W)))
    (AsStruct '('key2 (Int32 '8)) '('subkey2 (Uint8 '1)) '('value2 (String 'V)))
    ))

    (let list2 (AssumeUnique list2 '('key2 'subkey2) '('value2)))
    (let list2 (AssumeDistinct list2 '('key2 'subkey2) '('value2)))

    (let dict (ToDict list2 (lambda '(item) '((Member item 'key2) (Member item 'subkey2))) (lambda '(item) '((Member item 'subkey2) (Member item 'value2))) '('One 'Hashed)))

    (let join (MapJoinCore (ToFlow list1) dict 'Inner '('key1 'subkey1) '('key2 'subkey2) '('key1 'key 'subkey1 'subkey 'value1 'value) '('0 's '1 'v) '() '()))
    (let list (Collect join))

    (let res (DataSink 'result))
    (let world (Write! world res (Key) list '()))

    (let world (Commit! world res))
    (return world)
)
        )";
    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "Collect", "Unique((key,subkey)(v)(value))");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "Collect", "Distinct((key,subkey)(v)(value))");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "Collect", "Streaming(key)");
}

Y_UNIT_TEST(MapJoinInnerMany) {
    const auto s = R"(
(
    (let list1 (AsList
    (AsStruct '('key1 (Int32 '1)) '('subkey1 (Uint8 '0)) '('value1 (String 'A)))
    (AsStruct '('key1 (Int32 '7)) '('subkey1 (Uint8 '0)) '('value1 (String 'B)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '0)) '('value1 (String 'C)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '1)) '('value1 (String 'D)))
    ))

    (let list1 (AssumeUnique list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeDistinct list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeConstraints list1 '"{\"Streaming\" = [\"key1\"]}"))

    (let list2 (AsList
    (AsStruct '('key2 (Int32 '9)) '('subkey2 (Uint8 '0)) '('value2 (String 'Z)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '0)) '('value2 (String 'Y)))
    (AsStruct '('key2 (Int32 '3)) '('subkey2 (Uint8 '1)) '('value2 (String 'X)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '1)) '('value2 (String 'W)))
    (AsStruct '('key2 (Int32 '8)) '('subkey2 (Uint8 '1)) '('value2 (String 'V)))
    ))

    (let list2 (AssumeUnique list2 '('key2 'subkey2) '('value2)))
    (let list2 (AssumeDistinct list2 '('key2 'subkey2) '('value2)))

    (let dict (ToDict list2 (lambda '(item) '((Member item 'key2) (Member item 'subkey2))) (lambda '(item) '((Member item 'subkey2) (Member item 'value2))) '('Many 'Hashed)))

    (let join (MapJoinCore (ToFlow list1) dict 'Inner '('key1 'subkey1) '('key2 'subkey2) '('key1 'key 'subkey1 'subkey 'value1 'value) '('0 's '1 'v) '() '()))
    (let list (Collect join))

    (let res (DataSink 'result))
    (let world (Write! world res (Key) list '()))

    (let world (Commit! world res))
    (return world)
)
        )";
    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "Collect", "");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "Collect", "");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "Collect", "Streaming(key)");
}

Y_UNIT_TEST(MapJoinLeftOne) {
    const auto s = R"(
(
    (let list1 (AsList
    (AsStruct '('key1 (Int32 '1)) '('subkey1 (Uint8 '0)) '('value1 (String 'A)))
    (AsStruct '('key1 (Int32 '7)) '('subkey1 (Uint8 '0)) '('value1 (String 'B)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '0)) '('value1 (String 'C)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '1)) '('value1 (String 'D)))
    ))

    (let list1 (AssumeUnique list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeDistinct list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeConstraints list1 '"{\"Streaming\" = [\"key1\"]}"))

    (let list2 (AsList
    (AsStruct '('key2 (Int32 '9)) '('subkey2 (Uint8 '0)) '('value2 (String 'Z)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '0)) '('value2 (String 'Y)))
    (AsStruct '('key2 (Int32 '3)) '('subkey2 (Uint8 '1)) '('value2 (String 'X)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '1)) '('value2 (String 'W)))
    (AsStruct '('key2 (Int32 '8)) '('subkey2 (Uint8 '1)) '('value2 (String 'V)))
    ))

    (let list2 (AssumeUnique list2 '('key2 'subkey2) '('value2)))
    (let list2 (AssumeDistinct list2 '('key2 'subkey2) '('value2)))

    (let dict (ToDict list2 (lambda '(item) '((Member item 'key2) (Member item 'subkey2))) (lambda '(item) '((Member item 'subkey2) (Member item 'value2))) '('One 'Hashed)))

    (let join (MapJoinCore (ToFlow list1) dict 'Left '('key1 'subkey1) '('key2 'subkey2) '('key1 'key 'subkey1 'subkey 'value1 'value) '('0 's '1 'v) '() '()))
    (let list (Collect join))

    (let res (DataSink 'result))
    (let world (Write! world res (Key) list '()))

    (let world (Commit! world res))
    (return world)
)
        )";
    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "Collect", "Unique((key,subkey)(v)(value))");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "Collect", "Distinct((key,subkey)(value))");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "Collect", "Streaming(key)");
}

Y_UNIT_TEST(MapJoinLeftMany) {
    const auto s = R"(
(
    (let list1 (AsList
    (AsStruct '('key1 (Int32 '1)) '('subkey1 (Uint8 '0)) '('value1 (String 'A)))
    (AsStruct '('key1 (Int32 '7)) '('subkey1 (Uint8 '0)) '('value1 (String 'B)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '0)) '('value1 (String 'C)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '1)) '('value1 (String 'D)))
    ))

    (let list1 (AssumeUnique list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeDistinct list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeConstraints list1 '"{\"Streaming\" = [\"key1\"]}"))

    (let list2 (AsList
    (AsStruct '('key2 (Int32 '9)) '('subkey2 (Uint8 '0)) '('value2 (String 'Z)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '0)) '('value2 (String 'Y)))
    (AsStruct '('key2 (Int32 '3)) '('subkey2 (Uint8 '1)) '('value2 (String 'X)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '1)) '('value2 (String 'W)))
    (AsStruct '('key2 (Int32 '8)) '('subkey2 (Uint8 '1)) '('value2 (String 'V)))
    ))

    (let list2 (AssumeUnique list2 '('key2 'subkey2) '('value2)))
    (let list2 (AssumeDistinct list2 '('key2 'subkey2) '('value2)))

    (let dict (ToDict list2 (lambda '(item) '((Member item 'key2) (Member item 'subkey2))) (lambda '(item) '((Member item 'subkey2) (Member item 'value2))) '('Many 'Hashed)))

    (let join (MapJoinCore (ToFlow list1) dict 'Left '('key1 'subkey1) '('key2 'subkey2) '('key1 'key 'subkey1 'subkey 'value1 'value) '('0 's '1 'v) '() '()))
    (let list (Collect join))

    (let res (DataSink 'result))
    (let world (Write! world res (Key) list '()))

    (let world (Commit! world res))
    (return world)
)
        )";
    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "Collect", "");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "Collect", "");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "Collect", "Streaming(key)");
}

Y_UNIT_TEST(MapJoinLeftSemi) {
    const auto s = R"(
(
    (let list1 (AsList
    (AsStruct '('key1 (Int32 '1)) '('subkey1 (Uint8 '0)) '('value1 (String 'A)))
    (AsStruct '('key1 (Int32 '7)) '('subkey1 (Uint8 '0)) '('value1 (String 'B)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '0)) '('value1 (String 'C)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '1)) '('value1 (String 'D)))
    ))

    (let list1 (AssumeUnique list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeDistinct list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeConstraints list1 '"{\"Streaming\" = [\"key1\"]}"))

    (let list2 (AsList
    (AsStruct '('key2 (Int32 '9)) '('subkey2 (Uint8 '0)) '('value2 (String 'Z)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '0)) '('value2 (String 'Y)))
    (AsStruct '('key2 (Int32 '3)) '('subkey2 (Uint8 '1)) '('value2 (String 'X)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '1)) '('value2 (String 'W)))
    (AsStruct '('key2 (Int32 '8)) '('subkey2 (Uint8 '1)) '('value2 (String 'V)))
    ))

    (let list2 (AssumeUnique list2 '('key2 'subkey2) '('value2)))
    (let list2 (AssumeDistinct list2 '('key2 'subkey2) '('value2)))

    (let dict (ToDict list2 (lambda '(item) '((Member item 'key2) (Member item 'subkey2))) (lambda '(item) '()) '('One 'Hashed)))

    (let join (MapJoinCore (ToFlow list1) dict 'LeftSemi '('key1 'subkey1) '('key2 'subkey2) '('key1 'key 'subkey1 'subkey 'value1 'value) '() '() '()))
    (let list (Collect join))

    (let res (DataSink 'result))
    (let world (Write! world res (Key) list '()))

    (let world (Commit! world res))
    (return world)
)
        )";
    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "Collect", "Unique((key,subkey)(value))");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "Collect", "Distinct((key,subkey)(value))");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "Collect", "Streaming(key)");
}

Y_UNIT_TEST(MapJoinLeftOnly) {
    const auto s = R"(
(
    (let list1 (AsList
    (AsStruct '('key1 (Int32 '1)) '('subkey1 (Uint8 '0)) '('value1 (String 'A)))
    (AsStruct '('key1 (Int32 '7)) '('subkey1 (Uint8 '0)) '('value1 (String 'B)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '0)) '('value1 (String 'C)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '1)) '('value1 (String 'D)))
    ))

    (let list1 (AssumeUnique list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeDistinct list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeConstraints list1 '"{\"Streaming\" = [\"key1\"]}"))

    (let list2 (AsList
    (AsStruct '('key2 (Int32 '9)) '('subkey2 (Uint8 '0)) '('value2 (String 'Z)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '0)) '('value2 (String 'Y)))
    (AsStruct '('key2 (Int32 '3)) '('subkey2 (Uint8 '1)) '('value2 (String 'X)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '1)) '('value2 (String 'W)))
    (AsStruct '('key2 (Int32 '8)) '('subkey2 (Uint8 '1)) '('value2 (String 'V)))
    ))

    (let list2 (AssumeUnique list2 '('key2 'subkey2) '('value2)))
    (let list2 (AssumeDistinct list2 '('key2 'subkey2) '('value2)))

    (let dict (ToDict list2 (lambda '(item) '((Member item 'key2) (Member item 'subkey2))) (lambda '(item) '()) '('One 'Hashed)))

    (let join (MapJoinCore (ToFlow list1) dict 'LeftOnly '('key1 'subkey1) '('key2 'subkey2) '('value1 'value) '() '() '()))
    (let list (Collect join))

    (let res (DataSink 'result))
    (let world (Write! world res (Key) list '()))

    (let world (Commit! world res))
    (return world)
)
        )";
    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "Collect", "Unique((value))");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "Collect", "Distinct((value))");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "Collect", "Streaming");
}

Y_UNIT_TEST(EquiJoinWithRenames) {
    const auto s = R"(
(
    (let list1 (AsList
    (AsStruct '('key1 (Int32 '1)) '('subkey1 (Uint8 '0)) '('value1 (String 'A)))
    (AsStruct '('key1 (Int32 '7)) '('subkey1 (Uint8 '0)) '('value1 (String 'B)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '0)) '('value1 (String 'C)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '1)) '('value1 (String 'D)))
    ))

    (let list1 (AssumeUnique list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeDistinct list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeConstraints list1 '"{\"Streaming\" = [\"key1\"]}"))

    (let list2 (AsList
    (AsStruct '('key2 (Int32 '9)) '('subkey2 (Uint8 '0)) '('value2 (String 'Z)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '0)) '('value2 (String 'Y)))
    (AsStruct '('key2 (Int32 '3)) '('subkey2 (Uint8 '1)) '('value2 (String 'X)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '1)) '('value2 (String 'W)))
    (AsStruct '('key2 (Int32 '8)) '('subkey2 (Uint8 '1)) '('value2 (String 'V)))
    ))

    (let list2 (AssumeUnique list2 '('key2 'subkey2) '('value2)))
    (let list2 (AssumeDistinct list2 '('key2 'subkey2) '('value2)))
    (let list2 (AssumeConstraints list2 '"{\"Streaming\" = [\"key2\"]}"))

    (let join (EquiJoin '(list1 'a) '(list2 'b) '('Inner 'a 'b '('a 'key1 'a 'subkey1) '('b 'key2 'b 'subkey2) '()) '(
        '('rename 'a.key1 'key_1)
        '('rename 'a.key1 'key_2)
        '('rename 'a.subkey1 'subkey_1)
        '('rename 'a.subkey1 'subkey_2)
        '('rename 'a.value1 '"")
        '('rename 'b.key2 '"")
        '('rename 'b.value2 'value_1)
        '('rename 'b.value2 'value_2)
    )))
    (let lazy (LazyList join))

    (let res (DataSink 'result))
    (let world (Write! world res (Key) lazy '()))

    (let world (Commit! world res))
    (return world)
)
        )";
    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "LazyList", "Unique(({key_1,key_2},{subkey_1,subkey_2})({value_1,value_2}))");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "LazyList", "Distinct(({key_1,key_2},{subkey_1,subkey_2})({value_1,value_2}))");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "LazyList", "Streaming(key_1|key_2)");
}

Y_UNIT_TEST(EquiJoinWithPartialRenames) {
    const auto s = R"(
(
    (let list1 (AsList
    (AsStruct '('key1 (Int32 '1)) '('subkey1 (Uint8 '0)) '('value1 (String 'A)))
    (AsStruct '('key1 (Int32 '7)) '('subkey1 (Uint8 '0)) '('value1 (String 'B)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '0)) '('value1 (String 'C)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '1)) '('value1 (String 'D)))
    ))

    (let list1 (AssumeUnique list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeDistinct list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeConstraints list1 '"{\"Streaming\" = [\"key1\"]}"))

    (let list2 (AsList
    (AsStruct '('key2 (Int32 '9)) '('subkey2 (Uint8 '0)) '('value2 (String 'Z)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '0)) '('value2 (String 'Y)))
    (AsStruct '('key2 (Int32 '3)) '('subkey2 (Uint8 '1)) '('value2 (String 'X)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '1)) '('value2 (String 'W)))
    (AsStruct '('key2 (Int32 '8)) '('subkey2 (Uint8 '1)) '('value2 (String 'V)))
    ))

    (let list2 (AssumeUnique list2 '('key2 'subkey2) '('value2)))
    (let list2 (AssumeDistinct list2 '('key2 'subkey2) '('value2)))

    (let join (EquiJoin '(list1 'a) '(list2 'b) '('Left 'a 'b '('a 'key1 'a 'subkey1) '('b 'key2 'b 'subkey2) '()) '(
        '('rename 'a.key1 'key_1)
        '('rename 'a.key1 'key_2)
        '('rename 'a.value1 '"")
        '('rename 'b.key2 '"")
        '('rename 'b.value2 'value)
    )))
    (let lazy (LazyList join))

    (let res (DataSink 'result))
    (let world (Write! world res (Key) lazy '()))

    (let world (Commit! world res))
    (return world)
)
        )";
    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "LazyList", "Unique((a.subkey1,{key_1,key_2})(value))");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "LazyList", "Distinct((a.subkey1,{key_1,key_2}))");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "LazyList", "Streaming(key_1|key_2)");
}

Y_UNIT_TEST(EquiJoinInnerInner) {
    const auto s = R"(
(
    (let list1 (AsList
    (AsStruct '('key1 (Int32 '1)) '('subkey1 (Uint8 '0)) '('value1 (String 'A)))
    (AsStruct '('key1 (Int32 '7)) '('subkey1 (Uint8 '0)) '('value1 (String 'B)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '0)) '('value1 (String 'C)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '1)) '('value1 (String 'D)))
    ))

    (let list1 (AssumeUnique list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeDistinct list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeConstraints list1 '"{\"Streaming\" = [\"key1\"]}"))

    (let list2 (AsList
    (AsStruct '('key2 (Int32 '9)) '('subkey2 (Uint8 '0)) '('value2 (String 'Z)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '0)) '('value2 (String 'Y)))
    (AsStruct '('key2 (Int32 '3)) '('subkey2 (Uint8 '1)) '('value2 (String 'X)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '1)) '('value2 (String 'W)))
    (AsStruct '('key2 (Int32 '8)) '('subkey2 (Uint8 '1)) '('value2 (String 'V)))
    ))

    (let list2 (AssumeUnique list2 '('key2 'subkey2) '('value2)))
    (let list2 (AssumeDistinct list2 '('key2 'subkey2) '('value2)))
    (let list2 (AssumeConstraints list2 '"{\"Streaming\" = [\"key2\"]}"))

    (let list3 (AsList
    (AsStruct '('key3 (Int32 '1)) '('subkey3 (Uint8 '0)) '('value3 (String 'G)))
    (AsStruct '('key3 (Int32 '4)) '('subkey3 (Uint8 '1)) '('value3 (String 'H)))
    (AsStruct '('key3 (Int32 '2)) '('subkey3 (Uint8 '0)) '('value3 (String 'I)))
    (AsStruct '('key3 (Int32 '3)) '('subkey3 (Uint8 '1)) '('value3 (String 'J)))
    (AsStruct '('key3 (Int32 '3)) '('subkey3 (Uint8 '0)) '('value3 (String 'K)))
    ))

    (let list3 (AssumeUnique list3 '('key3 'subkey3) '('value3)))
    (let list3 (AssumeDistinct list3 '('key3 'subkey3) '('value3)))
    (let list3 (AssumeConstraints list3 '"{\"Streaming\" = [\"key3\"]}"))

    (let join (EquiJoin '(list1 'a) '(list2 'b) '(list3 'c) '('Inner '('Inner 'a 'b '('a 'key1 'a 'subkey1) '('b 'key2 'b 'subkey2) '()) 'c '('b 'key2 'b 'subkey2) '('c 'key3 'c 'subkey3) '()) '()))
    (let lazy (LazyList join))

    (let res (DataSink 'result))
    (let world (Write! world res (Key) lazy '()))

    (let world (Commit! world res))
    (return world)
)
        )";
    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "LazyList", "Unique((a.key1,a.subkey1)(a.value1)(b.key2,b.subkey2)(b.value2)(c.key3,c.subkey3)(c.value3))");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "LazyList", "Distinct((a.key1,a.subkey1)(a.value1)(b.key2,b.subkey2)(b.value2)(c.key3,c.subkey3)(c.value3))");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "LazyList", "Streaming(a.key1)");
}

Y_UNIT_TEST(EquiJoinInnerLeft) {
    const auto s = R"(
(
    (let list1 (AsList
    (AsStruct '('key1 (Int32 '1)) '('subkey1 (Uint8 '0)) '('value1 (String 'A)))
    (AsStruct '('key1 (Int32 '7)) '('subkey1 (Uint8 '0)) '('value1 (String 'B)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '0)) '('value1 (String 'C)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '1)) '('value1 (String 'D)))
    ))

    (let list1 (AssumeUnique list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeDistinct list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeConstraints list1 '"{\"Streaming\" = [\"key1\"]}"))

    (let list2 (AsList
    (AsStruct '('key2 (Int32 '9)) '('subkey2 (Uint8 '0)) '('value2 (String 'Z)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '0)) '('value2 (String 'Y)))
    (AsStruct '('key2 (Int32 '3)) '('subkey2 (Uint8 '1)) '('value2 (String 'X)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '1)) '('value2 (String 'W)))
    (AsStruct '('key2 (Int32 '8)) '('subkey2 (Uint8 '1)) '('value2 (String 'V)))
    ))

    (let list2 (AssumeUnique list2 '('key2 'subkey2) '('value2)))
    (let list2 (AssumeDistinct list2 '('key2 'subkey2) '('value2)))

    (let list3 (AsList
    (AsStruct '('key3 (Int32 '1)) '('subkey3 (Uint8 '0)) '('value3 (String 'G)))
    (AsStruct '('key3 (Int32 '4)) '('subkey3 (Uint8 '1)) '('value3 (String 'H)))
    (AsStruct '('key3 (Int32 '2)) '('subkey3 (Uint8 '0)) '('value3 (String 'I)))
    (AsStruct '('key3 (Int32 '3)) '('subkey3 (Uint8 '1)) '('value3 (String 'J)))
    (AsStruct '('key3 (Int32 '3)) '('subkey3 (Uint8 '0)) '('value3 (String 'K)))
    ))

    (let list3 (AssumeUnique list3 '('key3 'subkey3) '('value3)))
    (let list3 (AssumeDistinct list3 '('key3 'subkey3) '('value3)))
    (let list3 (AssumeConstraints list3 '"{\"Streaming\" = [\"key3\"]}"))

    (let join (EquiJoin '(list1 'a) '(list2 'b) '(list3 'c) '('Inner '('Left 'a 'b '('a 'key1 'a 'subkey1) '('b 'key2 'b 'subkey2) '()) 'c '('b 'key2 'b 'subkey2) '('c 'key3 'c 'subkey3) '()) '()))
    (let lazy (LazyList join))

    (let res (DataSink 'result))
    (let world (Write! world res (Key) lazy '()))

    (let world (Commit! world res))
    (return world)
)
        )";
    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "LazyList", "Unique((a.key1,a.subkey1)(a.value1)(b.key2,b.subkey2)(b.value2)(c.key3,c.subkey3)(c.value3))");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "LazyList", "Distinct((a.key1,a.subkey1)(a.value1)(c.key3,c.subkey3)(c.value3))");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "LazyList", "Streaming(a.key1)");
}

Y_UNIT_TEST(EquiJoinInnerRight) {
    const auto s = R"(
(
    (let list1 (AsList
    (AsStruct '('key1 (Int32 '1)) '('subkey1 (Uint8 '0)) '('value1 (String 'A)))
    (AsStruct '('key1 (Int32 '7)) '('subkey1 (Uint8 '0)) '('value1 (String 'B)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '0)) '('value1 (String 'C)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '1)) '('value1 (String 'D)))
    ))

    (let list1 (AssumeUnique list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeDistinct list1 '('key1 'subkey1) '('value1)))

    (let list2 (AsList
    (AsStruct '('key2 (Int32 '9)) '('subkey2 (Uint8 '0)) '('value2 (String 'Z)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '0)) '('value2 (String 'Y)))
    (AsStruct '('key2 (Int32 '3)) '('subkey2 (Uint8 '1)) '('value2 (String 'X)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '1)) '('value2 (String 'W)))
    (AsStruct '('key2 (Int32 '8)) '('subkey2 (Uint8 '1)) '('value2 (String 'V)))
    ))

    (let list2 (AssumeUnique list2 '('key2 'subkey2) '('value2)))
    (let list2 (AssumeDistinct list2 '('key2 'subkey2) '('value2)))
    (let list2 (AssumeConstraints list2 '"{\"Streaming\" = [\"key2\"]}"))

    (let list3 (AsList
    (AsStruct '('key3 (Int32 '1)) '('subkey3 (Uint8 '0)) '('value3 (String 'G)))
    (AsStruct '('key3 (Int32 '4)) '('subkey3 (Uint8 '1)) '('value3 (String 'H)))
    (AsStruct '('key3 (Int32 '2)) '('subkey3 (Uint8 '0)) '('value3 (String 'I)))
    (AsStruct '('key3 (Int32 '3)) '('subkey3 (Uint8 '1)) '('value3 (String 'J)))
    (AsStruct '('key3 (Int32 '3)) '('subkey3 (Uint8 '0)) '('value3 (String 'K)))
    ))

    (let list3 (AssumeUnique list3 '('key3 'subkey3) '('value3)))
    (let list3 (AssumeDistinct list3 '('key3 'subkey3) '('value3)))
    (let list3 (AssumeConstraints list3 '"{\"Streaming\" = [\"key3\"]}"))

    (let join (EquiJoin '(list1 'a) '(list2 'b) '(list3 'c) '('Inner '('Right 'a 'b '('a 'key1 'a 'subkey1) '('b 'key2 'b 'subkey2) '()) 'c '('b 'key2 'b 'subkey2) '('c 'key3 'c 'subkey3) '()) '()))
    (let lazy (LazyList join))

    (let res (DataSink 'result))
    (let world (Write! world res (Key) lazy '()))

    (let world (Commit! world res))
    (return world)
)
        )";
    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "LazyList", "Unique((a.key1,a.subkey1)(a.value1)(b.key2,b.subkey2)(b.value2)(c.key3,c.subkey3)(c.value3))");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "LazyList", "Distinct((b.key2,b.subkey2)(b.value2)(c.key3,c.subkey3)(c.value3))");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "LazyList", "Streaming(b.key2)");
}

Y_UNIT_TEST(EquiJoinInnerFull) {
    const auto s = R"(
(
    (let list1 (AsList
    (AsStruct '('key1 (Int32 '1)) '('subkey1 (Uint8 '0)) '('value1 (String 'A)))
    (AsStruct '('key1 (Int32 '7)) '('subkey1 (Uint8 '0)) '('value1 (String 'B)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '0)) '('value1 (String 'C)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '1)) '('value1 (String 'D)))
    ))

    (let list1 (AssumeUnique list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeDistinct list1 '('key1 'subkey1) '('value1)))

    (let list2 (AsList
    (AsStruct '('key2 (Int32 '9)) '('subkey2 (Uint8 '0)) '('value2 (String 'Z)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '0)) '('value2 (String 'Y)))
    (AsStruct '('key2 (Int32 '3)) '('subkey2 (Uint8 '1)) '('value2 (String 'X)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '1)) '('value2 (String 'W)))
    (AsStruct '('key2 (Int32 '8)) '('subkey2 (Uint8 '1)) '('value2 (String 'V)))
    ))

    (let list2 (AssumeUnique list2 '('key2 'subkey2) '('value2)))
    (let list2 (AssumeDistinct list2 '('key2 'subkey2) '('value2)))

    (let list3 (AsList
    (AsStruct '('key3 (Int32 '1)) '('subkey3 (Uint8 '0)) '('value3 (String 'G)))
    (AsStruct '('key3 (Int32 '4)) '('subkey3 (Uint8 '1)) '('value3 (String 'H)))
    (AsStruct '('key3 (Int32 '2)) '('subkey3 (Uint8 '0)) '('value3 (String 'I)))
    (AsStruct '('key3 (Int32 '3)) '('subkey3 (Uint8 '1)) '('value3 (String 'J)))
    (AsStruct '('key3 (Int32 '3)) '('subkey3 (Uint8 '0)) '('value3 (String 'K)))
    ))

    (let list3 (AssumeUnique list3 '('key3 'subkey3) '('value3)))
    (let list3 (AssumeDistinct list3 '('key3 'subkey3) '('value3)))
    (let list3 (AssumeConstraints list3 '"{\"Streaming\" = [\"key3\"]}"))

    (let join (EquiJoin '(list1 'a) '(list2 'b) '(list3 'c) '('Inner '('Full 'a 'b '('a 'key1 'a 'subkey1) '('b 'key2 'b 'subkey2) '()) 'c '('b 'key2 'b 'subkey2) '('c 'key3 'c 'subkey3) '()) '()))
    (let lazy (LazyList join))

    (let res (DataSink 'result))
    (let world (Write! world res (Key) lazy '()))

    (let world (Commit! world res))
    (return world)
)
        )";
    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "LazyList", "Unique((a.key1,a.subkey1)(a.value1)(b.key2,b.subkey2)(b.value2)(c.key3,c.subkey3)(c.value3))");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "LazyList", "Distinct((c.key3,c.subkey3)(c.value3))");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "LazyList", "Streaming(c.key3)");
}

Y_UNIT_TEST(EquiJoinInnerExclusion) {
    const auto s = R"(
(
    (let list1 (AsList
    (AsStruct '('key1 (Int32 '1)) '('subkey1 (Uint8 '0)) '('value1 (String 'A)))
    (AsStruct '('key1 (Int32 '7)) '('subkey1 (Uint8 '0)) '('value1 (String 'B)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '0)) '('value1 (String 'C)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '1)) '('value1 (String 'D)))
    ))

    (let list1 (AssumeUnique list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeDistinct list1 '('key1 'subkey1) '('value1)))

    (let list2 (AsList
    (AsStruct '('key2 (Int32 '9)) '('subkey2 (Uint8 '0)) '('value2 (String 'Z)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '0)) '('value2 (String 'Y)))
    (AsStruct '('key2 (Int32 '3)) '('subkey2 (Uint8 '1)) '('value2 (String 'X)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '1)) '('value2 (String 'W)))
    (AsStruct '('key2 (Int32 '8)) '('subkey2 (Uint8 '1)) '('value2 (String 'V)))
    ))

    (let list2 (AssumeUnique list2 '('key2 'subkey2) '('value2)))
    (let list2 (AssumeDistinct list2 '('key2 'subkey2) '('value2)))

    (let list3 (AsList
    (AsStruct '('key3 (Int32 '1)) '('subkey3 (Uint8 '0)) '('value3 (String 'G)))
    (AsStruct '('key3 (Int32 '4)) '('subkey3 (Uint8 '1)) '('value3 (String 'H)))
    (AsStruct '('key3 (Int32 '2)) '('subkey3 (Uint8 '0)) '('value3 (String 'I)))
    (AsStruct '('key3 (Int32 '3)) '('subkey3 (Uint8 '1)) '('value3 (String 'J)))
    (AsStruct '('key3 (Int32 '3)) '('subkey3 (Uint8 '0)) '('value3 (String 'K)))
    ))

    (let list3 (AssumeUnique list3 '('key3 'subkey3) '('value3)))
    (let list3 (AssumeDistinct list3 '('key3 'subkey3) '('value3)))
    (let list3 (AssumeConstraints list3 '"{\"Streaming\" = [\"key3\"]}"))

    (let join (EquiJoin '(list1 'a) '(list2 'b) '(list3 'c) '('Inner '('Exclusion 'a 'b '('a 'key1 'a 'subkey1) '('b 'key2 'b 'subkey2) '()) 'c '('b 'key2 'b 'subkey2) '('c 'key3 'c 'subkey3) '()) '()))
    (let lazy (LazyList join))

    (let res (DataSink 'result))
    (let world (Write! world res (Key) lazy '()))

    (let world (Commit! world res))
    (return world)
)
        )";
    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "LazyList", "Unique((a.key1,a.subkey1)(a.value1)(b.key2,b.subkey2)(b.value2)(c.key3,c.subkey3)(c.value3))");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "LazyList", "Distinct((c.key3,c.subkey3)(c.value3))");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "LazyList", "Streaming(c.key3)");
}

Y_UNIT_TEST(EquiJoinInnerLeftOnly) {
    const auto s = R"(
(
    (let list1 (AsList
    (AsStruct '('key1 (Int32 '1)) '('subkey1 (Uint8 '0)) '('value1 (String 'A)))
    (AsStruct '('key1 (Int32 '7)) '('subkey1 (Uint8 '0)) '('value1 (String 'B)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '0)) '('value1 (String 'C)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '1)) '('value1 (String 'D)))
    ))

    (let list1 (AssumeUnique list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeDistinct list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeConstraints list1 '"{\"Streaming\" = [\"key1\"]}"))

    (let list2 (AsList
    (AsStruct '('key2 (Int32 '9)) '('subkey2 (Uint8 '0)) '('value2 (String 'Z)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '0)) '('value2 (String 'Y)))
    (AsStruct '('key2 (Int32 '3)) '('subkey2 (Uint8 '1)) '('value2 (String 'X)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '1)) '('value2 (String 'W)))
    (AsStruct '('key2 (Int32 '8)) '('subkey2 (Uint8 '1)) '('value2 (String 'V)))
    ))

    (let list2 (AssumeUnique list2 '('key2 'subkey2) '('value2)))
    (let list2 (AssumeDistinct list2 '('key2 'subkey2) '('value2)))

    (let list3 (AsList
    (AsStruct '('key3 (Int32 '1)) '('subkey3 (Uint8 '0)) '('value3 (String 'G)))
    (AsStruct '('key3 (Int32 '4)) '('subkey3 (Uint8 '1)) '('value3 (String 'H)))
    (AsStruct '('key3 (Int32 '2)) '('subkey3 (Uint8 '0)) '('value3 (String 'I)))
    (AsStruct '('key3 (Int32 '3)) '('subkey3 (Uint8 '1)) '('value3 (String 'J)))
    (AsStruct '('key3 (Int32 '3)) '('subkey3 (Uint8 '0)) '('value3 (String 'K)))
    ))

    (let list3 (AssumeUnique list3 '('key3 'subkey3) '('value3)))
    (let list3 (AssumeDistinct list3 '('key3 'subkey3) '('value3)))
    (let list3 (AssumeConstraints list3 '"{\"Streaming\" = [\"key3\"]}"))

    (let join (EquiJoin '(list1 'a) '(list2 'b) '(list3 'c) '('Inner '('LeftOnly 'a 'b '('a 'key1 'a 'subkey1) '('b 'key2 'b 'subkey2) '()) 'c '('a 'key1 'a 'subkey1) '('c 'key3 'c 'subkey3) '()) '()))
    (let lazy (LazyList join))

    (let res (DataSink 'result))
    (let world (Write! world res (Key) lazy '()))

    (let world (Commit! world res))
    (return world)
)
        )";
    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "LazyList", "Unique((a.key1,a.subkey1)(a.value1)(c.key3,c.subkey3)(c.value3))");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "LazyList", "Distinct((a.key1,a.subkey1)(a.value1)(c.key3,c.subkey3)(c.value3))");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "LazyList", "Streaming(a.key1)");
}

Y_UNIT_TEST(EquiJoinInnerLeftSemi) {
    const auto s = R"(
(
    (let list1 (AsList
    (AsStruct '('key1 (Int32 '1)) '('subkey1 (Uint8 '0)) '('value1 (String 'A)))
    (AsStruct '('key1 (Int32 '7)) '('subkey1 (Uint8 '0)) '('value1 (String 'B)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '0)) '('value1 (String 'C)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '1)) '('value1 (String 'D)))
    ))

    (let list1 (AssumeUnique list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeDistinct list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeConstraints list1 '"{\"Streaming\" = [\"key1\"]}"))

    (let list2 (AsList
    (AsStruct '('key2 (Int32 '9)) '('subkey2 (Uint8 '0)) '('value2 (String 'Z)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '0)) '('value2 (String 'Y)))
    (AsStruct '('key2 (Int32 '3)) '('subkey2 (Uint8 '1)) '('value2 (String 'X)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '1)) '('value2 (String 'W)))
    (AsStruct '('key2 (Int32 '8)) '('subkey2 (Uint8 '1)) '('value2 (String 'V)))
    ))

    (let list2 (AssumeUnique list2 '('key2 'subkey2) '('value2)))
    (let list2 (AssumeDistinct list2 '('key2 'subkey2) '('value2)))
    (let list2 (AssumeConstraints list2 '"{\"Streaming\" = [\"key2\"]}"))

    (let list3 (AsList
    (AsStruct '('key3 (Int32 '1)) '('subkey3 (Uint8 '0)) '('value3 (String 'G)))
    (AsStruct '('key3 (Int32 '4)) '('subkey3 (Uint8 '1)) '('value3 (String 'H)))
    (AsStruct '('key3 (Int32 '2)) '('subkey3 (Uint8 '0)) '('value3 (String 'I)))
    (AsStruct '('key3 (Int32 '3)) '('subkey3 (Uint8 '1)) '('value3 (String 'J)))
    (AsStruct '('key3 (Int32 '3)) '('subkey3 (Uint8 '0)) '('value3 (String 'K)))
    ))

    (let list3 (AssumeUnique list3 '('key3 'subkey3) '('value3)))
    (let list3 (AssumeDistinct list3 '('key3 'subkey3) '('value3)))
    (let list3 (AssumeConstraints list3 '"{\"Streaming\" = [\"key3\"]}"))

    (let join (EquiJoin '(list1 'a) '(list2 'b) '(list3 'c) '('Inner '('LeftSemi 'a 'b '('a 'key1 'a 'subkey1) '('b 'key2 'b 'subkey2) '()) 'c '('a 'key1 'a 'subkey1) '('c 'key3 'c 'subkey3) '()) '()))
    (let lazy (LazyList join))

    (let res (DataSink 'result))
    (let world (Write! world res (Key) lazy '()))

    (let world (Commit! world res))
    (return world)
)
        )";
    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "LazyList", "Unique((a.key1,a.subkey1)(a.value1)(c.key3,c.subkey3)(c.value3))");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "LazyList", "Distinct((a.key1,a.subkey1)(a.value1)(c.key3,c.subkey3)(c.value3))");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "LazyList", "Streaming(a.key1)");
}

Y_UNIT_TEST(EquiJoinInnerRightOnly) {
    const auto s = R"(
(
    (let list1 (AsList
    (AsStruct '('key1 (Int32 '1)) '('subkey1 (Uint8 '0)) '('value1 (String 'A)))
    (AsStruct '('key1 (Int32 '7)) '('subkey1 (Uint8 '0)) '('value1 (String 'B)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '0)) '('value1 (String 'C)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '1)) '('value1 (String 'D)))
    ))

    (let list1 (AssumeUnique list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeDistinct list1 '('key1 'subkey1) '('value1)))

    (let list2 (AsList
    (AsStruct '('key2 (Int32 '9)) '('subkey2 (Uint8 '0)) '('value2 (String 'Z)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '0)) '('value2 (String 'Y)))
    (AsStruct '('key2 (Int32 '3)) '('subkey2 (Uint8 '1)) '('value2 (String 'X)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '1)) '('value2 (String 'W)))
    (AsStruct '('key2 (Int32 '8)) '('subkey2 (Uint8 '1)) '('value2 (String 'V)))
    ))

    (let list2 (AssumeUnique list2 '('key2 'subkey2) '('value2)))
    (let list2 (AssumeDistinct list2 '('key2 'subkey2) '('value2)))
    (let list2 (AssumeConstraints list2 '"{\"Streaming\" = [\"key2\"]}"))

    (let list3 (AsList
    (AsStruct '('key3 (Int32 '1)) '('subkey3 (Uint8 '0)) '('value3 (String 'G)))
    (AsStruct '('key3 (Int32 '4)) '('subkey3 (Uint8 '1)) '('value3 (String 'H)))
    (AsStruct '('key3 (Int32 '2)) '('subkey3 (Uint8 '0)) '('value3 (String 'I)))
    (AsStruct '('key3 (Int32 '3)) '('subkey3 (Uint8 '1)) '('value3 (String 'J)))
    (AsStruct '('key3 (Int32 '3)) '('subkey3 (Uint8 '0)) '('value3 (String 'K)))
    ))

    (let list3 (AssumeUnique list3 '('key3 'subkey3) '('value3)))
    (let list3 (AssumeDistinct list3 '('key3 'subkey3) '('value3)))
    (let list3 (AssumeConstraints list3 '"{\"Streaming\" = [\"key3\"]}"))

    (let join (EquiJoin '(list1 'a) '(list2 'b) '(list3 'c) '('Inner '('RightOnly 'a 'b '('a 'key1 'a 'subkey1) '('b 'key2 'b 'subkey2) '()) 'c '('b 'key2 'b 'subkey2) '('c 'key3 'c 'subkey3) '()) '()))
    (let lazy (LazyList join))

    (let res (DataSink 'result))
    (let world (Write! world res (Key) lazy '()))

    (let world (Commit! world res))
    (return world)
)
        )";
    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "LazyList", "Unique((b.key2,b.subkey2)(b.value2)(c.key3,c.subkey3)(c.value3))");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "LazyList", "Distinct((b.key2,b.subkey2)(b.value2)(c.key3,c.subkey3)(c.value3))");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "LazyList", "Streaming(b.key2)");
}

Y_UNIT_TEST(EquiJoinInnerRightSemi) {
    const auto s = R"(
(
    (let list1 (AsList
    (AsStruct '('key1 (Int32 '1)) '('subkey1 (Uint8 '0)) '('value1 (String 'A)))
    (AsStruct '('key1 (Int32 '7)) '('subkey1 (Uint8 '0)) '('value1 (String 'B)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '0)) '('value1 (String 'C)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '1)) '('value1 (String 'D)))
    ))

    (let list1 (AssumeUnique list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeDistinct list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeConstraints list1 '"{\"Streaming\" = [\"key1\"]}"))

    (let list2 (AsList
    (AsStruct '('key2 (Int32 '9)) '('subkey2 (Uint8 '0)) '('value2 (String 'Z)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '0)) '('value2 (String 'Y)))
    (AsStruct '('key2 (Int32 '3)) '('subkey2 (Uint8 '1)) '('value2 (String 'X)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '1)) '('value2 (String 'W)))
    (AsStruct '('key2 (Int32 '8)) '('subkey2 (Uint8 '1)) '('value2 (String 'V)))
    ))

    (let list2 (AssumeUnique list2 '('key2 'subkey2) '('value2)))
    (let list2 (AssumeDistinct list2 '('key2 'subkey2) '('value2)))
    (let list2 (AssumeConstraints list2 '"{\"Streaming\" = [\"key2\"]}"))

    (let list3 (AsList
    (AsStruct '('key3 (Int32 '1)) '('subkey3 (Uint8 '0)) '('value3 (String 'G)))
    (AsStruct '('key3 (Int32 '4)) '('subkey3 (Uint8 '1)) '('value3 (String 'H)))
    (AsStruct '('key3 (Int32 '2)) '('subkey3 (Uint8 '0)) '('value3 (String 'I)))
    (AsStruct '('key3 (Int32 '3)) '('subkey3 (Uint8 '1)) '('value3 (String 'J)))
    (AsStruct '('key3 (Int32 '3)) '('subkey3 (Uint8 '0)) '('value3 (String 'K)))
    ))

    (let list3 (AssumeUnique list3 '('key3 'subkey3) '('value3)))
    (let list3 (AssumeDistinct list3 '('key3 'subkey3) '('value3)))
    (let list3 (AssumeConstraints list3 '"{\"Streaming\" = [\"key3\"]}"))

    (let join (EquiJoin '(list1 'a) '(list2 'b) '(list3 'c) '('Inner '('RightSemi 'a 'b '('a 'key1 'a 'subkey1) '('b 'key2 'b 'subkey2) '()) 'c '('b 'key2 'b 'subkey2) '('c 'key3 'c 'subkey3) '()) '()))
    (let lazy (LazyList join))

    (let res (DataSink 'result))
    (let world (Write! world res (Key) lazy '()))

    (let world (Commit! world res))
    (return world)
)
        )";
    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "LazyList", "Unique((b.key2,b.subkey2)(b.value2)(c.key3,c.subkey3)(c.value3))");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "LazyList", "Distinct((b.key2,b.subkey2)(b.value2)(c.key3,c.subkey3)(c.value3))");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "LazyList", "Streaming");
}

Y_UNIT_TEST(EquiJoinLeftInner) {
    const auto s = R"(
(
    (let list1 (AsList
    (AsStruct '('key1 (Int32 '1)) '('subkey1 (Uint8 '0)) '('value1 (String 'A)))
    (AsStruct '('key1 (Int32 '7)) '('subkey1 (Uint8 '0)) '('value1 (String 'B)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '0)) '('value1 (String 'C)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '1)) '('value1 (String 'D)))
    ))

    (let list1 (AssumeUnique list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeDistinct list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeConstraints list1 '"{\"Streaming\" = [\"key1\"]}"))

    (let list2 (AsList
    (AsStruct '('key2 (Int32 '9)) '('subkey2 (Uint8 '0)) '('value2 (String 'Z)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '0)) '('value2 (String 'Y)))
    (AsStruct '('key2 (Int32 '3)) '('subkey2 (Uint8 '1)) '('value2 (String 'X)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '1)) '('value2 (String 'W)))
    (AsStruct '('key2 (Int32 '8)) '('subkey2 (Uint8 '1)) '('value2 (String 'V)))
    ))

    (let list2 (AssumeUnique list2 '('key2 'subkey2) '('value2)))
    (let list2 (AssumeDistinct list2 '('key2 'subkey2) '('value2)))
    (let list2 (AssumeConstraints list2 '"{\"Streaming\" = [\"key2\"]}"))

    (let list3 (AsList
    (AsStruct '('key3 (Int32 '1)) '('subkey3 (Uint8 '0)) '('value3 (String 'G)))
    (AsStruct '('key3 (Int32 '4)) '('subkey3 (Uint8 '1)) '('value3 (String 'H)))
    (AsStruct '('key3 (Int32 '2)) '('subkey3 (Uint8 '0)) '('value3 (String 'I)))
    (AsStruct '('key3 (Int32 '3)) '('subkey3 (Uint8 '1)) '('value3 (String 'J)))
    (AsStruct '('key3 (Int32 '3)) '('subkey3 (Uint8 '0)) '('value3 (String 'K)))
    ))

    (let list3 (AssumeUnique list3 '('key3 'subkey3) '('value3)))
    (let list3 (AssumeDistinct list3 '('key3 'subkey3) '('value3)))

    (let join (EquiJoin '(list1 'a) '(list2 'b) '(list3 'c) '('Left '('Inner 'a 'b '('a 'key1 'a 'subkey1) '('b 'key2 'b 'subkey2) '()) 'c '('b 'key2 'b 'subkey2) '('c 'key3 'c 'subkey3) '()) '()))
    (let lazy (LazyList join))

    (let res (DataSink 'result))
    (let world (Write! world res (Key) lazy '()))

    (let world (Commit! world res))
    (return world)
)
        )";
    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "LazyList", "Distinct((a.key1,a.subkey1)(a.value1)(b.key2,b.subkey2)(b.value2))");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "LazyList", "Streaming(a.key1)");
}

Y_UNIT_TEST(EquiJoinLeftLeft) {
    const auto s = R"(
(
    (let list1 (AsList
    (AsStruct '('key1 (Int32 '1)) '('subkey1 (Uint8 '0)) '('value1 (String 'A)))
    (AsStruct '('key1 (Int32 '7)) '('subkey1 (Uint8 '0)) '('value1 (String 'B)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '0)) '('value1 (String 'C)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '1)) '('value1 (String 'D)))
    ))

    (let list1 (AssumeUnique list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeDistinct list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeConstraints list1 '"{\"Streaming\" = [\"key1\"]}"))

    (let list2 (AsList
    (AsStruct '('key2 (Int32 '9)) '('subkey2 (Uint8 '0)) '('value2 (String 'Z)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '0)) '('value2 (String 'Y)))
    (AsStruct '('key2 (Int32 '3)) '('subkey2 (Uint8 '1)) '('value2 (String 'X)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '1)) '('value2 (String 'W)))
    (AsStruct '('key2 (Int32 '8)) '('subkey2 (Uint8 '1)) '('value2 (String 'V)))
    ))

    (let list2 (AssumeUnique list2 '('key2 'subkey2) '('value2)))
    (let list2 (AssumeDistinct list2 '('key2 'subkey2) '('value2)))

    (let list3 (AsList
    (AsStruct '('key3 (Int32 '1)) '('subkey3 (Uint8 '0)) '('value3 (String 'G)))
    (AsStruct '('key3 (Int32 '4)) '('subkey3 (Uint8 '1)) '('value3 (String 'H)))
    (AsStruct '('key3 (Int32 '2)) '('subkey3 (Uint8 '0)) '('value3 (String 'I)))
    (AsStruct '('key3 (Int32 '3)) '('subkey3 (Uint8 '1)) '('value3 (String 'J)))
    (AsStruct '('key3 (Int32 '3)) '('subkey3 (Uint8 '0)) '('value3 (String 'K)))
    ))

    (let list3 (AssumeUnique list3 '('key3 'subkey3) '('value3)))
    (let list3 (AssumeDistinct list3 '('key3 'subkey3) '('value3)))

    (let join (EquiJoin '(list1 'a) '(list2 'b) '(list3 'c) '('Left '('Left 'a 'b '('a 'key1 'a 'subkey1) '('b 'key2 'b 'subkey2) '()) 'c '('b 'key2 'b 'subkey2) '('c 'key3 'c 'subkey3) '()) '()))
    (let lazy (LazyList join))

    (let res (DataSink 'result))
    (let world (Write! world res (Key) lazy '()))

    (let world (Commit! world res))
    (return world)
)
        )";
    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "LazyList", "Unique((a.key1,a.subkey1)(a.value1)(b.key2,b.subkey2)(b.value2)(c.key3,c.subkey3)(c.value3))");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "LazyList", "Distinct((a.key1,a.subkey1)(a.value1))");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "LazyList", "Streaming(a.key1)");
}

Y_UNIT_TEST(EquiJoinLeftRight) {
    const auto s = R"(
(
    (let list1 (AsList
    (AsStruct '('key1 (Int32 '1)) '('subkey1 (Uint8 '0)) '('value1 (String 'A)))
    (AsStruct '('key1 (Int32 '7)) '('subkey1 (Uint8 '0)) '('value1 (String 'B)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '0)) '('value1 (String 'C)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '1)) '('value1 (String 'D)))
    ))

    (let list1 (AssumeUnique list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeDistinct list1 '('key1 'subkey1) '('value1)))

    (let list2 (AsList
    (AsStruct '('key2 (Int32 '9)) '('subkey2 (Uint8 '0)) '('value2 (String 'Z)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '0)) '('value2 (String 'Y)))
    (AsStruct '('key2 (Int32 '3)) '('subkey2 (Uint8 '1)) '('value2 (String 'X)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '1)) '('value2 (String 'W)))
    (AsStruct '('key2 (Int32 '8)) '('subkey2 (Uint8 '1)) '('value2 (String 'V)))
    ))

    (let list2 (AssumeUnique list2 '('key2 'subkey2) '('value2)))
    (let list2 (AssumeDistinct list2 '('key2 'subkey2) '('value2)))
    (let list2 (AssumeConstraints list2 '"{\"Streaming\" = [\"key2\"]}"))

    (let list3 (AsList
    (AsStruct '('key3 (Int32 '1)) '('subkey3 (Uint8 '0)) '('value3 (String 'G)))
    (AsStruct '('key3 (Int32 '4)) '('subkey3 (Uint8 '1)) '('value3 (String 'H)))
    (AsStruct '('key3 (Int32 '2)) '('subkey3 (Uint8 '0)) '('value3 (String 'I)))
    (AsStruct '('key3 (Int32 '3)) '('subkey3 (Uint8 '1)) '('value3 (String 'J)))
    (AsStruct '('key3 (Int32 '3)) '('subkey3 (Uint8 '0)) '('value3 (String 'K)))
    ))

    (let list3 (AssumeUnique list3 '('key3 'subkey3) '('value3)))
    (let list3 (AssumeDistinct list3 '('key3 'subkey3) '('value3)))

    (let join (EquiJoin '(list1 'a) '(list2 'b) '(list3 'c) '('Left '('Right 'a 'b '('a 'key1 'a 'subkey1) '('b 'key2 'b 'subkey2) '()) 'c '('b 'key2 'b 'subkey2) '('c 'key3 'c 'subkey3) '()) '()))
    (let lazy (LazyList join))

    (let res (DataSink 'result))
    (let world (Write! world res (Key) lazy '()))

    (let world (Commit! world res))
    (return world)
)
        )";
    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "LazyList", "Unique((a.key1,a.subkey1)(a.value1)(b.key2,b.subkey2)(b.value2)(c.key3,c.subkey3)(c.value3))");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "LazyList", "Distinct((b.key2,b.subkey2)(b.value2))");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "LazyList", "Streaming(b.key2)");
}

Y_UNIT_TEST(EquiJoinLeftFull) {
    const auto s = R"(
(
    (let list1 (AsList
    (AsStruct '('key1 (Int32 '1)) '('subkey1 (Uint8 '0)) '('value1 (String 'A)))
    (AsStruct '('key1 (Int32 '7)) '('subkey1 (Uint8 '0)) '('value1 (String 'B)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '0)) '('value1 (String 'C)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '1)) '('value1 (String 'D)))
    ))

    (let list1 (AssumeUnique list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeDistinct list1 '('key1 'subkey1) '('value1)))

    (let list2 (AsList
    (AsStruct '('key2 (Int32 '9)) '('subkey2 (Uint8 '0)) '('value2 (String 'Z)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '0)) '('value2 (String 'Y)))
    (AsStruct '('key2 (Int32 '3)) '('subkey2 (Uint8 '1)) '('value2 (String 'X)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '1)) '('value2 (String 'W)))
    (AsStruct '('key2 (Int32 '8)) '('subkey2 (Uint8 '1)) '('value2 (String 'V)))
    ))

    (let list2 (AssumeUnique list2 '('key2 'subkey2) '('value2)))
    (let list2 (AssumeDistinct list2 '('key2 'subkey2) '('value2)))

    (let list3 (AsList
    (AsStruct '('key3 (Int32 '1)) '('subkey3 (Uint8 '0)) '('value3 (String 'G)))
    (AsStruct '('key3 (Int32 '4)) '('subkey3 (Uint8 '1)) '('value3 (String 'H)))
    (AsStruct '('key3 (Int32 '2)) '('subkey3 (Uint8 '0)) '('value3 (String 'I)))
    (AsStruct '('key3 (Int32 '3)) '('subkey3 (Uint8 '1)) '('value3 (String 'J)))
    (AsStruct '('key3 (Int32 '3)) '('subkey3 (Uint8 '0)) '('value3 (String 'K)))
    ))

    (let list3 (AssumeUnique list3 '('key3 'subkey3) '('value3)))
    (let list3 (AssumeDistinct list3 '('key3 'subkey3) '('value3)))

    (let join (EquiJoin '(list1 'a) '(list2 'b) '(list3 'c) '('Left '('Full 'a 'b '('a 'key1 'a 'subkey1) '('b 'key2 'b 'subkey2) '()) 'c '('b 'key2 'b 'subkey2) '('c 'key3 'c 'subkey3) '()) '()))
    (let lazy (LazyList join))

    (let res (DataSink 'result))
    (let world (Write! world res (Key) lazy '()))

    (let world (Commit! world res))
    (return world)
)
        )";
    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "LazyList", "Unique((a.key1,a.subkey1)(a.value1)(b.key2,b.subkey2)(b.value2)(c.key3,c.subkey3)(c.value3))");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "LazyList", "");
}

Y_UNIT_TEST(EquiJoinLeftExclusion) {
    const auto s = R"(
(
    (let list1 (AsList
    (AsStruct '('key1 (Int32 '1)) '('subkey1 (Uint8 '0)) '('value1 (String 'A)))
    (AsStruct '('key1 (Int32 '7)) '('subkey1 (Uint8 '0)) '('value1 (String 'B)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '0)) '('value1 (String 'C)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '1)) '('value1 (String 'D)))
    ))

    (let list1 (AssumeUnique list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeDistinct list1 '('key1 'subkey1) '('value1)))

    (let list2 (AsList
    (AsStruct '('key2 (Int32 '9)) '('subkey2 (Uint8 '0)) '('value2 (String 'Z)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '0)) '('value2 (String 'Y)))
    (AsStruct '('key2 (Int32 '3)) '('subkey2 (Uint8 '1)) '('value2 (String 'X)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '1)) '('value2 (String 'W)))
    (AsStruct '('key2 (Int32 '8)) '('subkey2 (Uint8 '1)) '('value2 (String 'V)))
    ))

    (let list2 (AssumeUnique list2 '('key2 'subkey2) '('value2)))
    (let list2 (AssumeDistinct list2 '('key2 'subkey2) '('value2)))

    (let list3 (AsList
    (AsStruct '('key3 (Int32 '1)) '('subkey3 (Uint8 '0)) '('value3 (String 'G)))
    (AsStruct '('key3 (Int32 '4)) '('subkey3 (Uint8 '1)) '('value3 (String 'H)))
    (AsStruct '('key3 (Int32 '2)) '('subkey3 (Uint8 '0)) '('value3 (String 'I)))
    (AsStruct '('key3 (Int32 '3)) '('subkey3 (Uint8 '1)) '('value3 (String 'J)))
    (AsStruct '('key3 (Int32 '3)) '('subkey3 (Uint8 '0)) '('value3 (String 'K)))
    ))

    (let list3 (AssumeUnique list3 '('key3 'subkey3) '('value3)))
    (let list3 (AssumeDistinct list3 '('key3 'subkey3) '('value3)))

    (let join (EquiJoin '(list1 'a) '(list2 'b) '(list3 'c) '('Left '('Exclusion 'a 'b '('a 'key1 'a 'subkey1) '('b 'key2 'b 'subkey2) '()) 'c '('b 'key2 'b 'subkey2) '('c 'key3 'c 'subkey3) '()) '()))
    (let lazy (LazyList join))

    (let res (DataSink 'result))
    (let world (Write! world res (Key) lazy '()))

    (let world (Commit! world res))
    (return world)
)
        )";
    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "LazyList", "Unique((a.key1,a.subkey1)(a.value1)(b.key2,b.subkey2)(b.value2)(c.key3,c.subkey3)(c.value3))");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "LazyList", "");
}

Y_UNIT_TEST(EquiJoinLeftLeftOnly) {
    const auto s = R"(
(
    (let list1 (AsList
    (AsStruct '('key1 (Int32 '1)) '('subkey1 (Uint8 '0)) '('value1 (String 'A)))
    (AsStruct '('key1 (Int32 '7)) '('subkey1 (Uint8 '0)) '('value1 (String 'B)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '0)) '('value1 (String 'C)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '1)) '('value1 (String 'D)))
    ))

    (let list1 (AssumeUnique list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeDistinct list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeConstraints list1 '"{\"Streaming\" = [\"key1\"]}"))

    (let list2 (AsList
    (AsStruct '('key2 (Int32 '9)) '('subkey2 (Uint8 '0)) '('value2 (String 'Z)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '0)) '('value2 (String 'Y)))
    (AsStruct '('key2 (Int32 '3)) '('subkey2 (Uint8 '1)) '('value2 (String 'X)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '1)) '('value2 (String 'W)))
    (AsStruct '('key2 (Int32 '8)) '('subkey2 (Uint8 '1)) '('value2 (String 'V)))
    ))

    (let list2 (AssumeUnique list2 '('key2 'subkey2) '('value2)))
    (let list2 (AssumeDistinct list2 '('key2 'subkey2) '('value2)))

    (let list3 (AsList
    (AsStruct '('key3 (Int32 '1)) '('subkey3 (Uint8 '0)) '('value3 (String 'G)))
    (AsStruct '('key3 (Int32 '4)) '('subkey3 (Uint8 '1)) '('value3 (String 'H)))
    (AsStruct '('key3 (Int32 '2)) '('subkey3 (Uint8 '0)) '('value3 (String 'I)))
    (AsStruct '('key3 (Int32 '3)) '('subkey3 (Uint8 '1)) '('value3 (String 'J)))
    (AsStruct '('key3 (Int32 '3)) '('subkey3 (Uint8 '0)) '('value3 (String 'K)))
    ))

    (let list3 (AssumeUnique list3 '('key3 'subkey3) '('value3)))
    (let list3 (AssumeDistinct list3 '('key3 'subkey3) '('value3)))

    (let join (EquiJoin '(list1 'a) '(list2 'b) '(list3 'c) '('Left '('LeftOnly 'a 'b '('a 'key1 'a 'subkey1) '('b 'key2 'b 'subkey2) '()) 'c '('a 'key1 'a 'subkey1) '('c 'key3 'c 'subkey3) '()) '()))
    (let lazy (LazyList join))

    (let res (DataSink 'result))
    (let world (Write! world res (Key) lazy '()))

    (let world (Commit! world res))
    (return world)
)
        )";
    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "LazyList", "Unique((a.key1,a.subkey1)(a.value1)(c.key3,c.subkey3)(c.value3))");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "LazyList", "Distinct((a.key1,a.subkey1)(a.value1))");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "LazyList", "Streaming(a.key1)");
}

Y_UNIT_TEST(EquiJoinLeftLeftSemi) {
    const auto s = R"(
(
    (let list1 (AsList
    (AsStruct '('key1 (Int32 '1)) '('subkey1 (Uint8 '0)) '('value1 (String 'A)))
    (AsStruct '('key1 (Int32 '7)) '('subkey1 (Uint8 '0)) '('value1 (String 'B)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '0)) '('value1 (String 'C)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '1)) '('value1 (String 'D)))
    ))

    (let list1 (AssumeUnique list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeDistinct list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeConstraints list1 '"{\"Streaming\" = [\"key1\"]}"))

    (let list2 (AsList
    (AsStruct '('key2 (Int32 '9)) '('subkey2 (Uint8 '0)) '('value2 (String 'Z)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '0)) '('value2 (String 'Y)))
    (AsStruct '('key2 (Int32 '3)) '('subkey2 (Uint8 '1)) '('value2 (String 'X)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '1)) '('value2 (String 'W)))
    (AsStruct '('key2 (Int32 '8)) '('subkey2 (Uint8 '1)) '('value2 (String 'V)))
    ))

    (let list2 (AssumeUnique list2 '('key2 'subkey2) '('value2)))
    (let list2 (AssumeDistinct list2 '('key2 'subkey2) '('value2)))
    (let list2 (AssumeConstraints list2 '"{\"Streaming\" = [\"key2\"]}"))

    (let list3 (AsList
    (AsStruct '('key3 (Int32 '1)) '('subkey3 (Uint8 '0)) '('value3 (String 'G)))
    (AsStruct '('key3 (Int32 '4)) '('subkey3 (Uint8 '1)) '('value3 (String 'H)))
    (AsStruct '('key3 (Int32 '2)) '('subkey3 (Uint8 '0)) '('value3 (String 'I)))
    (AsStruct '('key3 (Int32 '3)) '('subkey3 (Uint8 '1)) '('value3 (String 'J)))
    (AsStruct '('key3 (Int32 '3)) '('subkey3 (Uint8 '0)) '('value3 (String 'K)))
    ))

    (let list3 (AssumeUnique list3 '('key3 'subkey3) '('value3)))
    (let list3 (AssumeDistinct list3 '('key3 'subkey3) '('value3)))

    (let join (EquiJoin '(list1 'a) '(list2 'b) '(list3 'c) '('Left '('LeftSemi 'a 'b '('a 'key1 'a 'subkey1) '('b 'key2 'b 'subkey2) '()) 'c '('a 'key1 'a 'subkey1) '('c 'key3 'c 'subkey3) '()) '()))
    (let lazy (LazyList join))

    (let res (DataSink 'result))
    (let world (Write! world res (Key) lazy '()))

    (let world (Commit! world res))
    (return world)
)
        )";
    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "LazyList", "Unique((a.key1,a.subkey1)(a.value1)(c.key3,c.subkey3)(c.value3))");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "LazyList", "Distinct((a.key1,a.subkey1)(a.value1))");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "LazyList", "Streaming(a.key1)");
}

Y_UNIT_TEST(EquiJoinLeftRightOnly) {
    const auto s = R"(
(
    (let list1 (AsList
    (AsStruct '('key1 (Int32 '1)) '('subkey1 (Uint8 '0)) '('value1 (String 'A)))
    (AsStruct '('key1 (Int32 '7)) '('subkey1 (Uint8 '0)) '('value1 (String 'B)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '0)) '('value1 (String 'C)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '1)) '('value1 (String 'D)))
    ))

    (let list1 (AssumeUnique list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeDistinct list1 '('key1 'subkey1) '('value1)))

    (let list2 (AsList
    (AsStruct '('key2 (Int32 '9)) '('subkey2 (Uint8 '0)) '('value2 (String 'Z)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '0)) '('value2 (String 'Y)))
    (AsStruct '('key2 (Int32 '3)) '('subkey2 (Uint8 '1)) '('value2 (String 'X)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '1)) '('value2 (String 'W)))
    (AsStruct '('key2 (Int32 '8)) '('subkey2 (Uint8 '1)) '('value2 (String 'V)))
    ))

    (let list2 (AssumeUnique list2 '('key2 'subkey2) '('value2)))
    (let list2 (AssumeDistinct list2 '('key2 'subkey2) '('value2)))
    (let list2 (AssumeConstraints list2 '"{\"Streaming\" = [\"key2\"]}"))

    (let list3 (AsList
    (AsStruct '('key3 (Int32 '1)) '('subkey3 (Uint8 '0)) '('value3 (String 'G)))
    (AsStruct '('key3 (Int32 '4)) '('subkey3 (Uint8 '1)) '('value3 (String 'H)))
    (AsStruct '('key3 (Int32 '2)) '('subkey3 (Uint8 '0)) '('value3 (String 'I)))
    (AsStruct '('key3 (Int32 '3)) '('subkey3 (Uint8 '1)) '('value3 (String 'J)))
    (AsStruct '('key3 (Int32 '3)) '('subkey3 (Uint8 '0)) '('value3 (String 'K)))
    ))

    (let list3 (AssumeUnique list3 '('key3 'subkey3) '('value3)))
    (let list3 (AssumeDistinct list3 '('key3 'subkey3) '('value3)))

    (let join (EquiJoin '(list1 'a) '(list2 'b) '(list3 'c) '('Left '('RightOnly 'a 'b '('a 'key1 'a 'subkey1) '('b 'key2 'b 'subkey2) '()) 'c '('b 'key2 'b 'subkey2) '('c 'key3 'c 'subkey3) '()) '()))
    (let lazy (LazyList join))

    (let res (DataSink 'result))
    (let world (Write! world res (Key) lazy '()))

    (let world (Commit! world res))
    (return world)
)
        )";
    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "LazyList", "Unique((b.key2,b.subkey2)(b.value2)(c.key3,c.subkey3)(c.value3))");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "LazyList", "Distinct((b.key2,b.subkey2)(b.value2))");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "LazyList", "Streaming(b.key2)");
}

Y_UNIT_TEST(EquiJoinLeftRightSemi) {
    const auto s = R"(
(
    (let list1 (AsList
    (AsStruct '('key1 (Int32 '1)) '('subkey1 (Uint8 '0)) '('value1 (String 'A)))
    (AsStruct '('key1 (Int32 '7)) '('subkey1 (Uint8 '0)) '('value1 (String 'B)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '0)) '('value1 (String 'C)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '1)) '('value1 (String 'D)))
    ))

    (let list1 (AssumeUnique list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeDistinct list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeConstraints list1 '"{\"Streaming\" = [\"key1\"]}"))

    (let list2 (AsList
    (AsStruct '('key2 (Int32 '9)) '('subkey2 (Uint8 '0)) '('value2 (String 'Z)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '0)) '('value2 (String 'Y)))
    (AsStruct '('key2 (Int32 '3)) '('subkey2 (Uint8 '1)) '('value2 (String 'X)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '1)) '('value2 (String 'W)))
    (AsStruct '('key2 (Int32 '8)) '('subkey2 (Uint8 '1)) '('value2 (String 'V)))
    ))

    (let list2 (AssumeUnique list2 '('key2 'subkey2) '('value2)))
    (let list2 (AssumeDistinct list2 '('key2 'subkey2) '('value2)))
    (let list2 (AssumeConstraints list2 '"{\"Streaming\" = [\"key2\"]}"))

    (let list3 (AsList
    (AsStruct '('key3 (Int32 '1)) '('subkey3 (Uint8 '0)) '('value3 (String 'G)))
    (AsStruct '('key3 (Int32 '4)) '('subkey3 (Uint8 '1)) '('value3 (String 'H)))
    (AsStruct '('key3 (Int32 '2)) '('subkey3 (Uint8 '0)) '('value3 (String 'I)))
    (AsStruct '('key3 (Int32 '3)) '('subkey3 (Uint8 '1)) '('value3 (String 'J)))
    (AsStruct '('key3 (Int32 '3)) '('subkey3 (Uint8 '0)) '('value3 (String 'K)))
    ))

    (let list3 (AssumeUnique list3 '('key3 'subkey3) '('value3)))
    (let list3 (AssumeDistinct list3 '('key3 'subkey3) '('value3)))

    (let join (EquiJoin '(list1 'a) '(list2 'b) '(list3 'c) '('Left '('RightSemi 'a 'b '('a 'key1 'a 'subkey1) '('b 'key2 'b 'subkey2) '()) 'c '('b 'key2 'b 'subkey2) '('c 'key3 'c 'subkey3) '()) '()))
    (let lazy (LazyList join))

    (let res (DataSink 'result))
    (let world (Write! world res (Key) lazy '()))

    (let world (Commit! world res))
    (return world)
)
        )";
    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "LazyList", "Unique((b.key2,b.subkey2)(b.value2)(c.key3,c.subkey3)(c.value3))");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "LazyList", "Distinct((b.key2,b.subkey2)(b.value2))");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "LazyList", "Streaming");
}

Y_UNIT_TEST(EquiJoinFlatten) {
    const auto s = R"(
(
    (let list1 (AsList
    (AsStruct '('key1 (Int32 '1)) '('subkey1 (Uint8 '0)) '('value1 (String 'A)))
    (AsStruct '('key1 (Int32 '7)) '('subkey1 (Uint8 '0)) '('value1 (String 'B)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '0)) '('value1 (String 'C)))
    (AsStruct '('key1 (Int32 '4)) '('subkey1 (Uint8 '1)) '('value1 (String 'D)))
    ))

    (let list1 (AssumeUnique list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeDistinct list1 '('key1 'subkey1) '('value1)))
    (let list1 (AssumeConstraints list1 '"{\"Streaming\" = [\"key1\"]}"))

    (let list2 (AsList
    (AsStruct '('key2 (Int32 '9)) '('subkey2 (Uint8 '0)) '('value2 (String 'Z)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '0)) '('value2 (String 'Y)))
    (AsStruct '('key2 (Int32 '3)) '('subkey2 (Uint8 '1)) '('value2 (String 'X)))
    (AsStruct '('key2 (Int32 '4)) '('subkey2 (Uint8 '1)) '('value2 (String 'W)))
    (AsStruct '('key2 (Int32 '8)) '('subkey2 (Uint8 '1)) '('value2 (String 'V)))
    ))

    (let list2 (AssumeUnique list2 '('key2 'subkey2) '('value2)))
    (let list2 (AssumeDistinct list2 '('key2 'subkey2) '('value2)))
    (let list2 (AssumeConstraints list2 '"{\"Streaming\" = [\"key2\"]}"))

    (let list3 (AsList
    (AsStruct '('key3 (Int32 '1)) '('subkey3 (Uint8 '0)) '('value3 (String 'G)))
    (AsStruct '('key3 (Int32 '4)) '('subkey3 (Uint8 '1)) '('value3 (String 'H)))
    (AsStruct '('key3 (Int32 '2)) '('subkey3 (Uint8 '0)) '('value3 (String 'I)))
    (AsStruct '('key3 (Int32 '3)) '('subkey3 (Uint8 '1)) '('value3 (String 'J)))
    (AsStruct '('key3 (Int32 '3)) '('subkey3 (Uint8 '0)) '('value3 (String 'K)))
    ))

    (let list3 (AssumeUnique list3 '('key3 'subkey3) '('value3)))
    (let list3 (AssumeDistinct list3 '('key3 'subkey3) '('value3)))
    (let list3 (AssumeConstraints list3 '"{\"Streaming\" = [\"key3\"]}"))

    (let join (EquiJoin '(list1 'a) '(list2 'b) '(list3 'c) '('Inner '('Inner 'a 'b '('a 'key1 'a 'subkey1) '('b 'key2 'b 'subkey2) '()) 'c '('b 'key2 'b 'subkey2) '('c 'key3 'c 'subkey3) '()) '('('flatten))))
    (let lazy (LazyList join))

    (let res (DataSink 'result))
    (let world (Write! world res (Key) lazy '()))

    (let world (Commit! world res))
    (return world)
)
        )";
    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "LazyList", "");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "LazyList", "");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "LazyList", "");
}

Y_UNIT_TEST(HOP) {
    const TStringBuf s = R"((
(let list (AsList
    (AsStruct '('"time" (String '"2024-01-01T00:00:01Z")) '('"user" (Int32 '"1")) '('"data" (Null)))
    (AsStruct '('"time" (String '"2024-01-01T00:00:02Z")) '('"user" (Int32 '"1")) '('"data" (Null)))
    (AsStruct '('"time" (String '"2024-01-01T00:00:03Z")) '('"user" (Int32 '"1")) '('"data" (Null)))
))
(let input (FlatMap list (lambda '(row) (Just (AsStruct '('"data" (Member row '"data")) '('group0 (AsList (Member row '"user"))) '('"time" (Member row '"time")) '('"user" (Member row '"user")))))))
(let keySelector (lambda '(row) '((StablePickle (Member row '"data")) (StablePickle (Member row 'group0)))))
(let sortKeySelector (lambda '(row) (SafeCast (Member row '"time") (OptionalType (DataType 'Timestamp)))))
(let result (PartitionsByKeys input keySelector (Bool 'true) sortKeySelector (lambda '(row) (block '(
    (let interval (Interval '1000000))
    (let map (lambda '(item) (AsStruct)))
    (let reduce (lambda '(lhs rhs) (AsStruct)))
    (let streamingRow (AssumeConstraints (Iterator row) '"{\"Streaming\" = [\"time\"]}"))
    (let hopping (MultiHoppingCore streamingRow keySelector sortKeySelector interval interval interval 'true map reduce map map reduce (lambda '(key state time) (AsStruct '('_yql_time time) '('"data" (Nth key '"0")) '('group0 (Nth key '"1")))) '"0" '"_yql_time"))
    (return (ForwardList (FlatMap hopping (lambda '(row) (Just (AsStruct '('_yql_time (Member row '_yql_time)) '('"data" (Unpickle (NullType) (Member row '"data"))) '('group0 (Unpickle (ListType (DataType 'Int32)) (Member row 'group0)))))))))
)))))

(let res (DataSink 'result))
(let world (Write! world res (Key) result '()))
(return (Commit! world res))
    ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "MultiHoppingCore", "Distinct((data,group0))");
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "MultiHoppingCore", "Unique((data,group0))");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "MultiHoppingCore", "Streaming");
}

Y_UNIT_TEST(HoppingWindow) {
    const TStringBuf s = R"((
(let list (AsList
    (AsStruct '('"time" (Just (String '"2024-01-01T00:00:01Z"))) '('"user" (Int32 '"1")) '('"data" (Null)))
    (AsStruct '('"time" (Just (String '"2024-01-01T00:00:02Z"))) '('"user" (Int32 '"1")) '('"data" (Null)))
    (AsStruct '('"time" (Just (String '"2024-01-01T00:00:03Z"))) '('"user" (Int32 '"1")) '('"data" (Null)))
))
(let input (FlatMap list (lambda '(row) (Just (AsStruct '('"data" (Member row '"data")) '('group0 (AsList (Member row '"user"))) '('"time" (Member row '"time")) '('"user" (Member row '"user")))))))
(let keySelector (lambda '(row) '((StablePickle (Member row '"data")) (StablePickle (Member row 'group0)))))
(let sortKeySelector (lambda '(row) (SafeCast (Member row '"time") (OptionalType (DataType 'Timestamp)))))
(let projectedSortKeySelector (lambda '(row) (IfPresent
    (Member row '"time")
    (lambda '(item) (SafeCast item (OptionalType (DataType 'Timestamp))))
    (Nothing (OptionalType (DataType 'Timestamp)))
)))
(let result (PartitionsByKeys input keySelector (Bool 'true) sortKeySelector (lambda '(row) (block '(
    (let interval (Interval '1000000))
    (let map (lambda '(item) (AsStruct)))
    (let reduce (lambda '(lhs rhs) (AsStruct)))
    (let streamingRow (AssumeConstraints (Iterator row) '"{\"Streaming\" = [\"time\"]}"))
    (let hopping (MultiHoppingCore streamingRow keySelector projectedSortKeySelector interval interval interval 'true map reduce map map reduce (lambda '(key state time) (AsStruct '('_yql_time time) '('"data" (Nth key '"0")) '('group0 (Nth key '"1")))) '"0" 'group0))
    (return (ForwardList (FlatMap hopping (lambda '(row) (Just (AsStruct '('_yql_time (Member row '_yql_time)) '('"data" (Unpickle (NullType) (Member row '"data"))) '('group0 (Unpickle (ListType (DataType 'Int32)) (Member row 'group0)))))))))
)))))

(let res (DataSink 'result))
(let world (Write! world res (Key) result '()))
(return (Commit! world res))
    ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "MultiHoppingCore", "Distinct((data,group0))");
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "MultiHoppingCore", "Unique((data,group0))");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "MultiHoppingCore", "Streaming(group0)");
}

Y_UNIT_TEST(HoppingWindowCascade) {
    const TStringBuf s = R"((
        (let source (AsList
            (AsStruct '('"time" (String '"2024-01-01T00:00:01Z")) '('"user" (Int32 '"1")) '('"data" (Null)))
            (AsStruct '('"time" (String '"2024-01-01T00:00:02Z")) '('"user" (Int32 '"1")) '('"data" (Null)))
            (AsStruct '('"time" (String '"2024-01-01T00:00:03Z")) '('"user" (Int32 '"1")) '('"data" (Null)))
        ))
        (let streaming (AssumeConstraints source '"{\"Streaming\" = #}"))
        (let timeSelector (lambda '(row) (SafeCast (Member row '"time") (OptionalType (DataType 'Timestamp)))))
        (let watermarked (WatermarkGenerator streaming timeSelector '()))

        (let interval (Interval '1000000))
        (let map (lambda '(item) (AsStruct)))
        (let reduce (lambda '(lhs rhs) (AsStruct)))

        (let firstKeySelector (lambda '(row) '((StablePickle (Member row '"data")) (StablePickle (AsList (Member row '"user"))))))
        (let firstHop (MultiHoppingCore (Iterator watermarked) firstKeySelector timeSelector interval interval interval 'true map reduce map map reduce
            (lambda '(key state time) (AsStruct
                '('group0 time)
                '('"data" (Nth key '"0"))
                '('"user" (Nth key '"1"))
            ))
            '"0" 'group0
        ))
        (let firstRenamed (Map (ForwardList firstHop) (lambda '(row) (AsStruct
            '('"time" (Member row 'group0))
            '('"data" (Member row '"data"))
            '('"user" (Member row '"user"))
        ))))

        (let secondKeySelector (lambda '(row) '((Member row '"data") (Member row '"user"))))
        (let secondHop (MultiHoppingCore (Iterator firstRenamed) secondKeySelector timeSelector interval interval interval 'true map reduce map map reduce
            (lambda '(key state time) (AsStruct
                '('group1 time)
                '('"data" (Nth key '"0"))
                '('"user" (Nth key '"1"))
            ))
            '"0" 'group1
        ))
        (let secondRenamed (Map (ForwardList secondHop) (lambda '(row) (AsStruct
            '('"time" (Member row 'group1))
            '('"data" (Member row '"data"))
            '('"user" (Member row '"user"))
        ))))

        (let res (DataSink 'result))
        (let world (Write! world res (Key) secondRenamed '()))
        (return (Commit! world res))
    ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "WatermarkGenerator", "Streaming(time)");
    CheckConstraints<TStreamingConstraintNode>(
        exprRoot,
        "MultiHoppingCore",
        {"Streaming(group1)", "Streaming(group0)"});
    CheckConstraints<TStreamingConstraintNode>(
        exprRoot,
        "Map",
        {"Streaming(time)", "Streaming(time)"});
}

Y_UNIT_TEST(HoppingWindowAfterTimestampCastProjection) {
    const TStringBuf s = R"((
        (let data (AsList
            (AsStruct '('ts (String '2024-01-01T00:00:01Z)) '('value (String 'x)))
            (AsStruct '('ts (String '2024-01-01T00:00:02Z)) '('value (String 'y)))
        ))
        (let streaming (AssumeConstraints data '"{\"Streaming\" = #}"))
        (let timeSelector (lambda '(row) (SafeCast (Member row 'ts) (OptionalType (DataType 'Timestamp)))))
        (let watermarked (WatermarkGenerator streaming timeSelector '()))
        (let projected (Map watermarked (lambda '(row) (AsStruct
            '('event_time (SafeCast (Member row 'ts) (OptionalType (DataType 'Timestamp))))
            '('value (Member row 'value))
        ))))

        (let interval (Interval '1000000))
        (let map (lambda '(item) (AsStruct)))
        (let reduce (lambda '(lhs rhs) (AsStruct)))
        (let keySelector (lambda '(row) (Uint32 '0)))
        (let eventTimeSelector (lambda '(row) (Member row 'event_time)))
        (let hopping (MultiHoppingCore (Iterator projected) keySelector eventTimeSelector interval interval interval 'true map reduce map map reduce
            (lambda '(key state time) (AsStruct
                '('group0 time)
                '('value (String 'out))
            ))
            '"0" 'group0
        ))

        (let res (DataSink 'result))
        (let world (Write! world res (Key) (ForwardList hopping) '()))
        (return (Commit! world res))
    ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "WatermarkGenerator", "Streaming(ts)");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "Map", "Streaming(event_time)");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "MultiHoppingCore", "Streaming(group0)");
}

Y_UNIT_TEST(HoppingWindowAllowsMatchingDirectCastExtractor) {
    const TStringBuf s = R"((
        (let data (AsList
            (AsStruct '('ts (String '2024-01-01T00:00:01Z)) '('value (String 'x)))
            (AsStruct '('ts (String '2024-01-01T00:00:02Z)) '('value (String 'y)))
        ))
        (let streaming (AssumeConstraints data '"{\"Streaming\" = #}"))
        (let timeSelector (lambda '(row) (SafeCast (Member row 'ts) (OptionalType (DataType 'Timestamp)))))
        (let watermarked (WatermarkGenerator streaming timeSelector '()))

        (let interval (Interval '1000000))
        (let map (lambda '(item) (AsStruct)))
        (let reduce (lambda '(lhs rhs) (AsStruct)))
        (let keySelector (lambda '(row) (Uint32 '0)))
        (let hopping (MultiHoppingCore (Iterator watermarked) keySelector timeSelector interval interval interval 'true map reduce map map reduce
            (lambda '(key state time) (AsStruct
                '('group0 time)
                '('value (String 'out))
            ))
            '"0" 'group0
        ))

        (let res (DataSink 'result))
        (let world (Write! world res (Key) (ForwardList hopping) '()))
        (return (Commit! world res))
    ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "MultiHoppingCore", "Streaming(group0)");
}

Y_UNIT_TEST(HoppingWindowRejectsExpandedStructCastExtractor) {
    const TStringBuf s = R"((
        (let data (AsList
            (AsStruct '('ts (String '2024-01-01T00:00:01Z)) '('value (String 'x)))
            (AsStruct '('ts (String '2024-01-01T00:00:02Z)) '('value (String 'y)))
        ))
        (let streaming (AssumeConstraints data '"{\"Streaming\" = #}"))
        (let timeSelector (lambda '(row) (SafeCast (Member row 'ts) (OptionalType (DataType 'Timestamp)))))
        (let watermarked (WatermarkGenerator streaming timeSelector '()))
        (let projected (Map watermarked (lambda '(row) (AsStruct
            '('event_time (SafeCast (Member row 'ts) (OptionalType (DataType 'Timestamp))))
            '('value (Member row 'value))
        ))))

        (let interval (Interval '1000000))
        (let map (lambda '(item) (AsStruct)))
        (let reduce (lambda '(lhs rhs) (AsStruct)))
        (let keySelector (lambda '(row) (Uint32 '0)))
        (let eventTimeSelector (lambda '(row) (Member
            (AsStruct '('event_time (SafeCast (Member row 'value) (OptionalType (DataType 'Timestamp)))))
            'event_time
        )))
        (let hopping (MultiHoppingCore (Iterator projected) keySelector eventTimeSelector interval interval interval 'true map reduce map map reduce
            (lambda '(key state time) (AsStruct
                '('group0 time)
                '('value (String 'out))
            ))
            '"0" 'group0
        ))

        (let res (DataSink 'result))
        (let world (Write! world res (Key) (ForwardList hopping) '()))
        (return (Commit! world res))
    ))";

    TExprContext exprCtx;
    ParseAndAnnotate(s, exprCtx, {.ExpectedError = "HoppingWindow time expression must reference the assigned event-time path directly or through a simple timestamp cast"});
}

Y_UNIT_TEST(HoppingWindowAfterTimestampCastOptionalProjection) {
    const TStringBuf s = R"((
        (let data (AsList
            (AsStruct '('pass (Just (Uint64 '1))) '('ts (String '2024-01-01T00:00:01Z)) '('value (String 'x)))
            (AsStruct '('pass (Just (Uint64 '1))) '('ts (String '2024-01-01T00:00:02Z)) '('value (String 'y)))
        ))
        (let streaming (AssumeConstraints data '"{\"Streaming\" = #}"))
        (let timeSelector (lambda '(row) (SafeCast (Member row 'ts) (OptionalType (DataType 'Timestamp)))))
        (let watermarked (WatermarkGenerator streaming timeSelector '()))
        (let extracted (ExtractMembers watermarked '('pass 'ts)))
        (let projected (FlatMap extracted (lambda '(row) (block '(
            (let ts (Member row 'ts))
            (return (OptionalIf (Coalesce (> (Member row 'pass) (Uint64 '0)) (Bool 'false)) (AsStruct
                '('event_time (SafeCast ts (OptionalType (DataType 'Timestamp))))
            )))
        )))))

        (let interval (Interval '1000000))
        (let map (lambda '(item) (AsStruct)))
        (let reduce (lambda '(lhs rhs) (AsStruct)))
        (let keySelector (lambda '(row) (Uint32 '0)))
        (let eventTimeSelector (lambda '(row) (Member row 'event_time)))
        (let hopping (MultiHoppingCore (Iterator projected) keySelector eventTimeSelector interval interval interval 'true map reduce map map reduce
            (lambda '(key state time) (AsStruct
                '('group0 time)
                '('value (String 'out))
            ))
            '"0" 'group0
        ))

        (let res (DataSink 'result))
        (let world (Write! world res (Key) (ForwardList hopping) '()))
        (return (Commit! world res))
    ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "WatermarkGenerator", "Streaming(ts)");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "FlatMap", "Streaming(event_time)");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "MultiHoppingCore", "Streaming(group0)");
}

Y_UNIT_TEST(StreamingEventTimeThroughIf) {
    struct TTestCase {
        TStringBuf Body;
        TStringBuf Constraint;
    };
    for (const auto& [body, constraint] : std::vector<TTestCase>{
             {.Body = "(If predicate item (EmptyFrom item))", .Constraint = "Streaming(time)"},
             {.Body = "(If predicate (EmptyFrom item) item)", .Constraint = "Streaming(time)"},
             {.Body = "(If predicate item (Nothing (TypeOf item)))", .Constraint = "Streaming(time)"},
             {.Body = "(If predicate item item)", .Constraint = "Streaming(time)"},
             {.Body = "(If predicate item (Just (AsStruct '('actor (Member row 'actor)) '('time (String 'other)) '('username name))))", .Constraint = "Streaming"},
         }) {
        const TString program = TStringBuilder() << R"((
            (let data (AsList (AsStruct
                '('actor (Just (AsStruct '('user (Just (AsStruct '('name (Just (String 'alice)))))))))
                '('time (String '2024-01-01T00:00:01Z))
            )))
            (let streaming (AssumeConstraints data '"{\"Streaming\" = #}"))
            (let watermarked (WatermarkGenerator streaming
                (lambda '(row) (SafeCast (Member row 'time) (OptionalType (DataType 'Timestamp)))) '()))
            (let projected (FlatMap watermarked (lambda '(row) (block '(
                (let name (Member (Member (Member row 'actor) 'user) 'name))
                (let predicate (Exists name))
                (let item (Just (AsStruct '('actor (Member row 'actor)) '('time (Member row 'time)) '('username name))))
                (return )" << body << R"()
            )))))
            (let res (DataSink 'result))
            (let world (Write! world res (Key) projected '()))
            (return (Commit! world res))
        ))";

        TExprContext ctx;
        const auto root = ParseAndAnnotate(program, ctx);
        CheckConstraint<TStreamingConstraintNode>(root, "FlatMap", constraint);
    }
}

Y_UNIT_TEST(EmptyHoppingWindow) {
    const TStringBuf s = R"((
(let list (List
    (ListType (StructType '('"time" (DataType 'String)) '('"user" (DataType 'Int32)) '('"data" (NullType))))
))
(let input (FlatMap list (lambda '(row) (Just (AsStruct '('"data" (Member row '"data")) '('group0 (AsList (Member row '"user"))) '('"time" (Member row '"time")) '('"user" (Member row '"user")))))))
(let keySelector (lambda '(row) '((StablePickle (Member row '"data")) (StablePickle (Member row 'group0)))))
(let sortKeySelector (lambda '(row) (SafeCast (Member row '"time") (OptionalType (DataType 'Timestamp)))))
(let result (PartitionsByKeys input keySelector (Bool 'true) sortKeySelector (lambda '(row) (block '(
    (let interval (Interval '1000000))
    (let map (lambda '(item) (AsStruct)))
    (let reduce (lambda '(lhs rhs) (AsStruct)))
    (let streamingRow (AssumeConstraints (Iterator row) '"{\"Streaming\" = [\"time\"]}"))
    (let hopping (MultiHoppingCore streamingRow keySelector sortKeySelector interval interval interval 'true map reduce map map reduce (lambda '(key state time) (AsStruct '('_yql_time time) '('"data" (Nth key '"0")) '('group0 (Nth key '"1")))) '"0" '"_yql_time"))
    (return (ForwardList (FlatMap hopping (lambda '(row) (Just (AsStruct '('_yql_time (Member row '_yql_time)) '('"data" (Unpickle (NullType) (Member row '"data"))) '('group0 (Unpickle (ListType (DataType 'Int32)) (Member row 'group0)))))))))
)))))
(let res (DataSink 'result))
(let world (Write! world res (Key) result '()))
(return (Commit! world res))
    ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TEmptyConstraintNode>(exprRoot, "MultiHoppingCore", "Empty");
}

Y_UNIT_TEST(HoppingWindowNegative) {
    {
        const TStringBuf s = R"((
            (let data (AsList (AsStruct '('ts (Timestamp '1)))))
            (let streaming (AssumeConstraints data '"{\"Streaming\" = #}"))
            (let keySelector (lambda '(row) '((Member row 'ts))))
            (let timeSelector (lambda '(row) (Member row 'ts)))
            (let interval (Interval '1000000))
            (let map (lambda '(item) (AsStruct)))
            (let reduce (lambda '(lhs rhs) (AsStruct)))
            (let hopping (MultiHoppingCore (Iterator streaming) keySelector timeSelector interval interval interval 'true map reduce map map reduce (lambda '(key state time) (AsStruct '('group0 time))) '"0" 'group0))
            (let res (DataSink 'result))
            (let world (Write! world res (Key) (ForwardList hopping) '()))
            (return (Commit! world res))
        ))";

        TExprContext exprCtx;
        ParseAndAnnotate(s, exprCtx, {.ExpectedError = "HoppingWindow requires watermarks"});
    }

    {
        const TStringBuf s = R"((
            (let data (AsList (AsStruct '('ts (Timestamp '1)) '('other (Timestamp '2)))))
            (let streaming (AssumeConstraints data '"{\"Streaming\" = #}"))
            (let watermarked (WatermarkGenerator streaming (lambda '(row) (Member row 'ts)) '()))
            (let keySelector (lambda '(row) '((Member row 'ts))))
            (let timeSelector (lambda '(row) (Member row 'other)))
            (let interval (Interval '1000000))
            (let map (lambda '(item) (AsStruct)))
            (let reduce (lambda '(lhs rhs) (AsStruct)))
            (let hopping (MultiHoppingCore (Iterator watermarked) keySelector timeSelector interval interval interval 'true map reduce map map reduce (lambda '(key state time) (AsStruct '('group0 time))) '"0" 'group0))
            (let res (DataSink 'result))
            (let world (Write! world res (Key) (ForwardList hopping) '()))
            (return (Commit! world res))
        ))";

        TExprContext exprCtx;
        ParseAndAnnotate(s, exprCtx, {.ExpectedError = "HoppingWindow time extractor does not match assigned event time"});
    }

    {
        const TStringBuf s = R"((
            (let data (AsList (AsStruct '('ts (String '2024-01-01T00:00:01Z)) '('value (String '2024-01-01T00:00:02Z)))))
            (let streaming (AssumeConstraints data '"{\"Streaming\" = #}"))
            (let watermarked (WatermarkGenerator streaming (lambda '(row) (SafeCast (Member row 'ts) (OptionalType (DataType 'Timestamp)))) '()))
            (let keySelector (lambda '(row) '((Member row 'ts))))
            (let timeSelector (lambda '(row) (SafeCast (Member row 'value) (OptionalType (DataType 'Timestamp)))))
            (let interval (Interval '1000000))
            (let map (lambda '(item) (AsStruct)))
            (let reduce (lambda '(lhs rhs) (AsStruct)))
            (let hopping (MultiHoppingCore (Iterator watermarked) keySelector timeSelector interval interval interval 'true map reduce map map reduce (lambda '(key state time) (AsStruct '('group0 time))) '"0" 'group0))
            (let res (DataSink 'result))
            (let world (Write! world res (Key) (ForwardList hopping) '()))
            (return (Commit! world res))
        ))";

        TExprContext exprCtx;
        ParseAndAnnotate(s, exprCtx, {.ExpectedError = "HoppingWindow time extractor does not match assigned event time"});
    }
}

Y_UNIT_TEST(IfOptionalContainer) {
    for (const auto* items : {
             "(Uniq empty)",
             "(ToDict empty (lambda '(x) x) (lambda '(x) x) '('One 'Hashed))",
             "(ToDict empty (lambda '(x) x) (lambda '(x) (Void)) '('One 'Hashed))",
         }) {
        const TString program = Sprintf(R"((
            (let sink (DataSink 'result))
            (let empty (List (ListType (DataType 'String))))
            (let value (Just %s))
            (let result (If (Bool 'false) (Nothing (TypeOf value)) value))
            (let world (Write! world sink (Key) result '()))
            (return (Commit! world sink))
        ))", items);
        TExprContext exprCtx;
        ParseAndAnnotate(program, exprCtx, {.EnableOptimization = true});
    }
}

Y_UNIT_TEST(IfEmptyBranchSortOrder) {
    struct TCase {
        const char* Branches;
        TStringBuf ExpectedSort;
        bool Optimize = false;
        const char* Predicate = "(Bool 'true)";
    };
    const std::array cases = {
        TCase{.Branches = "sorted empty", .ExpectedSort = "Sorted(/[asc])"},
        TCase{.Branches = "empty sorted", .ExpectedSort = "Sorted(/[asc])"},
        TCase{.Branches = "sorted sorted", .ExpectedSort = "Sorted(/[asc])"},
        TCase{.Branches = "sorted descending", .ExpectedSort = ""},
        TCase{.Branches = "descending empty", .ExpectedSort = "Sorted(/[desc])"},
        TCase{.Branches = "sorted nonempty", .ExpectedSort = ""},
        TCase{.Branches = "nonempty sorted", .ExpectedSort = ""},
        TCase{.Branches = "ordered empty", .ExpectedSort = "Sorted(/[asc])"},
        TCase{.Branches = "sorted ordered", .ExpectedSort = "Sorted(/[asc])"},
        TCase{.Branches = "descending ordered", .ExpectedSort = ""},
        TCase{.Branches = "ordered descending", .ExpectedSort = ""},
        TCase{.Branches = "empty empty", .ExpectedSort = ""},
        TCase{.Branches = "sortedUniq empty", .ExpectedSort = "Sorted(/[asc])", .Optimize = true},
        TCase{.Branches = "sortedUniq descending", .ExpectedSort = "Sorted(/[asc])", .Optimize = true},
        TCase{.Branches = "(If (Bool 'true) empty sorted) empty", .ExpectedSort = "Sorted(/[asc])", .Optimize = true, .Predicate = "(Parameter 'p (DataType 'Bool))"},
        TCase{.Branches = "(If (Bool 'false) descending empty) empty", .ExpectedSort = "Sorted(/[desc])", .Optimize = true, .Predicate = "(Parameter 'p (DataType 'Bool))"},
    };
    for (const auto& [branches, expected, optimize, predicate] : cases) {
        const TString program = Sprintf(R"((
            (let sink (DataSink 'result))
            (let empty (List (ListType (DataType 'String))))
            (let nonempty (AsList (String 'value)))
            (let ordered (Sort nonempty (Bool 'true) (lambda '(item) item)))
            (let sorted (Sort empty (Bool 'true) (lambda '(item) item)))
            (let sortedUniq (Sort (Uniq empty) (Bool 'true) (lambda '(item) item)))
            (let descending (Sort empty (Bool 'false) (lambda '(item) item)))
            (let result (If %s %s))
            (let world (Write! world sink (Key) result '()))
            (return (Commit! world sink))
        ))", predicate, branches);
        TExprContext exprCtx;
        const auto root = ParseAndAnnotate(program, exprCtx, {.EnableOptimization = optimize});
        if (optimize) {
            const auto write = FindNode(root, [](const TExprNode::TPtr& node) { return node->IsCallable("ResWrite!"); });
            UNIT_ASSERT(write);
            CheckConstraint<TEmptyConstraintNode>(*write->Child(3), "Empty");
            CheckConstraint<TSortedConstraintNode>(*write->Child(3), expected);
        } else {
            CheckConstraint<TSortedConstraintNode>(root, "If", expected);
        }
    }
}

Y_UNIT_TEST(IfPreservesSortedAndChopped) {
    struct TCase {
        const char* Selected;
        const char* Fallback;
        TStringBuf ExpectedSort;
    };
    const std::array cases = {
        TCase{.Selected = "grouped", .Fallback = "grouped", .ExpectedSort = "Sorted(key[asc])"},
        TCase{.Selected = "empty", .Fallback = "grouped", .ExpectedSort = "Sorted(key[asc])"},
        TCase{.Selected = "sorted", .Fallback = "grouped", .ExpectedSort = "Sorted(key[asc])"},
        TCase{.Selected = "empty", .Fallback = "chopped", .ExpectedSort = ""},
    };
    for (const auto& [selected, fallback, expectedSort] : cases) {
        const TString program = Sprintf(R"((
            (let sink (DataSink 'result))
            (let empty (List (ListType (StructType '('key (DataType 'String))))))
            (let sorted (AssumeSorted empty (Bool 'true) (lambda '(row) (Member row 'key))))
            (let grouped (AssumeChopped sorted '('key)))
            (let chopped (AssumeChopped empty '('key)))
            (let folded (If (Bool 'true) %s %s))
            (let result (If (Parameter 'p (DataType 'Bool)) folded empty))
            (let world (Write! world sink (Key) result '()))
            (return (Commit! world sink))
        ))", selected, fallback);
        TExprContext exprCtx;
        const auto root = ParseAndAnnotate(program, exprCtx, {.EnableOptimization = true});
        const auto write = FindNode(root, [](const TExprNode::TPtr& node) { return node->IsCallable("ResWrite!"); });
        UNIT_ASSERT(write);
        CheckConstraint<TSortedConstraintNode>(*write->Child(3), expectedSort);
        CheckConstraint<TChoppedConstraintNode>(*write->Child(3), "Chopped((key))");
    }
}

Y_UNIT_TEST(IfPresentConstantEmptyOptimization) {
    const TStringBuf program = R"((
        (let sink (DataSink 'result))
        (let result (IfPresent
            (Nothing (OptionalType (DataType 'Bool)))
            (lambda '(value) (Just (Bool 'true)))
            (Nothing (OptionalType (DataType 'Bool)))))
        (let world (Write! world sink (Key) result '()))
        (return (Commit! world sink))
    ))";
    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(program, exprCtx, {.EnableOptimization = true});
    CheckConstraint<TEmptyConstraintNode>(exprRoot, "Nothing", "Empty");
    const auto result = FindNode(exprRoot, [](const TExprNode::TPtr& node) { return node->IsCallable("ResWrite!"); });
    UNIT_ASSERT(result);
    UNIT_ASSERT(result->Child(3)->IsCallable("Nothing"));
}

Y_UNIT_TEST(IfPresentEmptyInputOptimization) {
    TTypeAnnotationContext types;
    for (const TStringBuf input : {"nothing", "(If (Parameter 'condition (DataType 'Bool)) nothing nothing)", "(Ensure nothing (Bool 'false) (String 'pure_error))"}) {
        for (const bool multiple : {false, true}) {
            for (const TStringBuf fallback : {"nothing", "(Just (Bool 'false))"}) {
                const TString program = TStringBuilder() << R"((
                    (let nothing (Nothing (OptionalType (DataType 'Bool))))
                    (let result (IfPresent )" << (multiple ? "(Just (Bool 'true)) " : "")
                                                         << input
                                                         << " (lambda '" << (multiple ? "(first second)" : "(first)") << " (Just (Bool 'true))) " << fallback << R"())
                    (let sink (DataSink 'result))
                    (let world (Write! world sink (Key) result '()))
                    (return (Commit! world sink))
                ))";
                TExprContext exprCtx;
                const auto exprRoot = ParseAndAnnotate(program, exprCtx);
                const auto node = FindNode(exprRoot, [](const TExprNode::TPtr& node) { return node->IsCallable("IfPresent"); });
                UNIT_ASSERT(node);
                UNIT_ASSERT(node->Child(multiple ? 1 : 0)->GetConstraint<TEmptyConstraintNode>());
                const auto expected = node->TailPtr();
                UNIT_ASSERT(OptimizeIfPresent<EIfPresentFinalRewrite::ConvertToFlatMap>(node, exprCtx, types) == expected);
                UNIT_ASSERT(OptimizeIfPresent<EIfPresentFinalRewrite::PullUpIndependentInputs>(node, exprCtx, types) == expected);
                UNIT_ASSERT(OptimizeIfPresent<EIfPresentFinalRewrite::None>(node, exprCtx, types) == expected);
            }
        }
    }
}

Y_UNIT_TEST(IfPresentConstantPresentOptimization) {
    for (const TStringBuf value : {"(Bool 'false)", "(Nothing (OptionalType (DataType 'Bool)))"}) {
        const TString program = TStringBuilder() << R"((
            (let sink (DataSink 'result))
            (let result (IfPresent (Just )" << value
                                                 << R"()
                (lambda '(value) (Just (Bool 'true)))
                (Nothing (OptionalType (DataType 'Bool)))))
            (let world (Write! world sink (Key) result '()))
            (return (Commit! world sink))
        ))";
        TExprContext exprCtx;
        const auto exprRoot = ParseAndAnnotate(program, exprCtx, {.EnableOptimization = true});
        const auto result = FindNode(exprRoot, [](const TExprNode::TPtr& node) { return node->IsCallable("ResWrite!"); });
        UNIT_ASSERT(result);
        const auto& optional = *result->Child(3);
        UNIT_ASSERT(optional.IsCallable("Just"));
        UNIT_ASSERT(optional.Head().IsCallable("Bool"));
        UNIT_ASSERT_VALUES_EQUAL(optional.Head().Head().Content(), "true");
    }
}

Y_UNIT_TEST(IfPresentPreservesEmptyInputEvaluation) {
    for (const TStringBuf inputs : {
             "(WithSideEffectsMode (Ensure nothing (Bool 'false) (String 'must_evaluate_input)) 'General)",
             "(WithSideEffectsMode (Ensure (Just (Bool 'true)) (Bool 'false) (String 'must_evaluate_input)) 'General) nothing"}) {
        const bool multiple = inputs.EndsWith(" nothing");
        const TString program = TStringBuilder() << R"((
            (let nothing (Nothing (OptionalType (DataType 'Bool))))
            (let result (IfPresent )" << inputs
                                                 << " (lambda '" << (multiple ? "(first second)" : "(first)") << R"( (Bool 'true)) (Bool 'false)))
            (let sink (DataSink 'result))
            (let world (Write! world sink (Key) result '()))
            (return (Commit! world sink))
        ))";
        TExprContext exprCtx;
        const auto exprRoot = ParseAndAnnotate(program, exprCtx, {.EnableOptimization = true, .LangVer = MakeLangVersion(2025, 4)});
        UNIT_ASSERT_C(FindNode(exprRoot, [](const TExprNode::TPtr& node) { return node->IsCallable("Ensure"); }), inputs);
    }
}

Y_UNIT_TEST(IfPresentPreservesInputWorld) {
    for (const TStringBuf inputs : {"(WithWorld nothing side_effect)", "(WithWorld (Just (Bool 'true)) side_effect) nothing"}) {
        const bool multiple = inputs.EndsWith(" nothing");
        const TString program = TStringBuilder() << R"((
            (let nothing (Nothing (OptionalType (DataType 'Bool))))
            (let sink (DataSink 'result))
            (let side_effect (Write! world sink (Key) (String 'must_execute) '()))
            (let result (IfPresent )" << inputs << " (lambda '"
                                                 << (multiple ? "(first second)" : "(first)") << R"( (Bool 'true)) (Bool 'false)))
            (let world (Write! world sink (Key) result '()))
            (return (Commit! world sink))
        ))";
        TExprContext exprCtx;
        const auto exprRoot = ParseAndAnnotate(program, exprCtx, {.EnableOptimization = true, .EnableKeepWorld = true});
        UNIT_ASSERT_C(FindNode(exprRoot, [](const TExprNode::TPtr& node) {
                          return node->IsCallable("String") && node->Head().IsAtom("must_execute");
                      }), inputs);
    }
}

Y_UNIT_TEST(IfPresentSkipsInputsAfterNothing) {
    for (const bool leadingPresent : {false, true}) {
        const TString program = TStringBuilder() << R"((
        (let nothing (Nothing (OptionalType (DataType 'Bool))))
        (let result (IfPresent )" << (leadingPresent ? "(Just (Bool 'true)) " : "")
                                                 << R"( nothing
            (WithSideEffectsMode (Ensure (Just (Bool 'true)) (Bool 'false) (String 'must_not_evaluate)) 'General)
            (lambda ')" << (leadingPresent ? "(first second third)" : "(first second)")
                                                 << R"( (Bool 'true)) (Bool 'false)))
        (let sink (DataSink 'result))
        (let world (Write! world sink (Key) result '()))
        (return (Commit! world sink))
    ))";
        TExprContext exprCtx;
        const auto exprRoot = ParseAndAnnotate(program, exprCtx, {.EnableOptimization = true, .LangVer = MakeLangVersion(2025, 4)});
        const auto result = FindNode(exprRoot, [](const TExprNode::TPtr& node) { return node->IsCallable("ResWrite!"); });
        UNIT_ASSERT(result);
        UNIT_ASSERT(result->Child(3)->IsCallable("Bool"));
        UNIT_ASSERT_VALUES_EQUAL(result->Child(3)->Head().Content(), "false");
    }
}

Y_UNIT_TEST(IfPresentPresentInputConstraints) {
    TTypeAnnotationContext types;
    for (const TStringBuf input : {
             "(Just nothing)",
             "(Just (List (ListType (DataType 'Bool))))",
             "(Just (EmptyList))",
             "(Just (EmptyDict))",
             "(If (Parameter 'condition (DataType 'Bool)) (Just (EmptyList)) (Just (EmptyList)))",
             "(If (Parameter 'condition (DataType 'Bool)) (Just (EmptyDict)) (Just (EmptyDict)))",
             "(Map (Just (Bool 'true)) (lambda '(value) (EmptyList)))",
             "(Map (Just (Bool 'true)) (lambda '(value) (EmptyDict)))",
             "(If (Parameter 'condition (DataType 'Bool)) (Just nothing) (Just nothing))",
             "(Map (Just (Bool 'true)) (lambda '(value) nothing))"}) {
        const TString program = TStringBuilder() << R"((
            (let nothing (Nothing (OptionalType (DataType 'Bool))))
            (let result (IfPresent )" << input << R"( (lambda '(value) (Bool 'true)) (Bool 'false)))
            (let sink (DataSink 'result))
            (let world (Write! world sink (Key) result '()))
            (return (Commit! world sink))
        ))";
        TExprContext exprCtx;
        const auto exprRoot = ParseAndAnnotate(program, exprCtx);
        const auto node = FindNode(exprRoot, [](const TExprNode::TPtr& node) { return node->IsCallable("IfPresent"); });
        UNIT_ASSERT(node);
        UNIT_ASSERT_C(!node->Head().GetConstraint<TEmptyConstraintNode>(), input);
        UNIT_ASSERT(OptimizeIfPresent<EIfPresentFinalRewrite::ConvertToFlatMap>(node, exprCtx, types)->IsCallable("If"));
    }
}

TString MakeRecurringOptionalStateProgram(TStringBuf callable, TStringBuf optional) {
    const bool wide = callable.StartsWith("Wide");
    const bool condense = callable.Contains("Condense");
    return TStringBuilder() << R"((
        (let nothing (Nothing (OptionalType (DataType 'Int32))))
        (let data (AsList (Int32 '1) (Int32 '2) (Int32 '3)))
        (let input )" << (wide ? "(ExpandMap (ToFlow data) (lambda '(item) item))" : "data")
                            << R"()
        (let result ()" << callable
                            << " input "
                            << (callable == "Condense" ? "nothing" : "(lambda '(item) nothing)")
                            << (condense ? " (lambda '(item state) (Bool 'false))" : "")
                            << " (lambda '(item state) (IfPresent " << optional << R"( (lambda '(value) (Just (+ value item))) (Just item)))))
        (let sink (DataSink 'result))
        (let world (Write! world sink (Key) )"
                            << (wide ? "(Collect (NarrowMap result (lambda '(state) state)))" : "result") << R"( '()))
        (return (Commit! world sink))
    ))";
}

void CheckRecurringOptionalStateConstraints(TStringBuf callable, TStringBuf optional) {
    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(MakeRecurringOptionalStateProgram(callable, optional), exprCtx);
    const auto operation = FindNode(exprRoot, [callable](const TExprNode::TPtr& node) { return node->IsCallable(callable); });
    UNIT_ASSERT(operation);
    for (ui32 index = 2; index < operation->ChildrenSize(); ++index) {
        const auto& state = operation->Child(index)->Head().Tail();
        UNIT_ASSERT_C(!state.GetConstraint<TEmptyConstraintNode>(), callable << " state must describe subsequent iterations too");
    }
    const auto ifPresent = FindNode(exprRoot, [](const TExprNode::TPtr& node) { return node->IsCallable("IfPresent"); });
    UNIT_ASSERT(ifPresent);
    UNIT_ASSERT_C(!ifPresent->Head().GetConstraint<TEmptyConstraintNode>(), callable << ": " << optional);
}

Y_UNIT_TEST(CondenseOptionalStateConstraints) {
    for (const TStringBuf optional : {"state", "(If (== item (Int32 '3)) state nothing)"}) {
        CheckRecurringOptionalStateConstraints("Condense", optional);
    }
}

Y_UNIT_TEST(Condense1OptionalStateConstraints) {
    for (const TStringBuf optional : {"state", "(If (== item (Int32 '3)) state nothing)"}) {
        CheckRecurringOptionalStateConstraints("Condense1", optional);
    }
}

Y_UNIT_TEST(Chain1MapOptionalStateConstraints) {
    for (const TStringBuf optional : {"state", "(If (== item (Int32 '3)) state nothing)"}) {
        CheckRecurringOptionalStateConstraints("Chain1Map", optional);
    }
}

Y_UNIT_TEST(WideCondense1OptionalStateConstraints) {
    for (const TStringBuf optional : {"state", "(If (== item (Int32 '3)) state nothing)"}) {
        CheckRecurringOptionalStateConstraints("WideCondense1", optional);
    }
}

Y_UNIT_TEST(WideChain1MapOptionalStateConstraints) {
    for (const TStringBuf optional : {"state", "(If (== item (Int32 '3)) state nothing)"}) {
        CheckRecurringOptionalStateConstraints("WideChain1Map", optional);
    }
}

Y_UNIT_TEST(IfPresentEmptyBranches) {
    for (const bool emptyInput : {false, true}) {
        for (const bool emptyThen : {false, true}) {
            for (const bool emptyElse : {false, true}) {
                const TStringBuf nothing = "(Nothing (OptionalType (DataType 'Timestamp)))";
                const TStringBuf eventTime = "(Member row 'ts)";
                const TString s = TStringBuilder() << R"((
                    (let data (AsList (AsStruct '('ts (Just (Timestamp '1))) '('condition (Just (Int32 '1))))))
                    (let streaming (AssumeConstraints data '"{\"Streaming\" = [\"ts\"]}"))
                    (let projected (Map streaming (lambda '(row) (AsStruct '('event_time (IfPresent )"
                                                   << (emptyInput ? "(Nothing (OptionalType (DataType 'Int32)))" : "(Member row 'condition)")
                                                   << " (lambda '(value) " << (emptyThen ? nothing : eventTime) << ") "
                                                   << (emptyElse ? nothing : eventTime) << R"())))))
                    (let res (DataSink 'result))
                    (let world (Write! world res (Key) projected '()))
                    (return (Commit! world res))
                ))";

                TExprContext exprCtx;
                const auto exprRoot = ParseAndAnnotate(s, exprCtx);
                const bool emptyResult = emptyElse && (emptyInput || emptyThen);
                CheckConstraint<TEmptyConstraintNode>(exprRoot, "IfPresent", emptyResult ? "Empty" : "");
                CheckConstraint<TStreamingConstraintNode>(exprRoot, "Map", emptyResult ? "Streaming" : "Streaming(event_time)");
            }
        }
    }
}

void CheckEventTimeProbeReset(bool directPath) {
    TExprContext ctx;
    const TPositionHandle pos;
    const auto timestamp = ctx.MakeType<TDataExprType>(NUdf::EDataSlot::Timestamp);
    auto arg = ctx.NewArgument(pos, "row");
    arg->SetTypeAnn(ctx.MakeType<TStructExprType>(TVector<const TItemExprType*>{ctx.MakeType<TItemExprType>("ts", timestamp)}));
    arg->SetState(TExprNode::EState::ConstrComplete);
    auto args = ctx.NewArguments(pos, {arg});
    args->SetTypeAnn(ctx.MakeType<TUnitExprType>());
    args->SetState(TExprNode::EState::ConstrComplete);
    auto body = directPath
                    ? ctx.NewCallable(pos, "Member", {arg, ctx.NewAtom(pos, "ts")})
                    : ctx.NewCallable(pos, "Timestamp", {ctx.NewAtom(pos, "1")});
    body->SetTypeAnn(timestamp);
    body->SetState(TExprNode::EState::ConstrComplete);
    auto lambda = ctx.NewLambda(pos, std::move(args), std::move(body));
    lambda->SetTypeAnn(timestamp);
    lambda->SetState(TExprNode::EState::ConstrComplete);
    arg->SetDependencyScope(lambda.Get(), lambda.Get());

    UNIT_ASSERT_VALUES_EQUAL(UpdateLambdaEventTimeLineage(lambda, ctx), IGraphTransformer::TStatus::Repeat);
    const auto sharedLambda = lambda;
    const auto probe = sharedLambda->Head().Head().GetConstraint<TPartOfStreamingConstraintNode>();
    UNIT_ASSERT(probe);

    TMaybe<TPartOfConstraintBase::TPathType> eventTime = TPartOfConstraintBase::TPathType{"stale"};
    UNIT_ASSERT_VALUES_EQUAL(TryExtractEventTime(lambda, lambda->Tail(), ctx, eventTime), IGraphTransformer::TStatus::Repeat);
    UNIT_ASSERT(lambda != sharedLambda);
    UNIT_ASSERT(lambda->Head().Head().GetAllConstraints().empty());
    UNIT_ASSERT_VALUES_EQUAL(sharedLambda->Head().Head().GetConstraint<TPartOfStreamingConstraintNode>(), probe);
    if (!directPath) {
        UNIT_ASSERT(!eventTime);
    }

    lambda->SetState(TExprNode::EState::ConstrComplete);
    UNIT_ASSERT_VALUES_EQUAL(TryExtractEventTime(lambda, lambda->Tail(), ctx, eventTime), IGraphTransformer::TStatus::Ok);
    if (directPath) {
        UNIT_ASSERT(eventTime);
        UNIT_ASSERT(*eventTime == TPartOfConstraintBase::TPathType{"ts"});
    } else {
        UNIT_ASSERT(!eventTime);
    }
}

Y_UNIT_TEST(TryExtractEventTimeDirectPathResetsProbe) {
    CheckEventTimeProbeReset(true);
}

Y_UNIT_TEST(TryExtractEventTimeNoPathResetsProbe) {
    CheckEventTimeProbeReset(false);
}

Y_UNIT_TEST(WatermarkGeneratorSharedExtractorWithHoppingTraits) {
    const TStringBuf s = R"((
        (let data (AsList (AsStruct '('t (Timestamp '1)))))
        (let streaming (AssumeConstraints data '"{\"Streaming\" = #}"))
        (let extractor (lambda '(row) (Member row 't)))
        (let watermarked (WatermarkGenerator streaming extractor '()))
        (let traits (HoppingTraits (ListItemType (TypeOf watermarked)) extractor
            (Interval '1000) (Interval '2000) (Interval '500) 'true 'v1))
        (let aggr (Aggregate watermarked '('group0) '() '('('hopping '('group0 traits)))))
        (let res (DataSink 'result))
        (let world (Write! world res (Key) aggr '()))
        (return (Commit! world res))
    ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "WatermarkGenerator", "Streaming(t)");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "Aggregate", "Streaming(group0)");
}

Y_UNIT_TEST(WatermarkGeneratorReplicatedBranches) {
    const TStringBuf s = R"((
        (let data (AsList (AsStruct '('t (Timestamp '1)))))
        (let streaming (AssumeConstraints data '"{\"Streaming\" = #}"))
        (let extractor (lambda '(row) (Member row 't)))
        (let first (WatermarkGenerator streaming extractor '()))
        (let second (WatermarkGenerator (Filter streaming (lambda '(row) (== (Member row 't) (Timestamp '1)))) extractor '()))
        (let traits (HoppingTraits (ListItemType (TypeOf first)) extractor
            (Interval '1000) (Interval '2000) (Interval '500) 'true 'v1))
        (let aggr (Aggregate first '('group0) '() '('('hopping '('group0 traits)))))
        (let res (DataSink 'result))
        (let world (Write! world res (Key) aggr '()))
        (let world (Write! world res (Key) second '()))
        (return (Commit! world res))
    ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraints<TStreamingConstraintNode>(exprRoot, "WatermarkGenerator", {"Streaming(t)", "Streaming(t)"});
}

Y_UNIT_TEST(WatermarkGeneratorConditionalLineage) {
    for (const TStringBuf query : {
             "(IfPresent (Member row 'a) (lambda '(item) (Just item)) (Member row 'b))",
             "(IfPresent (Member row 'b) (lambda '(item) (Just item)) (Member row 'a))",
             "(Coalesce (Member row 'a) (Member row 'b))",
             "(Coalesce (Member row 'b) (Member row 'a))",
             "(IfPresent (Member row 'a) (lambda '(item) (Just (Timestamp '3))) (Member row 'b))",
             "(IfPresent (Member row 'a) (lambda '(item) (Just item)) (Just (Timestamp '3)))",
         }) {
        const TString s = TStringBuilder() << R"((
            (let data (AsList (AsStruct '('a (Just (Timestamp '1))) '('b (Just (Timestamp '2))))))
            (let streaming (AssumeConstraints data '"{\"Streaming\" = #}"))
            (let watermarked (WatermarkGenerator streaming (lambda '(row) )"
                                           << query << R"() '()))
            (let res (DataSink 'result))
            (let world (Write! world res (Key) watermarked '()))
            (return (Commit! world res))
        ))";

        TExprContext exprCtx;
        ParseAndAnnotate(s, exprCtx, {.ExpectedError = "Event time expression must be materialized into a Timestamp column before assigning a watermark"});
    }
}

Y_UNIT_TEST(WatermarkGenerator) {
    struct TTestCase {
        std::string_view Query;
        std::string_view Constraint;
    };

    for (const auto [query, constraint] : std::vector<TTestCase>{
             {.Query = "(Member row 'ts)", .Constraint = "Streaming(ts)"},
             {.Query = "(SafeCast (Member row 'raw_ts) (OptionalType (DataType 'Timestamp)))", .Constraint = "Streaming(raw_ts)"},
             {.Query = "(FlatMap (Member row 'raw_opt_ts) (lambda '(item) (SafeCast item (OptionalType (DataType 'Timestamp)))))", .Constraint = "Streaming(raw_opt_ts)"},
             {.Query = "(IfPresent (Member row 'raw_opt_ts) (lambda '(item) (SafeCast item (OptionalType (DataType 'Timestamp)))) (Nothing (OptionalType (DataType 'Timestamp))))", .Constraint = "Streaming(raw_opt_ts)"},
             {.Query = "(IfPresent (Member row 'raw_opt_ts) (lambda '(item) (Nothing (OptionalType (DataType 'Timestamp)))) (SafeCast (Member row 'raw_ts) (OptionalType (DataType 'Timestamp))))", .Constraint = "Streaming(raw_ts)"},
             {.Query = "(IfPresent (Member row 'raw_opt_ts) (lambda '(item) (SafeCast item (OptionalType (DataType 'Timestamp)))) (SafeCast (Member row 'raw_opt_ts) (OptionalType (DataType 'Timestamp))))", .Constraint = "Streaming(raw_opt_ts)"},
             {.Query = "(Coalesce (SafeCast (Member row 'raw_opt_ts) (OptionalType (DataType 'Timestamp))) (Nothing (OptionalType (DataType 'Timestamp))))", .Constraint = "Streaming(raw_opt_ts)"},
             {.Query = "(- (Member row 'ts) (Interval '1000000))", .Constraint = "Streaming(ts)"},
             {.Query = R"((- (SafeCast (Member row '"t") (OptionalType (DataType 'Timestamp))) (Interval '"7000000")))", .Constraint = "Streaming(t)"},
         }) {
        const TString s = TStringBuilder() << R"((
            (let data (AsList (AsStruct '('raw_ts (String '2024-01-01T00:00:01Z)) '('raw_opt_ts (Just (String '2024-01-01T00:00:01Z))) '('ts (Timestamp '1)) '('"t" (String '2024-01-01T00:00:01Z)))))
            (let streaming (AssumeConstraints data '"{\"Streaming\" = #}"))
            (let watermarked (WatermarkGenerator streaming (lambda '(row) )"
                                           << query << R"() '()))
            (let res (DataSink 'result))
            (let world (Write! world res (Key) watermarked '()))
            (return (Commit! world res))
        ))";

        TExprContext exprCtx;
        const auto exprRoot = ParseAndAnnotate(s, exprCtx);
        CheckConstraint<TStreamingConstraintNode>(exprRoot, "WatermarkGenerator", constraint);
    };

    {
        const TStringBuf s = R"((
            (let data (AsList (AsStruct '('a (Timestamp '1)) '('b (Timestamp '2)) '('flag (Bool 'true)))))
            (let streaming (AssumeConstraints data '"{\"Streaming\" = #}"))
            (let materialized (Map streaming (lambda '(row) (AsStruct '('event_time (If (Member row 'flag) (Member row 'a) (Member row 'b)))))))
            (let watermarked (WatermarkGenerator materialized (lambda '(row) (Member row 'event_time)) '()))
            (let res (DataSink 'result))
            (let world (Write! world res (Key) watermarked '()))
            (return (Commit! world res))
        ))";

        TExprContext exprCtx;
        const auto exprRoot = ParseAndAnnotate(s, exprCtx);
        CheckConstraint<TStreamingConstraintNode>(exprRoot, "WatermarkGenerator", "Streaming(event_time)");
    }
}

Y_UNIT_TEST(WatermarkGeneratorNegative) {
    {
        const TStringBuf s = R"((
            (let data (AsList (AsStruct '('key (String '1)))))
            (let streaming (AssumeConstraints data '"{\"Streaming\" = [\"missing\"]}"))
            (let res (DataSink 'result))
            (let world (Write! world res (Key) streaming '()))
            (return (Commit! world res))
        ))";

        TExprContext exprCtx;
        ParseAndAnnotate(s, exprCtx, {.ExpectedError = "Streaming(missing) is not applicable"});
    }

    {
        const TStringBuf s = R"((
            (let data (AsList (AsStruct '('ts (Timestamp '1)))))
            (let watermarked (WatermarkGenerator data (lambda '(row) (Member row 'ts)) '()))
            (let res (DataSink 'result))
            (let world (Write! world res (Key) watermarked '()))
            (return (Commit! world res))
        ))";

        TExprContext exprCtx;
        ParseAndAnnotate(s, exprCtx, {.ExpectedError = "Watermark generator requires streaming input"});
    }

    {
        const TStringBuf s = R"((
            (let data (AsList (AsStruct '('a (Timestamp '1)) '('b (Timestamp '2)) '('flag (Bool 'true)))))
            (let streaming (AssumeConstraints data '"{\"Streaming\" = #}"))
            (let watermarked (WatermarkGenerator streaming (lambda '(row) (If (Member row 'flag) (Member row 'a) (Member row 'b))) '()))
            (let res (DataSink 'result))
            (let world (Write! world res (Key) watermarked '()))
            (return (Commit! world res))
        ))";

        TExprContext exprCtx;
        ParseAndAnnotate(s, exprCtx, {.ExpectedError = "Event time expression must be materialized into a Timestamp column before assigning a watermark"});
    }

    {
        const TStringBuf s = R"((
            (let data (AsList (AsStruct '('a (String '2024-01-01T00:00:01Z)) '('b (String '2024-01-01T00:00:02Z)) '('flag (Bool 'true)))))
            (let streaming (AssumeConstraints data '"{\"Streaming\" = #}"))
            (let watermarked (WatermarkGenerator streaming (lambda '(row) (SafeCast (If (Member row 'flag) (Member row 'a) (Member row 'b)) (OptionalType (DataType 'Timestamp)))) '()))
            (let res (DataSink 'result))
            (let world (Write! world res (Key) watermarked '()))
            (return (Commit! world res))
        ))";

        TExprContext exprCtx;
        ParseAndAnnotate(s, exprCtx, {.ExpectedError = "Event time expression must be materialized into a Timestamp column before assigning a watermark"});
    }

    {
        const TStringBuf s = R"((
            (let data (AsList (AsStruct '('ts (Timestamp '1)))))
            (let streaming (AssumeConstraints data '"{\"Streaming\" = #}"))
            (let watermarked (WatermarkGenerator streaming (lambda '(row) (Member row 'ts)) '()))
            (let repeated (WatermarkGenerator watermarked (lambda '(row) (Member row 'ts)) '()))
            (let res (DataSink 'result))
            (let world (Write! world res (Key) repeated '()))
            (return (Commit! world res))
        ))";

        TExprContext exprCtx;
        ParseAndAnnotate(s, exprCtx, {.ExpectedError = "Event time is already assigned for streaming input"});
    }
}

Y_UNIT_TEST(StablePickleOfComplexUnique) {
    const TStringBuf s = R"(
(
    (let config (DataSource 'config))
    (let res_sink (DataSink 'result))

    (let list (AsList
        (AsStruct '('key (Uint32 '1)) '('value (Uint32 '2)))
        (AsStruct '('key (Uint32 '2)) '('value (Uint32 '3)))
    ))

    (let res (Aggregate list '('key 'value) '() '()))
    (let res (Map res (lambda '(item)
        (AsStruct
            '('composite (AsStruct
                '('k (Member item 'key))
                '('v (Member item 'value))
            ))
            '('key (Member item 'key))
            '('value (Member item 'value))
        )
    )))
    (let res (FlatMap res (lambda '(item)
        (Just (AsStruct
            '('packed (StablePickle (Member item 'composite)))
            '('composite (Member item 'composite))
            '('key (Member item 'key))
            '('value (Member item 'value))
        ))
    )))
    (let world (Write! world res_sink (Key) res '('('type))))
    (let world (Commit! world res_sink))
    (return world)
)
        )";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "StablePickle", "");
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "StablePickle", "");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "Map", "Distinct(({composite/k,key},{composite/v,value}))");
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "Map", "Unique(({composite/k,key},{composite/v,value}))");
    CheckConstraint<TDistinctConstraintNode>(exprRoot, "FlatMap", "Distinct(({composite/k,key},{composite/v,value}))");
    CheckConstraint<TUniqueConstraintNode>(exprRoot, "FlatMap", "Unique(({composite/k,key},{composite/v,value}))");
}

Y_UNIT_TEST(MultiWithEmpty) {
    const TStringBuf s = R"(
(
#comment
(let res_sink (DataSink 'result))

(let list1 (AsList
    (AsStruct '('key (String '4)) '('subkey (String 'c)) '('value (String 'v)))
    (AsStruct '('key (String '1)) '('subkey (String 'd)) '('value (String 'v)))
    (AsStruct '('key (String '3)) '('subkey (String 'b)) '('value (String 'v)))
))
(let list2 (Take list1 (Uint64 '0)))

(let data (Mux '(list2 list1)))

(let data (LMap data (lambda '(stream)
  (FlatMap stream (lambda '(v) (block '(
    (let key (Visit v '0 (lambda '(item) (Member item 'key)) '1 (lambda '(item) (Member item 'key))))
    (return (Just (AsStruct '('original_row v) '('key key))))
  ))))
)))

(let world (Write! world res_sink (Key) data '('('type))))

(let world (Commit! world res_sink))

(return world)
)
        )";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TEmptyConstraintNode>(exprRoot, "FlatMap", "");
    CheckConstraint<TEmptyConstraintNode>(exprRoot, "Take", "Empty");
    CheckConstraint<TVarIndexConstraintNode>(exprRoot, "Visit", "VarIndex(0:0,0:1)");
    CheckConstraint<TVarIndexConstraintNode>(exprRoot, "Just", "VarIndex(0:0,0:1,1:1)");
}

Y_UNIT_TEST(MultiWithEmptyAndUnknownLambdaMulti) {
    for (const TStringBuf map : {"Map", "FlatMap"}) {
        const auto s = TStringBuilder() << R"((
            (let res (DataSink 'result))
            (let list (AsList (AsStruct '('key (String 'value)))))
            (let empty (Take list (Uint64 '0)))
            (let data (Mux '(empty list)))
            (let data (LMap data (lambda '(stream)
                ()" << map << R"( stream (lambda '(row)
                    )" << (map == "FlatMap" ? "(Just " : "")
                                        << R"((AsStruct '('original_row row) '('constant (String 'value))))"
                                        << (map == "FlatMap" ? ")" : "") << R"(
                ))
            )))
            (let world (Write! world res (Key) data '()))
            (return (Commit! world res))
        ))";

        for (const TStringBuf flag : {"", "FixMultiConstraintInference", "DisableFixMultiConstraintInference"}) {
            TExprContext exprCtx;
            const auto exprRoot = ParseAndAnnotate(s, exprCtx, {.OptimizerFlag = flag});
            const bool fixMultiInference = flag == "FixMultiConstraintInference";
            CheckConstraint<TEmptyConstraintNode>(exprRoot, "Take", "Empty");
            CheckConstraint<TMultiConstraintNode>(exprRoot, "Mux", "Multi(1:{})");
            // The constant field prevents MakeCommon from inferring Multi in either mode.
            CheckConstraints<TMultiConstraintNode>(exprRoot, "AsStruct", {"", ""});
            CheckConstraints<TVarIndexConstraintNode>(exprRoot, "AsStruct", {"", "VarIndex(0:0,1:1)"});
            CheckConstraint<TEmptyConstraintNode>(exprRoot, map, fixMultiInference ? "" : "Empty");
            CheckConstraint<TMultiConstraintNode>(exprRoot, map, "");
            CheckConstraint<TEmptyConstraintNode>(exprRoot, "LMap", fixMultiInference ? "" : "Empty");
            CheckConstraint<TMultiConstraintNode>(exprRoot, "LMap", "");
        }
    }
}

Y_UNIT_TEST(VisitWithoutRowUsageInOneBranch) {
    const TStringBuf s = R"(
(
#comment
(let res_sink (DataSink 'result))

(let list1 (AsList
    (AsStruct '('key (String '4)) '('subkey (String 'c)) '('value (String 'v)))
    (AsStruct '('key (String '1)) '('subkey (String 'd)) '('value (String 'v)))
    (AsStruct '('key (String '3)) '('subkey (String 'b)) '('value (String 'v)))
))
(let list2 (Take list1 (Uint64 '0)))

(let data (Mux '(list1 list2)))

(let data (LMap data (lambda '(stream)
    (FlatMap stream (lambda '(v) (block '(
        (return (Just
            (Visit v
                '0 (lambda '(item) (AsStruct '('key (String 'a)) '('subkey (String 'b))))
                '1 (lambda '(item) (AsStruct '('key (Member item 'key)) '('subkey (Member item 'subkey))))
            )
        ))
    ))))
)))

(let world (Write! world res_sink (Key) data '('('type))))

(let world (Commit! world res_sink))

(return world)
)
        )";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TEmptyConstraintNode>(exprRoot, "FlatMap", "");
    CheckConstraint<TEmptyConstraintNode>(exprRoot, "Take", "Empty");
    CheckConstraint<TVarIndexConstraintNode>(exprRoot, "Visit", "VarIndex(0:1,0:4294967295)");
}

Y_UNIT_TEST(VisitWithoutRowUsageInAllBranches) {
    const TStringBuf s = R"(
(
#comment
(let res_sink (DataSink 'result))

(let list1 (AsList
    (AsStruct '('key (String '4)) '('subkey (String 'c)) '('value (String 'v)))
    (AsStruct '('key (String '1)) '('subkey (String 'd)) '('value (String 'v)))
    (AsStruct '('key (String '3)) '('subkey (String 'b)) '('value (String 'v)))
))

(let list2 (AsList
    (AsStruct '('key (String '2)) '('subkey (String 'c)) '('value (String 'v)))
    (AsStruct '('key (String '5)) '('subkey (String 'd)) '('value (String 'v)))
    (AsStruct '('key (String '4)) '('subkey (String 'b)) '('value (String 'v)))
))

(let data (Mux '(list1 list2)))

(let data (LMap data (lambda '(stream)
    (FlatMap stream (lambda '(v) (block '(
        (let l (lambda '(item) (AsStruct '('key (Nothing (OptionalType (DataType 'String)))))))
        (return (Just (Visit v '0 l '1 l)))
    ))))
)))

(let world (Write! world res_sink (Key) data '('('type))))

(let world (Commit! world res_sink))

(return world)
)
        )";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TEmptyConstraintNode>(exprRoot, "FlatMap", "");
    CheckConstraint<TVarIndexConstraintNode>(exprRoot, "Visit", "");
}

Y_UNIT_TEST(StreamingConstraintPassing) {
    const TStringBuf s = R"((
        (let list (AsList (AsStruct '('key (Just (String '4))) '('subkey (String 'c)) '('value (String 'v)) '('"_yql_sys" (String 's)) '('"pref_col" (String 'p)))))
        (let streamingList (AssumeConstraints list '"{\"Streaming\" = [\"key\"]}"))

        (let unordered (Unordered streamingList))
        (let unorderedSubquery (UnorderedSubquery unordered))
        (let assumeUnique (AssumeUnique unorderedSubquery '('key)))
        (let assumeChopped (AssumeChopped assumeUnique '('key)))
        (let removePrefix (RemovePrefixMembers assumeChopped '('"pref_")))
        (let filter (Filter removePrefix (lambda '(item) (Exists (Member item 'key)))))
        (let orderedFilter (OrderedFilter filter (lambda '(item) (Exists (Member item 'key)))))
        (let pruneKeys (PruneKeys orderedFilter (lambda '(item) (Member item 'key))))
        (let skipNullMembers (SkipNullMembers pruneKeys '('key)))
        (let filterNullMembers (FilterNullMembers skipNullMembers '('key)))

        (let tupleList (AsList '((Just (String '4)) (String 'c) (String 'v))))
        (let streamingTupleList (AssumeConstraints tupleList '"{\"Streaming\" = [\"0\"]}"))
        (let skipNullElements (SkipNullElements streamingTupleList '('0)))
        (let filterNullElements (FilterNullElements skipNullElements '('0)))

        (let res (DataSink 'result))
        (let world (Write! world res (Key) filterNullMembers '()))
        (let world (Write! world res (Key) filterNullElements '()))
        (return (Commit! world res))
    ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "Unordered", "Streaming(key)");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "UnorderedSubquery", "Streaming(key)");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "AssumeUnique", "Streaming(key)");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "AssumeChopped", "Streaming(key)");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "RemovePrefixMembers", "Streaming(key)");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "Filter", "Streaming(key)");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "OrderedFilter", "Streaming(key)");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "PruneKeys", "Streaming(key)");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "SkipNullMembers", "Streaming(key)");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "FilterNullMembers", "Streaming(key)");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "SkipNullElements", "Streaming(0)");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "FilterNullElements", "Streaming(0)");
}

Y_UNIT_TEST(StreamingConstraintPassingThroughMap) {
    {
        const TStringBuf s = R"((
            (let regular (AsList (AsStruct '('key (String '1)))))
            (let streamingList (AssumeConstraints regular '"{\"Streaming\" = [\"key\"]}"))
            (let mapResult (Map streamingList (lambda '(item) (AddMember item 'extra (String 'x)))))
            (let flatMapResult (FlatMap streamingList (lambda '(item) (Just (AddMember item 'extra (String 'x))))))
            (let res (DataSink 'result))
            (let world (Write! world res (Key) mapResult '()))
            (let world (Write! world res (Key) flatMapResult '()))
            (return (Commit! world res))
        ))";

        TExprContext exprCtx;
        const auto exprRoot = ParseAndAnnotate(s, exprCtx);
        CheckConstraint<TStreamingConstraintNode>(exprRoot, "Map", "Streaming(key)");
        CheckConstraint<TStreamingConstraintNode>(exprRoot, "FlatMap", "Streaming(key)");
    }

    {
        const TStringBuf s = R"((
            (let regular (AsList (AsStruct '('key (String '1)))))
            (let streamingList (AssumeConstraints regular '"{\"Streaming\" = #}"))
            (let mapResult (Map streamingList (lambda '(item) (AsStruct '('value (Member item 'key))))))
            (let res (DataSink 'result))
            (let world (Write! world res (Key) mapResult '()))
            (return (Commit! world res))
        ))";

        TExprContext exprCtx;
        const auto exprRoot = ParseAndAnnotate(s, exprCtx);
        CheckConstraint<TStreamingConstraintNode>(exprRoot, "Map", "Streaming");
    }

    {
        const TStringBuf s = R"((
            (let regular (AsList (AsStruct '('ts (Timestamp '1)))))
            (let streamingList (AssumeConstraints regular '"{\"Streaming\" = [\"ts\"]}"))
            (let mapResult (Map streamingList (lambda '(item) (AsStruct
                '('ts (SafeCast (Member item 'ts) (OptionalType (DataType 'Datetime))))
            ))))
            (let res (DataSink 'result))
            (let world (Write! world res (Key) mapResult '()))
            (return (Commit! world res))
        ))";

        TExprContext exprCtx;
        const auto exprRoot = ParseAndAnnotate(s, exprCtx);
        CheckConstraint<TStreamingConstraintNode>(exprRoot, "Map", "Streaming");
    }

    {
        const TStringBuf s = R"((
            (let regular (AsList (AsStruct '('key (String '1)))))
            (let flatMapResult (FlatMap regular (lambda '(item) (AssumeConstraints (AsList item) '"{\"Streaming\" = [\"key\"]}"))))
            (let res (DataSink 'result))
            (let world (Write! world res (Key) flatMapResult '()))
            (return (Commit! world res))
        ))";

        TExprContext exprCtx;
        const auto exprRoot = ParseAndAnnotate(s, exprCtx);
        CheckConstraint<TStreamingConstraintNode>(exprRoot, "FlatMap", "Streaming(key)");
    }

    {
        const TStringBuf s = R"((
            (let regular (AsList (AsStruct '('key (String '1)))))
            (let streamingList (AssumeConstraints regular '"{\"Streaming\" = [\"key\"]}"))
            (let chained (Chain1Map streamingList
                (lambda '(item) (Uint64 '1))
                (lambda '(item state) (Inc state))))
            (let res (DataSink 'result))
            (let world (Write! world res (Key) chained '()))
            (return (Commit! world res))
        ))";

        TExprContext exprCtx;
        const auto exprRoot = ParseAndAnnotate(s, exprCtx);
        CheckConstraint<TStreamingConstraintNode>(exprRoot, "Chain1Map", "Streaming");
    }
}

Y_UNIT_TEST(StreamingConstraintExtend) {
    {
        const TStringBuf s = R"((
            (let regular (AsList (AsStruct '('key (String '1)))))
            (let streamingList (AssumeConstraints regular '"{\"Streaming\" = [\"key\"]}"))
            (let extended (Extend regular streamingList))
            (let res (DataSink 'result))
            (let world (Write! world res (Key) extended '()))
            (return (Commit! world res))
        ))";

        TExprContext exprCtx;
        const auto exprRoot = ParseAndAnnotate(s, exprCtx);
        CheckConstraint<TStreamingConstraintNode>(exprRoot, "Extend", "Streaming(key)");
    }

    {
        const TStringBuf s = R"((
            (let regular (AsList (AsStruct '('key (String '1)))))
            (let streamingList (AssumeConstraints regular '"{\"Streaming\" = [\"key\"]}"))
            (let extended (OrderedExtend regular streamingList))
            (let res (DataSink 'result))
            (let world (Write! world res (Key) extended '()))
            (return (Commit! world res))
        ))";

        TExprContext exprCtx;
        const auto exprRoot = ParseAndAnnotate(s, exprCtx);
        CheckConstraint<TStreamingConstraintNode>(exprRoot, "OrderedExtend", "Streaming(key)");
    }

    {
        const TStringBuf s = R"((
            (let regular (AsList (AsStruct '('key (String '1)))))
            (let streamingList (AssumeConstraints regular '"{\"Streaming\" = [\"key\"]}"))
            (let extended (OrderedExtend streamingList regular))
            (let res (DataSink 'result))
            (let world (Write! world res (Key) extended '()))
            (return (Commit! world res))
        ))";

        TExprContext exprCtx;
        const auto exprRoot = ParseAndAnnotate(s, exprCtx);
        CheckConstraint<TStreamingConstraintNode>(exprRoot, "OrderedExtend", "Streaming(key)");
    }

    {
        const TStringBuf s = R"((
            (let data1 (AsList (AsStruct '('key (String '1)))))
            (let data2 (AsList (AsStruct '('key (String '2)))))
            (let streaming1 (AssumeConstraints data1 '"{\"Streaming\" = [\"key\"]}"))
            (let streaming2 (AssumeConstraints data2 '"{\"Streaming\" = [\"key\"]}"))
            (let extended (Extend streaming1 streaming2))
            (let res (DataSink 'result))
            (let world (Write! world res (Key) extended '()))
            (return (Commit! world res))
        ))";

        TExprContext exprCtx;
        const auto exprRoot = ParseAndAnnotate(s, exprCtx);
        CheckConstraint<TStreamingConstraintNode>(exprRoot, "Extend", "Streaming(key)");
    }

    {
        const TStringBuf s = R"((
            (let regular (AsList (AsStruct '('key (String '1)) '('value (String 'x)))))
            (let streamingList (AssumeConstraints regular '"{\"Streaming\" = [\"key\"]}"))
            (let structType (StructType '('key (DataType 'String)) '('value (DataType 'String))))
            (let vt (VariantType (TupleType structType structType)))
            (let mapped (FlatMap streamingList (lambda '(item)
                (Extend
                    (AsList (Variant item '0 vt))
                    (AsList (Variant (AsStruct '('key (String 'constant)) '('value (Member item 'value))) '1 vt))
                )
            )))
            (let result (Map mapped (lambda '(item) (VariantItem item))))
            (let res (DataSink 'result))
            (let world (Write! world res (Key) result '()))
            (return (Commit! world res))
        ))";

        TExprContext exprCtx;
        const auto exprRoot = ParseAndAnnotate(s, exprCtx);
        CheckConstraint<TMultiConstraintNode>(exprRoot, "FlatMap", "Multi(0:{Streaming(key)},1:{Streaming})");
    }
}

Y_UNIT_TEST(StreamingConstraintFailsOnWindowFunctions) {
    const TStringBuf calcOverWindow = R"((
        (let optDate (OptionalType (DataType 'Date)))
        (let data (AsList (AsStruct '('"a" (Just (Date '"17494"))) '('"b" (Int32 '1)))))
        (let streamingData (AssumeConstraints data '"{\"Streaming\" = [\"a\"]}"))

        (let rowType (StructType '('"a" optDate) '('"b" (DataType 'Int32))))
        (let sortTraits (SortTraits (ListType rowType) (Bool 'true) (lambda '(row) (Member row '"a"))))
        (let countTraits (WindowTraits rowType
            (lambda '(row) (Uint64 '1))
            (lambda '(row state) (Inc state))
            (lambda '(row state) (Void))
            (lambda '(state) state)
            (Uint64 '0)
        ))

        (let result (CalcOverWindow streamingData '('"b") sortTraits '((WinOnRows '('('begin (Void)) '('end (Int32 '0)) '('sortSpec sortTraits)) '('Count0 countTraits)))))

        (let res (DataSink 'result))
        (let world (Write! world res (Key) result '()))
        (return (Commit! world res))
    ))";

    const TStringBuf calcOverSessionWindow = R"((
        (let optDate (OptionalType (DataType 'Date)))
        (let data (AsList (AsStruct '('"a" (Just (Date '"17494"))) '('"b" (Int32 '1)))))
        (let streamingData (AssumeConstraints data '"{\"Streaming\" = [\"a\"]}"))

        (let rowType (StructType '('"a" optDate) '('"b" (DataType 'Int32))))
        (let sortTraits (SortTraits (ListType rowType) (Bool 'true) (lambda '(row) (Member row '"a"))))
        (let countTraits (WindowTraits rowType
            (lambda '(row) (Uint64 '1))
            (lambda '(row state) (Inc state))
            (lambda '(row state) (Void))
            (lambda '(state) state)
            (Uint64 '0)
        ))

        (let result (CalcOverSessionWindow streamingData '('"b") sortTraits '((WinOnRows '('('begin (Void)) '('end (Int32 '0)) '('sortSpec sortTraits)) '('Count0 countTraits))) (Void) '()))

        (let res (DataSink 'result))
        (let world (Write! world res (Key) result '()))
        (return (Commit! world res))
    ))";

    const TStringBuf calcOverWindowGroup = R"((
        (let optDate (OptionalType (DataType 'Date)))
        (let data (AsList (AsStruct '('"a" (Just (Date '"17494"))) '('"b" (Int32 '1)))))
        (let streamingData (AssumeConstraints data '"{\"Streaming\" = [\"a\"]}"))

        (let rowType (StructType '('"a" optDate) '('"b" (DataType 'Int32))))
        (let sortTraits (SortTraits (ListType rowType) (Bool 'true) (lambda '(row) (Member row '"a"))))
        (let countTraits (WindowTraits rowType
            (lambda '(row) (Uint64 '1))
            (lambda '(row state) (Inc state))
            (lambda '(row state) (Void))
            (lambda '(state) state)
            (Uint64 '0)
        ))

        (let result (CalcOverWindowGroup streamingData '('('('"b") sortTraits '((WinOnRows '('('begin (Void)) '('end (Int32 '0)) '('sortSpec sortTraits)) '('Count0 countTraits)))))))

        (let res (DataSink 'result))
        (let world (Write! world res (Key) result '()))
        (return (Commit! world res))
    ))";

    constexpr TStringBuf expectedError = "Window function over streaming input is not supported";
    TExprContext exprCtx;
    ParseAndAnnotate(calcOverWindow, exprCtx, {.ExpectedError = expectedError});
    ParseAndAnnotate(calcOverSessionWindow, exprCtx, {.ExpectedError = expectedError});
    ParseAndAnnotate(calcOverWindowGroup, exprCtx, {.ExpectedError = expectedError});
}

Y_UNIT_TEST(StreamingConstraintFailsOnEquiJoin) {
    auto testEquiJoin = [](TStringBuf joinType, bool streamingLeft, bool streamingRight, TStringBuf expectedError) {
        auto text = TStringBuilder() << R"((
            (let list1 (AsList (AsStruct '('key (String '1)))))
            )" << (streamingLeft ? R"((let list1 (AssumeConstraints list1 '"{\"Streaming\" = [\"key\"]}")))" : "")
                                     << R"((let list2 (AsList (AsStruct '('key (String '2))))))"
                                     << (streamingRight ? R"((let list2 (AssumeConstraints list2 '"{\"Streaming\" = [\"key\"]}")))" : "")
                                     << R"((let join (EquiJoin '(list1 'a) '(list2 'b) '()" << joinType << R"( 'a 'b '('a 'key) '('b 'key) '()) '()))
            (let res (DataSink 'result))
            (let world (Write! world res (Key) (LazyList join) '()))
            (return (Commit! world res))
        ))";

        TExprContext exprCtx;
        ParseAndAnnotate(text, exprCtx, {.ExpectedError = expectedError});
    };

    TExprContext exprCtx;
    testEquiJoin("'Right", /*sl=*/true, /*sr=*/false, "Streaming left input is not supported for RIGHT join");
    testEquiJoin("'RightOnly", /*sl=*/true, /*sr=*/false, "Streaming left input is not supported for RIGHT ONLY join");
    testEquiJoin("'Left", /*sl=*/false, /*sr=*/true, "Streaming right input is not supported for LEFT join");
    testEquiJoin("'LeftOnly", /*sl=*/false, /*sr=*/true, "Streaming right input is not supported for LEFT ONLY join");
    testEquiJoin("'Full", /*sl=*/true, /*sr=*/false, "Streaming inputs are not supported for FULL OUTER join");
    testEquiJoin("'Full", /*sl=*/false, /*sr=*/true, "Streaming inputs are not supported for FULL OUTER join");
    testEquiJoin("'Exclusion", /*sl=*/true, /*sr=*/false, "Streaming inputs are not supported for EXCLUSION join");
    testEquiJoin("'Exclusion", /*sl=*/false, /*sr=*/true, "Streaming inputs are not supported for EXCLUSION join");
}

Y_UNIT_TEST(MatchRecognize) {
    const TStringBuf s = R"((
        (let list (AsList (AsStruct '('"dt" (Timestamp '1000)))))
        (let streamingData (AssumeConstraints list '"{\"Streaming\" = [\"dt\"]}"))

        (let rowType (StructType '('"dt" (DataType 'Timestamp))))
        (let rowTypeMarked (StructType '('"dt" (DataType 'Timestamp)) '('"_yql_OutOfOrder" (DataType 'Bool))))

        (let measures (MatchRecognizeMeasuresCallables rowType '() '() '()))
        (let defines (MatchRecognizeDefines rowType '() '()))
        (let params (MatchRecognizeParams measures 'RowsPerMatch_OneRow '('"AfterMatchSkip_NextRow" '"") (MatchRecognizePattern) defines))
        (let mr (MatchRecognize streamingData (lambda '(row) '()) '() (Void) params))

        (let flowData (ToFlow streamingData))
        (let timeOrder (TimeOrderRecover flowData
            (lambda '(row) (Member row '"dt"))
            (Interval '"-10000")
            (Interval '"10000")
            (Uint32 '1000)))
        (let measuresCore (MatchRecognizeMeasuresCallables rowTypeMarked '() '() '()))
        (let definesCore (MatchRecognizeDefines rowTypeMarked '() '()))
        (let paramsCore (MatchRecognizeParams measuresCore 'RowsPerMatch_OneRow '('"AfterMatchSkip_NextRow" '"") (MatchRecognizePattern) definesCore))
        (let mrCore (MatchRecognizeCore timeOrder (lambda '(row) '()) '() paramsCore '('('"Streaming" '"1"))))

        (let res (DataSink 'result))
        (let world (Write! world res (Key) mr '()))
        (let world (Write! world res (Key) (ForwardList mrCore) '()))
        (return (Commit! world res))
    ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx, {.EnableMatchRecognize = true});
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "MatchRecognize", "Streaming");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "TimeOrderRecover", "Streaming(dt)");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "MatchRecognizeCore", "Streaming");
}

Y_UNIT_TEST(StreamingConstraintAggregate) {
    for (const bool streamingInput : {false, true}) {
        for (const bool empty : {false, true}) {
            const TString s = TStringBuilder() << R"((
                (let rowType (StructType '('key (DataType 'String))))
                (let list )" << (empty ? "(List (ListType rowType))" : "(AsList (AsStruct '('key (String '1))))")
                                               << ")"
                                               << (streamingInput ? R"((let list (AssumeConstraints list '"{\"Streaming\" = #}")))" : "")
                                               << "(let aggr (Aggregate list '('key) '() " << "'()" << R"())
                (let res (DataSink 'result))
                (let world (Write! world res (Key) aggr '()))
                (return (Commit! world res))
            ))";

            TExprContext exprCtx;
            const auto exprRoot = ParseAndAnnotate(s, exprCtx);
            CheckConstraint<TStreamingConstraintNode>(exprRoot, "Aggregate", streamingInput ? "Streaming" : "");
            CheckConstraint<TEmptyConstraintNode>(exprRoot, "Aggregate", empty ? "Empty" : "");
            CheckConstraint<TUniqueConstraintNode>(exprRoot, "Aggregate", "Unique((key))");
            CheckConstraint<TDistinctConstraintNode>(exprRoot, "Aggregate", "Distinct((key))");
        }
    }

    {
        const TStringBuf s = R"((
            (let list (AsList (AsStruct '('key (String '1)) '('time (Timestamp '1000)))))
            (let streamingList (AssumeConstraints list '"{\"Streaming\" = [\"key\"]}"))
            (let aggr (Aggregate streamingList '('key) '() '()))
            (let res (DataSink 'result))
            (let world (Write! world res (Key) aggr '()))
            (return (Commit! world res))
        ))";

        TExprContext exprCtx;
        const auto exprRoot = ParseAndAnnotate(s, exprCtx);
        CheckConstraint<TStreamingConstraintNode>(exprRoot, "Aggregate", "Streaming");
    }

    {
        const TStringBuf s = R"((
            (let list (AsList (AsStruct '('key (String '1)) '('time (Timestamp '1000)))))
            (let streamingList (AssumeConstraints list '"{\"Streaming\" = [\"key\"]}"))
            (let hoppingTraits (HoppingTraits (ListItemType (TypeOf streamingList))
                (lambda '(row) (Member row 'time))
                (Interval '1000)
                (Interval '2000)
                (Interval '500)
                'true
                'v1))
            (let aggr (Aggregate streamingList '('key) '() '('('"hopping" hoppingTraits))))
            (let res (DataSink 'result))
            (let world (Write! world res (Key) aggr '()))
            (return (Commit! world res))
        ))";

        TExprContext exprCtx;
        const auto exprRoot = ParseAndAnnotate(s, exprCtx);
        CheckConstraint<TStreamingConstraintNode>(exprRoot, "Aggregate", "Streaming");
    }

    {
        const TStringBuf s = R"((
            (let list (AsList (AsStruct '('key (String '1)) '('time (Timestamp '1000)))))
            (let streamingList (AssumeConstraints list '"{\"Streaming\" = #}"))
            (let hoppingTraits (HoppingTraits (ListItemType (TypeOf streamingList))
                (lambda '(row) (Member row 'time))
                (Interval '1000)
                (Interval '2000)
                (Interval '500)
                'true
                'v1))
            (let aggr (Aggregate streamingList '('key) '() '('('"hopping" hoppingTraits))))
            (let res (DataSink 'result))
            (let world (Write! world res (Key) aggr '()))
            (return (Commit! world res))
        ))";

        TExprContext exprCtx;
        const auto exprRoot = ParseAndAnnotate(s, exprCtx);
        CheckConstraint<TStreamingConstraintNode>(exprRoot, "Aggregate", "Streaming");
    }

    {
        const TStringBuf s = R"((
            (let list (AsList (AsStruct '('event_time (Timestamp '1000)) '('ts (String 'x)))))
            (let streamingList (AssumeConstraints list '"{\"Streaming\" = #}"))
            (let watermarked (WatermarkGenerator streamingList (lambda '(row) (Member row 'event_time)) '()))
            (let hoppingTraits (HoppingTraits (ListItemType (TypeOf watermarked))
                (lambda '(row) (Member row 'event_time))
                (Interval '1000)
                (Interval '2000)
                (Interval '500)
                'true
                'v1))
            (let aggr (Aggregate watermarked '('group0) '() '('('"hopping" '('group0 hoppingTraits)))))
            (let projected (FlatMap aggr (lambda '(row) (Just (AsStruct '('event_time (Member row 'group0)))))))
            (let res (DataSink 'result))
            (let world (Write! world res (Key) projected '()))
            (return (Commit! world res))
        ))";

        TExprContext exprCtx;
        const auto exprRoot = ParseAndAnnotate(s, exprCtx);
        CheckConstraint<TStreamingConstraintNode>(exprRoot, "Aggregate", "Streaming(group0)");
        CheckConstraint<TStreamingConstraintNode>(exprRoot, "FlatMap", "Streaming(event_time)");
    }

    {
        const TStringBuf s = R"((
            (let list (AsList (AsStruct '('payload (AsStruct '('event_time (Timestamp '1000)))) '('value (String 'x)))))
            (let streamingList (AssumeConstraints list '"{\"Streaming\" = #}"))
            (let timeExtractor (lambda '(row) (Member (Member row 'payload) 'event_time)))
            (let watermarked (WatermarkGenerator streamingList timeExtractor '()))
            (let hoppingTraits (HoppingTraits (ListItemType (TypeOf watermarked))
                timeExtractor
                (Interval '1000)
                (Interval '2000)
                (Interval '500)
                'true
                'v1))
            (let aggr (Aggregate watermarked '('group0) '() '('('"hopping" '('group0 hoppingTraits)))))
            (let res (DataSink 'result))
            (let world (Write! world res (Key) aggr '()))
            (return (Commit! world res))
        ))";

        TExprContext exprCtx;
        const auto exprRoot = ParseAndAnnotate(s, exprCtx);
        CheckConstraint<TStreamingConstraintNode>(exprRoot, "WatermarkGenerator", "Streaming(payload;event_time)");
        CheckConstraint<TStreamingConstraintNode>(exprRoot, "Aggregate", "Streaming(group0)");
    }
}

Y_UNIT_TEST(StreamingConstraintShuffleByKeys) {
    {
        const TStringBuf s = R"((
            (let res (DataSink 'result))
            (let list (AsList
                (AsStruct '('key (Just (String '4))) '('subkey (Just (String 'c))) '('value (Just (String 'x))))
                (AsStruct '('key (Just (String '1))) '('subkey (Just (String 'b))) '('value (Just (String 'y))))
            ))
            (let streamingList (AssumeConstraints list '"{\"Streaming\" = [\"key\"]}"))
            (let extractor (lambda '(item) '((Member item 'key) (Member item 'subkey))))
            (let aggr (PartitionsByKeys streamingList extractor (Void) (Void)
                (lambda '(stream) (Condense1 stream (lambda '(row) row)
                    (lambda '(row state) (IsKeySwitch row state extractor extractor))
                    (lambda '(row state) row)
                ))
            ))
            (let world (Write! world res (Key) aggr '()))
            (return (Commit! world res))
        ))";

        TExprContext exprCtx;
        ParseAndAnnotate(s, exprCtx, {.ExpectedError = "Reducing by keys of streaming input is not supported"});
    }

    {
        const TStringBuf s = R"((
            (let res (DataSink 'result))
            (let list (AsList
                (AsStruct '('key (Just (String '4))) '('subkey (Just (String 'c))) '('value (Just (String 'x))))
                (AsStruct '('key (Just (String '1))) '('subkey (Just (String 'b))) '('value (Just (String 'y))))
            ))
            (let streamingList (AssumeConstraints list '"{\"Streaming\" = [\"key\"]}"))
            (let aggr (ShuffleByKeys streamingList
                (lambda '(item) '((Member item 'key) (Member item 'subkey)))
                (lambda '(stream) (Take stream (Uint64 '100)))
            ))
            (let world (Write! world res (Key) aggr '()))
            (return (Commit! world res))
        ))";

        TExprContext exprCtx;
        const auto exprRoot = ParseAndAnnotate(s, exprCtx);
        CheckConstraint<TStreamingConstraintNode>(exprRoot, "ShuffleByKeys", "Streaming(key)");
    }
}

Y_UNIT_TEST(DirectStreamingConstraintWithSwitch) {
    const auto s = R"((
(let res (DataSink 'result))

(let list1 (AsList
    (AsStruct '('key (String '4)) '('subkey (String 'c)) '('value (String 'v)) '('event_time (Timestamp '4)))
    (AsStruct '('key (String '1)) '('subkey (String 'd)) '('value (String 'v)) '('event_time (Timestamp '1)))
    (AsStruct '('key (String '3)) '('subkey (String 'b)) '('value (String 'v)) '('event_time (Timestamp '3)))
))
(let list1 (AssumeConstraints list1 '"{\"Streaming\" = [\"event_time\"]}"))

(let list2 (AsList
    (AsStruct '('key (String '2)) '('subkey (String 'c)) '('value (String 'v)) '('event_time (Timestamp '2)))
    (AsStruct '('key (String '5)) '('subkey (String 'd)) '('value (String 'v)) '('event_time (Timestamp '5)))
    (AsStruct '('key (String '4)) '('subkey (String 'b)) '('value (String 'v)) '('event_time (Timestamp '4)))
))
(let list2 (AssumeConstraints list2 '"{\"Streaming\" = [\"event_time\"]}"))

(let data (Mux '(list1 list2)))

(let data (Switch (Iterator data) '0 '('0) (lambda '(s) (FlatMap s (lambda '(item) (Just item)))) '('1) (lambda '(s) s)))

(let stripped (RemovePrefixMembers data '('event_)))
(let result (Nth (Demux data) '1))

(let world (Write! world res (Key) (Collect stripped) '()))
(let world (Write! world res (Key) (Collect result) '()))
(let world (Commit! world res))
(return world)
))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "Mux", "Streaming");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "Switch", "Streaming");
    CheckConstraint<TMultiConstraintNode>(exprRoot, "Switch", "Multi(0:{Streaming(event_time)},1:{Streaming(event_time)})");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "FlatMap", "Streaming(event_time)");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "RemovePrefixMembers", "Streaming");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "Demux", "Streaming");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "Nth", "Streaming(event_time)");
}

Y_UNIT_TEST(DetailedStreamingConstraintWithNonVariantSwitch) {
    const TStringBuf s = R"((
        (let data (AsList (AsStruct '('ts (Timestamp '1)) '('value (String 'x)))))
        (let streaming (AssumeConstraints data '"{\"Streaming\" = [\"ts\"]}"))
        (let switched (Switch (Iterator streaming) '0 '('0) (lambda '(items) items)))
        (let res (DataSink 'result))
        (let world (Write! world res (Key) (Collect switched) '()))
        (return (Commit! world res))
    ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "Switch", "Streaming(ts)");
}

Y_UNIT_TEST(StreamingConstraintSimplificationForTuple) {
    TExprContext ctx;
    const auto* itemType = ctx.MakeType<TDataExprType>(EDataSlot::Timestamp);
    TVector<const TTypeAnnotationNode*> tupleItems = {
        ctx.MakeType<TListExprType>(itemType),
        ctx.MakeType<TListExprType>(itemType),
    };
    const auto* tupleType = ctx.MakeType<TTupleExprType>(tupleItems);
    const auto* detailed = ctx.MakeConstraint<TStreamingConstraintNode>(TPartOfConstraintBase::TPathType{"event_time"});

    const auto* simplified = detailed->GetSimplifiedForType(*tupleType, ctx);
    UNIT_ASSERT(!simplified->GetEventTime().Defined());
    UNIT_ASSERT(simplified->IsApplicableToType(*tupleType));
}

Y_UNIT_TEST(MultiItemStreamingConstraintWithSwitch) {
    const auto s = R"((
(let res (DataSink 'result))

(let list1 (AsList
    (AsStruct '('key (String '4)) '('subkey (String 'c)) '('value (String 'v)) '('event_time (Timestamp '4)))
    (AsStruct '('key (String '1)) '('subkey (String 'd)) '('value (String 'v)) '('event_time (Timestamp '1)))
    (AsStruct '('key (String '3)) '('subkey (String 'b)) '('value (String 'v)) '('event_time (Timestamp '3)))
))

(let list2 (AsList
    (AsStruct '('key (String '2)) '('subkey (String 'c)) '('value (String 'v)) '('event_time (Timestamp '2)))
    (AsStruct '('key (String '5)) '('subkey (String 'd)) '('value (String 'v)) '('event_time (Timestamp '5)))
    (AsStruct '('key (String '4)) '('subkey (String 'b)) '('value (String 'v)) '('event_time (Timestamp '4)))
))
(let list2 (AssumeConstraints list2 '"{\"Streaming\" = [\"event_time\"]}"))

(let data (Mux '(list1 list2)))

(let data (Switch (Iterator data) '0 '('0) (lambda '(s) (FlatMap s (lambda '(item) (Just item)))) '('1) (lambda '(s) s)))

(let result (Nth (Demux data) '0))

(let world (Write! world res (Key) (Collect result) '()))
(let world (Commit! world res))
(return world)
))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "Mux", "Streaming");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "Switch", "Streaming");
    CheckConstraint<TMultiConstraintNode>(exprRoot, "Switch", "Multi(0:{Streaming},1:{Streaming(event_time)})");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "FlatMap", "Streaming");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "Demux", "Streaming");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "Nth", "Streaming");
}

Y_UNIT_TEST(EmptyVariantSwitchPreservesStreaming) {
    const TStringBuf s = R"((
        (let res (DataSink 'result))
        (let list (AsList (AsStruct '('key (String '1)) '('event_time (Timestamp '1)))))
        (let streaming (AssumeConstraints list '"{\"Streaming\" = [\"event_time\"]}"))
        (let data (Mux '(streaming streaming)))
        (let switched (Switch (Iterator data)
            '0 '('0) (lambda '(items) (FlatMap items (lambda '(item) (Nothing (OptionalType (TypeOf item))))))
            '('1) (lambda '(items) (FlatMap items (lambda '(item) (Nothing (OptionalType (TypeOf item))))))))
        (let result (Nth (Demux switched) '0))
        (let world (Write! world res (Key) (Collect result) '()))
        (return (Commit! world res))
    ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TEmptyConstraintNode>(exprRoot, "Switch", "Empty");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "Switch", "Streaming");
}

Y_UNIT_TEST(StreamingConstraintEventTimeProjection) {
    struct TTestCase {
        std::string_view Query;
        std::string_view Callable;
        std::string_view Constraint;
    };

    for (const auto [query, callable, constraint] : std::vector<TTestCase>{
             {
                 .Query = "(let projected (Map watermarked (lambda '(row) (AsStruct '('renamed_ts (Member row 'ts)) '('value (Member row 'value))))))",
                 .Callable = "Map",
                 .Constraint = "Streaming(renamed_ts)",
             },
             {
                 .Query = "(let projected (Map watermarked (lambda '(row) (AsStruct '('value (Member row 'value))))))",
                 .Callable = "Map",
                 .Constraint = "Streaming",
             },
             {
                 .Query = "(let projected (Map watermarked (lambda '(row) (AsStruct '('ts1 (Member row 'ts)) '('ts2 (Member row 'ts))))))",
                 .Callable = "Map",
                 .Constraint = "Streaming(ts1|ts2)",
             },
             {
                 .Query = "(let projected (Map watermarked (lambda '(row) (AsStruct '('ts (SafeCast (Member row 'ts) (OptionalType (DataType 'Timestamp))))))))",
                 .Callable = "Map",
                 .Constraint = "Streaming(ts)",
             },
             {
                 .Query = "(let projected (Map watermarked (lambda '(row) (AsStruct '('ts (ToString (Member row 'ts)))))))",
                 .Callable = "Map",
                 .Constraint = "Streaming",
             },
             {
                 .Query = "(let projected watermarked)",
                 .Callable = "WatermarkGenerator",
                 .Constraint = "Streaming(ts)",
             },
             {
                 .Query = "(let projected (Map watermarked (lambda '(row) (AsStruct '('ts (Member row 'ts)) '('value (Member row 'value))))))",
                 .Callable = "Map",
                 .Constraint = "Streaming(ts)",
             },
             {
                 .Query = "(let projected (FlatMap watermarked (lambda '(row) (Just row))))",
                 .Callable = "FlatMap",
                 .Constraint = "Streaming(ts)",
             },
             {
                 .Query = "(let projected (Map watermarked (lambda '(row) (AddMember (AsStruct '('added_ts (Member row 'ts)) '('value (Member row 'value))) 'extra (String 'y)))))",
                 .Callable = "Map",
                 .Constraint = "Streaming(added_ts)",
             },
             {
                 .Query = "(let projected (Map watermarked (lambda '(row) (AsStruct '('value (Member row 'value)) '('ts (Member row 'ts))))))",
                 .Callable = "Map",
                 .Constraint = "Streaming(ts)",
             },
             {
                 .Query = R"(
                    (let expanded (ExpandMap (ToFlow watermarked) (lambda '(row) (Member row 'ts) (Member row 'value))))
                    (let reordered (WideMap expanded (lambda '(ts value) value ts)))
                    (let narrowed (NarrowMap reordered (lambda '(value ts) (AsStruct '('value value) '('renamed_ts ts)))))
                    (let projected (Collect narrowed))
                 )",
                 .Callable = "NarrowMap",
                 .Constraint = "Streaming(renamed_ts)",
             },
             {
                 .Query = R"(
                    (let expanded (ExpandMap (ToFlow watermarked) (lambda '(row) (Member row 'ts) (Member row 'value))))
                    (let reordered (WideMap expanded (lambda '(ts value) value ts)))
                    (let narrowed (NarrowMap reordered (lambda '(value ts) (AsStruct '('value value)))))
                    (let projected (Collect narrowed))
                 )",
                 .Callable = "NarrowMap",
                 .Constraint = "Streaming",
             },
         }) {
        const TString s = TStringBuilder() << R"((
            (let data (AsList (AsStruct '('ts (Timestamp '1)) '('value (String 'x)))))
            (let streaming (AssumeConstraints data '"{\"Streaming\" = #}"))
            (let watermarked (WatermarkGenerator streaming (lambda '(row) (Member row 'ts)) '()))
            )" << query << R"(
            (let res (DataSink 'result))
            (let world (Write! world res (Key) projected '()))
            (return (Commit! world res))
        ))";

        TExprContext exprCtx;
        const auto exprRoot = ParseAndAnnotate(s, exprCtx);
        CheckConstraint<TStreamingConstraintNode>(exprRoot, callable, constraint);
    };
}

void CheckStreamingEventTimeAliases(
    const TExprNode::TPtr& exprRoot,
    TStringBuf callable,
    std::initializer_list<std::string_view> aliases) {
    const TStreamingConstraintNode* streaming = nullptr;
    VisitExpr(exprRoot, [&](const TExprNode::TPtr& node) {
        if (node->IsCallable(callable)) {
            streaming = node->GetConstraint<TStreamingConstraintNode>();
            UNIT_ASSERT(!node->GetConstraint<TPartOfStreamingConstraintNode>());
        }
        return !streaming;
    });
    UNIT_ASSERT(streaming);
    UNIT_ASSERT_VALUES_EQUAL(streaming->GetEventTimePaths().size(), aliases.size());
    for (const auto alias : aliases) {
        UNIT_ASSERT_C(streaming->IsEventTimePath(TPartOfConstraintBase::TPathType{alias}), "Missing event-time alias: " << alias);
    }
}

TString MakeEventTimeAliasAggregateProgram(TStringBuf alias) {
    return TStringBuilder() << R"((
        (let data (AsList (AsStruct '('t (String '2024-01-01T00:00:01Z)) '('other (String '2024-01-01T00:00:02Z)))))
        (let streaming (AssumeConstraints data '"{\"Streaming\" = #}"))
        (let watermarked (WatermarkGenerator streaming (lambda '(row) (SafeCast (Member row 't) (OptionalType (DataType 'Timestamp)))) '()))
        (let projected (Map watermarked (lambda '(row) (AsStruct
            '('t (Member row 't))
            '('event_time )" << alias
                            << R"()
        ))))
        (let traits (HoppingTraits (ListItemType (TypeOf projected))
            (lambda '(row) (SafeCast (Member row 'event_time) (OptionalType (DataType 'Timestamp))))
            (Interval '1000) (Interval '2000) (Interval '500) 'true 'v1))
        (let aggr (Aggregate projected '('group0) '() '('('hopping '('group0 traits)))))
        (let res (DataSink 'result))
        (let world (Write! world res (Key) aggr '()))
        (return (Commit! world res))
    ))";
}

Y_UNIT_TEST(AggregateHoppingAllowsEventTimeAlias) {
    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(MakeEventTimeAliasAggregateProgram(
                                               "(SafeCast (Member row 't) (OptionalType (DataType 'Timestamp)))"), exprCtx);
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "Map", "Streaming(t|event_time)");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "Aggregate", "Streaming(group0)");
    CheckStreamingEventTimeAliases(exprRoot, "Map", {"t", "event_time"});
}

Y_UNIT_TEST(AggregateHoppingRejectsUnrelatedAlias) {
    for (const TStringBuf alias : {
             "(SafeCast (Member row 'other) (OptionalType (DataType 'Timestamp)))",
             "(+ (SafeCast (Member row 't) (OptionalType (DataType 'Timestamp))) (Interval '1000))",
         }) {
        TExprContext exprCtx;
        ParseAndAnnotate(MakeEventTimeAliasAggregateProgram(alias), exprCtx,
                         {.ExpectedError = "HoppingWindow time extractor does not match assigned event time (expected: t, got: event_time)"});
    }
}

Y_UNIT_TEST(HoppingWindowAliasAfterTwoProjections) {
    const TStringBuf s = R"((
        (let data (AsList (AsStruct '('t (String '2024-01-01T00:00:01Z)))))
        (let streaming (AssumeConstraints data '"{\"Streaming\" = #}"))
        (let watermarked (WatermarkGenerator streaming (lambda '(row) (SafeCast (Member row 't) (OptionalType (DataType 'Timestamp)))) '()))
        (let aliases (Map watermarked (lambda '(row) (AsStruct
            '('t (Member row 't))
            '('event_time (SafeCast (Member row 't) (OptionalType (DataType 'Timestamp))))
        ))))
        (let projected (Map aliases (lambda '(row) (AsStruct '('renamed_time (Member row 'event_time))))))
        (let interval (Interval '1000000))
        (let map (lambda '(item) (AsStruct)))
        (let reduce (lambda '(lhs rhs) (AsStruct)))
        (let hopping (MultiHoppingCore (Iterator projected) (lambda '(row) (Uint32 '0))
            (lambda '(row) (Member row 'renamed_time)) interval interval interval 'true map reduce map map reduce
            (lambda '(key state time) (AsStruct '('group0 time))) '"0" 'group0))
        (let res (DataSink 'result))
        (let world (Write! world res (Key) (ForwardList hopping) '()))
        (return (Commit! world res))
    ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraints<TStreamingConstraintNode>(exprRoot, "Map", {"Streaming(renamed_time)", "Streaming(t|event_time)"});
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "MultiHoppingCore", "Streaming(group0)");
}

Y_UNIT_TEST(Chain1MapStreamingEventTimeAliases) {
    const TStringBuf query = R"((
        (let data (AsList (AsStruct '('t (String '2024-01-01T00:00:01Z)))))
        (let streaming (AssumeConstraints data '"{\"Streaming\" = [\"t\"]}"))
        (let aliases (Map streaming (lambda '(row) (AsStruct '('a (Member row 't)) '('b (Member row 't))))))
        (let chained (Chain1Map aliases
            (lambda '(row) (AsStruct '('ts (Member row 'a))))
            (lambda '(row prev) (AsStruct '('ts (Member row 'b))))))
        (let traits (HoppingTraits (ListItemType (TypeOf chained))
            (lambda '(row) (SafeCast (Member row 'ts) (OptionalType (DataType 'Timestamp))))
            (Interval '1000) (Interval '2000) (Interval '500) 'true 'v1))
        (let aggr (Aggregate chained '('group0) '() '('('hopping '('group0 traits)))))
        (let res (DataSink 'result))
        (return (Commit! (Write! world res (Key) aggr '()) res))
    ))";
    TExprContext ctx;
    const auto root = ParseAndAnnotate(query, ctx);
    CheckStreamingEventTimeAliases(root, "Map", {"a", "b"});
    CheckStreamingEventTimeAliases(root, "Chain1Map", {"ts"});
    CheckConstraint<TStreamingConstraintNode>(root, "Aggregate", "Streaming(group0)");
}

Y_UNIT_TEST(WideChain1MapStreamingEventTimeAliases) {
    const TStringBuf query = R"((
        (let data (AsList (AsStruct '('t (String '2024-01-01T00:00:01Z)) '('value (String 'x)))))
        (let streaming (AssumeConstraints data '"{\"Streaming\" = [\"t\"]}"))
        (let aliases (ExpandMap (ToFlow streaming) (lambda '(row) (Member row 't) (Member row 't) (Member row 'value))))
        (let chained (WideChain1Map aliases
            (lambda '(a b value) a b value)
            (lambda '(a b value x y z) b value a)))
        (let result (NarrowMap chained (lambda '(x y z) (AsStruct '('ts x) '('y y) '('z z)))))
        (let res (DataSink 'result))
        (return (Commit! (Write! world res (Key) (Collect result) '()) res))
    ))";
    TExprContext ctx;
    const auto root = ParseAndAnnotate(query, ctx);
    CheckStreamingEventTimeAliases(root, "ExpandMap", {"0", "1"});
    CheckStreamingEventTimeAliases(root, "WideChain1Map", {"0"});
    CheckStreamingEventTimeAliases(root, "NarrowMap", {"ts"});
}

Y_UNIT_TEST(StreamingEventTimeAliasesWideProjection) {
    const TStringBuf s = R"((
        (let data (AsList (AsStruct '('t (String '2024-01-01T00:00:01Z)) '('value (String 'x)))))
        (let streaming (AssumeConstraints data '"{\"Streaming\" = #}"))
        (let watermarked (WatermarkGenerator streaming (lambda '(row) (SafeCast (Member row 't) (OptionalType (DataType 'Timestamp)))) '()))
        (let expanded (ExpandMap (ToFlow watermarked) (lambda '(row) (Member row 't) (Member row 'value))))
        (let aliases (WideMap expanded (lambda '(t value) t (SafeCast t (OptionalType (DataType 'Timestamp))) value)))
        (let narrowed (NarrowMap aliases (lambda '(t event_time value) (AsStruct '('event_time event_time) '('value value)))))
        (let res (DataSink 'result))
        (let world (Write! world res (Key) (Collect narrowed) '()))
        (return (Commit! world res))
    ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "WideMap", "Streaming(0|1)");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "NarrowMap", "Streaming(event_time)");
    CheckStreamingEventTimeAliases(exprRoot, "WideMap", {"0", "1"});
}

Y_UNIT_TEST(StreamingEventTimeAliasesAfterExtractMembers) {
    for (const TStringBuf projection : {
             "(let projected (ExtractMembers aliases '('event_time)))",
             "(let projected (FlatMap watermarked (lambda '(row) (ExtractMembers (Just (AsStruct '('t (Member row 't)) '('event_time (SafeCast (Member row 't) (OptionalType (DataType 'Timestamp)))))) '('event_time)))))",
         }) {
        const TString program = TStringBuilder() << R"((
            (let data (AsList (AsStruct '('t (String '2024-01-01T00:00:01Z)))))
            (let streaming (AssumeConstraints data '"{\"Streaming\" = #}"))
            (let watermarked (WatermarkGenerator streaming (lambda '(row) (SafeCast (Member row 't) (OptionalType (DataType 'Timestamp)))) '()))
            (let aliases (FlatMap watermarked (lambda '(row) (Just (AsStruct
                '('t (Member row 't))
                '('event_time (SafeCast (Member row 't) (OptionalType (DataType 'Timestamp)))))))))
            )" << projection << R"(
            (let traits (HoppingTraits (ListItemType (TypeOf projected))
                (lambda '(row) (Member row 'event_time))
                (Interval '1000) (Interval '2000) (Interval '500) 'true 'v1))
            (let aggr (Aggregate projected '('group0) '() '('('hopping '('group0 traits)))))
            (let res (DataSink 'result))
            (let world (Write! world res (Key) aggr '()))
            (return (Commit! world res))
        ))";
        TExprContext ctx;
        const auto root = ParseAndAnnotate(program, ctx);
        CheckConstraint<TStreamingConstraintNode>(root, "Aggregate", "Streaming(group0)");
        // Inside the lambda ExtractMembers has an Optional result and carries
        // transient lineage, not a sequence-level Streaming constraint.
        CheckConstraint<TStreamingConstraintNode>(root, projection.Contains("FlatMap") ? "FlatMap" : "ExtractMembers", "Streaming(event_time)");
    }
}

Y_UNIT_TEST(StreamingEventTimeAliasesProjectionSerialization) {
    TExprContext ctx;
    const auto root = ParseAndAnnotate(MakeEventTimeAliasAggregateProgram(
                                           "(SafeCast (Member row 't) (OptionalType (DataType 'Timestamp)))"), ctx);
    bool found = false;
    VisitExpr(root, [&](const TExprNode::TPtr& node) {
        if (node->IsCallable("Map")) {
            found = true;
            const auto serialized = node->GetConstraintSet().ToYson();
            TExprContext otherCtx;
            const auto restored = otherCtx.MakeConstraintSet(serialized);
            const auto streaming = restored.GetConstraint<TStreamingConstraintNode>();
            UNIT_ASSERT(streaming);
            UNIT_ASSERT(streaming->IsEventTimePath(TPartOfConstraintBase::TPathType{"t"}));
            UNIT_ASSERT(streaming->IsEventTimePath(TPartOfConstraintBase::TPathType{"event_time"}));
        }
        return true;
    });
    UNIT_ASSERT(found);
}

Y_UNIT_TEST(StreamingConstraintEventTimeWideCastProjection) {
    const TStringBuf s = R"((
        (let data (AsList (AsStruct '('ts (String '2024-01-01T00:00:01Z)) '('value (String 'x)))))
        (let streaming (AssumeConstraints data '"{\"Streaming\" = #}"))
        (let watermarked (WatermarkGenerator streaming (lambda '(row) (SafeCast (Member row 'ts) (OptionalType (DataType 'Timestamp)))) '()))
        (let expanded (ExpandMap (ToFlow watermarked) (lambda '(row) (Member row 'ts) (Member row 'value))))
        (let filteredWide (WideFilter expanded (lambda '(ts value) (== value value))))
        (let projectedWide (WideMap filteredWide (lambda '(ts value) (SafeCast ts (OptionalType (DataType 'Timestamp))) value)))
        (let narrowed (NarrowMap projectedWide (lambda '(event_time value) (AsStruct '('event_time event_time) '('value value)))))
        (let projected (Collect narrowed))

        (let res (DataSink 'result))
        (let world (Write! world res (Key) projected '()))
        (return (Commit! world res))
    ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "WatermarkGenerator", "Streaming(ts)");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "WideFilter", "Streaming(0)");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "WideMap", "Streaming(0)");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "NarrowMap", "Streaming(event_time)");
}

Y_UNIT_TEST(StreamingConstraintEventTimeWideCastProjectionWithAliases) {
    const TStringBuf s = R"((
        (let data (AsList (AsStruct '('ts (String '2024-01-01T00:00:01Z)) '('value (String 'x)))))
        (let streaming (AssumeConstraints data '"{\"Streaming\" = #}"))
        (let watermarked (WatermarkGenerator streaming (lambda '(row) (SafeCast (Member row 'ts) (OptionalType (DataType 'Timestamp)))) '()))
        (let expanded (ExpandMap (ToFlow watermarked) (lambda '(row) (Member row 'ts) (Member row 'value))))
        (let aliases (WideMap expanded (lambda '(t value) value t (SafeCast t (OptionalType (DataType 'Timestamp))))))
        (let filteredWide (WideFilter aliases (lambda '(value t ts) (== value value))))
        (let narrowed (NarrowMap filteredWide (lambda '(value ts event_time) (AsStruct '('event_time event_time) '('value value)))))
        (let projected (Collect narrowed))

        (let res (DataSink 'result))
        (let world (Write! world res (Key) projected '()))
        (return (Commit! world res))
    ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "WatermarkGenerator", "Streaming(ts)");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "WideMap", "Streaming(1|2)");
    CheckStreamingEventTimeAliases(exprRoot, "WideMap", {"1", "2"});
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "WideFilter", "Streaming(1|2)");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "NarrowMap", "Streaming(event_time)");
}

Y_UNIT_TEST(StreamingConstraintEventTimeFlatMapPreservesRawTime) {
    const TStringBuf s = R"((
        (let data (AsList (AsStruct '('time (Uint64 '1)) '('level (String 'error)))))
        (let streaming (AssumeConstraints data '"{\"Streaming\" = #}"))
        (let watermarked (WatermarkGenerator streaming (lambda '(row) (SafeCast (Member row 'time) (OptionalType (DataType 'Timestamp)))) '()))
        (let filtered (FlatMap watermarked (lambda '(row) (OptionalIf (== (Member row 'level) (String 'error)) row))))
        (let projected (Collect filtered))

        (let res (DataSink 'result))
        (let world (Write! world res (Key) projected '()))
        (return (Commit! world res))
    ))";

    TExprContext exprCtx;
    const auto exprRoot = ParseAndAnnotate(s, exprCtx);
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "WatermarkGenerator", "Streaming(time)");
    CheckConstraint<TStreamingConstraintNode>(exprRoot, "FlatMap", "Streaming(time)");
}

} // Y_UNIT_TEST_SUITE(TYqlExprConstraints)

} // namespace NYql
