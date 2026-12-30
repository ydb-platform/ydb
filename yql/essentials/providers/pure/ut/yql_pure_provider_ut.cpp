#include "yql_pure_provider.h"

#include <library/cpp/testing/unittest/registar.h>
#include <yql/essentials/core/facade/yql_facade.h>
#include <yql/essentials/core/services/yql_transform_pipeline.h>
#include <yql/essentials/core/peephole_opt/yql_opt_peephole_physical.h>
#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/core/yql_opt_utils.h>
#include <yql/essentials/providers/common/provider/yql_provider_names.h>
#include <yql/essentials/providers/result/provider/yql_result_provider.h>
#include <yql/essentials/core/file_storage/impl/file_storage.h>
#include <yql/essentials/core/file_storage/proto/file_storage.pb.h>
#include <yql/essentials/core/qplayer/storage/memory/yql_qstorage_memory.h>
#include <yql/essentials/minikql/invoke_builtins/mkql_builtins.h>
#include <yql/essentials/minikql/mkql_function_registry.h>
#include <yql/essentials/providers/common/proto/gateways_config.pb.h>
#include <yql/essentials/public/result_format/yql_result_format_response.h>

#include <library/cpp/yson/node/node_io.h>

#include <util/system/user.h>
#include <util/stream/file.h>
#include <util/string/printf.h>
#include <util/string/strip.h>
#include <util/string/builder.h>

namespace NYql {

namespace {

void EnableFixedPartitionsByKeysAndLMapBehavior(TTypeAnnotationContext& types) {
    types.FixedPartitionsByKeysAndLMapBehavior = true;
}

struct TParseAndAnnotateSettings {
    void (*ConfigureTypes)(TTypeAnnotationContext&) = nullptr;
    bool EnablePeephole = false;
    TStringBuf ExpectedError;
};

TExprNode::TPtr ParseAndAnnotate(const TStringBuf program, TExprContext& exprCtx, const TParseAndAnnotateSettings& settings = {}) {
    TAstParseResult astRes = ParseAst(program);
    UNIT_ASSERT_C(astRes.IsOk(), astRes.Issues.ToString());
    TExprNode::TPtr exprRoot;
    UNIT_ASSERT_C(CompileExpr(*astRes.Root, exprRoot, exprCtx, nullptr, nullptr), exprCtx.IssueManager.GetIssues().ToString());

    auto functionRegistry = NKikimr::NMiniKQL::CreateFunctionRegistry(NKikimr::NMiniKQL::CreateBuiltinRegistry());
    auto typeAnnotationContext = MakeIntrusive<TTypeAnnotationContext>();
    typeAnnotationContext->RandomProvider = CreateDeterministicRandomProvider(1);
    if (settings.ConfigureTypes) {
        settings.ConfigureTypes(*typeAnnotationContext);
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
    if (settings.EnablePeephole) {
        pipeline.Add(CreateFunctorTransformer([typeAnnotationContext](TExprNode::TPtr input, TExprNode::TPtr& output, TExprContext& ctx) {
                         bool hasNonDeterministicFunctions = false;
                         return PeepHoleOptimizeNode(input, output, ctx, *typeAnnotationContext, /*typeAnnotator=*/nullptr,
                                                     hasNonDeterministicFunctions, {.WithFinalStageRules = false});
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

struct TSettings {
    bool SExpr = false;
    TVector<TString> EnabledFlags;
    TVector<TString> EnabledHostSettings;
    bool Pretty = false;
    TQContext QContext;
    TUserDataTable UserData;
    TFileStoragePtr FileStorage;
};

TString Run(const TString& query, TSettings settings = {}, TString* statistics = nullptr) {
    auto functionRegistry = NKikimr::NMiniKQL::CreateFunctionRegistry(NKikimr::NMiniKQL::CreateBuiltinRegistry());
    TVector<TDataProviderInitializer> dataProvidersInit;
    dataProvidersInit.push_back(GetPureDataProviderInitializer());
    TProgramFactory factory(/*useRepeatableRandomAndTimeProviders=*/true, functionRegistry.Get(), 0ULL, dataProvidersInit, "ut");
    factory.AddUserDataTable(settings.UserData);
    factory.SetFileStorage(settings.FileStorage);
    TGatewaysConfig config;
    for (const auto& name : settings.EnabledFlags) {
        auto* flag = config.MutableYqlCore()->AddFlags();
        flag->SetName(name);
        flag->AddArgs("true");
    }
    for (const auto& name : settings.EnabledHostSettings) {
        auto* setting = config.MutableRuntimeSettings()->AddHostSettings();
        setting->SetName(name);
        setting->SetValue("true");
    }
    factory.SetGatewaysConfig(&config);
    TProgramPtr program = factory.Create("-stdin-", query, {}, EHiddenMode::Disable, settings.QContext);
    program->ConfigureYsonResultFormat(settings.Pretty ? NYson::EYsonFormat::Pretty : NYson::EYsonFormat::Text);
    bool parseRes;
    if (settings.SExpr) {
        parseRes = program->ParseYql();
    } else {
        parseRes = program->ParseSql();
    }

    if (!parseRes) {
        TStringStream err;
        program->PrintErrorsTo(err);
        UNIT_FAIL(err.Str());
    }

    if (!program->Compile(GetUsername())) {
        TStringStream err;
        program->PrintErrorsTo(err);
        UNIT_FAIL(err.Str());
    }

    TProgram::TStatus status = program->Run(GetUsername());
    if (status == TProgram::TStatus::Error) {
        TStringStream err;
        program->PrintErrorsTo(err);
        UNIT_FAIL(err.Str());
    }

    if (statistics) {
        auto stats = program->GetStatistics(/*totalOnly=*/true);
        UNIT_ASSERT(stats);
        *statistics = *stats;
    }

    return program->ResultsAsString();
}

} // namespace

Y_UNIT_TEST_SUITE(TPureProviderTests) {
Y_UNIT_TEST(SuppressLangVersionWarnings) {
    auto registry = NKikimr::NMiniKQL::CreateFunctionRegistry(NKikimr::NMiniKQL::CreateBuiltinRegistry());
    TProgramFactory factory(/*useRepeatableRandomAndTimeProviders=*/true, registry.Get(), 0ULL, {}, "ut");
    TString attrs;

    const auto check = [&](TLangVersion version, TLangVersion maxVersion, bool valid, TStringBuf diagnostic) {
        factory.SetLanguageVersion(version);
        factory.SetMaxLanguageVersion(maxVersion);
        auto program = factory.Create("-stdin-", "(return world)", {}, EHiddenMode::Disable);
        program->SetOperationAttrsYson(attrs);
        UNIT_ASSERT_VALUES_EQUAL(program->ParseYql(), valid);
        const auto issues = program->Issues();
        if (diagnostic.empty()) {
            UNIT_ASSERT_C(issues.Empty(), issues.ToString());
        } else {
            UNIT_ASSERT_STRING_CONTAINS(issues.ToString(), diagnostic);
        }
    };

    const auto version = MakeLangVersion(2025, 1);
    check(version, MakeLangVersion(2027, 1), true, "is deprecated");
    check(version, MakeLangVersion(2028, 1), true, "is unsupported");
    attrs = "{suppress_langver_warnings=%false;}";
    check(version, MakeLangVersion(2027, 1), true, "is deprecated");
    attrs = "{suppress_langver_warnings=\"false\";}";
    check(version, MakeLangVersion(2027, 1), true, "is deprecated");
    attrs = "{suppress_langver_warnings=\"0\";}";
    check(version, MakeLangVersion(2027, 1), true, "is deprecated");
    attrs = "{suppress_langver_warnings=\"unknown\";}";
    check(version, MakeLangVersion(2027, 1), true, "is deprecated");
    attrs = "{suppress_langver_warnings=\"true\";}";
    check(version, MakeLangVersion(2027, 1), true, {});
    attrs = "{suppress_langver_warnings=\"1\";}";
    check(version, MakeLangVersion(2027, 1), true, {});
    attrs = "{";
    check(version, MakeLangVersion(2027, 1), false, "Invalid operation attributes");
    attrs = "{suppress_langver_warnings=<source=test>%true;}";
    check(version, MakeLangVersion(2027, 1), true, {});
    attrs = "{suppress_langver_warnings=%true;}";
    check(version, MakeLangVersion(2027, 1), true, {});
    check(version, MakeLangVersion(2028, 1), true, {});
    check(MakeLangVersion(2025, 99), GetMaxLangVersion(), false, "Invalid YQL language version");
    check(MakeLangVersion(2026, 1), version, false, "is not available");
}

Y_UNIT_TEST(MergedLangVersionWarningAttributes) {
    auto registry = NKikimr::NMiniKQL::CreateFunctionRegistry(NKikimr::NMiniKQL::CreateBuiltinRegistry());
    TProgramFactory factory(/*useRepeatableRandomAndTimeProviders=*/true, registry.Get(), 0ULL, {}, "ut");
    factory.SetLanguageVersion(MakeLangVersion(2025, 1));
    factory.SetMaxLanguageVersion(MakeLangVersion(2027, 1));

    TProjectSettings project;
    project.Attributes["suppress_langver_warnings"] = true;
    factory.SetProjectSettings(project);
    auto program = factory.Create("-stdin-", "(return world)", {}, EHiddenMode::Disable);
    UNIT_ASSERT(program->ParseYql());
    UNIT_ASSERT(program->Issues().Empty());

    program = factory.Create("-stdin-", "(return world)", {}, EHiddenMode::Disable);
    program->SetOperationAttrsYson("{suppress_langver_warnings=%false;}");
    UNIT_ASSERT(program->ParseYql());
    UNIT_ASSERT_STRING_CONTAINS(program->Issues().ToString(), "is deprecated");

    project.Attributes["suppress_langver_warnings"] = false;
    factory.SetProjectSettings(project);
    program = factory.Create("-stdin-", "(return world)", {}, EHiddenMode::Disable);
    program->SetOperationAttrsYson("{");
    program->SetOperationAttrsYson("{suppress_langver_warnings=\"1\";}");
    UNIT_ASSERT(program->ParseYql());
    UNIT_ASSERT(program->Issues().Empty());

    program = factory.Create("-stdin-", "(return world)", {}, EHiddenMode::Disable);
    program->SetOperationAttrsYson("{suppress_langver_warnings=%true;}");
    program->SetOperationAttrsYson("{unrelated=1;}");
    UNIT_ASSERT(program->ParseYql());
    UNIT_ASSERT_STRING_CONTAINS(program->Issues().ToString(), "is deprecated");
}

Y_UNIT_TEST(SwitchEmptyInputWithConstantHandler) {
    const TString query = R"((
        (let type (ListType (DataType 'String)))
        (let input (Iterator (Unpickle type (Pickle (List type)))))
        (let handler (lambda '(unused) (Iterator (AsList (String 'marker)))))
        (let result (Switch input '0 '('0) handler))
        (let sink (DataSink 'result))
        (let world (Write! world sink (Key) (Collect result) '()))
        (return (Commit! world sink))
    ))";
    const auto legacy = NYT::NodeFromYsonString(Run(query, {.SExpr = true}))[0]["Write"][0]["Data"];
    UNIT_ASSERT_VALUES_EQUAL(legacy.AsList().size(), 1U);
    UNIT_ASSERT_VALUES_EQUAL(legacy[0].AsString(), "marker");

    const auto optimizerOnly = NYT::NodeFromYsonString(Run(query, {.SExpr = true, .EnabledFlags = {"FixedSwitchBehavior"}}))[0]["Write"][0]["Data"];
    UNIT_ASSERT_C(optimizerOnly == legacy, NYT::NodeToYsonString(optimizerOnly));

    const auto fixed = NYT::NodeFromYsonString(Run(query, {.SExpr = true, .EnabledFlags = {"FixedSwitchBehavior"}, .EnabledHostSettings = {"FixedSwitchBehavior"}}))[0]["Write"][0]["Data"];
    UNIT_ASSERT(fixed.AsList().empty());
}

Y_UNIT_TEST(SwitchEmptyAlternativesWithIndependentHandlers) {
    for (const bool fixed : {false, true}) {
        TSettings settings{.SExpr = true};
        if (fixed) {
            settings.EnabledFlags = {"FixedSwitchBehavior"};
            settings.EnabledHostSettings = {"FixedSwitchBehavior"};
        }
        for (const bool liveHandlerEmits : {false, true}) {
            const auto query = Sprintf(R"((
                (let empty (List (ListType (DataType 'String))))
                (let live (AsList (String 'input)))
                (let data (Iterator (Mux '(empty live empty))))
                (let result (Switch data '0
                    '('0 '2) (lambda '(unused) (Iterator (AsList (String 'absent))))
                    '('1) (lambda '(unused) (Iterator %s))))
                (let sink (DataSink 'result))
                (let world (Write! world sink (Key) (Collect result) '()))
                (return (Commit! world sink))
            ))", liveHandlerEmits ? "(AsList (String 'present))" : "empty");
            const auto data = NYT::NodeFromYsonString(Run(query, settings))[0]["Write"][0]["Data"];
            UNIT_ASSERT_VALUES_EQUAL(data.AsList().size(), size_t(!fixed) + size_t(liveHandlerEmits));
            if (!fixed) {
                UNIT_ASSERT_VALUES_EQUAL(data[0][0].AsString(), "0");
                UNIT_ASSERT_VALUES_EQUAL(data[0][1].AsString(), "absent");
            }
            if (liveHandlerEmits) {
                UNIT_ASSERT_VALUES_EQUAL(data.AsList().back()[0].AsString(), "1");
                UNIT_ASSERT_VALUES_EQUAL(data.AsList().back()[1].AsString(), "present");
            }
        }
    }
}

Y_UNIT_TEST(SwitchEmptyInputSkipsIndependentFlatMapSource) {
    const TString query = R"((
        (let type (ListType (DataType 'String)))
        (let input (Iterator (Unpickle type (Pickle (List type)))))
        (let condition (Unpickle (DataType 'Bool) (Pickle (Bool 'false))))
        (let source (Iterator (Ensure (AsList (String 'value)) condition (String 'unexpected_fetch))))
        (let handler (lambda '(items) (FlatMap source (lambda '(prefix)
            (Map items (lambda '(item) (Concat prefix item)))))))
        (let sink (DataSink 'result))
        (let world (Write! world sink (Key) (Collect (Switch input '0 '('0) handler)) '()))
        (return (Commit! world sink))
    ))";
    const auto fixed = NYT::NodeFromYsonString(Run(query, {.SExpr = true, .EnabledFlags = {"FixedSwitchBehavior"}, .EnabledHostSettings = {"FixedSwitchBehavior"}}))[0]["Write"][0]["Data"];
    UNIT_ASSERT(fixed.AsList().empty());
}

Y_UNIT_TEST(ToFlowScopeDependenciesDoNotRestartInput) {
    // A third row detects a restarted flow without letting the regression loop forever.
    for (const ui64 count : {0ULL, 1ULL, 2ULL}) {
        const TString query = TStringBuilder() << R"((
            (let list (Take (Unpickle (ListType (DataType 'Uint32)) (Pickle (AsList (Uint32 '1) (Uint32 '2)))) (Uint64 ')"
                                               << count << R"()))
            (let condition (Unpickle (DataType 'Bool) (Pickle (Bool 'true))))
            (let input (ToFlow (Ensure (ForwardList (Iterator list)) condition (String 'input))))
            (let one (Unpickle (ListType (DataType 'Uint32)) (Pickle (AsList (Uint32 '0)))))
            (let outer (ToFlow one (DependsOn input)))
            (let inner (ToFlow one (DependsOn input)))
            (let result (FlatMap outer (lambda '(first) (FlatMap inner (lambda '(second) input)))))
            (let sink (DataSink 'result))
            (let world (Write! world sink (Key) (Collect (Take result (Uint64 '3))) '()))
            (return (Commit! world sink))
        ))";
        const auto result = NYT::NodeFromYsonString(Run(query, {.SExpr = true}))[0]["Write"][0]["Data"];
        UNIT_ASSERT_VALUES_EQUAL_C(result.AsList().size(), count, NYT::NodeToYsonString(result));
        for (ui64 index = 0; index < count; ++index) {
            UNIT_ASSERT_VALUES_EQUAL(result[index].AsString(), ToString(index + 1));
        }
    }
}

/* TODO(YQL-21101): Re-enable when ToFlow scope dependencies are preserved.
Y_UNIT_TEST(ToFlowPreservesTransitiveScopeCaptures) {
    const TString query = R"((
        (let list (Unpickle (ListType (DataType 'Uint32)) (Pickle (AsList (Uint32 '1) (Uint32 '2)))))
        (let zero (Unpickle (ListType (DataType 'Uint32)) (Pickle (AsList (Uint32 '0)))))
        (let result (Map list (lambda '(left) (block '(
            (let scope (Map (ToFlow zero (DependsOn left)) (lambda '(item) (+ item left))))
            (let tagged (ToFlow zero (DependsOn scope)))
            (let actual (ToFlow (AsList left)))
            (return (Collect (OrderedExtend tagged actual)))
        )))))
        (let sink (DataSink 'result))
        (let world (Write! world sink (Key) result '()))
        (return (Commit! world sink))
    ))";
    const auto result = NYT::NodeFromYsonString(Run(query, {.SExpr = true}))[0]["Write"][0]["Data"];
    UNIT_ASSERT_C(result == NYT::NodeFromYsonString("[[\"0\";\"1\"];[\"0\";\"2\"]]"), NYT::NodeToYsonString(result));
}

*/

Y_UNIT_TEST(LMapEmptyInput) {
    for (const auto callable : {"LMap", "OrderedLMap"}) {
        // Each invocation needs its own single-pass output iterator.
        for (const auto handler : {"(AsList marker)", "(Just marker)", "(Iterator (AsList marker) (DependsOn stream))",
                                   "(AsList (Length (Collect stream)))", "(Just (Length (Collect stream)))",
                                   "(Map (Take stream (Uint64 '1)) (lambda '(row) marker))"}) {
            for (const bool empty : {true, false}) {
                const auto query = Sprintf(R"((
                    (let rows (Unpickle (ListType (DataType 'Int32)) (Pickle %s)))
                    (let input (ForwardList (Filter (ToFlow rows) (lambda '(row) (> row (Int32 '0))))))
                    (let marker (Uint64 '2))
                    (let run (lambda '(xs) (%s xs (lambda '(stream) %s))))
                    (let result '((Apply run rows) (Apply run input)))
                    (let sink (DataSink 'result))
                    (let world (Write! world sink (Key) result '()))
                    (return (Commit! world sink))
                ))", empty ? "(List (ListType (DataType 'Int32)))" : "(AsList (Int32 '1) (Int32 '2))", callable, handler);
                const auto data = NYT::NodeFromYsonString(Run(query, {.SExpr = true, .EnabledFlags = {"FixedPartitionsByKeysAndLMapBehavior"}}))[0]["Write"][0]["Data"];
                UNIT_ASSERT_VALUES_EQUAL(data.AsList().size(), 2U);
                for (const auto& result : data.AsList()) {
                    UNIT_ASSERT_VALUES_EQUAL_C(result.AsList().size(), empty ? 0U : 1U, query << NYT::NodeToYsonString(data));
                    if (!empty) {
                        UNIT_ASSERT_VALUES_EQUAL(result[0].AsString(), "2");
                    }
                }
            }
        }
    }
}

Y_UNIT_TEST(LMapKeepsAllStreamResults) {
    for (const auto callable : {"LMap", "OrderedLMap"}) {
        for (const auto handler : {"(Iterator rows)", "stream"}) {
            const auto query = Sprintf(R"((
                (let rows (Unpickle (ListType (DataType 'Int32)) (Pickle (AsList (Int32 '1) (Int32 '2)))))
                (let result (%s rows (lambda '(stream) %s)))
                (let sink (DataSink 'result))
                (let world (Write! world sink (Key) result '()))
                (return (Commit! world sink))
            ))", callable, handler);
            const auto data = NYT::NodeFromYsonString(Run(query, {.SExpr = true, .EnabledFlags = {"FixedPartitionsByKeysAndLMapBehavior"}}))[0]["Write"][0]["Data"];
            UNIT_ASSERT_C(data == NYT::NodeFromYsonString(R"(["1";"2"])"), NYT::NodeToYsonString(data));
        }
    }
}

Y_UNIT_TEST(LMapDoesNotDrainInputAfterHandlerFinishes) {
    const auto query = R"((
        (let rows (Unpickle (ListType (DataType 'Int32)) (Pickle (AsList (Int32 '1) (Int32 '2)))))
        (let input (Filter (ToFlow rows) (lambda '(x) (Ensure (Bool 'true) (== x (Int32 '1)) (String 'unexpected_second_row)))))
        (let result (LMap (ForwardList input) (lambda '(stream) (AsList (Length (Collect (Take stream (Uint64 '1))))))))
        (let sink (DataSink 'result))
        (let world (Write! world sink (Key) result '()))
        (return (Commit! world sink))
    ))";
    const auto data = NYT::NodeFromYsonString(Run(query, {.SExpr = true, .EnabledFlags = {"FixedPartitionsByKeysAndLMapBehavior"}}))[0]["Write"][0]["Data"];
    UNIT_ASSERT_VALUES_EQUAL(data.AsList().size(), 1U);
    UNIT_ASSERT_VALUES_EQUAL(data[0].AsString(), "1");
}

Y_UNIT_TEST(ChopperSingleGroupEmptyInput) {
    for (const TStringBuf adapter : {"Iterator", "ToFlow"}) {
        for (const bool empty : {true, false}) {
            const TString query = TStringBuilder() << R"((
                (let list (Unpickle (ListType (DataType 'Int32)) (Pickle )"
                                                   << (empty ? "(List (ListType (DataType 'Int32)))" : "(AsList (Int32 '1))") << R"()))
                (let result (Chopper ()" << adapter << R"( list) (lambda '(item) (Int32 '0))
                    (lambda '(key item) (Bool 'false))
                    (lambda '(key items) ()" << adapter
                                                   << R"( (AsList (Length (Collect items)))))))
                (let sink (DataSink 'result))
                (let world (Write! world sink (Key) (Collect result) '()))
                (return (Commit! world sink))
            ))";
            const auto result = NYT::NodeFromYsonString(Run(query, {.SExpr = true, .EnabledFlags = {"FixedPartitionsByKeysAndLMapBehavior"}}))[0]["Write"][0]["Data"];
            UNIT_ASSERT_VALUES_EQUAL_C(result.AsList().size(), empty ? 0 : 1, query);
            if (!empty) {
                UNIT_ASSERT_VALUES_EQUAL(result[0].AsString(), "1");
            }
        }
    }
}

void CheckPartitionsByKeysEmptyInput(TStringBuf input, TStringBuf output, bool empty, bool constantKey, bool sorted, bool consuming) {
    const TString query = TStringBuilder() << R"((
        (let list (Unpickle (ListType (DataType 'Int32)) (Pickle )"
                                           << (empty ? "(List (ListType (DataType 'Int32)))" : "(AsList (Int32 '2) (Int32 '1))") << R"()))
        (let result (PartitionsByKeys )" << input
                                           << " (lambda '(item) " << (constantKey ? "(Int32 '0)" : "item") << ") "
                                           << (sorted ? "(Bool 'true) (lambda '(item) item)" : "(Void) (Void)")
                                           << " (lambda '(items) (Apply (lambda '(rows) " << output << ") "
                                           << (consuming ? "(Extend (Collect (Map items (lambda '(item) (String 'result)))) (AsList (String 'result)))" : "(AsList (String 'result))")
                                           << R"())))
        (let sink (DataSink 'result))
        (let world (Write! world sink (Key) (Collect result) '()))
        (return (Commit! world sink))
    ))";
    const auto result = NYT::NodeFromYsonString(Run(query, {.SExpr = true, .EnabledFlags = {"FixedPartitionsByKeysAndLMapBehavior"}}))[0]["Write"][0]["Data"];
    UNIT_ASSERT_VALUES_EQUAL_C(result.AsList().size(), empty ? 0 : (consuming ? 3 : 1), query);
    for (const auto& item : result.AsList()) {
        UNIT_ASSERT_VALUES_EQUAL(item.AsString(), "result");
    }
}

Y_UNIT_TEST(PartitionsByKeysChopperKind) {
    for (const auto& [input, inputKind] : {std::pair{"list", ETypeAnnotationKind::List},
                                           std::pair{"(Iterator list)", ETypeAnnotationKind::Stream},
                                           std::pair{"(ToFlow list)", ETypeAnnotationKind::Flow}}) {
        for (const bool consuming : {false, true}) {
            const TString query = TStringBuilder() << R"((
            (let list (Unpickle (ListType (DataType 'Int32)) (Pickle (AsList (Int32 '1) (Int32 '2)))))
            (let result (PartitionsByKeys )" << input
                                                   << R"( (lambda '(item) (Int32 '0)) (Void) (Void)
                (lambda '(items) (Map )" << (consuming ? "items" : "list")
                                                   << R"( (lambda '(item) (+ item (Int32 '1)))))))
            (let sink (DataSink 'result))
            (let world (Write! world sink (Key) (Collect result) '()))
            (return (Commit! world sink))
        ))";
            TExprContext ctx;
            const auto root = ParseAndAnnotate(query, ctx, {.ConfigureTypes = EnableFixedPartitionsByKeysAndLMapBehavior, .EnablePeephole = true});
            const auto partition = FindNode(root, [consuming](const TExprNode::TPtr& node) {
                return consuming ? node->IsCallable("Chopper") : node->IsCallable("OrderedFlatMap") && node->Head().IsCallable("Take");
            });
            UNIT_ASSERT_C(partition, query);
            if (!consuming) {
                UNIT_ASSERT(partition->Head().Tail().IsCallable("Uint64"));
                UNIT_ASSERT_VALUES_EQUAL(partition->Head().Tail().Head().Content(), "1");
            }
            const auto expectedKind = consuming && inputKind == ETypeAnnotationKind::List ? ETypeAnnotationKind::Stream : inputKind;
            UNIT_ASSERT_VALUES_EQUAL(partition->Head().GetTypeAnn()->GetKind(), expectedKind);
            UNIT_ASSERT_VALUES_EQUAL(partition->GetTypeAnn()->GetKind(), expectedKind);
        }
    }
}

Y_UNIT_TEST(PartitionsByKeysResultType) {
    for (const TStringBuf input : {"list", "(Iterator list)", "(ToFlow list)"}) {
        for (const TStringBuf output : {"rows", "(Iterator rows)", "(ToFlow rows)"}) {
            const TString query = TStringBuilder() << R"((
                (let list (Unpickle (ListType (DataType 'Int32)) (Pickle (AsList (Int32 '1)))))
                (let rows (AsList (String 'result)))
                (let result (PartitionsByKeys )" << input
                                                   << R"( (lambda '(item) (Int32 '0)) (Void) (Void)
                    (lambda '(items) )" << output << R"()))
                (let sink (DataSink 'result))
                (let world (Write! world sink (Key) (Collect result) '()))
                (return (Commit! world sink))
            ))";
            TExprContext ctx;
            if (input == "list" && output != "rows") {
                ParseAndAnnotate(query, ctx, {.ConfigureTypes = EnableFixedPartitionsByKeysAndLMapBehavior, .ExpectedError = "PartitionsByKeys handler must return a List for List input"});
                continue;
            }
            const auto root = ParseAndAnnotate(query, ctx, {.ConfigureTypes = EnableFixedPartitionsByKeysAndLMapBehavior});
            const auto partition = FindNode(root, [](const TExprNode::TPtr& node) { return node->IsCallable("PartitionsByKeys"); });
            UNIT_ASSERT(partition);
            UNIT_ASSERT_VALUES_EQUAL(partition->GetTypeAnn()->GetKind(), partition->Head().GetTypeAnn()->GetKind());
        }
    }
}

Y_UNIT_TEST(PartitionsByKeysRejectsStreamingListHandler) {
    for (const TStringBuf rows : {"(List (ListType (DataType 'Int32)))", "(AsList (Int32 '1))"}) {
        for (const TStringBuf output : {"(Iterator items)", "(ToFlow items)", "(Iterator list)", "(ToFlow list)"}) {
            const TString query = TStringBuilder() << R"((
                (let list )" << rows << R"()
                (let result (PartitionsByKeys list (lambda '(item) (Int32 '0)) (Void) (Void)
                    (lambda '(items) )" << output << R"()))
                (let sink (DataSink 'result))
                (let world (Write! world sink (Key) (Collect result) '()))
                (return (Commit! world sink))
            ))";
            TExprContext ctx;
            ParseAndAnnotate(query, ctx, {.ConfigureTypes = EnableFixedPartitionsByKeysAndLMapBehavior, .ExpectedError = "PartitionsByKeys handler must return a List for List input"});
        }
    }
}

Y_UNIT_TEST(PartitionsByKeysEmptyInput) {
    for (const TStringBuf input : {"list", "(Iterator list)", "(ToFlow list)",
                                   "(ForwardList (Filter (ToFlow list) (lambda '(item) (> item (Int32 '0)))))"}) {
        for (const TStringBuf output : {"rows", "(Iterator rows)", "(ToFlow rows)"}) {
            if ((input == "list" || input.StartsWith("(ForwardList")) && output != "rows") {
                continue;
            }
            for (const bool empty : {true, false}) {
                for (const bool constantKey : {true, false}) {
                    for (const bool sorted : {true, false}) {
                        for (const bool consuming : {true, false}) {
                            CheckPartitionsByKeysEmptyInput(input, output, empty, constantKey, sorted, consuming);
                        }
                    }
                }
            }
        }
    }
}

Y_UNIT_TEST(PartitionsByKeysRepeatableList) {
    const TString query = R"((
        (let list (Unpickle (ListType (DataType 'Int32)) (Pickle (AsList (Int32 '1) (Int32 '2)))))
        (let result (PartitionsByKeys list (lambda '(item) (Int32 '0)) (Void) (Void)
            (lambda '(items) (Map (AsList (Int32 '1) (Int32 '2))
                (lambda '(initial) (Fold items initial (lambda '(item state) (+ item state))))))))
        (let sink (DataSink 'result))
        (let world (Write! world sink (Key) result '()))
        (return (Commit! world sink))
    ))";
    const auto result = NYT::NodeFromYsonString(Run(query, {.SExpr = true, .EnabledFlags = {"FixedPartitionsByKeysAndLMapBehavior"}}))[0]["Write"][0]["Data"];
    UNIT_ASSERT_VALUES_EQUAL(result.AsList().size(), 2);
    UNIT_ASSERT_VALUES_EQUAL(result[0].AsString(), "4");
    UNIT_ASSERT_VALUES_EQUAL(result[1].AsString(), "5");
}

Y_UNIT_TEST(PartitionsByKeysListResult) {
    const TString query = R"((
        (let list (Unpickle (ListType (DataType 'Int32)) (Pickle (AsList (Int32 '1) (Int32 '2)))))
        (let checked (OrderedMap (LazyList list) (lambda '(item)
            (+ item (Int32 '1)))))
        (let result (PartitionsByKeys checked (lambda '(item) (Int32 '0)) (Void) (Void) (lambda '(items) items)))
        (let sink (DataSink 'result))
        (let world (Write! world sink (Key) (Take result (Uint64 '1)) '()))
        (return (Commit! world sink))
    ))";
    const auto result = NYT::NodeFromYsonString(Run(query, {.SExpr = true, .EnabledFlags = {"FixedPartitionsByKeysAndLMapBehavior"}}))[0]["Write"][0]["Data"];
    UNIT_ASSERT_VALUES_EQUAL(result.AsList().size(), 1);
    UNIT_ASSERT_VALUES_EQUAL(result[0].AsString(), "2");
}

Y_UNIT_TEST(PartitionsByKeysHandlerLength) {
    for (const ui64 count : {0ULL, 1ULL, 2ULL}) {
        const TString query = TStringBuilder() << R"((
            (let list (Take (AsList (Int32 '1) (Int32 '2)) (Uint64 ')"
                                               << count << R"()))
            (let filtered (Filter (LazyList list) (lambda '(item) (> item (Int32 '0)))))
            (let checked (OrderedMap filtered (lambda '(item)
                (+ item (Int32 '1)))))
            (let result (PartitionsByKeys checked (lambda '(item) (Int32 '0)) (Void) (Void)
                (lambda '(items) (AsList (Length items)))))
            (let sink (DataSink 'result))
            (let world (Write! world sink (Key) result '()))
            (return (Commit! world sink))
        ))";
        const auto result = NYT::NodeFromYsonString(Run(query, {.SExpr = true, .EnabledFlags = {"FixedPartitionsByKeysAndLMapBehavior"}}))[0]["Write"][0]["Data"];
        UNIT_ASSERT_VALUES_EQUAL(result.AsList().size(), count ? 1 : 0);
        if (count) {
            UNIT_ASSERT_VALUES_EQUAL(result[0].AsString(), ToString(count));
        }
    }
}

Y_UNIT_TEST(PartitionsByKeysStreamingHandlerStaysLazy) {
    for (const TStringBuf output : {"items", "(ToFlow items)"}) {
        const TString query = TStringBuilder() << R"((
            (let list (Unpickle (ListType (DataType 'Int32)) (Pickle (AsList (Int32 '1) (Int32 '2)))))
            (let checked (OrderedMap (LazyList list) (lambda '(item)
                (Ensure item (== item (Int32 '1)) (String 'must_not_read_second_row)))))
            (let result (PartitionsByKeys (Iterator checked) (lambda '(item) (Int32 '0)) (Void) (Void)
                (lambda '(items) )" << output << R"()))
            (let sink (DataSink 'result))
            (let world (Write! world sink (Key) (Collect (Take result (Uint64 '1))) '()))
            (return (Commit! world sink))
        ))";
        const auto result = NYT::NodeFromYsonString(Run(query, {.SExpr = true, .EnabledFlags = {"FixedPartitionsByKeysAndLMapBehavior"}}))[0]["Write"][0]["Data"];
        UNIT_ASSERT_VALUES_EQUAL(result.AsList().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(result[0].AsString(), "1");
    }
}

Y_UNIT_TEST(PartitionsByKeysIndependentStreamingHandlerStaysLazy) {
    for (const TStringBuf adapter : {"Iterator", "ToFlow"}) {
        for (const ui64 count : {0ULL, 1ULL, 2ULL}) {
            const TString query = TStringBuilder() << R"((
                (let list (Take (Unpickle (ListType (DataType 'Int32)) (Pickle (AsList (Int32 '1) (Int32 '2)))) (Uint64 ')"
                                                   << count << R"()))
                (let input (Filter ()" << adapter << R"( list) (lambda '(item)
                    (Ensure (Bool 'true) (== item (Int32 '1)) (String 'second_row_evaluated)))))
                (let result (PartitionsByKeys input (lambda '(item) (Int32 '0)) (Void) (Void)
                    (lambda '(items) (AsList (Int32 '42)))))
                (let sink (DataSink 'result))
                (let world (Write! world sink (Key) (Collect (Take result (Uint64 '1))) '()))
                (return (Commit! world sink))
            ))";
            const auto result = NYT::NodeFromYsonString(Run(query, {.SExpr = true, .EnabledFlags = {"FixedPartitionsByKeysAndLMapBehavior"}}))[0]["Write"][0]["Data"];
            UNIT_ASSERT_C(result == NYT::NodeFromYsonString(count ? "[\"42\"]" : "[]"), NYT::NodeToYsonString(result));
        }
    }
}

Y_UNIT_TEST(PartitionsByKeysRepeatedForwardListArgument) {
    for (const ui64 count : {0ULL, 1ULL, 2ULL}) {
        const TString query = TStringBuilder() << R"((
            (let list (Unpickle (ListType (DataType 'Int32)) (Pickle (AsList (Int32 '1) (Int32 '2)))))
            (let limited (Take list (Uint64 ')" << count
                                               << ")))" << R"(
            (let input (ForwardList (ToFlow limited)))
            (let result (PartitionsByKeys input (lambda '(item) (Int32 '0)) (Void) (Void)
                (lambda '(items) (Extend items items))))
            (let sink (DataSink 'result))
            (let world (Write! world sink (Key) (Extend result result) '()))
            (return (Commit! world sink))
        ))";
        const auto result = NYT::NodeFromYsonString(Run(query, {.SExpr = true, .EnabledFlags = {"FixedPartitionsByKeysAndLMapBehavior"}}))[0]["Write"][0]["Data"];
        UNIT_ASSERT_VALUES_EQUAL(result.AsList().size(), 4 * count);
        for (ui64 index = 0; index < 4 * count; ++index) {
            UNIT_ASSERT_VALUES_EQUAL(result[index].AsString(), ToString(index % count + 1));
        }
    }
}

Y_UNIT_TEST(PartitionsByKeysHandlerRepeatedAccess) {
    for (const TStringBuf output : {"(Collect (Iterator items))", "(Collect (ToFlow items))", "(ForwardList (Iterator items))"}) {
        for (const bool empty : {false, true}) {
            const TString query = TStringBuilder() << R"((
                (let list (Unpickle (ListType (DataType 'Int32)) (Pickle (AsList (Int32 '1) (Int32 '2)))))
                (let result (PartitionsByKeys (Take list (Uint64 ')"
                                                   << (empty ? 0 : 2) << R"())
                    (lambda '(item) (Int32 '0)) (Void) (Void) (lambda '(items) )"
                                                   << output << R"()))
                (let sink (DataSink 'result))
                (let world (Write! world sink (Key) (AsList '((Length result) result)) '()))
                (return (Commit! world sink))
            ))";
            const auto result = NYT::NodeFromYsonString(Run(query, {.SExpr = true, .EnabledFlags = {"FixedPartitionsByKeysAndLMapBehavior"}}))[0]["Write"][0]["Data"];
            const auto expected = empty ? R"([["0";[]]])" : R"([["2";["1";"2"]]])";
            UNIT_ASSERT(result == NYT::NodeFromYsonString(expected));
        }
    }
}

/* TODO(YQL-21101): Re-enable when ToFlow scope dependencies are preserved.
Y_UNIT_TEST(PartitionsByKeysRepeatedInvocation) {
    for (const TStringBuf input : {"list", "(Iterator list (DependsOn offset))", "(ToFlow list (DependsOn offset))"}) {
        for (const bool consuming : {false, true}) {
            for (const bool empty : {false, true}) {
                const TString query = TStringBuilder() << R"((
                    (let list (Unpickle (ListType (DataType 'Int32)) (Pickle )"
                                                       << (empty ? "(List (ListType (DataType 'Int32)))" : "(AsList (Int32 '1) (Int32 '2))") << R"()))
                    (let result (Map (AsList (Int32 '10) (Int32 '20)) (lambda '(offset)
                        (Collect (PartitionsByKeys )" << input
                                                       << R"( (lambda '(item) (Int32 '0)) (Void) (Void)
                            (lambda '(items) )" << (consuming ? "(Map items (lambda '(item) (+ item offset)))" : "(AsList offset)")
                                                       << R"())))))
                    (let sink (DataSink 'result))
                    (let world (Write! world sink (Key) result '()))
                    (return (Commit! world sink))
                ))";
                const auto result = NYT::NodeFromYsonString(Run(query, {.SExpr = true, .EnabledFlags = {"FixedPartitionsByKeysAndLMapBehavior"}}))[0]["Write"][0]["Data"];
                const auto expected = empty ? "[[];[]]" : (consuming ? "[[\"11\";\"12\"];[\"21\";\"22\"]]" : "[[\"10\"];[\"20\"]]");
                UNIT_ASSERT_C(result == NYT::NodeFromYsonString(expected), query);
            }
        }
    }
}

*/

Y_UNIT_TEST(FolderPathWithEmbeddedFiles) {
    auto storage = CreateAsyncFileStorage(TFileStorageConfig());
    auto local = storage->PutInline("local");
    auto downloaded = storage->PutInline("downloaded");
    TUserDataTable files = {
        {TUserDataKey::File(TStringBuf("/lib/empty")), {.Type = EUserDataType::RAW_INLINE_DATA, .Data = ""}},
        {TUserDataKey::File(TStringBuf("/lib/nested/value")), {.Type = EUserDataType::RAW_INLINE_DATA, .Data = "embedded"}},
        {TUserDataKey::File(TStringBuf("/lib/local")), {.Type = EUserDataType::PATH, .Data = local->GetPath()}},
        {TUserDataKey::File(TStringBuf("/lib/downloaded")), {.Type = EUserDataType::URL, .Data = "https://example.invalid/file", .FrozenFile = downloaded}},
        {TUserDataKey::File(TStringBuf("/library/other")), {.Type = EUserDataType::RAW_INLINE_DATA, .Data = "other"}},
    };
    const auto query = R"((
        (let sink (DataSink 'result))
        (let folders (AsList (FolderPath '"/lib") (FolderPath '"/lib/nested")))
        (let world (Write! world sink (Key) folders '()))
        (return (Commit! world sink))
    ))";
    const auto result = Run(query, {.SExpr = true, .UserData = std::move(files), .FileStorage = storage});
    const auto folders = NYT::NodeFromYsonString(result)[0]["Write"][0]["Data"];
    const TFsPath folder(folders[0].AsString());
    UNIT_ASSERT_VALUES_EQUAL(folders[1].AsString(), (folder / "nested").GetPath() + '/');
    UNIT_ASSERT_VALUES_EQUAL(TFileInput(folder / "empty").ReadAll(), "");
    UNIT_ASSERT_VALUES_EQUAL(TFileInput(folder / "nested/value").ReadAll(), "embedded");
    UNIT_ASSERT_VALUES_EQUAL(TFileInput(folder / "local").ReadAll(), "local");
    UNIT_ASSERT_VALUES_EQUAL(TFileInput(folder / "downloaded").ReadAll(), "downloaded");
    UNIT_ASSERT(!(folder / "other").Exists());
}

Y_UNIT_TEST(FolderPathWithLocalFiles) {
    auto storage = CreateAsyncFileStorage(TFileStorageConfig());
    const auto folder = storage->GetTemp() / "lib";
    folder.MkDirs();
    TFileOutput(folder / "value").Write("local");
    TUserDataTable files = {
        {TUserDataKey::File(TStringBuf("/lib/value")), {.Type = EUserDataType::PATH, .Data = folder / "value"}},
    };
    const auto query = R"((
        (let sink (DataSink 'result))
        (let world (Write! world sink (Key) (FolderPath '"/lib") '()))
        (return (Commit! world sink))
    ))";
    const auto result = Run(query, {.SExpr = true, .UserData = std::move(files), .FileStorage = storage});
    const auto path = NYT::NodeFromYsonString(result)[0]["Write"][0]["Data"].AsString();
    UNIT_ASSERT_VALUES_EQUAL(path, folder.GetPath() + '/');
    UNIT_ASSERT_VALUES_EQUAL(TFileInput(TFsPath(path) / "value").ReadAll(), "local");
}

Y_UNIT_TEST(SExpr) {
    const auto s = R"(
            (
            (let result_sink (DataSink 'result))
            (let output (Int32 '1))
            (let world (Write! world result_sink (Key) output '('('type))))
            (return (Commit! world result_sink))
            )

            )";
    const auto expectedRes = R"(
[
    {
        "Write" = [
            {
                "Type" = [
                    "DataType";
                    "Int32"
                ];
                "Data" = "1"
            }
        ]
    }
]
        )";
    auto res = Run(s, TSettings{.SExpr = true, .Pretty = true});
    UNIT_ASSERT_NO_DIFF(res, Strip(expectedRes));
}

Y_UNIT_TEST(PartitionByKeyEmptyInput) {
    for (const auto input : {"rows", "(Iterator rows)", "(ToFlow rows)"}) {
        for (const auto handlerResult : {"(AsList marker)", "(Just marker)", "(Iterator (AsList marker))"}) {
            for (const bool empty : {true, false}) {
                const auto query = Sprintf(R"((
                    (let threshold (Int32 '%d))
                    (let rows (Filter (AsList (Int32 '1) (Int32 '2)) (lambda '(x) (> x threshold))))
                    (let marker (Int32 '42))
                    (let result (PartitionByKey %s (lambda '(x) x) (Void) (Void)
                        (lambda '(groups) %s)))
                    (let sink (DataSink 'result))
                    (let world (Write! world sink (Key) (Collect result) '()))
                    (return (Commit! world sink))
                ))", empty ? 2 : 0, input, handlerResult);
                const auto result = Run(query, {.SExpr = true});
                const auto rows = NYT::NodeFromYsonString(result)[0]["Write"][0]["Data"].AsList();
                UNIT_ASSERT_VALUES_EQUAL_C(rows.size(), empty ? 0U : 1U, query);
                if (!empty) {
                    UNIT_ASSERT_VALUES_EQUAL(rows.front().AsString(), "42");
                }
            }
        }
    }
}

Y_UNIT_TEST(Sql0Rows) {
    const auto s = "select * from (select 1 as x) limit 0";
    const auto expectedRes = R"(
[
    {
        "Write" = [
            {
                "Type" = [
                    "ListType";
                    [
                        "StructType";
                        [
                            [
                                "x";
                                [
                                    "DataType";
                                    "Int32"
                                ]
                            ]
                        ]
                    ]
                ];
                "Data" = []
            }
        ]
    }
]
        )";
    auto res = Run(s, TSettings{.Pretty = true});
    UNIT_ASSERT_NO_DIFF(res, Strip(expectedRes));
}

void Sql1RowImpl(const TString& query) {
    const auto expectedRes = R"(
[
    {
        "Write" = [
            {
                "Type" = [
                    "ListType";
                    [
                        "StructType";
                        [
                            [
                                "x";
                                [
                                    "DataType";
                                    "Int32"
                                ]
                            ]
                        ]
                    ]
                ];
                "Data" = [
                    [
                        "1"
                    ]
                ]
            }
        ]
    }
]
        )";
    auto res = Run(query, TSettings{.Pretty = true});
    UNIT_ASSERT_NO_DIFF(res, Strip(expectedRes));
}

Y_UNIT_TEST(Sql1Row_LLVM_On) {
    const auto s = R"(pragma config.flags("LLVM","--dump-stats");select 1 as x)";
    Sql1RowImpl(s);
}

Y_UNIT_TEST(Sql1Row_LLVM_Off) {
    const auto s = R"(pragma config.flags("LLVM","OFF");select 1 as x)";
    Sql1RowImpl(s);
}

Y_UNIT_TEST(Sql2Rows) {
    const auto s = "select 1 as x union all select 2 as x order by x";
    const auto expectedRes = R"(
[
    {
        "Write" = [
            {
                "Type" = [
                    "ListType";
                    [
                        "StructType";
                        [
                            [
                                "x";
                                [
                                    "DataType";
                                    "Int32"
                                ]
                            ]
                        ]
                    ]
                ];
                "Data" = [
                    [
                        "1"
                    ];
                    [
                        "2"
                    ]
                ]
            }
        ]
    }
]
        )";
    auto res = Run(s, TSettings{.Pretty = true});
    UNIT_ASSERT_NO_DIFF(res, Strip(expectedRes));
}

Y_UNIT_TEST(EvaluateExprStatistics) {
    const auto cacheEnabledQuery = R"sql(
        PRAGMA EvaluateExprCache;

        $v1 = EvaluateExpr(10 + 20);
        $v2 = EvaluateExpr(10 + 20);

        SELECT AsList($v1, $v2);
    )sql";

    TString statistics;
    Run(cacheEnabledQuery, {}, &statistics);

    auto statisticsNode = NYT::NodeFromYsonString(statistics);
    auto evaluation = statisticsNode["ExecutionStatistics"]["Evaluation"];
    UNIT_ASSERT_VALUES_EQUAL(evaluation["Count"]["count"].AsInt64(), 2);
    UNIT_ASSERT_VALUES_EQUAL(evaluation["CacheHits"]["count"].AsInt64(), 1);
    // Calc provider may finish within one microsecond, so its duration can be zero.
    UNIT_ASSERT_VALUES_EQUAL(evaluation["CalcProviderCalls"]["count"].AsInt64(), 1);
    UNIT_ASSERT(evaluation["CalcProviderDurationUs"].HasKey("sum"));

    const auto cacheDisabledByDefaultQuery = R"sql(
        $v1 = EvaluateExpr(10 + 20);
        $v2 = EvaluateExpr(10 + 20);

        SELECT AsList($v1, $v2);
    )sql";

    Run(cacheDisabledByDefaultQuery, {}, &statistics);

    statisticsNode = NYT::NodeFromYsonString(statistics);
    evaluation = statisticsNode["ExecutionStatistics"]["Evaluation"];
    UNIT_ASSERT_VALUES_EQUAL(evaluation["Count"]["count"].AsInt64(), 2);
    UNIT_ASSERT_VALUES_EQUAL(evaluation["CacheHits"]["count"].AsInt64(), 0);
    UNIT_ASSERT_VALUES_EQUAL(evaluation["CalcProviderCalls"]["count"].AsInt64(), 2);
    UNIT_ASSERT(evaluation["CalcProviderDurationUs"].HasKey("sum"));
}

Y_UNIT_TEST(EvaluateExprCacheSurvivesTransformCalls) {
    // EvaluateCode adds the second EvaluateExpr after the current transform call.
    const auto query = R"sql(
        PRAGMA EvaluateExprCache;

        SELECT EvaluateExpr(10 + 20);
        SELECT EvaluateCode(FuncCode("EvaluateExpr", QuoteCode(10 + 20)));
    )sql";

    TString statistics;
    Run(query, {}, &statistics);

    const auto statisticsNode = NYT::NodeFromYsonString(statistics);
    const auto evaluation = statisticsNode["ExecutionStatistics"]["Evaluation"];
    UNIT_ASSERT_VALUES_EQUAL(evaluation["Count"]["count"].AsInt64(), 3);
    UNIT_ASSERT_VALUES_EQUAL(evaluation["CacheHits"]["count"].AsInt64(), 1);
}

Y_UNIT_TEST(EvaluateSharedCacheQPlayerReplay) {
    const auto query = R"sql(
        PRAGMA EvaluateExprCache;

        SELECT EvaluateExpr("select 1;");
        SELECT Yql::String(EvaluateAtom("select 1;"));
        SELECT EvaluateExpr(Just("optional"));
        SELECT Yql::String(EvaluateAtom(Just("optional")));
        SELECT FormatType(EvaluateType(ParseTypeHandle("String")));
        SELECT EvaluateCode(QuoteCode(10 + 20));
    )sql";
    const auto expected = Run(query);

    for (const auto captureMode : {EQPlayerCaptureMode::MetaOnly, EQPlayerCaptureMode::Full}) {
        const auto storage = MakeMemoryQStorage();
        const auto writer = storage->MakeWriter("evaluation", {});
        UNIT_ASSERT_NO_DIFF(Run(query, {.QContext = TQContext(writer, captureMode)}), expected);
        writer->Commit().GetValueSync();

        const auto reader = storage->MakeReader("evaluation", {});
        TString statistics;
        UNIT_ASSERT_NO_DIFF(Run(query, {.QContext = TQContext(reader, captureMode)}, &statistics), expected);
        const auto evaluation = NYT::NodeFromYsonString(statistics)["ExecutionStatistics"]["Evaluation"];
        UNIT_ASSERT_VALUES_EQUAL(evaluation["Count"]["count"].AsInt64(), 6);
        UNIT_ASSERT_VALUES_EQUAL(evaluation["CacheHits"]["count"].AsInt64(), 2);
        UNIT_ASSERT_VALUES_EQUAL(evaluation["CalcProviderCalls"]["count"].AsInt64(),
                                 captureMode == EQPlayerCaptureMode::MetaOnly ? 0 : 4);
    }
}

Y_UNIT_TEST(InnerEvaluateExprUsesSharedCache) {
    // The inner type annotation turns EvaluateExprIfPure into EvaluateExpr.
    const auto query = R"sql(
        PRAGMA EvaluateExprCache;

        SELECT EvaluateCode(
            FuncCode("EvaluateExprIfPure", QuoteCode(10 + 20)));
        SELECT EvaluateExpr(
            EvaluateCode(FuncCode("EvaluateExprIfPure", QuoteCode(10 + 20))));
    )sql";

    TString statistics;
    Run(query, {}, &statistics);

    const auto statisticsNode = NYT::NodeFromYsonString(statistics);
    const auto evaluation = statisticsNode["ExecutionStatistics"]["Evaluation"];
    UNIT_ASSERT_VALUES_EQUAL(evaluation["Count"]["count"].AsInt64(), 5);
    UNIT_ASSERT_VALUES_EQUAL(evaluation["CacheHits"]["count"].AsInt64(), 2);
}

Y_UNIT_TEST(TruncateRows) {
    const auto s = "select x from (select ListFromRange(1,2000) as x) flatten by x";
    auto res = Run(s);
    auto respList = NResult::ParseResponse(NYT::NodeFromYsonString(res));
    UNIT_ASSERT_VALUES_EQUAL(respList.size(), 1);
    UNIT_ASSERT_VALUES_EQUAL(respList[0].Writes.size(), 1);
    UNIT_ASSERT(respList[0].Writes[0].IsTruncated);
}

Y_UNIT_TEST(TruncateBytes) {
    const auto s = "select '" + TString(1000000, 'a') + "' as x, 1 as y union all select '' as x, 2 as y order by y";
    auto res = Run(s);
    auto respList = NResult::ParseResponse(NYT::NodeFromYsonString(res));
    UNIT_ASSERT_VALUES_EQUAL(respList.size(), 1);
    UNIT_ASSERT_VALUES_EQUAL(respList[0].Writes.size(), 1);
    UNIT_ASSERT(respList[0].Writes[0].IsTruncated);
}

Y_UNIT_TEST(ColumnOrder) {
    const auto s = "pragma OrderedColumns;select 1 as y, 2 as x";
    const auto expectedRes = R"(
[
    {
        "Write" = [
            {
                "Type" = [
                    "ListType";
                    [
                        "StructType";
                        [
                            [
                                "y";
                                [
                                    "DataType";
                                    "Int32"
                                ]
                            ];
                            [
                                "x";
                                [
                                    "DataType";
                                    "Int32"
                                ]
                            ]
                        ]
                    ]
                ];
                "Data" = [
                    [
                        "1";
                        "2"
                    ]
                ]
            }
        ]
    }
]
        )";
    auto res = Run(s, TSettings{.Pretty = true});
    UNIT_ASSERT_NO_DIFF(res, Strip(expectedRes));
}
} // Y_UNIT_TEST_SUITE(TPureProviderTests)

} // namespace NYql
