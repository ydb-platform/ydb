#include <yql/essentials/core/facade/yql_facade.h>
#include <yql/essentials/core/peephole_opt/yql_opt_peephole_physical.h>
#include <yql/essentials/core/services/yql_transform_pipeline.h>
#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/core/yql_flexible_stats_helpers.h>
#include <yql/essentials/core/yql_graph_transformer.h>
#include <yql/essentials/minikql/invoke_builtins/mkql_builtins.h>
#include <yql/essentials/minikql/mkql_function_registry.h>
#include <yql/essentials/providers/common/proto/gateways_config.pb.h>
#include <yql/essentials/providers/pure/yql_pure_provider.h>
#include <yql/essentials/sql/settings/translation_settings.h>

#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/yson/node/node.h>

#include <functional>
#include <initializer_list>
#include <stdexcept>
#include <utility>

namespace NYql {
namespace {

constexpr char ConditionalQuery[] = "SELECT IF(TRUE, x + 1, x) AS v FROM AS_TABLE([<|x: 1|>, <|x: 2|>]);";
constexpr char CastQuery[] = "SELECT CAST(x + 1 AS String) AS v FROM AS_TABLE([<|x: 1|>, <|x: 2|>]);";
constexpr char ListLengthQuery[] = "SELECT ListLength(xs) AS v FROM AS_TABLE([<|xs: [1, 2]|>, <|xs: [3]|>]);";
constexpr char AdditionQuery[] = "SELECT x + 1 AS v FROM AS_TABLE([<|x: 1|>, <|x: 2|>]);";
constexpr char UseBlocksQuery[] = "PRAGMA UseBlocks; SELECT x + 1 AS v FROM AS_TABLE([<|x: 1|>, <|x: 2|>]);";

struct TPeepholeConfigurator final: IPipelineConfigurator {
    mutable TTypeAnnotationContextPtr Types;
    std::function<void(TTypeAnnotationContext&)> ConfigureTypes;
    const IPipelineConfigurator* PeepholeConfig = nullptr;

    void AfterCreate(TTransformationPipeline*) const override {
    }

    void AfterTypeAnnotation(TTransformationPipeline*) const override {
    }

    void AfterOptimize(TTransformationPipeline* pipeline) const override {
        Types = pipeline->GetTypeAnnotationContext();
        if (ConfigureTypes) {
            ConfigureTypes(*Types);
        }
        pipeline->Add(MakePeepholeOptimization(Types, PeepholeConfig), "PeepHole");
    }
};

enum class ESimulationFailure {
    ReturnError,
    ThrowStdException,
    ThrowException,
};

struct TSimulationException {};

struct TFailSimulation final: IPipelineConfigurator {
    ESimulationFailure Mode = ESimulationFailure::ReturnError;
    mutable NYT::TNode StatsAtEntry;

    void AfterCreate(TTransformationPipeline* pipeline) const override {
        pipeline->Add(CreateSinglePassFunctorTransformer(
                          [this, types = pipeline->GetTypeAnnotationContext()](const TExprNode::TPtr& input, TExprNode::TPtr& output, TExprContext& ctx) {
                              output = input;
                              if (types->UseBlocks) {
                                  StatsAtEntry = types->FlexibleStats;
                                  if (Mode == ESimulationFailure::ThrowStdException) {
                                      throw std::runtime_error("Injected simulation exception");
                                  }
                                  ctx.AddError(TIssue("Injected simulation error"));
                                  if (Mode == ESimulationFailure::ThrowException) {
                                      // InstantTransform converts std::exception to an error status before it reaches the simulation wrapper.
                                      throw TSimulationException{}; // NOLINT(hicpp-exception-baseclass)
                                  }
                                  return IGraphTransformer::TStatus::Error;
                              }
                              return IGraphTransformer::TStatus::Ok;
                          }), "FailSimulation");
    }

    void AfterTypeAnnotation(TTransformationPipeline*) const override {
    }

    void AfterOptimize(TTransformationPipeline*) const override {
    }
};

std::pair<TProgramPtr, TTypeAnnotationContextPtr> OptimizeSql(const TString& sql, std::initializer_list<const char*> coreFlags = {},
                                                              const TPeepholeConfigurator& config = {}) {
    static const auto Registry = NKikimr::NMiniKQL::CreateFunctionRegistry(NKikimr::NMiniKQL::CreateBuiltinRegistry());
    TGatewaysConfig gateways;
    for (const auto* flag : coreFlags) {
        gateways.MutableYqlCore()->AddFlags()->SetName(flag);
    }
    TProgramFactory factory(/*useRepeatableRandomAndTimeProviders=*/true, Registry.Get(), 0, {GetPureDataProviderInitializer()}, "ut");
    factory.SetGatewaysConfig(&gateways);
    auto program = factory.Create("test", sql);

    NSQLTranslation::TTranslationSettings settings;
    // Keep AS_TABLE as a source so peephole can rewrite the projection to blocks.
    settings.Flags.insert("EmitTableSource");
    UNIT_ASSERT_C(program->ParseSql(settings), program->Issues().ToString());
    UNIT_ASSERT_C(program->Compile("ut"), program->Issues().ToString());
    UNIT_ASSERT_C(program->OptimizeWithConfig("ut", config) == TProgram::TStatus::Ok, program->Issues().ToString());
    return {program, config.Types};
}

std::pair<TProgramPtr, NYT::TNode> CheckSimulation(const TString& sql, const TPeepholeConfigurator& config = {}, const char* expectedStatus = "success") {
    const auto [simulation, simulationTypes] = OptimizeSql(sql, {"SimulateUseBlocks"}, config);
    UNIT_ASSERT(!simulationTypes->UseBlocks);

    const auto& stats = simulationTypes->FlexibleStats;
    UNIT_ASSERT(!stats.HasKey("BlockStats"));
    UNIT_ASSERT(stats.HasKey("SimulateUseBlocks"));
    const auto& simulationStats = stats["SimulateUseBlocks"];
    UNIT_ASSERT_VALUES_EQUAL(simulationStats["Status"].AsString(), expectedStatus);
    if (simulationStats["Status"].AsString() == "success") {
        UNIT_ASSERT(!simulationStats.HasKey("Reason"));
    }
    return {simulation, simulationStats};
}

void AssertSameGraph(const TProgramPtr& normal, const TProgramPtr& simulation) {
    const auto* expected = normal->ExprRoot().Get();
    const auto* actual = simulation->ExprRoot().Get();
    UNIT_ASSERT(CompareExprTrees(actual, expected));
}

void SeedUnsupportedBlockStatsCounter(NYT::TNode& stats, TStringBuf category, TStringBuf name, ui64 value) {
    // TODO: Add a helper to set the initial counter value directly. For now, reuse the existing increment helper.
    for (ui64 i = 0; i < value; i++) {
        NFlexibleStats::IncrementUnsupportedBlockStatsCounter(stats, category, name);
    }
}

void CheckSimulationFailure(ESimulationFailure mode) {
    const auto [normal, _] = OptimizeSql(AdditionQuery);
    TFailSimulation failure;
    failure.Mode = mode;
    TPeepholeConfigurator config;
    config.PeepholeConfig = &failure;
    config.ConfigureTypes = [](TTypeAnnotationContext& types) {
        SeedUnsupportedBlockStatsCounter(types.FlexibleStats["SimulateUseBlocks"], "Callables", "SafeCast", 2);
        NFlexibleStats::RecordBlockSimulationStatus(types.FlexibleStats, /*success=*/true);
    };
    const auto [simulation, simulationStats] = CheckSimulation(AdditionQuery, config, "fail");
    if (mode == ESimulationFailure::ThrowException) {
        UNIT_ASSERT(!simulationStats["Reason"].AsString().empty());
    } else {
        UNIT_ASSERT(!simulationStats.HasKey("Reason"));
    }
    const auto& stats = failure.StatsAtEntry;
    UNIT_ASSERT(stats.IsMap());
    UNIT_ASSERT_VALUES_EQUAL(stats["BlockStats"]["Unsupported"]["Callables"]["SafeCast"].AsUint64(), 2);
    UNIT_ASSERT(stats["BlockStats"]["Unsupported"]["Types"].AsMap().empty());
    UNIT_ASSERT(!stats["BlockStats"].HasKey("Status"));
    UNIT_ASSERT_VALUES_EQUAL(stats["SimulateUseBlocks"]["Status"].AsString(), "success");
    UNIT_ASSERT_VALUES_EQUAL(simulationStats["BlockStats"]["Unsupported"]["Callables"]["SafeCast"].AsUint64(), 2);
    UNIT_ASSERT_C(simulation->Issues().Empty(), simulation->Issues().ToString());
    AssertSameGraph(normal, simulation);
}

} // namespace

Y_UNIT_TEST_SUITE(TSimulateUseBlocks) {
Y_UNIT_TEST(NormalRunHasSameGraphWithoutSimulationStats) {
    const auto [normal, normalTypes] = OptimizeSql(ConditionalQuery);
    UNIT_ASSERT(!normalTypes->FlexibleStats.HasKey("BlockStats"));
    UNIT_ASSERT(!normalTypes->FlexibleStats.HasKey("SimulateUseBlocks"));

    const auto [simulation, _] = CheckSimulation(ConditionalQuery);
    AssertSameGraph(normal, simulation);
}

Y_UNIT_TEST(ReportsUnsupportedCast) {
    const auto [program, stats] = CheckSimulation(CastQuery);
    const auto& unsupported = stats["BlockStats"]["Unsupported"];
    UNIT_ASSERT_GT(unsupported["Callables"]["SafeCast"].AsUint64(), 0);
    UNIT_ASSERT(unsupported["Types"].AsMap().empty());
    UNIT_ASSERT_C(program->Issues().Empty(), program->Issues().ToString());
}

Y_UNIT_TEST(ReportsUnsupportedListType) {
    const auto [_, stats] = CheckSimulation(ListLengthQuery);
    const auto& unsupported = stats["BlockStats"]["Unsupported"];
    UNIT_ASSERT(unsupported["Callables"].AsMap().empty());
    UNIT_ASSERT_GT(unsupported["Types"]["List"].AsUint64(), 0);
}

Y_UNIT_TEST(PreservesScalarGraphAfterSuccessfulBlockRewrite) {
    const auto [simulation, stats] = CheckSimulation(AdditionQuery);
    UNIT_ASSERT(!FindNode(simulation->ExprRoot(), [](const TExprNode::TPtr& node) { return node->IsCallable("BlockFunc"); }));
    const auto& unsupported = stats["BlockStats"]["Unsupported"];
    UNIT_ASSERT(unsupported["Callables"].AsMap().empty());
    UNIT_ASSERT(unsupported["Types"].AsMap().empty());

    const auto [blocks, types] = OptimizeSql(AdditionQuery, {"UseBlocks", "SimulateUseBlocks"});
    UNIT_ASSERT(!types->FlexibleStats.HasKey("SimulateUseBlocks"));
    const auto& real = types->FlexibleStats["BlockStats"]["Unsupported"];
    UNIT_ASSERT(real["Callables"].AsMap().empty());
    UNIT_ASSERT(real["Types"].AsMap().empty());
    UNIT_ASSERT(FindNode(blocks->ExprRoot(), [](const TExprNode::TPtr& node) {
        return node->IsCallable("BlockFunc") && node->Head().IsAtom("Add");
    }));
}

Y_UNIT_TEST(SkipsSimulationWhenBlockEngineEnabled) {
    for (const auto mode : {EBlockEngineMode::Auto, EBlockEngineMode::Force}) {
        TPeepholeConfigurator config;
        config.ConfigureTypes = [mode](TTypeAnnotationContext& types) {
            types.BlockEngineMode = mode;
        };
        const auto [_, types] = OptimizeSql(AdditionQuery, {"SimulateUseBlocks"}, config);
        UNIT_ASSERT(types->SimulateUseBlocks);
        UNIT_ASSERT_VALUES_EQUAL(types->BlockEngineMode, mode);
        UNIT_ASSERT(!types->FlexibleStats.HasKey("SimulateUseBlocks"));
        UNIT_ASSERT(types->FlexibleStats.HasKey("BlockStats"));
    }
}

Y_UNIT_TEST(SkipsSimulationWhenSqlEnablesBlocks) {
    const auto [program, types] = OptimizeSql(UseBlocksQuery, {"SimulateUseBlocks"});
    UNIT_ASSERT(types->SimulateUseBlocks);
    UNIT_ASSERT(types->UseBlocks);
    UNIT_ASSERT(!types->FlexibleStats.HasKey("SimulateUseBlocks"));
    UNIT_ASSERT(types->FlexibleStats.HasKey("BlockStats"));
    UNIT_ASSERT(FindNode(program->ExprRoot(), [](const TExprNode::TPtr& node) {
        return node->IsCallable("BlockFunc") && node->Head().IsAtom("Add");
    }));
}

Y_UNIT_TEST(AccumulatesSimulationStats) {
    constexpr ui64 previousCasts = 10;
    constexpr ui64 previousLists = 3;
    TPeepholeConfigurator config;
    config.ConfigureTypes = [](TTypeAnnotationContext& types) {
        auto& simulationStats = types.FlexibleStats["SimulateUseBlocks"];
        SeedUnsupportedBlockStatsCounter(simulationStats, "Callables", "SafeCast", previousCasts);
        SeedUnsupportedBlockStatsCounter(simulationStats, "Types", "List", previousLists);
        NFlexibleStats::RecordBlockSimulationStatus(types.FlexibleStats, /*success=*/false, "First exception");
    };

    const auto [_, stats] = CheckSimulation(CastQuery, config, "fail");
    UNIT_ASSERT_VALUES_EQUAL(stats["Reason"].AsString(), "First exception");
    const auto& unsupported = stats["BlockStats"]["Unsupported"];
    UNIT_ASSERT_GT(unsupported["Callables"]["SafeCast"].AsUint64(), previousCasts);
    UNIT_ASSERT_VALUES_EQUAL(unsupported["Types"]["List"].AsUint64(), previousLists);

    TFailSimulation failure;
    failure.Mode = ESimulationFailure::ThrowException;
    config.PeepholeConfig = &failure;
    const auto statsAfterFailure = CheckSimulation(CastQuery, config, "fail").second;
    UNIT_ASSERT_VALUES_EQUAL(statsAfterFailure["Reason"].AsString(), "First exception");
}

Y_UNIT_TEST(PreservesRealStatsDuringSimulation) {
    TPeepholeConfigurator config;
    config.ConfigureTypes = [](TTypeAnnotationContext& types) {
        SeedUnsupportedBlockStatsCounter(types.FlexibleStats, "Callables", "SafeCast", 7);
        SeedUnsupportedBlockStatsCounter(types.FlexibleStats, "Types", "List", 3);
    };

    const auto [_, types] = OptimizeSql(CastQuery, {"SimulateUseBlocks"}, config);
    const auto& stats = types->FlexibleStats;
    const auto& real = stats["BlockStats"]["Unsupported"];
    UNIT_ASSERT_VALUES_EQUAL(real["Callables"]["SafeCast"].AsUint64(), 7);
    UNIT_ASSERT_VALUES_EQUAL(real["Types"]["List"].AsUint64(), 3);
    const auto& simulated = stats["SimulateUseBlocks"]["BlockStats"]["Unsupported"];
    UNIT_ASSERT_GT(simulated["Callables"]["SafeCast"].AsUint64(), 0);
    UNIT_ASSERT(simulated["Types"].AsMap().empty());
}

Y_UNIT_TEST(ReportsRealBlockStatsWithoutIssues) {
    const auto [program, types] = OptimizeSql(CastQuery, {"UseBlocks"});
    const auto& stats = types->FlexibleStats;
    UNIT_ASSERT(!stats.HasKey("SimulateUseBlocks"));
    UNIT_ASSERT_GT(stats["BlockStats"]["Unsupported"]["Callables"]["SafeCast"].AsUint64(), 0);
    UNIT_ASSERT_C(program->Issues().Empty(), program->Issues().ToString());

    const auto [listProgram, listTypes] = OptimizeSql(ListLengthQuery, {"UseBlocks"});
    const auto& listStats = listTypes->FlexibleStats;
    UNIT_ASSERT_GT(listStats["BlockStats"]["Unsupported"]["Types"]["List"].AsUint64(), 0);
    UNIT_ASSERT_C(listProgram->Issues().Empty(), listProgram->Issues().ToString());
}

Y_UNIT_TEST(IgnoresSimulationFailure) {
    CheckSimulationFailure(ESimulationFailure::ReturnError);
}

Y_UNIT_TEST(IgnoresSimulationException) {
    CheckSimulationFailure(ESimulationFailure::ThrowException);
}

Y_UNIT_TEST(ReportsStandardExceptionAsFailureWithoutReason) {
    CheckSimulationFailure(ESimulationFailure::ThrowStdException);
}

Y_UNIT_TEST(ReportsInterruptedLambdaSimulation) {
    using TStatus = IGraphTransformer::TStatus;
    TExprContext ctx;
    const auto types = MakeIntrusive<TTypeAnnotationContext>();
    types->SimulateUseBlocks = true;
    const TPositionHandle pos;
    const auto arg = ctx.NewArgument(pos, "x");
    const auto lambda = ctx.NewLambda(pos, {ctx.NewArguments(pos, {arg}), arg});
    const auto annotator = CreateFunctorTransformer([](const TExprNode::TPtr&, TExprNode::TPtr&, TExprContext&) {
        return TStatus(TStatus::Repeat, /*hasRestart=*/true);
    });

    TExprNode::TPtr output;
    bool hasNonDeterministicFunctions = false;
    const auto status = PeepHoleOptimizeNode(lambda, output, ctx, *types, annotator.Get(), hasNonDeterministicFunctions);
    UNIT_ASSERT(status == TStatus::Repeat && status.HasRestart);
    UNIT_ASSERT(!types->UseBlocks);
    const auto& stats = types->FlexibleStats["SimulateUseBlocks"];
    UNIT_ASSERT_VALUES_EQUAL(stats["Status"].AsString(), "fail");
    UNIT_ASSERT(!stats.HasKey("Reason"));
}
} // Y_UNIT_TEST_SUITE(TSimulateUseBlocks)

} // namespace NYql
