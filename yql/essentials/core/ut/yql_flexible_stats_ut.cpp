#include <yql/essentials/core/yql_type_annotation.h>
#include <yql/essentials/core/facade/yql_facade.h>
#include <yql/essentials/core/services/yql_transform_pipeline.h>
#include <yql/essentials/core/qplayer/storage/memory/yql_qstorage_memory.h>
#include <yql/essentials/minikql/invoke_builtins/mkql_builtins.h>
#include <yql/essentials/minikql/mkql_function_registry.h>
#include <yql/essentials/providers/pure/yql_pure_provider.h>

#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/yson/node/node_io.h>

#include <util/stream/str.h>

namespace NYql {

namespace {

TProgramPtr MakeProgram(const TQContext& context = {}) {
    static const auto Registry = NKikimr::NMiniKQL::CreateFunctionRegistry(NKikimr::NMiniKQL::CreateBuiltinRegistry());
    TProgramFactory factory(/*useRepeatableRandomAndTimeProviders=*/true, Registry.Get(), 0, {GetPureDataProviderInitializer()}, "ut");
    return factory.Create("test", "SELECT 1;", {}, EHiddenMode::Disable, context);
}

constexpr ui64 TestStatValue = 42;

class TSeedFlexibleStatsConfigurator: public IPipelineConfigurator {
public:
    void AfterCreate(TTransformationPipeline* pipeline) const override {
        Context_ = pipeline->GetTypeAnnotationContext();
        Context_->FlexibleStats["test"] = TestStatValue;
    }

    void AfterTypeAnnotation(TTransformationPipeline*) const override {
    }
    void AfterOptimize(TTransformationPipeline*) const override {
    }

    TTypeAnnotationContextPtr GetContext() const {
        return Context_;
    }

private:
    mutable TTypeAnnotationContextPtr Context_;
};

class TTestStatsProducerConfigurator: public IPipelineConfigurator {
public:
    void AfterCreate(TTransformationPipeline*) const override {
    }

    void AfterTypeAnnotation(TTransformationPipeline* pipeline) const override {
        const auto types = pipeline->GetTypeAnnotationContext();
        pipeline->Add(CreateSinglePassFunctorTransformer(
                          [types](const TExprNode::TPtr& input, TExprNode::TPtr& output, TExprContext&) {
                              types->FlexibleStats["test"] = TestStatValue;
                              output = input;
                              return IGraphTransformer::TStatus::Ok;
                          }), "TestStatsProducer");
    }

    void AfterOptimize(TTransformationPipeline*) const override {
    }
};

TTypeAnnotationContextPtr RunWithStats(const TProgramPtr& program) {
    UNIT_ASSERT(program->ParseSql());
    UNIT_ASSERT(program->Compile("ut"));
    const TSeedFlexibleStatsConfigurator configurator;
    UNIT_ASSERT(program->RunWithConfig("ut", configurator) == TProgram::TStatus::Ok);
    auto context = configurator.GetContext();
    UNIT_ASSERT(context);
    return context;
}

} // namespace

Y_UNIT_TEST_SUITE(TFlexibleStats) {
Y_UNIT_TEST(PipelineProducedStatsAreCapturedAndStreamed) {
    auto expected = NYT::TNode::CreateMap();
    expected["test"] = TestStatValue;
    for (const auto format : {NYson::EYsonFormat::Binary, NYson::EYsonFormat::Pretty}) {
        TStringStream output;
        const auto storage = MakeMemoryQStorage();
        const auto writer = storage->MakeWriter("produced-stats", {});
        const auto program = MakeProgram(TQContext(writer));
        program->SetFlexibleStatsOutput(&output, format);
        UNIT_ASSERT(program->ParseSql());
        UNIT_ASSERT(program->Compile("ut"));
        UNIT_ASSERT(program->RunWithConfig("ut", TTestStatsProducerConfigurator()) == TProgram::TStatus::Ok);

        program->SaveFlexibleStats();
        writer->Commit().GetValueSync();
        const auto item = storage->MakeReader("produced-stats", {})->Get({.Component = "Facade", .Label = "FlexibleStats"}).GetValueSync();
        UNIT_ASSERT(item);
        UNIT_ASSERT_VALUES_EQUAL(item->Value, NYT::NodeToYsonString(expected, NYson::EYsonFormat::Binary));
        UNIT_ASSERT_VALUES_EQUAL(output.Str(), NYT::NodeToYsonString(expected, format));
    }
}

Y_UNIT_TEST(QStorageRoundTrip) {
    for (const auto mode : {EQPlayerCaptureMode::MetaOnly, EQPlayerCaptureMode::Full}) {
        const auto storage = MakeMemoryQStorage();
        const auto writer = storage->MakeWriter("stats", {});
        const TQContext context(writer, mode);
        const auto program = MakeProgram(context);
        RunWithStats(program);
        program->SaveFlexibleStats();
        writer->Commit().GetValueSync();
        const auto item = storage->MakeReader("stats", {})->Get({.Component = "Facade", .Label = "FlexibleStats"}).GetValueSync();
        UNIT_ASSERT(item);
        const auto stats = NYT::NodeFromYsonString(item->Value);
        UNIT_ASSERT_VALUES_EQUAL(stats["test"].AsUint64(), TestStatValue);
    }
}

Y_UNIT_TEST(NoOutputs) {
    const auto program = MakeProgram();
    UNIT_ASSERT_NO_EXCEPTION(program->SaveFlexibleStats());
}

Y_UNIT_TEST(BeforeCompilation) {
    TStringStream output;
    const auto program = MakeProgram();
    program->SetFlexibleStatsOutput(&output);
    program->SaveFlexibleStats();
    const auto stats = NYT::NodeFromYsonString(output.Str());
    UNIT_ASSERT(stats.IsMap());
    UNIT_ASSERT_VALUES_EQUAL(stats.Size(), 0);
}

Y_UNIT_TEST(FacadeSnapshotSurvivesReset) {
    TStringStream output;
    const auto program = MakeProgram();
    program->SetFlexibleStatsOutput(&output);
    const auto context = RunWithStats(program);

    context->Reset();

    program->SaveFlexibleStats();
    const auto stats = NYT::NodeFromYsonString(output.Str());
    UNIT_ASSERT_VALUES_EQUAL(stats["test"].AsUint64(), TestStatValue);
}

Y_UNIT_TEST(EmptyMap) {
    const TTypeAnnotationContext context;
    UNIT_ASSERT(context.FlexibleStats.IsMap());
    UNIT_ASSERT_VALUES_EQUAL(context.FlexibleStats.Size(), 0);
}

} // Y_UNIT_TEST_SUITE(TFlexibleStats)

} // namespace NYql
