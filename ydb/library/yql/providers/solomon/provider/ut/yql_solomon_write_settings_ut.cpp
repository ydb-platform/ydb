#include <ydb/library/yql/providers/solomon/common/constants.h>
#include <ydb/library/yql/providers/solomon/expr_nodes/yql_solomon_expr_nodes.h>
#include <ydb/library/yql/providers/solomon/provider/yql_solomon_dq_integration.h>
#include <ydb/library/yql/providers/solomon/provider/yql_solomon_provider_impl.h>

#include <library/cpp/testing/unittest/registar.h>
#include <util/generic/algorithm.h>
#include <util/string/builder.h>
#include <util/string/cast.h>
#include <yql/essentials/core/project_settings/yql_project_settings.h>

namespace NYql {
namespace {

struct TWriteSettingsFixture {
    TExprContext Ctx;
    const TSolomonState::TPtr State = MakeIntrusive<TSolomonState>();

    TWriteSettingsFixture() {
        auto& config = State->Configuration->ClusterConfigs["test"];
        config.SetCluster("localhost:1");
        config.SetClusterType(TSolomonClusterConfig::SCT_SOLOMON);
        State->Configuration->SetValidClusters(TVector<TString>{ "test" });
        State->Configuration->FreezeDefaults();
    }

    bool Set(const TString& name, const TMaybe<TString>& value, TString& error) {
        return State->Configuration->Dispatch(
            NCommon::ALL_CLUSTERS, name, value, NCommon::ISettingDispatcher::EStage::STATIC, [&](const TString& message, bool isError) {
                if (isError) {
                    error = message;
                }
                return !isError;
            });
    }

    void Set(const TString& name, const TString& value) {
        TString error;
        UNIT_ASSERT_C(Set(name, MakeMaybe(value), error), error);
    }

    const TStructExprType* RowType(ui32 sensors, const TString& label = "") {
        TVector<const TItemExprType*> items;
        items.push_back(Ctx.MakeType<TItemExprType>("timestamp", Ctx.MakeType<TDataExprType>(NUdf::EDataSlot::Timestamp)));
        for (ui32 i = 0; i < sensors; ++i) {
            items.push_back(
                Ctx.MakeType<TItemExprType>(TStringBuilder() << "sensor" << i, Ctx.MakeType<TDataExprType>(NUdf::EDataSlot::Uint64)));
        }
        if (!label.empty()) {
            items.push_back(Ctx.MakeType<TItemExprType>(label, Ctx.MakeType<TDataExprType>(NUdf::EDataSlot::String)));
        }
        Sort(items.begin(), items.end(), TStructExprType::TItemLess{});
        return Ctx.MakeType<TStructExprType>(items);
    }

    NSo::NProto::TDqSolomonShard SinkSettings(ui32 sensors = 1, const TString& label = "") {
        const TPositionHandle pos;
        auto rowType = Ctx.NewCallable(pos, "StructType", {});
        rowType->SetTypeAnn(Ctx.MakeType<TTypeExprType>(RowType(sensors, label)));
        auto shard = Ctx.NewCallable(pos, "SoShard",
            { Ctx.NewAtom(pos, "test"), Ctx.NewAtom(pos, "project"), Ctx.NewAtom(pos, "cluster"), Ctx.NewAtom(pos, "service"), rowType });
        auto dataSink = Ctx.NewCallable(pos, "DataSink", { Ctx.NewAtom(pos, "solomon"), Ctx.NewAtom(pos, "test") });
        auto sink = Ctx.NewCallable(pos, "DqSink", { Ctx.NewAtom(pos, "0"), dataSink, shard });
        google::protobuf::Any settings;
        TString sinkType;
        auto integration = CreateSolomonDqIntegration(State);
        integration->FillSinkSettings(*sink, settings, sinkType);
        UNIT_ASSERT_VALUES_EQUAL(sinkType, "SolomonSink");
        NSo::NProto::TDqSolomonShard result;
        UNIT_ASSERT(settings.UnpackTo(&result));
        return result;
    }
};

}   // namespace

Y_UNIT_TEST_SUITE(TSolomonWriteSettingsTest) {
    Y_UNIT_TEST(MetricNameLabelPragmaReachesSerializedSink) {
        TWriteSettingsFixture fixture;
        UNIT_ASSERT_VALUES_EQUAL(fixture.SinkSettings().GetMetricNameLabel(), "name");
        for (const TString& key : {TString("name"), TString("sensor"), TString("metric.name")}) {
            fixture.Set("WriteMetricNameLabel", key);
            NSo::NProto::TDqSolomonShard restored;
            UNIT_ASSERT(restored.ParseFromString(fixture.SinkSettings().SerializeAsString()));
            UNIT_ASSERT(restored.HasMetricNameLabel());
            UNIT_ASSERT_VALUES_EQUAL(restored.GetMetricNameLabel(), key);
        }
    }

    Y_UNIT_TEST(InvalidMetricNameLabelPragmasAreRejected) {
        TWriteSettingsFixture fixture;
        for (const TString& key : {TString(), TString("bad label"), TString("bad:key"), TString(51, 'x'),
                 TString("project"), TString("cluster"), TString("service")}) {
            TString error;
            UNIT_ASSERT(!fixture.Set("WriteMetricNameLabel", MakeMaybe(key), error));
            UNIT_ASSERT_STRING_CONTAINS(error, "WriteMetricNameLabel");
        }
    }

    Y_UNIT_TEST(MetricNameLabelCannotOverwriteInputLabel) {
        TWriteSettingsFixture fixture;
        fixture.Set("WriteMetricNameLabel", "sensor");
        UNIT_ASSERT_EXCEPTION_CONTAINS(fixture.SinkSettings(1, "sensor"), yexception, "conflicts with input label");
        UNIT_ASSERT_VALUES_EQUAL(fixture.SinkSettings(1, "label").GetMetricNameLabel(), "sensor");
    }

    Y_UNIT_TEST(TypeAnnotationRejectsMetricNameLabelCollision) {
        TWriteSettingsFixture fixture;
        fixture.Set("WriteMetricNameLabel", "sensor");
        const TPositionHandle pos;
        auto world = fixture.Ctx.NewWorld(pos);
        world->SetTypeAnn(fixture.Ctx.MakeType<TWorldExprType>());
        auto rows = fixture.Ctx.NewCallable(pos, "InputRows", {});
        rows->SetTypeAnn(fixture.Ctx.MakeType<TListExprType>(fixture.RowType(1, "sensor")));
        auto dataSink = fixture.Ctx.NewCallable(pos, "DataSink", {fixture.Ctx.NewAtom(pos, "solomon"), fixture.Ctx.NewAtom(pos, "test")});
        dataSink->SetTypeAnn(fixture.Ctx.MakeType<TUnitExprType>());
        auto write = fixture.Ctx.NewCallable(pos, NNodes::TSoWriteToShard::CallableName(),
            {world, dataSink, fixture.Ctx.NewAtom(pos, "project/cluster/service"), rows});
        TExprNode::TPtr output;
        auto transformer = CreateSolomonDataSinkTypeAnnotationTransformer(fixture.State);
        const auto status = transformer->Transform(write, output, fixture.Ctx);
        UNIT_ASSERT(status.Level == IGraphTransformer::TStatus::Error);
        UNIT_ASSERT_STRING_CONTAINS(fixture.Ctx.IssueManager.GetIssues().ToString(), "conflicts with input label 'sensor'");
    }

    Y_UNIT_TEST(CloudMonitoringKeepsItsMetricNameFormat) {
        TWriteSettingsFixture fixture;
        auto& config = fixture.State->Configuration->ClusterConfigs["test"];
        config.SetClusterType(TSolomonClusterConfig::SCT_MONITORING);
        UNIT_ASSERT_VALUES_EQUAL(fixture.SinkSettings().GetMetricNameLabel(), "name");
        fixture.Set("WriteMetricNameLabel", "sensor");
        UNIT_ASSERT_EXCEPTION_CONTAINS(fixture.SinkSettings(), yexception, "Cloud Monitoring");
    }

    Y_UNIT_TEST(DefaultLimitsReachSinkSettings) {
        TWriteSettingsFixture fixture;
        const auto settings = fixture.SinkSettings();
        UNIT_ASSERT(settings.HasMaxRequestsInflight());
        UNIT_ASSERT(settings.HasMaxPointsPerRequest());
        UNIT_ASSERT_VALUES_EQUAL(settings.GetMaxRequestsInflight(), NSo::NConstants::DefaultWriteMaxRequestsInflight);
        UNIT_ASSERT_VALUES_EQUAL(settings.GetMaxPointsPerRequest(), NSo::NConstants::DefaultWriteMaxPointsPerRequest);
    }

    Y_UNIT_TEST(WritePragmasReachSinkSettings) {
        TWriteSettingsFixture fixture;
        fixture.Set("WriteMaxRequestsInflight", "8");
        fixture.Set("WriteMaxPointsPerRequest", "2500");
        const auto settings = fixture.SinkSettings();
        UNIT_ASSERT_VALUES_EQUAL(settings.GetMaxRequestsInflight(), 8);
        UNIT_ASSERT_VALUES_EQUAL(settings.GetMaxPointsPerRequest(), 2500);
    }

    Y_UNIT_TEST(ProjectPragmasReachSinkSettings) {
        TWriteSettingsFixture fixture;
        TProjectSettings pragmas;
        pragmas.AddPragma("solomon.WriteMaxRequestsInflight", "2");
        pragmas.AddPragma("solomon.WriteMaxPointsPerRequest", "7");
        pragmas.AddPragma("solomon.WriteMetricNameLabel", "sensor");
        fixture.State->Configuration->ApplyProjectSettings(pragmas);
        const auto settings = fixture.SinkSettings();
        UNIT_ASSERT_VALUES_EQUAL(settings.GetMaxRequestsInflight(), 2);
        UNIT_ASSERT_VALUES_EQUAL(settings.GetMaxPointsPerRequest(), 7);
        UNIT_ASSERT_VALUES_EQUAL(settings.GetMetricNameLabel(), "sensor");
    }

    Y_UNIT_TEST(WritePragmasCannotBeReset) {
        TWriteSettingsFixture fixture;
        fixture.Set("WriteMaxRequestsInflight", "1");
        fixture.Set("WriteMaxPointsPerRequest", "2");
        const auto initialSettings = fixture.SinkSettings();
        UNIT_ASSERT_VALUES_EQUAL(initialSettings.GetMaxRequestsInflight(), 1);
        UNIT_ASSERT_VALUES_EQUAL(initialSettings.GetMaxPointsPerRequest(), 2);
        for (const TString& name : { TString("WriteMaxRequestsInflight"), TString("WriteMaxPointsPerRequest") }) {
            TString error;
            UNIT_ASSERT(!fixture.Set(name, Nothing(), error));
            UNIT_ASSERT_STRING_CONTAINS(error, name);
            UNIT_ASSERT_STRING_CONTAINS(error, "cannot be reset to default");
            const auto settings = fixture.SinkSettings();
            UNIT_ASSERT_VALUES_EQUAL(settings.GetMaxRequestsInflight(), 1);
            UNIT_ASSERT_VALUES_EQUAL(settings.GetMaxPointsPerRequest(), 2);
        }
    }

    Y_UNIT_TEST(InvalidWritePragmasAreRejected) {
        TWriteSettingsFixture fixture;
        for (const TString& name : { TString("WriteMaxRequestsInflight"), TString("WriteMaxPointsPerRequest") }) {
            for (const TString& value : { TString("0"), TString("-1"), TString("invalid") }) {
                TString error;
                UNIT_ASSERT(!fixture.Set(name, MakeMaybe(value), error));
                UNIT_ASSERT_STRING_CONTAINS(error, name);
            }
        }
        TString error;
        UNIT_ASSERT(!fixture.Set("WriteMaxPointsPerRequest", MakeMaybe(TString("10001")), error));
        UNIT_ASSERT_STRING_CONTAINS(error, "WriteMaxPointsPerRequest");
    }

    Y_UNIT_TEST(PointLimitMustFitAllSensorsInRow) {
        TWriteSettingsFixture fixture;
        fixture.Set("WriteMaxPointsPerRequest", "2");
        UNIT_ASSERT_EXCEPTION_CONTAINS(fixture.SinkSettings(3), yexception, "number of sensors");
        const auto settings = fixture.SinkSettings(2);
        UNIT_ASSERT_VALUES_EQUAL(settings.GetScheme().SensorsSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(settings.GetMaxPointsPerRequest(), 2);
    }

    Y_UNIT_TEST(TypeAnnotationRejectsPointLimitSmallerThanRow) {
        TWriteSettingsFixture fixture;
        fixture.Set("WriteMaxPointsPerRequest", "2");
        const TPositionHandle pos;
        auto world = fixture.Ctx.NewWorld(pos);
        world->SetTypeAnn(fixture.Ctx.MakeType<TWorldExprType>());
        auto rows = fixture.Ctx.NewCallable(pos, "InputRows", {});
        rows->SetTypeAnn(fixture.Ctx.MakeType<TListExprType>(fixture.RowType(3)));
        auto dataSink = fixture.Ctx.NewCallable(pos, "DataSink", { fixture.Ctx.NewAtom(pos, "solomon"), fixture.Ctx.NewAtom(pos, "test") });
        dataSink->SetTypeAnn(fixture.Ctx.MakeType<TUnitExprType>());
        auto write = fixture.Ctx.NewCallable(
            pos, NNodes::TSoWriteToShard::CallableName(), { world, dataSink, fixture.Ctx.NewAtom(pos, "project/cluster/service"), rows });
        TExprNode::TPtr output;
        auto transformer = CreateSolomonDataSinkTypeAnnotationTransformer(fixture.State);
        const auto status = transformer->Transform(write, output, fixture.Ctx);
        UNIT_ASSERT(status.Level == IGraphTransformer::TStatus::Error);
        UNIT_ASSERT_STRING_CONTAINS(fixture.Ctx.IssueManager.GetIssues().ToString(), "WriteMaxPointsPerRequest");
    }
}

}   // namespace NYql
