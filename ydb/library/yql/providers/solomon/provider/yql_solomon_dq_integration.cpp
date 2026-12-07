#include "yql_solomon_dq_integration.h"
#include "yql_solomon_mkql_compiler.h"

#include <ydb/library/actors/core/actorsystem.h>
#include <ydb/library/actors/protos/actors.pb.h>
#include <ydb/library/yql/dq/expr_nodes/dq_expr_nodes.h>
#include <ydb/library/yql/providers/dq/common/yql_dq_settings.h>
#include <ydb/library/yql/providers/dq/expr_nodes/dqs_expr_nodes.h>
#include <ydb/library/yql/providers/solomon/actors/dq_solomon_metrics_queue.h>
#include <ydb/library/yql/providers/solomon/common/constants.h>
#include <ydb/library/yql/providers/solomon/common/util.h>
#include <ydb/library/yql/providers/solomon/expr_nodes/yql_solomon_expr_nodes.h>
#include <ydb/library/yql/providers/solomon/proto/dq_solomon_shard.pb.h>
#include <ydb/library/yql/providers/solomon/solomon_accessor/client/solomon_accessor_client.h>

#include <util/string/builder.h>
#include <yql/essentials/ast/yql_expr.h>
#include <yql/essentials/providers/common/dq/yql_dq_integration_impl.h>
#include <yql/essentials/providers/common/schema/expr/yql_expr_schema.h>
#include <yql/essentials/utils/log/log.h>

namespace NYql {

using namespace NNodes;

namespace {

TString GetLastName(const TString& fullName) {
    auto n = fullName.find_last_of('/');
    return (n == fullName.npos) ? fullName : fullName.substr(n + 1);
}

bool ExtractSettingValue(const TExprNode& value, TStringBuf settingName, TExprContext& ctx, TStringBuf& settingValue) {
    if (value.IsAtom()) {
        settingValue = value.Content();
        return true;
    }

    if (!value.IsCallable({ "String", "Utf8" })) {
        ctx.AddError(TIssue(ctx.GetPosition(value.Pos()), TStringBuilder() << settingName << " must be literal value"));
        return false;
    }
    settingValue = value.Head().Content();
    return true;
}

void FillScheme(const TTypeAnnotationNode& itemType, NSo::NProto::TDqSolomonShardScheme& scheme) {
    int index = 0;
    for (const TItemExprType* structItem : itemType.Cast<TStructExprType>()->GetItems()) {
        const auto itemName = structItem->GetName();
        const TDataExprType* itemType = nullptr;

        bool isOptionalUnused = false;
        YQL_ENSURE(IsDataOrOptionalOfData(structItem->GetItemType(), isOptionalUnused, itemType), "Failed to unwrap optional type");

        const auto dataType = NUdf::GetDataTypeInfo(itemType->GetSlot());

        NSo::NProto::TDqSolomonSchemeItem schemeItem;
        schemeItem.SetKey(TString(itemName));
        schemeItem.SetIndex(index++);
        schemeItem.SetDataTypeId(dataType.TypeId);

        if (dataType.Features & NUdf::DateType || dataType.Features & NUdf::TzDateType) {
            *scheme.MutableTimestamp() = std::move(schemeItem);
        } else if (dataType.Features & NUdf::NumericType) {
            scheme.MutableSensors()->Add(std::move(schemeItem));
        } else if (dataType.Features & NUdf::StringType) {
            scheme.MutableLabels()->Add(std::move(schemeItem));
        } else {
            YQL_ENSURE(false, "Invalid data type for monitoring sink: " << dataType.Name);
        }
    }
}

template <typename T>
void InsertSettingIfSet(NSo::NProto::TDqSolomonSource& source, const TString& name, const TMaybe<T>& value) {
    if (value.Defined()) {
        source.MutableSettings()->insert({ name, ToString(*value.Get()) });
    }
}

class TSolomonDqIntegration: public TDqIntegrationBase {
    static constexpr ui64 DefaultMaxPartitions = 1000;

public:
    explicit TSolomonDqIntegration(const TSolomonState::TPtr& state)
        : State_(state.Get())
    {
    }

    ui64 Partition(const TExprNode& node, TVector<TString>& partitions, TString*, TExprContext&, const TPartitionSettings& settings) override {
        const TDqSource dqSource(&node);
        auto maxPartitions = settings.MaxPartitions ? settings.MaxPartitions : DefaultMaxPartitions;

        if (const auto maybeSettings = dqSource.Settings().Maybe<TSoSourceSettings>()) {
            const auto soSourceSettings = maybeSettings.Cast();
            if (!soSourceSettings.Selectors().StringValue().empty()) {
                ui64 totalMetricsCount;
                YQL_ENSURE(TryFromString(soSourceSettings.TotalMetricsCount().StringValue(), totalMetricsCount));

                for (size_t i = 0; i < std::min<ui64>(maxPartitions, totalMetricsCount); ++i) {
                    partitions.push_back(TStringBuilder() << "partition" << i);
                }

                return 0;
            }
        }

        partitions.push_back("partition");
        return 0;
    }

    bool CanRead(const TExprNode& read, TExprContext&, bool) override {
        return TSoReadObject::Match(&read);
    }

    TMaybe<ui64> EstimateReadSize(
        ui64 /*dataSizePerJob*/, ui32 /*maxTasksPerStage*/, const TVector<const TExprNode*>& read, TExprContext&) override {
        if (AllOf(read, [](const auto val) {
                return TSoReadObject::Match(val);
            })) {
            return 0ul;   // TODO: return real size
        }
        return Nothing();
    }

    TExprNode::TPtr WrapRead(const TExprNode::TPtr& read, TExprContext& ctx, const TWrapReadSettings&) override {
        if (const auto& maybeSoReadObject = TMaybeNode<TSoReadObject>(read)) {
            const auto& soReadObject = maybeSoReadObject.Cast();
            YQL_ENSURE(soReadObject.Ref().GetTypeAnn(), "No type annotation for node " << soReadObject.Ref().Content());

            const auto& clusterName = soReadObject.DataSource().Cluster().StringValue();

            const auto token = "cluster:default_" + clusterName;
            YQL_CLOG(INFO, ProviderSolomon) << "Wrap " << read->Content() << " with token: " << token;

            auto settings = soReadObject.Object().Settings();
            auto& settingsRef = settings.Ref();
            TInstant from = TInstant::ParseIso8601("2010-01-01T00:00:00Z");
            TInstant to = TInstant::Now();
            TString program;
            TString selectors;
            std::optional<bool> downsamplingDisabled;
            std::optional<TString> downsamplingAggregation;
            std::optional<TString> downsamplingFill;
            std::optional<ui32> downsamplingGridSec;

            for (auto i = 0U; i < settingsRef.ChildrenSize(); ++i) {
                if (settingsRef.Child(i)->Head().IsAtom("from"sv)) {
                    TStringBuf value;
                    if (!ExtractSettingValue(settingsRef.Child(i)->Tail(), settingsRef.Child(i)->Head().Content(), ctx, value)) {
                        return {};
                    }
                    TInstant userFrom;
                    if (!TInstant::TryParseIso8601(value, userFrom)) {
                        ctx.AddError(TIssue(ctx.GetPosition(settingsRef.Child(i)->Head().Pos()),
                            "couldn't parse `from`, use ISO8601 format, e.g. 2025-03-12T14:40:39Z"));
                        return {};
                    }
                    from = std::min(TInstant::Now(), userFrom);
                    continue;
                }
                if (settingsRef.Child(i)->Head().IsAtom("to"sv)) {
                    TStringBuf value;
                    if (!ExtractSettingValue(settingsRef.Child(i)->Tail(), settingsRef.Child(i)->Head().Content(), ctx, value)) {
                        return {};
                    }
                    TInstant userTo;
                    if (!TInstant::TryParseIso8601(value, userTo)) {
                        ctx.AddError(TIssue(ctx.GetPosition(settingsRef.Child(i)->Head().Pos()),
                            "couldn't parse `to`, use ISO8601 format, e.g. 2025-03-12T14:40:39Z"));
                        return {};
                    }
                    to = std::min(TInstant::Now(), userTo);
                    continue;
                }
                if (settingsRef.Child(i)->Head().IsAtom("program"sv)) {
                    TStringBuf value;
                    if (!ExtractSettingValue(settingsRef.Child(i)->Tail(), settingsRef.Child(i)->Head().Content(), ctx, value)) {
                        return {};
                    }

                    program = value;
                    continue;
                }
                if (settingsRef.Child(i)->Head().IsAtom("selectors"sv)) {
                    TStringBuf value;
                    if (!ExtractSettingValue(settingsRef.Child(i)->Tail(), settingsRef.Child(i)->Head().Content(), ctx, value)) {
                        return {};
                    }

                    selectors = value;
                    continue;
                }
                if (settingsRef.Child(i)->Head().IsAtom("downsampling.disabled"sv)) {
                    TStringBuf value;
                    if (!ExtractSettingValue(settingsRef.Child(i)->Tail(), settingsRef.Child(i)->Head().Content(), ctx, value)) {
                        return {};
                    }
                    bool boolValue;
                    if (!TryFromString<bool>(value, boolValue)) {
                        ctx.AddError(TIssue(ctx.GetPosition(settingsRef.Child(i)->Head().Pos()),
                            TStringBuilder() << "downsampling.disabled must be true or false, but has " << value));
                        return {};
                    }

                    downsamplingDisabled = boolValue;
                    continue;
                }
                if (settingsRef.Child(i)->Head().IsAtom("downsampling.aggregation"sv)) {
                    TStringBuf value;
                    if (!ExtractSettingValue(settingsRef.Child(i)->Tail(), settingsRef.Child(i)->Head().Content(), ctx, value)) {
                        return {};
                    }
                    if (!IsIn({ "AVG"sv, "COUNT"sv, "DEFAULT_AGGREGATION"sv, "LAST"sv, "MAX"sv, "MIN"sv, "SUM"sv }, value)) {
                        ctx.AddError(TIssue(ctx.GetPosition(settingsRef.Child(i)->Head().Pos()),
                            TStringBuilder()
                                << "downsampling.aggregation must be one of AVG, COUNT, DEFAULT_AGGREGATION, LAST, MAX, MIN, SUM, but has "
                                << value));
                        return {};
                    }
                    downsamplingAggregation = value;
                    continue;
                }
                if (settingsRef.Child(i)->Head().IsAtom("downsampling.fill"sv)) {
                    TStringBuf value;
                    if (!ExtractSettingValue(settingsRef.Child(i)->Tail(), settingsRef.Child(i)->Head().Content(), ctx, value)) {
                        return {};
                    }
                    if (!IsIn({ "NONE"sv, "NULL"sv, "PREVIOUS"sv }, value)) {
                        ctx.AddError(TIssue(ctx.GetPosition(settingsRef.Child(i)->Head().Pos()),
                            TStringBuilder() << "downsampling.fill must be one of NONE, NULL, PREVIOUS, but has " << value));
                        return {};
                    }
                    downsamplingFill = value;
                    continue;
                }
                if (settingsRef.Child(i)->Head().IsAtom("downsampling.gridinterval"sv)) {
                    TStringBuf value;
                    if (!ExtractSettingValue(settingsRef.Child(i)->Tail(), "downsampling.grid_interval"sv, ctx, value)) {
                        return {};
                    }
                    ui32 intValue = 0;
                    if (!TryFromString(value, intValue)) {
                        ctx.AddError(TIssue(ctx.GetPosition(settingsRef.Child(i)->Head().Pos()),
                            TStringBuilder() << "downsampling.grid_interval must be positive number, but has " << value));
                        return {};
                    }
                    downsamplingGridSec = intValue;
                    continue;
                }

                ctx.AddError(TIssue(ctx.GetPosition(settingsRef.Child(i)->Head().Pos()),
                    TStringBuilder() << "Unknown setting " << settingsRef.Child(i)->Head().Content()));
                return {};
            }

            if (downsamplingDisabled.has_value() && *downsamplingDisabled) {
                if (downsamplingAggregation || downsamplingFill || downsamplingGridSec) {
                    ctx.AddError(TIssue(ctx.GetPosition(settingsRef.Pos()), "downsampling.disabled must be false if downsampling.aggregation, "
                                                                            "downsampling.fill or downsampling.grid_interval is specified"));
                    return {};
                }
            } else {
                downsamplingDisabled = false;
                if (!downsamplingAggregation) {
                    downsamplingAggregation = "AVG";
                }
                if (!downsamplingFill) {
                    downsamplingFill = "PREVIOUS";
                }
                if (!downsamplingGridSec) {
                    downsamplingGridSec = 15;
                }
            }

            // clang-format off
            return Build<TDqSourceWrap>(ctx, read->Pos())
                .Input<TSoSourceSettings>()
                    .World(soReadObject.World())
                    .Project(soReadObject.Object().Project())
                    .Token<TCoSecureParam>()
                        .Name().Build(token)
                        .Build()
                    .RowType(soReadObject.RowType())
                    .SystemColumns(soReadObject.SystemColumns())
                    .LabelNames(soReadObject.LabelNames())
                    .RequiredLabelNames(soReadObject.RequiredLabelNames())
                    .From<TCoAtom>().Build(from.ToStringUpToSeconds())
                    .To<TCoAtom>().Build(to.ToStringUpToSeconds())
                    .Selectors<TCoAtom>().Build(selectors)
                    .Program<TCoAtom>().Build(program)
                    .DownsamplingDisabled<TCoBool>().Literal().Build(*downsamplingDisabled ? "true" : "false").Build()
                    .DownsamplingAggregation<TCoAtom>().Build(downsamplingAggregation ? *downsamplingAggregation : "")
                    .DownsamplingFill<TCoAtom>().Build(downsamplingFill ? *downsamplingFill : "")
                    .DownsamplingGridSec<TCoUint32>().Literal().Build(ToString(downsamplingGridSec ? *downsamplingGridSec : 0)).Build()
                    .TotalMetricsCount(soReadObject.TotalMetricsCount())
                    .LabelNameAliases(soReadObject.LabelNameAliases())
                    .Build()
                .DataSource(soReadObject.DataSource().Cast<TCoDataSource>())
                .RowType(soReadObject.RowType())
                .Settings(settings)
                .Done().Ptr();
            // clang-format on
        }
        return read;
    }

    TMaybe<bool> CanWrite(const TExprNode& write, TExprContext&) override {
        if (!State_->WriteThroughDqIntegration) {
            return TSoWrite::Match(&write);
        }

        return TSoWriteToShard::Match(&write);
    }

    TExprNode::TPtr WrapWrite(const TExprNode::TPtr& writeNode, TExprContext& ctx) override {
        if (!State_->WriteThroughDqIntegration) {
            return writeNode;
        }

        const auto write = TMaybeNode<TSoWriteToShard>(writeNode).Cast();
        return Build<TSoInsert>(ctx, write.Pos())
            .World(write.World())
            .DataSink(write.DataSink())
            .Shard(write.Shard())
            .Input(write.Input())
            .Done()
            .Ptr();
    }

    void FillSourceSettings(
        const TExprNode& node, ::google::protobuf::Any& protoSettings, TString& sourceType, size_t maxTasksPerStage, TExprContext&) override {
        const TDqSource dqSource(&node);
        const auto maybeSettings = dqSource.Settings().Maybe<TSoSourceSettings>();
        if (!maybeSettings) {
            return;
        }

        const auto settings = maybeSettings.Cast();
        const auto& cluster = dqSource.DataSource().Cast<TSoDataSource>().Cluster().StringValue();
        const auto* clusterDesc = State_->Configuration->ClusterConfigs.FindPtr(cluster);
        YQL_ENSURE(clusterDesc, "Unknown cluster " << cluster);

        NSo::NProto::TDqSolomonSource source = NSo::FillSolomonSource(clusterDesc, settings.Project().StringValue());

        source.SetFrom(TInstant::ParseIso8601(settings.From().StringValue()).Seconds());
        source.SetTo(TInstant::ParseIso8601(settings.To().StringValue()).Seconds());

        auto selectors = settings.Selectors().StringValue();
        if (!selectors.empty()) {
            NSo::TSelectors selectorValues;
            if (auto error = NSo::BuildSelectorValues(source, selectors, selectorValues)) {
                throw yexception() << *error;
            }
            NSo::SelectorsToProto(selectorValues, *source.MutableSelectors());
        }

        auto program = settings.Program().StringValue();
        if (!program.empty()) {
            source.SetProgram(program);
        }

        auto& downsampling = *source.MutableDownsampling();
        const bool isDisabled = FromString<bool>(settings.DownsamplingDisabled().Literal().Value());
        downsampling.SetDisabled(isDisabled);
        downsampling.SetAggregation(settings.DownsamplingAggregation().StringValue());
        downsampling.SetFill(settings.DownsamplingFill().StringValue());
        const ui32 gridIntervalSec = FromString<ui32>(settings.DownsamplingGridSec().Literal().Value());
        downsampling.SetGridMs(gridIntervalSec * 1000);

        source.MutableToken()->SetName(settings.Token().Name().StringValue());

        THashSet<TString> uniqueColumns;
        for (const auto& c : settings.SystemColumns()) {
            const auto& columnAsString = c.StringValue();
            uniqueColumns.insert(columnAsString);
            source.AddSystemColumns(columnAsString);
        }

        for (const auto& c : settings.LabelNames()) {
            const auto& columnAsString = c.StringValue();
            source.AddLabelNames(columnAsString);
        }

        for (const auto& c : settings.LabelNameAliases()) {
            const auto& columnAsString = c.StringValue();
            if (!uniqueColumns.insert(columnAsString).second) {
                throw yexception() << "Column " << columnAsString << " already registered";
            }
            source.AddLabelNameAliases(columnAsString);
        }

        for (const auto& c : settings.RequiredLabelNames()) {
            const auto& labelAsString = c.StringValue();
            source.AddRequiredLabelNames(labelAsString);
        }

        auto& solomonConfig = State_->Configuration;

        InsertSettingIfSet(source, "metricsQueueBatchCountLimit", solomonConfig->MetricsQueueBatchCountLimit.Get());
        InsertSettingIfSet(source, "metricsQueuePrefetchSize", solomonConfig->MetricsQueuePrefetchSize.Get());
        InsertSettingIfSet(source, "enableSolomonClientPostApi", solomonConfig->_EnableSolomonClientPostApi.Get());
        InsertSettingIfSet(source, "computeActorBatchSize", solomonConfig->ComputeActorBatchSize.Get());
        InsertSettingIfSet(source, "truePointsFindRange", solomonConfig->_TruePointsFindRange.Get());
        InsertSettingIfSet(source, "maxListingPageSize", solomonConfig->_MaxListingPageSize.Get());
        InsertSettingIfSet(source, "maxApiInflight", solomonConfig->MaxApiInflight.Get());
        InsertSettingIfSet(source, "maxDataInflightBytes", solomonConfig->MaxDataInflightBytes.Get());
        InsertSettingIfSet(source, "maxPointsPerOneRequest", solomonConfig->MaxPointsPerOneRequest.Get());
        InsertSettingIfSet(source, "poisonTimeoutSec", solomonConfig->PoisonTimeoutSec.Get());
        InsertSettingIfSet(source, "roundRobinStageTimeoutMs", solomonConfig->RoundRobinStageTimeoutMs.Get());
        InsertSettingIfSet(source, "labelsListingLimit", solomonConfig->LabelsListingLimit.Get());

        if (!selectors.empty()) {
            ui64 totalMetricsCount;
            YQL_ENSURE(TryFromString(settings.TotalMetricsCount(), totalMetricsCount));

            auto providerFactory = State_->CredentialsFactory->Create(State_->Configuration->Tokens.at(cluster));
            auto credentialsProvider = providerFactory->CreateProvider();

            NDq::TDqSolomonReadParams readParams{ .Source = source };

            YQL_ENSURE(NActors::TlsActivationContext);
            auto metricsQueueActor = NActors::TActivationContext::ActorSystem()->Register(
                NDq::CreateSolomonMetricsQueueActor(std::min<ui64>(maxTasksPerStage ? maxTasksPerStage : DefaultMaxPartitions,
                                                        totalMetricsCount), readParams, credentialsProvider,
                    NSo::ParseSolomonReadActorConfig(source.settings())), NActors::TMailboxType::HTSwap, State_->ExecutorPoolId);

            NActorsProto::TActorId protoId;
            ActorIdToProto(metricsQueueActor, &protoId);
            TString stringId;
            google::protobuf::TextFormat::PrintToString(protoId, &stringId);

            source.MutableSettings()->insert({ "metricsQueueActor", stringId });
        }

        protoSettings.PackFrom(source);
        sourceType = "SolomonSource";
    }

    void FillSinkSettings(const TExprNode& node, ::google::protobuf::Any& protoSettings, TString& sinkType) override {
        const auto maybeDqSink = TMaybeNode<TDqSink>(&node);
        if (!maybeDqSink) {
            return;
        }
        const auto dqSink = maybeDqSink.Cast();

        const auto settings = dqSink.Settings();
        const auto maybeShard = TMaybeNode<TSoShard>(settings.Raw());
        if (!maybeShard) {
            return;
        }

        const TSoShard shard = maybeShard.Cast();

        const auto solomonCluster = shard.SolomonCluster().StringValue();
        const auto* clusterDesc = State_->Configuration->ClusterConfigs.FindPtr(solomonCluster);
        YQL_ENSURE(clusterDesc, "Unknown cluster " << solomonCluster);

        NSo::NProto::TDqSolomonShard shardDesc;
        shardDesc.SetEndpoint(clusterDesc->GetCluster());
        shardDesc.SetProject(shard.Project().StringValue());
        shardDesc.SetCluster(shard.Cluster().StringValue());
        shardDesc.SetService(shard.Service().StringValue());

        shardDesc.SetClusterType(
            NSo::IsMoniumProject(*clusterDesc) ? NSo::NProto::CT_MONIUM : NSo::MapClusterType(clusterDesc->GetClusterType()));
        shardDesc.SetUseSsl(clusterDesc->GetUseSsl());

        const TTypeAnnotationNode* itemType = shard.RowType().Ref().GetTypeAnn()->Cast<TTypeExprType>()->GetType();
        FillScheme(*itemType, *shardDesc.MutableScheme());

        const auto config = State_->Configuration->Snapshot();
        const auto metricNameLabel = config->WriteMetricNameLabel.Get().GetOrElse(TString("name"));
        YQL_ENSURE(shardDesc.GetClusterType() != NSo::NProto::CT_MONITORING || metricNameLabel == "name",
            "solomon.WriteMetricNameLabel cannot change the metric name key for Cloud Monitoring");
        if (shardDesc.GetClusterType() != NSo::NProto::CT_MONITORING) {
            for (const auto& label : shardDesc.GetScheme().GetLabels()) {
                YQL_ENSURE(label.GetKey() != metricNameLabel,
                    "solomon.WriteMetricNameLabel conflicts with input label '" << metricNameLabel << "'");
            }
        }
        shardDesc.SetMetricNameLabel(metricNameLabel);
        shardDesc.SetMaxRequestsInflight(config->WriteMaxRequestsInflight.Get().GetOrElse(NSo::NConstants::DefaultWriteMaxRequestsInflight));
        shardDesc.SetMaxPointsPerRequest(config->WriteMaxPointsPerRequest.Get().GetOrElse(NSo::NConstants::DefaultWriteMaxPointsPerRequest));
        YQL_ENSURE(shardDesc.GetMaxPointsPerRequest() >= static_cast<ui64>(shardDesc.GetScheme().SensorsSize()),
            "solomon.WriteMaxPointsPerRequest must be at least the number of sensors in a row");

        if (auto maybeToken = shard.Token()) {
            shardDesc.MutableToken()->SetName(TString(maybeToken.Cast().Name().Value()));
        }

        protoSettings.PackFrom(shardDesc);
        sinkType = "SolomonSink";
    }

    bool FillSourcePlanProperties(const NNodes::TExprBase& node, TMap<TString, NJson::TJsonValue>& properties) override {
        if (!node.Maybe<TDqSource>()) {
            return false;
        }

        auto source = node.Cast<TDqSource>();
        const auto maybeSettings = source.Settings().Maybe<TSoSourceSettings>();
        if (!maybeSettings) {
            return false;
        }

        const auto settings = maybeSettings.Cast();
        const auto& cluster = source.DataSource().Cast<TSoDataSource>().Cluster().StringValue();
        const auto* clusterDesc = State_->Configuration->ClusterConfigs.FindPtr(cluster);

        properties["ExternalDataSource"] = GetLastName(cluster);
        properties["ClusterType"] = clusterDesc->GetClusterType() == TSolomonClusterConfig::SCT_SOLOMON ? "solomon" : "monitoring";

        properties["From"] = settings.From().StringValue();
        properties["To"] = settings.To().StringValue();

        auto selectors = settings.Selectors().StringValue();
        if (!selectors.empty()) {
            properties["Selectors"] = selectors;
        }

        auto program = settings.Program().StringValue();
        if (!program.empty()) {
            properties["Program"] = program;
        }

        const bool isDisabled = FromString<bool>(settings.DownsamplingDisabled().Literal().Value());
        if (!isDisabled) {
            properties["DownsamplingDisabled"] = "false";
            properties["DownsamplingAggregation"] = settings.DownsamplingAggregation().StringValue();
            properties["DownsamplingFill"] = settings.DownsamplingFill().StringValue();
            properties["DownsamplingGridInterval"] = settings.DownsamplingGridSec().Literal().Value();
        } else {
            properties["DownsamplingDisabled"] = "true";
        }

        return true;
    }

    void RegisterMkqlCompiler(NCommon::TMkqlCallableCompilerBase& compiler) override {
        RegisterDqSolomonMkqlCompilers(compiler);
    }

private:
    TSolomonState* State_;   // State owns dq integration, so back reference must be not smart.
};

}   // namespace

THolder<IDqIntegration> CreateSolomonDqIntegration(const TSolomonState::TPtr& state) {
    return MakeHolder<TSolomonDqIntegration>(state);
}

}   // namespace NYql
