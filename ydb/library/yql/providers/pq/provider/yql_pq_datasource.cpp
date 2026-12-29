#include "yql_pq_datasource_constraints.h"
#include "yql_pq_helpers.h"
#include "yql_pq_provider_impl.h"
#include "yql_pq_settings.h"
#include "yql_pq_topic_key_parser.h"

#include <ydb/library/yql/dq/expr_nodes/dq_expr_nodes.h>
#include <ydb/library/yql/dq/opt/dq_opt.h>
#include <ydb/library/yql/providers/pq/common/pq_meta_fields.h>
#include <ydb/library/yql/providers/pq/common/yql_names.h>
#include <ydb/library/yql/providers/pq/expr_nodes/yql_pq_expr_nodes.h>

#include <yql/essentials/core/expr_nodes/yql_expr_nodes.h>
#include <yql/essentials/core/yql_expr_type_annotation.h>
#include <yql/essentials/providers/common/config/transformer/yql_configuration_transformer.h>
#include <yql/essentials/providers/common/provider/yql_data_provider_impl.h>
#include <yql/essentials/providers/common/provider/yql_provider.h>
#include <yql/essentials/providers/common/provider/yql_provider_names.h>
#include <yql/essentials/providers/common/transform/yql_lazy_init.h>
#include <yql/essentials/utils/log/log.h>

namespace NYql {

using namespace NNodes;

namespace {

class TPqDataSourceProvider: public TDataProviderBase {
public:
    TPqDataSourceProvider(TPqState::TPtr state, IPqGateway::TPtr gateway)
        : State_(state)
        , Gateway_(gateway)
        , ConfigurationTransformer_([this]() {
            return MakeHolder<NCommon::TProviderConfigurationTransformer>(State_->Configuration, *State_->Types, TString{ PqProviderName });
        })
        , LoadMetaDataTransformer_(CreatePqLoadTopicMetadataTransformer(State_))
        , TypeAnnotationTransformer_(CreatePqDataSourceTypeAnnotationTransformer(State_))
        , IODiscoveryTransformer_(CreatePqIODiscoveryTransformer(State_))
        , ConstraintsTransformer_(CreatePqDataSourceConstraintTransformer(State_))
    {
    }

    TStringBuf GetName() const override {
        return PqProviderName;
    }

    bool ValidateParameters(TExprNode& node, TExprContext& ctx, TMaybe<TString>& cluster) override {
        if (node.IsCallable(TCoDataSource::CallableName())) {
            if (node.Child(0)->Content() == PqProviderName) {
                auto clusterName = node.Child(1)->Content();
                const auto& clusterSettings = State_->Configuration->ClustersConfigurationSettings;
                if (clusterName != NCommon::ALL_CLUSTERS && !clusterSettings.FindPtr(clusterName)) {
                    ctx.AddError(TIssue(ctx.GetPosition(node.Child(1)->Pos()), TStringBuilder() << "Unknown cluster name: " << clusterName));
                    return false;
                }
                cluster = clusterName;
                return true;
            }
        }
        ctx.AddError(TIssue(ctx.GetPosition(node.Pos()), "Invalid Pq DataSource parameters"));
        return false;
    }

    bool CanParse(const TExprNode& node) override {
        if (node.IsCallable(TCoRead::CallableName())) {
            return TPqDataSource::Match(node.Child(1));
        }
        return TypeAnnotationTransformer_->CanParse(node);
    }

    IGraphTransformer& GetIODiscoveryTransformer() override {
        return *IODiscoveryTransformer_;
    }

    IGraphTransformer& GetConfigurationTransformer() override {
        return *ConfigurationTransformer_;
    }

    IGraphTransformer& GetLoadTableMetadataTransformer() override {
        return *LoadMetaDataTransformer_;
    }

    IGraphTransformer& GetTypeAnnotationTransformer(bool instantOnly) override {
        Y_UNUSED(instantOnly);
        return *TypeAnnotationTransformer_;
    }

    IGraphTransformer& GetConstraintTransformer(bool instantOnly, bool subGraph) override {
        Y_UNUSED(instantOnly, subGraph);
        return *ConstraintsTransformer_;
    }

    TExprNode::TPtr RewriteIO(const TExprNode::TPtr& node, TExprContext& ctx) override {
        Y_UNUSED(ctx);
        YQL_CLOG(INFO, ProviderPq) << "RewriteIO";
        if (auto left = TMaybeNode<TCoLeft>(node)) {
            return left.Input().Maybe<TPqRead>().World().Cast().Ptr();
        }

        auto read = TCoRight(node).Input().Cast<TPqRead>();
        TIssueScopeGuard issueScopeRead(ctx.IssueManager, [&]() {
            return MakeIntrusive<TIssue>(ctx.GetPosition(read.Pos()), TStringBuilder() << "At function: " << TCoRead::CallableName());
        });

        TTopicKeyParser topicKeyParser(read.FreeArgs().Get(2).Ref(), read.Ref().Child(4), ctx);
        const TString cluster(read.DataSource().Cluster().Value());
        const auto* topicMeta = State_->FindTopicMeta(cluster, topicKeyParser.GetTopicPath());
        if (!topicMeta) {
            ctx.AddError(TIssue(
                ctx.GetPosition(read.Pos()), TStringBuilder() << "Unknown topic `" << cluster << "`.`" << topicKeyParser.GetTopicPath() << "`"));
            return nullptr;
        }

        TVector<TCoNameValueTuple> sourceMetadata;
        if (!State_->ForbidYqlSysColumnsAndSystemMetadata) {
            for (auto sysColumn : GetAllowedPqMetaSysColumns(
                     State_->ShouldAddTransparentPrefixToTransparentSystemColumns(), State_->EnableUserAttributesInTopicQuery)) {
                sourceMetadata.push_back(
                    Build<TCoNameValueTuple>(ctx, read.Pos()).Name().Build("system") .Value<TCoAtom>().Build(sysColumn) .Done());
            }
        }

        // Also register __ydb_-prefixed system columns
        for (auto ydbColumn : GetAllowedYdbSysColumns(State_->EnableUserAttributesInTopicQuery, State_->AllowYdbSysColumns())) {
            sourceMetadata.push_back(
                Build<TCoNameValueTuple>(ctx, read.Pos()).Name().Build("system") .Value<TCoAtom>().Build(ydbColumn) .Done());
        }

        // clang-format off
        auto topicNode = Build<TPqTopic>(ctx, read.Pos())
            .Cluster().Value(cluster).Build()
            .Database().Value(State_->Configuration->GetDatabaseForTopic(cluster)).Build()
            .Path().Value(topicKeyParser.GetTopicPath()).Build()
            .RowSpec(topicMeta->RowSpec)
            .Props(BuildTopicPropsList(*topicMeta, read.Pos(), ctx))
            .Metadata().Add(sourceMetadata).Build()
            .Done();
        // clang-format on

        TExprNode::TPtr columns = topicKeyParser.GetColumnOrder();

        auto format = topicKeyParser.GetFormat();
        if (format.empty()) {
            format = "raw";
        }

        // csv: physical field order only as explicit atom list in userschema (third argument / tail), same as S3 ColumnOrder.
        if (format == "csv"sv) {
            if (!columns || !columns->IsList() || columns->ChildrenSize() == 0) {
                ctx.AddError(TIssue(
                    ctx.GetPosition(read.Pos()), "csv format requires SCHEMA with explicitly listed column names to determine column order"));
                return nullptr;
            }
        }

        auto settings = Build<TCoNameValueTupleList>(ctx, read.Pos());

        auto consumerName = State_->Configuration->Consumer.Get();
        if (auto consumer = topicKeyParser.GetConsumer()) {
            if (!State_->EnableConsumerHint) {
                ctx.AddError(TIssue(ctx.GetPosition(consumer->Pos()), "CONSUMER hint is not supported"));
                return nullptr;
            }
            if (!EnsureTupleSize(*consumer, 2, ctx) || !EnsureAtom(*consumer->Child(1), ctx)) {
                return nullptr;
            }
            if (consumer->Child(1)->Content().empty()) {
                ctx.AddError(TIssue(ctx.GetPosition(consumer->Pos()), "CONSUMER must not be empty"));
                return nullptr;
            }
            consumerName = TString(consumer->Child(1)->Content());
            settings.Add(std::move(consumer));
        }

        // Metadata is shared by all reads of a topic, but each read can select its own consumer.
        // YTFlow provisions hinted consumers and their read rules during pipeline preparation.
        const bool managedByYtflow = State_->IsYtflowEngine() && topicKeyParser.GetConsumer() &&
                                     !State_->Configuration->ClustersConfigurationSettings.at(cluster).ConfigManagerEndpoint.empty();
        if (!managedByYtflow && consumerName && !consumerName->empty() && topicMeta->FederatedTopic) {
            for (const auto& topic : *topicMeta->FederatedTopic) {
                // A zero partition count means that topic description failed or the physical cluster is unavailable for read.
                if (topic.PartitionsCount && !topic.Consumers.contains(*consumerName)) {
                    TStringBuilder message;
                    message << "Consumer `" << *consumerName << "` does not exist in topic `" << topicKeyParser.GetTopicPath() << '`';
                    if (!topic.Info.Name.empty()) {
                        message << " on cluster `" << topic.Info.Name << '`';
                    }
                    ctx.AddError(TIssue(ctx.GetPosition(read.Pos()), message));
                    return nullptr;
                }
            }
        }

        bool hasDateTimeFormat = false;
        bool hasDateTimeFormatName = false;
        if (auto dateTimeFormatName = topicKeyParser.GetDateTimeFormatName()) {
            if (!NCommon::ValidateDateTimeFormatName(dateTimeFormatName->Child(1)->Content(), ctx)) {
                return nullptr;
            }
            settings.Add(std::move(dateTimeFormatName));
            hasDateTimeFormatName = true;
        }

        if (auto dateTimeFormat = topicKeyParser.GetDateTimeFormat()) {
            settings.Add(std::move(dateTimeFormat));
            hasDateTimeFormat = true;
        }

        if (hasDateTimeFormat && hasDateTimeFormatName) {
            ctx.AddError(TIssue(ctx.GetPosition(read.Pos()), "Don't use data.datetime.format_name and data.datetime.format together"));
            return nullptr;
        }

        if (!hasDateTimeFormat && !hasDateTimeFormatName) {
            settings.Add<TExprList>().Add<TCoAtom>().Build("data.datetime.formatname") .Add<TCoAtom>().Build("POSIX") .Build();
        }

        bool hasTimestampFormat = false;
        bool hasTimestampFormatName = false;
        if (auto timestampFormatName = topicKeyParser.GetTimestampFormatName()) {
            if (!NCommon::ValidateTimestampFormatName(timestampFormatName->Child(1)->Content(), ctx)) {
                return nullptr;
            }
            settings.Add(std::move(timestampFormatName));
            hasTimestampFormatName = true;
        }

        if (auto timestampFormat = topicKeyParser.GetTimestampFormat()) {
            settings.Add(std::move(timestampFormat));
            hasTimestampFormat = true;
        }

        if (hasTimestampFormat && hasTimestampFormatName) {
            ctx.AddError(TIssue(ctx.GetPosition(read.Pos()), "Don't use data.timestamp.format_name and data.timestamp.format together"));
            return nullptr;
        }

        if (!hasTimestampFormat && !hasTimestampFormatName) {
            settings.Add<TExprList>().Add<TCoAtom>().Build("data.timestamp.formatname") .Add<TCoAtom>().Build("POSIX") .Build();
        }

        if (auto dateFormat = topicKeyParser.GetDateFormat()) {
            settings.Add(std::move(dateFormat));
        }

        if (auto watermarkGranularity = topicKeyParser.GetWatermarkGranularity()) {
            settings.Add(std::move(watermarkGranularity));
        }

        if (auto watermarkIdleTimeout = topicKeyParser.GetWatermarkIdleTimeout()) {
            settings.Add(std::move(watermarkIdleTimeout));
        }

        if (auto skipJsonErrors = topicKeyParser.GetSkipJsonErrors()) {
            settings.Add(std::move(skipJsonErrors));
        }

        if (auto csvDelimiter = topicKeyParser.GetCsvDelimiter()) {
            settings.Add(std::move(csvDelimiter));
        }

        if (auto streamingTopicRead = topicKeyParser.GetStreamingTopicRead()) {
            if (!topicKeyParser.ParseStreamingTopicRead(*streamingTopicRead, ctx)) {
                return nullptr;
            }
            settings.Add(std::move(streamingTopicRead));
        }

        TExprNode::TPtr userSchemaColumnsList;
        if (format == "csv"sv) {
            YQL_ENSURE(columns && columns->IsList());
            // Own copy: Columns may later be rewritten to projection order; UserSchemaColumns must keep file order.
            userSchemaColumnsList = ctx.NewList(read.Pos(), columns->ChildrenList());
        } else {
            userSchemaColumnsList = Build<TCoVoid>(ctx, read.Pos()).Done().Ptr();
        }

        TExprNode::TPtr watermarkArg;
        if (auto watermark = topicKeyParser.GetWatermark()) {
            watermarkArg = std::move(watermark);
            YQL_ENSURE(TCoLambda::Match(watermarkArg.Get()));
        } else {
            watermarkArg = Build<TCoVoid>(ctx, read.Pos()).Done().Ptr();
        }

        // clang-format off
        auto builder = Build<TPqReadTopic>(ctx, read.Pos())
            .World(read.World())
            .DataSource(read.DataSource())
            .Topic(std::move(topicNode))
            .Columns(columns ? std::move(columns) : Build<TCoVoid>(ctx, read.Pos()).Done().Ptr())
            .Format().Value(format).Build()
            .Compression().Value(topicKeyParser.GetCompression()).Build()
            .LimitHint<TCoVoid>().Build()
            .Settings(settings.Done())
            .Watermark(std::move(watermarkArg))
            .UserSchemaColumns(std::move(userSchemaColumnsList));
        // clang-format on

        return Build<TCoRight>(ctx, read.Pos()).Input(builder.Done()).Done().Ptr();
    }

    const THashMap<TString, TString>* GetClusterTokens() override {
        return &State_->Configuration->Tokens;
    }

    const THashSet<TString>& GetValidClusters() override {
        return State_->Configuration->GetValidClusters();
    }

    bool GetDependencies(const TExprNode& node, TExprNode::TListType& children, bool compact) override {
        Y_UNUSED(compact);

        for (auto& child : node.Children()) {
            children.push_back(child.Get());
        }

        if (TMaybeNode<TPqReadTopic>(&node)) {
            return true;
        }
        return false;
    }

    ui32 GetInputs(const TExprNode& node, TVector<TPinInfo>& inputs, bool withLimits) override {
        Y_UNUSED(withLimits);
        if (auto maybeRead = TMaybeNode<TPqReadTopic>(&node)) {
            if (auto maybeTopic = maybeRead.Topic()) {
                TStringBuf cluster;
                if (auto dataSource = maybeRead.DataSource().Maybe<TPqDataSource>()) {
                    cluster = dataSource.Cast().Cluster().Value();
                }
                auto topicDisplayName = MakeTopicDisplayName(cluster, maybeTopic.Cast().Path().Value());
                inputs.push_back(TPinInfo(maybeRead.DataSource().Raw(), nullptr, maybeTopic.Cast().Raw(), topicDisplayName, false));
                return 1;
            }
        }
        return 0;
    }

    void AddCluster(const TString& clusterName, const THashMap<TString, TString>& properties) override {
        NYql::TPqClusterConfig cluster;
        cluster.SetName(clusterName);
        cluster.SetClusterType(NYql::TPqClusterConfig::CT_DATA_STREAMS);
        const TString& location = properties.Value("location", "");
        cluster.SetEndpoint(location);
        cluster.SetToken(properties.Value("token", ""));
        cluster.SetDatabase(properties.Value("database_name", ""));
        TString useTls = properties.Value("use_tls", "false");
        useTls.to_lower();
        cluster.SetUseSsl(useTls == "true"sv);
        TString sharedReading = properties.Value("shared_reading", "false");
        sharedReading.to_lower();
        cluster.SetSharedReading(sharedReading == "true"sv);
        if (auto readingGroup = properties.FindPtr("shared_reading_group")) {
            cluster.SetReadGroup(*readingGroup);
        }

        State_->Configuration->AddCluster(cluster, State_->DatabaseIds, State_->Types->Credentials, State_->DbResolver, properties);
        Gateway_->AddCluster(cluster);
    }

    IDqIntegration* GetDqIntegration() override {
        return State_->DqIntegration.Get();
    }

    IYtflowIntegration* GetYtflowIntegration() override {
        return State_->YtflowIntegration.Get();
    }

    IYtflowOptimization* GetYtflowOptimization() override {
        return State_->YtflowOptimization.Get();
    }

private:
    TPqState::TPtr State_;
    IPqGateway::TPtr Gateway_;
    TLazyInitHolder<IGraphTransformer> ConfigurationTransformer_;
    THolder<IGraphTransformer> LoadMetaDataTransformer_;
    THolder<TVisitorTransformerBase> TypeAnnotationTransformer_;
    THolder<IGraphTransformer> IODiscoveryTransformer_;
    const TAutoPtr<IGraphTransformer> ConstraintsTransformer_;
};

}   // anonymous namespace

TIntrusivePtr<IDataProvider> CreatePqDataSource(TPqState::TPtr state, IPqGateway::TPtr gateway) {
    return new TPqDataSourceProvider(state, gateway);
}

}   // namespace NYql
