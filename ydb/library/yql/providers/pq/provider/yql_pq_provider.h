#pragma once

#include <ydb/library/yql/providers/common/db_id_async_resolver/database_type.h>
#include <ydb/library/yql/providers/common/db_id_async_resolver/db_async_resolver.h>
#include <ydb/library/yql/providers/pq/expr_nodes/yql_pq_expr_nodes.h>
#include <ydb/library/yql/providers/pq/gateway/abstract/yql_pq_gateway.h>
#include <ydb/library/yql/providers/pq/proto/dq_io.pb.h>

#include <util/generic/hash_set.h>
#include <util/generic/ptr.h>
#include <yql/essentials/ast/yql_expr.h>
#include <yql/essentials/ast/yql_pos_handle.h>
#include <yql/essentials/core/yql_data_provider.h>

namespace NKikimr::NMiniKQL {

class IFunctionRegistry;

}   // namespace NKikimr::NMiniKQL

namespace NYql {

struct TPqConfiguration;
struct TKafkaConfiguration;

struct TPqState: public TThrRefBase {
    using TPtr = TIntrusivePtr<TPqState>;

    struct TTopicMeta {
        TPositionHandle Pos;
        bool RawFormat = true;
        TExprNode::TPtr RowSpec;
        TExprNode::TPtr ColumnOrder;
        TMaybe<IPqGateway::TDescribeFederatedTopicResult> FederatedTopic;
    };

public:
    explicit TPqState(const TString& sessionId, bool strictConfigValidation = false);

    const TTopicMeta* FindTopicMeta(const TString& cluster, const TString& topicPath) const;

    const TTopicMeta* FindTopicMeta(const NNodes::TPqTopic& topic) const {
        return FindTopicMeta(topic.Cluster().StringValue(), topic.Path().StringValue());
    }

    bool IsYtflowEngine() const;
    bool AllowYdbSysColumns() const;
    bool ShouldAddTransparentPrefixToTransparentSystemColumns() const;

public:
    bool UseActorSystemThreadsInTopicClient = true;
    bool AddTransparentPrefixToTransparentSystemColumns = true;
    bool EnableUserAttributesInTopicQuery = false;
    bool StreamingTopicsReadByDefault = true;
    bool AllowYtflowEngine = false;
    bool EnableTopicsPredicatePushdown = false;
    bool EnablePqConstraintsTransformer = false;
    bool ForbidYqlSysColumnsAndSystemMetadata = false;
    bool EnableWatermarks = false;
    bool EnableWatermarksAdvanced = false;
    bool EnableStreamingPartitionBalancing = false;
    bool EnableExactlyOnceDeliveryGuaranty = false;
    bool EnableConsumerRewindForDisposition = false;
    bool EnableSettingsValidation = false;
    TString DeferredPublicationExtIdPrefix;
    const TString SessionId;
    THashMap<std::pair<TString, TString>, TTopicMeta> Topics;

    TTypeAnnotationContext* Types = nullptr;
    TIntrusivePtr<TPqConfiguration> Configuration;
    TIntrusivePtr<TKafkaConfiguration> KafkaConfiguration;
    const NKikimr::NMiniKQL::IFunctionRegistry* FunctionRegistry = nullptr;
    IPqGateway::TPtr Gateway;
    THolder<IDqIntegration> DqIntegration;
    THolder<IYtflowIntegration> YtflowIntegration;
    THolder<IYtflowOptimization> YtflowOptimization;
    THashMap<std::pair<TString, NYql::EDatabaseType>, NYql::TDatabaseAuth> DatabaseIds;
    std::shared_ptr<NYql::IDatabaseAsyncResolver> DbResolver;
    NPq::NProto::StreamingDisposition Disposition;
    TString WatermarkLateEventsPolicy;
    std::vector<std::pair<TString, TString>> TaskSensorLabels;
    std::vector<ui64> NodeIds;
    THashSet<TString> DatabasePathsToAdjust;
};

TDataProviderInitializer GetPqDataProviderInitializer(IPqGateway::TPtr gateway,
    std::shared_ptr<NYql::IDatabaseAsyncResolver> dbResolver = nullptr, const NPq::NProto::StreamingDisposition& disposition = {},
    const std::vector<std::pair<TString, TString>>& taskSensorLabels = {}, const std::vector<ui64>& nodeIds = {},
    bool useActorSystemThreadsInTopicClient = true, bool allowYtflowEngine = false, bool addTransparentPrefixToTransparentSystemColumns = true,
    const THashSet<TString>& databasePathsToAdjust = {});

TIntrusivePtr<IDataProvider> CreatePqDataSource(TPqState::TPtr state, IPqGateway::TPtr gateway);
TIntrusivePtr<IDataProvider> CreateKafkaConfigurationProvider(TPqState::TPtr state);
TIntrusivePtr<IDataProvider> CreatePqDataSink(TPqState::TPtr state, IPqGateway::TPtr gateway);

}   // namespace NYql
