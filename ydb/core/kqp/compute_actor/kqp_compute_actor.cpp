#include <ydb/library/yql/providers/yt/async_io/yql_yt_message_stream_source.h>
#include "kqp_compute_actor.h"
#include "kqp_compute_actor_impl.h"

#include "kqp_scan_compute_actor.h"
#include "kqp_scan_fetcher_actor.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/kqp/federated_query/actors/lookup_actor/kikimr_lookup_factories.h>
#include <ydb/core/kqp/runtime/kqp_compute.h>
#include <ydb/core/kqp/runtime/common/kqp_remote_embedder_stage.h>
#include <ydb/core/kqp/runtime/kqp_full_text_source.h>
#include <ydb/core/kqp/runtime/kqp_read_actor.h>
#include <ydb/core/kqp/runtime/kqp_read_table.h>
#include <ydb/core/kqp/runtime/kqp_sequencer_factory.h>
#include <ydb/core/kqp/runtime/kqp_stream_lookup_factory.h>
#include <ydb/core/kqp/runtime/kqp_sys_view_source.h>
#include <ydb/core/kqp/runtime/kqp_vector_actor.h>
#include <ydb/core/kqp/runtime/kqp_vector_search_actor.h>
#include <ydb/core/kqp/runtime/kqp_write_actor.h>
#include <ydb/library/formats/arrow/protos/ssa.pb.h>
#include <ydb/library/yql/dq/actors/input_transforms/dq_input_transform_lookup_factory.h>
#include <ydb/library/yql/dq/comp_nodes/dq_block_hash_join.h>
#include <ydb/library/yql/dq/comp_nodes/dq_hash_combine.h>
#include <ydb/library/yql/dq/comp_nodes/dq_scalar_hash_join.h>
#include <ydb/library/yql/dq/proto/dq_tasks.pb.h>
#include <ydb/library/yql/providers/generic/actors/yql_generic_provider_factories.h>
#include <ydb/library/yql/providers/ydb_external/actors/dq_ydb_external_read_actor.h>
#include <ydb/library/yql/providers/pq/async_io/dq_pq_control_plane_actor.h>
#include <ydb/library/yql/providers/pq/async_io/dq_pq_info_aggregation_actor.h>
#include <ydb/library/yql/providers/pq/async_io/dq_pq_read_actor.h>
#include <ydb/library/yql/providers/pq/async_io/dq_pq_write_actor.h>
#include <ydb/library/yql/providers/solomon/actors/dq_solomon_read_actor.h>
#include <ydb/library/yql/providers/solomon/actors/dq_solomon_write_actor.h>
#include <ydb/library/yql/providers/solomon/events/events.h>

namespace NKikimr {
namespace NMiniKQL {

using TCallableActorBuilderFunc = std::function<
    IComputationNode*(
        TCallable& callable, const TComputationNodeFactoryContext& ctx, TKqpScanComputeContext& computeCtx)>;

TComputationNodeFactory GetKqpActorComputeFactory(TKqpScanComputeContext* computeCtx, const std::optional<NKqp::TKqpFederatedQuerySetup>& federatedQuerySetup) {
    MKQL_ENSURE_S(computeCtx);

    auto computeFactory = NKqp::MakeKqpFederatedQueryComputeFactory(
        GetKqpBaseComputeFactory(computeCtx),
        federatedQuerySetup
    );

    return [computeFactory, computeCtx]
        (TCallable& callable, const TComputationNodeFactoryContext& ctx) -> IComputationNode* {
            if (auto compute = computeFactory(callable, ctx)) {
                return compute;
            }

            auto name = callable.GetType()->GetName();

            if (name == "KqpRemoteEmbedderStage"sv) {
                return WrapKqpRemoteEmbedderStage(callable, ctx, *computeCtx);
            }

            if (name == "KqpWideReadTable"sv) {
                return WrapKqpScanWideReadTable(callable, ctx, *computeCtx);
            }

            if (name == "KqpWideReadTableRanges"sv) {
                return WrapKqpScanWideReadTableRanges(callable, ctx, *computeCtx);
            }

            if (name == "KqpBlockReadTableRanges"sv) {
                return WrapKqpScanBlockReadTableRanges(callable, ctx, *computeCtx);
            }

            // only for _pure_ compute actors!
            if (name == "KqpEnsure"sv) {
                return WrapKqpEnsure(callable, ctx);
            }

            if (name == "KqpIndexLookupJoin"sv) {
                return WrapKqpIndexLookupJoin(callable, ctx);
            }

            if (name == "DqBlockHashJoin"sv) {
                return WrapDqBlockHashJoin(callable, ctx);
            }

            if (name == "DqScalarHashJoin"sv) {
                return WrapDqScalarHashJoin(callable, ctx);
            }

            if (name == "DqHashCombine"sv) {
                return WrapDqHashCombine(callable, ctx);
            }

            if (name == "DqHashAggregate"sv) {
                return WrapDqHashAggregate(callable, ctx);
            }

            if (name == "KqpStreamEnumerate"sv) {
                return WrapKqpStreamEnumerate(callable, ctx);
            }

            return nullptr;
        };
}
} // namespace NMiniKQL

namespace {

class TKqpApplyEffectsConsumer : public NYql::NDq::IDqOutputConsumer {
public:
    TKqpApplyEffectsConsumer(NUdf::IApplyContext* applyCtx)
        : ApplyCtx(applyCtx) {}

    NYql::NDq::EDqFillLevel GetFillLevel() const override {
        return NYql::NDq::NoLimit;
    }

    void Consume(NUdf::TUnboxedValue&& value) final {
        value.Apply(*ApplyCtx);
    }

    void WideConsume(NUdf::TUnboxedValue* values, ui32 count) final {
        Y_UNUSED(values);
        Y_UNUSED(count);
        Y_ABORT("WideConsume not supported yet");
    }

    void Consume(NYql::NDqProto::TCheckpoint&&) final {
        Y_ABORT("Shouldn't be called");
    }

    void Consume(NYql::NDqProto::TWatermark&&) final {
        Y_ABORT("Shouldn't be called");
    }

    void Finish() final {}

    void Flush() final {}

    bool IsFinished() const final {
        return false;
    }

    bool IsEarlyFinished() const final {
        return false;
    }

private:
    NUdf::IApplyContext* ApplyCtx;
};

}

namespace NKqp {



IDqOutputConsumer::TPtr TKqpTaskRunnerExecutionContext::CreateOutputConsumer(const NDqProto::TTaskOutput& outputDesc,
    const NMiniKQL::TType* type, NUdf::IApplyContext* applyCtx, const NMiniKQL::TTypeEnvironment& typeEnv,
    const NKikimr::NMiniKQL::THolderFactory& holderFactory,
    TVector<IDqOutput::TPtr>&& outputs, NUdf::IPgBuilder* pgBuilder,
    NMiniKQL::EValuePackerVersion packerVersion) const
{
    IDqOutputConsumer::TPtr output;
    switch (outputDesc.GetTypeCase()) {
        case NDqProto::TTaskOutput::kRangePartition: {
            YQL_ENSURE(false, "unsupported");
        }

        case NDqProto::TTaskOutput::kEffects: {
            output = MakeIntrusive<TKqpApplyEffectsConsumer>(applyCtx);
            break;
        }

        default: {
            output = DqBuildOutputConsumer(outputDesc, type, typeEnv, holderFactory, std::move(outputs), pgBuilder, {
                .PackerVersion = packerVersion,
                .MinFillPercentage = MinFillPercentage_,
                .FastPathPool = BlockHashShuffleFastPathPool_,
            });
            break;
        }
    }
    ComputeCtx_.RegisterRemoteEmbedderOutput(output.Get());
    return output;
}

NYql::NDq::IDqAsyncIoFactory::TPtr CreateKqpAsyncIoFactory(
    TIntrusivePtr<TKqpCounters> counters,
    std::optional<TKqpFederatedQuerySetup> federatedQuerySetup,
    std::shared_ptr<NYql::NDq::IS3ActorsFactory> s3ActorsFactory,
    TIntrusivePtr<TVectorIndexLevelsCache> vectorIndexLevelsCache
    ) {
    auto factory = MakeIntrusive<NYql::NDq::TDqAsyncIoFactory>();
    RegisterStreamLookupActorFactory(*factory, counters, vectorIndexLevelsCache);
    RegisterKqpReadActor(*factory, counters);
    RegisterKqpWriteActor(*factory, counters);
    RegisterSequencerActorFactory(*factory, counters);
    RegisterKqpVectorResolveActor(*factory, counters);
    RegisterKqpVectorSearchActor(*factory, counters, std::move(vectorIndexLevelsCache));
    RegisterKqpFullTextSource(*factory, counters);
    RegisterKqpSysViewSource(*factory, counters);
    const auto* appData = NKikimr::AppData();
    bool enableStreamingQueriesCounters = appData->FeatureFlags.GetEnableStreamingQueriesCounters();
    NYql::NDq::RegisterDqInputTransformLookupActorFactory(*factory, enableStreamingQueriesCounters ? counters->GetKqpCounters() : nullptr);

    RegisterDqSourceKikimrLookupProviderFactories(*factory);

    if (federatedQuerySetup) {
        auto s3HttpRetryPolicy = NYql::GetFqHTTPRetryPolicy();
        s3ActorsFactory->RegisterS3ReadActorFactory(*factory, federatedQuerySetup->CredentialsFactory, federatedQuerySetup->HttpGateway,
            s3HttpRetryPolicy, federatedQuerySetup->S3ReadActorFactoryConfig, nullptr, federatedQuerySetup->S3GatewayConfig.GetAllowLocalFiles(),
            counters->GetKqpCounters()->GetSubgroup("subsystem", "S3ReadActor"));
        s3ActorsFactory->RegisterS3WriteActorFactory(*factory, federatedQuerySetup->CredentialsFactory, federatedQuerySetup->HttpGateway,
            {
                .Default = s3HttpRetryPolicy,
                .DataUpload = NYql::GetFqHTTPRetryPolicy(NYql::ERewindRetry::Enabled),
            });

        if (federatedQuerySetup->ConnectorClient) {
            RegisterGenericProviderFactories(*factory, federatedQuerySetup->CredentialsFactory, federatedQuerySetup->ConnectorClient);
        }

        // Register the runtime independently of compilation-time availability.
        Y_VALIDATE(federatedQuerySetup->YdbExternalResources, "Missing YdbExternal resources");
        NYql::NDq::RegisterYdbExternalReadActorFactory(
            *factory, [resources = federatedQuerySetup->YdbExternalResources](bool useTls) {
                return *resources->GetDriver(useTls);
            },
            federatedQuerySetup->CredentialsFactory);

        static_assert(
            static_cast<ui32>(NYql::NDq::EEventSpaceSolomonProvider::ES_SOLOMON_PROVIDER) == static_cast<ui32>(NKikimr::TKikimrEvents::ES_SOLOMON_PROVIDER),
            "ES_SOLOMON_PROVIDER is out of sync with ydb/core/base/events.h");
        NYql::NDq::RegisterDQSolomonReadActorFactory(*factory, federatedQuerySetup->CredentialsFactory);
        NYql::NDq::RegisterDQSolomonWriteActorFactory(*factory, federatedQuerySetup->CredentialsFactory, counters->GetKqpCounters()->GetSubgroup("subsystem", "DqSinkTracker"), enableStreamingQueriesCounters);

        const auto& pqGatewayFactory = federatedQuerySetup->PqGatewayFactory;
        Y_VALIDATE(pqGatewayFactory, "Missing PQ gateway factory in federated query setup");
        const NYql::IPqStaticGateway::TPtr pqGateway = pqGatewayFactory->CreatePqGateway();

        const auto& driver = federatedQuerySetup->Driver;
        Y_VALIDATE(driver, "Missing YDB driver in federated query setup");

        NYql::NDq::RegisterDqPqReadActorFactory(
            *factory,
            *driver,
            federatedQuerySetup->CredentialsFactory,
            pqGateway,
            counters->GetKqpCounters()->GetSubgroup("subsystem", "DqSourceTracker"),
            {},
            enableStreamingQueriesCounters,
            appData->FeatureFlags.GetEnableStreamingQueryTopicAutopartitioning());
        NYql::NDq::RegisterYtMessageStreamReadActorFactory(*factory, federatedQuerySetup->CredentialsFactory);
        NYql::NDq::RegisterDqPqWriteActorFactory(
            *factory, *driver, federatedQuerySetup->CredentialsFactory, pqGateway,
            counters->GetKqpCounters()->GetSubgroup("subsystem", "DqSinkTracker"), enableStreamingQueriesCounters,
            [appData] { return appData->FeatureFlags.GetEnableStreamingQueriesPqSinkDeduplication(); });
        NYql::NDq::RegisterDqPqInfoAggregationActorFactory(*factory);
        NYql::NDq::RegisterDqPqControlPlaneActorFactory(*factory, *driver, federatedQuerySetup->CredentialsFactory, pqGateway);
    }

    return factory;
}

void TShardsScanningPolicy::FillRequestScanFeatures(const NKikimrTxDataShard::TKqpTransaction::TScanTaskMeta& meta,
    ui32& maxInFlight, bool& isAggregationRequest) const {
    const bool enableShardsSequentialScan = (meta.HasEnableShardsSequentialScan() ? meta.GetEnableShardsSequentialScan() : true);

    isAggregationRequest = false;
    maxInFlight = 1;

    NKikimrSSA::TProgram program;
    bool hasGroupByWithFields = false;
    bool hasGroupByWithNoFields = false;
    if (meta.HasOlapProgram()) {
        Y_ABORT_UNLESS(program.ParseFromString(meta.GetOlapProgram().GetProgram()));
        for (auto&& command : program.GetCommand()) {
            if (!command.HasGroupBy()) {
                continue;
            }
            if (command.GetGroupBy().GetKeyColumns().size()) {
                hasGroupByWithFields = true;
            } else {
                hasGroupByWithNoFields = true;
            }
        }
    }
    isAggregationRequest = hasGroupByWithFields || hasGroupByWithNoFields;
    if (enableShardsSequentialScan) {
        maxInFlight = 1;
    } else if (hasGroupByWithFields) {
        maxInFlight = AggregationGroupByLimit;
    } else if (hasGroupByWithNoFields) {
        maxInFlight = AggregationNoGroupLimit;
    } else {
        maxInFlight = ScanLimit;
    }
}

TConclusionStatus TCPULimits::DeserializeFromProto(const NKikimrKqp::TEvStartKqpTasksRequest& config) {
    const static auto maxThreadsCount = TActivationContext::ActorSystem()->GetPoolMaxThreadsCount(TActivationContext::AsActorContext().SelfID.PoolID());
    const auto share = config.GetPoolMaxCpuShare();
    if (share <= 0 || 1 < share) {
        return TConclusionStatus::Fail("cpu share have to be in (0, 1] interval");
    }
    CPUGroupThreadsLimit = Max<ui64>(1, maxThreadsCount) * share;
    CPUGroupName = config.GetPoolId();
    return TConclusionStatus::Success();
}

} // namespace NKqp
} // namespace NKikimr

namespace NKikimr::NKqp {

using namespace NYql::NDq;
using namespace NYql::NDqProto;

IActor* CreateKqpScanComputeActor(const TActorId& executerId, ui64 txId,
    TDqTaskSettings&& task, IDqAsyncIoFactory::TPtr asyncIoFactory,
    const NYql::NDq::TComputeRuntimeSettings& settings, const TComputeMemoryLimits& memoryLimits, NWilson::TTraceId traceId,
    NScheduler::TSchedulableOptions schedulableOptions,
    NKikimrConfig::TTableServiceConfig::EBlockTrackingMode mode,
    TIntrusiveConstPtr<NACLib::TUserToken> userToken, const TString& database)
{
    return new NScanPrivate::TKqpScanComputeActor(std::move(schedulableOptions), executerId, txId, std::move(task), std::move(asyncIoFactory),
        settings, memoryLimits, std::move(traceId), mode, std::move(userToken), database);
}

IActor* CreateKqpScanFetcher(const TActorId& executerId, ui32 stageId,
    const NKikimrKqp::TKqpSnapshot& snapshot, std::vector<NActors::TActorId>&& computeActors,
    const NKikimrTxDataShard::TKqpTransaction::TScanTaskMeta& meta, const NYql::NDq::TComputeRuntimeSettings& settings,
    const TString& databasePath, const std::optional<NScheduler::NHdrf::TFullPoolId>& schedulerPool,
    const ui64 txId, TMaybe<ui64> lockTxId, ui32 lockNodeId,
    TMaybe<NKikimrDataEvents::ELockMode> lockMode, const TShardsScanningPolicy& shardsScanningPolicy,
    TIntrusivePtr<TKqpCounters> counters, NWilson::TTraceId traceId, const TCPULimits& cpuLimits,
    bool useBatchPool) {
    return new NScanPrivate::TKqpScanFetcherActor(executerId, stageId, snapshot, settings, std::move(computeActors),
        txId, lockTxId, lockNodeId, lockMode, databasePath, schedulerPool, meta, shardsScanningPolicy, counters,
        std::move(traceId), cpuLimits, useBatchPool);
}

} // namespace NKikimr::NKqp
