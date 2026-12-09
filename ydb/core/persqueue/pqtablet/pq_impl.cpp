
#include "pq_impl.h"
#include "pq_impl_types.h"
#include "fix_transaction_states.h"

#include <ydb/core/persqueue/common/actor.h>
#include <ydb/core/persqueue/pqtablet/common/logging.h>
#include <ydb/core/persqueue/pqtablet/common/event_helpers.h>
#include <ydb/core/persqueue/public/pqdata_transaction_compat.h>
#include <ydb/core/persqueue/pqtablet/cache/read.h>
#include <ydb/core/persqueue/pqtablet/readproxy/readproxy.h>
#include <ydb/core/persqueue/pqtablet/batching/batch_processor.h>
#include <ydb/core/persqueue/public/constants.h>
#include <ydb/core/persqueue/public/utils.h>
#include <ydb/core/persqueue/pqtablet/common/tracing_support.h>
#include <ydb/core/persqueue/pqtablet/partition/partition_factory.h>
#include <ydb/core/protos/config.pb.h>

#include <ydb/core/base/tx_processing.h>
#include <ydb/core/base/feature_flags.h>
#include <ydb/core/persqueue/dread_cache_service/caching_service.h>
#include <ydb/core/persqueue/pqtablet/common/constants.h>
#include <ydb/core/persqueue/pqtablet/partition/sourceid.h>  // FIXME move sourceid
#include <ydb/core/persqueue/pqtablet/quota/quota.h>
#include <ydb/core/persqueue/public/config.h>
#include <ydb/core/persqueue/public/partition_key_range/partition_key_range.h>
#include <ydb/core/persqueue/writer/writer.h>
#include <ydb/core/protos/counters_pq.pb.h>
#include <ydb/core/protos/counters_keyvalue.pb.h>
#include <ydb/core/protos/grpc_pq_old.pb.h>
#include <ydb/core/protos/pqconfig.pb.h>
#include <ydb/core/metering/metering.h>
#include <ydb/core/sys_view/service/sysview_service.h>
#include <ydb/core/jaeger_tracing/sampling_throttling_configurator.h>
#include <ydb/library/persqueue/topic_parser/counters.h>
#include <ydb/library/yverify_stream/yverify_stream.h>
#include <library/cpp/json/json_writer.h>

#include <util/generic/algorithm.h>
#include <util/generic/strbuf.h>

//TODO: move this code to vieiwer
#include <ydb/core/tablet/tablet_counters_aggregator.h>

#include <library/cpp/monlib/service/pages/templates.h>
#include <util/string/escape.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::PQ_TX

#define PQ_LOG_ERROR_AND_DIE(expr) \
    LOG_E(expr); \
    ctx.Send(ctx.SelfID, new TEvents::TEvPoison())

#define PQ_ENSURE(condition, ...) YDB_LOG_ENSURE(condition, \
    {"tabletId", TabletID()},                               \
    {"path", TopicPath},                                    \
    {"topic", TopicName},                                   \
    __VA_ARGS__)

namespace NKikimr::NPQ {

static constexpr TDuration TOTAL_TIMEOUT = TDuration::Seconds(120);
static constexpr ui32 CACHE_SIZE = 100_MB;
static constexpr ui32 MAX_BYTES = 25_MB;
static constexpr ui32 MAX_SOURCE_ID_LENGTH = 2048;
static constexpr ui32 MAX_HEARTBEAT_SIZE = 2_KB;
static constexpr ui32 MAX_SCHEMA_CHANGE_SIZE = 64_KB;
static constexpr ui32 MAX_TXS = 1000;
struct TChangeNotification {
    TChangeNotification(const TActorId& actor, const ui64 txId)
        : Actor(actor)
        , TxId(txId)
    {}

    operator size_t() const {
        return THash<TActorId>()(Actor) + TxId;
    }

    bool operator==(const TChangeNotification& b) {
        return b.Actor == Actor && b.TxId == TxId;
    }

    bool operator < (const TChangeNotification& req) const {
        return (Actor < req.Actor) || (Actor == req.Actor && TxId < req.TxId);
    }

    TActorId Actor;
    ui64 TxId;
};

static bool IsDirectReadCmd(const auto& cmd) {
    return cmd.GetDirectReadId() != 0;
}

namespace {

void KeepKeyRangeMessageGroups(TEvPQ::TMessageGroups& messageGroups, const NKikimrPQ::TPQTabletConfig& tabletConfig, ui32 partitionId) {
    const auto* partition = GetPartitionConfig(tabletConfig, partitionId);
    AFL_ENSURE(partition)("partition_id", partitionId);

    const bool createdByEarlierConfig = partition->GetCreateVersion() && partition->GetCreateVersion() < tabletConfig.GetVersion();
    if (createdByEarlierConfig) {
        messageGroups.clear();
        return;
    }

    const auto keyTypes = MakePartitionKeyTypes(tabletConfig);
    const auto keyRange = TPartitionKeyRange::Parse(partition->GetKeyRange());
    EraseNodesIf(messageGroups, [&](const auto& group) {
        return !Intersects(group.second.KeyRange, keyRange, keyTypes);
    });
}

} // anonymous

TEvPQ::TMessageGroupsPtr CreateExplicitMessageGroups(const NKikimrPQ::TBootstrapConfig& bootstrapCfg, const NKikimrPQ::TPartitions& partitionsData, const NKikimrPQ::TPQTabletConfig& tabletConfig, const TPartitionGraph& graph, ui32 partitionId) {
    TEvPQ::TMessageGroupsPtr explicitMessageGroups = std::make_shared<TEvPQ::TMessageGroups>();

    for (const auto& mg : bootstrapCfg.GetExplicitMessageGroups()) {
        TPartitionKeyRange keyRange;
        if (mg.HasKeyRange()) {
            keyRange = TPartitionKeyRange::Parse(mg.GetKeyRange());
        }

        (*explicitMessageGroups)[mg.GetId()] = {0, std::move(keyRange)};
    }

    if (graph) {
        auto* node = graph.GetPartition(partitionId);
        AFL_ENSURE(node)("partition_id", partitionId)("graph", graph.DebugString());
        for (const auto& p : partitionsData.GetPartition()) {
            if (node->IsParent(p.GetPartitionId())) {
                for (const auto& g : p.GetMessageGroup()) {
                    auto& group = (*explicitMessageGroups)[g.GetId()];
                    group.SeqNo = std::max(group.SeqNo, g.GetSeqNo());
                    if (g.HasKeyRange()) {
                        group.KeyRange = TPartitionKeyRange::Parse(g.GetKeyRange());
                    }
                }
            }
        }
    }

    if (tabletConfig.GetSplitByPartitionKey()) {
        KeepKeyRangeMessageGroups(*explicitMessageGroups, tabletConfig, partitionId);
    }

    return explicitMessageGroups;
}

/******************************************************* AnswerBuilderProxy *********************************************************/
class TResponseBuilder : public TLogPrefix {
public:

    TResponseBuilder(const TActorId& sender, const TString& topicName, const ui32 partition, const ui64 messageNo,
                     const TString& reqId, const TMaybe<ui64> cookie, NMetrics::TResourceMetrics* resourceMetrics,
                     const TActorContext&)
    : TLogPrefix(NKikimrServices::PERSQUEUE)
    , Sender(sender)
    , TopicName(topicName)
    , Partition(partition)
    , MessageNo(messageNo)
    , CounterId(0)
    , Waiting(0)
    , ReqId(reqId)
    , Response(new TEvPersQueue::TEvResponse)
    , Timestamp(TAppData::TimeProvider->Now())
    , WasSplit(false)
    , Cookie(cookie)
    , ResourceMetrics(resourceMetrics)
    {
        if (cookie)
            Response->Record.MutablePartitionResponse()->SetCookie(*cookie);

        LOG_D("Handle TEvRequest topic");

    }

    TStructuredMessage LogPrefix() const override {
        return YDB_LOG_CREATE_MESSAGE(
            {"topicName", TopicName},
            {"partition", Partition},
            {"requestId", ReqId});
    }

    void SetWasSplit()
    {
        WasSplit = true;
    }

    void AddPartialReplyCount(const ui32 partialReplyCount)
    {
        Waiting += partialReplyCount;
    }

    void SetCounterId(const ui32 counterId)
    {
        CounterId = counterId;
    }

    bool HandleProxyResponse(TEvPQ::TEvProxyResponse::TPtr& ev, const TActorContext& ctx)
    {
        AFL_ENSURE(Waiting);
        AFL_ENSURE(Response);
        --Waiting;
        bool skip = false;
        if (WasSplit && ev->Get()->Response->GetPartitionResponse().CmdWriteResultSize() == 1) { //megaqc - remove this
            const auto& x = ev->Get()->Response->GetPartitionResponse().GetCmdWriteResult(0);
            if (x.HasPartNo() && x.GetPartNo() > 0)
                skip = true;
        }
        if (!skip) //megaqc - remove this
            Response->Record.MergeFrom(*ev->Get()->Response);

        if (!Waiting) {
            LOG_D("Answer ok topic",
                {"messageNo", MessageNo},
                {"cookie", (Cookie ? *Cookie : 0)});

            if (ResourceMetrics) {
                ResourceMetrics->Network.Increment(Response->Record.ByteSizeLong());
                ResourceMetrics->TryUpdate(ctx);
            }

            ctx.Send(Sender, Response.Release());
            return true;
        }
        return false;
    }

    bool HandleError(TEvPQ::TEvError *ev, const TActorContext& ctx)
    {
        const auto errorCode = ev->ErrorCode;
        const auto priority = errorCode == NPersQueue::NErrorCode::OVERLOAD ? NActors::NLog::EPriority::PRI_INFO : NActors::NLog::EPriority::PRI_ERROR;
        YDB_LOG_COMP(priority, NKikimrServices::PERSQUEUE, "Answer error topic",
            NPQ_LOG_PREFIX,
            {"messageNo", MessageNo},
            {"error", ev->Error});

        Response->Record.SetStatus(NMsgBusProxy::MSTATUS_ERROR);
        Response->Record.SetErrorCode(ev->ErrorCode);
        Response->Record.SetErrorReason(ev->Error);
        if (ev->CloseSession) {
            Response->Record.MutablePartitionResponse()->SetCloseSession(true);
        }
        ctx.Send(Sender, Response.Release());
        return true;
    }

    const TActorId Sender;
    const TString TopicName;
    const ui32 Partition;
    const ui64 MessageNo;
    ui32 CounterId;
    ui32 Waiting;
    const TString ReqId;
    THolder<TEvPersQueue::TEvResponse> Response;
    TInstant Timestamp;
    bool WasSplit;
    TMaybe<ui64> Cookie;
    NMetrics::TResourceMetrics* ResourceMetrics;
};


TAutoPtr<TResponseBuilder> CreateResponseProxy(const TActorId& sender, const TString& topicName,
                                                    const ui32 partition, const ui64 messageNo, const TString& reqId, const TMaybe<ui64> cookie,
                                                    NMetrics::TResourceMetrics *resourceMetrics, const TActorContext& ctx)
{
    return new TResponseBuilder(sender, topicName, partition, messageNo, reqId, cookie, resourceMetrics, ctx);
}


/******************************************************* OffsetsBuilderProxy *********************************************************/

template <typename T, typename T2, typename T3>
class TBuilderProxy : public TBaseTabletActor<TBuilderProxy<T,T2,T3>> {
    typedef TBuilderProxy<T,T2,T3> TThis;

    friend class TActorBootstrapped<TThis>;
    typedef T TEvent;
    typedef typename TEvent::TPtr TTPtr;

    using TBase = TBaseTabletActor<TThis>;
public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::PERSQUEUE_ANS_ACTOR;
    }

    TBuilderProxy(const ui64 tabletId, const TActorId& tabletActorId, const TActorId& sender, const ui32 count, const ui64 cookie)
    : TBaseTabletActor<TBuilderProxy<T,T2,T3>>(tabletId, tabletActorId, NKikimrServices::PERSQUEUE)
    , Sender(sender)
    , Waiting(count)
    , Result()
    , Cookie(cookie)
    {}

    void Bootstrap(const TActorContext& ctx)
    {
        TThis::Become(&TThis::StateFunc);
        if (!Waiting) {
            AnswerAndDie(ctx);
            return;
        }
        ctx.Schedule(TOTAL_TIMEOUT, new TEvents::TEvWakeup());
    }

    const TStructuredMessage& GetLogPrefix() const {
        static const TStructuredMessage LogPrefix;
        return LogPrefix;
    }

private:

    void AnswerAndDie(const TActorContext& ctx)
    {
        std::sort(Result.begin(), Result.end(), [](const typename T2::TPartResult& a, const typename T2::TPartResult& b){
                                                    return a.GetPartition() < b.GetPartition();
                                                });
        THolder<T3> res = MakeHolder<T3>();
        auto& resp = res->Record;
        resp.SetTabletId(TBase::TabletId);
        for (const auto& p : Result) {
            resp.AddPartResult()->CopyFrom(p);
        }
        ctx.Send(Sender, res.Release(), 0, Cookie);
        TThis::Die(ctx);
    }

    void Handle(TTPtr& ev, const TActorContext& ctx)
    {
        Result.push_back(ev->Get()->PartResult);
        if (--Waiting == 0) {
            AnswerAndDie(ctx);
        }
    }

    void Wakeup(const TActorContext& ctx) {
        AnswerAndDie(ctx);
    }

    STFUNC(StateFunc) {
        switch (ev->GetTypeRewrite()) {
            HFunc(TEvent, Handle);
            CFunc(TEvents::TSystem::Wakeup, Wakeup);
        default:
            break;
        };
    }

    TActorId Sender;
    ui32 Waiting;
    TVector<typename T2::TPartResult> Result;
    ui64 Cookie;
};


TActorId CreateOffsetsProxyActor(const ui64 tabletId, const TActorId& tabletActorId, const TActorId& sender, const ui32 count, const TActorContext& ctx)
{
    return ctx.Register(new TBuilderProxy<TEvPQ::TEvPartitionOffsetsResponse,
                                          NKikimrPQ::TOffsetsResponse,
                                          TEvPersQueue::TEvOffsetsResponse>(tabletId, tabletActorId, sender, count, 0));
}

/******************************************************* StatusProxy *********************************************************/


TActorId CreateStatusProxyActor(const ui64 tabletId, const TActorId& tabletActorId, const TActorId& sender, const ui32 count, const ui64 cookie, const TActorContext& ctx)
{
    return ctx.Register(new TBuilderProxy<TEvPQ::TEvPartitionStatusResponse,
                                          NKikimrPQ::TStatusResponse,
                                          TEvPersQueue::TEvStatusResponse>(tabletId, tabletActorId, sender, count, cookie));
}

/******************************************************* TPersQueue *********************************************************/

struct TPersQueue::TReplyToActor {
    using TEventBasePtr = std::unique_ptr<IEventBase>;

    TReplyToActor(const TActorId& actorId, TEventBasePtr event) :
        ActorId(actorId),
        Event(std::move(event))
    {
    }

    TActorId ActorId;
    TEventBasePtr Event;
};

bool TPersQueue::IsTopicMutateDisabled(const TActorContext& ctx) const {
    return AppData(ctx)->FeatureFlags.GetEnableSourceTopicMutateRestricted();
}

bool TPersQueue::IsConsumerOffsetCommitDisabled(const TString& consumerName, const TActorContext& ctx) const {
    if (!ReplicationEnabled(Config) || AppData(ctx)->FeatureFlags.GetEnableDstTopicReplicationDisabled()) {
        return false;
    }
    const auto* consumer = GetConsumer(Config, consumerName);
    return !consumer || consumer->GetReplicateOffsets();
}

void TPersQueue::ReplyError(const TActorContext& ctx, const ui64 responseCookie, NPersQueue::NErrorCode::EErrorCode errorCode, const TString& error, bool closeSession)
{
    ReplyPersQueueError(
        ctx.SelfID, ctx, TabletID(), TopicName, Nothing(), *Counters, NKikimrServices::PERSQUEUE,
        responseCookie, errorCode, error, /*logDebug=*/false, /*isInternal=*/false, closeSession
    );
}

void TPersQueue::ApplyNewConfig(const NKikimrPQ::TPQTabletConfig& newConfig,
                                const TActorContext& ctx)
{
    const bool metricsWereDisabled = Config.HasMetricsLevel() && Config.GetMetricsLevel() == METRICS_LEVEL_DISABLED;
    const bool metricsAreDisabled = newConfig.HasMetricsLevel() && newConfig.GetMetricsLevel() == METRICS_LEVEL_DISABLED;
    Config = newConfig;
    DatabaseReadOnlyResolvedOwner = 0;

    if (!metricsWereDisabled && metricsAreDisabled) {
        BytesWrittenFromDC.clear();
        ctx.Send(MakeTabletCountersAggregatorID(ctx.SelfID.NodeId()),
            new TEvTabletCounters::TEvTabletLabeledCountersForgetTablet(TabletID(), TTabletTypes::PersQueue));
    }

    LOG_D("Apply new config",
        {"config", Config.ShortDebugString()});

    ui32 cacheSize = CACHE_SIZE;
    if (Config.HasCacheSize()) {
        cacheSize = Config.GetCacheSize();
    }

    if (!TopicConverter) { // it's the first time
        TopicName = Config.GetTopicName();
        TopicPath = Config.GetTopicPath();

        CreateTopicConverter(Config,
                             TopicConverterFactory,
                             TopicConverter,
                             ctx);

        PQ_ENSURE(TopicName.size(),
            {"description", "Need topic name here"});
        ctx.Send(CacheActor, new TEvPQ::TEvChangeCacheConfig(TopicName, cacheSize));
    } else {
        //AFL_ENSURE(TopicName == Config.GetTopicName())("reason", "Changing topic name is not supported");
        TopicPath = Config.GetTopicPath();
        ctx.Send(CacheActor, new TEvPQ::TEvChangeCacheConfig(cacheSize));
    }

    InitializeMeteringSink(ctx);
}

void TPersQueue::HandleConfigReadResponse(NKikimrClient::TResponse&& resp, const TActorContext& ctx)
{
    bool ok =
        (resp.GetStatus() == NMsgBusProxy::MSTATUS_OK) &&
        (resp.ReadResultSize() == 4) &&
        (resp.HasSetExecutorFastLogPolicyResult()) &&
        (resp.GetSetExecutorFastLogPolicyResult().GetStatus() == NKikimrProto::OK);
    if (!ok) {
        PQ_LOG_ERROR_AND_DIE("Config read error: " << resp.ShortDebugString());
        return;
    }

    ConfigReadResponse = std::move(resp);

    BeginInitTransactions();
    SendTransactionsReadRequest(GetTxKey(Min<ui64>()), true, ctx);
}

void TPersQueue::SendTransactionsReadRequest(const TString& fromKey, bool includeFrom,
                                             const TActorContext& ctx)
{
    THolder<TEvKeyValue::TEvRequest> request(new TEvKeyValue::TEvRequest);
    request->Record.SetCookie(READ_TXS_COOKIE);

    AddCmdReadTransactionRange(*request, fromKey, includeFrom);

    request->Record.MutableCmdSetExecutorFastLogPolicy()
                ->SetIsAllowed(AppData(ctx)->PQConfig.GetTactic() == NKikimrClient::TKeyValueRequest::MIN_LATENCY);
    ctx.Send(ctx.SelfID, request.Release());
}

TString GetLastKey(const NKikimrClient::TKeyValueResponse::TReadRangeResult& result)
{
    if (!result.PairSize()) {
        return {};
    }

    return result.GetPair(result.PairSize() - 1).GetKey();
}

void TPersQueue::HandleTransactionsReadResponse(NKikimrClient::TResponse&& resp, const TActorContext& ctx)
{
    bool ok =
        (resp.GetStatus() == NMsgBusProxy::MSTATUS_OK) &&
        (resp.ReadRangeResultSize() == 1) &&
        (resp.HasSetExecutorFastLogPolicyResult()) &&
        (resp.GetSetExecutorFastLogPolicyResult().GetStatus() == NKikimrProto::OK);
    if (!ok) {
        PQ_LOG_ERROR_AND_DIE("Transactions read error: " << resp.ShortDebugString());
        return;
    }

    const auto& result = resp.GetReadRangeResult(0);
    auto status = result.GetStatus();
    if (status != NKikimrProto::OVERRUN &&
        status != NKikimrProto::OK &&
        status != NKikimrProto::NODATA) {
        ok = false;
    }
    if (!ok) {
        PQ_LOG_ERROR_AND_DIE("Transactions read error: " << resp.ShortDebugString());
        return;
    }

    TransactionsReadResults.emplace_back(std::move(result));

    if (status == NKikimrProto::OVERRUN) {
        SendTransactionsReadRequest(GetLastKey(result), false, ctx);
        return;
    }

    if (!ReadDatabaseReadOnly(ConfigReadResponse.GetReadResult(3), ctx)) {
        return;
    }
    ReadTxInfo(ConfigReadResponse.GetReadResult(2), ctx);
    ReadConfig(ConfigReadResponse.GetReadResult(0), TransactionsReadResults, ctx);
    ReadTxWrites(ConfigReadResponse.GetReadResult(2), ctx);
    ReadState(ConfigReadResponse.GetReadResult(1), ctx);
}

void TPersQueue::ReadTxInfo(const NKikimrClient::TKeyValueResponse::TReadResult& read,
                            const TActorContext& ctx)
{
    PQ_ENSURE(read.HasStatus());
    if (read.GetStatus() != NKikimrProto::OK && read.GetStatus() != NKikimrProto::NODATA) {
        LOG_E("Tx info read error");
        ctx.Send(ctx.SelfID, new TEvents::TEvPoisonPill());
        return;
    }

    switch (read.GetStatus()) {
    case NKikimrProto::OK: {
        LOG_I("Has a tx info");

        NKikimrPQ::TTabletTxInfo info;
        PQ_ENSURE(info.ParseFromString(read.GetValue()));

        InitPlanStep(info);

        break;
    }
    case NKikimrProto::NODATA: {
        LOG_I("Doesn't have tx info");

        InitPlanStep();

        break;
    }
    default:
        PQ_LOG_ERROR_AND_DIE("Unexpected tx info read status: " << read.GetStatus());
        return;
    }

    LOG_I("PlanStep PlanTxId ExecStep ExecTxId",
        {"planStep", PlanStep},
        {"planTxId", PlanTxId},
        {"execStep", ExecStep},
        {"execTxId", ExecTxId});
}

void TPersQueue::InitPlanStep(const NKikimrPQ::TTabletTxInfo& info)
{
    PlanStep = info.GetPlanStep();
    PlanTxId = info.GetPlanTxId();

    ExecStep = info.GetExecStep();
    ExecTxId = info.GetExecTxId();
}

void TPersQueue::ReadTxWrites(const NKikimrClient::TKeyValueResponse::TReadResult& read,
                              const TActorContext& ctx)
{
    PQ_ENSURE(read.HasStatus());
    if (read.GetStatus() != NKikimrProto::OK && read.GetStatus() != NKikimrProto::NODATA) {
        LOG_E("Tx writes read error");
        ctx.Send(ctx.SelfID, new TEvents::TEvPoisonPill());
        return;
    }

    switch (read.GetStatus()) {
    case NKikimrProto::OK: {
        LOG_I("Has a tx writes info");

        NKikimrPQ::TTabletTxInfo info;
        if (!info.ParseFromString(read.GetValue())) {
            PQ_LOG_ERROR_AND_DIE("tx writes read error");
            return;
        }

        InitTxWrites(info, ctx);

        break;
    }
    case NKikimrProto::NODATA: {
        LOG_I("Doesn't have tx writes info");

        InitTxWrites({}, ctx);

        break;
    }
    default:
        PQ_LOG_ERROR_AND_DIE("Unexpected tx writes info read status: " << read.GetStatus());
        return;
    }
}

void TPersQueue::CreateOriginalPartition(const NKikimrPQ::TPQTabletConfig& config,
                                         NPersQueue::TTopicConverterPtr topicConverter,
                                         const TPartitionId& partitionId,
                                         bool newPartition,
                                         const TActorContext& ctx)
{
    TActorId actorId = ctx.RegisterWithSameMailbox(CreatePartitionActor(partitionId,
                                                         topicConverter,
                                                         config,
                                                         newPartition,
                                                         ctx));
    Partitions.emplace(std::piecewise_construct,
                       std::forward_as_tuple(partitionId),
                       std::forward_as_tuple(actorId));
    ++OriginalPartitionsCount;
    NotifyPartitionDatabaseReadOnly(partitionId, ctx);
}

void TPersQueue::PopTxFromQueue()
{
    PQ_ENSURE(!TxQueue.empty());

    const auto top = TxQueue.front();
    TxQueue.pop_front();
    SetTxCompleteLagCounter();

    // граница только растёт: после рестарта в TxQueue может оказаться транзакция, которая уже была
    // выполнена и учтена в границе
    if (std::make_pair(ExecStep, ExecTxId) < top) {
        std::tie(ExecStep, ExecTxId) = top;
        PlanStepChanged = true;

        LOG_I("New ExecStep ExecTxId",
            {"execStep", ExecStep},
            {"execTxId", ExecTxId});
    }
}

void TPersQueue::MoveTopTxToCalculating(TDistributedTransaction& tx,
                                        const TActorContext& ctx)
{
    PQ_ENSURE(!TxQueue.empty());

    switch (tx.Kind) {
    case NKikimrPQ::TTransaction::KIND_DATABASE_READ_ONLY:
        tx.SelfDecision = NKikimrTx::TReadSetData::DECISION_COMMIT;
        tx.PartitionRepliesCount = tx.PartitionRepliesExpected = 0;
        break;
    case NKikimrPQ::TTransaction::KIND_DATA:
        SendEvTxCalcPredicateToPartitions(ctx, tx);
        break;
    case NKikimrPQ::TTransaction::KIND_CONFIG: {
        NPersQueue::TConverterFactoryPtr converterFactory;
        CreateTopicConverter(tx.TabletConfig,
                             converterFactory,
                             tx.TopicConverter,
                             ctx);
        CreateNewPartitions(tx.TabletConfig,
                            tx.TopicConverter,
                            ctx);
        SendEvProposePartitionConfig(ctx, tx);
        break;
    }
    case NKikimrPQ::TTransaction::KIND_UNKNOWN:
        PQ_ENSURE(false);
    }

    TryChangeTxState(tx, NKikimrPQ::TTransaction::CALCULATING);
}

void TPersQueue::AddSupportivePartition(const TPartitionId& partitionId)
{
    Partitions.emplace(partitionId, TPartitionInfo(TActorId()));
    DatabaseReadOnlyPendingPartitionCreations.insert(partitionId);
    NewSupportivePartitions.insert(partitionId);
}

NKikimrPQ::TPQTabletConfig TPersQueue::MakeSupportivePartitionConfig() const
{
    NKikimrPQ::TPQTabletConfig partitionConfig = Config;
    partitionConfig.MutableConsumers()->Clear();
    return partitionConfig;
}

void TPersQueue::CreateSupportivePartitionActor(const TPartitionId& partitionId,
                                                const TActorContext& ctx)
{
    PQ_ENSURE(Partitions.contains(partitionId));

    TPartitionInfo& partition = Partitions.at(partitionId);
    partition.Actor = ctx.RegisterWithSameMailbox(CreatePartitionActor(partitionId,
                                                        TopicConverter,
                                                        MakeSupportivePartitionConfig(),
                                                        false,
                                                        ctx));
    NotifyPartitionDatabaseReadOnly(partitionId, ctx);
}

void TPersQueue::InitTxWrites(const NKikimrPQ::TTabletTxInfo& info,
                              const TActorContext& ctx)
{
    if (info.HasNextSupportivePartitionId()) {
        NextSupportivePartitionId = info.GetNextSupportivePartitionId();
    } else {
        NextSupportivePartitionId = 100'000;
    }

    for (size_t i = 0; i != info.TxWritesSize(); ++i) {
        auto& txWrite = info.GetTxWrites(i);
        const TWriteId writeId = GetWriteId(txWrite);

        TTxWriteInfo& writeInfo = TxWrites[writeId];
        if (txWrite.HasOriginalPartitionId()) {
            ui32 partitionId = txWrite.GetOriginalPartitionId();
            TPartitionId shadowPartitionId(partitionId, writeId, txWrite.GetInternalPartitionId());

            writeInfo.Partitions.emplace(partitionId, shadowPartitionId);

            AddSupportivePartition(shadowPartitionId);
            CreateSupportivePartitionActor(shadowPartitionId, ctx);

            NextSupportivePartitionId = Max(NextSupportivePartitionId, shadowPartitionId.InternalPartitionId + 1);
        }

        if (writeId.IsTopicApiTransaction()) {
            SubscribeWriteId(writeId, ctx);
        }

        // this branch will be executed only if EnableKafkaTransactions feature flag is enabled, cause
        // sending transactional requests through Kafka API is restricted by feature flag here: ydb/core/kafka_proxy/kafka_connection.cpp
        if (writeId.IsKafkaApiTransaction() && txWrite.HasCreatedAt()) {
            writeInfo.KafkaTransaction = true;
            writeInfo.CreatedAt = TInstant::MilliSeconds(txWrite.GetCreatedAt());
        }
    }

    NewSupportivePartitions.clear();
}

void TPersQueue::ReadConfig(const NKikimrClient::TKeyValueResponse::TReadResult& read,
                            const TVector<NKikimrClient::TKeyValueResponse::TReadRangeResult>& readRanges,
                            const TActorContext& ctx)
{
    PQ_ENSURE(read.HasStatus());
    if (read.GetStatus() != NKikimrProto::OK && read.GetStatus() != NKikimrProto::NODATA) {
        LOG_E("Config read error",
            {"status", read.GetStatus()});
        ctx.Send(ctx.SelfID, new TEvents::TEvPoisonPill());
        return;
    }

    PQ_ENSURE(!ConfigInited);

    if (read.GetStatus() == NKikimrProto::OK) {
        bool res = Config.ParseFromString(read.GetValue());
        PQ_ENSURE(res);

        Migrate(Config);

        TopicName = Config.GetTopicName();
        TopicPath = Config.GetTopicPath();

        CreateTopicConverter(Config,
                             TopicConverterFactory,
                             TopicConverter,
                             ctx);

        ui32 cacheSize = CACHE_SIZE;
        if (Config.HasCacheSize())
            cacheSize = Config.GetCacheSize();

        PQ_ENSURE(TopicName.size(),
            {"description", "Need topic name here"});
        ctx.Send(CacheActor, new TEvPQ::TEvChangeCacheConfig(TopicName, cacheSize));
    } else if (read.GetStatus() == NKikimrProto::NODATA) {
        LOG_D("No config, start with empty partitions and default config");
    } else {
        PQ_LOG_ERROR_AND_DIE("Unexpected config read status: " << read.GetStatus());
        return;
    }

    TxWrites.clear();

    const auto txs = CollectTransactions(readRanges, DatabaseReadOnly);
    for (const auto& [txId, tx] : txs) {
        if (tx.HasStep()) {
            if (tx.GetStep() > PlanStep) {
                PlanStep = tx.GetStep();
                PlanTxId = tx.GetTxId();
                LOG_D("PlanStep PlanTxId",
                    {"planStep", PlanStep},
                    {"planTxId", PlanTxId});
            } else if (tx.GetStep() == PlanStep) {
                if (tx.GetTxId() > PlanTxId) {
                    PlanTxId = tx.GetTxId();
                    LOG_D("PlanStep PlanTxId",
                        {"planStep", PlanStep},
                        {"planTxId", PlanTxId});
                }
            }
        }

        LOG_I("Restore Tx",
            {"txId", tx.GetTxId()},
            {"step", tx.GetStep()},
            {"state", NKikimrPQ::TTransaction_EState_Name(tx.GetState())},
            {"predicate", tx.GetPredicate()},
            {"predicateMarker", (tx.HasPredicate() ? "+" : "-")},
            {"writeId", tx.GetWriteId().ShortDebugString()});

        Txs.emplace(tx.GetTxId(), tx);

        if (tx.HasWriteId()) {
            LOG_I("Link TxId with WriteId",
                {"txId", tx.GetTxId()},
                {"writeId", GetWriteId(tx)});
            TxWrites[GetWriteId(tx)].TxId = tx.GetTxId();
        }
    }

    for (const auto& [txId, tx] : Txs) {
        LOG_D("Dump logPrefix, txId, step, state, decision",
            {"txId", txId},
            {"step", tx.Step},
            {"state", NKikimrPQ::TTransaction_EState_Name(tx.State)},
            {"decision", NKikimrTx::TReadSetData_EDecision_Name(tx.ParticipantsDecision)});

        if (tx.Step != Max<ui64>()) {
            PlannedTxs.emplace_back(tx.Step, txId);
        }
    }

    // у таблетки 5 партиций. все участвуют в транзакции
    // в очереди 2 транзакции
    // первая транзакция выполнялась на stable-25-4 и только 4 партиции успели выполнить коммит
    // таблетка переехала на stable-26-1, для второй транзакции дошли все предикаты и уже обе транзакции пошли выполняться в партициях
    // оставшаяся партиция из первой транзакции и 5 партиций из второй транзакции записали субтранзакции
    // таблетка снова перезапустилась и пытается восстановить транзакций
    // у первой транзакции в очереди состояние PLANNED, а у второй - EXECUTED
    // надо подправить состояние транзакций. можно продвинуть вперёд PLANNED -> EXECUTED, а можно наоборот
    std::sort(PlannedTxs.begin(), PlannedTxs.end());
    for (size_t i = 1; i < PlannedTxs.size(); ++i) {
        auto& prevTx = Txs.at(PlannedTxs[i - 1].second);
        auto& currentTx = Txs.at(PlannedTxs[i].second);

        if (prevTx.State < currentTx.State) {
            currentTx.State = prevTx.State;
        }
    }

    EndInitTransactions();
    EndReadConfig(ctx);

    SetTxCounters();
}

void TPersQueue::EndReadConfig(const TActorContext& ctx)
{
    for (const auto& partition : Config.GetPartitions()) { // no partitions will be created with empty config
        const TPartitionId partitionId(partition.GetPartitionId());
        CreateOriginalPartition(Config,
                                TopicConverter,
                                partitionId,
                                false,
                                ctx);
    }

    ConfigInited = true;
    NotifyPartitionsDatabaseReadOnly(ctx);

    InitializeMeteringSink(ctx);

    for (auto& req : HasDataRequests) {
        const TPartitionId partitionId(req->Record.GetPartition());
        auto it = Partitions.find(partitionId);
        if (it != Partitions.end()) {
            if (ctx.Now().MilliSeconds() < req->Record.GetDeadline()) { //otherwise there is no need to send event - proxy will generate event itself
                ctx.Send(it->second.Actor, req.Release());
            }
        }
    }
    HasDataRequests.clear();

    if (Partitions.empty()) {
        OnInitComplete(ctx);
    }

    ProcessMLPQueue();
}

void TPersQueue::ReadState(const NKikimrClient::TKeyValueResponse::TReadResult& read, const TActorContext& ctx)
{
    Y_UNUSED(ctx);

    if (read.GetStatus() == NKikimrProto::OK) {
        NKikimrPQ::TTabletState stateProto;
        bool ok = stateProto.ParseFromString(read.GetValue());
        PQ_ENSURE(ok);
        PQ_ENSURE(stateProto.HasState());
        TabletState = stateProto.GetState();
    } else if (read.GetStatus() == NKikimrProto::NODATA) {
        TabletState = NKikimrPQ::ENormal;
    } else {
        PQ_LOG_ERROR_AND_DIE("Unexpected state read status: " << read.GetStatus());
        return;
    }
}

void TPersQueue::InitializeMeteringSink(const TActorContext& ctx) {
    TStringBuf stream;
    const auto streamName =
        TStringBuf(Config.GetTopicPath()).AfterPrefix(Config.GetYdbDatabasePath() + "/", stream)
        ? stream.data() : Config.GetTopicPath();
    const auto streamPath = Config.GetTopicPath();

    auto& pqConfig = AppData(ctx)->PQConfig;
    if (!pqConfig.GetBillingMeteringConfig().GetEnabled()) {
        LOG_N("Disable metering is not enabled in BillingMeteringConfig",
            {"reason", "billing"});
        return;
    }

    TSet<EMeteringJson> whichToFlush{EMeteringJson::PutEventsV1,
                                     EMeteringJson::ResourcesReservedV1,
                                     EMeteringJson::UsedStorageV1};
    ui64 storageLimitBytes{Config.GetPartitionConfig().GetWriteSpeedInBytesPerSecond() *
        Config.GetPartitionConfig().GetLifetimeSeconds()};

    if (Config.GetPartitionConfig().HasStorageLimitBytes()) {
        storageLimitBytes = Config.GetPartitionConfig().GetStorageLimitBytes();
        whichToFlush = TSet<EMeteringJson>{EMeteringJson::PutEventsV1,
                                           EMeteringJson::ThroughputV1,
                                           EMeteringJson::StorageV1,
                                           EMeteringJson::UsedStorageV1};
    }

    switch (Config.GetMeteringMode()) {
    case NKikimrPQ::TPQTabletConfig::METERING_MODE_REQUEST_UNITS:
        LOG_N("Metering mode METERING_MODE_REQUEST_UNITS");
        whichToFlush = TSet<EMeteringJson>{EMeteringJson::UsedStorageV1};
        break;

    default:
        break;
    }

    auto countReadRulesWithPricing = [&](const TActorContext& ctx, const auto& config) {
        auto& defaultClientServiceType = AppData(ctx)->PQConfig.GetDefaultClientServiceType().GetName();

        ui32 result = 0;
        for (auto& consumer : config.GetConsumers()) {
            TString serviceType = consumer.GetServiceType();
            if (serviceType.empty() || serviceType == defaultClientServiceType)
                ++result;
        }
        return result;
    };

    MeteringSink.Create(ctx.Now(), {
            .FlushInterval  = TDuration::Seconds(pqConfig.GetBillingMeteringConfig().GetFlushIntervalSec()),
            .TabletId       = ToString(TabletID()),
            .YcCloudId      = Config.GetYcCloudId(),
            .YcFolderId     = Config.GetYcFolderId(),
            .YdbDatabaseId  = Config.GetYdbDatabaseId(),
            .StreamName     = streamName,
            .ResourceId     = streamPath,
            .PartitionsSize = CountActivePartitions(Config.GetPartitions()),
            .WriteQuota     = Config.GetPartitionConfig().GetWriteSpeedInBytesPerSecond(),
            .ReservedSpace  = storageLimitBytes,
            .ConsumersCount = countReadRulesWithPricing(ctx, Config),
        }, whichToFlush, std::bind(NMetering::SendMeteringJson, ctx, std::placeholders::_1));
}

void TPersQueue::ReturnTabletState(const TActorContext& ctx, const TChangeNotification& req, NKikimrProto::EReplyStatus status)
{
    THolder<TEvPersQueue::TEvDropTabletReply> event = MakeHolder<TEvPersQueue::TEvDropTabletReply>();
    event->Record.SetStatus(status);
    event->Record.SetTabletId(TabletID());
    event->Record.SetTxId(req.TxId);
    event->Record.SetActualState(TabletState);

    ctx.Send(req.Actor, event.Release());
}

void TPersQueue::TryReturnTabletStateAll(const TActorContext& ctx, NKikimrProto::EReplyStatus status)
{
    if (ReadyForDroppedReply()) {
        for (const auto& req : TabletStateRequests) {
            ReturnTabletState(ctx, req, status);
        }
        TabletStateRequests.clear();
    }
}

void TPersQueue::BeginWriteTabletState(const TActorContext& ctx, NKikimrPQ::ETabletState state)
{
    NKikimrPQ::TTabletState stateProto;
    stateProto.SetState(state);
    TString strState;
    bool ok = stateProto.SerializeToString(&strState);
    PQ_ENSURE(ok);

    TAutoPtr<TEvKeyValue::TEvRequest> kvRequest(new TEvKeyValue::TEvRequest);
    kvRequest->Record.SetCookie(WRITE_STATE_COOKIE);

    auto kvCmd = kvRequest->Record.AddCmdWrite();
    kvCmd->SetKey(KeyState());
    kvCmd->SetValue(strState);
    kvCmd->SetTactic(AppData(ctx)->PQConfig.GetTactic());
    kvCmd->SetStorageChannel(NKikimrClient::TKeyValueRequest::INLINE);

    ctx.Send(ctx.SelfID, kvRequest.Release());
}

void TPersQueue::EndWriteTabletState(const NKikimrClient::TResponse& resp, const TActorContext& ctx)
{
    bool ok = (resp.GetStatus() == NMsgBusProxy::MSTATUS_OK) &&
            (resp.WriteResultSize() == 1) &&
            (resp.GetWriteResult(0).GetStatus() == NKikimrProto::OK);
    if (!ok) {
        LOG_E("SelfId State write",
            {"error", resp.DebugString()});

        ctx.Send(ctx.SelfID, new TEvents::TEvPoisonPill());
        return;
    }

    TabletState = NKikimrPQ::EDropped;

    TryReturnTabletStateAll(ctx);
}

void TPersQueue::Handle(TEvKeyValue::TEvResponse::TPtr& ev, const TActorContext& ctx)
{
    auto& resp = ev->Get()->Record;

    switch (resp.GetCookie()) {
    case READ_CONFIG_COOKIE:
        // read is only for config - is signal to create interal actors
        HandleConfigReadResponse(std::move(resp), ctx);
        break;
    case READ_TXS_COOKIE:
        HandleTransactionsReadResponse(std::move(resp), ctx);
        break;
    case WRITE_DATABASE_READ_ONLY_COOKIE:
        EndWriteDatabaseReadOnly(resp, ctx);
        break;
    case WRITE_STATE_COOKIE:
        EndWriteTabletState(resp, ctx);
        break;
    case WRITE_TX_COOKIE:
        LOG_D("Handle TEvKeyValue::TEvResponse (WRITE_TX_COOKIE)");
        EndWriteTxs(resp, ctx);
        break;
    default:
        LOG_E("Unexpected KV",
            {"response", ev->Get()->ToString()});
        ctx.Send(ctx.SelfID, new TEvents::TEvPoisonPill());
    }
}

void TPersQueue::SetCacheCounters(TEvPQ::TEvTabletCacheCounters::TCacheCounters& cacheCounters)
{
    Counters->Simple()[COUNTER_PQ_TABLET_CACHE_SIZE] = cacheCounters.CacheSizeBytes;
    Counters->Simple()[COUNTER_PQ_TABLET_CACHE_COUNT] = cacheCounters.CacheSizeBlobs;
    Counters->Simple()[COUNTER_PQ_TABLET_CACHED_ON_READ] = cacheCounters.CachedOnRead;
    Counters->Simple()[COUNTER_PQ_TABLET_CACHED_ON_WRATE] = cacheCounters.CachedOnWrite;
    Counters->Simple()[COUNTER_PQ_TABLET_OPENED_PIPES] = PipesInfo.size();
}

void TPersQueue::Handle(TEvPQ::TEvMetering::TPtr& ev, const TActorContext&)
{
    MeteringSink.IncreaseQuantity(ev->Get()->Type, ev->Get()->Quantity);
}

TPartitionInfo& TPersQueue::GetPartitionInfo(const TPartitionId& partitionId)
{
    auto it = Partitions.find(partitionId);
    PQ_ENSURE(it != Partitions.end());
    return it->second;
}

void TPersQueue::Handle(TEvPQ::TEvPartitionCounters::TPtr& ev, const TActorContext& ctx)
{
    LOG_T("Handle TEvPQ::TEvPartitionCounters PartitionId",
        {"partition", ev->Get()->Partition});

    auto& partitionId = ev->Get()->Partition;
    auto& partition = GetPartitionInfo(partitionId);

    auto& counters = ev->Get()->Counters;
    ui64 cpuUsage = counters.Cumulative()[COUNTER_PQ_TABLET_CPU_USAGE].Get();
    ui64 networkBytesUsage = counters.Cumulative()[COUNTER_PQ_TABLET_NETWORK_BYTES_USAGE].Get();
    if (ResourceMetrics) {
        if (cpuUsage > 0) {
            ResourceMetrics->CPU.Increment(cpuUsage);
        }
        if (networkBytesUsage > 0) {
            ResourceMetrics->Network.Increment(networkBytesUsage);
        }
        if (cpuUsage > 0 || networkBytesUsage > 0) {
            ResourceMetrics->TryUpdate(ctx);
        }
    }
    Counters->Percentile().Populate(counters.Percentile());
    Counters->Cumulative().Populate(counters.Cumulative());

    auto newReservedBytes = counters.Simple()[COUNTER_PQ_TABLET_RESERVED_BYTES_SIZE].Get();
    auto combinedReservedBytes = ReservedBytes + newReservedBytes;
    ReservedBytes = combinedReservedBytes > partition.ReservedBytes ? combinedReservedBytes - partition.ReservedBytes : 0;
    partition.ReservedBytes = newReservedBytes;

    // restore cache's simple counters cleaned by partition's counters
    SetCacheCounters(CacheCounters);
    Counters->Simple()[COUNTER_PQ_TABLET_RESERVED_BYTES_SIZE].Set(ReservedBytes);

    // Features of the implementation of SimpleCounters. It is necessary to restore the value of
    // indicators for transactions.
    SetTxCounters();
}

void TPersQueue::Handle(TEvPQ::TEvConsumerBatchProcessorMetrics::TPtr& ev, const TActorContext&)
{
    const auto partitionId = ev->Get()->PartitionId;

    auto it = Partitions.find(TPartitionId{partitionId});
    if (it == Partitions.end()) {
        return;
    }

    auto& partitionInfo = it->second;
    if (!partitionInfo.InitDone) {
        return;
    }
    Forward(ev, partitionInfo.Actor);
}


void TPersQueue::AggregateAndSendLabeledCountersFor(const TString& group, const TActorContext& ctx)
{
    if (Config.HasMetricsLevel() && Config.GetMetricsLevel() == METRICS_LEVEL_DISABLED) {
        return;
    }

    if (CounterEventsInflight[group].RefCount() <= 1) {
        if (CounterEventsInflight[group].RefCount() == 0) {
            CounterEventsInflight[group] = new TEvTabletCounters::TInFlightCookie;
        }

        const TMaybe<TString> dbPath = AppData(ctx)->PQConfig.GetTopicsAreFirstClassCitizen()
            ? TMaybe<TString>(Config.GetYdbDatabasePath())
            : Nothing();
        TAutoPtr<TTabletLabeledCountersBase> aggr(new TTabletLabeledCountersBase);
        aggr->SetDatabasePath(dbPath);
        for (auto& p : Partitions) {
            auto it = p.second.LabeledCounters.find(group);
            if (it != p.second.LabeledCounters.end()) {
                aggr->AggregateWith(it->second);
                if (it->second.GetDrop()) {
                    p.second.LabeledCounters.erase(it);
                }
            }
        }

        PQ_ENSURE(aggr->HasCounters());

        TActorId countersAggregator = MakeTabletCountersAggregatorID(ctx.SelfID.NodeId());

        ctx.Send(countersAggregator,
                 new TEvTabletCounters::TEvTabletAddLabeledCounters(
                     CounterEventsInflight[group], TabletID(), TTabletTypes::PersQueue, aggr));
    }
}

void TPersQueue::Handle(TEvPQ::TEvPartitionLabeledCounters::TPtr& ev, const TActorContext& ctx)
{
    const auto& partitionId = ev->Get()->Partition;
    if (partitionId.IsSupportivePartition()) {
        return;
    }
    auto& partition = GetPartitionInfo(partitionId);
    const TString& group = ev->Get()->LabeledCounters.GetGroup();
    partition.LabeledCounters[group] = ev->Get()->LabeledCounters;
    Y_UNUSED(ctx);
//  if uncommented, all changes will be reported immediatly
//    AggregateAndSendLabeledCountersFor(group, ctx);
}

void TPersQueue::Handle(TEvPQ::TEvPartitionLabeledCountersDrop::TPtr& ev, const TActorContext& ctx)
{
    const auto& partitionId = ev->Get()->Partition;
    if (partitionId.IsSupportivePartition()) {
        return;
    }
    auto& partition = GetPartitionInfo(partitionId);
    const TString& group = ev->Get()->Group;
    auto jt = partition.LabeledCounters.find(group);
    if (jt != partition.LabeledCounters.end())
        jt->second.SetDrop();
    Y_UNUSED(ctx);
//  if uncommented, all changes will be reported immediatly
//    AggregateAndSendLabeledCountersFor(group, ctx);

}



void TPersQueue::Handle(TEvPQ::TEvTabletCacheCounters::TPtr& ev, const TActorContext&)
{
    CacheCounters = ev->Get()->Counters;
    SetCacheCounters(CacheCounters);

    LOG_D("Topic counters. CacheSize CachedBlobs",
        {"topic", (TopicConverter ? TopicConverter->GetClientsideName() : "Undefined")},
        {"cacheSizeBytes", CacheCounters.CacheSizeBytes},
        {"cacheSizeBlobs", CacheCounters.CacheSizeBlobs});
}

bool TPersQueue::AllOriginalPartitionsInited() const
{
    return PartitionsInited == OriginalPartitionsCount;
}

void TPersQueue::Handle(TEvPQ::TEvInitComplete::TPtr& ev, const TActorContext& ctx)
{
    const auto& partitionId = ev->Get()->Partition;
    auto& partition = GetPartitionInfo(partitionId);
    PQ_ENSURE(!partition.InitDone);
    partition.InitDone = true;

    if (partitionId.IsSupportivePartition()) {
        for (auto& request : partition.PendingRequests) {
            HandleEventForSupportivePartition(request.Cookie,
                                              std::move(ev->TraceId),
                                              request.Event->Record.GetPartitionRequest(),
                                              request.Sender,
                                              ctx);
        }
        partition.PendingRequests.clear();
    } else {
        ++PartitionsInited;
    }

    PQ_ENSURE(ConfigInited);//partitions are inited only after config

    auto allInitialized = AllOriginalPartitionsInited();
    if (!InitCompleted && allInitialized) {
        OnInitComplete(ctx);
    }

    if (!partitionId.IsSupportivePartition()) {
        ProcessCheckPartitionStatusRequests(partitionId);
        ProcessCheckMessageDeduplicationRequests(partitionId);
    }

    if (allInitialized) {
        ProcessStatusRequests(ctx);
    }

    ProcessMLPQueue();
}

void TPersQueue::Handle(TEvPQ::TEvError::TPtr& ev, const TActorContext& ctx)
{
    LOG_D("Handle TEvPQ::TEvError Cookie Error",
        {"cookie", ev->Get()->Cookie},
        {"error", ev->Get()->Error});

    auto it = ResponseProxy.find(ev->Get()->Cookie);
    if (it == ResponseProxy.end())
        return;
    bool res = it->second->HandleError(ev->Get(), ctx);
    if (res) {
        FinishResponse(it);
    }
}

void TPersQueue::Handle(TEvPQ::TEvProxyResponse::TPtr& ev, const TActorContext& ctx)
{

    auto it = ResponseProxy.find(ev->Get()->Cookie);
    if (it == ResponseProxy.end()) { //response for already closed proxy
        return;
    }
    bool res = it->second->HandleProxyResponse(ev, ctx);
    if (res) {
        FinishResponse(it);
    }
}


void TPersQueue::FinishResponse(THashMap<ui64, TAutoPtr<TResponseBuilder>>::iterator it)
{
    Counters->Percentile()[it->second->CounterId].IncrementFor((TAppData::TimeProvider->Now() - it->second->Timestamp).MilliSeconds());
    ClientMutationCookies.erase(it->first);
    DatabaseReadOnlyPendingCookies.erase(it->first);
    ResponseProxy.erase(it);
    Counters->Simple()[COUNTER_PQ_TABLET_INFLIGHT].Set(ResponseProxy.size());
}


void TPersQueue::CreateTopicConverter(const NKikimrPQ::TPQTabletConfig& config,
                                      NPersQueue::TConverterFactoryPtr& converterFactory,
                                      NPersQueue::TTopicConverterPtr& topicConverter,
                                      const TActorContext& ctx)
{
    auto& pqConfig = AppData(ctx)->PQConfig;
    converterFactory =
        std::make_shared<NPersQueue::TTopicNamesConverterFactory>(pqConfig,
                                                                  "",
                                                                  config.GetLocalDC());
    topicConverter = converterFactory->MakeTopicConverter(config);
    AFL_ENSURE(topicConverter);
    AFL_ENSURE(topicConverter->IsValid())("reason", topicConverter->GetReason());
}

void TPersQueue::UpdateConsumers(NKikimrPQ::TPQTabletConfig& cfg)
{
    PQ_ENSURE(cfg.HasVersion());
    const int curConfigVersion = cfg.GetVersion();

    THashMap<TString, NKikimrPQ::TPQTabletConfig::TConsumer> existedConsumers;
    for (const auto& c : Config.GetConsumers()) {
        existedConsumers[c.GetName()] = c;
    }

    for (auto& c : *cfg.MutableConsumers()) {
        auto it = existedConsumers.find(c.GetName());
        if (it != existedConsumers.end() && it->second.GetVersion() == c.GetVersion()) {
            c.SetGeneration(it->second.GetGeneration());
        } else {
            c.SetGeneration(curConfigVersion);
        }
    }
}

void TPersQueue::Handle(TEvPersQueue::TEvDropTablet::TPtr& ev, const TActorContext& ctx)
{
    LOG_D("Handle TEvPersQueue::TEvDropTablet");

    const auto& record = ev->Get()->Record;
    ui64 txId = record.GetTxId();

    TChangeNotification stateRequest(ev->Sender, txId);

    NKikimrPQ::ETabletState reqState = record.GetRequestedState();

    if (reqState == NKikimrPQ::ENormal) {
        ReturnTabletState(ctx, stateRequest, NKikimrProto::ERROR);
        return;
    }

    PQ_ENSURE(reqState == NKikimrPQ::EDropped);

    TabletStateRequests.insert(stateRequest);
    if (TabletStateRequests.size() > 1) {
        return; // already writing, just enqueue
    }

    BeginWriteTabletState(ctx, reqState);
}

void TPersQueue::Handle(TEvPersQueue::TEvOffsets::TPtr& ev, const TActorContext& ctx)
{
    if (!ConfigInited) {
        THolder<TEvPersQueue::TEvOffsetsResponse> res = MakeHolder<TEvPersQueue::TEvOffsetsResponse>();
        auto& resp = res->Record;
        resp.SetTabletId(TabletID());

        ctx.Send(ev->Sender, res.Release());
        return;
    }
    ui32 cnt = 0;
    for (auto& p : Partitions) {
        if (p.first.IsSupportivePartition()) {
            continue;
        }

        cnt += p.second.InitDone;
    }
    TActorId ans = CreateOffsetsProxyActor(TabletID(), SelfId(), ev->Sender, cnt, ctx);

    for (auto& p : Partitions) {
        if (!p.second.InitDone || p.first.IsSupportivePartition()) {
            continue;
        }

        THolder<TEvPQ::TEvPartitionOffsets> event = MakeHolder<TEvPQ::TEvPartitionOffsets>(ans, ev->Get()->Record.HasClientId() ?
                                                                                        ev->Get()->Record.GetClientId() : "");
        ctx.Send(p.second.Actor, event.Release());
    }
}

void TPersQueue::Handle(TEvPersQueue::TEvHasDataInfo::TPtr& ev, const TActorContext& ctx)
{
    auto& record = ev->Get()->Record;
    ActorIdToProto(ev->Sender, record.MutableSender());
    if (!ConfigInited) {
        HasDataRequests.push_back(ev->Release());
    } else {
        auto it = Partitions.find(TPartitionId(record.GetPartition()));
        if (it != Partitions.end()) {
            ctx.Send(it->second.Actor, ev->Release().Release());
        }
    }
}

void TPersQueue::Handle(TEvPersQueue::TEvPartitionUpdateReadMetrics::TPtr& ev, const TActorContext& ctx)
{
    if (!ConfigInited || TabletState == NKikimrPQ::EDropped) {
        return;
    }

    const auto& record = ev->Get()->Record;
    if (!record.HasUpdateReadMetrics() || !record.HasPartition()) {
        return;
    }

    const auto& metrics = record.GetUpdateReadMetrics();
    if (!metrics.HasClientId()) {
        return;
    }

    auto it = Partitions.find(TPartitionId(record.GetPartition()));
    if (it == Partitions.end() || !it->second.InitDone) {
        return;
    }

    TDuration inFlightLimitReachedDuration = TDuration::Zero();
    if (metrics.HasInFlightLimitReachedDurationMs()) {
        inFlightLimitReachedDuration = TDuration::MilliSeconds(metrics.GetInFlightLimitReachedDurationMs());
    }

    ctx.Send(it->second.Actor,
        new TEvPQ::TEvUpdateReadMetrics(metrics.GetClientId(), inFlightLimitReachedDuration),
        0, 0, NWilson::TTraceId(ev->TraceId));
}


void TPersQueue::Handle(TEvPersQueue::TEvPartitionClientInfo::TPtr& ev, const TActorContext& ctx) {
    for (auto partition : ev->Get()->Record.GetPartitions()) {
        auto it = Partitions.find(TPartitionId(partition));
        if (it != Partitions.end()) {
            ctx.Send(it->second.Actor, new TEvPQ::TEvGetPartitionClientInfo(ev->Sender), 0, ev->Cookie);
        } else {
            THolder<TEvPersQueue::TEvPartitionClientInfoResponse> clientInfo = MakeHolder<TEvPersQueue::TEvPartitionClientInfoResponse>();
            clientInfo->Record.SetPartition(partition);
            ctx.Send(ev->Sender, clientInfo.Release(), 0, ev->Cookie);
        }
    }
}

void TPersQueue::ProcessStatusRequests(const TActorContext &ctx) {
    for (auto& ev : StatusRequests) {
        Handle(ev, ctx);
    }
    StatusRequests.clear();
}

void TPersQueue::Handle(TEvPersQueue::TEvStatus::TPtr& ev, const TActorContext& ctx)
{
    LOG_T("Handle TEvPersQueue::TEvStatus");

    if (!ConfigInited || !AllOriginalPartitionsInited()) {
        LOG_D("Postpone the request. ConfigInited PartitionsInited OriginalPartitionsCount",
            {"configInited", static_cast<int>(ConfigInited)},
            {"partitionsInited", PartitionsInited},
            {"originalPartitionsCount", OriginalPartitionsCount});
        StatusRequests.push_back(ev);
        return;
    }

    ui32 cnt = 0;
    for (auto& [partitionId, partitionInfo] : Partitions) {
        if (partitionId.IsSupportivePartition()) {
            continue;
        }

        cnt += partitionInfo.InitDone;
    }

    TActorId ans = CreateStatusProxyActor(TabletID(), SelfId(), ev->Sender, cnt, ev->Cookie, ctx);
    for (auto& p : Partitions) {
        if (!p.second.InitDone || p.first.IsSupportivePartition()) {
            continue;
        }

        THolder<TEvPQ::TEvPartitionStatus> event;
        if (ev->Get()->Record.GetConsumers().empty()) {
            event = MakeHolder<TEvPQ::TEvPartitionStatus>(ans, ev->Get()->Record.HasClientId() ? ev->Get()->Record.GetClientId() : "",
                ev->Get()->Record.HasGetStatForAllConsumers() ? ev->Get()->Record.GetGetStatForAllConsumers() : false);
        } else {
            TVector<TString> consumers;
            for (auto consumer : ev->Get()->Record.GetConsumers()) {
                consumers.emplace_back(consumer);
            }
            event = MakeHolder<TEvPQ::TEvPartitionStatus>(ans, consumers);
        }
        ctx.Send(p.second.Actor, event.Release());
    }
}


void TPersQueue::InitResponseBuilder(const ui64 responseCookie, const ui32 count, const ui32 counterId)
{
    auto it = ResponseProxy.find(responseCookie);
    PQ_ENSURE(it != ResponseProxy.end());
    it->second->AddPartialReplyCount(count);
    it->second->SetCounterId(counterId);
}

void TPersQueue::HandleGetMaxSeqNoRequest(const ui64 responseCookie, NWilson::TTraceId traceId, const TActorId& partActor,
                                          const NKikimrClient::TPersQueuePartitionRequest& req, const TActorContext& ctx)
{
    PQ_ENSURE(req.HasCmdGetMaxSeqNo());
    InitResponseBuilder(responseCookie, 1, COUNTER_LATENCY_PQ_GET_MAX_SEQ_NO);
    const auto& cmd = req.GetCmdGetMaxSeqNo();
    TVector<TString> ids;
    ids.reserve(cmd.SourceIdSize());
    for (ui32 i = 0; i < cmd.SourceIdSize(); ++i)
        ids.push_back(cmd.GetSourceId(i));
    THolder<TEvPQ::TEvGetMaxSeqNoRequest> event = MakeHolder<TEvPQ::TEvGetMaxSeqNoRequest>(responseCookie, ids);
    ctx.Send(partActor, event.Release(), 0, 0, std::move(traceId));
}

void TPersQueue::HandleDeleteSessionRequest(
        const ui64 responseCookie, NWilson::TTraceId traceId, const TActorId& partActor,
        const NKikimrClient::TPersQueuePartitionRequest& req, const TActorContext& ctx,
        const TActorId& pipeClient, const TActorId&
)
{
    PQ_ENSURE(req.HasCmdDeleteSession());
    InitResponseBuilder(responseCookie, 1, COUNTER_LATENCY_PQ_DELETE_SESSION);
    const auto& cmd = req.GetCmdDeleteSession();
    //To do : priority
    LOG_I("Got cmd delete",
        {"session", cmd.DebugString()});

    if (!cmd.HasClientId()){
        return ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::BAD_REQUEST,
            TStringBuilder() << "no clientId in DeleteSession request: " << ToString(req).data());
    } else if (!cmd.HasSessionId()) {
        return ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::BAD_REQUEST,
            TStringBuilder() << "not sessionId in DeleteSession request: " << ToString(req).data());
    } else {
        THolder<TEvPQ::TEvSetClientInfo> event = MakeHolder<TEvPQ::TEvSetClientInfo>(
                responseCookie, cmd.GetClientId(), 0, cmd.GetSessionId(), 0, 0, 0, pipeClient,
                TEvPQ::TEvSetClientInfo::ESCI_DROP_SESSION
        );
        ctx.Send(partActor, event.Release(), 0, 0, std::move(traceId));
    }
    auto pipe = PipesInfo.find(pipeClient);
    if (!pipe.IsEnd()) {
        DestroySession(pipe->second);
    }
}

void TPersQueue::HandleCreateSessionRequest(const ui64 responseCookie, NWilson::TTraceId traceId, const TActorId& partActor,
                                            const NKikimrClient::TPersQueuePartitionRequest& req, const TActorContext& ctx,
                                            const TActorId& pipeClient, const TActorId& sender
) {
    PQ_ENSURE(req.HasCmdCreateSession());
    const auto& cmd = req.GetCmdCreateSession();

    if (!cmd.HasClientId()){
        ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::BAD_REQUEST,
            TStringBuilder() << "no clientId in CreateSession request: " << ToString(req).data());
    } else if (!cmd.HasSessionId()) {
        ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::BAD_REQUEST,
            TStringBuilder() << "not sessionId in CreateSession request: " << ToString(req).data());
    } else if (!cmd.HasGeneration()) {
        ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::BAD_REQUEST,
            TStringBuilder() << "not geneartion in CreateSession request: " << ToString(req).data());
    } else if (!cmd.HasStep()) {
        ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::BAD_REQUEST,
            TStringBuilder() << "not step in CreateSession request: " << ToString(req).data());
    } else {
        bool isDirectRead = cmd.GetPartitionSessionId() > 0;
        InitResponseBuilder(responseCookie, 1, COUNTER_LATENCY_PQ_CREATE_SESSION);
        THolder<TEvPQ::TEvSetClientInfo> event = MakeHolder<TEvPQ::TEvSetClientInfo>(
                responseCookie, cmd.GetClientId(), 0, cmd.GetSessionId(), cmd.GetPartitionSessionId(), cmd.GetGeneration(), cmd.GetStep(),
                pipeClient, TEvPQ::TEvSetClientInfo::ESCI_CREATE_SESSION, 0, false
        );
        event->ReadSessionActor = sender;

        if (isDirectRead) {
            auto pipeIter = PipesInfo.find(pipeClient);
            if (pipeIter.IsEnd()) {
                ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::ERROR,
                        TStringBuilder() << "Internal error - server pipe " << pipeClient.ToString() << " not found");
                return;
            }

            pipeIter->second.SessionId = cmd.GetSessionId();
            pipeIter->second.PartitionSessionId = cmd.GetPartitionSessionId();
            LOG_D("Created session",
                {"sessionId", cmd.GetSessionId()},
                {"onPipe", pipeIter->first});
            ctx.Send(MakePQDReadCacheServiceActorId(),
                new TEvPQ::TEvRegisterDirectReadSession(
                    TReadSessionKey{cmd.GetSessionId(), cmd.GetPartitionSessionId()},
                    GetGeneration()
                )
            );

        }
        if (cmd.GetRestoreSession()) {
            PQ_ENSURE(isDirectRead);
            auto fakeResponse = MakeHolder<TEvPQ::TEvProxyResponse>(responseCookie, false);
            auto& record = *fakeResponse->Response;
            record.SetStatus(NMsgBusProxy::MSTATUS_OK);
            auto& partResponse = *record.MutablePartitionResponse();
            partResponse.MutableCmdRestoreDirectReadResult();

	    Send(SelfId(), fakeResponse.Release());
        } else {
            ctx.Send(partActor, event.Release(), 0, 0, std::move(traceId));
        }
    }
}

void TPersQueue::HandleSetClientOffsetRequest(const ui64 responseCookie, NWilson::TTraceId traceId, const TActorId& partActor,
                                          const NKikimrClient::TPersQueuePartitionRequest& req, const TActorContext& ctx)
{
    PQ_ENSURE(req.HasCmdSetClientOffset());
    const auto& cmd = req.GetCmdSetClientOffset();

    if (!cmd.HasClientId()) {
        ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::BAD_REQUEST,
            TStringBuilder() << "no clientId in SetClientOffset request: " << ToString(req).data());
    } else if (!cmd.HasOffset()) {
        ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::BAD_REQUEST,
            TStringBuilder() << "no offset in SetClientOffset request: " << ToString(req).data());
    } else if (cmd.GetOffset() < 0) {
        ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::BAD_REQUEST,
            TStringBuilder() << "negative offset in SetClientOffset request: " << ToString(req).data());
    } else {
        InitResponseBuilder(responseCookie, 1, COUNTER_LATENCY_PQ_SET_OFFSET);
        THolder<TEvPQ::TEvSetClientInfo> event = MakeHolder<TEvPQ::TEvSetClientInfo>(
            responseCookie, cmd.GetClientId(), cmd.GetOffset(), cmd.HasSessionId() ? cmd.GetSessionId() : "", 0, 0, 0,
            TActorId{}, TEvPQ::TEvSetClientInfo::ESCI_OFFSET, 0, cmd.GetStrict(),
            cmd.HasCommittedMetadata() ? static_cast<std::optional<TString>>(cmd.GetCommittedMetadata()) : std::nullopt
        );
        ctx.Send(partActor, event.Release(), 0, 0, std::move(traceId));
    }
}

void TPersQueue::HandleGetClientOffsetRequest(const ui64 responseCookie, NWilson::TTraceId traceId, const TActorId& partActor,
                                          const NKikimrClient::TPersQueuePartitionRequest& req, const TActorContext& ctx)
{
    PQ_ENSURE(req.HasCmdGetClientOffset());
    const auto& cmd = req.GetCmdGetClientOffset();
    if (!cmd.HasClientId() || cmd.GetClientId().empty()) {
        ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::BAD_REQUEST,
            TStringBuilder() << "no clientId in GetClientOffset request: " << ToString(req).data());
    } else {
        InitResponseBuilder(responseCookie, 1, COUNTER_LATENCY_PQ_GET_OFFSET);
        THolder<TEvPQ::TEvGetClientOffset> event = MakeHolder<TEvPQ::TEvGetClientOffset>(responseCookie, cmd.GetClientId());
        ctx.Send(partActor, event.Release(), 0, 0, std::move(traceId));
    }
}

void TPersQueue::HandleUpdateWriteTimestampRequest(const ui64 responseCookie, NWilson::TTraceId traceId, const TActorId& partActor,
                                          const NKikimrClient::TPersQueuePartitionRequest& req, const TActorContext& ctx)
{
    PQ_ENSURE(req.HasCmdUpdateWriteTimestamp());
    const auto& cmd = req.GetCmdUpdateWriteTimestamp();
    InitResponseBuilder(responseCookie, 1, COUNTER_LATENCY_PQ_GET_OFFSET);
    THolder<TEvPQ::TEvUpdateWriteTimestamp> event = MakeHolder<TEvPQ::TEvUpdateWriteTimestamp>(responseCookie, cmd.GetWriteTimeMS());
    ctx.Send(partActor, event.Release(), 0, 0, std::move(traceId));
}

void TPersQueue::FillBatchInfo(
    const NKikimrClient::TPersQueuePartitionRequest::TCmdWrite& cmd,
    TEvPQ::TEvWrite::TMsg& msg) const
{
    if (cmd.HasMaxSeqNo()) {
        msg.MaxSeqNo = static_cast<ui64>(cmd.GetMaxSeqNo());
    }
    msg.LogicalMessageCount = static_cast<ui32>(cmd.GetLogicalMessageCount());
    msg.IsBatch = cmd.GetIsBatch();
    if (cmd.GetPartNo() > 0) {
        return;
    }

    msg.PartitionKeys.reserve(cmd.PartitionKeysSize());
    for (ui32 i = 0; i < cmd.PartitionKeysSize(); ++i) {
        const auto& partitionKey = cmd.GetPartitionKeys(i);
        msg.PartitionKeys.emplace_back(
            partitionKey.GetKey(),
            partitionKey.HasSize() ? static_cast<ui64>(partitionKey.GetSize()) : 0);
    }
}

void TPersQueue::HandleWriteRequest(const ui64 responseCookie, NWilson::TTraceId traceId, const TActorId& partActor,
                                    const NKikimrClient::TPersQueuePartitionRequest& req, const TActorContext& ctx,
                                    const TActorId& mirrorer)
{
    auto& pqConfig = AppData(ctx)->PQConfig;

    PQ_ENSURE(req.CmdWriteSize());
    MeteringSink.MayFlush(ctx.Now()); // To ensure hours' border;
    if (Config.GetMeteringMode() != NKikimrPQ::TPQTabletConfig::METERING_MODE_REQUEST_UNITS) {
        MeteringSink.IncreaseQuantity(EMeteringJson::PutEventsV1, req.HasPutUnitsSize() ? req.GetPutUnitsSize() : 0);
    }

    TVector<TEvPQ::TEvWrite::TMsg> msgs;

    const bool clientWriteAllowed = ReplicationEnabled(Config)
        && AppData(ctx)->FeatureFlags.GetEnableDstTopicReplicationDisabled() && !mirrorer;
    const bool isPlainMirroring = MirroringEnabled(Config) && !clientWriteAllowed;

    if (!req.GetIsDirectWrite()) {
        if (!req.HasMessageNo()) {
            ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::BAD_REQUEST,
                       "MessageNo must be set for writes");
            return;
        }

        if (!isPlainMirroring && !req.HasOwnerCookie()) {
            ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::BAD_REQUEST,
                       "OwnerCookie must be set for writes");
            return;
        }
    }

    if (req.HasCmdWriteOffset() && req.GetCmdWriteOffset() < 0) {
        ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::BAD_REQUEST,
                   "CmdWriteOffset can't be negative");
        return;
    }

    if (req.HasWriteId()) {
        LOG_D("Write in transaction",
            {"partition", req.GetPartition()},
            {"writeId", req.GetWriteId()},
            {"needSupportivePartition", req.GetNeedSupportivePartition()});
    }

    for (ui32 i = 0; i < req.CmdWriteSize(); ++i) {
        const auto& cmd = req.GetCmdWrite(i);

        if (AppData(ctx)->Counters && !AppData(ctx)->PQConfig.GetTopicsAreFirstClassCitizen()
            && (!Config.HasMetricsLevel() || Config.GetMetricsLevel() != METRICS_LEVEL_DISABLED)) {
            auto counters = AppData(ctx)->Counters;
            TString clientDC = to_lower(cmd.HasClientDC() ? cmd.GetClientDC() : "unknown");
            clientDC.to_title();
            auto it = BytesWrittenFromDC.find(clientDC);
            if (it == BytesWrittenFromDC.end()) {

                auto labels = NPersQueue::GetLabelsForCustomCluster(TopicConverter, clientDC);
                if (!labels.empty()) {
                    labels.pop_back();
                }
                it = BytesWrittenFromDC.emplace(clientDC, NKikimr::NPQ::TMultiCounter(GetServiceCounters(counters, "pqproxy|writeSession"),
                            labels, {{"ClientDC", clientDC}}, {"BytesWrittenFromDC"}, true)).first;
            }
            if (it != BytesWrittenFromDC.end())
                it->second.Inc(cmd.ByteSize());
        }

        ui64 createTimestampMs = 0, writeTimestampMs = 0;
        std::optional<TString> deduplicationId;

        TString errorStr = "";
        if (!cmd.HasSeqNo() && !req.GetIsDirectWrite()) {
            errorStr = "no SeqNo";
        } else if (cmd.HasData() && cmd.HasHeartbeat()) {
            errorStr = "Data and Heartbeat are mutually exclusive";
        } else if (cmd.HasData() && cmd.HasSchemaChange()) {
            errorStr = "Data and SchemaChange are mutually exclusive";
        } else if (cmd.HasHeartbeat() && cmd.HasSchemaChange()) {
            errorStr = "Heartbeat and SchemaChange are mutually exclusive";
        } else if (cmd.GetData().empty() && cmd.GetHeartbeat().GetData().empty() && cmd.GetSchemaChange().GetData().empty()) {
            errorStr = "empty Data";
        } else if ((!cmd.HasSourceId() || cmd.GetSourceId().empty()) && !req.GetIsDirectWrite() && !cmd.GetDisableDeduplication()) {
            errorStr = "empty SourceId";
        } else if (cmd.GetPartitionKey().size() > 256) {
            errorStr = "too long partition key";
        } else if (cmd.GetExplicitHash().size() > Max<ui8>()) {
            errorStr = "too long explicit hash";
        } else if (cmd.GetSeqNo() < 0) {
            errorStr = "SeqNo must be >= 0";
        } else if (cmd.HasMaxSeqNo() && cmd.GetMaxSeqNo() < 0) {
            errorStr = "MaxSeqNo must be >= 0";
        } else if (cmd.GetLogicalMessageCount() < 1 || cmd.GetLogicalMessageCount() > MAX_LOGICAL_MESSAGE_COUNT) {
            errorStr = TStringBuilder() << "LogicalMessageCount must be >= 1 and <= " << MAX_LOGICAL_MESSAGE_COUNT;
        } else if (cmd.HasPartNo() && (cmd.GetPartNo() < 0 || cmd.GetPartNo() >= Max<ui16>())) {
            errorStr = "PartNo must be >= 0 and < 65535";
        } else if (cmd.HasPartNo() != cmd.HasTotalParts()) {
            errorStr = "PartNo and TotalParts must be filled together";
        } else if (cmd.HasTotalParts() && (cmd.GetTotalParts() <= cmd.GetPartNo() || cmd.GetTotalParts() <= 1 || cmd.GetTotalParts() > Max<ui16>())) {
            errorStr = "TotalParts must be > PartNo and > 1 and < 65536";
        } else if (cmd.HasPartNo() && cmd.GetPartNo() == 0 && !cmd.HasTotalSize()) {
            errorStr = "TotalSize must be filled for first part";
        } else if (cmd.HasTotalSize() && static_cast<size_t>(cmd.GetTotalSize()) <= cmd.GetData().size()) { // TotalSize must be > size of each part
            errorStr = "TotalSize is incorrect";
        } else if (cmd.HasSourceId() && !cmd.GetSourceId().empty() && NPQ::NSourceIdEncoding::Decode(cmd.GetSourceId()).length() > MAX_SOURCE_ID_LENGTH) {
            errorStr = "Too big SourceId";
        } else if (isPlainMirroring && !cmd.GetDisableDeduplication()) {
            errorStr = "Write to mirrored topic is forbiden";
        } else if (cmd.HasHeartbeat() && cmd.GetHeartbeat().GetData().size() > MAX_HEARTBEAT_SIZE) {
            errorStr = "Too big Heartbeat";
        } else if (cmd.HasHeartbeat() && cmd.HasTotalParts() && cmd.GetTotalParts() != 1) {
            errorStr = "Heartbeat must be a single-part message";
        } else if (cmd.HasSchemaChange() && cmd.GetSchemaChange().GetData().size() > MAX_SCHEMA_CHANGE_SIZE) {
            errorStr = "Too big SchemaChange";
        } else if (cmd.HasSchemaChange() && cmd.HasTotalParts() && cmd.GetTotalParts() != 1) {
            errorStr = "SchemaChange must be a single-part message";
        } else if (cmd.GetData().size() > pqConfig.GetMaxMessageSizeBytes()) {
            errorStr = TStringBuilder() << "Too big message. Max message size is " << pqConfig.GetMaxMessageSizeBytes()
                << " bytes, but got " << cmd.GetData().size() << " bytes";
        } else {
            if (cmd.HasCreateTimeMS() && cmd.GetCreateTimeMS() >= 0) {
                createTimestampMs = cmd.GetCreateTimeMS();
            }
            if (cmd.HasWriteTimeMS() && cmd.GetWriteTimeMS() > 0) {
                writeTimestampMs = cmd.GetWriteTimeMS();
                if (!cmd.GetDisableDeduplication()) {
                    errorStr = "WriteTimestamp avail only without deduplication";
                }
            }
        }

        if (!errorStr.empty()) {
            ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::BAD_REQUEST, errorStr);
            return;
        }

        if (cmd.HasMessageDeduplicationId()) {
            deduplicationId = cmd.GetMessageDeduplicationId();

            auto deduplicationIdFromMetadata = [&cmd] () -> TString {
                NKikimrPQClient::TDataChunk proto;
                if (proto.ParseFromString(cmd.GetData())) {
                    for (auto& attr : *proto.MutableMessageMeta()) {
                        if (attr.key() == MESSAGE_ATTRIBUTE_DEDUPLICATION_ID) {
                            return attr.value();
                        }
                    }
                }
                return TString();
            };

            Y_ASSERT(deduplicationId.value() == deduplicationIdFromMetadata());
        }

        ui32 mSize = MAX_BLOB_PART_SIZE - cmd.GetSourceId().size() - sizeof(ui32) - TClientBlob::OVERHEAD; //megaqc - remove this
        PQ_ENSURE(mSize > 204800,
            {"mSize", mSize});
        ui64 receiveTimestampMs = TAppData::TimeProvider->Now().MilliSeconds();
        bool disableDeduplication = cmd.GetDisableDeduplication();

        std::optional<TRowVersion> heartbeatVersion;
        if (cmd.HasHeartbeat()) {
            heartbeatVersion.emplace(cmd.GetHeartbeat().GetStep(), cmd.GetHeartbeat().GetTxId());
        }

        std::optional<TRowVersion> schemaChangeVersion;
        if (cmd.HasSchemaChange()) {
            schemaChangeVersion.emplace(cmd.GetSchemaChange().GetStep(), cmd.GetSchemaChange().GetTxId());
        }

        if (cmd.GetData().size() > mSize) {
            if (cmd.HasPartNo()) {
                ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::BAD_REQUEST,
                            TStringBuilder() << "Too big message while using PartNo; must be at most " << mSize << ", but got " << cmd.GetData().size());
                return;
            }
            auto it = ResponseProxy.find(responseCookie);
            PQ_ENSURE(it != ResponseProxy.end());
            it->second->SetWasSplit();
            ui32 pos = 0;
            ui16 partNo = 0;
            ui32 totalSize = cmd.GetData().size();
            ui16 totalParts = (totalSize - 1) / mSize + 1;
            ui32 diff = 0;
            ui32 lastPartSize = (totalSize - 1) % mSize + 1; // mSize for x*mSize , x for x (x < mSize)
            ui32 uncompressedSize = cmd.HasUncompressedSize() ? cmd.GetUncompressedSize() : 0;
            if (lastPartSize < 100) { //size of first part will be reduced by diff, => size of last part will be increased by diff => = 100 bytes
                diff = 100 - lastPartSize;
            }
            PQ_ENSURE(!cmd.HasTotalParts(),
                {"description", "too big part"}); //change this verify for errorStr, when LB will be ready
            while (pos < totalSize) {
                TString data = cmd.GetData().substr(pos, mSize - diff);
                pos += mSize - diff;
                diff = 0;

                msgs.push_back({
                    .SourceId = cmd.GetSourceId(),
                    .SeqNo = static_cast<ui64>(cmd.GetSeqNo()),
                    .PartNo = partNo,
                    .TotalParts = totalParts,
                    .TotalSize = totalSize,
                    .CreateTimestamp = createTimestampMs,
                    .ReceiveTimestamp = receiveTimestampMs,
                    .DisableDeduplication = disableDeduplication,
                    .WriteTimestamp = writeTimestampMs,
                    .Data = data,
                    .UncompressedSize = uncompressedSize,
                    .PartitionKey = cmd.GetPartitionKey(),
                    .ExplicitHashKey = cmd.GetExplicitHash(),
                    .ChoosePartitionKey = cmd.GetChoosePartitionKey(),
                    .External = cmd.GetExternalOperation(),
                    .IgnoreQuotaDeadline = cmd.GetIgnoreQuotaDeadline(),
                    .HeartbeatVersion = heartbeatVersion,
                    .SchemaChangeVersion = schemaChangeVersion,
                    .EnableKafkaDeduplication = cmd.GetEnableKafkaDeduplication(),
                    .ProducerEpoch = (cmd.HasProducerEpoch() ? TMaybe<i32>(cmd.GetProducerEpoch()) : Nothing()),
                    .MessageDeduplicationId = deduplicationId,
                });
                FillBatchInfo(cmd, msgs.back());

                partNo++;
                uncompressedSize = 0;
                LOG_D("Got client PART message",
                    {"topic", (TopicConverter ? TopicConverter->GetClientsideName() : "Undefined")},
                    {"partition", req.GetPartition()},
                    {"sourceId", EscapeC(msgs.back().SourceId)},
                    {"seqNo", msgs.back().SeqNo},
                    {"partNo", msgs.back().PartNo},
                    {"messageNo", req.GetMessageNo()},
                    {"size", data.size()});
            }
            PQ_ENSURE(partNo == totalParts);
        } else if (cmd.GetHeartbeat().GetData().size() > mSize) {
            Y_DEBUG_ABORT("This should never happen");
            ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::BAD_REQUEST, TStringBuilder()
                << "Too big heartbeat message, must be at most " << mSize << ", but got " << cmd.GetHeartbeat().GetData().size());
            return;
        } else if (cmd.GetSchemaChange().GetData().size() > mSize) {
            Y_DEBUG_ABORT("This should never happen");
            ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::BAD_REQUEST, TStringBuilder()
                << "Too big schema change message, must be at most " << mSize << ", but got " << cmd.GetSchemaChange().GetData().size());
            return;
        } else {
            ui32 totalSize = cmd.GetData().size();
            if (cmd.HasHeartbeat()) {
                totalSize = cmd.GetHeartbeat().GetData().size();
            } else if (cmd.HasSchemaChange()) {
                totalSize = cmd.GetSchemaChange().GetData().size();
            }
            if (cmd.HasTotalSize()) {
                totalSize = cmd.GetTotalSize();
            }

            const auto& data = cmd.HasHeartbeat()
                ? cmd.GetHeartbeat().GetData()
                : cmd.HasSchemaChange()
                    ? cmd.GetSchemaChange().GetData()
                    : cmd.GetData();

            msgs.push_back({
                .SourceId = cmd.GetSourceId(),
                .SeqNo =  static_cast<ui64>(cmd.GetSeqNo()),
                .PartNo = static_cast<ui16>(cmd.HasPartNo() ? cmd.GetPartNo() : 0),
                .TotalParts = static_cast<ui16>(cmd.HasPartNo() ? cmd.GetTotalParts() : 1),
                .TotalSize = totalSize,
                .CreateTimestamp = createTimestampMs,
                .ReceiveTimestamp = receiveTimestampMs,
                .DisableDeduplication = disableDeduplication,
                .WriteTimestamp = writeTimestampMs,
                .Data = data,
                .UncompressedSize = cmd.HasUncompressedSize() ? cmd.GetUncompressedSize() : 0u,
                .PartitionKey = cmd.GetPartitionKey(),
                .ExplicitHashKey = cmd.GetExplicitHash(),
                .ChoosePartitionKey = cmd.GetChoosePartitionKey(),
                .External = cmd.GetExternalOperation(),
                .IgnoreQuotaDeadline = cmd.GetIgnoreQuotaDeadline(),
                .HeartbeatVersion = heartbeatVersion,
                .SchemaChangeVersion = schemaChangeVersion,
                .EnableKafkaDeduplication = cmd.GetEnableKafkaDeduplication(),
                .ProducerEpoch = (cmd.HasProducerEpoch() ? TMaybe<i32>(cmd.GetProducerEpoch()) : Nothing()),
                .MessageDeduplicationId = std::move(deduplicationId),
            });
            FillBatchInfo(cmd, msgs.back());
        }
        LOG_D("Got client message",
            {"topic", (TopicConverter ? TopicConverter->GetClientsideName() : "Undefined")},
            {"partition", req.GetPartition()},
            {"sourceId", EscapeC(msgs.back().SourceId)},
            {"seqNo", msgs.back().SeqNo},
            {"partNo", msgs.back().PartNo},
            {"messageNo", req.GetMessageNo()},
            {"msgsBackDataSize", msgs.back().Data.size()},
            {"offset", (req.HasCmdWriteOffset() ? (req.GetCmdWriteOffset() + i) : -1)});
    }
    InitResponseBuilder(responseCookie, msgs.size(), COUNTER_LATENCY_PQ_WRITE);
    std::optional<ui64> initialSeqNo;
    if (req.HasInitialSeqNo()) {
        initialSeqNo = req.GetInitialSeqNo();
    }
    THolder<TEvPQ::TEvWrite> event =
        MakeHolder<TEvPQ::TEvWrite>(
            responseCookie,
            req.GetMessageNo(),
            req.HasOwnerCookie() ? req.GetOwnerCookie() : "",
            req.HasCmdWriteOffset() ? req.GetCmdWriteOffset() : TMaybe<ui64>(),
            std::move(msgs),
            req.GetIsDirectWrite(),
            initialSeqNo,
            TEvPQ::TEvWrite::EWriteExternalDeduplicationStatus::Unchecked
        );
    event->MirrorerActor = mirrorer;
    ctx.Send(partActor, event.Release(), 0, 0, std::move(traceId));
}


void TPersQueue::HandleReserveBytesRequest(const ui64 responseCookie, NWilson::TTraceId traceId, const TActorId& partActor,
                                          const NKikimrClient::TPersQueuePartitionRequest& req, const TActorContext& ctx,
                                          const TActorId& pipeClient, const TActorId&)
{
    PQ_ENSURE(req.HasCmdReserveBytes());

    auto it = PipesInfo.find(pipeClient);
    if (it == PipesInfo.end()) {
        ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::ERROR,
            TStringBuilder() << "pipe already dead: " << pipeClient);
        return;
    }

    if (!req.HasMessageNo()) {
        ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::BAD_REQUEST, "MessageNo must be set for ReserveBytes request");
        return;
    }
    if (!req.HasOwnerCookie()) {
        ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::BAD_REQUEST, "OwnerCookie must be set for ReserveBytes request");
        return;
    }

    if (req.HasWriteId()) {
        LOG_D("Reserve bytes in transaction",
            {"partition", req.GetPartition()},
            {"writeId", req.GetWriteId()},
            {"needSupportivePartition", req.GetNeedSupportivePartition()});
    }

    InitResponseBuilder(responseCookie, 1, COUNTER_LATENCY_PQ_RESERVE_BYTES);
    THolder<TEvPQ::TEvReserveBytes> event = MakeHolder<TEvPQ::TEvReserveBytes>(responseCookie, req.GetCmdReserveBytes().GetSize(),
                                                                        req.GetOwnerCookie(), req.GetMessageNo(), req.GetCmdReserveBytes().GetLastRequest());
    ctx.Send(partActor, event.Release(), 0, 0, std::move(traceId));
}


void TPersQueue::HandleGetOwnershipRequest(const ui64 responseCookie, NWilson::TTraceId traceId, const TActorId& partActor,
                                          const NKikimrClient::TPersQueuePartitionRequest& req, const TActorContext& ctx,
                                          const TActorId& pipeClient, const TActorId& sender)
{
    PQ_ENSURE(req.HasCmdGetOwnership());

    const TString& owner = req.GetCmdGetOwnership().GetOwner();
    if (owner.empty()) {
        ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::BAD_REQUEST,
            TStringBuilder() << "empty owner in CmdGetOwnership request");
        return;
    }
    PQ_ENSURE(pipeClient != TActorId());
    auto it = PipesInfo.find(pipeClient);
    if (it == PipesInfo.end()) { //do nothing. this could not be happen, just in tests
        ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::BAD_REQUEST,
            TStringBuilder() << "request via dead pipe");
        return;
    }

    it->second = TPipeInfo::ForOwner(partActor, owner, it->second.ServerActors);

    InitResponseBuilder(responseCookie, 1, COUNTER_LATENCY_PQ_GET_OWNERSHIP);
    THolder<TEvPQ::TEvChangeOwner> event = MakeHolder<TEvPQ::TEvChangeOwner>(responseCookie, owner, pipeClient, sender,
            req.GetCmdGetOwnership().GetForce(), req.GetCmdGetOwnership().GetRegisterIfNotExists());
    event->WriteSessionQuotaWaitTime = TDuration::MilliSeconds(Max<i64>(0, req.GetCmdGetOwnership().GetQuotaWaitTimeMs()));
    ctx.Send(partActor, event.Release(), 0, 0, std::move(traceId));
}


void TPersQueue::HandleReadRequest(
        const ui64 responseCookie, NWilson::TTraceId traceId, const TActorId& partActor,
        const NKikimrClient::TPersQueuePartitionRequest& req, const TActorContext& ctx,
        const TActorId& pipeClient, const TActorId& sender
) {
    PQ_ENSURE(req.HasCmdRead());

    auto cmd = req.GetCmdRead();
    if (!cmd.HasOffset()) {
        ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::BAD_REQUEST,
            TStringBuilder() << "no offset in read request: " << ToString(req).data());
    } else if (cmd.GetOffset() < 0) {
        ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::BAD_REQUEST,
            TStringBuilder() << "invalid offset in read request: " << ToString(req).data());
    } else if (!cmd.HasClientId()) {
        ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::BAD_REQUEST,
        TStringBuilder() << "no clientId in read request: " << ToString(req).data());
    } else if (cmd.HasCount() && cmd.GetCount() <= 0) {
        ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::BAD_REQUEST,
            TStringBuilder() << "invalid count in read request: " << ToString(req).data());
    } else if (cmd.HasBytes() && cmd.GetBytes() <= 0) {
        ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::BAD_REQUEST,
            TStringBuilder() << "invalid bytes in read request: " << ToString(req).data());
    } else if (cmd.HasTimeoutMs() && cmd.GetTimeoutMs() < 0) {
        ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::BAD_REQUEST,
            TStringBuilder() << "invalid timeout in read request: " << ToString(req).data());
    } else if (cmd.HasTimeoutMs() && cmd.GetTimeoutMs() > 120000) {
        ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::BAD_REQUEST,
            TStringBuilder() << "invalid timeout in read request, must be less than 120 secs: " << ToString(req).data());
    } else if (cmd.HasPartNo() && cmd.GetPartNo() < 0) {
        ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::BAD_REQUEST,
            TStringBuilder() << "invalid partNo in read request: " << ToString(req).data());
    } else if (cmd.HasMaxTimeLagMs() && cmd.GetMaxTimeLagMs() < 0) {
        ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::BAD_REQUEST,
            TStringBuilder() << "invalid maxTimeLagMs in read request: " << ToString(req).data());

    } else if (cmd.GetClientId() == NPQ::CLIENTID_COMPACTION_CONSUMER) {
        ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::BAD_REQUEST,
            TStringBuilder() << "cannot read with internal clinetId: " << cmd.GetClientId());
    } else {
        InitResponseBuilder(responseCookie, 1, COUNTER_LATENCY_PQ_READ);
        ui32 count = cmd.HasCount() ? cmd.GetCount() : Max<ui32>();
        ui32 bytes = Min<ui32>(MAX_BYTES, cmd.HasBytes() ? cmd.GetBytes() : MAX_BYTES);
        auto clientDC = cmd.HasClientDC() ? to_lower(cmd.GetClientDC()) : "unknown";
        clientDC.to_title();
        if (IsDirectReadCmd(cmd)) {
            auto pipeIter = PipesInfo.find(pipeClient);
            if (pipeIter.IsEnd()) {
                ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::READ_ERROR_NO_SESSION,
                           TStringBuilder() << "Read prepare request from unknown(old?) pipe: " << pipeClient.ToString());
                return;
            } else if (cmd.GetSessionId().empty()) {
                ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::READ_ERROR_NO_SESSION,
                           TStringBuilder() << "Read prepare request with empty session id");
                return;
            } else if (pipeIter->second.SessionId != cmd.GetSessionId()) {
                ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::READ_ERROR_NO_SESSION,
                           TStringBuilder() << "Read prepare request with unknown(old?) session id " << cmd.GetSessionId());
                return;
            }
        }

        THolder<TEvPQ::TEvRead> event =
            MakeHolder<TEvPQ::TEvRead>(responseCookie, cmd.GetOffset(), cmd.GetLastOffset(),
                                       cmd.HasPartNo() ? cmd.GetPartNo() : 0,
                                       count,
                                       cmd.HasSessionId() ? cmd.GetSessionId() : "",
                                       cmd.GetClientId(),
                                       cmd.HasTimeoutMs() ? cmd.GetTimeoutMs() : 0,
                                       bytes,
                                       cmd.GetReadToBlobEnd(),
                                       cmd.HasMaxTimeLagMs() ? cmd.GetMaxTimeLagMs() : 0,
                                       cmd.HasReadTimestampMs() ? cmd.GetReadTimestampMs() : 0,
                                       clientDC,
                                       cmd.GetExternalOperation(),
                                       pipeClient);
        event->ReadSessionActor = sender;

        ctx.Send(partActor, event.Release(), 0, 0, std::move(traceId));
    }
}

template<class TRequest>
bool ValidateDirectReadRequestBase(
        const TRequest& cmd, const THashMap<TActorId, TPersQueue::TPipeInfo>::iterator& pipeIter,
        TStringBuilder& error, TDirectReadKey& key
) {
    key = TDirectReadKey{cmd.GetSessionKey().GetSessionId(), cmd.GetSessionKey().GetPartitionSessionId(), cmd.GetDirectReadId()};
    if (key.SessionId.empty()) {
        error << "no session id in publish read request: ";
        return false;
    } else if (key.PartitionSessionId == 0) {
        error << "No or zero partition session id in publish read request: ";
        return false;
    } else if (key.ReadId == 0) {
        error << "No or zero ReadId in publish read request: ";
        return false;
    }
    if (pipeIter.IsEnd()) {
        error << "Read prepare request from unknown(old?) pipe";
        return false;
    } else if (pipeIter->second.SessionId != key.SessionId) {
        error << "Read prepare request with unknown(old?) session id " << key.SessionId;
        return false;
    }
    return true;
}

void TPersQueue::HandlePublishReadRequest(
        const ui64 responseCookie, NWilson::TTraceId traceId, const TActorId&,
        const NKikimrClient::TPersQueuePartitionRequest& req, const TActorContext& ctx,
        const TActorId& pipeClient, const TActorId&
) {
    auto cmd = req.GetCmdPublishRead();
    TDirectReadKey key;
    TStringBuilder error;

    if (!ValidateDirectReadRequestBase(cmd, PipesInfo.find(pipeClient), error, key)) {
        error << req.DebugString();
        return ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::BAD_REQUEST, error);
    }
    InitResponseBuilder(responseCookie, 1, COUNTER_LATENCY_PQ_PUBLISH_READ);
    THolder<TEvPQ::TEvProxyResponse> publishDoneEvent = MakeHolder<TEvPQ::TEvProxyResponse>(responseCookie, false);
    publishDoneEvent->Response->SetStatus(NMsgBusProxy::MSTATUS_OK);
    publishDoneEvent->Response->SetErrorCode(NPersQueue::NErrorCode::OK);

    auto* publishRes = publishDoneEvent->Response->MutablePartitionResponse()->MutableCmdPublishReadResult();
    publishRes->SetDirectReadId(key.ReadId);
    ctx.Send(SelfId(), publishDoneEvent.Release());

    LOG_D("Publish direct read id for session",
        {"readId", key.ReadId},
        {"sessionId", key.SessionId});
    ctx.Send(
            MakePQDReadCacheServiceActorId(),
            new TEvPQ::TEvPublishDirectRead(key, GetGeneration()),
            0, 0, std::move(traceId)
    );

}

void TPersQueue::HandleForgetReadRequest(
        const ui64 responseCookie, NWilson::TTraceId traceId, const TActorId& ,
        const NKikimrClient::TPersQueuePartitionRequest& req, const TActorContext& ctx,
        const TActorId& pipeClient, const TActorId&
) {
    auto cmd = req.GetCmdForgetRead();
    TDirectReadKey key;
    TStringBuilder error;
    if (!ValidateDirectReadRequestBase(cmd, PipesInfo.find(pipeClient), error, key)) {
        error << req.DebugString();
        return ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::BAD_REQUEST, error);
    }
    InitResponseBuilder(responseCookie, 1, COUNTER_LATENCY_PQ_FORGET_READ);
    THolder<TEvPQ::TEvProxyResponse> forgetDoneEvent = MakeHolder<TEvPQ::TEvProxyResponse>(responseCookie, false);
    forgetDoneEvent->Response->SetStatus(NMsgBusProxy::MSTATUS_OK);
    forgetDoneEvent->Response->SetErrorCode(NPersQueue::NErrorCode::OK);
    forgetDoneEvent->Response->MutablePartitionResponse()->MutableCmdForgetReadResult()->SetDirectReadId(key.ReadId);
    ctx.Send(SelfId(), forgetDoneEvent.Release());

    LOG_D("Forget direct read id for session",
        {"readId", key.ReadId},
        {"sessionId", key.SessionId});
    ctx.Send(
            MakePQDReadCacheServiceActorId(),
            new TEvPQ::TEvForgetDirectRead(key, GetGeneration()),
            0, 0, std::move(traceId)
    );

}

void TPersQueue::DestroySession(TPipeInfo& pipeInfo) {
    LOG_D("Destroy direct read session",
        {"sessionId", pipeInfo.SessionId});
    if (pipeInfo.SessionId.empty())
        return;
    ActorContext().Send(
            MakePQDReadCacheServiceActorId(),
            new TEvPQ::TEvDeregisterDirectReadSession(
                TReadSessionKey{pipeInfo.SessionId, pipeInfo.PartitionSessionId},
                GetGeneration()
            )
    );
    pipeInfo.SessionId = TString{};
}

TMaybe<TEvPQ::TEvRegisterMessageGroup::TBody> TPersQueue::MakeRegisterMessageGroup(
        const NKikimrClient::TPersQueuePartitionRequest::TCmdRegisterMessageGroup& cmd,
        NPersQueue::NErrorCode::EErrorCode& code, TString& error) const
{
    if (!cmd.HasId() || cmd.GetId().empty()) {
        code = NPersQueue::NErrorCode::BAD_REQUEST;
        error = "Empty Id";
        return Nothing();
    } else if (cmd.GetId().size() > MAX_SOURCE_ID_LENGTH) {
        code = NPersQueue::NErrorCode::BAD_REQUEST;
        error = "Too long Id";
        return Nothing();
    } else if (cmd.HasPartitionKeyRange() && !Config.PartitionKeySchemaSize()) {
        code = NPersQueue::NErrorCode::BAD_REQUEST;
        error = "Missing KeySchema";
        return Nothing();
    }

    TMaybe<NKikimrPQ::TPartitionKeyRange> keyRange;
    if (cmd.HasPartitionKeyRange()) {
        keyRange = cmd.GetPartitionKeyRange();
    }

    return TEvPQ::TEvRegisterMessageGroup::TBody(cmd.GetId(), std::move(keyRange), cmd.GetStartingSeqNo(), cmd.GetAfterSplit());
}

TMaybe<TEvPQ::TEvDeregisterMessageGroup::TBody> TPersQueue::MakeDeregisterMessageGroup(
        const NKikimrClient::TPersQueuePartitionRequest::TCmdDeregisterMessageGroup& cmd,
        NPersQueue::NErrorCode::EErrorCode& code, TString& error) const
{
    if (!cmd.HasId() || cmd.GetId().empty()) {
        code = NPersQueue::NErrorCode::BAD_REQUEST;
        error = "Empty Id";
        return Nothing();
    } else if (cmd.GetId().size() > MAX_SOURCE_ID_LENGTH) {
        code = NPersQueue::NErrorCode::BAD_REQUEST;
        error = "Too long Id";
        return Nothing();
    }

    return TEvPQ::TEvDeregisterMessageGroup::TBody(cmd.GetId());
}

void TPersQueue::HandleRegisterMessageGroupRequest(ui64 responseCookie, NWilson::TTraceId traceId, const TActorId& partActor,
    const NKikimrClient::TPersQueuePartitionRequest& req, const TActorContext& ctx)
{
    PQ_ENSURE(req.HasCmdRegisterMessageGroup());

    NPersQueue::NErrorCode::EErrorCode code;
    TString error;
    auto body = MakeRegisterMessageGroup(req.GetCmdRegisterMessageGroup(), code, error);

    if (!body) {
        return ReplyError(ctx, responseCookie, code, error);
    }

    InitResponseBuilder(responseCookie, 1, COUNTER_LATENCY_PQ_REGISTER_MESSAGE_GROUP);
    ctx.Send(partActor, new TEvPQ::TEvRegisterMessageGroup(responseCookie, std::move(body.GetRef())), 0, 0, std::move(traceId));
}

void TPersQueue::HandleDeregisterMessageGroupRequest(ui64 responseCookie, NWilson::TTraceId traceId, const TActorId& partActor,
    const NKikimrClient::TPersQueuePartitionRequest& req, const TActorContext& ctx)
{
    PQ_ENSURE(req.HasCmdDeregisterMessageGroup());

    NPersQueue::NErrorCode::EErrorCode code;
    TString error;
    auto body = MakeDeregisterMessageGroup(req.GetCmdDeregisterMessageGroup(), code, error);

    if (!body) {
        return ReplyError(ctx, responseCookie, code, error);
    }

    InitResponseBuilder(responseCookie, 1, COUNTER_LATENCY_PQ_DEREGISTER_MESSAGE_GROUP);
    ctx.Send(partActor, new TEvPQ::TEvDeregisterMessageGroup(responseCookie, std::move(body.GetRef())), 0, 0, std::move(traceId));
}

void TPersQueue::HandleUpdateReadMetricsRequest(ui64 responseCookie, NWilson::TTraceId traceId, const TActorId& partActor,
    const NKikimrClient::TPersQueuePartitionRequest& req, const TActorContext& ctx)
{
    AFL_VERIFY_DEBUG(req.HasCmdUpdateReadMetrics());

    if (!req.GetCmdUpdateReadMetrics().HasClientId()) {
        return ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::BAD_REQUEST, "source_id is required");
    }

    auto clientId = req.GetCmdUpdateReadMetrics().GetClientId();
    TDuration inFlightLimitReachedDuration = TDuration::Zero();
    if (req.GetCmdUpdateReadMetrics().HasInFlightLimitReachedDurationMs()) {
        inFlightLimitReachedDuration = TDuration::MilliSeconds(req.GetCmdUpdateReadMetrics().GetInFlightLimitReachedDurationMs());
    }
    ctx.Send(partActor, new TEvPQ::TEvUpdateReadMetrics(clientId, inFlightLimitReachedDuration), 0, 0, std::move(traceId));
}

void TPersQueue::HandleSplitMessageGroupRequest(ui64 responseCookie, NWilson::TTraceId traceId, const TActorId& partActor,
    const NKikimrClient::TPersQueuePartitionRequest& req, const TActorContext& ctx)
{
    PQ_ENSURE(req.HasCmdSplitMessageGroup());
    const auto& cmd = req.GetCmdSplitMessageGroup();

    NPersQueue::NErrorCode::EErrorCode code;
    TString error;

    TVector<TEvPQ::TEvDeregisterMessageGroup::TBody> deregistrations;
    for (const auto& group : cmd.GetDeregisterGroups()) {
        auto body = MakeDeregisterMessageGroup(group, code, error);
        if (!body) {
            return ReplyError(ctx, responseCookie, code, error);
        }

        deregistrations.push_back(std::move(body.GetRef()));
    }

    TVector<TEvPQ::TEvRegisterMessageGroup::TBody> registrations;
    for (const auto& group : cmd.GetRegisterGroups()) {
        if (group.GetAfterSplit()) {
            return ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::BAD_REQUEST, "AfterSplit cannot be set");
        }

        auto body = MakeRegisterMessageGroup(group, code, error);
        if (!body) {
            return ReplyError(ctx, responseCookie, code, error);
        }

        registrations.push_back(std::move(body.GetRef()));
    }

    InitResponseBuilder(responseCookie, 1, COUNTER_LATENCY_PQ_SPLIT_MESSAGE_GROUP);
    ctx.Send(partActor, new TEvPQ::TEvSplitMessageGroup(responseCookie, std::move(deregistrations), std::move(registrations)), 0, 0, std::move(traceId));
}

void TPersQueue::HandleEmitHeartbeatRequest(ui64 responseCookie, NWilson::TTraceId traceId, const TActorId& partActor,
    const NKikimrClient::TPersQueuePartitionRequest& req, const TActorContext& ctx)
{
    PQ_ENSURE(req.HasCmdEmitHeartbeat());
    const auto& cmd = req.GetCmdEmitHeartbeat();

    if (!cmd.HasHeartbeat()) {
        return ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::BAD_REQUEST, "no Heartbeat");
    }
    if (cmd.GetHeartbeat().GetData().empty()) {
        return ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::BAD_REQUEST, "empty Heartbeat");
    }
    if (cmd.GetHeartbeat().GetData().size() > MAX_HEARTBEAT_SIZE) {
        return ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::BAD_REQUEST, "Too big Heartbeat");
    }

    InitResponseBuilder(responseCookie, 1, COUNTER_LATENCY_PQ_WRITE);
    ctx.Send(partActor, new TEvPQ::TEvEmitHeartbeat(responseCookie, THeartbeat::Parse(cmd.GetHeartbeat())), 0, 0, std::move(traceId));
}

const TPartitionInfo& TPersQueue::GetPartitionInfo(const NKikimrClient::TPersQueuePartitionRequest& req) const
{
    PQ_ENSURE(req.HasWriteId());

    const TWriteId writeId = GetWriteId(req);
    ui32 originalPartitionId = req.GetPartition();

    PQ_ENSURE(TxWrites.contains(writeId) && TxWrites.at(writeId).Partitions.contains(originalPartitionId),
        {"writeId", writeId},
        {"partitionId", originalPartitionId});

    const TPartitionId& partitionId = TxWrites.at(writeId).Partitions.at(originalPartitionId);
    PQ_ENSURE(Partitions.contains(partitionId));
    const TPartitionInfo& partition = Partitions.at(partitionId);
    PQ_ENSURE(partition.InitDone);

    return partition;
}

void TPersQueue::HandleGetOwnershipRequestForSupportivePartition(const ui64 responseCookie,
                                                                 NWilson::TTraceId traceId,
                                                                 const NKikimrClient::TPersQueuePartitionRequest& req,
                                                                 const TActorId& sender,
                                                                 const TActorContext& ctx)
{
    const TPartitionInfo& partition = GetPartitionInfo(req);
    const TActorId& actorId = partition.Actor;
    TActorId pipeClient = ActorIdFromProto(req.GetPipeClient());

    HandleGetOwnershipRequest(responseCookie, std::move(traceId), actorId, req, ctx, pipeClient, sender);
}

void TPersQueue::HandleReserveBytesRequestForSupportivePartition(const ui64 responseCookie,
                                                                 NWilson::TTraceId traceId,
                                                                 const NKikimrClient::TPersQueuePartitionRequest& req,
                                                                 const TActorId& sender,
                                                                 const TActorContext& ctx)
{
    const TPartitionInfo& partition = GetPartitionInfo(req);
    const TActorId& actorId = partition.Actor;
    TActorId pipeClient = ActorIdFromProto(req.GetPipeClient());

    HandleReserveBytesRequest(responseCookie, std::move(traceId), actorId, req, ctx, pipeClient, sender);
}

void TPersQueue::HandleWriteRequestForSupportivePartition(const ui64 responseCookie,
                                                          NWilson::TTraceId traceId,
                                                          const NKikimrClient::TPersQueuePartitionRequest& req,
                                                          const TActorContext& ctx)
{
    PQ_ENSURE(req.HasWriteId());

    const TPartitionInfo& partition = GetPartitionInfo(req);
    const TActorId& actorId = partition.Actor;

    HandleWriteRequest(responseCookie, std::move(traceId), actorId, req, ctx);
}

void TPersQueue::HandleAbortDeferredStagingRequest(const ui64 responseCookie,
                                                   NWilson::TTraceId /* traceId */,
                                                   const NKikimrClient::TPersQueuePartitionRequest& req,
                                                   const TActorContext& ctx)
{
    PQ_ENSURE(req.HasWriteId());
    const TWriteId writeId = GetWriteId(req);
    if (!writeId.IsDeferredPublicationApiTransaction()) {
        ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::BAD_REQUEST,
                   "CmdAbortDeferredStaging requires deferred publication WriteId");
        return;
    }

    const ui32 originalPartitionId = req.GetPartition();
    if (TxWrites.contains(writeId)) {
        TTxWriteInfo& writeInfo = TxWrites.at(writeId);
        if (writeInfo.Partitions.contains(originalPartitionId) && !writeInfo.Deleting) {
            LOG_D("Abort deferred staging",
                {"writeId", writeId},
                {"partition", originalPartitionId},
            );
            BeginDeletePartitions(writeId, writeInfo);
            TxWritesChanged = true;
            TryWriteTxs(ctx);
        }
    }

    InitResponseBuilder(responseCookie, 1, COUNTER_LATENCY_PQ_GET_OWNERSHIP);
    auto fakeResponse = MakeHolder<TEvPQ::TEvProxyResponse>(responseCookie, false);
    auto& record = *fakeResponse->Response;
    record.SetStatus(NMsgBusProxy::MSTATUS_OK);
    record.MutablePartitionResponse()->MutableCmdAbortDeferredStagingResult();
    ctx.Send(SelfId(), fakeResponse.Release());
}

void TPersQueue::HandleEventForSupportivePartition(const ui64 responseCookie,
                                                   NWilson::TTraceId traceId,
                                                   const NKikimrClient::TPersQueuePartitionRequest& req,
                                                   const TActorId& sender,
                                                   const TActorContext& ctx)
{
    if (req.HasCmdGetOwnership()) {
        HandleGetOwnershipRequestForSupportivePartition(responseCookie, std::move(traceId), req, sender, ctx);
    } else if (req.HasCmdReserveBytes()) {
        HandleReserveBytesRequestForSupportivePartition(responseCookie, std::move(traceId), req, sender, ctx);
    } else if (req.CmdWriteSize()) {
        HandleWriteRequestForSupportivePartition(responseCookie, std::move(traceId), req, ctx);
    } else if (req.HasCmdAbortDeferredStaging()) {
        HandleAbortDeferredStagingRequest(responseCookie, std::move(traceId), req, ctx);
    } else {
        ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::BAD_REQUEST,
                   "CmdGetOwnership, CmdReserveBytes, CmdWrite or CmdAbortDeferredStaging expected");
    }
}

void TPersQueue::HandleEventForSupportivePartition(const ui64 responseCookie,
                                                   TEvPersQueue::TEvRequest::TPtr& event,
                                                   const TActorId& sender,
                                                   const TActorContext& ctx)
{
    const NKikimrClient::TPersQueuePartitionRequest& req =
        event->Get()->Record.GetPartitionRequest();

    PQ_ENSURE(req.HasWriteId());

    bool isValid =
        req.HasCmdGetOwnership()
        || req.HasCmdReserveBytes()
        || req.CmdWriteSize()
        || req.HasCmdAbortDeferredStaging()
        ;
    if (!isValid) {
        ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::BAD_REQUEST,
                   "CmdGetOwnership, CmdReserveBytes, CmdWrite or CmdAbortDeferredStaging expected");
        return;
    }

    if (req.HasCmdAbortDeferredStaging()) {
        HandleAbortDeferredStagingRequest(responseCookie, std::move(event->TraceId), req, ctx);
        return;
    }

    const TWriteId writeId = GetWriteId(req);
    ui32 originalPartitionId = req.GetPartition();
    if (writeId.IsKafkaApiTransaction() && TxWrites.contains(writeId) && TxWrites.at(writeId).Deleting) {
        // This branch happens when previous Kafka transaction has committed and we receive write for next one
        // after PQ has deleted supportive partition and before it has deleted writeId from TxWrites (tx has not transaitioned to DELETED state)
        LOG_D("GetOwnership request for the next Kafka transaction while previous is being deleted. Saving it till the complete delete of the previous tx.");
        KafkaNextTransactionRequests[writeId.GetKafkaProducerInstanceId()].push_back(event);
        return;
    } else if (TxWrites.contains(writeId) && TxWrites.at(writeId).Partitions.contains(originalPartitionId)) {
        //
        // - вспомогательная партиция уже существует
        // - если партиция инициализирована, то
        // -     отправить ей сообщение
        // - иначе
        // -     добавить сообщение в очередь для партиции
        //
        const TTxWriteInfo& writeInfo = TxWrites.at(writeId);
        if (writeInfo.TxId.Defined() && writeId.IsTopicApiTransaction()) {
            ReplyError(ctx,
                       responseCookie,
                       NPersQueue::NErrorCode::BAD_REQUEST,
                       "it is forbidden to write after a commit");
            return;
        } else if (writeInfo.TxId.Defined() && writeId.IsKafkaApiTransaction()) {
            // This branch happens when previous Kafka transaction has committed and we receive write for next one
            // before PQ has deleted supportive partition for previous transaction
            LOG_D("GetOwnership request for the next Kafka transaction while previous is being deleted. Saving it till the complete delete of the previous tx.");
            KafkaNextTransactionRequests[writeId.GetKafkaProducerInstanceId()].push_back(event);
            return;
        }

        const TPartitionId& partitionId = writeInfo.Partitions.at(originalPartitionId);
        PQ_ENSURE(Partitions.contains(partitionId));
        TPartitionInfo& partition = Partitions.at(partitionId);

        if (partition.InitDone) {
            HandleEventForSupportivePartition(responseCookie, std::move(event->TraceId), req, sender, ctx);
        } else {
            partition.PendingRequests.emplace_back(responseCookie,
                                                   std::shared_ptr<TEvPersQueue::TEvRequest>(event->Release().Release()),
                                                   sender);
        }
    } else {
        if (!req.GetNeedSupportivePartition()) {
            // missing supportivce partition in kafka transaction means that we already committed and deleted transaction for current producerId + producerEpoch
            NPersQueue::NErrorCode::EErrorCode errorCode = writeId.IsKafkaApiTransaction() ?
                NPersQueue::NErrorCode::KAFKA_TRANSACTION_MISSING_SUPPORTIVE_PARTITION :
                NPersQueue::NErrorCode::PRECONDITION_FAILED;
            TString error = writeId.IsKafkaApiTransaction() ?
                "Kafka transaction and there is no supportive partition for current producerId and producerEpoch. It means GetOwnership request was not called from TPartitionWriter" :
                "lost messages";

            ReplyError(ctx,
                       responseCookie,
                       errorCode,
                       error);
            return;
        }

        //
        // этап 1:
        // - создать запись в TxWrites
        // - создать вспомогательную партицию
        // - добавить сообщение в очередь для партиции
        // - отправить на запись
        //
        // этап 2:
        // - после записи запустить актор партиции
        //
        // этап 3:
        // - когда партиция будет готова отправить ей накопленные сообщения
        //
        TTxWriteInfo& writeInfo = TxWrites[writeId];
        TPartitionId partitionId(originalPartitionId, writeId, NextSupportivePartitionId++);
        LOG_I("Partition for WriteId",
            {"partitionId", partitionId},
            {"writeId", writeId});

        writeInfo.Partitions.emplace(originalPartitionId, partitionId);
        TxWritesChanged = true;
        AddSupportivePartition(partitionId);

        PQ_ENSURE(Partitions.contains(partitionId));

        TPartitionInfo& partition = Partitions.at(partitionId);
        partition.PendingRequests.emplace_back(responseCookie,
                                               std::shared_ptr<TEvPersQueue::TEvRequest>(event->Release().Release()),
                                               sender);

        if (writeId.IsTopicApiTransaction() && writeInfo.LongTxSubscriptionStatus == NKikimrLongTxService::TEvLockStatus::STATUS_UNSPECIFIED) {
            SubscribeWriteId(writeId, ctx);
        }

        if (writeId.IsKafkaApiTransaction()) {
            writeInfo.KafkaTransaction = true;
            writeInfo.CreatedAt = TAppData::TimeProvider->Now();
        }

        TryWriteTxs(ctx);
    }
}

void TPersQueue::Handle(TEvPersQueue::TEvRequest::TPtr& ev, const TActorContext& ctx)
{
    NKikimrClient::TPersQueueRequest& request = ev->Get()->Record;
    TString s = request.HasRequestId() ? request.GetRequestId() : "<none>";
    ui32 p = request.HasPartitionRequest() && request.GetPartitionRequest().HasPartition() ? request.GetPartitionRequest().GetPartition() : 0;
    ui64 m = request.HasPartitionRequest() && request.GetPartitionRequest().HasMessageNo() ? request.GetPartitionRequest().GetMessageNo() : 0;
    TMaybe<ui64> c;
    if (request.HasPartitionRequest() && request.GetPartitionRequest().HasCookie())
        c = request.GetPartitionRequest().GetCookie();
    TAutoPtr<TResponseBuilder> ans;
    ui64 responseCookie = ++NextResponseCookie;

    auto& req = request.GetPartitionRequest();
    TActorId pipeClient = ActorIdFromProto(req.GetPipeClient());

    if (request.GetPartitionRequest().HasCmdRead() && s != TMP_REQUEST_MARKER) {
        auto pipeIter = PipesInfo.find(pipeClient);
        TDirectReadKey directKey{};
        if (!pipeIter.IsEnd()) {
            directKey.SessionId = pipeIter->second.SessionId;
            directKey.PartitionSessionId = pipeIter->second.PartitionSessionId;
        }
        TActorId rr = ctx.RegisterWithSameMailbox(CreateReadProxy(
            ev->Sender, TabletID(), ctx.SelfID, GetGeneration(), directKey, request, BatchProcessorActor));
        ans = CreateResponseProxy(rr, TopicName, p, m, s, c, ResourceMetrics, ctx);
    } else {
        ans = CreateResponseProxy(ev->Sender, TopicName, p, m, s, c, ResourceMetrics, ctx);
    }

    ResponseProxy[responseCookie] = ans;
    Counters->Simple()[COUNTER_PQ_TABLET_INFLIGHT].Set(ResponseProxy.size());

    if (!ConfigInited) {
        ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::INITIALIZING, "tablet is not ready");
        return;
    }

    if (TabletState == NKikimrPQ::EDropped) {
        ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::TABLET_IS_DROPPED, "tablet is dropped");
        return;
    }

    if (!request.HasPartitionRequest()) {
        ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::BAD_REQUEST, "no partition request");
        return;
    }


    if (!req.HasPartition()) {
        ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::BAD_REQUEST, "no partition number");
        return;
    }

    TPartitionId partition(req.GetPartition());
    auto it = Partitions.find(partition);

    LOG_D("Got client message batch for topic partition",
        {"topic", (TopicConverter ? TopicConverter->GetClientsideName() : "Undefined")},
        {"partition", partition});

    if (it == Partitions.end()) {
        ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::WRONG_PARTITION_NUMBER,
            TStringBuilder() << "wrong partition number " << partition);
        return;
    }

    if (!it->second.InitDone) {
        ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::INITIALIZING,
            TStringBuilder() << "partition " << partition << " is not ready");
        return;
    }

    ui32 count = req.HasCmdGetMaxSeqNo()
        + req.HasCmdDeleteSession()
        + req.HasCmdCreateSession()
        + req.HasCmdSetClientOffset()
        + req.HasCmdGetClientOffset()
        + req.HasCmdRead()
        + req.HasCmdGetOwnership()
        + (req.CmdWriteSize() > 0 ? 1 : 0)
        + req.HasCmdReserveBytes()
        + req.HasCmdUpdateWriteTimestamp()
        + req.HasCmdRegisterMessageGroup()
        + req.HasCmdDeregisterMessageGroup()
        + req.HasCmdSplitMessageGroup()
        + req.HasCmdPublishRead()
        + req.HasCmdForgetRead()
        + req.HasCmdUpdateReadMetrics()
        + req.HasCmdAbortDeferredStaging()
        + req.HasCmdEmitHeartbeat();

    if (count != 1) {
        ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::BAD_REQUEST,
            TStringBuilder() << "multiple commands in request: " << count);
        return;
    }

    // Enforce the topic mode for reads and writes, including late writes and
    // protocols without an earlier check (e.g. kafka_proxy).
    // MLP consumer operations fetch and enrich messages through CmdRead.
    // Those reads do not write and stay allowed in unavailable/prohibited mode.
    const bool mlpRead = req.HasCmdRead() && [&] {
        const auto* consumer = GetConsumer(Config, req.GetCmdRead().GetClientId());
        return consumer && consumer->GetType() == NKikimrPQ::TPQTabletConfig::CONSUMER_TYPE_MLP;
    }();
    if (req.CmdWriteSize() > 0 || (req.HasCmdRead() && !mlpRead)) {
        if (const auto error = GetWriteModeError(Config)) {
            ReplyError(ctx, responseCookie, error->Code, error->Reason, /*closeSession=*/true);
            return;
        }
    }

    if (IsTopicMutateDisabled(ctx)
        && (req.CmdWriteSize() > 0 || req.HasCmdEmitHeartbeat()))
    {
        ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::ERROR,
                   "Topic mutations are temporarily disabled");
        return;
    }

    if (req.HasCmdSetClientOffset()
        && IsConsumerOffsetCommitDisabled(req.GetCmdSetClientOffset().GetClientId(), ctx)) {
        ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::BAD_REQUEST,
                   "Commits for consumer are disabled");
        return;
    }

    if (const auto error = GetWriteModeError(Config);
        (IsTopicMutateDisabled(ctx) || error)
        && req.HasCmdSetClientOffset())
    {
        const auto* consumer = GetConsumer(Config, req.GetCmdSetClientOffset().GetClientId());
        if (!consumer || consumer->GetType() != NKikimrPQ::TPQTabletConfig::CONSUMER_TYPE_REPLICATION) {
            ReplyError(ctx, responseCookie, error ? error->Code : NPersQueue::NErrorCode::ERROR,
                       error ? error->Reason : "Topic mutations are temporarily disabled", /*closeSession=*/error.has_value());
            return;
        }
    }

    const bool clientWrite = (req.CmdWriteSize() > 0 || req.HasCmdEmitHeartbeat()) && !ev->Get()->FromMirrorer
        && !(DatabaseReadOnly.GetCdcTopic() && req.GetFromCdc());
    const bool clientCommit = req.HasCmdSetClientOffset() && !ev->Get()->FromMirrorer
        && !IsDatabaseReadOnlyCommitAllowed(req.GetCmdSetClientOffset().GetClientId(), req.GetKafkaApi());
    if ((DatabaseReadOnly.GetReadOnly() || (DatabaseReadOnlyPending && DatabaseReadOnlyPending->GetReadOnly()))
        && (clientWrite || clientCommit)) {
        ReplyError(ctx, responseCookie, NPersQueue::NErrorCode::PRECONDITION_FAILED,
                   "Client modifications are disabled by READ_ONLY", true);
        return;
    }
    if (clientWrite || clientCommit) {
        ClientMutationCookies.insert(responseCookie);
    }

    if (req.HasWriteId()) {
        HandleEventForSupportivePartition(responseCookie, ev, ev->Sender, ctx);
        return;
    }

    const TActorId& partActor = it->second.Actor;
    if (req.HasCmdGetMaxSeqNo()) {
        HandleGetMaxSeqNoRequest(responseCookie, NWilson::TTraceId(ev->TraceId), partActor, req, ctx);
    } else if (req.HasCmdDeleteSession()) {
        HandleDeleteSessionRequest(responseCookie, NWilson::TTraceId(ev->TraceId), partActor, req, ctx, pipeClient, ev->Sender);
    } else if (req.HasCmdCreateSession()) {
        HandleCreateSessionRequest(responseCookie, NWilson::TTraceId(ev->TraceId), partActor, req, ctx, pipeClient, ev->Sender);
    } else if (req.HasCmdSetClientOffset()) {
        HandleSetClientOffsetRequest(responseCookie, NWilson::TTraceId(ev->TraceId), partActor, req, ctx);
    } else if (req.HasCmdGetClientOffset()) {
        HandleGetClientOffsetRequest(responseCookie, NWilson::TTraceId(ev->TraceId), partActor, req, ctx);
    } else if (req.CmdWriteSize()) {
        const auto mirrorer = ev->Get()->FromMirrorer ? ev->Sender : TActorId{};
        HandleWriteRequest(responseCookie, NWilson::TTraceId(ev->TraceId), partActor, req, ctx, mirrorer);
    } else if (req.HasCmdUpdateWriteTimestamp()) {
        HandleUpdateWriteTimestampRequest(responseCookie, NWilson::TTraceId(ev->TraceId), partActor, req, ctx);
    } else if (req.HasCmdRead()) {
        HandleReadRequest(responseCookie, NWilson::TTraceId(ev->TraceId), partActor, req, ctx, pipeClient, ev->Sender);
    } else if (req.HasCmdPublishRead()) {
        HandlePublishReadRequest(responseCookie, NWilson::TTraceId(ev->TraceId), partActor, req, ctx, pipeClient, ev->Sender);
    } else if (req.HasCmdForgetRead()) {
        HandleForgetReadRequest(responseCookie, NWilson::TTraceId(ev->TraceId), partActor, req, ctx, pipeClient, ev->Sender);
    } else if (req.HasCmdGetOwnership()) {
        HandleGetOwnershipRequest(responseCookie, NWilson::TTraceId(ev->TraceId), partActor, req, ctx, pipeClient, ev->Sender);
    } else if (req.HasCmdReserveBytes()) {
        HandleReserveBytesRequest(responseCookie, NWilson::TTraceId(ev->TraceId), partActor, req, ctx, pipeClient, ev->Sender);
    } else if (req.HasCmdRegisterMessageGroup()) {
        HandleRegisterMessageGroupRequest(responseCookie, NWilson::TTraceId(ev->TraceId), partActor, req, ctx);
    } else if (req.HasCmdDeregisterMessageGroup()) {
        HandleDeregisterMessageGroupRequest(responseCookie, NWilson::TTraceId(ev->TraceId), partActor, req, ctx);
    } else if (req.HasCmdSplitMessageGroup()) {
        HandleSplitMessageGroupRequest(responseCookie, NWilson::TTraceId(ev->TraceId), partActor, req, ctx);
    } else if (req.HasCmdUpdateReadMetrics()) {
        HandleUpdateReadMetricsRequest(responseCookie, NWilson::TTraceId(ev->TraceId), partActor, req, ctx);
    } else if (req.HasCmdEmitHeartbeat()) {
        HandleEmitHeartbeatRequest(responseCookie, NWilson::TTraceId(ev->TraceId), partActor, req, ctx);
    } else {
        PQ_LOG_ERROR_AND_DIE("unknown or empty command");
        return;
    }
}

void TPersQueue::Handle(TEvTabletPipe::TEvServerConnected::TPtr& ev, const TActorContext&)
{
    LOG_T("Handle TEvTabletPipe::TEvServerConnected");

    auto it = PipesInfo.insert({ev->Get()->ClientId, {}}).first;
    it->second.ServerActors++;
    LOG_D("Server connected, pipe now have active actors on pipe",
        {"clientId", ev->Get()->ClientId},
        {"serverActors", it->second.ServerActors});

    Counters->Simple()[COUNTER_PQ_TABLET_OPENED_PIPES] = PipesInfo.size();
}


void TPersQueue::Handle(TEvTabletPipe::TEvServerDisconnected::TPtr& ev, const TActorContext& ctx)
{
    LOG_T("Handle TEvTabletPipe::TEvServerDisconnected");

    //inform partition if needed;
    auto it = PipesInfo.find(ev->Get()->ClientId);
    if (it != PipesInfo.end()) {
        if(--(it->second.ServerActors) > 0) {
            return;
        }
        if (it->second.PartActor != TActorId()) {
            ctx.Send(it->second.PartActor, new TEvPQ::TEvPipeDisconnected(
                    it->second.Owner, it->first
            ));
        }
        if (!it->second.SessionId.empty()) {
            DestroySession(it->second);
        }
        LOG_D("Server disconnected, pipe destroyed",
            {"clientId", ev->Get()->ClientId});
        PipesInfo.erase(it);
        Counters->Simple()[COUNTER_PQ_TABLET_OPENED_PIPES] = PipesInfo.size();
    }
}

void TPersQueue::Handle(TEvTabletPipe::TEvClientConnected::TPtr& ev, const TActorContext& ctx)
{
    LOG_D("Handle TEvTabletPipe::TEvClientConnected");

    PQ_ENSURE(ev->Get()->Leader,
        {"description", TStringBuilder() << "Unexpectedly connected to follower of tablet " << ev->Get()->TabletId});

    if (PipeClientCache->OnConnect(ev)) {
        LOG_D("Connected to tablet",
            {"peerTabletId", ev->Get()->TabletId});
        return;
    }

    if (ev->Get()->Dead) {
        AckReadSetsToTablet(ev->Get()->TabletId, ctx);
        return;
    }

    RestartPipe(ev->Get()->TabletId, ctx);
}

void TPersQueue::AckReadSetsToTablet(ui64 tabletId, const TActorContext& ctx)
{
    THashSet<TDistributedTransaction*> txs;
    TVector<std::pair<ui64, ui64>> bindings;



    for (ui64 txId : GetBindedTxs(tabletId)) {
        LOG_I("Assume tablet dead, sending read set acks for tx",
            {"peerTabletId", tabletId},
            {"txId", txId});

        auto* tx = GetTransaction(ctx, txId);
        if (!tx) {
            continue;
        }

        tx->OnReadSetAck(tabletId);
        tx->UnbindMsgsFromPipe(tabletId);

        bindings.emplace_back(tabletId, tx->TxId);

        txs.insert(tx);
    }

    if (txs.empty()) {
        return;
    }

    for (const auto& [tabletId, txId] : bindings) {
        UnbindTxFromPipe(tabletId, txId);
    }

    for (auto* tx : txs) {
        TryExecuteTxs(ctx, *tx);
    }

    TryWriteTxs(ctx);
}

void TPersQueue::Handle(TEvTabletPipe::TEvClientDestroyed::TPtr& ev, const TActorContext& ctx)
{
    LOG_D("Handle TEvTabletPipe::TEvClientDestroyed");
    LOG_D("Client pipe to tablet is reset",
        {"peerTabletId", ev->Get()->TabletId});

    PipeClientCache->OnDisconnect(ev);

    RestartPipe(ev->Get()->TabletId, ctx);
}

void TPersQueue::RestartPipe(ui64 tabletId, const TActorContext& ctx)
{
    for (ui64 txId : GetBindedTxs(tabletId)) {
        auto* tx = GetTransaction(ctx, txId);
        if (!tx) {
            continue;
        }

        for (const auto& message : tx->GetBindedMsgs(tabletId)) {
            auto event = std::make_unique<TEvTxProcessing::TEvReadSet>();
            event->Record = message;
            PipeClientCache->Send(ctx, tabletId, event.release());
        }
    }
}

void TPersQueue::HandleDie(const TActorContext& ctx)
{
    MeteringSink.MayFlushForcibly(ctx.Now());

    for (const auto& p : Partitions) {
        ctx.Send(p.second.Actor, new TEvents::TEvPoisonPill());
    }
    ctx.Send(CacheActor, new TEvents::TEvPoisonPill());
    ctx.Send(BatchProcessorActor, new TEvents::TEvPoisonPill());

    for (auto& pipe : PipesInfo) {
        if (!pipe.second.SessionId.empty()) {
            DestroySession(pipe.second);
        }
    }
    for (const auto& p : ResponseProxy) {
        THolder<TEvPQ::TEvError> ev = MakeHolder<TEvPQ::TEvError>(NPersQueue::NErrorCode::INITIALIZING, "tablet will be restarted right now", p.first);
        bool res = p.second->HandleError(ev.Get(), ctx);
        PQ_ENSURE(res);
    }
    ResponseProxy.clear();

    StopWatchingTenantPathId(ctx);
    MediatorTimeCastUnregisterTablet(ctx);

    NKeyValue::TKeyValueFlat::HandleDie(ctx);
}

void TPersQueue::InitPipeClientCache()
{
    PipeClientCacheConfig = MakeIntrusive<NTabletPipe::TBoundedClientCacheConfig>();
    PipeClientCacheConfig->ClientPoolLimit = 2000;

    PipeClientCache.Reset(NTabletPipe::CreateBoundedClientCache(PipeClientCacheConfig, GetPipeClientConfig()));
}

TPersQueue::TPersQueue(const TActorId& tablet, TTabletStorageInfo *info)
    : TKeyValueFlat(tablet, info)
    , TLogPrefix(NKikimrServices::PQ_TX)
    , ConfigInited(false)
    , PartitionsInited(0)
    , OriginalPartitionsCount(0)
    , TabletState(NKikimrPQ::ENormal)
    , NextResponseCookie(0)
    , ResourceMetrics(nullptr)
{
    // Override to persqueue activity type
    SetActivityType(ActorActivityType());

    InitPipeClientCache();

    typedef TProtobufTabletCounters<
        NKeyValue::ESimpleCounters_descriptor,
        NKeyValue::ECumulativeCounters_descriptor,
        NKeyValue::EPercentileCounters_descriptor,
        NKeyValue::ETxTypes_descriptor> TKeyValueCounters;
    typedef TAppProtobufTabletCounters<
        ESimpleCounters_descriptor,
        ECumulativeCounters_descriptor,
        EPercentileCounters_descriptor> TPersQueueCounters;
    typedef TProtobufTabletCountersPair<TKeyValueCounters, TPersQueueCounters> TCounters;

    TAutoPtr<TCounters> counters(new TCounters());
    Counters.reset(counters->GetSecondTabletCounters().Release());

    State.SetupTabletCounters(counters->GetFirstTabletCounters().Release()); //FirstTabletCounters is of good type and contains all counters
    State.Clear();
}

void TPersQueue::CreatedHook(const TActorContext& ctx)
{
    IsServerless = AppData(ctx)->FeatureFlags.GetEnableDbCounters(); //TODO: find out it via describe
    CacheActor = ctx.RegisterWithSameMailbox(new TPQCacheProxy(ctx.SelfID, TabletID()));
    BatchProcessorActor = ctx.Register(NBatching::CreateBatchProcessor(TabletID(), ctx.SelfID));

    SamplingControl = AppData(ctx)->TracingConfigurator->GetControl();

    ctx.Send(GetNameserviceActorId(), new TEvInterconnect::TEvGetNode(ctx.SelfID.NodeId()));
    InitProcessingParams(ctx);
}

void TPersQueue::StartWatchingTenantPathId(const TActorContext& ctx)
{
    ctx.Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvWatchPathId(Info()->TenantPathId));
}

void TPersQueue::StopWatchingTenantPathId(const TActorContext& ctx)
{
    ctx.Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvWatchRemove());
}

void TPersQueue::Handle(TEvTxProxySchemeCache::TEvWatchNotifyUpdated::TPtr& ev, const TActorContext& ctx)
{
    const auto& result = ev->Get()->Result;
    ProcessingParams = result->GetPathDescription().GetDomainDescription().GetProcessingParams();

    InitMediatorTimeCast(ctx);
}

void TPersQueue::MediatorTimeCastRegisterTablet(const TActorContext& ctx)
{
    PQ_ENSURE(ProcessingParams);
    ctx.Send(MakeMediatorTimecastProxyID(),
             new TEvMediatorTimecast::TEvRegisterTablet(TabletID(), *ProcessingParams));
}

void TPersQueue::MediatorTimeCastUnregisterTablet(const TActorContext& ctx)
{
    ctx.Send(MakeMediatorTimecastProxyID(),
             new TEvMediatorTimecast::TEvUnregisterTablet(TabletID()));
}

void TPersQueue::Handle(TEvMediatorTimecast::TEvRegisterTabletResult::TPtr& ev, const TActorContext& ctx)
{
    const auto* message = ev->Get();
    PQ_ENSURE(message->TabletId == TabletID());

    MediatorTimeCastEntry = message->Entry;
    PQ_ENSURE(MediatorTimeCastEntry);

    LOG_D("Registered with mediator time cast");

    TryWriteTxs(ctx);
}

void TPersQueue::Handle(TEvInterconnect::TEvNodeInfo::TPtr& ev, const TActorContext& ctx)
{
    LOG_D("Handle TEvInterconnect::TEvNodeInfo");

    PQ_ENSURE(ev->Get()->Node);
    DCId = ev->Get()->Node->Location.GetDataCenterId();
    ResourceMetrics = Executor()->GetResourceMetrics();

    THolder<TEvKeyValue::TEvRequest> request(new TEvKeyValue::TEvRequest);
    request->Record.SetCookie(READ_CONFIG_COOKIE);

    request->Record.AddCmdRead()->SetKey(KeyConfig());
    request->Record.AddCmdRead()->SetKey(KeyState());
    request->Record.AddCmdRead()->SetKey(KeyTxInfo());
    request->Record.AddCmdRead()->SetKey("_database_read_only");

    request->Record.MutableCmdSetExecutorFastLogPolicy()
                ->SetIsAllowed(AppData(ctx)->PQConfig.GetTactic() == NKikimrClient::TKeyValueRequest::MIN_LATENCY);
    ctx.Send(ctx.SelfID, request.Release());

    ctx.Schedule(TDuration::Seconds(5), new TEvents::TEvWakeup());
}

void TPersQueue::AddCmdReadTransactionRange(TEvKeyValue::TEvRequest& request,
                                            const TString& fromKey, bool includeFrom)
{
    auto cmd = request.Record.AddCmdReadRange();
    cmd->MutableRange()->SetFrom(fromKey);
    cmd->MutableRange()->SetIncludeFrom(includeFrom);
    cmd->MutableRange()->SetTo(GetTxKey(Max<ui64>()));
    cmd->MutableRange()->SetIncludeTo(true);
    cmd->SetIncludeData(true);

    LOG_D("Transactions request. From To",
        {"rangeFrom", cmd->MutableRange()->GetFrom()},
        {"rangeTo", cmd->MutableRange()->GetTo()});
}

void TPersQueue::HandleWakeup(const TActorContext& ctx) {
    const bool metricsDisabled = Config.HasMetricsLevel() && Config.GetMetricsLevel() == METRICS_LEVEL_DISABLED;
    THashSet<TString> groups;
    for (auto& p : Partitions) {
        if (metricsDisabled) {
            auto& counters = p.second.LabeledCounters;
            for (auto it = counters.begin(); it != counters.end();) {
                if (it->second.GetDrop()) {
                    counters.erase(it++);
                } else {
                    ++it;
                }
            }
            continue;
        }
        for (auto& m : p.second.LabeledCounters) {
            groups.insert(m.first);
        }
    }
    for (auto& g : groups) {
        AggregateAndSendLabeledCountersFor(g, ctx);
    }
    MeteringSink.MayFlush(ctx.Now());
    DeleteExpiredTransactions(ctx);
    SetTxCounters();
    ctx.Schedule(TDuration::Seconds(5), new TEvents::TEvWakeup());
}

void TPersQueue::DeleteExpiredTransactions(const TActorContext& ctx)
{
    ScheduleDeleteExpiredKafkaTransactions();

    if (!MediatorTimeCastEntry) {
        return;
    }

    ui64 step = MediatorTimeCastEntry->Get(TabletID());

    for (auto& [txId, tx] : Txs) {
        if ((tx.MaxStep < step) && (tx.State <= NKikimrPQ::TTransaction::PREPARED)) {
            BeginDeleteTransaction(ctx, tx, NKikimrPQ::TTransaction::EXPIRED);
        }
    }

    TryWriteTxs(ctx);
}

void TPersQueue::ScheduleDeleteExpiredKafkaTransactions() {
    TDuration kafkaTxnTimeout = TDuration::MilliSeconds(
        AppData()->KafkaProxyConfig.GetTransactionTimeoutMs() + KAFKA_TRANSACTION_DELETE_DELAY_MS);

    auto txnExpired = [kafkaTxnTimeout](const TTxWriteInfo& txWriteInfo) {
        return txWriteInfo.KafkaTransaction && txWriteInfo.CreatedAt + kafkaTxnTimeout < TAppData::TimeProvider->Now();
    };

    for (auto& pair : TxWrites) {
        if (txnExpired(pair.second)) {
            LOG_D("Transaction for Kafka producer is expired",
                {"kafkaProducerInstanceId", pair.first.GetKafkaProducerInstanceId()});
            BeginDeletePartitions(pair.first, pair.second);
        }
    }
}

void TPersQueue::TryContinueKafkaWrites(const TMaybe<TWriteId> writeId, const TActorContext& ctx) {
    if (writeId.Defined() && writeId->IsKafkaApiTransaction()) {
        auto it = KafkaNextTransactionRequests.find(writeId->GetKafkaProducerInstanceId());
        if (it != KafkaNextTransactionRequests.end()) {
            for (auto& request : it->second) {
                Handle(request, ctx);
            }
            KafkaNextTransactionRequests.erase(it);
        }
    }
}

void TPersQueue::SetTxCounters()
{
    SetTxCompleteLagCounter();
    SetTxInFlyCounter();
}

void TPersQueue::SetTxCompleteLagCounter()
{
    ui64 lag = 0;

    if (!TxQueue.empty()) {
        ui64 firstTxStep = TxQueue.front().first;
        ui64 currentStep = TAppData::TimeProvider->Now().MilliSeconds();

        if (currentStep > firstTxStep) {
            lag = currentStep - firstTxStep;
        }
    }

    Counters->Simple()[COUNTER_PQ_TABLET_TX_COMPLETE_LAG] = lag;
}

void TPersQueue::SetTxInFlyCounter()
{
    Counters->Simple()[COUNTER_PQ_TABLET_TX_IN_FLY] = Txs.size();
}

void TPersQueue::BeginDeleteTransaction(const TActorContext& ctx,
                                        TDistributedTransaction& tx,
                                        NKikimrPQ::TTransaction::EState state)
{
    BeginDeletePartitions(tx);
    ChangeTxState(tx, state);
    CheckTxState(ctx, tx);
}

void TPersQueue::Handle(TEvDataShard::TEvCancelTransactionProposal::TPtr& ev, const TActorContext& ctx)
{
    if (!InitCompleted) {
        AddPendingEvent(ev.Release());
        return;
    }
    NKikimrTxDataShard::TEvCancelTransactionProposal& event = ev->Get()->Record;
    PQ_ENSURE(event.HasTxId());

    LOG_W("Handle TEvDataShard::TEvCancelTransactionProposal for TxId",
        {"txId", event.GetTxId()});

    if (event.GetDatabaseReadOnlyVersion()) {
        const auto tx = Txs.find(event.GetTxId());
        if (!CheckDatabaseReadOnlyIdentity(event.GetSchemeShardId(), event.GetDatabasePath(), ctx)
            || (tx != Txs.end() && (tx->second.Step != Max<ui64>()
                || tx->second.Kind != NKikimrPQ::TTransaction::KIND_DATABASE_READ_ONLY
                || tx->second.DatabaseReadOnly.GetVersion() != event.GetDatabaseReadOnlyVersion()
                || tx->second.DatabaseReadOnly.GetDomainPathId() != event.GetDomainLocalPathId())))
        {
            return;
        }
        EraseIf(EvProposeTransactionQueue, [&](const auto& queued) {
            return queued->GetRecord().GetTxId() == event.GetTxId();
        });
        if (event.GetDatabaseReadOnlyVersion() <= DatabaseReadOnly.GetVersion()) {
            return;
        }
        if (event.GetDatabaseReadOnlyVersion() > DatabaseReadOnly.GetCancelledVersion()) {
            if (DatabaseReadOnlyPersisting) {
                return; // A retry will observe the committed cancellation proof.
            }
            DatabaseReadOnlyPending = DatabaseReadOnly;
            DatabaseReadOnlyPending->SetReadOnly(DatabaseReadOnly.GetReadOnly());
            DatabaseReadOnlyPending->SetVersion(DatabaseReadOnly.GetVersion());
            DatabaseReadOnlyPending->SetCancelledVersion(event.GetDatabaseReadOnlyVersion());
            DatabaseReadOnlyPending->SetSchemeShardId(event.GetSchemeShardId());
            DatabaseReadOnlyPending->SetDomainPathId(event.GetDomainLocalPathId());
            DatabaseReadOnlyPending->SetDatabasePath(event.GetDatabasePath());
            DatabaseReadOnlyPersisting = true;
            auto persist = MakeHolder<TEvKeyValue::TEvRequest>();
            persist->Record.SetCookie(WRITE_DATABASE_READ_ONLY_COOKIE);
            auto* write = persist->Record.AddCmdWrite();
            write->SetKey("_database_read_only");
            write->SetValue(DatabaseReadOnlyPending->SerializeAsString());
            write->SetStorageChannel(NKikimrClient::TKeyValueRequest::INLINE);
            ctx.Send(ctx.SelfID, persist.Release());
        }
    }
    if (auto tx = GetTransaction(ctx, event.GetTxId()); tx) {
        if (tx->State > NKikimrPQ::TTransaction::PREPARED) {
            // Repeated cancellation must not restart deletion, and a late
            // cancellation cannot undo an already planned transaction. Attach
            // reports NODATA only after the pending deletion has committed.
            LOG_D("Ignoring repeated or late transaction cancellation",
                {"txId", event.GetTxId()},
                {"state", NKikimrPQ::TTransaction_EState_Name(tx->State)});
            return;
        }

        BeginDeleteTransaction(ctx, *tx, NKikimrPQ::TTransaction::CANCELED);

        TryWriteTxs(ctx);
    }
}

void TPersQueue::Handle(TEvPersQueue::TEvProposeTransaction::TPtr& ev, const TActorContext& ctx)
{
    if (!InitCompleted) {
        AddPendingEvent(ev.Release());
        return;
    }

    const NKikimrPQ::TEvProposeTransaction& event = ev->Get()->GetRecord();
    LOG_D("Handle TEvPersQueue::TEvProposeTransaction",
        {"event", event.ShortDebugString()});

    auto span = GenerateSpan("Topic.Transaction", *SamplingControl, std::move(ev->TraceId));
    span.Attribute("TxId", static_cast<i64>(event.GetTxId()));
    span.Attribute("TabletId", static_cast<i64>(TabletID()));
    span.Attribute("database", Config.GetYdbDatabasePath());

    ev->Get()->ExecuteSpan = std::move(span);

    switch (event.GetTxBodyCase()) {
    case NKikimrPQ::TEvProposeTransaction::kData: {
        // ForceCommit belongs to the internal native consumer-commit path.
        // Public transactional offsets and Kafka use different operation forms.
        const bool replicationCommit = !event.GetData().HasWriteId() && event.GetData().OperationsSize()
            && AllOf(event.GetData().GetOperations(), [&](const auto& source) {
                auto operation = source;
                EnsureCanonical(operation);
                if (!operation.HasRead() || !operation.GetRead().HasTopic()
                    || !operation.GetRead().GetTopic().GetForceCommit())
                {
                    return false;
                }
                const auto* consumer = GetConsumer(Config, operation.GetRead().GetTopic().GetConsumer());
                return DatabaseReadOnly.GetAsyncReplication()
                    || (consumer && consumer->GetType() == NKikimrPQ::TPQTabletConfig::CONSUMER_TYPE_REPLICATION);
            });
        if (const auto error = GetWriteModeError(Config);
            (((DatabaseReadOnly.GetReadOnly() || (DatabaseReadOnlyPending && DatabaseReadOnlyPending->GetReadOnly()))
                && !replicationCommit) || IsTopicMutateDisabled(ctx) || error)
            && !Txs.contains(event.GetTxId())
            && !AnyOf(EvProposeTransactionQueue, [&](const auto& pending) {
                return pending->GetRecord().GetTxId() == event.GetTxId();
            }))
        {
            // Retries of accepted proposals must continue the transaction protocol.
            const TString reason = error ? error->Reason : "Topic mutations are temporarily disabled";
            ev->Get()->ExecuteSpan.EndError(reason);
            SendProposeTransactionAbort(ActorIdFromProto(event.GetSourceActor()),
                                       event.GetTxId(),
                                       NKikimrPQ::TError::ERROR,
                                       reason,
                                       ctx);
            return;
        }
        HandleDataTransaction(ev->Release(), ctx);
        break;
    }
    case NKikimrPQ::TEvProposeTransaction::kDatabaseReadOnly: {
        const auto& mode = event.GetDatabaseReadOnly();
        if (!CheckDatabaseReadOnlyIdentity(mode.GetSchemeShardId(), mode.GetDatabasePath(), ctx)) {
            SendProposeTransactionResult(ActorIdFromProto(event.GetSourceActor()), event.GetTxId(),
                !Config.HasId() && !DatabaseReadOnly.HasSchemeShardId() && !DatabaseReadOnlyResolvedOwner
                    ? NKikimrPQ::TEvProposeTransactionResult::OVERLOADED : NKikimrPQ::TEvProposeTransactionResult::ABORTED,
                NKikimrPQ::TError::ERROR, DatabaseReadOnlyIssue ? DatabaseReadOnlyIssue : "Topic belongs to another database", ctx);
            return;
        }
        if (!mode.HasReadOnly() || !mode.GetVersion()) {
            SendProposeTransactionAbort(ActorIdFromProto(event.GetSourceActor()), event.GetTxId(),
                NKikimrPQ::TError::ERROR, "Invalid database read-only identity or version", ctx);
            return;
        }
        if (HandleDatabaseReadOnlyProposeRetry(event, ctx)) {
            return;
        }
        if (mode.GetVersion() <= Max(DatabaseReadOnly.GetVersion(), DatabaseReadOnly.GetCancelledVersion(),
            DatabaseReadOnlyPending ? DatabaseReadOnlyPending->GetCancelledVersion() : 0))
        {
            SendProposeTransactionAbort(ActorIdFromProto(event.GetSourceActor()), event.GetTxId(),
                NKikimrPQ::TError::ERROR, "Invalid database read-only identity or version", ctx);
            return;
        }
        EvProposeTransactionQueue.emplace_back(ev->Release().Release());
        TryWriteTxs(ctx);
        break;
    }
    case NKikimrPQ::TEvProposeTransaction::kConfig:
        HandleConfigTransaction(ev->Release(), ctx);
        break;
    case NKikimrPQ::TEvProposeTransaction::TXBODY_NOT_SET:
        SendProposeTransactionAbort(ActorIdFromProto(event.GetSourceActor()),
                                    event.GetTxId(),
                                    NKikimrPQ::TError::ERROR,
                                    "missing TxBody",
                                    ctx);
        break;
    }

}

bool TPersQueue::CheckTxWriteOperation(const NKikimrPQ::TPartitionOperation& operation,
                                       const TWriteId& writeId) const
{
    TPartitionId partitionId;
    if (IsKafkaWriteOperation(operation) || IsDeferredPublicationFinalizeOperation(operation)) {
        auto txWriteInfoIt = TxWrites.find(writeId);
        if (txWriteInfoIt == TxWrites.end()) {
            // Apache Kafka allows EndTxn after AddPartitionsToTxn with no Produce.
            // Kafka Streams EOS does this on empty commits; Java treats BROKER_NOT_AVAILABLE as fatal.
            return writeId.IsKafkaApiTransaction();
        }
        auto it = txWriteInfoIt->second.Partitions.find(operation.GetPartitionId());
        if (it == txWriteInfoIt->second.Partitions.end()) {
            return writeId.IsKafkaApiTransaction();
        } else {
            partitionId = it->second;
        }
    } else {
        partitionId = TPartitionId{operation.GetPartitionId(),
                                 writeId,
                                 GetSupportivePartition(operation)};
    }
    LOG_D("PartitionId for WriteId",
        {"partitionId", partitionId},
        {"writeId", writeId});
    return Partitions.contains(partitionId);
}

bool TPersQueue::CheckTxWriteOperations(const NKikimrPQ::TDataTransaction& txBody) const
{
    if (!txBody.HasWriteId()) {
        return true;
    }

    const TWriteId writeId = GetWriteId(txBody);

    for (auto& operation : txBody.GetOperations()) {
        if (IsWriteTxOperation(operation)) {
            if (!CheckTxWriteOperation(operation, writeId)) {
                return false;
            }
        }
    }

    return true;
}

namespace {

using EDeferredFinalizeOp = NKikimrPQ::TPartitionOperation::TWriteOp::TDeferredPublicationApi::EOp;

bool HasDeferredPublicationFinalizeOperation(const NKikimrPQ::TDataTransaction& txBody)
{
    for (const auto& operation : txBody.GetOperations()) {
        if (IsDeferredPublicationFinalizeOperation(operation)) {
            return true;
        }
    }
    return false;
}

bool AllOperationsAreDeferredPublicationFinalize(const NKikimrPQ::TDataTransaction& txBody)
{
    for (const auto& operation : txBody.GetOperations()) {
        if (!IsDeferredPublicationFinalizeOperation(operation)) {
            return false;
        }
    }
    return true;
}

TMaybe<EDeferredFinalizeOp> GetSingleDeferredPublicationFinalizeOp(const NKikimrPQ::TDataTransaction& txBody)
{
    TMaybe<EDeferredFinalizeOp> result;
    for (const auto& operation : txBody.GetOperations()) {
        if (!IsDeferredPublicationFinalizeOperation(operation)) {
            continue;
        }
        const auto op = operation.GetWrite().GetDeferredPublication().GetOp();
        if (result.Defined() && *result != op) {
            return Nothing();
        }
        result = op;
    }
    return result;
}

bool DeferredPublicationFinalizePartitionsMatchStaged(
    const NKikimrPQ::TDataTransaction& txBody,
    const THashMap<ui32, TPartitionId>& stagedPartitions)
{
    THashSet<ui32> opPartitions;
    for (const auto& operation : txBody.GetOperations()) {
        opPartitions.insert(operation.GetPartitionId());
    }
    if (opPartitions.size() != stagedPartitions.size()) {
        return false;
    }
    for (const auto& [partitionId, _] : stagedPartitions) {
        if (!opPartitions.contains(partitionId)) {
            return false;
        }
    }
    return true;
}

} // namespace

void TPersQueue::HandleDataTransaction(TAutoPtr<TEvPersQueue::TEvProposeTransaction> ev,
                                       const TActorContext& ctx)
{
    auto span = ev->ExecuteSpan.CreateChild(TWilsonTopic::TopicTopLevel,
                                            "Topic.Transaction.HandleDataTransaction",
                                            NWilson::EFlags::AUTO_END);

    NKikimrPQ::TEvProposeTransaction& event = *ev->MutableRecord();
    PQ_ENSURE(event.GetTxBodyCase() == NKikimrPQ::TEvProposeTransaction::kData);
    PQ_ENSURE(event.HasData());
    NKikimrPQ::TDataTransaction& txBody = *event.MutableData();

    if (TabletState != NKikimrPQ::ENormal) {
        LOG_W("TxId invalid PQ tablet state",
            {"txId", event.GetTxId()},
            {"tabletState", NKikimrPQ::ETabletState_Name(TabletState)});
        SendProposeTransactionAbort(ActorIdFromProto(event.GetSourceActor()),
                                    event.GetTxId(),
                                    NKikimrPQ::TError::ERROR,
                                    "invalid PQ tablet state",
                                    ctx);
        return;
    }

    if (txBody.OperationsSize() <= 0) {
        LOG_W("TxId empty list of operations",
            {"txId", event.GetTxId()});
        SendProposeTransactionAbort(ActorIdFromProto(event.GetSourceActor()),
                                    event.GetTxId(),
                                    NKikimrPQ::TError::BAD_REQUEST,
                                    "empty list of operations",
                                    ctx);
        return;
    }

    EnsureCanonical(txBody);

    if (txBody.GetImmediate()) {
        for (const auto& operation : txBody.GetOperations()) {
            if ((HasKafkaReadCommit(operation)
                    || (HasTopicReadCommit(operation) && !GetReadOnlyCheckCommitedToFinish(operation)))
                && IsConsumerOffsetCommitDisabled(GetReadConsumer(operation), ctx)) {
                SendProposeTransactionAbort(ActorIdFromProto(event.GetSourceActor()),
                                           event.GetTxId(),
                                           NKikimrPQ::TError::BAD_REQUEST,
                                           "Commits for consumer are disabled",
                                           ctx);
                return;
            }
        }
    }

    const bool hasDeferredFinalize = HasDeferredPublicationFinalizeOperation(txBody);
    if (hasDeferredFinalize) {
        if (txBody.GetImmediate()) {
            LOG_W("TxId immediate transaction is not supported for deferred publication finalize", {"txId", event.GetTxId()});
            SendProposeTransactionAbort(ActorIdFromProto(event.GetSourceActor()),
                                        event.GetTxId(),
                                        NKikimrPQ::TError::BAD_REQUEST,
                                        "immediate transaction is not supported for deferred publication finalize",
                                        ctx);
            return;
        }

        if (!txBody.HasWriteId() || !GetWriteId(txBody).IsDeferredPublicationApiTransaction()) {
            LOG_W("TxId invalid WriteId for deferred publication finalize", {"txId", event.GetTxId()});
            SendProposeTransactionAbort(ActorIdFromProto(event.GetSourceActor()),
                                        event.GetTxId(),
                                        NKikimrPQ::TError::BAD_REQUEST,
                                        "invalid WriteId",
                                        ctx);
            return;
        }

        if (!AllOperationsAreDeferredPublicationFinalize(txBody)) {
            LOG_W("TxId deferred publication finalize allows only finalize operations", {"txId", event.GetTxId()});
            SendProposeTransactionAbort(ActorIdFromProto(event.GetSourceActor()),
                                        event.GetTxId(),
                                        NKikimrPQ::TError::BAD_REQUEST,
                                        "deferred publication finalize allows only finalize operations",
                                        ctx);
            return;
        }

        const auto finalizeOp = GetSingleDeferredPublicationFinalizeOp(txBody);
        if (!finalizeOp.Defined()) {
            LOG_W("TxId deferred publication finalize requires matching Publish or Cancel op", {"txId", event.GetTxId()});
            SendProposeTransactionAbort(ActorIdFromProto(event.GetSourceActor()),
                                        event.GetTxId(),
                                        NKikimrPQ::TError::BAD_REQUEST,
                                        "deferred publication finalize requires matching Publish or Cancel op",
                                        ctx);
            return;
        }

        const TWriteId writeId = GetWriteId(txBody);
        if (TxWrites.contains(writeId)
            && !DeferredPublicationFinalizePartitionsMatchStaged(txBody, TxWrites.at(writeId).Partitions)) {
            LOG_W("TxId deferred publication finalize partition set mismatch", {"txId", event.GetTxId()});
            SendProposeTransactionAbort(ActorIdFromProto(event.GetSourceActor()),
                                        event.GetTxId(),
                                        NKikimrPQ::TError::BAD_REQUEST,
                                        "deferred publication finalize partition set mismatch",
                                        ctx);
            return;
        }
    } else if (txBody.HasWriteId() && GetWriteId(txBody).IsDeferredPublicationApiTransaction()) {
        LOG_W("TxId deferred publication WriteId requires finalize operation", {"txId", event.GetTxId()});
        SendProposeTransactionAbort(ActorIdFromProto(event.GetSourceActor()),
                                    event.GetTxId(),
                                    NKikimrPQ::TError::BAD_REQUEST,
                                    "deferred publication WriteId requires finalize operation",
                                    ctx);
        return;
    } else {
        for (const auto& operation : txBody.GetOperations()) {
            if (IsDeferredPublicationFinalizeOperation(operation)) {
                LOG_W("TxId deferred publication finalize requires deferred WriteId", {"txId", event.GetTxId()});
                SendProposeTransactionAbort(ActorIdFromProto(event.GetSourceActor()),
                                            event.GetTxId(),
                                            NKikimrPQ::TError::BAD_REQUEST,
                                            "deferred publication finalize requires deferred WriteId",
                                            ctx);
                return;
            }
        }
    }

    if (!CheckTxWriteOperations(txBody)) {
        LOG_W("TxId invalid WriteId",
            {"txId", event.GetTxId()},
            {"writeId", txBody.GetWriteId()});
        SendProposeTransactionAbort(ActorIdFromProto(event.GetSourceActor()),
                                    event.GetTxId(),
                                    NKikimrPQ::TError::BAD_REQUEST,
                                    "invalid WriteId",
                                    ctx);
        return;
    }

    if (txBody.HasWriteId()) {
        const TWriteId writeId = GetWriteId(txBody);
        if (!TxWrites.contains(writeId)) {
            if (!writeId.IsKafkaApiTransaction()) {
                LOG_W("TxId unknown WriteId",
                    {"txId", event.GetTxId()},
                    {"writeId", writeId});
                SendProposeTransactionAbort(ActorIdFromProto(event.GetSourceActor()),
                                            event.GetTxId(),
                                            NKikimrPQ::TError::BAD_REQUEST,
                                            "unknown WriteId",
                                            ctx);
                return;
            }
            // Kafka < 4.0 reuses producerId+epoch across consecutive transactions.
            // Produce for the next txn may already be queued while the previous WriteId
            // is gone. Completing this EndTxn as an empty commit would publish offsets
            // without those writes (Kafka 3.4 returns CONCURRENT_TRANSACTIONS instead).
            if (KafkaNextTransactionRequests.contains(writeId.GetKafkaProducerInstanceId())) {
                LOG_W("TxId Kafka commit while previous transaction is still completing",
                    {"txId", event.GetTxId()},
                    {"writeId", writeId});
                SendProposeTransactionOverloaded(ActorIdFromProto(event.GetSourceActor()),
                                                 event.GetTxId(),
                                                 NKikimrPQ::TError::ERROR,
                                                 "previous Kafka transaction is still completing",
                                                 ctx);
                return;
            }
            LOG_D("TxId Kafka commit with no writes for WriteId",
                {"txId", event.GetTxId()},
                {"writeId", writeId});
        } else {
            TTxWriteInfo& writeInfo = TxWrites.at(writeId);
            if (writeInfo.Deleting) {
                // Kafka 3.4: EndTxn while the previous txn is still completing is retryable
                // CONCURRENT_TRANSACTIONS, not a fatal abort and not an empty success.
                if (writeId.IsKafkaApiTransaction()) {
                    LOG_W("TxId Kafka commit while previous transaction is still completing",
                        {"txId", event.GetTxId()},
                        {"writeId", writeId});
                    SendProposeTransactionOverloaded(ActorIdFromProto(event.GetSourceActor()),
                                                     event.GetTxId(),
                                                     NKikimrPQ::TError::ERROR,
                                                     "previous Kafka transaction is still completing",
                                                     ctx);
                    return;
                }
                LOG_W("TxId WriteId will be deleted",
                    {"txId", event.GetTxId()},
                    {"writeId", writeId});
                SendProposeTransactionAbort(ActorIdFromProto(event.GetSourceActor()),
                                            event.GetTxId(),
                                            NKikimrPQ::TError::BAD_REQUEST,
                                            "WriteId will be deleted",
                                            ctx);
                return;
            }

            writeInfo.TxId = event.GetTxId();
            LOG_I("TxId has WriteId",
                {"txId", event.GetTxId()},
                {"writeId", writeId});
        }
    }

    TMaybe<TPartitionId> partitionId = FindPartitionId(txBody);
    if (!partitionId.Defined()) {
        LOG_W("TxId unknown partition for WriteId",
            {"txId", event.GetTxId()},
            {"writeId", txBody.GetWriteId()});
        SendProposeTransactionAbort(ActorIdFromProto(event.GetSourceActor()),
                                    event.GetTxId(),
                                    NKikimrPQ::TError::INTERNAL,
                                    "unknown supportive partition",
                                    ctx);
        return;
    }

    if (!Partitions.contains(*partitionId)) {
        LOG_W("Unknown partition",
            {"partitionId", *partitionId});
        SendProposeTransactionAbort(ActorIdFromProto(event.GetSourceActor()),
                                    event.GetTxId(),
                                    NKikimrPQ::TError::INTERNAL,
                                    "unknown supportive partition",
                                    ctx);
        return;
    }

    if (txBody.GetImmediate()) {
        LOG_D("Immediate transaction");
        TPartitionId originalPartitionId(txBody.GetOperations(0).GetPartitionId());
        const TPartitionInfo& partition = Partitions.at(originalPartitionId);

        if (txBody.HasWriteId()) {
            // the condition `Partition.contains(*partitioned)` is checked above
            const TPartitionInfo& partition = Partitions.at(*partitionId);
            ActorIdToProto(partition.Actor, event.MutableSupportivePartitionActor());
        }

        ctx.Send(partition.Actor, ev.Release());
    } else {
        if ((EvProposeTransactionQueue.size() + Txs.size()) >= MAX_TXS) {
            SendProposeTransactionOverloaded(ActorIdFromProto(event.GetSourceActor()),
                                             event.GetTxId(),
                                             NKikimrPQ::TError::ERROR,
                                             "too many transactions",
                                             ctx);
            return;
        }

        LOG_D("Distributed transaction");
        EvProposeTransactionQueue.emplace_back(ev.Release());

        TryWriteTxs(ctx);
    }
}

void TPersQueue::HandleConfigTransaction(TAutoPtr<TEvPersQueue::TEvProposeTransaction> ev,
                                         const TActorContext& ctx)
{
    const NKikimrPQ::TEvProposeTransaction& event = ev->GetRecord();
    PQ_ENSURE(event.GetTxBodyCase() == NKikimrPQ::TEvProposeTransaction::kConfig);
    PQ_ENSURE(event.HasConfig());

    EvProposeTransactionQueue.emplace_back(ev.Release());

    TryWriteTxs(ctx);
}

void TPersQueue::Handle(TEvTxProcessing::TEvPlanStep::TPtr& ev, const TActorContext& ctx)
{
    if (!InitCompleted) {
        AddPendingEvent(ev.Release());
        return;
    }

    LOG_D("Handle TEvTxProcessing::TEvPlanStep",
        {"ev", ev->Get()->Record.ShortDebugString()});

    const TActorId sender = ev->Sender;
    std::unique_ptr<TEvTxProcessing::TEvPlanStep> event{ev->Release().Release()};

    ProcessPlanStep(sender, std::move(event), ctx);
}

void TPersQueue::Handle(TEvTxProcessing::TEvReadSet::TPtr& ev, const TActorContext& ctx)
{
    if (!InitCompleted) {
        AddPendingEvent(ev.Release());
        return;
    }

    LOG_D("Handle TEvTxProcessing::TEvReadSet",
        {"ev", ev->Get()->Record.ShortDebugString()});

    NKikimrTx::TEvReadSet& event = ev->Get()->Record;
    PQ_ENSURE(event.HasTxId());

    std::unique_ptr<TEvTxProcessing::TEvReadSetAck> ack;
    if (!(event.GetFlags() & NKikimrTx::TEvReadSet::FLAG_NO_ACK)) {
        ack = std::make_unique<TEvTxProcessing::TEvReadSetAck>(*ev->Get(), TabletID());
    }

    LOG_I("Handle TEvTxProcessing::TEvReadSet tx tabletProducer",
        {"txId", event.GetTxId()},
        {"tabletProducer", event.GetTabletProducer()});

    if (auto tx = GetTransaction(ctx, event.GetTxId()); tx && tx->PredicatesReceived.contains(event.GetTabletProducer())) {
        tx->SetLastTabletSentByRS(event.GetTabletProducer());

        if ((tx->State > NKikimrPQ::TTransaction::EXECUTED) ||
            ((tx->State == NKikimrPQ::TTransaction::EXECUTED) && !tx->WriteInProgress)) {
            if (ack) {
                LOG_I("Send TEvReadSetAck to for TxId",
                    {"tabletProducer", event.GetTabletProducer()},
                    {"txId", event.GetTxId()});
                ctx.Send(ev->Sender, ack.release());
                return;
            }
        }

        tx->OnReadSet(event, ev->Sender, std::move(ack));

        if (tx->HaveParticipantsDecision()) {
            tx->EndWaitRSSpan();
        }

        if (tx->State == NKikimrPQ::TTransaction::WAIT_RS) {
            TryExecuteTxs(ctx, *tx);

            TryWriteTxs(ctx);
        }
    } else if (ack) {
        LOG_I("A TEvReadSetAck message to for TxId will be sent later",
            {"tabletProducer", event.GetTabletProducer()},
            {"txId", event.GetTxId()});

        AddPendingDeferredReadSetAck({.Sender = ev->Sender, .Ack = std::move(ack)});
        TryWriteTxs(ctx);
    }
}

void TPersQueue::MovePendingDeferredReadSetAcks()
{
    AFL_ENSURE(DeferredReadSetAcks.empty())("DeferredReadSetAcks", DeferredReadSetAcks.size());
    DeferredReadSetAcks = std::move(PendingDeferredReadSetAcks);
    PendingDeferredReadSetAcks.clear();
}

void TPersQueue::AddPendingDeferredReadSetAck(TDeferredReadSetAck&& ack)
{
    PendingDeferredReadSetAcks.push_back(std::move(ack));
}

void TPersQueue::SendDeferredReadSetAcks(const TActorContext& ctx)
{
    for (auto& e : DeferredReadSetAcks) {
        LOG_I("Send TEvReadSetAck to for TxId",
            {"ackRecordTabletSource", e.Ack->Record.GetTabletSource()},
            {"ackRecordTxId", e.Ack->Record.GetTxId()});
        ctx.Send(e.Sender, e.Ack.release());
    }

    DeferredReadSetAcks.clear();
}

void TPersQueue::Handle(TEvTxProcessing::TEvReadSetAck::TPtr& ev, const TActorContext& ctx)
{
    LOG_I("Handle TEvTxProcessing::TEvReadSetAck",
        {"ev", ev->Get()->Record.ShortDebugString()});

    NKikimrTx::TEvReadSetAck& event = ev->Get()->Record;
    PQ_ENSURE(event.HasTxId());

    auto tx = GetTransaction(ctx, event.GetTxId());
    if (!tx) {
        return;
    }

    tx->OnReadSetAck(event);
    tx->UnbindMsgsFromPipe(event.GetTabletConsumer());
    UnbindTxFromPipe(event.GetTabletConsumer(), event.GetTxId());

    if (tx->State == NKikimrPQ::TTransaction::WAIT_RS_ACKS) {
        TryExecuteTxs(ctx, *tx);

        TryWriteTxs(ctx);
    }
}

void TPersQueue::Handle(TEvPQ::TEvTxCalcPredicateResult::TPtr& ev, const TActorContext& ctx)
{
    const TEvPQ::TEvTxCalcPredicateResult& event = *ev->Get();

    LOG_D("Handle TEvPQ::TEvTxCalcPredicateResult Step TxId Partition Predicate",
        {"step", event.Step},
        {"txId", event.TxId},
        {"partition", event.Partition},
        {"predicate", event.Predicate});

    auto tx = GetTransaction(ctx, event.TxId);
    if (!tx) {
        return;
    }

    PQ_ENSURE(tx->State == NKikimrPQ::TTransaction::CALCULATING);

    tx->OnTxCalcPredicateResult(event);

    TryExecuteTxs(ctx, *tx);

    TryWriteTxs(ctx);
}

void TPersQueue::Handle(TEvPQ::TEvProposePartitionConfigResult::TPtr& ev, const TActorContext& ctx)
{
    TEvPQ::TEvProposePartitionConfigResult& event = *ev->Get();

    LOG_D("Handle TEvPQ::TEvProposePartitionConfigResult Step TxId Partition",
        {"step", event.Step},
        {"txId", event.TxId},
        {"partition", event.Partition});

    auto tx = GetTransaction(ctx, event.TxId);
    if (!tx) {
        return;
    }

    PQ_ENSURE(tx->State == NKikimrPQ::TTransaction::CALCULATING);

    tx->OnProposePartitionConfigResult(event);

    TryExecuteTxs(ctx, *tx);

    TryWriteTxs(ctx);
}

void TPersQueue::Handle(TEvPQ::TEvTxDone::TPtr& ev, const TActorContext& ctx)
{
    const TEvPQ::TEvTxDone& event = *ev->Get();

    LOG_I("Handle TEvPQ::TEvTxDone Step TxId Partition",
        {"step", event.Step},
        {"txId", event.TxId},
        {"partition", event.Partition});

    auto tx = GetTransaction(ctx, event.TxId);
    if (!tx) {
        return;
    }

    PQ_ENSURE(tx->State == NKikimrPQ::TTransaction::EXECUTING,
        {"state", NKikimrPQ::TTransaction_EState_Name(tx->State)});

    tx->OnTxDone(event);

    TryExecuteTxs(ctx, *tx);

    TryWriteTxs(ctx);
}

bool TPersQueue::CanProcessProposeTransactionQueue() const
{
    return
        !EvProposeTransactionQueue.empty()
        && ProcessingParams
        && (!UseMediatorTimeCast || MediatorTimeCastEntry);
}

bool TPersQueue::CanProcessWriteTxs() const
{
    return !WriteTxs.empty();
}

bool TPersQueue::CanProcessTxWrites() const
{
    return !NewSupportivePartitions.empty();
}

void TPersQueue::SubscribeWriteId(const TWriteId& writeId,
                                  const TActorContext& ctx)
{
    LOG_D("Send TEvSubscribeLock for WriteId",
        {"writeId", writeId});
    ctx.Send(NLongTxService::MakeLongTxServiceID(ctx.SelfID.NodeId()),
             new NLongTxService::TEvLongTxService::TEvSubscribeLock(writeId.GetKeyId(), writeId.GetNodeId()));
}

void TPersQueue::UnsubscribeWriteId(const TWriteId& writeId,
                                    const TActorContext& ctx)
{
    LOG_D("Send TEvUnsubscribeLock for WriteId",
        {"writeId", writeId});
    ctx.Send(NLongTxService::MakeLongTxServiceID(ctx.SelfID.NodeId()),
             new NLongTxService::TEvLongTxService::TEvUnsubscribeLock(writeId.GetKeyId(), writeId.GetNodeId()));
}

void TPersQueue::CreateSupportivePartitionActors(const TActorContext& ctx)
{
    for (const auto& partitionId : PendingSupportivePartitions) {
        CreateSupportivePartitionActor(partitionId, ctx);
    }

    PendingSupportivePartitions.clear();
}

void TPersQueue::BeginWriteTxs(const TActorContext& ctx)
{
    PQ_ENSURE(!WriteTxsInProgress);

    bool canProcess =
        CanProcessProposeTransactionQueue() ||
        CanProcessWriteTxs() ||
        CanProcessTxWrites() ||
        TxWritesChanged ||
        PlanStepChanged ||
        !DeleteTxs.empty() ||
        !PendingDeferredReadSetAcks.empty() ||
        HasPlanStepWaitingForWriteTxsCycle()
        ;
    if (!canProcess) {
        return;
    }

    auto request = MakeHolder<TEvKeyValue::TEvRequest>();
    request->Record.SetCookie(WRITE_TX_COOKIE);

    ProcessProposeTransactionQueue(ctx, request->Record);
    ProcessWriteTxs(ctx, request->Record);
    AddCmdWriteTabletTxInfo(request->Record);
    // Снимок _txinfo уже в запросе. Сбрасываем флаг здесь, а не в EndWriteTxs: пока запрос
    // в полёте, PlanStep/ExecStep могут измениться и снова поднять флаг, и следующий цикл
    // запишет их. Сброс в EndWriteTxs затёр бы это изменение вместе со старым снимком.
    PlanStepChanged = false;

    MovePendingDeferredReadSetAcks();

    WriteTxsInProgress = true;
    ++WriteTxsCycle;

    PendingSupportivePartitions = std::move(NewSupportivePartitions);
    NewSupportivePartitions.clear();

    LOG_D("Send TEvKeyValue::TEvRequest (WRITE_TX_COOKIE)");
    ctx.Send(ctx.SelfID, request.Release(),
             0, 0,
             WriteTxsSpan.GetTraceId());

    TryReturnTabletStateAll(ctx);
}

void TPersQueue::EndWriteTxs(const NKikimrClient::TResponse& resp,
                             const TActorContext& ctx)
{
    PQ_ENSURE(WriteTxsInProgress);

    bool ok = (resp.GetStatus() == NMsgBusProxy::MSTATUS_OK);
    if (ok) {
        for (auto& result : resp.GetWriteResult()) {
            if (result.GetStatus() != NKikimrProto::OK) {
                ok = false;
                break;
            }
        }
    }

    if (!ok) {
        LOG_E("SelfId TxInfo write",
            {"error", resp.DebugString()});

        ctx.Send(ctx.SelfID, new TEvents::TEvPoisonPill());
        return;
    }

    TxWritesChanged = false;
    CompletedWriteTxsCycle = WriteTxsCycle;

    SendReplies(ctx);
    CheckChangedTxStates(ctx);
    CreateSupportivePartitionActors(ctx);
    SendDeferredReadSetAcks(ctx);
    SendAcksForCompletedPlanSteps(ctx);

    WriteTxsInProgress = false;

    TryWriteTxs(ctx);
}

void TPersQueue::TryWriteTxs(const TActorContext& ctx)
{
    if (!WriteTxsInProgress) {
        BeginWriteTxs(ctx);
    }
}

void TPersQueue::ProcessProposeTransactionQueue(const TActorContext& ctx,
                                                NKikimrClient::TKeyValueRequest& request)
{
    PQ_ENSURE(!WriteTxsInProgress);

    if (!DeleteTxs.empty()) {
        ProcessDeleteTxs(ctx, request);
    }

    while (CanProcessProposeTransactionQueue()) {
        const auto front = std::move(EvProposeTransactionQueue.front());
        EvProposeTransactionQueue.pop_front();

        auto span = front->ExecuteSpan.CreateChild(TWilsonTopic::TopicTopLevel,
                                                   "Topic.Transaction.ProcessProposeTransactionQueue",
                                                   NWilson::EFlags::AUTO_END);

        const NKikimrPQ::TEvProposeTransaction& event = front->GetRecord();
        // A retry admitted while PREPARED may wait behind a KV write cycle
        // until after the plan arrives. Recheck its current state here too.
        if (event.HasDatabaseReadOnly() && HandleDatabaseReadOnlyProposeRetry(event, ctx)) {
            continue;
        }
        TDistributedTransaction& tx = Txs[event.GetTxId()];
        SetTxInFlyCounter();

        tx.SetExecuteSpan(std::move(front->ExecuteSpan));

        switch (tx.State) {
        case NKikimrPQ::TTransaction::UNKNOWN:
            tx.OnProposeTransaction(event, GetAllowedStep(),
                                    TabletID());
            LOG_I("Propose TxId WriteId",
                {"txId", tx.TxId},
                {"txWriteId", tx.WriteId});

            if (tx.Kind == NKikimrPQ::TTransaction::KIND_CONFIG) {
                UpdateConsumers(tx.TabletConfig);
            }

            if (tx.WriteId.Defined()) {
                const TWriteId& writeId = *tx.WriteId;
                if (TxWrites.contains(writeId)) {
                    TTxWriteInfo& writeInfo = TxWrites.at(writeId);
                    LOG_D("Link TxId with WriteId",
                        {"txId", tx.TxId},
                        {"writeId", writeId});
                    writeInfo.TxId = tx.TxId;
                } else {
                    PQ_ENSURE(writeId.IsKafkaApiTransaction(),
                        {"txId", tx.TxId},
                        {"writeId", writeId});
                    LOG_D("Kafka commit with no writes; skip WriteId link",
                        {"txId", tx.TxId},
                        {"writeId", writeId});
                }
            }

            TryExecuteTxs(ctx, tx);
            break;
        case NKikimrPQ::TTransaction::PREPARING:
        case NKikimrPQ::TTransaction::PREPARED:
            //
            // the sender re-sent the TEvProposeTransaction. the actor ID could have changed. you need to
            // update the ID in the transaction and schedule a response to the new actor
            //
            tx.SourceActor = ActorIdFromProto(event.GetSourceActor());
            ScheduleProposeTransactionResult(tx);
            break;
        default:
            PQ_LOG_ERROR_AND_DIE("Unknown tx state: " << static_cast<int>(tx.State));
            return;
        }
    }
}

void TPersQueue::ProcessPlanStep(const TActorId& sender, std::unique_ptr<TEvTxProcessing::TEvPlanStep>&& ev,
                                 const TActorContext& ctx)
{
    const NKikimrTx::TEvMediatorPlanStep& event = ev->Record;
    const ui64 step = event.GetStep();
    // последняя транзакция шага, которая есть в Txs. шаг без таких транзакций PlanStep не двигает:
    // MinStep новых пропоузов равен max(PlanStep + 1, часы timecast), и шаг из будущего навсегда
    // поднял бы эту нижнюю границу
    TMaybe<ui64> lastKnownTxId;

    TVector<ui64> txIds;
    txIds.reserve(event.TransactionsSize());

    for (const auto& tx : event.GetTransactions()) {
        PQ_ENSURE(tx.HasTxId());
        txIds.push_back(tx.GetTxId());
    }

    // медиатор склеивает в один шаг транзакции разных координаторов и может прислать их в любом порядке
    // и с дублями. планируем по возрастанию TxId, чтобы сохранить порядок TxQueue
    SortUnique(txIds);

    // максимальный txId, который этот шаг нам ещё должен: пока транзакция не выполнена, шаг подтверждать
    // нельзя. Max<ui64>() означает, что за шагом наших транзакций нет
    ui64 maxPendingTxId = Max<ui64>();

    for (ui64 txId : txIds) {
        auto p = Txs.find(txId);
        if (p == Txs.end()) {
            LOG_W("Unknown transaction TxId Step",
                {"txId", txId},
                {"step", step});
            continue;
        }

        TDistributedTransaction& tx = p->second;

        if (tx.Step == step) {
            // повторная доставка шага. подтверждение отправим, когда транзакция выполнится
            LOG_W("Transaction already planned for step",
                {"txStep", tx.Step},
                {"step", step},
                {"txId", txId});

            maxPendingTxId = txId;
            lastKnownTxId = txId;
            continue;
        }

        if (tx.Step != Max<ui64>()) {
            // транзакция запланирована на другой шаг. этот шаг нам ничего не должен
            LOG_W("Transaction already planned for another step",
                {"txStep", tx.Step},
                {"step", step},
                {"txId", txId});

            lastKnownTxId = txId;
            continue;
        }

        if (tx.State != NKikimrPQ::TTransaction::PREPARED) {
            // транзакция уже удаляется. запоздавший шаг её не воскрешает
            LOG_W("Transaction is not prepared for planning",
                {"txState", NKikimrPQ::TTransaction_EState_Name(tx.State)},
                {"step", step},
                {"txId", txId});

            lastKnownTxId = txId;
            continue;
        }

        if (tx.MaxStep < step) {
            // координатор опоздал: транзакция будет удалена по истечению MaxStep. шаг подтверждаем,
            // но транзакцию не планируем. PlanStep такой шаг тоже не двигает: иначе MinStep для новых
            // транзакций уехал бы в то же будущее
            LOG_W("Transaction planned after MaxStep",
                {"txId", txId},
                {"step", step},
                {"maxStep", tx.MaxStep});
            continue;
        }

        auto span = tx.CreatePlanStepSpan(TabletID(), step);
        tx.BeginWaitRSSpan(TabletID());

        PQ_ENSURE(TxQueue.empty() || (TxQueue.back() < std::make_pair(step, txId)));

        TxQueue.emplace_back(step, txId);
        SetTxCompleteLagCounter();

        tx.OnPlanStep(step);

        maxPendingTxId = txId;
        lastKnownTxId = txId;

        TryExecuteTxs(ctx, tx);
    }

    if ((step > PlanStep) && lastKnownTxId.Defined()) {
        // если это план из будущего, то надо запомнить, последнюю запланированную транзакцию
        PlanStep = step;
        PlanTxId = *lastKnownTxId;
        PlanStepChanged = true;
    }

    // Подтверждение отправит SendAcksForCompletedPlanSteps, когда за шагом не останется ни наших
    // транзакций, ни сомнений в том, что мы лидер
    PlanSteps.push_back({
        .Sender = sender,
        .Ev = std::move(ev),
        .MaxPendingTxId = maxPendingTxId,
        .CreatedAtWriteTxsCycle = WriteTxsCycle,
    });

    LOG_D("PlanStep PlanTxId",
        {"planStep", PlanStep},
        {"planTxId", PlanTxId});

    SendAcksForCompletedPlanSteps(ctx);
}

bool TPersQueue::CanReleasePlanStep(const TPlanStepEntry& entry) const
{
    if (entry.MaxPendingTxId != Max<ui64>()) {
        // За шагом наша транзакция. TxQueue упорядочена и снимается только с головы, поэтому пара ушла
        // из очереди тогда и только тогда, когда голова стала больше неё. А уходит пара из состояния
        // EXECUTED, то есть после того, как все партиции записали свои субтранзакции: это и есть
        // доказательство того, что транзакция выполнена нами и durable.
        //
        // Сравнивать с (ExecStep, ExecTxId) нельзя: ту же пару может занять новая транзакция с тем же
        // TxId, пропоузенная заново после удаления предыдущей. Граница уже стояла бы на этой паре, и
        // шаг был бы подтверждён до выполнения новой транзакции
        const auto pending = std::make_pair(entry.Ev->Record.GetStep(), entry.MaxPendingTxId);
        return TxQueue.empty() || (pending < TxQueue.front());
    }

    // за шагом ничего нет и ждать нечего. отпустить запись может только успешно завершённый цикл
    // записи, начатый после её появления: он нужен как доказательство того, что мы лидер
    return CompletedWriteTxsCycle > entry.CreatedAtWriteTxsCycle;
}

bool TPersQueue::HasPlanStepWaitingForWriteTxsCycle() const
{
    return !PlanSteps.empty() && (PlanSteps.front().MaxPendingTxId == Max<ui64>());
}

void TPersQueue::SendAcksForCompletedPlanSteps(const TActorContext& ctx)
{
    // порядок подтверждений должен совпадать с порядком доставки, поэтому снимаем только префикс:
    // ничего, что стоит за головой очереди, отправлять нельзя
    while (!PlanSteps.empty() && CanReleasePlanStep(PlanSteps.front())) {
        const TPlanStepEntry entry = std::move(PlanSteps.front());
        PlanSteps.pop_front();

        SendPlanStepAcks(ctx, entry.Sender, *entry.Ev);
    }

    if (HasPlanStepWaitingForWriteTxsCycle()) {
        // голову очереди отпустит только цикл записи. надо его запустить, иначе очередь медиатора
        // будет стоять до ближайшей записи по другой причине
        TryWriteTxs(ctx);
    }
}

void TPersQueue::SendPlanStepAcks(const TActorContext& ctx,
                                  const TActorId& receiver,
                                  const TEvTxProcessing::TEvPlanStep& ev)
{
    THashMap<TActorId, TVector<ui64>> txAcks;

    for (auto& m : ev.Record.GetTransactions()) {
        PQ_ENSURE(m.HasTxId());

        if (m.HasAckTo()) {
            TActorId txOwner = ActorIdFromProto(m.GetAckTo());
            if (txOwner) {
                txAcks[txOwner].push_back(m.GetTxId());
            }
        }
    }

    const ui64 step = ev.Record.GetStep();

    SendPlanStepAck(ctx, step, txAcks);
    SendPlanStepAccepted(ctx, receiver, step);
}

void TPersQueue::SendPlanStepAck(const TActorContext& ctx,
                                 ui64 step,
                                 const THashMap<TActorId, TVector<ui64>>& txAcks)
{
    for (auto& [actorId, txIds] : txAcks) {
        auto event = std::make_unique<TEvTxProcessing::TEvPlanStepAck>(TabletID(),
                                                                       step,
                                                                       txIds.begin(), txIds.end());
        ctx.Send(actorId, event.release());
    }
}

void TPersQueue::SendPlanStepAccepted(const TActorContext& ctx,
                                      const TActorId& actorId,
                                      ui64 step)
{
    auto event = std::make_unique<TEvTxProcessing::TEvPlanStepAccepted>(TabletID(), step);

    ctx.Send(actorId, event.release());
}

void TPersQueue::ProcessWriteTxs(const TActorContext& ctx,
                                 NKikimrClient::TKeyValueRequest& request)
{
    PQ_ENSURE(!WriteTxsInProgress);

    if (!WriteTxs.empty() && HasTxPersistSpan && !WriteTxsSpan) {
        WriteTxsSpan = GenerateSpan("Topic.Transaction.WriteTxs", WriteTxsSpanVerbosity);
    }

    for (auto& [txId, state] : WriteTxs) {
        // There may be cases when in one iteration of a record we change the state of a transaction and delete it
        auto tx = GetTransaction(ctx, txId);
        if (tx) {
            // таблетка PQ сохраняет только после TEvProposeTransaction
            PQ_ENSURE(state == NKikimrPQ::TTransaction::PREPARED,
                {"txId", txId},
                {"state", NKikimrPQ::TTransaction_EState_Name(state)});

            LOG_D("Persist state for TxId",
                {"state", NKikimrPQ::TTransaction_EState_Name(state)},
                {"txId", txId});
            tx->AddCmdWrite(request, state);

            ChangedTxs.emplace(tx->Step, txId);

            tx->BeginPersistSpan(TabletID(), state, WriteTxsSpan.GetTraceId());
        }
    }

    WriteTxs.clear();
}

void TPersQueue::ProcessDeleteTxs(const TActorContext& ctx,
                                  NKikimrClient::TKeyValueRequest& request)
{
    PQ_ENSURE(!WriteTxsInProgress);

    if (!DeleteTxs.empty() && HasTxDeleteSpan && !WriteTxsSpan) {
        WriteTxsSpan = GenerateSpan("Topic.Transaction.WriteTxs", WriteTxsSpanVerbosity);
    }

    for (ui64 txId : DeleteTxs) {
        LOG_D("Delete key for TxId",
            {"txId", txId});
        AddCmdDeleteTx(request, txId);

        auto tx = GetTransaction(ctx, txId);
        if (tx) {
            tx->BeginDeleteSpan(TabletID(), WriteTxsSpan.GetTraceId());

            ChangedTxs.emplace(tx->Step, txId);
        }
    }

    DeleteTxs.clear();
}

void TPersQueue::AddCmdDeleteTx(NKikimrClient::TKeyValueRequest& request,
                                ui64 txId)
{
    auto range = request.AddCmdDeleteRange()->MutableRange();
    range->SetFrom(GetTxKey(txId));
    range->SetIncludeFrom(true);
    range->SetTo(GetTxKey(txId + 1));
    range->SetIncludeTo(false);
}

void TPersQueue::AddCmdWriteTabletTxInfo(NKikimrClient::TKeyValueRequest& request)
{
    NKikimrPQ::TTabletTxInfo info;
    SavePlanStep(info);
    SaveTxWrites(info);

    TString value;
    PQ_ENSURE(info.SerializeToString(&value));

    auto command = request.AddCmdWrite();
    command->SetKey(KeyTxInfo());
    command->SetValue(value);
    command->SetStorageChannel(NKikimrClient::TKeyValueRequest::INLINE);
}

void TPersQueue::SavePlanStep(NKikimrPQ::TTabletTxInfo& info)
{
    info.SetPlanStep(PlanStep);
    info.SetPlanTxId(PlanTxId);

    info.SetExecStep(ExecStep);
    info.SetExecTxId(ExecTxId);
}

void TPersQueue::SaveTxWrites(NKikimrPQ::TTabletTxInfo& info)
{
    auto persistTxWriteMeta = [](const TWriteId& writeId, const TTxWriteInfo& txWriteInfo,
                                  NKikimrPQ::TTabletTxInfo::TTxWriteInfo& infoToPersist) {
        // TTxWriteInfo.KafkaTransaction is not read by current code (type comes from WriteId).
        // Persist it for rolling-upgrade compatibility with older PQ tablet binaries.
        if (writeId.IsKafkaApiTransaction()) {
            infoToPersist.SetKafkaTransaction(true);
        }
        if (txWriteInfo.KafkaTransaction) {
            infoToPersist.SetCreatedAt(txWriteInfo.CreatedAt.MilliSeconds());
        }
    };

    for (auto& [writeId, write] : TxWrites) {
        if (write.Partitions.empty()) {
            auto* txWrite = info.MutableTxWrites()->Add();
            SetWriteId(*txWrite, writeId);
            persistTxWriteMeta(writeId, write, *txWrite);
        } else {
            for (auto [partitionId, shadowPartitionId] : write.Partitions) {
                auto* txWrite = info.MutableTxWrites()->Add();
                SetWriteId(*txWrite, writeId);
                persistTxWriteMeta(writeId, write, *txWrite);
                txWrite->SetOriginalPartitionId(partitionId);
                txWrite->SetInternalPartitionId(shadowPartitionId.InternalPartitionId);
            }
        }
    }

    info.SetNextSupportivePartitionId(NextSupportivePartitionId);
}

void TPersQueue::ScheduleProposeTransactionResult(const TDistributedTransaction& tx)
{
    LOG_D("Schedule TEvProposeTransactionResult(PREPARED)");
    auto event = std::make_unique<TEvPersQueue::TEvProposeTransactionResult>();

    event->Record.SetOrigin(TabletID());
    event->Record.SetStatus(NKikimrPQ::TEvProposeTransactionResult::PREPARED);
    event->Record.SetTxId(tx.TxId);
    event->Record.SetMinStep(tx.MinStep);
    event->Record.SetMaxStep(tx.MaxStep);

    if (ProcessingParams) {
        event->Record.MutableDomainCoordinators()->CopyFrom(ProcessingParams->GetCoordinators());
    }

    RepliesToActor.emplace_back(tx.SourceActor, std::move(event));
}

void TPersQueue::SendEvReadSetToReceivers(const TActorContext& ctx,
                                          TDistributedTransaction& tx)
{
    NKikimrTx::TReadSetData data;
    data.SetDecision(tx.SelfDecision);
    if (tx.PartitionsData.PartitionSize()) {
        data.MutableData()->PackFrom(tx.PartitionsData);
    }

    TString body;
    PQ_ENSURE(data.SerializeToString(&body));

    LOG_I("Send TEvTxProcessing::TEvReadSet to receivers. Wait TEvTxProcessing::TEvReadSet from senders",
        {"txPredicateRecipientsSize", tx.PredicateRecipients.size()},
        {"txPredicatesReceivedSize", tx.PredicatesReceived.size()});
    for (auto& [receiverId, _] : tx.PredicateRecipients) {
        if (receiverId != TabletID()) {
            auto event = std::make_unique<TEvTxProcessing::TEvReadSet>(tx.Step,
                                                                       tx.TxId,
                                                                       TabletID(),
                                                                       receiverId,
                                                                       TabletID(),
                                                                       body,
                                                                       0);
            LOG_I("Send TEvReadSet to tablet tx",
                {"receiverId", receiverId},
                {"txId", tx.TxId});
            SendToPipe(receiverId, tx, std::move(event), ctx);
        }
    }
}

void TPersQueue::SendEvReadSetAckToSenders(const TActorContext& ctx,
                                           TDistributedTransaction& tx)
{
    LOG_D("TPersQueue::SendEvReadSetAckToSenders");
    for (auto& [target, event] : tx.ReadSetAcks) {
        LOG_I("Send TEvTxProcessing::TEvReadSetAck",
            {"toString", event->ToString()});
        ctx.Send(target, event.release());
    }
}

TMaybe<TPartitionId> TPersQueue::FindPartitionId(const NKikimrPQ::TDataTransaction& txBody) const
{
    auto hasWriteOperation = [](const auto& txBody) {
        for (const auto& o : txBody.GetOperations()) {
            if (IsWriteTxOperation(o)) {
                return true;
            }
        }
        return false;
    };

    ui32 partitionId = txBody.GetOperations(0).GetPartitionId();

    if (txBody.HasWriteId() && hasWriteOperation(txBody)) {
        const TWriteId writeId = GetWriteId(txBody);
        if (!TxWrites.contains(writeId)) {
            if (writeId.IsKafkaApiTransaction()) {
                return TPartitionId(partitionId);
            }
            LOG_W("Unknown WriteId",
                {"writeId", writeId});
            return Nothing();
        }

        const TTxWriteInfo& writeInfo = TxWrites.at(writeId);
        if (!writeInfo.Partitions.contains(partitionId)) {
            if (writeId.IsKafkaApiTransaction()) {
                return TPartitionId(partitionId);
            }
            LOG_W("Unknown partition for WriteId",
                {"partitionId", partitionId},
                {"writeId", writeId});
            return Nothing();
        }

        return writeInfo.Partitions.at(partitionId);
    } else {
        return TPartitionId(partitionId);
    }
}

void TPersQueue::SendEvTxCalcPredicateToPartitions(const TActorContext& ctx,
                                                   TDistributedTransaction& tx)
{
    auto OriginalPartitionExists = [this](ui32 partitionId) {
        return Partitions.contains(TPartitionId(partitionId));
    };

    // if the predicate is violated, the transaction will end with the ABORTED code
    bool forcePredicateFalse = false;
    THashMap<ui32, std::unique_ptr<TEvPQ::TEvTxCalcPredicate>> events;

    for (auto& operation : tx.Operations) {
        ui32 originalPartitionId = operation.GetPartitionId();

        if (!OriginalPartitionExists(originalPartitionId)) {
            forcePredicateFalse = true;
            continue;
        }

        auto& event = events[originalPartitionId];
        if (!event) {
            event = std::make_unique<TEvPQ::TEvTxCalcPredicate>(tx.Step, tx.TxId);
        }

        if (HasTopicReadCommit(operation)) {
            if (!GetReadOnlyCheckCommitedToFinish(operation)
                && IsConsumerOffsetCommitDisabled(GetReadConsumer(operation), ctx)) {
                forcePredicateFalse = true;
            }

            event->AddOperation(GetReadConsumer(operation),
                                GetReadCommitOffsetsBegin(operation),
                                GetReadCommitOffsetsEnd(operation),
                                GetReadForceCommit(operation),
                                GetReadKillReadSession(operation),
                                GetReadOnlyCheckCommitedToFinish(operation),
                                GetReadSessionId(operation));
        }
        if (HasKafkaReadCommit(operation)) {
            if (IsConsumerOffsetCommitDisabled(GetReadConsumer(operation), ctx)) {
                forcePredicateFalse = true;
            }
            Y_VALIDATE(operation.GetRead().GetKafka().HasCommitOffsetsEnd(),
                "kafka read commit operation without CommitOffsetsEnd");
            event->AddKafkaOffsetCommitOperation(GetReadConsumer(operation), GetReadCommitOffsetsEnd(operation));
        }
        if (IsDeferredPublicationFinalizeOperation(operation)) {
            event->DeferredFinalizeOp = operation.GetWrite().GetDeferredPublication().GetOp();
        }
    }

    if (tx.WriteId.Defined()) {
        const TWriteId& writeId = *tx.WriteId;
        if (TxWrites.contains(writeId)) {
            const TTxWriteInfo& writeInfo = TxWrites.at(writeId);

            for (auto& [originalPartitionId, partitionId] : writeInfo.Partitions) {
                if (!OriginalPartitionExists(originalPartitionId)) {
                    LOG_W("Unknown partition for TxId",
                        {"originalPartitionId", originalPartitionId},
                        {"txId", tx.TxId});
                    forcePredicateFalse = true;
                    continue;
                }

                auto& event = events[originalPartitionId];
                if (!event) {
                    event = std::make_unique<TEvPQ::TEvTxCalcPredicate>(tx.Step, tx.TxId);
                }

                if (!Partitions.contains(partitionId)) {
                    LOG_W("Unknown partition for TxId",
                        {"partitionId", partitionId},
                        {"txId", tx.TxId});
                    forcePredicateFalse = true;
                    continue;
                }

                const TPartitionInfo& partition = Partitions.at(partitionId);

                event->SupportivePartitionActor = partition.Actor;
                event->SetSkipSrcIdInfo(tx.GetSkipSrcIdInfo());
            }
        } else if (!writeId.IsKafkaApiTransaction()) {
            LOG_W("Unknown WriteId for TxId",
                {"writeId", writeId},
                {"txId", tx.TxId});
            forcePredicateFalse = true;
        } else {
            LOG_D("Kafka commit with no writes for TxId",
                {"writeId", writeId},
                {"txId", tx.TxId});
        }
    }

    for (auto& [originalPartitionId, event] : events) {
        TPartitionId partitionId(originalPartitionId);
        const TPartitionInfo& partition = Partitions.at(partitionId);

        event->ForcePredicateFalse = forcePredicateFalse;

        ctx.Send(partition.Actor, event.release(),
                 0, 0,
                 tx.GetExecuteSpanTraceId());
    }

    tx.PartitionRepliesCount = 0;
    tx.PartitionRepliesExpected = events.size();
}

void TPersQueue::SendEvTxCommitToPartitions(const TActorContext& ctx,
                                            TDistributedTransaction& tx)
{
    LOG_T("Commit TxId",
        {"txId", tx.TxId});

    const auto serializedTx = tx.Serialize(NKikimrPQ::TTransaction::EXECUTED);
    TMaybe<NKikimrPQ::TPQTabletConfig> tabletConfig;

    if (tx.Kind == NKikimrPQ::TTransaction::KIND_CONFIG) {
        tabletConfig = tx.TabletConfig;
    }

    auto graph = MakePartitionGraph(tx.TabletConfig);
    for (const ui32 partitionId : tx.Partitions) {
        auto explicitMessageGroups = CreateExplicitMessageGroups(tx.BootstrapConfig, tx.PartitionsData, tx.TabletConfig, graph, partitionId);
        auto event = std::make_unique<TEvPQ::TEvTxCommit>(tx.Step, tx.TxId, explicitMessageGroups);

        event->SerializedTx = serializedTx;

        if (tabletConfig.Defined()) {
            event->TabletConfig = std::move(*tabletConfig);
            event->BootstrapConfig = tx.BootstrapConfig;
            event->PartitionsData = tx.PartitionsData;

            tabletConfig = Nothing();
        }

        auto p = Partitions.find(TPartitionId(partitionId));
        PQ_ENSURE(p != Partitions.end(),
            {"partitionId", partitionId},
            {"txId", tx.TxId});

        ctx.Send(p->second.Actor, event.release(),
                 0, 0,
                 tx.GetExecuteSpanTraceId());
    }

    tx.PartitionRepliesCount = 0;
    tx.PartitionRepliesExpected = tx.Partitions.size();
}

void TPersQueue::SendEvTxRollbackToPartitions(const TActorContext& ctx,
                                              TDistributedTransaction& tx)
{
    LOG_T("Rollback TxId",
        {"txId", tx.TxId});

    TMaybe<NKikimrPQ::TTransaction> serializedTx = tx.Serialize(NKikimrPQ::TTransaction::EXECUTED);

    for (ui32 partitionId : tx.Partitions) {
        auto event = std::make_unique<TEvPQ::TEvTxRollback>(tx.Step, tx.TxId);

        if (serializedTx.Defined()) {
            event->SerializedTx = std::move(*serializedTx);
            serializedTx = Nothing();
        }

        auto p = Partitions.find(TPartitionId(partitionId));
        PQ_ENSURE(p != Partitions.end(),
            {"partitionId", partitionId},
            {"txId", tx.TxId});

        ctx.Send(p->second.Actor, event.release(),
                 0, 0,
                 tx.GetExecuteSpanTraceId());
    }

    tx.PartitionRepliesCount = 0;
    tx.PartitionRepliesExpected = tx.Partitions.size();
}

void TPersQueue::SendEvProposeTransactionResult(const TActorContext& ctx,
                                                TDistributedTransaction& tx)
{
    auto result = std::make_unique<TEvPersQueue::TEvProposeTransactionResult>();
    auto status =
        (tx.GetDecision() == NKikimrTx::TReadSetData::DECISION_COMMIT) ? NKikimrPQ::TEvProposeTransactionResult::COMPLETE : NKikimrPQ::TEvProposeTransactionResult::ABORTED;

    result->Record.SetOrigin(TabletID());
    result->Record.SetStatus(status);
    result->Record.SetTxId(tx.TxId);
    result->Record.SetStep(tx.Step);

    if (tx.Error.Defined() && tx.Error->GetKind() != NKikimrPQ::TError::OK) {
        auto* error = result->Record.MutableErrors()->Add();
        *error = *tx.Error;
    }

    LOG_D("Send TEvPersQueue::TEvProposeTransactionResult",
        {"txId", tx.TxId},
        {"status", NKikimrPQ::TEvProposeTransactionResult_EStatus_Name(result->Record.GetStatus())});
    ctx.Send(tx.SourceActor, std::move(result));
}

void TPersQueue::SendToPipe(ui64 tabletId,
                            TDistributedTransaction& tx,
                            std::unique_ptr<TEvTxProcessing::TEvReadSet> event,
                            const TActorContext& ctx)
{
    PQ_ENSURE(event);

    BindTxToPipe(tabletId, tx.TxId);
    tx.BindMsgToPipe(tabletId, *event);
    PipeClientCache->Send(ctx, tabletId, event.release());
}

void TPersQueue::BindTxToPipe(ui64 tabletId, ui64 txId)
{
    BindedTxs[tabletId].insert(txId);
}

void TPersQueue::UnbindTxFromPipe(ui64 tabletId, ui64 txId)
{
    if (auto p = BindedTxs.find(tabletId); p != BindedTxs.end()) {
        p->second.erase(txId);

        if (p->second.empty()) {
            BindedTxs.erase(p);
        }
    }
}

const THashSet<ui64>& TPersQueue::GetBindedTxs(ui64 tabletId)
{
    if (auto p = BindedTxs.find(tabletId); p != BindedTxs.end()) {
        return p->second;
    }

    static THashSet<ui64> empty;

    return empty;
}

TDistributedTransaction* TPersQueue::GetTransaction(const TActorContext& ctx,
                                                    ui64 txId)
{
    Y_UNUSED(ctx);
    auto p = Txs.find(txId);
    if (p == Txs.end()) {
        LOG_W("Unknown transaction",
            {"txId", txId});
        return nullptr;
    }
    return &p->second;
}

void TPersQueue::PushTxInQueue(TDistributedTransaction& tx, TDistributedTransaction::EState state)
{
    auto& txQueue = TxsOrder[state];
    txQueue.push_back(tx.TxId);
    tx.Pending = txQueue.size() > 1;
}

void TPersQueue::ChangeTxState(TDistributedTransaction& tx,
                               TDistributedTransaction::EState newState)
{
    LOG_I("TxId moved",
        {"txId", tx.TxId},
        {"txState", NKikimrPQ::TTransaction_EState_Name(tx.State)},
        {"newState", NKikimrPQ::TTransaction_EState_Name(newState)});

    tx.State = newState;
}

bool TPersQueue::TryChangeTxState(TDistributedTransaction& tx,
                                  TDistributedTransaction::EState newState)
{
    auto oldState = tx.State;
    PQ_ENSURE(TxsOrder.contains(oldState) || (oldState == NKikimrPQ::TTransaction::PLANNING),
        {"txId", tx.TxId},
        {"state", NKikimrPQ::TTransaction_EState_Name(oldState)});

    if (oldState != NKikimrPQ::TTransaction::PLANNING) {
        PQ_ENSURE(TxsOrder.contains(oldState),
            {"txId", tx.TxId},
            {"state", NKikimrPQ::TTransaction_EState_Name(oldState)});
        PQ_ENSURE(TxsOrder[oldState].front() == tx.TxId,
            {"txId", tx.TxId},
            {"state", NKikimrPQ::TTransaction_EState_Name(oldState)},
            {"frontTxId", TxsOrder[oldState].front()});
    }

    ChangeTxState(tx, newState);

    if (oldState != NKikimrPQ::TTransaction::PLANNING) {
        TxsOrder[oldState].pop_front();
    }
    if (TxsOrder.contains(newState)) {
        PushTxInQueue(tx, newState);
    }

    return true;
}

bool TPersQueue::CanExecute(const TDistributedTransaction& tx)
{
    if (tx.Pending) {
        return false;
    }

    if (!TxsOrder.contains(tx.State)) {
        return true;
    }

    auto& txQueue = TxsOrder[tx.State];
    PQ_ENSURE(!txQueue.empty(),
        {"txId", tx.TxId},
        {"state", NKikimrPQ::TTransaction_EState_Name(tx.State)});

    LOG_D("TxId State FrontTxId",
        {"txId", tx.TxId},
        {"txState", NKikimrPQ::TTransaction_EState_Name(tx.State)},
        {"txQueueFront", txQueue.front()});

    return txQueue.front() == tx.TxId;
}

void TPersQueue::TryExecuteTxs(const TActorContext& ctx,
                               TDistributedTransaction& tx)
{
    LOG_D("Try execute txs with state",
        {"txState", NKikimrPQ::TTransaction_EState_Name(tx.State)});

    TDistributedTransaction::EState oldState = tx.State;

    CheckTxState(ctx, tx);

    if (!TxsOrder.contains(oldState)) {
        // This transaction is either not scheduled or has already been completed.
        return;
    }

    if (oldState == tx.State) {
        // The transaction status has not changed. There is no point in watching the transactions behind her.
        LOG_D("TxId status has not changed",
            {"txId", tx.TxId});
        return;
    }

    auto& txQueue = TxsOrder[oldState];
    while (!txQueue.empty()) {
        LOG_D("There are txs in the queue",
            {"txQueueSize", txQueue.size()},
            {"oldState", NKikimrPQ::TTransaction_EState_Name(oldState)});
        ui64 txId = txQueue.front();
        PQ_ENSURE(Txs.contains(txId),
            {"unknownTxId", txId});
        auto& tx = Txs.at(txId);
        LOG_D("Try execute TxId Pending",
            {"txId", tx.TxId},
            {"txPending", tx.Pending});

        if (!tx.Pending) {
            // The transaction was not postponed for execution.
            break;
        }
        tx.Pending = false;

        CheckTxState(ctx, tx);

        if (oldState == tx.State) {
            // The transaction status has not changed. There is no point in watching the transactions behind her.
            LOG_D("TxId status has not changed",
                {"txId", tx.TxId});
            break;
        }
    }
}

void TPersQueue::CheckTxState(const TActorContext& ctx,
                              TDistributedTransaction& tx)
{
    LOG_D("TxId State",
        {"txId", tx.TxId},
        {"txState", NKikimrPQ::TTransaction_EState_Name(tx.State)});

    if (!CanExecute(tx)) {
        LOG_D("Can't execute TxId Pending",
            {"txId", tx.TxId},
            {"txPending", tx.Pending});
        tx.Pending = true;
        LOG_D("Wait for TxId",
            {"txId", tx.TxId});
        return;
    }
    if (tx.WriteInProgress) {
        if (tx.State == NKikimrPQ::TTransaction::EXECUTED) {
            LOG_I("You cannot send TEvReadSetAck for until the EXECUTED state is saved",
                {"txId", tx.TxId});
        }
        return;
    }

    switch (tx.State) {
    case NKikimrPQ::TTransaction::UNKNOWN:
        PQ_ENSURE(tx.TxId != Max<ui64>(),
            {"txId", tx.TxId});

        WriteTx(tx, NKikimrPQ::TTransaction::PREPARED);
        ScheduleProposeTransactionResult(tx);

        ChangeTxState(tx, NKikimrPQ::TTransaction::PREPARING);

        break;

    case NKikimrPQ::TTransaction::PREPARING:
        PQ_ENSURE(!tx.WriteInProgress,
            {"txId", tx.TxId});

        // scheduled events will be sent to EndWriteTxs

        ChangeTxState(tx, NKikimrPQ::TTransaction::PREPARED);

        break;

    case NKikimrPQ::TTransaction::PREPARED:
        PQ_ENSURE(tx.Step != Max<ui64>(),
            {"txId", tx.TxId});

        ChangeTxState(tx, NKikimrPQ::TTransaction::PLANNING);

        [[fallthrough]];

    case NKikimrPQ::TTransaction::PLANNING:
        PQ_ENSURE(!tx.WriteInProgress,
            {"txId", tx.TxId});

        // scheduled events will be sent to EndWriteTxs

        TryChangeTxState(tx, NKikimrPQ::TTransaction::PLANNED);

        if (tx.TxId != TxsOrder[tx.State].front()) {
            break;
        }

        [[fallthrough]];

    case NKikimrPQ::TTransaction::PLANNED:
        PQ_ENSURE(tx.TxId == TxsOrder[tx.State].front(),
            {"txId", tx.TxId},
            {"frontTxId", TxsOrder[tx.State].front()});
        LOG_D("TxQueue.size",
            {"txQueueSize", TxQueue.size()});

        MoveTopTxToCalculating(tx, ctx);

        if (tx.Kind != NKikimrPQ::TTransaction::KIND_DATABASE_READ_ONLY || tx.Pending) {
            break;
        }
        // A mode transaction has no partition predicate replies to wake it.
        // Continue immediately only when it is first in the calculation queue.
        [[fallthrough]];

    case NKikimrPQ::TTransaction::CALCULATING:
        PQ_ENSURE(tx.TxId == TxsOrder[tx.State].front(),
            {"txId", tx.TxId},
            {"frontTxId", TxsOrder[tx.State].front()});
        PQ_ENSURE(tx.PartitionRepliesCount <= tx.PartitionRepliesExpected,
            {"txId", tx.TxId},
            {"partitionRepliesCount", tx.PartitionRepliesCount},
            {"partitionRepliesExpected", tx.PartitionRepliesExpected});

        LOG_D("Responses received from the partitions ",
            {"txPartitionRepliesCount", tx.PartitionRepliesCount},
            {"txPartitionRepliesExpected", tx.PartitionRepliesExpected});

        if (tx.PartitionRepliesCount != tx.PartitionRepliesExpected) {
            break;
        }

        switch (tx.Kind) {
        case NKikimrPQ::TTransaction::KIND_DATABASE_READ_ONLY:
        case NKikimrPQ::TTransaction::KIND_DATA:
        case NKikimrPQ::TTransaction::KIND_CONFIG:
            TryChangeTxState(tx, NKikimrPQ::TTransaction::CALCULATED);

            break;

        case NKikimrPQ::TTransaction::KIND_UNKNOWN:
            PQ_ENSURE(false);
        }

        [[fallthrough]];

    case NKikimrPQ::TTransaction::CALCULATED:
        PQ_ENSURE(tx.TxId == TxsOrder[tx.State].front(),
            {"txId", tx.TxId},
            {"frontTxId", TxsOrder[tx.State].front()});

        TryChangeTxState(tx, NKikimrPQ::TTransaction::WAIT_RS);

        tx.BeginWaitRSAcksSpan(TabletID());

        SendEvReadSetToReceivers(ctx, tx);

        if (tx.TxId != TxsOrder[tx.State].front()) {
            break;
        }

        [[fallthrough]];

    case NKikimrPQ::TTransaction::WAIT_RS:
        PQ_ENSURE(tx.TxId == TxsOrder[tx.State].front(),
            {"txId", tx.TxId},
            {"frontTxId", TxsOrder[tx.State].front()});

        LOG_D("HaveParticipantsDecision",
            {"txHaveParticipantsDecision", tx.HaveParticipantsDecision()});

        if (tx.HaveParticipantsDecision()) {
            tx.EndWaitRSSpan();

            if (tx.GetDecision() == NKikimrTx::TReadSetData::DECISION_COMMIT) {
                SendEvTxCommitToPartitions(ctx, tx);
            } else {
                SendEvTxRollbackToPartitions(ctx, tx);
            }

            TryChangeTxState(tx, NKikimrPQ::TTransaction::EXECUTING);
        } else {
            break;
        }

        if (tx.TxId != TxsOrder[tx.State].front()) {
            break;
        }

        [[fallthrough]];

    case NKikimrPQ::TTransaction::EXECUTING:
        PQ_ENSURE(tx.TxId == TxsOrder[tx.State].front(),
            {"txId", tx.TxId},
            {"frontTxId", TxsOrder[tx.State].front()});
        PQ_ENSURE(tx.PartitionRepliesCount <= tx.PartitionRepliesExpected,
            {"txId", tx.TxId},
            {"partitionRepliesCount", tx.PartitionRepliesCount},
            {"partitionRepliesExpected", tx.PartitionRepliesExpected});

        LOG_D("Responses received from the partitions ",
            {"txPartitionRepliesCount", tx.PartitionRepliesCount},
            {"txPartitionRepliesExpected", tx.PartitionRepliesExpected});

        if (tx.PartitionRepliesCount != tx.PartitionRepliesExpected) {
            break;
        }

        if (tx.Kind == NKikimrPQ::TTransaction::KIND_DATABASE_READ_ONLY
            && !ApplyDatabaseReadOnly(tx, ctx))
        {
            break;
        }
        tx.EndExecuteSpan();

        SendEvProposeTransactionResult(ctx, tx);
        LOG_I("Complete TxId",
            {"txId", tx.TxId});

        switch (tx.Kind) {
        case NKikimrPQ::TTransaction::KIND_DATA:
            break;
        case NKikimrPQ::TTransaction::KIND_DATABASE_READ_ONLY:
            break;
        case NKikimrPQ::TTransaction::KIND_CONFIG:
            ApplyNewConfig(tx.TabletConfig, ctx);
            break;
        case NKikimrPQ::TTransaction::KIND_UNKNOWN:
            PQ_ENSURE(false);
        }

        TryChangeTxState(tx, NKikimrPQ::TTransaction::EXECUTED);

        [[fallthrough]];

    case NKikimrPQ::TTransaction::EXECUTED:
        PQ_ENSURE(tx.TxId == TxsOrder[tx.State].front(),
            {"txId", tx.TxId},
            {"frontTxId", TxsOrder[tx.State].front()});
        PQ_ENSURE(tx.TxId == TxQueue.front().second,
            {"txId", tx.TxId},
            {"frontTxId", TxQueue.front().second});
        PQ_ENSURE(!tx.WriteInProgress,
            {"txId", tx.TxId});

        PopTxFromQueue();

        SendAcksForCompletedPlanSteps(ctx);
        SendEvReadSetAckToSenders(ctx, tx);
        TryReturnTabletStateAll(ctx);

        LOG_I("Delete partitions for TxId",
            {"txId", tx.TxId});
        BeginDeletePartitions(tx);

        TryChangeTxState(tx, NKikimrPQ::TTransaction::WAIT_RS_ACKS);

        [[fallthrough]];

    case NKikimrPQ::TTransaction::WAIT_RS_ACKS:
        LOG_D("HaveAllRecipientsReceive AllSupportivePartitionsHaveBeenDeleted",
            {"txHaveAllRecipientsReceive", tx.HaveAllRecipientsReceive()},
            {"allSupportivePartitionsDeleted", AllSupportivePartitionsHaveBeenDeleted(tx.WriteId)});
        if (tx.HaveAllRecipientsReceive() && AllSupportivePartitionsHaveBeenDeleted(tx.WriteId)) {
            tx.EndWaitRSAcksSpan();

            DeleteTx(tx);
            // implicitly switch to the state DELETING
        }

        break;

    case NKikimrPQ::TTransaction::EXPIRED:
    case NKikimrPQ::TTransaction::CANCELED:
        LOG_D("AllSupportivePartitionsHaveBeenDeleted",
            {"allSupportivePartitionsDeleted", AllSupportivePartitionsHaveBeenDeleted(tx.WriteId)});
        if (AllSupportivePartitionsHaveBeenDeleted(tx.WriteId)) {
            DeleteTx(tx);
            // implicitly switch to the state DELETING
        }

        break;

    case NKikimrPQ::TTransaction::DELETING:
        // The PQ tablet has persisted its state. Now she can delete the transaction and take the next one.
        TMaybe<TWriteId> writeId = tx.WriteId; // copy writeId to save for kafka transaction after erase
        DeleteWriteId(writeId);
        LOG_I("Delete TxId",
            {"txId", tx.TxId});
        Txs.erase(tx.TxId);
        SetTxInFlyCounter();

        // If this was the last transaction, then you need to send responses to messages about changes
        // in the status of the PQ tablet (if they came)
        TryReturnTabletStateAll(ctx);

        TryContinueKafkaWrites(writeId, ctx);
        break;
    }
}

bool TPersQueue::AllSupportivePartitionsHaveBeenDeleted(const TMaybe<TWriteId>& writeId) const
{
    if (!writeId.Defined() || !TxWrites.contains(*writeId)) {
        return true;
    }

    const TTxWriteInfo& writeInfo = TxWrites.at(*writeId);

    LOG_D("WriteId",
        {"writeId", *writeId},
        {"partitionsSize", writeInfo.Partitions.size()});
    bool deleted =
        writeInfo.Partitions.empty()
        ;

    return deleted;
}

void TPersQueue::DeleteWriteId(const TMaybe<TWriteId>& writeId)
{
    if (!writeId.Defined() || !TxWrites.contains(*writeId)) {
        return;
    }

    LOG_I("Delete WriteId",
        {"writeId", *writeId});
    TxWrites.erase(*writeId);
}

void TPersQueue::WriteTx(TDistributedTransaction& tx, NKikimrPQ::TTransaction::EState state)
{
    WriteTxs[tx.TxId] = state;

    if (auto traceId = tx.GetExecuteSpanTraceId(); traceId) {
        HasTxPersistSpan = true;
        WriteTxsSpanVerbosity = traceId.GetVerbosity();
    }

    tx.WriteInProgress = true;
}

void TPersQueue::DeleteTx(TDistributedTransaction& tx)
{
    LOG_D("Add an TxId to the list for deletion",
        {"txId", tx.TxId});

    DeleteTxs.insert(tx.TxId);

    if (auto traceId = tx.GetExecuteSpanTraceId(); traceId) {
        HasTxDeleteSpan = true;
        WriteTxsSpanVerbosity = traceId.GetVerbosity();
    }

    ChangeTxState(tx, NKikimrPQ::TTransaction::DELETING);

    tx.WriteInProgress = true;
}

void TPersQueue::SendReplies(const TActorContext& ctx)
{
    for (auto& [actorId, event] : RepliesToActor) {
        ctx.Send(actorId, event.release());
    }
    RepliesToActor.clear();
}

void TPersQueue::CheckChangedTxStates(const TActorContext& ctx)
{
    for (const auto& p : ChangedTxs) {
        ui64 txId = p.second;
        auto tx = GetTransaction(ctx, txId);
        PQ_ENSURE(tx,
            {"txId", txId});

        tx->WriteInProgress = false;

        tx->EndPersistSpan();
        tx->EndDeleteSpan();

        TryExecuteTxs(ctx, *tx);
    }

    HasTxPersistSpan = false;
    HasTxDeleteSpan = false;

    if (WriteTxsSpan) {
        WriteTxsSpan.End();
        WriteTxsSpan = {};
    }

    ChangedTxs.clear();
}

void TPersQueue::InitProcessingParams(const TActorContext& ctx)
{
    if (Info()->TenantPathId) {
        UseMediatorTimeCast = true;
        StartWatchingTenantPathId(ctx);
        return;
    }

    ProcessingParams = ExtractProcessingParams(*AppData(ctx)->DomainsInfo->GetDomain());

    InitMediatorTimeCast(ctx);
}

void TPersQueue::InitMediatorTimeCast(const TActorContext& ctx)
{
    PQ_ENSURE(ProcessingParams);

    if (ProcessingParams->MediatorsSize()) {
        UseMediatorTimeCast = true;
        MediatorTimeCastRegisterTablet(ctx);
    } else {
        UseMediatorTimeCast = false;

        TryWriteTxs(ctx);
    }
}

bool TPersQueue::ReadyForDroppedReply() const
{
    if (TabletState != NKikimrPQ::EDropped) {
        return false;
    }

    for (const auto& [_, tx] : Txs) {
        switch (tx.Kind) {
        case NKikimrPQ::TTransaction::KIND_DATA:
            if (tx.State < NKikimrPQ::TTransaction::EXECUTED) {
                return false;
            }
            break;
        case NKikimrPQ::TTransaction::KIND_DATABASE_READ_ONLY:
        case NKikimrPQ::TTransaction::KIND_CONFIG:
            if ((tx.State < NKikimrPQ::TTransaction::EXECUTED) &&
                (tx.Step != Max<ui64>())) {
                return false;
            }
            break;
        case NKikimrPQ::TTransaction::KIND_UNKNOWN:
            PQ_ENSURE(false);
        }
    }

    return EvProposeTransactionQueue.empty();
}

void TPersQueue::SendProposeTransactionResult(const TActorId& target,
                                              ui64 txId,
                                              NKikimrPQ::TEvProposeTransactionResult::EStatus status,
                                              NKikimrPQ::TError::EKind kind,
                                              const TString& reason,
                                              const TActorContext& ctx)
{
    auto event = std::make_unique<TEvPersQueue::TEvProposeTransactionResult>();

    event->Record.SetOrigin(TabletID());
    event->Record.SetStatus(status);
    event->Record.SetTxId(txId);

    if (kind != NKikimrPQ::TError::OK) {
        auto* error = event->Record.MutableErrors()->Add();
        error->SetKind(kind);
        error->SetReason(reason);
    }

    LOG_I("Send TEvPersQueue::TEvProposeTransactionResult",
        {"txId", txId},
        {"status", NKikimrPQ::TEvProposeTransactionResult_EStatus_Name(event->Record.GetStatus())});
    ctx.Send(target, std::move(event));
}

void TPersQueue::SendProposeTransactionAbort(const TActorId& target,
                                             ui64 txId,
                                             NKikimrPQ::TError::EKind kind,
                                             const TString& reason,
                                             const TActorContext& ctx)
{
    SendProposeTransactionResult(target,
                                 txId,
                                 NKikimrPQ::TEvProposeTransactionResult::ABORTED,
                                 kind,
                                 reason,
                                 ctx);
}

void TPersQueue::SendProposeTransactionOverloaded(const TActorId& target,
                                                  ui64 txId,
                                                  NKikimrPQ::TError::EKind kind,
                                                  const TString& reason,
                                                  const TActorContext& ctx)
{
    SendProposeTransactionResult(target,
                                 txId,
                                 NKikimrPQ::TEvProposeTransactionResult::OVERLOADED,
                                 kind,
                                 reason,
                                 ctx);
}

void TPersQueue::SendEvProposePartitionConfig(const TActorContext& ctx,
                                              TDistributedTransaction& tx)
{
    for (auto& [partitionId, partition] : Partitions) {
        if (partitionId.IsSupportivePartition()) {
            continue;
        }

        auto event = std::make_unique<TEvPQ::TEvProposePartitionConfig>(tx.Step, tx.TxId);

        event->TopicConverter = tx.TopicConverter;
        event->Config = tx.TabletConfig;

        ctx.Send(partition.Actor, std::move(event));
    }

    tx.PartitionRepliesCount = 0;
    tx.PartitionRepliesExpected = OriginalPartitionsCount;
}

TActorId TPersQueue::GetPartitionQuoter(const TPartitionId& partition) {
    if (!AppData()->PQConfig.GetQuotingConfig().GetEnableQuoting())
        return TActorId{};

    auto& quoterId = PartitionWriteQuoters[partition.OriginalPartitionId];
    if (!quoterId) {
        quoterId = RegisterWithSameMailbox(CreateWriteQuoter(
            AppData()->PQConfig,
            TopicConverter,
            Config,
            partition,
            SelfId(),
            TabletID(),
            Counters
        ));
    }
    return quoterId;
}

IActor* TPersQueue::CreatePartitionActor(const TPartitionId& partitionId,
                                             const NPersQueue::TTopicConverterPtr topicConverter,
                                             const NKikimrPQ::TPQTabletConfig& config,
                                             bool newPartition,
                                             const TActorContext& ctx)
{
    int channels = Info()->Channels.size() - NKeyValue::BLOB_CHANNEL; // channels 0,1 are reserved in tablet
    PQ_ENSURE(channels > 0);

    return NPQ::CreatePartitionActor(TabletID(),
                          partitionId,
                          ctx.SelfID,
                          GetGeneration(),
                          CacheActor,
                          topicConverter,
                          DCId,
                          IsServerless,
                          config,
                          Counters,
                          SubDomainOutOfSpace,
                          (ui32)channels,
                          GetPartitionQuoter(partitionId),
                          BatchProcessorActor,
                          SamplingControl,
                          newPartition);
}

void TPersQueue::CreateNewPartitions(NKikimrPQ::TPQTabletConfig& config,
                                     NPersQueue::TTopicConverterPtr topicConverter,
                                     const TActorContext& ctx)
{
    EnsurePartitionsAreNotDeleted(config);

    PQ_ENSURE(ConfigInited,
        {"configInited", static_cast<int>(ConfigInited)});

    for (const auto& partition : config.GetPartitions()) {
        const TPartitionId partitionId(partition.GetPartitionId());
        if (Partitions.contains(partitionId)) {
            continue;
        }

        CreateOriginalPartition(config,
                                topicConverter,
                                partitionId,
                                true,
                                ctx);
    }
}

void TPersQueue::EnsurePartitionsAreNotDeleted(const NKikimrPQ::TPQTabletConfig& config) const
{
    THashSet<ui32> was;
    for (const auto& partition : config.GetPartitions()) {
        was.insert(partition.GetPartitionId());
    }

    for (const auto& partition : Config.GetPartitions()) {
        PQ_ENSURE(was.contains(partition.GetPartitionId()),
            {"partitionId", partition.GetPartitionId()});
    }
}

void TPersQueue::BeginInitTransactions()
{
    Txs.clear();
    TxQueue.clear();

    InitTxsOrder();

    PlannedTxs.clear();
}

std::array<NKikimrPQ::TTransaction::EState, 6> GetTxsStatesDirectOrder()
{
    return {
        NKikimrPQ::TTransaction::PLANNED,
        NKikimrPQ::TTransaction::CALCULATING,
        NKikimrPQ::TTransaction::CALCULATED,
        NKikimrPQ::TTransaction::WAIT_RS,
        NKikimrPQ::TTransaction::EXECUTING,
        NKikimrPQ::TTransaction::EXECUTED
    };
}

std::array<NKikimrPQ::TTransaction::EState, 6> GetTxsStatesReverseOrder()
{
    auto states = GetTxsStatesDirectOrder();
    std::reverse(states.begin(), states.end());
    return states;
}

void TPersQueue::InitTxsOrder()
{
    TxsOrder.clear();

    static const auto txStates = GetTxsStatesDirectOrder();

    for (auto state : txStates) {
        TxsOrder[state].clear();
    }
}

void TPersQueue::EndInitTransactions()
{
    LOG_D("Transactions are initialized",
        {"txsSize", Txs.size()},
        {"plannedTxsSize", PlannedTxs.size()});

    std::sort(PlannedTxs.begin(), PlannedTxs.end());
    for (auto& item : PlannedTxs) {
        TxQueue.push_back(item);
    }

    if (!TxQueue.empty()) {
        LOG_D("Top tx queue",
            {"txQueueFrontStep", TxQueue.front().first},
            {"txQueueFrontTxId", TxQueue.front().second});
    }

    for (const auto& [_, txId] : TxQueue) {
        PQ_ENSURE(Txs.contains(txId),
            {"unknownTxId", txId});
        auto& tx = Txs.at(txId);

        PQ_ENSURE(txId == tx.TxId);

        if (!TxsOrder.contains(tx.State)) {
            LOG_D("Skip",
                {"txStep", tx.Step},
                {"txId", txId},
                {"txState", NKikimrPQ::TTransaction_EState_Name(tx.State)});
            continue;
        }

        PushTxInQueue(tx, tx.State);

        LOG_D("Put the transaction in the queue",
            {"txsOrder", tx.Step},
            {"txId", txId},
            {"txState", NKikimrPQ::TTransaction_EState_Name(tx.State)},
            {"txPending", tx.Pending});
    }
}

void TPersQueue::TryStartTransaction(const TActorContext& ctx)
{
    static const auto txStates = GetTxsStatesReverseOrder();

    ResendEvReadSetToReceivers(ctx);
    DeleteSupportivePartitions(ctx);

    for (auto state : txStates) {
        const auto& txQueue = TxsOrder[state];
        if (txQueue.empty()) {
            continue;
        }

        auto next = GetTransaction(ctx, txQueue.front());
        PQ_ENSURE(next);

        TryExecuteTxs(ctx, *next);

        TryWriteTxs(ctx);
    }
}

void TPersQueue::ResendEvReadSetToReceivers(const TActorContext& ctx)
{
    ResendEvReadSetToReceiversForState(ctx, NKikimrPQ::TTransaction::CALCULATED);
    ResendEvReadSetToReceiversForState(ctx, NKikimrPQ::TTransaction::EXECUTED);
}

void TPersQueue::ResendEvReadSetToReceiversForState(const TActorContext& ctx, NKikimrPQ::TTransaction::EState state)
{
    for (ui64 txId : TxsOrder[state]) {
        auto tx = GetTransaction(ctx, txId);
        PQ_ENSURE(tx,
            {"unknownTxId", txId});

        SendEvReadSetToReceivers(ctx, *tx);
    }
}

void TPersQueue::DeleteSupportivePartitions(const TActorContext& ctx)
{
    for (ui64 txId : TxsOrder[NKikimrPQ::TTransaction::EXECUTED]) {
        auto tx = GetTransaction(ctx, txId);
        PQ_ENSURE(tx,
            {"unknownTxId", txId});

        BeginDeletePartitions(*tx);
    }
}

void TPersQueue::OnInitComplete(const TActorContext& ctx)
{
    SignalTabletActive(ctx);
    InitCompleted = true;
    ProcessPendingEvents();
    TryStartTransaction(ctx);
}

ui64 TPersQueue::GetAllowedStep() const
{
    return Max(PlanStep + 1,
               MediatorTimeCastEntry ? MediatorTimeCastEntry->Get(TabletID()) : TAppData::TimeProvider->Now().MilliSeconds());
}

NTabletPipe::TClientConfig TPersQueue::GetPipeClientConfig()
{
    NTabletPipe::TClientConfig config;
    config.CheckAliveness = true;
    config.RetryPolicy = {
        .RetryLimitCount = 30,
        .MinRetryTime = TDuration::MilliSeconds(10),
        .MaxRetryTime = TDuration::MilliSeconds(500),
        .BackoffMultiplier = 2,
    };
    return config;
}

void TPersQueue::Handle(TEvPQ::TEvSubDomainStatus::TPtr& ev, const TActorContext& ctx)
{
    const bool readBalancerChanged = ReadBalancerActorId != ev->Sender;
    ReadBalancerActorId = ev->Sender;

    const TEvPQ::TEvSubDomainStatus& event = *ev->Get();
    SubDomainOutOfSpace = event.SubDomainOutOfSpace();

    for (auto& p : Partitions) {
        ctx.Send(p.second.Actor, new TEvPQ::TEvSubDomainStatus(event.SubDomainOutOfSpace()));
        if (readBalancerChanged) {
            ctx.Send(p.second.Actor, new TEvPQ::TEvReadBalancerChanged());
        }
    }
}

void TPersQueue::Handle(TEvPersQueue::TEvProposeTransactionAttach::TPtr &ev, const TActorContext &ctx)
{
    if (!InitCompleted) {
        AddPendingEvent(ev.Release());
        return;
    }

    LOG_D("Handle TEvPersQueue::TEvProposeTransactionAttach",
        {"ev", ev->Get()->Record.ShortDebugString()});

    const ui64 txId = ev->Get()->Record.GetTxId();
    NKikimrProto::EReplyStatus status = NKikimrProto::NODATA;

    auto tx = GetTransaction(ctx, txId);
    if (tx) {
        //
        // the actor's ID could have changed from the moment he sent the TEvProposeTransaction. you need to
        // update the actor ID in the transaction
        //
        // if the transaction has progressed beyond EXECUTED, then a response has been sent to the sender
        //
        status = NKikimrProto::OK;

        tx->SourceActor = ev->Sender;
        if (tx->State >= NKikimrPQ::TTransaction::EXECUTED) {
            SendEvProposeTransactionResult(ctx, *tx);
        }
    }

    auto reply = MakeHolder<TEvPersQueue::TEvProposeTransactionAttachResult>(TabletID(), txId, status);
    reply->Record.SetDatabaseReadOnlyCancelledVersion(DatabaseReadOnly.GetCancelledVersion());
    ctx.Send(ev->Sender, reply.Release(), 0, ev->Cookie);
}

void TPersQueue::Handle(TEvPQ::TEvCheckPartitionStatusRequest::TPtr& ev, const TActorContext&)
{
    auto& record = ev->Get()->Record;
    auto it = Partitions.find(TPartitionId(TPartitionId(record.GetPartition())));
    if (InitCompleted && it == Partitions.end()) {
        LOG_I("Unknown partition",
            {"partition", record.GetPartition()});

        auto response = MakeHolder<TEvPQ::TEvCheckPartitionStatusResponse>();
        response->Record.SetStatus(NKikimrPQ::ETopicPartitionStatus::Deleted);
        Send(ev->Sender, response.Release());

        return;
    }

    if (it != Partitions.end() && it->second.InitDone) {
        Forward(ev, it->second.Actor);
    } else {
        CheckPartitionStatusRequests[record.GetPartition()].push_back(ev);
    }
}

void TPersQueue::ProcessCheckPartitionStatusRequests(const TPartitionId& partitionId)
{
    PQ_ENSURE(!partitionId.WriteId.Defined());
    ui32 originalPartitionId = partitionId.OriginalPartitionId;
    auto sit = CheckPartitionStatusRequests.find(originalPartitionId);
    if (sit != CheckPartitionStatusRequests.end()) {
        auto it = Partitions.find(partitionId);
        for (auto& r : sit->second) {
            Forward(r, it->second.Actor);
        }
        CheckPartitionStatusRequests.erase(originalPartitionId);
    }
}

void TPersQueue::ProcessCheckMessageDeduplicationRequests(const TPartitionId& partitionId)
{
    PQ_ENSURE(!partitionId.WriteId.Defined());
    ui32 originalPartitionId = partitionId.OriginalPartitionId;
    auto sit = CheckMessageDeduplicationRequests.find(originalPartitionId);
    if (sit != CheckMessageDeduplicationRequests.end()) {
        auto it = Partitions.find(partitionId);
        for (auto& r : sit->second) {
            Forward(r, it->second.Actor);
        }
        CheckMessageDeduplicationRequests.erase(sit);
    }
}

void TPersQueue::Handle(NLongTxService::TEvLongTxService::TEvLockStatus::TPtr& ev)
{
    LOG_D("Handle TEvLongTxService::TEvLockStatus",
        {"ev", ev->Get()->Record.ShortDebugString()});

    auto& record = ev->Get()->Record;
    const TWriteId writeId(record.GetLockNode(), record.GetLockId());

    if (!TxWrites.contains(writeId)) {
        // the transaction has already been completed
        LOG_W("Unknown WriteId",
            {"writeId", writeId});
        return;
    }

    TTxWriteInfo& writeInfo = TxWrites.at(writeId);
    LOG_D("TxWriteInfo: WriteId TxId Status",
        {"writeId", writeId},
        {"txId", writeInfo.TxId},
        {"longTxSubscriptionStatusName", NKikimrLongTxService::TEvLockStatus_EStatus_Name(writeInfo.LongTxSubscriptionStatus)});
    writeInfo.LongTxSubscriptionStatus = record.GetStatus();

    if (writeInfo.LongTxSubscriptionStatus == NKikimrLongTxService::TEvLockStatus::STATUS_SUBSCRIBED) {
        LOG_D("Subscribed WriteId",
            {"writeId", writeId});
        return;
    }

    if (writeInfo.TxId.Defined()) {
        // the message `TEvProposeTransaction` has already arrived
        LOG_D("There is already a transaction TxId for WriteId",
            {"txId", writeInfo.TxId},
            {"writeId", writeId});
        return;
    }

    LOG_I("Delete partitions for WriteId (longTxService lost tx)",
        {"writeId", writeId});
    BeginDeletePartitions(writeId, writeInfo);
}

void TPersQueue::Handle(TEvPQ::TEvReadingPartitionStatusRequest::TPtr& ev, const TActorContext& ctx)
{
    if (ReadBalancerActorId) {
        ctx.Send(ReadBalancerActorId, ev->Release().Release());
    }
}

void TPersQueue::Handle(TEvPQ::TEvPartitionScaleStatusChanged::TPtr& ev, const TActorContext& ctx)
{
    const NKikimrPQ::TEvPartitionScaleStatusChanged& record = ev->Get()->Record;
    if (MirroringEnabled(Config) && record.HasParticipatingPartitions()) {
        LOG_I("Got mirrorer split merge request",
            {"toString", ev->ToString()});
    }

    if (ReadBalancerActorId) {
        ctx.Send(ReadBalancerActorId, ev->Release().Release());
    }
}

void TPersQueue::Handle(TEvPQ::TEvApplyReplicationConfig::TPtr& ev, const TActorContext& ctx) {
    if (!AppData(ctx)->FeatureFlags.GetEnableTopicSchemaReplication()) {
        return;
    }
    if (ReadBalancerActorId) {
        ctx.Send(ReadBalancerActorId, ev->Release().Release());
    }
}

void TPersQueue::Handle(TEvPQ::TBroadcastPartitionError::TPtr& ev, const TActorContext& ctx) {
    const TEvPQ::TBroadcastPartitionError& event = *ev->Get();
    for (auto& [partitionId, partitionInfo] : Partitions) {
        if (partitionId.IsSupportivePartition()) {
            continue;
        }
        THolder error = MakeHolder<TEvPQ::TBroadcastPartitionError>();
        error->Record.CopyFrom(event.Record);
        ctx.Send(partitionInfo.Actor, std::move(error));
    }
}

void TPersQueue::DeletePartition(const TPartitionId& partitionId, const TActorContext& ctx)
{
    auto p = Partitions.find(partitionId);
    if (p == Partitions.end()) {
        return;
    }

    const TPartitionInfo& partition = p->second;
    ctx.Send(partition.Actor, new TEvents::TEvPoisonPill());

    ReservedBytes = ReservedBytes > partition.ReservedBytes ? ReservedBytes - partition.ReservedBytes : 0;

    LOG_D("DeletePartition",
        {"partitionId", partitionId});
    DatabaseReadOnlyPendingPartitions.erase(partition.Actor);
    DatabaseReadOnlyPendingPartitionDrains.erase(partition.Actor);
    DatabaseReadOnlyPendingPartitionCreations.erase(partitionId);
    Partitions.erase(partitionId);
}

void TPersQueue::Handle(TEvPQ::TEvDeletePartitionDone::TPtr& ev, const TActorContext& ctx)
{
    LOG_D("Handle TEvPQ::TEvDeletePartitionDone",
        {"partitionId", ev->Get()->PartitionId});

    auto* event = ev->Get();
    PQ_ENSURE(event->PartitionId.WriteId.Defined());
    const TWriteId& writeId = *event->PartitionId.WriteId;
    PQ_ENSURE(TxWrites.contains(writeId),
        {"writeId", writeId});
    TTxWriteInfo& writeInfo = TxWrites.at(writeId);
    PQ_ENSURE(writeInfo.Partitions.contains(event->PartitionId.OriginalPartitionId));
    const TPartitionId& partitionId = writeInfo.Partitions.at(event->PartitionId.OriginalPartitionId);
    PQ_ENSURE(partitionId == event->PartitionId);
    PQ_ENSURE(partitionId.IsSupportivePartition());
    PQ_ENSURE(Partitions.contains(partitionId));

    DeletePartition(partitionId, ctx);

    writeInfo.Partitions.erase(partitionId.OriginalPartitionId);
    TryDeleteWriteId(writeId, writeInfo, ctx);
    TxWritesChanged = true;

    TryResumeDatabaseReadOnly(ctx);
    TryWriteTxs(ctx);
}

void TPersQueue::TryDeleteWriteId(const TWriteId& writeId, const TTxWriteInfo& writeInfo, const TActorContext& ctx)
{
    if (writeInfo.Partitions.empty()) {
        if (!writeInfo.KafkaTransaction) {
            UnsubscribeWriteId(writeId, ctx);
        }
        if (writeInfo.TxId.Defined()) {
            if (auto tx = GetTransaction(ctx, *writeInfo.TxId); tx) {
                if ((tx->State == NKikimrPQ::TTransaction::WAIT_RS_ACKS) ||
                    (tx->State == NKikimrPQ::TTransaction::EXPIRED) ||
                    (tx->State == NKikimrPQ::TTransaction::CANCELED)) {
                    TryExecuteTxs(ctx, *tx);
                }
            } else {
                // if the transaction is not in Txs, then it is an immediate transaction
                DeleteWriteId(writeId);
            }
        } else {
            // this is kafka transaction or immediate transaction
            DeleteWriteId(writeId);
        }
    }
}

void TPersQueue::Handle(TEvPQ::TEvTransactionCompleted::TPtr& ev, const TActorContext&)
{
    LOG_I("Handle TEvPQ::TEvTransactionCompleted WriteId",
        {"writeId", ev->Get()->WriteId});

    auto* event = ev->Get();
    if (!event->WriteId.Defined()) {
        return;
    }

    const TWriteId& writeId = *event->WriteId;
    if (!TxWrites.contains(writeId)) {
        LOG_D("Ignore TEvTransactionCompleted for unknown WriteId",
            {"writeId", writeId});
        return;
    }
    TTxWriteInfo& writeInfo = TxWrites.at(writeId);
    PQ_ENSURE(writeInfo.Partitions.size() == 1);

    BeginDeletePartitions(writeId, writeInfo);
}

void TPersQueue::BeginDeletePartitions(const TWriteId& writeId, TTxWriteInfo& writeInfo)
{
    if (writeInfo.Deleting) {
        LOG_D("Already deleting WriteInfo");
        return;
    }
    writeInfo.Deleting = true;
    if (writeInfo.Partitions.empty()) {
        TryDeleteWriteId(writeId, writeInfo, ActorContext());
        TxWritesChanged = true;
    } else {
        for (auto& [_, partitionId] : writeInfo.Partitions) {
            PQ_ENSURE(Partitions.contains(partitionId));
            const TPartitionInfo& partition = Partitions.at(partitionId);
            LOG_D("Send TEvPQ::TEvDeletePartition to partition",
                {"partitionId", partitionId});
            Send(partition.Actor, new TEvPQ::TEvDeletePartition);
        }
    }
}

void TPersQueue::BeginDeletePartitions(const TDistributedTransaction& tx)
{
    if (!tx.WriteId.Defined() || !TxWrites.contains(*tx.WriteId)) {
        return;
    }

    TTxWriteInfo& writeInfo = TxWrites.at(*tx.WriteId);
    BeginDeletePartitions(*tx.WriteId, writeInfo);
}

TStructuredMessage TPersQueue::LogPrefix() const {
    return {};
}

ui64 TPersQueue::GetGeneration() {
    if (!TabletGeneration.Defined()) {
        TabletGeneration = Executor()->Generation();
    }
    return *TabletGeneration;
}

void TPersQueue::AddPendingEvent(IEventHandle* ev)
{
    PendingEvents.emplace_back(ev);
}

void TPersQueue::ProcessPendingEvents()
{
    auto events = std::move(PendingEvents);
    PendingEvents.clear();

    for (auto& ev : events) {
        HandleHook(ev);
    }
}

void TPersQueue::Handle(TEvPQ::TEvForceCompaction::TPtr& ev, const TActorContext& ctx)
{
    LOG_D("TPersQueue::Handle(TEvPQ::TEvForceCompaction)");

    const auto& event = *ev->Get();
    const TPartitionId partitionId(event.PartitionId);

    if (!Partitions.contains(partitionId)) {
        LOG_D("Unknown partition id",
            {"partitionId", event.PartitionId});
        return;
    }

    auto p = Partitions.find(partitionId);
    ctx.Send(p->second.Actor,
             new TEvPQ::TEvForceCompaction(event.PartitionId));
}

void TPersQueue::Handle(TEvPQ::TEvMLPReadRequest::TPtr& ev) {
    ForwardToPartition(ev->Get()->GetPartitionId(), ev);
}

void TPersQueue::Handle(TEvPQ::TEvMLPCommitRequest::TPtr& ev) {
    ForwardToPartition(ev->Get()->GetPartitionId(), ev);
}

void TPersQueue::Handle(TEvPQ::TEvMLPUnlockRequest::TPtr& ev) {
    ForwardToPartition(ev->Get()->GetPartitionId(), ev);
}

void TPersQueue::Handle(TEvPQ::TEvMLPChangeMessageDeadlineRequest::TPtr& ev) {
    ForwardToPartition(ev->Get()->GetPartitionId(), ev);
}

void TPersQueue::Handle(TEvPQ::TEvMLPPurgeRequest::TPtr& ev) {
    ForwardToPartition(ev->Get()->GetPartitionId(), ev);
}

void TPersQueue::Handle(TEvPQ::TEvGetMLPConsumerStateRequest::TPtr& ev) {
    ForwardToPartition(ev->Get()->GetPartitionId(), ev);
}

void TPersQueue::Handle(TEvPQ::TEvMLPConsumerStatus::TPtr& ev) {
    auto& record = ev->Get()->Record;
    LOG_D("Handle TEvPQ::TEvMLPConsumerStatus",
        {"ev", record.ShortDebugString()});
    if (!ReadBalancerActorId) {
        return;
    }
    Forward(ev, ReadBalancerActorId);
}

void TPersQueue::Handle(TEvPQ::TEvMLPUpdateExternalLockedMessageGroupsId::TPtr& ev) {
    ForwardToPartition(ev->Get()->GetPartitionId(), ev);
}

void TPersQueue::Handle(TEvPQ::TEvResetOffsetRequest::TPtr& ev) {
    const auto& record = ev->Get()->Record;
    const ui32 partitionId = ev->Get()->GetPartitionId();
    const ui64 replyCookie = record.HasCookie() ? record.GetCookie() : ev->Cookie;
    auto replyError = [&](Ydb::StatusIds::StatusCode status, const TString& issue) {
        Send(ev->Sender, new TEvPQ::TEvResetOffsetResponse(partitionId, status, issue, replyCookie), 0, replyCookie);
    };
    const auto partition = Partitions.find(TPartitionId{partitionId});
    if (partition == Partitions.end()) {
        return replyError(Ydb::StatusIds::SCHEME_ERROR, TStringBuilder() << "Partition " << partitionId << " not found");
    }
    const bool clientReset = !IsDatabaseReadOnlyCommitAllowed(record.GetConsumer());
    if (clientReset && (DatabaseReadOnly.GetReadOnly()
        || (DatabaseReadOnlyPending && DatabaseReadOnlyPending->GetReadOnly())))
    {
        return replyError(Ydb::StatusIds::PRECONDITION_FAILED, "Client offset resets are disabled by READ_ONLY");
    }
    // Use the ordinary mutation-cookie namespace so the fence snapshots resets
    // together with writes and commits. The reply is sent only after the
    // partition has finished the asynchronous lookup and persisted its offset.
    const ui64 cookie = ++NextResponseCookie;
    ResetOffsetReplies.emplace(cookie, TResetOffsetReply{ev->Sender, partition->second.Actor, replyCookie});
    if (clientReset) {
        ClientMutationCookies.insert(cookie);
    }
    auto request = ev->Release();
    request->Record.SetCookie(cookie);
    Send(partition->second.Actor, request.Release(), 0, cookie);
}

void TPersQueue::Handle(NKikimr::TEvPersQueue::TEvCheckMessageDeduplicationRequest::TPtr& ev) {
    auto& record = ev->Get()->Record;
    auto partitionId = record.GetPartitionId();
    auto* p = Partitions.FindPtr(TPartitionId{partitionId});
    if (p == nullptr) [[unlikely]] {
        LOG_I("TEvCheckMessageDeduplicationRequest: unknown partition",
            {"partitionId", partitionId});
        auto response = MakeHolder<NKikimr::TEvPersQueue::TEvCheckMessageDeduplicationResponse>();
        response->Record.SetPartitionId(partitionId);
        response->Record.SetGeneration(record.GetGeneration());
        response->Record.SetStatus(NKikimrPQ::EStatus::ERROR);
        for (const auto& messageId : record.GetMessageDeduplicationId()) {
            response->Record.MutableResult()->try_emplace(messageId);
        }
        Send(ev->Sender, response.Release());
        return;
    }
    if (!p->InitDone) [[unlikely]] {
        CheckMessageDeduplicationRequests[partitionId].push_back(std::move(ev));
        return;
    }
    Forward(ev, p->Actor);
}

template<typename TEventHandle>
bool TPersQueue::ForwardToPartition(ui32 partitionId, TAutoPtr<TEventHandle>& ev) {
    auto it = Partitions.find(TPartitionId{partitionId});
    if (it == Partitions.end()) {
        if (!ConfigInited) {
            LOG_D("Queue MLP request until config is inited",
                {"partitionId", partitionId});
            MLPRequests.emplace_back(std::move(ev));
            return false;
        }
        Send(ev->Sender, new TEvPQ::TEvMLPErrorResponse(partitionId, Ydb::StatusIds::SCHEME_ERROR,
            TStringBuilder() <<"Partition " << partitionId << " not found"), 0, ev->Cookie);
        return true;
    }

    auto& partitionInfo = it->second;
    if (!partitionInfo.InitDone) {
        MLPRequests.emplace_back(std::move(ev));
        return false;
    }
    Forward(ev, partitionInfo.Actor);
    return true;
}

void TPersQueue::ProcessMLPQueue() {
    auto queue = std::exchange(MLPRequests, {});
    while (!queue.empty()) {
        auto ev = std::move(queue.front());
        queue.pop_front();

        std::visit([&, this](auto& ev) {
            return ForwardToPartition(ev->Get()->GetPartitionId(), ev);
        }, ev);
    }
}

bool TPersQueue::HandleHook(STFUNC_SIG)
{
    TRACE_EVENT(NKikimrServices::PERSQUEUE);
    switch(ev->GetTypeRewrite())
    {
        HFuncTraced(TEvInterconnect::TEvNodeInfo, Handle);
        HFuncTraced(TEvPersQueue::TEvRequest, Handle);
        HFuncTraced(TEvPersQueue::TEvDatabaseReadOnly, Handle);
        HFuncTraced(TEvPQ::TEvDatabaseReadOnlyApplied, Handle);
        HFuncTraced(TEvPQ::TEvDatabaseReadOnlyDrained, Handle);
        HFuncTraced(TEvPersQueue::TEvPartitionUpdateReadMetrics, Handle);
        HFuncTraced(TEvPersQueue::TEvOffsets, Handle);
        HFuncTraced(TEvPersQueue::TEvHasDataInfo, Handle);
        HFuncTraced(TEvPersQueue::TEvStatus, Handle);
        HFuncTraced(TEvPersQueue::TEvPartitionClientInfo, Handle);
        HFuncTraced(TEvKeyValue::TEvResponse, Handle);
        HFuncTraced(TEvPQ::TEvInitComplete, Handle);
        HFuncTraced(TEvPQ::TEvPartitionCounters, Handle);
        HFuncTraced(TEvPQ::TEvConsumerBatchProcessorMetrics, Handle);
        HFuncTraced(TEvPQ::TEvMetering, Handle);
        HFuncTraced(TEvPQ::TEvPartitionLabeledCounters, Handle);
        HFuncTraced(TEvPQ::TEvPartitionLabeledCountersDrop, Handle);
        HFuncTraced(TEvPQ::TEvTabletCacheCounters, Handle);
        HFuncTraced(TEvPersQueue::TEvDropTablet, Handle);
        HFuncTraced(TEvTabletPipe::TEvServerConnected, Handle);
        HFuncTraced(TEvTabletPipe::TEvServerDisconnected, Handle);
        HFuncTraced(TEvTabletPipe::TEvClientConnected, Handle);
        HFuncTraced(TEvTabletPipe::TEvClientDestroyed, Handle);
        HFuncTraced(TEvPQ::TEvError, Handle);
        HFuncTraced(TEvPQ::TEvProxyResponse, Handle);
        CFunc(TEvents::TSystem::Wakeup, HandleWakeup);
        HFuncTraced(TEvPersQueue::TEvProposeTransaction, Handle);
        HFuncTraced(TEvTxProcessing::TEvPlanStep, Handle);
        HFuncTraced(TEvTxProcessing::TEvReadSet, Handle);
        HFuncTraced(TEvTxProcessing::TEvReadSetAck, Handle);
        HFuncTraced(TEvPQ::TEvTxCalcPredicateResult, Handle);
        HFuncTraced(TEvPQ::TEvProposePartitionConfigResult, Handle);
        HFuncTraced(TEvPQ::TEvTxDone, Handle);
        HFuncTraced(TEvPQ::TEvSubDomainStatus, Handle);
        HFuncTraced(TEvPersQueue::TEvProposeTransactionAttach, Handle);
        HFuncTraced(TEvTxProxySchemeCache::TEvWatchNotifyUpdated, Handle);
        HFuncTraced(TEvTxProxySchemeCache::TEvNavigateKeySetResult, Handle);
        HFuncTraced(TEvDataShard::TEvCancelTransactionProposal, Handle);
        HFuncTraced(TEvMediatorTimecast::TEvRegisterTabletResult, Handle);
        HFuncTraced(TEvPQ::TEvCheckPartitionStatusRequest, Handle);
        HFuncTraced(TEvPQ::TEvPartitionScaleStatusChanged, Handle);
        HFuncTraced(TEvPQ::TEvApplyReplicationConfig, Handle);
        HFuncTraced(TEvPQ::TBroadcastPartitionError, Handle);
        hFuncTraced(NLongTxService::TEvLongTxService::TEvLockStatus, Handle);
        HFuncTraced(TEvPQ::TEvReadingPartitionStatusRequest, Handle);
        HFuncTraced(TEvPQ::TEvDeletePartitionDone, Handle);
        HFuncTraced(TEvPQ::TEvTransactionCompleted, Handle);
        HFuncTraced(TEvPQ::TEvForceCompaction, Handle);
        hFuncTraced(TEvPQ::TEvMLPReadRequest, Handle);
        hFuncTraced(TEvPQ::TEvMLPCommitRequest, Handle);
        hFuncTraced(TEvPQ::TEvMLPUnlockRequest, Handle);
        hFuncTraced(TEvPQ::TEvMLPChangeMessageDeadlineRequest, Handle);
        hFuncTraced(TEvPQ::TEvMLPPurgeRequest, Handle);
        hFuncTraced(TEvPQ::TEvGetMLPConsumerStateRequest, Handle);
        hFuncTraced(TEvPQ::TEvMLPConsumerStatus, Handle);
        hFuncTraced(TEvPQ::TEvMLPUpdateExternalLockedMessageGroupsId, Handle);
        hFuncTraced(TEvPQ::TEvResetOffsetRequest, Handle);
        hFuncTraced(TEvPQ::TEvResetOffsetResponse, Handle);
        hFuncTraced(NKikimr::TEvPersQueue::TEvCheckMessageDeduplicationRequest, Handle);
        default:
            return false;
    }
    return true;
}

void TPersQueue::Handle(TEvPQ::TEvResetOffsetResponse::TPtr& ev) {
    const auto& record = ev->Get()->Record;
    const ui64 cookie = record.HasCookie() ? record.GetCookie() : ev->Cookie;
    const auto it = ResetOffsetReplies.find(cookie);
    if (it == ResetOffsetReplies.end() || it->second.PartitionActor != ev->Sender) {
        return;
    }
    const auto reply = it->second;
    ResetOffsetReplies.erase(it);
    ClientMutationCookies.erase(cookie);
    DatabaseReadOnlyPendingCookies.erase(cookie);
    auto response = ev->Release();
    response->Record.SetCookie(reply.Cookie);
    Send(reply.ReplyTo, response.Release(), 0, reply.Cookie);
}
} // namespace NKikimr::NPQ

namespace NKikimr {

IActor* CreatePersQueue(const TActorId& tablet, TTabletStorageInfo *info) {
    return new NPQ::TPersQueue(tablet, info);
}

} // namespace NKikimr
