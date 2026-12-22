#include "grpc_pq_actor.h"

#include <ydb/core/base/path.h>
#include <ydb/core/client/server/msgbus_server_persqueue.h>
#include <ydb/library/services/services.pb.h>
#include <ydb/core/persqueue/public/counters/percentile_counter.h>
#include <ydb/core/persqueue/public/pq_database.h>
#include <ydb/core/persqueue/public/write_meta/write_meta.h>
#include <ydb/core/persqueue/writer/source_id_encoding.h>
#include <ydb/library/persqueue/topic_parser/type_definitions.h>
#include <ydb/library/persqueue/topic_parser/topic_parser.h>
#include <ydb/library/persqueue/topic_parser/counters.h>
#include <ydb/library/persqueue/deprecated/read_batch_converter/read_batch_converter.h>

#include <ydb/library/actors/core/log.h>
#include <ydb/library/actors/interconnect/interconnect.h>
#include <ydb/services/persqueue_v1/actors/distributed_commit_helper.h>
#include <ydb/services/persqueue_v1/actors/helpers.h>

#include <ydb/public/api/protos/ydb_topic.pb.h>
#include <ydb/public/sdk/cpp/src/library/kafka/kafka_records.h>

#include <library/cpp/protobuf/util/repeated_field_utils.h>

#include <util/generic/algorithm.h>
#include <util/string/strip.h>
#include <util/charset/utf8.h>

#include <algorithm>
#include <cstdlib>
#include <optional>
#include <utility>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::PQ_READ_PROXY

using namespace NActors;
using namespace NKikimrClient;

namespace NKikimr {

using namespace NMsgBusProxy;

namespace NGRpcProxy {

using namespace NPersQueue;
using namespace NSchemeCache;

bool IsKafkaBatchDataChunk(const NKikimrPQClient::TDataChunk& proto) {
    return proto.HasCodec() && proto.GetCodec() + 1 == static_cast<i32>(Ydb::Topic::CODEC_BATCH_KAFKA);
}

#ifdef PQ_LOG_PREFIX
#undef PQ_LOG_PREFIX
#endif

#define PQ_LOG_PREFIX (TStringBuilder() << "session cookie " << Cookie << " client " << InternalClientId << " session " << Session)

//11 tries = 10,23 seconds, then each try for 5 seconds , so 21 retries will take near 1 min
static const NTabletPipe::TClientRetryPolicy RetryPolicyForPipes = {
    .RetryLimitCount = 21,
    .MinRetryTime = TDuration::MilliSeconds(10),
    .MaxRetryTime = TDuration::Seconds(5),
    .BackoffMultiplier = 2,
    .DoFirstRetryInstantly = true
};

static const ui64 MAX_INFLY_BYTES = 25_MB;
static const ui32 MAX_INFLY_READS = 10;

static const TDuration READ_TIMEOUT_DURATION = TDuration::Seconds(1);

static const TDuration WAIT_DATA = TDuration::Seconds(10);
static const TDuration PREWAIT_DATA = TDuration::Seconds(9);
static const TDuration WAIT_DELTA = TDuration::MilliSeconds(500);

static const ui64 INIT_COOKIE = Max<ui64>(); //some identifier

static const ui32 MAX_PIPE_RESTARTS = 100; //after 100 restarts without progress kill session
static const ui32 RESTART_PIPE_DELAY_MS = 100;

static const ui64 MAX_READ_SIZE = 100 << 20; //100mb;

static const TDuration DEFAULT_COMMIT_RATE = TDuration::Seconds(1); //1 second;
static const ui32 MAX_COMMITS_INFLY = 3;

static const double LAG_GROW_MULTIPLIER = 1.2; //assume that 20% more data arrived to partitions


//TODO: add here tracking of bytes in/out

#define LOG_PROTO(FieldName)                                                                                \
    if (proto.Has##FieldName()) {                                                                           \
        res << " " << Y_STRINGIZE(FieldName) << " { " << proto.Get##FieldName().ShortDebugString() << " }"; \
    }

#define LOG_FIELD(proto, FieldName)                                                                         \
    if (proto.Has##FieldName()) {                                                                           \
        res << " " << Y_STRINGIZE(FieldName) << ": " << proto.Get##FieldName();                             \
    }

TString PartitionResponseToLog(const NKikimrClient::TPersQueuePartitionResponse& proto) {
    if (!proto.HasCmdReadResult()) {
        return proto.ShortDebugString();
    }
    TStringBuilder res;
    res << "{";


    if (proto.CmdWriteResultSize() > 0) {
        res << " CmdWriteResult {";
        for (const auto& writeRes : proto.GetCmdWriteResult()) {
            res << " { " << writeRes.ShortDebugString() << " }";
        }
        res << " }";
    }

    LOG_PROTO(CmdGetMaxSeqNoResult);
    LOG_PROTO(CmdGetClientOffsetResult);
    LOG_PROTO(CmdGetOwnershipResult);


    if (proto.HasCmdReadResult()) {
        const auto& readRes = proto.GetCmdReadResult();
        res << " CmdReadResult {";
        LOG_FIELD(readRes, MaxOffset);
        LOG_FIELD(readRes, BlobsFromDisk);
        LOG_FIELD(readRes, BlobsFromCache);
        //LOG_FIELD(readRes, ErrorCode);
        LOG_FIELD(readRes, ErrorReason);
        LOG_FIELD(readRes, BlobsCachedSize);
        LOG_FIELD(readRes, SizeLag);
        LOG_FIELD(readRes, RealReadOffset);
        if (readRes.ResultSize() > 0) {
            res << " Result {";
            for (const auto &tRes: readRes.GetResult()) {
                res << " {";
                LOG_FIELD(tRes, Offset);
                LOG_FIELD(tRes, SeqNo);
                LOG_FIELD(tRes, PartNo);
                LOG_FIELD(tRes, TotalParts);
                LOG_FIELD(tRes, TotalSize);
                LOG_FIELD(tRes, WriteTimestampMS);
                LOG_FIELD(tRes, CreateTimestampMS);
                LOG_FIELD(tRes, UncompressedSize);
                LOG_FIELD(tRes, PartitionKey);
                res << " }";
            }
            res << " }";
        }
        res << " }";
    }
    res << " }";
    return res;
}
#undef LOG_PROTO
#undef LOG_FIELD

class TPartitionActor : public NActors::TActorBootstrapped<TPartitionActor> {
public:
     TPartitionActor(const TActorId& parentId, const TString& clientId, const ui64 cookie, const TString& session, const ui32 generation,
                        const ui32 step, const NPersQueue::TTopicConverterPtr& topic, const TString& database, const ui32 partition, const ui64 tabletID,
                        const TReadSessionActor::TTopicCounters& counters, const TString& clientDC, const TTopicHolder::TPtr& topicHolder);
    ~TPartitionActor();

    void Bootstrap(const NActors::TActorContext& ctx);
    void Die(const NActors::TActorContext& ctx) override;


    static constexpr NKikimrServices::TActivity::EType ActorActivityType() { return NKikimrServices::TActivity::FRONT_PQ_PARTITION; }
private:
    STFUNC(StateFunc) {
        switch (ev->GetTypeRewrite()) {
            CFunc(NActors::TEvents::TSystem::Wakeup, HandleWakeup);
            HFunc(TEvPQProxy::TEvDeadlineExceeded, Handle);

            HFunc(NActors::TEvents::TEvPoisonPill, HandlePoison);
            HFunc(TEvPQProxy::TEvRead, Handle);
            HFunc(TEvPQProxy::TEvCommit, Handle);
            HFunc(TEvPQProxy::TEvReleasePartition, Handle);
            HFunc(TEvPQProxy::TEvLockPartition, Handle);
            HFunc(TEvPQProxy::TEvGetStatus, Handle);
            HFunc(TEvPQProxy::TEvRestartPipe, Handle);

            HFunc(TEvTabletPipe::TEvClientDestroyed, Handle);
            HFunc(TEvTabletPipe::TEvClientConnected, Handle);
            HFunc(TEvPersQueue::TEvResponse, Handle);
            HFunc(TEvPersQueue::TEvHasDataInfoResponse, Handle);

            HFunc(NKqp::TEvKqp::TEvCreateSessionResponse, Handle);
            HFunc(NKqp::TEvKqp::TEvQueryResponse, Handle);
        default:
            break;
        };
    }


    void Handle(TEvPQProxy::TEvReleasePartition::TPtr& ev, const NActors::TActorContext& ctx);
    void Handle(TEvPQProxy::TEvLockPartition::TPtr& ev, const NActors::TActorContext& ctx);
    void Handle(TEvPQProxy::TEvGetStatus::TPtr& ev, const NActors::TActorContext& ctx);

    void Handle(TEvPQProxy::TEvDeadlineExceeded::TPtr& ev, const NActors::TActorContext& ctx);

    void Handle(TEvPQProxy::TEvRead::TPtr& ev, const NActors::TActorContext& ctx);
    void Handle(TEvPQProxy::TEvCommit::TPtr& ev, const NActors::TActorContext& ctx);
    void Handle(const TEvPQProxy::TEvRestartPipe::TPtr&, const NActors::TActorContext& ctx);

    void Handle(TEvTabletPipe::TEvClientConnected::TPtr& ev, const NActors::TActorContext& ctx);
    void Handle(TEvTabletPipe::TEvClientDestroyed::TPtr& ev, const NActors::TActorContext& ctx);
    void Handle(TEvPersQueue::TEvResponse::TPtr& ev, const NActors::TActorContext& ctx);
    void Handle(TEvPersQueue::TEvHasDataInfoResponse::TPtr& ev, const NActors::TActorContext& ctx);

    void Handle(NKqp::TEvKqp::TEvCreateSessionResponse::TPtr& ev, const NActors::TActorContext& ctx);
    void Handle(NKqp::TEvKqp::TEvQueryResponse::TPtr& ev, const TActorContext& ctx);

    void HandlePoison(NActors::TEvents::TEvPoisonPill::TPtr& ev, const NActors::TActorContext& ctx);
    void HandleWakeup(const NActors::TActorContext& ctx);

    void CheckRelease(const NActors::TActorContext& ctx);
    void InitLockPartition(const NActors::TActorContext& ctx);
    void InitStartReading(const NActors::TActorContext& ctx);

    void RestartPipe(const NActors::TActorContext& ctx, const TString& reason, const NPersQueue::NErrorCode::EErrorCode errorCode);
    void WaitDataInPartition(const NActors::TActorContext& ctx);
    void SendCommit(const ui64 readId, const ui64 offset, const TActorContext& ctx);
    void CommitDone(ui64 cookie, const TActorContext& ctx);
    void SendPartitionReady(const TActorContext& ctx);

    const std::set<NPQ::TPartitionGraph::Node*>& GetParents(std::shared_ptr<const NPQ::TPartitionGraph> partitionGraph) const;

private:
    const TActorId ParentId;
    const TString InternalClientId;
    const TString ClientDC;
    const ui64 Cookie;
    const TString Session;
    const ui32 Generation;
    const ui32 Step;

    NPersQueue::TTopicConverterPtr Topic;
    TString Database;
    const ui32 Partition;

    const ui64 TabletID;

    ui64 ReadOffset;
    ui64 ClientReadOffset;
    ui64 ClientCommitOffset;
    bool ClientVerifyReadOffset;
    ui64 CommittedOffset;
    ui64 WriteTimestampEstimateMs;

    ui64 WTime;
    bool InitDone;
    bool StartReading;
    bool AllPrepareInited;
    bool FirstInit;
    TActorId PipeClient;
    ui32 PipeGeneration;
    bool RequestInfly;
    NKikimrClient::TPersQueueRequest CurrentRequest;

    ui64 EndOffset;
    ui64 SizeLag;
    bool ClientHasAnyCommits = false;

    TString ReadGuid; // empty if not reading

    bool NeedRelease;
    bool Released;

    std::set<ui64> WaitDataInfly;
    ui64 WaitDataCookie;
    bool WaitForData;

    bool LockCounted;

    std::deque<std::pair<ui64, ui64>> CommitsInfly; //ReadId, Offset

    TReadSessionActor::TTopicCounters Counters;

    bool FirstRead;
    bool ReadingFinishedSent;

    std::unordered_map<ui64, std::shared_ptr<NKikimr::NGRpcProxy::V1::TDistributedCommitHelper>> Kqps;
    const TTopicHolder::TPtr TopicHolder;
};


TReadSessionActor::TReadSessionActor(
        IReadSessionHandlerRef handler, const NPersQueue::TTopicsListController& topicsHandler, const ui64 cookie,
        const TActorId& pqMetaCache, const TActorId& newSchemeCache, TIntrusivePtr<NMonitoring::TDynamicCounters> counters,
        const TMaybe<TString> clientDC, TString authority
)
    : Handler(handler)
    , StartTimestamp(TInstant::Now())
    , PqMetaCache(pqMetaCache)
    , NewSchemeCache(newSchemeCache)
    , AuthInitActor()
    , AuthInflight(false)
    , ClientDC(clientDC ? *clientDC : "other")
    , ClientPath()
    , Session()
    , ClientsideLocksAllowed(false)
    , BalanceRightNow(false)
    , CommitsDisabled(false)
    , BalancersInitStarted(false)
    , InitDone(false)
    , ProtocolVersion(NPersQueue::TReadRequest::Base)
    , MaxReadMessagesCount(0)
    , MaxReadSize(0)
    , MaxReadPartitionsCount(0)
    , MaxTimeLagMs(0)
    , ReadTimestampMs(0)
    , ReadSettingsInited(false)
    , ForceACLCheck(false)
    , RequestNotChecked(true)
    , LastACLCheckTimestamp(TInstant::Zero())
    , ReadOnlyLocal(false)
    , ReadIdToResponse(1)
    , ReadIdCommitted(0)
    , LastCommitTimestamp(TInstant::Zero())
    , CommitInterval(DEFAULT_COMMIT_RATE)
    , CommitsInfly(0)
    , Cookie(cookie)
    , Authority(std::move(authority))
    , Counters(counters)
    , BytesInflight_(0)
    , RequestedBytes(0)
    , ReadsInfly(0)
    , TopicsHandler(topicsHandler) {
    Y_ASSERT(Handler);
}



TReadSessionActor::~TReadSessionActor() = default;


void TReadSessionActor::Bootstrap(const TActorContext& ctx) {
    if (!AppData(ctx)->PQConfig.GetTopicsAreFirstClassCitizen()) {
        ++(*GetServiceCounters(Counters, "pqproxy|readSession")->GetCounter("SessionsCreatedTotal", true));
    }
    YDB_LOG_DEBUG_CTX(ctx, "PQv0 ReadSession",
        {"authority", Authority});
    StartTime = ctx.Now();
    Become(&TThis::StateFunc);
}


void TReadSessionActor::Die(const TActorContext& ctx) {

    ctx.Send(AuthInitActor, new TEvents::TEvPoisonPill());

    for (auto& p : Partitions) {
        ctx.Send(p.second.Actor, new TEvents::TEvPoisonPill());

        if (!p.second.Released) {
            auto it = TopicCounters.find(p.second.Converter->GetInternalName());
            Y_ABORT_UNLESS(it != TopicCounters.end());
            it->second.PartitionsInfly.Dec();
            it->second.PartitionsReleased.Inc();
            if (p.second.Releasing)
                it->second.PartitionsToBeReleased.Dec();
        }
    }

    for (auto& t : Topics) {
        if (t.second->PipeClient)
            NTabletPipe::CloseClient(ctx, t.second->PipeClient);
    }
    YDB_LOG_INFO_CTX(ctx, "Is DEAD",
        {"PQLOGPREFIX", PQ_LOG_PREFIX});

    if (SessionsActive) {
        --(*SessionsActive);
    }
    if (BytesInflight) {
        (*BytesInflight) -= BytesInflight_;
    }
    if (SessionsActive) { //PartsPerSession is inited too
        PartsPerSession.DecFor(Partitions.size(), 1);
    }
    if (!Handler->IsShuttingDown())
        Handler->Finish();
    TActorBootstrapped<TReadSessionActor>::Die(ctx);
}

void TReadSessionActor::Handle(TEvPQProxy::TEvDone::TPtr&, const TActorContext& ctx) {
    CloseSession(TStringBuilder() << "Reads done signal - closing everything", NPersQueue::NErrorCode::OK, ctx);
}

void TReadSessionActor::Handle(TEvPQProxy::TEvWriteDone::TPtr& ev, const TActorContext& ctx) {
    Y_ABORT_UNLESS(BytesInflight_ >= ev->Get()->Size);
    BytesInflight_ -= ev->Get()->Size;
    if (BytesInflight) (*BytesInflight) -= ev->Get()->Size;

    const bool isAlive = ProcessReads(ctx);
    Y_UNUSED(isAlive);
}

void TReadSessionActor::Handle(TEvPQProxy::TEvCommit::TPtr& ev, const TActorContext& ctx) {
    RequestNotChecked = true;

    if (CommitsDisabled) {
        CloseSession(TStringBuilder() << "commits in session are disabled by client option", NPersQueue::NErrorCode::BAD_REQUEST, ctx);
        return;
    }

    const ui64 readId = ev->Get()->ReadId;
    if (readId <= ReadIdCommitted) {
        CloseSession(TStringBuilder() << "commit of " << ev->Get()->ReadId << " that is already committed", NPersQueue::NErrorCode::BAD_REQUEST, ctx);
        return;
    }
    if (readId >= ReadIdToResponse) {
        CloseSession(TStringBuilder() << "commit of unknown cookie " << readId, NPersQueue::NErrorCode::BAD_REQUEST, ctx);
        return;
    }
    if (NextCommits.size() >= AppData(ctx)->PQConfig.GetMaxReadCookies()) {
        CloseSession(TStringBuilder() << "got more than " << AppData(ctx)->PQConfig.GetMaxReadCookies() << " unordered cookies to commit " << readId, NPersQueue::NErrorCode::BAD_REQUEST, ctx);
        return;
    }

    bool res = NextCommits.insert(readId).second;
    if (!res) {
        CloseSession(TStringBuilder() << "double commit of cookie " << readId, NPersQueue::NErrorCode::BAD_REQUEST, ctx);
        return;
    }
    YDB_LOG_DEBUG_CTX(ctx, "Commit request from client",
        {"PQLOGPREFIX", PQ_LOG_PREFIX},
        {"readId", readId});
    MakeCommit(ctx);
}

void TReadSessionActor::MakeCommit(const TActorContext& ctx) {
    if (CommitsDisabled)
        return;
    if (ctx.Now() - LastCommitTimestamp < CommitInterval)
        return;
    if (CommitsInfly > MAX_COMMITS_INFLY)
        return;
    ui64 readId = ReadIdCommitted;
    auto it = NextCommits.begin();
    for (;it != NextCommits.end() && (*it) == readId + 1; ++it) {
        ++readId;
    }
    if (readId == ReadIdCommitted)
        return;
    NextCommits.erase(NextCommits.begin(), it);
    YDB_LOG_DEBUG_CTX(ctx, "Commit request",
        {"PQLOGPREFIX", PQ_LOG_PREFIX},
        {"readIdCommittedPlus1", ReadIdCommitted + 1},
        {"readId", readId});

    auto& commit = Commits[readId];
    commit.StartReadId = ReadIdCommitted + 1;
    commit.Partitions = 0;
    commit.StartTime = ctx.Now();
    ReadIdCommitted = readId;
    LastCommitTimestamp = ctx.Now();
    ++CommitsInfly;
    SLITotal.Inc();
    Y_ABORT_UNLESS(Commits.size() == CommitsInfly);

    // Find last offset info belonging to our read id and its ancestors.
    const auto firstGreater = std::upper_bound(Offsets.begin(), Offsets.end(), readId);
    THashSet<std::pair<TString, ui64>> processedPartitions;

    // Iterate from last to first offsets to find partitions' offsets.
    // Offsets in queue have nondecreasing values (for each partition),
    // so it it sufficient to take only the last offset for each partition.
    // Note: reverse_iterator(firstGreater) points to _before_ firstGreater

    for (auto i = std::make_reverse_iterator(firstGreater), end = std::make_reverse_iterator(Offsets.begin()); i != end; ++i) {
        const TOffsetsInfo& info = *i;
        for (const TOffsetsInfo::TPartitionOffsetInfo& pi : info.PartitionOffsets) {
            if (!ActualPartitionActor(pi.Sender)) {
                continue;
            }
            const auto partitionKey = std::make_pair(pi.Topic, pi.Partition);
            if (!processedPartitions.insert(partitionKey).second) {
                continue; // already processed
            }
            const auto partitionIt = Partitions.find(partitionKey);
            if (partitionIt != Partitions.end() && !partitionIt->second.Released) {
                ctx.Send(partitionIt->second.Actor, new TEvPQProxy::TEvCommit(readId, pi.Offset));
                partitionIt->second.Commits.push_back(readId);
                ++commit.Partitions;
            }
        }
    }
    Offsets.erase(Offsets.begin(), firstGreater);

    AnswerForCommitsIfCan(ctx); //Could be done if all partitions are lost because of balancer dead
}

void TReadSessionActor::Handle(TEvPQProxy::TEvAuth::TPtr& ev, const TActorContext&) {
    ProcessAuth(ev->Get()->Auth);
}

void TReadSessionActor::Handle(TEvPQProxy::TEvGetStatus::TPtr& ev, const TActorContext& ctx) {

    if (!ClientsideLocksAllowed) {
        CloseSession("Partition status available only when ClientsideLocksAllowed is true", NPersQueue::NErrorCode::BAD_REQUEST, ctx);
        return;
    }

    auto it = Partitions.find(std::make_pair(ev->Get()->Topic, ev->Get()->Partition));

    if (it == Partitions.end() || it->second.Releasing || it->second.LockGeneration != ev->Get()->Generation) {
        //do nothing - already released partition
        YDB_LOG_WARN_CTX(ctx, "Got NOTACTUAL get status request from client for generation",
            {"PQLOGPREFIX", PQ_LOG_PREFIX},
            {"topic", ev->Get()->Topic},
            {"partition", ev->Get()->Partition},
            {"generation", ev->Get()->Generation});
        return;
    }

    //proxy request to partition - allow initing
    //TODO: add here VerifyReadOffset too and check it against Committed position
    ctx.Send(it->second.Actor, new TEvPQProxy::TEvGetStatus(ev->Get()->Topic, ev->Get()->Partition, ev->Get()->Generation));
}


void TReadSessionActor::Handle(TEvPQProxy::TEvLocked::TPtr& ev, const TActorContext& ctx) {

    RequestNotChecked = true;
    if (!ClientsideLocksAllowed) {
        CloseSession("Locked requests are allowed only when ClientsideLocksAllowed is true", NPersQueue::NErrorCode::BAD_REQUEST, ctx);
        return;
    }
    auto& topic = ev->Get()->Topic;
    if (topic.empty()) {
        CloseSession("empty topic in start_read request", NPersQueue::NErrorCode::BAD_REQUEST, ctx);
        return;

    }
    auto it = Partitions.find(std::make_pair(topic, ev->Get()->Partition));

    if (it == Partitions.end() || it->second.Releasing || it->second.LockGeneration != ev->Get()->Generation) {
        //do nothing - already released partition
        YDB_LOG_WARN_CTX(ctx, "Got NOTACTUAL lock from client for at offset generation",
            {"PQLOGPREFIX", PQ_LOG_PREFIX},
            {"topic", topic},
            {"partition", ev->Get()->Partition},
            {"readOffset", ev->Get()->ReadOffset},
            {"generation", ev->Get()->Generation});

        return;
    }
    YDB_LOG_INFO_CTX(ctx, "Got lock from client for at readOffset commitOffset generation",
        {"PQLOGPREFIX", PQ_LOG_PREFIX},
        {"topic", ev->Get()->Topic},
        {"partition", ev->Get()->Partition},
        {"readOffset", ev->Get()->ReadOffset},
        {"commitOffset", ev->Get()->CommitOffset},
        {"generation", ev->Get()->Generation});

    //proxy request to partition - allow initing
    //TODO: add here VerifyReadOffset too and check it against Committed position
    ctx.Send(it->second.Actor, new TEvPQProxy::TEvLockPartition(ev->Get()->ReadOffset, ev->Get()->CommitOffset, ev->Get()->VerifyReadOffset, true));
}

void TReadSessionActor::DropPartitionIfNeeded(THashMap<std::pair<TString, ui32>, TPartitionActorInfo>::iterator it, const TActorContext& ctx) {
    if (it->second.Commits.empty() && it->second.Released) {
        ctx.Send(it->second.Actor, new TEvents::TEvPoisonPill());
        bool res = ActualPartitionActors.erase(it->second.Actor);
        Y_ABORT_UNLESS(res);

        if (--NumPartitionsFromTopic[it->second.Converter->GetInternalName()] == 0) {
            bool res = TopicCounters.erase(it->second.Converter->GetInternalName());
            Y_ABORT_UNLESS(res);
        }

        if (SessionsActive) {
            PartsPerSession.DecFor(Partitions.size(), 1);
        }
        Partitions.erase(it);
        if (SessionsActive) {
            PartsPerSession.IncFor(Partitions.size(), 1);
        }
    }
}


void TReadSessionActor::Handle(TEvPQProxy::TEvCommitDone::TPtr& ev, const TActorContext& ctx) {

    Y_ABORT_UNLESS(!CommitsDisabled);

    if (!ActualPartitionActor(ev->Sender))
        return;

    ui64 readId = ev->Get()->ReadId;

    auto it = Commits.find(readId);
    Y_ABORT_UNLESS(it != Commits.end());
    --it->second.Partitions;

    auto jt = Partitions.find(std::make_pair(ev->Get()->Topic->GetClientsideName(), ev->Get()->Partition));
    Y_ABORT_UNLESS(jt != Partitions.end());
    Y_ABORT_UNLESS(!jt->second.Commits.empty() && jt->second.Commits.front() == readId);
    jt->second.Commits.pop_front();

    DropPartitionIfNeeded(jt, ctx);

    AnswerForCommitsIfCan(ctx);

    MakeCommit(ctx);
}

void TReadSessionActor::AnswerForCommitsIfCan(const TActorContext& ctx) {
    while (!Commits.empty() && Commits.begin()->second.Partitions == 0) {
        auto it = Commits.begin();
        ui64 readId = it->first;
        TReadResponse result;
        for (ui64 i = it->second.StartReadId; i <= readId; ++i){
            result.MutableCommit()->AddCookie(i);
        }
        YDB_LOG_DEBUG_CTX(ctx, "Replying for commits",
            {"PQLOGPREFIX", PQ_LOG_PREFIX},
            {"startReadId", it->second.StartReadId},
            {"readId", readId});
        ui64 diff = result.ByteSize();
        BytesInflight_ += diff;
        if (BytesInflight) (*BytesInflight) += diff;
        Handler->Reply(std::move(result));

        ui32 commitDurationMs = (ctx.Now() - it->second.StartTime).MilliSeconds();
        CommitLatency.IncFor(commitDurationMs, 1);
        if (commitDurationMs >= AppData(ctx)->PQConfig.GetCommitLatencyBigMs()) {
            SLIBigLatency.Inc();
        }
        Commits.erase(it);
        --CommitsInfly;
        Y_ABORT_UNLESS(Commits.size() == CommitsInfly);
    }
}


void TReadSessionActor::Handle(TEvPQProxy::TEvReadSessionStatus::TPtr& ev, const TActorContext& ctx) {

    THolder<TEvPQProxy::TEvReadSessionStatusResponse> result(new TEvPQProxy::TEvReadSessionStatusResponse());
    result->Record.SetSession(Session);
    result->Record.SetTimestamp(StartTimestamp.MilliSeconds());

    result->Record.SetClientNode(PeerName);
    result->Record.SetProxyNodeId(ctx.SelfID.NodeId());

    for (auto& p : Partitions) {
        auto part = result->Record.AddPartition();
        part->SetTopic(p.first.first);
        part->SetPartition(p.first.second);
        part->SetAssignId(0);
        for (auto& c : NextCommits) {
            part->AddNextCommits(c);
        }
        part->SetReadIdCommitted(ReadIdCommitted);
        part->SetLastReadId(ReadIdToResponse - 1);
        part->SetTimestampMs(0);
    }

    ctx.Send(ev->Sender, result.Release());
}

void TReadSessionActor::Handle(TEvPQProxy::TEvReadInit::TPtr& ev, const TActorContext& ctx) {

    THolder<TEvPQProxy::TEvReadInit> event(ev->Release());

    if (!Topics.empty()) {
        //answer error
        CloseSession("got second init request", NPersQueue::NErrorCode::BAD_REQUEST, ctx);
        return;
    }

    const auto& init = event->Request.GetInit();

    if (!init.TopicsSize()) {
        CloseSession("no topics in init request", NPersQueue::NErrorCode::BAD_REQUEST, ctx);
        return;
    }

    if (init.GetClientId().empty()) {
        CloseSession("no clientId in init request", NPersQueue::NErrorCode::BAD_REQUEST, ctx);
        return;
    }

    if (init.GetProxyCookie() != ctx.SelfID.NodeId() && init.GetProxyCookie() != MAGIC_COOKIE_VALUE) {
        CloseSession("you must perform ChooseProxy request at first and go to ProxyName server with ProxyCookie",  NPersQueue::NErrorCode::BAD_REQUEST, ctx);
        return;
    }

    // ToDo[migration] - consider separate consumer conversion logic - ?
    if (AppData(ctx)->PQConfig.GetTopicsAreFirstClassCitizen()) {
        ClientPath = init.GetClientId();
        ExternalClientId = ClientPath;
        InternalClientId = ConvertNewConsumerName(init.GetClientId());
    } else {
        ClientPath = StripLeadSlash(MakeConsumerPath(init.GetClientId()));
        ExternalClientId = ClientPath;
        InternalClientId = ConvertNewConsumerName(init.GetClientId());
    }

    Auth = event->Request.GetCredentials();
    event->Request.ClearCredentials();
    Y_PROTOBUF_SUPPRESS_NODISCARD Auth.SerializeToString(&AuthStr);
    TStringBuilder session;
    session << ExternalClientId << "_" << ctx.SelfID.NodeId() << "_" << Cookie << "_" << TAppData::RandomProvider->GenRand64();
    Session = session;
    ProtocolVersion = init.GetProtocolVersion();
    CommitsDisabled = init.GetCommitsDisabled();
    UserAgent = init.GetVersion();

    if (ProtocolVersion >= NPersQueue::TReadRequest::ReadParamsInInit) {
        ReadSettingsInited = true;
        MaxReadMessagesCount = NormalizeMaxReadMessagesCount(init.GetMaxReadMessagesCount());
        MaxReadSize = NormalizeMaxReadSize(init.GetMaxReadSize());
        MaxReadPartitionsCount = NormalizeMaxReadPartitionsCount(init.GetMaxReadPartitionsCount());
        MaxTimeLagMs = init.GetMaxTimeLagMs();
        ReadTimestampMs = init.GetReadTimestampMs();
    }

    PeerName = event->PeerName;
    Database = CanonizePath(event->Database);

    ReadOnlyLocal = init.GetReadOnlyLocal();
    SkipTopicsWithRestrictedWriteMode = AppData(ctx)->FeatureFlags.GetEnableSkipReadTopicsWithRestrictedWriteMode();

    if (init.GetCommitIntervalMs()) {
        CommitInterval = Min(CommitInterval, TDuration::MilliSeconds(init.GetCommitIntervalMs()));
    }

    for (ui32 i = 0; i < init.PartitionGroupsSize(); ++i) {
        Groups.push_back(init.GetPartitionGroups(i));
    }
    THashSet<TString> topicsToResolve;
    for (ui32 i = 0; i < init.TopicsSize(); ++i) {
        const auto& t = init.GetTopics(i);

        if  (t.empty()) {
            CloseSession("empty topic in init request", NPersQueue::NErrorCode::BAD_REQUEST, ctx);
            return;
        }

        topicsToResolve.insert(t);
    }
    YDB_LOG_INFO_CTX(ctx, "From",
        {"PQLOGPREFIX", PQ_LOG_PREFIX},
        {"init", event->Request},
        {"peerName", PeerName});

    ClientsideLocksAllowed = init.GetClientsideLocksAllowed();
    BalanceRightNow = init.GetBalancePartitionRightNow() || CommitsDisabled;

    if (!AppData(ctx)->PQConfig.GetTopicsAreFirstClassCitizen()) {
        SetupCounters();
    }

    if (Auth.GetCredentialsCase() == NPersQueueCommon::TCredentials::CREDENTIALS_NOT_SET) {
        YDB_LOG_WARN_CTX(ctx, "Session without AuthInfo",
            {"externalClientId", ExternalClientId},
            {"peerName", PeerName});
        if (SessionsWithoutAuth) {
            ++(*SessionsWithoutAuth);
        }
        if (AppData(ctx)->EnforceUserTokenRequirement || AppData(ctx)->PQConfig.GetRequireCredentialsInNewProtocol()) {
            CloseSession("Unauthenticated access is forbidden, please provide credentials", NPersQueue::NErrorCode::ACCESS_DENIED, ctx);
            return;
        }
    }
    TopicsList = TopicsHandler.GetReadTopicsList(
            topicsToResolve, ReadOnlyLocal, Database
    );
    if (!TopicsList.IsValid) {
        return CloseSession(
                TopicsList.Reason,
                NPersQueue::NErrorCode::BAD_REQUEST, ctx
        );
    }
    SendAuthRequest(ctx);

    auto subGroup = GetServiceCounters(Counters, "pqproxy|SLI");
    Aggr = {{{{"Account", ClientPath.substr(0, ClientPath.find("/"))}}, {"total"}}};
    SLITotal = NKikimr::NPQ::TMultiCounter(subGroup, Aggr, {}, {"RequestsTotal"}, true, "sensor", false);
    SLIErrors = NKikimr::NPQ::TMultiCounter(subGroup, Aggr, {}, {"RequestsError"}, true, "sensor", false);

    SLITotal.Inc();
}


void TReadSessionActor::SendAuthRequest(const TActorContext& ctx) {
    AuthInitActor = {};
    AuthInflight = true;

    if (Auth.GetCredentialsCase() == NPersQueueCommon::TCredentials::CREDENTIALS_NOT_SET) {
        Token = nullptr;
        CreateInitAndAuthActor(ctx);
        return;
    }
    Y_ABORT_UNLESS(TopicsList.IsValid);
    TVector<TDiscoveryConverterPtr> topics;
    for(const auto& t : TopicsList.Topics) {
        if (topics.size() >= 10) {
            break;
        }
        topics.push_back(t.second);
    }
    ctx.Send(PqMetaCache, new TEvDescribeTopicsRequest(topics, false));
}



void TReadSessionActor::HandleDescribeTopicsResponse(TEvDescribeTopicsResponse::TPtr& ev, const TActorContext& ctx) {
    if (InitDone || !SkipTopicsWithRestrictedWriteMode) {
        for (const auto& entry : ev->Get()->Result->ResultSet) {
            if (!entry.PQGroupInfo) {
                continue;
            }
            const auto& pqDescr = entry.PQGroupInfo->Description;
            if (const auto error = NPQ::GetWriteModeError(pqDescr.GetPQTabletConfig())) {
                CloseSession(error->Reason, error->Code, ctx);
                return;
            }
        }
    }

    TString dbId, folderId;
    for (const auto& entry : ev->Get()->Result->ResultSet) {
        if (!entry.PQGroupInfo)
            continue;
        auto& pqDescr = entry.PQGroupInfo->Description;
        dbId = pqDescr.GetPQTabletConfig().GetYdbDatabaseId();
        folderId = pqDescr.GetPQTabletConfig().GetYcFolderId();
        break;
    }

    auto entries = NKikimr::NGRpcProxy::V1::GetTicketParserEntries(dbId, folderId);

    TString ticket;
    switch (Auth.GetCredentialsCase()) {
        case NPersQueueCommon::TCredentials::kTvmServiceTicket:
            ticket = Auth.GetTvmServiceTicket();
            break;
        case NPersQueueCommon::TCredentials::kOauthToken:
            ticket = Auth.GetOauthToken();
            break;
        default:
            CloseSession("Unknown Credentials case", NPersQueue::NErrorCode::BAD_REQUEST, ctx);
            return;
    }

    ctx.Send(MakeTicketParserID(), new TEvTicketParser::TEvAuthorizeTicket({
            .Ticket = ticket,
            .Database = Database,
            .PeerName = PeerName,
            .Entries = entries
        }));
}

void TReadSessionActor::CreateInitAndAuthActor(const TActorContext& ctx) {
    AuthInitActor = ctx.Register(new V1::TReadInitAndAuthActor(
            ctx, ctx.SelfID, InternalClientId, Cookie, Session, PqMetaCache, NewSchemeCache, Counters, Token,
            TopicsList, TopicsHandler.GetLocalCluster()
    ));
}

void TReadSessionActor::Handle(TEvTicketParser::TEvAuthorizeTicketResult::TPtr& ev, const TActorContext& ctx) {
    TString ticket = ev->Get()->Ticket;
    TString maskedTicket = ticket.size() > 5 ? (ticket.substr(0, 5) + "***" + ticket.substr(ticket.size() - 5)) : "***";
    YDB_LOG_DEBUG_CTX(ctx, "CheckACL ticket got result from TICKET_PARSER response",
        {"maskedTicket", maskedTicket},
        {"error", ev->Get()->Error},
        {"user", (!ev->Get()->HasError() ? ev->Get()->Token->GetUserSID() : "")});

    if (ev->Get()->HasError()) {
        if (AppData()->EnforceUserTokenRequirement || AppData()->EnforceUserTokenCheckRequirement) {
            CloseSession(TStringBuilder() << "Ticket parsing error: " << ev->Get()->Error, NPersQueue::NErrorCode::ACCESS_DENIED, ctx);
            return;
        }
    }
    Token = ev->Get()->Token;
    CreateInitAndAuthActor(ctx);
}


void TReadSessionActor::RegisterSession(const TActorId& pipe, const TString& topic, const TActorContext& ctx) {

    YDB_LOG_INFO_CTX(ctx, "Register session",
        {"PQLOGPREFIX", PQ_LOG_PREFIX},
        {"topic", topic});
    THolder<TEvPersQueue::TEvRegisterReadSession> request;
    request.Reset(new TEvPersQueue::TEvRegisterReadSession);
    auto& req = request->Record;
    req.SetSession(Session);
    req.SetClientNode(PeerName);
    ActorIdToProto(pipe, req.MutablePipeClient());
    req.SetClientId(InternalClientId);

    for (ui32 i = 0; i < Groups.size(); ++i) {
        req.AddGroups(Groups[i]);
    }

    NTabletPipe::SendData(ctx, pipe, request.Release());
}

void TReadSessionActor::RegisterSessions(const TActorContext& ctx) {
    InitDone = true;

    LogSession(ctx);

    for (auto& t : Topics) {
        auto& topic = t.first;
        RegisterSession(t.second->PipeClient, topic, ctx);
        NumPartitionsFromTopic[topic] = 0;
    }
}

void TReadSessionActor::SetupBytesReadByUserAgentCounter() {
    BytesReadByUserAgent = GetServiceCounters(Counters, "pqproxy|userAgents", false)
        ->GetSubgroup("host", "")
        ->GetSubgroup("protocol", "pqv0")
        ->GetSubgroup("consumer", ClientPath)
        ->GetSubgroup("user_agent", V1::DropUserAgentSuffix(V1::CleanupCounterValueString(UserAgent)))
        ->GetExpiringNamedCounter("sensor", "BytesReadByUserAgent", true);
}

void TReadSessionActor::SetupCounters()
{
    if (SessionsCreated) {
        return;
    }

    auto subGroup = GetServiceCounters(Counters, "pqproxy|readSession")->GetSubgroup("Client", InternalClientId)->GetSubgroup("ConsumerPath", ClientPath);
    SessionsCreated = subGroup->GetExpiringCounter("SessionsCreated", true);
    SessionsActive = subGroup->GetExpiringCounter("SessionsActive", false);
    SessionsWithoutAuth = subGroup->GetExpiringCounter("WithoutAuth", true);
    SessionsWithOldBatchingVersion = subGroup->GetExpiringCounter("SessionsWithOldBatchingVersion", true); // monitoring to ensure that old version is not used anymore
    Errors = subGroup->GetExpiringCounter("Errors", true);
    PipeReconnects = subGroup->GetExpiringCounter("PipeReconnects", true);

    BytesInflight = subGroup->GetExpiringCounter("BytesInflight", false);

    PartsPerSession = NKikimr::NPQ::TPercentileCounter(subGroup->GetSubgroup("sensor", "PartsPerSession"), {}, {}, "Count",
                                            TVector<std::pair<ui64, TString>>{{1, "1"}, {2, "2"}, {5, "5"},
                                                                              {10, "10"}, {20, "20"}, {50, "50"}, {70, "70"},
                                                                              {100, "100"}, {150, "150"}, {300,"300"}, {99999999, "99999999"}}, false);

    ++(*SessionsCreated);
    ++(*SessionsActive);
    PartsPerSession.IncFor(Partitions.size(), 1); //for 0

    if (ProtocolVersion < NPersQueue::TReadRequest::Batching) {
        ++(*SessionsWithOldBatchingVersion);
    }

    SetupBytesReadByUserAgentCounter();
}


void TReadSessionActor::SetupTopicCounters(const TTopicConverterPtr& topic)
{
    auto& topicCounters = TopicCounters[topic->GetInternalName()];
    auto subGroup = GetServiceCounters(Counters, "pqproxy|readSession");
//client/consumerPath Account/Producer OriginDC Topic/TopicPath

    auto aggr = GetLabels(topic);
    TVector<std::pair<TString, TString>> cons = {{"Client", InternalClientId}, {"ConsumerPath", ClientPath}};

    topicCounters.PartitionsLocked       = NKikimr::NPQ::TMultiCounter(subGroup, aggr, cons, {"PartitionsLocked"}, true);
    topicCounters.PartitionsReleased     = NKikimr::NPQ::TMultiCounter(subGroup, aggr, cons, {"PartitionsReleased"}, true);
    topicCounters.PartitionsToBeReleased = NKikimr::NPQ::TMultiCounter(subGroup, aggr, cons, {"PartitionsToBeReleased"}, false);
    topicCounters.PartitionsToBeLocked   = NKikimr::NPQ::TMultiCounter(subGroup, aggr, cons, {"PartitionsToBeLocked"}, false);
    topicCounters.PartitionsInfly        = NKikimr::NPQ::TMultiCounter(subGroup, aggr, cons, {"PartitionsInfly"}, false);
    topicCounters.Errors                 = NKikimr::NPQ::TMultiCounter(subGroup, aggr, cons, {"PartitionsErrors"}, true);
    topicCounters.Commits                = NKikimr::NPQ::TMultiCounter(subGroup, aggr, cons, {"Commits"}, true);
    topicCounters.WaitsForData           = NKikimr::NPQ::TMultiCounter(subGroup, aggr, cons, {"WaitsForData"}, true);

    SetupBytesReadByUserAgentCounter();
}

void TReadSessionActor::SetupTopicCounters(const TTopicConverterPtr& topic, const TString& cloudId,
                                           const TString& dbId, const TString& dbPath, const bool isServerless, const TString& folderId)
{
    auto& topicCounters = TopicCounters[topic->GetInternalName()];
    auto subGroup = NPersQueue::GetCountersForTopic(Counters, isServerless);
//client/consumerPath Account/Producer OriginDC Topic/TopicPath
    auto subgroups = GetSubgroupsForTopic(topic, cloudId, dbId, dbPath, folderId);
    subgroups.push_back({"consumer", ClientPath});

    topicCounters.PartitionsLocked       = NKikimr::NPQ::TMultiCounter(subGroup, {}, subgroups, {"api.grpc.topic.stream_read.partition_session.started"}, true, "name");
    topicCounters.PartitionsReleased     = NKikimr::NPQ::TMultiCounter(subGroup, {}, subgroups, {"api.grpc.topic.stream_read.partition_session.stopped"}, true, "name");
    topicCounters.PartitionsToBeReleased = NKikimr::NPQ::TMultiCounter(subGroup, {}, subgroups, {"api.grpc.topic.stream_read.partition_session.stopping_count"}, false, "name");
    topicCounters.PartitionsToBeLocked   = NKikimr::NPQ::TMultiCounter(subGroup, {}, subgroups, {"api.grpc.topic.stream_read.partition_session.starting_count"}, false, "name");
    topicCounters.PartitionsInfly        = NKikimr::NPQ::TMultiCounter(subGroup, {}, subgroups, {"api.grpc.topic.stream_read.partition_session.count"}, false, "name");
    topicCounters.Errors                 = NKikimr::NPQ::TMultiCounter(subGroup, {}, subgroups, {"api.grpc.topic.stream_read.partition_session.errors"}, true, "name");
    topicCounters.Commits                = NKikimr::NPQ::TMultiCounter(subGroup, {}, subgroups, {"api.grpc.topic.stream_read.commits"}, true, "name");

    SetupBytesReadByUserAgentCounter();
}

void TReadSessionActor::Handle(V1::TEvPQProxy::TEvAuthResultOk::TPtr& ev, const TActorContext& ctx) {

    LastACLCheckTimestamp = ctx.Now();

    YDB_LOG_DEBUG_CTX(ctx, "Auth ok, got topics, init done",
        {"PQLOGPREFIX", PQ_LOG_PREFIX},
        {"topicAndTablets", ev->Get()->TopicAndTablets.size()},
        {"initDone", InitDone});

    AuthInitActor = TActorId();
    AuthInflight = false;

    if (!InitDone) {
        auto& topics = ev->Get()->TopicAndTablets;
        if (SkipTopicsWithRestrictedWriteMode) {
            std::optional<NPQ::TWriteModeError> firstWriteModeError;
            EraseNodesIf(topics, [&](const auto& entry) {
                const auto& [name, topic] = entry;
                if (auto error = NPQ::GetWriteModeError(topic.WriteMode)) {
                    YDB_LOG_INFO_CTX(ctx, "Skipping topic with restricted write mode",
                        {"PQLOGPREFIX", PQ_LOG_PREFIX},
                        {"topic", topic.TopicNameConverter->GetPrimaryPath()},
                        {"reason", error->Reason});
                    if (!firstWriteModeError) {
                        firstWriteModeError = std::move(error);
                    }
                    TopicsList.Topics.erase(name);
                    return true;
                }
                return false;
            });
            if (topics.empty() && firstWriteModeError) {
                return CloseSession(firstWriteModeError->Reason, firstWriteModeError->Code, ctx);
            }
        }

        ui32 initBorder = AppData(ctx)->PQConfig.GetReadInitLatencyBigMs();
        ui32 readBorder = AppData(ctx)->PQConfig.GetReadLatencyBigMs();
        ui32 readBorderFromDisk = AppData(ctx)->PQConfig.GetReadLatencyFromDiskBigMs();

        auto subGroup = GetServiceCounters(Counters, "pqproxy|SLI");
        InitLatency = NKikimr::NPQ::CreateSLIDurationCounter(subGroup, Aggr, "ReadInit", initBorder, {100, 200, 500, 1000, 1500, 2000, 5000, 10000, 30000, 99999999});
        CommitLatency = NKikimr::NPQ::CreateSLIDurationCounter(subGroup, Aggr, "Commit", AppData(ctx)->PQConfig.GetCommitLatencyBigMs(), {100, 200, 500, 1000, 1500, 2000, 5000, 10000, 30000, 99999999});
        SLIBigLatency = NKikimr::NPQ::TMultiCounter(subGroup, Aggr, {}, {"RequestsBigLatency"}, true, "sensor", false);
        ReadLatency = NKikimr::NPQ::CreateSLIDurationCounter(subGroup, Aggr, "Read", readBorder, {100, 200, 500, 1000, 1500, 2000, 5000, 10000, 30000, 99999999});
        ReadLatencyFromDisk = NKikimr::NPQ::CreateSLIDurationCounter(subGroup, Aggr, "ReadFromDisk", readBorderFromDisk, {100, 200, 500, 1000, 1500, 2000, 5000, 10000, 30000, 99999999});
        SLIBigReadLatency = NKikimr::NPQ::TMultiCounter(subGroup, Aggr, {}, {"ReadBigLatency"}, true, "sensor", false);
        ReadsTotal = NKikimr::NPQ::TMultiCounter(subGroup, Aggr, {}, {"ReadsTotal"}, true, "sensor", false);

        ui32 initDurationMs = (ctx.Now() - StartTime).MilliSeconds();
        InitLatency.IncFor(initDurationMs, 1);
        if (initDurationMs >= initBorder) {
            SLIBigLatency.Inc();
        }


        TReadResponse result;
        result.MutableInit()->SetSessionId(Session);
        ui64 diff = result.ByteSize();
        BytesInflight_ += diff;
        if (BytesInflight) (*BytesInflight) += diff;

        Handler->Reply(std::move(result));

        Handler->ReadyForNextRead();

        Y_ABORT_UNLESS(!BalancersInitStarted);
        BalancersInitStarted = true;

        for (auto& [name, t] : topics) {
            auto& topicHolder = Topics[t.TopicNameConverter->GetInternalName()];
            if (!topicHolder) {
                topicHolder = std::make_shared<TTopicHolder>();
            }
            topicHolder->TabletID = t.TabletID;
            topicHolder->CloudId = t.CloudId;
            topicHolder->DbId = t.DbId;
            topicHolder->DbPath = t.DbPath;
            topicHolder->IsServerless = t.IsServerless;
            topicHolder->FolderId = t.FolderId;
            topicHolder->FullConverter = t.TopicNameConverter;
            topicHolder->SetPartitionGraph(t.PartitionGraph);
            FullPathToConverter[t.TopicNameConverter->GetPrimaryPath()] = t.TopicNameConverter;
            const auto& second = t.TopicNameConverter->GetSecondaryPath();
            if (!second.empty()) {
                FullPathToConverter[second] = t.TopicNameConverter;
            }
        }

        for (auto& t : Topics) {
            NTabletPipe::TClientConfig clientConfig;

            clientConfig.CheckAliveness = false;

            clientConfig.RetryPolicy = RetryPolicyForPipes;
            t.second->PipeClient = ctx.RegisterWithSameMailbox(NTabletPipe::CreateClient(ctx.SelfID, t.second->TabletID, clientConfig));
        }

        RegisterSessions(ctx);

        ctx.Schedule(Min(CommitInterval, CHECK_ACL_DELAY), new TEvents::TEvWakeup());
    } else {
        for (auto& [name, t] : ev->Get()->TopicAndTablets) {
            auto it = Topics.find(t.TopicNameConverter->GetInternalName());
            if (it == Topics.end()) {
                CloseSession(TStringBuilder() << "list of topics changed - new topic '" <<
                             t.TopicNameConverter->GetInternalName() << "' found",
                             NPersQueue::NErrorCode::BAD_REQUEST, ctx);
                return;
            }
            it->second->SetPartitionGraph(t.PartitionGraph);
        }
    }

    while (!Locks.empty()) {
        ctx.Send(ctx.SelfID, std::move(Locks.front()));
        Locks.pop_front();
    }
}


void TReadSessionActor::Handle(TEvPersQueue::TEvLockPartition::TPtr& ev, const TActorContext& ctx) {

    auto& record = ev->Get()->Record;
    Y_ABORT_UNLESS(record.GetSession() == Session);
    Y_ABORT_UNLESS(record.GetClientId() == InternalClientId);

    TActorId pipe = ActorIdFromProto(record.GetPipeClient());
    auto path = record.GetPath();
    if (path.empty()) {
        path = record.GetTopic();
    }

    auto converterIter = FullPathToConverter.find(NPersQueue::NormalizeFullPath(path));
    if (converterIter.IsEnd()) {
        YDB_LOG_ALERT_CTX(ctx, "Ignored ev lock for event path not recognized",
            {"PQLOGPREFIX", PQ_LOG_PREFIX},
            {"record", record.ShortDebugString()});
        CloseSession(
                TStringBuilder() << "Internal server error, cannot parse lock event: " << record.ShortDebugString() << ", reason: topic not found",
                NPersQueue::NErrorCode::ERROR, ctx
        );
        return;
    }
    //auto topic = converterIter->second->GetClientsideName();
    auto intName = converterIter->second->GetInternalName();
    Y_ABORT_UNLESS(!intName.empty());
    auto jt = Topics.find(intName);

    if (jt == Topics.end() || pipe != jt->second->PipeClient) { //this is message from old version of pipe
        YDB_LOG_DEBUG_CTX(ctx, "Ignored ev lock for topic path recognized, but topic is unknown, this is unexpected",
            {"PQLOGPREFIX", PQ_LOG_PREFIX},
            {"topic", converterIter->second->GetPrintableString()});
        return;
    }

    auto partitionGraph = jt->second->GetPartitionGraph();
    auto* partitionNode = partitionGraph->GetPartition(record.GetPartition());
    if (!partitionNode) {
        YDB_LOG_DEBUG_CTX(ctx, "Lock for unknown partition",
            {"PQLOGPREFIX", PQ_LOG_PREFIX},
            {"partition", record.GetPartition()});
        Locks.push_back(ev->Release());
        if (!AuthInflight) {
            SendAuthRequest(ctx);
        }
        return;
    }

    // ToDo[counters]
    if (NumPartitionsFromTopic[intName]++ == 0) {
        if (AppData(ctx)->PQConfig.GetTopicsAreFirstClassCitizen()) {
            SetupTopicCounters(converterIter->second, jt->second->CloudId, jt->second->DbId, jt->second->DbPath, jt->second->IsServerless, jt->second->FolderId);
        } else {
            SetupTopicCounters(converterIter->second);
        }
    }

    auto it = TopicCounters.find(intName);
    Y_ABORT_UNLESS(it != TopicCounters.end());

    auto database = jt->second->DbPath;
    IActor* partitionActor = new TPartitionActor(
            ctx.SelfID, InternalClientId, Cookie, Session, record.GetGeneration(),
            record.GetStep(), jt->second->FullConverter, database, record.GetPartition(), record.GetTabletId(), it->second,
            ClientDC, jt->second
    );

    TActorId actorId = ctx.Register(partitionActor);
    if (SessionsActive) {
        PartsPerSession.DecFor(Partitions.size(), 1);
    }
    Y_ABORT_UNLESS(record.GetGeneration() > 0);
    //Partitions use clientside name !
    auto pp = Partitions.insert({
        std::make_pair(jt->second->FullConverter->GetClientsideName(), record.GetPartition()),
        TPartitionActorInfo{actorId, (((ui64)record.GetGeneration()) << 32) + record.GetStep(), jt->second->FullConverter}
    });
    Y_ABORT_UNLESS(pp.second);
    if (SessionsActive) {
        PartsPerSession.IncFor(Partitions.size(), 1);
    }

    bool res = ActualPartitionActors.insert(actorId).second;
    Y_ABORT_UNLESS(res);

    it->second.PartitionsLocked.Inc();
    it->second.PartitionsInfly.Inc();

    YDB_LOG_INFO_CTX(ctx, "Lock partition",
        {"PQLOGPREFIX", PQ_LOG_PREFIX},
        {"ev", record});

    ctx.Send(actorId, new TEvPQProxy::TEvLockPartition(0, 0, false, !ClientsideLocksAllowed));
}

void TReadSessionActor::Handle(TEvPQProxy::TEvPartitionStatus::TPtr& ev, const TActorContext& ctx) {
    if (!ActualPartitionActor(ev->Sender))
        return;

    auto& evTopic = ev->Get()->Topic;
    auto it = Partitions.find(std::make_pair(evTopic->GetClientsideName(), ev->Get()->Partition));
    Y_ABORT_UNLESS(it != Partitions.end());
    if (!it->second.LockGeneration) {
        YDB_LOG_ALERT_CTX(ctx, "The unlocked partition status has been requested",
            {"PQLOGPREFIX", PQ_LOG_PREFIX},
            {"partition", ev->Get()->Partition});
        CloseSession(
                TStringBuilder() << "Internal server error, the unlocked partition " << ev->Get()->Partition << " status has been requested",
                NPersQueue::NErrorCode::ERROR, ctx
        );
        return;
    }

    if (it->second.Releasing) //lock request for already released partition - ignore
        return;

    if (ev->Get()->Init) {
        Y_ABORT_UNLESS(!it->second.LockSent);

        it->second.LockSent = true;
        auto topicIter = Topics.find(evTopic->GetInternalName());
        Y_ABORT_UNLESS(topicIter != Topics.end());
        Y_ABORT_UNLESS(ClientsideLocksAllowed);
        TReadResponse result;
        auto lock = result.MutableLock();
        lock->SetTopic(topicIter->second->FullConverter->GetClientsideName());
        lock->SetPartition(ev->Get()->Partition);
        lock->SetReadOffset(ev->Get()->Offset);
        lock->SetEndOffset(ev->Get()->EndOffset);
        lock->SetGeneration(it->second.LockGeneration);
        auto jt = PartitionToReadResponse.find(it->second.Actor);
        if (jt == PartitionToReadResponse.end()) {
            ui64 diff = result.ByteSize();
            BytesInflight_ += diff;
            if (BytesInflight) (*BytesInflight) += diff;
            Handler->Reply(std::move(result));
        } else {
            jt->second->ControlMessages.push_back(result);
        }
    } else {
        Y_ABORT_UNLESS(it->second.LockSent);
        TReadResponse result;
        auto status = result.MutablePartitionStatus();
        status->SetTopic(ev->Get()->Topic->GetClientsideName());
        status->SetPartition(ev->Get()->Partition);
        status->SetEndOffset(ev->Get()->EndOffset);
        status->SetGeneration(it->second.LockGeneration);
        status->SetCommittedOffset(ev->Get()->Offset);
        status->SetWriteWatermarkMs(ev->Get()->WriteTimestampEstimateMs);
        auto jt = PartitionToReadResponse.find(it->second.Actor);
        if (jt == PartitionToReadResponse.end()) {
            ui64 diff = result.ByteSize();
            BytesInflight_ += diff;
            if (BytesInflight) (*BytesInflight) += diff;
            Handler->Reply(std::move(result));
        } else {
            jt->second->ControlMessages.push_back(result);
        }

    }
}

void TReadSessionActor::Handle(TEvPersQueue::TEvError::TPtr& ev, const TActorContext& ctx) {
    CloseSession(ev->Get()->Record.GetDescription(), ev->Get()->Record.GetCode(), ctx);
}


void TReadSessionActor::Handle(TEvPersQueue::TEvReleasePartition::TPtr& ev, const TActorContext& ctx) {
    auto& record = ev->Get()->Record;
    Y_ABORT_UNLESS(record.GetSession() == Session);
    Y_ABORT_UNLESS(record.GetClientId() == InternalClientId);
    auto topic = record.GetPath();
    if (topic.empty()) {
        topic = record.GetTopic();
    }
    ui32 group = record.HasGroup() ? record.GetGroup() : 0;

    auto converterIter = FullPathToConverter.find(NPersQueue::NormalizeFullPath(topic));
    if (converterIter.IsEnd()) {
        YDB_LOG_ALERT_CTX(ctx, "Failed to parse balancer",
            {"PQLOGPREFIX", PQ_LOG_PREFIX},
            {"response", record.ShortDebugString()});
        CloseSession(
                TStringBuilder() << "Internal server error, cannot parse release event: " << record.ShortDebugString() << ", path not recognized",
                NPersQueue::NErrorCode::ERROR, ctx
        );
        return;
    }
    auto name = converterIter->second->GetInternalName();
    auto clientName = converterIter->second->GetClientsideName();

    auto it = Topics.find(name);
    Y_ABORT_UNLESS(it != Topics.end());

    TActorId pipe = ActorIdFromProto(record.GetPipeClient());

    if (pipe != it->second->PipeClient) { //this is message from old version of pipe
        return;
    }

    auto onUnknownPartition = [&](auto& marker) {
        YDB_LOG_ALERT_CTX(ctx, "Releasing unknown",
            {"PQLOGPREFIX", PQ_LOG_PREFIX},
            {"partition", record.ShortDebugString()},
            {"marker", marker});
        CloseSession(
                TStringBuilder() << "Internal server error, releasing unknown partition: " << record.ShortDebugString() << " " << marker,
                NPersQueue::NErrorCode::ERROR, ctx
        );
    };

    if (Partitions.empty()) {
        return onUnknownPartition("#PQv0.01");
    }

    TActorId actorId = TActorId{};
    auto jt = Partitions.begin();
    ui32 i = 0;
    for (auto it = Partitions.begin(); it != Partitions.end(); ++it) {
        if (it->first.first == clientName && !it->second.Releasing && (group == 0 || it->first.second + 1 == group)) {
            ++i;
            if (rand() % i == 0) { //will lead to 1/n probability for each of n partitions
                actorId = it->second.Actor;
                jt = it;
            }
        }
    }
    if (!actorId) {
        return onUnknownPartition("#PQv0.02");
    }

    {
        auto it = TopicCounters.find(name);
        Y_ABORT_UNLESS(it != TopicCounters.end());
        it->second.PartitionsToBeReleased.Inc();
    }

    YDB_LOG_INFO_CTX(ctx, "Releasing",
        {"PQLOGPREFIX", PQ_LOG_PREFIX},
        {"key", jt->first.first},
        {"partition", jt->first.second});
    jt->second.Releasing = true;

    ctx.Send(actorId, new TEvPQProxy::TEvReleasePartition());
    if (ClientsideLocksAllowed && jt->second.LockSent && !jt->second.Reading) { //locked and no active reads
        if (!ProcessReleasePartition(jt, BalanceRightNow, false, ctx)) { // returns false if actor died
            return;
        }
    }
    AnswerForCommitsIfCan(ctx); // in case of killing partition
}


void TReadSessionActor::Handle(TEvPQProxy::TEvPartitionReleased::TPtr& ev, const TActorContext& ctx) {
    if (!ActualPartitionActor(ev->Sender))
        return;

    const auto& topic = ev->Get()->Topic;
    const ui32 partition = ev->Get()->Partition;

    auto jt = Partitions.find(std::make_pair(topic->GetClientsideName(), partition));
    Y_ABORT_UNLESS(jt != Partitions.end(), "session %s topic %s part %u", Session.c_str(), topic->GetInternalName().c_str(), partition);
    Y_ABORT_UNLESS(jt->second.Releasing);
    jt->second.Released = true;

    {
        auto it = TopicCounters.find(topic->GetInternalName());
        Y_ABORT_UNLESS(it != TopicCounters.end());
        it->second.PartitionsReleased.Inc();
        it->second.PartitionsInfly.Dec();
        it->second.PartitionsToBeReleased.Dec();

    }

    InformBalancerAboutRelease(jt, ctx);

    DropPartitionIfNeeded(jt, ctx);
}

void TReadSessionActor::InformBalancerAboutRelease(const THashMap<std::pair<TString, ui32>, TPartitionActorInfo>::iterator& it, const TActorContext& ctx) {

    THolder<TEvPersQueue::TEvPartitionReleased> request;
    request.Reset(new TEvPersQueue::TEvPartitionReleased);
    auto& req = request->Record;

    auto jt = Topics.find(it->second.Converter->GetInternalName());
    Y_ABORT_UNLESS(jt != Topics.end());

    req.SetSession(Session);
    ActorIdToProto(jt->second->PipeClient, req.MutablePipeClient());
    req.SetClientId(InternalClientId);
    req.SetTopic(it->first.first);
    req.SetPartition(it->first.second);

    YDB_LOG_INFO_CTX(ctx, "Released",
        {"PQLOGPREFIX", PQ_LOG_PREFIX},
        {"key", it->first.first},
        {"partition", it->first.second});

    NTabletPipe::SendData(ctx, jt->second->PipeClient, request.Release());
}


void TReadSessionActor::CloseSession(const TString& errorReason, const NPersQueue::NErrorCode::EErrorCode errorCode, const NActors::TActorContext& ctx) {

    if (errorCode != NPersQueue::NErrorCode::OK) {

        if (InternalErrorCode(errorCode)) {
            SLIErrors.Inc();
        }

        if (Errors) {
            ++(*Errors);
        } else {
            if (!AppData(ctx)->PQConfig.GetTopicsAreFirstClassCitizen()) {
                ++(*GetServiceCounters(Counters, "pqproxy|readSession")->GetCounter("Errors", true));
            }
        }

        TReadResponse result;

        auto error = result.MutableError();
        error->SetDescription(errorReason);
        error->SetCode(errorCode);

        YDB_LOG_INFO_CTX(ctx, "Closed with error",
            {"PQLOGPREFIX", PQ_LOG_PREFIX},
            {"reason", errorReason});
        if (!Handler->IsShuttingDown()) {
            ui64 diff = result.ByteSize();
            BytesInflight_ += diff;
            if (BytesInflight) (*BytesInflight) += diff;
            Handler->Reply(std::move(result));
        } else {
            YDB_LOG_WARN_CTX(ctx, "GRps is shutting down, skip reply",
                {"PQLOGPREFIX", PQ_LOG_PREFIX});
        }
    } else {
        YDB_LOG_INFO_CTX(ctx, "Closed",
            {"PQLOGPREFIX", PQ_LOG_PREFIX});
    }

    Die(ctx);
}


void TReadSessionActor::Handle(TEvTabletPipe::TEvClientConnected::TPtr& ev, const TActorContext& ctx) {
    TEvTabletPipe::TEvClientConnected *msg = ev->Get();
    if (msg->Status != NKikimrProto::OK) {
        if (msg->Dead) {
            CloseSession(TStringBuilder() << "one of topics is deleted, tablet " << msg->TabletId, NPersQueue::NErrorCode::BAD_REQUEST, ctx);
            return;
        }
        //TODO: remove it
        CloseSession(TStringBuilder() << "unable to connect to one of topics, tablet " << msg->TabletId, NPersQueue::NErrorCode::ERROR, ctx);
        return;

        const bool isAlive = ProcessBalancerDead(msg->TabletId, ctx); // returns false if actor died
        Y_UNUSED(isAlive);
        return;
    }
}

bool TReadSessionActor::ActualPartitionActor(const TActorId& part) {
    return ActualPartitionActors.contains(part);
}


bool TReadSessionActor::ProcessReleasePartition(const THashMap<std::pair<TString, ui32>, TPartitionActorInfo>::iterator& it,
                                    bool kill, bool couldBeReads, const TActorContext& ctx)
{
    //inform client
    if (ClientsideLocksAllowed && it->second.LockSent) {
        TReadResponse result;
        result.MutableRelease()->SetTopic(it->first.first);
        result.MutableRelease()->SetPartition(it->first.second);
        result.MutableRelease()->SetCanCommit(!kill);
        result.MutableRelease()->SetGeneration(it->second.LockGeneration);
        auto jt = PartitionToReadResponse.find(it->second.Actor);
        if (jt == PartitionToReadResponse.end()) {
            ui64 diff = result.ByteSize();
            BytesInflight_ += diff;
            if (BytesInflight) (*BytesInflight) += diff;
            Handler->Reply(std::move(result));
        } else {
            jt->second->ControlMessages.push_back(result);
        }
        it->second.LockGeneration = 0;
        it->second.LockSent = false;
    }

    if (!kill) {
        return true;
    }

    {
        auto jt = TopicCounters.find(it->second.Converter->GetInternalName());
        Y_ABORT_UNLESS(jt != TopicCounters.end());
        jt->second.PartitionsReleased.Inc();
        jt->second.PartitionsInfly.Dec();
        if (!it->second.Released && it->second.Releasing) {
            jt->second.PartitionsToBeReleased.Dec();
        }
    }

    //process commits
    for (auto& c : it->second.Commits) {
        auto kt = Commits.find(c);
        Y_ABORT_UNLESS(kt != Commits.end());
        --kt->second.Partitions;
    }
    it->second.Commits.clear();

    Y_ABORT_UNLESS(couldBeReads || !it->second.Reading);
    //process reads
    TFormedReadResponse::TPtr formedResponseToAnswer;
    if (it->second.Reading) {
        const auto readIt = PartitionToReadResponse.find(it->second.Actor);
        Y_ABORT_UNLESS(readIt != PartitionToReadResponse.end());
        if (--readIt->second->RequestsInfly == 0) {
            formedResponseToAnswer = readIt->second;
        }
    }

    InformBalancerAboutRelease(it, ctx);

    it->second.Released = true; //to force drop
    DropPartitionIfNeeded(it, ctx); //partition will be dropped

    if (formedResponseToAnswer) {
        return ProcessAnswer(ctx, formedResponseToAnswer); // returns false if actor died
    }
    return true;
}


bool TReadSessionActor::ProcessBalancerDead(const ui64 tablet, const TActorContext& ctx) {
    for (auto& t : Topics) {
        if (t.second->TabletID == tablet) {
            YDB_LOG_INFO_CTX(ctx, "Balancer for topic is dead, restarting all from this topic",
                {"PQLOGPREFIX", PQ_LOG_PREFIX},
                {"topic", t.first});

            //Drop all partitions from this topic
            for (auto it = Partitions.begin(); it != Partitions.end();) {
                if (it->second.Converter->GetInternalName() == t.first) { //partition from this topic
                    // kill actor
                    auto jt = it;
                    ++it;
                    if (!ProcessReleasePartition(jt, true, true, ctx)) { // returns false if actor died
                        return false;
                    }
                } else {
                    ++it;
                }
            }

            AnswerForCommitsIfCan(ctx);

            //reconnect pipe
            NTabletPipe::TClientConfig clientConfig;
            clientConfig.CheckAliveness = false;
            clientConfig.RetryPolicy = RetryPolicyForPipes;
            t.second->PipeClient = ctx.RegisterWithSameMailbox(NTabletPipe::CreateClient(ctx.SelfID, t.second->TabletID, clientConfig));
            if (InitDone) {
                if (PipeReconnects) {
                    ++(*PipeReconnects);
                    ++(*Errors);
                }

                RegisterSession(t.second->PipeClient, t.first, ctx);
            }
        }
    }
    return true;
}


void TReadSessionActor::Handle(TEvTabletPipe::TEvClientDestroyed::TPtr& ev, const TActorContext& ctx) {
    const bool isAlive = ProcessBalancerDead(ev->Get()->TabletId, ctx); // returns false if actor died
    Y_UNUSED(isAlive);
}

void TReadSessionActor::ProcessAuth(const NPersQueueCommon::TCredentials& auth) {
    TString tmp;
    Y_PROTOBUF_SUPPRESS_NODISCARD auth.SerializeToString(&tmp);
    if (auth.GetCredentialsCase() != NPersQueueCommon::TCredentials::CREDENTIALS_NOT_SET && tmp != AuthStr) {
        Auth = auth;
        AuthStr = tmp;
        ForceACLCheck = true;
    }
}

void TReadSessionActor::Handle(TEvPQProxy::TEvRead::TPtr& ev, const TActorContext& ctx) {
    RequestNotChecked = true;

    THolder<TEvPQProxy::TEvRead> event(ev->Release());

    Handler->ReadyForNextRead();


    ProcessAuth(event->Request.GetCredentials());
    event->Request.ClearCredentials();

    YDB_LOG_DEBUG_CTX(ctx, "Got read with",
        {"PQLOGPREFIX", PQ_LOG_PREFIX},
        {"request", event->Request.GetRead()},
        {"guid", event->Guid});

    Reads.emplace_back(event.Release());

    const bool isAlive = ProcessReads(ctx); // returns false if actor died
    Y_UNUSED(isAlive);
}


i64 TReadSessionActor::TFormedReadResponse::ApplyResponse(NPersQueue::TReadResponse&& resp) {
    Y_ABORT_UNLESS(resp.GetBatchedData().PartitionDataSize() == 1);
    Response.MutableBatchedData()->AddPartitionData()->Swap(resp.MutableBatchedData()->MutablePartitionData(0));
    i64 prev = Response.ByteSize();
    std::swap<i64>(prev, ByteSize);
    return ByteSize - prev;
}


void TReadSessionActor::Handle(TEvPQProxy::TEvReadResponse::TPtr& ev, const TActorContext& ctx) {
    TActorId sender = ev->Sender;
    if (!ActualPartitionActor(sender))
        return;

    THolder<TEvPQProxy::TEvReadResponse> event(ev->Release());

    Y_ABORT_UNLESS(event->Response.GetBatchedData().GetCookie() == 0); // cookie is not assigned
    Y_ABORT_UNLESS(event->Response.GetBatchedData().PartitionDataSize() == 1);

    const TString topic = event->Response.GetBatchedData().GetPartitionData(0).GetTopic();
    const ui32 partition = event->Response.GetBatchedData().GetPartitionData(0).GetPartition();
    std::pair<TString, ui32> key(topic, partition);
    // Topic is expected to have clientSide name
    const auto partitionIt = Partitions.find(key);
    Y_ABORT_UNLESS(partitionIt != Partitions.end());
    Y_ABORT_UNLESS(partitionIt->second.Reading);
    partitionIt->second.Reading = false;

    auto it = PartitionToReadResponse.find(sender);
    Y_ABORT_UNLESS(it != PartitionToReadResponse.end());

    TFormedReadResponse::TPtr formedResponse = it->second;

    YDB_LOG_DEBUG_CTX(ctx, "Read done guid size",
        {"PQLOGPREFIX", PQ_LOG_PREFIX},
        {"guid", formedResponse->Guid},
        {"keyFirst", key.first},
        {"keySecond", key.second},
        {"byteSize", event->Response.ByteSize()});

    const i64 diff = formedResponse->ApplyResponse(std::move(event->Response));
    if (event->FromDisk) {
        formedResponse->FromDisk = true;
    }
    formedResponse->WaitQuotaTime = Max(formedResponse->WaitQuotaTime, event->WaitQuotaTime);
    --formedResponse->RequestsInfly;
    formedResponse->Offsets.PartitionOffsets.emplace_back(sender, topic, partition, event->NextReadOffset);

    BytesInflight_ += diff;
    if (BytesInflight) (*BytesInflight) += diff;

    if (ClientsideLocksAllowed && partitionIt->second.LockSent && partitionIt->second.Releasing) { //locked and need to be released
        if (!ProcessReleasePartition(partitionIt, BalanceRightNow, false, ctx)) { // returns false if actor died
            return;
        }
    }
    AnswerForCommitsIfCan(ctx); // in case of killing partition

    if (formedResponse->RequestsInfly == 0) {
        const bool isAlive = ProcessAnswer(ctx, formedResponse); // returns false if actor died
        Y_UNUSED(isAlive);
    }
}


bool TReadSessionActor::ProcessAnswer(const TActorContext& ctx, TFormedReadResponse::TPtr formedResponse) {
    ui32 readDurationMs = (ctx.Now() - formedResponse->Start - formedResponse->WaitQuotaTime).MilliSeconds();
    if (formedResponse->FromDisk) {
        ReadLatencyFromDisk.IncFor(readDurationMs, 1);
    } else {
        ReadLatency.IncFor(readDurationMs, 1);
    }
    if (readDurationMs >= (formedResponse->FromDisk ? AppData(ctx)->PQConfig.GetReadLatencyFromDiskBigMs() : AppData(ctx)->PQConfig.GetReadLatencyBigMs())) {
        SLIBigReadLatency.Inc();
    }

    Y_ABORT_UNLESS(formedResponse->RequestsInfly == 0);
    i64 diff = formedResponse->Response.ByteSize();

    BytesReadByUserAgent->Add(diff);

    const bool hasMessages = HasMessages(formedResponse->Response.GetBatchedData());
    if (hasMessages) {
        YDB_LOG_DEBUG_CTX(ctx, "Assign read id to read request",
            {"PQLOGPREFIX", PQ_LOG_PREFIX},
            {"readIdToResponse", ReadIdToResponse},
            {"guid", formedResponse->Guid});
        formedResponse->Response.MutableBatchedData()->SetCookie(ReadIdToResponse);
        // reply to client
        if (ProtocolVersion < NPersQueue::TReadRequest::Batching) {
            ConvertToOldBatch(formedResponse->Response);
        }
        diff -= formedResponse->Response.ByteSize(); // Bytes will be tracked inside handler
        Handler->Reply(std::move(formedResponse->Response));
    } else {
        YDB_LOG_DEBUG_CTX(ctx, "Empty read result start new reading",
            {"PQLOGPREFIX", PQ_LOG_PREFIX},
            {"guid", formedResponse->Guid});
    }

    BytesInflight_ -= diff;
    if (BytesInflight) (*BytesInflight) -= diff;

    for (auto& r : formedResponse->ControlMessages) {
        ui64 diff = r.ByteSize();
        BytesInflight_ += diff;
        if (BytesInflight) (*BytesInflight) += diff;
        Handler->Reply(std::move(r));
    }

    for (const TActorId& p : formedResponse->PartitionsTookPartInRead) {
        PartitionToReadResponse.erase(p);
    }

    // Bring back available partitions.
    // If some partition was removed from partitions container, it is not bad because it will be checked during read processing.
    AvailablePartitions.insert(formedResponse->PartitionsBecameAvailable.begin(), formedResponse->PartitionsBecameAvailable.end());

    formedResponse->Offsets.ReadId = ReadIdToResponse;

    RequestedBytes -= formedResponse->RequestedBytes;

    ReadsInfly--;

    if (hasMessages) {
        if (!CommitsDisabled)
            Offsets.emplace_back(std::move(formedResponse->Offsets)); // even empty responses are needed for correct offsets commit.
        ReadIdToResponse++;
    } else {
        // process new read
        NPersQueue::TReadRequest req;
        req.MutableRead();
        Reads.emplace_back(new TEvPQProxy::TEvRead(req, formedResponse->Guid)); // Start new reading request with the same guid
    }

    return ProcessReads(ctx); // returns false if actor died
}


void TReadSessionActor::Handle(TEvPQProxy::TEvCloseSession::TPtr& ev, const TActorContext& ctx) {
    CloseSession(ev->Get()->Reason, ev->Get()->ErrorCode, ctx);
}

void TReadSessionActor::Handle(V1::TEvPQProxy::TEvCloseSession::TPtr& ev, const TActorContext& ctx) {
    CloseSession(ev->Get()->Reason, NErrorCode::EErrorCode(ev->Get()->ErrorCode - 500000), ctx);
}

ui32 TReadSessionActor::NormalizeMaxReadMessagesCount(ui32 sourceValue) {
    ui32 count = Min<ui32>(sourceValue, Max<i32>());
    if (count == 0) {
        count = Max<i32>();
    }
    return count;
}

ui32 TReadSessionActor::NormalizeMaxReadSize(ui32 sourceValue) {
    ui32 size = Min<ui32>(sourceValue, MAX_READ_SIZE);
    if (size == 0) {
        size = MAX_READ_SIZE;
    }
    return size;
}

ui32 TReadSessionActor::NormalizeMaxReadPartitionsCount(ui32 sourceValue) {
    ui32 maxPartitions = sourceValue;
    if (maxPartitions == 0) {
        maxPartitions = Max<ui32>();
    }
    return maxPartitions;
}

bool TReadSessionActor::CheckAndUpdateReadSettings(const NPersQueue::TReadRequest::TRead& readRequest) {
    if (ReadSettingsInited) { // already updated. Check that settings are not changed.
        const bool hasSettings = readRequest.GetMaxCount()
            || readRequest.GetMaxSize()
            || readRequest.GetPartitionsAtOnce()
            || readRequest.GetMaxTimeLagMs()
            || readRequest.GetReadTimestampMs();
        if (!hasSettings) {
            return true;
        }

        const bool settingsChanged = NormalizeMaxReadMessagesCount(readRequest.GetMaxCount()) != MaxReadMessagesCount
            || NormalizeMaxReadSize(readRequest.GetMaxSize()) != MaxReadSize
            || NormalizeMaxReadPartitionsCount(readRequest.GetPartitionsAtOnce()) != MaxReadPartitionsCount
            || readRequest.GetMaxTimeLagMs() != MaxTimeLagMs
            || readRequest.GetReadTimestampMs() != ReadTimestampMs;
        return !settingsChanged;
    } else {
        // Update settings for the first time
        ReadSettingsInited = true;
        MaxReadMessagesCount = NormalizeMaxReadMessagesCount(readRequest.GetMaxCount());
        MaxReadSize = NormalizeMaxReadSize(readRequest.GetMaxSize());
        MaxReadPartitionsCount = NormalizeMaxReadPartitionsCount(readRequest.GetPartitionsAtOnce());
        MaxTimeLagMs = readRequest.GetMaxTimeLagMs();
        ReadTimestampMs = readRequest.GetReadTimestampMs();
        return true;
    }
}

bool TReadSessionActor::ProcessReads(const TActorContext& ctx) {
    while (!Reads.empty() && BytesInflight_ + RequestedBytes < MAX_INFLY_BYTES && ReadsInfly < MAX_INFLY_READS) {
        const auto& readRequest = Reads.front()->Request.GetRead();
        if (!CheckAndUpdateReadSettings(readRequest)) {
            CloseSession("read settings were changed in read request", NPersQueue::NErrorCode::BAD_REQUEST, ctx);
            return false;
        }

        if (Offsets.size() >= AppData(ctx)->PQConfig.GetMaxReadCookies() + 10) {
            CloseSession(TStringBuilder() << "got more than " << AppData(ctx)->PQConfig.GetMaxReadCookies() << " uncommitted reads", NPersQueue::NErrorCode::BAD_REQUEST, ctx);
            return false;
        }

        ui32 count = MaxReadMessagesCount;
        ui64 size = MaxReadSize;
        ui32 maxPartitions = MaxReadPartitionsCount;
        ui32 partitionsAsked = 0;

        TFormedReadResponse::TPtr formedResponse = new TFormedReadResponse(Reads.front()->Guid, ctx.Now());
        while (!AvailablePartitions.empty()) {
            auto part = *AvailablePartitions.begin();
            AvailablePartitions.erase(AvailablePartitions.begin());

            auto it = Partitions.find(std::make_pair(part.Topic->GetClientsideName(), part.Partition));
            if (it == Partitions.end() || it->second.Releasing || it->second.Actor != part.Actor) { //this is already released partition
                continue;
            }
            //add this partition to reading
            ++partitionsAsked;

            TAutoPtr<TEvPQProxy::TEvRead> read = new TEvPQProxy::TEvRead(Reads.front()->Request, Reads.front()->Guid);
            const ui32 ccount = Min<ui32>(part.MsgLag * LAG_GROW_MULTIPLIER, count);
            count -= ccount;
            const ui64 csize = (ui64)Min<double>(part.SizeLag * LAG_GROW_MULTIPLIER, size);
            size -= csize;

            Y_ABORT_UNLESS(csize < Max<i32>());
            auto* readR = read->Request.MutableRead();
            readR->SetMaxCount(ccount);
            readR->SetMaxSize(csize);
            readR->SetMaxTimeLagMs(MaxTimeLagMs);
            readR->SetReadTimestampMs(ReadTimestampMs);

            YDB_LOG_DEBUG_CTX(ctx, "Performing read with guid from count size partitionsAsked maxTimeLag ms",
                {"PQLOGPREFIX", PQ_LOG_PREFIX},
                {"request", (*readR)},
                {"guid", read->Guid},
                {"topic", part.Topic->GetPrintableString()},
                {"partition", part.Partition},
                {"ccount", ccount},
                {"csize", csize},
                {"partitionsAsked", partitionsAsked},
                {"maxTimeLagMs", MaxTimeLagMs});


            Y_ABORT_UNLESS(!it->second.Reading);
            it->second.Reading = true;
            formedResponse->PartitionsTookPartInRead.insert(it->second.Actor);

            RequestedBytes += csize;
            formedResponse->RequestedBytes += csize;

            ctx.Send(it->second.Actor, read.Release());
            const auto insertResult = PartitionToReadResponse.insert(std::make_pair(it->second.Actor, formedResponse));
            Y_ABORT_UNLESS(insertResult.second);

            if (--maxPartitions == 0 || count == 0 || size == 0)
                break;
        }
        if (partitionsAsked == 0)
            break;
        ReadsTotal.Inc();
        formedResponse->RequestsInfly = partitionsAsked;

        ReadsInfly++;

        i64 diff = formedResponse->Response.ByteSize();
        BytesInflight_ += diff;
        formedResponse->ByteSize = diff;
        if (BytesInflight) (*BytesInflight) += diff;
        Reads.pop_front();
    }
    return true;
}


void TReadSessionActor::Handle(TEvPQProxy::TEvPartitionReady::TPtr& ev, const TActorContext& ctx) {

    if (!ActualPartitionActor(ev->Sender))
        return;

    YDB_LOG_DEBUG_CTX(ctx, "Ready for read with readOffset endOffset WTime sizeLag",
        {"PQLOGPREFIX", PQ_LOG_PREFIX},
        {"topic", ev->Get()->Topic->GetPrintableString()},
        {"partition", ev->Get()->Partition},
        {"readOffset", ev->Get()->ReadOffset},
        {"endOffset", ev->Get()->EndOffset},
        {"WTime", ev->Get()->WTime},
        {"sizeLag", ev->Get()->SizeLag});

    const auto it = PartitionToReadResponse.find(ev->Sender); // check whether this partition is taking part in read response
    auto& container = it != PartitionToReadResponse.end() ? it->second->PartitionsBecameAvailable : AvailablePartitions;
    auto res = container.insert({ev->Get()->Topic, ev->Get()->Partition, ev->Get()->WTime, ev->Get()->SizeLag,
                                 ev->Get()->EndOffset - ev->Get()->ReadOffset, ev->Sender});
    Y_ABORT_UNLESS(res.second);
    const bool isAlive = ProcessReads(ctx); // returns false if actor died
    Y_UNUSED(isAlive);
}


void TReadSessionActor::HandlePoison(TEvPQProxy::TEvDieCommand::TPtr& ev, const TActorContext& ctx) {
    CloseSession(ev->Get()->Reason, ev->Get()->ErrorCode, ctx);
}


void TReadSessionActor::LogSession(const TActorContext& ctx) {
    YDB_LOG_INFO_CTX(ctx, "Read session",
        {"PQLOGPREFIX", PQ_LOG_PREFIX},
        {"userAgent", UserAgent},
        {"proto", "v0"},
        {"user", Token ? Token->GetUserSID() : "-"},
        {"database", Database},
        {"ipaddress", PeerName},
        {"consumerName", ClientPath},
        {"nodeId", ctx.SelfID.NodeId()},
        {"authority", Authority},
        {"topics", V1::FormatReadSessionTopics(Topics)},
        {"durationSec", (ctx.Now() - StartTime).Seconds()});

    LogSessionDeadline = ctx.Now() + TDuration::Hours(1) + TDuration::Seconds(rand() % 60);
}

void TReadSessionActor::HandleWakeup(const TActorContext& ctx) {
    ctx.Schedule(Min(CommitInterval, CHECK_ACL_DELAY), new TEvents::TEvWakeup());
    if (ctx.Now() >= LogSessionDeadline) {
        LogSession(ctx);
    }
    MakeCommit(ctx);
    if (!AuthInflight && (ForceACLCheck || (ctx.Now() - LastACLCheckTimestamp > TDuration::Seconds(AppData(ctx)->PQConfig.GetACLRetryTimeoutSec()) && RequestNotChecked))) {
        ForceACLCheck = false;
        RequestNotChecked = false;
        Y_ABORT_UNLESS(!AuthInitActor);
        YDB_LOG_DEBUG_CTX(ctx, "Checking auth because of timeout",
            {"PQLOGPREFIX", PQ_LOG_PREFIX});

        SendAuthRequest(ctx);
    }
}

bool TReadSessionActor::HasMessages(const TReadResponse::TBatchedData& data) {
    for (const auto& partData : data.GetPartitionData()) {
        for (const auto& batch : partData.GetBatch()) {
            if (batch.MessageDataSize() > 0) {
                return true;
            }
        }
    }
    return false;
}


void TReadSessionActor::Handle(TEvPQProxy::TEvReadingStarted::TPtr& ev, const TActorContext& ctx) {
    auto* msg = ev->Get();

    auto it = Topics.find(msg->Topic);
    if (it == Topics.end()) {
        return;
    }

    auto& topic = it->second;
    NTabletPipe::SendData(ctx, topic->PipeClient, new TEvPersQueue::TEvReadingPartitionStartedRequest(topic->PipeClient, InternalClientId, msg->PartitionId));
}

void TReadSessionActor::Handle(TEvPQProxy::TEvReadingFinished::TPtr& ev, const TActorContext& ctx) {
    auto* msg = ev->Get();

    auto it = Topics.find(msg->Topic);
    if (it == Topics.end()) {
        return;
    }

    auto& topic = it->second;
    NTabletPipe::SendData(ctx, topic->PipeClient, new TEvPersQueue::TEvReadingPartitionFinishedRequest(topic->PipeClient, InternalClientId, msg->PartitionId, false, msg->FirstMessage));
}


////////////////// PARTITION ACTOR

TPartitionActor::TPartitionActor(
        const TActorId& parentId, const TString& internalClientId, const ui64 cookie, const TString& session,
        const ui32 generation, const ui32 step, const NPersQueue::TTopicConverterPtr& topic, const TString& database, const ui32 partition,
        const ui64 tabletID, const TReadSessionActor::TTopicCounters& counters, const TString& clientDC, const TTopicHolder::TPtr& topicHolder
)
    : ParentId(parentId)
    , InternalClientId(internalClientId)
    , ClientDC(clientDC)
    , Cookie(cookie)
    , Session(session)
    , Generation(generation)
    , Step(step)
    , Topic(topic)
    , Database(database)
    , Partition(partition)
    , TabletID(tabletID)
    , ReadOffset(0)
    , ClientReadOffset(0)
    , ClientCommitOffset(0)
    , ClientVerifyReadOffset(false)
    , CommittedOffset(0)
    , WriteTimestampEstimateMs(0)
    , WTime(0)
    , InitDone(false)
    , StartReading(false)
    , AllPrepareInited(false)
    , FirstInit(true)
    , PipeClient()
    , PipeGeneration(0)
    , RequestInfly(false)
    , EndOffset(0)
    , SizeLag(0)
    , NeedRelease(false)
    , Released(false)
    , WaitDataCookie(0)
    , WaitForData(false)
    , LockCounted(false)
    , Counters(counters)
    , FirstRead(true)
    , ReadingFinishedSent(false)
    , TopicHolder(topicHolder)
{
}


TPartitionActor::~TPartitionActor() = default;


void TPartitionActor::Bootstrap(const TActorContext&) {
    Become(&TThis::StateFunc);
}


void TPartitionActor::CheckRelease(const TActorContext& ctx) {
    const bool hasUncommittedData = ReadOffset > ClientCommitOffset && ReadOffset > ClientReadOffset;
    if (NeedRelease) {
        YDB_LOG_DEBUG_CTX(ctx, "Checking release readOffset committedOffset ReadGuid CommitsInfly.size Released",
            {"PQLOGPREFIX", PQ_LOG_PREFIX},
            {"topic", Topic->GetPrintableString()},
            {"partition", Partition},
            {"readOffset", ReadOffset},
            {"committedOffset", CommittedOffset},
            {"readGuid", ReadGuid},
            {"commitsInfly", CommitsInfly.size()},
            {"released", Released});
    }

    if (NeedRelease && ReadGuid.empty() && CommitsInfly.empty() && !hasUncommittedData && !Released) {
        Released = true;
        ctx.Send(ParentId, new TEvPQProxy::TEvPartitionReleased(Topic, Partition));
        YDB_LOG_INFO_CTX(ctx, "Check release done - releasing; readOffset committedOffset ReadGuid CommitsInfly.size Released",
            {"PQLOGPREFIX", PQ_LOG_PREFIX},
            {"topic", Topic->GetPrintableString()},
            {"partition", Partition},
            {"readOffset", ReadOffset},
            {"committedOffset", CommittedOffset},
            {"readGuid", ReadGuid},
            {"commitsInfly", CommitsInfly.size()},
            {"released", Released});

    }
}

const std::set<NPQ::TPartitionGraph::Node*>& TPartitionActor::GetParents(std::shared_ptr<const NPQ::TPartitionGraph> partitionGraph) const {
    const auto* partition = partitionGraph->GetPartition(Partition);
    if (partition) {
        return partition->AllParents;
    }

    static std::set<NPQ::TPartitionGraph::Node*> empty;
    return empty;
}

void TPartitionActor::SendCommit(const ui64 readId, const ui64 offset, const TActorContext& ctx) {
    if (!AppData(ctx)->FeatureFlags.GetEnableClientModifications()) {
        ctx.Send(ParentId, new TEvPQProxy::TEvCloseSession(
            "Consumer offset commits are disabled", NPersQueue::NErrorCode::PRECONDITION_FAILED));
        return;
    }
    // extend the lifetime for PartitionGraph
    auto partitionGraph = TopicHolder->GetPartitionGraph();
    const auto& parents = GetParents(partitionGraph);
    if (!ClientHasAnyCommits && parents.size() != 0) {
        std::vector<NKikimr::NGRpcProxy::V1::TDistributedCommitHelper::TCommitInfo> commits;
        for (auto& parent: parents) {
            NKikimr::NGRpcProxy::V1::TDistributedCommitHelper::TCommitInfo commit {.PartitionId = parent->Id, .Offset = Max<i64>(), .KillReadSession = false, .OnlyCheckCommitedToFinish = true, .ReadSessionId = Session};
            commits.push_back(commit);
        }
        NKikimr::NGRpcProxy::V1::TDistributedCommitHelper::TCommitInfo commit {.PartitionId = Partition, .Offset = (i64)offset, .KillReadSession = false, .OnlyCheckCommitedToFinish = false, .ReadSessionId = Session};
        commits.push_back(commit);
        auto kqp = std::make_shared<NKikimr::NGRpcProxy::V1::TDistributedCommitHelper>(Database, InternalClientId, Topic->GetPrimaryPath(), commits, readId);
        Kqps.emplace(readId, kqp);

        kqp->SendCreateSessionRequest(ctx);
    } else {
        NKikimrClient::TPersQueueRequest request;
        request.MutablePartitionRequest()->SetTopic(Topic->GetClientsideName());
        request.MutablePartitionRequest()->SetPartition(Partition);
        request.MutablePartitionRequest()->SetCookie(readId);

        Y_ABORT_UNLESS(PipeClient);

        ActorIdToProto(PipeClient, request.MutablePartitionRequest()->MutablePipeClient());
        auto commit = request.MutablePartitionRequest()->MutableCmdSetClientOffset();
        commit->SetClientId(InternalClientId);
        commit->SetOffset(offset);
        Y_ABORT_UNLESS(!Session.empty());
        commit->SetSessionId(Session);

        YDB_LOG_DEBUG_CTX(ctx, "Committing to position prev end by cookie",
            {"PQLOGPREFIX", PQ_LOG_PREFIX},
            {"topic", Topic->GetPrintableString()},
            {"partition", Partition},
            {"offset", offset},
            {"committedOffset", CommittedOffset},
            {"endOffset", EndOffset},
            {"readId", readId});

        TAutoPtr<TEvPersQueue::TEvRequest> req(new TEvPersQueue::TEvRequest);
        req->Record.Swap(&request);

        NTabletPipe::SendData(ctx, PipeClient, req.Release());
    }
}

void TPartitionActor::CommitDone(ui64 cookie, const TActorContext& ctx) {
    if (CommitsInfly.empty()) {
        YDB_LOG_DEBUG_CTX(ctx, "Unwaited commit-response with cookie waiting for nothing",
            {"PQLOGPREFIX", PQ_LOG_PREFIX},
            {"topic", Topic->GetPrintableString()},
            {"partition", Partition},
            {"cookie", cookie});
        return;
    }
    ui64 readId = CommitsInfly.front().first;

    if (cookie != readId) {
        YDB_LOG_DEBUG_CTX(ctx, "Unwaited commit-response with cookie waiting",
            {"PQLOGPREFIX", PQ_LOG_PREFIX},
            {"topic", Topic->GetPrintableString()},
            {"partition", Partition},
            {"cookie", cookie},
            {"readId", readId});
        return;
    }

    Counters.Commits.Inc();
    ClientHasAnyCommits = true;

    CommittedOffset = CommitsInfly.front().second;
    CommitsInfly.pop_front();
    if (readId != Max<ui64>()) //this readId is reserved for upcommits on client skipping with ClientCommitOffset
        ctx.Send(ParentId, new TEvPQProxy::TEvCommitDone(readId, Topic, Partition));
    YDB_LOG_DEBUG_CTX(ctx, "Commit done to position endOffset with cookie",
        {"PQLOGPREFIX", PQ_LOG_PREFIX},
        {"topic", Topic->GetPrintableString()},
        {"partition", Partition},
        {"committedOffset", CommittedOffset},
        {"endOffset", EndOffset},
        {"readId", readId});

    while (!CommitsInfly.empty() && CommitsInfly.front().second == Max<ui64>()) { //this is cookies that have no effect on this partition
        readId = CommitsInfly.front().first;
        CommitsInfly.pop_front();
        ctx.Send(ParentId, new TEvPQProxy::TEvCommitDone(readId, Topic, Partition));
        YDB_LOG_DEBUG_CTX(ctx, "Partition commit done with no effect with cookie",
            {"PQLOGPREFIX", PQ_LOG_PREFIX},
            {"topic", Topic->GetPrintableString()},
            {"partition", Partition},
            {"readId", readId});
    }

    CheckRelease(ctx);
    PipeGeneration = 0; //reset tries counter - all ok
}

void TPartitionActor::SendPartitionReady(const TActorContext& ctx) {
    YDB_LOG_DEBUG_CTX(ctx, "Ready for read with readOffset endOffset",
        {"PQLOGPREFIX", PQ_LOG_PREFIX},
        {"topic", Topic->GetPrintableString()},
        {"partition", Partition},
        {"readOffset", ReadOffset},
        {"endOffset", EndOffset});
    if (FirstRead) {
        ctx.Send(ParentId, new TEvPQProxy::TEvReadingStarted(Topic->GetInternalName(), Partition));
        FirstRead = false;
    }
    ctx.Send(ParentId, new TEvPQProxy::TEvPartitionReady(Topic, Partition, WTime, SizeLag, ReadOffset, EndOffset));
}


void TPartitionActor::RestartPipe(const TActorContext& ctx, const TString& reason, const NPersQueue::NErrorCode::EErrorCode errorCode) {

    if (!PipeClient)
        return;

    Counters.Errors.Inc();

    NTabletPipe::CloseClient(ctx, PipeClient);
    PipeClient = TActorId{};
    if (errorCode != NPersQueue::NErrorCode::OVERLOAD)
        ++PipeGeneration;

    if (PipeGeneration == MAX_PIPE_RESTARTS) {
        ctx.Send(ParentId, new TEvPQProxy::TEvCloseSession("too much attempts to restart pipe", NPersQueue::NErrorCode::ERROR));
        return;
    }

    ctx.Schedule(TDuration::MilliSeconds(RESTART_PIPE_DELAY_MS), new TEvPQProxy::TEvRestartPipe());

    YDB_LOG_INFO_CTX(ctx, "Schedule pipe restart attempt",
        {"PQLOGPREFIX", PQ_LOG_PREFIX},
        {"topic", Topic->GetPrintableString()},
        {"partition", Partition},
        {"pipeGeneration", PipeGeneration},
        {"reason", reason});
}


void TPartitionActor::Handle(const TEvPQProxy::TEvRestartPipe::TPtr&, const TActorContext& ctx) {

    Y_ABORT_UNLESS(!PipeClient);

    NTabletPipe::TClientConfig clientConfig;
    clientConfig.RetryPolicy = {
        .RetryLimitCount = 6,
        .MinRetryTime = TDuration::MilliSeconds(10),
        .MaxRetryTime = TDuration::MilliSeconds(100),
        .BackoffMultiplier = 2,
        .DoFirstRetryInstantly = true
    };
    PipeClient = ctx.RegisterWithSameMailbox(NTabletPipe::CreateClient(ctx.SelfID, TabletID, clientConfig));
    Y_ABORT_UNLESS(TabletID);

    YDB_LOG_INFO_CTX(ctx, "Pipe restart attempt RequestInfly ReadOffset EndOffset InitDone WaitForData",
        {"PQLOGPREFIX", PQ_LOG_PREFIX},
        {"topic", Topic->GetPrintableString()},
        {"partition", Partition},
        {"pipeGeneration", PipeGeneration},
        {"requestInfly", RequestInfly},
        {"readOffset", ReadOffset},
        {"endOffset", EndOffset},
        {"initDone", InitDone},
        {"waitForData", WaitForData});

    if (RequestInfly) { //got read infly
        YDB_LOG_INFO_CTX(ctx, "Resend",
            {"PQLOGPREFIX", PQ_LOG_PREFIX},
            {"topic", Topic->GetPrintableString()},
            {"partition", Partition},
            {"currentRequest", CurrentRequest});

        TAutoPtr<TEvPersQueue::TEvRequest> event(new TEvPersQueue::TEvRequest);
        event->Record = CurrentRequest;

        ActorIdToProto(PipeClient, event->Record.MutablePartitionRequest()->MutablePipeClient());

        NTabletPipe::SendData(ctx, PipeClient, event.Release());
    }
    if (InitDone) {
        for (auto& c : CommitsInfly) { //resend all commits
            if (c.second != Max<ui64>())
                SendCommit(c.first, c.second, ctx);
        }
        if (WaitForData) { //resend wait-for-data requests
            WaitDataInfly.clear();
            WaitDataInPartition(ctx);
        }
    }
}

void TPartitionActor::Handle(TEvPersQueue::TEvResponse::TPtr& ev, const TActorContext& ctx) {

    if (ev->Get()->Record.HasErrorCode() && ev->Get()->Record.GetErrorCode() != NPersQueue::NErrorCode::OK) {
        const auto errorCode = ev->Get()->Record.GetErrorCode();
        if (errorCode == NPersQueue::NErrorCode::WRONG_COOKIE
            || errorCode == NPersQueue::NErrorCode::BAD_REQUEST
            || ev->Get()->Record.GetPartitionResponse().GetCloseSession()) {
            Counters.Errors.Inc();
            ctx.Send(ParentId, new TEvPQProxy::TEvCloseSession("status is not ok: " + ev->Get()->Record.GetErrorReason(), ev->Get()->Record.GetErrorCode()));
        } else {
            RestartPipe(ctx, TStringBuilder() << "status is not ok. Code: " << EErrorCode_Name(errorCode) << ". Reason: " << ev->Get()->Record.GetErrorReason(), errorCode);
        }
        return;
    }

    if (ev->Get()->Record.GetStatus() != NMsgBusProxy::MSTATUS_OK) { //this is incorrect answer, die
        Y_ABORT_UNLESS(!ev->Get()->Record.HasErrorCode());
        Counters.Errors.Inc();
        ctx.Send(ParentId, new TEvPQProxy::TEvCloseSession("status is not ok: " + ev->Get()->Record.GetErrorReason(), NPersQueue::NErrorCode::ERROR));
        return;
    }
    if (!ev->Get()->Record.HasPartitionResponse()) { //this is incorrect answer, die
        Counters.Errors.Inc();
        ctx.Send(ParentId, new TEvPQProxy::TEvCloseSession("empty partition in response", NPersQueue::NErrorCode::ERROR));
        return;
    }

    const auto& result = ev->Get()->Record.GetPartitionResponse();

    if (!result.HasCookie()) { //this is incorrect answer, die
        Counters.Errors.Inc();
        ctx.Send(ParentId, new TEvPQProxy::TEvCloseSession("no cookie in response", NPersQueue::NErrorCode::ERROR));
        return;
    }

    YDB_LOG_DEBUG_CTX(ctx, "InitDone event",
        {"PQLOGPREFIX", PQ_LOG_PREFIX},
        {"topic", Topic->GetPrintableString()},
        {"partition", Partition},
        {"initDone", InitDone},
        {"partitionResponseToLog", PartitionResponseToLog(result)});


    if (!InitDone) {
        if (result.GetCookie() != INIT_COOKIE) {
            YDB_LOG_DEBUG_CTX(ctx, "Unwaited response in init with cookie",
                {"PQLOGPREFIX", PQ_LOG_PREFIX},
                {"topic", Topic->GetPrintableString()},
                {"partition", Partition},
                {"cookie", result.GetCookie()});
            return;
        }
        Y_ABORT_UNLESS(RequestInfly);
        CurrentRequest.Clear();
        RequestInfly = false;

        Y_ABORT_UNLESS(result.HasCmdGetClientOffsetResult());
        const auto& resp = result.GetCmdGetClientOffsetResult();
        Y_ABORT_UNLESS(resp.HasEndOffset());
        EndOffset = resp.GetEndOffset();
        SizeLag = resp.GetSizeLag();

        ClientCommitOffset = ReadOffset = CommittedOffset = resp.HasOffset() ? resp.GetOffset() : 0;
        Y_ABORT_UNLESS(EndOffset >= CommittedOffset);

        if (resp.HasWriteTimestampMS())
            WTime = resp.GetWriteTimestampMS();
        WriteTimestampEstimateMs = resp.GetWriteTimestampEstimateMS();
        ClientHasAnyCommits = resp.GetClientHasAnyCommits();
        InitDone = true;
        PipeGeneration = 0; //reset tries counter - all ok
        YDB_LOG_INFO_CTX(ctx, "INIT DONE EndOffset readOffset committedOffset",
            {"PQLOGPREFIX", PQ_LOG_PREFIX},
            {"topic", Topic->GetPrintableString()},
            {"partition", Partition},
            {"endOffset", EndOffset},
            {"readOffset", ReadOffset},
            {"committedOffset", CommittedOffset});


        if (!StartReading) {
            ctx.Send(ParentId, new TEvPQProxy::TEvPartitionStatus(Topic, Partition, CommittedOffset, EndOffset, WriteTimestampEstimateMs, true));
        } else {
            InitStartReading(ctx);
        }
        return;
    }

    if (!result.HasCmdReadResult()) { // this is commit response
        CommitDone(result.GetCookie(), ctx);
        return;
    }

    //This is read

    Y_ABORT_UNLESS(result.HasCmdReadResult());
    const auto& res = result.GetCmdReadResult();

    if (result.GetCookie() != (ui64)ReadOffset) {
        YDB_LOG_DEBUG_CTX(ctx, "Partition unwaited read-response with cookie waiting for current read guid is",
            {"PQLOGPREFIX", PQ_LOG_PREFIX},
            {"topic", Topic->GetPrintableString()},
            {"partition", Partition},
            {"cookie", result.GetCookie()},
            {"readOffset", ReadOffset},
            {"readGuid", ReadGuid});
        return;
    }

    Y_ABORT_UNLESS(res.HasMaxOffset());
    EndOffset = res.GetMaxOffset();
    SizeLag = res.GetSizeLag();

    const ui64 realReadOffset = res.HasRealReadOffset() ? res.GetRealReadOffset() : 0;

    TReadResponse response;

    auto* data = response.MutableBatchedData();
    auto* partitionData = data->AddPartitionData();
    partitionData->SetTopic(Topic->GetClientsideName());
    partitionData->SetPartition(Partition);

    bool hasOffset = false;

    TReadResponse::TBatchedData::TBatch* currentBatch = nullptr;
    for (ui32 i = 0; i < res.ResultSize(); ++i) {
        const auto& r = res.GetResult(i);

        WTime = r.GetWriteTimestampMS();
        WriteTimestampEstimateMs = Max(WriteTimestampEstimateMs, WTime);
        Y_ABORT_UNLESS(r.GetOffset() >= ReadOffset);
        ReadOffset = r.GetOffset() + 1;
        hasOffset = true;

        auto proto(GetDeserializedData(r.GetData()));
        if (proto.GetChunkType() != NKikimrPQClient::TDataChunk::REGULAR) {
            continue; //TODO - no such chunks must be on prod
        }

        if (!proto.has_codec()) {
            proto.set_codec(NPersQueueCommon::RAW);
        }
        if (IsKafkaBatchDataChunk(proto)) {
            NKafka::SetKafkaBatchBaseOffset(*proto.MutableData(), r.GetOffset());
        }

        TString sourceId = "";
        if (!r.GetSourceId().empty()) {
            if (!NPQ::NSourceIdEncoding::IsValidEncoded(r.GetSourceId())) {
                YDB_LOG_ERROR_CTX(ctx, "Read bad sourceId from topic offset seqNo sourceId ReadGuid",
                    {"PQLOGPREFIX", PQ_LOG_PREFIX},
                    {"topic", Topic->GetPrintableString()},
                    {"partition", Partition},
                    {"offset", r.GetOffset()},
                    {"seqNo", r.GetSeqNo()},
                    {"sourceId", r.GetSourceId()},
                    {"readGuid", ReadGuid});
            }
            sourceId = NPQ::NSourceIdEncoding::Decode(r.GetSourceId());
        }

        if (!currentBatch || currentBatch->GetWriteTimeMs() != r.GetWriteTimestampMS() || currentBatch->GetSourceId() != sourceId) {
            // If write time and source id are the same, the rest fields will be the same too.
            currentBatch = partitionData->AddBatch();
            currentBatch->SetWriteTimeMs(r.GetWriteTimestampMS());
            currentBatch->SetSourceId(sourceId);

            if (proto.HasMeta()) {
                const auto& header = proto.GetMeta();
                if (header.HasServer()) {
                    auto* item = currentBatch->MutableExtraFields()->AddItems();
                    item->SetKey("server");
                    item->SetValue(header.GetServer());
                }
                if (header.HasFile()) {
                    auto* item = currentBatch->MutableExtraFields()->AddItems();
                    item->SetKey("file");
                    item->SetValue(header.GetFile());
                }
                if (header.HasIdent()) {
                    auto* item = currentBatch->MutableExtraFields()->AddItems();
                    item->SetKey("ident");
                    item->SetValue(header.GetIdent());
                }
                if (header.HasLogType()) {
                    auto* item = currentBatch->MutableExtraFields()->AddItems();
                    item->SetKey("logtype");
                    item->SetValue(header.GetLogType());
                }
            }

            if (proto.HasExtraFields()) {
                const auto& map = proto.GetExtraFields();
                for (const auto& kv : map.GetItems()) {
                    auto* item = currentBatch->MutableExtraFields()->AddItems();
                    item->SetKey(kv.GetKey());
                    item->SetValue(kv.GetValue());
                }
            }

            if (proto.HasIp() && IsUtf(proto.GetIp())) {
                currentBatch->SetIp(proto.GetIp());
            }
        }

        auto* message = currentBatch->AddMessageData();
        message->SetSeqNo(r.GetSeqNo());
        message->SetCreateTimeMs(r.GetCreateTimestampMS());
        message->SetOffset(r.GetOffset());
        message->SetUncompressedSize(r.GetUncompressedSize());
        if (proto.HasCodec()) {
            const auto codec = proto.GetCodec();
            if (codec < Min<int>() || codec > Max<int>() || !NPersQueueCommon::ECodec_IsValid(codec)) {
                YDB_LOG_ERROR_CTX(ctx, "Data chunk codec is not a valid NPersQueueCommon::ECodec; compression codec info may be lost",
                    {"PQLOGPREFIX", PQ_LOG_PREFIX},
                    {"topic", Topic->GetInternalName()},
                    {"partition", Partition},
                    {"offset", r.GetOffset()},
                    {"seqNo", r.GetSeqNo()},
                    {"sourceId", r.GetSourceId()},
                    {"codec", codec});
            }
            message->SetCodec((NPersQueueCommon::ECodec)proto.GetCodec());
        }
        message->SetData(proto.GetData());
    }

    if (!hasOffset) { //no data could be read from paritition at offset ReadOffset - no data in partition at all???
        ReadOffset = Min(Max(ReadOffset + 1, realReadOffset + 1), EndOffset);
    }

    CurrentRequest.Clear();
    RequestInfly = false;

    Y_ABORT_UNLESS(!WaitForData);

    if (EndOffset > ReadOffset) {
        SendPartitionReady(ctx);
    } else {
        WaitForData = true;
        if (PipeClient) //pipe will be recreated soon
            WaitDataInPartition(ctx);
    }

    YDB_LOG_DEBUG_CTX(ctx, "After read state EndOffset ReadOffset ReadGuid",
        {"PQLOGPREFIX", PQ_LOG_PREFIX},
        {"topic", Topic->GetPrintableString()},
        {"partition", Partition},
        {"endOffset", EndOffset},
        {"readOffset", ReadOffset},
        {"readGuid", ReadGuid});

    ReadGuid = TString();

    auto readResponse = MakeHolder<TEvPQProxy::TEvReadResponse>(
        std::move(response),
        ReadOffset,
        res.GetBlobsFromDisk() > 0,
        TDuration::MilliSeconds(res.GetWaitQuotaTimeMs())
    );
    ctx.Send(ParentId, readResponse.Release());
    CheckRelease(ctx);

    PipeGeneration = 0; //reset tries counter - all ok
}

void TPartitionActor::Handle(TEvTabletPipe::TEvClientConnected::TPtr& ev, const TActorContext& ctx) {
    TEvTabletPipe::TEvClientConnected *msg = ev->Get();

    YDB_LOG_INFO_CTX(ctx, "Pipe restart attempt pipe creation",
        {"PQLOGPREFIX", PQ_LOG_PREFIX},
        {"topic", Topic->GetPrintableString()},
        {"partition", Partition},
        {"pipeGeneration", PipeGeneration},
        {"result", msg->Status});

    if (msg->Status != NKikimrProto::OK) {
        RestartPipe(ctx, TStringBuilder() << "pipe to tablet is dead " << msg->TabletId, NPersQueue::NErrorCode::ERROR);
        return;
    }
}

void TPartitionActor::Handle(TEvTabletPipe::TEvClientDestroyed::TPtr& ev, const TActorContext& ctx) {
    RestartPipe(ctx, TStringBuilder() << "pipe to tablet is dead " << ev->Get()->TabletId, NPersQueue::NErrorCode::ERROR);
}


void TPartitionActor::Handle(TEvPQProxy::TEvReleasePartition::TPtr&, const TActorContext& ctx) {
    YDB_LOG_INFO_CTX(ctx, "(partition)releasing",
        {"PQLOGPREFIX", PQ_LOG_PREFIX},
        {"topic", Topic->GetPrintableString()},
        {"partition", Partition},
        {"readOffset", ReadOffset},
        {"clientCommitOffset", ClientCommitOffset},
        {"committedOffset", CommittedOffset});
    NeedRelease = true;
    CheckRelease(ctx);
}


void TPartitionActor::Handle(TEvPQProxy::TEvGetStatus::TPtr&, const TActorContext& ctx) {
    ctx.Send(ParentId, new TEvPQProxy::TEvPartitionStatus(Topic, Partition, CommittedOffset, EndOffset, WriteTimestampEstimateMs, false));
}


void TPartitionActor::Handle(TEvPQProxy::TEvLockPartition::TPtr& ev, const TActorContext& ctx) {
    ClientReadOffset = ev->Get()->ReadOffset;
    ClientCommitOffset = ev->Get()->CommitOffset;
    ClientVerifyReadOffset = ev->Get()->VerifyReadOffset;

    if (StartReading) {
        Y_ABORT_UNLESS(ev->Get()->StartReading); //otherwise it is signal from actor, this could not be done
        ctx.Send(ParentId, new TEvPQProxy::TEvCloseSession("double partition locking", NPersQueue::NErrorCode::BAD_REQUEST));
        return;
    }

    StartReading = ev->Get()->StartReading;
    InitLockPartition(ctx);
}

void TPartitionActor::Handle(NKqp::TEvKqp::TEvCreateSessionResponse::TPtr& ev, const NActors::TActorContext& ctx) {
    auto kqpIt = Kqps.find(ev->Cookie);
    if (kqpIt == Kqps.end()) {
        ctx.Send(ParentId, new TEvPQProxy::TEvCloseSession("unexpected cookie at KQP create session response", NPersQueue::NErrorCode::ERROR));
        return;
    }

    if (!kqpIt->second->Handle(ev, ctx)) {
        const auto& record = ev->Get()->Record;
        ctx.Send(ParentId, new TEvPQProxy::TEvCloseSession("status is not ok: " + record.GetError(), NPersQueue::NErrorCode::ERROR));
    }
}

void TPartitionActor::Handle(NKqp::TEvKqp::TEvQueryResponse::TPtr& ev, const TActorContext& ctx) {
    auto& record = ev->Get()->Record;

    auto kqpIt = Kqps.find(ev->Cookie);
    if (kqpIt == Kqps.end()) {
        ctx.Send(ParentId, new TEvPQProxy::TEvCloseSession("unexpected cookie at KQP query response", NPersQueue::NErrorCode::ERROR));
        return;
    }

    if (record.GetYdbStatus() != Ydb::StatusIds::SUCCESS) {

        auto kqpQueryError = TStringBuilder() << "Kqp error. Status# " << record.GetYdbStatus() << ", ";

        NYql::TIssues issues;
        NYql::IssuesFromMessage(record.GetResponse().GetQueryIssues(), issues);
        kqpQueryError << issues.ToString();

        ctx.Send(ParentId, new TEvPQProxy::TEvCloseSession(kqpQueryError, NPersQueue::NErrorCode::ERROR));
        return;
    }

    auto step = kqpIt->second->Handle(ev, ctx);
    if (step == NKikimr::NGRpcProxy::V1::TDistributedCommitHelper::ECurrentStep::DONE) {
        CommitDone(ev->Cookie, ctx);
    }
}

void TPartitionActor::InitStartReading(const TActorContext& ctx) {

    Y_ABORT_UNLESS(AllPrepareInited);
    Y_ABORT_UNLESS(!WaitForData);
    YDB_LOG_INFO_CTX(ctx, "Start reading EndOffset readOffset committedOffset clientCommittedOffset clientReadOffset",
        {"PQLOGPREFIX", PQ_LOG_PREFIX},
        {"topic", Topic->GetPrintableString()},
        {"partition", Partition},
        {"endOffset", EndOffset},
        {"readOffset", ReadOffset},
        {"committedOffset", CommittedOffset},
        {"clientCommitOffset", ClientCommitOffset},
        {"clientReadOffset", ClientReadOffset});

    Counters.PartitionsToBeLocked.Dec();
    LockCounted = false;

    ReadOffset = Max<ui64>(CommittedOffset, ClientReadOffset);

    if (ClientVerifyReadOffset) {
        if (ClientReadOffset < CommittedOffset) {
            ctx.Send(ParentId, new TEvPQProxy::TEvCloseSession(TStringBuilder()
                    << "trying to read from position that is less than committed: read " << ClientReadOffset << " committed " << CommittedOffset,
                    NPersQueue::NErrorCode::BAD_REQUEST));
            return;
        }
    }

    if (ClientCommitOffset > CommittedOffset) {
        if (ClientCommitOffset > ReadOffset) {
            ctx.Send(ParentId, new TEvPQProxy::TEvCloseSession(TStringBuilder()
                        << "trying to read from position that is less than provided to commit: read " << ReadOffset << " commit " << ClientCommitOffset,
                        NPersQueue::NErrorCode::BAD_REQUEST));
            return;
        }
        if (ClientCommitOffset > EndOffset) {
            ctx.Send(ParentId, new TEvPQProxy::TEvCloseSession(TStringBuilder()
                        << "trying to commit to future: commit " << ClientCommitOffset << " endOffset " << EndOffset,
                        NPersQueue::NErrorCode::BAD_REQUEST));
            return;
        }
        Y_ABORT_UNLESS(CommitsInfly.empty());
        CommitsInfly.push_back(std::pair<ui64, ui64>(Max<ui64>(), ClientCommitOffset));
        if (PipeClient) //pipe will be recreated soon
            SendCommit(CommitsInfly.back().first, CommitsInfly.back().second, ctx);
    } else {
        ClientCommitOffset = CommittedOffset;
    }

    if (EndOffset > ReadOffset) {
        SendPartitionReady(ctx);
    } else {
        WaitForData = true;
        if (PipeClient) //pipe will be recreated soon
            WaitDataInPartition(ctx);
    }
}

void TPartitionActor::InitLockPartition(const TActorContext& ctx) {
    if (PipeClient && AllPrepareInited) {
        ctx.Send(ParentId, new TEvPQProxy::TEvCloseSession("double partition locking", NPersQueue::NErrorCode::BAD_REQUEST));
        return;
    }
    if (!LockCounted) {
        Counters.PartitionsToBeLocked.Inc();
        LockCounted = true;
    }
    if (StartReading)
        AllPrepareInited = true;

    if (FirstInit) {
        Y_ABORT_UNLESS(!PipeClient);
        FirstInit = false;
        NTabletPipe::TClientConfig clientConfig;
        clientConfig.RetryPolicy = {
            .RetryLimitCount = 6,
            .MinRetryTime = TDuration::MilliSeconds(10),
            .MaxRetryTime = TDuration::MilliSeconds(100),
            .BackoffMultiplier = 2,
            .DoFirstRetryInstantly = true
        };
        PipeClient = ctx.RegisterWithSameMailbox(NTabletPipe::CreateClient(ctx.SelfID, TabletID, clientConfig));

        NKikimrClient::TPersQueueRequest request;

        request.MutablePartitionRequest()->SetTopic(Topic->GetClientsideName());
        request.MutablePartitionRequest()->SetPartition(Partition);
        request.MutablePartitionRequest()->SetCookie(INIT_COOKIE);

        ActorIdToProto(PipeClient, request.MutablePartitionRequest()->MutablePipeClient());

        auto cmd = request.MutablePartitionRequest()->MutableCmdCreateSession();
        cmd->SetClientId(InternalClientId);
        cmd->SetSessionId(Session);
        cmd->SetGeneration(Generation);
        cmd->SetStep(Step);

        YDB_LOG_INFO_CTX(ctx, "INITING",
            {"PQLOGPREFIX", PQ_LOG_PREFIX},
            {"topic", Topic->GetPrintableString()},
            {"partition", Partition});

        TAutoPtr<TEvPersQueue::TEvRequest> req(new TEvPersQueue::TEvRequest);
        Y_ABORT_UNLESS(!RequestInfly);
        CurrentRequest = request;
        RequestInfly = true;
        req->Record.Swap(&request);

        NTabletPipe::SendData(ctx, PipeClient, req.Release());
    } else {
        Y_ABORT_UNLESS(StartReading); //otherwise it is double locking from actor, not client - client makes lock always with StartReading == true
        Y_ABORT_UNLESS(InitDone);
        InitStartReading(ctx);
    }
}


void TPartitionActor::WaitDataInPartition(const TActorContext& ctx) {
    if (WaitDataInfly.size() > 1) { //already got 2 requests inflight
        return;
    }

    Y_ABORT_UNLESS(InitDone);
    Y_ABORT_UNLESS(PipeClient);

    if (!WaitForData) {
        return;
    }

    Y_ABORT_UNLESS(ReadOffset >= EndOffset);

    TAutoPtr<TEvPersQueue::TEvHasDataInfo> event(new TEvPersQueue::TEvHasDataInfo());
    event->Record.SetPartition(Partition);
    event->Record.SetOffset(ReadOffset);
    event->Record.SetCookie(++WaitDataCookie);
    ui64 deadline = (ctx.Now() + WAIT_DATA - WAIT_DELTA).MilliSeconds();
    event->Record.SetDeadline(deadline);
    event->Record.SetClientId(InternalClientId);

    YDB_LOG_DEBUG_CTX(ctx, "Wait data in partition inited",
        {"PQLOGPREFIX", PQ_LOG_PREFIX},
        {"topic", Topic->GetPrintableString()},
        {"partition", Partition},
        {"waitDataCookie", WaitDataCookie});

    NTabletPipe::SendData(ctx, PipeClient, event.Release());

    ctx.Schedule(PREWAIT_DATA, new TEvents::TEvWakeup());
    ctx.Schedule(WAIT_DATA, new TEvPQProxy::TEvDeadlineExceeded(WaitDataCookie));

    WaitDataInfly.insert(WaitDataCookie);
}

void TPartitionActor::Handle(TEvPersQueue::TEvHasDataInfoResponse::TPtr& ev, const TActorContext& ctx) {
    const auto& record = ev->Get()->Record;

    WriteTimestampEstimateMs = Max(WriteTimestampEstimateMs, record.GetWriteTimestampEstimateMS());

    auto it = WaitDataInfly.find(ev->Get()->Record.GetCookie());
    if (it == WaitDataInfly.end()) {
        YDB_LOG_DEBUG_CTX(ctx, "Unwaited response for WaitData",
            {"PQLOGPREFIX", PQ_LOG_PREFIX},
            {"topic", Topic->GetPrintableString()},
            {"partition", Partition},
            {"record", ev->Get()->Record});
        return;
    }
    WaitDataInfly.erase(it);
    if (!WaitForData) {
        return;
    }

    Counters.WaitsForData.Inc();

    Y_ABORT_UNLESS(record.HasEndOffset());
    Y_ABORT_UNLESS(EndOffset <= record.GetEndOffset()); //end offset could not be changed if no data arrived, but signal will be sended anyway after timeout
    Y_ABORT_UNLESS(ReadOffset >= EndOffset); //otherwise no WaitData were needed

    YDB_LOG_DEBUG_CTX(ctx, "Wait for data done: readOffset EndOffset newEndOffset commitOffset clientCommitOffset cookie",
        {"PQLOGPREFIX", PQ_LOG_PREFIX},
        {"topic", Topic->GetPrintableString()},
        {"partition", Partition},
        {"readOffset", ReadOffset},
        {"endOffset", EndOffset},
        {"recordEndOffset", record.GetEndOffset()},
        {"committedOffset", CommittedOffset},
        {"clientCommitOffset", ClientCommitOffset},
        {"cookie", ev->Get()->Record.GetCookie()});

    EndOffset = record.GetEndOffset();
    SizeLag = record.GetSizeLag();

    if (!record.GetReadingFinished()) {
        if (ReadOffset < EndOffset) {
            WaitForData = false;
            WaitDataInfly.clear();
            SendPartitionReady(ctx);
        } else if (PipeClient) {
            WaitDataInPartition(ctx);
        }
    }

    if (!ReadingFinishedSent) {
        if (record.GetReadingFinished()) {
            ReadingFinishedSent = true;

            // TODO Tx
            ctx.Send(ParentId, new TEvPQProxy::TEvReadingFinished(Topic->GetInternalName(), Partition, FirstRead));
        } else if (FirstRead) {
            ctx.Send(ParentId, new TEvPQProxy::TEvReadingStarted(Topic->GetInternalName(), Partition));
        }
        FirstRead = false;
    }

    CheckRelease(ctx); //just for logging purpose
}


void TPartitionActor::Handle(TEvPQProxy::TEvRead::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_DEBUG_CTX(ctx, "READ FROM event readOffset EndOffset ClientCommitOffset committedOffset Guid",
        {"PQLOGPREFIX", PQ_LOG_PREFIX},
        {"topic", Topic->GetPrintableString()},
        {"partition", Partition},
        {"request", ev->Get()->Request},
        {"readOffset", ReadOffset},
        {"endOffset", EndOffset},
        {"clientCommitOffset", ClientCommitOffset},
        {"committedOffset", CommittedOffset},
        {"guid", ev->Get()->Guid});

    Y_ABORT_UNLESS(!NeedRelease);
    Y_ABORT_UNLESS(!Released);

    Y_ABORT_UNLESS(ReadGuid.empty());
    Y_ABORT_UNLESS(!RequestInfly);

    ReadGuid = ev->Get()->Guid;

    const auto& req = ev->Get()->Request.GetRead();

    NKikimrClient::TPersQueueRequest request;

    request.MutablePartitionRequest()->SetTopic(Topic->GetClientsideName());

    request.MutablePartitionRequest()->SetPartition(Partition);
    request.MutablePartitionRequest()->SetCookie((ui64)ReadOffset);

    ActorIdToProto(PipeClient, request.MutablePartitionRequest()->MutablePipeClient());
    auto read = request.MutablePartitionRequest()->MutableCmdRead();
    read->SetClientId(InternalClientId);
    read->SetClientDC(ClientDC);
    if (req.GetMaxCount()) {
        read->SetCount(req.GetMaxCount());
    }
    if (req.GetMaxSize()) {
        read->SetBytes(req.GetMaxSize());
    }
    read->SetReadToBlobEnd(true);
    if (req.GetMaxTimeLagMs()) {
        read->SetMaxTimeLagMs(req.GetMaxTimeLagMs());
    }
    if (req.GetReadTimestampMs()) {
        read->SetReadTimestampMs(req.GetReadTimestampMs());
    }

    read->SetOffset(ReadOffset);
    read->SetTimeoutMs(READ_TIMEOUT_DURATION.MilliSeconds());
    RequestInfly = true;
    CurrentRequest = request;

    if (!PipeClient) //Pipe will be recreated soon
        return;

    TAutoPtr<TEvPersQueue::TEvRequest> event(new TEvPersQueue::TEvRequest);
    event->Record.Swap(&request);

    NTabletPipe::SendData(ctx, PipeClient, event.Release());
}


void TPartitionActor::Handle(TEvPQProxy::TEvCommit::TPtr& ev, const TActorContext& ctx) {
    const ui64 readId = ev->Get()->ReadId;
    const ui64 offset = ev->Get()->Offset;
    Y_ABORT_UNLESS(offset != Max<ui64>()); // has concreete offset
    if (offset < ClientCommitOffset) {
        YDB_LOG_ERROR_CTX(ctx, "Commit done to too small position committedOffset cookie",
            {"PQLOGPREFIX", PQ_LOG_PREFIX},
            {"topic", Topic->GetPrintableString()},
            {"partition", Partition},
            {"offset", offset},
            {"clientCommitOffset", ClientCommitOffset},
            {"readId", readId});
    }
    Y_ABORT_UNLESS(offset >= ClientCommitOffset);

    const bool hasProgress = offset > ClientCommitOffset;

    if (!hasProgress) {//nothing to commit for this partition
        if (CommitsInfly.empty()) {
            YDB_LOG_DEBUG_CTX(ctx, "Commit done with no effect with cookie",
                {"PQLOGPREFIX", PQ_LOG_PREFIX},
                {"topic", Topic->GetPrintableString()},
                {"partition", Partition},
                {"readId", readId});
            ctx.Send(ParentId, new TEvPQProxy::TEvCommitDone(readId, Topic, Partition));
            CheckRelease(ctx);
        } else {
            CommitsInfly.push_back(std::pair<ui64, ui64>(readId, Max<ui64>()));
        }
        return;
    }

    ClientCommitOffset = offset;
    CommitsInfly.push_back(std::pair<ui64, ui64>(readId, offset));

    if (PipeClient) //if not then pipe will be recreated soon and SendCommit will be done
        SendCommit(readId, offset, ctx);
}


void TPartitionActor::Die(const TActorContext& ctx) {
    if (PipeClient)
        NTabletPipe::CloseClient(ctx, PipeClient);
    TActorBootstrapped<TPartitionActor>::Die(ctx);
}

void TPartitionActor::HandlePoison(TEvents::TEvPoisonPill::TPtr&, const TActorContext& ctx) {
    if (LockCounted)
        Counters.PartitionsToBeLocked.Dec();
    Die(ctx);
}

void TPartitionActor::Handle(TEvPQProxy::TEvDeadlineExceeded::TPtr& ev, const TActorContext& ctx) {
    WaitDataInfly.erase(ev->Get()->Cookie);
    if (ReadOffset >= EndOffset && WaitDataInfly.size() <= 1 && PipeClient) {
        Y_ABORT_UNLESS(WaitForData);
        WaitDataInPartition(ctx);
    }

}

void TPartitionActor::HandleWakeup(const TActorContext& ctx) {
    if (ReadOffset >= EndOffset && WaitDataInfly.size() <= 1 && PipeClient) {
        Y_ABORT_UNLESS(WaitForData);
        WaitDataInPartition(ctx);
    }
}
}
}
