#include "mirrorer.h"

#include <ydb/core/persqueue/common/percentiles.h>
#include <ydb/core/persqueue/common/proxy/actor_persqueue_client_iface.h>
#include <ydb/core/persqueue/common/proxy/mirror_credentials.h>
#include <ydb/core/persqueue/public/write_meta/write_meta.h>
#include <ydb/core/persqueue/writer/source_id_encoding.h>
#include <ydb/core/protos/grpc_pq_old.pb.h>
#include <ydb/library/actors/struct_log/text_writer.h>
#include <ydb/library/persqueue/topic_parser/counters.h>
#include <ydb/public/lib/base/msgbus.h>
#include <ydb/public/sdk/cpp/src/client/topic/common/replication.h>
#include <ydb/public/sdk/cpp/src/library/kafka/kafka_records.h>

#include <algorithm>

#define YDB_LOG_THIS_FILE_COMPONENT Service

#define PQ_ENSURE(condition, ...) YDB_LOG_ENSURE(condition, \
    {"tabletId", TabletId},                                 \
    {"partitionId", Partition},                             \
    __VA_ARGS__)

using namespace NPersQueue;

namespace NKikimr {
namespace NPQ {

using TPersQueueReadEvent = NYdb::NTopic::TReadSessionEvent;

constexpr NKikimrServices::TActivity::EType TMirrorer::ActorActivityType() {
    return NKikimrServices::TActivity::PERSQUEUE_MIRRORER;
}

static constexpr TDuration DEFAULT_REWIND_COMMIT_OFFSET_DELAY = TDuration::Minutes(15);
static constexpr TDuration REWIND_COMMIT_INTERVAL = TDuration::Minutes(4);

namespace {

TString StructuredLogPrefixText(const TStructuredMessage& prefix) {
    TStringBuilder out;
    NActors::NStructuredLog::TTextWriter writer;
    writer.Write(out, prefix);
    return out;
}

TString FormatOffsetsByConsumers(const y_absl::flat_hash_map<TString, ui64>& offsetsByConsumers) {
    TStringBuilder out;
    bool firstConsumer = true;
    for (const auto& [consumer, offset] : offsetsByConsumers) {
        if (!firstConsumer) {
            out << ", ";
        }
        firstConsumer = false;
        out << consumer << ": " << offset;
    }
    return out;
}

struct TBatchInfo {
    ui32 LogicalMessageCount = 1;
    std::optional<ui64> MaxSeqNo;
};

TBatchInfo GetBatchInfo(const TPersQueueReadEvent::TDataReceivedEvent::TCompressedMessage& message) {
    if (message.GetCodec() != NYdb::NTopic::ECodec::KAFKA_BATCH) {
        return {};
    }

    auto header = NKafka::ReadKafkaBatchHeader(message.GetData());
    if (!header || header->RecordsCount <= 1) {
        return {};
    }

    const ui32 logicalMessageCount = static_cast<ui32>(header->RecordsCount);
    const auto [error, maxSeqNo] = NKafka::GetBatchMaxSeqNo(*header, message.GetSeqNo());
    if (error != NKafka::EKafkaErrors::NONE_ERROR) {
        return {};
    }
    return {
        .LogicalMessageCount = logicalMessageCount,
        .MaxSeqNo = maxSeqNo,
    };
}

ui64 GetLogicalMessageCount(const TPersQueueReadEvent::TDataReceivedEvent::TCompressedMessage& message) {
    return GetBatchInfo(message).LogicalMessageCount;
}

} // namespace

TMirrorer::TMirrorer(
    ui64 tabletId,
    TActorId tabletActor,
    TActorId partitionActor,
    const NPersQueue::TTopicConverterPtr& topicConverter,
    ui32 partition,
    bool localDC,
    ui64 endOffset,
    const NKikimrPQ::TMirrorPartitionConfig& config,
    const TTabletCountersBase& counters
)
    : TBaseTabletActor(tabletId, tabletActor, NKikimrServices::PQ_MIRRORER)
    , PartitionActor(partitionActor)
    , TopicConverter(topicConverter)
    , Partition(partition)
    , IsLocalDC(localDC)
    , EndOffset(endOffset)
    , ConfirmedEndOffset(endOffset)
    , OffsetToRead(endOffset)
    , Config(config)
{
    Counters.Populate(counters);
    Counters.ResetCounters();
}

void TMirrorer::Bootstrap(const TActorContext& ctx) {
    Become(&TThis::StateInitConsumer);

    StartInit(ctx);
    ctx.Schedule(UPDATE_COUNTERS_INTERVAL, NActors::NewEvent<TEvPQ::TEvUpdateCounters>());

    if (AppData(ctx)->Counters) {
        auto counters = AppData(ctx)->Counters;
        TString suffix = IsLocalDC ? "Remote" : "Internal";
        MirrorerErrors = NKikimr::NPQ::TMultiCounter(
            GetServiceCounters(counters, "pqproxy|writeSession"),
            GetLabels(TopicConverter), {}, {"MirrorerErrors" + suffix}, true
        );
        MirrorerTimeLags = THolder<TPercentileCounter>(new TPercentileCounter(
            GetServiceCounters(counters, "pqproxy|mirrorWriteTimeLag"),
            GetLabels(TopicConverter),
            {{"sensor", "TimeLags" + suffix}},
            "Interval", SLOW_LATENCY_MS_INTERVALS, true
        ));
        InitTimeoutCounter = NKikimr::NPQ::TMultiCounter(
            GetServiceCounters(counters, "pqproxy|writeSession"),
            GetLabels(TopicConverter), {}, {"MirrorerInitTimeout" + suffix}, true
        );
        WriteTimeoutCounter = NKikimr::NPQ::TMultiCounter(
            GetServiceCounters(counters, "pqproxy|writeSession"),
            {}, {}, {"MirrorerWriteTimeout"}, true, "sensor", false
        );
    }
}

void TMirrorer::StartInit(const TActorContext& ctx) {
    Become(&TThis::StateInitConsumer);
    LastInitStageTimestamp = ctx.Now();
    ++CredentialsGeneration;
    CredentialsRequestInFlight = false;
    if (auto initializer = std::exchange(CredentialsInitializer, {})) {
        ctx.Send(initializer, new TEvents::TEvPoisonPill());
    }
    ctx.Send(SelfId(), NActors::NewEvent<TEvPQ::TEvInitCredentials>(), 0, CredentialsGeneration);
}

void TMirrorer::Handle(TEvents::TEvPoisonPill::TPtr&, const TActorContext& ctx) {
    LOG_N("Killed");
    if (auto initializer = std::exchange(CredentialsInitializer, {})) {
        ctx.Send(initializer, new TEvents::TEvPoisonPill());
    }
    if (ReadSession)
        ReadSession->Close(TDuration::Zero());
    ReadSession = nullptr;
    PartitionStream = nullptr;
    CredentialsProvider = nullptr;
    Die(ctx);
}

bool AppendToWriteRequest(
    NKikimrClient::TPersQueuePartitionRequest& request,
    TPersQueueReadEvent::TDataReceivedEvent::TCompressedMessage& message,
    bool& incorrectRequest,
    ui64& nextOffset,
    bool mirrorProducerId
) {
    if (!request.HasCmdWriteOffset()) {
        if (request.CmdWriteSize() > 0) {
            incorrectRequest = true;
            return false;
        }
        request.SetCmdWriteOffset(message.GetOffset());
        nextOffset = message.GetOffset();
    }
    if (nextOffset != message.GetOffset()) {
        return false;
    }

    auto write = request.AddCmdWrite();
    write->SetData(GetSerializedData(message));
    if (mirrorProducerId) {
        TString producerId{message.GetProducerId()};
        for (const auto& item : message.GetMeta()->Fields) {
            if (item.first == "_encoded_producer_id") {
                producerId = Base64Decode(item.second);
                break;
            }
        }
        write->SetSourceId(NSourceIdEncoding::EncodeSimple(producerId));
    }
    write->SetSeqNo(message.GetSeqNo());
    write->SetCreateTimeMS(message.GetCreateTime().MilliSeconds());
    // SyncWriteTime removed; mirrored topics always preserve source write time
    // (same as PQv1 remote_mirror_rule + client_write_disabled).
    write->SetWriteTimeMS(message.GetWriteTime().MilliSeconds());
    write->SetDisableDeduplication(true);
    write->SetUncompressedSize(message.GetUncompressedSize());

    const auto batchInfo = GetBatchInfo(message);
    ui64 logicalMessageCount = 1;
    if (batchInfo.LogicalMessageCount > 1) {
        logicalMessageCount = batchInfo.LogicalMessageCount;
        write->SetLogicalMessageCount(logicalMessageCount);
        write->SetMaxSeqNo(*batchInfo.MaxSeqNo);
    }
    nextOffset += logicalMessageCount;
    return true;
}

void TMirrorer::ProcessError(const TActorContext& ctx, const TString& msg) {
    if (MirrorerErrors) {
        MirrorerErrors.Inc(1);
    }

    THolder<TEvPersQueue::TEvReportPartitionError> request = MakeHolder<TEvPersQueue::TEvReportPartitionError>();
    auto& record = request->Record;
    record.SetTimestamp(ctx.Now().Seconds());
    record.SetService(NKikimrServices::PQ_MIRRORER);
    record.SetMessage(TStringBuilder() << StructuredLogPrefixText(GetLogPrefix()) << ": " << msg);

    Send(PartitionActor, request.Release());
}

void TMirrorer::ProcessError(const TActorContext& ctx, const TString& msg, const NKikimrClient::TResponse& response) {
    ProcessError(ctx, msg);

    if (response.HasPartitionResponse()) {
        bool isWriteRequest = response.GetPartitionResponse().HasCookie() && response.GetPartitionResponse().GetCookie() == EEventCookie::WRITE_REQUEST_COOKIE;
        if (isWriteRequest) {
            ScheduleWithIncreasingTimeout<TEvPQ::TEvRetryWrite>(SelfId(), WriteRetryTimeout, WRITE_RETRY_TIMEOUT_MAX, ctx);
        }
    }
}

void TMirrorer::AfterSuccesWrite(const TActorContext& ctx) {
    PQ_ENSURE(WriteInFlight.empty());
    PQ_ENSURE(WriteRequestInFlight);
    LOG_I(
        "Written messages with current queue bytes",
        {"writeRequestInFlightValueCmdWriteSize", WriteRequestInFlight.value().CmdWriteSize()},
        {"firstOffset", WriteRequestInFlight.value().GetCmdWriteOffset()},
        {"size", Queue.size()},
        {"bytesInFlight", BytesInFlight}
    );

    WriteRequestInFlight.reset();
    Send(SelfId(), NActors::NewEvent<TEvents::TEvWakeup>());

    WriteRetryTimeout = WRITE_RETRY_TIMEOUT_START;

    TryUpdateWriteTimetsamp(ctx);
}

void TMirrorer::ProcessWriteResponse(
    const TActorContext& ctx,
    const NKikimrClient::TPersQueuePartitionResponse& response
) {
    PQ_ENSURE(response.CmdWriteResultSize() == WriteInFlight.size(),
        {"cmdWriteResultSize", response.CmdWriteResultSize()},
        {"expected", WriteInFlight.size()},
        {"firstExpectedOffset", (WriteInFlight.empty() ? -1 : WriteInFlight.front().GetOffset())},
        {"response", response});

    NYdb::NTopic::TDeferredCommit deferredCommit;

    for (auto& result : response.GetCmdWriteResult()) {
        if (result.GetAlreadyWritten()) {
            PQ_ENSURE(!WasSuccessfulRecording,
                {"got write result 'already written', but we have successful recording before", result});
            ProcessError(ctx, TStringBuilder() << "got write result 'already written': " << result);
        } else {
            WasSuccessfulRecording = true;
        }
        auto& writtenMessageInfo = WriteInFlight.front();
        if (MirrorerTimeLags) {
            TDuration lag = TInstant::MilliSeconds(result.GetWriteTimestampMS()) - writtenMessageInfo.GetWriteTime();
            MirrorerTimeLags->IncFor(lag.MilliSeconds(), 1);
        }
        ui64 offset = writtenMessageInfo.GetOffset();
        PQ_ENSURE((ui64)result.GetOffset() == offset);
        PQ_ENSURE(EndOffset <= offset,
            {"endOffset", EndOffset},
            {"offset", offset});
        const ui64 logicalMessageCount = GetLogicalMessageCount(writtenMessageInfo);
        EndOffset = offset + logicalMessageCount;
        BytesInFlight -= writtenMessageInfo.GetData().size();

        deferredCommit.Add(writtenMessageInfo.GetPartitionSession(), offset, offset + logicalMessageCount);
        WriteInFlight.pop_front();
    }

    deferredCommit.Commit();
    AfterSuccesWrite(ctx);
}

void TMirrorer::Handle(TEvPersQueue::TEvResponse::TPtr& ev, const TActorContext& ctx) {
    auto& response = ev->Get()->Record;
    if (response.GetStatus() != NMsgBusProxy::MSTATUS_OK) {
        ProcessError(ctx, "status is not ok: " + response.GetErrorReason(), response);
        return;
    }
    if (response.GetErrorCode() != NPersQueue::NErrorCode::OK) {
        ProcessError(ctx, response.GetErrorReason(), response);
        return;
    }
    if (response.HasPartitionResponse()) {
        const auto& partitionResponse = response.GetPartitionResponse();
        switch(partitionResponse.GetCookie()) {
            case EEventCookie::WRITE_REQUEST_COOKIE: {
                ProcessWriteResponse(ctx, partitionResponse);
                return;
            }
            case EEventCookie::UPDATE_WRITE_TIMESTAMP: {
                LOG_D(
                    "Got response to update write timestamp",
                    {"request", partitionResponse}
                );
                return;
            }
            default: {
                ProcessError(ctx, TStringBuilder() << "unexpected partition response: " << response);
                return;
            }
        }
    }
    ProcessError(ctx, TStringBuilder() << "unexpected response: " << response);
}

void TMirrorer::Handle(TEvPQ::TEvUpdateCounters::TPtr& /*ev*/, const TActorContext& ctx) {
    ctx.Schedule(UPDATE_COUNTERS_INTERVAL, NActors::NewEvent<TEvPQ::TEvUpdateCounters>());
    // Observe runtime flag changes even when the source sends no new messages.
    TryToSendReplicationData(ctx);
    ctx.Send(PartitionActor, NActors::NewEvent<TEvPQ::TEvMirrorerCounters>(Counters));
    Counters.Cumulative().ResetCounters();
    Counters.Percentile().ResetCounters();

    if (ctx.Now() - LastStateLogTimestamp > LOG_STATE_INTERVAL) {
        LastStateLogTimestamp = ctx.Now();
        LOG_N(
            "[STATE] Current state, read session, credentials provider and credentials request inflight",
            {"currentState", GetCurrentState()},
            {"session", bool(ReadSession)},
            {"provider", bool(CredentialsProvider)},
            {"inflight", CredentialsRequestInFlight}
        );
        if (ReadSession) {
            LOG_N(
                "[STATE] read session id",
                {"readSessionSessionId", ReadSession->GetSessionId()}
            );
        }
        if (PartitionStream) {
            LOG_N(
                "[STATE] has partition stream with id",
                {"partitionStreamTopicPath", PartitionStream->GetTopicPath()},
                            {"partitionStreamPartitionId",
                PartitionStream->GetPartitionId()},
                            {"partitionStreamPartitionSessionId", PartitionStream->GetPartitionSessionId()}
            );
        } else {
            LOG_N("[STATE] hasn't partition stream");
        }
        if (StreamStatus) {
            LOG_N(
                "[STATE] last source partition",
                {"status", StreamStatus->DebugString()}
            );
        }
        LOG_N(
            "[STATE] next offset to read current end offset",
            {"offsetToRead", OffsetToRead},
            {"endOffset", EndOffset},
            {"confirmedEndOffset", ConfirmedEndOffset}
        );
        LOG_N(
            "[STATE] replication offsets",
            {"replicatedOffsetsByConsumers", FormatOffsetsByConsumers(ReplicatedOffsetsByConsumers)},
            {"offsetsByConsumers", FormatOffsetsByConsumers(OffsetsByConsumers)},
            {"lastReplicationDataTimestamp", LastReplicationDataTimestamp}
        );
        LOG_N(
            "[STATE] bytes in flight messages in write request queue",
            {"bytesInFlight", BytesInFlight},
            {"writeInFlightSize", WriteInFlight.size()},
            {"toWrite", Queue.size()}
        );
        LOG_N(
            "[STATE] wait new reader last received event read futures inflight",
            {"event", WaitNextReaderEventInFlight},
            {"time", LastReadEventTime},
            {"readFuturesInFlight", ReadFuturesInFlight},
            {"lastId", ReadFeatureId}
        );
        if (!ReadFeatures.empty()) {
            const auto& oldest = *ReadFeatures.begin();
            const auto& info = oldest.second;
            LOG_N(
                "[STATE] The oldest read future future / ",
                {"id", oldest.first},
                {"ts", info.first},
                {"age", (ctx.Now() - info.first)},
                {"state", info.second.Initialized()},
                {"hasValue", info.second.HasValue()},
                {"hasException", info.second.HasException()}
            );
        }
    }
    if (!ReadSession && LastInitStageTimestamp + INIT_TIMEOUT < ctx.Now()) {
        ProcessError(ctx, TStringBuilder() << "read session was not created, the last stage of initialization was at "
            << LastInitStageTimestamp.Seconds());
        if (InitTimeoutCounter) {
            InitTimeoutCounter.Inc(1);
        }
        StartInit(ctx);
        return;
    }
    if (ReadSession && LastReadEventTime != TInstant::Zero() && ctx.Now() - LastReadEventTime > RECEIVE_READ_EVENT_TIMEOUT) {
        ProcessError(ctx, TStringBuilder() << "receive read event timeout, last event was at " << LastReadEventTime
            << " (" << ctx.Now() - LastReadEventTime << "). Read session will be recreated.");
        ScheduleConsumerCreation(ctx);
        return;
    }
    if (WriteRequestInFlight && WriteRequestTimestamp + WRITE_TIMEOUT < ctx.Now()) {
        LOG_E(
            "Write request was sent at but no response has been received yet. Tablet will be killed",
            {"writeRequestTimestampSeconds", WriteRequestTimestamp.Seconds()}
        );
        if (WriteTimeoutCounter) {
            WriteTimeoutCounter.Inc(1);
        }
        ctx.Send(TabletActorId, new TEvents::TEvPoisonPill());
        return;
    }

    DoProcessNextReaderEvent(ctx, true);  // LOGBROKER-7430
}

void TMirrorer::HandleChangeConfig(TEvPQ::TEvChangePartitionConfig::TPtr& ev, const TActorContext& ctx) {
    const auto& tabletConfig = ev->Get()->Config;
    if (NewTabletConfig && tabletConfig.HasReplicatedConfigVersion()
        && NewTabletConfig->GetVersion() <= tabletConfig.GetReplicatedConfigVersion()) {
        NewTabletConfig = Nothing();
    }
    bool equalConfigs = google::protobuf::util::MessageDifferencer::Equals(
        Config,
        tabletConfig.GetPartitionConfig().GetMirrorFrom()
    );
    const auto& topicConverter = ev->Get()->TopicConverter;
    PQ_ENSURE(topicConverter);
    const bool equalPathsContext = TopicConverter->GetDatabase() == topicConverter->GetDatabase()
        && TopicConverter->GetPrimaryPath() == topicConverter->GetPrimaryPath();
    TopicConverter = topicConverter;
    LOG_N(
        "Got new config, equal with previous",
        {"previous", equalConfigs && equalPathsContext}
    );
    if (!equalConfigs || !equalPathsContext) {
        Config = tabletConfig.GetPartitionConfig().GetMirrorFrom();
        LOG_N("Changing config");

        StartInit(ctx);
    }

    for (const auto& [consumer, offset] : ReplicatedOffsetsByConsumers) {
        // Keep any newer upstream update, including offsets still waiting for mirrored data.
        OffsetsByConsumers.try_emplace(consumer, offset);
    }
    ReplicatedOffsetsByConsumers.clear();
    TryToSendReplicationData(ctx);
}

void TMirrorer::TryToRead(const TActorContext& ctx) {
    if (BytesInFlight < MAX_BYTES_IN_FLIGHT && ReadSession) {
        StartWaitNextReaderEvent(ctx);
    }
}

void TMirrorer::TryToWrite(const TActorContext& ctx) {
    if (WriteRequestInFlight || Queue.empty()) {
        return;
    }

    THolder<TEvPersQueue::TEvRequest> request = MakeHolder<TEvPersQueue::TEvRequest>();
    request->FromMirrorer = true;
    auto req = request->Record.MutablePartitionRequest();
    req->SetTopic(TopicConverter->GetClientsideName());
    req->SetPartition(Partition);
    req->SetMessageNo(0);
    req->SetCookie(WRITE_REQUEST_COOKIE);

    bool incorrectRequest = false;
    ui64 nextOffset = 0;
    while (!Queue.empty() && AppendToWriteRequest(*req, Queue.front(), incorrectRequest, nextOffset, Config.GetMirrorProducerId())) {
        WriteInFlight.emplace_back(std::move(Queue.front()));
        Queue.pop_front();
    }
    if (incorrectRequest) {
        ProcessError(ctx, TStringBuilder() << " incorrect filling of CmdWrite request: "
            << req->DebugString());
        ScheduleConsumerCreation(ctx);
        return;
    }

    WriteRequestInFlight = request->Record.GetPartitionRequest();

    Send(TabletActorId, request.Release());
    WriteRequestTimestamp = ctx.Now();
}

void TMirrorer::TryToSplitMerge(const TActorContext& ctx) {
    if (!EndPartitionSessionEvent) {
        return;
    }
    if (!AppData(ctx)->FeatureFlags.GetEnableMirroredTopicSplitMerge()) {
        return;
    }
    if (WriteRequestInFlight || !Queue.empty()) {
        LOG_D("Postpone split-merge event until all write operations completed");
        return;
    }
    if (!EndPartitionSessionEvent->GetAdjacentPartitionIds().empty()) {
        LOG_W("Topic merge not supported yet");
        return;
    }
    if (EndPartitionSessionEvent->GetChildPartitionIds().empty()) {
        LOG_W("Split-merge operation has no child partitions");
        return;
    }
    THolder request = MakeHolder<TEvPQ::TEvPartitionScaleStatusChanged>();
    request->Record.SetPartitionId(Partition);
    request->Record.SetScaleStatus(NKikimrPQ::EScaleStatus::NEED_SPLIT);
    auto* relation = request->Record.MutableParticipatingPartitions();
    for (const auto& p : EndPartitionSessionEvent->GetChildPartitionIds()) {
        relation->AddChildPartitionIds(p);
    }
    const auto& ranges = EndPartitionSessionEvent->GetChildPartitionKeyRanges();
    if (relation->ChildPartitionIdsSize() == 2 && ranges.size() == 2) {
        // SchemeShard assigns the first child ID to the lower range.
        for (size_t left : {0u, 1u}) {
            const auto& boundary = ranges[left].ToBound;
            if (boundary && !boundary->empty() && boundary == ranges[1 - left].FromBound) {
                request->Record.SetSplitBoundary(TString{*boundary});
                if (left == 1) {
                    relation->MutableChildPartitionIds()->SwapElements(0, 1);
                }
                break;
            }
        }
    }
    Send(PartitionActor, std::move(request));
    EndPartitionSessionEvent = std::nullopt;
}

void TMirrorer::TryToSendReplicationData(const TActorContext& ctx) {
    const bool schemaReplicationEnabled = AppData(ctx)->FeatureFlags.GetEnableTopicSchemaReplication();
    if (!schemaReplicationEnabled) {
        // The receiver may have dropped the last sent config while the flag was disabled.
        LastSentConfigVersion = Nothing();
    }
    const bool sendConfig = schemaReplicationEnabled && NewTabletConfig
        && (!LastSentConfigVersion || *LastSentConfigVersion != NewTabletConfig->GetVersion());
    if (OffsetsByConsumers.empty() && !MirroredOffsetToSend && !sendConfig) {
        return;
    }

    y_absl::flat_hash_map<TString, ui64> offsetsByConsumersToSend;
    for (auto& [consumer, offset] : OffsetsByConsumers) {
        auto offsetToSend = Min(offset, Max(EndOffset, ConfirmedEndOffset));
        if (ReplicatedOffsetsByConsumers.contains(consumer) && ReplicatedOffsetsByConsumers[consumer] == offsetToSend) {
            continue;
        }

        offsetsByConsumersToSend[consumer] = offsetToSend;
    }

    if (offsetsByConsumersToSend.empty() && !MirroredOffsetToSend && !sendConfig) {
        return;
    }

    auto event = THolder<TEvPQ::TEvReplicationData>(NActors::NewEvent<TEvPQ::TEvReplicationData>());
    for (const auto& [consumer, offset] : offsetsByConsumersToSend) {
        (event->OffsetsByConsumers)[consumer] = offset;

        ReplicatedOffsetsByConsumers[consumer] = offset;

        if (offset == OffsetsByConsumers[consumer]) {
            OffsetsByConsumers.erase(consumer);
        }
    }

    if (sendConfig) {
        event->TabletConfig = *NewTabletConfig;
        LastSentConfigVersion = NewTabletConfig->GetVersion();
    }

    if (MirroredOffsetToSend) {
        event->MirroredOffset = *MirroredOffsetToSend;
        MirroredOffsetToSend = Nothing();
    }

    LOG_D("Sending replication data to consumers",
        {"offsetsByConsumersToSend", FormatOffsetsByConsumers(offsetsByConsumersToSend)},
        {"ReplicatedOffsetsByConsumers", FormatOffsetsByConsumers(ReplicatedOffsetsByConsumers)},
        {"OffsetsByConsumers", FormatOffsetsByConsumers(OffsetsByConsumers)},
        {"MirroredOffsetToSend", event->MirroredOffset ? ToString(*event->MirroredOffset) : "none"},
        {"NewTabletConfig", event->TabletConfig ? event->TabletConfig->DebugString() : "none"});

    ctx.Send(PartitionActor, event.Release());
}

void TMirrorer::Handle(TEvPQ::TEvPersistDone::TPtr& ev, const TActorContext& ctx) {
    if (ev->Sender != PartitionActor) {
        return;
    }
    ConfirmedEndOffset = Max(ConfirmedEndOffset, ev->Get()->EndOffset);
    TryToSendReplicationData(ctx);
}

void TMirrorer::Handle(TEvPQ::TEvReadBalancerChanged::TPtr&, const TActorContext& ctx) {
    // The new balancer needs pending configs even if they were sent to its predecessor.
    LastSentConfigVersion = Nothing();
    TryToSendReplicationData(ctx);
}

void TMirrorer::HandleInitCredentials(TEvPQ::TEvInitCredentials::TPtr& ev, const TActorContext& ctx) {
    if (ev->Cookie != 0 && ev->Cookie != CredentialsGeneration) {
        LOG_D("Ignoring stale credentials init", {"cookie", ev->Cookie}, {"generation", CredentialsGeneration});
        return;
    }
    if (CredentialsRequestInFlight) {
        LOG_W("Credentials request already inflight");
        return;
    }
    LastInitStageTimestamp = ctx.Now();
    CredentialsProvider = nullptr;

    auto factory = AppData(ctx)->PersQueueMirrorReaderFactory;
    PQ_ENSURE(factory);
    CredentialsInitializer = ctx.Register(CreateMirrorCredentialsInitializer(
        SelfId(), CredentialsGeneration, Config.GetCredentials(),
        NPersQueue::NormalizeFullPath(TopicConverter->GetDatabase().GetOrElse(TString())),
        TopicConverter->GetPrimaryPath(), factory
    ));
    CredentialsRequestInFlight = true;
}

void TMirrorer::HandleCredentialsCreated(TEvPQ::TEvCredentialsCreated::TPtr& ev, const TActorContext& ctx) {
    if (ev->Cookie != 0 && ev->Cookie != CredentialsGeneration) {
        LOG_D("Ignoring stale credentials", {"cookie", ev->Cookie}, {"generation", CredentialsGeneration});
        return;
    }
    CredentialsInitializer = {};
    CredentialsRequestInFlight = false;
    if (ev->Get()->Error) {
        ProcessError(ctx, TStringBuilder() << "cannot initialize credentials provider: " << ev->Get()->Error.value());
        ctx.Schedule(ConsumerInitInterval, IEventHandle::CreateUnique(
            SelfId(), SelfId(), NActors::NewEvent<TEvPQ::TEvInitCredentials>(), 0, CredentialsGeneration
        ));
        ConsumerInitInterval = Min(ConsumerInitInterval * 2, CONSUMER_INIT_INTERVAL_MAX);
        return;
    }

    CredentialsProvider = ev->Get()->Credentials;
    LOG_N(
        "Credentials provider created",
        {"hasCredentialsProvider", bool(CredentialsProvider)}
    );
    ConsumerInitInterval = CONSUMER_INIT_INTERVAL_START;
    ScheduleConsumerCreation(ctx);
}

void TMirrorer::RetryWrite(const TActorContext& ctx) {
    PQ_ENSURE(WriteRequestInFlight);

    THolder<TEvPersQueue::TEvRequest> request = MakeHolder<TEvPersQueue::TEvRequest>();
    request->FromMirrorer = true;
    auto req = request->Record.MutablePartitionRequest();
    req->CopyFrom(WriteRequestInFlight.value());

    Send(TabletActorId, request.Release());
    WriteRequestTimestamp = ctx.Now();
}

void TMirrorer::HandleRetryWrite(TEvPQ::TEvRetryWrite::TPtr& /*ev*/, const TActorContext& ctx) {
    RetryWrite(ctx);
}

void TMirrorer::HandleWakeup(const TActorContext& ctx) {
    TryToRead(ctx);
    TryToWrite(ctx);
    TryToSplitMerge(ctx);
    TryToSendReplicationData(ctx);
}

void TMirrorer::CreateConsumer(TEvPQ::TEvCreateConsumer::TPtr& ev, const TActorContext& ctx) {
    if (ev->Cookie != CredentialsGeneration) {
        LOG_D("Ignoring stale consumer creation", {"cookie", ev->Cookie}, {"generation", CredentialsGeneration});
        return;
    }
    if (CredentialsRequestInFlight || !CredentialsProvider) {
        // защита от гонки между TEvInitCredentials, TEvCredentialsCreated и TEvCreateConsumer
        // когда придёт TEvCredentialsCreated актор ещё раз отправит себе TEvCreateConsumer
        LOG_W("Wait for credentials response");
        return;
    }

    LastInitStageTimestamp = ctx.Now();
    LOG_N("Creating new read session");

    if (!Queue.empty()) {
        OffsetToRead = Queue.front().GetOffset();
        while (!Queue.empty()) {
            ui64 dataSize = Queue.back().GetData().size();
            PQ_ENSURE(BytesInFlight >= dataSize);
            BytesInFlight -= dataSize;
            Queue.pop_back();
        }
    }
    if (ReadSession) {
        ReadSession->Close(TDuration::Zero());
    }
    ReadSession.reset();
    PartitionStream.Reset();

    auto* factory = AppData(ctx)->PersQueueMirrorReaderFactory;
    PQ_ENSURE(factory);

    TLog log(MakeHolder<TDeferredActorLogBackend>(
        factory->GetSharedActorSystem(),
        NKikimrServices::PQ_MIRRORER
    ));

    TString logPrefix = TStringBuilder() << StructuredLogPrefixText(GetLogPrefix()) << "[reader " << ++ReaderGeneration << "] ";
    log.SetFormatter([logPrefix](ELogPriority, TStringBuf message) -> TString {
        return logPrefix + message;
    });

    try {
        ReadSession = factory->GetReadSession(Config, Partition, CredentialsProvider, MAX_BYTES_IN_FLIGHT, log);
    } catch(...) {
        ProcessError(ctx, TStringBuilder() << "got an exception during the creation read session: " << CurrentExceptionMessage());
        ScheduleConsumerCreation(ctx);
        return;
    }

    LOG_N(
        "Read session",
        {"created", ReadSession->GetSessionId()}
    );

    Send(SelfId(), NActors::NewEvent<TEvents::TEvWakeup>());
    Become(&TThis::StateWork);
}

void TMirrorer::RequestSourcePartitionStatus(TEvPQ::TEvRequestPartitionStatus::TPtr&, const TActorContext&) {
    RequestSourcePartitionStatus();
}

void TMirrorer::RequestSourcePartitionStatus() {
    if (PartitionStream && ReadSession) {
        PartitionStream->RequestStatus();
    }
}

static TDuration GetRewindCommitDelay(const TActorContext& ctx) {
    const auto& mirrorConfig = AppData(ctx)->PQConfig.GetMirrorConfig();
    if (!mirrorConfig.HasRewindCommitDelaySeconds()) {
        return DEFAULT_REWIND_COMMIT_OFFSET_DELAY;
    }
    return TDuration::Seconds(mirrorConfig.GetRewindCommitDelaySeconds());
}

enum class EStaleReadStatus {
    Unknown,
    ForceDelay,    // postpone decision
    NonStale,      // the reading session has some data
    HasUnreadData, // the reading session hasn't reached the end of the topic yet.
    CommitLag,     // all data has been read, but the commit is missing
    AllCommitted,  // all data has been read and commited offset points to the end of topic
};

static EStaleReadStatus ReadSessionStaleStatus(const TActorContext& ctx, bool hasLastReadOffset, TInstant init, const NYdb::NTopic::TReadSessionEvent::TPartitionSessionStatusEvent* streamStatus) {
    if (hasLastReadOffset) { /* seen some data in this read session */
        return EStaleReadStatus::NonStale;
    }
    if (!streamStatus) {
        return EStaleReadStatus::Unknown;
    }
    if (streamStatus->GetReadOffset() != streamStatus->GetEndOffset()) {
        return EStaleReadStatus::HasUnreadData;
    }
    if (ctx.Now() - init <= GetRewindCommitDelay(ctx)) {
        return EStaleReadStatus::ForceDelay;
    }
    if (streamStatus->GetCommittedOffset() < streamStatus->GetEndOffset()) {
        return EStaleReadStatus::CommitLag;
    }
    return EStaleReadStatus::AllCommitted;
}

void TMirrorer::TryUpdateWriteTimetsamp(const TActorContext &ctx) {
    // SyncWriteTime removed; mirrored topics always sync source write-time watermark.
    if (WriteRequestInFlight || !StreamStatus) {
        return;
    }
    const EStaleReadStatus staleStatus = ReadSessionStaleStatus(ctx, LastReadOffset.Defined(), LastInitStageTimestamp, StreamStatus.Get());
    if (EndOffset != StreamStatus->GetEndOffset() && staleStatus != EStaleReadStatus::AllCommitted) {
        return;
    }
    LOG_I("update write timestamp from original topic: " << StreamStatus->DebugString());
    THolder<TEvPersQueue::TEvRequest> request = MakeHolder<TEvPersQueue::TEvRequest>();
    auto req = request->Record.MutablePartitionRequest();
    req->SetTopic(TopicConverter->GetClientsideName());
    req->SetPartition(Partition);
    req->SetCookie(UPDATE_WRITE_TIMESTAMP);
    req->MutableCmdUpdateWriteTimestamp()->SetWriteTimeMS(StreamStatus->GetWriteTimeHighWatermark().MilliSeconds());
    ctx.Send(TabletActorId, request.Release());
}

void TMirrorer::AddMessagesToQueue(std::vector<TPersQueueReadEvent::TDataReceivedEvent::TCompressedMessage>&& messages) {
    for (auto& msg : messages) {
        ui64 offset = msg.GetOffset();
        if (NYdb::NTopic::IsReplicationServiceMessage(offset, msg.GetMessageMeta()->Fields)) {
            NKikimrPQ::TReplicationDataPayload replicationData;
            if (replicationData.ParseFromString(msg.GetData())) {
                LastReplicationDataTimestamp = TActivationContext::Now();
                LOG_D("Received replication data", {"replicationData", replicationData.DebugString()});

                for (const auto& [consumer, offset] : replicationData.GetOffsetsByConsumers()) {
                    OffsetsByConsumers[consumer] = offset;
                }
                if (replicationData.HasConfig()) {
                    NewTabletConfig = std::move(*replicationData.MutableConfig());

                    // A later config change replays cached offsets. Do not replay a dropped
                    // consumer's progress if the source reuses its name.
                    y_absl::flat_hash_set<TStringBuf> consumers;
                    for (const auto& consumer : NewTabletConfig->GetConsumers()) {
                        consumers.insert(consumer.GetName());
                    }
                    const auto dropped = [&](const auto& entry) {
                        return !consumers.contains(entry.first);
                    };
                    y_absl::erase_if(OffsetsByConsumers, dropped);
                    y_absl::erase_if(ReplicatedOffsetsByConsumers, dropped);
                }
            } else {
                LOG_E("Failed to parse replication service message", {"payloadSize", msg.GetData().size()});
            }
            continue;
        }

        PQ_ENSURE(OffsetToRead <= offset);
        LastReadOffset = offset;
        ui64 messageSize = msg.GetData().size();

        Counters.Cumulative()[COUNTER_PQ_TABLET_NETWORK_BYTES_USAGE].Increment(messageSize);
        BytesInFlight += messageSize;

        OffsetToRead = offset + GetLogicalMessageCount(msg);
        Queue.emplace_back(std::move(msg));
    }
}

void TMirrorer::ScheduleConsumerCreation(const TActorContext& ctx) {
    LastInitStageTimestamp = ctx.Now();
    if (ReadSession)
        ReadSession->Close(TDuration::Zero());
    ReadSession = nullptr;
    PartitionStream = nullptr;
    EndPartitionSessionEvent = std::nullopt;
    ReadFuturesInFlight = 0;
    ReadFeatures.clear();
    WaitNextReaderEventInFlight = false;
    LastReadEventTime = TInstant::Zero();
    LastReadOffset = Nothing();

    Become(&TThis::StateInitConsumer);

    LOG_N("Schedule consumer creation");
    ScheduleWithIncreasingTimeout<TEvPQ::TEvCreateConsumer>(SelfId(), ConsumerInitInterval, CONSUMER_INIT_INTERVAL_MAX, ctx, CredentialsGeneration);
}

TStructuredMessage TMirrorer::BuildLogPrefix() const {
    return YDB_LOG_CREATE_MESSAGE(
        {"topic", TopicConverter->GetPrintableString()},
        {"partition", Partition});
}

TString TMirrorer::GetCurrentState() const {
    if (CurrentStateFunc() == &TThis::StateInitConsumer) {
        return "StateInitConsumer";
    } else if (CurrentStateFunc() == &TThis::StateWork) {
        return "StateWork";
    }
    return "UNKNOWN";
}

void TMirrorer::StartWaitNextReaderEvent(const TActorContext& ctx) {
    if (WaitNextReaderEventInFlight) {
        return;
    }
    WaitNextReaderEventInFlight = true;

    ui64 futureId = ++ReadFeatureId;
    ++ReadFuturesInFlight;
    auto future = ReadSession->WaitEvent();

    future.Subscribe(
        [
            actorSystem = ctx.ActorSystem(),
            selfId = SelfId(),
            futureId=futureId
        ](const NThreading::TFuture<void>&) {
            actorSystem->Send(NActors::IEventHandle::Create(selfId, selfId, NActors::NewEvent<TEvPQ::TEvReaderEventArrived>(futureId)));
        }
    );

    if (ReadFeatures.size() < MAX_READ_FUTURES_STORE) {
        ReadFeatures[futureId] = {ctx.Now(), future};
    }
}

void TMirrorer::ProcessNextReaderEvent(TEvPQ::TEvReaderEventArrived::TPtr& ev, const TActorContext& ctx) {
    {
        --ReadFuturesInFlight;
        ReadFeatures.erase(ev->Get()->Id);
    }
    DoProcessNextReaderEvent(ctx);
}

void TMirrorer::DoProcessNextReaderEvent(const TActorContext& ctx, bool wakeup) {
    if (!WaitNextReaderEventInFlight) {
        return;
    }
    std::optional<NYdb::NTopic::TReadSessionEvent::TEvent> event = ReadSession->GetEvent(false);
    LOG_D(
        "Got next reader",
        {"event", bool(event)}
    );

    if (wakeup && !event) {
        return;
    }

    WaitNextReaderEventInFlight = false;
    if (!event) {
        StartWaitNextReaderEvent(ctx);
        return;
    }
    LastReadEventTime = ctx.Now();

    if (auto* dataEvent = std::get_if<TPersQueueReadEvent::TDataReceivedEvent>(&event.value())) {
        AddMessagesToQueue(std::move(dataEvent->GetCompressedMessages()));
    } else if (auto* createStream = std::get_if<TPersQueueReadEvent::TStartPartitionSessionEvent>(&event.value())) {
        LOG_I(
            "Got create stream event for and will set",
            {"createStreamDebug", createStream->DebugString()},
                    {"offset",
            OffsetToRead}
        );
        if (PartitionStream) {
            ProcessError(ctx, TStringBuilder() << " already has stream " << PartitionStream->GetPartitionSessionId()
                << ", new stream " << createStream->GetPartitionSession()->GetPartitionSessionId());
            ScheduleConsumerCreation(ctx);
            return;
        }

        PartitionStream = createStream->GetPartitionSession();
        if (Partition != PartitionStream->GetPartitionId()) {
            ProcessError(ctx, TStringBuilder() << " got stream for incorrect partition, stream: topic=" << PartitionStream->GetTopicPath()
                << " partition=" << PartitionStream->GetPartitionId());
            ScheduleConsumerCreation(ctx);
            return;
        }
        if (OffsetToRead < createStream->GetCommittedOffset()) {
            ProcessError(ctx, TStringBuilder() << "stream has commit offset more then partition end offset,"
                << "gap will be created [" << OffsetToRead << ";" << createStream->GetCommittedOffset() << ")"
           );

           OffsetToRead = createStream->GetCommittedOffset();
        }
        LastReadOffset = Nothing();
        createStream->Confirm(OffsetToRead, createStream->GetCommittedOffset());
        RequestSourcePartitionStatus();
    } else if (auto* destroyStream = std::get_if<TPersQueueReadEvent::TStopPartitionSessionEvent>(&event.value())) {
        destroyStream->Confirm();

        PartitionStream.Reset();
        LOG_I(
            "Got destroy stream",
            {"event", destroyStream->DebugString()}
        );
   } else if (auto* streamClosed = std::get_if<TPersQueueReadEvent::TPartitionSessionClosedEvent>(&event.value())) {
        PartitionStream.Reset();
        LOG_I(
            "Got stream closed event for partition stream",
            {"id", streamClosed->GetPartitionSession()->GetPartitionSessionId()},
                    {"reason", streamClosed->GetReason()}
        );

        ProcessError(ctx, TStringBuilder() << " read session stream closed event");
        ScheduleConsumerCreation(ctx);
        return;

    } else if (auto* streamStatus = std::get_if<TPersQueueReadEvent::TPartitionSessionStatusEvent >(&event.value())) {
        if (PartitionStream
            && PartitionStream->GetPartitionSessionId() == streamStatus->GetPartitionSession()->GetPartitionSessionId()
        ) {
            StreamStatus = MakeHolder<TPersQueueReadEvent::TPartitionSessionStatusEvent>(*streamStatus);
            TryRewindCommittedOffset(ctx);
            ctx.Schedule(TDuration::Seconds(1), NActors::NewEvent<TEvPQ::TEvRequestPartitionStatus>());
            TryUpdateWriteTimetsamp(ctx);
        }
    } else if (auto* commitAck = std::get_if<TPersQueueReadEvent::TCommitOffsetAcknowledgementEvent>(&event.value())) {
        LOG_I(
            "Got commit responce, commited",
            {"offset", commitAck->GetCommittedOffset()}
        );
    } else if (auto* closeSessionEvent = std::get_if<NYdb::NTopic::TSessionClosedEvent>(&event.value())) {
        ProcessError(ctx, TStringBuilder() << " read session closed: " << closeSessionEvent->DebugString());
        ScheduleConsumerCreation(ctx);
        return;
    } else if (auto* endPartitionSessionEvent = std::get_if<TPersQueueReadEvent::TEndPartitionSessionEvent>(&event.value())) {
        LOG_I(
            "Got end partion session",
            {"event", endPartitionSessionEvent->DebugString()}
        );
        if (EndPartitionSessionEvent.has_value()) {
            LOG_W("Already has end partition session event");
            EndPartitionSessionEvent.reset();
        }
        EndPartitionSessionEvent = *endPartitionSessionEvent;
    } else {
        ProcessError(ctx, TStringBuilder() << " got unmatched event: " << event.value().index());
        ScheduleConsumerCreation(ctx);
        return;
    }

    Send(SelfId(), NActors::NewEvent<TEvents::TEvWakeup>());
    ConsumerInitInterval = CONSUMER_INIT_INTERVAL_START;
}

bool TMirrorer::TryRewindCommittedOffset(const TActorContext& ctx) {
    LOG_T(
        "TryRewindCommittedOffset",
        {"offsetToRead", OffsetToRead},
        {"committedOffset", StreamStatus->GetCommittedOffset()},
            {"readOffset",
        StreamStatus->GetReadOffset()},
            {"endOffset", StreamStatus->GetEndOffset()},
            {"secondsSinceLastInitStage", (ctx.Now() - LastInitStageTimestamp).Seconds()},
            {"secondsSinceLastRewindCommit", (ctx.Now() - LastRewindCommitTimestamp).Seconds()}
    );

    const EStaleReadStatus staleStatus = ReadSessionStaleStatus(ctx, LastReadOffset.Defined(), LastInitStageTimestamp, StreamStatus.Get());
    if (staleStatus != EStaleReadStatus::CommitLag) {
        return false;
    }
    const auto now = ctx.Now();
    if (now - LastRewindCommitTimestamp <= REWIND_COMMIT_INTERVAL) {
        return false;
    }
    LastRewindCommitTimestamp = now;
    const ui64 newEndOffset = StreamStatus->GetEndOffset();
    LOG_I(
        "Topic contains only old messages. Rewinding committed offset forward",
        {"from", StreamStatus->GetCommittedOffset()},
            {"to",
        newEndOffset}
    );
    auto* factory = AppData(ctx)->PersQueueMirrorReaderFactory;
    PQ_ENSURE(factory);
    auto future = factory->CommitOffset(Config, CredentialsProvider, Partition, newEndOffset);
    future.Subscribe(
        [actorSystem = ctx.ActorSystem(), selfId = SelfId(), newEndOffset](const NThreading::TFuture<NYdb::TStatus>& result) {
            NYdb::TStatus status{NYdb::EStatus::SUCCESS, {}};
            try {
                status = result.GetValue();
            } catch (...) {
                TString error = CurrentExceptionMessage();
                status = NYdb::TStatus{NYdb::EStatus::INTERNAL_ERROR, NYdb::NIssue::TIssues({NYdb::NIssue::TIssue(std::move(error)),})};
            }
            actorSystem->Send(NActors::IEventHandle::Create(selfId, selfId, NActors::NewEvent<TEvPQ::TEvRewindCommitResult>(std::move(status), newEndOffset)));
        }
    );

    return true;
}

void TMirrorer::HandleRewindCommit(TEvPQ::TEvRewindCommitResult::TPtr& ev, const TActorContext& ctx) {
    LOG_I(
        "Rewind committed",
        {"status", ev->Get()->Status},
            {"offset", ev->Get()->EndOffset},
    );

    if (!ev->Get()->Status.IsSuccess()) {
        ProcessError(ctx, TStringBuilder() << "failed to rewind committed offset: " << ev->Get()->Status << "; offset: " << ev->Get()->EndOffset);
        return;
    }
    EndOffset = ev->Get()->EndOffset;
    if (!WasSuccessfulRecording) {
        MirroredOffsetToSend = Max(MirroredOffsetToSend.GetOrElse(0), EndOffset);
        TryToSendReplicationData(ctx);
    }
    ScheduleConsumerCreation(ctx);
}

NActors::IActor* CreateMirrorer(const ui64 tabletId,
                                const NActors::TActorId& tabletActor,
                                const NActors::TActorId& partitionActor,
                                const NPersQueue::TTopicConverterPtr& topicConverter,
                                const ui32 partition,
                                const bool localDC,
                                const ui64 endOffset,
                                const NKikimrPQ::TMirrorPartitionConfig& config,
                                const TTabletCountersBase& counters) {
    return new TMirrorer(tabletId, tabletActor, partitionActor, topicConverter, partition, localDC, endOffset, config, counters);
}

}// NPQ
}// NKikimr
