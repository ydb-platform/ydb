#include "topic_session.h"

#include <ydb/core/base/appdata_fwd.h>
#include <ydb/core/base/feature_flags.h>
#include <ydb/core/kqp/runtime/scheduler/kqp_schedulable_task.h>
#include <ydb/core/fq/libs/metrics/sanitize_label.h>
#include <ydb/core/fq/libs/row_dispatcher/events/data_plane.h>
#include <ydb/core/fq/libs/row_dispatcher/format_handler/format_handler.h>
#include <ydb/core/fq/libs/row_dispatcher/memory/memory_quota.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/yql/dq/actors/dq.h>
#include <ydb/library/yql/providers/common/message_stream/async_io/read_actor.h>
#include <ydb/library/yql/providers/pq/common/pq_events_processor.h>
#include <ydb/library/yql/providers/pq/gateway/clients/message_stream/yql_pq_message_stream_client.h>

#include <util/generic/queue.h>
#include <yql/essentials/public/purecalc/interface/exception.h>

#define YDB_LOG_THIS_FILE_COMPONENT ::NKikimrServices::FQ_ROW_DISPATCHER

namespace NFq {

using namespace NActors;
using namespace NRowDispatcher;

namespace {

NYql::NDqProto::StatusIds::StatusCode StreamStatusToDqStatus(EMessageStreamStatus status) {
    // Client transport statuses have no server status code; report GENERIC_ERROR.
    return NYql::NDq::YdbStatusToDqStatus(NYql::ToYdbStatus(status).value_or(Ydb::StatusIds::GENERIC_ERROR));
}

NMonitoring::TDynamicCounterPtr GetReadGroupSubgroup(NMonitoring::TDynamicCounterPtr counters, const TString& topicPath,
    const TString& readGroup, const NYql::NPq::NProto::TDqPqTopicSource* source = nullptr)
{
    if (source) {
        for (const auto& sensor : source->GetTaskSensorLabel()) {
            counters = counters->GetSubgroup(sensor.GetLabel(), sensor.GetValue());
        }
    }
    return counters->GetSubgroup("topic", SanitizeLabel(topicPath))->GetSubgroup("read_group", SanitizeLabel(readGroup));
}

////////////////////////////////////////////////////////////////////////////////

struct TTopicSessionMetrics {
    void Init(const ::NMonitoring::TDynamicCounterPtr& counters, const TString& topicPath, const TString& readGroupName, ui32 partitionId,
        bool enableStreamingQueriesCounters) {
        ReadGroup = counters;
        PartitionGroup = counters;
        PartitionId = partitionId;
        EnableStreamingQueriesCounters = enableStreamingQueriesCounters;
        if (EnableStreamingQueriesCounters) {
            ReadGroup = GetReadGroupSubgroup(counters, topicPath, readGroupName);
            PartitionGroup = ReadGroup->GetSubgroup("partition", ToString(partitionId));
            PartitionGroup = PartitionGroup->GetSubgroup("host", "");   // This partition report metrics only on one host.
        }
        AllSessionsDataRate = ReadGroup->GetCounter("AllSessionsDataRate", true);
        InFlyAsyncInputData = PartitionGroup->GetCounter("InFlyAsyncInputData");
        InFlySubscribe = PartitionGroup->GetCounter("InFlySubscribe");
        ReconnectRate = PartitionGroup->GetCounter("ReconnectRate", true);
        RestartSessionByOffsets = PartitionGroup->GetCounter("RestartSessionByOffsets", true);
        SessionDataRate = PartitionGroup->GetCounter("SessionDataRate", true);
        WaitEventTimeMs = PartitionGroup->GetHistogram("WaitEventTimeMs", NMonitoring::ExplicitHistogram({ 5, 20, 100, 500, 2000 }));
        QueuedBytes = PartitionGroup->GetCounter("QueuedBytes");
    }

    ~TTopicSessionMetrics() {
        if (EnableStreamingQueriesCounters) {
            ReadGroup->RemoveSubgroup("partition", ToString(PartitionId));
        }
    }

    ::NMonitoring::TDynamicCounterPtr PartitionGroup;
    ::NMonitoring::TDynamicCounterPtr ReadGroup;
    ::NMonitoring::TDynamicCounters::TCounterPtr InFlyAsyncInputData;
    ::NMonitoring::TDynamicCounters::TCounterPtr InFlySubscribe;
    ::NMonitoring::TDynamicCounters::TCounterPtr ReconnectRate;
    ::NMonitoring::TDynamicCounters::TCounterPtr RestartSessionByOffsets;
    ::NMonitoring::TDynamicCounters::TCounterPtr SessionDataRate;
    ::NMonitoring::THistogramPtr WaitEventTimeMs;
    ::NMonitoring::TDynamicCounters::TCounterPtr AllSessionsDataRate;
    ::NMonitoring::TDynamicCounters::TCounterPtr QueuedBytes;
    ui32 PartitionId = 0;
    bool EnableStreamingQueriesCounters = false;
};

struct TEvPrivate {
    // Event ids
    enum EEv: ui32 {
        EvBegin = EventSpaceBegin(TEvents::ES_PRIVATE),
        EvPqEventsReady = EvBegin + 10,
        EvCreateSession,
        EvSendStatistic,
        EvReconnectSession,
        EvResumeWork,
        EvGetEventByTimerEvent,
        EvEnd
    };

    static_assert(EvEnd < EventSpaceEnd(TEvents::ES_PRIVATE), "expect EvEnd < EventSpaceEnd(TEvents::ES_PRIVATE)");

    // Events
    struct TEvPqEventsReady: public TEventLocal<TEvPqEventsReady, EvPqEventsReady> {};

    struct TEvCreateSession: public TEventLocal<TEvCreateSession, EvCreateSession> {};

    struct TEvSendStatistic: public TEventLocal<TEvSendStatistic, EvSendStatistic> {};

    struct TEvReconnectSession: public TEventLocal<TEvReconnectSession, EvReconnectSession> {};

    struct TEvResumeWork: TEventLocal<TEvResumeWork, EvResumeWork> {
        explicit TEvResumeWork(ui64 generation)
            : Generation(generation)
        {}

        const ui64 Generation;
    };

    struct TEvGetEventByTimerEvent: public TEventLocal<TEvGetEventByTimerEvent, EvGetEventByTimerEvent> {};
};

constexpr ui64 SendStatisticPeriodSec = 2;
constexpr ui64 MaxHandledEventsCount = 1000;
constexpr ui64 MaxHandledEventsSize = 1000000;
constexpr ui64 GetEventByTimerPeriodSec = 30;

struct TDecompressionException: public yexception {
    TDecompressionException(ui64 offset, const TString& originalError) {
        *this << "Decompression error at offset " << offset << ", reason: " << originalError;
    }
};

class TTopicSession: public TActorBootstrapped<TTopicSession>, NYql::TTopicEventProcessor<NMessageStream::TEvExecuteMessageStreamCallback> {
private:
    using TBase = TActorBootstrapped<TTopicSession>;

    struct TStats {
        void Add(ui64 dataSize, ui64 events) {
            Bytes += dataSize;
            Events += events;
        }

        void Clear() {
            Bytes = 0;
            Events = 0;
        }

        ui64 Bytes = 0;
        ui64 Events = 0;
    };

    struct TClientsInfo: public IClientDataConsumer {
        using TPtr = TIntrusivePtr<TClientsInfo>;

        TClientsInfo(TTopicSession& self, const TString& logPrefix, const ITopicFormatHandler::TSettings& handlerSettings,
            const TEvRowDispatcher::TEvStartSession::TPtr& ev, const NMonitoring::TDynamicCounterPtr& counters, const TString& readGroup,
            TMaybe<ui64> offset, bool enableStreamingQueriesCounters)
            : Self(&self)
            , LogPrefix(logPrefix)
            , HandlerSettings(handlerSettings)
            , QueryId(ev->Get()->Record.GetQueryId())
            , EnabledLLVM(ev->Get()->Record.GetSource().GetEnabledLLVM())
            , StartingMessageTimestampMs(ev->Get()->Record.GetStartingMessageTimestampMs())
            , Predicate(ev->Get()->Record.GetSource().GetPredicate())
            , WatermarkExpr(ev->Get()->Record.GetSource().GetWatermarkExpr())
            , Columns(GetColumns(ev->Get()->Record.GetSource()))
            , ConsumerName(ev->Get()->Record.GetSource().GetConsumerName())
            , UseSsl(ev->Get()->Record.GetSource().GetUseSsl())
            , UseActorSystemThreads(ev->Get()->Record.GetSource().GetUseActorSystemThreadsInTopicClient())
            , ReadActorId(ev->Sender)
            , Generation(ev->Cookie)
            , InFlightMemory(self.Config.GetMemoryQuotaManager(), "InFlightMemory",
                  GetReadGroupSubgroup(counters, self.TopicPath, readGroup, &ev->Get()->Record.GetSource()))
            , Counters(counters)
        {
            if (offset) {
                NextMessageOffset = *offset;
                InitialOffset = *offset;
            }
            Y_UNUSED(TDuration::TryParse(ev->Get()->Record.GetSource().GetReconnectPeriod(), ReconnectPeriod));

            auto readSubGroup = Counters;
            if (enableStreamingQueriesCounters) {
                for (const auto& sensor : ev->Get()->Record.GetSource().GetTaskSensorLabel()) {
                    Counters = Counters->GetSubgroup(sensor.GetLabel(), sensor.GetValue());
                }
                readSubGroup = readSubGroup->GetSubgroup("query_id", QueryId);
                readSubGroup = readSubGroup->GetSubgroup("read_group", SanitizeLabel(readGroup));
            }
            FilteredDataRate = readSubGroup->GetCounter("FilteredDataRate", true);
            RestartSessionByOffsetsByQuery = readSubGroup->GetCounter("RestartSessionByOffsetsByQuery", true);

            const auto& source = ev->Get()->Record.GetSource();
            Y_ENSURE(source.ColumnsSize() == source.ColumnTypesSize(), "Columns size and types size should be equal, but got "
                                                                           << source.ColumnsSize() << " columns and " << source.ColumnTypesSize()
                                                                           << " types");
        }

        static TVector<TSchemaColumn> GetColumns(const NYql::NPq::NProto::TDqPqTopicSource& source) {
            TVector<TSchemaColumn> result;
            result.reserve(source.ColumnsSize());
            for (ui64 i = 0; i < source.ColumnsSize(); ++i) {
                result.emplace_back(TSchemaColumn{ .Name = source.GetColumns().Get(i), .TypeYson = source.GetColumnTypes().Get(i) });
            }
            return result;
        }

        bool IsStarted() const override {
            return Self && ClientStarted;
        }

        void Detach() {
            Self = nullptr;
        }

        TActorId GetClientId() const override {
            return ReadActorId;
        }

        std::optional<ui64> GetNextMessageOffset() const override {
            return NextMessageOffset;
        }

        const TVector<TSchemaColumn>& GetColumns() const override {
            return Columns;
        }

        [[nodiscard]] const TString& GetWatermarkExpr() const override {
            return WatermarkExpr;
        }

        [[nodiscard]] const TString& GetFilterExpr() const override {
            return Predicate;
        }

        TPurecalcCompileSettings GetPurecalcSettings() const override {
            return { .EnabledLLVM = EnabledLLVM };
        }

        void OnClientError(TStatus status) override {
            if (Self) {
                Self->SendSessionError(ReadActorId, status, false, Generation);
            }
        }

        void StartClientSession() override {
            if (!Self) {
                return;
            }
            ClientStarted = true;
            Self->StartClientSession(*this);
        }

        void AddDataToClient(ui64 offset, ui64 numberRows, ui64 rowSize, TMaybe<TInstant> watermark) override {
            if (!Self) {
                return;
            }
            Y_ENSURE(!NextMessageOffset || offset >= *NextMessageOffset, "Unexpected historical offset");

            YDB_LOG_TRACE("AddDataToClient",
                {"logPrefix", LogPrefix},
                {"readActorId", ReadActorId},
                {"offset", offset},
                {"rows", numberRows},
                {"size", rowSize},
                {"watermark", watermark});

            NextMessageOffset = offset + 1;
            QueuedRows += numberRows;
            QueuedBytes += rowSize;
            Self->QueuedBytes += rowSize;
            Watermark = watermark;
            Self->SendDataArrived(*this);
            Self->Metrics.QueuedBytes->Add(rowSize);
        }

        void UpdateClientOffset(ui64 offset) override {
            if (!Self) {
                return;
            }
            YDB_LOG_TRACE("UpdateClientOffset",
                {"logPrefix", LogPrefix},
                {"readActorId", ReadActorId},
                {"offset", offset});
            if (!NextMessageOffset || *NextMessageOffset < offset + 1) {
                NextMessageOffset = offset + 1;
            }
            // A watermark-only batch must be sent before checkpointing its offset.
            if (!QueuedRows && !Watermark) {
                if (!ProcessedNextMessageOffset || *ProcessedNextMessageOffset < offset + 1) {
                    ProcessedNextMessageOffset = offset + 1;
                }
            }
        }

        // Settings
        // Format handlers and pending compilations may outlive the topic actor.
        TTopicSession* Self;
        const TString LogPrefix;
        const ITopicFormatHandler::TSettings HandlerSettings;
        const TString QueryId;
        const bool EnabledLLVM;
        const ui64 StartingMessageTimestampMs;
        const TString Predicate;
        const TString WatermarkExpr;
        const TVector<TSchemaColumn> Columns;
        const TString ConsumerName;
        const bool UseSsl;
        const bool UseActorSystemThreads;
        const TActorId ReadActorId;
        const ui64 Generation;
        TDuration ReconnectPeriod;

        // State
        bool ClientStarted = false;
        ui64 QueuedRows = 0;
        ui64 QueuedBytes = 0;
        TMaybe<TInstant> Watermark;
        bool DataArrivedSent = false;
        std::optional<ui64> NextMessageOffset;   // offset to restart topic session
        TMaybe<ui64> ProcessedNextMessageOffset;   // offset of fully processed data (to save to checkpoint)
        TMemoryQuota InFlightMemory;

        // Metrics
        ui64 InitialOffset = 0;
        TStats FilteredStat;
        ::NMonitoring::TDynamicCounterPtr Counters;
        NMonitoring::TDynamicCounters::TCounterPtr FilteredDataRate;   // filtered
        NMonitoring::TDynamicCounters::TCounterPtr RestartSessionByOffsetsByQuery;
    };

    struct TTopicEventProcessor {
        void operator()(TMessageStreamDataEvent& event);
        void operator()(TMessageStreamSessionClosedEvent& event);
        void operator()(TMessageStreamPartitionStartRequestedEvent& event);
        void operator()(TMessageStreamPartitionStopRequestedEvent& event);
        void operator()(TMessageStreamPartitionExhaustedEvent& event);
        void operator()(TMessageStreamPartitionClosedEvent& event);

        void operator()(TMessageStreamPartitionStatusEvent&) {
        }

        TTopicSession& Self;
        const TString& LogPrefix;
        ui64& DataReceivedEventSize;
    };

    // Settings
    const TString ReadGroup;
    const TString TopicPath;
    const TString TopicPathPartition;
    const TString Endpoint;
    const TString Database;
    const TActorId RowDispatcherActorId;
    const ui32 PartitionId;
    const NYdb::TDriver Driver;
    const NYql::IPqStaticGateway::TPtr PqGateway;
    const std::shared_ptr<NYdb::ICredentialsProviderFactory> CredentialsProviderFactory;
    const TRowDispatcherSettings Config;
    const TActorId CompileServiceActorId;
    const NKikimr::NMiniKQL::IFunctionRegistry* FunctionRegistry;
    const i64 BufferSize;
    TString LogPrefix;

    // State
    NMessageStream::NInternal::TMessageStreamCpuQuota CpuQuota;
    std::queue<std::function<void()>> PendingWork;
    ui64 ResumeGeneration = 0;
    bool TimerReadPending = false;
    bool InflightReconnect = false;
    TDuration ReconnectPeriod;

    TMemoryQuota ReadSessionMemory;
    std::shared_ptr<IMessageStreamClient> TopicClient;
    std::shared_ptr<IMessageStreamReadSession> ReadSession;
    std::map<ITopicFormatHandler::TSettings, ITopicFormatHandler::TPtr> FormatHandlers;
    std::unordered_map<TActorId, TClientsInfo::TPtr> Clients;

    ui64 LastMessageOffset = 0;
    bool IsWaitingEvents = false;
    ui64 QueuedBytes = 0;
    TMaybe<TString> ConsumerName;
    TInstant StartingMessageTimestamp;
    TMaybe<bool> SkipJsonErrors;

    // Metrics
    TInstant WaitEventStartedAt;
    ui64 RestartSessionByOffsets = 0;
    TStats Statistics;
    TTopicSessionMetrics Metrics;
    const ::NMonitoring::TDynamicCounterPtr Counters;
    const ::NMonitoring::TDynamicCounterPtr CountersRoot;
    bool EnableStreamingQueriesCounters = false;
    bool CreateSessionScheduled = false;

    TMaybe<TStatus> ErrorStatus;

public:
    TTopicSession(const TString& readGroup, const TString& topicPath, const TString& endpoint, const TString& database,
        const TRowDispatcherSettings& config, const NKikimr::NMiniKQL::IFunctionRegistry* functionRegistry, TActorId rowDispatcherActorId,
        TActorId compileServiceActorId, ui32 partitionId, NYdb::TDriver driver,
        std::shared_ptr<NYdb::ICredentialsProviderFactory> credentialsProviderFactory, const ::NMonitoring::TDynamicCounterPtr& counters,
        const ::NMonitoring::TDynamicCounterPtr& countersRoot, const NYql::IPqStaticGateway::TPtr& pqGateway, ui64 maxBufferSize,
        bool enableStreamingQueriesCounters, NYql::NDq::IDqSchedulableWorkFactoryPtr workFactory);

    void Bootstrap();
    void PassAway() override;

    [[maybe_unused]] static constexpr char ActorName[] = "FQ_ROW_DISPATCHER_SESSION";

private:
    NYdb::NTopic::TTopicClientSettings GetTopicClientSettings(bool useSsl, bool useActorSystemThreads);
    IMessageStreamClient& GetTopicClient(bool useSsl, bool useActorSystemThreads);
    TMessageStreamReadSessionSettings GetReadSessionSettings(const TString& consumerName) const;
    void CreateTopicSession();
    void CloseTopicSession();
    void SubscribeOnNextEvent(bool checkIsWaitingEvents = true);
    void SendToParsing(const std::vector<TMessageStreamRecord>& records);
    void SendData(TClientsInfo& info);
    void FatalError(const TStatus& status);
    void ThrowFatalError(const TStatus& status);
    void SendDataArrived(TClientsInfo& client);
    void StopReadSession();
    TString GetSessionId() const;
    bool HandleNewEvents();
    TInstant GetMinStartingMessageTimestamp() const;
    void StartClientSession(TClientsInfo& info);

    void QueueWork(std::function<void()> work);
    void ExecuteNextWork();
    void Handle(TEvRowDispatcher::TEvRefreshParser::TPtr& ev);
    void Handle(NMessageStream::TEvExecuteMessageStreamCallback::TPtr& ev);
    void Handle(TEvPrivate::TEvResumeWork::TPtr& ev);
    void Handle(TEvents::TEvWakeup::TPtr& ev);
    void Handle(TEvPrivate::TEvPqEventsReady::TPtr&);
    void Handle(TEvPrivate::TEvCreateSession::TPtr&);
    void Handle(TEvPrivate::TEvReconnectSession::TPtr&);
    void Handle(TEvPrivate::TEvSendStatistic::TPtr&);
    void Handle(TEvPrivate::TEvGetEventByTimerEvent::TPtr&);
    void Handle(TEvRowDispatcher::TEvGetNextBatch::TPtr&);
    void Handle(TEvRowDispatcher::TEvStopSession::TPtr& ev);
    void Handle(TEvRowDispatcher::TEvStartSession::TPtr& ev);
    void HandleError(TEvRowDispatcher::TEvStartSession::TPtr& ev);
    void HandleException(const std::exception& err);
    void HandleMemoryLimitException(const NKikimr::TMemoryLimitExceededException&);
    void HandlePurecalcMemoryException(const NYql::NPureCalc::TMemoryException&);

    void SendStatistics();
    bool CheckNewClient(TEvRowDispatcher::TEvStartSession::TPtr& ev);
    TMaybe<ui64> GetOffset(const NRowDispatcherProto::TEvStartSession& settings);
    void SendSessionError(TActorId readActorId, TStatus status, bool isFatalError, ui64 generation);
    void RestartSessionIfOldestClient(const TClientsInfo& info);
    void RefreshParsers();

private:
    STRICT_STFUNC_EXC(StateFunc,
        hFunc(NMessageStream::TEvExecuteMessageStreamCallback, Handle);
        hFunc(TEvPrivate::TEvResumeWork, Handle);
        hFunc(TEvents::TEvWakeup, Handle);
        hFunc(TEvPrivate::TEvPqEventsReady, Handle);
        hFunc(TEvRowDispatcher::TEvRefreshParser, Handle);
        hFunc(TEvPrivate::TEvCreateSession, Handle);
        hFunc(TEvPrivate::TEvSendStatistic, Handle);
        hFunc(TEvPrivate::TEvReconnectSession, Handle);
        hFunc(TEvPrivate::TEvGetEventByTimerEvent, Handle);
        hFunc(TEvRowDispatcher::TEvGetNextBatch, Handle);
        hFunc(TEvRowDispatcher::TEvStartSession, Handle);
        cFunc(TEvents::TEvPoisonPill::EventType, PassAway);
        hFunc(TEvRowDispatcher::TEvStopSession, Handle);,
        ExceptionFunc(NKikimr::TMemoryLimitExceededException, HandleMemoryLimitException)
        ExceptionFunc(NYql::NPureCalc::TMemoryException, HandlePurecalcMemoryException)
        ExceptionFunc(std::exception, HandleException)
    )

    STRICT_STFUNC_EXC(ErrorState,
        cFunc(TEvents::TEvPoisonPill::EventType, PassAway);
        hFunc(NMessageStream::TEvExecuteMessageStreamCallback, Handle);
        hFunc(TEvPrivate::TEvResumeWork, Handle);
        hFunc(TEvents::TEvWakeup, Handle);
        IgnoreFunc(TEvPrivate::TEvPqEventsReady);
        IgnoreFunc(TEvRowDispatcher::TEvRefreshParser);
        IgnoreFunc(TEvPrivate::TEvCreateSession);
        IgnoreFunc(TEvRowDispatcher::TEvGetNextBatch);
        hFunc(TEvRowDispatcher::TEvStartSession, HandleError);
        IgnoreFunc(TEvRowDispatcher::TEvStopSession);
        IgnoreFunc(TEvPrivate::TEvSendStatistic);
        IgnoreFunc(TEvPrivate::TEvReconnectSession);
        IgnoreFunc(TEvPrivate::TEvGetEventByTimerEvent);,
        ExceptionFunc(NKikimr::TMemoryLimitExceededException, HandleMemoryLimitException)
        ExceptionFunc(NYql::NPureCalc::TMemoryException, HandlePurecalcMemoryException)
        ExceptionFunc(std::exception, HandleException)
    )
};

TTopicSession::TTopicSession(const TString& readGroup, const TString& topicPath, const TString& endpoint, const TString& database,
    const TRowDispatcherSettings& config, const NKikimr::NMiniKQL::IFunctionRegistry* functionRegistry, TActorId rowDispatcherActorId,
    TActorId compileServiceActorId, ui32 partitionId, NYdb::TDriver driver,
    std::shared_ptr<NYdb::ICredentialsProviderFactory> credentialsProviderFactory, const ::NMonitoring::TDynamicCounterPtr& counters,
    const ::NMonitoring::TDynamicCounterPtr& countersRoot, const NYql::IPqStaticGateway::TPtr& pqGateway, ui64 maxBufferSize,
    bool enableStreamingQueriesCounters, NYql::NDq::IDqSchedulableWorkFactoryPtr workFactory)
    : ReadGroup(readGroup)
    , TopicPath(topicPath)
    , TopicPathPartition(TStringBuilder() << topicPath << "/" << partitionId)
    , Endpoint(endpoint)
    , Database(database)
    , RowDispatcherActorId(rowDispatcherActorId)
    , PartitionId(partitionId)
    , Driver(std::move(driver))
    , PqGateway(pqGateway)
    , CredentialsProviderFactory(credentialsProviderFactory)
    , Config(config)
    , CompileServiceActorId(compileServiceActorId)
    , FunctionRegistry(functionRegistry)
    , BufferSize(maxBufferSize)
    , LogPrefix("TopicSession")
    , CpuQuota(std::move(workFactory))
    , ReadSessionMemory(config.GetMemoryQuotaManager(), "ReadSessionMemory", GetReadGroupSubgroup(counters, topicPath, readGroup))
    , Counters(counters)
    , CountersRoot(countersRoot)
    , EnableStreamingQueriesCounters(enableStreamingQueriesCounters)
{
}

void TTopicSession::Bootstrap() {
    Become(&TTopicSession::StateFunc);
    CpuQuota.RegisterForResume(SelfId());
    Metrics.Init(Counters, TopicPath, ReadGroup, PartitionId, EnableStreamingQueriesCounters);
    LogPrefix = LogPrefix + " " + SelfId().ToString() + " [" + TopicPathPartition + "] ";
    YDB_LOG_INFO("Bootstrap",
        {"logPrefix", LogPrefix},
        {"timeout", Config.GetTimeoutBeforeStartSession()});
    Schedule(TDuration::Seconds(SendStatisticPeriodSec), new TEvPrivate::TEvSendStatistic());
    Schedule(TDuration::Seconds(GetEventByTimerPeriodSec), new TEvPrivate::TEvGetEventByTimerEvent());
}

void TTopicSession::PassAway() {
    YDB_LOG_INFO("PassAway",
        {"logPrefix", LogPrefix});
    StopReadSession();
    for (const auto& [actorId, clientInfo] : Clients) {
        clientInfo->Detach();
        if (const auto formatIt = FormatHandlers.find(clientInfo->HandlerSettings); formatIt != FormatHandlers.end()) {
            formatIt->second->RemoveClient(clientInfo->GetClientId());
        }
    }
    FormatHandlers.clear();
    TBase::PassAway();
}

void TTopicSession::SubscribeOnNextEvent(bool checkIsWaitingEvents) {
    if (!ReadSession || (checkIsWaitingEvents && IsWaitingEvents)) {
        YDB_LOG_TRACE("Skip SubscribeOnNextEvent",
            {"logPrefix", LogPrefix},
            {"hasReadSession", (ReadSession ? "true" : "false")},
            {"isWaitingEvents", IsWaitingEvents});
        return;
    }

    if (Config.GetMaxSessionUsedMemory() && QueuedBytes > Config.GetMaxSessionUsedMemory()) {
        YDB_LOG_TRACE("Too much used memory bytes, skip subscribing to WaitEvent()",
            {"logPrefix", LogPrefix},
            {"queuedBytes", QueuedBytes});
        return;
    }

    YDB_LOG_TRACE("SubscribeOnNextEvent",
        {"logPrefix", LogPrefix});
    IsWaitingEvents = true;
    Metrics.InFlySubscribe->Set(1);
    TActorSystem* actorSystem = TActivationContext::ActorSystem();
    WaitEventStartedAt = TInstant::Now();
    ReadSession->WaitEvent().Subscribe([actorSystem, selfId = SelfId()](const auto&) {
        actorSystem->Send(selfId, new TEvPrivate::TEvPqEventsReady());
    });
}

NYdb::NTopic::TTopicClientSettings TTopicSession::GetTopicClientSettings(bool useSsl, bool useActorSystemThreads) {
    auto opts = PqGateway->GetTopicClientSettings();

    if (useActorSystemThreads || CpuQuota.HasWork()) {
        SetupTopicClientSettings(ActorContext().ActorSystem(), SelfId(), opts);
    }

    opts.Database(Database)
        .DiscoveryEndpoint(Endpoint)
        .SslCredentials(NYdb::TSslCredentials(useSsl))
        .CredentialsProviderFactory(CredentialsProviderFactory);

    return opts;
}

IMessageStreamClient& TTopicSession::GetTopicClient(bool useSsl, bool useActorSystemThreads) {
    if (!TopicClient) {
        TopicClient = PqGateway->GetTopicClient(TopicPath, Driver, GetTopicClientSettings(useSsl, useActorSystemThreads));
    }
    return *TopicClient;
}

TInstant TTopicSession::GetMinStartingMessageTimestamp() const {
    auto result = TInstant::Max();
    Y_ENSURE(!Clients.empty());
    for (const auto& [actorId, info] : Clients) {
        ui64 time = info->StartingMessageTimestampMs;
        result = std::min(result, TInstant::MilliSeconds(time));
    }
    return result;
}

TMessageStreamReadSessionSettings TTopicSession::GetReadSessionSettings(const TString& consumerName) const {
    TInstant minTime = GetMinStartingMessageTimestamp();
    YDB_LOG_INFO("Create topic session",
        {"logPrefix", LogPrefix},
        {"topicPathPartition", TopicPathPartition},
        {"minTime", minTime},
        {"bufferSize", BufferSize},
        {"consumerMode", Config.GetConsumerMode()});

    TMessageStreamReadSessionSettings settings;
    settings.PartitionIds = { TMessageStreamPartitionId{ PartitionId } };
    settings.ReadFromWriteTime = minTime;
    settings.RequireWriteTime = true;
    settings.MaxMemoryUsageBytes = BufferSize;
    settings.TraceId = LogPrefix;
    settings.AutoPartitioningSupport = true;
    settings.Retry = TMessageStreamRetrySettings{
        .MinDelay = TDuration::MilliSeconds(500),
        .MinLongRetryDelay = TDuration::Seconds(5),
        .MaxDelay = TDuration::Seconds(20),
        .MaxRetries = 100,
        .MaxTime = TDuration::Seconds(120),
        .ScaleFactor = 2.0,
        .RetryAuthenticationErrors = true,
    };

    if (Config.GetConsumerMode() == TRowDispatcherSettings::EConsumerMode::Without ||
        (Config.GetConsumerMode() == TRowDispatcherSettings::EConsumerMode::Auto && !consumerName)) {
        settings.Consumer.reset();
    } else {
        settings.Consumer = consumerName;
    }

    return settings;
}

void TTopicSession::CreateTopicSession() {
    if (Clients.empty()) {
        return;
    }

    if (!ReadSession) {
        // Use any sourceParams.
        const auto& client = Clients.begin()->second;
        ReadSessionMemory.Reserve(BufferSize);
        ReadSession =
            GetTopicClient(client->UseSsl, client->UseActorSystemThreads).CreateReadSession(GetReadSessionSettings(client->ConsumerName));
        StartingMessageTimestamp = GetMinStartingMessageTimestamp();
        SubscribeOnNextEvent();
    }

    if (!InflightReconnect && !Clients.empty()) {
        // Use any sourceParams.
        ReconnectPeriod = Clients.begin()->second->ReconnectPeriod;
        if (ReconnectPeriod != TDuration::Zero()) {
            YDB_LOG_INFO("ReconnectPeriod",
                {"logPrefix", LogPrefix},
                {"reconnectPeriod", ReconnectPeriod});
            Metrics.ReconnectRate->Inc();
            Schedule(ReconnectPeriod, new TEvPrivate::TEvReconnectSession());
            InflightReconnect = true;
        }
    }
}

void TTopicSession::QueueWork(std::function<void()> work) {
    if (!CpuQuota.HasWork()) {
        work();
        return;
    }
    PendingWork.push(std::move(work));
    if (PendingWork.size() == 1) {
        ExecuteNextWork();
    }
}

void TTopicSession::ExecuteNextWork() {
    const auto delay = CpuQuota.Execute([this] {
        auto work = std::move(PendingWork.front());
        PendingWork.pop();
        if (!PendingWork.empty()) {
            Send(SelfId(), new TEvPrivate::TEvResumeWork(++ResumeGeneration));
        }
        work();
    });
    if (delay) {
        Schedule(*delay, new TEvPrivate::TEvResumeWork(++ResumeGeneration));
    }
}

void TTopicSession::Handle(TEvRowDispatcher::TEvRefreshParser::TPtr& ev) {
    QueueWork([this, settings = ITopicFormatHandler::TSettings{ ev->Get()->ParsingFormat }, sender = ev->Sender] {
        // The last client may have left and a new handler for this format may already exist.
        const auto it = FormatHandlers.find(settings);
        if (it != FormatHandlers.end() && it->second->GetSelfId() == sender) {
            it->second->TimedRefresh();
        }
    });
}

void TTopicSession::Handle(NMessageStream::TEvExecuteMessageStreamCallback::TPtr& ev) {
    QueueWork(std::move(ev->Get()->Function));
}

void TTopicSession::Handle(TEvPrivate::TEvResumeWork::TPtr& ev) {
    if (ev->Get()->Generation == ResumeGeneration) {
        CpuQuota.NotifyResumed(false);
        ExecuteNextWork();
    }
}

void TTopicSession::Handle(TEvents::TEvWakeup::TPtr& ev) {
    if (CpuQuota.IsWaiting() && NKikimr::NKqp::NScheduler::TSchedulableTask::IsResumeEvent(ev)) {
        // Invalidate the timer for this wait before admitting another unit of work.
        ++ResumeGeneration;
        CpuQuota.NotifyResumed(true);
        ExecuteNextWork();
    }
}

void TTopicSession::Handle(TEvPrivate::TEvPqEventsReady::TPtr&) {
    YDB_LOG_TRACE("TEvPqEventsReady",
        {"logPrefix", LogPrefix});
    Metrics.InFlySubscribe->Set(0);
    auto waitEventDurationMs = (TInstant::Now() - WaitEventStartedAt).MilliSeconds();
    Metrics.WaitEventTimeMs->Collect(waitEventDurationMs);
    QueueWork([this] {
        IsWaitingEvents = false;
        if (!ErrorStatus) {
            HandleNewEvents();
            SubscribeOnNextEvent();
        }
    });
}

void TTopicSession::Handle(TEvPrivate::TEvCreateSession::TPtr&) {
    CreateSessionScheduled = false;
    CreateTopicSession();
}

void TTopicSession::Handle(TEvPrivate::TEvReconnectSession::TPtr&) {
    Metrics.ReconnectRate->Inc();
    Schedule(ReconnectPeriod, new TEvPrivate::TEvReconnectSession());
    if (Clients.empty()) {
        return;
    }
    StartingMessageTimestamp = GetMinStartingMessageTimestamp();
    YDB_LOG_DEBUG("Reconnect topic session",
        {"logPrefix", LogPrefix},
        {"topicPathPartition", TopicPathPartition},
        {"startingMessageTimestamp", StartingMessageTimestamp},
        {"bufferSize", BufferSize},
        {"consumerMode", Config.GetConsumerMode()});
    RefreshParsers();
    StopReadSession();
    CreateTopicSession();
}

void TTopicSession::Handle(TEvRowDispatcher::TEvGetNextBatch::TPtr& ev) {
    YDB_LOG_TRACE("TEvGetNextBatch",
        {"logPrefix", LogPrefix},
        {"sender", ev->Sender});
    Metrics.InFlyAsyncInputData->Set(0);

    const auto it = Clients.find(ev->Sender);
    if (it == Clients.end()) {
        YDB_LOG_ERROR("TEvGetNextBatch, got wrong client",
            {"logPrefix", LogPrefix},
            {"sender", ev->Sender});
        return;
    }

    it->second->InFlightMemory.Resize(0);
    SendData(*it->second);
    SubscribeOnNextEvent();
}

bool TTopicSession::HandleNewEvents() {
    ui64 handledEventsSize = 0;
    bool readSomething = false;

    for (ui64 i = 0; i < MaxHandledEventsCount; ++i) {
        if (!ReadSession) {
            return false;
        }
        if (Config.GetMaxSessionUsedMemory() && QueuedBytes > Config.GetMaxSessionUsedMemory()) {
            YDB_LOG_TRACE("Too much used memory bytes, stop reading from yds",
                {"logPrefix", LogPrefix},
                {"queuedBytes", QueuedBytes});
            break;
        }
        auto events = ReadSession->GetEvents({ .Block = false, .MaxEventsCount = 1 });
        if (events.empty()) {
            break;
        }
        readSomething = true;

        try {
            std::visit(TTopicEventProcessor{ *this, LogPrefix, handledEventsSize }, events.front());
        } catch (const TDecompressionException& e) {
            ThrowFatalError(TStatus::Fail(EStatusId::INTERNAL_ERROR, e.what()));
        }
        // A scheduled read admits one SDK event, including all synchronous ParseRecords calls.
        if (CpuQuota.HasWork() || handledEventsSize >= MaxHandledEventsSize) {
            break;
        }
    }
    return readSomething;
}

void TTopicSession::CloseTopicSession() {
    if (!ReadSession) {
        return;
    }
    YDB_LOG_DEBUG("Close session",
        {"logPrefix", LogPrefix});
    ReadSession->Close();
    ReadSession.reset();
}

void TTopicSession::TTopicEventProcessor::operator()(TMessageStreamDataEvent& event) {
    ui64 dataSize = 0;
    auto& records = event.Records;

    for (const auto& record : records) {
        if (!record.WriteTime) {
            ythrow TMessageStreamException(EMessageStreamStatus::Unsupported) << "Row dispatcher requires backend message write time";
        }
    }

    bool hasOldRecords = false;
    auto it = records.begin();
    for (; it != records.end(); ++it) {
        if (*it->WriteTime >= Self.StartingMessageTimestamp) {
            break;
        }
        hasOldRecords = true;
    }

    if (hasOldRecords) {
        YDB_LOG_TRACE("Skip data",
            {"logPrefix", LogPrefix},
            {"startingMessageTimestamp", Self.StartingMessageTimestamp},
            {"writeTime", *records.begin()->WriteTime});
        Self.LastMessageOffset = std::prev(it)->Id.Offset;
        records.erase(records.begin(), it);
    }

    for (const auto& record : records) {
        if (record.DecompressionError) {
            throw TDecompressionException(record.Id.Offset, *record.DecompressionError);
        }
        if (!record.Data) {
            ythrow TMessageStreamException(EMessageStreamStatus::Unsupported) << "Row dispatcher does not support null message payloads";
        }
        YDB_LOG_TRACE("Data received",
            {"logPrefix", LogPrefix},
            {"offset", record.Id.Offset},
            {"dataSize", record.Data->size()});
        dataSize += record.Data->size();
        Self.LastMessageOffset = record.Id.Offset;
    }

    Self.Statistics.Add(dataSize, records.size());
    Self.Metrics.SessionDataRate->Add(dataSize);
    Self.Metrics.AllSessionsDataRate->Add(dataSize);
    DataReceivedEventSize += dataSize;
    Self.SendToParsing(records);
}

void TTopicSession::TTopicEventProcessor::operator()(TMessageStreamSessionClosedEvent& ev) {
    const TString message = TStringBuilder() << "Read session to topic \"" << Self.TopicPathPartition << "\" was closed";
    YDB_LOG_DEBUG("Dump close session event",
        {"logPrefix", LogPrefix},
        {"message", message},
        {"error", ev.Issues.ToOneLineString()});

    const auto dqStatus = StreamStatusToDqStatus(ev.Status);
    auto failed = ev.Issues ? TStatus::Fail(dqStatus, ev.Issues) : TStatus::Fail(dqStatus, message);
    Self.ThrowFatalError(failed.AddParentIssue(message));
}

void TTopicSession::TTopicEventProcessor::operator()(TMessageStreamPartitionStartRequestedEvent& event) {
    if (!event.EndOffset) {
        ythrow TMessageStreamException(EMessageStreamStatus::Unsupported) << "PQ reader requires a partition end offset";
    }
    const auto endOffset = *event.EndOffset;
    YDB_LOG_DEBUG("StartPartitionSessionEvent received",
        {"logPrefix", LogPrefix});

    std::optional<ui64> minOffset;
    for (const auto& [_, info] : Self.Clients) {
        if (info->NextMessageOffset && *info->NextMessageOffset > endOffset) {
            Self.ThrowFatalError(TStatus::Fail(EStatusId::BAD_REQUEST,
                TStringBuilder() << "Requested offsets do not exist in the topic \"" << Self.TopicPath << "\": offset "
                                 << *info->NextMessageOffset << " for partition " << Self.PartitionId << " exceeds the end offset " << endOffset
                                 << ". The topic may have been recreated. Recreate or restart the streaming query \"" << info->QueryId
                                 << "\"."));
            return;
        }
        if (!minOffset || (info->NextMessageOffset && *info->NextMessageOffset < *minOffset)) {
            minOffset = info->NextMessageOffset;
        }
    }
    YDB_LOG_DEBUG("Confirm StartPartitionSession",
        {"logPrefix", LogPrefix},
        {"minOffset", minOffset});
    event.PartitionControl->ConfirmStart(minOffset, std::nullopt);
    if (minOffset) {
        // ensure we restart session if new client wants earlier offset
        Self.LastMessageOffset = std::max(*minOffset, ui64{ 1 }) - 1;
        // max() is for corner case of zero offset; in this case, every new client
        // with offset 0 will just (unnecessarily) restart session
    }
}

void TTopicSession::TTopicEventProcessor::operator()(TMessageStreamPartitionStopRequestedEvent& event) {
    YDB_LOG_DEBUG("StopPartitionSessionEvent received",
        {"logPrefix", LogPrefix},
        {"sessionId", Self.GetSessionId()});
    event.PartitionControl->ConfirmStop();
}

void TTopicSession::TTopicEventProcessor::operator()(TMessageStreamPartitionExhaustedEvent& /*event*/) {
    YDB_LOG_WARN("TEndPartitionSessionEvent",
        {"logPrefix", LogPrefix});

    Self.ThrowFatalError(
        TStatus::Fail(EStatusId::SCHEME_ERROR, TStringBuilder() << "Topic (" << Self.TopicPath << ") with auto partitioning is not supported."));
}

void TTopicSession::TTopicEventProcessor::operator()(TMessageStreamPartitionClosedEvent& /*event*/) {
    YDB_LOG_WARN("TPartitionSessionClosedEvent",
        {"logPrefix", LogPrefix});
}

TString TTopicSession::GetSessionId() const {
    return ReadSession ? TString{ ReadSession->GetSessionId() } : TString{ "empty" };
}

void TTopicSession::SendToParsing(const std::vector<TMessageStreamRecord>& records) {
    YDB_LOG_TRACE("SendToParsing",
        {"logPrefix", LogPrefix},
        {"messages", records.size()});
    for (const auto& [_, formatHandler] : FormatHandlers) {
        if (formatHandler->HasClients()) {
            formatHandler->ParseRecords(records);
        }
    }
}

void TTopicSession::SendData(TClientsInfo& info) {
    TQueue<TDataBatch> buffer;
    bool hasMoreData = false;
    if (const auto formatIt = FormatHandlers.find(info.HandlerSettings); formatIt != FormatHandlers.end()) {
        buffer = formatIt->second->ExtractClientData(info.GetClientId(), MAX_BATCH_SIZE);
        hasMoreData = formatIt->second->HasClientData(info.GetClientId());
    }

    info.DataArrivedSent = false;
    if (buffer.empty()) {
        YDB_LOG_TRACE("Buffer empty",
            {"logPrefix", LogPrefix});
    }

    if (!info.NextMessageOffset) {
        YDB_LOG_ERROR("Try SendData() without NextMessageOffset",
            {"logPrefix", LogPrefix},
            {"readActorId", info.ReadActorId},
            {"queuedBytes", info.QueuedBytes},
            {"dataArrivedSent", info.DataArrivedSent});
        return;
    }

    auto event = std::make_unique<TEvRowDispatcher::TEvMessageBatch>();
    event->Record.SetPartitionId(PartitionId);
    event->ReadActorId = info.ReadActorId;

    ui64 memorySize = 0;
    ui64 eventsSize = 0;
    ui64 queuedBytes = 0;
    while (!buffer.empty()) {
        auto [serializedData, offsets, watermark, totalSize, rows, batchDataSize] = std::move(buffer.front());
        Y_ENSURE(!offsets.empty(), "Expected non empty message batch");
        buffer.pop();

        memorySize += totalSize;
        eventsSize += rows;
        queuedBytes += batchDataSize;

        event->Record.SetNextMessageOffset(offsets.back() + 1);
        auto* message = event->Record.AddMessages();
        message->SetPayloadId(event->AddPayload(std::move(serializedData)));
        message->MutableOffsets()->Assign(offsets.begin(), offsets.end());
        if (watermark) {
            message->AddWatermarksUs(watermark->MicroSeconds());
        }
    }

    info.InFlightMemory.Add(memorySize);
    Y_ENSURE(info.QueuedRows >= eventsSize && info.QueuedBytes >= queuedBytes);
    info.QueuedRows -= eventsSize;
    info.QueuedBytes -= queuedBytes;
    QueuedBytes -= queuedBytes;
    Metrics.QueuedBytes->Sub(queuedBytes);

    if (!hasMoreData) {
        event->Record.SetNextMessageOffset(*info.NextMessageOffset);
        info.Watermark.Clear();
    }
    YDB_LOG_TRACE("SendData to read actor",
        {"logPrefix", LogPrefix},
        {"readActorId", info.ReadActorId},
        {"messagesSize", event->Record.MessagesSize()});
    info.ProcessedNextMessageOffset = event->Record.GetNextMessageOffset();
    Send(RowDispatcherActorId, event.release(), 0, info.Generation);
    info.FilteredStat.Add(queuedBytes, eventsSize);
    info.FilteredDataRate->Add(queuedBytes);
    SendDataArrived(info);
}

void TTopicSession::StartClientSession(TClientsInfo& info) {
    YDB_LOG_TRACE("StartClientSession",
        {"logPrefix", LogPrefix},
        {"readActorId", info.ReadActorId},
        {"getNextMessageOffset", info.GetNextMessageOffset()});
    if (ReadSession) {
        auto offset = info.GetNextMessageOffset();
        if (offset && offset <= LastMessageOffset) {
            YDB_LOG_INFO("New client has less offset than the last message stop (restart) topic session",
                {"logPrefix", LogPrefix},
                {"offset", offset},
                {"lastMessageOffset", LastMessageOffset});
            Metrics.RestartSessionByOffsets->Inc();
            ++RestartSessionByOffsets;
            info.RestartSessionByOffsetsByQuery->Inc();
            RefreshParsers();
            StopReadSession();
        }
    }

    if (!ReadSession) {
        if (CreateSessionScheduled) {
            return;
        }
        CreateSessionScheduled = true;
        Schedule(Config.GetTimeoutBeforeStartSession(), new TEvPrivate::TEvCreateSession());
    }
}

void TTopicSession::Handle(TEvRowDispatcher::TEvStartSession::TPtr& ev) {
    auto offset = GetOffset(ev->Get()->Record);
    const auto& source = ev->Get()->Record.GetSource();
    YDB_LOG_INFO("New client",
        {"logPrefix", LogPrefix},
        {"sender", ev->Sender},
        {"predicate", source.GetPredicate()},
        {"watermarkExpr", source.GetWatermarkExpr()},
        {"offset", offset});

    if (!CheckNewClient(ev)) {
        return;
    }

    const TString& format = source.GetFormat();
    ITopicFormatHandler::TSettings handlerSettings = { .ParsingFormat = format ? format : "raw" };

    auto clientInfo = Clients
                          .insert({ ev->Sender, MakeIntrusive<TClientsInfo>(*this, LogPrefix, handlerSettings, ev, Counters, ReadGroup, offset,
                                                    EnableStreamingQueriesCounters) })
                          .first->second;
    auto formatIt = FormatHandlers.find(handlerSettings);
    if (formatIt == FormatHandlers.end()) {
        auto config = CreateFormatHandlerConfig(Config, FunctionRegistry, CompileServiceActorId, source.GetSkipJsonErrors());

        auto readGroupSubgroup = GetReadGroupSubgroup(Counters, TopicPath, ReadGroup, &source);

        formatIt =
            FormatHandlers
                .emplace(handlerSettings,
                    CreateTopicFormatHandler(ActorContext(), config, handlerSettings,
                        { .CountersRoot = CountersRoot, .ReadGroupSubgroup = readGroupSubgroup, .CountersSubgroup = Metrics.PartitionGroup }))
                .first;
    }

    if (auto status = formatIt->second->AddClient(clientInfo); status.IsFail()) {
        SendSessionError(clientInfo->ReadActorId, status, false, clientInfo->Generation);
        return;
    }

    ConsumerName = source.GetConsumerName();
    SkipJsonErrors = source.GetSkipJsonErrors();
    SendStatistics();
}

void TTopicSession::HandleError(TEvRowDispatcher::TEvStartSession::TPtr& ev) {
    Y_ENSURE(ErrorStatus, "ErrorStatus should be set in ErrorState");
    SendSessionError(ev->Sender, ErrorStatus.GetRef(), true, ev->Cookie);
}

void TTopicSession::Handle(TEvRowDispatcher::TEvStopSession::TPtr& ev) {
    YDB_LOG_DEBUG("TEvStopSession",
        {"logPrefix", LogPrefix},
        {"sender", ev->Sender},
        {"topicPath", ev->Get()->Record.GetSource().GetTopicPath()},
        {"clientsSize", Clients.size()});

    auto it = Clients.find(ev->Sender);
    if (it == Clients.end()) {
        YDB_LOG_WARN("Ignore TEvStopSession, client not found",
            {"logPrefix", LogPrefix},
            {"sender", ev->Sender});
        return;
    }
    auto& info = *it->second;
    RestartSessionIfOldestClient(info);

    QueuedBytes -= info.QueuedBytes;
    Metrics.QueuedBytes->Sub(info.QueuedBytes);
    info.Detach();
    if (const auto formatIt = FormatHandlers.find(info.HandlerSettings); formatIt != FormatHandlers.end()) {
        formatIt->second->RemoveClient(info.GetClientId());
        if (!formatIt->second->HasClients()) {
            FormatHandlers.erase(formatIt);
        }
    }
    Clients.erase(it);
    if (Clients.empty()) {
        StopReadSession();
    }
    SubscribeOnNextEvent();
}

void TTopicSession::RestartSessionIfOldestClient(const TClientsInfo& info) {
    // if we read historical data (because of this client), then we restart the session.

    if (!ReadSession || !info.NextMessageOffset) {
        return;
    }
    std::optional<ui64> minMessageOffset;
    for (auto& [readActorId, clientPtr] : Clients) {
        if (info.ReadActorId == readActorId || !clientPtr->NextMessageOffset) {
            continue;
        }
        if (!minMessageOffset) {
            minMessageOffset = clientPtr->NextMessageOffset;
            continue;
        }
        minMessageOffset = std::min(minMessageOffset, clientPtr->NextMessageOffset);
    }
    if (!minMessageOffset) {
        return;
    }

    if (info.NextMessageOffset >= minMessageOffset) {
        return;
    }
    YDB_LOG_INFO("Client (on StopSession) has less offset than others clients stop (restart) topic session",
        {"logPrefix", LogPrefix},
        {"nextMessageOffset", info.NextMessageOffset},
        {"minMessageOffset", minMessageOffset});
    Metrics.RestartSessionByOffsets->Inc();
    ++RestartSessionByOffsets;
    info.RestartSessionByOffsetsByQuery->Inc();
    RefreshParsers();
    StopReadSession();

    if (!ReadSession) {
        Schedule(Config.GetTimeoutBeforeStartSession(), new TEvPrivate::TEvCreateSession());
    }
}

void TTopicSession::FatalError(const TStatus& status) {
    YDB_LOG_ERROR("Got fatal error",
        {"logPrefix", LogPrefix},
        {"fatalError", status.GetErrorMessage()});

    for (auto& [readActorId, info] : Clients) {
        info->Detach();
        YDB_LOG_DEBUG("Send TEvSessionError",
            {"logPrefix", LogPrefix},
            {"readActorId", readActorId});
        SendSessionError(readActorId, status, true, info->Generation);
    }
    StopReadSession();
    ErrorStatus = status;
    Become(&TTopicSession::ErrorState);
    FormatHandlers.clear();
}

void TTopicSession::ThrowFatalError(const TStatus& status) {
    FatalError(status);
    ythrow yexception() << "FatalError: " << status.GetErrorMessage();
}

void TTopicSession::SendSessionError(TActorId readActorId, TStatus status, bool isFatalError, ui64 generation) {
    YDB_LOG_WARN("SendSessionError",
        {"logPrefix", LogPrefix},
        {"readActorId", readActorId},
        {"status", status.GetErrorMessage()});
    auto event = std::make_unique<TEvRowDispatcher::TEvSessionError>();
    event->Record.SetStatusCode(status.GetStatus());
    event->Record.SetPartitionId(PartitionId);
    NYql::IssuesToMessage(status.GetErrorDescription(), event->Record.MutableIssues());
    auto& issue = *event->Record.AddIssues();
    issue.set_message(TStringBuilder() << "Topic " << TopicPathPartition);
    issue.set_severity(NYql::TSeverityIds::S_INFO);
    event->ReadActorId = readActorId;
    event->IsFatalError = isFatalError;
    Send(RowDispatcherActorId, event.release(), 0, generation);
}

void TTopicSession::StopReadSession() {
    if (ReadSession) {
        YDB_LOG_DEBUG("Close read session",
            {"logPrefix", LogPrefix});
        ReadSession->Close();
        ReadSession.reset();
    }
    TopicClient.reset();
}

void TTopicSession::SendDataArrived(TClientsInfo& info) {
    if ((!info.QueuedBytes && !info.Watermark) || info.DataArrivedSent) {
        return;
    }
    info.DataArrivedSent = true;
    YDB_LOG_TRACE("Send TEvNewDataArrived",
        {"logPrefix", LogPrefix},
        {"readActorId", info.ReadActorId});
    Metrics.InFlyAsyncInputData->Set(1);
    auto event = std::make_unique<TEvRowDispatcher::TEvNewDataArrived>();
    event->Record.SetPartitionId(PartitionId);
    event->ReadActorId = info.ReadActorId;
    Send(RowDispatcherActorId, event.release(), 0, info.Generation);
}

void TTopicSession::HandleMemoryLimitException(const NKikimr::TMemoryLimitExceededException& error) {
    if (CurrentStateFunc() != &TThis::ErrorState) {
        FatalError(TStatus::Fail(EStatusId::OVERLOADED, GetMemoryLimitExceededMessage(error)));
    }
}

void TTopicSession::HandlePurecalcMemoryException(const NYql::NPureCalc::TMemoryException& error) {
    if (CurrentStateFunc() != &TThis::ErrorState) {
        FatalError(TStatus::Fail(EStatusId::OVERLOADED, GetMemoryLimitExceededMessage(error)));
    }
}

void TTopicSession::HandleException(const std::exception& e) {
    if (CurrentStateFunc() == &TThis::ErrorState) {
        return;
    }
    FatalError(TStatus::Fail(EStatusId::INTERNAL_ERROR, TStringBuilder() << "Session error, got unexpected exception: " << e.what()));
}

void TTopicSession::SendStatistics() {
    YDB_LOG_TRACE("SendStatistics",
        {"logPrefix", LogPrefix});
    TTopicSessionStatistic sessionStatistic;
    auto& commonStatistic = sessionStatistic.Common;
    commonStatistic.QueuedBytes = QueuedBytes;
    commonStatistic.RestartSessionByOffsets = RestartSessionByOffsets;
    commonStatistic.ReadBytes = Statistics.Bytes;
    commonStatistic.ReadEvents = Statistics.Events;
    commonStatistic.LastReadedOffset = LastMessageOffset;

    sessionStatistic.SessionKey = TTopicSessionParams{ ReadGroup, Endpoint, Database, TopicPath, PartitionId };
    sessionStatistic.Clients.reserve(Clients.size());
    for (const auto& [readActorId, infoPtr] : Clients) {
        auto& info = *infoPtr;
        TTopicSessionClientStatistic clientStatistic;
        clientStatistic.PartitionId = PartitionId;
        clientStatistic.ReadActorId = readActorId;
        clientStatistic.Generation = info.Generation;
        clientStatistic.QueuedRows = info.QueuedRows;
        clientStatistic.QueuedBytes = info.QueuedBytes;
        clientStatistic.Offset = info.ProcessedNextMessageOffset;
        clientStatistic.FilteredBytes = info.FilteredStat.Bytes;
        clientStatistic.FilteredRows = info.FilteredStat.Events;
        clientStatistic.ReadBytes = Statistics.Bytes;
        clientStatistic.IsWaiting = LastMessageOffset + 1 < info.NextMessageOffset.value_or(0);
        clientStatistic.ReadLagMessages = info.NextMessageOffset.value_or(0) - LastMessageOffset - 1;
        clientStatistic.InitialOffset = info.InitialOffset;
        info.FilteredStat.Clear();
        sessionStatistic.Clients.emplace_back(std::move(clientStatistic));
    }

    commonStatistic.FormatHandlers.reserve(FormatHandlers.size());
    for (const auto& [settings, handler] : FormatHandlers) {
        commonStatistic.FormatHandlers.emplace(settings.ParsingFormat, handler->GetStatistics());
    }

    auto event = std::make_unique<TEvRowDispatcher::TEvSessionStatistic>(sessionStatistic);
    Send(RowDispatcherActorId, event.release());
    Statistics.Clear();
}

void TTopicSession::Handle(TEvPrivate::TEvSendStatistic::TPtr&) {
    SendStatistics();
    Schedule(TDuration::Seconds(SendStatisticPeriodSec), new TEvPrivate::TEvSendStatistic());
}

void TTopicSession::Handle(TEvPrivate::TEvGetEventByTimerEvent::TPtr&) {
    YDB_LOG_TRACE("TEvGetEventByTimerEvent",
        {"logPrefix", LogPrefix});
    // Workaround for a partition reading bug:
    // In some cases, the partition may stop delivering new events due to missed notifications or lost subscriptions,
    // causing the session to stall and not receive further data. To address this, we periodically schedule a timer event
    // (TEvGetEventByTimerEvent) that explicitly triggers reading of new events from the partition. If new data is found,
    // and the session is waiting for events, we re-subscribe to ensure continuous data flow. This timer-based approach
    // helps to recover from situations where the normal event-driven mechanism fails to deliver new data.
    Schedule(TDuration::Seconds(GetEventByTimerPeriodSec), new TEvPrivate::TEvGetEventByTimerEvent());
    if (ReadSession && !TimerReadPending) {
        TimerReadPending = true;
        QueueWork([this] {
            TimerReadPending = false;
            if (!ErrorStatus && HandleNewEvents() && IsWaitingEvents) {
                SubscribeOnNextEvent(false);
            }
        });
    }
}

bool TTopicSession::CheckNewClient(TEvRowDispatcher::TEvStartSession::TPtr& ev) {
    auto it = Clients.find(ev->Sender);
    if (it != Clients.end()) {
        YDB_LOG_ERROR("Such a client already exists",
            {"logPrefix", LogPrefix});
        SendSessionError(ev->Sender, TStatus::Fail(EStatusId::INTERNAL_ERROR,
                                         TStringBuilder() << "Client with id " << ev->Sender << " already exists"), false, ev->Cookie);
        return false;
    }

    const auto& source = ev->Get()->Record.GetSource();
    if (Config.GetConsumerMode() != TRowDispatcherSettings::EConsumerMode::Without && ConsumerName && ConsumerName != source.GetConsumerName()) {
        YDB_LOG_INFO("Send error due to unexpected different consumer",
            {"logPrefix", LogPrefix},
            {"consumerName", ConsumerName},
            {"sourceConsumerName", source.GetConsumerName()});
        SendSessionError(ev->Sender,
            TStatus::Fail(EStatusId::PRECONDITION_FAILED,
                TStringBuilder() << "Use the same consumer in all queries via RD (current consumer " << ConsumerName << ")"), false, ev->Cookie);
        return false;
    }

    if (SkipJsonErrors && SkipJsonErrors != source.GetSkipJsonErrors()) {
        YDB_LOG_INFO("Send error due to unexpected different skip json errors mode",
            {"logPrefix", LogPrefix},
            {"skipJsonErrors", SkipJsonErrors},
            {"sourceSkipJsonErrors", source.GetSkipJsonErrors()});
        SendSessionError(ev->Sender,
            TStatus::Fail(EStatusId::PRECONDITION_FAILED,
                TStringBuilder() << "Use the same skip json errors settings in all queries via RD (current mode " << SkipJsonErrors << ")"),
            false, ev->Cookie);
        return false;
    }
    return true;
}

TMaybe<ui64> TTopicSession::GetOffset(const NRowDispatcherProto::TEvStartSession& settings) {
    for (auto p : settings.GetOffsets()) {
        if (p.GetPartitionId() != PartitionId) {
            continue;
        }
        return p.GetOffset();
    }
    return Nothing();
}

void TTopicSession::RefreshParsers() {
    for (const auto& [_, formatHandler] : FormatHandlers) {
        formatHandler->ForceRefresh();
    }
}

}   // anonymous namespace

////////////////////////////////////////////////////////////////////////////////

std::unique_ptr<IActor> NewTopicSession(const TString& readGroup, const TString& topicPath, const TString& endpoint, const TString& database,
    const TRowDispatcherSettings& config, const NKikimr::NMiniKQL::IFunctionRegistry* functionRegistry, TActorId rowDispatcherActorId,
    TActorId compileServiceActorId, ui32 partitionId, NYdb::TDriver driver,
    std::shared_ptr<NYdb::ICredentialsProviderFactory> credentialsProviderFactory, const ::NMonitoring::TDynamicCounterPtr& counters,
    const ::NMonitoring::TDynamicCounterPtr& countersRoot, const NYql::IPqStaticGateway::TPtr& pqGateway, ui64 maxBufferSize,
    bool enableStreamingQueriesCounters, NYql::NDq::IDqSchedulableWorkFactoryPtr workFactory) {
    return std::unique_ptr<IActor>(new TTopicSession(readGroup, topicPath, endpoint, database, config, functionRegistry, rowDispatcherActorId,
        compileServiceActorId, partitionId, std::move(driver), credentialsProviderFactory, counters, countersRoot, pqGateway, maxBufferSize,
        enableStreamingQueriesCounters, std::move(workFactory)));
}

}   // namespace NFq
