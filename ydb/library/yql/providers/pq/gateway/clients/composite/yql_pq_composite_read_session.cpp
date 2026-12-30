#include "yql_pq_composite_read_session.h"

#include <ydb/library/accessor/accessor.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/services/services.pb.h>
#include <ydb/library/signals/signal_utils.h>
#include <ydb/library/yql/providers/pq/common/events.h>
#include <ydb/library/yverify_stream/yverify_stream.h>

#include <library/cpp/protobuf/interop/cast.h>
#include <library/cpp/threading/future/core/future.h>
#include <library/cpp/threading/future/wait/wait.h>
#include <util/generic/guid.h>

#include <exception>
#include <ranges>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::KQP_COMPUTE

namespace NYql {

namespace {

using namespace NActors;
using namespace NKikimr::NOlap::NCounters;

class ICompositeTopicReadSessionControlImpl: public ICompositeTopicReadSessionControl {
public:
    using TPtr = std::weak_ptr<ICompositeTopicReadSessionControlImpl>;

    virtual void AdvanceExternalTime(TInstant readTime) = 0;

    virtual TInstant GetReadTime() = 0;

    virtual NThreading::TFuture<void> SubscribeOnUpdate() = 0;
};

class TDqPqReadBalancerActor final: public NActors::TActorWithExceptionHandler<TActorBootstrapped<TDqPqReadBalancerActor>> {
    static constexpr TDuration WAKEUP_PERIOD = TDuration::Seconds(1);
    static constexpr TDuration REPORT_MIN_DELTA = TDuration::Seconds(1);
    static constexpr TDuration HANGING_CHECK_PERIOD = TDuration::Minutes(1);

    enum class EWakeup {
        Periodic,
        SubscribeOnUpdate,
    };

    class TMetrics {
    public:
        TMetrics(const TCompositeTopicReadSessionSettings& settings)
            : Counters(settings.Counters)
            , ReadTimeDelta(Counters->GetCounter("DistributedReadSession/ReadTimeDeltaMs"))
            , InternalWakeupRate(Counters->GetCounter("DistributedReadSession/InternalWakeupRate", /* derivative */ true))
            , ExternalWakeupRate(Counters->GetCounter("DistributedReadSession/ExternalWakeupRate", /* derivative */ true))
            , UnregisteredPartitionsCount(
                  Counters->GetCounter("DistributedReadSession/ExternalCounter/UnregisteredPartitions"), settings.AmountPartitionsCount)
            , UnregisteredPartitionsCountUpdateRate(
                  Counters->GetCounter("DistributedReadSession/ExternalCounter/UnregisteredPartitionsUpdateRate", /* derivative */ true))
            , ExternalReadTime(Counters->GetCounter("DistributedReadSession/ExternalCounter/ReadTimeUtc"))
            ,
            ExternalReadTimeUpdateRate(Counters->GetCounter("DistributedReadSession/ExternalCounter/ReadTimeUpdateRate", /* derivative */ true))
        {
        }

        void UpdatePendingPartitionsCount(i64 value) {
            UnregisteredPartitionsCount.Set(value);
            UnregisteredPartitionsCountUpdateRate->Inc();
        }

        void UpdateExternalReadTime(TInstant value) {
            ExternalReadTime.Set(value.MilliSeconds());
            ExternalReadTimeUpdateRate->Inc();
        }

        const NMonitoring::TDynamicCounterPtr Counters;
        TIntCounter ReadTimeDelta;
        const NMonitoring::TDynamicCounters::TCounterPtr InternalWakeupRate;
        const NMonitoring::TDynamicCounters::TCounterPtr ExternalWakeupRate;

    private:
        TIntCounter UnregisteredPartitionsCount;
        const NMonitoring::TDynamicCounters::TCounterPtr UnregisteredPartitionsCountUpdateRate;
        TIntCounter ExternalReadTime;
        const NMonitoring::TDynamicCounters::TCounterPtr ExternalReadTimeUpdateRate;
    };

    class TValueReporter {
        class TMetrics {
        public:
            TMetrics(const TString& name, const TDqPqReadBalancerActor::TMetrics& metrics)
                : ReportValue(metrics.Counters->GetCounter(TStringBuilder() << "DistributedReadSession/LocalCounter/" << name))
                , ReportRate(metrics.Counters->GetCounter(
                      TStringBuilder() << "DistributedReadSession/LocalCounter/" << name << "UpdateRate", /* derivative */ true))
            {
            }

            void SetValue(i64 value) {
                ReportValue.Set(value);
                ReportRate->Inc();
            }

        private:
            TIntCounter ReportValue;
            const NMonitoring::TDynamicCounters::TCounterPtr ReportRate;
        };

    public:
        ~TValueReporter() {
            if (ActorSystem) {
                LastValue.ClearAction();
                ActorSystem->Send(std::make_unique<IEventHandle>(
                    AggregatorActor, SelfId, new NDq::TPqInfoAggregationActorEvents::TEvUpdateCounter(LastValue)));
            }
        }

        TString GetId() const {
            return LastValue.GetCounterId();
        }

        void SetActorSystem(const TActorContext& ctx) {
            ActorSystem = ctx.ActorSystem();
            SelfId = ctx.SelfID;
        }

        void MaybeFlush(bool force = false) {
            MaybeUpdate(GetValue(), force);
        }

        void MaybeUpdate(i64 newValue, bool force = false) {
            const auto now = TInstant::Now();
            if (!force && now - LastSendAt < UpdatePeriod && std::abs(newValue - GetValue()) < UpdateDeltaThreshold) {
                return;
            }

            Metrics.SetValue(newValue);
            LastSendAt = now;
            SetValue(newValue);
            LastValue.SetSeqNo(LastValue.GetSeqNo() + 1);

            Y_VALIDATE(ActorSystem, "ActorSystem is null");
            ActorSystem->Send(
                std::make_unique<IEventHandle>(AggregatorActor, SelfId, new NDq::TPqInfoAggregationActorEvents::TEvUpdateCounter(LastValue)));
        }

        static TValueReporter ReadTimeValue(
            const TDqPqReadBalancerActor::TMetrics& metrics, const TCompositeTopicReadSessionSettings& settings) {
            NPq::NProto::TEvDqPqUpdateCounterValue value;

            value.SetCounterId(BuildCounterName(settings.InputIndex, "read_time"));
            value.SetAggMin(0);

            auto& aggSettings = *value.MutableSettings();
            aggSettings.SetScalarAggDeltaThreshold(REPORT_MIN_DELTA.MilliSeconds());
            *aggSettings.MutableReportPeriod() = NProtoInterop::CastToProto(WAKEUP_PERIOD);

            return TValueReporter("ReadTimeUtc", metrics, settings.AggregatorActor, std::move(value));
        }

        static TValueReporter PendingPartitionsCountValue(
            const TDqPqReadBalancerActor::TMetrics& metrics, const TCompositeTopicReadSessionSettings& settings) {
            NPq::NProto::TEvDqPqUpdateCounterValue value;

            value.SetCounterId(BuildCounterName(settings.InputIndex, "partition_counter"));
            value.SetAggSum(settings.BaseSettings.PartitionIds.size());

            auto& aggSettings = *value.MutableSettings();
            aggSettings.SetScalarAggDeltaThreshold(0);
            *aggSettings.MutableReportPeriod() = NProtoInterop::CastToProto(WAKEUP_PERIOD);

            return TValueReporter("UnregisteredPartitions", metrics, settings.AggregatorActor, std::move(value));
        }

    private:
        static TString BuildCounterName(ui64 inputIndex, const TString& counter) {
            return TStringBuilder() << "group=distributed_topic_read_session;input_index=" << inputIndex << ";counter=" << counter;
        }

        TValueReporter(const TString& name, const TDqPqReadBalancerActor::TMetrics& metrics, const TActorId& aggregatorActor,
            NPq::NProto::TEvDqPqUpdateCounterValue&& value)
            : LastValue(std::move(value))
            , UpdatePeriod(NProtoInterop::CastFromProto(LastValue.GetSettings().GetReportPeriod()))
            , UpdateDeltaThreshold(LastValue.GetSettings().GetScalarAggDeltaThreshold())
            , AggregatorActor(aggregatorActor)
            , Metrics(name, metrics)
        {
            Y_VALIDATE(AggregatorActor, "Missing aggregator actor");
        }

        i64 GetValue() {
            switch (LastValue.GetActionCase()) {
                case NPq::NProto::TEvDqPqUpdateCounterValue::ActionCase::kAggMin:
                    return LastValue.GetAggMin();
                case NPq::NProto::TEvDqPqUpdateCounterValue::ActionCase::kAggSum:
                    return LastValue.GetAggSum();
                default:
                    Y_VALIDATE(false, "Unexpected action case: " << static_cast<ui64>(LastValue.GetActionCase()));
            }
        }

        void SetValue(i64 value) {
            switch (LastValue.GetActionCase()) {
                case NPq::NProto::TEvDqPqUpdateCounterValue::ActionCase::kAggMin:
                    LastValue.SetAggMin(value);
                    break;
                case NPq::NProto::TEvDqPqUpdateCounterValue::ActionCase::kAggSum:
                    LastValue.SetAggSum(value);
                    break;
                default:
                    Y_VALIDATE(false, "Unexpected action case: " << static_cast<ui64>(LastValue.GetActionCase()));
            }
        }

        NPq::NProto::TEvDqPqUpdateCounterValue LastValue;
        const TDuration UpdatePeriod;
        const i64 UpdateDeltaThreshold = 0;
        const TActorId AggregatorActor;
        const TActorSystem* ActorSystem = nullptr;
        TActorId SelfId;
        TInstant LastSendAt;
        TMetrics Metrics;
    };

public:
    TDqPqReadBalancerActor(
        ICompositeTopicReadSessionControlImpl::TPtr controller, const TCompositeTopicReadSessionSettings& settings, const TString& topicPath)
        : TxId(settings.TxId)
        , TaskId(settings.TaskId)
        , Cluster(settings.Cluster)
        , TopicPath(topicPath)
        , Controller(std::move(controller))
        , AmountPartitionsCount(settings.AmountPartitionsCount)
        , Metrics(settings)
        , PartitionsCountValue(TValueReporter::PendingPartitionsCountValue(Metrics, settings))
        , ReadTimeValue(TValueReporter::ReadTimeValue(Metrics, settings))
    {
        Y_VALIDATE(Controller.lock(), "Missing controller");
    }

    void Bootstrap() {
        Become(&TThis::StateFunc);

        PartitionsCountValue.SetActorSystem(ActorContext());
        ReadTimeValue.SetActorSystem(ActorContext());
        LogPrefix = TStringBuilder() << "[" << ActorName << "] TxId: " << TxId << ", TaskId: " << TaskId << ", Cluster: " << Cluster
                                     << ", TopicPath: " << TopicPath << ", SelfId: " << SelfId() << ". ";
        YDB_LOG_DEBUG("Start",
            {"logPrefix", LogPrefix},
            {"amountPartitionsCount", AmountPartitionsCount});

        ScheduleWakeup();
        SendValues();
    }

    STRICT_STFUNC(StateFunc,
        hFunc(NDq::TPqInfoAggregationActorEvents::TEvOnAggregateUpdated, Handle);
        hFunc(TEvents::TEvPoison, Handle);
        hFunc(TEvents::TEvWakeup, Handle);
    );

    bool OnUnhandledException(const std::exception& e) final {
        YDB_LOG_ERROR("Unhandled",
            {"logPrefix", LogPrefix},
            {"exception", e.what()});
        return true;
    }

    static constexpr char ActorName[] = "DQ_PQ_READ_BALANCER_ACTOR";

private:
    void Handle(NDq::TPqInfoAggregationActorEvents::TEvOnAggregateUpdated::TPtr& ev) {
        const auto& record = ev->Get()->Record;
        const auto& counterId = record.GetCounterId();
        const auto value = record.GetScalar();
        const ui64 seqNo = record.GetSeqNo();
        YDB_LOG_DEBUG("Received TEvOnAggregateUpdated, from counter seq",
            {"logPrefix", LogPrefix},
            {"#_ev->Sender", ev->Sender},
            {"id", counterId},
            {"no", seqNo},
            {"value", value});

        if (const auto [it, inserted] = ExternalSeqNo.emplace(counterId, seqNo); !inserted) {
            if (it->second > seqNo) {
                YDB_LOG_NOTICE("Ignoring TEvOnAggregateUpdated, seq no is less than current seq no counter seq",
                    {"logPrefix", LogPrefix},
                    {"#_it->second", it->second},
                    {"id", counterId},
                    {"no", seqNo},
                    {"value", value});
                return;
            }

            it->second = seqNo;
        }

        if (counterId == PartitionsCountValue.GetId()) {
            AllPartitionsStarted = value == AmountPartitionsCount;
            Metrics.UpdatePendingPartitionsCount(AmountPartitionsCount - value);
            YDB_LOG_DEBUG("Partitions",
                {"logPrefix", LogPrefix},
                {"started", value},
                {"amountPartitionsCount", AmountPartitionsCount});
        } else if (counterId == ReadTimeValue.GetId()) {
            ExternalReadTime = TInstant::MilliSeconds(value);
            Metrics.UpdateExternalReadTime(*ExternalReadTime);
            YDB_LOG_DEBUG("",
                {"logPrefix", LogPrefix},
                {"externalReadTime", *ExternalReadTime});

            PartitionsCountValue.MaybeFlush(!PartitionCountReported);
            PartitionCountReported = true;
        } else {
            Y_VALIDATE(false, "Unknown counter id: " << counterId);
        }

        if (const auto sharedController = Controller.lock(); sharedController && AllPartitionsStarted) {
            Y_VALIDATE(ExternalReadTime, "ExternalReadTime is not set after all partitions started");
            sharedController->AdvanceExternalTime(*ExternalReadTime);
        }
    }

    void Handle(TEvents::TEvPoison::TPtr&) {
        YDB_LOG_INFO("Received TEvPoison",
            {"logPrefix", LogPrefix});
        PassAway();
    }

    void Handle(TEvents::TEvWakeup::TPtr& ev) {
        const auto tag = ev->Get()->Tag;
        YDB_LOG_TRACE("Received TEvWakeup",
            {"logPrefix", LogPrefix},
            {"tag", tag});

        switch (static_cast<EWakeup>(tag)) {
            case EWakeup::Periodic:
                Metrics.InternalWakeupRate->Inc();
                WakeupScheduled = false;
                break;
            case EWakeup::SubscribeOnUpdate:
                Metrics.ExternalWakeupRate->Inc();
                SubscribedOnUpdate = false;
                break;
        }

        ScheduleWakeup();
        SendValues();
    }

    void ScheduleWakeup() {
        if (!WakeupScheduled) {
            WakeupScheduled = true;
            Schedule(WAKEUP_PERIOD, NActors::NewEvent<TEvents::TEvWakeup>(static_cast<ui64>(EWakeup::Periodic)));
        }

        if (const auto sharedController = Controller.lock(); sharedController && !SubscribedOnUpdate) {
            SubscribedOnUpdate = true;
            sharedController->SubscribeOnUpdate().Subscribe(
                [self = SelfId(), actorSystem = ActorContext().ActorSystem()](const NThreading::TFuture<void>&) {
                    actorSystem->Send(self, NActors::NewEvent<TEvents::TEvWakeup>(static_cast<ui64>(EWakeup::SubscribeOnUpdate)));
                });
        }
    }

    void SendValues() {
        const auto sharedController = Controller.lock();
        if (!sharedController) {
            return;
        }

        const auto readTime = sharedController->GetReadTime();
        YDB_LOG_DEBUG("Send values local",
            {"logPrefix", LogPrefix},
            {"readTime", readTime},
            {"partitionCountReported", PartitionCountReported},
            {"allPartitionsStarted", AllPartitionsStarted},
            {"externalReadTime", ExternalReadTime.value_or(TInstant::Zero())});

        CheckHanging(readTime);
        ReadTimeValue.MaybeUpdate(readTime.MilliSeconds());
        Metrics.ReadTimeDelta.Set(
            static_cast<i64>(readTime.MilliSeconds()) - static_cast<i64>(ExternalReadTime.value_or(TInstant::Zero()).MilliSeconds()));

        if (ExternalReadTime) {
            PartitionsCountValue.MaybeFlush();
        }
    }

    void CheckHanging(TInstant readTime) {
        const auto now = TInstant::Now();
        if (ExternalReadTime && readTime > *ExternalReadTime) {
            LastHangingCheckTime = now;
            return;
        }

        if (const auto delta = now - LastHangingCheckTime; delta > HANGING_CHECK_PERIOD) {
            const auto sharedController = Controller.lock();
            YDB_LOG_ERROR("Hanging check failed, there is no progress during last",
                {"logPrefix", LogPrefix},
                {"delta", delta},
                {"localReadTime", readTime},
                {"externalReadTime", (ExternalReadTime ? ToString(*ExternalReadTime) : "<null>")},
                {"partitionCountReported", PartitionCountReported},
                {"allPartitionsStarted", AllPartitionsStarted},
                {"controller", (sharedController ? sharedController->GetInternalState() : "<null>")});
            LastHangingCheckTime = now;
        }
    }

    // Settings
    const NDq::TTxId TxId;
    const ui64 TaskId = 0;
    const TString Cluster;
    const TString TopicPath;
    const ICompositeTopicReadSessionControlImpl::TPtr Controller;
    const i64 AmountPartitionsCount = 0;
    TMetrics Metrics;
    TString LogPrefix;

    // Runtime info
    bool PartitionCountReported = false;
    bool AllPartitionsStarted = false;
    bool WakeupScheduled = false;
    bool SubscribedOnUpdate = false;
    std::optional<TInstant> ExternalReadTime;
    TValueReporter PartitionsCountValue;
    TValueReporter ReadTimeValue;
    std::unordered_map<TString, ui64> ExternalSeqNo;

    // Hanging tracking
    TInstant LastHangingCheckTime = TInstant::Now();
};

// All blocking methods are not supported (supposed to be used from actor system).
// Partition reading strategy:
// - Read by round-robin events from all not suspended partitions
// - First read most old partitions
class TCompositeTopicReadSession final: public NFq::IMessageStreamReadSession, public ICompositeTopicReadSessionControlImpl {
    class TMetrics {
    public:
        explicit TMetrics(NMonitoring::TDynamicCounterPtr counters)
            : WaitSuspendedPartitionsCount(counters->GetCounter("DistributedReadSession/Wait/SuspendedPartitionsCount"))
            , WaitPendingPartitionsCount(counters->GetCounter("DistributedReadSession/Wait/PendingPartitionsCount"))
            , WaitIdlePartitionsCount(counters->GetCounter("DistributedReadSession/Wait/IdlePartitionsCount"))
            , SuspendedPartitionsCount(counters->GetCounter("DistributedReadSession/PartitionsCount/Suspended"))
            , PendingPartitionsCount(counters->GetCounter("DistributedReadSession/PartitionsCount/Pending"))
            , ReadyPartitionsCount(counters->GetCounter("DistributedReadSession/PartitionsCount/Ready"))
            , IdlePartitionsCount(counters->GetCounter("DistributedReadSession/PartitionsCount/Idle"))
        {
        }

        TIntCounter WaitSuspendedPartitionsCount;
        TIntCounter WaitPendingPartitionsCount;
        TIntCounter WaitIdlePartitionsCount;
        TIntCounter SuspendedPartitionsCount;
        TIntCounter PendingPartitionsCount;
        TIntCounter ReadyPartitionsCount;
        TIntCounter IdlePartitionsCount;
    };

    struct TTopicEventSizeVisitor {
        template <typename TEv>
        void operator()(const TEv& ev) {
            Size = sizeof(ev);
        }

        void operator()(const NFq::TMessageStreamDataEvent& ev) {
            Size = sizeof(ev);
            for (const auto& record : ev.Records) {
                Size += sizeof(record);
                Size += record.MessageGroupId ? record.MessageGroupId->size() : 0;
                Size += record.Data ? record.Data->size() : 0;
                Size += record.Key ? record.Key->size() : 0;
                for (const auto& [key, value] : record.Attributes) {
                    Size += key.size() + (value ? value->size() : 0);
                }
                if (record.DecompressionError) {
                    Size += record.DecompressionError->size();
                }
            }
        }

        static ui64 GetEventSize(const NFq::TMessageStreamReadEvent& event) {
            TTopicEventSizeVisitor visitor;
            std::visit(visitor, event);
            return visitor.Size;
        }

    private:
        ui64 Size = 0;
    };

    class TPartitionSession {
    public:
        using TPtr = std::shared_ptr<TPartitionSession>;

        TPartitionSession(
            ui64 partitionId, std::shared_ptr<NFq::IMessageStreamReadSession> readSession, const TCompositeTopicReadSessionSettings& settings)
            : IdleTimeout(settings.IdleTimeout)
            , MaxPartitionReadSkew(settings.MaxPartitionReadSkew)
            , ReadSession(std::move(readSession))
            , PartitionId(partitionId)
        {
            Y_VALIDATE(ReadSession, "ReadSession must be set");
        }

        // Read session control

        NThreading::TFuture<void> WaitEvent() const {
            return ReadSession->WaitEvent();
        }

        NThreading::TFuture<void> Close() const {
            return ReadSession->Close();
        }

        std::optional<NFq::TMessageStreamReadEvent> GetEvent(const NFq::TMessageStreamGetEventsSettings& settings) {
            auto events = ReadSession->GetEvents(settings);
            if (events.empty()) {
                return std::nullopt;
            }
            LastEventReadTime = TInstant::Now();
            return std::move(events.front());
        }

        // Read session info

        bool IsSuspended(TInstant timeLowerBound) {
            return GetReadTime() > timeLowerBound + (2 * MaxPartitionReadSkew) / 3;
        }

        bool IsIdle() const {
            return IdleTimeout && !WaitEvent().IsReady() && LastEventReadTime + IdleTimeout < TInstant::Now();
        }

        TString GetInternalState() const {
            return TStringBuilder() << "{"
                                    << "PartitionId: " << PartitionId << ", ReadTime: " << ReadTime
                                    << ", LastEventReadTime: " << LastEventReadTime << ", IsReady: " << WaitEvent().IsReady() << "}";
        }

    private:
        // Settings
        const TDuration IdleTimeout;
        const TDuration MaxPartitionReadSkew;
        const std::shared_ptr<NFq::IMessageStreamReadSession> ReadSession;
        YDB_READONLY_CONST(ui64, PartitionId);

        // Read info
        YDB_ACCESSOR_DEF(TInstant, ReadTime);   // Reported by external system by call AdvancePartitionTime
        TInstant LastEventReadTime;
    };

    class TPartitionKey {
    public:
        explicit TPartitionKey(TPartitionSession::TPtr session)
            : Session(std::move(session))
        {
        }

        bool operator<(const TPartitionKey& other) const {
            const auto lReadTime = Session->GetReadTime();
            const auto rReadTime = other.Session->GetReadTime();
            if (lReadTime != rReadTime) {
                return lReadTime < rReadTime;
            }

            return (uintptr_t)Session.get() < (uintptr_t)other.Session.get();
        }

        TPartitionSession* operator->() const {
            return Session.get();
        }

        const TPartitionSession::TPtr Session;
    };

    using TPartitionSet = std::set<TPartitionKey>;

public:
    TCompositeTopicReadSession(
        const TActorSystem* actorSystem, NFq::IMessageStreamDataClient& topicClient, const TCompositeTopicReadSessionSettings& settings)
        : MaxPartitionReadSkew(settings.MaxPartitionReadSkew)
        , ActorSystem(actorSystem)
        , Metrics(settings.Counters)
        , AdvanceTimeSignal(settings.Counters, "DistributedReadSession/Future/AdvanceTime")
        , MinReadTimeChangedSignal(settings.Counters, "DistributedReadSession/Future/MinReadTimeChanged")
    {
        settings.BaseSettings.Validate();
        Y_VALIDATE(MaxPartitionReadSkew, "MaxPartitionReadSkew must be positive");
        Y_VALIDATE(ActorSystem, "ActorSystem must be set");

        LogPrefix = TStringBuilder() << "[" << __func__ << "] TxId: " << settings.TxId << ", TaskId: " << settings.TaskId
                                     << ", Cluster: " << settings.Cluster << ", TopicPath: " << topicClient.GetStream() << ". ";

        const auto& partitions = settings.BaseSettings.PartitionIds;
        Y_VALIDATE(partitions.size() > 0, "Cannot start read session without partitions");
        YDB_LOG_INFO_CTX(*ActorSystem, "Created",
            {"logPrefix", LogPrefix},
            {"maxPartitionReadSkew", MaxPartitionReadSkew},
            {"idleTimeout", settings.IdleTimeout},
            {"localPartitionsCount", partitions.size()},
            {"amountPartitionsCount", settings.AmountPartitionsCount},
            {"aggregatorActor", settings.AggregatorActor});

        TStringBuilder sessionIdBuilder;
        PartitionSessions.reserve(partitions.size());
        for (auto partitionId : partitions) {
            auto sessionSettings = settings.BaseSettings;
            sessionSettings.PartitionIds = { partitionId };
            auto readSession = topicClient.CreateReadSession(sessionSettings);

            sessionIdBuilder << partitionId.Value << "=" << readSession->GetSessionId() << ";";
            Y_VALIDATE(PartitionSessions
                           .emplace(partitionId.Value, std::make_shared<TPartitionSession>(partitionId.Value, std::move(readSession), settings))
                           .second, "Duplicate partition id: " << partitionId.Value);
        }

        SessionId = sessionIdBuilder;

        // From start all partitions are ready or pending
        for (const auto& [_, session] : PartitionSessions) {
            if (!session->WaitEvent().IsReady()) {
                Y_VALIDATE(PendingPartitions.emplace(session).second, "Unexpected PendingPartitions");
            } else {
                Y_VALIDATE(ReadyPartitions.emplace(session).second, "Unexpected ReadyPartitions");
            }
        }
        Metrics.PendingPartitionsCount.Set(PendingPartitions.size());
        Metrics.ReadyPartitionsCount.Set(ReadyPartitions.size());
        NextReadyPartition = ReadyPartitions.end();
    }

    ~TCompositeTopicReadSession() override {
        try {
            Close();
        } catch (...) {
            // Explicit Close reports shutdown errors; destruction cannot throw.
        }
    }

    void SetBalancerActor(const TActorId& balancerActor) {
        BalancerActor = balancerActor;
    }

    NThreading::TFuture<void> WaitEvent() final {
        if (Closed) {
            return NThreading::MakeFuture();
        }
        if (Readiness.Initialized() && !Readiness.IsReady()) {
            return Readiness.GetFuture();
        }
        ui64 waitPendingPartitions = 0;
        ui64 waitIdlePartitions = 0;
        ui64 waitSuspendedPartitions = 0;
        Y_DEFER {
            Metrics.WaitSuspendedPartitionsCount.Set(waitSuspendedPartitions);
            Metrics.WaitPendingPartitionsCount.Set(waitPendingPartitions);
            Metrics.WaitIdlePartitionsCount.Set(waitIdlePartitions);
        };

        RefreshReadyPartitions();
        if (!ReadyPartitions.empty()) {
            // There are already ready events
            YDB_LOG_TRACE_CTX(*ActorSystem, "WaitEvent, ready partitions",
                {"logPrefix", LogPrefix},
                {"#_ReadyPartitions.size", ReadyPartitions.size()});
            return NThreading::MakeFuture();
        }

        // Wait for all not suspended sessions
        std::vector<NThreading::TFuture<void>> futures;
        futures.reserve(PendingPartitions.size() + IdlePartitions.size());
        for (const auto& session : std::views::join(std::array{ std::views::all(PendingPartitions), std::views::all(IdlePartitions) })) {
            futures.emplace_back(session->WaitEvent());
        }

        waitPendingPartitions = PendingPartitions.size();
        waitIdlePartitions = IdlePartitions.size();
        YDB_LOG_TRACE_CTX(*ActorSystem, "WaitEvent, suspended partitions pending partitions idle partitions",
            {"logPrefix", LogPrefix},
            {"#_SuspendedPartitions.size", SuspendedPartitions.size()},
            {"#_PendingPartitions.size", PendingPartitions.size()},
            {"#_IdlePartitions.size", IdlePartitions.size()});

        if (!SuspendedPartitions.empty()) {
            // Wait for advance time, when some partition will be unsuspended
            futures.emplace_back(AdvanceTimeSignal.GetFuture());
            waitSuspendedPartitions = 1;
        }

        Y_VALIDATE(!futures.empty(), "Unexpected empty futures");
        Readiness = NThreading::NewPromise();
        NThreading::WaitAny(futures).Subscribe([promise = Readiness](const NThreading::TFuture<void>& future) mutable {
            try {
                future.GetValue();
                promise.TrySetValue();
            } catch (...) {
                promise.TrySetException(std::current_exception());
            }
        });
        return Readiness.GetFuture();
    }

    std::vector<NFq::TMessageStreamReadEvent> GetEvents(const NFq::TMessageStreamGetEventsSettings& settings) final {
        if (settings.Block) {
            ythrow NFq::TMessageStreamException(NFq::EMessageStreamStatus::Unsupported)
                << "Composite read sessions do not support blocking polling";
        }

        if (Closed || !settings.MaxByteSize || settings.MaxEventsCount == 0) {
            return {};
        }

        auto getEventSettings = settings;
        getEventSettings.MaxEventsCount = 1;

        ui64 usedSize = 0;
        std::vector<NFq::TMessageStreamReadEvent> result;
        while (auto event = GetEvent(getEventSettings)) {
            result.emplace_back(std::move(*event));
            usedSize += TTopicEventSizeVisitor::GetEventSize(result.back());
            if (std::holds_alternative<NFq::TMessageStreamSessionClosedEvent>(result.back())) {
                Close();
                break;
            }

            if ((settings.MaxEventsCount && result.size() >= *settings.MaxEventsCount) || usedSize >= settings.MaxByteSize) {
                break;
            }

            getEventSettings.MaxByteSize = settings.MaxByteSize - usedSize;
        }

        return result;
    }

    std::optional<NFq::TMessageStreamReadEvent> GetEvent(const NFq::TMessageStreamGetEventsSettings& settings) {
        if (settings.Block) {
            ythrow NFq::TMessageStreamException(NFq::EMessageStreamStatus::Unsupported)
                << "Composite read sessions do not support blocking polling";
        }
        if (Closed || !settings.MaxByteSize || settings.MaxEventsCount == 0) {
            return std::nullopt;
        }

        RefreshReadyPartitions();
        // Bound the scan by the current number of ready partitions. Empty reads can
        // race with new arrivals or consume only internal notifications; rotate
        // to the next partition instead of asserting or retrying without a bound.
        const size_t attempts = ReadyPartitions.size();
        for (size_t attempt = 0; attempt < attempts; ++attempt) {
            if (auto event = ReadEventFromReadyPartitions(settings)) {
                return event;
            }
        }
        return std::nullopt;
    }

    NThreading::TFuture<void> Close() final {
        if (Closed) {
            return CloseFuture;
        }
        YDB_LOG_INFO_CTX(*ActorSystem, "Closing session",
            {"logPrefix", LogPrefix});
        Closed = true;
        // Publish the stable future before waking waiters, which may reenter Close.
        auto closePromise = NThreading::NewPromise<void>();
        CloseFuture = closePromise.GetFuture();
        if (Readiness.Initialized()) {
            Readiness.TrySetValue();
        }
        ClearBalancerActor();

        TStringBuilder errors;
        std::vector<NThreading::TFuture<void>> futures;
        for (const auto& [_, session] : PartitionSessions) {
            try {
                futures.push_back(session->Close());
            } catch (const std::exception& e) {
                errors << e.what() << "; " << Endl;
            }
        }

        if (errors) {
            auto promise = NThreading::NewPromise<void>();
            promise.SetException(std::make_exception_ptr(yexception() << "Failed to close composite read session: " << errors));
            futures.push_back(promise.GetFuture());
        }

        NThreading::WaitAll(futures).Subscribe([closePromise](const NThreading::TFuture<void>& future) mutable {
            try {
                future.GetValue();
                closePromise.SetValue();
            } catch (...) {
                closePromise.SetException(std::current_exception());
            }
        });
        return CloseFuture;
    }

    TString GetSessionId() const final {
        return SessionId;
    }

    // ICompositeTopicReadSessionControl

    void AdvancePartitionTime(ui64 partitionId, TInstant lastEventTime) final {
        YDB_LOG_TRACE_CTX(*ActorSystem, "AdvancePartitionTime",
            {"logPrefix", LogPrefix},
            {"partitionId", partitionId},
            {"lastEventTime", lastEventTime});

        const auto it = PartitionSessions.find(partitionId);
        Y_VALIDATE(it != PartitionSessions.end(), "Partition " << partitionId << " not found");
        const TPartitionKey key(it->second);
        if (key->GetReadTime() >= lastEventTime) {
            YDB_LOG_DEBUG_CTX(*ActorSystem, "Partition already advanced to but got",
                {"logPrefix", LogPrefix},
                {"partitionId", partitionId},
                {"#_key->GetReadTime", key->GetReadTime()},
                {"time", lastEventTime});
            return;
        }

        NextReadyPartition = ReadyPartitions.end();
        const auto minReadTimeBefore = GetMinimalLocalReadTime();

        const auto update = [&](TPartitionSet& p) -> ui64 {
            if (const auto it = p.find(key); it != p.end()) {
                p.erase(it);
                key->SetReadTime(lastEventTime);
                Y_VALIDATE(p.emplace(key).second, "Unexpected partitions set");
                return 1;
            }
            return 0;
        };
        Y_VALIDATE(update(SuspendedPartitions) + update(PendingPartitions) + update(ReadyPartitions) + update(IdlePartitions) == 1,
            "Unexpected partition state");

        RefreshPartitionsState(minReadTimeBefore);
    }

    void AdvanceExternalTime(TInstant readTime) final {
        YDB_LOG_TRACE_CTX(*ActorSystem, "previous",
            {"logPrefix", LogPrefix},
            {"advanceExternalTime", readTime},
            {"externalReadTime", ExternalReadTime});
        ExternalReadTime = readTime;
        RefreshPartitionsState();
    }

    TInstant GetReadTime() final {
        RefreshPartitionsState();
        const auto result = GetMinimalLocalReadTime();
        YDB_LOG_TRACE_CTX(*ActorSystem, "GetReadTime",
            {"logPrefix", LogPrefix},
            {"result", result});
        return result;
    }

    NThreading::TFuture<void> SubscribeOnUpdate() final {
        return MinReadTimeChangedSignal.GetFuture();
    }

    TString GetInternalState() final {
        TStringBuilder state;

        const auto update = [&](const TString& name, const TPartitionSet& p) {
            state << name << ": ";
            for (const auto& partition : p) {
                state << partition->GetInternalState() << " ";
            }
            state << ", ";
        };
        update("SuspendedPartitions", SuspendedPartitions);
        update("PendingPartitions", PendingPartitions);
        update("ReadyPartitions", ReadyPartitions);
        update("IdlePartitions", IdlePartitions);

        state << "ExternalReadTime: " << ExternalReadTime << ", "
              << "AdvanceTimeSignal ready: " << AdvanceTimeSignal.GetFuture().IsReady() << ", "
              << "MinReadTimeChangedSignal ready: " << MinReadTimeChangedSignal.GetFuture().IsReady();

        return state;
    }

private:
    void ClearBalancerActor() {
        if (!ActorSystem || !BalancerActor) {
            return;
        }

        YDB_LOG_INFO_CTX(*ActorSystem, "Clear balancer",
            {"logPrefix", LogPrefix},
            {"actor", BalancerActor});
        ActorSystem->Send(BalancerActor, new TEvents::TEvPoison());
        BalancerActor = {};
    }

    void RefreshPartitionsState(std::optional<TInstant> minReadTimeBefore = std::nullopt) {
        NextReadyPartition = ReadyPartitions.end();   // Reset iterator before modification
        if (!minReadTimeBefore) {
            minReadTimeBefore = GetMinimalLocalReadTime();
        }
        ui64 unsuspendedPartitionsCount = 0;

        // Refresh partitions idleness
        {
            const auto update = [&](TPartitionSet& p) {
                while (!p.empty() && (*p.begin())->IsIdle()) {
                    Y_VALIDATE(IdlePartitions.emplace(*p.begin()).second, "Unexpected IdlePartitions");
                    p.erase(p.begin());
                }
            };
            update(SuspendedPartitions);
            update(PendingPartitions);
        }

        // Unsuspend some partitions
        const auto timeLowerBound = std::min(ExternalReadTime, GetMinimalLocalReadTime());
        while (!SuspendedPartitions.empty() && (*SuspendedPartitions.begin())->GetReadTime() <= timeLowerBound + MaxPartitionReadSkew / 3) {
            unsuspendedPartitionsCount++;
            DistributePartitionSession(*SuspendedPartitions.begin());
            SuspendedPartitions.erase(SuspendedPartitions.begin());
        }

        YDB_LOG_TRACE_CTX(*ActorSystem, "RefreshPartitionsState, unsuspended partitions suspended partitions ready partitions pending partitions idle partitions",
            {"logPrefix", LogPrefix},
            {"count", unsuspendedPartitionsCount},
            {"#_SuspendedPartitions.size", SuspendedPartitions.size()},
            {"#_ReadyPartitions.size", ReadyPartitions.size()},
            {"#_PendingPartitions.size", PendingPartitions.size()},
            {"#_IdlePartitions.size", IdlePartitions.size()});

        // Suspend some partitions
        {
            const auto update = [&](TPartitionSet& p) {
                while (!p.empty() && (*p.rbegin())->IsSuspended(timeLowerBound)) {
                    const auto key = *p.rbegin();
                    p.erase(std::prev(p.end()));

                    if (key->IsIdle()) {
                        Y_VALIDATE(IdlePartitions.emplace(key).second, "Unexpected IdlePartitions");
                    } else {
                        Y_VALIDATE(SuspendedPartitions.emplace(key).second, "Unexpected SuspendedPartitions");
                    }
                }
            };
            update(PendingPartitions);
            update(ReadyPartitions);
        }

        // Report update
        if (unsuspendedPartitionsCount) {
            AdvanceTimeSignal.Signal();
        }

        if (*minReadTimeBefore != GetMinimalLocalReadTime()) {
            MinReadTimeChangedSignal.Signal();
        }

        UpdateMetrics();
    }

    void DistributePartitionSession(const TPartitionKey& key) {
        if (key->IsIdle()) {
            Y_VALIDATE(IdlePartitions.emplace(key).second, "Unexpected IdlePartitions");
        } else if (key->WaitEvent().IsReady()) {
            Y_VALIDATE(ReadyPartitions.emplace(key).second, "Unexpected ReadyPartitions");
        } else {
            Y_VALIDATE(PendingPartitions.emplace(key).second, "Unexpected PendingPartitions");
        }
    }

    TInstant GetMinimalLocalReadTime() const {
        auto result = TInstant::Max();

        const auto update = [&](const TPartitionSet& p) {
            if (!p.empty()) {
                result = std::min(result, (*p.begin())->GetReadTime());
            }
        };
        update(SuspendedPartitions);
        update(PendingPartitions);
        update(ReadyPartitions);

        return result;
    }

    std::optional<NFq::TMessageStreamReadEvent> ReadEventFromReadyPartitions(const NFq::TMessageStreamGetEventsSettings& settings) {
        if (ReadyPartitions.empty()) {
            return std::nullopt;
        }

        if (NextReadyPartition == ReadyPartitions.end()) {
            NextReadyPartition = ReadyPartitions.begin();
        }

        const auto key = *NextReadyPartition;
        auto event = key->GetEvent(settings);
        if (!key->WaitEvent().IsReady()) {
            // There are no ready events in this partition, so move it to pending / idle
            NextReadyPartition = ReadyPartitions.erase(NextReadyPartition);
            DistributePartitionSession(key);
        } else {
            // Move to next partition
            NextReadyPartition++;
        }

        if (!event) {
            UpdateMetrics();
            return std::nullopt;
        }

        if (!key->GetReadTime()) {
            // It was first event in this session, we should wait for time reports, so move partition to suspended
            AdvancePartitionTime(key->GetPartitionId(), TInstant::Zero() + MaxPartitionReadSkew);
        }

        UpdateMetrics();
        return event;
    }

    void RefreshReadyPartitions() {
        if (!ReadyPartitions.empty() && ++RefreshReadyPartitionsSkipped < PartitionSessions.size()) {
            return;
        }
        RefreshReadyPartitionsSkipped = 0;

        const auto timeLowerBound = std::min(ExternalReadTime, GetMinimalLocalReadTime());
        const auto update = [&](TPartitionSet& p) {
            for (auto it = p.begin(); it != p.end();) {
                if (!(*it)->WaitEvent().IsReady()) {
                    ++it;
                    continue;
                }

                if ((*it)->IsSuspended(timeLowerBound)) {
                    Y_VALIDATE(SuspendedPartitions.emplace(*it).second, "Unexpected SuspendedPartitions");
                } else {
                    Y_VALIDATE(ReadyPartitions.emplace(*it).second, "Unexpected ReadyPartitions");
                }

                it = p.erase(it);
            }
        };
        update(PendingPartitions);
        update(IdlePartitions);
        UpdateMetrics();
    }

    void UpdateMetrics() {
        Metrics.SuspendedPartitionsCount.Set(SuspendedPartitions.size());
        Metrics.PendingPartitionsCount.Set(PendingPartitions.size());
        Metrics.ReadyPartitionsCount.Set(ReadyPartitions.size());
        Metrics.IdlePartitionsCount.Set(IdlePartitions.size());
    }

    // Settings
    bool Closed = false;
    NThreading::TPromise<void> Readiness;
    NThreading::TFuture<void> CloseFuture;
    TString SessionId;
    const TDuration MaxPartitionReadSkew;
    const TActorSystem* const ActorSystem = nullptr;
    TMetrics Metrics;
    TString LogPrefix;
    TActorId BalancerActor;
    std::unordered_map<ui64, TPartitionSession::TPtr> PartitionSessions;   // PartitionId -> Session

    // Partitions reading state
    TPartitionSet SuspendedPartitions;   // Partitions for which ReadTime > ExternalReadTime + MaxPartitionReadSkew * (2 / 3)
    TPartitionSet PendingPartitions;   // Partitions without ready events and not suspended
    TPartitionSet ReadyPartitions;   // Partitions with ready events, which is not suspended <=> WaitEvent() future is ready
    TPartitionSet IdlePartitions;   // Partitions removed from min local read time calculation by IdleTimeout
    TPartitionSet::iterator NextReadyPartition;   // Next partition from which will be sent event
    ui64 RefreshReadyPartitionsSkipped = 0;

    // Signal when some partitions become not suspended
    TSignalWrapper AdvanceTimeSignal;

    // Signal when min across local partition read time is changed
    TSignalWrapper MinReadTimeChangedSignal;

    // Runtime info
    TInstant ExternalReadTime;   // Minimal read time across all topic partitions
};

}   // anonymous namespace

std::pair<std::shared_ptr<NFq::IMessageStreamReadSession>, ICompositeTopicReadSessionControl::TPtr> CreateCompositeTopicReadSession(
    const TActorContext& ctx, NFq::IMessageStreamDataClient& topicClient, const TCompositeTopicReadSessionSettings& settings) {
    const auto compositeReadSession = std::make_shared<TCompositeTopicReadSession>(ctx.ActorSystem(), topicClient, settings);
    compositeReadSession->SetBalancerActor(
        ctx.RegisterWithSameMailbox(new TDqPqReadBalancerActor(compositeReadSession, settings, topicClient.GetStream())));
    return { compositeReadSession, compositeReadSession };
}

}   // namespace NYql
