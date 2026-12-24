#include "queue.h"
#include "queue_backpressure_client.h"
#include "queue_backpressure_server.h"
#include "unisched.h"
#include "common.h"
#include "load_based_timeout.h"

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::BS_QUEUE

//#define BSQUEUE_EVENT_COUNTERS 1

namespace NKikimr::NBsQueue {

////////////////////////////////////////////////////////////////////////////
// TVDiskBackpressureClientActor
////////////////////////////////////////////////////////////////////////////
class TVDiskBackpressureClientActor : public TActorBootstrapped<TVDiskBackpressureClientActor> {
    enum {
        EvQueueWatchdog = EventSpaceBegin(TEvents::ES_PRIVATE),
        EvRequestReadiness,
        EvPostponedPump,
    };

    struct TEvQueueWatchdog : TEventLocal<TEvQueueWatchdog, EvQueueWatchdog> {};

    struct TEvRequestReadiness : TEventLocal<TEvRequestReadiness, EvRequestReadiness> {
        ui64 Cookie;

        TEvRequestReadiness(ui64 cookie)
            : Cookie(cookie)
        {}
    };

    struct TEvPostponedPump : TEventLocal<TEvPostponedPump, EvPostponedPump> {};

    TBSProxyContextPtr BSProxyCtx;
    TString LogPrefix;
    const TString QueueName;
    const std::function<void(ui64)> OnVGetResponse;
    const ::NMonitoring::TDynamicCounterPtr Counters;
    TBlobStorageQueue Queue;
    TActorId BlobStorageProxy;
    const TVDiskIdShort VDiskIdShort;
    TActorId RemoteVDisk;
    TVDiskID VDiskId;
    ui32 VDiskOrderNumber;
    NKikimrBlobStorage::EVDiskQueueId QueueId;
    const TDuration QueueWatchdogTimeout;
    ui64 CheckReadinessCookie = 1;
    TMonotonic CheckReadinessSentAt;
    TIntrusivePtr<NBackpressure::TFlowRecord> FlowRecord;
    const ui32 InterconnectChannel;
    TActorId SessionId;
    std::optional<NKikimrBlobStorage::TGroupInfo> RecentGroup;
    TIntrusivePtr<TBlobStorageGroupInfo> Info;
    TBlobStorageGroupType GType;
    TInstant ConnectionFailureTime;
    ui32 RaceNotifiedGeneration = 0;

    constexpr static TDuration MinimumReconnectTimeout = TDuration::Seconds(1);
    constexpr static TDuration ReconnectTimeoutPerRequest = TDuration::Seconds(1) / 100'000;
    TLoadBasedTimeoutManager ReconnectTimeoutManager;

    enum class EState {
        INITIAL,
        CHECK_READINESS_SENT,
        EXPECT_READY_NOTIFY,
        READY
    };
    EState State = EState::INITIAL;

    const char *GetStateName() const {
        switch (State) {
            case EState::INITIAL: return "INITIAL";
            case EState::CHECK_READINESS_SENT: return "CHECK_READINESS_SENT";
            case EState::EXPECT_READY_NOTIFY: return "EXPECT_READY_NOTIFY";
            case EState::READY: return "READY";
        }
        return "<unknown>";
    }

    bool ExtraBlockChecksSupport = false;
    bool Checksumming = false;

    bool PostponePump = false;
    TDuration PostponePumpDelay = TDuration::Zero();
    TInstant PostponePumpLastInstant;

    NPDisk::EDeviceType DeviceType = NPDisk::DEVICE_TYPE_UNKNOWN;
    TControlWrapper PostponePumpMsHDD = 0;
    TControlWrapper PostponePumpMsSSD = 0;
    TControlWrapper PostponePumpResetAfterMs = 0;

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::BS_QUEUE_ACTOR;
    }

    TVDiskBackpressureClientActor(const TIntrusivePtr<TBlobStorageGroupInfo>& info, TVDiskIdShort vdiskId,
            NKikimrBlobStorage::EVDiskQueueId queueId, const TIntrusivePtr<::NMonitoring::TDynamicCounters>& counters,
            const TBSProxyContextPtr& bspctx, const NBackpressure::TQueueClientId& clientId, const TString& queueName,
            ui32 interconnectChannel, bool /*local*/, TDuration watchdogTimeout,
            TIntrusivePtr<NBackpressure::TFlowRecord> &flowRecord, NMonitoring::TCountableBase::EVisibility visibility,
            bool useActorSystemTime, std::function<void(ui64)> onVGetResponse)
        : BSProxyCtx(bspctx)
        , QueueName(queueName)
        , OnVGetResponse(std::move(onVGetResponse))
        , Counters(counters->GetSubgroup("queue", queueName))
        , Queue(Counters, LogPrefix, bspctx, clientId, interconnectChannel,
                (info ? info->Type : TErasureType::ErasureNone), visibility, useActorSystemTime)
        , VDiskIdShort(vdiskId)
        , QueueId(queueId)
        , QueueWatchdogTimeout(watchdogTimeout)
        , FlowRecord(flowRecord)
        , InterconnectChannel(interconnectChannel)
        , Info(info)
        , GType(info->Type)
        , ReconnectTimeoutManager(MinimumReconnectTimeout, ReconnectTimeoutPerRequest)
    {
        Y_ABORT_UNLESS(Info);
    }

    void Bootstrap(const TActorId& parent, const TActorContext& ctx) {
        ApplyGroupInfo(*std::exchange(Info, nullptr));
        YDB_LOG_INFO_CTX(ctx, "Starting",
            {"logPrefix", LogPrefix},
            {"func", __func__},
            {"parent", parent},
            {"marker", "BSQ01"});
        InitCounters();
        RegisteredInUniversalScheduler = RegisterActorInUniversalScheduler(SelfId(), FlowRecord, ctx.ActorSystem());
        Y_ABORT_UNLESS(!BlobStorageProxy);
        BlobStorageProxy = parent;
        RequestReadiness(nullptr, ctx);
        UpdateRequestTrackingStats(ctx);
        Become(&TThis::StateFuncWrapper);

        TActorSystem* actorSystem = TActivationContext::ActorSystem();
        if (actorSystem && actorSystem->AppData<TAppData>() && actorSystem->AppData<TAppData>()->Icb) {
            const TIntrusivePtr<NKikimr::TControlBoard>& icb = actorSystem->AppData<TAppData>()->Icb;
            TControlBoard::RegisterSharedControl(PostponePumpMsHDD, icb->DSProxyControls.PostponePumpMsHDD);
            TControlBoard::RegisterSharedControl(PostponePumpMsSSD, icb->DSProxyControls.PostponePumpMsSSD);
            TControlBoard::RegisterSharedControl(PostponePumpResetAfterMs, icb->DSProxyControls.PostponePumpResetAfterMs);
        } else {
            YDB_LOG_CRIT_CTX(ctx, "BSQueue is unable to discover ICB",
                {"logPrefix", LogPrefix},
                {"func", __func__},
                {"marker", "BSQ21"});
            PostponePumpMsHDD = 0;
            PostponePumpMsSSD = 0;
            PostponePumpResetAfterMs = 0;
        }
    }

private:
    void ApplyGroupInfo(const TBlobStorageGroupInfo& info) {
        Y_ABORT_UNLESS(info.Type.GetErasure() == GType.GetErasure());
        VDiskId = info.CreateVDiskID(VDiskIdShort);
        RemoteVDisk = info.GetActorId(VDiskIdShort);
        VDiskOrderNumber = info.GetOrderNumber(VDiskIdShort);
        LogPrefix = Sprintf("[%s TargetVDisk# %s Queue# %s]", SelfId().ToString().data(), VDiskId.ToString().data(), QueueName.data());
        RecentGroup = info.Group;
        DeviceType = info.GetDeviceType();
    }

    ////////////////////////////////////////////////////////////////////////
    // UPDATE SECTOR
    ////////////////////////////////////////////////////////////////////////

    bool IsReady() const {
        return State == EState::READY;
    }

    void Pump(const TActorContext &ctx) {
        // if in 'Running' state, then send messages to VDisk
        if (IsReady()) {
            Queue.SendToVDisk(ctx, RemoteVDisk, VDiskOrderNumber);
        }
    }

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // WATCHDOG TIMER SECTOR
    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

    TMonotonic WatchdogBarrier = TMonotonic::Max();
    bool WatchdogTimerScheduled = false;

    void ArmWatchdogTimer(const TActorContext& ctx) {
        const TMonotonic now = ctx.Monotonic();
        ResetWatchdogTimer(now, true);
        if (!std::exchange(WatchdogTimerScheduled, true)) {
            TMonotonic wakeup = WatchdogBarrier;
            if (!AssimilateRequests.empty()) {
                wakeup = Min(wakeup, AssimilateRequests.begin()->second.Deadline);
            }
            ctx.Schedule(wakeup - now, NActors::NewEvent<TEvQueueWatchdog>());
        }
    }

    void ResetWatchdogTimer(TMonotonic now, bool inverse = false) {
        if ((WatchdogBarrier == TMonotonic::Max()) == inverse) {
            WatchdogBarrier = now + QueueWatchdogTimeout;
        }
    }

    void DisarmWatchdogTimer() {
        WatchdogBarrier = TMonotonic::Max();
    }

    void HandleWatchdog(const TActorContext& ctx) {
        Y_ABORT_UNLESS(WatchdogTimerScheduled);
        WatchdogTimerScheduled = false;
        const TMonotonic now = ctx.Monotonic();
        if (now >= WatchdogBarrier) {
            // The disk is not responsive, because we had no advance in progress since it was scheduled/reset.
            YDB_LOG_CRIT_CTX(ctx, "Watchdog timer hit",
                {"logPrefix", LogPrefix},
                {"func", __func__},
                {"inFlightCount", Queue.InFlightCount()},
                {"statusRequests", StatusRequests.size()},
                {"marker", "BSQ19"});

            // reset the connection
            ResetConnection(ctx, NKikimrProto::ERROR, "watchdog timer hit", TDuration::Seconds(1));
        } else {
            ExpireAssimilateRequests(now, ctx);
            if (WatchdogBarrier != TMonotonic::Max()) {
                // re-schedule event as the barrier has moved during past period
                ArmWatchdogTimer(ctx);
            }
        }
    }

    void UpdateWatchdogStatus(const TActorContext& ctx) {
        if (Queue.InFlightCount() || StatusRequests.size() || AssimilateRequests.size()) {
            ArmWatchdogTimer(ctx);
        } else {
            DisarmWatchdogTimer();
        }
    }

    ////////////////////////////////////////////////////////////////////////
    // FORWARD SECTOR
    ////////////////////////////////////////////////////////////////////////

    template <typename P, typename T, typename R>
    void HandleRequest(P &ev, const TActorContext &ctx) {
        const auto& record = ev->Get()->Record;

        TInstant deadline = TInstant::Max();
        if (record.HasMsgQoS() && record.GetMsgQoS().HasDeadlineSeconds()) {
            deadline = TInstant::Seconds(record.GetMsgQoS().GetDeadlineSeconds());
        }

        YDB_LOG_DEBUG_CTX(ctx, "Dump logPrefix, func, t, deadline, state, cookie, marker",
            {"logPrefix", LogPrefix},
            {"func", __func__},
            {"t", TypeName<decltype(*ev->Get())>()},
            {"deadline", deadline},
            {"state", GetStateName()},
            {"cookie", ev->Cookie},
            {"marker", "BSQ05"});

        if (IsReady()) {
            Queue.Enqueue(ctx, ev, deadline, RemoteVDisk.NodeId() == SelfId().NodeId());
            Pump(ctx);
            UpdateRequestTrackingStats(ctx);
        } else {
            auto reply = std::make_unique<R>();
            MakeQueueError(*reply, record, NKikimrProto::NOTREADY, "BS_QUEUE is not ready", &VDiskId);
            ctx.Send(ev->Sender, reply.release(), 0, ev->Cookie);
        }
    }

    void SendToVDisk(const TActorContext& ctx, std::unique_ptr<IEventBase>&& ev, ui64 cookie = 0,
            NWilson::TTraceId&& traceId = {}) {
        auto handle = IEventHandle::CreateUnique(RemoteVDisk, SelfId(), ev.release(),
            IEventHandle::MakeFlags(InterconnectChannel, IEventHandle::FlagTrackDelivery), cookie,
            nullptr, std::move(traceId));
        if (SessionId) {
            handle->Rewrite(TEvInterconnect::EvForward, SessionId);
        }
        ctx.Send(std::move(handle));
    }

    ////////////////////////////////////////////////////////////////////////
    // BACKWARD SECTOR
    ////////////////////////////////////////////////////////////////////////
    template<typename T>
    bool CheckReply(T& ev, const TActorContext& ctx) {
        if (ev->InterconnectSession) { // analyze only messages coming through IC
            ui32 expected = -1;
            switch (const ui32 type = ev->GetTypeRewrite()) {
                case TEvBlobStorage::EvVMovedPatchResult:
                case TEvBlobStorage::EvVPatchFoundParts:
                case TEvBlobStorage::EvVPatchXorDiffResult:
                case TEvBlobStorage::EvVPatchResult:
                case TEvBlobStorage::EvVPutResult:
                case TEvBlobStorage::EvVMultiPutResult:
                case TEvBlobStorage::EvVBlockResult:
                case TEvBlobStorage::EvVGetBlockResult:
                case TEvBlobStorage::EvVCollectGarbageResult:
                case TEvBlobStorage::EvVGetBarrierResult:
                    expected = TInterconnectChannels::IC_BLOBSTORAGE_SMALL_MSG;
                    break;

                case TEvBlobStorage::EvVGetResult:
                case TEvBlobStorage::EvVStatusResult:
                case TEvBlobStorage::EvVAssimilateResult:
                    expected = InterconnectChannel;
                    break;

                default:
                    Y_ABORT("unexpected message type 0x%08" PRIx32, type);
            }

            if (ev->GetChannel() != expected) {
                YDB_LOG_CRIT_CTX(ctx, "CheckReply reply channel mismatch",
                    {"logPrefix", LogPrefix},
                    {"func", __func__},
                    {"t", TypeName<decltype(*ev->Get())>()},
                    {"received", ev->GetChannel()},
                    {"expected", expected},
                    {"marker", "BSQ40"});
                Y_DEBUG_ABORT_UNLESS(false);
            }
        }

        return ev->InterconnectSession == SessionId;
    }

    template <typename T>
    void HandleResponse(T &ev, const TActorContext &ctx) {
        if (!CheckReply(ev, ctx)) {
            return;
        }
        UpdateRequestTrackingStats(ctx);

        if (!IsReady()) {
            // may be this is message from the previous interconnect iteration -- we can drop it as we do not expect
            // this message
            YDB_LOG_DEBUG_CTX(ctx, "NOT READY",
                {"logPrefix", LogPrefix},
                {"func", __func__},
                {"t", TypeName<decltype(*ev->Get())>()},
                {"marker", "BSQ36"});
            return;
        }

        auto *msg = ev->Get();
        using TEv = std::decay_t<decltype(*msg)>;
        if constexpr (std::is_same_v<TEv, TEvBlobStorage::TEvVGetResult>) {
            if (OnVGetResponse) {
                OnVGetResponse(msg->GetCachedByteSize());
            }
        }
        const auto& record = msg->Record;
        NKikimrProto::EReplyStatus status;
        ui64 msgId, sequenceId;

        struct TExFatal : yexception {};

        try {
            auto getField = [&](const auto& base, auto hasfn, auto getfn, const char *baseName, const char *fieldName) -> decltype(auto) {
                if (!(base.*hasfn)()) {
                    throw TExFatal() << "missing " << fieldName << " in " << baseName << " T# " << TypeName<TEv>();
                }
                return (base.*getfn)();
            };

#define F(BASE, NAME) getField((BASE), &std::decay_t<decltype(BASE)>::Has##NAME, &std::decay_t<decltype(BASE)>::Get##NAME, #BASE, #NAME)

            // parse the record
            status = F(record, Status);
            const auto& qos = F(record, MsgQoS);
            const auto& qosMsgId = F(qos, MsgId);
            msgId = F(qosMsgId, MsgId);
            sequenceId = F(qosMsgId, SequenceId);

            TMonotonic requestedAt;
            if (!Queue.Expecting(msgId, sequenceId, requestedAt)) {
                // this is none of expected responses, so we drop it without processing -- this may happen when interconnect
                // fails and after reconnecting we receive reply from the old query, but this query was already replied
                // to sender with ERROR status code upon disconnecting
                YDB_LOG_DEBUG_CTX(ctx, "Unexpected message",
                    {"logPrefix", LogPrefix},
                    {"func", __func__},
                    {"t", TypeName<TEv>()},
                    {"msgId", msgId},
                    {"sequenceId", sequenceId},
                    {"marker", "BSQ37"});
                return;
            }

            if constexpr (requires { record.GetRecoveryEpoch(); }) {
                UpdateRecoveryEpoch(record.GetRecoveryEpoch());
            }

            // update cost model if received
            if (qos.HasCostSettings()) {
                const auto& settings = qos.GetCostSettings();
                const bool changed = Queue.UpdateCostModel(ctx.Now(), TCostModel(settings, GType));
                if (requestedAt && UsesPerPoolHugeBlobSize(settings) && (changed ||
                        FlowRecord->ProxyMinHugeBlobInBytes.load(std::memory_order_relaxed) != settings.GetMinHugeBlobInBytes())) {
                    SendConnectedQueueState(ctx, requestedAt, true);
                }
            }
            if (qos.HasWindow()) {
                HandleWindow(ctx, qos.GetWindow());
            }

            switch (status) {
                case NKikimrProto::TRYLATER_TIME: // this reply is never expected
                    throw TExFatal() << "TRYLATER_TIME is never used";

                case NKikimrProto::NOTREADY:
                    return ResetConnection(ctx, NKikimrProto::ERROR, "NOTREADY status in response", TDuration::Zero());

                case NKikimrProto::VDISK_ERROR_STATE:
                    return ResetConnection(ctx, status, "VDISK_ERROR_STATE status in response", TDuration::Seconds(10));

                case NKikimrProto::RACE:
                    if constexpr (!std::is_same_v<TEv, TEvBlobStorage::TEvVPatchXorDiffResult>) {
                        if (RecentGroup && Max(RaceNotifiedGeneration, record.GetVDiskID().GetGroupGeneration()) <
                                RecentGroup->GetGroupGeneration()) {
                            // just issue notifying TEvVCheckReadiness with new group content
                            auto ev = std::make_unique<TEvBlobStorage::TEvVCheckReadiness>();
                            VDiskIDFromVDiskID(VDiskId, ev->Record.MutableVDiskID());
                            ev->Record.MutableRecentGroup()->CopyFrom(*RecentGroup);
                            auto *qos = ev->Record.MutableQoS();
                            qos->SetExtQueueId(QueueId);
                            Queue.GetClientId().Serialize(qos);
                            RaceNotifiedGeneration = RecentGroup->GetGroupGeneration();
                            SendToVDisk(ctx, std::move(ev));
                        }
                    }
                    break;

                case NKikimrProto::TRYLATER_SIZE: // watermark overflow
                    ResetWatchdogTimer(ctx.Monotonic());
                    [[fallthrough]];
                case NKikimrProto::TRYLATER: { // unexpected MsgId/SequenceId on the remote end
                    const auto& window = F(qos, Window);

                    ////////////////////////////////////////////////////////////////////////////////////////////////////
                    // check the window status
                    ////////////////////////////////////////////////////////////////////////////////////////////////////
                    const NKikimrBlobStorage::TWindowFeedback::EStatus ws = F(window, Status);

                    const NKikimrBlobStorage::TWindowFeedback::EStatus expected = status == NKikimrProto::TRYLATER
                        ? NKikimrBlobStorage::TWindowFeedback::IncorrectMsgId
                        : NKikimrBlobStorage::TWindowFeedback::HighWatermarkOverflow;

                    if (ws != expected) {
                        throw TExFatal() << "window Status# " << NKikimrBlobStorage::TWindowFeedback_EStatus_Name(ws)
                            << " != expected Status# " << NKikimrBlobStorage::TWindowFeedback_EStatus_Name(expected);
                    }

                    ////////////////////////////////////////////////////////////////////////////////////////////////////
                    // check that the failed message id is correct
                    ////////////////////////////////////////////////////////////////////////////////////////////////////
                    const auto& windowFailedMsgId = F(window, FailedMsgId);
                    const ui64 failedMsgId = F(windowFailedMsgId, MsgId);
                    const ui64 failedSequenceId = F(windowFailedMsgId, SequenceId);
                    if (failedMsgId != msgId || failedSequenceId != sequenceId) {
                        throw TExFatal() << "received msgId# " << msgId << " sequenceId# " << sequenceId
                            << " != failedMsgId# " << failedMsgId << " failedSequenceId# " << failedSequenceId;
                    }

                    ////////////////////////////////////////////////////////////////////////////////////////////////////
                    // extract expected message id
                    ////////////////////////////////////////////////////////////////////////////////////////////////////
                    const auto& windowExpectedMsgId = F(window, ExpectedMsgId);
                    const ui64 expectedMsgId = F(windowExpectedMsgId, MsgId);
                    const ui64 expectedSequenceId = F(windowExpectedMsgId, SequenceId);

                    const auto& actualWindowSize = F(window, ActualWindowSize);
                    const auto& maxWindowSize = F(window, MaxWindowSize);

                    auto now = ctx.Now();
                    auto timeSinceLastPostpone = now - PostponePumpLastInstant;
                    PostponePumpLastInstant = now;

                    if (timeSinceLastPostpone > TDuration::MilliSeconds(PostponePumpResetAfterMs)) {
                        switch (DeviceType) {
                            case NPDisk::EDeviceType::DEVICE_TYPE_ROT:
                                PostponePumpDelay = TDuration::MilliSeconds(PostponePumpMsHDD);
                                break;
                            case NPDisk::EDeviceType::DEVICE_TYPE_SSD:
                            case NPDisk::EDeviceType::DEVICE_TYPE_NVME:
                                PostponePumpDelay = TDuration::MilliSeconds(PostponePumpMsSSD);
                                break;
                            default:
                                PostponePumpDelay = TDuration::Zero();
                                break;
                        }
                    } else {
                        PostponePumpDelay = Min(PostponePumpDelay * 2, TDuration::Seconds(1));
                    }

                    YDB_LOG_NOTICE_CTX(ctx, "Failed message",
                        {"logPrefix", LogPrefix},
                        {"func", __func__},
                        {"t", TypeName<TEv>()},
                        {"deviceType", NPDisk::DeviceTypeStr(DeviceType, false)},
                        {"status", NKikimrProto::EReplyStatus_Name(status)},
                        {"ws", NKikimrBlobStorage::TWindowFeedback_EStatus_Name(ws)},
                        {"msgId", msgId},
                        {"sequenceId", sequenceId},
                        {"expectedMsgId", expectedMsgId},
                        {"expectedSequenceId", expectedSequenceId},
                        {"actualWindowSize", actualWindowSize},
                        {"maxWindowSize", maxWindowSize},
                        {"inFlightCost", Queue.GetInFlightCost()},
                        {"inFlightCount", Queue.InFlightCount()},
                        {"itemsWaiting", Queue.GetItemsWaiting()},
                        {"bytesWaiting", Queue.GetBytesWaiting()},
                        {"timeSinceLastPostpone", timeSinceLastPostpone},
                        {"postponePump", PostponePump},
                        {"postponePumpDelay", PostponePumpDelay},
                        {"marker", "BSQ06"});

                    switch (ws) {
                        case NKikimrBlobStorage::TWindowFeedback::IncorrectMsgId:
                            ++*Queue.QueueItemsIncorrectMsgId;
                            break;

                        case NKikimrBlobStorage::TWindowFeedback::HighWatermarkOverflow:
                            ++*Queue.QueueItemsWatermarkOverflow;
                            break;

                        default:
                            Y_ABORT();
                    }

                    Queue.Unwind(msgId, sequenceId, expectedMsgId, expectedSequenceId);

                    if (PostponePumpDelay) {
                        if (!std::exchange(PostponePump, true)) {
                            Schedule(PostponePumpDelay, NActors::NewEvent<TEvPostponedPump>());
                        }
                    } else {
                        Pump(ctx);
                    }
                    return;
                }

                default:
                    break;
            }
        } catch (const TExFatal& ex) {
            const TString msg = TStringBuilder() << "fatal error: " << ex.what();
            YDB_LOG_CRIT_CTX(ctx, "Fatal error",
                {"logPrefix", LogPrefix},
                {"func", __func__},
                {"error", ex.what()},
                {"marker", "BSQ38"});
            Y_DEBUG_ABORT("%s %s", LogPrefix.data(), msg.data());
            ResetConnection(ctx, NKikimrProto::ERROR, msg, TDuration::Zero());
            return;
        }

        // reset watchdog back to default interval -- we've got successful response
        ResetWatchdogTimer(ctx.Monotonic());

        TActorId sender;
        ui64 cookie = 0;
        TDuration processingTime;
        bool dsproxyAwaitingResponse = Queue.OnResponse(msgId, sequenceId, ev->Cookie, &sender, &cookie, &processingTime);
        if (dsproxyAwaitingResponse) {
            NWilson::TTraceId traceId = std::move(ev->TraceId);
            ctx.Send(sender, ev->Release().Release(), 0, cookie, std::move(traceId));
        }
        YDB_LOG_DEBUG_CTX(ctx, "Dump logPrefix, func, t, sequenceId, msgId, status, processingTime, dsproxyAwaitingResponse, marker",
            {"logPrefix", LogPrefix},
            {"func", __func__},
            {"t", TypeName<TEv>()},
            {"sequenceId", sequenceId},
            {"msgId", msgId},
            {"status", NKikimrProto::EReplyStatus_Name(status)},
            {"processingTime", processingTime},
            {"dsproxyAwaitingResponse", dsproxyAwaitingResponse},
            {"marker", "BSQ08"});

        Pump(ctx);
    }

    ////////////////////////////////////////////////////////////////////////
    // CONTROL SECTOR
    ////////////////////////////////////////////////////////////////////////
    void HandleWindow(const TActorContext& ctx, const NKikimrBlobStorage::TWindowFeedback& window) {
        if (window.HasMaxWindowSize()) {
            const ui64 maxWindowSize = window.GetMaxWindowSize();
            if (Queue.SetMaxWindowSize(maxWindowSize)) {
                YDB_LOG_DEBUG_CTX(ctx, "Dump logPrefix, func, maxWindowSize, marker",
                    {"logPrefix", LogPrefix},
                    {"func", __func__},
                    {"maxWindowSize", maxWindowSize},
                    {"marker", "BSQ10"});
            }
        }
    }

    void Handle(TEvBlobStorage::TEvVWindowChange::TPtr &ev, const TActorContext &ctx) {
        YDB_LOG_DEBUG_CTX(ctx, "Dump logPrefix, func, windowChange, marker",
            {"logPrefix", LogPrefix},
            {"func", __func__},
            {"windowChange", ev->Get()->ToString()},
            {"marker", "BSQ09"});
        const auto& record = ev->Get()->Record;
        if (record.GetDropConnection()) {
            ResetConnection(ctx, NKikimrProto::VDISK_ERROR_STATE, "VDisk disconnected due to error", TDuration::Seconds(10));
        } else if (record.HasWindow()) {
            const auto& window = record.GetWindow();
            HandleWindow(ctx, window);
            ResetWatchdogTimer(ctx.Monotonic());
            Pump(ctx);
        }
    }

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // CONNECT SECTOR
    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

    void UpdateRecoveryEpoch(ui64 epoch) {
        if (epoch && epoch != FlowRecord->RecoveryEpoch.load(std::memory_order_relaxed)) {
            FlowRecord->RecoveryEpoch.store(epoch, std::memory_order_release);
        }
    }

    void ResetConnection(const TActorContext& ctx, NKikimrProto::EReplyStatus status, const TString& errorReason,
            TDuration timeout) {
        FlowRecord->RecoveryEpoch.store(0, std::memory_order_release);
        switch (State) {
            case EState::INITIAL:
            case EState::CHECK_READINESS_SENT:
            case EState::EXPECT_READY_NOTIFY:
                break;

            case EState::READY:
                YDB_LOG_INFO_CTX(ctx, "Connection lost",
                    {"logPrefix", LogPrefix},
                    {"func", __func__},
                    {"status", NKikimrProto::EReplyStatus_Name(status)},
                    {"errorReason", errorReason},
                    {"timeout", timeout},
                    {"marker", "BSQ96"});
                ctx.Send(BlobStorageProxy, NActors::NewEvent<TEvProxyQueueState>(VDiskId, QueueId, false, false, false, nullptr));
                Drain(ctx, status, errorReason);
                break;
        }
        State = EState::INITIAL;
        ++CheckReadinessCookie;
        if (timeout != TDuration::Zero()) {
            ctx.Schedule(timeout, NActors::NewEvent<TEvRequestReadiness>(CheckReadinessCookie));
        } else {
            RequestReadiness(nullptr, ctx);
        }

        PostponePump = false;
        PostponePumpDelay = TDuration::Zero();
        PostponePumpLastInstant = TInstant();
    }

    void Drain(const TActorContext& ctx, NKikimrProto::EReplyStatus status, const TString& errorReason) {
        Queue.DrainQueue(status, TStringBuilder() << "BS_QUEUE: " << errorReason, VDiskId, ctx);
        DrainStatus(status, ctx);
        DrainAssimilate(status, errorReason, ctx);
    }

    void HandleConnected(TEvInterconnect::TEvNodeConnected::TPtr ev, const TActorContext& ctx) {
        if (ev->Get()->NodeId == RemoteVDisk.NodeId()) {
            Y_ABORT_UNLESS(!SessionId || SessionId == ev->Sender, "SessionId# %s Sender# %s", SessionId.ToString().data(),
                ev->Sender.ToString().data());
            SessionId = ev->Sender;

            if (ConnectionFailureTime) {
                YDB_LOG_INFO_CTX(ctx, "TEvNodeConnected connection was recovered",
                    {"logPrefix", LogPrefix},
                    {"func", __func__},
                    {"nodeId", ev->Get()->NodeId},
                    {"connectionFailureTime", ConnectionFailureTime},
                    {"marker", "BSQ20"});
                ConnectionFailureTime = TInstant();
            }
        }
    }

    void HandleDisconnected(TEvInterconnect::TEvNodeDisconnected::TPtr& ev, const TActorContext &ctx) {
        if (ev->Get()->NodeId == RemoteVDisk.NodeId()) {
            if (!ConnectionFailureTime) {
                ConnectionFailureTime = ctx.Now();
                YDB_LOG_INFO_CTX(ctx, "TEvNodeDisconnected",
                    {"logPrefix", LogPrefix},
                    {"func", __func__},
                    {"nodeId", ev->Get()->NodeId},
                    {"connectionFailureTime", ConnectionFailureTime},
                    {"marker", "BSQ13"});
            }

            ResetConnection(ctx, NKikimrProto::ERROR, "node disconnected", ReconnectTimeoutManager.GetTimeoutForNewRequest());
            Y_ABORT_UNLESS(!SessionId || SessionId == ev->Sender);
            SessionId = {};
        }
    }

    // issue TEvVCheckReadiness message to VDisk; we ask for session subscription and delivery tracking, thus there are
    // the following cases:
    // * message reaches original VDisk and the TEvVCheckReadinessResult message is issued
    // * message is not delivered and we receive TEvUndelivered from Interconnect
    // * connection to the node is lost and we get TEvNodeDisconnected
    void RequestReadiness(TEvRequestReadiness::TPtr ev, const TActorContext& ctx) {
        if (ev && ev->Get()->Cookie != CheckReadinessCookie) {
            return; // obsolete scheduled event
        }

        YDB_LOG_INFO_CTX(ctx, "Called",
            {"logPrefix", LogPrefix},
            {"func", __func__},
            {"checkReadinessCookie", CheckReadinessCookie},
            {"state", GetStateName()},
            {"connectionFailureTime", ConnectionFailureTime ? ConnectionFailureTime.ToString() : ""},
            {"marker", "BSQ16"});

        if (State != EState::INITIAL && State != EState::EXPECT_READY_NOTIFY) {
            return;
        }

        const bool notifyIfNotReady = State == EState::INITIAL; // only in initial state we want to subscribe for ready notifications

        const ui32 flags = IEventHandle::MakeFlags(InterconnectChannel,
                IEventHandle::FlagTrackDelivery | IEventHandle::FlagSubscribeOnSession);

        auto checkEv = std::make_unique<TEvBlobStorage::TEvVCheckReadiness>(notifyIfNotReady);
        auto& record = checkEv->Record;
        VDiskIDFromVDiskID(VDiskId, record.MutableVDiskID());
        if (RecentGroup) {
            record.MutableRecentGroup()->CopyFrom(*RecentGroup);
        }
        auto *qos = record.MutableQoS();
        qos->SetExtQueueId(QueueId);
        Queue.GetClientId().Serialize(qos);
        CheckReadinessSentAt = ctx.Monotonic();
        ctx.Send(RemoteVDisk, checkEv.release(), flags, CheckReadinessCookie);
        State = EState::CHECK_READINESS_SENT;

        // after sending TEvVCheckReadiness we can either get:
        // 1. TEvVCheckReadinessResult in case when everything is okay or almost okay
        // 2. TEvNodeDisconnected when something gone wrong
        // 3. TEvUndelivered when message couldn't be delivered
    }

    void ConnectionResetReqeuested(const TActorContext& ctx) {
        ResetConnection(ctx, NKikimrProto::ERROR, "connection reset requested",
                ReconnectTimeoutManager.GetTimeoutForNewRequest());
    }

    bool UsesPerPoolHugeBlobSize(const NKikimrBlobStorage::TVDiskCostSettings& settings) const {
        return Queue.GetClientId().GetType() == NBackpressure::EQueueClientType::DSProxy &&
            (settings.GetUsesPerPoolHugeBlobSize() || (RecentGroup && RecentGroup->GetMinHugeBlobSizeInBytes()) ||
                AppData()->FeatureFlags.GetEnablePerPoolHugeBlobSize() ||
                FlowRecord->ProxyMinHugeBlobInBytes.load(std::memory_order_relaxed));
    }

    void SendConnectedQueueState(const TActorContext& ctx, TMonotonic requestedAt, bool usesPerPoolHugeBlobSize) {
        ctx.Send(BlobStorageProxy, NActors::NewEvent<TEvProxyQueueState>(VDiskId, QueueId, true, ExtraBlockChecksSupport,
            Checksumming, Queue.GetCostModel(), requestedAt, usesPerPoolHugeBlobSize));
    }

    void HandleCheckReadiness(TEvBlobStorage::TEvVCheckReadinessResult::TPtr& ev, const TActorContext& ctx) {
        YDB_LOG_INFO_CTX(ctx, "TEvVCheckReadinessResult",
            {"logPrefix", LogPrefix},
            {"func", __func__},
            {"cookie", ev->Cookie},
            {"checkReadinessCookie", CheckReadinessCookie},
            {"state", GetStateName()},
            {"status", NKikimrProto::EReplyStatus_Name(ev->Get()->Record.GetStatus())},
            {"marker", "BSQ17"});

        if (State != EState::CHECK_READINESS_SENT || ev->Cookie != CheckReadinessCookie) {
            return; // we don't expect this message right now, or this is some race reply
        }

        ReconnectTimeoutManager.RequestCompleted();

        const auto& record = ev->Get()->Record;
        if (record.GetStatus() != NKikimrProto::NOTREADY) {
            ExtraBlockChecksSupport = record.GetExtraBlockChecksSupport();
            Checksumming = record.GetChecksumming();
            if (record.HasExpectedMsgId()) {
                Queue.SetMessageId(NBackpressure::TMessageId(record.GetExpectedMsgId()));
            }
            if (record.HasCostSettings()) {
                Queue.UpdateCostModel(ctx.Now(), TCostModel::FromReadiness(record.GetCostSettings(), GType));
            }
            UpdateRecoveryEpoch(record.GetRecoveryEpoch());
            SendConnectedQueueState(ctx, record.HasCostSettings() ? CheckReadinessSentAt : TMonotonic::Zero(),
                UsesPerPoolHugeBlobSize(record.GetCostSettings()));
            Queue.OnConnect();
            State = EState::READY;
        } else {
            // we're still not ready, but we're expecting notification; however, target VDisk could be killed and wiped
            // out and we will never get this notification
            ctx.Schedule(TDuration::Seconds(10), NActors::NewEvent<TEvRequestReadiness>(CheckReadinessCookie));
            State = EState::EXPECT_READY_NOTIFY;
        }
    }

    void HandleReadyNotify(const TActorContext& ctx) {
        YDB_LOG_INFO_CTX(ctx, "Received TEvVReadyNotify",
            {"logPrefix", LogPrefix},
            {"func", __func__},
            {"state", GetStateName()},
            {"marker", "BSQ18"});

        if (State == EState::EXPECT_READY_NOTIFY) {
            RequestReadiness(nullptr, ctx);
        }
    }

    void HandleUndelivered(TEvents::TEvUndelivered::TPtr &ev, const TActorContext &ctx) {
        if (!ConnectionFailureTime) {
            ConnectionFailureTime = ctx.Now();
        }

        YDB_LOG_INFO_CTX(ctx, "TEvUndelivered",
            {"logPrefix", LogPrefix},
            {"func", __func__},
            {"sender", ev->Sender},
            {"remoteVDisk", RemoteVDisk},
            {"sourceType", ev->Get()->SourceType},
            {"cookie", ev->Cookie},
            {"checkReadinessCookie", CheckReadinessCookie},
            {"state", GetStateName()},
            {"reason", ev->Get()->Reason},
            {"connectionFailureTime", ConnectionFailureTime},
            {"marker", "BSQ02"});

        if (ev->Sender == RemoteVDisk) {
            ResetConnection(ctx, NKikimrProto::ERROR, "event undelivered", ReconnectTimeoutManager.GetTimeoutForNewRequest());
        }
    }

    ////////////////////////////////////////////////////////////////////////
    // STATUS SECTOR
    ////////////////////////////////////////////////////////////////////////

    struct TStatusRequestItem {
        TVDiskID Target;
        TActorId Sender;
        ui64 Cookie;
    };

    TDeque<TStatusRequestItem> StatusRequests;
    size_t NumStatusRequestsInFlight = 0; // how many of the first StatusRequests are answered by the pending request
    ui64 StatusRequestCookie = 0; // 0 means there are no pending requests
    ui64 NextStatusRequestCookie = 1;

    void Handle(TEvBlobStorage::TEvVStatus::TPtr& ev, const TActorContext& ctx) {
        TStatusRequestItem request{GetQueueRequestVDiskId(ev->Get()->Record), ev->Sender, ev->Cookie};
        if (IsReady()) {
            StatusRequests.push_back(request);
            if (!StatusRequestCookie) {
                SendStatusRequest(ctx);
            }
        } else {
            SendStatusErrorResponse(request, NKikimrProto::NOTREADY, ctx);
        }
    }

    // The sender expects the status to be obtained after its request. The VDisk may have already answered the pending request, so
    // the ones received in the meantime wait for the next one.
    void SendStatusRequest(const TActorContext& ctx) {
        StatusRequestCookie = NextStatusRequestCookie++;
        NumStatusRequestsInFlight = StatusRequests.size();
        YDB_LOG_DEBUG_CTX(ctx, "Dump logPrefix, func, remoteVDisk, VDiskId, cookie, marker",
            {"logPrefix", LogPrefix},
            {"func", __func__},
            {"remoteVDisk", RemoteVDisk},
            {"VDiskId", VDiskId},
            {"cookie", StatusRequestCookie},
            {"marker", "BSQ33"});
        SendToVDisk(ctx, std::make_unique<TEvBlobStorage::TEvVStatus>(VDiskId), StatusRequestCookie);
    }

    void DrainStatus(NKikimrProto::EReplyStatus status, const TActorContext& ctx) {
        for (auto& request : std::exchange(StatusRequests, {})) {
            SendStatusErrorResponse(request, status, ctx);
        }
        NumStatusRequestsInFlight = 0;
        StatusRequestCookie = 0;
    }

    void Handle(TEvBlobStorage::TEvVStatusResult::TPtr& ev, const TActorContext& ctx) {
        if (!CheckReply(ev, ctx)) {
            return;
        }
        if (ev->Cookie != StatusRequestCookie) {
            // It's a response for an already replied request, just ignore it
            return;
        }
        UpdateRecoveryEpoch(ev->Get()->Record.GetRecoveryEpoch());
        for (; NumStatusRequestsInFlight; --NumStatusRequestsInFlight) {
            const TStatusRequestItem& request = StatusRequests.front();
            auto response = std::make_unique<TEvBlobStorage::TEvVStatusResult>();
            response->Record = ev->Get()->Record;
            ctx.Send(request.Sender, response.release(), 0, request.Cookie);
            StatusRequests.pop_front();
        }
        StatusRequestCookie = 0;
        if (StatusRequests) {
            SendStatusRequest(ctx);
        }

        ResetWatchdogTimer(ctx.Monotonic());
        Pump(ctx);
    }

    void SendStatusErrorResponse(const TStatusRequestItem& request, NKikimrProto::EReplyStatus status,
            const TActorContext& ctx) {
        if (IsStaleQueueRequest(request.Target, VDiskId)) {
            status = NKikimrProto::RACE;
        }
        YDB_LOG_DEBUG_CTX(ctx, "Dump logPrefix, func, status, VDiskId, cookie, marker",
            {"logPrefix", LogPrefix},
            {"func", __func__},
            {"status", status},
            {"VDiskId", VDiskId},
            {"cookie", request.Cookie},
            {"marker", "BSQ34"});
        auto response = std::make_unique<TEvBlobStorage::TEvVStatusResult>(status, VDiskId, false, false, false, 0);
        ctx.Send(request.Sender, response.release(), 0, request.Cookie);
    }

    struct TAssimilateRequest {
        TVDiskID Target;
        TActorId Sender;
        ui64 Cookie;
        TMonotonic Deadline;
    };

    // ordered by id, which is also the order of deadlines
    TMap<ui64, TAssimilateRequest> AssimilateRequests;
    ui64 NextAssimilateRequestCookie = 1;

    void Handle(TEvBlobStorage::TEvVAssimilate::TPtr& ev, const TActorContext& ctx) {
        TAssimilateRequest request{GetQueueRequestVDiskId(ev->Get()->Record), ev->Sender, ev->Cookie,
            ctx.Monotonic() + QueueWatchdogTimeout};
        if (IsReady()) {
            const ui64 id = NextAssimilateRequestCookie++;
            SendToVDisk(ctx, std::unique_ptr<IEventBase>(ev->Release().Release()), id, std::move(ev->TraceId));
            AssimilateRequests.emplace(id, request);
        } else {
            SendAssimilateErrorResponse(request, NKikimrProto::NOTREADY, "no connection", ctx);
        }
    }

    void DrainAssimilate(NKikimrProto::EReplyStatus status, const TString& errorReason, const TActorContext& ctx) {
        for (const auto& [id, request] : std::exchange(AssimilateRequests, {})) {
            SendAssimilateErrorResponse(request, status, errorReason, ctx);
        }
    }

    void SendAssimilateErrorResponse(const TAssimilateRequest& request, NKikimrProto::EReplyStatus status,
            const TString& errorReason, const TActorContext& ctx) {
        if (IsStaleQueueRequest(request.Target, VDiskId)) {
            status = NKikimrProto::RACE;
        }
        ctx.Send(request.Sender, new TEvBlobStorage::TEvVAssimilateResult(status, errorReason, VDiskId), 0,
            request.Cookie);
    }

    void ExpireAssimilateRequests(TMonotonic now, const TActorContext& ctx) {
        // the VDisk answers each assimilation batch within its work quantum, so a request this old is stuck even when
        // other traffic of this queue keeps the watchdog barrier moving
        while (!AssimilateRequests.empty() && AssimilateRequests.begin()->second.Deadline <= now) {
            const auto node = AssimilateRequests.extract(AssimilateRequests.begin());
            const TAssimilateRequest& request = node.mapped();
            SendAssimilateErrorResponse(request, NKikimrProto::ERROR, "assimilation request timed out", ctx);
        }
    }

    void Handle(TEvBlobStorage::TEvVAssimilateResult::TPtr& ev, const TActorContext& ctx) {
        if (!CheckReply(ev, ctx)) {
            return;
        }
        if (const auto it = AssimilateRequests.find(ev->Cookie); it != AssimilateRequests.end()) {
            const TAssimilateRequest& request = it->second;
            ctx.Send(request.Sender, ev->Release().Release(), 0, request.Cookie, std::move(ev->TraceId));
            AssimilateRequests.erase(it);
        }
        ResetWatchdogTimer(ctx.Monotonic());
    }

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // REQUEST TIME TRACKING AND REPORTING SYSTEM
    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////0

    TInstant RequestTimeTrackingUpdateTimestamp;
    static constexpr TDuration RequestTimeTrackingUpdateDuration = TDuration::MilliSeconds(100);
    static constexpr size_t RequestTimeTrackingHistoryItems = 128;
    std::array<TDuration, RequestTimeTrackingHistoryItems> RequestTimeTrackingQ;
    size_t RequestTimeTrackingIndex = 0;
    bool UpdateRequestTrackingStatsScheduled = false;
    TDuration WorstDuration = TDuration::Zero();
    bool RegisteredInUniversalScheduler = false;

    void HandleUpdateRequestTrackingStats(const TActorContext& ctx) {
        Y_ABORT_UNLESS(UpdateRequestTrackingStatsScheduled || RegisteredInUniversalScheduler);
        UpdateRequestTrackingStatsScheduled = false;
        UpdateRequestTrackingStats(ctx);
    }

    void UpdateRequestTrackingStats(const TActorContext& ctx) {
        const TInstant now = ctx.Now();
        if (!RequestTimeTrackingUpdateTimestamp) {
            RequestTimeTrackingUpdateTimestamp = now;
        }

        // set to true whether we should recalculate the predicted delay
        bool doUpdate = false;

        if (now > RequestTimeTrackingUpdateTimestamp) {
            // calculate number of periods we have to advance
            if (const size_t numPeriods = (now - RequestTimeTrackingUpdateTimestamp) / RequestTimeTrackingUpdateDuration) {
                RequestTimeTrackingUpdateTimestamp += RequestTimeTrackingUpdateDuration * numPeriods;
                if (numPeriods < RequestTimeTrackingHistoryItems) {
                    for (size_t k = 0; k < numPeriods; ++k) {
                        ++RequestTimeTrackingIndex;
                        RequestTimeTrackingIndex %= RequestTimeTrackingHistoryItems;
                        auto& m = RequestTimeTrackingQ[RequestTimeTrackingIndex];
                        if (m == WorstDuration) {
                            doUpdate = true; // recalculate the worst duration as we have dropped the maximum one from the queue
                        }
                        m = TDuration::Zero();
                    }
                } else {
                    RequestTimeTrackingQ.fill(TDuration::Zero());
                    WorstDuration = TDuration::Zero();
                }
            }
        }

        // update the worst request time, if any
        auto& m = RequestTimeTrackingQ[RequestTimeTrackingIndex];
        if (const auto time = Queue.GetWorstRequestProcessingTime(); time && *time > m) {
            m = *time;
            WorstDuration = Max(WorstDuration, m);
        }

        if (doUpdate) {
            WorstDuration = *std::max_element(RequestTimeTrackingQ.begin(), RequestTimeTrackingQ.end());
        }

        // set the value
        FlowRecord->SetPredictedDelayNs(WorstDuration.NanoSeconds());

        // set timer if we have job to do
        if (!RegisteredInUniversalScheduler && WorstDuration && !UpdateRequestTrackingStatsScheduled) {
            ctx.Schedule(TDuration::Seconds(1), NActors::NewEvent<TEvents::TEvWakeup>());
            UpdateRequestTrackingStatsScheduled = true;
        }

        LWPROBE(BackPressureRequestTrackingStats, RecentGroup->GetGroupID(), EPDiskType_Name(RecentGroup->GetDeviceType()), VDiskId.ToStringWOGeneration(), WorstDuration.MicroSeconds() / 1000.0);
    }

    ////////////////////////////////////////////////////////////////////////
    // STATES SECTOR
    ////////////////////////////////////////////////////////////////////////
    void Die(const TActorContext& ctx) override {
        YDB_LOG_DEBUG_CTX(ctx, "Terminating queue actor",
            {"logPrefix", LogPrefix},
            {"func", __func__},
            {"marker", "BSQ99"});
        if (RegisteredInUniversalScheduler) {
            RegisterActorInUniversalScheduler(SelfId(), nullptr, ctx.ActorSystem());
        }
        Unsubscribe(RemoteVDisk.NodeId(), ctx);
        FlowRecord->RecoveryEpoch.store(0, std::memory_order_release);
        Drain(ctx, NKikimrProto::ERROR, "BS_QUEUE terminated");
        return TActor::Die(ctx);
    }

    void Unsubscribe(const ui32 nodeId, const TActorContext& ctx) {
        ctx.Send(ctx.ActorSystem()->InterconnectProxy(nodeId), NActors::NewEvent<TEvents::TEvUnsubscribe>());
        SessionId = {};
    }

    void Handle(TEvRequestProxyQueueState::TPtr &ev, const TActorContext &ctx) {
        bool isConnected = State == EState::READY;
        YDB_LOG_DEBUG_CTX(ctx, "RequestProxyQueueState",
            {"logPrefix", LogPrefix},
            {"func", __func__},
            {"remoteVDisk", RemoteVDisk},
            {"VDiskId", VDiskId},
            {"isConnected", isConnected},
            {"marker", "BSQ35"});
        ctx.Send(ev->Sender, NActors::NewEvent<TEvProxyQueueState>(VDiskId, QueueId, isConnected, isConnected && ExtraBlockChecksSupport,
            isConnected && Checksumming, Queue.GetCostModel()));
    }

#define QueueRequestHFunc(TEvType) \
    case TEvType::EventType: { \
        TEvType::TPtr *x = reinterpret_cast<TEvType::TPtr *>(&ev); \
        HandleRequest<TEvType::TPtr, TEvType, TEvType##Result>(*x, this->ActorContext()); \
        break; \
    }
#define QueueRequestSpecialHFunc(TEvType, TEvResult) \
    case TEvType::EventType: { \
        TEvType::TPtr *x = reinterpret_cast<TEvType::TPtr *>(&ev); \
        HandleRequest<TEvType::TPtr, TEvType, TEvResult>(*x, this->ActorContext()); \
        break; \
    }

    void ChangeGroupInfo(const TBlobStorageGroupInfo& info, const TActorContext& ctx) {
        if (info.GroupGeneration > VDiskId.GroupGeneration) { // ignore any possible races with old generations
            const TActorId prevActorId = RemoteVDisk;
            ApplyGroupInfo(info);
            YDB_LOG_DEBUG_CTX(ctx, "ChangeGroupInfo",
                {"logPrefix", LogPrefix},
                {"func", __func__},
                {"reconnect", (prevActorId != RemoteVDisk ? "true" : "false")},
                {"state", GetStateName()},
                {"marker", "BSQ97"});
            if (prevActorId != RemoteVDisk) {
                Unsubscribe(prevActorId.NodeId(), ctx);
                ResetConnection(ctx, NKikimrProto::RACE, "target disk changed", TDuration::Zero());
            }
        }
    }

    void HandleGenerationChange(TEvVGenerationChange::TPtr& ev, const TActorContext& ctx) {
        YDB_LOG_DEBUG_CTX(ctx, "Dump logPrefix, func, ev, marker",
            {"logPrefix", LogPrefix},
            {"func", __func__},
            {"ev", ev->Get()->ToString()},
            {"marker", "BSQ98"});
        ChangeGroupInfo(*ev->Get()->NewInfo, ctx);
    }

    void HandlePostponedPump(const TActorContext& ctx) {
        Pump(ctx);
        PostponePump = false;
    }

    void StateFuncWrapper(STFUNC_SIG) {
        StateFunc(ev);
        UpdateWatchdogStatus(this->ActorContext());
    }

#if BSQUEUE_EVENT_COUNTERS

#define DEFINE_EVENTS(XX) \
    XX(TEvBlobStorage::EvVMovedPatch, EvVMovedPatch) \
    XX(TEvBlobStorage::EvVPut, EvVPut) \
    XX(TEvBlobStorage::EvVMultiPut, EvVMultiPut) \
    XX(TEvBlobStorage::EvVGet, EvVGet) \
    XX(TEvBlobStorage::EvVBlock, EvVBlock) \
    XX(TEvBlobStorage::EvVGetBlock, EvVGetBlock) \
    XX(TEvBlobStorage::EvVCollectGarbage, EvVCollectGarbage) \
    XX(TEvBlobStorage::EvVGetBarrier, EvVGetBarrier) \
    XX(TEvBlobStorage::EvVMovedPatchResult, EvVMovedPatchResult) \
    XX(TEvBlobStorage::EvVPutResult, EvVPutResult) \
    XX(TEvBlobStorage::EvVMultiPutResult, EvVMultiPutResult) \
    XX(TEvBlobStorage::EvVGetResult, EvVGetResult) \
    XX(TEvBlobStorage::EvVBlockResult, EvVBlockResult) \
    XX(TEvBlobStorage::EvVGetBlockResult, EvVGetBlockResult) \
    XX(TEvBlobStorage::EvVCollectGarbageResult, EvVCollectGarbageResult) \
    XX(TEvBlobStorage::EvVGetBarrierResult, EvVGetBarrierResult) \
    XX(EvRequestReadiness, EvRequestReadiness) \
    XX(TEvBlobStorage::EvVCheckReadinessResult, EvVCheckReadinessResult) \
    XX(TEvBlobStorage::EvVReadyNotify, EvVReadyNotify) \
    XX(TEvBlobStorage::EvVStatus, EvVStatus) \
    XX(TEvBlobStorage::EvVStatusResult, EvVStatusResult) \
    XX(TEvBlobStorage::EvVAssimilate, EvVAssimilate) \
    XX(TEvBlobStorage::EvVAssimilateResult, EvVAssimilateResult) \
    XX(TEvBlobStorage::EvRequestProxyQueueState, EvRequestProxyQueueState) \
    XX(TEvBlobStorage::EvVWindowChange, EvVWindowChange) \
    XX(TEvInterconnect::EvNodeConnected, EvNodeConnected) \
    XX(TEvInterconnect::EvNodeDisconnected, EvNodeDisconnected) \
    XX(TEvents::TSystem::Undelivered, Undelivered) \
    XX(EvQueueWatchdog, EvQueueWatchdog) \
    XX(TEvents::TSystem::Wakeup, Wakeup) \
    XX(TEvBlobStorage::EvVGenerationChange, EvVGenerationChange) \
    XX(EvPostponePump, EvPostponePump) \
    XX(TEvents::TSystem::Poison, Poison) \
    // END

#define XX(EVENT, NAME) ::NMonitoring::TDynamicCounters::TCounterPtr EventCounter##NAME;
    DEFINE_EVENTS(XX)
#undef XX

    void InitCounters() {
        auto group = Counters->GetSubgroup("subsystem", "events");
#define XX(EVENT, NAME) EventCounter##NAME = group->GetCounter(#NAME, true);
        DEFINE_EVENTS(XX)
#undef XX
    }

#else

    void InitCounters()
    {}

#endif

    STFUNC(StateFunc) {
        const ui32 type = ev->GetTypeRewrite();
#if BSQUEUE_EVENT_COUNTERS
        switch (type) {
#define XX(EVENT, NAME) case EVENT: ++*EventCounter##NAME; break;
            DEFINE_EVENTS(XX)
#undef XX
            default:
                Y_ABORT("unexpected event Type# 0x%08" PRIx32, type);
        }
#endif
        switch (type) {
            QueueRequestHFunc(TEvBlobStorage::TEvVMovedPatch)
            QueueRequestSpecialHFunc(TEvBlobStorage::TEvVPatchStart, TEvBlobStorage::TEvVPatchFoundParts)
            QueueRequestSpecialHFunc(TEvBlobStorage::TEvVPatchDiff, TEvBlobStorage::TEvVPatchResult)
            QueueRequestHFunc(TEvBlobStorage::TEvVPatchXorDiff)
            QueueRequestHFunc(TEvBlobStorage::TEvVPut)
            QueueRequestHFunc(TEvBlobStorage::TEvVMultiPut)
            QueueRequestHFunc(TEvBlobStorage::TEvVGet)
            QueueRequestHFunc(TEvBlobStorage::TEvVBlock)
            QueueRequestHFunc(TEvBlobStorage::TEvVGetBlock)
            QueueRequestHFunc(TEvBlobStorage::TEvVCollectGarbage)
            QueueRequestHFunc(TEvBlobStorage::TEvVGetBarrier)

            HFunc(TEvBlobStorage::TEvVMovedPatchResult, HandleResponse)
            HFunc(TEvBlobStorage::TEvVPatchFoundParts, HandleResponse)
            HFunc(TEvBlobStorage::TEvVPatchXorDiffResult, HandleResponse)
            HFunc(TEvBlobStorage::TEvVPatchResult, HandleResponse)
            HFunc(TEvBlobStorage::TEvVPutResult, HandleResponse)
            HFunc(TEvBlobStorage::TEvVMultiPutResult, HandleResponse)
            HFunc(TEvBlobStorage::TEvVGetResult, HandleResponse)
            HFunc(TEvBlobStorage::TEvVBlockResult, HandleResponse)
            HFunc(TEvBlobStorage::TEvVGetBlockResult, HandleResponse)
            HFunc(TEvBlobStorage::TEvVCollectGarbageResult, HandleResponse)
            HFunc(TEvBlobStorage::TEvVGetBarrierResult, HandleResponse)

            HFunc(TEvRequestReadiness, RequestReadiness)
            CFunc(TEvBlobStorage::EvBSQueueResetConnection, ConnectionResetReqeuested)
            HFunc(TEvBlobStorage::TEvVCheckReadinessResult, HandleCheckReadiness)
            CFunc(TEvBlobStorage::EvVReadyNotify, HandleReadyNotify)

            HFunc(TEvBlobStorage::TEvVStatus, Handle)
            HFunc(TEvBlobStorage::TEvVStatusResult, Handle)
            HFunc(TEvBlobStorage::TEvVAssimilate, Handle)
            HFunc(TEvBlobStorage::TEvVAssimilateResult, Handle)

            HFunc(TEvRequestProxyQueueState, Handle)

            HFunc(TEvBlobStorage::TEvVWindowChange, Handle)

            HFunc(TEvInterconnect::TEvNodeConnected, HandleConnected)
            HFunc(TEvInterconnect::TEvNodeDisconnected, HandleDisconnected)
            HFunc(TEvents::TEvUndelivered, HandleUndelivered)

            CFunc(EvQueueWatchdog, HandleWatchdog)
            CFunc(TEvents::TSystem::Wakeup, HandleUpdateRequestTrackingStats)

            HFunc(TEvVGenerationChange, HandleGenerationChange)

            CFunc(EvPostponedPump, HandlePostponedPump)

            CFunc(NActors::TEvents::TSystem::PoisonPill, Die)

            default:
                Y_ABORT("unexpected event Type# 0x%08" PRIx32, type);
        }
    }
};

} // NKikimr::NBsQueue

namespace NKikimr {

////////////////////////////////////////////////////////////////////////////
// QUEUE CREATOR
////////////////////////////////////////////////////////////////////////////
IActor* CreateVDiskBackpressureClient(const TIntrusivePtr<TBlobStorageGroupInfo>& info, TVDiskIdShort vdiskId,
        NKikimrBlobStorage::EVDiskQueueId queueId,const TIntrusivePtr<::NMonitoring::TDynamicCounters>& counters,
        const TBSProxyContextPtr& bspctx, const NBackpressure::TQueueClientId& clientId, const TString& queueName,
        ui32 interconnectChannel, bool local, TDuration watchdogTimeout,
        TIntrusivePtr<NBackpressure::TFlowRecord> &flowRecord, NMonitoring::TCountableBase::EVisibility visibility,
        bool useActorSystemTime, std::function<void(ui64)> onVGetResponse) {
    return new NBsQueue::TVDiskBackpressureClientActor(info, vdiskId, queueId, counters, bspctx, clientId, queueName,
        interconnectChannel, local, watchdogTimeout, flowRecord, visibility, useActorSystemTime, std::move(onVGetResponse));
}

} // NKikimr
