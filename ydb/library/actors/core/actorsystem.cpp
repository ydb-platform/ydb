#include "defs.h"
#include "subsystems/allocation_cache.h"
#include <ydb/library/actors/core/subsystems/async_frame_cache.h>
#include "debug.h"
#include "activity_guard.h"
#include "actorsystem.h"
#include "callstack.h"
#include "cpu_manager.h"
#include "mailbox.h"
#include "events.h"
#include "interconnect.h"
#include "servicemap.h"
#include "scheduler_queue.h"
#include "scheduler_actor.h"
#include "log.h"
#include "probes.h"
#include "ask.h"
#include "subsystems/stats.h"
#include "thread_context.h"
#include <ydb/library/actors/util/affinity.h>
#include <ydb/library/actors/util/datetime.h>
#include <ydb/library/actors/interconnect/events_local.h>
#include <util/generic/hash.h>
#include <util/generic/scope.h>
#include <util/system/backtrace.h>
#include <util/system/rwlock.h>
#include <util/random/random.h>
#include <ydb/library/actors/interconnect/rdma/mem_pool.h>
#include <ydb/library/actors/util/rc_buf.h>

namespace NActors {


    namespace {
        template<class TCallback>
        void ForEachSubSystem(
                TSubSystems& subsystems,
                const std::vector<size_t>& order,
                TCallback&& callback) {
            for (const size_t index : order) {
                callback(*subsystems[index]);
            }
        }

        template<class TCallback>
        void ForEachSubSystemReverse(
                TSubSystems& subsystems,
                const std::vector<size_t>& order,
                TCallback&& callback) {
            for (auto it = order.rbegin(); it != order.rend(); ++it) {
                callback(*subsystems[*it]);
            }
        }
    }

    LWTRACE_USING(ACTORLIB_PROVIDER);

    namespace {
        ui32 ExtractCurrentSenderActivityIndex() {
            if (!TlsActivationContext) {
                return Max<ui32>();
            }

            const TActorContext& ctx = TActivationContext::AsActorContext();
            if (IActor* actor = ctx.Mailbox.FindActor(ctx.SelfID.LocalId())) {
                return actor->GetActivityType().GetIndex();
            }
            if (IActor* actor = ctx.Mailbox.FindAlias(ctx.SelfID.LocalId())) {
                return actor->GetActivityType().GetIndex();
            }
            return Max<ui32>();
        }

        TString ExtractForwardedEventTypeName(const IEventHandle& ev) {
            if (ev.HasEvent()) {
                return ev.GetTypeName();
            }
            return Sprintf("0x%08" PRIx32, ev.Type);
        }

        TString ExtractCurrentStackTrace() {
            TBackTrace backTrace;
            backTrace.Capture();
            return backTrace.PrintToString();
        }
    } // namespace

    TActorSetupCmd::TActorSetupCmd()
        : MailboxType(TMailboxType::HTSwap)
        , PoolId(0)
        , Actor(nullptr)
    {
    }

    TActorSetupCmd::TActorSetupCmd(TActorSetupCmd&&) = default;
    TActorSetupCmd& TActorSetupCmd::operator=(TActorSetupCmd&&) = default;
    TActorSetupCmd::~TActorSetupCmd() = default;

    TActorSetupCmd::TActorSetupCmd(IActor* actor, TMailboxType::EType mailboxType, ui32 poolId)
        : MailboxType(mailboxType)
        , PoolId(poolId)
        , Actor(actor)
    {
    }

    TActorSetupCmd::TActorSetupCmd(std::unique_ptr<IActor> actor, TMailboxType::EType mailboxType, ui32 poolId)
        : MailboxType(mailboxType)
        , PoolId(poolId)
        , Actor(std::move(actor))
    {
    }

    void TActorSetupCmd::Set(std::unique_ptr<IActor> actor, TMailboxType::EType mailboxType, ui32 poolId) {
        MailboxType = mailboxType;
        PoolId = poolId;
        Actor = std::move(actor);
    }

    struct TActorSystem::TServiceMap : TNonCopyable {
        NActors::TServiceMap<TActorId, TActorId, TActorId::THash> LocalMap;
        TTicketLock Lock;

        TActorId RegisterLocalService(const TActorId& serviceId, const TActorId& actorId) {
            TTicketLock::TGuard guard(&Lock);
            const TActorId old = LocalMap.Update(serviceId, actorId);
            return old;
        }

        TActorId LookupLocal(const TActorId& x) {
            return LocalMap.Find(x);
        }
    };

    TRdmaAllocatorWithFallback::TRdmaAllocatorWithFallback(std::shared_ptr<NInterconnect::NRdma::IMemPool>  memPool) noexcept
        : RdmaMemPool(memPool)
    {}

    TRcBuf TRdmaAllocatorWithFallback::AllocRcBuf(size_t size, size_t headRoom, size_t tailRoom) noexcept {
        std::optional<TRcBuf> buf = TryAllocRdmaRcBuf<false>(size, headRoom, tailRoom);
        if (!buf) {
            return GetDefaultRcBufAllocator()->AllocRcBuf(size, headRoom, tailRoom);
        }
        return buf.value();
    }

    TRcBuf TRdmaAllocatorWithFallback::AllocPageAlignedRcBuf(size_t size, size_t tailRoom) noexcept {
        std::optional<TRcBuf> buf = TryAllocRdmaRcBuf<true>(size, 0, tailRoom);
        if (!buf) {
            return GetDefaultRcBufAllocator()->AllocPageAlignedRcBuf(size, tailRoom);
        }
        return buf.value();
    }

    template<bool pageAligned>
    std::optional<TRcBuf> TRdmaAllocatorWithFallback::TryAllocRdmaRcBuf(size_t size, size_t headRoom, size_t tailRoom) noexcept {
        std::optional<TRcBuf> buf = RdmaMemPool->AllocRcBuf(size + headRoom + tailRoom,
            pageAligned ? NInterconnect::NRdma::IMemPool::PAGE_ALIGNED : NInterconnect::NRdma::IMemPool::EMPTY);
        if (!buf) {
            return {};
        }
        buf->TrimFront(size + tailRoom);
        buf->TrimBack(size);
        return buf;
    }

    class TActorSystem::TSafeSenderSubSystem final : public ISubSystem {
    public:
        const std::shared_ptr<TSafeSender> Sender = std::make_shared<TSafeSender>();

        void Enable(TActorSystem& system) {
            TGuard guard(Sender->Lock);
            Sender->System = &system;
        }

        void Disable() {
            TGuard guard(Sender->Lock);
            Sender->System = nullptr;
            Sender->SendsDrained.WaitI(Sender->Lock, [&] {
                return Sender->ActiveSends == 0;
            });
        }
    };

    bool TActorSystem::TSafeSender::Send(std::unique_ptr<IEventHandle> event) const {
        TActorSystem* system;
        {
            TGuard guard(Lock);
            system = System;
            if (!system) {
                return false;
            }
            ++ActiveSends;
        }

        // Keep dispatch alive without holding the gate across executor code.
        Y_DEFER {
            TGuard guard(Lock);
            if (--ActiveSends == 0) {
                SendsDrained.Signal();
            }
        };
        return system->Send(std::move(event));
    }

    std::shared_ptr<const TActorSystem::TSafeSender> TActorSystem::GetSafeSender() const {
        return GetSubSystem<TSafeSenderSubSystem>()->Sender;
    }

    TActorSystem::TActorSystem(THolder<TActorSystemSetup>& setup, void* appData,
                               TIntrusivePtr<NLog::TSettings> loggerSettings)
        : NodeId(setup->NodeId)
        , CpuManager(new TCpuManager(setup))
        , ExecutorPoolCount(CpuManager->GetExecutorsCount())
        , Scheduler(setup->Scheduler)
        , InterconnectCount((ui32)setup->Interconnect.ProxyActors.size())
        , CurrentTimestamp(0)
        , CurrentMonotonic(0)
        , CurrentIDCounter(RandomNumber<ui64>())
        , RcBufAllocator(setup->RcBufAllocator ? setup->RcBufAllocator.get() : GetDefaultRcBufAllocator())
        , SystemSetup(setup.Release())
        , DefSelfID(NodeId, "actorsystem")
        , AppData0(appData)
        , LoggerSettings0(loggerSettings)
    {
        ServiceMap.Reset(new TServiceMap());
        SubSystems = std::move(SystemSetup->SubSystems);
        RegisterSubSystem(std::make_unique<TSafeSenderSubSystem>());
        if (!GetSubSystem<TAllocationCacheSubSystem>()) {
            RegisterSubSystem(std::unique_ptr<TAllocationCacheSubSystem>(new TAllocationCacheSubSystem));
        }
        if (!GetSubSystem<TAsyncFrameCache>()) {
            RegisterSubSystem(std::make_unique<TAsyncFrameCache>());
        }
        if (!GetSubSystem<TActorSystemStatsSubSystem>()) {
            RegisterSubSystem(MakeActorSystemStatsSubSystem(CpuManager.Get()));
        }
        for (auto& callback : SystemSetup->OnActorSystemCreated) {
            callback(this);
        }
    }

    TActorSystem::~TActorSystem() {
        Cleanup();
    }

	bool TActorSystem::IsStopped() {
		if (!TlsActivationContext) {
			return true;
		}
		return TlsActivationContext->ActorSystem()->StopExecuted || !TlsActivationContext->ActorSystem()->StartExecuted;
	}

	static void CheckEventMemory(IEventBase* ev) {
        if constexpr (!NSan::MSanIsOn()) {
            return;
        }

        class TSerializerChecker : public TChunkSerializer {
            char Buffer[4096];
            int64_t Size = 0;
            bool BufferGivenAway = false;

        public:
            ~TSerializerChecker() {
                if (BufferGivenAway) {
                    NSan::CheckMemIsInitialized(Buffer, sizeof(Buffer));
                }
            }

            bool Next(void **data, int *size) override {
                if (BufferGivenAway) {
                    NSan::CheckMemIsInitialized(Buffer, sizeof(Buffer));
                }
#if defined(_msan_enabled_)
                __msan_allocated_memory(Buffer, sizeof(Buffer));
#endif
                *data = Buffer;
                *size = sizeof(Buffer);
                Size += *size;
                BufferGivenAway = true;
                return true;
            }

            void BackUp(int count) override {
                if (!count && !BufferGivenAway) {
                    // this mitigates a bug in protobuf implementation -- sometimes BackUp() gets called without mandatory preceding Next()
                    return;
                }
                Y_ABORT_UNLESS(BufferGivenAway);
                Y_ABORT_UNLESS(count <= static_cast<int>(sizeof(Buffer)));
                NSan::CheckMemIsInitialized(Buffer, sizeof(Buffer) - count);
                Y_ABORT_UNLESS(count <= Size);
                Size -= count;
                BufferGivenAway = false;
            }

            int64_t ByteCount() const override {
                return Size;
            }

            bool WriteAliasedRaw(const void *data, int size) override {
                if (BufferGivenAway) {
                    NSan::CheckMemIsInitialized(Buffer, sizeof(Buffer));
                    BufferGivenAway = false;
                }
                NSan::CheckMemIsInitialized(data, size);
                Size += size;
                return true;
            }

            bool AllowsAliasing() const override {
                return true;
            }

            bool WriteRope(const TRope *rope) override {
                for (auto iter = rope->Begin(); iter.Valid(); iter.AdvanceToNextContiguousBlock()) {
                    if (!WriteAliasedRaw(iter.ContiguousData(), iter.ContiguousSize())) {
                        return false;
                    }
                }
                return true;
            }

            bool WriteString(const TString *s) override {
                return WriteAliasedRaw(s->data(), s->size());
            }

            NProtoBuf::io::CodedOutputStream *GetCodedOutputStream() override {
                return nullptr;
            }
        };

        TSerializerChecker checker;
        const bool success = ev->SerializeToArcadiaStream(&checker);
        Y_ABORT_UNLESS(success);
    }

    static void CheckEventMemory(const TIntrusivePtr<TEventSerializedData>& buffer) {
        for (auto iter = buffer->GetBeginIter(); iter.Valid(); iter.AdvanceToNextContiguousBlock()) {
            NSan::CheckMemIsInitialized(iter.ContiguousData(), iter.ContiguousSize());
        }
    }

    template <TActorSystem::TEPSendFunction EPSpecificSend>
    bool TActorSystem::GenericSend(std::unique_ptr<IEventHandle>&& ev) const {
        if (Y_UNLIKELY(!ev))
            return false;

        if (Y_UNLIKELY(ev->Flags & IEventHandle::FlagSystemMessage)) {
            switch (ev->Type) {
                case TEvents::TSystem::CheckActorLiveness: {
                    const TActorId recipient = ev->GetRecipientRewrite();
                    const ui32 recipientNodeId = recipient.NodeId();
                    if (recipientNodeId != NodeId && recipientNodeId != 0) {
                        // TODO: Support distributed actor liveness checks
                        // through interconnect. Liveness events are local-only
                        // for now.
                        return Send(std::make_unique<IEventHandle>(
                            TEvents::TSystem::ActorLivenessUnsure,
                            0,
                            ev->Sender,
                            recipient,
                            nullptr,
                            ev->Cookie,
                            nullptr,
                            std::move(ev->TraceId)));
                    }
                    break;
                }
                default:
                    break;
            }
        }

        TInternalActorTypeGuard<EInternalActorSystemActivity::ACTOR_SYSTEM_SEND, false> activityGuard;
#ifdef USE_ACTOR_CALLSTACK
        ev->Callstack.TraceIfEmpty();
#endif

        TActorId recipient = ev->GetRecipientRewrite();
        const ui32 recpNodeId = recipient.NodeId();

        if (recpNodeId != NodeId && recpNodeId != 0) {
            // if recipient is not local one - rewrite with forward instruction
            Y_DEBUG_ABORT_UNLESS(!ev->HasEvent() || ev->GetBase()->IsSerializable());
            if (ev->HasEvent()) {
                CheckEventMemory(ev->GetBase());
            }
            if (ev->HasBuffer()) {
                CheckEventMemory(ev->GetChainBuffer());
            }
            Y_ENSURE(ev->Recipient == recipient,
                "Event rewrite from " << ev->Recipient << " to " << recipient << " would be lost via interconnect");
            recipient = InterconnectProxy(recpNodeId);
            if (ev->Flags & IEventHandle::FlagSubscribeOnSession) {
                const TActorId originalRecipient = ev->Recipient;
                const TActorId sender = ev->Sender;
                const ui64 cookie = ev->Cookie;
                const ui32 flags = ev->Flags & ~IEventHandle::FlagSubscribeOnSession;
                const TActorId forwardOnNondeliveryRecipient = ev->GetForwardOnNondeliveryRecipient();
                const TActorId* forwardOnNondelivery = forwardOnNondeliveryRecipient
                    ? &forwardOnNondeliveryRecipient
                    : nullptr;
                auto traceId = ev->TraceId.Clone();
                const ui32 activityIndex = ExtractCurrentSenderActivityIndex();
                const bool collectTrace = SystemSetup->InterconnectCollectSubscriptionStackTrace;
                const TString eventTypeName = collectTrace
                    ? ExtractForwardedEventTypeName(*ev)
                    : TString();
                const TString stackTrace = collectTrace
                    ? ExtractCurrentStackTrace()
                    : TString();
                auto wrapped = std::make_unique<IEventHandle>(originalRecipient, sender,
                    new TEvForwardSubscribeSession(ev.release(), activityIndex, eventTypeName, stackTrace),
                    flags, cookie, forwardOnNondelivery, std::move(traceId));
                wrapped->Rewrite(TEvForwardSubscribeSession::EventType, recipient);
                ev = std::move(wrapped);
            } else {
                ev->Rewrite(TEvInterconnect::EvForward, recipient);
            }
        }
        if (recipient.IsService()) {
            TActorId target = ServiceMap->LookupLocal(recipient);
            if (!target && IsInterconnectProxyId(recipient) && ProxyWrapperFactory) {
                const TActorId actorId = ProxyWrapperFactory(const_cast<TActorSystem*>(this),
                    GetInterconnectProxyNode(recipient));
                with_lock(ProxyCreationLock) {
                    target = ServiceMap->LookupLocal(recipient);
                    if (!target) {
                        target = actorId;
                        ServiceMap->RegisterLocalService(recipient, target);
                        DynamicProxies.push_back(target);
                    }
                }
                if (target != actorId) {
                    // a race has occured, terminate newly created actor
                    Send(new IEventHandle(TEvents::TSystem::Poison, 0, actorId, {}, nullptr, 0));
                }
            }
            recipient = target;
            ev->Rewrite(ev->GetTypeRewrite(), recipient);
        }

        Y_DEBUG_ABORT_UNLESS(recipient == ev->GetRecipientRewrite());
        const ui32 recpPool = recipient.PoolID();
        if (recipient && recpPool < ExecutorPoolCount) {
            if ((CpuManager->GetExecutorPool(recpPool)->*EPSpecificSend)(ev)) {
                return true;
            }
        }
        if (ev) {
            Send(IEventHandle::ForwardOnNondelivery(std::move(ev), TEvents::TEvUndelivered::ReasonActorUnknown));
        }
        return false;
    }

    template
    bool TActorSystem::GenericSend<&IExecutorPool::Send>(std::unique_ptr<IEventHandle>&& ev) const;
    template
    bool TActorSystem::GenericSend<&IExecutorPool::SpecificSend>(std::unique_ptr<IEventHandle>&& ev) const;

    bool TActorSystem::Send(const TActorId& recipient, IEventBase* ev, ui32 flags, ui64 cookie) const {
        return this->Send(new IEventHandle(recipient, DefSelfID, ev, flags, cookie));
    }

    bool TActorSystem::SpecificSend(std::unique_ptr<IEventHandle>&& ev) const {
        return this->GenericSend<&IExecutorPool::SpecificSend>(std::move(ev));
    }

    bool TActorSystem::SpecificSend(std::unique_ptr<IEventHandle>&& ev, ESendingType sendingType) const {
        if (!TlsThreadContext) {
            return this->GenericSend<&IExecutorPool::Send>(std::move(ev));
        } else {
            ESendingType previousType = TlsThreadContext->ExchangeSendingType(sendingType);
            bool isSent = this->GenericSend<&IExecutorPool::SpecificSend>(std::move(ev));
            TlsThreadContext->SetSendingType(previousType);
            return isSent;
        }
    }

    void TActorSystem::Schedule(TInstant deadline, TAutoPtr<IEventHandle> ev, ISchedulerCookie* cookie) const {
        Schedule(deadline - Timestamp(), ev, cookie);
    }

    void TActorSystem::Schedule(TMonotonic deadline, TAutoPtr<IEventHandle> ev, ISchedulerCookie* cookie) const {
        const auto current = Monotonic();
        if (deadline < current)
            deadline = current;

        TTicketLock::TGuard guard(&ScheduleLock);
        ScheduleQueue->Writer.Push(deadline.MicroSeconds(), ev.Release(), cookie);
    }

    void TActorSystem::Schedule(TDuration delta, TAutoPtr<IEventHandle> ev, ISchedulerCookie* cookie) const {
        const auto deadline = Monotonic() + delta;

        TTicketLock::TGuard guard(&ScheduleLock);
        ScheduleQueue->Writer.Push(deadline.MicroSeconds(), ev.Release(), cookie);
    }

    NThreading::TFuture<THolder<IEventBase>> TActorSystem::AskGeneric(TMaybe<ui32> expectedEventType,
                                                                      TActorId recipient, THolder<IEventBase> event,
                                                                      TDuration timeout) {
        auto promise = NThreading::NewPromise<THolder<IEventBase>>();
        Register(MakeAskActor(expectedEventType, recipient, std::move(event), timeout, promise).Release());
        return promise.GetFuture();
    }

    ui64 TActorSystem::AllocateIDSpace(ui64 count) {
        Y_DEBUG_ABORT_UNLESS(count < Max<ui32>() / 65536);

        static_assert(sizeof(TAtomic) == sizeof(ui64), "expect sizeof(TAtomic) == sizeof(ui64)");

        // get high 32 bits as seconds from epoch
        // it could wrap every century, but we don't expect any actor-reference to live this long so such wrap will do no harm
        const ui64 timeFromEpoch = TInstant::MicroSeconds(RelaxedLoad(&CurrentTimestamp)).Seconds();

        // get low 32 bits as counter value
        ui32 lowPartEnd = (ui32)(AtomicAdd(CurrentIDCounter, count));
        while (lowPartEnd < count) // if our request crosses 32bit boundary - retry
            lowPartEnd = (ui32)(AtomicAdd(CurrentIDCounter, count));

        const ui64 lowPart = lowPartEnd - count;
        const ui64 ret = (timeFromEpoch << 32) | lowPart;

        return ret;
    }

    TActorId TActorSystem::InterconnectProxy(ui32 destinationNode) const {
        // Sparse startup tables may have no proxy for a node added later.
        if (destinationNode < InterconnectCount && Interconnect[destinationNode])
            return Interconnect[destinationNode];
        else if (destinationNode && destinationNode != NodeId)
            return MakeInterconnectProxyId(destinationNode);
        else
            return TActorId();
    }

    ui32 TActorSystem::BroadcastToProxies(const std::function<IEventHandle*(const TActorId&)>& eventFabric) {
        // TODO: get rid of this method
        ui32 res = 0;
        for (ui32 i = 0; i < InterconnectCount; ++i) {
            Send(eventFabric(Interconnect[i]));
            ++res;
        }

        auto guard = Guard(ProxyCreationLock);
        for (size_t i = 0; i < DynamicProxies.size(); ++i) {
            const TActorId actorId = DynamicProxies[i];
            auto unguard = Unguard(guard);
            Send(eventFabric(actorId));
            ++res;
        }

        return res;
    }

    TActorId TActorSystem::LookupLocalService(const TActorId& x) const {
        return ServiceMap->LookupLocal(x);
    }

    TActorId TActorSystem::RegisterLocalService(const TActorId& serviceId, const TActorId& actorId) {
        // TODO: notify old actor about demotion
        return ServiceMap->RegisterLocalService(serviceId, actorId);
    }

    void TActorSystem::Start() {
        ACTORLIB_DEBUG(EDebugLevel::ActorSystem, "TActorSystem::Start");
        Y_ABORT_UNLESS(!StartExecuted.exchange(true));

        auto subSystemOrder = ResolveSubSystemDependencies(SubSystems);
        Y_ABORT_UNLESS(subSystemOrder.has_value(),
            "cyclic actor subsystem dependency detected");
        SubSystemOrder = std::move(*subSystemOrder);

        ForEachSubSystem(SubSystems, SubSystemOrder, [this](ISubSystem& subsystem) {
            subsystem.OnBeforeStart(*this);
        });

        ScheduleQueue.Reset(new NSchedulerQueue::TQueueType());
        TVector<NSchedulerQueue::TReader*> scheduleReaders;
        scheduleReaders.push_back(&ScheduleQueue->Reader);
        CpuManager->PrepareStart(scheduleReaders, this);
        Scheduler->Prepare(this, &CurrentTimestamp, &CurrentMonotonic);
        Scheduler->PrepareSchedules(&scheduleReaders.front(), (ui32)scheduleReaders.size());

        ACTORLIB_DEBUG(EDebugLevel::ActorSystem, "TActorSystem::Start: setup interconnect proxies start");
        // setup interconnect proxies
        {
            TInterconnectSetup& setup = SystemSetup->Interconnect;
            Interconnect.Reset(new TActorId[InterconnectCount + 1]);
            for (ui32 i = 0, e = InterconnectCount; i != e; ++i) {
                TActorSetupCmd& x = setup.ProxyActors[i];
                if (x.Actor) {
                    Interconnect[i] = Register(x.Actor.release(), x.MailboxType, x.PoolId, i);
                    Y_ABORT_UNLESS(!!Interconnect[i]);
                }
            }
            ProxyWrapperFactory = std::move(SystemSetup->Interconnect.ProxyWrapperFactory);
        }

        ACTORLIB_DEBUG(EDebugLevel::ActorSystem, "TActorSystem::Start: setup local services start");
        // setup local services
        {
            for (ui32 i = 0, e = (ui32)SystemSetup->LocalServices.size(); i != e; ++i) {
                std::pair<TActorId, TActorSetupCmd>& x = SystemSetup->LocalServices[i];
                const TActorId xid = Register(x.second.Actor.release(), x.second.MailboxType, x.second.PoolId, i);
                Y_ABORT_UNLESS(!!xid);
                if (!!x.first)
                    RegisterLocalService(x.first, xid);
            }
        }

        Scheduler->PrepareStart();
        ExecutorThreadsPrepared = true;
        GetSubSystem<TSafeSenderSubSystem>()->Enable(*this);
        CpuManager->Start();
        Send(MakeSchedulerActorId(), new TEvSchedulerInitialize(scheduleReaders, &CurrentTimestamp, &CurrentMonotonic));
        Scheduler->Start();

        ForEachSubSystem(SubSystems, SubSystemOrder, [this](ISubSystem& subsystem) {
            subsystem.OnAfterStart(*this);
        });
        ACTORLIB_DEBUG(EDebugLevel::ActorSystem, "TActorSystem::Start: started");
    }

    void TActorSystem::Stop() {
        ACTORLIB_DEBUG(EDebugLevel::ActorSystem, "TActorSystem::Stop");
        if (!StartExecuted.load() || StopExecuted.exchange(true)) {
            ACTORLIB_DEBUG(EDebugLevel::ActorSystem, "TActorSystem::Stop: already stopped");
            return;
        }

        GetSubSystem<TSafeSenderSubSystem>()->Disable();
        ForEachSubSystemReverse(SubSystems, SubSystemOrder, [this](ISubSystem& subsystem) {
            subsystem.OnBeforeStop(*this);
        });

        for (auto&& fn : std::exchange(DeferredPreStop, {})) {
            fn();
        }

        Scheduler->PrepareStop();
        CpuManager->PrepareStop();
        Scheduler->Stop();
        CpuManager->Shutdown();

        ForEachSubSystemReverse(SubSystems, SubSystemOrder, [this](ISubSystem& subsystem) {
            subsystem.OnAfterStop(*this);
        });
        ACTORLIB_DEBUG(EDebugLevel::ActorSystem, "TActorSystem::Stop: stopped");
    }

    void TActorSystem::Cleanup() {
        ACTORLIB_DEBUG(EDebugLevel::ActorSystem, "TActorSystem::Cleanup");
        Stop();
        if (!StartExecuted.load() || CleanupExecuted.exchange(true)) {
            ACTORLIB_DEBUG(EDebugLevel::ActorSystem, "TActorSystem::Cleanup: already cleaned up");
            return;
        }
        CpuManager->Cleanup();
        Scheduler.Destroy();
        ACTORLIB_DEBUG(EDebugLevel::ActorSystem, "TActorSystem::Cleanup: cleaned up");
    }

    float TActorSystem::GetPoolMaxThreadsCount(ui32 poolId) const {
        return CpuManager->GetExecutorPool(poolId)->GetMaxThreadCount();
    }

    std::optional<TCpuMask> TActorSystem::GetExecutorPoolAffinity(ui32 poolId) const {
        return CpuManager->GetExecutorPoolAffinity(poolId);
    }

    TVector<IExecutorPool*> TActorSystem::GetBasicExecutorPools() const {
        return CpuManager->GetBasicExecutorPools();
    }

    void TActorSystem::PrepareExecutorThread(TThreadContext* context) {
        Y_ABORT_UNLESS(!ExecutorThreadsPrepared, "executor contexts must be prepared before threads start");
        ForEachSubSystem(SubSystems, SubSystemOrder, [context](ISubSystem& subsystem) {
            subsystem.OnExecutorThreadPrepare(context);
        });
    }

    void TActorSystem::InitializeExecutorThread(TThreadContext* context) {
        ForEachSubSystem(SubSystems, SubSystemOrder, [context](ISubSystem& subsystem) {
            subsystem.OnExecutorThreadStart(context);
        });
    }

    void TActorSystem::CleanupExecutorThread(TThreadContext* context) {
        ForEachSubSystemReverse(SubSystems, SubSystemOrder, [context](ISubSystem& subsystem) {
            subsystem.OnExecutorThreadStop(context);
        });
    }

}
