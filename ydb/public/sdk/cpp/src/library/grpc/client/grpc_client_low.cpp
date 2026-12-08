#include "grpc_client_low.h"

#include <grpc/support/log.h>

#include <library/cpp/containers/stack_vector/stack_vec.h>

#include <util/system/thread.h>
#include <util/random/random.h>

#if !defined(_WIN32) && !defined(_WIN64)
#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#endif

#if !defined(YDB_DISABLE_GRPC_SOCKET_MUTATOR)
#include <contrib/libs/grpc/src/core/lib/iomgr/socket_mutator.h>
#endif

#include <format>

namespace NYdbGrpc::inline Dev {

void EnableGRpcTracing() {
    grpc_tracer_set_enabled("tcp", true);
    grpc_tracer_set_enabled("client_channel", true);
    grpc_tracer_set_enabled("channel", true);
    grpc_tracer_set_enabled("api", true);
    grpc_tracer_set_enabled("connectivity_state", true);
    grpc_tracer_set_enabled("handshaker", true);
    grpc_tracer_set_enabled("http", true);
    grpc_tracer_set_enabled("http2_stream_state", true);
    grpc_tracer_set_enabled("op_failure", true);
    grpc_tracer_set_enabled("timer", true);
    gpr_set_log_verbosity(GPR_LOG_SEVERITY_DEBUG);
}

#if !defined(YDB_DISABLE_GRPC_SOCKET_MUTATOR)
class TGRpcSocketMutator : public grpc_socket_mutator {
public:
    TGRpcSocketMutator(bool isKeepAliveEnabled, int idle, int count, int interval, bool tcpNoDelay)
        : IsKeepAliveEnabled_(isKeepAliveEnabled)
        , Idle_(idle)
        , Count_(count)
        , Interval_(interval)
        , TcpNoDelay_(tcpNoDelay)
    {
        grpc_socket_mutator_init(this, &VTable);
    }
private:
    static TGRpcSocketMutator* Cast(grpc_socket_mutator* mutator) {
        return static_cast<TGRpcSocketMutator*>(mutator);
    }

    template<typename TVal>
    bool SetOption(int fd, int level, int optname, const TVal& value) {
        return setsockopt(fd, level, optname, reinterpret_cast<const char*>(&value), sizeof(value)) == 0;
    }
    bool SetOption(int fd) {
        if (IsKeepAliveEnabled_) {
            if (!SetOption(fd, SOL_SOCKET, SO_KEEPALIVE, 1)) {
                std::cerr << std::format("Failed to set SO_KEEPALIVE option: {}", strerror(errno)) << std::endl;
                return false;
            }
#ifdef _linux_
            if (Idle_ && !SetOption(fd, IPPROTO_TCP, TCP_KEEPIDLE, Idle_)) {
                std::cerr << std::format("Failed to set TCP_KEEPIDLE option: {}", strerror(errno)) << std::endl;
                return false;
            }
            if (Count_ && !SetOption(fd, IPPROTO_TCP, TCP_KEEPCNT, Count_)) {
                std::cerr << std::format("Failed to set TCP_KEEPCNT option: {}", strerror(errno)) << std::endl;
                return false;
            }
            if (Interval_ && !SetOption(fd, IPPROTO_TCP, TCP_KEEPINTVL, Interval_)) {
                std::cerr << std::format("Failed to set TCP_KEEPINTVL option: {}", strerror(errno)) << std::endl;
                return false;
            }
#endif
        }

        if (!SetOption(fd, IPPROTO_TCP, TCP_NODELAY, static_cast<int>(TcpNoDelay_))) {
            std::cerr << std::format("Failed to set TCP_NODELAY option: {}", strerror(errno)) << std::endl;
            return false;
        }

        return true;
    }
    static bool Mutate(int fd, grpc_socket_mutator* mutator) {
        auto self = Cast(mutator);
        return self->SetOption(fd);
    }
    static int Compare(grpc_socket_mutator* a, grpc_socket_mutator* b) {
        const auto* selfA = Cast(a);
        const auto* selfB = Cast(b);
        auto tupleA = std::make_tuple(selfA->IsKeepAliveEnabled_, selfA->Idle_, selfA->Count_, selfA->Interval_, selfA->TcpNoDelay_);
        auto tupleB = std::make_tuple(selfB->IsKeepAliveEnabled_, selfB->Idle_, selfB->Count_, selfB->Interval_, selfB->TcpNoDelay_);
        return tupleA < tupleB ? -1 : tupleA > tupleB ? 1 : 0;
    }
    static void Destroy(grpc_socket_mutator* mutator) {
        delete Cast(mutator);
    }
    static bool Mutate2(const grpc_mutate_socket_info* info, grpc_socket_mutator* mutator) {
        auto self = Cast(mutator);
        return self->SetOption(info->fd);
    }

    static grpc_socket_mutator_vtable VTable;
    const bool IsKeepAliveEnabled_;
    const int Idle_;
    const int Count_;
    const int Interval_;
    const bool TcpNoDelay_;
};

grpc_socket_mutator_vtable TGRpcSocketMutator::VTable =
    {
        &TGRpcSocketMutator::Mutate,
        &TGRpcSocketMutator::Compare,
        &TGRpcSocketMutator::Destroy,
        &TGRpcSocketMutator::Mutate2
    };
#endif

void TGRpcRequestProcessorCommon::ApplyMeta(const TCallMeta& meta) {
    for (const auto& rec : meta.Aux) {
        Context.AddMetadata(NYdb::TStringType{rec.first}, NYdb::TStringType{rec.second});
    }
    if (meta.CallCredentials) {
        Context.set_credentials(meta.CallCredentials);
    }
    if (const NYdb::TDeadline::Duration* timeout = std::get_if<NYdb::TDeadline::Duration>(&meta.Timeout)) {
        Context.set_deadline(NYdb::TDeadline::AfterDuration(*timeout));
    } else if (const NYdb::TDeadline* deadline = std::get_if<NYdb::TDeadline>(&meta.Timeout)) {
        Context.set_deadline(*deadline);
    }
}

void TGRpcRequestProcessorCommon::GetInitialMetadata(std::unordered_multimap<std::string, std::string>* metadata) {
    for (const auto& [key, value] : Context.GetServerInitialMetadata()) {
        metadata->emplace(
            std::string(key.begin(), key.end()),
            std::string(value.begin(), value.end())
        );
    }
}

TChannelPool::TChannelPool(const TTcpKeepAliveSettings& tcpKeepAliveSettings, const TDuration& expireTime, bool tcpNoDelay)
    : TcpKeepAliveSettings_(tcpKeepAliveSettings)
    , TcpNoDelay_(tcpNoDelay)
    , ExpireTime_(expireTime)
    , UpdateReUseTime_(ExpireTime_ * 0.3 < TDuration::Seconds(20) ? ExpireTime_ * 0.3 : TDuration::Seconds(20))
{}

void TChannelPool::GetStubsHolderLocked(
    const std::string& channelId,
    const TGRpcClientConfig& config,
    std::function<void(TStubsHolder&)> cb)
{
    const auto& ssl = config.SslCredentials;
    const auto key = std::tie(channelId, config.SslTargetNameOverride, config.UseXds, config.EnableSsl,
        ssl.pem_root_certs, ssl.pem_private_key, ssl.pem_cert_chain);
    {
        std::shared_lock guard(RWMutex_);
        auto it = Pool_.find(key);
        if (it != Pool_.end() && (!config.Bootstrap || it->second.Bootstrap_) && !it->second.IsChannelBroken() && Now() <= it->second.GetLastUseTime() + UpdateReUseTime_) {
            return cb(it->second);
        }
    }

    std::unique_lock guard(RWMutex_);
    auto it = Pool_.find(key);
    if (it != Pool_.end()) {
        EraseFromQueue(it);
        if (it->second.IsChannelBroken()) {
            Pool_.erase(it);
            it = Pool_.end();
        }
    }
    if (it == Pool_.end()) {
        auto mutator = NImpl::CreateGRpcSocketMutator(TcpKeepAliveSettings_, TcpNoDelay_);
        it = Pool_.try_emplace(key, CreateChannelInterface(config, mutator), config.Bootstrap).first;
    }
    it->second.Bootstrap_ |= config.Bootstrap;
    it->second.SetLastUseTime(Now());
    LastUsedQueue_.emplace(it->second.GetLastUseTime(), it);
    cb(it->second);
}

void TEndpointBinding::Retire() const {
    TEndpointGeneration::Retire();
    if (auto owner = Pool.lock()) {
        std::unique_lock lock(owner->RWMutex_);
        if (auto it = owner->Bindings_.find(Key); it != owner->Bindings_.end()) {
            it->second.Withdrawn = true;
        }
    }
}

TEndpointBinding::~TEndpointBinding() {
    if (auto owner = Pool.lock()) {
        owner->DeleteChannel(Key, this);
    }
}

std::shared_ptr<TEndpointBinding> TChannelPool::Bind(std::weak_ptr<TChannelPool> pool, TEndpointGeneration generation, bool afterWithdrawal) {
    auto owner = pool.lock();
    if (!owner) {
        return std::make_shared<TEndpointBinding>(std::move(generation), std::move(pool), std::string{});
    }
    std::unique_lock guard(owner->RWMutex_);
    generation = generation.Latest();
    const auto prefix = generation.AddressKey();
    std::weak_ptr<TEndpointBinding> preferred;
    auto preferredId = std::numeric_limits<uint64_t>::max();
    TEndpointGeneration warm;
    for (auto it = owner->Bindings_.lower_bound(prefix); it != owner->Bindings_.end() && it->first.starts_with(prefix);) {
        const auto& [transport, removals, binding, withdrawn] = it->second;
        const bool sameRoute = transport.Route == generation.Route;
        if (binding.expired() && (withdrawn || (!sameRoute && removals != transport.RemovalCount()))) {
            owner->EraseChannelLocked(it->first);
            it = owner->Bindings_.erase(it);
            continue;
        }
        if (sameRoute && (!afterWithdrawal || transport.Id == generation.Id)) {
            if (!binding.expired() && transport.Id < preferredId) {
                preferred = binding;
                preferredId = transport.Id;
            } else if (binding.expired() && !warm.Route) {
                warm = transport;
            }
        }
        ++it;
    }
    if (auto binding = preferred.lock()) {
        return binding;
    }
    if (warm.Route) {
        generation = std::move(warm);
    }
    auto key = generation.PoolKey();
    auto& entry = owner->Bindings_.try_emplace(key, TBindingEntry{generation, generation.RemovalCount(), {}}).first->second;
    auto binding = std::make_shared<TEndpointBinding>(std::move(generation), std::move(pool), std::move(key));
    entry.Binding = binding;
    return binding;
}

void TChannelPool::DeleteChannel(const std::string& channelId, const TEndpointGeneration* generation) {
    std::unique_lock writeLock(RWMutex_);
    TKey first;
    std::get<0>(first) = channelId;
    const auto channel = Pool_.lower_bound(first);
    const bool warm = channel != Pool_.end() && std::get<0>(channel->first) == channelId;
    if (auto it = Bindings_.find(channelId); it != Bindings_.end()) {
        if (!it->second.Binding.expired() || (generation && !it->second.Withdrawn && warm)) {
            return;
        }
        Bindings_.erase(it);
    }
    EraseChannelLocked(channelId);
}

void TChannelPool::EraseChannelLocked(const std::string& channelId) {
    TKey first;
    std::get<0>(first) = channelId;
    auto it = Pool_.lower_bound(first);
    while (it != Pool_.end() && std::get<0>(it->first) == channelId) {
        if (it->second.Bootstrap_) {
            ++it;
        } else {
            EraseFromQueue(it);
            it = Pool_.erase(it);
        }
    }
}

void TChannelPool::DeleteExpiredStubsHolders() {
    std::unique_lock writeLock(RWMutex_);
    auto lastExpired = LastUsedQueue_.lower_bound(Now() - ExpireTime_);
    for (auto i = LastUsedQueue_.begin(); i != lastExpired; ++i){
        auto it = Bindings_.find(std::get<0>(i->second->first));
        if (it != Bindings_.end() && it->second.Binding.expired()) {
            Bindings_.erase(it);
        }
        Pool_.erase(i->second);
    }
    LastUsedQueue_.erase(LastUsedQueue_.begin(), lastExpired);
}

void TChannelPool::EraseFromQueue(TPool::iterator channel) {
    auto [begin, end] = LastUsedQueue_.equal_range(channel->second.GetLastUseTime());
    auto pos = std::find_if(begin, end, [&](const auto& entry) { return entry.second == channel; });
    Y_ABORT_UNLESS(pos != end, "data corruption at TChannelPool");
    LastUsedQueue_.erase(pos);
}

namespace {

thread_local bool IsGrpcWorkerThread = false;

class TGrpcWorkerThreadGuard {
public:
    TGrpcWorkerThreadGuard() {
        IsGrpcWorkerThread = true;
    }

    ~TGrpcWorkerThreadGuard() {
        IsGrpcWorkerThread = PreviousValue_;
    }

private:
    const bool PreviousValue_ = IsGrpcWorkerThread;
};

} // namespace

bool IsGRpcCompletionThread() {
    return IsGrpcWorkerThread;
}

static void PullEvents(grpc::CompletionQueue* cq) {
    TGrpcWorkerThreadGuard guard;
    TThread::SetCurrentThreadName("grpc_client");
    while (true) {
        void* tag;
        bool ok;

        if (!cq->Next(&tag, &ok)) {
            break;
        }

        if (auto* ev = static_cast<IQueueClientEvent*>(tag)) {
            if (!ev->Execute(ok)) {
                ev->Destroy();
            }
        }
    }
}

class TGRpcClientLow::TContextImpl final
    : public std::enable_shared_from_this<TContextImpl>
    , public IQueueClientContext
{
    friend class TGRpcClientLow;

    using TCallback = std::function<void()>;
    using TContextPtr = std::shared_ptr<TContextImpl>;

public:
    ~TContextImpl() override {
        Y_ABORT_UNLESS(CountChildren() == 0,
                "Destructor called with non-empty children");

        if (Parent) {
            Parent->ForgetContext(this);
        } else if (Y_LIKELY(Owner)) {
            Owner->ForgetContext(this);
        }
    }

    /**
     * Helper for locking child pointer from a parent container
     */
    static TContextPtr LockChildPtr(TContextImpl* ptr) {
        if (ptr) {
            // N.B. it is safe to do as long as it's done under a mutex and
            // pointer is among valid children. When that's the case we
            // know that TContextImpl destructor has not finished yet, so
            // the object is valid. The lock() method may return nullptr
            // though, if the object is being destructed right now.
            return ptr->weak_from_this().lock();
        } else {
            return nullptr;
        }
    }

    void ForgetContext(TContextImpl* child) {
        std::unique_lock<std::mutex> guard(Mutex);

        auto removed = RemoveChild(child);
        Y_ABORT_UNLESS(removed, "Unexpected ForgetContext(%p)", child);
    }

    IQueueClientContextPtr CreateContext() override {
        auto self = shared_from_this();
        auto child = std::make_shared<TContextImpl>();

        {
            std::unique_lock<std::mutex> guard(Mutex);

            AddChild(child.get());

            // It's now safe to initialize parent and owner
            child->Parent = std::move(self);
            child->Owner = Owner;
            child->CQ = CQ;

            // Propagate cancellation to a child context
            if (Cancelled.load(std::memory_order_relaxed)) {
                child->Cancelled.store(true, std::memory_order_relaxed);
            }
        }

        return child;
    }

    grpc::CompletionQueue* CompletionQueue() override {
        Y_ABORT_UNLESS(Owner, "Uninitialized context");
        return CQ;
    }

    bool IsCancelled() const override {
        return Cancelled.load(std::memory_order_acquire);
    }

    bool Cancel() override {
        TStackVec<TCallback, 1> callbacks;
        TStackVec<TContextPtr, 2> children;

        {
            std::unique_lock<std::mutex> guard(Mutex);

            if (Cancelled.load(std::memory_order_relaxed)) {
                // Already cancelled in another thread
                return false;
            }

            callbacks.reserve(Callbacks.size());
            children.reserve(CountChildren());

            for (auto& callback : Callbacks) {
                callbacks.emplace_back().swap(callback);
            }
            Callbacks.clear();

            // Collect all children we need to cancel
            // N.B. we don't clear children links (cleared by destructors)
            // N.B. some children may be stuck in destructors at the moment
            for (TContextImpl* ptr : InlineChildren) {
                if (auto child = LockChildPtr(ptr)) {
                    children.emplace_back(std::move(child));
                }
            }
            for (auto* ptr : Children) {
                if (auto child = LockChildPtr(ptr)) {
                    children.emplace_back(std::move(child));
                }
            }

            Cancelled.store(true, std::memory_order_release);
        }

        // Call directly subscribed callbacks
        if (!callbacks.empty()) {
            RunCallbacksNoExcept(callbacks);
        }

        // Cancel all children
        for (auto& child : children) {
            child->Cancel();
            child.reset();
        }

        return true;
    }

    void SubscribeCancel(TCallback callback) override {
        Y_ABORT_UNLESS(callback, "SubscribeCancel called with an empty callback");

        {
            std::unique_lock<std::mutex> guard(Mutex);

            if (!Cancelled.load(std::memory_order_relaxed)) {
                Callbacks.emplace_back().swap(callback);
                return;
            }
        }

        // Already cancelled, run immediately
        callback();
    }

private:
    void AddChild(TContextImpl* child) {
        for (TContextImpl*& slot : InlineChildren) {
            if (!slot) {
                slot = child;
                return;
            }
        }

        Children.insert(child);
    }

    bool RemoveChild(TContextImpl* child) {
        for (TContextImpl*& slot : InlineChildren) {
            if (slot == child) {
                slot = nullptr;
                return true;
            }
        }

        return Children.erase(child);
    }

    size_t CountChildren() {
        size_t count = 0;

        for (TContextImpl* ptr : InlineChildren) {
            if (ptr) {
                ++count;
            }
        }

        return count + Children.size();
    }

    template<class TCallbacks>
    static void RunCallbacksNoExcept(TCallbacks& callbacks) noexcept {
        for (auto& callback : callbacks) {
            if (callback) {
                callback();
                callback = nullptr;
            }
        }
    }

private:
    // We want a simple lock here, without extra memory allocations
    std::mutex Mutex;

    // These fields are initialized on successful registration
    TContextPtr Parent;
    TGRpcClientLow* Owner = nullptr;
    grpc::CompletionQueue* CQ = nullptr;

    // Some children are stored inline, others are in a set
    std::array<TContextImpl*, 2> InlineChildren{ { nullptr, nullptr } };
    std::unordered_set<TContextImpl*> Children;

    // Single callback is stored without extra allocations
    TStackVec<TCallback, 1> Callbacks;

    // Atomic flag for a faster IsCancelled() implementation
    std::atomic<bool> Cancelled;
};

TGRpcClientLow::TGRpcClientLow(size_t numWorkerThread, bool useCompletionQueuePerThread)
    : UseCompletionQueuePerThread_(useCompletionQueuePerThread)
{
    Init(numWorkerThread);
}

void TGRpcClientLow::Init(size_t numWorkerThread) {
    SetCqState(WORKING);
    if (UseCompletionQueuePerThread_) {
        for (size_t i = 0; i < numWorkerThread; i++) {
            CQS_.push_back(std::make_unique<grpc::CompletionQueue>());
            auto* cq = CQS_.back().get();
            WorkerThreads_.emplace_back(SystemThreadFactory()->Run([cq]() {
                PullEvents(cq);
            }).Release());
        }
    } else {
        CQS_.push_back(std::make_unique<grpc::CompletionQueue>());
        auto* cq = CQS_.back().get();
        for (size_t i = 0; i < numWorkerThread; i++) {
            WorkerThreads_.emplace_back(SystemThreadFactory()->Run([cq]() {
                PullEvents(cq);
            }).Release());
        }
    }
}

void TGRpcClientLow::AddWorkerThreadForTest() {
    if (UseCompletionQueuePerThread_) {
        CQS_.push_back(std::make_unique<grpc::CompletionQueue>());
        auto* cq = CQS_.back().get();
        WorkerThreads_.emplace_back(SystemThreadFactory()->Run([cq]() {
            PullEvents(cq);
        }).Release());
    } else {
        auto* cq = CQS_.back().get();
        WorkerThreads_.emplace_back(SystemThreadFactory()->Run([cq]() {
            PullEvents(cq);
        }).Release());
    }
}

TGRpcClientLow::~TGRpcClientLow() {
    StopInternal(true);
    WaitInternal();
}

void TGRpcClientLow::Stop(bool wait) {
    StopInternal(false);

    if (wait) {
        WaitInternal();
    }
}

void TGRpcClientLow::StopInternal(bool silent) {
    bool shutdown;

    std::vector<TContextImpl::TContextPtr> cancelQueue;

    {
        std::unique_lock<std::mutex> guard(Mtx_);

        auto allowStateChange = [&]() {
            switch (GetCqState()) {
                case WORKING:
                    return true;
                case STOP_SILENT:
                    return !silent;
                case STOP_EXPLICIT:
                    return false;
            }

            Y_UNREACHABLE();
        };

        if (!allowStateChange()) {
            // Completion queue is already stopping
            return;
        }

        SetCqState(silent ? STOP_SILENT : STOP_EXPLICIT);

        if (!silent && !Contexts_.empty()) {
            cancelQueue.reserve(Contexts_.size());
            for (auto* ptr : Contexts_) {
                // N.B. some contexts may be stuck in destructors
                if (auto context = TContextImpl::LockChildPtr(ptr)) {
                    cancelQueue.emplace_back(std::move(context));
                }
            }
        }

        shutdown = Contexts_.empty();
    }

    for (auto& context : cancelQueue) {
        context->Cancel();
        context.reset();
    }

    if (shutdown) {
        for (auto& cq : CQS_) {
            cq->Shutdown();
        }
    }
}

void TGRpcClientLow::WaitInternal() {
    std::unique_lock<std::mutex> guard(JoinMutex_);

    for (auto& ti : WorkerThreads_) {
        ti->Join();
    }
}

void TGRpcClientLow::WaitIdle() {
    std::unique_lock<std::mutex> guard(Mtx_);

    while (!Contexts_.empty()) {
        ContextsEmpty_.wait(guard);
    }
}

std::shared_ptr<IQueueClientContext> TGRpcClientLow::CreateContext() {
    std::unique_lock<std::mutex> guard(Mtx_);

    auto allowCreateContext = [&]() {
        switch (GetCqState()) {
            case WORKING:
                return true;
            case STOP_SILENT:
            case STOP_EXPLICIT:
                return false;
        }

        Y_UNREACHABLE();
    };

    if (!allowCreateContext()) {
        // New context creation is forbidden
        return nullptr;
    }

    auto context = std::make_shared<TContextImpl>();
    Contexts_.insert(context.get());
    context->Owner = this;
    if (UseCompletionQueuePerThread_) {
        context->CQ = CQS_[RandomNumber(CQS_.size())].get();
    } else {
        context->CQ = CQS_[0].get();
    }
    return context;
}

void TGRpcClientLow::ForgetContext(TContextImpl* context) {
    bool shutdown = false;

    {
        std::unique_lock<std::mutex> guard(Mtx_);

        if (!Contexts_.erase(context)) {
            Y_ABORT("Unexpected ForgetContext(%p)", context);
        }

        if (Contexts_.empty()) {
            if (IsStopping()) {
                shutdown = true;
            }

            ContextsEmpty_.notify_all();
        }
    }

    if (shutdown) {
        // This was the last context, shutdown CQ
        for (auto& cq : CQS_) {
            cq->Shutdown();
        }
    }
}

grpc_socket_mutator* NImpl::CreateGRpcSocketMutator(const TTcpKeepAliveSettings& TcpKeepAliveSettings_, bool tcpNoDelay) {
#if !defined(YDB_DISABLE_GRPC_SOCKET_MUTATOR)
    return new TGRpcSocketMutator(
        TcpKeepAliveSettings_.Enabled,
        TcpKeepAliveSettings_.Idle,
        TcpKeepAliveSettings_.Count,
        TcpKeepAliveSettings_.Interval,
        tcpNoDelay
    );
#endif
    return nullptr;
}

}

grpc::TimePoint<NYdb::TDeadline>::TimePoint(const NYdb::TDeadline& deadline)
    : time_(DeadlineToTimespec(deadline))
{
}

gpr_timespec grpc::TimePoint<NYdb::TDeadline>::raw_time() const noexcept {
    return time_;
}

gpr_timespec grpc::TimePoint<NYdb::TDeadline>::DurationToTimespec(const NYdb::TDeadline::Duration& duration) noexcept {
    const auto secs = std::chrono::floor<std::chrono::seconds>(duration);
    if (duration == NYdb::TDeadline::Duration::max() || secs.count() >= gpr_inf_future(GPR_CLOCK_MONOTONIC).tv_sec) {
        return gpr_inf_future(GPR_TIMESPAN);
    }
    if (secs.count() < 0) {
        return gpr_inf_past(GPR_TIMESPAN);
    }
    const auto nsecs = std::chrono::duration_cast<std::chrono::nanoseconds>(duration - secs);
    Y_ASSERT(0 <= nsecs.count() && nsecs.count() < GPR_NS_PER_SEC);
    gpr_timespec t;
    t.tv_sec = static_cast<std::int64_t>(secs.count());
    t.tv_nsec = static_cast<std::int32_t>(nsecs.count());
    t.clock_type = GPR_TIMESPAN;
    return t;
}

gpr_timespec grpc::TimePoint<NYdb::TDeadline>::DeadlineToTimespec(const NYdb::TDeadline& deadline) {
    gpr_timespec t =
        DurationToTimespec(deadline.GetTimePoint() != NYdb::TDeadline::TimePoint::max() ? deadline.GetTimePoint() - NYdb::TDeadline::Clock::now() : NYdb::TDeadline::Duration::max());
    return gpr_convert_clock_type(t, GPR_CLOCK_MONOTONIC);
}
