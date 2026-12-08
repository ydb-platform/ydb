#include "writer_metrics.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/write_session.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/library/time/time.h>
#include <ydb/public/sdk/cpp/src/client/impl/observability/constants.h>
#include <ydb/public/sdk/cpp/src/client/impl/observability/error_category/error_category.h>
#include <ydb/public/sdk/cpp/src/client/impl/observability/metric_buffer.h>

#include <util/generic/serialized_enum.h>

#include <algorithm>
#include <array>
#include <future>
#include <span>
#include <thread>
#include <utility>
#include <vector>

namespace NYdb::inline Dev::NTopic {
namespace {

using namespace NObservability;

std::string_view GetErrorType(TWriterMetrics::EErrorType type) {
    switch (type) {
        case TWriterMetrics::EErrorType::Transport:
            return kErrorTypeTransport;
        case TWriterMetrics::EErrorType::AuthenticationError:
            return "TAuthenticationError";
        case TWriterMetrics::EErrorType::ContractViolation:
            return "TContractViolation";
        case TWriterMetrics::EErrorType::YdbException:
            return "TYdbException";
        case TWriterMetrics::EErrorType::YException:
            return "yexception";
        case TWriterMetrics::EErrorType::BadAlloc:
            return "std::bad_alloc";
        case TWriterMetrics::EErrorType::SystemError:
            return "std::system_error";
        case TWriterMetrics::EErrorType::InvalidArgument:
            return "std::invalid_argument";
        case TWriterMetrics::EErrorType::LogicError:
            return "std::logic_error";
        case TWriterMetrics::EErrorType::RuntimeError:
            return "std::runtime_error";
        case TWriterMetrics::EErrorType::StdException:
            return "std::exception";
        case TWriterMetrics::EErrorType::UnknownException:
            return "unknown_exception";
        case TWriterMetrics::EErrorType::Ydb:
            return kErrorTypeYdb;
    }
    Y_UNREACHABLE();
}

std::shared_ptr<NMetrics::ICounter> TryRegisterCounter(
    NMetrics::IMetricRegistry& registry, std::string_view name, const NMetrics::TLabels& labels,
    std::string_view description, std::string_view unit) noexcept
{
    try {
        return RegisterCounterWithoutMetricBuffer(
            registry, std::string(name), labels, std::string(description), std::string(unit));
    } catch (...) {
        // No update has been attempted. Retry both null and throwing registrations.
        return {};
    }
}

std::shared_ptr<NMetrics::IHistogram> TryRegisterDurationHistogram(
    NMetrics::IMetricRegistry& registry, std::string_view name, const NMetrics::TLabels& labels,
    std::string_view description) noexcept
{
    try {
        return RegisterHistogramWithoutMetricBuffer(registry, std::string(name), GetTopicWriterDurationBuckets(),
            labels, std::string(description), std::string(MetricUnit::kSeconds));
    } catch (...) {
        // No sample has been submitted. The exporter can retry registration.
        return {};
    }
}

thread_local const TWriterMetricsDispatch* CurrentExportDispatch = nullptr;

} // namespace

struct TWriterMetrics::TOutstandingMessages {
    ~TOutstandingMessages() {
        Clear();
    }

    std::optional<double> Observe() const noexcept {
        if (!Active.load(std::memory_order_acquire)) {
            return std::nullopt;
        }
        const auto oldest = Oldest.load(std::memory_order_acquire);
        if (oldest == TTimePoint::min()) {
            return std::nullopt;
        }
        if (oldest == TTimePoint::max()) {
            return 0;
        }
        return std::chrono::duration<double>(TClock::now() - oldest).count();
    }

    void PublishHead() noexcept {
        const auto oldest = Untracked != 0 ? TTimePoint::min()
            : Head ? Head->AcceptedAt : TTimePoint::max();
        Oldest.store(oldest, std::memory_order_release);
    }

    void Insert(TWriterMessageMetricsPtr message) noexcept {
        message->PreviousOutstanding = Tail;
        auto& next = Tail ? Tail->NextOutstanding : Head;
        Tail = message.Get();
        next = std::move(message);
    }

    void Erase(TWriterMessageMetrics& message) noexcept {
        auto* previous = message.PreviousOutstanding;
        if (!previous && Head.Get() != &message) {
            return;
        }
        auto& link = previous ? previous->NextOutstanding : Head;
        auto current = std::move(link);
        current->PreviousOutstanding = nullptr;
        link = std::move(current->NextOutstanding);
        if (link) {
            link->PreviousOutstanding = previous;
        } else {
            Tail = previous;
        }
    }

    void Clear() noexcept {
        while (Head) {
            Erase(*Head);
        }
    }

    std::atomic_bool Active = true;
    std::atomic<TTimePoint> Oldest = TTimePoint::max();
    std::mutex Mutex;
    TWriterMessageMetricsPtr Head;
    TWriterMessageMetrics* Tail = nullptr;
    std::uint64_t Untracked = 0;
    bool Closed = false;
};

TWriterMetrics::TAdmission::TAdmission(const TWriterMetrics* metrics, TWriterMessageMetricsPtr message) noexcept
    : Enabled(metrics != nullptr)
    , Outstanding(metrics ? metrics->Outstanding.get() : nullptr)
    , Message(std::move(message))
{
    if (Outstanding) {
        Lock = std::unique_lock(Outstanding->Mutex);
    }
}

void TWriterMetrics::TAdmission::Commit() noexcept {
    if (!Enabled) {
        return;
    }
    // Stamp only after the SDK's insertion succeeds. The lock keeps this
    // boundary in insertion order across concurrent Producer calls.
    AcceptedAt = TClock::now();
    if (Message) {
        Message->AcceptedAt = AcceptedAt;
    }
    if (!Lock.owns_lock()) {
        return;
    }
    if (!Outstanding->Closed) {
        if (Message) {
            Outstanding->Insert(std::move(Message));
        } else {
            // The write was admitted even though its metric state could not be allocated.
            ++Outstanding->Untracked;
        }
        Outstanding->PublishHead();
    }
    Lock.unlock();
}

void TWriterMetrics::WaitForAdmission() const noexcept {
    if (Outstanding) {
        const std::lock_guard lock(Outstanding->Mutex);
    }
}

void TWriterMetrics::RetireUntrackedMessage() noexcept {
    TAckBatch batch;
    batch.Untracked = 1;
    RecordAckBatch(std::move(batch));
}

// Waiters share progress only, so the final release of a waiter cannot destroy a backend handle.
class TWriterMetricsProgress {
public:
    void Submit() noexcept {
        Submitted.fetch_add(1, std::memory_order_release);
    }

    std::uint64_t GetSubmitted() const noexcept {
        return Submitted.load(std::memory_order_acquire);
    }

    void Complete(std::uint64_t through) {
        const std::lock_guard lock(Mutex);
        if (Completed < through) {
            Completed = through;
            Changed.notify_all();
        }
    }

    bool Wait(std::uint64_t through, TDeadline::TimePoint deadline) {
        std::unique_lock lock(Mutex);
        return Changed.wait_until(lock, deadline, [&] { return Completed >= through; });
    }

private:
    std::atomic_uint64_t Submitted = 0;
    std::mutex Mutex;
    std::condition_variable Changed;
    std::uint64_t Completed = 0;
};

// The dispatcher owns delayed work and launches independent export lanes. It
// never calls the registry. A lane can exit while waiting for registration.
class TWriterMetricsDispatch {
public:
    using TClock = TWriterMetrics::TClock;

    void Stop() {
        const std::lock_guard lock(Mutex);
        // Give in-flight and queued work a final opportunity without keeping the
        // dispatcher alive forever once there is no client to flush it.
        StopAt = TClock::now() + std::chrono::seconds(1);
        Wakeup.notify_one();
    }

    bool Enqueue(std::shared_ptr<TWriterMetrics> metrics, TClock::time_point due) noexcept {
        const std::lock_guard lock(Mutex);
        if (StopAt && std::max(due, TClock::now()) >= *StopAt) {
            return false;
        }
        Insert(std::move(metrics), due);
        return true;
    }

    void Advance(TWriterMetrics& metrics, TClock::time_point due) noexcept {
        const std::lock_guard lock(Mutex);
        if (metrics.InLaunchQueue && due < metrics.ScheduledAt) {
            Insert(Unlink(metrics), due);
        }
    }

    void Run() noexcept {
        std::unique_lock lock(Mutex);
        for (;;) {
            const auto now = TClock::now();
            const bool graceExpired = StopAt && now >= *StopAt;
            if (Head && (Head->ScheduledAt <= now || graceExpired)) {
                auto metrics = Unlink(*Head);
                lock.unlock();

                try {
                    // Transfer the queue's ownership before the new lane can exit.
                    // Backend handles are released by the lane, including on an empty pass.
                    std::promise<void> start;
                    std::thread([metrics, ready = start.get_future()] {
                        ready.wait();
                        metrics->Run();
                    }).detach();
                    metrics.reset();
                    start.set_value();
                } catch (...) {
                    // Thread creation can fail transiently at the process thread limit.
                    Enqueue(std::move(metrics), TClock::now() + TWriterMetrics::PublishRetryDelay);
                }
                lock.lock();
            } else if (graceExpired) {
                return;
            } else if (Head || StopAt) {
                const auto queued = Head ? Head->ScheduledAt : TClock::time_point::max();
                Wakeup.wait_until(lock, std::min(queued, StopAt.value_or(TClock::time_point::max())));
            } else {
                Wakeup.wait(lock);
            }
        }
    }

private:
    // Only the dispatcher mutex is needed. The queue is sorted by deadline,
    // with an O(1) append for work that follows the current tail.
    void Insert(std::shared_ptr<TWriterMetrics> metrics, TClock::time_point due) {
        auto* raw = metrics.get();
        auto* previous = Tail;
        while (previous && previous->ScheduledAt > due) {
            previous = previous->PreviousScheduled;
        }
        auto& next = previous ? previous->NextScheduled : Head;
        raw->ScheduledAt = due;
        raw->InLaunchQueue = true;
        raw->PreviousScheduled = previous;
        raw->NextScheduled = std::exchange(next, std::move(metrics));
        if (raw->NextScheduled) {
            raw->NextScheduled->PreviousScheduled = raw;
        } else {
            Tail = raw;
        }
        Wakeup.notify_one();
    }

    std::shared_ptr<TWriterMetrics> Unlink(TWriterMetrics& metrics) {
        auto* previous = metrics.PreviousScheduled;
        auto& next = previous ? previous->NextScheduled : Head;
        auto result = std::exchange(next, std::move(metrics.NextScheduled));
        if (next) {
            next->PreviousScheduled = previous;
        } else {
            Tail = previous;
        }
        metrics.PreviousScheduled = nullptr;
        metrics.InLaunchQueue = false;
        return result;
    }

    std::mutex Mutex;
    std::condition_variable Wakeup;
    std::shared_ptr<TWriterMetrics> Head;
    TWriterMetrics* Tail = nullptr;
    std::optional<TClock::time_point> StopAt;
};

class TWriterMetricsExecutor {
public:
    TWriterMetricsExecutor() {
        std::thread([dispatch = Dispatch] { dispatch->Run(); }).detach();
    }

    ~TWriterMetricsExecutor() {
        Dispatch->Stop();
    }

    void Track(const std::shared_ptr<TWriterMetricsProgress>& progress) {
        const std::lock_guard lock(TrackedMutex);
        if (Tracked.size() == Tracked.capacity()) {
            std::erase_if(Tracked, [](const auto& current) { return current.expired(); });
        }
        Tracked.push_back(progress);
    }

    bool Flush(TDuration timeout) {
        const auto deadline = CurrentExportDispatch == Dispatch.get() ? TDeadline::Now() : TDeadline::AfterDuration(timeout);
        std::vector<std::pair<std::shared_ptr<TWriterMetricsProgress>, std::uint64_t>> targets;
        {
            const std::lock_guard lock(TrackedMutex);
            for (const auto& current : Tracked) {
                if (auto progress = current.lock()) {
                    const auto through = progress->GetSubmitted();
                    if (through) {
                        targets.emplace_back(std::move(progress), through);
                    }
                }
            }
        }
        return std::all_of(targets.begin(), targets.end(), [&](const auto& target) {
            return target.first->Wait(target.second, deadline.GetTimePoint());
        });
    }

    const std::shared_ptr<TWriterMetricsDispatch> Dispatch = std::make_shared<TWriterMetricsDispatch>();

private:
    std::mutex TrackedMutex;
    std::vector<std::weak_ptr<TWriterMetricsProgress>> Tracked;
};

std::shared_ptr<TWriterMetricsExecutor> TWriterMetrics::CreateExecutor() {
    return std::make_shared<TWriterMetricsExecutor>();
}

bool TWriterMetrics::Flush(const std::shared_ptr<TWriterMetricsExecutor>& executor, TDuration timeout) {
    return !executor || executor->Flush(timeout);
}

std::shared_ptr<TWriterMetrics> TWriterMetrics::Create(
    const TWriteSessionSettings& settings, std::shared_ptr<NMetrics::IMetricRegistry> registry,
    std::shared_ptr<TWriterMetricsExecutor> executor) noexcept
{
    if (!registry || settings.WriterName_.empty() || !executor) {
        return {};
    }
    try {
        auto metrics = std::shared_ptr<TWriterMetrics>(new TWriterMetrics(std::move(registry), {
            {std::string(MetricLabel::kTopic), settings.Path_},
            {std::string(MetricLabel::kWriterName), settings.WriterName_},
        }, executor->Dispatch));
        executor->Track(metrics->Progress);
        auto* handle = metrics.get();
        // Writer owners release their lease without joining the export lane.
        // Queued or running work holds the independent export state alive.
        return std::shared_ptr<TWriterMetrics>(handle,
            [metrics = std::move(metrics), executor = std::move(executor)](TWriterMetrics*) mutable {
                ReleaseOwner(std::move(metrics));
                // The client may have been destroyed before its last Writer.
                // Keep the dispatcher accepting work through the owner release.
                executor.reset();
            });
    } catch (...) {
        return {};
    }
}

TWriterMetrics::TWriterMetrics(std::shared_ptr<NMetrics::IMetricRegistry> registry, NMetrics::TLabels labels,
    std::shared_ptr<TWriterMetricsDispatch> dispatch)
    : Registry(std::move(registry))
    , ObservableRegistry(dynamic_cast<NMetrics::IObservableGaugeRegistry*>(Registry.get()))
    , BaseLabels(std::move(labels))
    , Dispatch(std::move(dispatch))
    , Progress(std::make_shared<TWriterMetricsProgress>())
{
}

std::uint64_t TWriterMetrics::GetUncompressedSize(const TWriteMessage& message) noexcept {
    return message.Codec ? message.OriginalSize : message.Data.size();
}

TWriterMessageMetricsPtr TWriterMetrics::MakeMessageMetrics() noexcept {
    try {
        return MakeIntrusive<TWriterMessageMetrics>();
    } catch (...) {
        return {};
    }
}

struct TWriterGaugeRegistration::TState {
    std::weak_ptr<TWriterMetrics> Exporter;
    std::shared_ptr<std::atomic_bool> Active = std::make_shared<std::atomic_bool>(true);
    NMetrics::IObservableGaugeRegistry::TObservableGaugeCallback Callback;
    std::string Name;
    std::string Description;
    std::string Unit;

    // Only the exporter touches these fields.
    std::shared_ptr<NMetrics::IObservableGauge> Gauge;
    TWriterMetrics::TTimePoint RetryAt{};
};

TWriterGaugeRegistration::~TWriterGaugeRegistration() {
    Retire();
}

void TWriterGaugeRegistration::Retire() noexcept {
    if (State && State->Active->exchange(false, std::memory_order_acq_rel)) {
        if (auto exporter = State->Exporter.lock()) {
            exporter->RequestGaugeRetirement();
        }
    }
}

bool TWriterMetrics::RegisterObservableGauge(TWriterGaugeRegistration& registration,
    std::string_view name, NMetrics::IObservableGaugeRegistry::TObservableGaugeCallback callback,
    std::string_view description, std::string_view unit) noexcept
{
    if (!ObservableRegistry || registration.State) {
        return false;
    }
    try {
        auto state = std::make_shared<TWriterGaugeRegistration::TState>();
        state->Exporter = weak_from_this();
        state->Callback = std::move(callback);
        state->Name = name;
        state->Description = description;
        state->Unit = unit;
        const std::lock_guard lock(Mutex);
        PendingGauges.push_back(state);
        registration.State = std::move(state);
        SchedulePublish();
        return true;
    } catch (...) {
        return false;
    }
}

void TWriterMetrics::RequestGaugeRetirement() noexcept {
    const std::lock_guard lock(Mutex);
    RequestPublish();
}

void TWriterMetrics::RetireGauges(bool draining) noexcept {
    Gauges.remove_if([draining](const auto& state) {
        if (draining || !state->Active->load(std::memory_order_acquire)) {
            state->Gauge.reset();
            return true;
        }
        return false;
    });
}

void TWriterMetrics::PublishGauges() noexcept {
    auto nextPublish = TTimePoint::max();
    for (auto& gauge : Gauges) {
        auto& state = *gauge;
        if (state.Gauge || !state.Active->load(std::memory_order_acquire)) {
            continue;
        }
        if (state.RetryAt <= TClock::now()) {
            try {
                state.Gauge = ObservableRegistry->ObservableGauge(state.Name,
                    [active = state.Active, callback = state.Callback]() -> std::optional<double> {
                        if (active->load(std::memory_order_acquire)) {
                            return callback();
                        }
                        return std::nullopt;
                    }, BaseLabels, state.Description, state.Unit);
            } catch (...) {
                // Leave only this gauge pending and keep the other handles.
                state.Gauge.reset();
            }
            state.RetryAt = TClock::now() + PublishRetryDelay;
        }
        if (!state.Gauge && state.Active->load(std::memory_order_acquire)) {
            nextPublish = std::min(nextPublish, state.RetryAt);
        }
    }
    if (nextPublish != TTimePoint::max()) {
        const std::lock_guard lock(Mutex);
        SchedulePublish(nextPublish - TClock::now());
    }
}

void TWriterMetrics::StartOldestAgeGauge() noexcept {
    if (!HasObservableGauges()) {
        return;
    }
    try {
        auto outstanding = std::make_shared<TOutstandingMessages>();
        if (RegisterObservableGauge(OldestAgeGauge, MetricName::kTopicWriterSendingOldestAge,
                [outstanding] { return outstanding->Observe(); },
                "Age of the oldest accepted unfinished Topic Writer message.", MetricUnit::kSeconds))
        {
            // Queueing registration succeeds independently of the backend. Track
            // admissions immediately so scrapes have the right age after a retry.
            Outstanding = std::move(outstanding);
        }
    } catch (...) {
        // Failure allocating the gauge state leaves ACK timing enabled.
        return;
    }
}

void TWriterMetrics::DeactivateOldestAgeGauge() noexcept {
    if (Outstanding) {
        Outstanding->Active.store(false, std::memory_order_release);
    }
}

void TWriterMetrics::StopOldestAgeGauge() noexcept {
    DeliveryClosed.store(true, std::memory_order_release);
    DeactivateOldestAgeGauge();
    if (Outstanding) {
        const std::lock_guard lock(Outstanding->Mutex);
        Outstanding->Closed = true;
        Outstanding->Clear();
    }
    OldestAgeGauge.Retire();
}

size_t TWriterMetrics::TWaitSamples::Take(std::span<double> samples) noexcept {
    const auto count = std::min(samples.size(), Values.size());
    if (count == 1) {
        samples.front() = Values.front();
        Values.pop_front();
    } else {
        std::copy_n(Values.begin(), count, samples.begin());
        Values.erase(Values.begin(), Values.begin() + count);
    }
    return count;
}

template <class TSamples>
void TWriterMetrics::ExportDuration(THistogramExport& histogram, TSamples& samples, std::string_view name,
    std::string_view description, bool samplesDeferred, TTimePoint& nextPublish) noexcept
{
    if (samples.Empty()) {
        return;
    }
    if (const auto now = TClock::now(); now < histogram.RetryAt) {
        nextPublish = std::min(nextPublish, histogram.RetryAt);
        return;
    }
    if (!histogram.Handle) {
        histogram.Handle = TryRegisterDurationHistogram(*Registry, name, BaseLabels, description);
        if (!histogram.Handle) {
            constexpr auto maxRetryDelay = std::chrono::milliseconds(400);
            histogram.RetryAt = TClock::now() + histogram.RegistrationRetryDelay;
            histogram.RegistrationRetryDelay = std::min(histogram.RegistrationRetryDelay * 2, TClock::duration(maxRetryDelay));
            nextPublish = std::min(nextPublish, histogram.RetryAt);
            return;
        }
    }

    constexpr size_t exportBatchSize = 1024;
    histogram.RetryAt = {};
    if (auto* bulk = dynamic_cast<IWriterHistogram*>(histogram.Handle.get())) {
        std::array<double, exportBatchSize> batch;
        const auto count = samples.Take(batch);
        bulk->RecordBatch(std::span(batch.data(), count));
    } else {
        try {
            double sample;
            for (size_t i = 0; i < exportBatchSize && samples.Take(std::span(&sample, 1)); ++i) {
                // A throwing Record may already have applied this point. Only
                // this invocation is ambiguous. Every later point stays queued.
                histogram.Handle->Record(sample);
            }
        } catch (...) {
            histogram.RetryAt = TClock::now() + PublishRetryDelay;
        }
    }
    if (!samples.Empty() || samplesDeferred) {
        nextPublish = std::min(nextPublish, std::max(histogram.RetryAt, TClock::now()));
    }
}

void TWriterMetrics::RecordAccepted(std::uint64_t bytes, TTimePoint acceptedAt, TWaitStart waitStart) noexcept {
    const auto waitSeconds = waitStart
        ? std::chrono::duration<double>(acceptedAt - *waitStart).count()
        : 0.0;
    try {
        const std::lock_guard lock(Mutex);
        ++Pending.Accepted;
        Pending.AcceptedBytes += bytes;
        Pending.ReportAcceptedBytes = true;
        RequestPublish();
        if (waitStart) {
            PendingBufferWait.Values.push_back(waitSeconds);
        }
    } catch (...) {
        return;
    }
}

TWriterMetrics::TAckSamples::~TAckSamples() {
    // Large batches and a stalled exporter can build long chains.
    while (Pop()) {
    }
}

void TWriterMetrics::TAckSamples::Push(TWriterMessageMetricsPtr message) noexcept {
    auto& link = Tail ? Tail->NextCompleted : Head;
    Tail = message.Get();
    link = std::move(message);
}

TWriterMessageMetricsPtr TWriterMetrics::TAckSamples::Pop() noexcept {
    auto message = std::move(Head);
    if (message) {
        Head = std::move(message->NextCompleted);
        if (!Head) {
            Tail = nullptr;
        }
    }
    return message;
}

void TWriterMetrics::TAckSamples::Append(TAckSamples& other) noexcept {
    if (Tail && !other.Empty() && Tail->AckSeconds == other.Head->AckSeconds) {
        Tail->AckCount += other.Pop()->AckCount;
    }
    if (!other.Empty()) {
        auto& link = Tail ? Tail->NextCompleted : Head;
        link = std::move(other.Head);
        Tail = std::exchange(other.Tail, nullptr);
    }
}

size_t TWriterMetrics::TAckSamples::Take(std::span<double> samples) noexcept {
    size_t written = 0;
    while (Head && written < samples.size()) {
        const auto count = std::min<std::uint64_t>(samples.size() - written, Head->AckCount);
        std::fill_n(samples.begin() + written, count, Head->AckSeconds);
        written += count;
        Head->AckCount -= count;
        if (Head->AckCount == 0) {
            Pop();
        }
    }
    return written;
}

void TWriterMetrics::CollectAcknowledgement(TAckBatch& batch,
    const TWriterMessageMetricsPtr& message, TWaitStart acknowledgedAt, bool countWritten) noexcept
{
    if (!message || message->Completed.exchange(true, std::memory_order_relaxed)) {
        return;
    }
    if (countWritten) {
        ++batch.Written;
    }

    const auto firstSentAt = message->FirstSentAt.load(std::memory_order_acquire);
    if (acknowledgedAt && firstSentAt != TClock::time_point{} && *acknowledgedAt >= firstSentAt) {
        message->AckSeconds = std::chrono::duration<double>(*acknowledgedAt - firstSentAt).count();
        message->AckCount = 1;
    }
    if (Outstanding || message->AckCount != 0) {
        batch.Completed.Push(message);
    }
}

void TWriterMetrics::RecordAckBatch(TAckBatch&& batch) noexcept {
    if (Outstanding && (!batch.Completed.Empty() || batch.Untracked != 0)) {
        const std::lock_guard lock(Outstanding->Mutex);
        if (!Outstanding->Closed) {
            for (auto* message = batch.Completed.Head.Get(); message; message = message->NextCompleted.Get()) {
                Outstanding->Erase(*message);
            }
            Outstanding->Untracked -= batch.Untracked;
            Outstanding->PublishHead();
        }
    }
    TAckSamples runs;
    while (auto message = batch.Completed.Pop()) {
        if (message->AckCount == 0) {
            continue;
        }
        if (runs.Tail && runs.Tail->AckSeconds == message->AckSeconds) {
            runs.Tail->AckCount += message->AckCount;
        } else {
            runs.Push(std::move(message));
        }
    }
    if (batch.Written != 0 || !runs.Empty()) {
        const std::lock_guard lock(Mutex);
        Pending.Written += batch.Written;
        PendingAck.Append(runs);
        RequestPublish();
    }
}

void TWriterMetrics::RecordError(EStatus status, ERetryDecision decision, std::optional<EErrorType> type) noexcept {
    if (status == EStatus::SUCCESS) {
        return;
    }
    try {
        const auto names = GetEnumNames<EStatus>();
        if (names.find(status) == names.end()) {
            status = EStatus::STATUS_UNDEFINED;
        }
        const auto errorType = type.value_or(CategorizeErrorType(status) == kErrorTypeTransport
            ? EErrorType::Transport : EErrorType::Ydb);
        const std::lock_guard lock(Mutex);
        ++Pending.Errors[{status, decision, errorType}];
        RequestPublish();
    } catch (...) {
        return;
    }
}

void TWriterMetrics::RequestPublish() noexcept {
    Progress->Submit();
    SchedulePublish();
}

void TWriterMetrics::SchedulePublish(TClock::duration delay) noexcept {
    const auto due = TClock::now() + delay;
    if (PublishAt && *PublishAt <= due) {
        return;
    }
    PublishAt = due;
    if (!DrainScheduled) {
        DrainScheduled = Dispatch->Enqueue(shared_from_this(), due);
    } else {
        Dispatch->Advance(*this, due);
        Wakeup.notify_one();
    }
}

void TWriterMetrics::ReleaseOwner(std::shared_ptr<TWriterMetrics> metrics) noexcept {
    const std::lock_guard lock(metrics->Mutex);
    metrics->OwnerReleased = true;
    metrics->RequestPublish();
    // The queued or running lane retains the state before we release it.
}

void TWriterMetrics::Run() noexcept {
    constexpr auto idleTimeout = std::chrono::milliseconds(100);
    CurrentExportDispatch = Dispatch.get();
    std::unique_lock lock(Mutex);
    for (;;) {
        if (!PublishAt) {
            if (OwnerReleased || !Wakeup.wait_for(lock, idleTimeout, [&] { return PublishAt.has_value(); })) {
                DrainScheduled = false;
                return;
            }
            continue;
        }

        const auto due = *PublishAt;
        if (due > TClock::now()) {
            DrainScheduled = Dispatch->Enqueue(shared_from_this(), due);
            return;
        }
        PublishAt.reset();
        lock.unlock();
        Publish();
        std::this_thread::yield();
        lock.lock();
    }
}

bool TWriterMetrics::PublishCounter(
    TCounter& counter, std::string_view name, const NMetrics::TLabels& labels,
    std::string_view description, std::string_view unit, std::uint64_t& delta,
    TClock::time_point& nextPublish) noexcept
{
    constexpr auto maxRetryDelay = std::chrono::milliseconds(400);
    constexpr std::uint64_t legacyChunk = 4096;
    const bool firstObservation = !counter.Handle;
    if (firstObservation) {
        if (const auto now = TClock::now(); now < counter.RetryAt) {
            nextPublish = std::min(nextPublish, counter.RetryAt);
            return false;
        }
        counter.Handle = TryRegisterCounter(*Registry, name, labels, description, unit);
        if (!counter.Handle) {
            counter.RetryAt = TClock::now() + counter.RetryDelay;
            counter.RetryDelay = std::min(counter.RetryDelay * 2, TClock::duration(maxRetryDelay));
            nextPublish = std::min(nextPublish, counter.RetryAt);
            return false;
        }
        counter.Bulk = dynamic_cast<NMetrics::IBulkCounter*>(counter.Handle.get()) != nullptr;
    }
    // The effect of one throwing call is unknown. Acknowledge only what was
    // called, then retain any legacy increments we have not called yet.
    if (delta == 0 && !firstObservation) {
        return true;
    }
    try {
        if (delta == 0) {
            ObserveInitialWriterCounterZero(*counter.Handle);
        } else if (counter.Bulk) {
            counter.Handle->Add(std::exchange(delta, 0));
        } else {
            const auto count = std::min(delta, legacyChunk);
            for (std::uint64_t i = 0; i < count; ++i) {
                --delta;
                counter.Handle->Inc();
            }
        }
    } catch (...) {
        if (delta > 0) {
            nextPublish = std::min(nextPublish, TClock::now() + PublishRetryDelay);
        }
        return delta == 0;
    }
    if (delta > 0) {
        nextPublish = std::min(nextPublish, TClock::now());
    }
    return delta == 0;
}

void TWriterMetrics::Publish() noexcept {
    TUpdates updates;
    std::uint64_t through;
    bool draining;
    bool waitSamplesDeferred;
    bool ackSamplesDeferred;
    {
        const std::lock_guard lock(Mutex);
        updates = std::exchange(Pending, {});
        if (BufferWaitSamples.Empty()) {
            BufferWaitSamples.Values.swap(PendingBufferWait.Values);
        }
        waitSamplesDeferred = !PendingBufferWait.Empty();
        if (AckSamples.Empty()) {
            AckSamples.Append(PendingAck);
        }
        ackSamplesDeferred = !PendingAck.Empty();
        Gauges.splice(Gauges.end(), PendingGauges);
        draining = OwnerReleased;
        through = Progress->GetSubmitted();
    }

    auto nextPublish = TClock::time_point::max();
    if (updates.Accepted > 0) {
        PublishCounter(SendingMessages, MetricName::kTopicWriterSendingMessages, BaseLabels,
            "Number of messages accepted by the Topic Writer.", MetricUnit::kMessage, updates.Accepted, nextPublish);
    }
    if (updates.ReportAcceptedBytes) {
        updates.ReportAcceptedBytes = !PublishCounter(SendingBytes, MetricName::kTopicWriterSendingBytes, BaseLabels,
            "Uncompressed body bytes accepted by the Topic Writer.", MetricUnit::kBytes, updates.AcceptedBytes, nextPublish);
    }
    if (updates.Written > 0) {
        PublishCounter(WrittenMessages, MetricName::kTopicWriterWrittenMessages, BaseLabels,
            "Number of messages acknowledged by the server to the Topic Writer.", MetricUnit::kMessage, updates.Written, nextPublish);
    }
    for (auto it = updates.Errors.begin(); it != updates.Errors.end();) {
        if (PublishError(it->first, it->second, nextPublish)) {
            it = updates.Errors.erase(it);
        } else {
            ++it;
        }
    }

    ExportDuration(BufferWait, BufferWaitSamples, MetricName::kTopicWriterBufferWaitDuration,
        "Time spent waiting for buffer space before a message was accepted by the Topic Writer.",
        waitSamplesDeferred, nextPublish);
    ExportDuration(AckDuration, AckSamples, MetricName::kTopicWriterMessageAckDuration,
        "Time from first transmission to server acknowledgement for a Topic Writer message.",
        ackSamplesDeferred, nextPublish);

    RetireGauges(draining);
    if (nextPublish != TClock::time_point::max()) {
        const std::lock_guard lock(Mutex);
        Pending.Accepted += updates.Accepted;
        Pending.AcceptedBytes += updates.AcceptedBytes;
        Pending.ReportAcceptedBytes |= updates.ReportAcceptedBytes;
        Pending.Written += updates.Written;
        Pending.Errors.merge(updates.Errors);
        for (const auto& [key, count] : updates.Errors) {
            Pending.Errors.find(key)->second += count;
        }
        SchedulePublish(nextPublish - TClock::now());
    } else {
        Progress->Complete(through);
    }

    // Gauge registration is independent of queued updates and may need to
    // retry while the Writer is idle.
    if (!draining) {
        PublishGauges();
    }
}

bool TWriterMetrics::PublishError(const TErrorKey& key, std::uint64_t& count,
    TClock::time_point& nextPublish) noexcept
{
    try {
        const auto [status, decision, type] = key;
        NMetrics::TLabels labels = BaseLabels;
        labels.emplace(MetricLabel::kStatusCode, status == EStatus::STATUS_UNDEFINED
            ? MetricValue::kUnknownStatus
            : std::string_view(NEnumSerializationRuntime::ToStringBuf(status)));
        labels.emplace(MetricLabel::kRetryDecision, decision == ERetryDecision::Retry
            ? MetricValue::kSessionErrorRetryDecisionRetry
            : MetricValue::kSessionErrorRetryDecisionStop);
        labels.emplace(MetricLabel::kErrorType, GetErrorType(type));
        return PublishCounter(SessionErrors[key], MetricName::kTopicWriterSessionErrors, labels,
            "Number of Topic Writer session errors by recovery decision and SDK status.", MetricUnit::kError,
            count, nextPublish);
    } catch (...) {
        // Preparing labels has no backend side effects, so keep the entire delta.
        nextPublish = std::min(nextPublish, TClock::now() + PublishRetryDelay);
        return false;
    }
}

struct TWriterBufferMetrics::TState {
    std::atomic_uint64_t Used = 0;
    std::atomic_bool Active = true;
};

TWriterBufferMetrics::~TWriterBufferMetrics() {
    Close();
}

void TWriterBufferMetrics::Register(const std::shared_ptr<TWriterMetrics>& metrics) noexcept {
    if (!metrics || !metrics->HasObservableGauges()) {
        return;
    }
    try {
        SharedState = std::make_shared<TState>();
        metrics->RegisterObservableGauge(UsedGauge,
            MetricName::kTopicWriterBufferUsedBytes,
            [state = SharedState]() -> std::optional<double> {
                if (!state->Active.load(std::memory_order_acquire)) {
                    return std::nullopt;
                }
                return static_cast<double>(state->Used.load(std::memory_order_relaxed));
            }, "Bytes charged to the Topic Writer buffer budget.", MetricUnit::kBytes);
        metrics->RegisterObservableGauge(LimitGauge,
            MetricName::kTopicWriterBufferLimitBytes,
            [state = SharedState, limit = Limit]() -> std::optional<double> {
                if (!state->Active.load(std::memory_order_acquire)) {
                    return std::nullopt;
                }
                return static_cast<double>(limit);
            }, "Limit of the Topic Writer buffer budget.", MetricUnit::kBytes);
    } catch (...) {
        // Metrics allocation failure must not affect budget accounting.
        return;
    }
}

std::atomic_uint64_t& TWriterBufferMetrics::GetUsed() noexcept {
    return SharedState ? SharedState->Used : LocalUsed;
}

void TWriterBufferMetrics::PublishUsed(std::uint64_t used) noexcept {
    if (SharedState) {
        SharedState->Used.store(used, std::memory_order_relaxed);
    }
}

void TWriterBufferMetrics::Deactivate() noexcept {
    if (SharedState) {
        SharedState->Active.store(false, std::memory_order_release);
    }
}

void TWriterBufferMetrics::Close() noexcept {
    Deactivate();
    UsedGauge.Retire();
    LimitGauge.Retire();
}

} // namespace NYdb::NTopic
