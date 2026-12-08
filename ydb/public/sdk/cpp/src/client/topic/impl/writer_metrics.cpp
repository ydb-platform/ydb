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

// Export in turns so a busy series leaves time for other series and counters.
constexpr std::size_t MaxDurationSamplesPerTurn = 1024;
constexpr auto InitialDurationRetryDelay = std::chrono::milliseconds(10);
constexpr auto MaxDurationRetryDelay = std::chrono::milliseconds(250);

std::string_view GetMetricCodec(ECodec codec) {
    switch (codec) {
        case ECodec::RAW:
            return "raw";
        case ECodec::GZIP:
            return "gzip";
        case ECodec::LZOP:
            return "lzop";
        case ECodec::ZSTD:
            return "zstd";
        case ECodec::KAFKA_BATCH:
            return "kafka_batch";
        default: {
            constexpr std::uint32_t lastCustomCodec = 19999; // ydb_topic.proto, Codec
            const auto code = static_cast<std::uint32_t>(codec);
            return code >= static_cast<std::uint32_t>(ECodec::CUSTOM) && code <= lastCustomCodec ? "custom" : "unknown";
        }
    }
}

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

std::string_view GetProcessingErrorType(TWriterMetrics::EProcessingError error) {
    switch (error) {
        case TWriterMetrics::EProcessingError::CodecLookup:
            return MetricValue::kCodecLookupError;
        case TWriterMetrics::EProcessingError::Compression:
            return MetricValue::kCompressionError;
        case TWriterMetrics::EProcessingError::DeferredPublication:
            return MetricValue::kDeferredPublicationError;
        case TWriterMetrics::EProcessingError::None:
            break;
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

thread_local const TWriterMetricsDispatch* CurrentExportDispatch = nullptr;

} // namespace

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
        return MakeIntrusive<TWriterMessageMetrics>(TClock::now());
    } catch (...) {
        return {};
    }
}

void TWriterMetrics::RecordAccepted(std::uint64_t bytes) noexcept {
    try {
        const std::lock_guard lock(Mutex);
        ++Pending.Accepted;
        Pending.AcceptedBytes += bytes;
        Pending.ReportAcceptedBytes = true;
        RequestPublish();
    } catch (...) {
        return;
    }
}

void TWriterMetrics::RecordWritten(std::uint64_t count) noexcept {
    if (count == 0) {
        return;
    }
    try {
        const std::lock_guard lock(Mutex);
        Pending.Written += count;
        RequestPublish();
    } catch (...) {
        return;
    }
}

void TWriterMetrics::RecordWritten(const TWriterMessageMetricsPtr& message) noexcept {
    if (message && !message->Written.exchange(true, std::memory_order_relaxed)) {
        RecordWritten(1);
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

void TWriterMetrics::RecordProcessing(std::vector<TWriterMessageMetricsPtr> messages,
    ECodec codec, EProcessingError error, TClock::time_point finishedAt) noexcept
{
    std::erase_if(messages, [](const auto& message) {
        return !message || message->Prepared.exchange(true, std::memory_order_relaxed);
    });
    if (messages.empty()) {
        return;
    }
    try {
        const TDurationKey key{EDuration::Processing, GetMetricCodec(codec), error};
        const std::lock_guard lock(Mutex);
        // Transfer the existing batch; convert its timestamps on the publishing lane.
        DurationSeries[key].Pending.push_back({TProcessingBatch{finishedAt, std::move(messages)}});
        RequestPublish();
    } catch (...) {
        return;
    }
}

void TWriterMetrics::RecordCompression(ECodec codec, EProcessingError error, TClock::duration elapsed) noexcept {
    try {
        const TDurationKey key{EDuration::Compression, GetMetricCodec(codec), error};
        const auto value = std::chrono::duration<double>(elapsed).count();
        const std::lock_guard lock(Mutex);
        auto& pending = DurationSeries[key].Pending;
        if (pending.empty() || pending.back().Offset != 0 || pending.back().Remaining() == MaxDurationSamplesPerTurn) {
            pending.push_back({std::vector<double>{value}});
        } else {
            std::get<std::vector<double>>(pending.back().Data).push_back(value);
        }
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
    metrics->SchedulePublish();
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
    {
        const std::lock_guard lock(Mutex);
        updates = std::exchange(Pending, {});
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

    PublishDurationChunk(nextPublish);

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

std::shared_ptr<NMetrics::IHistogram> TWriterMetrics::RegisterDurationHistogram(const TDurationKey& key) {
    const auto [duration, codec, error] = key;
    const bool compression = duration == EDuration::Compression;
    const auto name = compression ? MetricName::kTopicWriterCompressionDuration : MetricName::kTopicWriterMessageProcessingDuration;
    const auto description = compression
        ? "Seconds inside each Topic Writer compressor call, excluding queue wait."
        : "Seconds from admission to a prepared block or processing error for each Topic Writer message, including RAW and pre-encoded messages.";
    auto labels = BaseLabels;
    labels.emplace(MetricLabel::kCodec, codec);
    labels.emplace(MetricLabel::kOutcome, error == EProcessingError::None ? MetricValue::kOutcomeOk : MetricValue::kOutcomeError);
    if (error != EProcessingError::None) {
        labels.emplace(MetricLabel::kErrorType, GetProcessingErrorType(error));
    }
    return RegisterHistogramWithoutMetricBuffer(
        *Registry, std::string(name), GetTopicWriterDurationBuckets(), labels, description, std::string(MetricUnit::kSeconds));
}

std::size_t TWriterMetrics::TDurationBatch::Remaining() const noexcept {
    const auto* processing = std::get_if<TProcessingBatch>(&Data);
    return (processing ? processing->Messages.size() : std::get<std::vector<double>>(Data).size()) - Offset;
}

void TWriterMetrics::PublishDurationChunk(TClock::time_point& nextPublish) noexcept {
    // Detach one batch while calling the backend. Its queue entry stays valid and
    // fresh work can be accepted while the callback is in progress.
    std::list<TDurationBatch> work;
    TDurationKey key;
    TDurationSeries* series;
    {
        const std::lock_guard lock(Mutex);
        const auto now = TClock::now();
        auto firstReady = DurationSeries.end();
        auto nextReady = DurationSeries.end();
        std::size_t readyCount = 0;
        for (auto it = DurationSeries.begin(); it != DurationSeries.end(); ++it) {
            if (it->second.Pending.empty()) {
                continue;
            }
            if (it->second.RetryAt > now) {
                nextPublish = std::min(nextPublish, it->second.RetryAt);
                continue;
            }
            ++readyCount;
            if (firstReady == DurationSeries.end()) {
                firstReady = it;
            }
            if (nextReady == DurationSeries.end() && (!LastDurationKey || *LastDurationKey < it->first)) {
                nextReady = it;
            }
        }
        if (firstReady == DurationSeries.end()) {
            return;
        }
        if (readyCount > 1) {
            nextPublish = std::min(nextPublish, now);
        }
        const auto selected = nextReady == DurationSeries.end() ? firstReady : nextReady;
        key = selected->first;
        LastDurationKey = key;
        series = &selected->second;
        work.splice(work.begin(), series->Pending, series->Pending.begin());
    }

    auto& batch = work.front();
    const auto count = std::min(batch.Remaining(), MaxDurationSamplesPerTurn);
    const auto processing = std::get_if<TProcessingBatch>(&batch.Data);
    const auto takeSample = [&] {
        const auto index = batch.Offset++;
        if (processing) {
            auto message = std::move(processing->Messages[index]);
            return std::chrono::duration<double>(processing->FinishedAt - message->AcceptedAt).count();
        }
        return std::get<std::vector<double>>(batch.Data)[index];
    };
    bool retry;
    try {
        if (!series->Handle) {
            series->Handle = RegisterDurationHistogram(key);
        }
        if (series->Handle) {
            if (auto* bulk = dynamic_cast<IWriterHistogram*>(series->Handle.get())) {
                std::array<double, MaxDurationSamplesPerTurn> samples;
                const auto chunk = std::span(samples).first(count);
                for (auto& sample : chunk) {
                    sample = takeSample();
                }
                bulk->RecordBatch(chunk);
            } else {
                for (std::size_t i = 0; i < count; ++i) {
                    // A throwing Record may already have applied this sample. The
                    // remaining samples have not been attempted and stay queued.
                    series->Handle->Record(takeSample());
                }
            }
        }
        retry = !series->Handle;
    } catch (...) {
        retry = true;
    }

    const auto now = TClock::now();
    if (retry) {
        series->RetryDelay = std::clamp(series->RetryDelay * 2,
            TClock::duration(InitialDurationRetryDelay), TClock::duration(MaxDurationRetryDelay));
        series->RetryAt = now + series->RetryDelay;
    } else {
        series->RetryAt = {};
        series->RetryDelay = {};
    }

    const std::lock_guard lock(Mutex);
    if (batch.Remaining() > 0) {
        series->Pending.splice(series->Pending.begin(), work);
    }
    if (!series->Pending.empty()) {
        nextPublish = std::min(nextPublish, std::max(series->RetryAt, now));
    }
}

} // namespace NYdb::NTopic
