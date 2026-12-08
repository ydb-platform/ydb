#pragma once

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/metrics/metrics.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/status_codes.h>

#include <util/datetime/base.h>
#include <util/generic/ptr.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <list>
#include <mutex>
#include <optional>
#include <span>
#include <string_view>
#include <tuple>

namespace NYdb::inline Dev::NTopic {

struct TWriteMessage;
struct TWriteSessionSettings;
class TWriterMetricsDispatch;
class TWriterMetricsExecutor;
class TWriterMetricsProgress;

// Shared between a Producer message and the streams it passes through during recovery.
struct TWriterMessageMetrics final : TAtomicRefCount<TWriterMessageMetrics> {
    std::chrono::steady_clock::time_point AcceptedAt;
    std::atomic<std::chrono::steady_clock::time_point> FirstSentAt{};
    std::atomic<bool> Completed = false;
    // Intrusive links protected by the owning Writer's outstanding-message lock.
    TWriterMessageMetrics* PreviousOutstanding = nullptr;
    TIntrusivePtr<TWriterMessageMetrics> NextOutstanding;

    // Owned by the ACK batch or export queue after completion.
    TIntrusivePtr<TWriterMessageMetrics> NextCompleted;
    double AckSeconds = 0;
    std::uint64_t AckCount = 0;
};
using TWriterMessageMetricsPtr = TIntrusivePtr<TWriterMessageMetrics>;

// Retiring suppresses observations immediately. The exporter owns backend
// registrations, including registrations that are still in flight at Close.
class TWriterGaugeRegistration {
public:
    TWriterGaugeRegistration() = default;
    TWriterGaugeRegistration(const TWriterGaugeRegistration&) = delete;
    TWriterGaugeRegistration& operator=(const TWriterGaugeRegistration&) = delete;
    ~TWriterGaugeRegistration();

    void Retire() noexcept;

private:
    friend class TWriterMetrics;
    struct TState;
    std::shared_ptr<TState> State;
};

class TWriterMetrics : public std::enable_shared_from_this<TWriterMetrics> {
    struct TOutstandingMessages;

    // Owns message records without allocating new queue nodes. A completed
    // record with AckCount > 1 represents consecutive identical durations.
    struct TAckSamples {
        TAckSamples() = default;
        TAckSamples(const TAckSamples&) = delete;
        TAckSamples& operator=(const TAckSamples&) = delete;
        ~TAckSamples();
        bool Empty() const noexcept { return !Head; }
        void Push(TWriterMessageMetricsPtr message) noexcept;
        TWriterMessageMetricsPtr Pop() noexcept;
        void Append(TAckSamples& other) noexcept;
        size_t Take(std::span<double> samples) noexcept;

        TWriterMessageMetricsPtr Head;
        TWriterMessageMetrics* Tail = nullptr;
    };

public:
    using TClock = std::chrono::steady_clock;
    using TTimePoint = TClock::time_point;
    using TWaitStart = std::optional<TTimePoint>;

    enum class EErrorType {
        Ydb,
        Transport,
        AuthenticationError,
        ContractViolation,
        YdbException,
        YException,
        BadAlloc,
        SystemError,
        InvalidArgument,
        LogicError,
        RuntimeError,
        StdException,
        UnknownException,
    };
    enum class ERetryDecision { Retry, Stop };

    static std::shared_ptr<TWriterMetricsExecutor> CreateExecutor();
    static bool Flush(const std::shared_ptr<TWriterMetricsExecutor>& executor, TDuration timeout);
    static std::shared_ptr<TWriterMetrics> Create(
        const TWriteSessionSettings& settings, std::shared_ptr<NMetrics::IMetricRegistry> registry,
        std::shared_ptr<TWriterMetricsExecutor> executor) noexcept;

    static std::uint64_t GetUncompressedSize(const TWriteMessage& message) noexcept;
    static TWriterMessageMetricsPtr MakeMessageMetrics() noexcept;

    bool HasObservableGauges() const noexcept { return ObservableRegistry != nullptr; }
    bool RegisterObservableGauge(TWriterGaugeRegistration& registration,
        std::string_view name, NMetrics::IObservableGaugeRegistry::TObservableGaugeCallback callback,
        std::string_view description, std::string_view unit) noexcept;

    // A scrape and an ACK cannot see a half-completed enqueue. Commit only
    // after insertion succeeds, before invoking SDK work or event handlers.
    class TAdmission {
    public:
        TAdmission(const TWriterMetrics* metrics, TWriterMessageMetricsPtr message) noexcept;
        void Commit() noexcept;
        TClock::time_point GetAcceptedAt() const noexcept { return AcceptedAt; }

    private:
        const bool Enabled;
        TOutstandingMessages* const Outstanding;
        TWriterMessageMetricsPtr Message;
        std::unique_lock<std::mutex> Lock;
        TClock::time_point AcceptedAt{};
    };

    void StartOldestAgeGauge() noexcept;
    // The terminal event suppresses scrapes while ACKs already received can finish.
    void DeactivateOldestAgeGauge() noexcept;
    void StopOldestAgeGauge() noexcept;

    void RecordAccepted(std::uint64_t bytes, TClock::time_point acceptedAt, TWaitStart waitStart = {}) noexcept;

    struct TAckBatch {
        TAckSamples Completed;
        std::uint64_t Written = 0;
        std::uint64_t Untracked = 0;
    };

    // The Producer can dequeue a request while its Write is finishing admission.
    // Wait before processing that request so completion cannot race admission.
    void WaitForAdmission() const noexcept;
    void RetireUntrackedMessage() noexcept;

    // Sample once when receiving a response or beginning split recovery.
    // A response received before close can publish its entire batch afterward.
    bool IsDeliveryOpen() const noexcept {
        return !DeliveryClosed.load(std::memory_order_acquire);
    }

    // The caller has already checked delivery state for the whole batch. An
    // empty timestamp retires a write without observing an acknowledgement duration.
    void CollectAcknowledgement(TAckBatch& batch, const TWriterMessageMetricsPtr& message,
        TWaitStart acknowledgedAt, bool countWritten) noexcept;
    void RecordAckBatch(TAckBatch&& batch) noexcept;
    void RecordError(EStatus status, ERetryDecision decision, std::optional<EErrorType> type = std::nullopt) noexcept;

private:
    friend class TWriterGaugeRegistration;
    friend class TWriterMetricsDispatch;
    static constexpr auto PublishRetryDelay = std::chrono::milliseconds(25);

    struct THistogramExport {
        std::shared_ptr<NMetrics::IHistogram> Handle;
        TTimePoint RetryAt{};
        TClock::duration RegistrationRetryDelay = PublishRetryDelay;
    };

    struct TWaitSamples {
        bool Empty() const noexcept { return Values.empty(); }
        size_t Take(std::span<double> samples) noexcept;

        std::deque<double> Values;
    };

    using TErrorKey = std::tuple<EStatus, ERetryDecision, EErrorType>;

    struct TUpdates {
        std::uint64_t Accepted = 0;
        std::uint64_t AcceptedBytes = 0;
        bool ReportAcceptedBytes = false;
        std::uint64_t Written = 0;
        std::map<TErrorKey, std::uint64_t> Errors;
    };

    struct TCounter {
        std::shared_ptr<NMetrics::ICounter> Handle;
        TClock::time_point RetryAt{};
        TClock::duration RetryDelay = PublishRetryDelay;
        bool Bulk = false;
    };

    TWriterMetrics(std::shared_ptr<NMetrics::IMetricRegistry> registry, NMetrics::TLabels labels,
        std::shared_ptr<TWriterMetricsDispatch> dispatch);

    // Both require Mutex. A retry schedules work without adding a new submission.
    void RequestPublish() noexcept;
    void SchedulePublish(TClock::duration delay = {}) noexcept;
    static void ReleaseOwner(std::shared_ptr<TWriterMetrics> metrics) noexcept;
    void Run() noexcept;
    void Publish() noexcept;
    bool PublishCounter(TCounter& counter, std::string_view name, const NMetrics::TLabels& labels,
        std::string_view description, std::string_view unit, std::uint64_t& delta,
        TClock::time_point& nextPublish) noexcept;
    bool PublishError(const TErrorKey& key, std::uint64_t& count,
        TClock::time_point& nextPublish) noexcept;
    void RequestGaugeRetirement() noexcept;
    void RetireGauges(bool draining) noexcept;
    void PublishGauges() noexcept;
    template <class TSamples>
    void ExportDuration(THistogramExport& histogram, TSamples& samples, std::string_view name,
        std::string_view description, bool samplesDeferred, TTimePoint& nextPublish) noexcept;

    const std::shared_ptr<NMetrics::IMetricRegistry> Registry;
    NMetrics::IObservableGaugeRegistry* const ObservableRegistry;
    const NMetrics::TLabels BaseLabels;
    const std::shared_ptr<TWriterMetricsDispatch> Dispatch;
    const std::shared_ptr<TWriterMetricsProgress> Progress;

    std::shared_ptr<TOutstandingMessages> Outstanding;
    std::atomic_bool DeliveryClosed = false;
    TWriterGaugeRegistration OldestAgeGauge;
    std::mutex Mutex;
    std::condition_variable Wakeup;
    TUpdates Pending;
    std::list<std::shared_ptr<TWriterGaugeRegistration::TState>> PendingGauges;
    // Keep the original values so the provider can apply the configured Views.
    TWaitSamples PendingBufferWait;
    TAckSamples PendingAck;
    std::optional<TClock::time_point> PublishAt;
    bool DrainScheduled = false;
    bool OwnerReleased = false;

    // Intrusive links for the dispatcher's launch queue, protected by its mutex.
    std::shared_ptr<TWriterMetrics> NextScheduled;
    TWriterMetrics* PreviousScheduled = nullptr;
    TClock::time_point ScheduledAt;
    bool InLaunchQueue = false;

    // Only the export lane accesses these handles.
    TCounter SendingMessages;
    TCounter SendingBytes;
    TCounter WrittenMessages;
    std::map<TErrorKey, TCounter> SessionErrors;
    std::list<std::shared_ptr<TWriterGaugeRegistration::TState>> Gauges;
    THistogramExport BufferWait;
    TWaitSamples BufferWaitSamples;
    THistogramExport AckDuration;
    TAckSamples AckSamples;
};

// Holds the gauges for a single public Writer. The callbacks own only numeric
// state, so collection never needs a Writer, a registration handle or its locks.
class TWriterBufferMetrics {
public:
    explicit TWriterBufferMetrics(std::uint64_t limit) noexcept
        : Limit(limit)
    {}
    ~TWriterBufferMetrics();

    void Register(const std::shared_ptr<TWriterMetrics>& metrics) noexcept;
    void Deactivate() noexcept;
    void Close() noexcept;

    std::uint64_t GetLimit() const noexcept { return Limit; }
    std::atomic_uint64_t& GetUsed() noexcept;
    void PublishUsed(std::uint64_t used) noexcept;

private:
    struct TState;

    const std::uint64_t Limit;
    std::atomic_uint64_t LocalUsed = 0;
    std::shared_ptr<TState> SharedState;
    TWriterGaugeRegistration UsedGauge;
    TWriterGaugeRegistration LimitGauge;
};

} // namespace NYdb::NTopic
