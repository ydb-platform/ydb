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
    std::atomic<bool> Sent = false;
    std::atomic<bool> Written = false;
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

    const std::shared_ptr<NMetrics::IMetricRegistry>& GetRegistry() const { return Registry; }
    const NMetrics::TLabels& GetBaseLabels() const { return BaseLabels; }

    static std::uint64_t GetUncompressedSize(const TWriteMessage& message) noexcept;
    static TWriterMessageMetricsPtr MakeMessageMetrics() noexcept;

    bool HasObservableGauges() const noexcept { return ObservableRegistry != nullptr; }
    bool RegisterObservableGauge(TWriterGaugeRegistration& registration,
        std::string_view name, NMetrics::IObservableGaugeRegistry::TObservableGaugeCallback callback,
        std::string_view description, std::string_view unit) noexcept;

    void RecordAccepted(std::uint64_t bytes, TTimePoint acceptedAt, TWaitStart waitStart = {}) noexcept;
    void RecordWritten(std::uint64_t count) noexcept;
    void RecordWritten(const TWriterMessageMetricsPtr& message) noexcept;
    void RecordError(EStatus status, ERetryDecision decision, std::optional<EErrorType> type = std::nullopt) noexcept;

private:
    friend class TWriterGaugeRegistration;
    friend class TWriterMetricsDispatch;
    static constexpr auto PublishRetryDelay = std::chrono::milliseconds(25);

    struct THistogramExport {
        std::shared_ptr<NMetrics::IHistogram> Handle;
        std::deque<double> Samples;
        TTimePoint RetryAt{};
        TClock::duration RegistrationRetryDelay = PublishRetryDelay;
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
    void ExportDuration(THistogramExport& histogram, std::string_view name,
        const NMetrics::TLabels& labels, std::string_view description, TTimePoint& nextPublish) noexcept;

    const std::shared_ptr<NMetrics::IMetricRegistry> Registry;
    NMetrics::IObservableGaugeRegistry* const ObservableRegistry;
    const NMetrics::TLabels BaseLabels;
    const std::shared_ptr<TWriterMetricsDispatch> Dispatch;
    const std::shared_ptr<TWriterMetricsProgress> Progress;

    std::mutex Mutex;
    std::condition_variable Wakeup;
    TUpdates Pending;
    std::list<std::shared_ptr<TWriterGaugeRegistration::TState>> PendingGauges;
    // Retaining the raw values preserves any provider's histogram Views. The
    // queue uses one double per pending admission and grows if export lags.
    std::deque<double> PendingBufferWait;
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
