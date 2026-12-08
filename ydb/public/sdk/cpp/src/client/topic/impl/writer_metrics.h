#pragma once

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/metrics/metrics.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/status_codes.h>

#include <util/datetime/base.h>
#include <util/generic/ptr.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <list>
#include <mutex>
#include <optional>
#include <string_view>
#include <tuple>
#include <variant>

namespace NYdb::inline Dev::NTopic {

enum class ECodec : std::uint32_t;
struct TWriteMessage;
struct TWriteSessionSettings;
class TWriterMetricsDispatch;
class TWriterMetricsExecutor;
class TWriterMetricsProgress;

// Shared between a Producer message and the streams it passes through during recovery.
struct TWriterMessageMetrics final : TAtomicRefCount<TWriterMessageMetrics> {
    explicit TWriterMessageMetrics(std::chrono::steady_clock::time_point acceptedAt)
        : AcceptedAt(acceptedAt)
    {
    }

    const std::chrono::steady_clock::time_point AcceptedAt;
    std::atomic<bool> Prepared = false;
    std::atomic<bool> Sent = false;
    std::atomic<bool> Written = false;
};
using TWriterMessageMetricsPtr = TIntrusivePtr<TWriterMessageMetrics>;

class TWriterMetrics : public std::enable_shared_from_this<TWriterMetrics> {
public:
    using TClock = std::chrono::steady_clock;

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
    enum class EProcessingError { None, CodecLookup, Compression, DeferredPublication };

    static std::shared_ptr<TWriterMetricsExecutor> CreateExecutor();
    static bool Flush(const std::shared_ptr<TWriterMetricsExecutor>& executor, TDuration timeout);
    static std::shared_ptr<TWriterMetrics> Create(
        const TWriteSessionSettings& settings, std::shared_ptr<NMetrics::IMetricRegistry> registry,
        std::shared_ptr<TWriterMetricsExecutor> executor) noexcept;

    const std::shared_ptr<NMetrics::IMetricRegistry>& GetRegistry() const { return Registry; }
    const NMetrics::TLabels& GetBaseLabels() const { return BaseLabels; }

    static std::uint64_t GetUncompressedSize(const TWriteMessage& message) noexcept;
    static TWriterMessageMetricsPtr MakeMessageMetrics() noexcept;

    void RecordAccepted(std::uint64_t bytes) noexcept;
    void RecordWritten(std::uint64_t count) noexcept;
    void RecordWritten(const TWriterMessageMetricsPtr& message) noexcept;
    void RecordError(EStatus status, ERetryDecision decision, std::optional<EErrorType> type = std::nullopt) noexcept;
    void RecordProcessing(std::vector<TWriterMessageMetricsPtr> messages,
        ECodec codec, EProcessingError error, TClock::time_point finishedAt) noexcept;
    void RecordCompression(ECodec codec, EProcessingError error, TClock::duration elapsed) noexcept;

private:
    friend class TWriterMetricsDispatch;
    static constexpr auto PublishRetryDelay = std::chrono::milliseconds(25);

    using TErrorKey = std::tuple<EStatus, ERetryDecision, EErrorType>;

    enum class EDuration { Compression, Processing };
    using TDurationKey = std::tuple<EDuration, std::string_view, EProcessingError>;

    struct TProcessingBatch {
        TClock::time_point FinishedAt;
        std::vector<TWriterMessageMetricsPtr> Messages;
    };

    struct TDurationBatch {
        std::variant<std::vector<double>, TProcessingBatch> Data;
        std::size_t Offset = 0;

        std::size_t Remaining() const noexcept;
    };

    struct TDurationSeries {
        std::list<TDurationBatch> Pending;

        // Only accessed on the export lane.
        std::shared_ptr<NMetrics::IHistogram> Handle;
        TClock::time_point RetryAt{};
        TClock::duration RetryDelay{};
    };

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
    std::shared_ptr<NMetrics::IHistogram> RegisterDurationHistogram(const TDurationKey& key);
    void PublishDurationChunk(TClock::time_point& nextPublish) noexcept;

    const std::shared_ptr<NMetrics::IMetricRegistry> Registry;
    const NMetrics::TLabels BaseLabels;
    const std::shared_ptr<TWriterMetricsDispatch> Dispatch;
    const std::shared_ptr<TWriterMetricsProgress> Progress;

    std::mutex Mutex;
    std::condition_variable Wakeup;
    TUpdates Pending;
    std::map<TDurationKey, TDurationSeries> DurationSeries;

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
    std::optional<TDurationKey> LastDurationKey;
};

} // namespace NYdb::NTopic
