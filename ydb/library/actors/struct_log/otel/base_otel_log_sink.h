#pragma once

#include "otel_any_value_builder.h"

#include <ydb/library/actors/struct_log/log_sink.h>

#include <opentelemetry/proto/collector/logs/v1/logs_service.grpc.pb.h>
#include <opentelemetry/proto/collector/logs/v1/logs_service.pb.h>
#include <opentelemetry/proto/common/v1/common.pb.h>
#include <opentelemetry/proto/logs/v1/logs.pb.h>

#include <grpcpp/alarm.h>
#include <grpcpp/grpcpp.h>
#include <grpcpp/client_context.h>
#include <grpcpp/support/channel_arguments.h>
#include <grpcpp/support/status.h>

#include <util/system/guard.h>
#include <util/system/spinlock.h>

#include <atomic>
#include <chrono>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <type_traits>
#include <utility>
#include <vector>

namespace NActors::NLog {
struct TSettings;
}

namespace NActors::NStructuredLog {

namespace otel_logs_v1 = ::opentelemetry::proto::logs::v1;
namespace otel_common_v1 = ::opentelemetry::proto::common::v1;
namespace otel_collector_logs_v1 = ::opentelemetry::proto::collector::logs::v1;

/// Sends structured YDB log records to an OpenTelemetry Collector (OTLP logs / gRPC).
class TBaseOtelLogSink : public ILogSink, public std::enable_shared_from_this<TBaseOtelLogSink> {
public:
    struct TOtelSettings {
        TString CollectorUri;
        TString ScopeName = "ydb";
        TDuration RpcTimeout = TDuration::Seconds(5);

        ui64 MaxFlushBatchSize = 1000;
        std::optional<ui64> AutoFlushBatchSize;
        std::optional<TDuration> AutoFlushInterval;
        ui16 MaxActiveRequests = 10;
        ui64 MaxQueuedMessages = 10;
        TDuration FirstRetryBackoff = TDuration::MilliSeconds(100);
        TDuration LastRetryBackoff = TDuration::MilliSeconds(5000);
        ui16 MaxRetryCount = 5;

        TDuration ReportDropedTimeout = TDuration::Seconds(1);
        grpc::ChannelArguments ChannelArgs;

        TOtelSettings();
    };

    explicit TBaseOtelLogSink(TOtelSettings settings);

    ~TBaseOtelLogSink() override;

    void Write(const TLogMessage& message) override;
    void Stop() override;

protected:
    template <typename T>
    static TOtelAnyValue CreateAnyValue(T&& value) {
        using TType = std::decay_t<T>;
        return TOtelAnyValueBuilder<TType>::Build(std::forward<T>(value));
    }

    template <typename TValue>
    static void AddAttr(
        google::protobuf::RepeatedPtrField<otel_common_v1::KeyValue>& attrs,
        const TString& key,
        TValue&& val) {
        auto* kv = attrs.Add();
        kv->set_key(key);
        *kv->mutable_value() = CreateAnyValue(std::forward<TValue>(val));
    }
    static otel_logs_v1::SeverityNumber GetOtelSeverity(NActors::NLog::EPrio priority);
    static const char* GetOtelSeverityText(NActors::NLog::EPrio priority);
    TString GetComponentName(NActors::NLog::EComponent component) const;

    void FillLogRecord(otel_logs_v1::LogRecord& record, const TLogMessage& message);

    virtual void FillLogRecordAttributes(
        google::protobuf::RepeatedPtrField<otel_common_v1::KeyValue>& attrs,
        const TLogMessage& message) = 0;
    virtual void FillScopeAttributes(
        google::protobuf::RepeatedPtrField<otel_common_v1::KeyValue>& attrs) = 0;
    virtual void FillResourceAttributes(
        google::protobuf::RepeatedPtrField<otel_common_v1::KeyValue>& attrs) = 0;

    const TOtelSettings Settings;
    const NLog::TSettings* const LogSettings;

private:
    static ui64 GetLogRecordsCount(const otel_collector_logs_v1::ExportLogsServiceRequest& request);
    static std::vector<otel_collector_logs_v1::ExportLogsServiceRequest> SplitExportLogsServiceRequest(
        const otel_collector_logs_v1::ExportLogsServiceRequest& request);

    void FillLogRequest(
        const std::vector<TLogMessage>& messages,
        otel_collector_logs_v1::ExportLogsServiceRequest& request,
        size_t startIndex,
        size_t finishIndex);

    // Locked shared ptr
    template <typename T>
    class TLockedSharedPtr {
        public:
            TLockedSharedPtr() = default;

            void SetAtomic(const std::shared_ptr<T>& ptr) {
                TGuard<TAdaptiveLock> lock(Lock);
                Ptr = ptr;
            }

            void ResetAtomic() {
                TGuard<TAdaptiveLock> lock(Lock);
                Ptr.reset();
            }

            std::shared_ptr<T> GetAtomic() const {
                std::shared_ptr<T> result;
                {
                    TGuard<TAdaptiveLock> lock(Lock);
                    result = Ptr;
                }
                return result;
            }
        protected:
            TAdaptiveLock Lock;
            std::shared_ptr<T> Ptr;
    };

    // Active requests
    struct TRequest {
        ui64 Id{0};
        enum class TState {
            Sent,
            Pending,
        };
        TState State{TState::Sent};
        grpc::ClientContext Context;
        unsigned RequestNum{0};
        std::vector<otel_collector_logs_v1::ExportLogsServiceRequest> Requests;
        otel_collector_logs_v1::ExportLogsServiceResponse Response;
        TLockedSharedPtr<grpc::Alarm> RetryAlarm;
        std::optional<TDuration> LastRetryBackoff;
    };
    using TRequestSPtr = std::shared_ptr<TRequest>;

    std::unordered_map<ui64, TRequestSPtr> ActiveRequests;
    std::mutex ActiveRequestsMutex;
    ui64 NextRequestId{1};
    bool AutoFlushOnCompleteRequest{false};

    // Messages queue
    std::vector<TLogMessage> Messages;
    TAdaptiveLock MessagesLock;

    void Flush();

    bool IsAlive() const;
    void SendLogRequest(TRequestSPtr request);
    enum class TRetryReason {
        PartialSuccess,
        DeadlineExceeded,
        Unavailable,
        Error
    };
    void ScheduleRetryRequest(TRequestSPtr request, TRetryReason reason);
    void RetryRequest(TRequestSPtr request, bool alarmExpired);
    void RemoveActiveRequest(ui64 requestId);
    void AdvanceToNextExportRequest(TRequestSPtr request);
    void SplitCurrentExportRequest(TRequestSPtr request, ui64 partSize);
    void ResetExportAttempt(TRequestSPtr request);
    bool CheckRetryCount(TRequestSPtr request, bool advanceToNextOnLimit = true);
    void ScheduleFlush();
    void ProcessLogResponse(TRequestSPtr request, const grpc::Status& status);

    TLockedSharedPtr<grpc::Channel> Channel;
    TLockedSharedPtr<otel_collector_logs_v1::LogsService::Stub> Stub;
    TLockedSharedPtr<grpc::Alarm> FlushAlarm;
    std::atomic<bool> FlushScheduled;
    std::atomic<bool> Stopped{false};

    std::atomic<ui64> SkipedRecords{false};

    std::atomic<bool> ReportDropedRecords{false};

    TAdaptiveLock ScheduleReportLock;
    TInstant LastDropedReportTime;
    void ScheduleReportDropedRecords();
};

}  // namespace NActors::NStructuredLog
