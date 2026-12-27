#pragma once

#include "otel_any_value_builder.h"

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>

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
#include <condition_variable>
#include <memory>
#include <mutex>
#include <shared_mutex>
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
        ui32 MaxActiveRequests = 10;
        ui64 MaxQueuedMessages = 10;
        TDuration FirstRetryBackoff = TDuration::MilliSeconds(100);
        TDuration LastRetryBackoff = TDuration::MilliSeconds(5000);
        ui16 MaxRetryCount = 5;
        TDuration DumpStatisticsInterval = TDuration::Seconds(1);

        grpc::ChannelArguments ChannelArgs;

        TOtelSettings();
    };

    explicit TBaseOtelLogSink(TOtelSettings settings);

    ~TBaseOtelLogSink() override;

    void Write(const TLogMessage& message) override;
    void Stop() override;
    void DumpStatistics();

    bool IsAlive() const;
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
        kv->set_key(EncodeOtelProtoStringField(key));
        *kv->mutable_value() = CreateAnyValue(std::forward<TValue>(val));
    }
    static otel_logs_v1::SeverityNumber GetOtelSeverity(NActors::NLog::EPrio priority);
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
    const NLog::TSettings* LogSettings {nullptr};

private:
    static ui64 GetLogRecordsCount(const otel_collector_logs_v1::ExportLogsServiceRequest& request);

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
        grpc::ClientContext Context;
        unsigned RequestNum{0};
        otel_collector_logs_v1::ExportLogsServiceRequest Request;
        otel_collector_logs_v1::ExportLogsServiceResponse Response;
        TAdaptiveLock RetryAlarmLock;
        TLockedSharedPtr<grpc::Alarm> RetryAlarm;
        std::optional<TDuration> LastRetryBackoff;
    };
    using TRequestSPtr = std::shared_ptr<TRequest>;

    std::unordered_map<ui64, TRequestSPtr> ActiveRequests;
    std::mutex ActiveRequestsMutex;
    ui64 NextRequestId{1};
    bool AutoFlushOnCompleteRequest{false};
    std::atomic<ui64> RecordsInFly{0};

    // Messages queue
    std::vector<TLogMessage> Messages;
    TAdaptiveLock MessagesLock;

    void Flush(bool acquireStopLock);

    void SendLogRequest(TRequestSPtr request);
    void ScheduleRetryRequest(TRequestSPtr request, std::optional<TDuration> retryBackoffOverride = std::nullopt);
    std::optional<TDuration> TryExtractRetryDelay(const grpc::Status& status);
    void RetryRequest(TRequestSPtr request, bool alarmExpired);
    void RemoveActiveRequest(ui64 requestId);
    bool CheckRetryCount(TRequestSPtr request);
    void ScheduleFlush(bool immediate, bool acquireStopLock);
    void ProcessLogResponse(TRequestSPtr request, const grpc::Status& status);

    TLockedSharedPtr<grpc::Channel> Channel;
    TLockedSharedPtr<otel_collector_logs_v1::LogsService::Stub> Stub;
    
    std::atomic<bool> Stopped{false};
    std::shared_mutex StopLock;
    
    std::recursive_mutex FlushAlarmLock;
    std::shared_ptr<grpc::Alarm> FlushAlarm;
    enum class TFlushScheduleState : ui8 {
        NotScheduled = 0,
        ScheduledDelayed,
        ScheduledImmediate,
    };
    TFlushScheduleState FlushScheduleState{TFlushScheduleState::NotScheduled};
    std::atomic<bool> AutoFlushByTimeStarted{false};

    std::atomic<ui64> SkipedRecords{0};
    std::atomic<bool> DumpScheduled{false};

    std::atomic<ui32> InCallbacks{0};
    std::mutex InCallbacksMutex;
    std::condition_variable InCallbacksDrained;

    class TInCallbackGuard {
    public:
        explicit TInCallbackGuard(TBaseOtelLogSink& sink)
            : Sink(sink)
        {
            Sink.InCallbacks.fetch_add(1, std::memory_order_acq_rel);
        }

        ~TInCallbackGuard() {
            if (Sink.InCallbacks.fetch_sub(1, std::memory_order_acq_rel) == 1) {
                std::lock_guard lock(Sink.InCallbacksMutex);
                Sink.InCallbacksDrained.notify_all();
            }
        }

        TInCallbackGuard(const TInCallbackGuard&) = delete;
        TInCallbackGuard& operator=(const TInCallbackGuard&) = delete;

    private:
        TBaseOtelLogSink& Sink;
    };
};


class TDumpStatisticActor : public NActors::TActorBootstrapped<TDumpStatisticActor> {
public:
    TDumpStatisticActor(std::shared_ptr<TBaseOtelLogSink> sink, TDuration interval);

    void Bootstrap();

    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            HFunc(NActors::TEvents::TEvWakeup, HandleWakeup);
        }
    }

private:
    void HandleWakeup(NActors::TEvents::TEvWakeup::TPtr& ev, const NActors::TActorContext& ctx);
    void ScheduleNextFlush();

    const std::shared_ptr<TBaseOtelLogSink> Sink;
    const TDuration Interval;
};

}  // namespace NActors::NStructuredLog
