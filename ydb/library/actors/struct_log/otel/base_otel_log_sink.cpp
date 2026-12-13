#include "base_otel_log_sink.h"

#include <ydb/library/actors/core/actor.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/actors/core/log_settings.h>

#include <google/rpc/error_details.pb.h>
#include <google/rpc/status.pb.h>

#include <grpcpp/support/error_details.h>

#include <algorithm>
#include <chrono>

namespace NActors::NStructuredLog {

otel_logs_v1::SeverityNumber TBaseOtelLogSink::GetOtelSeverity(NActors::NLog::EPrio priority) {
    switch (priority) {
        case NActors::NLog::EPrio::Emerg:
            return otel_logs_v1::SEVERITY_NUMBER_FATAL;
        case NActors::NLog::EPrio::Alert:
        case NActors::NLog::EPrio::Crit:
            return otel_logs_v1::SEVERITY_NUMBER_ERROR;
        case NActors::NLog::EPrio::Error:
            return otel_logs_v1::SEVERITY_NUMBER_ERROR;
        case NActors::NLog::EPrio::Warn:
            return otel_logs_v1::SEVERITY_NUMBER_WARN;
        case NActors::NLog::EPrio::Notice:
        case NActors::NLog::EPrio::Info:
            return otel_logs_v1::SEVERITY_NUMBER_INFO;
        case NActors::NLog::EPrio::Debug:
            return otel_logs_v1::SEVERITY_NUMBER_DEBUG;
        case NActors::NLog::EPrio::Trace:
            return otel_logs_v1::SEVERITY_NUMBER_TRACE;
    }
    return otel_logs_v1::SEVERITY_NUMBER_UNSPECIFIED;
}

TString TBaseOtelLogSink::GetComponentName(NActors::NLog::EComponent component) const {
    if (LogSettings) {
        return TString{LogSettings->ComponentName(component)};
    }
    return ToString(static_cast<ui32>(component));
}

void TBaseOtelLogSink::FillLogRecord(otel_logs_v1::LogRecord& record, const TLogMessage& message) {
    const uint64_t timeNs = message.Time.NanoSeconds();
    record.set_time_unix_nano(timeNs);
    record.set_observed_time_unix_nano(timeNs);
    record.set_severity_number(GetOtelSeverity(message.Priority));
    record.set_severity_text(record.severity_number() == otel_logs_v1::SEVERITY_NUMBER_UNSPECIFIED
        ? "UNSPECIFIED" : NLog::PriorityToString(message.Priority));
    *record.mutable_body() = CreateAnyValue(message.TextMessage);

    auto& attrs = *record.mutable_attributes();
    FillLogRecordAttributes(attrs, message);
}

void TBaseOtelLogSink::FillLogRequest(
    const std::vector<TLogMessage>& messages,
    otel_collector_logs_v1::ExportLogsServiceRequest& request,
    size_t startIndex,
    size_t finishIndex) {
    otel_logs_v1::ResourceLogs* resource_logs = request.add_resource_logs();
    FillResourceAttributes(*resource_logs->mutable_resource()->mutable_attributes());

    otel_logs_v1::ScopeLogs* scope_logs = resource_logs->add_scope_logs();
    scope_logs->mutable_scope()->set_name(EncodeOtelProtoStringField(Settings.ScopeName));
    FillScopeAttributes(*scope_logs->mutable_scope()->mutable_attributes());

    for(size_t i = startIndex; i < finishIndex; i++) {
        FillLogRecord(*scope_logs->add_log_records(), messages[i]);
    }
}

ui64 TBaseOtelLogSink::GetLogRecordsCount(const otel_collector_logs_v1::ExportLogsServiceRequest& request) {
    ui64 count = 0;
    for (const auto& resourceLogs : request.resource_logs()) {
        for (const auto& scopeLogs : resourceLogs.scope_logs()) {
            count += static_cast<ui64>(scopeLogs.log_records_size());
        }
    }
    return count;
}

TBaseOtelLogSink::TOtelSettings::TOtelSettings() {
    ChannelArgs.SetInt(GRPC_ARG_KEEPALIVE_TIME_MS, 60'000);
    ChannelArgs.SetInt(GRPC_ARG_KEEPALIVE_TIMEOUT_MS, 5'000);
    ChannelArgs.SetInt(GRPC_ARG_INITIAL_RECONNECT_BACKOFF_MS, 100);
    ChannelArgs.SetInt(GRPC_ARG_MAX_RECONNECT_BACKOFF_MS, 100);
}

TBaseOtelLogSink::TBaseOtelLogSink(TOtelSettings settings)
    : Settings(std::move(settings))
    , LogSettings(TlsActivationContext ? TlsActivationContext->LoggerSettings() : nullptr)
    , CreatedInTlsActivationContext(
          NActors::TlsActivationContext
              ? static_cast<TActivationContext*>(NActors::TlsActivationContext)
              : nullptr) {
    Channel.SetAtomic(grpc::CreateCustomChannel(
        Settings.CollectorUri.c_str(),
        grpc::InsecureChannelCredentials(),
        Settings.ChannelArgs));
    Stub.SetAtomic(otel_collector_logs_v1::LogsService::NewStub(Channel.GetAtomic()));
}

TBaseOtelLogSink::~TBaseOtelLogSink() = default;

bool TBaseOtelLogSink::IsAlive() const {
    return !Stopped.load() && Stub.GetAtomic() != nullptr;
}

void TBaseOtelLogSink::SendLogRequest(TRequestSPtr request) {
    if (!IsAlive()) {
        return;
    }

    request->Context.set_deadline(std::chrono::system_clock::now() + std::chrono::milliseconds(Settings.RpcTimeout.MilliSeconds()));

    auto stub = Stub.GetAtomic();
    if (stub != nullptr) {
        const auto self = shared_from_this();
        stub->async()->Export(
            &request->Context,
            &request->Request,
            &request->Response,
            [self, request](const grpc::Status& status) {
                const TInCallbackGuard inCallback(*self);
                if (!self->IsAlive()) {
                    return ;
                }
                self->ProcessLogResponse(request, status);
            });
    }
}

void TBaseOtelLogSink::RetryRequest(TRequestSPtr request, bool alarmExpired) {
    request->RetryAlarm.ResetAtomic();

    if (!IsAlive() || !alarmExpired) {
        return;
    }

    request->Context.~ClientContext();
    new (&request->Context) grpc::ClientContext();
    request->Response.Clear();
    SendLogRequest(request);
}

std::optional<TDuration> TBaseOtelLogSink::TryExtractRetryDelay(const grpc::Status& status) {
    google::rpc::Status rpcStatus;
    if (!grpc::ExtractErrorDetails(status, &rpcStatus).ok()) {
        return std::nullopt;
    }

    for (const auto& detail : rpcStatus.details()) {
        google::rpc::RetryInfo retryInfo;
        if (detail.UnpackTo(&retryInfo) && retryInfo.has_retry_delay()) {
            const auto& retryDelay = retryInfo.retry_delay();
            const i64 millis = retryDelay.seconds() * 1000 + retryDelay.nanos() / 1'000'000;
            return TDuration::MilliSeconds(std::min<i64>(std::max<i64>(1, millis), Settings.LastRetryBackoff.MilliSeconds()));
        }
    }

    return std::nullopt;
}

void TBaseOtelLogSink::ScheduleRetryRequest(TRequestSPtr request, std::optional<TDuration> retryBackoffOverride) {
    auto retryAlarm = request->RetryAlarm.GetAtomic();
    if (retryAlarm != nullptr) {
        {
            TGuard<TAdaptiveLock> lock(request->RetryAlarmLock);
            retryAlarm->Cancel();
        }
        request->RetryAlarm.ResetAtomic();
    }

    if (retryBackoffOverride) {
        request->LastRetryBackoff = *retryBackoffOverride;
    } else if (!request->LastRetryBackoff) {
        request->LastRetryBackoff = Settings.FirstRetryBackoff;
    } else {
        request->LastRetryBackoff = TDuration::MilliSeconds(
            std::min(request->LastRetryBackoff.value().MilliSeconds() * 2, Settings.LastRetryBackoff.MilliSeconds()));
    }

    const auto deadline = std::chrono::system_clock::now() + std::chrono::milliseconds(request->LastRetryBackoff.value().MilliSeconds());
    const auto self = shared_from_this();

    retryAlarm = std::make_shared<grpc::Alarm>();
    request->RetryAlarm.SetAtomic(retryAlarm);
    {
        TGuard<TAdaptiveLock> lock(request->RetryAlarmLock);
        retryAlarm->Set(deadline, [self, request](bool expired) {
            const TInCallbackGuard inCallback(*self);
            if (!expired || !self->IsAlive()) {
                return;
            }
            self->RetryRequest(request, expired);
        });
    }
}

void TBaseOtelLogSink::ScheduleFlush(bool immediate) {
    if (!immediate && !Settings.AutoFlushInterval.has_value()) {
        return;
    }

    const auto self = shared_from_this();

    // Try to schedule alarm
    bool expected = false;
    if (!FlushScheduled.compare_exchange_strong(expected, true)) {
        return;
    }

    // Create alarm
    auto flushAlarm = std::make_shared<grpc::Alarm>();
    FlushAlarm.SetAtomic(flushAlarm);
    const auto t = std::chrono::system_clock::now() +
        (immediate ? std::chrono::milliseconds(0) : std::chrono::milliseconds(Settings.AutoFlushInterval.value().MilliSeconds()));
    flushAlarm->Set(t, [self](bool expired) {
        const TInCallbackGuard inCallback(*self);
        if (!expired || !self->IsAlive()) {
            return;
        }
        self->FlushAlarm.ResetAtomic();
        self->FlushScheduled.store(false);

        if (!expired) {
            return;
        }
        self->Flush();
    });
}

void TBaseOtelLogSink::DumpStatistics() {
    const auto skipedRecords = SkipedRecords.exchange(0);
    if (skipedRecords != 0 && CreatedInTlsActivationContext != nullptr) {
        YDB_LOG_NOTICE_CTX_COMP(*CreatedInTlsActivationContext, 0, "Otel log sink has droped records",
            {"count", skipedRecords});
    }
}

void TBaseOtelLogSink::ScheduleDumpStatistics() {
    if (!IsAlive()) {
        return;
    }

    const auto self = shared_from_this();
    auto statisticsAlarm = std::make_shared<grpc::Alarm>();
    const auto deadline = std::chrono::system_clock::now()
        + std::chrono::milliseconds(Settings.DumpStatisticsInterval.MilliSeconds());
    {
        TGuard<TAdaptiveLock> lock(StatisticsAlarmLock);
        StatisticsAlarm.SetAtomic(statisticsAlarm);
        statisticsAlarm->Set(deadline, [self](bool expired) {
            const TInCallbackGuard inCallback(*self);
            if (!expired || !self->IsAlive()) {
                return;
            }

            {
                TGuard<TAdaptiveLock> callbackLock(self->StatisticsAlarmLock);
                self->StatisticsAlarm.ResetAtomic();
            }

            self->DumpStatistics();
            self->ScheduleDumpStatistics();
        });
    }
}

void TBaseOtelLogSink::RemoveActiveRequest(ui64 requestId) {
    bool shouldAutoFlush;
    {
        std::lock_guard<std::mutex> lock(ActiveRequestsMutex);
        ActiveRequests.erase(requestId);
        shouldAutoFlush = AutoFlushOnCompleteRequest;
        AutoFlushOnCompleteRequest = false;
    }

    if (shouldAutoFlush) {
        Flush();
    }
}

bool TBaseOtelLogSink::CheckRetryCount(TRequestSPtr request) {
    request->RequestNum++;
    if (request->RequestNum < Settings.MaxRetryCount) {
        return true;
    }
    SkipedRecords += GetLogRecordsCount(request->Request);
    RemoveActiveRequest(request->Id);
    return false;
}

void TBaseOtelLogSink::ProcessLogResponse(TRequestSPtr request, const grpc::Status& status) {
    if (status.ok()) {
        if (request->Response.has_partial_success() &&
            request->Response.partial_success().rejected_log_records() != 0) {
            SkipedRecords += static_cast<ui64>(request->Response.partial_success().rejected_log_records());
        }
        RemoveActiveRequest(request->Id);
    } else {
        switch (status.error_code()) {
            case grpc::StatusCode::CANCELLED:
            case grpc::StatusCode::DEADLINE_EXCEEDED:
            case grpc::StatusCode::ABORTED:
            case grpc::StatusCode::OUT_OF_RANGE:
            case grpc::StatusCode::UNAVAILABLE:
            case grpc::StatusCode::DATA_LOSS:
                if (CheckRetryCount(request)) {
                    ScheduleRetryRequest(request);
                }
                break;
            case grpc::StatusCode::RESOURCE_EXHAUSTED: {
                const auto retryDelay = TryExtractRetryDelay(status);
                if (!retryDelay) {
                    SkipedRecords += GetLogRecordsCount(request->Request);
                    RemoveActiveRequest(request->Id);
                    break;
                }
                if (CheckRetryCount(request)) {
                    ScheduleRetryRequest(request, retryDelay);
                }
                break;
            }
            default:
                SkipedRecords += GetLogRecordsCount(request->Request);
                RemoveActiveRequest(request->Id);
                break;
         }
    }
}

void TBaseOtelLogSink::Write(const TLogMessage& message) {
    if (!IsAlive()) {
        return;
    }
    bool shouldFlush = false;
    {
        TGuard<TAdaptiveLock> lock(MessagesLock);
        if (Messages.size() >= Settings.MaxQueuedMessages) {
            SkipedRecords++;
            return;
        }
        Messages.push_back(message);
        if (Settings.AutoFlushBatchSize.has_value()) {
            shouldFlush = (Messages.size() >= Settings.AutoFlushBatchSize.value());
        }
    }

    if (shouldFlush) {
        ScheduleFlush(true);
    } else if (Settings.AutoFlushInterval.has_value()) {
        ScheduleFlush(false);
    }

    auto statisticsDumpStarted = false;
    if (StatisticsDumpStarted.compare_exchange_strong(statisticsDumpStarted, true)) {
        ScheduleDumpStatistics();
    }
}

void TBaseOtelLogSink::Flush() {
    {
        std::lock_guard lock(ActiveRequestsMutex);
        if (ActiveRequests.size() >= Settings.MaxActiveRequests) {
            AutoFlushOnCompleteRequest = true;
            return;
        }
    }

    std::vector<TLogMessage> batch;
    {
        TGuard<TAdaptiveLock> lock(MessagesLock);
        batch = std::move(Messages);
    }

    if (batch.empty()) {
        return;
    }

    size_t offset = 0;
    while (offset < batch.size()) {
        // Calc next chunk size
        const size_t rest = batch.size() - offset;
        const size_t count = (Settings.MaxFlushBatchSize !=0) ? std::min(rest, static_cast<size_t>(Settings.MaxFlushBatchSize)) : rest;

        TRequestSPtr logRequest;
        {
            std::lock_guard<std::mutex> lock(ActiveRequestsMutex);
            if (ActiveRequests.size() >= Settings.MaxActiveRequests) {
                // Restore messages from batch to the beginning of the queue
                TGuard<TAdaptiveLock> messagesLock(MessagesLock);
                Messages.insert(
                    Messages.begin(),
                    std::make_move_iterator(batch.begin() + static_cast<std::ptrdiff_t>(offset)),
                    std::make_move_iterator(batch.end()));

                if (Messages.size() > Settings.MaxQueuedMessages) {
                    SkipedRecords += (Messages.size() - Settings.MaxQueuedMessages);
                    Messages.erase(begin(Messages) + Settings.MaxQueuedMessages, end(Messages));
                }

                AutoFlushOnCompleteRequest = true;
                break;
            } else {
                logRequest = std::make_shared<TRequest>();
                logRequest->Id = NextRequestId++;
                ActiveRequests[logRequest->Id] = logRequest;
            }
        }

        FillLogRequest(batch, logRequest->Request, offset, offset + count);
        SendLogRequest(logRequest);

        offset += count;
    }

    if (Settings.AutoFlushInterval.has_value()) {
        ScheduleFlush();
    }
}

void TBaseOtelLogSink::Stop() {
    if (!IsAlive()) {
        return ;
    }
    Stopped = true;

    std::vector<TRequestSPtr> active;
    {
        std::lock_guard<std::mutex> lock(ActiveRequestsMutex);
        active.reserve(ActiveRequests.size());
        for (auto& [id, req] : ActiveRequests) {
            active.push_back(req);
        }
        ActiveRequests.clear();
    }

    for (const TRequestSPtr& request : active) {
        auto retryAlarm = request->RetryAlarm.GetAtomic();
        if (retryAlarm != nullptr) {
            {
                TGuard<TAdaptiveLock> lock(request->RetryAlarmLock);
                retryAlarm->Cancel();
            }
            request->RetryAlarm.ResetAtomic();
        }
    }

    FlushAlarm.ResetAtomic();
    FlushScheduled.store(false);

    {
        TGuard<TAdaptiveLock> lock(StatisticsAlarmLock);
        auto statisticsAlarm = StatisticsAlarm.GetAtomic();
        if (statisticsAlarm != nullptr) {
            statisticsAlarm->Cancel();
        }
        StatisticsAlarm.ResetAtomic();
    }

    {
        std::unique_lock lock(InCallbacksMutex);
        InCallbacksDrained.wait(lock, [this] {
            return InCallbacks.load(std::memory_order_acquire) == 0;
        });
    }

    {
        TGuard<TAdaptiveLock> lock(MessagesLock);
        SkipedRecords += Messages.size();
        Messages.clear();
    }

    if (SkipedRecords.load(std::memory_order_acquire) > 0) {
        DumpStatistics();
    }

    Stub.ResetAtomic();
    Channel.ResetAtomic();
}

}  // namespace NActors::NStructuredLog
