#include "base_otel_log_sink.h"

#include <ydb/library/actors/core/actor.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/actors/core/log_settings.h>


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

const char* TBaseOtelLogSink::GetOtelSeverityText(NActors::NLog::EPrio priority) {
    switch (priority) {
        case NActors::NLog::EPrio::Emerg:
            return "EMERG";
        case NActors::NLog::EPrio::Alert:
            return "ALERT";
        case NActors::NLog::EPrio::Crit:
            return "CRIT";
        case NActors::NLog::EPrio::Error:
            return "ERROR";
        case NActors::NLog::EPrio::Warn:
            return "WARN";
        case NActors::NLog::EPrio::Notice:
            return "NOTICE";
        case NActors::NLog::EPrio::Info:
            return "INFO";
        case NActors::NLog::EPrio::Debug:
            return "DEBUG";
        case NActors::NLog::EPrio::Trace:
            return "TRACE";
    }
    return "UNSPECIFIED";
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
    record.set_severity_text(GetOtelSeverityText(message.Priority));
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
    scope_logs->mutable_scope()->set_name(Settings.ScopeName);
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

std::vector<otel_collector_logs_v1::ExportLogsServiceRequest> TBaseOtelLogSink::SplitExportLogsServiceRequest(
    const otel_collector_logs_v1::ExportLogsServiceRequest& request) {
    std::vector<otel_collector_logs_v1::ExportLogsServiceRequest> result;
    for (const auto& resourceLogs : request.resource_logs()) {
        for (const auto& scopeLogs : resourceLogs.scope_logs()) {
            for (const auto& logRecord : scopeLogs.log_records()) {
                otel_collector_logs_v1::ExportLogsServiceRequest splitRequest;
                auto* newResourceLogs = splitRequest.add_resource_logs();
                if (resourceLogs.has_resource()) {
                    *newResourceLogs->mutable_resource() = resourceLogs.resource();
                }
                if (!resourceLogs.schema_url().empty()) {
                    newResourceLogs->set_schema_url(resourceLogs.schema_url());
                }
                auto* newScopeLogs = newResourceLogs->add_scope_logs();
                if (scopeLogs.has_scope()) {
                    *newScopeLogs->mutable_scope() = scopeLogs.scope();
                }
                if (!scopeLogs.schema_url().empty()) {
                    newScopeLogs->set_schema_url(scopeLogs.schema_url());
                }
                *newScopeLogs->add_log_records() = logRecord;
                result.push_back(std::move(splitRequest));
            }
        }
    }
    return result;
}

TBaseOtelLogSink::TOtelSettings::TOtelSettings() {
    ChannelArgs.SetInt(GRPC_ARG_KEEPALIVE_TIME_MS, 60'000);
    ChannelArgs.SetInt(GRPC_ARG_KEEPALIVE_TIMEOUT_MS, 5'000);
    ChannelArgs.SetInt(GRPC_ARG_INITIAL_RECONNECT_BACKOFF_MS, 100);
    ChannelArgs.SetInt(GRPC_ARG_MAX_RECONNECT_BACKOFF_MS, 100);
}

TBaseOtelLogSink::TBaseOtelLogSink(TOtelSettings settings)
    : Settings(std::move(settings))
    , LogSettings(TlsActivationContext ? TlsActivationContext->LoggerSettings() : nullptr) {
    Channel = grpc::CreateCustomChannel(
        Settings.CollectorUri.c_str(),
        grpc::InsecureChannelCredentials(),
        Settings.ChannelArgs);
    Stub = otel_collector_logs_v1::LogsService::NewStub(Channel);
}

TBaseOtelLogSink::~TBaseOtelLogSink() = default;

bool TBaseOtelLogSink::IsAlive() const {
    return !Stopped.load() && Stub != nullptr;
}

void TBaseOtelLogSink::SendLogRequest(TRequestSPtr request) {
    if (!Stub) {
        return;
    }

    if (request->Requests.empty()) {
        return;
    }

    request->State = TRequest::TState::Sent;
    request->Context.set_deadline(std::chrono::system_clock::now() + std::chrono::milliseconds(Settings.RpcTimeout.MilliSeconds()));

    auto stub = Stub;
    if (stub != nullptr) {
        const auto self = shared_from_this();
        auto& exportRequest = request->Requests.front();
        stub->async()->Export(
            &request->Context,
            &exportRequest,
            &request->Response,
            [self, request](const grpc::Status& status) {
                self->ProcessLogResponse(request, status);
            });
    }
}

void TBaseOtelLogSink::RetryRequest(TRequestSPtr request, bool alarmExpired) {
    request->RetryAlarm.reset();

    if (!alarmExpired) {
        return;
    }

    request->Context.~ClientContext();
    new (&request->Context) grpc::ClientContext();
    request->Response.Clear();
    SendLogRequest(request);
}

void TBaseOtelLogSink::ScheduleRetryRequest(TRequestSPtr request, TRetryReason reason) {
    (void)reason;

    request->State = TRequest::TState::Pending;

    auto retryAlarm = request->RetryAlarm;
    if (retryAlarm != nullptr) {
        retryAlarm->Cancel();
        request->RetryAlarm.reset();
    }

    if (!request->LastRetryBackoff) {
        request->LastRetryBackoff = Settings.FirstRetryBackoff;
    } else {
        request->LastRetryBackoff = TDuration::MilliSeconds(
            std::min(request->LastRetryBackoff.value().MilliSeconds() * 2, Settings.LastRetryBackoff.MilliSeconds()));
    }

    const auto deadline = std::chrono::system_clock::now() + std::chrono::milliseconds(request->LastRetryBackoff.value().MilliSeconds());
    const auto self = shared_from_this();

    retryAlarm = std::make_shared<grpc::Alarm>();
    retryAlarm->Set(deadline, [self, request](bool expired) {
        self->RetryRequest(request, expired);
    });
    request->RetryAlarm = retryAlarm;
}

void TBaseOtelLogSink::ScheduleFlush() {
    if (!Settings.AutoFlushInterval.has_value()) {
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
    FlushAlarm = flushAlarm;
    const auto t = std::chrono::system_clock::now() + std::chrono::milliseconds(Settings.AutoFlushInterval.value().MilliSeconds());
    flushAlarm->Set(t, [self](bool expired) {
        self->FlushAlarm.reset();
        self->FlushScheduled.store(false);

        if (!expired) {
            return;
        }
        self->Flush();
    });
}

void TBaseOtelLogSink::RemoveActiveRequest(ui64 requestId) {
    bool shouldAutoFlush;
    {
        std::lock_guard<std::mutex> lock(ActiveRequestsMutex);
        ActiveRequests.erase(requestId);
        shouldAutoFlush = AutoFlushOnCompleteRequest;
    }

    if (shouldAutoFlush) {
        AutoFlushOnCompleteRequest = false;
        Flush();
    }
}

void TBaseOtelLogSink::AdvanceToNextExportRequest(TRequestSPtr request) {
    if (!request->Requests.empty()) {
        request->Requests.erase(request->Requests.begin());
    }
    request->Response.Clear();
    request->RequestNum = 0;
    request->LastRetryBackoff.reset();

    auto retryAlarm = request->RetryAlarm;
    if (retryAlarm != nullptr) {
        retryAlarm->Cancel();
        request->RetryAlarm.reset();
    }

    request->Context.~ClientContext();
    new (&request->Context) grpc::ClientContext();

    if (!request->Requests.empty()) {
        SendLogRequest(request);
    } else {
        RemoveActiveRequest(request->Id);
    }
}

bool TBaseOtelLogSink::CheckRetryCount(TRequestSPtr request, bool advanceToNextOnLimit) {
    request->RequestNum++;
    if (request->RequestNum < Settings.MaxRetryCount) {
        return false;
    }
    if (advanceToNextOnLimit) {
        SkipedRecords += GetLogRecordsCount(request->Requests.front());
        AdvanceToNextExportRequest(request);
    } else {
        for(auto& request : request->Requests) {
            SkipedRecords += GetLogRecordsCount(request);
        }
        RemoveActiveRequest(request->Id);
    }
    return true;
}

void TBaseOtelLogSink::ProcessLogResponse(TRequestSPtr request, const grpc::Status& status) {
    ScheduleReportDropedRecords();
    if (status.ok()) {
        if (request->Response.has_partial_success() &&
            request->Response.partial_success().rejected_log_records() != 0) {
                auto count = GetLogRecordsCount(request->Requests.front());
                if (count == 1) {
                    SkipedRecords++;
                } else {
                    const auto splitRequests = SplitExportLogsServiceRequest(request->Requests.front());
                    request->Requests.insert(
                        request->Requests.end(),
                        std::make_move_iterator(splitRequests.begin()),
                        std::make_move_iterator(splitRequests.end()));
                }
        }
        AdvanceToNextExportRequest(request);
    } else {
        if (CheckRetryCount(request, false)) {
            return ;
        }

        if (status.error_code() == grpc::StatusCode::DEADLINE_EXCEEDED) {
            ScheduleRetryRequest(request, TRetryReason::DeadlineExceeded);
        } else if (status.error_code() == grpc::StatusCode::CANCELLED) {
            RemoveActiveRequest(request->Id);
        } else if (status.error_code() == grpc::StatusCode::UNAVAILABLE) {
            ScheduleRetryRequest(request, TRetryReason::Unavailable);
        } else if (status.error_code() == grpc::StatusCode::INVALID_ARGUMENT) {
            if (!request->Requests.empty()) {
                const auto count = GetLogRecordsCount(request->Requests.front());
                if (count == 1) {
                    SkipedRecords++;
                } else {
                    const auto splitRequests = SplitExportLogsServiceRequest(request->Requests.front());
                    request->Requests.insert(
                        request->Requests.end(),
                        std::make_move_iterator(splitRequests.begin()),
                        std::make_move_iterator(splitRequests.end()));
                }
            }
            AdvanceToNextExportRequest(request);
        } else {
            ScheduleRetryRequest(request, TRetryReason::Error);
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
        Flush();
    } else if (Settings.AutoFlushInterval.has_value()) {
        ScheduleFlush();
    }

    bool expected {true};
    if (ReportDropedRecords.compare_exchange_strong(expected, false)) {
        auto skipedRecords = SkipedRecords.exchange(0);
        if (skipedRecords != 0) {
            YDB_LOG_NOTICE_COMP(0, "Otel log sink has droped records",
                {"count", skipedRecords});
        }
        return;
    }
}

void TBaseOtelLogSink::Flush() {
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

        logRequest->Requests.emplace_back();
        FillLogRequest(batch, logRequest->Requests.back(), offset, offset + count);
        SendLogRequest(logRequest);

        offset += count;
    }

    if (Settings.AutoFlushInterval.has_value()) {
        ScheduleFlush();
    }

    ScheduleReportDropedRecords();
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
        auto retryAlarm = request->RetryAlarm;
        if (retryAlarm != nullptr) {
            retryAlarm->Cancel();
            request->RetryAlarm.reset();
        }
    }

    FlushAlarm.reset();
    FlushScheduled.store(false);

    Stub.reset();
    Channel.reset();
}

void TBaseOtelLogSink::ScheduleReportDropedRecords() {
    TGuard<TAdaptiveLock> lock(MessagesLock);

    if (SkipedRecords.load() == 0) {
        return ;
    }

    const auto now = TInstant::Now();
    if (!LastDropedReportTime || (now - LastDropedReportTime) > Settings.ReportDropedTimeout) {
        ReportDropedRecords.store(true);
        LastDropedReportTime = now;
    }
}

}  // namespace NActors::NStructuredLog
