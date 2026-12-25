#include "base_otel_log_sink.h"

#include <ydb/library/actors/core/log.h>
#include <ydb/library/actors/core/log_settings.h>

#include <google/protobuf/util/time_util.h>
#include <google/rpc/error_details.pb.h>
#include <google/rpc/status.pb.h>

#include <grpcpp/support/error_details.h>

#include <algorithm>
#include <chrono>

#define YDB_LOG_THIS_FILE_COMPONENT OTEL_LOG_SINK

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
    : Settings(std::move(settings)) {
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
                std::shared_lock lock(self->StopLock);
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
            constexpr int nanosPerMillisecond = 1'000'000;
            constexpr auto maxSeconds = google::protobuf::util::TimeUtil::kDurationMaxSeconds;
            const bool roundingOverflows = retryDelay.seconds() == maxSeconds
                && retryDelay.nanos() > 1'000'000'000 - nanosPerMillisecond;
            if (roundingOverflows
                || !google::protobuf::util::TimeUtil::IsDurationValid(retryDelay)
                || retryDelay.seconds() < 0
                || retryDelay.nanos() < 0
                || (retryDelay.seconds() == 0 && retryDelay.nanos() == 0))
            {
                continue;
            }
            const i64 millis = retryDelay.seconds() * 1000
                + (retryDelay.nanos() + nanosPerMillisecond - 1) / nanosPerMillisecond;
            return TDuration::MilliSeconds(millis);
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

    if (retryBackoffOverride && retryBackoffOverride->MilliSeconds() > 0) {
        const i64 serverMs = static_cast<i64>(retryBackoffOverride->MilliSeconds());
        const i64 capMs = static_cast<i64>(Settings.LastRetryBackoff.MilliSeconds());
        i64 delayMs = serverMs;
        if (request->LastRetryBackoff) {
            const i64 doubledMs = static_cast<i64>(request->LastRetryBackoff.value().MilliSeconds()) * 2;
            delayMs = std::max(serverMs, std::min(doubledMs, capMs));
        }
        request->LastRetryBackoff = TDuration::MilliSeconds(delayMs);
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
            std::shared_lock lock(self->StopLock);
            const TInCallbackGuard inCallback(*self);
            if (!expired || !self->IsAlive()) {
                return;
            }
            self->RetryRequest(request, expired);
        });
    }
}

void TBaseOtelLogSink::ScheduleFlush(bool immediate, bool acquireStopLock) {
    if (!immediate && !Settings.AutoFlushInterval.has_value()) {
        return;
    }

    const auto self = shared_from_this();

    const auto scheduledState = immediate
        ? TFlushScheduleState::ScheduledImmediate
        : TFlushScheduleState::ScheduledDelayed;

    const auto createFlushAlarm = [&]() {
        std::lock_guard lock(FlushAlarmLock);

        if (!IsAlive()) {
            if (FlushAlarm != nullptr) {
                FlushAlarm->Cancel();
                FlushAlarm.reset();
            }
            FlushScheduleState = TFlushScheduleState::NotScheduled;
            return;
        }

        if (immediate) {
            if (FlushScheduleState == TFlushScheduleState::ScheduledImmediate) {
                return;
            }
            const bool upgradeDelayedToImmediate =
                FlushScheduleState == TFlushScheduleState::ScheduledDelayed;
            FlushScheduleState = scheduledState;

            if (upgradeDelayedToImmediate && FlushAlarm != nullptr) {
                FlushAlarm->Cancel();
                FlushAlarm.reset();
            }
        } else {
            if (FlushScheduleState != TFlushScheduleState::NotScheduled) {
                return;
            }
            FlushScheduleState = scheduledState;
        }

        const auto t = std::chrono::system_clock::now() +
            (immediate ? std::chrono::milliseconds(0)
                       : std::chrono::milliseconds(Settings.AutoFlushInterval.value().MilliSeconds()));
        FlushAlarm = std::make_shared<grpc::Alarm>();
        FlushAlarm->Set(t, [self, scheduledState](bool expired) {
            std::shared_lock lock(self->StopLock);
            const TInCallbackGuard inCallback(*self);
            if (!expired) {
                return;
            }

            {
                std::lock_guard alarmLock(self->FlushAlarmLock);
                if (!self->IsAlive()) {
                    self->FlushScheduleState = TFlushScheduleState::NotScheduled;
                    return;
                }
                if (self->FlushScheduleState != scheduledState) {
                    return;
                }
                self->FlushScheduleState = TFlushScheduleState::NotScheduled;
                self->FlushAlarm.reset();
            }
            self->Flush(false);
        });
    };

    if (acquireStopLock) {
        std::shared_lock lock(self->StopLock);
        createFlushAlarm();
    } else {
        createFlushAlarm();
    }
}

void TBaseOtelLogSink::DumpStatistics() {
    const auto skipedRecords = SkipedRecords.exchange(0);
    if (skipedRecords != 0) {
        YDB_LOG_NOTICE("Otel log sink has droped records",
            {"count", skipedRecords});
    }
}

void TBaseOtelLogSink::RemoveActiveRequest(ui64 requestId) {
    bool shouldAutoFlush;
    ui64 recordsInRequest = 0;
    {
        std::lock_guard<std::mutex> lock(ActiveRequestsMutex);
        if (const auto it = ActiveRequests.find(requestId); it != ActiveRequests.end()) {
            recordsInRequest = GetLogRecordsCount(it->second->Request);
            ActiveRequests.erase(it);
        }
        shouldAutoFlush = AutoFlushOnCompleteRequest;
        AutoFlushOnCompleteRequest = false;
    }

    if (recordsInRequest != 0) {
        RecordsInFly.fetch_sub(recordsInRequest, std::memory_order_acq_rel);
    }

    if (shouldAutoFlush) {
        Flush(false);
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
    if (message.Component == NKikimrServices::EServiceKikimr::OTEL_LOG_SINK) {
        return;
    }
    if (!IsAlive()) {
        return;
    }
    if (LogSettings == nullptr) {
        LogSettings = TlsActivationContext ? TlsActivationContext->LoggerSettings() : nullptr;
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
        ScheduleFlush(true, true);
    } else if (Settings.AutoFlushInterval.has_value()) {
        bool autoFlushByTimeStarted = false;
        if (AutoFlushByTimeStarted.compare_exchange_strong(
                autoFlushByTimeStarted,
                true,
                std::memory_order_acq_rel)) {
            ScheduleFlush(false, true);
        }
    }

    bool dumpScheduled = false;
    if (DumpScheduled.compare_exchange_strong(dumpScheduled, true)) {
        TActivationContext::Register(
            new TDumpStatisticActor(shared_from_this(), Settings.DumpStatisticsInterval));
    }
}

void TBaseOtelLogSink::Flush(bool acquireStopLock) {
    if (!IsAlive()) {
        AutoFlushByTimeStarted.store(false, std::memory_order_release);
        return;
    }

    {
        std::lock_guard lock(ActiveRequestsMutex);
        if (ActiveRequests.size() >= Settings.MaxActiveRequests) {
            AutoFlushOnCompleteRequest = true;
            AutoFlushByTimeStarted.store(false, std::memory_order_release);
            return;
        }
    }

    std::vector<TLogMessage> batch;
    {
        TGuard<TAdaptiveLock> lock(MessagesLock);
        batch = std::move(Messages);

        if (batch.empty()) {
            AutoFlushByTimeStarted.store(false, std::memory_order_release);
            return;
        }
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
        RecordsInFly.fetch_add(GetLogRecordsCount(logRequest->Request), std::memory_order_acq_rel);
        SendLogRequest(logRequest);

        offset += count;
    }

    if (Settings.AutoFlushInterval.has_value()) {
        ScheduleFlush(false, acquireStopLock);
    }
}

void TBaseOtelLogSink::Stop() {
    {
        std::unique_lock lock(StopLock);
        if (Stopped.load()) {
            return;
        }
        Stopped = true;

        std::vector<TRequestSPtr> active;
        {
            std::lock_guard<std::mutex> activeLock(ActiveRequestsMutex);
            active.reserve(ActiveRequests.size());
            for (auto& [id, req] : ActiveRequests) {
                active.push_back(req);
            }
            ActiveRequests.clear();
        }

        ui64 droppedAwaitingRetry = 0;
        for (const TRequestSPtr& request : active) {
            auto retryAlarm = request->RetryAlarm.GetAtomic();
            if (retryAlarm != nullptr) {
                droppedAwaitingRetry += GetLogRecordsCount(request->Request);
                {
                    TGuard<TAdaptiveLock> retryLock(request->RetryAlarmLock);
                    retryAlarm->Cancel();
                }
                request->RetryAlarm.ResetAtomic();
            }
        }

        if (droppedAwaitingRetry != 0) {
            SkipedRecords.fetch_add(droppedAwaitingRetry, std::memory_order_relaxed);
            RecordsInFly.fetch_sub(droppedAwaitingRetry, std::memory_order_acq_rel);
        }

        {
            std::lock_guard lock(FlushAlarmLock);
            if (FlushAlarm != nullptr) {
                FlushAlarm->Cancel();
                FlushAlarm.reset();
            }
            FlushScheduleState = TFlushScheduleState::NotScheduled;
        }
        AutoFlushByTimeStarted.store(false, std::memory_order_release);
    }

    {
        std::unique_lock lock(InCallbacksMutex);
        InCallbacksDrained.wait(lock, [this] {
            return InCallbacks.load(std::memory_order_acquire) == 0;
        });
    }

    {
        TGuard<TAdaptiveLock> messagesLock(MessagesLock);
        SkipedRecords += Messages.size();
        Messages.clear();
    }

    if (SkipedRecords.load(std::memory_order_acquire) > 0) {
        DumpStatistics();
    }

    if (RecordsInFly.load() != 0) {
        YDB_LOG_NOTICE("Otel log sink stopped, but it had records in flight",
            {"count", RecordsInFly.load()});
    }

    Stub.ResetAtomic();
    Channel.ResetAtomic();
}

TDumpStatisticActor::TDumpStatisticActor(std::shared_ptr<TBaseOtelLogSink> sink, TDuration interval):
    Sink(sink),
    Interval(interval)
{
}

void TDumpStatisticActor::Bootstrap() {
    Become(&TThis::StateWork);
    ScheduleNextFlush();
}

void TDumpStatisticActor::ScheduleNextFlush() {
    if (Interval > TDuration::Zero()) {
        Schedule(Interval, new NActors::TEvents::TEvWakeup());
    }
}

void TDumpStatisticActor::HandleWakeup(NActors::TEvents::TEvWakeup::TPtr&, const NActors::TActorContext&) {
    Sink->DumpStatistics();

    if (Sink->IsAlive()) {
        ScheduleNextFlush();
    } else {
        PassAway();
    }
}

}  // namespace NActors::NStructuredLog