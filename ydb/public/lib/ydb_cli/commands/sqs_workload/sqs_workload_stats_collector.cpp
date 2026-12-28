#include "sqs_workload_stats_collector.h"

#include <ydb/public/lib/ydb_cli/commands/workload_stats_loop.h>

#include <fmt/format.h>

using namespace NYdb::NConsoleClient;

TSqsWorkloadStatsCollector::TSqsWorkloadStatsCollector(
    size_t writerCount, size_t readerCount, bool quiet, bool printTimestamp,
    ui32 windowDurationSec, ui32 totalDurationSec, ui32 warmupSec,
    double percentile, std::shared_ptr<std::atomic_bool> errorFlag, IOutputStream& output)
    : WriterCount(writerCount),
    ReaderCount(readerCount),
    Quiet(quiet),
    PrintTimestamp(printTimestamp),
    WindowSec(windowDurationSec),
    TotalSec(totalDurationSec),
    WarmupSec(warmupSec),
    Percentile(percentile),
    ErrorFlag(errorFlag),
    Output(output),
    WindowStats(MakeHolder<TSqsWorkloadStats>())
{
    ValidateWorkloadWindow(windowDurationSec);
    SendRequestDoneEventQueue = MakeHolder<
        TAutoLockFreeQueue<TSqsWorkloadStats::SendRequestDoneEvent>>();
    ReceiveRequestDoneEventQueue = MakeHolder<
        TAutoLockFreeQueue<TSqsWorkloadStats::ReceiveRequestDoneEvent>>();
    DeleteRequestDoneEventQueue = MakeHolder<
        TAutoLockFreeQueue<TSqsWorkloadStats::DeleteRequestDoneEvent>>();
    GotMessageEventQueue =
        MakeHolder<TAutoLockFreeQueue<TSqsWorkloadStats::GotMessageEvent>>();
    SendRequestErrorEventQueue = MakeHolder<
        TAutoLockFreeQueue<TSqsWorkloadStats::SendRequestErrorEvent>>();
    ReceiveRequestErrorEventQueue = MakeHolder<
        TAutoLockFreeQueue<TSqsWorkloadStats::ReceiveRequestErrorEvent>>();
    DeleteRequestErrorEventQueue = MakeHolder<
        TAutoLockFreeQueue<TSqsWorkloadStats::DeleteRequestErrorEvent>>();
    SentMessagesEventQueue =
        MakeHolder<TAutoLockFreeQueue<TSqsWorkloadStats::SentMessagesEvent>>();
    DeletedMessagesEventQueue = MakeHolder<
        TAutoLockFreeQueue<TSqsWorkloadStats::DeletedMessagesEvent>>();
    FinishProcessMessagesEventQueue = MakeHolder<
        TAutoLockFreeQueue<TSqsWorkloadStats::FinishProcessMessagesEvent>>();
    PushAsyncRequestTaskToQueueEventQueue = MakeHolder<TAutoLockFreeQueue<
        TSqsWorkloadStats::PushAsyncRequestTaskToQueueEvent>>();
    ErrorWhileProcessingMessagesEventQueue = MakeHolder<TAutoLockFreeQueue<
        TSqsWorkloadStats::ErrorWhileProcessingMessagesEvent>>();
}

void TSqsWorkloadStatsCollector::PrintHeader(bool total) const {
    if (Quiet && !total) {
        return;
    }

    TStringBuilder header;

    if (WriterCount > 0 && ReaderCount == 0) {
        header << fmt::format("{:<6} {:>10} {:>10} {:>8} {:>10} {:>10} {:>12}",
                              "Window", "Wr speed", "Wr bytes", "Send ms",
                              "Send err", "Send ok", "Async tasks");
        if (PrintTimestamp) {
            header << " " << "Timestamp";
        }
        header << "\n";

        header << fmt::format("{:<6} {:>10} {:>10} {:>8} {:>10} {:>10} {:>12}",
                              "#", "msg/s", "MB/s",
                              "p" + std::to_string((int)(Percentile)), "count",
                              "count", "count");
        header << "\n";
    } else if (WriterCount == 0 && ReaderCount > 0) {
        header << fmt::format(
            "{:<6} {:>10} {:>10} {:>10} {:>8} {:>8} {:>10} "
            "{:>10} {:>10} {:>10} {:>10} {:>10} {:>10} {:>12}", "Window", "Rd speed",
            "Rd bytes", "E2E ms", "Recv ms", "Del ms", "Recv err", "Recv ok",
            "Del err", "Del ok", "Del speed", "InFlight", "Proc err", "Async tasks");
        if (PrintTimestamp) {
            header << " " << "Timestamp";
        }
        header << "\n";

        header << fmt::format(
            "{:<6} {:>10} {:>10} {:>10} {:>8} {:>8} {:>10} "
            "{:>10} {:>10} {:>10} {:>10} {:>10} {:>10} {:>12}", "#", "msg/s", "MB/s",
            "p" + std::to_string((int)(Percentile)),
            "p" + std::to_string((int)(Percentile)),
            "p" + std::to_string((int)(Percentile)), "count", "count", "count",
            "count", "msg/s", "count", "count", "count");
        header << "\n";
    } else {
        header << "Window\t";
        if (WriterCount > 0) {
            header << "Wr speed\tWr bytes\tSend ms\tSend err\tSend ok\tAsync "
                      "tasks\t";
        }
        if (ReaderCount > 0) {
            header << "Rd speed\tRd bytes\tE2E ms\t";
            header
                << "Recv ms\tDel ms\tRecv err\tRecv ok\tDel err\tDel ok\tDel "
                   "speed\tInFlight\tProc err\tAsync tasks\t";
        }
        if (PrintTimestamp) {
            header << "Timestamp";
        }

        header << "\n";

        header << "#\t";
        if (WriterCount > 0) {
            header << "msg/s\tMB/s\tp" << (int)(Percentile)
                   << "\tcount\tcount\tcount\t";
        }
        if (ReaderCount > 0) {
            header << "msg/s\tMB/s\tp" << (int)(Percentile) << "\t";
            header << "p" << (int)(Percentile) << "\tp" << (int)(Percentile)
                   << "\tcount\tcount\tcount\tcount\tmsg/s\tcount\tcount\tcount\t";
        }
        header << "\n";
    }

    Output << header << Flush;
}

void TSqsWorkloadStatsCollector::PrintWindowStatsLoop(
    TInstant startTime, TInstant stopTime, TFunctionRef<bool(TInstant)> waitForCompletion, TFunctionRef<TInstant()> now) {
    PrintHeader();
    WarmupTime = startTime + TDuration::Seconds(WarmupSec);
    const auto windowDuration = TDuration::Seconds(WindowSec);
    const auto lastWindow = RunWorkloadStatsLoop(startTime, stopTime, windowDuration,
        [this](TWorkloadStatsWindow window) { PrintWindowStats(window.Index, window.Seconds); },
        waitForCompletion, ErrorFlag.get(), now);

    // Requests issued before the deadline can still enqueue events after it.
    waitForCompletion(TInstant::Max());
    CollectEvents();
    if (!*ErrorFlag && now() >= stopTime) {
        PrintStats(lastWindow.Index, lastWindow.Seconds);
    }
}

void TSqsWorkloadStatsCollector::PrintWindowStats(ui32 windowIt, double seconds) {
    CollectEvents();
    PrintStats(windowIt, seconds);

    auto messagesInFlight = WindowStats->MessagesInFlight;
    auto asyncRequestTasks = WindowStats->AsyncRequestTasks;
    WindowStats = MakeHolder<TSqsWorkloadStats>();
    WindowStats->MessagesInFlight = messagesInFlight;
    WindowStats->MessagesInFlightHist.RecordValue(messagesInFlight);
    WindowStats->AsyncRequestTasks = asyncRequestTasks;
}

void TSqsWorkloadStatsCollector::PrintTotalStats() const {
    PrintHeader(true);
    PrintStats({}, TotalSec - WarmupSec);
}

void TSqsWorkloadStatsCollector::PrintStats(TMaybe<ui32> windowIt, double seconds) const {
    if (seconds <= 0 || (Quiet && windowIt.Defined())) {
        return;
    }

    const auto& stats = windowIt.Empty() ? TotalStats : *WindowStats;
    TString totalIt =
        windowIt.Empty() ? "Total" : std::to_string(windowIt.GetRef());

    if (WriterCount > 0 && ReaderCount == 0) {
        const auto writeSpeed = WorkloadRate(stats.WriteMessages, seconds);
        const long double writeMbPerSec =
            (long double)stats.WriteBytes / seconds / 1024.0 / 1024.0;
        const auto sendMs =
            (i64)stats.SendRequestTimeHist.GetValueAtPercentile(Percentile);
        const auto mbStr = fmt::format("{:.3f}", writeMbPerSec);

        Output << fmt::format("{:<6} {:>10} {:>10} {:>8} {:>10} {:>10} {:>12}",
                              totalIt, writeSpeed, mbStr, sendMs,
                              stats.SendRequestErrors, stats.SendRequestsSuccess,
                              stats.AsyncRequestTasks);
        if (PrintTimestamp) {
            Output << " " << Now().ToStringUpToSeconds();
        }
        Output << Endl;
        return;
    }

    if (WriterCount == 0 && ReaderCount > 0) {
        const auto readSpeed = WorkloadRate(stats.ReadMessages, seconds);
        const long double readMbPerSec =
            (long double)stats.ReadBytes / seconds / 1024.0 / 1024.0;
        const auto e2eMs =
            (i64)stats.EndToEndLatencyHist.GetValueAtPercentile(Percentile);
        const auto recvMs =
            (i64)stats.ReceiveRequestTimeHist.GetValueAtPercentile(Percentile);
        const auto delMs =
            (i64)stats.DeleteRequestTimeHist.GetValueAtPercentile(Percentile);
        const auto inFlight =
            (i64)stats.MessagesInFlightHist.GetValueAtPercentile(Percentile);
        const auto delSpeed = WorkloadRate(stats.DeleteMessages, seconds);
        const auto mbStr = fmt::format("{:.3f}", readMbPerSec);

        Output << fmt::format(
            "{:<6} {:>10} {:>10} {:>10} {:>8} {:>8} {:>10} {:>10} {:>10} "
            "{:>10} "
            "{:>10} {:>10} {:>10} {:>12}", totalIt, readSpeed, mbStr, e2eMs, recvMs,
            delMs, stats.ReceiveRequestErrors, stats.ReceiveRequestsSuccess,
            stats.DeleteRequestErrors, stats.DeleteRequestsSuccess, delSpeed,
            inFlight, stats.ErrorsWhileProcessingMessages, stats.AsyncRequestTasks);
        if (PrintTimestamp) {
            Output << " " << Now().ToStringUpToSeconds();
        }
        Output << Endl;
        return;
    }
}

void TSqsWorkloadStatsCollector::CollectEvents()
{
    CollectEvents<TSqsWorkloadStats::SendRequestDoneEvent>();
    CollectEvents<TSqsWorkloadStats::ReceiveRequestDoneEvent>();
    CollectEvents<TSqsWorkloadStats::GotMessageEvent>();
    CollectEvents<TSqsWorkloadStats::DeleteRequestDoneEvent>();
    CollectEvents<TSqsWorkloadStats::SendRequestErrorEvent>();
    CollectEvents<TSqsWorkloadStats::ReceiveRequestErrorEvent>();
    CollectEvents<TSqsWorkloadStats::DeleteRequestErrorEvent>();
    CollectEvents<TSqsWorkloadStats::SentMessagesEvent>();
    CollectEvents<TSqsWorkloadStats::DeletedMessagesEvent>();
    CollectEvents<TSqsWorkloadStats::FinishProcessMessagesEvent>();
    CollectEvents<TSqsWorkloadStats::PushAsyncRequestTaskToQueueEvent>();
    CollectEvents<TSqsWorkloadStats::ErrorWhileProcessingMessagesEvent>();
}

template <class T>
void TSqsWorkloadStatsCollector::CollectEvents()
{
    THolder<T> event;
    if constexpr (std::is_same_v<T, TSqsWorkloadStats::SendRequestDoneEvent>) {
        while (SendRequestDoneEventQueue->Dequeue(&event)) {
            WindowStats->AddEvent(*event);
            TotalStats.AddEvent(*event);
        }
    } else if constexpr (std::is_same_v<
                             T, TSqsWorkloadStats::ReceiveRequestDoneEvent>) {
        while (ReceiveRequestDoneEventQueue->Dequeue(&event)) {
            WindowStats->AddEvent(*event);
            TotalStats.AddEvent(*event);
        }
    } else if constexpr (std::is_same_v<T,
                                        TSqsWorkloadStats::GotMessageEvent>) {
        while (GotMessageEventQueue->Dequeue(&event)) {
            WindowStats->AddEvent(*event);
            TotalStats.AddEvent(*event);
        }
    } else if constexpr (std::is_same_v<
                             T, TSqsWorkloadStats::DeleteRequestDoneEvent>) {
        while (DeleteRequestDoneEventQueue->Dequeue(&event)) {
            WindowStats->AddEvent(*event);
            TotalStats.AddEvent(*event);
        }
    } else if constexpr (std::is_same_v<
                             T, TSqsWorkloadStats::SendRequestErrorEvent>) {
        while (SendRequestErrorEventQueue->Dequeue(&event)) {
            WindowStats->AddEvent(*event);
            TotalStats.AddEvent(*event);
        }
    } else if constexpr (std::is_same_v<
                             T, TSqsWorkloadStats::ReceiveRequestErrorEvent>) {
        while (ReceiveRequestErrorEventQueue->Dequeue(&event)) {
            WindowStats->AddEvent(*event);
            TotalStats.AddEvent(*event);
        }
    } else if constexpr (std::is_same_v<
                             T, TSqsWorkloadStats::DeleteRequestErrorEvent>) {
        while (DeleteRequestErrorEventQueue->Dequeue(&event)) {
            WindowStats->AddEvent(*event);
            TotalStats.AddEvent(*event);
        }
    } else if constexpr (std::is_same_v<T,
                                        TSqsWorkloadStats::SentMessagesEvent>) {
        while (SentMessagesEventQueue->Dequeue(&event)) {
            WindowStats->AddEvent(*event);
            TotalStats.AddEvent(*event);
        }
    } else if constexpr (std::is_same_v<
                             T, TSqsWorkloadStats::DeletedMessagesEvent>) {
        while (DeletedMessagesEventQueue->Dequeue(&event)) {
            WindowStats->AddEvent(*event);
            TotalStats.AddEvent(*event);
        }
    } else if constexpr (std::is_same_v<
                             T,
                             TSqsWorkloadStats::FinishProcessMessagesEvent>) {
        while (FinishProcessMessagesEventQueue->Dequeue(&event)) {
            WindowStats->AddEvent(*event);
            TotalStats.AddEvent(*event);
        }
    } else if constexpr (
        std::is_same_v<T, TSqsWorkloadStats::PushAsyncRequestTaskToQueueEvent>) {
        while (PushAsyncRequestTaskToQueueEventQueue->Dequeue(&event)) {
            WindowStats->AddEvent(*event);
            TotalStats.AddEvent(*event);
        }
    } else if constexpr (
        std::is_same_v<T, TSqsWorkloadStats::ErrorWhileProcessingMessagesEvent>) {
        while (ErrorWhileProcessingMessagesEventQueue->Dequeue(&event)) {
            WindowStats->AddEvent(*event);
            TotalStats.AddEvent(*event);
        }
    }
}

ui64 TSqsWorkloadStatsCollector::GetTotalReadMessages() const {
    return TotalStats.ReadMessages;
}

ui64 TSqsWorkloadStatsCollector::GetTotalWriteMessages() const {
    return TotalStats.WriteMessages;
}

void TSqsWorkloadStatsCollector::AddSendRequestDoneEvent(
    const TSqsWorkloadStats::SendRequestDoneEvent& event)
{
    SendRequestDoneEventQueue->Enqueue(
        MakeHolder<TSqsWorkloadStats::SendRequestDoneEvent>(event));
}

void TSqsWorkloadStatsCollector::AddReceiveRequestDoneEvent(
    const TSqsWorkloadStats::ReceiveRequestDoneEvent& event)
{
    ReceiveRequestDoneEventQueue->Enqueue(
        MakeHolder<TSqsWorkloadStats::ReceiveRequestDoneEvent>(event));
}

void TSqsWorkloadStatsCollector::AddDeleteRequestDoneEvent(
    const TSqsWorkloadStats::DeleteRequestDoneEvent& event)
{
    DeleteRequestDoneEventQueue->Enqueue(
        MakeHolder<TSqsWorkloadStats::DeleteRequestDoneEvent>(event));
}

void TSqsWorkloadStatsCollector::AddGotMessageEvent(
    TSqsWorkloadStats::GotMessageEvent& event)
{
    GotMessageEventQueue->Enqueue(
        MakeHolder<TSqsWorkloadStats::GotMessageEvent>(event));
}

void TSqsWorkloadStatsCollector::AddSendRequestErrorEvent(
    const TSqsWorkloadStats::SendRequestErrorEvent& event)
{
    SendRequestErrorEventQueue->Enqueue(
        MakeHolder<TSqsWorkloadStats::SendRequestErrorEvent>(event));
}

void TSqsWorkloadStatsCollector::AddReceiveRequestErrorEvent(
    const TSqsWorkloadStats::ReceiveRequestErrorEvent& event)
{
    ReceiveRequestErrorEventQueue->Enqueue(
        MakeHolder<TSqsWorkloadStats::ReceiveRequestErrorEvent>(event));
}

void TSqsWorkloadStatsCollector::AddDeleteRequestErrorEvent(
    const TSqsWorkloadStats::DeleteRequestErrorEvent& event)
{
    DeleteRequestErrorEventQueue->Enqueue(
        MakeHolder<TSqsWorkloadStats::DeleteRequestErrorEvent>(event));
}

void TSqsWorkloadStatsCollector::AddSentMessagesEvent(
    const TSqsWorkloadStats::SentMessagesEvent& event)
{
    SentMessagesEventQueue->Enqueue(
        MakeHolder<TSqsWorkloadStats::SentMessagesEvent>(event));
}

void TSqsWorkloadStatsCollector::AddDeletedMessagesEvent(
    const TSqsWorkloadStats::DeletedMessagesEvent& event)
{
    DeletedMessagesEventQueue->Enqueue(
        MakeHolder<TSqsWorkloadStats::DeletedMessagesEvent>(event));
}

void TSqsWorkloadStatsCollector::AddFinishProcessMessagesEvent(
    const TSqsWorkloadStats::FinishProcessMessagesEvent& event)
{
    FinishProcessMessagesEventQueue->Enqueue(
        MakeHolder<TSqsWorkloadStats::FinishProcessMessagesEvent>(event));
}

void TSqsWorkloadStatsCollector::AddPushAsyncRequestTaskToQueueEvent(
    const TSqsWorkloadStats::PushAsyncRequestTaskToQueueEvent& event)
{
    PushAsyncRequestTaskToQueueEventQueue->Enqueue(
        MakeHolder<TSqsWorkloadStats::PushAsyncRequestTaskToQueueEvent>(event));
}

void TSqsWorkloadStatsCollector::AddErrorWhileProcessingMessagesEvent(
    const TSqsWorkloadStats::ErrorWhileProcessingMessagesEvent& event)
{
    ErrorWhileProcessingMessagesEventQueue->Enqueue(
        MakeHolder<TSqsWorkloadStats::ErrorWhileProcessingMessagesEvent>(event));
}

template <class T>
void TSqsWorkloadStatsCollector::AddEvent(THolder<TAutoLockFreeQueue<T>>& queue,
                                          const T& event)
{
    if ((WarmupTime != TInstant()) && (Now() >= WarmupTime)) {
        queue->Enqueue(MakeHolder<T>(event));
    }
}
