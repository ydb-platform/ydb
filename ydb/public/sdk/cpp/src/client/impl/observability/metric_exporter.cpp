#include "metric_exporter.h"

#include <util/system/thread.h>

#include <string>
#include <utility>

namespace NYdb::inline Dev::NObservability {

TMetricExporter::TSource::TSource(std::shared_ptr<TMetricExporter> exporter) noexcept
    : Exporter(std::move(exporter))
{}

bool TMetricExporter::TSource::Claim() noexcept {
    auto state = State.load();
    for (;;) {
        switch (state) {
            case EState::Queued:
            case EState::RunningDirty:
                return false;
            case EState::Idle:
                if (State.compare_exchange_weak(state, EState::Queued)) {
                    return true;
                }
                break;
            case EState::Running:
                if (State.compare_exchange_weak(state, EState::RunningDirty)) {
                    return false;
                }
                break;
        }
    }
}

void TMetricExporter::TSource::RequestExport() noexcept {
    if (Claim()) {
        Exporter->Enqueue(*this);
    }
}

bool TMetricExporter::TSource::Attach() noexcept {
    TMetricExporter& exporter = *Exporter;
    std::lock_guard guard(exporter.Mutex);
    if (exporter.Stopping) {
        return false;
    }
    NextAttached = exporter.Sources;
    if (NextAttached) {
        NextAttached->PrevAttached = this;
    }
    exporter.Sources = this;
    Attached = true;
    return true;
}

bool TMetricExporter::TSource::Retire() noexcept {
    // Everything happens under the mutex: once it is released the export thread may delete the
    // source, so the source is not touched afterwards.
    TMetricExporter& exporter = *Exporter;
    std::lock_guard guard(exporter.Mutex);
    if (!Attached) {
        return false;
    }
    Retired.store(true);
    if (!exporter.Stopping && Claim()) {
        Push(exporter.Incoming, *this);
        exporter.Wakeup.notify_one();
    }
    return true;
}

TMetricExporter::TMetricExporter(TScope scope, std::chrono::milliseconds interval)
    : Scope(std::move(scope))
    , Interval(interval)
{}

TMetricExporter::~TMetricExporter() {
    Stop();
}

void TMetricExporter::Start() {
    Thread = std::thread([this] { Run(); });
}

void TMetricExporter::Stop() noexcept {
    {
        std::lock_guard guard(Mutex);
        Stopping = true;
    }
    Wakeup.notify_one();
    std::lock_guard guard(JoinMutex);
    if (Thread.joinable()) {
        Thread.join();
    }
}

bool TMetricExporter::ClaimSeries(std::string_view name, const NMetrics::TLabels& labels, std::uint64_t generation) {
    std::lock_guard guard(SeriesLock);
    auto series = SeriesWriters.find(name);
    if (series == SeriesWriters.end()) {
        series = SeriesWriters.try_emplace(std::string(name)).first;
    }
    auto& writer = series->second.try_emplace(labels, generation).first->second;
    if (writer > generation) {
        return false;
    }
    writer = generation;
    return true;
}

void TMetricExporter::ReleaseSeries(std::string_view name, const NMetrics::TLabels& labels, std::uint64_t generation) noexcept {
    std::lock_guard guard(SeriesLock);
    if (const auto series = SeriesWriters.find(name); series != SeriesWriters.end()) {
        if (const auto writer = series->second.find(labels); writer != series->second.end() && writer->second == generation) {
            series->second.erase(writer);
        }
    }
}

void TMetricExporter::Push(TQueue& queue, TSource& source) noexcept {
    source.Next = nullptr;
    (queue.Tail ? queue.Tail->Next : queue.Head) = &source;
    queue.Tail = &source;
}

TMetricExporter::TSource* TMetricExporter::Pop(TQueue& queue) noexcept {
    TSource* const source = queue.Head;
    if (source) {
        queue.Head = source->Next;
        if (!queue.Head) {
            queue.Tail = nullptr;
        }
    }
    return source;
}

void TMetricExporter::Append(TQueue& queue, TQueue& tail) noexcept {
    if (tail.Head) {
        (queue.Tail ? queue.Tail->Next : queue.Head) = tail.Head;
        queue.Tail = tail.Tail;
        tail = {};
    }
}

void TMetricExporter::Enqueue(TSource& source) noexcept {
    {
        std::lock_guard guard(Mutex);
        if (Stopping) {
            return; // the last pass of DetachAll() covers the source, or has covered it
        }
        Push(Incoming, source);
    }
    Wakeup.notify_one();
}

void TMetricExporter::Unlink(TSource& source) noexcept {
    (source.PrevAttached ? source.PrevAttached->NextAttached : Sources) = source.NextAttached;
    if (source.NextAttached) {
        source.NextAttached->PrevAttached = source.PrevAttached;
    }
    source.Attached = false;
}

template <class TWork>
void TMetricExporter::RunScoped(const TWork& work) noexcept {
    if (Scope) {
        Scope(std::ref(work)); // a reference wrapper: building the std::function neither allocates nor throws
    } else {
        work();
    }
}

void TMetricExporter::Run() noexcept {
    TThread::SetCurrentThreadName("ydb_metrics");
    auto nextCycle = std::chrono::steady_clock::now();
    std::unique_lock lock(Mutex);
    for (;;) {
        // Nothing to export: no deadline, so an idle exporter never wakes this thread.
        Wakeup.wait(lock, [this] { return Incoming.Head || Stopping; });
        // Something to export: keep the interval between two cycles.
        Wakeup.wait_until(lock, nextCycle, [this] { return Stopping; });
        if (Stopping) {
            break;
        }
        Append(Ready, Incoming);
        lock.unlock();
        RunCycle();
        nextCycle = std::chrono::steady_clock::now() + Interval;
        lock.lock();
        Append(Carry, Incoming); // carried sources were scheduled first
        Append(Incoming, Carry);
    }
    lock.unlock();
    DetachAll();
}

void TMetricExporter::RunCycle() noexcept {
    ++Cycle;
    while (TSource* const source = Pop(Ready)) {
        source->LastCycle = Cycle;
        source->State.store(TSource::EState::Running);
        auto pass = EPass::Done;
        bool failed = false;
        RunScoped([&] {
            try {
                pass = source->Export(WorkPerTurn);
            } catch (...) {
                failed = true; // the source keeps what it has not published
            }
        });
        if (pass == EPass::Finished) {
            {
                std::lock_guard guard(Mutex);
                Unlink(*source);
            }
            // Its instrument handles and its registry reference are released here.
            RunScoped([source] { delete source; });
            continue;
        }
        auto running = TSource::EState::Running;
        if (pass == EPass::Done && !failed
            && source->State.compare_exchange_strong(running, TSource::EState::Idle))
        {
            continue;
        }
        // Recorded during the pass, out of budget, or failed: the source stays queued.
        source->State.store(TSource::EState::Queued);
        if (pass == EPass::More) {
            // Sources scheduled during the turn go first. One that had its turn in this cycle waits for
            // the next, so a source that does not return More gets one turn per cycle.
            TQueue incoming;
            {
                std::lock_guard guard(Mutex);
                Append(incoming, Incoming);
            }
            while (TSource* const next = Pop(incoming)) {
                Push(next->LastCycle == Cycle ? Carry : Ready, *next);
            }
        }
        Push(pass == EPass::More ? Ready : Carry, *source);
    }
}

void TMetricExporter::DetachAll() noexcept {
    std::unique_lock lock(Mutex);
    // Stopping is set, so Attach() fails and the list only shrinks.
    while (TSource* const source = Sources) {
        lock.unlock();
        RunScoped([source] { source->Detach(); });
        lock.lock();
        Unlink(*source);
        if (source->Retired.load()) {
            // Retire() left the deletion to this thread. Detach() released every registry object, so this
            // is plain memory: no registry code and no user code runs under Mutex.
            delete source;
        }
    }
}

} // namespace NYdb::NObservability
