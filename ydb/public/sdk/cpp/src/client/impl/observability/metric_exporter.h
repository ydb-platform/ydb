#pragma once

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/metrics/metrics.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <thread>

namespace NYdb::inline Dev::NObservability {

// Calls external metric registries on a thread of its own. A driver that has a registry creates
// one, starts it in its constructor and stops and joins it in Stop(true).
//
// SDK and user threads only record into their own state and schedule it here. Registry code
// therefore never runs on a gRPC, response-executor, decompression or user thread, and it may
// block or call back into the SDK.
class TMetricExporter {
public:
    enum class EPass {
        Done,     // what the pass took is published or stays marked for the next cycle
        More,     // the turn budget ran out: the pass continues after the other sources of this cycle,
                  // including those scheduled during the turn that have had no turn in it yet
        Finished, // a retired source has nothing left: the export thread deletes it
    };

    // Runs the work it is given inside the owner's callback scope. Empty: the work runs as it is.
    using TScope = std::function<void(const std::function<void()>&)>;

    class TSource {
    public:
        virtual ~TSource() = default;

        // Any thread, any lock. Call after recording; one atomic load when a pass is already due.
        void RequestExport() noexcept;

    protected:
        explicit TSource(std::shared_ptr<TMetricExporter> exporter) noexcept;

        // Once, before the source is shared and before its first RequestExport(). False when the
        // exporter is stopping: the source would never be exported, and the caller deletes it.
        [[nodiscard]] bool Attach() noexcept;

        // Any thread; once, by the last holder; nothing may record afterwards. True: the export
        // thread deletes the source, after its final passes or when the exporter stops. False: the
        // source is not attached any more, and the caller deletes it.
        [[nodiscard]] bool Retire() noexcept;

        bool IsRetired() const noexcept {
            return Retired.load();
        }

        TMetricExporter& GetExporter() const noexcept {
            return *Exporter;
        }

    private:
        friend class TMetricExporter;

        // Export thread. Spends at most `budget` units of registry work.
        virtual EPass Export(size_t budget) = 0;

        // Export thread, once, when the exporter stops: publish what is pending, without a budget,
        // then let go of everything obtained from the registry. Afterwards the source is plain
        // memory: it is never exported again and may be deleted on any thread, under any lock.
        virtual void Detach() noexcept = 0;

        bool Claim() noexcept; // true: the caller has to put the source into Incoming

        enum class EState : std::uint8_t {
            Idle,
            Queued,
            Running,
            RunningDirty, // something was recorded since Export() started
        };

        // Memory safety only: a hook that runs after the driver is gone finds a stopped exporter.
        const std::shared_ptr<TMetricExporter> Exporter;
        std::atomic<EState> State = EState::Idle;
        std::atomic<bool> Retired = false; // written under Exporter->Mutex
        bool Attached = false; // under Exporter->Mutex
        TSource* Next = nullptr; // link in the queue that holds the source
        std::uint64_t LastCycle = 0; // export thread: the last cycle that gave the source a turn
        TSource* PrevAttached = nullptr; // links in Exporter->Sources, under Exporter->Mutex
        TSource* NextAttached = nullptr;
    };

    static constexpr size_t WorkPerTurn = 1024; // registry work units one source gets in a row

    explicit TMetricExporter(TScope scope = {}, std::chrono::milliseconds interval = std::chrono::seconds(1));

    // The owner calls Stop() before it lets go while sources may exist. The export thread deletes sources
    // only before Stop() returns, and the caller of Stop() holds a reference, so this never runs on the
    // export thread. It may run on another thread, in the deleter of a source that outlived the owner.
    ~TMetricExporter();

    // Starts the export thread. Once, by the owner. Throws if the thread cannot be created.
    void Start();

    // Any thread except the export thread; idempotent. Lets the cycle in flight finish, gives every
    // attached source its last pass, detaches it, and joins the thread. Afterwards Attach() fails
    // and nothing is exported.
    void Stop() noexcept;

    // Any thread. Orders the sources that write one series by the time they are created.
    std::uint64_t NewGeneration() noexcept {
        return ++LastGeneration;
    }
    // Before a write of `generation` to a series. False when a newer generation has written the series and has not
    // released it; otherwise the series is the writer's from now on. So an older source does not write over the values
    // of a successor while that successor lives: after its ReleaseSeries an older source may claim the series again.
    bool ClaimSeries(std::string_view name, const NMetrics::TLabels& labels, std::uint64_t generation);
    // Forgets the series unless a newer generation has written it.
    void ReleaseSeries(std::string_view name, const NMetrics::TLabels& labels, std::uint64_t generation) noexcept;

private:
    struct TQueue {
        TSource* Head = nullptr;
        TSource* Tail = nullptr;
    };

    static void Push(TQueue& queue, TSource& source) noexcept;
    static TSource* Pop(TQueue& queue) noexcept;
    static void Append(TQueue& queue, TQueue& tail) noexcept; // moves `tail` to the end of `queue`

    void Enqueue(TSource& source) noexcept;
    void Unlink(TSource& source) noexcept; // under Mutex
    void Run() noexcept;
    void RunCycle() noexcept;
    void DetachAll() noexcept;

    template <class TWork>
    void RunScoped(const TWork& work) noexcept;

    const TScope Scope;
    const std::chrono::milliseconds Interval; // between two cycles

    // Never held across Export(), Detach() or the deletion of a source that still holds registry objects.
    std::mutex Mutex;
    std::condition_variable Wakeup;
    TQueue Incoming; // under Mutex
    TSource* Sources = nullptr; // under Mutex: every attached source
    bool Stopping = false; // under Mutex

    // Export thread only.
    TQueue Ready; // sources of the cycle in progress
    TQueue Carry; // sources that need the next cycle
    std::uint64_t Cycle = 0;

    std::mutex JoinMutex; // serializes Stop() callers around the join
    std::thread Thread;

    std::atomic<std::uint64_t> LastGeneration = 0;
    std::mutex SeriesLock; // leaf
    // Under SeriesLock: the newest generation that wrote each series and has not released it, by name and labels.
    std::map<std::string, std::map<NMetrics::TLabels, std::uint64_t>, std::less<>> SeriesWriters;
};

} // namespace NYdb::NObservability
