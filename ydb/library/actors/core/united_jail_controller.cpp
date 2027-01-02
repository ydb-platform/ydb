#include "united_jail_controller.h"
#include "config.h"

#include <util/system/yassert.h>

#ifdef _linux_
#include <sched.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <limits>
#include <mutex>
#include <thread>
#include <vector>
#endif

namespace NActors {

#ifdef _linux_
    struct TUnitedJailController::TImpl {
        using TClock = std::chrono::steady_clock;

        enum class EPhase : ui64 {
            Unregistered, Registering, Idle, Running, Claimed, Unrestricted, Jailed,
        };
        static constexpr ui64 PhaseBits = 3;
        static constexpr ui64 PhaseMask = (ui64{1} << PhaseBits) - 1;
        static_assert(static_cast<ui64>(EPhase::Jailed) <= PhaseMask);
        static_assert(std::atomic<ui64>::is_always_lock_free);
        static_assert(std::atomic<TClock::rep>::is_always_lock_free);

        static EPhase PhaseOf(ui64 state) {
            return static_cast<EPhase>(state & PhaseMask);
        }

        static ui64 GenerationOf(ui64 state) {
            return state >> PhaseBits;
        }

        static ui64 WithPhase(ui64 state, EPhase phase) {
            return (state & ~PhaseMask) | static_cast<ui64>(phase);
        }

        struct alignas(64) TWorker {
            // High bits are the worker's Receive generation, including across
            // unregister/register. Only the worker publishes a new generation.
            std::atomic<ui64> State{static_cast<ui64>(EPhase::Unregistered)};
            // Read before claiming so a poll need not delay a short Receive.
            std::atomic<TClock::rep> ReceiveStart{0};

            // Published by Running's release store; the watchdog reads these
            // only after it has claimed that exact generation.
            pid_t Tid = 0;
            cpu_set_t Original{};
            cpu_set_t Restricted{};
            i16 PoolId = -1;
        };

        explicit TImpl(const TUnitedExecutorJailConfig& config, ui32 regularWorkers, IUnitedJailObserver& observer)
            : Affinity(config.Affinity)
            , Observer(observer)
            , Workers(regularWorkers)
        {
            Y_ABORT_UNLESS(regularWorkers <= MaxWorkers, "United jail: too many regular workers");
            Y_ABORT_UNLESS(config.ReceiveTimeout > TDuration::Zero(), "United jail: positive ReceiveTimeout required");
            // Bound the conversion from YDB's unsigned duration to chrono's
            // signed clock representation, including clocks with nanosecond ticks.
            Y_ABORT_UNLESS(config.ReceiveTimeout <= TDuration::Days(365));
            Y_ABORT_UNLESS(config.ScanPeriod > TDuration::Zero() && config.ScanPeriod <= TDuration::Minutes(1));
            ReceiveTimeout = std::chrono::microseconds(config.ReceiveTimeout.MicroSeconds());
            ScanPeriod = std::chrono::microseconds(config.ScanPeriod.MicroSeconds());
        }

        static bool ReadMask(pid_t tid, cpu_set_t& mask) {
            CPU_ZERO(&mask);
            return sched_getaffinity(tid, sizeof(mask), &mask) == 0;
        }

        static void Restore(const TWorker& worker) {
            if (sched_setaffinity(worker.Tid, sizeof(worker.Original), &worker.Original) != 0) {
                int error = errno;
                Y_ABORT("United jail: restoring affinity failed (tid=%d, errno=%d)", worker.Tid, error);
            }
            // Linux can silently intersect the requested mask with a changed
            // cpuset. Never dispatch another Receive with a partial restore.
            cpu_set_t actual;
            bool read = ReadMask(worker.Tid, actual);
            Y_ABORT_UNLESS(read && CPU_EQUAL(&actual, &worker.Original),
                "United jail: original affinity was not restored (tid=%d)", worker.Tid);
        }

        bool ApplyRestriction(const TWorker& worker) {
            cpu_set_t actual;
            if (!ReadMask(worker.Tid, actual) || !CPU_EQUAL(&actual, &worker.Original)) {
                return false; // the worker's baseline was changed outside this controller
            }
            if (sched_setaffinity(worker.Tid, sizeof(worker.Restricted), &worker.Restricted) != 0) {
                return false;
            }
            if (!ReadMask(worker.Tid, actual) || !CPU_EQUAL(&actual, &worker.Restricted)) {
                Restore(worker);
                return false;
            }
            return true;
        }

        void CheckWorker(TWorkerId id) {
            TWorker& worker = Workers[id];
            ui64 running = worker.State.load(std::memory_order_acquire);
            if (PhaseOf(running) != EPhase::Running) {
                return;
            }
            TClock::time_point start{TClock::duration{worker.ReceiveStart.load(std::memory_order_relaxed)}};
            if (TClock::now() - start < ReceiveTimeout) {
                return;
            }
            // The timestamp may already belong to a newer Receive. The CAS
            // checks both generation and phase before we touch nonatomics.
            ui64 claimed = WithPhase(running, EPhase::Claimed);
            if (!worker.State.compare_exchange_strong(running, claimed, std::memory_order_acq_rel,
                    std::memory_order_relaxed)) {
                return;
            }
            bool jailed = !Stopping.load(std::memory_order_acquire) && ApplyRestriction(worker);
            if (jailed) {
                Observer.OnWorkerJailed(id, worker.PoolId, GenerationOf(claimed));
            }
            // The worker can leave only after syscall and notification finish.
            worker.State.store(WithPhase(claimed, jailed ? EPhase::Jailed : EPhase::Unrestricted),
                std::memory_order_release);
            worker.State.notify_one();
        }

        void Watch() {
            std::unique_lock<std::mutex> lock(SleepMutex);
            while (!Wakeup.wait_for(lock, ScanPeriod, [this] { return Stopping.load(std::memory_order_acquire); })) {
                lock.unlock();
                for (ui32 i = 0; i < Workers.size(); ++i) {
                    if (Stopping.load(std::memory_order_acquire)) {
                        return;
                    }
                    CheckWorker(static_cast<TWorkerId>(i));
                }
                lock.lock();
            }
        }

        TCpuMask Affinity;
        IUnitedJailObserver& Observer;
        std::vector<TWorker> Workers;
        std::chrono::microseconds ReceiveTimeout;
        std::chrono::microseconds ScanPeriod;
        std::mutex SleepMutex; // only the watchdog wait and Start/Stop use this
        std::condition_variable Wakeup;
        std::thread Watchdog;
        std::atomic<bool> Stopping{true};
    };
#else
    struct TUnitedJailController::TImpl {};
#endif

    TUnitedJailController::TUnitedJailController(const TUnitedExecutorJailConfig& config, ui32 regularWorkers,
            IUnitedJailObserver& observer)
#ifdef _linux_
        : Impl(std::make_unique<TImpl>(config, regularWorkers, observer))
#endif
    {
#ifndef _linux_
        Y_UNUSED(config, regularWorkers, observer);
#endif
    }

    TUnitedJailController::~TUnitedJailController() {
        Stop();
    }

    void TUnitedJailController::Start() {
#ifdef _linux_
        std::lock_guard<std::mutex> lock(Impl->SleepMutex);
        Y_ABORT_UNLESS(!Impl->Watchdog.joinable());
        Impl->Watchdog = std::thread([this] { Impl->Watch(); });
        Impl->Stopping.store(false, std::memory_order_release);
#endif
    }

    void TUnitedJailController::Stop() {
#ifdef _linux_
        {
            std::lock_guard<std::mutex> lock(Impl->SleepMutex);
            Impl->Stopping.store(true, std::memory_order_release);
        }
        Impl->Wakeup.notify_one();
        if (Impl->Watchdog.joinable()) {
            Impl->Watchdog.join();
        }
#endif
    }

    bool TUnitedJailController::RegisterWorker(TWorkerId id, TThreadId tid) {
#ifdef _linux_
        Y_ABORT_UNLESS(id < Impl->Workers.size());
        TImpl::TWorker& worker = Impl->Workers[id];
        using EPhase = TImpl::EPhase;
        ui64 state = worker.State.load(std::memory_order_relaxed);
        Y_ABORT_UNLESS(TImpl::PhaseOf(state) == EPhase::Unregistered &&
            worker.State.compare_exchange_strong(state, TImpl::WithPhase(state, EPhase::Registering),
                std::memory_order_acquire, std::memory_order_relaxed),
            "United jail: worker %u already registered", static_cast<unsigned>(id));
        if (Impl->Stopping.load(std::memory_order_acquire) || !tid ||
                tid > static_cast<ui64>(std::numeric_limits<pid_t>::max()) ||
                !TImpl::ReadMask(static_cast<pid_t>(tid), worker.Original)) {
            worker.State.store(state, std::memory_order_release);
            return false;
        }
        CPU_ZERO(&worker.Restricted);
        for (ui32 cpu = 0; cpu < CPU_SETSIZE; ++cpu) {
            if (Impl->Affinity.IsSet(cpu) && CPU_ISSET(cpu, &worker.Original)) {
                CPU_SET(cpu, &worker.Restricted);
            }
        }
        if (!CPU_COUNT(&worker.Restricted) || CPU_EQUAL(&worker.Original, &worker.Restricted)) {
            worker.State.store(state, std::memory_order_release);
            return false; // no strict nonempty subset of the worker's baseline
        }
        worker.Tid = static_cast<pid_t>(tid);
        worker.State.store(TImpl::WithPhase(state, EPhase::Idle), std::memory_order_release);
        return true;
#else
        Y_UNUSED(id, tid);
        return false;
#endif
    }

    void TUnitedJailController::UnregisterWorker(TWorkerId id) {
#ifdef _linux_
        TImpl::TWorker& worker = Impl->Workers[id];
        ui64 state = worker.State.load(std::memory_order_relaxed);
        Y_ABORT_UNLESS(TImpl::PhaseOf(state) == TImpl::EPhase::Idle);
        worker.Tid = 0;
        worker.State.store(TImpl::WithPhase(state, TImpl::EPhase::Unregistered), std::memory_order_release);
#else
        Y_UNUSED(id);
#endif
    }

    void TUnitedJailController::EnterReceive(TWorkerId id, i16 logicalPool) {
#ifdef _linux_
        if (Impl->Stopping.load(std::memory_order_acquire)) {
            return;
        }
        TImpl::TWorker& worker = Impl->Workers[id];
        ui64 idle = worker.State.load(std::memory_order_relaxed);
        Y_ABORT_UNLESS(worker.Tid && TImpl::PhaseOf(idle) == TImpl::EPhase::Idle);
        ui64 running = TImpl::WithPhase(idle + (ui64{1} << TImpl::PhaseBits), TImpl::EPhase::Running);
        Y_ABORT_UNLESS(TImpl::GenerationOf(running), "United jail: Receive generation overflow");
        worker.PoolId = logicalPool;
        worker.ReceiveStart.store(TImpl::TClock::now().time_since_epoch().count(), std::memory_order_relaxed);
        worker.State.store(running, std::memory_order_release);
#else
        Y_UNUSED(id, logicalPool);
#endif
    }

    void TUnitedJailController::LeaveReceive(TWorkerId id) {
#ifdef _linux_
        TImpl::TWorker& worker = Impl->Workers[id];
        using EPhase = TImpl::EPhase;
        ui64 state = worker.State.load(std::memory_order_acquire);
        for (;;) {
            switch (TImpl::PhaseOf(state)) {
                case EPhase::Idle: // EnterReceive skipped publishing after Stop
                    return;
                case EPhase::Running:
                case EPhase::Unrestricted:
                    if (worker.State.compare_exchange_strong(state, TImpl::WithPhase(state, EPhase::Idle),
                            std::memory_order_acq_rel, std::memory_order_acquire)) {
                        return;
                    }
                    break;
                case EPhase::Claimed:
                    // A claim of this generation won the race. Wait for its
                    // affinity change and notification, not for a poll cycle.
                    worker.State.wait(state, std::memory_order_acquire);
                    state = worker.State.load(std::memory_order_acquire);
                    break;
                case EPhase::Jailed:
                    Impl->Observer.OnWorkerReleased(id, TImpl::GenerationOf(state));
                    TImpl::Restore(worker);
                    worker.State.store(TImpl::WithPhase(state, EPhase::Idle), std::memory_order_release);
                    return;
                case EPhase::Unregistered:
                case EPhase::Registering:
                    Y_ABORT("United jail: Receive left by an unregistered worker");
            }
        }
#else
        Y_UNUSED(id);
#endif
    }

}
