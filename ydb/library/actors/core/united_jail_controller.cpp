#include "united_jail_controller.h"
#include "config.h"

#include <util/system/yassert.h>

#ifdef _linux_
#include <sched.h>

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

        struct TWorker {
            pid_t Tid = 0;
            cpu_set_t Original{};
            cpu_set_t Restricted{};
            TClock::time_point ReceiveStart;
            i16 PoolId = -1;
            ui64 Generation = 0; // zero means outside Receive
            bool Checked = false;
            bool Jailed = false;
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

        void CheckWorker(TWorkerId id) {
            TWorker& worker = Workers[id];
            if (!worker.Generation || worker.Checked || TClock::now() - worker.ReceiveStart < ReceiveTimeout) {
                return;
            }
            worker.Checked = true;
            cpu_set_t actual;
            if (!ReadMask(worker.Tid, actual) || !CPU_EQUAL(&actual, &worker.Original)) {
                return; // the worker's baseline was changed outside this controller
            }
            if (sched_setaffinity(worker.Tid, sizeof(worker.Restricted), &worker.Restricted) != 0) {
                return;
            }
            if (!ReadMask(worker.Tid, actual) || !CPU_EQUAL(&actual, &worker.Restricted)) {
                Restore(worker);
                return;
            }
            worker.Jailed = true;
            Observer.OnWorkerJailed(id, worker.PoolId, worker.Generation);
        }

        void Watch() {
            std::unique_lock<std::mutex> lock(Mutex);
            while (!Wakeup.wait_for(lock, ScanPeriod, [this] { return Stopping; })) {
                for (ui32 i = 0; i < Workers.size(); ++i) {
                    if (Stopping) {
                        return;
                    }
                    CheckWorker(static_cast<TWorkerId>(i));
                    // Do not block unrelated Receive boundaries for an entire scan.
                    lock.unlock();
                    lock.lock();
                }
            }
        }

        TCpuMask Affinity;
        IUnitedJailObserver& Observer;
        std::vector<TWorker> Workers;
        std::chrono::microseconds ReceiveTimeout;
        std::chrono::microseconds ScanPeriod;
        std::mutex Mutex;
        std::condition_variable Wakeup;
        std::thread Watchdog;
        ui64 NextGeneration = 0;
        bool Stopping = true;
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
        std::lock_guard<std::mutex> lock(Impl->Mutex);
        Y_ABORT_UNLESS(!Impl->Watchdog.joinable());
        Impl->Watchdog = std::thread([this] { Impl->Watch(); });
        Impl->Stopping = false;
#endif
    }

    void TUnitedJailController::Stop() {
#ifdef _linux_
        {
            std::lock_guard<std::mutex> lock(Impl->Mutex);
            Impl->Stopping = true;
        }
        Impl->Wakeup.notify_one();
        if (Impl->Watchdog.joinable()) {
            Impl->Watchdog.join();
        }
#endif
    }

    bool TUnitedJailController::RegisterWorker(TWorkerId id, TThreadId tid) {
#ifdef _linux_
        std::lock_guard<std::mutex> lock(Impl->Mutex);
        Y_ABORT_UNLESS(id < Impl->Workers.size());
        TImpl::TWorker& worker = Impl->Workers[id];
        Y_ABORT_UNLESS(!worker.Tid);
        if (Impl->Stopping || !tid || tid > static_cast<ui64>(std::numeric_limits<pid_t>::max()) ||
                !TImpl::ReadMask(static_cast<pid_t>(tid), worker.Original)) {
            return false;
        }
        CPU_ZERO(&worker.Restricted);
        for (ui32 cpu = 0; cpu < CPU_SETSIZE; ++cpu) {
            if (Impl->Affinity.IsSet(cpu) && CPU_ISSET(cpu, &worker.Original)) {
                CPU_SET(cpu, &worker.Restricted);
            }
        }
        if (!CPU_COUNT(&worker.Restricted) || CPU_EQUAL(&worker.Original, &worker.Restricted)) {
            return false; // no strict nonempty subset of the worker's baseline
        }
        worker.Tid = static_cast<pid_t>(tid);
        return true;
#else
        Y_UNUSED(id, tid);
        return false;
#endif
    }

    void TUnitedJailController::UnregisterWorker(TWorkerId id) {
#ifdef _linux_
        std::lock_guard<std::mutex> lock(Impl->Mutex);
        TImpl::TWorker& worker = Impl->Workers[id];
        Y_ABORT_UNLESS(worker.Tid && !worker.Generation && !worker.Jailed);
        worker.Tid = 0;
#else
        Y_UNUSED(id);
#endif
    }

    void TUnitedJailController::EnterReceive(TWorkerId id, i16 logicalPool) {
#ifdef _linux_
        std::lock_guard<std::mutex> lock(Impl->Mutex);
        if (Impl->Stopping) {
            return;
        }
        TImpl::TWorker& worker = Impl->Workers[id];
        Y_ABORT_UNLESS(worker.Tid && !worker.Generation && !worker.Jailed);
        worker.Generation = ++Impl->NextGeneration;
        Y_ABORT_UNLESS(worker.Generation); // never reuse a token
        worker.Checked = false;
        worker.PoolId = logicalPool;
        worker.ReceiveStart = TImpl::TClock::now();
#else
        Y_UNUSED(id, logicalPool);
#endif
    }

    void TUnitedJailController::LeaveReceive(TWorkerId id) {
#ifdef _linux_
        // Same lock as the watchdog's check + affinity change. The next
        // Receive cannot race with an application for the previous one.
        std::lock_guard<std::mutex> lock(Impl->Mutex);
        TImpl::TWorker& worker = Impl->Workers[id];
        if (worker.Jailed) {
            Impl->Observer.OnWorkerReleased(id, worker.Generation);
            TImpl::Restore(worker);
            worker.Jailed = false;
        }
        worker.Generation = 0;
#else
        Y_UNUSED(id);
#endif
    }

}
