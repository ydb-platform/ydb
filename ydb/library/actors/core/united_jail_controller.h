#pragma once

#include "defs.h"

#include <memory>

namespace NActors {

    struct TUnitedExecutorJailConfig;

    // Ordered per worker; callbacks for different workers may overlap. The
    // generation is monotonic per worker, even across a new TID registration.
    // Do not call back into the controller or wait for the worker to leave
    // Receive. Shared serializes permit admission with these notifications.
    class IUnitedJailObserver {
    public:
        virtual ~IUnitedJailObserver() = default;
        virtual void OnWorkerJailed(TWorkerId worker, i16 logicalPool, ui64 generation) noexcept = 0;
        virtual void OnWorkerReleased(TWorkerId worker, ui64 generation) noexcept = 0;
    };

    // Owned by Shared until after all attached executors have joined. Start
    // and Stop are serialized by the owner; Stop joins only the watchdog.
    // Registered workers can still leave Receive and unregister after Stop.
    class TUnitedJailController {
    public:
        TUnitedJailController(const TUnitedExecutorJailConfig& config, ui32 regularWorkers, IUnitedJailObserver& observer);
        ~TUnitedJailController();

        void Start();
        void Stop();

        bool RegisterWorker(TWorkerId worker, TThreadId tid);
        void UnregisterWorker(TWorkerId worker);
        void EnterReceive(TWorkerId worker, i16 logicalPool);
        void LeaveReceive(TWorkerId worker);

    private:
        struct TImpl;
        std::unique_ptr<TImpl> Impl;
    };

}
