#pragma once

#include "test_runtime.h"

#include <ydb/core/base/blobstorage.h>
#include <ydb/core/base/tablet.h>

#include <util/generic/hash_set.h>

#include <functional>

namespace NKikimr {

    /**
     * Makes the storage groups report "yellow stop" to a single tablet, the
     * way real groups do when they are running out of space: the writes are
     * still accepted, but every answer carries the flag. The periodic status
     * check of the tablet goes the usual way and sees the same flag, so the
     * tablet enters and leaves this state on its own.
     *
     * Also remembers everything the tablet has sent to the storage.
     *
     * The actors of the tablet must be allowed to schedule events, otherwise
     * the periodic status check never happens.
     *
     * The observers are called in the thread of the test, so nothing here is
     * protected from concurrent access. Works only with simulated actor
     * threads, not with a runtime which uses real ones.
     */
    class TYellowStopSimulator : public TNonCopyable {
    public:
        TYellowStopSimulator(TTestActorRuntime& runtime, ui64 tabletId);
        ~TYellowStopSimulator();

        void TurnOn();
        void TurnOff();

        enum class EStatusReply {
            Normal,
            Error,
            Lost, // there is no reply at all
        };

        /**
         * What happens to the status requests of the tablet.
         */
        void SetStatusReply(EStatusReply reply);

        /**
         * How many answers to the writes of the tablet have carried the flag.
         */
        size_t GetFlaggedWrites() const {
            return FlaggedWrites;
        }

        /**
         * Waits until the tablet asks the groups for their status once more
         * and handles the answer. Fails if the tablet does not ask.
         */
        void WaitStatusCheck();

        /**
         * Whether the tablet has sent these bytes to the storage.
         */
        bool WasSentToStorage(const TString& bytes) const;

    private:
        bool IsRequestedByTablet(const TActorId& requester) const;

    private:
        TTestActorRuntime& Runtime;
        const ui64 TabletId;
        TActorId Executor;
        THashSet<TActorId> Children; // actors registered by the tablet and its executor
        bool Enabled = false;
        EStatusReply StatusReply = EStatusReply::Normal;
        size_t FlaggedWrites = 0;
        size_t StatusChecks = 0;
        TVector<TString> SentData;
        TTestActorRuntimeBase::TRegistrationObserver PrevRegistrationObserver;
        TTestActorRuntime::TEventObserverHolder CommitResultObserver;
        TTestActorRuntime::TEventObserverHolder PutObserver;
        TTestActorRuntime::TEventObserverHolder PutResultObserver;
        TTestActorRuntime::TEventObserverHolder PatchObserver;
        TTestActorRuntime::TEventObserverHolder PatchResultObserver;
        TTestActorRuntime::TEventObserverHolder StatusResultObserver;
        TTestActorRuntime::TEventObserverHolder StatusCheckObserver;
    };

    struct TYellowStopScenario {
        /**
         * Sends a new user request which writes the marker, and waits for the
         * answer. Returns true if the tablet has accepted the write.
         */
        std::function<bool(const TString& marker)> Write;

        /**
         * Returns true if the data written with this marker is visible.
         */
        std::function<bool(const TString& marker)> Read;
    };

    /**
     * Checks that the tablet stops accepting user data as soon as it learns
     * about "yellow stop":
     *
     * - new writes get an error and their data is not sent to the storage;
     * - this lasts for as long as the groups keep reporting the flag;
     * - writes work again once the groups no longer report it.
     */
    void CheckUserWritesStopOnYellowStop(TTestActorRuntime& runtime, ui64 tabletId, const TYellowStopScenario& scenario);

} // namespace NKikimr
