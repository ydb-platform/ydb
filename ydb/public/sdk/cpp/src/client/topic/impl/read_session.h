#pragma once

#include "counters_logger.h"
#include "read_session_impl.ipp"
#include "topic_impl.h"

#include <ydb/public/sdk/cpp/src/client/topic/common/callback_context.h>

#include <string_view>

namespace NYdb::inline Dev::NTopic {

class TReadSession : public IReadSession {
public:
    TReadSession(const TReadSessionSettings& settings,
                 std::shared_ptr<TTopicClient::TImpl> client,
                 std::shared_ptr<TGRpcConnectionsImpl> connections,
                 TDbDriverStatePtr dbDriverState);

    ~TReadSession();

    void Start();

    NThreading::TFuture<void> WaitEvent() override;
    std::vector<TReadSessionEvent::TEvent> GetEvents(bool block,
                                                 std::optional<size_t> maxEventsCount,
                                                 size_t maxByteSize) override;
    std::vector<TReadSessionEvent::TEvent> GetEvents(const TReadSessionGetEventSettings& settings) override;
    std::optional<TReadSessionEvent::TEvent> GetEvent(bool block,
                                               size_t maxByteSize) override;
    std::optional<TReadSessionEvent::TEvent> GetEvent(const TReadSessionGetEventSettings& settings) override;

    bool Close(TDuration timeout) override;

    inline std::string GetSessionId() const override {
        return SessionId;
    }

    inline TReaderCounters::TPtr GetCounters() const override {
        return Settings.Counters_; // Always not nullptr.
    }

    void Abort(TSessionClosedEvent&& closeEvent);

    void ClearAllEvents();

private:
    TStringBuilder GetLogPrefix() const;

    // Start
    bool ValidateSettings();

    void CreateClusterSessionsImpl(TDeferredActions<false>& deferred);

    void MakeCountersIfNeeded();
    void SetupCountersLogger();

    // Shutdown.
    void Abort(EStatus statusCode, NYdb::NIssue::TIssues&& issues);
    void Abort(EStatus statusCode, const std::string& message);

    void AbortImpl(TDeferredActions<false>& deferred);
    void AbortImpl(TSessionClosedEvent&& closeEvent, TDeferredActions<false>& deferred);
    void AbortImpl(EStatus statusCode, NYdb::NIssue::TIssues&& issues, TDeferredActions<false>& deferred);
    void AbortImpl(EStatus statusCode, const std::string& message, TDeferredActions<false>& deferred);

private:
    class TReaderNameLease {
    public:
        TReaderNameLease() = default;
        ~TReaderNameLease();
        TReaderNameLease(const TReaderNameLease&) = delete;
        TReaderNameLease& operator=(const TReaderNameLease&) = delete;

        bool TryAcquire(const NMetrics::IMetricRegistry* registry, std::string_view name);

    private:
        // The leases taken in the process, linked through Next: taking a lease allocates nothing, so it
        // fails only when the name is in use.
        static TReaderNameLease* Acquired;

        const NMetrics::IMetricRegistry* Registry = nullptr;
        std::string_view Name;
        TReaderNameLease* Next = nullptr;
    };

    TReadSessionSettings Settings;
    const std::string SessionId;
    const TInstant StartSessionTime = TInstant::Now();
    TLog Log;
    std::shared_ptr<TTopicClient::TImpl> Client;
    std::shared_ptr<TGRpcConnectionsImpl> Connections;
    TDbDriverStatePtr DbDriverState;
    // The lease refers to the registry in Connections and the name in Settings.
    TReaderNameLease ReaderNameLease;
    std::shared_ptr<TReaderMetrics> ReaderMetrics;
    TAdaptiveLock Lock;
    std::shared_ptr<TReadSessionEventsQueue<false>> EventsQueue;

    std::shared_ptr<TCallbackContext<TSingleClusterReadSessionImpl<false>>> CbContext;
    std::vector<TTopicReadSettings> Topics;

    std::shared_ptr<TCountersLogger<false>> CountersLogger;
    std::shared_ptr<TCallbackContext<TCountersLogger<false>>> DumpCountersContext;

    // Exiting.
    bool Aborting = false;
    bool Closing = false;
};

} // namespace NYdb::NTopic
