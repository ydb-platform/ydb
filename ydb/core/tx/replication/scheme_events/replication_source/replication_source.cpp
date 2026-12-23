#include "replication_source.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/tx/replication/scheme_events/controls.h>
#include <ydb/core/tx/replication/scheme_events/dispatcher.h>
#include <ydb/core/util/backoff.h>
#include <ydb/library/actors/async/sleep.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/services/services.pb.h>

#include <util/generic/deque.h>

#include <optional>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_SERVICE

namespace NKikimr::NReplication::NSchemeEvents {

namespace {

using NKikimrReplicationSchemeEvents::TEventBatch;
using NKikimrScheme::TEvTxEventsBatch;
using NKikimrScheme::TTxEvent;

constexpr TDuration DisabledCheckInterval = TDuration::Seconds(1);

template <typename TResult>
TError GetError(const TResult& result) {
    if (const auto* timeout = std::get_if<TTimeout>(&result)) {
        return {Ydb::StatusIds::TIMEOUT, timeout->Message};
    }
    return std::get<TError>(result);
}

TEventBatch MakeEventBatch(const TTxEvent& txEvent, TVector<TEventsBuffer::TEvent> events) {
    const auto& target = txEvent.GetTarget();
    TEventBatch batch;
    for (auto& registered : events) {
        auto& event = *batch.AddEvents();
        event = std::move(registered);
        event.SetSeqNo(txEvent.GetSeqNo());
        event.SetCreatedAtUs(txEvent.GetCreatedAtUs());

        auto& entity = *event.MutableEntity();
        entity.SetPath(target.GetPath());
        entity.SetPathOwnerId(target.GetPathId().GetOwnerId());
        entity.SetLocalPathId(target.GetPathId().GetLocalId());

        auto& version = *event.MutableVersion();
        version.SetTxId(txEvent.GetTxId());
        version.SetPlanStep(txEvent.GetPlanStep());
        version.SetObjectVersion(target.GetVersion());
    }
    return batch;
}

class TReplicationSource final : public NActors::TActorBootstrapped<TReplicationSource> {
public:
    static constexpr char ActorName[] = "REPLICATION_SOURCE";

    explicit TReplicationSource(TReplicationSourceClients clients)
        : Clients(std::move(clients))
        , Dispatcher(Controls)
    {
    }

    void Bootstrap() {
        Controls.Register(AppData()->Icb);
        Become(&TThis::StateWork);
        Run();
    }

private:
    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            sFunc(NActors::TEvents::TEvPoison, PassAway);
        }
    }

    void Run() {
        for (;;) {
            const auto txEvent = co_await ReadNextTxEvent();
            const auto ctx = CreateContext();

            const auto response = co_await Dispatcher.Handle(txEvent, ctx);
            if (!std::holds_alternative<TOk>(response)) {
                LogTxEventFailure("Cannot handle a scheme event", txEvent, GetError(response));
                co_await PauseAfterFailure();
                continue;
            }

            co_await PublishAndConfirm(txEvent, ctx.EventsBuffer->ExtractEvents());
        }
    }

    NActors::async<TTxEvent> ReadNextTxEvent() {
        co_await WaitUntilEnabled();
        while (UnconfirmedTxEvents.empty()) {
            co_await ReadTxEvents();
            co_await WaitUntilEnabled();
        }
        co_return UnconfirmedTxEvents.front();
    }

    NActors::async<void> WaitUntilEnabled() {
        while (!Controls.GetSettings().Enabled) {
            co_await NActors::AsyncSleepFor(DisabledCheckInterval);
        }
    }

    NActors::async<void> ReadTxEvents() {
        auto result = co_await Clients.SchemeShard->ReadTxEvents(ConfirmedSeqNo, Controls.GetSettings().ReadBatchSize);
        auto* batch = std::get_if<TEvTxEventsBatch>(&result);
        if (!batch) {
            const auto error = GetError(result);
            YDB_LOG_WARN("Cannot read scheme events",
                {"confirmedSeqNo", ConfirmedSeqNo},
                {"code", Ydb::StatusIds::StatusCode_Name(error.Code)},
                {"message", error.Message});
            co_await PauseAfterFailure();
            co_return;
        }

        switch (batch->GetStatus()) {
            case TEvTxEventsBatch::STATUS_OK:
                ResetFailures();
                for (auto& txEvent : *batch->MutableItems()) {
                    UnconfirmedTxEvents.push_back(std::move(txEvent));
                }
                break;
            case TEvTxEventsBatch::STATUS_OVERLOADED:
                co_await NActors::AsyncSleepFor(
                    TDuration::MilliSeconds(batch->GetRetryAfterMs()) + Controls.GetSettings().RetryInitialDelay);
                break;
            case TEvTxEventsBatch::STATUS_RESYNC_REQUIRED:
                YDB_LOG_ERROR("Scheme events were lost, replication of scheme changes is stopped until a full resync",
                    {"confirmedSeqNo", ConfirmedSeqNo},
                    {"startSeqNo", batch->GetStartSeqNo()},
                    {"endSeqNo", batch->GetEndSeqNo()});
                co_await PauseAfterFailure();
                break;
        }
    }

    THandleContext CreateContext() const {
        return {
            .SchemeCache = Clients.SchemeCache,
            .SchemeShard = Clients.SchemeShard,
            .EventsBuffer = std::make_shared<TEventsBuffer>(),
        };
    }

    NActors::async<void> PublishAndConfirm(const TTxEvent& txEvent, TVector<TEventsBuffer::TEvent> events) {
        if (!events.empty()) {
            const auto batch = MakeEventBatch(txEvent, std::move(events));
            co_await WriteToTopic(txEvent, batch.SerializeAsString());
        }
        ResetFailures();
        ConfirmedSeqNo = txEvent.GetSeqNo();
        UnconfirmedTxEvents.pop_front();
    }

    NActors::async<void> WriteToTopic(const TTxEvent& txEvent, TString data) {
        for (;;) {
            co_await WaitUntilEnabled();
            const auto result = co_await Clients.TopicWriter->Write(
                txEvent.GetSeqNo(), data, Controls.GetSettings().PublishTimeout);
            if (std::holds_alternative<TOk>(result)) {
                co_return;
            }
            LogTxEventFailure("Cannot publish a scheme event", txEvent, GetError(result));
            co_await PauseAfterFailure();
        }
    }

    NActors::async<void> PauseAfterFailure() {
        if (!FailureBackoff) {
            const auto settings = Controls.GetSettings();
            FailureBackoff.emplace(settings.RetryInitialDelay, settings.RetryMaxDelay);
        }
        co_await NActors::AsyncSleepFor(FailureBackoff->Next());
    }

    void ResetFailures() {
        FailureBackoff.reset();
    }

    void LogTxEventFailure(TStringBuf message, const TTxEvent& txEvent, const TError& error) const {
        YDB_LOG_ERROR(message,
            {"seqNo", txEvent.GetSeqNo()},
            {"txType", txEvent.GetTxType()},
            {"path", txEvent.GetTarget().GetPath()},
            {"code", Ydb::StatusIds::StatusCode_Name(error.Code)},
            {"message", error.Message});
    }

    const TReplicationSourceClients Clients;
    TSchemeEventControls Controls;
    const TDispatcher Dispatcher;
    TDeque<TTxEvent> UnconfirmedTxEvents;
    ui64 ConfirmedSeqNo = 0;
    std::optional<TBackoff> FailureBackoff;
};

}

NActors::IActor* CreateReplicationSource(TReplicationSourceClients clients) {
    return new TReplicationSource(std::move(clients));
}

}
