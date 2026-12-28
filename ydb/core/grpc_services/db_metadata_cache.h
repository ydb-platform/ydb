#pragma once

#include <ydb/library/actors/core/actor.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/core/base/appdata.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/base/feature_flags.h>
#include <ydb/core/base/domain.h>
#include <ydb/core/base/statestorage.h>
#include <ydb/core/cms/console/console.h>
#include <ydb/core/cms/console/configs_dispatcher.h>
#include <ydb/core/health_check/health_check.h>
#include <ydb/core/protos/db_metadata_cache.pb.h>
#include <ydb/core/protos/feature_flags.pb.h>

#include <algorithm>
#include <utility>

namespace NKikimr {

inline TString MakeDatabaseMetadataCacheBoardPath(const TString& database) {
    return "metadatacache+" + database;
}

class TDatabaseMetadataCache : public TActorBootstrapped<TDatabaseMetadataCache> {
public:
    enum EEv {
        EvRefreshCache = EventSpaceBegin(TKikimrEvents::ES_DB_METADATA_CACHE),
        EvRetryBoard,
        EvEnd
    };

    static_assert(EvEnd < EventSpaceEnd(TKikimrEvents::ES_DB_METADATA_CACHE),
        "expect EvEnd < EventSpaceEnd(TKikimrEvents::ES_DB_METADATA_CACHE)");

    struct TEvRefreshCache : TEventLocal<TEvRefreshCache, EvRefreshCache> {};

    struct TEvRetryBoard : TEventLocal<TEvRetryBoard, EvRetryBoard> {
        const ui64 Generation;

        explicit TEvRetryBoard(ui64 generation)
            : Generation(generation)
        {}
    };

    class TBoardRetry {
        TDuration Delay = TDuration::Zero();
        ui64 Generation = 0;
        bool Pending = false;

    public:
        std::optional<std::pair<ui64, TDuration>> OnFailure() {
            if (Pending) {
                return std::nullopt;
            }
            const TBoardRetrySettings settings;
            Delay = Delay ? Min(Delay * 2, settings.MaxDelayMs) : settings.StartDelayMs;
            Pending = true;
            return std::make_pair(++Generation, Delay);
        }

        bool OnTimer(ui64 generation) {
            return generation == Generation && std::exchange(Pending, false);
        }

        void Reset() {
            Pending = false;
            Delay = TDuration::Zero();
        }
    };

    using TBoardInfoEntries = TMap<TActorId, TEvStateStorage::TBoardInfoEntry>;

private:
    TDuration RefreshPeriod;
    bool Enabled = false;
    const TString Path;
    const TString BoardPath;
    ui32 ActiveNode;
    std::optional<Ydb::Monitoring::SelfCheckResult> Result;
    TInstant LastResultUpdate;
    std::vector<NHealthCheck::TEvSelfCheckRequestProto::TPtr> Requests;
    TBoardInfoEntries BoardInfo;
    TActorId PublishActor;
    TActorId SubscribeActor;
    TBoardRetry BoardRetry;
    bool RequestInProgress = false;
    ::NMonitoring::TDynamicCounterPtr Counters;
    static const inline TString HEALTHCHECK_REQUESTS_MADE_COUNTER = "DbMetadataCache/HealthCheckRequestsMade";
    static const inline TString HEALTHCHECK_REQUESTS_ANSWERED_COUNTER = "DbMetadataCache/HealthCheckRequestsAnswered";

    void SendRequest() {
        if (RequestInProgress) {
            return;
        }
        RequestInProgress = true;
        auto request = std::make_unique<NHealthCheck::TEvSelfCheckRequest>();
        request->Database = Path;
        request->Request.set_return_verbose_status(true);
        request->Request.set_merge_records(true);
        Send(NHealthCheck::MakeHealthCheckID(), request.release());
        Counters->GetCounter(HEALTHCHECK_REQUESTS_MADE_COUNTER, true)->Inc();
    }

    void Reply(NHealthCheck::TEvSelfCheckRequestProto::TPtr& request) {
        auto response = std::make_unique<NHealthCheck::TEvSelfCheckResultProto>();
        response->Record = *Result;
        Send(request->Sender, response.release(), 0, request->Cookie);
        Counters->GetCounter(HEALTHCHECK_REQUESTS_ANSWERED_COUNTER, true)->Inc();
    }

    void RefreshCache() {
        SendRequest();
        Schedule(RefreshPeriod, new TEvRefreshCache());
    }

    void UpdateActiveNode() {
        ActiveNode = PickActiveNode(BoardInfo);
        YDB_LOG_DEBUG_CTX_COMP(TActivationContext::AsActorContext(), NKikimrServices::DB_METADATA_CACHE, "Active node",
            {"activeNode", ActiveNode});
        bool areWeActive = (ActiveNode == SelfId().NodeId());
        if (areWeActive && CurrentStateFunc() != &TThis::StateActive) {
            RefreshCache();
            Become(&TThis::StateActive);
        } else if (!areWeActive && CurrentStateFunc() != &TThis::StateInactive) {
            Become(&TThis::StateInactive);
        }
    }

    void SubscribeToBoard() {
        SubscribeActor = RegisterWithSameMailbox(CreateBoardLookupActor(BoardPath,
                                                       SelfId(),
                                                       EBoardLookupMode::Subscription));
    }

    void Handle(TEvRetryBoard::TPtr& ev) {
        if (BoardRetry.OnTimer(ev->Get()->Generation)) {
            SubscribeToBoard();
        }
    }

    bool AcceptBoardReply(TActorId sender, TEvStateStorage::TEvBoardInfo::EStatus status) {
        if (!SubscribeActor || sender != SubscribeActor) {
            return false;
        }
        if (status == TEvStateStorage::TEvBoardInfo::EStatus::Ok) {
            BoardRetry.Reset();
            return true;
        }
        // The failed lookup terminates. Spread retries across database nodes.
        SubscribeActor = {};
        if (auto retry = BoardRetry.OnFailure()) {
            const auto [generation, delay] = *retry;
            const auto us = AppData()->RandomProvider->Uniform(delay.MicroSeconds() / 2, delay.MicroSeconds() + 1);
            Schedule(TDuration::MicroSeconds(us), new TEvRetryBoard(generation));
        }
        return false;
    }

    void Handle(TEvStateStorage::TEvBoardInfo::TPtr& ev) {
        if (!AcceptBoardReply(ev->Sender, ev->Get()->Status)) {
            return;
        }
        BoardInfo = std::move(ev->Get()->InfoEntries);
        UpdateActiveNode();
    }

    void Handle(TEvStateStorage::TEvBoardInfoUpdate::TPtr& ev) {
        if (!AcceptBoardReply(ev->Sender, ev->Get()->Status)) {
            return;
        }
        auto& updates = ev->Get()->Updates;
        for (auto& [actor, update] : updates) {
            if (update.Dropped) {
                BoardInfo.erase(actor);
            } else {
                BoardInfo.insert_or_assign(actor, std::move(update));
            }
        }
        UpdateActiveNode();
    }

    void Handle(NHealthCheck::TEvSelfCheckResult::TPtr& ev) {
        RequestInProgress = false;
        Result = ev->Get()->Result;
        LastResultUpdate = TActivationContext::Now();
        for (auto& request : Requests) {
            Reply(request);
        }
        Requests.clear();
    }

    void Handle(NHealthCheck::TEvSelfCheckRequestProto::TPtr& ev) {
        YDB_LOG_DEBUG_CTX_COMP(TActivationContext::AsActorContext(), NKikimrServices::DB_METADATA_CACHE, "Got request");
        TInstant now = TActivationContext::Now();
        if (Result && now - LastResultUpdate <= 2 * RefreshPeriod) {
            YDB_LOG_DEBUG_CTX_COMP(TActivationContext::AsActorContext(), NKikimrServices::DB_METADATA_CACHE, "Replying now");
            Reply(ev);
        } else {
            YDB_LOG_DEBUG_CTX_COMP(TActivationContext::AsActorContext(), NKikimrServices::DB_METADATA_CACHE, "Answer not ready, waiting");
            SendRequest();
            Requests.emplace_back(std::move(ev));
        }
    }

    void Handle(NConsole::TEvConsole::TEvConfigNotificationRequest::TPtr& ev) {
        const auto& record = ev->Get()->Record;
        ApplyConfig(record.GetConfig().GetMetadataCacheConfig(), record.GetConfig().GetFeatureFlags());
        Send(ev->Sender, new NConsole::TEvConsole::TEvConfigNotificationResponse(record), 0, ev->Cookie);
    }

public:
    TDatabaseMetadataCache(const TString& path,
                           const ::NMonitoring::TDynamicCounterPtr& counters) : Path(path)
                                                                              , BoardPath(MakeDatabaseMetadataCacheBoardPath(Path))
    {
        Counters = GetServiceCounters(counters, "utils");
    }

    static ui32 PickActiveNode(const TBoardInfoEntries& infoEntries) {
        ui32 result = 0;
        TInstant minStartTime = TInstant::Max();
        for (const auto& [actor, entry] : infoEntries) {
            if (entry.Dropped) {
                continue;
            }
            NKikimrMetadataCache::TDatabaseMetadataCacheInfo info;
            if (!info.ParseFromString(entry.Payload) || !info.HasStartTimestamp()) {
                continue;
            }
            TInstant startTime = TInstant::MicroSeconds(info.GetStartTimestamp());
            if (startTime < minStartTime) {
                minStartTime = startTime;
                result = actor.NodeId();
            }
        }
        return result;
    }

    void ApplyConfig(const NKikimrConfig::TMetadataCacheConfig& config, const NKikimrConfig::TFeatureFlags& flags) {
        RefreshPeriod = TDuration::MilliSeconds(config.GetRefreshPeriodMs());
        bool enabled = flags.GetEnableDbMetadataCache();
        if (!Enabled && enabled) {
            TInstant now = TActivationContext::Now();
            NKikimrMetadataCache::TDatabaseMetadataCacheInfo info;
            info.SetStartTimestamp(now.MicroSeconds());
            PublishActor = RegisterWithSameMailbox(CreateBoardPublishActor(BoardPath,
                                                   info.SerializeAsString(),
                                                   SelfId(),
                                                   0,
                                                   true));
            SubscribeToBoard();
            Become(&TThis::StateWait);
        } else if (Enabled && !enabled) {
            CleanUp();
            Become(&TThis::StateDisabled);
        }
        Enabled = enabled;
    }

    void Bootstrap() {
        YDB_LOG_DEBUG_CTX_COMP(TActivationContext::AsActorContext(), NKikimrServices::DB_METADATA_CACHE, "Starting db metadata cache actor");
        Become(&TThis::StateInactive);
        ApplyConfig(AppData()->MetadataCacheConfig, AppData()->FeatureFlags);
        Send(NConsole::MakeConfigsDispatcherID(SelfId().NodeId()),
             new NConsole::TEvConfigsDispatcher::TEvSetConfigSubscriptionRequest({NKikimrConsole::TConfigItem::FeatureFlagsItem,
                                                                                  NKikimrConsole::TConfigItem::MetadataCacheConfigItem}));
    }

    void CleanUp() {
        Send(PublishActor, new TEvents::TEvPoison);
        BoardRetry.Reset();
        if (SubscribeActor) {
            Send(SubscribeActor, new TEvents::TEvPoison);
            SubscribeActor = {};
        }
    }

    void PassAway() override {
        CleanUp();
        return TActor::PassAway();
    }

    STATEFN(StateWait) {
        switch (ev->GetTypeRewrite()) {
            IgnoreFunc(TEvRefreshCache);
            hFunc(TEvRetryBoard, Handle);
            hFunc(TEvStateStorage::TEvBoardInfo, Handle);
            // An update from the previous subscription can arrive after re-enabling the cache.
            hFunc(TEvStateStorage::TEvBoardInfoUpdate, Handle);
            cFunc(TEvents::TEvPoison::EventType, PassAway);
            hFunc(NHealthCheck::TEvSelfCheckResult, Handle);
            hFunc(NHealthCheck::TEvSelfCheckRequestProto, Handle);
            IgnoreFunc(NConsole::TEvConfigsDispatcher::TEvSetConfigSubscriptionResponse);
            hFunc(NConsole::TEvConsole::TEvConfigNotificationRequest, Handle);
            default: Y_ABORT("Unexpected event: %s", ev->ToString().c_str());
        }
    }

    STATEFN(StateActive) {
        switch (ev->GetTypeRewrite()) {
            cFunc(EvRefreshCache, RefreshCache);
            hFunc(NHealthCheck::TEvSelfCheckResult, Handle);
            hFunc(NHealthCheck::TEvSelfCheckRequestProto, Handle);
            hFunc(TEvRetryBoard, Handle);
            hFunc(TEvStateStorage::TEvBoardInfo, Handle);
            hFunc(TEvStateStorage::TEvBoardInfoUpdate, Handle);
            cFunc(TEvents::TEvPoison::EventType, PassAway);
            IgnoreFunc(NConsole::TEvConfigsDispatcher::TEvSetConfigSubscriptionResponse);
            hFunc(NConsole::TEvConsole::TEvConfigNotificationRequest, Handle);
            default: Y_ABORT("Unexpected event: %s", ev->ToString().c_str());
        }
    }

    STATEFN(StateInactive) {
        switch (ev->GetTypeRewrite()) {
            IgnoreFunc(TEvRefreshCache);
            hFunc(NHealthCheck::TEvSelfCheckResult, Handle);
            hFunc(NHealthCheck::TEvSelfCheckRequestProto, Handle);
            hFunc(TEvRetryBoard, Handle);
            hFunc(TEvStateStorage::TEvBoardInfo, Handle);
            hFunc(TEvStateStorage::TEvBoardInfoUpdate, Handle);
            cFunc(TEvents::TEvPoison::EventType, PassAway);
            IgnoreFunc(NConsole::TEvConfigsDispatcher::TEvSetConfigSubscriptionResponse);
            hFunc(NConsole::TEvConsole::TEvConfigNotificationRequest, Handle);
            default: Y_ABORT("Unexpected event: %s", ev->ToString().c_str());
        }
    }

    STATEFN(StateDisabled) {
        switch (ev->GetTypeRewrite()) {
            cFunc(TEvents::TEvPoison::EventType, PassAway);
            hFunc(NConsole::TEvConsole::TEvConfigNotificationRequest, Handle);
            // Ignore everything else
        }
    }
};

inline TActorId MakeDatabaseMetadataCacheId(ui32 nodeId) {
    return TActorId(nodeId, "METACACHE");
}

inline std::unique_ptr<IActor> CreateDatabaseMetadataCache(const TString& path, const ::NMonitoring::TDynamicCounterPtr& counters) {
    return std::unique_ptr<IActor>(new TDatabaseMetadataCache(path, counters));
}

inline std::optional<TActorId> ResolveActiveDatabaseMetadataCache(const TMap<TActorId, TEvStateStorage::TBoardInfoEntry>& infoEntries) {
    auto activeNode = TDatabaseMetadataCache::PickActiveNode(infoEntries);
    if (activeNode == 0) {
        return std::nullopt;
    }
    return MakeDatabaseMetadataCacheId(activeNode);
}

} // NKikimr
