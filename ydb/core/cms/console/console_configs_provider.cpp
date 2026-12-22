#include "console_configs_provider.h"
#include "util.h"
#include "http.h"

#include <ydb/core/actorlib_impl/long_timer.h>
#include <ydb/core/base/appdata.h>
#include <ydb/core/cms/console/validators/registry.h>
#include <ydb/core/mon/mon.h>

#include <ydb/library/actors/core/interconnect.h>
#include <ydb/library/yaml_config/yaml_config.h>

#include <util/stream/str.h>
#include <util/ysaveload.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::CMS_CONFIGS

namespace NKikimr::NConsole {

namespace {

class TTabletConfigSender : public TActorBootstrapped<TTabletConfigSender> {
private:
    using TBase = TActorBootstrapped<TTabletConfigSender>;

    TSubscription::TPtr Subscription;
    TActorId OwnerId;
    TActorId Pipe;
    TSchedulerCookieHolder TimeoutTimerCookieHolder;

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType()
    {
        return NKikimrServices::TActivity::CMS_CONFIGS_PROVIDER;
    }

    TTabletConfigSender(TSubscription::TPtr subscription, TActorId ownerId)
        : Subscription(subscription)
        , OwnerId(ownerId)
    {
    }

    void Die(const TActorContext &ctx) override
    {
        YDB_LOG_TRACE_CTX(ctx, "TTabletConfigSender Die",
            {"subscriptionId", Subscription->Id});

        if (Pipe)
            NTabletPipe::CloseClient(ctx, Pipe);
        TBase::Die(ctx);
    }

    void OnPipeDestroyed(const TActorContext &ctx)
    {
        if (Pipe) {
            NTabletPipe::CloseClient(ctx, Pipe);
            Pipe = TActorId();
        }

        SendNotifyRequest(ctx);
    }

    void OpenPipe(const TActorContext &ctx)
    {
        Y_ABORT_UNLESS(Subscription->Subscriber.TabletId);
        NTabletPipe::TClientConfig pipeConfig;
        pipeConfig.RetryPolicy = FastConnectRetryPolicy();
        auto pipe = NTabletPipe::CreateClient(ctx.SelfID, Subscription->Subscriber.TabletId, pipeConfig);
        Pipe = ctx.Register(pipe);
    }

    void SendNotifyRequest(const TActorContext &ctx)
    {
        if (!Pipe)
            OpenPipe(ctx);

        auto request = MakeHolder<TEvConsole::TEvConfigNotificationRequest>();
        request->Record.SetSubscriptionId(Subscription->Id);
        Subscription->CurrentConfigId.Serialize(*request->Record.MutableConfigId());
        request->Record.MutableConfig()->CopyFrom(Subscription->CurrentConfig);

        YDB_LOG_TRACE_CTX(ctx, "TTabletConfigSender Send",
            {"subscriptionId", Subscription->Id},
            {"ev", request->Record.ShortDebugString()});

        NTabletPipe::SendData(ctx, Pipe, request.Release(), Subscription->Cookie);
    }

    void Bootstrap(const TActorContext &ctx) {
        YDB_LOG_DEBUG_CTX(ctx, "TTabletConfigSender Bootstrap",
            {"subscriptionId", Subscription->Id});
        Become(&TThis::StateWork);

        SendNotifyRequest(ctx);

        TimeoutTimerCookieHolder.Reset(ISchedulerCookie::Make2Way());
        auto event = NActors::NewEvent<TConfigsProvider::TEvPrivate::TEvNotificationTimeout>(Subscription);
        CreateLongTimer(ctx, TDuration::Minutes(10),
                        IEventHandle::Create(SelfId(), SelfId(), event),
                        AppData(ctx)->SystemPoolId,
                        TimeoutTimerCookieHolder.Get());
    }

    void Handle(TEvConsole::TEvConfigNotificationResponse::TPtr& ev, const TActorContext& ctx) {
        ctx.Send(ev->Forward(OwnerId));
        Die(ctx);
    }

    void Handle(TEvents::TEvPoisonPill::TPtr &/*ev*/, const TActorContext &ctx)
    {
        YDB_LOG_DEBUG_CTX(ctx, "TTabletConfigSender die to poison pill",
            {"subscriptionId", Subscription->Id});
        ctx.Send(OwnerId, NActors::NewEvent<TConfigsProvider::TEvPrivate::TEvSenderDied>(Subscription));
        Die(ctx);
    }

    void Handle(TConfigsProvider::TEvPrivate::TEvNotificationTimeout::TPtr &/*ev*/, const TActorContext &ctx)
    {
        YDB_LOG_DEBUG_CTX(ctx, "TTabletConfigSender die to timeout",
            {"subscriptionId", Subscription->Id});
        ctx.Send(OwnerId, NActors::NewEvent<TConfigsProvider::TEvPrivate::TEvNotificationTimeout>(Subscription));
        Die(ctx);
    }

    void Handle(TEvTabletPipe::TEvClientConnected::TPtr& ev, const TActorContext& ctx) {
        YDB_LOG_DEBUG_CTX(ctx, "TTabletConfigSender connection status",
            {"subscriptionId", Subscription->Id},
            {"status", ((ev->Get()->Status == NKikimrProto::OK) ? "established" : "failed")});

        if (ev->Get()->Status != NKikimrProto::OK) {
            OnPipeDestroyed(ctx);
        }
    }

    void Handle(TEvTabletPipe::TEvClientDestroyed::TPtr& /*ev*/, const TActorContext& ctx) {
        YDB_LOG_DEBUG_CTX(ctx, "TTabletConfigSender TEvTabletPipe::TEvClientDestroyed",
            {"subscriptionId", Subscription->Id});

        OnPipeDestroyed(ctx);
    }

    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            HFunc(TEvConsole::TEvConfigNotificationResponse, Handle);
            HFunc(TEvents::TEvPoisonPill, Handle);
            HFunc(TConfigsProvider::TEvPrivate::TEvNotificationTimeout, Handle);
            HFunc(TEvTabletPipe::TEvClientConnected, Handle);
            HFunc(TEvTabletPipe::TEvClientDestroyed, Handle);

        default:
            Y_ABORT("unexpected event type: %" PRIx32 " event: %s",
                   ev->GetTypeRewrite(), ev->ToString().data());
            break;
        }
    }
};

class TServiceConfigSender : public TActorBootstrapped<TServiceConfigSender> {
private:
    using TBase = TActorBootstrapped<TServiceConfigSender>;

    TSubscription::TPtr Subscription;
    TActorId OwnerId;
    TDuration RetryInterval;
    TSchedulerCookieHolder TimeoutTimerCookieHolder;
    bool ScheduledRetry;

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType()
    {
        return NKikimrServices::TActivity::CMS_CONFIGS_PROVIDER;
    }

    TServiceConfigSender(TSubscription::TPtr subscription, TActorId ownerId)
        : Subscription(subscription)
        , OwnerId(ownerId)
        , RetryInterval(TDuration::Seconds(5))
        , ScheduledRetry(false)
    {
    }

    void Die(const TActorContext &ctx) override
    {
        YDB_LOG_TRACE_CTX(ctx, "TServiceConfigSender Die",
            {"subscriptionId", Subscription->Id});

        auto nodeId = Subscription->Subscriber.ServiceId.NodeId();
        ctx.Send(TActivationContext::InterconnectProxy(nodeId),
                 NActors::NewEvent<TEvents::TEvUnsubscribe>());
        TBase::Die(ctx);
    }

    void SendNotifyRequest(const TActorContext &ctx)
    {
        auto request = MakeHolder<TEvConsole::TEvConfigNotificationRequest>();
        request->Record.SetSubscriptionId(Subscription->Id);
        Subscription->CurrentConfigId.Serialize(*request->Record.MutableConfigId());
        request->Record.MutableConfig()->CopyFrom(Subscription->CurrentConfig);

        YDB_LOG_TRACE_CTX(ctx, "TServiceConfigSender Send",
            {"subscriptionId", Subscription->Id},
            {"ev", request->Record.ShortDebugString()});

        ctx.Send(Subscription->Subscriber.ServiceId, request.Release(),
                 IEventHandle::FlagTrackDelivery | IEventHandle::FlagSubscribeOnSession,
                 Subscription->Cookie);

        ScheduledRetry = false;
    }

    void Bootstrap(const TActorContext &ctx) {
        YDB_LOG_DEBUG_CTX(ctx, "TServiceConfigSender Bootstrap",
            {"subscriptionId", Subscription->Id});
        Become(&TThis::StateWork);

        SendNotifyRequest(ctx);

        TimeoutTimerCookieHolder.Reset(ISchedulerCookie::Make2Way());
        auto event = NActors::NewEvent<TConfigsProvider::TEvPrivate::TEvNotificationTimeout>(Subscription);
        CreateLongTimer(ctx, TDuration::Minutes(10),
                        IEventHandle::Create(SelfId(), SelfId(), event),
                        AppData(ctx)->SystemPoolId,
                        TimeoutTimerCookieHolder.Get());
    }

    void Handle(TEvConsole::TEvConfigNotificationResponse::TPtr& ev, const TActorContext& ctx) {
        ctx.Send(ev->Forward(OwnerId));
        Die(ctx);
    }

    void Handle(TEvents::TEvPoisonPill::TPtr &/*ev*/, const TActorContext &ctx)
    {
        YDB_LOG_DEBUG_CTX(ctx, "TServiceConfigSender die to poison pill",
            {"subscriptionId", Subscription->Id});
        ctx.Send(OwnerId, NActors::NewEvent<TConfigsProvider::TEvPrivate::TEvSenderDied>(Subscription));
        Die(ctx);
    }

    void Handle(TEvents::TEvUndelivered::TPtr &/*ev*/, const TActorContext &ctx)
    {
        RetryInterval += RetryInterval;
        RetryInterval = Min(RetryInterval, TDuration::Minutes(1));

        YDB_LOG_DEBUG_CTX(ctx, "TServiceConfigSender undelivered notification",
            {"subscriptionId", Subscription->Id},
            {"retryInterval", RetryInterval.Seconds()});

        if (!ScheduledRetry) {
            ctx.Schedule(RetryInterval, NActors::NewEvent<TEvents::TEvWakeup>());
            ScheduledRetry = true;
        }
    }

    void Handle(TEvInterconnect::TEvNodeDisconnected::TPtr &/*ev*/, const TActorContext &ctx)
    {
        RetryInterval += RetryInterval;
        RetryInterval = Min(RetryInterval, TDuration::Minutes(1));

        YDB_LOG_DEBUG_CTX(ctx, "TServiceConfigSender disconnected",
            {"subscriptionId", Subscription->Id},
            {"retryInterval", RetryInterval.Seconds()});

        if (!ScheduledRetry) {
            ctx.Schedule(RetryInterval, NActors::NewEvent<TEvents::TEvWakeup>());
            ScheduledRetry = true;
        }
    }

    void Handle(TConfigsProvider::TEvPrivate::TEvNotificationTimeout::TPtr &/*ev*/, const TActorContext &ctx)
    {
        YDB_LOG_DEBUG_CTX(ctx, "TServiceConfigSender die to timeout",
            {"subscriptionId", Subscription->Id});
        ctx.Send(OwnerId, NActors::NewEvent<TConfigsProvider::TEvPrivate::TEvNotificationTimeout>(Subscription));
        Die(ctx);
    }

    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            HFunc(TEvConsole::TEvConfigNotificationResponse, Handle);
            HFunc(TEvents::TEvPoisonPill, Handle);
            HFunc(TEvents::TEvUndelivered, Handle);
            CFunc(TEvents::TSystem::Wakeup, SendNotifyRequest);
            HFunc(TEvInterconnect::TEvNodeDisconnected, Handle);
            HFunc(TConfigsProvider::TEvPrivate::TEvNotificationTimeout, Handle);
            IgnoreFunc(TEvInterconnect::TEvNodeConnected);

        default:
            Y_ABORT("unexpected event type: %" PRIx32 " event: %s",
                   ev->GetTypeRewrite(), ev->ToString().data());
            break;
        }
    }
};

class TSubscriptionClientSender : public TActorBootstrapped<TSubscriptionClientSender> {
    using TBase = TActorBootstrapped<TSubscriptionClientSender>;

private:
    TInMemorySubscription::TPtr Subscription;
    TActorId OwnerId;

    ui64 NextOrder;

public:
    TSubscriptionClientSender(TInMemorySubscription::TPtr subscription, const TActorId &ownerId)
        : Subscription(subscription)
        , OwnerId(ownerId)
        , NextOrder(1)
    {
    }

    void Bootstrap(const TActorContext &ctx) {
        YDB_LOG_TRACE_CTX(ctx, "TSubscriptionClientSender send TEvConfigSubscriptionResponse",
            {"subscriber", Subscription->Subscriber});

        Send(Subscription->Subscriber, new TEvConsole::TEvConfigSubscriptionResponse(Subscription->Generation, Ydb::StatusIds::SUCCESS),
             IEventHandle::FlagTrackDelivery | IEventHandle::FlagSubscribeOnSession);
        Become(&TThis::StateWork);
    }

    STFUNC(StateWork) {
        TRACE_EVENT(NKikimrServices::CMS_CONFIGS);

        switch (ev->GetTypeRewrite()) {
            HFuncTraced(TEvConsole::TEvConfigSubscriptionNotification, Handle);
            HFuncTraced(TEvents::TEvPoisonPill, Handle);
            HFuncTraced(TEvents::TEvUndelivered, Handle);
            HFuncTraced(TEvents::TEvWakeup, Handle);
            HFuncTraced(TEvInterconnect::TEvNodeDisconnected, Handle);
            IgnoreFunc(TEvInterconnect::TEvNodeConnected);

            default:
                Y_ABORT("unexpected event type: %" PRIx32 " event: %s",
                       ev->GetTypeRewrite(), ev->ToString().data());
                break;
        }
    }

    void Handle(TEvents::TEvPoisonPill::TPtr &/*ev*/, const TActorContext &ctx)
    {
        YDB_LOG_DEBUG_CTX(ctx, "TSubscriptionClientSender received poison pill, will die",
            {"subscriber", Subscription->Subscriber});
        Die(ctx);
    }

    void Handle(TEvents::TEvUndelivered::TPtr &/*ev*/, const TActorContext &ctx)
    {
        YDB_LOG_DEBUG_CTX(ctx, "TSubscriptionClientSender received undelivered notification, will disconnect",
            {"subscriber", Subscription->Subscriber});

        Send(OwnerId, NActors::NewEvent<TConfigsProvider::TEvPrivate::TEvWorkerDisconnected>(Subscription));
        Die(ctx);
    }

    void Handle(TEvents::TEvWakeup::TPtr &/*ev*/, const TActorContext &ctx)
    {
        YDB_LOG_DEBUG_CTX(ctx, "TSubscriptionClientSender received wake up",
            {"subscriber", Subscription->Subscriber});
        Send(OwnerId, NActors::NewEvent<TConfigsProvider::TEvPrivate::TEvWorkerCoolDown>(Subscription));
    }

    void Handle(TEvInterconnect::TEvNodeDisconnected::TPtr &/*ev*/, const TActorContext &ctx)
    {
        YDB_LOG_DEBUG_CTX(ctx, "TSubscriptionClientSender received node disconnected notification, will disconnect",
            {"subscriber", Subscription->Subscriber});

        Send(OwnerId, NActors::NewEvent<TConfigsProvider::TEvPrivate::TEvWorkerDisconnected>(Subscription));
        Die(ctx);
    }

    void Handle(NConsole::TEvConsole::TEvConfigSubscriptionNotification::TPtr &ev, const TActorContext& ctx)
    {
        TAutoPtr<NConsole::TEvConsole::TEvConfigSubscriptionNotification> notification = ev->Release();
        notification.Get()->Record.SetOrder(NextOrder++);

        YDB_LOG_TRACE_CTX(ctx, "TSubscriptionClientSender send",
            {"subscriber", Subscription->Subscriber},
            {"ev", notification.Get()->Record.ShortDebugString()});

        const float mbytes = notification.Get()->GetCachedByteSize() / 1'000'000.f;
        Schedule(TDuration::MilliSeconds(100) * mbytes, NActors::NewEvent<TEvents::TEvWakeup>());
        Send(Subscription->Subscriber, notification.Release(), IEventHandle::FlagTrackDelivery | IEventHandle::FlagSubscribeOnSession);
    }

protected:
    void Die(const TActorContext &ctx) override {
        Send(TActivationContext::InterconnectProxy(Subscription->Subscriber.NodeId()), NActors::NewEvent<TEvents::TEvUnsubscribe>());

        TBase::Die(ctx);
    }
};

} // anonymous namespace

void TConfigsProvider::Bootstrap(const TActorContext &ctx)
{
    YDB_LOG_DEBUG_CTX(ctx, "TConfigsProvider::Bootstrap");

    NActors::TMon *mon = AppData()->Mon;
    if (mon) {
        NMonitoring::TIndexMonPage *actorsMonPage = mon->RegisterIndexPage("actors", "Actors");
        mon->RegisterActorPage(actorsMonPage, "console_configs_provider", "Console Configs Provider", false, TActivationContext::ActorSystem(), SelfId());
    }

    Become(&TThis::StateWork);
}

void TConfigsProvider::Die(const TActorContext &ctx)
{
    for (auto &it : InMemoryIndex.GetSubscriptions()) {
        Send(it.second->Subscriber, new TEvConsole::TEvConfigSubscriptionCanceled(it.second->Generation));
        Send(it.second->Worker, new TEvents::TEvPoisonPill());
    }

    TBase::Die(ctx);
}

void TConfigsProvider::ClearState()
{
    ClearNodeConfigCache();
    NodeConfigCacheRegistry.Reset();
    NodeConfigCacheValidatorStates.clear();
    ConfigIndex.Clear();
    SubscriptionIndex.Clear();
}

void TConfigsProvider::ClearNodeConfigCache()
{
    NodeConfigCache.Clear();
    *Counters.NodeConfigCacheBytes = 0;
    *Counters.NodeConfigCacheEntries = 0;
}

TConfigsProvider::TValidatorStates TConfigsProvider::GetValidatorStates(const TValidatorsRegistry::TPtr& registry)
{
    TValidatorStates states;
    if (registry) {
        for (const auto& [_, validator] : registry->GetValidators()) {
            states.emplace_back(validator, validator->GetState());
        }
    }
    return states;
}

void TConfigsProvider::ApplyConfigModifications(const TConfigModifications &modifications,
                                                const TActorContext &ctx)
{
    YDB_LOG_TRACE_CTX(ctx, "TConfigsProvider: applying config midifications");

    if (!modifications.IsEmpty()) {
        ClearNodeConfigCache();
    }

    TSubscriptionSet subscriptions;
    TInMemorySubscriptionSet inMemorySubscriptions;

    for (auto &[id, _] : modifications.RemovedItems) {
        auto item = ConfigIndex.GetItem(id);
        YDB_LOG_TRACE_CTX(ctx, "TConfigsProvider: remove",
            {"item", item->ToString()});
        ConfigIndex.RemoveItem(id);
        SubscriptionIndex.CollectAffectedSubscriptions(item->UsageScope, item->Kind, subscriptions);
        InMemoryIndex.CollectAffectedSubscriptions(item->UsageScope, item->Kind, inMemorySubscriptions);
    }
    for (auto &pr : modifications.ModifiedItems) {
        auto item = ConfigIndex.GetItem(pr.first);

        YDB_LOG_TRACE_CTX(ctx, "TConfigsProvider: remove modified",
            {"item", item->ToString()});
        ConfigIndex.RemoveItem(pr.first);

        YDB_LOG_TRACE_CTX(ctx, "TConfigsProvider: add modified",
            {"item", pr.second->ToString()});
        ConfigIndex.AddItem(pr.second);

        SubscriptionIndex.CollectAffectedSubscriptions(item->UsageScope, item->Kind, subscriptions);
        InMemoryIndex.CollectAffectedSubscriptions(item->UsageScope, item->Kind, inMemorySubscriptions);
        if (item->UsageScope != pr.second->UsageScope) {
            SubscriptionIndex.CollectAffectedSubscriptions(pr.second->UsageScope, item->Kind, subscriptions);
            InMemoryIndex.CollectAffectedSubscriptions(pr.second->UsageScope, item->Kind, inMemorySubscriptions);
        }
    }
    for (auto item : modifications.AddedItems) {
        YDB_LOG_TRACE_CTX(ctx, "TConfigsProvider: add new",
            {"item", item->ToString()});
        ConfigIndex.AddItem(item);
        SubscriptionIndex.CollectAffectedSubscriptions(item->UsageScope, item->Kind, subscriptions);
        InMemoryIndex.CollectAffectedSubscriptions(item->UsageScope, item->Kind, inMemorySubscriptions);
    }

    CheckSubscriptions(subscriptions, ctx);
    CheckSubscriptions(inMemorySubscriptions, ctx);
}

void TConfigsProvider::ApplySubscriptionModifications(const TSubscriptionModifications &modifications,
                                                      const TActorContext &ctx)
{
    YDB_LOG_TRACE_CTX(ctx, "TConfigsProvider: applying subscription midifications");

    TSubscriptionSet subscriptions;

    for (auto &id : modifications.RemovedSubscriptions) {
        auto subscription = SubscriptionIndex.GetSubscription(id);
        YDB_LOG_TRACE_CTX(ctx, "TConfigsProvider: remove subscription",
            {"subscription", subscription->ToString()});
        if (subscription->Worker) {
            ctx.Send(subscription->Worker, new TEvents::TEvPoisonPill);
            subscription->Worker = TActorId();
        }
        SubscriptionIndex.RemoveSubscription(id);
    }
    for (auto &subscription : modifications.AddedSubscriptions) {
        YDB_LOG_TRACE_CTX(ctx, "TConfigsProvider: add subscription",
            {"subscription", subscription->ToString()});
        SubscriptionIndex.AddSubscription(subscription);
        subscriptions.insert(subscription);
    }
    for (auto &pr : modifications.ModifiedLastProvided) {
        YDB_LOG_TRACE_CTX(ctx, "TConfigsProvider: update last provided config for subscription",
            {"subscriptionId", pr.first},
            {"lastProvidedConfig", pr.second});
        auto subscription = SubscriptionIndex.GetSubscription(pr.first);
        subscription->LastProvidedConfig = pr.second;
        subscriptions.insert(subscription);
    }
    for (auto &pr : modifications.ModifiedCookies) {
        YDB_LOG_TRACE_CTX(ctx, "TConfigsProvider: update cookie for subscription",
            {"subscriptionId", pr.first},
            {"cookie", pr.second});
        auto subscription = SubscriptionIndex.GetSubscription(pr.first);
        subscription->Cookie = pr.second;
        if (subscription->Worker) {
            ctx.Send(subscription->Worker, new TEvents::TEvPoisonPill);
            subscription->Worker = TActorId();
        }
        subscriptions.insert(subscription);
    }

    CheckSubscriptions(subscriptions, ctx);
}

void TConfigsProvider::CheckAllSubscriptions(const TActorContext &ctx)
{
    TSubscriptionSet subscriptions;
    for (auto &pr : SubscriptionIndex.GetSubscriptions())
        subscriptions.insert(pr.second);
    CheckSubscriptions(subscriptions, ctx);
}

void TConfigsProvider::CheckSubscriptions(const TSubscriptionSet &subscriptions,
                                          const TActorContext &ctx)
{
    for (auto &subscription : subscriptions)
        CheckSubscription(subscription, ctx);
}

void TConfigsProvider::CheckSubscriptions(const TInMemorySubscriptionSet &subscriptions,
                                          const TActorContext &ctx)
{
    for (auto &subscription : subscriptions)
        ScheduledUpdates[subscription->Subscriber] = EUpdate::All;
    ProcessScheduledUpdates(ctx);
}

void TConfigsProvider::ProcessScheduledUpdates(const TActorContext &ctx)
{
    while (!ScheduledUpdates.empty() && InflightUpdates.size() < MAX_INFLIGHT_UPDATES) {
        auto it = ScheduledUpdates.begin();
        if (auto subscription = InMemoryIndex.GetSubscription(it->first)) {
            switch (it->second) {
            case EUpdate::All:
                if (CheckSubscription(subscription, ctx)) {
                    InflightUpdates.insert(subscription->Subscriber);
                }
                break;
            case EUpdate::Yaml:
                if (UpdateConfig(subscription, ctx)) {
                    InflightUpdates.insert(subscription->Subscriber);
                }
                break;
            }
        }
        ScheduledUpdates.erase(it);
    }

    *Counters.ScheduledConfigUpdates = ScheduledUpdates.size();
    *Counters.InflightConfigUpdates = InflightUpdates.size();
}

void TConfigsProvider::RemoveSubscription(const TActorId& subscriber) {
    InMemoryIndex.RemoveSubscription(subscriber);
    ScheduledUpdates.erase(subscriber);
    InflightUpdates.erase(subscriber);
}

void TConfigsProvider::CheckSubscription(TSubscription::TPtr subscription,
                                         const TActorContext &ctx)
{
    YDB_LOG_TRACE_CTX(ctx, "TConfigsProvider: check if update is required for subscription",
        {"subscriptionId", subscription->Id});

    auto config = ConfigIndex.BuildConfig(subscription->NodeId, subscription->Host,
                                          subscription->Tenant, subscription->NodeType,
                                          subscription->ItemKinds);
    TConfigId configId;
    for (auto kind : subscription->ItemKinds) {
        auto it = config->ConfigItems.find(kind);
        if (it == config->ConfigItems.end())
            continue;

        for (auto &item : it->second)
            configId.ItemIds.push_back(std::make_pair(item->Id, item->Generation));
    }

    if (subscription->LastProvidedConfig == configId) {
        YDB_LOG_TRACE_CTX(ctx, "TConfigsProvider: no changes found for subscription",
            {"subscriptionId", subscription->Id});
        return;
    }

    if (configId != subscription->CurrentConfigId) {
        if (subscription->Worker) {
            YDB_LOG_TRACE_CTX(ctx, "TConfigsProvider: killing outdated worker for subscription",
                {"subscriptionId", subscription->Id});
            ctx.Send(subscription->Worker, new TEvents::TEvPoisonPill);
            return;
        }

        YDB_LOG_TRACE_CTX(ctx, "TConfigsProvider: new config found for subscription",
            {"subscriptionId", subscription->Id},
            {"configId", configId});

        subscription->CurrentConfigId = std::move(configId);
        subscription->CurrentConfig.Clear();
        config->ComputeConfig(subscription->CurrentConfig);
    }

    YDB_LOG_TRACE_CTX(ctx, "TConfigsProvider: create new worker to update config for subscription",
        {"subscriptionId", subscription->Id});

    IActor *worker;
    if (subscription->Subscriber.ServiceId)
        worker = new TServiceConfigSender(subscription, ctx.SelfID);
    else
        worker = new TTabletConfigSender(subscription, ctx.SelfID);
    subscription->Worker = ctx.RegisterWithSameMailbox(worker);
}

bool TConfigsProvider::CheckSubscription(TInMemorySubscription::TPtr subscription,
                                         const TActorContext &ctx)
{
    YDB_LOG_TRACE_CTX(ctx, "TConfigsProvider: check if update is required for volatile subscription",
        {"subscriber", subscription->Subscriber},
        {"generation", subscription->Generation});

    auto config = ConfigIndex.BuildConfig(subscription->NodeId, subscription->Host,
                                          subscription->Tenant, subscription->NodeType,
                                          subscription->ItemKinds);

    THashMap<ui32, TConfigId> currKindIdMap;
    THashMap<ui32, TConfigId> prevKindIdMap;

    for (auto kind : subscription->ItemKinds) {
        auto it = config->ConfigItems.find(kind);
        if (it != config->ConfigItems.end()) {
            auto &id = currKindIdMap[kind];
            for (auto &item : it->second) {
                if (item->MergeStrategy == NKikimrConsole::TConfigItem::OVERWRITE)
                    id.ItemIds.clear();
                id.ItemIds.push_back(std::make_pair(item->Id, item->Generation));
            }
        }
    }
    for (auto &item : subscription->LastProvided.GetItems()) {
        auto &id = prevKindIdMap[item.kind()];
        id.ItemIds.push_back(std::make_pair(item.GetId(), item.GetGeneration()));
    }

    THashSet<ui32> affectedKinds;
    NKikimrConfig::TConfigVersion version;

    for (auto &curr : currKindIdMap) {
        auto prev = prevKindIdMap.find(curr.first);

        if (prev == prevKindIdMap.end() || curr.second != prev->second) {
            // There are changes for the kind
            affectedKinds.insert(curr.first);
            for (auto &pr : curr.second.ItemIds) {
                auto itemId = version.AddItems();
                itemId->SetKind(curr.first);
                itemId->SetId(pr.first);
                itemId->SetGeneration(pr.second);
            }
        } else if (prev != prevKindIdMap.end()) {
            // There are no changes for the kind, lets just fill in current config ids
            for (auto &pr : curr.second.ItemIds) {
                auto itemId = version.AddItems();
                itemId->SetKind(curr.first);
                itemId->SetId(pr.first);
                itemId->SetGeneration(pr.second);
            }
        }

        if (prev != prevKindIdMap.end())
            prevKindIdMap.erase(prev);
    }

    for (auto &prev : prevKindIdMap) {
        // We already deleted all currently presented config kinds, so this one is definitely deleted
        affectedKinds.insert(prev.first);
    }

    bool yamlChanged = false;

    if (subscription->MainYamlConfigVersion != MainYamlConfigVersion) {
        yamlChanged = true;
    }

    yamlChanged |= VolatileYamlConfigHashes.size() != subscription->VolatileYamlConfigHashes.size();

    for (auto &[id, hash] : VolatileYamlConfigHashes) {
        if (auto it = subscription->VolatileYamlConfigHashes.find(id); it == subscription->VolatileYamlConfigHashes.end() || it->second != hash) {
            yamlChanged = true;
        }
    }

    if (affectedKinds.empty() && !yamlChanged && subscription->FirstUpdateSent) {
        YDB_LOG_TRACE_CTX(ctx, "TConfigsProvider: no changes found for subscription",
            {"subscriber", subscription->Subscriber},
            {"generation", subscription->Generation});
        return false;
    }

    YDB_LOG_TRACE_CTX(ctx, "TConfigsProvider: new config found for subscription",
        {"subscriber", subscription->Subscriber},
        {"generation", subscription->Generation},
        {"version", version.ShortDebugString()});

    subscription->LastProvided.Swap(&version);

    NKikimrConfig::TAppConfig appConfig;
    config->ComputeConfig(affectedKinds, appConfig, true);

    auto request = MakeHolder<TEvConsole::TEvConfigSubscriptionNotification>(
            subscription->Generation,
            std::move(appConfig),
            affectedKinds);

    if (subscription->MainYamlConfigVersion != MainYamlConfigVersion) {
        subscription->MainYamlConfigVersion = MainYamlConfigVersion;
        request->Record.SetMainYamlConfig(MainYamlConfig);
    } else {
        request->Record.SetMainYamlConfigNotChanged(true);
    }

    for (auto &[id, hash] : VolatileYamlConfigHashes) {
        auto *volatileConfig = request->Record.AddVolatileConfigs();
        volatileConfig->SetId(id);
        if (auto it = subscription->VolatileYamlConfigHashes.find(id); it != subscription->VolatileYamlConfigHashes.end() && it->second == hash) {
            volatileConfig->SetNotChanged(true);
        } else {
            volatileConfig->SetConfig(VolatileYamlConfigs[id]);
        }
    }

    subscription->VolatileYamlConfigHashes = VolatileYamlConfigHashes;

    if (auto it = DatabaseYamlConfigs.find(subscription->Tenant); it != DatabaseYamlConfigs.end()) {
        if (!subscription->DatabaseYamlConfigVersion || *subscription->DatabaseYamlConfigVersion != it->second.Version) {
            subscription->DatabaseYamlConfigVersion = it->second.Version;
            request->Record.SetDatabaseYamlConfig(it->second.Config);
        } else {
            request->Record.SetDatabaseYamlConfigNotChanged(true);
        }
    }

    ctx.Send(subscription->Worker, request.Release());
    subscription->FirstUpdateSent = true;

    return true;
}

void TConfigsProvider::DumpStateHTML(IOutputStream &os) const {
    HTML(os) {
        COLLAPSED_REF_CONTENT("yaml-config", "Yaml Config") {
            DIV_CLASS("tab-left") {
                TAG(TH5) {
                    os << "Presistent Config" << Endl;
                }
                PRE() {
                    os << MainYamlConfig;
                }
                for (auto &[id, config] : VolatileYamlConfigs) {
                    TAG(TH5) {
                        os << "Volatile Config #" << id << Endl;
                    }
                    PRE() {
                        os << config;
                    }
                }
            }
        }
        os << "<br/>" << Endl;
        COLLAPSED_REF_CONTENT("in-memory-subscription", "InMemorySubscriptions") {
            DIV_CLASS("tab-left") {
                PRE() {
                    for (auto &[_, s] : InMemoryIndex.GetSubscriptions()) {
                        os << "- Subscriber: " << s->Subscriber << Endl
                           << "  Generation: " << s->Generation << Endl
                           << "  NodeId: " << s->NodeId << Endl
                           << "  Host: " << s->Host << Endl
                           << "  Tenant: " << s->Tenant << Endl
                           << "  NodeType: " << s->NodeType << Endl
                           << "  ItemKinds: " << KindsToString(s->ItemKinds) << Endl
                           << "  ConfigVersions: " << s->LastProvided.ShortDebugString() << Endl
                           << "  ServeYaml: " << s->ServeYaml << Endl
                           << "  YamlApiVersion: " << s->YamlApiVersion << Endl
                           << "  YamlVersion: " << s->MainYamlConfigVersion << ".[";
                        bool first = true;
                        for (auto &[id, hash] : s->VolatileYamlConfigHashes) {
                            os << (first ? "" : ",") << id << "." << hash;
                            first = false;
                        }
                        os << "]" << Endl;
                    }
                }
            }
        }
    }
}

void TConfigsProvider::Handle(NMon::TEvHttpInfo::TPtr &ev)
{
    TStringStream str;
    str << NMonitoring::HTTPOKHTML;
    HTML(str) {
        NHttp::OutputStaticPart(str);
        DumpStateHTML(str);
    }

    Send(ev->Sender, NActors::NewEvent<NMon::TEvHttpInfoRes>(str.Str(), 0, NMon::IEvHttpInfoRes::EContentType::Custom));
}

void TConfigsProvider::Handle(TEvConsole::TEvConfigSubscriptionRequest::TPtr &ev, const TActorContext &ctx)
{
    auto subscriber = ev->Sender;
    auto &rec = ev->Get()->Record;

    auto existing = InMemoryIndex.GetSubscription(subscriber);
    if (existing) {
        if (existing->Generation >= rec.GetGeneration()) {
            YDB_LOG_DEBUG_CTX(ctx, "TConfigsProvider received stale subscription request",
                {"subscriber", subscriber},
                {"generation", rec.GetGeneration()});
            return;
        }

        RemoveSubscription(subscriber);
        Send(existing->Worker, new TEvents::TEvPoisonPill());
    }

    TInMemorySubscription::TPtr subscription = new TInMemorySubscription();

    subscription->Subscriber = subscriber;
    subscription->Generation = rec.GetGeneration();

    subscription->NodeId = rec.GetOptions().GetNodeId();
    subscription->Host = rec.GetOptions().GetHost();
    subscription->Tenant = rec.GetOptions().GetTenant();
    subscription->NodeType = rec.GetOptions().GetNodeType();

    subscription->ItemKinds.insert(rec.GetConfigItemKinds().begin(), rec.GetConfigItemKinds().end());
    subscription->LastProvided.CopyFrom(rec.GetKnownVersion());

    if (rec.HasServeYaml() && rec.GetServeYaml() && rec.HasYamlApiVersion() && rec.GetYamlApiVersion() == 1) {
        subscription->ServeYaml = rec.GetServeYaml();
        subscription->YamlApiVersion = rec.GetYamlApiVersion();
        subscription->MainYamlConfigVersion = rec.GetMainYamlVersion();
        // FIXME: store version to avoid resending
        // if (auto it = DatabaseYamlConfigs.find(rec.GetOptions().GetTenant()); it != DatabaseYamlConfigs.end()) {
        //     subscription->DatabaseYamlConfig = it->second.Config;
        // }
        for (auto &volatileConfigVersion : rec.GetVolatileYamlVersion()) {
            subscription->VolatileYamlConfigHashes[volatileConfigVersion.GetId()] = volatileConfigVersion.GetHash();
        }
    }

    InMemoryIndex.AddSubscription(subscription);

    YDB_LOG_DEBUG_CTX(ctx, "TConfigsProvider registered new subscription",
        {"subscriber", subscriber},
        {"generation", rec.GetGeneration()});

    subscription->Worker = RegisterWithSameMailbox(new TSubscriptionClientSender(subscription, SelfId()));

    ScheduledUpdates[subscription->Subscriber] = EUpdate::All;
    ProcessScheduledUpdates(ctx);
}

void TConfigsProvider::Handle(TEvConsole::TEvConfigSubscriptionCanceled::TPtr &ev, const TActorContext &ctx)
{
    auto subscriber = ev->Sender;
    auto &rec = ev->Get()->Record;

    auto subscription = InMemoryIndex.GetSubscription(subscriber);
    if (!subscription || subscription->Generation > rec.GetGeneration()) {
        YDB_LOG_DEBUG_CTX(ctx, "TConfigsProvider received stale subscription canceled request",
            {"subscriber", subscriber},
            {"generation", rec.GetGeneration()});
        return;
    }

    Y_ABORT_UNLESS(subscription->Worker);

    RemoveSubscription(subscriber);
    Send(subscription->Worker, new TEvents::TEvPoisonPill());
    ProcessScheduledUpdates(ctx);
}

void TConfigsProvider::Handle(TEvPrivate::TEvWorkerDisconnected::TPtr &ev, const TActorContext &ctx)
{
    auto subscription = ev->Get()->Subscription;
    auto existing = InMemoryIndex.GetSubscription(subscription->Subscriber);
    if (existing == subscription) {
        RemoveSubscription(subscription->Subscriber);

        Send(subscription->Subscriber, new TEvConsole::TEvConfigSubscriptionCanceled(subscription->Generation));

        YDB_LOG_DEBUG_CTX(ctx, "TConfigsProvider removed subscription (subscription worker died)",
            {"subscriber", subscription->Subscriber},
            {"generation", subscription->Generation});
    }

    ProcessScheduledUpdates(ctx);
}

void TConfigsProvider::Handle(TEvPrivate::TEvWorkerCoolDown::TPtr &ev, const TActorContext &ctx)
{
    auto subscription = ev->Get()->Subscription;
    auto existing = InMemoryIndex.GetSubscription(subscription->Subscriber);
    if (existing == subscription) {
        InflightUpdates.erase(subscription->Subscriber);
    }

    ProcessScheduledUpdates(ctx);
}

void TConfigsProvider::Handle(TEvConsole::TEvCheckConfigUpdatesRequest::TPtr &ev, const TActorContext &ctx)
{
    auto &rec = ev->Get()->Record;

    auto response = MakeHolder<TEvConsole::TEvCheckConfigUpdatesResponse>();
    response->Record.MutableStatus()->SetCode(Ydb::StatusIds::SUCCESS);

    THashSet<ui64> base;
    for (auto &baseItem : rec.GetBaseItemIds()) {
        auto item = ConfigIndex.GetItem(baseItem.GetId());
        if (item && item->Generation != baseItem.GetGeneration()) {
            auto &entry = *response->Record.AddUpdatedItems();
            entry.SetId(item->Id);
            entry.SetGeneration(item->Generation);
        } else if (!item) {
            response->Record.AddRemovedItems()->CopyFrom(baseItem);
        }

        base.insert(baseItem.GetId());
    }

    for (auto &pr : ConfigIndex.GetConfigItems()) {
        if (!base.contains(pr.first)) {
            auto &entry = *response->Record.AddAddedItems();
            entry.SetId(pr.first);
            entry.SetGeneration(pr.second->Generation);
        }
    }

    YDB_LOG_TRACE_CTX(ctx, "Send",
        {"ev", response->Record.ShortDebugString()});

    ctx.Send(ev->Sender, response.Release(), 0, ev->Cookie);
}

void TConfigsProvider::Handle(TEvConsole::TEvGetConfigItemsRequest::TPtr &ev, const TActorContext &ctx)
{
    auto &rec = ev->Get()->Record;

    auto response = MakeHolder<TEvConsole::TEvGetConfigItemsResponse>();
    response->Record.MutableStatus()->SetCode(Ydb::StatusIds::SUCCESS);

    THashSet<ui32> kinds;
    for (auto &kind : rec.GetItemKinds())
        kinds.insert(kind);

    TConfigItems items;
    bool hasFilter = false;
    if (rec.ItemIdsSize()) {
        for (ui64 id : rec.GetItemIds()) {
            auto item = ConfigIndex.GetItem(id);
            if (item && (kinds.empty() || kinds.contains(item->Kind)))
                items.insert(item);
        }
        hasFilter = true;
    }
    if (rec.HasNodeFilter()) {
        if (rec.GetNodeFilter().NodesSize()) {
            for (ui32 nodeId : rec.GetNodeFilter().GetNodes())
                ConfigIndex.CollectItemsByNodeId(nodeId, kinds, items);
        } else {
            ConfigIndex.CollectItemsWithNodeIdScope(kinds, items);
        }
        hasFilter = true;
    }
    if (rec.HasHostFilter()) {
        if (rec.GetHostFilter().HostsSize()) {
            for (const TString &host : rec.GetHostFilter().GetHosts())
                ConfigIndex.CollectItemsByHost(host, kinds, items);
        } else {
            ConfigIndex.CollectItemsWithHostScope(kinds, items);
        }
        hasFilter = true;
    }
    if (rec.HasTenantFilter()) {
        if (rec.GetTenantFilter().TenantsSize()) {
            for (const TString &tenant : rec.GetTenantFilter().GetTenants())
                ConfigIndex.CollectItemsByTenant(tenant, kinds, items);
        } else {
            ConfigIndex.CollectItemsWithTenantScope(kinds, items);
        }
        hasFilter = true;
    }
    if (rec.HasNodeTypeFilter()) {
        if (rec.GetNodeTypeFilter().NodeTypesSize()) {
            for (const TString &nodeType : rec.GetNodeTypeFilter().GetNodeTypes())
                ConfigIndex.CollectItemsByNodeType(nodeType, kinds, items);
        } else {
            ConfigIndex.CollectItemsWithNodeTypeScope(kinds, items);
        }
        hasFilter = true;
    }
    if (rec.HasTenantAndNodeTypeFilter()) {
        if (rec.GetTenantAndNodeTypeFilter().TenantAndNodeTypesSize()) {
            for (auto &filter : rec.GetTenantAndNodeTypeFilter().GetTenantAndNodeTypes())
                ConfigIndex.CollectItemsByTenantAndNodeType(filter.GetTenant(),
                                                            filter.GetNodeType(),
                                                            kinds, items);
        } else {
            ConfigIndex.CollectItemsWithTenantAndNodeTypeScope(kinds, items);
        }
        hasFilter = true;
    }
    if (rec.UsageScopesSize()) {
        for (auto &usageScope : rec.GetUsageScopes())
            ConfigIndex.CollectItemsByScope(usageScope, kinds, items);
        hasFilter = true;
    }
    if (rec.HasCookieFilter()) {
        for (auto &cookie : rec.GetCookieFilter().GetCookies())
            ConfigIndex.CollectItemsByCookie(cookie, kinds, items);
        hasFilter = true;
    }
    if (!hasFilter) {
        for (auto &pr : ConfigIndex.GetConfigItems())
            if (kinds.empty() || kinds.contains(pr.second->Kind))
                items.insert(pr.second);
    }

    for (auto &item : items)
        item->Serialize(*response->Record.AddConfigItems());

    YDB_LOG_TRACE_CTX(ctx, "Send",
        {"ev", response->Record.ShortDebugString()});

    ctx.Send(ev->Sender, response.Release(), 0, ev->Cookie);
}

void TConfigsProvider::Handle(TEvConsole::TEvConfigNotificationResponse::TPtr &ev, const TActorContext &ctx)
{
    auto &rec = ev->Get()->Record;
    auto subscription = SubscriptionIndex.GetSubscription(rec.GetSubscriptionId());
    // Subscription was removed
    if (!subscription) {
        YDB_LOG_DEBUG_CTX(ctx, "Config notification response for missing subscription",
            {"subscriptionId", rec.GetSubscriptionId()});
        return;
    }
    // Service was restarted.
    if (ev->Cookie != subscription->Cookie) {
        YDB_LOG_DEBUG_CTX(ctx, "Config notification response cookie mismatch for subscription",
            {"subscriptionId", rec.GetSubscriptionId()});
        Y_ABORT_UNLESS(subscription->Subscriber.ServiceId);
        return;
    }
    // Actually it's possible cookie was changed in configs manager
    // and update is on its way. We ignore it here and update last
    // provided config anyway because cookie update always come with
    // last provided update.
    subscription->LastProvidedConfig.Load(rec.GetConfigId());
    subscription->Worker = TActorId();

    ctx.Send(ev->Forward(ConfigsManager));
}

void TConfigsProvider::Handle(TEvConsole::TEvGetConfigSubscriptionRequest::TPtr &ev, const TActorContext &ctx)
{
    ui64 id = ev->Get()->Record.GetSubscriptionId();
    auto resp = MakeHolder<TEvConsole::TEvGetConfigSubscriptionResponse>();
    auto subscription = SubscriptionIndex.GetSubscription(id);
    if (subscription) {
        resp->Record.MutableStatus()->SetCode(Ydb::StatusIds::SUCCESS);
        subscription->Serialize(*resp->Record.MutableSubscription());
    } else {
        resp->Record.MutableStatus()->SetCode(Ydb::StatusIds::NOT_FOUND);
        resp->Record.MutableSubscription()->SetId(id);
    }

    YDB_LOG_TRACE_CTX(ctx, "Send",
        {"ev", resp->Record.ShortDebugString()});

    ctx.Send(ev->Sender, resp.Release(), 0, ev->Cookie);
}

void TConfigsProvider::Handle(TEvConsole::TEvGetNodeConfigItemsRequest::TPtr &ev, const TActorContext &ctx)
{
    auto &rec = ev->Get()->Record;

    auto response = MakeHolder<TEvConsole::TEvGetNodeConfigItemsResponse>();
    response->Record.MutableStatus()->SetCode(Ydb::StatusIds::SUCCESS);

    THashSet<ui32> kinds;
    for (auto &kind : rec.GetItemKinds())
        kinds.insert(kind);

    TConfigItems items;
    ConfigIndex.CollectItemsForNode(rec.GetNode(), kinds, items);

    for (auto &item : items)
        item->Serialize(*response->Record.AddConfigItems());

    YDB_LOG_TRACE_CTX(ctx, "Send",
        {"ev", response->Record.ShortDebugString()});

    ctx.Send(ev->Sender, response.Release(), 0, ev->Cookie);
}

void TConfigsProvider::Handle(TEvConsole::TEvGetNodeConfigRequest::TPtr &ev, const TActorContext &ctx)
{
    auto &rec = ev->Get()->Record;

    THashSet<ui32> kinds;
    for (auto &kind : rec.GetItemKinds())
        kinds.insert(kind);

    auto config = ConfigIndex.GetNodeConfig(rec.GetNode(), kinds);
    const bool serveYaml = rec.HasServeYaml() && rec.GetServeYaml() &&
        rec.HasYamlApiVersion() && rec.GetYamlApiVersion() == 1;
    const bool hasDatabaseYaml = serveYaml && DatabaseYamlConfigs.contains(rec.GetNode().GetTenant());
    TString key;
    TStringOutput keyStream(key);
    Save(&keyStream, serveYaml);
    Save(&keyStream, hasDatabaseYaml);
    if (hasDatabaseYaml) {
        Save(&keyStream, rec.GetNode().GetTenant());
    }
    // Preserve kind boundaries and merge order, including the response's version order.
    for (const auto& [kind, items] : config->ConfigItems) {
        Save(&keyStream, kind);
        Save(&keyStream, items.size());
        for (const auto& item : items) {
            Save(&keyStream, item->Id);
            Save(&keyStream, item->Generation);
        }
    }

    auto registry = Config.EnableValidationOnNodeConfigRequest ? TValidatorsRegistry::Instance() : nullptr;
    auto validatorStates = GetValidatorStates(registry);
    if (registry != NodeConfigCacheRegistry || validatorStates != NodeConfigCacheValidatorStates) {
        ClearNodeConfigCache();
        NodeConfigCacheRegistry = registry;
        NodeConfigCacheValidatorStates = std::move(validatorStates);
    }

    if (auto it = NodeConfigCache.Find(key); it != NodeConfigCache.End()) {
        ++*Counters.NodeConfigCacheHits;
        YDB_LOG_TRACE_CTX(ctx, "Send cached node config");
        ctx.Send(IEventHandle::Create(TEvConsole::EvGetNodeConfigResponse, 0,
            ev->Sender, ctx.SelfID, it->Data, ev->Cookie));
        return;
    }
    ++*Counters.NodeConfigCacheMisses;

    auto response = MakeHolder<TEvConsole::TEvGetNodeConfigResponse>();
    response->Record.MutableStatus()->SetCode(Ydb::StatusIds::SUCCESS);
    config->ComputeConfig(*response->Record.MutableConfig(), true);

    if (registry) {
        TVector<Ydb::Issue::IssueMessage> issues;
        if (!registry->CheckConfig({}, response->Record.GetConfig(), issues)) {
            response->Record.ClearConfig();
            response->Record.MutableStatus()->SetCode(Ydb::StatusIds::PRECONDITION_FAILED);
            for (auto &issue : issues) {
                if (issue.severity() == NYql::TSeverityIds::S_ERROR
                    || issue.severity() == NYql::TSeverityIds::S_FATAL) {
                    response->Record.MutableStatus()
                        ->SetReason("Config validation failure: " + issue.message());
                    break;
                }
            }
        }
    }

    YDB_LOG_TRACE_CTX(ctx, "Send",
        {"ev", response->Record.ShortDebugString()});

    if (serveYaml) {
        response->Record.SetMainYamlConfig(MainYamlConfig);

        for (auto &[id, config] : VolatileYamlConfigs) {
            auto &item = *response->Record.AddVolatileConfigs();
            item.SetId(id);
            item.SetConfig(config);
        }

        if (auto it = DatabaseYamlConfigs.find(rec.GetNode().GetTenant()); it != DatabaseYamlConfigs.end()) {
            response->Record.SetDatabaseYamlConfig(it->second.Config);
        }
    }

    const size_t keySize = key.capacity() + sizeof(TCachedNodeConfig);
    const bool validatorsUnchanged = !registry ||
        (registry == TValidatorsRegistry::Instance() && GetValidatorStates(registry) == NodeConfigCacheValidatorStates);
    if (validatorsUnchanged && keySize < MAX_NODE_CONFIG_CACHE_BYTES &&
        response->CalculateSerializedSize() <= MAX_NODE_CONFIG_CACHE_BYTES - keySize) {
        TAllocChunkSerializer serializer;
        Y_ABORT_UNLESS(response->SerializeToArcadiaStream(&serializer));
        auto data = serializer.Release(response->CreateSerializationInfo(false));
        const size_t entrySize = keySize + data->GetSize();
        if (NodeConfigCache.Size() >= MAX_NODE_CONFIG_CACHE_ENTRIES) {
            NodeConfigCache.Erase(NodeConfigCache.FindOldest());
        }
        NodeConfigCache.Insert(std::move(key), TCachedNodeConfig{data, entrySize});
        *Counters.NodeConfigCacheBytes = NodeConfigCache.TotalSize();
        *Counters.NodeConfigCacheEntries = NodeConfigCache.Size();
        ctx.Send(IEventHandle::Create(TEvConsole::EvGetNodeConfigResponse, 0,
            ev->Sender, ctx.SelfID, std::move(data), ev->Cookie));
    } else {
        ctx.Send(ev->Sender, response.Release(), 0, ev->Cookie);
    }
}

void TConfigsProvider::Handle(TEvConsole::TEvListConfigSubscriptionsRequest::TPtr &ev, const TActorContext &ctx)
{
    auto &rec = ev->Get()->Record;

    auto response = MakeHolder<TEvConsole::TEvListConfigSubscriptionsResponse>();
    response->Record.MutableStatus()->SetCode(Ydb::StatusIds::SUCCESS);

    if (rec.HasSubscriber()) {
        TSubscriberId subscriber(rec.GetSubscriber());
        auto &subscriptions = SubscriptionIndex.GetSubscriptions(subscriber);
        for (auto subscription : subscriptions)
                subscription->Serialize(*response->Record.AddSubscriptions());
    } else {
        for (auto &pr : SubscriptionIndex.GetSubscriptions())
            pr.second->Serialize(*response->Record.AddSubscriptions());
    }

    YDB_LOG_TRACE_CTX(ctx, "Send",
        {"ev", response->Record.ShortDebugString()});

    ctx.Send(ev->Sender, response.Release(), 0, ev->Cookie);
}

void TConfigsProvider::Handle(TEvPrivate::TEvNotificationTimeout::TPtr &ev, const TActorContext &ctx)
{
    auto subscription = ev->Get()->Subscription;

    YDB_LOG_ERROR_CTX(ctx, "Couldn't deliver config notification for subscription",
        {"subscription", subscription->ToString()});

    // Subscription was removed
    if (!SubscriptionIndex.GetSubscription(subscription->Id)) {
        YDB_LOG_DEBUG_CTX(ctx, "Config notification timeout for missing subscription",
            {"subscriptionId", subscription->Id});
        return;
    }
    // Worker has changed.
    if (ev->Sender != subscription->Worker) {
        YDB_LOG_ERROR_CTX(ctx, "Config notification timeout from unexpected worker for subscription",
            {"subscriptionId", subscription->Id});
        return;
    }
    subscription->Worker = TActorId();
    CheckSubscription(subscription, ctx);
}

void TConfigsProvider::Handle(TEvPrivate::TEvSenderDied::TPtr &ev, const TActorContext &ctx)
{
    auto subscription = ev->Get()->Subscription;
    // Subscription was removed
    if (!SubscriptionIndex.GetSubscription(subscription->Id)) {
        YDB_LOG_DEBUG_CTX(ctx, "Config sender died for missing subscription",
            {"subscriptionId", subscription->Id});
        return;
    }
    // Worker has changed.
    if (ev->Sender != subscription->Worker) {
        YDB_LOG_ERROR_CTX(ctx, "Unexpected config sender died for subscription",
            {"subscriptionId", subscription->Id});
        return;
    }
    subscription->Worker = TActorId();
    CheckSubscription(subscription, ctx);
}

void TConfigsProvider::Handle(TEvPrivate::TEvSetConfig::TPtr &ev, const TActorContext &ctx)
{
    Y_UNUSED(ctx);
    ClearNodeConfigCache();
    Config = std::move(ev->Get()->Config);
}

void TConfigsProvider::Handle(TEvPrivate::TEvSetConfigs::TPtr &ev, const TActorContext &ctx)
{
    Y_UNUSED(ctx);
    ClearNodeConfigCache();
    Y_ABORT_UNLESS(ConfigIndex.IsEmpty());
    for (auto &pr : ev->Get()->ConfigItems)
        ConfigIndex.AddItem(pr.second);
    CheckAllSubscriptions(ctx);
}

void TConfigsProvider::Handle(TEvPrivate::TEvSetSubscriptions::TPtr &ev, const TActorContext &ctx)
{
    Y_UNUSED(ctx);
    Y_ABORT_UNLESS(SubscriptionIndex.IsEmpty());
    for (auto &pr : ev->Get()->Subscriptions)
        SubscriptionIndex.AddSubscription(pr.second);
    CheckAllSubscriptions(ctx);
}

void TConfigsProvider::Handle(TEvPrivate::TEvUpdateConfigs::TPtr &ev, const TActorContext &ctx)
{
    auto &event = ev->Get()->Event;
    if (event) {
        YDB_LOG_TRACE_CTX(ctx, "Send",
            {"ev", ev->ToString()});
        ctx.Send(event.Release());
    }

    ApplyConfigModifications(ev->Get()->Modifications, ctx);
}

void TConfigsProvider::Handle(TEvPrivate::TEvUpdateSubscriptions::TPtr &ev, const TActorContext &ctx)
{
    auto &event = ev->Get()->Event;
    if (event) {
        YDB_LOG_TRACE_CTX(ctx, "Send",
            {"ev", ev->ToString()});
        ctx.Send(event.Release());
    }

    ApplySubscriptionModifications(ev->Get()->Modifications, ctx);
}

void TConfigsProvider::Handle(TEvPrivate::TEvUpdateYamlConfig::TPtr &ev, const TActorContext &ctx) {
    ClearNodeConfigCache();
    DatabaseYamlConfigs = ev->Get()->DatabaseYamlConfigs;
    if (!ev->Get()->ChangedDatabase) {
        MainYamlConfig = ev->Get()->MainYamlConfig;
        VolatileYamlConfigs.clear();

        MainYamlConfigVersion = NYamlConfig::GetVersion(MainYamlConfig);
        VolatileYamlConfigHashes.clear();

        for (auto& [id, config] : ev->Get()->VolatileYamlConfigs) {
            auto doc = NFyaml::TDocument::Parse(config);
            // we strip it to provide old format for config dispatcher
            auto node = doc.Root().Map().at("selector_config");
            TString strippedConfig = "\n" + config.substr(node.BeginMark().InputPos, node.EndMark().InputPos - node.BeginMark().InputPos) + "\n";
            VolatileYamlConfigs[id] = strippedConfig;
            VolatileYamlConfigHashes[id] = THash<TString>()(strippedConfig);
        }

        for (auto &[_, subscription] : InMemoryIndex.GetSubscriptions()) {
            ScheduledUpdates.emplace(subscription->Subscriber, EUpdate::Yaml);
        }
    } else {
        const auto* subs = InMemoryIndex.GetSubscriptions(ev->Get()->ChangedDatabase);
        if (subs) {
            for (auto &subscription : *subs) {
                ScheduledUpdates.emplace(subscription->Subscriber, EUpdate::Yaml);
            }
        }
    }

    ProcessScheduledUpdates(ctx);
}

bool TConfigsProvider::UpdateConfig(TInMemorySubscription::TPtr subscription,
                                    const TActorContext &ctx)
{
    if (subscription->ServeYaml) {
        auto request = MakeHolder<TEvConsole::TEvConfigSubscriptionNotification>(
                subscription->Generation,
                NKikimrConfig::TAppConfig{},
                THashSet<ui32>{});

        if (subscription->MainYamlConfigVersion != MainYamlConfigVersion) {
            subscription->MainYamlConfigVersion = MainYamlConfigVersion;
            request->Record.SetMainYamlConfig(MainYamlConfig);
        } else {
            request->Record.SetMainYamlConfigNotChanged(true);
        }

        for (auto &[id, hash] : VolatileYamlConfigHashes) {
            auto *volatileConfig = request->Record.AddVolatileConfigs();
            volatileConfig->SetId(id);
            if (auto it = subscription->VolatileYamlConfigHashes.find(id); it != subscription->VolatileYamlConfigHashes.end() && it->second == hash) {
                volatileConfig->SetNotChanged(true);
            } else {
                volatileConfig->SetConfig(VolatileYamlConfigs[id]);
            }
        }

        subscription->VolatileYamlConfigHashes = VolatileYamlConfigHashes;

        if (auto it = DatabaseYamlConfigs.find(subscription->Tenant); it != DatabaseYamlConfigs.end()) {
            if (!subscription->DatabaseYamlConfigVersion || *subscription->DatabaseYamlConfigVersion != it->second.Version) {
                subscription->DatabaseYamlConfigVersion = it->second.Version;
                request->Record.SetDatabaseYamlConfig(it->second.Config);
            } else {
                request->Record.SetDatabaseYamlConfigNotChanged(true);
            }
        }

        ctx.Send(subscription->Worker, request.Release());
        return true;
    }

    return false;
}

} // namespace NKikimr::NConsole
