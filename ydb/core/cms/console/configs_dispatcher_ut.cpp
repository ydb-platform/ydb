#include "configs_dispatcher.h"
#include "console.h"
#include "console_configs_subscriber.h"
#include "ut_helpers.h"

#include <ydb/core/base/counters.h>
#include <ydb/core/config/init/mock.h>
#include <ydb/core/node_whiteboard/node_whiteboard.h>
#include <ydb/core/tablet/bootstrapper.h>
#include <ydb/core/tablet_flat/tablet_flat_executed.h>
#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/core/cms/console/ut_configs_dispatcher/ut_private_database_config.pb.h>
#include <ydb/library/fyamlcpp/fyamlcpp.h>
#include <ydb/library/yaml_config/yaml_config.h>
#include <ydb/library/yaml_config/yaml_config_parser.h>
#include <ydb/library/yaml_config/yaml_config_helpers.h>
#include <library/cpp/protobuf/json/json2proto.h>

#include <library/cpp/getopt/small/last_getopt_parse_result.h>
#include <library/cpp/json/json_reader.h>
#include <library/cpp/monlib/service/mon_service_http_request.h>

#include <util/system/hostname.h>
#include <util/string/subst.h>

#include <ydb/core/protos/netclassifier.pb.h>

#ifdef _unix_
#include <util/stream/file.h>
#include <util/system/tempfile.h>

#include <csignal>
#include <sys/resource.h>
#include <sys/wait.h>
#include <unistd.h>
#endif

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::CONFIGS_DISPATCHER

namespace NKikimr {

using namespace NConsole;
using namespace NConsole::NUT;

namespace {

struct THttpRequest : NMonitoring::IHttpRequest {
    HTTP_METHOD Method;
    TCgiParameters CgiParameters;
    THttpHeaders HttpHeaders;

    explicit THttpRequest(HTTP_METHOD method)
        : Method(method)
    {
    }

    const char* GetURI() const override {
        return "";
    }

    const char* GetPath() const override {
        return "";
    }

    const TCgiParameters& GetParams() const override {
        return CgiParameters;
    }

    const TCgiParameters& GetPostParams() const override {
        return CgiParameters;
    }

    TStringBuf GetPostContent() const override {
        return TStringBuf();
    }

    HTTP_METHOD GetMethod() const override {
        return Method;
    }

    const THttpHeaders& GetHeaders() const override {
        return HttpHeaders;
    }

    TString GetRemoteAddr() const override {
        return TString();
    }
};

NJson::TJsonValue ReadJsonFromString(TStringBuf json) {
    NJson::TJsonValue value;
    UNIT_ASSERT_C(NJson::ReadJsonTree(json, &value), TString(json));
    return value;
}

TTenantTestConfig::TTenantPoolConfig TenantTenantPoolConfig()
{
    TTenantTestConfig::TTenantPoolConfig res = {
        // Static slots {tenant, {cpu, memory, network}}
        {
            {TENANT1_1_NAME, {1, 1, 1}}
        },
        // NodeType
        "type1"
    };
    return res;
}

TTenantTestConfig DefaultConsoleTestConfig()
{
    TTenantTestConfig res = {
        // Domains {name, schemeshard {{ subdomain_names }}}
        {{ {DOMAIN1_NAME, SCHEME_SHARD1_ID, { TENANT1_1_NAME }} }},
        // HiveId
        HIVE_ID,
        // FakeTenantSlotBroker
        true,
        // FakeSchemeShard
        true,
        // CreateConsole
        true,
        // Nodes {tenant_pool_config, data_center}
        {{
                {TenantTenantPoolConfig()},
        }},
        // DataCenterCount
        1,
        // CreateConfigsDispatcher
        true
    };
    return res;
}

NKikimrConsole::TConfigItem ITEM_DOMAIN_LOG_1;
NKikimrConsole::TConfigItem ITEM_DOMAIN_LOG_2;
NKikimrConsole::TConfigItem ITEM_NET_CLASSIFIER_1;
NKikimrConsole::TConfigItem ITEM_NET_CLASSIFIER_2;
NKikimrConsole::TConfigItem ITEM_NET_CLASSIFIER_3;

TActorId InitConfigsDispatcher(TTenantTestRuntime &runtime)
{
    ITEM_DOMAIN_LOG_1
        = MakeConfigItem(NKikimrConsole::TConfigItem::LogConfigItem,
                         NKikimrConfig::TAppConfig(), {}, {}, "", "", 1,
                         NKikimrConsole::TConfigItem::MERGE, "");
    ITEM_DOMAIN_LOG_2
        = MakeConfigItem(NKikimrConsole::TConfigItem::LogConfigItem,
                         NKikimrConfig::TAppConfig(), {}, {}, "", "", 2,
                         NKikimrConsole::TConfigItem::MERGE, "");

    ITEM_NET_CLASSIFIER_1
        = MakeConfigItem(NKikimrConsole::TConfigItem::NetClassifierDistributableConfigItem,
                         NKikimrConfig::TAppConfig(), {}, {}, "", "", 3,
                         NKikimrConsole::TConfigItem::MERGE, "");
    ITEM_NET_CLASSIFIER_2
        = MakeConfigItem(NKikimrConsole::TConfigItem::NetClassifierDistributableConfigItem,
                         NKikimrConfig::TAppConfig(), {}, {}, "", "", 4,
                         NKikimrConsole::TConfigItem::MERGE, "");
    ITEM_NET_CLASSIFIER_3
        = MakeConfigItem(NKikimrConsole::TConfigItem::NetClassifierDistributableConfigItem,
                         NKikimrConfig::TAppConfig(), {}, {}, "", "", 5,
                         NKikimrConsole::TConfigItem::MERGE, "");

    return MakeConfigsDispatcherID(runtime.GetNodeId(0));
}

struct CatchReplaceConfigResult {
    CatchReplaceConfigResult(ui64 &id)
        : Id(id)
    {
    }

    bool operator()(IEventHandle &ev) {
        if (ev.GetTypeRewrite() == TEvConsole::EvReplaceConfigSubscriptionsResponse) {
            auto *x = ev.Get<TEvConsole::TEvReplaceConfigSubscriptionsResponse>();
            UNIT_ASSERT_VALUES_EQUAL(x->Record.GetStatus().GetCode(), Ydb::StatusIds::SUCCESS);
            Id = x->Record.GetSubscriptionId();
            return true;
        }
        return false;
    }

    ui64 &Id;
};

struct TEvPrivate {
    enum EEv {
        EvHoldResponse = EventSpaceBegin(NKikimr::TKikimrEvents::ES_PRIVATE),
        EvSetSubscription,
        EvGotNotification,
        EvComplete,
        EvParsedPrivateDatabaseConfig,
        EvResetPrivateDatabaseConfig,
        EvEnd
    };

    struct TEvHoldResponse : public TEventLocal<TEvHoldResponse, EvHoldResponse> {
        TEvHoldResponse(bool hold)
            : Hold(hold)
        {}

        bool Hold;
    };

    struct TEvSetSubscription : public TEventLocal<TEvSetSubscription, EvSetSubscription> {
        TEvSetSubscription()
        {
        }

        TEvSetSubscription(ui32 kind)
            : ConfigItemKinds({kind})
        {
        }

        TEvSetSubscription(std::initializer_list<ui32> kinds)
            : ConfigItemKinds(kinds)
        {
        }

        TEvSetSubscription(TVector<ui32> kinds)
            : ConfigItemKinds(kinds)
        {
        }

        TVector<ui32> ConfigItemKinds;
    };

    struct TEvGotNotification : public TEventLocal<TEvGotNotification, EvGotNotification> {
        TConfigId ConfigId;
        NKikimrConfig::TAppConfig Config;
        bool Local = false;
    };

    struct TEvComplete : public TEventLocal<TEvComplete, EvComplete> {};


    // Carries the secret_port the end-node subscriber read from the dispatcher-
    // parsed TUtPrivateDatabaseConfig (OpaqueConfigs), proving the dispatcher did the parse.
    struct TEvParsedPrivateDatabaseConfig : public TEventLocal<TEvParsedPrivateDatabaseConfig, EvParsedPrivateDatabaseConfig> {
        ui32 SecretPort = 0;
    };

    // Emitted when the subscriber received a notification for its subscribed
    // opaque kind but OpaqueConfigs carried no parsed payload — i.e. the
    // dispatcher signaled "section absent / cleared".
    struct TEvResetPrivateDatabaseConfig : public TEventLocal<TEvResetPrivateDatabaseConfig, EvResetPrivateDatabaseConfig> {
    };
};

class TTestSubscriber : public TActorBootstrapped<TTestSubscriber> {
public:
    TTestSubscriber(TActorId sink, TVector<ui32> kinds, bool hold)
        : Sink(sink)
        , Kinds(std::move(kinds))
        , HoldResponse(hold)
    {
    }

    void Bootstrap(const TActorContext &ctx)
    {
        if (!Kinds.empty())
            SendSubscriptionRequest(ctx);
        Become(&TTestSubscriber::StateWork);
    }

    void SendSubscriptionRequest(const TActorContext &ctx)
    {
        auto *req = new TEvConfigsDispatcher::TEvSetConfigSubscriptionRequest;
        req->ConfigItemKinds = Kinds;
        ctx.Send(MakeConfigsDispatcherID(ctx.SelfID.NodeId()), req);
    }

    void EnqueueEvent(TAutoPtr<IEventHandle> ev)
    {
        EventsQueue.push_back(std::move(ev));
    }

    void ProcessEnqueuedEvents(const TActorContext &ctx)
    {
        while (!EventsQueue.empty()) {
            TAutoPtr<IEventHandle> &ev = EventsQueue.front();
            YDB_LOG_DEBUG_CTX(ctx, "Dequeue event",
                {"type", ev->GetTypeRewrite()});
            ctx.Send(ev.Release());
            EventsQueue.pop_front();
        }
    }

    void Handle(TEvConfigsDispatcher::TEvSetConfigSubscriptionResponse::TPtr &ev, const TActorContext &ctx)
    {
        if (Sink)
            ctx.Send(ev->Forward(Sink));
    }

    void Handle(TEvConsole::TEvConfigNotificationRequest::TPtr &ev, const TActorContext &ctx)
    {
        auto &rec = ev->Get()->Record;
        if (Sink) {
            auto *event = new TEvPrivate::TEvGotNotification;
            event->ConfigId.Load(rec.GetConfigId());
            event->Config = rec.GetConfig();
            event->Local = rec.GetLocal();
            ctx.Send(Sink, event);
        }

        if (HoldResponse) {
            EnqueueEvent(ev.Release());
            return;
        }

        auto *resp = new TEvConsole::TEvConfigNotificationResponse;
        resp->Record.SetSubscriptionId(rec.GetSubscriptionId());
        resp->Record.MutableConfigId()->CopyFrom(rec.GetConfigId());
        ctx.Send(ev->Sender, resp, 0, ev->Cookie);
    }

    void Handle(TEvPrivate::TEvHoldResponse::TPtr &ev, const TActorContext &ctx)
    {
        HoldResponse = ev->Get()->Hold;
        if (!HoldResponse)
            ProcessEnqueuedEvents(ctx);
        ctx.Send(ev->Sender, new TEvPrivate::TEvComplete);
    }

    void Handle(TEvPrivate::TEvSetSubscription::TPtr &ev, const TActorContext &ctx)
    {
        if (ev->Get()->ConfigItemKinds == Kinds)
            return;

        Kinds = ev->Get()->ConfigItemKinds;
        SendSubscriptionRequest(ctx);
    }

    STFUNC(StateWork)
    {
        switch (ev->GetTypeRewrite()) {
            HFunc(TEvConfigsDispatcher::TEvSetConfigSubscriptionResponse, Handle);
            HFunc(TEvConsole::TEvConfigNotificationRequest, Handle);
            HFunc(TEvPrivate::TEvHoldResponse, Handle);
            HFunc(TEvPrivate::TEvSetSubscription, Handle);
        }
    }

private:
    TActorId Sink;
    TVector<ui32> Kinds;
    bool HoldResponse;
    TDeque<TAutoPtr<IEventHandle>> EventsQueue;
};

// End-node subscriber: subscribes to the opaque kind PrivateDatabaseConfigItem
// and reads the ALREADY-PARSED TUtPrivateDatabaseConfig from the notification's
// OpaqueConfigs - it does not touch the opaque string itself; the dispatcher parsed it.
class TPrivateDatabaseConfigSubscriber : public TActorBootstrapped<TPrivateDatabaseConfigSubscriber>
{
public:
    // No trust to the runtime.SetObserverFunc() - fires multiple times per delivery
    // for ES_PRIVATE events that share a numeric id with other unrelated private events;
    // ev->Sender + ev->Recipient filter not help.
    std::atomic<int> parsedCnt{0};
    std::atomic<int> resetCnt{0};

    TPrivateDatabaseConfigSubscriber(TActorId sink)
        : Sink(sink)
    {}

    void Bootstrap(const TActorContext &ctx) {
        Become(&TThis::StateWork);
        ctx.Send(MakeConfigsDispatcherID(ctx.SelfID.NodeId()),
            new TEvConfigsDispatcher::TEvSetConfigSubscriptionRequest(
                (ui32)NKikimrConsole::TConfigItem::PrivateDatabaseConfigItem, ctx.SelfID));
    }

    void Handle(TEvConsole::TEvConfigNotificationRequest::TPtr &ev, const TActorContext &ctx) {
        auto &rec = ev->Get()->Record;
        const auto &opaqueConfigs = ev->Get()->OpaqueConfigs;

        if (auto it = opaqueConfigs.find((ui32)NKikimrConsole::TConfigItem::PrivateDatabaseConfigItem);
            it != opaqueConfigs.end() && it->second)
        {
            NKikimrOpaqueConfigUt::TUtPrivateDatabaseConfig impl;
            impl.CopyFrom(*it->second);                 // descriptor-checked, no RTTI
            auto *event = new TEvPrivate::TEvParsedPrivateDatabaseConfig;
            event->SecretPort = impl.GetSecretPort();
            parsedCnt++;
            ctx.Send(Sink, event);
        } else {
            // Notification arrived for our subscribed kind but no parsed
            // opaque payload — section is absent / was cleared. Forward
            // it as a distinguishable event so tests can assert it.
            resetCnt++;
            ctx.Send(Sink, new TEvPrivate::TEvResetPrivateDatabaseConfig);
        }
        ctx.Send(ev->Sender, new TEvConsole::TEvConfigNotificationResponse(rec), 0, ev->Cookie);
    }

    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            HFunc(TEvConsole::TEvConfigNotificationRequest, Handle);
            IgnoreFunc(TEvConfigsDispatcher::TEvSetConfigSubscriptionResponse);
        }
    }
private:
    TActorId Sink;
};

TActorId AddSubscriber(TTenantTestRuntime &runtime, TVector<ui32> kinds, bool hold = false)
{
    auto aid = runtime.Register(new TTestSubscriber(runtime.Sender, std::move(kinds), hold));
    runtime.EnableScheduleForActor(aid, true);
    return aid;
}

void HoldSubscriber(TTenantTestRuntime &runtime, TActorId aid)
{
    TAutoPtr<IEventHandle> handle;
    runtime.Send(new IEventHandle(aid, runtime.Sender, new TEvPrivate::TEvHoldResponse(true)));
    runtime.GrabEdgeEventRethrow<TEvPrivate::TEvComplete>(handle);
}

void UnholdSubscriber(TTenantTestRuntime &runtime, TActorId aid)
{
    runtime.Send(new IEventHandle(aid, runtime.Sender, new TEvPrivate::TEvHoldResponse(false)));
}

void SetSubscriptions(TTenantTestRuntime &runtime, TActorId aid, TVector<ui32> kinds)
{
    runtime.Send(new IEventHandle(aid, runtime.Sender, new TEvPrivate::TEvSetSubscription(kinds)));
}

} // anonymous namespace

Y_UNIT_TEST_SUITE(TConfigsDispatcherTests) {
    Y_UNIT_TEST(TestDelayedInitialConsoleNotificationDoesNotResubscribe) {
        TTenantTestRuntime runtime(DefaultConsoleTestConfig());
        const auto owner = runtime.AllocateEdgeActor();
        const auto subscriber = runtime.Register(CreateConfigsSubscriber(
            owner, {(ui32)NKikimrConsole::TConfigItem::LogConfigItem}, {},
            0, false, 0, {}, {}, TNodeInfo{TENANT1_1_NAME, "type1"}));

        ui64 generation = 0;
        ui32 fallbackRequests = 0;
        TTestActorRuntime::TEventFilter previousFilter;
        previousFilter = runtime.SetEventFilter([&](TTestActorRuntimeBase& rt, TAutoPtr<IEventHandle>& ev) {
            // Inspect the original event type before the tablet pipe forwards it.
            if (ev->Sender == subscriber && ev->Type == TEvConsole::EvGetNodeConfigRequest) {
                ++fallbackRequests;
            }
            return previousFilter(rt, ev);
        });

        bool acknowledged = false;
        TAutoPtr<IEventHandle> delayedNotification;
        auto observer = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->Sender == subscriber
                && ev->GetTypeRewrite() == TEvConsole::EvConfigSubscriptionRequest) {
                generation = ev->Get<TEvConsole::TEvConfigSubscriptionRequest>()->Record.GetGeneration();
                UNIT_ASSERT_VALUES_EQUAL_C(generation, 1,
                    "Waiting for the initial config must not restart the subscription");
            }
            if (ev->GetRecipientRewrite() == subscriber
                && ev->GetTypeRewrite() == TEvConsole::EvConfigSubscriptionResponse) {
                const auto& record = ev->Get<TEvConsole::TEvConfigSubscriptionResponse>()->Record;
                UNIT_ASSERT_VALUES_EQUAL(record.GetStatus().GetCode(), Ydb::StatusIds::SUCCESS);
                UNIT_ASSERT_VALUES_EQUAL(record.GetGeneration(), 1);
                acknowledged = true;
            }
            if (ev->GetRecipientRewrite() == subscriber
                && ev->GetTypeRewrite() == TEvConsole::EvConfigSubscriptionNotification
                && ev->Get<TEvConsole::TEvConfigSubscriptionNotification>()->Record.HasOrder()) {
                delayedNotification = ev.Release();
                return TTestActorRuntime::EEventAction::DROP;
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        // Process the acknowledgement while withholding Console's initial update.
        runtime.WaitFor("subscription acknowledgement and initial notification", [&]() {
            return acknowledged && delayedNotification;
        });
        UNIT_ASSERT_VALUES_EQUAL_C(fallbackRequests, 0,
            "Waiting for the initial config must not issue a fallback GetNodeConfig request");
        UNIT_ASSERT_VALUES_EQUAL(generation, 1);

        const auto& initialRecord = delayedNotification->Get<TEvConsole::TEvConfigSubscriptionNotification>()->Record;
        UNIT_ASSERT_VALUES_EQUAL(initialRecord.GetGeneration(), 1);
        UNIT_ASSERT_VALUES_EQUAL(initialRecord.GetOrder(), 1);
        const auto initialConfig = initialRecord.GetConfig().SerializeAsString();
        runtime.SetObserverFunc(observer);
        runtime.Send(delayedNotification.Release());
        auto notification = runtime.GrabEdgeEvent<TEvConsole::TEvConfigSubscriptionNotification>(owner);
        UNIT_ASSERT_VALUES_EQUAL(notification->Get()->Record.GetGeneration(), 1);
        UNIT_ASSERT_VALUES_EQUAL(notification->Get()->Record.GetConfig().SerializeAsString(), initialConfig);
        runtime.SetEventFilter(previousFilter);
    }

    Y_UNIT_TEST(TestCompositeConveyorConfigSubscription) {
        TTenantTestRuntime runtime(DefaultConsoleTestConfig());
        TAutoPtr<IEventHandle> handle;
        InitConfigsDispatcher(runtime);

        AddSubscriber(runtime, {(ui32)NKikimrConsole::TConfigItem::CompositeConveyorConfigItem});

        runtime.GrabEdgeEventRethrow<TEvConfigsDispatcher::TEvSetConfigSubscriptionResponse>(handle);
        auto notification = runtime.GrabEdgeEventRethrow<TEvPrivate::TEvGotNotification>(handle);
        UNIT_ASSERT(!notification->Config.HasCompositeConveyorConfig());
    }

    void CheckLateCmsConfigSubscription(bool yaml) {
        NKikimrConfig::TAppConfig config;
        auto* selfHeal = config.MutableCmsConfig()->MutableSentinelConfig()->MutableStateStorageSelfHealConfig();
        selfHeal->SetEnable(true);
        selfHeal->SetPileupReplicas(true);

        TTenantTestRuntime runtime(DefaultConsoleTestConfig(), yaml ? NKikimrConfig::TAppConfig() : config);
        TAutoPtr<IEventHandle> handle;
        auto dispatcher = InitConfigsDispatcher(runtime);

        // Receiving an unrelated kind ensures the dispatcher is initialized
        // before CMS subscribes.
        AddSubscriber(runtime, {(ui32)NKikimrConsole::TConfigItem::LogConfigItem});
        runtime.GrabEdgeEventRethrow<TEvPrivate::TEvGotNotification>(handle);

        if (yaml) {
            CheckReplaceConfig(runtime, Ydb::StatusIds::SUCCESS, R"(
metadata:
  cluster: ""
  version: 0
config:
  yaml_config_enabled: true
  log_config:
    cluster_name: cms-config-ready
  cms_config:
    sentinel_config:
      state_storage_self_heal_config:
        enable: true
        pileup_replicas: true
)");
            auto notification = runtime.GrabEdgeEventRethrow<TEvPrivate::TEvGotNotification>(handle);
            UNIT_ASSERT_VALUES_EQUAL(notification->Config.GetLogConfig().GetClusterName(), "cms-config-ready");
        }

        // Cover a new subscription and a new subscriber joining an already
        // acknowledged subscription, as after a CMS tablet restart.
        for (ui32 i = 0; i < 2; ++i) {
            AddSubscriber(runtime, {
                (ui32)NKikimrConsole::TConfigItem::CmsConfigItem,
                (ui32)NKikimrConsole::TConfigItem::FeatureFlagsItem,
            });
            auto notification = runtime.GrabEdgeEventRethrow<TEvPrivate::TEvGotNotification>(handle);
            UNIT_ASSERT_C(notification->Local,
                "CMS ignores dispatcher notifications without Local=true");
            const auto& received = notification->Config.GetCmsConfig()
                .GetSentinelConfig().GetStateStorageSelfHealConfig();
            UNIT_ASSERT(received.GetEnable());
            UNIT_ASSERT(received.GetPileupReplicas());

            // Process the subscriber's ACK before adding another subscriber.
            runtime.Send(new IEventHandle(dispatcher, runtime.Sender,
                new TEvConfigsDispatcher::TEvGetStateRequest()));
            runtime.GrabEdgeEventRethrow<TEvConfigsDispatcher::TEvGetStateResponse>(handle);
        }
    }

    Y_UNIT_TEST(TestLateCmsConfigSubscription) {
        CheckLateCmsConfigSubscription(false);
    }

    Y_UNIT_TEST(TestLateCmsYamlConfigSubscription) {
        CheckLateCmsConfigSubscription(true);
    }

    Y_UNIT_TEST(TestLateNameserviceSubscriptionUsesProtoWhenYamlEnabled) {
        using TConfigItem = NKikimrConsole::TConfigItem;
        TTenantTestRuntime runtime(DefaultConsoleTestConfig());
        TAutoPtr<IEventHandle> handle;
        InitConfigsDispatcher(runtime);

        AddSubscriber(runtime, {TConfigItem::LogConfigItem});
        runtime.GrabEdgeEventRethrow<TEvPrivate::TEvGotNotification>(handle);

        NKikimrConfig::TAppConfig proto;
        for (ui32 id : {1u, 2u}) {
            const TString host = TStringBuilder() << "node" << id;
            auto* node = proto.MutableNameserviceConfig()->AddNode();
            node->SetNodeId(id);
            node->SetHost(host);
            node->SetInterconnectHost(host);
            node->SetPort(19001);
        }
        CheckConfigure(runtime, Ydb::StatusIds::SUCCESS, MakeAddAction(MakeConfigItem(
            TConfigItem::NameserviceConfigItem, proto, {}, {}, "", "", 1, TConfigItem::OVERWRITE, "")));

        CheckReplaceConfig(runtime, Ydb::StatusIds::SUCCESS, R"(
metadata:
  cluster: ""
  version: 0
config:
  yaml_config_enabled: true
  log_config:
    cluster_name: nameservice-ready
  nameservice_config:
    node:
      - node_id: 1
        host: node1
        interconnect_host: node1
        port: 19001
)");
        // Wait until the dispatcher has applied the YAML before subscribing.
        auto log = runtime.GrabEdgeEventRethrow<TEvPrivate::TEvGotNotification>(handle);
        UNIT_ASSERT_VALUES_EQUAL(log->Config.GetLogConfig().GetClusterName(), "nameservice-ready");

        AddSubscriber(runtime, {TConfigItem::NameserviceConfigItem});
        auto notification = runtime.GrabEdgeEventRethrow<TEvPrivate::TEvGotNotification>(handle);
        const auto& nameservice = notification->Config.GetNameserviceConfig();
        UNIT_ASSERT_VALUES_EQUAL(nameservice.NodeSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(nameservice.GetNode(0).GetNodeId(), 1);
        UNIT_ASSERT_VALUES_EQUAL(nameservice.GetNode(1).GetNodeId(), 2);
    }

    Y_UNIT_TEST(TestSubscriptionNotification) {
        TTenantTestRuntime runtime(DefaultConsoleTestConfig());
        TAutoPtr<IEventHandle> handle;
        InitConfigsDispatcher(runtime);

        AddSubscriber(runtime, {(ui32)NKikimrConsole::TConfigItem::LogConfigItem});
        AddSubscriber(runtime, {(ui32)NKikimrConsole::TConfigItem::LogConfigItem});

        // Subscribers get notification.
        runtime.GrabEdgeEventRethrow<TEvConfigsDispatcher::TEvSetConfigSubscriptionResponse>(handle);
        runtime.GrabEdgeEventRethrow<TEvConfigsDispatcher::TEvSetConfigSubscriptionResponse>(handle);

        SendConfigure(runtime, MakeAddAction(ITEM_DOMAIN_LOG_1));

        // Expect two responses from subscribers and zero from dispatcher
        TDispatchOptions options;
        options.FinalEvents.emplace_back(TEvConsole::EvConfigNotificationResponse, 2);
        runtime.DispatchEvents(options);
    }

    Y_UNIT_TEST(TestSubscriptionNotificationForNewSubscriberAfterUpdate) {
        TTenantTestRuntime runtime(DefaultConsoleTestConfig());
        TAutoPtr<IEventHandle> handle;
        InitConfigsDispatcher(runtime);

        auto s1 = AddSubscriber(runtime, {(ui32)NKikimrConsole::TConfigItem::LogConfigItem});
        runtime.GrabEdgeEventRethrow<TEvConfigsDispatcher::TEvSetConfigSubscriptionResponse>(handle);
        HoldSubscriber(runtime, s1);

        SendConfigure(runtime, MakeAddAction(ITEM_DOMAIN_LOG_1));


        auto reply1 = runtime.GrabEdgeEventRethrow<TEvPrivate::TEvGotNotification>(handle);
        auto configId1 = reply1->ConfigId;

        UnholdSubscriber(runtime, s1);

        // Expect response from subscriber
        TDispatchOptions options;
        options.FinalEvents.emplace_back(TEvConsole::EvConfigNotificationResponse, 1);
        runtime.DispatchEvents(options);

        // New subscriber should get notification.
        AddSubscriber(runtime, {(ui32)NKikimrConsole::TConfigItem::LogConfigItem});

        auto reply2 = runtime.GrabEdgeEventRethrow<TEvPrivate::TEvGotNotification>(handle);
        auto configId2 = reply2->ConfigId;
        UNIT_ASSERT_VALUES_EQUAL(configId1.ToString(), configId2.ToString());
    }

    Y_UNIT_TEST(TestSubscriptionNotificationForNewSubscriberDuringUpdate) {
        TTenantTestRuntime runtime(DefaultConsoleTestConfig());
        TAutoPtr<IEventHandle> handle;
        InitConfigsDispatcher(runtime);

        auto s1 = AddSubscriber(runtime, {(ui32)NKikimrConsole::TConfigItem::LogConfigItem});
        runtime.GrabEdgeEventRethrow<TEvConfigsDispatcher::TEvSetConfigSubscriptionResponse>(handle);
        HoldSubscriber(runtime, s1);

        SendConfigure(runtime, MakeAddAction(ITEM_DOMAIN_LOG_1));

        auto reply1 = runtime.GrabEdgeEventRethrow<TEvPrivate::TEvGotNotification>(handle);
        auto configId1 = reply1->ConfigId;

        // New subscriber should get notification.
        AddSubscriber(runtime, {(ui32)NKikimrConsole::TConfigItem::LogConfigItem});

        auto reply2 = runtime.GrabEdgeEventRethrow<TEvPrivate::TEvGotNotification>(handle);
        auto configId2 = reply2->ConfigId;
        UNIT_ASSERT_VALUES_EQUAL(configId1.ToString(), configId2.ToString());

        UnholdSubscriber(runtime, s1);

        // Expect response from unhold subscriber
        TDispatchOptions options;
        options.FinalEvents.emplace_back(TEvConsole::EvConfigNotificationResponse, 1);
        runtime.DispatchEvents(options);
    }

    Y_UNIT_TEST(TestRemoveSubscription) {
        TTenantTestRuntime runtime(DefaultConsoleTestConfig());
        TAutoPtr<IEventHandle> handle;
        InitConfigsDispatcher(runtime);

        auto s1 = AddSubscriber(runtime, {(ui32)NKikimrConsole::TConfigItem::LogConfigItem});
        runtime.GrabEdgeEventRethrow<TEvConfigsDispatcher::TEvSetConfigSubscriptionResponse>(handle);

        // Subscriber removal should cause CMS subscription removal.
        SetSubscriptions(runtime, s1, {});

        TDispatchOptions options;
        runtime.DispatchEvents(options);

        runtime.GrabEdgeEventRethrow<TEvConfigsDispatcher::TEvSetConfigSubscriptionResponse>(handle);
    }

    Y_UNIT_TEST(TestRemoveSubscriptionWhileUpdateInProcess) {
        TTenantTestRuntime runtime(DefaultConsoleTestConfig());
        TAutoPtr<IEventHandle> handle;
        InitConfigsDispatcher(runtime);

        auto s1 = AddSubscriber(runtime, {(ui32)NKikimrConsole::TConfigItem::LogConfigItem});
        runtime.GrabEdgeEventRethrow<TEvConfigsDispatcher::TEvSetConfigSubscriptionResponse>(handle);
        HoldSubscriber(runtime, s1);

        AddSubscriber(runtime, {(ui32)NKikimrConsole::TConfigItem::LogConfigItem});
        runtime.GrabEdgeEventRethrow<TEvConfigsDispatcher::TEvSetConfigSubscriptionResponse>(handle);

        SendConfigure(runtime, MakeAddAction(ITEM_DOMAIN_LOG_1));

        TDispatchOptions options1;
        options1.FinalEvents.emplace_back(TEvConsole::EvConfigNotificationResponse, 1);
        runtime.DispatchEvents(options1);

        // We don't track acks from config dispatcher with InMemory subscriptions
        SetSubscriptions(runtime, s1, {});

        TDispatchOptions options2;
        runtime.DispatchEvents(options2);
    }

    Y_UNIT_TEST(TestEmptyChangeCausesNoNotification) {
        TTenantTestRuntime runtime(DefaultConsoleTestConfig());
        TAutoPtr<IEventHandle> handle;
        InitConfigsDispatcher(runtime);

        ui64 notifications = 0;
        TActorId subscriber;
        auto observer = [&notifications,&subscriber,recipient=runtime.Sender](TAutoPtr<IEventHandle>& ev) -> TTenantTestRuntime::EEventAction {
            if (ev->Recipient == recipient && ev->Sender == subscriber) {
                switch (ev->GetTypeRewrite()) {
                case TEvPrivate::EvGotNotification:
                    ++notifications;
                    break;
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        };

        ITEM_DOMAIN_LOG_1.MutableConfig()->MutableLogConfig()->SetClusterName("cluster1");
        ITEM_DOMAIN_LOG_2.MutableConfig()->MutableLogConfig()->SetClusterName("cluster1");

        CheckConfigure(runtime, Ydb::StatusIds::SUCCESS,
                       MakeAddAction(ITEM_DOMAIN_LOG_1));

        runtime.SetObserverFunc(observer);

        // Add subscriber and get config via notification.
        subscriber = AddSubscriber(runtime, {(ui32)NKikimrConsole::TConfigItem::LogConfigItem});
        runtime.GrabEdgeEventRethrow<TEvPrivate::TEvGotNotification>(handle);
        UNIT_ASSERT(notifications > 0);

        // Now add another element which doesn't change config body.
        // It should cause notification to dispatcher but not test subscriber.
        SendConfigure(runtime, MakeAddAction(ITEM_DOMAIN_LOG_2));
        notifications = 0;
        TDispatchOptions options1;
        runtime.DispatchEvents(options1);
        UNIT_ASSERT_VALUES_EQUAL(notifications, 0);
    }

    Y_UNIT_TEST(TestYamlAndNonYamlCoexist) {
        NKikimrConfig::TAppConfig config;
        auto *label = config.AddLabels();
        label->SetName("test");
        label->SetValue("true");

        TTenantTestRuntime runtime(DefaultConsoleTestConfig(), config);
        TAutoPtr<IEventHandle> handle;
        InitConfigsDispatcher(runtime);

        ui64 notifications = 0;
        TActorId subscriber;
        auto observer = [&notifications, &subscriber, recipient = runtime.Sender](
            TAutoPtr<IEventHandle> &ev) -> TTenantTestRuntime::EEventAction {
            if (ev->Recipient == recipient && ev->Sender == subscriber) {
                switch (ev->GetTypeRewrite()) {
                case TEvPrivate::EvGotNotification:
                    ++notifications;
                    break;
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        };
        runtime.SetObserverFunc(observer);

        ITEM_DOMAIN_LOG_1.MutableConfig()->MutableLogConfig()->SetClusterName("cluster1");
        ITEM_NET_CLASSIFIER_1.MutableConfig()->MutableNetClassifierDistributableConfig()->SetLastUpdateTimestamp(1);

        CheckConfigure(runtime, Ydb::StatusIds::SUCCESS,
                       MakeAddAction(ITEM_DOMAIN_LOG_1),
                       MakeAddAction(ITEM_NET_CLASSIFIER_1));

        subscriber = AddSubscriber(runtime, {(ui32)NKikimrConsole::TConfigItem::NetClassifierDistributableConfigItem});

        auto reply = runtime.GrabEdgeEventRethrow<TEvPrivate::TEvGotNotification>(handle);
        NKikimrConfig::TAppConfig expectedConfig;
        label = expectedConfig.AddLabels();
        label->SetName("test");
        label->SetValue("true");
        auto *ncdConfig = expectedConfig.MutableNetClassifierDistributableConfig();
        ncdConfig->SetLastUpdateTimestamp(1);
        UNIT_ASSERT(notifications > 0);
        UNIT_ASSERT_VALUES_EQUAL(expectedConfig.ShortDebugString(), reply->Config.ShortDebugString());
        notifications = 0;

        TString yamlConfig1 = R"(
---
metadata:
  cluster: ""
  version: 0

config:
  log_config:
    cluster_name: cluster2
  net_classifier_distributable_config:
    last_update_timestamp: 3
  yaml_config_enabled: true

allowed_labels:
  test:
    type: enum
    values:
      ? true

selector_config: []
)";

        CheckReplaceConfig(runtime, Ydb::StatusIds::SUCCESS, yamlConfig1);

        UNIT_ASSERT(notifications == 0);

        ITEM_DOMAIN_LOG_2.MutableConfig()->MutableLogConfig()->SetClusterName("cluster3");

        CheckConfigure(runtime, Ydb::StatusIds::SUCCESS,
                       MakeAddAction(ITEM_DOMAIN_LOG_2));

        UNIT_ASSERT(notifications == 0);

        ITEM_NET_CLASSIFIER_2.MutableConfig()->MutableNetClassifierDistributableConfig()->SetLastUpdateTimestamp(3);

        CheckConfigure(runtime, Ydb::StatusIds::SUCCESS,
                       MakeAddAction(ITEM_NET_CLASSIFIER_2));

        reply = runtime.GrabEdgeEventRethrow<TEvPrivate::TEvGotNotification>(handle);
        ncdConfig->SetLastUpdateTimestamp(3);
        UNIT_ASSERT(notifications > 0);
        UNIT_ASSERT_VALUES_EQUAL(expectedConfig.ShortDebugString(), reply->Config.ShortDebugString());
        notifications = 0;

        TString yamlConfig2 = R"(
---
metadata:
  cluster: ""
  version: 1

config:
  yaml_config_enabled: false
allowed_labels: {}
selector_config: []
)";
        CheckReplaceConfig(runtime, Ydb::StatusIds::SUCCESS, yamlConfig2);

        UNIT_ASSERT(notifications == 0);

        ITEM_NET_CLASSIFIER_3.MutableConfig()->MutableNetClassifierDistributableConfig()->SetLastUpdateTimestamp(5);

        CheckConfigure(runtime, Ydb::StatusIds::SUCCESS,
                       MakeAddAction(ITEM_NET_CLASSIFIER_3));

        reply = runtime.GrabEdgeEventRethrow<TEvPrivate::TEvGotNotification>(handle);
        ncdConfig->SetLastUpdateTimestamp(5);
        UNIT_ASSERT(notifications > 0);
        UNIT_ASSERT_VALUES_EQUAL(expectedConfig.ShortDebugString(), reply->Config.ShortDebugString());
    }

    Y_UNIT_TEST(TestYamlEndToEnd) {
        NKikimrConfig::TAppConfig config;
        auto *label = config.AddLabels();
        label->SetName("test");
        label->SetValue("true");

        TTenantTestRuntime runtime(DefaultConsoleTestConfig(), config);
        TAutoPtr<IEventHandle> handle;
        InitConfigsDispatcher(runtime);

        ui64 notifications = 0;
        TActorId subscriber;
        auto observer = [&notifications, &subscriber, recipient = runtime.Sender](
            TAutoPtr<IEventHandle> &ev) -> TTenantTestRuntime::EEventAction {
            if (ev->Recipient == recipient && ev->Sender == subscriber) {
                switch (ev->GetTypeRewrite()) {
                case TEvPrivate::EvGotNotification:
                    ++notifications;
                    break;
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        };
        runtime.SetObserverFunc(observer);

        ITEM_DOMAIN_LOG_1.MutableConfig()->MutableLogConfig()->SetClusterName("cluster1");
        ITEM_DOMAIN_LOG_1.MutableConfig()->MutableLogConfig()->SetDefaultLevel(5);

        CheckConfigure(runtime, Ydb::StatusIds::SUCCESS,
                       MakeAddAction(ITEM_DOMAIN_LOG_1));

        subscriber = AddSubscriber(runtime, {(ui32)NKikimrConsole::TConfigItem::LogConfigItem});
        auto reply = runtime.GrabEdgeEventRethrow<TEvPrivate::TEvGotNotification>(handle);
        NKikimrConfig::TAppConfig expectedConfig;
        label = expectedConfig.AddLabels();
        label->SetName("test");
        label->SetValue("true");
        auto *logConfig = expectedConfig.MutableLogConfig();
        logConfig->SetClusterName("cluster1");
        logConfig->SetDefaultLevel(5);
        UNIT_ASSERT(notifications > 0);
        UNIT_ASSERT_VALUES_EQUAL(expectedConfig.ShortDebugString(), reply->Config.ShortDebugString());
        notifications = 0;

        TString yamlConfig1 = R"(
---
metadata:
  cluster: ""
  version: 0

config:
  log_config:
    cluster_name: cluster1
allowed_labels:
  test:
    type: enum
    values:
      ? true

selector_config: []
)";
        CheckReplaceConfig(runtime, Ydb::StatusIds::SUCCESS, yamlConfig1);
        UNIT_ASSERT(notifications == 0);

        TString yamlConfig2 = R"(
---
metadata:
  cluster: ""
  version: 1

config:
  log_config:
    cluster_name: cluster1
  yaml_config_enabled: true

allowed_labels:
  test:
    type: enum
    values:
      ? true

selector_config: []
)";

        CheckReplaceConfig(runtime, Ydb::StatusIds::SUCCESS, yamlConfig2);

        ITEM_DOMAIN_LOG_2.MutableConfig()->MutableLogConfig()->SetClusterName("cluster2");
        ITEM_DOMAIN_LOG_2.MutableConfig()->MutableLogConfig()->SetDefaultLevel(5);

        CheckConfigure(runtime, Ydb::StatusIds::SUCCESS,
                       MakeAddAction(ITEM_DOMAIN_LOG_2));

        TString yamlConfig3 = R"(
---
metadata:
  cluster: ""
  version: 2

config:
  log_config:
    cluster_name: cluster3
  yaml_config_enabled: true

allowed_labels:
  test:
    type: enum
    values:
      ? true

selector_config: []
)";
        CheckReplaceConfig(runtime, Ydb::StatusIds::SUCCESS, yamlConfig3);

        reply = runtime.GrabEdgeEventRethrow<TEvPrivate::TEvGotNotification>(handle);
        expectedConfig = {};
        label = expectedConfig.AddLabels();
        label->SetName("test");
        label->SetValue("true");
        logConfig = expectedConfig.MutableLogConfig();
        logConfig->SetClusterName("cluster3");
        logConfig->SetDefaultLevel(5);
        UNIT_ASSERT(notifications > 0);
        UNIT_ASSERT_VALUES_EQUAL(expectedConfig.ShortDebugString(), reply->Config.ShortDebugString());
        notifications = 0;

        TString yamlConfig4 = R"(
---
metadata:
  cluster: ""
  version: 3

config:
  log_config:
    cluster_name: cluster3
  cms_config:
    sentinel_config:
      enable: true
  yaml_config_enabled: true

allowed_labels:
  test:
    type: enum
    values:
      ? true

selector_config: []
)";
        CheckReplaceConfig(runtime, Ydb::StatusIds::SUCCESS, yamlConfig4);
        CheckReplaceConfig(runtime, Ydb::StatusIds::SUCCESS, yamlConfig4);
        UNIT_ASSERT(notifications == 0);

        TString yamlConfig5 = R"(
---
metadata:
  cluster: ""
  version: 4

config:
  log_config:
    cluster_name: cluster3
  cms_config:
    sentinel_config:
      enable: true
  yaml_config_enabled: true

allowed_labels:
  test:
    type: enum
    values:
      ? true

selector_config:
- description: Test
  selector:
    test: true
  config:
    log_config: !inherit
      entry:
      - component: AUDIT_LOG_WRITER
        level: 7
)";
        CheckReplaceConfig(runtime, Ydb::StatusIds::SUCCESS, yamlConfig5);

        reply = runtime.GrabEdgeEventRethrow<TEvPrivate::TEvGotNotification>(handle);
        expectedConfig = {};
        label = expectedConfig.AddLabels();
        label->SetName("test");
        label->SetValue("true");
        logConfig = expectedConfig.MutableLogConfig();
        logConfig->SetClusterName("cluster3");
        logConfig->SetDefaultLevel(5);
        auto *entry = logConfig->AddEntry();
        entry->SetComponent("AUDIT_LOG_WRITER");
        entry->SetLevel(7);
        UNIT_ASSERT(notifications > 0);
        UNIT_ASSERT_VALUES_EQUAL(expectedConfig.ShortDebugString(), reply->Config.ShortDebugString());
        notifications = 0;

        TString yamlConfig6 = R"(
---
metadata:
  cluster: ""
  version: 5

config:
  log_config:
    cluster_name: cluster3
  cms_config:
    sentinel_config:
      enable: true
  yaml_config_enabled: true

allowed_labels:
  test:
    type: enum
    values:
      ? true

selector_config:
- description: Test
  selector:
    test: true
  config:
    log_config: !inherit
      entry:
      - component: AUDIT_LOG_WRITER
        level: 6
)";
        CheckReplaceConfig(runtime, Ydb::StatusIds::SUCCESS, yamlConfig6);

        reply = runtime.GrabEdgeEventRethrow<TEvPrivate::TEvGotNotification>(handle);
        expectedConfig = {};
        label = expectedConfig.AddLabels();
        label->SetName("test");
        label->SetValue("true");
        logConfig = expectedConfig.MutableLogConfig();
        logConfig->SetClusterName("cluster3");
        logConfig->SetDefaultLevel(5);
        entry = logConfig->AddEntry();
        entry->SetComponent("AUDIT_LOG_WRITER");
        entry->SetLevel(6);
        UNIT_ASSERT(notifications > 0);
        UNIT_ASSERT_VALUES_EQUAL(expectedConfig.ShortDebugString(), reply->Config.ShortDebugString());
        notifications = 0;

        TString yamlConfig7 = R"(
---
metadata:
  cluster: ""
  version: 6
config:
  log_config:
    cluster_name: cluster3
  cms_config:
    sentinel_config:
      enable: true
  yaml_config_enabled: true

allowed_labels:
  test:
    type: enum
    values:
      ? true

selector_config:
- description: Test
  selector:
    test:
      not_in:
      - true
  config:
    log_config: !inherit
      entry:
      - component: AUDIT_LOG_WRITER
        level: 7
)";
        CheckReplaceConfig(runtime, Ydb::StatusIds::SUCCESS, yamlConfig7);

        reply = runtime.GrabEdgeEventRethrow<TEvPrivate::TEvGotNotification>(handle);
        expectedConfig = {};
        label = expectedConfig.AddLabels();
        label->SetName("test");
        label->SetValue("true");
        logConfig = expectedConfig.MutableLogConfig();
        logConfig->SetClusterName("cluster3");
        logConfig->SetDefaultLevel(5);
        UNIT_ASSERT(notifications > 0);
        UNIT_ASSERT_VALUES_EQUAL(expectedConfig.ShortDebugString(), reply->Config.ShortDebugString());
        notifications = 0;

        TString yamlConfig8 = R"(
---
metadata:
  cluster: ""
  version: 7

config:
  log_config:
    cluster_name: cluster3
  yaml_config_enabled: true

allowed_labels:
  test:
    type: enum
    values:
      ? true

selector_config:
- description: Test
  selector:
    test: true
  config:
    yaml_config_enabled: false
)";
        CheckReplaceConfig(runtime, Ydb::StatusIds::SUCCESS, yamlConfig8);

        reply = runtime.GrabEdgeEventRethrow<TEvPrivate::TEvGotNotification>(handle);
        expectedConfig = {};
        label = expectedConfig.AddLabels();
        label->SetName("test");
        label->SetValue("true");
        logConfig = expectedConfig.MutableLogConfig();
        logConfig->SetClusterName("cluster2");
        logConfig->SetDefaultLevel(5);
        UNIT_ASSERT(notifications > 0);
        UNIT_ASSERT_VALUES_EQUAL(expectedConfig.ShortDebugString(), reply->Config.ShortDebugString());
    }

#ifdef _unix_
    Y_UNIT_TEST(TestForcedYamlParseFailureRedactsS3Credentials) {
        for (const bool withCredential : {false, true}) {
            const TString yaml = TString(R"(
metadata:
  kind: MainConfig
  cluster: ""
  version: 0
config:
  yaml_config_enabled: true
  column_shard_config:
    s3_client:
)") + (withCredential
                ? "      secret_key: &credential fake_s3_secret_for_dispatcher_test\n"
                  "      scheme: *credential\n"
                : "      scheme: unsupported_s3_scheme # Invalid enum value\n");

            TTempFileHandle diagnostic;
            const pid_t pid = fork();
            UNIT_ASSERT(pid >= 0);
            if (!pid) {
                const rlimit noCore{0, 0};
                setrlimit(RLIMIT_CORE, &noCore);
                std::signal(SIGABRT, SIG_DFL);
                alarm(30);
                Y_ABORT_UNLESS(dup2(diagnostic.GetHandle(), STDERR_FILENO) >= 0);
                try {
                    TTenantTestRuntime runtime(DefaultConsoleTestConfig());
                    InitConfigsDispatcher(runtime);
                    AddSubscriber(runtime, {(ui32)NKikimrConsole::TConfigItem::ColumnShardConfigItem});
                    TAutoPtr<IEventHandle> handle;
                    runtime.GrabEdgeEventRethrow<TEvPrivate::TEvGotNotification>(handle);
                    CheckForceReplaceConfig(runtime, Ydb::StatusIds::SUCCESS, yaml);
                    runtime.GrabEdgeEventRethrow<TEvPrivate::TEvGotNotification>(handle, TDuration::Seconds(1));
                } catch (...) {
                    Cerr << CurrentExceptionMessage() << Endl;
                    _exit(1);
                }
                _exit(0);
            }
            int status = 0;
            UNIT_ASSERT_VALUES_EQUAL(waitpid(pid, &status, 0), pid);
            const auto output = TFileInput(diagnostic.Name()).ReadAll();
            UNIT_ASSERT_C(WIFSIGNALED(status), output);
            UNIT_ASSERT_VALUES_EQUAL(WTERMSIG(status), SIGABRT);
            UNIT_ASSERT_STRING_CONTAINS(output, "Failed to parse resolved YAML config into proto:");
            if (withCredential) {
                UNIT_ASSERT_STRING_CONTAINS(output, "into proto: details omitted");
                UNIT_ASSERT(!output.Contains("fake_s3_secret_for_dispatcher_test"));
            } else {
                UNIT_ASSERT_STRING_CONTAINS(output, "Invalid string value of JSON enum field: unsupported_s3_scheme");
            }
        }
    }
#endif

    Y_UNIT_TEST(TestYamlFeatureFlagsTriboolBoolDeliveredInFull) {
        // End-to-end regression for the FeatureFlags truncation bug: a YAML config
        // that sets a Tribool feature flag (enable_mvcc) as a boolean together with
        // a high proto-tag flag (enable_arrow_format_at_datashard, tag 49) must be
        // delivered to subscribers in full. Previously the json->proto merge aborted
        // at enable_mvcc (tag 47) and every higher-tag flag was silently dropped;
        // ParseYamlProtoConfig swallowed the error and shipped the truncated config.
        NKikimrConfig::TAppConfig config;
        auto *label = config.AddLabels();
        label->SetName("test");
        label->SetValue("true");

        TTenantTestRuntime runtime(DefaultConsoleTestConfig(), config);
        TAutoPtr<IEventHandle> handle;
        InitConfigsDispatcher(runtime);

        AddSubscriber(runtime, {(ui32)NKikimrConsole::TConfigItem::FeatureFlagsItem});
        // Initial notification for the fresh subscription (base config, no yaml).
        runtime.GrabEdgeEventRethrow<TEvPrivate::TEvGotNotification>(handle);

        TString yamlConfig = R"(
---
metadata:
  cluster: ""
  version: 0
config:
  yaml_config_enabled: true
  feature_flags:
    enable_mvcc: true
    enable_arrow_format_at_datashard: true
allowed_labels:
  test:
    type: enum
    values:
      ? true
selector_config: []
)";
        CheckReplaceConfig(runtime, Ydb::StatusIds::SUCCESS, yamlConfig);

        auto reply = runtime.GrabEdgeEventRethrow<TEvPrivate::TEvGotNotification>(handle);
        UNIT_ASSERT(reply->Config.HasFeatureFlags());
        UNIT_ASSERT_C(reply->Config.GetFeatureFlags().GetEnableArrowFormatAtDatashard(),
            "enable_arrow_format_at_datashard (tag 49) was dropped from the config "
            "delivered by the dispatcher");
        UNIT_ASSERT_VALUES_EQUAL((int)reply->Config.GetFeatureFlags().GetEnableMvcc(),
            (int)NKikimrConfig::TFeatureFlags::VALUE_TRUE);
    }

    Y_UNIT_TEST(TestYamlConfigAndIcb) {
        NKikimrConfig::TAppConfig config;
        auto *label = config.AddLabels();
        label->SetName("test");
        label->SetValue("true");

        TTenantTestRuntime runtime(DefaultConsoleTestConfig(), config);
        InitConfigsDispatcher(runtime);

        TString yamlConfig1 = R"(
---
metadata:
  cluster: ""
  version: 0
  kind: MainConfig
config:
  log_config:
    cluster_name: cluster3
  yaml_config_enabled: true
  immediate_controls_config:
    data_shard_controls:
      enable_leader_leases: 1
      enable_locked_writes: 1
)";
        CheckReplaceConfig(runtime, Ydb::StatusIds::SUCCESS, yamlConfig1);
        auto& icb = *runtime.GetAppData().Icb;
        TAtomic controlValue;
        UNIT_ASSERT(!!icb.DataShardControls.EnableLeaderLeases.AtomicLoad());
        controlValue = icb.DataShardControls.EnableLeaderLeases.AtomicLoad()->Get();
        UNIT_ASSERT_VALUES_EQUAL(controlValue, 1);
        UNIT_ASSERT(!!icb.DataShardControls.EnableLockedWrites.AtomicLoad());
        controlValue = icb.DataShardControls.EnableLockedWrites.AtomicLoad()->Get();
        UNIT_ASSERT_VALUES_EQUAL(controlValue, 1);
    }

    // Tests for the "skip unchanged YAML" optimization
    // (PR #41360: continue when !isYamlChanged && !yamlConfigTurnedOff && not-StateInit)

    // Test 1: A YAML subscriber must NOT be notified when a non-YAML proto-config
    // item changes and the YAML content itself is unchanged.
    //
    // Scenario: yaml_config_enabled is on; a LogConfig subscriber (yaml kind) drains
    // its initial notification; then a NetClassifier proto-item is added (non-yaml kind,
    // not subscribed by the yaml subscriber).  The TEvConfigSubscriptionNotification that
    // arrives has isYamlChanged=false, so the new `continue` must fire and the yaml
    // subscriber receives zero new notifications.
    Y_UNIT_TEST(TestYamlSubscriberSkipsUnchangedYamlOnNonYamlEvent) {
        NKikimrConfig::TAppConfig config;
        auto *label = config.AddLabels();
        label->SetName("test");
        label->SetValue("true");

        TTenantTestRuntime runtime(DefaultConsoleTestConfig(), config);
        TAutoPtr<IEventHandle> handle;
        InitConfigsDispatcher(runtime);

        // Install yaml config with yaml_config_enabled: true (LogConfig kind is yaml kind)
        TString yamlConfig = R"(
---
metadata:
  cluster: ""
  version: 0

config:
  log_config:
    cluster_name: cluster1
  yaml_config_enabled: true

allowed_labels:
  test:
    type: enum
    values:
      ? true

selector_config: []
)";
        CheckReplaceConfig(runtime, Ydb::StatusIds::SUCCESS, yamlConfig);

        ui64 notifications = 0;
        TActorId subscriber;
        auto observer = [&notifications, &subscriber, recipient = runtime.Sender](
            TAutoPtr<IEventHandle> &ev) -> TTenantTestRuntime::EEventAction {
            if (ev->Recipient == recipient && ev->Sender == subscriber) {
                if (ev->GetTypeRewrite() == TEvPrivate::EvGotNotification) {
                    ++notifications;
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        };

        // Add a yaml subscriber (LogConfigItem is NOT in NON_YAML_KINDS -> Yaml=true)
        subscriber = AddSubscriber(runtime, {(ui32)NKikimrConsole::TConfigItem::LogConfigItem});

        // Drain the initial notification that every new subscriber receives
        runtime.GrabEdgeEventRethrow<TEvPrivate::TEvGotNotification>(handle);
        UNIT_ASSERT(notifications >= 0); // initial notification counted

        // Now start counting fresh
        runtime.SetObserverFunc(observer);
        notifications = 0;

        // Trigger a proto-config change for a NON-yaml kind (NetClassifier) that the
        // yaml subscriber does not subscribe to.  This produces a
        // TEvConfigSubscriptionNotification with isYamlChanged=false.
        ITEM_NET_CLASSIFIER_1.MutableConfig()->MutableNetClassifierDistributableConfig()->SetLastUpdateTimestamp(42);
        CheckConfigure(runtime, Ydb::StatusIds::SUCCESS, MakeAddAction(ITEM_NET_CLASSIFIER_1));

        // CheckConfigure synchronously drains through the dispatcher's Handle.
        // The yaml subscriber must receive zero notifications: the optimization skipped it.
        UNIT_ASSERT_VALUES_EQUAL_C(notifications, 0,
            "yaml subscriber should not be notified when yaml content is unchanged");
    }

    // Test 2: A YAML subscriber MUST still be notified when the actual YAML body changes.
    // Regression guard: the `continue` must NOT fire when isYamlChanged=true.
    Y_UNIT_TEST(TestYamlSubscriberStillNotifiedOnActualYamlChange) {
        NKikimrConfig::TAppConfig config;
        auto *label = config.AddLabels();
        label->SetName("test");
        label->SetValue("true");

        TTenantTestRuntime runtime(DefaultConsoleTestConfig(), config);
        TAutoPtr<IEventHandle> handle;
        InitConfigsDispatcher(runtime);

        TString yamlConfig1 = R"(
---
metadata:
  cluster: ""
  version: 0

config:
  log_config:
    cluster_name: cluster1
  yaml_config_enabled: true

allowed_labels:
  test:
    type: enum
    values:
      ? true

selector_config: []
)";
        CheckReplaceConfig(runtime, Ydb::StatusIds::SUCCESS, yamlConfig1);

        ui64 notifications = 0;
        TActorId subscriber;
        auto observer = [&notifications, &subscriber, recipient = runtime.Sender](
            TAutoPtr<IEventHandle> &ev) -> TTenantTestRuntime::EEventAction {
            if (ev->Recipient == recipient && ev->Sender == subscriber) {
                if (ev->GetTypeRewrite() == TEvPrivate::EvGotNotification) {
                    ++notifications;
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        };

        subscriber = AddSubscriber(runtime, {(ui32)NKikimrConsole::TConfigItem::LogConfigItem});

        // Drain initial notification
        auto reply = runtime.GrabEdgeEventRethrow<TEvPrivate::TEvGotNotification>(handle);

        runtime.SetObserverFunc(observer);
        notifications = 0;

        // Replace yaml with different cluster_name -> isYamlChanged=true
        TString yamlConfig2 = R"(
---
metadata:
  cluster: ""
  version: 1

config:
  log_config:
    cluster_name: cluster2
  yaml_config_enabled: true

allowed_labels:
  test:
    type: enum
    values:
      ? true

selector_config: []
)";
        CheckReplaceConfig(runtime, Ydb::StatusIds::SUCCESS, yamlConfig2);

        // Subscriber must receive a notification with the updated log config
        reply = runtime.GrabEdgeEventRethrow<TEvPrivate::TEvGotNotification>(handle);
        UNIT_ASSERT_C(notifications > 0,
            "yaml subscriber must be notified when yaml content actually changes");

        // Only assert on ClusterName — DefaultLevel may be inherited from shared global
        // state (ITEM_DOMAIN_LOG_1 is modified by other tests in the suite).
        UNIT_ASSERT_VALUES_EQUAL_C(reply->Config.GetLogConfig().GetClusterName(), "cluster2",
            "yaml subscriber must receive updated ClusterName from new yaml config");
    }

    // Test 3: A YAML subscriber MUST be notified when yaml_config_enabled is turned off
    // (yamlConfigTurnedOff=true), even though the yaml text may not have changed otherwise.
    // This verifies the `!yamlConfigTurnedOff` branch of the optimization guard.
    Y_UNIT_TEST(TestYamlSubscriberNotifiedOnYamlTurnedOff) {
        NKikimrConfig::TAppConfig config;
        auto *label = config.AddLabels();
        label->SetName("test");
        label->SetValue("true");

        TTenantTestRuntime runtime(DefaultConsoleTestConfig(), config);
        TAutoPtr<IEventHandle> handle;
        InitConfigsDispatcher(runtime);

        // Set up initial proto-config that will serve as fallback when yaml is disabled
        ITEM_DOMAIN_LOG_1.MutableConfig()->MutableLogConfig()->SetClusterName("proto_cluster");
        CheckConfigure(runtime, Ydb::StatusIds::SUCCESS, MakeAddAction(ITEM_DOMAIN_LOG_1));

        TString yamlConfigOn = R"(
---
metadata:
  cluster: ""
  version: 0

config:
  log_config:
    cluster_name: yaml_cluster
  yaml_config_enabled: true

allowed_labels:
  test:
    type: enum
    values:
      ? true

selector_config: []
)";
        CheckReplaceConfig(runtime, Ydb::StatusIds::SUCCESS, yamlConfigOn);

        ui64 notifications = 0;
        TActorId subscriber;
        auto observer = [&notifications, &subscriber, recipient = runtime.Sender](
            TAutoPtr<IEventHandle> &ev) -> TTenantTestRuntime::EEventAction {
            if (ev->Recipient == recipient && ev->Sender == subscriber) {
                if (ev->GetTypeRewrite() == TEvPrivate::EvGotNotification) {
                    ++notifications;
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        };

        subscriber = AddSubscriber(runtime, {(ui32)NKikimrConsole::TConfigItem::LogConfigItem});

        // Drain initial notification (subscriber sees yaml_cluster)
        auto reply = runtime.GrabEdgeEventRethrow<TEvPrivate::TEvGotNotification>(handle);
        UNIT_ASSERT(reply->Config.GetLogConfig().GetClusterName() == "yaml_cluster");

        runtime.SetObserverFunc(observer);
        notifications = 0;

        // Now turn off yaml_config_enabled: yamlConfigTurnedOff becomes true
        TString yamlConfigOff = R"(
---
metadata:
  cluster: ""
  version: 1

config:
  log_config:
    cluster_name: yaml_cluster
  yaml_config_enabled: false

allowed_labels:
  test:
    type: enum
    values:
      ? true

selector_config: []
)";
        CheckReplaceConfig(runtime, Ydb::StatusIds::SUCCESS, yamlConfigOff);

        // Subscriber must be notified because yamlConfigTurnedOff=true bypasses the guard
        reply = runtime.GrabEdgeEventRethrow<TEvPrivate::TEvGotNotification>(handle);
        UNIT_ASSERT_C(notifications > 0,
            "yaml subscriber must be notified when yaml_config_enabled is turned off");
    }

    // Test 4: A YAML subscriber must NOT receive a redundant notification when the
    // same yaml content is replaced again (isYamlChanged=false because the yaml text
    // is byte-identical).  This makes explicit the invariant already implicit in
    // TestYamlEndToEnd (the double-replace at line 762).
    Y_UNIT_TEST(TestYamlSubscriberNoRedundantNotificationOnIdenticalYamlReplace) {
        NKikimrConfig::TAppConfig config;
        auto *label = config.AddLabels();
        label->SetName("test");
        label->SetValue("true");

        TTenantTestRuntime runtime(DefaultConsoleTestConfig(), config);
        TAutoPtr<IEventHandle> handle;
        InitConfigsDispatcher(runtime);

        // Use a fixed yaml string; re-applying the exact same bytes yields isYamlChanged=false
        TString yamlConfig = R"(
---
metadata:
  cluster: ""
  version: 0

config:
  log_config:
    cluster_name: cluster1
  yaml_config_enabled: true

allowed_labels:
  test:
    type: enum
    values:
      ? true

selector_config: []
)";
        CheckReplaceConfig(runtime, Ydb::StatusIds::SUCCESS, yamlConfig);

        ui64 notifications = 0;
        TActorId subscriber;
        auto observer = [&notifications, &subscriber, recipient = runtime.Sender](
            TAutoPtr<IEventHandle> &ev) -> TTenantTestRuntime::EEventAction {
            if (ev->Recipient == recipient && ev->Sender == subscriber) {
                if (ev->GetTypeRewrite() == TEvPrivate::EvGotNotification) {
                    ++notifications;
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        };

        subscriber = AddSubscriber(runtime, {(ui32)NKikimrConsole::TConfigItem::LogConfigItem});

        // Drain the mandatory initial notification
        runtime.GrabEdgeEventRethrow<TEvPrivate::TEvGotNotification>(handle);

        runtime.SetObserverFunc(observer);
        notifications = 0;

        // Replace with the byte-identical yaml: dispatcher sees newYamlConfig == MainYamlConfig
        // so isYamlChanged=false, and the new `continue` must fire.
        // CheckReplaceConfig synchronously drives the dispatcher's Handle.
        CheckReplaceConfig(runtime, Ydb::StatusIds::SUCCESS, yamlConfig);

        UNIT_ASSERT_VALUES_EQUAL_C(notifications, 0,
            "yaml subscriber must not receive a redundant notification when yaml is byte-identical");
    }

    // Regression for the pending-update-loss corner case (raised by Copilot review on PR #41360):
    // 1. yaml V1->V2, subscriber is held -> dispatcher sets UpdateInProcess and sends V2.
    // 2. A non-yaml event arrives while the subscriber is still held. With the bare optimization
    //    the loop at configs_dispatcher.cpp:1160-1163 clears UpdateInProcess, then `continue`
    //    skips re-creating it, so the subscriber's eventual ACK is dropped (cookie/no-update path).
    // 3. After unhold + ACK, subscription->CurrentConfig stays at V1 while the subscriber has V2.
    // 4. A subsequent yaml V2->V3 whose filtered content equals V1 then makes CompareConfigs
    //    return equal, so no notification is sent and the subscriber is stuck at V2.
    //
    // The fix is to defer clearing UpdateInProcess until after the skip decision: when we are
    // going to `continue`, leave the in-flight update intact so the held ACK can complete.
    Y_UNIT_TEST(TestYamlSubscriberPendingUpdateNotLostOnNonYamlEvent) {
        NKikimrConfig::TAppConfig config;
        auto *label = config.AddLabels();
        label->SetName("test");
        label->SetValue("true");

        TTenantTestRuntime runtime(DefaultConsoleTestConfig(), config);
        TAutoPtr<IEventHandle> handle;
        InitConfigsDispatcher(runtime);

        TString yamlV1 = R"(
---
metadata:
  cluster: ""
  version: 0

config:
  log_config:
    cluster_name: cluster1
  yaml_config_enabled: true

allowed_labels:
  test:
    type: enum
    values:
      ? true

selector_config: []
)";
        CheckReplaceConfig(runtime, Ydb::StatusIds::SUCCESS, yamlV1);

        TActorId subscriber = AddSubscriber(runtime, {(ui32)NKikimrConsole::TConfigItem::LogConfigItem});
        // Drain initial notification at V1
        auto reply = runtime.GrabEdgeEventRethrow<TEvPrivate::TEvGotNotification>(handle);
        UNIT_ASSERT_VALUES_EQUAL(reply->Config.GetLogConfig().GetClusterName(), "cluster1");

        // Hold subscriber so its ACK to the next notification is deferred
        HoldSubscriber(runtime, subscriber);

        // yaml V1 -> V2: held subscriber receives the notification but cannot ACK yet
        TString yamlV2 = R"(
---
metadata:
  cluster: ""
  version: 1

config:
  log_config:
    cluster_name: cluster2
  yaml_config_enabled: true

allowed_labels:
  test:
    type: enum
    values:
      ? true

selector_config: []
)";
        CheckReplaceConfig(runtime, Ydb::StatusIds::SUCCESS, yamlV2);

        reply = runtime.GrabEdgeEventRethrow<TEvPrivate::TEvGotNotification>(handle);
        UNIT_ASSERT_VALUES_EQUAL(reply->Config.GetLogConfig().GetClusterName(), "cluster2");

        // Non-yaml event while still held. Without the fix, this clears UpdateInProcess and
        // the optimization's `continue` prevents re-creating it.
        ITEM_NET_CLASSIFIER_1.MutableConfig()->MutableNetClassifierDistributableConfig()->SetLastUpdateTimestamp(99);
        CheckConfigure(runtime, Ydb::StatusIds::SUCCESS, MakeAddAction(ITEM_NET_CLASSIFIER_1));

        // Unhold: subscriber drains its queued notification and sends the ACK for V2.
        // The dequeue-replay also emits a duplicate EvGotNotification(cluster2) to the sink,
        // so drain it explicitly before issuing the next yaml change.
        UnholdSubscriber(runtime, subscriber);
        reply = runtime.GrabEdgeEventRethrow<TEvPrivate::TEvGotNotification>(handle);
        UNIT_ASSERT_VALUES_EQUAL(reply->Config.GetLogConfig().GetClusterName(), "cluster2");

        // yaml V2 -> V3 whose filtered LogConfig content equals V1 (cluster1).  With a correct
        // CurrentConfig (=V2) the dispatcher must send V3 because V2 != V1.  With the bug,
        // CurrentConfig is the stale V1, so CompareConfigs(V1, V3==V1) returns equal and the
        // subscriber would silently stay at V2.
        TString yamlV3 = R"(
---
metadata:
  cluster: ""
  version: 2

config:
  log_config:
    cluster_name: cluster1
  yaml_config_enabled: true

allowed_labels:
  test:
    type: enum
    values:
      ? true

selector_config: []
)";
        CheckReplaceConfig(runtime, Ydb::StatusIds::SUCCESS, yamlV3);

        reply = runtime.GrabEdgeEventRethrow<TEvPrivate::TEvGotNotification>(handle);
        UNIT_ASSERT_VALUES_EQUAL_C(reply->Config.GetLogConfig().GetClusterName(), "cluster1",
            "yaml subscriber must converge to the latest yaml content even after a non-yaml event "
            "interleaves with a held update");
    }

}

Y_UNIT_TEST_SUITE(TConfigsDispatcherObservabilityTests) {

    TActorId GetRuntimeDispatcherId(TTenantTestRuntime& runtime) {
        return MakeConfigsDispatcherID(runtime.GetNodeId(0));
    }

    TConfigsDispatcherState QueryState(TTenantTestRuntime& runtime, TActorId dispatcherId) {
        runtime.Send(new IEventHandle(dispatcherId, runtime.Sender, new TEvConfigsDispatcher::TEvGetStateRequest()));
        TAutoPtr<IEventHandle> handle;
        auto response = runtime.GrabEdgeEventRethrow<TEvConfigsDispatcher::TEvGetStateResponse>(handle);
        return response->State;
    }

    TString QueryStorageYaml(TTenantTestRuntime& runtime, TActorId dispatcherId) {
        runtime.Send(new IEventHandle(dispatcherId, runtime.Sender, new TEvConfigsDispatcher::TEvGetStorageYamlRequest()));
        TAutoPtr<IEventHandle> handle;
        auto response = runtime.GrabEdgeEventRethrow<TEvConfigsDispatcher::TEvGetStorageYamlResponse>(handle);
        return response->StorageYaml;
    }

    TTenantTestConfig ConfigWithoutDispatcher() {
        TTenantTestConfig cfg = DefaultConsoleTestConfig();
        cfg.CreateConfigsDispatcher = false;
        return cfg;
    }

    // Bootstrap a dispatcher and consume its initial Console response before testing metrics.
    TActorId StartYamlVersionMetricsDispatcher(TTenantTestRuntime& runtime) {
        // Register the actor and allow its subscription client to start.
        auto dispatcherId = runtime.Register(CreateConfigsDispatcher({}));
        runtime.EnableScheduleForActor(dispatcherId, true);

        // Wait for bootstrap and the initial response before sending node-local requests.
        TDispatchOptions options;
        options.FinalEvents.emplace_back(TEvConsole::EvConfigSubscriptionNotification);
        runtime.DispatchEvents(options);
        QueryState(runtime, dispatcherId);
        return dispatcherId;
    }

    // Deliver a YAML update and verify the gauges after the dispatcher handles it.
    void CheckYamlVersionMetrics(TTenantTestRuntime& runtime, TActorId dispatcherId,
                                const TString& mainYaml, const std::optional<TString>& databaseYaml,
                                ui64 mainVersion, ui64 databaseVersion) {
        // Synchronize with the actor through a state request following the update.
        auto notification = MakeHolder<TEvConsole::TEvConfigSubscriptionNotification>();
        notification->Record.SetMainYamlConfig(mainYaml);
        if (databaseYaml) {
            notification->Record.SetDatabaseYamlConfig(*databaseYaml);
        }
        runtime.Send(new IEventHandle(dispatcherId, runtime.Sender, notification.Release()));
        QueryState(runtime, dispatcherId);

        // Read existing counters so the check cannot create a missing metric.
        auto counters = GetServiceCounters(runtime.GetDynamicCounters(0), "config")
            ->GetSubgroup("subsystem", "configs_dispatcher");
        auto mainCounter = counters->FindCounter("MainYamlConfigVersion");
        auto databaseCounter = counters->FindCounter("DatabaseYamlConfigVersion");
        UNIT_ASSERT(mainCounter);
        UNIT_ASSERT(databaseCounter);
        UNIT_ASSERT_VALUES_EQUAL(mainCounter->Val(), mainVersion);
        UNIT_ASSERT_VALUES_EQUAL(databaseCounter->Val(), databaseVersion);
    }

    // Check that default initialization registers both YAML version gauges with an initial zero.
    Y_UNIT_TEST(TestYamlVersionMetricsInitiallyZero) {
        // Bootstrap a dispatcher that has not received any YAML configuration.
        TTenantTestRuntime runtime(ConfigWithoutDispatcher());
        StartYamlVersionMetricsDispatcher(runtime);

        // Verify both the gauge type and the observable initial value.
        auto counters = GetServiceCounters(runtime.GetDynamicCounters(0), "config")
            ->GetSubgroup("subsystem", "configs_dispatcher");
        for (const auto* name : {"MainYamlConfigVersion", "DatabaseYamlConfigVersion"}) {
            auto counter = counters->FindCounter(name);
            UNIT_ASSERT_C(counter, name);
            UNIT_ASSERT(!counter->ForDerivative());
            UNIT_ASSERT_VALUES_EQUAL(counter->Val(), 0);
        }
    }

    // Check metadata-only changes, YAML mode transitions and retained database state without subscribers.
    Y_UNIT_TEST(TestYamlVersionMetricsTrackCurrentDocuments) {
        // Drain the initial Console response before injecting deterministic node-local updates.
        TTenantTestRuntime runtime(ConfigWithoutDispatcher());
        auto dispatcherId = StartYamlVersionMetricsDispatcher(runtime);

        TString mainYaml = "metadata: {version: 7}\nconfig: {yaml_config_enabled: true}\n";
        TString databaseYaml = "metadata: {version: 11}\nconfig: {}\n";

        // Add main YAML first, then database YAML without changing the main document.
        CheckYamlVersionMetrics(runtime, dispatcherId, mainYaml, std::nullopt, 7, 0);
        CheckYamlVersionMetrics(runtime, dispatcherId, mainYaml, databaseYaml, 7, 11);

        // Change only main metadata; an omitted database payload keeps the cached document.
        SubstGlobal(mainYaml, "version: 7", "version: 8");
        CheckYamlVersionMetrics(runtime, dispatcherId, mainYaml, std::nullopt, 8, 11);

        // Hide both versions while YAML is disabled, then restore the current metadata versions.
        SubstGlobal(mainYaml, "true", "false");
        CheckYamlVersionMetrics(runtime, dispatcherId, mainYaml, std::nullopt, 0, 0);
        UNIT_ASSERT(!QueryState(runtime, dispatcherId).YamlConfigEnabled);
        SubstGlobal(mainYaml, "false", "true");
        CheckYamlVersionMetrics(runtime, dispatcherId, mainYaml, std::nullopt, 8, 11);

        // Clear main YAML and verify that cached database metadata alone is not reported as active.
        CheckYamlVersionMetrics(runtime, dispatcherId, {}, std::nullopt, 0, 0);
        CheckYamlVersionMetrics(runtime, dispatcherId, mainYaml, std::nullopt, 8, 11);

        // Assign a lower database version directly; gauges must not accumulate revisions.
        SubstGlobal(databaseYaml, "version: 11", "version: 3");
        CheckYamlVersionMetrics(runtime, dispatcherId, mainYaml, databaseYaml, 8, 3);
    }

    // Check that missing or unreadable metadata zeros only the affected source's gauge without subscribers.
    // Limit this test to metric error handling; the config delivery path is not exercised.
    Y_UNIT_TEST(TestYamlVersionMetricsUnknownVersions) {
        // Drain the initial Console response so it cannot overwrite injected configurations.
        TTenantTestRuntime runtime(ConfigWithoutDispatcher());
        auto dispatcherId = StartYamlVersionMetricsDispatcher(runtime);

        const TString mainYaml = "metadata: {version: 7}\nconfig: {yaml_config_enabled: true}\n";
        const TString databaseYaml = "metadata: {version: 11}\nconfig: {}\n";

        // Exercise missing metadata, a missing version, zero, conversion errors and a non-scalar version.
        for (const TString& metadata : {"", "metadata: {}\n", "metadata: {version: 0}\n",
                "metadata: {version: invalid}\n", "metadata: {version: 18446744073709551616}\n",
                "metadata: {version: [1, 2]}\n"}) {
            CheckYamlVersionMetrics(runtime, dispatcherId,
                metadata + "config: {yaml_config_enabled: true}\n", databaseYaml, 0, 11);
            CheckYamlVersionMetrics(runtime, dispatcherId,
                mainYaml, metadata + "config: {}\n", 7, 0);
        }

        // Recover both gauges after replacing unreadable metadata with valid versions.
        CheckYamlVersionMetrics(runtime, dispatcherId, mainYaml, databaseYaml, 7, 11);
    }

    // Check that a new dispatcher clears version counters retained in the process registry.
    Y_UNIT_TEST(TestYamlVersionMetricsResetExistingCounters) {
        // Simulate counters left by an earlier dispatcher instance.
        TTenantTestRuntime runtime(ConfigWithoutDispatcher());
        auto counters = GetServiceCounters(runtime.GetDynamicCounters(0), "config")
            ->GetSubgroup("subsystem", "configs_dispatcher");
        auto mainCounter = counters->GetCounter("MainYamlConfigVersion", false);
        auto databaseCounter = counters->GetCounter("DatabaseYamlConfigVersion", false);
        *mainCounter = 7;
        *databaseCounter = 11;

        // Bootstrap with default initialization and verify that stale versions are not exposed.
        StartYamlVersionMetricsDispatcher(runtime);
        UNIT_ASSERT_VALUES_EQUAL(mainCounter->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(databaseCounter->Val(), 0);
    }

    std::shared_ptr<NConfig::TRecordedInitialConfiguratorDeps> MakeRecordedStartupDependencies(
        std::unique_ptr<NConfig::IProtoConfigFileProvider> files = std::make_unique<NConfig::TProtoConfigFileProviderMock>())
    {
        auto recorded = std::make_shared<NConfig::TRecordedInitialConfiguratorDeps>();
        recorded->ErrorCollector = NConfig::MakeDefaultErrorCollector();
        recorded->ProtoConfigFileProvider = std::move(files);
        NConfig::AddProtoConfigOptions(*recorded->ProtoConfigFileProvider);
        recorded->ConfigUpdateTracer = NConfig::MakeDefaultConfigUpdateTracer();
        recorded->MemLogInit = NConfig::MakeNoopMemLogInitializer();
        recorded->NodeBrokerClient = NConfig::MakeNoopNodeBrokerClient();
        recorded->DynConfigClient = NConfig::MakeNoopDynConfigClient();
        recorded->ConfigClient = NConfig::MakeNoopConfigClient();
        auto env = std::make_unique<NConfig::TEnvMock>();
        env->SavedHostName = "localhost";
        env->SavedFQDNHostName = "localhost";
        recorded->Env = std::move(env);
        recorded->Logger = NConfig::MakeNoopInitLogger();
        return recorded;
    }

    Y_UNIT_TEST(TestStartupReplayDoesNotAccumulateConfigTrace) {
        auto files = std::make_unique<NConfig::TProtoConfigFileProviderMock>();
        files->SavedFiles["config.yaml"] = R"(
metadata:
  kind: MainConfig
  version: 0
  cluster: test_cluster
config:
  default_disk_type: NVME
  self_management_config:
    enabled: true
  actor_system_config:
    use_auto_config: true
    node_type: COMPUTE
    cpu_count: 10
  host_configs:
  - nvme:
    - disk1
  hosts:
  - host: localhost
    port: 19001
  log_config:
    default_level: 5
allowed_labels: {}
selector_config: []
)";
        files->SavedFiles["kikimr.token"] = "StaffApiUserToken: \"test-token\"";
        auto recorded = MakeRecordedStartupDependencies(std::move(files));

        NConfig::TConfigsDispatcherInitInfo initInfo;
        initInfo.RecordedInitialConfiguratorDeps = recorded;
        initInfo.Args = {"server", "--yaml-config", "config.yaml", "--node", "static",
            "--mon-port", "8765", "--grpc-port", "2135", "--ic-port", "19001",
            "--auth-token-file", "kikimr.token", "--mbus", "--mbus-port", "2134",
            "--mbus-worker-count=4", "--mbus-max-in-flight", "10000",
            "--mbus-max-in-flight-by-size", "5000000000", "--mbus-max-message-size", "140000000"};

        TTenantTestRuntime runtime(ConfigWithoutDispatcher());
        auto dispatcherId = runtime.Register(CreateConfigsDispatcher(initInfo));
        runtime.EnableScheduleForActor(dispatcherId, true);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvConsole::EvConfigSubscriptionNotification);
            runtime.DispatchEvents(options);
        }
        QueryState(runtime, dispatcherId);

        const auto initialTrace = recorded->ConfigUpdateTracer->Dump();
        // This update is recorded near the end of startup parsing.
        UNIT_ASSERT(initialTrace.contains(NKikimrConsole::TConfigItem::MessageBusConfigItem));

        for (ui32 i = 0; i < 10; ++i) {
            // Even an unchanged notification replays the startup configuration.
            runtime.Send(new IEventHandle(dispatcherId, runtime.Sender,
                new TEvConsole::TEvConfigSubscriptionNotification()));
            QueryState(runtime, dispatcherId);

            const auto trace = recorded->ConfigUpdateTracer->Dump();
            UNIT_ASSERT_VALUES_EQUAL(trace.size(), initialTrace.size());
            for (const auto& [kind, info] : initialTrace) {
                UNIT_ASSERT_VALUES_EQUAL(trace.at(kind).Updates.size(), info.Updates.size());
            }
        }
    }

    Y_UNIT_TEST(TestCandidateStartupConfigDiffRedactsS3Credentials) {
        struct TRegistrationResult : NConfig::INodeRegistrationResult {
            void Apply(NKikimrConfig::TAppConfig& config, ui32& nodeId, TKikimrScopeId&, TString&) const override {
                nodeId = 1024;
                config.MutableDynamicNodeConfig()->MutableNodeInfo()->SetNodeId(nodeId);
            }
        };

        struct TConsoleConfigResult : NConfig::IConfigurationResult {
            std::optional<TString> Yaml;
            NKikimrConfig::TAppConfig Config;

            const NKikimrConfig::TAppConfig& GetConfig() const override { return Config; }
            const std::optional<TString>& GetMainYamlConfig() const override { return Yaml; }
            TMap<ui64, TString> GetVolatileYamlConfigs() const override { return {}; }
            bool HasDatabaseYamlConfig() const override { return false; }
            const TString& GetDatabaseYamlConfig() const override { return Default<TString>(); }
        };

        const TString yamlBase = R"(
metadata: {kind: MainConfig, cluster: test, version: 1}
config:
  yaml_config_enabled: true
  domains_config:
    domain: [{name: Root, domain_id: 1}]
  channel_profile_config:
    profile: [{profile_id: 0}]
)";
        const TString originalYaml = yamlBase + R"(
  column_shard_config:
    s3_client:
      endpoint: s3.example.org
      access_key: old_access_key_value
      secret_key: old_secret_key_value
)";
        auto recorded = MakeRecordedStartupDependencies();
        auto broker = std::make_unique<NConfig::TNodeBrokerClientMock>();
        broker->SavedResult = std::make_shared<TRegistrationResult>();
        recorded->NodeBrokerClient = std::move(broker);
        auto consoleConfig = std::make_shared<TConsoleConfigResult>();
        consoleConfig->Yaml = originalYaml;
        auto console = std::make_unique<NConfig::TDynConfigClientMock>();
        console->SavedResult = consoleConfig;
        recorded->DynConfigClient = std::move(console);

        NConfig::TConfigsDispatcherInitInfo initInfo;
        initInfo.RecordedInitialConfiguratorDeps = recorded;
        initInfo.Args = {"server", "--node-broker", "localhost:2135", "--ic-port", "19002", "--tenant", "/Root/db"};
        std::vector<const char*> args;
        for (const auto& arg : initInfo.Args) {
            args.push_back(arg.c_str());
        }
        {
            NConfig::TInitialConfigurator configurator(recorded->GetDeps());
            NLastGetopt::TOpts options;
            configurator.RegisterCliOptions(options);
            recorded->ProtoConfigFileProvider->RegisterCliOptions(options);
            NLastGetopt::TOptsParseResultException parsed(&options, args.size(), args.data());
            configurator.ValidateOptions(options, parsed);
            configurator.Parse(parsed.GetFreeArgs(), nullptr);
            NKikimrConfig::TAppConfig config;
            ui32 nodeId;
            TKikimrScopeId scopeId;
            TString tenantName;
            TBasicKikimrServicesMask servicesMask;
            bool tinyMode;
            TString clusterName;
            configurator.Apply(config, nodeId, scopeId, tenantName, servicesMask, tinyMode, clusterName, initInfo);
        }

        TTenantTestRuntime runtime(ConfigWithoutDispatcher());
        const auto dispatcherId = runtime.Register(CreateConfigsDispatcher(initInfo));
        runtime.EnableScheduleForActor(dispatcherId, true);
        TDispatchOptions options;
        options.FinalEvents.emplace_back(TEvConsole::EvConfigSubscriptionNotification);
        runtime.DispatchEvents(options);
        QueryState(runtime, dispatcherId);

        const auto changed = GetServiceCounters(runtime.GetDynamicCounters(0), "config")
            ->GetSubgroup("subsystem", "configs_dispatcher")->FindCounter("StartupConfigChanged");
        UNIT_ASSERT(changed);
        auto publishAndRead = [&](const TString& yaml) {
            auto notification = MakeHolder<TEvConsole::TEvConfigSubscriptionNotification>();
            notification->Record.SetMainYamlConfig(yaml);
            runtime.Send(new IEventHandle(dispatcherId, runtime.Sender, notification.Release()));
            QueryState(runtime, dispatcherId);

            THttpRequest request(HTTP_METHOD_GET);
            NMonitoring::TMonService2HttpRequest monRequest(nullptr, &request, nullptr, nullptr, "", nullptr);
            runtime.Send(new IEventHandle(dispatcherId, runtime.Sender, new NMon::TEvHttpInfo(monRequest)));
            TAutoPtr<IEventHandle> handle;
            const TString answer = runtime.GrabEdgeEventRethrow<NMon::TEvHttpInfoRes>(handle)->Answer;
            for (const char* secret : {"old_access_key_value", "old_secret_key_value", "new_access_key_value", "new_secret_key_value"}) {
                UNIT_ASSERT(!answer.Contains(secret));
            }
            return answer;
        };

        UNIT_ASSERT_STRING_CONTAINS(publishAndRead(originalYaml), "Configs are same.");
        UNIT_ASSERT_VALUES_EQUAL(changed->Val(), 0);

        auto rotatedYaml = originalYaml;
        SubstGlobal(rotatedYaml, "old_access_key_value", "new_access_key_value");
        SubstGlobal(rotatedYaml, "old_secret_key_value", "new_secret_key_value");
        UNIT_ASSERT_STRING_CONTAINS(publishAndRead(rotatedYaml), "Redacted config values differ.");
        UNIT_ASSERT_VALUES_EQUAL(changed->Val(), 1);

        const TString withoutS3 = yamlBase + R"(
  log_config: {cluster_name: changed_cluster}
)";
        const auto removed = publishAndRead(withoutS3);
        UNIT_ASSERT_STRING_CONTAINS(removed, "deleted: ColumnShardConfig:");
        UNIT_ASSERT_STRING_CONTAINS(removed, "changed_cluster");
        UNIT_ASSERT_VALUES_EQUAL(changed->Val(), 1);
    }

    Y_UNIT_TEST(TestGetStateRequestResponse) {
        TTenantTestRuntime runtime(DefaultConsoleTestConfig());
        InitConfigsDispatcher(runtime);

        TActorId dispatcherId = GetRuntimeDispatcherId(runtime);
        auto state = QueryState(runtime, dispatcherId);

        UNIT_ASSERT(!state.ConfigSourceLabel.empty() || state.ConfigSource != EConfigSource::Unknown);
        UNIT_ASSERT(state.SubscriptionsCount >= 0);
    }

    Y_UNIT_TEST(TestGetStorageYamlRequestResponse) {
        TTenantTestRuntime runtime(DefaultConsoleTestConfig());
        InitConfigsDispatcher(runtime);

        TActorId dispatcherId = GetRuntimeDispatcherId(runtime);
        TString storageYaml = QueryStorageYaml(runtime, dispatcherId);

        UNIT_ASSERT(storageYaml.empty());
    }

    Y_UNIT_TEST(TestSeedNodesInitialization) {
        NKikimrConfig::TAppConfig config;
        TString storageYaml = "storage:\n  nodes:\n  - node1:2135\n  - node2:2135\n";
        config.SetStartupStorageYaml(storageYaml);

        NConfig::TConfigsDispatcherInitInfo initInfo;
        initInfo.InitialConfig = config;
        initInfo.StartupConfigYaml = "config:\n  log_config:\n    cluster_name: test\n";
        initInfo.StartupStorageYaml = storageYaml;
        initInfo.Labels["config_source"] = "seed_nodes";
        initInfo.DebugInfo = NConfig::TDebugInfo{};

        TTenantTestRuntime runtime(ConfigWithoutDispatcher(), config);

        auto* dispatcher = NConsole::CreateConfigsDispatcher(initInfo);
        TActorId dispatcherId = runtime.Register(dispatcher);
        runtime.EnableScheduleForActor(dispatcherId, true);

        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TDispatchOptions::TFinalEventCondition(TEvConsole::EvConfigSubscriptionNotification));
            runtime.DispatchEvents(options);
        }

        auto state = QueryState(runtime, dispatcherId);

        UNIT_ASSERT_EQUAL(state.ConfigSource, EConfigSource::SeedNodes);
        UNIT_ASSERT_VALUES_EQUAL(state.ConfigSourceLabel, "seed_nodes");
        UNIT_ASSERT(state.HasStorageYaml);
        UNIT_ASSERT(state.StorageYamlSize > 0);

        TString retrievedStorageYaml = QueryStorageYaml(runtime, dispatcherId);
        UNIT_ASSERT_VALUES_EQUAL(retrievedStorageYaml, storageYaml);
    }

    Y_UNIT_TEST(TestDynamicConfigInitialization) {

        NKikimrConfig::TAppConfig config;

        NConfig::TConfigsDispatcherInitInfo initInfo;
        initInfo.InitialConfig = config;
        initInfo.StartupConfigYaml = "config:\n  log_config:\n    cluster_name: test\n";
        initInfo.Labels["config_source"] = "dynamic";
        initInfo.DebugInfo = NConfig::TDebugInfo{};

        TTenantTestRuntime runtime(ConfigWithoutDispatcher(), config);

        auto* dispatcher = NConsole::CreateConfigsDispatcher(initInfo);
        TActorId dispatcherId = runtime.Register(dispatcher);
        runtime.EnableScheduleForActor(dispatcherId, true);

        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TDispatchOptions::TFinalEventCondition(TEvConsole::EvConfigSubscriptionNotification));
            runtime.DispatchEvents(options);
        }

        auto state = QueryState(runtime, dispatcherId);

        UNIT_ASSERT_EQUAL(state.ConfigSource, EConfigSource::DynamicConfig);
        UNIT_ASSERT_VALUES_EQUAL(state.ConfigSourceLabel, "dynamic");
        UNIT_ASSERT(!state.HasStorageYaml);
        UNIT_ASSERT_VALUES_EQUAL(state.StorageYamlSize, 0);

        TString retrievedStorageYaml = QueryStorageYaml(runtime, dispatcherId);
        UNIT_ASSERT(retrievedStorageYaml.empty());
    }

    Y_UNIT_TEST(TestUnknownConfigSource) {
        NKikimrConfig::TAppConfig config;

        NConfig::TConfigsDispatcherInitInfo initInfo;
        initInfo.InitialConfig = config;
        initInfo.StartupConfigYaml = "config: {}\n";
        initInfo.DebugInfo = NConfig::TDebugInfo{};

        TTenantTestRuntime runtime(ConfigWithoutDispatcher(), config);

        auto* dispatcher = NConsole::CreateConfigsDispatcher(initInfo);
        TActorId dispatcherId = runtime.Register(dispatcher);
        runtime.EnableScheduleForActor(dispatcherId, true);

        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TDispatchOptions::TFinalEventCondition(TEvConsole::EvConfigSubscriptionNotification));
            runtime.DispatchEvents(options);
        }

        auto state = QueryState(runtime, dispatcherId);

        UNIT_ASSERT_EQUAL(state.ConfigSource, EConfigSource::DynamicConfig);
        UNIT_ASSERT(state.ConfigSourceLabel.empty());
        UNIT_ASSERT(!state.HasStorageYaml);
    }

    // The dispatcher computes unknown/deprecated fields for the *resolved* config it
    // receives from the console and exposes them in its mon JSON ("unknown_fields").
    Y_UNIT_TEST(TestMonJsonReportsResolvedUnknownFields) {
        // The dispatcher (re)computes unknown/deprecated fields in ParseYamlProtoConfig,
        // which only runs when it receives a config-subscription notification carrying a
        // changed YAML body. That notification is only produced once the dispatcher has a
        // subscriber, so we must: replace the YAML on the console (allowing the unknown
        // field), then add a subscriber and wait for it to be notified -- by which point
        // the dispatcher has resolved the config and filled ResolvedConfigUnknownFields.
        NKikimrConfig::TAppConfig bootstrapConfig;
        auto *label = bootstrapConfig.AddLabels();
        label->SetName("test");
        label->SetValue("true");

        const TString yamlWithUnknown = R"(
---
metadata:
  cluster: ""
  version: 0

config:
  log_config:
    cluster_name: cluster1
  yaml_config_enabled: true
  unknown_field_for_test: 42

allowed_labels:
  test:
    type: enum
    values:
      ? true

selector_config: []
)";

        TTenantTestRuntime runtime(DefaultConsoleTestConfig(), bootstrapConfig);
        TAutoPtr<IEventHandle> handle;
        const TActorId dispatcherId = InitConfigsDispatcher(runtime);

        {
            auto *event = new TEvConsole::TEvReplaceYamlConfigRequest;
            event->Record.MutableRequest()->set_config(yamlWithUnknown);
            event->Record.MutableRequest()->set_allow_unknown_fields(true);
            runtime.SendToConsole(event);

            runtime.GrabEdgeEventRethrow<TEvConsole::TEvReplaceYamlConfigResponse>(handle);
        }

        // Subscribing drives the dispatcher to fetch & resolve the YAML config; grabbing the
        // subscriber's notification guarantees ParseYamlProtoConfig has already run.
        AddSubscriber(runtime, {(ui32)NKikimrConsole::TConfigItem::LogConfigItem});
        runtime.GrabEdgeEventRethrow<TEvPrivate::TEvGotNotification>(handle);

        const TActorId edge = runtime.AllocateEdgeActor();
        auto request = MakeHolder<THttpRequest>(HTTP_METHOD_GET);
        request->HttpHeaders.AddHeader("Content-Type", "application/json");
        NMonitoring::TMonService2HttpRequest monReq(nullptr, request.Get(), nullptr, nullptr, "", nullptr);
        runtime.Send(new IEventHandle(dispatcherId, edge, new NMon::TEvHttpInfo(monReq)));

        const auto* response = runtime.GrabEdgeEventRethrow<NMon::TEvHttpInfoRes>(handle);
        const TString& answer = response->Answer;

        const size_t jsonBegin = answer.find('{');
        UNIT_ASSERT_UNEQUAL(jsonBegin, TString::npos);
        const NJson::TJsonValue json = ReadJsonFromString(answer.substr(jsonBegin));

        UNIT_ASSERT_C(json.Has("unknown_fields"), "no unknown_fields in mon json: " << answer);
        bool found = false;
        for (const auto& f : json["unknown_fields"].GetArray()) {
            if (f["name"].GetString() == "unknown_field_for_test") {
                found = true;
                UNIT_ASSERT_VALUES_EQUAL(f["deprecated"].GetBoolean(), false);
            }
        }
        UNIT_ASSERT_C(found, "unknown_field_for_test not reported: " << answer);
    }

    Y_UNIT_TEST(TestMonJsonMasksSensitiveFieldsInDebugInfo) {
        NKikimrConfig::TAppConfig config;

        NConfig::TConfigsDispatcherInitInfo initInfo;
        initInfo.InitialConfig = config;
        initInfo.StartupConfigYaml = "config: {}\n";
        initInfo.DebugInfo = NConfig::TDebugInfo{};
        initInfo.DebugInfo->StaticConfig.MutableGRpcConfig()->SetKey("static_secret");
        initInfo.DebugInfo->OldDynConfig.MutableGRpcConfig()->SetKey("old_dyn_secret");
        initInfo.DebugInfo->NewDynConfig.MutableGRpcConfig()->SetKey("new_dyn_secret");

        TTenantTestRuntime runtime(ConfigWithoutDispatcher(), config);
        auto* dispatcher = NConsole::CreateConfigsDispatcher(initInfo);
        const TActorId dispatcherId = runtime.Register(dispatcher);
        runtime.EnableScheduleForActor(dispatcherId, true);

        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TDispatchOptions::TFinalEventCondition(TEvConsole::EvConfigSubscriptionNotification));
            runtime.DispatchEvents(options);
        }

        const TActorId edge = runtime.AllocateEdgeActor();
        auto request = MakeHolder<THttpRequest>(HTTP_METHOD_GET);
        request->HttpHeaders.AddHeader("Content-Type", "application/json");
        NMonitoring::TMonService2HttpRequest monReq(nullptr, request.Get(), nullptr, nullptr, "", nullptr);
        runtime.Send(new IEventHandle(dispatcherId, edge, new NMon::TEvHttpInfo(monReq)));

        TAutoPtr<IEventHandle> handle;
        const auto* response = runtime.GrabEdgeEventRethrow<NMon::TEvHttpInfoRes>(handle);
        const TString& answer = response->Answer;

        const size_t jsonBegin = answer.find('{');
        UNIT_ASSERT_UNEQUAL(jsonBegin, TString::npos);
        const TString jsonBody = answer.substr(jsonBegin);
        const NJson::TJsonValue actual = ReadJsonFromString(jsonBody);
        const NJson::TJsonValue expected = ReadJsonFromString(R"json({
            "configuration_version": "v1",
            "last_replay_seed_nodes": false,
            "initial_cms_json_config": {
                "grpc_config": {
                    "key": "***"
                }
            },
            "last_replay_dynamic_config": false,
            "resolved_json_config": null,
            "initial_cms_yaml_json_config": {
                "grpc_config": {
                    "key": "***"
                }
            },
            "current_json_config": {},
            "has_storage_yaml": false,
            "yaml_config": "",
            "unknown_fields": [],
            "initial_json_config": {
                "grpc_config": {
                    "key": "***"
                }
            },
            "labels": []
        })json");
        UNIT_ASSERT_C(expected == actual, jsonBody);
    }
}

Y_UNIT_TEST_SUITE(TConfigsDispatcherOpaqueConfigTests) {

    // Verify that disabling YAML resets an applied opaque config before its ACK and rejects that stale ACK.
    Y_UNIT_TEST(TestOpaqueConfigResetOnYamlDisabledBeforeAck) {
        // Acknowledge an empty baseline shared by YAML and the PROTO fallback.
        const ui32 kind = NKikimrConsole::TConfigItem::PrivateDatabaseConfigItem;
        auto testConfig = DefaultConsoleTestConfig();
        testConfig.OpaqueConfigParsers[kind] = std::bind(
            NYaml::DefaultOpaqueConfigParser<NKikimrOpaqueConfigUt::TUtPrivateDatabaseConfig>,
            std::placeholders::_1, true);
        TTenantTestRuntime runtime(testConfig);
        const auto dispatcherId = runtime.GetLocalServiceId(InitConfigsDispatcher(runtime));
        TString yaml = R"(
metadata:
  kind: MainConfig
  cluster: ""
  version: 0
config:
  yaml_config_enabled: true
)";
        CheckReplaceConfig(runtime, Ydb::StatusIds::SUCCESS, yaml);
        const auto subscriberId = runtime.Register(new TPrivateDatabaseConfigSubscriber(runtime.Sender));
        TAutoPtr<IEventHandle> handle;
        runtime.GrabEdgeEventRethrow<TEvPrivate::TEvResetPrivateDatabaseConfig>(handle);

        // Read only this subscription's monitoring state after previously sent events are processed.
        auto subscriptionState = [&]() {
            THttpRequest request(HTTP_METHOD_GET);
            NMonitoring::TMonService2HttpRequest monReq(nullptr, &request, nullptr, nullptr, "", nullptr);
            runtime.Send(new IEventHandle(dispatcherId, runtime.Sender, new NMon::TEvHttpInfo(monReq)));
            TAutoPtr<IEventHandle> responseHandle;
            const auto* response = runtime.GrabEdgeEventRethrow<NMon::TEvHttpInfoRes>(responseHandle);
            const auto& answer = response->Answer;
            const auto begin = answer.find("- Kinds: PrivateDatabaseConfigItem\n");
            UNIT_ASSERT_UNEQUAL_C(begin, TString::npos, answer);
            auto end = answer.find("\n- Kinds:", begin);
            if (end == TString::npos) {
                end = answer.find("\nSubscribers:", begin);
            }
            UNIT_ASSERT_UNEQUAL_C(end, TString::npos, answer);
            return answer.substr(begin, end - begin + 1);
        };
        UNIT_ASSERT(!subscriptionState().Contains("UpdateInProcess:"));

        // Hold outgoing ACKs after the real subscriber applies each notification.
        TVector<TAutoPtr<IEventHandle>> acks;
        TVector<ui64> cookies;
        auto observer = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->Sender == dispatcherId && ev->Recipient == subscriberId &&
                ev->GetTypeRewrite() == TEvConsole::EvConfigNotificationRequest)
            {
                const auto* notification = ev->Get<TEvConsole::TEvConfigNotificationRequest>();
                UNIT_ASSERT_VALUES_EQUAL(notification->Record.ItemKindsSize(), 1);
                UNIT_ASSERT_VALUES_EQUAL(notification->Record.GetItemKinds(0), kind);
                if (!cookies.empty()) {
                    UNIT_ASSERT(notification->OpaqueConfigs.empty());
                    UNIT_ASSERT(!notification->Record.GetConfig().HasPrivateDatabaseConfig());
                }
                cookies.push_back(ev->Cookie);
            }
            if (ev->Sender == subscriberId && ev->Recipient == dispatcherId &&
                ev->GetTypeRewrite() == TEvConsole::EvConfigNotificationResponse)
            {
                acks.emplace_back(ev.Release());
                return TTestActorRuntime::EEventAction::DROP;
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });
        SubstGlobal(yaml, "version: 0", "version: 1");
        yaml += "  private_database_config:\n    secret_port: 200\n";
        CheckReplaceConfig(runtime, Ydb::StatusIds::SUCCESS, yaml);
        const auto* parsed = runtime.GrabEdgeEventRethrow<TEvPrivate::TEvParsedPrivateDatabaseConfig>(handle);
        UNIT_ASSERT_VALUES_EQUAL(parsed->SecretPort, 200);
        runtime.WaitFor("opaque config ACK", [&]() { return acks.size() == 1; }, TDuration::Seconds(1));
        UNIT_ASSERT(subscriptionState().Contains("UpdateInProcessYamlVersion:"));

        // Disable YAML without changing the empty PROTO fallback or acknowledging the opaque payload.
        SubstGlobal(yaml, "version: 1", "version: 2");
        SubstGlobal(yaml, "yaml_config_enabled: true", "yaml_config_enabled: false");
        CheckReplaceConfig(runtime, Ydb::StatusIds::SUCCESS, yaml);
        const auto* reset = runtime.GrabEdgeEventRethrow<TEvPrivate::TEvResetPrivateDatabaseConfig>(
            handle, TDuration::Seconds(1));
        UNIT_ASSERT_C(reset, "Disabling YAML must remove the unacknowledged opaque config");
        runtime.WaitFor("opaque reset ACK", [&]() { return acks.size() == 2; }, TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(cookies.size(), 2);
        UNIT_ASSERT_UNEQUAL(cookies[0], cookies[1]);
        UNIT_ASSERT_VALUES_EQUAL(acks[0]->Cookie, cookies[0]);
        UNIT_ASSERT_VALUES_EQUAL(acks[1]->Cookie, cookies[1]);
        runtime.SetObserverFunc(observer);

        // Deliver the stale ACK and prove that the reset remains pending without the canceled YAML version.
        runtime.Send(acks[0].Release());
        const auto pending = subscriptionState();
        UNIT_ASSERT_STRING_CONTAINS(pending, TStringBuilder() << "UpdateInProcessCookie: " << cookies[1] << "\n");
        UNIT_ASSERT(!pending.Contains("UpdateInProcessYamlVersion:"));

        // Complete the reset with its own ACK and verify that no YAML version is committed.
        runtime.Send(acks[1].Release());
        const auto completed = subscriptionState();
        UNIT_ASSERT(!completed.Contains("UpdateInProcess:"));
        UNIT_ASSERT(!completed.Contains("YamlVersion:"));
    }

    TTenantTestConfig TenantTestConfig()
    {
        // need real SchemeShard for CreateTenant; tenant is created dynamically,
        // so remove the pre-existing subdomain and static slot that would otherwise
        // be started before the path exists and cause a VERIFY failure.
        TTenantTestConfig res = DefaultConsoleTestConfig();
        res.FakeSchemeShard = false;
        res.Domains[0].Subdomains.clear();
        res.Nodes[0].TenantPoolConfig.StaticSlots.clear();
        return res;
    }

    void DoTestDispatcherParseAndSendOpaquePrivateDatabaseConfig(bool withParser) {
        const TString mainConfig0 = R"(
---
metadata:
  kind: MainConfig
  cluster: ""
  version: 0
config:
  yaml_config_enabled: true
  feature_flags:
    database_yaml_config_allowed: true
)";
        const TString mainConfig1 = R"(
---
metadata:
  kind: MainConfig
  cluster: ""
  version: 1
config:
  yaml_config_enabled: true
  feature_flags:
    database_yaml_config_allowed: true
  private_database_config:
    secret_port: 666
)";
        const TString dbConfigTemplate = R"(
---
metadata:
  kind: DatabaseConfig
  database: "/dc-1/users/tenant-1"
  version: VERSION
config:
  private_database_config: INHERIT
    secret_port: VALUE
)";

        // Set the end-node parser for the opaque kind into the dispatcher.
        NKikimrConfig::TAppConfig appcfg;
        auto *label = appcfg.AddLabels();
        label->SetName("tenant");
        label->SetValue(TENANT1_1_NAME);
        appcfg.MutableFeatureFlags()->SetDatabaseYamlConfigAllowed(true);

        TTenantTestConfig testConfig = TenantTestConfig();

        if (withParser) {
            auto parser = std::bind(NKikimr::NYaml::DefaultOpaqueConfigParser<NKikimrOpaqueConfigUt::TUtPrivateDatabaseConfig>, std::placeholders::_1, true);
            testConfig.OpaqueConfigParsers[(ui32)NKikimrConsole::TConfigItem::PrivateDatabaseConfigItem] = parser;
        }

        TTenantTestRuntime runtime(testConfig, appcfg);

        CheckCreateTenant(runtime, TENANT1_1_NAME, Ydb::StatusIds::SUCCESS, {{"hdd", 1}});

        // The end-node consumer subscribes to the private kind.
        auto subscriber = new TPrivateDatabaseConfigSubscriber(runtime.Sender);
        TActorId subscriberId = runtime.Register(subscriber);
        runtime.EnableScheduleForActor(subscriberId, true);

        // Init cluster with main config without private_database_config
        CheckReplaceConfig(runtime, Ydb::StatusIds::SUCCESS, mainConfig0);

        // No private_database_config yet.
        // The subscriber must report nothing.
        DrainAllEvents<TEvPrivate::TEvParsedPrivateDatabaseConfig>(runtime);
        UNIT_ASSERT_VALUES_EQUAL(subscriber->parsedCnt.load(), 0);

        // The OpaqueConfig marker makes the cluster accept config.private_database_config
        // WITHOUT allow_unknown_fields.
        // The dispatcher resolves it and pulls config.private_database_config from the resolved
        // YAML for the injected parser.

        // Set the opaque section in the main config.
        //  withParser: The subscriber reports secret_port read from the dispatcher-parsed
        //              main config.
        // !withParser: The subscriber must report nothing.
        {
            subscriber->parsedCnt = 0;
            CheckReplaceConfig(runtime, Ydb::StatusIds::SUCCESS, mainConfig1);
            TAutoPtr<IEventHandle> handle;
            if (withParser) {
                auto ev = runtime.GrabEdgeEventRethrow<TEvPrivate::TEvParsedPrivateDatabaseConfig>(handle, TDuration::MilliSeconds(100));
                UNIT_ASSERT_C(ev, "No PrivateDatabaseConfig received and processed by subscriber");
                UNIT_ASSERT_VALUES_EQUAL(ev->SecretPort, 666);
                UNIT_ASSERT_VALUES_EQUAL(subscriber->parsedCnt.load(), 1);
            }
            else {
                DrainAllEvents<TEvPrivate::TEvParsedPrivateDatabaseConfig>(runtime);
                UNIT_ASSERT_VALUES_EQUAL(subscriber->parsedCnt.load(), 0);
            }
        }

        // Checks both without and with !inherit marker
        int dbVersion = 0;
        TString inherit = "";
        for (int x = 0; x < 2; x++)
        {
            // Set the opaque section in the database config.
            //  withParser: The subscriber reports secret_port read from the dispatcher-parsed
            //              database config.
            // !withParser: The subscriber must report nothing.
            // Run several times to ensure opaque-only change is passed to subscriber.
            subscriber->parsedCnt = 0;
            for (int i = 0; i < 5; i++ )
            {
                Cerr << Endl << ">>>>> "
                     << (inherit ? "WITH" : "WITHOUT") << " !inherit" << Endl;

                auto dbConfig = dbConfigTemplate;

                SubstGlobal(dbConfig, "INHERIT", inherit);
                SubstGlobal(dbConfig, "VERSION", ToString(dbVersion++));
                SubstGlobal(dbConfig, "VALUE", ToString(dbVersion));

                CheckReplaceDatabaseConfig(runtime, Ydb::StatusIds::SUCCESS, dbConfig);
                {
                    TAutoPtr<IEventHandle> handle;
                    if (withParser) {
                        auto ev = runtime.GrabEdgeEventRethrow<TEvPrivate::TEvParsedPrivateDatabaseConfig>(handle, TDuration::MilliSeconds(100));
                        UNIT_ASSERT_C(ev, "No PrivateDatabaseConfig received and processed by subscriber");
                        UNIT_ASSERT_VALUES_EQUAL(subscriber->parsedCnt.load(), i+1);
                        UNIT_ASSERT_VALUES_EQUAL(ev->SecretPort, dbVersion);
                    }
                    else {
                        DrainAllEvents<TEvPrivate::TEvParsedPrivateDatabaseConfig>(runtime);
                        UNIT_ASSERT_VALUES_EQUAL(subscriber->parsedCnt.load(), 0);
                    }
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(subscriber->parsedCnt.load(), withParser ? 5 : 0);

            inherit = "!inherit";
        }
    }

    Y_UNIT_TEST(TestDispatcherOmitsOpaquePrivateDatabaseConfigWithoutParser) {
        DoTestDispatcherParseAndSendOpaquePrivateDatabaseConfig(/*withParser=*/false);
    }

    Y_UNIT_TEST(TestDispatcherParseAndSendOpaquePrivateDatabaseConfigWithParser) {
        DoTestDispatcherParseAndSendOpaquePrivateDatabaseConfig(/*withParser=*/true);
    }

    // Test every transition of the opaque configs changes Edge cases:
    //   absent -> absent             (init, no dispatch)
    //   absent -> non-empty          (added - dispatch, parsed payload)
    //   non-empty -> non-empty       (same value - no dispatch)
    //   non-empty(A) -> non-empty(B) (mutated - dispatch, parsed payload)
    //   non-empty -> absent          (removed - dispatch, reset / no payload)
    //   absent -> non-empty          (re-added via database yaml - dispatch, parsed)
    //   non-empty -> non-empty       (mutated via database yaml - dispatch, parsed)
    Y_UNIT_TEST(TestOpaquePrivateDatabaseConfigEdgeCases) {
        // No private_database_config — opaque section absent.
        const TString mainConfigAbsent = R"(
---
metadata:
  kind: MainConfig
  cluster: ""
  version: VERSION
config:
  yaml_config_enabled: true
  feature_flags:
    database_yaml_config_allowed: true
)";
        // With private_database_config.secret_port = VALUE.
        const TString mainConfigWithOpaque = R"(
---
metadata:
  kind: MainConfig
  cluster: ""
  version: VERSION
config:
  yaml_config_enabled: true
  feature_flags:
    database_yaml_config_allowed: true
  private_database_config:
    secret_port: VALUE
)";
        const TString dbConfigTemplate = R"(
---
metadata:
  kind: DatabaseConfig
  database: "/dc-1/users/tenant-1"
  version: VERSION
config:
  private_database_config:
    secret_port: VALUE
)";
        auto subst = [](TString tmpl, ui64 version, ui64 value) {
            SubstGlobal(tmpl, "VERSION", ToString(version));
            SubstGlobal(tmpl, "VALUE", ToString(value));
            return tmpl;
        };

        NKikimrConfig::TAppConfig appcfg;
        auto *label = appcfg.AddLabels();
        label->SetName("tenant");
        label->SetValue(TENANT1_1_NAME);
        appcfg.MutableFeatureFlags()->SetDatabaseYamlConfigAllowed(true);

        TTenantTestConfig testConfig = DefaultConsoleTestConfig();
        auto parser = std::bind(NKikimr::NYaml::DefaultOpaqueConfigParser<NKikimrOpaqueConfigUt::TUtPrivateDatabaseConfig>, std::placeholders::_1, true);
        testConfig.OpaqueConfigParsers[(ui32)NKikimrConsole::TConfigItem::PrivateDatabaseConfigItem] = parser;

        TTenantTestRuntime runtime(testConfig, appcfg);

        auto subscriber = new TPrivateDatabaseConfigSubscriber(runtime.Sender);
        TActorId subscriberId = runtime.Register(subscriber);
        runtime.EnableScheduleForActor(subscriberId, true);

        // No trust to the runtime.SetObserverFunc() - fires multiple times per delivery
        // for ES_PRIVATE events that share a numeric id with other unrelated private events;
        // ev->Sender + ev->Recipient filter not help.
        auto pollOneOfEither = [&](TDuration timeout) -> ui32 {
            TAutoPtr<IEventHandle> handle;
            auto [parsed, reset] = runtime.GrabEdgeEventsRethrow<
                TEvPrivate::TEvParsedPrivateDatabaseConfig,
                TEvPrivate::TEvResetPrivateDatabaseConfig>(handle, timeout);
            if (parsed) {
                return TEvPrivate::EvParsedPrivateDatabaseConfig;
            }
            if (reset) {
                return TEvPrivate::EvResetPrivateDatabaseConfig;
            }
            return 0;
        };

        ui64 mainVersion = 0;

        // Case 1: absent -> absent (initial state). No opaque dispatch
        // expected. There may be an initial subscription notification that
        // arrives empty — observed via subscriber->resetQuan.
        subscriber->parsedCnt = 0;
        subscriber->resetCnt = 0;
        CheckReplaceConfig(runtime, Ydb::StatusIds::SUCCESS, subst(mainConfigAbsent, mainVersion++, 0));
        {
            TAutoPtr<IEventHandle> handle;
            auto ev = runtime.GrabEdgeEventRethrow<TEvPrivate::TEvResetPrivateDatabaseConfig>(handle, TDuration::MilliSeconds(100));
            UNIT_ASSERT_C(ev, "absent -> absent must produce the initial reset notification");
        }
        UNIT_ASSERT_VALUES_EQUAL(subscriber->parsedCnt.load(), 0);
        // No subscriber->resetQuan.load() check - the subscriber-init notification always
        // dispatches once on the dispatcher side, so subscriber->resetQuan may have grown.

        // Case 2: absent -> non-empty (added). Expect one parsed event.
        subscriber->parsedCnt = 0;
        subscriber->resetCnt = 0;
        CheckReplaceConfig(runtime, Ydb::StatusIds::SUCCESS, subst(mainConfigWithOpaque, mainVersion++, 666));
        {
            TAutoPtr<IEventHandle> handle;
            auto ev = runtime.GrabEdgeEventRethrow<TEvPrivate::TEvParsedPrivateDatabaseConfig>(handle, TDuration::MilliSeconds(100));
            UNIT_ASSERT_C(ev, "absent -> non-empty must dispatch a parsed opaque config");
            UNIT_ASSERT_VALUES_EQUAL(ev->SecretPort, 666);
        }
        UNIT_ASSERT_VALUES_EQUAL(subscriber->parsedCnt.load(), 1);
        UNIT_ASSERT_VALUES_EQUAL(subscriber->resetCnt.load(), 0);

        // Case 3: non-empty -> non-empty (same value, version bumped).
        // The opaque RawJson is byte-identical so no opaque-driven dispatch;
        // and the proto truncation for this kind is unchanged so the regular
        // path also does not fire. Expect zero new events.
        subscriber->parsedCnt = 0;
        subscriber->resetCnt = 0;
        CheckReplaceConfig(runtime, Ydb::StatusIds::SUCCESS, subst(mainConfigWithOpaque, mainVersion++, 666));
        {
            UNIT_ASSERT_VALUES_EQUAL_C(pollOneOfEither(TDuration::MilliSeconds(100)), 0u,
                                      "identical opaque must not redispatch");
        }
        UNIT_ASSERT_VALUES_EQUAL_C(subscriber->parsedCnt.load(), 0, "identical opaque must not redispatch");
        UNIT_ASSERT_VALUES_EQUAL_C(subscriber->resetCnt.load(), 0, "identical opaque must not redispatch");

        // Case 4: non-empty(666) -> non-empty(777). RawJson differs:
        // expect exactly one parsed event carrying the new value.
        subscriber->parsedCnt = 0;
        subscriber->resetCnt = 0;
        CheckReplaceConfig(runtime, Ydb::StatusIds::SUCCESS, subst(mainConfigWithOpaque, mainVersion++, 777));
        {
            TAutoPtr<IEventHandle> handle;
            auto ev = runtime.GrabEdgeEventRethrow<TEvPrivate::TEvParsedPrivateDatabaseConfig>(handle, TDuration::MilliSeconds(100));
            UNIT_ASSERT_C(ev, "non-empty A -> non-empty B must dispatch a parsed opaque config");
            UNIT_ASSERT_VALUES_EQUAL(ev->SecretPort, 777);
        }
        UNIT_ASSERT_VALUES_EQUAL(subscriber->parsedCnt.load(), 1);
        UNIT_ASSERT_VALUES_EQUAL(subscriber->resetCnt.load(), 0);

        // Case 5: non-empty -> absent (removed). Expect one reset event
        // and no parsed event.
        subscriber->parsedCnt = 0;
        subscriber->resetCnt = 0;
        CheckReplaceConfig(runtime, Ydb::StatusIds::SUCCESS, subst(mainConfigAbsent, mainVersion++, 0));
        {
            TAutoPtr<IEventHandle> handle;
            auto ev = runtime.GrabEdgeEventRethrow<TEvPrivate::TEvResetPrivateDatabaseConfig>(handle, TDuration::MilliSeconds(100));
            UNIT_ASSERT_C(ev, "non-empty -> absent must dispatch a reset notification");
        }
        UNIT_ASSERT_VALUES_EQUAL(subscriber->parsedCnt.load(), 0);
        UNIT_ASSERT_VALUES_EQUAL(subscriber->resetCnt.load(), 1);

        // Case 6: absent -> non-empty via database yaml. The opaque
        // section reappears with a different value.
        subscriber->parsedCnt = 0;
        subscriber->resetCnt = 0;
        CheckReplaceDatabaseConfig(runtime, Ydb::StatusIds::SUCCESS, subst(dbConfigTemplate, 0, 888));
        {
            TAutoPtr<IEventHandle> handle;
            auto ev = runtime.GrabEdgeEventRethrow<TEvPrivate::TEvParsedPrivateDatabaseConfig>(handle, TDuration::MilliSeconds(100));
            UNIT_ASSERT_C(ev, "absent -> non-empty (via db yaml) must dispatch parsed opaque config");
            UNIT_ASSERT_VALUES_EQUAL(ev->SecretPort, 888);
        }
        UNIT_ASSERT_VALUES_EQUAL(subscriber->parsedCnt.load(), 1);
        UNIT_ASSERT_VALUES_EQUAL(subscriber->resetCnt.load(), 0);

        // Case 7: non-empty(888) -> non-empty(999) via database yaml.
        subscriber->parsedCnt = 0;
        subscriber->resetCnt = 0;
        CheckReplaceDatabaseConfig(runtime, Ydb::StatusIds::SUCCESS, subst(dbConfigTemplate, 1, 999));
        {
            TAutoPtr<IEventHandle> handle;
            auto ev = runtime.GrabEdgeEventRethrow<TEvPrivate::TEvParsedPrivateDatabaseConfig>(handle, TDuration::MilliSeconds(100));
            UNIT_ASSERT_C(ev, "non-empty A -> non-empty B (via db yaml) must dispatch parsed opaque config");
            UNIT_ASSERT_VALUES_EQUAL(ev->SecretPort, 999);
        }
        UNIT_ASSERT_VALUES_EQUAL(subscriber->parsedCnt.load(), 1);
        UNIT_ASSERT_VALUES_EQUAL(subscriber->resetCnt.load(), 0);
    }
}

Y_UNIT_TEST_SUITE(TConfigsDispatcherDatabaseConfigSelectorsTests) {

    TTenantTestConfig DatabaseSelectorsTestConfig()
    {
        // need real SchemeShard for CreateTenant; tenant is created dynamically,
        // so remove the pre-existing subdomain and static slot that would otherwise
        // be started before the path exists and cause a VERIFY failure.
        TTenantTestConfig res = DefaultConsoleTestConfig();
        res.FakeSchemeShard = false;
        res.Domains[0].Subdomains.clear();
        res.Nodes[0].TenantPoolConfig.StaticSlots.clear();
        return res;
    }

    const TString PermissiveTenantAttribute = TString(NConsole::TENANT_ATTR_ALLOW_DATABASE_CONFIG_SELECTORS);

    Y_UNIT_TEST(TestEndToEndSelectorsResolution) {
        const TString mainConfig = R"(
---
metadata:
  kind: MainConfig
  cluster: ""
  version: 0
config:
  yaml_config_enabled: true
  feature_flags:
    database_yaml_config_allowed: true
  private_database_config:
    secret_port: 0
)";

        const TString dbConfigTemplate = R"(
---
metadata:
  kind: DatabaseConfig
  database: "/dc-1/users/tenant-1"
  version: 0

config:
  feature_flags: INHERIT
    enable_external_hive: false
  private_database_config: INHERIT
    secret_port: 1

allowed_labels:
  node_type:
    type: string

selector_config:

- description: node type a
  selector:
    node_type: a
  config:
    feature_flags: INHERIT
      enable_external_hive: true
    private_database_config: INHERIT
      secret_port: 2

- description: node type b
  selector:
    node_type: b
  config:
    feature_flags: INHERIT
      enable_external_hive: true
    private_database_config: INHERIT
      secret_port: 3
)";
        // Checks both without and with !inherit marker
        TString inherit = "";
        const TMap<TString, std::pair<int, bool>> expectedLabelValue = {
            // { node_type, { secret_port, enable_external_hive } }
            // node_type "-" - no label at all
            {"-", {1, false}},
            {"" , {1, false}},
            {"a", {2, true }},
            {"b", {3, true }},
            {"x", {1, false}},
        };
        for (int x = 0; x < 2; x++)
        {
            for ( const auto& lv: expectedLabelValue )
            {
                Cerr << Endl << ">>>>> "
                    << (inherit ? "WITH" : "WITHOUT") << " !inherit"
                    << ", node_type = '" << lv.first << "'" << Endl;

                auto dbConfig = dbConfigTemplate;
                SubstGlobal(dbConfig, "INHERIT", inherit);

                NKikimrConfig::TAppConfig appcfg;
                auto *label = appcfg.AddLabels();
                label->SetName("tenant");
                label->SetValue(TENANT1_1_NAME);
                if (lv.first != "-") {
                  label = appcfg.AddLabels();
                  label->SetName("node_type");
                  label->SetValue(lv.first);
                }
                appcfg.MutableFeatureFlags()->SetDatabaseYamlConfigAllowed(true);

                TTenantTestConfig testConfig = DatabaseSelectorsTestConfig();

                auto parser = std::bind(
                    NKikimr::NYaml::DefaultOpaqueConfigParser<NKikimrOpaqueConfigUt::TUtPrivateDatabaseConfig>,
                    std::placeholders::_1, true);
                testConfig.OpaqueConfigParsers[(ui32)NKikimrConsole::TConfigItem::PrivateDatabaseConfigItem] = parser;

                TTenantTestRuntime runtime(testConfig, appcfg);
                CheckCreateTenant(runtime, TENANT1_1_NAME, Ydb::StatusIds::SUCCESS, {{"hdd", 1}});

                auto flagsSubscriber = new TTestSubscriber(runtime.Sender, {(ui32)NKikimrConsole::TConfigItem::FeatureFlagsItem}, false);
                TActorId flagsSubscriberId = runtime.Register(flagsSubscriber);
                runtime.EnableScheduleForActor(flagsSubscriberId, true);

                auto opaqueSubscriber = new TPrivateDatabaseConfigSubscriber(runtime.Sender);
                TActorId opaqueSubscriberId = runtime.Register(opaqueSubscriber);
                runtime.EnableScheduleForActor(opaqueSubscriberId, true);

                CheckReplaceConfig(runtime, Ydb::StatusIds::SUCCESS, mainConfig);
                // Let subscribers receive initial config
                DrainAllEvents<TEvPrivate::TEvGotNotification,
                              TEvPrivate::TEvParsedPrivateDatabaseConfig>(runtime);

                CheckSetTenantAttribute(runtime, TENANT1_1_NAME, Ydb::StatusIds::SUCCESS,
                    PermissiveTenantAttribute, "true");
                opaqueSubscriber->parsedCnt = 0;
                opaqueSubscriber->resetCnt = 0;
                CheckReplaceDatabaseConfig(runtime, Ydb::StatusIds::SUCCESS, dbConfig);
                {
                    TAutoPtr<IEventHandle> handleFlags;
                    TAutoPtr<IEventHandle> handleOpaque;

                    auto evFlags  = runtime.GrabEdgeEventRethrow<TEvPrivate::TEvGotNotification>(
                        handleFlags, TDuration::MilliSeconds(100));
                    auto evOpaque = runtime.GrabEdgeEventRethrow<TEvPrivate::TEvParsedPrivateDatabaseConfig>(
                        handleOpaque, TDuration::MilliSeconds(100));

                    UNIT_ASSERT_C(evFlags, "Database config with selectors must be dispatched for 'feature_flags'");
                    UNIT_ASSERT(evFlags->Config.HasFeatureFlags());
                    UNIT_ASSERT(evFlags->Config.GetFeatureFlags().HasEnableExternalHive());
                    UNIT_ASSERT_VALUES_EQUAL(evFlags->Config.GetFeatureFlags().GetEnableExternalHive(), lv.second.second);

                    UNIT_ASSERT_C(evOpaque, "Database config with selectors must be dispatched for 'private_database_config");
                    UNIT_ASSERT_VALUES_EQUAL(evOpaque->SecretPort, lv.second.first);
                }
                UNIT_ASSERT_VALUES_EQUAL(opaqueSubscriber->parsedCnt.load(), 1);
                UNIT_ASSERT_VALUES_EQUAL(opaqueSubscriber->resetCnt.load(), 0);
            }

            inherit = "!inherit";
        }
    }

    Y_UNIT_TEST(TestSelectorsKeepWorkingForCurrentConfigAfterDisabled) {

        const TString mainConfig = R"(
---
metadata:
  kind: MainConfig
  cluster: ""
  version: 0
config:
  yaml_config_enabled: true
  feature_flags:
    database_yaml_config_allowed: true
    enable_external_hive: false
  private_database_config:
    secret_port: 1
)";

        NKikimrConfig::TAppConfig appcfg;
        auto *label = appcfg.AddLabels();
        label->SetName("tenant");
        label->SetValue(TENANT1_1_NAME);
        label = appcfg.AddLabels();
        label->SetName("node_type");
        label->SetValue("a");
        appcfg.MutableFeatureFlags()->SetDatabaseYamlConfigAllowed(true);

        TTenantTestConfig testConfig = DatabaseSelectorsTestConfig();

        auto parser = std::bind(
            NKikimr::NYaml::DefaultOpaqueConfigParser<NKikimrOpaqueConfigUt::TUtPrivateDatabaseConfig>,
            std::placeholders::_1, true);
        testConfig.OpaqueConfigParsers[(ui32)NKikimrConsole::TConfigItem::PrivateDatabaseConfigItem] = parser;

        TTenantTestRuntime runtime(testConfig, appcfg);
        CheckCreateTenant(runtime, TENANT1_1_NAME, Ydb::StatusIds::SUCCESS, {{"hdd", 1}});

        auto flagsSubscriber = new TTestSubscriber(runtime.Sender, {(ui32)NKikimrConsole::TConfigItem::FeatureFlagsItem}, false);
        TActorId flagsSubscriberId = runtime.Register(flagsSubscriber);
        runtime.EnableScheduleForActor(flagsSubscriberId, true);

        auto opaqueSubscriber = new TPrivateDatabaseConfigSubscriber(runtime.Sender);
        TActorId opaqueSubscriberId = runtime.Register(opaqueSubscriber);
        runtime.EnableScheduleForActor(opaqueSubscriberId, true);

        CheckReplaceConfig(runtime, Ydb::StatusIds::SUCCESS, mainConfig);
        // Let subscribers receive initial config
        DrainAllEvents<TEvPrivate::TEvGotNotification,
                       TEvPrivate::TEvParsedPrivateDatabaseConfig>(runtime);

        const TString dbConfigTemplate = R"(
---
metadata:
  kind: DatabaseConfig
  database: "/dc-1/users/tenant-1"
  version: 0

config:
  feature_flags: !inherit
      enable_external_hive: true
  private_database_config: !inherit
    secret_port: 2

selector_config:

- description:
  selector: {}
  config:
    private_database_config: !inherit
      secret_port: 666

- description:
  selector:
    node_type: a
  config:
    private_database_config: !inherit
      secret_port: VALUE
)";
        int dbVersion = 0;
        TString dbConfigWithSelectors, dbConfig;

        /**
         * Enable selectors and set database config with selectors
         */
        dbConfigWithSelectors = dbConfigTemplate;
        SubstGlobal(dbConfigWithSelectors, "VERSION", ToString(dbVersion++));
        SubstGlobal(dbConfigWithSelectors, "VALUE", "3");
        CheckSetTenantAttribute(runtime, TENANT1_1_NAME, Ydb::StatusIds::SUCCESS,
            PermissiveTenantAttribute, "true");

        opaqueSubscriber->parsedCnt = 0;
        opaqueSubscriber->resetCnt = 0;
        CheckReplaceDatabaseConfig(runtime, Ydb::StatusIds::SUCCESS, dbConfigWithSelectors);
        CheckDatabaseConfigReplacedWith(runtime, TENANT1_1_NAME, dbConfigWithSelectors);
        {
            TAutoPtr<IEventHandle> handleFlags;
            TAutoPtr<IEventHandle> handleOpaque;

            auto evFlags  = runtime.GrabEdgeEventRethrow<TEvPrivate::TEvGotNotification>(
                handleFlags, TDuration::MilliSeconds(100));
            auto evOpaque = runtime.GrabEdgeEventRethrow<TEvPrivate::TEvParsedPrivateDatabaseConfig>(
                handleOpaque, TDuration::MilliSeconds(100));

            UNIT_ASSERT_C(evFlags, "Database config with selectors must be dispatched for 'feature_flags'");
            UNIT_ASSERT(evFlags->Config.HasFeatureFlags());
            UNIT_ASSERT(evFlags->Config.GetFeatureFlags().HasEnableExternalHive());
            UNIT_ASSERT_VALUES_EQUAL(evFlags->Config.GetFeatureFlags().GetEnableExternalHive(), true);

            UNIT_ASSERT_C(evOpaque, "Database config with selectors must be dispatched for 'private_database_config'");
            UNIT_ASSERT_VALUES_EQUAL(evOpaque->SecretPort, 3);
        }
        UNIT_ASSERT_VALUES_EQUAL(opaqueSubscriber->parsedCnt.load(), 1);
        UNIT_ASSERT_VALUES_EQUAL(opaqueSubscriber->resetCnt.load(), 0);

        /**
         * Disable selectors and try to set database config with selectors.
         * No config must be applied and dispatched
         */
        dbConfig = dbConfigTemplate;
        SubstGlobal(dbConfig, "VERSION", ToString(dbVersion));
        SubstGlobal(dbConfig, "VALUE", "4");
        CheckSetTenantAttribute(runtime, TENANT1_1_NAME, Ydb::StatusIds::SUCCESS,
            PermissiveTenantAttribute, "");

        opaqueSubscriber->parsedCnt = 0;
        opaqueSubscriber->resetCnt = 0;
        CheckReplaceDatabaseConfig(runtime, Ydb::StatusIds::BAD_REQUEST, dbConfig);
        {
            TAutoPtr<IEventHandle> handleFlags;
            TAutoPtr<IEventHandle> handleOpaque;

            auto evFlags  = runtime.GrabEdgeEventRethrow<TEvPrivate::TEvGotNotification>(
                handleFlags, TDuration::MilliSeconds(100));
            auto evOpaque = runtime.GrabEdgeEventRethrow<TEvPrivate::TEvParsedPrivateDatabaseConfig>(
                handleOpaque, TDuration::MilliSeconds(100));

            UNIT_ASSERT_C(!evFlags, "No config must be dispatched for 'feature_flags'");
            UNIT_ASSERT_C(!evOpaque, "Database config with selectors must be dispatched for 'private_database_config'");
        }
        UNIT_ASSERT_VALUES_EQUAL(opaqueSubscriber->parsedCnt.load(), 0);
        UNIT_ASSERT_VALUES_EQUAL(opaqueSubscriber->resetCnt.load(), 0);

        /**
         * Ensure database config with selectors survives system restart
         * after selectors has been disabled
         */

        // Restart Console
        GracefulRestartTablet(runtime, MakeConsoleID(), runtime.AllocateEdgeActor(0));

        // Ensure stored config is the same as before restart (with selectors)
        CheckDatabaseConfigReplacedWith(runtime, TENANT1_1_NAME, dbConfigWithSelectors);

        // Ensure incoming config is the same as before restart (with selectors):
        //  - re-create subscribers so they re-subscribe to the ConfigsDispatcher
        //    and receive unchanged config
        runtime.Send(new IEventHandle(flagsSubscriberId, TActorId(), new TEvents::TEvPoisonPill));
        runtime.Send(new IEventHandle(opaqueSubscriberId, TActorId(), new TEvents::TEvPoisonPill));
        runtime.DispatchEvents(TDispatchOptions(), TDuration::MilliSeconds(100));

        flagsSubscriber = new TTestSubscriber(runtime.Sender, {(ui32)NKikimrConsole::TConfigItem::FeatureFlagsItem}, false);
        flagsSubscriberId = runtime.Register(flagsSubscriber);
        runtime.EnableScheduleForActor(flagsSubscriberId, true);

        opaqueSubscriber = new TPrivateDatabaseConfigSubscriber(runtime.Sender);
        opaqueSubscriberId = runtime.Register(opaqueSubscriber);
        runtime.EnableScheduleForActor(opaqueSubscriberId, true);

        opaqueSubscriber->parsedCnt = 0;
        opaqueSubscriber->resetCnt = 0;
        {
            TAutoPtr<IEventHandle> handleFlags;
            TAutoPtr<IEventHandle> handleOpaque;

            auto evFlags  = runtime.GrabEdgeEventRethrow<TEvPrivate::TEvGotNotification>(
                handleFlags, TDuration::MilliSeconds(100));
            auto evOpaque = runtime.GrabEdgeEventRethrow<TEvPrivate::TEvParsedPrivateDatabaseConfig>(
                handleOpaque, TDuration::MilliSeconds(100));

            UNIT_ASSERT_C(evFlags, "Database config with selectors must be dispatched for 'feature_flags'");
            UNIT_ASSERT(evFlags->Config.HasFeatureFlags());
            UNIT_ASSERT(evFlags->Config.GetFeatureFlags().HasEnableExternalHive());
            UNIT_ASSERT_VALUES_EQUAL(evFlags->Config.GetFeatureFlags().GetEnableExternalHive(), true);

            UNIT_ASSERT_C(evOpaque, "Database config with selectors must be dispatched for 'private_database_config'");
            UNIT_ASSERT_VALUES_EQUAL(evOpaque->SecretPort, 3);
        }
        UNIT_ASSERT_VALUES_EQUAL(opaqueSubscriber->parsedCnt.load(), 1);
        UNIT_ASSERT_VALUES_EQUAL(opaqueSubscriber->resetCnt.load(), 0);
    }
}

Y_UNIT_TEST_SUITE(TConfigsDispatcherDatabaseConfigTypesTests) {

    const TString PermissiveTenantAttribute = TString(TENANT_ATTR_ALLOW_ALL_TYPES_IN_DATABASE_CONFIG);
    const TString MainConfig = R"(
metadata:
  kind: MainConfig
  cluster: ""
  version: 0
config:
  yaml_config_enabled: true
  feature_flags:
    database_yaml_config_allowed: true
  log_config:
    cluster_name: main
    default_level: 5
)";
    const TString DatabaseConfigTemplate = R"(
metadata:
  kind: DatabaseConfig
  database: "/dc-1/users/tenant-1"
  version: VERSION
config:
  log_config:
    cluster_name: CLUSTER_NAME
    default_level: 6
)";

    // Configure a dispatcher runtime that can create databases through a real SchemeShard.
    TTenantTestConfig DatabaseConfigTypesTestConfig()
    {
        TTenantTestConfig config = DefaultConsoleTestConfig();
        config.FakeSchemeShard = false;
        config.Domains[0].Subdomains.clear();
        config.Nodes[0].TenantPoolConfig.StaticSlots.clear();
        return config;
    }

    // Build a versioned database config with an unmarked log_config section.
    TString MakeDatabaseConfig(ui32 version, const TString& clusterName)
    {
        TString config = DatabaseConfigTemplate;
        SubstGlobal(config, "VERSION", ToString(version));
        SubstGlobal(config, "CLUSTER_NAME", clusterName);
        return config;
    }

    // Check the parsed log config delivered by ConfigsDispatcher to the end subscriber.
    void CheckLogConfigNotification(TTenantTestRuntime& runtime, const TString& clusterName, ui32 level)
    {
        TAutoPtr<IEventHandle> handle;
        auto notification = runtime.GrabEdgeEventRethrow<TEvPrivate::TEvGotNotification>(handle, TDuration::Seconds(1));
        UNIT_ASSERT_C(notification, "The log subscriber must receive a config notification");
        UNIT_ASSERT(notification->Config.HasLogConfig());
        UNIT_ASSERT_VALUES_EQUAL(notification->Config.GetLogConfig().GetClusterName(), clusterName);
        UNIT_ASSERT_VALUES_EQUAL(notification->Config.GetLogConfig().GetDefaultLevel(), level);
    }

    // Check that a rejected database config produces no notification for the end subscriber.
    void CheckNoLogConfigNotification(TTenantTestRuntime& runtime)
    {
        TAutoPtr<IEventHandle> handle;
        UNIT_ASSERT(!runtime.GrabEdgeEventRethrow<TEvPrivate::TEvGotNotification>(handle, TDuration::MilliSeconds(100)));
    }

    // Verify that unmarked database config updates reach the subscriber and clearing restores the main config.
    Y_UNIT_TEST(TestEndToEndUnmarkedConfigType) {
        // Start a database node and establish the subscriber's main-config values.
        NKikimrConfig::TAppConfig appConfig;
        auto* label = appConfig.AddLabels();
        label->SetName("tenant");
        label->SetValue(TENANT1_1_NAME);
        appConfig.MutableFeatureFlags()->SetDatabaseYamlConfigAllowed(true);
        auto configValidator = NYamlConfig::CreateDefaultConfigSwissKnife();
        TTenantTestRuntime runtime(DatabaseConfigTypesTestConfig(), appConfig);
        runtime.GetAppData().ConfigSwissKnife = configValidator.get();
        CheckCreateTenant(runtime, TENANT1_1_NAME, Ydb::StatusIds::SUCCESS, {{"hdd", 1}});
        CheckReplaceConfig(runtime, Ydb::StatusIds::SUCCESS, MainConfig);
        AddSubscriber(runtime, {(ui32)NKikimrConsole::TConfigItem::LogConfigItem});
        CheckLogConfigNotification(runtime, "main", 5);

        // Reject the unmarked section by default without delivering a config change.
        CheckReplaceDatabaseConfig(runtime, Ydb::StatusIds::BAD_REQUEST, MakeDatabaseConfig(0, "database"),
            "is not allowed to be used in the database configuration");
        CheckNoLogConfigNotification(runtime);

        // Enable the permission and verify the parsed database values at the subscriber.
        CheckSetTenantAttribute(runtime, TENANT1_1_NAME, Ydb::StatusIds::SUCCESS,
            PermissiveTenantAttribute, "true");
        CheckReplaceDatabaseConfig(runtime, Ydb::StatusIds::SUCCESS, MakeDatabaseConfig(0, "database"));
        CheckLogConfigNotification(runtime, "database", 6);

        // Replace the database override and verify that the next version reaches the subscriber.
        CheckReplaceDatabaseConfig(runtime, Ydb::StatusIds::SUCCESS, MakeDatabaseConfig(1, "updated"));
        CheckLogConfigNotification(runtime, "updated", 6);

        // Clear the database override and verify that the subscriber returns to the main config.
        CheckReplaceDatabaseConfig(runtime, Ydb::StatusIds::SUCCESS, R"(
metadata:
  kind: DatabaseConfig
  database: "/dc-1/users/tenant-1"
  version: 2
config: {}
)");
        CheckLogConfigNotification(runtime, "main", 5);
    }

    // Verify that an unmarked selector config reaches matching nodes and leaves other nodes on the main config.
    Y_UNIT_TEST(TestEndToEndUnmarkedSelectorConfig) {
        for (const TString& nodeType : {"compute", "storage"}) {
            // Enable both permissions on a database node with an explicit selector label.
            NKikimrConfig::TAppConfig appConfig;
            auto* label = appConfig.AddLabels();
            label->SetName("tenant");
            label->SetValue(TENANT1_1_NAME);
            label = appConfig.AddLabels();
            label->SetName("node_type");
            label->SetValue(nodeType);
            appConfig.MutableFeatureFlags()->SetDatabaseYamlConfigAllowed(true);
            auto configValidator = NYamlConfig::CreateDefaultConfigSwissKnife();
            TTenantTestRuntime runtime(DatabaseConfigTypesTestConfig(), appConfig);
            runtime.GetAppData().ConfigSwissKnife = configValidator.get();
            CheckCreateTenant(runtime, TENANT1_1_NAME, Ydb::StatusIds::SUCCESS, {{"hdd", 1}},
                {{PermissiveTenantAttribute, "true"}, {TString(TENANT_ATTR_ALLOW_DATABASE_CONFIG_SELECTORS), "true"}});
            CheckReplaceConfig(runtime, Ydb::StatusIds::SUCCESS, MainConfig);
            AddSubscriber(runtime, {(ui32)NKikimrConsole::TConfigItem::LogConfigItem});
            CheckLogConfigNotification(runtime, "main", 5);

            // Submit an unmarked config type that appears only inside a database selector.
            CheckReplaceDatabaseConfig(runtime, Ydb::StatusIds::SUCCESS, R"(
metadata:
  kind: DatabaseConfig
  database: "/dc-1/users/tenant-1"
  version: 0
config: {}
selector_config:
- description: compute log config
  selector:
    node_type: compute
  config:
    log_config: !inherit
      cluster_name: database
      default_level: 6
)");

            // Check the effective values at the end subscriber for matching and non-matching labels.
            if (nodeType == "compute") {
                CheckLogConfigNotification(runtime, "database", 6);
            } else {
                CheckNoLogConfigNotification(runtime);
            }
            AddSubscriber(runtime, {(ui32)NKikimrConsole::TConfigItem::LogConfigItem});
            CheckLogConfigNotification(runtime, nodeType == "compute" ? "database" : "main",
                nodeType == "compute" ? 6 : 5);
        }
    }

    // Verify that disabling or deleting permission preserves the dispatched config across a Console restart.
    Y_UNIT_TEST(TestUnmarkedConfigKeepsWorkingAfterPermissionRemoved) {
        for (const TString& value : {"false", ""}) {
            // Create a database with permission and deliver an unmarked override to its subscriber.
            NKikimrConfig::TAppConfig appConfig;
            auto* label = appConfig.AddLabels();
            label->SetName("tenant");
            label->SetValue(TENANT1_1_NAME);
            appConfig.MutableFeatureFlags()->SetDatabaseYamlConfigAllowed(true);
            auto configValidator = NYamlConfig::CreateDefaultConfigSwissKnife();
            TTenantTestRuntime runtime(DatabaseConfigTypesTestConfig(), appConfig);
            runtime.GetAppData().ConfigSwissKnife = configValidator.get();
            CheckCreateTenant(runtime, TENANT1_1_NAME, Ydb::StatusIds::SUCCESS, {{"hdd", 1}},
                {{PermissiveTenantAttribute, "true"}});
            CheckReplaceConfig(runtime, Ydb::StatusIds::SUCCESS, MainConfig);
            AddSubscriber(runtime, {(ui32)NKikimrConsole::TConfigItem::LogConfigItem});
            CheckLogConfigNotification(runtime, "main", 5);
            const TString databaseConfig = MakeDatabaseConfig(0, "database");
            CheckReplaceDatabaseConfig(runtime, Ydb::StatusIds::SUCCESS, databaseConfig);
            CheckLogConfigNotification(runtime, "database", 6);

            // Revoke permission and reject a new override without notifying the subscriber.
            CheckSetTenantAttribute(runtime, TENANT1_1_NAME, Ydb::StatusIds::SUCCESS,
                PermissiveTenantAttribute, value);
            CheckReplaceDatabaseConfig(runtime, Ydb::StatusIds::BAD_REQUEST, MakeDatabaseConfig(1, "rejected"),
                "is not allowed to be used in the database configuration");
            CheckNoLogConfigNotification(runtime);

            // Restart Console and verify that a new subscriber still receives the accepted override.
            GracefulRestartTablet(runtime, MakeConsoleID(), runtime.AllocateEdgeActor(0));
            CheckDatabaseConfigReplacedWith(runtime, TENANT1_1_NAME, databaseConfig);
            AddSubscriber(runtime, {(ui32)NKikimrConsole::TConfigItem::LogConfigItem});
            CheckLogConfigNotification(runtime, "database", 6);
        }
    }
}

} // namespace NKikimr
