#pragma once

#include <ydb/library/actors/core/actorsystem.h>
#include <ydb/library/actors/core/interconnect.h>
#include <ydb/library/actors/core/executor_pool_basic.h>
#include <ydb/library/actors/core/executor_pool_io.h>
#include <ydb/library/actors/core/scheduler_basic.h>
#include <ydb/library/actors/core/mailbox.h>
#include <ydb/library/actors/dnsresolver/dnsresolver.h>

#include <ydb/library/actors/interconnect/handshake_broker.h>
#include <ydb/library/actors/interconnect/interconnect_tcp_server.h>
#include <ydb/library/actors/interconnect/interconnect_tcp_proxy.h>
#include <ydb/library/actors/interconnect/interconnect_proxy_wrapper.h>
#include <ydb/library/actors/interconnect/interconnect_uring_engine_client.h>
#include <ydb/library/actors/interconnect/rdma/mem_pool.h>
#include <ydb/library/actors/interconnect/rdma/cq_actor/cq_actor.h>

#include <library/cpp/logger/backend.h>

#include <util/generic/maybe.h>
#include <util/generic/yexception.h>
#include <util/string/cast.h>
#include <util/system/env.h>
#include <util/system/event.h>
#include <util/system/sanitizers.h>

#include "tls/tls.h"

using namespace NActors;

class TNode {
    TMaybe<TTempFile> CaFile;
    THolder<TActorSystem> ActorSystem;
    TInterconnectProxyCommon::TPtr Common;

public:
    using TLogBackendFactory = std::function<TAutoPtr<TLogBackend>()>;
    // Location of every node in the nameserver table; the node's own entry also gives Common->LocalDataCenter,
    // the way the production startup code derives it from the static node table.
    using TLocationProvider = std::function<TNodeLocation(ui32)>;

    static constexpr ui32 DefaultInflight() { return 512 * 1024; }
    TNode(ui32 nodeId, ui32 numNodes, const THashMap<ui32, ui16>& nodeToPort, const TString& address,
          NMonitoring::TDynamicCounterPtr counters, TDuration deadPeerTimeout,
          TChannelsConfig channelsSettings = TChannelsConfig(),
          ui32 numDynamicNodes = 0, ui32 numThreads = 1,
          TIntrusivePtr<NLog::TSettings> loggerSettings = nullptr, ui32 inflight = DefaultInflight(),
          ESocketSendOptimization sendOpt = ESocketSendOptimization::DISABLED,
          bool withTls = false, std::function<IActor*(ui32)> checkerFactory = {},
          NInterconnect::NRdma::ECqMode rdmaCqMode = NInterconnect::NRdma::ECqMode::EVENT,
          bool withRdma = true,
          std::function<void(ui32, TInterconnectSettings&)> settingsCustomizer = {},
          TLogBackendFactory logBackendFactory = {},
          TVector<ui32> interconnectSessionPoolIds = {0},
          TLocationProvider locationProvider = {}) {
        TActorSystemSetup setup;
        setup.NodeId = nodeId;
        setup.ExecutorsCount = 2;
        setup.Executors.Reset(new TAutoPtr<IExecutorPool>[setup.ExecutorsCount]);
        setup.Executors[0].Reset(new TBasicExecutorPool(0, numThreads, 20 /* magic number */));
        setup.Executors[1].Reset(new TIOExecutorPool(1, 1));
        setup.Scheduler.Reset(new TBasicSchedulerThread());
        const ui32 interconnectPoolId = 0;
        const TInterconnectSessionPoolMapping interconnectSessionPoolMapping(
            std::move(interconnectSessionPoolIds));

        Common = MakeIntrusive<TInterconnectProxyCommon>();
        auto& common = Common;
        // Start() returns before the listener actor has bound its socket.
        // A one-shot send during this window can fail the initial handshake.
        TManualEvent listenerReady;
        common->InitWhiteboard = [listenerReady](ui16, TActorSystem*) mutable {
            listenerReady.Signal();
        };
        common->NameserviceId = GetNameserviceActorId();
        common->MonCounters = counters->GetSubgroup("nodeId", ToString(nodeId));
        common->ChannelsConfig = channelsSettings;
        common->ClusterUUID = "cluster";
        common->AcceptUUID = {common->ClusterUUID};
        common->TechnicalSelfHostName = address;
        common->Settings.Handshake = NSan::PlainOrUnderSanitizer(
            TDuration::Seconds(1), TDuration::Seconds(15));
        common->Settings.DeadPeer = deadPeerTimeout;
        common->Settings.CloseOnIdle = TDuration::Minutes(1);
        common->Settings.SendBufferDieLimitInMB = 512;
        common->Settings.TotalInflightAmountOfData = inflight;
        common->Settings.TCPSocketBufferSize = 2048 * 1024;
        common->Settings.SocketSendOptimization = sendOpt;
        common->OutgoingHandshakeInflightLimit = 3;
        if (locationProvider) {
            common->LocalDataCenter = locationProvider(nodeId).GetDataCenter();
        }
        if (settingsCustomizer) {
            settingsCustomizer(nodeId, common->Settings);
        }
        setup.InterconnectCollectSubscriptionStackTrace = common->Settings.CollectSubscriptionStackTrace;

        if (common->Settings.V2.Threads) {
            // Mirror production: the engine is created up front whenever Threads is non-zero (regardless of
            // Settings.V2.Enable, which only gates handshake negotiation and may be flipped at runtime) and
            // published in Common; OnActorSystemCreated installs its actor-system client. Shard
            // count is overridable via YDB_IC_V2_SHARDS so tests can force many connections onto one ring.
            if (const TString s = GetEnv("YDB_IC_V2_SHARDS"); !s.empty()) {
                common->Settings.V2.Threads = FromString<ui32>(s);
            }
            if (const TString s = GetEnv("YDB_IC_V2_RINGS_PER_SHARD"); !s.empty()) {
                common->Settings.V2.RingsPerShard = FromString<ui32>(s);
            }
            common->UringEngineV2 = CreateUringEngine(common);
            setup.OnActorSystemCreated.push_back([common = common](TActorSystem *actorSystem) {
                if (const auto& engine = common->UringEngineV2) {
                    engine->SetClient(CreateUringEngineClient(*common, actorSystem));
                }
            });
        }

        #if !defined(_msan_enabled_)
        if (withRdma) {
            common->RdmaMemPool = NInterconnect::NRdma::CreateSlotMemPool(nullptr, {});
            setup.RcBufAllocator = std::make_shared<TRdmaAllocatorWithFallback>(common->RdmaMemPool);
        }
        #else
            Y_UNUSED(withRdma);
        #endif

        if (withTls) {
            common->Settings.Certificate = NInterconnect::GetCertificateForTest();
            common->Settings.PrivateKey = NInterconnect::GetPrivateKeyForTest();
            CaFile = NInterconnect::MakeTempCaFileForTest();
            common->Settings.CaFilePath = CaFile->Name();
            common->Settings.EncryptionMode = EEncryptionMode::REQUIRED;
        }

        if (checkerFactory) {
            TActorId checkerId(0, TStringBuf("CHECKER_____", 12));
            setup.LocalServices.emplace_back(checkerId, TActorSetupCmd(checkerFactory(nodeId), TMailboxType::ReadAsFilled, 0));
            common->ConnectionCheckerActorIds.push_back(checkerId);
        }

        setup.Interconnect.ProxyActors.resize(numNodes + 1 - numDynamicNodes);
        setup.Interconnect.ProxyWrapperFactory = CreateProxyWrapperFactory(common, interconnectSessionPoolMapping);

        for (ui32 i = 1; i <= numNodes; ++i) {
            if (i == nodeId) {
                // create listener actor for local node "nodeId"
                setup.LocalServices.emplace_back(TActorId(), TActorSetupCmd(new TInterconnectListenerTCP(address,
                    nodeToPort.at(nodeId), common), TMailboxType::ReadAsFilled, interconnectPoolId));
            } else if (i <= numNodes - numDynamicNodes) {
                // create proxy actor to reach node "i"
                setup.Interconnect.ProxyActors[i] = {new TInterconnectProxyTCP(i, common),
                    TMailboxType::ReadAsFilled, interconnectSessionPoolMapping.GetPoolId(i)};
            }
        }

        setup.LocalServices.emplace_back(MakePollerActorId(), TActorSetupCmd(CreatePollerActor(counters),
            TMailboxType::ReadAsFilled, 0));
        setup.LocalServices.emplace_back(NInterconnect::NRdma::MakeCqActorId(),
            TActorSetupCmd(NInterconnect::NRdma::CreateCqActor(
                CreateRdmaRuntimeParams(1024, common->Settings.EnableRdmaSendReceive, 8, 0), rdmaCqMode, nullptr),
            TMailboxType::ReadAsFilled, 0));

        const TActorId loggerActorId = loggerSettings ? loggerSettings->LoggerActorId : TActorId(0, "logger");

        if (!loggerSettings) {
            constexpr ui32 LoggerComponentId = NActorsServices::LOGGER;
            loggerSettings = MakeIntrusive<NLog::TSettings>(
                loggerActorId,
                (NLog::EComponent)LoggerComponentId,
                NLog::PRI_INFO,
                NLog::PRI_DEBUG,
                0U);

            loggerSettings->Append(
                NActorsServices::EServiceCommon_MIN,
                NActorsServices::EServiceCommon_MAX,
                NActorsServices::EServiceCommon_Name
            );

            constexpr ui32 WilsonComponentId = 430; // NKikimrServices::WILSON
            static const TString WilsonComponentName = "WILSON";

            loggerSettings->Append(
                (NLog::EComponent)WilsonComponentId,
                (NLog::EComponent)WilsonComponentId + 1,
                [](NLog::EComponent) -> const TString & { return WilsonComponentName; });
        }

        // register nameserver table
        auto names = MakeIntrusive<TTableNameserverSetup>();
        for (ui32 i = 1; i <= numNodes; ++i) {
            TTableNameserverSetup::TNodeInfo info(address, address, nodeToPort.at(i));
            if (locationProvider) {
                info.Location = locationProvider(i);
            }
            names->StaticNodeTable[i] = info;
        }
        setup.LocalServices.emplace_back(
            NDnsResolver::MakeDnsResolverActorId(),
            TActorSetupCmd(
                NDnsResolver::CreateOnDemandDnsResolver(),
                TMailboxType::ReadAsFilled, interconnectPoolId));
        setup.LocalServices.emplace_back(GetNameserviceActorId(), TActorSetupCmd(
            CreateNameserverTable(names, interconnectPoolId), TMailboxType::ReadAsFilled,
            interconnectPoolId));

        // register logger
        TAutoPtr<TLogBackend> logBackend = logBackendFactory ? logBackendFactory() : CreateStderrBackend();
        setup.LocalServices.emplace_back(loggerActorId, TActorSetupCmd(new TLoggerActor(loggerSettings,
            logBackend, counters->GetSubgroup("subsystem", "logger")),
            TMailboxType::ReadAsFilled, 1));

        if (common->OutgoingHandshakeInflightLimit) {
            // create handshake broker actor
            setup.LocalServices.emplace_back(MakeHandshakeBrokerOutId(), TActorSetupCmd(
                    CreateHandshakeBroker(*common->OutgoingHandshakeInflightLimit),
                    TMailboxType::ReadAsFilled, interconnectPoolId));
        }

        auto sp = MakeHolder<TActorSystemSetup>(std::move(setup));
        ActorSystem.Reset(new TActorSystem(sp, nullptr, loggerSettings));
        ActorSystem->Start();
        if (!listenerReady.WaitT(TDuration::Seconds(10))) {
            Stop();
            ythrow yexception() << "Interconnect listener did not start on node " << nodeId;
        }
        // The v2 io_uring engine (shared, off-actor, with its own reaper threads) was created above and
        // published in Common; the interconnect proxy binds it to the actor system on start and it is
        // stopped via the actor system's DeferPreStop hook.
    }

    ~TNode() {
        Stop();
    }

    void Stop() {
        if (ActorSystem) {
            // The v2 engine (if created) is stopped via the actor system's DeferPreStop hook during
            // Stop(), so its reaper threads are joined before the executors shut down.
            ActorSystem->Stop();
            ActorSystem.Reset();
        }
    }

    bool Send(const TActorId& recipient, IEventBase* ev) {
        return ActorSystem->Send(recipient, ev);
    }

    TActorId RegisterActor(IActor* actor) {
        return ActorSystem->Register(actor);
    }

    TActorId InterconnectProxy(ui32 peerNodeId) {
        return ActorSystem->InterconnectProxy(peerNodeId);
    }

    void RegisterServiceActor(const TActorId& serviceId, IActor* actor) {
        const TActorId actorId = ActorSystem->Register(actor);
        ActorSystem->RegisterLocalService(serviceId, actorId);
    }

    TActorSystem *GetActorSystem() const {
        return ActorSystem.Get();
    }

    TInterconnectSettings& MutableInterconnectSettings() {
        return Common->Settings;
    }

    std::shared_ptr<NInterconnect::NRdma::IMemPool> GetRdmaMemPool() const {
        return Common->RdmaMemPool;
    }
};
