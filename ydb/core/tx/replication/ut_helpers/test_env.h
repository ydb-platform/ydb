#pragma once

#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/base/ticket_parser.h>
#include <ydb/core/grpc_services/base/base.h>
#include <ydb/core/grpc_services/local_rpc/local_rpc.h>
#include <ydb/core/protos/console_base.pb.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/testlib/test_client.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/replication/ydb_proxy/ydb_proxy.h>
#include <ydb/public/api/grpc/ydb_auth_v1.grpc.pb.h>

#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/threading/future/async.h>

#include <util/generic/scope.h>

namespace NKikimr::NReplication::NTestHelpers {

class TFeatureFlags: public TTestFeatureFlagsHolder<TFeatureFlags> {
public:
    TFeatureFlags() {
        FeatureFlags.SetEnableAsyncReplicationTableOwnership(true);
        FeatureFlags.SetEnableCdcKeyRangePartitioning(true);
    }
};

enum class ERuntimeMode {
    RealThreads,
    Simulated,
};

// Fail the first server-side CreateSession RPC while exercising the real SDK
// GetSession path. Install before using a fresh proxy so its pool is empty.
class TSessionCreationFault {
public:
    TSessionCreationFault(TTestActorRuntime& runtime, Ydb::StatusIds::StatusCode status)
        : Observer(runtime.AddObserver<NGRpcService::TEvProxyRuntimeEvent>(
            [this, status](NGRpcService::TEvProxyRuntimeEvent::TPtr& ev) {
                const auto method = ev->Get()->GetRpcMethodName();
                if (method.EndsWith("/CreateSession")) {
                    ++SessionRequests;
                    if (SessionRequests == 1) {
                        auto* request = dynamic_cast<NGRpcService::IRequestCtx*>(ev->Get());
                        UNIT_ASSERT(request);
                        request->RaiseIssue(NYql::TIssue("injected GetSession failure"));
                        request->ReplyWithYdbStatus(status);
                        ev.Reset();
                    }
                } else if (method.EndsWith("/CreateTable") || method.EndsWith("/DropTable") || method.EndsWith("/AlterTable")
                    || method.EndsWith("/CopyTable") || method.EndsWith("/CopyTables") || method.EndsWith("/RenameTables")
                    || method.EndsWith("/DescribeTable"))
                {
                    ++TableRequests;
                }
            }))
    {}

    ui64 SessionRequests = 0;
    ui64 TableRequests = 0;

private:
    TTestActorRuntime::TEventObserverHolder Observer;
};

template <bool UseDatabase = true>
class TEnv {
    static constexpr char DomainName[] = "Root";

    static NKikimrPQ::TPQConfig MakePqConfig() {
        NKikimrPQ::TPQConfig config;
        config.SetRequireCredentialsInNewProtocol(false);
        return config;
    }

    template <typename... Args>
    void Init(Args&&... args) {
        auto grpcPort = PortManager.GetPort();

        Server.EnableGRpc(grpcPort);
        RunCall([&] {
            Server.SetupDefaultProfiles();
            Client.InitRootScheme(DomainName);
        });

        Endpoint = "localhost:" + ToString(grpcPort);
        Database = "/" + ToString(DomainName);

        auto driverConfig = NYdb::TDriverConfig()
            .SetEndpoint(Endpoint)
            .SetDatabase(Database);

        // Synchronous endpoint discovery needs the simulated runtime to dispatch RPCs.
        RunCall([&] {
            Driver = MakeHolder<NYdb::TDriver>(driverConfig);
        });

        YdbProxy = Server.GetRuntime()->Register(CreateYdbProxy(
            Endpoint, UseDatabase ? Database : "", false /* ssl */, "" /* cert */, std::forward<Args>(args)...));
        Sender = Server.GetRuntime()->AllocateEdgeActor();
    }

public:
    Ydb::StatusIds::StatusCode LoginStatus(const TString& database, const TString& user, const TString& password) {
        Ydb::Auth::LoginRequest request;
        request.set_user(user);
        request.set_password(password);

        using TEvLoginRequest = NGRpcService::TGRpcRequestWrapperNoAuth<
            NGRpcService::TRpcServices::EvLogin, Ydb::Auth::LoginRequest, Ydb::Auth::LoginResponse>;

        auto result = RunCall([&] {
            return NRpcService::DoLocalRpc<TEvLoginRequest>(
                std::move(request), database, {}, Server.GetRuntime()->GetActorSystem(0)
            ).ExtractValueSync();
        });

        const auto& operation = result.operation();
        if (operation.status() == Ydb::StatusIds::SUCCESS) {
            Ydb::Auth::LoginResult loginResult;
            operation.result().UnpackTo(&loginResult);
            UNIT_ASSERT(!loginResult.token().empty());
        }
        return operation.status();
    }

private:
    void Login(const TString& database, const TString& user, const TString& password) {
        UNIT_ASSERT_VALUES_EQUAL(LoginStatus(database, user, password), Ydb::StatusIds::SUCCESS);
    }

public:
    template <typename TFunc>
    auto RunCall(TFunc&& func) {
        if (GetRuntime().IsRealThreads()) {
            return func();
        }

        TAdaptiveThreadPool threadPool;
        threadPool.Start();
        auto future = NThreading::Async(std::forward<TFunc>(func), threadPool);
        // External calls progress in wall time, independently of simulated timers.
        // Rely on the test runner's wall-clock timeout to catch hangs.
        return GetRuntime().WaitFuture(std::move(future));
    }

    TEnv(bool init = true, ERuntimeMode runtimeMode = ERuntimeMode::RealThreads, ui32 nodeCount = 1)
        : Settings(Tests::TServerSettings(PortManager.GetPort(), {}, MakePqConfig())
            .SetDomainName(DomainName)
            .SetNodeCount(nodeCount)
            .SetUseRealThreads(runtimeMode == ERuntimeMode::RealThreads)
            .SetFeatureFlags(TFeatureFlags().FeatureFlags)
        )
        , Server(Settings)
        , Client(Settings)
    {
        if (init) {
            Init();
        }
    }

    TEnv(const TFeatureFlags& featureFlags, bool init = true, ERuntimeMode runtimeMode = ERuntimeMode::RealThreads,
            const NKikimrPQ::TPQConfig& pqConfig = MakePqConfig())
        : Settings(Tests::TServerSettings(PortManager.GetPort(), {}, pqConfig)
            .SetDomainName(DomainName)
            .SetFeatureFlags(featureFlags.FeatureFlags)
            .SetUseRealThreads(runtimeMode == ERuntimeMode::RealThreads)
        )
        , Server(Settings)
        , Client(Settings)
    {
        if (init) {
            Init();
        }
    }

    explicit TEnv(const TString& builtin)
        : TEnv(false)
    {
        UNIT_ASSERT_STRING_CONTAINS(builtin, "@builtin");
        Init(builtin);
        Client.ModifyOwner("/", DomainName, builtin);
    }

    explicit TEnv(const TString& user, const TString& password)
        : TEnv(user, password, ERuntimeMode::RealThreads)
    {}

    TEnv(const TString& user, const TString& password, ERuntimeMode runtimeMode)
        : TEnv(false, runtimeMode)
    {
        NKikimrReplication::TStaticCredentials staticCreds;
        staticCreds.SetUser(user);
        staticCreds.SetPassword(password);
        Init(staticCreds);

        const auto db = "/" + ToString(DomainName);
        // create user & set owner
        {
            auto st = RunCall([&] { return Client.CreateUser(db, user, password); });
            UNIT_ASSERT_VALUES_EQUAL(st, NMsgBusProxy::EResponseStatus::MSTATUS_OK);

            RunCall([&] { return Client.ModifyOwner("/", DomainName, user); });
        }
        // init security state
        {
            Login(db, user, password);
        }
        // update security state
        {
            auto resp = RunCall([&] { return Client.Ls(db); });

            const auto& desc = resp->Record;
            UNIT_ASSERT(desc.HasPathDescription());
            UNIT_ASSERT(desc.GetPathDescription().HasDomainDescription());
            UNIT_ASSERT(desc.GetPathDescription().GetDomainDescription().HasSecurityState());

            const auto& secState = desc.GetPathDescription().GetDomainDescription().GetSecurityState();
            Server.GetRuntime()->Send(IEventHandle::New(MakeTicketParserID(), Sender,
                NActors::NewEvent<TEvTicketParser::TEvUpdateLoginSecurityState>(secState)));
        }
    }

    ~TEnv() {
        auto& runtime = GetRuntime();
        // gRPC shutdown progresses in wall time. Pace simulated timers while
        // waiting for accepted RPCs, rather than fast-forwarding through them.
        const bool wasFastSimulatedTime = !runtime.IsRealThreads() && runtime.SetFastSimulatedTime(false);
        Y_DEFER {
            if (wasFastSimulatedTime) {
                runtime.SetFastSimulatedTime(true);
            }
        };

        RunCall([&] {
            Server.ShutdownGRpc();
        });
    }

    void RotatePassword(const TString& user, const TString& newPassword, const TString& oldPassword) {
        const auto db = "/" + ToString(DomainName);
        auto status = RunCall([&] {
            return Client.ModifyUser(db, {.User = user, .Password = newPassword});
        });
        UNIT_ASSERT_VALUES_EQUAL(status, NMsgBusProxy::EResponseStatus::MSTATUS_OK);

        auto resp = RunCall([&] { return Client.Ls(db); });
        const auto& desc = resp->Record;
        UNIT_ASSERT(desc.HasPathDescription());
        UNIT_ASSERT(desc.GetPathDescription().HasDomainDescription());
        UNIT_ASSERT(desc.GetPathDescription().GetDomainDescription().HasSecurityState());
        const auto& secState = desc.GetPathDescription().GetDomainDescription().GetSecurityState();
        Server.GetRuntime()->Send(IEventHandle::New(MakeTicketParserID(), Sender,
            NActors::NewEvent<TEvTicketParser::TEvUpdateLoginSecurityState>(secState)));

        UNIT_ASSERT_VALUES_EQUAL(LoginStatus(db, user, newPassword), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(LoginStatus(db, user, oldPassword), Ydb::StatusIds::UNAUTHORIZED);
    }

    template <typename... Args>
    auto ModifyOwner(Args&&... args) {
        return Client.ModifyOwner(std::forward<Args>(args)...);
    }

    template <typename... Args>
    auto Describe(Args&&... args) {
        return RunCall([&] { return Client.Ls(std::forward<Args>(args)...); });
    }

    auto GetDescription(const TString& path) {
        auto resp = Describe(path);
        return resp->Record;
    }

    TPathId GetPathId(const TString& path) {
        const auto& desc = GetDescription(path);
        UNIT_ASSERT(desc.HasPathDescription());
        UNIT_ASSERT(desc.GetPathDescription().HasSelf());

        const auto& self = desc.GetPathDescription().GetSelf();
        return TPathId(self.GetSchemeshardId(), self.GetPathId());
    }

    ui64 GetSchemeshardId(const TString& path) {
        return GetPathId(path).OwnerId;
    }

    template <typename... Args>
    auto CreateTable(Args&&... args) {
        return RunCall([&] { return Client.CreateTable(std::forward<Args>(args)...); });
    }

    void ConfigureTableProfiles(const NKikimrConfig::TTableProfilesConfig& profiles) {
        TAutoPtr<NMsgBusProxy::TBusConsoleRequest> request(new NMsgBusProxy::TBusConsoleRequest());
        auto& item = *request->Record.MutableConfigureRequest()->AddActions()->MutableAddConfigItem()->MutableConfigItem();
        item.SetKind((ui32)NKikimrConsole::TConfigItem::TableProfilesConfigItem);
        item.MutableConfig()->MutableTableProfilesConfig()->CopyFrom(profiles);

        TAutoPtr<NBus::TBusMessage> reply;
        UNIT_ASSERT_VALUES_EQUAL(Client.SyncCall(request, reply), NBus::MESSAGE_OK);
        const auto& response = dynamic_cast<NMsgBusProxy::TBusConsoleResponse*>(reply.Get())->Record;
        UNIT_ASSERT_VALUES_EQUAL(response.GetStatus().GetCode(), Ydb::StatusIds::SUCCESS);
    }

    template <typename... Args>
    auto CreateIndexedTable(Args&&... args) {
        return RunCall([&] { return Client.CreateIndexedTable(std::forward<Args>(args)...); });
    }

    template <typename... Args>
    auto CreateTableWithIndex(Args&&... args) {
        return Client.CreateTableWithUniformShardedIndex(std::forward<Args>(args)...);
    }

    template <typename... Args>
    auto CreateColumnTable(Args&&... args) {
        return Client.CreateColumnTable(std::forward<Args>(args)...);
    }

    template <typename... Args>
    auto CreateTopic(Args&&... args) {
        return Client.CreateTopic(std::forward<Args>(args)...);
    }

    template <typename... Args>
    auto MkDir(Args&&... args) {
        return Client.MkDir(std::forward<Args>(args)...);
    }

    template <typename... Args>
    auto RmDir(Args&&... args) {
        return Client.RmDir(std::forward<Args>(args)...);
    }

    void SendAsync(const TActorId& recipient, IEventBase* ev) {
        Server.GetRuntime()->Send(IEventHandle::New(recipient, Sender, ev));
    }

    void SendAsync(const TActorId& recipient, THolder<IEventBase> ev) {
        SendAsync(recipient, ev.Release());
    }

    template <typename TEvResponse>
    auto Send(const TActorId& recipient, IEventBase* ev) {
        SendAsync(recipient, ev);
        return Server.GetRuntime()->GrabEdgeEvent<TEvResponse>(Sender);
    }

    template <typename TEvResponse>
    auto Send(const TActorId& recipient, THolder<IEventBase> ev) {
        return Send<TEvResponse>(recipient, ev.Release());
    }

    void SendAsync(ui64 tabletId, IEventBase* ev) {
        ForwardToTablet(*Server.GetRuntime(), tabletId, Sender, ev);
    }

    void SendAsync(ui64 tabletId, THolder<IEventBase> ev) {
        SendAsync(tabletId, ev.Release());
    }

    template <typename TEvResponse>
    auto Send(ui64 tabletId, IEventBase* ev) {
        SendAsync(tabletId, ev);
        return Server.GetRuntime()->GrabEdgeEvent<TEvResponse>(Sender);
    }

    template <typename TEvResponse>
    auto Send(ui64 tabletId, THolder<IEventBase> ev) {
        return Send<TEvResponse>(tabletId, ev.Release());
    }

    // a pipe connects only after the tablet signals active
    void WaitTabletActive(ui64 tabletId, ui64 minGeneration = 0, TDuration timeout = TDuration::Seconds(30)) {
        auto& runtime = *Server.GetRuntime();
        const bool real = runtime.IsRealThreads();
        const auto now = [&] { return real ? TInstant::Now() : runtime.GetCurrentTime(); };
        const auto deadline = now() + timeout;
        TString last = "no reply";
        while (now() < deadline) {
            const auto edge = runtime.AllocateEdgeActor();
            const auto pipe = runtime.Register(NTabletPipe::CreateClient(edge, tabletId));
            // simTimeout is ignored with real threads, so bound each attempt by a wakeup
            auto* wakeup = new IEventHandle(edge, edge, new TEvents::TEvWakeup());
            if (real) {
                runtime.GetActorSystem(0)->Schedule(TDuration::Seconds(1), wakeup);
            } else {
                runtime.Schedule(wakeup, TDuration::Seconds(1));
            }
            TAutoPtr<IEventHandle> ev;
            runtime.WaitForEdgeEvents([&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event) {
                ev = event;
                return true;
            }, {edge});
            runtime.Send(new IEventHandle(pipe, edge, new TEvents::TEvPoisonPill()));
            if (ev->GetTypeRewrite() == TEvTabletPipe::EvClientConnected) {
                const auto* msg = ev->Get<TEvTabletPipe::TEvClientConnected>();
                if (msg->Status == NKikimrProto::OK && msg->Generation >= minGeneration) {
                    return;
                }
                last = TStringBuilder() << NKikimrProto::EReplyStatus_Name(msg->Status) << ", generation " << msg->Generation;
                if (real) {
                    Sleep(TDuration::MilliSeconds(100));
                } else {
                    runtime.SimulateSleep(TDuration::MilliSeconds(100));
                }
            }
        }
        UNIT_FAIL("tablet " << tabletId << " did not become active with generation >= " << minGeneration
            << " within " << timeout << ", last attempt: " << last);
    }

    auto& GetRuntime() {
        return *Server.GetRuntime();
    }

    const NYdb::TDriver& GetDriver() const {
        return *Driver;
    }

    const TString& GetEndpoint() const {
        return Endpoint;
    }

    const TString& GetDatabase() const {
        return Database;
    }

    const TActorId& GetSender() const {
        return Sender;
    }

    const TActorId& GetYdbProxy() const {
        return YdbProxy;
    }

private:
    TPortManager PortManager;
    Tests::TServerSettings Settings;
    Tests::TServer Server;
    Tests::TClient Client;
    THolder<NYdb::TDriver> Driver;
    TString Endpoint;
    TString Database;
    TActorId YdbProxy;
    TActorId Sender;
};

}
