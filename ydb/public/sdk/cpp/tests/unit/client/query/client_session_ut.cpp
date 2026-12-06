#include "mock_query_service.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/driver/driver.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/query/client.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/executor/executor.h>
#include <ydb/public/sdk/cpp/tests/common/fake_metric_registry.h>
#include <library/cpp/testing/common/network.h>
#include <util/generic/scope.h>
#include <util/string/builder.h>
#include <util/system/event.h>

#include <chrono>
#include <optional>
#include <thread>

#include <ydb/public/sdk/cpp/src/client/query/impl/client_session.h>
#include <ydb/public/sdk/cpp/src/client/query/impl/session_state_handler.h>

#define INCLUDE_YDB_INTERNAL_H
#include <ydb/public/sdk/cpp/src/client/impl/session/session_pool.h>
#undef INCLUDE_YDB_INTERNAL_H

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/library/operation_id/operation_id.h>

#include <library/cpp/testing/unittest/registar.h>
#include <util/string/cast.h>

#include <exception>
#include <stdexcept>

using namespace NYdb;
using namespace NYdb::NQuery;
using NYdb::NTests::StartGrpcServer;
using NYdb::NTests::TMockQueryService;

namespace {

class TMockSessionClient : public ISessionClient {
public:
    void DeleteSession(TKqpSessionCommon* session) override {
        delete session;
    }

    void PessimizeNode(std::uint64_t nodeId) override {
        PessimizedNodeId = nodeId;
        ++PessimizeCalls;
    }

    bool ReturnSession(TKqpSessionCommon*) override {
        return true;
    }

    void RecordSessionClosed(std::string_view reason) override {
        LastReason = std::string(reason);
        ++CloseMetrics;
        if (OnClose) OnClose();
    }

    std::uint64_t PessimizedNodeId = 0;
    int PessimizeCalls = 0;
    std::string LastReason;
    int CloseMetrics = 0;
    std::function<void()> OnClose;
};

class TMockServerCloseHandler : public IServerCloseHandler {
public:
    std::unique_ptr<TKqpSessionCommon> TakeClosedSession(const TKqpSessionCommon*) override {
        ++CloseCalls;
        return {};
    }

    int CloseCalls = 0;
};

std::string MakeSessionIdWithNodeId(std::uint64_t nodeId) {
    NKikimr::NOperationId::TOperationId operationId;
    operationId.SetKind(NKikimr::NOperationId::TOperationId::SESSION_YQL);
    operationId.AddOptionalValue("node_id", ToString(nodeId));
    return operationId.ToString();
}

class TTestKqpSession : public TKqpSessionCommon {
public:
    TTestKqpSession(const std::string& sessionId, const std::string& endpoint)
        : TKqpSessionCommon(sessionId, endpoint, true)
    {
        MarkActive();
    }

    std::shared_ptr<ISessionClient> GetSessionClient() const override {
        return Client;
    }

    std::shared_ptr<ISessionClient> Client;
};

class TPoolRequest : public NSessionPool::IGetSessionCtx {
public:
    explicit TPoolRequest(TDeadline deadline = TDeadline::Max())
        : Deadline(deadline)
    {}

    TDeadline GetDeadline() const override { return Deadline; }
    void ReplyNewSession() override { Promise.SetValue(EStatus::SUCCESS); }
    void ReplyError(TStatus status) override { Promise.SetValue(status.GetStatus()); }
    void ReplySessionToUser(TKqpSessionCommon* session) override {
        std::unique_ptr<TKqpSessionCommon> owned(session);
        Promise.SetValue(EStatus::SUCCESS);
    }

    TDeadline Deadline;
    NThreading::TPromise<EStatus> Promise = NThreading::NewPromise<EStatus>();
};

class TTestAttachStream : public NYdbGrpc::IStreamRequestReadProcessor<Ydb::Query::SessionState> {
public:
    void Read(Ydb::Query::SessionState* state, TReadCallback callback) override { OnRead(state, std::move(callback)); }
    void ReadInitialMetadata(std::unordered_multimap<std::string, std::string>*, TReadCallback) override {}
    void Finish(TReadCallback) override {}
    void AddFinishedCallback(TReadCallback) override {}
    void Cancel() override {}

    std::function<void(Ydb::Query::SessionState*, TReadCallback)> OnRead;
};

class TInlineExecutor : public IExecutor {
public:
    void Post(TFunction&& f) override { f(); }
    void Stop() override {}
    bool IsAsync() const override { return false; }
    void DoStart() override {}
};

EAttachStreamReadAction HandleAttachSessionState(const Ydb::Query::SessionState& state, TKqpSessionCommon* session,
    const std::shared_ptr<ISessionClient>& client)
{
    std::mutex mutex;
    return NQuery::HandleAttachSessionState(state, session, client, grpc::StatusCode::OK, std::unique_lock(mutex));
}

Ydb::Query::SessionState MakeSessionShutdownState() {
    Ydb::Query::SessionState state;
    state.mutable_session_shutdown();
    return state;
}

Ydb::Query::SessionState MakeNodeShutdownState() {
    Ydb::Query::SessionState state;
    state.mutable_node_shutdown();
    return state;
}

template <typename TPredicate>
void WaitUntil(TPredicate predicate) {
    const auto deadline = TInstant::Now() + TDuration::Seconds(10);
    while (!predicate() && TInstant::Now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    UNIT_ASSERT(predicate());
}

TSession GetSession(TAsyncCreateSessionResult future) {
    UNIT_ASSERT(future.Wait(TDuration::Seconds(10)));
    auto result = future.ExtractValueSync();
    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    return result.GetSession();
}

enum class EShutdownOrder { Active, Idle, Waiter, ConcurrentReturn };

void TestSessionShutdown(EShutdownOrder order, bool closeStream = false) {
    using namespace NSessionPool::NSessionCloseCommands;
    const NSessionPool::TSessionCloseCommand* shutdowns[] = {&SessionShutdown, &NodeShutdown};
    const NSessionPool::TSessionCloseCommand* closures[] = {&AttachClosed, &TransportError};
    for (const auto* command : closeStream ? closures : shutdowns) {
        for (bool deferred : {false, true}) {
            NTesting::InitPortManagerFromEnv();
            const auto endpoint = TStringBuilder() << "127.0.0.1:" << NTesting::GetFreePort();
            TManualEvent shutdown;
            TMockQueryService service;
            service.AttachStatus = grpc::Status(command == &AttachClosed ? grpc::StatusCode::OUT_OF_RANGE
                : command == &TransportError ? grpc::StatusCode::UNAVAILABLE : grpc::StatusCode::OK, "test attach status");
            service.OnAttach = [&](auto* writer) {
                if (shutdown.WaitT(TDuration::Seconds(10)) && !closeStream) {
                    writer->Write(command == &NodeShutdown ? MakeNodeShutdownState() : MakeSessionShutdownState());
                }
            };
            auto server = StartGrpcServer(endpoint, service);
            UNIT_ASSERT(server);
            auto metrics = std::make_shared<NTests::TFakeMetricRegistry>();
            TDriver driver(TDriverConfig().SetEndpoint(endpoint).SetDiscoveryMode(EDiscoveryMode::Off)
                               .SetDatabase("/Root/My/DB").SetMetricRegistry(metrics));
            Y_DEFER { driver.Stop(true); };
            TQueryClient client(driver, TClientSettings().PoolName("shutdown").SessionPoolSettings(
                TSessionPoolSettings().MaxActiveSessions(1).MinPoolSize(1).UseDeferredSessionCreation(deferred)));
            Y_DEFER { shutdown.Signal(); };
            std::optional<TSession> session = GetSession(client.GetSession());
            const auto oldId = session->GetId();
            UNIT_ASSERT_VALUES_EQUAL(client.GetActiveSessionCount(), 1);
            if (order == EShutdownOrder::Idle) session.reset();
            UNIT_ASSERT_VALUES_EQUAL(client.GetCurrentPoolSize(), order == EShutdownOrder::Idle ? 1 : 0);
            auto waiter = order == EShutdownOrder::Waiter ? client.GetSession() : TAsyncCreateSessionResult{};
            UNIT_ASSERT(!waiter.Initialized() || !waiter.HasValue());
            shutdown.Signal();
            if (order == EShutdownOrder::ConcurrentReturn) session.reset();
            const NMetrics::TLabels labels = {{"ydb.query.session.pool.name", "shutdown"}, {"reason", std::string(command->Reason)}};
            WaitUntil([&] {
                auto count = metrics->GetCounter("ydb.query.session.closed", labels);
                return count && count->Get() >= 1;
            });
            UNIT_ASSERT(!waiter.Initialized() || !waiter.HasValue());
            if (session) {
                UNIT_ASSERT_VALUES_EQUAL(client.GetActiveSessionCount(), 1);
                UNIT_ASSERT_VALUES_EQUAL(client.GetCurrentPoolSize(), 0);
                auto tx = session->BeginTransaction(TTxSettings::SerializableRW());
                UNIT_ASSERT(tx.Wait(TDuration::Seconds(10)));
                UNIT_ASSERT(tx.GetValueSync().GetStatus() == (closeStream ? EStatus::BAD_SESSION : EStatus::SUCCESS));
            }
            session.reset();
            WaitUntil([&] { return service.ClosedSessions.load() == 1; });
            UNIT_ASSERT_VALUES_EQUAL(client.GetCurrentPoolSize(), 0);
            UNIT_ASSERT_VALUES_EQUAL(client.GetActiveSessionCount(), waiter.Initialized() ? 1 : 0);
            {
                auto replacement = GetSession(waiter.Initialized() ? waiter : client.GetSession());
                UNIT_ASSERT(replacement.GetId() != oldId);
                UNIT_ASSERT_VALUES_EQUAL(client.GetActiveSessionCount(), 1);
            }
            UNIT_ASSERT_VALUES_EQUAL(service.CreateSessionRequests.load(), 2);
            UNIT_ASSERT_VALUES_EQUAL(client.GetCurrentPoolSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(client.GetActiveSessionCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(metrics->GetCounter("ydb.query.session.closed", labels)->Get(), 1);
        }
    }
}

} // namespace

Y_UNIT_TEST_SUITE(QueryAttachSessionState) {

Y_UNIT_TEST(StreamFinishingDuringNextReadClosesSession) {
    auto stream = MakeIntrusive<TTestAttachStream>();
    TTestAttachStream::TReadCallback firstRead;
    int reads = 0;
    stream->OnRead = [&](auto*, auto callback) {
        if (++reads == 1) {
            firstRead = std::move(callback);
        } else {
            callback({grpc::StatusCode::CANCELLED, "endpoint removed"});
        }
    };
    auto client = std::make_shared<TMockSessionClient>();
    auto session = std::make_unique<TSession::TImpl>(stream, MakeSessionIdWithNodeId(42), "host:2136", client);
    client->OnClose = [&] {
        UNIT_ASSERT(session->IsAttachClosed());
        std::thread release([&] { session.reset(); });
        release.join();
    };
    std::exchange(firstRead, nullptr)({});
    UNIT_ASSERT_VALUES_EQUAL(reads, 2);
    UNIT_ASSERT(!session);
    UNIT_ASSERT_VALUES_EQUAL(client->CloseMetrics, 1);
    UNIT_ASSERT_VALUES_EQUAL(client->LastReason, "transport_error");
}

Y_UNIT_TEST(TransportClosureAfterShutdownHintInvalidatesHeldSession) {
    auto stream = MakeIntrusive<TTestAttachStream>();
    TTestAttachStream::TReadCallback pending;
    Ydb::Query::SessionState* message = nullptr;
    stream->OnRead = [&](auto* state, auto callback) {
        message = state;
        pending = std::move(callback);
    };
    auto client = std::make_shared<TMockSessionClient>();
    TSession::TImpl session(stream, MakeSessionIdWithNodeId(42), "host:2136", client);
    for (int i = 0; i < 2; ++i) {
        UNIT_ASSERT(pending);
        *message = MakeNodeShutdownState();
        std::exchange(pending, nullptr)({});
        UNIT_ASSERT(!session.IsAttachClosed());
    }
    UNIT_ASSERT_VALUES_EQUAL(client->PessimizeCalls, 1);
    UNIT_ASSERT(pending);
    std::exchange(pending, nullptr)({grpc::StatusCode::CANCELLED, "endpoint removed"});
    UNIT_ASSERT(session.IsAttachClosed());
    UNIT_ASSERT(!pending);
    UNIT_ASSERT_VALUES_EQUAL(client->CloseMetrics, 1);
    UNIT_ASSERT_VALUES_EQUAL(client->LastReason, "node_shutdown");
}

Y_UNIT_TEST(SessionShutdownActiveSessionMarksClosing) {
    TTestKqpSession session(MakeSessionIdWithNodeId(42), "host:2136");
    auto client = std::make_shared<TMockSessionClient>();

    UNIT_ASSERT(HandleAttachSessionState(MakeSessionShutdownState(), &session, client)
        == EAttachStreamReadAction::AwaitClose);
    UNIT_ASSERT(session.GetState() == TKqpSessionCommon::S_CLOSING);
    UNIT_ASSERT_VALUES_EQUAL(client->PessimizeCalls, 0);
}

Y_UNIT_TEST(SessionShutdownIdleInPoolDelegatesToCloseHandler) {
    TTestKqpSession session(MakeSessionIdWithNodeId(42), "host:2136");
    auto client = std::make_shared<TMockSessionClient>();
    TMockServerCloseHandler closeHandler;
    UNIT_ASSERT(session.TrySetPoolState(TKqpSessionCommon::S_IDLE));
    session.UpdateServerCloseHandler(&closeHandler);

    UNIT_ASSERT(HandleAttachSessionState(MakeSessionShutdownState(), &session, client)
        == EAttachStreamReadAction::AwaitClose);
    UNIT_ASSERT_VALUES_EQUAL(closeHandler.CloseCalls, 1);
    UNIT_ASSERT_VALUES_EQUAL(client->PessimizeCalls, 0);
}

Y_UNIT_TEST(NodeShutdownActiveSessionMarksClosingAndPessimizesNode) {
    TTestKqpSession session(MakeSessionIdWithNodeId(42), "host:2136");
    auto client = std::make_shared<TMockSessionClient>();

    UNIT_ASSERT(HandleAttachSessionState(MakeNodeShutdownState(), &session, client)
        == EAttachStreamReadAction::AwaitClose);
    UNIT_ASSERT(session.GetState() == TKqpSessionCommon::S_CLOSING);
    UNIT_ASSERT_VALUES_EQUAL(client->PessimizeCalls, 1);
    UNIT_ASSERT_VALUES_EQUAL(client->PessimizedNodeId, 42U);
}

Y_UNIT_TEST(NodeShutdownWithZeroNodeIdSkipsPessimization) {
    TTestKqpSession session("", "host:2136");
    auto client = std::make_shared<TMockSessionClient>();

    UNIT_ASSERT(session.GetEndpointKey().GetNodeId() == 0U);
    UNIT_ASSERT(HandleAttachSessionState(MakeNodeShutdownState(), &session, client)
        == EAttachStreamReadAction::AwaitClose);
    UNIT_ASSERT(session.GetState() == TKqpSessionCommon::S_CLOSING);
    UNIT_ASSERT_VALUES_EQUAL(client->PessimizeCalls, 0);
}

Y_UNIT_TEST(EmptySessionStateContinuesReading) {
    TTestKqpSession session(MakeSessionIdWithNodeId(7), "host:2136");
    auto client = std::make_shared<TMockSessionClient>();
    Ydb::Query::SessionState state;

    UNIT_ASSERT(HandleAttachSessionState(state, &session, client)
        == EAttachStreamReadAction::Continue);
    UNIT_ASSERT(session.GetState() == TKqpSessionCommon::S_ACTIVE);
    UNIT_ASSERT_VALUES_EQUAL(client->PessimizeCalls, 0);
}

Y_UNIT_TEST(SessionShutdownNullSessionStopsReading) {
    auto client = std::make_shared<TMockSessionClient>();

    UNIT_ASSERT(HandleAttachSessionState(MakeSessionShutdownState(), nullptr, client)
        == EAttachStreamReadAction::Stop);
    UNIT_ASSERT_VALUES_EQUAL(client->PessimizeCalls, 0);
}

Y_UNIT_TEST(ShutdownPreservesStateAndRejectsPoolReturn) {
    using enum TKqpSessionCommon::EState;
    for (const auto initial : {S_STANDALONE, S_ACTIVE, S_IDLE, S_BROKEN, S_CLOSING}) {
        for (const auto& shutdown : {MakeSessionShutdownState(), MakeNodeShutdownState()}) {
            for (bool withClient : {false, true}) {
                for (bool closedPool : {false, true}) {
                    auto session = std::make_unique<TKqpSessionCommon>(MakeSessionIdWithNodeId(42), "host:2136", true);
                    if (initial == S_ACTIVE || initial == S_IDLE || initial == S_BROKEN) UNIT_ASSERT(session->MarkActive());
                    if (initial == S_IDLE) UNIT_ASSERT(session->TrySetPoolState(S_IDLE));
                    if (initial == S_BROKEN) UNIT_ASSERT(session->MarkBroken());
                    if (initial == S_CLOSING) UNIT_ASSERT(session->MarkAsClosing());
                    UNIT_ASSERT(session->GetState() == initial);
                    auto client = withClient ? std::make_shared<TMockSessionClient>() : nullptr;
                    NSessionPool::TSessionPool pool(1);
                    if (closedPool) pool.Drain();
                    auto expectRejected = [&] {
                        const bool returned = pool.ReturnSession(session.get());
                        if (returned) session.release();
                        UNIT_ASSERT(!returned);
                    };
                    if (closedPool || (initial != S_IDLE && initial != S_ACTIVE)) expectRejected();
                    UNIT_ASSERT(HandleAttachSessionState(shutdown, session.get(), client) != EAttachStreamReadAction::Continue);
                    const auto expected = initial == TKqpSessionCommon::S_IDLE || initial == TKqpSessionCommon::S_BROKEN
                        ? initial : TKqpSessionCommon::S_CLOSING;
                    UNIT_ASSERT(session->GetState() == expected);
                    UNIT_ASSERT_VALUES_EQUAL(session->NeedUpdateActiveCounter(),
                        initial == TKqpSessionCommon::S_ACTIVE || initial == TKqpSessionCommon::S_BROKEN);
                    UNIT_ASSERT(!session->TrySetPoolState(S_IDLE));
                    expectRejected();
                    UNIT_ASSERT(!session->TrySetPoolState(S_ACTIVE));
                    HandleAttachSessionState(shutdown, session.get(), client);
                    UNIT_ASSERT(!session->TrySetPoolState(S_IDLE));
                    if (client) UNIT_ASSERT_VALUES_EQUAL(client->CloseMetrics,
                        initial == TKqpSessionCommon::S_BROKEN || initial == TKqpSessionCommon::S_CLOSING ? 0 : 1);
                    UNIT_ASSERT_VALUES_EQUAL(pool.GetCurrentPoolSize(), 0);
                    UNIT_ASSERT_VALUES_EQUAL(pool.GetActiveSessions(), 0);
                }
            }
        }
    }
}

Y_UNIT_TEST(CloseReasonCommandsAreCompleteAndDeduplicated) {
    const std::pair<const NSessionPool::TSessionCloseCommand*, std::string_view> commands[] = {
        {&NSessionPool::NSessionCloseCommands::PoolIdleTimeout, "pool_idle_timeout"},
        {&NSessionPool::NSessionCloseCommands::PoolGracefulShutdown, "pool_graceful_shutdown"},
        {&NSessionPool::NSessionCloseCommands::ClientTimeout, "client_timeout"},
        {&NSessionPool::NSessionCloseCommands::ClientCancelled, "client_cancelled"},
        {&NSessionPool::NSessionCloseCommands::AttachClosed, "attach_closed"},
        {&NSessionPool::NSessionCloseCommands::TransportError, "transport_error"},
        {&NSessionPool::NSessionCloseCommands::NodeShutdown, "node_shutdown"},
        {&NSessionPool::NSessionCloseCommands::NodeRemoved, "node_removed"},
        {&NSessionPool::NSessionCloseCommands::SessionShutdown, "session_shutdown"},
        {&NSessionPool::NSessionCloseCommands::BadSession, "bad_session"},
        {&NSessionPool::NSessionCloseCommands::SessionBusy, "session_busy"},
    };
    auto client = std::make_shared<TMockSessionClient>();
    for (const auto& [command, reason] : commands) {
        TTestKqpSession session("", "");
        command->Execute(session, client.get());
        command->Execute(session, client.get());
        UNIT_ASSERT_VALUES_EQUAL(client->LastReason, reason);
        session.MarkBroken();
        command->Execute(session, client.get());
        UNIT_ASSERT(session.GetState() == TKqpSessionCommon::S_BROKEN);
    }
    UNIT_ASSERT_VALUES_EQUAL(client->CloseMetrics, 11);

    TKqpSessionCommon standalone("", "", false);
    NSessionPool::NSessionCloseCommands::BadSession.Execute(standalone, client.get());
    UNIT_ASSERT_VALUES_EQUAL(client->CloseMetrics, 11);
    UNIT_ASSERT(!NSessionPool::NSessionCloseCommands::FromStatus(TStatus(EStatus::SESSION_EXPIRED, {})));
}

}

Y_UNIT_TEST_SUITE(QuerySessionStatusInterception) {

    Y_UNIT_TEST(ExceptionForwardedAndSessionReleasedBeforeCompletion) {
        auto session = std::make_shared<TTestKqpSession>("", "");
        auto client = std::make_shared<TMockSessionClient>();
        session->Client = client;
        std::weak_ptr<TTestKqpSession> weakSession = session;
        auto sourcePromise = NThreading::NewPromise<TStatus>();
        auto result = NSessionPool::InjectSessionStatusInterception<TStatus>(
            session, sourcePromise.GetFuture(), true, TDuration::Seconds(1));
        bool releasedBeforeCompletion = false;
        result.Subscribe([&](const NThreading::TFuture<TStatus>&) {
            releasedBeforeCompletion = session.use_count() == 1;
        });
        sourcePromise.SetException(std::make_exception_ptr(std::runtime_error("interception error")));

        UNIT_ASSERT(releasedBeforeCompletion);
        UNIT_ASSERT(session->GetState() == TKqpSessionCommon::S_BROKEN);
        UNIT_ASSERT(session->NeedUpdateActiveCounter());
        UNIT_ASSERT_VALUES_EQUAL(client->CloseMetrics, 1);
        UNIT_ASSERT_VALUES_EQUAL(client->LastReason, "transport_error");
        session.reset();
        UNIT_ASSERT(weakSession.expired());
        UNIT_ASSERT_EXCEPTION_CONTAINS(result.GetValueSync(), std::runtime_error, "interception error");
    }

} // Y_UNIT_TEST_SUITE(QuerySessionStatusInterception)

Y_UNIT_TEST_SUITE(SessionPoolWaiters) {

Y_UNIT_TEST(ExpiredRequestCanReenterPool) {
    NSessionPool::TSessionPool pool(1);
    UNIT_ASSERT(!pool.GetSession(std::make_unique<TPoolRequest>()));
    auto ctx = std::make_unique<TPoolRequest>(TDeadline::Now());
    auto future = ctx->Promise.GetFuture();
    auto result = future.Apply([&](auto reply) {
        UNIT_ASSERT(reply.GetValue() == EStatus::CLIENT_RESOURCE_EXHAUSTED);
        return pool.GetActiveSessions();
    });
    UNIT_ASSERT(pool.GetSession(std::move(ctx)));
    pool.ClearOldWaiters();
    UNIT_ASSERT_VALUES_EQUAL(result.GetValueSync(), 1);
}

Y_UNIT_TEST(DiscoveryEvictionPublishesLatestCountsAfterReentry) {
    class TRegistry : public NTests::TFakeMetricRegistry {
    public:
        std::shared_ptr<NMetrics::IGauge> Gauge(const std::string& name, const NMetrics::TLabels& labels,
            const std::string& description, const std::string& unit) override
        {
            if (auto callback = std::exchange(OnGauge, nullptr)) callback();
            return TFakeMetricRegistry::Gauge(name, labels, description, unit);
        }
        std::function<void()> OnGauge;
    };
    NSessionPool::TSessionPool pool(0);
    auto registry = std::make_shared<TRegistry>();
    pool.SetStatCollector({nullptr, nullptr, nullptr, nullptr, registry, "Query", "reentrant"});
    auto owner = std::make_shared<TSessionNode>(42);
    auto session = std::make_unique<TKqpSessionCommon>("", "host:2136", true, owner);
    session->MarkActive();
    UNIT_ASSERT(pool.ReturnSession(session.get()));
    session.release();
    owner->Removed = true;
    registry->OnGauge = [&] {
        UNIT_ASSERT_VALUES_EQUAL(pool.GetCurrentPoolSize(), 0);
        UNIT_ASSERT(!pool.GetSession(std::make_unique<TPoolRequest>()));
    };
    pool.RemoveSessionsOnMissingNodes(std::make_shared<TMockSessionClient>());
    const NMetrics::TLabels labels = {{"ydb.query.session.pool.name", "reentrant"}, {"ydb.query.session.state", "used"}};
    const auto used = registry->GetGauge("ydb.query.session.count", labels);
    UNIT_ASSERT(used);
    UNIT_ASSERT_VALUES_EQUAL(used->Get(), 1);
    UNIT_ASSERT_VALUES_EQUAL(pool.GetActiveSessions(), 1);

    size_t callbacks = 0;
    std::function<void()> mutate;
    mutate = [&] {
        if (++callbacks < 10) {
            registry->OnGauge = mutate;
        }
        UNIT_ASSERT(!pool.GetSession(std::make_unique<TPoolRequest>()));
    };
    registry->OnGauge = mutate;
    UNIT_ASSERT(!pool.GetSession(std::make_unique<TPoolRequest>()));
    UNIT_ASSERT_C(callbacks < 10, "A metric sink kept the caller publishing after each reentrant change");
    registry->OnGauge = {};
    UNIT_ASSERT(!pool.GetSession(std::make_unique<TPoolRequest>()));
    UNIT_ASSERT_VALUES_EQUAL(used->Get(), pool.GetActiveSessions());
}

Y_UNIT_TEST(DiscoveryPublishesIdleSessionDetachedByAttachClosure) {
    NSessionPool::TSessionPool pool(1);
    auto registry = std::make_shared<NTests::TFakeMetricRegistry>();
    pool.SetStatCollector({nullptr, nullptr, nullptr, nullptr, registry, "Query", "attach"});
    auto owner = std::make_shared<TSessionNode>(42);
    auto session = std::make_unique<TKqpSessionCommon>("", "host:2136", true, owner);
    session->MarkActive();
    UNIT_ASSERT(pool.ReturnSession(session.get()));
    auto* idle = session.release();
    owner->Removed = true;
    auto detached = idle->TakeFromPoolOnClose();
    UNIT_ASSERT(detached);
    pool.OnSessionDeleted(*detached);
    pool.RemoveSessionsOnMissingNodes(std::make_shared<TMockSessionClient>());

    const NMetrics::TLabels labels = {{"ydb.query.session.pool.name", "attach"}, {"ydb.query.session.state", "idle"}};
    const auto gauge = registry->GetGauge("ydb.query.session.count", labels);
    UNIT_ASSERT(gauge);
    UNIT_ASSERT_VALUES_EQUAL(gauge->Get(), 0);
}

Y_UNIT_TEST(CheckoutSkipsAttachClosureWhileEvictionIsPending) {
    NSessionPool::TSessionPool pool(1);
    auto session = std::make_unique<TTestKqpSession>("", "host:2136");
    UNIT_ASSERT(pool.ReturnSession(session.get()));
    auto* idle = session.release();
    UNIT_ASSERT(idle->RequestClose(true));

    UNIT_ASSERT(!pool.GetSession(std::make_unique<TPoolRequest>()));
    UNIT_ASSERT_VALUES_EQUAL(pool.GetCurrentPoolSize(), 1);
    UNIT_ASSERT_VALUES_EQUAL(pool.GetActiveSessions(), 1);
    auto removed = idle->TakeFromPoolOnClose();
    UNIT_ASSERT(removed.get() == idle);
}

Y_UNIT_TEST(IdleMaintenanceReturnRespectsActiveLimit) {
    NSessionPool::TSessionPool pool(1);
    UNIT_ASSERT(!pool.GetSession(std::make_unique<TPoolRequest>()));
    auto waiter = std::make_unique<TPoolRequest>();
    auto pending = waiter->Promise.GetFuture();
    UNIT_ASSERT(pool.GetSession(std::move(waiter)));

    auto idle = std::make_unique<TTestKqpSession>("", "host:2136");
    UNIT_ASSERT(idle->TrySetPoolState(TKqpSessionCommon::S_IDLE));
    UNIT_ASSERT(!idle->NeedUpdateActiveCounter());
    UNIT_ASSERT(pool.ReturnSession(idle.get()));
    idle.release();
    UNIT_ASSERT(!pending.HasValue());
    UNIT_ASSERT_VALUES_EQUAL(pool.GetCurrentPoolSize(), 1);
    UNIT_ASSERT_VALUES_EQUAL(pool.GetActiveSessions(), 1);

    TTestKqpSession held("", "host:2136");
    held.SetNeedUpdateActiveCounter(true);
    pool.OnSessionDeleted(held);
    UNIT_ASSERT(pending.GetValueSync() == EStatus::SUCCESS);
    UNIT_ASSERT_VALUES_EQUAL(pool.GetCurrentPoolSize(), 0);
    UNIT_ASSERT_VALUES_EQUAL(pool.GetActiveSessions(), 1);
}

Y_UNIT_TEST(ExpiredDeadlineWithInlineExecutor) {
    NTesting::InitPortManagerFromEnv();
    const auto endpoint = TStringBuilder() << "127.0.0.1:" << NTesting::GetFreePort();
    TMockQueryService service;
    auto server = StartGrpcServer(endpoint, service);
    UNIT_ASSERT(server);
    TDriver driver(TDriverConfig().SetEndpoint(endpoint).SetDatabase("/Root/My/DB")
        .SetDiscoveryMode(EDiscoveryMode::Off).SetExecutor(std::make_shared<TInlineExecutor>()));
    Y_DEFER { driver.Stop(true); };
    TQueryClient client(driver, TClientSettings().SessionPoolSettings(
        TSessionPoolSettings().MaxActiveSessions(1).UseDeferredSessionCreation(false)));
    auto held = GetSession(client.GetSession());
    auto pending = client.GetSession(TCreateSessionSettings().Deadline(TDeadline::Now()));
    UNIT_ASSERT(pending.HasValue());
    UNIT_ASSERT(pending.GetValueSync().GetStatus() == EStatus::CLIENT_RESOURCE_EXHAUSTED);
    UNIT_ASSERT_VALUES_EQUAL(client.GetActiveSessionCount(), 1);
}

}

Y_UNIT_TEST_SUITE(QuerySessionShutdown) {
Y_UNIT_TEST(ActiveSession) { TestSessionShutdown(EShutdownOrder::Active); }
Y_UNIT_TEST(IdleSession) { TestSessionShutdown(EShutdownOrder::Idle); }
Y_UNIT_TEST(QueuedWaiter) { TestSessionShutdown(EShutdownOrder::Waiter); }
Y_UNIT_TEST(ConcurrentReturn) { TestSessionShutdown(EShutdownOrder::ConcurrentReturn); }
Y_UNIT_TEST(IdleAttachClosure) { TestSessionShutdown(EShutdownOrder::Idle, true); }
Y_UNIT_TEST(QueuedWaiterOnAttachClosure) { TestSessionShutdown(EShutdownOrder::Waiter, true); }
}
