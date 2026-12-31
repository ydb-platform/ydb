#include <ydb/core/fq/libs/events/events.h>
#include <ydb/core/fq/libs/row_dispatcher/actors_factory.h>
#include <ydb/core/fq/libs/row_dispatcher/events/data_plane.h>
#include <ydb/core/fq/libs/row_dispatcher/events/topic_session_stats.h>
#include <ydb/core/fq/libs/row_dispatcher/probes.h>
#include <ydb/core/fq/libs/row_dispatcher/row_dispatcher.h>
#include <ydb/core/fq/libs/ydb/ydb.h>
#include <ydb/core/kqp/federated_query/kqp_federated_query_helpers.h>
#include <ydb/core/kqp/runtime/scheduler/kqp_compute_scheduler_service.h>
#include <ydb/core/testlib/actor_helpers.h>
#include <ydb/core/testlib/actors/test_runtime.h>
#include <ydb/core/testlib/basics/helpers.h>

#include <ydb/library/testlib/helpers.h>
#include <ydb/library/yql/providers/pq/gateway/native/yql_pq_gateway.h>
#include <ydb/services/workload_manager/gateway.h>

#include <library/cpp/testing/unittest/registar.h>
#include <yql/essentials/minikql/invoke_builtins/mkql_builtins.h>

namespace {

using namespace NKikimr;
using namespace NFq;

struct TTestActorFactory: public NFq::NRowDispatcher::IActorFactory {
    TTestActorFactory(NActors::TTestActorRuntime& runtime)
        : Runtime(runtime)
    {
    }

    NActors::TActorId PopActorId() {
        UNIT_ASSERT(!ActorIds.empty());
        auto result = ActorIds.front();
        ActorIds.pop();
        return result;
    }

    NActors::TActorId RegisterTopicSession(const TString& /*readGroup*/, const TString& /*topicPath*/, const TString& /*endpoint*/,
        const TString& /*database*/, const TRowDispatcherSettings& /*config*/, const NKikimr::NMiniKQL::IFunctionRegistry* /*functionRegistry*/,
        NActors::TActorId /*rowDispatcherActorId*/, NActors::TActorId /*compileServiceActorId*/, ui32 /*partitionId*/, NYdb::TDriver /*driver*/,
        std::shared_ptr<NYdb::ICredentialsProviderFactory> /*credentialsProviderFactory*/, const ::NMonitoring::TDynamicCounterPtr& /*counters*/,
        const ::NMonitoring::TDynamicCounterPtr& /*counters*/, const NYql::IPqStaticGateway::TPtr& /*pqGateway*/, ui64 /*maxBufferSize*/,
        bool /*enableStreamingQueriesCounters*/, NYql::NDq::IDqSchedulableWorkFactoryPtr workFactory) const override {
        LastWorkFactory = std::move(workFactory);
        auto actorId = Runtime.AllocateEdgeActor();
        ActorIds.push(actorId);
        return actorId;
    }

    NActors::TTestActorRuntime& Runtime;
    mutable TQueue<NActors::TActorId> ActorIds;
    mutable NYql::NDq::IDqSchedulableWorkFactoryPtr LastWorkFactory;
};

class TFixture: public NUnitTest::TBaseFixture {
    const ui64 NodesCount = 2;

public:
    TFixture()
        : Runtime(NodesCount)
        , FunctionRegistry(NKikimr::NMiniKQL::CreateFunctionRegistry(&PrintBackTrace, NKikimr::NMiniKQL::CreateBuiltinRegistry(), false, {}))
    {
    }

    virtual void ConfigureReadPool(TRowDispatcherSettings&) {
    }

    void SetUp(NUnitTest::TTestContext&) override {
        TIntrusivePtr<TTableNameserverSetup> nameserverTable(new TTableNameserverSetup());
        TPortManager pm;
        for (ui32 i = 0; i < NodesCount; ++i) {
            nameserverTable->StaticNodeTable[Runtime.GetNodeId(i)] =
                std::pair<TString, ui32>("127.0.0." + std::to_string(i + 1), pm.GetPort(12001 + i));
        }
        const TActorId nameserviceId = GetNameserviceActorId();
        for (ui32 i = 0; i < NodesCount; ++i) {
            TActorSetupCmd nameserviceSetup(CreateNameserverTable(nameserverTable), TMailboxType::Simple, 0);
            Runtime.AddLocalService(nameserviceId, std::move(nameserviceSetup), i);
        }

        TAutoPtr<TAppPrepare> app = new TAppPrepare();
        Runtime.Initialize(app->Unwrap());
        Runtime.SetLogPriority(NKikimrServices::FQ_ROW_DISPATCHER, NLog::PRI_TRACE);
        NConfig::TRowDispatcherConfig config;
        config.SetEnabled(true);
        config.SetSendStatusPeriodSec(1);
        auto& coordinatorConfig = *config.MutableCoordinator();
        coordinatorConfig.SetCoordinationNodePath("RowDispatcher");
        auto& database = *coordinatorConfig.MutableDatabase();
        database.SetEndpoint("YDB_ENDPOINT");
        database.SetDatabase("YDB_DATABASE");
        database.SetToken("");

        auto credFactory = NKikimr::CreateYdbCredentialsProviderFactory;
        auto yqSharedResources =
            NFq::TYqSharedResources::Cast(NFq::CreateYqSharedResourcesImpl({}, credFactory, MakeIntrusive<NMonitoring::TDynamicCounters>()));

        NYql::IStructuredTokenCredentialsFactory::TPtr credentialsFactory = NYql::CreateStructuredTokenCredentialsFactory();
        Coordinator1 = Runtime.AllocateEdgeActor();
        Coordinator2 = Runtime.AllocateEdgeActor();
        EdgeActor = Runtime.AllocateEdgeActor();
        ReadActorId1 = Runtime.AllocateEdgeActor();
        ReadActorId2 = Runtime.AllocateEdgeActor();
        ReadActorId3 = Runtime.AllocateEdgeActor(1);
        TestActorFactory = MakeIntrusive<TTestActorFactory>(Runtime);

        NYql::TPqGatewayServices pqServices(
            yqSharedResources->UserSpaceYdbDriver, nullptr, credentialsFactory, std::make_shared<NYql::TPqGatewayConfig>(), nullptr);

        TRowDispatcherSettings settings(config);
        ConfigureReadPool(settings);
        RowDispatcher = Runtime.Register(NewRowDispatcher(settings, NKikimr::CreateYdbCredentialsProviderFactory, credentialsFactory, "Tenant",
            TestActorFactory, FunctionRegistry.Get(), MakeIntrusive<NMonitoring::TDynamicCounters>(),
            MakeIntrusive<NMonitoring::TDynamicCounters>(), CreatePqNativeGateway(pqServices), yqSharedResources->UserSpaceYdbDriver)
                                             .release());

        Runtime.EnableScheduleForActor(RowDispatcher);

        TDispatchOptions options;
        options.FinalEvents.emplace_back(NActors::TEvents::TSystem::Bootstrap, 1);
        Runtime.DispatchEvents(options);
    }

    void TearDown(NUnitTest::TTestContext& /* context */) override {
    }

    NYql::NPq::NProto::TDqPqTopicSource BuildPqTopicSourceSettings(TString endpoint, TString database, TString topic, TString readGroup)
    {
        NYql::NPq::NProto::TDqPqTopicSource settings;
        settings.SetTopicPath(topic);
        settings.SetConsumerName("PqConsumer");
        settings.SetEndpoint(endpoint);
        settings.MutableToken()->SetName("token");
        settings.SetDatabase(database);
        settings.SetReadGroup(readGroup);
        return settings;
    }

    void MockAddSession(
        const NYql::NPq::NProto::TDqPqTopicSource& source, const std::set<ui32>& partitionIds, TActorId readActorId, ui64 generation = 1) {
        auto event = new NFq::TEvRowDispatcher::TEvStartSession(source, partitionIds, "Token", {},   // readOffset,
            0,   // StartingMessageTimestamp;
            "QueryId");
        event->Record.MutableTransportMeta()->SetSeqNo(1);
        Runtime.Send(new IEventHandle(RowDispatcher, readActorId, event, 0, generation));
    }

    void MockStopSession(const NYql::NPq::NProto::TDqPqTopicSource& source, TActorId readActorId) {
        auto event = std::make_unique<NFq::TEvRowDispatcher::TEvStopSession>();
        event->Record.MutableSource()->CopyFrom(source);
        event->Record.MutableTransportMeta()->SetSeqNo(1);
        Runtime.Send(new IEventHandle(RowDispatcher, readActorId, event.release(), 0, 1));
    }

    void MockNoSession(TActorId readActorId, ui64 generation) {
        auto event = std::make_unique<NFq::TEvRowDispatcher::TEvNoSession>();
        Runtime.Send(new IEventHandle(RowDispatcher, readActorId, event.release(), 0, generation));
    }

    void MockNewDataArrived(ui64 partitionId, TActorId topicSessionId, TActorId readActorId, ui64 generation = 1) {
        auto event = std::make_unique<NFq::TEvRowDispatcher::TEvNewDataArrived>();
        event->Record.SetPartitionId(partitionId);
        event->ReadActorId = readActorId;
        Runtime.Send(new IEventHandle(RowDispatcher, topicSessionId, event.release(), 0, generation));
    }

    void MockMessageBatch(ui64 partitionId, TActorId topicSessionId, TActorId readActorId, ui64 generation) {
        auto event = std::make_unique<NFq::TEvRowDispatcher::TEvMessageBatch>();
        event->Record.SetPartitionId(partitionId);
        event->ReadActorId = readActorId;
        Runtime.Send(new IEventHandle(RowDispatcher, topicSessionId, event.release(), 0, generation));
    }

    void MockSessionError(TActorId topicSessionId, TActorId readActorId, ui32 partitionId, bool isFatalError = false, ui64 generation = 1) {
        auto event = std::make_unique<NFq::TEvRowDispatcher::TEvSessionError>();
        event->ReadActorId = readActorId;
        event->IsFatalError = isFatalError;
        event->Record.SetPartitionId(partitionId);
        Runtime.Send(new IEventHandle(RowDispatcher, topicSessionId, event.release(), 0, generation));
    }

    void MockHeartbeat(ui64 partitionId, TActorId readActorId, ui64 generation) {
        auto event = std::make_unique<NFq::TEvRowDispatcher::TEvHeartbeat>();
        event->Record.SetPartitionId(partitionId);
        Runtime.Send(new IEventHandle(RowDispatcher, readActorId, event.release(), 0, generation));
    }

    void MockGetNextBatch(ui64 partitionId, TActorId readActorId, ui64 generation, ui64 seqNo = 2) {
        auto event = std::make_unique<NFq::TEvRowDispatcher::TEvGetNextBatch>();
        event->Record.SetPartitionId(partitionId);
        event->Record.MutableTransportMeta()->SetSeqNo(seqNo);
        Runtime.Send(new IEventHandle(RowDispatcher, readActorId, event.release(), 0, generation));
    }

    void MockUndelivered(TActorId readActorId, ui64 generation) {
        auto event = std::make_unique<NActors::TEvents::TEvUndelivered>(0, NActors::TEvents::TEvUndelivered::ReasonActorUnknown);
        Runtime.Send(new IEventHandle(RowDispatcher, readActorId, event.release(), 0, generation));
    }

    void ExpectStartSession(NActors::TActorId actorId, ui64 expectedGeneration = 1) {
        auto eventHolder = Runtime.GrabEdgeEvent<NFq::TEvRowDispatcher::TEvStartSession>(actorId);
        UNIT_ASSERT(eventHolder.Get() != nullptr);
        UNIT_ASSERT_VALUES_EQUAL(eventHolder->Cookie, expectedGeneration);
    }

    void ExpectPoisonPill(NActors::TActorId actorId) {
        auto eventHolder = Runtime.GrabEdgeEvent<NActors::TEvents::TEvPoisonPill>(actorId);
        UNIT_ASSERT(eventHolder.Get() != nullptr);
    }

    void ExpectStopSession(NActors::TActorId actorId) {
        auto eventHolder = Runtime.GrabEdgeEvent<NFq::TEvRowDispatcher::TEvStopSession>(actorId);
        UNIT_ASSERT(eventHolder.Get() != nullptr);
    }

    void ExpectGetNextBatch(NActors::TActorId topicSessionId, ui64 partitionId) {
        auto eventHolder = Runtime.GrabEdgeEvent<NFq::TEvRowDispatcher::TEvGetNextBatch>(topicSessionId);
        UNIT_ASSERT(eventHolder.Get() != nullptr);
        UNIT_ASSERT(eventHolder->Get()->Record.GetPartitionId() == partitionId);
    }

    void ExpectNewDataArrived(NActors::TActorId readActorId, ui64 partitionId) {
        auto eventHolder = Runtime.GrabEdgeEvent<NFq::TEvRowDispatcher::TEvNewDataArrived>(readActorId);
        UNIT_ASSERT(eventHolder.Get() != nullptr);
        UNIT_ASSERT(eventHolder->Get()->Record.GetPartitionId() == partitionId);
    }

    void ExpectStartSessionAck(NActors::TActorId readActorId, ui64 expectedGeneration = 1) {
        auto eventHolder = Runtime.GrabEdgeEvent<NFq::TEvRowDispatcher::TEvStartSessionAck>(readActorId);
        UNIT_ASSERT(eventHolder.Get() != nullptr);
        UNIT_ASSERT(eventHolder->Cookie == expectedGeneration);
    }

    void ExpectMessageBatch(NActors::TActorId readActorId) {
        auto eventHolder = Runtime.GrabEdgeEvent<NFq::TEvRowDispatcher::TEvMessageBatch>(readActorId);
        UNIT_ASSERT(eventHolder.Get() != nullptr);
    }

    void ExpectSessionError(NActors::TActorId readActorId) {
        auto eventHolder = Runtime.GrabEdgeEvent<NFq::TEvRowDispatcher::TEvSessionError>(readActorId);
        UNIT_ASSERT(eventHolder.Get() != nullptr);
    }

    void ExpectNoSession(NActors::TActorId readActorId, ui64 expectedGeneration) {
        auto eventHolder = Runtime.GrabEdgeEvent<NFq::TEvRowDispatcher::TEvNoSession>(readActorId);
        UNIT_ASSERT(eventHolder.Get() != nullptr);
        UNIT_ASSERT(eventHolder->Cookie == expectedGeneration);
    }

    NActors::TActorId ExpectRegisterTopicSession() {
        auto actorId = TestActorFactory->PopActorId();
        return actorId;
    }

    void ProcessData(NActors::TActorId readActorId, ui64 partId, NActors::TActorId topicSessionActorId, ui64 generation = 1, ui64 seqNo = 1) {
        MockNewDataArrived(partId, topicSessionActorId, readActorId, generation);
        ExpectNewDataArrived(readActorId, partId);

        MockGetNextBatch(partId, readActorId, generation, seqNo);
        ExpectGetNextBatch(topicSessionActorId, partId);

        MockMessageBatch(partId, topicSessionActorId, readActorId, generation);
        ExpectMessageBatch(readActorId);
    }

    // Send a mock TEvSessionStatistic from a topic session actor to the RowDispatcher.
    // This simulates the topic session reporting current queue state for a given partition.
    void MockSessionStatistic(NActors::TActorId topicSessionId, const NYql::NPq::NProto::TDqPqTopicSource& source, NActors::TActorId readActorId,
        ui32 partitionId, i64 queuedBytes, i64 queuedRows)
    {
        NFq::TTopicSessionStatistic stat;
        stat.SessionKey.ReadGroup = source.GetReadGroup();
        stat.SessionKey.Endpoint = source.GetEndpoint();
        stat.SessionKey.Database = source.GetDatabase();
        stat.SessionKey.TopicPath = source.GetTopicPath();
        stat.SessionKey.PartitionId = partitionId;
        stat.Common.QueuedBytes = queuedBytes;

        NFq::TTopicSessionClientStatistic clientStat;
        clientStat.ReadActorId = readActorId;
        clientStat.Generation = 1;
        clientStat.PartitionId = partitionId;
        clientStat.QueuedBytes = queuedBytes;
        clientStat.QueuedRows = queuedRows;
        stat.Clients.push_back(clientStat);

        auto event = std::make_unique<NFq::TEvRowDispatcher::TEvSessionStatistic>(stat);
        Runtime.Send(new IEventHandle(RowDispatcher, topicSessionId, event.release()));
    }

    NFq::NRowDispatcherProto::TEvStatistics ExpectStatistics(NActors::TActorId readActorId) {
        auto eventHolder = Runtime.GrabEdgeEvent<NFq::TEvRowDispatcher::TEvStatistics>(readActorId, TDuration::Seconds(5));
        UNIT_ASSERT(eventHolder.Get() != nullptr);
        return eventHolder->Get()->Record;
    }

    TActorSystemStub actorSystemStub;
    NActors::TTestActorRuntime Runtime;
    const NKikimr::NMiniKQL::IFunctionRegistry::TPtr FunctionRegistry;
    NActors::TActorId RowDispatcher;
    NActors::TActorId Coordinator1;
    NActors::TActorId Coordinator2;
    NActors::TActorId EdgeActor;
    NActors::TActorId ReadActorId1;
    NActors::TActorId ReadActorId2;
    NActors::TActorId ReadActorId3;
    TIntrusivePtr<TTestActorFactory> TestActorFactory;

    NYql::NPq::NProto::TDqPqTopicSource Source1 = BuildPqTopicSourceSettings("Endpoint1", "Database1", "topic", "connection_id1");
    NYql::NPq::NProto::TDqPqTopicSource Source2 = BuildPqTopicSourceSettings("Endpoint2", "Database1", "topic", "connection_id1");
    NYql::NPq::NProto::TDqPqTopicSource Source1Connection2 = BuildPqTopicSourceSettings("Endpoint1", "Database1", "topic", "connection_id2");

    ui32 PartitionId0 = 100;
    ui32 PartitionId1 = 101;
};

class TReadPoolFixture: public TFixture {
public:
    class TGateway: public NWorkloadManager::IGateway {
    public:
        void TrackPool(const TString& database, const TString& pool) override {
            UNIT_ASSERT_VALUES_EQUAL(database, "Tenant");
            UNIT_ASSERT_VALUES_EQUAL(pool, "rd_pool");
            ++Calls;
        }

        NWorkloadManager::IQueryClassifierPtr TryCreateQueryClassifier(
            const TString&, NWorkloadManager::TClassifyContext) override {
            return {};
        }

        NWorkloadManager::IClassifierPtr TryCreateBulkUpsertClassifier(
            const TString&, NWorkloadManager::TBulkUpsertContext) override {
            return {};
        }

        size_t Calls = 0;
    };

    std::shared_ptr<TGateway> Gateway = std::make_shared<TGateway>();

    void ConfigureReadPool(TRowDispatcherSettings& config) override {
        config.SetResourcePoolForSharedReading("rd_pool");
        Runtime.GetAppData().WorkloadManagerGateway = Gateway;
        Runtime.GetAppData().KqpComputeScheduler =
            std::make_shared<NKqp::NScheduler::TComputeScheduler>(MakeIntrusive<NMonitoring::TDynamicCounters>(), NKqp::NScheduler::TOptions{});
    }

    void ExpectReadPoolRejection(TActorId reader, ui64 generation = 1) {
        TAutoPtr<IEventHandle> first;
        Runtime.WaitForEdgeEvents([&](auto&, TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() != TEvRowDispatcher::TEvStartSessionAck::EventType &&
                ev->GetTypeRewrite() != TEvRowDispatcher::TEvSessionError::EventType) {
                return false;
            }
            first = ev.Release();
            return true;
        },
            { reader }, TDuration::Seconds(2));
        UNIT_ASSERT(first);
        UNIT_ASSERT(first->GetTypeRewrite() == TEvRowDispatcher::TEvStartSessionAck::EventType);
        UNIT_ASSERT_VALUES_EQUAL(first->Cookie, generation);
        auto error = Runtime.GrabEdgeEvent<TEvRowDispatcher::TEvSessionError>(reader, TDuration::Seconds(2));
        UNIT_ASSERT(error);
        UNIT_ASSERT_VALUES_EQUAL(error->Cookie, generation);
        UNIT_ASSERT(error->Get()->Record.GetStatusCode() == NYql::NDqProto::StatusIds::PRECONDITION_FAILED);
        UNIT_ASSERT_STRING_CONTAINS(error->Get()->Record.GetIssues(0).message(), "rd_pool");
    }
};

Y_UNIT_TEST_SUITE(RowDispatcherTests) {
    Y_UNIT_TEST_F(WaitForDedicatedReadPool, TReadPoolFixture) {
        MockAddSession(Source1, { PartitionId0 }, ReadActorId1);
        MockNoSession(ReadActorId1, 1);
        MockAddSession(Source2, { PartitionId1 }, ReadActorId2);
        UNIT_ASSERT(TestActorFactory->ActorIds.empty());
        UNIT_ASSERT_VALUES_EQUAL(Gateway->Calls, 1);

        auto config = std::make_unique<NKqp::NScheduler::NHdrf::NStatic::TRoot>(8);
        config->GetOrCreateDatabase("Tenant").GetOrCreatePool("rd_pool");
        Runtime.GetAppData().KqpComputeScheduler->UpdateConfiguration(std::move(config));
        ExpectStartSessionAck(ReadActorId2);
        ExpectStartSession(ExpectRegisterTopicSession());
        UNIT_ASSERT(TestActorFactory->LastWorkFactory);
        UNIT_ASSERT(TestActorFactory->ActorIds.empty());
        UNIT_ASSERT_VALUES_EQUAL(Gateway->Calls, 1);
    }

    Y_UNIT_TEST_F(WaitForReadPoolRecreation, TReadPoolFixture) {
        auto scheduler = Runtime.GetAppData().KqpComputeScheduler;
        auto configurePool = [&] {
            auto config = std::make_unique<NKqp::NScheduler::NHdrf::NStatic::TRoot>(8);
            config->GetOrCreateDatabase("Tenant").GetOrCreatePool("rd_pool");
            scheduler->UpdateConfiguration(std::move(config));
        };
        configurePool();
        MockAddSession(Source1, { PartitionId0 }, ReadActorId1);
        ExpectStartSessionAck(ReadActorId1);
        const auto session = ExpectRegisterTopicSession();
        ExpectStartSession(session);

        auto config = std::make_unique<NKqp::NScheduler::NHdrf::NStatic::TRoot>(8);
        config->GetOrCreateDatabase("Tenant");
        scheduler->UpdateConfiguration(std::move(config));
        MockAddSession(Source2, { PartitionId1 }, ReadActorId2);
        ProcessData(ReadActorId1, PartitionId0, session);
        Runtime.SimulateSleep(TDuration::MilliSeconds(150));
        UNIT_ASSERT(TestActorFactory->ActorIds.empty());

        configurePool();
        ExpectStartSessionAck(ReadActorId2);
        ExpectStartSession(ExpectRegisterTopicSession());
        UNIT_ASSERT_VALUES_EQUAL(Gateway->Calls, 1);
    }

    Y_UNIT_TEST_F(RejectReadPoolWithoutScheduler, TReadPoolFixture) {
        Runtime.GetAppData().KqpComputeScheduler.reset();
        MockAddSession(Source1, { PartitionId0 }, ReadActorId1);
        ExpectReadPoolRejection(ReadActorId1);
        UNIT_ASSERT(TestActorFactory->ActorIds.empty());
        UNIT_ASSERT_VALUES_EQUAL(Gateway->Calls, 0);
    }

    Y_UNIT_TEST_TWIN_F(RejectReadPoolWithDisabledScheduler, DisableWhileWaiting, TReadPoolFixture) {
        UNIT_ASSERT_VALUES_EQUAL(Gateway->Calls, 0);
        auto scheduler = Runtime.GetAppData().KqpComputeScheduler;
        if (DisableWhileWaiting) {
            MockAddSession(Source1, { PartitionId0 }, ReadActorId1);
            MockAddSession(Source2, { PartitionId1 }, ReadActorId2);
            UNIT_ASSERT_VALUES_EQUAL(Gateway->Calls, 1);
        }
        scheduler->ToggleEnabled(false);
        if (!DisableWhileWaiting) {
            MockAddSession(Source1, { PartitionId0 }, ReadActorId1);
        }
        ExpectReadPoolRejection(ReadActorId1);
        if (DisableWhileWaiting) {
            ExpectReadPoolRejection(ReadActorId2);
        }
        UNIT_ASSERT(TestActorFactory->ActorIds.empty());
        auto config = std::make_unique<NKqp::NScheduler::NHdrf::NStatic::TRoot>(8);
        config->GetOrCreateDatabase("Tenant").GetOrCreatePool("rd_pool");
        scheduler->UpdateConfiguration(std::move(config));
        scheduler->ToggleEnabled(true);
        MockAddSession(Source1, { PartitionId0 }, ReadActorId1, 2);
        ExpectStartSessionAck(ReadActorId1, 2);
        ExpectStartSession(ExpectRegisterTopicSession(), 2);
        UNIT_ASSERT(TestActorFactory->LastWorkFactory);

        scheduler->ToggleEnabled(false);
        MockAddSession(Source2, { PartitionId1 }, ReadActorId2, 3);
        ExpectReadPoolRejection(ReadActorId2, 3);
        UNIT_ASSERT(TestActorFactory->ActorIds.empty());
    }

    Y_UNIT_TEST_TWIN_F(IgnoreEventsFromReplacedConsumer, SharedSession, TFixture) {
        MockAddSession(Source1, { PartitionId0 }, ReadActorId1);
        const auto oldSession = ExpectRegisterTopicSession();
        ExpectStartSessionAck(ReadActorId1);
        ExpectStartSession(oldSession);
        if (SharedSession) {
            MockAddSession(Source1, { PartitionId0 }, ReadActorId2);
            ExpectStartSessionAck(ReadActorId2);
            ExpectStartSession(oldSession);
        }

        MockAddSession(Source1, { PartitionId0 }, ReadActorId1, 2);
        ExpectStartSessionAck(ReadActorId1, 2);
        const auto newSession = SharedSession ? oldSession : ExpectRegisterTopicSession();
        ExpectStopSession(oldSession);
        ExpectStartSession(newSession, 2);

        ui64 notifications = 0;
        ui64 batches = 0;
        ui64 errors = 0;
        auto oldFilter = Runtime.SetEventFilter([&](auto&, TAutoPtr<IEventHandle>& ev) {
            if (ev->Recipient == ReadActorId1) {
                notifications += ev->GetTypeRewrite() == TEvRowDispatcher::TEvNewDataArrived::EventType;
                batches += ev->GetTypeRewrite() == TEvRowDispatcher::TEvMessageBatch::EventType;
                errors += ev->GetTypeRewrite() == TEvRowDispatcher::TEvSessionError::EventType;
            }
            return false;
        });
        Y_DEFER {
            Runtime.SetEventFilter(std::move(oldFilter));
        };

        MockNewDataArrived(PartitionId0, oldSession, ReadActorId1, 1);
        MockMessageBatch(PartitionId0, oldSession, ReadActorId1, 1);
        MockSessionError(oldSession, ReadActorId1, PartitionId0, true, 1);
        if (!SharedSession) {
            // Even a matching reader generation cannot identify a replacement topic actor.
            MockNewDataArrived(PartitionId0, oldSession, ReadActorId1, 2);
            MockMessageBatch(PartitionId0, oldSession, ReadActorId1, 2);
            MockSessionError(oldSession, ReadActorId1, PartitionId0, true, 2);
        }
        ProcessData(ReadActorId1, PartitionId0, newSession, 2);
        UNIT_ASSERT_VALUES_EQUAL(notifications, 1);
        UNIT_ASSERT_VALUES_EQUAL(batches, 1);
        UNIT_ASSERT_VALUES_EQUAL(errors, 0);
    }

    Y_UNIT_TEST_F(IgnoreStatisticsFromReplacedConsumer, TFixture) {
        MockAddSession(Source1, { PartitionId0 }, ReadActorId1);
        const auto session = ExpectRegisterTopicSession();
        ExpectStartSessionAck(ReadActorId1);
        ExpectStartSession(session);
        MockAddSession(Source1, { PartitionId0 }, ReadActorId2);
        ExpectStartSessionAck(ReadActorId2);
        ExpectStartSession(session);
        MockAddSession(Source1, { PartitionId0 }, ReadActorId1, 2);
        ExpectStartSessionAck(ReadActorId1, 2);
        ExpectStopSession(session);
        ExpectStartSession(session, 2);

        TTopicSessionStatistic stat;
        stat.SessionKey = { Source1.GetReadGroup(), Source1.GetEndpoint(), Source1.GetDatabase(), Source1.GetTopicPath(), PartitionId0 };
        auto& client = stat.Clients.emplace_back();
        client.ReadActorId = ReadActorId1;
        client.Generation = 1;
        client.PartitionId = PartitionId0;
        client.Offset = 1000;
        Runtime.Send(IEventHandle::Create(RowDispatcher, session, NActors::NewEvent<TEvRowDispatcher::TEvSessionStatistic>(stat)));

        auto event = Runtime.GrabEdgeEvent<TEvRowDispatcher::TEvStatistics>(ReadActorId1, TDuration::Seconds(5));
        UNIT_ASSERT(event);
        UNIT_ASSERT_VALUES_EQUAL(event->Cookie, 2);
        UNIT_ASSERT_VALUES_EQUAL(event->Get()->Record.PartitionSize(), 0);

        client.Generation = 2;
        client.Offset = 10;
        Runtime.Send(IEventHandle::Create(RowDispatcher, session, NActors::NewEvent<TEvRowDispatcher::TEvSessionStatistic>(stat)));
        Runtime.WaitFor("current generation statistics", [&] {
            auto current = Runtime.GrabEdgeEvent<TEvRowDispatcher::TEvStatistics>(ReadActorId1, TDuration::Seconds(5));
            if (!current || !current->Get()->Record.PartitionSize()) {
                return false;
            }
            UNIT_ASSERT_VALUES_EQUAL(current->Get()->Record.GetPartition(0).GetNextMessageOffset(), 10);
            return true;
        }, TDuration::Seconds(10));
    }

    Y_UNIT_TEST_F(ShutdownStopsOwnedActors, TFixture) {
        MockAddSession(Source1, { PartitionId0, PartitionId1 }, ReadActorId1);
        const auto firstSession = ExpectRegisterTopicSession();
        const auto secondSession = ExpectRegisterTopicSession();
        ExpectStartSessionAck(ReadActorId1);
        ExpectStartSession(firstSession);
        ExpectStartSession(secondSession);

        Runtime.Send(
            IEventHandle::Create(RowDispatcher, EdgeActor, NActors::NewEvent<TEvRowDispatcher::TEvCoordinatorChanged>(Coordinator1, 1)));
        Runtime.GrabEdgeEvent<NActors::TEvents::TEvPing>(Coordinator1);

        TSet<TActorId> children;
        auto observer = Runtime.AddObserver<NActors::TEvents::TEvPoison>([&](auto& ev) {
            if (ev->Sender == RowDispatcher) {
                children.insert(ev->Recipient);
            }
        });
        Runtime.Send(new IEventHandle(RowDispatcher, EdgeActor, new NActors::TEvents::TEvPoison()));
        ExpectPoisonPill(firstSession);
        ExpectPoisonPill(secondSession);
        Runtime.WaitFor("row dispatcher children stopped", [&] {
            return children.size() == 3;
        }, TDuration::Seconds(10));
        UNIT_ASSERT(!children.contains(Coordinator1));

        children.insert(RowDispatcher);
        for (const auto& actorId : children) {
            Runtime.Send(new IEventHandle(actorId, EdgeActor, new NActors::TEvents::TEvPing(), IEventHandle::FlagTrackDelivery));
            auto ev = Runtime.GrabEdgeEvent<NActors::TEvents::TEvUndelivered>(EdgeActor);
            UNIT_ASSERT_VALUES_EQUAL(ev->Sender, actorId);
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Reason, NActors::TEvents::TEvUndelivered::ReasonActorUnknown);
        }
    }

    Y_UNIT_TEST_F(FirstCoordinatorChangeWithTracing, TFixture) {
        NLWTrace::TProbeRegistry registry;
        registry.AddProbesList(LWTRACE_GET_PROBES(FQ_ROW_DISPATCHER_PROVIDER));
        NLWTrace::TManager manager(registry, true);
        NLWTrace::TQuery query;
        auto* block = query.AddBlocks();
        block->MutableProbeDesc()->SetName("CoordinatorChanged");
        block->MutableProbeDesc()->SetProvider("FQ_ROW_DISPATCHER_PROVIDER");
        block->AddAction()->MutableLogAction();
        manager.New("first_coordinator", query);
        Runtime.Send(
            IEventHandle::Create(RowDispatcher, EdgeActor, NActors::NewEvent<TEvRowDispatcher::TEvCoordinatorChanged>(Coordinator1, 0)));
        Runtime.GrabEdgeEvent<NActors::TEvents::TEvPing>(Coordinator1);
    }

    Y_UNIT_TEST_F(OneClientOneSession, TFixture) {
        MockAddSession(Source1, { PartitionId0 }, ReadActorId1);
        auto topicSessionId = ExpectRegisterTopicSession();
        ExpectStartSessionAck(ReadActorId1);
        ExpectStartSession(topicSessionId);

        ProcessData(ReadActorId1, PartitionId0, topicSessionId);

        MockStopSession(Source1, ReadActorId1);
        ExpectStopSession(topicSessionId);
    }

    Y_UNIT_TEST_F(TwoClientOneSession, TFixture) {
        MockAddSession(Source1, { PartitionId0 }, ReadActorId1);
        auto topicSessionId = ExpectRegisterTopicSession();
        ExpectStartSessionAck(ReadActorId1);
        ExpectStartSession(topicSessionId);

        MockAddSession(Source1, { PartitionId0 }, ReadActorId2);
        ExpectStartSessionAck(ReadActorId2);
        ExpectStartSession(topicSessionId);

        ProcessData(ReadActorId1, PartitionId0, topicSessionId);
        ProcessData(ReadActorId2, PartitionId0, topicSessionId);

        MockSessionError(topicSessionId, ReadActorId1, PartitionId0);
        ExpectSessionError(ReadActorId1);

        MockSessionError(topicSessionId, ReadActorId2, PartitionId0);
        ExpectSessionError(ReadActorId2);
    }

    Y_UNIT_TEST_F(SessionError, TFixture) {
        MockAddSession(Source1, { PartitionId0 }, ReadActorId1);
        auto topicSessionId = ExpectRegisterTopicSession();
        ExpectStartSessionAck(ReadActorId1);
        ExpectStartSession(topicSessionId);

        MockSessionError(topicSessionId, ReadActorId1, PartitionId0);
        ExpectSessionError(ReadActorId1);
    }

    Y_UNIT_TEST_F(CoordinatorSubscribe, TFixture) {
        Runtime.Send(
            IEventHandle::Create(RowDispatcher, EdgeActor, NActors::NewEvent<NFq::TEvRowDispatcher::TEvCoordinatorChanged>(Coordinator1, 10)));
        Runtime.Send(IEventHandle::Create(
            RowDispatcher, EdgeActor, NActors::NewEvent<NFq::TEvRowDispatcher::TEvCoordinatorChanged>(Coordinator2, 9)));   // ignore

        Runtime.Send(
            IEventHandle::Create(RowDispatcher, ReadActorId1, NActors::NewEvent<NFq::TEvRowDispatcher::TEvCoordinatorChangesSubscribe>()));

        auto eventHolder = Runtime.GrabEdgeEvent<NFq::TEvRowDispatcher::TEvCoordinatorChanged>(ReadActorId1);
        UNIT_ASSERT(eventHolder.Get() != nullptr);
        UNIT_ASSERT(eventHolder->Get()->CoordinatorActorId == Coordinator1);
    }

    Y_UNIT_TEST_F(CoordinatorSubscribeBeforeCoordinatorChanged, TFixture) {
        Runtime.Send(
            IEventHandle::Create(RowDispatcher, ReadActorId1, NActors::NewEvent<NFq::TEvRowDispatcher::TEvCoordinatorChangesSubscribe>()));
        Runtime.Send(
            IEventHandle::Create(RowDispatcher, ReadActorId2, NActors::NewEvent<NFq::TEvRowDispatcher::TEvCoordinatorChangesSubscribe>()));

        Runtime.Send(
            IEventHandle::Create(RowDispatcher, EdgeActor, NActors::NewEvent<NFq::TEvRowDispatcher::TEvCoordinatorChanged>(Coordinator1, 0)));

        auto eventHolder = Runtime.GrabEdgeEvent<NFq::TEvRowDispatcher::TEvCoordinatorChanged>(ReadActorId1);
        UNIT_ASSERT(eventHolder.Get() != nullptr);
        UNIT_ASSERT(eventHolder->Get()->CoordinatorActorId == Coordinator1);

        eventHolder = Runtime.GrabEdgeEvent<NFq::TEvRowDispatcher::TEvCoordinatorChanged>(ReadActorId2);
        UNIT_ASSERT(eventHolder.Get() != nullptr);
        UNIT_ASSERT(eventHolder->Get()->CoordinatorActorId == Coordinator1);
    }

    Y_UNIT_TEST_F(TwoClients4Sessions, TFixture) {
        MockAddSession(Source1, { PartitionId0, PartitionId1 }, ReadActorId1);
        auto topicSession1 = ExpectRegisterTopicSession();
        auto topicSession2 = ExpectRegisterTopicSession();
        ExpectStartSessionAck(ReadActorId1);
        ExpectStartSession(topicSession1);
        ExpectStartSession(topicSession2);

        MockAddSession(Source2, { PartitionId0, PartitionId1 }, ReadActorId2);
        auto topicSession3 = ExpectRegisterTopicSession();
        auto topicSession4 = ExpectRegisterTopicSession();
        ExpectStartSessionAck(ReadActorId2);
        ExpectStartSession(topicSession3);
        ExpectStartSession(topicSession4);

        ProcessData(ReadActorId1, PartitionId0, topicSession1);
        ProcessData(ReadActorId1, PartitionId1, topicSession2);
        ProcessData(ReadActorId2, PartitionId0, topicSession3);
        ProcessData(ReadActorId2, PartitionId1, topicSession4);

        MockSessionError(topicSession1, ReadActorId1, PartitionId0);
        ExpectSessionError(ReadActorId1);

        ProcessData(ReadActorId2, PartitionId0, topicSession3);
        ProcessData(ReadActorId2, PartitionId1, topicSession4);

        MockStopSession(Source2, ReadActorId2);
        ExpectStopSession(topicSession3);

        MockStopSession(Source2, ReadActorId2);
        ExpectStopSession(topicSession4);

        // Ignore data after StopSession
        MockMessageBatch(PartitionId1, topicSession4, ReadActorId2, 1);
    }

    Y_UNIT_TEST_F(ReinitConsumerIfNewGeneration, TFixture) {
        MockAddSession(Source1, { PartitionId0 }, ReadActorId1, 1);
        auto topicSessionId = ExpectRegisterTopicSession();
        ExpectStartSessionAck(ReadActorId1);
        ExpectStartSession(topicSessionId);
        ProcessData(ReadActorId1, PartitionId0, topicSessionId);

        // ignore StartSession with same generation
        MockAddSession(Source1, { PartitionId0 }, ReadActorId1, 1);

        // reinit consumer
        MockAddSession(Source1, { PartitionId0 }, ReadActorId1, 2);
        ExpectStartSessionAck(ReadActorId1, 2);
    }

    Y_UNIT_TEST_F(HandleTEvUndelivered, TFixture) {
        MockAddSession(Source1, { PartitionId0, PartitionId1 }, ReadActorId1, 1);
        auto topicSession1 = ExpectRegisterTopicSession();
        auto topicSession2 = ExpectRegisterTopicSession();
        ExpectStartSessionAck(ReadActorId1, 1);
        ExpectStartSession(topicSession1);
        ExpectStartSession(topicSession2);

        MockAddSession(Source1, { PartitionId0, PartitionId1 }, ReadActorId2, 1);
        ExpectStartSessionAck(ReadActorId2, 1);
        ExpectStartSession(topicSession1);
        ExpectStartSession(topicSession2);

        ProcessData(ReadActorId1, PartitionId0, topicSession1, 1);
        ProcessData(ReadActorId1, PartitionId1, topicSession2, 1);
        ProcessData(ReadActorId2, PartitionId0, topicSession1, 1);
        ProcessData(ReadActorId2, PartitionId1, topicSession2, 1);

        MockUndelivered(ReadActorId1, 1);
        ExpectStopSession(topicSession1);
        ExpectStopSession(topicSession2);

        MockUndelivered(ReadActorId2, 1);
        ExpectStopSession(topicSession1);
        ExpectStopSession(topicSession2);
    }

    Y_UNIT_TEST_F(TwoClientTwoConnection, TFixture) {
        MockAddSession(Source1, { PartitionId0 }, ReadActorId1);
        auto session1 = ExpectRegisterTopicSession();
        ExpectStartSessionAck(ReadActorId1);
        ExpectStartSession(session1);

        MockAddSession(Source1Connection2, { PartitionId0 }, ReadActorId2);
        auto session2 = ExpectRegisterTopicSession();
        ExpectStartSessionAck(ReadActorId2);
        ExpectStartSession(session2);

        ProcessData(ReadActorId1, PartitionId0, session1);
        ProcessData(ReadActorId2, PartitionId0, session2);

        MockStopSession(Source1, ReadActorId1);
        ExpectStopSession(session1);

        MockStopSession(Source1Connection2, ReadActorId2);
        ExpectStopSession(session2);
    }

    Y_UNIT_TEST_F(ProcessNoSession, TFixture) {
        ui64 generation = 42;
        MockAddSession(Source1, { PartitionId0 }, ReadActorId3, generation);
        auto topicSessionId = ExpectRegisterTopicSession();
        ExpectStartSessionAck(ReadActorId3, generation);
        ExpectStartSession(topicSessionId, generation);
        ProcessData(ReadActorId3, PartitionId0, topicSessionId, generation, 2);

        MockNoSession(ReadActorId3, generation - 1);   // Ignore NoSession with wrong generation.
        ProcessData(ReadActorId3, PartitionId0, topicSessionId, generation, 3);

        MockNoSession(ReadActorId3, generation);
        ExpectStopSession(topicSessionId);
    }

    Y_UNIT_TEST_F(IgnoreWrongPartitionId, TFixture) {
        MockAddSession(Source1, { PartitionId0 }, ReadActorId1);
        auto topicSessionId = ExpectRegisterTopicSession();
        ExpectStartSessionAck(ReadActorId1);
        ExpectStartSession(topicSessionId);

        MockNewDataArrived(PartitionId1, topicSessionId, ReadActorId1);

        MockStopSession(Source1, ReadActorId1);
        ExpectStopSession(topicSessionId);
    }

    Y_UNIT_TEST_F(SessionFatalError, TFixture) {
        MockAddSession(Source1, { PartitionId0, PartitionId1 }, ReadActorId1);
        auto session0 = ExpectRegisterTopicSession();
        auto session1 = ExpectRegisterTopicSession();
        ExpectStartSessionAck(ReadActorId1);
        ExpectStartSession(session0);
        ExpectStartSession(session1);

        MockAddSession(Source1, { PartitionId0, PartitionId1 }, ReadActorId2);
        ExpectStartSessionAck(ReadActorId2);
        ExpectStartSession(session0);
        ExpectStartSession(session1);

        MockSessionError(session0, ReadActorId1, PartitionId0, true);   // consumer (ReadActorId1) deleted
        ExpectSessionError(ReadActorId1);
        ExpectPoisonPill(session0);
        ExpectStopSession(session1);

        // 1 topic session / 1 consumer (ReadActorId2)

        ProcessData(ReadActorId2, PartitionId1, session1);   // still working

        MockAddSession(Source1, { PartitionId0, PartitionId1 }, ReadActorId1);
        auto new_session0 = ExpectRegisterTopicSession();
        ExpectStartSession(new_session0);
        ExpectStartSession(session1);

        // 2 topic session / 2 consumer

        MockSessionError(session0, ReadActorId2, PartitionId0, true);   // late event, delete ReadActorId2 consumer
        ExpectSessionError(ReadActorId2);

        // 2 topic session / 1 consumer

        MockAddSession(Source1, { PartitionId0, PartitionId1 }, ReadActorId2);
        ExpectStartSession(new_session0);
        ExpectStartSession(session1);
        ProcessData(ReadActorId1, PartitionId0, new_session0);
        ProcessData(ReadActorId2, PartitionId0, new_session0);
        ProcessData(ReadActorId1, PartitionId1, session1);
        ProcessData(ReadActorId2, PartitionId1, session1);
    }

    Y_UNIT_TEST_F(HeartbeatAfterConsumerDeleted, TFixture) {
        ui64 generation = 1;

        MockAddSession(Source1, { PartitionId0 }, ReadActorId1, generation);
        auto topicSessionId = ExpectRegisterTopicSession();
        ExpectStartSessionAck(ReadActorId1, generation);
        ExpectStartSession(topicSessionId);

        MockSessionError(topicSessionId, ReadActorId1, PartitionId0);

        MockHeartbeat(PartitionId0, ReadActorId1, generation);
        ExpectNoSession(ReadActorId1, generation);
    }

    Y_UNIT_TEST_F(QueuedBytesFromAllPartitionsIncludedInStatistics, TFixture) {
        MockAddSession(Source1, { PartitionId0, PartitionId1 }, ReadActorId1);
        auto topicSession0 = ExpectRegisterTopicSession();   // for PartitionId0 (100)
        auto topicSession1 = ExpectRegisterTopicSession();   // for PartitionId1 (101)
        ExpectStartSessionAck(ReadActorId1);
        ExpectStartSession(topicSession0);
        ExpectStartSession(topicSession1);

        MockSessionStatistic(topicSession0, Source1, ReadActorId1, PartitionId0, 100, 10);
        MockSessionStatistic(topicSession1, Source1, ReadActorId1, PartitionId1, 50, 5);

        const auto first = ExpectStatistics(ReadActorId1);
        UNIT_ASSERT_VALUES_EQUAL(first.PartitionSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(first.GetQueuedBytes(), 150);
        UNIT_ASSERT_VALUES_EQUAL(first.GetQueuedRows(), 15);

        MockSessionStatistic(topicSession0, Source1, ReadActorId1, PartitionId0, 120, 12);

        const auto second = ExpectStatistics(ReadActorId1);
        UNIT_ASSERT_VALUES_EQUAL(second.PartitionSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(second.GetPartition(0).GetPartitionId(), PartitionId0);
        UNIT_ASSERT_VALUES_EQUAL(second.GetQueuedBytes(), 170);
        UNIT_ASSERT_VALUES_EQUAL(second.GetQueuedRows(), 17);

        const auto unchanged = ExpectStatistics(ReadActorId1);
        UNIT_ASSERT_VALUES_EQUAL(unchanged.PartitionSize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(unchanged.GetQueuedBytes(), 170);
        UNIT_ASSERT_VALUES_EQUAL(unchanged.GetQueuedRows(), 17);

        MockSessionStatistic(topicSession0, Source1, ReadActorId1, PartitionId0, 0, 0);

        const auto emptied = ExpectStatistics(ReadActorId1);
        UNIT_ASSERT_VALUES_EQUAL(emptied.PartitionSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(emptied.GetPartition(0).GetPartitionId(), PartitionId0);
        UNIT_ASSERT_VALUES_EQUAL(emptied.GetQueuedBytes(), 50);
        UNIT_ASSERT_VALUES_EQUAL(emptied.GetQueuedRows(), 5);
    }

    Y_UNIT_TEST_F(TwoSessionsFatalError, TFixture) {
        MockAddSession(Source1, { PartitionId0 }, ReadActorId1);
        auto session1 = ExpectRegisterTopicSession();
        ExpectStartSessionAck(ReadActorId1);
        ExpectStartSession(session1);

        MockAddSession(Source1, { PartitionId0 }, ReadActorId2);
        ExpectStartSessionAck(ReadActorId2);
        ExpectStartSession(session1);   // ReadActorId2 goes to the existing session1

        // 1 topic session / 2 consumers for one partition

        MockSessionError(session1, ReadActorId1, PartitionId0, true);   // fatal error, consumer (ReadActorId1) deleted
        ExpectSessionError(ReadActorId1);
        ExpectPoisonPill(session1);

        // ReadActorId1 restarts the session, TEvStartSession is forwarded to a new topic session
        MockAddSession(Source1, { PartitionId0 }, ReadActorId1);
        auto newSession1 = ExpectRegisterTopicSession();
        ExpectStartSession(newSession1);

        MockSessionError(session1, ReadActorId2, PartitionId0, true);   // fatal error, consumer (ReadActorId2) deleted
        ExpectSessionError(ReadActorId2);
        ExpectPoisonPill(session1);
    }
}

}   // namespace
