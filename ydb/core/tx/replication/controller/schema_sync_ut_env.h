#pragma once

#include "mirror_reader_factory_ut.h"
#include "private_events.h"
#include "public_events.h"

#include <ydb/core/tx/replication/service/service.h>
#include <ydb/public/lib/yson_value/ydb_yson_value.h>

#include <ydb/core/base/statestorage.h>
#include <ydb/core/base/tablet.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/core/testlib/tx_helpers.h>
#include <ydb/core/tx/replication/ut_helpers/test_env.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/library/actors/core/executor_pool_base.h>
#include <ydb/library/mkql_proto/protos/minikql.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/client.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/algorithm.h>
#include <util/generic/hash_set.h>
#include <util/system/mutex.h>

#include <atomic>
#include <memory>
#include <optional>

namespace NKikimr::NReplication::NController {

struct TStopWorkerLog {
    TMutex Lock;
    THashSet<TWorkerId> Workers;
};

// Forwards everything to the source tx proxy; while armed, answers the describe of one path as unavailable.
class TDescribeGate: public TActor<TDescribeGate> {
public:
    TDescribeGate(const TActorId& proxy, const TString& path, std::shared_ptr<std::atomic<bool>> armed)
        : TActor(&TThis::StateWork)
        , Proxy(proxy)
        , Path(path)
        , Armed(std::move(armed))
    {
    }

    STATEFN(StateWork) {
        if (ev->GetTypeRewrite() == TEvTxUserProxy::EvNavigate && Armed->load()
            && ev->Get<TEvTxUserProxy::TEvNavigate>()->Record.GetDescribePath().GetPath() == Path)
        {
            auto result = MakeHolder<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResultBuilder>();
            result->Record.SetStatus(NKikimrScheme::StatusNotAvailable);
            result->Record.SetPath(Path);
            Send(ev->Sender, result.Release());
            return;
        }
        TActivationContext::Forward(ev, Proxy);
    }

private:
    const TActorId Proxy;
    const TString Path;
    std::shared_ptr<std::atomic<bool>> Armed;
};

// Forwards everything to the replication service; holds TEvStopWorker and TEvSchemaChangeResult while closed.
class TServiceGate: public TActor<TServiceGate> {
public:
    static constexpr ui64 ReleaseTag = 0x6a7e;
    static constexpr ui64 ReleaseSchemaResultsTag = 0x6a7f;

    TServiceGate(const TActorId& service, std::shared_ptr<std::atomic<bool>> closed,
            std::shared_ptr<std::atomic<bool>> schemaResultsClosed, std::shared_ptr<TStopWorkerLog> stops)
        : TActor(&TThis::StateWork)
        , Service(service)
        , Closed(std::move(closed))
        , SchemaResultsClosed(std::move(schemaResultsClosed))
        , Stops(std::move(stops))
    {
    }

    STATEFN(StateWork) {
        if (ev->GetTypeRewrite() == TEvents::TSystem::Wakeup) {
            const auto tag = ev->Get<TEvents::TEvWakeup>()->Tag;
            if (tag == ReleaseTag || tag == ReleaseSchemaResultsTag) {
                auto& held = tag == ReleaseTag ? Held : HeldSchemaResults;
                for (auto& event : held) {
                    TActivationContext::Forward(event, Service);
                }
                held.clear();
                return;
            }
        }
        if (ev->GetTypeRewrite() == TEvService::EvStopWorker) {
            TGuard<TMutex> guard(Stops->Lock);
            Stops->Workers.insert(TWorkerId::Parse(ev->Get<TEvService::TEvStopWorker>()->Record.GetWorker()));
        }
        if (ev->GetTypeRewrite() == TEvService::EvStopWorker && Closed->load()) {
            Held.push_back(ev);
            return;
        }
        if (ev->GetTypeRewrite() == TEvService::EvSchemaChangeResult && SchemaResultsClosed->load()) {
            HeldSchemaResults.push_back(ev);
            return;
        }
        TActivationContext::Forward(ev, Service);
    }

private:
    const TActorId Service;
    std::shared_ptr<std::atomic<bool>> Closed;
    std::shared_ptr<std::atomic<bool>> SchemaResultsClosed;
    std::shared_ptr<TStopWorkerLog> Stops;
    TVector<TAutoPtr<IEventHandle>> Held;
    TVector<TAutoPtr<IEventHandle>> HeldSchemaResults;
};

// Forwards everything to the tx proxy; holds TEvAllocateTxId while closed.
class TTxProxyGate: public TActor<TTxProxyGate> {
public:
    static constexpr ui64 ReleaseTag = 0x7a11;

    TTxProxyGate(const TActorId& proxy, std::shared_ptr<std::atomic<bool>> closed,
            std::shared_ptr<std::atomic<ui32>> held)
        : TActor(&TThis::StateWork)
        , Proxy(proxy)
        , Closed(std::move(closed))
        , HeldCount(std::move(held))
    {
    }

    STATEFN(StateWork) {
        if (ev->GetTypeRewrite() == TEvents::TSystem::Wakeup && ev->Get<TEvents::TEvWakeup>()->Tag == ReleaseTag) {
            for (auto& event : Held) {
                TActivationContext::Forward(event, Proxy);
            }
            Held.clear();
            return;
        }
        if (ev->GetTypeRewrite() == TEvTxUserProxy::EvAllocateTxId && Closed->load()) {
            Held.push_back(ev);
            ++*HeldCount;
            return;
        }
        TActivationContext::Forward(ev, Proxy);
    }

private:
    const TActorId Proxy;
    std::shared_ptr<std::atomic<bool>> Closed;
    std::shared_ptr<std::atomic<ui32>> HeldCount;
    TVector<TAutoPtr<IEventHandle>> Held;
};

// Two clusters; replication /Root/src -> /Root/dst created by ModifyScheme with SchemaSync in the config.
class TSchemaSyncEnv {
public:
    using TEnv = NReplication::NTestHelpers::TEnv<>;
    using TFeatureFlags = NReplication::NTestHelpers::TFeatureFlags;

    static constexpr const char* ReplicationPath = "/Root/replication";
    // Rounds against it fail only after the request timeout and change nothing but the round issue.
    static constexpr const char* UnreachableEndpoint = "localhost:1";

    static TFeatureFlags DefaultFlags() {
        TFeatureFlags flags;
        flags.FeatureFlags.SetEnableAsyncReplicationSchemaChanges(true);
        flags.FeatureFlags.SetEnableAsyncReplicationSchemaSync(true);
        return flags;
    }

    static TFeatureFlags TopicFlags() {
        auto flags = DefaultFlags();
        flags.FeatureFlags.SetEnableTopicReplication(true);
        flags.FeatureFlags.SetEnableTopicDiskSubDomainQuota(true);
        return flags;
    }

    static TFeatureFlags CdcFlags() {
        auto flags = TopicFlags();
        flags.FeatureFlags.SetEnableCdcReplication(true);
        flags.FeatureFlags.SetEnableCdcHandoff(true);
        return flags;
    }

    bool ManagesChangefeeds() {
        const auto result = Destination.GetDescription(ReplicationPath);
        UNIT_ASSERT_VALUES_EQUAL(result.GetSchemeStatus(), NKikimrScheme::StatusSuccess);
        return result.GetPathDescription().GetReplicationDescription().GetManagesChangefeeds();
    }

    // Topic mirroring needs sourceHost "[::1]" (see topic_mirroring_ut.cpp).
    explicit TSchemaSyncEnv(bool schemaSync = true, const TFeatureFlags& flags = DefaultFlags(),
            const TVector<TString>& sourceSetup = {}, const TString& srcRoot = "/Root/src",
            const TString& endpointOverride = {}, const TString& sourceHost = {},
            const TString& sourceToken = "root@builtin", ui32 minVersionWalkIntervalSeconds = 0,
            ui32 pollIntervalSeconds = 1,
            NKikimrReplication::TReplicationConfig::EBootstrapMode bootstrap =
                NKikimrReplication::TReplicationConfig::BOOTSTRAP_MODE_UNSPECIFIED,
            const TString& consumerName = {})
        : Source(flags)
        , Destination(flags)
    {
        Source.RunCall([&] {
            UNIT_ASSERT_VALUES_EQUAL(Source.MkDir("/Root", "src"), NMsgBusProxy::MSTATUS_OK);
        });
        for (const auto& query : sourceSetup) {
            Exec(Source, query);
        }
        auto& runtime = Destination.GetRuntime();
        runtime.GetAppData().ReplicationConfig.SetSchemaSyncPollIntervalSeconds(pollIntervalSeconds);
        runtime.GetAppData().ReplicationConfig.SetSchemaSyncMinVersionWalkIntervalSeconds(minVersionWalkIntervalSeconds);
        const auto service = runtime.Register(CreateReplicationService());
        ServiceGate = runtime.Register(new TServiceGate(service, StopWorkerHeld, SchemaChangeResultHeld, StoppedWorkers));
        runtime.RegisterService(MakeReplicationServiceId(runtime.GetNodeId(0)), ServiceGate);
        const auto endpoint = sourceHost
            ? sourceHost + Source.GetEndpoint().substr(Source.GetEndpoint().rfind(':'))
            : Source.GetEndpoint();
        auto config = MakeConfig(endpointOverride ? endpointOverride : endpoint, schemaSync, srcRoot, sourceToken);
        if (bootstrap != NKikimrReplication::TReplicationConfig::BOOTSTRAP_MODE_UNSPECIFIED) {
            config.SetBootstrap(bootstrap);
        }
        if (consumerName) {
            config.SetConsumerName(consumerName);
        }
        CreateReplication(std::move(config));
        ControllerId = Destination.GetDescription(ReplicationPath)
            .GetPathDescription().GetReplicationDescription().GetControllerId();
        UNIT_ASSERT(ControllerId);
        ReplicationPathId = Destination.GetPathId(ReplicationPath);
        if (schemaSync && srcRoot == "/Root/src") {
            UNIT_ASSERT(Describe().GetSchemaSync().GetEnabled());
        }
    }

    template <typename TPredicate>
    void WaitFor(TPredicate&& predicate, TStringBuf description, TDuration timeout = TDuration::Seconds(60)) {
        const auto deadline = TInstant::Now() + timeout;
        while (!predicate()) {
            UNIT_ASSERT_C(TInstant::Now() < deadline, "Timed out waiting for " << description);
            Sleep(TDuration::MilliSeconds(100));
        }
    }

    TString Read(TEnv& env, const TString& table) {
        NYdb::NTable::TTableClient client(env.GetDriver());
        auto session = env.RunCall([&] { return client.CreateSession().GetValueSync().GetSession(); });
        const auto result = env.RunCall([&] {
            return session.ExecuteDataQuery(TStringBuilder() << "SELECT * FROM `" << table << "` ORDER BY key;",
                NYdb::NTable::TTxControl::BeginTx().CommitTx()).GetValueSync();
        });
        if (!result.IsSuccess()) {
            return TStringBuilder() << "error: " << result.GetIssues().ToOneLineString();
        }
        return NYdb::FormatResultSetYson(result.GetResultSet(0));
    }

    void ExecData(TEnv& env, const TString& query) {
        NYdb::NTable::TTableClient client(env.GetDriver());
        // a write can race with the controller altering the source table (cdc stream)
        const auto result = env.RunCall([&] {
            return client.RetryOperationSync([&](NYdb::NTable::TSession session) -> NYdb::TStatus {
                return session.ExecuteDataQuery(query, NYdb::NTable::TTxControl::BeginTx().CommitTx()).GetValueSync();
            });
        });
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    }

    // Whether a walk has completed after the given time.
    bool WalkedAfter(TInstant since) {
        const auto walk = Describe().GetSchemaSync().GetLastWalkTime();
        return TInstant::Seconds(walk.seconds()) + TDuration::MicroSeconds(walk.nanos() / 1000) > since;
    }

    // Waits for a round that finishes after since.
    NKikimrReplication::TEvDescribeReplicationResult WaitRound(TInstant since = TInstant::Now()) {
        NKikimrReplication::TEvDescribeReplicationResult result;
        WaitFor([&] {
            result = Describe();
            const auto& state = result.GetSchemaSync();
            return state.HasLastRoundTime()
                && TInstant::Seconds(state.GetLastRoundTime().seconds()) + TDuration::MicroSeconds(state.GetLastRoundTime().nanos() / 1000) > since;
        }, "schema sync round");
        return result;
    }

    static NKikimrReplication::TReplicationConfig MakeConfig(const TString& endpoint, bool schemaSync,
            const TString& srcRoot = "/Root/src", const TString& token = "root@builtin") {
        NKikimrReplication::TReplicationConfig config;
        auto& params = *config.MutableSrcConnectionParams();
        params.SetEndpoint(endpoint);
        params.SetDatabase("/Root");
        params.MutableOAuthToken()->SetToken(token);
        config.MutableConsistencySettings()->MutableRow();
        auto& target = *config.MutableSpecific()->AddTargets();
        target.SetSrcPath(srcRoot);
        target.SetDstPath("/Root/dst");
        if (schemaSync) {
            config.MutableSchemaSync()->SetEnabled(true);
        }
        return config;
    }

    void Exec(TEnv& env, const TString& query) {
        NYdb::NTable::TTableClient client(env.GetDriver());
        // a scheme op can race with the controller altering the source table (cdc stream)
        const auto result = env.RunCall([&] {
            return client.RetryOperationSync([&](NYdb::NTable::TSession session) -> NYdb::TStatus {
                return session.ExecuteSchemeQuery(query).GetValueSync();
            });
        });
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    }

    NKikimrReplication::TEvDescribeReplicationResult Describe() {
        auto request = MakeHolder<TEvController::TEvDescribeReplication>();
        ReplicationPathId.ToProto(request->Record.MutablePathId());
        auto result = Destination.Send<TEvController::TEvDescribeReplicationResult>(ControllerId, std::move(request));
        const auto& record = result->Get()->Record;
        UNIT_ASSERT_C(record.GetStatus() == NKikimrReplication::TEvDescribeReplicationResult::SUCCESS,
            record.ShortDebugString());
        return record;
    }

    // Simple and cumulative controller counters by name, without the tablet type prefix.
    THashMap<TString, ui64> Counters() {
        const auto response = Destination.Send<TEvTablet::TEvGetCountersResponse>(ControllerId, new TEvTablet::TEvGetCounters());
        const auto& app = response->Get()->Record.GetTabletCounters().GetAppCounters();
        THashMap<TString, ui64> counters;
        for (const auto& counter : app.GetSimpleCounters()) {
            counters[TString(TStringBuf(counter.GetName()).After('/'))] = counter.GetValue();
        }
        for (const auto& counter : app.GetCumulativeCounters()) {
            counters[TString(TStringBuf(counter.GetName()).After('/'))] = counter.GetValue();
        }
        return counters;
    }

    TString TargetIssue(const TString& dstPath) {
        const auto desc = Describe();
        TStringBuilder issues;
        for (const auto& target : desc.GetTargets()) {
            if (target.GetDstPath() == dstPath) {
                for (const auto& issue : target.GetIssues()) {
                    issues << issue.message() << ";";
                }
            }
        }
        return issues;
    }

    // RebootTablet() waits for TEvBoot via the test dispatcher, which does not work with real threads
    void RebootController() {
        RebootDestinationTablet(ControllerId);
    }

    void RebootDestinationTablet(ui64 tabletId) {
        auto& runtime = Destination.GetRuntime();
        const auto generation = Generation(tabletId);
        ForwardToTablet(runtime, tabletId, Destination.GetSender(), new TEvents::TEvPoisonPill());
        for (int i = 0; i < 300 && Generation(tabletId) <= generation; ++i) {
            Sleep(TDuration::MilliSeconds(100));
        }
        const auto newGeneration = Generation(tabletId);
        UNIT_ASSERT_GT(newGeneration, generation);
        InvalidateTabletResolverCache(runtime, tabletId);
        Destination.WaitTabletActive(tabletId, newGeneration);
    }

    ui64 DestinationSchemeShard() {
        return Destination.GetPathId("/Root").OwnerId;
    }

    // Proposes an ALTER of the replication and, if asked, waits for it when accepted.
    NKikimrScheme::EStatus AlterReplication(const NKikimrSchemeOp::TReplicationDescription& alter, bool wait = true) {
        namespace TEvSchemeShard = NSchemeShard::TEvSchemeShard;
        const ui64 schemeShard = DestinationSchemeShard();
        const ui64 txId = ++NextTxId;
        auto request = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(txId, schemeShard);
        auto& tx = *request->Record.AddTransaction();
        tx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterReplication);
        tx.SetWorkingDir("/Root");
        *tx.MutableAlterReplication() = alter;
        tx.MutableAlterReplication()->SetName("replication");

        auto& runtime = Destination.GetRuntime();
        const auto edge = runtime.AllocateEdgeActor();
        ForwardToTablet(runtime, schemeShard, edge, request.Release());
        auto result = runtime.GrabEdgeEvent<TEvSchemeShard::TEvModifySchemeTransactionResult>(edge);
        const auto status = result->Get()->Record.GetStatus();
        if (wait && status == NKikimrScheme::StatusAccepted) {
            ForwardToTablet(runtime, schemeShard, edge, new TEvSchemeShard::TEvNotifyTxCompletion(txId));
            runtime.GrabEdgeEvent<TEvSchemeShard::TEvNotifyTxCompletionResult>(edge);
        }
        return status;
    }

    // Source stream drops wait for permission while the limit is zero; Poke re-runs the queue.
    void SetDropStreamLimit(ui32 limit) {
        Destination.GetRuntime().GetAppData().ReplicationConfig.MutableSchemeOperationLimits()->SetInflightDropStreamLimit(limit);
    }

    void PokeDropStreamQueue() {
        ForwardToTablet(Destination.GetRuntime(), ControllerId, Destination.GetSender(), NActors::NewEvent<TEvPrivate::TEvCancelDropStream>());
    }

    // Source stream creates wait for permission while the limit is zero; Poke re-runs the queue.
    void SetCreateStreamLimit(ui32 limit) {
        Destination.GetRuntime().GetAppData().ReplicationConfig.MutableSchemeOperationLimits()->SetInflightCreateStreamLimit(limit);
    }

    void PokeCreateStreamQueue() {
        ForwardToTablet(Destination.GetRuntime(), ControllerId, Destination.GetSender(), NActors::NewEvent<TEvPrivate::TEvCancelCreateStream>());
    }

    // Another replication into /Root/dst, without schema sync.
    void CreateLegacyReplication(const TString& name, const TString& srcRoot) {
        auto config = MakeConfig(Source.GetEndpoint(), false, srcRoot);
        CreateReplication(std::move(config), name, ++NextTxId);
    }

    // Schema barrier replies to workers wait at the service while held.
    void HoldSchemaChangeResult(bool hold) {
        SchemaChangeResultHeld->store(hold);
        if (!hold) {
            Destination.GetRuntime().Send(IEventHandle::New(ServiceGate, Destination.GetSender(),
                NActors::NewEvent<TEvents::TEvWakeup>(TServiceGate::ReleaseSchemaResultsTag)));
        }
    }

    // Stops a worker behind the controller's back, as a node restart would; the controller boots it again.
    void RestartWorker(const TWorkerId& id) {
        auto ev = MakeHolder<TEvService::TEvStopWorker>();
        auto& controller = *ev->Record.MutableController();
        controller.SetTabletId(ControllerId);
        controller.SetGeneration(Generation(ControllerId));
        id.Serialize(*ev->Record.MutableWorker());
        Destination.GetRuntime().Send(new IEventHandle(ServiceGate, Destination.GetSender(), ev.Release()));
    }

    void HoldStopWorker(bool hold) {
        StopWorkerHeld->store(hold);
        if (!hold) {
            Destination.GetRuntime().Send(IEventHandle::New(ServiceGate, Destination.GetSender(),
                NActors::NewEvent<TEvents::TEvWakeup>(TServiceGate::ReleaseTag)));
        }
    }

    bool WasWorkerStopped(const TWorkerId& id) {
        TGuard<TMutex> guard(StoppedWorkers->Lock);
        return StoppedWorkers->Workers.contains(id);
    }

    // Destination tx id allocations wait at the gate while held.
    void HoldAllocateTxId(bool hold) {
        auto& runtime = Destination.GetRuntime();
        if (!TxProxyGate) {
            const auto proxy = runtime.GetLocalServiceId(MakeTxProxyID());
            TxProxyGate = runtime.Register(new TTxProxyGate(proxy, AllocateHeld, AllocateHeldCount));
            runtime.RegisterService(MakeTxProxyID(), TxProxyGate);
        }
        AllocateHeld->store(hold);
        if (!hold) {
            runtime.Send(IEventHandle::New(TxProxyGate, Destination.GetSender(),
                NActors::NewEvent<TEvents::TEvWakeup>(TTxProxyGate::ReleaseTag)));
        }
    }

    // The factory must outlive the env.
    void SetMirrorReaderFactory(TMirrorReaderFactory& factory) {
        auto& runtime = Destination.GetRuntime();
        auto& appData = runtime.GetAppData();
        factory.Initialize(runtime.GetAnyNodeActorSystem(), appData.PQConfig.GetMirrorConfig().GetPQLibSettings());
        appData.PersQueueMirrorReaderFactory = &factory;
    }

    void CreateTopic(TEnv& env, const TString& path, ui32 partitions = 1) {
        NYdb::NTopic::TTopicClient client(env.GetDriver());
        const auto result = client.CreateTopic(path, NYdb::NTopic::TCreateTopicSettings()
            .PartitioningSettings(partitions, partitions)).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    }

    void AlterTopic(TEnv& env, const TString& path, const NYdb::NTopic::TAlterTopicSettings& settings) {
        NYdb::NTopic::TTopicClient client(env.GetDriver());
        const auto result = client.AlterTopic(path, settings).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    }

    void DropTopic(TEnv& env, const TString& path) {
        NYdb::NTopic::TTopicClient client(env.GetDriver());
        const auto result = client.DropTopic(path).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    }

    std::optional<NYdb::NTopic::TTopicDescription> DescribeTopic(TEnv& env, const TString& path) {
        NYdb::NTopic::TTopicClient client(env.GetDriver());
        const auto result = client.DescribeTopic(path, NYdb::NTopic::TDescribeTopicSettings().IncludeStats(true))
            .GetValueSync();
        if (!result.IsSuccess()) {
            return std::nullopt;
        }
        return result.GetTopicDescription();
    }

    void WriteTopic(TEnv& env, const TString& path, const TVector<TString>& payloads, ui32 partition = 0) {
        NYdb::NTopic::TTopicClient client(env.GetDriver());
        const TString producer = TStringBuilder() << "producer-" << partition;
        auto writer = client.CreateSimpleBlockingWriteSession(NYdb::NTopic::TWriteSessionSettings()
            .Path(path).ProducerId(producer).MessageGroupId(producer).PartitionId(partition).Codec(NYdb::NTopic::ECodec::RAW));
        for (const auto& payload : payloads) {
            UNIT_ASSERT_C(writer->Write(payload), "Write failed on " << path);
        }
        UNIT_ASSERT_C(writer->Close(TDuration::Seconds(30)), "Writer close failed on " << path);
    }

    // Reads a partition from offset 0 without a consumer until count messages arrive.
    TVector<TString> ReadTopic(TEnv& env, const TString& path, size_t count, ui32 partition = 0) {
        NYdb::NTopic::TTopicClient client(env.GetDriver());
        auto reader = client.CreateReadSession(NYdb::NTopic::TReadSessionSettings().WithoutConsumer()
            .AppendTopics(NYdb::NTopic::TTopicReadSettings(path).AppendPartitionIds(partition)));
        TVector<TString> messages;
        WaitFor([&] {
            auto event = reader->GetEvent();
            if (!event) {
                return false;
            }
            if (auto* start = std::get_if<NYdb::NTopic::TReadSessionEvent::TStartPartitionSessionEvent>(&*event)) {
                start->Confirm(0);
            } else if (auto* data = std::get_if<NYdb::NTopic::TReadSessionEvent::TDataReceivedEvent>(&*event)) {
                for (const auto& message : data->GetMessages()) {
                    messages.emplace_back(message.GetData());
                }
            } else if (auto* closed = std::get_if<NYdb::NTopic::TSessionClosedEvent>(&*event)) {
                UNIT_FAIL(closed->DebugString());
            }
            return messages.size() >= count;
        }, TStringBuilder() << count << " messages in " << path);
        reader->Close(TDuration::Seconds(10));
        return messages;
    }

    // Runs a MiniKQL program against the controller's local database.
    NKikimrMiniKQL::TResult LocalQuery(const TString& program) {
        NKikimrMiniKQL::TResult result;
        const auto status = NKikimr::LocalQuery(Destination.GetRuntime(), ControllerId, program, result);
        UNIT_ASSERT_VALUES_EQUAL(status, NKikimrProto::OK);
        return result;
    }

    // SrcStreams.State of a target; Max<ui32>() without a row.
    ui32 StreamState(ui64 tid) {
        const auto row = LocalQuery(Sprintf(R"((
            (let key '('('ReplicationId (Uint64 '%lu)) '('TargetId (Uint64 '%lu))))
            (return (AsList (SetResult 'R (SelectRow 'SrcStreams key '('State)))))
        ))", GetReplicationId(), tid)).GetValue().GetStruct(0).GetOptional();
        return row.HasOptional() ? row.GetOptional().GetStruct(0).GetOptional().GetUint32() : Max<ui32>();
    }

    // Targets a round has marked initial sync done.
    ui32 SyncDoneTargets() {
        const auto rows = LocalQuery(R"((
            (let range '('('ReplicationId (Null) (Void)) '('Id (Null) (Void))))
            (return (AsList (SetResult 'R (SelectRange 'Targets range '('InitialSyncDone) '()))))
        ))").GetValue().GetStruct(0).GetOptional().GetStruct(0);
        ui32 count = 0;
        for (size_t i = 0; i < rows.ListSize(); ++i) {
            const auto& value = rows.GetList(i).GetStruct(0);
            count += value.HasOptional() && value.GetOptional().GetBool();
        }
        return count;
    }

    ui32 SchemaObjectRows() {
        const auto rows = LocalQuery(R"((
            (let range '('('ReplicationId (Null) (Void)) '('Id (Null) (Void))))
            (return (AsList (SetResult 'R (SelectRange 'SchemaObjects range '('Id) '()))))
        ))").GetValue().GetStruct(0).GetOptional().GetStruct(0);
        return rows.ListSize();
    }

    ui64 GetReplicationId() {
        const auto result = LocalQuery(R"((
            (let range '('('Id (Null) (Void))))
            (return (AsList (SetResult 'R (SelectRange 'Replications range '('Id) '()))))
        ))");
        const auto& list = result.GetValue().GetStruct(0).GetOptional().GetStruct(0);
        UNIT_ASSERT_VALUES_EQUAL(list.ListSize(), 1);
        return list.GetList(0).GetStruct(0).GetOptional().GetUint64();
    }

private:
    void CreateReplication(NKikimrReplication::TReplicationConfig config,
            const TString& name = "replication", ui64 txId = 281474976715000) {
        namespace TEvSchemeShard = NSchemeShard::TEvSchemeShard;
        const ui64 schemeShard = Destination.GetPathId("/Root").OwnerId;
        auto request = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(txId, schemeShard);
        auto& tx = *request->Record.AddTransaction();
        tx.SetOperationType(NKikimrSchemeOp::ESchemeOpCreateReplication);
        tx.SetWorkingDir("/Root");
        auto& desc = *tx.MutableReplication();
        desc.SetName(name);
        *desc.MutableConfig() = std::move(config);

        auto& runtime = Destination.GetRuntime();
        const auto edge = runtime.AllocateEdgeActor();
        ForwardToTablet(runtime, schemeShard, edge, request.Release());
        auto result = runtime.GrabEdgeEvent<TEvSchemeShard::TEvModifySchemeTransactionResult>(edge);
        UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Record.GetStatus(), NKikimrScheme::StatusAccepted,
            result->Get()->Record.ShortDebugString());

        ForwardToTablet(runtime, schemeShard, edge, new TEvSchemeShard::TEvNotifyTxCompletion(txId));
        runtime.GrabEdgeEvent<TEvSchemeShard::TEvNotifyTxCompletionResult>(edge);
    }

    ui32 Generation(ui64 tabletId) {
        auto& runtime = Destination.GetRuntime();
        const auto edge = runtime.AllocateEdgeActor();
        runtime.Send(IEventHandle::New(MakeStateStorageProxyID(), edge, NActors::NewEvent<TEvStateStorage::TEvLookup>(tabletId, 0)));
        const auto ev = runtime.GrabEdgeEvent<TEvStateStorage::TEvInfo>(edge);
        return ev && ev->Get()->Status == NKikimrProto::OK ? ev->Get()->CurrentGeneration : 0;
    }

public:
    TEnv Source;
    TEnv Destination;
    ui64 ControllerId = 0;
    TPathId ReplicationPathId;
    ui64 NextTxId = 281474976716000;
    std::shared_ptr<std::atomic<bool>> StopWorkerHeld = std::make_shared<std::atomic<bool>>(false);
    std::shared_ptr<std::atomic<bool>> SchemaChangeResultHeld = std::make_shared<std::atomic<bool>>(false);
    std::shared_ptr<TStopWorkerLog> StoppedWorkers = std::make_shared<TStopWorkerLog>();
    TActorId ServiceGate;
    std::shared_ptr<std::atomic<bool>> AllocateHeld = std::make_shared<std::atomic<bool>>(false);
    std::shared_ptr<std::atomic<ui32>> AllocateHeldCount = std::make_shared<std::atomic<ui32>>(0);
    TActorId TxProxyGate;
};


class TRegisterGateInstaller: public TActorRunnableItem::TImpl<TRegisterGateInstaller> {
public:
    explicit TRegisterGateInstaller(THolder<IActor> installer)
        : Installer(std::move(installer))
    {}

    void DoRun(IActor* controller) noexcept {
        const std::unique_ptr<TRegisterGateInstaller> self(this);
        if (controller) {
            TActivationContext::RegisterWithSameMailbox(Installer.Release(), controller->SelfId());
        }
    }

private:
    THolder<IActor> Installer;
};

// Wraps the controller actor on its own mailbox; real threads leave runtime observers blind to it.
inline TActorId InstallControllerGate(TSchemaSyncEnv& env, std::function<IActor*(THolder<IActor>)> makeGate) {
    auto& runtime = env.Destination.GetRuntime();
    const TActorId controller = ResolveTablet(runtime, env.ControllerId);
    const TActorId installed = runtime.AllocateEdgeActor();
    THolder<IActor> installer(new TFunctorActor([controller, makeGate] {
        TMailbox& mailbox = TActivationContext::AsActorContext().Mailbox;
        THolder<IActor> gate(makeGate(THolder<IActor>(mailbox.DetachActor(controller.LocalId()))));
        DoActorInit(TActivationContext::ActorSystem(), gate.Get(), controller, {});
        mailbox.AttachActor(controller.LocalId(), gate.Release());
    }, installed));
    auto request = NActors::MakeEventUnique<TEvents::TEvResumeRunnable>(nullptr);
    request->Item = new TRegisterGateInstaller(std::move(installer));
    runtime.Send(IEventHandle::New(controller, installed, request.release(), TEvents::TEvResumeRunnable::EventFlags));
    UNIT_ASSERT_C(runtime.GrabEdgeEvent<TEvents::TEvWakeup>(installed, TDuration::Seconds(30)), "gate not installed");
    return controller;
}


// Drops schema round results after the first one that lists Path as not replicated with a reason starting with Reason.
class TRoundsAfterSkipGate: public TDecorator {
public:
    TRoundsAfterSkipGate(THolder<IActor> actor, TString path, TString reason, std::shared_ptr<std::atomic<bool>> seen)
        : TDecorator(std::move(actor))
        , Path(std::move(path))
        , Reason(std::move(reason))
        , Seen(std::move(seen))
    {}

    bool DoBeforeReceiving(TAutoPtr<IEventHandle>& ev, const TActorContext&) override {
        if (ev->GetTypeRewrite() != TEvPrivate::TEvSchemaRoundResult::EventType) {
            return true;
        }
        if (Seen->load()) {
            return false;
        }
        const auto* result = ev->Get<TEvPrivate::TEvSchemaRoundResult>();
        if (AnyOf(result->NotReplicatedObjects, [&](const auto& e) { return e.SrcPath == Path && e.Reason.StartsWith(Reason); })) {
            Seen->store(true);
        }
        return true;
    }

private:
    const TString Path;
    const TString Reason;
    std::shared_ptr<std::atomic<bool>> Seen;
};

}
